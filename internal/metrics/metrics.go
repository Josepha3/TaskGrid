// Package metrics is a minimal registry that writes the Prometheus text format.
// It covers counters, gauges and histograms, which is all TaskGrid needs.
package metrics

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// DefaultBuckets suits latencies in seconds.
var DefaultBuckets = []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60}

// Registry holds metric families. It is safe for concurrent use.
type Registry struct {
	mu       sync.Mutex
	families []*Family
}

// Family is one named metric with a fixed set of label names.
type Family struct {
	mu               sync.Mutex
	name, help, kind string
	labels           []string
	buckets          []float64
	series           map[string]*series
}

type series struct {
	values []string
	value  float64  // counter or gauge value, or histogram sum
	counts []uint64 // per bucket, then +Inf
}

func (r *Registry) add(name, help, kind string, buckets []float64, labels []string) *Family {
	f := &Family{name: name, help: help, kind: kind, buckets: buckets, labels: labels, series: map[string]*series{}}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.families = append(r.families, f)
	return f
}

// Counter registers a counter.
func (r *Registry) Counter(name, help string, labels ...string) *Family {
	return r.add(name, help, "counter", nil, labels)
}

// Gauge registers a gauge.
func (r *Registry) Gauge(name, help string, labels ...string) *Family {
	return r.add(name, help, "gauge", nil, labels)
}

// Histogram registers a histogram.
func (r *Registry) Histogram(name, help string, buckets []float64, labels ...string) *Family {
	return r.add(name, help, "histogram", buckets, labels)
}

func (f *Family) get(values []string) *series {
	key := strings.Join(values, "\xff")
	s := f.series[key]
	if s == nil {
		s = &series{values: slices.Clone(values)}
		if f.kind == "histogram" {
			s.counts = make([]uint64, len(f.buckets)+1)
		}
		f.series[key] = s
	}
	return s
}

// Add increases a counter or gauge.
func (f *Family) Add(v float64, labels ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.get(labels).value += v
}

// Set replaces a gauge value.
func (f *Family) Set(v float64, labels ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.get(labels).value = v
}

// Observe records a histogram sample.
func (f *Family) Observe(v float64, labels ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.get(labels)
	i, _ := slices.BinarySearch(f.buckets, v)
	s.counts[i]++
	s.value += v
}

var escaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func number(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

// Write writes every family in registration order.
func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	families := slices.Clone(r.families)
	r.mu.Unlock()
	for _, f := range families {
		f.write(w)
	}
}

func (f *Family) write(w io.Writer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, _ = fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", f.name, f.help, f.name, f.kind)
	keys := make([]string, 0, len(f.series))
	for k := range f.series {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		s := f.series[k]
		var pairs []string
		for i, name := range f.labels {
			pairs = append(pairs, name+`="`+escaper.Replace(s.values[i])+`"`)
		}
		line := func(suffix, value string, extra ...string) {
			all := append(slices.Clone(pairs), extra...)
			labels := ""
			if len(all) > 0 {
				labels = "{" + strings.Join(all, ",") + "}"
			}
			_, _ = fmt.Fprintf(w, "%s%s%s %s\n", f.name, suffix, labels, value)
		}
		if f.kind != "histogram" {
			line("", number(s.value))
			continue
		}
		var total uint64
		for i, c := range s.counts {
			total += c
			le := "+Inf"
			if i < len(f.buckets) {
				le = number(f.buckets[i])
			}
			line("_bucket", strconv.FormatUint(total, 10), `le="`+le+`"`)
		}
		line("_sum", number(s.value))
		line("_count", strconv.FormatUint(total, 10))
	}
}

// Handler serves the registry. before, if set, refreshes gauges on each scrape.
func (r *Registry) Handler(before func(*http.Request)) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if before != nil {
			before(req)
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		r.Write(w)
	}
}
