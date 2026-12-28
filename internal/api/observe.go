package api

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/Josepha3/TaskGrid/internal/jobs"
	"github.com/Josepha3/TaskGrid/internal/metrics"
)

// statsTTL is the shortest time statistics are reused. A slow query is reused
// longer, so that reloading takes at most about 5% of one connection's time.
const (
	statsTTL     = 2 * time.Second
	statsTimeout = 10 * time.Second
)

func statsLifetime(cost time.Duration) time.Duration { return max(statsTTL, 20*cost) }

// statsCache keeps scrapes and dashboards from recounting the table each time.
type statsCache struct {
	mu    sync.Mutex
	value jobs.Stats
	err   error
	until time.Time
	load  func(context.Context) (jobs.Stats, error)
}

func (c *statsCache) get(ctx context.Context) (jobs.Stats, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Now().Before(c.until) {
		return c.value, c.err
	}
	began := time.Now()
	// Others wait for this result, so one client leaving must not abort it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), statsTimeout)
	defer cancel()
	c.value, c.err = c.load(ctx)
	// A failure is kept too, so that a query too slow to finish is not rerun
	// by every request.
	c.until = time.Now().Add(statsLifetime(time.Since(began)))
	return c.value, c.err
}

type apiMetrics struct {
	registry                                      metrics.Registry
	requests, duration, submitted, rejected       *metrics.Family
	up, depth, oldest, workers, slots, activeJobs *metrics.Family
}

func newAPIMetrics() *apiMetrics {
	m := &apiMetrics{}
	r := &m.registry
	m.requests = r.Counter("taskgrid_http_requests_total", "HTTP requests.", "route", "code")
	m.duration = r.Histogram("taskgrid_http_request_duration_seconds", "HTTP request latency.", metrics.DefaultBuckets, "route")
	m.submitted = r.Counter("taskgrid_jobs_submitted_total", "Jobs accepted by this process.")
	m.rejected = r.Counter("taskgrid_submissions_rejected_total", "Submissions refused by backpressure.", "reason")
	m.up = r.Gauge("taskgrid_database_up", "1 if the last statistics query succeeded.")
	m.depth = r.Gauge("taskgrid_jobs", "Jobs by status, cluster wide.", "status")
	m.oldest = r.Gauge("taskgrid_oldest_waiting_seconds", "Age of the longest-waiting due job.")
	m.workers = r.Gauge("taskgrid_workers", "Registered workers by status.", "status")
	m.slots = r.Gauge("taskgrid_cluster_slots", "Slots of registered workers, cluster wide.")
	m.activeJobs = r.Gauge("taskgrid_cluster_active_jobs", "Jobs reported running by workers, cluster wide.")
	return m
}

// refresh updates the gauges read from the database.
func (s *server) refresh(r *http.Request) {
	m := s.metrics
	stats, err := s.stats.get(r.Context())
	if err != nil {
		m.up.Set(0)
		return
	}
	workers, err := s.Store.Workers(r.Context())
	if err != nil {
		m.up.Set(0)
		return
	}
	m.up.Set(1)
	for status, n := range stats.Counts {
		m.depth.Set(float64(n), string(status))
	}
	m.oldest.Set(stats.OldestWaitingSeconds)
	byStatus := map[string]int{"active": 0, "draining": 0, "lost": 0}
	var slots, active int
	for _, w := range workers {
		byStatus[w.Status]++
		if w.Status != "lost" {
			slots += w.Concurrency
			active += w.ActiveJobs
		}
	}
	for status, n := range byStatus {
		m.workers.Set(float64(n), status)
	}
	m.slots.Set(float64(slots))
	m.activeJobs.Set(float64(active))
}

func (s *server) statsHandler(w http.ResponseWriter, r *http.Request) {
	stats, err := s.stats.get(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, stats)
}
