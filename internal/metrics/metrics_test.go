package metrics

import (
	"strings"
	"testing"
)

func TestExposition(t *testing.T) {
	var r Registry
	c := r.Counter("c_total", "a counter", "kind")
	c.Add(1, "b")
	c.Add(2, `a"\`)
	h := r.Histogram("h_seconds", "a histogram", []float64{1, 2})
	for _, v := range []float64{0.5, 1, 1.5, 9} {
		h.Observe(v)
	}
	var out strings.Builder
	r.Write(&out)
	want := `# HELP c_total a counter
# TYPE c_total counter
c_total{kind="a\"\\"} 2
c_total{kind="b"} 1
# HELP h_seconds a histogram
# TYPE h_seconds histogram
h_seconds_bucket{le="1"} 2
h_seconds_bucket{le="2"} 3
h_seconds_bucket{le="+Inf"} 4
h_seconds_sum 12
h_seconds_count 4
`
	if out.String() != want {
		t.Errorf("got:\n%s", out.String())
	}
}
