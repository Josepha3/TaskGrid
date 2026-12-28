package worker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/jobs"
)

func TestRetryDelayGrowsWithinBounds(t *testing.T) {
	o := options()
	o.RetryBase, o.RetryMax = 100*time.Millisecond, time.Second
	e := New(&fakeStore{}, handlers.NewRegistry(), discard(), o)
	for attempt, full := range map[int]time.Duration{
		1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 4: 800 * time.Millisecond,
		5: time.Second, 25: time.Second, 1000: time.Second,
	} {
		for range 50 {
			if d := e.retryDelay(attempt); d < full/2 || d > full {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, full/2, full)
			}
		}
	}
}

func TestPerJobTimeoutOnlyShortens(t *testing.T) {
	r := handlers.NewRegistry()
	var left time.Duration
	r.Register("t", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		d, _ := ctx.Deadline()
		left = time.Until(d)
		return nil, nil
	})
	o := options()
	o.JobTimeout = 10 * time.Second
	e := New(&fakeStore{}, r, discard(), o)
	for seconds, want := range map[int]time.Duration{2: 2 * time.Second, 60: 10 * time.Second} {
		e.execute(context.Background(), discard(), jobs.Job{Type: "t", TimeoutSeconds: &seconds})
		if left > want || left < want-time.Second {
			t.Errorf("timeout_seconds=%d: deadline in %v", seconds, left)
		}
	}
}
