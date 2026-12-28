package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// fakeStore tests engine behaviour that needs exact control of failures.
// Claiming correctness is tested against real PostgreSQL.
type fakeStore struct {
	mu        sync.Mutex
	queue     []jobs.Job
	outcomes  []jobs.Outcome
	claims    atomic.Int64
	claimErr  error
	finishErr []error // returned in order before succeeding
	renewErr  error
	hang      bool // database calls block until their deadline
	revoked   bool
}

func (f *fakeStore) Renew(ctx context.Context, ids []string, _ time.Duration) ([]string, error) {
	if f.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.renewErr != nil {
		return nil, f.renewErr
	}
	if f.revoked {
		return nil, nil
	}
	return ids, nil
}

func (f *fakeStore) ClaimOldest(ctx context.Context, w string, l time.Duration) (*jobs.Claim, error) {
	return f.Claim(ctx, w, l)
}

func (f *fakeStore) Beat(context.Context, jobs.WorkerInfo, time.Duration) error { return nil }
func (f *fakeStore) Deregister(context.Context, string) error                   { return nil }

func (f *fakeStore) Recover(context.Context, int) (int64, error) { return 0, nil }

func (f *fakeStore) Claim(context.Context, string, time.Duration) (*jobs.Claim, error) {
	f.claims.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	if len(f.queue) == 0 {
		return nil, nil
	}
	j := f.queue[0]
	f.queue = f.queue[1:]
	return &jobs.Claim{Job: j, ClaimID: "c"}, nil
}

func (f *fakeStore) Finish(_ context.Context, _, _ string, o jobs.Outcome) (jobs.Status, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.finishErr) > 0 {
		err := f.finishErr[0]
		f.finishErr = f.finishErr[1:]
		return "", err
	}
	f.outcomes = append(f.outcomes, o)
	return o.Status, nil
}

func (f *fakeStore) done() []jobs.Outcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]jobs.Outcome(nil), f.outcomes...)
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func options() Options {
	return Options{ID: "w", Concurrency: 2, PollInterval: 100 * time.Millisecond, JobTimeout: time.Second,
		ShutdownGrace: time.Second, FinalizeTimeout: time.Second, DBTimeout: time.Second, MaxBackoff: time.Second}
}

func start(f *fakeStore, r *handlers.Registry, o Options) (stop func() error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- New(f, r, discard(), o).Run(ctx) }()
	return func() error { cancel(); return <-done }
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func queued(types ...string) []jobs.Job {
	var out []jobs.Job
	for _, t := range types {
		out = append(out, jobs.Job{ID: t, Type: t, Payload: json.RawMessage(`{}`)})
	}
	return out
}

func TestOutcomes(t *testing.T) {
	r := handlers.NewRegistry()
	r.Register("ok", handlers.Echo)
	r.Register("panic", func(context.Context, json.RawMessage) (json.RawMessage, error) { panic("password=hunter2") })
	r.Register("internal", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		return nil, errors.New("password=hunter2")
	})
	r.Register("big", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`"` + strings.Repeat("a", handlers.MaxResultBytes) + `"`), nil
	})
	for name, raw := range map[string]string{
		"expanding": `[1e100000]`, "nested": strings.Repeat("[", 100000) + strings.Repeat("]", 100000), "garbage": `{`,
	} {
		r.Register(name, func(context.Context, json.RawMessage) (json.RawMessage, error) {
			return json.RawMessage(raw), nil
		})
	}
	r.Register("hang", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	want := map[string]string{
		"ok": "", "panic": "handler panicked", "internal": "handler returned an internal error",
		"big": "result exceeds the size limit", "hang": "execution timeout exceeded",
		"nope":      "no handler is registered for this job type",
		"expanding": "result is not storable JSON", "nested": "result is not storable JSON",
		"garbage": "result is not storable JSON",
	}
	for jobType, message := range want {
		f := &fakeStore{queue: queued(jobType, "ok")}
		o := options()
		o.Concurrency, o.JobTimeout = 1, 50*time.Millisecond
		stop := start(f, r, o)
		waitFor(t, func() bool { return len(f.done()) == 2 }) // the slot survives
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if got := f.done()[0]; got.Error != message || (message == "") != (got.Status == jobs.StatusSucceeded) {
			t.Errorf("%s: %+v", jobType, got)
		}
	}
}

func TestBoundedConcurrency(t *testing.T) {
	var now, peak atomic.Int64
	r := handlers.NewRegistry()
	r.Register("t", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		n := now.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(20 * time.Millisecond)
		now.Add(-1)
		return nil, nil
	})
	f := &fakeStore{queue: queued("t", "t", "t", "t", "t", "t", "t", "t", "t")}
	o := options()
	o.Concurrency = 3
	stop := start(f, r, o)
	waitFor(t, func() bool { return len(f.done()) == 9 })
	_ = stop()
	if peak.Load() != 3 {
		t.Errorf("peak concurrency %d, want 3", peak.Load())
	}
}

func TestEmptyQueueAndOutageDoNotSpin(t *testing.T) {
	for name, err := range map[string]error{"empty": nil, "outage": jobs.ErrUnavailable} {
		f := &fakeStore{claimErr: err}
		o := options()
		o.Concurrency = 1
		stop := start(f, handlers.NewRegistry(), o)
		time.Sleep(450 * time.Millisecond)
		began := time.Now()
		_ = stop()
		if n := f.claims.Load(); n < 2 || n > 10 {
			t.Errorf("%s: %d claims in 450ms", name, n)
		}
		if time.Since(began) > 500*time.Millisecond {
			t.Errorf("%s: slow stop", name)
		}
	}
}

func TestSavingOutcomeIsRetried(t *testing.T) {
	f := &fakeStore{queue: queued("echo"), finishErr: []error{jobs.ErrUnavailable, jobs.ErrUnavailable}}
	stop := start(f, handlers.Builtin(time.Second), options())
	waitFor(t, func() bool { return len(f.done()) == 1 })
	_ = stop()
	if f.done()[0].Status != jobs.StatusSucceeded {
		t.Errorf("%+v", f.done()[0])
	}
}

func TestUnstorableResultFailsTheJob(t *testing.T) {
	f := &fakeStore{queue: queued("echo"), finishErr: []error{jobs.ErrInvalidData}}
	stop := start(f, handlers.Builtin(time.Second), options())
	waitFor(t, func() bool { return len(f.done()) == 1 })
	_ = stop()
	if got := f.done()[0]; got.Status != jobs.StatusFailed || got.Error != "result could not be stored" {
		t.Errorf("%+v", got)
	}
}

func TestShutdown(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	var started atomic.Int64
	r := handlers.NewRegistry()
	r.Register("quick", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		started.Add(1)
		time.Sleep(100 * time.Millisecond)
		return nil, nil
	})
	r.Register("cooperative", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		started.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r.Register("stubborn", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		started.Add(1)
		<-release
		return nil, nil
	})
	o := options()
	o.Concurrency, o.JobTimeout = 1, time.Minute
	o.ShutdownGrace, o.FinalizeTimeout = 300*time.Millisecond, 200*time.Millisecond

	for jobType, want := range map[string]string{"quick": "", "cooperative": "interrupted by worker shutdown", "stubborn": "unfinished"} {
		started.Store(0)
		f := &fakeStore{queue: queued(jobType, "quick")}
		stop := start(f, r, o)
		waitFor(t, func() bool { return started.Load() == 1 })
		err := stop()
		if started.Load() != 1 {
			t.Errorf("%s: claimed after stop", jobType)
		}
		if jobType == "stubborn" {
			if err == nil || !strings.Contains(err.Error(), want) || len(f.done()) != 0 {
				t.Errorf("%s: err=%v outcomes=%v", jobType, err, f.done())
			}
			continue
		}
		if err != nil || len(f.done()) != 1 || f.done()[0].Error != want {
			t.Errorf("%s: err=%v outcomes=%+v", jobType, err, f.done())
		}
	}
}

func TestSanitize(t *testing.T) {
	got := sanitize("a\nb\x00\xff" + strings.Repeat("é", 2000))
	if utf8.RuneCountInString(got) != maxErrorRunes || !utf8.ValidString(got) || strings.ContainsAny(got, "\n\x00") {
		t.Errorf("%.20q", got)
	}
	if sanitize("  ") != "job failed" {
		t.Error("blank message")
	}
}

// A handler is cancelled when its lease is taken away, and also when the
// database cannot be reached for long enough that it may have been.
func TestLostLeaseCancelsHandler(t *testing.T) {
	for name, f := range map[string]*fakeStore{
		"revoked":     {revoked: true},
		"unreachable": {renewErr: jobs.ErrUnavailable},
	} {
		f.queue = queued("hang")
		r := handlers.NewRegistry()
		r.Register("hang", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		o := options()
		o.JobTimeout, o.Lease = time.Minute, 150*time.Millisecond
		stop := start(f, r, o)
		waitFor(t, func() bool { return len(f.done()) == 1 })
		_ = stop()
		if got := f.done()[0]; got.Kind != jobs.FailureLeaseExpired {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

// Even with renewal hanging, the handler is cancelled before the lease expires.
func TestHandlerCancelledBeforeLeaseExpiry(t *testing.T) {
	for name, f := range map[string]*fakeStore{"failing": {renewErr: jobs.ErrUnavailable}, "hanging": {hang: true}} {
		f.queue = queued("wait")
		var ran atomic.Int64
		r := handlers.NewRegistry()
		r.Register("wait", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
			began := time.Now()
			<-ctx.Done()
			ran.Store(int64(time.Since(began)))
			return nil, ctx.Err()
		})
		o := options()
		o.JobTimeout, o.Lease = time.Minute, 1200*time.Millisecond
		stop := start(f, r, o)
		waitFor(t, func() bool { return ran.Load() > 0 })
		_ = stop()
		if d := time.Duration(ran.Load()); d >= o.Lease {
			t.Errorf("%s: ran %v with a %v lease", name, d, o.Lease)
		}
	}
}
