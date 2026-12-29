//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/jobs"
	"github.com/Josepha3/TaskGrid/internal/storage"
	"github.com/Josepha3/TaskGrid/internal/worker"
)

func startRetrying(t *testing.T, s *storage.Store, base time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	e := worker.New(s, handlers.Builtin(time.Second), slog.New(slog.NewTextHandler(io.Discard, nil)), worker.Options{
		ID: "r", Concurrency: 2, PollInterval: 10 * time.Millisecond, JobTimeout: 5 * time.Second,
		ShutdownGrace: time.Second, FinalizeTimeout: time.Second, DBTimeout: 3 * time.Second,
		MaxBackoff: 100 * time.Millisecond, RetryBase: base, RetryMax: time.Minute,
	})
	go func() { done <- e.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

func failures(t *testing.T, s *storage.Store, id string) []jobs.Failure {
	t.Helper()
	f, err := s.Failures(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestRetriesThenSucceeds(t *testing.T) {
	s := openStore(t, newSchema(t))
	id := add(t, s, `{"type":"fail","payload":{"succeed_on_attempt":3},"max_attempts":5}`).ID
	start := time.Now()
	startRetrying(t, s, 100*time.Millisecond)
	j := await(t, s, id, jobs.StatusSucceeded)
	if j.AttemptCount != 3 || j.LastError != nil || j.FailureKind != nil {
		t.Fatalf("%+v", j)
	}
	// Two backoffs of at least half of 100ms and 200ms.
	if time.Since(start) < 150*time.Millisecond {
		t.Error("retries did not wait")
	}
	f := failures(t, s, id)
	if len(f) != 2 || f[0].Attempt != 2 || f[1].Attempt != 1 || f[0].Kind != jobs.FailureTransient {
		t.Fatalf("history: %+v", f)
	}
}

func TestExhaustedRetriesAreDeadLetteredAndCanBeRequeued(t *testing.T) {
	dbURL := newSchema(t)
	s := openStore(t, dbURL)
	id := add(t, s, `{"type":"fail","payload":{"transient":true},"max_attempts":3}`).ID
	permanent := add(t, s, `{"type":"fail","payload":{}}`).ID
	startRetrying(t, s, 10*time.Millisecond)

	j := await(t, s, id, jobs.StatusDeadLettered)
	if j.AttemptCount != 3 || j.CompletedAt == nil || len(failures(t, s, id)) != 3 {
		t.Fatalf("%+v", j)
	}
	p := await(t, s, permanent, jobs.StatusFailed)
	if p.AttemptCount != 1 || *p.FailureKind != jobs.FailurePermanent {
		t.Fatalf("permanent failures must not be retried: %+v", p)
	}

	e := newEnv(t, dbURL, "")
	r := e.do("GET", "/api/v1/jobs/"+id+"/failures", "", nil)
	e.expect(r, 200)
	var body struct{ Failures []jobs.Failure }
	if err := json.Unmarshal(r.body, &body); err != nil || len(body.Failures) != 3 {
		t.Fatalf("%s", r.body)
	}
	r = e.do("POST", "/api/v1/dead-letters/retry", "", nil)
	e.expect(r, 200)
	if string(r.body) != "{\"requeued\":1}\n" {
		t.Fatalf("%s", r.body)
	}
	// It runs again with a fresh budget, then dead-letters again.
	await(t, s, id, jobs.StatusDeadLettered)
	if j := get(t, s, id); j.RequeueCount != 1 || j.AttemptCount != 3 || len(failures(t, s, id)) != 6 {
		t.Fatalf("%+v", j)
	}
	e.expect(e.do("POST", "/api/v1/jobs/"+permanent+"/retry", "", nil), 200)
	await(t, s, permanent, jobs.StatusFailed)
}

func TestRetryingJobWaitsAndCanBeCancelled(t *testing.T) {
	s := openStore(t, newSchema(t))
	id := add(t, s, `{"type":"fail","payload":{"transient":true}}`).ID
	startRetrying(t, s, time.Minute)
	j := await(t, s, id, jobs.StatusRetrying)
	if d := time.Until(j.ScheduledAt); d < 20*time.Second || d > time.Minute || j.CompletedAt != nil {
		t.Fatalf("next attempt in %v: %+v", d, j)
	}
	if c := claim(t, s, "w"); c != nil {
		t.Fatal("claimed before its backoff ended")
	}
	if _, err := s.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Requeue(context.Background(), id); !errors.Is(err, jobs.ErrNotRetryable) {
		t.Fatalf("cancelled jobs are not retryable: %v", err)
	}
}

func TestPerJobTimeoutDeadLetters(t *testing.T) {
	s := openStore(t, newSchema(t))
	// The built-in sleep is capped at 1s here, so register a longer wait.
	slow := add(t, s, `{"type":"wait","payload":{},"timeout_seconds":1,"max_attempts":1}`).ID
	r := handlers.NewRegistry()
	r.Register("wait", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	startEngine(t, s, r, "w", 1) // worker timeout is 500ms, shorter than the job's
	j := await(t, s, slow, jobs.StatusDeadLettered)
	if *j.FailureKind != jobs.FailureTimeout || *j.TimeoutSeconds != 1 {
		t.Fatalf("%+v", j)
	}
}

func TestHeartbeatKeepsLongJobsAlive(t *testing.T) {
	s := openStore(t, newSchema(t))
	id := add(t, s, `{"type":"sleep","payload":{"duration_ms":7000},"max_attempts":2}`).ID
	for _, name := range []string{"a", "b"} {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		e := worker.New(s, handlers.Builtin(10*time.Second), slog.New(slog.NewTextHandler(io.Discard, nil)), worker.Options{
			ID: name, Concurrency: 1, PollInterval: 20 * time.Millisecond, JobTimeout: 30 * time.Second,
			ShutdownGrace: time.Second, FinalizeTimeout: time.Second, DBTimeout: 3 * time.Second,
			MaxBackoff: time.Second, Lease: 3 * time.Second,
		})
		go func() { done <- e.Run(ctx) }()
		t.Cleanup(func() { cancel(); <-done })
	}
	// More than two leases long, with a second worker ready to recover it. The
	// lease leaves 750ms per renewal, which a slow CI disk needs.
	if j := await(t, s, id, jobs.StatusSucceeded); j.AttemptCount != 1 {
		t.Fatalf("%+v", j)
	}
}

func TestRecoveryFencesTheOldOwner(t *testing.T) {
	s := openStore(t, newSchema(t))
	ctx := context.Background()
	id := add(t, s, `{"type":"echo","payload":{},"max_attempts":2}`).ID
	old, err := s.Claim(ctx, "old", time.Millisecond)
	if err != nil || old == nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)

	// Concurrent recoverers release it exactly once.
	var total atomic.Int64
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			n, err := s.Recover(ctx, 100)
			if err != nil {
				t.Error(err)
			}
			total.Add(n)
		})
	}
	wg.Wait()
	if total.Load() != 1 || len(failures(t, s, id)) != 1 {
		t.Fatalf("recovered %d times", total.Load())
	}
	ok := jobs.Outcome{Status: jobs.StatusSucceeded}
	if _, err := s.Finish(ctx, id, old.ClaimID, ok); !errors.Is(err, jobs.ErrClaimLost) {
		t.Fatalf("stale owner before reclaim: %v", err)
	}
	fresh, err := s.Claim(ctx, "new", time.Minute)
	if err != nil || fresh == nil {
		t.Fatal(err)
	}
	if owned, err := s.Renew(ctx, []string{old.ClaimID, fresh.ClaimID}, time.Minute); err != nil || len(owned) != 1 || owned[0] != fresh.ClaimID {
		t.Fatalf("renew: %v %v", owned, err)
	}
	if _, err := s.Finish(ctx, id, old.ClaimID, ok); !errors.Is(err, jobs.ErrClaimLost) {
		t.Fatalf("stale owner after reclaim: %v", err)
	}
	// Losing the last attempt dead-letters the job.
	s2 := add(t, s, `{"type":"echo","payload":{},"max_attempts":1}`).ID
	if _, err := s.Claim(ctx, "old", time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := s.Recover(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if got := get(t, s, s2).Status; got != jobs.StatusDeadLettered {
		t.Fatalf("status %s", got)
	}
}
