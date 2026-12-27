// Package worker claims queued jobs and executes them with a fixed number of
// goroutines ("slots").
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/Josepha3/TaskGrid/internal/handlers"
	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// Store is the queue persistence the engine needs.
type Store interface {
	Claim(ctx context.Context, workerID string) (*jobs.Claim, error)
	Finish(ctx context.Context, jobID, claimID string, o jobs.Outcome) error
}

// Options configures an Engine. All durations must be positive.
type Options struct {
	ID           string // unique per process
	Concurrency  int
	PollInterval time.Duration
	JobTimeout   time.Duration
	// ShutdownGrace is how long active jobs may keep running after a stop.
	ShutdownGrace time.Duration
	// FinalizeTimeout is the extra time, after cancelling handlers, for them
	// to return and for outcomes to be written.
	FinalizeTimeout time.Duration
	// DBTimeout bounds each database call. Keep it above the server-side
	// statement_timeout so the server gives up first.
	DBTimeout  time.Duration
	MaxBackoff time.Duration
}

const maxErrorRunes = 1000

var (
	errJobTimeout = errors.New("job timeout")
	errShutdown   = errors.New("worker shutdown")
)

// Engine runs jobs. Create one with New and call Run once.
type Engine struct {
	opts     Options
	store    Store
	registry *handlers.Registry
	log      *slog.Logger
	active   atomic.Int64
}

// New returns an Engine.
func New(store Store, registry *handlers.Registry, log *slog.Logger, opts Options) *Engine {
	return &Engine{opts: opts, store: store, registry: registry, log: log.With("worker_id", opts.ID)}
}

// Run processes jobs until ctx is cancelled, then shuts down: no new claims,
// ShutdownGrace for active jobs, then cancellation. It returns an error if a
// handler ignored cancellation; the caller should then exit the process, which
// leaves that job in the running state.
func (e *Engine) Run(ctx context.Context) error {
	// Active work must outlive ctx, so it hangs off separate contexts.
	jobCtx, cancelJobs := context.WithCancelCause(context.Background())
	defer cancelJobs(nil)
	writeCtx, cancelWrites := context.WithCancel(context.Background())
	defer cancelWrites()

	var wg sync.WaitGroup
	for range e.opts.Concurrency {
		wg.Go(func() { e.slot(ctx, jobCtx, writeCtx) })
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	<-ctx.Done()
	e.log.Info("stopping", "active_jobs", e.active.Load(), "grace", e.opts.ShutdownGrace.String())

	select {
	case <-done:
		return nil
	case <-time.After(e.opts.ShutdownGrace):
	}
	e.log.Warn("grace period expired, cancelling handlers", "active_jobs", e.active.Load())
	cancelJobs(errShutdown)

	select {
	case <-done:
		return nil
	case <-time.After(e.opts.FinalizeTimeout):
	}
	cancelWrites()
	return fmt.Errorf("shutdown timed out with %d job(s) unfinished; they remain running", e.active.Load())
}

// slot is one worker loop: claim, execute, record.
func (e *Engine) slot(stop, jobCtx, writeCtx context.Context) {
	var backoff time.Duration
	for stop.Err() == nil {
		// Not derived from stop: cancelling a claim mid-commit could strand
		// the job in running.
		ctx, cancel := context.WithTimeout(writeCtx, e.opts.DBTimeout)
		claim, err := e.store.Claim(ctx, e.opts.ID)
		cancel()

		switch {
		case err != nil:
			backoff = e.nextBackoff(backoff)
			e.log.Error("claim failed", "error", err, "retry_in", backoff.String())
			sleep(stop, jitter(backoff))
		case claim == nil:
			backoff = 0
			sleep(stop, jitter(e.opts.PollInterval))
		default:
			backoff = 0
			e.process(jobCtx, writeCtx, claim)
		}
	}
}

func (e *Engine) process(jobCtx, writeCtx context.Context, c *jobs.Claim) {
	e.active.Add(1)
	defer e.active.Add(-1)

	log := e.log.With("job_id", c.Job.ID, "job_type", c.Job.Type, "claim_id", c.ClaimID, "attempt", c.Job.AttemptCount)
	log.Info("job started")
	start := time.Now()
	outcome := e.execute(jobCtx, log, c.Job)
	duration := time.Since(start)

	err := e.record(writeCtx, log, c, &outcome)
	fields := []any{"status", outcome.Status, "duration_ms", duration.Milliseconds()}
	if outcome.Error != "" {
		fields = append(fields, "error", outcome.Error)
	}
	switch {
	case errors.Is(err, jobs.ErrClaimLost):
		log.Warn("outcome discarded: claim no longer owned", fields...)
	case err != nil:
		log.Error("outcome not saved; job remains running", append(fields, "save_error", err)...)
	default:
		log.Info("job finished", fields...)
	}
}

// execute runs the handler and turns whatever happens into an outcome.
func (e *Engine) execute(jobCtx context.Context, log *slog.Logger, job jobs.Job) (out jobs.Outcome) {
	handler, ok := e.registry.Lookup(job.Type)
	if !ok {
		return failed("no handler is registered for this job type")
	}
	if len(job.Payload) > handlers.MaxPayloadBytes {
		return failed("payload exceeds the size limit")
	}
	ctx, cancel := context.WithTimeoutCause(jobCtx, e.opts.JobTimeout, errJobTimeout)
	defer cancel()

	defer func() {
		if p := recover(); p != nil {
			// The panic value may contain payload data, so only its type is logged.
			log.Error("handler panicked", "panic_type", fmt.Sprintf("%T", p), "stack", string(debug.Stack()))
			out = failed("handler panicked")
		}
	}()

	result, err := handler(ctx, job.Payload)
	if err != nil {
		var safe *handlers.Error
		switch {
		case errors.As(err, &safe):
			return failed(safe.Message)
		case errors.Is(context.Cause(ctx), errJobTimeout):
			return failed("execution timeout exceeded")
		case errors.Is(context.Cause(ctx), errShutdown):
			return failed("interrupted by worker shutdown")
		}
		return failed("handler returned an internal error")
	}
	// A result returned after the deadline is still recorded as success: the
	// work, including any side effect, did happen.
	if len(result) > handlers.MaxResultBytes {
		return failed("result exceeds the size limit")
	}
	if result != nil && jobs.CheckResult(result) != nil {
		return failed("result is not storable JSON")
	}
	return jobs.Outcome{Status: jobs.StatusSucceeded, Result: result}
}

// record writes the outcome, retrying while the database is unavailable until
// writeCtx is cancelled at the end of shutdown.
func (e *Engine) record(writeCtx context.Context, log *slog.Logger, c *jobs.Claim, o *jobs.Outcome) error {
	var backoff time.Duration
	for {
		ctx, cancel := context.WithTimeout(writeCtx, e.opts.DBTimeout)
		err := e.store.Finish(ctx, c.Job.ID, c.ClaimID, *o)
		cancel()
		switch {
		case err == nil, errors.Is(err, jobs.ErrClaimLost):
			return err
		case errors.Is(err, jobs.ErrInvalidData) && o.Status == jobs.StatusSucceeded:
			*o = failed("result could not be stored")
			continue
		}
		backoff = e.nextBackoff(backoff)
		log.Error("saving outcome failed", "error", err, "retry_in", backoff.String())
		if !sleep(writeCtx, jitter(backoff)) {
			return err
		}
	}
}

func (e *Engine) nextBackoff(prev time.Duration) time.Duration {
	if prev == 0 {
		return min(e.opts.PollInterval, e.opts.MaxBackoff)
	}
	return min(prev*2, e.opts.MaxBackoff)
}

// jitter spreads wake-ups over [d/2, d] so that slots do not poll in step.
func jitter(d time.Duration) time.Duration {
	return d/2 + rand.N(d/2+1)
}

// sleep waits for d and reports false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func failed(message string) jobs.Outcome {
	return jobs.Outcome{Status: jobs.StatusFailed, Error: sanitize(message)}
}

// sanitize makes a message safe to store: valid UTF-8, one line, bounded.
func sanitize(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(s, "?"))
	if r := []rune(s); len(r) > maxErrorRunes {
		s = string(r[:maxErrorRunes])
	}
	if strings.TrimSpace(s) == "" {
		return "job failed"
	}
	return s
}
