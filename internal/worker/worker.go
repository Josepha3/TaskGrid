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
	"slices"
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
	Claim(ctx context.Context, workerID string, lease time.Duration) (*jobs.Claim, error)
	ClaimOldest(ctx context.Context, workerID string, lease time.Duration) (*jobs.Claim, error)
	Beat(ctx context.Context, w jobs.WorkerInfo, ttl time.Duration) error
	Deregister(ctx context.Context, id string) error
	Renew(ctx context.Context, claimIDs []string, lease time.Duration) ([]string, error)
	Recover(ctx context.Context, limit int) (int64, error)
	Finish(ctx context.Context, jobID, claimID string, o jobs.Outcome) (jobs.Status, error)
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
	// Retry delays grow from RetryBase, doubling up to RetryMax.
	RetryBase time.Duration
	RetryMax  time.Duration
	// Lease is how long a claim survives without renewal. It is renewed three
	// times per lease, and expired leases of any worker are recovered just as
	// often.
	Lease time.Duration
	// Every FairnessEvery-th claim takes the longest-waiting job instead of the
	// highest-priority one. Zero means strict priority.
	FairnessEvery int
	Metrics       *Metrics // optional
}

const maxErrorRunes = 1000

var (
	errJobTimeout = errors.New("job timeout")
	errShutdown   = errors.New("worker shutdown")
	errLeaseLost  = errors.New("lease lost")
)

// Engine runs jobs. Create one with New and call Run once.
type Engine struct {
	opts     Options
	store    Store
	registry *handlers.Registry
	log      *slog.Logger
	active   atomic.Int64

	claims   atomic.Uint64
	mu       sync.Mutex
	inFlight map[string]*execution // by claim id
}

// execution is a job in progress. expiry cancels the handler before the lease
// can run out. It is a timer of its own, so that a hanging database call cannot
// delay it.
type execution struct {
	cancel context.CancelCauseFunc
	expiry *time.Timer
}

// leaseBudget is how long after a claim or renewal was sent the handler may
// keep running. The margin covers cancellation and clock drift.
func (e *Engine) leaseBudget(sent time.Time) time.Duration {
	return time.Until(sent.Add(e.opts.Lease * 5 / 6))
}

// New returns an Engine.
func New(store Store, registry *handlers.Registry, log *slog.Logger, opts Options) *Engine {
	if opts.RetryBase <= 0 {
		opts.RetryBase = time.Second
	}
	if opts.RetryMax <= 0 {
		opts.RetryMax = 5 * time.Minute
	}
	if opts.Lease <= 0 {
		opts.Lease = 30 * time.Second
	}
	return &Engine{opts: opts, store: store, registry: registry, log: log.With("worker_id", opts.ID),
		inFlight: map[string]*execution{}}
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

	// The heartbeat outlives ctx: jobs finishing during shutdown still need
	// their leases.
	beatCtx, stopBeat := context.WithCancel(writeCtx)
	beatDone := make(chan struct{})
	e.announce(beatCtx, false)
	go func() {
		defer close(beatDone)
		var both sync.WaitGroup
		both.Go(func() { e.renewLoop(beatCtx) })
		both.Go(func() { e.maintain(beatCtx, ctx) })
		both.Wait()
	}()
	defer func() { stopBeat(); <-beatDone }()

	if m := e.opts.Metrics; m != nil {
		m.slots.Set(float64(e.opts.Concurrency))
		m.active.Set(0)
		m.recovered.Add(0)
		m.claimErrors.Add(0)
	}

	var wg sync.WaitGroup
	for range e.opts.Concurrency {
		wg.Go(func() { e.slot(ctx, jobCtx, writeCtx) })
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	<-ctx.Done()
	e.log.Info("stopping", "active_jobs", e.active.Load(), "grace", e.opts.ShutdownGrace.String())

	e.announce(writeCtx, true)

	select {
	case <-done:
		e.deregister(writeCtx, stopBeat, beatDone)
		return nil
	case <-time.After(e.opts.ShutdownGrace):
	}
	e.log.Warn("grace period expired, cancelling handlers", "active_jobs", e.active.Load())
	cancelJobs(errShutdown)

	select {
	case <-done:
		e.deregister(writeCtx, stopBeat, beatDone)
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
		sent := time.Now()
		claim, err := e.claim(ctx)
		cancel()

		switch {
		case err != nil:
			if m := e.opts.Metrics; m != nil {
				m.claimErrors.Add(1)
			}
			backoff = e.nextBackoff(backoff)
			e.log.Error("claim failed", "error", err, "retry_in", backoff.String())
			sleep(stop, jitter(backoff))
		case claim == nil:
			backoff = 0
			sleep(stop, jitter(e.opts.PollInterval))
		default:
			backoff = 0
			e.process(jobCtx, writeCtx, claim, sent)
		}
	}
}

func (e *Engine) claim(ctx context.Context) (*jobs.Claim, error) {
	if n := e.opts.FairnessEvery; n > 0 && e.claims.Add(1)%uint64(n) == 0 {
		return e.store.ClaimOldest(ctx, e.opts.ID, e.opts.Lease)
	}
	return e.store.Claim(ctx, e.opts.ID, e.opts.Lease)
}

func (e *Engine) process(jobCtx, writeCtx context.Context, c *jobs.Claim, sent time.Time) {
	e.active.Add(1)
	defer e.active.Add(-1)
	if m := e.opts.Metrics; m != nil {
		m.active.Add(1)
		defer m.active.Add(-1)
		if j := c.Job; j.StartedAt != nil {
			m.wait.Observe(max(j.StartedAt.Sub(j.ScheduledAt).Seconds(), 0))
		}
	}

	log := e.log.With("job_id", c.Job.ID, "job_type", c.Job.Type, "claim_id", c.ClaimID, "attempt", c.Job.AttemptCount)
	log.Info("job started")
	runCtx, cancelRun := context.WithCancelCause(jobCtx)
	defer cancelRun(nil)
	expiry := time.AfterFunc(e.leaseBudget(sent), func() { cancelRun(errLeaseLost) })
	defer expiry.Stop()
	e.mu.Lock()
	e.inFlight[c.ClaimID] = &execution{cancel: cancelRun, expiry: expiry}
	e.mu.Unlock()
	// Removed only after the outcome is saved, so that saving is covered.
	defer func() {
		e.mu.Lock()
		delete(e.inFlight, c.ClaimID)
		e.mu.Unlock()
	}()
	start := time.Now()
	outcome := e.execute(runCtx, log, c.Job)
	duration := time.Since(start)

	if outcome.Status == jobs.StatusFailed {
		outcome.RetryDelay = e.retryDelay(c.Job.AttemptCount)
	}
	status, err := e.record(writeCtx, log, c, &outcome)
	if status == "" {
		status = outcome.Status
	}
	fields := []any{"status", status, "duration_ms", duration.Milliseconds()}
	if outcome.Error != "" {
		fields = append(fields, "error", outcome.Error, "failure_kind", outcome.Kind)
	}
	if m := e.opts.Metrics; m != nil {
		// Only registered names become labels: types are chosen by clients.
		jobType := c.Job.Type
		if _, ok := e.registry.Lookup(jobType); !ok {
			jobType = "unknown"
		}
		m.execution.Observe(duration.Seconds(), jobType)
		if err == nil {
			m.finished.Add(1, jobType, string(status))
		}
		if outcome.Kind != "" {
			m.failures.Add(1, string(outcome.Kind))
		}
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

// renewLoop does nothing but renew, so that nothing else can make renewals late.
func (e *Engine) renewLoop(ctx context.Context) {
	t := time.NewTicker(e.opts.Lease / 4)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			e.renew(ctx)
		}
	}
}

// maintain refreshes the registry entry and recovers abandoned jobs.
func (e *Engine) maintain(ctx, stop context.Context) {
	t := time.NewTicker(e.opts.Lease / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		e.announce(ctx, stop.Err() != nil)
		if stop.Err() == nil {
			e.recover(ctx)
		}
	}
}

// announce refreshes the registry entry. Failures only affect visibility.
func (e *Engine) announce(ctx context.Context, draining bool) {
	ctx, cancel := context.WithTimeout(ctx, min(e.opts.DBTimeout, e.opts.Lease/3))
	defer cancel()
	err := e.store.Beat(ctx, jobs.WorkerInfo{
		ID: e.opts.ID, Concurrency: e.opts.Concurrency, ActiveJobs: int(e.active.Load()),
		JobTypes: e.registry.Types(), Draining: draining,
	}, e.opts.Lease)
	if err != nil {
		e.log.Warn("worker heartbeat failed", "error", err)
	}
}

// deregister stops the heartbeat first so that it cannot re-register.
func (e *Engine) deregister(ctx context.Context, stopBeat context.CancelFunc, beatDone <-chan struct{}) {
	stopBeat()
	<-beatDone
	ctx, cancel := context.WithTimeout(ctx, min(e.opts.DBTimeout, 2*time.Second))
	defer cancel()
	if err := e.store.Deregister(ctx, e.opts.ID); err != nil {
		e.log.Warn("deregistration failed", "error", err)
	}
}

func (e *Engine) renew(ctx context.Context) {
	e.mu.Lock()
	ids := make([]string, 0, len(e.inFlight))
	for id := range e.inFlight {
		ids = append(ids, id)
	}
	e.mu.Unlock()
	if len(ids) == 0 {
		return
	}
	sent := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, min(e.opts.DBTimeout, e.opts.Lease/4))
	owned, err := e.store.Renew(callCtx, ids, e.opts.Lease)
	cancel()
	if err != nil {
		e.log.Error("lease renewal failed", "error", err, "jobs", len(ids))
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	for _, id := range ids {
		x, ok := e.inFlight[id]
		if !ok {
			continue
		}
		if !slices.Contains(owned, id) {
			x.cancel(errLeaseLost) // recovered by another process
		} else {
			x.expiry.Reset(e.leaseBudget(sent))
		}
	}
}

func (e *Engine) recover(ctx context.Context) {
	// Bounded so that a slow recovery cannot make renewals late.
	callCtx, cancel := context.WithTimeout(ctx, min(e.opts.DBTimeout, e.opts.Lease/3))
	defer cancel()
	n, err := e.store.Recover(callCtx, 100)
	if err != nil {
		e.log.Error("lease recovery failed", "error", err)
	} else if n > 0 {
		if m := e.opts.Metrics; m != nil {
			m.recovered.Add(float64(n))
		}
		e.log.Warn("recovered abandoned jobs", "count", n)
	}
}

// execute runs the handler and turns whatever happens into an outcome.
func (e *Engine) execute(jobCtx context.Context, log *slog.Logger, job jobs.Job) (out jobs.Outcome) {
	handler, ok := e.registry.Lookup(job.Type)
	if !ok {
		return failed(jobs.FailurePermanent, "no handler is registered for this job type")
	}
	if len(job.Payload) > handlers.MaxPayloadBytes {
		return failed(jobs.FailurePermanent, "payload exceeds the size limit")
	}
	timeout := e.opts.JobTimeout
	if s := job.TimeoutSeconds; s != nil {
		timeout = min(timeout, time.Duration(*s)*time.Second)
	}
	ctx, cancel := context.WithTimeoutCause(jobCtx, timeout, errJobTimeout)
	defer cancel()
	ctx = handlers.WithInfo(ctx, handlers.JobInfo{JobID: job.ID, Attempt: job.AttemptCount})

	defer func() {
		if p := recover(); p != nil {
			// The panic value may contain payload data, so only its type is logged.
			log.Error("handler panicked", "panic_type", fmt.Sprintf("%T", p), "stack", string(debug.Stack()))
			out = failed(jobs.FailurePanic, "handler panicked")
		}
	}()

	result, err := handler(ctx, job.Payload)
	if err != nil {
		var safe *handlers.Error
		switch {
		case errors.As(err, &safe):
			if safe.Retryable {
				return failed(jobs.FailureTransient, safe.Message)
			}
			return failed(jobs.FailurePermanent, safe.Message)
		case errors.Is(context.Cause(ctx), errJobTimeout):
			return failed(jobs.FailureTimeout, "execution timeout exceeded")
		case errors.Is(context.Cause(ctx), errLeaseLost):
			return failed(jobs.FailureLeaseExpired, "lease lost during execution")
		case errors.Is(context.Cause(ctx), errShutdown):
			return failed(jobs.FailureShutdown, "interrupted by worker shutdown")
		}
		return failed(jobs.FailureTransient, "handler returned an internal error")
	}
	// A result returned after the deadline is still recorded as success: the
	// work, including any side effect, did happen.
	if len(result) > handlers.MaxResultBytes {
		return failed(jobs.FailurePermanent, "result exceeds the size limit")
	}
	if result != nil && jobs.CheckResult(result) != nil {
		return failed(jobs.FailurePermanent, "result is not storable JSON")
	}
	return jobs.Outcome{Status: jobs.StatusSucceeded, Result: result}
}

// record writes the outcome, retrying while the database is unavailable until
// writeCtx is cancelled at the end of shutdown.
func (e *Engine) record(writeCtx context.Context, log *slog.Logger, c *jobs.Claim, o *jobs.Outcome) (jobs.Status, error) {
	var backoff time.Duration
	for {
		ctx, cancel := context.WithTimeout(writeCtx, e.opts.DBTimeout)
		status, err := e.store.Finish(ctx, c.Job.ID, c.ClaimID, *o)
		cancel()
		switch {
		case err == nil, errors.Is(err, jobs.ErrClaimLost):
			return status, err
		case errors.Is(err, jobs.ErrInvalidData) && o.Status == jobs.StatusSucceeded:
			*o = failed(jobs.FailurePermanent, "result could not be stored")
			continue
		}
		backoff = e.nextBackoff(backoff)
		log.Error("saving outcome failed", "error", err, "retry_in", backoff.String())
		if !sleep(writeCtx, jitter(backoff)) {
			return "", err
		}
	}
}

// retryDelay is exponential in the attempt number, with jitter so that jobs
// that failed together do not return together.
func (e *Engine) retryDelay(attempt int) time.Duration {
	d := e.opts.RetryBase
	for i := 1; i < attempt && d < e.opts.RetryMax; i++ {
		d *= 2
	}
	return jitter(min(d, e.opts.RetryMax))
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

func failed(kind jobs.FailureKind, message string) jobs.Outcome {
	return jobs.Outcome{Status: jobs.StatusFailed, Kind: kind, Error: sanitize(message)}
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
