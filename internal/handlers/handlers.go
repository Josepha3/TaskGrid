// Package handlers holds the job handler registry and the built-in handlers.
//
// A handler must honour context cancellation: Go cannot stop a goroutine from
// outside, so a handler that ignores its context keeps its worker slot busy. A
// handler must not panic on goroutines it starts, because only panics on the
// calling goroutine are recovered.
package handlers

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"
)

// Size limits applied to every handler by the worker.
const (
	MaxPayloadBytes = 2 << 20
	MaxResultBytes  = 2 << 20
)

// Limits of the compute handler.
const (
	maxComputeData       = 64 << 10
	maxComputeIterations = 1_000_000
)

// Handler executes one job type. It returns a JSON result (or nil) or an error.
type Handler func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)

// Error is a failure whose message is safe to store and log: it must not
// contain payload contents or secrets. It is permanent unless Retryable. Any
// other error type is recorded as a generic transient failure and retried.
type Error struct {
	Message   string
	Retryable bool
}

func (e *Error) Error() string { return e.Message }

// Registry maps job types to handlers. Register everything before the worker
// starts; it is read-only afterwards.
type Registry struct{ m map[string]Handler }

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{m: map[string]Handler{}} }

// Register adds a handler. It panics on a duplicate, which is a programming
// error that should stop startup.
func (r *Registry) Register(jobType string, h Handler) {
	if _, ok := r.m[jobType]; ok || h == nil {
		panic(fmt.Sprintf("handlers: invalid registration of %q", jobType))
	}
	r.m[jobType] = h
}

// Lookup returns the handler for jobType.
func (r *Registry) Lookup(jobType string) (Handler, bool) {
	h, ok := r.m[jobType]
	return h, ok
}

// Types lists the registered job types in order.
func (r *Registry) Types() []string {
	types := make([]string, 0, len(r.m))
	for t := range r.m {
		types = append(types, t)
	}
	slices.Sort(types)
	return types
}

// Builtin returns a registry with the demonstration handlers.
func Builtin(maxSleep time.Duration) *Registry {
	r := NewRegistry()
	r.Register("echo", Echo)
	r.Register("sleep", Sleep(maxSleep))
	r.Register("compute", Compute)
	r.Register("fail", Fail)
	return r
}

// Echo returns the payload.
func Echo(_ context.Context, payload json.RawMessage) (json.RawMessage, error) {
	return payload, nil
}

// decode parses a payload strictly. Messages never quote the input.
func decode(payload json.RawMessage, into any) error {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return &Error{Message: "invalid payload: unknown field or wrong type"}
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return &Error{Message: "invalid payload: trailing data"}
	}
	return nil
}

// Sleep waits for payload {"duration_ms": n}, at most max.
func Sleep(max time.Duration) Handler {
	return func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		var p struct {
			DurationMS *int64 `json:"duration_ms"`
		}
		if err := decode(payload, &p); err != nil {
			return nil, err
		}
		if p.DurationMS == nil || *p.DurationMS < 0 || *p.DurationMS > max.Milliseconds() {
			return nil, &Error{Message: fmt.Sprintf("invalid payload: duration_ms must be between 0 and %d", max.Milliseconds())}
		}
		t := time.NewTimer(time.Duration(*p.DurationMS) * time.Millisecond)
		defer t.Stop()
		select {
		case <-t.C:
			return json.Marshal(map[string]int64{"slept_ms": *p.DurationMS})
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Compute hashes payload {"data": "...", "iterations": n} with SHA-256, feeding
// each digest into the next round.
func Compute(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p struct {
		Data       *string `json:"data"`
		Iterations *int    `json:"iterations"`
	}
	if err := decode(payload, &p); err != nil {
		return nil, err
	}
	n := 1
	if p.Iterations != nil {
		n = *p.Iterations
	}
	if p.Data == nil || len(*p.Data) > maxComputeData || n < 1 || n > maxComputeIterations {
		return nil, &Error{Message: fmt.Sprintf("invalid payload: need data of at most %d bytes and iterations between 1 and %d",
			maxComputeData, maxComputeIterations)}
	}
	sum := sha256.Sum256([]byte(*p.Data))
	for i := 1; i < n; i++ {
		if i%1024 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		sum = sha256.Sum256(sum[:])
	}
	return json.Marshal(map[string]any{"sha256": hex.EncodeToString(sum[:]), "iterations": n})
}

// Fail returns a controlled error, to exercise failure handling. By default the
// failure is permanent. {"transient": true} makes it retryable, and
// {"succeed_on_attempt": n} fails transiently until attempt n.
func Fail(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p struct {
		Transient        bool `json:"transient"`
		SucceedOnAttempt int  `json:"succeed_on_attempt"`
	}
	_ = json.Unmarshal(payload, &p) // anything else means "fail permanently"
	switch {
	case p.SucceedOnAttempt > 0 && Info(ctx).Attempt >= p.SucceedOnAttempt:
		return json.Marshal(map[string]int{"succeeded_on_attempt": Info(ctx).Attempt})
	case p.SucceedOnAttempt > 0 || p.Transient:
		return nil, &Error{Message: "intentional transient failure", Retryable: true}
	}
	return nil, &Error{Message: "intentional failure requested"}
}

// JobInfo identifies the execution in progress. Handlers with side effects can
// use JobID as an idempotency key, because a job may run more than once.
type JobInfo struct {
	JobID   string
	Attempt int
}

type infoKey struct{}

// WithInfo attaches JobInfo to a handler context.
func WithInfo(ctx context.Context, i JobInfo) context.Context {
	return context.WithValue(ctx, infoKey{}, i)
}

// Info returns the JobInfo of a handler context, or the zero value.
func Info(ctx context.Context) JobInfo {
	i, _ := ctx.Value(infoKey{}).(JobInfo)
	return i
}
