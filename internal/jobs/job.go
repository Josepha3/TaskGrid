// Package jobs holds the job domain model: states, validation, request
// fingerprints and pagination cursors. It has no I/O.
package jobs

import (
	"encoding/json"
	"errors"
	"time"
)

// Status is a job lifecycle state.
type Status string

// Job states.
const (
	StatusQueued       Status = "queued"
	StatusRunning      Status = "running"
	StatusSucceeded    Status = "succeeded"
	StatusFailed       Status = "failed"
	StatusRetrying     Status = "retrying"
	StatusCancelled    Status = "cancelled"
	StatusDeadLettered Status = "dead_lettered"
)

// Valid reports whether s is a known state.
func (s Status) Valid() bool {
	switch s {
	case StatusQueued, StatusRunning, StatusSucceeded, StatusFailed,
		StatusRetrying, StatusCancelled, StatusDeadLettered:
		return true
	}
	return false
}

// CanTransition reports whether the running system supports from -> to.
func CanTransition(from, to Status) bool {
	switch from {
	case StatusQueued:
		return to == StatusRunning || to == StatusCancelled
	case StatusRetrying:
		return to == StatusRunning || to == StatusCancelled
	case StatusRunning:
		return to == StatusSucceeded || to == StatusFailed || to == StatusRetrying || to == StatusDeadLettered
	case StatusFailed, StatusDeadLettered:
		return to == StatusQueued // manual retry
	}
	return false
}

// FailureKind classifies why an attempt failed.
type FailureKind string

// Permanent failures are never retried; every other kind is, while attempts
// remain.
const (
	FailurePermanent    FailureKind = "permanent"
	FailureTransient    FailureKind = "transient"
	FailureTimeout      FailureKind = "timeout"
	FailurePanic        FailureKind = "panic"
	FailureShutdown     FailureKind = "shutdown"
	FailureLeaseExpired FailureKind = "lease_expired"
)

// Failure is one failed attempt.
type Failure struct {
	Attempt  int         `json:"attempt"`
	Kind     FailureKind `json:"kind"`
	Message  string      `json:"message"`
	WorkerID *string     `json:"worker_id"`
	FailedAt time.Time   `json:"failed_at"`
}

// Claim is a job owned by one worker. ClaimID is the ownership token and is
// deliberately not part of the API representation.
type Claim struct {
	Job     Job
	ClaimID string
}

// Outcome is the result of one execution. For a failure the store decides the
// next state: failed, retrying or dead_lettered.
type Outcome struct {
	Status     Status          // succeeded or failed
	Result     json.RawMessage // only when succeeded
	Error      string          // only when failed; already sanitised
	Kind       FailureKind     // only when failed
	RetryDelay time.Duration   // wait before the next attempt, if there is one
}

// Job is the durable job record as returned by the API.
type Job struct {
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	Priority       int             `json:"priority"`
	AttemptCount   int             `json:"attempt_count"`
	MaxAttempts    int             `json:"max_attempts"`
	ScheduledAt    time.Time       `json:"scheduled_at"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	StartedAt      *time.Time      `json:"started_at"`
	CompletedAt    *time.Time      `json:"completed_at"`
	LastError      *string         `json:"last_error"`
	IdempotencyKey *string         `json:"idempotency_key"`
	WorkerID       *string         `json:"worker_id"`
	FailureKind    *FailureKind    `json:"failure_kind"`
	TimeoutSeconds *int            `json:"timeout_seconds"`
	RequeueCount   int             `json:"requeue_count"`
	// Result is omitted from list responses.
	Result json.RawMessage `json:"result"`
}

// Domain errors returned by storage.
var (
	ErrNotFound            = errors.New("job not found")
	ErrNotCancellable      = errors.New("job is not cancellable")
	ErrNotRetryable        = errors.New("job is not in a retryable state")
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")
	ErrInvalidData         = errors.New("data rejected by the database")
	ErrUnavailable         = errors.New("database unavailable")
	ErrClaimLost           = errors.New("job is no longer owned by this claim")
)
