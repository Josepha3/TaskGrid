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

// All states the schema permits. retrying and dead_lettered are reserved for
// later phases and are never written.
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
	case StatusRunning:
		return to == StatusSucceeded || to == StatusFailed
	}
	return false
}

// Claim is a job owned by one worker. ClaimID is the ownership token and is
// deliberately not part of the API representation.
type Claim struct {
	Job     Job
	ClaimID string
}

// Outcome is the terminal result of one execution.
type Outcome struct {
	Status Status
	Result json.RawMessage // only when succeeded
	Error  string          // only when failed; already sanitised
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
	// Result is omitted from list responses.
	Result json.RawMessage `json:"result"`
}

// Domain errors returned by storage.
var (
	ErrNotFound            = errors.New("job not found")
	ErrNotCancellable      = errors.New("job is not cancellable")
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")
	ErrInvalidData         = errors.New("data rejected by the database")
	ErrUnavailable         = errors.New("database unavailable")
	ErrClaimLost           = errors.New("job is no longer owned by this claim")
)
