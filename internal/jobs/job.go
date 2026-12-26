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

// All states the schema permits. In Phase 1 only queued and cancelled are
// ever written; the others are reserved for later phases.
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
// Phase 1 supports exactly one transition.
func CanTransition(from, to Status) bool {
	return from == StatusQueued && to == StatusCancelled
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
}

// Domain errors returned by storage.
var (
	ErrNotFound            = errors.New("job not found")
	ErrNotCancellable      = errors.New("job is not cancellable")
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")
	ErrInvalidData         = errors.New("data rejected by the database")
	ErrUnavailable         = errors.New("database unavailable")
)
