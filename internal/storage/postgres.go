// Package storage implements PostgreSQL persistence for jobs.
package storage

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// Store is a PostgreSQL-backed job store. It is safe for concurrent use.
type Store struct {
	pool       *pgxpool.Pool
	migrations []string
}

// Options bounds the connection pool.
type Options struct {
	MaxConns         int32
	ConnectTimeout   time.Duration
	StatementTimeout time.Duration
}

// Open builds a pool. It does not connect, so the process can start (and
// report not-ready) while the database is down.
func Open(ctx context.Context, databaseURL string, opts Options, files fs.FS) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		// The parse error can echo the URL, which contains the password.
		return nil, errors.New("invalid DATABASE_URL")
	}
	cfg.MaxConns = opts.MaxConns
	cfg.ConnConfig.ConnectTimeout = opts.ConnectTimeout
	ms := strconv.FormatInt(opts.StatementTimeout.Milliseconds(), 10)
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = ms
	cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = ms

	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	return &Store{pool: pool, migrations: names}, nil
}

// Close releases all connections.
func (s *Store) Close() { s.pool.Close() }

// Ready verifies that the database answers and every migration this binary
// ships with has been applied.
func (s *Store) Ready(ctx context.Context) error {
	var n int
	err := s.pool.QueryRow(ctx,
		"SELECT count(*) FROM schema_migrations WHERE version = ANY($1)", s.migrations).Scan(&n)
	if err != nil {
		return classify(err)
	}
	if n != len(s.migrations) {
		return fmt.Errorf("%w: %d of %d migrations applied", jobs.ErrUnavailable, n, len(s.migrations))
	}
	return nil
}

const columns = `id::text, type, payload, status, priority, attempt_count, max_attempts,
	scheduled_at, created_at, updated_at, started_at, completed_at, last_error, idempotency_key,
	worker_id, failure_kind, timeout_seconds, requeue_count, result`

// listColumns leaves results out so that a page stays small.
const listColumns = `id::text, type, payload, status, priority, attempt_count, max_attempts,
	scheduled_at, created_at, updated_at, started_at, completed_at, last_error, idempotency_key,
	worker_id, failure_kind, timeout_seconds, requeue_count, NULL::jsonb`

func scanJob(row pgx.Row, extra ...any) (jobs.Job, error) {
	var j jobs.Job
	dest := []any{
		&j.ID, &j.Type, &j.Payload, &j.Status, &j.Priority, &j.AttemptCount, &j.MaxAttempts,
		&j.ScheduledAt, &j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.CompletedAt, &j.LastError, &j.IdempotencyKey,
		&j.WorkerID, &j.FailureKind, &j.TimeoutSeconds, &j.RequeueCount, &j.Result,
	}
	if err := row.Scan(append(dest, extra...)...); err != nil {
		return jobs.Job{}, err
	}
	return j, nil
}

// Create persists a job and returns once it is committed. With a non-empty key,
// a repeat of the same request returns the original job and created=false; a
// different request under the same key returns ErrIdempotencyConflict.
//
// Both statements run in their own implicit transaction at READ COMMITTED. The
// unique index is the arbiter: ON CONFLICT DO NOTHING waits for a competing
// uncommitted insert, and the following SELECT takes a new snapshot that sees
// the winner.
func (s *Store) Create(ctx context.Context, n jobs.NewJob, key string) (job jobs.Job, created bool, err error) {
	var keyArg *string
	var hash []byte
	if key != "" {
		keyArg = &key
		hash = n.Fingerprint()
	}

	job, err = scanJob(s.pool.QueryRow(ctx, `
		INSERT INTO jobs (type, payload, priority, max_attempts, idempotency_key, request_hash, scheduled_at, timeout_seconds)
		VALUES ($1, $2, $3, $4, $5, $6, GREATEST(COALESCE($7::timestamptz, now()), now()), $8)
		ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING `+columns,
		n.Type, string(n.Payload), n.Priority, n.MaxAttempts, keyArg, hash, n.ScheduledAt, n.TimeoutSeconds))
	if err == nil {
		return job, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, false, classify(err)
	}

	var stored []byte
	job, err = scanJob(s.pool.QueryRow(ctx,
		"SELECT "+columns+", request_hash FROM jobs WHERE idempotency_key = $1", key), &stored)
	if err != nil {
		// Jobs are never deleted, so the conflicting row must exist.
		return jobs.Job{}, false, classify(err)
	}
	if subtle.ConstantTimeCompare(stored, hash) != 1 {
		return jobs.Job{}, false, jobs.ErrIdempotencyConflict
	}
	return job, false, nil
}

// QueueDepth counts jobs waiting to run, stopping at limit.
func (s *Store) QueueDepth(ctx context.Context, limit int) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM
		(SELECT 1 FROM jobs WHERE status IN ('queued','retrying') LIMIT $1) q`, limit).Scan(&n)
	if err != nil {
		return 0, classify(err)
	}
	return n, nil
}

// HasKey reports whether an idempotency key has been used.
func (s *Store) HasKey(ctx context.Context, key string) (bool, error) {
	var found bool
	err := s.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM jobs WHERE idempotency_key = $1)", key).Scan(&found)
	if err != nil {
		return false, classify(err)
	}
	return found, nil
}

// Get returns one job. id must already be a valid UUID.
func (s *Store) Get(ctx context.Context, id string) (jobs.Job, error) {
	j, err := scanJob(s.pool.QueryRow(ctx, "SELECT "+columns+" FROM jobs WHERE id = $1", id))
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, jobs.ErrNotFound
	}
	if err != nil {
		return jobs.Job{}, classify(err)
	}
	return j, nil
}

// List returns jobs newest first. next is nil on the last page.
func (s *Store) List(ctx context.Context, f jobs.ListFilter) (items []jobs.Job, next *jobs.Cursor, err error) {
	var where []string
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	// Only fixed fragments are concatenated; every value is a parameter.
	if f.Status != "" {
		where = append(where, "status = "+arg(string(f.Status)))
	}
	if f.Type != "" {
		where = append(where, "type = "+arg(f.Type))
	}
	if f.After != nil {
		where = append(where, "(created_at, id) < ("+arg(f.After.CreatedAt)+", "+arg(f.After.ID)+"::uuid)")
	}
	q := "SELECT " + listColumns + " FROM jobs"
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	// One extra row tells us whether another page exists.
	q += " ORDER BY jobs.created_at DESC, jobs.id DESC LIMIT " + arg(f.Limit+1)

	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, nil, classify(err)
	}
	defer rows.Close()

	items = make([]jobs.Job, 0, f.Limit)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, nil, classify(err)
		}
		items = append(items, j)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, classify(err)
	}
	if len(items) > f.Limit {
		items = items[:f.Limit]
		last := items[len(items)-1]
		next = &jobs.Cursor{CreatedAt: last.CreatedAt, ID: last.ID}
	}
	return items, next, nil
}

// Cancel atomically moves a queued or retrying job to cancelled. The WHERE
// clause makes the check and the write a single step, so it cannot race a
// claim. When the job is in another state it is returned with
// ErrNotCancellable.
func (s *Store) Cancel(ctx context.Context, id string) (jobs.Job, error) {
	return s.transition(ctx, id, jobs.ErrNotCancellable, `
		UPDATE jobs SET status = 'cancelled', completed_at = now(), updated_at = now()
		WHERE id = $1 AND status IN ('queued','retrying')
		RETURNING `+columns)
}

const requeueSet = `status = 'queued', attempt_count = 0, scheduled_at = now(), updated_at = now(),
	started_at = NULL, completed_at = NULL, claim_id = NULL, worker_id = NULL,
	last_error = NULL, failure_kind = NULL, requeue_count = requeue_count + 1`

// Requeue gives a failed or dead-lettered job a fresh set of attempts.
func (s *Store) Requeue(ctx context.Context, id string) (jobs.Job, error) {
	return s.transition(ctx, id, jobs.ErrNotRetryable,
		"UPDATE jobs SET "+requeueSet+" WHERE id = $1 AND status IN ('failed','dead_lettered') RETURNING "+columns)
}

// RequeueDeadLetters requeues up to limit dead-lettered jobs, optionally of one
// type, and returns how many moved.
func (s *Store) RequeueDeadLetters(ctx context.Context, jobType string, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, "UPDATE jobs SET "+requeueSet+`
		WHERE id IN (SELECT id FROM jobs WHERE status = 'dead_lettered' AND ($1 = '' OR type = $1)
			ORDER BY created_at, id LIMIT $2 FOR UPDATE SKIP LOCKED)`, jobType, limit)
	if err != nil {
		return 0, classify(err)
	}
	return tag.RowsAffected(), nil
}

func (s *Store) transition(ctx context.Context, id string, refused error, query string) (jobs.Job, error) {
	j, err := scanJob(s.pool.QueryRow(ctx, query, id))
	if err == nil {
		return j, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, classify(err)
	}
	current, err := s.Get(ctx, id)
	if err != nil {
		return jobs.Job{}, err
	}
	return current, refused
}

// Failures returns a job's failed attempts, newest first, at most 100.
func (s *Store) Failures(ctx context.Context, id string) ([]jobs.Failure, error) {
	if _, err := s.Get(ctx, id); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT attempt, kind, message, worker_id, failed_at
		FROM job_failures WHERE job_id = $1 ORDER BY id DESC LIMIT 100`, id)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[jobs.Failure])
	if err != nil {
		return nil, classify(err)
	}
	return out, nil
}

// classify separates bad input and outages from programming errors.
func classify(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch {
		case strings.HasPrefix(pgErr.Code, "22"), // data exception, e.g. numeric overflow
			strings.HasPrefix(pgErr.Code, "54"): // program limit, e.g. nesting too deep
			return fmt.Errorf("%w: %w", jobs.ErrInvalidData, err)
		case strings.HasPrefix(pgErr.Code, "08"), // connection
			strings.HasPrefix(pgErr.Code, "53"), // insufficient resources
			strings.HasPrefix(pgErr.Code, "57"), // shutdown, query cancelled
			pgErr.Code == "25006":               // read-only (failover)
			return fmt.Errorf("%w: %w", jobs.ErrUnavailable, err)
		}
		return err
	}
	var netErr net.Error
	var connErr *pgconn.ConnectError
	if errors.As(err, &netErr) || errors.As(err, &connErr) || pgconn.Timeout(err) ||
		pgconn.SafeToRetry(err) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) || isBrokenConn(err) {
		return fmt.Errorf("%w: %w", jobs.ErrUnavailable, err)
	}
	return err
}
