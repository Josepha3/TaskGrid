package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// claimSQL picks and marks one job in a single statement, which is its own
// transaction. FOR UPDATE locks the chosen row until commit; SKIP LOCKED makes
// every other claimer pass over it instead of waiting. A claimer arriving after
// the commit re-checks the status and no longer matches. The sub-select must
// stay a scalar "id = (...)" so that it runs exactly once.
//
// The highest priority goes first. The claim index is probed once per priority
// level (0 to 10, fixed by a table constraint): a single scan ordered by
// priority has to walk past every delayed job of a higher priority, so its cost
// grows with the number of them.
const claimSQL = claimUpdate + `
		SELECT next.id FROM generate_series(10, 0, -1) AS level(p)
		CROSS JOIN LATERAL (
			SELECT id FROM jobs
			WHERE status IN ('queued','retrying') AND priority = level.p::smallint
				AND scheduled_at <= now() AND attempt_count < max_attempts
			ORDER BY scheduled_at, created_at, id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		) AS next
		LIMIT 1
	)
	RETURNING ` + columns + `, claim_id::text`

const claimOldestSQL = claimUpdate + `
		SELECT id FROM jobs
		WHERE status IN ('queued','retrying') AND scheduled_at <= now() AND attempt_count < max_attempts
		ORDER BY scheduled_at, created_at, id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	)
	RETURNING ` + columns + `, claim_id::text`

const claimUpdate = `
	UPDATE jobs SET
		status = 'running',
		attempt_count = attempt_count + 1,
		claim_id = gen_random_uuid(),
		worker_id = $1,
		lease_expires_at = now() + make_interval(secs => $2::float8),
		started_at = now(),
		updated_at = now(),
		completed_at = NULL,
		last_error = NULL,
		failure_kind = NULL
	WHERE id = (`

// Claim takes the next eligible job for workerID. It returns nil when there is
// nothing to do. The claim is committed before Claim returns.
//
// If the connection is lost around the commit, the job can be left running
// with no one executing it until its lease expires and Recover returns it.
func (s *Store) Claim(ctx context.Context, workerID string, lease time.Duration) (*jobs.Claim, error) {
	return s.claim(ctx, claimSQL, workerID, lease)
}

// ClaimOldest is Claim for the longest-waiting job, whatever its priority.
func (s *Store) ClaimOldest(ctx context.Context, workerID string, lease time.Duration) (*jobs.Claim, error) {
	return s.claim(ctx, claimOldestSQL, workerID, lease)
}

func (s *Store) claim(ctx context.Context, query, workerID string, lease time.Duration) (*jobs.Claim, error) {
	var c jobs.Claim
	var err error
	c.Job, err = scanJob(s.pool.QueryRow(ctx, query, workerID, lease.Seconds()), &c.ClaimID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, classify(err)
	}
	return &c, nil
}

// The status and retry time are derived inside the update, so the decision uses
// the row's current attempt count. A failed attempt is logged in the same
// statement.
const finishSQL = `
	WITH done AS (
		UPDATE jobs SET
			status = CASE
				WHEN $3::text = 'succeeded' THEN 'succeeded'
				WHEN $6::text = 'permanent' THEN 'failed'
				WHEN attempt_count < max_attempts THEN 'retrying'
				ELSE 'dead_lettered' END,
			scheduled_at = CASE
				WHEN $3::text = 'failed' AND $6::text <> 'permanent' AND attempt_count < max_attempts
				THEN now() + make_interval(secs => $7::float8) ELSE scheduled_at END,
			completed_at = CASE
				WHEN $3::text = 'failed' AND $6::text <> 'permanent' AND attempt_count < max_attempts
				THEN NULL ELSE now() END,
			result = $4::jsonb, last_error = $5::text, failure_kind = $6::text, updated_at = now()
		WHERE id = $1 AND claim_id = $2 AND status = 'running'
		RETURNING id, status, attempt_count, worker_id
	), logged AS (
		INSERT INTO job_failures (job_id, attempt, kind, message, worker_id)
		SELECT id, attempt_count, $6::text, $5::text, worker_id FROM done WHERE $6::text IS NOT NULL
	)
	SELECT status FROM done`

// Finish records the outcome of a claimed job and returns the resulting status.
// It writes only while the job is still running under the same claim, and
// otherwise returns ErrClaimLost. Repeating a call that already succeeded
// changes nothing, so it is safe to retry after a lost reply.
func (s *Store) Finish(ctx context.Context, jobID, claimID string, o jobs.Outcome) (jobs.Status, error) {
	var result, lastError, kind *string
	switch o.Status {
	case jobs.StatusSucceeded:
		if o.Result != nil {
			r := string(o.Result)
			result = &r
		}
	case jobs.StatusFailed:
		k := string(o.Kind)
		if k == "" {
			k = string(jobs.FailurePermanent)
		}
		lastError, kind = &o.Error, &k
	default:
		return "", fmt.Errorf("invalid outcome status %q", o.Status)
	}
	var status jobs.Status
	err := s.pool.QueryRow(ctx, finishSQL, jobID, claimID, string(o.Status), result, lastError, kind,
		o.RetryDelay.Seconds()).Scan(&status)
	if err == nil {
		return status, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", classify(err)
	}
	err = s.pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1 AND claim_id = $2
		AND status <> 'running' AND failure_kind IS NOT DISTINCT FROM $3::text`,
		jobID, claimID, kind).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", jobs.ErrClaimLost
	}
	if err != nil {
		return "", classify(err)
	}
	return status, nil
}

// Renew extends the leases of the given claims and returns the claim ids that
// are still owned. A claim that is missing from the result has been recovered
// by another process.
func (s *Store) Renew(ctx context.Context, claimIDs []string, lease time.Duration) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE jobs SET lease_expires_at = now() + make_interval(secs => $2::float8)
		WHERE claim_id = ANY($1::uuid[]) AND status = 'running'
		RETURNING claim_id::text`, claimIDs, lease.Seconds())
	if err != nil {
		return nil, classify(err)
	}
	owned, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, classify(err)
	}
	return owned, nil
}

// Recover releases up to limit running jobs whose lease has expired: they are
// retried, or dead-lettered when no attempts remain. Any number of processes
// may call it; SKIP LOCKED gives each expired job to exactly one of them.
// Clearing claim_id fences off the previous owner.
func (s *Store) Recover(ctx context.Context, limit int) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `
		WITH expired AS (
			SELECT id, worker_id FROM jobs
			WHERE status = 'running' AND lease_expires_at < now()
			ORDER BY lease_expires_at LIMIT $1 FOR UPDATE SKIP LOCKED
		), released AS (
			UPDATE jobs j SET
				status = CASE WHEN j.attempt_count < j.max_attempts THEN 'retrying' ELSE 'dead_lettered' END,
				completed_at = CASE WHEN j.attempt_count < j.max_attempts THEN NULL ELSE now() END,
				scheduled_at = now(), updated_at = now(), claim_id = NULL,
				failure_kind = 'lease_expired',
				last_error = 'worker stopped renewing its lease'
			FROM expired e WHERE j.id = e.id
			RETURNING j.id, j.attempt_count, e.worker_id
		), logged AS (
			INSERT INTO job_failures (job_id, attempt, kind, message, worker_id)
			SELECT id, attempt_count, 'lease_expired', 'worker stopped renewing its lease', worker_id FROM released
		)
		SELECT count(*) FROM released`, limit).Scan(&n)
	if err != nil {
		return 0, classify(err)
	}
	if _, err := s.pool.Exec(ctx, "DELETE FROM workers WHERE expires_at < now() - interval '1 hour'"); err != nil {
		return n, classify(err)
	}
	return n, nil
}
