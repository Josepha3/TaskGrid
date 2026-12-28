package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Josepha3/TaskGrid/internal/jobs"
)

// claimSQL picks and marks one job in a single statement, which is its own
// transaction. FOR UPDATE locks the chosen row until commit; SKIP LOCKED makes
// every other claimer pass over it instead of waiting. A claimer arriving after
// the commit re-checks status = 'queued' and no longer matches.
//
// The sub-select must stay a scalar "id = (...)" so that it runs exactly once.
const claimSQL = `
	UPDATE jobs SET
		status = 'running',
		attempt_count = attempt_count + 1,
		claim_id = gen_random_uuid(),
		worker_id = $1,
		started_at = now(),
		updated_at = now(),
		completed_at = NULL,
		last_error = NULL,
		failure_kind = NULL
	WHERE id = (
		SELECT id FROM jobs
		WHERE status IN ('queued','retrying') AND scheduled_at <= now() AND attempt_count < max_attempts
		ORDER BY priority DESC, scheduled_at, created_at, id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	)
	RETURNING ` + columns + `, claim_id::text`

// Claim takes the next eligible job for workerID. It returns nil when there is
// nothing to do. The claim is committed before Claim returns.
//
// If the connection is lost around the commit, the job can be left running
// with no one executing it; Phase 2 has no recovery for that.
func (s *Store) Claim(ctx context.Context, workerID string) (*jobs.Claim, error) {
	var c jobs.Claim
	var err error
	c.Job, err = scanJob(s.pool.QueryRow(ctx, claimSQL, workerID), &c.ClaimID)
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
