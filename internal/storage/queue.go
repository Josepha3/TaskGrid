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
		last_error = NULL
	WHERE id = (
		SELECT id FROM jobs
		WHERE status = 'queued' AND scheduled_at <= now() AND attempt_count < max_attempts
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

// Finish records the outcome of a claimed job. It writes only while the job is
// still running under the same claim, and otherwise returns ErrClaimLost.
// Repeating a call that already succeeded returns nil, so it is safe to retry
// after a lost reply.
func (s *Store) Finish(ctx context.Context, jobID, claimID string, o jobs.Outcome) error {
	if !jobs.CanTransition(jobs.StatusRunning, o.Status) {
		return fmt.Errorf("invalid outcome status %q", o.Status)
	}
	var result, lastError *string
	if o.Status == jobs.StatusSucceeded && o.Result != nil {
		r := string(o.Result)
		result = &r
	}
	if o.Status == jobs.StatusFailed {
		lastError = &o.Error
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET status = $3, result = $4, last_error = $5,
			completed_at = now(), updated_at = now()
		WHERE id = $1 AND claim_id = $2 AND status = 'running'`,
		jobID, claimID, string(o.Status), result, lastError)
	if err != nil {
		return classify(err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var recorded bool
	err = s.pool.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1 AND claim_id = $2 AND status = $3)",
		jobID, claimID, string(o.Status)).Scan(&recorded)
	if err != nil {
		return classify(err)
	}
	if !recorded {
		return jobs.ErrClaimLost
	}
	return nil
}
