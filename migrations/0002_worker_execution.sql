-- Phase 2: claim ownership, execution results and the claim index.
-- Existing Phase 1 rows (queued or cancelled) satisfy every new constraint.
ALTER TABLE jobs
    ADD COLUMN claim_id  uuid,
    ADD COLUMN worker_id text,
    ADD COLUMN result    jsonb;

ALTER TABLE jobs
    ADD CONSTRAINT jobs_running_owned CHECK (status <> 'running' OR
        (claim_id IS NOT NULL AND worker_id IS NOT NULL
         AND started_at IS NOT NULL AND completed_at IS NULL)),
    ADD CONSTRAINT jobs_queued_unclaimed CHECK (status <> 'queued' OR claim_id IS NULL),
    ADD CONSTRAINT jobs_finished_completed CHECK
        (status NOT IN ('succeeded','failed') OR completed_at IS NOT NULL),
    ADD CONSTRAINT jobs_failed_has_error CHECK (status <> 'failed' OR last_error IS NOT NULL),
    ADD CONSTRAINT jobs_result_only_succeeded CHECK (result IS NULL OR status = 'succeeded'),
    ADD CONSTRAINT jobs_last_error_bounded CHECK (char_length(last_error) <= 1000);

-- Holds only queued rows, in claim order, so it stays small however large the
-- job history grows.
CREATE INDEX jobs_claim_idx ON jobs (priority DESC, scheduled_at, created_at, id)
    WHERE status = 'queued';
