-- Phase 3: retries, dead letters, failure classification, per-job timeouts.
ALTER TABLE jobs
    ADD COLUMN failure_kind    text,
    ADD COLUMN timeout_seconds integer,
    ADD COLUMN requeue_count   integer NOT NULL DEFAULT 0;

ALTER TABLE jobs
    ADD CONSTRAINT jobs_failure_kind_valid CHECK (failure_kind IN
        ('permanent','transient','timeout','panic','shutdown','lease_expired')),
    ADD CONSTRAINT jobs_timeout_range CHECK (timeout_seconds BETWEEN 1 AND 3600),
    DROP CONSTRAINT jobs_finished_completed,
    ADD CONSTRAINT jobs_finished_completed CHECK
        (status NOT IN ('succeeded','failed','dead_lettered') OR completed_at IS NOT NULL),
    DROP CONSTRAINT jobs_failed_has_error,
    ADD CONSTRAINT jobs_failed_has_error CHECK
        (status NOT IN ('failed','retrying','dead_lettered') OR last_error IS NOT NULL);

-- One row per failed attempt. Successful attempts add no writes.
CREATE TABLE job_failures (
    id        bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id    uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt   integer     NOT NULL,
    kind      text        NOT NULL,
    message   text        NOT NULL,
    worker_id text,
    failed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX job_failures_job_idx ON job_failures (job_id, id);

DROP INDEX jobs_claim_idx;
CREATE INDEX jobs_claim_idx ON jobs (priority DESC, scheduled_at, created_at, id)
    WHERE status IN ('queued','retrying');
