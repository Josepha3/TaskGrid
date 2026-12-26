-- Forward-only migration. Never edit after it has been applied: the runner
-- verifies checksums and refuses to start against a modified file.
CREATE TABLE jobs (
    id              uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    type            text        NOT NULL,
    payload         jsonb       NOT NULL,
    status          text        NOT NULL DEFAULT 'queued',
    priority        smallint    NOT NULL DEFAULT 5,
    attempt_count   integer     NOT NULL DEFAULT 0,
    max_attempts    integer     NOT NULL DEFAULT 3,
    scheduled_at    timestamptz NOT NULL DEFAULT now(),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    completed_at    timestamptz,
    last_error      text,
    idempotency_key text,
    request_hash    bytea,

    CONSTRAINT jobs_type_format CHECK (type ~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$'),
    CONSTRAINT jobs_payload_object CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT jobs_status_valid CHECK (status IN
        ('queued','running','succeeded','failed','retrying','cancelled','dead_lettered')),
    CONSTRAINT jobs_priority_range CHECK (priority BETWEEN 0 AND 10),
    CONSTRAINT jobs_max_attempts_range CHECK (max_attempts BETWEEN 1 AND 25),
    CONSTRAINT jobs_attempt_count_range CHECK (attempt_count BETWEEN 0 AND max_attempts),
    CONSTRAINT jobs_idempotency_pair CHECK ((idempotency_key IS NULL) = (request_hash IS NULL)),
    CONSTRAINT jobs_idempotency_key_length CHECK (char_length(idempotency_key) BETWEEN 1 AND 255),
    CONSTRAINT jobs_queued_not_completed CHECK (status <> 'queued' OR completed_at IS NULL),
    CONSTRAINT jobs_cancelled_completed CHECK (status <> 'cancelled' OR completed_at IS NOT NULL)
);

-- Arbiter for concurrent submissions that carry the same key.
CREATE UNIQUE INDEX jobs_idempotency_key_uniq ON jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- Keyset pagination: newest first, id as tie-breaker.
CREATE INDEX jobs_created_idx ON jobs (created_at DESC, id DESC);
CREATE INDEX jobs_status_created_idx ON jobs (status, created_at DESC, id DESC);
CREATE INDEX jobs_type_created_idx ON jobs (type, created_at DESC, id DESC);
