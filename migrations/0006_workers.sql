-- Phase 6: worker registry, for visibility only. Job ownership is decided by
-- leases, never by this table.
CREATE TABLE workers (
    id           text        PRIMARY KEY,
    concurrency  integer     NOT NULL,
    active_jobs  integer     NOT NULL,
    job_types    text[]      NOT NULL,
    draining     boolean     NOT NULL DEFAULT false,
    started_at   timestamptz NOT NULL DEFAULT now(),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz NOT NULL
);
