-- Phase 4: leases, so that jobs of dead workers are recovered.
ALTER TABLE jobs ADD COLUMN lease_expires_at timestamptz;

-- Rows left running by earlier versions get a short lease and are then
-- recovered. Stop old workers before applying this migration.
UPDATE jobs SET lease_expires_at = now() + interval '1 minute' WHERE status = 'running';

ALTER TABLE jobs ADD CONSTRAINT jobs_running_leased
    CHECK (status <> 'running' OR lease_expires_at IS NOT NULL);

CREATE INDEX jobs_lease_idx ON jobs (lease_expires_at) WHERE status = 'running';
