-- Phase 5: index for claiming the longest-waiting job regardless of priority.
CREATE INDEX jobs_claim_age_idx ON jobs (scheduled_at, created_at, id)
    WHERE status IN ('queued','retrying');
