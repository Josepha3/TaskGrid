-- Phase 7: recent completions, for throughput and latency statistics.
CREATE INDEX jobs_completed_idx ON jobs (completed_at) WHERE completed_at IS NOT NULL;
