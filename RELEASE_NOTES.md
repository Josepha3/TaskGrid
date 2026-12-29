# Release notes

## 1.0.0 (not yet released)

### Added
- Retries with backoff and jitter, failure classification and history,
  dead-letter queue, per-job `timeout_seconds`.
- Leases, heartbeats, recovery of abandoned jobs, fencing.
- Priority fairness, queue capacity, submission rate limiting.
- Worker registry, Prometheus metrics, statistics API.
- React dashboard, demo mode, optional API token, cross-origin protection.
- Benchmark and fault-injection scenarios, CI, optional Prometheus service.

### Changed behaviour
- A retryable failure on the last attempt ends as `dead_lettered`, not `failed`.
- A job interrupted by shutdown is retried instead of failing.
- A killed worker's job is recovered instead of staying `running`.
- Submissions can be refused with 429 (queue capacity defaults to 100,000).
- Compose services receive additional settings; see `.env.example`.

### Upgrading
Stop old API and worker processes before migrating (see the README). Migrations
`0003` to `0007` are forward-only.

### Fixed during review
- A partitioned worker could keep running a job past its lease.
- Claims slowed down in proportion to delayed higher-priority jobs.
- Cancelled retries were counted in execution latency; failed statistics
  queries were not cached.
