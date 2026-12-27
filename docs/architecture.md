# TaskGrid architecture

Sections are marked **Implemented** or **Planned**. Planned means no code exists.

## Components (Implemented)

```text
client -> API (stateless, N replicas) -> PostgreSQL (source of truth)
                      |                          ^
                      +-- ping only --> Redis    |
                                         workers (N processes x M slots)
```

| Package | Responsibility |
|---|---|
| `cmd/api` | wiring, `migrate` and `healthcheck` subcommands, shutdown |
| `cmd/worker` | worker wiring, signals, `healthcheck` |
| `cmd/bench` | throughput benchmark |
| `internal/worker` | claim loop, concurrency, timeouts, outcomes, shutdown |
| `internal/handlers` | registry and built-in handlers |
| `internal/api` | routing, limits, error mapping, health |
| `internal/jobs` | states, validation, fingerprint, cursor; no I/O |
| `internal/storage` | SQL, error classification, migrations |
| `internal/config`, `internal/logging` | validated environment, `slog` JSON |

The API holds no state between requests, so replicas need no coordination.

## Workers (Implemented)

A process starts exactly `WORKER_CONCURRENCY` goroutines. Each loops: claim one
job, run it, record the outcome. There is no internal queue, so a job is only
claimed when a goroutine is free to run it, and no goroutines are created per
job. An empty queue means a randomised wait; database errors mean exponential
backoff from the poll interval to 15 s. The worker ID is host, PID and a random
suffix.

The registry is a map filled at startup. Handlers get a context and the raw
payload and validate it themselves. Panics on the handler's goroutine are
recovered. Timeouts work by cancelling the context. There is deliberately no
wrapper that gives up on a running handler, since it would keep running and
could overlap with later work.

Results get the same nesting, number and NUL limits as payloads, plus a 2 MiB
cap, before they are stored.

A handler that returns success after its deadline is recorded as `succeeded`,
because the work happened.

## Job claiming (Implemented)

```sql
UPDATE jobs SET status = 'running', attempt_count = attempt_count + 1,
       claim_id = gen_random_uuid(), worker_id = $1, ...
WHERE id = (SELECT id FROM jobs
            WHERE status = 'queued' AND scheduled_at <= now() AND attempt_count < max_attempts
            ORDER BY priority DESC, scheduled_at, created_at, id
            LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING ...
```

**Why two workers cannot claim the same job.** `FOR UPDATE` takes a row lock
held until commit. Another claimer that meets the locked row skips it
(`SKIP LOCKED`) and takes the next one, without waiting. A claimer that reaches
the row after the commit sees, under READ COMMITTED, that the latest version no
longer has `status = 'queued'` and passes over it. Cancellation competes for
the same row lock with its own `status = 'queued'` condition, so exactly one of
cancel and claim succeeds.

Ordering is priority, then due time, then creation time, then id. With
concurrent claimers this is the order of claiming, not of completion, and a
skipped locked row can momentarily let a later job start first.

**Index.** `jobs_claim_idx (priority DESC, scheduled_at, created_at, id) WHERE
status = 'queued'` matches the ORDER BY, so no sort is needed, and it excludes
finished history. Measured with 200,000 finished and 10,000 queued jobs:

```text
Limit -> LockRows -> Index Scan using jobs_claim_idx
  Index Cond: (scheduled_at <= now())
  Buffers: shared hit=4        Execution Time (whole claim): 0.23 ms
```

`scheduled_at` is the second column, so it filters inside the scan but cannot
skip a priority band of future jobs. Index bloat from rows leaving the queue is
reclaimed by autovacuum.

## Job lifecycle

```text
queued -> running -> succeeded
                  -> failed
queued -> cancelled
```

**Planned:** `retrying` and `dead_lettered` exist in the schema and are never
written. Cancelling a running job is not supported (409).

## Failure semantics

A claim commits before the handler starts and no transaction is open while it
runs. The completion update requires the same `claim_id` and
`status = 'running'`, so a stale or foreign writer changes nothing. Saving is
retried with backoff while the database is unavailable, and repeating a save
that already succeeded is harmless.

On SIGTERM the worker stops claiming, waits `WORKER_SHUTDOWN_TIMEOUT`, cancels
the remaining handlers (recorded as `failed`, "interrupted by worker
shutdown"), and allows 5 s more to save outcomes before exiting with an error.
A second signal kills the process. Nothing is ever requeued.

| Event | Result |
|---|---|
| Process killed or crashes mid-job | job stays `running` |
| Database lost mid-job | outcome saved on reconnect, or job stays `running` if the worker stops first |
| Reply to a claim lost | job may be `running` with nobody executing it |
| Side effect done, outcome not saved | the work happened but the job does not show it |

**TaskGrid does not offer exactly-once execution.** Claims prevent two workers
claiming one queued job, nothing more. Error text stored for a job comes only
from fixed messages or `handlers.Error`; other error and panic values are not
persisted or logged, because they may contain payload data.

## Database schema (Implemented)

One table, `jobs`, plus `schema_migrations`. `0001` creates it. `0002` adds
`claim_id`, `worker_id`, `result`, the claim index, and constraints: running
jobs have an owner and start time, queued jobs have no claim, finished jobs have
a completion time, failed jobs have an error of at most 1,000 characters, and
only succeeded jobs have a result. It is additive, so Phase 1 rows and volumes
upgrade in place. Stop old API replicas before relying on the new fields. CHECK constraints enforce the status set, priority and
attempt ranges, an object payload, key and hash being present together, and
completion timestamps for queued and cancelled jobs.

| Index | Purpose |
|---|---|
| unique `(idempotency_key)` where not null | deduplication |
| `(created_at DESC, id DESC)` | listing |
| `(status, created_at DESC, id DESC)` | status filter |
| `(type, created_at DESC, id DESC)` | type filter |

`updated_at` is set by application SQL, not a trigger.

## Idempotency (Implemented)

1. Validate, apply defaults, and re-encode the payload with sorted keys.
2. Hash version, type, priority, max_attempts and payload, plus scheduled_at
   when given (SHA-256). Keys stored by Phase 1 still match.
3. `INSERT ... ON CONFLICT DO NOTHING RETURNING`.
4. No row means the key exists: read it and compare hashes. Equal returns the
   original job (200); different returns 409.

The unique index decides races, so it works across replicas with no
application lock. Under READ COMMITTED a conflicting insert waits for the other
transaction, and the next statement sees its result.

A replay returns the job's **current** state, which may be `cancelled`.
Requests without a key are never deduplicated. Because defaults are applied
before hashing, changing a default later would make an old key conflict with a
request that omits that field.

## Transaction boundaries (Implemented)

| Operation | Boundary |
|---|---|
| Create | single autocommit `INSERT`; a replay adds a separate `SELECT` |
| Cancel | single `UPDATE ... WHERE id AND status = 'queued'`; a follow-up read only explains a failure |
| Get, list | single `SELECT` |
| Claim | single `UPDATE` with a locking sub-select, committed before execution |
| Finish | single conditional `UPDATE` |
| Migrate | one transaction for all pending files, under an advisory lock |

A multi-statement transaction would add nothing to these single-row writes.

The API responds 201 only after PostgreSQL has committed. Durability assumes the
default `synchronous_commit` and `fsync`, and one server with one volume. There
is no replication or backup.

## Timeouts and shutdown (Implemented)

Each request has a deadline (5 s), connections a connect timeout (3 s), sessions
a `statement_timeout`, readiness checks 2 s, and migrations 1 minute. The HTTP
server bounds header, body, write and idle time. On SIGTERM it stops accepting,
drains in-flight requests for up to 10 s, then closes the pools.

## Failure scenarios

| Failure | Behaviour |
|---|---|
| PostgreSQL down | 503 on data endpoints and readiness; liveness stays 200; process can start and recovers by itself |
| Connection lost during commit | 503, outcome unknown; retry with the same key |
| Redis down | no effect on jobs; readiness is 200 and reports it |
| API crash before commit | nothing stored, no success sent |
| API crash after commit | job stored; client retries with the key to learn its id |
| Missing migrations | readiness 503 |
| Edited migration | `migrate` refuses to run |
| Database disk full | insert fails, error returned, never acknowledged |

## PostgreSQL and Redis

PostgreSQL holds all job state (**Implemented**). Redis will carry dispatch
signals and coordination hints (**Planned**). Anything in Redis must be
rebuildable from PostgreSQL, and losing it must not lose an accepted job.

## Crash recovery and dispatch (Planned)

A time-limited lease renewed by heartbeats, with a recovery loop for expired
ones. `claim_id` can serve as the fencing token. Execution will then be **at
least once**, so handlers must be idempotent. Redis notifications may later
reduce polling latency, with polling as the fallback.

## Decisions and trade-offs

| Decision | Benefit | Cost |
|---|---|---|
| PostgreSQL as source of truth | one consistent store | throughput bounded by one primary |
| Status as `text` + CHECK, not an enum | easy to change | slightly larger rows |
| Key and hash on the job row | one atomic insert | keys live as long as jobs |
| Keyset pagination | stable and fast at depth | no page numbers or totals |
| Own small migration runner | no extra dependency | forward-only, no down migrations |
| Separate `migrate` step | replicas do not race to change schema on start | one more step to run |
| Standard library router | fewer dependencies | manual 404/405 handling |
| Redis excluded from submission | no dual write | dispatch must be designed later |
| Polling with `SKIP LOCKED` | no second system to keep consistent | idle queries and latency |
| One claim per free slot | no jobs stranded in a local buffer | one round trip per job |
| IDs from `gen_random_uuid()` | no UUID library | random index locality |
