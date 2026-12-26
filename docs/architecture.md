# TaskGrid architecture

Sections are marked **Implemented** or **Planned**. Planned means no code exists.

## Components (Implemented)

```text
client -> API (stateless, N replicas) -> PostgreSQL (source of truth)
                      |
                      +-- ping only --> Redis (unused until dispatch)
```

| Package | Responsibility |
|---|---|
| `cmd/api` | wiring, `migrate` and `healthcheck` subcommands, shutdown |
| `internal/api` | routing, limits, error mapping, health |
| `internal/jobs` | states, validation, fingerprint, cursor; no I/O |
| `internal/storage` | SQL, error classification, migrations |
| `internal/config`, `internal/logging` | validated environment, `slog` JSON |

The API holds no state between requests, so replicas need no coordination.

## Job lifecycle

**Implemented:**

```text
(submit) -> queued -> cancelled
```

No other transition can be triggered. The schema also accepts `running`,
`succeeded`, `failed`, `retrying` and `dead_lettered`.

**Planned** (to be confirmed when workers are designed):

| From | To |
|---|---|
| queued | running |
| running | succeeded, failed, retrying |
| retrying | running, cancelled |
| failed | dead_lettered |

Open questions for later: whether `failed` is terminal or a step before
dead-lettering, and how to cancel a running job (cooperatively).

`jobs.CanTransition` states the Phase 1 rule; `Store.Cancel` enforces it in SQL.

## Database schema (Implemented)

One table, `jobs`, in `migrations/0001_create_jobs.sql`, plus
`schema_migrations`. CHECK constraints enforce the status set, priority and
attempt ranges, an object payload, key and hash being present together, and
completion timestamps for queued and cancelled jobs.

| Index | Purpose |
|---|---|
| unique `(idempotency_key)` where not null | deduplication |
| `(created_at DESC, id DESC)` | listing |
| `(status, created_at DESC, id DESC)` | status filter |
| `(type, created_at DESC, id DESC)` | type filter |

A dispatch index on `(priority, scheduled_at)` is left to the phase that has a
query to use it. `updated_at` is set by application SQL, not a trigger.

## Idempotency (Implemented)

1. Validate, apply defaults, and re-encode the payload with sorted keys.
2. Hash version, type, priority, max_attempts and payload (SHA-256).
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
| Migrate | one transaction for all pending files, under an advisory lock |

A multi-statement transaction would add nothing to the single-row writes. Later
phases will need them, for example to claim with `FOR UPDATE SKIP LOCKED`.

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

## Future workers (Planned)

Independent processes that claim eligible jobs in PostgreSQL, hold a
time-limited lease renewed by heartbeats, and record the outcome. A recovery
loop returns jobs with expired leases. Each claim will need a fencing token so
that a stalled worker cannot overwrite a newer attempt. Redis notifications may
reduce latency, with polling as the fallback. A transactional outbox is one
option for publishing to Redis without a dual-write gap.

## Delivery guarantees

Phase 1 delivers nothing, because nothing executes. Planned execution will be
**at least once**: a worker can finish a side effect and die before recording
it. Handlers must be idempotent. **TaskGrid does not offer exactly-once
execution.** The submission key only deduplicates job creation.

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
| IDs from `gen_random_uuid()` | no UUID library | random index locality |
