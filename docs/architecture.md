# TaskGrid architecture

## Components

```mermaid
flowchart TB
    subgraph API["cmd/api (stateless, N replicas)"]
        H[HTTP handlers, limits, metrics]
        UI[Dashboard files]
    end
    subgraph Worker["cmd/worker (N processes)"]
        S[M slots: claim, run, record]
        L[Lease renewal]
        T[Registry beat and recovery]
    end
    H --> DB[(PostgreSQL: jobs, job_failures, workers)]
    S --> DB
    L --> DB
    T --> DB
```

| Package | Responsibility |
|---|---|
| `internal/jobs` | states, validation, fingerprint, cursor; no I/O |
| `internal/storage` | all SQL, error classification, migrations |
| `internal/worker` | claiming, execution, retries, leases, shutdown |
| `internal/handlers` | handler registry and built-ins |
| `internal/api` | routing, limits, auth, statistics, static files |
| `internal/metrics` | Prometheus text format |
| `internal/config`, `internal/logging` | validated environment, JSON logs |
| `web` | React dashboard |

PostgreSQL is the only source of truth. API replicas and workers never talk to
each other.

## Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running: claim
    queued --> cancelled
    running --> succeeded
    running --> failed: permanent error
    running --> retrying: retryable, attempts left
    running --> dead_lettered: retryable, none left
    retrying --> running: after backoff
    retrying --> cancelled
    failed --> queued: manual retry
    dead_lettered --> queued: manual retry
```

## Claiming

One `UPDATE` with a locking sub-select, committed before the handler starts.
`FOR UPDATE SKIP LOCKED` gives a row to one claimer and makes the others pass
over it instead of waiting. A claimer that arrives after the commit re-checks
the status and no longer matches.

The claim index is `(priority DESC, scheduled_at, created_at, id)` over waiting
jobs, probed once per priority level (0-10) so that delayed jobs of a higher
priority are not walked past. Every `WORKER_FAIRNESS_INTERVAL`th claim takes the
longest-waiting job regardless of priority, so low priorities cannot starve.
With concurrent claimers, ordering is the order of claiming, not completion.

## Leases, fencing and recovery

```mermaid
sequenceDiagram
    participant A as Worker A
    participant DB as PostgreSQL
    participant B as Worker B
    A->>DB: claim (claim_id x, lease 30s)
    A->>DB: renew every 7.5s
    Note over A: crashes or is partitioned
    B->>DB: recover: lease expired, to retrying, claim_id cleared
    B->>DB: claim (claim_id y)
    A--xDB: finish with claim_id x matches nothing
```

- Every claim has a fresh `claim_id`, the fencing token. Renewing and finishing
  require it, so a stale worker cannot change a job it lost.
- Each execution has its own timer that cancels the handler at 5/6 of the lease
  after the last successful renewal was *sent*. It does not depend on the
  database answering.
- Any worker recovers expired leases; `SKIP LOCKED` gives each to one of them.
  An expired lease counts as a failed attempt, so a job that always kills its
  worker ends up dead-lettered.
- If all workers are gone, recovery waits until one starts.

## Delivery guarantees

**At least once** for every accepted job, as long as PostgreSQL keeps its data
and workers eventually run: it is executed until an outcome is saved or its
attempts are used up.

**Not exactly once.** A handler can run again when:

| Event | Why |
|---|---|
| Worker dies after a side effect, before saving | the outcome is unknown |
| Partition or database outage longer than the lease | the job is given to another worker |
| Reply to a claim is lost | the job waits for its lease to expire; an attempt is used |
| Handler ignores cancellation | the old run can overlap the new one |

Fencing protects the stored job, not the outside world. Handlers with side
effects must deduplicate, for example on the job ID. Timing assumes that clock
*rates* are close; lease expiry itself is compared on the database clock.

`Idempotency-Key` deduplicates submissions, not executions.

## Failures, retries, shutdown

Errors are classified as permanent or retryable. The delay before attempt n+1 is
`base * 2^(n-1)`, capped, then jittered to between half and all of it. Stored
error text comes only from fixed messages and `handlers.Error`, since other
errors and panic values may contain payload data.

On SIGTERM a worker stops claiming, marks itself draining, waits
`WORKER_SHUTDOWN_TIMEOUT`, cancels what remains (retried as `shutdown`), saves
outcomes and deregisters.

## Backpressure

The API refuses submissions with 429 when waiting jobs reach `QUEUE_MAX_DEPTH`
(counted at most twice a second, so approximate) or when a process exceeds its
token-bucket rate. A replay of an accepted idempotency key adds no work and is
let through a full queue. Workers only claim when a slot is free, so no job sits
in a local buffer.

## Observability

- JSON logs with request ids, job ids and worker ids, without payloads.
- API `/metrics`: requests, latency, submissions, rejections, jobs by status,
  oldest waiting job, workers and slots.
- Worker `/metrics`: outcomes, failure kinds, execution and queue-wait
  histograms, recoveries, claim errors, slot use.
- The `workers` table is for visibility only; ownership is decided by leases.

## Schema

| Migration | Adds |
|---|---|
| `0001` | `jobs`, idempotency and listing indexes |
| `0002` | claim ownership, results |
| `0003` | retry fields, `job_failures` |
| `0004` | leases |
| `0005` | index for oldest-first claims |
| `0006` | `workers` |
| `0007` | index on completion time |

Migrations are embedded, checksummed, applied in one transaction under an
advisory lock, and forward-only.

## Trade-offs

| Decision | Benefit | Cost |
|---|---|---|
| PostgreSQL as the queue | one store, no dual writes | one primary bounds throughput |
| Polling, not notifications | nothing extra to keep consistent | idle queries, latency |
| One claim per free slot | no stranded local buffer | two commits per job |
| Leases, not connection liveness | survives reconnects and partitions | recovery waits a lease |
| Recovery inside workers | no separate service | none runs when no worker does |
| Hand-written metrics format | no dependency | counters, gauges, histograms only |
| Polling dashboard | simple, survives restarts | up to 2 s stale |
| Count-based statistics | exact | linear in table size |
| Redis unused | fewer failure modes | the service is only health-checked |
