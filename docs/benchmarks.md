# Benchmarks and fault injection

**These are synthetic workloads on a small shared virtual machine. They show
relative behaviour, not what a production deployment would do.** Jobs are
`echo` or short sleeps, so the numbers are queue overhead, not application work.

## Environment of the numbers below

2 logical CPUs (Intel Xeon @ 2.10GHz), 8 GB RAM, Linux, Go 1.27.5, PostgreSQL
16.16 on the same machine with `fsync=on`, `synchronous_commit=on`,
`shared_buffers=128MB`. Client, workers and database share the two CPUs. One
run each; repeat runs vary by roughly 10 to 20%.

## Reproducing

```sh
docker compose stop worker          # nothing else should use the database
./scripts/bench.sh -jobs 10000 -slots 1,8 -processes 2x8,4x8
./scripts/bench.sh -scenario backlog -sizes 10000,100000,1000000
./scripts/bench.sh -scenario latency -rate 200 -seconds 15
./scripts/bench.sh -scenario submit -jobs 1000
./scripts/bench.sh -scenario chaos -jobs 2000
```

`BENCH_DATABASE_URL` selects another PostgreSQL. Every run works in a temporary
schema that is dropped afterwards.

## Throughput (drain a seeded backlog)

"run ms" is from claim to saved outcome per job, p50/p95/p99.

| Processes x slots | Jobs | jobs/s | run ms | Duplicates |
|---|---|---|---|---|
| 1 x 1 | 10,000 | 884 | 0.6/0.8/1.3 | 0 |
| 1 x 8 | 10,000 | 2061 | 1.7/3.3/4.3 | 0 |
| 2 x 8 | 10,000 | 2251 | 3.2/6.4/8.6 | 0 |
| 4 x 8 | 10,000 | 1886 | 7.4/17.6/25.1 | 0 |
| 1 x 8 | 100,000 | 1698 | 2.1/4.9/6.9 | 0 |
| 4 x 8 | 100,000 | 1858 | 7.7/18.3/26.9 | 0 |

The 100,000-job runs predate the claim change below, which did not measurably
change throughput. A full drain of 1,000,000 jobs was not run; 1,000,000 is
covered by the backlog measurements.

**Scaling is limited here by the two CPUs.** Going past one process with 8
slots gains little and then loses. Turning `synchronous_commit` off changed
results by less than run-to-run variation (1 x 8: 1888 on, 2164 off; 2 x 8:
2601 on, 2325 off), so commit flushing is not the limit on this machine and
batching commits was not attempted.

## Latency at a steady 200 jobs/s (submission to completion)

| Workers | p50 | p95 | p99 |
|---|---|---|---|
| 1 x 4 | 3.8 ms | 10.6 ms | 13.0 ms |
| 4 x 4 | 2.2 ms | 4.7 ms | 6.7 ms |

## Concurrent HTTP submission

Every idempotency key is sent twice. Each run made 1,000 jobs from 2,000
requests: 1,000 `201` and 1,000 `200`.

| Clients | requests/s | p50 | p95 | p99 |
|---|---|---|---|---|
| 1 | 1858 | 0.53 ms | 0.77 ms | 1.09 ms |
| 8 | 4164 | 1.67 ms | 3.51 ms | 5.00 ms |
| 32 | 4428 | 6.77 ms | 12.22 ms | 17.16 ms |

## Operations against a large backlog (p50)

| Backlog | claim + finish | queue depth check | statistics | list 50 |
|---|---|---|---|---|
| 10,000 | 0.99 ms | 1.17 ms | 3.3 ms | 0.17 ms |
| 100,000 | 1.02 ms | 10.95 ms | 14.5 ms | 0.23 ms |
| 1,000,000 | 1.07 ms | 12.76 ms | 277 ms | 0.36 ms |

## Optimization: claiming past delayed jobs

**Found:** with as many delayed jobs of a higher priority as due jobs, claim
time grew with the backlog. One index scan ordered by `(priority, scheduled_at)`
has to step over every not-yet-due entry of the higher priorities.

**Change:** probe the same index once per priority level (there are 11).

| Delayed jobs ahead | before, p50 / p95 | after, p50 / p95 |
|---|---|---|
| 10,000 | 1.11 / 1.37 ms | 1.00 / 1.32 ms |
| 100,000 | 2.60 / 3.09 ms | 1.03 / 1.40 ms |
| 1,000,000 | 26.44 / 33.50 ms | 1.23 / 1.79 ms |

Both columns are the same benchmark, machine and settings. Reproduce with
`-scenario backlog` (the "claim, delayed ahead" line).

**Also:** statistics count the whole table, which is inherently linear. The API
reuses a result for at least 2 s and for 20 times what it cost to compute, so a
slow count uses at most about 5% of one connection. It does not make the query
faster.

## Fault injection

2,000 jobs of 20 ms each per fault, 3 worker processes of 8 slots, 3 s lease.

| Fault | Lost | Run more than once | Recovered leases | All finished in |
|---|---|---|---|---|
| none | 0 | 0 | 0 | 2.4 s |
| `SIGKILL` of one worker | 0 | 8 | 8 (within 3.3 s) | 4.0 s |
| database unreachable 5 s (TCP proxy) | 0 | 8 | 8 (within 5.3 s) | 7.8 s |

Re-execution is expected: delivery is **at least once**. A mix of transient,
permanent and succeed-on-second-try failures ended with exactly the expected
1,000 succeeded, 500 failed, 500 dead-lettered and 2,500 failure records.

Separately, PostgreSQL itself was stopped for 6 s and started again while three
workers were processing 2,000 jobs of 50 ms. All workers stayed up, all 2,000
jobs succeeded and no failed attempt was recorded. This was a manual, single run.

## Local WSL2 Verification — December 29, 2026

### Environment

- Windows 11 / WSL2 Ubuntu
- Intel Core Ultra 9 288V, 8 logical CPUs
- Go 1.27.5
- PostgreSQL 16.10
- Docker Compose
- synchronous_commit=on

### Throughput

| Workers x Slots | Jobs | Jobs/sec |
|---|---:|---:|
| 1 x 1 | 10,000 | 223 |
| 1 x 2 | 10,000 | 562 |
| 1 x 4 | 10,000 | 691 |
| 1 x 8 | 10,000 | 971 |
| 2 x 8 | 10,000 | 1,207 |
| 4 x 8 | 10,000 | 1,341 |
| 1 x 8 | 100,000 | 905 |
| 4 x 8 | 100,000 | 1,240 |

All 260,000 jobs succeeded across eight runs,
with zero failures or duplicate executions.
Peak measured speedup: 6.02x.

### Backlog Scalability

| Backlog | Median Claim Latency | Median Statistics Latency |
|---|---:|---:|
| 10,000 | 3.70 ms | 5.97 ms |
| 100,000 | 3.25 ms | 12.91 ms |
| 1,000,000 | 3.25 ms | 223.17 ms |

Claim latency remained approximately constant across
a 100x increase in backlog size.

### End-to-End Latency

At 200 jobs/sec with four worker processes and
four slots per process:

- p50: 4.5 ms
- p95: 30.0 ms
- p99: 55.1 ms
- 4,000/4,000 jobs succeeded

### HTTP Submission

- 1 client: 443 requests/sec
- 8 clients: 1,309 requests/sec
- 32 clients: 1,547 requests/sec

Each run submitted 20,000 requests and created
exactly 10,000 unique job records.

### Fault Tolerance

| Scenario | Jobs | Lost |
|---|---:|---:|
| Control | 2,000 | 0 |
| Worker crash (SIGKILL) | 2,000 | 0 |
| Database outage (5 seconds) | 2,000 | 0 |
| Retry and dead-letter mix | 2,000 | 0 |

Seven jobs executed more than once after the worker
crash, consistent with at-least-once delivery.

### Verification

- All 23 API verification checks passed.
- Unit and integration tests passed.
- Race detector reported no races.
- Linter reported zero issues.
- Dashboard and manual job scheduling verified.

### Limitations

These are synthetic, single-run benchmark results,
not production performance guarantees. The million-job
backlog benchmark measures claim scalability rather
than a full million-job drain. Statistics queries
remain a scalability bottleneck.
