# TaskGrid

A fault-tolerant distributed job execution platform, built in ten phases to
demonstrate backend and distributed-systems engineering without wrapping an
existing queue library.

**Phases 1 and 2 are implemented: the API stores jobs and worker processes
execute them.** There are no retries or crash recovery yet. Design details are in [docs/architecture.md](docs/architecture.md).

## Current functionality

- Durable job submission to PostgreSQL, acknowledged only after commit
- Optional `Idempotency-Key`, safe under concurrent requests and API replicas
- Listing with status and type filters and cursor pagination
- Cancellation of queued jobs through an atomic conditional update
- Liveness and readiness endpoints, structured JSON logs, graceful shutdown
- Worker processes with a fixed number of goroutines, safe to run many at once
- Priority and scheduled execution, timeouts, panic recovery, stored results

## Technology

| Component | Version |
|---|---|
| Go | 1.27.5 |
| PostgreSQL | 16 (`postgres:16.10-alpine`) |
| Redis | 7 (`redis:7.4.5-alpine`), health-checked only |
| Runtime image | `alpine:3.22.1` |
| github.com/jackc/pgx/v5 | v5.14.0 |
| github.com/redis/go-redis/v9 | v9.24.1 |
| golangci-lint | v2.14.0 |

Indirect Go modules are pinned in `go.mod` and `go.sum`. HTTP routing uses the
standard library.

## Installation (Windows 11 + WSL2 Ubuntu)

1. In PowerShell as administrator, if WSL is not installed: `wsl --install -d Ubuntu`
2. Install Docker Desktop for Windows. Under Settings > Resources > WSL
   integration, enable your Ubuntu distribution.
3. In the Ubuntu terminal:

```bash
sudo apt update
sudo apt install -y git make curl unzip build-essential

curl -fsSLO https://go.dev/dl/go1.27.5.linux-amd64.tar.gz
# Compare with the checksum listed on https://go.dev/dl/
sha256sum go1.27.5.linux-amd64.tar.gz
sudo rm -rf /usr/local/go
sudo tar -C /usr/local -xzf go1.27.5.linux-amd64.tar.gz
echo 'export PATH=$PATH:/usr/local/go/bin:$HOME/go/bin' >> ~/.profile
source ~/.profile

go version              # go1.27.5
docker compose version
```

4. Clone inside the Linux filesystem (not under `/mnt/c`, which is slow), then:

```bash
cd ~ && git clone https://github.com/Josepha3/TaskGrid.git && cd TaskGrid   # to upgrade, see below
make tools              # installs golangci-lint
go install golang.org/x/vuln/cmd/govulncheck@latest
make up                 # creates .env, builds, migrates, starts
make verify             # end-to-end smoke test
code .                  # VS Code with the WSL extension
```

## Operation

```bash
make up        # start everything
make logs      # follow logs
make migrate   # apply new migrations (safe to repeat)
make down      # stop; database volume is kept
make up WORKERS=4      # start with four worker processes
make scale WORKERS=2   # change the number of workers
make worker-logs
docker compose up -d --build --scale worker=4   # same as make up WORKERS=4
docker compose down -v   # stop and DELETE the database
```

The database password is fixed when the volume is first created. If you delete
`.env`, remove the volume too.

The database is published on host port **5433** (5432 inside Docker). An
existing `.env` is never overwritten, so check that it says `POSTGRES_PORT=5433`.

### Upgrading from Phase 1

Run this in your existing checkout, so that `.env` stays and the database
password still matches the volume. Migration `0002` cannot be undone, and
workers will execute every queued job already in the database (types with no
handler end up `failed`), so take a backup first. The names below are the
`.env` defaults.

```bash
docker compose up -d --wait postgres
docker compose exec -T postgres pg_dump -U taskgrid taskgrid > ~/taskgrid-phase1.sql
git fetch origin && git switch phase-2
make up WORKERS=4
make verify
```

## Workers

`go run ./cmd/worker` (with `DATABASE_URL` set) or the `worker` Compose service.

| Variable | Default | Range | Meaning |
|---|---|---|---|
| `WORKER_CONCURRENCY` | 4 | 1-256 | jobs executed at once per process |
| `WORKER_POLL_INTERVAL` | 500ms | 10ms-1m | idle wait per slot (randomised 50-100%) |
| `WORKER_JOB_TIMEOUT` | 30s | 100ms-1h | deadline for one execution |
| `WORKER_SHUTDOWN_TIMEOUT` | 20s | 100ms-10m | time active jobs get after SIGTERM |
| `WORKER_MAX_SLEEP` | 30s | 1ms-1h | upper bound for `sleep` jobs |
| `DB_MAX_CONNS` | min(concurrency+1, 10) | 1-500 | pool size |

`WORKER_MAX_SLEEP` and `DB_MAX_CONNS` are not passed through by Compose.
Keep total connections (all API and worker pools) below PostgreSQL's
`max_connections`, 100 by default.

### Built-in job types

| `type` | `payload` | `result` |
|---|---|---|
| `echo` | any object | the payload |
| `sleep` | `{"duration_ms": 100}` | `{"slept_ms": 100}` |
| `compute` | `{"data": "abc", "iterations": 1000}` (data up to 64 KiB, iterations up to 1,000,000) | `{"sha256": "...", "iterations": 1000}` |
| `fail` | ignored | job ends `failed` |

A job of any other type is claimed and marked `failed`. To add one, write a
`handlers.Handler` and register it in `cmd/worker`. A handler must return when
its context ends, and must return `*handlers.Error` for messages that are safe
to store.

## Benchmark

```bash
docker compose stop worker    # application workers would skew the numbers
make bench                    # 1,000 jobs for 1, 2, 4, 8 slots and 2x4, 4x2 processes
./scripts/bench.sh -jobs 10000
make scale WORKERS=1
```

It works in a throwaway schema and fails if any job is not executed exactly once
in that run. That is an observation about a fault-free run, not an exactly-once
guarantee. Results from the development sandbox (2 logical CPUs, Intel Xeon
2.10 GHz, PostgreSQL 16.16 on the same machine, `synchronous_commit=on`, 5,000
`echo` jobs; 0 failed, 0 remaining, 0 duplicates in every row):

| processes x slots | submit s | process s | jobs/s | speedup |
|---|---|---|---|---|
| 1 x 1 | 1.87 | 5.11 | 978 | 1.00x |
| 1 x 2 | 2.05 | 2.62 | 1906 | 1.95x |
| 1 x 4 | 1.87 | 2.27 | 2203 | 2.25x |
| 1 x 8 | 2.20 | 1.87 | 2677 | 2.74x |
| 2 x 4 | 2.41 | 1.93 | 2596 | 2.65x |
| 4 x 2 | 2.11 | 1.96 | 2545 | 2.60x |

One run of each, so expect noise. Scaling flattens beyond two slots here.
Submission is sequential, calls storage directly (no HTTP), and is not part of
processing time.

## API

Errors always have the shape
`{"error":{"code":"...","message":"...","details":[{"field":"...","message":"..."}]}}`
(`details` only for validation errors).

```bash
BASE=http://127.0.0.1:8080

# Submit (201). The Idempotency-Key header is optional.
curl -i -X POST $BASE/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-42' \
  -d '{"type":"example_task","payload":{"message":"Hello TaskGrid"},"priority":5,"max_attempts":3}'

# List (200). Pass next_cursor back as ?cursor= for the following page.
curl -i "$BASE/api/v1/jobs?status=queued&type=example_task&limit=20"

# Get (200 / 404). Replace ID with a job id.
curl -i $BASE/api/v1/jobs/ID

# Cancel (200; 409 if the job is not queued)
curl -i -X POST $BASE/api/v1/jobs/ID/cancel

# Health
curl -i $BASE/health/live
curl -i $BASE/health/ready
```

### Submission fields

| Field | Required | Rules |
|---|---|---|
| `type` | yes | 1-128 of `A-Z a-z 0-9 _ . -`, starting with a letter or digit |
| `payload` | yes | JSON object, at most 32 levels deep, no NUL characters, number exponents within ±308 |
| `priority` | no | integer 0-10, default 5 (higher is intended to mean more urgent) |
| `max_attempts` | no | integer 1-25, default 3 (only one attempt happens until retries exist) |
| `scheduled_at` | no | RFC 3339; earliest execution time. Past values mean now |

Responses include `worker_id` and `result`. `result` is `null` in list responses.

Unknown or differently-cased fields are rejected.

| Status | Meaning |
|---|---|
| 201 / 200 | created / idempotent replay (`Idempotency-Replayed: true`) |
| 400 | malformed JSON, invalid field, id, key or query |
| 404 / 405 | no such job or route / wrong method |
| 409 | idempotency conflict, or job not cancellable |
| 413 / 415 | body over 64 KiB / Content-Type not `application/json` |
| 503 | database unavailable |

A 503 on a write can mean the commit happened but the answer was lost. Retry
with the same `Idempotency-Key`.

## API configuration

`DATABASE_URL` (required), `REDIS_ADDR`, `REDIS_PASSWORD`, `HTTP_ADDR`
(`127.0.0.1:8080`), `LOG_LEVEL` (`info`), `MAX_BODY_BYTES` (65536),
`DB_MAX_CONNS` (10), `DB_CONNECT_TIMEOUT` (3s), `REQUEST_TIMEOUT` (5s),
`READINESS_TIMEOUT` (2s), `SHUTDOWN_TIMEOUT` (10s).

## Testing

```bash
make test               # unit tests, no services needed
make test-integration   # real PostgreSQL (started through Compose)
make test-race          # everything under the race detector
make lint
make build              # bin/api, bin/worker
make verify             # against a running stack with at least one worker
make vuln
```

To use another PostgreSQL, set `TEST_DATABASE_URL`. The role needs `CREATE` on
the database. Each test creates and drops its own schema.

The PostgreSQL outage test cuts a TCP proxy between the API and the database. It
does not stop the server; do that by hand with the checklist below.

## Manual verification checklist

- [ ] `make up` finishes; `docker compose ps -a` shows `migrate` exited 0 and `worker` healthy
- [ ] Jobs created before the upgrade are still listed
- [ ] `make verify`, `make test-integration`, `make test-race`, `make lint`, `make vuln` pass
- [ ] `make up WORKERS=4`, submit many jobs, `make worker-logs` shows several `worker_id`s
- [ ] `docker compose exec --index 1 worker id` shows uid 65532
- [ ] `docker compose stop redis`: an `echo` job still succeeds
- [ ] `docker compose stop postgres`: workers log backoff; after `start`, jobs run again
- [ ] Submit `sleep` 10000, then `docker compose stop worker`: the job finishes `succeeded`
- [ ] Submit `sleep` 15000, then `docker compose kill worker`: the job stays `running` (expected)
- [ ] `make down && make up`: jobs are still there

## Known limitations

- **A job stays `running` for ever** if its worker is killed or crashes, loses
  the database until shutdown gives up, or loses the reply to a claim. Nothing
  recovers it, and it cannot be cancelled.
- A handler that ignores cancellation holds its slot. At shutdown the process
  exits and the job stays `running`.
- No retries, leases, heartbeats or dead-lettering. No exactly-once guarantee.
- Strict priority can starve low-priority jobs.
- Workers claim every job type, so during a rolling upgrade an old worker would
  fail jobs of a new type.
- Claims skip over future-scheduled jobs in the index; very many high-priority
  ones would slow claiming.
- Workers poll, so an idle queue adds up to one poll interval of latency.
- No authentication: anyone who can reach the API can queue CPU work. Keep it
  on loopback.
- Payloads and results are stored unencrypted and never deleted.
- Idempotency keys are global and never expire. `1` and `1.0` differ.
- A job committed late can be missed by a pagination walk already past it.
- Migrations are forward-only. `0002` locks `jobs` while it adds constraints
  and builds an index.
- Database and Redis traffic is unencrypted; Redis has no password.

## Roadmap

1. Core architecture (done)
2. Concurrent workers (done)
3. Retries with backoff (proposed)
4. Leases, heartbeats and crash recovery (proposed)
5. Dead letters, Redis dispatch, limits, authentication, metrics, dashboard
6. Load testing and fault injection in Phase 9, then deployment
