# TaskGrid

A distributed job queue built on PostgreSQL, written in Go, without wrapping an
existing queue library. It has retries, dead letters, lease-based crash
recovery, backpressure, metrics and a React dashboard.

**Delivery is at least once.** A job can run more than once after a crash or a
partition, so handlers with side effects must be idempotent. TaskGrid does not
offer exactly-once execution.

- [Architecture and guarantees](docs/architecture.md)
- [HTTP API](docs/api.md)
- [Benchmarks and fault injection](docs/benchmarks.md)
- [Release notes](RELEASE_NOTES.md)

```mermaid
flowchart LR
    C[Clients] --> A[API replicas]
    D[Dashboard] --> A
    A --> P[(PostgreSQL)]
    W[Worker processes] --> P
    A -. ping only .-> R[(Redis)]
    M[Prometheus, optional] -.-> A
    M -.-> W
```

## Features

- Durable submission, acknowledged after commit, with optional `Idempotency-Key`
- Concurrent workers claiming with `FOR UPDATE SKIP LOCKED`
- Retries with exponential backoff and jitter, per-job attempt and time limits,
  failure classification and history, dead-letter queue with manual retry
- Heartbeats and leases: abandoned jobs are recovered, stale workers are fenced
- Delayed jobs, priorities with starvation protection, queue capacity and
  submission rate limits
- Worker registry, Prometheus metrics, statistics, health and readiness checks
- Dashboard: lifecycle overview, throughput and latency charts, job creation and
  inspection, cancel and retry, worker activity, demo mode

## Technology

Go 1.27.5 (standard library HTTP), PostgreSQL 16, pgx v5, React 19, TypeScript,
Vite, Playwright, Docker Compose. Redis 7 is only health-checked: nothing
depends on it. Versions are pinned in `go.mod` and `web/package-lock.json`.

## Install (Windows 11 + WSL2 Ubuntu)

1. In PowerShell as administrator, if WSL is missing: `wsl --install -d Ubuntu`
2. Install Docker Desktop and enable WSL integration for Ubuntu
   (Settings > Resources > WSL integration).
3. In Ubuntu:

```bash
sudo apt update && sudo apt install -y git make curl
cd ~ && git clone https://github.com/Josepha3/TaskGrid.git && cd TaskGrid
make up WORKERS=3     # creates .env, builds, migrates, starts
make verify           # end-to-end check of the running stack
```

The dashboard is at <http://127.0.0.1:8080>. That is all Docker users need: Go
and Node run inside the build.

PostgreSQL is published on host port **5433** (5432 inside Docker), the API on
8080, Redis on 6379, all on loopback only.

## Demo

```bash
make demo             # three workers with demo mode on
```

Open <http://127.0.0.1:8080> and press **Run demo workload**. It adds 60
synthetic jobs: sleeps and hashing, some that succeed on a retry, some that are
dead-lettered or fail, and a few scheduled ahead. To watch recovery, add a
`sleep` job of 25000 ms, then find its worker in the job detail and kill that
container with `docker kill`: after the 30 s lease the job runs elsewhere.

Demo mode lets anyone who can reach the API create jobs. It is off by default;
`make up` turns it off again.

## Operate

```bash
make up WORKERS=4     # start
make scale WORKERS=2  # change the number of workers
make logs             # or: make worker-logs
make down             # stop, keeping the database volume
docker compose --profile monitoring up -d   # Prometheus on 127.0.0.1:9091
docker compose down -v                      # stop and DELETE the data
```

The database password is fixed when the volume is created. If you delete `.env`,
delete the volume too.

### Upgrading from an earlier version

**Stop the old API and workers first.** Old workers do not write leases, which
the new schema requires. Migrations cannot be undone, so take a backup. The
names below are the `.env` defaults.

```bash
docker compose stop api worker
docker compose up -d --wait postgres
docker compose exec -T postgres pg_dump -U taskgrid taskgrid > ~/taskgrid-backup.sql
git pull
make up WORKERS=3 && make verify
```

`.env` is never overwritten. New settings have defaults; see `.env.example`.

## Configuration

API (`DATABASE_URL` is required):

| Variable | Default | Meaning |
|---|---|---|
| `HTTP_ADDR` | `127.0.0.1:8080` | listen address |
| `API_TOKEN` | empty | if set (16+ characters), required on `/api/` and `/metrics` |
| `DEMO_ENABLED` | `false` | allow `POST /api/v1/demo` |
| `DASHBOARD_DIR` | empty | built dashboard to serve (set in the image) |
| `QUEUE_MAX_DEPTH` | 100000 | reject submissions beyond this many waiting jobs; 0 is unlimited |
| `SUBMIT_RATE_LIMIT`, `SUBMIT_BURST` | 0, 100 | per API process, per second; 0 is unlimited |
| `DB_MAX_CONNS` | 10 | pool size (`API_DB_MAX_CONNS` in Compose) |
| `MAX_BODY_BYTES` | 65536 | largest request body |
| `REQUEST_TIMEOUT` | 5s | per request |
| `LOG_LEVEL` | `info` | |

Also `REDIS_ADDR`, `REDIS_PASSWORD`, `DB_CONNECT_TIMEOUT`, `READINESS_TIMEOUT`,
`SHUTDOWN_TIMEOUT`. Compose passes through the variables listed in
`.env.example`.

Worker:

| Variable | Default | Meaning |
|---|---|---|
| `WORKER_CONCURRENCY` | 4 | jobs at once per process (1-256) |
| `WORKER_POLL_INTERVAL` | 500ms | idle wait per slot |
| `WORKER_JOB_TIMEOUT` | 30s | upper limit for one attempt |
| `WORKER_SHUTDOWN_TIMEOUT` | 20s | time active jobs get after SIGTERM |
| `WORKER_LEASE_DURATION` | 30s | how long a silent worker keeps a job. Renewals get a quarter of it, so a few seconds or less risks false recovery on slow storage |
| `WORKER_RETRY_BASE_DELAY`, `WORKER_RETRY_MAX_DELAY` | 1s, 5m | backoff |
| `WORKER_FAIRNESS_INTERVAL` | 10 | every Nth claim takes the oldest job; 0 is strict priority |
| `WORKER_METRICS_ADDR` | empty | serve `/metrics` here (`:9090` in Compose) |
| `WORKER_MAX_SLEEP` | 30s | upper bound for `sleep` jobs |
| `DB_MAX_CONNS` | min(concurrency+1, 10) | pool size |

**Database connections:** PostgreSQL allows 100 by default. Keep
`API_DB_MAX_CONNS × API replicas + workers × min(concurrency+1, 10)` below that,
with room for migrations and administration.

## Job types

| `type` | `payload` |
|---|---|
| `echo` | any object, returned as the result |
| `sleep` | `{"duration_ms": 100}` |
| `compute` | `{"data": "abc", "iterations": 1000}` |
| `fail` | `{}` fails permanently; `{"transient": true}` is retried; `{"succeed_on_attempt": 2}` |

A job of any other type fails. To add one, register a handler in
`internal/handlers`; it must honour context cancellation and be idempotent.
`handlers.Info(ctx).JobID` is a stable key to deduplicate side effects with.

## Develop and test

Needs Go 1.27.5, Node 22 and Docker.

```bash
make tools              # golangci-lint
make test               # unit tests, no services
make test-race          # unit and integration tests under the race detector
make lint
make vuln               # needs: go install golang.org/x/vuln/cmd/govulncheck@latest
make up && make verify
cd web && npm ci && npm run typecheck && npm run build && cd ..
cd web && npx playwright install --with-deps chromium && cd ..
E2E_DATABASE_URL='postgres://USER:PASSWORD@127.0.0.1:5433/THROWAWAY_DB?sslmode=disable' make e2e
./scripts/bench.sh -scenario chaos -jobs 2000     # see docs/benchmarks.md
```

The browser tests write to the database they are given. Create a throwaway one:
`docker compose exec postgres createdb -U taskgrid taskgrid_e2e`.

For dashboard development, run the API, then `cd web && npm run dev`.

## Security

Intended for a trusted network. Ports are bound to loopback.

- Authentication is one optional shared token, with no users or roles. Set it,
  and add TLS in front, before exposing the API.
- Cross-site browser requests that change state are refused. This does not stop
  DNS rebinding on an API without a token.
- The API, worker and migration containers run as an unprivileged user,
  read-only, without capabilities. PostgreSQL and Redis are stock images.
- Payloads and results are stored unencrypted. PostgreSQL and Redis traffic
  inside Compose is unencrypted, and Redis has no password.

## Known limitations

- At least once, not exactly once.
- A handler that ignores cancellation holds its slot and may overlap with a
  retry elsewhere.
- One PostgreSQL primary: it is the throughput limit and a single point of
  failure. No replication or backup is configured.
- Workers poll, so an idle queue adds up to one poll interval of latency.
- Workers claim every type: during a rolling upgrade, an old worker fails jobs
  of a new type.
- Jobs and failure history are never deleted; statistics slow down as the table
  grows.
- Queue capacity is approximate, and rate limits are per API process.
- Running jobs cannot be cancelled.
- Idempotency keys are global and never expire.
- A job committed late can be missed by a pagination walk already past it.
- Migrations are forward-only, and building their indexes locks the table.
