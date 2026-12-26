# TaskGrid

A fault-tolerant distributed job execution platform, built in ten phases to
demonstrate backend and distributed-systems engineering without wrapping an
existing queue library.

**Phase 1 (this code) accepts, stores, lists and cancels jobs. Nothing executes
them.** Design details are in [docs/architecture.md](docs/architecture.md).

## Current functionality

- Durable job submission to PostgreSQL, acknowledged only after commit
- Optional `Idempotency-Key`, safe under concurrent requests and API replicas
- Listing with status and type filters and cursor pagination
- Cancellation of queued jobs through an atomic conditional update
- Liveness and readiness endpoints, structured JSON logs, graceful shutdown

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

4. Unzip inside the Linux filesystem (not under `/mnt/c`, which is slow), then:

```bash
cd ~ && unzip /mnt/c/Users/<you>/Downloads/taskgrid-phase1.zip && cd taskgrid
git init && git add -A && git commit -m "Phase 1: core architecture"
make tools              # installs golangci-lint
./scripts/check-deps.sh # verify go.sum against the public checksum database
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
docker compose down -v   # stop and DELETE the database
```

The database password is fixed when the volume is first created. If you delete
`.env`, remove the volume too.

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
| `max_attempts` | no | integer 1-25, default 3 |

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

## Configuration

`DATABASE_URL` (required), `REDIS_ADDR`, `REDIS_PASSWORD`, `HTTP_ADDR`
(`127.0.0.1:8080`), `LOG_LEVEL` (`info`), `MAX_BODY_BYTES` (65536),
`DB_MAX_CONNS` (10), `DB_CONNECT_TIMEOUT` (3s), `REQUEST_TIMEOUT` (5s),
`READINESS_TIMEOUT` (2s), `SHUTDOWN_TIMEOUT` (10s).

Compose passes only the database, Redis and log settings. Add others under
`x-api-env` in `docker-compose.yml`.

## Testing

```bash
make test               # unit tests, no services needed
make test-integration   # real PostgreSQL (started through Compose)
make test-race          # everything under the race detector
make lint
make build              # bin/api
```

To use another PostgreSQL, set `TEST_DATABASE_URL`. The role needs `CREATE` on
the database. Each test creates and drops its own schema.

The PostgreSQL outage test cuts a TCP proxy between the API and the database. It
does not stop the server; do that by hand with the checklist below.

## Manual verification checklist

- [ ] `./scripts/check-deps.sh` reports success
- [ ] `make up` finishes and `docker compose ps -a` shows `migrate` exited 0
- [ ] `make verify` passes
- [ ] `make test-integration`, `make test-race`, `make lint` pass
- [ ] `make migrate` twice in a row succeeds
- [ ] Create a job, `docker compose restart api`, fetch it again
- [ ] `docker compose stop redis`: submission still returns 201, readiness 200
- [ ] `docker compose stop postgres`: submission returns 503, liveness 200; `start` it and readiness recovers
- [ ] `make down && make up`: the job is still there
- [ ] `docker compose exec api id` shows uid 65532
- [ ] `docker compose ps` shows all published ports on 127.0.0.1

## Known limitations

- No execution, retries, leases, dispatch or dead-lettering.
- No authentication, authorisation or rate limiting. Keep it on loopback.
- Idempotency keys are global and never expire. Jobs are never deleted.
- Numbers are compared as written, so `1` and `1.0` under one key conflict.
- Duplicate keys inside a JSON object keep the last value.
- Clients cannot set `scheduled_at`; it defaults to the creation time.
- A job committed late can be missed by a pagination walk already past its
  timestamp.
- Migrations are forward-only and run in one transaction, so statements such as
  `CREATE INDEX CONCURRENTLY` are not supported yet.
- Development traffic to PostgreSQL and Redis is unencrypted; Redis has no password.
- Container tags are pinned to versions, not digests.

## Roadmap

Phase 1 is done once the checklist passes. The later list below is a proposed
grouping of the remaining work, not a commitment.

1. Core architecture (this)
2. Workers and execution
3. Leases, heartbeats and crash recovery
4. Automatic retries with backoff
5. Redis-based dispatch and scheduling
6. Dead-letter processing
7. Authentication and limits
8. Metrics (Prometheus, Grafana)
9. Dashboard
10. Kubernetes and production deployment
