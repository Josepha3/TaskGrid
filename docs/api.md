# HTTP API

Base URL `http://127.0.0.1:8080`. JSON in and out. If `API_TOKEN` is set, send
`Authorization: Bearer <token>` on `/api/` and `/metrics`.

Errors look like
`{"error":{"code":"validation_failed","message":"...","details":[{"field":"priority","message":"..."}]}}`.

## Endpoints

| Method and path | Purpose | Success |
|---|---|---|
| `POST /api/v1/jobs` | submit a job | 201, or 200 for an idempotent replay |
| `GET /api/v1/jobs` | list, newest first: `status`, `type`, `limit`, `cursor` | 200 `{jobs, next_cursor}` |
| `GET /api/v1/jobs/{id}` | one job with its result | 200 |
| `POST /api/v1/jobs/{id}/cancel` | cancel a `queued` or `retrying` job | 200 |
| `POST /api/v1/jobs/{id}/retry` | requeue a `failed` or `dead_lettered` job | 200 |
| `GET /api/v1/jobs/{id}/failures` | failed attempts | 200 `{failures}` |
| `POST /api/v1/dead-letters/retry` | requeue up to 1,000, optionally `?type=` | 200 `{requeued}` |
| `GET /api/v1/workers` | registered workers: `active`, `draining`, `lost` | 200 `{workers}` |
| `GET /api/v1/stats` | counts, 5 minutes of throughput and latency | 200 |
| `GET /api/v1/info` | enabled features | 200 `{demo_enabled}` |
| `POST /api/v1/demo` | add synthetic jobs, `?count=1..200` | 201 `{created}`; 404 if disabled |
| `GET /metrics` | Prometheus text format | 200 |
| `GET /health/live`, `GET /health/ready` | liveness, readiness | 200 |

`dead-letters/retry` returns at most 1,000 per call; repeat until it reports 0.

## Submitting

```bash
curl -i -X POST http://127.0.0.1:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-42' \
  -d '{"type":"echo","payload":{"hello":"world"},"priority":5,"max_attempts":3}'
```

| Field | Required | Rules |
|---|---|---|
| `type` | yes | 1-128 of `A-Z a-z 0-9 _ . -`, starting with a letter or digit |
| `payload` | yes | JSON object, at most 32 levels, no NUL characters |
| `priority` | no | 0-10, default 5, higher runs first |
| `max_attempts` | no | 1-25, default 3 |
| `timeout_seconds` | no | 1-3600; the worker's limit also applies |
| `scheduled_at` | no | RFC 3339; earliest start. Past means now |

Unknown or differently cased fields are rejected.

## Status codes

| Code | Meaning |
|---|---|
| 400 | malformed JSON, invalid field, id, key or query |
| 401 | missing or wrong token |
| 403 | cross-origin browser request |
| 404, 405 | not found, wrong method |
| 409 | idempotency conflict, or the job's state does not allow the action |
| 413, 415 | body too large, not `application/json` |
| 429 | `rate_limited` or `queue_full`; honour `Retry-After` |
| 503 | database unavailable |

A 503 on a write can mean the commit happened but the answer was lost. Retry
with the same `Idempotency-Key`.

## Job states

`queued`, `running`, `retrying`, `succeeded`, `failed` (permanent),
`dead_lettered` (attempts used up), `cancelled`.

`failure_kind` is `permanent`, `transient`, `timeout`, `panic`, `shutdown` or
`lease_expired`. All but `permanent` are retried while attempts remain.
