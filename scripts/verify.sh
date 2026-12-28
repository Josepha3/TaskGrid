#!/usr/bin/env bash
# End-to-end check of a running stack (after `make up`).
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && { set -a; . ./.env; set +a; }
base="http://127.0.0.1:${API_PORT:-8080}"
# Scheduled far ahead so that running workers cannot claim it before the
# cancellation checks.
body='{"type":"example_task","payload":{"message":"Hello TaskGrid"},"priority":5,"max_attempts":3,"scheduled_at":"2100-01-01T00:00:00Z"}'

check() { # expected_status description curl_args...
  local want=$1 what=$2; shift 2
  local got
  got=$(curl -sS -m 10 ${API_TOKEN:+-H "Authorization: Bearer $API_TOKEN"} -o /tmp/taskgrid-verify.json -w '%{http_code}' "$@")
  if [ "$got" != "$want" ]; then
    echo "FAIL $what: got $got, want $want"; cat /tmp/taskgrid-verify.json; exit 1
  fi
  echo "ok   $what ($got)"
}
post=(-X POST "$base/api/v1/jobs" -H 'Content-Type: application/json')
key="verify-$(date +%s)-$$"

check 200 "liveness" "$base/health/live"
check 200 "readiness" "$base/health/ready"
check 201 "create" "${post[@]}" -H "Idempotency-Key: $key" -d "$body"
id=$(sed -E 's/^\{"id":"([^"]+)".*/\1/' /tmp/taskgrid-verify.json)
check 200 "idempotent replay" "${post[@]}" -H "Idempotency-Key: $key" -d "$body"
check 409 "idempotency conflict" "${post[@]}" -H "Idempotency-Key: $key" -d '{"type":"other","payload":{}}'
check 400 "malformed JSON" "${post[@]}" -d '{'
check 200 "get" "$base/api/v1/jobs/$id"
check 200 "list" "$base/api/v1/jobs?status=queued&type=example_task&limit=5"
check 200 "cancel" -X POST "$base/api/v1/jobs/$id/cancel"
check 409 "cancel again" -X POST "$base/api/v1/jobs/$id/cancel"

# Worker checks. They need at least one running worker.
job_id() { sed -E 's/^\{"id":"([^"]+)".*/\1/' /tmp/taskgrid-verify.json; }
await_status() { # id status description
  for _ in $(seq 1 100); do
    check 200 "$3 (poll)" "$base/api/v1/jobs/$1" >/dev/null
    if grep -q "\"status\":\"$2\"" /tmp/taskgrid-verify.json; then echo "ok   $3"; return; fi
    sleep 0.2
  done
  echo "FAIL $3: not $2 after 20s"; cat /tmp/taskgrid-verify.json
  echo "are workers running? try: docker compose ps worker"; exit 1
}
check 201 "submit echo" "${post[@]}" -d '{"type":"echo","payload":{"hello":"worker"}}'
await_status "$(job_id)" succeeded "echo succeeds"
grep -q '"result":{"hello":"worker"}' /tmp/taskgrid-verify.json || { echo "FAIL echo result"; exit 1; }
check 201 "submit fail" "${post[@]}" -d '{"type":"fail","payload":{}}'
await_status "$(job_id)" failed "fail job fails"
check 201 "submit dead-letter" "${post[@]}" -d '{"type":"fail","payload":{"transient":true},"max_attempts":2}'
dead=$(job_id)
await_status "$dead" dead_lettered "retries, then dead-letters"
check 200 "failure history" "$base/api/v1/jobs/$dead/failures"
grep -q '"attempt":2' /tmp/taskgrid-verify.json || { echo "FAIL second attempt not recorded"; exit 1; }
check 200 "manual retry" -X POST "$base/api/v1/jobs/$dead/retry"
check 200 "workers" "$base/api/v1/workers"
grep -q '"status":"active"' /tmp/taskgrid-verify.json || { echo "FAIL no active worker registered"; exit 1; }
check 200 "statistics" "$base/api/v1/stats"
check 200 "metrics" "$base/metrics"
grep -q '^taskgrid_database_up 1' /tmp/taskgrid-verify.json || { echo "FAIL metrics"; exit 1; }
check 403 "cross-site request refused" -X POST "$base/api/v1/jobs/$dead/cancel" -H 'Sec-Fetch-Site: cross-site'
check 200 "dashboard" "$base/"
echo "all checks passed"
