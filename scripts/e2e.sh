#!/usr/bin/env bash
# Builds everything, starts an API and two workers against E2E_DATABASE_URL and
# runs the browser tests. The database is written to; use a throwaway one.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${E2E_DATABASE_URL:?set E2E_DATABASE_URL to a throwaway database}"
PORT="${E2E_PORT:-18080}"
OUT="$(mktemp -d)"
pids=()
cleanup() {
  for p in "${pids[@]:-}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$OUT"
}
trap cleanup EXIT

(cd web && npm ci --no-audit --no-fund && npm run build)
go build -o "$OUT/api" ./cmd/api
go build -o "$OUT/worker" ./cmd/worker

export DATABASE_URL="$E2E_DATABASE_URL" HTTP_ADDR="127.0.0.1:$PORT"
"$OUT/api" migrate
DEMO_ENABLED=true DASHBOARD_DIR=web/dist "$OUT/api" >"$OUT/api.log" & pids+=($!)
for i in 1 2; do
  WORKER_RETRY_BASE_DELAY=500ms "$OUT/worker" >"$OUT/worker$i.log" & pids+=($!)
done
for _ in $(seq 50); do curl -fsS "http://127.0.0.1:$PORT/health/ready" >/dev/null 2>&1 && break; sleep 0.2; done

(cd web && BASE_URL="http://127.0.0.1:$PORT" npx playwright test)
