#!/usr/bin/env bash
# Throughput benchmark. Uses BENCH_DATABASE_URL if set, otherwise the Compose
# PostgreSQL. Works in a throwaway schema. Arguments go to cmd/bench.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -z "${BENCH_DATABASE_URL:-}" ]; then
  ./scripts/init-env.sh
  set -a
  # shellcheck disable=SC1091
  . ./.env
  set +a
  # Running application workers would compete for the database and skew results.
  if [ -n "$(docker compose ps -q --status running worker)" ]; then
    echo "stop the workers first: docker compose stop worker" >&2
    exit 1
  fi
  docker compose up -d --wait postgres
  BENCH_DATABASE_URL="postgres://${POSTGRES_USER}:${POSTGRES_PASSWORD}@127.0.0.1:${POSTGRES_PORT:-5433}/${POSTGRES_DB}?sslmode=disable"
  export BENCH_DATABASE_URL
fi

mkdir -p bin
go build -o bin/bench ./cmd/bench
exec ./bin/bench "$@"
