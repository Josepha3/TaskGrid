#!/usr/bin/env bash
# Run integration tests. Uses TEST_DATABASE_URL if set, otherwise starts the
# Compose PostgreSQL. Tests work in throwaway schemas and leave your data alone.
# Extra arguments are passed to `go test`.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -z "${TEST_DATABASE_URL:-}" ]; then
  ./scripts/init-env.sh
  set -a
  # shellcheck disable=SC1091
  . ./.env
  set +a
  docker compose up -d --wait postgres
  TEST_DATABASE_URL="postgres://${POSTGRES_USER}:${POSTGRES_PASSWORD}@127.0.0.1:${POSTGRES_PORT:-5433}/${POSTGRES_DB}?sslmode=disable"
  export TEST_DATABASE_URL
fi

go test -tags integration -count=1 "$@"
