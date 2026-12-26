#!/usr/bin/env bash
# Re-download every module into an empty cache and verify it against both go.sum
# and Go's public checksum database. Run once before trusting go.sum.
set -euo pipefail
cd "$(dirname "$0")/.."
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
# Copy without go.sum so every hash is fetched from sum.golang.org again.
cp -r . "$work/src"
rm "$work/src/go.sum"
(
  cd "$work/src"
  export GOMODCACHE="$work/mod" GOFLAGS=-modcacherw GOSUMDB=sum.golang.org
  go mod tidy
)
if diff <(sort go.sum) <(sort "$work/src/go.sum"); then
  echo "go.sum matches the public checksum database"
else
  echo "MISMATCH: do not build until this is understood" >&2
  exit 1
fi
