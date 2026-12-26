#!/usr/bin/env bash
# Create .env with a random database password. Never overwrites an existing one.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && exit 0
umask 077
password="$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')"
sed "s/^POSTGRES_PASSWORD=$/POSTGRES_PASSWORD=${password}/" .env.example > .env
echo "created .env"
