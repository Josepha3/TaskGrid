SHELL := /bin/bash
GOLANGCI_LINT_VERSION := v2.14.0
WORKERS ?= 1

.PHONY: env up down migrate test test-integration test-race lint build logs verify tools scale worker-logs bench vuln demo e2e

env:
	@./scripts/init-env.sh

up: env
	docker compose up -d --build --wait --scale worker=$(WORKERS) api worker

scale: env
	docker compose up -d --wait --no-recreate --scale worker=$(WORKERS) worker

worker-logs: env
	docker compose logs -f --tail=100 worker

# Stop application workers first: docker compose stop worker
bench:
	./scripts/bench.sh

vuln:
	govulncheck ./...

# Keeps the database volume. `docker compose down -v` also deletes the data.
down: env
	docker compose down

migrate: env
	docker compose build migrate
	docker compose run --rm migrate

test:
	go test -count=1 ./...

test-integration:
	./scripts/test-integration.sh ./tests/...

test-race:
	CGO_ENABLED=1 ./scripts/test-integration.sh -race ./...

lint:
	golangci-lint run --build-tags integration ./...

build:
	CGO_ENABLED=0 go build -trimpath -o bin/ ./cmd/api ./cmd/worker

logs: env
	docker compose logs -f --tail=100

# Start the stack with demo mode on. The dashboard is at http://127.0.0.1:8080.
demo: env
	DEMO_ENABLED=true docker compose up -d --build --wait --scale worker=$(or $(filter-out 1,$(WORKERS)),3) api worker

# Browser tests; needs E2E_DATABASE_URL (a throwaway database) and Node 22.
e2e:
	./scripts/e2e.sh

verify:
	./scripts/verify.sh

tools:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: test-all
test-all: lint test-race
