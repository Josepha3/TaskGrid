SHELL := /bin/bash
GOLANGCI_LINT_VERSION := v2.14.0

.PHONY: env up down migrate test test-integration test-race lint build logs verify tools

env:
	@./scripts/init-env.sh

up: env
	docker compose up -d --build --wait api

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
	CGO_ENABLED=0 go build -trimpath -o bin/api ./cmd/api

logs: env
	docker compose logs -f --tail=100

verify:
	./scripts/verify.sh

tools:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
