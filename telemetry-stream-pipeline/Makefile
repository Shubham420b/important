SHELL := /bin/bash
GO ?= go
BIN_DIR := bin
STREAM_BIN := $(BIN_DIR)/stream

GOFLAGS_BUILD := -trimpath -ldflags="-s"

.PHONY: all build run test test-unit test-integration lint fmt vet tidy \
        dev-up dev-down migrate-up migrate-down clean ci

all: lint test build

# build always invokes `go build`. Go's own build cache decides what
# (if anything) actually needs recompiling — a no-op rebuild is
# ~100ms. We do NOT use a file-target rule because make would then
# skip the recipe whenever bin/stream exists, even after a source
# edit (make doesn't track .go file timestamps recursively).
build:
	@mkdir -p $(BIN_DIR)
	$(GO) build $(GOFLAGS_BUILD) -o $(STREAM_BIN) ./cmd/stream

run: build
	./$(STREAM_BIN)

test: test-unit

test-unit:
	$(GO) test -race -count=1 -short ./...

test-integration:
	$(GO) test -race -count=1 -tags=integration -timeout=10m ./test/integration/...

lint:
	@which golangci-lint > /dev/null || (echo "install golangci-lint: https://golangci-lint.run/usage/install/" && exit 1)
	golangci-lint run ./...

fmt:
	$(GO) fmt ./...

vet:
	$(GO) vet ./...

tidy:
	$(GO) mod tidy

dev-up:
	docker compose -f scripts/dev/docker-compose.yaml up -d

dev-down:
	docker compose -f scripts/dev/docker-compose.yaml down -v

migrate-up:
	@which goose > /dev/null || (echo "install goose: go install github.com/pressly/goose/v3/cmd/goose@latest" && exit 1)
	goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	goose -dir migrations postgres "$$DATABASE_URL" down

clean:
	rm -rf $(BIN_DIR) coverage.out coverage.html

ci: lint vet test
