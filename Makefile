# mcp-hub: local MCP multiplexer.
# Compatible with GNU Make 3.81 (the macOS default).
.DEFAULT_GOAL := help

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: help build fmt lint test clean

help: ## List the available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-12s %s\n", $$1, $$2}' Makefile

build: ## Build bin/hub and compile all packages
	mkdir -p bin && go build -ldflags "-X main.Version=$(VERSION)" -o bin/hub ./cmd/hub
	go build ./...

fmt: ## Rewrite Go files with the formatters from .golangci.yml
	@command -v golangci-lint >/dev/null 2>&1 || { echo "missing tool: golangci-lint; install: brew install golangci-lint" >&2; exit 1; }
	golangci-lint fmt

lint: ## Run go mod tidy check and golangci-lint
	@command -v golangci-lint >/dev/null 2>&1 || { echo "missing tool: golangci-lint; install: brew install golangci-lint" >&2; exit 1; }
	go mod tidy -diff
	golangci-lint run

test: ## Run all tests with race detector and fail under 85.0% total coverage
	go test -race -count=1 -coverprofile=coverage.out ./...
	@total=$$(go tool cover -func=coverage.out | awk '/^total:/ {gsub("%", "", $$3); print $$3}'); \
	echo "total coverage: $$total%"; \
	awk -v t="$$total" 'BEGIN {exit !(t + 0 >= 85.0)}' || { echo "coverage $$total% is below 85.0%" >&2; exit 1; }

clean: ## Remove build artifacts and coverage files
	rm -rf bin coverage.out
