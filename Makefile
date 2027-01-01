# mcp-hub: local MCP multiplexer.
# Compatible with GNU Make 3.81 (the macOS default).
.DEFAULT_GOAL := help

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: help build fmt lint test smoke test-sdk clean

help: ## List the available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-12s %s\n", $$1, $$2}' Makefile

build: ## Build bin/hub and compile all packages
	mkdir -p bin && go build -ldflags "-X main.Version=$(VERSION)" -o bin/hub ./cmd/hub
	go build ./...

fmt: ## Rewrite Go files with the formatters from .golangci.yml
	@command -v golangci-lint >/dev/null 2>&1 || { echo "missing tool: golangci-lint; install: brew install golangci-lint" >&2; exit 1; }
	golangci-lint fmt

bin/custom-gcl: .custom-gcl.yml
	@command -v golangci-lint >/dev/null 2>&1 || { echo "missing tool: golangci-lint; install: brew install golangci-lint" >&2; exit 1; }
	mkdir -p bin
	@set -e; \
	tmp="$$(mktemp -d bin/.custom-gcl.XXXXXX)"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	trap 'exit 130' INT; \
	trap 'exit 143' TERM; \
	golangci-lint custom --destination "$$tmp"; \
	if [ ! -f "$$tmp/custom-gcl" ] || [ ! -s "$$tmp/custom-gcl" ] || [ ! -x "$$tmp/custom-gcl" ]; then \
		echo "lint: golangci-lint custom did not produce a non-empty executable binary" >&2; \
		exit 1; \
	fi; \
	mv -f "$$tmp/custom-gcl" "$@"

lint: bin/custom-gcl ## Run go mod tidy check and golangci-lint
	@test -s ./bin/custom-gcl && test -x ./bin/custom-gcl || { echo "missing or empty bin/custom-gcl; run: make clean && make lint" >&2; exit 1; }
	go mod tidy -diff
	./bin/custom-gcl run

test: ## Run all tests with race detector and fail under 85.0% total coverage
	go test -race -count=1 -coverprofile=coverage.out ./...
	@total=$$(go tool cover -func=coverage.out | awk '/^total:/ {gsub("%", "", $$3); print $$3}'); \
	echo "total coverage: $$total%"; \
	awk -v t="$$total" 'BEGIN {exit !(t + 0 >= 85.0)}' || { echo "coverage $$total% is below 85.0%" >&2; exit 1; }

smoke: build ## Run real-binary CLI smoke regression suite against bin/hub
	HUB_BIN="$(CURDIR)/bin/hub" go test -v -race -count=1 -run '^TestCLISmokeRegression$$' ./cmd/hub

test-sdk: build ## Run TypeScript and Python SDK tests against bin/hub
	@command -v node >/dev/null 2>&1 || { echo "missing tool: node; install: brew install node" >&2; exit 1; }
	@command -v npm >/dev/null 2>&1 || { echo "missing tool: npm; install: brew install node" >&2; exit 1; }
	@command -v python3 >/dev/null 2>&1 || { echo "missing tool: python3; install: brew install python" >&2; exit 1; }
	HUB_BIN="$(CURDIR)/bin/hub" npm --prefix sdk/ts test
	HUB_BIN="$(CURDIR)/bin/hub" PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$(CURDIR)/sdk/py" python3 -m unittest discover -s sdk/py/tests -v

clean: ## Remove build artifacts and coverage files
	rm -rf bin coverage.out
