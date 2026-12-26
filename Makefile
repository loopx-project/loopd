NODE ?= node
NPX ?= npx
GO ?= go
PYTHON ?= python3
LOOPCTL_BIN ?= bin/loopctl

.PHONY: all build build-loopd build-loopctl vet test test-go dst bench ratchet clean help

all: build

build: build-loopd build-loopctl

build-loopd:
	$(NPX) tsc -p loopd/tsconfig.json

build-loopctl:
	@mkdir -p $(dir $(abspath $(LOOPCTL_BIN)))
	cd cmd/loopctl && CGO_ENABLED=0 $(GO) build -trimpath -ldflags="-s -w" -o $(abspath $(LOOPCTL_BIN)) .

vet:
	cd cmd/loopctl && $(GO) vet ./...

test-go:
	cd cmd/loopctl && $(GO) vet ./... && $(GO) test -race -count=1 ./...

test: test-go
	$(NODE) --no-warnings --experimental-sqlite --experimental-strip-types --test loopd/test/*.test.ts

dst: build-loopd build-loopctl
	$(NODE) --no-warnings --experimental-sqlite --experimental-strip-types --test tests/dst/*.test.ts

bench: build-loopd build-loopctl
	$(NODE) --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate

ratchet:
	$(PYTHON) scripts/ratchet_check.py

clean:
	rm -rf bin loopd/dist

help:
	@echo "Targets:"
	@echo "  build          Build loopd daemon and static Go loopctl binary"
	@echo "  build-loopd    Compile loopd TypeScript daemon to loopd/dist/"
	@echo "  build-loopctl  Build static Go loopctl binary to $(LOOPCTL_BIN) (gitignored)"
	@echo "  test           Run Go race tests and loopd unit tests"
	@echo "  test-go        Run Go vet and -race unit tests for cmd/loopctl"
	@echo "  dst            Run Deterministic Simulation, SIGKILL, and CLI invariant suites"
	@echo "  bench          Run UDS latency & WAL contention benchmark (--ci-gate)"
	@echo "  ratchet        Run hard anti-entropy ratchet gate (<= 1 MiB, zero legacy paths)"
	@echo "  clean          Remove build artifacts (bin/, loopd/dist/)"
