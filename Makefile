SHELL := /bin/bash
GO ?= go

.PHONY: all lint test chaos bench cluster build clean

all: lint test

build:
	mkdir -p bin
	$(GO) build -o bin/raftd ./cmd/raftd
	$(GO) build -o bin/raftctl ./cmd/raftctl

lint:
	@unformatted=$$($(GO)fmt -l . 2>/dev/null || gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "Unformatted files:"; echo "$$unformatted"; exit 1; fi
	$(GO) vet ./...
	@if command -v golangci-lint >/dev/null 2>&1; then golangci-lint run ./...; fi
	@if command -v gitleaks >/dev/null 2>&1; then gitleaks detect --no-banner --source .; fi

test:
	@if [ "$$(uname -s)" = "Darwin" ]; then ulimit -n 10240; fi; \
	$(GO) test -race -count=1 ./pkg/...

chaos:
	@if [ "$$(uname -s)" = "Darwin" ]; then ulimit -n 10240; fi; \
	$(GO) test -race -v -count=1 -run TestChaos ./pkg/chaos -runs=100

bench: build
	@if [ "$$(uname -s)" = "Darwin" ]; then ulimit -n 10240; fi; \
	python3 scripts/bench.py

cluster: build
	@if [ "$$(uname -s)" = "Darwin" ]; then ulimit -n 10240; fi; \
	python3 scripts/cluster_demo.py

clean:
	rm -rf bin data bench-out *.porcupine.html coverage.txt
