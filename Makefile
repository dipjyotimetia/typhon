.PHONY: proto proto-check proto-python proto-lint sdk-proto sdk-proto-check sdk-test sdk-e2e test test-race conformance lint staticcheck vuln gate refserver typhon adapters

export PATH := $(PATH):$(shell go env GOPATH)/bin

# Buf drives proto generation, lint, format and breaking checks. The Go
# plugins are pinned as Go tool dependencies in go.mod, so `make proto` needs
# no network beyond the first module download and one fetch of the
# protovalidate module (buf.lock) from buf.build.
BUF_VERSION ?= v1.76.0
BUF ?= go run github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)

proto:
	$(BUF) generate
	$(BUF) generate --template buf.gen.connect.yaml

# proto-check fails when checked-in generated code is stale or missing.
proto-check: proto
	git add -N -- '*.pb.go' '*.connect.go'
	git diff --exit-code -- '*.pb.go' '*.connect.go'

# proto-python regenerates the echo sidecar's stubs from BSR remote plugins.
proto-python:
	$(BUF) generate --template buf.gen.python.yaml

# sdk-proto regenerates the TypeScript and Python SDKs' protobuf code
# (sdk/typescript/src/gen, sdk/python/src/typhon_sdk/_proto). It needs
# `npm ci` in sdk/typescript (protoc-gen-es is pinned there) and network
# access for the Python plugins, which are BSR remote plugins.
sdk-proto:
	$(BUF) generate --template sdk/typescript/buf.gen.yaml
	$(BUF) generate --template sdk/python/buf.gen.yaml
	python3 sdk/python/scripts/fix_imports.py

# sdk-proto-check fails when the SDKs' checked-in generated code is stale.
sdk-proto-check: sdk-proto
	git add -N -- sdk/typescript/src/gen sdk/python/src/typhon_sdk/_proto
	git diff --exit-code -- sdk/typescript/src/gen sdk/python/src/typhon_sdk/_proto

# sdk-test runs each SDK's own checks (lint, types, unit tests, packaging).
sdk-test:
	cd sdk/typescript && npm ci && npm run check
	cd sdk/python && uv sync --locked && uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest

# sdk-e2e runs both SDKs' echo adapters through the conformance kits and
# `typhon run` (sdk/scripts/e2e.sh). Run sdk-test first: it builds them.
sdk-e2e:
	bash sdk/scripts/e2e.sh

proto-lint:
	$(BUF) lint
	$(BUF) format --diff --exit-code
	$(BUF) breaking --against '.git#branch=main'

test:
	go test ./...

# Check the real scheduler budget before instrumented packages compete for CPU.
test-race:
	go test -count=1 -run '^TestRunSystemLag$$' ./internal/engine/scheduler
	go test -race ./...

conformance:
	go test ./conformance/... ./pkg/adapterkit/...

lint:
	go vet ./...

# staticcheck is pinned as a Go tool dependency in go.mod and built with the
# project's toolchain, so it can read go1.27 code. SA1019 (deprecated APIs)
# is off: the gRPC adapter keeps the v1alpha reflection fallback for older
# servers on purpose, and the conformance host still dials with DialContext.
# prototypes/ holds throwaway spikes and is skipped like in the gofmt check.
staticcheck:
	go tool staticcheck -checks 'inherit,-SA1019' $$(go list ./... | grep -v '/prototypes/')

vuln:
	GOTOOLCHAIN=go1.27.5 go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...

refserver:
	go build -o bin/refserver ./cmd/refserver

typhon:
	go build -o bin/typhon ./cmd/typhon

# The sidecar adapters that are not in the core binary (extensions/), and
# the Kafka adapter as a standalone sidecar (typhon run serves it in
# process). Pin them next to a plan with `typhon adapters add --lock`.
adapters:
	go build -o bin/typhon-pubsub ./extensions/pubsub/cmd/typhon-pubsub
	go build -o bin/typhon-temporal ./extensions/temporal/cmd/typhon-temporal
	go build -o bin/typhon-kafka ./cmd/kafka-adapter

gate:
	chmod +x prototypes/gate/run_gate.sh
	go run ./prototypes/gate/cmd/gate -smoke
