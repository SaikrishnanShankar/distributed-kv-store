.PHONY: dev build test test-race bench lint proto fmt clean docker-build help

BINARY_SERVER  := bin/kvstore-server
BINARY_GATEWAY := bin/kvstore-gateway
MODULE         := github.com/distributed-kv/kvstore
DOCKER_IMAGE   := kvstore
DOCKER_TAG     := latest

## dev: Run a single KV store node locally (no Docker, no K8s)
dev: build
	@echo "Starting kvstore node on :7001..."
	./$(BINARY_SERVER) --addr=:7001 --node-id=node1 --log-level=debug

## build: Compile server and gateway binaries into bin/
build:
	@mkdir -p bin
	go build -o $(BINARY_SERVER)  ./cmd/server
	go build -o $(BINARY_GATEWAY) ./cmd/gateway

## test: Run all tests (no race detector, fast feedback)
test:
	go test ./... -count=1

## test-race: Run all tests with the race detector (use before every commit)
test-race:
	go test ./... -race -count=1

## bench: Run benchmarks (useful for profiling ring lookup perf)
bench:
	go test ./... -bench=. -benchmem -run='^$$'

## lint: Run golangci-lint (install: brew install golangci-lint)
lint:
	golangci-lint run ./...

## fmt: Format all Go code
fmt:
	gofmt -w -s .

## proto: Generate Go code from .proto files
## Requires: protoc + protoc-gen-go + protoc-gen-go-grpc
## Install: brew install protobuf && go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
##          go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
proto:
	protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/kvstore.proto

## docker-build: Build Docker image
docker-build:
	docker build -t $(DOCKER_IMAGE):$(DOCKER_TAG) .

## clean: Remove compiled binaries
clean:
	rm -rf bin/

## help: Show this help
help:
	@grep -E '^## ' Makefile | sed 's/## //'
