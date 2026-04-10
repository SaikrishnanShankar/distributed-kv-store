# Multi-stage build — keeps the final image small (~15MB vs ~800MB with Go toolchain).
#
# Stage 1 (builder): compile both binaries inside a Go container.
# Stage 2 (final):   copy only the binaries into a minimal Alpine image.
#
# Why Alpine over scratch?
# scratch produces the smallest image but has no shell, no ca-certificates,
# and no libc — hard to debug in prod. Alpine gives us a shell + certs + apk
# at only ~5MB overhead. Good tradeoff for a portfolio project.

# ── Stage 1: build ────────────────────────────────────────────────────────────
FROM golang:1.23-alpine AS builder

# protoc + make are needed to generate proto files before building.
RUN apk --no-cache add protobuf make

WORKDIR /app

# Copy dependency files first so Docker can cache this layer.
# If go.mod/go.sum haven't changed, `go mod download` is skipped on rebuilds.
COPY go.mod go.sum ./
RUN go mod download

# Install protoc Go plugins (uses the module cache from go mod download).
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.35.2 && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

COPY . .

# Generate protobuf Go code (*.pb.go are gitignored, so must be generated here).
RUN make proto

# CGO_ENABLED=0: pure Go binary (no C dependencies) — required for Alpine/scratch.
# -ldflags="-s -w": strip debug symbols → ~30% smaller binary.
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/kvstore-server  ./cmd/server
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o bin/kvstore-gateway ./cmd/gateway

# ── Stage 2: final image ──────────────────────────────────────────────────────
FROM alpine:3.19

# ca-certificates: needed for TLS connections to external services (S3, etc.)
RUN apk --no-cache add ca-certificates

WORKDIR /app

COPY --from=builder /app/bin/kvstore-server  ./kvstore-server
COPY --from=builder /app/bin/kvstore-gateway ./kvstore-gateway

# gRPC | HTTP | Prometheus
EXPOSE 7001 8080 9090

# Default: run the server. Override with CMD in docker-compose or K8s.
ENTRYPOINT ["./kvstore-server"]
