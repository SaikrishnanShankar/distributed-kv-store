# Distributed Key-Value Store

A production-quality distributed KV store built from scratch in Go, demonstrating consistent hashing, leader-follower replication, gossip-based failure detection, and full observability.

## Architecture

```
                        ┌─────────────────────────────────────────────┐
                        │                  Clients                     │
                        │          (curl / gRPC / SDK)                 │
                        └──────────────┬──────────────────────────────┘
                                       │
                        ┌──────────────▼──────────────────────────────┐
                        │           REST Gateway (:8080)               │
                        │   HTTP/JSON → gRPC proxy (cmd/gateway)       │
                        └──────────────┬──────────────────────────────┘
                                       │ gRPC
              ┌────────────────────────┼──────────────────────────┐
              │                        │                          │
   ┌──────────▼──────────┐  ┌──────────▼──────────┐  ┌──────────▼──────────┐
   │      Node 1 :7001   │  │      Node 2 :7002   │  │      Node 3 :7003   │
   │  ┌───────────────┐  │  │  ┌───────────────┐  │  │  ┌───────────────┐  │
   │  │  gRPC Server  │  │  │  │  gRPC Server  │  │  │  │  gRPC Server  │  │
   │  └───────┬───────┘  │  │  └───────┬───────┘  │  │  └───────┬───────┘  │
   │  ┌───────▼───────┐  │  │  ┌───────▼───────┐  │  │  ┌───────▼───────┐  │
   │  │  Hash Ring    │  │  │  │  Hash Ring    │  │  │  │  Hash Ring    │  │
   │  └───────┬───────┘  │  │  └───────┬───────┘  │  │  └───────┬───────┘  │
   │  ┌───────▼───────┐  │  │  ┌───────▼───────┐  │  │  ┌───────▼───────┐  │
   │  │  Store + WAL  │  │  │  │  Store + WAL  │  │  │  │  Store + WAL  │  │
   │  └───────────────┘  │  │  └───────────────┘  │  │  └───────────────┘  │
   │  ┌───────────────┐  │  │  ┌───────────────┐  │  │  ┌───────────────┐  │
   │  │  Gossip       │◄─┼──┼─►│  Gossip       │◄─┼──┼─►│  Gossip       │  │
   │  └───────────────┘  │  │  └───────────────┘  │  │  └───────────────┘  │
   │  Prometheus :9090   │  │  Prometheus :9090   │  │  Prometheus :9090   │
   └─────────────────────┘  └─────────────────────┘  └─────────────────────┘
              │                        │                          │
              └────────────────────────┼──────────────────────────┘
                                       │
                        ┌──────────────▼──────────────────────────────┐
                        │         Prometheus → Grafana                 │
                        │   Request latency, key count, node health    │
                        └─────────────────────────────────────────────┘
```

## Key Design Decisions

| Concern | Choice | Why |
|---|---|---|
| Key distribution | Consistent hashing + virtual nodes | O(1/N) keys remap on topology change vs O(1) for naive mod-N |
| Replication | Leader-follower, async fan-out | AP: availability over strong consistency |
| Failure detection | SWIM-inspired gossip | Decentralised, no SPOF coordinator |
| API | gRPC + REST gateway | Binary performance internally; HTTP/JSON for external clients |
| Durability | Write-ahead log (WAL) | Crash-safe without full persistence overhead |
| TTL expiry | Lazy + eager (background sweep) | Correct semantics + bounded memory |
| Hash function | MD5 (ring positions), FNV-1a (key lookup) | MD5 avoids clustering on sequential vnode keys |

## Quick Start

### Local (3-node cluster)

```bash
# Install Go 1.22+
brew install go protobuf

# Install protoc plugins
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
export PATH="$PATH:$(go env GOPATH)/bin"

# Generate proto, build, run
make proto
make dev-cluster

# In another terminal — use the REST API
curl -X PUT localhost:7001... # via grpcurl, or use the gateway:
curl -X PUT localhost:8080/keys/hello -d '{"value":"world"}'
curl localhost:8080/keys/hello
```

### Docker Compose (full stack + Prometheus + Grafana)

```bash
docker compose up

# REST gateway
curl -X PUT localhost:8080/keys/hello -d '{"value":"world"}'
curl localhost:8080/keys/hello

# Grafana dashboard
open http://localhost:3000   # admin/admin
```

### Kubernetes (minikube)

```bash
minikube start
eval $(minikube docker-env)
docker build -t kvstore:latest .

cd terraform
terraform init
terraform apply

# Access gateway
curl http://$(minikube ip):30080/health
```

## REST API

| Method | Path | Description |
|---|---|---|
| `GET` | `/keys/{key}` | Get a key |
| `PUT` | `/keys/{key}` | Set a key. Body: `{"value":"…","ttl_seconds":60}` |
| `DELETE` | `/keys/{key}` | Delete a key |
| `GET` | `/keys?prefix=&limit=` | List keys by prefix |
| `GET` | `/health` | Node info |

## gRPC API

```
service KVStoreService {
  rpc Get    (GetRequest)    returns (GetResponse);
  rpc Put    (PutRequest)    returns (PutResponse);
  rpc Delete (DeleteRequest) returns (DeleteResponse);
  rpc List   (ListRequest)   returns (ListResponse);
  rpc Watch  (WatchRequest)  returns (stream WatchEvent);
}
```

```bash
# Explore with grpcurl (reflection enabled)
grpcurl -plaintext localhost:7001 list
grpcurl -plaintext -d '{"key":"foo","value":"YmFy"}' localhost:7001 kvstore.v1.KVStoreService/Put
```

## Project Structure

```
kvstore/
├── cmd/
│   ├── server/          # KV store node entry point
│   └── gateway/         # REST-to-gRPC proxy
├── internal/
│   ├── ring/            # Consistent hashing with virtual nodes
│   ├── store/           # In-memory store + write-ahead log
│   ├── replication/     # Leader-follower replication fan-out
│   ├── gossip/          # SWIM-inspired failure detection
│   ├── server/          # gRPC service implementation
│   └── metrics/         # Prometheus metric definitions
├── proto/               # Protobuf definitions + generated Go code
├── k8s/                 # Raw Kubernetes manifests
├── helm/kvstore/        # Helm chart
├── terraform/           # IaC — provisions K8s via Helm
├── monitoring/          # Prometheus config + Grafana dashboard
└── .github/workflows/   # CI: test → docker push → helm lint
```

## Makefile

```bash
make dev            # single node on :7001
make dev-cluster    # 3-node cluster on :7001/:7002/:7003
make stop-cluster   # kill all local nodes
make test           # run tests
make test-race      # run tests with race detector
make bench          # run benchmarks
make proto          # regenerate protobuf Go code
make build          # compile binaries to bin/
make docker-build   # build Docker image
```

## Observability

Each node exposes Prometheus metrics at `:9090/metrics`:

| Metric | Type | Description |
|---|---|---|
| `kvstore_request_duration_seconds` | Histogram | RPC latency by method (p50/p95/p99) |
| `kvstore_requests_total` | Counter | Request count by method and status |
| `kvstore_replication_duration_seconds` | Histogram | Replication fan-out latency |
| `kvstore_replication_failures_total` | Counter | Failed replica writes per peer |
| `kvstore_members_alive/suspect/dead` | Gauge | Cluster membership health |
| `kvstore_keys_total` | Gauge | Keys in local store |
| `kvstore_wal_writes_total` | Counter | WAL append operations |

## Tech Stack

- **Language**: Go 1.22
- **API**: gRPC + REST gateway
- **Distribution**: Consistent hashing (MD5, 150 virtual nodes)
- **Replication**: Leader-follower, configurable replication factor
- **Failure detection**: SWIM-inspired gossip protocol
- **Durability**: Append-only write-ahead log with CRC32 checksums
- **Orchestration**: Kubernetes (StatefulSet) + Helm
- **IaC**: Terraform (kubernetes + helm providers)
- **Observability**: Prometheus metrics + Grafana dashboards
- **CI/CD**: GitHub Actions (test → docker push → helm lint)
