module github.com/SaikrishnanShankar/distributed-kv-store

go 1.22

// External dependencies are added as we build each component:
// - google.golang.org/grpc        → cmd/server (gRPC server)
// - google.golang.org/protobuf    → proto/ (protobuf generated code)
// - github.com/prometheus/client_golang → internal/metrics
// - github.com/grpc-ecosystem/grpc-gateway/v2 → cmd/gateway (REST bridge)
//
// Run `go mod tidy` after installing Go to pull these in automatically.
