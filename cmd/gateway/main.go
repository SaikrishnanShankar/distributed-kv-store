// Command kvstore-gateway is the REST-to-gRPC gateway.
//
// It exposes an HTTP/JSON API that translates to gRPC calls on the KV store
// cluster. This lets HTTP clients (curl, browsers, SDKs without gRPC support)
// interact with the cluster without needing the protobuf client.
//
// Usage:
//
//	kvstore-gateway --http-addr=:8080 --grpc-addr=localhost:7001
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	httpAddr := flag.String("http-addr", ":8080",          "HTTP listen address")
	grpcAddr := flag.String("grpc-addr", "localhost:7001", "upstream gRPC server address")
	flag.Parse()

	log.SetFlags(log.Ltime | log.Lshortfile)
	log.Printf("[info] gateway starting — HTTP %s → gRPC %s", *httpAddr, *grpcAddr)

	// TODO (gateway component): set up grpc.Dial to *grpcAddr
	// TODO (gateway component): register HTTP handlers that call gRPC stubs
	// TODO (gateway component): add request tracing middleware

	log.Printf("[info] gateway ready on %s (Ctrl+C to stop)", *httpAddr)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Printf("[info] gateway shutting down")
}
