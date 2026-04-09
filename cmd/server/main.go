// Command kvstore-server starts a single KV store node.
//
// Usage (single node):
//
//	kvstore-server --node-id=node1 --addr=:7001 --wal=data/node1.wal
//
// Usage (3-node cluster):
//
//	kvstore-server --node-id=node1 --addr=:7001 --wal=data/node1.wal --peers=:7002,:7003
//	kvstore-server --node-id=node2 --addr=:7002 --wal=data/node2.wal --peers=:7001,:7003
//	kvstore-server --node-id=node3 --addr=:7003 --wal=data/node3.wal --peers=:7001,:7002
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	kvstorev1 "github.com/SaikrishnanShankar/distributed-kv-store/proto"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/gossip"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/metrics"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/replication"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/ring"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/server"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	nodeID      := flag.String("node-id",            "node1", "unique node identifier")
	addr        := flag.String("addr",               ":7001", "gRPC listen address (host:port)")
	metricsAddr := flag.String("metrics-addr",       ":9090", "Prometheus /metrics HTTP address")
	walPath     := flag.String("wal",                "",      "WAL file path (empty = memory-only)")
	peers       := flag.String("peers",              "",      "comma-separated peer addresses e.g. :7002,:7003")
	factor      := flag.Int("replication-factor",    3,       "number of nodes that hold each key")
	vnodes      := flag.Int("vnodes", ring.DefaultVnodes,     "virtual nodes per physical node")
	flag.Parse()

	log.SetFlags(log.Ltime | log.Lshortfile)
	log.Printf("[info] starting node id=%s addr=%s peers=%q rf=%d", *nodeID, *addr, *peers, *factor)

	// ── Metrics ───────────────────────────────────────────────────────────────
	met := metrics.New(*nodeID, *addr)
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", met.Handler())
		log.Printf("[info] Prometheus metrics on %s/metrics", *metricsAddr)
		if err := http.ListenAndServe(*metricsAddr, mux); err != nil {
			log.Printf("[error] metrics server: %v", err)
		}
	}()

	// ── Storage engine ────────────────────────────────────────────────────────
	kvStore, err := store.Open(store.Options{WALPath: *walPath})
	if err != nil {
		fmt.Fprintf(os.Stderr, "open store: %v\n", err)
		os.Exit(1)
	}
	defer kvStore.Close()

	// ── Consistent hash ring ──────────────────────────────────────────────────
	hashRing := ring.New(*vnodes)
	if err := hashRing.AddNode(*addr); err != nil {
		fmt.Fprintf(os.Stderr, "ring.AddNode self: %v\n", err)
		os.Exit(1)
	}

	// ── Replicator ────────────────────────────────────────────────────────────
	replicator := replication.New(*addr, *factor, hashRing, met)
	defer replicator.Close()

	// Add peers to both the ring and the replicator.
	if *peers != "" {
		for _, peer := range strings.Split(*peers, ",") {
			peer = strings.TrimSpace(peer)
			if peer == "" {
				continue
			}
			if err := hashRing.AddNode(peer); err != nil {
				log.Printf("[warn] ring.AddNode %s: %v", peer, err)
			}
			if err := replicator.AddPeer(peer); err != nil {
				log.Printf("[warn] replicator.AddPeer %s: %v", peer, err)
			}
		}
	}

	// ── Gossip engine ─────────────────────────────────────────────────────────
	gossipEngine := gossip.New(*addr, hashRing, replicator, met)
	if *peers != "" {
		for _, peer := range strings.Split(*peers, ",") {
			peer = strings.TrimSpace(peer)
			if peer == "" {
				continue
			}
			if err := gossipEngine.AddPeer(peer); err != nil {
				log.Printf("[warn] gossip.AddPeer %s: %v", peer, err)
			}
		}
	}
	gossipEngine.Start()
	defer gossipEngine.Stop()

	// ── gRPC server ───────────────────────────────────────────────────────────
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen %s: %v\n", *addr, err)
		os.Exit(1)
	}

	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			loggingInterceptor,
			metricsInterceptor(met),
		),
	)

	kvServer := server.New(kvStore, hashRing, replicator, gossipEngine, *nodeID, *addr)
	kvstorev1.RegisterKVStoreServiceServer(grpcServer, kvServer)
	kvstorev1.RegisterInternalServiceServer(grpcServer, kvServer)
	reflection.Register(grpcServer)

	// Poll store.Len() every 5s and update the keys gauge.
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for range t.C {
			met.KeysTotal.Set(float64(kvStore.Len()))
		}
	}()

	go func() {
		log.Printf("[info] gRPC listening on %s (ring size: %d nodes)", *addr, hashRing.Size())
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("[error] grpc serve: %v", err)
		}
	}()

	// ── Graceful shutdown ─────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Printf("[info] shutting down node %s...", *nodeID)
	grpcServer.GracefulStop()
	log.Printf("[info] node %s stopped", *nodeID)
}

func loggingInterceptor(
	ctx context.Context,
	req interface{},
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (interface{}, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	log.Printf("[rpc] %s duration=%s err=%v", info.FullMethod, time.Since(start), err)
	return resp, err
}

// metricsInterceptor records request latency and count for every unary RPC.
func metricsInterceptor(met *metrics.Metrics) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		start := time.Now()
		resp, err := handler(ctx, req)

		status := "ok"
		if err != nil {
			status = "error"
		}
		// Use just the method name (e.g. "Put") not the full path.
		method := info.FullMethod
		if idx := len(method) - 1; idx >= 0 {
			for i := len(method) - 1; i >= 0; i-- {
				if method[i] == '/' {
					method = method[i+1:]
					break
				}
			}
		}

		dur := time.Since(start).Seconds()
		met.RequestDuration.WithLabelValues(method, status).Observe(dur)
		met.RequestsTotal.WithLabelValues(method, status).Inc()

		return resp, err
	}
}
