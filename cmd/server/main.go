// Command kvstore-server starts a single KV store node.
//
// Usage:
//
//	kvstore-server --addr=:7001 --node-id=node1 --log-level=debug
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/SaikrishnanShankar/distributed-kv-store/internal/ring"
)

func main() {
	addr     := flag.String("addr",      ":7001",  "gRPC listen address")
	nodeID   := flag.String("node-id",  "node1",  "unique node identifier")
	logLevel := flag.String("log-level","info",   "log level: debug|info|warn|error")
	vnodes   := flag.Int("vnodes",       ring.DefaultVnodes, "virtual nodes per physical node")
	flag.Parse()

	log.SetFlags(log.Ltime | log.Lshortfile)
	if *logLevel == "debug" {
		log.Printf("[debug] starting node id=%s addr=%s vnodes=%d", *nodeID, *addr, *vnodes)
	}

	// Bootstrap the consistent hash ring with this node as the first member.
	// In a real cluster, each node advertises itself to peers via gossip;
	// peers then call ring.AddNode() for every node they discover.
	r := ring.New(*vnodes)
	if err := r.AddNode(*addr); err != nil {
		fmt.Fprintf(os.Stderr, "ring.AddNode: %v\n", err)
		os.Exit(1)
	}

	// Verify the ring is working.
	owner, err := r.GetNode("hello-world")
	if err != nil {
		fmt.Fprintf(os.Stderr, "ring.GetNode: %v\n", err)
		os.Exit(1)
	}
	log.Printf("[info] node %s started — ring has %d node(s), key 'hello-world' → %s",
		*nodeID, r.Size(), owner)

	// TODO (next component): start gRPC server on *addr
	// TODO (next component): start gossip listener
	// TODO (next component): start Prometheus metrics endpoint on :9090

	log.Printf("[info] server ready on %s (Ctrl+C to stop)", *addr)

	// Block until SIGINT/SIGTERM.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Printf("[info] shutting down node %s", *nodeID)
}
