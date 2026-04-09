// Package replication implements leader-follower replication.
//
// When a write arrives at any node, that node acts as the primary for that
// key. It writes locally first, then fans out the write concurrently to the
// N-1 other nodes in the key's replica set (determined by the consistent hash
// ring). Replicas apply the write via the InternalService.Replicate RPC.
package replication

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	kvstorev1 "github.com/SaikrishnanShankar/distributed-kv-store/proto"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/metrics"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/ring"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const replicaTimeout = 2 * time.Second

// Replicator fans out writes to peer nodes.
type Replicator struct {
	mu       sync.RWMutex
	selfAddr string
	factor   int
	ring     *ring.Ring
	clients  map[string]kvstorev1.InternalServiceClient
	conns    map[string]*grpc.ClientConn
	met      *metrics.Metrics
}

// New creates a Replicator.
// selfAddr is this node's own address (excluded from fan-out targets).
// factor is the replication factor (how many total nodes hold each key).
func New(selfAddr string, factor int, r *ring.Ring, met *metrics.Metrics) *Replicator {
	return &Replicator{
		selfAddr: selfAddr,
		factor:   factor,
		ring:     r,
		clients:  make(map[string]kvstorev1.InternalServiceClient),
		conns:    make(map[string]*grpc.ClientConn),
		met:      met,
	}
}

// AddPeer opens a persistent gRPC connection to addr and registers it.
// Safe to call multiple times for the same addr.
func (r *Replicator) AddPeer(addr string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.clients[addr]; ok {
		return nil
	}

	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}

	r.conns[addr] = conn
	r.clients[addr] = kvstorev1.NewInternalServiceClient(conn)
	log.Printf("[replication] connected to peer %s", addr)
	return nil
}

// RemovePeer closes and removes the connection to addr.
func (r *Replicator) RemovePeer(addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if conn, ok := r.conns[addr]; ok {
		conn.Close()
		delete(r.conns, addr)
		delete(r.clients, addr)
		log.Printf("[replication] disconnected peer %s", addr)
	}
}

// Replicate fans out a write to all replica nodes for req.Key.
// It sends to all replicas concurrently and waits for all to finish.
// Failed replicas are logged but do not cause Replicate to return an error —
// we prioritise availability over strong consistency (AP model).
func (r *Replicator) Replicate(ctx context.Context, req *kvstorev1.ReplicateRequest) {
	start := time.Now()
	defer func() {
		r.met.ReplicationDuration.Observe(time.Since(start).Seconds())
	}()

	targets, err := r.ring.GetNodes(req.Key, r.factor)
	if err != nil {
		log.Printf("[replication] ring.GetNodes(%q): %v", req.Key, err)
		return
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	var wg sync.WaitGroup
	for _, addr := range targets {
		if addr == r.selfAddr {
			continue // already written locally
		}
		client, ok := r.clients[addr]
		if !ok {
			log.Printf("[replication] no connection to peer %s (not yet added?)", addr)
			continue
		}

		wg.Add(1)
		go func(peer string, c kvstorev1.InternalServiceClient) {
			defer wg.Done()
			rctx, cancel := context.WithTimeout(ctx, replicaTimeout)
			defer cancel()
			if _, err := c.Replicate(rctx, req); err != nil {
				log.Printf("[replication] peer %s failed: %v", peer, err)
				r.met.ReplicationFailures.WithLabelValues(peer).Inc()
			}
		}(addr, client)
	}
	wg.Wait()
}

// Factor returns the configured replication factor.
func (r *Replicator) Factor() int { return r.factor }

// Close shuts down all peer connections cleanly.
func (r *Replicator) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for addr, conn := range r.conns {
		conn.Close()
		delete(r.conns, addr)
		delete(r.clients, addr)
	}
}
