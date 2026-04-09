// Package server implements the gRPC KVStoreService.
//
// # Responsibilities
//
// This package sits between the network and the storage engine:
//
//	gRPC client → server.Server → store.Store (reads/writes)
//	                            → ring.Ring   (key routing, replica selection)
//	                            → eventBus    (Watch streaming)
//
// # Request routing (single-node vs cluster)
//
// In a single-node deployment, every request is served locally. In a
// multi-node cluster (built in the replication component), the server uses
// the consistent hash ring to determine which node owns a key:
//
//   - If this node owns the key → serve locally.
//   - If another node owns the key → forward the request via a gRPC client
//     call to the correct node (peer forwarding, TODO in replication layer).
//
// For now, all operations are served locally. The ring is already wired in
// so adding peer forwarding later is a matter of filling in the TODOs.
//
// # Watch streaming
//
// Watch() is a server-streaming RPC: the client sends one request and receives
// a stream of WatchEvents until it cancels. We implement this with an in-memory
// event bus — a simple pub/sub where each subscriber is a buffered channel.
// Events are published synchronously on every Put/Delete; slow subscribers
// drop events rather than blocking the writer (the same choice Kubernetes and
// etcd make for their watch streams).
package server

import (
	"context"
	"strings"
	"sync"
	"time"

	kvstorev1 "github.com/SaikrishnanShankar/distributed-kv-store/proto"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/gossip"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/replication"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/ring"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server implements kvstorev1.KVStoreServiceServer and kvstorev1.InternalServiceServer.
type Server struct {
	kvstorev1.UnimplementedKVStoreServiceServer
	kvstorev1.UnimplementedInternalServiceServer

	store       *store.Store
	ring        *ring.Ring
	replicator  *replication.Replicator
	gossip      *gossip.Engine
	nodeID      string
	addr        string

	bus *eventBus
}

// New creates a Server. The caller is responsible for registering it with a
// grpc.Server and starting the listener.
func New(s *store.Store, r *ring.Ring, rep *replication.Replicator, g *gossip.Engine, nodeID, addr string) *Server {
	return &Server{
		store:      s,
		ring:       r,
		replicator: rep,
		gossip:     g,
		nodeID:     nodeID,
		addr:       addr,
		bus:        newEventBus(),
	}
}

// ── KVStoreService RPC implementations ───────────────────────────────────────

// Get retrieves a key from the store.
//
// Routing note: in a multi-node cluster we would check ring.GetNode(key) and
// forward to the correct peer if it's not this node. For now we serve locally.
func (s *Server) Get(ctx context.Context, req *kvstorev1.GetRequest) (*kvstorev1.GetResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key must not be empty")
	}

	val, ok := s.store.Get(req.Key)
	if !ok {
		return &kvstorev1.GetResponse{
			Key:       req.Key,
			Found:     false,
			ServedBy:  s.addr,
		}, nil
	}

	resp := &kvstorev1.GetResponse{
		Key:      req.Key,
		Value:    val,
		Found:    true,
		ServedBy: s.addr,
	}
	return resp, nil
}

// Put stores a key-value pair with an optional TTL.
//
// Write path:
//  1. Validate inputs.
//  2. Write to local store (WAL + memory).
//  3. Publish a WatchEvent to all matching subscribers.
//  4. TODO (replication layer): replicate to N-1 followers via ReplicateRPC.
func (s *Server) Put(ctx context.Context, req *kvstorev1.PutRequest) (*kvstorev1.PutResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key must not be empty")
	}
	if req.TtlSeconds < 0 {
		return nil, status.Error(codes.InvalidArgument, "ttl_seconds must be >= 0")
	}

	if err := s.store.Put(req.Key, req.Value, req.TtlSeconds); err != nil {
		return nil, status.Errorf(codes.Internal, "store put: %v", err)
	}

	// Notify Watch subscribers.
	s.bus.publish(&kvstorev1.WatchEvent{
		Type:  kvstorev1.WatchEvent_EVENT_TYPE_PUT,
		Key:   req.Key,
		Value: req.Value,
	})

	// Fan out to replica nodes asynchronously.
	// Use context.Background() — the request ctx is cancelled once Put returns,
	// which would kill the replication goroutine before it finishes.
	go s.replicator.Replicate(context.Background(), &kvstorev1.ReplicateRequest{
		Key:        req.Key,
		Value:      req.Value,
		TtlSeconds: req.TtlSeconds,
		IsDelete:   false,
		Version:    time.Now().UnixNano(),
	})

	replicas, _ := s.ring.GetNodes(req.Key, s.replicator.Factor())
	return &kvstorev1.PutResponse{
		Success:      true,
		PrimaryNode:  s.addr,
		ReplicaNodes: replicas,
	}, nil
}

// Delete removes a key.
func (s *Server) Delete(ctx context.Context, req *kvstorev1.DeleteRequest) (*kvstorev1.DeleteResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key must not be empty")
	}

	if err := s.store.Delete(req.Key); err != nil {
		return nil, status.Errorf(codes.Internal, "store delete: %v", err)
	}

	s.bus.publish(&kvstorev1.WatchEvent{
		Type: kvstorev1.WatchEvent_EVENT_TYPE_DELETE,
		Key:  req.Key,
	})

	go s.replicator.Replicate(context.Background(), &kvstorev1.ReplicateRequest{
		Key:      req.Key,
		IsDelete: true,
		Version:  time.Now().UnixNano(),
	})

	return &kvstorev1.DeleteResponse{Deleted: true}, nil
}

// List returns keys matching a prefix, with optional pagination.
func (s *Server) List(ctx context.Context, req *kvstorev1.ListRequest) (*kvstorev1.ListResponse, error) {
	limit := int(req.Limit)
	if limit <= 0 {
		limit = 100 // server-side default
	}

	keys := s.store.List(req.Prefix, limit)
	return &kvstorev1.ListResponse{Keys: keys}, nil
}

// Watch streams WatchEvents to the client for all keys matching key_prefix.
//
// This is a server-streaming RPC. The client calls Watch once and receives a
// stream of events until it cancels the context (client disconnect) or the
// server shuts down.
//
// Design: each Watch call creates a buffered channel (capacity 64). Events are
// published by Put/Delete via the eventBus. If the channel fills up (slow
// client), new events are dropped — we prefer losing events over blocking
// the Put/Delete hot path.
//
// Interview question: "Why not block on a slow watcher?"
// Because Watch is a non-critical consumer. A single slow Watch client should
// never impact the write throughput of other clients. This is the same
// decision etcd, Kubernetes, and Redis pub/sub make. The client is expected
// to reconnect and re-sync if it falls too far behind.
func (s *Server) Watch(req *kvstorev1.WatchRequest, stream kvstorev1.KVStoreService_WatchServer) error {
	ch, unsub := s.bus.subscribe(req.KeyPrefix)
	defer unsub()

	for {
		select {
		case <-stream.Context().Done():
			// Client disconnected or cancelled.
			return nil
		case ev, ok := <-ch:
			if !ok {
				return nil // bus was closed (server shutdown)
			}
			if err := stream.Send(ev); err != nil {
				return err // client gone
			}
		}
	}
}

// ── InternalService (node-to-node RPCs) ──────────────────────────────────────

// Gossip handles an incoming gossip message from a peer.
// It merges the peer's membership view into our own and returns our view.
func (s *Server) Gossip(ctx context.Context, msg *kvstorev1.GossipMessage) (*kvstorev1.GossipMessage, error) {
	return s.gossip.HandleGossip(msg), nil
}

// NodeInfo returns metadata about this node.
// Called by peers during gossip health checks.
func (s *Server) NodeInfo(ctx context.Context, _ *kvstorev1.NodeInfoRequest) (*kvstorev1.NodeInfoResponse, error) {
	return &kvstorev1.NodeInfoResponse{
		NodeId:   s.nodeID,
		Address:  s.addr,
		Status:   "healthy",
		KeyCount: int64(s.store.Len()),
	}, nil
}

// Replicate applies a replication request from the primary node.
// The primary calls this on every follower after a successful local write.
func (s *Server) Replicate(ctx context.Context, req *kvstorev1.ReplicateRequest) (*kvstorev1.ReplicateResponse, error) {
	var err error
	if req.IsDelete {
		err = s.store.Delete(req.Key)
	} else {
		err = s.store.Put(req.Key, req.Value, req.TtlSeconds)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "replicate: %v", err)
	}
	return &kvstorev1.ReplicateResponse{Success: true}, nil
}

// ── Event bus (for Watch streaming) ──────────────────────────────────────────

type eventBus struct {
	mu   sync.RWMutex
	subs []*subscriber
}

type subscriber struct {
	prefix string
	ch     chan *kvstorev1.WatchEvent
}

func newEventBus() *eventBus {
	return &eventBus{}
}

// subscribe registers interest in events for keys with the given prefix.
// Returns a channel that receives matching events and an unsubscribe function
// that must be called when the Watch ends (deferred in Watch()).
func (b *eventBus) subscribe(prefix string) (chan *kvstorev1.WatchEvent, func()) {
	ch := make(chan *kvstorev1.WatchEvent, 64)
	sub := &subscriber{prefix: prefix, ch: ch}

	b.mu.Lock()
	b.subs = append(b.subs, sub)
	b.mu.Unlock()

	unsub := func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		for i, s := range b.subs {
			if s == sub {
				b.subs = append(b.subs[:i], b.subs[i+1:]...)
				close(s.ch)
				return
			}
		}
	}
	return ch, unsub
}

// publish sends ev to all subscribers whose prefix matches ev.Key.
// Non-blocking: slow subscribers drop events rather than blocking the caller.
func (b *eventBus) publish(ev *kvstorev1.WatchEvent) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, s := range b.subs {
		if strings.HasPrefix(ev.Key, s.prefix) {
			select {
			case s.ch <- ev:
			default:
				// Subscriber channel full — drop. See doc comment on Watch().
			}
		}
	}
}

// startupTime is captured once so NodeInfo can report uptime.
var startupTime = time.Now()
