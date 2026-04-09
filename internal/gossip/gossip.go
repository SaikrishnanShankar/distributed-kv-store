// Package gossip implements the SWIM-inspired gossip protocol for cluster
// membership and failure detection.
//
// # How gossip works
//
// Every gossipInterval, each node:
//  1. Increments its own heartbeat counter.
//  2. Picks a random alive peer.
//  3. Sends its full membership table to that peer (GossipMessage RPC).
//  4. Receives the peer's membership table and merges it locally.
//
// Merge rule: for each member, keep the entry with the higher heartbeat.
// A higher heartbeat means "I heard about this node more recently."
//
// # Failure detection
//
// A separate goroutine scans the membership table every failureCheckInterval:
//   - If a node's heartbeat hasn't increased in > suspectAfter → mark "suspect"
//   - If still no increase after > deadAfter → mark "dead"
//     → remove from ring, remove from replicator (stops writes going there)
//
// When a dead node comes back (heartbeat starts increasing again):
//   - Mark "alive", add back to ring and replicator.
//
// # Why gossip instead of a centralised coordinator?
//
// A central coordinator (ZooKeeper, etcd) is a single point of failure and
// a scalability bottleneck. Gossip is decentralised: any node can fail without
// taking down membership tracking. The tradeoff is eventual consistency —
// there's a brief window where different nodes have different views of who is
// alive. For a KV store this is acceptable: stale replica sets cause a few
// extra retries, not data loss.
//
// This is the approach used by Cassandra, Consul, and Amazon Dynamo.
package gossip

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	kvstorev1 "github.com/SaikrishnanShankar/distributed-kv-store/proto"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/metrics"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/replication"
	"github.com/SaikrishnanShankar/distributed-kv-store/internal/ring"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	gossipInterval       = 1 * time.Second
	failureCheckInterval = 2 * time.Second
	suspectAfter         = 5 * time.Second  // no heartbeat for 5s → suspect
	deadAfter            = 10 * time.Second // no heartbeat for 10s → dead
	gossipRPCTimeout     = 500 * time.Millisecond
)

const (
	StatusAlive   = "alive"
	StatusSuspect = "suspect"
	StatusDead    = "dead"
)

// member is one node's local record of another cluster member.
type member struct {
	addr      string
	heartbeat uint64
	status    string
	seenAt    time.Time // when we last received an updated heartbeat
}

// Engine is the gossip engine for one node.
type Engine struct {
	mu       sync.RWMutex
	selfAddr string
	members  map[string]*member // addr → state

	ring       *ring.Ring
	replicator *replication.Replicator
	met        *metrics.Metrics

	// gRPC clients to peers — keyed by addr.
	clients map[string]kvstorev1.InternalServiceClient
	conns   map[string]*grpc.ClientConn

	stopCh chan struct{}
	doneCh chan struct{}
}

// New creates a gossip Engine. Call Start() to begin gossiping.
func New(selfAddr string, r *ring.Ring, rep *replication.Replicator, met *metrics.Metrics) *Engine {
	e := &Engine{
		selfAddr:   selfAddr,
		ring:       r,
		replicator: rep,
		met:        met,
		members:    make(map[string]*member),
		clients:    make(map[string]kvstorev1.InternalServiceClient),
		conns:      make(map[string]*grpc.ClientConn),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	// Register self as alive with heartbeat 0.
	e.members[selfAddr] = &member{
		addr:   selfAddr,
		status: StatusAlive,
		seenAt: time.Now(),
	}
	return e
}

// AddPeer registers a peer address. Opens a gRPC connection and adds it to
// the membership table as alive. Safe to call before Start().
func (e *Engine) AddPeer(addr string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if _, ok := e.clients[addr]; ok {
		return nil
	}

	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}

	e.conns[addr] = conn
	e.clients[addr] = kvstorev1.NewInternalServiceClient(conn)

	if _, ok := e.members[addr]; !ok {
		e.members[addr] = &member{
			addr:   addr,
			status: StatusAlive,
			seenAt: time.Now(),
		}
	}
	return nil
}

// Start launches the gossip and failure-detection goroutines.
func (e *Engine) Start() {
	go e.gossipLoop()
	go e.failureLoop()
}

// Stop shuts down the gossip engine cleanly.
func (e *Engine) Stop() {
	close(e.stopCh)
	<-e.doneCh

	e.mu.Lock()
	defer e.mu.Unlock()
	for _, conn := range e.conns {
		conn.Close()
	}
}

// Members returns a snapshot of the current membership table.
func (e *Engine) Members() []kvstorev1.MemberInfo {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]kvstorev1.MemberInfo, 0, len(e.members))
	for _, m := range e.members {
		out = append(out, kvstorev1.MemberInfo{
			Addr:      m.addr,
			Heartbeat: m.heartbeat,
			Status:    m.status,
		})
	}
	return out
}

// HandleGossip merges an incoming GossipMessage into local membership state.
// Called by the gRPC server when a peer sends us their membership table.
// Returns our own membership table so the peer can merge it too.
func (e *Engine) HandleGossip(msg *kvstorev1.GossipMessage) *kvstorev1.GossipMessage {
	e.mu.Lock()
	for _, info := range msg.Members {
		if info.Addr == e.selfAddr {
			continue // never update self based on what others think
		}
		local, ok := e.members[info.Addr]
		if !ok || info.Heartbeat > local.heartbeat {
			wasAlive := ok && local.status == StatusAlive
			wasDead := ok && local.status == StatusDead

			e.members[info.Addr] = &member{
				addr:      info.Addr,
				heartbeat: info.Heartbeat,
				status:    info.Status,
				seenAt:    time.Now(),
			}

			// If a node we thought was dead is now alive again — rejoin it.
			if wasDead && info.Status == StatusAlive {
				e.rejoinLocked(info.Addr)
			}
			// If a node we didn't know about appears as alive — add to ring.
			if !wasAlive && !ok && info.Status == StatusAlive {
				e.rejoinLocked(info.Addr)
			}
		}
	}
	e.mu.Unlock()

	return e.buildMessage()
}

// ── Internal loops ────────────────────────────────────────────────────────────

func (e *Engine) gossipLoop() {
	defer close(e.doneCh)
	ticker := time.NewTicker(gossipInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			e.gossipOnce()
		}
	}
}

func (e *Engine) gossipOnce() {
	// Increment own heartbeat.
	e.mu.Lock()
	if self, ok := e.members[e.selfAddr]; ok {
		self.heartbeat++
		self.seenAt = time.Now()
	}
	peer, client := e.randomAlivePeerLocked()
	e.mu.Unlock()

	if client == nil {
		return // no alive peers yet
	}

	msg := e.buildMessage()

	ctx, cancel := context.WithTimeout(context.Background(), gossipRPCTimeout)
	defer cancel()

	resp, err := client.Gossip(ctx, msg)
	if err != nil {
		log.Printf("[gossip] peer %s unreachable: %v", peer, err)
		return
	}

	e.HandleGossip(resp)
}

func (e *Engine) failureLoop() {
	ticker := time.NewTicker(failureCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			e.checkFailures()
		}
	}
}

func (e *Engine) checkFailures() {
	now := time.Now()
	e.mu.Lock()
	defer e.mu.Unlock()

	var alive, suspect, dead float64
	for addr, m := range e.members {
		if addr == e.selfAddr {
			alive++ // self is always alive
			continue
		}
		silent := now.Sub(m.seenAt)

		switch m.status {
		case StatusAlive:
			if silent > suspectAfter {
				log.Printf("[gossip] node %s is suspect (silent for %s)", addr, silent.Round(time.Second))
				m.status = StatusSuspect
				suspect++
			} else {
				alive++
			}
		case StatusSuspect:
			if silent > deadAfter {
				log.Printf("[gossip] node %s declared DEAD (silent for %s)", addr, silent.Round(time.Second))
				m.status = StatusDead
				e.evictLocked(addr)
				dead++
			} else {
				suspect++
			}
		case StatusDead:
			dead++
		}
	}

	e.met.MembersAlive.Set(alive)
	e.met.MembersSuspect.Set(suspect)
	e.met.MembersDead.Set(dead)
}

// ── Ring / replicator lifecycle ───────────────────────────────────────────────

// evictLocked removes a dead node from the ring and replicator.
// Caller must hold e.mu write lock.
func (e *Engine) evictLocked(addr string) {
	if err := e.ring.RemoveNode(addr); err != nil {
		log.Printf("[gossip] ring.RemoveNode %s: %v", addr, err)
	}
	e.replicator.RemovePeer(addr)
	log.Printf("[gossip] evicted %s from ring and replicator", addr)
}

// rejoinLocked adds a recovered node back into the ring and replicator.
// Caller must hold e.mu write lock.
func (e *Engine) rejoinLocked(addr string) {
	if err := e.ring.AddNode(addr); err != nil {
		// AddNode returns ErrNodeExists if already in ring — that's fine.
		log.Printf("[gossip] ring.AddNode %s: %v", addr, err)
	}
	if err := e.replicator.AddPeer(addr); err != nil {
		log.Printf("[gossip] replicator.AddPeer %s: %v", addr, err)
	}
	log.Printf("[gossip] rejoined %s into ring and replicator", addr)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

// randomAlivePeerLocked picks a random alive peer excluding self.
// Caller must hold e.mu (at least read lock).
func (e *Engine) randomAlivePeerLocked() (string, kvstorev1.InternalServiceClient) {
	var peers []string
	for addr, m := range e.members {
		if addr != e.selfAddr && m.status == StatusAlive {
			peers = append(peers, addr)
		}
	}
	if len(peers) == 0 {
		return "", nil
	}
	addr := peers[rand.Intn(len(peers))]
	return addr, e.clients[addr]
}

// buildMessage serialises our current membership table into a GossipMessage.
func (e *Engine) buildMessage() *kvstorev1.GossipMessage {
	e.mu.RLock()
	defer e.mu.RUnlock()

	msg := &kvstorev1.GossipMessage{
		Members: make([]*kvstorev1.MemberInfo, 0, len(e.members)),
	}
	for _, m := range e.members {
		msg.Members = append(msg.Members, &kvstorev1.MemberInfo{
			Addr:      m.addr,
			Heartbeat: m.heartbeat,
			Status:    m.status,
		})
	}
	return msg
}
