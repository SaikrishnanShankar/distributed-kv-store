package ring

import (
	"fmt"
	"math"
	"testing"
)

// ── Basic add/remove ──────────────────────────────────────────────────────────

func TestAddNode_CreatesVnodes(t *testing.T) {
	r := New(10)
	if err := r.AddNode("node1:7001"); err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	if r.Size() != 1 {
		t.Errorf("Size = %d, want 1", r.Size())
	}
	if len(r.ring) != 10 {
		t.Errorf("ring positions = %d, want 10 (vnodes)", len(r.ring))
	}
}

func TestAddNode_DuplicateReturnsError(t *testing.T) {
	r := New(10)
	r.AddNode("node1:7001")
	if err := r.AddNode("node1:7001"); err != ErrNodeExists {
		t.Errorf("duplicate AddNode: got %v, want ErrNodeExists", err)
	}
}

func TestRemoveNode_CleansUpVnodes(t *testing.T) {
	r := New(10)
	r.AddNode("node1:7001")
	r.AddNode("node2:7002")

	if err := r.RemoveNode("node1:7001"); err != nil {
		t.Fatalf("RemoveNode: %v", err)
	}
	if r.Size() != 1 {
		t.Errorf("Size = %d, want 1", r.Size())
	}
	// Only node2's vnodes should remain.
	if len(r.ring) != 10 {
		t.Errorf("ring positions = %d, want 10 (only node2's vnodes)", len(r.ring))
	}
	// Verify no stale node1 entries remain in nodeMap.
	for _, h := range r.ring {
		if r.nodeMap[h] == "node1:7001" {
			t.Error("stale node1 entry found in nodeMap after removal")
		}
	}
}

func TestRemoveNode_MissingReturnsError(t *testing.T) {
	r := New(10)
	if err := r.RemoveNode("ghost:9999"); err != ErrNodeMissing {
		t.Errorf("missing node RemoveNode: got %v, want ErrNodeMissing", err)
	}
}

// ── Lookup correctness ────────────────────────────────────────────────────────

func TestGetNode_EmptyRingReturnsError(t *testing.T) {
	r := New(10)
	_, err := r.GetNode("anykey")
	if err != ErrNoNodes {
		t.Errorf("empty ring: got %v, want ErrNoNodes", err)
	}
}

func TestGetNode_SingleNode(t *testing.T) {
	r := New(10)
	r.AddNode("node1:7001")

	node, err := r.GetNode("anykey")
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if node != "node1:7001" {
		t.Errorf("got %q, want node1:7001", node)
	}
}

// TestGetNode_Consistency is the MOST IMPORTANT property of consistent hashing:
// the same key must always map to the same node, for any number of calls.
func TestGetNode_Consistency(t *testing.T) {
	r := New(150)
	for _, addr := range []string{"node1:7001", "node2:7002", "node3:7003"} {
		r.AddNode(addr)
	}

	// Check 500 distinct keys, each 3 times.
	for i := 0; i < 500; i++ {
		key := fmt.Sprintf("user:session:%d", i)
		first, _ := r.GetNode(key)
		for rep := 0; rep < 3; rep++ {
			got, _ := r.GetNode(key)
			if got != first {
				t.Errorf("key %q: non-deterministic: got %q then %q", key, first, got)
			}
		}
	}
}

// TestGetNode_Distribution verifies that virtual nodes spread load evenly.
// With 150 vnodes per node, each physical node should receive ~33% of keys.
// We allow ±10 percentage points — anything tighter is flaky.
func TestGetNode_Distribution(t *testing.T) {
	r := New(150)
	nodes := []string{"node1:7001", "node2:7002", "node3:7003"}
	for _, n := range nodes {
		r.AddNode(n)
	}

	counts := make(map[string]int, len(nodes))
	const total = 30_000
	for i := 0; i < total; i++ {
		node, err := r.GetNode(fmt.Sprintf("key:%d", i))
		if err != nil {
			t.Fatalf("GetNode: %v", err)
		}
		counts[node]++
	}

	ideal := float64(total) / float64(len(nodes))
	for _, n := range nodes {
		got := float64(counts[n])
		pct := got / float64(total) * 100
		deviation := math.Abs(got-ideal) / ideal * 100
		t.Logf("%-20s %5d keys  %.1f%%  (deviation %.1f%%)", n, counts[n], pct, deviation)
		if deviation > 10 {
			t.Errorf("node %s: %.1f%% deviation, want ≤10%%", n, deviation)
		}
	}
}

// TestGetNode_MinimalRemapping is the KEY PROPERTY that makes consistent
// hashing valuable: when a node is removed, ONLY its keys remap.
// All other keys must stay on the same node.
func TestGetNode_MinimalRemapping(t *testing.T) {
	r := New(150)
	addrs := []string{"node1:7001", "node2:7002", "node3:7003"}
	for _, a := range addrs {
		r.AddNode(a)
	}

	const nKeys = 3000
	before := make(map[string]string, nKeys)
	for i := 0; i < nKeys; i++ {
		k := fmt.Sprintf("key:%d", i)
		before[k], _ = r.GetNode(k)
	}

	r.RemoveNode("node3:7003")

	var movedCorrectly, movedWrongly int
	for k, prevNode := range before {
		after, _ := r.GetNode(k)
		if prevNode == "node3:7003" {
			// These keys MUST move (their node is gone), and they must NOT
			// go back to node3.
			if after == "node3:7003" {
				t.Errorf("key %q still on removed node3", k)
			}
			movedCorrectly++
		} else {
			// Keys on node1 and node2 must NOT move.
			if after != prevNode {
				movedWrongly++
			}
		}
	}

	if movedWrongly > 0 {
		t.Errorf("%d keys moved unnecessarily (want 0)", movedWrongly)
	}
	t.Logf("%d keys remapped (were on node3), %d keys stayed put", movedCorrectly, nKeys-movedCorrectly)
}

// ── Replication / GetNodes ────────────────────────────────────────────────────

func TestGetNodes_ReturnsDistinctNodes(t *testing.T) {
	r := New(150)
	for _, a := range []string{"node1:7001", "node2:7002", "node3:7003"} {
		r.AddNode(a)
	}

	nodes, err := r.GetNodes("mykey", 3)
	if err != nil {
		t.Fatalf("GetNodes: %v", err)
	}
	if len(nodes) != 3 {
		t.Errorf("len = %d, want 3", len(nodes))
	}

	seen := make(map[string]bool)
	for _, n := range nodes {
		if seen[n] {
			t.Errorf("duplicate node %q in replica set", n)
		}
		seen[n] = true
	}
}

func TestGetNodes_CapsAtAvailableNodes(t *testing.T) {
	r := New(150)
	r.AddNode("node1:7001")
	r.AddNode("node2:7002")

	// Ask for 3 replicas but only 2 nodes exist.
	nodes, err := r.GetNodes("anykey", 3)
	if err != nil {
		t.Fatalf("GetNodes: %v", err)
	}
	if len(nodes) != 2 {
		t.Errorf("len = %d, want 2 (only 2 nodes available)", len(nodes))
	}
}

func TestGetNodes_PrimaryMatchesGetNode(t *testing.T) {
	r := New(150)
	for _, a := range []string{"a:1", "b:2", "c:3", "d:4", "e:5"} {
		r.AddNode(a)
	}

	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("k%d", i)
		primary, _ := r.GetNode(key)
		replicas, _ := r.GetNodes(key, 3)
		if replicas[0] != primary {
			t.Errorf("key %q: GetNodes[0]=%q, GetNode=%q (must match)", key, replicas[0], primary)
		}
	}
}

func TestGetNodes_EmptyRingReturnsError(t *testing.T) {
	r := New(10)
	_, err := r.GetNodes("key", 3)
	if err != ErrNoNodes {
		t.Errorf("empty ring: got %v, want ErrNoNodes", err)
	}
}

// ── Concurrency ───────────────────────────────────────────────────────────────

// TestRing_ConcurrentReadsDuringWrite verifies no data races under concurrent
// load. Run with: go test -race ./internal/ring/...
func TestRing_ConcurrentReadsDuringWrite(t *testing.T) {
	r := New(50)
	r.AddNode("stable1:7001")
	r.AddNode("stable2:7002")

	done := make(chan struct{})

	// Goroutine 1: constant reads
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				r.GetNode("hotkey")
			}
		}
	}()

	// Goroutine 2: topology changes
	go func() {
		for i := 0; i < 50; i++ {
			addr := fmt.Sprintf("dynamic%d:800%d", i, i)
			r.AddNode(addr)
			r.RemoveNode(addr)
		}
		close(done)
	}()

	<-done
}

// ── Benchmarks ────────────────────────────────────────────────────────────────

// BenchmarkGetNode measures the hot-path lookup cost.
// On an M1 Mac with 10 nodes × 150 vnodes = 1,500 ring positions:
// Expected: ~150-300 ns/op (binary search over 1,500 uint32s).
func BenchmarkGetNode(b *testing.B) {
	r := New(150)
	for i := 0; i < 10; i++ {
		r.AddNode(fmt.Sprintf("node%d:700%d", i, i))
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			r.GetNode(fmt.Sprintf("user:%d", i%10000))
			i++
		}
	})
}

func BenchmarkGetNodes_RF3(b *testing.B) {
	r := New(150)
	for i := 0; i < 10; i++ {
		r.AddNode(fmt.Sprintf("node%d:700%d", i, i))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.GetNodes(fmt.Sprintf("key:%d", i), 3)
	}
}
