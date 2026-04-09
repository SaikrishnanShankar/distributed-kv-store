package store

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// helpers ─────────────────────────────────────────────────────────────────────

func memStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(Options{TTLSweepInterval: time.Hour}) // long sweep — don't interfere with tests
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func walStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")
	s, err := Open(Options{WALPath: path, TTLSweepInterval: time.Hour})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s, path
}

// ── Basic operations ──────────────────────────────────────────────────────────

func TestPut_Get(t *testing.T) {
	s := memStore(t)

	if err := s.Put("hello", []byte("world"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}

	val, ok := s.Get("hello")
	if !ok {
		t.Fatal("Get: key not found")
	}
	if string(val) != "world" {
		t.Errorf("Get = %q, want %q", val, "world")
	}
}

func TestGet_NotFound(t *testing.T) {
	s := memStore(t)
	_, ok := s.Get("nonexistent")
	if ok {
		t.Error("Get: expected false for missing key")
	}
}

func TestPut_Overwrites(t *testing.T) {
	s := memStore(t)
	s.Put("k", []byte("v1"), 0)
	s.Put("k", []byte("v2"), 0)

	val, ok := s.Get("k")
	if !ok || string(val) != "v2" {
		t.Errorf("Get = %q ok=%v, want v2 true", val, ok)
	}
}

func TestDelete_RemovesKey(t *testing.T) {
	s := memStore(t)
	s.Put("k", []byte("v"), 0)

	if err := s.Delete("k"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, ok := s.Get("k"); ok {
		t.Error("key still present after Delete")
	}
}

func TestDelete_NonExistentIsNoOp(t *testing.T) {
	s := memStore(t)
	if err := s.Delete("ghost"); err != nil {
		t.Errorf("Delete non-existent: %v (want nil)", err)
	}
}

// TestGet_ReturnsCopy verifies that mutating the returned value doesn't corrupt
// the store. This is important — callers must not be able to modify internal state.
func TestGet_ReturnsCopy(t *testing.T) {
	s := memStore(t)
	s.Put("k", []byte("original"), 0)

	val, _ := s.Get("k")
	val[0] = 'X' // mutate the returned slice

	val2, _ := s.Get("k")
	if string(val2) != "original" {
		t.Errorf("store was mutated through returned value: got %q", val2)
	}
}

// ── TTL ───────────────────────────────────────────────────────────────────────

func TestTTL_ExpiredKeyInvisibleOnGet(t *testing.T) {
	s := memStore(t)

	// Put key with 1-second TTL.
	s.Put("temp", []byte("value"), 1)

	// Key should be visible immediately.
	if _, ok := s.Get("temp"); !ok {
		t.Fatal("key should be visible before expiry")
	}

	// Wait for TTL to elapse.
	time.Sleep(1100 * time.Millisecond)

	// Lazy expiry: Get() must return false even before the sweep goroutine runs.
	if _, ok := s.Get("temp"); ok {
		t.Error("expired key should not be returned by Get")
	}
}

func TestTTL_KeyStillVisibleBeforeExpiry(t *testing.T) {
	s := memStore(t)
	s.Put("k", []byte("v"), 60) // 60-second TTL — won't expire during test

	if _, ok := s.Get("k"); !ok {
		t.Error("key with future TTL should be visible")
	}
}

func TestTTL_SweepRemovesExpiredKeys(t *testing.T) {
	s, err := Open(Options{TTLSweepInterval: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	s.Put("gone", []byte("bye"), 1) // expires in 1s
	s.Put("stay", []byte("hi"), 0)  // no expiry

	time.Sleep(1500 * time.Millisecond) // wait for expiry + at least one sweep

	if s.Len() != 1 {
		t.Errorf("Len = %d after sweep, want 1 (only 'stay' key)", s.Len())
	}
	if _, ok := s.Get("stay"); !ok {
		t.Error("'stay' key should still be present")
	}
}

// ── List ──────────────────────────────────────────────────────────────────────

func TestList_ByPrefix(t *testing.T) {
	s := memStore(t)
	s.Put("user:1", []byte("alice"), 0)
	s.Put("user:2", []byte("bob"), 0)
	s.Put("session:abc", []byte("tok"), 0)

	keys := s.List("user:", 0)
	if len(keys) != 2 {
		t.Errorf("List(user:) = %v, want 2 keys", keys)
	}
}

func TestList_EmptyPrefix_ReturnsAll(t *testing.T) {
	s := memStore(t)
	for i := 0; i < 5; i++ {
		s.Put(fmt.Sprintf("k%d", i), []byte("v"), 0)
	}
	if got := len(s.List("", 0)); got != 5 {
		t.Errorf("List(\"\") = %d, want 5", got)
	}
}

func TestList_WithLimit(t *testing.T) {
	s := memStore(t)
	for i := 0; i < 10; i++ {
		s.Put(fmt.Sprintf("key:%d", i), []byte("v"), 0)
	}
	keys := s.List("key:", 3)
	if len(keys) != 3 {
		t.Errorf("List(limit=3) = %d keys, want 3", len(keys))
	}
}

func TestList_ExcludesExpiredKeys(t *testing.T) {
	s := memStore(t)
	s.Put("live", []byte("v"), 60)
	s.Put("dead", []byte("v"), 1)

	time.Sleep(1100 * time.Millisecond)

	keys := s.List("", 0)
	for _, k := range keys {
		if k == "dead" {
			t.Error("List returned expired key 'dead'")
		}
	}
}

// ── Version ───────────────────────────────────────────────────────────────────

func TestVersion_MonotonicallyIncreasing(t *testing.T) {
	s := memStore(t)

	s.Put("a", []byte("1"), 0)
	s.Put("b", []byte("2"), 0)
	s.Put("c", []byte("3"), 0)

	s.mu.RLock()
	versions := []int64{
		s.data["a"].Version,
		s.data["b"].Version,
		s.data["c"].Version,
	}
	s.mu.RUnlock()

	for i := 1; i < len(versions); i++ {
		if versions[i] <= versions[i-1] {
			t.Errorf("version[%d]=%d is not > version[%d]=%d", i, versions[i], i-1, versions[i-1])
		}
	}
}

// ── Snapshot ──────────────────────────────────────────────────────────────────

func TestSnapshot_ContainsAllLiveKeys(t *testing.T) {
	s := memStore(t)
	s.Put("a", []byte("1"), 0)
	s.Put("b", []byte("2"), 0)
	s.Put("c", []byte("3"), 1) // will expire

	time.Sleep(1100 * time.Millisecond)

	snap := s.Snapshot()
	if len(snap) != 2 {
		t.Errorf("Snapshot len = %d, want 2 (excluding expired)", len(snap))
	}
}

// ── WAL durability ────────────────────────────────────────────────────────────

// TestWAL_Replay is the most important WAL test: write keys, close store,
// reopen from same WAL, verify all keys are restored.
func TestWAL_Replay_RestoresKeys(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "store.wal")

	// Write phase.
	s1, err := Open(Options{WALPath: walPath})
	if err != nil {
		t.Fatalf("Open s1: %v", err)
	}
	s1.Put("name", []byte("alice"), 0)
	s1.Put("city", []byte("atlanta"), 0)
	s1.Close()

	// Restore phase: reopen with the same WAL.
	s2, err := Open(Options{WALPath: walPath})
	if err != nil {
		t.Fatalf("Open s2: %v", err)
	}
	defer s2.Close()

	for _, tc := range []struct{ key, want string }{
		{"name", "alice"},
		{"city", "atlanta"},
	} {
		val, ok := s2.Get(tc.key)
		if !ok {
			t.Errorf("WAL replay: key %q missing", tc.key)
			continue
		}
		if string(val) != tc.want {
			t.Errorf("WAL replay: key %q = %q, want %q", tc.key, val, tc.want)
		}
	}
}

func TestWAL_Replay_HonoursTombstones(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "store.wal")

	s1, _ := Open(Options{WALPath: walPath})
	s1.Put("k", []byte("v"), 0)
	s1.Delete("k") // tombstone
	s1.Close()

	s2, err := Open(Options{WALPath: walPath})
	if err != nil {
		t.Fatalf("Open s2: %v", err)
	}
	defer s2.Close()

	if _, ok := s2.Get("k"); ok {
		t.Error("deleted key should not survive WAL replay")
	}
}

func TestWAL_Replay_SkipsExpiredTTLKeys(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "store.wal")

	s1, _ := Open(Options{WALPath: walPath})
	s1.Put("short-lived", []byte("v"), 1) // 1-second TTL
	s1.Put("permanent", []byte("v"), 0)
	s1.Close()

	time.Sleep(1100 * time.Millisecond) // wait for TTL to elapse

	s2, err := Open(Options{WALPath: walPath})
	if err != nil {
		t.Fatalf("Open s2: %v", err)
	}
	defer s2.Close()

	if _, ok := s2.Get("short-lived"); ok {
		t.Error("key that expired during downtime should not be replayed")
	}
	if _, ok := s2.Get("permanent"); !ok {
		t.Error("permanent key should survive WAL replay")
	}
}

func TestWAL_TruncatedRecord_DoesNotPanic(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "store.wal")

	s1, _ := Open(Options{WALPath: walPath})
	s1.Put("good", []byte("data"), 0)
	s1.Close()

	// Simulate a crash mid-write: append garbage bytes to the WAL.
	f, _ := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0644)
	f.Write([]byte{0x00, 0x00, 0x10, 0x00, 0xDE, 0xAD, 0xBE}) // truncated record
	f.Close()

	// Should open without panic and still return the good record.
	s2, err := Open(Options{WALPath: walPath})
	if err != nil {
		t.Fatalf("Open after corruption: %v", err)
	}
	defer s2.Close()

	if _, ok := s2.Get("good"); !ok {
		t.Error("valid record before corruption should be replayed")
	}
}

// ── Concurrency (run with -race) ──────────────────────────────────────────────

func TestStore_ConcurrentReadsAndWrites(t *testing.T) {
	s := memStore(t)

	var wg sync.WaitGroup
	const goroutines = 20
	const opsPerGoroutine = 200

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerGoroutine; i++ {
				key := fmt.Sprintf("k%d:%d", id, i%10)
				switch i % 3 {
				case 0:
					s.Put(key, []byte("value"), 0)
				case 1:
					s.Get(key)
				case 2:
					s.Delete(key)
				}
			}
		}(g)
	}
	wg.Wait()
}

// ── Benchmarks ────────────────────────────────────────────────────────────────

func BenchmarkPut(b *testing.B) {
	s, _ := Open(Options{})
	defer s.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Put(fmt.Sprintf("key:%d", i), []byte("value"), 0)
	}
}

func BenchmarkGet_Hit(b *testing.B) {
	s, _ := Open(Options{})
	defer s.Close()

	for i := 0; i < 10000; i++ {
		s.Put(fmt.Sprintf("key:%d", i), []byte("value"), 0)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Get(fmt.Sprintf("key:%d", i%10000))
	}
}

func BenchmarkPutWithWAL(b *testing.B) {
	dir := b.TempDir()
	s, _ := Open(Options{WALPath: filepath.Join(dir, "bench.wal")})
	defer s.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Put(fmt.Sprintf("key:%d", i), []byte("benchmark-value"), 0)
	}
}
