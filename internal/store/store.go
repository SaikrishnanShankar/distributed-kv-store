// Package store implements the in-memory key-value storage engine.
//
// # Architecture
//
// The store has two layers:
//
//  1. In-memory map (hot path): all reads and writes go here. O(1) Get/Put.
//  2. Write-ahead log (WAL, cold path): every mutation is appended to a file
//     on disk BEFORE the in-memory map is updated. On startup, the WAL is
//     replayed to restore state. This gives crash durability.
//
// # TTL Strategy
//
// We use the same two-phase approach as Redis:
//
//   - Lazy expiry: Get() checks whether the key has expired before returning
//     it. Expired keys are treated as missing even if they're still in the map.
//   - Eager expiry: A background goroutine runs every TTLSweepInterval and
//     deletes expired keys from the map to reclaim memory.
//
// Lazy alone leaks memory. Eager alone has a window where a read between
// expiry time and the next sweep returns a stale value. Together: correct and
// memory-bounded.
//
// # Versioning
//
// Every Put/Delete increments a global monotonic version counter. The version
// is stored with each entry and written to the WAL. The replication layer uses
// versions to implement last-write-wins conflict resolution: if two replicas
// have conflicting values for the same key, the higher version wins.
package store

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const defaultTTLSweepInterval = 5 * time.Second

// Entry is a single key-value record with metadata.
// Exported so the WAL, replication, and gossip layers can use it directly.
type Entry struct {
	Key       string
	Value     []byte
	Version   int64     // monotonically increasing per store instance
	ExpiresAt time.Time // zero value = no expiry
}

func (e *Entry) isExpired() bool {
	return !e.ExpiresAt.IsZero() && time.Now().After(e.ExpiresAt)
}

// Options configures a Store at open time.
type Options struct {
	// WALPath is the file path for the write-ahead log.
	// Empty string = memory-only mode (no durability, useful for tests).
	WALPath string

	// TTLSweepInterval controls how often expired keys are swept from memory.
	// Default: 5 seconds.
	TTLSweepInterval time.Duration
}

// Store is a thread-safe, TTL-aware in-memory KV store with optional WAL
// durability.
//
// Zero value is NOT valid — use Open().
type Store struct {
	mu      sync.RWMutex
	data    map[string]*Entry
	version atomic.Int64 // global monotonic version counter; accessed atomically

	wal    *WAL         // nil in memory-only mode
	stopCh chan struct{} // close to stop the TTL sweep goroutine
	doneCh chan struct{} // closed by the TTL sweep goroutine on exit
}

// Open creates or reopens a Store.
//
// If opts.WALPath is non-empty, the WAL file is created (or opened), and its
// contents are replayed into memory before Open returns. Callers can safely
// write to the store after Open returns — all previous state is restored.
func Open(opts Options) (*Store, error) {
	if opts.TTLSweepInterval <= 0 {
		opts.TTLSweepInterval = defaultTTLSweepInterval
	}

	s := &Store{
		data:   make(map[string]*Entry),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	if opts.WALPath != "" {
		wal, err := openWAL(opts.WALPath)
		if err != nil {
			return nil, fmt.Errorf("open WAL at %q: %w", opts.WALPath, err)
		}
		s.wal = wal

		// Replay WAL before returning so callers see a fully restored store.
		if err := s.replayWAL(); err != nil {
			wal.close()
			return nil, fmt.Errorf("replay WAL: %w", err)
		}
	}

	go s.sweepLoop(opts.TTLSweepInterval)

	return s, nil
}

// Get returns the value for key and true, or nil and false if the key does not
// exist or has expired.
//
// Returns a copy of the value — callers may freely mutate it without affecting
// the stored data.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	e, ok := s.data[key]
	s.mu.RUnlock()

	if !ok || e.isExpired() {
		return nil, false
	}
	// Copy so the caller can't corrupt internal state.
	val := make([]byte, len(e.Value))
	copy(val, e.Value)
	return val, true
}

// Put stores key → value with an optional TTL (0 = no expiry).
//
// Write-ahead guarantee: the record is flushed to disk (fsync) BEFORE the
// in-memory map is updated. If the process crashes between the WAL write and
// the map update, the next startup replays the WAL and the key is not lost.
func (s *Store) Put(key string, value []byte, ttlSeconds int64) error {
	ver := s.version.Add(1)

	var expiresAt time.Time
	if ttlSeconds > 0 {
		expiresAt = time.Now().Add(time.Duration(ttlSeconds) * time.Second)
	}

	e := &Entry{
		Key:       key,
		Value:     value,
		Version:   ver,
		ExpiresAt: expiresAt,
	}

	if s.wal != nil {
		if err := s.wal.append(walOpPut, e); err != nil {
			return fmt.Errorf("WAL append: %w", err)
		}
	}

	s.mu.Lock()
	s.data[key] = e
	s.mu.Unlock()
	return nil
}

// Delete removes a key. Deleting a non-existent key is a no-op (no error).
//
// Deletes are also WAL-logged as tombstones so that a WAL replay does not
// resurrect a deleted key.
func (s *Store) Delete(key string) error {
	ver := s.version.Add(1)

	if s.wal != nil {
		tombstone := &Entry{Key: key, Version: ver}
		if err := s.wal.append(walOpDelete, tombstone); err != nil {
			return fmt.Errorf("WAL append: %w", err)
		}
	}

	s.mu.Lock()
	delete(s.data, key)
	s.mu.Unlock()
	return nil
}

// List returns up to limit non-expired keys whose names start with prefix.
// prefix="" matches all keys. limit=0 returns all matches (use carefully).
// Order is not guaranteed (Go map iteration is random).
func (s *Store) List(prefix string, limit int) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now()
	var keys []string
	for k, e := range s.data {
		if limit > 0 && len(keys) >= limit {
			break
		}
		if !e.ExpiresAt.IsZero() && now.After(e.ExpiresAt) {
			continue // lazy skip
		}
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return keys
}

// Snapshot returns a point-in-time copy of all non-expired entries.
//
// Used by:
//   - WAL compaction: write snapshot to a new file, then truncate old WAL.
//   - Replication bootstrap: when a new node joins, the primary streams its
//     full snapshot to the new follower via the Transfer RPC.
func (s *Store) Snapshot() []Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now()
	entries := make([]Entry, 0, len(s.data))
	for _, e := range s.data {
		if !e.ExpiresAt.IsZero() && now.After(e.ExpiresAt) {
			continue
		}
		// Deep copy value so caller gets an independent snapshot.
		cp := *e
		cp.Value = make([]byte, len(e.Value))
		copy(cp.Value, e.Value)
		entries = append(entries, cp)
	}
	return entries
}

// Len returns the number of keys currently in the store (including those with
// TTLs that haven't been swept yet). Not suitable as a precise count — use
// for metrics/monitoring only.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Close shuts down the TTL sweep goroutine and closes the WAL.
// The store must not be used after Close returns.
func (s *Store) Close() error {
	close(s.stopCh)
	<-s.doneCh // wait for sweep goroutine to exit cleanly
	if s.wal != nil {
		return s.wal.close()
	}
	return nil
}

// sweepLoop runs on a timer and deletes keys whose TTL has elapsed.
// This is the eager-expiry half of the TTL strategy.
func (s *Store) sweepLoop(interval time.Duration) {
	defer close(s.doneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.sweepOnce()
		}
	}
}

func (s *Store) sweepOnce() {
	now := time.Now()
	s.mu.Lock()
	for k, e := range s.data {
		if !e.ExpiresAt.IsZero() && now.After(e.ExpiresAt) {
			delete(s.data, k)
		}
	}
	s.mu.Unlock()
}

// replayWAL reads all records from the WAL and applies them to s.data.
// Called once during Open() before the store is made available.
//
// Design decision: replay is always a full scan from the beginning of the
// file. For large stores this could be slow, but it is correct. The fix for
// large WALs is periodic compaction (write a snapshot, truncate WAL) —
// implemented as a future TODO.
func (s *Store) replayWAL() error {
	records, err := s.wal.readAll()
	if err != nil {
		return err
	}

	now := time.Now()
	replayed := 0
	for _, rec := range records {
		switch rec.op {
		case walOpPut:
			// Skip keys that expired while the process was down.
			if !rec.entry.ExpiresAt.IsZero() && now.After(rec.entry.ExpiresAt) {
				continue
			}
			s.data[rec.entry.Key] = &rec.entry
			if rec.entry.Version > s.version.Load() {
				s.version.Store(rec.entry.Version)
			}
			replayed++
		case walOpDelete:
			delete(s.data, rec.entry.Key)
		}
	}
	_ = replayed // useful for debugging; could log this
	return nil
}
