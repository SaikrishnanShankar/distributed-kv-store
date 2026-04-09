// Write-ahead log (WAL) for crash durability.
//
// # File format
//
// The WAL is an append-only binary file. Each record has the format:
//
//	┌──────────────────────────────────────────────────────────┐
//	│ body_len   │ 4 bytes LE uint32 (length of everything below) │
//	├────────────┼─────────────────────────────────────────────┤
//	│ op         │ 1 byte  (1=put, 2=delete)                   │
//	│ version    │ 8 bytes LE int64                            │
//	│ expires_ns │ 8 bytes LE int64 (Unix nano; 0 = no expiry) │
//	│ key_len    │ 2 bytes LE uint16                           │
//	│ key        │ key_len bytes                               │
//	│ value_len  │ 4 bytes LE uint32                           │
//	│ value      │ value_len bytes                             │
//	│ crc32      │ 4 bytes LE uint32 (of all preceding bytes)  │
//	└────────────┴─────────────────────────────────────────────┘
//
// # Crash safety
//
// The 4-byte body_len prefix lets readAll() detect truncated records: if the
// file ends before body_len bytes are available, the record is silently
// discarded (this happens when a crash occurred mid-write). CRC32 detects
// bitflips or partial OS buffer flushes.
//
// # Why not use encoding/gob or JSON?
//
// Binary encoding is ~5x more compact and ~10x faster to parse. The WAL is
// on the write critical path — every Put/Delete pays the WAL cost before the
// caller gets a success response. We want this to be fast.
//
// # Compaction (TODO)
//
// Over time the WAL grows unboundedly. The fix: periodically write a snapshot
// of the current in-memory state to a new file, then atomically replace the
// WAL. This caps recovery time at "replay the last N seconds of writes."
// Not implemented yet — deferred to the observability/ops component.
package store

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"time"
)

const (
	walOpPut    = uint8(1)
	walOpDelete = uint8(2)
)

// WAL is an append-only write-ahead log backed by a single file.
type WAL struct {
	f *os.File
}

// walRecord is a decoded record from the WAL file.
type walRecord struct {
	op    uint8
	entry Entry
}

// openWAL opens (or creates) the WAL file at path.
// O_APPEND ensures every Write() call atomically appends to the end of the
// file — important on Linux where concurrent appends to the same file can
// interleave without O_APPEND.
func openWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{f: f}, nil
}

// append writes a single WAL record and fsyncs the file.
//
// Why fsync? On most OSes, Write() puts data in the kernel page cache, not
// on disk. If the power goes out before the OS flushes the cache, data is
// lost. fsync forces a flush to the storage device.
//
// Performance note: fsync is the dominant cost here (~1-5ms on spinning disk,
// ~100µs on SSD). For higher throughput, group commit (batch multiple writes
// before one fsync) is the standard optimization — see how PostgreSQL does it.
// We use per-write fsync for simplicity and correctness.
func (w *WAL) append(op uint8, e *Entry) error {
	key := []byte(e.Key)

	var expiresNano int64
	if !e.ExpiresAt.IsZero() {
		expiresNano = e.ExpiresAt.UnixNano()
	}

	// Body: op(1) + ver(8) + exp(8) + keylen(2) + key + vallen(4) + val + crc(4)
	bodySize := 1 + 8 + 8 + 2 + len(key) + 4 + len(e.Value) + 4

	// Total buffer: 4-byte length prefix + body
	buf := make([]byte, 4+bodySize)

	// Write the body length prefix.
	binary.LittleEndian.PutUint32(buf[0:], uint32(bodySize))

	body := buf[4:]
	pos := 0

	body[pos] = op
	pos++

	binary.LittleEndian.PutUint64(body[pos:], uint64(e.Version))
	pos += 8

	binary.LittleEndian.PutUint64(body[pos:], uint64(expiresNano))
	pos += 8

	binary.LittleEndian.PutUint16(body[pos:], uint16(len(key)))
	pos += 2

	copy(body[pos:], key)
	pos += len(key)

	binary.LittleEndian.PutUint32(body[pos:], uint32(len(e.Value)))
	pos += 4

	copy(body[pos:], e.Value)
	pos += len(e.Value)

	// CRC32 over all body bytes before the checksum itself.
	checksum := crc32.ChecksumIEEE(body[:pos])
	binary.LittleEndian.PutUint32(body[pos:], checksum)

	if _, err := w.f.Write(buf); err != nil {
		return fmt.Errorf("WAL write: %w", err)
	}
	// fsync: flush kernel buffers to storage device.
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("WAL sync: %w", err)
	}
	return nil
}

// readAll replays the entire WAL file from the beginning and returns all valid
// records. Truncated or corrupt records at the tail are silently skipped —
// this is the normal case after a crash-interrupted write.
func (w *WAL) readAll() ([]walRecord, error) {
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("WAL seek: %w", err)
	}

	var records []walRecord

	for {
		// Read the 4-byte body length.
		var bodyLen uint32
		if err := binary.Read(w.f, binary.LittleEndian, &bodyLen); err != nil {
			if err == io.EOF {
				break // clean end of file
			}
			break // truncated length prefix — crash mid-write
		}

		// Sanity check: reject unreasonably large records.
		// A 64 MB value is probably a bug or corruption, not a real record.
		if bodyLen == 0 || bodyLen > 64*1024*1024 {
			break
		}

		body := make([]byte, bodyLen)
		if _, err := io.ReadFull(w.f, body); err != nil {
			break // truncated body — crash mid-write, stop here
		}

		// Verify CRC32: last 4 bytes of body are the checksum.
		stored := binary.LittleEndian.Uint32(body[len(body)-4:])
		computed := crc32.ChecksumIEEE(body[:len(body)-4])
		if stored != computed {
			break // corrupt record — stop (don't apply partial data)
		}

		// Parse body.
		pos := 0
		op := body[pos]
		pos++

		version := int64(binary.LittleEndian.Uint64(body[pos:]))
		pos += 8

		expiresNano := int64(binary.LittleEndian.Uint64(body[pos:]))
		pos += 8

		keyLen := int(binary.LittleEndian.Uint16(body[pos:]))
		pos += 2

		key := string(body[pos : pos+keyLen])
		pos += keyLen

		valueLen := int(binary.LittleEndian.Uint32(body[pos:]))
		pos += 4

		value := make([]byte, valueLen)
		copy(value, body[pos:pos+valueLen])

		var expiresAt time.Time
		if expiresNano != 0 {
			expiresAt = time.Unix(0, expiresNano)
		}

		records = append(records, walRecord{
			op: op,
			entry: Entry{
				Key:       key,
				Value:     value,
				Version:   version,
				ExpiresAt: expiresAt,
			},
		})
	}

	return records, nil
}

func (w *WAL) close() error {
	return w.f.Close()
}
