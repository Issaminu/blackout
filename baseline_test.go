package blackout

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/Issaminu/blackout/disk"
)

// baselineDB is a minimal crash-safe KV store on *disk.FS that implements ONLY
// the fundamental baseline interfaces (3-method DB, 3-method Tx, 4-method Bucket,
// 5-method Cursor) and Target{Open: ...} with zero optional hooks or Capabilities.
type baselineDB struct {
	mu      sync.RWMutex
	fsys    *disk.FS
	file    disk.File
	path    string
	offset  int64
	buckets map[string]map[string][]byte
	closed  bool
	stopped error
}

var (
	_ DB     = (*baselineDB)(nil)
	_ Tx     = (*baselineTx)(nil)
	_ Bucket = (*baselineBucket)(nil)
	_ Cursor = (*baselineCursor)(nil)
)

const baselineFrameMagic uint32 = 0x424C4B31 // "BLK1"

func openBaselineDB(path string, mode os.FileMode, _ *Options, fsys *disk.FS, _ int) (DB, error) {
	file, err := fsys.OpenFile(path, os.O_RDWR|os.O_CREATE, mode)
	if err != nil {
		return nil, err
	}
	resolved, err := fsys.EvalSymlinks(path)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := fsys.SyncDir(filepath.Dir(resolved)); err != nil {
		_ = file.Close()
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	raw := make([]byte, info.Size())
	if len(raw) > 0 {
		if _, err := file.ReadAt(raw, 0); err != nil && !errors.Is(err, io.EOF) {
			_ = file.Close()
			return nil, err
		}
	}
	buckets, validOffset := replayBaselineLog(raw)
	if validOffset < int64(len(raw)) {
		if err := file.Truncate(validOffset); err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	// After a failed sync, reads can show data that never reached storage, and a later sync does not write it.
	// So write the valid log again before the sync.
	if _, err := file.WriteAt(raw[:validOffset], 0); err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return &baselineDB{
		fsys:    fsys,
		file:    file,
		path:    resolved,
		offset:  validOffset,
		buckets: buckets,
	}, nil
}

func cloneBaselineState(src map[string]map[string][]byte) map[string]map[string][]byte {
	dst := make(map[string]map[string][]byte, len(src))
	for name, entries := range src {
		copied := make(map[string][]byte, len(entries))
		for k, v := range entries {
			copied[k] = bytes.Clone(v)
		}
		dst[name] = copied
	}
	return dst
}

func encodeBaselineSnapshot(buckets map[string]map[string][]byte) []byte {
	var body []byte
	names := make([]string, 0, len(buckets))
	for name := range buckets {
		names = append(names, name)
	}
	slices.Sort(names)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(names)))
	for _, name := range names {
		body = binary.LittleEndian.AppendUint32(body, uint32(len(name)))
		body = append(body, name...)
		entries := buckets[name]
		keys := make([]string, 0, len(entries))
		for k := range entries {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		body = binary.LittleEndian.AppendUint32(body, uint32(len(keys)))
		for _, k := range keys {
			v := entries[k]
			body = binary.LittleEndian.AppendUint32(body, uint32(len(k)))
			body = append(body, k...)
			body = binary.LittleEndian.AppendUint32(body, uint32(len(v)))
			body = append(body, v...)
		}
	}
	frame := make([]byte, 0, 8+len(body)+4)
	frame = binary.LittleEndian.AppendUint32(frame, baselineFrameMagic)
	frame = binary.LittleEndian.AppendUint32(frame, uint32(len(body)))
	frame = append(frame, body...)
	sum := crc32.Checksum(frame, crc32cTable)
	frame = binary.LittleEndian.AppendUint32(frame, sum)
	return frame
}

func replayBaselineLog(raw []byte) (map[string]map[string][]byte, int64) {
	buckets := make(map[string]map[string][]byte)
	var pos int64
	for pos+12 <= int64(len(raw)) {
		if binary.LittleEndian.Uint32(raw[pos:pos+4]) != baselineFrameMagic {
			break
		}
		length := int64(binary.LittleEndian.Uint32(raw[pos+4 : pos+8]))
		end := pos + 8 + length + 4
		if length < 0 || end > int64(len(raw)) {
			break
		}
		wantSum := binary.LittleEndian.Uint32(raw[end-4 : end])
		if crc32.Checksum(raw[pos:end-4], crc32cTable) != wantSum {
			break
		}
		decoded, ok := decodeBaselineSnapshot(raw[pos+8 : end-4])
		if !ok {
			break
		}
		buckets = decoded
		pos = end
	}
	return buckets, pos
}

func decodeBaselineSnapshot(body []byte) (map[string]map[string][]byte, bool) {
	readU32 := func() (uint32, bool) {
		if len(body) < 4 {
			return 0, false
		}
		v := binary.LittleEndian.Uint32(body[:4])
		body = body[4:]
		return v, true
	}
	readBytes := func() ([]byte, bool) {
		n, ok := readU32()
		if !ok || uint64(n) > uint64(len(body)) {
			return nil, false
		}
		b := make([]byte, n)
		copy(b, body[:n])
		body = body[n:]
		return b, true
	}
	bucketCount, ok := readU32()
	if !ok {
		return nil, false
	}
	buckets := make(map[string]map[string][]byte, bucketCount)
	for range bucketCount {
		name, ok := readBytes()
		if !ok {
			return nil, false
		}
		entryCount, ok := readU32()
		if !ok {
			return nil, false
		}
		entries := make(map[string][]byte, entryCount)
		for range entryCount {
			k, ok := readBytes()
			if !ok {
				return nil, false
			}
			v, ok := readBytes()
			if !ok {
				return nil, false
			}
			entries[string(k)] = v
		}
		buckets[string(name)] = entries
	}
	return buckets, len(body) == 0
}

func (db *baselineDB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrDatabaseNotOpen
	}
	if db.stopped == nil {
		if err := db.file.Sync(); err != nil {
			return err
		}
	}
	if err := db.file.Close(); err != nil {
		return err
	}
	db.closed = true
	return nil
}

func (db *baselineDB) View(fn func(Tx) error) error {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return ErrDatabaseNotOpen
	}
	if db.stopped != nil {
		err := db.stopped
		db.mu.RUnlock()
		return err
	}
	snap := cloneBaselineState(db.buckets)
	db.mu.RUnlock()
	return fn(&baselineTx{buckets: snap, writable: false})
}

func (db *baselineDB) Update(fn func(Tx) error) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrDatabaseNotOpen
	}
	if db.stopped != nil {
		return db.stopped
	}
	draft := cloneBaselineState(db.buckets)
	tx := &baselineTx{buckets: draft, writable: true}
	if err := fn(tx); err != nil {
		return err
	}
	if !tx.dirty {
		return nil
	}
	frame := encodeBaselineSnapshot(draft)
	if _, err := db.file.WriteAt(frame, db.offset); err != nil {
		db.stopped = errors.Join(ErrWALWriteFailed, err)
		return db.stopped
	}
	if err := db.file.Sync(); err != nil {
		db.stopped = errors.Join(ErrWALWriteFailed, err)
		return db.stopped
	}
	db.offset += int64(len(frame))
	db.buckets = draft
	return nil
}

type baselineTx struct {
	buckets  map[string]map[string][]byte
	writable bool
	dirty    bool
}

func (tx *baselineTx) Bucket(name []byte) (Bucket, error) {
	if len(name) == 0 {
		return nil, ErrBucketNameRequired
	}
	entries, ok := tx.buckets[string(name)]
	if !ok {
		return nil, ErrBucketNotFound
	}
	return &baselineBucket{tx: tx, entries: entries}, nil
}

func (tx *baselineTx) CreateBucket(name []byte) (Bucket, error) {
	if !tx.writable {
		return nil, ErrTxNotWritable
	}
	if len(name) == 0 {
		return nil, ErrBucketNameRequired
	}
	key := string(name)
	if _, exists := tx.buckets[key]; exists {
		return nil, ErrBucketExists
	}
	entries := make(map[string][]byte)
	tx.buckets[key] = entries
	tx.dirty = true
	return &baselineBucket{tx: tx, entries: entries}, nil
}

func (tx *baselineTx) DeleteBucket(name []byte) error {
	if !tx.writable {
		return ErrTxNotWritable
	}
	if len(name) == 0 {
		return ErrBucketNameRequired
	}
	key := string(name)
	if _, exists := tx.buckets[key]; !exists {
		return ErrBucketNotFound
	}
	delete(tx.buckets, key)
	tx.dirty = true
	return nil
}

type baselineBucket struct {
	tx      *baselineTx
	entries map[string][]byte
}

func (b *baselineBucket) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, ErrKeyRequired
	}
	v, ok := b.entries[string(key)]
	if !ok {
		return nil, ErrKeyNotFound
	}
	return v, nil
}

func (b *baselineBucket) Put(key, value []byte) error {
	if !b.tx.writable {
		return ErrTxNotWritable
	}
	if len(key) == 0 {
		return ErrKeyRequired
	}
	if len(key) > DefaultMaxKeySize {
		return ErrKeyTooLarge
	}
	copied := make([]byte, len(value))
	copy(copied, value)
	b.entries[string(key)] = copied
	b.tx.dirty = true
	return nil
}

func (b *baselineBucket) Delete(key []byte) error {
	if !b.tx.writable {
		return ErrTxNotWritable
	}
	if len(key) == 0 {
		return ErrKeyRequired
	}
	if len(key) > DefaultMaxKeySize {
		return ErrKeyTooLarge
	}
	delete(b.entries, string(key))
	b.tx.dirty = true
	return nil
}

func (b *baselineBucket) Cursor() (Cursor, error) {
	keys := make([]string, 0, len(b.entries))
	for k := range b.entries {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return &baselineCursor{entries: b.entries, keys: keys, index: -1}, nil
}

type baselineCursor struct {
	entries map[string][]byte
	keys    []string
	index   int
}

func (c *baselineCursor) current() ([]byte, []byte, error) {
	if c.index < 0 || c.index >= len(c.keys) {
		return nil, nil, nil
	}
	k := c.keys[c.index]
	return []byte(k), c.entries[k], nil
}

func (c *baselineCursor) First() ([]byte, []byte, error) {
	if len(c.keys) == 0 {
		c.index = -1
		return nil, nil, nil
	}
	c.index = 0
	return c.current()
}

func (c *baselineCursor) Last() ([]byte, []byte, error) {
	if len(c.keys) == 0 {
		c.index = -1
		return nil, nil, nil
	}
	c.index = len(c.keys) - 1
	return c.current()
}

func (c *baselineCursor) Seek(key []byte) ([]byte, []byte, error) {
	c.index, _ = slices.BinarySearch(c.keys, string(key))
	if c.index >= len(c.keys) {
		c.index = len(c.keys)
		return nil, nil, nil
	}
	return c.current()
}

func (c *baselineCursor) Next() ([]byte, []byte, error) {
	if c.index < 0 || c.index+1 >= len(c.keys) {
		c.index = len(c.keys)
		return nil, nil, nil
	}
	c.index++
	return c.current()
}

func (c *baselineCursor) Prev() ([]byte, []byte, error) {
	if c.index <= 0 || c.index >= len(c.keys) {
		c.index = -1
		return nil, nil, nil
	}
	c.index--
	return c.current()
}

// simpleMinimalDB implements ONLY SimpleDB: Close, Get, Put (4 functions total with openSimpleMinimalDB).
type simpleMinimalDB struct {
	inner *baselineDB
}

var _ SimpleDB = (*simpleMinimalDB)(nil)

func openSimpleMinimalDB(path string, mode os.FileMode, opts *Options, fsys *disk.FS, pageSize int) (SimpleDB, error) {
	raw, err := openBaselineDB(path, mode, opts, fsys, pageSize)
	if err != nil {
		return nil, err
	}
	db := raw.(*baselineDB)
	if _, ok := db.buckets[defaultBucketName]; !ok {
		db.buckets[defaultBucketName] = make(map[string][]byte)
	}
	return &simpleMinimalDB{inner: db}, nil
}

func (db *simpleMinimalDB) Close() error { return db.inner.Close() }

func (db *simpleMinimalDB) Get(key []byte) ([]byte, error) {
	var out []byte
	err := db.inner.View(func(tx Tx) error {
		b, err := tx.Bucket([]byte(defaultBucketName))
		if err != nil {
			return err
		}
		v, err := b.Get(key)
		if err != nil {
			return err
		}
		out = bytes.Clone(v)
		return nil
	})
	return out, err
}

func (db *simpleMinimalDB) Put(key, value []byte) error {
	return db.inner.Update(func(tx Tx) error {
		b, err := tx.Bucket([]byte(defaultBucketName))
		if err != nil {
			return err
		}
		return b.Put(key, value)
	})
}

// simpleWithDeleteCursorDB embeds simpleMinimalDB and adds optional Delete and Cursor.
type simpleWithDeleteCursorDB struct {
	*simpleMinimalDB
}

var (
	_ SimpleDB     = (*simpleWithDeleteCursorDB)(nil)
	_ Deleter      = (*simpleWithDeleteCursorDB)(nil)
	_ CursorBucket = (*simpleWithDeleteCursorDB)(nil)
)

func openSimpleWithDeleteCursorDB(path string, mode os.FileMode, opts *Options, fsys *disk.FS, pageSize int) (SimpleDB, error) {
	raw, err := openSimpleMinimalDB(path, mode, opts, fsys, pageSize)
	if err != nil {
		return nil, err
	}
	return &simpleWithDeleteCursorDB{simpleMinimalDB: raw.(*simpleMinimalDB)}, nil
}

func (db *simpleWithDeleteCursorDB) Delete(key []byte) error {
	return db.inner.Update(func(tx Tx) error {
		b, err := tx.Bucket([]byte(defaultBucketName))
		if err != nil {
			return err
		}
		return b.(Deleter).Delete(key)
	})
}

func (db *simpleWithDeleteCursorDB) Cursor() (Cursor, error) {
	var cur Cursor
	err := db.inner.View(func(tx Tx) error {
		b, err := tx.Bucket([]byte(defaultBucketName))
		if err != nil {
			return err
		}
		var err2 error
		cur, err2 = b.(CursorBucket).Cursor()
		return err2
	})
	return cur, err
}

// TestSimpleMinimalTargetAutoDetectsAndRuns proves that a flat 4-function KV store
// (Open, Close, Get, Put) with zero optional interfaces and zero configuration flags
// auto-detects its baseline capabilities and passes deterministic simulation + Stress.
func TestSimpleMinimalTargetAutoDetectsAndRuns(t *testing.T) {
	minimal := SimpleTarget(openSimpleMinimalDB)
	caps := DetectCapabilities(minimal)
	if caps != (Capabilities{}) {
		t.Fatalf("4-function SimpleDB detected unexpected capabilities: %+v", caps)
	}
	for seed := uint64(1); seed <= 1000; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			result := Run(minimal, seed, Settings{
				Steps: 35,
				Change: func(cfg *Config) {
					cfg.ValueWeights = []uint64{80, 20, 0, 0}
				},
			})
			if result.Err != nil {
				t.Fatal(result.Err)
			}
			if result.Capabilities != (Capabilities{}) {
				t.Fatalf("result capabilities: %+v, want zero", result.Capabilities)
			}
			if result.Stats.Commits == 0 || result.Stats.Recoveries == 0 {
				t.Fatalf("seed %d did not exercise commits/recoveries: %+v", seed, result.Stats)
			}
		})
	}
	if err := Stress(minimal, 1, StressSettings{Clients: 3, Operations: 25}); err != nil {
		t.Fatal(err)
	}
}

// TestSimpleTargetAutoDetectsDeleteAndCursor proves that adding Delete and Cursor
// to a SimpleDB is detected automatically with zero config changes.
func TestSimpleTargetAutoDetectsDeleteAndCursor(t *testing.T) {
	target := SimpleTarget(openSimpleWithDeleteCursorDB)
	caps := DetectCapabilities(target)
	want := Capabilities{Delete: true, Cursor: true}
	if caps != want {
		t.Fatalf("detected capabilities: got %+v, want %+v", caps, want)
	}
	result := Run(target, 1, Settings{
		Steps: 40,
		Change: func(cfg *Config) {
			cfg.ValueWeights = []uint64{80, 20, 0, 0}
		},
	})
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if result.Stats.Mutations[mutationDelete] == 0 {
		t.Fatal("auto-detected Delete capability was not exercised")
	}
}

// TestBaselineTargetRunsDeterministicSimulation proves that an engine implementing
// transactional DB/Tx/Bucket/Cursor with zero configuration flags auto-detects its
// capabilities and runs full deterministic crash, power-failure, I/O-fault, and liveness simulation.
func TestBaselineTargetRunsDeterministicSimulation(t *testing.T) {
	minimal := Target{Open: openBaselineDB}
	caps := DetectCapabilities(minimal)
	want := Capabilities{Buckets: true, Transactions: true, Delete: true, Cursor: true}
	if caps != want {
		t.Fatalf("detected capabilities: got %+v, want %+v", caps, want)
	}
	for seed := uint64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			result := Run(minimal, seed, Settings{
				Steps: 40,
				Change: func(cfg *Config) {
					// Keep values small so the append-only test store runs fast.
					cfg.ValueWeights = []uint64{80, 20, 0, 0}
					cfg.MaxMutations = min(cfg.MaxMutations, 8)
				},
			})
			if result.Err != nil {
				t.Fatal(result.Err)
			}
			if result.Stats.Commits == 0 || result.Stats.Recoveries == 0 {
				t.Fatalf("seed %d did not exercise commits/recoveries: %+v", seed, result.Stats)
			}
		})
	}
}

// TestBaselineTargetRunsStress proves that concurrent Stress testing works with
// only the fundamental baseline interfaces and zero optional hooks.
func TestBaselineTargetRunsStress(t *testing.T) {
	minimal := Target{Open: openBaselineDB}
	if err := Stress(minimal, 1, StressSettings{Clients: 3, Operations: 25}); err != nil {
		t.Fatal(err)
	}
}
