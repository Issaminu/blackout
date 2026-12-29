package blackout

import (
	"errors"
	"os"
	"time"

	"github.com/Issaminu/blackout/disk"
)

// DefaultMaxKeySize is the default maximum key length in bytes when [Target.MaxKeySize] is zero.
const DefaultMaxKeySize = 32768

// defaultBucketName is the implicit bucket name used for flat (non-bucketed) engines such as [SimpleDB].
const defaultBucketName = "default"

// Sync controls storage synchronization for file database writes, checkpoints, and backups.
type Sync uint8

const (
	// SyncDefault selects the engine's default sync mode (full durability).
	SyncDefault Sync = iota
	// SyncFull waits for each non-empty write transaction to reach storage before Update returns.
	SyncFull
	// SyncNormal waits until a checkpoint or Close to synchronize the WAL.
	SyncNormal
	// SyncNone uses the WAL without automatic storage synchronization.
	SyncNone
)

// Options configures [Target.Open] and [SimpleTarget].
// A baseline engine may ignore fields for capabilities it does not support.
type Options struct {
	ReadOnly                 bool
	DataPageChecksums        bool
	LockTimeout              time.Duration
	Synchronous              Sync
	MaxWriteBatchSize        int
	CheckpointThresholdBytes uint64
}

// DBStats holds the storage state and cumulative write counters checked by Blackout
// when the database implements [StatsDB].
type DBStats struct {
	PageSize                 int
	DataSize                 int64
	FileSize                 int64
	WALSize                  int64
	WALPageCount             int
	CheckpointThresholdBytes uint64
	WALBytesWritten          uint64
	WALCommitCount           uint64
	CheckpointCount          uint64
	CheckpointFailureCount   uint64
	PagesReused              uint64
	PagesRetired             uint64
	TailPagesReclaimed       uint64
}

// BucketStats holds the entry and bucket counts checked by Blackout
// when a bucket implements [StatsBucket].
type BucketStats struct {
	KeyN    int
	BucketN int
}

// -----------------------------------------------------------------------------
// REQUIRED BASELINE INTERFACES
//
// Option A — Flat key-value store (smallest possible baseline: 4 functions total):
//   Open + SimpleDB (Close, Get, Put) via [SimpleTarget].
//   Optionally also implement [Deleter], [CursorBucket], [PathDB], [BackupDB], [StatsDB].
//
// Option B — Transactional key-value store:
//   Open + DB (Close, View, Update) + Tx (Bucket, CreateBucket, DeleteBucket) + Bucket (Get, Put).
//   Optionally also implement any capability interfaces below; Blackout detects all of them automatically.
// -----------------------------------------------------------------------------

// SimpleDB is the smallest possible Blackout baseline: point Get, point Put, and Close.
// Pass an opener returning SimpleDB to [SimpleTarget].
//
// Optional capabilities auto-detected on SimpleDB:
//   - [Deleter] (Delete)
//   - [CursorBucket] (Cursor)
//   - [PathDB], [BackupDB], [StatsDB]
type SimpleDB interface {
	Close() error
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
}

// DB is the baseline transactional database interface exercised by Blackout.
//
// Optional capabilities auto-detected on DB:
//   - [PathDB], [ShortcutsDB], [BackupDB], [StatsDB]
type DB interface {
	Close() error
	View(fn func(Tx) error) error
	Update(fn func(Tx) error) error
}

// Tx is the baseline transaction interface exercised by Blackout.
//
// Optional capabilities auto-detected on Tx:
//   - [WritableTx]
type Tx interface {
	Bucket(name []byte) (Bucket, error)
	CreateBucket(name []byte) (Bucket, error)
	DeleteBucket(name []byte) error
}

// Bucket is the baseline bucket interface exercised by Blackout: point Get and point Put.
//
// Optional capabilities auto-detected on Bucket:
//   - [Deleter], [CursorBucket], [NestedBucket], [DeleteBatchBucket], [PutBatchBucket], [GetBatchBucket], [ScannerBucket], [StatsBucket]
type Bucket interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
}

// -----------------------------------------------------------------------------
// OPTIONAL CAPABILITY INTERFACES (ALL AUTO-DETECTED AT RUNTIME)
// -----------------------------------------------------------------------------

// Deleter is an optional capability on [Bucket] or [SimpleDB] supporting single-key deletion.
type Deleter interface {
	Delete(key []byte) error
}

// CursorBucket is an optional capability on [Bucket] or [SimpleDB] supporting ordered cursors.
type CursorBucket interface {
	Cursor() (Cursor, error)
}

// Cursor is the ordered key-value cursor returned by [CursorBucket].
type Cursor interface {
	First() (key, value []byte, err error)
	Last() (key, value []byte, err error)
	Seek(key []byte) (foundKey, value []byte, err error)
	Next() (key, value []byte, err error)
	Prev() (key, value []byte, err error)
}

// PathDB is an optional capability on [DB] or [SimpleDB] that reports the path passed to Open.
type PathDB interface {
	Path() string
}

// ShortcutsDB is an optional capability on [DB] providing single-operation shortcuts
// outside explicit View/Update transactions.
type ShortcutsDB interface {
	Get(bucket, key []byte) ([]byte, error)
	Put(bucket, key, value []byte) error
	Delete(bucket, key []byte) error
	DeleteBucket(bucket []byte) error
}

// BackupDB is an optional capability on [DB] or [SimpleDB] supporting online atomic backups.
type BackupDB interface {
	Backup(path string) error
}

// SyncDB is an optional capability on [DB] that makes every acknowledged commit durable on request.
// A failed Sync can stop the handle with [Errors.WALWriteFailed] or [Errors.DatabaseWriteFailed].
type SyncDB interface {
	Sync() error
}

// StatsDB is an optional capability on [DB] or [SimpleDB] exposing storage and counter statistics.
type StatsDB interface {
	Stats() (DBStats, error)
}

// WritableTx is an optional capability on [Tx] reporting whether the transaction is writable.
type WritableTx interface {
	Writable() bool
}

// NestedBucket is an optional capability on [Bucket] supporting buckets inside buckets.
type NestedBucket interface {
	Bucket(name []byte) (Bucket, error)
	CreateBucket(name []byte) (Bucket, error)
	DeleteBucket(name []byte) error
}

// DeleteBatchBucket is an optional capability on [Bucket] supporting batch deletion.
type DeleteBatchBucket interface {
	DeleteBatch(keys [][]byte) error
}

// KeyValue is one entry of [PutBatchBucket.PutBatch].
type KeyValue struct {
	Key   []byte
	Value []byte
}

// PutBatchBucket is an optional capability on [Bucket] supporting batch writes.
// For repeated keys, the last entry supplies the stored value.
type PutBatchBucket interface {
	PutBatch(entries []KeyValue) error
}

// GetBatchBucket is an optional capability on [Bucket] supporting batch reads.
// The values are in the order of keys, and a missing key has a nil value.
// A key that names a nested bucket fails the whole call.
type GetBatchBucket interface {
	GetBatch(keys [][]byte) ([][]byte, error)
}

// ScannerBucket is an optional capability on [Bucket] supporting callback range, prefix,
// and reverse scans.
type ScannerBucket interface {
	ScanRange(start, end []byte, fn func(key, value []byte) error) error
	ScanPrefix(prefix []byte, fn func(key, value []byte) error) error
	ScanReverse(fn func(key, value []byte) error) error
}

// StatsBucket is an optional capability on [Bucket] exposing entry and sub-bucket counts.
type StatsBucket interface {
	Stats() (BucketStats, error)
}

// Capabilities describes which optional features Blackout exercises on a target.
// When [Target.Capabilities] is nil (the default), Blackout detects every capability
// automatically with [DetectCapabilities].
type Capabilities struct {
	// Buckets enables multi-bucket CreateBucket/DeleteBucket operations.
	// False uses a single implicit bucket ("default").
	Buckets bool
	// Transactions enables multi-mutation atomic Update commits, transaction aborts/rollbacks,
	// and concurrent View readers. False runs single-key operations only.
	Transactions bool
	// Delete enables single-key deletion (requires [Deleter]).
	Delete bool
	// Cursor enables ordered cursor iteration and cursor-based recovery verification (requires [CursorBucket]).
	Cursor bool
	// NestedBuckets enables nested buckets (requires [NestedBucket]).
	NestedBuckets bool
	// DeleteBatch enables batch key deletion (requires [DeleteBatchBucket]).
	DeleteBatch bool
	// PutBatch enables batch writes (requires [PutBatchBucket]).
	PutBatch bool
	// GetBatch enables batch reads (requires [GetBatchBucket]).
	GetBatch bool
	// Scans enables ScanRange, ScanPrefix, and ScanReverse (requires [ScannerBucket]).
	Scans bool
	// Shortcuts enables DB.Get/Put/Delete/DeleteBucket shortcuts (requires [ShortcutsDB]).
	Shortcuts bool
	// Backup enables online backup and crash-survival checks (requires [BackupDB]).
	Backup bool
	// Sync enables explicit storage syncs (requires [SyncDB]).
	Sync bool
	// ReadOnly enables read-only handles and read-only crash recovery checks.
	ReadOnly bool
	// SyncModes enables SyncNormal and SyncNone durability modes in addition to SyncFull.
	SyncModes bool
	// OptionChanges enables changing options between opens and validating rejected invalid options.
	OptionChanges bool
	// WAL enables WAL file/permission checks, WAL stats invariants, and WAL-failure recovery checks.
	WAL bool
	// DataPageChecksums enables data-page checksum testing, read-corruption injection, and misdirected writes.
	DataPageChecksums bool
	// CorruptAtRest enables bit-rot injection into the stored main file between stops and opens.
	CorruptAtRest bool
	// CursorInvalidation enables testing that mutating a bucket invalidates active cursors.
	CursorInvalidation bool
	// Contracts enables API misuse contract checks (writes in View, closed Tx, key limits, panics/Goexit).
	Contracts bool
}

// AllCapabilities returns a [Capabilities] value with every optional feature enabled.
func AllCapabilities() Capabilities {
	return Capabilities{
		Buckets:            true,
		Transactions:       true,
		Delete:             true,
		Cursor:             true,
		NestedBuckets:      true,
		DeleteBatch:        true,
		PutBatch:           true,
		GetBatch:           true,
		Scans:              true,
		Shortcuts:          true,
		Backup:             true,
		Sync:               true,
		ReadOnly:           true,
		SyncModes:          true,
		OptionChanges:      true,
		WAL:                true,
		DataPageChecksums:  true,
		CorruptAtRest:      true,
		CursorInvalidation: true,
		Contracts:          true,
	}
}

// Default sentinel errors used when a field of [Target.Errors] is nil.
var (
	ErrBucketExists         = errors.New("bucket already exists")
	ErrBucketNameRequired   = errors.New("bucket name is required")
	ErrBucketNotFound       = errors.New("bucket not found")
	ErrChecksum             = errors.New("checksum mismatch")
	ErrCursorInvalidated    = errors.New("cursor invalidated")
	ErrDatabaseNotOpen      = errors.New("database is not open")
	ErrDatabaseReadOnly     = errors.New("database is read-only")
	ErrDatabaseWriteFailed  = errors.New("database write failed")
	ErrIncompatibleValue    = errors.New("incompatible value")
	ErrInvalid              = errors.New("invalid")
	ErrKeyNotFound          = errors.New("key not found")
	ErrKeyRequired          = errors.New("key is required")
	ErrKeyTooLarge          = errors.New("key is too large")
	ErrPathRequired         = errors.New("path is required")
	ErrScanCallbackRequired = errors.New("scan callback is required")
	ErrTxClosed             = errors.New("transaction is closed")
	ErrTxNotWritable        = errors.New("transaction is not writable")
	ErrWALWriteFailed       = errors.New("WAL write failed")
)

// Errors holds the sentinel errors that the target database returns.
// Any nil field defaults to the corresponding package-level Err* sentinel.
type Errors struct {
	BucketExists         error
	BucketNameRequired   error
	BucketNotFound       error
	Checksum             error
	CursorInvalidated    error
	DatabaseNotOpen      error
	DatabaseReadOnly     error
	DatabaseWriteFailed  error
	IncompatibleValue    error
	Invalid              error
	KeyNotFound          error
	KeyRequired          error
	KeyTooLarge          error
	PathRequired         error
	ScanCallbackRequired error
	TxClosed             error
	// TxFailed is optional and has no default.
	// The engine returns it from every later call in a transaction, and from [DB.Update], after a write failed halfway.
	// With it, some callbacks ignore the errors of their calls and return nil.
	TxFailed       error
	TxNotWritable  error
	WALWriteFailed error
}

func (e Errors) withDefaults() Errors {
	pick := func(v, def error) error {
		if v != nil {
			return v
		}
		return def
	}
	return Errors{
		BucketExists:         pick(e.BucketExists, ErrBucketExists),
		BucketNameRequired:   pick(e.BucketNameRequired, ErrBucketNameRequired),
		BucketNotFound:       pick(e.BucketNotFound, ErrBucketNotFound),
		Checksum:             pick(e.Checksum, ErrChecksum),
		CursorInvalidated:    pick(e.CursorInvalidated, ErrCursorInvalidated),
		DatabaseNotOpen:      pick(e.DatabaseNotOpen, ErrDatabaseNotOpen),
		DatabaseReadOnly:     pick(e.DatabaseReadOnly, ErrDatabaseReadOnly),
		DatabaseWriteFailed:  pick(e.DatabaseWriteFailed, ErrDatabaseWriteFailed),
		IncompatibleValue:    pick(e.IncompatibleValue, ErrIncompatibleValue),
		Invalid:              pick(e.Invalid, ErrInvalid),
		KeyNotFound:          pick(e.KeyNotFound, ErrKeyNotFound),
		KeyRequired:          pick(e.KeyRequired, ErrKeyRequired),
		KeyTooLarge:          pick(e.KeyTooLarge, ErrKeyTooLarge),
		PathRequired:         pick(e.PathRequired, ErrPathRequired),
		ScanCallbackRequired: pick(e.ScanCallbackRequired, ErrScanCallbackRequired),
		TxClosed:             pick(e.TxClosed, ErrTxClosed),
		TxFailed:             e.TxFailed,
		TxNotWritable:        pick(e.TxNotWritable, ErrTxNotWritable),
		WALWriteFailed:       pick(e.WALWriteFailed, ErrWALWriteFailed),
	}
}

// Target connects Blackout to the database engine under test.
// Only [Target.Open] is required; all optional capabilities and hooks are detected automatically.
type Target struct {
	// Open opens the database at path through fsys. A new file uses mode and pageSize.
	// Required.
	Open func(path string, mode os.FileMode, options *Options, fsys *disk.FS, pageSize int) (DB, error)

	// Capabilities optionally overrides automatic capability detection.
	// Leave nil (the default) to let Blackout detect every capability automatically.
	Capabilities *Capabilities

	// Optional white-box and engine-specific hooks (nil disables the corresponding feature/check):

	// OpenMemory opens an in-memory database for the differential check.
	OpenMemory func() DB
	// Checkpoint copies committed WAL pages into the main file now.
	Checkpoint func(db DB) error
	// CheckPages walks internal storage pages and checks allocation/ownership invariants.
	CheckPages func(db DB) error
	// BucketNames returns the names of all top-level buckets in key order.
	// When nil, Blackout reads all top-level buckets tracked by its model.
	BucketNames func(db DB) ([]string, error)
	// CheckpointCount returns the number of checkpoints completed by this handle.
	CheckpointCount func(db DB) uint64
	// Abandon drops a handle without Close, as a crashed process does, and stops background workers.
	Abandon func(db DB)
	// Quiesce waits until any background write worker finishes its current batch/checkpoint.
	Quiesce func(db DB)
	// Batch runs callbacks as one atomic group-commit batch, in order.
	Batch func(db DB, callbacks []func(Tx) error) []BatchResult
	// DataPageChecksums reports whether db currently verifies data-page checksums.
	DataPageChecksums func(db DB) bool

	// MaxKeySize is the largest key length in bytes that the target accepts.
	// Zero defaults to [DefaultMaxKeySize].
	MaxKeySize int
	// BackupTempPrefix is the filename prefix of temporary backup files to clean up after crashes.
	BackupTempPrefix string
	// Errors holds the target's sentinel errors. Nil fields fall back to package defaults.
	Errors Errors

	// flat is set by [SimpleTarget] for non-transactional, single-keyspace engines.
	flat bool
	// resolved holds the effective capabilities after detection or explicit override.
	resolved Capabilities
}

func (t Target) normalized() Target {
	if t.MaxKeySize <= 0 {
		t.MaxKeySize = DefaultMaxKeySize
	}
	t.Errors = t.Errors.withDefaults()
	if t.Capabilities != nil {
		t.resolved = *t.Capabilities
	}
	return t
}

func (t Target) caps() Capabilities {
	return t.resolved
}

func (t Target) abandon(db DB) {
	if t.Abandon != nil && db != nil {
		t.Abandon(db)
	}
}

func (t Target) quiesce(db DB) {
	if t.Quiesce != nil && db != nil {
		t.Quiesce(db)
	}
}

func (t Target) checkpointCount(db DB) uint64 {
	if t.CheckpointCount == nil || db == nil {
		return 0
	}
	return t.CheckpointCount(db)
}

func (t Target) checkPages(db DB) error {
	if t.CheckPages == nil || db == nil {
		return nil
	}
	return t.CheckPages(db)
}
