package blackout

import (
	"errors"
	"os"
	"time"

	"github.com/Issaminu/blackout/disk"
)

// DefaultMaxKeySize is the default maximum key length in bytes when [Target.MaxKeySize] is zero.
const DefaultMaxKeySize = 32768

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

// Options configures [Target.Open].
// A baseline engine may ignore fields for capabilities it does not declare in [Target.Capabilities].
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

// DB is the fundamental baseline database interface exercised by Blackout.
// Engines may also implement optional capability interfaces:
// [PathDB], [ShortcutsDB], [BackupDB], and [StatsDB].
type DB interface {
	Close() error
	View(fn func(Tx) error) error
	Update(fn func(Tx) error) error
}

// PathDB is an optional capability on [DB] that reports the path passed to Open.
type PathDB interface {
	Path() string
}

// ShortcutsDB is an optional capability on [DB] providing single-operation shortcuts
// outside explicit View/Update transactions (enabled by [Capabilities.Shortcuts]).
type ShortcutsDB interface {
	Get(bucket, key []byte) ([]byte, error)
	Put(bucket, key, value []byte) error
	Delete(bucket, key []byte) error
	DeleteBucket(bucket []byte) error
}

// BackupDB is an optional capability on [DB] supporting online atomic backups
// (enabled by [Capabilities.Backup]).
type BackupDB interface {
	Backup(path string) error
}

// StatsDB is an optional capability on [DB] exposing storage and counter statistics.
type StatsDB interface {
	Stats() (DBStats, error)
}

// Tx is the fundamental baseline transaction interface exercised by Blackout.
// Engines may also implement [WritableTx].
type Tx interface {
	Bucket(name []byte) (Bucket, error)
	CreateBucket(name []byte) (Bucket, error)
	DeleteBucket(name []byte) error
}

// WritableTx is an optional capability on [Tx] reporting whether the transaction is writable.
type WritableTx interface {
	Writable() bool
}

// Bucket is the fundamental baseline bucket interface exercised by Blackout.
// Engines may also implement optional capability interfaces:
// [NestedBucket], [DeleteBatchBucket], [ScannerBucket], and [StatsBucket].
type Bucket interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
	Cursor() (Cursor, error)
}

// NestedBucket is an optional capability on [Bucket] supporting buckets inside buckets
// (enabled by [Capabilities.NestedBuckets]).
type NestedBucket interface {
	Bucket(name []byte) (Bucket, error)
	CreateBucket(name []byte) (Bucket, error)
	DeleteBucket(name []byte) error
}

// DeleteBatchBucket is an optional capability on [Bucket] supporting batch deletion
// (enabled by [Capabilities.DeleteBatch]).
type DeleteBatchBucket interface {
	DeleteBatch(keys [][]byte) error
}

// ScannerBucket is an optional capability on [Bucket] supporting callback range, prefix,
// and reverse scans (enabled by [Capabilities.Scans]).
type ScannerBucket interface {
	ScanRange(start, end []byte, fn func(key, value []byte) error) error
	ScanPrefix(prefix []byte, fn func(key, value []byte) error) error
	ScanReverse(fn func(key, value []byte) error) error
}

// StatsBucket is an optional capability on [Bucket] exposing entry and sub-bucket counts.
type StatsBucket interface {
	Stats() (BucketStats, error)
}

// Cursor is the fundamental ordered key-value cursor interface exercised by Blackout.
type Cursor interface {
	First() (key, value []byte, err error)
	Last() (key, value []byte, err error)
	Seek(key []byte) (foundKey, value []byte, err error)
	Next() (key, value []byte, err error)
	Prev() (key, value []byte, err error)
}

// Capabilities declares which optional features beyond the fundamental baseline
// (SyncFull, single-level buckets, View/Update/Close, Get/Put/Delete/Cursor)
// the target database supports.
//
// The zero value enables only the fundamental baseline.
// Use [AllCapabilities] for engines that support every optional capability.
type Capabilities struct {
	// NestedBuckets enables nested buckets (requires [Bucket] to implement [NestedBucket]).
	NestedBuckets bool
	// DeleteBatch enables batch key deletion (requires [Bucket] to implement [DeleteBatchBucket]).
	DeleteBatch bool
	// Scans enables ScanRange, ScanPrefix, and ScanReverse (requires [Bucket] to implement [ScannerBucket]).
	Scans bool
	// Shortcuts enables DB.Get/Put/Delete/DeleteBucket shortcuts (requires [DB] to implement [ShortcutsDB]).
	Shortcuts bool
	// Backup enables online backup and crash-survival checks (requires [DB] to implement [BackupDB]).
	Backup bool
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
		NestedBuckets:      true,
		DeleteBatch:        true,
		Scans:              true,
		Shortcuts:          true,
		Backup:             true,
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
	TxNotWritable        error
	WALWriteFailed       error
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
		TxNotWritable:        pick(e.TxNotWritable, ErrTxNotWritable),
		WALWriteFailed:       pick(e.WALWriteFailed, ErrWALWriteFailed),
	}
}

// Target connects Blackout to the database engine under test.
// Only [Target.Open] is required; all other hooks and [Target.Capabilities] are optional.
type Target struct {
	// Open opens the database at path through fsys. A new file uses mode and pageSize.
	// Required.
	Open func(path string, mode os.FileMode, options *Options, fsys *disk.FS, pageSize int) (DB, error)

	// Capabilities declares which optional features beyond the baseline are exercised.
	Capabilities Capabilities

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
}

func (t Target) normalized() Target {
	if t.MaxKeySize <= 0 {
		t.MaxKeySize = DefaultMaxKeySize
	}
	t.Errors = t.Errors.withDefaults()
	return t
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
