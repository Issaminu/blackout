package blackout

import (
	"os"

	"github.com/Issaminu/blackout/disk"
)

// SimpleTarget adapts a flat key-value store implementing only [SimpleDB]
// (Open, Close, Get, Put) into a [Target].
//
// Any optional capability implemented by the returned SimpleDB ([Deleter],
// [CursorBucket], [PathDB], [BackupDB], [StatsDB]) is detected automatically.
func SimpleTarget(open func(path string, mode os.FileMode, options *Options, fsys *disk.FS, pageSize int) (SimpleDB, error)) Target {
	return Target{
		flat: true,
		Open: func(path string, mode os.FileMode, options *Options, fsys *disk.FS, pageSize int) (DB, error) {
			db, err := open(path, mode, options, fsys, pageSize)
			if err != nil {
				return nil, err
			}
			return wrapSimpleDB(db), nil
		},
	}
}

// simpleDBAdapter wraps a [SimpleDB] into a single-bucket [DB] while exposing
// only the optional capability interfaces that the underlying SimpleDB implements.
type simpleDBBase struct {
	raw SimpleDB
}

func (w simpleDBBase) Close() error { return w.raw.Close() }

func (w simpleDBBase) View(fn func(Tx) error) error {
	// Probe closed state with a no-op read when needed; simple engines report closed on Get/Put/Close.
	return fn(simpleTx{raw: w.raw})
}

func (w simpleDBBase) Update(fn func(Tx) error) error {
	return fn(simpleTx{raw: w.raw})
}

func wrapSimpleDB(raw SimpleDB) DB {
	if raw == nil {
		return nil
	}
	base := simpleDBBase{raw: raw}
	pathDB, hasPath := raw.(PathDB)
	backupDB, hasBackup := raw.(BackupDB)
	statsDB, hasStats := raw.(StatsDB)
	switch {
	case hasPath && hasBackup && hasStats:
		return struct {
			simpleDBBase
			PathDB
			BackupDB
			StatsDB
		}{base, pathDB, backupDB, statsDB}
	case hasPath && hasBackup:
		return struct {
			simpleDBBase
			PathDB
			BackupDB
		}{base, pathDB, backupDB}
	case hasPath && hasStats:
		return struct {
			simpleDBBase
			PathDB
			StatsDB
		}{base, pathDB, statsDB}
	case hasBackup && hasStats:
		return struct {
			simpleDBBase
			BackupDB
			StatsDB
		}{base, backupDB, statsDB}
	case hasPath:
		return struct {
			simpleDBBase
			PathDB
		}{base, pathDB}
	case hasBackup:
		return struct {
			simpleDBBase
			BackupDB
		}{base, backupDB}
	case hasStats:
		return struct {
			simpleDBBase
			StatsDB
		}{base, statsDB}
	default:
		return base
	}
}

type simpleTx struct {
	raw SimpleDB
}

func (tx simpleTx) Bucket(name []byte) (Bucket, error) {
	if string(name) != defaultBucketName {
		return nil, ErrBucketNotFound
	}
	return wrapSimpleBucket(tx.raw), nil
}

func (tx simpleTx) CreateBucket(name []byte) (Bucket, error) {
	if string(name) == defaultBucketName {
		return nil, ErrBucketExists
	}
	return nil, ErrInvalid
}

func (tx simpleTx) DeleteBucket([]byte) error {
	return ErrInvalid
}

type simpleBucketBase struct {
	raw SimpleDB
}

func (b simpleBucketBase) Get(key []byte) ([]byte, error) { return b.raw.Get(key) }
func (b simpleBucketBase) Put(key, value []byte) error    { return b.raw.Put(key, value) }

func wrapSimpleBucket(raw SimpleDB) Bucket {
	base := simpleBucketBase{raw: raw}
	del, hasDel := raw.(Deleter)
	cur, hasCur := raw.(CursorBucket)
	switch {
	case hasDel && hasCur:
		return struct {
			simpleBucketBase
			Deleter
			CursorBucket
		}{base, del, cur}
	case hasDel:
		return struct {
			simpleBucketBase
			Deleter
		}{base, del}
	case hasCur:
		return struct {
			simpleBucketBase
			CursorBucket
		}{base, cur}
	default:
		return base
	}
}
