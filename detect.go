package blackout

import (
	"errors"

	"github.com/Issaminu/blackout/disk"
)

// DetectCapabilities probes target on an isolated scratch simulated disk and returns
// the optional capabilities supported by the engine.
//
// [Run] calls DetectCapabilities automatically whenever [Target.Capabilities] is nil.
// Callers may also call it directly to inspect what Blackout detected for their engine.
func DetectCapabilities(target Target) Capabilities {
	target = target.normalized()
	if target.Capabilities != nil {
		return *target.Capabilities
	}
	caps := Capabilities{
		Buckets:           !target.flat,
		Transactions:      !target.flat,
		WAL:               target.Checkpoint != nil || target.CheckpointCount != nil,
		DataPageChecksums: target.DataPageChecksums != nil,
		CorruptAtRest:     target.DataPageChecksums != nil,
		SyncModes:         target.CheckpointCount != nil,
	}
	if target.Open == nil {
		return caps
	}

	const probePath = "/probe/db"
	fsys := disk.New(0, disk.Config{})
	db, err := target.Open(probePath, 0o600, &Options{Synchronous: SyncFull}, fsys, 4096)
	if err != nil {
		return caps
	}

	_, caps.Shortcuts = db.(ShortcutsDB)
	_, caps.Backup = db.(BackupDB)
	_, caps.Sync = db.(SyncDB)

	probeBucketName := []byte(defaultBucketName)
	var cursorInvalidated bool
	_ = db.Update(func(tx Tx) error {
		var b Bucket
		var err error
		if caps.Buckets {
			b, err = tx.CreateBucket(probeBucketName)
		} else {
			b, err = tx.Bucket(probeBucketName)
		}
		if err != nil || b == nil {
			return err
		}
		_, caps.Delete = b.(Deleter)
		_, caps.Cursor = b.(CursorBucket)
		_, caps.NestedBuckets = b.(NestedBucket)
		_, caps.DeleteBatch = b.(DeleteBatchBucket)
		_, caps.PutBatch = b.(PutBatchBucket)
		_, caps.GetBatch = b.(GetBatchBucket)
		_, caps.Scans = b.(ScannerBucket)

		// Probe cursor invalidation on bucket mutation.
		if cb, ok := b.(CursorBucket); ok && caps.Transactions {
			if err := b.Put([]byte("k1"), []byte("v1")); err == nil {
				if cur, err := cb.Cursor(); err == nil {
					_, _, _ = cur.First()
					if err := b.Put([]byte("k2"), []byte("v2")); err == nil {
						if _, _, err := cur.Next(); errors.Is(err, target.Errors.CursorInvalidated) {
							cursorInvalidated = true
						}
					}
				}
			}
		}
		return nil
	})
	target.quiesce(db)
	caps.CursorInvalidation = cursorInvalidated

	// Probe strict API misuse contracts (write in View, empty-key rejection, closed Tx rejection).
	if caps.Transactions {
		var writeInViewRejected, emptyKeyRejected bool
		var savedTx Tx
		_ = db.View(func(tx Tx) error {
			savedTx = tx
			if _, err := tx.CreateBucket([]byte("never")); errors.Is(err, target.Errors.TxNotWritable) {
				writeInViewRejected = true
			}
			if b, err := tx.Bucket(probeBucketName); err == nil && b != nil {
				if _, err := b.Get(nil); errors.Is(err, target.Errors.KeyRequired) {
					emptyKeyRejected = true
				}
			}
			return nil
		})
		closedTxRejected := false
		if savedTx != nil {
			if _, err := savedTx.Bucket(probeBucketName); errors.Is(err, target.Errors.TxClosed) {
				closedTxRejected = true
			}
		}
		caps.Contracts = writeInViewRejected && emptyKeyRejected && closedTxRejected
	}

	_ = db.Close()

	// Probe read-only handle support.
	if ro, err := target.Open(probePath, 0o600, &Options{ReadOnly: true, Synchronous: SyncFull}, fsys, 4096); err == nil && ro != nil {
		if err := ro.Update(func(Tx) error { return nil }); errors.Is(err, target.Errors.DatabaseReadOnly) {
			caps.ReadOnly = true
		}
		_ = ro.Close()
	}

	// Probe invalid-option validation for OptionChanges.
	if caps.SyncModes {
		emptyPathDB, emptyErr := target.Open("", 0o600, &Options{Synchronous: SyncFull}, fsys, 4096)
		if emptyPathDB != nil {
			_ = emptyPathDB.Close()
		}
		badSyncDB, badSyncErr := target.Open(probePath, 0o600, &Options{Synchronous: Sync(99)}, fsys, 4096)
		if badSyncDB != nil {
			_ = badSyncDB.Close()
		}
		if errors.Is(emptyErr, target.Errors.PathRequired) && errors.Is(badSyncErr, target.Errors.Invalid) {
			caps.OptionChanges = true
		}
	}

	return caps
}
