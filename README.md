# Blackout

Deterministic simulation testing for Go key/value storage engines.

[![Go Reference](https://pkg.go.dev/badge/github.com/Issaminu/blackout.svg)](https://pkg.go.dev/github.com/Issaminu/blackout) [![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go)](https://go.dev/) [![MIT License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

Blackout runs a storage engine against a deterministic in-memory simulated filesystem (`blackout/disk`), injects process crashes, power failures, torn sectors, I/O errors, fsync failures, and bit rot, and checks every read and crash recovery against an exact state model. One 64-bit seed selects the entire configuration, workload, crash schedule, and storage decisions, so every failure replays deterministically.

Blackout has **zero external dependencies** (Go standard library only) and is inspired by [TigerBeetle's VOPR](https://docs.tigerbeetle.com/concepts/safety/). Originally built for [KVLite](https://github.com/Issaminu/kvlite), it is engine-agnostic and automatically detects which optional capabilities a target engine supports.

## Install

Requires Go 1.26 or later.

```sh
go get github.com/Issaminu/blackout@latest
```

## Quick start

Blackout supports two entry points with a minimal required baseline and automatic capability detection.

### Option A — Minimal flat KV store (4 functions total)

Any engine with just `Open`, `Close`, `Get`, and `Put` can run Blackout immediately via `SimpleDB` and `SimpleTarget`:

```go
package mydb_test

import (
	"os"
	"testing"

	"github.com/Issaminu/blackout"
	"github.com/Issaminu/blackout/disk"
)

func TestBlackout(t *testing.T) {
	target := blackout.SimpleTarget(func(path string, mode os.FileMode, _ *blackout.Options, fsys *disk.FS, pageSize int) (blackout.SimpleDB, error) {
		return openMyFlatStore(path, mode, fsys, pageSize)
	})
	for seed := uint64(1); seed <= 16; seed++ {
		if result := blackout.Run(target, seed, blackout.Settings{}); result.Err != nil {
			t.Fatal(result.Err)
		}
	}
}
```

If your `SimpleDB` also implements `Delete([]byte) error` (`blackout.Deleter`) or `Cursor() (blackout.Cursor, error)` (`blackout.CursorBucket`), Blackout detects and exercises them automatically with zero configuration changes.

### Option B — Transactional KV store

Engines with `View`/`Update` transactions and named buckets plug directly into `blackout.Target`:

```go
target := blackout.Target{
	Open: func(path string, mode os.FileMode, opts *blackout.Options, fsys *disk.FS, pageSize int) (blackout.DB, error) {
		return openMyTransactionalStore(path, mode, opts, fsys, pageSize)
	},
	// Optional: Errors, MaxKeySize, BackupTempPrefix, and white-box hooks
	// (Checkpoint, CheckPages, BucketNames, Batch, OpenMemory, ...).
}
result := blackout.Run(target, seed, blackout.Settings{})
```

See [KVLite's `blackout_test.go`](https://github.com/Issaminu/kvlite/blob/main/blackout_test.go) for a complete example supporting every optional capability, and [`baseline_test.go`](baseline_test.go) for minimal flat and transactional examples.

## Required baseline vs. optional capabilities

Blackout keeps the required surface as small as possible and discovers everything else automatically.

### Required baseline

| Entry point | Required types & methods |
| --- | --- |
| **Flat KV (`SimpleTarget`)** | `Open` + `SimpleDB` (`Close`, `Get`, `Put`) |
| **Transactional KV (`Target`)** | `Target.Open` + `DB` (`Close`, `View`, `Update`) + `Tx` (`Bucket`, `CreateBucket`, `DeleteBucket`) + `Bucket` (`Get`, `Put`) |

### Optional Go interfaces (auto-detected)

| Interface | Attaches to | Enables |
| --- | --- | --- |
| `Deleter` | `Bucket`, `SimpleDB` | Single-key `Delete` mutations and delete recovery checks |
| `CursorBucket` | `Bucket`, `SimpleDB` | Ordered `Cursor` (`First`, `Last`, `Seek`, `Next`, `Prev`) scans and full cursor-based state verification |
| `NestedBucket` | `Bucket` | Nested buckets (`Bucket`, `CreateBucket`, `DeleteBucket`) and key/bucket name collision checks |
| `DeleteBatchBucket` | `Bucket` | Multi-key `DeleteBatch` mutations |
| `PutBatchBucket` | `Bucket` | Multi-key `PutBatch` mutations |
| `GetBatchBucket` | `Bucket` | Multi-key `GetBatch` reads in `Update` and in concurrent readers |
| `ScannerBucket` | `Bucket` | `ScanRange`, `ScanPrefix`, and `ScanReverse` checks |
| `StatsBucket` | `Bucket` | Cross-checking `Bucket.Stats` (`KeyN`, `BucketN`) against full reads |
| `ShortcutsDB` | `DB` | Top-level `Get`, `Put`, `Delete`, `DeleteBucket` shortcuts outside `View`/`Update` |
| `BackupDB` | `DB`, `SimpleDB` | Online `Backup(path)` and post-crash backup survival checks |
| `SyncDB` | `DB` | Explicit `Sync` calls that must make every acknowledged commit durable |
| `StatsDB` | `DB`, `SimpleDB` | Cross-checking `DB.Stats` against simulated file sizes and monotonic counters |
| `PathDB` | `DB`, `SimpleDB` | Verifying `Path()` after `Close` |
| `WritableTx` | `Tx` | Verifying `Writable()` inside `View`, `Update`, and after callback return |

### Optional `Target` hooks (auto-detected when non-nil)

| Hook | Purpose |
| --- | --- |
| `BucketNames` | Lists all top-level buckets in key order so recovery catches unexpected buckets; when `nil`, Blackout verifies all model-tracked buckets |
| `OpenMemory` | Differential check mirroring every committed transaction into an in-memory instance |
| `Checkpoint` / `CheckpointCount` | Explicit WAL checkpointing, `SyncNormal` floor advancement, and WAL file/stats verification |
| `CheckPages` | White-box page-graph and freelist ownership check after steps and recoveries |
| `Batch` | Deterministic group-commit batch execution (including mixed panics/`Goexit` inside one batch) |
| `DataPageChecksums` | Data-page checksum mode tracking, read-corruption injection, and misdirected-write checks |
| `Abandon` / `Quiesce` | Dropping handles without `Close` on simulated crashes and waiting for async background workers |

### How automatic capability detection works

When `Target.Capabilities` is `nil` (the default), `blackout.Run` runs `DetectCapabilities(target)` on an isolated scratch `disk.FS` inside the step-timeout watchdog before starting the seed:

- **Interface capabilities** (`Delete`, `Cursor`, `NestedBuckets`, `DeleteBatch`, `PutBatch`, `GetBatch`, `Scans`, `Shortcuts`, `Backup`, `Sync`) are detected via Go type assertions on the opened `DB`, `Tx`, and `Bucket`.
- **Hook capabilities** (`WAL`, `DataPageChecksums`, `CorruptAtRest`, `SyncModes`) are detected from the non-nil hooks supplied on `Target`.
- **Behavioral capabilities** (`ReadOnly`, `OptionChanges`, `CursorInvalidation`, `Contracts`) are probed directly on the scratch database without touching the real run's filesystem or random stream.
- **Graceful baseline fallbacks:**
  - Without `Cursor`, recovery verification probes every key in the workload key universe via `Get`.
  - Without `Transactions`, Blackout runs single-key commits (`MaxMutations = 1`, no aborts, 1 key per client in `Stress`).
  - Without `Buckets`, Blackout uses a single implicit `"default"` bucket.

Every `Result` exposes `Result.Capabilities` showing exactly what was detected and tested. Pass a non-nil `Target.Capabilities` pointer only if you want to explicitly override auto-detection.

## Packages

| Package | Description |
| --- | --- |
| [`github.com/Issaminu/blackout`](.) | Deterministic simulation engine (`Run`), concurrent linearizability stress runner (`Stress`), coverage checker (`MissingCoverage`), and `DetectCapabilities` |
| [`github.com/Issaminu/blackout/disk`](disk) | Standalone simulated filesystem (`disk.FS`, `disk.File`, `disk.Mapper`) modeling process crashes, power failures, sector-level persistence, torn sectors, garbage fills, fsyncgate / Btrfs reverted syncs, disk-full episodes, read corruption, bit rot, misdirected writes, and live-mapping truncate violations |
| [`github.com/Issaminu/blackout/supervisor`](supervisor) | Autonomous multi-worker simulation runner that builds a target repo's test binary, runs seeds continuously with RSS/memory budgets, shrinks failing seeds, deduplicates failures by normalized message or stack signature, follows git branches, and optionally files GitHub issues |

### Simulated storage faults (`blackout/disk`)

| Fault | Simulated behavior |
| --- | --- |
| Process crash | Stops the process between operations or inside a file call; completed writes stay in the page-cache view |
| Power failure | Keeps synced bytes plus a random subset of unsynced sector writes, truncates, lengths, and unsynced directory entries |
| Torn sectors & garbage | Splits sector writes mid-sector and fills uninitialized kept file space with random bytes |
| Failed calls & fsyncgate | Injects `EIO` on read/write/sync/truncate/stat/open/remove/syncdir/map; failed writes can leave prefixes, and failed syncs can persist a subset and drop the rest (ext4/XFS or Btrfs revert semantics) |
| Full disk | Multi-call `ENOSPC` episodes that still write bytes inside the existing file length |
| Read corruption, bit rot & misdirects | Flips bits on reads or at rest, or moves unsynced main-file writes to wrong 4 KiB offsets |
| Live-mapping violations | Flags truncates that shrink under an active `Mapper` mapping (which would trigger `SIGBUS` in production) |

## Autonomous supervisor

Build or run the supervisor against any Go repository that exposes a `TestBlackout` test accepting `-blackout.seed`, `-blackout.steps`, and `-blackout.json`:

```sh
# Run 2 workers for 30 seconds against a target checkout.
go run github.com/Issaminu/blackout/supervisor -repo /path/to/kvlite -workers 2 -duration 30s -steps 50 -out /tmp/blackout
```

The supervisor automatically reads the target Go module path from `-repo/go.mod` for panic/timeout stack signatures (overridable with `-module`). See `go doc github.com/Issaminu/blackout/supervisor` and [`supervisor/blackout.service`](supervisor/blackout.service) for continuous server deployment.

## Development

```sh
go vet ./...
go test -race -count=1 ./...
```

## Related repositories

- [KVLite](https://github.com/Issaminu/kvlite) — embedded B+ tree key/value database for Go
- [KVBench](https://github.com/Issaminu/kvbench) — reproducible benchmark suite comparing KVLite, bbolt, LMDB, and Redis

## License

Blackout is available under the [MIT License](LICENSE).
