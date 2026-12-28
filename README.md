<h1 align="center">
    <img width="99" alt="Rust logo" src="https://raw.githubusercontent.com/jamesgober/rust-collection/72baabd71f00e14aa9184efcb16fa3deddda3a0a/assets/rust-logo.svg">
    <br>
    <strong>emdb</strong>
    <br>
    <sup><sub>EMBEDDED DATABASE FOR RUST</sub></sup>
</h1>

<p align="center">
    <a href="https://crates.io/crates/emdb"><img alt="crates.io" src="https://img.shields.io/crates/v/emdb.svg"></a>
    <a href="https://crates.io/crates/emdb" alt="Download emdb"><img alt="Crates.io Downloads" src="https://img.shields.io/crates/d/emdb?color=%230099ff"></a>
    <a href="https://docs.rs/emdb"><img alt="docs.rs" src="https://docs.rs/emdb/badge.svg"></a>
    <img alt="MSRV" src="https://img.shields.io/badge/MSRV-1.75%2B-blue.svg?style=flat-square" title="Rust Version">
    <a href="https://github.com/jamesgober/emdb-rs/actions"><img alt="CI" src="https://github.com/jamesgober/emdb-rs/actions/workflows/ci.yml/badge.svg"></a>
</p>

<p align="center">
    A lightweight, high-performance embedded key-value database for Rust.
</p>

---

## Why emdb

Bitcask-style architecture on top of [`fsys`](https://crates.io/crates/fsys):
one fsys-journal-backed append-only log and a sharded in-memory hash
index. Reads take no lock. Writes take a per-key lock (so writes to
one key are linearizable) and append through fsys's atomic LSN
reservation; writes to different keys run in parallel, except that
on Windows the append itself is serialised to keep file growth in
offset order. fsys handles the platform-specific durability layer
(NVMe passthrough flush, io_uring on Linux); emdb handles the
engine-level concerns.

### Performance vs. peers

**Historical numbers.** The table below was captured
**2026-05-04 on emdb v0.9.0** and has not been re-measured for
1.x. The 1.0 line changed both hot paths since then: reads go
through epoch-published mappings and a keyed hash, and every write
takes a per-key lock and the engine's write gate. Treat the table
as the shape of the v0.9.0 comparison, not as 1.x numbers, and run
the bench on your own hardware before sizing anything from it.

5 M records, 24-byte random keys, 150-byte random values (same
workload shape as redb's published bench), wall-time milliseconds
(lower is better), against redb 2.6 + sled 0.34 on a Windows 11
consumer NVMe machine (4-core class CPU, 32 GB RAM, TLC NVMe SSD).
Reproduce with:

```powershell
$env:EMDB_BENCH_RECORDS = "5000000"
cargo bench --bench lmdb_style --features ttl,bench-compare
```

See [`docs/BENCH.md`](docs/BENCH.md) for the full methodology
+ recommended hardware reporting fields when posting your own
numbers.

| phase                       |          emdb |       redb  |      sled  |  emdb vs redb     |
|-----------------------------|--------------:|------------:|-----------:|------------------:|
| bulk load                   | **13,724 ms** |   43,660 ms |  31,116 ms |      3.2× faster  |
| individual writes (fsync/op)|    **406 ms** |      544 ms |     429 ms |      1.3× faster  |
| batch writes                |    **292 ms** |    5,970 ms |   1,286 ms |     20.4× faster  |
| nosync writes               |    **127 ms** |    1,025 ms |     675 ms |      8.1× faster  |
| random reads (1 M)          |    **322 ms** |    2,765 ms |   6,079 ms |      8.6× faster  |
| random reads (4 threads)    |    **703 ms** |   11,210 ms |  22,884 ms |     15.9× faster  |
| random reads (8 threads)    |    **511 ms** |   13,026 ms |  23,392 ms | **25.5× faster**  |
| removals                    |  **5,662 ms** |   33,348 ms |  25,631 ms |      5.9× faster  |
| compaction                  |  **8,268 ms** |   12,540 ms |       N/A  |      1.5× faster  |
| uncompacted size            |  **1.10 GiB** |    4.00 GiB |   2.15 GiB |     3.6× smaller  |
| compacted size              |  **508 MiB**  |    1.64 GiB |       N/A  |     3.3× smaller  |
| random range reads          |      opt-in   |    2,376 ms |   6,133 ms | see note 1        |

In that v0.9.0 run emdb won every column. The single-thread
`individual writes` phase, where v0.8.x was 39× behind redb because
each `db.flush()` hit one Windows `FlushFileBuffers` per record,
came out 1.3× faster than redb and 1.06× faster than sled after the
move to the fsys journal substrate (LSN reservation, group-commit
fsync, NVMe passthrough flush where supported). One note on the
column where the table doesn't tell the whole story:

1. **Range reads are opt-in, not unsupported.** emdb's primary
   index is hash-keyed, so the default open does not pay the memory
   tax for sorted iteration. Set
   `EmdbBuilder::enable_range_scans(true)` to maintain a parallel
   lock-free `crossbeam_skiplist::SkipMap` secondary index per
   namespace — see the [Range scans](#range-scans) section below for
   the API and the memory-cost trade-off. v0.8 added streaming
   `Emdb::range_iter` / `range_prefix_iter` so consumers that only
   read the first few elements pay only for what they consume.

### Read scaling under fan-out

In the v0.9.0 run above, the MT random-read columns showed emdb
scaling to about 9.78 M reads/sec aggregate at 8 threads (5 M reads
/ 511 ms) on a 4-core consumer box, while redb stalled near
384 K/sec past one thread (5 M reads / 13,026 ms). Reads take no
lock (an epoch-pinned mapping plus the 64-shard hash index), so
past core count shared memory bandwidth is the cap.

For more thread-count granularity, run
`cargo bench --bench concurrent_reads`.

### Group commit: multi-threaded per-record durability

Concurrent `flush()` calls share a single `fdatasync` automatically
in v1.x — fsys's internal group-commit coordinator coalesces
in-flight flushes around any active sync syscall, with no tuning
knobs. The shape that benefits is N independent producer threads
each writing one record then calling `flush` for per-record
durability: instead of paying N syncs, the coalescer collapses
them into one.

`FlushPolicy::OnEachFlush` (the default) and `FlushPolicy::Group`
are functionally identical in v1.x; both route through the same
coordinator. The separate `Group` variant is retained only for
source-compatibility with v0.8.x callers that wrote
`FlushPolicy::Group { max_wait, max_batch }`. Those tuning knobs
are gone — fsys's coordinator runs on a different (immediate-
coalesce) shape and the previous parameters did not map cleanly.

Run with `cargo bench --bench group_commit --features ttl` to see
the in-tree numbers on your hardware. New code should write:

```rust
use emdb::{Emdb, FlushPolicy};

let db = Emdb::builder()
    .flush_policy(FlushPolicy::OnEachFlush)  // default; explicit for clarity
    .build()?;
# Ok::<(), emdb::Error>(())
```

### `FlushPolicy::WriteThrough`: opt-in per-pwrite durability

`FlushPolicy::WriteThrough` makes every write durable before it
returns. Each append is followed by a sync of the journal up to the
new record (fsys `sync_through`, an `fdatasync` / `FlushFileBuffers`
that concurrent writers share through group commit), so `flush()`
has nothing left to do. The file is opened like any other journal;
there is no `FILE_FLAG_WRITE_THROUGH` or `O_SYNC` flag involved.

The trade-off is real: every write pays for a sync, so bulk loads
under `WriteThrough` are much slower than under `OnEachFlush`, which
syncs once per `flush()` call. Concurrent writers soften the cost
because their syncs coalesce. Benchmark on your actual data to
decide.

Reproduce on your machine:

```powershell
cargo bench --bench write_through --features ttl
```

```rust
use emdb::{Emdb, FlushPolicy};

let db = Emdb::builder()
    .flush_policy(FlushPolicy::WriteThrough)
    .build()?;
# Ok::<(), emdb::Error>(())
```

See [docs/BENCH.md](docs/BENCH.md) for full run instructions and
tuning notes.

## Status

**v1.1.1.** Use 1.1.1 or later: 1.0.0 through 1.0.2 lose writes made
after `compact()` and are yanked, 1.0.3 could drop records after a zeroed
sector in the journal, and on Windows a power cut during `compact()` could
leave 1.1.0 and earlier with an empty database (see the
[CHANGELOG](CHANGELOG.md)).
The 1.x line is
API-stable and on-disk-format-stable per
[`docs/STABILITY-1.0.md`](docs/STABILITY-1.0.md). The storage substrate is a
[`fsys`](https://crates.io/crates/fsys) journal (atomic LSN
reservation, group-commit fsync, NVMe passthrough flush,
io_uring on Linux) with the `tune_for(Workload::Database)` preset
applied, `WriteLifetimeHint::Long` on the journal, and vectored
`append_batch` routing for `insert_many` / transactions /
compaction. emdb's read path keeps its own `Arc<Mmap>` over the
journal file for zero-copy lookups; the write path delegates
entirely to fsys.

The in-memory index since v0.9.3 is a sharded open-addressed
table of seqlock-protected slots (64 shards, ~8–12 ns
uncontended `get`). Every `std::sync` lock on the hot path is
now `parking_lot` (v0.9.2); the optional sorted secondary
index is a lock-free `crossbeam_skiplist::SkipMap` (v0.9.2).
Opt-in `EmdbBuilder::iouring_sqpoll(idle_ms)` (v0.9.2) exposes
Linux io_uring kernel-side SQPOLL polling. **v0.9.5 adds the
opt-in `async` feature** with `AsyncEmdb` / `AsyncNamespace` /
`EmdbBuilder::build_async` wrappers routed through
`tokio::task::spawn_blocking`. **v0.9.6** replaces the index
hash function with a wyhash-style mixer + Murmur3 fmix64
finalizer (0 collisions on the stress-test key pattern that
produced 36 % under FxHash). **v0.9.7** adds streaming
async-iterator variants (`iter_stream`, `keys_stream`,
`range_stream`, `range_prefix_stream`, `iter_from_stream`,
`iter_after_stream`) backed by a bounded
`tokio::sync::mpsc` channel — memory in flight is bounded by
the channel depth rather than the namespace size, and the
blocking pump task respects consumer backpressure. **v0.9.8 – v0.9.10**
landed the polish + RC-prep work — docs refresh, 9 new runnable
examples, expanded doc-tests on every load-bearing public method,
two real bug fixes in the encryption-admin path (now fully tested),
TTL surface on `Namespace`, and 25 edge-case tests covering
boundaries that the early 0.9.x had not exercised.

> **v0.9.3 users (deprecated):** upgrade past v0.9.4. v0.9.3
> shipped with a TOCTOU race in the new primary index that
> could cause silent data loss under concurrent inserts hashing
> to the same probe bucket. v0.9.4+ fixes it. The on-disk
> journal is unaffected; a clean restart rebuilds a correct
> in-memory index. v0.9.3 is yanked.

> **v0.9.8 users (deprecated):** upgrade to v0.9.9+ if you use
> `Emdb::disable_encryption` or `Emdb::rotate_encryption_key`.
> Those paths were broken in v0.9.8 (the `.meta` sidecar was
> not moved alongside the journal during the atomic rewrite,
> so reopens failed `EncryptionKeyMismatch` after rotation).
> Fixed in v0.9.9.

The complete v1.x API surface: optional at-rest encryption
(AES-256-GCM or ChaCha20-Poly1305, raw key or Argon2id
passphrase); optional sorted-iteration secondary index via
`EmdbBuilder::enable_range_scans(true)`; three flush-policy
variants (`OnEachFlush`, `Group`, `WriteThrough`); streaming
`iter` / `keys` / `range`; cursor-style `iter_from` /
`iter_after`; zero-copy `get_zerocopy`; consistent-snapshot
`backup_to(path)` (committed with two renames, see its docs); point-in-time `stats()`; stale-lockfile
recovery (`lock_holder` + `break_lock`); namespaces with full
TTL parity to the top-level handle; transactions with
read-your-writes + rollback-on-Err semantics. The `async`
feature mirrors all of the above through tokio's
`spawn_blocking`, plus six streaming variants
(`iter_stream`, `keys_stream`, `range_stream`,
`range_prefix_stream`, `iter_from_stream`,
`iter_after_stream`) backed by a bounded
`tokio::sync::mpsc` channel; pump tasks honour consumer drops
so dropping a stream early halts decode immediately.

**Stability contract.** v1.x is the first stable release line.
The on-disk format is frozen for v1.x; every patch and minor
release is a drop-in upgrade from any prior v1.x. New
features arrive as minor bumps (1.1, 1.2, …) without breaking
existing code. Breaking changes require a 2.0. See
[`docs/STABILITY-1.0.md`](docs/STABILITY-1.0.md) for the full
SemVer + MSRV + deprecation policy.

## Installation

```toml
[dependencies]
emdb = "1.1"

# All optional features
emdb = { version = "1.1", features = ["ttl", "nested", "encrypt", "async"] }
```

MSRV: Rust 1.75.

## Documentation

- [API reference](docs/API.md) — every public method documented.
- [Architecture](docs/ARCHITECTURE.md) — storage substrate, index,
  read/write paths, crash recovery, compaction.
- [Performance](docs/PERFORMANCE.md) — per-op cost model + tuning.
- [Platform notes](docs/PLATFORM-NOTES.md) — Linux / Windows / macOS
  specifics.
- [Examples guide](docs/EXAMPLES.md) — when to reach for which API.
- [Stability commitment](docs/STABILITY-1.0.md) — the 1.x SemVer
  + MSRV contract.
- [Benchmark guide](docs/BENCH.md) — running the bench harnesses.
- [API docs on docs.rs](https://docs.rs/emdb).
- Runnable examples under [`examples/`](examples/).

## Quick start

```rust
use emdb::Emdb;

let db = Emdb::open_in_memory();
db.insert("name", "emdb")?;
assert_eq!(db.get("name")?, Some(b"emdb".to_vec()));
# Ok::<(), emdb::Error>(())
```

## Persistence

```rust
use emdb::Emdb;

let path = std::env::temp_dir().join("app.emdb");

{
    let db = Emdb::open(&path)?;
    db.insert("user:1", "james")?;
    db.flush()?;
}

let reopened = Emdb::open(&path)?;
assert_eq!(reopened.get("user:1")?, Some(b"james".to_vec()));
# let _cleanup = std::fs::remove_file(path);
# Ok::<(), emdb::Error>(())
```

`flush()` durably writes the record bytes; it does not rewrite the
file header. The header carries a `tail_hint` that lets the next
open skip past the bulk of the log instead of scanning from byte
4096. Call `checkpoint()` at quiescent points (after a bulk load,
on graceful shutdown) to update that hint and pay one extra fsync
in exchange for fast reopens. The drop of the last handle attempts
a checkpoint as a backstop; explicit calls are recommended for
long-lived processes that care about reopen latency.

## Storage path resolution

`Emdb::open(path)` is the simplest entry point. For library / app
authors who want platform-aware path resolution, set both `app_name`
and `database_name` so your project gets a clearly-scoped subdirectory
under the platform data root.

```rust
use emdb::Emdb;

// Resolves to:
//   Linux:   $XDG_DATA_HOME/myapp-kv/sessions.emdb
//   macOS:   ~/Library/Application Support/myapp-kv/sessions.emdb
//   Windows: %LOCALAPPDATA%\myapp-kv\sessions.emdb
let db = Emdb::builder()
    .app_name("myapp-kv")
    .database_name("sessions.emdb")
    .build()?;
# Ok::<(), emdb::Error>(())
```

| builder method        | default if unset      | notes                                            |
|-----------------------|-----------------------|--------------------------------------------------|
| `app_name(name)`      | `"emdb"`              | Single folder name under the platform data root. |
| `database_name(name)` | `"emdb-default.emdb"` | Bare filename; no extension auto-added.          |
| `data_root(path)`     | platform default      | Escape hatch for tests / containers / sandboxes. |

`app_name` is a single folder name by design — path separators (`/`,
`\`), `..` components, and the empty string are rejected at build time.
Mixing `path()` with any of the OS-resolution methods returns
`Error::InvalidConfig`.

## Bulk loading

For high-volume inserts, prefer `insert_many` — it packs every record
into a single buffer and does one `pwrite`, which is the path that beats
redb 2.4× in the bench above.

```rust
use emdb::Emdb;

let db = Emdb::open_in_memory();
let items: Vec<(String, String)> = (0..1000)
    .map(|i| (format!("k{i}"), format!("v{i}")))
    .collect();
db.insert_many(items.iter().map(|(k, v)| (k.as_str(), v.as_str())))?;
db.flush()?;
# Ok::<(), emdb::Error>(())
```

## Transactions

```rust
use emdb::Emdb;

let db = Emdb::open_in_memory();
db.transaction(|tx| {
    tx.insert("user:1", "james")?;
    tx.insert("user:2", "alex")?;
    Ok(())
})?;

assert_eq!(db.get("user:1")?, Some(b"james".to_vec()));
# Ok::<(), emdb::Error>(())
```

Transactions buffer writes and commit them as one bulk insert on
success. `Err` from the closure drops the buffered writes — nothing
hits disk.

```rust
use emdb::{Emdb, Error};

let db = Emdb::open_in_memory();
let failed = db.transaction::<_, ()>(|tx| {
    tx.insert("temp", "value")?;
    Err(Error::InvalidConfig("rollback"))
});

assert!(failed.is_err());
assert_eq!(db.get("temp")?, None);
# Ok::<(), emdb::Error>(())
```

### Durability model

Each record is framed with a CRC32. On crash recovery the engine walks
records from `header.tail_hint` and treats the first bad CRC as the
truncation point. Per-record atomicity is guaranteed; **batch
atomicity across a transaction is not** — a crash mid-commit leaves a
prefix of the batch durable. Callers that need true all-or-nothing
across N records must layer that on top.

## Compaction

The append-only log accumulates tombstoned and superseded records over
time. `Emdb::compact()` rewrites the live records into a sibling file,
truncates to logical size, and atomically swaps it in.

```rust
use emdb::Emdb;

let path = std::env::temp_dir().join("compact.emdb");
let db = Emdb::open(&path)?;
db.insert("k", "v")?;
db.remove("k")?;            // tombstone added to log
db.compact()?;              // log now holds only the live records
db.flush()?;
# let _cleanup = std::fs::remove_file(&path);
# let _cleanup2 = std::fs::remove_file(format!("{}.lock", path.display()));
# Ok::<(), emdb::Error>(())
```

Compaction is a heavier operation than `flush` — call it on maintenance
windows, not on every write. Existing readers holding `Arc<Mmap>`
snapshots from before the compaction continue reading from the old
inode until they release; new reads see the compacted layout.

## Range scans

emdb's primary index is a sharded hash, so unsorted iteration is the
default. To support range / prefix queries, opt in at open time with
`EmdbBuilder::enable_range_scans(true)`. The engine maintains a
parallel lock-free `crossbeam_skiplist::SkipMap<Vec<u8>, u64>`
secondary index per namespace; range queries scan the skiplist and
resolve values through the mmap. Inserts and range iteration are
concurrent-safe without a global lock.

```rust
use emdb::Emdb;

let db = Emdb::builder()
    .enable_range_scans(true)
    .build()?;

db.insert("user:001", "alice")?;
db.insert("user:002", "bob")?;
db.insert("session:abc", "token")?;

// Half-open range: ["user:", "user;").
let users = db.range(b"user:".to_vec()..b"user;".to_vec())?;
assert_eq!(users.len(), 2);
assert_eq!(users[0].0, b"user:001");
assert_eq!(users[1].0, b"user:002");

// Prefix shorthand: builds the half-open `[prefix, prefix++)` range.
let same = db.range_prefix(b"user:")?;
assert_eq!(users.len(), same.len());
# Ok::<(), emdb::Error>(())
```

Cost: one `Vec<u8>` clone of the key per insert plus the skiplist
node overhead — roughly doubles in-memory index size for a typical
workload. Calling `db.range(...)` without enabling this at open time
returns `Error::InvalidConfig`.

`Namespace::range` and `Namespace::range_prefix` give the same view
scoped to a named namespace.

## Cargo features

- `ttl` *(default)* — per-record expiration and `default_ttl`.
- `nested` — dotted-prefix group operations and `Focus` handles.
- `encrypt` — AES-256-GCM + ChaCha20-Poly1305 at-rest encryption with
  raw-key or Argon2id-derived passphrase. Pulls in `aes-gcm`,
  `chacha20poly1305`, `argon2`, `rand_core`.
- `async` — `AsyncEmdb` / `AsyncNamespace` wrappers via tokio's
  `spawn_blocking`, plus streaming-iterator variants
  (`iter_stream`, `keys_stream`, `range_stream`, …) backed by a
  bounded `tokio::sync::mpsc` channel. Pulls in `tokio`
  (`rt` + `rt-multi-thread` + `macros` + `sync`) and `tokio-stream`.
- `bench-compare` — pulls in `redb` and `sled` for the comparative
  bench (dev-only; not for production builds).
- `bench-rocksdb` / `bench-redis` — additional comparative bench peers.

## Concurrency

`Emdb` is `Send + Sync` and cheap to clone — clones share the same
underlying engine via `Arc`. Pass clones across threads instead of
synchronising access to a single handle.

**Reads scale.** A 64-shard sharded `parking_lot::RwLock<HashMap>`
primary index plus zero-copy slices from a shared `Arc<Mmap>` keep
the hot path contention-free: the comparative bench above hits
7.66 M reads/sec aggregate at 8 threads on a 4-core consumer box.

**Writes scale too.** There is no writer mutex on the hot append
path — `fsys::JournalHandle` reserves the write slot via a single
atomic `fetch_add` on the next-LSN counter, and concurrent appenders
issue independent `pwrite`s to their reserved byte ranges. Producers
on N threads do not serialise on a global writer lock. Group-commit
durability is handled by fsys's leader/follower fsync coordinator,
so multiple concurrent `flush()` calls coalesce into one
`fdatasync`. High-throughput producers should still batch through
`db.insert_many(...)` or `db.transaction(|tx| ...)`, which route
through fsys's vectored `append_batch` (one LSN reservation + one
`pwrite` for the whole batch) — strictly faster than N independent
appends.

```rust
use std::sync::Arc;
use std::thread;

use emdb::Emdb;

let db = Arc::new(Emdb::open_in_memory());
db.insert("counter", "0")?;

let mut workers = Vec::new();
for i in 0_u32..4 {
    let db = Arc::clone(&db);
    workers.push(thread::spawn(move || {
        let _ = db.insert(format!("k{i}"), format!("v{i}"));
    }));
}

for worker in workers {
    let _ = worker.join();
}

assert!(db.len()? >= 4);
# Ok::<(), emdb::Error>(())
```

## Performance tuning

The defaults are tuned for storage-engine workloads — emdb opens its
fsys handle with `tune_for(Workload::Database)` (8 MiB resident
buffer pool, 256-deep io_uring ring, 4 K-deep batch queue) and
applies `WriteLifetimeHint::Long` to the journal on Linux so the
SSD groups journal data into long-lived NAND blocks. Bulk inserts
and transactions route through fsys's vectored
`JournalHandle::append_batch`, which submits the whole batch as one
LSN reservation + one `pwrite` — strictly faster than calling
`append` in a tight loop. None of these require caller action.

Two opt-in knobs go past the defaults:

```rust
use emdb::{Emdb, FlushPolicy};

// Linux io_uring kernel-side SQPOLL submission polling. The kernel
// spawns a polling thread that drains the SQ without requiring
// `io_uring_enter` syscalls; idles after `idle_ms` of no submissions.
// Sustained-throughput WAL writers see measurable wins; bursty
// workloads pay for the polling thread and are better off without it.
// Linux-only. Falls back cleanly to non-SQPOLL on EPERM / unsupported
// kernels — same durability contract, slower path.
let db = Emdb::builder()
    .iouring_sqpoll(50)              // idle window in milliseconds
    .flush_policy(FlushPolicy::Group) // pairs well with group-commit
    .build()?;
# Ok::<(), emdb::Error>(())
```

`FlushPolicy::Group` enables the group-commit coordinator so
concurrent `flush()` calls share one `fdatasync`. The default
`OnEachFlush` is the right choice for single-writer workloads or
when the application already batches durability.

## TTL example

```rust
# #[cfg(feature = "ttl")]
# {
use std::time::Duration;

use emdb::{Emdb, Ttl};

let db = Emdb::builder()
    .default_ttl(Duration::from_secs(30))
    .build()?;
db.insert_with_ttl("session", "token", Ttl::Default)?;
assert!(db.ttl("session")?.is_some());
# }
# Ok::<(), emdb::Error>(())
```

## Nested example

```rust
# #[cfg(feature = "nested")]
# {
use emdb::Emdb;

let db = Emdb::open_in_memory();
let product = db.focus("product");
product.set("name", "phone")?;
product.set("price", "799")?;

assert_eq!(product.get("name")?, Some(b"phone".to_vec()));
assert_eq!(db.group("product")?.count(), 2);
# }
# Ok::<(), emdb::Error>(())
```

## Encryption

```rust
# #[cfg(feature = "encrypt")]
# {
use emdb::Emdb;

let path = std::env::temp_dir().join("encrypted.emdb");
let _ = std::fs::remove_file(&path);
let _ = std::fs::remove_file(format!("{}.lock", path.display()));

let db = Emdb::builder()
    .path(path.clone())
    .encryption_passphrase("correct horse battery staple")
    .build()?;
db.insert("k", "v")?;
db.flush()?;
drop(db);

let reopened = Emdb::builder()
    .path(path.clone())
    .encryption_passphrase("correct horse battery staple")
    .build()?;
assert_eq!(reopened.get("k")?, Some(b"v".to_vec()));

# drop(reopened);
# let _ = std::fs::remove_file(&path);
# let _ = std::fs::remove_file(format!("{}.lock", path.display()));
# }
# Ok::<(), emdb::Error>(())
```

The cipher is creation-time-fixed and stored in the header — reopens
auto-dispatch. Wrong passphrase surfaces as
`Error::EncryptionKeyMismatch` from a verification block check, not
from a corrupted-data read. Three offline admin functions
(`Emdb::enable_encryption`, `disable_encryption`, `rotate_encryption_key`)
let you toggle encryption or rotate keys on an existing file via
atomic rewrite-then-rename, leaving an `.encbak` backup.

## Goals

- **Embedded-first** — runs in-process; no separate server, no network.
- **High performance** — zero-copy reads, allocation-free hot paths,
  cache-friendly layout, batched writes amortise lock and syscall costs.
- **Safe** — strict `clippy` profile, no `unwrap` in library code,
  every `unsafe` block documented with its invariant.
- **Small footprint** — minimal dependency graph, fast compile times.
- **Portable** — Linux, macOS, Windows on x86_64 and ARM64.

## Non-goals

- Client/server operation (use a dedicated DBMS for that).
- SQL.
- Distributed replication.

## Benchmarking

emdb ships Criterion benches. The comparative bench can include `redb`,
`sled`, optionally RocksDB, and optionally Redis.

- Core: [benches/kv.rs](benches/kv.rs)
- Comparative: [benches/comparative.rs](benches/comparative.rs)

```powershell
# Just emdb
cargo bench --bench kv --features ttl

# emdb vs sled vs redb
cargo bench --bench comparative --features ttl,bench-compare

# Add RocksDB
cargo bench --bench comparative --features ttl,bench-compare,bench-rocksdb

# Add Redis (set EMDB_REDIS_URL first)
$env:EMDB_REDIS_URL = "redis://127.0.0.1/"
cargo bench --bench comparative --features ttl,bench-compare,bench-redis
```

Full bench workflow and tuning notes: [docs/BENCH.md](docs/BENCH.md).

## Related projects

`emdb` is the Rust implementation. Implementations in other languages
(Go, C, etc.) are planned and will live under their own repositories.

## License

Licensed under the [Apache License, Version 2.0](./LICENSE)



<!-- COPYRIGHT
---------------------------------->
<div align="center">
  <br>
  <h2></h2>
  Copyright &copy; 2026 James Gober.
</div>