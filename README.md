# WalWeave

WalWeave is a single-node byte-key store with external value segments, a versioned LSM index, and a write-ahead journal. It is intended for local Unix processes. Keys and values are binary. Use a directory controlled by the store operator for the database and socket, and a local filesystem with atomic rename, working file locks, and directory sync.

## Start

Build with Rust 1.90 or later. Cargo needs no external crates.

```sh
cargo build --offline --locked --release
mkdir -m 700 store-work
./target/release/walweave serve --db store-work/db --socket store-work/ww.sock
```

From a second shell:

```sh
ww=./target/release/walweave
s=store-work/ww.sock
"$ww" call --socket "$s" BATCH 2 61 6f6c64 62 001122
"$ww" call --socket "$s" OPEN
"$ww" call --socket "$s" PUT 61 6e6577
"$ww" call --socket "$s" GET 61
"$ww" call --socket "$s" GET 61 1
"$ww" call --socket "$s" FLUSH
"$ww" call --socket "$s" VERIFY
```

The first write gives sequence 1 to both keys. The second write gives sequence 2 to key `61`. The argument `1` in the second `GET` is the token returned by `OPEN`. Tokens are usable across connections for the life of the running server. Holders close their tokens explicitly.

## Socket protocol

Send one ASCII command terminated by LF. Each command returns a single LF-terminated `OK ...` or `ERR code message` line. `pipe` reads and writes this protocol using stdin and stdout. The socket accepts independent clients through a bounded worker pool. Idle sessions time out. Keys use hex and must be 1–512 bytes. A value may be empty and is spelled `_` on the wire. Values are limited to 8 MiB, batches to 32 MiB including key bytes and at most 1,024 distinct keys.

| Command | Result |
|---|---|
| `PING` | PID of the currently serving process |
| `PUT key value`, `DELETE key` | Commit sequence |
| `BATCH n key value ...` | One sequence for the whole batch. A value of `-` denotes a deletion |
| `INGEST n key value ...` | One atomic bulk load for the whole batch; keys must be strictly ascending |
| `INGEST-OPEN`, `INGEST-ADD token n key value ...`, `INGEST-COMMIT token`, `INGEST-ABORT token` | Stream one bulk load larger than one line in ascending chunks |
| `GET key [view]` | `VALUE version bytes`, `DELETED version`, or `ABSENT` |
| `MULTIGET n key... [view]` | One sequence and ordered results. Each result is `-`, `d:version`, or `v:version:bytes` |
| `SCAN start end n [view]` | Live keys in byte order, inclusive start and exclusive end. Use `*` on either side for an open bound |
| `HISTORY key n [view]` | Retained versions in descending sequence order with value references or tombstones |
| `OPEN`, `CLOSE token`, `SNAPSHOTS` | Create, release or list live read points |
| `FLUSH`, `COMPACT` | Publish a delta run or merge retained rows into one immutable run |
| `ROTATE` | Start a new active value segment |
| `PLAN`, `CLEAN n` | Estimate per-segment space or clean up to `n` eligible sealed segments |
| `STATS`, `RUNS`, `SEGMENTS` | Counters, immutable runs and value files |
| `SEGMENT id offset n` | Physical frame metadata at or after an inclusive offset |
| `VERIFY` | Read every indexed value and check its physical owner and payload checksum |

A view is `latest` (default) or an active read token. Scan and multi-get return at most 16 MiB of decoded value bytes, plus bounded metadata. `SCAN` entries have the form `key:version:bytes`. `HISTORY` entries have the form `version:segment:offset:length:checksum` or `version:-`. `PLAN` segment entries have the form `id:physical:referenced:pinned:reclaimable:references:active`, in segment order.

`ingest-file --socket PATH MANIFEST_PATH` streams one manifest as a single bulk load, sending it to the server in ascending chunks so a manifest larger than one protocol line can still commit atomically.

`put-file --socket PATH KEY_HEX FILE` sends a local value file. `get-file --socket PATH KEY_HEX FILE [view] [--replace]` writes a confirmed value using a temporary file and atomic publication. `batch-file --socket PATH MANIFEST` accepts UTF-8 lines of `PUT KEY_HEX VALUE_PATH` or `DELETE KEY_HEX`. Paths resolve relative to the manifest, and blank lines and lines starting with `#` are ignored. Each manifest is one atomic commit.

## On-disk behavior

- `values/*.vlog` stores physical payload frames owned by a key and logical version. Reads validate segment identity, reference offset, size, owner, version and frame checksum. Sealed files are never appended to.
- `journal.wal` assigns each user commit or physical relocation a transaction ID. A commit syncs the affected values, syncs its journal frame, publishes its metadata, then replies. A dropped connection around sync leaves an uncertain client outcome. An incomplete trailing frame is removed on operational reopen. A complete frame with a bad checksum is rejected.
- A bulk load (`INGEST`, `INGEST-ADD`/`INGEST-COMMIT`) stages its values first (in `staging/*.stage`), then appends them, syncs the value files, and journals the whole batch as one transaction at one sequence. Readers therefore see either every key or none of them. A load rejects keys that are not strictly ascending, a duplicate key, or a record that does not fit its limits, and leaves nothing behind. Begin time is the sequence `INGEST-OPEN` reports. If an ordinary write commits a newer version of any loaded key after the load began, `INGEST-COMMIT` fails with a conflict and discards the whole load; writes to other keys do not interfere. Values staged by a load interrupted before its journal frame are discarded on reopen (and the load is absent), while a load that reached the journal is replayed whole.
- `index/*.sst` contains immutable sorted version runs. `index/CURRENT` records the ordered runs and the covered journal watermark. Reopen loads the runs, replays later frames and verifies the resulting references. Compaction retains current versions and any older versions selected by open snapshots. History is limited to retained versions.
- Cleaning first publishes a compacted index. Segments with historical versions in that checkpoint remain pinned. For a selected segment, the store copies still-referenced records, syncs their new segment, commits the relocation, and then removes the old segment. Readers keep a guard from reference lookup through physical read. `CLEAN` reports actual file bytes removed and bytes moved. Durability is scoped to a single filesystem and the OS sync contract.

## Offline operations

Stop the writer before using `audit`, `trace`, or `backup`. These commands take a shared directory lock and open store data read-only.

```sh
"$ww" audit --db store-work/db --journal-frames 8 --output tsv
"$ww" trace --db store-work/db 61 --limit 60
"$ww" backup --db store-work/db --archive store-work/database.wwb
"$ww" restore --archive store-work/database.wwb --db store-work/restored
```

Audit compares on-disk files with the reconstructed index and reports read ownership, unindexed physical records, retained files, and incomplete tails. Its exit code is nonzero for invalid findings. Trace lists the immutable run and journal uses of one key and whether each stored reference is still authoritative, historical, or invalid. Backups contain the current catalog, its runs, the journal and value files. Restore validates the archive and its staged database before moving the staged directory into a fresh destination. Use an archive outside the database directory and a destination parent managed by the store operator.

## Crash rehearsal and testing

`walweave boundaries` lists the persisted-operation labels. For an isolated rehearsal, pass `serve --stop-at PHASE`, send the corresponding operation, and check exit status 86. Start the regular server on the same store and socket to inspect the durable result. This control exercises process exit with real files and sync calls. A rehearsal does not simulate storage hardware dropping acknowledged writes.

```sh
cargo test --offline --locked
cargo build --release --offline --locked
python3 -B scripts/smoke.py --binary target/release/walweave
```

A release image can be built with `docker build -t walweave:local .`. Override `RUST_IMAGE` and `RUNTIME_IMAGE` with frozen tags or digests. A single service instance holds the directory lock. It has no database dependency and can run with Docker networking disabled. Example invocation:

```sh
docker run --rm --network none --cpus 2 --memory 1g \
  -v "$PWD/store-work":/data walweave:local
```
