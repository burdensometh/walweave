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

`put-file --socket PATH KEY_HEX FILE` sends a local value file. `get-file --socket PATH KEY_HEX FILE [view] [--replace]` writes a confirmed value using a temporary file and atomic publication. `batch-file --socket PATH MANIFEST` accepts UTF-8 lines of `PUT KEY_HEX VALUE_PATH` or `DELETE KEY_HEX`. Paths resolve relative to the manifest, and blank lines and lines starting with `#` are ignored. Each manifest is one atomic commit.

## On-disk behavior

- `values/*.vlog` stores physical payload frames owned by a key and logical version. Reads validate segment identity, reference offset, size, owner, version and frame checksum. Sealed files are never appended to.
- `journal.wal` assigns each user commit or physical relocation a transaction ID. A commit syncs the affected values, syncs its journal frame, publishes its metadata, then replies. A dropped connection around sync leaves an uncertain client outcome. An incomplete trailing frame is removed on operational reopen. A complete frame with a bad checksum is rejected.
- `index/*.sst` contains immutable sorted version runs. `index/CURRENT` records the ordered runs and the covered journal watermark. Reopen loads the runs, replays later frames and verifies the resulting references. Compaction retains current versions and any older versions selected by open snapshots. History is limited to retained versions.
- Cleaning first publishes a compacted index. Segments with historical versions in that checkpoint remain pinned. For a selected segment, the store copies still-referenced records, syncs their new segment, commits the relocation, and then removes the old segment. Readers keep a guard from reference lookup through physical read. `CLEAN` reports actual file bytes removed and bytes moved. Durability is scoped to a single filesystem and the OS sync contract.

## Offline operations

Stop the writer before using `audit`, `trace`, `salvage`, or `backup`. These commands take a shared directory lock and open store data read-only.

```sh
"$ww" audit --db store-work/db --journal-frames 8 --output tsv
"$ww" trace --db store-work/db 61 --limit 60
"$ww" salvage --db store-work/db --all
"$ww" salvage --db store-work/db --key 61 --output tsv
"$ww" backup --db store-work/db --archive store-work/database.wwb
"$ww" restore --archive store-work/database.wwb --db store-work/restored
```

Audit compares on-disk files with the reconstructed index and reports read ownership, unindexed physical records, retained files, and incomplete tails. Its exit code is nonzero for invalid findings. Trace lists the immutable run and journal uses of one key and whether each stored reference is still authoritative, historical, or invalid. Backups contain the current catalog, its runs, the journal and value files. Restore validates the archive and its staged database before moving the staged directory into a fresh destination. Use an archive outside the database directory and a destination parent managed by the store operator.

### Salvage: reading a store with a damaged value record

Operational startup verifies every committed reference and refuses to open when even one value frame is damaged, by design. `salvage` is the explicit read-only data extraction entry point for that situation. It reconstructs the same logical index (catalog runs plus journal replay) but never aborts on a single bad value: each key is probed independently and one unreadable record does not stop the remaining keys.

Salvage opens every file read-only, takes the shared directory lock, never truncates a journal tail, and creates, removes or rewrites no file. A torn journal tail is therefore left exactly where it is. Reconstructing the logical index still needs sound catalog and journal metadata; corruption there rejects the salvage open just as it does for `audit`.

- `salvage --db DIR --key KEY_HEX` reports one key. `salvage --db DIR --all` scans every key in byte order, tombstones included, and prints aggregate counts. `--output text` (default) or `tsv` selects the wire style.
- Each entry carries a status, the committed version and physical reference (`segment:offset:size:checksum`), and for healthy keys the verified payload bytes.
- Physical failures stay classified so a missing file is never confused with an identity problem:
  - `healthy` — frame checksum, owner key, version and payload size all match the committed reference;
  - `deleted` — the newest committed version is a tombstone;
  - `absent` — the key has no committed version;
  - `missing-file` — the segment file named by the reference does not exist;
  - `identity-mismatch` — a frame exists and its checksum validates, but its owner, version or size disagrees with the committed reference;
  - `unreadable` — the segment header, frame truncation, frame checksum or record encoding prevents decoding.
- Salvage exits successfully as long as the store metadata opens; damaged value records are reported as classified entries, not as process failures. The regular `serve` open path is unchanged and still rejects a store whose committed references do not all verify.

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
