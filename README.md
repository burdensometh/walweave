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
| `FOLLOW ...` | Resumable ordered commit feed with acknowledgement pins and explicit gap errors (see [Follow feed](#follow-feed-resumable-commit-replay)) |

A view is `latest` (default) or an active read token. Scan and multi-get return at most 16 MiB of decoded value bytes, plus bounded metadata. `SCAN` entries have the form `key:version:bytes`. `HISTORY` entries have the form `version:segment:offset:length:checksum` or `version:-`. `PLAN` segment entries have the form `id:physical:referenced:pinned:reclaimable:references:active`, in segment order.

`put-file --socket PATH KEY_HEX FILE` sends a local value file. `get-file --socket PATH KEY_HEX FILE [view] [--replace]` writes a confirmed value using a temporary file and atomic publication. `batch-file --socket PATH MANIFEST` accepts UTF-8 lines of `PUT KEY_HEX VALUE_PATH` or `DELETE KEY_HEX`. Paths resolve relative to the manifest, and blank lines and lines starting with `#` are ignored. Each manifest is one atomic commit.

## Follow feed (resumable commit replay)

A consumer synchronizing another WalWeave store reads user commits in dense commit-sequence order. Each commit is one atomic `BATCH`-equivalent event: the reply lists every write with its original bytes and every deletion, so a consumer never sees a partial batch.

Two cursor styles are supported.

**Token leases (recommended for a disconnecting consumer).** Tokens are connection-independent and live for the life of the running server, exactly like `OPEN` snapshot tokens:

```sh
"$ww" call --socket "$s" FOLLOW OPEN 0                 # OK FOLLOW OPEN 1 0 12
"$ww" call --socket "$s" FOLLOW NEXT 1                  # OK FOLLOW COMMIT 1 2 61 <hex> 62 -
"$ww" call --socket "$s" FOLLOW ACK 1 1                # OK FOLLOW ACK 1 1
"$ww" call --socket "$s" FOLLOW NEXT 1 8              # OK FOLLOW PAGE n cursor head ...
"$ww" call --socket "$s" FOLLOW LIST                   # OK FOLLOW LIST 1 1:1:1
"$ww" call --socket "$s" FOLLOW STATUS                # OK FOLLOW STATUS sequence=12 leases=1
"$ww" call --socket "$s" FOLLOW CLOSE 1
```

- `FOLLOW OPEN [cursor] [name]` creates a lease positioned at the last acknowledged sequence (default `0`). A stable `name` resumes the same server-side lease when opened again. The reply is `OK FOLLOW OPEN token cursor head [name]`.
- `FOLLOW NEXT token [limit]` returns the next commit after the lease's acknowledged cursor. With the default limit of one the reply is `OK FOLLOW COMMIT sequence count key value ...`, using the same change encoding as `BATCH` (`KEY_HEX VALUE_HEX`, `KEY_HEX _` for an empty value, `KEY_HEX -` for a deletion). With a larger limit it returns `OK FOLLOW PAGE commits cursor head` followed by per-commit `sequence count` frames (at most 64 commits / 16 MiB of decoded values per page; a single commit is always served whole). `OK FOLLOW EMPTY token cursor head` means the cursor is at the current head.
- A fetch does **not** advance the cursor. After durably processing the event the consumer sends `FOLLOW ACK token [sequence]` (without a sequence it acknowledges the last delivered commit). If the connection drops after a reply but before the ACK, reconnecting with the same token and calling `FOLLOW NEXT` redelivers the first unacknowledged commit: at-least-once delivery in strict commit order.
- `FOLLOW CLOSE token` releases the lease. `FOLLOW LIST` prints `token:cursor:delivered` entries (with `:name` for named leases); `FOLLOW STATUS` prints the head sequence and lease count.

**Cursor-only form.** `FOLLOW <cursor>` (a bare decimal sequence) returns the single commit immediately after the cursor with the same `COMMIT` encoding, or `OK FOLLOW UPTO_DATE cursor head` when caught up. The cursor is the consumer's checkpoint, so this form checkpoints an implicit `default` follow cursor (the high-water mark of cursors presented) and participates in the same retention pinning. It is the simplest wire-level loop: persist the returned commit sequence, reconnect, and ask for `FOLLOW <sequence>`.

**Retention and the gap rule.** A follow cursor `C` pins every version produced by commits with sequence greater than `C` during compaction: `COMPACT` and the compaction inside `CLEAN` retain those versions, and `PLAN`/`CLEAN` account their physical bytes as pinned, so segments holding unacknowledged commit bytes are not removed (and referenced records that do move are relocated with verified identity and the index is updated). Physical follow reads hold the same segment-file guard as point reads. Consequently the exact bytes of an unacknowledged commit remain available even after later commits overwrite the same keys and cleaning reclaims other segments; relocation preserves size and checksum and the follow reader resolves the current owner.

If a requested cursor is outside the retained range — its commit frame or its value owner was already reclaimed with no pin covering it — the server replies one line `ERR gap <message>` (protocol code `gap`). The feed never skips the missing commit and never jumps to the latest sequence; the consumer must resynchronize from a snapshot, backup, or fresh baseline. Library users receive `walweave::Error::Gap` with `code() == "gap"`.

**Reference CLI.** `walweave follow` is a resumable consumer over the same protocol:

```sh
"$ww" follow --socket "$s" --cursor store-work/follow.cursor --once
"$ww" follow --socket "$s" --cursor store-work/follow.cursor --max-commits 100 --poll-ms 200
"$ww" follow --socket "$s" --from 0 --name warehouse-sync --format wire
```

Without `--once` it polls the head and streams forever; `--once` fetches and acknowledges one commit (or exits quietly at the head), and `--max-commits N` stops after N commits. The cursor file stores the last acknowledged sequence and is replaced atomically after each ACK. Default output is TSV, one row per mutation: `event\tsequence\tP|D\tKEY_HEX\tPAYLOAD`, where `PAYLOAD` is the value hex, `-` for a deletion, and empty for a zero-length put. `--format wire` prints the raw protocol reply. A `gap` reply terminates the command with a nonzero exit status.

The library API is available as `walweave::follow::{FollowEvent, FollowPage, FollowLeaseInfo}` and `Engine::follow_open / follow_next / follow_ack / follow_close / follow_list / follow_status / follow_cursor / follow_after`.

## On-disk behavior

- `values/*.vlog` stores physical payload frames owned by a key and logical version. Reads validate segment identity, reference offset, size, owner, version and frame checksum. Sealed files are never appended to.
- `journal.wal` assigns each user commit or physical relocation a transaction ID. A commit syncs the affected values, syncs its journal frame, publishes its metadata, then replies. A dropped connection around sync leaves an uncertain client outcome. An incomplete trailing frame is removed on operational reopen. A complete frame with a bad checksum is rejected.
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
python3 -B scripts/follow_smoke.py --binary target/release/walweave
```

`scripts/follow_smoke.py` drives the socket protocol over fresh connections (real reconnects), verifies ordered batch replay with writes and deletes, the pin-until-ack guarantee through overwrite/compaction/cleaning, the explicit `ERR gap` result past retention, and the `walweave follow` cursor-file CLI.

A release image can be built with `docker build -t walweave:local .`. Override `RUST_IMAGE` and `RUNTIME_IMAGE` with frozen tags or digests. A single service instance holds the directory lock. It has no database dependency and can run with Docker networking disabled. Example invocation:

```sh
docker run --rm --network none --cpus 2 --memory 1g \
  -v "$PWD/store-work":/data walweave:local
```
