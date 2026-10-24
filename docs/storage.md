# Storage

The engine keeps its own storage (`pkg/store`), split the way Teranode splits
its stores: an **index** of outpoints (small, hot, updated on spend) and a
**blob** store of BEEF bytes (large, written once per transaction, read on
lookup, unlinked by retention), each behind a URL.

| URL | Backend | Use |
| --- | --- | --- |
| `pebble:///scratch/overlay-engine/index` | Pebble v2 (CockroachDB's LSM), in process | Default index |
| `sqlite:///scratch/overlay-engine/index.db` | modernc.org/sqlite, WAL, `synchronous=NORMAL`, rowid tables | Alternative index: any sqlite3 client can read it |
| `file:///scratch/overlay-engine/blobs` | One file per transaction | Blobs |

The store implements the engine's plain `Storage` interface and nothing more:
the engine runs its ordinary admission path, so a duplicate answers empty
arrays for the topic exactly as the TypeScript host does. Upstream's
`pkg/storage/mongodb` stays in the fork, unused.

## What is stored

Per output row (keyed `topic, txid, vout`): spent and the spending txid, a
score (microseconds since the epoch, monotonic within a process: the GASP
paging order, [catch-up.md](catch-up.md)), block height, block index, the merkle root its proof computes
to, the merkle state (unmined, validated, invalidated), the outpoints it
consumed and the outputs that consumed it, ancillary txids. Secondary
orderings: `(topic, spent, score)` for `FindUTXOsForTopic`, `txid`,
`(topic, merkle state)`, `(topic, block height)`.

Per transaction: whether the blob is held and its size, whether every row is
spent, and, once the engine has removed its rows, the height they were proven
at and the chain height at removal (both for retention). Plus the applied
markers `(txid, topic)`, GASP interactions, and a scope record (network and
genesis hash). **An index created for another genesis refuses to open**: a
lab genesis reset means a fresh store, never a mixed one.

Blobs: `<root>/ab/cd/<txid>.beef`, the txid in display hex, Atomic BEEF of
the transaction, written to a temporary name in the same directory and
renamed into place. One blob per txid whatever the topics.

## Write order and durability

The blob is written **before** the index rows of an admission, so a crash
never leaves a row without its bytes (the converse, a blob without rows, is
harmless: `store check` lists it as unreferenced). Durability is a policy:

- Pebble: the write-ahead log is synced every `OVERLAY_STORE_WAL_SYNC_MS`
  (default 100 ms; 0 syncs every batch). A process crash loses nothing (the
  page cache survives); a power loss loses at most the window. That loss is
  recovered by catch-up from the peer hosts (GASP, ruling R-j;
  [catch-up.md](catch-up.md)): the restarted host pulls once at start and
  every `OVERLAY_GASP_INTERVAL_SECONDS` after, so an object lost in the
  window is back within one interval of the restart. Not on the replay-only
  topics (bsecret, bstore, borg, bchat), whose applications forbid an
  unordered sync: there it stays missing until the application's replay. The
  WAL is one log, so a pull's cursor written after an admission is never kept
  when the admission is lost. The edge's retry cache repairs multicast loss
  before delivery, not after it. On this hardware an fsync is about 1.5 ms, so
  syncing every batch caps one writer near 600 admissions/s.
- SQLite: WAL with `synchronous=NORMAL`: durable at commit to the OS, fsync at
  checkpoint; the same bound.
- Blobs: `OVERLAY_STORE_BLOB_FSYNC=true` fsyncs each file before its rename
  (the same 1.5 ms); off by default under the same reasoning.
- Module state: bstore's and bsecret's rows journals (in `BSTORE_STATE_DIR`,
  `BSECRET_STATE_DIR`) keep the same bound. Each line is written before the
  admission completes and the lines of a window are fsynced together by a
  timer, off the lookup service's lock (`BSTORE_JOURNAL_SYNC_MS`,
  `BSECRET_JOURNAL_SYNC_MS`, default 100 ms; 0 syncs each line under the
  lock, one fsync per mined bstore object). The engine starts a module's
  background work on a context that never ends, so at exit the last
  window's lines are left in the page cache: written, not lost to a process
  exit, only to a power loss.

## Packed blobs (design, not built)

One file per transaction is now the largest storage cost on the admission
path and on disk. Measured (lane L11, 2026-10-24, overlay-engine v0.10.0,
lab-3 scratch engine and lab-2..4): the `payload` stage, `fileBlobs.Put`
(create a temporary file, write, chmod, rename into a two-level shard
directory), is 0.10 to 0.13 ms of the 0.38 to 0.46 ms an anytx object costs
the engine once the scripts are the bridge's, a quarter of it; on disk the
lab hosts hold 1.0 to 1.3 million blob files in 4.1 to 5.4 GB, about 4 KB a
blob for 1.1 to 2.3 KB of bytes (a block per file plus the 65,536 shard
directories). Retention is off in the lab, so blobs of transactions whose
rows were dropped (step-load residue, dropped topics) stay for good.

The design that removes both, behind the same `Blobs` interface and a new
URL scheme (`pack:///dir`), so a host switches by configuration and the
file store stays the default until it has run on the lab:

- **Segments.** Blobs are appended to the active segment file
  (`dir/segments/<seq>.seg`, rotated at 256 MiB), each record a small header
  (magic, txid, length, CRC32C) and the Atomic BEEF bytes. One write per blob
  under the segment's mutex, no file create, no rename, no directory entry.
  Sealed segments are immutable.
- **Locations.** txid to (segment, offset, length) in a Pebble instance of
  the pack's own (`dir/locs`), written with the same timer-synced WAL as the
  index; the pack's WAL is synced before the index's on each tick, so the
  blob-before-row order holds across a power loss as it does today. Reads are
  one Pebble get and one `pread` on a cached descriptor.
- **Recovery.** On open, the active segment is scanned from its last synced
  length; a record whose CRC fails truncates it there, and locations past the
  end are dropped (the object is missing, recovered from the plane or a peer,
  as a torn file is today).
- **Delete and gc.** `Delete` removes the location; the bytes become dead.
  A background pass (and `store gc` on a stopped engine) totals the live
  bytes per sealed segment from the locations, rewrites the live records of
  a segment below 50% live into the active segment, moves their locations,
  syncs, then unlinks the old segment. The same pass removes blobs no
  transaction row claims (unreferenced) and, with `-dropped`, blobs of
  transactions whose every row the engine or `drop-topic` removed (the
  step-load leftovers; retention covers them only with
  `OVERLAY_STORE_RETENTION_BLOCKS` set).
- **Snapshot.** A checkpoint of `locs`, hard links to the sealed segments and
  a copy of the active one up to its synced length.
- **Migration.** `store pack-blobs <from> <to>` on a stopped engine copies a
  file store into a pack; the host is then pointed at `pack://`.

Expected: `payload` from 0.10 to 0.13 ms to an append and a Pebble set (tens of
microseconds), and 2 to 3 times less disk. Effort: the pack, its recovery and
gc with tests, and the migration command; no change to the index or the
engine.

## Retention

`OVERLAY_STORE_RETENTION_BLOCKS=N` (default 0, off) runs a pass every
`OVERLAY_STORE_RETENTION_INTERVAL_SECONDS` that unlinks the blob of every
transaction that is spent and proven at least N blocks below the tip:

- rows still held (the topic manager retained the coins): every row spent and
  validated at a height no greater than tip - N;
- rows the engine removed (its ordinary path deletes a spent output's row
  unless the manager retains it): the removed rows were validated at such a
  height, or were removed when the chain was already at such a height.

Index rows are never removed by retention. An output whose blob is gone is
still found, still reports spent and its proof state, and answers a lookup
with BEEF without bytes, as upstream does for an absent blob. Metrics:
`overlay_go_store_retention_*` (docs/metrics.md).

## Reorg bookkeeping

A proof arriving through `HandleNewMerkleProof` rewrites the blob and records
the root and coordinates on the transaction's rows; the host's reconciler
re-reads the last `OVERLAY_RECONCILE_DEPTH` heights from the bridge's header
store on every new tip and calls `ReconcileMerkleRoot`, which marks rows at
that height validated (root matches) or invalidated (root differs). Unlike
the MongoDB store, these states now change.

## Backup and restore

A checkpoint is a consistent copy of the index (Pebble checkpoint with the
WAL flushed; SQLite `VACUUM INTO`) under `<dir>/index`, plus a hard-linked
snapshot of the blobs under `<dir>/blobs` (blobs are immutable once written;
a rewrite replaces the file, never its content, so links are safe).

- Running engine: `overlay-engine store checkpoint -engine http://127.0.0.1:8280 <name>`
  asks the engine (`POST /admin/checkpoint`, loopback callers only) to write
  `OVERLAY_STORE_BACKUP_DIR/<name>`. The lab role runs this from a daily timer
  and keeps the last seven.
- Stopped engine: `overlay-engine store checkpoint <dir>` opens the store
  directly (`-no-blobs` for the index alone).
- Restore: stop the engine, point `OVERLAY_STORE_INDEX` at `<dir>/index`
  (`<dir>/index/index.db` for SQLite) and `OVERLAY_STORE_BLOBS` at
  `<dir>/blobs`, or copy them into place, and start: the first catch-up pull
  brings what the peers admitted after the backup (the cursors are restored
  with it, so the pull starts where the backup's did), except on the
  replay-only topics.

## The store CLI

`overlay-engine store` reads `OVERLAY_STORE_INDEX` and `OVERLAY_STORE_BLOBS`
from the environment (`set -a; . /etc/overlay-engine.env`) or `-index` and
`-blobs`. A running engine holds the Pebble index locked; stop it first for
anything but a `-engine` checkpoint.

| Command | What |
| --- | --- |
| `stats` | Backend, scope, rows and unspent per topic, transactions and blobs held, retention candidates, applied markers, blob files and bytes |
| `get <txid.vout> [-beef]` | The row in every topic, the transaction's meta, the BEEF as hex |
| `scan <topic> [-since N] [-limit N] [-spent]` | Unspent (or spent) rows in score order; `-all` every row in key order |
| `check` | Index against blobs: a row whose blob is absent or whose transaction row is absent fails the check; an unreferenced blob is reported |
| `checkpoint <dir> [-engine URL] [-no-blobs]` | See above |
| `drop-topic <topic> -yes` | Forgets a topic: every row of it, spent or not, and every applied record, so that objects replayed through `/submit` are decided afresh. For handing a topic from one module to another (from anytx to the application's module, before the replay that levels the module's index); blobs, transaction meta and the topic's GASP cursors stay (catch-up.md, "Operating it"). Engine stopped |
