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
`pkg/storage/mongodb` is not built into this host.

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
markers `(txid, topic)` with the time each was written (from v0.12.0; the
anytx retention reads it), GASP interactions, and a scope record (network
and genesis hash). **An index created for another genesis refuses to open**: a
chain started again from a new genesis means a fresh store, never a mixed one.

Blobs: `<root>/ab/cd/<txid>.beef`, the txid in display hex, Atomic BEEF of
the transaction, written to a temporary name in the same directory and
renamed into place. One blob per txid whatever the topics.

## Write order and durability

The blob is written **before** the index rows of an admission, so a
process crash never leaves a row without its bytes (the converse, a blob
without rows, is harmless: `store check` lists it as unreferenced). A power
loss is different unless `OVERLAY_STORE_BLOB_FSYNC` is on: see "Power loss
and torn blobs" below. Durability is a policy:

- Pebble: the write-ahead log is synced every `OVERLAY_STORE_WAL_SYNC_MS`
  (default 100 ms; 0 syncs every batch). A process crash loses nothing (the
  page cache survives); a power loss loses at most the window. That loss is
  recovered by catch-up from the peer hosts (GASP;
  [catch-up.md](catch-up.md)): the restarted host pulls once at start and
  every `OVERLAY_GASP_INTERVAL_SECONDS` after, so an object lost in the
  window is back within one interval of the restart. Not on the replay-only
  topics, whose applications forbid an unordered sync: on those the module's
  ordered replay brings it back on the same schedule (each token with its
  parent; [catch-up.md](catch-up.md)). The
  WAL is one log, so a pull's cursor written after an admission is never kept
  when the admission is lost. The edge's retry cache repairs multicast loss
  before delivery, not after it. On a consumer NVMe an fsync is about 1.5 ms, so
  syncing every batch caps one writer near 600 admissions/s.
- SQLite: WAL with `synchronous=NORMAL`: durable at commit to the OS, fsync at
  checkpoint; the same bound.
- Blobs: `OVERLAY_STORE_BLOB_FSYNC=true` fsyncs each file before its rename
  (the same 1.5 ms); off by default under the same reasoning. Off, a power
  loss can leave torn blobs (next section).
- Module state: the modules' rows journals (bstore's, bsecret's, bbox's
  and borg's, each in its `<MODULE>_STATE_DIR`) keep the same bound.
  Each line is written before the
  admission completes and the lines of a window are fsynced together by a
  timer, off the lookup service's lock (`<MODULE>_JOURNAL_SYNC_MS`,
  default 100 ms; 0 syncs each line under the
  lock, one fsync per mined bstore object). The engine ends a module's
  background work when it stops and waits for it (at most 10 s,
  [modules.md](modules.md)), and the module flushes its journal as it ends;
  a process that is killed leaves the last window's lines in the page
  cache: written, not lost to a process exit, only to a power loss. A
  checkpoint copies these directories at the
  instant it copies the index ("Backup and restore").

## Power loss and torn blobs

With `OVERLAY_STORE_BLOB_FSYNC` off (the default), the order "blob before
rows" holds in the page cache, not on the disk. The index rows reach the
disk when the WAL is synced (the timer, any synced write, Pebble's own log
rotation) or when the kernel writes the log back; a new blob file's data
reaches it only when the kernel writes that file back, and ext4's delayed
allocation lets the rename land first. After a power loss a row can
therefore point at a **torn blob**: a file that is there but empty, cut
short or garbage.

A torn blob is never served and never stops the engine. Only a blob that
is **clearly torn** is ever repaired: empty, all zero bytes, or shorter than
the size the index recorded for it. Any other blob that does not parse (a
bug, a format change) is skipped on every read and never repaired, so a
fault of that kind cannot remove rows en masse.

**While the engine serves**, a read that meets a torn blob changes
nothing: a topic's list (a lookup, a module's restore at a reload) leaves
its rows out; a module's read of one outpoint (its storage seam) answers
it as absent; the engine's own read of one outpoint (a spend's previous
coins, a GASP node, a lookup's output) answers the row without BEEF, as
for an absent blob, so a spend of it is still recorded. A reload of the
settings does not repair either: only a start does.
It is logged at error, once per transaction every ten minutes, and counted
(`overlay_go_store_blob_torn_total{result="skipped"}`). The next start, or
`store check -repair`, repairs it.

**At a start**, the modules' restore reads their topics' unspent rows with
their BEEF before the engine serves. The clearly torn blobs it meets are
left out of the modules' state and repaired once the restore is done:

1. A readmission record per topic where the transaction has unspent rows
   is written to the index (its txid, the topic, the outputs of those
   rows), and the topic is marked: its GASP cursors start over once per
   peer, so the next pull lists each peer's outputs from the start
   (catch-up.md; the diff fetches only what this host lacks).
2. Its unspent rows are removed. Spent rows (a topic that retains coins
   keeps them) and every applied record stay; the meta records no blob.
3. Until the object is applied again, each topic with a record lets it in
   again for the record's outputs only: the topic answers "not applied"
   for it, the host cuts its manager's answer to those outputs, and the
   spends of its inputs it already made (a retained coin the engine
   finds again) are not told to the modules a second time. The engine
   deletes a spent output's row and tells the modules of every output it
   admits, so a plain re-admission would show a module an output it saw
   spent as new. The record goes when the object is applied again, or
   with its topic (`drop-topic`).
4. The index is synced, then the file is moved to
   `<blob root>/torn/<txid>.<ns>.torn` (no read, walk, snapshot or gc takes
   it). Look at them, then remove them: `rm <blob root>/torn/*.torn`.
   Nothing else removes them.

The records are loaded at every start, so an engine stopped between the
repair and the object's return still lets it in. A repair cut short by a
crash is finished from its records: rows left are torn again at the next
start and removed, and the records let the object in.

More than 16 clearly torn blobs, and more than 1% of the transactions the
restore's reads met, stop the start (`overlay-engine: startup assertion failed: ... too
many torn blobs to repair at start`) and repair nothing: a damage that
large deserves a look. Stop the engine, run `store check`, and when the
torn blobs are what a power loss leaves, `store check -repair -yes`.

**Offline**, `store check -repair -yes` (engine stopped) does the same
repair for every clearly torn blob and every blob the index claims that is
absent, without the breaker; the next start of the engine lets the objects
in again from the records.

What brings an object back after its repair:

- A GASP topic: a pull from a peer that holds it, within one
  `OVERLAY_GASP_INTERVAL_SECONDS` of the start. It needs at least one
  configured peer (`OVERLAY_GASP_PEERS`) that carries the topic.
- A replay-only topic: the module's ordered replay from a peer.
- A topic fed only by direct submissions, with no peer: nothing. The
  object is lost on this host unless its submitter sends it again.

The object comes back with the ancestry SPV needs, as GASP and replay
always send it, but its previous outputs are this host's own rows: a topic
manager that admits an output only against a previous coin it holds may
refuse it if that coin was itself lost or spent meanwhile (the outcome is
`refused`, catch-up.md).

Why the default stays off: making the order hold on the disk means the
blob is on the disk before its rows are written, so each admission waits
for an fsync (or for a batch of them) under its topic's lock: about 1.5 ms
each, near 600 admissions/s for one writer. Syncing the blobs in a batch on
the WAL timer, before the timer's WAL sync, does not keep the order: the
rows reach the disk by other ways than the timer (the kernel's writeback of
the log, other synced writes, log rotation). With the repair above, a
power loss costs the objects of the last seconds until catch-up brings
them back, the same bound as the WAL window, on topics a peer or a replay
can repair. A host that cannot rely on its peers sets
`OVERLAY_STORE_BLOB_FSYNC=true`.

## Packed blobs (design, not built)

One file per transaction is now the largest storage cost on the admission
path and on disk. Measured (overlay-engine v0.10.0, three hosts): the `payload` stage, `fileBlobs.Put`
(create a temporary file, write, chmod, rename into a two-level shard
directory), is 0.10 to 0.13 ms of the 0.38 to 0.46 ms an anytx object costs
the engine once the scripts are the bridge's, a quarter of it; on disk the
hosts held 1.0 to 1.3 million blob files in 4.1 to 5.4 GB, about 4 KB a
blob for 1.1 to 2.3 KB of bytes (a block per file plus the 65,536 shard
directories). With retention off, blobs of transactions whose
rows were dropped (step-load residue, dropped topics) stay for good.

The design that removes both, behind the same `Blobs` interface and a new
URL scheme (`pack:///dir`), so a host switches by configuration and the
file store stays the default until the pack has run in service:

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
  A background pass totals the live bytes per sealed segment from the
  locations, rewrites the live records of a segment below 50% live into the
  active segment, moves their locations, syncs, then unlinks the old
  segment. Deciding which blobs are dead is `store gc`'s, built for the file
  store (section "store gc"); the pack adds only the compaction.
- **Snapshot.** A checkpoint of `locs`, hard links to the sealed segments and
  a copy of the active one up to its synced length.
- **Migration.** `store pack-blobs <from> <to>` on a stopped engine copies a
  file store into a pack; the host is then pointed at `pack://`.

Expected: `payload` from 0.10 to 0.13 ms to an append and a Pebble set (tens of
microseconds), and 2 to 3 times less disk. Effort: the pack, its recovery and
gc with tests, and the migration command; no change to the index or the
engine.

## Block retention

`OVERLAY_STORE_RETENTION_BLOCKS=N` (default 0, off) runs a pass every
`OVERLAY_STORE_RETENTION_INTERVAL_SECONDS` that unlinks the blob of every
transaction that is spent and proven at least N blocks below the tip:

- rows still held (the topic manager retained the coins): every row spent and
  validated at a height no greater than tip - N;
- rows the engine removed (its ordinary path deletes a spent output's row
  unless the manager retains it): the removed rows were validated at such a
  height, or were removed when the chain was already at such a height.

Index rows are never removed by it. An output whose blob is gone is still
found, still reports spent and its proof state, and answers a lookup with
BEEF without bytes, as upstream does for an absent blob. Each candidate is
decided again under its transaction's lock before its blob goes (an
admission may have given it a fresh unspent row since the listing). Metrics:
`overlay_go_store_retention_*` (docs/metrics.md).

## Retention of anytx topics

Topics the reference module `anytx` manages (load-test topics, by default
`tm_lab_*`) have no application to drop what nobody needs any more, so the
engine prunes them by age: what such a topic admitted longer ago than it
keeps (24 hours by default) goes.

| Variable | Default | |
| --- | --- | --- |
| `OVERLAY_ANYTX_KEEP_TOPICS` | `tm_lab_*` | Globs (`*`, `?`, `[...]`) naming the topics. Only topics anytx manages are pruned: a topic another module manages is logged at start and left to that module's own retention (bstore's, blogs', bbox's, bsecret's). |
| `OVERLAY_ANYTX_KEEP_HOURS` | `24` | How long a row is kept after its admission (its score). 0 turns the retention off. |
| `OVERLAY_ANYTX_PRUNE_INTERVAL_SECONDS` | `3600` | A pass every interval, the first one interval after start. |

A pass, per topic: every output row admitted before the cut (spent or
not), oldest first; the topic's applied record of each transaction none of
whose rows is left in the topic; and, once no row and no applied record of
a transaction is left in any topic, its meta and its blob. A transaction
another topic still holds or applied keeps its blob. Then the topic's
applied records older than the cut whose rows went before (the engine
removed them as spent, or none was admitted); a record written before
v0.12.0 has no time and counts as older than any. A transaction offered
again after its records went is decided afresh, as on the TypeScript host.

Online, in batches of 512 rows: each transaction's rows, records and meta
in one index batch under its lock (the admission path waits at most for
that batch), the index synced before the batch's blobs are unlinked (a power
loss never leaves a row without its blob), each blob checked again under its
lock (an admission that wrote it again keeps it); between batches the pass
rests as long as the batch took (at most a second). Measured
(v0.12.0): a pass over 219,294 rows of 217,794 transactions took 37 s per
host, rests included.

Catch-up never pulls back what the retention dropped: a peer's output older
than the cut (its score, microseconds) is passed as `expired` and never
fetched (catch-up.md). A peer lists only outputs past this host's cursor
for it, so a row pruned here is offered again only by a peer whose cursor
is older than the keep.

Run a pass now, or see what it would remove, with `store prune` (below);
`-keep-hours N` keeps N hours for that pass only (an operator's cleanup of a
load test's residue; run it on every host).

Metrics: `overlay_go_store_prune_*` and `overlay_go_store_pruned_*`
(docs/metrics.md).

## store gc

Blobs and metas no row refers to any more: what `drop-topic`, a module's
drops or a crash between a blob and its rows leave. `store gc` runs online
(`-engine http://127.0.0.1:8280`, the engine's `POST /admin/gc`) or on a
stopped engine's store, in batches, and reads before it removes:

| Class | What | Removed |
| --- | --- | --- |
| `dropped` | a transaction no row and no applied record of any topic refers to | its meta and its blob |
| `rowless` | a transaction no row refers to that an applied record still names (the engine removed its spent rows, or no topic admitted any output of it) | counted; with `-rowless` its blob (the applied records and the meta stay, so a duplicate is still answered as one); otherwise block retention's |
| `unreferenced` | a blob file no meta claims | the file |
| `meta` | a blobless meta nothing refers to (block retention took the blob) | the meta |
| `temp` | a temporary file of a write whose process died, older than an hour | the file |
| `protected` | a rowless transaction a held row names as ancillary | kept |

`-dry-run` counts each class and its bytes and removes nothing. A run
prints the same table with what it removed.

Online is safe beside admissions and catch-up: each removal is decided
again under the transaction's lock, which an admission holds from its blob
to its rows; the index batch that removes a meta checks again that nothing
refers to the transaction; the index is synced before the batch's files go,
and each file is checked again under its lock. No blob goes while a
checkpoint runs. Between batches gc rests as long as the batch took (at
most a second). Online
was chosen over offline because the checks it needs are the ones the
retention passes already take, and a stopped engine is an outage of its
host. `drop-topic` leaves its blobs to gc. Measured (v0.12.0,
the residue of dropped load-test buckets and topics): 0.94 to 1.29 million
`dropped` transactions per host, 1.7 to 2.5 GB of BEEF, removed in 136 to
187 s, rests included; a dry run 19 to 30 s. With the anytx retention's
pass after it, each host's blob files went from 5.0 to 6.5 GB on disk to
272 MB, the 65,536 empty shard directories of the layout.

## Reorg bookkeeping

A proof arriving through `HandleNewMerkleProof` rewrites the blob and records
the root and coordinates on the transaction's rows; the host's reconciler
re-reads the last `OVERLAY_RECONCILE_DEPTH` heights from the bridge's header
store on every new tip and calls `ReconcileMerkleRoot`, which marks rows at
that height validated (root matches) or invalidated (root differs).

## Backup and restore

A checkpoint is one directory:

| Path | What |
| --- | --- |
| `index/` | the index: a Pebble checkpoint (tables hard-linked, the log copied, synced), or SQLite's `VACUUM INTO index.db` |
| `states/<name>/` | each module state directory (bbox's outpoint rows, bstore's and bsecret's rows journals and payment ledgers, blogs' retention state) |
| `blobs/` | hard links to the blobs (blobs are immutable once written; a rewrite replaces the file, never its content), or copies on another mount; only the shard directories that hold a blob (a directory cannot be linked, and a store's 65,536 empty ones would cost 268 MB in every checkpoint) |
| `checkpoint.json` | the manifest, written last: engine version, states and where each came from, blob files, the pause |

**The index and the module state are one instant.** A module's state
belongs with the index it was written against (bbox keeps outpoint rows the
store does not, for the host's life; a restore that paired an old index with
today's rows would answer from both). So the checkpoint holds admissions at
the engine's door (those inside leave first; parsing and verification go on,
an object waits in the `lock` stage) and every other index write (a module's
background drops, reconciliation, catch-up cursors), copies the index,
hard-links each state file and takes its length, and releases. Each state
file's content up to that length is then copied out of the link: exact,
because a module's state files are only ever appended to or replaced whole
by a rename (bcommon's journals and ledgers and every module's state file
are), so an inode's first bytes never change. Pebble flushes its memory
to its files first, so its copy in the pause is links, a short log and a
few fsyncs (SQLite's `VACUUM INTO` copies the whole index in the pause).
Measured (v0.12.0; Pebble indexes of 149 to 192 MB, three
module state directories of two files each) the pause was 13 to 17 ms at
idle. Under load (a scratch engine seeded with a 183 MB index,
a checkpoint every 10 s): 15 to 17 ms at 500 admissions/s and 16 to 20 ms
at 1,000/s; over 90,000 admissions 0.07% waited 10 to 25 ms at the door and
none longer, and the client's p99 stayed 1.5 ms. After a 540,000-object step-load,
with the index's compactions running: 77 ms on one host a minute after it, 67
ms on another seven minutes after (the pause's fsyncs share the disk). The pause's links are made in `.checkpoint-staging` beside the
index (on the index's own mount: a link never crosses a mount, and a
systemd unit's `ReadWritePaths` mounts each of its paths apart), then moved
into the checkpoint after the pause, or copied when the backup directory is
another mount. For the same reason a blob snapshot into another mount is a
copy, about as many bytes as the blob store, each day: keep the backup
directory inside the store's mount (for example under the data
directory, `/scratch/overlay-engine/backups`) and the
tables and blobs are hard links.
No blob is deleted from the start of a checkpoint to its end (retention,
the anytx prune and gc wait), so its blob snapshot holds every blob its
index names. The snapshot walks the blob directories, then links every blob
the index claims by name: a directory read that races an admission
rewriting the same blob may skip that file, and a link by name cannot.
One checkpoint at a time.

The state directories are `OVERLAY_STATE_DIRS` (`name=/abs/dir,...`, or
`none`) or, unset, the `<MODULE>_STATE_DIR` of each mounted module that sets
one (`BBOX_STATE_DIR` for `bbox` ...); finger and anytx keep none. They must
not overlap each other, the store or the backup directory.

- Running engine: `overlay-engine store checkpoint -engine http://127.0.0.1:8280 <name> [-no-blobs]`
  asks the engine (`POST /admin/checkpoint`, loopback callers only) to write
  `OVERLAY_STORE_BACKUP_DIR/<name>` and prints the pause. A daily
  timer that keeps the last two is a reasonable schedule.
- Stopped engine: `overlay-engine store checkpoint <dir> [-no-blobs]` opens
  the store directly (the state directories from the environment).
- **Restore** (engine stopped): `overlay-engine store restore <dir> -yes`,
  with the engine's environment (`set -a; . /etc/overlay-engine.env`), as
  the engine's user or root (root gives the files the checkpoint's owner).
  It moves the index and each state directory in place aside
  (`<path>.pre-restore-<UTC stamp>`), copies the checkpoint's in (Pebble
  tables hard-linked), and links back every blob of the checkpoint the blob
  store lacks (blobs written since stay; gc removes those no row refers
  to). A module's payment ledger (`payments.jsonl`, `unsettleable.jsonl`)
  records money received, not overlay state: the live one is kept when it
  continues the checkpoint's, so a restore never forgets a payment; one
  that does not is left in the moved-aside directory with a warning. Start
  the engine: catch-up brings what the peers admitted since (the cursors are
  the checkpoint's), ordered replay the chain applications' topics whose
  module is a replayer. Remove
  the moved-aside copies once it serves. A checkpoint written before
  v0.12.0 has no manifest and no state: restore puts back the index and the
  blobs and says so.

## The store CLI

`overlay-engine store` reads `OVERLAY_STORE_INDEX` and `OVERLAY_STORE_BLOBS`
from the environment (`set -a; . /etc/overlay-engine.env`) or `-index` and
`-blobs`, and the module state directories as the engine does. A running
engine holds the Pebble index locked: stop it first, or ask it with
`-engine http://127.0.0.1:8280` (its `/admin` routes, loopback callers only)
for `stats`, `checkpoint`, `gc` and `prune`. Without `-engine` a command opens
the store's files, and Pebble writes files when it opens: run it as the
engine's user (`sudo -u overlay-engine`), or the engine may not write them
after (`restore` alone, run as root, gives what it writes the checkpoint's
owner).

| Command | What |
| --- | --- |
| `stats [-files] [-engine URL]` | Backend, scope, rows and unspent per topic, transactions and blobs held, retention candidates, applied records; the blob files and their bytes (direct, or online with `-files`) |
| `get <txid.vout> [-beef]` | The row in every topic, the transaction's meta, the BEEF as hex (a torn blob is named so, with its reason, and not printed) |
| `scan <topic> [-since N] [-limit N] [-spent]` | Unspent (or spent) rows in score order; `-all` every row in key order |
| `check [-repair -yes]` | Index against blobs: every blob the index claims is read and parsed (a check reads the whole blob store). A blob that is absent, a torn blob (with its reason: empty, zeros, short, or unparseable, which is never repaired) or a row whose transaction row is absent fails the check; an unreferenced blob is reported. `-repair -yes` (engine stopped) repairs each clearly torn and each absent blob ("Power loss and torn blobs", "Offline") and prints what it removed |
| `checkpoint <dir> [-no-blobs]`, `checkpoint <name> -engine URL [-no-blobs]` | See "Backup and restore" |
| `restore <dir> -yes` | See "Backup and restore". Engine stopped |
| `gc [-dry-run] [-rowless] [-engine URL]` | See "store gc" |
| `prune [-dry-run] [-keep-hours N] [-engine URL]` | A pass of the anytx retention now (direct: anytx's topics from `OVERLAY_ANYTX_TOPICS`, or `OVERLAY_TOPICS` when anytx is the only module) |
| `drop-topic <topic> -yes` | Forgets a topic: every row of it, spent or not, and every applied record, so that objects replayed through `/submit` are decided afresh. For handing a topic from one module to another (from anytx to the application's module, before the replay that levels the module's index); the topic's GASP cursors stay (catch-up.md, "Operating it"), and its blobs and metas until `store gc`. Engine stopped |
