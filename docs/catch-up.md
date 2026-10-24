# Catch-up (GASP)

A host misses an object in two ways while the other hosts keep it: the
bridge sheds a delivery when its engine queue is full (overlay-bridge
`-engine-queue`; the host misses that object), and a power loss inside the
store's WAL sync window loses the last admissions (`OVERLAY_STORE_WAL_SYNC_MS`,
ruling R-j). Catch-up pulls what this host lacks from its peers with GASP
(BRC-88's sync in the shape the shipped engines speak), so **an object
missing here is back within one `OVERLAY_GASP_INTERVAL_SECONDS`** (60 s by
default; sooner after a shed burst with `OVERLAY_GASP_SHED_URL`), on every
topic it may carry. Propagation stays on the plane: catch-up only repairs.

Code: `internal/catchup`. Variables: [configuration.md](configuration.md).
Metrics: [metrics.md](metrics.md), "Catch-up".

## A pull

One pull is one topic from one peer; a round is every topic from every peer,
one pull at a time.

1. **List.** `POST <peer>/requestSyncResponse` with `x-bsv-topic` and
   `{version: 1, since: <cursor>, limit: 1000}`: the peer's unspent outputs
   of the topic with a score at or past the cursor, in score order (a score
   is the peer's own admission order: microseconds on a Go host). The cursor
   is per peer and topic, kept in the index (`GetLastInteraction`), so a
   restart resumes where the last pull stopped.
2. **Diff.** An output this host holds in the topic is done. The rest are
   grouped by transaction.
3. **Fetch** (`OVERLAY_GASP_CONCURRENCY` at once). Each missing transaction
   with the ancestry SPV needs: a transaction this host already holds is read
   from its blob (any topic), anything else is a node fetched from the peer
   (`POST /requestForeignGASPNode`), down to proven transactions. At most
   1000 nodes per object.
4. **Admit**, one at a time in the peer's score order, so a transaction is
   never admitted before one it spends from the same page. Each goes through
   the pipeline as an object off the lane does: pkg/spv verification, the
   fee floor, the topic lock, the topic managers (handed the assembled bytes
   as the submission), the BEEF blob, the index rows and the lookup
   services' notifications. A module's index therefore holds an object that
   arrived only by catch-up. Only the missing transaction is a subject:
   never an ancestor on its own, since the plane delivered each object as
   one subject and anytx admits every output of whatever it is handed.
5. **Cursor.** It moves to the last listed output before the first object
   that got no verdict. Outcomes (`overlay_go_gasp_objects_total{result}`):

| Result | Meaning | Cursor |
| --- | --- | --- |
| `admitted` | at least one output admitted | passes |
| `duplicate` | the topic already applied it (the lane delivered it meanwhile) | passes |
| `refused` | a verdict: SPV, the fee floor, the BEEF, or the manager admitted nothing | passes |
| `retry` | no verdict now: the chain tracker, storage or the peer did not answer | holds; next round |
| `failed` | an error that may not clear: the manager raised, the peer answered 4xx or a node that is not the transaction asked for | holds; next round |
| `skipped` | failed five rounds in a row, or no verdict for sixty | passes (logged) |

One object cannot hold a topic's cursor for ever, and an outage of the chain
tracker does not skip anything for an hour.

## What catch-up never carries

The chain applications forbid an unordered synchronization of unspent
outputs for their topics ("it never carries a chain's spent tokens, and it
drops what a topic manager refuses without retrying it"): a host joins their
chains by the application's own replay, each token with its parent. Catch-up
neither pulls nor serves these topics, whichever module manages them (an
application not yet ported is anytx's here and its rule still holds):

| Topics | Rule | Repair |
| --- | --- | --- |
| `tm_bsecret_*` | bsecret spec section 11.6 | `bsecret fill` |
| `tm_bstore_*`, `tm_bstoreblob_*` | bstore spec section 12.6 | `bstore fill` |
| `tm_borg_*` | borg spec section 11.6 | borg's replay |
| `tm_bchat_*` | bchat spec section 11.6 | bchat's replay |

On those topics an object the bridge sheds, or the WAL window loses, stays
missing on that host until the application's replay brings it.

## Limits

- **Unspent outputs only.** An output spent on the peer is not listed, so
  what a module keeps of spent outputs (history, a retained coin) comes back
  only with a later object that needs it. blogs states the case: an anchor
  token reaches a host this way only if the host holds the anchor it spends
  (blogs `docs/host.md`, Limits); otherwise it fails until skipped.
- **The peer's order.** Transactions are admitted in the peer's score order,
  which is the peer's own admission order, out of order included.
- **No BASM.** Divergence of confirmed admissions (BRC-136 anchors) is not
  compared; the plane's objects are mostly unmined carriers, which BASM does
  not cover.

## Serving

`POST /requestSyncResponse` and `POST /requestForeignGASPNode` at the root,
in the TypeScript host's paths and shapes (`txid` hex, `graphID` as
`txid.vout`, `rawTx` and `proof` hex), so a Go and a TypeScript host pull
from each other; a node request may name no topic (the TypeScript client
sends none). Only callers in `OVERLAY_GASP_ALLOW` (default: loopback and the
peers' addresses) are answered, within `OVERLAY_GASP_SERVE_PER_SEC` each.
Answers and refusals: [configuration.md](configuration.md), "Responses".

## Operating it

- Configured: `overlay_go_gasp_peers` > 0 and a `GASP catch-up: pulling from
  peers` line at start; `GASP topics` names how many topics are carried and
  how many are replay-only.
- Healthy: `overlay_go_gasp_sync_lag_seconds{topic,peer}` stays under two
  intervals. It is the bound on how long a missing object stays missing; the
  alert `OverlayEngineCatchUpFailing` fires when a peer's pull has not ended
  ok for 15 minutes.
- Working: `overlay_go_gasp_objects_total{result="admitted"}` rises after a
  shed or an outage, and `overlay_go_gasp_nodes_fetched_total` with it.
- A lasting `failed` or `retry` on one topic: the log line `GASP: object not
  caught up this round` names the transaction and the error.
- The cursors live in the index: a store restored from a checkpoint pulls
  from the checkpoint's cursors, and a new store from the beginning. A
  topic dropped with `store drop-topic` keeps its cursors, so the peers
  refill only the output each cursor sits on; to re-level a topic by replay,
  turn catch-up off on that host for the drop and the replay (no
  `OVERLAY_GASP_PEERS`), and on again after.
- Turning catch-up on anew: the first pull of a topic copies every
  difference between the hosts, and from then on an object submitted to one
  engine directly reaches the others within an interval.
- Cost, measured on the lab (2026-10-24): about 1,450 objects/s caught up,
  0.69 ms CPU an object on the pulling host, about 0.14 ms a node request on
  the serving one; a round with nothing missing, 7 to 10 ms.
