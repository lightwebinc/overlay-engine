# Catch-up (GASP and ordered replay)

A host misses an object in two ways while the other hosts keep it: the
bridge sheds a delivery when its engine queue is full (overlay-bridge
`-engine-queue`; the host misses that object), and a power loss inside the
store's WAL sync window loses the last admissions (`OVERLAY_STORE_WAL_SYNC_MS`)
or leaves torn blobs, whose rows the next start removes and whose topics'
cursors it starts over ([storage.md](storage.md), "Power loss and torn blobs").
Catch-up brings back what this host lacks from its peers, so
**an object missing here is back within one `OVERLAY_GASP_INTERVAL_SECONDS`**
(60 s by default; sooner after a shed burst with `OVERLAY_GASP_SHED_URL`,
which also holds catch-up while the bridge sheds: "The hold"),
on every topic it carries, in one of two ways by topic:

| Topics | How | Section |
| --- | --- | --- |
| every carried topic but those below (blogs, bfinger, bbox, anytx's own topics) | GASP pulls (BRC-88's sync in the shape the shipped engines speak) | "A pull" |
| `tm_bsecret_*`, `tm_bstore_*`, `tm_borg_*`, `tm_bweb_*`, `tm_bdns_*` | ordered replay by the application's module, through its own lookup questions | "Ordered replay" |
| `tm_bstoreblob_*` | nothing to repair (no host admits a piece) | |

Propagation stays on the plane: catch-up only repairs.

Code: `internal/catchup`. Variables: [configuration.md](configuration.md).
Metrics: [metrics.md](metrics.md), "Catch-up (GASP)".

## A pull

One pull is one topic from one peer; a round is every topic from every peer
([A round](#a-round)).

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
| `expired` | older than the topic's anytx retention keeps (`OVERLAY_ANYTX_KEEP_HOURS`, the peer's score against the cut): never fetched, since the retention would prune it again (storage.md, "Retention of anytx topics") | passes |

One object cannot hold a topic's cursor for ever, and an outage of the chain
tracker does not skip anything for an hour.

## A round

A round is every GASP topic pulled from every peer, then every replayed
topic walked from every peer ([Ordered replay](#ordered-replay)). Each pull
and walk waits for its peer's answers, so a round's time is its requests'
round trips. They run concurrently, within a budget:

| Rule | Setting | Why |
| --- | --- | --- |
| Each peer is worked on its own: so many pulls or walks of one peer at once, and never more requests to it in flight, counted until the answer is read (a list, a node a pull fetches, a replay question) | `OVERLAY_GASP_ROUND_PER_PEER`, 8 | The time of a round is the slowest peer's, not the sum over peers, and one peer is never asked more at once than this |
| So many requests in flight to all peers, and so many pulls or walks running | `OVERLAY_GASP_ROUND_BUDGET`, 32 | Bounds what catch-up costs this host whatever the number of peers |
| One pull or walk of a topic at a time, whatever the peer | | A pull reads what the topic holds before it fetches, and a walk follows one topic's chain: two at once on one topic would fetch and submit the same objects twice. Admissions to one topic are ordered by the pipeline's topic lock in any case |
| A peer whose requests get no answer so many times in a row (refused, reset, timed out, an answer whose body stalls or breaks) is set aside for the rest of the round: its requests in flight are ended and those waiting are refused | `OVERLAY_GASP_PEER_FAILURES`, 2 | A peer that takes requests and never answers costs a round that many deadlines (30 s each), not one for every topic. The next round asks it again |
| A 5xx fails its own pull only | | It may be one topic's trouble on the peer, and it costs no wait. Only a peer that answered so many topics with one, and nothing well in the round, is set aside for it |

Nothing changes inside a pull or a walk: pages in order, objects admitted
one at a time in the peer's order, the cursor written as above. Across
topics the order of admissions is no longer the configured order of the
topics: a transaction two topics carry may be fetched once for each when
both are pulled at once, where a later pull would have read it from this
host's own blobs. It is admitted to each topic once either way. A peer's own request budget still applies: past it the peer answers
429 with `Retry-After`, which is waited out (up to three times a request)
and is not a failure.

A reload of the topic settings does not start a round over: one that changes
nothing leaves the round running, and one that changes the topics goes on
with what the round had left and the topics added
([configuration.md](configuration.md#reload)).

`overlay_go_catchup_round_seconds` is a round's time and
`overlay_go_catchup_peers_set_aside_total` the peers set aside
([metrics.md](metrics.md), "Catch-up rounds"). With 160 topics and a peer
50 ms away, a round one request at a time takes 8.1 s and at eight 1.0 s;
three such peers take 1.1 s together (measured against stand-in peers).

## What GASP never carries

The chain applications forbid an unordered synchronization of unspent
outputs for their topics ("it never carries a chain's spent tokens, and it
drops what a topic manager refuses without retrying it"): a host joins their
chains by replay, each token with its parent. GASP neither pulls nor serves
these topics, whichever module manages them (a topic of these families left to
anytx keeps its rule); ordered replay repairs them where
the module is a replayer:

| Topics | Rule | Repair |
| --- | --- | --- |
| `tm_bsecret_*` | bsecret spec section 11.6 | ordered replay (bsecret's module), and `bsecret fill` |
| `tm_bstore_*`, `tm_bstoreblob_*` | bstore spec section 12.6 | ordered replay (bstore's module; a blob topic holds nothing), and `bstore fill` |
| `tm_borg_*` | borg spec section 11.6 | ordered replay (borg's module: the organization's and each group's chain, then the roll's grants, the policy set's records, the wraps of the epochs a host keeps and the sweeps of held carriers), and `borg fill` |
| `tm_bweb_*` | bweb spec section 8 | ordered replay (bweb's module: the site's tokens in chain order, then its open terms, its advertisements and its outcomes), and the publisher's `bweb site publish` |
| `tm_bdns_*` | bdns spec section 12 | ordered replay (bdns's module: each state's leaves pieces and then its token, in `seq` order, then the live members, then the challenges, findings and host records), and the publisher's `bdns confirm` |
| `tm_bchat_*` | reserved for the bchat application, whose module this binary does not mount | none here |

## Ordered replay

For a replay-only topic whose module is a `bcommon/module.Replayer`,
each round, after the GASP pulls, and for each peer, the syncer walks
the topic with the module:

1. **Ask.** It calls the module's `Replay` with the topic, the peer's lookup
   service (`Ask`: `POST <peer>/lookup`, `{service, query}`, the answer in
   the shape both hosts write; a 4xx answer is the peer's refusal), the
   topic's applied record (`Applied`), the walk's cursor and the call's
   bounds (`OVERLAY_REPLAY_QUESTIONS`, `OVERLAY_REPLAY_OBJECTS`). The
   module asks only its application's free classes and compares what the
   peer answers with what its own index holds.
2. **Answer.** The module answers the objects to submit, in order: each
   token in the BEEF of the token and its parent, which it assembles (a
   host stores a mined token alone with its proof), with minimal paths and
   held to its application's admission rules, never before its parent; a
   chain's first token with its chain tree from the node view the module is
   configured with (no host keeps a chain tree); every other object (a
   carrier with its funding tree, a mined record, a sweep) as the peer
   answered it, once the tokens it hangs off are admitted. What the module
   cannot answer now it counts as a gap, with a note for the log.
3. **Submit**, one at a time in that order, through the pipeline as an
   object off the lane: pkg/spv, the fee floor, the topic lock, the topic
   managers (handed the assembled bytes), storage, the lookup services'
   notifications. An object whose `After` (its parent token, answered in the
   same call) was not admitted is not submitted (`waiting`). Outcomes are
   GASP's (`admitted`, `duplicate`, `refused`, `retry`, `failed`) and
   `waiting`; an object that fails in five walks is not submitted again for
   an hour (`skipped`).
4. **Again** with the answer's cursor, until the walk is done or the round
   has asked `OVERLAY_REPLAY_ROUND_QUESTIONS` of the peer; an unfinished
   walk goes on from its cursor next round. A walk's cursor is in memory: a
   restart starts a new walk, at the first round after the host is ready.

A round of a topic from a peer is `ok` when the walk ended and every object
got a verdict. Since the module compares the peer's answers with its own
index on every walk, an object that got no verdict is offered again by the
next walk; nothing is lost by a round that ends `incomplete`.

What each module asks: bstore `docs/host.md` and bsecret `docs/host.md`,
"Ordered replay on a Go host". In short, bstore walks three phases (tokens
of every chain it holds or serves; entries its served chains' tokens name;
then what the peer took after the position this host last reached with it,
the peer's `since` class, kept across restarts in the module's state
directory) and, against a peer that refuses `since`, the three that ask
about everything it holds in its place (served chains' unanchored entries;
advertisements and hold outputs of held entries; front statements and
outcomes of held advertisers, and sweeps of held carriers); bsecret six (the peer's vaults of known organizations;
tokens; listed carriers; every listed version the host lacks; pending
versions; sweeps of held carriers). Neither lengthens a retention floor:
a record is replayed only while it is dated inside its floor, a dropped
object whose admission stays recorded is never offered back, and nothing is
offered on a funding outpoint this host retracted.

bweb (bweb `docs/spec.md`, section 8) walks four phases for a site: its
tokens (`tokens`), each one this host's topic has not applied answered in
the BEEF of the token and its parent, after its predecessor; then the open
terms, the unspent advertisements and the outcomes. A peer that restarted
lists only the site's unspent token, since its index is rebuilt from the
unspent rows; the module then asks for each predecessor by its outpoint
(`token`), which the peer answers from its store, back to a token this host
holds. bdns (bdns `docs/configuration.md`, "Ordered replay") walks three
for a chain: the peer's `log` from this host's latest state, each state
above it answered as the pieces of its leaves object this host lacks
(`leaves`) and then its token, a mined token in the BEEF of the token and
its parent and an unmined latest token as the peer stored it; then the live
members; then the live challenges, findings and host records. For both, the
parent of a chain's first token is its chain tree, read from the module's
chain source (`BWEB_ASSET_URL` or `BWEB_CHAIN`; `BDNS_CHAIN`). A host with
no chain source that holds nothing of a site or a chain is not given the
first token: bweb still answers the tokens above it, each on the parent the
peer gave, while bdns stops the chain there, since each state needs the one
before, and still answers the members and the records.

What ordered replay does not repair: what no free class leads to (a token
the peer holds unrooted, a sweep of carriers this host never held, a chain
or vault this host knows nothing of and does not serve, a superseded
carrier kept as evidence), a chain's first token when the node view no
longer serves its fully spent chain tree (the owner's `fill` does), and the
spend of an output that was admitted after its spender (a token replayed
under a successor the plane already delivered stays unspent in the index,
as it does on the TypeScript host).

Cost: a walk with nothing missing asks a few questions per chain and one
per held record of the keyed phases (bstore from a peer that answers
`since`: one more question, whatever the bucket holds); the round budget bounds a large topic,
whose walk then spans rounds. Measured (v0.9.1, six topics: two bsecret
crypts, four bstore buckets): a round asks each peer 177 questions, about 30
a topic, and a topic's walk from a peer takes about 18 ms.

## The hold

Catch-up admits through the same pipeline and the same per-topic lock as
the lane. While this host's bridge is overloaded, every catch-up admission
takes lock time from a live one, the bridge sheds more, and the next round
has more to catch up: in one measurement a host fell to 972
live admissions/s at 3,000/s offered, its topic lock contended 86 % by the
bridge's submits and 14 % by catch-up re-admitting what earlier runs shed.
So with `OVERLAY_GASP_SHED_URL` set, catch-up waits while its own bridge is
under pressure:

- **Signal.** The bridge's `/metrics` at `OVERLAY_GASP_SHED_URL`, read every
  `OVERLAY_CATCHUP_HOLD_POLL_MS` (1 s): the shed counter
  (`overlay_bridge_feed_total{outcome="shed"}`) and the engine queue's fill,
  depth over capacity or bytes over the byte bound (`-engine-queue-bytes`),
  whichever is higher. A bridge without the queue gauges is read by its shed
  counter alone.
- **Hold.** A shed since the last read, or a fill at or above
  `OVERLAY_CATCHUP_HOLD_FILL_PERCENT` (50). Each GASP or replay admission
  then waits before the pipeline; fetches and questions already made are
  kept, and an object the lane delivers meanwhile counts `duplicate`.
- **Release** (hysteresis): three reads in a row with no shed and the fill
  under half the threshold. A fill between the two marks keeps the state.
- **Bound.** A hold lasts at most `OVERLAY_CATCHUP_HOLD_MAX_SECONDS` (300)
  from the first admission it held; then catch-up runs under pressure until
  a release, and the next pressure holds anew. So catch-up never starves,
  and its lag stays inside a 15 minute alert on it.
- **Fails open.** An unreachable bridge, an answer without its series, or
  a counter that fell (the bridge restarted: a new baseline) holds nothing.
  `OVERLAY_CATCHUP_HOLD=false` turns the hold off; no URL, no hold.

The shed trigger above (a round right after a burst ends) is unchanged; the
round it starts waits on the hold while the queue is still full.

Metrics: [metrics.md](metrics.md), "Catch-up hold". Measured
(three hosts, three topics, 1,800 to 4,500 objects/s per host,
5-minute runs): with the same
bridge, what catch-up admitted during a run fell from 42,000 to 79,000
objects per host to at most 79, and it caught up after the load instead
(48,000 to 56,000 per host in the next 40 s); each host held for 125 to
139 s over those runs, no hold reached the maximum and no read of the bridge
failed. The hold did not lift one host's drop at the top step, which came from
somewhere other than catch-up.

## Limits

- **Every topic is asked every round.** A round asks every peer about every
  topic, changed or not, so its requests grow with topics times peers; the
  budget divides the wait, not the count. Asking a peer which topics changed
  since the cursors needs a new request between hosts and is not built.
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
  how many are replay-only, and `replay topics` how many of those a module
  replays (`overlay_go_replay_topics`); a replay-only topic with no replayer
  is logged at start.
- Healthy: `overlay_go_gasp_sync_lag_seconds{topic,peer}` stays under two
  intervals. It is the bound on how long a missing object stays missing; a
  suitable alert is a peer's pull that has not ended ok for 15 minutes.
- Working: `overlay_go_gasp_objects_total{result="admitted"}` rises after a
  shed or an outage, and `overlay_go_gasp_nodes_fetched_total` with it; on
  the chain applications' topics `overlay_go_replay_objects_total` does,
  by kind. `overlay_go_replay_lag_seconds` is the replay's bound as
  `overlay_go_gasp_sync_lag_seconds` is GASP's; `overlay_go_replay_gaps`
  above 0 names a topic whose missing objects the module cannot answer (the
  log line `replay: not answered now` says which and why).
- A lasting `failed` or `retry` on one topic: the log line `GASP: object not
  caught up this round` names the transaction and the error.
- The cursors live in the index: a store restored from a checkpoint pulls
  from the checkpoint's cursors (storage.md, "Backup and restore"), and a
  new store from the beginning; on a topic the anytx retention prunes,
  never further back than it keeps. A
  topic dropped with `store drop-topic` keeps its cursors, so the peers
  refill only the output each cursor sits on; to re-level a topic by replay,
  turn catch-up off on that host for the drop and the replay (no
  `OVERLAY_GASP_PEERS`), and on again after.
- Turning catch-up on anew: the first pull of a topic copies every
  difference between the hosts, and from then on an object submitted to one
  engine directly reaches the others within an interval.
- Cost, measured: about 1,450 objects/s caught up,
  0.69 ms CPU an object on the pulling host, about 0.14 ms a node request on
  the serving one; a round with nothing missing, 7 to 10 ms.
