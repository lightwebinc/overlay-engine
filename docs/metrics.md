# Metrics

Every family of the host is `overlay_go_*`, on `GET /metrics` of the HTTP
port; a mounted module's own families (`bstore_*`, `bbox_*` ...) are served
there too, under its own prefix ([modules.md](modules.md)) and documented with
its application. Labeled
series with a bounded label set exist at zero from start.

## Per-stage admission time

`overlay_go_admission_stage_seconds{stage,module}`, one sample per object per
stage that ran (a stage that runs several times for one object, such as a
store write per topic, is summed into one sample).

| stage | What it times |
| --- | --- |
| `parse` | BEEF bytes to a transaction graph (`transaction.ParseBeef`) |
| `merkle` | Time pkg/spv spent asking the chain tracker for merkle roots and the tip |
| `scripts` | The rest of pkg/spv: scripts, amounts, structure, and its own parse of the bytes (structure and parse alone under an accepted bridge marker) |
| `fee` | Fee of the subject against `OVERLAY_MIN_FEE_SAT_PER_KB` |
| `lock` | Waiting for the submission's topic locks (one admission at a time per topic) |
| `admit` | Topic managers' `IdentifyAdmissibleOutputs`, all topics, and a `Prechecker` manager's `Precheck` before the lock (modules.md) |
| `payload` | The BEEF blob write (temp file + rename) |
| `commit` | The index writes: rows, spends, consumed-by, applied markers |
| `notify` | Lookup services told of admitted and spent outputs (the engine tells every mounted service of every output; a service's own indexing, a journal write for example, runs here) |

`module` is the module that mounts the submission's topics (`OVERLAY_MODULES`
names: `anytx`, `bstore` ...), `multi` when its topics belong to more than one
module, and `none` for a topic no module mounts (a host never answers one).
The label set is bounded by the mounted modules, and every module's series
exist at zero from start.

`overlay_go_admission_seconds{result,module}` is the whole submission inside
the host. The difference between it and the stage sum is engine work between
stages: reading the inputs' rows and BEEF (`overlay_go_store_op_seconds`
`get`, `blob_get`, `applied_exists`) and merging them into the object.
`applied_exists` is one index read per topic per submission: the host's
duplicate count and the engine's own question share a per-submission memo.

## Per-object work

Histograms, one sample per object that parsed (their `_sum` and `_count` are
the counters):

- `overlay_go_object_transactions`: transactions in the object
- `overlay_go_object_script_inputs`: input scripts executed (inputs of unproven transactions); 0 for an object whose scripts an accepted bridge marker waived ([bridge-trust.md](bridge-trust.md))
- `overlay_go_object_ancestor_depth`: longest chain of unproven ancestors below the subject

## CPU attribution

- `overlay_go_process_cpu_seconds_total`, `overlay_go_process_resident_memory_bytes`, ...: the kernel's view
- `overlay_go_cpu_seconds_total{class}`: the Go runtime's split (`user` is application code, then `gc`, `scavenge`, `idle`, `total`), estimates refreshed at each GC
- `overlay_go_goroutines`, `overlay_go_gc_cycles_total`, `overlay_go_heap_live_bytes`, `overlay_go_gomaxprocs`

## Submissions, lookups

| Family | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_submits_total` | `result` = ok, malformed, refused, unavailable, pending, error | Every `/submit` (`pending`: a topic manager cannot take the object yet and the sender should ask again) |
| `overlay_go_topic_submits_total` | `topic` | Topics named by answered submissions |
| `overlay_go_admissions_total` | `topic` | Outputs admitted (duplicates excluded) |
| `overlay_go_duplicates_total` | `topic` | Submissions of a transaction the topic already held (answered with empty arrays) |
| `overlay_go_topic_failures_total` | `topic` | Topic manager errors (the text goes to the log); a manager's refusal (`pkg/module` `Refusal`) is not one: it counts as `refused` in `overlay_go_submits_total`, and a deferral (`Deferral`) as `pending` |
| `overlay_go_verify_total` | `result`, `reason` | pkg/spv verdicts. `error`/`not_yet`: a proof names a block the header source does not hold for certain yet ([configuration](configuration.md#the-header-source)) |
| `overlay_go_bridge_marker_total` | `result` = accepted, disabled, not_loopback, bad_mac | The bridge's SPV marker on `/submit` ([bridge-trust.md](bridge-trust.md)): accepted = the object's scripts were skipped; any other result verified it in full |
| `overlay_go_submit_limited_total` | `budget` = requests, bytes | `/submit` requests answered 429 by the per-client budget ([configuration.md](configuration.md#submit-budget)): the request rate or the byte rate. Not counted in `overlay_go_submits_total`: the request was refused before it was read |
| `overlay_go_lookups_total` | `result` = ok, malformed, error | Every `/lookup` |
| `overlay_go_reconcile_heights_total` | `result` = ok, unknown, error | `ReconcileMerkleRoot` calls (unknown: the header store lacks that height) |
| `overlay_go_reconcile_tip_height` | | Highest tip reconciled |
| `overlay_go_ready` | | 1 while storage and the chain tracker answer |
| `overlay_go_reloads_total` | `result` | reloads of the topic settings ([configuration.md](configuration.md#reload)): `ok`, `unchanged` (nothing to do: the host and its catch-up round run on), `rolled_back` (the next layer did not build; the previous settings serve), `error` (the settings did not load) |
| `overlay_go_reload_held_seconds` | | how long the last reload that changed something held admissions |
| `overlay_go_build_info` | `version`, `engine`, `engine_version`, `go_sdk`, `bridge_spv`, `sig_verifier` | Always 1; `sig_verifier` is `OVERLAY_SIG_VERIFIER` (decred or sdk) |

## Panics

A Go panic ends the whole process, and with it every application the host
mounts. The host recovers a panic where it calls a module and in its own
loops, so one module's bug costs that call and nothing else. Every
recovered panic is logged at error level (`PANIC recovered`, with the
module, where, the value and the stack) and counted; none is silent. Any
rise is a bug to fix: alert on `increase(overlay_go_panics_total[10m]) > 0`.

| Family | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_panics_total` | `module` (a mounted module, or `host`), `where` | Panics recovered. For a module: `build` (its factory), `restore`, `change` (a change of settings in place), `background`, `manager` (a topic manager), `precheck`, `lookup`, `notify` (a lookup service told of an output), `replay`. For `host`: `http` (a route), `probe`, `reconcile`, `retention`, `prune`, `gasp`, `replay`, `shed_watch`, `catchup_hold` |
| `overlay_go_module_failed` | `module` | 1 for a module whose background work (its terms route, its retention tick) ended in a panic and no longer runs; 0 again once the module is built again |

What happens to the unit that panicked:

| Where | Then |
| --- | --- |
| A topic manager, a precheck, a lookup service | That request answers 500 (`/submit`, `/lookup`); a catch-up object counts `failed`. The topic's lock is released and the next request is served. |
| A notification of a lookup service | An error to the engine, as any notification error: the submission that admitted the output answers 500, whichever module's topic it was for (every lookup service is told of every admitted output). Not undone: see [modules.md](modules.md), "Conventions". |
| A module's factory, restore or change in place | The module did not build: at start the host stops with the error (exit status 2), as for any module that does not build; at a reload the previous settings serve again (`rolled_back`). |
| A module's background work | It ends and is not run again (what it left half done is the module's to know): `overlay_go_module_failed` is 1 until a restart or a reload that rebuilds the module. Its topic managers and lookup services still serve, and so does every other module; `/readyz` is unchanged. |
| The admission of one catch-up object (GASP or replay) | That object counts `failed`, an attempt like any other failure: after five rounds it is skipped, so an object that panics every time cannot hold its topic. |
| A replayer; a GASP pull or a replay walk outside an object's admission | That topic's pull or walk counts `error` and the round goes on with the next topic. A GASP pull's cursor has not moved, so the next round pulls the same again; a replay walk's cursor moves with each answer, so the next round goes on from the last answer it took. |
| A route (`http`) | 500 `{"error":"internal error"}`. If the answer had already begun, no second answer is written: the connection is cut. |
| A host loop (probe, reconcile, retention, prune, catch-up, shed watch, hold) | The loop runs again after 1 s, then twice as long after each further panic, up to 5 minutes. |

Recovery is not a rollback: what the call wrote before it panicked stays
written, exactly as when it returns an error. Every lock the recovered
paths take is released on the way out.

Not recovered, on purpose: the store's write-ahead log sync loop (a host
that stopped syncing its log without saying so is worse than one that
restarts) and the reload sequence outside the modules' code (a reload
that failed halfway has no host to serve).

## Storage

| Family | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_store_info` | `index`, `blobs` | Always 1; the backends opened (`pebble` or `sqlite`, `file`) |
| `overlay_go_store_op_seconds` | `op` | Histogram per store operation: `blob_put`, `blob_get`, `insert`, `get`, `by_txid`, `scan`, `delete`, `spend`, `consumed_by`, `update_beef`, `block_height`, `applied`, `applied_exists`, `reconcile`, `checkpoint` |
| `overlay_go_store_wal_syncs_total`, `overlay_go_store_wal_sync_seconds` | | Write-ahead log syncs: one per timer tick that followed a write (`OVERLAY_STORE_WAL_SYNC_MS`), or one per batch at 0 |
| `overlay_go_store_blob_torn_total` | `reason`, `result` | Torn blobs ([storage.md](storage.md), "Power loss and torn blobs"). `reason`: `empty`, `zeros`, `short` (clearly torn: a power loss with `OVERLAY_STORE_BLOB_FSYNC` off), `unparseable` (never repaired: look at it), `absent` (`store check -repair` only). `result`: `repaired` (at a start, or by `store check -repair`), `skipped` (a read that met one and served nothing of it). `skipped` rising while the engine serves, or any `unparseable`, wants a look |
| `overlay_go_store_retention_runs_total` | `result` = ok, error | Block retention passes |
| `overlay_go_store_retention_run_seconds` | | Time of one pass |
| `overlay_go_store_retention_blobs_unlinked_total`, `overlay_go_store_retention_bytes_unlinked_total` | | Blobs and bytes unlinked: the transaction spent and proven at least N blocks below the tip; index rows stay |
| `overlay_go_store_retention_candidates` | | Transactions whose outputs are all spent and whose blob is still held after the last pass (not yet deep enough, or retention off) |
| `overlay_go_store_checkpoints_total` | `result` = ok, error | Checkpoints (the index, the module state directories, the blobs) written through `/admin/checkpoint` or the CLI |
| `overlay_go_store_checkpoint_pause_seconds` | | Histogram: how long a checkpoint held admissions and every other index write (in-flight admissions leaving the engine, the index copy, a link per state file) |
| `overlay_go_store_prune_runs_total` | `result` = ok, error | Passes of the anytx retention (`OVERLAY_ANYTX_KEEP_HOURS`), timed and asked |
| `overlay_go_store_prune_run_seconds` | | Time of one pass, its rests between batches included |
| `overlay_go_store_pruned_outputs_total`, `overlay_go_store_pruned_applied_total` | `topic` | Output rows and applied records the retention removed |
| `overlay_go_store_pruned_transactions_total`, `overlay_go_store_pruned_blob_bytes_total` | | Transactions forgotten (nothing left referring to them: meta and blob removed) and the blob bytes |
| `overlay_go_store_prune_oldest_seconds` | `topic` | Age of the oldest row a pruned topic holds after the last pass (0: none); stays under the keep while the retention keeps up |
| `overlay_go_store_gc_runs_total` | `mode` = dry-run, delete; `result` = ok, error | `store gc` runs |
| `overlay_go_store_gc_removed_total`, `overlay_go_store_gc_bytes_total` | `class` = dropped, rowless, unreferenced, meta, temp | What gc removed (storage.md, "store gc") |

## Profiling

With `OVERLAY_PPROF_LISTEN` set (a loopback `host:port`; off by default), the
host serves `net/http/pprof` there: `/debug/pprof/profile?seconds=N` (CPU),
`allocs`, `heap`, `goroutine`, `block`, `mutex`, `threadcreate`, `trace`. The
listener never binds a non-loopback address: profiles carry code paths and
memory contents and the endpoint has no authentication, so a collector runs on
the same machine (a continuous profiler's agent scraping the endpoint, or
`go tool pprof` over ssh). Setting it also turns on block profiling (every
blocking event of 10 us or more, a shorter one in proportion to its length)
and mutex profiling (one contention event in 10), the low-overhead rates
continuous profilers use; unset, the runtime records neither.

## Catch-up (GASP)

[catch-up.md](catch-up.md). Series per peer and per topic GASP carries exist
at zero from start.

| Family | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_gasp_syncs_total` | `peer`, `result` = ok, incomplete, peer-error, error | Pulls of one topic from one peer: `ok` every listed output held or decided and the cursor at the end; `incomplete` an object got no verdict, the cursor holds before it; `peer-error` the list could not be read; `error` this host's cursor could not be read or written |
| `overlay_go_gasp_objects_total` | `topic`, `result` = admitted, duplicate, refused, retry, failed, skipped, expired | Missing transactions replayed through the admission path (catch-up.md, "A pull"). They also count in `overlay_go_submits_total`, `overlay_go_admissions_total` and the stage histograms, like any submission; `expired` ones (older than the topic's anytx retention keeps) are never fetched |
| `overlay_go_gasp_nodes_fetched_total` | `peer` | Nodes (transactions) fetched from a peer: missing transactions and the unproven ancestors this host did not hold |
| `overlay_go_gasp_sync_lag_seconds` | `topic`, `peer` | Seconds since the last pull of the topic from the peer that ended `ok` (since start before the first): the bound on how long a missing object stays missing |
| `overlay_go_gasp_sync_seconds` | | Histogram: one pull, every page and replay included |
| `overlay_go_gasp_served_total` | `route` = sync, node; `result` = ok, malformed, unknown-topic, replay-only, not-found, forbidden, limited, error | The peer routes answered: `forbidden` a caller outside `OVERLAY_GASP_ALLOW`, `limited` its request budget spent |
| `overlay_go_gasp_peers` | | Peers configured; 0 is no catch-up |

### Catch-up rounds

[catch-up.md](catch-up.md), "A round". A round is every topic from every
peer: its GASP pulls, then its replay walks. The per-peer series exist at
zero from start.

| Series | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_catchup_round_seconds` | `kind` = gasp, replay | Histogram: one round's part, every pull (gasp) or every walk (replay) of every topic from every peer. Against `OVERLAY_GASP_INTERVAL_SECONDS` it says whether rounds keep up; a round that was stopped, or that went on from where a reload left the one before, is not observed |
| `overlay_go_catchup_round_requests` | `kind` = gasp, replay | Histogram: the requests that part asked its peers (lists and nodes; replay questions) |
| `overlay_go_catchup_requests_total` | `peer`, `result` = ok, failed, set-aside | Requests a round asked a peer: `ok` the peer answered and the answer was read (whatever it answered below 500), `failed` no answer (refused, reset, timed out, an answer that stalled or broke) or a 5xx, `set-aside` not sent, or ended while in flight, because the peer was set aside for the rest of the round |
| `overlay_go_catchup_requests_in_flight` | | Requests whose answer is awaited or being read now: at most `OVERLAY_GASP_ROUND_PER_PEER` to one peer and `OVERLAY_GASP_ROUND_BUDGET` in all |
| `overlay_go_catchup_peers_set_aside_total` | `peer` | Times the peer was set aside for the rest of a round after `OVERLAY_GASP_PEER_FAILURES` requests in a row got no answer (or as many topics a 5xx, with no good answer in the round). Rising steadily: the peer is down or unreachable from this host |

### Catch-up hold

[catch-up.md](catch-up.md), "The hold". Present from start; they stay 0
with no `OVERLAY_GASP_SHED_URL` or with `OVERLAY_CATCHUP_HOLD=false`.

| Series | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_catchup_hold_state` | | 0 open; 1 holding (the bridge shed since its last read, or its engine queue is at least `OVERLAY_CATCHUP_HOLD_FILL_PERCENT` full); 2 open under pressure (a hold reached `OVERLAY_CATCHUP_HOLD_MAX_SECONDS`) |
| `overlay_go_catchup_held_total` | `kind` = gasp, replay | Catch-up admissions that waited for the hold |
| `overlay_go_catchup_held_seconds_total` | `kind` = gasp, replay | Seconds they waited. One admission for each topic being caught up may wait at once, so its rate can pass 1; above 0 it says catch-up stood aside |
| `overlay_go_catchup_hold_maxed_total` | | Holds that reached the maximum: the bridge stayed overloaded past the bound and catch-up ran anyway |
| `overlay_go_catchup_hold_signal_errors_total` | | Failed reads of the bridge's `/metrics`; the hold fails open |
| `overlay_go_catchup_bridge_queue_fill` | | The bridge's engine queue fill at the last read, 0 to 1 |

### Ordered replay

[catch-up.md](catch-up.md), "Ordered replay". Series per peer and per topic
a module repairs by replay exist from start (preset) when peers are
configured.

| Series | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_replay_rounds_total` | `peer`, `result` = ok, incomplete, peer-error, error | One topic's replay from one peer in a round: `ok` the walk ended and every object it answered got a verdict; `incomplete` the round's question budget ran out first, or an object got no verdict (the walk goes on next round); `peer-error` the peer did not answer a question; `error` the replayer failed |
| `overlay_go_replay_objects_total` | `topic`, `kind` (the module's: token, entry, carrier, ad, hold, front, outcome, grant, policy, wrap, sweep, terms, advertisements, leaves, member, challenge, finding, host), `result` = admitted, duplicate, refused, retry, failed, waiting, skipped | Objects a replayer answered, submitted through the admission path (they also count in `overlay_go_submits_total` and the stage histograms): `waiting` not submitted because an object it needs first (its parent token) was not admitted; `skipped` failed in five walks, not submitted again for an hour |
| `overlay_go_replay_questions_total` | `peer`, `result` = ok, refused | Questions asked of a peer's lookup service (the application's own free classes); `refused` the peer answered an error |
| `overlay_go_replay_gaps` | `topic`, `peer` | What the last finished walk found the peer holding and this host lacking that the replayer could not answer (a chain's first token whose parent, the chain tree, no node view gave; a token whose parent the peer did not answer; one offered and not admitted) |
| `overlay_go_replay_lag_seconds` | `topic`, `peer` | Seconds since the last replay of the topic from the peer that ended `ok` (since start before the first) |
| `overlay_go_replay_round_seconds` | | Histogram: one topic's replay from one peer in a round, every question and submission included |
| `overlay_go_replay_topics` | | Topics repaired by replay; 0 with `OVERLAY_REPLAY=false`, no peers or no replayer |

## Host stamps

`enabled` always; the others with a running [host stamp home](configuration.md#host-stamps):

| Metric | Type | Meaning |
|---|---|---|
| `overlay_go_hoststamp_enabled` | gauge | 1 while the engine keeps host evidence, 0 otherwise (no home, or a home that cannot run) |
| `overlay_go_hoststamp_pool_sats` | gauge | Satoshis in the home's pool: what pays for new sheets |
| `overlay_go_hoststamp_carriers` | gauge | Carried topics with a live carrier |
| `overlay_go_hoststamp_sheets` | gauge | Sheets the live carriers stand on |
| `overlay_go_hoststamp_reclaim_sats{state}` | gauge | Satoshis of closed sheets' stamps: `inflight` (a reclaim sent, not mined), `waiting` (not back yet), `reclaimed` (back in the pool), `abandoned` (lost); reclaimed and abandoned count only the sheets still recorded, not a lifetime total |
| `overlay_go_hoststamp_reclaims_in_flight` | gauge | Reclaims sent and not yet seen mined (0 or 1) |
| `overlay_go_hoststamp_tip_age_seconds` | gauge | Seconds since the header source last gave its tip (0 before the first); sheets are rotated by age from it |
