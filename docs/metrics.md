# Metrics

Every family is `overlay_go_*`, on `GET /metrics` of the HTTP port. Labelled
series with a bounded label set exist at zero from start.

## R1: per-stage admission time

`overlay_go_admission_stage_seconds{stage,module}`, one sample per object per
stage that ran (a stage that runs several times for one object, such as a
store write per topic, is summed into one sample).

| stage | What it times |
| --- | --- |
| `parse` | BEEF bytes to a transaction graph (`transaction.ParseBeef`) |
| `merkle` | Time pkg/spv spent asking the chain tracker for merkle roots and the tip |
| `scripts` | The rest of pkg/spv: scripts, amounts, structure, and its own parse of the bytes |
| `fee` | Fee of the subject against `OVERLAY_MIN_FEE_SAT_PER_KB` |
| `lock` | Waiting for the submission's topic locks (one admission at a time per topic) |
| `admit` | Topic managers' `IdentifyAdmissibleOutputs`, all topics |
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

## R2: per-object work

Histograms, one sample per object that parsed (their `_sum` and `_count` are
the counters):

- `overlay_go_object_transactions`: transactions in the object
- `overlay_go_object_script_inputs`: input scripts executed (inputs of unproven transactions)
- `overlay_go_object_ancestor_depth`: longest chain of unproven ancestors below the subject

## R3: CPU attribution

- `overlay_go_process_cpu_seconds_total`, `overlay_go_process_resident_memory_bytes`, ...: the kernel's view
- `overlay_go_cpu_seconds_total{class}`: the Go runtime's split (`user` is application code, then `gc`, `scavenge`, `idle`, `total`), estimates refreshed at each GC
- `overlay_go_goroutines`, `overlay_go_gc_cycles_total`, `overlay_go_heap_live_bytes`, `overlay_go_gomaxprocs`

## Submissions, lookups

| Family | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_submits_total` | `result` = ok, malformed, refused, unavailable, pending, error | Every `/submit` (`pending` is kept for label stability; the ordinary path never answers it) |
| `overlay_go_topic_submits_total` | `topic` | Topics named by answered submissions |
| `overlay_go_admissions_total` | `topic` | Outputs admitted (duplicates excluded) |
| `overlay_go_duplicates_total` | `topic` | Submissions of a transaction the topic already held (answered with empty arrays) |
| `overlay_go_topic_failures_total` | `topic` | Topic manager errors (the text goes to the log) |
| `overlay_go_verify_total` | `result`, `reason` | pkg/spv verdicts |
| `overlay_go_lookups_total` | `result` = ok, malformed, error | Every `/lookup` |
| `overlay_go_reconcile_heights_total` | `result` = ok, unknown, error | `ReconcileMerkleRoot` calls (unknown: the header store lacks that height) |
| `overlay_go_reconcile_tip_height` | | Highest tip reconciled |
| `overlay_go_ready` | | 1 while storage and the chain tracker answer |
| `overlay_go_build_info` | `version`, `engine`, `engine_version`, `go_sdk`, `bridge_spv` | Always 1 |

## Storage

| Family | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_store_info` | `index`, `blobs` | Always 1; the backends opened (`pebble` or `sqlite`, `file`) |
| `overlay_go_store_op_seconds` | `op` | Histogram per store operation: `blob_put`, `blob_get`, `insert`, `get`, `by_txid`, `scan`, `delete`, `spend`, `consumed_by`, `update_beef`, `block_height`, `applied`, `applied_exists`, `reconcile`, `checkpoint` |
| `overlay_go_store_wal_syncs_total`, `overlay_go_store_wal_sync_seconds` | | Write-ahead log syncs: one per timer tick that followed a write (`OVERLAY_STORE_WAL_SYNC_MS`), or one per batch at 0 |
| `overlay_go_store_retention_runs_total` | `result` = ok, error | Retention passes |
| `overlay_go_store_retention_run_seconds` | | Time of one pass |
| `overlay_go_store_retention_blobs_unlinked_total`, `overlay_go_store_retention_bytes_unlinked_total` | | Blobs and bytes unlinked: the transaction spent and proven at least N blocks below the tip; index rows stay |
| `overlay_go_store_retention_candidates` | | Transactions whose outputs are all spent and whose blob is still held after the last pass (not yet deep enough, or retention off) |
| `overlay_go_store_checkpoints_total` | `result` = ok, error | Checkpoints written through `/admin/checkpoint` or the CLI on a live store |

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

