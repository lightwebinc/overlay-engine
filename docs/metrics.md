# Metrics

Every family is `overlay_go_*`, on `GET /metrics` of the HTTP port. Labelled
series with a bounded label set exist at zero from start.

## R1: per-stage admission time

`overlay_go_admission_stage_seconds{stage}`, one sample per object per stage
that ran (a stage that runs several times for one object, such as a payload per
admitted output, is summed into one sample).

| stage | What it times |
| --- | --- |
| `parse` | BEEF bytes to a transaction graph (`transaction.ParseBeef`) |
| `merkle` | Time pkg/spv spent asking the chain tracker for merkle roots and the tip |
| `scripts` | The rest of pkg/spv: scripts, amounts, structure, and its own parse of the bytes |
| `fee` | Fee of the subject against `OVERLAY_MIN_FEE_SAT_PER_KB` |
| `admit` | Topic managers' `IdentifyAdmissibleOutputs`, all topics |
| `payload` | Payload publication (outside the commit transaction) |
| `commit` | The `overlay-admission-v1` commit transaction |

`overlay_go_admission_seconds{result}` is the whole submission inside the host.
The difference between it and the stage sum is engine work between stages
(fence reads, input lookups, plan building) and waiting for the topic lock.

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

## Submissions, lookups, storage

| Family | Labels | Meaning |
| --- | --- | --- |
| `overlay_go_submits_total` | `result` = ok, malformed, refused, unavailable, pending, error | Every `/submit` |
| `overlay_go_topic_submits_total` | `topic` | Topics named by answered submissions |
| `overlay_go_admissions_total` | `topic` | Outputs admitted (duplicates excluded) |
| `overlay_go_duplicates_total` | `topic` | Submissions of a transaction the topic already held |
| `overlay_go_topic_failures_total` | `topic` | Topic manager errors (the text goes to the log) |
| `overlay_go_verify_total` | `result`, `reason` | pkg/spv verdicts |
| `overlay_go_lookups_total` | `result` = ok, malformed, error | Every `/lookup` |
| `overlay_go_commit_conflicts_total` | | Commits that met a stale topic fence and were submitted afresh |
| `overlay_go_admission_recoveries_total` | `state` = committed, aborted, pending | Pending admissions the host reconciled |
| `overlay_go_reconcile_heights_total` | `result` = ok, unknown, error | `ReconcileMerkleRoot` calls (unknown: the header store lacks that height) |
| `overlay_go_reconcile_tip_height` | | Highest tip reconciled |
| `overlay_go_ready` | | 1 while storage and the chain tracker answer |
| `overlay_go_build_info` | `version`, `engine`, `engine_version`, `go_sdk`, `bridge_spv` | Always 1 |
