# Modules

A module mounts topic managers and lookup services written to bcommon's
engine-neutral contract (`github.com/lightwebinc/bcommon/module`:
`TopicManager`, `LookupService`, their payloads, `Host`, `Module`). The
contract is the Go twin of the TypeScript package's engine types, expressed
in go-sdk's types, and imports no engine; `pkg/module` here holds the
registry, the runtime `Host` (topics, storage, registry, log) and the
adapters that make a contract manager an `engine.TopicManager` and a
contract service an `engine.LookupService`. A module is a thin adapter over
its application's Go core.

```go
package bsecret

import (
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

func init() { module.Register("bsecret", New) }

func New(h module.Host) (module.Module, error) {
	return module.Module{
		Topics:  map[string]bmodule.TopicManager{"tm_bsecret": manager{}},
		Lookups: map[string]bmodule.LookupService{"ls_bsecret": lookup{store: h.Storage}},
	}, nil
}
```

A module that needs nothing of the runtime host beyond the contract takes
a `bmodule.Host` instead and registers through `module.Adapt`. Optional
members of the TypeScript contract are optional interfaces here, asserted
by the adapter: `InputIdentifier` (needed inputs), `SpendListener`,
`RetentionListener` and `Restorer` (an index rebuilt at startup from the
host's unspent rows on the topics its module manages, run by
`Mounted.Restore` before the engine serves; a topic no restorer reads, such
as anytx's load topics, is never read at start, and a module that manages
no topic is handed every carried topic's rows). A
lookup service's `AdmissionMode` and `SpendNotificationMode` say which shape
the adapter hands it; the engine itself always hands Atomic BEEF.

The binary imports the package (blank import in `cmd/overlay-engine`) and
`OVERLAY_MODULES` names it. `module.Mount` refuses a name not compiled in, a
topic the host does not carry, a topic or lookup name claimed twice, and a
carried topic no module manages.

Rules a module keeps:

- Never return an error for an object that is merely not yours: an empty
  admission is the answer. An error fails the whole submission and counts in
  `overlay_go_topic_failures_total`.
- Metrics use the module's own prefix on `Host.Registerer`, never `overlay_go_`.
- Background work (a terms route, a retention or drop tick) starts with
  `Host.Go`: its context ends when the host closes, and the host waits for
  it (at most 10 s) before it closes the store, so no tick reaches a closed
  index.
- State a module keeps beside the store lives in one directory, named by
  `<MODULE>_STATE_DIR` (or listed in `OVERLAY_STATE_DIRS`), whose files are
  only ever appended to or replaced whole by a rename (a journal, a ledger,
  a state file written to a temporary name and renamed): a checkpoint takes
  each file's length at the instant of the index and copies that many
  bytes, which is exact only for such files, and `store restore` puts the
  directory back with the index (storage.md, "Backup and restore"). Every
  module mounted today keeps the rule; a module that rewrote a file in place
  would need a hook of its own first.
- The engine runs its ordinary path over `pkg/store` (ruling R-h), so every
  admitted output reaches `OutputAdmittedByTopic` as Atomic BEEF, and a
  `Restorer` is handed the unspent rows of its module's topics before the
  engine serves (the outbox note of go-engine-migration.md §13 belonged to
  the MongoDB skeleton). Anything else it needs at restore (a spent funding
  output, another topic's row) it reads through the seam's `FindOutput`.
- A module whose index is costly to restore can take a change of some of
  its settings in place on a reload. Its factory calls
  `module.Host.TakeChanges(keys, changer)`:

  | Part | What it does |
  | --- | --- |
  | `keys` | The settings it can change in place; a change to any other setting builds the module afresh |
  | the changer | Turns the new settings into a `module.Change`, or returns nil to be built afresh, or an error to refuse the reload. It must not change the module |
  | `Change.Module` | The module under the new settings, merged as a build is. The engine reads only the module's topics and lookup names from it |
  | `Change.Topics` | The topics the change adds. Each must be managed by `Change.Module` and not by the module as it runs; otherwise the engine builds the module afresh, so it never hands a module rows it already holds |
  | `Change.Apply` | Is handed the unspent rows of `Change.Topics`, and forgets on its own what it held for the topics `Change.Module` no longer manages: the engine names no removed topic |

  The engine keeps the module's background work and in-memory index. A
  failed `Apply`, or a next layer that fails to build after it ran, builds
  the module afresh.

  Admissions are held from before the rows are read until `Apply` returns,
  so no admission reaches the module meanwhile. Everything else runs
  concurrently with `Apply`, and the module must make its change safe
  against it:

  - lookups, which the previous layer goes on answering;
  - a topic manager's `Precheck`, which the pipeline runs before the
    hold's gate;
  - the module's own background work.

  The `inplace` module in `integration/inplace_test.go` is the reference:
  its changer compares with what the last `Apply` made the module and
  changes nothing itself.
- An object catch-up brings from a peer ([catch-up.md](catch-up.md)) takes
  the same path: the manager sees it as a submission (the bytes in
  `Submission(ctx)` are the transaction with the ancestry SPV needs, as
  catch-up assembled it, not the peer's original wire form) and the lookup
  service is notified as for any admission. An application whose topics
  must never be synchronized unordered (a chain joined by replay) is listed
  in `internal/catchup` `replayOnly` by topic prefix, with its spec rule;
  GASP then neither pulls nor serves its topics.
- Such an application repairs them by ordered replay instead (ruling R-o,
  [catch-up.md](catch-up.md), "Ordered replay"): its lookup service is a
  `bcommon/module.Replayer` (Go only, no TypeScript twin), which
  `module.Mount` finds on the module that manages a replay-only topic
  (`Mounted.Replayers`). Each round it is called with the peer's lookup
  service (`Ask`, POST `/lookup`) and the host's own record of what the
  topic applied (`Applied`), and answers objects to submit, in order, each
  token in the BEEF of the token and its parent, bounded per call and
  resumed by a cursor; `bcommon/replay` is the walk it is built on. bsecret,
  bstore, borg and bchat implement it; bweb and bdns are replay-only without one
  (its records arrive through interest), so its topics are not repaired.
- **A refusal** is an error a topic manager returns that implements
  `module.Refusal` (`Refused() bool` true): `/submit` answers it 400 and
  counts it `refused`. Any other error a manager returns is answered 500, a
  fault of the host.
- A manager that decides on the wire form reads the submission's bytes as
  they arrived from `bcommon/module.Submission(ctx)`; the pipeline puts them
  there, because the engine hands a manager a parsed BEEF merged with what
  the host already holds.
- A manager whose verdict reads nothing the topic holds but the previous
  coins may also have `Precheck(ctx) context.Context` (`pkg/module`
  `Prechecker`, found by `module.Mount` without the module importing this
  package): the pipeline calls it with the submission's context after SPV
  and before it takes the topic's lock, and the context it returns reaches
  `IdentifyAdmissibleOutputs` under the lock, where the manager finishes the
  verdict with the previous coins. The rules' work leaves the lock's hold.
  It must count, log and store nothing (a duplicate is prechecked but never
  shown to the manager). bstore's records manager has it.
- A service that hydrates its own answer and must carry an output's context
  (bsecret's inclusion paths) answers an output-list whose `Result` is a
  `[]bcommon/module.HydratedOutput`; the HTTP surface renders `context` from
  it, as the TypeScript engine renders a formula's context.
- The restore seam's storage also deletes (`DeleteOutput`), forgets that a
  topic applied a transaction (`DeleteAppliedTransaction`, so a dropped
  object offered again is decided afresh) and says whether it did
  (`DoesAppliedTransactionExist`, so a drop decided while the engine admits
  the object waits for the engine's record), for a service that drops what
  it indexed (bsecret's rows, bstore's retention and retractions); a service
  asserts for each.

## Mounted modules

| Name | Topics | Lookup | Source |
| --- | --- | --- | --- |
| `anytx` | every carried topic, or `OVERLAY_ANYTX_TOPICS` | `ls_anytx` | `modules/anytx` (reference, parity oracle) |
| `bbox` | `tm_bbox_<office>` for each office in `BBOX_OFFICES` | `ls_bbox`, and its terms route on `BBOX_LISTEN` (8290 on a Go host), where `history` is sold | `github.com/lightwebinc/bbox/module`, registered by `modules/bbox`; configured by the same `BBOX_` variables as the TypeScript module (bbox `docs/host.md`), with `BBOX_STATE_DIR` (the outpoint rows, kept for the host's life, and the payment ledger) on the host's local disk, and `BBOX_JOURNAL_SYNC_MS`, its rows journal's group commit window (default 100 ms). GASP carries its topics (no replay-only row in bbox's frozen spec) |
| `borg` | `tm_borg_<hall>` for each hall in `BORG_HALLS` | `ls_borg`, and its terms route on `BORG_LISTEN` (8291 on a Go host), where `history` is sold; `ls_borg` is also a replayer (ordered replay of the `tm_borg_` topics, [catch-up.md](catch-up.md)) | `github.com/lightwebinc/borg/module`, registered by `modules/borg`; configured by the same `BORG_` variables as the TypeScript module (borg `docs/host.md`), with `BORG_STATE_DIR` (the rows journal, kept for the host's life, and the payment ledger) on the host's local disk, `BORG_JOURNAL_SYNC_MS`, its rows journal's group commit window (default 100 ms), and `BORG_ASSET_URL` (or `BORG_CHAIN`) the chain source a replay reads a chain's first token's parent from |
| `bchat` | `tm_bchat_<ws>` for each workspace in `BCHAT_WORKSPACES` | `ls_bchat`, and its terms route on `BCHAT_LISTEN` (8293 on a Go host), where `history`, `export`, `chain` and `search` are sold; `ls_bchat` is also a replayer (ordered replay of the `tm_bchat_` topics, [catch-up.md](catch-up.md)) | `github.com/lightwebinc/bchat/module`, registered by `modules/bchat`; configured by the same `BCHAT_` variables as the TypeScript module (bchat `docs/host.md`), with `BCHAT_STATE_DIR` (the rows journal and the admission counter, kept for the host's life, and the payment ledger) on the host's local disk, `BCHAT_JOURNAL_SYNC_MS`, its rows journal's group commit window (default 100 ms), and `BCHAT_ASSET_URL` (or `BCHAT_CHAIN`) the chain source a replay reads a workspace's first token's parent from |
| `blogs` | `tm_log_<stream>` for each stream in `BLOGS_STREAMS` | `ls_log` (no priced class, so no terms route) | `github.com/lightwebinc/blogs/module`, registered by `modules/blogs`; configured by the same `BLOGS_` variables as the TypeScript module (blogs `docs/host.md`), with `BLOGS_STATE_DIR` (retention only) on the host's local disk |
| `bsecret` | `tm_bsecret_<crypt>` for each crypt in `BSECRET_CRYPTS` | `ls_bsecret`, and its terms route on `BSECRET_LISTEN` | `github.com/lightwebinc/bsecret/module`, registered by `modules/bsecret`; configured by the same `BSECRET_` variables as the TypeScript module (bsecret `docs/host.md`), with `BSECRET_STATE_DIR` on the host's local disk, and `BSECRET_JOURNAL_SYNC_MS`, its rows journal's group commit window (default 100 ms) |
| `bstore` | `tm_bstore_<bucket>` for each bucket in `BSTORE_BUCKETS`, and `tm_bstoreblob_<bucket>` where `OVERLAY_TOPICS` names one (refuses everything) | `ls_bstore`, and its terms route on `BSTORE_LISTEN` (8294 on a Go host) | `github.com/lightwebinc/bstore/module`, registered by `modules/bstore`; configured by the same `BSTORE_` variables as the TypeScript module (bstore `docs/host.md`), with `BSTORE_STATE_DIR` on the host's local disk, and `BSTORE_JOURNAL_SYNC_MS`, its rows journal's group commit window (default 100 ms) |
| `bdns` | `tm_bdns_<z>` for each record set or origin in `BDNS_ZONES` (identifiers, lower-case hex) | `ls_bdns`, through `/lookup` | `github.com/lightwebinc/bdns/module`, registered by `modules/bdns`; proofs checked against `BDNS_HEADERS_URL` (or `OVERLAY_CHAIN_TRACKER_URL` when it is a URL); `BDNS_MAX_BEEF`; a bdns topic is never synchronized (`OVERLAY_SYNC_PEERS` naming one is refused) |
| `bweb` | `tm_bweb_<site>` for each site in `BWEB_SITES` (site ids, lower-case hex) | `ls_bweb`, through `/lookup` | `github.com/lightwebinc/bweb/module`, registered by `modules/bweb`; proofs checked against `BWEB_HEADERS_URL` (or `OVERLAY_CHAIN_TRACKER_URL` when it is a URL); `BWEB_MAX_BEEF`; a bweb topic is never synchronized (`OVERLAY_SYNC_PEERS` naming one is refused) |
| `finger` | `tm_finger` | `ls_finger` (no priced class, so no terms route) | `github.com/lightwebinc/bfinger/module`, registered by `modules/finger`; no configuration (a host that mounts it must carry `tm_finger`); its index is in memory, rebuilt from the store at start |

`OVERLAY_MODULES=anytx,bbox,bchat,bdns,blogs,borg,bsecret,bstore,bweb,finger` with `OVERLAY_ANYTX_TOPICS`
naming every carried topic but the `tm_bbox_`, `tm_bchat_`, `tm_bdns_`, `tm_borg_`, `tm_log_`, `tm_bsecret_`, `tm_bstore_`,
`tm_bstoreblob_` and `tm_bweb_` ones and `tm_finger` mounts all ten. A topic anytx managed before
(its rows are anytx's admissions) is handed to an application module with
`overlay-engine store drop-topic` while the engine is stopped, then leveled
by replay through `/submit` ([storage.md](storage.md)). anytx admits every
output, so a bstore topic left to
it would admit anything; a topic two modules claim is refused at mount.
