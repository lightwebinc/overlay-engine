# Modules

A module mounts topic managers and lookup services in the engine. It is a
Go package written to bcommon's engine-neutral contract
([`github.com/lightwebinc/bcommon/module`](https://pkg.go.dev/github.com/lightwebinc/bcommon/module):
`TopicManager`, `LookupService`, their payloads, `Host`, `Module`). The
contract mirrors the TypeScript engine's types, expressed in go-sdk's types,
and imports no engine. `pkg/module` here holds the registry, the runtime
`Host` (topics, storage, registry, log) and the adapters that make a
contract manager an `engine.TopicManager` and a contract service an
`engine.LookupService`.

| Section | For |
| --- | --- |
| [Write a module](#write-a-module) | the contract, with a complete example |
| [Mount it](#mount-it) | a binary that carries your module |
| [Test it](#test-it) | the whole host in process, for your module's tests |
| [Rules a module keeps](#rules-a-module-keeps) | what the host expects of every module |
| [Optional parts](#optional-parts) | restore, spends, replay, in-place changes, prechecks, refusals |
| [Mounted modules](#mounted-modules) | what this binary compiles in |

## Write a module

`modules/example` is a complete module in one file, and
`integration/example_test.go` runs it through the whole host (submit,
lookup, restart) on `pkg/hosttest`. Its parts:

| Part | What it is | In the example |
| --- | --- | --- |
| a factory | `func(bmodule.Host) (bmodule.Module, error)`: called once at start, and again at a reload that changed a setting the module read | `New` |
| topic managers | by topic name; `IdentifyAdmissibleOutputs` answers which outputs of a transaction the topic admits and which previous coins it retains | `manager` on `tm_example` |
| lookup services | by service name; told of every admitted output, asked through `POST /lookup` | `index` as `ls_example` |
| registration | `module.Register(name, factory)` in `init` | `init` |

```go
package example

func init() { module.Register("example", module.Adapt(New)) }

func New(h bmodule.Host) (bmodule.Module, error) {
	return bmodule.Module{
		Topics:  map[string]bmodule.TopicManager{"tm_example": manager{host: h}},
		Lookups: map[string]bmodule.LookupService{"ls_example": &index{held: map[transaction.Outpoint]bool{}}},
	}, nil
}

// The admission rule. The engine has verified the object by SPV first.
func (m manager) IdentifyAdmissibleOutputs(ctx context.Context, beef *transaction.Beef, txid *chainhash.Hash, previousCoins []uint32) (overlay.AdmittanceInstructions, error) {
	ai := overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{}, CoinsToRetain: []uint32{}}
	tx := beef.FindTransactionForSigningByHash(txid)
	if tx == nil {
		return ai, nil // not ours: an empty answer, never an error
	}
	for i, out := range tx.Outputs {
		if carrier(*out.LockingScript) {
			ai.OutputsToAdmit = append(ai.OutputsToAdmit, uint32(i))
		}
	}
	return ai, nil
}
```

What the engine does around it, for one `POST /submit`:

1. parses the BEEF and verifies it by SPV (scripts, amounts, merkle paths
   against the header source), then checks the fee floor;
2. takes the topic's lock (one admission at a time per topic) and calls the
   topic's manager;
3. stores the BEEF and a row per admitted output, marks spent the rows the
   transaction spends;
4. tells every lookup service of every admitted output
   (`OutputAdmittedByTopic`) and, where it listens, of every spend.

A lookup service chooses the shape it is told in: `AdmissionMode`
(`AdmitLockingScript`: outpoint, satoshis, script; or `AdmitWholeTx`: the
Atomic BEEF) and `SpendNotificationMode` (`SpendNone`, `SpendTxid`,
`SpendScript`, `SpendWholeTx`). It answers a question with a freeform
result (its own JSON) or an output list, to which the engine attaches each
output's BEEF. A service that keeps no index of its own can answer from the
engine's storage instead (`module.Host.Storage`; `modules/anytx` does).

A module that needs more of the host than the contract's log and metrics
takes a `module.Host` in its factory and registers without `Adapt`:

| `module.Host` | Use |
| --- | --- |
| `Env()` | the module's settings (environment, and `OVERLAY_ENV_FILE` at a reload). Read them in the factory: a reload keeps a module whose reads are unchanged |
| `CarriedTopics()` | the host's topic list, for a module whose topics follow it |
| `Storage` | the engine's storage |
| `Go(fn)` | background work that ends with the host. A panic in `fn` is recovered and counted, `fn` is not run again and the module is marked failed (`overlay_go_module_failed`); the host and the other modules go on ([metrics.md](metrics.md), "Panics") |
| `TakeChanges(keys, changer)` | settings the module can change in place at a reload |
| `Contract()` | the `bmodule.Host` (log, metrics) to hand an application's own factory |

## Mount it

A module is compiled in: the binary imports its package for the `init`, and
`OVERLAY_MODULES` names which registered modules a host mounts. The host
itself is a library, `pkg/host`: `cmd/overlay-engine/main.go` is one call of
`host.Main` and the imports of the modules this repository carries. To run
your own module, build a binary that imports it:

```go
package main

import (
	"os"

	"github.com/lightwebinc/overlay-engine/pkg/host"

	_ "github.com/lightwebinc/overlay-engine/modules/anytx"
	_ "example.org/you/yourmodule"
)

func main() {
	os.Exit(host.Main(host.Options{Name: "your-host", Version: "1.0.0"}))
}
```

```sh
OVERLAY_MODULES=anytx,yourmodule OVERLAY_TOPICS=tm_demo,tm_yours OVERLAY_ANYTX_TOPICS=tm_demo ...
```

`host.Main` is the whole command line of `overlay-engine` (the host, `store`,
`version`) under your binary's name, with the same settings and exit codes.
A module that does not register in `init` is passed in `Options.Modules`
(a name and a `module.Factory`). The module itself can live in any
repository: it needs only bcommon's `module` and, to register, this
repository's `pkg/module`.

`module.Mount` refuses, at start and at a reload: a name not compiled in, a
topic the host does not carry, a topic or lookup name claimed twice, and a
carried topic no module manages. `anytx` manages every carried topic unless
`OVERLAY_ANYTX_TOPICS` names its own, so a host that mounts another module
beside it sets that.

## Test it

`pkg/hosttest` runs the whole host in process for a module's tests, in the
module's own repository: the engine, the verifier, a file-backed store under
a temporary directory and the HTTP routes, on a stand-in for the header API.

```go
headers := hosttest.NewHeaders(t, 200, map[uint32]chainhash.Hash{100: root})
h := hosttest.New(t, hosttest.Options{
	Modules:  []string{"yourmodule"},
	Settings: map[string]string{"OVERLAY_TOPICS": "tm_yours"},
	Headers:  headers,
})
status, body := h.Submit("tm_yours", beef)
status, body = h.Lookup("ls_yours", `{}`)
h.Restart()
```

| Part | What it is |
| --- | --- |
| `Options.Modules` | the modules to mount, by registered name: the test binary imports your module's package, as a host binary does |
| `Options.Settings` | the settings a deployed host reads from its environment, yours included; the process environment is not read |
| `Headers` | the block roots the host checks proofs against: `Set` adds or replaces one and moves the tip |
| `Submit`, `Lookup`, `Get`, `Post`, `URL` | the host's routes, as a client reaches them |
| `Restart` | the host built again on the same store: what your module restores |
| `Start` | `New` returning the error, to test a setting or a topic your module refuses at start |

The host verifies what it is sent as a deployed one does, so a test submits
transactions whose scripts verify and whose proofs lead to a root the
`Headers` hold. `integration/example_test.go` is a complete test; the
transactions it submits come from this repository's own fixture, where
yours come from your application.

## Rules a module keeps

- Never return an error for an object that is merely not yours: an empty
  admission is the answer. An error fails the whole submission and counts in
  `overlay_go_topic_failures_total`.
- **A refusal** is an error a topic manager returns that implements
  `module.Refusal` (`Refused() bool` true): `/submit` answers it 400 and
  counts it `refused`. A refusal is final: catch-up does not ask again.
- **A deferral** is an error that implements `module.Deferral`
  (`Deferred() bool` true), for an object the manager cannot take yet and
  may take later (a parent not arrived, a proof the host's headers do not
  reach, a bound full for now): `/submit` answers it 503 with `Retry-After`
  and counts it `pending`, and catch-up asks again. bcommon's
  `module.Refused` is both, by its `NotYet` field.
- Any other error a manager returns is answered 500, a fault of the host.
- A manager that reads another topic while it decides (through
  `Host.Storage`, an index of its own, or a lookup) gets an answer that
  depends on arrival order, on concurrency (admissions to two topics run at
  once: each topic has its own lock) and on catch-up order, so two hosts
  can hold different sets of the same objects. Decide on what the object
  itself carries, or at read time. Measured by `internal/a13seam` (build
  tag `a13seam`; the run command is in its package comment).
- A panic in a manager or a lookup service is recovered and handled as an
  error it returned ([metrics.md](metrics.md), "Panics"). Neither is
  transactional. The engine inserts a topic's admitted outputs and marks
  its inputs spent, then notifies the lookup services, then records the
  transaction as applied: a notification that fails or panics leaves the
  outputs inserted and the inputs spent with no applied record, and the
  services notified before it stay notified. A lookup service should fail
  a notification only when it must.
- Metrics use the module's own prefix (through `Host.Metrics()` or
  `Host.Registerer`), never `overlay_go_`.
- Background work (a route of its own, a retention tick) starts with
  `Host.Go`: its context ends when the host closes, and the host waits for
  it (at most 10 s) before it closes the store, so no tick reaches a closed
  index.
- State a module keeps beside the store lives in one directory, named by
  `<MODULE>_STATE_DIR` (or listed in `OVERLAY_STATE_DIRS`), whose files are
  only ever appended to or replaced whole by a rename (a journal, a ledger,
  a state file written to a temporary name and renamed): a checkpoint takes
  each file's length at the instant of the index and copies that many
  bytes, which is exact only for such files, and `store restore` puts the
  directory back with the index ([storage.md](storage.md), "Backup and
  restore"). Every module mounted here keeps the rule; a module that
  rewrote a file in place would need a hook of its own first.
- Every admitted output reaches `OutputAdmittedByTopic` as Atomic BEEF (the
  adapter reshapes it to the mode the service asked for).
- A manager that decides on the wire form reads the submission's bytes as
  they arrived from `bcommon/module.Submission(ctx)`; the pipeline puts them
  there, because the engine hands a manager a parsed BEEF merged with what
  the host already holds.
- An object catch-up brings from a peer ([catch-up.md](catch-up.md)) takes
  the same path: the manager sees it as a submission (the bytes in
  `Submission(ctx)` are the transaction with the ancestry SPV needs, as
  catch-up assembled it, not the peer's original wire form) and the lookup
  service is notified as for any admission.

## Optional parts

Each is an optional interface the adapter or `module.Mount` finds by
assertion; a module leaves out what it does not need.

| Interface | On | What it adds |
| --- | --- | --- |
| `bmodule.InputIdentifier` | topic manager | names inputs the host must fetch before admission |
| `bmodule.SpendListener` | lookup service | told of spends, in its `SpendNotificationMode` |
| `bmodule.RetentionListener` | lookup service | told when a topic no longer retains an output's history |
| `bmodule.Restorer` | lookup service | rebuilds an in-memory index at start from the host's unspent rows |
| `bmodule.Replayer` | lookup service | repairs a replay-only topic from a peer, in order |
| `module.Prechecker` | topic manager | does the part of its verdict that needs no lock before the topic's lock |
| `module.Refusal` | a manager's error | answered 400, not 500; final |
| `module.Deferral` | a manager's error | answered 503 and asked again |

**Restore.** `Mounted.Restore` runs before the engine serves and hands each
restorer the unspent rows of the topics its module manages; a topic no
restorer reads is never read at start, and a module that manages no topic
is handed every carried topic's rows. Anything else a restore needs (a
spent funding output, another topic's row) it reads through the seam's
`FindOutput`. The seam's storage also deletes (`DeleteOutput`), forgets
that a topic applied a transaction (`DeleteAppliedTransaction`, so a
dropped object offered again is decided afresh) and says whether it did
(`DoesAppliedTransactionExist`), for a service that drops what it indexed;
a service asserts for each.

**Replay-only topics.** An application whose topics must never be
synchronized unordered (a chain of tokens, joined by replay) is listed in
`internal/catchup` `replayOnly` by topic prefix; GASP then neither pulls
nor serves its topics. Such an application repairs them by ordered replay
instead ([catch-up.md](catch-up.md), "Ordered replay"): its lookup service
is a `bcommon/module.Replayer`, which `module.Mount` finds on the module
that manages a replay-only topic (`Mounted.Replayers`). Each round it is
called with the peer's lookup service (`Ask`, `POST /lookup`) and the
host's own record of what the topic applied (`Applied`), and answers
objects to submit, in order, each token in the BEEF of the token and its
parent, bounded per call and resumed by a cursor; `bcommon/replay` is the
walk it is built on. bsecret, bstore, borg, bweb and bdns implement it. The
list is compiled in: a new replay-only family is a change to
`internal/catchup/policy.go`.

**A change in place.** A module whose index is costly to restore can take
a change of some of its settings in place on a reload. Its factory calls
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
the module afresh. Admissions are held from before the rows are read until
`Apply` returns, so no admission reaches the module meanwhile. Everything
else runs concurrently with `Apply`, and the module must make its change
safe against it: lookups, which the previous layer goes on answering; a
topic manager's `Precheck`; the module's own background work. The `inplace`
module in `integration/inplace_test.go` is the reference: its changer
compares with what the last `Apply` made the module and changes nothing
itself.

**Precheck.** A manager whose verdict reads nothing the topic holds but the
previous coins may also have `Precheck(ctx) context.Context`: the pipeline
calls it with the submission's context after SPV and before it takes the
topic's lock, and the context it returns reaches
`IdentifyAdmissibleOutputs` under the lock, where the manager finishes the
verdict with the previous coins. It must count, log and store nothing (a
duplicate is prechecked but never shown to the manager). bstore's records
manager has it; `integration/precheck_test.go` shows one.

**Context on an output.** A service that hydrates its own answer and must
carry an output's context answers an output-list whose `Result` is a
`[]bcommon/module.HydratedOutput`; the HTTP surface renders `context` from
it.

## Mounted modules

| Name | Topics | Lookup | Source and settings |
| --- | --- | --- | --- |
| `anytx` | every carried topic, or `OVERLAY_ANYTX_TOPICS` | `ls_anytx` | `modules/anytx` (reference) |
| `bbox` | `tm_bbox_<office>` for each office in `BBOX_OFFICES` | `ls_bbox`, and its terms route on `BBOX_LISTEN`, where `history` is sold | [bbox](https://github.com/lightwebinc/bbox) `module`; `BBOX_` variables (bbox `docs/host.md`), `BBOX_STATE_DIR` (the outpoint rows and the payment ledger) on local disk, `BBOX_JOURNAL_SYNC_MS` (group commit window, default 100 ms). GASP carries its topics |
| `bdns` | `tm_bdns_<z>` for each record set or origin in `BDNS_ZONES` (identifiers, lower-case hex) | `ls_bdns`; a replayer | [bdns](https://github.com/lightwebinc/bdns) `module`; proofs checked against `BDNS_HEADERS_URL` (or `OVERLAY_CHAIN_TRACKER_URL` when it is a URL); `BDNS_MAX_BEEF`; `BDNS_CHAIN` (`woc:main`, `woc:test` or `asset:URL`), the chain view a replay reads a chain's first token's parent from; `BDNS_NETWORK` (`main` by default, `test`, `regtest`, `teratestnet`), the activation heights an unmined token's scripts run under (a low-height chain such as a lab or development chain takes `regtest`) |
| `blogs` | `tm_log_<stream>` for each stream in `BLOGS_STREAMS` | `ls_log` | [blogs](https://github.com/lightwebinc/blogs) `module`; `BLOGS_` variables (blogs `docs/host.md`), `BLOGS_STATE_DIR` (retention only) on local disk. GASP carries its topics |
| `borg` | `tm_borg_<hall>` for each hall in `BORG_HALLS` | `ls_borg`, and its terms route on `BORG_LISTEN`, where `history` is sold; a replayer | [borg](https://github.com/lightwebinc/borg) `module`; `BORG_` variables (borg `docs/host.md`), `BORG_STATE_DIR` (the rows journal and the payment ledger) on local disk, `BORG_JOURNAL_SYNC_MS`, and `BORG_ASSET_URL` (or `BORG_CHAIN`), the chain source a replay reads a chain's first token's parent from |
| `bsecret` | `tm_bsecret_<crypt>` for each crypt in `BSECRET_CRYPTS` | `ls_bsecret`, and its terms route on `BSECRET_LISTEN`; a replayer | [bsecret](https://github.com/lightwebinc/bsecret) `module`; `BSECRET_` variables (bsecret `docs/host.md`), `BSECRET_STATE_DIR` on local disk, `BSECRET_JOURNAL_SYNC_MS` |
| `bstore` | `tm_bstore_<bucket>` for each bucket in `BSTORE_BUCKETS`, and `tm_bstoreblob_<bucket>` where `OVERLAY_TOPICS` names one (refuses everything) | `ls_bstore`, and its terms route on `BSTORE_LISTEN` (port 8294 by default); a replayer | [bstore](https://github.com/lightwebinc/bstore) `module`; `BSTORE_` variables (bstore `docs/host.md`), `BSTORE_STATE_DIR` on local disk, `BSTORE_JOURNAL_SYNC_MS` |
| `bweb` | `tm_bweb_<site>` for each site in `BWEB_SITES` (site ids, lower-case hex) | `ls_bweb`; a replayer | [bweb](https://github.com/lightwebinc/bweb) `module`; proofs checked against `BWEB_HEADERS_URL` (or `OVERLAY_CHAIN_TRACKER_URL` when it is a URL); `BWEB_MAX_BEEF`; `BWEB_ASSET_URL` (or `BWEB_CHAIN` with `BWEB_WOC_KEY`), the chain source a replay reads a site's first token's parent from |
| `finger` | `tm_finger` | `ls_finger` | [bfinger](https://github.com/lightwebinc/bfinger) `module`; no configuration (a host that mounts it must carry `tm_finger`); its index is in memory, rebuilt from the store at start |

`OVERLAY_MODULES=anytx,bbox,bdns,blogs,borg,bsecret,bstore,bweb,finger`
with `OVERLAY_ANYTX_TOPICS` naming every carried topic but the `tm_bbox_`,
`tm_bdns_`, `tm_borg_`, `tm_log_`, `tm_bsecret_`, `tm_bstore_`,
`tm_bstoreblob_` and `tm_bweb_` ones and `tm_finger` mounts all nine.

A topic anytx managed before (its rows are anytx's admissions) is handed to
an application module with `overlay-engine store drop-topic` while the
engine is stopped, then leveled by replay through `/submit`
([storage.md](storage.md)). anytx admits every output, so an application's
topic left to it would admit anything; a topic two modules claim is refused
at mount.
