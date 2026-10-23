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
host's unspent rows, run by `Mounted.Restore` before the engine serves). A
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
- On the admission path the engine records lookup notifications in the
  storage outbox and does not call `OutputAdmittedByTopic` (go-engine-migration.md §13).
  Until a host-side outbox applier exists, answer lookups from `Host.Storage`
  as `anytx` does.
