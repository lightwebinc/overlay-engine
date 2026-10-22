# Modules

A module mounts topic managers and lookup services, using upstream's
interfaces unchanged (`go-overlay-services/pkg/core/engine.TopicManager` and
`LookupService`). It is a thin adapter over its application's Go core.

```go
package bstore

import "github.com/lightwebinc/overlay-engine/pkg/module"

func init() { module.Register("bstore", New) }

func New(h module.Host) (module.Module, error) {
	return module.Module{
		TopicManagers:  map[string]engine.TopicManager{"tm_bstore": manager{}},
		LookupServices: map[string]engine.LookupService{"ls_bstore": lookup{store: h.Storage}},
	}, nil
}
```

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
