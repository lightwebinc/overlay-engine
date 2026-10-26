// Package bchat mounts the bchat application's Go module
// (github.com/lightwebinc/bchat/module) in this engine: tm_bchat_<ws> for
// each workspace BCHAT_WORKSPACES names and ls_bchat for all of them, with
// its terms route on BCHAT_LISTEN (where history, export, chain and search
// are sold) and its rows journal, admission counter and payment ledger
// under BCHAT_STATE_DIR. The module reads the same BCHAT_ variables as the
// TypeScript module (bchat docs/host.md); this package only registers it and
// runs its background work (the terms route, the payment watch, the drops
// it waits to carry out and retention) for the life of the process.
//
// ls_bchat is also a module.Replayer: the catch-up syncer repairs the
// tm_bchat_ topics, which GASP never carries, by the module's ordered
// replay from the peers (docs/catch-up.md).
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS, leaving out every tm_bchat_ topic: module.Mount
// refuses two managers on one topic.
package bchat

import (
	"context"
	"os"
	"runtime/debug"

	bchatmod "github.com/lightwebinc/bchat/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = bchatmod.Name

func init() {
	module.Register(Name, New)
	// The build the host logs (bchat module mounted ... build=): the bchat
	// module version this binary carries.
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/lightwebinc/bchat" {
				bchatmod.Build = d.Path + " " + d.Version
			}
		}
	}
}

// New builds the module from the environment and starts its terms route and
// background tick. The module is closed when the host ends the tick (the
// rows journal flushed, the run marked clean so the next start keeps the
// admission counter's epoch).
func New(h module.Host) (module.Module, error) {
	m, err := bchatmod.New(h.Contract(), os.Getenv)
	if err != nil {
		return module.Module{}, err
	}
	h.Go(func(ctx context.Context) {
		if err := m.Start(ctx); err != nil && h.Log != nil {
			h.Log.Error("bchat terms route stopped", "err", err)
		}
	})
	return m.Module, nil
}
