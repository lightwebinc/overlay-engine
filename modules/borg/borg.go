// Package borg mounts the borg application's Go module
// (github.com/lightwebinc/borg/module) in this engine: tm_borg_<hall> for
// each hall BORG_HALLS names and ls_borg for all of them, with its terms
// route on BORG_LISTEN (where history is sold) and its rows journal and
// payment ledger under BORG_STATE_DIR. The module reads the same BORG_
// variables as the TypeScript module (borg docs/host.md); this package only
// registers it and runs its background work (the terms route, the payment
// watch and retention) for the life of the process.
//
// ls_borg is also a module.Replayer: the catch-up syncer repairs the
// tm_borg_ topics, which GASP never carries, by the module's ordered
// replay from the peers (docs/catch-up.md).
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS, leaving out every tm_borg_ topic: module.Mount
// refuses two managers on one topic.
package borg

import (
	"context"
	"os"
	"runtime/debug"

	borgmod "github.com/lightwebinc/borg/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = borgmod.Name

func init() {
	module.Register(Name, New)
	// The build the host logs (borg module mounted ... build=): the borg
	// module version this binary carries.
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/lightwebinc/borg" {
				borgmod.Build = d.Path + " " + d.Version
			}
		}
	}
}

// New builds the module from the environment and starts its terms route
// and background tick.
func New(h module.Host) (module.Module, error) {
	m, err := borgmod.New(h.Contract(), os.Getenv)
	if err != nil {
		return module.Module{}, err
	}
	h.Go(func(ctx context.Context) {
		if err := m.Start(ctx); err != nil && h.Log != nil {
			h.Log.Error("borg terms route stopped", "err", err)
		}
	})
	return m.Module, nil
}
