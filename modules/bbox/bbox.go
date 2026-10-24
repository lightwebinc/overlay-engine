// Package bbox mounts the bbox application's Go module
// (github.com/lightwebinc/bbox/module) in this engine: tm_bbox_<office> for
// each office BBOX_OFFICES names and ls_bbox for all of them, with its terms
// route on BBOX_LISTEN (where history is sold) and its outpoint rows and
// payment ledger under BBOX_STATE_DIR. The module reads the same BBOX_
// variables as the TypeScript module (bbox docs/host.md); this package only
// registers it and runs its background work (the terms route, the payment
// watch and retention) for the life of the process.
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS, leaving out every tm_bbox_ topic: module.Mount
// refuses two managers on one topic.
package bbox

import (
	"context"
	"os"
	"runtime/debug"

	bboxmod "github.com/lightwebinc/bbox/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = bboxmod.Name

func init() {
	module.Register(Name, New)
	// The build the host logs (bbox module mounted ... build=): the bbox
	// module version this binary carries.
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/lightwebinc/bbox" {
				bboxmod.Build = d.Path + " " + d.Version
			}
		}
	}
}

// New builds the module from the environment and starts its terms route
// and background tick.
func New(h module.Host) (module.Module, error) {
	m, err := bboxmod.New(h.Contract(), os.Getenv)
	if err != nil {
		return module.Module{}, err
	}
	h.Go(func(ctx context.Context) {
		if err := m.Start(ctx); err != nil && h.Log != nil {
			h.Log.Error("bbox terms route stopped", "err", err)
		}
	})
	return m.Module, nil
}
