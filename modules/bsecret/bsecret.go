// Package bsecret mounts the bsecret application's Go module
// (github.com/lightwebinc/bsecret/module) in this engine: tm_bsecret_<crypt>
// for each crypt BSECRET_CRYPTS names and ls_bsecret for all of them, with
// its terms route on BSECRET_LISTEN and its state under BSECRET_STATE_DIR.
// The module reads the same BSECRET_ variables as the TypeScript module
// (bsecret docs/host.md); this package only registers it and runs its
// background work for the life of the process.
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS: module.Mount refuses two managers on one topic.
package bsecret

import (
	"context"
	"os"

	bsecretmod "github.com/lightwebinc/bsecret/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = bsecretmod.Name

func init() { module.Register(Name, New) }

// New builds the module from the environment and starts its terms route
// and background tick.
func New(h module.Host) (module.Module, error) {
	m, err := bsecretmod.New(h.Contract(), os.Getenv)
	if err != nil {
		return module.Module{}, err
	}
	h.Go(func(ctx context.Context) {
		if err := m.Start(ctx); err != nil && h.Log != nil {
			h.Log.Error("bsecret terms route stopped", "err", err)
		}
	})
	return m.Module, nil
}
