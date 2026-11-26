// Package bdns mounts the bdns application's Go module
// (github.com/lightwebinc/bdns/module) in this engine: tm_bdns_<z> for
// each record set or origin BDNS_ZONES names and ls_bdns for all of them.
// bdns prices no class, so there is no terms route: ls_bdns answers
// through /lookup. The module checks proofs against BDNS_HEADERS_URL (or
// OVERLAY_CHAIN_TRACKER_URL when that is an http or https URL); this
// package only registers it and runs it for the life of the process.
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS, leaving out every tm_bdns_ topic: module.Mount
// refuses two managers on one topic.
package bdns

import (
	"context"
	"runtime/debug"

	bdnsmod "github.com/lightwebinc/bdns/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = bdnsmod.Name

func init() {
	module.Register(Name, New)
	// The build the host logs (bdns module mounted ... build=): the bdns
	// module version this binary carries.
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/lightwebinc/bdns" {
				bdnsmod.Build = d.Path + " " + d.Version
			}
		}
	}
}

// New builds the module from the environment.
func New(h module.Host) (module.Module, error) {
	m, err := bdnsmod.New(h.Contract(), h.Env())
	if err != nil {
		return module.Module{}, err
	}
	h.Go(func(ctx context.Context) {
		if err := m.Start(ctx); err != nil && h.Log != nil {
			h.Log.Error("bdns module stopped", "err", err)
		}
	})
	return m.Module, nil
}
