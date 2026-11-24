// Package bweb mounts the bweb application's Go module
// (github.com/lightwebinc/bweb/module) in this engine: tm_bweb_<site> for
// each site BWEB_SITES names and ls_bweb for all of them. bweb prices no
// class, so there is no terms route: ls_bweb answers through /lookup. The
// module checks proofs against BWEB_HEADERS_URL (or
// OVERLAY_CHAIN_TRACKER_URL when that is an http or https URL); this
// package only registers it and runs it for the life of the process.
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS, leaving out every tm_bweb_ topic: module.Mount
// refuses two managers on one topic.
package bweb

import (
	"context"
	"runtime/debug"

	bwebmod "github.com/lightwebinc/bweb/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = bwebmod.Name

func init() {
	module.Register(Name, New)
	// The build the host logs (bweb module mounted ... build=): the bweb
	// module version this binary carries.
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/lightwebinc/bweb" {
				bwebmod.Build = d.Path + " " + d.Version
			}
		}
	}
}

// New builds the module from the environment.
func New(h module.Host) (module.Module, error) {
	m, err := bwebmod.New(h.Contract(), h.Env())
	if err != nil {
		return module.Module{}, err
	}
	h.Go(func(ctx context.Context) {
		if err := m.Start(ctx); err != nil && h.Log != nil {
			h.Log.Error("bweb module stopped", "err", err)
		}
	})
	return m.Module, nil
}
