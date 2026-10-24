// Package blogs mounts the blogs application's Go module
// (github.com/lightwebinc/blogs/module) in this engine: tm_log_<stream> for
// each stream BLOGS_STREAMS names and ls_log for all of them. blogs prices
// no class, so there is no terms route: ls_log answers through /lookup.
// The module reads the same BLOGS_ variables as the TypeScript module
// (blogs docs/host.md); this package only registers it and runs its
// background work (retention, when BLOGS_KEEP_DAYS is set) for the life of
// the process.
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS, leaving out every tm_log_ topic: module.Mount
// refuses two managers on one topic.
package blogs

import (
	"context"
	"os"
	"runtime/debug"

	blogsmod "github.com/lightwebinc/blogs/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = blogsmod.Name

func init() {
	module.Register(Name, New)
	// The build the host logs (blogs module mounted ... build=): the blogs
	// module version this binary carries.
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/lightwebinc/blogs" {
				blogsmod.Build = d.Path + " " + d.Version
			}
		}
	}
}

// New builds the module from the environment and starts its background
// tick.
func New(h module.Host) (module.Module, error) {
	m, err := blogsmod.New(h.Contract(), os.Getenv)
	if err != nil {
		return module.Module{}, err
	}
	h.Go(func(ctx context.Context) {
		if err := m.Start(ctx); err != nil && h.Log != nil {
			h.Log.Error("blogs background work stopped", "err", err)
		}
	})
	return m.Module, nil
}
