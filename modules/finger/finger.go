// Package finger mounts the bfinger application's Go module
// (github.com/lightwebinc/bfinger/module) in this engine: tm_finger and
// ls_finger. The module takes no configuration and prices no question, so
// there is no terms route: ls_finger answers through /lookup, and the
// index is rebuilt from the store at start (the host runs module
// restores). This package only registers it.
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS, leaving out tm_finger: module.Mount refuses two
// managers on one topic.
package finger

import (
	"os"
	"runtime/debug"

	fingermod "github.com/lightwebinc/bfinger/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = fingermod.Name

func init() {
	module.Register(Name, New)
	// The build the host logs (finger module mounted ... build=): the
	// bfinger module version this binary carries.
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == "github.com/lightwebinc/bfinger" {
				fingermod.Build = d.Path + " " + d.Version
			}
		}
	}
}

// New builds the module from the environment.
func New(h module.Host) (module.Module, error) {
	m, err := fingermod.New(h.Contract(), os.Getenv)
	if err != nil {
		return module.Module{}, err
	}
	return m.Module, nil
}
