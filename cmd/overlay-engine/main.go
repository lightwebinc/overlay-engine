// Command overlay-engine is the Go overlay host (pkg/host) with the modules
// this repository carries compiled in. OVERLAY_MODULES chooses which a host
// mounts.
//
//	overlay-engine                 run the host (configuration from the environment and
//	                               OVERLAY_ENV_FILE; SIGHUP reads the topic settings again)
//	overlay-engine store <cmd>     inspect, back up or maintain a store (pkg/host/store.go)
//	overlay-engine fund ...        create and fund the host stamp home (docs/configuration.md)
//	overlay-engine withdraw ...    pay the host stamp home's coin back to a wallet
//	overlay-engine version
package main

import (
	"os"

	"github.com/lightwebinc/overlay-engine/pkg/host"

	// Compiled-in modules. OVERLAY_MODULES chooses which are mounted.
	_ "github.com/lightwebinc/overlay-engine/modules/anytx"
	_ "github.com/lightwebinc/overlay-engine/modules/bbox"
	_ "github.com/lightwebinc/overlay-engine/modules/bdns"
	_ "github.com/lightwebinc/overlay-engine/modules/blogs"
	_ "github.com/lightwebinc/overlay-engine/modules/borg"
	_ "github.com/lightwebinc/overlay-engine/modules/bsecret"
	_ "github.com/lightwebinc/overlay-engine/modules/bstore"
	_ "github.com/lightwebinc/overlay-engine/modules/bweb"
	_ "github.com/lightwebinc/overlay-engine/modules/finger"
)

// Version is stamped at build time (-X main.Version=...).
var Version = "dev"

func main() {
	os.Exit(host.Main(host.Options{Name: "overlay-engine", Version: Version}))
}
