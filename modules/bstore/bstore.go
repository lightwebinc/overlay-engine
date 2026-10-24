// Package bstore mounts the bstore application's Go module
// (github.com/lightwebinc/bstore/module) in this engine: tm_bstore_<bucket>
// for each bucket BSTORE_BUCKETS names, tm_bstoreblob_<bucket> where
// OVERLAY_TOPICS names one (it refuses everything: a host holds no
// pieces), and ls_bstore for all of them, with its terms route on
// BSTORE_LISTEN (8294 on a Go host) and its state under BSTORE_STATE_DIR.
// The module reads the same BSTORE_ variables as the TypeScript module
// (bstore docs/host.md); this package only registers it and runs its
// background work (drops, retention, the payment watch) for the life of the
// process.
//
// A host that mounts it beside anytx names anytx's own topics with
// OVERLAY_ANYTX_TOPICS, leaving out every tm_bstore_ and tm_bstoreblob_
// topic: module.Mount refuses two managers on one topic.
package bstore

import (
	"context"
	"os"

	bstoremod "github.com/lightwebinc/bstore/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = bstoremod.Name

// bstore's records manager decides a submission before the topic's lock
// (pkg/module Prechecker) and finishes it under the lock.
var _ module.Prechecker = (*bstoremod.RecordsTopicManager)(nil)

func init() { module.Register(Name, New) }

// New builds the module from the environment and starts its terms route
// and background tick.
func New(h module.Host) (module.Module, error) {
	m, err := bstoremod.New(h.Contract(), os.Getenv)
	if err != nil {
		return module.Module{}, err
	}
	h.Go(func(ctx context.Context) {
		if err := m.Start(ctx); err != nil && h.Log != nil {
			h.Log.Error("bstore terms route stopped", "err", err)
		}
	})
	return m.Module, nil
}
