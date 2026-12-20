//go:build a13seam

// Package a13seam measures the admission seam on this host (gap A13 in
// 1bsv-ops docs/apps/a13-admission-seam.md): can topic B's manager read
// topic A's outputs stably while it decides? It is the Go port of the
// TypeScript harness in lightwebinc/bbox host/a13-seam, which measured the
// retired TypeScript engine.
//
// A probe module (probe.go) mounts two topics and one lookup:
//
//	tm_a13pol_qzv  topic A, "policy": admits every policy output, which
//	               names a recipient and a scope.
//	tm_a13env_qzv  topic B, "envelope": admits an envelope output only if
//	               the recipient's policy, read from topic A at admission,
//	               exists, is unspent and has scope "everyone".
//	ls_a13_qzv     a lookup over topic A's policies, by recipient.
//
// Every call of B's manager reads topic A by every path a module can reach
// on this host and records what each saw, then decides by one of them:
//
//	p1  Host.Storage.FindOutput(policy outpoint, topic A)
//	p2  Host.Storage.FindUTXOsForTopic(topic A), scanned for the recipient
//	p3  the module's own index, fed by the lookup notifications (admitted,
//	    spent, no longer retained) and rebuilt by Restore
//	p4  a lookup through the host: POST /lookup to the host itself
//
// The scenarios (seam_test.go) run the whole host in process
// (internal/hostrig: the engine, the SPV verifier, the pebble store, the
// HTTP routes) on a stand-in header API, and catch-up between two hosts
// through the host's own GASP syncer.
//
// The package builds only under the a13seam tag, so make verify and
// go test ./... never run it. Run it from the repository root:
//
//	TMPDIR=/var/tmp GOWORK=off A13_TRIALS=50 \
//	  A13_OUT=$PWD/internal/a13seam/results/go-engine.json \
//	  go test -tags a13seam -run TestA13Seam -count=1 -timeout 60m -v ./internal/a13seam/
//
// A13_ONLY=sequential,gasp runs named scenarios: sequential,
// concurrentPair, concurrentBurst, sameTx, outOfOrder, restore,
// restoreNoHook, spent, evict, gasp.
package a13seam
