package integration

import (
	"bytes"
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// preManager is a manager that is a pkg/module Prechecker: its precheck
// leaves the submission's bytes in the context, and its admission records
// whether the context it is shown carries them.
type preManager struct {
	mu                       sync.Mutex
	prechecks, found, absent int
}

type preKey struct{}

func (m *preManager) Precheck(ctx context.Context) context.Context {
	m.mu.Lock()
	m.prechecks++
	m.mu.Unlock()
	raw, ok := bmodule.Submission(ctx)
	if !ok {
		return ctx
	}
	return context.WithValue(ctx, preKey{}, raw)
}

func (m *preManager) IdentifyAdmissibleOutputs(ctx context.Context, _ *transaction.Beef, _ *chainhash.Hash, _ []uint32) (overlay.AdmittanceInstructions, error) {
	raw, _ := ctx.Value(preKey{}).([]byte)
	sub, _ := bmodule.Submission(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()
	if raw != nil && bytes.Equal(raw, sub) {
		m.found++
	} else {
		m.absent++
	}
	return overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{0}}, nil
}

func (*preManager) GetDocumentation() string { return "precheck test" }
func (*preManager) GetMetaData() *overlay.MetaData {
	return &overlay.MetaData{Name: "tm_b", Description: "precheck test"}
}

func (m *preManager) counts() (int, int, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.prechecks, m.found, m.absent
}

var pre = &preManager{}

func init() {
	module.Register("precheck-test", func(module.Host) (module.Module, error) {
		return module.Module{Topics: map[string]bmodule.TopicManager{"tm_b": pre}}, nil
	})
}

// TestPrecheckReachesTheManager: through the engine's ordinary path, a
// Prechecker's precheck runs once per submission and what it leaves in the
// context reaches its admission under the lock; a topic whose manager is no
// Prechecker is unaffected, and a duplicate is prechecked but never shown
// to the manager again.
func TestPrecheckReachesTheManager(t *testing.T) {
	f := testutil.NewFixture(t, 0x74)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	t.Setenv("OVERLAY_ANYTX_TOPICS", "tm_a")
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: topics, Modules: []string{"anytx", "precheck-test"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}}
	r.Start()
	t.Cleanup(r.Stop)
	p0, f0, a0 := pre.counts()
	beef := testutil.BEEF(t, f.Spend(t, 0))
	if code, body := r.Submit("tm_a,tm_b", beef); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if p, found, absent := pre.counts(); p-p0 != 1 || found-f0 != 1 || absent != a0 {
		t.Fatalf("prechecks %d, admissions that found the precheck %d, that did not %d", p-p0, found-f0, absent-a0)
	}
	if code, body := r.Submit("tm_a,tm_b", beef); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if p, found, absent := pre.counts(); p-p0 != 2 || found-f0 != 1 || absent != a0 {
		t.Fatalf("a duplicate: prechecks %d, admissions %d and %d", p-p0, found-f0, absent-a0)
	}
	if got := metric(t, r, `overlay_go_duplicates_total{topic="tm_b"}`); got != "1" {
		t.Fatalf("duplicates on tm_b: %s", got)
	}
}
