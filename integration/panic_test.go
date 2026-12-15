package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/pkg/hosttest"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// panicky is a module that panics where the host calls it: its background
// work, its topic manager and its lookup service. panicbuild panics in its
// factory.
func init() {
	module.Register("panicky", func(h module.Host) (module.Module, error) {
		h.Go(func(context.Context) { panic("panicky: background") })
		return module.Module{
			Topics:  map[string]bmodule.TopicManager{"tm_panic": panicManager{}},
			Lookups: map[string]bmodule.LookupService{"ls_panic": panicLookup{}},
		}, nil
	})
	module.Register("panicbuild", func(module.Host) (module.Module, error) { panic("panicbuild: factory") })
}

type panicManager struct{}

func (panicManager) IdentifyAdmissibleOutputs(context.Context, *transaction.Beef, *chainhash.Hash, []uint32) (overlay.AdmittanceInstructions, error) {
	panic("panicky: manager")
}
func (panicManager) GetDocumentation() string       { return "panics" }
func (panicManager) GetMetaData() *overlay.MetaData { return &overlay.MetaData{Name: "tm_panic"} }

type panicLookup struct{}

func (panicLookup) AdmissionMode() bmodule.AdmissionMode { return bmodule.AdmitLockingScript }
func (panicLookup) SpendNotificationMode() bmodule.SpendNotificationMode {
	return bmodule.SpendNone
}
func (panicLookup) OutputAdmittedByTopic(context.Context, *bmodule.OutputAdmittedByTopic) error {
	return nil
}
func (panicLookup) OutputEvicted(context.Context, *transaction.Outpoint) error { return nil }
func (panicLookup) Lookup(context.Context, *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
	panic("panicky: lookup")
}
func (panicLookup) GetDocumentation() string       { return "panics" }
func (panicLookup) GetMetaData() *overlay.MetaData { return &overlay.MetaData{Name: "ls_panic"} }

// TestPanickingModule: a module that panics in its background work, its
// manager and its lookup service ends none of the host: each panic is
// counted under the module's name, the request that met it answers 500, the
// module is marked failed, and the module beside it (anytx) admits and the
// host stays ready.
func TestPanickingModule(t *testing.T) {
	f := testutil.NewFixture(t, 0x76)
	h := hosttest.New(t, hosttest.Options{
		Modules:  []string{"anytx", "panicky"},
		Settings: map[string]string{"OVERLAY_TOPICS": "tm_a,tm_panic", "OVERLAY_ANYTX_TOPICS": "tm_a"},
		Headers:  hosttest.NewHeaders(t, 200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()}),
	})
	metric := func(line string) bool {
		_, m := h.Get("/metrics")
		return strings.Contains(m, "\n"+line+"\n")
	}
	// The background work panicked at start: the host came up all the same.
	deadline := time.Now().Add(10 * time.Second)
	for !metric(`overlay_go_module_failed{module="panicky"} 1`) {
		if time.Now().After(deadline) {
			_, m := h.Get("/metrics")
			t.Fatalf("panicky not marked failed: %s", grep(m, "overlay_go_module_failed"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !metric(`overlay_go_panics_total{module="panicky",where="background"} 1`) || !metric(`overlay_go_module_failed{module="anytx"} 0`) {
		_, m := h.Get("/metrics")
		t.Fatalf("background panic: %s", grep(m, "panicky"))
	}

	tx := transaction.NewTransaction()
	tx.AddInputFromTx(f.Src, 0, f.Unlocker())
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 49_000, LockingScript: f.Src.Outputs[0].LockingScript})
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	beef := testutil.BEEF(t, tx)

	// The manager panics: this submission answers 500, nothing else ends.
	if code, body := h.Submit("tm_panic", beef); code != 500 || !strings.Contains(body, "panic in panicky (manager)") {
		t.Fatalf("submit to the panicking topic: %d %s", code, body)
	}
	if !metric(`overlay_go_panics_total{module="panicky",where="manager"} 1`) {
		_, m := h.Get("/metrics")
		t.Fatalf("manager panic not counted: %s", grep(m, "overlay_go_panics_total{module=\"panicky\""))
	}
	// The lookup service panics: 500, counted.
	if code, body := h.Lookup("ls_panic", `{}`); code != 500 {
		t.Fatalf("lookup of the panicking service: %d %s", code, body)
	}
	if !metric(`overlay_go_panics_total{module="panicky",where="lookup"} 1`) {
		t.Fatal("lookup panic not counted")
	}
	// The other module admits.
	if code, body := h.Submit("tm_a", beef); code != 200 || !strings.Contains(body, `"tm_a":{"outputsToAdmit":[0],`) {
		t.Fatalf("submit to the other module: %d %s", code, body)
	}
	if code, body := h.Get("/readyz"); code != 200 {
		t.Fatalf("readyz: %d %s", code, body)
	}
}

// TestPanickingFactory: a module whose factory panics fails the build with
// an error naming it, as any module that does not build; the process goes on.
func TestPanickingFactory(t *testing.T) {
	_, err := hosttest.Start(t, hosttest.Options{
		Modules:  []string{"anytx", "panicbuild"},
		Settings: map[string]string{"OVERLAY_TOPICS": "tm_a", "OVERLAY_ANYTX_TOPICS": "tm_a"},
		Headers:  hosttest.NewHeaders(t, 200, nil),
	})
	if err == nil || !strings.Contains(err.Error(), "panic in panicbuild (build)") {
		t.Fatalf("err = %v", err)
	}
}
