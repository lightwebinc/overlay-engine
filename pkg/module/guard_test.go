package module

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/safe"
)

func testGuard() (*safe.Guard, *metrics.Metrics) {
	m := metrics.New(nil)
	return &safe.Guard{Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Panics: m.Panics, Failed: m.ModuleFailed}, m
}

// evictPanics is a lookup service whose notification panics.
type evictPanics struct{ stubLookup }

func (*evictPanics) OutputEvicted(context.Context, *transaction.Outpoint) error { panic("boom") }

type replayPanics struct{}

func (replayPanics) Replay(context.Context, *bmodule.ReplayRequest) (*bmodule.ReplayAnswer, error) {
	panic("boom")
}

// A panic in a service's notification or a module's replayer is an error to
// the caller, counted under the module.
func TestAdaptersRecover(t *testing.T) {
	g, m := testGuard()
	ls := &lookupAdapter{svc: &evictPanics{}, mod: "mod", name: "ls_x", guard: g}
	if err := ls.OutputEvicted(context.Background(), &transaction.Outpoint{}); err == nil || !strings.Contains(err.Error(), "panic in mod (notify)") {
		t.Fatalf("notify: %v", err)
	}
	r := &guardedReplayer{r: replayPanics{}, mod: "mod", guard: g}
	if _, err := r.Replay(context.Background(), &bmodule.ReplayRequest{Topic: "tm_x"}); err == nil || !strings.Contains(err.Error(), "panic in mod (replay)") {
		t.Fatalf("replay: %v", err)
	}
	for _, where := range []string{"notify", "replay"} {
		if got := testutil.ToFloat64(m.Panics.WithLabelValues("mod", where)); got != 1 {
			t.Errorf("%s counted %v", where, got)
		}
	}
}

// A module's background work that panics ends alone: the module is marked
// failed, the work beside it runs on, and building the module again clears
// the mark.
func TestBackgroundPanicMarksTheModule(t *testing.T) {
	g, m := testGuard()
	ran := make(chan struct{})
	Register("guard-test-bg", func(h Host) (Module, error) {
		h.Go(func(context.Context) { panic("boom") })
		h.Go(func(ctx context.Context) { close(ran); <-ctx.Done() })
		return Module{}, nil
	})
	inst, err := Build("guard-test-bg", Host{Guard: g})
	if err != nil {
		t.Fatal(err)
	}
	<-ran
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(m.ModuleFailed.WithLabelValues("guard-test-bg")) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("the module was not marked failed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := testutil.ToFloat64(m.Panics.WithLabelValues("guard-test-bg", "background")); got != 1 {
		t.Fatalf("counted %v", got)
	}
	if !inst.BG.Stop(5 * time.Second) {
		t.Fatal("the background work did not stop")
	}
	registry["guard-test-bg"] = func(Host) (Module, error) { return Module{}, nil }
	if _, err := Build("guard-test-bg", Host{Guard: g}); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(m.ModuleFailed.WithLabelValues("guard-test-bg")); got != 0 {
		t.Fatalf("failed = %v after a rebuild", got)
	}
}

// Background work that panics before its module's build returns still
// leaves the module marked failed: the clear a successful build makes
// covers only the life before it, not a panic of the new one.
func TestBackgroundPanicDuringBuild(t *testing.T) {
	g, m := testGuard()
	Register("guard-test-early", func(h Host) (Module, error) {
		h.Go(func(context.Context) { panic("boom") })
		deadline := time.Now().Add(10 * time.Second)
		for {
			h.Background.markMu.Lock()
			failed := h.Background.failed
			h.Background.markMu.Unlock()
			if failed {
				return Module{}, nil
			}
			if time.Now().After(deadline) {
				return Module{}, errors.New("the background panic was not recorded")
			}
			time.Sleep(time.Millisecond)
		}
	})
	g.SetFailed("guard-test-early", false)
	inst, err := Build("guard-test-early", Host{Guard: g})
	if err != nil {
		t.Fatal(err)
	}
	defer inst.BG.Stop(5 * time.Second)
	if got := testutil.ToFloat64(m.ModuleFailed.WithLabelValues("guard-test-early")); got != 1 {
		t.Fatalf("failed = %v after a panic during the build", got)
	}
}

// A factory that panics is a build error naming the module.
func TestBuildPanicIsAnError(t *testing.T) {
	g, m := testGuard()
	Register("guard-test-build", func(Host) (Module, error) { panic("boom") })
	if _, err := Build("guard-test-build", Host{Guard: g}); err == nil || !strings.Contains(err.Error(), "panic in guard-test-build (build)") {
		t.Fatalf("err = %v", err)
	}
	if got := testutil.ToFloat64(m.Panics.WithLabelValues("guard-test-build", "build")); got != 1 {
		t.Fatalf("counted %v", got)
	}
}
