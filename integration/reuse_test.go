package integration

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	bmodule "github.com/lightwebinc/bcommon/module"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/modules/anytx"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// probe is a module that keeps an index: it counts its builds, its
// restores and its background work, so a test sees which reloads touch it.
var probeBuilds, probeRestores, probeRunning atomic.Int32

// anyLookup names the embedded field apart from its Lookup method.
type anyLookup = anytx.Lookup

type probeLookup struct{ *anyLookup }

func (probeLookup) Restore(context.Context, []bmodule.Output, bmodule.RestoreStorage) (int, error) {
	probeRestores.Add(1)
	return 0, nil
}

func init() {
	// Like the app modules, the probe reads OVERLAY_TOPICS and claims the
	// carried topics of its family (tm_p_*).
	module.Register("probe", func(h module.Host) (module.Module, error) {
		probeBuilds.Add(1)
		h.Go(func(ctx context.Context) {
			probeRunning.Add(1)
			<-ctx.Done()
			probeRunning.Add(-1)
		})
		mod := module.Module{Topics: map[string]bmodule.TopicManager{}}
		var mine []string
		for _, t := range strings.Split(h.Env()("OVERLAY_TOPICS"), ",") {
			if strings.HasPrefix(t, "tm_p_") {
				mod.Topics[t] = anytx.Manager{Topic: t}
				mine = append(mine, t)
			}
		}
		mod.Lookups = map[string]bmodule.LookupService{"ls_probe": probeLookup{&anytx.Lookup{Storage: h.Storage, Topics: mine}}}
		return mod, nil
	})
}

// A reload rebuilds only the modules whose settings changed: a topic added
// for anytx leaves the probe module's instance, its index and its background
// work as they ran; a change of the probe's own setting rebuilds exactly it.
func TestReloadKeepsUnchangedModules(t *testing.T) {
	f := testutil.NewFixture(t, 0x51)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	for k, v := range map[string]string{
		"OVERLAY_STORE_INDEX": "pebble://" + filepath.Join(dir, "index"), "OVERLAY_STORE_BLOBS": "file://" + filepath.Join(dir, "blobs"),
		"OVERLAY_CHAIN_TRACKER_URL": hdr.URL, "OVERLAY_CHAIN_NETWORK": "all", "OVERLAY_GENESIS_HASH": config.GenesisTest,
		"OVERLAY_SPV_FINALITY": "ignore",
	} {
		t.Setenv(k, v)
	}
	envf := filepath.Join(dir, "host.env")
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(envf, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("OVERLAY_TOPICS=tm_a,tm_p_1\nOVERLAY_MODULES=anytx,probe\nOVERLAY_ANYTX_TOPICS=tm_a\n")
	t.Setenv("OVERLAY_ENV_FILE", envf)
	src, get, err := config.NewSource()
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadFrom(get)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	h, err := host.NewFrom(t.Context(), cfg, get, "it", log)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.Start(ctx)
	rl := host.NewReloader(ctx, h, src, "it", log, nil)
	srv := httptest.NewServer(rl)
	t.Cleanup(func() { srv.Close(); cancel(); _ = rl.Close(context.Background()) })
	r := &rig{&hostrig.Rig{T: t, Srv: srv}}
	waitRunning := func(want int32) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for probeRunning.Load() != want {
			if time.Now().After(deadline) {
				t.Fatalf("probe background running %d, want %d", probeRunning.Load(), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitRunning(1)
	if b, rs := probeBuilds.Load(), probeRestores.Load(); b != 1 || rs != 1 {
		t.Fatalf("start: builds %d restores %d", b, rs)
	}

	// A topic for anytx: OVERLAY_TOPICS changes, but not in the probe's
	// family, so anytx is rebuilt and the probe is kept.
	write("OVERLAY_TOPICS=tm_a,tm_b,tm_p_1\nOVERLAY_MODULES=anytx,probe\nOVERLAY_ANYTX_TOPICS=tm_a,tm_b\n")
	res, err := rl.Reload(t.Context())
	if err != nil || !res.Changed {
		t.Fatalf("reload: %+v %v", res, err)
	}
	if len(res.Rebuilt) != 1 || res.Rebuilt[0] != "anytx" {
		t.Fatalf("rebuilt %v, want [anytx]", res.Rebuilt)
	}
	if b, rs := probeBuilds.Load(), probeRestores.Load(); b != 1 || rs != 1 {
		t.Fatalf("a topic for anytx rebuilt the probe: builds %d restores %d", b, rs)
	}
	waitRunning(1)
	if code, body := r.Submit("tm_b", testutil.BEEF(t, f.Spend(t, 0))); code != 200 {
		t.Fatalf("tm_b after the reload: %d %s", code, body)
	}
	if code, body := r.Submit("tm_p_1", testutil.BEEF(t, f.Spend(t, 1))); code != 200 || !strings.Contains(body, "tm_p_1") {
		t.Fatalf("the kept probe topic after the reload: %d %s", code, body)
	}

	// A reload that changes nothing after that one is unchanged: the kept
	// probe read OVERLAY_TOPICS before tm_b was listed, and what it read is
	// compared over its own family, as for keeping it. The host, and with it
	// the syncer and its round, stay as they run.
	sy := rl.Host().Syncer
	if res, err := rl.Reload(t.Context()); err != nil || res.Changed {
		t.Fatalf("a reload with nothing changed after a kept module: %+v %v", res, err)
	}
	// The same topics in another order are the same topics (a module's own
	// setting is the module's to compare, so that one keeps its order).
	write("OVERLAY_TOPICS=tm_b,tm_p_1,tm_a\nOVERLAY_MODULES=anytx,probe\nOVERLAY_ANYTX_TOPICS=tm_a,tm_b\n")
	if res, err := rl.Reload(t.Context()); err != nil || res.Changed {
		t.Fatalf("a reload with the topics in another order: %+v %v", res, err)
	}
	if rl.Host().Syncer != sy {
		t.Fatal("a reload that changed nothing built a new syncer")
	}
	if _, mt := r.Get("/metrics"); !strings.Contains(mt, `overlay_go_reloads_total{result="unchanged"} 2`) {
		t.Fatalf("reloads:\n%s", grep(mt, "overlay_go_reloads_total"))
	}

	// A topic of the probe's family: exactly the probe is rebuilt, its old
	// background stopped and its index restored again.
	write("OVERLAY_TOPICS=tm_a,tm_b,tm_p_1,tm_p_2\nOVERLAY_MODULES=anytx,probe\nOVERLAY_ANYTX_TOPICS=tm_a,tm_b\n")
	res, err = rl.Reload(t.Context())
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if b, rs := probeBuilds.Load(), probeRestores.Load(); b != 2 || rs != 2 {
		t.Fatalf("a topic of the probe's family: builds %d restores %d, want 2 and 2", b, rs)
	}
	waitRunning(1)
	if strings.Join(res.Rebuilt, ",") != "probe" {
		t.Fatalf("rebuilt %v, want [probe]", res.Rebuilt)
	}

	// A rollback keeps what it can: a file that does not build is undone
	// with the probe still kept.
	write("OVERLAY_TOPICS=tm_a,tm_b,tm_p_1,tm_p_2,tm_orphan\nOVERLAY_MODULES=anytx,probe\nOVERLAY_ANYTX_TOPICS=tm_a,tm_b\n")
	if res, err := rl.Reload(t.Context()); err == nil || !res.RolledBack {
		t.Fatalf("a file that does not build: %+v %v", res, err)
	}
	if b := probeBuilds.Load(); b != 2 {
		t.Fatalf("a rollback rebuilt the probe: builds %d", b)
	}
	waitRunning(1)
	if code, _ := r.Submit("tm_p_2", testutil.BEEF(t, f.Spend(t, 2))); code != 200 {
		t.Fatalf("tm_p_2 after the rollback: %d", code)
	}
}
