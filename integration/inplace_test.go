package integration

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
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

// The in-place module claims tm_ip_<item> for each item of IP_ITEMS and
// takes a change of IP_ITEMS and OVERLAY_TOPICS in place, as a module with an
// index of its own does: it holds the outpoints of its topics (restored,
// admitted, or handed to Apply), Apply forgets the topics it no longer
// manages and takes in the added ones' rows, and a row handed to it twice
// is counted as a duplicate. IP_OTHER is a setting it cannot take in place.
// An item "fail" makes Apply fail; an item "bad" is refused by the changer,
// as a new build refuses it. The changer changes nothing: it compares with
// what the last Apply (or the build) made the module.
var (
	ipBuilds, ipRestores, ipApplies, ipRunning, ipDups atomic.Int32
	ipMu                                               sync.Mutex
	ipRows                                             []string // topics of the rows the last Apply was handed
	ipAdded                                            []string // items the last Apply added
)

// ipState is one built module's index and the items it manages.
type ipState struct {
	mu    sync.Mutex
	items []string
	held  map[string]map[string]bool // topic -> outpoints
}

func (st *ipState) hold(topic, op string) {
	if st.held[topic] == nil {
		st.held[topic] = map[string]bool{}
	}
	if st.held[topic][op] {
		ipDups.Add(1)
	}
	st.held[topic][op] = true
}

type ipChange struct {
	st    *ipState
	mod   module.Module
	next  []string
	added []string
}

func (c *ipChange) Module() module.Module { return c.mod }
func (c *ipChange) Topics() []string {
	out := make([]string, 0, len(c.added))
	for _, it := range c.added {
		out = append(out, "tm_ip_"+it)
	}
	return out
}

func (c *ipChange) Apply(_ context.Context, rows []bmodule.Output, _ bmodule.RestoreStorage) (int, error) {
	ipApplies.Add(1)
	if slices.Contains(c.added, "fail") {
		return 0, errors.New("apply failed")
	}
	st := c.st
	st.mu.Lock()
	for topic := range st.held {
		if c.mod.Topics[topic] == nil {
			delete(st.held, topic) // no longer managed: forgotten
		}
	}
	for _, r := range rows {
		st.hold(r.Topic, r.Outpoint.String())
	}
	st.items = c.next
	st.mu.Unlock()
	ipMu.Lock()
	ipRows, ipAdded = nil, slices.Clone(c.added)
	for _, r := range rows {
		ipRows = append(ipRows, r.Topic)
	}
	ipMu.Unlock()
	return len(rows), nil
}

type ipLookup struct {
	*anyLookup
	st *ipState
}

func (l ipLookup) Restore(_ context.Context, rows []bmodule.Output, _ bmodule.RestoreStorage) (int, error) {
	ipRestores.Add(1)
	l.st.mu.Lock()
	defer l.st.mu.Unlock()
	for _, r := range rows {
		l.st.hold(r.Topic, r.Outpoint.String())
	}
	return len(rows), nil
}

func (l ipLookup) OutputAdmittedByTopic(ctx context.Context, p *bmodule.OutputAdmittedByTopic) error {
	l.st.mu.Lock()
	l.st.hold(p.Topic, p.Outpoint.String())
	l.st.mu.Unlock()
	return l.anyLookup.OutputAdmittedByTopic(ctx, p)
}

func ipItems(get func(string) string) ([]string, error) {
	var out []string
	for _, it := range strings.Split(get("IP_ITEMS"), ",") {
		if it = strings.TrimSpace(it); it == "" {
			continue
		}
		if it == "bad" {
			return nil, errors.New("item bad is refused")
		}
		out = append(out, it)
	}
	return out, nil
}

func init() {
	module.Register("inplace", func(h module.Host) (module.Module, error) {
		ipBuilds.Add(1)
		get := h.Env()
		_ = get("IP_OTHER")
		_ = get("OVERLAY_TOPICS")
		items, err := ipItems(get)
		if err != nil {
			return module.Module{}, err
		}
		h.Go(func(ctx context.Context) {
			ipRunning.Add(1)
			<-ctx.Done()
			ipRunning.Add(-1)
		})
		st := &ipState{items: items, held: map[string]map[string]bool{}}
		mod := module.Module{Topics: map[string]bmodule.TopicManager{}}
		for _, it := range items {
			mod.Topics["tm_ip_"+it] = anytx.Manager{Topic: "tm_ip_" + it}
		}
		mod.Lookups = map[string]bmodule.LookupService{"ls_ip": ipLookup{anyLookup: &anytx.Lookup{Storage: h.Storage}, st: st}}
		h.TakeChanges([]string{"IP_ITEMS", "OVERLAY_TOPICS"}, func(get func(string) string) (module.Change, error) {
			next, err := ipItems(get)
			if err != nil {
				return nil, err
			}
			_ = get("OVERLAY_TOPICS")
			st.mu.Lock()
			cur := slices.Clone(st.items)
			st.mu.Unlock()
			ch := &ipChange{st: st, next: next, mod: module.Module{Topics: map[string]bmodule.TopicManager{}, Lookups: mod.Lookups}}
			for _, it := range next {
				ch.mod.Topics["tm_ip_"+it] = anytx.Manager{Topic: "tm_ip_" + it}
				if !slices.Contains(cur, it) {
					ch.added = append(ch.added, it)
				}
			}
			return ch, nil
		})
		return mod, nil
	})
}

// TestReloadTakesChangesInPlace: a module that takes a change in place is
// neither built nor restored again, and its Apply is handed exactly the
// added topics' rows; a setting outside its keys rebuilds it; a failed
// Apply rolls the reload back with the module built afresh; settings the
// module refuses change nothing.
func TestReloadTakesChangesInPlace(t *testing.T) {
	f := testutil.NewFixture(t, 0x71)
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
	write := func(items, other string, extra ...string) {
		t.Helper()
		ts := slices.Clone(extra)
		for _, it := range strings.Split(items, ",") {
			if it != "" {
				ts = append(ts, "tm_ip_"+it)
			}
		}
		s := "OVERLAY_TOPICS=" + strings.Join(append([]string{"tm_a"}, ts...), ",") + "\nOVERLAY_MODULES=anytx,inplace\nOVERLAY_ANYTX_TOPICS=tm_a\nIP_ITEMS=" + items + "\nIP_OTHER=" + other + "\n"
		if err := os.WriteFile(envf, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("x", "1")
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
		for ipRunning.Load() != want {
			if time.Now().After(deadline) {
				t.Fatalf("background running %d, want %d", ipRunning.Load(), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	counts := func(builds, restores, applies int32) {
		t.Helper()
		if b, rs, a := ipBuilds.Load(), ipRestores.Load(), ipApplies.Load(); b != builds || rs != restores || a != applies {
			t.Fatalf("builds %d restores %d applies %d, want %d %d %d", b, rs, a, builds, restores, applies)
		}
	}
	reload := func() host.ReloadResult {
		t.Helper()
		res, err := rl.Reload(t.Context())
		if err != nil {
			t.Fatalf("reload: %+v %v", res, err)
		}
		return res
	}
	waitRunning(1)
	counts(1, 1, 0)

	// An item added: taken in place, nothing built or restored.
	write("x,y", "1")
	res := reload()
	if !slices.Equal(res.InPlace, []string{"inplace"}) || len(res.Rebuilt) != 0 {
		t.Fatalf("in place %v rebuilt %v", res.InPlace, res.Rebuilt)
	}
	counts(1, 1, 1)
	waitRunning(1)
	if code, body := r.Submit("tm_ip_y", testutil.BEEF(t, f.Spend(t, 0))); code != 200 || !strings.Contains(body, "tm_ip_y") {
		t.Fatalf("the added topic: %d %s", code, body)
	}

	// Dropped, then added again: Apply is handed the stored row of its topic
	// alone.
	write("x", "1")
	reload()
	counts(1, 1, 2)
	write("x,y", "1")
	reload()
	counts(1, 1, 3)
	ipMu.Lock()
	rows := slices.Clone(ipRows)
	ipMu.Unlock()
	if len(rows) == 0 || slices.ContainsFunc(rows, func(tp string) bool { return tp != "tm_ip_y" }) {
		t.Fatalf("Apply was handed %v, want the rows of tm_ip_y alone", rows)
	}
	if n := ipDups.Load(); n != 0 {
		t.Fatalf("a row was handed to the module %d times over what it held", n)
	}

	// The next layer fails to merge after the module's changer ran (a topic
	// no module claims): rolled back, the module kept as it ran, nothing
	// applied. The next reload adds the item from what the module holds.
	write("x,y,z", "1", "tm_orphan")
	if res, err := rl.Reload(t.Context()); err == nil || !res.RolledBack {
		t.Fatalf("a merge that fails: %+v %v", res, err)
	}
	counts(1, 1, 3)
	waitRunning(1)
	write("x,y,z", "1")
	if res := reload(); !slices.Equal(res.InPlace, []string{"inplace"}) {
		t.Fatalf("in place %v", res.InPlace)
	}
	counts(1, 1, 4)
	ipMu.Lock()
	added := slices.Clone(ipAdded)
	ipMu.Unlock()
	if !slices.Equal(added, []string{"z"}) {
		t.Fatalf("after a failed merge the change added %v, want [z]", added)
	}

	// A setting outside the module's keys: built and restored again.
	write("x,y", "2")
	res = reload()
	if len(res.InPlace) != 0 || !slices.Equal(res.Rebuilt, []string{"inplace"}) {
		t.Fatalf("in place %v rebuilt %v", res.InPlace, res.Rebuilt)
	}
	counts(2, 2, 4)
	waitRunning(1)

	// Settings the module refuses: the reload fails and nothing changes.
	write("x,y,bad", "2")
	if _, err := rl.Reload(t.Context()); err == nil || !strings.Contains(err.Error(), "nothing changed") {
		t.Fatalf("a refused item: %v", err)
	}
	counts(2, 2, 4)
	waitRunning(1)
	if code, _ := r.Submit("tm_ip_y", testutil.BEEF(t, f.Spend(t, 1))); code != 200 {
		t.Fatalf("serving after a refused reload: %d", code)
	}

	// A failed Apply: rolled back, the module built afresh (its old
	// background stopped), the topic it failed on not carried.
	write("x,y,fail", "2")
	res, err = rl.Reload(t.Context())
	if err == nil || !res.RolledBack {
		t.Fatalf("a failed apply: %+v %v", res, err)
	}
	counts(3, 3, 5)
	waitRunning(1)
	if code, _ := r.Submit("tm_ip_fail", testutil.BEEF(t, f.Spend(t, 2))); code == 200 {
		t.Fatal("the topic of a failed change is carried")
	}
	if code, _ := r.Submit("tm_ip_y", testutil.BEEF(t, f.Spend(t, 3))); code != 200 {
		t.Fatalf("serving after the rollback: %d", code)
	}
	if n := ipDups.Load(); n != 0 {
		t.Fatalf("a row was handed to the module %d times over what it held", n)
	}
}
