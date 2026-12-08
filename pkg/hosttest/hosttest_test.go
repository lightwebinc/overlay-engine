package hosttest_test

import (
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/anytx"
	"github.com/lightwebinc/overlay-engine/pkg/hosttest"
)

// TestHost: a host from settings alone admits a proven spend, answers it,
// keeps it across a restart, and follows its header stand-in.
func TestHost(t *testing.T) {
	f := testutil.NewFixture(t, 0x91)
	headers := hosttest.NewHeaders(t, 200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	h := hosttest.New(t, hosttest.Options{
		Modules:  []string{"anytx"},
		Settings: map[string]string{"OVERLAY_TOPICS": "tm_a,tm_b"},
		Headers:  headers,
	})
	if h.Headers() != headers {
		t.Fatal("the host is not on the headers it was given")
	}
	if code, body := h.Get("/listTopicManagers"); code != 200 || !strings.Contains(body, `"tm_a"`) || !strings.Contains(body, `"tm_b"`) {
		t.Fatalf("topics: %d %s", code, body)
	}
	tx := f.Spend(t, 0)
	if code, body := h.Submit("tm_a", testutil.BEEF(t, tx)); code != 200 || body != `{"tm_a":{"outputsToAdmit":[0,1],"coinsToRetain":[]}}` {
		t.Fatalf("submit: %d %s", code, body)
	}
	// A proof whose root the headers do not hold is refused, and admitted
	// once they hold it.
	other := testutil.NewFixture(t, 0x92)
	foreign := other.Spend(t, 0)
	if code, body := h.Submit("tm_a", testutil.BEEF(t, foreign)); code != 400 {
		t.Fatalf("a root the headers do not hold: %d %s", code, body)
	}
	g := hosttest.New(t, hosttest.Options{
		Modules:  []string{"anytx"},
		Settings: map[string]string{"OVERLAY_TOPICS": "tm_a"},
		Headers:  hosttest.NewHeaders(t, 200, nil),
	})
	g.Headers().Set(testutil.SourceHeight, other.Root(), 201)
	if code, body := g.Submit("tm_a", testutil.BEEF(t, foreign)); code != 200 {
		t.Fatalf("after the headers hold the root: %d %s", code, body)
	}

	all := func() string {
		t.Helper()
		code, body := h.Lookup("ls_anytx", `{"all":true}`)
		if code != 200 {
			t.Fatalf("lookup: %d %s", code, body)
		}
		return body
	}
	before := all()
	if strings.Count(before, `"outputIndex"`) != 2 {
		t.Fatalf("lookup: %s", before)
	}
	was := h.URL()
	h.Restart()
	if h.URL() == "" || all() != before {
		t.Fatalf("after a restart (%s, was %s) the answer changed", h.URL(), was)
	}
	if code, body := h.Post("/lookup", []byte(`{"service":"ls_none","query":{}}`)); code == 200 {
		t.Fatalf("a lookup service nobody mounts answered: %s", body)
	}
	h.Stop()
	h.Stop() // stopped stays stopped
}

// TestDefaults: with no headers and no modules named, the host starts on
// its own stand-in with the default module, its store under Dir.
func TestDefaults(t *testing.T) {
	h := hosttest.New(t, hosttest.Options{Settings: map[string]string{"OVERLAY_TOPICS": "tm_a"}})
	if code, body := h.Get("/readyz"); code != 200 {
		t.Fatalf("readyz: %d %s", code, body)
	}
	if h.Dir() == "" || h.Headers() == nil || !strings.HasPrefix(h.Headers().URL(), "http://127.0.0.1:") {
		t.Fatalf("dir %q, headers %v", h.Dir(), h.Headers())
	}
}

// TestStartRefusals: a host that cannot start is an error from Start, as
// the binary would refuse to run.
func TestStartRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		o    hosttest.Options
		want string
	}{
		"no topics":             {hosttest.Options{}, "OVERLAY_TOPICS is required"},
		"a setting refused":     {hosttest.Options{Settings: map[string]string{"OVERLAY_TOPICS": "tm_a", "OVERLAY_STORE_CACHE_MB": "1"}}, "OVERLAY_STORE_CACHE_MB"},
		"a module not built in": {hosttest.Options{Modules: []string{"absent"}, Settings: map[string]string{"OVERLAY_TOPICS": "tm_a"}}, "absent"},
	} {
		if _, err := hosttest.Start(t, tc.o); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error naming %q", name, err, tc.want)
		}
	}
}
