package tracker

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

func isNotYet(err error) bool {
	var ny interface{ NotYet() bool }
	return errors.As(err, &ny) && ny.NotYet()
}

func TestRootAnswers(t *testing.T) {
	good := chainhash.Hash{1}
	wrong := chainhash.Hash{2}
	hdr := testutil.NewHeaders(100, map[uint32]chainhash.Hash{97: good, 98: good, 99: good, 100: good})
	t.Cleanup(hdr.Close)
	b := NewBridge(hdr.URL)
	cases := []struct {
		name   string
		root   chainhash.Hash
		height uint32
		ok     bool
		notYet bool
	}{
		{"held and matching", good, 99, true, false},
		{"above the tip", good, 101, false, true},
		{"far above the tip", good, 5000, false, true},
		{"another root at the tip", wrong, 100, false, true},
		{"another root one below the tip", wrong, 99, false, true},
		{"another root two below the tip", wrong, 98, false, false},
		{"not held below the tip", good, 50, false, false},
	}
	for _, c := range cases {
		ok, err := b.IsValidRootForHeight(t.Context(), &c.root, c.height)
		if ok != c.ok || isNotYet(err) != c.notYet || (!c.notYet && err != nil) {
			t.Errorf("%s: (%v, %v), want ok %v, not yet %v", c.name, ok, err, c.ok, c.notYet)
		}
	}
}

// A header reaching the source after the root was asked and before the tip
// was: the root is asked again and the proof passes, never refused.
func TestHeaderArrivesBetweenRootAndTip(t *testing.T) {
	root := chainhash.Hash{3}
	var roots atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/tip", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"height":120}`))
	})
	mux.HandleFunc("GET /v1/root/{height}", func(w http.ResponseWriter, _ *http.Request) {
		if roots.Add(1) == 1 {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"height":110}`))
			return
		}
		_, _ = w.Write([]byte(`{"height":110,"merkleRoot":"` + root.String() + `"}`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	ok, err := NewBridge(srv.URL).IsValidRootForHeight(t.Context(), &root, 110)
	if !ok || err != nil {
		t.Fatalf("(%v, %v), want the root asked again and found", ok, err)
	}
	if n := roots.Load(); n != 2 {
		t.Fatalf("root asked %d times, want 2", n)
	}
}

// A source that cannot say (bheaderd before its last checkpoint answers 503)
// is a tracker error, never "not yet" and never "no".
func TestSourceUnsureIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	root := chainhash.Hash{4}
	ok, err := NewBridge(srv.URL).IsValidRootForHeight(t.Context(), &root, 10)
	if ok || err == nil || isNotYet(err) {
		t.Fatalf("(%v, %v), want a plain error", ok, err)
	}
}

// script serves /v1/root answers in turn and one /v1/tip answer, counting
// the root requests.
func script(t *testing.T, tip int, roots ...func(http.ResponseWriter)) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/tip", func(w http.ResponseWriter, _ *http.Request) {
		if tip < 0 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"height":` + strconv.Itoa(tip) + `}`))
	})
	mux.HandleFunc("GET /v1/root/{height}", func(w http.ResponseWriter, _ *http.Request) {
		i := int(n.Add(1)) - 1
		if i >= len(roots) {
			i = len(roots) - 1
		}
		roots[i](w)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, &n
}

func missing(w http.ResponseWriter) { w.WriteHeader(http.StatusNotFound) }
func broken(w http.ResponseWriter)  { w.WriteHeader(http.StatusInternalServerError) }

// A miss whose tip cannot be read is an error: never "no", never "not yet".
func TestMissThenTipFails(t *testing.T) {
	srv, _ := script(t, -1, missing)
	root := chainhash.Hash{5}
	ok, err := NewBridge(srv.URL).IsValidRootForHeight(t.Context(), &root, 10)
	if ok || err == nil || isNotYet(err) {
		t.Fatalf("(%v, %v), want a plain error", ok, err)
	}
}

// A miss below the tip whose second ask fails is an error, never "no".
func TestMissThenSecondAskFails(t *testing.T) {
	srv, n := script(t, 120, missing, broken)
	root := chainhash.Hash{6}
	ok, err := NewBridge(srv.URL).IsValidRootForHeight(t.Context(), &root, 110)
	if ok || err == nil || isNotYet(err) {
		t.Fatalf("(%v, %v), want a plain error", ok, err)
	}
	if n.Load() != 2 {
		t.Fatalf("root asked %d times, want 2", n.Load())
	}
}

// A root near the tip is asked every time; one deeper is kept.
func TestNearTipRootNotKept(t *testing.T) {
	root := chainhash.Hash{7}
	ok200 := func(w http.ResponseWriter) {
		_, _ = w.Write([]byte(`{"merkleRoot":"` + root.String() + `"}`))
	}
	srv, n := script(t, 100, ok200)
	b := NewBridge(srv.URL)
	if _, err := b.FreshHeight(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, h := range []uint32{99, 99, 98, 98} {
		if ok, err := b.IsValidRootForHeight(t.Context(), &root, h); !ok || err != nil {
			t.Fatalf("height %d: (%v, %v)", h, ok, err)
		}
	}
	if n.Load() != 3 { // 99 twice, 98 once
		t.Fatalf("root asked %d times, want 3", n.Load())
	}
}
