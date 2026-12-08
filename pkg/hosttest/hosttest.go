// Package hosttest runs the overlay host in process, for a module's tests:
// the whole host the overlay-engine binary runs (the engine, the SPV
// verifier, a file-backed store under a temporary directory, the HTTP
// routes), built from a settings map and a list of modules, on a stand-in
// for the header API it reads block roots from. No daemon, no network
// beyond loopback.
//
//	func init() { module.Register("mine", module.Adapt(mine.New)) }
//
//	func TestMine(t *testing.T) {
//		headers := hosttest.NewHeaders(t, 200, map[uint32]chainhash.Hash{100: root})
//		h := hosttest.New(t, hosttest.Options{
//			Modules:  []string{"mine"},
//			Settings: map[string]string{"OVERLAY_TOPICS": "tm_mine"},
//			Headers:  headers,
//		})
//		status, body := h.Submit("tm_mine", beef)
//		...
//		status, body = h.Lookup("ls_mine", `{}`)
//		h.Restart() // the module is built again on the same store
//	}
//
// A module is named as OVERLAY_MODULES names it, so it is registered first
// (module.Register, in the init of its package or of the test). The host
// verifies what it is sent: a submitted BEEF needs scripts that verify and
// proofs whose roots the Headers hold. Two things differ from a deployed
// host unless the settings say otherwise: a proof is final at any depth
// (OVERLAY_SPV_FINALITY is ignore), and signatures are checked by the SDK's
// verifier, not the faster one the binary installs.
//
// Settings are the environment a deployed host would have
// (docs/configuration.md), the modules' own settings included. The host
// and a module that reads its settings through the host (module.Host.Env)
// do not read the process environment, so hosts in one test binary do not
// share settings; a module that calls os.Getenv itself still does. A key in
// Settings wins over a default below and over Options.Modules, an empty
// value too. New fills these when the map leaves them out:
//
//	OVERLAY_MODULES                    Options.Modules
//	OVERLAY_STORE_INDEX                pebble://<Dir>/index
//	OVERLAY_STORE_BLOBS                file://<Dir>/blobs
//	OVERLAY_CHAIN_TRACKER_URL          the Headers' URL
//	OVERLAY_CHAIN_NETWORK              all
//	OVERLAY_GENESIS_HASH               the test network's
//	OVERLAY_SPV_FINALITY               ignore
//	OVERLAY_STORE_WAL_SYNC_MS          20
//	OVERLAY_STORE_CACHE_MB             16
//	OVERLAY_RECONCILE_DEPTH            150
//
// The host answers requests and its modules run their background work. What
// a deployed host does on a timer (root reconciliation, retention, catch-up
// rounds from peers) does not run, and neither does a reload of its
// settings: the admin routes that reload or checkpoint do nothing useful.
//
// A Host belongs to the test that made it and is used from that test's
// goroutine. A method called after Stop fails the test.
package hosttest

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// Options is what a test host is built from.
type Options struct {
	// Modules are the modules the host mounts, by registered name
	// (OVERLAY_MODULES). Empty leaves the setting to Settings, and to the
	// host's default (anytx) when that is unset too.
	Modules []string
	// Settings are the host's and the modules' settings, as the
	// environment gives them to a deployed host. OVERLAY_TOPICS is
	// required; the package comment lists what New fills in.
	Settings map[string]string
	// Headers is the header API the host reads. Nil starts one with its
	// tip at height 0 and no block root, enough for a host that is sent
	// nothing proven.
	Headers *Headers
}

// Host is a running test host.
type Host struct {
	rig     *hostrig.Rig
	headers *Headers
}

// New builds and starts a host, and stops it when the test ends. A host
// that does not start (a setting refused, a module that does not mount)
// fails the test: use Start to test a refusal.
func New(t testing.TB, o Options) *Host {
	t.Helper()
	h, err := Start(t, o)
	if err != nil {
		t.Fatalf("hosttest: %v", err)
	}
	return h
}

// Start is New returning the reason a host did not start, for a test of a
// refusal at start: a setting the host or a module rejects, a topic no
// module manages, a topic two modules claim.
func Start(t testing.TB, o Options) (*Host, error) {
	t.Helper()
	hdr := o.Headers
	if hdr == nil {
		hdr = NewHeaders(t, 0, nil)
	}
	dir := t.TempDir()
	set := map[string]string{
		"OVERLAY_STORE_INDEX":       "pebble://" + filepath.Join(dir, "index"),
		"OVERLAY_STORE_BLOBS":       "file://" + filepath.Join(dir, "blobs"),
		"OVERLAY_CHAIN_TRACKER_URL": hdr.URL(),
		"OVERLAY_CHAIN_NETWORK":     "all",
		"OVERLAY_GENESIS_HASH":      config.GenesisTest,
		"OVERLAY_SPV_FINALITY":      "ignore",
		"OVERLAY_STORE_WAL_SYNC_MS": "20",
		"OVERLAY_STORE_CACHE_MB":    "16",
		"OVERLAY_RECONCILE_DEPTH":   "150",
	}
	if len(o.Modules) > 0 {
		set["OVERLAY_MODULES"] = strings.Join(o.Modules, ",")
	}
	for k, v := range o.Settings {
		set[k] = v
	}
	get := func(k string) string { return set[k] }
	cfg, err := config.LoadFrom(get)
	if err != nil {
		return nil, err
	}
	rig := &hostrig.Rig{T: t, Cfg: cfg, Getenv: get, Dir: dir}
	if err := rig.Open(); err != nil {
		return nil, err
	}
	t.Cleanup(rig.Stop)
	return &Host{rig: rig, headers: hdr}, nil
}

// URL is the host's origin (http://127.0.0.1:port), for a client under
// test. It changes at a Restart.
func (h *Host) URL() string {
	h.rig.T.Helper()
	h.live()
	return h.rig.Srv.URL
}

// live fails the test when the host was stopped.
func (h *Host) live() {
	h.rig.T.Helper()
	if h.rig.Srv == nil {
		h.rig.T.Fatal("hosttest: the host is stopped")
	}
}

// Dir is the temporary directory the host's store is under, for a module
// setting that names a directory beside it. It is removed when the test
// ends.
func (h *Host) Dir() string { return h.rig.Dir }

// Headers is the header API the host reads.
func (h *Host) Headers() *Headers { return h.headers }

// Restart stops the host and starts it again on the same settings and the
// same store, as a deployed host restarts: every module is built again and
// restores itself from what the store holds.
func (h *Host) Restart() {
	h.rig.T.Helper()
	h.live()
	h.rig.Restart()
}

// Stop stops the host and closes its store. New registers it for the end
// of the test; a test calls it to stop the host sooner.
func (h *Host) Stop() { h.rig.Stop() }

// Submit posts a BEEF to /submit for topics (one topic, a comma-separated
// list or a JSON array, as the x-topics header takes) and returns the
// status and the body of the answer: 200 and the STEAK, or the refusal.
func (h *Host) Submit(topics string, beef []byte) (status int, body string) {
	h.rig.T.Helper()
	h.live()
	return h.rig.Submit(topics, beef)
}

// Lookup asks a lookup service a question through /lookup (query is the
// question's JSON) and returns the status and the body of the answer.
func (h *Host) Lookup(service, query string) (status int, body string) {
	h.rig.T.Helper()
	h.live()
	return h.rig.Post("/lookup", "", []byte(`{"service":"`+service+`","query":`+query+`}`))
}

// Get returns the status and the body of a GET of path on the host
// ("/metrics", "/listTopicManagers").
func (h *Host) Get(path string) (status int, body string) {
	h.rig.T.Helper()
	h.live()
	return h.rig.Get(path)
}

// Post returns the status and the body of a POST of body to path on the
// host, for a route Submit and Lookup do not cover.
func (h *Host) Post(path string, body []byte) (status int, answer string) {
	h.rig.T.Helper()
	h.live()
	return h.rig.Post(path, "", body)
}

// Headers is a stand-in for the header API a host reads the chain from:
// the tip's height, and the block root at each height it was given. A proof
// in a submitted BEEF is accepted when its root is the one held at its
// height.
type Headers struct{ h *testutil.Headers }

// NewHeaders serves roots (block root by height) with the tip at height
// tip, until the test ends.
func NewHeaders(t testing.TB, tip uint32, roots map[uint32]chainhash.Hash) *Headers {
	h := testutil.NewHeaders(tip, roots)
	t.Cleanup(h.Close)
	return &Headers{h: h}
}

// URL is the stand-in's origin, for a module setting that names a header
// API of its own.
func (h *Headers) URL() string { return h.h.URL }

// Set puts root at height, replacing the one held there (a reorganization),
// and moves the tip to tip.
func (h *Headers) Set(height uint32, root chainhash.Hash, tip uint32) { h.h.Set(height, root, tip) }
