package hostevidence

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/door"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/testchain"
)

type memSeen map[postage.Outpoint][32]byte

func (s memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) { c, ok := s[o]; return c, ok }
func (s memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s[o] = c
	return nil
}
func (memSeen) Sync() error   { return nil }
func (memSeen) Floor() uint32 { return 0 }

// rig is a local chain and the settings of a home on it.
type rig struct {
	chain *testchain.Chain
	url   string
	s     Settings
}

func newRig(t *testing.T) *rig {
	t.Helper()
	c := testchain.New(700)
	srv := httptest.NewServer(c)
	t.Cleanup(srv.Close)
	r := &rig{chain: c, url: srv.URL, s: Settings{Home: filepath.Join(t.TempDir(), "hoststamp"),
		Settle: "rpc:" + srv.URL + "/rpc", Chain: "asset:" + srv.URL, Headers: srv.URL}}
	return r
}

// funded creates the home and pays it coinbase.
func (r *rig) funded(t *testing.T) {
	t.Helper()
	h, _, err := r.s.open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.unlock()
	if _, _, err := bwallet.FundFromCoinbase(context.Background(), h.e.Signer(), h.e.Pool, &nodeapi.RPC{URL: r.url + "/rpc", ID: "t"},
		&nodeapi.Asset{Base: r.url}, 101, 0); err != nil {
		t.Fatal(err)
	}
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestLoad(t *testing.T) {
	env := map[string]string{"OVERLAY_STORE_INDEX": "pebble:///scratch/overlay-engine/index", "OVERLAY_CHAIN_NETWORK": "all",
		EnvMaxAge: "100", EnvMinConf: "2"}
	s, err := Load(func(k string) string { return env[k] })
	if err != nil || s.Home != "/scratch/overlay-engine/hoststamp" || s.Mainnet || s.MaxAge != 100 || s.MinConf != 2 {
		t.Fatalf("%+v %v", s, err)
	}
	env["OVERLAY_STORE_INDEX"] = "sqlite:///data/index.db"
	if s, _ = Load(func(k string) string { return env[k] }); s.Home != "/data/hoststamp" {
		t.Fatalf("sqlite: %s", s.Home)
	}
	env[EnvHome] = "/h"
	if s, _ = Load(func(k string) string { return env[k] }); s.Home != "/h" {
		t.Fatalf("home: %s", s.Home)
	}
	for k, v := range map[string]string{EnvHome: "rel", EnvMaxAge: "x"} {
		bad := map[string]string{"OVERLAY_STORE_INDEX": "pebble:///a/index", k: v}
		if _, err := Load(func(k string) string { return bad[k] }); err == nil {
			t.Errorf("%s=%s taken", k, v)
		}
	}
}

// No home, no service.
func TestOpenNoHome(t *testing.T) {
	r := newRig(t)
	svc, err := Open(r.s, quiet())
	if svc != nil || err != nil {
		t.Fatalf("%v %v", svc, err)
	}
}

// A home with coin keeps a carrier for each carried topic, follows the
// topics as they change, and its answer is what a door takes.
func TestServiceEvidence(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	svc, err := Open(r.s, quiet())
	if err != nil || svc == nil {
		t.Fatal(err)
	}
	defer svc.Close()
	// The engine holds the home: a command cannot open it.
	if _, _, err := r.s.open(false); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("a second opener: %v", err)
	}
	ctx := context.Background()
	svc.SetTopics([]string{"tm_a", "tm_b"})
	svc.host.Step(ctx)
	a := svc.Answer()
	raw, _ := json.Marshal(a)
	var back struct {
		Sheets []string          `json:"sheets"`
		Topics map[string]string `json:"topics"`
	}
	if err := json.Unmarshal(raw, &back); err != nil || len(back.Sheets) != 1 || len(back.Topics) != 2 {
		t.Fatalf("%s %v", raw, err)
	}
	present(t, r, svc, back.Sheets, back.Topics)

	svc.SetTopics([]string{"tm_b", "tm_c"})
	svc.host.Step(ctx)
	a = svc.Answer()
	if len(a.Topics) != 2 || a.Topics["tm_a"] != "" || a.Topics["tm_c"] == "" || a.Topics["tm_b"] != back.Topics["tm_b"] {
		t.Fatalf("after the change: %v", a.Topics)
	}
	present(t, r, svc, a.Sheets, a.Topics)
}

// present hands the answer to a door that records host evidence.
func present(t *testing.T, r *rig, svc *Service, sheets []string, topics map[string]string) {
	t.Helper()
	dk, _ := ec.NewPrivateKey()
	dw, _ := wallet.NewCompletedProtoWallet(dk)
	v := &postage.Verifier{Headers: r.chain, Policy: postage.Policy{MinValue: 100, To: postage.WalletBinder(dw, "t"), Seen: memSeen{}}}
	d, err := door.New(door.Config{Verifier: v, Door: dk.PubKey(), Hosts: &postage.Verifier{Headers: r.chain, Policy: postage.Policy{MinValue: 100, Seen: memSeen{}}}})
	if err != nil {
		t.Fatal(err)
	}
	id := svc.home.e.Signer().Identity.Compressed()
	for _, s := range sheets {
		b, _ := hex.DecodeString(s)
		if got := d.Object("p", id, door.ObjectSheet, b); got != door.StatusOK {
			t.Fatalf("sheet: %#x", got)
		}
	}
	for n, c := range topics {
		b, _ := hex.DecodeString(c)
		if got := d.Evidence("p", id, TopicID(n), b); got != door.StatusOK {
			t.Fatalf("%s: %#x", n, got)
		}
	}
}

func TestCommandUsage(t *testing.T) {
	r := newRig(t)
	get := func(k string) string {
		return map[string]string{EnvHome: r.s.Home, EnvSettle: r.s.Settle, EnvChain: r.s.Chain, "OVERLAY_CHAIN_TRACKER_URL": r.url, "OVERLAY_CHAIN_NETWORK": "all"}[k]
	}
	for _, c := range []struct {
		cmd  string
		args []string
		code int
	}{
		{"fund", []string{"-wallet", "json+http://127.0.0.1:1", "-txid", strings.Repeat("ab", 32)}, 2},
		{"fund", []string{"-wallet", "json+http://127.0.0.1:1"}, 2},
		{"fund", []string{"-sats", "5"}, 2},
		{"fund", []string{"1BoatSLRHtKNngkdXEeobR76b53LETtpyT"}, 2},
		{"fund", []string{"-nope"}, 2},
		{"withdraw", []string{}, 2},
		{"withdraw", []string{"-redeliver", strings.Repeat("ab", 32), "-yes"}, 2},
		{"withdraw", []string{"-wallet", "json+http://127.0.0.1:1"}, 1}, // no home yet
		{"fund", []string{}, 0},                                         // creates the home
		{"withdraw", []string{"-redeliver", "xyz"}, 2},
		{"fund", []string{"-wallet", "json+http://192.0.2.1:3321", "-sats", "1000"}, 2}, // not loopback
	} {
		var out, errb bytes.Buffer
		if got := Main(c.cmd, c.args, get, &out, &errb); got != c.code {
			t.Errorf("%s %v: exit %d, want %d: %s%s", c.cmd, c.args, got, c.code, out.String(), errb.String())
		}
	}
	if !r.s.Exists() {
		t.Fatal("fund did not create the home")
	}
}

// withdraw without -yes says what it would pay and spends nothing.
func TestWithdrawPreview(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	k, _ := ec.NewPrivateKey()
	w, _ := wallet.NewCompletedProtoWallet(k)
	old := openWallet
	openWallet = func(string) (wallet.Interface, error) { return w, nil }
	t.Cleanup(func() { openWallet = old })
	get := func(n string) string {
		return map[string]string{EnvHome: r.s.Home, EnvSettle: r.s.Settle, EnvChain: r.s.Chain, "OVERLAY_CHAIN_TRACKER_URL": r.url, "OVERLAY_CHAIN_NETWORK": "all"}[n]
	}
	h, _, _ := r.s.open(false)
	before := h.e.Pool.Balance()
	h.unlock()
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000"}, get, &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s", got, errb.String())
	}
	if !strings.Contains(out.String(), "would pay 1000 sat") {
		t.Fatalf("%s", out.String())
	}
	h, _, _ = r.s.open(false)
	defer h.unlock()
	if h.e.Pool.Balance() != before {
		t.Fatal("a preview spent coin")
	}
}

// The topic id is the bridge's and a door's: SHA-256 of the name.
func TestTopicID(t *testing.T) {
	id := TopicID("tm_a")
	if hex.EncodeToString(id[:]) != "1ce1158748ce0f5cc48a869626af8853addad2ecdba15996cbf74c8235cc32cb" {
		t.Fatalf("%x", id)
	}
}

// logged captures what a logger says.
func logged() (*slog.Logger, *bytes.Buffer) {
	var b bytes.Buffer
	return slog.New(slog.NewTextHandler(&b, nil)), &b
}

// A home that cannot run leaves host stamps off, loudly, and never stops
// the engine; no home leaves them off quietly.
func TestStartOff(t *testing.T) {
	r := newRig(t)
	env := map[string]string{EnvHome: r.s.Home, "OVERLAY_CHAIN_TRACKER_URL": r.url, "OVERLAY_CHAIN_NETWORK": "all"}
	get := func(k string) string { return env[k] }
	log, b := logged()
	if Start(get, log) != nil || strings.Contains(b.String(), "HOST STAMPS OFF") {
		t.Fatalf("no home: %s", b)
	}
	r.funded(t)
	for name, set := range map[string]map[string]string{
		"no settle":   {EnvChain: r.s.Chain},
		"no chain":    {EnvSettle: r.s.Settle},
		"no headers":  {EnvSettle: r.s.Settle, EnvChain: r.s.Chain, "OVERLAY_CHAIN_TRACKER_URL": ""},
		"bad max age": {EnvSettle: r.s.Settle, EnvChain: r.s.Chain, EnvMaxAge: "x"},
	} {
		env = map[string]string{EnvHome: r.s.Home, "OVERLAY_CHAIN_TRACKER_URL": r.url, "OVERLAY_CHAIN_NETWORK": "all"}
		for k, v := range set {
			env[k] = v
		}
		log, b := logged()
		if svc := Start(get, log); svc != nil {
			svc.Close()
			t.Fatalf("%s: started", name)
		}
		if !strings.Contains(b.String(), "HOST STAMPS OFF") {
			t.Fatalf("%s: not said: %s", name, b)
		}
	}
	// An index with no path names no home: off, quietly.
	env = map[string]string{"OVERLAY_STORE_INDEX": "pebble://"}
	log, b = logged()
	if Start(get, log) != nil || strings.Contains(b.String(), "HOST STAMPS OFF") {
		t.Fatalf("no index path: %s", b)
	}
}

func TestEnabledGauge(t *testing.T) {
	for _, on := range []bool{false, true} {
		reg := prometheus.NewRegistry()
		reg.MustRegister(EnabledGauge("overlay_go", on))
		mf, err := reg.Gather()
		if err != nil || len(mf) != 1 || mf[0].GetName() != "overlay_go_hoststamp_enabled" {
			t.Fatalf("%v %v", mf, err)
		}
		want := 0.0
		if on {
			want = 1
		}
		if got := mf[0].GetMetric()[0].GetGauge().GetValue(); got != want {
			t.Fatalf("on %v: %v", on, got)
		}
	}
}

type headersStub struct {
	n   uint32
	err error
}

func (h *headersStub) CurrentHeight(context.Context) (uint32, error) { return h.n, h.err }

// The tip is the last good one when the header source fails, and nothing
// is minted before a first good read.
func TestTip(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	log, b := logged()
	svc, err := Open(r.s, log)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	stub := &headersStub{err: errors.New("down")}
	svc.headers = stub
	svc.SetTopics([]string{"tm_a"})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	svc.Run(ctx)
	if a := svc.build(); len(a.Topics) != 0 || len(a.Sheets) != 0 || strings.Contains(b.String(), "HOSTSTAMP") ||
		!strings.Contains(b.String(), "waiting for the header source") {
		t.Fatalf("ran before the tip was known: %s", b)
	}
	stub.n, stub.err = 900, nil
	if svc.tip() != 900 {
		t.Fatal("good tip")
	}
	stub.n, stub.err = 0, errors.New("down")
	if got := svc.tip(); got != 900 {
		t.Fatalf("tip on error %d, want the last good 900", got)
	}
}

// An answer is served again for a few seconds, and anew once the topics
// change.
func TestAnswerCached(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	svc, err := Open(r.s, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	svc.Answer()
	svc.mu.Lock()
	svc.cached.Sheets = []string{"cached"}
	svc.mu.Unlock()
	if a := svc.Answer(); len(a.Sheets) != 1 || a.Sheets[0] != "cached" {
		t.Fatal("not cached")
	}
	svc.SetTopics(nil)
	if a := svc.Answer(); len(a.Sheets) != 0 {
		t.Fatal("cached across a change of topics")
	}
}

// withdraw refuses to pay while a sheet is signed and not settled.
func TestWithdrawPending(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	k, _ := ec.NewPrivateKey()
	w, _ := wallet.NewCompletedProtoWallet(k)
	old := openWallet
	openWallet = func(string) (wallet.Interface, error) { return w, nil }
	t.Cleanup(func() { openWallet = old })
	txid := strings.Repeat("cd", 32)
	if err := os.WriteFile(filepath.Join(r.s.Home, stateFile), []byte(`{"pending":[{"tree":{"txid":"`+txid+`"}}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	get := func(n string) string {
		return map[string]string{EnvHome: r.s.Home, EnvSettle: r.s.Settle, EnvChain: r.s.Chain, "OVERLAY_CHAIN_TRACKER_URL": r.url, "OVERLAY_CHAIN_NETWORK": "all"}[n]
	}
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000"}, get, &out, &errb); got != 0 || !strings.Contains(out.String(), txid) {
		t.Fatalf("preview: exit %d: %s%s", got, out.String(), errb.String())
	}
	out.Reset()
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, get, &out, &errb); got != 1 || !strings.Contains(errb.String(), "not settled") {
		t.Fatalf("pay: exit %d: %s", got, errb.String())
	}
}
