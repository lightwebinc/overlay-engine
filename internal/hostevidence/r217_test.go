package hostevidence

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
)

// payerHome is a second funded home on the rig's chain: the coin a fake
// wallet pays from.
func (r *rig) payerHome(t *testing.T) *bwallet.Embedded {
	t.Helper()
	e, err := bwallet.Create(t.TempDir(), Profile)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := bwallet.FundFromCoinbase(context.Background(), e.Signer(), e.Pool, &nodeapi.RPC{URL: r.url + "/rpc", ID: "t"},
		&nodeapi.Asset{Base: r.url}, 101, 0); err != nil {
		t.Fatal(err)
	}
	return e
}

// payTo pays sats to lock from e and mines it at once (the rig's chain
// does not hold).
func (r *rig) payTo(t *testing.T, e *bwallet.Embedded, lock *script.Script, sats uint64) *transaction.Transaction {
	t.Helper()
	ctx := context.Background()
	p := &producer.Payer{Pool: e.Pool, Tip: r.chain.Height(), Keys: map[string]*bwallet.Signer{e.Signer().IdentityHex(): e.Signer()}, Asset: &nodeapi.Asset{Base: r.url}}
	from, err := p.TakeAtLeast(ctx, sats+10_000)
	if err != nil {
		t.Fatal(err)
	}
	change, _ := e.Signer().FundScript()
	tx, err := mint.Payment(ctx, lock, sats, from, change, mint.NetworkFees)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.chain.Send(tx); err != nil {
		t.Fatal(err)
	}
	return tx
}

// fakeWallet is a BRC-100 wallet: createAction pays from a funded home of
// its own; internalizeAction records what it is handed.
type fakeWallet struct {
	wallet.Interface
	t     *testing.T
	r     *rig
	e     *bwallet.Embedded
	mu    sync.Mutex
	taken []wallet.InternalizeActionArgs
}

func newFakeWallet(t *testing.T, r *rig) *fakeWallet {
	k, _ := ec.NewPrivateKey()
	pw, _ := wallet.NewCompletedProtoWallet(k)
	fw := &fakeWallet{Interface: pw, t: t, r: r, e: r.payerHome(t)}
	old := openWallet
	openWallet = func(string) (wallet.Interface, error) { return fw, nil }
	t.Cleanup(func() { openWallet = old })
	return fw
}

func (w *fakeWallet) CreateAction(_ context.Context, args wallet.CreateActionArgs, _ string) (*wallet.CreateActionResult, error) {
	o := args.Outputs[0]
	lock := script.Script(o.LockingScript)
	tx := w.r.payTo(w.t, w.e, &lock, o.Satoshis)
	beef, err := funding.BEEF(tx)
	if err != nil {
		return nil, err
	}
	return &wallet.CreateActionResult{Txid: *tx.TxID(), Tx: beef}, nil
}

func (w *fakeWallet) InternalizeAction(_ context.Context, args wallet.InternalizeActionArgs, _ string) (*wallet.InternalizeActionResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.taken = append(w.taken, args)
	return &wallet.InternalizeActionResult{Accepted: true}, nil
}

func (r *rig) env() func(string) string {
	m := map[string]string{EnvHome: r.s.Home, EnvSettle: r.s.Settle, EnvChain: r.s.Chain, "OVERLAY_CHAIN_TRACKER_URL": r.url, "OVERLAY_CHAIN_NETWORK": "all"}
	return func(k string) string { return m[k] }
}

func (r *rig) balance(t *testing.T) uint64 {
	t.Helper()
	h, _, err := r.s.open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.unlock()
	return h.e.Pool.Balance()
}

func readNotices(t *testing.T, home string) []notice {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(home, "payments", "*.json"))
	var out []notice
	for _, p := range m {
		raw, err := os.ReadFile(p) //nolint:gosec // test
		if err != nil {
			t.Fatal(err)
		}
		var n notice
		if err := json.Unmarshal(raw, &n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}

// withdraw -yes pays the wallet, hands it the payment and records it.
func TestWithdrawYes(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	w := newFakeWallet(t, r)
	before := r.balance(t)
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	ns := readNotices(t, r.s.Home)
	if len(ns) != 1 || !ns[0].Delivered || ns[0].Sent != "" || ns[0].Satoshis != 1000 || len(w.taken) != 1 || !r.chain.Mined(ns[0].Txid) {
		t.Fatalf("%+v taken %d: %s", ns, len(w.taken), out.String())
	}
	if after := r.balance(t); after >= before-1000 || after < before-1000-1000 {
		t.Fatalf("pool %d -> %d", before, after)
	}
}

// A submit the network does not confirm keeps the notice, marked, gives
// the coin back, names the txid and the way to hand it over; -redeliver
// then works for it.
func TestWithdrawSubmitUnknown(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	w := newFakeWallet(t, r)
	before := r.balance(t)
	r.chain.Refuse = func(*transaction.Transaction) string { return "timeout or refusal" }
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, r.env(), &out, &errb); got != 1 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	ns := readNotices(t, r.s.Home)
	if len(ns) != 1 || ns[0].Sent != sentUnknown || ns[0].Delivered {
		t.Fatalf("notice %+v", ns)
	}
	txid := ns[0].Txid
	msg := errb.String()
	for _, want := range []string{txid, "may still mine", "withdraw -redeliver " + txid, "nothing was spent"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("%q not said: %s", want, msg)
		}
	}
	if got := r.balance(t); got != before {
		t.Fatalf("coin not given back: %d -> %d", before, got)
	}
	r.chain.Refuse = nil
	out.Reset()
	errb.Reset()
	if got := Main("withdraw", []string{"-redeliver", txid}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("redeliver exit %d: %s%s", got, out.String(), errb.String())
	}
	if ns = readNotices(t, r.s.Home); !ns[0].Delivered || ns[0].Sent != sentUnknown || len(w.taken) != 1 || !strings.Contains(out.String(), "did not confirm") {
		t.Fatalf("after redeliver %+v %d: %s", ns, len(w.taken), out.String())
	}
}

// fund -wallet with the engine stopped puts the payment in the pool.
func TestFundWalletStopped(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	newFakeWallet(t, r)
	before := r.balance(t)
	var out, errb bytes.Buffer
	if got := Main("fund", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "7000"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	if got := r.balance(t); got != before+7000 {
		t.Fatalf("pool %d -> %d: %s", before, got, out.String())
	}
}

// openService opens the funded home as the engine does, with a log.
func openService(t *testing.T, r *rig) (*Service, *safeBuf) {
	t.Helper()
	sb := &safeBuf{}
	log := slogTo(sb)
	svc, err := Open(r.s, log)
	if err != nil || svc == nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	return svc, sb
}

// safeBuf is a log buffer safe for the service's goroutines.
type safeBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func slogTo(w io.Writer) *slog.Logger { return slog.New(slog.NewTextHandler(w, nil)) }

// While the engine runs, fund drops payments in the inbox and the engine
// puts them in the pool, once.
func TestFundWhileRunning(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	fw := newFakeWallet(t, r)
	svc, logb := openService(t, r)
	ctx := context.Background()

	// No fund.json yet: today's "in use" error.
	var out, errb bytes.Buffer
	if got := Main("fund", []string{"-txid", strings.Repeat("ab", 32)}, r.env(), &out, &errb); got != 1 || !strings.Contains(errb.String(), "in use") {
		t.Fatalf("no fund.json: exit %d: %s", got, errb.String())
	}
	// Run writes fund.json.
	rctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	svc.Run(rctx)
	cancel()
	st, err := os.Stat(filepath.Join(r.s.Home, fundInfoFile))
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("fund.json: %v %v", st, err)
	}
	fi, sc, err := readFundInfo(r.s.Home, false)
	if err != nil || fi.Identity != svc.home.e.Signer().IdentityHex() {
		t.Fatalf("%+v %v", fi, err)
	}

	// Neither flag: the identity and fund address.
	out.Reset()
	if got := Main("fund", nil, r.env(), &out, &errb); got != 0 || !strings.Contains(out.String(), fi.Address) || !strings.Contains(out.String(), fi.Identity) {
		t.Fatalf("exit %d: %s", got, out.String())
	}
	// A bad txid is a usage error.
	if got := Main("fund", []string{"-txid", "xyz"}, r.env(), &out, &errb); got != 2 {
		t.Fatalf("bad txid: exit %d", got)
	}

	// -txid: a mined payment to the fund script, dropped in the inbox.
	tx := r.payTo(t, fw.e, sc, 5000)
	txid := tx.TxID().String()
	out.Reset()
	if got := Main("fund", []string{"-txid", txid}, r.env(), &out, &errb); got != 0 || !strings.Contains(out.String(), "running engine puts it in the pool") {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	st, err = os.Stat(inboxPath(r.s.Home, txid))
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("inbox file: %v %v", st, err)
	}
	before := svc.home.e.Pool.Balance()
	svc.inbox.drain(ctx)
	if got := svc.home.e.Pool.Balance(); got != before+5000 {
		t.Fatalf("pool %d -> %d: %s", before, got, logb)
	}
	if _, err := os.Stat(inboxPath(r.s.Home, txid)); !errors.Is(err, os.ErrNotExist) || !strings.Contains(logb.String(), "funded from the inbox") {
		t.Fatalf("inbox file left: %v %s", err, logb)
	}
	// Dropped again: in the pool already, not added twice.
	if got := Main("fund", []string{"-txid", txid}, r.env(), &out, &errb); got != 0 {
		t.Fatal(errb.String())
	}
	svc.inbox.drain(ctx)
	if got := svc.home.e.Pool.Balance(); got != before+5000 || !strings.Contains(logb.String(), "in the pool already") {
		t.Fatalf("twice: %d", got)
	}

	// -wallet: the wallet pays fund.json's script, the payment is dropped.
	out.Reset()
	if got := Main("fund", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "6000"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	if m, _ := filepath.Glob(filepath.Join(r.s.Home, inboxDir, "*.json")); len(m) != 1 {
		t.Fatalf("inbox %v: %s", m, out.String())
	}
	svc.inbox.drain(ctx)
	if got := svc.home.e.Pool.Balance(); got != before+11000 {
		t.Fatalf("pool after the wallet: %d", got)
	}
}

// A payment not found is asked for again, said once then every 10
// minutes, and set aside after 24 h.
func TestInboxRetryAndGiveUp(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	svc, logb := openService(t, r)
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return now }
	asked := 0
	svc.inbox.imp = func(context.Context, string) (*bwallet.Import, error) {
		asked++
		return nil, bwallet.ErrUnmined
	}
	txid := strings.Repeat("0f", 32)
	if _, err := dropInbox(r.s.Home, txid, now); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	svc.inbox.drain(ctx)
	now = now.Add(time.Minute)
	svc.inbox.drain(ctx)
	if asked != 2 || strings.Count(logb.String(), "not in the pool yet") != 1 {
		t.Fatalf("asked %d: %s", asked, logb)
	}
	now = now.Add(10 * time.Minute)
	svc.inbox.drain(ctx)
	if strings.Count(logb.String(), "not in the pool yet") != 2 {
		t.Fatalf("not said again: %s", logb)
	}
	if _, err := os.Stat(inboxPath(r.s.Home, txid)); err != nil {
		t.Fatal("dropped before 24 h")
	}
	now = now.Add(24 * time.Hour)
	svc.inbox.drain(ctx)
	if _, err := os.Stat(inboxPath(r.s.Home, txid) + failedSuffix); err != nil || !strings.Contains(logb.String(), "set aside") {
		t.Fatalf("not set aside: %v %s", err, logb)
	}
	svc.inbox.drain(ctx)
	if asked != 4 {
		t.Fatalf("a set-aside payment asked for: %d", asked)
	}
}

// The inbox takes at most inboxMax payments.
func TestInboxBound(t *testing.T) {
	home := t.TempDir()
	for i := range inboxMax {
		txid := strings.Repeat("0", 62) + string("0123456789abcdef"[i/16]) + string("0123456789abcdef"[i%16])
		if _, err := dropInbox(home, txid, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := dropInbox(home, strings.Repeat("f", 64), time.Now()); err == nil || !strings.Contains(err.Error(), "the most it takes") {
		t.Fatalf("65th: %v", err)
	}
}

// A payment dropped while the engine ran is put in the pool by fund once
// the engine has stopped.
func TestFundStoppedDrainsInbox(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	payer := r.payerHome(t)
	h, _, err := r.s.open(false)
	if err != nil {
		t.Fatal(err)
	}
	sc, _ := h.e.Signer().FundScript()
	before := h.e.Pool.Balance()
	h.unlock()
	txid := r.payTo(t, payer, sc, 4000).TxID().String()
	if _, err := dropInbox(r.s.Home, txid, time.Now()); err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	if got := Main("fund", nil, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	if got := r.balance(t); got != before+4000 {
		t.Fatalf("pool %d -> %d: %s", before, got, out.String())
	}
	if m, _ := filepath.Glob(filepath.Join(r.s.Home, inboxDir, "*")); len(m) != 0 {
		t.Fatalf("inbox left: %v", m)
	}
}

// A tip older than 30 minutes is warned of loudly, at most once a minute,
// and its age is a gauge; evidence goes on.
func TestTipStale(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	svc, logb := openService(t, r)
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return now }
	if g := tipAgeGauge(t, svc); g != 0 {
		t.Fatalf("before the first tip: %v", g)
	}
	stub := &headersStub{n: 900}
	svc.headers = stub
	if svc.tip() != 900 {
		t.Fatal("tip")
	}
	stub.n, stub.err = 0, errors.New("down")
	now = now.Add(31 * time.Minute)
	if svc.tip() != 900 {
		t.Fatal("last good tip")
	}
	if !strings.Contains(logb.String(), "HOST STAMPS: no tip from the header source for 31m0s; sheets are rotated by age late; doors with an age limit may refuse this host's evidence") {
		t.Fatalf("not escalated: %s", logb)
	}
	now = now.Add(30 * time.Second)
	svc.tip()
	if strings.Count(logb.String(), "no tip from the header source") != 1 {
		t.Fatalf("said twice in a minute: %s", logb)
	}
	if g := tipAgeGauge(t, svc); g != 31*60+30 {
		t.Fatalf("gauge %v", g)
	}
}

func tipAgeGauge(t *testing.T, svc *Service) float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(svc.Collector("overlay_go"))
	mf, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range mf {
		if f.GetName() == "overlay_go_hoststamp_tip_age_seconds" {
			return f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatal("no tip age gauge")
	return 0
}
