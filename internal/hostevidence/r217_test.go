package hostevidence

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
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
	if r.s.Sats != 0 {
		m[EnvSats] = fmt.Sprint(r.s.Sats)
	}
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
	if !strings.Contains(msg, "also puts its change back") {
		t.Fatalf("change not said: %s", msg)
	}
	r.chain.Refuse = nil
	// Not mined: refused, nothing handed over.
	out.Reset()
	errb.Reset()
	if got := Main("withdraw", []string{"-redeliver", txid}, r.env(), &out, &errb); got != 1 || !strings.Contains(errb.String(), "is not mined") || len(w.taken) != 0 {
		t.Fatalf("unmined redeliver exit %d: %s%s", got, out.String(), errb.String())
	}
	// It mines after all: handed over with its proof, and its change goes
	// back to the pool, once.
	tx := noticeTx(t, ns[0])
	if err := r.chain.Send(tx); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if got := Main("withdraw", []string{"-redeliver", txid}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("redeliver exit %d: %s%s", got, out.String(), errb.String())
	}
	ns = readNotices(t, r.s.Home)
	if !ns[0].Delivered || ns[0].MinedHeight == 0 || len(w.taken) != 1 || noticeTx(t, ns[0]).MerklePath == nil {
		t.Fatalf("after redeliver %+v %d: %s", ns, len(w.taken), out.String())
	}
	handed, err := transaction.NewTransactionFromBEEF(w.taken[0].Tx)
	if err != nil || handed.MerklePath == nil {
		t.Fatalf("handed BEEF has no proof: %v", err)
	}
	if !strings.Contains(out.String(), "is back in the pool") {
		t.Fatalf("change: %s", out.String())
	}
	bal := r.balance(t)
	out.Reset()
	if got := Main("fund", []string{"-txid", txid}, r.env(), &out, &errb); got != 0 || !strings.Contains(out.String(), "in the pool already") || r.balance(t) != bal {
		t.Fatalf("change twice: exit %d: %s%s", got, out.String(), errb.String())
	}
}

// A withdrawal's change is recorded: fund -txid of it adds nothing.
func TestWithdrawThenFundTxid(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	newFakeWallet(t, r)
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	txid := readNotices(t, r.s.Home)[0].Txid
	bal := r.balance(t)
	out.Reset()
	if got := Main("fund", []string{"-txid", txid}, r.env(), &out, &errb); got != 0 || !strings.Contains(out.String(), "in the pool already") || r.balance(t) != bal {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
}

// Each inbox drain settles an import left pending.
func TestDrainReconciles(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	payer := r.payerHome(t)
	svc, logb := openService(t, r)
	sc, _ := svc.home.e.Signer().FundScript()
	tx := r.payTo(t, payer, sc, 2500)
	o := bwallet.Output{TxID: tx.TxID().String(), Vout: 0, Satoshis: 2500, LockingScript: hex.EncodeToString(sc.Bytes()), Height: r.chain.Height()}
	rec, err := loadRecord(r.s.Home, svc.home.e.Pool)
	if err != nil {
		t.Fatal(err)
	}
	rec.Pending = append(rec.Pending, pendingImport{Txid: o.TxID, Outputs: []bwallet.Output{o}})
	if err := rec.save(r.s.Home); err != nil {
		t.Fatal(err)
	}
	before := svc.home.e.Pool.Balance()
	svc.inbox.drain(context.Background())
	if got := svc.home.e.Pool.Balance(); got != before+2500 || !strings.Contains(logb.String(), "interrupted fund imports settled") {
		t.Fatalf("pool %d -> %d: %s", before, got, logb)
	}
	if rec, _ = loadRecord(r.s.Home, svc.home.e.Pool); len(rec.Pending) != 0 {
		t.Fatalf("still pending: %+v", rec.Pending)
	}
}

// A corrupt notice is left out of seeding with a warning naming it.
func TestSeedSkipsCorruptNotice(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	good := strings.Repeat("dd", 32)
	if _, err := writeNotice(r.s.Home, &notice{Txid: good}); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(r.s.Home, "payments", strings.Repeat("ee", 32)+".json")
	if err := os.WriteFile(bad, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	svc, logb := openService(t, r)
	if !strings.Contains(logb.String(), "withdrawal notice cannot be read") || !strings.Contains(logb.String(), bad) {
		t.Fatalf("not warned: %s", logb)
	}
	rec, err := loadRecord(r.s.Home, svc.home.e.Pool)
	if err != nil || !rec.Seeded || !rec.txids[good] {
		t.Fatalf("%+v %v", rec, err)
	}
}

func noticeTx(t *testing.T, n notice) *transaction.Transaction {
	t.Helper()
	b, _ := hex.DecodeString(n.BeefHex)
	tx, err := transaction.NewTransactionFromBEEF(b)
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

// A withdrawal of unknown submit whose coin paid something else is never
// handed over.
func TestRedeliverDoubleSpent(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	w := newFakeWallet(t, r)
	r.chain.Refuse = func(*transaction.Transaction) string { return "refused" }
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, r.env(), &out, &errb); got != 1 {
		t.Fatalf("exit %d", got)
	}
	r.chain.Refuse = nil
	n := readNotices(t, r.s.Home)[0]
	in := noticeTx(t, n).Inputs[0]
	r.chain.SpendElsewhere(in.SourceTXID.String(), in.SourceTxOutIndex, strings.Repeat("ee", 32))
	errb.Reset()
	if got := Main("withdraw", []string{"-redeliver", n.Txid}, r.env(), &out, &errb); got != 1 || !strings.Contains(errb.String(), "never mined") ||
		!strings.Contains(errb.String(), strings.Repeat("ee", 32)) || len(w.taken) != 0 {
		t.Fatalf("exit %d: %s", got, errb.String())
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

	// Open wrote fund.json.
	st, err := os.Stat(filepath.Join(r.s.Home, fundInfoFile))
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("fund.json: %v %v", st, err)
	}
	// No fund.json: today's "in use" error.
	raw, _ := os.ReadFile(filepath.Join(r.s.Home, fundInfoFile))
	_ = os.Remove(filepath.Join(r.s.Home, fundInfoFile))
	var out, errb bytes.Buffer
	if got := Main("fund", []string{"-txid", strings.Repeat("ab", 32)}, r.env(), &out, &errb); got != 1 || !strings.Contains(errb.String(), "in use") {
		t.Fatalf("no fund.json: exit %d: %s", got, errb.String())
	}
	if err := os.WriteFile(filepath.Join(r.s.Home, fundInfoFile), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	// Run drains the inbox and returns when its context ends.
	rctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	svc.Run(rctx)
	cancel()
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

// A coin that reached the pool before the record (an old import, withdraw
// change) or a coin a sheet in flight holds is never added again; the
// record is seeded on first load.
func TestImportGuards(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	h, _, err := r.s.open(false)
	if err != nil {
		t.Fatal(err)
	}
	defer h.unlock()
	outs := h.e.Pool.Outputs()
	// A coin in the pool before the record existed, then taken (a sheet
	// spent it): its txid is "already".
	o := outs[0]
	// The record is seeded at start (Open, or fund).
	if _, err := loadRecord(r.s.Home, h.e.Pool); err != nil {
		t.Fatal(err)
	}
	if _, err := h.e.Pool.Remove(o); err != nil {
		t.Fatal(err)
	}
	if _, already, err := addPayment(r.s.Home, h.e.Pool, &bwallet.Import{Txid: o.TxID, Outputs: []bwallet.Output{o}}); err != nil || !already {
		t.Fatalf("seeded txid: %v %v", already, err)
	}
	// An outpoint seeded under another txid is refused.
	if _, _, err := addPayment(r.s.Home, h.e.Pool, &bwallet.Import{Txid: strings.Repeat("aa", 32), Outputs: []bwallet.Output{o}}); !errors.Is(err, ErrImportRefused) {
		t.Fatalf("seeded outpoint: %v", err)
	}
	// A coin a sheet in flight holds is refused; a sheet's txid is "already".
	coin := bwallet.Output{TxID: strings.Repeat("bb", 32), Vout: 0, Satoshis: 5000}
	sheet := strings.Repeat("cc", 32)
	st := `{"pending":[{"tree":{"txid":"` + sheet + `"},"coin":{"txid":"` + coin.TxID + `","vout":0,"satoshis":5000}}]}`
	if err := os.WriteFile(filepath.Join(r.s.Home, stateFile), []byte(st), 0o600); err != nil {
		t.Fatal(err)
	}
	before := h.e.Pool.Balance()
	if _, _, err := addPayment(r.s.Home, h.e.Pool, &bwallet.Import{Txid: coin.TxID, Outputs: []bwallet.Output{coin}}); !errors.Is(err, ErrImportRefused) {
		t.Fatalf("coin in flight: %v", err)
	}
	if _, already, err := addPayment(r.s.Home, h.e.Pool, &bwallet.Import{Txid: sheet, Outputs: []bwallet.Output{{TxID: sheet, Vout: 1, Satoshis: 9}}}); err != nil || !already {
		t.Fatalf("sheet: %v %v", already, err)
	}
	// A withdrawal that went through is "already"; its change came in with it.
	wd := strings.Repeat("dd", 32)
	if _, err := writeNotice(r.s.Home, &notice{Txid: wd}); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(filepath.Join(r.s.Home, importedFile))
	if _, already, err := addPayment(r.s.Home, h.e.Pool, &bwallet.Import{Txid: wd, Outputs: []bwallet.Output{{TxID: wd, Vout: 1, Satoshis: 9}}}); err != nil || !already {
		t.Fatalf("withdrawal: %v %v", already, err)
	}
	if h.e.Pool.Balance() != before {
		t.Fatal("a guarded coin was added")
	}
}

// An import a crash left between the record and the pool is settled at
// start: added when unspent and nowhere, done when spent.
func TestReconcile(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	payer := r.payerHome(t)
	h, _, err := r.s.open(false)
	if err != nil {
		t.Fatal(err)
	}
	sc, _ := h.e.Signer().FundScript()
	tx := r.payTo(t, payer, sc, 3000)
	o := bwallet.Output{TxID: tx.TxID().String(), Vout: 0, Satoshis: 3000, LockingScript: hex.EncodeToString(sc.Bytes()), Height: r.chain.Height()}
	rec, err := loadRecord(r.s.Home, h.e.Pool)
	if err != nil {
		t.Fatal(err)
	}
	rec.Pending = append(rec.Pending, pendingImport{Txid: o.TxID, Outputs: []bwallet.Output{o}})
	if err := rec.save(r.s.Home); err != nil {
		t.Fatal(err)
	}
	before := h.e.Pool.Balance()
	// While pending, the payment is refused, not added.
	if _, _, err := addPayment(r.s.Home, h.e.Pool, &bwallet.Import{Txid: strings.Repeat("ab", 32), Outputs: []bwallet.Output{o}}); !errors.Is(err, ErrImportRefused) {
		t.Fatalf("pending: %v", err)
	}
	h.unlock()
	svc, logb := openService(t, r)
	if got := svc.home.e.Pool.Balance(); got != before+3000 || !strings.Contains(logb.String(), "interrupted fund imports settled") {
		t.Fatalf("pool %d -> %d: %s", before, got, logb)
	}
	rec, _ = loadRecord(r.s.Home, svc.home.e.Pool)
	if len(rec.Pending) != 0 || !rec.txids[o.TxID] {
		t.Fatalf("record %+v", rec)
	}
}

// fund refuses a fund.json that is not this home's.
func TestFundInfoStaleOrForeign(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	svc, _ := openService(t, r)
	path := filepath.Join(r.s.Home, fundInfoFile)
	// Foreign: a consistent file of another home.
	other, err := bwallet.Create(t.TempDir(), Profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFundInfo(r.s.Home, other); err != nil {
		t.Fatal(err)
	}
	var out, errb bytes.Buffer
	if got := Main("fund", []string{"-txid", strings.Repeat("ab", 32)}, r.env(), &out, &errb); got != 1 || !strings.Contains(errb.String(), "not this home's") {
		t.Fatalf("foreign: exit %d: %s", got, errb.String())
	}
	// Stale: this identity with another fund script.
	var fi fundInfo
	_ = writeFundInfo(r.s.Home, svc.home.e)
	raw, _ := os.ReadFile(path)
	_ = json.Unmarshal(raw, &fi)
	_ = writeFundInfo(r.s.Home, other)
	ofi, _, err := readFundInfo(r.s.Home, false)
	if err != nil {
		t.Fatal(err)
	}
	fi.Script, fi.Address = ofi.Script, ofi.Address
	if err := writeAtomic(path, fi); err != nil {
		t.Fatal(err)
	}
	errb.Reset()
	if got := Main("fund", []string{"-txid", strings.Repeat("ab", 32)}, r.env(), &out, &errb); got != 1 || !strings.Contains(errb.String(), "not this home's") {
		t.Fatalf("stale: exit %d: %s", got, errb.String())
	}
	if m, _ := filepath.Glob(filepath.Join(r.s.Home, inboxDir, "*.json")); len(m) != 0 {
		t.Fatal("dropped on a bad fund.json")
	}
	// Close removes it.
	svc.Close()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fund.json left: %v", err)
	}
}

// A spent payment in the inbox is warned of and marked .spent.
func TestInboxSpent(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	svc, logb := openService(t, r)
	svc.inbox.imp = func(context.Context, string) (*bwallet.Import, error) { return nil, bwallet.ErrSpent }
	txid := strings.Repeat("1a", 32)
	if _, err := dropInbox(r.s.Home, txid, time.Now()); err != nil {
		t.Fatal(err)
	}
	svc.inbox.drain(context.Background())
	if _, err := os.Stat(inboxPath(r.s.Home, txid) + spentSuffix); err != nil || !strings.Contains(logb.String(), "level=WARN") {
		t.Fatalf("%v %s", err, logb)
	}
}

// A wallet payment that cannot be dropped in the inbox names its txid and
// the command that imports it.
func TestFundWalletInboxFull(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	newFakeWallet(t, r)
	openService(t, r)
	for i := range inboxMax {
		txid := strings.Repeat("0", 62) + string("0123456789abcdef"[i/16]) + string("0123456789abcdef"[i%16])
		if _, err := dropInbox(r.s.Home, txid, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	var out, errb bytes.Buffer
	if got := Main("fund", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "6000"}, r.env(), &out, &errb); got != 1 {
		t.Fatalf("exit %d", got)
	}
	m := strings.Fields(out.String())
	txid := ""
	for i, f := range m {
		if f == "in" && i+1 < len(m) && len(m[i+1]) == 64 {
			txid = m[i+1]
		}
	}
	if txid == "" || !strings.Contains(errb.String(), "overlay-engine fund -txid "+txid) {
		t.Fatalf("%s%s", out.String(), errb.String())
	}
}

// A crash after a withdrawal was sent and before its change reached the
// pool leaves the change pending; the next start puts it in the pool, and
// fund -txid of the withdrawal adds nothing more.
func TestWithdrawCrashBeforeChange(t *testing.T) {
	r := newRig(t)
	r.funded(t)
	h, _, err := r.s.open(false)
	if err != nil {
		t.Fatal(err)
	}
	k, _ := ec.NewPrivateKey()
	dest, _ := script.NewAddressFromPublicKey(k.PubKey(), false)
	lock, _ := p2pkh.Lock(dest)
	change, _ := h.e.Signer().FundScript()
	tx := r.payTo(t, h.e, lock, 1000) // mined, change to the fund script
	if err := beginWithdrawal(r.s.Home, h.e.Pool, tx, change, func(string, ...any) {}); err != nil {
		t.Fatal(err)
	}
	txid := tx.TxID().String()
	if _, err := writeNotice(r.s.Home, &notice{Txid: txid, Satoshis: 1000}); err != nil {
		t.Fatal(err)
	}
	before := h.e.Pool.Balance()
	h.unlock() // the crash: payer.Change never ran
	want := tx.Outputs[1].Satoshis
	var out, errb bytes.Buffer
	if got := Main("fund", []string{"-txid", txid}, r.env(), &out, &errb); got != 0 || !strings.Contains(out.String(), "settled 1 interrupted") || !strings.Contains(out.String(), "in the pool already") {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	if got := r.balance(t); got != before+want {
		t.Fatalf("pool %d -> %d, want +%d", before, got, want)
	}
	out.Reset()
	if got := Main("fund", []string{"-txid", txid}, r.env(), &out, &errb); got != 0 || r.balance(t) != before+want {
		t.Fatalf("twice: exit %d: %s", got, out.String())
	}
}
