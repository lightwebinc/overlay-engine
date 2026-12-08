package integration

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/chaintoken"
	"github.com/lightwebinc/bcommon/pushdrop"
	"github.com/lightwebinc/bweb/siterec"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/bweb"
)

// assetStub is a stand-in for a node's asset API, as far as a replayer
// reads a chain tree from it: a transaction's bytes, its placement and its
// proof, for the mined transactions it was given.
type assetStub struct {
	*httptest.Server
	mu    sync.Mutex
	txs   map[string]*transaction.Transaction
	asked int
}

func newAssetStub(t *testing.T) *assetStub {
	t.Helper()
	a := &assetStub{txs: map[string]*transaction.Transaction{}}
	find := func(w http.ResponseWriter, r *http.Request) *transaction.Transaction {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.asked++
		tx := a.txs[r.PathValue("txid")]
		if tx == nil {
			http.NotFound(w, r)
		}
		return tx
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/tx/{txid}", func(w http.ResponseWriter, r *http.Request) {
		if tx := find(w, r); tx != nil {
			_, _ = w.Write(tx.Bytes())
		}
	})
	mux.HandleFunc("GET /api/v1/txmeta/{txid}/json", func(w http.ResponseWriter, r *http.Request) {
		if tx := find(w, r); tx != nil {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"blockHashes":["%s"],"blockHeights":[%d],"subtreeIdxs":[0],"mainChainIndex":0}`,
				chainhash.Hash{}.String(), tx.MerklePath.BlockHeight)
		}
	})
	mux.HandleFunc("GET /api/v1/merkle_proof/{txid}", func(w http.ResponseWriter, r *http.Request) {
		if tx := find(w, r); tx != nil {
			_, _ = w.Write(tx.MerklePath.Bytes())
		}
	})
	a.Server = httptest.NewServer(mux)
	t.Cleanup(a.Close)
	return a
}

// add gives the stub a mined transaction to serve.
func (a *assetStub) add(tx *transaction.Transaction) {
	a.mu.Lock()
	a.txs[tx.TxID().String()] = tx
	a.mu.Unlock()
}

func (a *assetStub) questions() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.asked
}

// stored is how a host answers each output of a lookup: the transactions
// its BEEF carries, and whether its subject is proven.
func stored(t *testing.T, r *rig, service, query string) []string {
	t.Helper()
	code, body := r.post("/lookup", "", []byte(`{"service":"`+service+`","query":`+query+`}`))
	var a answer
	if code != 200 || json.Unmarshal([]byte(body), &a) != nil {
		t.Fatalf("%s %s: %d %s", service, query, code, body)
	}
	var out []string
	for _, o := range a.Outputs {
		b := make([]byte, len(o.Beef))
		for i, x := range o.Beef {
			b[i] = byte(x)
		}
		beef, tx, _, err := transaction.ParseBeef(b)
		if err != nil {
			t.Fatal(err)
		}
		state := "unmined"
		if tx.MerklePath != nil {
			state = "mined"
		}
		out = append(out, fmt.Sprintf("%d %s", len(beef.Transactions), state))
	}
	return out
}

// bwebParty is a key and its wallet.
type bwebParty struct {
	w  wallet.Interface
	id []byte
}

func newBwebParty(t *testing.T, b byte) bwebParty {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	return bwebParty{w: w, id: k.PubKey().Compressed()}
}

// bwebSite is one site over the test's headers, built with bweb's own
// record package: its owner, a server and an auditor, the owner's chain
// tree, the site's tokens in chain order with the BEEF each is published in
// (the token and its parent), and the records that hang off the site: open
// terms beside their hosting output, the server's advertisement, and an
// auditor's outcome on a funding tree of its own.
type bwebSite struct {
	t                      *testing.T
	hdr                    *testutil.Headers
	height                 uint32
	owner, server, auditor bwebParty
	tree                   *transaction.Transaction
	id                     [32]byte
	tokens                 []*transaction.Transaction
	beefs                  [][]byte
	terms, ad, outcome     *transaction.Transaction
	records                [][]byte // terms, advertisement, outcome, as published
}

func (s *bwebSite) mine(tx *transaction.Transaction) {
	s.height++
	mineAlone(tx, s.height)
	s.hdr.Set(s.height, rootOf(s.t, tx), s.height+5)
}

func (s *bwebSite) lock(p bwebParty, d pushdrop.Derivation, fields [][]byte, sign bool) *script.Script {
	s.t.Helper()
	l, err := d.Lock(context.Background(), p.w, "", fields, sign)
	if err != nil {
		s.t.Fatal(err)
	}
	return l
}

// bwebCoin is an input from nowhere: a mined transaction's inputs are
// never read.
func bwebCoin(b byte) *transaction.TransactionInput {
	id := chainhash.Hash(bytes.Repeat([]byte{b}, 32))
	return &transaction.TransactionInput{SourceTXID: &id, SequenceNumber: transaction.MaxTxInSequenceNum, UnlockingScript: &script.Script{}}
}

func (s *bwebSite) hex() string   { return hex.EncodeToString(s.id[:]) }
func (s *bwebSite) topic() string { return siterec.Topic(s.id) }

// newBwebSite is a site of n tokens with its records, every transaction
// but the outcome mined in a block of its own from height.
func newBwebSite(t *testing.T, hdr *testutil.Headers, height uint32, n int) *bwebSite {
	t.Helper()
	ctx := context.Background()
	s := &bwebSite{t: t, hdr: hdr, height: height, owner: newBwebParty(t, 7), server: newBwebParty(t, 5), auditor: newBwebParty(t, 9)}
	s.tree = transaction.NewTransaction()
	s.tree.AddInput(bwebCoin(1))
	s.tree.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: s.lock(s.owner, siterec.SiteChainDerivation, [][]byte{siterec.TagFunding}, false)})
	s.mine(s.tree)
	s.id = siterec.SiteID(s.owner.id, [32]byte(*s.tree.TxID()), 0)

	parent, prev := s.tree, [32]byte{}
	for seq := range n {
		rec, err := (&siterec.Site{Site: s.id, Bucket: "docs_kqjfmxqhtp", Owner: s.owner.id, BucketID: [32]byte{2}, Seq: uint64(seq), Prev: prev,
			Hosts: []string{"docs.example.com"}, Index: "index.html", Public: true, Created: uint64(time.Now().Unix()),
			OriginTxid: [32]byte(*s.tree.TxID()), OriginVout: 0}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		tx := transaction.NewTransaction()
		tx.AddInput(&transaction.TransactionInput{SourceTXID: parent.TxID(), SequenceNumber: transaction.MaxTxInSequenceNum, UnlockingScript: &script.Script{}})
		tx.AddInput(bwebCoin(2))
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: s.lock(s.owner, siterec.SiteDerivation, [][]byte{siterec.TagSite, rec}, true)})
		s.mine(tx)
		beef, err := chaintoken.TokenBEEF(tx, parent)
		if err != nil {
			t.Fatal(err)
		}
		s.tokens, s.beefs = append(s.tokens, tx), append(s.beefs, beef)
		parent, prev = tx, [32]byte(*tx.TxID())
	}

	terms := &siterec.Terms{Site: s.id, Vout: 0, Satoshis: 30000, T: 2, K: 3, Term: 7 * 24 * 3600, Deadline: 1008, CheckC: 16,
		FirstByte: 2000, Created: uint64(time.Now().Unix()), Owner: s.owner.id}
	rec, err := terms.Encode()
	if err != nil {
		t.Fatal(err)
	}
	s.terms = transaction.NewTransaction()
	s.terms.AddInput(bwebCoin(3))
	s.terms.AddOutput(&transaction.TransactionOutput{Satoshis: terms.Satoshis, LockingScript: s.lock(s.owner, siterec.HostingDerivation, [][]byte{siterec.TagHosting}, false)})
	s.terms.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: s.lock(s.owner, siterec.TermsDerivation, [][]byte{siterec.TagTerms, rec}, true)})
	s.mine(s.terms)

	if rec, err = (&siterec.Advertisement{Host: s.server.id, Site: s.id, URL: "https://192.0.2.10:8443", Location: "LAX", Country: "US",
		Expiry: uint64(time.Now().Add(24 * time.Hour).Unix())}).Encode(); err != nil {
		t.Fatal(err)
	}
	s.ad = transaction.NewTransaction()
	s.ad.AddInput(bwebCoin(4))
	s.ad.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: s.lock(s.server, siterec.ServeDerivation, [][]byte{siterec.TagServe, rec}, true)})
	s.mine(s.ad)

	params := carrier.Params{Derivation: siterec.OutcomeDerivation, FundingTag: siterec.TagFunding,
		ValidatePayload: func(p []byte) error { _, err := siterec.DecodeOutcome(p); return err }}
	fl, err := carrier.FundingLock(ctx, s.auditor.w, "", params)
	if err != nil {
		t.Fatal(err)
	}
	funds := transaction.NewTransaction()
	funds.AddInput(bwebCoin(5))
	funds.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: fl})
	s.mine(funds)
	if rec, err = (&siterec.Outcome{Site: s.id, AdTxid: [32]byte(*s.ad.TxID()), AdVout: 0, Token: [32]byte(*s.tokens[n-1].TxID()), Samples: 16, Passed: 16,
		Pass: true, At: uint64(time.Now().Unix()), Auditor: s.auditor.id}).Encode(); err != nil {
		t.Fatal(err)
	}
	if s.outcome, err = carrier.Mint(ctx, s.auditor.w, "", params, rec, funds, 0); err != nil {
		t.Fatal(err)
	}
	for _, tx := range []*transaction.Transaction{s.terms, s.ad, s.outcome} {
		s.records = append(s.records, testutil.BEEF(t, tx))
	}
	return s
}

// TestReplayBweb: host a holds a site in full (five tokens, open terms, an
// advertisement and an outcome). A host that holds none of it, with a chain
// source for the site's chain tree, and a host that holds the first two
// tokens and has no chain source are each leveled by one replay round from
// a, over a's ls_bweb and the pipeline: every token admitted in chain
// order, then the records, nothing refused; both then answer every
// question as a does and hold the same unspent outputs; a second round
// replays nothing, before and after a restart of the host, and GASP neither
// pulled nor served the topic. A host that holds none and has no chain
// source is given every token but the first, which is a gap. Then a
// restarts, so its index lists only the unspent token, and the same two
// kinds of host are leveled again: each predecessor asked for by its
// outpoint (the token question), which a answers from its storage.
func TestReplayBweb(t *testing.T) {
	hdr := testutil.NewHeaders(300, nil)
	t.Cleanup(hdr.Close)
	s := newBwebSite(t, hdr, 400, 5)
	asset := newAssetStub(t)
	asset.add(s.tree)
	topic := s.topic()
	carried := append(append([]string{}, topics...), topic)
	env := func(assetURL string) map[string]string {
		return map[string]string{"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
			"BWEB_SITES": s.hex(), "BWEB_HEADERS_URL": hdr.URL, "BWEB_ASSET_URL": assetURL}
	}
	mods := []string{"anytx", "bweb"}
	a := replayRig(t, hdr, env(""), carried, mods, nil)
	for _, beef := range append(append([][]byte{}, s.beefs...), s.records...) {
		mustSubmit(t, a, topic, beef)
	}
	site := `"site":"` + s.hex() + `"`
	kinds := []string{"site", "tokens", "terms", "ads", "outcomes"}
	snap := func(r *rig, skip string) string {
		var out []string
		for _, k := range kinds {
			if k != skip {
				out = append(out, k+": "+strings.Join(answered(t, r, "ls_bweb", `{"kind":"`+k+`",`+site+`}`), ","))
			}
		}
		return strings.Join(out, "\n")
	}
	var chain []string
	for _, tx := range s.tokens {
		chain = append(chain, tx.TxID().String()+".0")
	}
	if got := answered(t, a, "ls_bweb", `{"kind":"tokens",`+site+`}`); fmt.Sprint(got) != fmt.Sprint(sorted(chain...)) {
		t.Fatalf("host a lists %v, want the chain %v", got, chain)
	}
	// admittedInOrder holds the store's admission order of the site's
	// tokens on r to the chain's.
	admittedInOrder := func(r *rig) {
		t.Helper()
		last := 0.0
		for seq, tx := range s.tokens {
			o, err := r.h.Store.FindOutput(t.Context(), &transaction.Outpoint{Txid: *tx.TxID()}, &topic, nil, false)
			if err != nil || o == nil {
				t.Fatalf("token %d is not stored: %v", seq, err)
			}
			if spent := seq < len(s.tokens)-1; o.Spent != spent {
				t.Fatalf("token %d: spent %v, want %v", seq, o.Spent, spent)
			}
			if o.Score <= last {
				t.Fatalf("token %d was admitted before its predecessor (scores %v, %v)", seq, o.Score, last)
			}
			last = o.Score
		}
	}
	// level runs one round on b, holding held tokens, against a.
	level := func(t *testing.T, b *rig, held int, skip string, questions bool) {
		t.Helper()
		want := snap(a, skip)
		if snap(b, skip) == want {
			t.Fatal("host b is level before the round")
		}
		peer := a.srv.URL
		asked := metricValue(t, a, `bweb_lookups_total{kind="token"}`)
		tally := b.h.Syncer.ReplayRound(t.Context())
		if got := snap(b, skip); got != want {
			t.Fatalf("after one round (%+v):\n%s\nwant\n%s", tally, got, want)
		}
		if got := answered(t, b, "ls_bweb", `{"kind":"tokens",`+site+`}`); fmt.Sprint(got) != fmt.Sprint(sorted(chain...)) {
			t.Fatalf("host b lists %v, want the chain %v", got, chain)
		}
		if fmt.Sprint(utxos(t, b, topic)) != fmt.Sprint(utxos(t, a, topic)) {
			t.Fatalf("unspent outputs:\n%v\nwant\n%v", utxos(t, b, topic), utxos(t, a, topic))
		}
		admittedInOrder(b)
		tokens := len(s.tokens) - held
		if tally.Results["ok"] != 1 || tally.Objects["admitted"] != tokens+3 || len(tally.Objects) != 1 {
			t.Fatalf("round: %+v", tally)
		}
		for series, want := range map[string]string{
			`overlay_go_replay_rounds_total{peer="` + peer + `",result="ok"}`:                                "1",
			`overlay_go_replay_objects_total{kind="token",result="admitted",topic="` + topic + `"}`:          fmt.Sprint(tokens),
			`overlay_go_replay_objects_total{kind="terms",result="admitted",topic="` + topic + `"}`:          "1",
			`overlay_go_replay_objects_total{kind="advertisements",result="admitted",topic="` + topic + `"}`: "1",
			`overlay_go_replay_objects_total{kind="outcome",result="admitted",topic="` + topic + `"}`:        "1",
			`overlay_go_replay_objects_total{kind="token",result="refused",topic="` + topic + `"}`:           "0",
			`overlay_go_replay_objects_total{kind="token",result="waiting",topic="` + topic + `"}`:           "0",
			`overlay_go_replay_gaps{peer="` + peer + `",topic="` + topic + `"}`:                              "0",
			`overlay_go_replay_topics`: "1",
			`overlay_go_gasp_objects_total{result="admitted",topic="` + topic + `"}`: "0",
		} {
			if got := metricValue(t, b, series); got != want {
				t.Errorf("%s = %s, want %s", series, got, want)
			}
		}
		if q := metricValue(t, b, `overlay_go_replay_questions_total{peer="`+peer+`",result="ok"}`); q == "0" {
			t.Error("no question was asked")
		}
		if got := metricValue(t, b, `overlay_go_replay_questions_total{peer="`+peer+`",result="refused"}`); got != "0" {
			t.Errorf("host a refused %s questions", got)
		}
		if now := metricValue(t, a, `bweb_lookups_total{kind="token"}`); (now != asked) != questions {
			t.Errorf("token questions of host a went from %s to %s", asked, now)
		}
		again := b.h.Syncer.ReplayRound(t.Context())
		if len(again.Objects) != 0 || again.Results["ok"] != 1 {
			t.Fatalf("a second round: %+v", again)
		}
		// Restarted, host b's index lists only the unspent token; what its
		// topic applied is not offered again.
		b.restart()
		if again = b.h.Syncer.ReplayRound(t.Context()); len(again.Objects) != 0 || again.Results["ok"] != 1 {
			t.Fatalf("a round after a restart: %+v", again)
		}
	}
	hosts := func(t *testing.T, skip string, questions bool) {
		t.Run("none", func(t *testing.T) {
			before := asset.questions()
			b := replayRig(t, hdr, env(asset.URL), carried, mods, []string{a.srv.URL})
			level(t, b, 0, skip, questions)
			if asset.questions() == before {
				t.Error("the chain source was not asked for the chain tree")
			}
		})
		t.Run("prefix", func(t *testing.T) {
			b := replayRig(t, hdr, env(""), carried, mods, []string{a.srv.URL})
			for _, beef := range s.beefs[:2] {
				mustSubmit(t, b, topic, beef)
			}
			level(t, b, 2, skip, questions)
		})
	}
	// What the replayer rests on: the host stores a mined token alone with
	// its proof (the parent it was published with is not kept), answers a
	// spent token as it does an unspent one, and stores an unmined carrier
	// whole, with its funding tree.
	if got := fmt.Sprint(stored(t, a, "ls_bweb", `{"kind":"tokens",`+site+`}`)); got != "[1 mined 1 mined 1 mined 1 mined 1 mined]" {
		t.Fatalf("host a answers its tokens as %s", got)
	}
	if got := fmt.Sprint(stored(t, a, "ls_bweb", `{"kind":"outcomes",`+site+`}`)); got != "[2 unmined]" {
		t.Fatalf("host a answers its outcome as %s", got)
	}
	hosts(t, "", false)
	// With no chain source a host that holds none is not given the first
	// token, whose parent is the chain tree: a gap. The tokens above it are
	// admitted, each on the parent the peer gave, and the records; the
	// host then answers the site's settings as a does.
	t.Run("none, no chain source", func(t *testing.T) {
		b := replayRig(t, hdr, env(""), carried, mods, []string{a.srv.URL})
		tally := b.h.Syncer.ReplayRound(t.Context())
		if tally.Results["ok"] != 1 || tally.Objects["admitted"] != len(s.tokens)-1+3 || len(tally.Objects) != 1 {
			t.Fatalf("round: %+v", tally)
		}
		if got := metricValue(t, b, `overlay_go_replay_gaps{peer="`+a.srv.URL+`",topic="`+topic+`"}`); got != "1" {
			t.Errorf("gaps = %s, want 1", got)
		}
		if got := answered(t, b, "ls_bweb", `{"kind":"tokens",`+site+`}`); fmt.Sprint(got) != fmt.Sprint(sorted(chain[1:]...)) {
			t.Fatalf("host b lists %v, want %v", got, chain[1:])
		}
		for _, k := range []string{"site", "terms", "ads", "outcomes"} {
			q := `{"kind":"` + k + `",` + site + `}`
			if got, want := answered(t, b, "ls_bweb", q), answered(t, a, "ls_bweb", q); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("%s: %v, want %v", k, got, want)
			}
		}
	})
	if got := metricValue(t, a, `overlay_go_gasp_served_total{result="replay-only",route="sync"}`); got != "0" {
		t.Errorf("GASP was asked for the topic %s times", got)
	}

	// Host a restarts: its index is rebuilt from the unspent rows, so its
	// tokens answer lists only the latest; the store still holds the spent
	// ones, which the token question answers by outpoint.
	for k, v := range env("") {
		t.Setenv(k, v)
	}
	a.restart()
	if got := answered(t, a, "ls_bweb", `{"kind":"tokens",`+site+`}`); fmt.Sprint(got) != fmt.Sprint(chain[len(chain)-1:]) {
		t.Fatalf("restarted, host a lists %v, want only %v", got, chain[len(chain)-1:])
	}
	for seq, op := range chain {
		if got := answered(t, a, "ls_bweb", `{"kind":"token",`+site+`,"token":"`+op+`"}`); fmt.Sprint(got) != fmt.Sprint([]string{op}) {
			t.Fatalf("restarted, host a answers token %d (%s) with %v", seq, op, got)
		}
	}
	t.Run("restarted peer", func(t *testing.T) { hosts(t, "tokens", true) })
}
