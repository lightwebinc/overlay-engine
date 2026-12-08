package integration

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/chaintoken"
	"github.com/lightwebinc/bdns/zonerec"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/bdns"
)

// bdnsParty is a key and its wallet.
type bdnsParty struct {
	w  wallet.Interface
	id []byte
}

func newBdnsParty(t *testing.T, b byte) bdnsParty {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	return bdnsParty{w: w, id: k.PubKey().Compressed()}
}

// bdnsState is one state as published: its leaves pieces, then its token.
type bdnsState struct {
	st     *zonerec.State
	pieces []*transaction.Transaction
	token  *transaction.Transaction
	beef   []byte // the token's, as published
}

// bdnsChain is one chain (a record set or an origin) over the test's
// headers, built with bdns's own record package: its owner and a second
// key, the owner's chain tree, the chain's states in order, and the live
// records that hang off it (a member first, then the host record, finding
// and challenge that need the member).
type bdnsChain struct {
	t            *testing.T
	hdr          *testutil.Headers
	height       uint32
	kind         zonerec.Chain
	owner, other bdnsParty
	tree         *transaction.Transaction
	id           [32]byte
	coins        byte
	states       []*bdnsState
	records      []*transaction.Transaction
}

func (c *bdnsChain) mine(tx *transaction.Transaction) {
	c.height++
	mineAlone(tx, c.height)
	c.hdr.Set(c.height, rootOf(c.t, tx), c.height+5)
}

func (c *bdnsChain) hex() string   { return hex.EncodeToString(c.id[:]) }
func (c *bdnsChain) topic() string { return zonerec.Topic(c.id) }

// coin is an input spending a mined transaction of one output anyone can
// spend, which pays a fee: an unmined token's BEEF carries what every input
// spends.
func (c *bdnsChain) coin() *transaction.TransactionInput {
	c.coins++
	src := transaction.NewTransaction()
	id := chainhash.Hash(bytes.Repeat([]byte{c.coins}, 32))
	src.AddInput(&transaction.TransactionInput{SourceTXID: &id, SequenceNumber: transaction.MaxTxInSequenceNum, UnlockingScript: &script.Script{}})
	src.AddOutput(&transaction.TransactionOutput{Satoshis: 1000, LockingScript: script.NewFromBytes([]byte{script.OpTRUE})})
	c.mine(src)
	return &transaction.TransactionInput{SourceTXID: src.TxID(), SourceTransaction: src, SequenceNumber: transaction.MaxTxInSequenceNum,
		UnlockingScript: &script.Script{}}
}

func newBdnsChain(t *testing.T, hdr *testutil.Headers, kind zonerec.Chain, height uint32) *bdnsChain {
	t.Helper()
	c := &bdnsChain{t: t, hdr: hdr, height: height, kind: kind, owner: newBdnsParty(t, 7), other: newBdnsParty(t, 5)}
	lock, err := kind.Derivation(zonerec.KeyIDChain).Lock(context.Background(), c.owner.w, "", [][]byte{zonerec.TagFunding}, false)
	if err != nil {
		t.Fatal(err)
	}
	c.tree = transaction.NewTransaction()
	c.tree.AddInput(c.coin())
	for range 2 {
		c.tree.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	}
	c.mine(c.tree)
	if kind == zonerec.ChainOrigin {
		c.id = zonerec.OriginID(c.owner.id, [32]byte(*c.tree.TxID()), 0)
	} else {
		c.id = zonerec.RecordSetID(c.owner.id, [32]byte(*c.tree.TxID()), 0)
	}
	return c
}

// bdnsLeaves are a small zone: the apex, mail and www, in key order.
func bdnsLeaves(last byte) []*zonerec.Leaf {
	a := func(name zonerec.Name) *zonerec.Leaf {
		return &zonerec.Leaf{Name: name, Type: zonerec.TypeA, TTL: 300, Data: []zonerec.Data{{zonerec.Raw([]byte{192, 0, 2, last})}}}
	}
	l := []*zonerec.Leaf{a(nil), a(zonerec.Name{"mail"}), a(zonerec.Name{"www"})}
	zonerec.SortLeaves(l)
	return l
}

// bdnsBigLeaves are leaves whose object is cut in two pieces.
func bdnsBigLeaves(t *testing.T) []*zonerec.Leaf {
	t.Helper()
	var leaves []*zonerec.Leaf
	for i := range 12 {
		l := &zonerec.Leaf{Name: zonerec.Name{"t" + string(rune('a'+i))}, Type: 16, TTL: 60}
		for j := range 3 {
			l.Data = append(l.Data, zonerec.Data{zonerec.Raw(bytes.Repeat([]byte{byte(i), byte(j)}, 2000))})
		}
		if err := l.SortData(); err != nil {
			t.Fatal(err)
		}
		leaves = append(leaves, l)
	}
	zonerec.SortLeaves(leaves)
	return leaves
}

// carriers mints one carrier of params for each record, signed by writer
// and funded by one mined tree of its own.
func (c *bdnsChain) carriers(params carrier.Params, recs [][]byte, writer bdnsParty) []*transaction.Transaction {
	c.t.Helper()
	ctx := context.Background()
	fl, err := carrier.FundingLock(ctx, writer.w, "", params)
	if err != nil {
		c.t.Fatal(err)
	}
	tree := transaction.NewTransaction()
	tree.AddInput(c.coin())
	for range recs {
		tree.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: fl})
	}
	c.mine(tree)
	var out []*transaction.Transaction
	for i, rec := range recs {
		tx, err := carrier.Mint(ctx, writer.w, "", params, rec, tree, uint32(i))
		if err != nil {
			c.t.Fatal(err)
		}
		out = append(out, tx)
	}
	return out
}

// state mints the chain's next state: its leaves pieces, written by
// writer, and its token on the state before (the chain tree at seq 0),
// signed by writer and owned by owner from then on; mined in a block of its
// own, or left unmined.
func (c *bdnsChain) state(owner, writer bdnsParty, leaves []*zonerec.Leaf, lapse uint64, mined bool) *bdnsState {
	c.t.Helper()
	ctx := context.Background()
	seq := uint64(len(c.states))
	var set *zonerec.RecordSet
	var origin *zonerec.Origin
	var object []byte
	var err error
	if c.kind == zonerec.ChainOrigin {
		origin = &zonerec.Origin{ID: c.id, Seq: seq, Genesis: c.owner.id, Owner: owner.id, AnchorTxid: [32]byte(*c.tree.TxID()),
			Base: [32]byte{1}, Secret: [32]byte{2}, Serial: uint32(seq) + 1, Lapse: lapse}
		object, err = origin.Commit(leaves)
	} else {
		set = &zonerec.RecordSet{ID: c.id, Seq: seq, Genesis: c.owner.id, Owner: owner.id, AnchorTxid: [32]byte(*c.tree.TxID()), Lapse: lapse}
		object, err = set.Commit(leaves)
	}
	if err != nil {
		c.t.Fatal(err)
	}
	st, err := zonerec.NewState(set, origin)
	if err != nil {
		c.t.Fatal(err)
	}
	s := &bdnsState{st: st}
	var recs [][]byte
	for _, p := range zonerec.Cut(st, writer.id, object) {
		rec, err := p.Encode()
		if err != nil {
			c.t.Fatal(err)
		}
		recs = append(recs, rec)
	}
	s.pieces = c.carriers(carrier.Params{Derivation: c.kind.Derivation(zonerec.KeyIDLeaves), FundingTag: zonerec.TagFunding,
		ValidatePayload: func(p []byte) error { _, err := zonerec.DecodePiece(p); return err }}, recs, writer)

	parent, keyID := c.tree, zonerec.KeyIDChain
	if seq > 0 {
		parent, keyID = c.states[seq-1].token, zonerec.KeyIDState
	}
	lock, err := zonerec.TokenLock(ctx, writer.w, "", st, transaction.Outpoint{Txid: *parent.TxID()})
	if err != nil {
		c.t.Fatal(err)
	}
	s.token = transaction.NewTransaction()
	s.token.AddInput(&transaction.TransactionInput{SourceTXID: parent.TxID(), SourceTransaction: parent, SequenceNumber: transaction.MaxTxInSequenceNum,
		UnlockingScriptTemplate: c.kind.Derivation(keyID).Unlocker(ctx, writer.w, "")})
	s.token.AddInput(c.coin())
	s.token.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	if err := s.token.Sign(); err != nil {
		c.t.Fatal(err)
	}
	if mined {
		c.mine(s.token)
		s.beef, err = chaintoken.TokenBEEF(s.token, parent)
	} else {
		s.beef, err = s.token.BEEF()
	}
	if err != nil {
		c.t.Fatal(err)
	}
	c.states = append(c.states, s)
	return s
}

// record mints the carrier of one attached record or host record.
func (c *bdnsChain) record(rec any, writer bdnsParty) {
	c.t.Helper()
	var raw []byte
	var err error
	keyID := zonerec.KeyIDAttach
	validate := func(p []byte) error { _, err := zonerec.DecodeAttached(p); return err }
	switch x := rec.(type) {
	case *zonerec.Attached:
		raw, err = x.Encode()
	case *zonerec.Host:
		raw, err = x.Encode()
		keyID = zonerec.KeyIDHost
		validate = func(p []byte) error { _, err := zonerec.DecodeHost(p); return err }
	}
	if err != nil {
		c.t.Fatal(err)
	}
	c.records = append(c.records, c.carriers(carrier.Params{Derivation: zonerec.MemberDerivation(keyID), FundingTag: zonerec.TagFunding,
		ValidatePayload: validate}, [][]byte{raw}, writer)...)
}

// newBdnsWorld is a chain in full: five states (the third of a leaves
// object of two pieces, the fourth a change of owner, the fifth unmined), a
// member, and the host record, finding and challenge that hang off it.
func newBdnsWorld(t *testing.T, hdr *testutil.Headers, kind zonerec.Chain, height uint32) *bdnsChain {
	t.Helper()
	c := newBdnsChain(t, hdr, kind, height)
	now := uint64(time.Now().Unix())
	lapse := now + 3600
	c.state(c.owner, c.owner, bdnsLeaves(1), lapse, true)
	c.state(c.owner, c.owner, bdnsLeaves(2), lapse, true)
	if s := c.state(c.owner, c.owner, bdnsBigLeaves(t), lapse, true); len(s.pieces) != 2 {
		t.Fatalf("%d pieces", len(s.pieces))
	}
	c.state(c.other, c.owner, bdnsLeaves(4), lapse+86400, true)
	c.state(c.other, c.other, bdnsLeaves(5), lapse+86400, false)

	web, host, finder := newBdnsParty(t, 21), newBdnsParty(t, 22), newBdnsParty(t, 24)
	www, exp := zonerec.Name{"www"}, now+600
	attached := func(kind uint64, writer bdnsParty, body []byte, err error) *zonerec.Attached {
		if err != nil {
			t.Fatal(err)
		}
		return &zonerec.Attached{Zone: c.id, Kind: kind, Writer: writer.id, Name: www, Expiry: exp, Body: body}
	}
	body, err := (&zonerec.Member{Host: host.id}).Encode()
	c.record(attached(zonerec.KindMember, web, body, err), web)
	c.record(&zonerec.Host{Host: host.id, Addresses: [][]byte{{192, 0, 2, 1}}, Port: 443, Protocols: []string{"h2"},
		CA: "ca.example.org", Methods: []string{"dns-01"}, Expiry: exp}, host)
	body, err = (&zonerec.Finding{Host: host.id}).Encode()
	c.record(attached(zonerec.KindFinding, finder, body, err), finder)
	body, err = (&zonerec.Challenge{Texts: []string{"tok-1"}}).Encode()
	c.record(attached(zonerec.KindChallenge, web, body, err), web)
	return c
}

// publish submits the states from seq from up to seq to on r, each state's
// pieces and then its token.
func (c *bdnsChain) publish(r *rig, from, to int) {
	c.t.Helper()
	for _, s := range c.states[from : to+1] {
		for _, p := range s.pieces {
			mustSubmit(c.t, r, c.topic(), testutil.BEEF(c.t, p))
		}
		mustSubmit(c.t, r, c.topic(), s.beef)
	}
}

// TestReplayBdns, for a record set and for an origin: host a holds a chain
// in full (five states, one of a leaves object of two pieces, one a change
// of owner, the last unmined; a member, a host record, a finding and a
// challenge). A host that holds none of it, with a chain view for the chain
// tree, and a host that holds the first two states and has no chain view
// are each leveled by one replay round from a, over a's ls_bdns and the
// pipeline: each state's pieces and then its token, in seq order, then the
// member and then the records that need it, nothing refused; both then
// answer every question as a does and hold the same unspent outputs; a
// second round replays nothing, before and after a restart of the host,
// and GASP neither pulled nor served the topic. A host that holds none and
// has no chain view is given no state (the first is a gap, and each state
// needs the one before) and the records all the same. Then a restarts and
// the same hosts are leveled again from its restored index.
func TestReplayBdns(t *testing.T) {
	for i, kind := range zonerec.Chains {
		t.Run(string(kind), func(t *testing.T) { replayBdns(t, kind, 400+uint32(i)*200) })
	}
}

func replayBdns(t *testing.T, kind zonerec.Chain, height uint32) {
	hdr := testutil.NewHeaders(300, nil)
	t.Cleanup(hdr.Close)
	c := newBdnsWorld(t, hdr, kind, height)
	asset := newAssetStub(t)
	asset.add(c.tree)
	topic := c.topic()
	carried := append(append([]string{}, topics...), topic)
	env := func(assetURL string) map[string]string {
		view := ""
		if assetURL != "" {
			view = "asset:" + assetURL
		}
		return map[string]string{"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
			"BDNS_ZONES": c.hex(), "BDNS_HEADERS_URL": hdr.URL, "BDNS_CHAIN": view}
	}
	mods := []string{"anytx", "bdns"}
	a := replayRig(t, hdr, env(""), carried, mods, nil)
	last := len(c.states) - 1
	c.publish(a, 0, last)
	for _, rec := range c.records {
		mustSubmit(t, a, topic, testutil.BEEF(t, rec))
	}

	zone := `"zone":"` + c.hex() + `"`
	qs := []string{`{"kind":"log",` + zone + `}`}
	for seq := range c.states {
		qs = append(qs, fmt.Sprintf(`{"kind":"leaves",%s,"seq":%d}`, zone, seq))
	}
	for _, k := range []string{"members", "hosts", "findings", "challenges"} {
		qs = append(qs, `{"kind":"`+k+`",`+zone+`}`)
	}
	snap := func(r *rig) string {
		_, state := r.Post("/lookup", "", []byte(`{"service":"ls_bdns","query":{"kind":"state",`+zone+`}}`))
		out := []string{"state: " + state}
		for _, q := range qs {
			out = append(out, q+": "+strings.Join(answered(t, r, "ls_bdns", q), ","))
		}
		return strings.Join(out, "\n")
	}
	var chain []string
	for _, s := range c.states {
		chain = append(chain, s.token.TxID().String()+".0")
	}
	logOf := func(r *rig) string { return fmt.Sprint(answered(t, r, "ls_bdns", `{"kind":"log",`+zone+`}`)) }
	if got := logOf(a); got != fmt.Sprint(sorted(chain...)) {
		t.Fatalf("host a's log is %v, want the chain %v", got, chain)
	}
	score := func(r *rig, tx *transaction.Transaction) float64 {
		t.Helper()
		o, err := r.H.Store.FindOutput(t.Context(), &transaction.Outpoint{Txid: *tx.TxID()}, &topic, nil, false)
		if err != nil || o == nil {
			t.Fatalf("%s is not stored: %v", tx.TxID(), err)
		}
		return o.Score
	}
	// admittedInOrder holds the store's admission order on r to the
	// chain's: each state's pieces, then its token, then the next state's;
	// the member after the last token and before the records that need it.
	admittedInOrder := func(r *rig) {
		t.Helper()
		at := 0.0
		for seq, s := range c.states {
			for i, p := range s.pieces {
				if sc := score(r, p); sc <= at {
					t.Fatalf("piece %d of state %d was admitted before the state below it", i, seq)
				}
			}
			tok := score(r, s.token)
			for i, p := range s.pieces {
				if score(r, p) >= tok {
					t.Fatalf("the token of state %d was admitted before its piece %d", seq, i)
				}
			}
			at = tok
		}
		member := score(r, c.records[0])
		if member <= at {
			t.Fatal("the member was admitted before the chain's last token")
		}
		for i, rec := range c.records[1:] {
			if score(r, rec) <= member {
				t.Fatalf("record %d was admitted before the member it needs", i+1)
			}
		}
	}
	// level runs one round on b, holding held states, against a.
	level := func(t *testing.T, b *rig, held int) {
		t.Helper()
		want := snap(a)
		if snap(b) == want {
			t.Fatal("host b is level before the round")
		}
		peer := a.Srv.URL
		tally := b.H.Syncer.ReplayRound(t.Context())
		if got := snap(b); got != want {
			t.Fatalf("after one round (%+v):\n%s\nwant\n%s", tally, got, want)
		}
		if fmt.Sprint(utxos(t, b, topic)) != fmt.Sprint(utxos(t, a, topic)) {
			t.Fatalf("unspent outputs:\n%v\nwant\n%v", utxos(t, b, topic), utxos(t, a, topic))
		}
		admittedInOrder(b)
		tokens, pieces := 0, 0
		for _, s := range c.states[held:] {
			tokens, pieces = tokens+1, pieces+len(s.pieces)
		}
		if tally.Results["ok"] != 1 || tally.Objects["admitted"] != tokens+pieces+len(c.records) || len(tally.Objects) != 1 {
			t.Fatalf("round: %+v", tally)
		}
		series := map[string]string{
			`overlay_go_replay_rounds_total{peer="` + peer + `",result="ok"}`:                        "1",
			`overlay_go_replay_objects_total{kind="token",result="admitted",topic="` + topic + `"}`:  fmt.Sprint(tokens),
			`overlay_go_replay_objects_total{kind="leaves",result="admitted",topic="` + topic + `"}`: fmt.Sprint(pieces),
			`overlay_go_replay_objects_total{kind="token",result="refused",topic="` + topic + `"}`:   "0",
			`overlay_go_replay_objects_total{kind="token",result="waiting",topic="` + topic + `"}`:   "0",
			`overlay_go_replay_objects_total{kind="leaves",result="refused",topic="` + topic + `"}`:  "0",
			`overlay_go_replay_gaps{peer="` + peer + `",topic="` + topic + `"}`:                      "0",
			`overlay_go_replay_topics`: "1",
			`overlay_go_gasp_objects_total{result="admitted",topic="` + topic + `"}`: "0",
		}
		for _, k := range []string{"member", "host", "finding", "challenge"} {
			series[`overlay_go_replay_objects_total{kind="`+k+`",result="admitted",topic="`+topic+`"}`] = "1"
		}
		for s, want := range series {
			if got := metricValue(t, b, s); got != want {
				t.Errorf("%s = %s, want %s", s, got, want)
			}
		}
		if q := metricValue(t, b, `overlay_go_replay_questions_total{peer="`+peer+`",result="ok"}`); q == "0" {
			t.Error("no question was asked")
		}
		if got := metricValue(t, b, `overlay_go_replay_questions_total{peer="`+peer+`",result="refused"}`); got != "0" {
			t.Errorf("host a refused %s questions", got)
		}
		again := b.H.Syncer.ReplayRound(t.Context())
		if len(again.Objects) != 0 || again.Results["ok"] != 1 {
			t.Fatalf("a second round: %+v", again)
		}
		b.Restart()
		if again = b.H.Syncer.ReplayRound(t.Context()); len(again.Objects) != 0 || again.Results["ok"] != 1 || snap(b) != want {
			t.Fatalf("a round after a restart: %+v", again)
		}
	}
	hosts := func(t *testing.T) {
		t.Run("none", func(t *testing.T) {
			before := asset.questions()
			b := replayRig(t, hdr, env(asset.URL), carried, mods, []string{a.Srv.URL})
			level(t, b, 0)
			if asset.questions() == before {
				t.Error("the chain view was not asked for the chain tree")
			}
		})
		t.Run("prefix", func(t *testing.T) {
			b := replayRig(t, hdr, env(""), carried, mods, []string{a.Srv.URL})
			c.publish(b, 0, 1)
			level(t, b, 2)
		})
	}
	// What the replayer rests on: the host stores a mined token alone with
	// its proof (the parent it was published with is not kept), answers a
	// spent token as it does an unspent one, and stores what arrived
	// unmined whole: the latest token with what both its inputs spend, a
	// carrier with its funding tree.
	storedAs := func(r *rig) {
		t.Helper()
		if got := fmt.Sprint(stored(t, r, "ls_bdns", qs[0])); got != "[1 mined 1 mined 1 mined 1 mined 3 unmined]" {
			t.Fatalf("the log is answered as %s", got)
		}
		for _, q := range qs[1:] {
			for _, o := range stored(t, r, "ls_bdns", q) {
				if o != "2 unmined" {
					t.Fatalf("%s is answered as %s", q, o)
				}
			}
		}
	}
	storedAs(a)
	hosts(t)
	// With no chain view a host that holds none is given nothing: a peer
	// stores the first token alone, and its parent is the chain tree.
	t.Run("none, no chain view", func(t *testing.T) {
		b := replayRig(t, hdr, env(""), carried, mods, []string{a.Srv.URL})
		tally := b.H.Syncer.ReplayRound(t.Context())
		if tally.Objects["admitted"] != len(c.records) || len(tally.Objects) != 1 || logOf(b) != "[]" {
			t.Fatalf("round: %+v, log %s", tally, logOf(b))
		}
		for _, k := range []string{"token", "leaves"} {
			if got := metricValue(t, b, `overlay_go_replay_objects_total{kind="`+k+`",result="admitted",topic="`+topic+`"}`); got != "0" {
				t.Errorf("%s objects admitted = %s, want 0", k, got)
			}
		}
		if got := metricValue(t, b, `overlay_go_replay_gaps{peer="`+a.Srv.URL+`",topic="`+topic+`"}`); got != "1" {
			t.Errorf("gaps = %s, want 1", got)
		}
	})
	if got := metricValue(t, a, `overlay_go_gasp_served_total{result="replay-only",route="sync"}`); got != "0" {
		t.Errorf("GASP was asked for the topic %s times", got)
	}

	// Host a restarts: its index is rebuilt from the store.
	want := snap(a)
	for k, v := range env("") {
		t.Setenv(k, v)
	}
	a.Restart()
	if got := snap(a); got != want {
		t.Fatalf("restarted, host a answers\n%s\nwant\n%s", got, want)
	}
	storedAs(a)
	t.Run("restarted peer", hosts)
}
