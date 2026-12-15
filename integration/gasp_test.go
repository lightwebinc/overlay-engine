package integration

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/gasp"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/catchup"
	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

var loopback = []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")}

// gaspRig is a host carrying topics under modules that pulls from peers.
func gaspRig(t *testing.T, hdr *testutil.Headers, carried, modules, peers []string) *rig {
	t.Helper()
	return gaspRigWith(t, hdr, carried, modules, peers, nil)
}

// gaspRigWith is gaspRig with its configuration changed by edit first.
func gaspRigWith(t *testing.T, hdr *testutil.Headers, carried, modules, peers []string, edit func(*config.Config)) *rig {
	t.Helper()
	dir := t.TempDir()
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: carried, Modules: modules,
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
		GASPPeers: peers, GASPInterval: time.Minute, GASPConcurrency: 4, GASPAllow: loopback, GASPServePerSec: 2000,
	}}}
	if edit != nil {
		edit(r.Cfg)
	}
	r.Start()
	t.Cleanup(r.Stop)
	return r
}

// utxos is a topic's unspent outputs as txid.vout, sorted.
func utxos(t *testing.T, r *rig, topic string) []string {
	t.Helper()
	outs, err := r.H.Store.FindUTXOsForTopic(t.Context(), topic, 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	var s []string
	for _, o := range outs {
		s = append(s, o.Outpoint.String())
	}
	slices.Sort(s)
	return s
}

// answered is a lookup's outputs as txid.vout, sorted.
func answered(t *testing.T, r *rig, service, query string) []string {
	t.Helper()
	code, body := r.Post("/lookup", "", []byte(`{"service":"`+service+`","query":`+query+`}`))
	var a answer
	if code != 200 || json.Unmarshal([]byte(body), &a) != nil || a.Type != "output-list" {
		t.Fatalf("%s %s: %d %s", service, query, code, body)
	}
	var out []string
	for _, o := range a.Outputs {
		b := make([]byte, len(o.Beef))
		for i, x := range o.Beef {
			b[i] = byte(x)
		}
		_, tx, _, err := transaction.ParseBeef(b)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("%s.%d", tx.TxID().String(), o.OutputIndex))
	}
	slices.Sort(out)
	return out
}

func mustSubmit(t *testing.T, r *rig, topicsHdr string, beef []byte) {
	t.Helper()
	if code, body := r.Submit(topicsHdr, beef); code != 200 || strings.Contains(body, `"outputsToAdmit":[]`) {
		t.Fatalf("submit %s: %d %s", topicsHdr, code, body)
	}
}

func metric(t *testing.T, r *rig, series string) string {
	t.Helper()
	_, m := r.Get("/metrics")
	for _, l := range strings.Split(m, "\n") {
		if strings.HasPrefix(l, series+" ") {
			return strings.TrimPrefix(l, series+" ")
		}
	}
	t.Fatalf("no series %s", series)
	return ""
}

// TestGASPCatchUp: host b misses objects host a admitted (a spend, a
// committed-record carrier on two topics, an unproven chain of depth three,
// a child of an output b holds); one round of b's pull from a leaves both
// hosts with the same unspent outputs and the same answers. Ancestors b
// already holds are read from its own blobs, never fetched. The cursor
// advances and survives a restart: the next pull fetches only what is new.
func TestGASPCatchUp(t *testing.T) {
	f := testutil.NewFixture(t, 0x61)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	a := gaspRig(t, hdr, topics, []string{"anytx"}, nil)
	b := gaspRig(t, hdr, topics, []string{"anytx"}, []string{a.Srv.URL})

	s0 := f.Spend(t, 0)
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, s0))
	mustSubmit(t, b, "tm_a", testutil.BEEF(t, s0))
	s1 := f.Spend(t, 1)
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, s1))
	c := f.Carrier(t, 2)
	mustSubmit(t, a, "tm_a,tm_b", testutil.BEEF(t, c))
	chain := f.Chain(t, 3, 3)
	mustSubmit(t, a, "tm_b", testutil.BEEF(t, chain))
	k := transaction.NewTransaction()
	k.AddInputFromTx(s0, 0, f.Unlocker())
	k.AddOutput(&transaction.TransactionOutput{Satoshis: 48_000, LockingScript: s0.Outputs[0].LockingScript})
	if err := k.Sign(); err != nil {
		t.Fatal(err)
	}
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, k))

	for _, topic := range topics {
		if slices.Equal(utxos(t, a, topic), utxos(t, b, topic)) {
			t.Fatalf("%s: b already level before the pull", topic)
		}
	}
	tally := b.H.Syncer.Round(t.Context())
	if tally.Pulls != 2 || tally.Results["ok"] != 2 || tally.Objects["admitted"] != 5 || tally.Missing != 6 {
		t.Fatalf("round: %+v", tally)
	}
	// Nodes, by pull. A pull keeps the proven nodes it fetched (the source,
	// which s1, c and the chain all spend), but graphs fetched at the same
	// moment each ask for one before either has kept it.
	//   tm_a: s1, c and k, and the source once, or twice when s1's and c's
	//         graphs ask together: 4 or 5. k's parent s0 is b's own, read
	//         from its blobs.
	//   tm_b: the chain with its two unproven ancestors and the source: 4,
	//         when tm_a's pull admitted c first, so that c is b's own.
	// The two topics are pulled at once, so tm_b's pull may reach c before
	// tm_a's has admitted it. It then fetches c (one node more), and c's
	// graph and the chain's may ask for the source together (one more): 4 to
	// 6. Every one of them is a transaction b did not hold when it was
	// asked for: 8 to 11 nodes in all (8 or 9 when the pulls ran one after
	// the other).
	if tally.Nodes < 8 || tally.Nodes > 11 {
		t.Fatalf("nodes fetched: %d, want 8 to 11 (held ancestors are not fetched)", tally.Nodes)
	}
	nodes := fmt.Sprint(tally.Nodes)
	for _, topic := range topics {
		if ua, ub := utxos(t, a, topic), utxos(t, b, topic); !slices.Equal(ua, ub) {
			t.Fatalf("%s after the pull:\na %v\nb %v", topic, ua, ub)
		}
	}
	if qa, qb := answered(t, a, "ls_anytx", `{"all":true}`), answered(t, b, "ls_anytx", `{"all":true}`); !slices.Equal(qa, qb) || len(qa) != 6 {
		t.Fatalf("answers:\na %v\nb %v", qa, qb)
	}
	if got := metric(t, b, `overlay_go_gasp_objects_total{result="admitted",topic="tm_a"}`); got != "3" {
		t.Fatalf("admitted on tm_a: %s", got)
	}
	if got := metric(t, b, `overlay_go_gasp_nodes_fetched_total{peer="`+a.Srv.URL+`"}`); got != nodes {
		t.Fatalf("nodes metric: %s", got)
	}
	if got := metric(t, a, `overlay_go_gasp_served_total{result="ok",route="node"}`); got != nodes {
		t.Fatalf("a served nodes: %s", got)
	}
	cursor, err := b.H.Store.GetLastInteraction(t.Context(), a.Srv.URL, "tm_a")
	if err != nil || cursor <= 0 {
		t.Fatalf("cursor: %v %v", cursor, err)
	}

	// Nothing new: nothing fetched. After a restart, the same.
	if again := b.H.Syncer.Round(t.Context()); again.Missing != 0 || again.Nodes != 0 || again.Results["ok"] != 2 {
		t.Fatalf("second round: %+v", again)
	}
	b.Restart()
	if after := b.H.Syncer.Round(t.Context()); after.Missing != 0 || after.Nodes != 0 {
		t.Fatalf("after restart: %+v", after)
	}
	if c2, _ := b.H.Store.GetLastInteraction(t.Context(), a.Srv.URL, "tm_a"); c2 != cursor {
		t.Fatalf("cursor after restart %v, before %v", c2, cursor)
	}

	// A new object on a: the pull fetches it alone (its parent s1 is b's
	// now, admitted by the first pull).
	n := transaction.NewTransaction()
	n.AddInputFromTx(s1, 1, f.Unlocker())
	n.AddOutput(&transaction.TransactionOutput{Satoshis: 48_000, LockingScript: s1.Outputs[1].LockingScript})
	if err := n.Sign(); err != nil {
		t.Fatal(err)
	}
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, n))
	if next := b.H.Syncer.Round(t.Context()); next.Missing != 1 || next.Objects["admitted"] != 1 || next.Nodes != 1 {
		t.Fatalf("new object: %+v", next)
	}
	if ua, ub := utxos(t, a, "tm_a"), utxos(t, b, "tm_a"); !slices.Equal(ua, ub) {
		t.Fatalf("after the new object:\na %v\nb %v", ua, ub)
	}
	if c3, _ := b.H.Store.GetLastInteraction(t.Context(), a.Srv.URL, "tm_a"); c3 <= cursor {
		t.Fatalf("cursor did not advance: %v -> %v", cursor, c3)
	}
}

// TestGASPBlogs: blogs' module on both hosts; b holds the funding tree, the
// first batch and the first anchor, and missed the other two batches and
// the second anchor. After one pull ls_log answers every class identically
// on both hosts, so the module indexed what came only by GASP. A host that
// also missed the first anchor (spent on a, so never listed) cannot admit
// the second (blogs: "an anchor token reaches a host that way only if the
// host already holds what it spends"): it fails five rounds, then the
// cursor passes it.
func TestGASPBlogs(t *testing.T) {
	v := readBlogsVectors(t)
	f := testutil.NewFixture(t, 0x62)
	roots := map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()}
	var tip uint32
	for _, h := range v.Headers {
		r, err := chainhash.NewHashFromHex(h.MerkleRoot)
		if err != nil {
			t.Fatal(err)
		}
		roots[h.Height] = *r
		tip = max(tip, h.Height)
	}
	hdr := testutil.NewHeaders(tip+10, roots)
	t.Cleanup(hdr.Close)
	carried := append(append([]string{}, topics...), v.Topic)
	for k, val := range map[string]string{
		"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
		"BLOGS_STREAMS": v.Stream + "=" + v.IdentityKey, "BLOGS_KEEP_DAYS": "", "BLOGS_STATE_DIR": "",
	} {
		t.Setenv(k, val)
	}
	modules := []string{"anytx", "blogs"}
	a := gaspRig(t, hdr, carried, modules, nil)
	b := gaspRig(t, hdr, carried, modules, []string{a.Srv.URL})
	c := gaspRig(t, hdr, carried, modules, []string{a.Srv.URL})
	for _, n := range []string{"funding-tree", "carrier-seq-1", "carrier-seq-2", "carrier-seq-3", "anchor-interval-1", "anchor-interval-2"} {
		mustSubmit(t, a, v.Topic, v.beef(t, n))
	}
	for _, n := range []string{"funding-tree", "carrier-seq-1", "anchor-interval-1"} {
		mustSubmit(t, b, v.Topic, v.beef(t, n))
	}
	mustSubmit(t, c, v.Topic, v.beef(t, "funding-tree"))

	q := func(k string, n int) string {
		return fmt.Sprintf(`{"stream":"%s","producer":"%s","%s":%d}`, v.Stream, v.IdentityKey, k, n)
	}
	questions := []string{q("seq", 1), q("seq", 2), q("seq", 3), q("interval", 1), q("interval", 2),
		`{"stream":"` + v.Stream + `","tree":"` + v.txid("funding-tree") + `"}`}
	if got := answered(t, b, "ls_log", q("seq", 2)); len(got) != 0 {
		t.Fatalf("b answers seq 2 before the pull: %v", got)
	}

	tally := b.H.Syncer.Round(t.Context())
	if tally.Objects["admitted"] != 3 || tally.Results["ok"] != len(topics)+1 {
		t.Fatalf("b's round: %+v", tally)
	}
	if !slices.Equal(utxos(t, a, v.Topic), utxos(t, b, v.Topic)) {
		t.Fatalf("unspent outputs differ:\na %v\nb %v", utxos(t, a, v.Topic), utxos(t, b, v.Topic))
	}
	for _, question := range questions {
		qa, qb := answered(t, a, "ls_log", question), answered(t, b, "ls_log", question)
		if !slices.Equal(qa, qb) || len(qa) != 1 {
			t.Fatalf("ls_log %s:\na %v\nb %v", question, qa, qb)
		}
	}
	if got := answered(t, b, "ls_log", q("seq", 2)); got[0] != v.txid("carrier-seq-2")+".0" {
		t.Fatalf("seq 2 on b, which only GASP brought: %v", got)
	}

	// c lacks the first anchor: the second fails, round after round, and
	// holds the topic's cursor until it is skipped; the batches arrive.
	topicCursor := func() float64 {
		x, _ := c.H.Store.GetLastInteraction(t.Context(), a.Srv.URL, v.Topic)
		return x
	}
	var last catchup.Tally
	for i := 1; i <= 5; i++ {
		last = c.H.Syncer.Round(t.Context())
		if i < 5 && (last.Objects["failed"] != 1 || last.Results["incomplete"] != 1) {
			t.Fatalf("c's round %d: %+v", i, last)
		}
	}
	if last.Objects["skipped"] != 1 {
		t.Fatalf("c's fifth round: %+v", last)
	}
	held := topicCursor()
	if final := c.H.Syncer.Round(t.Context()); final.Missing != 0 || final.Results["ok"] != len(topics)+1 {
		t.Fatalf("after the skip: %+v (cursor %v)", final, held)
	}
	for _, question := range questions[:3] {
		if !slices.Equal(answered(t, a, "ls_log", question), answered(t, c, "ls_log", question)) {
			t.Fatalf("c, batch %s differs", question)
		}
	}
	if got := answered(t, c, "ls_log", q("interval", 2)); len(got) != 0 {
		t.Fatalf("c answers an anchor whose predecessor it never held: %v", got)
	}
}

// fakePeer serves a GASP peer's two routes from fixed answers.
type fakePeer struct {
	list  []*gasp.Output
	nodes map[string]*gasp.Node // by outpoint
	fail  atomic.Int32          // the status the node route answers instead, when set
	*httptest.Server
}

func newFakePeer(t *testing.T) *fakePeer {
	p := &fakePeer{nodes: map[string]*gasp.Node{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /requestSyncResponse", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(&gasp.InitialResponse{UTXOList: p.list})
	})
	mux.HandleFunc("POST /requestForeignGASPNode", func(w http.ResponseWriter, r *http.Request) {
		if code := p.fail.Load(); code != 0 {
			w.WriteHeader(int(code))
			return
		}
		var req gasp.NodeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(400)
			return
		}
		n, ok := p.nodes[(&transaction.Outpoint{Txid: *req.Txid, Index: req.OutputIndex}).String()]
		if !ok {
			w.WriteHeader(400)
			return
		}
		_ = json.NewEncoder(w).Encode(n)
	})
	p.Server = httptest.NewServer(mux)
	t.Cleanup(p.Close)
	return p
}

func (p *fakePeer) serve(graph transaction.Outpoint, op transaction.Outpoint, tx *transaction.Transaction) {
	n := &gasp.Node{GraphID: &graph, RawTx: tx.Bytes(), OutputIndex: op.Index}
	if tx.MerklePath != nil {
		n.Proof = tx.MerklePath.Bytes()
	}
	p.nodes[op.String()] = n
}

// TestGASPRefusesBadNodes: a peer listing an output whose transaction does
// not verify gets it refused (a verdict: the cursor passes it, the host
// holds nothing); a peer answering 5xx for a node gets a retry (no verdict:
// the cursor holds); a node that is not the transaction asked for fails
// and is skipped after five rounds.
func TestGASPRefusesBadNodes(t *testing.T) {
	f := testutil.NewFixture(t, 0x63)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	peer := newFakePeer(t)
	b := gaspRig(t, hdr, topics, []string{"anytx"}, []string{peer.URL})
	cursor := func() float64 {
		x, _ := b.H.Store.GetLastInteraction(t.Context(), peer.URL, "tm_a")
		return x
	}

	bad := f.Spend(t, 0)
	bad.Inputs[0].UnlockingScript = f.Spend(t, 1).Inputs[0].UnlockingScript
	root := transaction.Outpoint{Txid: *bad.TxID(), Index: 0}
	peer.list = []*gasp.Output{{Txid: root.Txid, OutputIndex: 0, Score: 5}}
	peer.serve(root, root, bad)
	peer.serve(root, transaction.Outpoint{Txid: *f.Src.TxID(), Index: 0}, f.Src)

	peer.fail.Store(503)
	if tl := b.H.Syncer.Pull(t.Context(), "tm_a", peer.URL); tl.Objects["retry"] != 1 || tl.Results["incomplete"] != 1 || cursor() != 0 {
		t.Fatalf("a 503 node: %+v, cursor %v", tl, cursor())
	}
	peer.fail.Store(0)
	if tl := b.H.Syncer.Pull(t.Context(), "tm_a", peer.URL); tl.Objects["refused"] != 1 || tl.Results["ok"] != 1 || cursor() != 5 {
		t.Fatalf("an invalid script: %+v, cursor %v", tl, cursor())
	}
	if got := utxos(t, b, "tm_a"); len(got) != 0 {
		t.Fatalf("a refused object is held: %v", got)
	}

	// The peer answers another transaction than the one asked for.
	good := f.Spend(t, 2)
	other := f.Spend(t, 3)
	root2 := transaction.Outpoint{Txid: *good.TxID(), Index: 0}
	peer.list = []*gasp.Output{{Txid: root2.Txid, OutputIndex: 0, Score: 9}}
	peer.serve(root2, root2, other)
	for i := 1; i <= 5; i++ {
		tl := b.H.Syncer.Pull(t.Context(), "tm_a", peer.URL)
		want := "failed"
		if i == 5 {
			want = "skipped"
		}
		if tl.Objects[want] != 1 {
			t.Fatalf("round %d: %+v", i, tl)
		}
	}
	if cursor() != 9 || len(utxos(t, b, "tm_a")) != 0 {
		t.Fatalf("after the skip: cursor %v, held %v", cursor(), utxos(t, b, "tm_a"))
	}
}

// TestGASPRoutes: the peer routes in the TypeScript host's shapes (txid as a
// hex string, graphID as "txid.vout", rawTx as hex), a node request with no
// topic header (the TypeScript client sends none), the refusals (topic not
// carried, a replay-only topic, an output not held), a caller outside the
// allow-list, and the request budget.
func TestGASPRoutes(t *testing.T) {
	f := testutil.NewFixture(t, 0x64)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	chainTopic := "tm_borg_lab_abcdefghij"
	carried := append(append([]string{}, topics...), chainTopic)
	a := gaspRig(t, hdr, carried, []string{"anytx"}, nil)
	tx := f.Spend(t, 0)
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, tx))
	mustSubmit(t, a, chainTopic, testutil.BEEF(t, f.Spend(t, 1)))

	post := func(r *rig, path, topic, body string) (int, string, http.Header) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, r.Srv.URL+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if topic != "" {
			req.Header.Set("X-BSV-Topic", topic)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var b strings.Builder
		_, _ = fmt.Fprint(&b, mustRead(t, resp))
		return resp.StatusCode, b.String(), resp.Header
	}
	code, body, _ := post(a, "/requestSyncResponse", "tm_a", `{"version":1,"since":0,"limit":10000}`)
	var list struct {
		UTXOList []struct {
			Txid        string  `json:"txid"`
			OutputIndex uint32  `json:"outputIndex"`
			Score       float64 `json:"score"`
		} `json:"UTXOList"`
		Since float64 `json:"since"`
	}
	if code != 200 || json.Unmarshal([]byte(body), &list) != nil || len(list.UTXOList) != 2 || list.UTXOList[0].Txid != tx.TxID().String() || list.UTXOList[0].Score <= 0 {
		t.Fatalf("sync response: %d %s", code, body)
	}
	if !strings.Contains(body, `"txid":"`+tx.TxID().String()+`"`) || !strings.Contains(body, `"since":0`) {
		t.Fatalf("sync response shape: %s", body)
	}
	graphID := tx.TxID().String() + ".0"
	code, body, _ = post(a, "/requestForeignGASPNode", "", `{"graphID":"`+graphID+`","txid":"`+tx.TxID().String()+`","outputIndex":0,"metadata":true}`)
	var node struct {
		GraphID     string `json:"graphID"`
		RawTx       string `json:"rawTx"`
		OutputIndex uint32 `json:"outputIndex"`
	}
	if code != 200 || json.Unmarshal([]byte(body), &node) != nil || node.GraphID != graphID || node.RawTx != hex.EncodeToString(tx.Bytes()) {
		t.Fatalf("node without a topic header: %d %s", code, body)
	}
	srcOp := f.Src.TxID().String()
	code, body, _ = post(a, "/requestForeignGASPNode", "tm_a", `{"graphID":"`+graphID+`","txid":"`+srcOp+`","outputIndex":0,"metadata":true}`)
	if code != 200 || !strings.Contains(body, `"proof":"`) {
		t.Fatalf("an ancestor's node carries its proof: %d %s", code, body)
	}
	for _, c := range []struct {
		path, topic, body string
		code              int
		want              string
	}{
		{"/requestSyncResponse", "tm_zz", `{"version":1,"since":0}`, 400, "this host does not carry: tm_zz"},
		{"/requestSyncResponse", chainTopic, `{"version":1,"since":0}`, 400, "caught up by replay, never by GASP (borg spec section 11.6)"},
		{"/requestSyncResponse", "tm_a", `{"since":"yesterday"}`, 400, "a sync request is"},
		{"/requestForeignGASPNode", "", `{"graphID":"` + strings.Repeat("ab", 32) + `.0","txid":"` + strings.Repeat("ab", 32) + `","outputIndex":0}`, 400, "no output"},
		{"/requestForeignGASPNode", "tm_a", `{"txid":"` + tx.TxID().String() + `"}`, 400, "a node request is"},
	} {
		if code, body, _ := post(a, c.path, c.topic, c.body); code != c.code || !strings.Contains(body, c.want) {
			t.Errorf("%s %s %s: %d %s", c.path, c.topic, c.body, code, body)
		}
	}
	if got := metric(t, a, `overlay_go_gasp_served_total{result="replay-only",route="sync"}`); got != "1" {
		t.Fatalf("replay-only refusals: %s", got)
	}

	// A host whose allow-list leaves loopback out refuses this caller; a
	// budget of one request a second answers the third quick one with 429.
	a.Stop()
	a.Cfg.GASPAllow = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
	a.Start()
	if code, body, _ := post(a, "/requestSyncResponse", "tm_a", `{"version":1,"since":0}`); code != 403 || !strings.Contains(body, "configured peers only") {
		t.Fatalf("a caller outside the allow-list: %d %s", code, body)
	}
	a.Stop()
	a.Cfg.GASPAllow, a.Cfg.GASPServePerSec = loopback, 1
	a.Start()
	codes := []int{}
	var retry string
	for range 3 {
		code, _, h := post(a, "/requestSyncResponse", "tm_a", `{"version":1,"since":0}`)
		codes = append(codes, code)
		retry = h.Get("Retry-After")
	}
	if !slices.Equal(codes, []int{200, 200, 429}) || retry == "" {
		t.Fatalf("budget: %v, Retry-After %q", codes, retry)
	}
}

func mustRead(t *testing.T, resp *http.Response) string {
	t.Helper()
	var b strings.Builder
	buf := make([]byte, 32<<10)
	for {
		n, err := resp.Body.Read(buf)
		b.Write(buf[:n])
		if err != nil {
			break
		}
	}
	return b.String()
}

// TestGASPOrder: b missed a chain whose every link a still lists by an
// unspent sibling output (p, c1 spending p.0, c2 spending c1.0), so all
// three are missing in one page. Admitted in the peer's order, each spend
// finds its parent held and removes the spent output, so b ends with a's
// unspent outputs exactly; admitted in another order, a parent admitted
// after its spender would leave the spent output unspent on b.
func TestGASPOrder(t *testing.T) {
	f := testutil.NewFixture(t, 0x65)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	a := gaspRig(t, hdr, topics, []string{"anytx"}, nil)
	b := gaspRig(t, hdr, topics, []string{"anytx"}, []string{a.Srv.URL})
	spend := func(parent *transaction.Transaction) *transaction.Transaction {
		tx := transaction.NewTransaction()
		tx.AddInputFromTx(parent, 0, f.Unlocker())
		for range 2 {
			tx.AddOutput(&transaction.TransactionOutput{Satoshis: parent.Outputs[0].Satoshis/2 - 500, LockingScript: parent.Outputs[0].LockingScript})
		}
		if err := tx.Sign(); err != nil {
			t.Fatal(err)
		}
		return tx
	}
	for round := 0; round < 3; round++ {
		p := f.Spend(t, uint32(round))
		c1 := spend(p)
		c2 := spend(c1)
		for _, tx := range []*transaction.Transaction{p, c1, c2} {
			mustSubmit(t, a, "tm_a", testutil.BEEF(t, tx))
		}
		tally := b.H.Syncer.Pull(t.Context(), "tm_a", a.Srv.URL)
		if tally.Objects["admitted"] != 3 || tally.Results["ok"] != 1 {
			t.Fatalf("chain %d: %+v", round, tally)
		}
		if ua, ub := utxos(t, a, "tm_a"), utxos(t, b, "tm_a"); !slices.Equal(ua, ub) {
			t.Fatalf("chain %d:\na %v\nb %v", round, ua, ub)
		}
	}
}
