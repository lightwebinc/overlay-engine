package integration

import (
	"crypto/sha256"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/borg/borgrec"
	"github.com/lightwebinc/borg/borgtest"
	"github.com/lightwebinc/borg/hostclient"
	"github.com/lightwebinc/borg/index"
	borgmod "github.com/lightwebinc/borg/module"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/borg"
)

// borgChain is one borg version 2 organization built with borg's test kit
// (borgtest): its genesis and steps mined one to a block, each block's
// Merkle root the token's txid.
type borgChain struct {
	org    *borgtest.Org
	tokens []*transaction.Transaction // mined, in chain order
	tree   *transaction.Transaction   // the chain tree the genesis spends
	roots  map[uint32]chainhash.Hash
	tip    uint32
}

func newBorgChain(t *testing.T, steps int) *borgChain {
	t.Helper()
	w := borgtest.NewWorld()
	dev := borgtest.Devices[0]
	o := borgtest.NewOrg(w, borgtest.Hall, borgtest.Root, "engine")
	o.Mint(borgtest.Signers(borgtest.AllPerms, dev))
	for range steps {
		o.Step(dev, nil, nil)
	}
	c := &borgChain{org: o, roots: map[uint32]chainhash.Hash{}}
	// Each block holds a filler coinbase and the one transaction: its
	// minimal path is both leaves.
	prove := func(tx *transaction.Transaction, h uint32) {
		txid, yes := chainhash.Hash(borgrec.Txid(tx)), true
		cb := chainhash.Hash(sha256.Sum256([]byte("coinbase/" + strconv.Itoa(int(h)))))
		tx.MerklePath = transaction.NewMerklePath(h, [][]*transaction.PathElement{{{Offset: 0, Hash: &cb}, {Offset: 1, Hash: &txid, Txid: &yes}}})
		c.roots[h] = *transaction.MerkleTreeParent(&cb, &txid)
	}
	// The chain tree, mined the block before the genesis.
	c.tree = chainTree(t, "engine")
	if *c.tree.TxID() != *o.Tx[0].Inputs[0].SourceTXID {
		t.Fatal("the chain tree is not the genesis's parent")
	}
	prove(c.tree, w.Height(borgrec.Txid(o.Tx[0]))-1)
	for _, tx := range o.Tx {
		// The kit mines a copy; carry its proof on the token itself, so the
		// next token's BEEF holds its parent with the proof.
		h := w.Height(borgrec.Txid(tx))
		prove(tx, h)
		c.tokens = append(c.tokens, tx)
		c.tip = max(c.tip, h)
	}
	return c
}

// chainTree is the chain tree borgtest.NewOrg roots an organization of
// borgtest.Root in for salt (borg's vectors2.ChainTree, which the kit does
// not export): the genesis's parent, which a submission carries.
func chainTree(t *testing.T, salt string) *transaction.Transaction {
	t.Helper()
	tx := transaction.NewTransaction()
	l := sha256.Sum256([]byte("borg/vector2/chain-tree/" + salt))
	id := chainhash.Hash(l)
	u := script.Script{script.Op0}
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &id, SequenceNumber: 0xffffffff, UnlockingScript: &u})
	lock, err := borgrec.ChainFundingScript(borgtest.Root.Pub())
	if err != nil {
		t.Fatal(err)
	}
	ls := script.Script(lock)
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1000, LockingScript: &ls})
	return tx
}

func (c *borgChain) headers(t *testing.T) *testutil.Headers {
	t.Helper()
	hdr := testutil.NewHeaders(c.tip+10, c.roots)
	t.Cleanup(hdr.Close)
	return hdr
}

func (c *borgChain) beef(t *testing.T, i int) []byte {
	t.Helper()
	parent := c.tree
	if i > 0 {
		parent = c.tokens[i-1]
	}
	b, err := index.SubmissionBEEF(parent, c.tokens[i])
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (c *borgChain) want(n int) string {
	var s []string
	for _, tx := range c.tokens[:n] {
		s = append(s, tx.TxID().String())
	}
	return strings.Join(s, ",")
}

// path is the organization's canonical path as base answers it over
// ls_borg, through borg's own host client.
func (c *borgChain) path(t *testing.T, base string) string {
	t.Helper()
	txs, err := (&hostclient.Client{Base: base}).Chain(t.Context(), c.org.Hall, c.org.Origin)
	if err != nil {
		t.Fatalf("chain from %s: %v", base, err)
	}
	var s []string
	for _, tx := range txs {
		s = append(s, tx.TxID().String())
	}
	return strings.Join(s, ",")
}

// TestBorgMounts mounts borg's version 2 module beside anytx from the
// environment and runs an organization's tokens through the engine's whole
// path (SPV, tm_borg, the store, ls_borg): each token admitted, the path
// answered through borg's host client, the same answer after a restart
// (the index rebuilt from the store and the journal under
// BORG_STATE_DIR), a duplicate answered empty, an unknown query refused,
// and a tm_borg_ topic left to anytx, or carried and not configured,
// refused at mount.
func TestBorgMounts(t *testing.T) {
	c := newBorgChain(t, 3)
	hdr := c.headers(t)
	topic := borgrec.Topic(c.org.Hall)
	dir := t.TempDir()
	carried := append(append([]string{}, topics...), topic)
	t.Setenv("OVERLAY_TOPICS", strings.Join(carried, ","))
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("BORG_HALLS", c.org.Hall)
	t.Setenv("BORG_STATE_DIR", filepath.Join(dir, "borg-state"))
	t.Setenv("BORG_HEADERS_URL", hdr.URL)
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: carried, Modules: []string{"anytx", "borg"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}}
	r.Start()
	t.Cleanup(r.Stop)

	for i := range c.tokens {
		mustSubmit(t, r, topic, c.beef(t, i))
	}
	want := c.want(len(c.tokens))
	if got := c.path(t, r.Srv.URL); got != want {
		t.Fatalf("live path %s, want %s", got, want)
	}
	r.Restart()
	if got := c.path(t, r.Srv.URL); got != want {
		t.Fatalf("restarted path %s, want %s", got, want)
	}
	if code, body := r.Submit(topic, c.beef(t, 1)); code != 200 || !strings.Contains(body, `"outputsToAdmit":[]`) {
		t.Fatalf("duplicate: %d %s", code, body)
	}
	if lines, err := os.ReadFile(filepath.Join(dir, "borg-state", borgmod.JournalFile)); err != nil || len(lines) == 0 {
		t.Fatalf("the rows journal: %v", err)
	}
	if code, _ := r.Post("/lookup", "", []byte(`{"service":"ls_borg","query":{"class":"path","hall":"`+c.org.Hall+`","fast":"x"}}`)); code == 200 {
		t.Fatal("an unknown query member answered")
	}
	r.Stop()
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(r.Cfg.Topics, ","))
	if _, err := host.New(t.Context(), r.Cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "claimed by both") {
		t.Fatalf("two managers on one topic: %v", err)
	}
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	extra := "tm_borg_third_mkvbqzxtrw"
	t.Setenv("OVERLAY_TOPICS", strings.Join(append(append([]string{}, carried...), extra), ","))
	r.Cfg.Topics = append(append([]string{}, carried...), extra)
	if _, err := host.New(t.Context(), r.Cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), extra) {
		t.Fatalf("a carried hall borg does not configure: %v", err)
	}
}

// TestReplayBorg: host b holds the organization's genesis and missed its
// steps. One replay round from host a, over a's ls_borg and the pipeline,
// leaves both answering the same path; a second round replays nothing, and
// GASP neither pulled nor served the topic.
func TestReplayBorg(t *testing.T) {
	c := newBorgChain(t, 3)
	hdr := c.headers(t)
	topic := borgrec.Topic(c.org.Hall)
	carried := append(append([]string{}, topics...), topic)
	env := func(dir string) map[string]string {
		return map[string]string{"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
			"BORG_HALLS": c.org.Hall, "BORG_STATE_DIR": dir, "BORG_HEADERS_URL": hdr.URL, "BORG_LISTEN": "", "BORG_PRICES": ""}
	}
	a := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "borg"}, nil)
	for i := range c.tokens {
		mustSubmit(t, a, topic, c.beef(t, i))
	}
	b := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "borg"}, []string{a.Srv.URL})
	mustSubmit(t, b, topic, c.beef(t, 0))
	want := c.path(t, a.Srv.URL)
	if want != c.want(len(c.tokens)) {
		t.Fatalf("host a path %s", want)
	}
	if c.path(t, b.Srv.URL) == want {
		t.Fatal("host b is level before the round")
	}
	tally := b.H.Syncer.ReplayRound(t.Context())
	if got := c.path(t, b.Srv.URL); got != want {
		t.Fatalf("after one round (%+v): %s, want %s", tally, got, want)
	}
	if tally.Results["ok"] != 1 || tally.Objects["admitted"] != len(c.tokens)-1 {
		t.Fatalf("round: %+v", tally)
	}
	if got := metricValue(t, b, `overlay_go_gasp_objects_total{result="admitted",topic="`+topic+`"}`); got != "0" {
		t.Errorf("GASP admitted %s", got)
	}
	if got := metricValue(t, a, `overlay_go_gasp_served_total{result="replay-only",route="sync"}`); got != "0" {
		t.Errorf("GASP was asked for the topic %s times", got)
	}
	again := b.H.Syncer.ReplayRound(t.Context())
	if len(again.Objects) != 0 || again.Results["ok"] != 1 {
		t.Fatalf("a second round: %+v", again)
	}
}

func sorted(a ...string) []string {
	out := append([]string(nil), a...)
	slices.Sort(out)
	return out
}
