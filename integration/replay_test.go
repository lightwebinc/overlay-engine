package integration

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bstorerec "github.com/lightwebinc/bstore/storerec"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// replayRig is a host carrying topics under modules, replaying from peers,
// its modules configured from env (they read the environment when the host
// mounts them).
func replayRig(t *testing.T, hdr *testutil.Headers, env map[string]string, carried, modules, peers []string) *rig {
	t.Helper()
	for k, v := range env {
		t.Setenv(k, v)
	}
	dir := t.TempDir()
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: carried, Modules: modules,
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
		GASPPeers: peers, GASPInterval: time.Minute, GASPConcurrency: 4, GASPAllow: loopback, GASPServePerSec: 2000,
		Replay: true, ReplayQuestions: 64, ReplayObjects: 64, ReplayRoundQuestions: 4096,
	}}}
	r.Start()
	t.Cleanup(r.Stop)
	return r
}

// bsecretVectors are bsecret's transaction vectors, from the module this
// binary builds.
type bsecretVectors struct {
	Crypt   string `json:"crypt"`
	Topic   string `json:"topic"`
	Vault   string `json:"vault"`
	Headers []struct {
		Height     uint32 `json:"height"`
		MerkleRoot string `json:"merkleRoot"`
	} `json:"headers"`
	Cases []struct {
		Name    string `json:"name"`
		Txid    string `json:"txid"`
		BEEF    string `json:"beef"`
		Verdict string `json:"verdict"`
		Admits  *struct {
			Kind  string   `json:"kind"`
			Spent []string `json:"spent"`
		} `json:"admits"`
	} `json:"cases"`
}

func moduleDir(t *testing.T, path string) string {
	t.Helper()
	out, err := exec.Command("go", "list", "-m", "-f", "{{if .Replace}}{{.Replace.Dir}}{{else}}{{.Dir}}{{end}}", path).Output()
	if err != nil {
		t.Fatalf("locating %s: %v", path, err)
	}
	return strings.TrimSpace(string(out))
}

func (v *bsecretVectors) beef(t *testing.T, name string) []byte {
	t.Helper()
	for _, c := range v.Cases {
		if c.Name == name {
			b, err := hex.DecodeString(c.BEEF)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
	}
	t.Fatalf("no case %s", name)
	return nil
}

func (v *bsecretVectors) txid(name string) string {
	for _, c := range v.Cases {
		if c.Name == name {
			return c.Txid
		}
	}
	return ""
}

// metricValue is one series' value, 0 when absent.
func metricValue(t *testing.T, r *rig, series string) string {
	t.Helper()
	_, m := r.Get("/metrics")
	for _, l := range strings.Split(m, "\n") {
		if strings.HasPrefix(l, series+" ") {
			return strings.TrimPrefix(l, series+" ")
		}
	}
	return "0"
}

// TestReplayBsecret: host b holds a vault's first token, a second vault and
// the first versions of two secrets; it missed the rest of the chain (two
// tokens at one seq, one mined in its parent's block), every later version
// and the sweep that retracts one it holds. One replay round from host a,
// over a's ls_bsecret and the pipeline, leaves both answering every class
// alike with the same unspent outputs (but for what no free class leads to:
// a token never rooted, a funding tree published alone, a secret no token
// lists and a carrier that lost its outpoint); a second round replays
// nothing, and GASP neither pulled nor served the topic.
func TestReplayBsecret(t *testing.T) {
	var v bsecretVectors
	raw, err := os.ReadFile(filepath.Join(moduleDir(t, "github.com/lightwebinc/bsecret"), "testdata", "vectors", "transaction-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	roots := map[uint32]chainhash.Hash{}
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
	env := func(dir string) map[string]string {
		return map[string]string{"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
			"BSECRET_CRYPTS": v.Crypt, "BSECRET_STATE_DIR": dir, "BSECRET_HEADERS_URL": hdr.URL, "BSECRET_LISTEN": "", "BSECRET_PRICES": ""}
	}
	a := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "bsecret"}, nil)
	for _, c := range v.Cases {
		if c.Verdict == "admit" {
			if code, body := a.Submit(v.Topic, v.beef(t, c.Name)); code != 200 {
				t.Fatalf("host a, %s: %d %s", c.Name, code, body)
			}
		}
	}
	b := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "bsecret"}, []string{a.Srv.URL})
	for _, n := range []string{"vault-token-create", "vault-token-second-vault", "secret-carrier-api-token-v1", "secret-carrier-db-password-v1"} {
		mustSubmit(t, b, v.Topic, v.beef(t, n))
	}
	org := carrierOrg(t, v.beef(t, "secret-carrier-api-token-v1"))
	var spent []string
	for _, c := range v.Cases {
		if c.Name == "sweep" {
			spent = c.Admits.Spent
		}
	}
	second := vaultOf(t, a, v.Crypt, org, v.txid("vault-token-second-vault"))
	qs := []string{`{"crypt":"` + v.Crypt + `","vaultsOf":"` + org + `"}`}
	for _, vault := range []string{v.Vault, second} {
		base := `"crypt":"` + v.Crypt + `","org":"` + org + `","vault":"` + vault + `"`
		qs = append(qs, `{`+base+`}`, `{"crypt":"`+v.Crypt+`","org":"`+org+`","secretsOf":"`+vault+`"}`, `{"crypt":"`+v.Crypt+`","audit":"`+org+`","vault":"`+vault+`"}`)
		for seq := range 4 {
			qs = append(qs, fmt.Sprintf(`{%s,"seq":"%d"}`, base, seq))
		}
	}
	for _, sp := range spent {
		qs = append(qs, `{"crypt":"`+v.Crypt+`","spent":"`+sp+`"}`)
	}
	snap := func(r *rig) string {
		var out []string
		for _, q := range qs {
			out = append(out, strings.Join(answered(t, r, "ls_bsecret", q), ","))
		}
		return strings.Join(out, "\n")
	}
	want := snap(a)
	if snap(b) == want {
		t.Fatal("host b is level before the round")
	}
	tally := b.H.Syncer.ReplayRound(t.Context())
	if got := snap(b); got != want {
		t.Fatalf("after one round (%+v):\n%s\nwant\n%s", tally, got, want)
	}
	pair := []string{v.txid("secret-carrier-api-token-v1"), v.txid("carrier-locktime-max")}
	slices.Sort(pair)
	unreachable := map[string]bool{v.txid("vault-token-on-unadmitted-parent"): true, v.txid("funding-tree-alone"): true,
		v.txid("secret-carrier-ssh-key-v1"): true, pair[1]: true}
	reach := func(r *rig) []string {
		var out []string
		for _, o := range utxos(t, r, v.Topic) {
			if !unreachable[strings.SplitN(o, ".", 2)[0]] {
				out = append(out, o)
			}
		}
		return out
	}
	if fmt.Sprint(reach(b)) != fmt.Sprint(reach(a)) {
		t.Fatalf("unspent outputs:\n%v\nwant\n%v", reach(b), reach(a))
	}
	if tally.Results["ok"] != 1 || tally.Objects["admitted"] != 9 {
		t.Fatalf("round: %+v", tally)
	}
	peer := a.Srv.URL
	for series, want := range map[string]string{
		`overlay_go_replay_rounds_total{peer="` + peer + `",result="ok"}`:                           "1",
		`overlay_go_replay_objects_total{kind="token",result="admitted",topic="` + v.Topic + `"}`:   "4",
		`overlay_go_replay_objects_total{kind="carrier",result="admitted",topic="` + v.Topic + `"}`: "4",
		`overlay_go_replay_objects_total{kind="sweep",result="admitted",topic="` + v.Topic + `"}`:   "1",
		`overlay_go_replay_objects_total{kind="token",result="waiting",topic="` + v.Topic + `"}`:    "0",
		`overlay_go_replay_gaps{peer="` + peer + `",topic="` + v.Topic + `"}`:                       "0",
		`overlay_go_replay_topics`:                                                 "1",
		`overlay_go_replay_round_seconds_count`:                                    "1",
		`overlay_go_gasp_objects_total{result="admitted",topic="` + v.Topic + `"}`: "0",
	} {
		if got := metricValue(t, b, series); got != want {
			t.Errorf("%s = %s, want %s", series, got, want)
		}
	}
	// GASP never served the topic: host a refused no replay-only request,
	// because none was made.
	if got := metricValue(t, a, `overlay_go_gasp_served_total{result="replay-only",route="sync"}`); got != "0" {
		t.Errorf("GASP was asked for the topic %s times", got)
	}
	if q := metricValue(t, b, `overlay_go_replay_questions_total{peer="`+peer+`",result="ok"}`); q == "0" {
		t.Error("no question was asked")
	}
	again := b.H.Syncer.ReplayRound(t.Context())
	if len(again.Objects) != 0 || again.Results["ok"] != 1 {
		t.Fatalf("a second round: %+v", again)
	}
}

// carrierOrg reads a bsecret carrier's organization from its record: key 2
// of the CBOR map its output's first push carries.
func carrierOrg(t *testing.T, beef []byte) string {
	t.Helper()
	_, tx, _, err := transaction.ParseBeef(beef)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := tx.Outputs[0].LockingScript.Chunks()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range chunks {
		// The record is the push that holds the 33-byte org after its key
		// (0x02) and a 33-byte byte string head (0x58 0x21).
		if i := bytes.Index(c.Data, []byte{0x02, 0x58, 0x21}); len(c.Data) > 64 && i >= 0 && i+3+33 <= len(c.Data) {
			return hex.EncodeToString(c.Data[i+3 : i+3+33])
		}
	}
	t.Fatal("no organization in the carrier's record")
	return ""
}

// vaultOf reads the vault identifier a token's record names, from host r's
// answer to vaults: key 3 of its record, a 32-byte string after 0x03 0x58
// 0x20.
func vaultOf(t *testing.T, r *rig, crypt, org, txid string) string {
	t.Helper()
	_, body := r.Post("/lookup", "", []byte(`{"service":"ls_bsecret","query":{"crypt":"`+crypt+`","vaultsOf":"`+org+`"}}`))
	var ans answer
	if err := json.Unmarshal([]byte(body), &ans); err != nil {
		t.Fatal(err)
	}
	for _, o := range ans.Outputs {
		b := make([]byte, len(o.Beef))
		for i, x := range o.Beef {
			b[i] = byte(x)
		}
		_, tx, _, err := transaction.ParseBeef(b)
		if err != nil || tx.TxID().String() != txid {
			continue
		}
		chunks, _ := tx.Outputs[o.OutputIndex].LockingScript.Chunks()
		for _, c := range chunks {
			if i := bytes.Index(c.Data, []byte{0x03, 0x58, 0x20}); len(c.Data) > 64 && i >= 0 && i+3+32 <= len(c.Data) {
				return hex.EncodeToString(c.Data[i+3 : i+3+32])
			}
		}
	}
	t.Fatalf("no vault for token %s", txid)
	return ""
}

// bstoreChain is one bucket chain's owner over the test's headers: its key,
// its chain tree, its tokens with their parents, and entry carriers it
// writes on a funding tree of its own.
type bstoreChain struct {
	t      *testing.T
	hdr    *testutil.Headers
	bucket string
	priv   *ec.PrivateKey
	w      wallet.Interface
	id     [32]byte
	tree   *transaction.Transaction
	funds  *transaction.Transaction
	height uint32
	tokens []*transaction.Transaction
	parent map[string]*transaction.Transaction
	next   uint32
}

func (c *bstoreChain) mine(tx *transaction.Transaction) {
	c.height++
	mineAlone(tx, c.height)
	c.hdr.Set(c.height, rootOf(c.t, tx), c.height+5)
}

func newBstoreChain(t *testing.T, hdr *testutil.Headers, bucket string, height uint32) *bstoreChain {
	t.Helper()
	priv, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{0x43}, 32))
	w, err := wallet.NewCompletedProtoWallet(priv)
	if err != nil {
		t.Fatal(err)
	}
	c := &bstoreChain{t: t, hdr: hdr, bucket: bucket, priv: priv, w: w, height: height, parent: map[string]*transaction.Transaction{}}
	tree := func(key *ec.PublicKey, sats uint64, n int) *transaction.Transaction {
		tx := transaction.NewTransaction()
		tx.AddInput(&transaction.TransactionInput{SourceTXID: &chainhash.Hash{7, 7, byte(n)}, UnlockingScript: &script.Script{}, SequenceNumber: transaction.DefaultSequenceNumber})
		lock := script.Script(bstorerec.FundingScript(key))
		for range n {
			tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: &lock})
		}
		c.mine(tx)
		return tx
	}
	chainKey, err := bstorerec.LockingKey(bstorerec.ChainDerivation, priv.PubKey().Compressed())
	if err != nil {
		t.Fatal(err)
	}
	entryKey, err := bstorerec.LockingKey(bstorerec.EntryDerivation, priv.PubKey().Compressed())
	if err != nil {
		t.Fatal(err)
	}
	c.tree = tree(chainKey, 1, 2)
	c.funds = tree(entryKey, 1000, 4)
	c.id = bstorerec.BucketID([32]byte(*c.tree.TxID()), 0)
	return c
}

func (c *bstoreChain) owner() string { return hex.EncodeToString(c.priv.PubKey().Compressed()) }
func (c *bstoreChain) idHex() string { return hex.EncodeToString(c.id[:]) }

// token is the chain's next token, its map empty, mined; it returns the
// BEEF it is published in.
func (c *bstoreChain) token() []byte {
	c.t.Helper()
	ctx := context.Background()
	seq := uint64(len(c.tokens))
	rec := &bstorerec.Bucket{Bucket: c.bucket, Owner: c.priv.PubKey().Compressed(), ID: c.id, Seq: seq, Writers: [][]byte{}, Changes: []bstorerec.Change{},
		MapRoot: bstorerec.Map{}.Root(), Created: uint64(time.Now().Unix()), Consumed: [][32]byte{}}
	src, d := c.tree, bstorerec.ChainDerivation
	if seq > 0 {
		src, d = c.tokens[seq-1], bstorerec.BucketDerivation
		rec.Prev = [32]byte(*src.TxID())
	}
	raw, err := rec.Encode()
	if err != nil {
		c.t.Fatal(err)
	}
	lock, err := bstorerec.BucketDerivation.Lock(ctx, c.w, "", [][]byte{bstorerec.TagToken, raw}, true)
	if err != nil {
		c.t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(src, 0, d.Unlocker(ctx, c.w, ""))
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	if err := tx.Sign(); err != nil {
		c.t.Fatal(err)
	}
	c.mine(tx)
	c.tokens = append(c.tokens, tx)
	beef, err := bstorerec.TokenBEEF(tx, src)
	if err != nil {
		c.t.Fatal(err)
	}
	return beef
}

// entry is a put of key by the owner, dated now, on the next output of its
// funding tree.
func (c *bstoreChain) entry(key string) *transaction.Transaction {
	c.t.Helper()
	ctx := context.Background()
	e := &bstorerec.Entry{Bucket: c.bucket, ID: c.id, Writer: c.priv.PubKey().Compressed(), Key: key, Kind: bstorerec.KindPut,
		Created: uint64(time.Now().Add(-time.Minute).UnixMilli()), Size: 1000, Root: [32]byte{2, byte(c.next)}, ContentHash: [32]byte{3},
		ProofRoot: [32]byte{4}, ProofProfile: 1, ContentType: "application/octet-stream"}
	rec, err := e.Encode()
	if err != nil {
		c.t.Fatal(err)
	}
	lock, err := bstorerec.EntryDerivation.Lock(ctx, c.w, "", [][]byte{rec}, true)
	if err != nil {
		c.t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	tx.LockTime = testutil.CarrierLockTime
	tx.AddInputFromTx(c.funds, c.next, bstorerec.EntryDerivation.Unlocker(ctx, c.w, ""))
	tx.Inputs[0].SequenceNumber = 0
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1000, LockingScript: lock})
	if err := tx.Sign(); err != nil {
		c.t.Fatal(err)
	}
	c.next++
	return tx
}

// TestReplayBstore: host b holds the first of three bucket tokens and none
// of the owner's two unanchored entries. One replay round from host a
// brings the two tokens, each in the BEEF of the token and its parent and
// in order, and the entries; both hosts then hold the same unspent outputs
// and answer every class alike. The blob topic replays nothing.
func TestReplayBstore(t *testing.T) {
	f := testutil.NewFixture(t, 11)
	hdr := testutil.NewHeaders(300, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	bucket := "photos_qzvmkwerty"
	records, blobs := "tm_bstore_"+bucket, "tm_bstoreblob_"+bucket
	c := newBstoreChain(t, hdr, bucket, 200)
	var tokenBEEF [][]byte
	for range 3 {
		tokenBEEF = append(tokenBEEF, c.token())
	}
	e1, e2 := c.entry("a.txt"), c.entry("b.txt")
	carried := append(append([]string{}, topics...), records, blobs)
	env := func(dir string) map[string]string {
		return map[string]string{"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
			"BSTORE_BUCKETS": bucket, "BSTORE_STATE_DIR": dir, "BSTORE_HEADERS_URL": hdr.URL, "BSTORE_LISTEN": "", "BSTORE_PRICES": "",
			"BSTORE_SERVED": bucket + ":" + c.owner() + ":" + c.idHex()}
	}
	a := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "bstore"}, nil)
	for _, beef := range tokenBEEF {
		mustSubmit(t, a, records, beef)
	}
	for _, e := range []*transaction.Transaction{e1, e2} {
		mustSubmit(t, a, records, testutil.BEEF(t, e))
	}
	b := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "bstore"}, []string{a.Srv.URL})
	mustSubmit(t, b, records, tokenBEEF[0])
	chain := `"bucket":"` + bucket + `","owner":"` + c.owner() + `","id":"` + c.idHex() + `"`
	qs := []string{`{` + chain + `}`, `{` + chain + `,"seq":"0"}`, `{` + chain + `,"seq":"1"}`, `{` + chain + `,"seq":"2"}`,
		`{` + chain + `,"writer":"` + c.owner() + `","after":""}`, `{` + chain + `,"pending":"a.txt"}`, `{` + chain + `,"pending":"b.txt"}`,
		`{` + chain + `,"key":"a.txt"}`, `{` + chain + `,"prefix":"","after":""}`,
		`{"bucket":"` + bucket + `","entry":"` + e1.TxID().String() + `"}`, `{"bucket":"` + bucket + `","entry":"` + e2.TxID().String() + `"}`}
	snap := func(r *rig) string {
		var out []string
		for _, q := range qs {
			out = append(out, strings.Join(answered(t, r, "ls_bstore", q), ","))
		}
		return strings.Join(out, "\n")
	}
	want := snap(a)
	if snap(b) == want {
		t.Fatal("host b is level before the round")
	}
	tally := b.H.Syncer.ReplayRound(t.Context())
	if got := snap(b); got != want {
		t.Fatalf("after one round (%+v):\n%s\nwant\n%s", tally, got, want)
	}
	if fmt.Sprint(utxos(t, b, records)) != fmt.Sprint(utxos(t, a, records)) {
		t.Fatalf("unspent outputs:\n%v\nwant\n%v", utxos(t, b, records), utxos(t, a, records))
	}
	if tally.Pulls != 2 || tally.Results["ok"] != 2 || tally.Objects["admitted"] != 4 {
		t.Fatalf("round: %+v", tally)
	}
	peer := a.Srv.URL
	for series, want := range map[string]string{
		`overlay_go_replay_objects_total{kind="token",result="admitted",topic="` + records + `"}`: "2",
		`overlay_go_replay_objects_total{kind="entry",result="admitted",topic="` + records + `"}`: "2",
		`overlay_go_replay_rounds_total{peer="` + peer + `",result="ok"}`:                         "2",
		`overlay_go_replay_topics`: "2",
	} {
		if got := metricValue(t, b, series); got != want {
			t.Errorf("%s = %s, want %s", series, got, want)
		}
	}
	again := b.H.Syncer.ReplayRound(t.Context())
	if len(again.Objects) != 0 || again.Results["ok"] != 2 {
		t.Fatalf("a second round: %+v", again)
	}
}
