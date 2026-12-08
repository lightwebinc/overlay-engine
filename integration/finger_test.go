package integration

import (
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/finger"
)

// fingerGolden is bfinger's golden (testdata/golden/finger-v1.json in the
// bfinger module this binary builds): a funding tree with its proof, a
// create and an update (carrier and token each), and the sweep of the tree.
type fingerGolden struct {
	IdentityKeyHex string `json:"identityKeyHex"`
	FundingTxHex   string `json:"fundingTxHex"`
	FundingBumpHex string `json:"fundingBumpHex"`
	FundingRootHex string `json:"fundingRootHex"`
	FundingHeight  uint32 `json:"fundingHeight"`
	Carrier1TxHex  string `json:"carrier1TxHex"`
	Token1TxHex    string `json:"token1TxHex"`
	Carrier2TxHex  string `json:"carrier2TxHex"`
	Token2TxHex    string `json:"token2TxHex"`
	SweepTxHex     string `json:"sweepTxHex"`
}

// fingerTxs is the golden parsed, each transaction's parents wired, so
// that each one's BEEF carries its ancestry back to the proven tree.
type fingerTxs struct {
	g                                               fingerGolden
	funding, carrier1, token1, carrier2, token2, sw *transaction.Transaction
}

func readFingerGolden(t *testing.T) *fingerTxs {
	t.Helper()
	out, err := exec.Command("go", "list", "-m", "-f", "{{if .Replace}}{{.Replace.Dir}}{{else}}{{.Dir}}{{end}}", "github.com/lightwebinc/bfinger").Output()
	if err != nil {
		t.Fatalf("locating the bfinger module: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(out)), "testdata", "golden", "finger-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var x fingerTxs
	if err := json.Unmarshal(raw, &x.g); err != nil {
		t.Fatal(err)
	}
	tx := func(h string) *transaction.Transaction {
		t.Helper()
		v, err := transaction.NewTransactionFromHex(h)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	x.funding, x.carrier1, x.token1 = tx(x.g.FundingTxHex), tx(x.g.Carrier1TxHex), tx(x.g.Token1TxHex)
	x.carrier2, x.token2, x.sw = tx(x.g.Carrier2TxHex), tx(x.g.Token2TxHex), tx(x.g.SweepTxHex)
	mp, err := transaction.NewMerklePathFromHex(x.g.FundingBumpHex)
	if err != nil {
		t.Fatal(err)
	}
	x.funding.MerklePath = mp
	wire := func(child, parent *transaction.Transaction) {
		for _, in := range child.Inputs {
			if in.SourceTXID.IsEqual(parent.TxID()) {
				in.SourceTransaction = parent
			}
		}
	}
	for _, c := range []*transaction.Transaction{x.carrier1, x.carrier2, x.token1, x.token2, x.sw} {
		wire(c, x.funding)
	}
	wire(x.token2, x.token1)
	return &x
}

func beefOf(t *testing.T, tx *transaction.Transaction) []byte {
	t.Helper()
	b, err := tx.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestFingerMounts mounts bfinger's module beside anytx from the
// environment, with anytx on the other topics, and runs the golden through
// the engine's ordinary path: the funding tree, the create, the update,
// each carrier joined to its token by ls_finger; the same answer after a
// restart (the index rebuilt from the store); the sweep killing the
// identity, which stays killed across a restart; tm_finger left to anytx
// refused at mount, and a host that does not carry tm_finger refused too.
func TestFingerMounts(t *testing.T) {
	x := readFingerGolden(t)
	root, err := chainhash.NewHashFromHex(x.g.FundingRootHex)
	if err != nil {
		t.Fatal(err)
	}
	hdr := testutil.NewHeaders(x.g.FundingHeight+10, map[uint32]chainhash.Hash{x.g.FundingHeight: *root})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	carried := append(append([]string{}, topics...), "tm_finger")
	t.Setenv("OVERLAY_TOPICS", strings.Join(carried, ","))
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: carried, Modules: []string{"anytx", "finger"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}}
	r.Start()
	t.Cleanup(r.Stop)
	submit := func(name string, tx *transaction.Transaction, want string) {
		t.Helper()
		code, body := r.Submit("tm_finger", beefOf(t, tx))
		if code != 200 || !strings.Contains(body, `"outputsToAdmit":`+want) {
			t.Fatalf("%s: %d %s", name, code, body)
		}
	}
	ask := func(query string) []string {
		t.Helper()
		code, body := r.Post("/lookup", "", []byte(`{"service":"ls_finger","query":`+query+`}`))
		var a answer
		if code != 200 || json.Unmarshal([]byte(body), &a) != nil || a.Type != "output-list" {
			t.Fatalf("ls_finger %s: %d %s", query, code, body)
		}
		out := []string{}
		for _, o := range a.Outputs {
			b := make([]byte, len(o.Beef))
			for i, v := range o.Beef {
				b[i] = byte(v)
			}
			_, tx, _, err := transaction.ParseBeef(b)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, tx.TxID().String())
		}
		return out
	}
	id := `{"identityKey":"` + x.g.IdentityKeyHex + `"}`
	submit("funding tree", x.funding, "[0,1,2,3]")
	submit("token1", x.token1, "[0,1]")
	submit("carrier1", x.carrier1, "[0]")
	if got := ask(id); len(got) != 2 || got[0] != x.token1.TxID().String() || got[1] != x.carrier1.TxID().String() {
		t.Fatalf("create: %v", got)
	}
	submit("token2", x.token2, "[0,1]")
	submit("carrier2", x.carrier2, "[0]")
	want := []string{x.token2.TxID().String(), x.carrier2.TxID().String(), x.carrier1.TxID().String()}
	check := func(when string) {
		t.Helper()
		if got := ask(id); strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("%s: %v", when, got)
		}
		carrier := `{"identityKey":"` + x.g.IdentityKeyHex + `","carrier":"` + x.carrier1.TxID().String() + `"}`
		if got := ask(carrier); len(got) != 1 || got[0] != x.carrier1.TxID().String() {
			t.Fatalf("%s: carrier class: %v", when, got)
		}
	}
	check("live")
	r.Restart()
	check("restarted")
	// A duplicate answers empty.
	submit("carrier2 again", x.carrier2, "[]")
	// The sweep spends funding outputs 0, 1 and 3: the identity is killed.
	submit("sweep", x.sw, "[0]")
	if got := ask(id); len(got) != 0 {
		t.Fatalf("a killed identity is answered: %v", got)
	}
	r.Restart()
	if got := ask(id); len(got) != 0 {
		t.Fatalf("a killed identity is answered after a restart: %v", got)
	}
	if code, _ := r.Post("/lookup", "", []byte(`{"service":"ls_finger","query":{"identityKey":"`+x.g.IdentityKeyHex+`","fast":true}}`)); code == 200 {
		t.Fatal("an unknown query member answered")
	}
	// tm_finger left to anytx is refused at mount, and so is a host that
	// does not carry it.
	r.Stop()
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(r.Cfg.Topics, ","))
	if _, err := host.New(t.Context(), r.Cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "claimed by both") {
		t.Fatalf("two managers on one topic: %v", err)
	}
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("OVERLAY_TOPICS", strings.Join(topics, ","))
	r.Cfg.Topics = topics
	if _, err := host.New(t.Context(), r.Cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "tm_finger") {
		t.Fatalf("a host that does not carry tm_finger: %v", err)
	}
}
