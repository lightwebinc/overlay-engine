package integration

import (
	"encoding/hex"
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
	_ "github.com/lightwebinc/overlay-engine/modules/blogs"
)

// blogsVectors are blogs' transaction vectors (testdata/vectors in the
// blogs module this binary builds): one stream's funding tree, carriers,
// anchor tokens and sweep, with the headers their proofs name.
type blogsVectors struct {
	Stream       string `json:"stream"`
	Topic        string `json:"topic"`
	IdentityKey  string `json:"identityKey"`
	Transactions []struct {
		Name string `json:"name"`
		Txid string `json:"txid"`
		Beef string `json:"beef"`
	} `json:"transactions"`
	Headers []struct {
		Height     uint32 `json:"height"`
		MerkleRoot string `json:"merkleRoot"`
	} `json:"headers"`
}

func readBlogsVectors(t *testing.T) *blogsVectors {
	t.Helper()
	out, err := exec.Command("go", "list", "-m", "-f", "{{if .Replace}}{{.Replace.Dir}}{{else}}{{.Dir}}{{end}}", "github.com/lightwebinc/blogs").Output()
	if err != nil {
		t.Fatalf("locating the blogs module: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(out)), "testdata", "vectors", "transaction-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var v blogsVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return &v
}

func (v *blogsVectors) beef(t *testing.T, name string) []byte {
	t.Helper()
	for _, x := range v.Transactions {
		if x.Name == name {
			b, err := hex.DecodeString(x.Beef)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
	}
	t.Fatalf("no vector %s", name)
	return nil
}

func (v *blogsVectors) txid(name string) string {
	for _, x := range v.Transactions {
		if x.Name == name {
			return x.Txid
		}
	}
	return ""
}

// TestBlogsMounts mounts blogs' module beside anytx from the environment,
// with anytx on the other topics, and runs the stream through the engine's
// ordinary path: the funding tree, the carriers, an anchor offered before
// its predecessor (refused and not recorded, so it is admitted when offered
// again), both anchors, the sweep retracting two batches; every class
// answered by ls_log, the same after a restart (the index rebuilt from the
// store); a blogs topic left to anytx, or one no stream configures, is
// refused at mount.
func TestBlogsMounts(t *testing.T) {
	v := readBlogsVectors(t)
	f := testutil.NewFixture(t, 13)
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
	dir := t.TempDir()
	carried := append(append([]string{}, topics...), v.Topic)
	for k, val := range map[string]string{
		"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
		"BLOGS_STREAMS": v.Stream + "=" + v.IdentityKey, "BLOGS_KEEP_DAYS": "", "BLOGS_STATE_DIR": "",
	} {
		t.Setenv(k, val)
	}
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: carried, Modules: []string{"anytx", "blogs"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}}
	r.Start()
	t.Cleanup(r.Stop)
	submit := func(name, want string) {
		t.Helper()
		code, body := r.Submit(v.Topic, v.beef(t, name))
		if want == "" {
			if code == 200 {
				t.Fatalf("%s: admitted: %s", name, body)
			}
			return
		}
		if code != 200 || !strings.Contains(body, `"outputsToAdmit":`+want) {
			t.Fatalf("%s: %d %s", name, code, body)
		}
	}
	ask := func(query string) []string {
		t.Helper()
		code, body := r.Post("/lookup", "", []byte(`{"service":"ls_log","query":`+query+`}`))
		var a answer
		if code != 200 || json.Unmarshal([]byte(body), &a) != nil || a.Type != "output-list" {
			t.Fatalf("ls_log %s: %d %s", query, code, body)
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
			out = append(out, tx.TxID().String())
		}
		return out
	}
	q := func(k string, n int) string {
		return `{"stream":"` + v.Stream + `","producer":"` + v.IdentityKey + `","` + k + `":` + string(rune('0'+n)) + `}`
	}
	tree := `{"stream":"` + v.Stream + `","tree":"` + v.txid("funding-tree") + `"}`
	submit("funding-tree", "[0,1,2,3,4]")
	submit("carrier-seq-3", "[0]")
	submit("carrier-seq-1", "[0]")
	submit("carrier-seq-2", "[0]")
	// Interval 2 before its predecessor: raised, so nothing is recorded.
	submit("anchor-interval-2", "")
	submit("anchor-interval-1", "[0]")
	submit("anchor-interval-2", "[0]")
	check := func(when string) {
		t.Helper()
		for i, n := range []string{"carrier-seq-1", "carrier-seq-2", "carrier-seq-3"} {
			if got := ask(q("seq", i+1)); len(got) != 1 || got[0] != v.txid(n) {
				t.Fatalf("%s: seq %d: %v", when, i+1, got)
			}
		}
		for i, n := range []string{"anchor-interval-1", "anchor-interval-2"} {
			if got := ask(q("interval", i+1)); len(got) != 1 || got[0] != v.txid(n) {
				t.Fatalf("%s: interval %d: %v", when, i+1, got)
			}
		}
		if got := ask(tree); len(got) != 1 || got[0] != v.txid("funding-tree") {
			t.Fatalf("%s: tree: %v", when, got)
		}
	}
	check("live")
	r.Restart()
	check("restarted")
	// The sweep retracts seqs 1 and 2.
	submit("sweep", "[0]")
	if got := ask(q("seq", 1)); len(got) != 0 {
		t.Fatalf("a retracted batch is answered: %v", got)
	}
	if got := ask(q("seq", 3)); len(got) != 1 {
		t.Fatalf("seq 3: %v", got)
	}
	r.Restart()
	if got := ask(q("seq", 2)); len(got) != 0 {
		t.Fatalf("a retracted batch is answered after a restart: %v", got)
	}
	if got := ask(`{"stream":"` + v.Stream + `","tree":"` + v.txid("sweep") + `"}`); len(got) != 1 {
		t.Fatalf("the sweep by its tombstone: %v", got)
	}
	if code, _ := r.Post("/lookup", "", []byte(`{"service":"ls_log","query":{"stream":"`+v.Stream+`"}}`)); code == 200 {
		t.Fatal("a malformed question answered")
	}
	// A blogs topic left to anytx is refused at mount.
	r.Stop()
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(r.Cfg.Topics, ","))
	if _, err := host.New(t.Context(), r.Cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "claimed by both") {
		t.Fatalf("two managers on one topic: %v", err)
	}
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("OVERLAY_TOPICS", strings.Join(append(append([]string{}, carried...), "tm_log_other_abcdefghij"), ","))
	r.Cfg.Topics = append(r.Cfg.Topics, "tm_log_other_abcdefghij")
	if _, err := host.New(t.Context(), r.Cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "BLOGS_STREAMS does not configure it") {
		t.Fatalf("a stream topic nobody configures: %v", err)
	}
}
