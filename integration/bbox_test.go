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
	_ "github.com/lightwebinc/overlay-engine/modules/bbox"
)

// bboxVectors is bbox's golden transaction file
// (testdata/vectors/transaction-v1.json in the bbox module this binary
// builds): an office, the headers its proofs verify against, and every
// transaction with the verdict the Go codec gave it.
type bboxVectors struct {
	Office                 string   `json:"office"`
	Topic                  string   `json:"topic"`
	RecipientIdentityKey   string   `json:"recipientIdentityKey"`
	SweepRetractsOutpoints []string `json:"sweepRetractsOutpoints"`
	Headers                []struct {
		Height     uint32 `json:"height"`
		MerkleRoot string `json:"merkleRoot"`
	} `json:"headers"`
	Transactions []struct {
		Name    string `json:"name"`
		Txid    string `json:"txid"`
		Beef    string `json:"beef"`
		Verdict string `json:"verdict"`
		Admits  *struct {
			OutputsToAdmit []uint32 `json:"outputsToAdmit"`
		} `json:"admits"`
	} `json:"transactions"`
}

func readBboxVectors(t *testing.T) *bboxVectors {
	t.Helper()
	out, err := exec.Command("go", "list", "-m", "-f", "{{if .Replace}}{{.Replace.Dir}}{{else}}{{.Dir}}{{end}}", "github.com/lightwebinc/bbox").Output()
	if err != nil {
		t.Fatalf("locating the bbox module: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(out)), "testdata", "vectors", "transaction-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var v bboxVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return &v
}

// TestBboxMounts mounts bbox's module beside anytx from the environment,
// with anytx on the other topics, and runs bbox's golden transactions
// through the engine's whole path (SPV, tm_bbox, the store, ls_bbox):
// every admitted one admitted as the vectors say and every refused one
// leaving nothing; the receipt, sweep and history classes answered from
// the index; the same answers after a restart (the index rebuilt from the
// store and the outpoint rows under BBOX_STATE_DIR); a duplicate answered
// empty; a tm_bbox_ topic left to anytx, or carried and not configured,
// refused at mount.
func TestBboxMounts(t *testing.T) {
	v := readBboxVectors(t)
	roots := map[uint32]chainhash.Hash{}
	var tip uint32
	for _, h := range v.Headers {
		r, err := chainhash.NewHashFromHex(h.MerkleRoot)
		if err != nil {
			t.Fatal(err)
		}
		roots[h.Height] = *r
		if h.Height > tip {
			tip = h.Height
		}
	}
	hdr := testutil.NewHeaders(tip+10, roots)
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	carried := append(append([]string{}, topics...), v.Topic)
	t.Setenv("OVERLAY_TOPICS", strings.Join(carried, ","))
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("BBOX_OFFICES", v.Office)
	t.Setenv("BBOX_STATE_DIR", filepath.Join(dir, "bbox-state"))
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: carried, Modules: []string{"anytx", "bbox"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}}
	r.Start()
	t.Cleanup(r.Stop)

	type steak map[string]struct {
		OutputsToAdmit []uint32 `json:"outputsToAdmit"`
	}
	admittedTxid := map[string]bool{}
	for _, x := range v.Transactions {
		if x.Verdict == "admit" {
			admittedTxid[x.Txid] = true
		}
	}
	byName := map[string]string{}
	seen := map[string]bool{}
	var duplicate []byte
	for _, x := range v.Transactions {
		byName[x.Name] = x.Txid
		beef, err := hex.DecodeString(x.Beef)
		if err != nil {
			t.Fatal(err)
		}
		code, body := r.Submit(v.Topic, beef)
		var s steak
		_ = json.Unmarshal([]byte(body), &s)
		switch {
		case x.Verdict == "admit" && seen[x.Txid]:
			// A txid admitted before in another BEEF: a duplicate, empty.
			if code != 200 || len(s[v.Topic].OutputsToAdmit) != 0 {
				t.Fatalf("%s, a duplicate: %d %s", x.Name, code, body)
			}
		case x.Verdict == "admit":
			got := s[v.Topic].OutputsToAdmit
			if code != 200 || len(got) != len(x.Admits.OutputsToAdmit) || (len(got) > 0 && got[0] != x.Admits.OutputsToAdmit[0]) {
				t.Fatalf("%s: %d %s", x.Name, code, body)
			}
			seen[x.Txid] = true
			if x.Name == "carrier-envelope-note" {
				duplicate = beef
			}
		case !admittedTxid[x.Txid]:
			// Refused by the engine's SPV or raised by tm_bbox: nothing
			// admitted, nothing recorded.
			if code == 200 && len(s[v.Topic].OutputsToAdmit) > 0 {
				t.Fatalf("%s refused by the vectors, admitted: %s", x.Name, body)
			}
		}
	}
	ask := func(query map[string]string) []string {
		t.Helper()
		q, _ := json.Marshal(map[string]any{"service": "ls_bbox", "query": query})
		code, body := r.Post("/lookup", "", q)
		var a answer
		if code != 200 || json.Unmarshal([]byte(body), &a) != nil || a.Type != "output-list" {
			t.Fatalf("ls_bbox %v: %d %s", query, code, body)
		}
		out := []string{}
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
	check := func(when string) {
		t.Helper()
		for _, c := range []struct {
			q    map[string]string
			want string
		}{
			// The receipt acknowledges the refs envelope; the sweep retracts
			// the note's funding output; the vectors were created long before
			// now, so history answers the payment envelope and the inbox
			// answers nothing.
			{map[string]string{"office": v.Office, "by": v.RecipientIdentityKey, "receiptFor": byName["carrier-envelope-refs"]}, byName["carrier-receipt"]},
			{map[string]string{"office": v.Office, "spent": v.SweepRetractsOutpoints[1]}, byName["sweep"]},
			{map[string]string{"office": v.Office, "history": v.RecipientIdentityKey}, byName["carrier-envelope-payment"]},
			{map[string]string{"office": v.Office, "to": v.RecipientIdentityKey}, ""},
		} {
			if got := strings.Join(ask(c.q), ","); got != c.want {
				t.Fatalf("%s: %v answers %q, want %q", when, c.q, got, c.want)
			}
		}
	}
	check("live")
	r.Restart()
	check("restarted")
	// A duplicate answers empty.
	if code, body := r.Submit(v.Topic, duplicate); code != 200 || !strings.Contains(body, `"outputsToAdmit":[]`) {
		t.Fatalf("duplicate: %d %s", code, body)
	}
	if lines, err := os.ReadFile(filepath.Join(dir, "bbox-state", "outpoints.jsonl")); err != nil || len(lines) == 0 {
		t.Fatalf("the outpoint rows: %v", err)
	}
	// An unknown member is refused, never answered empty.
	if code, _ := r.Post("/lookup", "", []byte(`{"service":"ls_bbox","query":{"office":"`+v.Office+`","to":"`+v.RecipientIdentityKey+`","fast":"x"}}`)); code == 200 {
		t.Fatal("an unknown query member answered")
	}
	// tm_bbox_ left to anytx is refused at mount, and so is a carried
	// tm_bbox_ topic BBOX_OFFICES does not configure.
	r.Stop()
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(r.Cfg.Topics, ","))
	if _, err := host.New(t.Context(), r.Cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "claimed by both") {
		t.Fatalf("two managers on one topic: %v", err)
	}
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	extra := "tm_bbox_third_mkvbqzxtrw"
	t.Setenv("OVERLAY_TOPICS", strings.Join(append(append([]string{}, carried...), extra), ","))
	r.Cfg.Topics = append(append([]string{}, carried...), extra)
	if _, err := host.New(t.Context(), r.Cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), extra) {
		t.Fatalf("a carried office bbox does not configure: %v", err)
	}
}
