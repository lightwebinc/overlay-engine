package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	bstorerec "github.com/lightwebinc/bstore/storerec"
	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// TestBstoreBucketsInPlace: bstore as a lab host runs it (terms route,
// prices, payee) with entries in one bucket; a reload that adds a second
// bucket, and one that drops it, take bstore in place: it is not rebuilt,
// the first bucket's entries are answered throughout, the added bucket
// admits and the dropped one is no longer carried. MEASURE=N admits N
// entries first and logs how long admissions were held.
func TestBstoreBucketsInPlace(t *testing.T) {
	n := 3
	if v := os.Getenv("MEASURE"); v != "" {
		if _, err := fmt.Sscan(v, &n); err != nil {
			t.Fatal(err)
		}
	}
	f := testutil.NewFixture(t, 0x61)
	b := newBstoreWriter(t, 101)
	// One funding tree per entry: n outputs on one tree, mined at 101.
	tree := transaction.NewTransaction()
	tree.AddInput(&transaction.TransactionInput{SourceTXID: &chainhash.Hash{9, 9, 8}, UnlockingScript: &script.Script{}, SequenceNumber: transaction.DefaultSequenceNumber})
	lock := script.Script(bstorerec.FundingScript(b.key))
	for range n + 1 {
		tree.AddOutput(&transaction.TransactionOutput{Satoshis: 1000, LockingScript: &lock})
	}
	mineAlone(tree, 101)
	b.tree = tree
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root(), 101: rootOf(t, tree)})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	listen := l.Addr().String()
	_ = l.Close()
	for k, v := range map[string]string{
		"OVERLAY_STORE_INDEX": "pebble://" + filepath.Join(dir, "index"), "OVERLAY_STORE_BLOBS": "file://" + filepath.Join(dir, "blobs"),
		"OVERLAY_CHAIN_TRACKER_URL": hdr.URL, "OVERLAY_CHAIN_NETWORK": "all", "OVERLAY_GENESIS_HASH": config.GenesisTest,
		"OVERLAY_SPV_FINALITY": "ignore",
	} {
		t.Setenv(k, v)
	}
	envf := filepath.Join(dir, "host.env")
	common := "OVERLAY_MODULES=anytx,bstore\nOVERLAY_ANYTX_TOPICS=tm_a\nBSTORE_STATE_DIR=" + filepath.Join(dir, "bstore") +
		"\nBSTORE_HEADERS_URL=" + hdr.URL + "\nBSTORE_LISTEN=" + listen + "\nBSTORE_PRICES=history=5,export=20\nBSTORE_PAYEE_KEY=" + strings.Repeat("07", 32) + "\n"
	write := func(buckets ...string) {
		var ts []string
		for _, bk := range buckets {
			ts = append(ts, "tm_bstore_"+bk, "tm_bstoreblob_"+bk)
		}
		s := "OVERLAY_TOPICS=tm_a," + strings.Join(ts, ",") + "\nBSTORE_BUCKETS=" + strings.Join(buckets, ",") + "\n" + common
		if err := os.WriteFile(envf, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("pa_qzvmkwerty")
	t.Setenv("OVERLAY_ENV_FILE", envf)
	src, get, err := config.NewSource()
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadFrom(get)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	h, err := host.NewFrom(t.Context(), cfg, get, "it", log)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.Start(ctx)
	rl := host.NewReloader(ctx, h, src, "it", log, nil)
	srv := httptest.NewServer(rl)
	t.Cleanup(func() { srv.Close(); cancel(); _ = rl.Close(context.Background()) })
	r := &rig{t: t, srv: srv}
	carrier := func(bk string, i int) *transaction.Transaction {
		tx := b.put(bk, fmt.Sprintf("k%d", i))
		tx.Inputs[0].SourceTXID = tree.TxID()
		tx.Inputs[0].SourceTxOutIndex = uint32(i)
		tx.Inputs[0].SourceTransaction = tree
		if err := tx.Sign(); err != nil {
			t.Fatal(err)
		}
		return tx
	}
	answered := func(bk, txid string) int {
		t.Helper()
		code, body := r.post("/lookup", "", []byte(`{"service":"ls_bstore","query":{"bucket":"`+bk+`","entry":"`+txid+`"}}`))
		var a answer
		if code != 200 || json.Unmarshal([]byte(body), &a) != nil || a.Type != "output-list" {
			t.Fatalf("ls_bstore: %d %s", code, body)
		}
		return len(a.Outputs)
	}
	var first string
	for i := range n {
		tx := carrier("pa_qzvmkwerty", i)
		if code, body := r.submit("tm_bstore_pa_qzvmkwerty", testutil.BEEF(t, tx)); code != 200 || !strings.Contains(body, `"outputsToAdmit":[0]`) {
			t.Fatalf("entry %d: %d %s", i, code, body)
		}
		if i == 0 {
			first = tx.TxID().String()
		}
	}
	reload := func(what string, buckets ...string) {
		t.Helper()
		write(buckets...)
		res, err := rl.Reload(t.Context())
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if !slices.Equal(res.InPlace, []string{"bstore"}) || len(res.Rebuilt) != 0 {
			t.Fatalf("%s: in place %v rebuilt %v", what, res.InPlace, res.Rebuilt)
		}
		t.Logf("%s with %d entries held: %d ms", what, n, res.HeldMS)
		if answered("pa_qzvmkwerty", first) != 1 {
			t.Fatalf("%s: the kept bucket's entry is not answered", what)
		}
	}
	reload("a bucket added", "pa_qzvmkwerty", "pb_qzvmkwerta")
	added := carrier("pb_qzvmkwerta", n)
	if code, body := r.submit("tm_bstore_pb_qzvmkwerta", testutil.BEEF(t, added)); code != 200 || !strings.Contains(body, `"outputsToAdmit":[0]`) {
		t.Fatalf("the added bucket: %d %s", code, body)
	}
	if answered("pb_qzvmkwerta", added.TxID().String()) != 1 {
		t.Fatal("the added bucket's entry is not answered")
	}
	reload("the bucket dropped", "pa_qzvmkwerty")
	if code, _ := r.submit("tm_bstore_pb_qzvmkwerta", testutil.BEEF(t, carrier("pb_qzvmkwerta", n))); code == 200 {
		t.Fatal("a dropped bucket's topic is still carried")
	}
}
