package integration

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/gasp"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// trustRig is a host carrying topics under anytx that honors the bridge's
// SPV marker under key (trust on) or ignores it (key nil), and pulls from
// peers.
func trustRig(t *testing.T, hdr *testutil.Headers, key []byte, peers []string) *rig {
	t.Helper()
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: t.TempDir()}}
	g := gaspRig(t, hdr, topics, []string{"anytx"}, peers) // borrow its configuration
	g.Stop()
	r.Cfg = g.Cfg
	if key != nil {
		f := filepath.Join(r.Dir, "bridge-marker.key")
		if err := os.WriteFile(f, key, 0o600); err != nil {
			t.Fatal(err)
		}
		r.Cfg.TrustBridgeVerify, r.Cfg.BridgeMarkerKeyFile = true, f
	}
	r.Start()
	t.Cleanup(r.Stop)
	return r
}

// marked submits body to tm_a with marker values, through the test server
// (a loopback client) or, with remote set, straight into the handler as if
// from that address.
func (r *rig) marked(body []byte, remote string, markers ...string) (int, string) {
	r.T.Helper()
	if remote != "" {
		req := httptest.NewRequest(http.MethodPost, "/submit", bytes.NewReader(body))
		req.RemoteAddr = remote
		req.Header.Set("x-topics", "tm_a")
		for _, m := range markers {
			req.Header.Add(spv.MarkerHeader, m)
		}
		w := httptest.NewRecorder()
		r.H.Handler.ServeHTTP(w, req)
		return w.Code, w.Body.String()
	}
	req, _ := http.NewRequest(http.MethodPost, r.Srv.URL+"/submit", bytes.NewReader(body))
	req.Header.Set("x-topics", "tm_a")
	for _, m := range markers {
		req.Header.Add(spv.MarkerHeader, m)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.T.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// TestBridgeMarker: the bridge's SPV marker waives the scripts of exactly the
// bytes it was computed over, sent from loopback to a host that trusts it,
// and nothing else: a marker over other bytes, one sent from off the machine
// or one sent to a host with trust off is ignored and the object verified in
// full. An accepted marker still leaves the merkle paths, structure and
// topic managers to run, and catch-up never takes the trusted path.
//
// The object is a spend whose signature is over another transaction: valid
// as a structure, failing as a script. Its admission under an accepted
// marker is the proof that the scripts were skipped; that is exactly why the
// key must stay on the machine.
func TestBridgeMarker(t *testing.T) {
	f := testutil.NewFixture(t, 0x71)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	key := bytes.Repeat([]byte("k"), 32)
	peer := newFakePeer(t)
	r := trustRig(t, hdr, key, []string{peer.URL})

	badSpend := func(vout, sigFrom uint32) *transaction.Transaction {
		tx := f.Spend(t, vout)
		tx.Inputs[0].UnlockingScript = f.Spend(t, sigFrom).Inputs[0].UnlockingScript
		return tx
	}
	bad := testutil.BEEF(t, badSpend(0, 1))
	good := testutil.BEEF(t, f.Spend(t, 1))
	count := func(result string) string {
		return metric(t, r, `overlay_go_bridge_marker_total{result="`+result+`"}`)
	}

	if code, body := r.marked(bad, ""); code != 400 || !strings.Contains(body, "script") {
		t.Fatalf("no marker: %d %s", code, body)
	}
	if code, body := r.marked(bad, "", spv.Marker(key, good)); code != 400 || count("bad_mac") != "1" {
		t.Fatalf("a marker over other bytes: %d %s, bad_mac %s", code, body, count("bad_mac"))
	}
	if code, body := r.marked(bad, "", spv.Marker(bytes.Repeat([]byte("x"), 32), bad)); code != 400 || count("bad_mac") != "2" {
		t.Fatalf("a marker under another key: %d %s", code, body)
	}
	if code, body := r.marked(bad, "", spv.Marker(key, bad), spv.Marker(key, bad)); code != 400 || count("bad_mac") != "3" {
		t.Fatalf("two markers: %d %s", code, body)
	}
	for _, remote := range []string{"192.0.2.10:40000", "[2001:db8::7]:40000"} {
		if code, body := r.marked(bad, remote, spv.Marker(key, bad)); code != 400 || !strings.Contains(body, "script") {
			t.Fatalf("a valid marker from %s: %d %s", remote, code, body)
		}
	}
	if got := count("not_loopback"); got != "2" {
		t.Fatalf("not_loopback %s", got)
	}
	if got := utxos(t, r, "tm_a"); len(got) != 0 {
		t.Fatalf("held after the ignored markers: %v", got)
	}

	// Accepted: the scripts are the bridge's; the object is admitted.
	if code, body := r.marked(bad, "", spv.Marker(key, bad)); code != 200 || !strings.Contains(body, `"outputsToAdmit":[0,1]`) {
		t.Fatalf("an accepted marker: %d %s", code, body)
	}
	if got := count("accepted"); got != "1" {
		t.Fatalf("accepted %s", got)
	}

	// Accepted, but the merkle path proves a root the chain does not commit
	// to: refused, SPV ran everything but the scripts.
	stranger := testutil.NewFixture(t, 0x72)
	alien := testutil.BEEF(t, stranger.Spend(t, 0))
	if code, body := r.marked(alien, "", spv.Marker(key, alien)); code != 400 || !strings.Contains(body, "merkle") {
		t.Fatalf("an unproven root under an accepted marker: %d %s", code, body)
	}
	if got := count("accepted"); got != "2" {
		t.Fatalf("accepted %s", got)
	}

	// Catch-up never carries a marker: a bad script a peer lists is refused.
	gbad := badSpend(2, 3)
	root := transaction.Outpoint{Txid: *gbad.TxID(), Index: 0}
	peer.list = []*gasp.Output{{Txid: root.Txid, OutputIndex: 0, Score: 5}}
	peer.serve(root, root, gbad)
	peer.serve(root, transaction.Outpoint{Txid: *f.Src.TxID(), Index: 2}, f.Src)
	if tl := r.H.Syncer.Pull(t.Context(), "tm_a", peer.URL); tl.Objects["refused"] != 1 {
		t.Fatalf("a bad script by GASP on a trusting host: %+v", tl)
	}

	// A host with trust off ignores even a valid marker from loopback.
	off := trustRig(t, hdr, nil, nil)
	if code, body := off.marked(bad, "", spv.Marker(key, bad)); code != 400 || !strings.Contains(body, "script") {
		t.Fatalf("trust off: %d %s", code, body)
	}
	if got := metric(t, off, `overlay_go_bridge_marker_total{result="disabled"}`); got != "1" {
		t.Fatalf("disabled %s", got)
	}
}
