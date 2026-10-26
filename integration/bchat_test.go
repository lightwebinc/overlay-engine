package integration

import (
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/bchat"
)

// bchatVectors is bchat's golden transaction file
// (testdata/vectors/transaction-v1.json in the bchat module this binary
// builds): a workspace, the headers its proofs verify against, and every
// transaction with the verdict the Go codec gave it.
type bchatVectors struct {
	WS        string `json:"ws"`
	Topic     string `json:"topic"`
	Workspace string `json:"workspace"`
	Headers   []struct {
		Height     uint32 `json:"height"`
		MerkleRoot string `json:"merkleRoot"`
	} `json:"headers"`
	Cases []struct {
		Name    string `json:"name"`
		Txid    string `json:"txid"`
		Beef    string `json:"beef"`
		Verdict string `json:"verdict"`
		Admits  *struct {
			Kind           string   `json:"kind"`
			OutputsToAdmit []uint32 `json:"outputsToAdmit"`
			Spent          []string `json:"spent"`
		} `json:"admits"`
	} `json:"cases"`
}

func readBchatVectors(t *testing.T) *bchatVectors {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(moduleDir(t, "github.com/lightwebinc/bchat"), "testdata", "vectors", "transaction-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var v bchatVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return &v
}

func (v *bchatVectors) beef(t *testing.T, name string) []byte {
	t.Helper()
	for _, c := range v.Cases {
		if c.Name == name {
			b, err := hex.DecodeString(c.Beef)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
	}
	t.Fatalf("no case %s", name)
	return nil
}

func (v *bchatVectors) txid(name string) string {
	for _, c := range v.Cases {
		if c.Name == name {
			return c.Txid
		}
	}
	return ""
}

func (v *bchatVectors) headers(t *testing.T) *testutil.Headers {
	t.Helper()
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
	return hdr
}

// bchatQuestions are free questions of the vectors' workspace and what they
// answer once every admitted vector is held, as txid.vout, sorted.
func bchatQuestions(v *bchatVectors) map[string][]string {
	q := func(members string) string { return `{"ws":"` + v.WS + `",` + members + `}` }
	out0 := func(names ...string) []string {
		var a []string
		for _, n := range names {
			a = append(a, v.txid(n)+".0")
		}
		return sorted(a...)
	}
	spent := ""
	for _, c := range v.Cases {
		if c.Name == "sweep" {
			spent = c.Admits.Spent[0]
		}
	}
	return map[string][]string{
		q(`"message":"` + v.txid("carrier-post") + `"`): out0("carrier-post"),
		// The vectors' sweep spends carrier-edit's funding outpoint: retracted.
		q(`"message":"` + v.txid("carrier-edit") + `"`):   nil,
		q(`"spent":"` + spent + `"`):                      out0("sweep"),
		q(`"chain":"` + v.Workspace + `","after":"0"`):    out0("token-anchor", "token-name-and-office-change", "token-same-block", "token-new-channel", "token-spends-parent-change-too"),
		q(`"chain":"` + v.Workspace + `","after":"2"`):    out0("token-new-channel", "token-spends-parent-change-too"),
		q(`"message":"` + strings.Repeat("00", 32) + `"`): nil,
	}
}

// TestBchatMounts mounts bchat's module beside anytx from the environment,
// with anytx on the other topics, and runs bchat's golden transactions
// through the engine's whole path (SPV, tm_bchat, the store, ls_bchat):
// every admitted one admitted as the vectors say and every refused one
// leaving nothing; the message, sweep and chain classes answered from the
// index; the same answers after a restart (the index rebuilt from the store,
// the rows journal and the admission counter under BCHAT_STATE_DIR); an
// unknown member refused; a tm_bchat_ topic left to anytx, or carried and
// not configured, refused at mount.
func TestBchatMounts(t *testing.T) {
	v := readBchatVectors(t)
	hdr := v.headers(t)
	dir := t.TempDir()
	carried := append(append([]string{}, topics...), v.Topic)
	t.Setenv("OVERLAY_TOPICS", strings.Join(carried, ","))
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("BCHAT_WORKSPACES", v.WS)
	t.Setenv("BCHAT_STATE_DIR", filepath.Join(dir, "bchat-state"))
	t.Setenv("BCHAT_HEADERS_URL", hdr.URL)
	r := &rig{t: t, hdr: hdr, dir: dir, cfg: &config.Config{
		Topics: carried, Modules: []string{"anytx", "bchat"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}
	r.start()
	t.Cleanup(r.stop)

	type steak map[string]struct {
		OutputsToAdmit []uint32 `json:"outputsToAdmit"`
	}
	admittedTxid := map[string]bool{}
	for _, x := range v.Cases {
		if x.Verdict == "admit" {
			admittedTxid[x.Txid] = true
		}
	}
	seen := map[string]bool{}
	for _, x := range v.Cases {
		beef, err := hex.DecodeString(x.Beef)
		if err != nil {
			t.Fatal(err)
		}
		code, body := r.submit(v.Topic, beef)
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
		case !admittedTxid[x.Txid]:
			// Refused by the engine's SPV or raised by tm_bchat: nothing
			// admitted, nothing recorded.
			if code == 200 && len(s[v.Topic].OutputsToAdmit) > 0 {
				t.Fatalf("%s refused by the vectors, admitted: %s", x.Name, body)
			}
		}
	}
	check := func(when string) {
		t.Helper()
		for q, want := range bchatQuestions(v) {
			if got := answered(t, r, "ls_bchat", q); strings.Join(got, ",") != strings.Join(want, ",") {
				t.Fatalf("%s: %s answers %v, want %v", when, q, got, want)
			}
		}
	}
	check("live")
	r.restart()
	check("restarted")
	if lines, err := os.ReadFile(filepath.Join(dir, "bchat-state", "bchat-rows.jsonl")); err != nil || len(lines) == 0 {
		t.Fatalf("the rows journal: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "bchat-state", "bchat-counter.json")); err != nil {
		t.Fatalf("the admission counter: %v", err)
	}
	// An unknown member is refused, never answered empty.
	if code, _ := r.post("/lookup", "", []byte(`{"service":"ls_bchat","query":{"ws":"`+v.WS+`","fast":"x"}}`)); code == 200 {
		t.Fatal("an unknown query member answered")
	}
	// tm_bchat_ left to anytx is refused at mount, and so is a carried
	// tm_bchat_ topic BCHAT_WORKSPACES does not configure.
	r.stop()
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(r.cfg.Topics, ","))
	if _, err := host.New(t.Context(), r.cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "claimed by both") {
		t.Fatalf("two managers on one topic: %v", err)
	}
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	extra := "tm_bchat_third_mkvbqzxtrw"
	t.Setenv("OVERLAY_TOPICS", strings.Join(append(append([]string{}, carried...), extra), ","))
	r.cfg.Topics = append(append([]string{}, carried...), extra)
	if _, err := host.New(t.Context(), r.cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), extra) {
		t.Fatalf("a carried workspace bchat does not configure: %v", err)
	}
}

// TestReplayBchat: host b holds the workspace chain's first token (a first
// token's parent is a chain tree no host keeps, and this test has no chain
// source) and carrier-edit; it missed the chain's later tokens (two at seq
// 1, one mined in its parent's block, two at seq 3) and the sweep that
// retracts carrier-edit. One replay round from host a, over a's ls_bchat and
// the pipeline, leaves both answering the free classes alike (b retracts
// carrier-edit); a second round replays nothing, and GASP neither pulled nor
// served the topic. The vectors' carriers are dated 2027-01-01, ahead of the
// host's clock, so the replay leaves carrier-post until its time comes (the
// carrier phases are bchat's module tests' to drive).
func TestReplayBchat(t *testing.T) {
	v := readBchatVectors(t)
	hdr := v.headers(t)
	carried := append(append([]string{}, topics...), v.Topic)
	env := func(dir string) map[string]string {
		return map[string]string{"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
			"BCHAT_WORKSPACES": v.WS, "BCHAT_STATE_DIR": dir, "BCHAT_HEADERS_URL": hdr.URL, "BCHAT_LISTEN": "", "BCHAT_PRICES": "",
			"BCHAT_OTHER_HOURS": "876000", "BCHAT_KEEP_HOURS": "876000"}
	}
	a := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "bchat"}, nil)
	for _, c := range v.Cases {
		if c.Verdict == "admit" {
			if code, body := a.submit(v.Topic, v.beef(t, c.Name)); code != 200 {
				t.Fatalf("host a, %s: %d %s", c.Name, code, body)
			}
		}
	}
	b := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "bchat"}, []string{a.srv.URL})
	mustSubmit(t, b, v.Topic, v.beef(t, "token-first"))
	mustSubmit(t, b, v.Topic, v.beef(t, "carrier-edit"))
	qs := bchatQuestions(v)
	delete(qs, `{"ws":"`+v.WS+`","message":"`+v.txid("carrier-post")+`"}`)
	snap := func(r *rig) string {
		var out []string
		for _, q := range sorted(keys(qs)...) {
			out = append(out, q+" "+strings.Join(answered(t, r, "ls_bchat", q), ","))
		}
		return strings.Join(out, "\n")
	}
	want := snap(a)
	if snap(b) == want {
		t.Fatal("host b is level before the round")
	}
	tally := b.h.Syncer.ReplayRound(t.Context())
	if got := snap(b); got != want {
		t.Fatalf("after one round (%+v):\n%s\nwant\n%s", tally, got, want)
	}
	if tally.Results["ok"] != 1 {
		t.Fatalf("round: %+v", tally)
	}
	peer := a.srv.URL
	for series, want := range map[string]string{
		`overlay_go_replay_rounds_total{peer="` + peer + `",result="ok"}`:                         "1",
		`overlay_go_replay_objects_total{kind="token",result="admitted",topic="` + v.Topic + `"}`: "5",
		`overlay_go_replay_objects_total{kind="sweep",result="admitted",topic="` + v.Topic + `"}`: "1",
		`overlay_go_replay_topics`: "1",
		`overlay_go_gasp_objects_total{result="admitted",topic="` + v.Topic + `"}`: "0",
	} {
		if got := metricValue(t, b, series); got != want {
			t.Errorf("%s = %s, want %s", series, got, want)
		}
	}
	if got := metricValue(t, a, `overlay_go_gasp_served_total{result="replay-only",route="sync"}`); got != "0" {
		t.Errorf("GASP was asked for the topic %s times", got)
	}
	again := b.h.Syncer.ReplayRound(t.Context())
	if len(again.Objects) != 0 || again.Results["ok"] != 1 {
		t.Fatalf("a second round: %+v", again)
	}
}

func keys(m map[string][]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
