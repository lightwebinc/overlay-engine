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
	"github.com/lightwebinc/borg/borgrec"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/borg"
)

// borgVectors is borg's golden transaction file
// (testdata/vectors/transaction-v1.json in the borg module this binary
// builds): a hall, the headers its proofs verify against, and every
// transaction with the verdict the Go codec gave it.
type borgVectors struct {
	Hall    string `json:"hall"`
	Topic   string `json:"topic"`
	Headers []struct {
		Height     uint32 `json:"height"`
		MerkleRoot string `json:"merkleRoot"`
	} `json:"headers"`
	Cases []struct {
		Name    string `json:"name"`
		Txid    string `json:"txid"`
		Beef    string `json:"beef"`
		Verdict string `json:"verdict"`
		Admits  *struct {
			OutputsToAdmit []uint32 `json:"outputsToAdmit"`
			Record         string   `json:"record"`
			Spent          []string `json:"spent"`
		} `json:"admits"`
	} `json:"cases"`
}

func readBorgVectors(t *testing.T) *borgVectors {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(moduleDir(t, "github.com/lightwebinc/borg"), "testdata", "vectors", "transaction-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var v borgVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return &v
}

func (v *borgVectors) beef(t *testing.T, name string) []byte {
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

func (v *borgVectors) txid(name string) string {
	for _, c := range v.Cases {
		if c.Name == name {
			return c.Txid
		}
	}
	return ""
}

func (v *borgVectors) headers(t *testing.T) *testutil.Headers {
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

// The vectors' organization, group and members, as the vectors' records
// name them.
const (
	borgGroup = "406504d3fbe1ae098f09a49dffa12222"
	borgAlice = "029c1f585aa80762f9f4458f6806978b7befb46c7b68af82d399630793ff1a2b50"
	borgBob   = "031428f3a3532ff4f1cac70f7292bfad06d1037f800ee8839b56ebba917a22e900"
)

// borgOrg is the organization key the genesis token's record names.
func borgOrg(t *testing.T, v *borgVectors) string {
	t.Helper()
	for _, c := range v.Cases {
		if c.Name != "org-token-genesis" {
			continue
		}
		rec, err := hex.DecodeString(c.Admits.Record)
		if err != nil {
			t.Fatal(err)
		}
		o, err := borgrec.DecodeOrg(rec)
		if err != nil {
			t.Fatal(err)
		}
		return hex.EncodeToString(o.Org)
	}
	t.Fatal("no genesis token in the vectors")
	return ""
}

// TestBorgMounts mounts borg's module beside anytx from the environment,
// with anytx on the other topics, and runs borg's golden transactions
// through the engine's whole path (SPV, tm_borg, the store, ls_borg): every
// admitted one admitted as the vectors say and every refused one leaving
// nothing; the token, roll, member (with its inclusion path), group, wrap,
// sweep and history classes answered from the index; the same answers after
// a restart (the index rebuilt from the store and the rows journal under
// BORG_STATE_DIR); a duplicate answered empty; an unknown member refused; a
// tm_borg_ topic left to anytx, or carried and not configured, refused at
// mount.
func TestBorgMounts(t *testing.T) {
	v := readBorgVectors(t)
	hdr := v.headers(t)
	dir := t.TempDir()
	carried := append(append([]string{}, topics...), v.Topic)
	t.Setenv("OVERLAY_TOPICS", strings.Join(carried, ","))
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("BORG_HALLS", v.Hall)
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
	var duplicate []byte
	for _, x := range v.Cases {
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
			if x.Name == "wrap-carrier-epoch-1" {
				duplicate = beef
			}
		case !admittedTxid[x.Txid]:
			// Refused by the engine's SPV or raised by tm_borg: nothing
			// admitted, nothing recorded.
			if code == 200 && len(s[v.Topic].OutputsToAdmit) > 0 {
				t.Fatalf("%s refused by the vectors, admitted: %s", x.Name, body)
			}
		}
	}
	org := borgOrg(t, v)
	ask := func(query string) string {
		t.Helper()
		var out []string
		for _, o := range answered(t, r, "ls_borg", query) {
			out = append(out, strings.SplitN(o, ".", 2)[0])
		}
		return strings.Join(out, ",")
	}
	q := func(members string) string { return `{"hall":"` + v.Hall + `",` + members + `}` }
	spent := ""
	for _, c := range v.Cases {
		if c.Name == "sweep" {
			spent = c.Admits.Spent[0]
		}
	}
	check := func(when string) {
		t.Helper()
		for _, c := range []struct{ q, want string }{
			{q(`"org":"` + org + `"`), v.txid("org-token-revoke")},
			{q(`"org":"` + org + `","seq":"0"`), v.txid("org-token-genesis")},
			{q(`"roll":"` + org + `"`), strings.Join(sorted(v.txid("grant-carrier-alice"), v.txid("grant-carrier-carol")), ",")},
			{q(`"org":"` + org + `","member":"` + borgAlice + `"`), v.txid("grant-carrier-alice")},
			{q(`"org":"` + org + `","member":"` + borgBob + `"`), ""},
			{q(`"groupsOf":"` + org + `"`), v.txid("group-token-remove-same-block")},
			{q(`"org":"` + org + `","memberOf":"` + borgBob + `"`), ""},
			{q(`"org":"` + org + `","group":"` + borgGroup + `","epoch":"0"`), v.txid("wrap-carrier-epoch-0")},
			{q(`"org":"` + org + `","group":"` + borgGroup + `","epoch":"1","member":"` + borgAlice + `"`), v.txid("wrap-carrier-epoch-1")},
			{q(`"spent":"` + spent + `"`), v.txid("sweep")},
			{q(`"history":"` + org + `","chain":"` + borgGroup + `"`), strings.Join(sorted(v.txid("group-token-create"), v.txid("group-token-add"), v.txid("group-token-remove-same-block")), ",")},
		} {
			if got := ask(c.q); got != c.want {
				t.Fatalf("%s: %s answers %q, want %q", when, c.q, got, c.want)
			}
		}
		// A member answer carries its inclusion path as context.
		_, body := r.Post("/lookup", "", []byte(`{"service":"ls_borg","query":`+q(`"org":"`+org+`","member":"`+borgAlice+`"`)+`}`))
		var a struct {
			Outputs []struct {
				Context []int `json:"context"`
			} `json:"outputs"`
		}
		if json.Unmarshal([]byte(body), &a) != nil || len(a.Outputs) != 1 || len(a.Outputs[0].Context) == 0 {
			t.Fatalf("%s: a member answer without its context: %s", when, body)
		}
	}
	check("live")
	r.Restart()
	check("restarted")
	// A duplicate answers empty.
	if code, body := r.Submit(v.Topic, duplicate); code != 200 || !strings.Contains(body, `"outputsToAdmit":[]`) {
		t.Fatalf("duplicate: %d %s", code, body)
	}
	if lines, err := os.ReadFile(filepath.Join(dir, "borg-state", "borg-rows.jsonl")); err != nil || len(lines) == 0 {
		t.Fatalf("the rows journal: %v", err)
	}
	// An unknown member is refused, never answered empty.
	if code, _ := r.Post("/lookup", "", []byte(`{"service":"ls_borg","query":`+q(`"org":"`+org+`","fast":"x"`)+`}`)); code == 200 {
		t.Fatal("an unknown query member answered")
	}
	// tm_borg_ left to anytx is refused at mount, and so is a carried
	// tm_borg_ topic BORG_HALLS does not configure.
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

func sorted(a ...string) []string {
	out := append([]string(nil), a...)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

// TestReplayBorg: host b holds the organization's first token and the
// group's (a first token's parent is a chain tree no host keeps, and this
// test has no chain source); it missed the organization's second token, the
// group's two later ones (the last mined in its parent's block), the roll's
// grants and both epochs' wraps. One replay round from host a, over a's
// ls_borg and the pipeline, leaves both answering every class alike; a
// second round replays nothing, and GASP neither pulled nor served the
// topic.
func TestReplayBorg(t *testing.T) {
	v := readBorgVectors(t)
	hdr := v.headers(t)
	carried := append(append([]string{}, topics...), v.Topic)
	env := func(dir string) map[string]string {
		return map[string]string{"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
			"BORG_HALLS": v.Hall, "BORG_STATE_DIR": dir, "BORG_HEADERS_URL": hdr.URL, "BORG_LISTEN": "", "BORG_PRICES": ""}
	}
	a := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "borg"}, nil)
	for _, c := range v.Cases {
		if c.Verdict == "admit" {
			if code, body := a.Submit(v.Topic, v.beef(t, c.Name)); code != 200 {
				t.Fatalf("host a, %s: %d %s", c.Name, code, body)
			}
		}
	}
	b := replayRig(t, hdr, env(t.TempDir()), carried, []string{"anytx", "borg"}, []string{a.Srv.URL})
	for _, n := range []string{"org-token-genesis", "group-token-create"} {
		mustSubmit(t, b, v.Topic, v.beef(t, n))
	}
	org := borgOrg(t, v)
	q := func(members string) string { return `{"hall":"` + v.Hall + `",` + members + `}` }
	qs := []string{q(`"org":"` + org + `"`), q(`"roll":"` + org + `"`), q(`"groupsOf":"` + org + `"`),
		q(`"org":"` + org + `","member":"` + borgAlice + `"`), q(`"org":"` + org + `","memberOf":"` + borgAlice + `"`),
		q(`"org":"` + org + `","group":"` + borgGroup + `"`), q(`"history":"` + org + `","chain":"org"`),
		q(`"history":"` + org + `","chain":"` + borgGroup + `"`)}
	for _, e := range []string{"0", "1"} {
		qs = append(qs, q(`"org":"`+org+`","group":"`+borgGroup+`","epoch":"`+e+`"`))
	}
	for seq := range 3 {
		qs = append(qs, q(`"org":"`+org+`","group":"`+borgGroup+`","seq":"`+string(rune('0'+seq))+`"`))
	}
	snap := func(r *rig) string {
		var out []string
		for _, x := range qs {
			out = append(out, strings.Join(answered(t, r, "ls_borg", x), ","))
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
	if tally.Results["ok"] != 1 || tally.Objects["admitted"] != 7 {
		t.Fatalf("round: %+v", tally)
	}
	peer := a.Srv.URL
	for series, want := range map[string]string{
		`overlay_go_replay_rounds_total{peer="` + peer + `",result="ok"}`:                         "1",
		`overlay_go_replay_objects_total{kind="token",result="admitted",topic="` + v.Topic + `"}`: "3",
		`overlay_go_replay_objects_total{kind="grant",result="admitted",topic="` + v.Topic + `"}`: "2",
		`overlay_go_replay_objects_total{kind="wrap",result="admitted",topic="` + v.Topic + `"}`:  "2",
		`overlay_go_replay_gaps{peer="` + peer + `",topic="` + v.Topic + `"}`:                     "0",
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
	again := b.H.Syncer.ReplayRound(t.Context())
	if len(again.Objects) != 0 || again.Results["ok"] != 1 {
		t.Fatalf("a second round: %+v", again)
	}
}
