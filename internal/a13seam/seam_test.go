//go:build a13seam

package a13seam

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
)

// host is one overlay host in process, with the probe mounted.
type host struct {
	name string
	rig  *hostrig.Rig
	node *node
}

type harness struct {
	chain *chain
	run   string
	n     int
}

// opts: topics (the OVERLAY_TOPICS list), peers (OVERLAY_GASP_PEERS), and
// the probe's own settings by their A13_ names.
func (x *harness) host(t *testing.T, name string, opts map[string]string) *host {
	t.Helper()
	dir := t.TempDir()
	node := x.run + "-" + name
	set := map[string]string{
		"OVERLAY_TOPICS":            or(opts["topics"], POL+","+ENV),
		"OVERLAY_MODULES":           Name,
		"OVERLAY_STORE_INDEX":       "pebble://" + filepath.Join(dir, "index"),
		"OVERLAY_STORE_BLOBS":       "file://" + filepath.Join(dir, "blobs"),
		"OVERLAY_CHAIN_TRACKER_URL": x.chain.hdr.URL,
		"OVERLAY_CHAIN_NETWORK":     "all",
		"OVERLAY_GENESIS_HASH":      config.GenesisTest,
		"OVERLAY_SPV_FINALITY":      "ignore",
		"OVERLAY_STORE_WAL_SYNC_MS": "20",
		"OVERLAY_STORE_CACHE_MB":    "16",
		"OVERLAY_RECONCILE_DEPTH":   "150",
		"OVERLAY_GASP_ALLOW":        "127.0.0.0/8",
		"OVERLAY_GASP_PEERS":        opts["peers"],
		envNode:                     node,
	}
	for k, v := range opts {
		if strings.HasPrefix(k, "A13_") {
			set[k] = v
		}
	}
	get := func(k string) string { return set[k] }
	cfg, err := config.LoadFrom(get)
	if err != nil {
		t.Fatal(err)
	}
	r := &hostrig.Rig{T: t, Cfg: cfg, Getenv: get, Dir: dir}
	r.Start()
	t.Cleanup(r.Stop)
	h := &host{name: name, rig: r, node: nodeFor(node)}
	h.node.setURL(r.Srv.URL)
	return h
}

func (h *host) restart() {
	h.rig.Restart()
	h.node.setURL(h.rig.Srv.URL)
}

// submitted is the answer to one submit: the status, and which topics
// admitted at least one output.
type submitted struct {
	status   int
	admitted map[string]bool
}

var httpc = &http.Client{Timeout: 60 * time.Second}

// submit posts tx to topics; safe from any goroutine.
func (h *host) submit(t *testing.T, tx *transaction.Transaction, topics ...string) submitted {
	req, _ := http.NewRequest(http.MethodPost, h.rig.Srv.URL+"/submit", bytes.NewReader(beefOf(t, tx)))
	req.Header.Set("content-type", "application/octet-stream")
	req.Header.Set("x-topics", strings.Join(topics, ","))
	resp, err := httpc.Do(req)
	if err != nil {
		t.Error(err)
		return submitted{}
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	out := submitted{status: resp.StatusCode, admitted: map[string]bool{}}
	if resp.StatusCode == http.StatusOK {
		var steak map[string]struct {
			OutputsToAdmit []int `json:"outputsToAdmit"`
		}
		if err := json.Unmarshal(body, &steak); err != nil {
			t.Errorf("steak %s: %v", body, err)
		}
		for topic, ai := range steak {
			out.admitted[topic] = len(ai.OutputsToAdmit) > 0
		}
	}
	return out
}

// held is whether the host holds output vout of tx in topic.
func (h *host) held(t *testing.T, tx *transaction.Transaction, topic string) bool {
	t.Helper()
	op := transaction.Outpoint{Txid: *tx.TxID(), Index: 0}
	o, err := h.rig.H.Store.FindOutput(t.Context(), &op, &topic, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	return o != nil
}

func (h *host) records(tx *transaction.Transaction) []record {
	return h.node.recordsFor(tx.TxID().String())
}

// tally counts outcomes by name.
type tally map[string]int

func (c tally) add(k string, by int) { c[k] += by }
func (c tally) inc(k string)         { c[k]++ }

// seen counts what each path saw on the last decision in recs.
func (c tally) seen(prefix string, recs []record) {
	if len(recs) == 0 {
		c.inc(prefix + ".no-call")
		return
	}
	r := recs[len(recs)-1]
	vals := map[string]bool{}
	for _, p := range []string{"p1", "p2", "p3", "p4"} {
		c.inc(prefix + "." + p + "=" + r.Seen[p])
		vals[r.Seen[p]] = true
	}
	if len(vals) > 1 {
		c.inc(prefix + ".paths-disagree")
	}
}

func word(ok bool, yes, no string) string {
	if ok {
		return yes
	}
	return no
}

// ------------------------------------------------------------- scenarios

type scenario func(t *testing.T, x *harness) any

var scenarios = []struct {
	name string
	fn   scenario
}{
	{"sequential", sequential},
	{"concurrentPair", concurrentPair},
	{"concurrentBurst", concurrentBurst},
	{"sameTx", sameTx},
	{"outOfOrder", outOfOrder},
	{"restore", restore},
	{"restoreNoHook", restoreNoHook},
	{"spent", spent},
	{"evict", evict},
	{"gasp", gasp},
}

// sequential: A, then B once A's submit returned. The control.
func sequential(t *testing.T, x *harness) any {
	c := tally{}
	h := x.host(t, "seq", nil)
	for range x.n {
		r := recipient()
		p := x.chain.policyTx(t, r, "everyone")
		h.submit(t, p, POL)
		e := x.chain.envelopeTx(t, r, p)
		c.inc(word(h.submit(t, e, ENV).admitted[ENV], "admitted", "refused"))
		c.seen("seen", h.records(e))
	}
	return c
}

// concurrentPair: A and B submitted at the same moment, as two clients
// would.
func concurrentPair(t *testing.T, x *harness) any {
	c := tally{}
	h := x.host(t, "pair", nil)
	for range x.n {
		r := recipient()
		p := x.chain.policyTx(t, r, "everyone")
		e := x.chain.envelopeTx(t, r, p)
		var wg sync.WaitGroup
		var res submitted
		wg.Go(func() { h.submit(t, p, POL) })
		wg.Go(func() { res = h.submit(t, e, ENV) })
		wg.Wait()
		c.inc(word(res.admitted[ENV], "admitted", "refused"))
		c.seen("seen", h.records(e))
	}
	return c
}

// concurrentBurst: A with eight B's in flight, the B's spread over 0..20
// ms after A starts.
func concurrentBurst(t *testing.T, x *harness) any {
	c := tally{}
	h := x.host(t, "burst", nil)
	for range x.n {
		r := recipient()
		p := x.chain.policyTx(t, r, "everyone")
		es := make([]*transaction.Transaction, 8)
		for k := range es {
			es[k] = x.chain.envelopeTx(t, r, p)
		}
		res := make([]submitted, len(es))
		var wg sync.WaitGroup
		wg.Go(func() { h.submit(t, p, POL) })
		for k, e := range es {
			wg.Go(func() {
				time.Sleep(time.Duration(k) * 2500 * time.Microsecond)
				res[k] = h.submit(t, e, ENV)
			})
		}
		wg.Wait()
		admitted := 0
		for k, e := range es {
			if res[k].admitted[ENV] {
				admitted++
			} else {
				c.inc(fmt.Sprintf("refused-sent-at-%.1fms", float64(k)*2.5))
			}
			c.seen("seen", h.records(e))
		}
		c.add("envelopes", len(es))
		c.add("admitted", admitted)
		c.inc(fmt.Sprintf("trials-with-%d-of-8", admitted))
	}
	return c
}

// sameTx: A and B outputs in ONE transaction submitted to both topics,
// decided by p2 (the envelope cannot name its own txid); for a manager that
// refuses with a Refusal and one that admits nothing.
func sameTx(t *testing.T, x *harness) any {
	out := map[string]tally{}
	for _, style := range []string{"refuse", "empty"} {
		c := tally{}
		h := x.host(t, "same-"+style, map[string]string{envPath: "p2", envRefuse: style})
		for range x.n {
			tx := x.chain.combinedTx(t, recipient())
			res := h.submit(t, tx, POL, ENV)
			c.inc("status-" + strconv.Itoa(res.status))
			c.inc(word(res.admitted[POL], "policy-admitted", "policy-refused"))
			c.inc(word(res.admitted[ENV], "envelope-admitted", "envelope-refused"))
			c.inc(word(h.held(t, tx, POL), "policy-held", "policy-not-held"))
			c.seen("seen", h.records(tx))
		}
		out["refuse="+style] = c
	}
	return out
}

// outOfOrder: B arrives before A, then is resubmitted once A is held; for
// each way a manager can refuse on this host.
func outOfOrder(t *testing.T, x *harness) any {
	out := map[string]tally{}
	for _, style := range []string{"refuse", "defer", "error", "empty"} {
		c := tally{}
		h := x.host(t, "ooo-"+style, map[string]string{envRefuse: style})
		for range x.n {
			r := recipient()
			p := x.chain.policyTx(t, r, "everyone")
			e := x.chain.envelopeTx(t, r, p)
			first := h.submit(t, e, ENV)
			c.inc("first-status-" + strconv.Itoa(first.status))
			c.inc(word(first.admitted[ENV], "first-admitted", "first-refused"))
			h.submit(t, p, POL)
			retry := h.submit(t, e, ENV)
			c.inc("retry-status-" + strconv.Itoa(retry.status))
			c.inc(word(retry.admitted[ENV], "retry-admitted", "retry-refused"))
			c.inc(fmt.Sprintf("manager-calls-%d", len(h.records(e))))
			c.inc(word(h.held(t, e, ENV), "held-after-retry", "not-held-after-retry"))
		}
		out["refuse="+style] = c
	}
	return out
}

// restore: A admitted, the host restarted on its store, then B.
func restore(t *testing.T, x *harness) any {
	c := tally{}
	h := x.host(t, "restore", nil)
	per := max(1, (x.n+4)/5)
	for range 5 {
		type pr struct {
			r string
			p *transaction.Transaction
		}
		var ps []pr
		for range per {
			r := recipient()
			p := x.chain.policyTx(t, r, "everyone")
			h.submit(t, p, POL)
			ps = append(ps, pr{r, p})
		}
		h.restart()
		c.inc("restarts")
		for _, q := range ps {
			e := x.chain.envelopeTx(t, q.r, q.p)
			c.inc(word(h.submit(t, e, ENV).admitted[ENV], "admitted", "refused"))
			c.seen("seen", h.records(e))
		}
	}
	return c
}

// restoreNoHook: as restore, with a lookup that is not a Restorer, decided
// by p3 (the module's own index).
func restoreNoHook(t *testing.T, x *harness) any {
	c := tally{}
	h := x.host(t, "nohook", map[string]string{envRestore: "0", envPath: "p3"})
	for range x.n {
		r := recipient()
		p := x.chain.policyTx(t, r, "everyone")
		h.submit(t, p, POL)
		h.restart()
		e := x.chain.envelopeTx(t, r, p)
		c.inc(word(h.submit(t, e, ENV).admitted[ENV], "admitted", "refused"))
		c.seen("seen", h.records(e))
	}
	return c
}

// spent: A spent (replaced by a scope "none" policy) before B; and the
// race of the spend and B.
func spent(t *testing.T, x *harness) any {
	out := map[string]tally{}
	for _, retain := range []bool{false, true} {
		c := tally{}
		h := x.host(t, "spent-"+word(retain, "retain", "drop"), map[string]string{envRetain: word(retain, "1", "0")})
		for range x.n {
			r := recipient()
			p := x.chain.policyTx(t, r, "everyone")
			h.submit(t, p, POL)
			h.submit(t, x.chain.policySpend(t, r, p, "none"), POL)
			e := x.chain.envelopeTx(t, r, p)
			c.inc(word(h.submit(t, e, ENV).admitted[ENV], "after-spend-admitted", "after-spend-refused"))
			c.seen("after-spend-seen", h.records(e))

			r2 := recipient()
			p2 := x.chain.policyTx(t, r2, "everyone")
			h.submit(t, p2, POL)
			e2 := x.chain.envelopeTx(t, r2, p2)
			s2 := x.chain.policySpend(t, r2, p2, "none")
			var wg sync.WaitGroup
			var res submitted
			wg.Go(func() { h.submit(t, s2, POL) })
			wg.Go(func() { res = h.submit(t, e2, ENV) })
			wg.Wait()
			c.inc(word(res.admitted[ENV], "race-admitted", "race-refused"))
		}
		out[word(retain, "A retains spent", "A drops spent")] = c
	}
	return out
}

// evict: A dropped after B was admitted against it. The Go engine has no
// eviction; the one way an unspent row leaves this host is its module
// dropping it (DeleteOutput and DeleteAppliedTransaction, as bstore's
// retention does), so topic A's module drops it here.
func evict(t *testing.T, x *harness) any {
	c := tally{}
	h := x.host(t, "evict", nil)
	for range x.n {
		r := recipient()
		p := x.chain.policyTx(t, r, "everyone")
		h.submit(t, p, POL)
		e1 := x.chain.envelopeTx(t, r, p)
		c.inc(word(h.submit(t, e1, ENV).admitted[ENV], "before-drop-admitted", "before-drop-refused"))
		h.node.mu.Lock()
		drop := h.node.drop
		h.node.mu.Unlock()
		if err := drop(t.Context(), transaction.Outpoint{Txid: *p.TxID(), Index: 0}); err != nil {
			t.Fatal(err)
		}
		e2 := x.chain.envelopeTx(t, r, p)
		c.inc(word(h.submit(t, e2, ENV).admitted[ENV], "after-drop-admitted", "after-drop-refused"))
		c.seen("after-drop-seen", h.records(e2))
		c.inc(word(h.held(t, e1, ENV), "earlier-envelope-still-held", "earlier-envelope-gone"))
		c.inc(word(h.submit(t, p, POL).admitted[POL], "policy-resubmit-readmitted", "policy-resubmit-not-readmitted"))
	}
	return c
}

// gasp: host "src" admits envelopes against live policies, and some whose
// policy is spent afterwards; fresh hosts catch up from it through the
// host's GASP syncer, two passes each: a pull of each topic in a set
// order, or the host's own round (every topic of a peer pulled at once).
// For two refusal styles: a Refusal, which catch-up takes as decided, and
// a Deferral, which it asks again.
func gasp(t *testing.T, x *harness) any {
	out := map[string]tally{}
	src := x.host(t, "gsrc", nil)
	var live, spentAfter []*transaction.Transaction
	for range x.n {
		r := recipient()
		p := x.chain.policyTx(t, r, "everyone")
		src.submit(t, p, POL)
		e := x.chain.envelopeTx(t, r, p)
		if !src.submit(t, e, ENV).admitted[ENV] {
			t.Fatal("the source did not admit a live envelope")
		}
		live = append(live, e)
		r2 := recipient()
		p2 := x.chain.policyTx(t, r2, "everyone")
		src.submit(t, p2, POL)
		e2 := x.chain.envelopeTx(t, r2, p2)
		if !src.submit(t, e2, ENV).admitted[ENV] {
			t.Fatal("the source did not admit an envelope")
		}
		src.submit(t, x.chain.policySpend(t, r2, p2, "none"), POL)
		spentAfter = append(spentAfter, e2)
	}
	const peers = 3
	for _, style := range []string{"refuse", "defer"} {
		for _, mode := range []string{"A,B", "B,A", "round"} {
			c := tally{}
			for k := range peers {
				order := []string{POL, ENV}
				if mode == "B,A" {
					order = []string{ENV, POL}
				}
				dst := x.host(t, fmt.Sprintf("gdst-%s-%s-%d", style, strings.ReplaceAll(mode, ",", ""), k),
					map[string]string{"topics": strings.Join(order, ","), "peers": src.rig.Srv.URL, envRefuse: style})
				syncer := dst.rig.H.Syncer
				for pass := 1; pass <= 2; pass++ {
					pre := fmt.Sprintf("pass%d", pass)
					if mode == "round" {
						tl := syncer.Round(t.Context())
						for o, n := range tl.Objects {
							c.add(pre+"-objects-"+o, n)
						}
					} else {
						for _, topic := range order {
							tl := syncer.Pull(t.Context(), topic, src.rig.Srv.URL)
							for o, n := range tl.Objects {
								c.add(pre+"-"+short(topic)+"-objects-"+o, n)
							}
						}
					}
					liveHeld, spentHeld := 0, 0
					for _, e := range live {
						if dst.held(t, e, ENV) {
							liveHeld++
						}
					}
					for _, e := range spentAfter {
						if dst.held(t, e, ENV) {
							spentHeld++
						}
					}
					c.add(pre+"-live-envelopes-held", liveHeld)
					c.add(pre+"-spent-policy-envelopes-held", spentHeld)
				}
				c.add("source-envelopes-live", len(live))
				c.add("source-envelopes-spent-policy", len(spentAfter))
				for _, e := range live {
					recs := dst.records(e)
					c.inc(fmt.Sprintf("live-manager-calls-%d", len(recs)))
					if len(recs) > 0 {
						c.seen("live-first-call-seen", recs[:1])
					}
				}
				dst.rig.Stop()
			}
			out[fmt.Sprintf("refuse=%s order %s (x%d fresh peers)", style, mode, peers)] = c
		}
	}
	return out
}

func short(topic string) string {
	if topic == POL {
		return "A"
	}
	return "B"
}

// ------------------------------------------------------------------ main

func TestA13Seam(t *testing.T) {
	// The engine logs every refusal at ERROR on the default logger.
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	n := 50
	if v := os.Getenv("A13_TRIALS"); v != "" {
		var err error
		if n, err = strconv.Atoi(v); err != nil || n < 1 {
			t.Fatalf("A13_TRIALS %q", v)
		}
	}
	only := map[string]bool{}
	for _, s := range strings.Split(os.Getenv("A13_ONLY"), ",") {
		if s = strings.TrimSpace(s); s != "" {
			only[s] = true
		}
	}
	x := &harness{chain: newChain(t), run: randHex(3), n: n}
	results := map[string]any{
		"backend": "overlay-engine host in process (internal/hostrig): pebble store, SPV, HTTP routes, GASP syncer",
		"engine":  "go-overlay-services " + depVersion("github.com/bsv-blockchain/go-overlay-services"),
		"sdk":     "go-sdk " + depVersion("github.com/bsv-blockchain/go-sdk"),
		"trials":  n,
		"run":     x.run,
		"started": time.Now().UTC().Format(time.RFC3339),
	}
	got := map[string]any{}
	for _, s := range scenarios {
		if len(only) > 0 && !only[s.name] {
			continue
		}
		t.Run(s.name, func(t *testing.T) {
			t0 := time.Now()
			got[s.name] = s.fn(t, x)
			b, _ := json.MarshalIndent(got[s.name], "", " ")
			t.Logf("%s (%.1fs)\n%s", s.name, time.Since(t0).Seconds(), b)
		})
	}
	results["scenarios"] = got
	results["finished"] = time.Now().UTC().Format(time.RFC3339)
	if out := os.Getenv("A13_OUT"); out != "" {
		b, err := json.MarshalIndent(results, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(out, append(b, '\n'), 0o644); err != nil { //nolint:gosec // a results file
			t.Fatal(err)
		}
	}
}

func depVersion(path string) string {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path == path {
				if d.Replace != nil {
					return d.Replace.Version
				}
				return d.Version
			}
		}
	}
	return "unknown"
}
