package hostevidence

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// reclaimSats is the stamp value these tests mint at: at the 1 sat default
// the stamps hold less than the reclaim fee and are left on the chain.
const reclaimSats = 100

// withdraw -yes retires the sheets first: the unused stamps of a sheet come
// back into the pool at once, and the used ones are reported waiting with
// the time they free. /hostEvidence and the gauges show the reclaim.
func TestWithdrawReclaims(t *testing.T) {
	r := newRig(t)
	r.s.Sats = reclaimSats
	r.funded(t)
	svc, _ := openService(t, r)
	svc.SetTopics([]string{"tm_a", "tm_b"})
	svc.host.Step(context.Background())
	a := svc.Answer()
	if len(a.Topics) != 2 || a.Reclaim == nil || a.Reclaim.WaitingSats != 0 || a.Reclaim.ReclaimedSats != 0 || a.Reclaim.InFlight {
		t.Fatalf("running: %+v", a.Reclaim)
	}
	raw, _ := json.Marshal(a)
	if !strings.Contains(string(raw), `"reclaim":{"inFlight":false`) {
		t.Fatalf("answer: %s", raw)
	}
	svc.Close()

	newFakeWallet(t, r)
	before := r.balance(t)
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	rc, err := reclaimStatus(r.s.Home)
	if err != nil {
		t.Fatal(err)
	}
	if rc.ReclaimedSats == 0 || rc.InFlight || rc.WaitingSats == 0 || rc.NextFree == nil || rc.AbandonedSats != 0 {
		t.Fatalf("after withdraw: %+v\n%s", rc, out.String())
	}
	o := out.String()
	for _, want := range []string{"sheets of host stamps retired: 1", "stamps reclaimed into the pool:", "come back after " + rc.NextFree.UTC().Format(time.RFC3339), "run withdraw again then", "paid 1000 sat"} {
		if !strings.Contains(o, want) {
			t.Fatalf("output lacks %q:\n%s", want, o)
		}
	}
	// The reclaimed unused stamps are in the pool: it is up by them, less
	// the payment and two fees.
	if after := r.balance(t); after+1000+2000 < before+rc.ReclaimedSats || after > before+rc.ReclaimedSats-1000 {
		t.Fatalf("pool %d -> %d, reclaimed %d waiting %d", before, after, rc.ReclaimedSats, rc.WaitingSats)
	}
	// Before the free time, a second withdraw takes nothing more and says
	// the same wait.
	out.Reset()
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("again: exit %d: %s%s", got, out.String(), errb.String())
	}
	if !strings.Contains(out.String(), "come back after "+rc.NextFree.UTC().Format(time.RFC3339)) || strings.Contains(out.String(), "stamps reclaimed") {
		t.Fatalf("again:\n%s", out.String())
	}

	svc, _ = openService(t, r)
	a = svc.Answer()
	if a.Reclaim == nil || a.Reclaim.WaitingSats != rc.WaitingSats || a.Reclaim.ReclaimedSats != rc.ReclaimedSats || a.Reclaim.NextFree == nil {
		t.Fatalf("hostEvidence: %+v", a.Reclaim)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(svc.Collector("t"))
	if n, err := testutil.GatherAndCount(reg, "t_hoststamp_reclaim_sats", "t_hoststamp_reclaims_in_flight"); err != nil || n != 5 {
		t.Fatalf("gauges %d %v", n, err)
	}
}

// withdraw without -yes retires nothing.
func TestWithdrawPreviewKeepsSheets(t *testing.T) {
	r := newRig(t)
	r.s.Sats = reclaimSats
	r.funded(t)
	svc, _ := openService(t, r)
	svc.SetTopics([]string{"tm_a"})
	svc.host.Step(context.Background())
	svc.Close()
	newFakeWallet(t, r)
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	rc, _ := reclaimStatus(r.s.Home)
	if rc.WaitingSats != 0 || rc.ReclaimedSats != 0 || !strings.Contains(out.String(), "with -yes every sheet") {
		t.Fatalf("%+v\n%s", rc, out.String())
	}
}

// A reclaim not mined within -wait is reported in flight, the payment is
// made from the pool alone, and a later withdraw takes the reclaim in once
// it has mined.
func TestWithdrawReclaimInFlight(t *testing.T) {
	r := newRig(t)
	r.s.Sats = reclaimSats
	r.funded(t)
	svc, _ := openService(t, r)
	svc.SetTopics([]string{"tm_a"})
	svc.host.Step(context.Background())
	svc.Close()
	newFakeWallet(t, r)
	// Only the reclaim, of many stamps, is held.
	r.chain.SetHoldIf(func(tx *transaction.Transaction) bool { return len(tx.Inputs) > 2 })
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-wait", "1s", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	o := out.String()
	if !strings.Contains(o, "is sent and not yet mined") || !strings.Contains(o, "run withdraw again once it has mined") || strings.Contains(o, "stamps reclaimed into the pool") || !strings.Contains(o, "paid 1000 sat") {
		t.Fatalf("output:\n%s", o)
	}
	rc, _ := reclaimStatus(r.s.Home)
	if !rc.InFlight || rc.InFlightSats == 0 || rc.ReclaimedSats != 0 {
		t.Fatalf("%+v", rc)
	}
	r.chain.SetHoldIf(nil)
	r.chain.Mine()
	out.Reset()
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("again: exit %d: %s%s", got, out.String(), errb.String())
	}
	if rc, _ = reclaimStatus(r.s.Home); rc.InFlight || rc.ReclaimedSats == 0 || !strings.Contains(out.String(), "stamps reclaimed into the pool") {
		t.Fatalf("again: %+v\n%s", rc, out.String())
	}
}

// The reader of hoststamp's record finds every field it reads in a record
// the real hoststamp wrote: a layout change in bcommon fails here.
func TestReclaimStatusLayout(t *testing.T) {
	r := newRig(t)
	r.s.Sats = reclaimSats
	r.funded(t)
	svc, _ := openService(t, r)
	svc.SetTopics([]string{"tm_a"})
	svc.host.Step(context.Background())
	svc.Close()
	newFakeWallet(t, r)
	r.chain.SetHoldIf(func(tx *transaction.Transaction) bool { return len(tx.Inputs) > 2 })
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-wait", "1s", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	raw, err := os.ReadFile(filepath.Join(r.s.Home, stateFile))
	if err != nil {
		t.Fatal(err)
	}
	var st stampState
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	sheets := st.Trees
	if st.Cur != nil {
		sheets = append(sheets, *st.Cur)
	}
	if len(sheets) == 0 || sheets[0].Txid == "" || sheets[0].Count == 0 || sheets[0].Next == 0 || sheets[0].Sats == 0 {
		t.Fatalf("sheets: %+v", sheets)
	}
	if len(st.Retired) == 0 || len(st.FreeAt) == 0 || st.Reclaim == nil || st.Reclaim.Sats == 0 || len(st.Reclaim.Parts) == 0 || st.Reclaim.Parts[0].Sheet == "" || st.Reclaim.Parts[0].Part == 0 {
		t.Fatalf("record: %s", raw)
	}
	// Reclaimed, once the reclaim mines.
	r.chain.SetHoldIf(nil)
	r.chain.Mine()
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("again: exit %d: %s%s", got, out.String(), errb.String())
	}
	raw, _ = os.ReadFile(filepath.Join(r.s.Home, stateFile))
	st = stampState{}
	if err := json.Unmarshal(raw, &st); err != nil || len(st.Reclaimed) == 0 {
		t.Fatalf("reclaimed: %s %v", raw, err)
	}
	// Excluded and Abandoned: their keys are in bcommon's record type.
	for _, k := range []string{"excluded", "abandoned"} {
		if !strings.Contains(hoststampStateSource(t), "`json:\""+k+",omitempty\"`") {
			t.Fatalf("bcommon's state has no %q", k)
		}
	}
}

// hoststampStateSource is bcommon's hoststamp/state.go, of the version
// this module builds with.
func hoststampStateSource(t *testing.T) string {
	t.Helper()
	dir, err := exec.Command("go", "list", "-f", "{{.Dir}}", "github.com/lightwebinc/bcommon/hoststamp").Output()
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(dir)), "state.go")) //nolint:gosec // test
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A reclaim's txid, mined and taken into the pool by RetireAll, is
// "already" for fund -txid: its coin is not added twice.
func TestFundReclaimTxidAddsNothing(t *testing.T) {
	r := newRig(t)
	r.s.Sats = reclaimSats
	r.funded(t)
	svc, _ := openService(t, r)
	svc.SetTopics([]string{"tm_a"})
	svc.host.Step(context.Background())
	svc.Close()
	h, _, err := r.s.open(false)
	if err != nil {
		t.Fatal(err)
	}
	l, err := r.s.legs(func(string, ...any) {})
	if err != nil {
		t.Fatal(err)
	}
	host, err := newHost(r.s, h, l, r.chain.Height, time.Second, quiet())
	if err != nil {
		t.Fatal(err)
	}
	ret, err := host.RetireAll(context.Background())
	h.unlock()
	if err != nil || len(ret.Reclaims) != 1 {
		t.Fatalf("%+v %v", ret, err)
	}
	if sheets, _, err := inFlight(r.s.Home); err != nil || !sheets[ret.Reclaims[0]] {
		t.Fatalf("the taken reclaim is not \"already\": %v", err)
	}
	before := r.balance(t)
	var out, errb bytes.Buffer
	if got := Main("fund", []string{"-txid", ret.Reclaims[0]}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("fund: exit %d: %s%s", got, out.String(), errb.String())
	}
	if after := r.balance(t); after != before {
		t.Fatalf("fund -txid of the reclaim: pool %d -> %d\n%s", before, after, out.String())
	}
}

// The reclaim in flight is "already" too.
func TestInFlightNamesReclaim(t *testing.T) {
	r := newRig(t)
	r.s.Sats = reclaimSats
	r.funded(t)
	svc, _ := openService(t, r)
	svc.SetTopics([]string{"tm_a"})
	svc.host.Step(context.Background())
	svc.Close()
	newFakeWallet(t, r)
	var held string
	r.chain.SetHoldIf(func(tx *transaction.Transaction) bool {
		if len(tx.Inputs) > 2 {
			held = tx.TxID().String()
			return true
		}
		return false
	})
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000", "-wait", "1s", "-yes"}, r.env(), &out, &errb); got != 0 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	sheets, _, err := inFlight(r.s.Home)
	if err != nil || held == "" || !sheets[held] {
		t.Fatalf("in flight %q not named: %v %v", held, sheets, err)
	}
}

// A withdrawal that cannot be paid retires nothing.
func TestWithdrawFailsBeforeRetiring(t *testing.T) {
	r := newRig(t)
	r.s.Sats = reclaimSats
	r.funded(t)
	svc, _ := openService(t, r)
	svc.SetTopics([]string{"tm_a"})
	svc.host.Step(context.Background())
	svc.Close()
	newFakeWallet(t, r)
	var out, errb bytes.Buffer
	if got := Main("withdraw", []string{"-wallet", "json+http://127.0.0.1:3321", "-sats", "1000000000000", "-yes"}, r.env(), &out, &errb); got != 1 {
		t.Fatalf("exit %d: %s%s", got, out.String(), errb.String())
	}
	raw, _ := os.ReadFile(filepath.Join(r.s.Home, stateFile))
	var st stampState
	if err := json.Unmarshal(raw, &st); err != nil || len(st.Retired) != 0 || st.Reclaim != nil || strings.Contains(out.String(), "retired") {
		t.Fatalf("retired: %s %v\n%s", raw, err, out.String())
	}
}

// An interrupt while the payment is awaited keeps the notice, and
// -redeliver hands it over once it has mined.
func TestWithdrawInterruptedAwait(t *testing.T) {
	r := newRig(t)
	r.s.Sats = reclaimSats
	r.funded(t)
	w := newFakeWallet(t, r)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.chain.SetHoldIf(func(*transaction.Transaction) bool {
		time.AfterFunc(300*time.Millisecond, cancel)
		return true
	})
	var out bytes.Buffer
	s, err := Load(r.env())
	if err != nil {
		t.Fatal(err)
	}
	_ = withdraw(ctx, s, "json+http://127.0.0.1:3321", 1000, true, time.Second, "", &out)
	ns := readNotices(t, r.s.Home)
	if len(ns) != 1 || ctx.Err() == nil {
		t.Fatalf("notices %+v ctx %v\n%s", ns, ctx.Err(), out.String())
	}
	r.chain.SetHoldIf(nil)
	r.chain.Mine()
	var o2, errb bytes.Buffer
	if got := Main("withdraw", []string{"-redeliver", ns[0].Txid}, r.env(), &o2, &errb); got != 0 {
		t.Fatalf("redeliver: exit %d: %s%s", got, o2.String(), errb.String())
	}
	if !r.chain.Mined(ns[0].Txid) || len(w.taken) < 1 {
		t.Fatalf("mined %v taken %d", r.chain.Mined(ns[0].Txid), len(w.taken))
	}
}
