package hostevidence

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// withdraw -yes retires the sheets first: the unused stamps of a sheet come
// back into the pool at once, and the used ones are reported waiting with
// the time they free. /hostEvidence and the gauges show the reclaim.
func TestWithdrawReclaims(t *testing.T) {
	r := newRig(t)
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
