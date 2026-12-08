package integration

import (
	"strconv"
	"testing"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// TestAppliedCheckedOncePerTopic: the pipeline (counting duplicates) and the
// engine (deciding them) ask the same applied question under the same topic
// lock; one submission reads the index once per topic, on a fresh object and
// on a duplicate alike, and the answers still count the duplicate.
func TestAppliedCheckedOncePerTopic(t *testing.T) {
	f := testutil.NewFixture(t, 0x73)
	r := newRig(t, f)
	reads := func() float64 {
		v, err := strconv.ParseFloat(metric(t, r, `overlay_go_store_op_seconds_count{op="applied_exists"}`), 64)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	beef := testutil.BEEF(t, f.Spend(t, 0))
	before := reads()
	if code, body := r.Submit("tm_a,tm_b", beef); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if got := reads() - before; got != 2 {
		t.Fatalf("a fresh object on two topics read the applied record %v times, want 2", got)
	}
	before = reads()
	if code, body := r.Submit("tm_a,tm_b", beef); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if got := reads() - before; got != 2 {
		t.Fatalf("a duplicate on two topics read the applied record %v times, want 2", got)
	}
	if got := metric(t, r, `overlay_go_duplicates_total{topic="tm_a"}`); got != "1" {
		t.Fatalf("duplicates on tm_a: %s", got)
	}
}
