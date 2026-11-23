package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDynamic(t *testing.T) {
	p := filepath.Join(t.TempDir(), "dynamic.json")
	d, err := OpenDynamic(p)
	if err != nil {
		t.Fatal(err)
	}
	base := map[string]string{"OVERLAY_TOPICS": "tm_a", "BSTORE_BUCKETS": "b1"}
	get := func(k string) string { return base[k] }

	if err := d.Put(DynamicEntry{ID: "site-1", Settings: map[string][]string{
		"OVERLAY_TOPICS": {"tm_bstore_s1", "tm_bstoreblob_s1"}, "BSTORE_BUCKETS": {"s1"},
	}}); err != nil {
		t.Fatal(err)
	}
	g := d.Layer(get)
	if g("OVERLAY_TOPICS") != "tm_a,tm_bstore_s1,tm_bstoreblob_s1" || g("BSTORE_BUCKETS") != "b1,s1" || g("OTHER") != "" {
		t.Fatalf("layer: %q %q", g("OVERLAY_TOPICS"), g("BSTORE_BUCKETS"))
	}
	// An item the host already lists is not repeated.
	if err := d.Put(DynamicEntry{ID: "dup", Settings: map[string][]string{"OVERLAY_TOPICS": {"tm_a"}}}); err != nil {
		t.Fatal(err)
	}
	if got := d.Layer(get)("OVERLAY_TOPICS"); got != "tm_a,tm_bstore_s1,tm_bstoreblob_s1" {
		t.Fatalf("repeat: %q", got)
	}
	// It survives a reopen.
	d2, err := OpenDynamic(p)
	if err != nil || len(d2.List()) != 2 {
		t.Fatalf("reopen: %v %d", err, len(d2.List()))
	}
	// Refused: the host's own settings, items with commas, bad ids.
	for name, e := range map[string]DynamicEntry{
		"store":      {ID: "x", Settings: map[string][]string{"OVERLAY_STORE_INDEX": {"pebble:///tmp/x"}}},
		"port":       {ID: "x", Settings: map[string][]string{"OVERLAY_PORT": {"1"}}},
		"comma":      {ID: "x", Settings: map[string][]string{"OVERLAY_TOPICS": {"tm_a,tm_b"}}},
		"empty item": {ID: "x", Settings: map[string][]string{"OVERLAY_TOPICS": {""}}},
		"bad id":     {ID: "a/b", Settings: map[string][]string{"OVERLAY_TOPICS": {"tm_x"}}},
		"no setting": {ID: "x"},
		"gomemlimit": {ID: "x", Settings: map[string][]string{"GOMEMLIMIT": {"1GiB"}}},
	} {
		if err := d.Put(e); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// Expiry removes what ran out, and only that.
	now := time.Now()
	if err := d.Put(DynamicEntry{ID: "short", Settings: map[string][]string{"OVERLAY_TOPICS": {"tm_short"}}, Expires: now.Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}
	gone, err := d.Expire(now)
	if err != nil || len(gone) != 1 || gone[0] != "short" {
		t.Fatalf("expire: %v %v", gone, err)
	}
	if strings.Contains(d.Layer(get)("OVERLAY_TOPICS"), "tm_short") {
		t.Fatal("an expired entry is still laid over")
	}
	if ok, err := d.Delete("site-1"); !ok || err != nil {
		t.Fatalf("delete: %v %v", ok, err)
	}
	if d.Layer(get)("BSTORE_BUCKETS") != "b1" {
		t.Fatal("a deleted entry is still laid over")
	}
	// No file: no dynamic topics, and every method takes the nil.
	var none *Dynamic
	if g := none.Layer(get); g("OVERLAY_TOPICS") != "tm_a" || none.List() != nil {
		t.Fatal("nil Dynamic")
	}
	if err := none.Put(DynamicEntry{ID: "x"}); err == nil {
		t.Fatal("nil Dynamic took a Put")
	}
}
