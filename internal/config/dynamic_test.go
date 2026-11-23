package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var testOpt = DynamicOptions{Keys: []string{"OVERLAY_TOPICS", "BSTORE_BUCKETS"}, Max: 3, MaxTTL: time.Hour}

func entry(id string, ttl time.Duration, kv ...string) DynamicEntry {
	now := time.Now().UTC()
	e := DynamicEntry{ID: id, Settings: map[string][]string{}, Updated: now, Expires: now.Add(ttl)}
	for i := 0; i+1 < len(kv); i += 2 {
		e.Settings[kv[i]] = append(e.Settings[kv[i]], kv[i+1])
	}
	return e
}

func TestDynamic(t *testing.T) {
	p := filepath.Join(t.TempDir(), "dynamic.json")
	d, err := OpenDynamic(p, testOpt)
	if err != nil {
		t.Fatal(err)
	}
	base := map[string]string{"OVERLAY_TOPICS": "tm_a", "BSTORE_BUCKETS": "b1"}
	get := func(k string) string { return base[k] }

	if _, err := d.Put(entry("site-1", time.Minute, "OVERLAY_TOPICS", "tm_bstore_s1", "OVERLAY_TOPICS", "tm_bstoreblob_s1", "BSTORE_BUCKETS", "s1")); err != nil {
		t.Fatal(err)
	}
	g := d.Layer(get)
	if g("OVERLAY_TOPICS") != "tm_a,tm_bstore_s1,tm_bstoreblob_s1" || g("BSTORE_BUCKETS") != "b1,s1" || g("OTHER") != "" {
		t.Fatalf("layer: %q %q", g("OVERLAY_TOPICS"), g("BSTORE_BUCKETS"))
	}
	if _, err := d.Put(entry("dup", time.Minute, "OVERLAY_TOPICS", "tm_a")); err != nil {
		t.Fatal(err)
	}
	if got := d.Layer(get)("OVERLAY_TOPICS"); got != "tm_a,tm_bstore_s1,tm_bstoreblob_s1" {
		t.Fatalf("an item the host lists is repeated: %q", got)
	}
	if d2, err := OpenDynamic(p, testOpt); err != nil || len(d2.List()) != 2 {
		t.Fatalf("reopen: %v", err)
	}
	// Refused: keys outside the host's list keys, items with commas, bad
	// ids, no lifetime or too long a one.
	for name, e := range map[string]DynamicEntry{
		"a key not listed": entry("x", time.Minute, "BSTORE_STATE_DIR", "/tmp/x"),
		"a host setting":   entry("x", time.Minute, "OVERLAY_PORT", "1"),
		"comma":            entry("x", time.Minute, "OVERLAY_TOPICS", "tm_a,tm_b"),
		"bad id":           entry("a/b", time.Minute, "OVERLAY_TOPICS", "tm_x"),
		"no setting":       entry("x", time.Minute),
		"no lifetime":      entry("x", 0, "OVERLAY_TOPICS", "tm_x"),
		"too long":         entry("x", 2*time.Hour, "OVERLAY_TOPICS", "tm_x"),
	} {
		if _, err := d.Put(e); err == nil {
			t.Errorf("%s: kept", name)
		}
	}
	// The count cap; a refresh of a kept id is always room.
	if _, err := d.Put(entry("third", time.Minute, "OVERLAY_TOPICS", "tm_3")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Put(entry("fourth", time.Minute, "OVERLAY_TOPICS", "tm_4")); err == nil || !strings.Contains(err.Error(), "at most 3") {
		t.Fatalf("over the cap: %v", err)
	}
	if _, err := d.Put(entry("third", time.Minute, "OVERLAY_TOPICS", "tm_3b")); err != nil {
		t.Fatalf("a refresh at the cap: %v", err)
	}
	// Undo puts the previous version back, unless the id changed since.
	e1 := entry("undo", time.Minute, "OVERLAY_TOPICS", "tm_u1")
	_, _ = d.Delete("dup")
	if _, err := d.Put(e1); err != nil {
		t.Fatal(err)
	}
	e2 := entry("undo", time.Minute, "OVERLAY_TOPICS", "tm_u2")
	e2.Updated = e1.Updated.Add(time.Millisecond)
	prev, err := d.Put(e2)
	if err != nil || prev == nil {
		t.Fatalf("replace: %v %v", prev, err)
	}
	if err := d.Undo(e2, prev); err != nil || !strings.Contains(d.Layer(get)("OVERLAY_TOPICS"), "tm_u1") {
		t.Fatalf("undo did not put the previous version back: %v %q", err, d.Layer(get)("OVERLAY_TOPICS"))
	}
	if err := d.Undo(e2, nil); err != nil || !strings.Contains(d.Layer(get)("OVERLAY_TOPICS"), "tm_u1") {
		t.Fatal("undo of a version no longer held changed something")
	}
	// Expiry.
	short := entry("short", time.Minute, "OVERLAY_TOPICS", "tm_short")
	_, _ = d.Delete("undo")
	if _, err := d.Put(short); err != nil {
		t.Fatal(err)
	}
	if gone, err := d.Expire(short.Expires); err != nil || len(gone) != 3 {
		t.Fatalf("expire: %v %v", gone, err)
	}
	// A file entry the bounds no longer allow is left out; a doubled id or
	// an unknown field is an error.
	if err := os.WriteFile(p, []byte(`{"entries":[{"id":"old","settings":{"GONE_KEY":["x"]},"expires":"2099-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if d3, err := OpenDynamic(p, testOpt); err != nil || len(d3.List()) != 0 {
		t.Fatalf("an entry out of bounds: %v", err)
	}
	if err := os.WriteFile(p, []byte(`{"entries":[],"extra":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDynamic(p, testOpt); err == nil {
		t.Fatal("an unknown field was read")
	}
	var none *Dynamic
	if g := none.Layer(get); g("OVERLAY_TOPICS") != "tm_a" || none.List() != nil {
		t.Fatal("nil Dynamic")
	}
}
