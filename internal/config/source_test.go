package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSourceRereadsTheFile(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "host.env")
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("# comment\nOVERLAY_TOPICS=tm_a\nexport BLOGS_STREAMS=\"s_1=open\"\nGONE=x\n\n")
	t.Setenv("OVERLAY_ENV_FILE", p)
	t.Setenv("GONE", "from-the-unit")
	t.Setenv("ONLY_ENV", "kept")
	src, get, err := NewSource()
	if err != nil {
		t.Fatal(err)
	}
	if get("OVERLAY_TOPICS") != "tm_a" || get("BLOGS_STREAMS") != "s_1=open" || get("GONE") != "x" || get("ONLY_ENV") != "kept" {
		t.Fatalf("start: %q %q %q %q", get("OVERLAY_TOPICS"), get("BLOGS_STREAMS"), get("GONE"), get("ONLY_ENV"))
	}
	write("OVERLAY_TOPICS='tm_a,tm_b'\n")
	get, err = src.Read()
	if err != nil {
		t.Fatal(err)
	}
	// A line removed is a setting removed, though the unit's environment
	// still holds the value it started with.
	if get("OVERLAY_TOPICS") != "tm_a,tm_b" || get("GONE") != "" || get("BLOGS_STREAMS") != "" || get("ONLY_ENV") != "kept" {
		t.Fatalf("reread: %q %q %q %q", get("OVERLAY_TOPICS"), get("GONE"), get("BLOGS_STREAMS"), get("ONLY_ENV"))
	}
	write("NOT A SETTING\n")
	if _, err := src.Read(); err == nil {
		t.Fatal("a malformed line was read")
	}
}

func TestSourceWithoutAFile(t *testing.T) {
	t.Setenv("OVERLAY_ENV_FILE", "")
	t.Setenv("ONLY_ENV", "v")
	src, get, err := NewSource()
	if err != nil || get("ONLY_ENV") != "v" || src.File() != "" {
		t.Fatalf("%v %q", err, get("ONLY_ENV"))
	}
}
