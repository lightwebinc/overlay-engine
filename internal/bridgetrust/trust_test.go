package bridgetrust

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

var key = bytes.Repeat([]byte{0x5a}, 32)

func TestCheck(t *testing.T) {
	body := []byte("the object bytes")
	good := spv.Marker(key, body)
	tr := New(key)
	for _, c := range []struct {
		name   string
		trust  *Trust
		remote string
		values []string
		body   []byte
		want   Result
	}{
		{"v4 loopback", tr, "127.0.0.1:40000", []string{good}, body, Accepted},
		{"other v4 loopback", tr, "127.8.9.10:40000", []string{good}, body, Accepted},
		{"v6 loopback", tr, "[::1]:40000", []string{good}, body, Accepted},
		{"v4-mapped loopback", tr, "[::ffff:127.0.0.1]:40000", []string{good}, body, Accepted},
		{"remote v4", tr, "192.0.2.10:40000", []string{good}, body, NotLoopback},
		{"remote v6", tr, "[2001:db8::1]:40000", []string{good}, body, NotLoopback},
		{"no port", tr, "127.0.0.1", []string{good}, body, NotLoopback},
		{"another body", tr, "127.0.0.1:1", []string{good}, []byte("other bytes"), BadMAC},
		{"another key", tr, "127.0.0.1:1", []string{spv.Marker(bytes.Repeat([]byte{7}, 32), body)}, body, BadMAC},
		{"sent twice", tr, "127.0.0.1:1", []string{good, good}, body, BadMAC},
		{"empty", tr, "127.0.0.1:1", []string{""}, body, BadMAC},
		{"not hex", tr, "127.0.0.1:1", []string{"v1=zz"}, body, BadMAC},
		{"other version", tr, "127.0.0.1:1", []string{"v2=" + good[3:]}, body, BadMAC},
		{"trust off", nil, "127.0.0.1:1", []string{good}, body, Disabled},
		{"short key", New([]byte("short")), "127.0.0.1:1", []string{spv.Marker([]byte("short"), body)}, body, Disabled},
	} {
		if got := c.trust.Check(c.remote, c.values, c.body); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}

// The marker this host checks is the bridge's (pkg/spv TestMarkerVector).
func TestMarkerVector(t *testing.T) {
	k := bytes.Repeat([]byte{0x42}, 32)
	body := []byte{0x01, 0x00, 0xbe, 0xef}
	if got := New(k).Check("127.0.0.1:1", []string{spv.Marker(k, body)}, body); got != Accepted {
		t.Fatal(got)
	}
}

func TestLoad(t *testing.T) {
	if tr, err := Load(false, ""); tr != nil || err != nil {
		t.Fatalf("trust off: %v %v", tr, err)
	}
	if _, err := Load(true, ""); err == nil {
		t.Fatal("trust on without a key file")
	}
	dir := t.TempDir()
	write := func(name string, b []byte, mode os.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if _, err := Load(true, filepath.Join(dir, "missing")); err == nil {
		t.Fatal("missing key file")
	}
	if _, err := Load(true, write("open.key", []byte("ab12cd34ab12cd34ab12cd34ab12cd34ab12"), 0o644)); err == nil {
		t.Fatal("a group- or world-readable key")
	}
	if _, err := Load(true, write("short.key", []byte("abc"), 0o600)); err == nil {
		t.Fatal("a short key")
	}
	tr, err := Load(true, write("good.key", []byte("ab12cd34ab12cd34ab12cd34ab12cd34ab12\n"), 0o600))
	if err != nil || !tr.Enabled() {
		t.Fatalf("good key: %v", err)
	}
}

// The metric's preset labels are this package's results.
func TestResultsAreTheMetricLabels(t *testing.T) {
	if len(Results) != len(metrics.BridgeMarkerResults) {
		t.Fatalf("%v vs %v", Results, metrics.BridgeMarkerResults)
	}
	for i, r := range Results {
		if string(r) != metrics.BridgeMarkerResults[i] {
			t.Fatalf("%v vs %v", Results, metrics.BridgeMarkerResults)
		}
	}
}
