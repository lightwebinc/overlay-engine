package config

import (
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/overlay-bridge/pkg/spv"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func base() map[string]string {
	return map[string]string{
		"OVERLAY_TOPICS":            "tm_a, tm_b",
		"OVERLAY_STORE_INDEX":       "pebble:///scratch/overlay-engine/index",
		"OVERLAY_STORE_BLOBS":       "file:///scratch/overlay-engine/blobs",
		"OVERLAY_CHAIN_TRACKER_URL": "http://127.0.0.1:9178",
	}
}

func TestDefaults(t *testing.T) {
	c, err := load(env(base()))
	if err != nil {
		t.Fatal(err)
	}
	if c.Port != 8280 || c.Listen != "0.0.0.0" {
		t.Fatalf("defaults: %+v", c)
	}
	if strings.Join(c.Topics, ",") != "tm_a,tm_b" || strings.Join(c.Modules, ",") != "anytx" {
		t.Fatalf("lists: %v %v", c.Topics, c.Modules)
	}
	if c.WALSync != 100*time.Millisecond || c.BlobFsync || c.StoreCacheMB != 256 || c.RetentionBlocks != 0 || c.RetentionEvery != time.Hour || c.BackupDir != "" {
		t.Fatalf("store: %+v", c)
	}
	if c.Network != spv.NetworkMain || c.GenesisHash != GenesisMain || c.Finality != spv.FinalityIgnore {
		t.Fatalf("chain: %s %s %s", c.Network, c.GenesisHash, c.Finality)
	}
	if c.VerifyTimeout != 5*time.Second || c.ReconcileDepth != 10 || c.ReconcileEvery != 30*time.Second || c.MinFeeSatPerKB != 0 {
		t.Fatalf("numbers: %+v", c)
	}
	if c.TrustBridgeVerify || c.BridgeMarkerKeyFile != "" {
		t.Fatalf("bridge trust is off by default: %v %q", c.TrustBridgeVerify, c.BridgeMarkerKeyFile)
	}
	if c.SigVerifier != "decred" {
		t.Fatalf("verifier %q, want decred", c.SigVerifier)
	}
}

func TestBridgeTrust(t *testing.T) {
	m := base()
	m["OVERLAY_TRUST_BRIDGE_VERIFY"] = "true"
	m["OVERLAY_BRIDGE_MARKER_KEY_FILE"] = "/etc/overlay-engine/bridge-marker.key"
	c, err := load(env(m))
	if err != nil || !c.TrustBridgeVerify || c.BridgeMarkerKeyFile != "/etc/overlay-engine/bridge-marker.key" {
		t.Fatalf("%+v %v", c, err)
	}
}

func TestRefusals(t *testing.T) {
	cases := map[string]map[string]string{
		"no topics":       {"OVERLAY_TOPICS": ""},
		"empty topic":     {"OVERLAY_TOPICS": "tm_a,,tm_b"},
		"repeated topic":  {"OVERLAY_TOPICS": "tm_a,tm_a"},
		"no index":        {"OVERLAY_STORE_INDEX": ""},
		"relative index":  {"OVERLAY_STORE_INDEX": "pebble://relative/dir"},
		"mongo index":     {"OVERLAY_STORE_INDEX": "mongodb://127.0.0.1:27018/overlay"},
		"no blobs":        {"OVERLAY_STORE_BLOBS": ""},
		"bad blob scheme": {"OVERLAY_STORE_BLOBS": "pebble:///x"},
		"bad wal sync":    {"OVERLAY_STORE_WAL_SYNC_MS": "-5"},
		"bad fsync":       {"OVERLAY_STORE_BLOB_FSYNC": "maybe"},
		"relative backup": {"OVERLAY_STORE_BACKUP_DIR": "backups"},
		"bad tracker":     {"OVERLAY_CHAIN_TRACKER_URL": "woc:main"},
		"bad port":        {"OVERLAY_PORT": "99999"},
		"bad network":     {"OVERLAY_CHAIN_NETWORK": "regtest"},
		"all, no genesis": {"OVERLAY_CHAIN_NETWORK": "all"},
		"bad genesis":     {"OVERLAY_GENESIS_HASH": "xyz"},
		"bad finality":    {"OVERLAY_SPV_FINALITY": "maybe"},
		"bad depth":       {"OVERLAY_RECONCILE_DEPTH": "-1"},
		"pprof, any host": {"OVERLAY_PPROF_LISTEN": "0.0.0.0:6060"},
		"pprof, LAN host": {"OVERLAY_PPROF_LISTEN": "192.0.2.1:6060"},
		"pprof, no host":  {"OVERLAY_PPROF_LISTEN": ":6060"},
		"pprof, no port":  {"OVERLAY_PPROF_LISTEN": "127.0.0.1"},
		"pprof, bad port": {"OVERLAY_PPROF_LISTEN": "127.0.0.1:0"},
		"trust, no key":   {"OVERLAY_TRUST_BRIDGE_VERIFY": "true"},
		"trust, bad bool": {"OVERLAY_TRUST_BRIDGE_VERIFY": "sure"},
		"relative key":    {"OVERLAY_TRUST_BRIDGE_VERIFY": "true", "OVERLAY_BRIDGE_MARKER_KEY_FILE": "bridge-marker.key"},
		"bad verifier":    {"OVERLAY_SIG_VERIFIER": "openssl"},
	}
	for name, over := range cases {
		m := base()
		for k, v := range over {
			m[k] = v
		}
		if _, err := load(env(m)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestStoreOptions(t *testing.T) {
	m := base()
	m["OVERLAY_STORE_INDEX"] = "sqlite:///scratch/overlay-engine/index.db"
	m["OVERLAY_STORE_WAL_SYNC_MS"] = "0"
	m["OVERLAY_STORE_BLOB_FSYNC"] = "true"
	m["OVERLAY_STORE_RETENTION_BLOCKS"] = "1000"
	m["OVERLAY_STORE_BACKUP_DIR"] = "/scratch/backups/overlay-engine"
	c, err := load(env(m))
	if err != nil {
		t.Fatal(err)
	}
	if c.IndexURL != m["OVERLAY_STORE_INDEX"] || c.WALSync != 0 || !c.BlobFsync || c.RetentionBlocks != 1000 || c.BackupDir != "/scratch/backups/overlay-engine" {
		t.Fatalf("%+v", c)
	}
}

func TestLabChain(t *testing.T) {
	m := base()
	m["OVERLAY_CHAIN_NETWORK"] = "all"
	m["OVERLAY_GENESIS_HASH"] = strings.ToUpper(GenesisTest)
	c, err := load(env(m))
	if err != nil {
		t.Fatal(err)
	}
	if c.Network != spv.NetworkAll || c.GenesisHash != GenesisTest {
		t.Fatalf("%s %s", c.Network, c.GenesisHash)
	}
}

func TestPprofListen(t *testing.T) {
	c, err := load(env(base()))
	if err != nil || c.PprofListen != "" {
		t.Fatalf("pprof must default off: %q %v", c.PprofListen, err)
	}
	for _, addr := range []string{"127.0.0.1:6060", "[::1]:6060", "localhost:6060", "127.0.0.2:6060"} {
		m := base()
		m["OVERLAY_PPROF_LISTEN"] = addr
		c, err := load(env(m))
		if err != nil || c.PprofListen != addr {
			t.Errorf("%s: %q %v", addr, c.PprofListen, err)
		}
	}
}

func TestGASP(t *testing.T) {
	c, err := load(env(base()))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.GASPPeers) != 0 || c.GASPInterval != time.Minute || c.GASPConcurrency != 4 || c.GASPServePerSec != 2000 || c.GASPShedURL != "" {
		t.Fatalf("defaults: %+v", c)
	}
	if c.GASPRoundPerPeer != 8 || c.GASPRoundBudget != 32 || c.GASPPeerFailures != 2 {
		t.Fatalf("round defaults: %+v", c)
	}
	if !c.Replay || c.ReplayQuestions != 256 || c.ReplayObjects != 256 || c.ReplayRoundQuestions != 1024 {
		t.Fatalf("replay defaults: %+v", c)
	}
	if !c.CatchupHold || c.CatchupHoldFill != 0.5 || c.CatchupHoldMax != 5*time.Minute || c.CatchupHoldPoll != time.Second {
		t.Fatalf("hold defaults: %+v", c)
	}
	if len(c.GASPAllow) != 2 || !c.GASPAllow[0].Contains(netip.MustParseAddr("127.0.0.1")) || !c.GASPAllow[1].Contains(netip.IPv6Loopback()) {
		t.Fatalf("default allow: %v", c.GASPAllow)
	}

	orig := resolve
	t.Cleanup(func() { resolve = orig })
	resolve = func(host string) ([]netip.Addr, error) {
		if host == "peer.example" {
			return []netip.Addr{netip.MustParseAddr("192.0.2.30")}, nil
		}
		return nil, errors.New("no such host")
	}
	m := base()
	m["OVERLAY_GASP_PEERS"] = "http://192.0.2.23:8280/, http://peer.example:8280"
	m["OVERLAY_GASP_INTERVAL_SECONDS"] = "30"
	m["OVERLAY_GASP_CONCURRENCY"] = "8"
	m["OVERLAY_GASP_SHED_URL"] = "http://127.0.0.1:9179/metrics"
	m["OVERLAY_REPLAY"] = "off"
	m["OVERLAY_REPLAY_QUESTIONS"] = "32"
	m["OVERLAY_REPLAY_OBJECTS"] = "16"
	m["OVERLAY_REPLAY_ROUND_QUESTIONS"] = "100"
	m["OVERLAY_CATCHUP_HOLD"] = "false"
	m["OVERLAY_CATCHUP_HOLD_FILL_PERCENT"] = "75"
	m["OVERLAY_CATCHUP_HOLD_MAX_SECONDS"] = "60"
	m["OVERLAY_CATCHUP_HOLD_POLL_MS"] = "250"
	if c, err = load(env(m)); err != nil {
		t.Fatal(err)
	}
	if c.CatchupHold || c.CatchupHoldFill != 0.75 || c.CatchupHoldMax != time.Minute || c.CatchupHoldPoll != 250*time.Millisecond {
		t.Fatalf("hold: %+v", c)
	}
	if c.Replay || c.ReplayQuestions != 32 || c.ReplayObjects != 16 || c.ReplayRoundQuestions != 100 {
		t.Fatalf("replay: %+v", c)
	}
	if strings.Join(c.GASPPeers, ",") != "http://192.0.2.23:8280,http://peer.example:8280" || c.GASPInterval != 30*time.Second || c.GASPConcurrency != 8 {
		t.Fatalf("peers: %+v", c)
	}
	for _, a := range []string{"127.0.0.1", "192.0.2.23", "192.0.2.30"} {
		if !allowed(c.GASPAllow, a) {
			t.Errorf("%s not allowed: %v", a, c.GASPAllow)
		}
	}
	if allowed(c.GASPAllow, "192.0.2.24") {
		t.Errorf("a stranger allowed: %v", c.GASPAllow)
	}

	// An explicit list replaces the default, loopback included.
	m["OVERLAY_GASP_ALLOW"] = "192.0.2.0/28, 2001:db8::7"
	if c, err = load(env(m)); err != nil {
		t.Fatal(err)
	}
	if !allowed(c.GASPAllow, "192.0.2.9") || !allowed(c.GASPAllow, "2001:db8::7") || allowed(c.GASPAllow, "127.0.0.1") || allowed(c.GASPAllow, "192.0.2.23") {
		t.Fatalf("explicit allow: %v", c.GASPAllow)
	}

	for name, over := range map[string]map[string]string{
		"peer with a path":   {"OVERLAY_GASP_PEERS": "http://192.0.2.23:8280/api/v1"},
		"peer not http":      {"OVERLAY_GASP_PEERS": "tcp://192.0.2.23:8280"},
		"peer repeated":      {"OVERLAY_GASP_PEERS": "http://192.0.2.23:8280,http://192.0.2.23:8280"},
		"peer unresolvable":  {"OVERLAY_GASP_PEERS": "http://nowhere.example:8280"},
		"interval too short": {"OVERLAY_GASP_INTERVAL_SECONDS": "1"},
		"no concurrency":     {"OVERLAY_GASP_CONCURRENCY": "0"},
		"nothing per peer":   {"OVERLAY_GASP_ROUND_PER_PEER": "0"},
		"too many per peer":  {"OVERLAY_GASP_ROUND_PER_PEER": "65"},
		"no round budget":    {"OVERLAY_GASP_ROUND_BUDGET": "0"},
		"no peer failures":   {"OVERLAY_GASP_PEER_FAILURES": "0"},
		"bad allow":          {"OVERLAY_GASP_ALLOW": "host-3"},
		"bad shed url":       {"OVERLAY_GASP_SHED_URL": "127.0.0.1:9179"},
		"no serve rate":      {"OVERLAY_GASP_SERVE_PER_SEC": "0"},
		"replay maybe":       {"OVERLAY_REPLAY": "maybe"},
		"no replay question": {"OVERLAY_REPLAY_QUESTIONS": "0"},
		"no replay object":   {"OVERLAY_REPLAY_OBJECTS": "0"},
		"no replay budget":   {"OVERLAY_REPLAY_ROUND_QUESTIONS": "0"},
		"hold maybe":         {"OVERLAY_CATCHUP_HOLD": "maybe"},
		"hold fill zero":     {"OVERLAY_CATCHUP_HOLD_FILL_PERCENT": "0"},
		"hold fill over":     {"OVERLAY_CATCHUP_HOLD_FILL_PERCENT": "101"},
		"hold max zero":      {"OVERLAY_CATCHUP_HOLD_MAX_SECONDS": "0"},
		"hold poll too fast": {"OVERLAY_CATCHUP_HOLD_POLL_MS": "10"},
	} {
		m := base()
		for k, v := range over {
			m[k] = v
		}
		if _, err := load(env(m)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func allowed(ps []netip.Prefix, addr string) bool {
	a := netip.MustParseAddr(addr)
	for _, p := range ps {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// TestStateDirs: each mounted module's <MODULE>_STATE_DIR by default, an
// explicit list, none; a relative or overlapping directory refused.
func TestStateDirs(t *testing.T) {
	m := base()
	m["OVERLAY_MODULES"] = "anytx,bbox,blogs,finger"
	m["BBOX_STATE_DIR"] = "/scratch/overlay-engine/bbox-state"
	m["BSTORE_STATE_DIR"] = "/scratch/overlay-engine/bstore-state" // not mounted
	c, err := load(env(m))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.StateDirs) != 1 || c.StateDirs["bbox"] != "/scratch/overlay-engine/bbox-state" {
		t.Fatalf("by module: %v", c.StateDirs)
	}
	m["OVERLAY_STATE_DIRS"] = "bbox=/s/bbox/, x=/s/x"
	if c, err = load(env(m)); err != nil || len(c.StateDirs) != 2 || c.StateDirs["bbox"] != "/s/bbox" || c.StateDirs["x"] != "/s/x" {
		t.Fatalf("explicit: %v %v", c.StateDirs, err)
	}
	m["OVERLAY_STATE_DIRS"] = "none"
	if c, err = load(env(m)); err != nil || len(c.StateDirs) != 0 {
		t.Fatalf("none: %v %v", c.StateDirs, err)
	}
	m["OVERLAY_STORE_BACKUP_DIR"] = "/scratch/backups/overlay-engine"
	for _, bad := range []string{"bbox=relative", "bbox", "a/b=/x", "a=/x,a=/y", "a=/s/x,b=/s/x/y", "a=/scratch/overlay-engine/index",
		"a=/scratch/overlay-engine/blobs/sub", "a=/scratch/backups"} {
		m["OVERLAY_STATE_DIRS"] = bad
		if _, err := load(env(m)); err == nil {
			t.Errorf("OVERLAY_STATE_DIRS=%q accepted", bad)
		}
	}
	delete(m, "OVERLAY_STATE_DIRS")
	m["BBOX_STATE_DIR"] = "relative/bbox"
	if _, err := load(env(m)); err == nil {
		t.Error("a relative BBOX_STATE_DIR accepted")
	}
}

// TestAnytxRetention: on by default for tm_lab_* and 24 h; 0 turns it off; a bad glob or an
// interval out of range is refused.
func TestAnytxRetention(t *testing.T) {
	c, err := load(env(base()))
	if err != nil || strings.Join(c.AnytxKeepTopics, ",") != "tm_lab_*" || c.AnytxKeep != 24*time.Hour || c.AnytxPruneEvery != time.Hour {
		t.Fatalf("defaults: %v %v %v %v", c.AnytxKeepTopics, c.AnytxKeep, c.AnytxPruneEvery, err)
	}
	m := base()
	m["OVERLAY_ANYTX_KEEP_TOPICS"] = "tm_lab_*,tm_load_?"
	m["OVERLAY_ANYTX_KEEP_HOURS"] = "0"
	m["OVERLAY_ANYTX_PRUNE_INTERVAL_SECONDS"] = "600"
	if c, err = load(env(m)); err != nil || len(c.AnytxKeepTopics) != 2 || c.AnytxKeep != 0 || c.AnytxPruneEvery != 10*time.Minute {
		t.Fatalf("set: %+v %v", c, err)
	}
	for k, bad := range map[string]string{"OVERLAY_ANYTX_KEEP_TOPICS": "tm_[lab", "OVERLAY_ANYTX_KEEP_HOURS": "-1", "OVERLAY_ANYTX_PRUNE_INTERVAL_SECONDS": "10"} {
		m := base()
		m[k] = bad
		if _, err := load(env(m)); err == nil {
			t.Errorf("%s=%q accepted", k, bad)
		}
	}
}

func TestSubmitBudget(t *testing.T) {
	c, err := load(env(base()))
	if err != nil {
		t.Fatal(err)
	}
	if c.SubmitPerSec != 10000 || c.SubmitBytesPerSec != 256<<20 {
		t.Fatalf("defaults: %d %d", c.SubmitPerSec, c.SubmitBytesPerSec)
	}
	m := base()
	m["OVERLAY_SUBMIT_PER_SEC"], m["OVERLAY_SUBMIT_BYTES_PER_SEC"] = "0", "0"
	if c, err = load(env(m)); err != nil || c.SubmitPerSec != 0 || c.SubmitBytesPerSec != 0 {
		t.Fatalf("0 is off: %v %+v", err, c)
	}
	for _, k := range []string{"OVERLAY_SUBMIT_PER_SEC", "OVERLAY_SUBMIT_BYTES_PER_SEC"} {
		m := base()
		m[k] = "-1"
		if _, err := load(env(m)); err == nil {
			t.Errorf("%s=-1 accepted", k)
		}
	}
}
