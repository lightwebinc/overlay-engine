// Package config reads the host's configuration from the environment. The
// names follow the TypeScript host's (OVERLAY_*) wherever the meaning is the
// same, so one EnvironmentFile reads the same to an operator on either host.
// It refuses rather than guesses: a malformed value stops the host before
// the port opens.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/lightwebinc/overlay-bridge/pkg/spv"
)

// Error is a configuration error.
type Error struct{ msg string }

func (e *Error) Error() string { return e.msg }

func errf(format string, a ...any) error { return &Error{fmt.Sprintf(format, a...)} }

// Genesis block hashes of the networks the scope can default.
const (
	GenesisMain = "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
	GenesisTest = "000000000933ea01ad0ee984209779baaec3ced90fa3f408719526f8d77f4943"
)

var hash64 = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Config is the host's whole configuration.
type Config struct {
	Listen string
	Port   int
	// Topics the host carries (OVERLAY_TOPICS).
	Topics []string
	// Modules mounted, by registered name (OVERLAY_MODULES, default anytx).
	Modules []string

	// IndexURL and BlobsURL name the two halves of storage (pkg/store):
	// pebble:///dir or sqlite:///file.db, and file:///dir.
	IndexURL string
	BlobsURL string
	// WALSync is the Pebble write-ahead log sync interval; 0 syncs every
	// batch. Loss on power failure is bounded by it (ruling R-j).
	WALSync time.Duration
	// BlobFsync fsyncs each BEEF file before its rename.
	BlobFsync bool
	// StoreCacheMB is the index cache.
	StoreCacheMB int
	// RetentionBlocks unlinks the BEEF of spent-and-proven outputs this many
	// blocks below the tip; 0 is off.
	RetentionBlocks uint32
	RetentionEvery  time.Duration
	// BackupDir is where POST /admin/checkpoint (loopback only) writes
	// index checkpoints; empty disables the route.
	BackupDir string

	// ChainTrackerURL is the overlay-bridge header API origin.
	ChainTrackerURL string
	// Network selects pkg/spv's activation heights and names the storage scope.
	Network     spv.Network
	GenesisHash string

	Finality       spv.FinalityPolicy
	VerifyTimeout  time.Duration
	MinFeeSatPerKB uint64

	ReconcileDepth uint32
	ReconcileEvery time.Duration

	// PprofListen serves net/http/pprof (with block and mutex profiling at
	// low rates) on this loopback host:port; empty is off.
	PprofListen string
}

// Load reads the environment.
func Load() (*Config, error) { return load(os.Getenv) }

func load(get func(string) string) (*Config, error) {
	opt := func(name, def string) string {
		if v := strings.TrimSpace(get(name)); v != "" {
			return v
		}
		return def
	}
	req := func(name string) (string, error) {
		if v := strings.TrimSpace(get(name)); v != "" {
			return v, nil
		}
		return "", errf("%s is required (set it in the unit's EnvironmentFile)", name)
	}
	var errs []error
	c := &Config{Listen: opt("OVERLAY_LISTEN", "0.0.0.0")}

	port, err := strconv.Atoi(opt("OVERLAY_PORT", "8280"))
	if err != nil || port <= 0 || port > 65535 {
		errs = append(errs, errf("OVERLAY_PORT %q is not a port", opt("OVERLAY_PORT", "")))
	}
	c.Port = port

	c.Topics, err = list(opt("OVERLAY_TOPICS", ""), "OVERLAY_TOPICS")
	if err == nil && len(c.Topics) == 0 {
		err = errf("OVERLAY_TOPICS is required: this host mounts no topics without it")
	}
	errs = append(errs, err)
	c.Modules, err = list(opt("OVERLAY_MODULES", "anytx"), "OVERLAY_MODULES")
	errs = append(errs, err)

	c.IndexURL, err = req("OVERLAY_STORE_INDEX")
	if err == nil {
		err = storeURL(c.IndexURL, "OVERLAY_STORE_INDEX", "pebble", "sqlite")
	}
	errs = append(errs, err)
	c.BlobsURL, err = req("OVERLAY_STORE_BLOBS")
	if err == nil {
		err = storeURL(c.BlobsURL, "OVERLAY_STORE_BLOBS", "file")
	}
	errs = append(errs, err)
	ms, err := uintIn(opt("OVERLAY_STORE_WAL_SYNC_MS", "100"), "OVERLAY_STORE_WAL_SYNC_MS", 0, 60_000)
	errs = append(errs, err)
	c.WALSync = time.Duration(ms) * time.Millisecond
	c.BlobFsync, err = boolean(opt("OVERLAY_STORE_BLOB_FSYNC", "false"), "OVERLAY_STORE_BLOB_FSYNC")
	errs = append(errs, err)
	mb, err := uintIn(opt("OVERLAY_STORE_CACHE_MB", "256"), "OVERLAY_STORE_CACHE_MB", 8, 65536)
	errs = append(errs, err)
	c.StoreCacheMB = int(mb) //nolint:gosec // bounded above
	blocks, err := uintIn(opt("OVERLAY_STORE_RETENTION_BLOCKS", "0"), "OVERLAY_STORE_RETENTION_BLOCKS", 0, 10_000_000)
	errs = append(errs, err)
	c.RetentionBlocks = uint32(blocks) //nolint:gosec // bounded above
	secs, err := uintIn(opt("OVERLAY_STORE_RETENTION_INTERVAL_SECONDS", "3600"), "OVERLAY_STORE_RETENTION_INTERVAL_SECONDS", 1, 604_800)
	errs = append(errs, err)
	c.RetentionEvery = time.Duration(secs) * time.Second
	c.BackupDir = opt("OVERLAY_STORE_BACKUP_DIR", "")
	if c.BackupDir != "" && !filepath.IsAbs(c.BackupDir) {
		errs = append(errs, errf("OVERLAY_STORE_BACKUP_DIR %q is not an absolute path", c.BackupDir))
	}

	c.ChainTrackerURL, err = req("OVERLAY_CHAIN_TRACKER_URL")
	if err == nil {
		u, perr := url.Parse(c.ChainTrackerURL)
		if perr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			err = errf("OVERLAY_CHAIN_TRACKER_URL %q is not an http(s) origin of an overlay-bridge header API", c.ChainTrackerURL)
		}
	}
	errs = append(errs, err)

	c.Network, err = spv.ParseNetwork(opt("OVERLAY_CHAIN_NETWORK", ""))
	if err != nil {
		err = errf("OVERLAY_CHAIN_NETWORK: %v", err)
	}
	errs = append(errs, err)
	c.GenesisHash = strings.ToLower(opt("OVERLAY_GENESIS_HASH", ""))
	switch {
	case c.GenesisHash == "" && c.Network == spv.NetworkMain:
		c.GenesisHash = GenesisMain
	case c.GenesisHash == "" && c.Network == spv.NetworkTest:
		c.GenesisHash = GenesisTest
	case c.GenesisHash == "":
		errs = append(errs, errf("OVERLAY_GENESIS_HASH is required on network %q: it scopes the store", c.Network))
	case !hash64.MatchString(c.GenesisHash):
		errs = append(errs, errf("OVERLAY_GENESIS_HASH %q is not 64 hex characters", c.GenesisHash))
	}

	c.Finality, err = spv.ParseFinality(opt("OVERLAY_SPV_FINALITY", ""))
	if err != nil {
		err = errf("OVERLAY_SPV_FINALITY: %v", err)
	}
	errs = append(errs, err)
	ms, err = uintIn(opt("OVERLAY_VERIFY_TIMEOUT_MS", "5000"), "OVERLAY_VERIFY_TIMEOUT_MS", 1, 60_000)
	errs = append(errs, err)
	c.VerifyTimeout = time.Duration(ms) * time.Millisecond
	c.MinFeeSatPerKB, err = uintIn(opt("OVERLAY_MIN_FEE_SAT_PER_KB", "0"), "OVERLAY_MIN_FEE_SAT_PER_KB", 0, 1_000_000)
	errs = append(errs, err)
	depth, err := uintIn(opt("OVERLAY_RECONCILE_DEPTH", "10"), "OVERLAY_RECONCILE_DEPTH", 0, 1000)
	errs = append(errs, err)
	c.ReconcileDepth = uint32(depth) //nolint:gosec // bounded above
	secs, err = uintIn(opt("OVERLAY_RECONCILE_POLL_SECONDS", "30"), "OVERLAY_RECONCILE_POLL_SECONDS", 1, 86400)
	errs = append(errs, err)
	c.ReconcileEvery = time.Duration(secs) * time.Second

	c.PprofListen = opt("OVERLAY_PPROF_LISTEN", "")
	if c.PprofListen != "" {
		errs = append(errs, loopback(c.PprofListen, "OVERLAY_PPROF_LISTEN"))
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return c, nil
}

// loopback checks a host:port whose host is a loopback address (or
// localhost): profiles carry code paths and memory contents, and the
// endpoint has no authentication, so it never listens beyond the machine.
func loopback(raw, name string) error {
	host, port, err := net.SplitHostPort(raw)
	if err != nil {
		return errf("%s %q is not host:port", name, raw)
	}
	if n, perr := strconv.Atoi(port); perr != nil || n <= 0 || n > 65535 {
		return errf("%s %q: %q is not a port", name, raw, port)
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return errf("%s %q: the host must be a loopback address (127.0.0.1, ::1 or localhost)", name, raw)
	}
	return nil
}

// storeURL checks a scheme:///absolute/path store URL.
func storeURL(raw, name string, schemes ...string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host != "" || !strings.HasPrefix(u.Path, "/") || u.Path == "/" {
		return errf("%s %q is not a scheme:///absolute/path URL (%s)", name, raw, strings.Join(schemes, ", "))
	}
	for _, s := range schemes {
		if strings.EqualFold(u.Scheme, s) {
			return nil
		}
	}
	return errf("%s %q: scheme must be one of %s", name, raw, strings.Join(schemes, ", "))
}

func boolean(raw, name string) (bool, error) {
	switch strings.ToLower(raw) {
	case "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	}
	return false, errf("%s %q is not true or false", name, raw)
}

// list parses a comma list, refusing empty and repeated entries rather than
// dropping them: a silently dropped topic is one the operator believes is
// carried.
func list(raw, name string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var out []string
	seen := map[string]bool{}
	for _, e := range strings.Split(raw, ",") {
		e = strings.TrimSpace(e)
		if e == "" {
			return nil, errf("%s contains an empty entry", name)
		}
		if seen[e] {
			return nil, errf("%s names %q twice", name, e)
		}
		seen[e] = true
		out = append(out, e)
	}
	return out, nil
}

func uintIn(raw, name string, lo, hi uint64) (uint64, error) {
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || n < lo || n > hi {
		return 0, errf("%s %q is not an integer from %d to %d", name, raw, lo, hi)
	}
	return n, nil
}
