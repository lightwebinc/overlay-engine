// Package config reads the host's configuration from the environment. The
// names follow the TypeScript host's (OVERLAY_*) wherever the meaning is the
// same, so one EnvironmentFile reads the same to an operator on either host.
// It refuses rather than guesses: a malformed value stops the host before
// the port opens.
package config

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lightwebinc/overlay-bridge/pkg/spv"
)

// Error is a configuration error.
type Error struct{ msg string }

func (e *Error) Error() string { return e.msg }

func errf(format string, a ...any) error { return &Error{fmt.Sprintf(format, a...)} }

// Errorf is a configuration error found outside this package.
func Errorf(format string, a ...any) error { return errf(format, a...) }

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
	// DynamicFile is where the topics local applications ask for are kept
	// (OVERLAY_TOPICS_DYNAMIC_FILE, Dynamic); empty takes none. Dynamic
	// bounds what they may ask: the list keys, the most entries, the
	// longest lifetime.
	DynamicFile string
	Dynamic     DynamicOptions

	// IndexURL and BlobsURL name the two halves of storage (pkg/store):
	// pebble:///dir or sqlite:///file.db, and file:///dir.
	IndexURL string
	BlobsURL string
	// WALSync is the Pebble write-ahead log sync interval; 0 syncs every
	// batch. Loss on power failure is bounded by it.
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
	// checkpoints; empty disables the route.
	BackupDir string
	// StateDirs are the directories of state the mounted modules keep
	// beside the store (a rows journal, a payment ledger), by name: a
	// checkpoint copies each at the instant it copies the index, and
	// `store restore` puts them back with it. OVERLAY_STATE_DIRS, or else
	// the <MODULE>_STATE_DIR of each mounted module that sets one.
	StateDirs map[string]string

	// AnytxKeepTopics are globs (path.Match) naming the topics anytx
	// manages whose rows the anytx retention removes once AnytxKeep old
	// (zero: off); a pass runs every AnytxPruneEvery. Topics another
	// module manages are never pruned here: their module keeps its own
	// retention.
	AnytxKeepTopics []string
	AnytxKeep       time.Duration
	AnytxPruneEvery time.Duration

	// ChainTrackerURL is the native header source's origin: the host's
	// header daemon (bheaderd) or overlay-bridge's header API.
	ChainTrackerURL string
	// Network selects pkg/spv's activation heights and names the storage scope.
	Network     spv.Network
	GenesisHash string

	Finality       spv.FinalityPolicy
	VerifyTimeout  time.Duration
	MinFeeSatPerKB uint64
	// TrustBridgeVerify honors overlay-bridge's SPV marker on POST /submit
	// (internal/bridgetrust): a loopback submission whose marker checks
	// under the key in BridgeMarkerKeyFile skips the scripts only.
	TrustBridgeVerify bool
	// SubmitPerSec and SubmitBytesPerSec are each remote client's budget on
	// POST /submit: requests a second and body bytes a second, bursts of
	// twice that; 0 turns that budget off (OVERLAY_SUBMIT_PER_SEC,
	// OVERLAY_SUBMIT_BYTES_PER_SEC). Loopback callers are never budgeted.
	SubmitPerSec        uint64
	SubmitBytesPerSec   uint64
	BridgeMarkerKeyFile string
	// SigVerifier is the secp256k1 ECDSA verifier behind go-sdk's hooks:
	// decred (overlay-bridge pkg/secpverify, the default) or sdk (go-sdk's
	// built-in crypto/ecdsa path).
	SigVerifier string

	ReconcileDepth uint32
	ReconcileEvery time.Duration

	// PprofListen serves net/http/pprof (with block and mutex profiling at
	// low rates) on this loopback host:port; empty is off.
	PprofListen string

	// GASP catch-up (internal/catchup). GASPPeers are the hosts this one
	// pulls from, as origins (http://host:port); none leaves the sync loop
	// off, and the peer routes are still served to GASPAllow.
	GASPPeers       []string
	GASPInterval    time.Duration
	GASPConcurrency int
	// GASPRoundPerPeer and GASPRoundBudget bound a catch-up round's requests
	// in flight, to one peer and in all; after GASPPeerFailures requests to a
	// peer in a row with no answer, the peer is set aside for the round.
	GASPRoundPerPeer int
	GASPRoundBudget  int
	GASPPeerFailures int
	// GASPAllow is who may call the peer routes: OVERLAY_GASP_ALLOW, or
	// loopback and the peers' addresses when it is unset.
	GASPAllow []netip.Prefix
	// GASPServePerSec is the requests a second each allowed address may
	// make of the peer routes (a burst of twice that); all of them together
	// get twice the rate.
	GASPServePerSec int
	// GASPShedURL is the bridge's /metrics. When set, a sync round also runs
	// right after a burst of sheds ends.
	GASPShedURL string
	// CatchupHold holds catch-up's admissions (GASP and replay) while the
	// bridge at GASPShedURL sheds or its engine queue is CatchupHoldFill
	// full, for at most CatchupHoldMax at a time, read every
	// CatchupHoldPoll (OVERLAY_CATCHUP_HOLD*; on by default, effective
	// only with GASPShedURL set).
	CatchupHold     bool
	CatchupHoldFill float64
	CatchupHoldMax  time.Duration
	CatchupHoldPoll time.Duration
	// Replay is ordered replay for the topics GASP never carries,
	// from the same peers on the same schedule (OVERLAY_REPLAY, on by
	// default); ReplayQuestions and ReplayObjects bound one call of a
	// module's replayer, ReplayRoundQuestions one topic from one peer in a
	// round.
	Replay               bool
	ReplayQuestions      int
	ReplayObjects        int
	ReplayRoundQuestions int
}

// resolve finds a peer host's addresses, for the default allow-list.
var resolve = func(host string) ([]netip.Addr, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
}

// Load reads the environment.
func Load() (*Config, error) { return load(os.Getenv) }

// LoadFrom reads the configuration from get, the settings a reload reads
// (Source), with every check Load makes.
func LoadFrom(get func(string) string) (*Config, error) { return load(get) }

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
	c.DynamicFile = opt("OVERLAY_TOPICS_DYNAMIC_FILE", "")
	if c.DynamicFile != "" && !filepath.IsAbs(c.DynamicFile) {
		errs = append(errs, errf("OVERLAY_TOPICS_DYNAMIC_FILE %q must be an absolute path", c.DynamicFile))
	}
	c.Dynamic.Keys, err = list(opt("OVERLAY_TOPICS_DYNAMIC_KEYS", "OVERLAY_TOPICS,OVERLAY_ANYTX_TOPICS"), "OVERLAY_TOPICS_DYNAMIC_KEYS")
	errs = append(errs, err)
	for _, k := range c.Dynamic.Keys {
		if strings.HasPrefix(k, "OVERLAY_") && k != "OVERLAY_TOPICS" && k != "OVERLAY_ANYTX_TOPICS" {
			errs = append(errs, errf("OVERLAY_TOPICS_DYNAMIC_KEYS: %s is a host setting, never an application's", k))
		}
	}
	dmax, err := uintIn(opt("OVERLAY_TOPICS_DYNAMIC_MAX", "64"), "OVERLAY_TOPICS_DYNAMIC_MAX", 1, 100000)
	errs = append(errs, err)
	c.Dynamic.Max = int(dmax)
	dttl, err := uintIn(opt("OVERLAY_TOPICS_DYNAMIC_MAX_TTL_SECONDS", "604800"), "OVERLAY_TOPICS_DYNAMIC_MAX_TTL_SECONDS", 1, 31536000)
	errs = append(errs, err)
	c.Dynamic.MaxTTL = time.Duration(dttl) * time.Second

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
	c.StateDirs, err = StateDirs(get, c.Modules)
	errs = append(errs, err)
	if err == nil {
		errs = append(errs, c.checkStateDirs())
	}
	c.AnytxKeepTopics, err = list(opt("OVERLAY_ANYTX_KEEP_TOPICS", "tm_lab_*"), "OVERLAY_ANYTX_KEEP_TOPICS")
	errs = append(errs, err)
	for _, g := range c.AnytxKeepTopics {
		if _, merr := path.Match(g, "tm_"); merr != nil {
			errs = append(errs, errf("OVERLAY_ANYTX_KEEP_TOPICS entry %q is not a glob (path.Match: * ? [...])", g))
		}
	}
	hours, err := uintIn(opt("OVERLAY_ANYTX_KEEP_HOURS", "24"), "OVERLAY_ANYTX_KEEP_HOURS", 0, 87_600)
	errs = append(errs, err)
	c.AnytxKeep = time.Duration(hours) * time.Hour
	secs, err = uintIn(opt("OVERLAY_ANYTX_PRUNE_INTERVAL_SECONDS", "3600"), "OVERLAY_ANYTX_PRUNE_INTERVAL_SECONDS", 60, 86_400)
	errs = append(errs, err)
	c.AnytxPruneEvery = time.Duration(secs) * time.Second

	c.ChainTrackerURL, err = req("OVERLAY_CHAIN_TRACKER_URL")
	if err == nil {
		u, perr := url.Parse(c.ChainTrackerURL)
		if perr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			err = errf("OVERLAY_CHAIN_TRACKER_URL %q is not an http(s) origin of a native header source (bheaderd, or an overlay-bridge header API)", c.ChainTrackerURL)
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
	c.TrustBridgeVerify, err = boolean(opt("OVERLAY_TRUST_BRIDGE_VERIFY", "false"), "OVERLAY_TRUST_BRIDGE_VERIFY")
	errs = append(errs, err)
	c.SubmitPerSec, err = uintIn(opt("OVERLAY_SUBMIT_PER_SEC", "10000"), "OVERLAY_SUBMIT_PER_SEC", 0, 10_000_000)
	errs = append(errs, err)
	c.SubmitBytesPerSec, err = uintIn(opt("OVERLAY_SUBMIT_BYTES_PER_SEC", "268435456"), "OVERLAY_SUBMIT_BYTES_PER_SEC", 0, 1<<40)
	errs = append(errs, err)
	c.BridgeMarkerKeyFile = opt("OVERLAY_BRIDGE_MARKER_KEY_FILE", "")
	c.SigVerifier = strings.ToLower(opt("OVERLAY_SIG_VERIFIER", "decred"))
	if c.SigVerifier != "decred" && c.SigVerifier != "sdk" {
		errs = append(errs, errf("OVERLAY_SIG_VERIFIER %q is not decred or sdk", c.SigVerifier))
	}
	switch {
	case c.TrustBridgeVerify && c.BridgeMarkerKeyFile == "":
		errs = append(errs, errf("OVERLAY_TRUST_BRIDGE_VERIFY is true but OVERLAY_BRIDGE_MARKER_KEY_FILE is unset"))
	case c.BridgeMarkerKeyFile != "" && !filepath.IsAbs(c.BridgeMarkerKeyFile):
		errs = append(errs, errf("OVERLAY_BRIDGE_MARKER_KEY_FILE %q is not an absolute path", c.BridgeMarkerKeyFile))
	}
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

	errs = append(errs, c.loadGASP(opt))

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return c, nil
}

// StateDirs reads the modules' state directories: OVERLAY_STATE_DIRS
// (name=/abs/dir,...; "none" for none) or, unset, the <MODULE>_STATE_DIR of
// each module in modules that sets one (BBOX_STATE_DIR for bbox ...). The
// CLI reads them the same way.
func StateDirs(get func(string) string, modules []string) (map[string]string, error) {
	out := map[string]string{}
	raw := strings.TrimSpace(get("OVERLAY_STATE_DIRS"))
	switch {
	case raw == "none":
		return out, nil
	case raw != "":
		entries, err := list(raw, "OVERLAY_STATE_DIRS")
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			name, dir, ok := strings.Cut(e, "=")
			name, dir = strings.TrimSpace(name), strings.TrimSpace(dir)
			if !ok || name == "" || strings.ContainsAny(name, "/.") || !filepath.IsAbs(dir) {
				return nil, errf("OVERLAY_STATE_DIRS entry %q is not name=/absolute/dir", e)
			}
			if _, dup := out[name]; dup {
				return nil, errf("OVERLAY_STATE_DIRS names %q twice", name)
			}
			out[name] = filepath.Clean(dir)
		}
		return out, nil
	}
	for _, m := range modules {
		v := strings.TrimSpace(get(strings.ToUpper(strings.ReplaceAll(m, "-", "_")) + "_STATE_DIR"))
		if v == "" {
			continue
		}
		if !filepath.IsAbs(v) {
			return nil, errf("%s_STATE_DIR %q is not an absolute path", strings.ToUpper(m), v)
		}
		out[m] = filepath.Clean(v)
	}
	return out, nil
}

// checkStateDirs refuses state directories that overlap one another, the
// store or the backup directory: a checkpoint would copy itself or the
// store twice.
func (c *Config) checkStateDirs() error {
	var others []string
	for _, u := range []string{c.IndexURL, c.BlobsURL} {
		if pu, err := url.Parse(u); err == nil && pu.Path != "" {
			others = append(others, filepath.Clean(pu.Path))
		}
	}
	if c.BackupDir != "" {
		others = append(others, filepath.Clean(c.BackupDir))
	}
	within := func(a, b string) bool {
		return a == b || strings.HasPrefix(a, b+string(filepath.Separator)) || strings.HasPrefix(b, a+string(filepath.Separator))
	}
	names := make([]string, 0, len(c.StateDirs))
	for n := range c.StateDirs {
		names = append(names, n)
	}
	sort.Strings(names)
	for i, n := range names {
		d := c.StateDirs[n]
		for _, o := range others {
			if within(d, o) {
				return errf("the state directory of %s (%s) overlaps the store or the backup directory (%s)", n, d, o)
			}
		}
		for _, m := range names[i+1:] {
			if within(d, c.StateDirs[m]) {
				return errf("the state directories of %s and %s overlap (%s, %s)", n, m, d, c.StateDirs[m])
			}
		}
	}
	return nil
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

// loadGASP reads the catch-up variables (docs/configuration.md, Catch-up).
func (c *Config) loadGASP(opt func(name, def string) string) error {
	var errs []error
	peers, err := list(opt("OVERLAY_GASP_PEERS", ""), "OVERLAY_GASP_PEERS")
	errs = append(errs, err)
	for _, p := range peers {
		o, err := origin(p, "OVERLAY_GASP_PEERS")
		if err != nil {
			errs = append(errs, err)
			continue
		}
		c.GASPPeers = append(c.GASPPeers, o)
	}
	secs, err := uintIn(opt("OVERLAY_GASP_INTERVAL_SECONDS", "60"), "OVERLAY_GASP_INTERVAL_SECONDS", 5, 86400)
	errs = append(errs, err)
	c.GASPInterval = time.Duration(secs) * time.Second
	n, err := uintIn(opt("OVERLAY_GASP_CONCURRENCY", "4"), "OVERLAY_GASP_CONCURRENCY", 1, 64)
	errs = append(errs, err)
	c.GASPConcurrency = int(n) //nolint:gosec // bounded above
	n, err = uintIn(opt("OVERLAY_GASP_ROUND_PER_PEER", "8"), "OVERLAY_GASP_ROUND_PER_PEER", 1, 64)
	errs = append(errs, err)
	c.GASPRoundPerPeer = int(n) //nolint:gosec // bounded above
	n, err = uintIn(opt("OVERLAY_GASP_ROUND_BUDGET", "32"), "OVERLAY_GASP_ROUND_BUDGET", 1, 1024)
	errs = append(errs, err)
	c.GASPRoundBudget = int(n) //nolint:gosec // bounded above
	n, err = uintIn(opt("OVERLAY_GASP_PEER_FAILURES", "2"), "OVERLAY_GASP_PEER_FAILURES", 1, 1000)
	errs = append(errs, err)
	c.GASPPeerFailures = int(n) //nolint:gosec // bounded above
	n, err = uintIn(opt("OVERLAY_GASP_SERVE_PER_SEC", "2000"), "OVERLAY_GASP_SERVE_PER_SEC", 1, 1_000_000)
	errs = append(errs, err)
	c.GASPServePerSec = int(n) //nolint:gosec // bounded above
	c.Replay, err = boolean(opt("OVERLAY_REPLAY", "true"), "OVERLAY_REPLAY")
	errs = append(errs, err)
	n, err = uintIn(opt("OVERLAY_REPLAY_QUESTIONS", "256"), "OVERLAY_REPLAY_QUESTIONS", 1, 100_000)
	errs = append(errs, err)
	c.ReplayQuestions = int(n) //nolint:gosec // bounded above
	n, err = uintIn(opt("OVERLAY_REPLAY_OBJECTS", "256"), "OVERLAY_REPLAY_OBJECTS", 1, 100_000)
	errs = append(errs, err)
	c.ReplayObjects = int(n) //nolint:gosec // bounded above
	n, err = uintIn(opt("OVERLAY_REPLAY_ROUND_QUESTIONS", "1024"), "OVERLAY_REPLAY_ROUND_QUESTIONS", 1, 10_000_000)
	errs = append(errs, err)
	c.ReplayRoundQuestions = int(n) //nolint:gosec // bounded above
	if raw := opt("OVERLAY_GASP_SHED_URL", ""); raw != "" {
		u, perr := url.Parse(raw)
		if perr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, errf("OVERLAY_GASP_SHED_URL %q is not an http(s) URL of the bridge's /metrics", raw))
		}
		c.GASPShedURL = raw
	}
	c.CatchupHold, err = boolean(opt("OVERLAY_CATCHUP_HOLD", "true"), "OVERLAY_CATCHUP_HOLD")
	errs = append(errs, err)
	n, err = uintIn(opt("OVERLAY_CATCHUP_HOLD_FILL_PERCENT", "50"), "OVERLAY_CATCHUP_HOLD_FILL_PERCENT", 1, 100)
	errs = append(errs, err)
	c.CatchupHoldFill = float64(n) / 100
	n, err = uintIn(opt("OVERLAY_CATCHUP_HOLD_MAX_SECONDS", "300"), "OVERLAY_CATCHUP_HOLD_MAX_SECONDS", 1, 86400)
	errs = append(errs, err)
	c.CatchupHoldMax = time.Duration(n) * time.Second
	n, err = uintIn(opt("OVERLAY_CATCHUP_HOLD_POLL_MS", "1000"), "OVERLAY_CATCHUP_HOLD_POLL_MS", 100, 60_000)
	errs = append(errs, err)
	c.CatchupHoldPoll = time.Duration(n) * time.Millisecond
	allow, err := list(opt("OVERLAY_GASP_ALLOW", ""), "OVERLAY_GASP_ALLOW")
	errs = append(errs, err)
	if len(allow) > 0 {
		for _, a := range allow {
			p, err := prefix(a)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			c.GASPAllow = append(c.GASPAllow, p)
		}
		return errors.Join(errs...)
	}
	// Unset: loopback, and every address a peer's host has.
	c.GASPAllow = []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")}
	for _, o := range c.GASPPeers {
		u, _ := url.Parse(o)
		host := u.Hostname()
		if a, err := netip.ParseAddr(host); err == nil {
			c.GASPAllow = append(c.GASPAllow, netip.PrefixFrom(a.Unmap(), a.Unmap().BitLen()))
			continue
		}
		addrs, err := resolve(host)
		if err != nil || len(addrs) == 0 {
			errs = append(errs, errf("OVERLAY_GASP_PEERS names %s, which does not resolve: name the peer by address or set OVERLAY_GASP_ALLOW", host))
			continue
		}
		for _, a := range addrs {
			c.GASPAllow = append(c.GASPAllow, netip.PrefixFrom(a.Unmap(), a.Unmap().BitLen()))
		}
	}
	return errors.Join(errs...)
}

// origin checks a peer origin, http(s)://host[:port] with no path, and
// returns it without a trailing slash: the GASP client appends the route.
func origin(raw, name string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", errf("%s entry %q is not an origin (http://host:port, no path)", name, raw)
	}
	return u.Scheme + "://" + u.Host, nil
}

// prefix reads an address or a CIDR prefix of OVERLAY_GASP_ALLOW.
func prefix(raw string) (netip.Prefix, error) {
	if p, err := netip.ParsePrefix(raw); err == nil {
		return p.Masked(), nil
	}
	if a, err := netip.ParseAddr(raw); err == nil {
		a = a.Unmap()
		return netip.PrefixFrom(a, a.BitLen()), nil
	}
	return netip.Prefix{}, errf("OVERLAY_GASP_ALLOW entry %q is not an address or a prefix", raw)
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
