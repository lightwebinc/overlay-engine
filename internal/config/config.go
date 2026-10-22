// Package config reads the host's configuration from the environment. The
// names follow the TypeScript host's (OVERLAY_*) wherever the meaning is the
// same, so one EnvironmentFile reads the same to an operator on either host.
// It refuses rather than guesses: a malformed value stops the host before
// the port opens.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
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

	MongoURI      string
	MongoDatabase string
	// MongoLease is how long an unresolved admission attempt holds its
	// operation before reconciliation may fence it aborted; 0 is upstream's
	// default (2 min). It must exceed the store's transaction plus commit
	// timeouts (30 s).
	MongoLease time.Duration

	// ChainTrackerURL is the overlay-bridge header API origin.
	ChainTrackerURL string
	// Network selects pkg/spv's activation heights and names the storage scope.
	Network     spv.Network
	GenesisHash string
	NodeID      string

	Finality       spv.FinalityPolicy
	VerifyTimeout  time.Duration
	MinFeeSatPerKB uint64

	ReconcileDepth uint32
	ReconcileEvery time.Duration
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

	c.MongoURI, err = req("OVERLAY_MONGO_URI")
	errs = append(errs, err)
	c.MongoDatabase = opt("OVERLAY_MONGO_DATABASE", "overlay")
	if v := opt("OVERLAY_MONGO_LEASE_SECONDS", ""); v != "" {
		secs, lerr := uintIn(v, "OVERLAY_MONGO_LEASE_SECONDS", 31, 86400)
		errs = append(errs, lerr)
		c.MongoLease = time.Duration(secs) * time.Second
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
		errs = append(errs, errf("OVERLAY_GENESIS_HASH is required on network %q: it scopes every stored record", c.Network))
	case !hash64.MatchString(c.GenesisHash):
		errs = append(errs, errf("OVERLAY_GENESIS_HASH %q is not 64 hex characters", c.GenesisHash))
	}
	host, _ := os.Hostname()
	c.NodeID = opt("OVERLAY_NODE_ID", host)
	if c.NodeID == "" {
		errs = append(errs, errf("OVERLAY_NODE_ID is required (no hostname to default to)"))
	}

	c.Finality, err = spv.ParseFinality(opt("OVERLAY_SPV_FINALITY", ""))
	if err != nil {
		err = errf("OVERLAY_SPV_FINALITY: %v", err)
	}
	errs = append(errs, err)
	ms, err := uintIn(opt("OVERLAY_VERIFY_TIMEOUT_MS", "5000"), "OVERLAY_VERIFY_TIMEOUT_MS", 1, 60_000)
	errs = append(errs, err)
	c.VerifyTimeout = time.Duration(ms) * time.Millisecond
	c.MinFeeSatPerKB, err = uintIn(opt("OVERLAY_MIN_FEE_SAT_PER_KB", "0"), "OVERLAY_MIN_FEE_SAT_PER_KB", 0, 1_000_000)
	errs = append(errs, err)
	depth, err := uintIn(opt("OVERLAY_RECONCILE_DEPTH", "10"), "OVERLAY_RECONCILE_DEPTH", 0, 1000)
	errs = append(errs, err)
	c.ReconcileDepth = uint32(depth) //nolint:gosec // bounded above
	secs, err := uintIn(opt("OVERLAY_RECONCILE_POLL_SECONDS", "30"), "OVERLAY_RECONCILE_POLL_SECONDS", 1, 86400)
	errs = append(errs, err)
	c.ReconcileEvery = time.Duration(secs) * time.Second

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return c, nil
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
