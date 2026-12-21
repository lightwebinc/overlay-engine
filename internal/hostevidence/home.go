// Package hostevidence is the engine's host stamps (1bsv-ops
// docs/design/service/host-stamps.md, H4): a home of the engine's own,
// funded from the operator's BRC-100 wallet, from which bcommon's hoststamp
// keeps a sheet of open stamps and a carrier for each topic the engine
// carries. GET /hostEvidence answers them, for the bridge beside the engine
// to present upward.
//
// The home is opened at start only when it exists. Without one the engine
// offers no evidence, and nothing else changes.
package hostevidence

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/homelock"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/publish"
)

// Originator is the name the home's wallet calls are made under.
const Originator = "overlay-engine"

// Profile is the home's wallet profile. Its fund derivation is frozen: a
// change strands the coin paid to the old key.
var Profile = bwallet.Profile{
	FundProtocol:   wallet.Protocol{SecurityLevel: wallet.SecurityLevelEveryApp, Protocol: "overlay engine host stamps"},
	FundKeyID:      "fund",
	FundBasket:     "overlay engine host stamps",
	Version:        "overlay-engine-hoststamp-1",
	LegacyPoolFile: "overlay-engine-hoststamp-pool.json",
}

// The settings, all optional. The home is OVERLAY_HOSTSTAMP_HOME, else the
// directory "hoststamp" beside the store's index.
const (
	EnvHome    = "OVERLAY_HOSTSTAMP_HOME"
	EnvSettle  = "OVERLAY_HOSTSTAMP_SETTLE"
	EnvChain   = "OVERLAY_HOSTSTAMP_CHAIN"
	EnvMaxAge  = "OVERLAY_HOSTSTAMP_MAX_AGE"
	EnvMinConf = "OVERLAY_HOSTSTAMP_MIN_CONF"
	envIndex   = "OVERLAY_STORE_INDEX"
	envNetwork = "OVERLAY_CHAIN_NETWORK"
)

// Settings is where the home is and what it reaches the chain through.
type Settings struct {
	// Home is the home's directory.
	Home string
	// Settle is where a sheet or a withdrawal is mined (publish.ParseSettler:
	// rpc:URL, arcade:URL or arc:URL); Chain the chain view a sheet's fate
	// and a payment are asked of (nodeapi.ParseChain: asset:URL, woc:main).
	// Headers is the engine's own header source (OVERLAY_CHAIN_TRACKER_URL).
	Settle, Chain, Headers string
	// Mainnet is whether the fund address is a mainnet one.
	Mainnet bool
	// MaxAge and MinConf are the strictest door's host policy, in blocks;
	// 0 is none.
	MaxAge, MinConf uint32
}

// Load reads the settings.
func Load(get func(string) string) (Settings, error) {
	v := func(n string) string { return strings.TrimSpace(get(n)) }
	s := Settings{Home: v(EnvHome), Settle: v(EnvSettle), Chain: v(EnvChain), Headers: v(headers.HostSourceEnv)}
	net := v(envNetwork)
	s.Mainnet = net == "" || net == "main"
	if s.Home == "" {
		idx := v(envIndex)
		u, err := url.Parse(idx)
		if idx == "" || err != nil || u.Path == "" {
			return s, fmt.Errorf("%s is not set, and %s names no directory to put it beside", EnvHome, envIndex)
		}
		s.Home = filepath.Join(filepath.Dir(filepath.Clean(u.Path)), "hoststamp")
	}
	if !filepath.IsAbs(s.Home) {
		return s, fmt.Errorf("%s %q is not an absolute path", EnvHome, s.Home)
	}
	for _, f := range []struct {
		name string
		to   *uint32
	}{{EnvMaxAge, &s.MaxAge}, {EnvMinConf, &s.MinConf}} {
		if x := v(f.name); x != "" {
			n, err := strconv.ParseUint(x, 10, 32)
			if err != nil {
				return s, fmt.Errorf("%s %q is not a number of blocks", f.name, x)
			}
			*f.to = uint32(n)
		}
	}
	return s, nil
}

// Exists reports whether the home has been created.
func (s Settings) Exists() bool {
	_, err := os.Stat(filepath.Join(s.Home, "identity.json"))
	return err == nil
}

// opened is a locked home.
type opened struct {
	home   string
	e      *bwallet.Embedded
	unlock func()
}

// ErrNoHome is a home that does not exist.
var ErrNoHome = errors.New("no host stamp home")

// open locks the home and opens its wallet; with create, a home that does
// not exist is created.
func (s Settings) open(create bool) (*opened, bool, error) {
	if !s.Exists() && !create {
		return nil, false, fmt.Errorf("%w at %s: fund it first (overlay-engine fund)", ErrNoHome, s.Home)
	}
	if err := os.MkdirAll(s.Home, 0o700); err != nil {
		return nil, false, err
	}
	unlock, err := homelock.Lock(context.Background(), s.Home, homelock.Options{})
	if errors.Is(err, homelock.ErrInUse) {
		return nil, false, fmt.Errorf("the host stamp home %s is in use: a running engine holds it; stop the engine, then run this again: %w", s.Home, err)
	}
	if err != nil {
		return nil, false, err
	}
	var e *bwallet.Embedded
	created := false
	if s.Exists() {
		e, err = bwallet.Open(s.Home, Profile)
	} else {
		e, err = bwallet.Create(s.Home, Profile)
		created = true
	}
	if err != nil {
		unlock()
		return nil, false, fmt.Errorf("the host stamp home %s: %w", s.Home, err)
	}
	e.Originator, e.Mainnet = Originator, s.Mainnet
	return &opened{home: s.Home, e: e, unlock: unlock}, created, nil
}

// legs are the chain parts the home needs to mint and pay.
type legs struct {
	headers *headers.Client
	chain   *nodeapi.Sources
	settler publish.Settler
}

// ErrNoChain is a home that cannot reach the chain: no settlement leg or
// no chain view set.
var ErrNoChain = errors.New("host stamps need " + EnvSettle + " and " + EnvChain)

func (s Settings) legs(note func(string, ...any)) (*legs, error) {
	if s.Settle == "" || s.Chain == "" {
		return nil, ErrNoChain
	}
	if s.Headers == "" {
		return nil, errors.New("host stamps need " + headers.HostSourceEnv)
	}
	hc, err := headers.NewSource(s.Headers)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", headers.HostSourceEnv, err)
	}
	chain, err := nodeapi.ParseChain(s.Chain, nodeapi.ChainOptions{Headers: hc})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", EnvChain, err)
	}
	settler, _, err := publish.ParseSettler(s.Settle, publish.SettleOptions{RPCID: Originator, Spends: chain, Note: note})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", EnvSettle, err)
	}
	return &legs{headers: hc, chain: chain, settler: settler}, nil
}
