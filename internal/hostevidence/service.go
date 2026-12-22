package hostevidence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/hoststamp"
)

// stateFile is hoststamp's record in the home.
const stateFile = "host-stamps.json"

// Answer is GET /hostEvidence: hex of each sheet a carrier stands on, and
// of each carried topic's carrier, by topic name. overlay-bridge reads it
// (follow.go askEvidence).
type Answer struct {
	Sheets []string          `json:"sheets"`
	Topics map[string]string `json:"topics"`
	// Reclaim is how the coin of closed sheets is coming back to the pool;
	// absent when the record cannot be read.
	Reclaim *Reclaim `json:"reclaim,omitempty"`
	// SheetMinSats is the least one pool coin must hold to mint a sheet;
	// CanMint is whether the pool's largest coin holds it. Coins are not
	// combined.
	SheetMinSats uint64 `json:"sheetMinSats"`
	CanMint      bool   `json:"canMint"`
}

// Service keeps the engine's host evidence. It is safe for concurrent use.
type Service struct {
	host *hoststamp.Host
	home *opened
	log  *slog.Logger

	mu    sync.Mutex
	names map[[32]byte]string
	// cached is the last answer, until cachedAt + answerTTL.
	cached   *Answer
	cachedAt time.Time

	headers interface {
		CurrentHeight(context.Context) (uint32, error)
	}
	// height is the last tip the header source gave; 0 before the first.
	height atomic.Uint32
	// tipAt is when, in Unix nanoseconds, the header source last gave its
	// tip; 0 before the first.
	tipAt   atomic.Int64
	tipSaid time.Time
	// now is the clock; tests replace it.
	now func() time.Time

	// home is the home's directory; inbox puts the payments "fund" drops
	// there while the engine runs in the pool.
	dir   string
	inbox *inbox
	// minSats is Settings.SheetMinSats.
	minSats uint64
}

// tipStale is how old the last tip may be before its use is warned of
// loudly: sheets are then rotated by age late.
const tipStale = 30 * time.Minute

// tipAge is how long ago the header source last gave its tip; 0 before
// the first.
func (s *Service) tipAge() time.Duration {
	at := s.tipAt.Load()
	if at == 0 {
		return 0
	}
	return s.now().Sub(time.Unix(0, at))
}

// answerTTL is how long an answer is served again before it is built anew.
const answerTTL = 3 * time.Second

// readTip asks the header source for its tip and keeps it.
func (s *Service) readTip() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, err := s.headers.CurrentHeight(ctx)
	if err == nil && n == 0 {
		err = errors.New("the header source answered height 0")
	}
	if err != nil {
		return err
	}
	s.height.Store(n)
	s.tipAt.Store(s.now().UnixNano())
	return nil
}

// tip is hoststamp's Tip: the header source's tip, or the last one it gave
// when it cannot answer. Run starts hoststamp only after a first good
// read, so it is never 0 there. Evidence is presented however old the
// tip: a door judges a carrier's age itself. A tip older than tipStale is
// warned of loudly, at most once a minute.
func (s *Service) tip() uint32 {
	if err := s.readTip(); err != nil {
		age := s.tipAge()
		s.mu.Lock()
		if now := s.now(); now.Sub(s.tipSaid) >= time.Minute {
			s.tipSaid = now
			if age > tipStale {
				s.log.Warn(fmt.Sprintf("HOST STAMPS: no tip from the header source for %s; sheets are rotated by age late; doors with an age limit may refuse this host's evidence", age.Round(time.Second)),
					"height", s.height.Load(), "err", err.Error())
			} else {
				s.log.Warn("HOST STAMPS: the header source cannot give its tip; the last one is used", "height", s.height.Load(), "age", age.Round(time.Second).String(), "err", err.Error())
			}
		}
		s.mu.Unlock()
	}
	return s.height.Load()
}

// TopicID is the id a topic name is wanted under: SHA-256 of the name, as
// a door and the bridge compute it (shard-common objfmt.TopicID).
func TopicID(name string) [32]byte { return sha256.Sum256([]byte(name)) }

// Start opens the service from the settings get reads, or answers nil
// with the reason logged: no home (quietly), or a home that cannot run
// (loudly, HOST STAMPS OFF). It never stops the engine.
func Start(get func(string) string, log *slog.Logger) *Service {
	s, err := Load(get)
	if err != nil {
		if s.Home != "" && s.Exists() {
			log.Warn("HOST STAMPS OFF: the home exists and its settings do not load; the engine offers no host evidence", "home", s.Home, "err", err.Error())
		} else {
			log.Info("host stamps off", "why", err.Error())
		}
		return nil
	}
	if !s.Exists() {
		log.Info("host stamps off: no home (overlay-engine fund creates one)", "home", s.Home)
		return nil
	}
	svc, err := Open(s, log)
	if err != nil {
		log.Warn("HOST STAMPS OFF: the home exists and cannot run; the engine offers no host evidence", "home", s.Home, "err", err.Error(),
			"fix", "set "+EnvSettle+", "+EnvChain+" and OVERLAY_CHAIN_TRACKER_URL, and valid "+EnvMaxAge+" and "+EnvMinConf+", then restart")
		return nil
	}
	return svc
}

// EnabledGauge is 1 while host stamps run, 0 otherwise.
func EnabledGauge(namespace string, on bool) prometheus.Collector {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: namespace, Subsystem: "hoststamp", Name: "enabled",
		Help: "1 while the engine keeps host evidence from its host stamp home, 0 otherwise."})
	if on {
		g.Set(1)
	}
	return g
}

// Open opens the home in s and builds the service, or answers nil when
// there is no home: the engine then offers no evidence. A home that cannot
// reach the chain (no settlement leg or chain view) is an error, so the
// operator who funded it hears why nothing is minted.
func Open(s Settings, log *slog.Logger) (*Service, error) {
	if !s.Exists() {
		return nil, nil
	}
	note := func(format string, args ...any) { log.Info("host stamps: " + fmt.Sprintf(format, args...)) }
	l, err := s.legs(note)
	if err != nil {
		return nil, err
	}
	h, _, err := s.open(false)
	if err != nil {
		return nil, err
	}
	fundScript, err := h.e.Signer().FundScript()
	if err != nil {
		h.unlock()
		return nil, err
	}
	// An import a crash left half done is settled before hoststamp takes
	// from the pool.
	rctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	if n, err := reconcile(rctx, s.Home, h.e.Pool, l.chain, log.Warn); err != nil {
		log.Warn("HOST STAMPS: an interrupted fund import is not settled; its coin is not added until it is", "err", err.Error())
	} else if n > 0 {
		log.Info("host stamps: interrupted fund imports settled", "imports", n)
	}
	cancel()
	// fund.json is what "fund" pays while this engine holds the home; it
	// lives only as long as the lock.
	if err := writeFundInfo(s.Home, h.e); err != nil {
		_ = os.Remove(filepath.Join(s.Home, fundInfoFile))
		log.Warn("HOST STAMPS: fund.json cannot be written; overlay-engine fund cannot pay while the engine runs", "err", err.Error())
	}
	svc := &Service{log: log, names: map[[32]byte]string{}, headers: l.headers, now: time.Now, dir: s.Home, minSats: s.SheetMinSats()}
	svc.inbox = &inbox{home: s.Home, pool: h.e.Pool, spends: l.chain, now: func() time.Time { return svc.now() }, info: log.Info, warn: log.Warn,
		imp: func(ctx context.Context, txid string) (*bwallet.Import, error) {
			return bwallet.ImportTxid(ctx, txid, fundScript, l.chain, l.headers)
		}}
	host, err := newHost(s, h, l, svc.tip, 0, log)
	if err != nil {
		h.unlock()
		return nil, err
	}
	svc.host, svc.home = host, h
	return svc, nil
}

// newHost is the home's hoststamp.Host, its lines logged; a line that
// starts "HOSTSTAMP:" is a warning. proofWait bounds each wait for a
// block; 0 is hoststamp.DefaultProofWait.
func newHost(s Settings, h *opened, l *legs, tip func() uint32, proofWait time.Duration, log *slog.Logger) (*hoststamp.Host, error) {
	return hoststamp.New(hoststamp.Config{
		Home: h.e, Signer: h.e.Signer(), State: filepath.Join(s.Home, stateFile),
		Settler: l.settler, Chain: l.chain, Tip: tip, MaxAge: s.MaxAge, MinConf: s.MinConf,
		ReclaimMargin: reclaimMargin, ProofWait: proofWait, Stamps: s.Stamps, Sats: s.Sats,
		Note: func(format string, args ...any) {
			msg := fmt.Sprintf(format, args...)
			if strings.HasPrefix(msg, "HOSTSTAMP:") {
				if strings.Contains(msg, "no spendable output") {
					log.Warn(msg, "fix", noCoinFix(s.SheetMinSats()))
					return
				}
				log.Warn(msg)
				return
			}
			log.Info(msg)
		},
	})
}

// noCoinFix is what an operator does about a pool with no coin large
// enough for a sheet.
func noCoinFix(need uint64) string {
	return fmt.Sprintf("a sheet needs one coin of at least %d sat and coins are not combined: pay one that large with overlay-engine fund, or lower %s or %s", need, EnvStamps, EnvSats)
}

// largestPoolCoin is the largest coin in the pool, spendable or not.
func largestPoolCoin(p *bwallet.Pool) uint64 {
	var largest uint64
	for _, o := range p.Outputs() {
		largest = max(largest, o.Satoshis)
	}
	return largest
}

// Close removes fund.json and releases the home.
func (s *Service) Close() {
	if s != nil && s.home != nil {
		_ = os.Remove(filepath.Join(s.dir, fundInfoFile))
		s.home.unlock()
	}
}

// Run keeps the evidence until ctx ends. It puts what "fund" drops in the
// inbox in the pool, once at start and every inboxEvery.
func (s *Service) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { s.runInbox(ctx) })
	addr, _ := s.home.e.FundAddress(s.home.e.Mainnet)
	s.log.Info("host stamps ON: the engine keeps evidence for the topics it carries",
		"identity", s.home.e.Signer().IdentityHex(), "fund_address", addr,
		"pool_sats", s.home.e.Pool.Balance(), "pool_coins", s.home.e.Pool.Count())
	if s.home.e.Pool.Count() == 0 {
		s.log.Warn("HOST STAMPS: the home holds no coin; nothing is minted until it is funded (overlay-engine fund)")
	} else if largestPoolCoin(s.home.e.Pool) < s.minSats {
		s.log.Warn("HOST STAMPS: no pool coin can mint a sheet", "largest_coin_sats", largestPoolCoin(s.home.e.Pool), "fix", noCoinFix(s.minSats))
	}
	// No sheet is minted or judged by age before the tip is known.
	for s.readTip() != nil {
		s.log.Warn("HOST STAMPS: waiting for the header source's tip before minting")
		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Second):
		}
	}
	s.host.Run(ctx)
}

// runInbox drains the fund inbox at start and every inboxEvery until ctx
// ends.
func (s *Service) runInbox(ctx context.Context) {
	t := time.NewTicker(inboxEvery)
	defer t.Stop()
	for {
		s.inbox.drain(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// SetTopics names the topics the engine carries now: each gets evidence.
func (s *Service) SetTopics(names []string) {
	ids := make([][32]byte, 0, len(names))
	byID := make(map[[32]byte]string, len(names))
	for _, n := range names {
		id := TopicID(n)
		byID[id] = n
		ids = append(ids, id)
	}
	s.mu.Lock()
	s.names = byID
	s.cached = nil
	s.mu.Unlock()
	s.host.Want(ids)
}

// Answer is the evidence now, built at most every answerTTL.
func (s *Service) Answer() Answer {
	s.mu.Lock()
	if s.cached != nil && time.Since(s.cachedAt) < answerTTL {
		a := *s.cached
		s.mu.Unlock()
		return a
	}
	s.mu.Unlock()
	a := s.build()
	s.mu.Lock()
	s.cached, s.cachedAt = &a, time.Now()
	s.mu.Unlock()
	return a
}

func (s *Service) build() Answer {
	sheets, carriers := s.host.Evidence()
	a := Answer{Sheets: make([]string, 0, len(sheets)), Topics: make(map[string]string, len(carriers)), SheetMinSats: s.minSats}
	if s.home != nil {
		a.CanMint = largestPoolCoin(s.home.e.Pool) >= s.minSats
	}
	for _, b := range sheets {
		a.Sheets = append(a.Sheets, hex.EncodeToString(b))
	}
	if rc, err := reclaimStatus(s.dir); err == nil {
		a.Reclaim = &rc
	} else {
		s.log.Warn("HOST STAMPS: the reclaim status cannot be read", "err", err.Error())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, c := range carriers {
		if n, ok := s.names[id]; ok {
			a.Topics[n] = hex.EncodeToString(c)
		}
	}
	return a
}

// Topics are the topic names the service wants, sorted.
func (s *Service) Topics() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.names))
	for _, n := range s.names {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

// Collector is the service's gauges, under namespace.
func (s *Service) Collector(namespace string) prometheus.Collector {
	return &collector{s: s,
		pool: prometheus.NewDesc(prometheus.BuildFQName(namespace, "hoststamp", "pool_sats"),
			"Satoshis in the host stamp home's pool: what pays for new sheets.", nil, nil),
		carriers: prometheus.NewDesc(prometheus.BuildFQName(namespace, "hoststamp", "carriers"),
			"Carried topics with a live host stamp carrier.", nil, nil),
		sheets: prometheus.NewDesc(prometheus.BuildFQName(namespace, "hoststamp", "sheets"),
			"Sheets of host stamps the live carriers stand on.", nil, nil),
		tipAge: prometheus.NewDesc(prometheus.BuildFQName(namespace, "hoststamp", "tip_age_seconds"),
			"Seconds since the header source last gave its tip; 0 before the first. Sheets are rotated by age from it.", nil, nil),
		reclaim: prometheus.NewDesc(prometheus.BuildFQName(namespace, "hoststamp", "reclaim_sats"),
			"Satoshis of closed sheets' stamps, by state: inflight (a reclaim sent, not mined), waiting (not back yet), reclaimed (back in the pool), abandoned (lost).", []string{"state"}, nil),
		inFlight: prometheus.NewDesc(prometheus.BuildFQName(namespace, "hoststamp", "reclaims_in_flight"),
			"Reclaims of host stamps sent and not yet seen mined (0 or 1).", nil, nil),
	}
}

type collector struct {
	s                              *Service
	pool, carriers, sheets, tipAge *prometheus.Desc
	reclaim, inFlight              *prometheus.Desc
}

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.pool
	ch <- c.carriers
	ch <- c.sheets
	ch <- c.tipAge
	ch <- c.reclaim
	ch <- c.inFlight
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	a := c.s.Answer()
	ch <- prometheus.MustNewConstMetric(c.pool, prometheus.GaugeValue, float64(c.s.home.e.Pool.Balance()))
	ch <- prometheus.MustNewConstMetric(c.carriers, prometheus.GaugeValue, float64(len(a.Topics)))
	ch <- prometheus.MustNewConstMetric(c.sheets, prometheus.GaugeValue, float64(len(a.Sheets)))
	ch <- prometheus.MustNewConstMetric(c.tipAge, prometheus.GaugeValue, c.s.tipAge().Seconds())
	if rc := a.Reclaim; rc != nil {
		for st, v := range map[string]uint64{"inflight": rc.InFlightSats, "waiting": rc.WaitingSats, "reclaimed": rc.ReclaimedSats, "abandoned": rc.AbandonedSats} {
			ch <- prometheus.MustNewConstMetric(c.reclaim, prometheus.GaugeValue, float64(v), st)
		}
		n := 0.0
		if rc.InFlight {
			n = 1
		}
		ch <- prometheus.MustNewConstMetric(c.inFlight, prometheus.GaugeValue, n)
	}
}
