package hostevidence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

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
}

// Service keeps the engine's host evidence. It is safe for concurrent use.
type Service struct {
	host *hoststamp.Host
	home *opened
	log  *slog.Logger

	mu    sync.Mutex
	names map[[32]byte]string
}

// TopicID is the id a topic name is wanted under: SHA-256 of the name, as
// a door and the bridge compute it (shard-common objfmt.TopicID).
func TopicID(name string) [32]byte { return sha256.Sum256([]byte(name)) }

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
	tip := func() uint32 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		n, _ := l.headers.CurrentHeight(ctx)
		return n
	}
	host, err := hoststamp.New(hoststamp.Config{
		Home: h.e, Signer: h.e.Signer(), State: filepath.Join(s.Home, stateFile),
		Settler: l.settler, Chain: l.chain, Tip: tip, MaxAge: s.MaxAge, MinConf: s.MinConf,
		Note: func(format string, args ...any) {
			msg := fmt.Sprintf(format, args...)
			if len(msg) > 10 && msg[:10] == "HOSTSTAMP:" {
				log.Warn(msg)
				return
			}
			log.Info(msg)
		},
	})
	if err != nil {
		h.unlock()
		return nil, err
	}
	return &Service{host: host, home: h, log: log, names: map[[32]byte]string{}}, nil
}

// Close releases the home.
func (s *Service) Close() {
	if s != nil && s.home != nil {
		s.home.unlock()
	}
}

// Run keeps the evidence until ctx ends.
func (s *Service) Run(ctx context.Context) {
	addr, _ := s.home.e.FundAddress(s.home.e.Mainnet)
	s.log.Info("host stamps ON: the engine keeps evidence for the topics it carries",
		"identity", s.home.e.Signer().IdentityHex(), "fund_address", addr,
		"pool_sats", s.home.e.Pool.Balance(), "pool_coins", s.home.e.Pool.Count())
	if s.home.e.Pool.Count() == 0 {
		s.log.Warn("HOST STAMPS: the home holds no coin; nothing is minted until it is funded (overlay-engine fund) and the engine restarted")
	}
	s.host.Run(ctx)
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
	s.mu.Unlock()
	s.host.Want(ids)
}

// Answer is the evidence now.
func (s *Service) Answer() Answer {
	sheets, carriers := s.host.Evidence()
	a := Answer{Sheets: make([]string, 0, len(sheets)), Topics: make(map[string]string, len(carriers))}
	for _, b := range sheets {
		a.Sheets = append(a.Sheets, hex.EncodeToString(b))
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
	}
}

type collector struct {
	s                      *Service
	pool, carriers, sheets *prometheus.Desc
}

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.pool
	ch <- c.carriers
	ch <- c.sheets
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	a := c.s.Answer()
	ch <- prometheus.MustNewConstMetric(c.pool, prometheus.GaugeValue, float64(c.s.home.e.Pool.Balance()))
	ch <- prometheus.MustNewConstMetric(c.carriers, prometheus.GaugeValue, float64(len(a.Topics)))
	ch <- prometheus.MustNewConstMetric(c.sheets, prometheus.GaugeValue, float64(len(a.Sheets)))
}
