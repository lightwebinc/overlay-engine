// Package module is how an application mounts its topic managers and lookup
// services in the Go overlay engine.
//
// It replaces the TypeScript host's Module/ModuleHost loader. Go has no
// runtime module loading worth using, so a module is compiled in: its package
// calls Register from init, the binary imports it, and OVERLAY_MODULES names
// which registered modules this host mounts. Each module is a thin adapter
// over its application's Go core: it holds no admission or lookup logic of its
// own that the core does not already hold.
//
// The interfaces are upstream's (go-overlay-services pkg/core/engine)
// unchanged, so a manager written here runs on any host of that engine.
package module

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// Host is what a module is handed when it is built.
type Host struct {
	// Topics are the topics this host carries (OVERLAY_TOPICS). A module may
	// claim only topics in this list.
	Topics []string
	// Storage is the engine's storage, for lookup services that answer from
	// it rather than from an index of their own.
	Storage engine.Storage
	// Registerer is the host's metrics registry; a module's families use its
	// own prefix (bstore_, bbox_ ...), never overlay_go_.
	Registerer prometheus.Registerer
	Log        *slog.Logger
}

// Module is what a factory returns: managers keyed by tm_* topic name and
// lookup services keyed by ls_* name.
type Module struct {
	TopicManagers  map[string]engine.TopicManager
	LookupServices map[string]engine.LookupService
}

// Factory builds a module for one host.
type Factory func(h Host) (Module, error)

var (
	mu       sync.Mutex
	registry = map[string]Factory{}
)

// Register makes a module available under name. Call it from init. A name
// registered twice panics: two modules under one name is a build error.
func Register(name string, f Factory) {
	mu.Lock()
	defer mu.Unlock()
	if _, dup := registry[name]; dup {
		panic(fmt.Sprintf("module: %q registered twice", name))
	}
	registry[name] = f
}

// Registered lists registered module names, sorted.
func Registered() []string {
	mu.Lock()
	defer mu.Unlock()
	out := make([]string, 0, len(registry))
	for n := range registry {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Mounted is the result of Mount: what the engine is built with.
type Mounted struct {
	TopicManagers  map[string]engine.TopicManager
	LookupServices map[string]engine.LookupService
	// Owner says which module mounted each topic and lookup name.
	Owner map[string]string
}

// Mount builds the named modules in order and merges them. It refuses rather
// than resolves every conflict, and it refuses a carried topic with no
// manager: a host must never admit a topic under a manager nobody chose.
//   - a name not registered;
//   - a topic outside h.Topics, or claimed by two modules;
//   - a lookup name claimed by two modules;
//   - a carried topic no module claims.
func Mount(names []string, h Host, m *metrics.Metrics) (*Mounted, error) {
	carried := map[string]bool{}
	for _, t := range h.Topics {
		carried[t] = true
	}
	out := &Mounted{TopicManagers: map[string]engine.TopicManager{}, LookupServices: map[string]engine.LookupService{}, Owner: map[string]string{}}
	for _, name := range names {
		mu.Lock()
		f, ok := registry[name]
		mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("module %q is not compiled into this binary (have: %v)", name, Registered())
		}
		mod, err := f(h)
		if err != nil {
			return nil, fmt.Errorf("module %q: %w", name, err)
		}
		for topic, tm := range mod.TopicManagers {
			if !carried[topic] {
				return nil, fmt.Errorf("module %q claims topic %q, which this host does not carry", name, topic)
			}
			if prev, dup := out.Owner[topic]; dup {
				return nil, fmt.Errorf("topic %q claimed by both %q and %q", topic, prev, name)
			}
			out.TopicManagers[topic] = instrument(topic, tm, m, h.Log)
			out.Owner[topic] = name
		}
		for ls, svc := range mod.LookupServices {
			if prev, dup := out.Owner[ls]; dup {
				return nil, fmt.Errorf("lookup service %q claimed by both %q and %q", ls, prev, name)
			}
			out.LookupServices[ls] = svc
			out.Owner[ls] = name
		}
	}
	for _, t := range h.Topics {
		if _, ok := out.TopicManagers[t]; !ok {
			return nil, fmt.Errorf("topic %q is carried but no mounted module manages it (OVERLAY_MODULES)", t)
		}
	}
	return out, nil
}

// timedManager times IdentifyAdmissibleOutputs as the admit stage and counts
// a manager error as a topic failure.
type timedManager struct {
	engine.TopicManager
	topic string
	m     *metrics.Metrics
	log   *slog.Logger
}

func instrument(topic string, tm engine.TopicManager, m *metrics.Metrics, log *slog.Logger) engine.TopicManager {
	if m == nil {
		return tm
	}
	return &timedManager{TopicManager: tm, topic: topic, m: m, log: log}
}

func (t *timedManager) IdentifyAdmissibleOutputs(ctx context.Context, beef *transaction.Beef, txid *chainhash.Hash, previousCoins []uint32) (overlay.AdmittanceInstructions, error) {
	start := time.Now()
	ai, err := t.TopicManager.IdentifyAdmissibleOutputs(ctx, beef, txid, previousCoins)
	metrics.StagesFrom(ctx).Add(metrics.StageAdmit, time.Since(start))
	if err != nil {
		t.m.TopicFailures.WithLabelValues(t.topic).Inc()
		if t.log != nil {
			t.log.Warn("topic admission failed", "topic", t.topic, "txid", txid.String(), "err", err)
		}
	}
	return ai, err
}
