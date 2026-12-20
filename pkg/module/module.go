// Package module is how an application mounts its topic managers and lookup
// services in the Go overlay engine.
//
// It does what the TypeScript reference host's Module/ModuleHost loader
// does. Go has no
// runtime module loading worth using, so a module is compiled in: its package
// calls Register from init, the binary imports it, and OVERLAY_MODULES names
// which registered modules this host mounts. Each module is a thin adapter
// over its application's Go core: it holds no admission or lookup logic of its
// own that the core does not already hold.
//
// The interfaces a module satisfies are bcommon's engine-neutral contract
// (github.com/lightwebinc/bcommon/module: TopicManager, LookupService and
// their payloads, Host, Module). A module written to that contract imports no
// engine; this package holds the registry, the runtime Host it is built with,
// and the adapters that make a contract manager an engine.TopicManager and a
// contract service an engine.LookupService.
package module

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/safe"
)

// Host is what a module is handed when it is built: the runtime this engine
// offers beyond the contract. Contract gives the contract's view of it.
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
	// Getenv reads the module's settings: the host's settings source, which
	// a reload reads afresh (OVERLAY_ENV_FILE). Nil reads the process
	// environment. A module reads its settings while it is built: a reload
	// keeps an instance whose build-time reads are unchanged (Reusable), so a
	// setting read later is neither compared nor refreshed.
	//
	// A module whose topics follow the host's list reads it through
	// CarriedTopics, never the Topics field, so a change of the list builds it
	// again.
	Getenv func(string) string
	// usedTopics is set by CarriedTopics, for Build.
	usedTopics *bool
	// changes is set by TakeChanges, for Build.
	changes *changes
	// Background is the life of the module's background work (a terms
	// route, a retention tick): its context ends when the host closes, and
	// the host waits for what Go started before it closes its storage. Nil
	// in a test that builds a Host by hand; Go then runs fn under a context
	// that never ends.
	Background *Background
	// Guard recovers and reports a panic in the module's code (its factory,
	// its background work, its managers and services), so it ends that call
	// and not the host. Nil recovers and logs without counting.
	Guard *safe.Guard
	// name is the module being built, set by Build.
	name string
}

// Background is the life of the modules' background work on one host.
type Background struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// The failed mark of the module this life belongs to. Work started
	// while the module is being built can panic before Build returns: the
	// mark is held here until Build publishes it (live), so the clear that
	// a successful build makes cannot erase a panic that came first.
	markMu  sync.Mutex
	failed  bool
	live    bool
	retired bool
}

// fail records that a background function ended in a panic and, once the
// module is live, marks it failed.
func (b *Background) fail(g *safe.Guard, name string) {
	b.markMu.Lock()
	defer b.markMu.Unlock()
	b.failed = true
	if b.live {
		g.SetFailed(name, true)
	}
}

// publish makes the module live and sets its mark from its own background
// work: failed if any of it already panicked, cleared otherwise.
func (b *Background) publish(g *safe.Guard, name string) {
	b.markMu.Lock()
	defer b.markMu.Unlock()
	if b.retired {
		return
	}
	b.live = true
	g.SetFailed(name, b.failed)
}

// NewBackground starts a background life.
func NewBackground() *Background {
	ctx, cancel := context.WithCancel(context.Background())
	return &Background{ctx: ctx, cancel: cancel}
}

// CarriedTopics is Topics, for a module whose topics follow the host's list
// (anytx): reading it through here marks the module to be built again when
// the list changes (Instance.Reusable).
func (h Host) CarriedTopics() []string {
	if h.usedTopics != nil {
		*h.usedTopics = true
	}
	return h.Topics
}

// Change is a change of settings that a built module takes in place on a
// reload, without being built again (TakeChanges).
type Change interface {
	// Module is the module under the new settings. The host merges it
	// before Apply, and Apply runs only if the merge holds.
	Module() Module
	// Topics are the topics the change adds, whose unspent rows Apply is
	// handed, read the way a restore reads them. Each must be managed by
	// Module and not by the module as it runs: the host builds the module
	// afresh otherwise, so it never hands a module rows it already holds.
	Topics() []string
	// Apply makes the change. It forgets what the module held for the
	// topics Module no longer manages (the host tells it nothing of them),
	// and takes in the rows of Topics.
	//
	// The host holds admissions from before it reads the rows until Apply
	// returns, so no admission reaches the module meanwhile. Everything else
	// may run concurrently with Apply, and the module must make its change
	// safe against it: lookups (the previous layer goes on answering them),
	// a topic manager's Precheck (the pipeline runs it before the hold's
	// gate), and the module's own background work, which is not stopped.
	//
	// A failed Apply may leave the module half changed, so the host then
	// builds it afresh.
	Apply(ctx context.Context, rows []bmodule.Output, seam bmodule.RestoreStorage) (int, error)
}

// Changer turns new settings into a Change. It returns nil when it cannot
// take them in place, and the host then builds the module afresh. It
// returns an error for settings a new build would refuse; the reload then
// fails and nothing changes. It must not change the module: only Apply does.
type Changer func(getenv func(string) string) (Change, error)

type changes struct {
	keys []string
	fn   Changer
}

// TakeChanges says the module can take, in place, a change of the settings
// in keys and nothing else: a reload that changes only those calls fn
// instead of building the module again. The module keeps its background
// work and its in-memory index, so the time a change takes is the change's
// own, not a restore of everything the module holds. Any other change, and
// a module that reads the host's list (CarriedTopics) when the list
// changes, is built afresh.
func (h Host) TakeChanges(keys []string, fn Changer) {
	if h.changes != nil {
		*h.changes = changes{keys: slices.Clone(keys), fn: fn}
	}
}

// Env is the settings reader a module is built with: Getenv, else the
// process environment.
func (h Host) Env() func(string) string {
	if h.Getenv != nil {
		return h.Getenv
	}
	return os.Getenv
}

// Go runs fn in a goroutine under the host's background context. A panic in
// fn ends fn alone: it is recovered, logged and counted (Guard), and the
// module is marked failed (overlay_go_module_failed) while the host, the
// module's managers and services, and every other module go on. fn is not
// run again: what it left half done is the module's to know, so the module
// is started afresh by a restart or by a reload that rebuilds it.
func (h Host) Go(fn func(ctx context.Context)) {
	b := h.Background
	if b == nil {
		go h.background(context.Background(), nil, fn)
		return
	}
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		h.background(b.ctx, b, fn)
	}()
}

func (h Host) background(ctx context.Context, b *Background, fn func(ctx context.Context)) {
	name := h.name
	if name == "" {
		name = "unnamed"
	}
	if h.Guard.Do(name, "background", func() { fn(ctx) }) != nil {
		if b == nil {
			h.Guard.SetFailed(name, true)
			return
		}
		b.fail(h.Guard, name)
	}
}

// Stop ends the background context and waits, at most wait, for every
// function Go started to return. It reports whether they all did.
func (b *Background) Stop(wait time.Duration) bool {
	if b == nil {
		return true
	}
	// A stopped life no longer speaks for its module: work that ignores
	// the cancel and panics later must not mark the instance built after it.
	b.markMu.Lock()
	b.live = false
	b.retired = true
	b.markMu.Unlock()
	b.cancel()
	done := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(wait):
		return false
	}
}

// Contract is the bcommon module.Host this runtime host presents to a module
// written against the contract alone: its log and metrics, nothing of the
// engine.
func (h Host) Contract() bmodule.Host {
	return &contractHost{log: h.Log, metrics: newHostMetrics(h.Registerer)}
}

// Module is what a factory returns: the contract's Module, managers keyed by
// tm_* topic name and lookup services keyed by ls_* name.
type Module = bmodule.Module

// Factory builds a module for one host.
type Factory func(h Host) (Module, error)

// Adapt makes a Factory of a contract factory, for a module that needs
// nothing of the runtime Host beyond the contract.
func Adapt(f bmodule.Factory) Factory {
	return func(h Host) (Module, error) { return f(h.Contract()) }
}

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
	// Restorers are the mounted lookup services that rebuild an index at
	// startup, by name. Restore runs them.
	Restorers map[string]bmodule.Restorer
	// RestoreTopics are, by restorer name, the topics its module manages:
	// the rows Restore hands it. None (a module that manages no topic) is
	// every carried topic.
	RestoreTopics map[string][]string
	// Replayers are, by topic, the replayer of the module that manages the
	// topic: its lookup service that is a bcommon module.Replayer (the
	// first by name, if it has two). Catch-up asks it for the topics GASP
	// never carries.
	Replayers map[string]bmodule.Replayer
	// Prechecks are, by topic, the managers that are Prechecker.
	Prechecks map[string]Prechecker
	// Instances are the modules mounted, in order.
	Instances []*Instance
}

// Prechecker is a contract topic manager whose verdict reads nothing the
// topic holds but the previous coins (bstore's records manager): the host
// calls Precheck with the submission's context (bcommon
// module.WithSubmission) before it takes the topic's lock, and hands the
// context Precheck returns down to IdentifyAdmissibleOutputs under the lock,
// where the manager finishes the verdict it left there. Precheck must count,
// log and store nothing: the host may never show the manager the
// transaction (a duplicate, an earlier refusal). A manager implements it
// without importing this package; the method is the contract.
type Prechecker = bmodule.Prechecker

// Instance is one built module: what its factory returned, the life of its
// background work, and what it read to be built. A reload keeps an instance
// whose settings did not change (Reusable), with its in-memory index and its
// background work running, and builds only the others.
type Instance struct {
	Name   string
	Module Module
	BG     *Background
	// Reads are the settings the factory read, with the values read.
	Reads map[string]string
	// UsedTopics: the factory read the host's topic list (CarriedTopics).
	UsedTopics bool
	// Fresh: built for this host, so its lookups restore their indexes;
	// false for an instance kept from the previous host.
	Fresh bool
	// changes: what the module said it takes in place (TakeChanges).
	changes changes
	// guard is the Guard the instance was built under.
	guard *safe.Guard
	// pending is the change a reload applies to this instance, and applied
	// says it ran (ApplyChanges).
	pending Change
	applied bool
}

// Applied is whether a change was applied to the instance: the module's
// state is the new settings', whatever its Module says.
func (i *Instance) Applied() bool { return i.applied }

// Changed is the instance as it is under the settings get reads, taken in
// place: nil when the change is not one the module takes (Reusable is false
// and a setting outside the module's TakeChanges keys changed, or the module
// returned nil), else a new Instance sharing this one's background work,
// with the change pending for ApplyChanges. An error is settings a new
// build would refuse. The instance itself is never changed.
func (i *Instance) Changed(get func(string) string, topicsChanged bool) (*Instance, error) {
	if i.changes.fn == nil || (i.UsedTopics && topicsChanged) {
		return nil, nil
	}
	for k, v := range i.Reads {
		if !i.sameRead(k, v, get(k)) && !slices.Contains(i.changes.keys, k) {
			return nil, nil
		}
	}
	reads := map[string]string{}
	var mu sync.Mutex
	rec := func(k string) string {
		v := get(k)
		mu.Lock()
		reads[k] = v
		mu.Unlock()
		return v
	}
	var ch Change
	var err error
	if perr := i.guard.Do(i.Name, "change", func() { ch, err = i.changes.fn(rec) }); perr != nil {
		err = perr
	}
	if err != nil || ch == nil {
		return nil, err
	}
	next := ch.Module()
	for _, t := range ch.Topics() {
		if next.Topics[t] == nil || i.Module.Topics[t] != nil {
			return nil, nil // not a topic the change adds: built afresh
		}
	}
	for k := range i.Reads {
		if _, ok := reads[k]; !ok {
			reads[k] = get(k)
		}
	}
	return &Instance{Name: i.Name, Module: next, BG: i.BG, Reads: reads, UsedTopics: i.UsedTopics, changes: i.changes, pending: ch, guard: i.guard}, nil
}

// Build builds one registered module with a background life of its own and
// a record of the settings it read.
func Build(name string, h Host) (*Instance, error) {
	mu.Lock()
	f, ok := registry[name]
	mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("module %q is not compiled into this binary (have: %v)", name, Registered())
	}
	inst := &Instance{Name: name, BG: NewBackground(), Reads: map[string]string{}, Fresh: true, guard: h.Guard}
	var readMu sync.Mutex
	building := true
	get := h.Env()
	h.Getenv = func(k string) string {
		v := get(k)
		readMu.Lock()
		if building {
			inst.Reads[k] = v
		}
		readMu.Unlock()
		return v
	}
	h.Background = inst.BG
	h.usedTopics = &inst.UsedTopics
	h.changes = &inst.changes
	h.name = name
	// A factory that panics is a module that failed to build: at start the
	// host stops as for any build error, and a reload rolls back.
	var mod Module
	var err error
	if perr := h.Guard.Do(name, "build", func() { mod, err = f(h) }); perr != nil {
		err = perr
	}
	readMu.Lock()
	building = false
	readMu.Unlock()
	if err != nil {
		inst.BG.Stop(10 * time.Second)
		return nil, fmt.Errorf("module %q: %w", name, err)
	}
	inst.Module = mod
	inst.BG.publish(h.Guard, name)
	return inst, nil
}

// Reusable is whether the instance would be built the same now: every
// setting it read reads the same through get, and, if it read the host's
// topic list (CarriedTopics), the list is the same.
//
// OVERLAY_TOPICS, read by an app module, is compared only over the module's
// own family: the carried topics under a prefix of the topics it claims or
// under a longer word starting with it (tm_bstore_ also covers tm_bstoreblob_,
// so an unconfigured bucket's blob topic rebuilds bstore and is refused as a
// restart would), the topic itself for one with no further part (tm_finger),
// and any topic with the name of one it claims (a bucket's blob topic arriving
// beside its records topic). Errors are toward rebuilding. The app modules read the list only to check that
// every carried topic of their family is one they were configured for
// (bbox, blogs, borg, bsecret, bstore, bfinger at their pinned
// versions), so a topic of another family cannot change what they build. A
// module that claims nothing is compared over the whole list.
func (i *Instance) Reusable(get func(string) string, topicsChanged bool) bool {
	if i.UsedTopics && topicsChanged {
		return false
	}
	for k, v := range i.Reads {
		if !i.sameRead(k, v, get(k)) {
			return false
		}
	}
	return true
}

// sameRead is whether a setting the instance read reads the same now:
// OVERLAY_TOPICS over the module's own family (Reusable), any other exactly.
func (i *Instance) sameRead(k, was, now string) bool {
	if k == "OVERLAY_TOPICS" {
		if fams, names := i.families(); len(fams) > 0 {
			return slices.Equal(familyOf(was, fams, names), familyOf(now, fams, names))
		}
	}
	return now == was
}

// families are the prefixes of the topics the instance claims (tm_<word>_
// for a topic with more after its word, the topic itself otherwise) and the
// names after those prefixes (a bucket, a stream). A listed topic with one of
// those names under another prefix is the module's too: bstore mounts a
// bucket's tm_bstoreblob_ topic when the list carries it beside the bucket's
// tm_bstore_ topic, so a blob topic that arrives later must rebuild it.
func (i *Instance) families() (prefixes, names []string) {
	for t := range i.Module.Topics {
		f, name := splitTopic(t)
		if !slices.Contains(prefixes, f) {
			prefixes = append(prefixes, f)
		}
		if name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return prefixes, names
}

// splitTopic is a topic's family prefix and the name after it: tm_bstore_ and
// web_k for tm_bstore_web_k; the topic itself and "" for tm_finger.
func splitTopic(t string) (prefix, name string) {
	if rest, ok := strings.CutPrefix(t, "tm_"); ok {
		if k := strings.IndexByte(rest, '_'); k >= 0 {
			return "tm_" + rest[:k+1], rest[k+1:]
		}
	}
	return t, ""
}

// familyOf is the comma list's items that are the module's: under one of its
// prefixes or a longer word starting with one (equal to one with no trailing
// underscore), or with one of its names under any prefix; sorted.
func familyOf(list string, prefixes, names []string) []string {
	var out []string
	for _, t := range strings.Split(list, ",") {
		t = strings.TrimSpace(t)
		mine := false
		for _, f := range prefixes {
			if t == f || (strings.HasSuffix(f, "_") && strings.HasPrefix(t, strings.TrimSuffix(f, "_"))) {
				mine = true
				break
			}
		}
		if _, name := splitTopic(t); !mine && name != "" && slices.Contains(names, name) {
			mine = true
		}
		if mine {
			out = append(out, t)
		}
	}
	sort.Strings(out)
	return out
}

// Mount builds the named modules in order and merges them.
func Mount(names []string, h Host, m *metrics.Metrics) (*Mounted, error) {
	insts := make([]*Instance, 0, len(names))
	stop := func() {
		for _, x := range insts {
			x.BG.Stop(10 * time.Second)
		}
	}
	for _, name := range names {
		inst, err := Build(name, h)
		if err != nil {
			stop()
			return nil, err
		}
		insts = append(insts, inst)
	}
	mounted, err := Merge(insts, h, m)
	if err != nil {
		stop()
	}
	return mounted, err
}

// Merge makes the instances, in order, one mount for the engine. It refuses
// rather than resolves every conflict, and it refuses a carried topic with
// no manager: a host must never admit a topic under a manager nobody chose.
//   - a topic outside h.Topics, or claimed by two modules;
//   - a lookup name claimed by two modules;
//   - a carried topic no module claims.
func Merge(insts []*Instance, h Host, m *metrics.Metrics) (*Mounted, error) {
	carried := map[string]bool{}
	for _, t := range h.Topics {
		carried[t] = true
	}
	// A storage that cannot say what a torn blob's repair lets in again
	// would let a readmission show the modules outputs they saw spent.
	var rd Readmitter
	if h.Storage != nil {
		var ok bool
		if rd, ok = h.Storage.(Readmitter); !ok {
			return nil, fmt.Errorf("the host's storage (%T) does not implement module.Readmitter", h.Storage)
		}
	}
	out := &Mounted{
		TopicManagers: map[string]engine.TopicManager{}, LookupServices: map[string]engine.LookupService{},
		Owner: map[string]string{}, Restorers: map[string]bmodule.Restorer{}, RestoreTopics: map[string][]string{},
		Replayers: map[string]bmodule.Replayer{}, Prechecks: map[string]Prechecker{}, Instances: insts,
	}
	for _, inst := range insts {
		name, mod := inst.Name, inst.Module
		for topic, tm := range mod.Topics {
			if !carried[topic] {
				return nil, fmt.Errorf("module %q claims topic %q, which this host does not carry", name, topic)
			}
			if prev, dup := out.Owner[topic]; dup {
				return nil, fmt.Errorf("topic %q claimed by both %q and %q", topic, prev, name)
			}
			if tm == nil {
				return nil, fmt.Errorf("module %q claims topic %q with no manager", name, topic)
			}
			out.TopicManagers[topic] = instrument(topic, &topicAdapter{tm: tm, mod: name, topic: topic, guard: h.Guard}, m, h.Log, rd)
			out.Owner[topic] = name
			if pc, ok := tm.(Prechecker); ok {
				out.Prechecks[topic] = pc
			}
		}
		var replayer bmodule.Replayer
		lsNames := make([]string, 0, len(mod.Lookups))
		for ls := range mod.Lookups {
			lsNames = append(lsNames, ls)
		}
		sort.Strings(lsNames)
		for _, ls := range lsNames {
			if r, ok := mod.Lookups[ls].(bmodule.Replayer); ok && replayer == nil {
				replayer = r
			}
		}
		if replayer != nil {
			for topic := range mod.Topics {
				out.Replayers[topic] = &guardedReplayer{r: replayer, mod: name, guard: h.Guard}
			}
		}
		for ls, svc := range mod.Lookups {
			if prev, dup := out.Owner[ls]; dup {
				return nil, fmt.Errorf("lookup service %q claimed by both %q and %q", ls, prev, name)
			}
			if svc == nil {
				return nil, fmt.Errorf("module %q claims lookup service %q with no service", name, ls)
			}
			out.LookupServices[ls] = &lookupAdapter{svc: svc, mod: name, name: ls, guard: h.Guard, rd: rd}
			out.Owner[ls] = name
			// Only a fresh instance restores: a kept one's index is live.
			if r, ok := svc.(bmodule.Restorer); ok && inst.Fresh {
				out.Restorers[ls] = r
				own := make([]string, 0, len(mod.Topics))
				for topic := range mod.Topics {
					own = append(own, topic)
				}
				sort.Strings(own)
				out.RestoreTopics[ls] = own
			}
		}
	}
	for _, t := range h.Topics {
		if _, ok := out.TopicManagers[t]; !ok {
			return nil, fmt.Errorf("topic %q is carried but no mounted module manages it (OVERLAY_MODULES)", t)
		}
	}
	return out, nil
}

// Restore hands every mounted Restorer the host's unspent rows on the
// topics its module manages (RestoreTopics), with the storage seam the
// contract allows, and returns the count each indexed. It runs before the
// engine serves, as the TypeScript host's restore does; a topic no restorer
// reads (anytx's load topics) is never read. Every module filters the rows
// it is handed by its own topics and reads anything else through the seam,
// so handing it only its own changes nothing but the time a start takes.
// A service that fails is the host failing to start.
func (mt *Mounted) Restore(ctx context.Context, h Host) (map[string]int, error) {
	if len(mt.Restorers) == 0 {
		return nil, nil
	}
	read := map[string]bool{}
	for name := range mt.Restorers {
		own := mt.RestoreTopics[name]
		if len(own) == 0 {
			own = h.Topics
		}
		for _, t := range own {
			read[t] = true
		}
	}
	byTopic := map[string][]bmodule.Output{}
	for _, topic := range h.Topics {
		if !read[topic] {
			continue
		}
		rows, err := unspent(ctx, h.Storage, topic)
		if err != nil {
			return nil, err
		}
		byTopic[topic] = rows
	}
	counts := make(map[string]int, len(mt.Restorers))
	seam := &restoreStorage{st: h.Storage}
	for name, r := range mt.Restorers {
		own := map[string]bool{}
		for _, t := range mt.RestoreTopics[name] {
			own[t] = true
		}
		var rows []bmodule.Output
		for _, topic := range h.Topics { // the carried order, as before
			if len(own) == 0 || own[topic] {
				rows = append(rows, byTopic[topic]...)
			}
		}
		var n int
		var err error
		if perr := h.Guard.Do(mt.Owner[name], "restore", func() { n, err = r.Restore(ctx, rows, seam) }); perr != nil {
			err = perr
		}
		if err != nil {
			return nil, fmt.Errorf("restore %s: %w", name, err)
		}
		counts[name] = n
	}
	return counts, nil
}

// unspent are a topic's unspent rows, with their BEEF, in pages.
func unspent(ctx context.Context, st engine.Storage, topic string) ([]bmodule.Output, error) {
	var out []bmodule.Output
	var since float64
	for {
		outs, err := st.FindUTXOsForTopic(ctx, topic, since, restorePage, true)
		if err != nil {
			return nil, fmt.Errorf("restore: read %s: %w", topic, err)
		}
		for _, o := range outs {
			row, err := Output(o)
			if err != nil {
				return nil, fmt.Errorf("restore: %s %s: %w", topic, o.Outpoint.String(), err)
			}
			out = append(out, *row)
			// The next page starts past this row: a page is from its
			// score inclusive, and scores are whole microseconds.
			since = max(since, o.Score+1)
		}
		if len(outs) < restorePage {
			return out, nil
		}
	}
}

// ApplyChanges applies the changes pending on the mounted instances
// (Instance.Changed), each with its topics' unspent rows, and returns the
// count each indexed. It runs where Restore does: after the merge held and
// before the engine serves.
func (mt *Mounted) ApplyChanges(ctx context.Context, h Host) (map[string]int, error) {
	counts := map[string]int{}
	for _, inst := range mt.Instances {
		if inst.pending == nil || inst.applied {
			continue
		}
		var rows []bmodule.Output
		for _, topic := range inst.pending.Topics() {
			r, err := unspent(ctx, h.Storage, topic)
			if err != nil {
				return nil, fmt.Errorf("module %q: %w", inst.Name, err)
			}
			rows = append(rows, r...)
		}
		inst.applied = true
		var n int
		var err error
		if perr := h.Guard.Do(inst.Name, "change", func() { n, err = inst.pending.Apply(ctx, rows, &restoreStorage{st: h.Storage}) }); perr != nil {
			err = perr
		}
		if err != nil {
			return nil, fmt.Errorf("module %q: change in place: %w", inst.Name, err)
		}
		counts[inst.Name] = n
	}
	return counts, nil
}

// restorePage is how many rows one storage read returns during restore.
const restorePage = 1000

// Readmitter is the storage's side of an object a torn blob's repair lets
// in again (pkg/store torn.go): the outputs the topic may admit, and the
// spends of its inputs it already made. A host's storage must implement it
// (Merge refuses one that does not), or a readmission would show the
// modules outputs they saw spent.
type Readmitter interface {
	Readmit(txid chainhash.Hash, topic string) ([]uint32, bool)
	ReadmitInputs(ctx context.Context, txid chainhash.Hash, topic string, inputs []transaction.Outpoint) error
	ReadmitSpent(txid chainhash.Hash, topic string, op transaction.Outpoint) bool
}

// timedManager times IdentifyAdmissibleOutputs as the admit stage and counts
// a manager error as a topic failure. For an object let in again after a
// torn blob's repair it cuts the answer to the outputs whose rows the repair
// removed, so no lookup service is told of an output it saw spent.
type timedManager struct {
	engine.TopicManager
	topic string
	m     *metrics.Metrics
	log   *slog.Logger
	rd    Readmitter
}

func instrument(topic string, tm engine.TopicManager, m *metrics.Metrics, log *slog.Logger, rd Readmitter) engine.TopicManager {
	if m == nil && rd == nil {
		return tm
	}
	return &timedManager{TopicManager: tm, topic: topic, m: m, log: log, rd: rd}
}

// readmitOnly keeps the outputs of ai a readmission allows.
func readmitOnly(ai overlay.AdmittanceInstructions, allowed []uint32) overlay.AdmittanceInstructions {
	keep := make([]uint32, 0, len(ai.OutputsToAdmit))
	for _, v := range ai.OutputsToAdmit {
		if slices.Contains(allowed, v) {
			keep = append(keep, v)
		}
	}
	ai.OutputsToAdmit = keep
	return ai
}

func (t *timedManager) IdentifyAdmissibleOutputs(ctx context.Context, beef *transaction.Beef, txid *chainhash.Hash, previousCoins []uint32) (overlay.AdmittanceInstructions, error) {
	start := time.Now()
	ai, err := t.TopicManager.IdentifyAdmissibleOutputs(ctx, beef, txid, previousCoins)
	metrics.StagesFrom(ctx).Add(metrics.StageAdmit, time.Since(start))
	if err == nil && t.rd != nil && txid != nil {
		if allowed, ok := t.rd.Readmit(*txid, t.topic); ok {
			ai = readmitOnly(ai, allowed)
			var inputs []transaction.Outpoint
			if tx := beef.FindTransactionByHash(txid); tx != nil {
				for _, in := range tx.Inputs {
					if in.SourceTXID != nil {
						inputs = append(inputs, transaction.Outpoint{Txid: *in.SourceTXID, Index: in.SourceTxOutIndex})
					}
				}
			}
			err = t.rd.ReadmitInputs(ctx, *txid, t.topic, inputs)
		}
	}
	if t.m == nil {
		return ai, err
	}
	var rf Refusal
	var df Deferral
	switch {
	case err == nil:
	case errors.As(err, &df) && df.Deferred():
		// Not yet, and not a failure of the host: counted as a pending
		// submission (overlay_go_submits_total), not here.
		if t.log != nil {
			t.log.Info("topic deferred the object", "topic", t.topic, "txid", txid.String(), "err", err)
		}
	case errors.As(err, &rf) && rf.Refused():
		// A verdict on the object, not a failure: counted as a refused
		// submission (overlay_go_submits_total), not here.
		if t.log != nil {
			t.log.Info("topic refused the object", "topic", t.topic, "txid", txid.String(), "err", err)
		}
	default:
		t.m.TopicFailures.WithLabelValues(t.topic).Inc()
		if t.log != nil {
			t.log.Warn("topic admission failed", "topic", t.topic, "txid", txid.String(), "err", err)
		}
	}
	return ai, err
}
