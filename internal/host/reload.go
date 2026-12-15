package host

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/httpapi"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// A Reloader serves one host and, asked to (SIGHUP, POST /admin/reload),
// builds the next one on the topic settings read afresh, without a restart:
// a topic added to or dropped from the host (OVERLAY_TOPICS, OVERLAY_MODULES
// and every module's own settings, as config.Source reads them) takes effect
// while the process, its port and its storage stay up, and a bridge in front
// (overlay-bridge -topics-from engine) follows within its next ask.
//
// The next host is built the way the first was, on the same open storage:
// its modules mount and restore their indexes from the rows. The swap is
// made under the old host's hold, so no admission falls between a module's
// restore and the swap:
//
//  1. hold the old host's admissions and stop its work (each module's rows
//     journal closes before the next instance opens it);
//  2. build and restore the next host;
//  3. serve it, retire the old pipeline (an object that waited at its door
//     answers 503 with Retry-After, and its sender sends it again) and
//     release the hold.
//
// A next host that fails to build is not served: the old settings are built
// again and served instead, and the reload answers the error. Admissions
// wait for the whole of steps 1 and 2, the time a module restore takes, which
// a start pays too; lookups go on answering from the old host meanwhile.
//
// Settings other than topics and modules (storage, ports, peers, the
// verifier) are read but not applied: a change to one is named as needing a
// restart.
type Reloader struct {
	src     *config.Source
	version string
	log     *slog.Logger
	// base is the process's context; each host runs under a child of it.
	base context.Context

	mu     sync.Mutex // one reload at a time, and Close
	closed bool
	cur    atomic.Pointer[Host]
	// handler is what the listener serves: the current host's.
	handler atomic.Pointer[http.Handler]
	// wire is called with each host built, before it serves, to give it
	// what the binary adds (the reload route).
	wire func(*Host)

	// dyn is the topics local applications ask for (config.Dynamic), laid
	// over src at every reload; nil takes none.
	dyn *config.Dynamic
	// soon coalesces the reloads asks call for: asks within CoalesceDynamic
	// of the first share one reload.
	soonMu sync.Mutex
	soon   *pendingReload
}

// syncerStopWait is how long a reload waits for the old host's catch-up
// round to end before the next host's takes over.
const syncerStopWait = 5 * time.Second

// CoalesceDynamic is how long a reload an application's ask calls for waits
// for others to share it.
var CoalesceDynamic = time.Second

type pendingReload struct {
	done chan struct{}
	res  ReloadResult
	err  error
}

// SetDynamic lays dyn over the settings at every later reload.
func (r *Reloader) SetDynamic(dyn *config.Dynamic) { r.dyn = dyn }

// Dynamic is the topics local applications asked for.
func (r *Reloader) Dynamic() *config.Dynamic { return r.dyn }

// ReloadSoon runs a reload shared by every caller within CoalesceDynamic of
// the first, and answers its result once it is done (or ctx ends).
func (r *Reloader) ReloadSoon(ctx context.Context) (ReloadResult, error) {
	r.soonMu.Lock()
	p := r.soon
	if p == nil {
		p = &pendingReload{done: make(chan struct{})}
		r.soon = p
		time.AfterFunc(CoalesceDynamic, func() {
			r.soonMu.Lock()
			r.soon = nil
			r.soonMu.Unlock()
			p.res, p.err = r.Reload(r.base)
			close(p.done)
		})
	}
	r.soonMu.Unlock()
	select {
	case <-p.done:
		return p.res, p.err
	case <-ctx.Done():
		return ReloadResult{}, ctx.Err()
	}
}

// RunExpiry drops the asks whose lifetime ran out, every interval, with a
// reload when any did, until ctx ends.
func (r *Reloader) RunExpiry(ctx context.Context, every time.Duration) {
	if r.dyn == nil {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		gone, err := r.dyn.Expire(time.Now())
		if err != nil {
			r.log.Error("dynamic topics: expiry not saved; tried again next time", "err", err)
			continue
		}
		if len(gone) == 0 {
			continue
		}
		r.log.Info("dynamic topics lapsed: not refreshed within their lifetime", "ids", gone)
		if _, err := r.ReloadSoon(ctx); err != nil {
			r.log.Error("dynamic topics: reload after expiry", "err", err)
		}
	}
}

// ReloadResult is what a reload did.
type ReloadResult struct {
	Changed bool     `json:"changed"`
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
	Modules []string `json:"modules,omitempty"`
	// Rebuilt are the modules stopped, built and restored; the others were
	// kept as they ran.
	Rebuilt []string `json:"rebuilt,omitempty"`
	// InPlace are the modules that took the change without being built
	// again (TakeChanges): their running index changed by the change alone.
	InPlace []string `json:"in_place,omitempty"`
	// Restart names settings that changed and need a restart to apply.
	Restart []string `json:"restart,omitempty"`
	// HeldMS is how long admissions waited.
	HeldMS int64 `json:"held_ms"`
	// RolledBack: the next host failed to build and the previous
	// settings serve again.
	RolledBack bool `json:"rolled_back,omitempty"`
}

// NewReloader serves h, which runs under base, and reads src on a reload.
// wire, when not nil, is called with every host before it serves,
// including h.
func NewReloader(base context.Context, h *Host, src *config.Source, version string, log *slog.Logger, wire func(*Host)) *Reloader {
	r := &Reloader{src: src, version: version, log: log, base: base, wire: wire}
	r.serve(h)
	return r
}

func (r *Reloader) serve(h *Host) {
	f := func(ctx context.Context) (any, error) { return r.Reload(ctx) }
	h.onReload.Store(&f)
	var ta httpapi.TopicsAdmin = r
	h.onTopics.Store(&ta)
	if r.wire != nil {
		r.wire(h)
	}
	r.cur.Store(h)
	hd := h.Handler
	r.handler.Store(&hd)
}

// Host is the host serving now.
func (r *Reloader) Host() *Host { return r.cur.Load() }

// ServeHTTP serves the current host's routes.
func (r *Reloader) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	(*r.handler.Load()).ServeHTTP(w, req)
}

// Close stops the current host and releases the storage. It waits for a
// reload in progress, and a reload after it is refused.
func (r *Reloader) Close(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	return r.cur.Load().Close(ctx)
}

// Reload reads the settings again and, if the topics or the modules'
// settings changed, builds and serves the next host.
func (r *Reloader) Reload(_ context.Context) (ReloadResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var res ReloadResult
	if r.closed {
		return res, errors.New("the host is stopping")
	}
	old := r.cur.Load()
	get, err := r.src.Read()
	if err == nil {
		get = r.dyn.Layer(get)
	}
	if err != nil {
		r.count("error")
		return res, err
	}
	next, err := config.LoadFrom(get)
	if err != nil {
		r.count("error")
		return res, fmt.Errorf("the settings do not load; nothing changed: %w", err)
	}
	res.Restart = needsRestart(old.cfg, next)
	if len(res.Restart) > 0 {
		r.log.Warn("RELOAD: settings changed that apply only at a restart; left as they were",
			"settings", res.Restart, "file", r.src.File())
	}
	// Apply only what a reload applies: everything else stays as it runs.
	apply := *old.cfg
	apply.Topics, apply.Modules, apply.StateDirs = next.Topics, next.Modules, next.StateDirs
	apply.AnytxKeepTopics = next.AnytxKeepTopics
	if !old.settingsDiffer(&apply, get) {
		r.count("unchanged")
		r.log.Info("reload: the topics and the modules' settings are as they were; nothing to do", "file", r.src.File())
		return res, nil
	}
	res.Added, res.Removed = diffTopics(old.cfg.Topics, apply.Topics)
	res.Modules = apply.Modules

	// Keep every module whose settings did not change, with its live index
	// and its background work, and let a module that takes the change in
	// place (TakeChanges) do so: only the others stop, build and restore.
	// keep holds the instances as they run, for a rollback; nextInsts what the
	// next host is built with, which for a module changed in place is a new
	// instance sharing the running one's background work.
	keep := map[string]*module.Instance{}
	nextInsts := map[string]*module.Instance{}
	topicsChanged := !sameItems(old.cfg.Topics, apply.Topics)
	for _, inst := range old.insts {
		if !slices.Contains(apply.Modules, inst.Name) {
			continue
		}
		if inst.Reusable(get, topicsChanged) {
			keep[inst.Name], nextInsts[inst.Name] = inst, inst
			continue
		}
		nx, err := inst.Changed(get, topicsChanged)
		if err != nil {
			r.count("error")
			return ReloadResult{}, fmt.Errorf("the settings do not load in module %q; nothing changed: %w", inst.Name, err)
		}
		if nx != nil {
			keep[inst.Name], nextInsts[inst.Name] = inst, nx
			res.InPlace = append(res.InPlace, inst.Name)
		}
	}
	for _, inst := range old.insts {
		if nextInsts[inst.Name] == nil {
			res.Rebuilt = append(res.Rebuilt, inst.Name)
		}
	}
	t0 := time.Now()
	release := old.Pipeline.Hold()
	defer release() // on every path, a panic included; releasing twice is safe
	wasReady := old.Ready()
	if !old.RetireKeeping(10*time.Second, nextInsts) {
		r.log.Warn("reload: a module's background work did not stop within 10 s; building the next host anyway")
	}
	h, err := buildReusing(&apply, get, old.Metrics, old.Tracker, old.Store, r.log, nextInsts)
	if err != nil {
		r.log.Error("RELOAD FAILED: the next host did not build; serving the previous settings again", "err", err)
		// The kept instances run on; only what was stopped is built again. A
		// module whose change in place ran holds the new settings' state, so
		// it is stopped and built afresh too.
		back := map[string]*module.Instance{}
		for name, inst := range keep {
			if nx := nextInsts[name]; nx != inst && nx.Applied() {
				if !inst.BG.Stop(10 * time.Second) {
					r.log.Warn("reload: a module changed in place did not stop its background work within 10 s; building it afresh anyway",
						"module", name)
				}
				continue
			}
			back[name] = inst
		}
		prev, perr := buildReusing(old.cfg, old.getenv, old.Metrics, old.Tracker, old.Store, r.log, back)
		if perr != nil {
			// The old host is retired: its pipeline answers 503 and it is
			// not ready, so its bridge holds and retries rather than
			// admitting into modules that have stopped.
			old.Pipeline.Retire()
			release()
			r.count("error")
			r.log.Error("RELOAD FAILED TWICE: the previous settings did not build either; this host admits nothing until it restarts",
				"err", perr, "fix", "correct the settings and restart the engine")
			return res, errors.Join(err, perr)
		}
		h, res.RolledBack = prev, true
		res.Added, res.Removed, res.Modules, res.Rebuilt, res.InPlace = nil, nil, nil, nil, nil
	}
	h.version = old.version
	h.Metrics.PresetTopics(h.cfg.Topics)
	h.Metrics.ForgetTopics(res.Removed)
	// Ready as the old host was until the next host's first probe (Start),
	// so a reload does not flap /readyz.
	h.ready.Store(wasReady)
	r.serve(h)
	old.Pipeline.Retire()
	release()
	res.HeldMS = time.Since(t0).Milliseconds()
	// Catch-up goes on from where the old host's was: its round's place and
	// what it remembers of the topics both carry, and for the topics whose
	// module was kept the objects' attempts and the replay cursors. The old
	// round was stopped with the old host and its admissions at the door
	// were just refused, so it ends now; it is waited for (briefly: nothing
	// is held meanwhile) so that the next syncer never pulls a topic the old
	// one still has in hand. Past the wait, those are handed over as nothing.
	select {
	case <-old.Syncer.Done():
	case <-time.After(syncerStopWait):
		r.log.Warn("reload: the old host's catch-up round did not end in time; what it has in hand is done again", "waited", syncerStopWait)
	}
	kept := map[string]bool{}
	for _, inst := range h.insts {
		if !inst.Fresh {
			for t := range inst.Module.Topics {
				kept[t] = true
			}
		}
	}
	h.Syncer.Inherit(old.Syncer, func(topic string) bool { return kept[topic] })
	res.Changed = !res.RolledBack
	h.Start(r.base)
	if res.RolledBack {
		r.count("rolled_back")
		return res, fmt.Errorf("the next host did not build, the previous settings serve again: %w", err)
	}
	r.count("ok")
	h.Metrics.ReloadHeld.Set(time.Since(t0).Seconds())
	r.log.Info("reloaded: topics and modules from the settings", "added", res.Added, "removed", res.Removed, "rebuilt", res.Rebuilt, "in_place", res.InPlace,
		"topics", len(h.cfg.Topics), "modules", h.cfg.Modules, "held_ms", res.HeldMS)
	return res, nil
}

func (r *Reloader) count(result string) {
	r.cur.Load().Metrics.Reloads.WithLabelValues(result).Inc()
}

// settingsDiffer reports whether next, or a setting a module read, differs
// from what this host was built on.
//
// The topics and the anytx keep globs are compared as sets: their order
// means nothing to the host. A module's settings are compared as a reload
// compares them to keep the module (Instance.Reusable): a module kept
// across an earlier reload still holds the OVERLAY_TOPICS it read when it
// was built, which is compared over its own family, so a topic added since
// for another module is no difference. Compared exactly, every reload after
// such a one would find a difference, change nothing and build the host
// again, its catch-up round with it.
func (h *Host) settingsDiffer(next *config.Config, get func(string) string) bool {
	if !sameItems(h.cfg.Topics, next.Topics) || !slices.Equal(h.cfg.Modules, next.Modules) ||
		!reflect.DeepEqual(h.cfg.StateDirs, next.StateDirs) || !sameItems(h.cfg.AnytxKeepTopics, next.AnytxKeepTopics) {
		return true
	}
	for _, inst := range h.insts {
		if !inst.Reusable(get, false) {
			return true
		}
	}
	return false
}

// sameItems is whether a and b hold the same items, in any order.
func sameItems(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

// reloadable are the configuration fields a reload applies.
var reloadable = map[string]bool{"Topics": true, "Modules": true, "StateDirs": true, "AnytxKeepTopics": true}

// needsRestart names the fields that differ between a and b and that a
// reload does not apply.
func needsRestart(a, b *config.Config) []string {
	va, vb := reflect.ValueOf(a).Elem(), reflect.ValueOf(b).Elem()
	var out []string
	for i := 0; i < va.NumField(); i++ {
		name := va.Type().Field(i).Name
		if reloadable[name] || !va.Type().Field(i).IsExported() {
			continue
		}
		if !reflect.DeepEqual(va.Field(i).Interface(), vb.Field(i).Interface()) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func diffTopics(prev, next []string) (added, removed []string) {
	for _, t := range next {
		if !slices.Contains(prev, t) {
			added = append(added, t)
		}
	}
	for _, t := range prev {
		if !slices.Contains(next, t) {
			removed = append(removed, t)
		}
	}
	return added, removed
}

// List answers the asks (GET /admin/topics).
func (r *Reloader) List() any {
	return map[string]any{"entries": r.dyn.List(), "file": r.dynFile()}
}

func (r *Reloader) dynFile() string {
	if r.dyn == nil {
		return ""
	}
	return r.cur.Load().cfg.DynamicFile
}

// TopicsResult is what an ask did: the entry kept and the reload it shared.
type TopicsResult struct {
	Entry   *config.DynamicEntry `json:"entry,omitempty"`
	Removed bool                 `json:"removed,omitempty"`
	Reload  ReloadResult         `json:"reload"`
}

// Put keeps a local application's ask and answers once the reload that
// serves it is done (POST /admin/topics). Asking again with the same id
// refreshes its lifetime and replaces its settings.
//
// The ask is kept only if the host's settings with it load; and if the
// reload it shares fails or rolls back, it is taken back (its previous
// version put back), so an ask that does not build never stays to block the
// next. The reload's outcome is judged whether or not the caller is still
// waiting.
func (r *Reloader) Put(ctx context.Context, ask httpapi.TopicsAsk) (any, error) {
	if r.dyn == nil {
		return nil, errors.New("this host takes no dynamic topics (OVERLAY_TOPICS_DYNAMIC_FILE is not set)")
	}
	limit := r.cur.Load().cfg.Dynamic.MaxTTL
	if ask.TTLSeconds < 1 || time.Duration(ask.TTLSeconds) > limit/time.Second {
		return nil, fmt.Errorf("ttl_seconds must be 1 to %d", int64(limit/time.Second))
	}
	now := time.Now().UTC()
	e := config.DynamicEntry{ID: ask.ID, Settings: ask.Settings, Updated: now, Expires: now.Add(time.Duration(ask.TTLSeconds) * time.Second)}
	if err := r.dyn.Check(e); err != nil {
		return nil, err
	}
	get, err := r.src.Read()
	if err != nil {
		return nil, err
	}
	if _, err := config.LoadFrom(r.dyn.LayerWith(e, get)); err != nil {
		return nil, fmt.Errorf("the host's settings with this ask do not load, so it was not kept: %w", err)
	}
	if _, err := r.dyn.Put(e); err != nil {
		return nil, err
	}
	// Judged apart from the caller: a caller who stops waiting cannot leave
	// a failed ask behind, and a reload that hangs cannot hold the caller.
	type outcome struct {
		res TopicsResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := r.ReloadSoon(context.Background())
		if err == nil && !res.RolledBack {
			done <- outcome{TopicsResult{Entry: &e, Reload: res}, nil}
			return
		}
		// Failed: the ask is dropped (never an earlier version, which may
		// be the one that failed), and a reload brings what is served back
		// to the file.
		if dropped, derr := r.dyn.Drop(e); derr != nil {
			err = errors.Join(err, derr)
		} else if dropped {
			go func() { _, _ = r.ReloadSoon(context.Background()) }()
		}
		done <- outcome{TopicsResult{Reload: res}, fmt.Errorf("the host's settings with this ask did not build, so it was dropped: %w", err)}
	}()
	select {
	case o := <-done:
		return o.res, o.err
	case <-ctx.Done():
		return nil, fmt.Errorf("stopped waiting; the ask is kept if the host builds with it: %w", ctx.Err())
	}
}

// Delete withdraws an ask and answers once the reload is done (DELETE
// /admin/topics/{id}).
func (r *Reloader) Delete(ctx context.Context, id string) (any, error) {
	ok, err := r.dyn.Delete(id)
	if err != nil {
		return nil, err
	}
	if !ok {
		return TopicsResult{}, nil
	}
	res, err := r.ReloadSoon(ctx)
	return TopicsResult{Removed: true, Reload: res}, err
}
