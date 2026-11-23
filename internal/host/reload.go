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
}

// ReloadResult is what a reload did.
type ReloadResult struct {
	Changed bool     `json:"changed"`
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
	Modules []string `json:"modules,omitempty"`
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
func (r *Reloader) Reload(ctx context.Context) (ReloadResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var res ReloadResult
	if r.closed {
		return res, errors.New("the host is stopping")
	}
	old := r.cur.Load()
	get, err := r.src.Read()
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

	t0 := time.Now()
	release := old.Pipeline.Hold()
	defer release() // on every path, a panic included; releasing twice is safe
	wasReady := old.Ready()
	if !old.Retire(10 * time.Second) {
		r.log.Warn("reload: a module's background work did not stop within 10 s; building the next host anyway")
	}
	h, err := build(&apply, get, old.Metrics, old.Tracker, old.Store, r.log)
	if err != nil {
		r.log.Error("RELOAD FAILED: the next host did not build; serving the previous settings again", "err", err)
		prev, perr := build(old.cfg, old.getenv, old.Metrics, old.Tracker, old.Store, r.log)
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
		res.Added, res.Removed, res.Modules = nil, nil, nil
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
	res.Changed = !res.RolledBack
	h.Start(r.base)
	if res.RolledBack {
		r.count("rolled_back")
		return res, fmt.Errorf("the next host did not build, the previous settings serve again: %w", err)
	}
	r.count("ok")
	h.Metrics.ReloadHeld.Set(time.Since(t0).Seconds())
	r.log.Info("reloaded: topics and modules from the settings", "added", res.Added, "removed", res.Removed,
		"topics", len(h.cfg.Topics), "modules", h.cfg.Modules, "held_ms", res.HeldMS)
	return res, nil
}

func (r *Reloader) count(result string) {
	r.cur.Load().Metrics.Reloads.WithLabelValues(result).Inc()
}

// settingsDiffer reports whether next, or a setting a module read, differs
// from what this host was built on.
func (h *Host) settingsDiffer(next *config.Config, get func(string) string) bool {
	if !slices.Equal(h.cfg.Topics, next.Topics) || !slices.Equal(h.cfg.Modules, next.Modules) ||
		!reflect.DeepEqual(h.cfg.StateDirs, next.StateDirs) || !slices.Equal(h.cfg.AnytxKeepTopics, next.AnytxKeepTopics) {
		return true
	}
	for k, v := range h.read {
		if get(k) != v {
			return true
		}
	}
	return false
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
