package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// Dynamic is the topics a local application asks this host to carry while
// it uses them (POST /admin/topics): each entry names list items to append to
// the host's own list settings (OVERLAY_TOPICS, BSTORE_BUCKETS ...) and a
// lifetime after which, not refreshed, it lapses. It lives in a file the host
// owns (OVERLAY_TOPICS_DYNAMIC_FILE), so a restart carries what was asked
// for, and is laid over the settings source at every load and reload.
//
// It holds no topic state of the engine's: only what was asked, under which
// id, until when. The engine's reload turns it into mounted topics, and a
// bridge that follows the engine announces them.
//
// The host decides what an application may touch: only the keys in
// DynamicOptions.Keys, each a comma list the item is appended to (never a
// single value an item could corrupt), at most Max entries, each living at
// most MaxTTL.
type Dynamic struct {
	path string
	opt  DynamicOptions
	mu   sync.Mutex
	ents map[string]DynamicEntry
}

// DynamicOptions bound what applications may ask for.
type DynamicOptions struct {
	// Keys are the list settings an entry may append to
	// (OVERLAY_TOPICS_DYNAMIC_KEYS).
	Keys []string
	// Max is the most entries kept (OVERLAY_TOPICS_DYNAMIC_MAX).
	Max int
	// MaxTTL is the longest lifetime an entry may ask
	// (OVERLAY_TOPICS_DYNAMIC_MAX_TTL_SECONDS).
	MaxTTL time.Duration
}

// DynamicEntry is one application's ask.
type DynamicEntry struct {
	// ID names the ask, so the same application refreshes or withdraws it
	// (a bucket name, a site, a stream).
	ID string `json:"id"`
	// Settings are list items appended to the host's settings, by key.
	Settings map[string][]string `json:"settings"`
	// Expires is when the entry lapses unless refreshed.
	Expires time.Time `json:"expires"`
	Updated time.Time `json:"updated"`
}

var dynID = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)

// OpenDynamic reads the file at path, absent being empty. An empty path is a
// host with no dynamic topics: nil, which every method takes. An entry the
// host's bounds no longer allow is left out, never a host that will not start.
func OpenDynamic(path string, opt DynamicOptions) (*Dynamic, error) {
	d, _, err := OpenDynamicDropped(path, opt)
	return d, err
}

// OpenDynamicDropped is OpenDynamic, also answering the ids of the entries it
// left out (out of the host's bounds, or past its count), for the host to log.
func OpenDynamicDropped(path string, opt DynamicOptions) (*Dynamic, []string, error) {
	if path == "" {
		return nil, nil, nil
	}
	if !filepath.IsAbs(path) {
		return nil, nil, errf("OVERLAY_TOPICS_DYNAMIC_FILE %q must be an absolute path", path)
	}
	d := &Dynamic{path: path, opt: opt, ents: map[string]DynamicEntry{}}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return d, nil, nil
	case err != nil:
		return nil, nil, errf("OVERLAY_TOPICS_DYNAMIC_FILE: %v", err)
	}
	var f struct {
		Entries []DynamicEntry `json:"entries"`
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return nil, nil, errf("OVERLAY_TOPICS_DYNAMIC_FILE %s: %v", path, err)
	}
	sort.Slice(f.Entries, func(i, j int) bool { return f.Entries[i].ID < f.Entries[j].ID })
	var dropped []string
	for _, e := range f.Entries {
		if _, dup := d.ents[e.ID]; dup {
			return nil, nil, errf("OVERLAY_TOPICS_DYNAMIC_FILE %s: entry %s twice", path, e.ID)
		}
		if d.validate(e) != nil || len(d.ents) >= opt.Max {
			dropped = append(dropped, e.ID)
			continue
		}
		d.ents[e.ID] = e
	}
	return d, dropped, nil
}

func (d *Dynamic) validate(e DynamicEntry) error {
	if !dynID.MatchString(e.ID) {
		return fmt.Errorf("entry id %q: 1 to 128 of letters, digits, _ . : -", e.ID)
	}
	if len(e.Settings) == 0 {
		return fmt.Errorf("entry %s names no setting", e.ID)
	}
	for k, items := range e.Settings {
		if !slices.Contains(d.opt.Keys, k) {
			return fmt.Errorf("entry %s: %s is not a setting this host lets applications append to (OVERLAY_TOPICS_DYNAMIC_KEYS: %s)",
				e.ID, k, strings.Join(d.opt.Keys, ","))
		}
		if len(items) == 0 {
			return fmt.Errorf("entry %s: %s has no item", e.ID, k)
		}
		for _, it := range items {
			if it == "" || strings.ContainsAny(it, ", \t\n\r") || len(it) > 4096 {
				return fmt.Errorf("entry %s: %s item %q: one list item, no comma or space", e.ID, k, it)
			}
		}
	}
	if !e.Expires.After(e.Updated) || e.Expires.Sub(e.Updated) > d.opt.MaxTTL {
		return fmt.Errorf("entry %s: a lifetime of 1 s to %s is required", e.ID, d.opt.MaxTTL)
	}
	return nil
}

// Check is whether e may be kept: the bounds, and room for it.
func (d *Dynamic) Check(e DynamicEntry) error {
	if d == nil {
		return errors.New("this host takes no dynamic topics (OVERLAY_TOPICS_DYNAMIC_FILE is not set)")
	}
	if err := d.validate(e); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.roomLocked(e.ID)
}

func (d *Dynamic) roomLocked(id string) error {
	if _, ok := d.ents[id]; !ok && len(d.ents) >= d.opt.Max {
		return fmt.Errorf("this host keeps at most %d asks (OVERLAY_TOPICS_DYNAMIC_MAX)", d.opt.Max)
	}
	return nil
}

// Put adds or replaces an entry and writes the file. It answers the entry it
// replaced, if any, for Undo.
func (d *Dynamic) Put(e DynamicEntry) (prev *DynamicEntry, err error) {
	if err := d.Check(e); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.roomLocked(e.ID); err != nil {
		return nil, err
	}
	if p, had := d.ents[e.ID]; had {
		prev = &p
	}
	d.ents[e.ID] = e
	if err := d.write(); err != nil {
		d.restoreLocked(e.ID, prev)
		return nil, err
	}
	return prev, nil
}

// Drop removes the entry e stored, if the id still holds it (a later Put of
// the id stands), and reports whether it did. A failed ask is dropped, never
// rolled back to an earlier version: that version may be the one that failed.
func (d *Dynamic) Drop(e DynamicEntry) (bool, error) {
	if d == nil {
		return false, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	cur, ok := d.ents[e.ID]
	if !ok || !cur.Updated.Equal(e.Updated) {
		return false, nil
	}
	delete(d.ents, e.ID)
	if err := d.write(); err != nil {
		d.ents[e.ID] = cur
		return false, err
	}
	return true, nil
}

func (d *Dynamic) restoreLocked(id string, prev *DynamicEntry) {
	if prev == nil {
		delete(d.ents, id)
	} else {
		d.ents[id] = *prev
	}
}

// Delete removes an entry and writes the file; it reports whether there was one.
func (d *Dynamic) Delete(id string) (bool, error) {
	if d == nil {
		return false, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	prev, ok := d.ents[id]
	if !ok {
		return false, nil
	}
	delete(d.ents, id)
	if err := d.write(); err != nil {
		d.ents[id] = prev
		return false, err
	}
	return true, nil
}

// Expire removes the entries whose lifetime ran out by now and answers their
// ids.
func (d *Dynamic) Expire(now time.Time) ([]string, error) {
	if d == nil {
		return nil, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	saved := map[string]DynamicEntry{}
	for id, e := range d.ents {
		if !now.Before(e.Expires) {
			saved[id] = e
			delete(d.ents, id)
		}
	}
	if len(saved) == 0 {
		return nil, nil
	}
	if err := d.write(); err != nil {
		for id, e := range saved {
			d.ents[id] = e
		}
		return nil, err
	}
	gone := make([]string, 0, len(saved))
	for id := range saved {
		gone = append(gone, id)
	}
	sort.Strings(gone)
	return gone, nil
}

// List answers the entries, by id.
func (d *Dynamic) List() []DynamicEntry {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]DynamicEntry, 0, len(d.ents))
	for _, e := range d.ents {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Layer answers get with every entry's items appended to their keys' comma
// lists, once each, in id order. The snapshot is taken now: a later Put
// takes effect at the next Layer.
func (d *Dynamic) Layer(get func(string) string) func(string) string {
	if d == nil {
		return get
	}
	return layerEntries(d.List(), get)
}

// LayerWith is Layer as it would be with e put: what a reload would read if
// e were kept, for checking it first.
func (d *Dynamic) LayerWith(e DynamicEntry, get func(string) string) func(string) string {
	ents := slices.DeleteFunc(d.List(), func(x DynamicEntry) bool { return x.ID == e.ID })
	ents = append(ents, e)
	sort.Slice(ents, func(i, j int) bool { return ents[i].ID < ents[j].ID })
	return layerEntries(ents, get)
}

func layerEntries(ents []DynamicEntry, get func(string) string) func(string) string {
	add := map[string][]string{}
	for _, e := range ents {
		keys := make([]string, 0, len(e.Settings))
		for k := range e.Settings {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			add[k] = append(add[k], e.Settings[k]...)
		}
	}
	return func(k string) string {
		extra := add[k]
		if len(extra) == 0 {
			return get(k)
		}
		var items []string
		for _, it := range strings.Split(get(k), ",") {
			if it = strings.TrimSpace(it); it != "" {
				items = append(items, it)
			}
		}
		for _, it := range extra {
			if !slices.Contains(items, it) {
				items = append(items, it)
			}
		}
		return strings.Join(items, ",")
	}
}

// write saves the entries atomically: a temporary file of mode 0600, synced,
// renamed over the file, and the directory synced.
func (d *Dynamic) write() error {
	out := struct {
		Entries []DynamicEntry `json:"entries"`
	}{Entries: []DynamicEntry{}}
	for _, e := range d.ents {
		out.Entries = append(out.Entries, e)
	}
	sort.Slice(out.Entries, func(i, j int) bool { return out.Entries[i].ID < out.Entries[j].ID })
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	tmp := d.path + ".tmp"
	fail := func(err error) error {
		_ = os.Remove(tmp)
		return fmt.Errorf("dynamic topics: %w", err)
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fail(err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fail(err)
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		_ = f.Close()
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fail(err)
	}
	if err := f.Close(); err != nil {
		return fail(err)
	}
	if err := os.Rename(tmp, d.path); err != nil {
		return fail(err)
	}
	if dir, err := os.Open(filepath.Dir(d.path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}
