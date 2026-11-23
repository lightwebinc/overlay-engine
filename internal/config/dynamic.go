package config

import (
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
// it uses them (POST /admin/topics): each entry names a topic's settings,
// list items appended to the keys of the host's own settings
// (OVERLAY_TOPICS, BSTORE_BUCKETS ...), and an optional lifetime after
// which, not refreshed, it lapses. It lives in a file the host owns
// (OVERLAY_TOPICS_DYNAMIC_FILE), so a restart carries what was asked for, and
// is laid over the settings source at every load and reload.
//
// It holds no topic state of the engine's: only what was asked, by whom
// (the entry's id) and until when. The engine's reload turns it into
// mounted topics, and a bridge that follows the engine announces them.
type Dynamic struct {
	path string
	mu   sync.Mutex
	ents map[string]DynamicEntry
}

// DynamicEntry is one application's ask.
type DynamicEntry struct {
	// ID names the ask, so the same application refreshes or withdraws it
	// (a bucket name, a site, a stream).
	ID string `json:"id"`
	// Settings are list items appended to the host's settings, by key.
	Settings map[string][]string `json:"settings"`
	// Expires is when the entry lapses unless refreshed; zero never.
	Expires time.Time `json:"expires,omitzero"`
	Updated time.Time `json:"updated"`
}

var (
	dynKey = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	dynID  = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)
)

// dynAllowed is whether an entry may set key: the topic lists and any
// module's own settings, never the host's own (storage, ports, peers ...).
func dynAllowed(key string) bool {
	switch key {
	case "OVERLAY_TOPICS", "OVERLAY_ANYTX_TOPICS":
		return true
	}
	return dynKey.MatchString(key) && !strings.HasPrefix(key, "OVERLAY_") && key != "GOMEMLIMIT" && key != "GOGC"
}

// OpenDynamic reads the file at path, absent being empty. An empty path is a
// host with no dynamic topics: nil, which every method takes.
func OpenDynamic(path string) (*Dynamic, error) {
	if path == "" {
		return nil, nil
	}
	if !filepath.IsAbs(path) {
		return nil, errf("OVERLAY_TOPICS_DYNAMIC_FILE %q must be an absolute path", path)
	}
	d := &Dynamic{path: path, ents: map[string]DynamicEntry{}}
	b, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return d, nil
	case err != nil:
		return nil, errf("OVERLAY_TOPICS_DYNAMIC_FILE: %v", err)
	}
	var f struct {
		Entries []DynamicEntry `json:"entries"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, errf("OVERLAY_TOPICS_DYNAMIC_FILE %s: %v", path, err)
	}
	for _, e := range f.Entries {
		if err := e.validate(); err != nil {
			return nil, errf("OVERLAY_TOPICS_DYNAMIC_FILE %s: %v", path, err)
		}
		d.ents[e.ID] = e
	}
	return d, nil
}

func (e DynamicEntry) validate() error {
	if !dynID.MatchString(e.ID) {
		return fmt.Errorf("entry id %q: 1 to 128 of letters, digits, _ . : -", e.ID)
	}
	if len(e.Settings) == 0 {
		return fmt.Errorf("entry %s names no setting", e.ID)
	}
	for k, items := range e.Settings {
		if !dynAllowed(k) {
			return fmt.Errorf("entry %s: %s is not a setting an application may set (topics and module settings only)", e.ID, k)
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
	return nil
}

// Put adds or replaces an entry and writes the file.
func (d *Dynamic) Put(e DynamicEntry) error {
	if d == nil {
		return errors.New("this host takes no dynamic topics (OVERLAY_TOPICS_DYNAMIC_FILE is not set)")
	}
	if err := e.validate(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	prev, had := d.ents[e.ID]
	d.ents[e.ID] = e
	if err := d.write(); err != nil {
		if had {
			d.ents[e.ID] = prev
		} else {
			delete(d.ents, e.ID)
		}
		return err
	}
	return nil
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
	var gone []string
	for id, e := range d.ents {
		if !e.Expires.IsZero() && !now.Before(e.Expires) {
			gone = append(gone, id)
		}
	}
	if len(gone) == 0 {
		return nil, nil
	}
	saved := map[string]DynamicEntry{}
	for _, id := range gone {
		saved[id] = d.ents[id]
		delete(d.ents, id)
	}
	if err := d.write(); err != nil {
		for id, e := range saved {
			d.ents[id] = e
		}
		return nil, err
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
	add := map[string][]string{}
	for _, e := range d.List() {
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
		base := get(k)
		var items []string
		for _, it := range strings.Split(base, ",") {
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

// write saves the entries atomically: a temporary file, synced, renamed.
func (d *Dynamic) write() error {
	out := struct {
		Entries []DynamicEntry `json:"entries"`
	}{}
	for _, e := range d.ents {
		out.Entries = append(out.Entries, e)
	}
	sort.Slice(out.Entries, func(i, j int) bool { return out.Entries[i].ID < out.Entries[j].ID })
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	tmp := d.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("dynamic topics: %w", err)
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		_ = f.Close()
		return fmt.Errorf("dynamic topics: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("dynamic topics: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("dynamic topics: %w", err)
	}
	return os.Rename(tmp, d.path)
}
