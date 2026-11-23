package config

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

// Source is where the host reads its settings: the process environment with
// the file OVERLAY_ENV_FILE names laid over it. A reload (SIGHUP, POST
// /admin/reload) reads the file again, so a setting edited there takes
// effect without a restart; the environment a running process was started
// with never changes. A key the file held when the host started and holds no
// longer reads as unset, even where the unit loaded the same file as its
// EnvironmentFile, so removing a line removes the setting.
type Source struct {
	path    string
	started map[string]bool
}

// NewSource reads OVERLAY_ENV_FILE, if set, and answers the source with the
// getter it gives now. Without the variable the getter is the process
// environment and a reload changes nothing.
func NewSource() (*Source, func(string) string, error) {
	s := &Source{path: strings.TrimSpace(os.Getenv("OVERLAY_ENV_FILE")), started: map[string]bool{}}
	if s.path == "" {
		return s, os.Getenv, nil
	}
	vals, err := ReadEnvFile(s.path)
	if err != nil {
		return nil, nil, err
	}
	for k := range vals {
		s.started[k] = true
	}
	return s, s.getter(vals), nil
}

// File is the file the source reads; empty when none is set.
func (s *Source) File() string { return s.path }

// Read reads the file again and answers the getter for it.
func (s *Source) Read() (func(string) string, error) {
	if s.path == "" {
		return os.Getenv, nil
	}
	vals, err := ReadEnvFile(s.path)
	if err != nil {
		return nil, err
	}
	return s.getter(vals), nil
}

func (s *Source) getter(vals map[string]string) func(string) string {
	return func(k string) string {
		if v, ok := vals[k]; ok {
			return v
		}
		if s.started[k] {
			return ""
		}
		return os.Getenv(k)
	}
}

// ReadEnvFile reads a file of KEY=VALUE lines as systemd's EnvironmentFile
// does for the forms an operator writes: blank lines and lines starting
// with # or ; are skipped, an optional leading "export " is dropped, and a
// value wholly in single or double quotes loses them. Anything else is an
// error, never a guess.
func ReadEnvFile(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errf("OVERLAY_ENV_FILE: %v", err)
	}
	defer func() { _ = f.Close() }()
	vals := map[string]string{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' || line[0] == ';' {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" || strings.ContainsAny(k, " \t\"'") {
			return nil, errf("OVERLAY_ENV_FILE %s line %d: not KEY=VALUE", path, n)
		}
		v = strings.TrimSpace(v)
		if len(v) >= 2 && (v[0] == '"' || v[0] == '\'') && v[len(v)-1] == v[0] {
			v = v[1 : len(v)-1]
		}
		vals[k] = v
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("OVERLAY_ENV_FILE %s: %w", path, err)
	}
	return vals, nil
}
