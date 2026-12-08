// Package hostrig runs the whole host (internal/host, exactly what the
// binary runs) in process for a test: a host built on a configuration,
// served by a test HTTP server, with what a test needs of it (start, stop,
// restart, a POST and a GET).
//
// It is the engine's own harness: its fields are the engine's internal types,
// for tests in this repository that read the store, the engine or the
// configuration behind the host. pkg/hosttest is the same host for a test in
// another repository, from settings alone.
package hostrig

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// Version is the version a rig's host is built with.
const Version = "it"

// Rig is one host in process. A test fills T and Cfg (and what else it
// uses) and calls Start; Stop is the test's to register with t.Cleanup.
type Rig struct {
	T testing.TB
	// Cfg is the configuration the host is built on, at each Start.
	Cfg *config.Config
	// Getenv is where the modules read their settings; nil is the process
	// environment.
	Getenv func(string) string
	// Hdr is the header API stand-in Cfg.ChainTrackerURL names, for a test
	// that moves the chain; the rig does not read it.
	Hdr *testutil.Headers
	// Dir is the directory the test keeps the host's files under; the rig
	// does not read it.
	Dir string

	// H is the running host and Srv the server in front of its handler,
	// from Start to Stop. A test that serves something else (a reloader)
	// sets Srv alone and uses Post and Get.
	H   *host.Host
	Srv *httptest.Server
}

// Open builds the host on Cfg, checks it is ready and serves it. A host
// that does not build (a module's refusal, a store that does not open) is
// the error.
func (r *Rig) Open() error {
	get := r.Getenv
	if get == nil {
		get = os.Getenv
	}
	h, err := host.NewFrom(r.T.Context(), r.Cfg, get, Version, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		return err
	}
	if !h.Probe(r.T.Context()) {
		_ = h.Close(context.Background())
		return errors.New("the host is not ready: its store or its chain tracker does not answer")
	}
	r.H, r.Srv = h, httptest.NewServer(h.Handler)
	return nil
}

// Start is Open, failing the test when the host does not build.
func (r *Rig) Start() {
	r.T.Helper()
	if err := r.Open(); err != nil {
		r.T.Fatal(err)
	}
}

// Stop closes the server and the host (the store with it). A stopped rig
// stays stopped: calling it again does nothing.
func (r *Rig) Stop() {
	if r.Srv != nil {
		r.Srv.Close()
		_ = r.H.Close(context.Background())
		r.Srv, r.H = nil, nil
	}
}

// Restart stops the host and builds it again on the same configuration and
// the same files.
func (r *Rig) Restart() { r.Stop(); r.Start() }

// Post sends body to path, with an x-topics header when topicsHdr is not
// empty, and returns the status and the body of the answer.
func (r *Rig) Post(path, topicsHdr string, body []byte) (int, string) {
	r.T.Helper()
	req, _ := http.NewRequest(http.MethodPost, r.Srv.URL+path, bytes.NewReader(body))
	if topicsHdr != "" {
		req.Header.Set("x-topics", topicsHdr)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.T.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// Submit posts a BEEF to /submit for the topics topicsHdr names (one, a
// comma-separated list or a JSON array, as the x-topics header takes).
func (r *Rig) Submit(topicsHdr string, beef []byte) (int, string) {
	r.T.Helper()
	return r.Post("/submit", topicsHdr, beef)
}

// Get returns the status and the body of a GET of path.
func (r *Rig) Get(path string) (int, string) {
	r.T.Helper()
	resp, err := http.Get(r.Srv.URL + path)
	if err != nil {
		r.T.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}
