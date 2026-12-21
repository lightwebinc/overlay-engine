// Package httpapi is the host's HTTP surface, path for path and shape for
// shape with the TypeScript reference host (overlay-blueprints src/http.ts):
//
//	POST /submit   BRC-22: body = BEEF bytes, header x-topics (and the bridge's
//	               SPV marker, internal/bridgetrust); answers the BARE STEAK map;
//	               429 to a remote client over its budget (SubmitBudget)
//	POST /lookup   BRC-24: {service, query}; answers {type, outputs:[{beef:[bytes], outputIndex}]}
//	GET  /listTopicManagers
//	GET  /hostEvidence
//	               the topic managers this host carries, name to metadata, as
//	               overlay-express answers it; with an ETag (a matching
//	               If-None-Match answers 304). overlay-bridge -topics-from
//	               engine follows it.
//	GET  /healthz  liveness
//	GET  /readyz   storage and the chain tracker both answer
//	GET  /metrics  Prometheus
//
//	POST /admin/reload      read the topic settings again (host Reloader)
//	POST /admin/checkpoint  store backup: the index, the modules' state, the blobs
//	POST /admin/gc          store gc (blobs and metas no row refers to)
//	POST /admin/prune       the anytx retention, now
//	GET  /admin/stats       the store's counts
//	               (the /admin routes answer loopback callers only; docs/storage.md)
//
//	POST /requestSyncResponse, POST /requestForeignGASPNode
//	               the GASP peer routes (internal/catchup), to the configured peers
//
// All are mounted at the ROOT, as the released Express server does. The
// TypeScript host's other /admin routes are not served.
package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	bmodule "github.com/lightwebinc/bcommon/module"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/lightwebinc/overlay-engine/internal/bridgetrust"
	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/pipeline"
	"github.com/lightwebinc/overlay-engine/internal/safe"
)

// MaxBody matches the bridge's object ceiling; MaxQuestion is generous for a
// BRC-24 question and three orders of magnitude below it.
const (
	MaxBody     = 64 << 20
	MaxQuestion = 64 << 10
)

// Submitter is the pipeline, as the server sees it.
type Submitter interface {
	Submit(ctx context.Context, raw []byte, topics []string) (overlay.Steak, error)
}

// BridgeVerifiedSubmitter is a Submitter that can take an object whose
// overlay-bridge marker was accepted, verifying everything but its scripts
// (the pipeline's SubmitBridgeVerified). A Submitter without it verifies
// every object in full.
type BridgeVerifiedSubmitter interface {
	SubmitBridgeVerified(ctx context.Context, raw []byte, topics []string) (overlay.Steak, error)
}

// Looker is the engine's lookup.
type Looker interface {
	Lookup(ctx context.Context, q *lookup.LookupQuestion) (*lookup.LookupAnswer, error)
}

// Deps is what the server needs.
type Deps struct {
	Submit  Submitter
	Lookup  Looker
	Topics  []string
	Ready   func() bool
	Metrics *metrics.Metrics
	Log     *slog.Logger
	// Checkpoint writes a checkpoint named name (with the blob snapshot when
	// blobs) and answers what it wrote, its directory as "dir". Nil leaves
	// POST /admin/checkpoint unserved. The /admin routes answer loopback
	// callers only: the backup timer and the operator on the host, never a
	// remote client.
	Checkpoint func(ctx context.Context, name string, blobs bool) (any, error)
	// GC runs store gc; ok false is a maintenance pass running (409). Nil
	// leaves POST /admin/gc unserved.
	GC func(ctx context.Context, dryRun, rowless bool) (res any, ok bool, err error)
	// Prune runs the anytx retention now, keeping keep when it is above
	// zero instead of the configured hours; ok false as GC's. Nil leaves
	// POST /admin/prune unserved.
	Prune func(ctx context.Context, dryRun bool, keep time.Duration) (res any, ok bool, err error)
	// Stats counts the store (files: the blob files too). Nil leaves GET
	// /admin/stats unserved.
	Stats func(ctx context.Context, files bool) (any, error)
	// GASP mounts the GASP peer routes (internal/catchup Server); nil leaves
	// them unserved.
	GASP interface{ Register(mux *http.ServeMux) }
	// Reload reads the host's topic settings again and rebuilds the host on
	// them (host Reloader); nil leaves POST /admin/reload unserved.
	Reload func(ctx context.Context) (any, error)
	// Dynamic serves the topics local applications ask for (host Reloader);
	// nil leaves /admin/topics unserved.
	Dynamic TopicsAdmin
	// TopicManagers lists the carried topic managers (the engine's
	// ListTopicManagers); nil leaves GET /listTopicManagers unserved.
	TopicManagers func() map[string]*overlay.MetaData
	// HostEvidence answers the engine's host evidence (GET /hostEvidence):
	// ok false is no host stamp home, answered 404, as is a nil func.
	HostEvidence func() (any, bool)
	// Trust judges overlay-bridge's SPV marker on POST /submit; nil is
	// trust off (a marker counts as disabled and the object is verified in
	// full).
	Trust *bridgetrust.Trust
	// Budget is each remote client's budget on POST /submit; nil is none.
	Budget *SubmitBudget
	// Guard reports a panic in a route (internal/safe): the request answers
	// 500 and the host goes on. Nil recovers and logs without counting.
	Guard *safe.Guard
}

// Handler builds the mux.
func Handler(d Deps) http.Handler {
	carried := map[string]bool{}
	for _, t := range d.Topics {
		carried[t] = true
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !d.Ready() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]bool{"ready": false})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ready": true})
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(d.Metrics.Reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("POST /submit", func(w http.ResponseWriter, r *http.Request) { submit(d, carried, w, r) })
	mux.HandleFunc("POST /lookup", func(w http.ResponseWriter, r *http.Request) { lookupRoute(d, w, r) })
	if d.TopicManagers != nil {
		mux.HandleFunc("GET /listTopicManagers", func(w http.ResponseWriter, r *http.Request) { listTopicManagers(d, w, r) })
		mux.HandleFunc("GET /hostEvidence", func(w http.ResponseWriter, _ *http.Request) { hostEvidence(d, w) })
	}
	if d.Reload != nil {
		mux.HandleFunc("POST /admin/reload", func(w http.ResponseWriter, r *http.Request) {
			if !local(w, r) {
				return
			}
			res, err := d.Reload(r.Context())
			if err != nil {
				writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "result": res})
				return
			}
			writeJSON(w, http.StatusOK, res)
		})
	}
	if d.Dynamic != nil {
		mux.HandleFunc("GET /admin/topics", func(w http.ResponseWriter, r *http.Request) {
			if local(w, r) {
				writeJSON(w, http.StatusOK, d.Dynamic.List())
			}
		})
		mux.HandleFunc("POST /admin/topics", func(w http.ResponseWriter, r *http.Request) {
			if !local(w, r) {
				return
			}
			var req TopicsAsk
			body, err := readBody(w, r, MaxQuestion)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "could not read the request body"})
				return
			}
			dec := json.NewDecoder(bytes.NewReader(body))
			dec.DisallowUnknownFields() // a misspelled ttl_seconds must not mean "forever"
			if err := dec.Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "the body is not {id, settings, ttl_seconds}: " + err.Error()})
				return
			}
			res, err := d.Dynamic.Put(r.Context(), req)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error(), "result": res})
				return
			}
			writeJSON(w, http.StatusOK, res)
		})
		mux.HandleFunc("DELETE /admin/topics/{id}", func(w http.ResponseWriter, r *http.Request) {
			if !local(w, r) {
				return
			}
			res, err := d.Dynamic.Delete(r.Context(), r.PathValue("id"))
			if err != nil {
				writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "result": res})
				return
			}
			writeJSON(w, http.StatusOK, res)
		})
	}
	if d.Checkpoint != nil {
		mux.HandleFunc("POST /admin/checkpoint", func(w http.ResponseWriter, r *http.Request) { checkpointRoute(d, w, r) })
	}
	if d.GC != nil {
		mux.HandleFunc("POST /admin/gc", func(w http.ResponseWriter, r *http.Request) { gcRoute(d, w, r) })
	}
	if d.Prune != nil {
		mux.HandleFunc("POST /admin/prune", func(w http.ResponseWriter, r *http.Request) { pruneRoute(d, w, r) })
	}
	if d.Stats != nil {
		mux.HandleFunc("GET /admin/stats", func(w http.ResponseWriter, r *http.Request) { statsRoute(d, w, r) })
	}
	if d.GASP != nil {
		d.GASP.Register(mux)
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	})
	return recovered(d, mux)
}

// recovered answers 500 to a request whose route panics, and reports the
// panic (overlay_go_panics_total{module="host",where="http"}; a panic inside
// a module's manager or service is recovered nearer, under the module's
// name). net/http would only close the connection and log.
//
// A route that panics after it began its answer cannot answer 500: the
// status is sent. The panic is reported and the connection is cut
// (http.ErrAbortHandler), so the client sees a broken answer and never a
// whole-looking one with a second body after it.
func recovered(d Deps, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &startedWriter{ResponseWriter: w}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler { //nolint:errorlint // net/http's sentinel, compared as it compares it
				panic(v)
			}
			_ = d.Guard.Report(safe.Host, "http", v, "method", r.Method, "path", r.URL.Path, "answer_started", sw.started)
			if sw.started {
				panic(http.ErrAbortHandler)
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		}()
		next.ServeHTTP(sw, r)
	})
}

// startedWriter notes whether the answer's header was sent.
type startedWriter struct {
	http.ResponseWriter
	started bool
}

func (w *startedWriter) WriteHeader(code int) {
	w.started = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *startedWriter) Write(p []byte) (int, error) {
	w.started = true
	return w.ResponseWriter.Write(p)
}

// Unwrap gives http.ResponseController the writer underneath.
func (w *startedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func submit(d Deps, carried map[string]bool, w http.ResponseWriter, r *http.Request) {
	malformed := func(code int, msg string) {
		d.Metrics.Submits.WithLabelValues(metrics.ResultMalformed).Inc()
		writeJSON(w, code, map[string]string{"error": msg})
	}
	// Refused by its declared length before a byte of the body is read.
	if r.ContentLength > MaxBody {
		malformed(http.StatusRequestEntityTooLarge, fmt.Sprintf("body exceeds %d bytes", MaxBody))
		return
	}
	// The client's budget, also before the body: a request over it costs
	// the host nothing but this answer.
	reserved, which, wait := d.Budget.Take(r.RemoteAddr, r.ContentLength)
	if which != "" {
		d.Metrics.SubmitLimited.WithLabelValues(which).Inc()
		w.Header().Set("Retry-After", strconv.Itoa(retrySeconds(wait)))
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "over this client's submit budget (" + which + "); send again after Retry-After"})
		return
	}
	// A body of undeclared length holds the largest body of the client's
	// budget until the request ends; what it did not use goes back then,
	// on every path out of here.
	var read int64
	defer func() { reserved.Used(read) }()
	topics, err := ParseTopics(r.Header.Values("X-Topics"))
	if err != nil {
		malformed(http.StatusBadRequest, err.Error())
		return
	}
	var unknown []string
	for _, t := range topics {
		if !carried[t] {
			unknown = append(unknown, t)
		}
	}
	if len(unknown) > 0 {
		malformed(http.StatusBadRequest, "this host does not carry: "+strings.Join(unknown, ", "))
		return
	}
	body, err := readBody(w, r, MaxBody)
	read = int64(len(body))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			malformed(http.StatusRequestEntityTooLarge, fmt.Sprintf("body exceeds %d bytes", MaxBody))
		} else {
			malformed(http.StatusBadRequest, "could not read the request body")
		}
		return
	}
	if len(body) == 0 {
		malformed(http.StatusBadRequest, "missing or empty BEEF body")
		return
	}
	// The bridge's marker (internal/bridgetrust): accepted, it waives the
	// scripts of these exact bytes; judged anything else, it is ignored and
	// the object is verified in full.
	trusted := false
	if marks := r.Header.Values(bridgetrust.Header); len(marks) > 0 {
		res := d.Trust.Check(r.RemoteAddr, marks, body)
		d.Metrics.BridgeMarker.WithLabelValues(string(res)).Inc()
		switch res {
		case bridgetrust.Accepted:
			trusted = true
		case bridgetrust.NotLoopback, bridgetrust.BadMAC:
			d.Log.Info("bridge marker ignored; verifying in full", "result", res, "remote", r.RemoteAddr)
		}
	}
	var steak overlay.Steak
	if bv, ok := d.Submit.(BridgeVerifiedSubmitter); ok && trusted {
		steak, err = bv.SubmitBridgeVerified(r.Context(), body, topics)
	} else {
		steak, err = d.Submit.Submit(r.Context(), body, topics)
	}
	if err != nil {
		code := http.StatusBadRequest
		switch pipeline.KindOf(err) {
		case pipeline.KindUnavailable, pipeline.KindPending:
			// Not a verdict on the object: retry. Pending is a topic
			// manager's deferral (pkg/module Deferral): the same
			// submission sent again is decided then.
			w.Header().Set("Retry-After", "1")
			code = http.StatusServiceUnavailable
		case pipeline.KindError:
			code = http.StatusInternalServerError
		}
		d.Log.Info("submit failed", "kind", pipeline.KindOf(err), "err", err)
		writeJSON(w, code, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, steakJSON(steak))
}

// admittance is one topic's STEAK entry in the TypeScript engine's shape:
// arrays always present, coinsRemoved only when non-empty.
type admittance struct {
	OutputsToAdmit []uint32 `json:"outputsToAdmit"`
	CoinsToRetain  []uint32 `json:"coinsToRetain"`
	CoinsRemoved   []uint32 `json:"coinsRemoved,omitempty"`
}

func steakJSON(s overlay.Steak) map[string]admittance {
	out := make(map[string]admittance, len(s))
	for t, ai := range s {
		a := admittance{OutputsToAdmit: []uint32{}, CoinsToRetain: []uint32{}}
		if ai != nil {
			if ai.OutputsToAdmit != nil {
				a.OutputsToAdmit = ai.OutputsToAdmit
			}
			if ai.CoinsToRetain != nil {
				a.CoinsToRetain = ai.CoinsToRetain
			}
			a.CoinsRemoved = ai.CoinsRemoved
		}
		out[t] = a
	}
	return out
}

func lookupRoute(d Deps, w http.ResponseWriter, r *http.Request) {
	body, err := readBody(w, r, MaxQuestion)
	if err != nil {
		d.Metrics.Lookups.WithLabelValues(metrics.ResultMalformed).Inc()
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": fmt.Sprintf("body exceeds %d bytes", MaxQuestion)})
		} else {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "could not read the request body"})
		}
		return
	}
	var q lookup.LookupQuestion
	if err := json.Unmarshal(body, &q); err != nil || q.Service == "" {
		d.Metrics.Lookups.WithLabelValues(metrics.ResultMalformed).Inc()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "a lookup is {service, query}"})
		return
	}
	ans, err := d.Lookup.Lookup(r.Context(), &q)
	if err != nil {
		d.Metrics.Lookups.WithLabelValues(metrics.ResultError).Inc()
		msg := err.Error()
		if errors.Is(err, engine.ErrUnknownTopic) {
			msg = "unknown lookup service: " + q.Service
		}
		code := http.StatusBadRequest
		var pe *safe.PanicError
		if errors.As(err, &pe) {
			// The service panicked (recovered and reported under its
			// module): the host's failure, not the question's.
			code, msg = http.StatusInternalServerError, "internal error"
		}
		writeJSON(w, code, map[string]string{"error": msg})
		return
	}
	d.Metrics.Lookups.WithLabelValues(metrics.ResultOK).Inc()
	writeAnswer(w, ans)
}

// writeAnswer renders an answer as the TypeScript engine does: an output's
// BEEF is a JSON array of byte values, not go-sdk's base64 string.
func writeAnswer(w http.ResponseWriter, a *lookup.LookupAnswer) {
	var b strings.Builder
	switch a.Type {
	case lookup.AnswerTypeFreeform:
		res, err := json.Marshal(a.Result)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "unencodable answer"})
			return
		}
		b.WriteString(`{"type":"freeform","result":`)
		b.Write(res)
		b.WriteString(`}`)
	default:
		// A service that hydrated its own answer carries each output's
		// context in Result (bcommon module.HydratedOutput); the TypeScript
		// engine writes a formula's context the same way.
		outs := make([]bmodule.HydratedOutput, 0, len(a.Outputs))
		if hydrated, ok := a.Result.([]bmodule.HydratedOutput); ok {
			outs = hydrated
		} else {
			for _, o := range a.Outputs {
				outs = append(outs, bmodule.HydratedOutput{Beef: o.Beef, OutputIndex: o.OutputIndex})
			}
		}
		b.WriteString(`{"type":"output-list","outputs":[`)
		for i, o := range outs {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(`{"beef":`)
			writeBytes(&b, o.Beef)
			b.WriteString(`,"outputIndex":`)
			b.WriteString(strconv.FormatUint(uint64(o.OutputIndex), 10))
			if o.Context != nil {
				b.WriteString(`,"context":`)
				writeBytes(&b, o.Context)
			}
			b.WriteByte('}')
		}
		b.WriteString(`]}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, b.String())
}

// writeBytes writes bytes as a JSON array of byte values.
func writeBytes(b *strings.Builder, bytes []byte) {
	b.WriteByte('[')
	for j, c := range bytes {
		if j > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(int(c)))
	}
	b.WriteByte(']')
}

// ParseTopics reads x-topics in both wire forms: a JSON array (the SDK's
// facilitator) or a comma list (the generated server's binder). Values are
// trimmed; a repeated header, an empty entry or no topic at all is an error
// rather than a silently shorter list. (Upstream's Go server comma-splits
// UNTRIMMED and reads only the first value; this host does not inherit that.)
func ParseTopics(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, errors.New("missing x-topics header")
	}
	if len(values) > 1 {
		return nil, errors.New("x-topics sent more than once; send one header")
	}
	raw := strings.TrimSpace(values[0])
	if raw == "" {
		return nil, errors.New("empty x-topics header")
	}
	var names []string
	if strings.HasPrefix(raw, "[") {
		var arr []any
		if err := json.Unmarshal([]byte(raw), &arr); err != nil {
			return nil, errors.New("x-topics is not a list")
		}
		for _, v := range arr {
			s, ok := v.(string)
			if !ok {
				s = fmt.Sprint(v)
			}
			names = append(names, s)
		}
	} else {
		names = strings.Split(raw, ",")
	}
	out := make([]string, 0, len(names))
	seen := map[string]bool{}
	for _, n := range names {
		n = strings.TrimSpace(n)
		if n == "" {
			return nil, errors.New("x-topics contains an empty topic name")
		}
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("x-topics names no topics")
	}
	return out, nil
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	return io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		code, b = http.StatusInternalServerError, []byte(`{"error":"internal error"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

// local answers 403 to a caller that is not on this host.
func local(w http.ResponseWriter, r *http.Request) bool {
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || !net.ParseIP(ip).IsLoopback() {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "the /admin routes answer callers on this host only"})
		return false
	}
	return true
}

// adminBody reads an /admin request's JSON body into v; an empty body is
// v's zero value.
func adminBody(w http.ResponseWriter, r *http.Request, v any) bool {
	body, err := readBody(w, r, MaxQuestion)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "could not read the request body"})
		return false
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return true
	}
	if err := json.Unmarshal(body, v); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "the body is not the route's JSON: " + err.Error()})
		return false
	}
	return true
}

// adminAnswer writes an /admin result: 200, 409 when busy, 500 with the
// error (and what was done before it) on a failure.
func adminAnswer(d Deps, w http.ResponseWriter, route string, res any, ok bool, err error) {
	switch {
	case !ok:
		writeJSON(w, http.StatusConflict, map[string]string{"error": "a maintenance pass (retention, prune or gc) is running; ask again when it ends"})
	case err != nil:
		d.Log.Warn(route+" failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error(), "result": res})
	default:
		writeJSON(w, http.StatusOK, res)
	}
}

// checkpointRoute: POST /admin/checkpoint {"name": "<one path component>",
// "blobs": true}; blobs defaults to true. Answers the checkpoint's manifest
// with its "dir".
func checkpointRoute(d Deps, w http.ResponseWriter, r *http.Request) {
	if !local(w, r) {
		return
	}
	req := struct {
		Name  string `json:"name"`
		Blobs *bool  `json:"blobs"`
	}{}
	if !adminBody(w, r, &req) {
		return
	}
	if req.Name == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": `a checkpoint request is {"name": "..."}`})
		return
	}
	blobs := req.Blobs == nil || *req.Blobs
	res, err := d.Checkpoint(r.Context(), req.Name, blobs)
	if err != nil {
		d.Log.Warn("checkpoint failed", "name", req.Name, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// gcRoute: POST /admin/gc {"dry_run": bool, "rowless": bool}.
func gcRoute(d Deps, w http.ResponseWriter, r *http.Request) {
	if !local(w, r) {
		return
	}
	req := struct {
		DryRun  bool `json:"dry_run"`
		Rowless bool `json:"rowless"`
	}{}
	if !adminBody(w, r, &req) {
		return
	}
	res, ok, err := d.GC(r.Context(), req.DryRun, req.Rowless)
	adminAnswer(d, w, "gc", res, ok, err)
}

// pruneRoute: POST /admin/prune {"dry_run": bool, "keep_hours": n}.
func pruneRoute(d Deps, w http.ResponseWriter, r *http.Request) {
	if !local(w, r) {
		return
	}
	req := struct {
		DryRun    bool    `json:"dry_run"`
		KeepHours float64 `json:"keep_hours"`
	}{}
	if !adminBody(w, r, &req) {
		return
	}
	if req.KeepHours < 0 || req.KeepHours > 87_600 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "keep_hours is from 0 (the configured keep) to 87600"})
		return
	}
	res, ok, err := d.Prune(r.Context(), req.DryRun, time.Duration(req.KeepHours*float64(time.Hour)))
	if ok && err != nil && res == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	adminAnswer(d, w, "prune", res, ok, err)
}

// statsRoute: GET /admin/stats[?files=1].
func statsRoute(d Deps, w http.ResponseWriter, r *http.Request) {
	if !local(w, r) {
		return
	}
	files := r.URL.Query().Get("files") == "1"
	res, err := d.Stats(r.Context(), files)
	adminAnswer(d, w, "stats", res, true, err)
}

// listTopicManagers answers the carried topic managers as overlay-express
// does: a JSON object of topic name to metadata. A manager with no metadata
// is answered with its name. The ETag is a hash of the body, so a follower
// asking again with it costs a 304 until the list changes.
func listTopicManagers(d Deps, w http.ResponseWriter, r *http.Request) {
	list := d.TopicManagers()
	out := make(map[string]*overlay.MetaData, len(list))
	for name, md := range list {
		if md == nil {
			md = &overlay.MetaData{Name: name}
		}
		out[name] = md
	}
	body, err := json.Marshal(out) // map keys sorted: the same list, the same bytes
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	sum := sha256.Sum256(body)
	etag := `"` + hex.EncodeToString(sum[:16]) + `"`
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "no-cache")
	if etagMatches(r.Header.Values("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

// hostEvidence answers the engine's host evidence: its sheets and a
// carrier for each carried topic (internal/hostevidence Answer), or 404
// when the engine keeps none, which overlay-bridge reads as "offers none".
func hostEvidence(d Deps, w http.ResponseWriter) {
	if d.HostEvidence == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "this engine keeps no host evidence"})
		return
	}
	a, ok := d.HostEvidence()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "this engine keeps no host evidence"})
		return
	}
	w.Header().Set("Cache-Control", "no-cache")
	writeJSON(w, http.StatusOK, a)
}

// etagMatches is If-None-Match's weak comparison: any listed tag, weak or
// strong, equal to etag, or *.
func etagMatches(vals []string, etag string) bool {
	for _, v := range vals {
		for _, t := range strings.Split(v, ",") {
			t = strings.TrimPrefix(strings.TrimSpace(t), "W/")
			if t == etag || t == "*" {
				return true
			}
		}
	}
	return false
}

// TopicsAsk is a local application's ask for topics while it uses them.
type TopicsAsk struct {
	ID       string              `json:"id"`
	Settings map[string][]string `json:"settings"`
	// TTLSeconds is the ask's lifetime, required (1 s up to the host's
	// OVERLAY_TOPICS_DYNAMIC_MAX_TTL_SECONDS), refreshed by asking again.
	TTLSeconds int `json:"ttl_seconds"`
}

// TopicsAdmin is what /admin/topics calls.
type TopicsAdmin interface {
	List() any
	Put(ctx context.Context, ask TopicsAsk) (any, error)
	Delete(ctx context.Context, id string) (any, error)
}
