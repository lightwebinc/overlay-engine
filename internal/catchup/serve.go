package catchup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/netip"
	"strconv"
	"strings"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-overlay-services/pkg/core/gasp"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/lightwebinc/bcommon/termsroute"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// MaxQuestion bounds a peer route's request body; MaxPage is the most
// outputs one /requestSyncResponse answers (the TypeScript client's page).
const (
	MaxQuestion = 64 << 10
	MaxPage     = 10_000
)

// Engine is what the peer routes ask of the engine: upstream's two GASP
// providers.
type Engine interface {
	ProvideForeignSyncResponse(ctx context.Context, req *gasp.InitialRequest, topic string) (*gasp.InitialResponse, error)
	ProvideForeignGASPNode(ctx context.Context, graphID, outpoint *transaction.Outpoint, topic string) (*gasp.Node, error)
}

// Finder finds the topic that holds an output: a TypeScript peer names no
// topic on a node request.
type Finder interface {
	FindOutput(ctx context.Context, outpoint *transaction.Outpoint, topic *string, spent *bool, includeBEEF bool) (*engine.Output, error)
}

// Server answers the two GASP peer routes at the root, in the TypeScript
// host's paths and shapes (overlay-blueprints src/http.ts), so a Go and a
// TypeScript peer pull from each other:
//
//	POST /requestSyncResponse     header x-bsv-topic, body {version, since, limit}
//	                              -> {UTXOList: [{txid, outputIndex, score}], since}
//	POST /requestForeignGASPNode  body {graphID: "txid.vout", txid, outputIndex, metadata}
//	                              (x-bsv-topic optional: the TypeScript client sends none)
//	                              -> {graphID, rawTx (hex), outputIndex, proof? (hex)}
//
// A refusal is {error} with 400, as the TypeScript host answers it; beyond
// that host, a caller outside Allow gets 403, one past its request budget
// 429 with Retry-After, and a storage failure 500. A replay-only topic
// (ReplayOnly) is never served.
type Server struct {
	Engine  Engine
	Store   Finder
	Carried []string // OVERLAY_TOPICS
	Topics  []string // the topics GASP carries
	Allow   []netip.Prefix
	Budget  *termsroute.HandshakeBudget
	Metrics *metrics.Metrics
	Log     *slog.Logger
}

// Register mounts the two routes.
func (s *Server) Register(mux *http.ServeMux) {
	carried := map[string]bool{}
	for _, t := range s.Carried {
		carried[t] = true
	}
	mux.HandleFunc("POST /requestSyncResponse", func(w http.ResponseWriter, r *http.Request) { s.syncResponse(carried, w, r) })
	mux.HandleFunc("POST /requestForeignGASPNode", func(w http.ResponseWriter, r *http.Request) { s.node(carried, w, r) })
}

// Allowed reports whether a remote address ("ip:port") may call the routes.
func Allowed(allow []netip.Prefix, remote string) bool {
	ap, err := netip.ParseAddrPort(remote)
	if err != nil {
		return false
	}
	a := ap.Addr().Unmap()
	for _, p := range allow {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

func (s *Server) answer(w http.ResponseWriter, route, result string, code int, v any) {
	s.Metrics.GASPServed.WithLabelValues(route, result).Inc()
	b, err := json.Marshal(v)
	if err != nil {
		code, b = http.StatusInternalServerError, []byte(`{"error":"internal error"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

func (s *Server) refuse(w http.ResponseWriter, route, result string, code int, msg string) {
	s.answer(w, route, result, code, map[string]string{"error": msg})
}

// gate checks the caller and its budget, then reads the body.
func (s *Server) gate(route string, w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if !Allowed(s.Allow, r.RemoteAddr) {
		s.refuse(w, route, "forbidden", http.StatusForbidden, "this host serves GASP to its configured peers only")
		return nil, false
	}
	if s.Budget != nil {
		if v := s.Budget.Take(r.RemoteAddr); !v.OK {
			w.Header().Set("Retry-After", strconv.Itoa(v.RetryAfter))
			s.refuse(w, route, "limited", http.StatusTooManyRequests, "request budget spent ("+v.Limit+")")
			return nil, false
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxQuestion))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			s.refuse(w, route, "malformed", http.StatusRequestEntityTooLarge, fmt.Sprintf("body exceeds %d bytes", MaxQuestion))
		} else {
			s.refuse(w, route, "malformed", http.StatusBadRequest, "could not read the request body")
		}
		return nil, false
	}
	return body, true
}

// servable checks a topic a request names.
func (s *Server) servable(carried map[string]bool, route, topic string, w http.ResponseWriter) bool {
	if !carried[topic] {
		s.refuse(w, route, "unknown-topic", http.StatusBadRequest, "this host does not carry: "+topic)
		return false
	}
	if rule, ok := bmodule.ReplayOnly(topic); ok {
		s.refuse(w, route, "replay-only", http.StatusBadRequest, topic+" is caught up by replay, never by GASP ("+rule+")")
		return false
	}
	return true
}

func (s *Server) syncResponse(carried map[string]bool, w http.ResponseWriter, r *http.Request) {
	const route = "sync"
	body, ok := s.gate(route, w, r)
	if !ok {
		return
	}
	topic := strings.TrimSpace(r.Header.Get("X-BSV-Topic"))
	if !s.servable(carried, route, topic, w) {
		return
	}
	var req gasp.InitialRequest
	if err := json.Unmarshal(body, &req); err != nil || req.Since < 0 || math.IsNaN(req.Since) || math.IsInf(req.Since, 0) {
		s.refuse(w, route, "malformed", http.StatusBadRequest, "a sync request is {version, since, limit}")
		return
	}
	if req.Limit == 0 || req.Limit > MaxPage {
		req.Limit = MaxPage
	}
	resp, err := s.Engine.ProvideForeignSyncResponse(r.Context(), &req, topic)
	if err != nil {
		s.Log.Warn("GASP sync response failed", "topic", topic, "err", err)
		s.refuse(w, route, "error", http.StatusInternalServerError, err.Error())
		return
	}
	if resp.UTXOList == nil {
		resp.UTXOList = []*gasp.Output{} // the TypeScript client wants an array
	}
	s.answer(w, route, "ok", http.StatusOK, resp)
}

func (s *Server) node(carried map[string]bool, w http.ResponseWriter, r *http.Request) {
	const route = "node"
	body, ok := s.gate(route, w, r)
	if !ok {
		return
	}
	var req gasp.NodeRequest
	if err := json.Unmarshal(body, &req); err != nil || req.GraphID == nil || req.Txid == nil {
		s.refuse(w, route, "malformed", http.StatusBadRequest, "a node request is {graphID, txid, outputIndex}")
		return
	}
	outpoint := &transaction.Outpoint{Txid: *req.Txid, Index: req.OutputIndex}
	topic := strings.TrimSpace(r.Header.Get("X-BSV-Topic"))
	if topic != "" {
		if !s.servable(carried, route, topic, w) {
			return
		}
	} else {
		t, err := s.findTopic(r.Context(), req.GraphID)
		if err != nil {
			s.Log.Warn("GASP node: topic lookup failed", "graph", req.GraphID.String(), "err", err)
			s.refuse(w, route, "error", http.StatusInternalServerError, err.Error())
			return
		}
		if t == "" {
			s.refuse(w, route, "not-found", http.StatusBadRequest, "no output "+req.GraphID.String()+" on a topic this host serves by GASP")
			return
		}
		topic = t
	}
	node, err := s.Engine.ProvideForeignGASPNode(r.Context(), req.GraphID, outpoint, topic)
	switch {
	case errors.Is(err, engine.ErrMissingOutput), errors.Is(err, engine.ErrMissingInput):
		s.refuse(w, route, "not-found", http.StatusBadRequest, "no matching output found for "+outpoint.String()+" in graph "+req.GraphID.String())
		return
	case err != nil:
		s.Log.Warn("GASP node failed", "topic", topic, "graph", req.GraphID.String(), "outpoint", outpoint.String(), "err", err)
		s.refuse(w, route, "error", http.StatusInternalServerError, err.Error())
		return
	}
	s.answer(w, route, "ok", http.StatusOK, node)
}

// findTopic is the first topic GASP carries that holds graphID, or "".
func (s *Server) findTopic(ctx context.Context, graphID *transaction.Outpoint) (string, error) {
	for _, t := range s.Topics {
		o, err := s.Store.FindOutput(ctx, graphID, &t, nil, false)
		if err != nil {
			return "", err
		}
		if o != nil {
			return t, nil
		}
	}
	return "", nil
}
