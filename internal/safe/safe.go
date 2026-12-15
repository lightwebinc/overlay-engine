// Package safe keeps one module's panic from ending the host. A Go panic in
// any goroutine ends the whole process, and with it every application the
// host mounts; a Guard recovers it where the host calls a module or runs a
// loop, logs it with the module's name and the stack, counts it
// (overlay_go_panics_total) and hands the caller an error to handle as any
// other failure. Nothing is recovered silently, and nothing is restarted
// without a growing wait.
package safe

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Host is the module label of a panic in the host's own code.
const Host = "host"

// Guard reports recovered panics. A nil Guard still recovers and logs (to
// the default logger); it counts nothing.
type Guard struct {
	Log *slog.Logger
	// Panics is overlay_go_panics_total{module, where}.
	Panics *prometheus.CounterVec
	// Failed is overlay_go_module_failed{module}.
	Failed *prometheus.GaugeVec
	// Backoff is Loop's first wait after a panic; zero is one second. It
	// doubles for each panic that follows, up to MaxBackoff.
	Backoff time.Duration
}

// MaxBackoff is the longest Loop waits between two runs.
const MaxBackoff = 5 * time.Minute

// PanicError is a recovered panic as an error.
type PanicError struct {
	Module, Where string
	Value         any
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("panic in %s (%s): %v", e.Module, e.Where, e.Value)
}

// Report logs and counts a recovered panic value v and returns it as an
// error. Call it with what recover returned, when that is not nil; attrs
// are added to the log line (a topic, a route).
func (g *Guard) Report(module, where string, v any, attrs ...any) error {
	log := slog.Default()
	if g != nil && g.Log != nil {
		log = g.Log
	}
	log.Error("PANIC recovered", append([]any{"module", module, "where", where, "panic", fmt.Sprint(v), "stack", string(debug.Stack())}, attrs...)...)
	if g != nil && g.Panics != nil {
		g.Panics.WithLabelValues(module, where).Inc()
	}
	return &PanicError{Module: module, Where: where, Value: v}
}

// Catch is deferred around a call into a module: it recovers a panic,
// reports it and sets *err (when err is not nil) to the PanicError.
//
//	defer g.Catch("bweb", "manager", &err, "topic", topic)
func (g *Guard) Catch(module, where string, err *error, attrs ...any) {
	if v := recover(); v != nil {
		e := g.Report(module, where, v, attrs...)
		if err != nil {
			*err = e
		}
	}
}

// Do runs fn and answers a panic in it as an error.
func (g *Guard) Do(module, where string, fn func()) (err error) {
	defer g.Catch(module, where, &err)
	fn()
	return nil
}

// Loop runs fn, a loop that returns when ctx ends, and runs it again after
// a panic: after Backoff, then twice as long each time up to MaxBackoff
// (from Backoff again once a run lasted MaxBackoff), so a loop that panics
// at once cannot spin. It returns when fn returns or ctx ends.
func (g *Guard) Loop(ctx context.Context, module, where string, fn func()) {
	first := time.Second
	if g != nil && g.Backoff > 0 {
		first = g.Backoff
	}
	wait := first
	for {
		start := time.Now()
		if g.Do(module, where, fn) == nil {
			return
		}
		if time.Since(start) >= MaxBackoff {
			wait = first
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(2*wait, MaxBackoff)
	}
}

// SetFailed marks a module whose background work ended in a panic (true),
// or clears the mark when the module is built again.
func (g *Guard) SetFailed(module string, failed bool) {
	if g == nil || g.Failed == nil {
		return
	}
	v := 0.0
	if failed {
		v = 1
	}
	g.Failed.WithLabelValues(module).Set(v)
}
