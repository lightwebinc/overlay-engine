package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"runtime"
	"time"
)

// Block and mutex profiling rates while the pprof listener is on. A blocking
// event of 10 us or more is always recorded and a shorter one in proportion
// to its length; one mutex contention event in 10 is recorded. Both are the
// low-overhead settings continuous profilers ship with. Off (the listener
// unset), the runtime records neither.
const (
	blockProfileRateNS   = 10_000
	mutexProfileFraction = 10
)

// startPprof serves net/http/pprof on addr, a loopback address the
// configuration has already checked, until ctx ends. It turns block and
// mutex profiling on for the life of the process. A listener that cannot
// open is logged, never fatal: profiling is an aid, not a dependency.
func startPprof(ctx context.Context, addr string, log *slog.Logger) {
	runtime.SetBlockProfileRate(blockProfileRateNS)
	runtime.SetMutexProfileFraction(mutexProfileFraction)
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index) // allocs, block, goroutine, heap, mutex, threadcreate
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	// No write timeout: a CPU profile or trace answers after the seconds it
	// was asked to record.
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	go func() {
		log.Info("pprof listening", "addr", addr, "block_rate_ns", blockProfileRateNS, "mutex_fraction", mutexProfileFraction)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Warn("pprof listener failed; profiling is off", "addr", addr, "err", err)
		}
	}()
}
