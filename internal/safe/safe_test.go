package safe

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func guard(buf io.Writer) *Guard {
	return &Guard{
		Log:     slog.New(slog.NewTextHandler(buf, nil)),
		Panics:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "panics_total"}, []string{"module", "where"}),
		Failed:  prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "module_failed"}, []string{"module"}),
		Backoff: 5 * time.Millisecond,
	}
}

func TestDoReportsAPanic(t *testing.T) {
	var log strings.Builder
	g := guard(&log)
	if err := g.Do("m", "build", func() {}); err != nil {
		t.Fatalf("no panic: %v", err)
	}
	err := g.Do("m", "build", func() { panic("boom") })
	var pe *PanicError
	if !errors.As(err, &pe) || pe.Module != "m" || pe.Where != "build" || pe.Value != "boom" {
		t.Fatalf("err = %v", err)
	}
	if got := testutil.ToFloat64(g.Panics.WithLabelValues("m", "build")); got != 1 {
		t.Fatalf("counted %v", got)
	}
	// Never silent: the module, the value and the stack are logged.
	for _, want := range []string{"PANIC recovered", "module=m", "where=build", "boom", "safe_test.go"} {
		if !strings.Contains(log.String(), want) {
			t.Errorf("log lacks %q: %s", want, log.String())
		}
	}
	g.SetFailed("m", true)
	if got := testutil.ToFloat64(g.Failed.WithLabelValues("m")); got != 1 {
		t.Fatalf("failed = %v", got)
	}
}

func TestCatchSetsTheError(t *testing.T) {
	g := guard(io.Discard)
	call := func() (err error) {
		defer g.Catch("m", "manager", &err, "topic", "tm_x")
		var p *int
		_ = *p
		return nil
	}
	if err := call(); err == nil || !strings.Contains(err.Error(), "panic in m (manager)") {
		t.Fatalf("err = %v", err)
	}
}

// A nil Guard still recovers: a host built by hand in a test must not die.
func TestNilGuardRecovers(t *testing.T) {
	var g *Guard
	if err := g.Do("m", "x", func() { panic("boom") }); err == nil {
		t.Fatal("no error")
	}
	g.SetFailed("m", true)
}

// Loop runs a panicking loop again, and waits longer each time: it cannot
// spin.
func TestLoopBacksOff(t *testing.T) {
	g := guard(io.Discard)
	runs := 0
	start := time.Now()
	g.Loop(context.Background(), Host, "probe", func() {
		runs++
		if runs <= 3 {
			panic("boom")
		}
	})
	if runs != 4 {
		t.Fatalf("runs = %d", runs)
	}
	// 5 + 10 + 20 ms of waits.
	if d := time.Since(start); d < 35*time.Millisecond {
		t.Fatalf("three panics took %v: the waits did not grow", d)
	}
	if got := testutil.ToFloat64(g.Panics.WithLabelValues(Host, "probe")); got != 3 {
		t.Fatalf("counted %v", got)
	}
}

func TestLoopEndsWithItsContext(t *testing.T) {
	g := guard(io.Discard)
	g.Backoff = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		g.Loop(ctx, Host, "probe", func() { panic("boom") })
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Loop outlived its context")
	}
}
