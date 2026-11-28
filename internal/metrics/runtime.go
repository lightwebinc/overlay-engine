package metrics

import (
	"runtime/metrics"

	"github.com/prometheus/client_golang/prometheus"
)

// runtimeCollector is the Go side of CPU attribution: where the process's CPU goes, read from
// runtime/metrics at scrape time. The CPU classes are the runtime's own
// estimates (refreshed at each GC), so read them as a split of
// overlay_go_process_cpu_seconds_total, which is the kernel's figure.
type runtimeCollector struct {
	cpu        *prometheus.Desc
	goroutines *prometheus.Desc
	gcCycles   *prometheus.Desc
	heapLive   *prometheus.Desc
	gomaxprocs *prometheus.Desc
}

// runtime/metrics name -> class label of overlay_go_cpu_seconds_total.
var cpuClasses = []struct{ sample, class string }{
	{"/cpu/classes/user:cpu-seconds", "user"},
	{"/cpu/classes/gc/total:cpu-seconds", "gc"},
	{"/cpu/classes/scavenge/total:cpu-seconds", "scavenge"},
	{"/cpu/classes/idle:cpu-seconds", "idle"},
	{"/cpu/classes/total:cpu-seconds", "total"},
}

const (
	sampleGoroutines = "/sched/goroutines:goroutines"
	sampleGCCycles   = "/gc/cycles/total:gc-cycles"
	sampleHeapLive   = "/gc/heap/live:bytes"
	sampleGomaxprocs = "/sched/gomaxprocs:threads"
)

func newRuntimeCollector() *runtimeCollector {
	n := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(Namespace+"_"+name, help, labels, nil)
	}
	return &runtimeCollector{
		cpu:        n("cpu_seconds_total", "CPU time by Go runtime class (user = application code, gc, scavenge, idle, total).", "class"),
		goroutines: n("goroutines", "Live goroutines."),
		gcCycles:   n("gc_cycles_total", "Completed GC cycles."),
		heapLive:   n("heap_live_bytes", "Heap bytes marked live by the last GC."),
		gomaxprocs: n("gomaxprocs", "GOMAXPROCS: the CPUs Go code may use at once."),
	}
}

func (c *runtimeCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.cpu, c.goroutines, c.gcCycles, c.heapLive, c.gomaxprocs} {
		ch <- d
	}
}

func (c *runtimeCollector) Collect(ch chan<- prometheus.Metric) {
	samples := make([]metrics.Sample, 0, len(cpuClasses)+4)
	for _, cc := range cpuClasses {
		samples = append(samples, metrics.Sample{Name: cc.sample})
	}
	samples = append(samples,
		metrics.Sample{Name: sampleGoroutines}, metrics.Sample{Name: sampleGCCycles},
		metrics.Sample{Name: sampleHeapLive}, metrics.Sample{Name: sampleGomaxprocs})
	metrics.Read(samples)
	val := func(s metrics.Sample) (float64, bool) {
		switch s.Value.Kind() {
		case metrics.KindFloat64:
			return s.Value.Float64(), true
		case metrics.KindUint64:
			return float64(s.Value.Uint64()), true
		}
		return 0, false // not supported by this toolchain: omit, never report 0
	}
	for i, cc := range cpuClasses {
		if v, ok := val(samples[i]); ok {
			ch <- prometheus.MustNewConstMetric(c.cpu, prometheus.CounterValue, v, cc.class)
		}
	}
	rest := samples[len(cpuClasses):]
	descs := []struct {
		d *prometheus.Desc
		t prometheus.ValueType
	}{{c.goroutines, prometheus.GaugeValue}, {c.gcCycles, prometheus.CounterValue}, {c.heapLive, prometheus.GaugeValue}, {c.gomaxprocs, prometheus.GaugeValue}}
	for i, d := range descs {
		if v, ok := val(rest[i]); ok {
			ch <- prometheus.MustNewConstMetric(d.d, d.t, v)
		}
	}
}
