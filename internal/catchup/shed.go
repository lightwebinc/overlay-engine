package catchup

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ShedWatch reads the bridge's shed counter, overlay_bridge_feed_total
// {outcome="shed"} on its /metrics (a delivery refused because the engine
// queue was full: the object this host then misses), and calls trigger once
// a burst has ended: the counter rose, then held for one read. A round run
// then finds what the burst shed in seconds rather than at the next
// interval. The first read, and a counter that fell (the bridge restarted),
// set the baseline.
type ShedWatch struct {
	URL    string
	Every  time.Duration
	Client *http.Client
	Log    *slog.Logger
}

// Run polls until ctx ends.
func (w *ShedWatch) Run(ctx context.Context, trigger func()) {
	every := w.Every
	if every <= 0 {
		every = 10 * time.Second
	}
	client := w.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	t := time.NewTicker(every)
	defer t.Stop()
	last, rising, warned := -1.0, false, false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n, err := w.read(ctx, client)
		if err != nil {
			if !warned && w.Log != nil {
				w.Log.Warn("GASP shed watch: the bridge's metrics are unreadable (logged once)", "url", w.URL, "err", err)
				warned = true
			}
			continue
		}
		switch {
		case last < 0 || n < last:
			rising = false
		case n > last:
			rising = true
		case rising:
			rising = false
			if w.Log != nil {
				w.Log.Info("GASP: the bridge shed deliveries; pulling now", "shed_total", n)
			}
			trigger()
		}
		last = n
	}
}

func (w *ShedWatch) read(ctx context.Context, client *http.Client) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.URL, nil)
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 0, &httpStatus{resp.StatusCode}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return 0, err
	}
	n, ok := ShedCount(body)
	if !ok {
		return 0, errNoShedSeries
	}
	return n, nil
}

type httpStatus struct{ code int }

func (e *httpStatus) Error() string { return "status " + strconv.Itoa(e.code) }

type constError string

func (e constError) Error() string { return string(e) }

const errNoShedSeries = constError(`no overlay_bridge_feed_total{outcome="shed"} series`)

// ShedCount reads overlay_bridge_feed_total{outcome="shed"} from a
// Prometheus text exposition.
func ShedCount(body []byte) (float64, bool) {
	sc := bufio.NewScanner(bytes.NewReader(body))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "overlay_bridge_feed_total{") || !strings.Contains(line, `outcome="shed"`) {
			continue
		}
		f := strings.Fields(line[strings.LastIndexByte(line, '}')+1:])
		if len(f) == 0 {
			return 0, false
		}
		n, err := strconv.ParseFloat(f[0], 64)
		return n, err == nil
	}
	return 0, false
}
