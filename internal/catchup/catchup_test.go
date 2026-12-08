package catchup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/gasp"
	"github.com/bsv-blockchain/go-sdk/util"
)

func TestPolicy(t *testing.T) {
	g, replay := Topics([]string{"tm_log_lab_x", "tm_bsecret_lab_y", "tm_finger", "tm_bstore_a", "tm_bstoreblob_a", "tm_borg_h", "tm_bchat_w", "tm_bweb_s", "tm_bdns_z", "tm_bbox_o", "tm_lab_a"})
	if strings.Join(g, ",") != "tm_log_lab_x,tm_finger,tm_bbox_o,tm_lab_a" {
		t.Fatalf("GASP topics: %v", g)
	}
	if len(replay) != 7 || replay["tm_bdns_z"] != "bdns spec section 12" || replay["tm_bweb_s"] != "bweb spec section 8" || replay["tm_bsecret_lab_y"] != "bsecret spec section 11.6" || replay["tm_bstoreblob_a"] != "bstore spec section 12.6" {
		t.Fatalf("replay-only: %v", replay)
	}
}

func TestAllowed(t *testing.T) {
	allow := []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("192.0.2.22/32")}
	for remote, want := range map[string]bool{
		"127.0.0.1:5000": true, "192.0.2.22:40000": true, "[::ffff:192.0.2.22]:1": true,
		"192.0.2.23:40000": false, "[::1]:9": false, "garbage": false,
	} {
		if got := Allowed(allow, remote); got != want {
			t.Errorf("%s: %v", remote, got)
		}
	}
}

func TestListed(t *testing.T) {
	resp := &gasp.InitialResponse{UTXOList: []*gasp.Output{
		{OutputIndex: 3, Score: 30}, nil, {OutputIndex: 1, Score: 10}, {OutputIndex: 9, Score: -1}, {OutputIndex: 2, Score: 20},
	}}
	var got []uint32
	for _, o := range listed(resp) {
		got = append(got, o.OutputIndex)
	}
	if fmt.Sprint(got) != "[1 2 3]" {
		t.Fatalf("%v", got)
	}
}

func TestTransient(t *testing.T) {
	for err, want := range map[error]bool{
		&util.HTTPError{StatusCode: 503}:          true,
		&util.HTTPError{StatusCode: 429}:          true,
		&util.HTTPError{StatusCode: 400}:          false,
		&url.Error{Op: "Post", Err: io.EOF}:       true,
		context.DeadlineExceeded:                  true,
		permanent(ErrWrongNode):                   false,
		fmt.Errorf("x: %w", ErrAnswerTooLarge):    false,
		&json.SyntaxError{}:                       false,
		fmt.Errorf("node: %w", permanent(io.EOF)): false,
	} {
		if got := transient(err); got != want {
			t.Errorf("%T %v: %v", err, err, got)
		}
	}
}

func TestShedCount(t *testing.T) {
	body := []byte(`# HELP overlay_bridge_feed_total x
# TYPE overlay_bridge_feed_total counter
overlay_bridge_feed_total{outcome="retried"} 0
overlay_bridge_feed_total{outcome="shed"} 1274
overlay_bridge_feed_total{outcome="submitted"} 898746
`)
	if n, ok := ShedCount(body); !ok || n != 1274 {
		t.Fatalf("%v %v", n, ok)
	}
	if _, ok := ShedCount([]byte("overlay_bridge_feed_total{outcome=\"submitted\"} 3\n")); ok {
		t.Fatal("no shed series read as one")
	}
}

// TestShedWatch: a rise then a hold triggers once; a steady counter, the
// first read and a reset (bridge restart) never do.
func TestShedWatch(t *testing.T) {
	values := []int{5, 5, 9, 12, 12, 12, 3, 3}
	var i atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := int(i.Add(1)) - 1
		if n >= len(values) {
			n = len(values) - 1
		}
		_, _ = fmt.Fprintf(w, "overlay_bridge_feed_total{outcome=\"shed\"} %d\n", values[n])
	}))
	defer srv.Close()
	var fired atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		(&ShedWatch{URL: srv.URL, Every: 5 * time.Millisecond}).Run(ctx, func() { fired.Add(1) })
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for int(i.Load()) < len(values)+2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if fired.Load() != 1 {
		t.Fatalf("fired %d times, want 1", fired.Load())
	}
}

// TestClient: a 429 is waited out for its Retry-After and the request sent
// again with its body; an answer past the bound fails rather than truncates.
func TestClient(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write(b)
	}))
	defer srv.Close()
	c := NewClient(5 * time.Second)
	req, _ := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(`{"since":7}`))
	start := time.Now()
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != `{"since":7}` || calls.Load() != 2 || time.Since(start) < time.Second {
		t.Fatalf("%d %q after %d calls in %v", resp.StatusCode, body, calls.Load(), time.Since(start))
	}

	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", 100)))
	}))
	defer big.Close()
	small := &client{hc: http.DefaultClient, max: 10}
	req, _ = http.NewRequest(http.MethodGet, big.URL, nil)
	resp, err = small.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(resp.Body); !errors.Is(err, ErrAnswerTooLarge) {
		t.Fatalf("an answer past the bound: %v", err)
	}
	_ = resp.Body.Close()
}
