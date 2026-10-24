package catchup

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/bsv-blockchain/go-sdk/util"
)

// MaxAnswer bounds a peer's answer: a page of outputs, or one node, whose
// transaction is at most the plane's object ceiling.
const MaxAnswer = 64 << 20

// maxWaits is how many times a 429 (the peer's request budget) is waited out
// before it stands as the answer.
const maxWaits = 3

// ErrAnswerTooLarge is a peer answer past MaxAnswer.
var ErrAnswerTooLarge = errors.New("catchup: peer answer exceeds the bound")

// NewClient is the HTTP client the syncer asks its peers with: a deadline
// per request, an answer bound, and up to three waits on a 429 for the
// Retry-After it names (at most 10 s each).
func NewClient(timeout time.Duration) util.HTTPClient {
	return &client{hc: &http.Client{Timeout: timeout, Transport: &http.Transport{
		Proxy: nil, MaxIdleConnsPerHost: 16, IdleConnTimeout: 90 * time.Second,
		ResponseHeaderTimeout: timeout, ExpectContinueTimeout: time.Second,
	}}, max: MaxAnswer}
}

type client struct {
	hc  *http.Client
	max int64
}

func (c *client) Do(req *http.Request) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		resp, err := c.hc.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusTooManyRequests || attempt >= maxWaits || req.GetBody == nil {
			resp.Body = &bounded{rc: resp.Body, left: c.max}
			return resp, nil
		}
		wait := time.Second
		if n, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && n > 0 {
			wait = time.Duration(min(n, 10)) * time.Second
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		select {
		case <-time.After(wait):
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
		body, err := req.GetBody()
		if err != nil {
			return nil, fmt.Errorf("catchup: resend after 429: %w", err)
		}
		req = req.Clone(req.Context())
		req.Body = body
	}
}

// bounded fails a read past its bound rather than truncating silently.
type bounded struct {
	rc   io.ReadCloser
	left int64
}

func (b *bounded) Read(p []byte) (int, error) {
	if b.left <= 0 {
		var one [1]byte
		if n, _ := b.rc.Read(one[:]); n > 0 {
			return 0, ErrAnswerTooLarge
		}
		return 0, io.EOF
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.rc.Read(p)
	b.left -= int64(n)
	return n, err
}

func (b *bounded) Close() error { return b.rc.Close() }
