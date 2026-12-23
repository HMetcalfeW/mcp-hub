package pool

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

const (
	firstRetry = time.Second
	// maxAskedWait caps a Retry-After, unless RetryMax is longer still.
	maxAskedWait = time.Hour
)

// ErrBackingOff is returned by Acquire while a server that failed to connect is
// not tried again yet. The failure it waits out is wrapped with it.
var ErrBackingOff = errors.New("upstream unavailable, not tried again yet")

type backoff struct {
	spec     UpstreamSpec
	failures int
	next     time.Time
	err      error
}

// NextTry is when Acquire will connect to the shared server again, or the zero
// time when it is not waiting.
func (p *Pool) NextTry(serverName string) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	if b := p.backoffs[serverName]; b != nil && p.opts.now().Before(b.next) {
		return b.next
	}
	return time.Time{}
}

func (p *Pool) backingOffLocked(spec UpstreamSpec) error {
	b := p.backoffs[spec.Name]
	if b == nil {
		return nil
	}
	if !b.spec.Equal(spec) {
		delete(p.backoffs, spec.Name)
		return nil
	}
	wait := b.next.Sub(p.opts.now())
	if wait <= 0 {
		return nil
	}
	return fmt.Errorf("%w (in %s): %w", ErrBackingOff, wait.Round(time.Second), b.err)
}

func (p *Pool) connectFailedLocked(pending *pendingStart, err error) (log func()) {
	log = func() {}
	// A refused sign-in is not an outage, and has to work as soon as it is fixed.
	if p.opts.retryMax <= 0 || errors.Is(err, auth.ErrAuthRequired) || errors.Is(err, auth.ErrForbidden) {
		delete(p.backoffs, pending.spec.Name)
		return log
	}
	b := p.backoffs[pending.spec.Name]
	if b == nil || !b.spec.Equal(pending.spec) {
		b = &backoff{spec: pending.spec}
		p.backoffs[pending.spec.Name] = b
	}
	b.failures++
	wait := retryWait(b.failures, p.opts.retryMax, time.Duration(pending.hint.asked.Load()))
	b.next, b.err = p.opts.now().Add(wait), err
	logger, name, failures := p.opts.logger, pending.spec.Name, b.failures
	// Logged by the caller once it has let go of the lock: a logger may ask the
	// pool a question.
	return func() {
		logger.Warn("upstream unavailable; waiting before the next try",
			"func", "pool.Pool.connectFailed",
			"server", name,
			"failures", failures,
			"wait", wait,
		)
	}
}

// retryWait doubles from firstRetry up to ceiling and takes a random point in the
// upper half. A wait the server asked for is never cut short, only spread later.
func retryWait(failures int, ceiling, asked time.Duration) time.Duration {
	step := min(firstRetry, ceiling)
	for i := 1; i < failures && step < ceiling; i++ {
		step = min(2*step, ceiling)
	}
	wait := step - rand.N(step/2+1) //nolint:gosec // G404: spreads retries, guards nothing
	if asked > 0 {
		asked = min(asked, max(ceiling, maxAskedWait))
		wait = max(wait, asked+rand.N(asked/4+1)) //nolint:gosec // G404: as above
	}
	return wait
}

type retryHintKey struct{}

// retryHint carries a server's Retry-After out of one connect.
type retryHint struct{ asked atomic.Int64 }

type retryAfterRoundTripper struct{ base http.RoundTripper }

func (rt *retryAfterRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err == nil && (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable) {
		if hint, ok := req.Context().Value(retryHintKey{}).(*retryHint); ok {
			if d := retryAfter(resp.Header.Get("Retry-After"), time.Now()); d > 0 {
				hint.asked.Store(int64(d))
			}
		}
	}
	return resp, err
}

func retryAfter(value string, now time.Time) time.Duration {
	if secs, err := strconv.ParseInt(value, 10, 32); err == nil {
		return time.Duration(secs) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return at.Sub(now)
	}
	return 0
}
