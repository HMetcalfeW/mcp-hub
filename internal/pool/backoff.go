package pool

import (
	"errors"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

// DefaultRetryMax is the longest pause of a pool that sets no Options.RetryMax.
const DefaultRetryMax = 30 * time.Second

const firstRetry = time.Second

// ErrBackingOff is returned by Acquire while a server that failed to connect is
// not tried again yet. The failure it waits out is wrapped with it.
var ErrBackingOff = errors.New("server is down")

type backoff struct {
	spec     UpstreamSpec
	failures int
	at       time.Time // wall time of the last failure
	wait     time.Duration
	err      error
}

// left is how much of the pause remains. A clock that went back ends it.
func (b *backoff) left(now time.Time) time.Duration {
	passed := now.Sub(b.at)
	if passed < 0 || passed >= b.wait {
		return 0
	}
	return b.wait - passed
}

// backoffClock reads the time for the back-off, before the lock is taken: Now is
// the caller's code.
func (p *Pool) backoffClock() time.Time {
	return p.opts.now().Round(0)
}

// RetryAllNow is RetryNow for every server.
func (p *Pool) RetryAllNow() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, b := range p.backoffs {
		b.wait = 0
	}
}

// RetryNow ends the pause before the next connect to the shared server, for a
// person who asks for another try. A failure then waits as long as it would have.
func (p *Pool) RetryNow(serverName string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if b := p.backoffs[serverName]; b != nil {
		b.wait = 0
	}
}

// NextTry is when Acquire will connect to the shared server again, or the zero
// time when it is not waiting.
func (p *Pool) NextTry(serverName string) time.Time {
	now := p.backoffClock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if b := p.backoffs[serverName]; b != nil && b.left(now) > 0 {
		return b.at.Add(b.wait)
	}
	return time.Time{}
}

func (p *Pool) backingOffLocked(spec UpstreamSpec, now time.Time) (time.Duration, error) {
	b := p.backoffs[spec.Name]
	if b == nil {
		return 0, nil
	}
	if !b.spec.Equal(spec) {
		delete(p.backoffs, spec.Name)
		return 0, nil
	}
	return b.left(now), b.err
}

// connectFailure is what the back-off needs to know of a failed connect, worked
// out before the lock is taken: errors.Is and Now run the caller's code.
type connectFailure struct {
	err     error
	refused bool // the sign-in was refused
	at      time.Time
}

func (p *Pool) describeFailure(err error) connectFailure {
	if err == nil {
		return connectFailure{}
	}
	return connectFailure{
		err:     err,
		refused: errors.Is(err, auth.ErrAuthRequired) || errors.Is(err, auth.ErrForbidden),
		at:      p.backoffClock(),
	}
}

// connectFailedLocked records the failure and returns what to log about it once
// the lock is released.
func (p *Pool) connectFailedLocked(pending *pendingStart, f connectFailure) (log func()) {
	// A refused sign-in is not an outage, and has to work as soon as it is fixed.
	if f.refused {
		delete(p.backoffs, pending.spec.Name)
		return nil
	}
	b := p.backoffs[pending.spec.Name]
	if b == nil || !b.spec.Equal(pending.spec) {
		b = &backoff{spec: pending.spec}
		p.backoffs[pending.spec.Name] = b
	}
	b.failures++
	b.at, b.err = f.at, f.err
	b.wait = retryWait(b.failures, p.opts.retryMax, time.Duration(pending.hint.asked.Load()))
	server, failures, wait := pending.spec.Name, b.failures, b.wait
	return func() {
		p.opts.logger.Warn("upstream unavailable; waiting before the next try",
			"func", "pool.Pool.connectFailed",
			"server", server,
			"failures", failures,
			"wait", wait,
		)
	}
}

// retryWait doubles from firstRetry up to ceiling and takes a random point in the
// upper half. A wait the server asked for is waited out, spread later, as far as
// ceiling allows.
func retryWait(failures int, ceiling, asked time.Duration) time.Duration {
	step := min(firstRetry, ceiling)
	for i := 1; i < failures && step < ceiling; i++ {
		step = min(2*step, ceiling)
	}
	wait := step - rand.N(step/2+1) //nolint:gosec // G404: spreads retries, guards nothing
	switch {
	case asked >= ceiling:
		wait = ceiling - rand.N(ceiling/5+1) //nolint:gosec // G404: as above
	case asked > 0:
		wait = max(wait, min(ceiling, asked+rand.N(asked/4+1))) //nolint:gosec // G404: as above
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
	// Out of range comes back as the largest number there is, which will do.
	if secs, err := strconv.ParseInt(value, 10, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		return time.Duration(max(0, min(secs, int64(math.MaxInt64/time.Second)))) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return at.Sub(now)
	}
	return 0
}
