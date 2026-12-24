package pool

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const (
	// DefaultCloseGrace is how long a draining Close waits for goroutines after
	// it has cancelled the calls. It is over go-sdk's 5s limit on ending a session.
	DefaultCloseGrace = 6 * time.Second

	// cancelFlush lets go-sdk send notifications/cancelled, which it does from its
	// own goroutine after the call has returned, before the session refuses writes.
	cancelFlush = 100 * time.Millisecond

	// lateGrace is what is left for an orderly close once Close's context has
	// ended, and abortWait for what was then cut to end.
	lateGrace = 500 * time.Millisecond
	abortWait = 500 * time.Millisecond

	// CloseOverrun is how long past its context Close can take.
	CloseOverrun = lateGrace + abortWait
)

// ErrNotClosed reports servers that Close could not close in time.
var ErrNotClosed = errors.New("not closed in time")

// NotClosed is ErrNotClosed naming the servers, which it sorts. It wraps the
// error of ctx, if ctx has ended.
func NotClosed(ctx context.Context, servers []string) error {
	slices.Sort(servers)
	err := fmt.Errorf("%w: %s", ErrNotClosed, strings.Join(slices.Compact(servers), ", "))
	if ctx.Err() != nil {
		err = fmt.Errorf("%w: %w", err, ctx.Err())
	}
	return err
}

// Outlast returns a context that ends d after ctx has ended. It has the values
// of ctx.
func Outlast(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	late, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-time.After(d):
			cancel()
		case <-late.Done():
		}
	})
	return late, func() {
		stop()
		cancel()
	}
}

// Close marks the pool closed, cancels in-flight starts, and closes all active
// upstreams. With DrainOnClose it first lets calls in flight finish until ctx
// ends. It returns once everything is closed, or else at most CloseOverrun after
// ctx has ended: what is left then has its requests cancelled and its processes
// killed, so that it ends on its own, and the error names the servers with
// ErrNotClosed. A later call waits for the first and returns its result.
func (p *Pool) Close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		select {
		case <-p.closeDone:
			return p.closeErr
		default:
		}
		select {
		case <-p.closeDone:
			return p.closeErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	p.closed = true
	upstreams := p.collectAllLocked()
	tracked := p.tracked
	p.tracked = nil
	for _, u := range tracked {
		// One that failed left the maps with its calls still running, and one
		// that was evicted may not have ended yet, or begun to close. Closing
		// it a second time waits for the first. An error a caller already has is
		// not reported again.
		if (u.failed.Load() || !u.quiet()) && !u.reported.Load() && !slices.Contains(upstreams, u) {
			upstreams = append(upstreams, u)
		}
	}
	var connects []pendingClose
	for name, pending := range p.starting {
		connects = append(connects, pendingClose{server: name, done: pending.done})
	}
	clear(p.shared)
	clear(p.sessions)
	clear(p.sessionBridges)
	p.poolCancel()
	p.mu.Unlock()
	defer close(p.closeDone)

	p.closeErr = p.closeAll(ctx, upstreams, tracked, connects)
	return p.closeErr
}

// pendingClose is one thing Close waits for.
type pendingClose struct {
	kind   string // of a goroutine of the program's functions; "" for the server itself
	server string // "" when not known
	done   <-chan struct{}
}

// closeAll does the work of Close: live are the upstreams to close, and tracked
// also holds those that left the pool earlier.
func (p *Pool) closeAll(ctx context.Context, live, tracked []*Upstream, waits []pendingClose) error {
	late, stop := Outlast(ctx, lateGrace)
	defer stop()
	if p.opts.drain {
		var cancel context.CancelFunc
		late, cancel = drainCalls(ctx, late, p.opts.closeGrace, tracked)
		defer cancel()
	}

	closes := startClosing(live)
	starts := make(chan struct{})
	goSafe(p.opts.logger, "", "close", nil, func() {
		p.startWG.Wait()
		close(starts)
	})
	for _, c := range closes {
		waits = append(waits, pendingClose{server: c.u.spec.Name, done: c.done})
	}
	waits = append(waits, pendingClose{done: starts})
	for _, u := range tracked {
		for _, t := range u.tasks() {
			switch {
			case t.kind == "monitor" || t.kind == "session close":
				waits = append(waits, pendingClose{server: u.spec.Name, done: t.done})
			case p.opts.drain:
				waits = append(waits, pendingClose{kind: t.kind, server: u.spec.Name, done: t.done})
			}
		}
	}

	left := unfinished(late, waits)
	var names []string
	for _, w := range left {
		if w.kind == "" && w.server != "" {
			names = append(names, w.server)
		}
	}
	// Read before the abort, whose own errors say nothing new.
	errs := closeErrors(closes)
	if len(left) > 0 {
		p.abort()
		cut, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortWait)
		defer cancel()
		left = unfinished(cut, left)
	}

	if len(names) > 0 {
		errs = append(errs, NotClosed(ctx, names))
	}
	var stuck []string
	for _, w := range left {
		switch {
		case w.kind != "":
			stuck = append(stuck, w.kind+" of "+w.server)
		case w.server == "" && len(names) == 0:
			stuck = append(stuck, "connect")
		}
	}
	if len(stuck) > 0 {
		slices.Sort(stuck)
		errs = append(errs, fmt.Errorf("still running after close: %s", strings.Join(slices.Compact(stuck), ", ")))
	}
	return errors.Join(errs...)
}

// drainCalls lets the calls in flight finish until ctx ends, and cancels the
// rest. It returns the limit of what follows.
func drainCalls(
	ctx, late context.Context, closeGrace time.Duration, tracked []*Upstream,
) (context.Context, context.CancelFunc) {
	for _, u := range tracked {
		u.gate.drain()
	}
	for _, u := range tracked {
		select {
		case <-u.gate.idle:
		case <-ctx.Done():
		}
	}
	cancelled := false
	for _, u := range tracked {
		cancelled = !isClosed(u.gate.idle) || cancelled
		u.gate.cancel()
	}

	grace, cancel := context.WithTimeout(late, closeGrace)
	// A cancelled call still tells its server so, which a closing session refuses.
	for _, u := range tracked {
		select {
		case <-u.gate.idle:
		case <-grace.Done():
		}
	}
	if cancelled {
		select {
		case <-time.After(cancelFlush):
		case <-grace.Done():
		}
	}
	return grace, cancel
}

// unfinished waits until all are done or ctx ends, and returns those not done.
func unfinished(ctx context.Context, waits []pendingClose) []pendingClose {
	var left []pendingClose
	for _, w := range waits {
		select {
		case <-w.done:
		case <-ctx.Done():
			if !isClosed(w.done) {
				left = append(left, w)
			}
		}
	}
	return left
}

type upstreamClose struct {
	u    *Upstream
	done chan struct{}
	err  error // read once done is closed
}

func startClosing(upstreams []*Upstream) []*upstreamClose {
	out := make([]*upstreamClose, 0, len(upstreams))
	for _, u := range upstreams {
		c := &upstreamClose{u: u, done: make(chan struct{})}
		out = append(out, c)
		goSafe(u.logger, u.spec.Name, "close", nil, func() {
			defer close(c.done)
			c.err = u.Close()
		})
	}
	return out
}

// closeErrors returns the errors of the closes that have ended, for a caller.
func closeErrors(closes []*upstreamClose) []error {
	var errs []error
	for _, c := range closes {
		if isClosed(c.done) && c.err != nil {
			c.u.reported.Store(true)
			errs = append(errs, c.err)
		}
	}
	return errs
}

// closeUpstreams closes them at once, and waits until ctx ends at most.
func closeUpstreams(ctx context.Context, upstreams []*Upstream) error {
	closes := startClosing(upstreams)
	waits := make([]pendingClose, 0, len(closes))
	for _, c := range closes {
		waits = append(waits, pendingClose{done: c.done})
	}
	left := unfinished(ctx, waits)
	errs := closeErrors(closes)
	if len(left) > 0 {
		errs = append(errs, ctx.Err())
	}
	return errors.Join(errs...)
}
