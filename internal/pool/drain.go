package pool

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// closeGrace is how long a draining Close waits for goroutines after it has
// cancelled the calls. It is over go-sdk's 5s limit on ending a session.
const closeGrace = 6 * time.Second

// cancelFlush lets go-sdk send notifications/cancelled, which it does from its
// own goroutine after the call has returned, before the session refuses writes.
const cancelFlush = 100 * time.Millisecond

// workGate tracks one upstream's requests so Close can wait for them. Its
// methods do nothing on a nil gate.
type workGate struct {
	mu     sync.Mutex
	active int
	closed bool
	stop   chan struct{} // closed: no new requests
	idle   chan struct{} // closed: stop, and nothing running
	abort  context.Context
	cancel context.CancelFunc
}

func newWorkGate() *workGate {
	abort, cancel := context.WithCancel(context.Background())
	return &workGate{stop: make(chan struct{}), idle: make(chan struct{}), abort: abort, cancel: cancel}
}

func (g *workGate) begin(ctx context.Context) (context.Context, func(), error) {
	if g == nil {
		return ctx, func() {}, nil
	}
	g.mu.Lock()
	closed := g.closed
	if !closed {
		g.active++
	}
	g.mu.Unlock()
	if closed {
		return ctx, nil, ErrPoolClosed
	}
	// The context is the caller's own code, so it is not touched under the lock.
	ctx, cancel := context.WithCancel(ctx)
	unhook := context.AfterFunc(g.abort, cancel)
	return ctx, func() {
		unhook()
		cancel()
		g.mu.Lock()
		defer g.mu.Unlock()
		g.active--
		if g.closed && g.active == 0 {
			close(g.idle)
		}
	}, nil
}

func (g *workGate) draining() <-chan struct{} {
	if g == nil {
		return nil
	}
	return g.stop
}

func (g *workGate) drain() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	g.closed = true
	close(g.stop)
	if g.active == 0 {
		close(g.idle)
	}
}

// explain tells a caller that Close, not the caller, cancelled its request.
func (g *workGate) explain(err error) error {
	if g == nil || g.abort.Err() == nil {
		return err
	}
	return fmt.Errorf("%w: %w", ErrPoolClosed, err)
}

func (u *Upstream) startCall(ctx context.Context) (context.Context, func(), error) {
	release, err := u.acquireSlot(ctx)
	if err != nil {
		return ctx, nil, err
	}
	ctx, end, err := u.gate.begin(ctx)
	if err != nil {
		release()
		return ctx, nil, err
	}
	return ctx, func() { end(); release() }, nil
}

type task struct {
	kind string
	done <-chan struct{}
}

// tasks lists the goroutines this upstream has started.
func (u *Upstream) tasks() []task {
	var out []task
	add := func(kind string, done <-chan struct{}) {
		if done != nil {
			out = append(out, task{kind, done})
		}
	}
	add("monitor", u.monDone)
	if u.events != nil {
		add("event callback", u.events.done)
	}
	if b := u.bridgeDispatch; b != nil {
		if b.logQueue != nil {
			add("bridge callback", b.logQueue.done)
		}
		if b.elicitCompleteQueue != nil {
			add("bridge callback", b.elicitCompleteQueue.done)
		}
	}
	if t := u.progress; t != nil {
		t.mu.RLock()
		for sub := range t.live {
			add("progress callback", sub.done)
		}
		t.mu.RUnlock()
	}
	if u.failed.Load() {
		add("session close", u.failClosed)
	}
	return out
}

func (u *Upstream) quiet() bool {
	for _, t := range u.tasks() {
		if !isClosed(t.done) {
			return false
		}
	}
	return true
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (p *Pool) trackLocked(u *Upstream) {
	p.tracked = append(slices.DeleteFunc(p.tracked, (*Upstream).quiet), u)
}

// drainAndClose is Close with DrainOnClose: live are the upstreams to close, and
// tracked also holds those that left the pool earlier.
func (p *Pool) drainAndClose(ctx context.Context, live, tracked []*Upstream) error {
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

	grace, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeGrace)
	defer cancel()
	starts := make(chan struct{})
	goSafe(p.opts.logger, "", "close", nil, func() {
		p.startWG.Wait()
		close(starts)
	})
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
	err := closeUpstreams(grace, live)

	var stuck []string
	wait := func(kind, server string, done <-chan struct{}) {
		select {
		case <-done:
		case <-grace.Done():
			if !isClosed(done) {
				stuck = append(stuck, kind+server)
			}
		}
	}
	wait("connect", "", starts)
	for _, u := range tracked {
		for _, t := range u.tasks() {
			wait(t.kind, " of "+u.spec.Name, t.done)
		}
	}
	if len(stuck) > 0 {
		slices.Sort(stuck)
		err = errors.Join(err, fmt.Errorf("still running after close: %s", strings.Join(slices.Compact(stuck), ", ")))
	}
	return err
}
