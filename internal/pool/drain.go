package pool

import (
	"context"
	"fmt"
	"slices"
	"sync"
)

// workGate tracks one upstream's requests so Close can wait for them.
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

// busy reports that a call is running.
func (g *workGate) busy() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.active > 0
}

// explain tells a caller that Close, not the caller, cancelled its request.
func (g *workGate) explain(err error) error {
	if g.abort.Err() == nil {
		return err
	}
	return fmt.Errorf("%w: %w", ErrPoolClosed, err)
}

func (u *Upstream) startCall(ctx context.Context) (context.Context, func(), error) {
	ctx, release, err := u.acquireSlot(ctx)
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
	if t := u.progress; t != nil {
		t.mu.RLock()
		for sub := range t.live {
			add("progress callback", sub.done)
		}
		t.mu.RUnlock()
	}
	if u.sessionClosing.Load() {
		add("session close", u.sessionClosed)
	}
	return out
}

// quiet reports that no Close is running, and no call and no goroutine of u is
// left. A call can outlast its connection: go-sdk gives a connection up for a 404
// that is no JSON-RPC answer, while the call still waits for the server.
func (u *Upstream) quiet() bool {
	if u.closed.Load() && !u.closeEnded.Load() || u.gate.busy() {
		return false
	}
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
