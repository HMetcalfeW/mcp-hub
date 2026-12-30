package pool

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync/atomic"
)

var errPanicked = errors.New("internal error: a goroutine panicked")

// goSafe runs fn on its own goroutine. A panic there is logged and reported to
// onPanic instead of ending the process. fn's deferred calls run first. The stack
// is logged unless onPanic says this server has panicked before.
func goSafe(logger *slog.Logger, server, task string, onPanic func() (earlier int), fn func()) {
	go func() {
		defer func() {
			r := recover()
			if r == nil {
				return
			}
			earlier := 0
			if onPanic != nil {
				earlier = onPanic()
			}
			if logger == nil {
				return
			}
			// Only the runtime's own messages: any other panic value may hold
			// what a server sent.
			reason := fmt.Sprintf("%T", r)
			if err, ok := r.(runtime.Error); ok {
				reason = err.Error()
			}
			attrs := []any{"func", "pool.goSafe", "server", server, "task", task, "panic", reason}
			if earlier == 0 {
				attrs = append(attrs, "stack", string(debug.Stack()))
			} else {
				attrs = append(attrs, "earlier", earlier)
			}
			logger.Error("recovered from a panic", attrs...)
		}()
		fn()
	}()
}

// panicHook lets a goroutine that starts before its Upstream exists report a
// panic to it.
type panicHook struct {
	fired atomic.Bool
	fn    atomic.Pointer[func() int]
}

func (h *panicHook) fire() (earlier int) {
	h.fired.Store(true)
	if fn := h.fn.Load(); fn != nil {
		return (*fn)()
	}
	return 0
}

func (h *panicHook) set(fn func() int) {
	h.fn.Store(&fn)
	if h.fired.Load() {
		fn()
	}
}

// adopt connects a new upstream to the settings and goroutines of its connection.
func (u *Upstream) adopt(opts resolvedOptions) {
	u.fresh, u.now, u.marks = opts.fresh, opts.now, opts.marks
	u.maxTools = opts.maxTools
	u.publish(func(l *Lists) {
		l.toolsRead = listMark{at: u.clock().Round(0)}
		l.allRead, l.unchangedSince = l.toolsRead, l.toolsRead.at
	})
	if count := opts.countPanic; count != nil {
		u.countPanic = func() int { return count(u.spec.Name) }
	}
	u.sessionClosed = make(chan struct{})
	u.gate = newWorkGate()
	if u.progress != nil {
		u.progress.hook.set(u.fail)
	}
	if u.events != nil {
		u.events.hook.set(u.fail)
	}
	if b := u.bridgeDispatch; b != nil {
		if b.logQueue != nil {
			b.logQueue.hook.set(u.fail)
		}
		if b.elicitCompleteQueue != nil {
			b.elicitCompleteQueue.hook.set(u.fail)
		}
	}
}

// retire closes an upstream that is being replaced. A command's process is gone
// when this returns, unless it failed by a panic: two processes of one server
// can fight over files or ports. An HTTP connection closes in the background:
// that takes as long as its slowest call, which would hold up the connection
// replacing it. Pool.Close waits for it.
func (u *Upstream) retire() {
	// Only one that was in the pool is monitored; no other has calls to outlast.
	inPool := u.monDone != nil
	switch {
	case inPool && u.failed.Load(): // already closing
	case inPool && u.spec.Transport == TransportHTTP:
		u.closed.Store(true) // so that it is not quiet before Close has begun
		goSafe(u.logger, u.spec.Name, "close", nil, func() { _ = u.Close() })
	default:
		_ = u.Close()
	}
}

// fail takes the upstream out of use after a panic, so the next Acquire connects
// again. Calls already running are left to finish. It returns how many panics
// the server had before this one.
func (u *Upstream) fail() (earlier int) {
	if u.countPanic != nil {
		earlier = u.countPanic()
	}
	u.failOnce.Do(func() {
		u.failed.Store(true)
		u.healthy.Store(false)
		u.setLastError(errPanicked.Error())
		if u.subs != nil {
			u.subs.failAll(errPanicked)
		}
		u.closeDone()
		u.closeSession()
	})
	return earlier
}

// closeSession closes the session without waiting for it, which would be as long
// as for the slowest call still running on it. Those calls are left to finish.
func (u *Upstream) closeSession() {
	if !u.sessionClosing.CompareAndSwap(false, true) {
		return
	}
	goSafe(u.logger, u.spec.Name, "session close", nil, func() {
		defer close(u.sessionClosed)
		if u.session != nil {
			_ = u.session.Close()
		}
	})
}

func (u *Upstream) namedLogger() *slog.Logger {
	// The stderr collector of a command names the server in what it logs.
	if u.logger == nil || u.stderr != nil {
		return u.logger
	}
	return u.logger.With("server", u.spec.Name)
}
