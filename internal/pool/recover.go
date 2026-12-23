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
// onPanic instead of ending the process. fn's deferred calls run first.
func goSafe(logger *slog.Logger, server, task string, onPanic, fn func()) {
	go func() {
		defer func() {
			r := recover()
			if r == nil {
				return
			}
			if logger != nil {
				// Only the runtime's own messages: any other panic value may
				// hold what a server sent.
				reason := fmt.Sprintf("%T", r)
				if err, ok := r.(runtime.Error); ok {
					reason = err.Error()
				}
				logger.Error("recovered from a panic",
					"func", "pool.goSafe",
					"server", server,
					"task", task,
					"panic", reason,
					"stack", string(debug.Stack()),
				)
			}
			if onPanic != nil {
				onPanic()
			}
		}()
		fn()
	}()
}

// panicHook lets a goroutine that starts before its Upstream exists report a
// panic to it.
type panicHook struct {
	fired atomic.Bool
	fn    atomic.Pointer[func()]
}

func (h *panicHook) fire() {
	h.fired.Store(true)
	if fn := h.fn.Load(); fn != nil {
		(*fn)()
	}
}

func (h *panicHook) set(fn func()) {
	h.fn.Store(&fn)
	if h.fired.Load() {
		fn()
	}
}

// adopt connects a new upstream to the settings and goroutines of its connection.
func (u *Upstream) adopt(opts resolvedOptions) {
	u.fresh, u.now, u.marks = opts.fresh, opts.now, opts.marks
	u.maxTools = opts.maxTools
	u.listLock = make(chan struct{}, 1)
	u.listedAt = u.clock()
	u.failClosed = make(chan struct{})
	if opts.drain {
		u.gate = newWorkGate()
	}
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

// fail takes the upstream out of use after a panic, so the next Acquire connects
// again. Calls already running are left to finish.
func (u *Upstream) fail() {
	u.failOnce.Do(func() {
		u.failed.Store(true)
		u.healthy.Store(false)
		u.setLastError(errPanicked.Error())
		if u.subs != nil {
			u.subs.failAll(errPanicked)
		}
		u.closeDone()
		goSafe(u.logger, u.spec.Name, "close after a panic", nil, func() {
			defer close(u.failClosed)
			if u.session != nil {
				_ = u.session.Close()
			}
		})
	})
}

func (u *Upstream) namedLogger() *slog.Logger {
	if u.logger == nil {
		return nil
	}
	return u.logger.With("server", u.spec.Name)
}
