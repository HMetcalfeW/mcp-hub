package pool

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// listMarks counts one connection's tools/list_changed notices.
type listMarks struct{ changed atomic.Uint64 }

func (m *listMarks) count() uint64 {
	if m == nil {
		return 0
	}
	return m.changed.Load()
}

// watch counts the notices, keeping any handler already set.
func (m *listMarks) watch(opts *mcp.ClientOptions) {
	if m == nil {
		return
	}
	next := opts.ToolListChangedHandler
	opts.ToolListChangedHandler = func(ctx context.Context, req *mcp.ToolListChangedRequest) {
		m.changed.Add(1)
		if next != nil {
			next(ctx, req)
		}
	}
}

const (
	// maxReads bounds how often FreshTools reads again for a server that reports
	// a change during every read.
	maxReads = 3
)

// listMark is what was known when a read of a list began. A list may be old when
// that no longer holds; FreshTools and RefreshMissed both go by this.
type listMark struct {
	at      time.Time // wall time, which also counts the time a machine sleeps
	changes uint64
	unheard bool
}

func (u *Upstream) listNow() listMark {
	// unheard first: a stream that returns counts its gap before it stops
	// reading as lost.
	unheard := u.unheard()
	return listMark{at: u.clock().Round(0), changes: u.changes(), unheard: unheard}
}

// changes counts what may have changed a list: notices from the server, and gaps
// in the event stream, in which notices are not repeated.
func (u *Upstream) changes() uint64 {
	n := u.marks.count()
	if o := u.httpObserver; o != nil {
		n += o.streamOpened.Load()
	}
	return n
}

// unheard reports that the server has, or may have, a way to report changes and
// it is not working. A server that has no event stream goes by age alone.
func (u *Upstream) unheard() bool {
	return u.EventStreamLost() && !u.httpObserver.noStream.Load()
}

// mayBeOld applies to a list read at last. A loss of the event stream counts as
// one change; while it lasts the list ages in unheardFresh. Without Fresh only
// changes and losses count. A clock that shows negative time passed cannot be
// trusted; none passed is a coarse clock.
func (u *Upstream) mayBeOld(last listMark, now time.Time) bool {
	limit := u.fresh
	if u.unheard() {
		if !last.unheard {
			return true
		}
		if limit <= 0 || limit > unheardFresh {
			limit = unheardFresh
		}
	}
	if u.changes() != last.changes {
		return true
	}
	if limit <= 0 {
		return false
	}
	age := now.Sub(last.at)
	return age < 0 || age >= limit
}

func (u *Upstream) clock() time.Time {
	if u.now == nil {
		return time.Now()
	}
	return u.now()
}

// SessionListAge is how old a tool list may be and still be what a client that
// starts is given without another read.
const SessionListAge = time.Second

// RefreshForSession reads the tool list again unless it was read within
// SessionListAge, with or without Fresh: a server may change its tools and not
// say so. It reports whether it read.
func (u *Upstream) RefreshForSession(ctx context.Context) (bool, error) {
	if age := u.clock().Round(0).Sub(u.Listed()); age >= 0 && age < SessionListAge {
		return false, nil
	}
	if _, err := u.RefreshTools(ctx); err != nil {
		return false, err
	}
	return true, nil
}
