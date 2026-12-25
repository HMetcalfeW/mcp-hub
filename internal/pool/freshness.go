package pool

import (
	"cmp"
	"context"
	"errors"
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
// that no longer holds; every read of a list again goes by this.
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

// mayBeOld applies to a list read at last, which is old after maxAge. A loss of
// the event stream counts as one change; while it lasts the list ages in
// unheardFresh. A clock that shows negative time passed cannot be trusted; none
// passed is a coarse clock.
func (u *Upstream) mayBeOld(last listMark, now time.Time, maxAge time.Duration) bool {
	if u.fresh < 0 {
		return false
	}
	if u.unheard() {
		if !last.unheard {
			return true
		}
		maxAge = min(maxAge, unheardFresh)
	}
	if u.changes() != last.changes {
		return true
	}
	age := now.Sub(last.at)
	return age < 0 || age >= maxAge
}

func (u *Upstream) clock() time.Time {
	if u.now == nil {
		return time.Now()
	}
	return u.now()
}

// SessionListAge is how old a list may be and still be what a client that starts
// is given without another read. A server may change its lists and not say so.
const SessionListAge = time.Second

// RereadTools reads the tool list again when it is older than maxAge, or than
// Options.Fresh when that is zero. It reports whether it read.
func (u *Upstream) RereadTools(ctx context.Context, maxAge time.Duration) (bool, error) {
	maxAge = cmp.Or(maxAge, u.fresh)
	if !u.listStale(maxAge) {
		return false, nil
	}
	// A server that changes its list during every read: take what was read last.
	if _, err := u.freshTools(ctx, maxAge); err != nil && !errors.Is(err, ErrListChanged) {
		return false, err
	}
	return true, nil
}

// FreshLists is RereadTools and the other three lists, which go by when all four
// were last read. It reports whether it read. After an error the lists are as old
// as before, and the next use tries again.
func (u *Upstream) FreshLists(ctx context.Context) (bool, error) {
	now := u.listNow()
	u.toolsMu.RLock()
	last := u.allRead
	u.toolsMu.RUnlock()
	if !u.mayBeOld(last, now.at, u.fresh) {
		return false, nil
	}
	if _, err := u.RereadTools(ctx, 0); err != nil {
		return false, err
	}
	if _, err := u.RefreshResources(ctx); err != nil {
		return false, err
	}
	if _, err := u.RefreshResourceTemplates(ctx); err != nil {
		return false, err
	}
	if _, err := u.RefreshPrompts(ctx); err != nil {
		return false, err
	}
	u.toolsMu.Lock()
	u.allRead = now
	u.toolsMu.Unlock()
	return true, nil
}
