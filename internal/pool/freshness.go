package pool

import (
	"cmp"
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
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

// ListAgain makes the next use of each connection to server that holds other
// tools than found read them again, as a notice of changed tools does, and the
// next listing of prompts and resources those that are other than found. found
// was read on a connection of its own. Tools that lack one of found, and have been
// the same since the connection was made, are those of a process that a rebuild left
// behind. A server that changes its tools once it runs has others than a new one too,
// and one that is still starting, or goes by what its client can do, gives a sync fewer.
func (p *Pool) ListAgain(server string, found *Lists) {
	p.mu.Lock()
	conns := p.collectAllLocked()
	p.mu.Unlock()
	for _, u := range conns {
		if u.spec.Name != server || u.marks == nil {
			continue
		}
		u.publish(func(l *Lists) {
			l.outdated = !l.unchangedSince.IsZero() && l.lacksToolOf(found)
			if !l.sameOthers(found) {
				l.allRead.at = time.Time{} // a call does not need these
			}
		})
		if !u.Lists().sameTools(found) {
			u.marks.changed.Add(1)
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
// Options.Fresh when that is zero. It reports whether it read. Unlike FreshTools
// it can go on with the list held when the read fails: see stillGood.
func (u *Upstream) RereadTools(ctx context.Context, maxAge time.Duration) (bool, error) {
	maxAge = cmp.Or(maxAge, u.fresh)
	if !u.listStale(maxAge) {
		return false, nil
	}
	// A server that changes its list during every read: take what was read last.
	if _, err := u.freshTools(ctx, maxAge); err != nil && !errors.Is(err, ErrListChanged) {
		if u.stillGood(ctx, func(l *Lists) *listMark { return &l.toolsRead }, err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// stillGood lets lists count for another unheardFresh after a read of them that
// failed with err, where only their age made them old: a server that is busy with
// a long call, or refuses to list, can still be called. It does not where a change
// of tools was announced or may have been missed, nor where the server wants a
// sign-in. A caller that gave up, at ctx, says nothing about the server: the next
// one asks it again.
func (u *Upstream) stillGood(ctx context.Context, mark func(*Lists) *listMark, err error) bool {
	if !u.Healthy() || errors.Is(err, auth.ErrAuthRequired) || ctx.Err() != nil {
		return false
	}
	now := u.listNow()
	good := false
	u.publish(func(l *Lists) {
		last := mark(l)
		good = !now.unheard && now.changes == last.changes
		if at := now.at.Add(min(unheardFresh-u.fresh, 0)); good && at.After(last.at) {
			last.at = at
		}
	})
	if !good {
		return false
	}
	u.logger.Warn("a list could not be read again: going on with the one held",
		"func", "pool.Upstream.stillGood",
		"server", u.spec.Name,
		"error", cleanError(err, u.spec.URL),
	)
	return true
}

// FreshLists is RereadTools for all four lists, which go by when all were last
// read. After an error the lists are as old as before, and the next use tries again.
func (u *Upstream) FreshLists(ctx context.Context) (bool, error) {
	now := u.listNow()
	if !u.mayBeOld(u.Lists().allRead, now.at, u.fresh) {
		return false, nil
	}
	if err := u.readAll(ctx); err != nil {
		if u.stillGood(ctx, func(l *Lists) *listMark { return &l.allRead }, err) {
			return false, nil
		}
		return false, err
	}
	u.publish(func(l *Lists) { l.allRead = now })
	return true, nil
}

func (u *Upstream) readAll(ctx context.Context) error {
	if _, err := u.FreshTools(ctx); err != nil && !errors.Is(err, ErrListChanged) {
		return err
	}
	if _, err := u.RefreshResources(ctx); err != nil {
		return err
	}
	if _, err := u.RefreshResourceTemplates(ctx); err != nil {
		return err
	}
	_, err := u.RefreshPrompts(ctx)
	return err
}
