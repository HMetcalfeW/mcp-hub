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
	// unheardFresh is the age limit of a list whose changes may not be heard.
	unheardFresh = time.Minute
)

// unheard reports that the server says it reports changes and had a way to, which
// is gone. An older-protocol server that never served an event stream, such as
// one that answers 405, goes by the age of its list alone.
func (u *Upstream) unheard() bool {
	if !u.EventStreamLost() || !offersTools(u.capabilities) || !u.capabilities.Tools.ListChanged {
		return false
	}
	return u.ProtocolVersion() >= sep2575ProtocolVersion || u.httpObserver.served.Load()
}

// streamBack notes that the event stream is being received. After a loss, a
// change made in the gap was never told, so the gap counts as one.
func (o *httpStatusObserver) streamBack() {
	o.served.Store(true)
	if o.streamLost.Swap(false) && o.marks != nil {
		o.marks.changed.Add(1)
	}
}

func (u *Upstream) clock() time.Time {
	if u.now == nil {
		return time.Now()
	}
	return u.now()
}
