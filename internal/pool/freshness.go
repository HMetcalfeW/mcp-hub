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

func (u *Upstream) clock() time.Time {
	if u.now == nil {
		return time.Now()
	}
	return u.now()
}
