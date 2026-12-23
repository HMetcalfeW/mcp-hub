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

// uncachedLists keeps go-sdk from answering a later tools/list out of its own
// cache, for as long as the server's TTL says: always when lists are kept fresh
// here, and for an empty list otherwise.
func uncachedLists(all bool) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if list, ok := res.(*mcp.ListToolsResult); ok && list != nil && (all || len(list.Tools) == 0) {
				list.TTLMs = 0
			}
			return res, err
		}
	}
}

func (u *Upstream) clock() time.Time {
	if u.now == nil {
		return time.Now()
	}
	return u.now()
}
