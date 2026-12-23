package pool

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// noListCache makes every listing and resource read reach the server. On
// 2026-07-28 go-sdk answers them from its own cache until the server's ttlMs ends,
// so a tool could change unseen. It has no switch for that; a result with no TTL
// is never served again.
func noListCache(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		res, err := next(ctx, method, req)
		if err != nil {
			return res, err
		}
		switch list := res.(type) {
		case *mcp.ListToolsResult:
			list.TTLMs = 0
		case *mcp.ListPromptsResult:
			list.TTLMs = 0
		case *mcp.ListResourcesResult:
			list.TTLMs = 0
		case *mcp.ListResourceTemplatesResult:
			list.TTLMs = 0
		case *mcp.ReadResourceResult:
			list.TTLMs = 0
		}
		return res, nil
	}
}
