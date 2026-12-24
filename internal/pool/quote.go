package pool

import (
	"context"
	"log/slog"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// quoteErrors keeps a server's URL out of what a request fails with. It is the
// first middleware of a client, so the others see the clean error.
func quoteErrors(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		res, err := next(ctx, method, req)
		return res, netutil.QuoteOrigin(err)
	}
}

// quotingHandler does the same for what go-sdk logs itself.
type quotingHandler struct{ slog.Handler }

func (h quotingHandler) Handle(ctx context.Context, record slog.Record) error {
	clean := slog.NewRecord(record.Time, record.Level, netutil.QuoteText(record.Message), record.PC)
	record.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Any().(error); ok {
			a = slog.Any(a.Key, netutil.QuoteOrigin(err))
		}
		clean.AddAttrs(a)
		return true
	})
	return h.Handler.Handle(ctx, clean)
}

func (h quotingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return quotingHandler{h.Handler.WithAttrs(attrs)}
}

func (h quotingHandler) WithGroup(name string) slog.Handler {
	return quotingHandler{h.Handler.WithGroup(name)}
}
