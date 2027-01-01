package pool

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// cleanError keeps a server's address out of the text of an error of its
// session. What the server wrote in a JSON-RPC error stays as it is, apart from
// that address in its message. The data is never changed: it is for the caller,
// and can hold links that a person has to open. A server started by a command
// has no address, and its errors are not changed.
func cleanError(err error, address string) error {
	if err == nil || address == "" {
		return err
	}
	if direct, ok := err.(*jsonrpc.Error); ok && direct == nil { //nolint:errorlint // direct typed-nil *jsonrpc.Error panics in Error()
		return err
	}
	var rpc *jsonrpc.Error
	said := ""
	if errors.As(err, &rpc) && rpc != nil {
		said = rpc.Message
	}
	clean := netutil.Reword(err, netutil.CutAddress(quoteAround(err.Error(), said), address))
	message := netutil.CutAddress(said, address)
	if rpc == nil || message == said {
		return clean
	}
	answer := *rpc
	answer.Message = message
	return &cleanedAnswer{error: clean, answer: &answer}
}

// cleanedAnswer is an error whose JSON-RPC error errors.As finds cleaned.
type cleanedAnswer struct {
	error
	answer *jsonrpc.Error
}

func (e *cleanedAnswer) Unwrap() error { return e.error }

func (e *cleanedAnswer) As(target any) bool {
	rpc, ok := target.(**jsonrpc.Error)
	if ok {
		*rpc = e.answer
	}
	return ok
}

// quoteAround is netutil.QuoteText of everything in text but what a server said.
func quoteAround(text, said string) string {
	before, after, found := strings.Cut(text, said)
	if !found || said == "" {
		return netutil.QuoteText(text)
	}
	return netutil.QuoteText(before) + said + netutil.QuoteText(after)
}

// bareTokenErrors drops the request that http.Client names in front of a token
// that cannot be had now: none was made. It has to see an error before
// quoteErrors rewrites the address in that name.
func bareTokenErrors(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		res, err := next(ctx, method, req)
		var sent *url.Error
		var token *auth.TokenError
		if errors.As(err, &sent) && errors.As(sent.Err, &token) && errors.Is(token, auth.ErrLater) {
			err = netutil.Reword(err, strings.Replace(err.Error(), sent.Error(), sent.Err.Error(), 1))
		}
		return res, err
	}
}

// quoteErrors cleans what a request fails with. It is the first middleware of a
// client, so the others see the clean error.
func quoteErrors(address string) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			return res, cleanError(err, address)
		}
	}
}

// quotingHandler does the same for what go-sdk logs itself.
type quotingHandler struct {
	slog.Handler
	address string
}

func (h quotingHandler) Handle(ctx context.Context, record slog.Record) error {
	message := netutil.CutAddress(netutil.QuoteText(record.Message), h.address)
	clean := slog.NewRecord(record.Time, record.Level, message, record.PC)
	record.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Any().(error); ok {
			a = slog.Any(a.Key, cleanError(err, h.address))
		} else if a.Value.Kind() == slog.KindString {
			a = slog.String(a.Key, netutil.CutAddress(a.Value.String(), h.address))
		}
		clean.AddAttrs(a)
		return true
	})
	return h.Handler.Handle(ctx, clean)
}

func (h quotingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return quotingHandler{h.Handler.WithAttrs(attrs), h.address}
}

func (h quotingHandler) WithGroup(name string) slog.Handler {
	return quotingHandler{h.Handler.WithGroup(name), h.address}
}
