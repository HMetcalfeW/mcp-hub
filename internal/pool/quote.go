package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

// cleanError keeps a server's address out of an error of its session. What the
// server wrote in a JSON-RPC error stays as it is, apart from that address. A
// server started by a command has none, and its errors are not changed.
func cleanError(err error, address string) error {
	if err == nil || address == "" {
		return err
	}
	clean := netutil.Reword(err, netutil.CutAddress(quoteAround(err.Error(), answers(err)), address))
	var rpc *jsonrpc.Error
	if !errors.As(err, &rpc) {
		return clean
	}
	answer := *rpc
	answer.Message = netutil.CutAddress(rpc.Message, address)
	if data := netutil.CutAddress(string(rpc.Data), address); data != string(rpc.Data) {
		answer.Data = nil
		if json.Valid([]byte(data)) {
			answer.Data = json.RawMessage(data)
		}
	}
	if answer.Message == rpc.Message && bytes.Equal(answer.Data, rpc.Data) {
		return clean
	}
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

// answers are the messages of the JSON-RPC errors in err.
func answers(err error) []string {
	switch e := err.(type) { //nolint:errorlint // every error of the tree is visited
	case *jsonrpc.Error:
		return []string{e.Message}
	case *cleanedAnswer:
		return []string{e.answer.Message}
	case interface{ Unwrap() error }:
		return answers(e.Unwrap())
	case interface{ Unwrap() []error }:
		var found []string
		for _, inner := range e.Unwrap() {
			found = append(found, answers(inner)...)
		}
		return found
	}
	return nil
}

// quoteAround is netutil.QuoteText of everything in text but the kept parts.
func quoteAround(text string, kept []string) string {
	for i, part := range kept {
		if before, after, found := strings.Cut(text, part); found && part != "" {
			return quoteAround(before, kept[i+1:]) + part + quoteAround(after, kept[i+1:])
		}
	}
	return netutil.QuoteText(text)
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
