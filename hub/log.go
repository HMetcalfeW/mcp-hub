package hub

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// Level is a log level, with the numbers of the standard library's slog.
type Level int

// The levels.
const (
	LevelDebug Level = -4
	LevelInfo  Level = 0
	LevelWarn  Level = 4
	LevelError Level = 8
)

// LogFunc receives one line: a message and alternating keys and values. It must
// be safe for concurrent use. No line holds a token, an argument, a result, a
// header, a URL query or text a server wrote.
type LogFunc func(level Level, msg string, keysAndValues ...any)

func (h *Hub) log(level Level, msg string, kv ...any) {
	if h.opts.Log == nil {
		return
	}
	defer func() { _ = recover() }() // a logger that panics must not end the process
	h.opts.Log(level, msg, kv...)
}

// logHandler passes on the connection pool's lines, whose messages are fixed
// text. Lines of go-sdk are dropped whole: their messages can quote an address
// or a server. An attribute goes on only when its key and kind are known.
type logHandler struct {
	log     LogFunc
	closing func() bool // the hub is closing; nil is never
	attrs   []slog.Attr
}

var logKeys = map[string]slog.Kind{
	"server":           slog.KindString,
	"scope":            slog.KindString,
	"task":             slog.KindString,
	"panic":            slog.KindString,
	"stack":            slog.KindString,
	"protocol_version": slog.KindString,
	"failures":         slog.KindInt64,
	"tools":            slog.KindInt64,
	"wait":             slog.KindDuration,
	"limit":            slog.KindInt64,
	"calls_running":    slog.KindInt64,
}

func (l *logHandler) Enabled(context.Context, slog.Level) bool { return true }

func (l *logHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := l.attrs[:len(l.attrs):len(l.attrs)]
	r.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, a)
		return true
	})
	var (
		kv       []any
		ours     bool
		stream   bool // the line about a lost stream
		withheld int
	)
	for _, a := range attrs {
		v := a.Value.Resolve()
		switch kind, known := logKeys[a.Key]; {
		case a.Key == "func":
			ours = v.Kind() == slog.KindString && strings.HasPrefix(v.String(), "pool.")
			stream = ours && v.String() == pool.StreamLostFunc
		case a.Key == "reason" && v.Kind() == slog.KindString:
			kv = append(kv, a.Key, plainReason(v.String()))
		case known && kind == v.Kind():
			kv = append(kv, a.Key, v.Any())
		default:
			withheld++
		}
	}
	// A hub that closes ends the streams itself.
	if !ours || (stream && l.closing != nil && l.closing()) {
		return nil
	}
	if withheld > 0 {
		kv = append(kv, "withheld", withheld)
	}
	l.log(Level(r.Level), r.Message, kv...)
	return nil
}

// plainReason keeps the pool's own words, and of any other reason only an HTTP
// status: the rest can quote a server or a token source.
func plainReason(reason string) string {
	if reason == pool.ReasonStreamKeepsClosing || reason == pool.ReasonListenEnded {
		return reason
	}
	var code int
	if _, err := fmt.Sscanf(reason, "HTTP %d", &code); err == nil {
		return "HTTP " + strconv.Itoa(code)
	}
	return "the request failed"
}

func (l *logHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	with := *l
	with.attrs = append(with.attrs[:len(with.attrs):len(with.attrs)], attrs...)
	return &with
}

func (l *logHandler) WithGroup(string) slog.Handler { return l }
