// Package hublog carries log lines to whatever the caller of a library logs
// with, so that no package writes to a logger of its own choosing.
package hublog

import (
	"context"
	"log/slog"
	"slices"
)

// Level is how severe a line is. The numbers are those of log/slog.
type Level int

// Func takes one line: a message and key, value pairs. It must be safe to call
// from several goroutines.
type Func func(level Level, msg string, kv ...any)

// Or returns the first logger given, or one that discards when there is none.
func Or(logger ...*slog.Logger) *slog.Logger {
	if len(logger) > 0 && logger[0] != nil {
		return logger[0]
	}
	return slog.New(slog.DiscardHandler)
}

// safeKeys name what may reach a Func: names, states and counts. Any other
// attribute, "err" included, can quote a token, a URL or a server's own text.
var safeKeys = map[string]bool{
	"func": true, "server": true, "tool": true, "transport": true, "state": true,
	"tools": true, "resources": true, "resource_templates": true, "prompts": true,
	"added": true, "removed": true, "drift": true, "count": true, "duration": true,
}

// New returns a logger that hands each line to f, keeping the message and only
// the attributes named above. A nil f discards.
func New(f Func) *slog.Logger {
	if f == nil {
		return Or()
	}
	return slog.New(&handler{f: f})
}

type handler struct {
	f       Func
	kv      []any
	grouped bool // a key inside a group is not one of safeKeys
}

func (h *handler) Enabled(context.Context, slog.Level) bool { return true }

func (h *handler) Handle(_ context.Context, r slog.Record) error {
	kv := slices.Clone(h.kv)
	r.Attrs(func(a slog.Attr) bool {
		kv = h.keep(kv, a)
		return true
	})
	h.f(Level(r.Level), r.Message, kv...)
	return nil
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	cp := *h
	cp.kv = slices.Clone(h.kv)
	for _, a := range attrs {
		cp.kv = h.keep(cp.kv, a)
	}
	return &cp
}

func (h *handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	cp := *h
	cp.grouped = true
	return &cp
}

func (h *handler) keep(kv []any, a slog.Attr) []any {
	if h.grouped || !safeKeys[a.Key] {
		return kv
	}
	// A group under a safe name could hold anything.
	v := a.Value.Resolve()
	if v.Kind() == slog.KindGroup {
		return kv
	}
	return append(kv, a.Key, v.Any())
}
