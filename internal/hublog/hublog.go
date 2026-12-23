// Package hublog carries log lines to whatever the caller of a library logs
// with, so that no package writes to a logger of its own choosing.
package hublog

import "log/slog"

// Level is how severe a line is. The numbers are those of log/slog.
type Level int

// Func takes one line: a message and key, value pairs. It must be safe to call
// from several goroutines. A nil Func discards.
type Func func(level Level, msg string, kv ...any)

// Log hands the line to f, or drops it when f is nil.
func (f Func) Log(level Level, msg string, kv ...any) {
	if f != nil {
		f(level, msg, kv...)
	}
}

// Or returns logger, or one that discards when it is nil.
func Or(logger *slog.Logger) *slog.Logger {
	if logger != nil {
		return logger
	}
	return slog.New(slog.DiscardHandler)
}
