package hublog_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
)

func TestFuncLog(t *testing.T) {
	t.Parallel()

	var got []any
	f := hublog.Func(func(level hublog.Level, msg string, kv ...any) {
		got = append([]any{level, msg}, kv...)
	})
	f.Log(4, "m", "server", "a")
	assert.Equal(t, []any{hublog.Level(4), "m", "server", "a"}, got)

	assert.NotPanics(t, func() { hublog.Func(nil).Log(4, "m") })
}

func TestOr(t *testing.T) {
	t.Parallel()

	own := slog.New(slog.DiscardHandler)
	assert.Same(t, own, hublog.Or(own))
	assert.False(t, hublog.Or(nil).Enabled(t.Context(), slog.LevelError))
}
