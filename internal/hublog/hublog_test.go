package hublog_test

import (
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
)

type line struct {
	level hublog.Level
	msg   string
	kv    []any
}

type secretValue struct{}

func (secretValue) LogValue() slog.Value { return slog.GroupValue(slog.String("token", "s3cret")) }

func TestNewHandsOverSafeAttributesOnly(t *testing.T) {
	t.Parallel()

	var got []line
	log := hublog.New(func(level hublog.Level, msg string, kv ...any) {
		got = append(got, line{level, msg, kv})
	})

	log.Debug("d", "server", "a", "err", errors.New("Bearer s3cret"), "url", "https://x/?k=s3cret")
	log.With("server", "a", "token", "s3cret").Info("i", "tools", 2)
	log.WithGroup("g").Warn("w", "server", "s3cret")
	log.With("server", "a").WithGroup("g").WithGroup("").With("tool", "s3cret").Warn("w2")
	log.WithGroup("").Error("e", slog.Group("tool", "token", "s3cret"), "server", secretValue{}, "tool", "t")

	assert.Equal(t, []line{
		{-4, "d", []any{"server", "a"}},
		{0, "i", []any{"server", "a", "tools", int64(2)}},
		{4, "w", nil},
		{4, "w2", []any{"server", "a"}},
		{8, "e", []any{"tool", "t"}},
	}, got)
}

func TestNewDoesNotShareAttributes(t *testing.T) {
	t.Parallel()

	var got [][]any
	base := hublog.New(func(_ hublog.Level, _ string, kv ...any) { got = append(got, kv) }).
		With("server", "a", "tool", "b", "state", "c")
	first := base.With("count", 1)
	second := base.With("count", 2)
	first.Info("")
	second.Info("")

	assert.Equal(t, int64(1), got[0][7])
	assert.Equal(t, int64(2), got[1][7])
}

func TestDiscards(t *testing.T) {
	t.Parallel()

	own := slog.New(slog.DiscardHandler)
	assert.Same(t, own, hublog.Or(own))
	for name, log := range map[string]*slog.Logger{
		"nil Func": hublog.New(nil), "no logger": hublog.Or(), "nil logger": hublog.Or(nil),
	} {
		assert.False(t, log.Enabled(t.Context(), slog.LevelError), name)
	}
}
