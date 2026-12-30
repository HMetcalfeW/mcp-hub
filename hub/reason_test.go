package hub

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// The pool's reason can quote what a server or a token source wrote.
func TestOfAReasonOnlyTheStatusIsLogged(t *testing.T) {
	var got []any
	logger := slog.New(&logHandler{log: func(_ Level, _ string, kv ...any) { got = kv }})
	for reason, want := range map[string]string{
		"HTTP 404 Not Found text/secret": "HTTP 404",
		"token abc was refused":          "the request failed",
		pool.ReasonStreamKeepsClosing:    pool.ReasonStreamKeepsClosing,
		pool.ReasonListenEnded:           pool.ReasonListenEnded,
	} {
		logger.Info("event stream not received", "func", "pool.x", "reason", reason)
		assert.Equal(t, []any{"reason", want}, got)
	}
}

// Closing ends the streams, which is no loss to report.
func TestNoLostStreamWhileClosing(t *testing.T) {
	var lines int
	h, err := New(Options{Name: "test", Version: "1", Log: func(Level, string, ...any) { lines++ }})
	require.NoError(t, err)
	lost := func() {
		h.logger.With("server", "a").Warn("event stream not received",
			"func", pool.StreamLostFunc, "reason", pool.ReasonStreamKeepsClosing)
	}
	lost()
	require.NoError(t, h.Close(t.Context()))
	lost()
	h.logger.Warn("another line", "func", "pool.x")
	assert.Equal(t, 2, lines)
}
