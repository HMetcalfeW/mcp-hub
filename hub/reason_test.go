package hub

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The pool's reason can quote what a server or a token source wrote.
func TestOfAReasonOnlyTheStatusIsLogged(t *testing.T) {
	var got []any
	logger := slog.New(&logHandler{log: func(_ Level, _ string, kv ...any) { got = kv }})
	for reason, want := range map[string]string{
		"HTTP 404 Not Found text/secret": "HTTP 404",
		"token abc was refused":          "the request failed",
	} {
		logger.Info("event stream not received", "func", "pool.x", "reason", reason)
		assert.Equal(t, []any{"reason", want}, got)
	}
}
