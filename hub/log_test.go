package hub

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestOnlyKnownThingsReachTheLog(t *testing.T) {
	var lines [][]any
	logger := slog.New(&logHandler{log: func(l Level, msg string, kv ...any) {
		lines = append(lines, append([]any{l, msg}, kv...))
	}})

	// go-sdk's lines carry no func, and their messages can quote an address.
	logger.Error("Post http://host/?key=SECRET failed")
	logger.Warn("no", "func", "mcp.Client", "server", "fake")
	logger.With("server", "fake").Warn("upstream unavailable",
		"func", "pool.Pool.connectFailed",
		"failures", 2,
		"wait", time.Second,
		"error", errors.New("SECRET"),
		"tools", "SECRET",
	)

	assert.Equal(t, [][]any{{
		LevelWarn, "upstream unavailable",
		"server", "fake", "failures", int64(2), "wait", time.Second, "withheld", 2,
	}}, lines)
}
