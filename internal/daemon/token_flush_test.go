package daemon

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

type flushRecorder struct {
	auth.Store
	limits []time.Duration
}

func (s *flushRecorder) Flush(ctx context.Context) error {
	deadline, ok := ctx.Deadline()
	if !ok {
		s.limits = append(s.limits, 0)
		return nil
	}
	s.limits = append(s.limits, time.Until(deadline))
	return context.DeadlineExceeded
}

// Tokens are waited for when the daemon stops, not when a reload lets a
// server's handler go.
func TestOnlyTheEndOfTheProcessFlushesTokens(t *testing.T) {
	t.Parallel()
	store := &flushRecorder{}
	d := &Daemon{tokenStore: store, logger: slog.New(slog.DiscardHandler)}

	d.evictOAuthHandlers("srv", "")
	d.evictOAuthHandlersByPrefix("repo:")
	assert.Empty(t, store.limits)

	d.closeAllOAuthHandlers()
	require.Len(t, store.limits, 1)
	assert.InDelta(t, shutdownTimeout, store.limits[0], float64(time.Second))
}
