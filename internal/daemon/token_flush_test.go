package daemon

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

type flushRecorder struct {
	auth.Store
	runtimeDir string
	limits     []time.Duration
	lockErrs   []error
}

func (s *flushRecorder) Flush(ctx context.Context) error {
	limit := time.Duration(0)
	if deadline, ok := ctx.Deadline(); ok {
		limit = time.Until(deadline)
	}
	s.limits = append(s.limits, limit)
	lock, err := AcquireDaemonLock(s.runtimeDir)
	if err == nil {
		err = lock.Release()
	}
	s.lockErrs = append(s.lockErrs, err)
	return context.DeadlineExceeded
}

// Tokens are waited for when the daemon stops, not when a reload lets a
// server's handler go, and the next daemon can start meanwhile.
func TestOnlyTheEndOfTheProcessFlushesTokens(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	store := &flushRecorder{Store: auth.NewFileStore(filepath.Join(dir, "tokens.json")), runtimeDir: dir}
	_, d, stop, errCh := startTestDaemonFull(t, Options{RuntimeDir: dir, PoolOpts: pool.Options{TokenStore: store}})

	d.evictOAuthHandlers("srv", "")
	d.evictOAuthHandlersByPrefix("repo:")
	assert.Empty(t, store.limits)

	stop()
	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the daemon did not stop")
	}
	require.Len(t, store.limits, 1)
	assert.InDelta(t, shutdownTimeout, store.limits[0], float64(time.Second))
	assert.NoError(t, store.lockErrs[0], "the lock is free while tokens are saved")
}
