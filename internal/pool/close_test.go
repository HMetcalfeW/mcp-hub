package pool

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestCloseKillsAChildThatOutlastsItsContext(t *testing.T) {
	for name, drain := range map[string]bool{"plain": false, "draining": true} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{DrainOnClose: drain, TerminateDuration: 3 * time.Second})
			u, err := p.Acquire(t.Context(), "", "", mockSpec(t, "stuck", ScopeShared, "linger"))
			require.NoError(t, err)
			t.Cleanup(func() { testutil.KillProcess(u.pgid) })

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			start := time.Now()
			err = p.Close(ctx)
			took := time.Since(start)
			t.Logf("Close took %v: %v", took.Round(time.Millisecond), err)

			assert.Less(t, took, 1700*time.Millisecond)
			require.ErrorContains(t, err, "not closed in time: stuck")
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Eventually(t, func() bool { return testutil.ProcessGone(u.pgid) }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

func TestCloseKillsAChildStillConnecting(t *testing.T) {
	p := newTestPool(t, Options{TerminateDuration: 3 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := p.Acquire(ctx, "", "", mockSpec(t, "silent", ScopeShared, "hang-handshake"))
	require.ErrorIs(t, err, context.DeadlineExceeded)

	start := time.Now()
	err = p.Close(ctx)
	took := time.Since(start)
	t.Logf("Close took %v: %v", took.Round(time.Millisecond), err)
	assert.Less(t, took, 1500*time.Millisecond)
}
