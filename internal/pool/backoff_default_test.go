package pool

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A pool that sets no RetryMax waits too, and never longer than DefaultRetryMax.
func TestBackOffByDefault(t *testing.T) {
	for name, limit := range map[string]time.Duration{"unset": 0, "negative": -1} {
		t.Run(name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			p := newTestPool(t, Options{RetryMax: limit, Now: func() time.Time { return now }})
			spec := UpstreamSpec{Name: "down", Command: "mcp-hub-no-such-command", Scope: ScopeShared}
			var wait time.Duration
			for range 8 {
				_, err := p.Acquire(t.Context(), "", "", spec)
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrBackingOff)
				_, err = p.Acquire(t.Context(), "", "", spec)
				require.ErrorIs(t, err, ErrBackingOff)
				require.ErrorContains(t, err, "server is down, not tried again for ")
				require.ErrorContains(t, err, spec.Command, "the pause says why")
				wait = p.NextTry(spec.Name).Sub(now)
				require.Positive(t, wait)
				require.LessOrEqual(t, wait, DefaultRetryMax)
				now = now.Add(wait)
			}
			assert.GreaterOrEqual(t, wait, DefaultRetryMax/2, "the pause grew to the longest")
		})
	}
}

// Asking for another try ends the pause, and the next failure waits as long as
// it would have.
func TestRetryAllNowKeepsTheCount(t *testing.T) {
	now := time.Unix(1000, 0)
	p := newTestPool(t, Options{Now: func() time.Time { return now }})
	specs := []UpstreamSpec{
		{Name: "a", Command: "mcp-hub-no-such-command", Scope: ScopeShared},
		{Name: "b", Command: "mcp-hub-no-such-command", Scope: ScopeShared},
	}
	for range 8 {
		p.RetryAllNow()
		for _, spec := range specs {
			_, err := p.Acquire(t.Context(), "", "", spec)
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrBackingOff)
		}
	}
	for _, spec := range specs {
		assert.GreaterOrEqual(t, p.NextTry(spec.Name).Sub(now), DefaultRetryMax/2)
	}
}
