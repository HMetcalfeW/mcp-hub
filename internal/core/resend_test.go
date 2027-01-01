package core

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

func TestResendIfUnrun(t *testing.T) {
	lost := errors.New("connection closed")
	for name, tc := range map[string]struct {
		over, ran, gaveUp, none bool
		err                     error
		tries                   int
	}{
		"not run, and the connection over": {over: true, err: lost, tries: 2},
		"no new connection":                {over: true, err: lost, none: true, tries: 1},
		"it may have run":                  {over: true, err: lost, ran: true, tries: 1},
		"the connection stays":             {err: lost, tries: 1},
		"it succeeded":                     {over: true, tries: 1},
		"the caller gave up":               {over: true, err: lost, gaveUp: true, tries: 1},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHost(t)
			first, err := h.Connect(t.Context(), Target{Server: "srv"})
			require.NoError(t, err)
			if tc.over {
				require.NoError(t, first.Close())
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var tried []*pool.Upstream
			second := &pool.Upstream{}
			ResendIfUnrun(ctx, first,
				func(_ context.Context, u *pool.Upstream) *pool.Upstream {
					assert.Same(t, first, u, "the lost one")
					if tc.none {
						return nil
					}
					return second
				},
				func(u *pool.Upstream) (bool, error) {
					tried = append(tried, u)
					if tc.gaveUp {
						cancel()
					}
					return tc.ran, tc.err
				})
			require.Len(t, tried, tc.tries)
			assert.Same(t, first, tried[0])
			if tc.tries == 2 {
				assert.Same(t, second, tried[1])
			}
		})
	}
}
