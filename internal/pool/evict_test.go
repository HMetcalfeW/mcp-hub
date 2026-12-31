package pool

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestEvictEndsEveryConnectionItsMatchAcceptsAndNoOther(t *testing.T) {
	p := newTestPool(t, Options{})
	acquire := func(session, name, scope string) *Upstream {
		u, err := p.Acquire(t.Context(), session, t.TempDir(), mockSpec(t, name, scope, "normal"))
		require.NoError(t, err)
		return u
	}
	taken := []*Upstream{
		acquire("", "taken-shared", ScopeShared),
		acquire("a", "taken-session", ScopeSession),
		acquire("b", "taken-session", ScopeSession),
	}
	left := []*Upstream{
		acquire("", "left-shared", ScopeShared),
		acquire("a", "left-session", ScopeSession),
	}

	require.NoError(t, p.Evict(t.Context(), func(s UpstreamSpec) bool { return strings.HasPrefix(s.Name, "taken") }))

	for _, u := range taken {
		assert.False(t, u.Healthy(), u.spec.Name)
		assert.True(t, testutil.ProcessGone(u.pgid), "Evict returned while %s still ran", u.spec.Name)
	}
	for _, u := range left {
		assert.True(t, u.Healthy(), u.spec.Name)
	}
	assert.Len(t, p.Status(), len(left))
}

// A session can hold a connection under the name of a shared server, from before
// the server became a shared one.
func TestEvictSharedLeavesASessionsConnectionOfTheSameName(t *testing.T) {
	ctx := context.Background()
	for name, evict := range map[string]func(*Pool, UpstreamSpec) error{
		"by name":     func(p *Pool, s UpstreamSpec) error { return p.EvictShared(ctx, s.Name) },
		"by settings": func(p *Pool, s UpstreamSpec) error { return p.EvictSharedIfSpec(ctx, s.Name, s) },
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{})
			spec := mockSpec(t, "srv", ScopeSession, "normal")
			u, err := p.Acquire(ctx, "s", t.TempDir(), spec)
			require.NoError(t, err)

			require.NoError(t, evict(p, spec))

			assert.True(t, u.Healthy())
		})
	}
}

func TestEvictEndsAStartAndEveryCallThatWaitsForIt(t *testing.T) {
	ctx := context.Background()
	spec, starts := heldServer(t)
	shared := spec
	shared.Scope = ScopeShared
	other := spec
	other.MaxInflight = 3 // what the match below leaves

	p := newTestPool(t, Options{})
	first := acquiring(ctx, t, p, "s", spec)
	within(t, starts, "the session's start")
	second := acquiring(ctx, t, p, "s", spec)
	third := acquiring(ctx, t, p, "", shared)
	within(t, starts, "the shared start")
	kept := acquiring(ctx, t, p, "other", other)
	lets := within(t, starts, "the start that goes on")

	require.NoError(t, p.Evict(ctx, func(s UpstreamSpec) bool { return s.MaxInflight != other.MaxInflight }))

	assert.Zero(t, startsUnderWay(p), "Evict returned before the start it ended")
	for _, call := range []<-chan acquireResult{first, second, third} {
		require.ErrorIs(t, within(t, call, "a call that waits for an ended start").err, ErrUpstreamClosed)
	}
	lets <- true
	require.NoError(t, within(t, kept, "the call whose start goes on").err)
	assert.Len(t, p.Status(), 1)
}

func TestEvictReturnsOnceTheProcessOfAnEndedStartIsGone(t *testing.T) {
	for _, scope := range []string{ScopeShared, ScopeSession} {
		t.Run(scope, func(t *testing.T) {
			p := newTestPool(t, Options{})
			pidFile := filepath.Join(t.TempDir(), "pid")
			spec := mockSpec(t, "starting", scope, "helper-hang-handshake", "--pid-file", pidFile)
			call := acquiring(context.Background(), t, p, "s", spec)
			helper := helperPID(t, pidFile)

			require.NoError(t, p.Evict(t.Context(), spec.Equal))

			assert.True(t, testutil.ProcessGone(helper), "Evict returned while the start's process still ran")
			require.ErrorIs(t, within(t, call, "the call").err, ErrUpstreamClosed)
		})
	}
}

// A session calls a server again, with new settings, while the old one still stops.
func TestASessionsEvictedServerEndsBeforeTheSessionStartsItAgain(t *testing.T) {
	ctx := context.Background()
	p := newTestPool(t, Options{TerminateDuration: time.Second})
	// It ignores its closed input and SIGTERM, so it runs on for two seconds.
	old, err := p.Acquire(ctx, "s", "", mockSpec(t, "one", ScopeSession, "linger"))
	require.NoError(t, err)
	evicted := make(chan error, 1)
	go func() { evicted <- p.Evict(ctx, old.spec.Equal) }()
	require.Eventually(t, func() bool { return !old.Healthy() }, 5*time.Second, time.Millisecond)

	// The new one notes that it has started, then waits to go on.
	starts, begin := filepath.Join(t.TempDir(), "starts"), filepath.Join(t.TempDir(), "begin")
	again := acquiring(ctx, t, p, "s", mockSpec(t, "one", ScopeSession, "normal", "--starts-file", starts, "--start-after", begin))
	require.Eventually(t, func() bool {
		_, err := os.Stat(starts)
		return err == nil
	}, 10*time.Second, time.Millisecond)

	assert.True(t, testutil.ProcessGone(old.pgid), "the old process still runs beside the new one")
	require.NoError(t, os.WriteFile(begin, nil, 0o600))
	require.NoError(t, within(t, again, "the new one").err)
	require.NoError(t, within(t, evicted, "the end of the old one"))
	assert.Len(t, p.Status(), 1)
}
