package pool

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
			// Well before the group would be ended without Close's context.
			assert.Eventually(t, func() bool { return testutil.ProcessGone(u.pgid) }, 2*time.Second, 10*time.Millisecond)
			_, held := killers.Load(u.pgid)
			assert.False(t, held, "nothing can signal the ID of an ended group")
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

// What a server started can outlive it, and is killed with it all the same.
func TestCloseKillsWhatAServerLeftBehind(t *testing.T) {
	for name, mode := range map[string]string{"connected": "helper", "still connecting": "helper-hang-handshake"} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{TerminateDuration: 3 * time.Second})
			pidFile := filepath.Join(t.TempDir(), "pid")
			acquired, stopWaiting := context.WithTimeout(t.Context(), time.Second)
			defer stopWaiting()
			_, _ = p.Acquire(acquired, "", "", mockSpec(t, "left", ScopeShared, mode, "--pid-file", pidFile))
			helper := helperPID(t, pidFile)

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = p.Close(ctx)

			assert.Eventually(t, func() bool { return testutil.ProcessGone(helper) }, 2*time.Second, 10*time.Millisecond)
		})
	}
}

// helperPID waits for the process a helper server started, and kills it after the test.
func helperPID(t *testing.T, pidFile string) (pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		raw, err := os.ReadFile(pidFile)
		pid, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
		return err == nil && pid > 0
	}, 5*time.Second, 10*time.Millisecond)
	t.Cleanup(func() { testutil.KillProcess(pid) })
	return pid
}

// An eviction goes on ending what the server left behind after the upstream has
// left the pool, and Close must not return before that is over.
func TestCloseEndsWhatAnEvictionIsStillClosing(t *testing.T) {
	evictShared := func(p *Pool) { _ = p.EvictShared(context.Background(), "left") }
	releaseSession := func(p *Pool) { _ = p.ReleaseSession(context.Background(), "s") }
	for name, c := range map[string]struct {
		scope, session string
		evict          func(*Pool)
		startAnother   bool // which makes the pool forget upstreams with nothing running
	}{
		"evicted":                       {scope: ScopeShared, evict: evictShared},
		"session released":              {scope: ScopeSession, session: "s", evict: releaseSession},
		"evicted before another starts": {scope: ScopeShared, evict: evictShared, startAnother: true},
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{TerminateDuration: 2 * time.Second})
			pidFile := filepath.Join(t.TempDir(), "pid")
			spec := mockSpec(t, "left", c.scope, "helper-quiet", "--pid-file", pidFile)
			u, err := p.Acquire(t.Context(), c.session, t.TempDir(), spec)
			require.NoError(t, err)
			helper := helperPID(t, pidFile)
			evicted := make(chan struct{})
			go func() {
				defer close(evicted)
				c.evict(p)
			}()
			t.Cleanup(func() { <-evicted })
			require.Eventually(t, u.closed.Load, 2*time.Second, time.Millisecond)
			// The server is gone and the upstream has nothing running, while what
			// the server left behind is still being ended.
			<-u.monDone
			if c.startAnother {
				_, err = p.Acquire(t.Context(), "", "", mockSpec(t, "other", ScopeShared, "normal"))
				require.NoError(t, err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			// Windows ends the group soon enough for Close to have nothing to report.
			if err := p.Close(ctx); err == nil {
				require.True(t, testutil.ProcessGone(helper), "Close returned while the group was still running")
			} else {
				require.ErrorContains(t, err, "not closed in time: left")
			}
			assert.Eventually(t, func() bool { return testutil.ProcessGone(helper) }, time.Second, 10*time.Millisecond)
		})
	}
}

// The ID of an ended group may be given to another program.
func TestAnEndedGroupCanNoLongerBeKilled(t *testing.T) {
	p := newTestPool(t, Options{})
	u, err := p.Acquire(t.Context(), "", "", mockSpec(t, "a", ScopeShared, "normal"))
	require.NoError(t, err)
	held, ok := killers.Load(u.pgid)
	require.True(t, ok)
	stop, ok := held.(func() bool)
	require.True(t, ok)

	require.NoError(t, p.EvictShared(t.Context(), "a"))

	assert.False(t, stop(), "the kill on abort was still armed")
}

func TestNotClosedNamesEachServerOnce(t *testing.T) {
	err := NotClosed(t.Context(), []string{"b", "a", "b"})
	require.ErrorIs(t, err, ErrNotClosed)
	assert.EqualError(t, err, "not closed in time: a, b")
}
