package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestPoolSharedReuseCapabilitiesPaginationAndRefresh(t *testing.T) {
	var stderrBuf syncBuffer
	p := newTestPool(t, Options{
		ClientInfo: &mcp.Implementation{Name: "hub-test", Version: "9.9.9"},
		StderrWriter: func(string) io.Writer {
			return &stderrBuf
		},
	})

	ctx := context.Background()
	sessionDir := t.TempDir()
	spec := mockSpec(t, "shared-norm", ScopeShared, "normal")

	u1, err := p.Acquire(ctx, "sess-1", sessionDir, spec)
	require.NoError(t, err)
	u2, err := p.Acquire(ctx, "sess-2", sessionDir, spec)
	require.NoError(t, err)

	assert.Same(t, u1, u2)
	assert.Equal(t, "shared-norm", u1.Name())
	assert.Equal(t, ScopeShared, u1.Scope())
	assert.True(t, u1.Healthy())
	assert.True(t, u1.SpecEqual(spec))
	assert.False(t, u1.SpecEqual(mockSpec(t, "shared-norm", ScopeSession, "normal")))

	// PageSize is 2 on the mock server; 5 tools proves 3-page drain succeeded.
	tools := u1.Tools()
	assert.Len(t, tools, 5)

	res1, err := u1.CallTool(ctx, "echo_info", nil)
	require.NoError(t, err)
	res2, err := u2.CallTool(ctx, "echo_info", nil)
	require.NoError(t, err)

	info1 := decodeTextJSON[echoInfoPayload](t, res1)
	info2 := decodeTextJSON[echoInfoPayload](t, res2)
	assert.Equal(t, info1.PID, info2.PID)
	assert.Equal(t, "hub-test", info1.ClientName)
	assert.Equal(t, "9.9.9", info1.ClientVersion)
	assert.False(t, info1.HasRootsV2, "shared upstream must not advertise roots capability")
	assert.False(t, info1.RootsListChanged)
	assert.False(t, info1.HasSampling)
	assert.False(t, info1.HasElicitation)

	realSessionDir, err := filepath.EvalSymlinks(sessionDir)
	require.NoError(t, err)
	realServerCwd, err := filepath.EvalSymlinks(info1.Cwd)
	require.NoError(t, err)
	assert.NotEqual(t, realSessionDir, realServerCwd, "shared upstream must not inherit session cwd")

	// Dynamically register a 6th tool and verify RefreshTools picks it up.
	_, err = u1.CallTool(ctx, "tool_5", json.RawMessage(`{"add_tool":"tool_6"}`))
	require.NoError(t, err)
	refreshed, err := u1.RefreshTools(ctx)
	require.NoError(t, err)
	assert.Len(t, refreshed, 6)
	assert.Len(t, u1.Tools(), 6)

	// Cancelled RefreshTools fails without poisoning the healthy upstream.
	cancelledCtx, cancelRefresh := context.WithCancel(ctx)
	cancelRefresh()
	_, err = u1.RefreshTools(cancelledCtx)
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, u1.Healthy())

	statuses := p.Status()
	require.Len(t, statuses, 1)
	assert.Equal(t, "shared-norm", statuses[0].Name)
	assert.Equal(t, ScopeShared, statuses[0].Scope)
	assert.Equal(t, StateRunning, statuses[0].State)
	assert.Equal(t, 6, statuses[0].ToolCount)
	assert.Equal(t, 0, statuses[0].Inflight)
	require.Eventually(t, func() bool {
		return strings.Contains(stderrBuf.String(), "mock-normal ready")
	}, 2*time.Second, 10*time.Millisecond)
}

func TestPoolSharedSingleflight(t *testing.T) {
	p := newTestPool(t, Options{})
	startsFile := filepath.Join(t.TempDir(), "starts.log")
	spec := mockSpec(t, "sf-srv", ScopeShared, "normal",
		"--starts-file", startsFile,
		"--start-delay-ms", "80",
	)

	const callers = 8
	var wg sync.WaitGroup
	results := make([]*Upstream, callers)
	errs := make([]error, callers)

	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = p.Acquire(context.Background(), "s-"+strconv.Itoa(idx), "", spec)
		}(i)
	}
	wg.Wait()

	for i := range callers {
		require.NoError(t, errs[i])
		require.NotNil(t, results[i])
		assert.Same(t, results[0], results[i])
	}

	raw, err := os.ReadFile(startsFile)
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	assert.Len(t, lines, 1, "singleflight must spawn exactly one shared subprocess")

	t.Run("caller-1 timeout does not abort shared start for concurrent waiter", func(t *testing.T) {
		timeoutStarts := filepath.Join(t.TempDir(), "timeout-starts.log")
		release := filepath.Join(t.TempDir(), "release")
		slowSpec := mockSpec(t, "sf-timeout", ScopeShared, "normal",
			"--starts-file", timeoutStarts,
			"--start-after", release,
		)

		shortCtx, cancelShort := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancelShort()

		c1Err := make(chan error, 1)
		go func() {
			_, err := p.Acquire(shortCtx, "s-short", "", slowSpec)
			c1Err <- err
		}()

		require.Eventually(t, func() bool {
			p.mu.Lock()
			_, inFlight := p.starting["sf-timeout"]
			p.mu.Unlock()
			return inFlight
		}, 2*time.Second, 5*time.Millisecond)

		c2Up := make(chan *Upstream, 1)
		c2Err := make(chan error, 1)
		go func() {
			u, err := p.Acquire(context.Background(), "s-long", "", slowSpec)
			c2Up <- u
			c2Err <- err
		}()

		require.ErrorIs(t, <-c1Err, context.DeadlineExceeded)
		require.NoError(t, os.WriteFile(release, nil, 0o600))
		require.NoError(t, <-c2Err)
		u := <-c2Up
		require.NotNil(t, u)
		assert.True(t, u.Healthy())

		data, readErr := os.ReadFile(timeoutStarts)
		require.NoError(t, readErr)
		startedLines := strings.Split(strings.TrimSpace(string(data)), "\n")
		assert.Len(t, startedLines, 1, "shared start should complete once without restarting")
	})
}

func TestPoolSharedSpecChangeReplacesStale(t *testing.T) {
	t.Run("replaces running shared upstream when spec changes", func(t *testing.T) {
		p := newTestPool(t, Options{})
		ctx := context.Background()

		spec1 := mockSpec(t, "shared-spec", ScopeShared, "normal")
		spec1.MaxInflight = 2
		u1, err := p.Acquire(ctx, "s1", "", spec1)
		require.NoError(t, err)
		res1, err := u1.CallTool(ctx, "echo_info", nil)
		require.NoError(t, err)
		pid1 := decodeTextJSON[echoInfoPayload](t, res1).PID

		spec2 := mockSpec(t, "shared-spec", ScopeShared, "normal")
		spec2.MaxInflight = 4
		u2, err := p.Acquire(ctx, "s2", "", spec2)
		require.NoError(t, err)
		res2, err := u2.CallTool(ctx, "echo_info", nil)
		require.NoError(t, err)
		pid2 := decodeTextJSON[echoInfoPayload](t, res2).PID

		assert.NotSame(t, u1, u2)
		assert.False(t, u1.Healthy())
		assert.True(t, u2.Healthy())
		assert.True(t, u2.SpecEqual(spec2))
		assert.NotEqual(t, pid1, pid2)
		assert.True(t, testutil.ProcessGone(pid1))
	})

	t.Run("concurrent acquire with differing spec waits and replaces in-flight start", func(t *testing.T) {
		p := newTestPool(t, Options{})
		ctx := context.Background()

		release := filepath.Join(t.TempDir(), "release")
		spec1 := mockSpec(t, "spec-race", ScopeShared, "normal", "--start-after", release)
		spec1.MaxInflight = 2
		spec2 := mockSpec(t, "spec-race", ScopeShared, "normal")
		spec2.MaxInflight = 5

		u1Ch := make(chan *Upstream, 1)
		err1Ch := make(chan error, 1)
		go func() {
			u, err := p.Acquire(ctx, "s1", "", spec1)
			u1Ch <- u
			err1Ch <- err
		}()

		require.Eventually(t, func() bool {
			p.mu.Lock()
			_, inFlight := p.starting["spec-race"]
			p.mu.Unlock()
			return inFlight
		}, 2*time.Second, 5*time.Millisecond)

		// Long enough for the second caller to find the start still pending.
		time.AfterFunc(100*time.Millisecond, func() { _ = os.WriteFile(release, nil, 0o600) })
		u2, err := p.Acquire(ctx, "s2", "", spec2)
		require.NoError(t, err)
		require.NoError(t, <-err1Ch)
		u1 := <-u1Ch

		assert.NotSame(t, u1, u2)
		assert.False(t, u1.Healthy())
		assert.True(t, u2.Healthy())
		assert.True(t, u2.SpecEqual(spec2))
	})
}

func TestPoolSessionIsolationCwdAndEnv(t *testing.T) {
	t.Setenv("ALLOWED_VAR", "allowed-value")
	t.Setenv("UNLISTED_SECRET", "top-secret-value")

	// Before the pool, so cleanup stops the servers before removing their folders.
	dir1 := t.TempDir()
	dir2 := t.TempDir()
	p := newTestPool(t, Options{})

	spec := mockSpec(t, "sess-srv", ScopeSession, "normal")
	spec.Env = []string{"ALLOWED_VAR"}

	ctx := context.Background()
	u1, err := p.Acquire(ctx, "sess-a", dir1, spec)
	require.NoError(t, err)
	u1Again, err := p.Acquire(ctx, "sess-a", dir1, spec)
	require.NoError(t, err)
	assert.Same(t, u1, u1Again)

	u2, err := p.Acquire(ctx, "sess-b", dir2, spec)
	require.NoError(t, err)
	assert.NotSame(t, u1, u2)

	res1, err := u1.CallTool(ctx, "echo_info", nil)
	require.NoError(t, err)
	res2, err := u2.CallTool(ctx, "echo_info", nil)
	require.NoError(t, err)

	info1 := decodeTextJSON[echoInfoPayload](t, res1)
	info2 := decodeTextJSON[echoInfoPayload](t, res2)

	assert.NotEqual(t, info1.PID, info2.PID)

	wantDir1, err := filepath.EvalSymlinks(dir1)
	require.NoError(t, err)
	gotDir1, err := filepath.EvalSymlinks(info1.Cwd)
	require.NoError(t, err)
	assert.Equal(t, wantDir1, gotDir1)

	wantDir2, err := filepath.EvalSymlinks(dir2)
	require.NoError(t, err)
	gotDir2, err := filepath.EvalSymlinks(info2.Cwd)
	require.NoError(t, err)
	assert.Equal(t, wantDir2, gotDir2)

	assert.Equal(t, "allowed-value", info1.Env["ALLOWED_VAR"])
	_, hasSecret := info1.Env["UNLISTED_SECRET"]
	assert.False(t, hasSecret, "unlisted host secret must never leak to session upstream")
}

func TestPoolCallToolArgsNormalization(t *testing.T) {
	p := newTestPool(t, Options{})
	spec := mockSpec(t, "args-srv", ScopeShared, "normal")

	u, err := p.Acquire(context.Background(), "s1", "", spec)
	require.NoError(t, err)

	tests := []struct {
		name     string
		rawArgs  json.RawMessage
		wantJSON string
	}{
		{name: "typed nil raw message", rawArgs: nil, wantJSON: "{}"},
		{name: "empty raw message", rawArgs: json.RawMessage{}, wantJSON: "{}"},
		{name: "whitespace only", rawArgs: json.RawMessage("  \t\n "), wantJSON: "{}"},
		{name: "literal null", rawArgs: json.RawMessage("null"), wantJSON: "{}"},
		{name: "padded null", rawArgs: json.RawMessage("  null \n"), wantJSON: "{}"},
		{name: "valid object", rawArgs: json.RawMessage(`{"hello":"world"}`), wantJSON: `{"hello":"world"}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := u.CallTool(context.Background(), "echo_info", tc.rawArgs)
			require.NoError(t, err)
			info := decodeTextJSON[echoInfoPayload](t, res)
			assert.NotEqual(t, "null", strings.TrimSpace(info.RawArgs))
			assert.JSONEq(t, tc.wantJSON, info.RawArgs)
		})
	}
}

func TestPoolConcurrencySemaphoreAndCancellation(t *testing.T) {
	p := newTestPool(t, Options{})
	spec := mockSpec(t, "slow-srv", ScopeShared, "slow")
	spec.MaxInflight = 2

	u, err := p.Acquire(context.Background(), "s1", "", spec)
	require.NoError(t, err)

	// Pre-cancelled context fails immediately.
	cancelledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	_, err = u.CallTool(cancelledCtx, "sleep", json.RawMessage(`{"ms":50}`))
	require.ErrorIs(t, err, context.Canceled)

	// Launch 2 parallel calls occupying both semaphore slots until the test
	// releases them.
	release := filepath.Join(t.TempDir(), "release")
	held, err := json.Marshal(map[string]string{"until": release})
	require.NoError(t, err)
	var wg sync.WaitGroup
	slowRes := make([]*mcp.CallToolResult, 2)
	slowErr := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			slowRes[idx], slowErr[idx] = u.CallTool(context.Background(), "sleep", held)
		}(i)
	}

	// Wait until both calls are in the server at once: calls that queued behind
	// each other would not get there.
	require.Eventually(t, func() bool {
		data, readErr := os.ReadFile(release + ".entered")
		return readErr == nil && strings.Count(string(data), "\n") == 2
	}, 2*time.Second, 10*time.Millisecond)
	assert.Equal(t, 2, u.Inflight())

	statuses := p.Status()
	require.Len(t, statuses, 1)
	assert.Equal(t, 2, statuses[0].Inflight)
	assert.Equal(t, 1, statuses[0].ToolCount)

	// Caller 3 times out waiting on the full semaphore.
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelWait()
	_, err = u.CallTool(waitCtx, "sleep", json.RawMessage(`{"ms":10}`))
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Caller 4 waits for a slot to free and succeeds once one completes.
	queuedDone := make(chan error, 1)
	go func() {
		_, callErr := u.CallTool(context.Background(), "sleep", json.RawMessage(`{"ms":20}`))
		queuedDone <- callErr
	}()

	// Long enough for the fourth caller to find both slots taken.
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, os.WriteFile(release, nil, 0o600))
	wg.Wait()
	for i := range 2 {
		require.NoError(t, slowErr[i])
	}
	p0 := decodeTextJSON[slowCallPayload](t, slowRes[0])
	p1 := decodeTextJSON[slowCallPayload](t, slowRes[1])
	assert.Equal(t, int64(2), max(p0.MaxConcurrent, p1.MaxConcurrent), "2 calls should execute in parallel")

	require.NoError(t, <-queuedDone)
	assert.Equal(t, 0, u.Inflight())
}

func TestPoolLegacyProtocolFallbackAndFailureCases(t *testing.T) {
	t.Run("legacy server falls back to 2025-11-25", func(t *testing.T) {
		var logBuf syncBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		p := newTestPool(t, Options{Logger: logger})

		u, err := p.Acquire(context.Background(), "s1", "", mockSpec(t, "legacy-srv", ScopeShared, "legacy"))
		require.NoError(t, err)
		assert.True(t, u.Healthy())

		res, err := u.CallTool(context.Background(), "echo_info", nil)
		require.NoError(t, err)
		info := decodeTextJSON[echoInfoPayload](t, res)
		assert.Equal(t, LegacyProtocolVersion, info.ProtocolVersion)
		assert.Contains(t, logBuf.String(), `func=pool.connectUpstream`)
	})

	t.Run("nonexistent binary fails fast without legacy retry", func(t *testing.T) {
		var logBuf syncBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		p := newTestPool(t, Options{Logger: logger})

		spec := UpstreamSpec{
			Name:    "missing-bin",
			Command: filepath.Join(t.TempDir(), "does-not-exist"),
			Scope:   ScopeShared,
		}
		_, err := p.Acquire(context.Background(), "s1", "", spec)
		require.Error(t, err)
		assert.NotContains(t, logBuf.String(), "retrying with legacy protocol version")
	})

	t.Run("handshake failure on both attempts returns stderr tail", func(t *testing.T) {
		p := newTestPool(t, Options{})
		_, err := p.Acquire(context.Background(), "s1", "", mockSpec(t, "broken", ScopeShared, "fail-handshake"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "fatal handshake failure")
	})

	t.Run("connect timeout does not retry", func(t *testing.T) {
		var logBuf syncBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		p := newTestPool(t, Options{
			Logger:            logger,
			ConnectTimeout:    150 * time.Millisecond,
			TerminateDuration: 100 * time.Millisecond,
		})
		_, err := p.Acquire(context.Background(), "s1", "", mockSpec(t, "hang-hs", ScopeShared, "hang-handshake"))
		require.Error(t, err)
		assert.NotContains(t, logBuf.String(), "retrying with legacy protocol version")
	})
}

// untilEnded is the --start-delay-ms of a server whose start the test ends
// itself. A short delay would let the start finish before a test that a busy
// machine holds up has seen it pending.
const untilEnded = "60000"

// cancelledWithin tells a cancelled start from one that the connect limit gave
// up on, which looks the same otherwise. A test that uses it sets that limit to
// a minute, so that a test held up before the cancel cannot mistake the two.
const cancelledWithin = 4 * time.Second

func TestPoolGrandchildTeardownAndReleaseSession(t *testing.T) {
	p := newTestPool(t, Options{ConnectTimeout: time.Minute, TerminateDuration: 150 * time.Millisecond})
	ctx := context.Background()

	// Empty or unknown ReleaseSession is a no-op.
	require.NoError(t, p.ReleaseSession(ctx, ""))
	require.NoError(t, p.ReleaseSession(ctx, "unknown-session"))

	sharedUp, err := p.Acquire(ctx, "sess-1", "", mockSpec(t, "shared-keep", ScopeShared, "normal"))
	require.NoError(t, err)

	tests := []struct {
		name      string
		sessionID string
		extraArgs []string
	}{
		{name: "detached stdout grandchild", sessionID: "sess-gc-1"},
		{name: "inherited stdout grandchild", sessionID: "sess-gc-2", extraArgs: []string{"--inherit-stdout"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sessUp, err := p.Acquire(ctx, tc.sessionID, t.TempDir(), mockSpec(t, "gc-srv", ScopeSession, "grandchild", tc.extraArgs...))
			require.NoError(t, err)

			res, err := sessUp.CallTool(ctx, "grandchild_pid", nil)
			require.NoError(t, err)
			info := decodeTextJSON[grandchildPayload](t, res)
			require.Positive(t, info.GrandchildPID)
			t.Cleanup(func() {
				testutil.KillProcess(info.GrandchildPID)
			})
			require.True(t, testutil.ProcessAlive(info.GrandchildPID), "grandchild should be alive before release")

			require.NoError(t, p.ReleaseSession(ctx, tc.sessionID))
			assert.False(t, sessUp.Healthy())
			assert.True(t, testutil.ProcessGone(info.GrandchildPID), "grandchild must be dead after ReleaseSession")
		})
	}

	// Shared upstream must remain alive and responsive after session releases.
	assert.True(t, sharedUp.Healthy())
	_, err = sharedUp.CallTool(ctx, "echo_info", nil)
	require.NoError(t, err)

	t.Run("release session racing with in-flight acquire leaks nothing", func(t *testing.T) {
		startsFile := filepath.Join(t.TempDir(), "sess-race-starts.log")
		slowSpec := mockSpec(t, "sess-inflight-srv", ScopeSession, "normal",
			"--starts-file", startsFile,
			"--start-delay-ms", untilEnded,
		)

		acqErrCh := make(chan error, 1)
		go func() {
			_, acqErr := p.Acquire(ctx, "sess-race", t.TempDir(), slowSpec)
			acqErrCh <- acqErr
		}()

		var spawnedPID int
		require.Eventually(t, func() bool {
			p.mu.Lock()
			inFlight := len(p.sessionStarts["sess-race"]) > 0
			p.mu.Unlock()
			if !inFlight {
				return false
			}
			data, readErr := os.ReadFile(startsFile)
			if readErr != nil || strings.TrimSpace(string(data)) == "" {
				return false
			}
			pid, convErr := strconv.Atoi(strings.TrimSpace(string(data)))
			if convErr != nil || pid <= 0 {
				return false
			}
			spawnedPID = pid
			return true
		}, 2*time.Second, 5*time.Millisecond)
		t.Cleanup(func() {
			testutil.KillProcess(spawnedPID)
		})

		cancelledAt := time.Now()
		require.NoError(t, p.ReleaseSession(ctx, "sess-race"))
		assert.Less(t, time.Since(cancelledAt), cancelledWithin, "the start was not cancelled")
		require.ErrorIs(t, <-acqErrCh, ErrUpstreamClosed)

		p.mu.Lock()
		_, hasSession := p.sessions["sess-race"]
		_, hasStarts := p.sessionStarts["sess-race"]
		p.mu.Unlock()
		assert.False(t, hasSession)
		assert.False(t, hasStarts)
		for _, st := range p.Status() {
			assert.NotEqual(t, "sess-inflight-srv", st.Name)
		}
		assert.True(t, testutil.ProcessGone(spawnedPID))
	})
}

func TestPoolEvictShared(t *testing.T) {
	p := newTestPool(t, Options{ConnectTimeout: time.Minute})
	ctx := context.Background()

	// Evicting a non-existent shared server is a no-op.
	require.NoError(t, p.EvictShared(ctx, "does-not-exist"))

	spec := mockSpec(t, "evict-me", ScopeShared, "normal")
	u1, err := p.Acquire(ctx, "s1", "", spec)
	require.NoError(t, err)
	res1, err := u1.CallTool(ctx, "echo_info", nil)
	require.NoError(t, err)
	pid1 := decodeTextJSON[echoInfoPayload](t, res1).PID

	require.NoError(t, p.EvictShared(ctx, "evict-me"))
	assert.False(t, u1.Healthy())
	require.True(t, testutil.ProcessGone(pid1))

	u2, err := p.Acquire(ctx, "s1", "", spec)
	require.NoError(t, err)
	assert.NotSame(t, u1, u2)
	res2, err := u2.CallTool(ctx, "echo_info", nil)
	require.NoError(t, err)
	pid2 := decodeTextJSON[echoInfoPayload](t, res2).PID
	assert.NotEqual(t, pid1, pid2)

	t.Run("evict cancels in-flight shared start and awaits teardown", func(t *testing.T) {
		startsFile := filepath.Join(t.TempDir(), "evict-starts.log")
		slowStartSpec := mockSpec(t, "evict-inflight", ScopeShared, "normal",
			"--starts-file", startsFile,
			"--start-delay-ms", untilEnded,
		)

		errCh1 := make(chan error, 1)
		go func() {
			_, acqErr := p.Acquire(ctx, "s1", "", slowStartSpec)
			errCh1 <- acqErr
		}()

		var spawnedPID int
		require.Eventually(t, func() bool {
			p.mu.Lock()
			_, inFlight := p.starting["evict-inflight"]
			p.mu.Unlock()
			if !inFlight {
				return false
			}
			data, readErr := os.ReadFile(startsFile)
			if readErr != nil || strings.TrimSpace(string(data)) == "" {
				return false
			}
			pid, convErr := strconv.Atoi(strings.TrimSpace(string(data)))
			if convErr != nil || pid <= 0 {
				return false
			}
			spawnedPID = pid
			return true
		}, 2*time.Second, 5*time.Millisecond)
		t.Cleanup(func() {
			testutil.KillProcess(spawnedPID)
		})

		// Second waiter joins the same in-flight start and must also get ErrUpstreamClosed without respawning.
		errCh2 := make(chan error, 1)
		go func() {
			_, acqErr := p.Acquire(ctx, "s2", "", slowStartSpec)
			errCh2 <- acqErr
		}()
		time.Sleep(25 * time.Millisecond)

		cancelledAt := time.Now()
		require.NoError(t, p.EvictShared(ctx, "evict-inflight"))
		assert.Less(t, time.Since(cancelledAt), cancelledWithin, "the start was not cancelled")

		// EvictShared must wait for teardown completion before returning.
		p.mu.Lock()
		_, stillStarting := p.starting["evict-inflight"]
		_, stillShared := p.shared["evict-inflight"]
		p.mu.Unlock()
		assert.False(t, stillStarting)
		assert.False(t, stillShared)

		require.ErrorIs(t, <-errCh1, ErrUpstreamClosed)
		require.ErrorIs(t, <-errCh2, ErrUpstreamClosed)

		data, readErr := os.ReadFile(startsFile)
		require.NoError(t, readErr)
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		assert.Len(t, lines, 1, "waiters must not respawn evicted shared server")
		assert.True(t, testutil.ProcessGone(spawnedPID))
	})
}

func waitForPendingSharedPID(t *testing.T, p *Pool, serverName, startsFile string) (int, <-chan struct{}) {
	t.Helper()
	var (
		spawnedPID int
		pendDone   <-chan struct{}
	)
	require.Eventually(t, func() bool {
		p.mu.Lock()
		pend := p.starting[serverName]
		if pend != nil {
			pendDone = pend.done
		}
		p.mu.Unlock()
		if pend == nil {
			return false
		}
		data, readErr := os.ReadFile(startsFile)
		if readErr != nil || strings.TrimSpace(string(data)) == "" {
			return false
		}
		pid, convErr := strconv.Atoi(strings.TrimSpace(string(data)))
		if convErr != nil || pid <= 0 {
			return false
		}
		spawnedPID = pid
		return true
	}, 2*time.Second, 5*time.Millisecond)
	t.Cleanup(func() {
		testutil.KillProcess(spawnedPID)
	})
	return spawnedPID, pendDone
}

func TestPoolEvictSharedIfSpec(t *testing.T) {
	ctx := context.Background()

	t.Run("unknown server is no-op", func(t *testing.T) {
		p := newTestPool(t, Options{})
		spec := mockSpec(t, "does-not-exist", ScopeShared, "normal")
		assert.NoError(t, p.EvictSharedIfSpec(ctx, "does-not-exist", spec))
	})

	t.Run("running shared upstream", func(t *testing.T) {
		exact := mockSpec(t, "srv-exact", ScopeShared, "normal")
		exact.MaxInflight = 2

		normRun := mockSpec(t, "srv-norm", ScopeShared, "normal")
		normRun.MaxInflight = DefaultMaxInflight
		normOld := normRun
		normOld.MaxInflight = 0

		diffInflightRun := mockSpec(t, "srv-diff-inflight", ScopeShared, "normal")
		diffInflightRun.MaxInflight = 4
		diffInflightOld := diffInflightRun
		diffInflightOld.MaxInflight = 2

		diffCmdRun := mockSpec(t, "srv-diff-cmd", ScopeShared, "normal")
		diffCmdOld := diffCmdRun
		diffCmdOld.Command = "/bin/echo"

		tests := []struct {
			name        string
			runningSpec UpstreamSpec
			oldSpec     UpstreamSpec
			wantEvicted bool
		}{
			{
				name:        "evicts when spec matches exactly",
				runningSpec: exact,
				oldSpec:     exact,
				wantEvicted: true,
			},
			{
				name:        "evicts when oldSpec matches after normalization",
				runningSpec: normRun,
				oldSpec:     normOld,
				wantEvicted: true,
			},
			{
				name:        "skips when running spec has different MaxInflight",
				runningSpec: diffInflightRun,
				oldSpec:     diffInflightOld,
				wantEvicted: false,
			},
			{
				name:        "skips when running spec has different Args",
				runningSpec: mockSpec(t, "srv-diff-args", ScopeShared, "normal", "--start-delay-ms", "1"),
				oldSpec:     mockSpec(t, "srv-diff-args", ScopeShared, "normal"),
				wantEvicted: false,
			},
			{
				name:        "skips when running spec has different Command",
				runningSpec: diffCmdRun,
				oldSpec:     diffCmdOld,
				wantEvicted: false,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				p := newTestPool(t, Options{})

				u, err := p.Acquire(ctx, "s1", "", tc.runningSpec)
				require.NoError(t, err)
				res, err := u.CallTool(ctx, "echo_info", nil)
				require.NoError(t, err)
				pidBefore := decodeTextJSON[echoInfoPayload](t, res).PID

				require.NoError(t, p.EvictSharedIfSpec(ctx, tc.runningSpec.Name, tc.oldSpec))

				if tc.wantEvicted {
					assert.False(t, u.Healthy())
					require.True(t, testutil.ProcessGone(pidBefore))
					p.mu.Lock()
					_, present := p.shared[tc.runningSpec.Name]
					p.mu.Unlock()
					assert.False(t, present)
					return
				}

				assert.True(t, u.Healthy())
				uAgain, err := p.Acquire(ctx, "s2", "", tc.runningSpec)
				require.NoError(t, err)
				assert.Same(t, u, uAgain)

				resAfter, err := uAgain.CallTool(ctx, "echo_info", nil)
				require.NoError(t, err)
				assert.Equal(t, pidBefore, decodeTextJSON[echoInfoPayload](t, resAfter).PID)
			})
		}
	})

	t.Run("pending shared start matching oldSpec is canceled and awaited", func(t *testing.T) {
		p := newTestPool(t, Options{ConnectTimeout: time.Minute})
		startsFile := filepath.Join(t.TempDir(), "pend-v1-starts.log")
		v1 := mockSpec(t, "srv-pend-v1", ScopeShared, "normal",
			"--starts-file", startsFile,
			"--start-delay-ms", untilEnded,
		)
		v1.MaxInflight = 2

		acqErrCh := make(chan error, 1)
		go func() {
			_, acqErr := p.Acquire(ctx, "s1", "", v1)
			acqErrCh <- acqErr
		}()

		spawnedPID, _ := waitForPendingSharedPID(t, p, "srv-pend-v1", startsFile)

		cancelledAt := time.Now()
		require.NoError(t, p.EvictSharedIfSpec(ctx, "srv-pend-v1", v1))
		assert.Less(t, time.Since(cancelledAt), cancelledWithin, "the start was not cancelled")

		p.mu.Lock()
		_, stillStarting := p.starting["srv-pend-v1"]
		_, stillShared := p.shared["srv-pend-v1"]
		p.mu.Unlock()
		assert.False(t, stillStarting)
		assert.False(t, stillShared)
		require.ErrorIs(t, <-acqErrCh, ErrUpstreamClosed)
		assert.True(t, testutil.ProcessGone(spawnedPID))
	})

	t.Run("pending shared start with different spec is left uninterrupted", func(t *testing.T) {
		p := newTestPool(t, Options{})
		startsFile := filepath.Join(t.TempDir(), "pend-v2-starts.log")
		release := filepath.Join(t.TempDir(), "release")
		v2 := mockSpec(t, "srv-pend-v2", ScopeShared, "normal",
			"--starts-file", startsFile,
			"--start-after", release,
		)
		v2.MaxInflight = 4

		v1 := v2
		v1.MaxInflight = 2

		u2Ch := make(chan *Upstream, 1)
		err2Ch := make(chan error, 1)
		go func() {
			u, acqErr := p.Acquire(ctx, "s1", "", v2)
			u2Ch <- u
			err2Ch <- acqErr
		}()

		waitForPendingSharedPID(t, p, "srv-pend-v2", startsFile)

		require.NoError(t, p.EvictSharedIfSpec(ctx, "srv-pend-v2", v1))
		require.NoError(t, os.WriteFile(release, nil, 0o600))

		require.NoError(t, <-err2Ch)
		u2 := <-u2Ch
		require.NotNil(t, u2)
		assert.True(t, u2.Healthy())
		assert.True(t, u2.SpecEqual(v2))

		res, err := u2.CallTool(ctx, "echo_info", nil)
		require.NoError(t, err)
		assert.Positive(t, decodeTextJSON[echoInfoPayload](t, res).PID)

		data, readErr := os.ReadFile(startsFile)
		require.NoError(t, readErr)
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		assert.Len(t, lines, 1, "v2 start must complete without restarting")
	})

	t.Run("canceled context during slow close returns context.Canceled", func(t *testing.T) {
		p := newTestPool(t, Options{})
		v1 := mockSpec(t, "srv-slow-close", ScopeShared, "normal")
		u := connectTestUpstream(t, v1)

		var releaseOnce sync.Once
		enteredKill := make(chan struct{})
		releaseKill := make(chan struct{})
		release := func() {
			releaseOnce.Do(func() {
				close(releaseKill)
			})
		}
		t.Cleanup(func() {
			release()
			if u.monDone != nil {
				<-u.monDone
			}
		})

		u.killGroupFn = func(pgid int, d time.Duration, l *slog.Logger) {
			close(enteredKill)
			<-releaseKill
			killProcessGroup(pgid, d, l)
		}
		u.startMonitor(p.onSharedExit)

		p.mu.Lock()
		p.shared[v1.Name] = u
		p.mu.Unlock()

		evictCtx, cancelEvict := context.WithCancel(ctx)
		defer cancelEvict()

		evictErrCh := make(chan error, 1)
		go func() {
			evictErrCh <- p.EvictSharedIfSpec(evictCtx, v1.Name, v1)
		}()

		select {
		case <-enteredKill:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for slow close to enter killGroupFn")
		}

		cancelEvict()
		require.ErrorIs(t, <-evictErrCh, context.Canceled)

		release()
		<-u.monDone
	})

	t.Run("canceled context while awaiting pending start returns context.Canceled", func(t *testing.T) {
		p := newTestPool(t, Options{})
		startsFile := filepath.Join(t.TempDir(), "pend-cancel-starts.log")
		v1 := mockSpec(t, "srv-pend-cancel", ScopeShared, "normal",
			"--starts-file", startsFile,
			"--start-delay-ms", untilEnded,
		)

		acqErrCh := make(chan error, 1)
		go func() {
			_, acqErr := p.Acquire(ctx, "s1", "", v1)
			acqErrCh <- acqErr
		}()

		_, pendDone := waitForPendingSharedPID(t, p, "srv-pend-cancel", startsFile)

		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()

		err := p.EvictSharedIfSpec(cancelCtx, "srv-pend-cancel", v1)
		require.ErrorIs(t, err, context.Canceled)

		<-pendDone
		assert.ErrorIs(t, <-acqErrCh, ErrUpstreamClosed)
	})
}

func TestPoolCrashNoRetryAndHealthyReplacement(t *testing.T) {
	p := newTestPool(t, Options{})
	ctx := context.Background()

	dir := t.TempDir()
	counterFile := filepath.Join(dir, "calls.log")
	crashOnceFile := filepath.Join(dir, "crashed.marker")

	spec := mockSpec(t, "crashy", ScopeShared, "crash",
		"--counter", counterFile,
		"--crash-once", crashOnceFile,
	)

	u1, err := p.Acquire(ctx, "s1", "", spec)
	require.NoError(t, err)

	_, err = u1.CallTool(ctx, "boom", nil)
	require.Error(t, err)

	// Verify CallTool never auto-retried after crash.
	raw, err := os.ReadFile(counterFile)
	require.NoError(t, err)
	calls := strings.Split(strings.TrimSpace(string(raw)), "\n")
	assert.Len(t, calls, 1, "crashed CallTool must NEVER auto-retry")

	assert.False(t, u1.Healthy())
	_, err = u1.CallTool(ctx, "boom", nil)
	require.ErrorIs(t, err, ErrUpstreamClosed)
	_, err = u1.RefreshTools(ctx)
	require.ErrorIs(t, err, ErrUpstreamClosed)

	// Next Acquire must spawn a fresh healthy replacement.
	u2, err := p.Acquire(ctx, "s1", "", spec)
	require.NoError(t, err)
	assert.NotSame(t, u1, u2)
	assert.True(t, u2.Healthy())

	res, err := u2.CallTool(ctx, "boom", nil)
	require.NoError(t, err)
	require.NotEmpty(t, res.Content)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok)
	assert.Equal(t, "recovered", tc.Text)

	t.Run("session upstream crash evicts session entry and recovers on re-acquire", func(t *testing.T) {
		sessDir := t.TempDir()
		sessCrashOnce := filepath.Join(sessDir, "sess-crashed.marker")
		sessSpec := mockSpec(t, "crashy-sess", ScopeSession, "crash", "--crash-once", sessCrashOnce)

		su1, err := p.Acquire(ctx, "sess-crash", sessDir, sessSpec)
		require.NoError(t, err)
		_, err = su1.CallTool(ctx, "boom", nil)
		require.Error(t, err)

		require.Eventually(t, func() bool {
			p.mu.Lock()
			_, stillPresent := p.sessions["sess-crash"]
			p.mu.Unlock()
			return !stillPresent
		}, 2*time.Second, 10*time.Millisecond)

		su2, err := p.Acquire(ctx, "sess-crash", sessDir, sessSpec)
		require.NoError(t, err)
		assert.NotSame(t, su1, su2)
		res, err := su2.CallTool(ctx, "boom", nil)
		require.NoError(t, err)
		require.NotEmpty(t, res.Content)
		// Stop the server now: its working directory is this subtest's folder.
		require.NoError(t, p.ReleaseSession(context.Background(), "sess-crash"))
	})
}

func TestPoolListToolsTimeoutAndNoToolsServer(t *testing.T) {
	t.Run("ListToolsTimeout cancels hanging tools/list and kills process group", func(t *testing.T) {
		p := newTestPool(t, Options{
			ListToolsTimeout:  150 * time.Millisecond,
			TerminateDuration: 150 * time.Millisecond,
		})
		pidFile := filepath.Join(t.TempDir(), "gc.pid")

		_, err := p.Acquire(context.Background(), "s1", "", mockSpec(t, "hang-tools", ScopeShared, "hang-tools", "--pid-file", pidFile))
		require.ErrorIs(t, err, context.DeadlineExceeded)

		raw, readErr := os.ReadFile(pidFile)
		require.NoError(t, readErr)
		gcPID, parseErr := strconv.Atoi(strings.TrimSpace(string(raw)))
		require.NoError(t, parseErr)
		t.Cleanup(func() {
			testutil.KillProcess(gcPID)
		})
		assert.True(t, testutil.ProcessGone(gcPID), "grandchild must be killed when ListToolsTimeout fires")
	})

	t.Run("server without tools capability acquires with empty tools", func(t *testing.T) {
		p := newTestPool(t, Options{})
		u, err := p.Acquire(context.Background(), "s1", "", mockSpec(t, "no-tools", ScopeShared, "no-tools"))
		require.NoError(t, err)
		assert.Empty(t, u.Tools())
	})
}

func TestPoolAcquireErrorsAndClose(t *testing.T) {
	// Verify New applies safe defaults when given zero Options.
	defaultPool := New(Options{})
	assert.Equal(t, defaultConnectTimeout, defaultPool.opts.connectTimeout)
	assert.Equal(t, defaultListToolsTimeout, defaultPool.opts.listToolsTimeout)
	assert.Equal(t, defaultTerminateDuration, defaultPool.opts.terminateDuration)
	require.NoError(t, defaultPool.Close(context.Background()))

	p := newTestPool(t, Options{})
	ctx := context.Background()

	assert.Empty(t, p.Status())

	tests := []struct {
		name      string
		sessionID string
		spec      UpstreamSpec
		wantErr   error
	}{
		{
			name:      "shared with env forbidden",
			sessionID: "s1",
			spec:      UpstreamSpec{Name: "sh", Command: "echo", Scope: ScopeShared, Env: []string{"TOKEN"}},
			wantErr:   ErrSharedEnvForbidden,
		},
		{
			name:      "invalid spec missing command",
			sessionID: "s1",
			spec:      UpstreamSpec{Name: "bad"},
			wantErr:   ErrInvalidSpec,
		},
		{
			name:      "empty sessionID for session scope",
			sessionID: "",
			spec:      UpstreamSpec{Name: "sess", Command: "echo", Scope: ScopeSession},
			wantErr:   ErrInvalidSpec,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := p.Acquire(ctx, tc.sessionID, "", tc.spec)
			assert.ErrorIs(t, err, tc.wantErr)
		})
	}

	uShared, err := p.Acquire(ctx, "s1", "", mockSpec(t, "b-shared", ScopeShared, "normal"))
	require.NoError(t, err)
	uSess, err := p.Acquire(ctx, "s1", t.TempDir(), mockSpec(t, "a-sess", ScopeSession, "normal"))
	require.NoError(t, err)

	// Verify deterministic sorting in Status.
	statuses := p.Status()
	require.Len(t, statuses, 2)
	assert.Equal(t, "a-sess", statuses[0].Name)
	assert.Equal(t, "b-shared", statuses[1].Name)

	// Close tears down both shared and session upstreams cleanly and is idempotent.
	require.NoError(t, p.Close(ctx))
	require.NoError(t, p.Close(ctx))
	assert.Empty(t, p.Status())
	assert.False(t, uShared.Healthy())
	assert.False(t, uSess.Healthy())

	// Acquire after Pool.Close fails with ErrPoolClosed.
	_, err = p.Acquire(ctx, "s1", "", mockSpec(t, "after-close", ScopeShared, "normal"))
	require.ErrorIs(t, err, ErrPoolClosed)
	_, err = p.Acquire(ctx, "s1", t.TempDir(), mockSpec(t, "after-close-s", ScopeSession, "normal"))
	require.ErrorIs(t, err, ErrPoolClosed)

	// CallTool and RefreshTools on closed upstream return ErrUpstreamClosed.
	_, err = uShared.CallTool(ctx, "echo_info", nil)
	require.ErrorIs(t, err, ErrUpstreamClosed)
	_, err = uShared.RefreshTools(ctx)
	require.ErrorIs(t, err, ErrUpstreamClosed)
}

// askedContext closes asked when its Done is first called. Acquire does that
// once it has the call, to make a start or to wait for one.
type askedContext struct {
	context.Context
	once  sync.Once
	asked chan struct{}
}

func (c *askedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.asked) })
	return c.Context.Done()
}

type acquireResult struct {
	u   *Upstream
	err error
}

// acquiring calls Acquire in the background, and returns once the pool has the
// call.
func acquiring(ctx context.Context, t *testing.T, p *Pool, sessionID string, spec UpstreamSpec) <-chan acquireResult {
	t.Helper()
	asked := &askedContext{Context: ctx, asked: make(chan struct{})}
	out := make(chan acquireResult, 1)
	go func() {
		u, err := p.Acquire(asked, sessionID, "", spec)
		out <- acquireResult{u, err}
	}()
	within(t, asked.asked, "the call to reach the pool")
	return out
}

// startsUnderWay counts the starts the pool holds for session "s".
func startsUnderWay(p *Pool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.sessionStarts["s"])
}

// heldServer is a server whose every start the test answers: each sends a
// channel on starts, and true on it lets that start work.
func heldServer(t *testing.T) (spec UpstreamSpec, starts <-chan chan<- bool) {
	t.Helper()
	reached := make(chan chan<- bool, 8)
	over := make(chan struct{})
	server := newTestHTTPMCPServer(nil)
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	s := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"tools/list"`)) {
			works := make(chan bool, 1)
			reached <- works
			select {
			case ok := <-works:
				if !ok {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
			case <-r.Context().Done():
				return
			case <-over:
				return
			}
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { close(over) })
	return UpstreamSpec{Name: "held", Transport: TransportHTTP, URL: s.URL, Scope: ScopeSession}, reached
}

func TestCallsOfASessionThatArriveWhileItsServerStartsShareThatStart(t *testing.T) {
	ctx := context.Background()

	t.Run("they get its connection", func(t *testing.T) {
		spec, starts := heldServer(t)
		p := newTestPool(t, Options{})
		first := acquiring(ctx, t, p, "s", spec)
		start := within(t, starts, "the server to be asked")
		second := acquiring(ctx, t, p, "s", spec)
		assert.Equal(t, 1, startsUnderWay(p))
		start <- true

		a, b := within(t, first, "the first call"), within(t, second, "the second call")
		require.NoError(t, a.err)
		require.NoError(t, b.err)
		assert.Same(t, a.u, b.u)
		assert.Empty(t, starts)
		assert.Zero(t, startsUnderWay(p))
	})

	t.Run("they get its failure, and a later call starts the server again", func(t *testing.T) {
		spec, starts := heldServer(t)
		p := newTestPool(t, Options{})
		first := acquiring(ctx, t, p, "s", spec)
		start := within(t, starts, "the server to be asked")
		second := acquiring(ctx, t, p, "s", spec)
		start <- false

		a, b := within(t, first, "the first call"), within(t, second, "the second call")
		require.Error(t, a.err)
		require.ErrorIs(t, b.err, a.err)
		assert.Empty(t, starts)

		later := acquiring(ctx, t, p, "s", spec)
		within(t, starts, "the server to be asked again") <- true
		require.NoError(t, within(t, later, "the later call").err)
	})

	t.Run("one that gives up returns at once", func(t *testing.T) {
		spec, starts := heldServer(t)
		p := newTestPool(t, Options{})
		first := acquiring(ctx, t, p, "s", spec)
		start := within(t, starts, "the server to be asked")
		waiting, giveUp := context.WithCancel(ctx)
		defer giveUp()
		second := acquiring(waiting, t, p, "s", spec)
		giveUp()
		require.ErrorIs(t, within(t, second, "the call that gave up").err, context.Canceled)

		start <- true
		require.NoError(t, within(t, first, "the first call").err)
		assert.Zero(t, startsUnderWay(p))
	})

	t.Run("it goes on for them when the call that made it gives up", func(t *testing.T) {
		spec, starts := heldServer(t)
		p := newTestPool(t, Options{})
		began, giveUp := context.WithCancel(ctx)
		defer giveUp()
		first := acquiring(began, t, p, "s", spec)
		start := within(t, starts, "the server to be asked")
		second := acquiring(ctx, t, p, "s", spec)
		third := acquiring(ctx, t, p, "s", spec)
		giveUp()
		require.ErrorIs(t, within(t, first, "the call that gave up").err, context.Canceled)

		start <- true
		a, b := within(t, second, "the second call"), within(t, third, "the third call")
		require.NoError(t, a.err)
		require.NoError(t, b.err)
		assert.Same(t, a.u, b.u)
		assert.Empty(t, starts)
		assert.Zero(t, startsUnderWay(p))
	})

	t.Run("other settings and other sessions start their own", func(t *testing.T) {
		spec, starts := heldServer(t)
		p := newTestPool(t, Options{})
		changed := spec
		changed.MaxInflight = 3

		first := acquiring(ctx, t, p, "s", spec)
		one := within(t, starts, "a start")
		second := acquiring(ctx, t, p, "s", changed)
		two := within(t, starts, "a start under the new settings")
		third := acquiring(ctx, t, p, "other", spec)
		three := within(t, starts, "a start for the other session")
		one <- true
		two <- true
		three <- true
		for _, call := range []<-chan acquireResult{first, second, third} {
			require.NoError(t, within(t, call, "a connection").err)
		}
	})

	for name, joins := range map[string]bool{"the start": false, "a call that joins the start": true} {
		t.Run(name+" closes the connection made under other settings", func(t *testing.T) {
			spec, starts := heldServer(t)
			p := newTestPool(t, Options{})
			changed := spec
			changed.MaxInflight = 3
			first := acquiring(ctx, t, p, "s", spec)
			one := within(t, starts, "a start")
			calls := []<-chan acquireResult{acquiring(ctx, t, p, "s", changed)}
			two := within(t, starts, "a start under the new settings")
			one <- true
			old := within(t, first, "the first connection")
			require.NoError(t, old.err)
			if joins {
				calls = append(calls, acquiring(ctx, t, p, "s", changed))
			}
			two <- true
			for _, call := range calls {
				require.NoError(t, within(t, call, "a connection").err)
			}
			assert.Eventually(t, old.u.closed.Load, 5*time.Second, 5*time.Millisecond)
		})
	}

	t.Run("a start that panics answers them", func(t *testing.T) {
		reached, fail := make(chan struct{}), make(chan struct{})
		var panicked atomic.Bool
		p := newTestPool(t, Options{})
		p.SetSessionBridge("s", &SessionBridge{CapabilitiesForServer: func(string) *mcp.ClientCapabilities {
			if panicked.CompareAndSwap(false, true) {
				close(reached)
				<-fail
				panic("a callback of the program")
			}
			return &mcp.ClientCapabilities{}
		}})
		spec := mockSpec(t, "srv", ScopeSession, "normal")
		first := acquiring(ctx, t, p, "s", spec)
		within(t, reached, "the start to begin")
		second := acquiring(ctx, t, p, "s", spec)
		close(fail)

		require.ErrorIs(t, within(t, first, "the first call").err, errPanicked)
		require.ErrorIs(t, within(t, second, "the second call").err, errPanicked)
		acquireWithin(t, p, spec)
	})
}

func TestNoProcessIsLeftWhenTheCallsThatShareAStartEnd(t *testing.T) {
	tests := []struct {
		name string
		end  func(p *Pool, giveUp context.CancelFunc) error
		want error
	}{
		{
			name: "all of them give up",
			end:  func(_ *Pool, giveUp context.CancelFunc) error { giveUp(); return nil },
			want: context.Canceled,
		},
		{
			name: "the session is released",
			end: func(p *Pool, _ context.CancelFunc) error {
				return p.ReleaseSession(context.Background(), "s")
			},
			want: ErrUpstreamClosed,
		},
		{
			name: "the pool closes",
			end:  func(p *Pool, _ context.CancelFunc) error { return p.Close(context.Background()) },
			want: ErrPoolClosed,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPool(t, Options{ConnectTimeout: time.Minute})
			startsFile := filepath.Join(t.TempDir(), "starts")
			spec := mockSpec(t, "slow", ScopeSession, "normal", "--starts-file", startsFile, "--start-delay-ms", untilEnded)
			ctx, giveUp := context.WithCancel(context.Background())
			defer giveUp()
			calls := []<-chan acquireResult{acquiring(ctx, t, p, "s", spec), acquiring(ctx, t, p, "s", spec)}
			var pids []string
			require.Eventually(t, func() bool {
				data, err := os.ReadFile(startsFile)
				pids = strings.Fields(string(data))
				return err == nil && len(pids) > 0
			}, 5*time.Second, 5*time.Millisecond)

			ended := make(chan error, 1)
			go func() { ended <- tc.end(p, giveUp) }()
			require.NoError(t, within(t, ended, "the start to be ended"))
			for _, call := range calls {
				require.ErrorIs(t, within(t, call, "a call to end").err, tc.want)
			}
			data, err := os.ReadFile(startsFile)
			require.NoError(t, err)
			require.Len(t, strings.Fields(string(data)), 1, "processes started")
			pid, err := strconv.Atoi(pids[0])
			require.NoError(t, err)
			assert.True(t, testutil.ProcessGone(pid))
			assert.Zero(t, startsUnderWay(p))
		})
	}
}

// A start lasts until what it closes is closed. A call that comes then has nothing
// to wait for if the start was released, or has its connection already.
func TestACallDoesNotWaitForAStartThatHasNothingForIt(t *testing.T) {
	for name, end := range map[string]func(p *Pool, ps *pendingSessionStart){
		"released":  func(p *Pool, _ *pendingSessionStart) { p.detachSessionLocked("s") },
		"connected": func(_ *Pool, ps *pendingSessionStart) { ps.u = &Upstream{} },
	} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{})
			spec := mockSpec(t, "srv", ScopeSession, "normal")
			ps := &pendingSessionStart{spec: spec.Normalized(), done: make(chan struct{}), cancel: func() {}, waiting: 1}
			p.mu.Lock()
			p.sessionStarts["s"] = map[*pendingSessionStart]struct{}{ps: {}}
			end(p, ps)
			p.mu.Unlock()

			acquireWithin(t, p, spec)
		})
	}
}

// A call that comes as the last of the others gives up starts the server itself,
// unless the session has ended since: then nothing may run for it.
func TestACallThatComesAsAStartIsGivenUp(t *testing.T) {
	for name, released := range map[string]bool{"the session is open": false, "the session has ended": true} {
		t.Run(name, func(t *testing.T) {
			p := newTestPool(t, Options{})
			spec := mockSpec(t, "srv", ScopeSession, "normal")
			ps := &pendingSessionStart{spec: spec.Normalized(), done: make(chan struct{}), cancel: func() {}, givenUp: true}
			p.mu.Lock()
			p.sessionStarts["s"] = map[*pendingSessionStart]struct{}{ps: {}}
			p.mu.Unlock()
			came := acquiring(context.Background(), t, p, "s", spec)
			require.Eventually(t, func() bool {
				p.mu.Lock()
				defer p.mu.Unlock()
				return ps.waiting == 1
			}, 5*time.Second, time.Millisecond)
			if released {
				p.mu.Lock()
				p.detachSessionLocked("s")
				p.mu.Unlock()
			}

			p.finishSessionStart("s", ps, nil, context.Canceled)

			got := within(t, came, "the call")
			if released {
				require.ErrorIs(t, got.err, ErrUpstreamClosed)
				assert.Zero(t, startsUnderWay(p))
				return
			}
			require.NoError(t, got.err)
			assert.True(t, got.u.Healthy())
		})
	}
}
