package pool

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestUpstreamSpecNormalized(t *testing.T) {
	origArgs := []string{"--flag", "v1"}
	origEnv := []string{"API_KEY"}

	spec := UpstreamSpec{
		Name:    "svc",
		Command: "/bin/echo",
		Args:    origArgs,
		Env:     origEnv,
	}
	norm := spec.Normalized()

	assert.Equal(t, ScopeSession, norm.Scope)
	assert.Equal(t, DefaultMaxInflight, norm.MaxInflight)
	assert.Equal(t, []string{"--flag", "v1"}, norm.Args)
	assert.Equal(t, []string{"API_KEY"}, norm.Env)

	// Mutating original slices must not affect normalized copy.
	origArgs[0] = "mutated"
	origEnv[0] = "MUTATED"
	assert.Equal(t, []string{"--flag", "v1"}, norm.Args)
	assert.Equal(t, []string{"API_KEY"}, norm.Env)
}

func TestUpstreamSpecValidate(t *testing.T) {
	tests := []struct {
		name    string
		spec    UpstreamSpec
		wantErr error
	}{
		{
			name: "valid session defaults",
			spec: UpstreamSpec{Name: "s1", Command: "echo"},
		},
		{
			name: "valid session with env and max inflight",
			spec: UpstreamSpec{
				Name:        "s2",
				Command:     "echo",
				Scope:       ScopeSession,
				Env:         []string{"FOO_BAR", "_UNDERSCORE2"},
				MaxInflight: 4,
			},
		},
		{
			name: "valid shared without env",
			spec: UpstreamSpec{Name: "shared1", Command: "echo", Scope: ScopeShared},
		},
		{
			name:    "missing name",
			spec:    UpstreamSpec{Name: "   ", Command: "echo"},
			wantErr: ErrInvalidSpec,
		},
		{
			name:    "missing command",
			spec:    UpstreamSpec{Name: "s1", Command: ""},
			wantErr: ErrInvalidSpec,
		},
		{
			name:    "invalid scope",
			spec:    UpstreamSpec{Name: "s1", Command: "echo", Scope: "global"},
			wantErr: ErrInvalidSpec,
		},
		{
			name:    "shared scope forbids env",
			spec:    UpstreamSpec{Name: "shared1", Command: "echo", Scope: ScopeShared, Env: []string{"SECRET"}},
			wantErr: ErrSharedEnvForbidden,
		},
		{
			name:    "env var containing equals rejected",
			spec:    UpstreamSpec{Name: "s1", Command: "echo", Scope: ScopeSession, Env: []string{"KEY=VALUE"}},
			wantErr: ErrInvalidSpec,
		},
		{
			name:    "env var starting with digit rejected",
			spec:    UpstreamSpec{Name: "s1", Command: "echo", Scope: ScopeSession, Env: []string{"1INVALID"}},
			wantErr: ErrInvalidSpec,
		},
		{
			name:    "empty env var name rejected",
			spec:    UpstreamSpec{Name: "s1", Command: "echo", Scope: ScopeSession, Env: []string{""}},
			wantErr: ErrInvalidSpec,
		},
		{
			name:    "duplicate env var rejected",
			spec:    UpstreamSpec{Name: "s1", Command: "echo", Scope: ScopeSession, Env: []string{"DUP", "DUP"}},
			wantErr: ErrInvalidSpec,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if tc.wantErr == nil {
				assert.NoError(t, err)
				return
			}
			assert.ErrorIs(t, err, tc.wantErr)
		})
	}

	t.Run("env var with equals redacts secret value from error", func(t *testing.T) {
		const secretValue = "super-secret-plaintext-token-98765"
		spec := UpstreamSpec{
			Name:    "s1",
			Command: "echo",
			Scope:   ScopeSession,
			Env:     []string{"SECRET_API_KEY=" + secretValue},
		}
		err := spec.Validate()
		require.ErrorIs(t, err, ErrInvalidSpec)
		assert.Contains(t, err.Error(), "SECRET_API_KEY")
		assert.NotContains(t, err.Error(), secretValue)
	})
}

func TestUpstreamSpecEqual(t *testing.T) {
	tests := []struct {
		name string
		a    UpstreamSpec
		b    UpstreamSpec
		want bool
	}{
		{
			name: "equivalent after normalization",
			a:    UpstreamSpec{Name: "svc", Command: "cmd"},
			b:    UpstreamSpec{Name: "svc", Command: "cmd", Scope: ScopeSession, MaxInflight: DefaultMaxInflight, Args: []string{}, Env: []string{}},
			want: true,
		},
		{
			name: "different args",
			a:    UpstreamSpec{Name: "svc", Command: "cmd", Args: []string{"a"}},
			b:    UpstreamSpec{Name: "svc", Command: "cmd", Args: []string{"b"}},
			want: false,
		},
		{
			name: "different scope",
			a:    UpstreamSpec{Name: "svc", Command: "cmd", Scope: ScopeSession},
			b:    UpstreamSpec{Name: "svc", Command: "cmd", Scope: ScopeShared},
			want: false,
		},
		{
			name: "different max inflight",
			a:    UpstreamSpec{Name: "svc", Command: "cmd", MaxInflight: 2},
			b:    UpstreamSpec{Name: "svc", Command: "cmd", MaxInflight: 4},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.a.Equal(tc.b))
		})
	}
}

func TestBuildEnv(t *testing.T) {
	hostEnv := map[string]string{
		"PATH":          "/usr/bin",
		"HOME":          "/home/tester",
		"ALLOWED_TOKEN": "tok-123",
		"HOST_SECRET":   "super-secret",
	}
	lookup := func(k string) (string, bool) {
		v, ok := hostEnv[k]
		return v, ok
	}

	t.Run("session forwards baseline and allowlisted only", func(t *testing.T) {
		spec := UpstreamSpec{
			Name:    "s1",
			Command: "cmd",
			Scope:   ScopeSession,
			Env:     []string{"ALLOWED_TOKEN", "PATH", "MISSING_VAR"},
		}
		got := buildEnv(spec, lookup)
		assert.Contains(t, got, "PATH=/usr/bin")
		assert.Contains(t, got, "HOME=/home/tester")
		assert.Contains(t, got, "ALLOWED_TOKEN=tok-123")
		assert.NotContains(t, got, "HOST_SECRET=super-secret")

		pathCount := 0
		for _, entry := range got {
			if strings.HasPrefix(entry, "PATH=") {
				pathCount++
			}
		}
		assert.Equal(t, 1, pathCount)
	})

	t.Run("shared ignores env allowlist", func(t *testing.T) {
		spec := UpstreamSpec{
			Name:    "sh",
			Command: "cmd",
			Scope:   ScopeShared,
			Env:     []string{"ALLOWED_TOKEN"},
		}
		got := buildEnv(spec, lookup)
		assert.Contains(t, got, "PATH=/usr/bin")
		assert.NotContains(t, got, "ALLOWED_TOKEN=tok-123")
		assert.NotContains(t, got, "HOST_SECRET=super-secret")
	})

	t.Run("empty lookup returns non-nil slice", func(t *testing.T) {
		got := buildEnv(UpstreamSpec{Scope: ScopeSession}, func(string) (string, bool) { return "", false })
		assert.NotNil(t, got)
		assert.Empty(t, got)
	})

	t.Run("nil lookup defaults to os.LookupEnv", func(t *testing.T) {
		t.Setenv("MCP_POOL_TEST_ENV", "present")
		got := buildEnv(UpstreamSpec{Scope: ScopeSession, Env: []string{"MCP_POOL_TEST_ENV"}}, nil)
		assert.Contains(t, got, "MCP_POOL_TEST_ENV=present")
	})
}

func TestStderrCollector(t *testing.T) {
	t.Run("default slog mode logs lines and keeps 4KiB ring tail", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		col := newStderrCollector("alpha", logger, nil)

		_, err := col.Write([]byte("first line\r\nsecond"))
		require.NoError(t, err)
		assert.Contains(t, logBuf.String(), `func=pool.stderrWriter`)
		assert.Contains(t, logBuf.String(), `line="first line"`)

		col.Flush()
		assert.Contains(t, logBuf.String(), `line=second`)

		big := strings.Repeat("x", stderrTailLimit+500) + "TAIL_END"
		_, err = col.Write([]byte(big))
		require.NoError(t, err)
		tail := col.Tail()
		assert.Len(t, tail, stderrTailLimit)
		assert.True(t, strings.HasSuffix(tail, "TAIL_END"))
	})

	t.Run("custom writer receives output and still records tail", func(t *testing.T) {
		var custom bytes.Buffer
		logger := slog.New(slog.DiscardHandler)
		col := newStderrCollector("beta", logger, &custom)

		_, err := col.Write([]byte("line-one\n"))
		require.NoError(t, err)
		_, err = col.Write([]byte(strings.Repeat("a", 3000)))
		require.NoError(t, err)
		_, err = col.Write([]byte(strings.Repeat("b", 2000)))
		require.NoError(t, err)
		col.Flush()

		assert.Contains(t, custom.String(), "line-one")
		assert.Len(t, col.Tail(), stderrTailLimit)
		assert.True(t, strings.HasSuffix(col.Tail(), strings.Repeat("b", 10)))
	})

	t.Run("nil collector Flush is a safe no-op", func(t *testing.T) {
		var col *stderrCollector
		assert.NotPanics(t, func() {
			col.Flush()
		})
	})
}

func TestKillProcessGroup(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)

	t.Run("non-positive pgid is safe no-op", func(_ *testing.T) {
		killProcessGroup(0, 50*time.Millisecond, logger)
		killProcessGroup(-1, 50*time.Millisecond, logger)
	})

	t.Run("stops the server", func(t *testing.T) {
		pid, done := startHelperServer(t, "sleep")
		require.NoError(t, closeSessionAndGroup(nil, pid, 500*time.Millisecond, logger, nil, nil))
		waitExit(t, done)
		assert.True(t, testutil.ProcessGone(pid))
	})

	t.Run("stops the processes the server started", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		pid, done := startHelperServer(t, "tree", "--pid-file", pidFile)
		var child int
		require.Eventually(t, func() bool {
			raw, err := os.ReadFile(pidFile)
			if err != nil || !strings.HasSuffix(string(raw), "\n") {
				return false
			}
			child, err = strconv.Atoi(strings.TrimSpace(string(raw)))
			return err == nil
		}, 10*time.Second, 20*time.Millisecond)
		t.Cleanup(func() { testutil.KillProcess(child) })
		require.True(t, testutil.ProcessAlive(child))

		killProcessGroup(pid, 500*time.Millisecond, logger)
		waitExit(t, done)
		require.Eventually(t, func() bool { return testutil.ProcessGone(child) }, 5*time.Second, 20*time.Millisecond)
	})

	t.Run("custom killGroup hook invoked once when session is nil", func(t *testing.T) {
		var calls atomic.Int32
		err := closeSessionAndGroup(nil, 12345, 50*time.Millisecond, logger, nil, func() {
			calls.Add(1)
		})
		require.NoError(t, err)
		assert.Equal(t, int32(1), calls.Load())
	})

	t.Run("forces a server that ignores SIGTERM", func(t *testing.T) {
		ready := filepath.Join(t.TempDir(), "ready")
		pid, done := startHelperServer(t, "ignore-term", "--ready", ready)
		require.Eventually(t, func() bool {
			_, err := os.Stat(ready)
			return err == nil
		}, 10*time.Second, 10*time.Millisecond)

		killProcessGroup(pid, 100*time.Millisecond, logger)
		waitExit(t, done)
		assert.True(t, testutil.ProcessGone(pid))
	})
}

// waitExit fails a stop that leaves the helper to run out its own 30 s.
func waitExit(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("server still running 5s after the stop")
	}
}

// startHelperServer starts the test binary in the given mock mode the way the
// pool starts a server. done closes once the process has been reaped.
func startHelperServer(t *testing.T, mode string, extraArgs ...string) (pid int, done <-chan struct{}) {
	t.Helper()
	cmd := newCommand(mockSpec(t, "helper", ScopeShared, mode, extraArgs...), "", nil, io.Discard)
	_, err := newStdioTransport(cmd, time.Second).Connect(context.Background())
	require.NoError(t, err)
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	pid = cmd.Process.Pid
	t.Cleanup(func() {
		killProcessGroup(pid, 100*time.Millisecond, slog.New(slog.DiscardHandler))
		_ = cmd.Process.Kill()
		<-exited
	})
	return pid, exited
}

func connectTestUpstream(t *testing.T, spec UpstreamSpec) *Upstream {
	t.Helper()
	opts := resolveOptions(Options{
		ConnectTimeout:    5 * time.Second,
		ListToolsTimeout:  5 * time.Second,
		TerminateDuration: 300 * time.Millisecond,
	})
	u, err := connectUpstream(context.Background(), spec, "", opts)
	require.NoError(t, err)
	pgid := u.pgid
	t.Cleanup(func() {
		_ = u.Close()
		if pgid > 0 {
			testutil.KillProcess(pgid)
		}
	})
	return u
}

func TestUpstreamKillProcessGroupOnce(t *testing.T) {
	t.Run("repeated concurrent calls execute once", func(t *testing.T) {
		var (
			killCount atomic.Int32
			gotPGID   atomic.Int64
			gotDur    atomic.Int64
		)
		u := &Upstream{
			pgid:              424242,
			terminateDuration: 50 * time.Millisecond,
			logger:            slog.New(slog.DiscardHandler),
			killGroupFn: func(pgid int, d time.Duration, _ *slog.Logger) {
				killCount.Add(1)
				gotPGID.Store(int64(pgid))
				gotDur.Store(int64(d))
			},
		}

		const workers = 16
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				u.killProcessGroupOnce()
			}()
		}
		close(start)
		wg.Wait()

		assert.Equal(t, int32(1), killCount.Load())
		assert.Equal(t, int64(424242), gotPGID.Load())
		assert.Equal(t, int64(50*time.Millisecond), gotDur.Load())
	})

	t.Run("monitor exit racing concurrently with Close signals once", func(t *testing.T) {
		u := connectTestUpstream(t, mockSpec(t, "f8-race", ScopeShared, "crash"))

		var (
			killCount   atomic.Int32
			releaseOnce sync.Once
		)
		enteredKill := make(chan struct{})
		releaseKill := make(chan struct{})
		release := func() {
			releaseOnce.Do(func() {
				close(releaseKill)
			})
		}
		t.Cleanup(release)

		u.killGroupFn = func(pgid int, d time.Duration, l *slog.Logger) {
			if killCount.Add(1) == 1 {
				close(enteredKill)
				<-releaseKill
			}
			killProcessGroup(pgid, d, l)
		}
		u.startMonitor(nil)

		_, callErr := u.CallTool(context.Background(), "boom", nil)
		require.Error(t, callErr)

		select {
		case <-enteredKill:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for monitor to enter killProcessGroupOnce")
		}

		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- u.Close()
		}()

		require.Eventually(t, u.closed.Load, 2*time.Second, time.Millisecond)
		release()

		require.NoError(t, <-closeErrCh)
		<-u.monDone

		// Subsequent Close and direct calls must still not re-signal -pgid.
		require.NoError(t, u.Close())
		u.killProcessGroupOnce()

		assert.Equal(t, int32(1), killCount.Load())
		assert.False(t, u.Healthy())
	})

	t.Run("simultaneous external kill and Close signal once", func(t *testing.T) {
		for range 5 {
			u := connectTestUpstream(t, mockSpec(t, "f8-simultaneous", ScopeShared, "normal"))

			var killCount atomic.Int32
			u.killGroupFn = func(pgid int, d time.Duration, l *slog.Logger) {
				killCount.Add(1)
				killProcessGroup(pgid, d, l)
			}
			u.startMonitor(nil)

			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				testutil.KillProcess(u.pgid)
			}()
			closeErrCh := make(chan error, 1)
			go func() {
				defer wg.Done()
				<-start
				closeErrCh <- u.Close()
			}()
			close(start)
			wg.Wait()
			<-u.monDone

			require.NoError(t, <-closeErrCh)
			assert.Equal(t, int32(1), killCount.Load())
		}
	})

	t.Run("Close after unexpected monitor exit does not re-signal", func(t *testing.T) {
		u := connectTestUpstream(t, mockSpec(t, "f8-after-exit", ScopeShared, "crash"))

		var killCount atomic.Int32
		u.killGroupFn = func(pgid int, d time.Duration, l *slog.Logger) {
			killCount.Add(1)
			killProcessGroup(pgid, d, l)
		}
		u.startMonitor(nil)

		_, callErr := u.CallTool(context.Background(), "boom", nil)
		require.Error(t, callErr)
		<-u.monDone
		assert.Equal(t, int32(1), killCount.Load())

		require.NoError(t, u.Close())
		assert.Equal(t, int32(1), killCount.Load())
	})
}
