package pool

import (
	"bytes"
	"context"
	"log/slog"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
}

func TestKillProcessGroup(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)

	t.Run("non-positive pgid is safe no-op", func(_ *testing.T) {
		killProcessGroup(0, 50*time.Millisecond, logger)
		killProcessGroup(-1, 50*time.Millisecond, logger)
	})

	t.Run("terminates group on SIGTERM", func(t *testing.T) {
		cmd := exec.CommandContext(context.Background(), "sleep", "30")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		require.NoError(t, cmd.Start())
		pgid := cmd.Process.Pid
		t.Cleanup(func() {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			_ = cmd.Wait()
		})

		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()

		err := closeSessionAndGroup(nil, pgid, 500*time.Millisecond, logger)
		require.NoError(t, err)
		<-done
		assert.ErrorIs(t, syscall.Kill(-pgid, 0), syscall.ESRCH)
	})

	t.Run("escalates to SIGKILL when SIGTERM is trapped", func(t *testing.T) {
		cmd := exec.CommandContext(context.Background(), "sh", "-c", `trap "" TERM; exec sleep 30`)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		require.NoError(t, cmd.Start())
		pgid := cmd.Process.Pid
		t.Cleanup(func() {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			_ = cmd.Wait()
		})

		// Wait briefly for sh to install the TERM trap.
		time.Sleep(50 * time.Millisecond)

		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()

		killProcessGroup(pgid, 100*time.Millisecond, logger)
		<-done
		assert.ErrorIs(t, syscall.Kill(-pgid, 0), syscall.ESRCH)
	})
}
