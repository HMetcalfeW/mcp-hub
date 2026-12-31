package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func shortTempDir(t *testing.T, prefix string) string {
	t.Helper()
	dir := testutil.ShortTempDir(t, prefix)
	watchForDaemon(t, dir)
	return dir
}

func setupIsolatedEnv(t *testing.T) (runtimeDir, cfgPath string) {
	t.Helper()
	runtimeDir = shortTempDir(t, "mcphub-unit-*")
	cfgPath = filepath.Join(runtimeDir, "config.toml")
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")
	t.Setenv(config.EnvRuntimeDir, runtimeDir)
	t.Setenv(config.EnvConfigPath, cfgPath)
	t.Setenv(config.EnvCacheDir, cacheDir)
	t.Setenv(config.EnvAuthDir, authDir)
	return runtimeDir, cfgPath
}

func invokeRun(ctx context.Context, args []string) (stdout, stderr string, code int) {
	var outBuf, errBuf bytes.Buffer
	code = run(ctx, args, appIO{
		stdin:  strings.NewReader(""),
		stdout: &outBuf,
		stderr: &errBuf,
	})
	return outBuf.String(), errBuf.String(), code
}

func startInProcessDaemon(t *testing.T, runtimeDir, cfgPath, version string) string {
	t.Helper()
	d, err := daemon.New(daemon.Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		AuthDir:    filepath.Join(runtimeDir, "auth"),
		Version:    version,
		Logger:     slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- d.Run(ctx)
	}()

	select {
	case <-d.Ready():
	case err := <-errCh:
		require.NoError(t, err, "in-process daemon exited before ready")
	case <-time.After(5 * time.Second):
		cancel()
		require.FailNow(t, "timed out waiting for in-process daemon ready")
	}

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-errCh:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for in-process daemon shutdown")
		}
	})
	return config.SocketPath(runtimeDir)
}

func startStubUnixHTTPServer(t *testing.T, sockPath string, handler http.Handler) {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "unix", sockPath)
	require.NoError(t, err)

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		if serveErr := <-errCh; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			t.Errorf("stub unix http server exited with unexpected error: %v", serveErr)
		}
	})
}

type failWriter struct {
	err error
}

func (w failWriter) Write(_ []byte) (int, error) {
	return 0, w.err
}

func TestRunHelpAndUnknown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		args           []string
		wantCode       int
		wantStdoutSub  string
		wantStderrSub  string
		wantEmptyOut   bool
		wantEmptyError bool
	}{
		{
			name:           "help subcommand",
			args:           []string{"help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub <subcommand>",
			wantEmptyError: true,
		},
		{
			name:           "-h flag",
			args:           []string{"-h"},
			wantCode:       exitOK,
			wantStdoutSub:  "Subcommands:",
			wantEmptyError: true,
		},
		{
			name:           "--help flag",
			args:           []string{"--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Subcommands:",
			wantEmptyError: true,
		},
		{
			name:          "missing subcommand",
			args:          nil,
			wantCode:      exitUsage,
			wantEmptyOut:  true,
			wantStderrSub: "subcommand is required",
		},
		{
			name:          "unknown subcommand",
			args:          []string{"bogus"},
			wantCode:      exitUsage,
			wantEmptyOut:  true,
			wantStderrSub: `unknown subcommand "bogus"`,
		},
		{
			name:           "add --help",
			args:           []string{"add", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub add",
			wantEmptyError: true,
		},
		{
			name:           "rm --help",
			args:           []string{"rm", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub rm",
			wantEmptyError: true,
		},
		{
			name:           "ls --help",
			args:           []string{"ls", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub ls",
			wantEmptyError: true,
		},
		{
			name:           "daemon --help",
			args:           []string{"daemon", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub daemon [--log-level debug|info|warn|error] [--listen <loopback-addr>]",
			wantEmptyError: true,
		},
		{
			name:           "stdio --help",
			args:           []string{"stdio", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub stdio [--mode passthrough|meta]",
			wantEmptyError: true,
		},
		{
			name:           "sync --help",
			args:           []string{"sync", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub sync",
			wantEmptyError: true,
		},
		{
			name:           "discover --help",
			args:           []string{"discover", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub discover",
			wantEmptyError: true,
		},
		{
			name:           "schema --help",
			args:           []string{"schema", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub schema",
			wantEmptyError: true,
		},
		{
			name:           "call --help",
			args:           []string{"call", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub call",
			wantEmptyError: true,
		},
		{
			name:           "import --help",
			args:           []string{"import", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub import",
			wantEmptyError: true,
		},
		{
			name:           "login --help",
			args:           []string{"login", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub login <server> [--no-browser] [--no-consent-prompt]",
			wantEmptyError: true,
		},
		{
			name:           "logout --help",
			args:           []string{"logout", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub logout",
			wantEmptyError: true,
		},
		{
			name:           "trust --help",
			args:           []string{"trust", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub trust",
			wantEmptyError: true,
		},
		{
			name:           "untrust --help",
			args:           []string{"untrust", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub untrust",
			wantEmptyError: true,
		},
		{
			name:           "version --help",
			args:           []string{"version", "--help"},
			wantCode:       exitOK,
			wantStdoutSub:  "Usage: hub version",
			wantEmptyError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stdout, stderr, code := invokeRun(context.Background(), tc.args)
			assert.Equal(t, tc.wantCode, code)
			if tc.wantEmptyOut {
				assert.Empty(t, stdout)
			}
			if tc.wantEmptyError {
				assert.Empty(t, stderr)
			}
			if tc.wantStdoutSub != "" {
				assert.Contains(t, stdout, tc.wantStdoutSub)
			}
			if tc.wantStderrSub != "" {
				assert.Contains(t, stderr, tc.wantStderrSub)
			}
		})
	}
}

func TestRunVersion(t *testing.T) {
	orig := Version
	Version = "1.2.3-test"
	t.Cleanup(func() { Version = orig })

	t.Run("text output", func(t *testing.T) {
		stdout, stderr, code := invokeRun(context.Background(), []string{"version"})
		assert.Equal(t, exitOK, code)
		assert.Equal(t, "hub 1.2.3-test\n", stdout)
		assert.Empty(t, stderr)
	})

	t.Run("json output", func(t *testing.T) {
		stdout, stderr, code := invokeRun(context.Background(), []string{"version", "--json"})
		assert.Equal(t, exitOK, code)
		assert.JSONEq(t, `{"version":"1.2.3-test"}`, stdout)
		assert.True(t, strings.HasSuffix(stdout, "\n"))
		assert.Empty(t, stderr)

		var resp versionResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &resp))
		assert.Equal(t, "1.2.3-test", resp.Version)
	})

	t.Run("unknown flag returns exit 2", func(t *testing.T) {
		stdout, stderr, code := invokeRun(context.Background(), []string{"version", "--unknown"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "flag provided but not defined")
	})

	t.Run("extra positional argument returns exit 2", func(t *testing.T) {
		stdout, stderr, code := invokeRun(context.Background(), []string{"version", "extra"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, `unexpected argument "extra"`)
	})

	t.Run("write errors return exit 1", func(t *testing.T) {
		for _, args := range [][]string{{"version"}, {"version", "--json"}} {
			var errBuf bytes.Buffer
			code := run(context.Background(), args, appIO{
				stdin:  strings.NewReader(""),
				stdout: failWriter{err: errors.New("broken pipe")},
				stderr: &errBuf,
			})
			assert.Equal(t, exitError, code)
			assert.Contains(t, errBuf.String(), "broken pipe")
		}
	})
}

func TestRunAdd(t *testing.T) {
	t.Run("positive ordering and flags", func(t *testing.T) {
		_, cfgPath := setupIsolatedEnv(t)

		tests := []struct {
			name       string
			args       []string
			wantStdout string
			serverName string
			wantCfg    config.ServerConfig
		}{
			{
				name: "name before flags with repeatable options",
				args: []string{
					"add", "fs",
					"--transport", "stdio",
					"--scope", "session",
					"--profile", "dev",
					"--profile", "ops",
					"--tag", "local",
					"--tag", "files",
					"--env", "MY_TOKEN",
					"--env", "EXTRA_VAR",
					"--max-inflight", "4",
					"--", "/usr/bin/env", "node", "--flag",
				},
				wantStdout: "added server fs (stdio, scope=session)\n",
				serverName: "fs",
				wantCfg: config.ServerConfig{
					Transport:   config.TransportStdio,
					Command:     "/usr/bin/env",
					Args:        []string{"node", "--flag"},
					Scope:       config.ScopeSession,
					Profiles:    []string{"dev", "ops"},
					Tags:        []string{"local", "files"},
					Env:         []string{"MY_TOKEN", "EXTRA_VAR"},
					MaxInflight: 4,
				},
			},
			{
				name: "flags before name with shared scope",
				args: []string{
					"add",
					"--scope", "shared",
					"--tag", "docs",
					"docs",
					"--", "/usr/local/bin/docs-mcp",
				},
				wantStdout: "added server docs (stdio, scope=shared)\n",
				serverName: "docs",
				wantCfg: config.ServerConfig{
					Transport:   config.TransportStdio,
					Command:     "/usr/local/bin/docs-mcp",
					Scope:       config.ScopeShared,
					Tags:        []string{"docs"},
					MaxInflight: config.DefaultMaxInflight,
				},
			},
			{
				name: "name between flags with defaults",
				args: []string{
					"add",
					"--profile", "special",
					"mid",
					"--max-inflight", "2",
					"--", "/bin/echo", "hello",
				},
				wantStdout: "added server mid (stdio, scope=session)\n",
				serverName: "mid",
				wantCfg: config.ServerConfig{
					Transport:   config.TransportStdio,
					Command:     "/bin/echo",
					Args:        []string{"hello"},
					Scope:       config.ScopeSession,
					Profiles:    []string{"special"},
					MaxInflight: 2,
				},
			},
			{
				name: "http auto-inferred from --url with default shared scope and none auth",
				args: []string{
					"add", "remote",
					"--url", "https://mcp.example.com/mcp",
				},
				wantStdout: "added server remote (http, scope=shared, auth=none)\n",
				serverName: "remote",
				wantCfg: config.ServerConfig{
					Transport:   config.TransportHTTP,
					URL:         "https://mcp.example.com/mcp",
					Auth:        config.AuthNone,
					Scope:       config.ScopeShared,
					MaxInflight: config.DefaultMaxInflight,
				},
			},
			{
				name: "http loopback with bearer auth-env and session scope",
				args: []string{
					"add",
					"--url", "http://127.0.0.1:8080/mcp",
					"--auth", "bearer",
					"--auth-env", "REMOTE_TOKEN",
					"--scope", "session",
					"local-bearer",
				},
				wantStdout: "added server local-bearer (http, scope=session, auth=bearer)\n",
				serverName: "local-bearer",
				wantCfg: config.ServerConfig{
					Transport:   config.TransportHTTP,
					URL:         "http://127.0.0.1:8080/mcp",
					Auth:        config.AuthBearer,
					AuthEnv:     "REMOTE_TOKEN",
					Scope:       config.ScopeSession,
					MaxInflight: config.DefaultMaxInflight,
				},
			},
			{
				name: "explicit --transport http with oauth profile and tag",
				args: []string{
					"add", "linear",
					"--transport", "http",
					"--url", "https://mcp.linear.app/mcp",
					"--auth", "oauth",
					"--profile", "work",
					"--tag", "issues",
				},
				wantStdout: "added server linear (http, scope=shared, auth=oauth)\n",
				serverName: "linear",
				wantCfg: config.ServerConfig{
					Transport:   config.TransportHTTP,
					URL:         "https://mcp.linear.app/mcp",
					Auth:        config.AuthOAuth,
					Scope:       config.ScopeShared,
					Profiles:    []string{"work"},
					Tags:        []string{"issues"},
					MaxInflight: config.DefaultMaxInflight,
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, exitOK, code)
				assert.Equal(t, tc.wantStdout, stdout)
				assert.Empty(t, stderr)

				cfg, err := config.Load(cfgPath)
				require.NoError(t, err)
				assert.Equal(t, tc.wantCfg, cfg.Servers[tc.serverName])
			})
		}
	})

	t.Run("negative cases", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)

		// Pre-seed one server so duplicate-name test can verify ErrAlreadyExists.
		_, _, seedCode := invokeRun(context.Background(), []string{"add", "existing", "--", "/bin/echo"})
		require.Equal(t, exitOK, seedCode)

		tests := []struct {
			name            string
			args            []string
			wantCode        int
			wantStderrSub   string
			forbidStderrSub string
		}{
			{
				name:          "missing server name",
				args:          []string{"add", "--scope", "session", "--", "/bin/echo"},
				wantCode:      exitUsage,
				wantStderrSub: "server name is required",
			},
			{
				name:          "unexpected second positional arg",
				args:          []string{"add", "one", "two", "--", "/bin/echo"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "two"`,
			},
			{
				name:          "missing double dash before command",
				args:          []string{"add", "fs", "--scope", "session"},
				wantCode:      exitUsage,
				wantStderrSub: "command is required after --",
			},
			{
				name:          "empty command after double dash",
				args:          []string{"add", "fs", "--"},
				wantCode:      exitUsage,
				wantStderrSub: "command is required after --",
			},
			{
				name:          "unknown flag",
				args:          []string{"add", "fs", "--unknown", "--", "/bin/echo"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:            "env entry with plaintext secret rejected without leaking value",
				args:            []string{"add", "secret-srv", "--env", "API_KEY=SUPER_SECRET_VALUE", "--", "/bin/echo"},
				wantCode:        exitError,
				wantStderrSub:   "variable name only",
				forbidStderrSub: "SUPER_SECRET_VALUE",
			},
			{
				name:          "shared scope with env rejected",
				args:          []string{"add", "bad-shared", "--scope", "shared", "--env", "FOO", "--", "/bin/echo"},
				wantCode:      exitError,
				wantStderrSub: "forbids forwarded env vars",
			},
			{
				name:          "unsupported transport rejected",
				args:          []string{"add", "grpc-srv", "--transport", "grpc", "--", "/bin/echo"},
				wantCode:      exitError,
				wantStderrSub: "unsupported transport",
			},
			{
				name:          "http with double-dash command rejected",
				args:          []string{"add", "http-cmd", "--url", "https://mcp.example.com/mcp", "--", "/bin/echo"},
				wantCode:      exitUsage,
				wantStderrSub: "must not specify a command after --",
			},
			{
				name:          "explicit transport http without url rejected",
				args:          []string{"add", "http-no-url", "--transport", "http"},
				wantCode:      exitUsage,
				wantStderrSub: "--url is required for http transport",
			},
			{
				name:          "stdio transport combined with --url rejected",
				args:          []string{"add", "stdio-url", "--transport", "stdio", "--url", "https://mcp.example.com/mcp", "--", "/bin/echo"},
				wantCode:      exitUsage,
				wantStderrSub: "--url cannot be used with --transport stdio",
			},
			{
				name:          "non-loopback plaintext http url rejected",
				args:          []string{"add", "plain-http", "--url", "http://example.com/mcp"},
				wantCode:      exitError,
				wantStderrSub: "requires https or loopback http",
			},
			{
				name:            "auth-env with plaintext secret rejected without leaking value",
				args:            []string{"add", "bearer-leak", "--url", "https://mcp.example.com/mcp", "--auth", "bearer", "--auth-env", "API_TOKEN=TOP_SECRET_BEARER"},
				wantCode:        exitError,
				wantStderrSub:   "variable name only",
				forbidStderrSub: "TOP_SECRET_BEARER",
			},
			{
				name:          "auth-env with invalid POSIX identifier rejected",
				args:          []string{"add", "bearer-badenv", "--url", "https://mcp.example.com/mcp", "--auth", "bearer", "--auth-env", "9INVALID"},
				wantCode:      exitError,
				wantStderrSub: "invalid auth_env variable name",
			},
			{
				name:          "auth-env with whitespace only rejected",
				args:          []string{"add", "bearer-spaceenv", "--url", "https://mcp.example.com/mcp", "--auth", "bearer", "--auth-env", " "},
				wantCode:      exitError,
				wantStderrSub: "invalid auth_env variable name",
			},
			{
				name:          "bearer auth without auth-env rejected",
				args:          []string{"add", "bearer-noenv", "--url", "https://mcp.example.com/mcp", "--auth", "bearer"},
				wantCode:      exitError,
				wantStderrSub: "requires auth_env",
			},
			{
				name:          "oauth auth with auth-env rejected",
				args:          []string{"add", "oauth-env", "--url", "https://mcp.example.com/mcp", "--auth", "oauth", "--auth-env", "FOO"},
				wantCode:      exitError,
				wantStderrSub: "must not set auth_env",
			},
			{
				name:          "duplicate name rejected",
				args:          []string{"add", "existing", "--", "/bin/echo"},
				wantCode:      exitError,
				wantStderrSub: "already exists",
			},
			{
				name:          "negative max-inflight rejected",
				args:          []string{"add", "neg-srv", "--max-inflight", "-1", "--", "/bin/echo"},
				wantCode:      exitError,
				wantStderrSub: "max_inflight",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, stdout)
				assert.Contains(t, stderr, tc.wantStderrSub)
				if tc.forbidStderrSub != "" {
					assert.NotContains(t, stderr, tc.forbidStderrSub)
				}
			})
		}
	})

	t.Run("best-effort reload updates running daemon", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		sockPath := startInProcessDaemon(t, runtimeDir, cfgPath, Version)

		stdout, stderr, code := invokeRun(context.Background(), []string{"add", "live", "--", "/bin/echo"})
		assert.Equal(t, exitOK, code)
		assert.Equal(t, "added server live (stdio, scope=session)\n", stdout)
		assert.Empty(t, stderr)

		resp, err := daemon.NewClient(sockPath).Servers(context.Background(), "")
		require.NoError(t, err)
		require.Len(t, resp.Servers, 1)
		assert.Equal(t, "live", resp.Servers[0].Name)
	})

	t.Run("best-effort reload warns without failing when daemon returns HTTP error", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		sockPath := config.SocketPath(runtimeDir)
		startStubUnixHTTPServer(t, sockPath, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"simulated reload failure"}`))
		}))

		stdout, stderr, code := invokeRun(context.Background(), []string{"add", "warned", "--", "/bin/echo"})
		assert.Equal(t, exitOK, code)
		assert.Equal(t, "added server warned (stdio, scope=session)\n", stdout)
		assert.Contains(t, stderr, "warning: daemon reload failed")
		assert.Contains(t, stderr, "simulated reload failure")
	})
}

func TestRunRm(t *testing.T) {
	t.Run("positive remove offline and with running daemon", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		_, _, code := invokeRun(context.Background(), []string{"add", "alpha", "--", "/bin/echo"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "beta", "--", "/bin/echo"})
		require.Equal(t, exitOK, code)

		stdout, stderr, code := invokeRun(context.Background(), []string{"rm", "alpha"})
		assert.Equal(t, exitOK, code)
		assert.Equal(t, "removed server alpha\n", stdout)
		assert.Empty(t, stderr)

		sockPath := startInProcessDaemon(t, runtimeDir, cfgPath, Version)
		stdout, stderr, code = invokeRun(context.Background(), []string{"rm", "beta"})
		assert.Equal(t, exitOK, code)
		assert.Equal(t, "removed server beta\n", stdout)
		assert.Empty(t, stderr)

		resp, err := daemon.NewClient(sockPath).Servers(context.Background(), "")
		require.NoError(t, err)
		assert.Empty(t, resp.Servers)
	})

	t.Run("negative cases", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)

		tests := []struct {
			name          string
			args          []string
			wantCode      int
			wantStderrSub string
		}{
			{
				name:          "missing server in config",
				args:          []string{"rm", "missing"},
				wantCode:      exitError,
				wantStderrSub: "server not found",
			},
			{
				name:          "missing name argument",
				args:          []string{"rm"},
				wantCode:      exitUsage,
				wantStderrSub: "exactly one server name is required",
			},
			{
				name:          "too many arguments",
				args:          []string{"rm", "a", "b"},
				wantCode:      exitUsage,
				wantStderrSub: "exactly one server name is required",
			},
			{
				name:          "unknown flag",
				args:          []string{"rm", "--bad", "a"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, stdout)
				assert.Contains(t, stderr, tc.wantStderrSub)
			})
		}
	})
}

func TestRunLs(t *testing.T) {
	t.Run("empty config offline table and json", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)

		stdout, stderr, code := invokeRun(context.Background(), []string{"ls"})
		assert.Equal(t, exitOK, code)
		assert.Equal(t, "no servers configured\n", stdout)
		assert.Empty(t, stderr)

		stdout, stderr, code = invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)

		var resp daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &resp))
		assert.NotNil(t, resp.Servers)
		assert.Empty(t, resp.Servers)
	})

	t.Run("all four output paths across stopped and running daemon", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		_, _, code := invokeRun(context.Background(), []string{"add", "base", "--scope", "session", "--", "/bin/echo"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "shared-srv", "--scope", "shared", "--", "/bin/echo"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "ops-srv", "--profile", "ops", "--", "/bin/echo"})
		require.Equal(t, exitOK, code)

		// (a) daemon stopped + table
		stdout, stderr, code := invokeRun(context.Background(), []string{"ls"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "NAME")
		assert.Contains(t, stdout, "PROFILES")
		assert.Contains(t, stdout, "base")
		assert.Contains(t, stdout, "shared-srv")
		assert.Contains(t, stdout, "ops-srv")
		assert.Contains(t, stdout, "stopped")
		assert.Contains(t, stdout, "ops")

		// (b) daemon stopped + --json (unfiltered and --profile)
		stdout, stderr, code = invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		var stoppedAll daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &stoppedAll))
		require.Len(t, stoppedAll.Servers, 3)
		for _, srv := range stoppedAll.Servers {
			assert.Equal(t, "stopped", srv.State)
		}

		stdout, stderr, code = invokeRun(context.Background(), []string{"ls", "--json", "--profile", "other"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		var stoppedFiltered daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &stoppedFiltered))
		require.Len(t, stoppedFiltered.Servers, 2)
		assert.Equal(t, []string{"base", "shared-srv"}, []string{stoppedFiltered.Servers[0].Name, stoppedFiltered.Servers[1].Name})

		// Stale socket file falls back cleanly to stopped config load.
		require.NoError(t, os.WriteFile(config.SocketPath(runtimeDir), []byte("stale"), 0o600))
		stdout, stderr, code = invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		var fallbackResp daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &fallbackResp))
		require.Len(t, fallbackResp.Servers, 3)
		assert.Equal(t, "stopped", fallbackResp.Servers[0].State)
		require.NoError(t, os.Remove(config.SocketPath(runtimeDir)))

		// Start live in-process daemon.
		_ = startInProcessDaemon(t, runtimeDir, cfgPath, Version)

		// (c) daemon running + table + --profile
		stdout, stderr, code = invokeRun(context.Background(), []string{"ls", "--profile", "ops"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "idle")
		assert.Contains(t, stdout, "base")
		assert.Contains(t, stdout, "ops-srv")

		stdout, stderr, code = invokeRun(context.Background(), []string{"ls", "--profile", "other"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "base")
		assert.NotContains(t, stdout, "ops-srv")

		// (d) daemon running + --json
		stdout, stderr, code = invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		var liveResp daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &liveResp))
		require.Len(t, liveResp.Servers, 3)
		for _, srv := range liveResp.Servers {
			assert.Equal(t, "idle", srv.State)
		}
	})

	t.Run("table collapses multiline LastError while json preserves raw text (F9)", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		rawMultiline := "start failed:\n\tline one\r\n\tline two\twith\ttabs"
		longErr := "prefix: " + strings.Repeat("é", 150)

		startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/servers" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			resp := daemon.ServersResponse{
				Servers: []daemon.ServerStatus{
					{
						Name:      "broken-multi",
						Transport: config.TransportStdio,
						Scope:     config.ScopeSession,
						State:     "error",
						LastError: rawMultiline,
					},
					{
						Name:      "broken-long",
						Transport: config.TransportStdio,
						Scope:     config.ScopeShared,
						State:     "error",
						LastError: longErr,
					},
				},
			}
			_ = json.NewEncoder(w).Encode(resp)
		}))

		// Table output must stay single-line per row with collapsed whitespace and bounded length.
		stdout, stderr, code := invokeRun(context.Background(), []string{"ls"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)

		lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
		require.Len(t, lines, 3, "expected header + 2 single-line rows, got:\n%s", stdout)
		assert.Contains(t, lines[0], "ERROR")
		assert.Contains(t, lines[1], "start failed: line one line two with tabs")
		assert.NotContains(t, lines[1], "\t")
		assert.NotContains(t, lines[1], "\r")
		assert.Contains(t, lines[2], "...")
		assert.Contains(t, lines[2], "prefix:", "expected bounded error row to keep prefix")

		// JSON output must preserve exact raw newlines, carriage returns, tabs, and full length.
		jsonOut, jsonErr, jsonCode := invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, jsonCode)
		assert.Empty(t, jsonErr)

		var decoded daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &decoded))
		require.Len(t, decoded.Servers, 2)
		assert.Equal(t, rawMultiline, decoded.Servers[0].LastError)
		assert.Equal(t, longErr, decoded.Servers[1].LastError)
	})

	t.Run("table renders error column when server reports LastError", func(t *testing.T) {
		var buf bytes.Buffer
		err := writeServersTable(&buf, []daemon.ServerStatus{
			{
				Name:      "broken",
				Transport: config.TransportStdio,
				Scope:     config.ScopeSession,
				State:     "error",
				LastError: "exec: binary not found",
			},
		})
		require.NoError(t, err)
		assert.Contains(t, buf.String(), "ERROR")
		assert.Contains(t, buf.String(), "exec: binary not found")
	})

	t.Run("negative cases", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		stdout, stderr, code := invokeRun(context.Background(), []string{"ls", "--bad"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "flag provided but not defined")

		stdout, stderr, code = invokeRun(context.Background(), []string{"ls", "extra"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, `unexpected argument "extra"`)

		require.NoError(t, os.WriteFile(cfgPath, []byte("not = [valid"), 0o600))
		stdout, stderr, code = invokeRun(context.Background(), []string{"ls"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "invalid config")

		// Running daemon returning 500 surfaces error instead of silently falling back.
		startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"daemon internal error"}`))
		}))
		stdout, stderr, code = invokeRun(context.Background(), []string{"ls"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "daemon internal error")
	})

	t.Run("offline and online ls surface repo untrusted, trusted, and auth_required states", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "remote-oauth", "--url", "https://mcp.example.com/mcp", "--auth", "oauth",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		// Seed catalog.json with an auth_required entry for remote-oauth so offline ls reports it.
		loadedCfg, err := config.Load(cfgPath)
		require.NoError(t, err)
		cat := catalog.NewCatalog()
		cat.Servers["remote-oauth"] = catalog.ServerEntry{
			Name:             "remote-oauth",
			StaticConfigHash: catalog.StaticConfigHash(loadedCfg.Servers["remote-oauth"]),
			SyncedAt:         time.Now().UTC(),
			AuthRequired:     true,
			LastError:        "authentication required for server \"remote-oauth\"; run `hub login remote-oauth`",
		}
		require.NoError(t, catalog.Save(config.CatalogPath(filepath.Join(runtimeDir, "cache")), cat))

		// Create a git repo with a repo-local .mcp-hub.toml.
		repoDir := shortTempDir(t, "mcphub-ls-repo-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoCfgPath := filepath.Join(repoDir, config.RepoConfigFileName)
		repoTOML := "[servers.repo-srv]\ntransport = \"stdio\"\ncommand = \"/bin/echo\"\nscope = \"session\"\n"
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		// Offline: untrusted repo server + auth_required global server in table & JSON.
		stdout, stderr, code := invokeRun(context.Background(), []string{"ls"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "SOURCE")
		assert.Contains(t, stdout, "ERROR")
		assert.Contains(t, stdout, "repo-srv")
		assert.Contains(t, stdout, daemon.StateUntrusted)
		assert.Contains(t, stdout, "remote-oauth")
		assert.Contains(t, stdout, daemon.StateAuthRequired)

		jsonOut, jsonErr, jsonCode := invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, jsonCode)
		assert.Empty(t, jsonErr)
		var offlineResp daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &offlineResp))
		byName := make(map[string]daemon.ServerStatus, len(offlineResp.Servers))
		for _, srv := range offlineResp.Servers {
			byName[srv.Name] = srv
		}
		assert.Equal(t, daemon.StateAuthRequired, byName["remote-oauth"].State)
		assert.Equal(t, "global", byName["remote-oauth"].Source)
		assert.Equal(t, daemon.StateUntrusted, byName["repo-srv"].State)
		assert.Equal(t, "repo", byName["repo-srv"].Source)
		assert.Contains(t, byName["repo-srv"].LastError, "hub trust")

		// Trust repo config -> offline ls shows repo-srv as stopped/repo, and online daemon shows idle/repo.
		_, stderr, code = invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		jsonOut, jsonErr, jsonCode = invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, jsonCode)
		assert.Empty(t, jsonErr)
		var trustedOffline daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &trustedOffline))
		byName = make(map[string]daemon.ServerStatus, len(trustedOffline.Servers))
		for _, srv := range trustedOffline.Servers {
			byName[srv.Name] = srv
		}
		assert.Equal(t, "stopped", byName["repo-srv"].State)
		assert.Equal(t, "repo", byName["repo-srv"].Source)

		// Online daemon passes cwd via ServersForCwd.
		_ = startInProcessDaemon(t, runtimeDir, cfgPath, Version)
		jsonOut, jsonErr, jsonCode = invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, jsonCode)
		assert.Empty(t, jsonErr)
		var liveResp daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &liveResp))
		byName = make(map[string]daemon.ServerStatus, len(liveResp.Servers))
		for _, srv := range liveResp.Servers {
			byName[srv.Name] = srv
		}
		assert.Equal(t, "idle", byName["repo-srv"].State)
		assert.Equal(t, "repo", byName["repo-srv"].Source)
		assert.Equal(t, daemon.StateAuthRequired, byName["remote-oauth"].State)

		// Tamper repo file -> changed status mentions re-run hub trust.
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML+"\n# modified\n"), 0o600))
		jsonOut, jsonErr, jsonCode = invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, jsonCode)
		assert.Empty(t, jsonErr)
		var changedResp daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &changedResp))
		byName = make(map[string]daemon.ServerStatus, len(changedResp.Servers))
		for _, srv := range changedResp.Servers {
			byName[srv.Name] = srv
		}
		assert.Equal(t, daemon.StateUntrusted, byName["repo-srv"].State)
		assert.Contains(t, byName["repo-srv"].LastError, "re-run")
	})

	t.Run("offline ls redacts query strings from global, untrusted repo HTTP URLs, and cached LastError (S8/R5)", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		rawGlobalURL := "https://mcp.example.com/mcp?api_key=GLOBAL_LS_SECRET"
		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "global-http", "--url", rawGlobalURL,
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		// Seed catalog.json with a raw query-bearing URL in LastError to verify R5 scrubbing.
		loadedCfg, err := config.Load(cfgPath)
		require.NoError(t, err)
		cat := catalog.NewCatalog()
		cat.Servers["global-http"] = catalog.ServerEntry{
			Name:             "global-http",
			StaticConfigHash: catalog.StaticConfigHash(loadedCfg.Servers["global-http"]),
			SyncedAt:         time.Now().UTC(),
			AuthRequired:     true,
			LastError:        "authentication required for " + rawGlobalURL + "; run hub login global-http",
		}
		require.NoError(t, catalog.Save(config.CatalogPath(filepath.Join(runtimeDir, "cache")), cat))

		repoDir := shortTempDir(t, "mcphub-ls-redact-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		require.NoError(t, os.WriteFile(
			filepath.Join(repoDir, config.RepoConfigFileName),
			[]byte("[servers.repo-http]\ntransport = \"http\"\nurl = \"https://repo.example.com/mcp?token=REPO_LS_SECRET\"\n"),
			0o600,
		))
		t.Chdir(repoDir)

		tableOut, stderr, code := invokeRun(context.Background(), []string{"ls"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.NotContains(t, tableOut, "GLOBAL_LS_SECRET")
		assert.NotContains(t, tableOut, "REPO_LS_SECRET")
		assert.Contains(t, tableOut, "https://mcp.example.com/mcp")

		stdout, stderr, code := invokeRun(context.Background(), []string{"ls", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.NotContains(t, stdout, "GLOBAL_LS_SECRET")
		assert.NotContains(t, stdout, "REPO_LS_SECRET")

		var resp daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &resp))
		byName := make(map[string]daemon.ServerStatus, len(resp.Servers))
		for _, srv := range resp.Servers {
			byName[srv.Name] = srv
		}
		assert.Equal(t, "https://mcp.example.com/mcp", byName["global-http"].URL)
		assert.Contains(t, byName["global-http"].LastError, "https://mcp.example.com/mcp")
		assert.NotContains(t, byName["global-http"].LastError, "GLOBAL_LS_SECRET")
		assert.Equal(t, "https://repo.example.com/mcp", byName["repo-http"].URL)
	})

	t.Run("offline ls ignores forbidden repo policy without breaking global servers", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)
		_, stderr, code := invokeRun(context.Background(), []string{"add", "global-srv", "--", "/bin/echo"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		badRepo := shortTempDir(t, "mcphub-bad-repo-*")
		require.NoError(t, os.Mkdir(filepath.Join(badRepo, ".git"), 0o700))
		require.NoError(t, os.WriteFile(
			filepath.Join(badRepo, config.RepoConfigFileName),
			[]byte("[policy]\ndefault_destructive = \"allow\"\n"),
			0o600,
		))
		t.Chdir(badRepo)

		stdout, stderr, code := invokeRun(context.Background(), []string{"ls", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		var resp daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &resp))
		require.Len(t, resp.Servers, 1)
		assert.Equal(t, "global-srv", resp.Servers[0].Name)
	})
}

func TestParseLogLevel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw     string
		want    slog.Level
		wantErr bool
	}{
		{raw: "debug", want: slog.LevelDebug},
		{raw: "INFO", want: slog.LevelInfo},
		{raw: " warn ", want: slog.LevelWarn},
		{raw: "error", want: slog.LevelError},
		{raw: "trace", wantErr: true},
		{raw: "", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.raw, func(t *testing.T) {
			t.Parallel()
			got, err := parseLogLevel(tc.raw)
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestParseDaemonArgs(t *testing.T) {
	t.Parallel()

	t.Run("positive cases", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name         string
			args         []string
			wantLevel    slog.Level
			wantListen   string
			wantOverride bool
		}{
			{
				name:         "defaults without flags",
				args:         nil,
				wantLevel:    slog.LevelInfo,
				wantListen:   "",
				wantOverride: false,
			},
			{
				name:         "ephemeral IPv4 loopback listen",
				args:         []string{"--listen", "127.0.0.1:0"},
				wantLevel:    slog.LevelInfo,
				wantListen:   "127.0.0.1:0",
				wantOverride: true,
			},
			{
				name:         "IPv6 loopback listen with log level",
				args:         []string{"--log-level", "warn", "--listen", "[::1]:8765"},
				wantLevel:    slog.LevelWarn,
				wantListen:   "[::1]:8765",
				wantOverride: true,
			},
			{
				name:         "localhost listen trims outer spaces",
				args:         []string{"--listen", " localhost:8787 "},
				wantLevel:    slog.LevelInfo,
				wantListen:   "localhost:8787",
				wantOverride: true,
			},
			{
				name:         "explicit empty --listen overrides config to disable listener",
				args:         []string{"--listen", ""},
				wantLevel:    slog.LevelInfo,
				wantListen:   "",
				wantOverride: true,
			},
			{
				name:         "explicit whitespace --listen overrides config to disable listener",
				args:         []string{"--listen", "   "},
				wantLevel:    slog.LevelInfo,
				wantListen:   "",
				wantOverride: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var outBuf, errBuf bytes.Buffer
				got, code, done := parseDaemonArgs(tc.args, appIO{
					stdin:  strings.NewReader(""),
					stdout: &outBuf,
					stderr: &errBuf,
				})
				assert.False(t, done)
				assert.Equal(t, exitOK, code)
				assert.Equal(t, tc.wantLevel, got.level)
				assert.Equal(t, tc.wantListen, got.listenAddr)
				assert.Equal(t, tc.wantOverride, got.listenAddrOverride)
				assert.Empty(t, outBuf.String())
				assert.Empty(t, errBuf.String())
			})
		}
	})

	t.Run("negative cases", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name          string
			args          []string
			wantCode      int
			wantStderrSub string
		}{
			{
				name:          "non-loopback 0.0.0.0 rejected",
				args:          []string{"--listen", "0.0.0.0:8080"},
				wantCode:      exitUsage,
				wantStderrSub: "invalid --listen",
			},
			{
				name:          "wildcard port without host rejected",
				args:          []string{"--listen", ":8080"},
				wantCode:      exitUsage,
				wantStderrSub: "explicit loopback host",
			},
			{
				name:          "IPv6 wildcard rejected",
				args:          []string{"--listen", "[::]:8080"},
				wantCode:      exitUsage,
				wantStderrSub: "IPv6 loopback",
			},
			{
				name:          "LAN IP rejected",
				args:          []string{"--listen", "192.168.1.5:8080"},
				wantCode:      exitUsage,
				wantStderrSub: "not a loopback address",
			},
			{
				name:          "missing port rejected",
				args:          []string{"--listen", "127.0.0.1"},
				wantCode:      exitUsage,
				wantStderrSub: "invalid --listen",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var outBuf, errBuf bytes.Buffer
				_, code, done := parseDaemonArgs(tc.args, appIO{
					stdin:  strings.NewReader(""),
					stdout: &outBuf,
					stderr: &errBuf,
				})
				assert.True(t, done)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, outBuf.String())
				assert.Contains(t, errBuf.String(), tc.wantStderrSub)
				assert.Contains(t, errBuf.String(), "--listen")
			})
		}
	})
}

func TestRunDaemon(t *testing.T) {
	t.Run("runs foreground daemon until context cancel", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var outBuf, errBuf bytes.Buffer
		var mu sync.Mutex
		codeCh := make(chan int, 1)
		go func() {
			var localOut, localErr bytes.Buffer
			code := run(ctx, []string{"daemon", "--log-level", "debug"}, appIO{
				stdin:  strings.NewReader(""),
				stdout: &localOut,
				stderr: &localErr,
			})
			mu.Lock()
			outBuf.Write(localOut.Bytes())
			errBuf.Write(localErr.Bytes())
			mu.Unlock()
			codeCh <- code
		}()

		client := daemon.NewClient(config.SocketPath(runtimeDir))
		require.Eventually(t, func() bool {
			health, err := client.Health(context.Background())
			return err == nil && health.Status == "ok"
		}, 5*time.Second, 25*time.Millisecond)

		cancel()
		select {
		case code := <-codeCh:
			assert.Equal(t, exitOK, code)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "timed out waiting for runDaemon to exit")
		}

		mu.Lock()
		defer mu.Unlock()
		assert.Empty(t, outBuf.String())
		assert.Contains(t, errBuf.String(), "func=main.runDaemon")
		assert.Contains(t, errBuf.String(), "daemon stopped")
	})

	t.Run("--listen enables loopback HTTP and --listen empty disables config daemon.listen", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		// 1. --listen 127.0.0.1:0 enables loopback TCP listener, writes 0600 http.token, and never logs the token.
		ctx1, cancel1 := context.WithCancel(context.Background())
		defer cancel1()
		var outBuf1, errBuf1 bytes.Buffer
		var mu1 sync.Mutex
		codeCh1 := make(chan int, 1)
		go func() {
			var localOut, localErr bytes.Buffer
			code := run(ctx1, []string{"daemon", "--listen", "127.0.0.1:0"}, appIO{
				stdin:  strings.NewReader(""),
				stdout: &localOut,
				stderr: &localErr,
			})
			mu1.Lock()
			outBuf1.Write(localOut.Bytes())
			errBuf1.Write(localErr.Bytes())
			mu1.Unlock()
			codeCh1 <- code
		}()

		client := daemon.NewClient(config.SocketPath(runtimeDir))
		var health *daemon.HealthResponse
		require.Eventually(t, func() bool {
			h, err := client.Health(context.Background())
			if err != nil || h.Status != "ok" {
				return false
			}
			health = h
			return true
		}, 5*time.Second, 25*time.Millisecond)

		require.NotNil(t, health)
		assert.NotEmpty(t, health.HTTPListenAddr)
		assert.Equal(t, config.HTTPTokenPath(runtimeDir), health.HTTPTokenPath)

		tokBytes, err := os.ReadFile(health.HTTPTokenPath)
		require.NoError(t, err)
		token := strings.TrimSpace(string(tokBytes))
		require.Len(t, token, 64)

		cancel1()
		select {
		case code := <-codeCh1:
			assert.Equal(t, exitOK, code)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "timed out waiting for runDaemon --listen to exit")
		}

		_, statErr := os.Stat(health.HTTPTokenPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
		mu1.Lock()
		assert.Empty(t, outBuf1.String())
		assert.Contains(t, errBuf1.String(), health.HTTPListenAddr)
		assert.Contains(t, errBuf1.String(), health.HTTPTokenPath)
		assert.NotContains(t, errBuf1.String(), token)
		mu1.Unlock()

		// 2. --listen "" explicitly disables [daemon].listen configured in config.toml.
		cfg := config.Default()
		cfg.Daemon.Listen = "127.0.0.1:0"
		require.NoError(t, config.Save(cfgPath, cfg))

		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		codeCh2 := make(chan int, 1)
		go func() {
			var localOut, localErr bytes.Buffer
			codeCh2 <- run(ctx2, []string{"daemon", "--listen", ""}, appIO{
				stdin:  strings.NewReader(""),
				stdout: &localOut,
				stderr: &localErr,
			})
		}()

		var disabledHealth *daemon.HealthResponse
		require.Eventually(t, func() bool {
			h, err := client.Health(context.Background())
			if err != nil || h.Status != "ok" {
				return false
			}
			disabledHealth = h
			return true
		}, 5*time.Second, 25*time.Millisecond)

		assert.Empty(t, disabledHealth.HTTPListenAddr)
		assert.Empty(t, disabledHealth.HTTPTokenPath)

		cancel2()
		select {
		case code := <-codeCh2:
			assert.Equal(t, exitOK, code)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "timed out waiting for runDaemon --listen '' to exit")
		}
	})

	t.Run("negative cases", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		stdout, stderr, code := invokeRun(context.Background(), []string{"daemon", "--log-level", "verbose"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "invalid --log-level")

		stdout, stderr, code = invokeRun(context.Background(), []string{"daemon", "--listen", "0.0.0.0:8080"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "invalid --listen")

		stdout, stderr, code = invokeRun(context.Background(), []string{"daemon", "--listen", ":8080"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "invalid --listen")

		stdout, stderr, code = invokeRun(context.Background(), []string{"daemon", "--unknown"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "flag provided but not defined")

		stdout, stderr, code = invokeRun(context.Background(), []string{"daemon", "extra"})
		assert.Equal(t, exitUsage, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, `unexpected argument "extra"`)

		// Already-running daemon causes exit 1.
		_ = startInProcessDaemon(t, runtimeDir, cfgPath, Version)
		stdout, stderr, code = invokeRun(context.Background(), []string{"daemon"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "daemon already running")

		// Invalid config fails daemon.New cleanly with exit 1.
		badRuntime := shortTempDir(t, "mcphub-bad-*")
		badCfg := filepath.Join(badRuntime, "bad.toml")
		require.NoError(t, os.WriteFile(badCfg, []byte("broken = [toml"), 0o600))
		t.Setenv(config.EnvRuntimeDir, badRuntime)
		t.Setenv(config.EnvConfigPath, badCfg)
		t.Setenv(config.EnvCacheDir, filepath.Join(badRuntime, "cache"))
		t.Setenv(config.EnvAuthDir, filepath.Join(badRuntime, "auth"))

		stdout, stderr, code = invokeRun(context.Background(), []string{"daemon"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "the daemon failed")
	})
}

func TestRunStdio(t *testing.T) {
	t.Run("negative flags and mode fail fast with zero stdout output", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)

		tests := []struct {
			name          string
			args          []string
			wantCode      int
			wantStderrSub string
		}{
			{
				name:          "unsupported mode",
				args:          []string{"stdio", "--mode", "search"},
				wantCode:      exitUsage,
				wantStderrSub: `unsupported --mode "search"`,
			},
			{
				name:          "unknown flag",
				args:          []string{"stdio", "--bad"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:          "unexpected positional argument",
				args:          []string{"stdio", "extra"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "extra"`,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, stdout, "hub stdio must never write errors to stdout")
				assert.Contains(t, stderr, tc.wantStderrSub)
			})
		}
	})

	t.Run("version mismatch fails with zero stdout output", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		_ = startInProcessDaemon(t, runtimeDir, cfgPath, "other-version-9.9.9")

		stdout, stderr, code := invokeRun(context.Background(), []string{"stdio", "--mode", "passthrough"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "does not match")
	})

	t.Run("in-process stdio bridges real MCP session and exits cleanly on stdin EOF", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		_ = startInProcessDaemon(t, runtimeDir, cfgPath, Version)

		clientToHubR, clientToHubW := io.Pipe()
		hubToClientR, hubToClientW := io.Pipe()
		t.Cleanup(func() {
			_ = clientToHubR.Close()
			_ = clientToHubW.Close()
			_ = hubToClientR.Close()
			_ = hubToClientW.Close()
		})

		var stderrBuf bytes.Buffer
		codeCh := make(chan int, 1)
		go func() {
			code := run(context.Background(), []string{"stdio", "--mode", "passthrough"}, appIO{
				stdin:  clientToHubR,
				stdout: hubToClientW,
				stderr: &stderrBuf,
			})
			_ = hubToClientW.Close()
			codeCh <- code
		}()

		client := mcp.NewClient(&mcp.Implementation{Name: "unit-client", Version: "1.0"}, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		session, err := client.Connect(ctx, &mcp.IOTransport{
			Reader: hubToClientR,
			Writer: clientToHubW,
		}, nil)
		require.NoError(t, err)

		toolsRes, err := session.ListTools(ctx, nil)
		require.NoError(t, err)
		assert.Empty(t, toolsRes.Tools)

		// Closing the client session closes clientToHubW, triggering stdin EOF and half-close.
		require.NoError(t, session.Close())

		select {
		case code := <-codeCh:
			assert.Equal(t, exitOK, code)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "timed out waiting for in-process hub stdio to exit")
		}
		assert.Empty(t, stderrBuf.String())
	})

	t.Run("in-process stdio --mode meta serves 4 meta-tools and exits cleanly on stdin EOF", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		_ = startInProcessDaemon(t, runtimeDir, cfgPath, Version)

		clientToHubR, clientToHubW := io.Pipe()
		hubToClientR, hubToClientW := io.Pipe()
		t.Cleanup(func() {
			_ = clientToHubR.Close()
			_ = clientToHubW.Close()
			_ = hubToClientR.Close()
			_ = hubToClientW.Close()
		})

		var stderrBuf bytes.Buffer
		codeCh := make(chan int, 1)
		go func() {
			code := run(context.Background(), []string{"stdio", "--mode", "meta"}, appIO{
				stdin:  clientToHubR,
				stdout: hubToClientW,
				stderr: &stderrBuf,
			})
			_ = hubToClientW.Close()
			codeCh <- code
		}()

		client := mcp.NewClient(&mcp.Implementation{Name: "unit-meta-client", Version: "1.0"}, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		session, err := client.Connect(ctx, &mcp.IOTransport{
			Reader: hubToClientR,
			Writer: clientToHubW,
		}, nil)
		require.NoError(t, err)

		toolsRes, err := session.ListTools(ctx, nil)
		require.NoError(t, err)
		names := make([]string, 0, len(toolsRes.Tools))
		for _, tool := range toolsRes.Tools {
			names = append(names, tool.Name)
		}
		assert.ElementsMatch(t, []string{"discover_tools", "call_read", "call_write", "call_destructive"}, names)

		require.NoError(t, session.Close())

		select {
		case code := <-codeCh:
			assert.Equal(t, exitOK, code)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "timed out waiting for in-process hub stdio --mode meta to exit")
		}
		assert.Empty(t, stderrBuf.String())
	})
}

type fakeBridgeConn struct {
	readBuf        *io.PipeReader
	readWriter     *io.PipeWriter
	writeBuf       bytes.Buffer
	writeMu        sync.Mutex
	closeWriteHook func() error
	readErr        error
	writeErr       error
	closeOnce      sync.Once
	closed         chan struct{}
}

func newFakeBridgeConn(onCloseWrite func(respW *io.PipeWriter) error) *fakeBridgeConn {
	r, w := io.Pipe()
	c := &fakeBridgeConn{
		readBuf:    r,
		readWriter: w,
		closed:     make(chan struct{}),
	}
	c.closeWriteHook = func() error {
		if onCloseWrite != nil {
			return onCloseWrite(w)
		}
		return w.Close()
	}
	return c
}

func (c *fakeBridgeConn) Read(p []byte) (int, error) {
	if c.readErr != nil {
		return 0, c.readErr
	}
	return c.readBuf.Read(p)
}

func (c *fakeBridgeConn) Write(p []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.writeBuf.Write(p)
}

func (c *fakeBridgeConn) CloseWrite() error {
	return c.closeWriteHook()
}

func (c *fakeBridgeConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		_ = c.readWriter.Close()
		_ = c.readBuf.Close()
	})
	return nil
}

func TestBridgeStdio(t *testing.T) {
	t.Parallel()

	t.Run("half-close flushes trailing daemon response after stdin EOF", func(t *testing.T) {
		t.Parallel()
		conn := newFakeBridgeConn(func(respW *io.PipeWriter) error {
			go func() {
				_, _ = io.WriteString(respW, "trailing-response\n")
				_ = respW.Close()
			}()
			return nil
		})

		var stdout bytes.Buffer
		err := bridgeStdio(context.Background(), strings.NewReader("request-payload\n"), &stdout, conn)
		require.NoError(t, err)
		assert.Equal(t, "trailing-response\n", stdout.String())
		assert.Equal(t, "request-payload\n", conn.writeBuf.String())
	})

	t.Run("daemon read error returns wrapped error", func(t *testing.T) {
		t.Parallel()
		conn := newFakeBridgeConn(nil)
		conn.readErr = errors.New("socket reset")

		var stdout bytes.Buffer
		err := bridgeStdio(context.Background(), strings.NewReader(""), &stdout, conn)
		assert.ErrorContains(t, err, "socket reset")
	})

	t.Run("stdin write error returns wrapped error", func(t *testing.T) {
		t.Parallel()
		conn := newFakeBridgeConn(nil)
		conn.writeErr = errors.New("broken upstream write")

		var stdout bytes.Buffer
		err := bridgeStdio(context.Background(), strings.NewReader("data"), &stdout, conn)
		assert.ErrorContains(t, err, "broken upstream write")
	})

	t.Run("context cancellation exits cleanly", func(t *testing.T) {
		t.Parallel()
		conn := newFakeBridgeConn(func(_ *io.PipeWriter) error { return nil })
		stdinR, stdinW := io.Pipe()
		t.Cleanup(func() {
			_ = stdinW.Close()
			_ = stdinR.Close()
		})

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- bridgeStdio(ctx, stdinR, io.Discard, conn)
		}()

		cancel()
		select {
		case err := <-errCh:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			require.FailNow(t, "timed out waiting for bridgeStdio cancellation")
		}
	})

	t.Run("daemon EOF while stdin still open exits without blocking on stdin", func(t *testing.T) {
		t.Parallel()
		conn := newFakeBridgeConn(nil)
		stdinR, stdinW := io.Pipe()
		t.Cleanup(func() {
			_ = stdinW.Close()
			_ = stdinR.Close()
		})

		require.NoError(t, conn.readWriter.Close())

		var stdout bytes.Buffer
		err := bridgeStdio(context.Background(), stdinR, &stdout, conn)
		assert.NoError(t, err)
	})
}
