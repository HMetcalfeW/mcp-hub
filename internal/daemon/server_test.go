package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

func TestDaemonNew(t *testing.T) {
	t.Run("defaults resolve from env and missing config loads empty", func(t *testing.T) {
		runtimeDir := shortTempDir(t)
		cfgPath := filepath.Join(runtimeDir, "nonexistent.toml")
		t.Setenv(config.EnvRuntimeDir, runtimeDir)
		t.Setenv(config.EnvConfigPath, cfgPath)

		d, err := New(Options{})
		require.NoError(t, err)
		assert.Equal(t, runtimeDir, d.runtimeDir)
		assert.Equal(t, cfgPath, d.configPath)
		assert.Equal(t, "dev", d.version)
		assert.Empty(t, d.configSnapshot().Servers)
	})

	t.Run("invalid initial config returns error", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := filepath.Join(runtimeDir, "bad.toml")
		require.NoError(t, os.WriteFile(cfgPath, []byte("not = [valid toml"), 0o600))

		_, err := New(Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
		})
		assert.ErrorIs(t, err, config.ErrInvalidConfig)
	})
}

func TestDaemonRunPermissionsAndConflicts(t *testing.T) {
	t.Parallel()

	t.Run("cleans stale api.sock, enforces 0700 dir and 0600 socket, blocks duplicate daemon", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		staleSock := config.SocketPath(runtimeDir)
		require.NoError(t, os.WriteFile(staleSock, []byte("stale"), 0o600))

		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		dirInfo, err := os.Stat(runtimeDir)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())

		sockInfo, err := os.Stat(sockPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), sockInfo.Mode().Perm())

		// Second daemon targeting the same runtimeDir fails immediately with ErrAlreadyRunning.
		d2, err := New(Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath})
		require.NoError(t, err)
		err = d2.Run(context.Background())
		assert.ErrorIs(t, err, ErrAlreadyRunning)
	})

	t.Run("canceled context before Run fails without binding", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		d, err := New(Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		assert.ErrorIs(t, d.Run(ctx), context.Canceled)
	})

	t.Run("socket path blocked by non-empty directory returns error", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		sockDir := config.SocketPath(runtimeDir)
		require.NoError(t, os.MkdirAll(filepath.Join(sockDir, "nested"), 0o700))

		d, err := New(Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath})
		require.NoError(t, err)
		assert.Error(t, d.Run(context.Background()))
	})
}

func TestHTTPMethodsAndValidation(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.2.3",
	})

	httpClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
			},
		},
	}
	t.Cleanup(httpClient.CloseIdleConnections)

	tests := []struct {
		name           string
		method         string
		path           string
		headers        map[string]string
		wantStatus     int
		wantHeaderKey  string
		wantHeaderVal  string
		wantErrContain string
	}{
		{
			name:          "POST /v1/health rejected 405",
			method:        http.MethodPost,
			path:          "/v1/health",
			wantStatus:    http.StatusMethodNotAllowed,
			wantHeaderKey: "Allow",
			wantHeaderVal: http.MethodGet,
		},
		{
			name:          "POST /v1/servers rejected 405",
			method:        http.MethodPost,
			path:          "/v1/servers",
			wantStatus:    http.StatusMethodNotAllowed,
			wantHeaderKey: "Allow",
			wantHeaderVal: http.MethodGet,
		},
		{
			name:          "GET /v1/reload rejected 405",
			method:        http.MethodGet,
			path:          "/v1/reload",
			wantStatus:    http.StatusMethodNotAllowed,
			wantHeaderKey: "Allow",
			wantHeaderVal: http.MethodPost,
		},
		{
			name:          "POST /v1/mcp rejected 405",
			method:        http.MethodPost,
			path:          "/v1/mcp",
			wantStatus:    http.StatusMethodNotAllowed,
			wantHeaderKey: "Allow",
			wantHeaderVal: http.MethodGet,
		},
		{
			name:          "GET /v1/mcp missing upgrade headers rejected 426",
			method:        http.MethodGet,
			path:          "/v1/mcp",
			wantStatus:    http.StatusUpgradeRequired,
			wantHeaderKey: "Upgrade",
			wantHeaderVal: UpgradeProtocol,
		},
		{
			name:   "GET /v1/mcp wrong upgrade protocol rejected 426",
			method: http.MethodGet,
			path:   "/v1/mcp",
			headers: map[string]string{
				"Connection": "Upgrade",
				"Upgrade":    "websocket",
			},
			wantStatus:    http.StatusUpgradeRequired,
			wantHeaderKey: "Upgrade",
			wantHeaderVal: UpgradeProtocol,
		},
		{
			name:   "GET /v1/mcp unknown mode rejected 400",
			method: http.MethodGet,
			path:   "/v1/mcp",
			headers: map[string]string{
				"Connection": "keep-alive, Upgrade",
				"Upgrade":    UpgradeProtocol,
				HeaderMode:   "unknown-mode",
			},
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "unsupported mode",
		},
		{
			name:   "GET /v1/mcp mismatched version rejected 409",
			method: http.MethodGet,
			path:   "/v1/mcp",
			headers: map[string]string{
				"Connection":  "Upgrade",
				"Upgrade":     UpgradeProtocol,
				HeaderMode:    ModePassthrough,
				HeaderVersion: "9.9.9",
			},
			wantStatus:     http.StatusConflict,
			wantErrContain: "does not match",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			req, err := http.NewRequestWithContext(ctx, tc.method, "http://unix"+tc.path, http.NoBody)
			require.NoError(t, err)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}

			resp, err := httpClient.Do(req)
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, tc.wantStatus, resp.StatusCode)
			if tc.wantHeaderKey != "" {
				assert.Equal(t, tc.wantHeaderVal, resp.Header.Get(tc.wantHeaderKey))
			}

			var errResp ErrorResponse
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&errResp))
			assert.NotEmpty(t, errResp.Error)
			if tc.wantErrContain != "" {
				assert.Contains(t, errResp.Error, tc.wantErrContain)
			}
		})
	}
}

func TestHTTPReloadEvictsChangedAndRemovedSharedServers(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	initialCfg := &config.Config{
		Servers: map[string]config.ServerConfig{
			"keep":   mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "keep-v1"),
			"change": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "change-v1"),
			"drop":   mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "drop-v1"),
			"broken": mockUpstreamConfig(config.ScopeSession, "fail"),
		},
	}
	cfgPath := writeTestConfig(t, runtimeDir, initialCfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	// Start a session so all 3 shared upstreams are spawned and "broken" records an error.
	sess1 := dialTestMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Version:    "1.0.0",
	})
	keep1 := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "keep__valid_tool"))
	change1 := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "change__valid_tool"))
	drop1 := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "drop__valid_tool"))
	assert.Equal(t, "change-v1", change1.Tag)
	require.NoError(t, sess1.Close())

	// Update config: keep unchanged, change args of "change", drop "drop" & "broken", add "added".
	updatedCfg := &config.Config{
		Servers: map[string]config.ServerConfig{
			"keep":   mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "keep-v1"),
			"change": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "change-v2"),
			"added":  mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "added-v1"),
		},
	}
	require.NoError(t, config.Save(cfgPath, updatedCfg))

	apiClient := NewClient(sockPath)
	reloadResp, err := apiClient.Reload(ctx)
	require.NoError(t, err)
	assert.Equal(t, "ok", reloadResp.Status)
	assert.Equal(t, 3, reloadResp.ServerCount)
	assert.Equal(t, []string{"change", "drop"}, reloadResp.EvictedShared)

	// Evicted shared servers exited; unchanged shared server remained alive with same PID.
	waitForProcessGone(t, drop1.PID)
	waitForProcessGone(t, change1.PID)
	require.NoError(t, syscall.Kill(keep1.PID, 0))

	// New session sees same PID for "keep", new PID + new tag for "change", and "added".
	sess2 := dialTestMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Version:    "1.0.0",
	})
	keep2 := decodeRichPayload(t, mustCallTool(ctx, t, sess2, "keep__valid_tool"))
	change2 := decodeRichPayload(t, mustCallTool(ctx, t, sess2, "change__valid_tool"))
	added2 := decodeRichPayload(t, mustCallTool(ctx, t, sess2, "added__valid_tool"))
	assert.Equal(t, keep1.PID, keep2.PID)
	assert.NotEqual(t, change1.PID, change2.PID)
	assert.Equal(t, "change-v2", change2.Tag)
	assert.Equal(t, "added-v1", added2.Tag)

	// Broken TOML reload must return 400 and keep the previously active valid config untouched.
	require.NoError(t, os.WriteFile(cfgPath, []byte("servers = [broken"), 0o600))
	_, err = apiClient.Reload(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "400")

	serversResp, err := apiClient.Servers(ctx, "")
	require.NoError(t, err)
	assert.Len(t, serversResp.Servers, 3)
}

func TestHTTPReloadSwapsConfigFirstAndSurvivesShortRequestTimeout(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	initialCfg := &config.Config{
		Servers: map[string]config.ServerConfig{
			"slow": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "v1", "--close-delay-ms", "400"),
		},
	}
	cfgPath := writeTestConfig(t, runtimeDir, initialCfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	// Spawn v1 shared upstream and record its PID.
	sess1 := dialTestMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Version:    "1.0.0",
	})
	v1 := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "slow__valid_tool"))
	assert.Equal(t, "v1", v1.Tag)
	require.NoError(t, sess1.Close())

	// Update config to v2 plus a brand-new server so config swap visibility is observable
	// immediately even while v1 is still shutting down.
	updatedCfg := &config.Config{
		Servers: map[string]config.ServerConfig{
			"slow":  mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "v2"),
			"added": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "added-v2"),
		},
	}
	require.NoError(t, config.Save(cfgPath, updatedCfg))

	// Issue POST /v1/reload with a 100ms client timeout (shorter than v1's 400ms close delay).
	// Reload must swap config first and complete eviction under a daemon-owned context.
	apiClient := NewClient(sockPath)
	shortCtx, shortCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer shortCancel()
	_, reloadErr := apiClient.Reload(shortCtx)
	require.ErrorIs(t, reloadErr, context.DeadlineExceeded)

	// New config is already active while v1 is still shutting down.
	serversResp, err := apiClient.Servers(ctx, "")
	require.NoError(t, err)
	assert.Len(t, serversResp.Servers, 2)

	// A concurrent /v1/mcp session dialed immediately during eviction must spawn v2, never v1.
	sess2 := dialTestMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Version:    "1.0.0",
	})
	v2 := decodeRichPayload(t, mustCallTool(ctx, t, sess2, "slow__valid_tool"))
	added := decodeRichPayload(t, mustCallTool(ctx, t, sess2, "added__valid_tool"))
	assert.Equal(t, "v2", v2.Tag)
	assert.NotEqual(t, v1.PID, v2.PID)
	assert.Equal(t, "added-v2", added.Tag)

	// Old v1 shared process must still be evicted completely despite the canceled HTTP request.
	waitForProcessGone(t, v1.PID)
}

func TestDaemonHTTPServerTimeouts(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	d, err := New(Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath, Version: "1.0.0"})
	require.NoError(t, err)

	srv := d.newHTTPServer()
	assert.Equal(t, readHeaderTimeout, srv.ReadHeaderTimeout)
	assert.Equal(t, idleTimeout, srv.IdleTimeout)
}

func TestHTTPMCPPipelinedBytesPreserved(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	conn, err := (&net.Dialer{}).DialContext(context.Background(), "unix", sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))

	initReq := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"pipelined","version":"1.0"}}}` + "\n"
	rawReq := "GET /v1/mcp HTTP/1.1\r\n" +
		"Host: unix\r\n" +
		"Connection: keep-alive, Upgrade\r\n" +
		"Upgrade: MCP-JSONRPC\r\n\r\n" +
		initReq

	_, err = conn.Write([]byte(rawReq))
	require.NoError(t, err)

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	assert.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
	assert.Equal(t, UpgradeProtocol, resp.Header.Get("Upgrade"))

	line, err := br.ReadString('\n')
	require.NoError(t, err)
	assert.Contains(t, line, `"id":1`)
	assert.Contains(t, line, `"result"`)
	assert.Contains(t, line, `"mcp-hub"`)
}

func TestHandleMCPEdgeResponses(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	d, err := New(Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath, Version: "1.0.0"})
	require.NoError(t, err)

	t.Run("non-hijacker ResponseWriter returns 500", func(t *testing.T) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/mcp", http.NoBody)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", UpgradeProtocol)
		rec := httptest.NewRecorder()

		d.handleMCP(rec, req)
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
	})

	t.Run("shutting down daemon rejects /v1/mcp with 503", func(t *testing.T) {
		d.closeActiveConns()
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/mcp", http.NoBody)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", UpgradeProtocol)
		rec := httptest.NewRecorder()

		d.handleMCP(rec, req)
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	})
}

func TestDaemonGracefulShutdown(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := &config.Config{
		Servers: map[string]config.ServerConfig{
			"sess": mockUpstreamConfig(config.ScopeSession, "rich"),
			"shr":  mockUpstreamConfig(config.ScopeShared, "rich"),
		},
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, cancelDaemon, errCh := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath})
	sessInfo := decodeRichPayload(t, mustCallTool(ctx, t, sess, "sess__valid_tool"))
	shrInfo := decodeRichPayload(t, mustCallTool(ctx, t, sess, "shr__valid_tool"))

	// Trigger graceful daemon shutdown while an MCP session is active.
	cancelDaemon()

	select {
	case runErr := <-errCh:
		require.NoError(t, runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for graceful daemon shutdown")
	}

	// Both upstreams must be terminated and api.sock must be removed.
	waitForProcessGone(t, sessInfo.PID)
	waitForProcessGone(t, shrInfo.PID)

	_, statErr := os.Stat(sockPath)
	assert.True(t, os.IsNotExist(statErr), "api.sock should be removed on shutdown")
}

func mustCallTool(ctx context.Context, t *testing.T, sess *mcp.ClientSession, name string) *mcp.CallToolResult {
	t.Helper()
	res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: name})
	require.NoError(t, err)
	return res
}
