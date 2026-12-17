package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

func TestDaemonNew(t *testing.T) {
	t.Run("defaults resolve from env and missing config loads empty", func(t *testing.T) {
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		cfgPath := filepath.Join(runtimeDir, "nonexistent.toml")
		t.Setenv(config.EnvRuntimeDir, runtimeDir)
		t.Setenv(config.EnvConfigPath, cfgPath)
		t.Setenv(config.EnvCacheDir, cacheDir)

		d, err := New(Options{})
		require.NoError(t, err)
		assert.Equal(t, runtimeDir, d.runtimeDir)
		assert.Equal(t, cfgPath, d.configPath)
		assert.Equal(t, cacheDir, d.cacheDir)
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
			CacheDir:   filepath.Join(runtimeDir, "cache"),
		})
		assert.ErrorIs(t, err, config.ErrInvalidConfig)
	})

	t.Run("corrupt initial catalog falls back to empty catalog", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		require.NoError(t, os.MkdirAll(cacheDir, 0o700))
		require.NoError(t, os.WriteFile(config.CatalogPath(cacheDir), []byte("{corrupt"), 0o600))
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		d, err := New(Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   cacheDir,
		})
		require.NoError(t, err)
		assert.Empty(t, d.catalogSnapshot().Servers)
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
		d2, err := New(Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath, CacheDir: filepath.Join(runtimeDir, "cache")})
		require.NoError(t, err)
		err = d2.Run(context.Background())
		assert.ErrorIs(t, err, ErrAlreadyRunning)
	})

	t.Run("canceled context before Run fails without binding", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		d, err := New(Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath, CacheDir: filepath.Join(runtimeDir, "cache")})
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

		d, err := New(Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath, CacheDir: filepath.Join(runtimeDir, "cache")})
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
		body           string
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
			name:          "GET /v1/sync rejected 405",
			method:        http.MethodGet,
			path:          "/v1/sync",
			wantStatus:    http.StatusMethodNotAllowed,
			wantHeaderKey: "Allow",
			wantHeaderVal: http.MethodPost,
		},
		{
			name:          "GET /v1/tools/discover rejected 405",
			method:        http.MethodGet,
			path:          "/v1/tools/discover",
			wantStatus:    http.StatusMethodNotAllowed,
			wantHeaderKey: "Allow",
			wantHeaderVal: http.MethodPost,
		},
		{
			name:          "GET /v1/tools/call rejected 405",
			method:        http.MethodGet,
			path:          "/v1/tools/call",
			wantStatus:    http.StatusMethodNotAllowed,
			wantHeaderKey: "Allow",
			wantHeaderVal: http.MethodPost,
		},
		{
			name:          "POST /v1/results/res_1 rejected 405",
			method:        http.MethodPost,
			path:          "/v1/results/res_1",
			wantStatus:    http.StatusMethodNotAllowed,
			wantHeaderKey: "Allow",
			wantHeaderVal: http.MethodGet,
		},
		{
			name:           "POST /v1/sync bad JSON rejected 400",
			method:         http.MethodPost,
			path:           "/v1/sync",
			body:           "{bad",
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "invalid JSON",
		},
		{
			name:           "POST /v1/tools/discover bad JSON rejected 400",
			method:         http.MethodPost,
			path:           "/v1/tools/discover",
			body:           "{bad",
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "invalid JSON",
		},
		{
			name:           "POST /v1/tools/call empty body rejected 400",
			method:         http.MethodPost,
			path:           "/v1/tools/call",
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "required",
		},
		{
			name:           "POST /v1/tools/call trailing JSON rejected 400",
			method:         http.MethodPost,
			path:           "/v1/tools/call",
			body:           `{"id":"a__b"}{}`,
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "trailing",
		},
		{
			name:           "POST /v1/tools/call oversized body rejected 400",
			method:         http.MethodPost,
			path:           "/v1/tools/call",
			body:           `{"id":"` + strings.Repeat("a", maxHTTPRequestBytes) + `"}`,
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "exceeds",
		},
		{
			name:           "GET /v1/results/ missing id rejected 400",
			method:         http.MethodGet,
			path:           "/v1/results/",
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "result_id",
		},
		{
			name:           "GET /v1/results/a/b nested path rejected 400",
			method:         http.MethodGet,
			path:           "/v1/results/a/b",
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "result_id",
		},
		{
			name:           "GET /v1/results/res_1 bad offset rejected 400",
			method:         http.MethodGet,
			path:           "/v1/results/res_1?offset=nope",
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "offset",
		},
		{
			name:           "GET /v1/results/res_1 bad max_bytes rejected 400",
			method:         http.MethodGet,
			path:           "/v1/results/res_1?max_bytes=nope",
			wantStatus:     http.StatusBadRequest,
			wantErrContain: "max_bytes",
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

			var reqBody io.Reader = http.NoBody
			if tc.body != "" {
				reqBody = strings.NewReader(tc.body)
			}
			req, err := http.NewRequestWithContext(ctx, tc.method, "http://unix"+tc.path, reqBody)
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
	d, err := New(Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		Version:    "1.0.0",
	})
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
	d, err := New(Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		Version:    "1.0.0",
	})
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

func TestHTTPReloadF10SpecGuardedEvictionAndCatalogTTLReload(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	initialCfg := config.Default()
	initialCfg.Policy.ResultCacheTTL = "5m"
	initialCfg.Servers["a_slow"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "slow-v1", "--close-delay-ms", "400")
	initialCfg.Servers["b_target"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "target-v1")
	cfgPath := writeTestConfig(t, runtimeDir, initialCfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Start v1 shared upstreams for both a_slow and b_target.
	sess1 := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "1.0.0"})
	slowV1 := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "a_slow__valid_tool"))
	targetV1 := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "b_target__valid_tool"))
	assert.Equal(t, "target-v1", targetV1.Tag)
	require.NoError(t, sess1.Close())

	// Update both servers to v2 and shorten result_cache_ttl to 150ms.
	updatedCfg := config.Default()
	updatedCfg.Policy.ResultCacheTTL = "150ms"
	updatedCfg.Policy.MaxOutputBytes = 300
	updatedCfg.Servers["a_slow"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "slow-v2")
	updatedCfg.Servers["b_target"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "target-v2")
	updatedCfg.Servers["meta"] = mockUpstreamConfig(config.ScopeShared, "meta")
	require.NoError(t, config.Save(cfgPath, updatedCfg))

	// Pre-populate catalog.json on disk externally so POST /v1/reload must pick it up.
	extCat := catalog.NewCatalog()
	extCat.Servers["b_target"] = catalog.BuildServerEntry("b_target", updatedCfg.Servers["b_target"], []*mcp.Tool{
		{
			Name:        "reloaded_external_tool",
			Description: "loaded from catalog.json on reload",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
	}, time.Now().UTC())
	require.NoError(t, catalog.Save(config.CatalogPath(cacheDir), extCat))

	apiClient := NewClient(sockPath)

	// Start POST /v1/reload concurrently; while it spends ~400ms evicting a_slow(v1),
	// immediately open a new session to spawn b_target(v2) BEFORE eviction reaches b_target.
	reloadDone := make(chan error, 1)
	go func() {
		_, err := apiClient.Reload(ctx)
		reloadDone <- err
	}()

	// Wait until updatedCfg is visible on /v1/servers (proving d.cfg has swapped while a_slow eviction runs).
	require.Eventually(t, func() bool {
		resp, err := apiClient.Servers(ctx, "")
		return err == nil && len(resp.Servers) == 3
	}, 2*time.Second, 15*time.Millisecond)

	sess2 := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "1.0.0"})
	targetV2DuringReload := decodeRichPayload(t, mustCallTool(ctx, t, sess2, "b_target__valid_tool"))
	assert.Equal(t, "target-v2", targetV2DuringReload.Tag)
	assert.NotEqual(t, targetV1.PID, targetV2DuringReload.PID)
	require.NoError(t, sess2.Close())

	// Reload finishes cleanly; F10 EvictSharedIfSpec must NOT have killed targetV2DuringReload!
	require.NoError(t, <-reloadDone)
	waitForProcessGone(t, slowV1.PID)
	waitForProcessGone(t, targetV1.PID)
	require.NoError(t, syscall.Kill(targetV2DuringReload.PID, 0), "F10 must preserve newly started v2 shared upstream")

	sess3 := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "1.0.0"})
	targetV2AfterReload := decodeRichPayload(t, mustCallTool(ctx, t, sess3, "b_target__valid_tool"))
	assert.Equal(t, targetV2DuringReload.PID, targetV2AfterReload.PID)

	// Verify externally written catalog.json was reloaded by POST /v1/reload.
	disc, err := apiClient.DiscoverTools(ctx, DiscoverRequest{Server: "b_target", Query: "reloaded_external_tool"})
	require.NoError(t, err)
	require.NotEmpty(t, disc.Matches)
	assert.Equal(t, "b_target__reloaded_external_tool", disc.Matches[0].ID)

	// Verify corrupt catalog.json on reload logs warning and preserves in-memory catalog.
	require.NoError(t, os.WriteFile(config.CatalogPath(cacheDir), []byte("{not-json"), 0o600))
	_, err = apiClient.Reload(ctx)
	require.NoError(t, err)
	discStill, err := apiClient.DiscoverTools(ctx, DiscoverRequest{Server: "b_target", Query: "reloaded_external_tool"})
	require.NoError(t, err)
	require.NotEmpty(t, discStill.Matches)
	assert.Equal(t, "b_target__reloaded_external_tool", discStill.Matches[0].ID)

	// Verify updated ResultCacheTTL (150ms) expires newly cached overflow results.
	callResp, err := apiClient.CallTool(ctx, ToolCallRequest{
		ID:   "meta__get_items",
		Args: json.RawMessage(`{"count":40}`),
	})
	require.NoError(t, err)
	require.NotEmpty(t, callResp.ResultID)

	_, err = apiClient.GetResult(ctx, callResp.ResultID, ".items | length", 0, 0)
	require.NoError(t, err)

	time.Sleep(220 * time.Millisecond)
	_, err = apiClient.GetResult(ctx, callResp.ResultID, "", 0, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "404")
}

func TestHTTPNewAPIsSyncDiscoverCallResults(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	callCounter := filepath.Join(runtimeDir, "calls.log")

	cfg := config.Default()
	cfg.Policy.MaxOutputBytes = 400
	cfg.Policy.Tools = map[string]string{
		"srv__create_record": config.PolicyAllow,
		"srv__delete_record": config.PolicyDeny,
		"ask__create_record": config.PolicyAsk,
	}
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeSession, "meta", "--call-counter", callCounter)
	cfg.Servers["ask"] = mockUpstreamConfig(config.ScopeShared, "meta")
	cfg.Servers["broken"] = mockUpstreamConfig(config.ScopeSession, "fail")
	opsSrv := mockUpstreamConfig(config.ScopeShared, "meta")
	opsSrv.Profiles = []string{"ops"}
	cfg.Servers["ops_only"] = opsSrv
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	// POST /v1/tools/discover triggers lazy cold sync for unindexed active server without syncing ops_only.
	disc, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "srv", Query: "create"})
	require.NoError(t, err)
	require.NotEmpty(t, disc.Matches)
	assert.Equal(t, "srv__create_record", disc.Matches[0].ID)

	// POST /v1/sync syncs all servers (recording broken's error in /v1/servers).
	syncRep, err := client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	assert.Equal(t, 1, syncRep.Failed)
	assert.Len(t, syncRep.Servers, 4)

	serversResp, err := client.Servers(ctx, "")
	require.NoError(t, err)
	byName := make(map[string]ServerStatus, len(serversResp.Servers))
	for _, s := range serversResp.Servers {
		byName[s.Name] = s
	}
	assert.Equal(t, "error", byName["broken"].State)
	assert.NotEmpty(t, byName["broken"].LastError)

	// POST /v1/tools/call: selective coercion + double-encoded outer args string + session-scoped call.
	writeResp, err := client.CallTool(ctx, ToolCallRequest{
		ID:   "srv__create_record",
		Tier: "write",
		Args: json.RawMessage(`"{\"payload\":\"{\\\"x\\\":1}\",\"tags\":\"[\\\"a\\\",\\\"b\\\"]\",\"content\":\"{\\\"raw\\\":true}\"}"`),
	})
	require.NoError(t, err)
	assert.Equal(t, "write", writeResp.Tier)
	assert.False(t, writeResp.IsError)
	require.NotEmpty(t, writeResp.Content)
	firstBlock, ok := writeResp.Content[0].(map[string]any)
	require.True(t, ok)
	echoed, ok := firstBlock["text"].(string)
	require.True(t, ok)
	var parsedEcho map[string]any
	require.NoError(t, json.Unmarshal([]byte(echoed), &parsedEcho))
	assert.IsType(t, map[string]any{}, parsedEcho["payload"])
	assert.IsType(t, []any{}, parsedEcho["tags"])
	assert.Equal(t, `{"raw":true}`, parsedEcho["content"])

	// POST /v1/tools/call: negative cases (400 bad ID/tier/mismatch, 403 deny/ask, 404 unknown server/tool).
	negCallCases := []struct {
		name       string
		req        ToolCallRequest
		wantStatus string
	}{
		{name: "empty id 400", req: ToolCallRequest{}, wantStatus: "400"},
		{name: "bad id format 400", req: ToolCallRequest{ID: "nodelimiter"}, wantStatus: "400"},
		{name: "invalid tier 400", req: ToolCallRequest{ID: "srv__get_items", Tier: "bogus"}, wantStatus: "400"},
		{name: "negative max_bytes 400", req: ToolCallRequest{ID: "srv__get_items", MaxBytes: -1}, wantStatus: "400"},
		{name: "non-object args 400", req: ToolCallRequest{ID: "srv__get_items", Args: json.RawMessage(`[1,2]`)}, wantStatus: "400"},
		{name: "tier mismatch 400", req: ToolCallRequest{ID: "srv__create_record", Tier: "read"}, wantStatus: "400"},
		{name: "unknown server 404", req: ToolCallRequest{ID: "ghost__tool"}, wantStatus: "404"},
		{name: "out of profile server 404", req: ToolCallRequest{ID: "ops_only__get_items"}, wantStatus: "404"},
		{name: "unknown tool 404", req: ToolCallRequest{ID: "srv__no_such_tool"}, wantStatus: "404"},
		{name: "deny policy 403", req: ToolCallRequest{ID: "srv__delete_record"}, wantStatus: "403"},
		{name: "ask policy fails closed 403", req: ToolCallRequest{ID: "ask__create_record"}, wantStatus: "403"},
	}
	for _, tc := range negCallCases {
		t.Run(tc.name, func(t *testing.T) {
			_, callErr := client.CallTool(ctx, tc.req)
			require.Error(t, callErr)
			assert.Contains(t, callErr.Error(), tc.wantStatus)
		})
	}

	// Overflow JSON result -> test GET /v1/results/{id} error mappings: 400 invalid jq, 400 negative offset, 504 timeout.
	overflowResp, err := client.CallTool(ctx, ToolCallRequest{
		ID:   "srv__get_items",
		Args: json.RawMessage(`{"count":50}`),
	})
	require.NoError(t, err)
	require.NotEmpty(t, overflowResp.ResultID)

	_, err = client.GetResult(ctx, overflowResp.ResultID, ".items[", 0, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "400")

	_, err = client.GetResult(ctx, overflowResp.ResultID, "", -5, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "400")

	_, err = client.GetResult(ctx, overflowResp.ResultID, "0 | until(false; .+1)", 0, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "504")

	// Overflow non-JSON text -> select returns 400 ErrNotJSON.
	plainResp, err := client.CallTool(ctx, ToolCallRequest{
		ID:   "srv__get_items",
		Args: json.RawMessage(`{"plain_size":1000}`),
	})
	require.NoError(t, err)
	require.NotEmpty(t, plainResp.ResultID)

	_, err = client.GetResult(ctx, plainResp.ResultID, ".items", 0, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "400")

	// Ensure HTTP /v1/tools/call also works with empty/null body on POST /v1/sync directly.
	httpClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(dCtx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(dCtx, "unix", sockPath)
			},
		},
	}
	t.Cleanup(httpClient.CloseIdleConnections)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://unix/v1/sync", bytes.NewReader(nil))
	require.NoError(t, err)
	httpResp, err := httpClient.Do(httpReq)
	require.NoError(t, err)
	defer func() { _ = httpResp.Body.Close() }()
	assert.Equal(t, http.StatusOK, httpResp.StatusCode)
}

func waitForFile(t *testing.T, path string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := os.Stat(path)
		return err == nil
	}, 4*time.Second, 10*time.Millisecond, "timed out waiting for marker file %s", path)
}

func TestHTTPSyncCanceledPreservesHealthyCatalog(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	startedFile := filepath.Join(runtimeDir, "list-started")
	releaseFile := filepath.Join(runtimeDir, "list-release")
	require.NoError(t, os.WriteFile(releaseFile, []byte("go\n"), 0o600))

	cfg := config.Default()
	cfg.Servers["srv"] = mockUpstreamConfig(
		config.ScopeShared, "meta",
		"--list-started-file", startedFile,
		"--list-release-file", releaseFile,
	)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "2.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Initial healthy sync persists 4 tools for srv in memory and on disk.
	initialRep, err := client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	require.Len(t, initialRep.Servers, 1)
	assert.Equal(t, "ok", initialRep.Servers[0].Status)
	assert.Equal(t, 4, initialRep.Servers[0].ToolCount)

	// Remove barrier files so the next sync blocks mid-introspection, then cancel caller ctx.
	require.NoError(t, os.Remove(startedFile))
	require.NoError(t, os.Remove(releaseFile))

	syncCtx, syncCancel := context.WithCancel(ctx)
	syncErrCh := make(chan error, 1)
	go func() {
		_, syncErr := client.Sync(syncCtx, SyncRequest{})
		syncErrCh <- syncErr
	}()

	waitForFile(t, startedFile)
	syncCancel()

	syncErr := <-syncErrCh
	require.ErrorIs(t, syncErr, context.Canceled)

	// Release barrier so any winding-down subprocess exits promptly, then verify healthy catalog stayed intact.
	require.NoError(t, os.WriteFile(releaseFile, []byte("go\n"), 0o600))

	disc, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "*"})
	require.NoError(t, err)
	require.Len(t, disc.Servers, 1)
	assert.Equal(t, "indexed", disc.Servers[0].Status)
	assert.Equal(t, 4, disc.Servers[0].ToolCount)
	assert.Empty(t, disc.Servers[0].LastError)

	diskCat, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	diskSrv, ok := diskCat.Servers["srv"]
	require.True(t, ok)
	assert.Len(t, diskSrv.Tools, 4)
	assert.Empty(t, diskSrv.LastError)

	// Direct handleSync status mapping for pre-canceled (408) and deadline-exceeded (504) requests.
	d, err := New(Options{
		RuntimeDir: shortTempDir(t),
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "2.0.0",
	})
	require.NoError(t, err)

	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	recCancel := httptest.NewRecorder()
	d.handleSync(recCancel, httptest.NewRequestWithContext(canceledCtx, http.MethodPost, "/v1/sync", http.NoBody))
	assert.Equal(t, http.StatusRequestTimeout, recCancel.Code)

	expiredCtx, expireCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expireCancel()
	recTimeout := httptest.NewRecorder()
	d.handleSync(recTimeout, httptest.NewRequestWithContext(expiredCtx, http.MethodPost, "/v1/sync", http.NoBody))
	assert.Equal(t, http.StatusGatewayTimeout, recTimeout.Code)
}

func TestConcurrentReloadPreventsStaleSyncAndLazyCommit(t *testing.T) {
	t.Parallel()

	t.Run("removed server during POST /v1/sync is not resurrected", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		startedFile := filepath.Join(runtimeDir, "started")
		releaseFile := filepath.Join(runtimeDir, "release")

		cfg := config.Default()
		cfg.Servers["srv"] = mockUpstreamConfig(
			config.ScopeShared, "meta",
			"--list-started-file", startedFile,
			"--list-release-file", releaseFile,
		)
		cfg.Servers["keep"] = mockUpstreamConfig(config.ScopeShared, "meta")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   cacheDir,
			Version:    "2.0.0",
		})

		client := NewClient(sockPath)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		syncDone := make(chan error, 1)
		go func() {
			_, err := client.Sync(ctx, SyncRequest{Server: "srv"})
			syncDone <- err
		}()

		waitForFile(t, startedFile)

		// Remove srv and reload while srv's sync is still in flight.
		updated := config.Default()
		updated.Servers["keep"] = cfg.Servers["keep"]
		require.NoError(t, config.Save(cfgPath, updated))
		_, err := client.Reload(ctx)
		require.NoError(t, err)

		require.NoError(t, os.WriteFile(releaseFile, []byte("go\n"), 0o600))
		require.NoError(t, <-syncDone)

		diskCat, err := catalog.Load(config.CatalogPath(cacheDir))
		require.NoError(t, err)
		assert.NotContains(t, diskCat.Servers, "srv")

		disc, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "*"})
		require.NoError(t, err)
		require.Len(t, disc.Servers, 1)
		assert.Equal(t, "keep", disc.Servers[0].Name)
	})

	t.Run("changed config during POST /v1/sync does not overwrite newer config hash", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		startedFile := filepath.Join(runtimeDir, "started")
		releaseFile := filepath.Join(runtimeDir, "release")
		stateV2 := filepath.Join(runtimeDir, "state-v2.txt")
		require.NoError(t, os.WriteFile(stateV2, []byte("enable_dynamic"), 0o600))

		cfgV1 := config.Default()
		cfgV1.Servers["srv"] = mockUpstreamConfig(
			config.ScopeShared, "meta",
			"--list-started-file", startedFile,
			"--list-release-file", releaseFile,
		)
		cfgPath := writeTestConfig(t, runtimeDir, cfgV1)

		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   cacheDir,
			Version:    "2.0.0",
		})

		client := NewClient(sockPath)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		syncV1Done := make(chan error, 1)
		go func() {
			_, err := client.Sync(ctx, SyncRequest{})
			syncV1Done <- err
		}()

		waitForFile(t, startedFile)

		// Reload srv to v2 (with newly_added_tool) and sync v2 before v1 finishes.
		cfgV2 := config.Default()
		cfgV2.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta", "--state-file", stateV2)
		require.NoError(t, config.Save(cfgPath, cfgV2))
		_, err := client.Reload(ctx)
		require.NoError(t, err)

		repV2, err := client.Sync(ctx, SyncRequest{Server: "srv"})
		require.NoError(t, err)
		require.Len(t, repV2.Servers, 1)
		assert.Equal(t, 5, repV2.Servers[0].ToolCount)

		// Release stale v1 sync; applySyncResult must skip committing v1 over v2.
		require.NoError(t, os.WriteFile(releaseFile, []byte("go\n"), 0o600))
		require.NoError(t, <-syncV1Done)

		diskCat, err := catalog.Load(config.CatalogPath(cacheDir))
		require.NoError(t, err)
		srvEntry, ok := diskCat.Servers["srv"]
		require.True(t, ok)
		assert.Equal(t, catalog.StaticConfigHash(cfgV2.Servers["srv"]), srvEntry.StaticConfigHash)
		assert.Len(t, srvEntry.Tools, 5)
	})

	t.Run("removed server and changed config during lazy sync do not commit stale entries", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		goneStarted := filepath.Join(runtimeDir, "gone-started")
		goneRelease := filepath.Join(runtimeDir, "gone-release")
		mutStarted := filepath.Join(runtimeDir, "mut-started")
		mutRelease := filepath.Join(runtimeDir, "mut-release")
		stateV2 := filepath.Join(runtimeDir, "state-v2.txt")
		require.NoError(t, os.WriteFile(stateV2, []byte("enable_dynamic"), 0o600))

		cfgV1 := config.Default()
		cfgV1.Servers["gone"] = mockUpstreamConfig(
			config.ScopeShared, "meta",
			"--list-started-file", goneStarted,
			"--list-release-file", goneRelease,
		)
		cfgV1.Servers["mut"] = mockUpstreamConfig(
			config.ScopeShared, "meta",
			"--list-started-file", mutStarted,
			"--list-release-file", mutRelease,
		)
		cfgPath := writeTestConfig(t, runtimeDir, cfgV1)

		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   cacheDir,
			Version:    "2.0.0",
		})

		client := NewClient(sockPath)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		goneDone := make(chan error, 1)
		mutDone := make(chan error, 1)
		go func() {
			_, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "gone", Query: "items"})
			goneDone <- err
		}()
		go func() {
			_, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "mut", Query: "items"})
			mutDone <- err
		}()

		waitForFile(t, goneStarted)
		waitForFile(t, mutStarted)

		// Remove "gone" and switch "mut" to v2, then sync v2 cleanly before v1 lazy syncs finish.
		cfgV2 := config.Default()
		cfgV2.Servers["mut"] = mockUpstreamConfig(config.ScopeShared, "meta", "--state-file", stateV2)
		require.NoError(t, config.Save(cfgPath, cfgV2))
		_, err := client.Reload(ctx)
		require.NoError(t, err)
		_, err = client.Sync(ctx, SyncRequest{Server: "mut"})
		require.NoError(t, err)

		require.NoError(t, os.WriteFile(goneRelease, []byte("go\n"), 0o600))
		require.NoError(t, os.WriteFile(mutRelease, []byte("go\n"), 0o600))
		require.NoError(t, <-goneDone)
		require.NoError(t, <-mutDone)

		diskCat, err := catalog.Load(config.CatalogPath(cacheDir))
		require.NoError(t, err)
		assert.NotContains(t, diskCat.Servers, "gone")
		mutEntry, ok := diskCat.Servers["mut"]
		require.True(t, ok)
		assert.Equal(t, catalog.StaticConfigHash(cfgV2.Servers["mut"]), mutEntry.StaticConfigHash)
		assert.Len(t, mutEntry.Tools, 5)
	})
}

func TestLazySyncSingleflightReSyncsAfterConfigReload(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	startedFile := filepath.Join(runtimeDir, "v1-started")
	releaseFile := filepath.Join(runtimeDir, "v1-release")
	stateV2 := filepath.Join(runtimeDir, "state-v2.txt")
	require.NoError(t, os.WriteFile(stateV2, []byte("enable_dynamic"), 0o600))

	cfgV1 := config.Default()
	cfgV1.Servers["srv"] = mockUpstreamConfig(
		config.ScopeShared, "meta",
		"--list-started-file", startedFile,
		"--list-release-file", releaseFile,
	)
	cfgPath := writeTestConfig(t, runtimeDir, cfgV1)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "2.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Start v1 lazy sync via DiscoverTools and wait until it is actively mid-introspection.
	v1Done := make(chan error, 1)
	go func() {
		_, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "srv", Query: "items"})
		v1Done <- err
	}()
	waitForFile(t, startedFile)

	// Reload srv to v2 (adds newly_added_tool, no barrier) while v1 lazy sync is still in flight.
	cfgV2 := config.Default()
	cfgV2.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta", "--state-file", stateV2)
	require.NoError(t, config.Save(cfgPath, cfgV2))
	_, err := client.Reload(ctx)
	require.NoError(t, err)

	// Issue a v2 DiscoverTools call while v1 is still in flight; it must wait for v1, then
	// automatically loop and sync v2 so newly_added_tool is returned immediately.
	type discoverResult struct {
		resp *catalog.SearchResponse
		err  error
	}
	v2Ch := make(chan discoverResult, 1)
	go func() {
		resp, discErr := client.DiscoverTools(ctx, DiscoverRequest{Server: "srv", Query: "newly_added_tool"})
		v2Ch <- discoverResult{resp: resp, err: discErr}
	}()

	// Give the v2 request a brief moment to enter syncServerSingleflight and wait on v1.
	time.Sleep(60 * time.Millisecond)
	require.NoError(t, os.WriteFile(releaseFile, []byte("go\n"), 0o600))

	require.NoError(t, <-v1Done)
	v2Res := <-v2Ch
	require.NoError(t, v2Res.err)
	require.NotNil(t, v2Res.resp)
	require.NotEmpty(t, v2Res.resp.Matches, "v2 discoverTools must see v2 tools immediately after v1 finishes")
	assert.Equal(t, "srv__newly_added_tool", v2Res.resp.Matches[0].ID)

	diskCat, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	srvEntry, ok := diskCat.Servers["srv"]
	require.True(t, ok)
	assert.Equal(t, catalog.StaticConfigHash(cfgV2.Servers["srv"]), srvEntry.StaticConfigHash)
	assert.Len(t, srvEntry.Tools, 5)
}
