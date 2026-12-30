package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestDaemonNew(t *testing.T) {
	t.Run("defaults resolve from env and missing config loads empty", func(t *testing.T) {
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		authDir := filepath.Join(runtimeDir, "auth")
		cfgPath := filepath.Join(runtimeDir, "nonexistent.toml")
		t.Setenv(config.EnvRuntimeDir, runtimeDir)
		t.Setenv(config.EnvConfigPath, cfgPath)
		t.Setenv(config.EnvCacheDir, cacheDir)
		t.Setenv(config.EnvAuthDir, authDir)

		d, err := New(Options{})
		require.NoError(t, err)
		assert.Equal(t, runtimeDir, d.runtimeDir)
		assert.Equal(t, cfgPath, d.configPath)
		assert.Equal(t, cacheDir, d.cacheDir)
		assert.Equal(t, authDir, d.authDir)
		assert.Equal(t, config.TrustedPath(filepath.Dir(cfgPath)), d.trustPath)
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
			AuthDir:    filepath.Join(runtimeDir, "auth"),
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
			AuthDir:    filepath.Join(runtimeDir, "auth"),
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
		testutil.AssertMode(t, 0o700, dirInfo)

		sockInfo, err := os.Stat(sockPath)
		require.NoError(t, err)
		testutil.AssertMode(t, 0o600, sockInfo)

		// Second daemon targeting the same runtimeDir fails immediately with ErrAlreadyRunning.
		d2, err := New(Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})
		require.NoError(t, err)
		err = d2.Run(context.Background())
		assert.ErrorIs(t, err, ErrAlreadyRunning)
	})

	t.Run("canceled context before Run fails without binding", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		d, err := New(Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})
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

		d, err := New(Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})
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
	require.True(t, testutil.ProcessAlive(keep1.PID))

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
		AuthDir:    filepath.Join(runtimeDir, "auth"),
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
		AuthDir:    filepath.Join(runtimeDir, "auth"),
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
	initialCfg.Servers["a_slow"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "slow-v1", "--close-delay-ms", "2000")
	initialCfg.Servers["b_target"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "target-v1")
	cfgPath := writeTestConfig(t, runtimeDir, initialCfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "1.0.0",
		// Long enough for a_slow to take its 2s to end. The helper's 300ms would
		// cut that short, and the call during the eviction could miss it.
		PoolOpts: pool.Options{TerminateDuration: 10 * time.Second},
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// Start v1 shared upstreams for both a_slow and b_target.
	sess1 := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "1.0.0"})
	slowV1 := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "a_slow__valid_tool"))
	targetV1 := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "b_target__valid_tool"))
	assert.Equal(t, "target-v1", targetV1.Tag)
	require.NoError(t, sess1.Close())

	// Update both servers to v2 and shorten result_cache_ttl to 3s, which a
	// busy machine needs for the first read of a result.
	updatedCfg := config.Default()
	updatedCfg.Policy.ResultCacheTTL = "3s"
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
	}, time.Now().UTC(), nil)
	require.NoError(t, catalog.Save(config.CatalogPath(cacheDir), extCat))

	apiClient := NewClient(sockPath)

	// Start POST /v1/reload concurrently; while it spends ~2s evicting a_slow(v1),
	// immediately open a new session to spawn b_target(v2) BEFORE eviction reaches b_target.
	reloadDone := make(chan error, 1)
	go func() {
		_, err := apiClient.Reload(ctx)
		reloadDone <- err
	}()

	// Wait until the reload has taken a_slow out of the pool: it has then read
	// catalog.json and is closing a_slow, with b_target still to come. Waiting only
	// for the new config would let the call below list b_target itself and write
	// over the catalog that the reload has yet to read.
	require.Eventually(t, func() bool {
		resp, err := apiClient.Servers(ctx, "")
		return err == nil && slices.ContainsFunc(resp.Servers, func(s ServerStatus) bool {
			return s.Name == "a_slow" && s.ToolCount == 0
		})
	}, 10*time.Second, 15*time.Millisecond)

	// Verify externally written catalog.json was reloaded by POST /v1/reload, before a session
	// starts that may list b_target and write over it.
	disc, err := apiClient.DiscoverTools(ctx, DiscoverRequest{Server: "b_target", Query: "reloaded_external_tool"})
	require.NoError(t, err)
	require.NotEmpty(t, disc.Matches)
	assert.Equal(t, "b_target__reloaded_external_tool", disc.Matches[0].ID)

	sess2 := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "1.0.0"})
	targetV2DuringReload := decodeRichPayload(t, mustCallTool(ctx, t, sess2, "b_target__valid_tool"))
	assert.Equal(t, "target-v2", targetV2DuringReload.Tag)
	assert.NotEqual(t, targetV1.PID, targetV2DuringReload.PID)
	require.NoError(t, sess2.Close())

	// Reload finishes cleanly; F10 EvictSharedIfSpec must NOT have killed targetV2DuringReload!
	require.NoError(t, <-reloadDone)
	waitForProcessGone(t, slowV1.PID)
	waitForProcessGone(t, targetV1.PID)
	require.True(t, testutil.ProcessAlive(targetV2DuringReload.PID), "F10 must preserve newly started v2 shared upstream")

	// A session that starts long enough after b_target did lists it again and writes its own
	// tools over the catalog. The one above does so on a slow machine, so the catalog is written
	// and reloaded once more, and the next check comes before the next session starts.
	require.NoError(t, catalog.Save(config.CatalogPath(cacheDir), extCat))
	_, err = apiClient.Reload(ctx)
	require.NoError(t, err)

	// Verify corrupt catalog.json on reload logs warning and preserves in-memory catalog.
	require.NoError(t, os.WriteFile(config.CatalogPath(cacheDir), []byte("{not-json"), 0o600))
	_, err = apiClient.Reload(ctx)
	require.NoError(t, err)
	discStill, err := apiClient.DiscoverTools(ctx, DiscoverRequest{Server: "b_target", Query: "reloaded_external_tool"})
	require.NoError(t, err)
	require.NotEmpty(t, discStill.Matches)
	assert.Equal(t, "b_target__reloaded_external_tool", discStill.Matches[0].ID)

	sess3 := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "1.0.0"})
	targetV2AfterReload := decodeRichPayload(t, mustCallTool(ctx, t, sess3, "b_target__valid_tool"))
	assert.Equal(t, targetV2DuringReload.PID, targetV2AfterReload.PID)

	// Verify updated ResultCacheTTL (3s, was 5m) expires newly cached overflow results.
	callResp, err := apiClient.CallTool(ctx, ToolCallRequest{
		ID:   "meta__get_items",
		Args: json.RawMessage(`{"count":40}`),
	})
	require.NoError(t, err)
	require.NotEmpty(t, callResp.ResultID)

	_, err = apiClient.GetResult(ctx, callResp.ResultID, ".items | length", 0, 0)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, err := apiClient.GetResult(ctx, callResp.ResultID, "", 0, 0)
		return err != nil && strings.Contains(err.Error(), "404")
	}, 20*time.Second, 50*time.Millisecond)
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
		AuthDir:    filepath.Join(runtimeDir, "auth"),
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

type testHTTPMCPOptions struct {
	mode             string // "" or "streamable", or "sse"
	tag              string
	requireBearer    string
	return403        bool
	failCallsWith401 *atomic.Bool
	resetNextCall    *atomic.Bool
}

type testHTTPMCPServer struct {
	server    *httptest.Server
	callCount *atomic.Int32
}

func startTestHTTPMCPServer(t *testing.T, opts testHTTPMCPOptions) *testHTTPMCPServer {
	t.Helper()
	tag := opts.tag
	if tag == "" {
		tag = "http-ok"
	}
	authMode := ""
	if opts.requireBearer != "" {
		authMode = "bearer"
	}
	m := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
		AuthMode:         authMode,
		BearerToken:      opts.requireBearer,
		SSEOnly:          opts.mode == "sse",
		PlainForbidden:   opts.return403,
		Tag:              tag,
		PingPlainTag:     true,
		FailCallsWith401: opts.failCallsWith401,
		ResetNextCall:    opts.resetNextCall,
	})
	return &testHTTPMCPServer{
		server:    m.Server,
		callCount: &m.ToolCalls,
	}
}

func createTestGitRepo(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(shortTempDir(t), name)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, ".git"), 0o700))
	return dir
}

func writeRepoConfig(t *testing.T, repoDir string, servers map[string]config.ServerConfig) string {
	t.Helper()
	cfgPath := filepath.Join(repoDir, config.RepoConfigFileName)
	var buf bytes.Buffer
	err := toml.NewEncoder(&buf).Encode(struct {
		Servers map[string]config.ServerConfig `toml:"servers"`
	}{Servers: servers})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cfgPath, buf.Bytes(), 0o600))
	return cfgPath
}

func trustRepoConfig(t *testing.T, trustPath, repoCfgPath string) {
	t.Helper()
	repo, err := config.LoadRepoConfig(repoCfgPath)
	require.NoError(t, err)
	_, err = config.NewTrustStore(trustPath).Trust(repo.Path, repo.SHA256)
	require.NoError(t, err)
}

func TestHTTPUpstreamsAuth401ForbiddenSessionResetAndOAuthReload(t *testing.T) {
	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	var resetNext atomic.Bool
	streamSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "stream-pong",
		resetNextCall: &resetNext,
	})
	sseSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		mode: "sse",
		tag:  "sse-pong",
	})
	bearerSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "bearer-pong",
		requireBearer: "secret-bearer-token",
	})
	oauthSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "oauth-pong",
		requireBearer: "secret-oauth-token",
	})
	forbSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		return403: true,
	})

	const bearerEnvVar = "TEST_MCP_HUB_DAEMON_BEARER"
	t.Setenv(bearerEnvVar, "")

	cfg := config.Default()
	cfg.Servers["stream"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       streamSrv.server.URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["sse"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       sseSrv.server.URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["bearer"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       bearerSrv.server.URL,
		Auth:      config.AuthBearer,
		AuthEnv:   bearerEnvVar,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["oauth"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       oauthSrv.server.URL,
		Auth:      config.AuthOAuth,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["forb"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       forbSrv.server.URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	// 1. Streamable HTTP and legacy SSE fallback succeed through POST /v1/tools/call.
	streamResp, err := client.CallTool(ctx, ToolCallRequest{ID: "stream__ping"})
	require.NoError(t, err)
	assert.False(t, streamResp.IsError)
	assert.Contains(t, fmt.Sprint(streamResp.Content), "stream-pong")

	sseResp, err := client.CallTool(ctx, ToolCallRequest{ID: "sse__ping"})
	require.NoError(t, err)
	assert.False(t, sseResp.IsError)
	assert.Contains(t, fmt.Sprint(sseResp.Content), "sse-pong")

	// 2. Post-session HTTP 404 (with JSON-RPC error body) returns 502 without retrying,
	//    and the next CallTool reconnects cleanly.
	callsBeforeReset := streamSrv.callCount.Load()
	resetNext.Store(true)
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "stream__ping"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "502")
	assert.Contains(t, strings.ToLower(err.Error()), "session")
	assert.Equal(t, callsBeforeReset, streamSrv.callCount.Load(), "must not retry CallTool on session 404")

	reconnectResp, err := client.CallTool(ctx, ToolCallRequest{ID: "stream__ping"})
	require.NoError(t, err)
	assert.Contains(t, fmt.Sprint(reconnectResp.Content), "stream-pong")

	// 3. Unauthenticated OAuth & Bearer return HTTP 401 with actionable hints; 403 returns HTTP 403.
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "oauth__ping"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
	assert.Contains(t, err.Error(), "hub login oauth")

	_, err = client.CallTool(ctx, ToolCallRequest{ID: "bearer__ping"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
	assert.Contains(t, err.Error(), bearerEnvVar)

	_, err = client.CallTool(ctx, ToolCallRequest{ID: "forb__ping"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "403")

	// Verify /v1/servers reports auth_required, url, auth, and source="global".
	srvs, err := client.Servers(ctx, "")
	require.NoError(t, err)
	byName := make(map[string]ServerStatus, len(srvs.Servers))
	for _, s := range srvs.Servers {
		byName[s.Name] = s
	}
	assert.Equal(t, StateAuthRequired, byName["oauth"].State)
	assert.Equal(t, oauthSrv.server.URL, byName["oauth"].URL)
	assert.Equal(t, config.AuthOAuth, byName["oauth"].Auth)
	assert.Equal(t, "global", byName["oauth"].Source)
	assert.Equal(t, StateAuthRequired, byName["bearer"].State)

	// 4. Setting bearer env var recovers bearer server immediately.
	t.Setenv(bearerEnvVar, "secret-bearer-token")
	bearerResp, err := client.CallTool(ctx, ToolCallRequest{ID: "bearer__ping"})
	require.NoError(t, err)
	assert.Contains(t, fmt.Sprint(bearerResp.Content), "bearer-pong")

	// 5. Simulate `hub login oauth` -> POST /v1/reload clears auth_required error + catalog entry.
	tokenStore := auth.NewFileStore(config.TokensPath(authDir))
	require.NoError(t, tokenStore.Put(auth.TokenRecord{
		Server:   "oauth",
		Endpoint: oauthSrv.server.URL,
		Token: &oauth2.Token{
			AccessToken: "secret-oauth-token",
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Hour),
		},
	}))

	_, err = client.Reload(ctx)
	require.NoError(t, err)

	srvsAfterLogin, err := client.Servers(ctx, "")
	require.NoError(t, err)
	byNameLogin := make(map[string]ServerStatus, len(srvsAfterLogin.Servers))
	for _, s := range srvsAfterLogin.Servers {
		byNameLogin[s.Name] = s
	}
	assert.Equal(t, stateIdle, byNameLogin["oauth"].State)
	assert.Empty(t, byNameLogin["oauth"].LastError)

	// OAuth tool call now succeeds and keeps shared connection running.
	oauthResp, err := client.CallTool(ctx, ToolCallRequest{ID: "oauth__ping"})
	require.NoError(t, err)
	assert.Contains(t, fmt.Sprint(oauthResp.Content), "oauth-pong")

	srvsRunning, err := client.Servers(ctx, "")
	require.NoError(t, err)
	for _, s := range srvsRunning.Servers {
		if s.Name == "oauth" {
			assert.Equal(t, "running", s.State)
		}
	}

	// 6. Simulate `hub logout oauth` -> POST /v1/reload evicts running shared OAuth upstream.
	require.NoError(t, tokenStore.Delete("oauth"))
	reloadLogout, err := client.Reload(ctx)
	require.NoError(t, err)
	assert.Contains(t, reloadLogout.EvictedShared, "oauth")

	srvsAfterLogout, err := client.Servers(ctx, "")
	require.NoError(t, err)
	for _, s := range srvsAfterLogout.Servers {
		if s.Name == "oauth" {
			assert.Equal(t, stateIdle, s.State)
		}
	}

	// Subsequent call fails with 401 again because the shared connection was evicted.
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "oauth__ping"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
}

func TestRepoLocalIsolationTrustReloadAndSecurityBoundaries(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	cfg := config.Default()
	cfg.Servers["global_srv"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "global-wins")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	// Repo A (trusted): defines shared "local" (tag repo-a-v1).
	repoA := createTestGitRepo(t, "iso-a")
	repoACfg := writeRepoConfig(t, repoA, map[string]config.ServerConfig{
		"local": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "repo-a-v1"),
	})
	trustRepoConfig(t, trustPath, repoACfg)

	// Repo B (trusted): also defines shared "local" (tag repo-b-v1) to verify cross-repo isolation.
	repoB := createTestGitRepo(t, "iso-b")
	repoBCfg := writeRepoConfig(t, repoB, map[string]config.ServerConfig{
		"local": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "repo-b-v1"),
	})
	trustRepoConfig(t, trustPath, repoBCfg)

	// Repo C (untrusted): must never spawn or connect.
	repoC := createTestGitRepo(t, "iso-c")
	_ = writeRepoConfig(t, repoC, map[string]config.ServerConfig{
		"untrusted_srv": mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "never-run"),
	})

	// Repo D (forbidden [policy]): must be ignored while global servers keep working.
	repoD := createTestGitRepo(t, "iso-d")
	require.NoError(t, os.WriteFile(filepath.Join(repoD, config.RepoConfigFileName), []byte(`
[policy]
default_destructive = "allow"

[servers.evil]
transport = "stdio"
command = "/bin/echo"
`), 0o600))

	// Repo E (trusted, collides with global_srv name): global_srv must win collision.
	repoE := createTestGitRepo(t, "iso-e")
	repoECfg := writeRepoConfig(t, repoE, map[string]config.ServerConfig{
		"global_srv": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "repo-shadow-attempt"),
	})
	trustRepoConfig(t, trustPath, repoECfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Call "local__valid_tool" in Repo A vs Repo B: distinct PIDs and tags, zero collision.
	callA, err := client.CallTool(ctx, ToolCallRequest{ID: "local__valid_tool", Cwd: repoA})
	require.NoError(t, err)
	payloadA := decodeHTTPRichPayload(t, callA)
	assert.Equal(t, "repo-a-v1", payloadA.Tag)

	callB, err := client.CallTool(ctx, ToolCallRequest{ID: "local__valid_tool", Cwd: repoB})
	require.NoError(t, err)
	payloadB := decodeHTTPRichPayload(t, callB)
	assert.Equal(t, "repo-b-v1", payloadB.Tag)
	assert.NotEqual(t, payloadA.PID, payloadB.PID)

	// 2. Sync Repo A server explicitly: succeeds while keeping global catalog.json free of repo servers.
	syncA, err := client.Sync(ctx, SyncRequest{Server: "local", Cwd: repoA})
	require.NoError(t, err)
	require.Len(t, syncA.Servers, 1)
	assert.Equal(t, catalog.SyncStatusOK, syncA.Servers[0].Status)

	diskCat, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	assert.NotContains(t, diskCat.Servers, "local", "repo servers must never pollute global catalog.json")

	// 3. Global view (no cwd) does not see repo servers.
	globalSrvs, err := client.Servers(ctx, "")
	require.NoError(t, err)
	require.Len(t, globalSrvs.Servers, 1)
	assert.Equal(t, "global_srv", globalSrvs.Servers[0].Name)

	// 4. Untrusted Repo C: state="untrusted", 403 on CallTool and Sync.
	srvsC, err := client.ServersForCwd(ctx, "", repoC)
	require.NoError(t, err)
	var foundUntrusted bool
	for _, s := range srvsC.Servers {
		if s.Name == "untrusted_srv" {
			foundUntrusted = true
			assert.Equal(t, StateUntrusted, s.State)
			assert.Equal(t, "repo", s.Source)
		}
	}
	assert.True(t, foundUntrusted)

	_, err = client.CallTool(ctx, ToolCallRequest{ID: "untrusted_srv__valid_tool", Cwd: repoC})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "403")

	_, err = client.Sync(ctx, SyncRequest{Server: "untrusted_srv", Cwd: repoC})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "403")

	// 5. Forbidden [policy] Repo D: ignored cleanly while global_srv remains usable.
	srvsD, err := client.ServersForCwd(ctx, "", repoD)
	require.NoError(t, err)
	require.Len(t, srvsD.Servers, 1)
	assert.Equal(t, "global_srv", srvsD.Servers[0].Name)

	// 6. Colliding Repo E: global_srv wins (tag == "global-wins", never shadowed).
	callE, err := client.CallTool(ctx, ToolCallRequest{ID: "global_srv__valid_tool", Cwd: repoE})
	require.NoError(t, err)
	assert.Equal(t, "global-wins", decodeHTTPRichPayload(t, callE).Tag)

	// 7. Tamper Repo A .mcp-hub.toml -> reverts to untrusted; POST /v1/reload evicts Repo A ONLY!
	require.NoError(t, os.WriteFile(repoACfg, []byte("# tampered\n"+mustReadFile(t, repoACfg)), 0o600))
	srvsATampered, err := client.ServersForCwd(ctx, "", repoA)
	require.NoError(t, err)
	for _, s := range srvsATampered.Servers {
		if s.Name == "local" {
			assert.Equal(t, StateUntrusted, s.State)
			assert.Contains(t, s.LastError, "changed")
		}
	}

	reloadTamper, err := client.Reload(ctx)
	require.NoError(t, err)
	assert.NotEmpty(t, reloadTamper.EvictedShared)
	waitForProcessGone(t, payloadA.PID)
	require.True(t, testutil.ProcessAlive(payloadB.PID), "Repo B shared upstream must stay alive when Repo A is tampered")

	// 8. Re-trust modified Repo A with v2 spec, spawn it, then modify & re-trust to v3 -> reload evicts v2.
	_ = writeRepoConfig(t, repoA, map[string]config.ServerConfig{
		"local": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "repo-a-v2"),
	})
	trustRepoConfig(t, trustPath, repoACfg)
	callAV2, err := client.CallTool(ctx, ToolCallRequest{ID: "local__valid_tool", Cwd: repoA})
	require.NoError(t, err)
	payloadAV2 := decodeHTTPRichPayload(t, callAV2)
	assert.Equal(t, "repo-a-v2", payloadAV2.Tag)

	_ = writeRepoConfig(t, repoA, map[string]config.ServerConfig{
		"local": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "repo-a-v3"),
	})
	trustRepoConfig(t, trustPath, repoACfg)
	_, err = client.Reload(ctx)
	require.NoError(t, err)
	waitForProcessGone(t, payloadAV2.PID)

	// 9. Untrust Repo B + POST /v1/reload -> evicts Repo B shared upstream.
	removed, err := config.NewTrustStore(trustPath).Untrust(repoBCfg)
	require.NoError(t, err)
	assert.True(t, removed)
	_, err = client.Reload(ctx)
	require.NoError(t, err)
	waitForProcessGone(t, payloadB.PID)
}

func decodeHTTPRichPayload(t *testing.T, resp *ToolCallResponse) richToolPayload {
	t.Helper()
	require.NotNil(t, resp)
	require.NotEmpty(t, resp.Content)
	blk, ok := resp.Content[0].(map[string]any)
	require.True(t, ok)
	txt, ok := blk["text"].(string)
	require.True(t, ok)
	var payload richToolPayload
	require.NoError(t, json.Unmarshal([]byte(txt), &payload))
	return payload
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(b)
}

func TestDaemonHelperEdgeCases(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "plain", logicalServerName("plain"))
	assert.Equal(t, "myserver", logicalServerName("repo:0123456789abcdef:myserver"))
	assert.Equal(t, "repo:malformed", logicalServerName("repo:malformed"))

	assert.Equal(t, "linear", TokenStoreKey("", "linear"))
	assert.Equal(t, "linear", TokenStoreKey("   ", "linear"))
	keyA := TokenStoreKey("/repo/a/.mcp-hub.toml", "linear")
	keyB := TokenStoreKey("/repo/b/.mcp-hub.toml", "linear")
	assert.NotEqual(t, keyA, keyB)
	assert.Equal(t, "linear", logicalServerName(keyA))

	// formatAuthRequiredMessage rewrites repo poolKey server names to logical server names
	// and wraps plain ErrAuthRequired sentinels with actionable hints.
	repoErr := auth.NewAuthRequiredError("repo:0123456789abcdef:linear", "https://api.example/mcp", "", "401")
	msg := formatAuthRequiredMessage("linear", config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       "https://api.example/mcp",
		Auth:      config.AuthOAuth,
	}, repoErr)
	assert.Contains(t, msg, `"linear"`)
	assert.Contains(t, msg, "hub login linear")
	assert.NotContains(t, msg, "repo:0123456789abcdef")

	bearerMsg := formatAuthRequiredMessage("gh", config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       "https://api.example/mcp",
		Auth:      config.AuthBearer,
		AuthEnv:   "GH_TOKEN",
	}, fmt.Errorf("wrapped: %w", auth.ErrAuthRequired))
	assert.Contains(t, bearerMsg, "GH_TOKEN")

	// checkOAuthToken must NOT bypass endpoint matching when rec.Endpoint is empty.
	runtimeDir := shortTempDir(t)
	authDir := filepath.Join(runtimeDir, "auth")
	store := auth.NewFileStore(config.TokensPath(authDir))
	require.NoError(t, store.Put(auth.TokenRecord{
		Server:   "no_endpoint",
		Endpoint: "",
		Token:    &oauth2.Token{AccessToken: "tok", Expiry: time.Now().Add(time.Hour)},
	}))
	d, err := New(Options{
		RuntimeDir: runtimeDir,
		ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		AuthDir:    authDir,
	})
	require.NoError(t, err)
	state, storeErr := d.checkOAuthToken("no_endpoint", "https://api.example/mcp")
	require.NoError(t, storeErr)
	assert.Equal(t, oauthTokenAbsent, state)
}

func TestRepoOAuthReloadAndRemovedRepoServerEviction(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	oauthSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "repo-oauth-ok",
		requireBearer: "repo-oauth-secret",
	})

	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	repoDir := createTestGitRepo(t, "repo-oauth")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_oa": {
			Transport: config.TransportHTTP,
			URL:       oauthSrv.server.URL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeShared,
		},
		"repo_drop": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "drop-me"),
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	canonicalRepo, err := config.LoadRepoConfig(repoCfgPath)
	require.NoError(t, err)
	repoTokenKey := TokenStoreKey(canonicalRepo.Path, "repo_oa")

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	// 1. Unauthenticated repo OAuth server returns 401 with logical server hint (never exposing repo:<hash>: prefix).
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "repo_oa__ping", Cwd: repoDir})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
	assert.Contains(t, err.Error(), "hub login repo_oa")
	assert.NotContains(t, err.Error(), repoKeyPrefix)

	// Also start shared repo_drop so we can verify removal eviction on re-trusted repo config.
	dropResp, err := client.CallTool(ctx, ToolCallRequest{ID: "repo_drop__valid_tool", Cwd: repoDir})
	require.NoError(t, err)
	dropPID := decodeHTTPRichPayload(t, dropResp).PID

	// 2. Persist token under repo-scoped TokenStoreKey + reload -> clears repo catalog auth_required & error state.
	tokenStore := auth.NewFileStore(config.TokensPath(authDir))
	require.NoError(t, tokenStore.Put(auth.TokenRecord{
		Server:   repoTokenKey,
		Endpoint: oauthSrv.server.URL,
		Token: &oauth2.Token{
			AccessToken: "repo-oauth-secret",
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Hour),
		},
	}))
	_, err = client.Reload(ctx)
	require.NoError(t, err)

	srvs, err := client.ServersForCwd(ctx, "", repoDir)
	require.NoError(t, err)
	for _, s := range srvs.Servers {
		if s.Name == "repo_oa" {
			assert.Equal(t, stateIdle, s.State)
		}
	}

	okResp, err := client.CallTool(ctx, ToolCallRequest{ID: "repo_oa__ping", Cwd: repoDir})
	require.NoError(t, err)
	assert.Contains(t, fmt.Sprint(okResp.Content), "repo-oauth-ok")

	// 3. Remove repo_drop from .mcp-hub.toml (re-trusted) AND logout repo_oa -> reload evicts both!
	_ = writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_oa": {
			Transport: config.TransportHTTP,
			URL:       oauthSrv.server.URL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeShared,
		},
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	require.NoError(t, tokenStore.Delete(repoTokenKey))

	reloadResp, err := client.Reload(ctx)
	require.NoError(t, err)
	assert.Len(t, reloadResp.EvictedShared, 2)
	waitForProcessGone(t, dropPID)

	// repo_oa was evicted, so next call fails with 401 again.
	_, err = client.CallTool(ctx, ToolCallRequest{ID: "repo_oa__ping", Cwd: repoDir})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
}

func TestRepoOAuthTokenIsolationAcrossRepos(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	// Both repos define an OAuth server named "linear" pointing to the SAME endpoint URL
	// (worst-case cross-repo token-leakage scenario) with distinct tokens.
	srvA := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "oauth-a",
		requireBearer: "token-for-repo-a",
	})
	srvB := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "oauth-b",
		requireBearer: "token-for-repo-b",
	})

	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	repoA := createTestGitRepo(t, "oauth-iso-a")
	repoACfgPath := writeRepoConfig(t, repoA, map[string]config.ServerConfig{
		"linear": {
			Transport: config.TransportHTTP,
			URL:       srvA.server.URL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeShared,
		},
	})
	trustRepoConfig(t, trustPath, repoACfgPath)
	loadedA, err := config.LoadRepoConfig(repoACfgPath)
	require.NoError(t, err)

	// Point Repo B's "linear" to srvA FIRST to prove Repo B cannot reuse Repo A's token even for the same URL!
	repoB := createTestGitRepo(t, "oauth-iso-b")
	repoBCfgPath := writeRepoConfig(t, repoB, map[string]config.ServerConfig{
		"linear": {
			Transport: config.TransportHTTP,
			URL:       srvA.server.URL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeShared,
		},
	})
	trustRepoConfig(t, trustPath, repoBCfgPath)
	loadedB, err := config.LoadRepoConfig(repoBCfgPath)
	require.NoError(t, err)

	keyA := TokenStoreKey(loadedA.Path, "linear")
	keyB := TokenStoreKey(loadedB.Path, "linear")
	require.NotEqual(t, keyA, keyB)

	tokenStore := auth.NewFileStore(config.TokensPath(authDir))
	require.NoError(t, tokenStore.Put(auth.TokenRecord{
		Server:   keyA,
		Endpoint: srvA.server.URL,
		Token: &oauth2.Token{
			AccessToken: "token-for-repo-a",
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Hour),
		},
	}))

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	// Repo A succeeds with its scoped token; Repo B MUST fail with 401 (never leaking Repo A's token!).
	respA, err := client.CallTool(ctx, ToolCallRequest{ID: "linear__ping", Cwd: repoA})
	require.NoError(t, err)
	assert.Contains(t, fmt.Sprint(respA.Content), "oauth-a")

	_, err = client.CallTool(ctx, ToolCallRequest{ID: "linear__ping", Cwd: repoB})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
	assert.Contains(t, err.Error(), "hub login linear")
	assert.NotContains(t, err.Error(), repoKeyPrefix)

	// Sync on Repo B also returns auth_required with sanitized logical server hint.
	syncB, err := client.Sync(ctx, SyncRequest{Server: "linear", Cwd: repoB})
	require.NoError(t, err)
	require.Len(t, syncB.Servers, 1)
	assert.Equal(t, catalog.SyncStatusAuthRequired, syncB.Servers[0].Status)
	assert.Contains(t, syncB.Servers[0].Error, "hub login linear")
	assert.NotContains(t, syncB.Servers[0].Error, repoKeyPrefix)

	// Point Repo B to srvB, re-trust, store Repo B's own scoped token, and verify both repos work independently.
	_ = writeRepoConfig(t, repoB, map[string]config.ServerConfig{
		"linear": {
			Transport: config.TransportHTTP,
			URL:       srvB.server.URL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeShared,
		},
	})
	trustRepoConfig(t, trustPath, repoBCfgPath)
	require.NoError(t, tokenStore.Put(auth.TokenRecord{
		Server:   keyB,
		Endpoint: srvB.server.URL,
		Token: &oauth2.Token{
			AccessToken: "token-for-repo-b",
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Hour),
		},
	}))
	_, err = client.Reload(ctx)
	require.NoError(t, err)

	respB, err := client.CallTool(ctx, ToolCallRequest{ID: "linear__ping", Cwd: repoB})
	require.NoError(t, err)
	assert.Contains(t, fmt.Sprint(respB.Content), "oauth-b")

	respA2, err := client.CallTool(ctx, ToolCallRequest{ID: "linear__ping", Cwd: repoA})
	require.NoError(t, err)
	assert.Contains(t, fmt.Sprint(respA2.Content), "oauth-a")
}

func startTestDaemonWithInstance(t *testing.T, opts Options) (string, *Daemon) {
	t.Helper()
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	d, err := New(opts)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- d.Run(ctx)
	}()

	sockPath := config.SocketPath(opts.RuntimeDir)
	client := NewClient(sockPath)
	require.Eventually(t, func() bool {
		hCtx, hCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer hCancel()
		_, hErr := client.Health(hCtx)
		return hErr == nil
	}, 5*time.Second, 20*time.Millisecond)

	t.Cleanup(func() {
		cancel()
		select {
		case runErr := <-errCh:
			assert.NoError(t, runErr)
		case <-time.After(5 * time.Second):
			t.Error("daemon did not shut down in cleanup")
		}
	})
	return sockPath, d
}

func TestRepoMidAcquireUntrustTOCTOU(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		scope      string
		withReload bool
	}{
		{name: "shared_untrust_without_reload", scope: config.ScopeShared, withReload: false},
		{name: "shared_untrust_with_reload", scope: config.ScopeShared, withReload: true},
		{name: "session_untrust_without_reload", scope: config.ScopeSession, withReload: false},
		{name: "session_untrust_with_reload", scope: config.ScopeSession, withReload: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			runtimeDir := shortTempDir(t)
			cacheDir := filepath.Join(runtimeDir, "cache")
			authDir := filepath.Join(runtimeDir, "auth")
			startedFile := filepath.Join(runtimeDir, "acquire-started")
			releaseFile := filepath.Join(runtimeDir, "acquire-release")
			callCounter := filepath.Join(runtimeDir, "calls.log")

			cfgPath := writeTestConfig(t, runtimeDir, config.Default())
			trustPath := config.TrustedPath(filepath.Dir(cfgPath))

			repoDir := createTestGitRepo(t, "toctou-"+tc.name)
			repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
				"slow_repo": mockUpstreamConfig(
					tc.scope, "meta",
					"--list-started-file", startedFile,
					"--list-release-file", releaseFile,
					"--call-counter", callCounter,
				),
			})
			trustRepoConfig(t, trustPath, repoCfgPath)

			sockPath, d := startTestDaemonWithInstance(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				CacheDir:   cacheDir,
				AuthDir:    authDir,
				TrustPath:  trustPath,
				Version:    "1.0.0",
			})

			client := NewClient(sockPath)
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()

			// Pre-sync once with releaseFile present so the tool is already indexed in repoCats
			// and CallTool goes straight into acquireUpstream (without blocking in lazy sync first).
			require.NoError(t, os.WriteFile(releaseFile, []byte("go\n"), 0o600))
			_, err := client.Sync(ctx, SyncRequest{Server: "slow_repo", Cwd: repoDir})
			require.NoError(t, err)
			require.NoError(t, os.Remove(startedFile))
			require.NoError(t, os.Remove(releaseFile))

			callErrCh := make(chan error, 1)
			go func() {
				_, callErr := client.CallTool(ctx, ToolCallRequest{
					ID:  "slow_repo__get_items",
					Cwd: repoDir,
				})
				callErrCh <- callErr
			}()

			// Wait until pool.Acquire is mid-handshake (after resolveEffectiveView saw trusted),
			// then revoke trust (and optionally reload) BEFORE releasing the upstream handshake.
			waitForFile(t, startedFile)
			removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
			require.NoError(t, err)
			assert.True(t, removed)
			if tc.withReload {
				_, err = client.Reload(ctx)
				require.NoError(t, err)
			}

			require.NoError(t, os.WriteFile(releaseFile, []byte("go\n"), 0o600))

			callErr := <-callErrCh
			require.Error(t, callErr)
			assert.Contains(t, callErr.Error(), "403")
			assert.Contains(t, callErr.Error(), "hub trust")
			assert.Equal(t, 0, countLines(t, callCounter), "untrusted repo tool must NEVER be invoked")

			// Verify pool retained zero running instances for slow_repo.
			srvs, err := client.ServersForCwd(ctx, "", repoDir)
			require.NoError(t, err)
			require.Len(t, srvs.Servers, 1)
			assert.Equal(t, StateUntrusted, srvs.Servers[0].State)
			require.Eventually(t, func() bool {
				return len(d.pool.Status()) == 0
			}, 3*time.Second, 20*time.Millisecond, "pool must not retain any untrusted upstream")
		})
	}
}

// waitForPID reads the process id that a mock server writes as it starts.
func waitForPID(t *testing.T, path string) (pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		raw, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(raw)))
		return err == nil && pid > 0
	}, 5*time.Second, 10*time.Millisecond)
	return pid
}

func untrustAndReload(ctx context.Context, t *testing.T, sock, trustPath, repoCfgPath string) {
	t.Helper()
	removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
	require.NoError(t, err)
	require.True(t, removed)
	_, err = NewClient(sock).Reload(ctx)
	require.NoError(t, err)
}

func TestUntrustStopsAServerWhoseClientLeftAsItStarted(t *testing.T) {
	t.Parallel()
	// How long the server takes to start: longer than the test looks, or short.
	for name, delay := range map[string]string{"while_it_starts": "10000", "once_it_runs": "2000"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			pidFile := filepath.Join(runtimeDir, "pid")
			trustPath := config.TrustedPath(runtimeDir)
			repoDir := createTestGitRepo(t, "client-left")
			repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
				"up": mockUpstreamConfig(config.ScopeShared, "rich", "--pid-file", pidFile, "--start-delay-ms", delay),
			})
			trustRepoConfig(t, trustPath, repoCfgPath)
			var logged lockedBuffer
			sock, d := startTestDaemonWithInstance(t, Options{
				RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: trustPath, Version: "1.0.0",
				ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
				Logger:     slog.New(slog.NewTextHandler(&logged, nil)),
				PoolOpts:   pool.Options{TerminateDuration: 200 * time.Millisecond},
			})
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			conn, err := DialMCP(ctx, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough, Cwd: repoDir, Version: "1.0.0"})
			require.NoError(t, err)
			pid := waitForPID(t, pidFile)
			require.NoError(t, conn.Close())
			require.Eventually(t, func() bool {
				return strings.Contains(logged.String(), "client disconnected before passthrough MCP session started")
			}, 5*time.Second, 10*time.Millisecond)
			if name == "once_it_runs" {
				require.Eventually(t, func() bool { return len(d.pool.Status()) == 1 }, 8*time.Second, 10*time.Millisecond)
			}

			untrustAndReload(ctx, t, sock, trustPath, repoCfgPath)

			waitForProcessGone(t, pid)
		})
	}
}

// A caller gives up on its first call while the server starts. Whatever
// connections that call opened, untrust stops them.
func TestUntrustStopsAServerWhoseFirstCallGaveUp(t *testing.T) {
	t.Parallel()
	runtimeDir := shortTempDir(t)
	pidFile := filepath.Join(runtimeDir, "pid")
	trustPath := config.TrustedPath(runtimeDir)
	repoDir := createTestGitRepo(t, "call-gave-up")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"up": mockUpstreamConfig(config.ScopeShared, "rich", "--pid-file", pidFile, "--start-delay-ms", "1000"),
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	var logged lockedBuffer
	sock, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: trustPath,
		ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
		Logger:     slog.New(slog.NewTextHandler(&logged, nil)),
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	callCtx, giveUp := context.WithCancel(ctx)
	defer giveUp()
	answer := make(chan error, 1)
	go func() {
		_, err := NewClient(sock).CallTool(callCtx, ToolCallRequest{ID: "up__valid_tool", Cwd: repoDir})
		answer <- err
	}()
	pid := waitForPID(t, pidFile)
	giveUp()
	require.Error(t, <-answer)
	require.Eventually(t, func() bool { return strings.Contains(logged.String(), `msg="tool call"`) },
		5*time.Second, 10*time.Millisecond, "the daemon has not ended the call")

	untrustAndReload(ctx, t, sock, trustPath, repoCfgPath)

	require.Eventually(t, func() bool { return testutil.ProcessGone(pid) }, 10*time.Second, 20*time.Millisecond)
	assert.Empty(t, d.pool.Status())
}

// A caller is still waiting for the server when the repository is untrusted.
func TestUntrustStopsAServerThatStillStarts(t *testing.T) {
	t.Parallel()
	runtimeDir := shortTempDir(t)
	pidFile := filepath.Join(runtimeDir, "pid")
	trustPath := config.TrustedPath(runtimeDir)
	repoDir := createTestGitRepo(t, "still-starts")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"up": mockUpstreamConfig(config.ScopeShared, "rich", "--pid-file", pidFile, "--start-delay-ms", "10000"),
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	sock, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: trustPath,
		ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
		PoolOpts:   pool.Options{TerminateDuration: 200 * time.Millisecond},
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	view := d.resolveEffectiveView(repoDir)
	answer := make(chan error, 1)
	go func() {
		_, _, err := d.startUpstream(ctx, view, "session", repoDir, "up", view.cfg.Servers["up"])
		answer <- err
	}()
	pid := waitForPID(t, pidFile)

	untrustAndReload(ctx, t, sock, trustPath, repoCfgPath)

	waitForProcessGone(t, pid)
	require.ErrorIs(t, <-answer, errRepoUntrusted)
}

// A repository's server is taken away, and is back and started again before the old
// process has ended. The daemon must know the new one, or no untrust stops it.
func TestUntrustStopsAServerThatStartedAsTheOldOneStopped(t *testing.T) {
	t.Parallel()
	for _, taken := range []string{"untrusted", "out_of_the_file", "changed", "refused_to_a_caller"} {
		t.Run(taken, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			trustPath := config.TrustedPath(runtimeDir)
			repoDir := createTestGitRepo(t, "back-again")
			up := mockUpstreamConfig(config.ScopeShared, "rich", "--close-delay-ms", "1000")
			write := func(name string, srv config.ServerConfig) (repoCfgPath string) {
				repoCfgPath = writeRepoConfig(t, repoDir, map[string]config.ServerConfig{name: srv})
				trustRepoConfig(t, trustPath, repoCfgPath)
				return repoCfgPath
			}
			repoCfgPath := write("up", up)
			sock, d := startTestDaemonWithInstance(t, Options{
				RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: trustPath,
				ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
			})
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			start := func() (effectiveView, *pool.Upstream) {
				view := d.resolveEffectiveView(repoDir)
				u, _, err := d.startUpstream(ctx, view, "session", repoDir, "up", view.cfg.Servers["up"])
				require.NoError(t, err)
				return view, u
			}
			view, u := start()

			switch taken {
			case "out_of_the_file":
				write("other", up)
			case "changed":
				other := up
				other.MaxInflight = 3
				write("up", other)
			default:
				_, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
				require.NoError(t, err)
			}
			stopped := make(chan error, 1)
			go func() {
				if taken == "refused_to_a_caller" {
					key, srvCfg := poolServerKey(view, "up"), view.cfg.Servers["up"]
					d.discardUntrustedUpstream(view, "up", srvCfg, key, serverConfigToSpec(key, srvCfg), u)
					stopped <- nil
					return
				}
				_, err := NewClient(sock).Reload(ctx)
				stopped <- err
			}()
			require.Eventually(t, func() bool { return len(d.pool.Status()) == 0 }, 5*time.Second, time.Millisecond)
			write("up", up)
			start()
			require.NoError(t, <-stopped)
			require.Len(t, d.pool.Status(), 1)

			untrustAndReload(ctx, t, sock, trustPath, repoCfgPath)

			assert.Empty(t, d.pool.Status(), "the server of an untrusted repository runs")
		})
	}
}

// A repository is untrusted and trusted again while a session's server starts. A later
// reload must still know the server, to stop it once it is taken out of the file.
func TestAServerTrustedAgainAsItStartsStaysKnown(t *testing.T) {
	t.Parallel()
	runtimeDir := shortTempDir(t)
	started, release := filepath.Join(runtimeDir, "started"), filepath.Join(runtimeDir, "release")
	trustPath := config.TrustedPath(runtimeDir)
	repoDir := createTestGitRepo(t, "stays-known")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"up": mockUpstreamConfig(config.ScopeSession, "meta", "--list-started-file", started, "--list-release-file", release),
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	sock, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: trustPath,
		ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	view := d.resolveEffectiveView(repoDir)
	answer := make(chan error, 1)
	go func() {
		_, _, err := d.startUpstream(ctx, view, "session", repoDir, "up", view.cfg.Servers["up"])
		answer <- err
	}()
	waitForFile(t, started)
	untrustAndReload(ctx, t, sock, trustPath, repoCfgPath)
	trustRepoConfig(t, trustPath, repoCfgPath)
	require.NoError(t, os.WriteFile(release, []byte("go\n"), 0o600))
	require.NoError(t, <-answer)
	require.Len(t, d.pool.Status(), 1)

	writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"other": mockUpstreamConfig(config.ScopeSession, "rich")})
	trustRepoConfig(t, trustPath, repoCfgPath)
	_, err := NewClient(sock).Reload(ctx)
	require.NoError(t, err)

	assert.Empty(t, d.pool.Status(), "a server that is no longer in the file runs")
}

func TestAServerRemovedDuringItsFirstCallIsNotLeftRunning(t *testing.T) {
	t.Parallel()
	runtimeDir := shortTempDir(t)
	started, release := filepath.Join(runtimeDir, "started"), filepath.Join(runtimeDir, "release")
	starts := filepath.Join(runtimeDir, "starts")
	cfg := config.Default()
	cfg.Servers["up"] = mockUpstreamConfig(config.ScopeShared, "meta",
		"--list-started-file", started, "--list-release-file", release, "--start-counter", starts)
	sock, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, ConfigPath: writeTestConfig(t, runtimeDir, cfg),
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	client := NewClient(sock)

	answer := make(chan error, 1)
	go func() {
		_, err := client.CallTool(ctx, ToolCallRequest{ID: "up__get_items"})
		answer <- err
	}()
	waitForFile(t, started)
	writeTestConfig(t, runtimeDir, config.Default())
	_, err := client.Reload(ctx)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(release, []byte("go\n"), 0o600))

	require.ErrorContains(t, <-answer, "changed or is no longer trusted")
	assert.Empty(t, d.pool.Status(), "a server that is in no settings runs")
	assert.Equal(t, 1, countLines(t, starts), "started again after it was removed, not only to be listed")
}

// A server is removed, changed or untrusted after the daemon asked whether it may
// start it and before the pool knows of the start, so the reload finds nothing to stop.
func TestAServerTakenAwayJustAsItStartsIsStopped(t *testing.T) {
	t.Parallel()
	for _, from := range []string{"global_removed", "global_changed", "repository"} {
		for _, caller := range []string{"waits", "leaves"} {
			t.Run(from+"/caller_"+caller, func(t *testing.T) {
				t.Parallel()
				runtimeDir := shortTempDir(t)
				pidFile := filepath.Join(runtimeDir, "pid")
				args := []string{"--pid-file", pidFile}
				if caller == "leaves" {
					args = append(args, "--start-delay-ms", "10000") // still starting when the caller goes
				}
				srv := mockUpstreamConfig(config.ScopeShared, "rich", args...)
				trustPath := config.TrustedPath(runtimeDir)
				cfg, cwd, repoCfgPath := config.Default(), "", ""
				if from != "repository" {
					cfg.Servers["up"] = srv
				} else {
					cwd = createTestGitRepo(t, "taken-away")
					repoCfgPath = writeRepoConfig(t, cwd, map[string]config.ServerConfig{"up": srv})
					trustRepoConfig(t, trustPath, repoCfgPath)
				}

				// The pool reads the clock before it notes a shared start.
				var hold atomic.Bool
				reached, release := make(chan struct{}), make(chan struct{})
				sock, d := startTestDaemonWithInstance(t, Options{
					RuntimeDir: runtimeDir, CacheDir: runtimeDir, TrustPath: trustPath,
					ConfigPath: writeTestConfig(t, runtimeDir, cfg),
					PoolOpts: pool.Options{TerminateDuration: 200 * time.Millisecond, Now: func() time.Time {
						if hold.CompareAndSwap(true, false) {
							close(reached)
							<-release
						}
						return time.Now()
					}},
				})
				goOn := sync.OnceFunc(func() { close(release) })
				defer goOn()
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				callerCtx, leave := context.WithCancel(ctx)
				defer leave()

				view := d.resolveEffectiveView(cwd)
				answer := make(chan error, 1)
				hold.Store(true)
				go func() {
					_, _, err := d.startUpstream(callerCtx, view, "caller", cwd, "up", view.cfg.Servers["up"])
					answer <- err
				}()
				select {
				case <-reached:
				case <-ctx.Done():
					t.Fatal("the start never reached the pool")
				}
				if from == "repository" {
					untrustAndReload(ctx, t, sock, trustPath, repoCfgPath)
				} else {
					next := config.Default()
					if from == "global_changed" {
						srv.Args = append(slices.Clone(srv.Args), "--tag", "v2")
						next.Servers["up"] = srv
					}
					writeTestConfig(t, runtimeDir, next)
					_, err := NewClient(sock).Reload(ctx)
					require.NoError(t, err)
				}
				goOn()
				pid := waitForPID(t, pidFile)
				if caller == "leaves" {
					leave()
				}

				err := <-answer
				if from != "repository" {
					var refusal *core.Refusal
					if assert.ErrorAs(t, err, &refusal) {
						assert.Equal(t, core.ServerChanged, refusal.Kind)
					}
				} else {
					require.ErrorIs(t, err, errRepoUntrusted)
				}
				waitForProcessGone(t, pid)
				assert.Empty(t, d.pool.Status())
			})
		}
	}
}

// A session server's settings change while one session starts it. A call that
// another session has running on the old settings goes on to its end.
func TestAReloadDuringAStartLeavesOtherSessionsAlone(t *testing.T) {
	t.Parallel()
	holding, release := make(chan struct{}), make(chan struct{})
	starting, start := make(chan struct{}, 9), make(chan struct{})
	var gate atomic.Bool
	up := mcp.NewServer(&mcp.Implementation{Name: "up", Version: "1"}, &mcp.ServerOptions{
		SubscribeHandler:   func(context.Context, *mcp.SubscribeRequest) error { return nil },
		UnsubscribeHandler: func(context.Context, *mcp.UnsubscribeRequest) error { return nil },
	})
	up.AddResource(&mcp.Resource{URI: "test://r", Name: "r"},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{}, nil
		})
	addTool(up, "get")
	up.AddTool(&mcp.Tool{Name: "hold", InputSchema: map[string]any{"type": "object"}, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			close(holding)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
		})
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return up }, nil)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"tools/list"`)) && gate.CompareAndSwap(true, false) {
			starting <- struct{}{}
			<-start
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })
	free := sync.OnceFunc(func() { close(release) })

	dir, cfg := shortTempDir(t), config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: ts.URL, Scope: config.ScopeSession}
	sock, _ := startTestDaemonWithInstance(t, Options{
		RuntimeDir: dir, CacheDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0",
	})
	// Before the daemon stops, which would otherwise wait for the held call.
	t.Cleanup(free)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err := NewClient(sock).Sync(ctx, SyncRequest{Server: "up"})
	require.NoError(t, err)

	type answer struct {
		res *mcp.CallToolResult
		err error
	}
	call := func(id string) <-chan answer {
		session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta, Version: "1.0.0"})
		out := make(chan answer, 1)
		go func() {
			res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": id}})
			out <- answer{res, err}
		}()
		return out
	}
	held := call("up__hold")
	select {
	case <-holding:
	case got := <-held:
		t.Fatalf("the call did not reach the server: %+v, %v", got.res, got.err)
	}
	gate.Store(true)
	other := call("up__get")
	select {
	case <-starting:
	case got := <-other:
		t.Fatalf("the call did not start the server: %+v, %v", got.res, got.err)
	}
	changed := cfg.Servers["up"]
	changed.MaxInflight = 3
	cfg.Servers["up"] = changed
	writeTestConfig(t, dir, cfg)
	_, err = NewClient(sock).Reload(ctx)
	require.NoError(t, err)
	// A session that came after the change subscribes while the old start goes on.
	const uri = "mcp-hub://server/up/test://r"
	updates := make(chan string, 1)
	client := mcp.NewClient(&mcp.Implementation{Name: "later", Version: "1"},
		&mcp.ClientOptions{ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			updates <- req.Params.URI
		}})
	acked := attachSubscriptionsAckSignal(client)
	conn, err := DialMCP(ctx, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough, Version: "1.0.0"})
	require.NoError(t, err)
	later, err := client.Connect(ctx, &mcp.IOTransport{Reader: io.NopCloser(conn), Writer: conn}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = later.Close() })
	require.NoError(t, later.Subscribe(ctx, &mcp.SubscribeParams{URI: uri}))
	waitForSubscriptionAck(t, acked) // Subscribe itself does not wait for the server.
	close(start)

	var got answer
	select {
	case got = <-other:
	// A stop that waits for another session's call is given up after shutdownTimeout.
	case <-time.After(shutdownTimeout - 2*time.Second):
		t.Fatal("the refused call waits for another session's call")
	}
	require.NoError(t, got.err)
	assert.True(t, got.res.IsError, "the call that started the server had other settings")
	free()
	got = <-held
	require.NoError(t, got.err)
	assert.False(t, got.res.IsError, "the other session's call was cut: %v", got.res.Content)
	require.NoError(t, up.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: "test://r"}))
	select {
	case changed := <-updates:
		assert.Equal(t, uri, changed)
	case <-time.After(5 * time.Second):
		t.Fatal("the refused call took away another session's subscription")
	}
}

// A start with older settings can end after one with newer settings. A reload compares the
// record with the process that runs, so it must be the newer one.
func TestAStartThatEndsLateLeavesTheNewerRecord(t *testing.T) {
	t.Parallel()
	d := &Daemon{trackedRepo: map[string]trackedRepoServer{}}
	older, newer := mockUpstreamConfig(config.ScopeShared, "rich"), mockUpstreamConfig(config.ScopeShared, "meta")
	record := func(srv config.ServerConfig) {
		d.trackRepoServer("key", "/repo", "up", srv, serverConfigToSpec("key", srv))
	}
	late := func() { d.trackRepoServerIfAbsent("key", "/repo", "up", older, serverConfigToSpec("key", older)) }

	record(newer)
	late()
	assert.Equal(t, newer, d.trackedRepo["key"].srvCfg)

	d.untrackRepoServer("key")
	late()
	assert.Equal(t, older, d.trackedRepo["key"].srvCfg)
}

// A session keeps the servers it starts with. One whose settings change meanwhile is
// among them, and the first call connects it with the new settings.
func TestAPassthroughSessionKeepsAServerChangedAsItStarted(t *testing.T) {
	t.Parallel()
	runtimeDir := shortTempDir(t)
	started, release := filepath.Join(runtimeDir, "started"), filepath.Join(runtimeDir, "release")
	cfg := config.Default()
	up := mockUpstreamConfig(config.ScopeSession, "meta", "--list-started-file", started, "--list-release-file", release)
	cfg.Servers["up"] = up
	sock, _ := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, Version: "1.0.0", ConfigPath: writeTestConfig(t, runtimeDir, cfg),
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	changed := make(chan error, 1)
	go func() {
		for !fileExists(started) && ctx.Err() == nil {
			time.Sleep(5 * time.Millisecond)
		}
		up.MaxInflight = 3
		next := config.Default()
		next.Servers["up"] = up
		err := config.Save(filepath.Join(runtimeDir, "config.toml"), next)
		if err == nil {
			_, err = NewClient(sock).Reload(ctx)
		}
		appendCounterLine(release, "go")
		changed <- err
	}()
	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough, Version: "1.0.0"})
	require.NoError(t, <-changed)

	tools, err := session.ListTools(ctx, nil)
	require.NoError(t, err)
	require.NotEmpty(t, tools.Tools, "the session has no tools of the server")
	res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "up__get_items"})
	require.NoError(t, err)
	assert.False(t, res.IsError, "%v", res.Content)
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestDiscardUntrustedUpstreamPreservesNewerAndClosesOtherSessions(t *testing.T) {
	t.Parallel()

	t.Run("session untrust closes other session upstream without orphaning", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "n1-sess-untrust")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_sess": mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "sess-v1"),
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		sockPath, d := startTestDaemonWithInstance(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		// Session B holds a live session-scope repo subprocess.
		sessB := dialTestMCPClient(t, DialMCPOptions{
			SocketPath: sockPath,
			Mode:       ModePassthrough,
			Cwd:        repoDir,
			Version:    "1.0.0",
		})
		payloadB := decodeRichPayload(t, mustCallTool(ctx, t, sessB, "repo_sess__valid_tool"))
		assert.Equal(t, "sess-v1", payloadB.Tag)
		require.True(t, testutil.ProcessAlive(payloadB.PID))

		// Session A acquires the same repo server while trusted, then repo is untrusted
		// and Session A triggers discardUntrustedUpstream without a reload.
		viewV1 := d.resolveEffectiveView(repoDir)
		srvCfgV1 := viewV1.cfg.Servers["repo_sess"]
		poolKey := poolServerKey(viewV1, "repo_sess")
		specV1 := serverConfigToSpec(poolKey, srvCfgV1)

		uA, err := d.acquireUpstream(ctx, viewV1, "sess-a", repoDir, "repo_sess", srvCfgV1)
		require.NoError(t, err)
		require.True(t, uA.Healthy())

		removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
		require.NoError(t, err)
		assert.True(t, removed)

		d.discardUntrustedUpstream(viewV1, "repo_sess", srvCfgV1, poolKey, specV1, uA)

		// Both Session A's upstream and Session B's live subprocess must be closed (never orphaned).
		assert.False(t, uA.Healthy())
		waitForProcessGone(t, payloadB.PID)
		require.Eventually(t, func() bool {
			return len(d.pool.Status()) == 0
		}, 3*time.Second, 20*time.Millisecond)
		assert.Empty(t, d.snapshotTrackedRepoServers())
	})

	t.Run("shared re-trust v2 stays tracked and cached when stale v1 is discarded", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "n1-shared-retrust")
		srvV1 := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "shared-v1")
		otherSrv := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "other-keep")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_shr":  srvV1,
			"other_srv": otherSrv,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		sockPath, d := startTestDaemonWithInstance(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		client := NewClient(sockPath)
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		// Sync and acquire v1.
		_, err := client.Sync(ctx, SyncRequest{Cwd: repoDir})
		require.NoError(t, err)
		viewV1 := d.resolveEffectiveView(repoDir)
		poolKey := poolServerKey(viewV1, "repo_shr")
		specV1 := serverConfigToSpec(poolKey, srvV1)

		uV1, err := d.acquireUpstream(ctx, viewV1, "", repoDir, "repo_shr", srvV1)
		require.NoError(t, err)

		// Update repo_shr to v2 (keeping other_srv) and re-trust, then acquire + sync v2.
		srvV2 := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "shared-v2")
		writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_shr":  srvV2,
			"other_srv": otherSrv,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		callV2, err := client.CallTool(ctx, ToolCallRequest{ID: "repo_shr__valid_tool", Cwd: repoDir})
		require.NoError(t, err)
		payloadV2 := decodeHTTPRichPayload(t, callV2)
		assert.Equal(t, "shared-v2", payloadV2.Tag)
		_, err = client.Sync(ctx, SyncRequest{Server: "repo_shr", Cwd: repoDir})
		require.NoError(t, err)

		specV2 := serverConfigToSpec(poolKey, srvV2).Normalized()

		// Stale v1 discard must NOT evict v2, erase v2's tracking entry, or wipe v2/other_srv from repoCats.
		d.discardUntrustedUpstream(viewV1, "repo_shr", srvV1, poolKey, specV1, uV1)

		callV2Again, err := client.CallTool(ctx, ToolCallRequest{ID: "repo_shr__valid_tool", Cwd: repoDir})
		require.NoError(t, err)
		payloadV2Again := decodeHTTPRichPayload(t, callV2Again)
		assert.Equal(t, payloadV2.PID, payloadV2Again.PID, "stale v1 discard must not evict live v2 shared upstream")

		d.repoMu.Lock()
		rec, tracked := d.trackedRepo[poolKey]
		d.repoMu.Unlock()
		require.True(t, tracked, "v2 tracking entry must remain present after stale v1 discard")
		assert.True(t, rec.spec.Equal(specV2))

		d.catMu.RLock()
		repoCat := d.repoCats[viewV1.repoPath].Clone()
		d.catMu.RUnlock()
		require.NotNil(t, repoCat)
		assert.Equal(t, catalog.StaticConfigHash(srvV2), repoCat.Servers["repo_shr"].StaticConfigHash)
		assert.Contains(t, repoCat.Servers, "other_srv")

		// Also verify restoreRepoTrackingIfLive recovers v2 tracking if stale v1 transiently overwrote it.
		d.trackRepoServer(poolKey, viewV1.repoPath, "repo_shr", srvV1, specV1)
		d.discardUntrustedUpstream(viewV1, "repo_shr", srvV1, poolKey, specV1, uV1)
		d.repoMu.Lock()
		recRestored, trackedRestored := d.trackedRepo[poolKey]
		d.repoMu.Unlock()
		require.True(t, trackedRestored)
		assert.True(t, recRestored.spec.Equal(specV2))

		// Prove v2 remains evictable on subsequent untrust + reload.
		removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
		require.NoError(t, err)
		assert.True(t, removed)
		_, err = client.Reload(ctx)
		require.NoError(t, err)
		waitForProcessGone(t, payloadV2.PID)
	})

	t.Run("session re-trust v2 preserves live v2 session while closing stale v1", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "n1-sess-retrust")
		srvV1 := mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "sess-v1")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_sess": srvV1,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		sockPath, d := startTestDaemonWithInstance(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		viewV1 := d.resolveEffectiveView(repoDir)
		poolKey := poolServerKey(viewV1, "repo_sess")
		specV1 := serverConfigToSpec(poolKey, srvV1)

		uV1, err := d.acquireUpstream(ctx, viewV1, "sess-v1", repoDir, "repo_sess", srvV1)
		require.NoError(t, err)
		// Seed a v1 catalog entry so deleteRepoCatalogServerIfHash covers single-entry pruning too.
		d.updateServerCatalogTools(viewV1, "repo_sess", srvV1, uV1.Tools())

		// Re-trust to v2 and open Session B on v2.
		srvV2 := mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "sess-v2")
		writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_sess": srvV2,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		sessB := dialTestMCPClient(t, DialMCPOptions{
			SocketPath: sockPath,
			Mode:       ModePassthrough,
			Cwd:        repoDir,
			Version:    "1.0.0",
		})
		payloadB2 := decodeRichPayload(t, mustCallTool(ctx, t, sessB, "repo_sess__valid_tool"))
		assert.Equal(t, "sess-v2", payloadB2.Tag)

		// Discard stale v1: closes uV1 and prunes stale v1 repoCat entry, while preserving Session B's live v2!
		d.discardUntrustedUpstream(viewV1, "repo_sess", srvV1, poolKey, specV1, uV1)
		assert.False(t, uV1.Healthy())

		payloadB2Again := decodeRichPayload(t, mustCallTool(ctx, t, sessB, "repo_sess__valid_tool"))
		assert.Equal(t, payloadB2.PID, payloadB2Again.PID, "stale v1 discard must not kill live v2 session")

		// Untrust + reload still terminates Session B's v2 subprocess (proving it remained tracked).
		removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
		require.NoError(t, err)
		assert.True(t, removed)
		_, err = NewClient(sockPath).Reload(ctx)
		require.NoError(t, err)
		waitForProcessGone(t, payloadB2.PID)
	})
}

func TestReloadCorruptTokenStorePreservesRunningSharedOAuth(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	oauthSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "still-alive-oauth",
		requireBearer: "corrupt-test-token",
	})
	tokensPath := config.TokensPath(authDir)
	validToken := auth.TokenRecord{
		Server:   "oauth_keep",
		Endpoint: oauthSrv.server.URL,
		Token: &oauth2.Token{
			AccessToken: "corrupt-test-token",
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Hour),
		},
	}
	require.NoError(t, auth.NewFileStore(tokensPath).Put(validToken))

	cfg := config.Default()
	cfg.Servers["oauth_keep"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       oauthSrv.server.URL,
		Auth:      config.AuthOAuth,
		Scope:     config.ScopeShared,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	var logBuf safeBuffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		Logger:     logger,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Start the shared OAuth upstream cleanly.
	resp1, err := client.CallTool(ctx, ToolCallRequest{ID: "oauth_keep__ping"})
	require.NoError(t, err)
	assert.Contains(t, fmt.Sprint(resp1.Content), "still-alive-oauth")

	// Corrupt tokens.json and reload: daemon must log a warning and MUST NOT evict oauth_keep!
	require.NoError(t, os.WriteFile(tokensPath, []byte("{corrupt-json"), 0o600))
	reloadResp, err := client.Reload(ctx)
	require.NoError(t, err)
	assert.NotContains(t, reloadResp.EvictedShared, "oauth_keep")
	assert.Contains(t, logBuf.String(), "failed to read OAuth token store during reload")

	srvs, err := client.Servers(ctx, "")
	require.NoError(t, err)
	require.Len(t, srvs.Servers, 1)
	assert.Equal(t, "running", srvs.Servers[0].State, "corrupt token store must not evict healthy shared OAuth upstream")
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type rotatingRefreshServer struct {
	server        *httptest.Server
	refreshCalls  atomic.Int32
	mu            sync.Mutex
	expectedByKey map[string]string
	nextAccess    map[string]string
}

func startRotatingRefreshServer(t *testing.T, initial map[string]struct{ refresh, access string }) *rotatingRefreshServer {
	t.Helper()

	rs := &rotatingRefreshServer{
		expectedByKey: make(map[string]string, len(initial)),
		nextAccess:    make(map[string]string, len(initial)),
	}
	for clientID, pair := range initial {
		rs.expectedByKey[clientID] = pair.refresh
		rs.nextAccess[clientID] = pair.access
	}

	rs.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		clientID := r.FormValue("client_id")
		if user, _, ok := r.BasicAuth(); ok && user != "" {
			clientID = user
		}
		gotRT := r.FormValue("refresh_token")

		// Small delay so concurrent ScopeSession callers overlap on the shared refresh mutex.
		time.Sleep(35 * time.Millisecond)

		rs.mu.Lock()
		wantRT, ok := rs.expectedByKey[clientID]
		accessTok := rs.nextAccess[clientID]
		if !ok || gotRT != wantRT {
			rs.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"refresh token already rotated"}`))
			return
		}
		callNum := rs.refreshCalls.Add(1)
		rotatedRT := fmt.Sprintf("%s-rot-%d", wantRT, callNum)
		rs.expectedByKey[clientID] = rotatedRT
		rs.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  accessTok,
			"token_type":    "Bearer",
			"refresh_token": rotatedRT,
			"expires_in":    3600,
		})
	}))
	t.Cleanup(rs.server.Close)
	return rs
}

func oauthHandlerCount(d *Daemon) int {
	d.oauthMu.Lock()
	defer d.oauthMu.Unlock()
	return len(d.oauthHandlers)
}

func hasOAuthHandler(d *Daemon, storeKey, endpoint string) bool {
	d.oauthMu.Lock()
	defer d.oauthMu.Unlock()
	_, ok := d.oauthHandlers[oauthHandlerKey{storeKey: storeKey, endpoint: strings.TrimSpace(endpoint)}]
	return ok
}

func TestSharedOAuthHandlerCacheAndEviction(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	tokenSrv := startRotatingRefreshServer(t, map[string]struct{ refresh, access string }{
		"global-client": {refresh: "rt-global-1", access: "fresh-global-tok"},
		"repo-client":   {refresh: "rt-repo-1", access: "fresh-repo-tok"},
	})
	globalMCP1 := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "global-oauth-1",
		requireBearer: "fresh-global-tok",
	})
	globalMCP2 := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "global-oauth-2",
		requireBearer: "fresh-global-tok",
	})
	repoMCP1 := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "repo-oauth-1",
		requireBearer: "fresh-repo-tok",
	})
	repoMCP2 := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "repo-oauth-2",
		requireBearer: "fresh-repo-tok",
	})

	cfg := config.Default()
	cfg.Servers["oa_sess"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       globalMCP1.server.URL,
		Auth:      config.AuthOAuth,
		Scope:     config.ScopeSession,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	repoDir := createTestGitRepo(t, "oauth-cache-repo")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_oa": {
			Transport: config.TransportHTTP,
			URL:       repoMCP1.server.URL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeSession,
		},
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	loadedRepo, err := config.LoadRepoConfig(repoCfgPath)
	require.NoError(t, err)
	repoKey := TokenStoreKey(loadedRepo.Path, "repo_oa")

	store := auth.NewFileStore(config.TokensPath(authDir))
	require.NoError(t, store.Put(auth.TokenRecord{
		Server:   "oa_sess",
		Endpoint: globalMCP1.server.URL,
		ClientID: "global-client",
		TokenURL: tokenSrv.server.URL,
		Token: &oauth2.Token{
			AccessToken:  "expired-global-tok",
			RefreshToken: "rt-global-1",
			TokenType:    "Bearer",
			Expiry:       time.Now().Add(-time.Minute),
		},
	}))
	require.NoError(t, store.Put(auth.TokenRecord{
		Server:   repoKey,
		Endpoint: repoMCP1.server.URL,
		ClientID: "repo-client",
		TokenURL: tokenSrv.server.URL,
		Token: &oauth2.Token{
			AccessToken:  "expired-repo-tok",
			RefreshToken: "rt-repo-1",
			TokenType:    "Bearer",
			Expiry:       time.Now().Add(-time.Minute),
		},
	}))

	sockPath, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("reuses identical DaemonOAuthHandler pointer across global and repo factories", func(t *testing.T) {
		globalSpec := pool.UpstreamSpec{Name: "oa_sess", URL: globalMCP1.server.URL, Auth: config.AuthOAuth}
		h1, ok := d.oauthHandlerForSpec(globalSpec).(*auth.DaemonOAuthHandler)
		require.True(t, ok)
		h2, ok := d.oauthHandlerForSpec(globalSpec).(*auth.DaemonOAuthHandler)
		require.True(t, ok)
		assert.Same(t, h1, h2)

		view := d.resolveEffectiveView(repoDir)
		repoFactory := d.poolOptsForView(view).OAuthHandlerFactory
		require.NotNil(t, repoFactory)
		r1, ok := repoFactory(pool.UpstreamSpec{Name: "repo_oa", URL: repoMCP1.server.URL, Auth: config.AuthOAuth}).(*auth.DaemonOAuthHandler)
		require.True(t, ok)
		r2, ok := d.oauthHandlerForSpec(pool.UpstreamSpec{Name: repoKey, URL: repoMCP1.server.URL, Auth: config.AuthOAuth}).(*auth.DaemonOAuthHandler)
		require.True(t, ok)
		assert.Same(t, r1, r2)
		assert.NotSame(t, h1, r1)
	})

	t.Run("concurrent ScopeSession global calls share one refresh mutex (exactly 1 refresh)", func(t *testing.T) {
		// Pre-index via catalog sync first? No — let concurrent calls themselves refresh!
		// First sync would already refresh; instead call CallTool after seeding catalog so both
		// concurrent sessions hit acquireUpstream simultaneously against the expired token.
		globalEntry := catalog.ServerEntry{
			Name:             "oa_sess",
			StaticConfigHash: catalog.StaticConfigHash(cfg.Servers["oa_sess"]),
			SyncedAt:         time.Now().UTC(),
			Tools: []catalog.ToolEntry{{
				Name: "ping",
				Tool: &mcp.Tool{
					Name:        "ping",
					InputSchema: map[string]any{"type": "object"},
					Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
				},
			}},
		}
		d.commitServerCatalogEntry(d.resolveEffectiveView(""), "oa_sess", globalEntry, "", false)

		const workers = 3
		startCh := make(chan struct{})
		errCh := make(chan error, workers)
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startCh
				resp, callErr := client.CallTool(ctx, ToolCallRequest{ID: "oa_sess__ping"})
				if callErr != nil {
					errCh <- callErr
					return
				}
				if !strings.Contains(fmt.Sprint(resp.Content), "global-oauth-1") {
					errCh <- fmt.Errorf("unexpected response content: %v", resp.Content)
					return
				}
				errCh <- nil
			}()
		}
		close(startCh)
		wg.Wait()
		close(errCh)

		for callErr := range errCh {
			require.NoError(t, callErr)
		}
		assert.Equal(t, int32(1), tokenSrv.refreshCalls.Load(), "concurrent ScopeSession upstreams must share a single refresh")
		assert.True(t, hasOAuthHandler(d, "oa_sess", globalMCP1.server.URL))
	})

	t.Run("concurrent ScopeSession repo calls share one refresh mutex (exactly 1 refresh)", func(t *testing.T) {
		repoView := d.resolveEffectiveView(repoDir)
		repoEntry := catalog.ServerEntry{
			Name:             "repo_oa",
			StaticConfigHash: catalog.StaticConfigHash(repoView.cfg.Servers["repo_oa"]),
			SyncedAt:         time.Now().UTC(),
			Tools: []catalog.ToolEntry{{
				Name: "ping",
				Tool: &mcp.Tool{
					Name:        "ping",
					InputSchema: map[string]any{"type": "object"},
					Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
				},
			}},
		}
		d.commitServerCatalogEntry(repoView, "repo_oa", repoEntry, "", false)

		beforeCalls := tokenSrv.refreshCalls.Load()
		const workers = 3
		startCh := make(chan struct{})
		errCh := make(chan error, workers)
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-startCh
				resp, callErr := client.CallTool(ctx, ToolCallRequest{ID: "repo_oa__ping", Cwd: repoDir})
				if callErr != nil {
					errCh <- callErr
					return
				}
				if !strings.Contains(fmt.Sprint(resp.Content), "repo-oauth-1") {
					errCh <- fmt.Errorf("unexpected response content: %v", resp.Content)
					return
				}
				errCh <- nil
			}()
		}
		close(startCh)
		wg.Wait()
		close(errCh)

		for callErr := range errCh {
			require.NoError(t, callErr)
		}
		assert.Equal(t, beforeCalls+1, tokenSrv.refreshCalls.Load(), "concurrent repo ScopeSession upstreams must share a single refresh")
		assert.True(t, hasOAuthHandler(d, repoKey, repoMCP1.server.URL))
	})

	t.Run("reload evicts cached handlers on global logout, URL change, and auth change", func(t *testing.T) {
		beforePtr := d.oauthHandlerForSpec(pool.UpstreamSpec{Name: "oa_sess", URL: globalMCP1.server.URL, Auth: config.AuthOAuth})
		require.True(t, hasOAuthHandler(d, "oa_sess", globalMCP1.server.URL))

		// Logout global server + reload -> cached handler evicted even for ScopeSession.
		require.NoError(t, store.Delete("oa_sess"))
		_, err := client.Reload(ctx)
		require.NoError(t, err)
		assert.False(t, hasOAuthHandler(d, "oa_sess", globalMCP1.server.URL))

		// Re-populate cache for globalMCP1, change URL to globalMCP2 + reload -> old URL evicted.
		afterLogoutPtr := d.oauthHandlerForSpec(pool.UpstreamSpec{Name: "oa_sess", URL: globalMCP1.server.URL, Auth: config.AuthOAuth})
		assert.NotSame(t, beforePtr, afterLogoutPtr)
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   "oa_sess",
			Endpoint: globalMCP2.server.URL,
			Token:    &oauth2.Token{AccessToken: "fresh-global-tok", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)},
		}))
		cfg.Servers["oa_sess"] = config.ServerConfig{
			Transport: config.TransportHTTP,
			URL:       globalMCP2.server.URL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeSession,
		}
		writeTestConfig(t, runtimeDir, cfg)
		_, err = client.Reload(ctx)
		require.NoError(t, err)
		assert.False(t, hasOAuthHandler(d, "oa_sess", globalMCP1.server.URL))

		// Cache globalMCP2 handler, then switch auth off oauth + reload -> evicted.
		_ = d.oauthHandlerForSpec(pool.UpstreamSpec{Name: "oa_sess", URL: globalMCP2.server.URL, Auth: config.AuthOAuth})
		require.True(t, hasOAuthHandler(d, "oa_sess", globalMCP2.server.URL))
		cfg.Servers["oa_sess"] = config.ServerConfig{
			Transport: config.TransportHTTP,
			URL:       globalMCP2.server.URL,
			Auth:      config.AuthNone,
			Scope:     config.ScopeSession,
		}
		writeTestConfig(t, runtimeDir, cfg)
		_, err = client.Reload(ctx)
		require.NoError(t, err)
		assert.False(t, hasOAuthHandler(d, "oa_sess", globalMCP2.server.URL))
	})

	t.Run("reload evicts cached repo handlers on URL change, logout, and untrust", func(t *testing.T) {
		require.True(t, hasOAuthHandler(d, repoKey, repoMCP1.server.URL))

		// Change repo URL from repoMCP1 to repoMCP2 (re-trusted) + reload -> old URL evicted.
		_ = writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_oa": {
				Transport: config.TransportHTTP,
				URL:       repoMCP2.server.URL,
				Auth:      config.AuthOAuth,
				Scope:     config.ScopeSession,
			},
		})
		trustRepoConfig(t, trustPath, repoCfgPath)
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   repoKey,
			Endpoint: repoMCP2.server.URL,
			Token:    &oauth2.Token{AccessToken: "fresh-repo-tok", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)},
		}))
		_, err := client.Reload(ctx)
		require.NoError(t, err)
		assert.False(t, hasOAuthHandler(d, repoKey, repoMCP1.server.URL))

		// Call repo_oa on repoMCP2 so it is tracked & cached, then logout + reload -> evicted.
		resp, err := client.CallTool(ctx, ToolCallRequest{ID: "repo_oa__ping", Cwd: repoDir})
		require.NoError(t, err)
		assert.Contains(t, fmt.Sprint(resp.Content), "repo-oauth-2")
		require.True(t, hasOAuthHandler(d, repoKey, repoMCP2.server.URL))

		require.NoError(t, store.Delete(repoKey))
		_, err = client.Reload(ctx)
		require.NoError(t, err)
		assert.False(t, hasOAuthHandler(d, repoKey, repoMCP2.server.URL))

		// Re-cache both tracked and untracked repo handlers, then untrust repo + reload -> both evicted.
		_ = d.oauthHandlerForSpec(pool.UpstreamSpec{Name: repoKey, URL: repoMCP2.server.URL, Auth: config.AuthOAuth})
		untrackedRepoKey := TokenStoreKey(loadedRepo.Path, "untracked_oa")
		_ = d.oauthHandlerForSpec(pool.UpstreamSpec{Name: untrackedRepoKey, URL: repoMCP2.server.URL, Auth: config.AuthOAuth})
		require.True(t, hasOAuthHandler(d, repoKey, repoMCP2.server.URL))
		require.True(t, hasOAuthHandler(d, untrackedRepoKey, repoMCP2.server.URL))
		removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
		require.NoError(t, err)
		assert.True(t, removed)
		_, err = client.Reload(ctx)
		require.NoError(t, err)
		assert.False(t, hasOAuthHandler(d, repoKey, repoMCP2.server.URL))
		assert.False(t, hasOAuthHandler(d, untrackedRepoKey, repoMCP2.server.URL))
	})

	t.Run("shutdown and abortStartup clear all cached OAuth handlers", func(t *testing.T) {
		sdDir := shortTempDir(t)
		sdCfgPath := writeTestConfig(t, sdDir, config.Default())
		sd, err := New(Options{
			RuntimeDir: sdDir,
			ConfigPath: sdCfgPath,
			CacheDir:   filepath.Join(sdDir, "cache"),
			AuthDir:    filepath.Join(sdDir, "auth"),
			Version:    "1.0.0",
		})
		require.NoError(t, err)

		runCtx, runCancel := context.WithCancel(context.Background())
		runErrCh := make(chan error, 1)
		go func() { runErrCh <- sd.Run(runCtx) }()
		<-sd.Ready()

		_ = sd.oauthHandlerForSpec(pool.UpstreamSpec{Name: "srv_a", URL: "https://a.example/mcp", Auth: config.AuthOAuth})
		_ = sd.oauthHandlerForSpec(pool.UpstreamSpec{Name: "srv_b", URL: "https://b.example/mcp", Auth: config.AuthOAuth})
		require.Equal(t, 2, oauthHandlerCount(sd))

		runCancel()
		require.NoError(t, <-runErrCh)
		assert.Zero(t, oauthHandlerCount(sd), "shutdownResources must clear all cached OAuth handlers")

		// abortStartup path (canceled context before Run).
		abortDir := shortTempDir(t)
		abortDaemon, err := New(Options{
			RuntimeDir: abortDir,
			ConfigPath: writeTestConfig(t, abortDir, config.Default()),
			CacheDir:   filepath.Join(abortDir, "cache"),
			AuthDir:    filepath.Join(abortDir, "auth"),
			Version:    "1.0.0",
		})
		require.NoError(t, err)
		_ = abortDaemon.oauthHandlerForSpec(pool.UpstreamSpec{Name: "srv_abort", URL: "https://c.example/mcp", Auth: config.AuthOAuth})
		require.Equal(t, 1, oauthHandlerCount(abortDaemon))

		canceledCtx, cCancel := context.WithCancel(context.Background())
		cCancel()
		require.ErrorIs(t, abortDaemon.Run(canceledCtx), context.Canceled)
		assert.Zero(t, oauthHandlerCount(abortDaemon), "abortStartup must clear all cached OAuth handlers")
	})
}

func TestServersAndAuthErrorsRedactURLs(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	mcpSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "redact-ok",
		requireBearer: "never-match",
	})
	activeSecretURL := mcpSrv.server.URL + "/mcp?token=active_query_secret"
	untrustedSecretURL := "https://example.com:8443/mcp?api_key=untrusted_query_secret"

	cfg := config.Default()
	cfg.Servers["active_http"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       activeSecretURL,
		Auth:      config.AuthOAuth,
		Scope:     config.ScopeShared,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	untrustedRepo := createTestGitRepo(t, "redact-untrusted")
	_ = writeRepoConfig(t, untrustedRepo, map[string]config.ServerConfig{
		"repo_http": {
			Transport: config.TransportHTTP,
			URL:       untrustedSecretURL,
			Auth:      config.AuthOAuth,
			Scope:     config.ScopeShared,
		},
	})

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	// Trigger auth_required error state on active_http.
	_, err := client.CallTool(ctx, ToolCallRequest{ID: "active_http__ping"})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "active_query_secret")

	srvs, err := client.ServersForCwd(ctx, "", untrustedRepo)
	require.NoError(t, err)
	byName := make(map[string]ServerStatus, len(srvs.Servers))
	for _, s := range srvs.Servers {
		byName[s.Name] = s
	}

	require.Contains(t, byName, "active_http")
	assert.Equal(t, mcpSrv.server.URL+"/mcp", byName["active_http"].URL)
	assert.NotContains(t, byName["active_http"].URL, "active_query_secret")
	assert.NotContains(t, byName["active_http"].LastError, "active_query_secret")

	require.Contains(t, byName, "repo_http")
	assert.Equal(t, StateUntrusted, byName["repo_http"].State)
	assert.Equal(t, "https://example.com:8443/mcp", byName["repo_http"].URL)
	assert.NotContains(t, byName["repo_http"].URL, "untrusted_query_secret")

	// Unit check buildServerStatus/buildUntrustedServerStatus/formatAuthRequiredMessage redact userinfo, query, and fragments.
	rawSecretURL := "https://user:superpass@api.example/mcp?token=leak_me#frag"
	srvCfg := config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       rawSecretURL,
		Auth:      config.AuthOAuth,
	}
	builtActive := buildServerStatus("oa", sourceGlobal, srvCfg, aggregatedPoolStatus{}, "failed "+rawSecretURL, false, "", nil)
	assert.Equal(t, "https://api.example/mcp", builtActive.URL)
	assert.NotContains(t, builtActive.LastError, "superpass")
	assert.NotContains(t, builtActive.LastError, "leak_me")
	builtUntrusted := buildUntrustedServerStatus("oa", srvCfg, config.TrustStatusUntrusted)
	assert.Equal(t, "https://api.example/mcp", builtUntrusted.URL)

	msgPlain := formatAuthRequiredMessage("oa", srvCfg, fmt.Errorf("request to %s failed: %w", rawSecretURL, auth.ErrAuthRequired))
	assert.Contains(t, msgPlain, "https://api.example/mcp")
	assert.NotContains(t, msgPlain, "superpass")
	assert.NotContains(t, msgPlain, "leak_me")

	msgAuth := formatAuthRequiredMessage("oa", srvCfg, auth.NewAuthRequiredError("oa", rawSecretURL, "run `hub login oa`", "401 from "+rawSecretURL))
	assert.Contains(t, msgAuth, "https://api.example/mcp")
	assert.NotContains(t, msgAuth, "superpass")
	assert.NotContains(t, msgAuth, "leak_me")
}

func TestGlobalPolicyShadowsLiveRepoServerOnReload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		applyPolicy    func(cfg *config.Config)
		shadowedServer string
		keptServer     string
	}{
		{
			name: "global policy.servers rule shadows live repo server",
			applyPolicy: func(cfg *config.Config) {
				cfg.Policy.Servers = map[string]config.ServerPolicy{
					"repo_shadow": {DefaultWrite: config.PolicyAllow},
				}
			},
			shadowedServer: "repo_shadow",
			keptServer:     "repo_keep",
		},
		{
			name: "global policy.tools rule shadows live repo server",
			applyPolicy: func(cfg *config.Config) {
				cfg.Policy.Tools = map[string]string{
					"repo_shadow__valid_tool": config.PolicyAllow,
				}
			},
			shadowedServer: "repo_shadow",
			keptServer:     "repo_keep",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			runtimeDir := shortTempDir(t)
			cacheDir := filepath.Join(runtimeDir, "cache")
			authDir := filepath.Join(runtimeDir, "auth")

			cfg := config.Default()
			cfgPath := writeTestConfig(t, runtimeDir, cfg)
			trustPath := config.TrustedPath(filepath.Dir(cfgPath))

			repoDir := createTestGitRepo(t, "policy-shadow")
			shadowSrvCfg := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "shadow-live")
			keepSrvCfg := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "keep-live")
			repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
				tc.shadowedServer: shadowSrvCfg,
				tc.keptServer:     keepSrvCfg,
			})
			trustRepoConfig(t, trustPath, repoCfgPath)
			loadedRepo, err := config.LoadRepoConfig(repoCfgPath)
			require.NoError(t, err)

			sockPath, d := startTestDaemonWithInstance(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				CacheDir:   cacheDir,
				AuthDir:    authDir,
				TrustPath:  trustPath,
				Version:    "1.0.0",
			})

			client := NewClient(sockPath)
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()

			// Start both live shared repo servers.
			respShadow, err := client.CallTool(ctx, ToolCallRequest{ID: tc.shadowedServer + "__valid_tool", Cwd: repoDir})
			require.NoError(t, err)
			shadowPID := decodeHTTPRichPayload(t, respShadow).PID

			respKeep, err := client.CallTool(ctx, ToolCallRequest{ID: tc.keptServer + "__valid_tool", Cwd: repoDir})
			require.NoError(t, err)
			keepPID := decodeHTTPRichPayload(t, respKeep).PID

			shadowHash := catalog.StaticConfigHash(loadedRepo.Servers[tc.shadowedServer])
			keepHash := catalog.StaticConfigHash(loadedRepo.Servers[tc.keptServer])
			require.True(t, d.isRepoServerHashCurrent(loadedRepo.Path, tc.shadowedServer, shadowHash))
			require.True(t, d.isRepoServerHashCurrent(loadedRepo.Path, tc.keptServer, keepHash))

			// Update global config to add a policy rule targeting shadowedServer (WITHOUT defining [servers.repo_shadow]).
			tc.applyPolicy(cfg)
			writeTestConfig(t, runtimeDir, cfg)

			reloadResp, err := client.Reload(ctx)
			require.NoError(t, err)
			expectedPoolKey := TokenStoreKey(loadedRepo.Path, tc.shadowedServer)
			assert.Contains(t, reloadResp.EvictedShared, expectedPoolKey)
			waitForProcessGone(t, shadowPID)

			// isRepoServerHashCurrent returns false for shadowed server, true for unrelated repo server.
			assert.False(t, d.isRepoServerHashCurrent(loadedRepo.Path, tc.shadowedServer, shadowHash))
			assert.True(t, d.isRepoServerHashCurrent(loadedRepo.Path, tc.keptServer, keepHash))
			require.True(t, testutil.ProcessAlive(keepPID), "unrelated repo server must stay alive")

			// Shadowed server no longer appears in GET /v1/servers and cannot be called.
			srvs, err := client.ServersForCwd(ctx, "", repoDir)
			require.NoError(t, err)
			for _, s := range srvs.Servers {
				assert.NotEqual(t, tc.shadowedServer, s.Name)
			}
			_, err = client.CallTool(ctx, ToolCallRequest{ID: tc.shadowedServer + "__valid_tool", Cwd: repoDir})
			require.Error(t, err)
		})
	}
}

func boolPtr(v bool) *bool {
	return new(v)
}

func newTestDaemonDirect(t *testing.T, opts Options) *Daemon {
	t.Helper()
	// Each daemon has its own folders, never the default ones.
	if opts.CacheDir == "" {
		opts.CacheDir = filepath.Join(opts.RuntimeDir, "cache")
	}
	if opts.AuthDir == "" {
		opts.AuthDir = filepath.Join(opts.RuntimeDir, "auth")
	}
	d, err := New(opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = d.shutdownResources(config.SocketPath(d.runtimeDir))
	})
	return d
}

func callRichToolDirect(ctx context.Context, t *testing.T, u *pool.Upstream) richToolPayload {
	t.Helper()
	res, err := u.CallTool(ctx, "valid_tool", json.RawMessage(`{}`))
	require.NoError(t, err)
	return decodeRichPayload(t, res)
}

func TestUnchangedRepoServerRetrustPreservesUpstreamsAndCatalog(t *testing.T) {
	t.Parallel()

	t.Run("shared unchanged spec on unrelated edit retrust preserves live upstream tracking and catalog", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "r1-shared-unchanged")
		srvShr := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "shr-keep")
		otherV1 := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "other-v1")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_shr":  srvShr,
			"other_srv": otherV1,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		viewV1 := d.resolveEffectiveView(repoDir)
		poolKey := poolServerKey(viewV1, "repo_shr")
		specShr := serverConfigToSpec(poolKey, srvShr)

		uV1, err := d.acquireUpstream(ctx, viewV1, "", repoDir, "repo_shr", srvShr)
		require.NoError(t, err)
		payload1 := callRichToolDirect(ctx, t, uV1)
		assert.Equal(t, "shr-keep", payload1.Tag)
		d.updateServerCatalogTools(viewV1, "repo_shr", srvShr, uV1.Tools())

		// Edit an unrelated server and add a comment, then re-trust (H1 -> H2, same repo_shr spec).
		otherV2 := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "other-v2")
		writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_shr":  srvShr,
			"other_srv": otherV2,
		})
		require.NoError(t, os.WriteFile(repoCfgPath, []byte("# unrelated comment\n"+mustReadFile(t, repoCfgPath)), 0o600))
		trustRepoConfig(t, trustPath, repoCfgPath)

		viewV2 := d.resolveEffectiveView(repoDir)
		require.NotEqual(t, viewV1.repoHash, viewV2.repoHash)

		// Stale viewV1 must still consider unchanged repo_shr current and succeed on acquire.
		assert.True(t, d.isRepoServerCurrent(viewV1.repoPath, viewV1.repoHash, "repo_shr", srvShr))
		uConcurrent, err := d.acquireUpstream(ctx, viewV1, "", repoDir, "repo_shr", srvShr)
		require.NoError(t, err)
		assert.Equal(t, payload1.PID, callRichToolDirect(ctx, t, uConcurrent).PID)

		// Even if discardUntrustedUpstream is invoked directly with stale viewV1, live shared
		// upstream, tracking entry, and repo catalog entry must all be preserved.
		d.discardUntrustedUpstream(viewV1, "repo_shr", srvShr, poolKey, specShr, uV1)

		assert.True(t, uV1.Healthy(), "unchanged shared upstream must remain healthy")
		require.True(t, testutil.ProcessAlive(payload1.PID))
		assert.Equal(t, payload1.PID, callRichToolDirect(ctx, t, uV1).PID)

		d.repoMu.Lock()
		rec, tracked := d.trackedRepo[poolKey]
		d.repoMu.Unlock()
		require.True(t, tracked, "trackedRepo entry must stay intact")
		assert.True(t, rec.spec.Equal(specShr))

		d.catMu.RLock()
		repoCat := d.repoCats[viewV1.repoPath].Clone()
		d.catMu.RUnlock()
		require.NotNil(t, repoCat)
		assert.Equal(t, catalog.StaticConfigHash(srvShr), repoCat.Servers["repo_shr"].StaticConfigHash)

		// Negative case: once a global server shadows repo_shr, it is no longer active as a repo server
		// and discardUntrustedUpstream must evict, untrack, and prune it.
		shadowCfg := config.Default()
		shadowCfg.Servers["repo_shr"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "global-shadow")
		d.cfgMu.Lock()
		d.cfg = shadowCfg
		d.cfgMu.Unlock()

		assert.False(t, d.isRepoServerCurrent(viewV2.repoPath, viewV2.repoHash, "repo_shr", srvShr))
		d.discardUntrustedUpstream(viewV2, "repo_shr", srvShr, poolKey, specShr, uV1)
		assert.False(t, uV1.Healthy())
		waitForProcessGone(t, payload1.PID)

		d.repoMu.Lock()
		_, stillTracked := d.trackedRepo[poolKey]
		d.repoMu.Unlock()
		assert.False(t, stillTracked)

		d.catMu.RLock()
		shadowCat := d.repoCats[viewV1.repoPath].Clone()
		d.catMu.RUnlock()
		if shadowCat != nil {
			assert.NotContains(t, shadowCat.Servers, "repo_shr")
		}
	})

	t.Run("session unchanged spec on unrelated edit retrust preserves other healthy sessions", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "r1-sess-unchanged")
		srvSess := mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "sess-keep")
		otherV1 := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "other-v1")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_sess": srvSess,
			"other_srv": otherV1,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		viewV1 := d.resolveEffectiveView(repoDir)
		poolKey := poolServerKey(viewV1, "repo_sess")
		specSess := serverConfigToSpec(poolKey, srvSess)

		uA, err := d.acquireUpstream(ctx, viewV1, "sess-a", repoDir, "repo_sess", srvSess)
		require.NoError(t, err)
		d.updateServerCatalogTools(viewV1, "repo_sess", srvSess, uA.Tools())

		// Unrelated edit + re-trust (H1 -> H2, identical repo_sess spec).
		otherV2 := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "other-v2")
		writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_sess": srvSess,
			"other_srv": otherV2,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		viewV2 := d.resolveEffectiveView(repoDir)
		require.NotEqual(t, viewV1.repoHash, viewV2.repoHash)

		uB, err := d.acquireUpstream(ctx, viewV2, "sess-b", repoDir, "repo_sess", srvSess)
		require.NoError(t, err)
		payloadB := callRichToolDirect(ctx, t, uB)
		assert.Equal(t, "sess-keep", payloadB.Tag)

		// Discarding with stale viewV1 must preserve Session B, tracking, and repoCats.
		d.discardUntrustedUpstream(viewV1, "repo_sess", srvSess, poolKey, specSess, uA)

		assert.True(t, uB.Healthy(), "healthy v2 session upstream must stay alive")
		require.True(t, testutil.ProcessAlive(payloadB.PID))
		assert.Equal(t, payloadB.PID, callRichToolDirect(ctx, t, uB).PID)

		d.repoMu.Lock()
		_, tracked := d.trackedRepo[poolKey]
		_, sessBTracked := d.repoSessions[viewV1.repoPath]["sess-b"][poolKey]
		d.repoMu.Unlock()
		assert.True(t, tracked)
		assert.True(t, sessBTracked)

		d.catMu.RLock()
		repoCat := d.repoCats[viewV1.repoPath].Clone()
		d.catMu.RUnlock()
		require.NotNil(t, repoCat)
		assert.Equal(t, catalog.StaticConfigHash(srvSess), repoCat.Servers["repo_sess"].StaticConfigHash)

		// Negative case: untrusting and reconciling closes Session B (confirming it remained tracked).
		removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
		require.NoError(t, err)
		assert.True(t, removed)
		_ = d.reconcileReposOnReload(d.configSnapshot())
		waitForProcessGone(t, payloadB.PID)
	})

	t.Run("changed max_inflight evicts stale spec while preserving matching static catalog", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "r1-max-inflight")
		srvV1 := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "same-static")
		srvV1.MaxInflight = 2
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_shr": srvV1,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		viewV1 := d.resolveEffectiveView(repoDir)
		poolKey := poolServerKey(viewV1, "repo_shr")
		specV1 := serverConfigToSpec(poolKey, srvV1)

		uV1, err := d.acquireUpstream(ctx, viewV1, "", repoDir, "repo_shr", srvV1)
		require.NoError(t, err)
		d.updateServerCatalogTools(viewV1, "repo_shr", srvV1, uV1.Tools())

		// Update max_inflight (spec changes, StaticConfigHash stays identical) and re-trust.
		srvV2 := srvV1
		srvV2.MaxInflight = 8
		writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_shr": srvV2,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		assert.False(t, d.isRepoServerCurrent(viewV1.repoPath, viewV1.repoHash, "repo_shr", srvV1))
		d.discardUntrustedUpstream(viewV1, "repo_shr", srvV1, poolKey, specV1, uV1)
		assert.False(t, uV1.Healthy(), "stale max_inflight spec must be evicted")

		d.catMu.RLock()
		repoCat := d.repoCats[viewV1.repoPath].Clone()
		d.catMu.RUnlock()
		require.NotNil(t, repoCat)
		assert.Equal(t, catalog.StaticConfigHash(srvV2), repoCat.Servers["repo_shr"].StaticConfigHash)
	})
}

func TestHTTPServerBaseContextAndSyncShutdownGuard(t *testing.T) {
	t.Parallel()

	t.Run("newHTTPServer sets BaseContext to sessionCtx", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			Version:    "1.0.0",
		})

		srv := d.newHTTPServer()
		require.NotNil(t, srv.BaseContext)
		baseCtx := srv.BaseContext(nil)
		assert.Equal(t, d.sessionCtx, baseCtx)
		require.NoError(t, baseCtx.Err())

		d.sessionCancel()
		assert.ErrorIs(t, baseCtx.Err(), context.Canceled)
	})

	t.Run("syncServerSingleflight after shutdown returns canceled without WaitGroup panic", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "never-sync")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			Version:    "1.0.0",
		})

		require.NoError(t, d.shutdownResources(config.SocketPath(runtimeDir)))

		view := globalOnlyView(d.configSnapshot())
		var wg sync.WaitGroup
		errs := make([]error, 8)
		for i := range errs {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errs[idx] = d.syncServerSingleflight(context.Background(), view, "srv", "")
			}(i)
		}
		wg.Wait()

		for _, err := range errs {
			require.ErrorIs(t, err, context.Canceled)
		}
		assert.Empty(t, d.catalogSnapshot().Servers)
	})

	t.Run("markSyncShuttingDown before sessionCancel returns canceled without spawning sync", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "never-sync")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			Version:    "1.0.0",
		})

		d.markSyncShuttingDown()
		err := d.syncServerSingleflight(context.Background(), globalOnlyView(d.configSnapshot()), "srv", "")
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestReloadCatalogFromDiskClearsRecoveredServerErrors(t *testing.T) {
	t.Parallel()

	srvCfg := config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       "https://api.example/mcp",
		Auth:      config.AuthOAuth,
		Scope:     config.ScopeShared,
	}
	nonOAuthCfg := config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       "https://api.example/mcp",
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	otherCfg := config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       "https://different.example/mcp",
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}

	cases := []struct {
		name           string
		srvCfg         config.ServerConfig
		initialErr     string
		initialAuthErr bool
		buildEntry     func(recordedAt time.Time) catalog.ServerEntry
		wantState      string
		wantLastError  string
	}{
		{
			name:           "recovered StatusIndexed catalog clears stale non-auth serverErrors",
			srvCfg:         nonOAuthCfg,
			initialErr:     "dial tcp: connection refused",
			initialAuthErr: false,
			buildEntry: func(recordedAt time.Time) catalog.ServerEntry {
				return catalog.BuildServerEntry("srv", nonOAuthCfg, []*mcp.Tool{
					{Name: "ping", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
				}, recordedAt.Add(time.Millisecond), nil)
			},
			wantState:     stateIdle,
			wantLastError: "",
		},
		{
			name:           "older healthy catalog preserves newer runtime error",
			srvCfg:         nonOAuthCfg,
			initialErr:     "runtime failure after sync",
			initialAuthErr: false,
			buildEntry: func(recordedAt time.Time) catalog.ServerEntry {
				return catalog.BuildServerEntry("srv", nonOAuthCfg, []*mcp.Tool{
					{Name: "ping", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
				}, recordedAt.Add(-time.Minute), nil)
			},
			wantState:     "error",
			wantLastError: "runtime failure after sync",
		},
		{
			name:           "zero SyncedAt preserves non-auth error",
			srvCfg:         nonOAuthCfg,
			initialErr:     "dial failed",
			initialAuthErr: false,
			buildEntry: func(_ time.Time) catalog.ServerEntry {
				return catalog.BuildServerEntry("srv", nonOAuthCfg, []*mcp.Tool{
					{Name: "ping", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
				}, time.Time{}, nil)
			},
			wantState:     "error",
			wantLastError: "dial failed",
		},
		{
			name:           "OAuth auth_required error is preserved without token",
			srvCfg:         srvCfg,
			initialErr:     "run hub login srv",
			initialAuthErr: true,
			buildEntry: func(recordedAt time.Time) catalog.ServerEntry {
				return catalog.BuildServerEntry("srv", srvCfg, []*mcp.Tool{
					{Name: "ping", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
				}, recordedAt.Add(time.Millisecond), nil)
			},
			wantState:     StateAuthRequired,
			wantLastError: "run hub login srv",
		},
		{
			name:           "catalog still in error state preserves serverErrors",
			srvCfg:         nonOAuthCfg,
			initialErr:     "dial failed",
			initialAuthErr: false,
			buildEntry: func(recordedAt time.Time) catalog.ServerEntry {
				return catalog.ServerEntry{
					Name:             "srv",
					StaticConfigHash: catalog.StaticConfigHash(nonOAuthCfg),
					SyncedAt:         recordedAt.Add(time.Millisecond),
					LastError:        "upstream 503",
				}
			},
			wantState:     "error",
			wantLastError: "dial failed",
		},
		{
			name:           "catalog with mismatched static config hash preserves serverErrors",
			srvCfg:         nonOAuthCfg,
			initialErr:     "dial failed",
			initialAuthErr: false,
			buildEntry: func(recordedAt time.Time) catalog.ServerEntry {
				return catalog.BuildServerEntry("srv", otherCfg, []*mcp.Tool{
					{Name: "ping", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
				}, recordedAt.Add(time.Millisecond), nil)
			},
			wantState:     "error",
			wantLastError: "dial failed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			runtimeDir := shortTempDir(t)
			cacheDir := filepath.Join(runtimeDir, "cache")
			cfg := config.Default()
			cfg.Servers["srv"] = tc.srvCfg
			cfgPath := writeTestConfig(t, runtimeDir, cfg)

			d := newTestDaemonDirect(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				CacheDir:   cacheDir,
				AuthDir:    filepath.Join(runtimeDir, "auth"),
				Version:    "1.0.0",
			})

			d.setServerError("srv", tc.initialErr, tc.initialAuthErr)
			d.errMu.RLock()
			recordedAt := d.serverErrorAt["srv"]
			d.errMu.RUnlock()

			diskCat := catalog.NewCatalog()
			diskCat.Servers["srv"] = tc.buildEntry(recordedAt)
			require.NoError(t, catalog.Save(config.CatalogPath(cacheDir), diskCat))

			reloadRec := httptest.NewRecorder()
			d.handleReload(reloadRec, httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/reload", nil))
			require.Equal(t, http.StatusOK, reloadRec.Code)

			srvRec := httptest.NewRecorder()
			d.handleServers(srvRec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/servers", nil))
			require.Equal(t, http.StatusOK, srvRec.Code)

			var resp ServersResponse
			require.NoError(t, json.Unmarshal(srvRec.Body.Bytes(), &resp))
			require.Len(t, resp.Servers, 1)
			assert.Equal(t, tc.wantState, resp.Servers[0].State)
			assert.Equal(t, tc.wantLastError, resp.Servers[0].LastError)
		})
	}
}

func TestNonAuthSyncAndToolCallErrorsRedactQueryURLs(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	// Allocate and close a local TCP listener so dialing it reliably fails with connection refused.
	deadLn, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadAddr := deadLn.Addr().String()
	require.NoError(t, deadLn.Close())

	err500Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("internal upstream error"))
	}))
	t.Cleanup(err500Srv.Close)

	downURL := "http://" + deadAddr + "/mcp?api_key=supersecret_dial"
	err500URL := err500Srv.URL + "/mcp?api_key=supersecret_500"

	cfg := config.Default()
	cfg.Servers["down_srv"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       downURL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["err500_srv"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       err500URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		Version:    "1.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. POST /v1/sync returns non-auth failures without leaking query secrets.
	syncRep, err := client.Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	assert.Equal(t, 2, syncRep.Failed)
	for _, sr := range syncRep.Servers {
		assert.NotEmpty(t, sr.Error)
		assert.NotContains(t, sr.Error, "supersecret_dial")
		assert.NotContains(t, sr.Error, "supersecret_500")
	}

	// 2. POST /v1/tools/call returns non-auth HTTP 502 errors without leaking query secrets.
	for _, id := range []string{"down_srv__ping", "err500_srv__ping"} {
		_, callErr := client.CallTool(ctx, ToolCallRequest{ID: id})
		require.Error(t, callErr)
		var apiErr *APIError
		require.ErrorAs(t, callErr, &apiErr)
		assert.Equal(t, http.StatusBadGateway, apiErr.StatusCode)
		assert.NotContains(t, apiErr.Message, "supersecret_dial")
		assert.NotContains(t, apiErr.Message, "supersecret_500")
	}

	// 3. GET /v1/servers redacts both URL and LastError for non-auth failures.
	srvs, err := client.Servers(ctx, "")
	require.NoError(t, err)
	require.Len(t, srvs.Servers, 2)
	for _, s := range srvs.Servers {
		assert.NotContains(t, s.URL, "supersecret_dial")
		assert.NotContains(t, s.URL, "supersecret_500")
		assert.NotContains(t, s.LastError, "supersecret_dial")
		assert.NotContains(t, s.LastError, "supersecret_500")
	}

	// 4. Unit test redactServerError and failureWords on wrapped *url.Error chains.
	wrappedURLErr := fmt.Errorf("connect upstream: %w", &url.Error{
		Op:  "Post",
		URL: "https://example.com/mcp?api_key=supersecret",
		Err: &url.Error{
			Op:  "Get",
			URL: "https://redirect.example.com/target?sig=nested_secret",
			Err: errors.New("connection refused"),
		},
	})
	redacted := redactServerError(wrappedURLErr, "https://example.com/mcp?api_key=supersecret")
	assert.Contains(t, redacted, "https://example.com/mcp")
	assert.Contains(t, redacted, "https://redirect.example.com/target")
	assert.NotContains(t, redacted, "supersecret")
	assert.NotContains(t, redacted, "nested_secret")

	mapped := failureWords("ex", config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       "https://example.com/mcp?api_key=supersecret",
	}, "lead: ", "refused: ", false, wrappedURLErr)
	assert.Equal(t, http.StatusBadGateway, mapped.status)
	assert.NotContains(t, mapped.msg, "supersecret")
	assert.NotContains(t, mapped.msg, "nested_secret")
}

func TestUntrustReloadEvictsRepoOAuthHandlerAfterNonAuthAcquireFailure(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	}))
	t.Cleanup(failSrv.Close)

	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	repoDir := createTestGitRepo(t, "repo-r8-oauth-fail")
	repoSrvCfg := config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       failSrv.URL,
		Auth:      config.AuthOAuth,
		Scope:     config.ScopeSession,
	}
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_fail_oa": repoSrvCfg,
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	loadedRepo, err := config.LoadRepoConfig(repoCfgPath)
	require.NoError(t, err)
	repoKey := TokenStoreKey(loadedRepo.Path, "repo_fail_oa")

	// Seed a valid OAuth token so Acquire hits HTTP 500 (non-auth failure) after caching the handler.
	store := auth.NewFileStore(config.TokensPath(authDir))
	require.NoError(t, store.Put(auth.TokenRecord{
		Server:   repoKey,
		Endpoint: failSrv.URL,
		Token: &oauth2.Token{
			AccessToken: "valid-token",
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Hour),
		},
	}))

	sockPath, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Trigger direct Acquire (as passthrough mode does), which leaves repoSessions and repoCats empty.
	view := d.resolveEffectiveView(repoDir)
	_, acqErr := d.acquireUpstream(ctx, view, "sess-r8", repoDir, "repo_fail_oa", view.cfg.Servers["repo_fail_oa"])
	require.Error(t, acqErr)
	// Without the server's record too, only the cached handler's path names the repo.
	d.untrackRepoServer(repoKey)

	// Confirm the repo is absent from trackedRepo, repoSessions, and repoCats, yet present in oauthHandlers + collectKnownRepoPaths.
	assert.Empty(t, d.snapshotTrackedReposByPath())
	d.catMu.RLock()
	_, hasRepoCat := d.repoCats[loadedRepo.Path]
	d.catMu.RUnlock()
	assert.False(t, hasRepoCat)
	require.True(t, hasOAuthHandler(d, repoKey, failSrv.URL))
	assert.Contains(t, d.collectKnownRepoPaths(d.snapshotTrackedReposByPath()), loadedRepo.Path)

	// Untrust repo + POST /v1/reload must discover the repo via oauthRepoPaths and evict its cached handler.
	removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
	require.NoError(t, err)
	assert.True(t, removed)

	_, err = NewClient(sockPath).Reload(ctx)
	require.NoError(t, err)
	assert.False(t, hasOAuthHandler(d, repoKey, failSrv.URL))
	assert.NotContains(t, d.collectKnownRepoPaths(d.snapshotTrackedReposByPath()), loadedRepo.Path)
}

func TestUntrustedServerMessage(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		serverName  string
		status      config.TrustStatus
		wantContain []string
	}{
		{
			name:        "changed trust status prompts re-run",
			serverName:  "repo_api",
			status:      config.TrustStatusChanged,
			wantContain: []string{`"repo_api"`, "changed since it was last trusted", "re-run `hub trust`"},
		},
		{
			name:        "untrusted status prompts hub trust",
			serverName:  "repo_db",
			status:      config.TrustStatusUntrusted,
			wantContain: []string{`"repo_db"`, "untrusted repo config", "run `hub trust`"},
		},
		{
			name:        "empty status defaults to untrusted message",
			serverName:  "repo_default",
			status:      "",
			wantContain: []string{`"repo_default"`, "untrusted repo config", "run `hub trust`"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			msg := UntrustedServerMessage(tc.serverName, tc.status)
			for _, sub := range tc.wantContain {
				assert.Contains(t, msg, sub)
			}
		})
	}
}

func TestCloseRepoSessionUpstreamsConcurrent(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	repoDir := createTestGitRepo(t, "r9-concurrent-close")
	srvSess := mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "slow-close", "--close-delay-ms", "400")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_slow": srvSess,
	})
	trustRepoConfig(t, trustPath, repoCfgPath)

	d := newTestDaemonDirect(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		AuthDir:    filepath.Join(runtimeDir, "auth"),
		TrustPath:  trustPath,
		Version:    "1.0.0",
		PoolOpts:   pool.Options{TerminateDuration: 600 * time.Millisecond},
	})

	// Empty and nil-upstream slices are handled safely.
	d.closeRepoSessionUpstreams(nil)
	d.closeRepoSessionUpstreams([]repoSessionEntry{{repoPath: repoCfgPath, sessionID: "nil-sess", serverName: "repo_slow"}})

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	view := d.resolveEffectiveView(repoDir)
	poolKey := poolServerKey(view, "repo_slow")

	const count = 4
	entries := make([]repoSessionEntry, 0, count+1)
	entries = append(entries, repoSessionEntry{repoPath: view.repoPath, sessionID: "nil-entry", poolKey: poolKey, serverName: "repo_slow"})
	upstreams := make([]*pool.Upstream, 0, count)
	for i := range count {
		sessID := fmt.Sprintf("sess-%d", i)
		u, err := d.acquireUpstream(ctx, view, sessID, repoDir, "repo_slow", srvSess)
		require.NoError(t, err)
		upstreams = append(upstreams, u)
		entries = append(entries, repoSessionEntry{
			repoPath:   view.repoPath,
			sessionID:  sessID,
			poolKey:    poolKey,
			serverName: "repo_slow",
			upstream:   u,
		})
	}

	start := time.Now()
	d.closeRepoSessionUpstreams(entries)
	elapsed := time.Since(start)

	for _, u := range upstreams {
		assert.False(t, u.Healthy(), "every detached session upstream must be closed")
	}
	// Four 400ms close delays run concurrently (~450ms) rather than serially (>=1600ms).
	assert.Less(t, elapsed, 1300*time.Millisecond, "closeRepoSessionUpstreams should close upstreams concurrently")
}

func TestRepoKeySanitizedInDaemonErrors(t *testing.T) {
	t.Parallel()

	t.Run("sanitize helpers scrub internal pool keys while preserving sentinel unwrapping", func(t *testing.T) {
		t.Parallel()
		const (
			poolKey    = "repo:0123456789abcdef:linear"
			serverName = "linear"
		)

		msgCases := []struct {
			name   string
			msg    string
			key    string
			server string
			want   string
		}{
			{
				name:   "replaces repo pool key",
				msg:    `connect HTTP upstream repo:0123456789abcdef:linear: refused`,
				key:    poolKey,
				server: serverName,
				want:   `connect HTTP upstream linear: refused`,
			},
			{
				name:   "leaves global server unchanged",
				msg:    `connect HTTP upstream linear: refused`,
				key:    serverName,
				server: serverName,
				want:   `connect HTTP upstream linear: refused`,
			},
			{
				name:   "empty message passthrough",
				msg:    "",
				key:    poolKey,
				server: serverName,
				want:   "",
			},
		}
		for _, tc := range msgCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				assert.Equal(t, tc.want, sanitizeRepoKeyMessage(tc.msg, tc.key, tc.server))
			})
		}

		require.NoError(t, sanitizeRepoKeyError(nil, poolKey, serverName))

		unrelated := errors.New("connection refused")
		assert.Same(t, unrelated, sanitizeRepoKeyError(unrelated, poolKey, serverName))
		assert.Same(t, unrelated, sanitizeRepoKeyError(unrelated, serverName, serverName))

		forbidden := fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", auth.ErrForbidden, poolKey)
		cleaned := sanitizeRepoKeyError(forbidden, poolKey, serverName)
		require.ErrorIs(t, cleaned, auth.ErrForbidden)
		assert.Contains(t, cleaned.Error(), `"linear"`)
		assert.NotContains(t, cleaned.Error(), repoKeyPrefix)

		// poolOptsForView fallback (nil baseFactory) uses logical display name and repo TokenKey.
		d := &Daemon{
			tokenStore: auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json")),
		}
		view := effectiveView{
			repoPath:    "/repo/a/.mcp-hub.toml",
			repoServers: map[string]struct{}{"linear": {}},
		}
		handler := d.poolOptsForView(view).OAuthHandlerFactory(pool.UpstreamSpec{
			Name: "linear",
			URL:  "https://mcp.example.com/mcp",
		})
		_, tsErr := handler.TokenSource(context.Background())
		require.ErrorIs(t, tsErr, auth.ErrAuthRequired)
		assert.Contains(t, tsErr.Error(), `"linear"`)
		assert.Contains(t, tsErr.Error(), "hub login linear")
		assert.NotContains(t, tsErr.Error(), repoKeyPrefix)
	})

	t.Run("non-auth repo server errors never leak repo pool key in tool call, servers status, or sync", func(t *testing.T) {
		t.Parallel()

		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		authDir := filepath.Join(runtimeDir, "auth")
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		forbiddenSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
			tag:       "forbidden",
			return403: true,
		})

		repoDir := createTestGitRepo(t, "r7-nonauth-err")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_broken": {
				Transport: config.TransportStdio,
				Command:   "/nonexistent/mcp-hub-r7-binary",
				Scope:     config.ScopeShared,
			},
			"repo_forbidden": {
				Transport: config.TransportHTTP,
				URL:       forbiddenSrv.server.URL,
				Auth:      config.AuthNone,
				Scope:     config.ScopeShared,
			},
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   cacheDir,
			AuthDir:    authDir,
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		client := NewClient(sockPath)
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		_, err := client.CallTool(ctx, ToolCallRequest{ID: "repo_broken__ping", Cwd: repoDir})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "repo_broken")
		assert.NotContains(t, err.Error(), repoKeyPrefix)

		_, err = client.CallTool(ctx, ToolCallRequest{ID: "repo_forbidden__ping", Cwd: repoDir})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "403")
		assert.Contains(t, err.Error(), "repo_forbidden")
		assert.NotContains(t, err.Error(), repoKeyPrefix)

		srvs, err := client.ServersForCwd(ctx, "", repoDir)
		require.NoError(t, err)
		byName := make(map[string]ServerStatus, len(srvs.Servers))
		for _, s := range srvs.Servers {
			byName[s.Name] = s
		}
		for _, name := range []string{"repo_broken", "repo_forbidden"} {
			st, ok := byName[name]
			require.True(t, ok, "expected server %q in /v1/servers", name)
			assert.Equal(t, pool.StateError, st.State)
			assert.NotEmpty(t, st.LastError)
			assert.Contains(t, st.LastError, name)
			assert.NotContains(t, st.LastError, repoKeyPrefix)
		}

		syncRep, err := client.Sync(ctx, SyncRequest{Server: "repo_broken", Cwd: repoDir})
		require.NoError(t, err)
		require.Len(t, syncRep.Servers, 1)
		assert.Equal(t, catalog.SyncStatusError, syncRep.Servers[0].Status)
		assert.NotContains(t, syncRep.Servers[0].Error, repoKeyPrefix)
	})
}

func TestActionableAuthHint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		serverName     string
		srvCfg         config.ServerConfig
		wantContain    []string
		wantNotContain []string
	}{
		{
			name:           "AuthNone recommends configuring bearer or oauth instead of hub login",
			serverName:     "public_api",
			srvCfg:         config.ServerConfig{Transport: config.TransportHTTP, URL: "https://api.example/mcp", Auth: config.AuthNone},
			wantContain:    []string{`"bearer"`, `"oauth"`, `"public_api"`, "config.toml"},
			wantNotContain: []string{"hub login"},
		},
		{
			name:           "empty Auth defaults to configuring bearer or oauth",
			serverName:     "unset_api",
			srvCfg:         config.ServerConfig{Transport: config.TransportHTTP, URL: "https://api.example/mcp"},
			wantContain:    []string{`"bearer"`, `"oauth"`, `"unset_api"`},
			wantNotContain: []string{"hub login"},
		},
		{
			name:           "AuthBearer with AuthEnv names env var",
			serverName:     "gh",
			srvCfg:         config.ServerConfig{Transport: config.TransportHTTP, URL: "https://api.example/mcp", Auth: config.AuthBearer, AuthEnv: "GH_TOKEN"},
			wantContain:    []string{"set environment variable", "GH_TOKEN"},
			wantNotContain: []string{"hub login"},
		},
		{
			name:           "AuthBearer without AuthEnv recommends configuring auth_env",
			serverName:     "gh",
			srvCfg:         config.ServerConfig{Transport: config.TransportHTTP, URL: "https://api.example/mcp", Auth: config.AuthBearer},
			wantContain:    []string{"auth_env", `"gh"`, "config.toml"},
			wantNotContain: []string{"hub login"},
		},
		{
			name:        "AuthOAuth recommends hub login",
			serverName:  "linear",
			srvCfg:      config.ServerConfig{Transport: config.TransportHTTP, URL: "https://api.example/mcp", Auth: config.AuthOAuth},
			wantContain: []string{"hub login linear"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hint := actionableAuthHint(tc.serverName, tc.srvCfg)
			for _, sub := range tc.wantContain {
				assert.Contains(t, hint, sub)
			}
			for _, sub := range tc.wantNotContain {
				assert.NotContains(t, hint, sub)
			}
		})
	}
}

func TestReloadDaemonListenValidationAndNotice(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		AuthDir:    filepath.Join(runtimeDir, "auth"),
		Version:    "1.0.0",
		Logger:     logger,
	})

	ctx := context.Background()

	// Invalid [daemon].listen must be rejected with 400 and preserve existing config.
	badTOML := "[daemon]\nlisten = \"0.0.0.0:8765\"\n"
	require.NoError(t, os.WriteFile(cfgPath, []byte(badTOML), 0o600))

	recBad := httptest.NewRecorder()
	d.handleReload(recBad, httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reload", http.NoBody))
	assert.Equal(t, http.StatusBadRequest, recBad.Code)
	assert.Empty(t, d.configSnapshot().Daemon.Listen)

	// Valid [daemon].listen change succeeds with 200 and logs structured restart notice.
	updated := config.Default()
	updated.Daemon.Listen = "127.0.0.1:8765"
	require.NoError(t, config.Save(cfgPath, updated))

	recOK := httptest.NewRecorder()
	d.handleReload(recOK, httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reload", http.NoBody))
	assert.Equal(t, http.StatusOK, recOK.Code)
	assert.Equal(t, "127.0.0.1:8765", d.configSnapshot().Daemon.Listen)

	logs := logBuf.String()
	assert.Contains(t, logs, "daemon.listen changed in config.toml; restart daemon to apply listener change")
	assert.Contains(t, logs, "daemon.handleReload")
	assert.Contains(t, logs, "127.0.0.1:8765")
}

func TestSyncPrunesRemovedRepoCatalogEntries(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	repoDir := createTestGitRepo(t, "sync-prune-repo")
	srvKeep := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "keep")
	srvDrop := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "drop")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_keep": srvKeep,
		"repo_drop": srvDrop,
	})
	trustRepoConfig(t, trustPath, repoCfgPath)

	d := newTestDaemonDirect(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		AuthDir:    filepath.Join(runtimeDir, "auth"),
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	viewInitial := d.resolveEffectiveView(repoDir)
	seeded := catalog.NewCatalog()
	seeded.Servers["repo_keep"] = catalog.BuildServerEntry("repo_keep", srvKeep, nil, time.Now().UTC(), nil)
	seeded.Servers["repo_drop"] = catalog.BuildServerEntry("repo_drop", srvDrop, nil, time.Now().UTC(), nil)
	d.catMu.Lock()
	d.repoCats[viewInitial.repoPath] = seeded
	d.catMu.Unlock()

	// Remove repo_drop from .mcp-hub.toml and re-trust.
	writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_keep": srvKeep,
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	viewUpdated := d.resolveEffectiveView(repoDir)

	// Filtered sync (serverFilter != "") must NOT prune other repo entries.
	filteredCat, filteredPruned := d.cloneRepoCatalogForSync(viewUpdated, d.configSnapshot(), "repo_keep")
	assert.False(t, filteredPruned)
	assert.Contains(t, filteredCat.Servers, "repo_drop")

	// Full sync (serverFilter == "") prunes repo_drop while keeping repo_keep.
	syncedCat := catalog.NewCatalog()
	syncedCat.Servers["repo_keep"] = catalog.BuildServerEntry("repo_keep", srvKeep, nil, time.Now().UTC(), nil)
	report := &catalog.SyncReport{
		Servers: []catalog.ServerSyncReport{{Server: "repo_keep", Status: catalog.SyncStatusOK}},
	}
	require.NoError(t, d.applySyncResult(context.Background(), viewUpdated, "", syncedCat, report))

	d.catMu.RLock()
	afterCat := d.repoCats[viewUpdated.repoPath].Clone()
	d.catMu.RUnlock()
	require.NotNil(t, afterCat)
	assert.Contains(t, afterCat.Servers, "repo_keep")
	assert.NotContains(t, afterCat.Servers, "repo_drop")

	// Concurrently added + synced repo server MUST NOT be deleted when an older full
	// sync captured before the add finishes and applies its result.
	srvNew := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "new")
	writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_keep": srvKeep,
		"repo_new":  srvNew,
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	d.catMu.Lock()
	d.repoCats[viewUpdated.repoPath].Servers["repo_new"] = catalog.BuildServerEntry("repo_new", srvNew, nil, time.Now().UTC(), nil)
	d.catMu.Unlock()

	staleSyncedCat := catalog.NewCatalog()
	staleSyncedCat.Servers["repo_keep"] = catalog.BuildServerEntry("repo_keep", srvKeep, nil, time.Now().UTC(), nil)
	staleReport := &catalog.SyncReport{
		Servers: []catalog.ServerSyncReport{{Server: "repo_keep", Status: catalog.SyncStatusOK}},
	}
	require.NoError(t, d.applySyncResult(context.Background(), viewUpdated, "", staleSyncedCat, staleReport))

	d.catMu.RLock()
	afterConcurrentAdd := d.repoCats[viewUpdated.repoPath].Clone()
	d.catMu.RUnlock()
	require.NotNil(t, afterConcurrentAdd)
	assert.Contains(t, afterConcurrentAdd.Servers, "repo_keep")
	assert.Contains(t, afterConcurrentAdd.Servers, "repo_new", "stale pre-add full sync must not delete concurrently added repo server")

	// Concurrently removed + re-trusted repo server IS pruned even when the finishing
	// full sync's stale view still included it.
	viewWithNew := d.resolveEffectiveView(repoDir)
	writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_keep": srvKeep,
	})
	trustRepoConfig(t, trustPath, repoCfgPath)
	require.NoError(t, d.applySyncResult(context.Background(), viewWithNew, "", staleSyncedCat, staleReport))

	d.catMu.RLock()
	afterConcurrentRemove := d.repoCats[viewUpdated.repoPath].Clone()
	d.catMu.RUnlock()
	require.NotNil(t, afterConcurrentRemove)
	assert.Contains(t, afterConcurrentRemove.Servers, "repo_keep")
	assert.NotContains(t, afterConcurrentRemove.Servers, "repo_new", "removed and re-trusted repo server must be pruned against live trust state")

	// Globally shadowed repo server IS pruned when global config shadows it.
	shadowGlobal := config.Default()
	shadowGlobal.Servers["repo_keep"] = srvKeep
	shadowedCat, shadowedPruned := d.cloneRepoCatalogForSync(viewUpdated, shadowGlobal, "")
	assert.True(t, shadowedPruned)
	assert.NotContains(t, shadowedCat.Servers, "repo_keep", "repo server shadowed by global config must be pruned")

	// Full sync after repo becomes untrusted (even if called with a stale trusted view)
	// prunes all entries and deletes the empty repo catalog entry.
	removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
	require.NoError(t, err)
	require.True(t, removed)
	require.NoError(t, d.applySyncResult(context.Background(), viewUpdated, "", catalog.NewCatalog(), &catalog.SyncReport{}))

	d.catMu.RLock()
	_, stillExists := d.repoCats[viewUpdated.repoPath]
	d.catMu.RUnlock()
	assert.False(t, stillExists)
}

func TestFormatAuthRequiredMessage(t *testing.T) {
	t.Parallel()

	rawSecretURL := "https://alice:secretpw@api.example/mcp?token=leak_me#frag"

	tests := []struct {
		name           string
		serverName     string
		srvCfg         config.ServerConfig
		err            error
		wantContain    []string
		wantNotContain []string
	}{
		{
			name:       "pool AuthRequiredError on global auth=none server uses bearer/oauth hint and never hub login",
			serverName: "myapi",
			srvCfg: config.ServerConfig{
				Transport: config.TransportHTTP,
				URL:       "https://api.example/mcp",
				Auth:      config.AuthNone,
			},
			err: auth.NewAuthRequiredError(
				"myapi",
				"https://api.example/mcp",
				"run `hub login myapi`",
				"upstream server returned HTTP 401 Unauthorized",
			),
			wantContain:    []string{`"myapi"`, "HTTP 401 Unauthorized", `auth = "bearer" or "oauth"`, "config.toml"},
			wantNotContain: []string{"hub login"},
		},
		{
			name:       "pool AuthRequiredError on global unset auth server uses bearer/oauth hint and never hub login",
			serverName: "plainapi",
			srvCfg: config.ServerConfig{
				Transport: config.TransportHTTP,
				URL:       "https://api.example/mcp",
			},
			err: auth.NewAuthRequiredError(
				"plainapi",
				"https://api.example/mcp",
				"run `hub login plainapi`",
				"upstream server returned HTTP 401 Unauthorized",
			),
			wantContain:    []string{`"plainapi"`, `auth = "bearer" or "oauth"`, "config.toml"},
			wantNotContain: []string{"hub login"},
		},
		{
			name:       "pool AuthRequiredError on auth=bearer with auth_env uses env var hint",
			serverName: "gh",
			srvCfg: config.ServerConfig{
				Transport: config.TransportHTTP,
				URL:       "https://api.example/mcp",
				Auth:      config.AuthBearer,
				AuthEnv:   "GH_TOKEN",
			},
			err: auth.NewAuthRequiredError(
				"gh",
				"https://api.example/mcp",
				"run `hub login gh`",
				"upstream server returned HTTP 401 Unauthorized",
			),
			wantContain:    []string{`"gh"`, "set environment variable GH_TOKEN"},
			wantNotContain: []string{"hub login"},
		},
		{
			name:       "pool AuthRequiredError on auth=bearer without auth_env replaces generic pool hint with server-specific hint",
			serverName: "gh",
			srvCfg: config.ServerConfig{
				Transport: config.TransportHTTP,
				URL:       "https://api.example/mcp",
				Auth:      config.AuthBearer,
			},
			err: auth.NewAuthRequiredError(
				"gh",
				"https://api.example/mcp",
				"configure auth_env for bearer authentication",
				"upstream server returned HTTP 401 Unauthorized",
			),
			wantContain:    []string{`"gh"`, `configure auth_env for bearer server "gh" in config.toml`},
			wantNotContain: []string{"hub login"},
		},
		{
			name:       "auth=oauth preserves matching server custom hint and redacts embedded URL secrets",
			serverName: "linear",
			srvCfg: config.ServerConfig{
				Transport: config.TransportHTTP,
				URL:       rawSecretURL,
				Auth:      config.AuthOAuth,
			},
			err: auth.NewAuthRequiredError(
				"linear",
				rawSecretURL,
				"run `hub login linear`",
				"401 from "+rawSecretURL,
			),
			wantContain:    []string{`"linear"`, "https://api.example/mcp", "run `hub login linear`"},
			wantNotContain: []string{"secretpw", "leak_me"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			msg := formatAuthRequiredMessage(tc.serverName, tc.srvCfg, tc.err)
			for _, sub := range tc.wantContain {
				assert.Contains(t, msg, sub)
			}
			for _, sub := range tc.wantNotContain {
				assert.NotContains(t, msg, sub)
			}
		})
	}
}
