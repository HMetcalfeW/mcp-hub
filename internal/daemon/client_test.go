package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

func TestClientHTTPMethods(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := &config.Config{
		Servers: map[string]config.ServerConfig{
			"alpha": mockUpstreamConfig(config.ScopeSession, "rich"),
			"beta": {
				Transport: config.TransportStdio,
				Command:   "/bin/echo",
				Scope:     config.ScopeSession,
				Profiles:  []string{"ops"},
			},
		},
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.5.0",
	})

	client := NewClient(sockPath)
	transport, ok := client.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	assert.True(t, transport.DisableKeepAlives)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	t.Run("Health succeeds", func(t *testing.T) {
		health, err := client.Health(ctx)
		require.NoError(t, err)
		assert.Equal(t, "ok", health.Status)
		assert.Equal(t, "1.5.0", health.Version)
	})

	t.Run("Servers unfiltered and filtered", func(t *testing.T) {
		all, err := client.Servers(ctx, "")
		require.NoError(t, err)
		assert.Len(t, all.Servers, 2)

		ops, err := client.Servers(ctx, "ops")
		require.NoError(t, err)
		assert.Len(t, ops.Servers, 2)

		other, err := client.Servers(ctx, "other")
		require.NoError(t, err)
		require.Len(t, other.Servers, 1)
		assert.Equal(t, "alpha", other.Servers[0].Name)
	})

	t.Run("ServersForCwd resolves trusted and untrusted repo servers", func(t *testing.T) {
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		trustedRepo := createTestGitRepo(t, "client-trusted")
		trustedCfgPath := writeRepoConfig(t, trustedRepo, map[string]config.ServerConfig{
			"repo_ok": {
				Transport: config.TransportStdio,
				Command:   "/bin/echo",
				Scope:     config.ScopeSession,
				Profiles:  []string{"ops"},
			},
		})
		trustRepoConfig(t, trustPath, trustedCfgPath)

		untrustedRepo := createTestGitRepo(t, "client-untrusted")
		_ = writeRepoConfig(t, untrustedRepo, map[string]config.ServerConfig{
			"repo_untrusted": {
				Transport: config.TransportStdio,
				Command:   "/bin/echo",
				Scope:     config.ScopeSession,
			},
		})

		gotTrusted, err := client.ServersForCwd(ctx, "ops", trustedRepo)
		require.NoError(t, err)
		byName := make(map[string]ServerStatus, len(gotTrusted.Servers))
		for _, s := range gotTrusted.Servers {
			byName[s.Name] = s
		}
		require.Contains(t, byName, "repo_ok")
		assert.Equal(t, "repo", byName["repo_ok"].Source)
		assert.Equal(t, stateIdle, byName["repo_ok"].State)
		assert.Equal(t, "global", byName["alpha"].Source)

		gotUntrusted, err := client.ServersForCwd(ctx, "", untrustedRepo)
		require.NoError(t, err)
		byNameU := make(map[string]ServerStatus, len(gotUntrusted.Servers))
		for _, s := range gotUntrusted.Servers {
			byNameU[s.Name] = s
		}
		require.Contains(t, byNameU, "repo_untrusted")
		assert.Equal(t, StateUntrusted, byNameU["repo_untrusted"].State)
		assert.Equal(t, "repo", byNameU["repo_untrusted"].Source)

		badClient := NewClient(filepath.Join(shortTempDir(t), "missing-cwd.sock"))
		_, err = badClient.ServersForCwd(ctx, "ops", trustedRepo)
		require.Error(t, err)
	})

	t.Run("Reload succeeds", func(t *testing.T) {
		resp, err := client.Reload(ctx)
		require.NoError(t, err)
		assert.Equal(t, "ok", resp.Status)
		assert.Equal(t, 2, resp.ServerCount)
	})

	t.Run("unreachable socket and empty socket path return errors", func(t *testing.T) {
		badClient := NewClient(filepath.Join(shortTempDir(t), "missing.sock"))
		_, err := badClient.Health(ctx)
		require.Error(t, err)
		_, err = badClient.Servers(ctx, "")
		require.Error(t, err)
		_, err = badClient.Reload(ctx)
		require.Error(t, err)

		emptyClient := NewClient("")
		_, err = emptyClient.Health(ctx)
		require.Error(t, err)
	})

	t.Run("invalid JSON, plain-text error, and empty error responses", func(t *testing.T) {
		badDir := shortTempDir(t)
		badSock := filepath.Join(badDir, "bad.sock")
		ln, err := (&net.ListenConfig{}).Listen(ctx, "unix", badSock)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })

		srv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/health":
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("not-json"))
				case "/v1/servers":
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write([]byte("plain failure"))
				case "/v1/reload":
					w.WriteHeader(http.StatusBadGateway)
				}
			}),
			ReadHeaderTimeout: time.Second,
		}
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(func() { _ = srv.Close() })

		c := NewClient(badSock)
		_, err = c.Health(ctx)
		require.Error(t, err)

		_, err = c.Servers(ctx, "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "plain failure")

		_, err = c.Reload(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "empty error response")
	})
}

func TestClientCatalogAndToolMethods(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.MaxOutputBytes = 400
	cfg.Servers["meta"] = mockUpstreamConfig(config.ScopeShared, "meta")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "2.0.0",
	})

	client := NewClient(sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	t.Run("Sync succeeds for all and single server and errors on unknown server", func(t *testing.T) {
		rep, err := client.Sync(ctx, SyncRequest{})
		require.NoError(t, err)
		require.Len(t, rep.Servers, 1)
		assert.Equal(t, "ok", rep.Servers[0].Status)
		assert.Equal(t, 0, rep.Failed)

		single, err := client.Sync(ctx, SyncRequest{Server: "meta"})
		require.NoError(t, err)
		require.Len(t, single.Servers, 1)
		assert.Equal(t, "meta", single.Servers[0].Server)

		_, err = client.Sync(ctx, SyncRequest{Server: "missing"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "404")
	})

	t.Run("DiscoverTools searches tools, lists servers, and expands IDs", func(t *testing.T) {
		resp, err := client.DiscoverTools(ctx, DiscoverRequest{Query: "items"})
		require.NoError(t, err)
		require.NotEmpty(t, resp.Matches)
		assert.Equal(t, "meta__get_items", resp.Matches[0].ID)

		srvList, err := client.DiscoverTools(ctx, DiscoverRequest{Server: "*"})
		require.NoError(t, err)
		require.Len(t, srvList.Servers, 1)
		assert.Equal(t, "indexed", srvList.Servers[0].Status)

		expanded, err := client.DiscoverTools(ctx, DiscoverRequest{IDs: []string{"meta.get_items"}})
		require.NoError(t, err)
		require.Len(t, expanded.Tools, 1)
		assert.Equal(t, "meta__get_items", expanded.Tools[0].ID)
	})

	t.Run("CallTool overflows to result_id and GetResult slices with select and offset", func(t *testing.T) {
		callResp, err := client.CallTool(ctx, ToolCallRequest{
			ID:   "meta__get_items",
			Args: json.RawMessage(`{"count":40}`),
		})
		require.NoError(t, err)
		assert.Equal(t, "meta__get_items", callResp.ToolID)
		assert.Equal(t, "read", callResp.Tier)
		assert.False(t, callResp.IsError)
		require.NotEmpty(t, callResp.ResultID)

		jqSlice, err := client.GetResult(ctx, callResp.ResultID, ".items | length", 0, 0)
		require.NoError(t, err)
		assert.Equal(t, "40", jqSlice.Content)
		assert.False(t, jqSlice.Truncated)

		page1, err := client.GetResult(ctx, callResp.ResultID, "", 0, 64)
		require.NoError(t, err)
		assert.True(t, page1.Truncated)
		assert.Positive(t, page1.NextOffset)

		page2, err := client.GetResult(ctx, callResp.ResultID, "", page1.NextOffset, 64)
		require.NoError(t, err)
		assert.Equal(t, page1.NextOffset, page2.Offset)
		assert.NotEmpty(t, page2.Content)
	})

	t.Run("negative cases for Sync, DiscoverTools, CallTool, GetResult", func(t *testing.T) {
		_, err := client.GetResult(ctx, "   ", "", 0, 0)
		require.Error(t, err)

		_, err = client.GetResult(ctx, "res_missing", "", 0, 0)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "404")

		_, err = client.CallTool(ctx, ToolCallRequest{ID: "meta__delete_record"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "403")

		badClient := NewClient(filepath.Join(shortTempDir(t), "nope.sock"))
		_, err = badClient.Sync(ctx, SyncRequest{})
		require.Error(t, err)
		_, err = badClient.DiscoverTools(ctx, DiscoverRequest{})
		require.Error(t, err)
		_, err = badClient.CallTool(ctx, ToolCallRequest{ID: "a__b"})
		require.Error(t, err)
		_, err = badClient.GetResult(ctx, "res_1", "", 0, 0)
		require.Error(t, err)
	})
}

func TestDialMCPBufferedBytesAndHalfClose(t *testing.T) {
	t.Parallel()

	dir := shortTempDir(t)
	sockPath := filepath.Join(dir, "raw.sock")

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", sockPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	serverSawEOF := make(chan string, 1)
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()

		br := bufio.NewReader(conn)
		_, _ = http.ReadRequest(br)

		// Send HTTP 101 headers AND the first MCP frame in one write so client's bufio.Reader buffers it.
		_, _ = conn.Write([]byte(
			"HTTP/1.1 101 Switching Protocols\r\n" +
				"Connection: Upgrade\r\n" +
				"Upgrade: mcp-jsonrpc\r\n\r\n" +
				"first-buffered-frame\n",
		))

		// Read until client calls CloseWrite() (EOF on server read side), then write final frame.
		clientData, _ := io.ReadAll(br)
		serverSawEOF <- string(clientData)
		_, _ = conn.Write([]byte("second-direct-frame\n"))
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	mcpConn, err := DialMCP(ctx, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModePassthrough,
		Profile:    "ops",
		Cwd:        "/tmp",
		Version:    "1.0.0",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mcpConn.Close() })

	// First read must drain the buffered frame.
	buf := make([]byte, 64)
	n, err := mcpConn.Read(buf)
	require.NoError(t, err)
	assert.Equal(t, "first-buffered-frame\n", string(buf[:n]))

	// Write payload and half-close write side; server must observe EOF and send second frame.
	_, err = mcpConn.Write([]byte("hello-from-client"))
	require.NoError(t, err)
	require.NoError(t, mcpConn.CloseWrite())

	select {
	case got := <-serverSawEOF:
		assert.Equal(t, "hello-from-client", got)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server to observe CloseWrite EOF")
	}

	rest, err := io.ReadAll(mcpConn)
	require.NoError(t, err)
	assert.Equal(t, "second-direct-frame\n", string(rest))
}

func TestMCPConnCloseWriteNonUnixConn(t *testing.T) {
	t.Parallel()

	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	mc := &MCPConn{conn: c1}
	assert.NoError(t, mc.CloseWrite())
	assert.NoError(t, mc.Close())
}

func TestDialMCPErrors(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, config.Default())
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "2.0.0",
	})

	t.Run("empty socket path", func(t *testing.T) {
		t.Parallel()
		_, err := DialMCP(context.Background(), DialMCPOptions{})
		assert.ErrorIs(t, err, ErrUpgradeFailed)
	})

	t.Run("missing socket", func(t *testing.T) {
		t.Parallel()
		_, err := DialMCP(context.Background(), DialMCPOptions{
			SocketPath: filepath.Join(shortTempDir(t), "nope.sock"),
		})
		assert.Error(t, err)
	})

	t.Run("unknown mode returns 400 ErrUpgradeFailed", func(t *testing.T) {
		t.Parallel()
		_, err := DialMCP(context.Background(), DialMCPOptions{
			SocketPath: sockPath,
			Mode:       "bogus",
		})
		require.ErrorIs(t, err, ErrUpgradeFailed)
		assert.Contains(t, err.Error(), "400")
	})

	t.Run("version mismatch returns 409 wrapping ErrVersionMismatch", func(t *testing.T) {
		t.Parallel()
		_, err := DialMCP(context.Background(), DialMCPOptions{
			SocketPath: sockPath,
			Mode:       ModePassthrough,
			Version:    "9.9.9",
		})
		require.ErrorIs(t, err, ErrUpgradeFailed)
		require.ErrorIs(t, err, ErrVersionMismatch)
	})

	t.Run("wrong upgrade protocol in 101 rejected", func(t *testing.T) {
		t.Parallel()
		dir := shortTempDir(t)
		rawSock := filepath.Join(dir, "badproto.sock")
		ln, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", rawSock)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })

		go func() {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			_, _ = http.ReadRequest(bufio.NewReader(conn))
			_, _ = conn.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"))
		}()

		_, err = DialMCP(context.Background(), DialMCPOptions{SocketPath: rawSock})
		require.ErrorIs(t, err, ErrUpgradeFailed)
		assert.Contains(t, err.Error(), "websocket")
	})

	t.Run("handshake timeout respects ctx deadline", func(t *testing.T) {
		t.Parallel()
		dir := shortTempDir(t)
		hangSock := filepath.Join(dir, "hang.sock")
		ln, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", hangSock)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })

		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
		go func() {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			<-done
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err = DialMCP(ctx, DialMCPOptions{SocketPath: hangSock})
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("handshake cancellation respects ctx cancel", func(t *testing.T) {
		t.Parallel()
		dir := shortTempDir(t)
		hangSock := filepath.Join(dir, "cancel.sock")
		ln, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", hangSock)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })

		accepted := make(chan struct{})
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
		go func() {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			close(accepted)
			<-done
		}()

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-accepted
			cancel()
		}()
		_, err = DialMCP(ctx, DialMCPOptions{SocketPath: hangSock})
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestAPIErrorFormattingAndClientResponses(t *testing.T) {
	t.Parallel()

	t.Run("Error preserves legacy format and handles nil receiver", func(t *testing.T) {
		t.Parallel()

		var nilErr *APIError
		assert.Equal(t, "daemon API error", nilErr.Error())

		apiErr := &APIError{
			Method:     http.MethodPost,
			Path:       "/v1/tools/call",
			StatusCode: http.StatusUnauthorized,
			Message:    "authentication required",
		}
		assert.Equal(t, "POST /v1/tools/call failed (status 401): authentication required", apiErr.Error())
	})

	t.Run("Client returns typed *APIError for non-200 responses and non-APIError for transport/decode failures", func(t *testing.T) {
		t.Parallel()

		dir := shortTempDir(t)
		sock := filepath.Join(dir, "apierr.sock")
		ln, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", sock)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })

		srv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/tools/call":
					writeError(w, http.StatusUnauthorized, "run `hub login oa`")
				case "/v1/sync":
					writeError(w, http.StatusForbidden, "server untrusted; run `hub trust`")
				case "/v1/results/missing":
					writeError(w, http.StatusNotFound, "result not found")
				case "/v1/servers":
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write([]byte("plain backend error"))
				case "/v1/reload":
					w.WriteHeader(http.StatusBadGateway)
				case "/v1/health":
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("{invalid-json"))
				}
			}),
			ReadHeaderTimeout: time.Second,
		}
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(func() { _ = srv.Close() })

		client := NewClient(sock)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		tests := []struct {
			name       string
			call       func() error
			wantMethod string
			wantPath   string
			wantStatus int
			wantMsg    string
		}{
			{
				name: "401 JSON error",
				call: func() error {
					_, err := client.CallTool(ctx, ToolCallRequest{ID: "oa__ping"})
					return err
				},
				wantMethod: http.MethodPost,
				wantPath:   "/v1/tools/call",
				wantStatus: http.StatusUnauthorized,
				wantMsg:    "run `hub login oa`",
			},
			{
				name: "403 JSON error",
				call: func() error {
					_, err := client.Sync(ctx, SyncRequest{Server: "repo_srv"})
					return err
				},
				wantMethod: http.MethodPost,
				wantPath:   "/v1/sync",
				wantStatus: http.StatusForbidden,
				wantMsg:    "server untrusted; run `hub trust`",
			},
			{
				name: "404 JSON error",
				call: func() error {
					_, err := client.GetResult(ctx, "missing", "", 0, 0)
					return err
				},
				wantMethod: http.MethodGet,
				wantPath:   "/v1/results/missing",
				wantStatus: http.StatusNotFound,
				wantMsg:    "result not found",
			},
			{
				name: "500 plain-text error",
				call: func() error {
					_, err := client.Servers(ctx, "")
					return err
				},
				wantMethod: http.MethodGet,
				wantPath:   "/v1/servers",
				wantStatus: http.StatusInternalServerError,
				wantMsg:    "plain backend error",
			},
			{
				name: "502 empty body error",
				call: func() error {
					_, err := client.Reload(ctx)
					return err
				},
				wantMethod: http.MethodPost,
				wantPath:   "/v1/reload",
				wantStatus: http.StatusBadGateway,
				wantMsg:    "empty error response",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				err := tc.call()
				require.Error(t, err)

				var apiErr *APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, tc.wantMethod, apiErr.Method)
				assert.Equal(t, tc.wantPath, apiErr.Path)
				assert.Equal(t, tc.wantStatus, apiErr.StatusCode)
				assert.Equal(t, tc.wantMsg, apiErr.Message)
				assert.Equal(t,
					tc.wantMethod+" "+tc.wantPath+" failed (status "+httpStatusCodeString(tc.wantStatus)+"): "+tc.wantMsg,
					err.Error(),
				)
			})
		}

		// Negative: 200 decode error and transport dial failure are NOT *APIError.
		_, decodeErr := client.Health(ctx)
		require.Error(t, decodeErr)
		var apiErr *APIError
		assert.NotErrorAs(t, decodeErr, &apiErr)

		_, dialErr := NewClient(filepath.Join(shortTempDir(t), "absent.sock")).Health(ctx)
		require.Error(t, dialErr)
		assert.NotErrorAs(t, dialErr, &apiErr)
	})
}

func httpStatusCodeString(code int) string {
	b, _ := json.Marshal(code)
	return string(b)
}
