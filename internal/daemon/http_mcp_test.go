package daemon

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type headerInjectRoundTripper struct {
	base    http.RoundTripper
	headers http.Header
}

func (rt *headerInjectRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	for k, vals := range rt.headers {
		cloned.Header.Del(k)
		for _, v := range vals {
			cloned.Header.Add(k, v)
		}
	}
	base := rt.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(cloned)
}

func newLoopbackAuthHTTPClient(t *testing.T, token string, extraHeaders map[string]string) *http.Client {
	t.Helper()
	hdrs := make(http.Header, len(extraHeaders)+1)
	if token != "" {
		hdrs.Set("Authorization", "Bearer "+token)
	}
	for k, v := range extraHeaders {
		hdrs.Set(k, v)
	}
	tr := &http.Transport{}
	client := &http.Client{
		Transport: &headerInjectRoundTripper{
			base:    tr,
			headers: hdrs,
		},
	}
	t.Cleanup(tr.CloseIdleConnections)
	return client
}

func connectLoopbackMCPClient(
	t *testing.T,
	endpoint string,
	token string,
	extraHeaders map[string]string,
	clientOpts *mcp.ClientOptions,
) *mcp.ClientSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := mcp.NewClient(&mcp.Implementation{Name: "loopback-http-test", Version: "1.0.0"}, clientOpts)
	transport := &mcp.StreamableClientTransport{
		Endpoint:   endpoint,
		HTTPClient: newLoopbackAuthHTTPClient(t, token, extraHeaders),
	}
	sess, err := client.Connect(ctx, transport, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = sess.Close()
	})
	return sess
}

func readHTTPTokenFile(t *testing.T, tokenPath string) string {
	t.Helper()
	info, err := os.Stat(tokenPath)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, info)

	raw, err := os.ReadFile(tokenPath)
	require.NoError(t, err)
	tok := strings.TrimSuffix(string(raw), "\n")
	assert.Len(t, tok, httpBearerTokenBytes*2)
	_, err = hex.DecodeString(tok)
	require.NoError(t, err)
	return tok
}

func startTestDaemonFull(t *testing.T, opts Options) (sockPath string, d *Daemon, cancelDaemon context.CancelFunc, errCh <-chan error) {
	t.Helper()
	if opts.RuntimeDir == "" {
		opts.RuntimeDir = shortTempDir(t)
	}
	if opts.ConfigPath == "" {
		opts.ConfigPath = filepath.Join(opts.RuntimeDir, "config.toml")
	}
	if opts.CacheDir == "" {
		opts.CacheDir = filepath.Join(opts.RuntimeDir, "cache")
	}
	if opts.AuthDir == "" {
		opts.AuthDir = filepath.Join(opts.RuntimeDir, "auth")
	}
	if opts.TrustPath == "" {
		opts.TrustPath = config.TrustedPath(filepath.Dir(opts.ConfigPath))
	}
	if opts.Version == "" {
		opts.Version = "1.0.0"
	}
	if opts.PoolOpts.ConnectTimeout == 0 {
		opts.PoolOpts.ConnectTimeout = 5 * time.Second
	}
	if opts.PoolOpts.ListToolsTimeout == 0 {
		opts.PoolOpts.ListToolsTimeout = 5 * time.Second
	}
	if opts.PoolOpts.TerminateDuration == 0 {
		opts.PoolOpts.TerminateDuration = 300 * time.Millisecond
	}

	var err error
	d, err = New(opts)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runErrCh <- d.Run(ctx)
	}()

	var stopOnce sync.Once
	t.Cleanup(func() {
		stopOnce.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Errorf("timed out waiting for test daemon shutdown")
			}
		})
	})

	select {
	case <-d.Ready():
	case runErr := <-runErrCh:
		require.NoError(t, runErr, "daemon exited before becoming ready")
		t.Fatal("daemon exited unexpectedly before Ready()")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon Ready()")
	}

	return config.SocketPath(opts.RuntimeDir), d, cancel, runErrCh
}

func TestDaemonListenAddrPrecedenceAndValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		cfgListen  string
		optListen  string
		override   bool
		wantListen string
		wantErr    bool
	}{
		{
			name:       "disabled by default",
			wantListen: "",
		},
		{
			name:       "inherits config daemon.listen when option unset",
			cfgListen:  "127.0.0.1:8765",
			wantListen: "127.0.0.1:8765",
		},
		{
			name:       "non-empty option overrides config daemon.listen",
			cfgListen:  "127.0.0.1:8765",
			optListen:  "127.0.0.1:0",
			wantListen: "127.0.0.1:0",
		},
		{
			name:       "empty option with ListenAddrOverride disables config daemon.listen",
			cfgListen:  "127.0.0.1:8765",
			optListen:  "",
			override:   true,
			wantListen: "",
		},
		{
			name:       "explicit ipv6 loopback option with ListenAddrOverride",
			cfgListen:  "127.0.0.1:8765",
			optListen:  "[::1]:0",
			override:   true,
			wantListen: "[::1]:0",
		},
		{
			name:      "rejects wildcard ipv4 bind address",
			optListen: "0.0.0.0:8765",
			wantErr:   true,
		},
		{
			name:      "rejects empty host bind address",
			optListen: ":8765",
			wantErr:   true,
		},
		{
			name:      "rejects wildcard ipv6 bind address",
			optListen: "[::]:8765",
			wantErr:   true,
		},
		{
			name:      "rejects LAN bind address",
			optListen: "192.168.1.5:8765",
			wantErr:   true,
		},
		{
			name:      "rejects non-loopback hostname",
			optListen: "example.com:8765",
			wantErr:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			cfg.Daemon.Listen = tc.cfgListen
			cfgPath := writeTestConfig(t, runtimeDir, cfg)

			d, err := New(Options{
				RuntimeDir:         runtimeDir,
				ConfigPath:         cfgPath,
				CacheDir:           filepath.Join(runtimeDir, "cache"),
				AuthDir:            filepath.Join(runtimeDir, "auth"),
				ListenAddr:         tc.optListen,
				ListenAddrOverride: tc.override,
			})
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantListen, d.listenAddr)
			assert.Empty(t, d.HTTPListenAddr())
		})
	}
}

func TestLoopbackTokenFileAndTCPAddrVerification(t *testing.T) {
	t.Parallel()

	t.Run("token file generated with 0600 permissions and removed cleanly", func(t *testing.T) {
		t.Parallel()
		dir := shortTempDir(t)
		tokenPath := config.HTTPTokenPath(dir)

		tok1, err := generateAndWriteHTTPToken(tokenPath)
		require.NoError(t, err)
		assert.Len(t, tok1, httpBearerTokenBytes*2)
		assert.Equal(t, string(tok1), readHTTPTokenFile(t, tokenPath))

		tok2, err := generateAndWriteHTTPToken(tokenPath)
		require.NoError(t, err)
		assert.NotEqual(t, string(tok1), string(tok2))
		assert.Equal(t, string(tok2), readHTTPTokenFile(t, tokenPath))

		require.NoError(t, removeHTTPToken(tokenPath))
		_, statErr := os.Stat(tokenPath)
		assert.True(t, os.IsNotExist(statErr))

		// Idempotent on missing file and empty path.
		require.NoError(t, removeHTTPToken(tokenPath))
		require.NoError(t, removeHTTPToken(""))
	})

	t.Run("verifyLoopbackTCPAddr enforces loopback IP post-bind", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name    string
			addr    net.Addr
			wantErr bool
		}{
			{name: "ipv4 loopback", addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8765}},
			{name: "ipv4 127/8 loopback", addr: &net.TCPAddr{IP: net.IPv4(127, 0, 1, 1), Port: 8765}},
			{name: "ipv6 loopback", addr: &net.TCPAddr{IP: net.IPv6loopback, Port: 8765}},
			{name: "wildcard ipv4 rejected", addr: &net.TCPAddr{IP: net.IPv4zero, Port: 8765}, wantErr: true},
			{name: "LAN ipv4 rejected", addr: &net.TCPAddr{IP: net.IPv4(192, 168, 1, 5), Port: 8765}, wantErr: true},
			{name: "wildcard ipv6 rejected", addr: &net.TCPAddr{IP: net.IPv6unspecified, Port: 8765}, wantErr: true},
			{name: "nil IP rejected", addr: &net.TCPAddr{Port: 8765}, wantErr: true},
			{name: "nil TCPAddr rejected", addr: (*net.TCPAddr)(nil), wantErr: true},
			{name: "non-TCP addr rejected", addr: &net.UnixAddr{Name: "/tmp/a.sock", Net: "unix"}, wantErr: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				err := verifyLoopbackTCPAddr(tc.addr)
				if tc.wantErr {
					assert.Error(t, err)
					return
				}
				assert.NoError(t, err)
			})
		}

		_, err := listenLoopbackTCP(context.Background(), "0.0.0.0:0")
		assert.Error(t, err)
	})

	t.Run("loopback HTTP server timeouts, health discovery, and token cleanup", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			Version:    "1.2.3",
		})

		srv := d.newLoopbackHTTPServer()
		assert.Equal(t, readHeaderTimeout, srv.ReadHeaderTimeout)
		assert.Equal(t, idleTimeout, srv.IdleTimeout)
		assert.Zero(t, srv.WriteTimeout)
		assert.Zero(t, srv.ReadTimeout)
		require.NotNil(t, srv.BaseContext)
		assert.Equal(t, d.sessionCtx, srv.BaseContext(nil))

		// Health omits http fields when disabled.
		recDisabled := httptest.NewRecorder()
		d.handleHealth(recDisabled, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/health", http.NoBody))
		assert.Equal(t, http.StatusOK, recDisabled.Code)
		assert.NotContains(t, recDisabled.Body.String(), "http_listen_addr")
		assert.NotContains(t, recDisabled.Body.String(), "http_token_path")

		// Health exposes addr and token path (never secret) when enabled, and cleanup removes token file.
		tokenPath := config.HTTPTokenPath(runtimeDir)
		tok, err := generateAndWriteHTTPToken(tokenPath)
		require.NoError(t, err)
		d.setLoopbackHTTPState("127.0.0.1:43210", tokenPath, tok, d.newStreamableHTTPHandler())
		assert.Equal(t, "127.0.0.1:43210", d.HTTPListenAddr())

		recEnabled := httptest.NewRecorder()
		d.handleHealth(recEnabled, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/health", http.NoBody))
		assert.Equal(t, http.StatusOK, recEnabled.Code)
		assert.NotContains(t, recEnabled.Body.String(), string(tok), "health endpoint must never expose bearer token")

		var health HealthResponse
		require.NoError(t, json.Unmarshal(recEnabled.Body.Bytes(), &health))
		assert.Equal(t, "127.0.0.1:43210", health.HTTPListenAddr)
		assert.Equal(t, tokenPath, health.HTTPTokenPath)

		d.cleanupHTTPToken()
		assert.Empty(t, d.HTTPListenAddr())
		_, statErr := os.Stat(tokenPath)
		assert.True(t, os.IsNotExist(statErr))
	})
}

func TestLoopbackHTTPMiddlewareSecurityAndRouting(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	startCounter := filepath.Join(runtimeDir, "probe-starts.log")
	cfg := config.Default()
	cfg.Servers["meta_srv"] = mockUpstreamConfig(config.ScopeSession, "meta", "--start-counter", startCounter)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	d := newTestDaemonDirect(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		AuthDir:    filepath.Join(runtimeDir, "auth"),
		Version:    "1.0.0",
	})

	tokenPath := config.HTTPTokenPath(runtimeDir)
	tok, err := generateAndWriteHTTPToken(tokenPath)
	require.NoError(t, err)
	tokenStr := string(tok)
	d.setLoopbackHTTPState("127.0.0.1:8765", tokenPath, tok, d.newStreamableHTTPHandler())
	handler := d.newLoopbackHTTPHandler()

	t.Run("Host, Origin, Bearer, route, and mode checks", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name           string
			method         string
			target         string
			host           string
			origins        []string
			auths          []string
			headers        map[string]string
			wantStatus     int
			wantWWWAuth    string
			wantErrContain string
		}{
			{
				name:           "non-loopback Host rejected 403",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "evil.com:8765",
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusForbidden,
				wantErrContain: "Host",
			},
			{
				name:           "nip.io rebinding Host rejected 403",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1.nip.io:8765",
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusForbidden,
				wantErrContain: "Host",
			},
			{
				name:           "empty-host Host rejected 403",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           ":8765",
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusForbidden,
				wantErrContain: "Host",
			},
			{
				name:           "non-loopback Origin rejected 403",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				origins:        []string{"https://evil.com"},
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusForbidden,
				wantErrContain: "Origin",
			},
			{
				name:           "null Origin rejected 403",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				origins:        []string{"null"},
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusForbidden,
				wantErrContain: "Origin",
			},
			{
				name:           "spoofed loopback prefix Origin rejected 403",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				origins:        []string{"http://127.0.0.1.evil.com"},
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusForbidden,
				wantErrContain: "Origin",
			},
			{
				name:           "multiple Origin headers rejected 403",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				origins:        []string{"http://localhost:3000", "http://127.0.0.1:3000"},
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusForbidden,
				wantErrContain: "multiple Origin",
			},
			{
				name:           "missing Authorization rejected 401 with WWW-Authenticate",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				wantStatus:     http.StatusUnauthorized,
				wantWWWAuth:    httpWWWAuthenticateVal,
				wantErrContain: "Bearer",
			},
			{
				name:           "wrong auth scheme Basic rejected 401",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				auths:          []string{"Basic dXNlcjpwYXNz"},
				wantStatus:     http.StatusUnauthorized,
				wantWWWAuth:    httpWWWAuthenticateVal,
				wantErrContain: "Bearer",
			},
			{
				name:           "wrong bearer token rejected 401",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer deadbeef"},
				wantStatus:     http.StatusUnauthorized,
				wantWWWAuth:    httpWWWAuthenticateVal,
				wantErrContain: "Bearer",
			},
			{
				name:           "prefix bearer token rejected 401",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr[:len(tokenStr)-1]},
				wantStatus:     http.StatusUnauthorized,
				wantWWWAuth:    httpWWWAuthenticateVal,
				wantErrContain: "Bearer",
			},
			{
				name:           "suffix-extended bearer token rejected 401",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr + "a"},
				wantStatus:     http.StatusUnauthorized,
				wantWWWAuth:    httpWWWAuthenticateVal,
				wantErrContain: "Bearer",
			},
			{
				name:           "duplicate Authorization headers rejected 401",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr, "Bearer " + tokenStr},
				wantStatus:     http.StatusUnauthorized,
				wantWWWAuth:    httpWWWAuthenticateVal,
				wantErrContain: "Bearer",
			},
			{
				name:           "admin endpoint /v1/health rejected 404 on TCP",
				method:         http.MethodGet,
				target:         "/v1/health",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusNotFound,
				wantErrContain: "not found",
			},
			{
				name:           "admin endpoint /v1/reload rejected 404 on TCP",
				method:         http.MethodPost,
				target:         "/v1/reload",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusNotFound,
				wantErrContain: "not found",
			},
			{
				name:           "admin endpoint /v1/tools/call rejected 404 on TCP",
				method:         http.MethodPost,
				target:         "/v1/tools/call",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusNotFound,
				wantErrContain: "not found",
			},
			{
				name:           "root path / rejected 404 on TCP",
				method:         http.MethodGet,
				target:         "/",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusNotFound,
				wantErrContain: "not found",
			},
			{
				name:           "unsupported query mode rejected 400",
				method:         http.MethodPost,
				target:         "/mcp?mode=bogus",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr},
				wantStatus:     http.StatusBadRequest,
				wantErrContain: "unsupported mode",
			},
			{
				name:           "unsupported header mode rejected 400",
				method:         http.MethodPost,
				target:         "/mcp",
				host:           "127.0.0.1:8765",
				auths:          []string{"Bearer " + tokenStr},
				headers:        map[string]string{HeaderMode: "bogus"},
				wantStatus:     http.StatusBadRequest,
				wantErrContain: "unsupported mode",
			},
			{
				name:       "valid localhost Origin passes middleware to MCP handler",
				method:     http.MethodDelete,
				target:     "/mcp",
				host:       "localhost:8765",
				origins:    []string{"http://localhost:3000"},
				auths:      []string{"bearer " + tokenStr},
				wantStatus: http.StatusBadRequest, // StreamableHTTPHandler: DELETE requires Mcp-Session-Id
			},
			{
				name:       "valid ipv4 Origin passes middleware to MCP handler",
				method:     http.MethodDelete,
				target:     "/mcp",
				host:       "127.0.0.1:8765",
				origins:    []string{"http://127.0.0.1:5173"},
				auths:      []string{"Bearer " + tokenStr},
				wantStatus: http.StatusBadRequest,
			},
			{
				name:       "valid ipv6 Origin passes middleware to MCP handler",
				method:     http.MethodDelete,
				target:     "/mcp",
				host:       "[::1]:8765",
				origins:    []string{"https://[::1]:8443"},
				auths:      []string{"Bearer " + tokenStr},
				wantStatus: http.StatusBadRequest,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				req := httptest.NewRequestWithContext(context.Background(), tc.method, "http://127.0.0.1:8765"+tc.target, http.NoBody)
				req.Host = tc.host
				for _, o := range tc.origins {
					req.Header.Add("Origin", o)
				}
				for _, a := range tc.auths {
					req.Header.Add("Authorization", a)
				}
				for k, v := range tc.headers {
					req.Header.Set(k, v)
				}

				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assert.Equal(t, tc.wantStatus, rec.Code)
				assert.NotContains(t, rec.Body.String(), tokenStr, "error responses must never echo bearer token")
				if tc.wantWWWAuth != "" {
					assert.Equal(t, tc.wantWWWAuth, rec.Header().Get("WWW-Authenticate"))
				}
				if tc.wantErrContain != "" {
					var errResp ErrorResponse
					require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
					assert.Contains(t, errResp.Error, tc.wantErrContain)
				}
			})
		}
	})

	t.Run("extractLoopbackMCPParams query overrides headers and defaults to meta", func(t *testing.T) {
		t.Parallel()
		reqDefault := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "http://127.0.0.1:8765/mcp", http.NoBody)
		mode, params := extractLoopbackMCPParams(reqDefault)
		assert.Equal(t, ModeMeta, mode)
		assert.Empty(t, params.profile)
		assert.Empty(t, params.cwd)

		reqHeaders := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "http://127.0.0.1:8765/mcp", http.NoBody)
		reqHeaders.Header.Set(HeaderMode, ModePassthrough)
		reqHeaders.Header.Set(HeaderProfile, "hdr-prof")
		reqHeaders.Header.Set(HeaderCwd, "/hdr/cwd")
		mode, params = extractLoopbackMCPParams(reqHeaders)
		assert.Equal(t, ModePassthrough, mode)
		assert.Equal(t, "hdr-prof", params.profile)
		assert.Equal(t, "/hdr/cwd", params.cwd)

		reqQueryWins := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodPost,
			"http://127.0.0.1:8765/mcp?mode=meta&profile=q-prof&cwd=/q/cwd",
			http.NoBody,
		)
		reqQueryWins.Header.Set(HeaderMode, ModePassthrough)
		reqQueryWins.Header.Set(HeaderProfile, "hdr-prof")
		reqQueryWins.Header.Set(HeaderCwd, "/hdr/cwd")
		mode, params = extractLoopbackMCPParams(reqQueryWins)
		assert.Equal(t, ModeMeta, mode)
		assert.Equal(t, "q-prof", params.profile)
		assert.Equal(t, "/q/cwd", params.cwd)
	})

	t.Run("2026-07-28 probe in passthrough skips spawning upstreams and failed init releases upstreams", func(t *testing.T) {
		// 1. 2026-07-28 server/discover probe WITH MCP-Method header skips spawning meta_srv.
		probeBody, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "server/discover",
			"params": map[string]any{
				"_meta": map[string]any{
					mcp.MetaKeyProtocolVersion:    httpMCPProbeVersion,
					mcp.MetaKeyClientInfo:         map[string]any{"name": "probe-client", "version": "1.0"},
					mcp.MetaKeyClientCapabilities: map[string]any{},
				},
			},
		})
		require.NoError(t, err)
		probeReq := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodPost,
			"http://127.0.0.1:8765/mcp?mode=passthrough",
			bytes.NewReader(probeBody),
		)
		probeReq.Host = "127.0.0.1:8765"
		probeReq.Header.Set("Authorization", "Bearer "+tokenStr)
		probeReq.Header.Set("Content-Type", "application/json")
		probeReq.Header.Set("Accept", "application/json, text/event-stream")
		probeReq.Header.Set("MCP-Protocol-Version", httpMCPProbeVersion)
		probeReq.Header.Set("MCP-Method", "server/discover")

		probeRec := httptest.NewRecorder()
		handler.ServeHTTP(probeRec, probeReq)
		assert.Equal(t, http.StatusOK, probeRec.Code, "probe response body: %s", probeRec.Body.String())
		assert.Contains(t, probeRec.Body.String(), "2025-11-25")
		assert.Equal(t, 0, countLines(t, startCounter), "2026-07-28 probe must not spawn passthrough upstreams")

		// 2. 2026-07-28 server/discover probe WITHOUT MCP-Method header peeks JSON body,
		// skips spawning meta_srv, and restores req.Body intact so go-sdk parses it.
		probeNoHdrReq := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodPost,
			"http://127.0.0.1:8765/mcp?mode=passthrough",
			bytes.NewReader(probeBody),
		)
		probeNoHdrReq.Host = "127.0.0.1:8765"
		probeNoHdrReq.Header.Set("Authorization", "Bearer "+tokenStr)
		probeNoHdrReq.Header.Set("Content-Type", "application/json")
		probeNoHdrReq.Header.Set("Accept", "application/json, text/event-stream")
		probeNoHdrReq.Header.Set("MCP-Protocol-Version", httpMCPProbeVersion)

		probeNoHdrRec := httptest.NewRecorder()
		handler.ServeHTTP(probeNoHdrRec, probeNoHdrReq)
		assert.Equal(t, http.StatusBadRequest, probeNoHdrRec.Code, "body-peek probe response: %s", probeNoHdrRec.Body.String())
		assert.Contains(t, probeNoHdrRec.Body.String(), "Mcp-Method")
		assert.Equal(t, 0, countLines(t, startCounter), "body-peek server/discover probe must not spawn passthrough upstreams")

		// 3. Real initialize POST carrying MCP-Protocol-Version: 2026-07-28 MUST NOT be
		// misclassified as a probe — streamableServerForRequest must return the full
		// passthrough server with meta_srv tools and preserve req.Body.
		init2026Body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2026-07-28","capabilities":{},"clientInfo":{"name":"unit","version":"1.0"}}}`
		init2026Slot := &httpSessionSlot{}
		init2026Req := httptest.NewRequestWithContext(
			context.WithValue(context.Background(), httpSessionSlotKey{}, init2026Slot),
			http.MethodPost,
			"http://127.0.0.1:8765/mcp?mode=passthrough",
			strings.NewReader(init2026Body),
		)
		init2026Req.Header.Set("MCP-Protocol-Version", httpMCPProbeVersion)
		ptServer := d.streamableServerForRequest(init2026Req)
		require.NotNil(t, ptServer)
		t.Cleanup(func() {
			if init2026Slot.sessionID != "" {
				d.releaseSessionUpstreams(init2026Slot.sessionID)
			}
		})
		restored, readErr := io.ReadAll(init2026Req.Body)
		require.NoError(t, readErr)
		assert.Equal(t, init2026Body, string(restored), "body peek must preserve req.Body verbatim")
		assert.Equal(t, 1, countLines(t, startCounter), "initialize with 2026-07-28 must spawn passthrough upstreams")

		ct, st := mcp.NewInMemoryTransports()
		inMemCtx, cancelInMem := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelInMem()
		ss, err := ptServer.Connect(inMemCtx, st, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ss.Close() })
		cl := mcp.NewClient(&mcp.Implementation{Name: "init-2026-check", Version: "1.0"}, nil)
		cs, err := cl.Connect(inMemCtx, ct, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })
		listed, err := cs.ListTools(inMemCtx, nil)
		require.NoError(t, err)
		var ptToolNames []string
		for _, tl := range listed.Tools {
			ptToolNames = append(ptToolNames, tl.Name)
		}
		assert.Contains(t, ptToolNames, "meta_srv__get_items", "initialize with 2026-07-28 must return full passthrough server with tools")
		d.releaseSessionUpstreams(init2026Slot.sessionID)
		init2026Slot.sessionID = ""

		// 4. Non-initialize POST in passthrough acquires session upstream and must immediately release it when init fails.
		badInitBody := `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`
		badReq := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodPost,
			"http://127.0.0.1:8765/mcp?mode=passthrough",
			strings.NewReader(badInitBody),
		)
		badReq.Host = "127.0.0.1:8765"
		badReq.Header.Set("Authorization", "Bearer "+tokenStr)
		badReq.Header.Set("Content-Type", "application/json")
		badReq.Header.Set("Accept", "application/json, text/event-stream")

		badRec := httptest.NewRecorder()
		handler.ServeHTTP(badRec, badReq)
		assert.Equal(t, 2, countLines(t, startCounter))
		assert.Empty(t, d.pool.Status(), "failed initialize must release acquired session upstreams immediately")
	})

	t.Run("panic inside StreamableHTTPHandler still runs finalizeHTTPSession and releases session upstreams", func(t *testing.T) {
		initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"panic-test","version":"1.0"}}}`
		req := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodPost,
			"http://127.0.0.1:8765/mcp?mode=passthrough",
			strings.NewReader(initBody),
		)
		req.Host = "127.0.0.1:8765"
		req.Header.Set("Authorization", "Bearer "+tokenStr)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")

		pw := &panicOnHeaderResponseWriter{}
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			handler.ServeHTTP(pw, req)
		}()
		require.NotNil(t, recovered, "expected injected ResponseWriter panic to trigger")
		assert.Empty(t, d.pool.Status(), "defer finalizeHTTPSession must release session-scoped upstreams after panic")
	})

	t.Run("in-process initialize registers activeHTTPSessions and DELETE /mcp cleans up via watcher", func(t *testing.T) {
		initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"unit","version":"1.0"}}}`
		initReq := httptest.NewRequestWithContext(
			context.Background(),
			http.MethodPost,
			"http://127.0.0.1:8765/mcp",
			strings.NewReader(initBody),
		)
		initReq.Host = "127.0.0.1:8765"
		initReq.Header.Set("Authorization", "Bearer "+tokenStr)
		initReq.Header.Set("Content-Type", "application/json")
		initReq.Header.Set("Accept", "application/json, text/event-stream")

		initRec := httptest.NewRecorder()
		handler.ServeHTTP(initRec, initReq)
		require.Equal(t, http.StatusOK, initRec.Code, "init response: %s", initRec.Body.String())
		sid := initRec.Header().Get("Mcp-Session-Id")
		require.True(t, strings.HasPrefix(sid, "http-"), "expected http- session ID, got %q", sid)

		d.sessionsMu.Lock()
		_, tracked := d.activeHTTPSessions[sid]
		d.sessionsMu.Unlock()
		assert.True(t, tracked, "initialized HTTP session must be tracked in activeHTTPSessions")

		delReq := httptest.NewRequestWithContext(context.Background(), http.MethodDelete, "http://127.0.0.1:8765/mcp", http.NoBody)
		delReq.Host = "127.0.0.1:8765"
		delReq.Header.Set("Authorization", "Bearer "+tokenStr)
		delReq.Header.Set("Mcp-Session-Id", sid)
		delReq.Header.Set("MCP-Protocol-Version", "2025-11-25")

		delRec := httptest.NewRecorder()
		handler.ServeHTTP(delRec, delReq)
		assert.Equal(t, http.StatusNoContent, delRec.Code)

		require.Eventually(t, func() bool {
			d.sessionsMu.Lock()
			defer d.sessionsMu.Unlock()
			_, stillTracked := d.activeHTTPSessions[sid]
			return !stillTracked
		}, 2*time.Second, 10*time.Millisecond, "watcher goroutine must unregister session after DELETE /mcp")
	})

	t.Run("shutting down daemon returns 503 and empty token fails auth", func(t *testing.T) {
		assert.False(t, validateBearerAuth(
			httptest.NewRequestWithContext(context.Background(), http.MethodPost, "http://127.0.0.1:8765/mcp", http.NoBody),
			nil,
		))

		d2 := newTestDaemonDirect(t, Options{
			RuntimeDir: shortTempDir(t),
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache2"),
			AuthDir:    filepath.Join(runtimeDir, "auth2"),
		})
		d2.setLoopbackHTTPState("127.0.0.1:8765", "", tok, nil)
		// Nil handler returns 503.
		nilReq := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "http://127.0.0.1:8765/mcp", http.NoBody)
		nilReq.Host = "127.0.0.1:8765"
		nilReq.Header.Set("Authorization", "Bearer "+tokenStr)
		nilRec := httptest.NewRecorder()
		d2.newLoopbackHTTPHandler().ServeHTTP(nilRec, nilReq)
		assert.Equal(t, http.StatusServiceUnavailable, nilRec.Code)

		// Shutting down daemon returns 503.
		d2.setLoopbackHTTPState("127.0.0.1:8765", "", tok, d2.newStreamableHTTPHandler())
		d2.closeActiveHTTPSessions()
		shutReq := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "http://127.0.0.1:8765/mcp", http.NoBody)
		shutReq.Host = "127.0.0.1:8765"
		shutReq.Header.Set("Authorization", "Bearer "+tokenStr)
		shutRec := httptest.NewRecorder()
		d2.newLoopbackHTTPHandler().ServeHTTP(shutRec, shutReq)
		assert.Equal(t, http.StatusServiceUnavailable, shutRec.Code)

		// finalizeHTTPSession on a shutting-down daemon closes the bound ServerSession immediately.
		ct, st := mcp.NewInMemoryTransports()
		srv := d2.buildProbeMCPServer("http-shutdown-test")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ss, err := srv.Connect(ctx, st, nil)
		require.NoError(t, err)
		cl := mcp.NewClient(&mcp.Implementation{Name: "inmem", Version: "1.0"}, nil)
		cs, err := cl.Connect(ctx, ct, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })

		d2.finalizeHTTPSession(context.Background(), &httpSessionSlot{sessionID: "http-shutdown-test", mcpServer: srv})
		waitDone := make(chan struct{})
		go func() {
			defer close(waitDone)
			_ = ss.Wait()
		}()
		select {
		case <-waitDone:
		case <-time.After(2 * time.Second):
			t.Fatal("finalizeHTTPSession did not close ServerSession when shutting down")
		}
	})

	t.Run("early client disconnect during POST /mcp initialize closes session and releases upstreams", func(t *testing.T) {
		initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"early-disc","version":"1.0"}}}`

		// 1. Request already canceled before StreamableHTTPHandler calls streamableServerForRequest.
		canceledCtx, cancelReq := context.WithCancel(context.Background())
		cancelReq()
		reqCanceled := httptest.NewRequestWithContext(
			canceledCtx,
			http.MethodPost,
			"http://127.0.0.1:8765/mcp?mode=passthrough",
			strings.NewReader(initBody),
		)
		reqCanceled.Host = "127.0.0.1:8765"
		reqCanceled.Header.Set("Authorization", "Bearer "+tokenStr)
		reqCanceled.Header.Set("Content-Type", "application/json")
		reqCanceled.Header.Set("Accept", "application/json, text/event-stream")

		recCanceled := httptest.NewRecorder()
		handler.ServeHTTP(recCanceled, reqCanceled)
		d.sessionsMu.Lock()
		activeAfterCanceled := len(d.activeHTTPSessions)
		d.sessionsMu.Unlock()
		assert.Zero(t, activeAfterCanceled, "canceled POST /mcp initialize must not register an orphaned session")
		assert.Empty(t, d.pool.Status(), "canceled POST /mcp initialize must not leave session-scoped upstreams running")

		// 2. Client disconnects after go-sdk bound ServerSession during initialize (before receiving Mcp-Session-Id).
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		view := d.resolveEffectiveView("")
		orphanSID := "http-early-disconnect-orphan"
		upstreams := d.acquireSessionUpstreams(ctx, orphanSID, view, passthroughParams{})
		require.Len(t, upstreams, 1)
		ptSrv, _ := d.buildPassthroughMCPServer(upstreams, func() string { return orphanSID })

		ct, st := mcp.NewInMemoryTransports()
		ss, err := ptSrv.Connect(ctx, st, nil)
		require.NoError(t, err)
		cl := mcp.NewClient(&mcp.Implementation{Name: "early-disc-bound", Version: "1.0"}, nil)
		cs, err := cl.Connect(ctx, ct, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })

		d.finalizeHTTPSession(canceledCtx, &httpSessionSlot{sessionID: orphanSID, mcpServer: ptSrv})

		waitDone := make(chan struct{})
		go func() {
			defer close(waitDone)
			_ = ss.Wait()
		}()
		select {
		case <-waitDone:
		case <-time.After(2 * time.Second):
			t.Fatal("finalizeHTTPSession did not close ServerSession when request context was canceled")
		}
		d.sessionsMu.Lock()
		_, tracked := d.activeHTTPSessions[orphanSID]
		d.sessionsMu.Unlock()
		assert.False(t, tracked, "early-disconnected session must not be registered in activeHTTPSessions")
		assert.Empty(t, d.pool.Status(), "early-disconnected session must release session-scoped upstreams")

		// 3. Panic before slot.mcpServer is populated still releases sessionID upstreams via finalizeHTTPSession.
		panicSID := "http-panic-before-server"
		upstreams2 := d.acquireSessionUpstreams(ctx, panicSID, view, passthroughParams{})
		require.Len(t, upstreams2, 1)
		d.finalizeHTTPSession(ctx, &httpSessionSlot{sessionID: panicSID})
		assert.Empty(t, d.pool.Status(), "finalizeHTTPSession with nil mcpServer must release slot.sessionID upstreams")
	})

	t.Run("prepareLoopbackHTTP removes stale http.token even when bind fails", func(t *testing.T) {
		dir := shortTempDir(t)
		stalePath := config.HTTPTokenPath(dir)
		require.NoError(t, os.WriteFile(stalePath, []byte("stale-token\n"), 0o600))

		dBad := newTestDaemonDirect(t, Options{
			RuntimeDir: dir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(dir, "cache"),
			AuthDir:    filepath.Join(dir, "auth"),
		})
		dBad.listenAddr = "0.0.0.0:8765"

		ln, srv, prepErr := dBad.prepareLoopbackHTTP(context.Background())
		require.Error(t, prepErr)
		assert.Nil(t, ln)
		assert.Nil(t, srv)
		_, statErr := os.Stat(stalePath)
		assert.True(t, os.IsNotExist(statErr), "stale http.token must be removed before failed TCP bind")
	})
}

func TestAttachNewConnShutdownHook(t *testing.T) {
	t.Parallel()

	srv := &http.Server{ReadHeaderTimeout: readHeaderTimeout}
	attachNewConnShutdownHook(srv)
	require.NotNil(t, srv.ConnState)

	// Connection remaining in StateNew must be closed immediately on Shutdown.
	newSrvSide, newCliSide := net.Pipe()
	t.Cleanup(func() {
		_ = newSrvSide.Close()
		_ = newCliSide.Close()
	})
	require.NoError(t, newCliSide.SetReadDeadline(time.Now().Add(time.Second)))
	srv.ConnState(newSrvSide, http.StateNew)

	// Connection promoted to StateActive must NOT be closed by RegisterOnShutdown.
	actSrvSide, actCliSide := net.Pipe()
	t.Cleanup(func() {
		_ = actSrvSide.Close()
		_ = actCliSide.Close()
	})
	require.NoError(t, actCliSide.SetReadDeadline(time.Now().Add(time.Second)))
	srv.ConnState(actSrvSide, http.StateNew)
	srv.ConnState(actSrvSide, http.StateActive)

	require.NoError(t, srv.Shutdown(context.Background()))

	var buf [1]byte
	_, err := newCliSide.Read(buf[:])
	require.Error(t, err, "StateNew connection must be closed on Shutdown")

	// StateActive peer should still be open (write/read succeeds).
	writeDone := make(chan error, 1)
	go func() {
		_, wErr := actSrvSide.Write([]byte("ok"))
		writeDone <- wErr
	}()
	got := make([]byte, 2)
	_, err = io.ReadFull(actCliSide, got)
	require.NoError(t, err)
	assert.Equal(t, "ok", string(got))
	require.NoError(t, <-writeDone)

	// Any StateNew connection arriving after Shutdown started must be closed immediately.
	lateSrvSide, lateCliSide := net.Pipe()
	t.Cleanup(func() {
		_ = lateSrvSide.Close()
		_ = lateCliSide.Close()
	})
	require.NoError(t, lateCliSide.SetReadDeadline(time.Now().Add(time.Second)))
	srv.ConnState(lateSrvSide, http.StateNew)
	_, err = lateCliSide.Read(buf[:])
	require.Error(t, err, "late StateNew connection after Shutdown must be closed immediately")
}

func TestLoopbackHTTPStartupHealthTokenAndShutdown(t *testing.T) {
	t.Parallel()

	t.Run("disabled by default removes stale http.token and omits health fields", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		staleToken := config.HTTPTokenPath(runtimeDir)
		require.NoError(t, os.WriteFile(staleToken, []byte("stale-token\n"), 0o600))
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		sockPath, d, _, _ := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		assert.Empty(t, d.HTTPListenAddr())
		_, statErr := os.Stat(staleToken)
		assert.True(t, os.IsNotExist(statErr), "stale http.token must be removed when HTTP listener is disabled")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		health, err := NewClient(sockPath).Health(ctx)
		require.NoError(t, err)
		assert.Empty(t, health.HTTPListenAddr)
		assert.Empty(t, health.HTTPTokenPath)
	})

	t.Run("enabled loopback listener writes 0600 token, exposes non-secret health, enforces security, removes token on shutdown", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		var logBuf lockedBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

		sockPath, d, cancelDaemon, errCh := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			ListenAddr: "127.0.0.1:0",
			Version:    "1.5.0",
			Logger:     logger,
		})

		boundAddr := d.HTTPListenAddr()
		require.NotEmpty(t, boundAddr)
		tokenPath := config.HTTPTokenPath(runtimeDir)
		token := readHTTPTokenFile(t, tokenPath)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		health, err := NewClient(sockPath).Health(ctx)
		require.NoError(t, err)
		assert.Equal(t, boundAddr, health.HTTPListenAddr)
		assert.Equal(t, tokenPath, health.HTTPTokenPath)

		// Verify startup logs contain addr + token path and NEVER leak the token value.
		// The daemon answers before it writes this line.
		require.Eventually(t, func() bool {
			return strings.Contains(logBuf.String(), "daemon listening")
		}, 10*time.Second, 5*time.Millisecond)
		logs := logBuf.String()
		assert.Contains(t, logs, boundAddr)
		assert.Contains(t, logs, tokenPath)
		assert.NotContains(t, logs, token)

		// Verify live TCP security rejections using an isolated Transport so parallel tests
		// never share http.DefaultTransport idle/speculative connections.
		plainTr := &http.Transport{}
		plainClient := &http.Client{
			Timeout:   3 * time.Second,
			Transport: plainTr,
		}
		t.Cleanup(plainTr.CloseIdleConnections)

		baseURL := "http://" + boundAddr

		// Missing Bearer -> 401 + WWW-Authenticate.
		reqNoAuth, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/mcp", http.NoBody)
		require.NoError(t, err)
		respNoAuth, err := plainClient.Do(reqNoAuth)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, respNoAuth.Body)
		_ = respNoAuth.Body.Close()
		assert.Equal(t, http.StatusUnauthorized, respNoAuth.StatusCode)
		assert.Equal(t, httpWWWAuthenticateVal, respNoAuth.Header.Get("WWW-Authenticate"))

		// Non-loopback Host -> 403.
		reqBadHost, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/mcp", http.NoBody)
		require.NoError(t, err)
		reqBadHost.Host = "evil.example:8765"
		reqBadHost.Header.Set("Authorization", "Bearer "+token)
		respBadHost, err := plainClient.Do(reqBadHost)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, respBadHost.Body)
		_ = respBadHost.Body.Close()
		assert.Equal(t, http.StatusForbidden, respBadHost.StatusCode)

		// Non-loopback Origin -> 403.
		reqBadOrigin, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/mcp", http.NoBody)
		require.NoError(t, err)
		reqBadOrigin.Header.Set("Authorization", "Bearer "+token)
		reqBadOrigin.Header.Set("Origin", "https://evil.example")
		respBadOrigin, err := plainClient.Do(reqBadOrigin)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, respBadOrigin.Body)
		_ = respBadOrigin.Body.Close()
		assert.Equal(t, http.StatusForbidden, respBadOrigin.StatusCode)

		// /v1/health on TCP with valid Bearer -> 404.
		reqAdmin, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/health", http.NoBody)
		require.NoError(t, err)
		reqAdmin.Header.Set("Authorization", "Bearer "+token)
		respAdmin, err := plainClient.Do(reqAdmin)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, respAdmin.Body)
		_ = respAdmin.Body.Close()
		assert.Equal(t, http.StatusNotFound, respAdmin.StatusCode)

		// Clean shutdown deletes http.token and api.sock.
		cancelDaemon()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for daemon shutdown")
		}

		_, tokStatErr := os.Stat(tokenPath)
		assert.True(t, os.IsNotExist(tokStatErr), "http.token must be removed on clean shutdown")
		_, sockStatErr := os.Stat(sockPath)
		assert.True(t, os.IsNotExist(sockStatErr), "api.sock must be removed on clean shutdown")
	})

	t.Run("shutdown closes StateNew pre-opened TCP connection immediately without 5s stall", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())

		sockPath, d, cancelDaemon, errCh := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			ListenAddr: "127.0.0.1:0",
			Version:    "1.5.0",
		})
		boundAddr := d.HTTPListenAddr()
		require.NotEmpty(t, boundAddr)
		tokenPath := config.HTTPTokenPath(runtimeDir)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Open a raw TCP connection and send 0 bytes so net/http holds it in StateNew.
		var dialer net.Dialer
		rawConn, err := dialer.DialContext(ctx, "tcp", boundAddr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = rawConn.Close() })

		// Round-trip a quick UDS health check so the TCP Accept + StateNew transition has settled.
		_, err = NewClient(sockPath).Health(ctx)
		require.NoError(t, err)

		cancelDaemon()
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(2 * time.Second):
			t.Fatal("daemon shutdown stalled on StateNew pre-opened TCP connection")
		}

		require.NoError(t, rawConn.SetReadDeadline(time.Now().Add(time.Second)))
		var b [1]byte
		_, readErr := rawConn.Read(b[:])
		require.Error(t, readErr, "StateNew TCP connection must be closed on shutdown")

		_, tokErr := os.Stat(tokenPath)
		assert.True(t, os.IsNotExist(tokErr), "http.token must be removed on shutdown")
		_, sockErr := os.Stat(sockPath)
		assert.True(t, os.IsNotExist(sockErr), "api.sock must be removed on shutdown")
	})

	t.Run("config daemon.listen binds TCP and ListenAddrOverride disables it", func(t *testing.T) {
		t.Parallel()
		runtimeDir1 := shortTempDir(t)
		cfg := config.Default()
		cfg.Daemon.Listen = "127.0.0.1:0"
		cfgPath1 := writeTestConfig(t, runtimeDir1, cfg)

		_, d1, _, _ := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir1,
			ConfigPath: cfgPath1,
			Version:    "1.0.0",
		})
		assert.NotEmpty(t, d1.HTTPListenAddr())

		runtimeDir2 := shortTempDir(t)
		cfgPath2 := writeTestConfig(t, runtimeDir2, cfg)
		_, d2, _, _ := startTestDaemonFull(t, Options{
			RuntimeDir:         runtimeDir2,
			ConfigPath:         cfgPath2,
			ListenAddr:         "",
			ListenAddrOverride: true,
			Version:            "1.0.0",
		})
		assert.Empty(t, d2.HTTPListenAddr())
	})

	t.Run("ipv6 loopback listener works when supported", func(t *testing.T) {
		t.Parallel()
		var lc net.ListenConfig
		probe, probeErr := lc.Listen(context.Background(), "tcp6", "[::1]:0")
		if probeErr != nil {
			t.Skipf("IPv6 loopback unavailable: %v", probeErr)
		}
		_ = probe.Close()

		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		_, d, _, _ := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			ListenAddr: "[::1]:0",
			Version:    "1.0.0",
		})

		addr := d.HTTPListenAddr()
		require.True(t, strings.HasPrefix(addr, "[::1]:"), "expected IPv6 loopback addr, got %q", addr)
		token := readHTTPTokenFile(t, config.HTTPTokenPath(runtimeDir))

		sess := connectLoopbackMCPClient(t, "http://"+addr+"/mcp", token, nil, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		tools, err := sess.ListTools(ctx, nil)
		require.NoError(t, err)
		assert.Len(t, tools.Tools, 4)
	})

	t.Run("occupied loopback TCP port aborts Run cleanly and removes api.sock and stale http.token", func(t *testing.T) {
		t.Parallel()
		var lc net.ListenConfig
		busyLn, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = busyLn.Close() })

		runtimeDir := shortTempDir(t)
		staleToken := config.HTTPTokenPath(runtimeDir)
		require.NoError(t, os.WriteFile(staleToken, []byte("stale-prior-token\n"), 0o600))
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		d, err := New(Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			ListenAddr: busyLn.Addr().String(),
			Version:    "1.0.0",
		})
		require.NoError(t, err)

		runErr := d.Run(context.Background())
		require.Error(t, runErr)
		_, sockErr := os.Stat(config.SocketPath(runtimeDir))
		assert.True(t, os.IsNotExist(sockErr), "api.sock must be cleaned up when TCP bind fails")
		_, tokErr := os.Stat(staleToken)
		assert.True(t, os.IsNotExist(tokErr), "stale http.token must be removed when TCP bind fails")
	})
}

func TestLoopbackHTTPMetaModeFunctional(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	callCounter := filepath.Join(runtimeDir, "calls.log")
	startedFile := filepath.Join(runtimeDir, "http-cancel-started")
	canceledFile := filepath.Join(runtimeDir, "http-cancel-done")

	cfg := config.Default()
	cfg.Policy.DefaultDestructive = config.PolicyAsk
	cfg.Policy.Servers = map[string]config.ServerPolicy{
		"denied": {DefaultDestructive: config.PolicyDeny},
	}
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta", "--call-counter", callCounter)
	cfg.Servers["denied"] = mockUpstreamConfig(config.ScopeShared, "meta")
	cfg.Servers["prog"] = mockUpstreamConfig(
		config.ScopeSession, "progress",
		"--started-file", startedFile,
		"--canceled-file", canceledFile,
	)
	opsSrv := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "ops-http")
	opsSrv.Profiles = []string{"ops"}
	cfg.Servers["ops_srv"] = opsSrv
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	repoDir := createTestGitRepo(t, "http-meta-repo")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_srv": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "repo-http-meta"),
	})
	trustRepoConfig(t, trustPath, repoCfgPath)

	_, d, _, _ := startTestDaemonFull(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		TrustPath:  trustPath,
		ListenAddr: "127.0.0.1:0",
		Version:    "2.0.0",
	})

	endpoint := "http://" + d.HTTPListenAddr() + "/mcp"
	token := readHTTPTokenFile(t, config.HTTPTokenPath(runtimeDir))

	var (
		progMu   sync.Mutex
		progress []*mcp.ProgressNotificationParams
		allowAsk atomic.Bool
	)
	allowAsk.Store(true)
	sess := connectLoopbackMCPClient(t, endpoint, token, nil, &mcp.ClientOptions{
		ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			if allowAsk.Load() {
				return &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}}, nil
			}
			return &mcp.ElicitResult{Action: "decline"}, nil
		},
		ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
			progMu.Lock()
			cp := *req.Params
			progress = append(progress, &cp)
			progMu.Unlock()
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	// Default mode on /mcp is meta: exact 4 static tools and ListChanged == false.
	initRes := sess.InitializeResult()
	require.NotNil(t, initRes)
	require.NotNil(t, initRes.Capabilities)
	require.NotNil(t, initRes.Capabilities.Tools)
	assert.False(t, initRes.Capabilities.Tools.ListChanged)

	listRes, err := sess.ListTools(ctx, nil)
	require.NoError(t, err)
	require.Len(t, listRes.Tools, 4)
	names := make([]string, 0, len(listRes.Tools))
	for _, tool := range listRes.Tools {
		names = append(names, tool.Name)
	}
	assert.ElementsMatch(t, []string{metaToolDiscover, metaToolCallRead, metaToolCallWrite, metaToolCallDestructive}, names)

	// discover_tools + call_read + call_write.
	discRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolDiscover,
		Arguments: map[string]any{"server": "srv", "query": "items"},
	})
	require.NoError(t, err)
	assert.False(t, discRes.IsError)
	var disc catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractResultText(t, discRes)), &disc))
	require.NotEmpty(t, disc.Matches)
	assert.Equal(t, "srv__get_items", disc.Matches[0].ID)

	readRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "srv__get_items", "args": map[string]any{"count": 2}},
	})
	require.NoError(t, err)
	assert.False(t, readRes.IsError)
	assert.Contains(t, extractResultText(t, readRes), "item-2")

	writeRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallWrite,
		Arguments: map[string]any{
			"id":   "srv__create_record",
			"args": map[string]any{"content": "ok"},
		},
	})
	require.NoError(t, err)
	assert.False(t, writeRes.IsError)

	// Denied destructive tool is blocked without executing upstream.
	denyRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallDestructive,
		Arguments: map[string]any{
			"id":   "denied__delete_record",
			"args": map[string]any{"target": "nope"},
		},
	})
	require.NoError(t, err)
	assert.True(t, denyRes.IsError)
	assert.Contains(t, extractResultText(t, denyRes), "denied by policy")

	// Ask-policy destructive tool succeeds on elicitation accept and blocks on decline.
	askApproveRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallDestructive,
		Arguments: map[string]any{
			"id":   "srv__delete_record",
			"args": map[string]any{"target": "approved-item"},
		},
	})
	require.NoError(t, err)
	assert.False(t, askApproveRes.IsError)
	assert.Equal(t, "deleted:approved-item", extractResultText(t, askApproveRes))

	allowAsk.Store(false)
	askDeclineRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallDestructive,
		Arguments: map[string]any{
			"id":   "srv__delete_record",
			"args": map[string]any{"target": "declined-item"},
		},
	})
	require.NoError(t, err)
	assert.True(t, askDeclineRes.IsError)
	assert.Contains(t, extractResultText(t, askDeclineRes), "decline")

	// Progress notifications forward over Streamable HTTP.
	progParams := &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"id":   "prog__emit_progress",
			"args": map[string]any{"steps": 3},
		},
	}
	progParams.SetProgressToken("http-prog-1")
	progRes, err := sess.CallTool(ctx, progParams)
	require.NoError(t, err)
	assert.False(t, progRes.IsError)

	require.Eventually(t, func() bool {
		progMu.Lock()
		defer progMu.Unlock()
		return len(progress) == 3
	}, 2*time.Second, 15*time.Millisecond)

	// Cancellation propagates to upstream over Streamable HTTP.
	callCtx, cancelCall := context.WithCancel(ctx)
	cancelErrCh := make(chan error, 1)
	go func() {
		_, callErr := sess.CallTool(callCtx, &mcp.CallToolParams{
			Name:      metaToolCallRead,
			Arguments: map[string]any{"id": "prog__wait_cancel"},
		})
		cancelErrCh <- callErr
	}()
	waitForFile(t, startedFile)
	cancelCall()
	select {
	case callErr := <-cancelErrCh:
		require.Error(t, callErr)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for canceled Streamable HTTP call")
	}
	waitForFile(t, canceledFile)

	// Query params ?profile= and ?cwd= override X-Hub-Profile and X-Hub-Cwd headers.
	sessScoped := connectLoopbackMCPClient(
		t,
		endpoint+"?profile=ops&cwd="+url.QueryEscape(repoDir),
		token,
		map[string]string{
			HeaderProfile: "wrong-profile",
			HeaderCwd:     "/nonexistent",
		},
		nil,
	)
	opsRes, err := sessScoped.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "ops_srv__valid_tool"},
	})
	require.NoError(t, err)
	assert.False(t, opsRes.IsError)
	assert.Equal(t, "ops-http", decodeRichPayload(t, opsRes).Tag)

	repoRes, err := sessScoped.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "repo_srv__valid_tool"},
	})
	require.NoError(t, err)
	assert.False(t, repoRes.IsError)
	assert.Equal(t, "repo-http-meta", decodeRichPayload(t, repoRes).Tag)
}

func TestLoopbackHTTPPassthroughAndSessionCleanup(t *testing.T) {
	t.Parallel()

	t.Run("query and header passthrough modes, profile/cwd, and DELETE /mcp reaps session upstream", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["sess"] = mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "http-sess")
		cfg.Servers["shr"] = mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "http-shr")
		opsSrv := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "http-ops")
		opsSrv.Profiles = []string{"ops"}
		cfg.Servers["ops_srv"] = opsSrv
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "http-pt-repo")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_pt": mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "http-repo-pt"),
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		_, d, _, _ := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			TrustPath:  trustPath,
			ListenAddr: "127.0.0.1:0",
			Version:    "2.0.0",
		})
		baseEndpoint := "http://" + d.HTTPListenAddr() + "/mcp"
		token := readHTTPTokenFile(t, config.HTTPTokenPath(runtimeDir))

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		// 1. Query ?mode=passthrough&cwd=<repoDir>.
		sess1 := connectLoopbackMCPClient(t, baseEndpoint+"?mode=passthrough&cwd="+url.QueryEscape(repoDir), token, nil, nil)
		list1, err := sess1.ListTools(ctx, nil)
		require.NoError(t, err)
		var names1 []string
		for _, tool := range list1.Tools {
			names1 = append(names1, tool.Name)
		}
		assert.True(t, slices.Contains(names1, "sess__valid_tool"))
		assert.True(t, slices.Contains(names1, "shr__valid_tool"))
		assert.True(t, slices.Contains(names1, "repo_pt__valid_tool"))
		assert.False(t, slices.Contains(names1, "ops_srv__valid_tool"))

		sessPayload := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "sess__valid_tool"))
		shrPayload := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "shr__valid_tool"))
		repoPayload := decodeRichPayload(t, mustCallTool(ctx, t, sess1, "repo_pt__valid_tool"))
		assert.Equal(t, "http-sess", sessPayload.Tag)
		assert.Equal(t, "http-shr", shrPayload.Tag)
		assert.Equal(t, "http-repo-pt", repoPayload.Tag)

		// Closing client session sends DELETE /mcp; session upstreams must exit while shared stays alive.
		require.NoError(t, sess1.Close())
		waitForProcessGone(t, sessPayload.PID)
		waitForProcessGone(t, repoPayload.PID)
		require.True(t, testutil.ProcessAlive(shrPayload.PID), "shared upstream must remain running after DELETE /mcp")

		// 2. Header-driven X-Hub-Mode: passthrough + X-Hub-Profile: ops.
		sess2 := connectLoopbackMCPClient(t, baseEndpoint, token, map[string]string{
			HeaderMode:    ModePassthrough,
			HeaderProfile: "ops",
		}, nil)
		opsPayload := decodeRichPayload(t, mustCallTool(ctx, t, sess2, "ops_srv__valid_tool"))
		assert.Equal(t, "http-ops", opsPayload.Tag)
		require.NoError(t, sess2.Close())
	})

	t.Run("idle HTTPSessionTimeout closes session and reaps session upstream", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["sess"] = mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "idle-reap")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		_, d, _, _ := startTestDaemonFull(t, Options{
			RuntimeDir:         runtimeDir,
			ConfigPath:         cfgPath,
			ListenAddr:         "127.0.0.1:0",
			HTTPSessionTimeout: 150 * time.Millisecond,
			Version:            "2.0.0",
		})
		endpoint := "http://" + d.HTTPListenAddr() + "/mcp?mode=passthrough"
		token := readHTTPTokenFile(t, config.HTTPTokenPath(runtimeDir))

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Intentionally do NOT call sess.Close() — let HTTPSessionTimeout evict the idle session.
		client := mcp.NewClient(&mcp.Implementation{Name: "idle-client", Version: "1.0.0"}, nil)
		sess, err := client.Connect(ctx, &mcp.StreamableClientTransport{
			Endpoint:             endpoint,
			HTTPClient:           newLoopbackAuthHTTPClient(t, token, nil),
			DisableStandaloneSSE: true,
		}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = sess.Close() })

		payload := decodeRichPayload(t, mustCallTool(ctx, t, sess, "sess__valid_tool"))
		waitForProcessGone(t, payload.PID)
	})

	t.Run("daemon shutdown unblocks hanging standalone SSE GET /mcp and reaps all subprocesses", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["sess"] = mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "shutdown-sse")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		sockPath, d, cancelDaemon, errCh := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			ListenAddr: "127.0.0.1:0",
			Version:    "2.0.0",
			PoolOpts:   pool.Options{TerminateDuration: 300 * time.Millisecond},
		})
		baseEndpoint := "http://" + d.HTTPListenAddr() + "/mcp"
		tokenPath := config.HTTPTokenPath(runtimeDir)
		token := readHTTPTokenFile(t, tokenPath)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Disable the transport's automatic standalone GET stream so our explicit GET /mcp
		// below exclusively holds the session's standalone SSE stream without 409 Conflict.
		client := mcp.NewClient(&mcp.Implementation{Name: "sse-shutdown-client", Version: "1.0.0"}, nil)
		sess, err := client.Connect(ctx, &mcp.StreamableClientTransport{
			Endpoint:             baseEndpoint + "?mode=passthrough",
			HTTPClient:           newLoopbackAuthHTTPClient(t, token, nil),
			DisableStandaloneSSE: true,
		}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = sess.Close() })
		payload := decodeRichPayload(t, mustCallTool(ctx, t, sess, "sess__valid_tool"))
		sessionID := sess.ID()
		require.NotEmpty(t, sessionID)

		// Open a hanging standalone SSE GET /mcp stream bound to this session.
		sseClient := &http.Client{}
		t.Cleanup(sseClient.CloseIdleConnections)
		sseReq, err := http.NewRequestWithContext(ctx, http.MethodGet, baseEndpoint, http.NoBody)
		require.NoError(t, err)
		sseReq.Header.Set("Authorization", "Bearer "+token)
		sseReq.Header.Set("Accept", "text/event-stream")
		sseReq.Header.Set("Mcp-Session-Id", sessionID)
		sseReq.Header.Set("MCP-Protocol-Version", "2025-11-25")

		sseResp, err := sseClient.Do(sseReq)
		require.NoError(t, err)
		defer func() { _ = sseResp.Body.Close() }()
		assert.Equal(t, http.StatusOK, sseResp.StatusCode)
		assert.Contains(t, sseResp.Header.Get("Content-Type"), "text/event-stream")

		sseDone := make(chan struct{})
		go func() {
			defer close(sseDone)
			_, _ = io.Copy(io.Discard, sseResp.Body)
		}()

		// Trigger graceful daemon shutdown while both MCP session and standalone SSE stream are open.
		cancelDaemon()

		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(4 * time.Second):
			t.Fatal("daemon shutdown hung on open standalone SSE GET /mcp stream")
		}

		select {
		case <-sseDone:
		case <-time.After(2 * time.Second):
			t.Fatal("standalone SSE stream did not close on daemon shutdown")
		}

		waitForProcessGone(t, payload.PID)
		_, tokErr := os.Stat(tokenPath)
		assert.True(t, os.IsNotExist(tokErr), "http.token must be removed on shutdown")
		_, sockErr := os.Stat(sockPath)
		assert.True(t, os.IsNotExist(sockErr), "api.sock must be removed on shutdown")
	})
}

type panicOnHeaderResponseWriter struct{}

func (*panicOnHeaderResponseWriter) Header() http.Header {
	panic("injected response writer panic")
}

func (*panicOnHeaderResponseWriter) Write(p []byte) (int, error) {
	return len(p), nil
}

func (*panicOnHeaderResponseWriter) WriteHeader(int) {}

func TestIsDiscoverProbeRequest(t *testing.T) {
	t.Parallel()

	oversizedBody := `{"jsonrpc":"2.0","id":1,"method":"server/discover","pad":"` + strings.Repeat("a", maxProbeBodyPeekBytes+128) + `"}`

	tests := []struct {
		name      string
		method    string
		sessionID string
		protoVer  string
		mcpMethod string
		body      string
		wantProbe bool
	}{
		{
			name:      "POST with 2026-07-28 and MCP-Method server/discover is probe",
			method:    http.MethodPost,
			protoVer:  httpMCPProbeVersion,
			mcpMethod: httpMCPDiscoverMethod,
			body:      `{"jsonrpc":"2.0","id":1,"method":"server/discover"}`,
			wantProbe: true,
		},
		{
			name:      "POST with 2026-07-28 and body method server/discover without MCP-Method is probe",
			method:    http.MethodPost,
			protoVer:  httpMCPProbeVersion,
			body:      `{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{}}`,
			wantProbe: true,
		},
		{
			name:      "POST with 2026-07-28 and MCP-Method initialize is not probe",
			method:    http.MethodPost,
			protoVer:  httpMCPProbeVersion,
			mcpMethod: "initialize",
			body:      `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
			wantProbe: false,
		},
		{
			name:      "POST with 2026-07-28 and body method initialize without MCP-Method is not probe",
			method:    http.MethodPost,
			protoVer:  httpMCPProbeVersion,
			body:      `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
			wantProbe: false,
		},
		{
			name:      "POST with existing Mcp-Session-Id is not probe",
			method:    http.MethodPost,
			sessionID: "http-existing",
			protoVer:  httpMCPProbeVersion,
			mcpMethod: httpMCPDiscoverMethod,
			body:      `{"jsonrpc":"2.0","id":1,"method":"server/discover"}`,
			wantProbe: false,
		},
		{
			name:      "GET request is not probe",
			method:    http.MethodGet,
			protoVer:  httpMCPProbeVersion,
			mcpMethod: httpMCPDiscoverMethod,
			wantProbe: false,
		},
		{
			name:      "legacy protocol version is not probe",
			method:    http.MethodPost,
			protoVer:  "2025-11-25",
			mcpMethod: httpMCPDiscoverMethod,
			body:      `{"jsonrpc":"2.0","id":1,"method":"server/discover"}`,
			wantProbe: false,
		},
		{
			name:      "malformed JSON body is not probe and body stays intact",
			method:    http.MethodPost,
			protoVer:  httpMCPProbeVersion,
			body:      `{not-json`,
			wantProbe: false,
		},
		{
			name:      "oversized body over 64 KiB is not probe and full body stays intact",
			method:    http.MethodPost,
			protoVer:  httpMCPProbeVersion,
			body:      oversizedBody,
			wantProbe: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(
				context.Background(),
				tc.method,
				"http://127.0.0.1:8765/mcp?mode=passthrough",
				strings.NewReader(tc.body),
			)
			if tc.sessionID != "" {
				req.Header.Set("Mcp-Session-Id", tc.sessionID)
			}
			if tc.protoVer != "" {
				req.Header.Set("MCP-Protocol-Version", tc.protoVer)
			}
			if tc.mcpMethod != "" {
				req.Header.Set("MCP-Method", tc.mcpMethod)
			}

			got := isDiscoverProbeRequest(req)
			assert.Equal(t, tc.wantProbe, got)

			preserved, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			assert.Equal(t, tc.body, string(preserved), "req.Body must be fully restored after peeking")
		})
	}
}

func TestShutdownCancelMiddlewareAndConcurrentClose(t *testing.T) {
	t.Parallel()

	t.Run("meta server cancels blocking tool call and unblocks ServerSession.Close", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		startedFile := filepath.Join(runtimeDir, "inmem-meta-started")
		canceledFile := filepath.Join(runtimeDir, "inmem-meta-canceled")

		cfg := config.Default()
		cfg.Servers["prog"] = mockUpstreamConfig(
			config.ScopeSession, "progress",
			"--started-file", startedFile,
			"--canceled-file", canceledFile,
		)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})

		srv := d.buildMetaMCPServer("http-inmem-meta", passthroughParams{}, func() string { return "http-inmem-meta" })
		ct, st := mcp.NewInMemoryTransports()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		ss, err := srv.Connect(ctx, st, nil)
		require.NoError(t, err)
		require.True(t, d.registerHTTPSession("http-inmem-meta", ss))
		go func() {
			defer d.sessionWG.Done()
			_ = ss.Wait()
			d.unregisterHTTPSession("http-inmem-meta", ss)
			d.releaseSessionUpstreams("http-inmem-meta")
		}()

		cl := mcp.NewClient(&mcp.Implementation{Name: "inmem-client", Version: "1.0"}, nil)
		cs, err := cl.Connect(ctx, ct, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })

		callDone := make(chan error, 1)
		go func() {
			_, callErr := cs.CallTool(ctx, &mcp.CallToolParams{
				Name:      metaToolCallRead,
				Arguments: map[string]any{"id": "prog__wait_cancel"},
			})
			callDone <- callErr
		}()

		waitForFile(t, startedFile)

		closeDone := make(chan struct{})
		go func() {
			defer close(closeDone)
			d.sessionCancel()
			d.closeActiveHTTPSessions()
			d.sessionWG.Wait()
		}()

		select {
		case <-closeDone:
		case <-time.After(3 * time.Second):
			t.Fatal("closeActiveHTTPSessions deadlocked on in-flight meta tool call")
		}
		waitForFile(t, canceledFile)
		select {
		case callErr := <-callDone:
			require.Error(t, callErr)
		case <-time.After(2 * time.Second):
			t.Fatal("client CallTool did not unblock after session close")
		}
	})

	t.Run("meta server cancels pending ask elicitation when client hangs without answering", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Policy.DefaultDestructive = config.PolicyAsk
		cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})

		srv := d.buildMetaMCPServer("http-inmem-elicit", passthroughParams{}, func() string { return "http-inmem-elicit" })
		ct, st := mcp.NewInMemoryTransports()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		ss, err := srv.Connect(ctx, st, nil)
		require.NoError(t, err)
		require.True(t, d.registerHTTPSession("http-inmem-elicit", ss))
		go func() {
			defer d.sessionWG.Done()
			_ = ss.Wait()
			d.unregisterHTTPSession("http-inmem-elicit", ss)
			d.releaseSessionUpstreams("http-inmem-elicit")
		}()

		elicitStarted := make(chan struct{})
		elicitRelease := make(chan struct{})
		var elicitOnce sync.Once
		var releaseOnce sync.Once
		releaseElicit := func() { releaseOnce.Do(func() { close(elicitRelease) }) }

		cl := mcp.NewClient(&mcp.Implementation{Name: "hung-elicit-client", Version: "1.0"}, &mcp.ClientOptions{
			ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
				elicitOnce.Do(func() { close(elicitStarted) })
				<-elicitRelease
				return &mcp.ElicitResult{Action: "decline"}, nil
			},
		})
		// Legacy 2025-11-25 exercises serverMultiRoundTripMiddleware -> ss.Elicit(callCtx, ...).
		cs, err := cl.Connect(ctx, ct, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })
		t.Cleanup(releaseElicit)

		callDone := make(chan error, 1)
		go func() {
			_, callErr := cs.CallTool(ctx, &mcp.CallToolParams{
				Name: metaToolCallDestructive,
				Arguments: map[string]any{
					"id":   "srv__delete_record",
					"args": map[string]any{"target": "hang-inmem"},
				},
			})
			callDone <- callErr
		}()

		select {
		case <-elicitStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for server-initiated elicitation request")
		}

		// Client ElicitationHandler is still hung on elicitRelease; shutdown must unblock immediately.
		closeDone := make(chan struct{})
		go func() {
			defer close(closeDone)
			d.sessionCancel()
			d.closeActiveHTTPSessions()
			d.sessionWG.Wait()
		}()

		select {
		case <-closeDone:
		case <-time.After(3 * time.Second):
			t.Fatal("closeActiveHTTPSessions deadlocked on pending ask elicitation")
		}

		releaseElicit()
		select {
		case callErr := <-callDone:
			require.Error(t, callErr)
		case <-time.After(2 * time.Second):
			t.Fatal("client CallTool did not unblock after session close")
		}
	})

	t.Run("passthrough server cancels blocking tool call and shutdownCtx pre-cancel rejects new calls", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		startedFile := filepath.Join(runtimeDir, "inmem-pt-started")
		canceledFile := filepath.Join(runtimeDir, "inmem-pt-canceled")

		cfg := config.Default()
		cfg.Servers["prog"] = mockUpstreamConfig(
			config.ScopeSession, "progress",
			"--started-file", startedFile,
			"--canceled-file", canceledFile,
		)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		view := d.resolveEffectiveView("")
		upstreams := d.acquireSessionUpstreams(ctx, "http-inmem-pt", view, passthroughParams{})
		require.Len(t, upstreams, 1)
		srv, toolCount := d.buildPassthroughMCPServer(upstreams, func() string { return "http-inmem-pt" })
		require.Positive(t, toolCount)

		ct, st := mcp.NewInMemoryTransports()
		ss, err := srv.Connect(ctx, st, nil)
		require.NoError(t, err)
		require.True(t, d.registerHTTPSession("http-inmem-pt", ss))
		go func() {
			defer d.sessionWG.Done()
			_ = ss.Wait()
			d.unregisterHTTPSession("http-inmem-pt", ss)
			d.releaseSessionUpstreams("http-inmem-pt")
		}()

		cl := mcp.NewClient(&mcp.Implementation{Name: "inmem-pt-client", Version: "1.0"}, nil)
		cs, err := cl.Connect(ctx, ct, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })

		callDone := make(chan error, 1)
		go func() {
			_, callErr := cs.CallTool(ctx, &mcp.CallToolParams{Name: "prog__wait_cancel"})
			callDone <- callErr
		}()

		waitForFile(t, startedFile)

		closeDone := make(chan struct{})
		go func() {
			defer close(closeDone)
			d.sessionCancel()
			d.closeActiveHTTPSessions()
			d.sessionWG.Wait()
		}()
		select {
		case <-closeDone:
		case <-time.After(3 * time.Second):
			t.Fatal("closeActiveHTTPSessions deadlocked on in-flight passthrough tool call")
		}
		waitForFile(t, canceledFile)
		require.Error(t, <-callDone)

		// Pre-canceled shutdownCtx immediately rejects incoming requests in middleware.
		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		srv2 := mcp.NewServer(&mcp.Implementation{Name: "pre-canceled", Version: "1.0"}, nil)
		addShutdownCancelMiddleware(canceledCtx, srv2)
		var handlerRan atomic.Bool
		srv2.AddTool(&mcp.Tool{Name: "noop", InputSchema: map[string]any{"type": "object"}},
			func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				handlerRan.Store(true)
				return &mcp.CallToolResult{}, nil
			},
		)
		ct2, st2 := mcp.NewInMemoryTransports()
		ss2, err := srv2.Connect(ctx, st2, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ss2.Close() })
		cl2 := mcp.NewClient(&mcp.Implementation{Name: "pre-canceled-client", Version: "1.0"}, nil)
		_, err = cl2.Connect(ctx, ct2, nil)
		require.Error(t, err)
		assert.False(t, handlerRan.Load())
	})

	t.Run("closeHTTPSessionsConcurrently bounds wait when a misbehaving handler stalls", func(t *testing.T) {
		t.Parallel()
		handlerStarted := make(chan struct{})
		releaseHandler := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseHandler) }) }

		// Intentionally omit addShutdownCancelMiddleware to simulate a stalled handler.
		stalledSrv := mcp.NewServer(&mcp.Implementation{Name: "stalled", Version: "1.0"}, nil)
		stalledSrv.AddTool(&mcp.Tool{Name: "stall", InputSchema: map[string]any{"type": "object"}},
			func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				close(handlerStarted)
				<-releaseHandler
				return &mcp.CallToolResult{}, nil
			},
		)

		ct, st := mcp.NewInMemoryTransports()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ss, err := stalledSrv.Connect(ctx, st, nil)
		require.NoError(t, err)
		cl := mcp.NewClient(&mcp.Implementation{Name: "stall-client", Version: "1.0"}, nil)
		cs, err := cl.Connect(ctx, ct, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })
		t.Cleanup(release)

		callDone := make(chan struct{})
		go func() {
			defer close(callDone)
			_, _ = cs.CallTool(ctx, &mcp.CallToolParams{Name: "stall"})
		}()
		<-handlerStarted

		var logBuf lockedBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		start := time.Now()
		completed := closeHTTPSessionsConcurrently([]*mcp.ServerSession{ss}, 80*time.Millisecond, logger)
		elapsed := time.Since(start)

		assert.False(t, completed, "expected bounded timeout when handler stalls")
		assert.Less(t, elapsed, time.Second, "bounded close must not hang past timeout")
		assert.Contains(t, logBuf.String(), "timed out waiting for active HTTP MCP sessions to close")
		assert.Contains(t, logBuf.String(), "daemon.closeHTTPSessionsConcurrently")

		// Release the stalled handler so background goroutines exit cleanly.
		release()
		<-callDone
		_ = ss.Wait()
	})
}

func TestLoopbackHTTPShutdownWithInFlightRequests(t *testing.T) {
	t.Parallel()

	t.Run("daemon shutdown unblocks blocking in-flight wait_cancel tool call over Streamable HTTP", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		startedFile := filepath.Join(runtimeDir, "shutdown-inflight-started")
		canceledFile := filepath.Join(runtimeDir, "shutdown-inflight-canceled")

		cfg := config.Default()
		cfg.Servers["prog"] = mockUpstreamConfig(
			config.ScopeSession, "progress",
			"--started-file", startedFile,
			"--canceled-file", canceledFile,
		)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		sockPath, d, cancelDaemon, errCh := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			ListenAddr: "127.0.0.1:0",
			Version:    "2.0.0",
			PoolOpts:   pool.Options{TerminateDuration: 300 * time.Millisecond},
		})
		endpoint := "http://" + d.HTTPListenAddr() + "/mcp"
		tokenPath := config.HTTPTokenPath(runtimeDir)
		token := readHTTPTokenFile(t, tokenPath)

		sess := connectLoopbackMCPClient(t, endpoint, token, nil, nil)
		callCtx, cancelCall := context.WithTimeout(context.Background(), 10*time.Second)
		t.Cleanup(cancelCall)

		callErrCh := make(chan error, 1)
		go func() {
			_, callErr := sess.CallTool(callCtx, &mcp.CallToolParams{
				Name:      metaToolCallRead,
				Arguments: map[string]any{"id": "prog__wait_cancel"},
			})
			callErrCh <- callErr
		}()

		waitForFile(t, startedFile)

		cancelDaemon()

		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(3 * time.Second):
			t.Fatal("daemon shutdown deadlocked on blocking in-flight Streamable HTTP tool call")
		}

		waitForFile(t, canceledFile)
		_, tokErr := os.Stat(tokenPath)
		assert.True(t, os.IsNotExist(tokErr), "http.token must be removed on shutdown")
		_, sockErr := os.Stat(sockPath)
		assert.True(t, os.IsNotExist(sockErr), "api.sock must be removed on shutdown")

		cancelCall()
		select {
		case callErr := <-callErrCh:
			require.Error(t, callErr)
		case <-time.After(2 * time.Second):
			t.Fatal("in-flight client CallTool did not return after daemon shutdown")
		}
	})

	t.Run("daemon shutdown unblocks pending ask elicitation over Streamable HTTP without deadlock", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Policy.DefaultDestructive = config.PolicyAsk
		cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		sockPath, d, cancelDaemon, errCh := startTestDaemonFull(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			ListenAddr: "127.0.0.1:0",
			Version:    "2.0.0",
			PoolOpts:   pool.Options{TerminateDuration: 300 * time.Millisecond},
		})
		endpoint := "http://" + d.HTTPListenAddr() + "/mcp"
		tokenPath := config.HTTPTokenPath(runtimeDir)
		token := readHTTPTokenFile(t, tokenPath)

		elicitStarted := make(chan struct{})
		elicitRelease := make(chan struct{})
		var elicitOnce sync.Once
		var releaseOnce sync.Once
		releaseElicit := func() { releaseOnce.Do(func() { close(elicitRelease) }) }

		sess := connectLoopbackMCPClient(t, endpoint, token, nil, &mcp.ClientOptions{
			ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
				elicitOnce.Do(func() { close(elicitStarted) })
				// Intentionally hang without answering to verify server-side shutdown unblocks.
				<-elicitRelease
				return &mcp.ElicitResult{Action: "decline"}, nil
			},
		})
		// Register after connectLoopbackMCPClient so LIFO cleanup releases handler before sess.Close().
		t.Cleanup(releaseElicit)

		callCtx, cancelCall := context.WithTimeout(context.Background(), 10*time.Second)
		t.Cleanup(cancelCall)

		callErrCh := make(chan error, 1)
		go func() {
			_, callErr := sess.CallTool(callCtx, &mcp.CallToolParams{
				Name: metaToolCallDestructive,
				Arguments: map[string]any{
					"id":   "srv__delete_record",
					"args": map[string]any{"target": "shutdown-elicit-hang"},
				},
			})
			callErrCh <- callErr
		}()

		select {
		case <-elicitStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for pending ask elicitation request over Streamable HTTP")
		}

		// Trigger daemon shutdown while client hangs without answering elicitation.
		cancelDaemon()

		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(3 * time.Second):
			t.Fatal("daemon shutdown deadlocked on pending Streamable HTTP ask elicitation")
		}

		_, tokErr := os.Stat(tokenPath)
		assert.True(t, os.IsNotExist(tokErr), "http.token must be removed on shutdown")
		_, sockErr := os.Stat(sockPath)
		assert.True(t, os.IsNotExist(sockErr), "api.sock must be removed on shutdown")

		releaseElicit()
		cancelCall()
		select {
		case callErr := <-callErrCh:
			require.Error(t, callErr)
		case <-time.After(2 * time.Second):
			t.Fatal("pending elicitation client CallTool did not return after daemon shutdown")
		}
	})
}
