package pool

import (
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
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func newTestHTTPMCPServer(callCount *atomic.Int32) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{Name: "test-http-mcp", Version: "1.0.0"}, nil)
	objSchema := map[string]any{"type": "object"}

	srv.AddTool(&mcp.Tool{
		Name:        "ping_tool",
		Description: "returns caller args and session info",
		InputSchema: objSchema,
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if callCount != nil {
			callCount.Add(1)
		}
		out := map[string]any{
			"args": string(req.Params.Arguments),
		}
		if ip := req.Session.InitializeParams(); ip != nil {
			out["protocol_version"] = ip.ProtocolVersion
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	})
	return srv
}

func newTestHTTPServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts
}

func TestUpstreamSpecHTTPNormalizeValidateAndEqual(t *testing.T) {
	t.Run("Normalized defaults for HTTP", func(t *testing.T) {
		spec := UpstreamSpec{
			Name:      "remote",
			Transport: TransportHTTP,
			URL:       "https://mcp.example.com/v1",
		}
		norm := spec.Normalized()
		assert.Equal(t, TransportHTTP, norm.Transport)
		assert.Equal(t, ScopeShared, norm.Scope)
		assert.Equal(t, AuthNone, norm.Auth)
		assert.Equal(t, DefaultMaxInflight, norm.MaxInflight)
	})

	t.Run("Validate table", func(t *testing.T) {
		tests := []struct {
			name    string
			spec    UpstreamSpec
			wantErr error
		}{
			{
				name: "valid https default auth and scope",
				spec: UpstreamSpec{
					Name:      "https-srv",
					Transport: TransportHTTP,
					URL:       "https://mcp.example.com/mcp",
				},
			},
			{
				name: "valid loopback 127.0.0.1 http",
				spec: UpstreamSpec{
					Name:      "local-ip",
					Transport: TransportHTTP,
					URL:       "http://127.0.0.1:8080/mcp",
					Auth:      AuthNone,
					Scope:     ScopeSession,
				},
			},
			{
				name: "valid loopback localhost http bearer",
				spec: UpstreamSpec{
					Name:      "local-host",
					Transport: TransportHTTP,
					URL:       "http://localhost:9000/mcp",
					Auth:      AuthBearer,
					AuthEnv:   "MCP_TOKEN",
				},
			},
			{
				name: "valid loopback ipv6 http oauth",
				spec: UpstreamSpec{
					Name:      "local-v6",
					Transport: TransportHTTP,
					URL:       "http://[::1]:8080/mcp",
					Auth:      AuthOAuth,
					Scope:     ScopeShared,
				},
			},
			{
				name: "valid explicit stdio",
				spec: UpstreamSpec{
					Name:      "stdio-srv",
					Transport: TransportStdio,
					Command:   "echo",
				},
			},
			{
				name:    "unsupported transport",
				spec:    UpstreamSpec{Name: "bad-t", Transport: "grpc", URL: "https://example.com"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "stdio with url rejected",
				spec:    UpstreamSpec{Name: "s", Command: "echo", URL: "https://example.com"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "stdio with auth rejected",
				spec:    UpstreamSpec{Name: "s", Command: "echo", Auth: AuthNone},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "stdio with auth_env rejected",
				spec:    UpstreamSpec{Name: "s", Command: "echo", AuthEnv: "TOK"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http with command rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Command: "echo"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http with args rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Args: []string{"-v"}},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http with env rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Env: []string{"FOO"}},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http missing url",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http url with whitespace",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com/a b"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http url malformed",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://[::1"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http url missing host",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https:///mcp"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http url fragment rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com/mcp#frag"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http url non-loopback plaintext rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "http://example.com/mcp"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http url private ip plaintext rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "http://10.0.0.1:8080/mcp"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http url unsupported scheme rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "ws://localhost:8080/mcp"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http invalid scope rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Scope: "global"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http invalid auth rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Auth: "basic"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http auth none with auth_env rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Auth: AuthNone, AuthEnv: "TOK"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http auth oauth with auth_env rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Auth: AuthOAuth, AuthEnv: "TOK"},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http auth bearer missing auth_env rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Auth: AuthBearer},
				wantErr: ErrInvalidSpec,
			},
			{
				name:    "http auth bearer invalid var name rejected",
				spec:    UpstreamSpec{Name: "h", Transport: TransportHTTP, URL: "https://example.com", Auth: AuthBearer, AuthEnv: "9BAD"},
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
	})

	t.Run("secrets are redacted from validation errors", func(t *testing.T) {
		const secret = "top-secret-bearer-value-xyz"
		err := UpstreamSpec{
			Name:      "h",
			Transport: TransportHTTP,
			URL:       "https://example.com/mcp",
			Auth:      AuthBearer,
			AuthEnv:   "MY_TOKEN=" + secret,
		}.Validate()
		require.ErrorIs(t, err, ErrInvalidSpec)
		assert.Contains(t, err.Error(), "MY_TOKEN")
		assert.NotContains(t, err.Error(), secret)

		const urlPass = "super-secret-url-password"
		err = UpstreamSpec{
			Name:      "h",
			Transport: TransportHTTP,
			URL:       "https://alice:" + urlPass + "@example.com/mcp",
		}.Validate()
		require.ErrorIs(t, err, ErrInvalidSpec)
		assert.NotContains(t, err.Error(), urlPass)

		const malformedPass = "super-secret-malformed-pass"
		err = UpstreamSpec{
			Name:      "h",
			Transport: TransportHTTP,
			URL:       "https://alice:" + malformedPass + "@[::1",
		}.Validate()
		require.ErrorIs(t, err, ErrInvalidSpec)
		assert.NotContains(t, err.Error(), malformedPass)
	})

	t.Run("Equal compares HTTP fields after normalization", func(t *testing.T) {
		base := UpstreamSpec{
			Name:      "remote",
			Transport: TransportHTTP,
			URL:       "https://example.com/mcp",
		}
		expanded := UpstreamSpec{
			Name:        "remote",
			Transport:   TransportHTTP,
			URL:         "https://example.com/mcp",
			Auth:        AuthNone,
			Scope:       ScopeShared,
			MaxInflight: DefaultMaxInflight,
		}
		assert.True(t, base.Equal(expanded))

		diffURL := expanded
		diffURL.URL = "https://other.example.com/mcp"
		assert.False(t, base.Equal(diffURL))

		diffAuth := expanded
		diffAuth.Auth = AuthOAuth
		assert.False(t, base.Equal(diffAuth))

		diffAuthEnv := expanded
		diffAuthEnv.Auth = AuthBearer
		diffAuthEnv.AuthEnv = "TOK_A"
		diffAuthEnv2 := diffAuthEnv
		diffAuthEnv2.AuthEnv = "TOK_B"
		assert.False(t, diffAuthEnv.Equal(diffAuthEnv2))

		stdioSpec := UpstreamSpec{Name: "remote", Command: "echo"}
		assert.False(t, base.Equal(stdioSpec))
	})
}

func TestPoolStreamableHTTPConnectCallAndLifecycle(t *testing.T) {
	tests := []struct {
		name      string
		stateless bool
	}{
		{name: "stateful streamable HTTP", stateless: false},
		{name: "stateless streamable HTTP", stateless: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			mcpSrv := newTestHTTPMCPServer(&calls)
			handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
				return mcpSrv
			}, &mcp.StreamableHTTPOptions{Stateless: tc.stateless})
			ts := newTestHTTPServer(t, handler)

			// Caller passes an HTTPClient with a non-zero Timeout; pool must clone with Timeout=0
			// and must not mutate the caller's HTTPClient.
			callerClient := &http.Client{Timeout: 50 * time.Millisecond}
			p := newTestPool(t, Options{HTTPClient: callerClient})

			ctx := context.Background()
			spec := UpstreamSpec{
				Name:      "http-srv",
				Transport: TransportHTTP,
				URL:       ts.URL,
			}

			u1, err := p.Acquire(ctx, "sess-1", "", spec)
			require.NoError(t, err)
			u2, err := p.Acquire(ctx, "sess-2", "", spec)
			require.NoError(t, err)

			assert.Same(t, u1, u2, "HTTP upstreams default to shared scope")
			assert.Equal(t, ScopeShared, u1.Scope())
			assert.Equal(t, 50*time.Millisecond, callerClient.Timeout, "caller HTTPClient must not be mutated")
			assert.True(t, u1.Healthy())
			require.Len(t, u1.Tools(), 1)
			assert.Equal(t, "ping_tool", u1.Tools()[0].Name)

			res, err := u1.CallTool(ctx, "ping_tool", json.RawMessage(`{"hello":"http"}`))
			require.NoError(t, err)
			got := decodeTextJSON[map[string]any](t, res)
			assert.JSONEq(t, `{"hello":"http"}`, got["args"].(string))
			assert.Equal(t, int32(1), calls.Load())

			refreshed, err := u1.RefreshTools(ctx)
			require.NoError(t, err)
			assert.Len(t, refreshed, 1)

			statuses := p.Status()
			require.Len(t, statuses, 1)
			assert.Equal(t, StateRunning, statuses[0].State)
			assert.Equal(t, 1, statuses[0].ToolCount)

			require.NoError(t, p.EvictShared(ctx, "http-srv"))
			assert.False(t, u1.Healthy())
		})
	}

	t.Run("session-scoped HTTP upstream isolates per session and releases cleanly", func(t *testing.T) {
		mcpSrv := newTestHTTPMCPServer(nil)
		handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
		ts := newTestHTTPServer(t, handler)

		p := newTestPool(t, Options{})
		ctx := context.Background()
		spec := UpstreamSpec{
			Name:      "http-sess",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Scope:     ScopeSession,
		}

		u1, err := p.Acquire(ctx, "s1", "", spec)
		require.NoError(t, err)
		u2, err := p.Acquire(ctx, "s2", "", spec)
		require.NoError(t, err)
		assert.NotSame(t, u1, u2)

		require.NoError(t, p.ReleaseSession(ctx, "s1"))
		assert.False(t, u1.Healthy())
		assert.True(t, u2.Healthy())
	})
}

func TestPoolLegacySSEFallback(t *testing.T) {
	tests := []struct {
		name           string
		postRejectCode int
	}{
		{name: "POST 405 Method Not Allowed falls back to SSE", postRejectCode: http.StatusMethodNotAllowed},
		{name: "POST 400 Bad Request falls back to SSE", postRejectCode: http.StatusBadRequest},
		{name: "POST 404 Not Found falls back to SSE", postRejectCode: http.StatusNotFound},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			mcpSrv := newTestHTTPMCPServer(&calls)
			sseHandler := mcp.NewSSEHandler(func(*http.Request) *mcp.Server {
				return mcpSrv
			}, nil)

			ts := newTestHTTPServer(t, testutil.LegacySSEHandler(sseHandler, tc.postRejectCode))

			var logBuf syncBuffer
			logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
			p := newTestPool(t, Options{Logger: logger})

			spec := UpstreamSpec{
				Name:      "legacy-sse",
				Transport: TransportHTTP,
				URL:       ts.URL,
			}
			u, err := p.Acquire(context.Background(), "s1", "", spec)
			require.NoError(t, err)
			assert.True(t, u.Healthy())
			require.Len(t, u.Tools(), 1)

			res, err := u.CallTool(context.Background(), "ping_tool", json.RawMessage(`{"mode":"sse"}`))
			require.NoError(t, err)
			got := decodeTextJSON[map[string]any](t, res)
			assert.JSONEq(t, `{"mode":"sse"}`, got["args"].(string))
			assert.Equal(t, LegacyProtocolVersion, got["protocol_version"])
			assert.Equal(t, int32(1), calls.Load())
			assert.Contains(t, logBuf.String(), "func=pool.connectHTTPSession")

			require.NoError(t, u.Close())
		})
	}

	t.Run("HTTP 500 on POST does not fall back to SSE", func(t *testing.T) {
		var getHits atomic.Int32
		ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				getHits.Add(1)
			}
			http.Error(w, "boom", http.StatusInternalServerError)
		}))

		p := newTestPool(t, Options{})
		_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "err-500",
			Transport: TransportHTTP,
			URL:       ts.URL,
		})
		require.Error(t, err)
		assert.Equal(t, int32(0), getHits.Load(), "500 must never fall back to SSE GET")
	})

	t.Run("connect timeout does not fall back to SSE", func(t *testing.T) {
		var getHits atomic.Int32
		unblock := make(chan struct{})

		ts := newTestHTTPServer(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				getHits.Add(1)
			}
			select {
			case <-r.Context().Done():
			case <-unblock:
			}
		}))
		// Register after newTestHTTPServer so LIFO cleanup unblocks handlers before ts.Close waits.
		t.Cleanup(func() { close(unblock) })

		p := newTestPool(t, Options{ConnectTimeout: 120 * time.Millisecond})
		_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "timeout-http",
			Transport: TransportHTTP,
			URL:       ts.URL,
		})
		require.Error(t, err)
		assert.Equal(t, int32(0), getHits.Load())
	})
}

func TestPoolHTTPBearerAuth(t *testing.T) {
	const validToken = "bearer-valid-secret-123"
	envLookup := func(k string) (string, bool) {
		if k == "VALID_TOK" {
			return validToken, true
		}
		return "", false
	}

	t.Run("streamable HTTP with valid bearer token succeeds", func(t *testing.T) {
		mcpSrv := newTestHTTPMCPServer(nil)
		streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
		ts := newTestHTTPServer(t, testutil.RequireBearerAuth(validToken, streamHandler))

		p := newTestPool(t, Options{EnvLookup: envLookup})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "bearer-stream",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Auth:      AuthBearer,
			AuthEnv:   "VALID_TOK",
		})
		require.NoError(t, err)
		res, err := u.CallTool(context.Background(), "ping_tool", nil)
		require.NoError(t, err)
		assert.NotNil(t, res)
	})

	t.Run("legacy SSE with valid bearer token succeeds", func(t *testing.T) {
		mcpSrv := newTestHTTPMCPServer(nil)
		sseHandler := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
		ts := newTestHTTPServer(t, testutil.RequireBearerAuth(
			validToken,
			testutil.LegacySSEHandler(sseHandler, http.StatusMethodNotAllowed),
		))

		p := newTestPool(t, Options{EnvLookup: envLookup})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "bearer-sse",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Auth:      AuthBearer,
			AuthEnv:   "VALID_TOK",
		})
		require.NoError(t, err)
		res, err := u.CallTool(context.Background(), "ping_tool", nil)
		require.NoError(t, err)
		assert.NotNil(t, res)
	})

	t.Run("missing bearer env var fails before sending any HTTP request", func(t *testing.T) {
		var hits atomic.Int32
		ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			http.Error(w, "unexpected", http.StatusUnauthorized)
		}))

		p := newTestPool(t, Options{EnvLookup: envLookup})
		_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "bearer-missing",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Auth:      AuthBearer,
			AuthEnv:   "MISSING_TOK",
		})
		require.ErrorIs(t, err, auth.ErrAuthRequired)
		assert.Contains(t, err.Error(), "MISSING_TOK")
		assert.Equal(t, int32(0), hits.Load(), "missing bearer env must fail before any HTTP request")
	})
}

func TestPoolHTTPAuthShortCircuitNoDoubleHitAndNoSSEFallback(t *testing.T) {
	tests := []struct {
		name           string
		authMode       string
		statusCode     int
		wwwAuthHeader  string
		wantErr        error
		setupToken     bool
		wantMaxPostHit int32
	}{
		{
			name:           "auth=none 401 hits server once and never falls back to SSE",
			authMode:       AuthNone,
			statusCode:     http.StatusUnauthorized,
			wantErr:        auth.ErrAuthRequired,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=none 403 plain returns ErrForbidden and hits once",
			authMode:       AuthNone,
			statusCode:     http.StatusForbidden,
			wantErr:        auth.ErrForbidden,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=none 403 insufficient_scope returns ErrAuthRequired and hits once",
			authMode:       AuthNone,
			statusCode:     http.StatusForbidden,
			wwwAuthHeader:  `Bearer error="insufficient_scope", scope="tools:write"`,
			wantErr:        auth.ErrAuthRequired,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=bearer 401 hits server once and never falls back to SSE",
			authMode:       AuthBearer,
			statusCode:     http.StatusUnauthorized,
			wantErr:        auth.ErrAuthRequired,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=bearer 403 plain returns ErrForbidden and hits once",
			authMode:       AuthBearer,
			statusCode:     http.StatusForbidden,
			wantErr:        auth.ErrForbidden,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=bearer 403 insufficient_scope returns ErrAuthRequired and hits once",
			authMode:       AuthBearer,
			statusCode:     http.StatusForbidden,
			wwwAuthHeader:  `Bearer error="insufficient_scope"`,
			wantErr:        auth.ErrAuthRequired,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=oauth valid stored token rejected 401 hits once and never falls back to SSE",
			authMode:       AuthOAuth,
			statusCode:     http.StatusUnauthorized,
			wantErr:        auth.ErrAuthRequired,
			setupToken:     true,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=oauth valid stored token rejected 403 plain returns ErrForbidden and hits once",
			authMode:       AuthOAuth,
			statusCode:     http.StatusForbidden,
			wantErr:        auth.ErrForbidden,
			setupToken:     true,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=oauth valid stored token rejected 403 insufficient_scope returns ErrAuthRequired and hits once",
			authMode:       AuthOAuth,
			statusCode:     http.StatusForbidden,
			wwwAuthHeader:  `Bearer error="insufficient_scope"`,
			wantErr:        auth.ErrAuthRequired,
			setupToken:     true,
			wantMaxPostHit: 1,
		},
		{
			name:           "auth=oauth missing token hits server zero times",
			authMode:       AuthOAuth,
			statusCode:     http.StatusUnauthorized,
			wantErr:        auth.ErrAuthRequired,
			setupToken:     false,
			wantMaxPostHit: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var postHits, getHits atomic.Int32
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodPost:
					postHits.Add(1)
				case http.MethodGet:
					getHits.Add(1)
				}
				if tc.wwwAuthHeader != "" {
					w.Header().Set("WWW-Authenticate", tc.wwwAuthHeader)
				}
				http.Error(w, http.StatusText(tc.statusCode), tc.statusCode)
			}))

			store := auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
			if tc.setupToken {
				require.NoError(t, store.Put(auth.TokenRecord{
					Server:   "auth-short",
					Endpoint: ts.URL,
					Token: &oauth2.Token{
						AccessToken: "stored-access-token",
						TokenType:   "Bearer",
						Expiry:      time.Now().Add(time.Hour),
					},
				}))
			}

			p := newTestPool(t, Options{
				TokenStore: store,
				EnvLookup: func(k string) (string, bool) {
					if k == "TEST_BEARER" {
						return "bad-bearer-token", true
					}
					return "", false
				},
			})

			spec := UpstreamSpec{
				Name:      "auth-short",
				Transport: TransportHTTP,
				URL:       ts.URL,
				Auth:      tc.authMode,
			}
			if tc.authMode == AuthBearer {
				spec.AuthEnv = "TEST_BEARER"
			}

			_, err := p.Acquire(context.Background(), "s1", "", spec)
			require.ErrorIs(t, err, tc.wantErr)
			assert.Equal(t, tc.wantMaxPostHit, postHits.Load(), "must never double-hit server/discover -> initialize on 401/403")
			assert.Equal(t, int32(0), getHits.Load(), "401/403 must NEVER attempt SSE GET fallback")
		})
	}
}

func TestPoolHTTPOAuthEndToEndAndRefresh(t *testing.T) {
	t.Run("streamable HTTP OAuth auto-refreshes expired token and persists rotation", func(t *testing.T) {
		var (
			refreshHits atomic.Int32
			gotGrant    atomic.Value
			gotRefresh  atomic.Value
		)
		tokenSrv := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			refreshHits.Add(1)
			if err := r.ParseForm(); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			gotGrant.Store(r.FormValue("grant_type"))
			gotRefresh.Store(r.FormValue("refresh_token"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"fresh-access-tok","token_type":"Bearer","expires_in":3600,"refresh_token":"rotated-refresh-tok"}`))
		}))

		mcpSrv := newTestHTTPMCPServer(nil)
		streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
		ts := newTestHTTPServer(t, testutil.RequireBearerAuth("fresh-access-tok", streamHandler))

		store := auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   "oauth-stream",
			Endpoint: ts.URL,
			ClientID: "test-client",
			TokenURL: tokenSrv.URL,
			Token: &oauth2.Token{
				AccessToken:  "expired-access-tok",
				RefreshToken: "old-refresh-tok",
				TokenType:    "Bearer",
				Expiry:       time.Now().Add(-time.Minute),
			},
		}))

		p := newTestPool(t, Options{TokenStore: store})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "oauth-stream",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Auth:      AuthOAuth,
		})
		require.NoError(t, err)
		res, err := u.CallTool(context.Background(), "ping_tool", nil)
		require.NoError(t, err)
		assert.NotNil(t, res)
		assert.Equal(t, int32(1), refreshHits.Load())
		assert.Equal(t, "refresh_token", gotGrant.Load())
		assert.Equal(t, "old-refresh-tok", gotRefresh.Load())

		persisted, err := store.Get("oauth-stream")
		require.NoError(t, err)
		assert.Equal(t, "fresh-access-tok", persisted.Token.AccessToken)
		assert.Equal(t, "rotated-refresh-tok", persisted.Token.RefreshToken)
	})

	t.Run("legacy SSE OAuth connects with refreshed token", func(t *testing.T) {
		tokenSrv := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"sse-fresh-tok","token_type":"Bearer","expires_in":3600}`))
		}))

		mcpSrv := newTestHTTPMCPServer(nil)
		sseHandler := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
		ts := newTestHTTPServer(t, testutil.RequireBearerAuth(
			"sse-fresh-tok",
			testutil.LegacySSEHandler(sseHandler, http.StatusMethodNotAllowed),
		))

		store := auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   "oauth-sse",
			Endpoint: ts.URL,
			ClientID: "sse-client",
			TokenURL: tokenSrv.URL,
			Token: &oauth2.Token{
				AccessToken:  "expired-sse-tok",
				RefreshToken: "sse-refresh-tok",
				TokenType:    "Bearer",
				Expiry:       time.Now().Add(-time.Minute),
			},
		}))

		p := newTestPool(t, Options{TokenStore: store})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "oauth-sse",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Auth:      AuthOAuth,
		})
		require.NoError(t, err)
		res, err := u.CallTool(context.Background(), "ping_tool", nil)
		require.NoError(t, err)
		assert.NotNil(t, res)
	})

	t.Run("invalid_grant refresh failure aborts once without hitting MCP server or SSE", func(t *testing.T) {
		var refreshHits, mcpHits atomic.Int32
		tokenSrv := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			refreshHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"revoked"}`))
		}))
		mcpTS := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mcpHits.Add(1)
			http.Error(w, "should not be hit", http.StatusUnauthorized)
		}))

		store := auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:    "oauth-revoked",
			Endpoint:  mcpTS.URL,
			ClientID:  "client-1",
			TokenURL:  tokenSrv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
			Token: &oauth2.Token{
				AccessToken:  "expired-tok",
				RefreshToken: "revoked-refresh",
				TokenType:    "Bearer",
				Expiry:       time.Now().Add(-time.Minute),
			},
		}))

		p := newTestPool(t, Options{TokenStore: store})
		_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "oauth-revoked",
			Transport: TransportHTTP,
			URL:       mcpTS.URL,
			Auth:      AuthOAuth,
		})
		require.ErrorIs(t, err, auth.ErrAuthRequired)
		assert.Equal(t, int32(1), refreshHits.Load(), "must not retry refresh on initialize fallback")
		assert.Equal(t, int32(0), mcpHits.Load(), "must not send wasted unauthenticated POST")
	})

	t.Run("SSE fallback getting 401 on GET returns ErrAuthRequired", func(t *testing.T) {
		ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			http.Error(w, "unauthorized sse", http.StatusUnauthorized)
		}))

		p := newTestPool(t, Options{})
		_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "sse-401",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Auth:      AuthNone,
		})
		require.ErrorIs(t, err, auth.ErrAuthRequired)
	})

	t.Run("custom OAuthHandlerFactory is invoked", func(t *testing.T) {
		mcpSrv := newTestHTTPMCPServer(nil)
		streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
		ts := newTestHTTPServer(t, testutil.RequireBearerAuth("factory-token", streamHandler))

		p := newTestPool(t, Options{
			OAuthHandlerFactory: func(UpstreamSpec) mcpauth.OAuthHandler {
				return &staticOAuthHandler{token: "factory-token"}
			},
		})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "oauth-factory",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Auth:      AuthOAuth,
		})
		require.NoError(t, err)
		assert.True(t, u.Healthy())
	})

	t.Run("runtime 401 during CallTool and RefreshTools returns ErrAuthRequired", func(t *testing.T) {
		var revoke atomic.Bool
		mcpSrv := newTestHTTPMCPServer(nil)
		streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
		ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if revoke.Load() {
				http.Error(w, "revoked", http.StatusUnauthorized)
				return
			}
			streamHandler.ServeHTTP(w, r)
		}))

		store := auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   "oauth-runtime",
			Endpoint: ts.URL,
			Token: &oauth2.Token{
				AccessToken: "runtime-tok",
				TokenType:   "Bearer",
				Expiry:      time.Now().Add(time.Hour),
			},
		}))

		p := newTestPool(t, Options{TokenStore: store})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "oauth-runtime",
			Transport: TransportHTTP,
			URL:       ts.URL,
			Auth:      AuthOAuth,
		})
		require.NoError(t, err)

		revoke.Store(true)
		_, err = u.CallTool(context.Background(), "ping_tool", nil)
		require.ErrorIs(t, err, auth.ErrAuthRequired)
		assert.Contains(t, u.lastError(), "authentication required")

		_, err = u.RefreshTools(context.Background())
		require.ErrorIs(t, err, auth.ErrAuthRequired)
	})
}

func TestPoolHTTPPostSession404ResetNoRetryAndReconnect(t *testing.T) {
	tests := []struct {
		name         string
		jsonRPCBody  bool
		failOnMethod string
	}{
		{name: "plain HTTP 404 on CallTool resets without retry", jsonRPCBody: false, failOnMethod: "tools/call"},
		{name: "JSON-RPC error HTTP 404 on CallTool resets without retry", jsonRPCBody: true, failOnMethod: "tools/call"},
		{name: "JSON-RPC error HTTP 404 on RefreshTools resets session", jsonRPCBody: true, failOnMethod: "tools/list"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu             sync.Mutex
				expiredSession string
				callPostHits   atomic.Int32
				toolExecs      atomic.Int32
			)

			mcpSrv := newTestHTTPMCPServer(&toolExecs)
			streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)

			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sid := r.Header.Get(mcpSessionIDHeader)
				var rawBody []byte
				if r.Method == http.MethodPost && r.Body != nil {
					rawBody, _ = io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(rawBody))
				}

				var rpc struct {
					ID     json.RawMessage `json:"id"`
					Method string          `json:"method"`
				}
				_ = json.Unmarshal(rawBody, &rpc)
				if r.Method == http.MethodPost && rpc.Method == "tools/call" {
					callPostHits.Add(1)
				}

				mu.Lock()
				isExpired := sid != "" && sid == expiredSession
				mu.Unlock()

				if isExpired && r.Method == http.MethodPost {
					if tc.jsonRPCBody {
						id := rpc.ID
						if len(id) == 0 {
							id = json.RawMessage("1")
						}
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusNotFound)
						_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32001,"message":"session expired"}}`, string(id))
						return
					}
					http.Error(w, "session not found", http.StatusNotFound)
					return
				}

				streamHandler.ServeHTTP(w, r)
			}))

			p := newTestPool(t, Options{})
			ctx := context.Background()
			spec := UpstreamSpec{
				Name:      "reset-srv",
				Transport: TransportHTTP,
				URL:       ts.URL,
			}

			u1, err := p.Acquire(ctx, "s1", "", spec)
			require.NoError(t, err)
			firstSessionID := u1.session.ID()
			require.NotEmpty(t, firstSessionID, "stateful Streamable HTTP must establish a session ID")

			// Expire the first session on the server side.
			mu.Lock()
			expiredSession = firstSessionID
			mu.Unlock()

			if tc.failOnMethod == "tools/call" {
				_, err = u1.CallTool(ctx, "ping_tool", json.RawMessage(`{"n":1}`))
				require.ErrorIs(t, err, ErrSessionReset)
				assert.Equal(t, int32(1), callPostHits.Load(), "CallTool MUST NOT auto-retry on HTTP 404 session reset")
				assert.Equal(t, int32(0), toolExecs.Load())
			} else {
				_, err = u1.RefreshTools(ctx)
				require.ErrorIs(t, err, ErrSessionReset)
			}

			assert.False(t, u1.Healthy())
			assert.Equal(t, ErrSessionReset.Error(), u1.lastError())

			_, err = u1.CallTool(ctx, "ping_tool", nil)
			require.ErrorIs(t, err, ErrUpstreamClosed)

			// Next Pool.Acquire establishes a brand-new healthy session.
			u2, err := p.Acquire(ctx, "s1", "", spec)
			require.NoError(t, err)
			assert.NotSame(t, u1, u2)
			assert.NotEqual(t, firstSessionID, u2.session.ID())
			assert.True(t, u2.Healthy())

			res, err := u2.CallTool(ctx, "ping_tool", json.RawMessage(`{"after":"reset"}`))
			require.NoError(t, err)
			got := decodeTextJSON[map[string]any](t, res)
			assert.JSONEq(t, `{"after":"reset"}`, got["args"].(string))
		})
	}

	t.Run("listTools failing during initial HTTP connect classifies 401 and 404", func(t *testing.T) {
		for _, statusCode := range []int{http.StatusUnauthorized, http.StatusNotFound} {
			t.Run("status "+strconv.Itoa(statusCode), func(t *testing.T) {
				mcpSrv := newTestHTTPMCPServer(nil)
				streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
				ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && r.Body != nil {
						body, _ := io.ReadAll(r.Body)
						r.Body = io.NopCloser(bytes.NewReader(body))
						if strings.Contains(string(body), `"tools/list"`) {
							http.Error(w, http.StatusText(statusCode), statusCode)
							return
						}
					}
					streamHandler.ServeHTTP(w, r)
				}))

				p := newTestPool(t, Options{})
				_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
					Name:      "list-fail",
					Transport: TransportHTTP,
					URL:       ts.URL,
				})
				if statusCode == http.StatusUnauthorized {
					assert.ErrorIs(t, err, auth.ErrAuthRequired)
				} else {
					assert.ErrorIs(t, err, ErrSessionReset)
				}
			})
		}
	})
}

func TestPoolLegacySSEPostSession404ResetNoRetryAndReconnect(t *testing.T) {
	var (
		mu             sync.Mutex
		expiredSession string
		callPostHits   atomic.Int32
		toolExecs      atomic.Int32
	)

	mcpSrv := newTestHTTPMCPServer(&toolExecs)
	sseHandler := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)

	sseFallback := testutil.LegacySSEHandler(sseHandler, http.StatusMethodNotAllowed)
	ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sid := r.URL.Query().Get("sessionid")
		if r.Method == http.MethodPost && sid != "" {
			rawBody, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(rawBody))

			var rpc struct {
				Method string `json:"method"`
			}
			_ = json.Unmarshal(rawBody, &rpc)
			if rpc.Method == "tools/call" {
				callPostHits.Add(1)
			}

			mu.Lock()
			if expiredSession == "" && rpc.Method == "tools/list" {
				// Record the active legacy SSE session ID as soon as initial tools/list runs.
				expiredSession = sid
			}
			isExpired := expiredSession != "" && sid == expiredSession && rpc.Method == "tools/call"
			mu.Unlock()

			if isExpired {
				http.Error(w, "session not found", http.StatusNotFound)
				return
			}
		}
		sseFallback.ServeHTTP(w, r)
	}))

	p := newTestPool(t, Options{})
	ctx := context.Background()
	spec := UpstreamSpec{
		Name:      "sse-reset",
		Transport: TransportHTTP,
		URL:       ts.URL,
	}

	u1, err := p.Acquire(ctx, "s1", "", spec)
	require.NoError(t, err)
	require.True(t, u1.Healthy())

	_, err = u1.CallTool(ctx, "ping_tool", json.RawMessage(`{"n":1}`))
	require.ErrorIs(t, err, ErrSessionReset)
	assert.Equal(t, int32(1), callPostHits.Load(), "legacy SSE CallTool MUST NOT auto-retry on HTTP 404")
	assert.Equal(t, int32(0), toolExecs.Load())
	assert.False(t, u1.Healthy())
	assert.Equal(t, ErrSessionReset.Error(), u1.lastError())

	_, err = u1.CallTool(ctx, "ping_tool", nil)
	require.ErrorIs(t, err, ErrUpstreamClosed)

	// Next Acquire opens a fresh legacy SSE session with a new sessionid and succeeds.
	u2, err := p.Acquire(ctx, "s1", "", spec)
	require.NoError(t, err)
	assert.NotSame(t, u1, u2)
	assert.True(t, u2.Healthy())

	res, err := u2.CallTool(ctx, "ping_tool", json.RawMessage(`{"after":"sse-reset"}`))
	require.NoError(t, err)
	got := decodeTextJSON[map[string]any](t, res)
	assert.JSONEq(t, `{"after":"sse-reset"}`, got["args"].(string))
	assert.Equal(t, int32(1), toolExecs.Load())
}

func newTrackedConnHTTPServer(t *testing.T, h http.Handler) (*httptest.Server, func() int) {
	t.Helper()
	var openConns atomic.Int32
	ts := httptest.NewUnstartedServer(h)
	ts.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			openConns.Add(1)
		case http.StateClosed, http.StateHijacked:
			openConns.Add(-1)
		}
	}
	ts.Start()
	t.Cleanup(ts.Close)
	return ts, func() int { return int(openConns.Load()) }
}

func TestPoolHTTPTransportCloseIdleConnections(t *testing.T) {
	t.Run("Upstream.Close calls closeIdle once and closes idle keep-alive sockets", func(t *testing.T) {
		mcpSrv := newTestHTTPMCPServer(nil)
		handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, &mcp.StreamableHTTPOptions{
			Stateless: true,
		})
		ts, openConns := newTrackedConnHTTPServer(t, handler)

		p := newTestPool(t, Options{})
		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "idle-close",
			Transport: TransportHTTP,
			URL:       ts.URL,
		})
		require.NoError(t, err)
		require.NotNil(t, u.httpCloseIdle)

		var closeIdleCalls atomic.Int32
		origCloseIdle := u.httpCloseIdle
		u.httpCloseIdle = func() {
			closeIdleCalls.Add(1)
			origCloseIdle()
		}

		_, err = u.CallTool(context.Background(), "ping_tool", nil)
		require.NoError(t, err)
		require.Positive(t, openConns(), "expected keep-alive TCP connection in cloned transport pool")

		require.NoError(t, u.Close())
		require.NoError(t, u.Close())
		assert.Equal(t, int32(1), closeIdleCalls.Load(), "closeIdle must run once idempotently")
		require.Eventually(t, func() bool {
			return openConns() == 0
		}, 2*time.Second, 10*time.Millisecond, "idle keep-alive connections must close on Upstream.Close")
	})

	t.Run("failed connect closes cloned transport idle connections immediately", func(t *testing.T) {
		ts, openConns := newTrackedConnHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		}))

		p := newTestPool(t, Options{})
		_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "idle-fail-401",
			Transport: TransportHTTP,
			URL:       ts.URL,
		})
		require.ErrorIs(t, err, auth.ErrAuthRequired)
		require.Eventually(t, func() bool {
			return openConns() == 0
		}, 2*time.Second, 10*time.Millisecond, "failed Streamable HTTP connect must close cloned transport idle sockets")
	})

	t.Run("failed SSE fallback closes both Streamable and SSE cloned transport idle connections", func(t *testing.T) {
		ts, openConns := newTrackedConnHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			http.Error(w, "sse unavailable", http.StatusInternalServerError)
		}))

		p := newTestPool(t, Options{})
		_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "idle-fail-sse",
			Transport: TransportHTTP,
			URL:       ts.URL,
		})
		require.Error(t, err)
		require.Eventually(t, func() bool {
			return openConns() == 0
		}, 2*time.Second, 10*time.Millisecond, "failed SSE fallback must close cloned transport idle sockets")
	})

	t.Run("failed listTools closes cloned transport idle connections", func(t *testing.T) {
		mcpSrv := newTestHTTPMCPServer(nil)
		streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, &mcp.StreamableHTTPOptions{
			Stateless: true,
		})
		ts, openConns := newTrackedConnHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.Body != nil {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				if strings.Contains(string(body), `"tools/list"`) {
					http.Error(w, "list failed", http.StatusInternalServerError)
					return
				}
			}
			streamHandler.ServeHTTP(w, r)
		}))

		p := newTestPool(t, Options{})
		_, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "idle-fail-list",
			Transport: TransportHTTP,
			URL:       ts.URL,
		})
		require.Error(t, err)
		require.Eventually(t, func() bool {
			return openConns() == 0
		}, 2*time.Second, 10*time.Millisecond, "failed listTools must close cloned transport idle sockets")
	})

	t.Run("OAuthHandler CloseIdleConnections lifecycle", func(t *testing.T) {
		const validTok = "oauth-close-tok"
		tests := []struct {
			name        string
			handler     func() http.Handler
			customRT    bool
			wantAcquire bool
		}{
			{
				name: "streamable HTTP upstream close invokes OAuthHandler.CloseIdleConnections once",
				handler: func() http.Handler {
					mcpSrv := newTestHTTPMCPServer(nil)
					h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, &mcp.StreamableHTTPOptions{
						Stateless: true,
					})
					return testutil.RequireBearerAuth(validTok, h)
				},
				wantAcquire: true,
			},
			{
				name: "legacy SSE fallback upstream close invokes OAuthHandler.CloseIdleConnections once",
				handler: func() http.Handler {
					mcpSrv := newTestHTTPMCPServer(nil)
					sse := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return mcpSrv }, nil)
					return testutil.RequireBearerAuth(validTok, testutil.LegacySSEHandler(sse, http.StatusMethodNotAllowed))
				},
				wantAcquire: true,
			},
			{
				name: "custom non-http.Transport client still closes OAuthHandler idle connections",
				handler: func() http.Handler {
					mcpSrv := newTestHTTPMCPServer(nil)
					h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, &mcp.StreamableHTTPOptions{
						Stateless: true,
					})
					return testutil.RequireBearerAuth(validTok, h)
				},
				customRT:    true,
				wantAcquire: true,
			},
			{
				name: "streamable HTTP connect failure invokes OAuthHandler.CloseIdleConnections once",
				handler: func() http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						http.Error(w, "unauthorized", http.StatusUnauthorized)
					})
				},
				wantAcquire: false,
			},
			{
				name: "legacy SSE fallback connect failure invokes OAuthHandler.CloseIdleConnections once",
				handler: func() http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Method == http.MethodPost {
							http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
							return
						}
						http.Error(w, "sse unavailable", http.StatusInternalServerError)
					})
				},
				wantAcquire: false,
			},
			{
				name: "listTools failure invokes OAuthHandler.CloseIdleConnections once",
				handler: func() http.Handler {
					mcpSrv := newTestHTTPMCPServer(nil)
					h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, &mcp.StreamableHTTPOptions{
						Stateless: true,
					})
					return testutil.RequireBearerAuth(validTok, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Method == http.MethodPost && r.Body != nil {
							body, _ := io.ReadAll(r.Body)
							r.Body = io.NopCloser(bytes.NewReader(body))
							if strings.Contains(string(body), `"tools/list"`) {
								http.Error(w, "list failed", http.StatusInternalServerError)
								return
							}
						}
						h.ServeHTTP(w, r)
					}))
				},
				wantAcquire: false,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				ts, openConns := newTrackedConnHTTPServer(t, tc.handler())
				spy := &spyClosingOAuthHandler{staticOAuthHandler: staticOAuthHandler{token: validTok}}

				opts := Options{
					OAuthHandlerFactory: func(UpstreamSpec) mcpauth.OAuthHandler {
						return spy
					},
				}
				if tc.customRT {
					opts.HTTPClient = &http.Client{
						Transport: testutil.RoundTripFunc(ts.Client().Transport.RoundTrip),
					}
				}
				p := newTestPool(t, opts)

				u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
					Name:      "oauth-idle",
					Transport: TransportHTTP,
					URL:       ts.URL,
					Auth:      AuthOAuth,
				})
				if !tc.wantAcquire {
					require.Error(t, err)
					assert.Equal(t, int32(1), spy.closeIdleCalls.Load(), "connect failure must close OAuthHandler idle connections once")
					if !tc.customRT {
						require.Eventually(t, func() bool {
							return openConns() == 0
						}, 2*time.Second, 10*time.Millisecond)
					}
					return
				}

				require.NoError(t, err)
				assert.Equal(t, int32(0), spy.closeIdleCalls.Load(), "OAuthHandler idle connections must stay open while upstream is active")

				_, err = u.CallTool(context.Background(), "ping_tool", nil)
				require.NoError(t, err)

				require.NoError(t, u.Close())
				require.NoError(t, u.Close())
				assert.Equal(t, int32(1), spy.closeIdleCalls.Load(), "Upstream.Close must close OAuthHandler idle connections once")
				if !tc.customRT {
					require.Eventually(t, func() bool {
						return openConns() == 0
					}, 2*time.Second, 10*time.Millisecond)
				}
			})
		}
	})

	t.Run("DaemonOAuthHandler closes refresh client idle keep-alive sockets on Upstream.Close", func(t *testing.T) {
		tokenSrv, refreshOpenConns := newTrackedConnHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"refreshed-idle-tok","token_type":"Bearer","expires_in":3600}`))
		}))

		mcpSrv := newTestHTTPMCPServer(nil)
		streamHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, &mcp.StreamableHTTPOptions{
			Stateless: true,
		})
		mcpTS, mcpOpenConns := newTrackedConnHTTPServer(t, testutil.RequireBearerAuth("refreshed-idle-tok", streamHandler))

		store := auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   "oauth-refresh-idle",
			Endpoint: mcpTS.URL,
			ClientID: "idle-client",
			TokenURL: tokenSrv.URL,
			Token: &oauth2.Token{
				AccessToken:  "expired-idle-tok",
				RefreshToken: "refresh-idle-tok",
				TokenType:    "Bearer",
				Expiry:       time.Now().Add(-time.Minute),
			},
		}))

		baseTR, ok := http.DefaultTransport.(*http.Transport)
		require.True(t, ok)
		p := newTestPool(t, Options{
			TokenStore: store,
			HTTPClient: &http.Client{Transport: baseTR.Clone()},
		})

		u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
			Name:      "oauth-refresh-idle",
			Transport: TransportHTTP,
			URL:       mcpTS.URL,
			Auth:      AuthOAuth,
		})
		require.NoError(t, err)
		require.Positive(t, refreshOpenConns(), "expected keep-alive socket to OAuth token endpoint")
		require.Positive(t, mcpOpenConns(), "expected keep-alive socket to MCP endpoint")

		require.NoError(t, u.Close())
		require.Eventually(t, func() bool {
			return refreshOpenConns() == 0 && mcpOpenConns() == 0
		}, 2*time.Second, 10*time.Millisecond, "Upstream.Close must close both MCP and OAuth refresh idle sockets")
	})
}

func TestPoolHTTPOAuthCloseIdleInMemory(t *testing.T) {
	t.Run("oauthCloseIdle and chainCloseIdle helpers", func(t *testing.T) {
		assert.Nil(t, oauthCloseIdle(nil))
		assert.Nil(t, oauthCloseIdle(&staticOAuthHandler{token: "tok"}))

		spy := &spyClosingOAuthHandler{staticOAuthHandler: staticOAuthHandler{token: "tok"}}
		fn := oauthCloseIdle(spy)
		require.NotNil(t, fn)
		fn()
		assert.Equal(t, int32(1), spy.closeIdleCalls.Load())

		daemonHandler := auth.NewDaemonOAuthHandler(auth.DaemonOAuthHandlerOptions{
			Server:   "srv",
			Endpoint: "https://example.com/mcp",
		})
		require.NotNil(t, oauthCloseIdle(daemonHandler))

		assert.Nil(t, chainCloseIdle(nil, nil))

		var order []string
		first := func() { order = append(order, "first") }
		second := func() { order = append(order, "second") }

		chainCloseIdle(first, nil)()
		assert.Equal(t, []string{"first"}, order)

		order = nil
		chainCloseIdle(nil, second)()
		assert.Equal(t, []string{"second"}, order)

		order = nil
		chainCloseIdle(first, second)()
		assert.Equal(t, []string{"first", "second"}, order)
	})

	t.Run("in-memory connect lifecycle closes OAuthHandler idle connections", func(t *testing.T) {
		const validTok = "mem-oauth-tok"
		inMemoryClient := func(h http.Handler) *http.Client {
			return &http.Client{
				Transport: testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
					rec := httptest.NewRecorder()
					h.ServeHTTP(rec, req)
					return rec.Result(), nil
				}),
			}
		}

		tests := []struct {
			name        string
			handler     func() http.Handler
			wantAcquire bool
		}{
			{
				name: "stateless streamable HTTP closes OAuthHandler on Upstream.Close",
				handler: func() http.Handler {
					mcpSrv := newTestHTTPMCPServer(nil)
					h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, &mcp.StreamableHTTPOptions{
						Stateless: true,
					})
					return testutil.RequireBearerAuth(validTok, h)
				},
				wantAcquire: true,
			},
			{
				name: "streamable HTTP 401 connect failure closes OAuthHandler immediately",
				handler: func() http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						http.Error(w, "unauthorized", http.StatusUnauthorized)
					})
				},
				wantAcquire: false,
			},
			{
				name: "streamable HTTP 500 connect failure closes OAuthHandler immediately",
				handler: func() http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						http.Error(w, "boom", http.StatusInternalServerError)
					})
				},
				wantAcquire: false,
			},
			{
				name: "SSE fallback connect failure closes OAuthHandler once",
				handler: func() http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Method == http.MethodPost {
							http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
							return
						}
						http.Error(w, "sse failed", http.StatusInternalServerError)
					})
				},
				wantAcquire: false,
			},
			{
				name: "listTools failure closes OAuthHandler immediately",
				handler: func() http.Handler {
					mcpSrv := newTestHTTPMCPServer(nil)
					h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpSrv }, &mcp.StreamableHTTPOptions{
						Stateless: true,
					})
					return testutil.RequireBearerAuth(validTok, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Method == http.MethodPost && r.Body != nil {
							body, _ := io.ReadAll(r.Body)
							r.Body = io.NopCloser(bytes.NewReader(body))
							if strings.Contains(string(body), `"tools/list"`) {
								http.Error(w, "list failed", http.StatusInternalServerError)
								return
							}
						}
						h.ServeHTTP(w, r)
					}))
				},
				wantAcquire: false,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				spy := &spyClosingOAuthHandler{staticOAuthHandler: staticOAuthHandler{token: validTok}}
				p := newTestPool(t, Options{
					HTTPClient: inMemoryClient(tc.handler()),
					OAuthHandlerFactory: func(UpstreamSpec) mcpauth.OAuthHandler {
						return spy
					},
				})

				u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
					Name:      "mem-oauth",
					Transport: TransportHTTP,
					URL:       "http://127.0.0.1/mcp",
					Auth:      AuthOAuth,
				})
				if !tc.wantAcquire {
					require.Error(t, err)
					assert.Equal(t, int32(1), spy.closeIdleCalls.Load())
					return
				}

				require.NoError(t, err)
				assert.Equal(t, int32(0), spy.closeIdleCalls.Load())

				_, err = u.CallTool(context.Background(), "ping_tool", nil)
				require.NoError(t, err)

				require.NoError(t, u.Close())
				require.NoError(t, u.Close())
				assert.Equal(t, int32(1), spy.closeIdleCalls.Load())
			})
		}
	})
}

func TestObservingRoundTripperAuthBodyGuards(t *testing.T) {
	t.Run("nil response body on 401 does not panic", func(t *testing.T) {
		obs := newHTTPStatusObserver(UpstreamSpec{
			Name:      "nil-body",
			Transport: TransportHTTP,
			URL:       "http://127.0.0.1:8080/mcp",
			Auth:      AuthNone,
		}, nil)
		rt := &observingRoundTripper{
			observer: obs,
			base: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnauthorized,
					Header:     make(http.Header),
					Body:       nil,
				}, nil
			}),
		}

		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://127.0.0.1:8080/mcp", nil)
		require.NoError(t, err)
		resp, err := rt.RoundTrip(req)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		require.ErrorIs(t, err, auth.ErrAuthRequired)
	})

	t.Run("oversized 401 body drain is bounded and closed", func(t *testing.T) {
		body := testutil.NewTrackingReadCloser(strings.Repeat("a", 256<<10))
		obs := newHTTPStatusObserver(UpstreamSpec{
			Name:      "huge-body",
			Transport: TransportHTTP,
			URL:       "http://127.0.0.1:8080/mcp",
			Auth:      AuthNone,
		}, nil)
		rt := &observingRoundTripper{
			observer: obs,
			base: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusUnauthorized,
					Header:     make(http.Header),
					Body:       body,
				}, nil
			}),
		}

		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://127.0.0.1:8080/mcp", nil)
		require.NoError(t, err)
		resp, err := rt.RoundTrip(req)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		require.ErrorIs(t, err, auth.ErrAuthRequired)
		assert.True(t, body.Closed())
		assert.LessOrEqual(t, body.BytesRead(), netutil.DefaultMaxDrainBytes)
	})
}

type staticOAuthHandler struct {
	token string
}

func (h *staticOAuthHandler) TokenSource(context.Context) (oauth2.TokenSource, error) {
	return oauth2.StaticTokenSource(&oauth2.Token{
		AccessToken: h.token,
		TokenType:   "Bearer",
	}), nil
}

func (h *staticOAuthHandler) Authorize(_ context.Context, _ *http.Request, resp *http.Response) error {
	if resp != nil && resp.Body != nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	return errors.New("unexpected authorize")
}

type spyClosingOAuthHandler struct {
	staticOAuthHandler
	closeIdleCalls atomic.Int32
}

func (h *spyClosingOAuthHandler) CloseIdleConnections() {
	h.closeIdleCalls.Add(1)
}
