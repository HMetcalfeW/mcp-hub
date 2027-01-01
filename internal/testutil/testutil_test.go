package testutil_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const formCT = "application/x-www-form-urlencoded"

func TestHTTPHelpers(t *testing.T) {
	t.Parallel()
	t.Run("ShortTempDir", func(t *testing.T) {
		var dir string
		t.Run("sub", func(t *testing.T) {
			dir = testutil.ShortTempDir(t, "tu-*")
			root := "/tmp"
			if runtime.GOOS == "windows" {
				root = os.TempDir()
			}
			assert.True(t, strings.HasPrefix(dir, filepath.Join(root, "tu-")))
			assert.Less(t, len(dir), 60)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "p"), []byte("ok"), 0o600))
		})
		_, err := os.Stat(dir)
		require.ErrorIs(t, err, os.ErrNotExist)
	})
	t.Run("RoundTripFunc", func(t *testing.T) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.test/ping", nil)
		require.NoError(t, err)
		resp, err := stubClient(t, "https://example.test/ping", http.StatusTeapot, "brew", nil).Transport.RoundTrip(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		assert.Equal(t, http.StatusTeapot, resp.StatusCode)
		wantErr := errors.New("dial refused")
		resp2, err := stubClient(t, "", 0, "", wantErr).Transport.RoundTrip(req)
		if resp2 != nil && resp2.Body != nil {
			_ = resp2.Body.Close()
		}
		require.ErrorIs(t, err, wantErr)
	})
	t.Run("TrackingReadCloser", func(t *testing.T) {
		rc := testutil.NewTrackingReadCloser("hello world")
		assert.Zero(t, rc.BytesRead())
		assert.False(t, rc.Closed())
		buf := make([]byte, 5)
		_, err := rc.Read(buf)
		require.NoError(t, err)
		assert.Equal(t, "hello", string(buf))
		assert.Equal(t, int64(5), rc.BytesRead())
		rest, err := io.ReadAll(rc)
		require.NoError(t, err)
		assert.Equal(t, " world", string(rest))
		assert.Equal(t, int64(11), rc.BytesRead())
		require.NoError(t, rc.Close())
		assert.True(t, rc.Closed())
		empty := testutil.NewTrackingReadCloser("")
		_, err = io.ReadAll(empty)
		require.NoError(t, err)
		assert.Zero(t, empty.BytesRead())
	})
}

func TestHTTPMiddleware(t *testing.T) {
	t.Parallel()
	sse := mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return mcp.NewServer(&mcp.Implementation{Name: "sse"}, nil) }, nil)
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	const badWWW = `Bearer error="invalid_token"`
	for _, tc := range []struct {
		name, method, target, auth, wantWWW string
		h                                   http.Handler
		wantCode                            int
	}{
		{"sse/default 405", http.MethodPost, "/mcp", "", "", testutil.LegacySSEHandler(sse, 0), http.StatusMethodNotAllowed},
		{"sse/custom 400", http.MethodPost, "/mcp", "", "", testutil.LegacySSEHandler(sse, http.StatusBadRequest), http.StatusBadRequest},
		{"sse/sessionid delegates", http.MethodPost, "/mcp?sessionid=x", "", "", testutil.LegacySSEHandler(sse, http.StatusMethodNotAllowed), http.StatusNotFound},
		{"bearer/empty bypasses", http.MethodGet, "/mcp", "", "", testutil.RequireBearerAuth("", ok), http.StatusOK},
		{"bearer/matching", http.MethodGet, "/mcp", "Bearer tok", "", testutil.RequireBearerAuth("tok", ok), http.StatusOK},
		{"bearer/missing", http.MethodGet, "/mcp", "", badWWW, testutil.RequireBearerAuth("tok", ok), http.StatusUnauthorized},
		{"bearer/wrong", http.MethodGet, "/mcp", "Bearer bad", badWWW, testutil.RequireBearerAuth("tok", ok), http.StatusUnauthorized},
		{"bearer/basic rejected", http.MethodGet, "/mcp", "Basic dXNlcjpwYXNz", badWWW, testutil.RequireBearerAuth("tok", ok), http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, strings.NewReader("{}"))
			req.Header.Set("Content-Type", "application/json")
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rec := httptest.NewRecorder()
			tc.h.ServeHTTP(rec, req)
			assert.Equal(t, tc.wantCode, rec.Code)
			assert.Equal(t, tc.wantWWW, rec.Header().Get("WWW-Authenticate"))
		})
	}
}

func TestBrowserHelpers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, rawURL, wantBody, wantLog string
		openCall                        bool
		client                          *http.Client
		wantCode                        int
	}{
		{"sim/visits callback", "http://127.0.0.1/cb", "Authentication complete", "", true, stubClient(t, "http://127.0.0.1/cb", http.StatusOK, "Authentication complete", nil), http.StatusOK},
		{"sim/wait without open", "", "", "", false, nil, 0},
		{"sim/fetch error", "http://127.0.0.1/fail", "", "unreachable", true, stubClient(t, "", 0, "", errors.New("unreachable")), 0},
		{"sim/nil client bad URL", "://bad", "", "missing protocol scheme", true, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recTB := &recordingTB{TB: t}
			open, wait := testutil.SimulateBrowser(recTB, tc.client)
			if tc.openCall {
				require.NoError(t, open(t.Context(), tc.rawURL))
			}
			status, body := wait()
			assert.Equal(t, tc.wantCode, status)
			assert.Equal(t, tc.wantBody, body)
			logs := recTB.joinedLogs()
			if tc.wantLog != "" {
				assert.Contains(t, logs, "simulated browser request failed:")
				assert.Contains(t, logs, tc.wantLog)
			} else {
				assert.Empty(t, logs)
			}
		})
	}
	t.Run("sim/duplicate open does not panic or refetch", func(t *testing.T) {
		var calls atomic.Int32
		client := &http.Client{Transport: testutil.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			assert.Equal(t, "http://127.0.0.1/first", r.URL.String())
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       testutil.NewTrackingReadCloser("first-body"),
			}, nil
		})}
		open, wait := testutil.SimulateBrowser(t, client)
		require.NoError(t, open(t.Context(), "http://127.0.0.1/first"))
		require.NoError(t, open(t.Context(), "http://127.0.0.1/second"))
		status1, body1 := wait()
		status2, body2 := wait()
		assert.Equal(t, http.StatusOK, status1)
		assert.Equal(t, "first-body", body1)
		assert.Equal(t, status1, status2)
		assert.Equal(t, body1, body2)
		assert.Equal(t, int32(1), calls.Load())
	})
	t.Run("sim/nil client uses default http client", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "default-ok")
		}))
		t.Cleanup(srv.Close)

		recTB := &recordingTB{TB: t}
		open, wait := testutil.SimulateBrowser(recTB, nil)
		require.NoError(t, open(t.Context(), srv.URL))
		status, body := wait()
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, "default-ok", body)
		assert.Empty(t, recTB.joinedLogs())
	})
	for _, tc := range []struct {
		name, prompt, wantErr string
		client                *http.Client
	}{
		{"nobrowser/first URL only", "Open:\n  https://auth.example.test/authorize?state=1  \nhttps://ignored.example.test/\n", "", stubClient(t, "https://auth.example.test/authorize?state=1", http.StatusOK, "ok", nil)},
		{"nobrowser/no URL", "plain text only\n", "no authorization URL", nil},
		{"nobrowser/client err", "http://127.0.0.1/auth\n", "connection refused", stubClient(t, "", 0, "", errors.New("connection refused"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stderrCh, errCh := testutil.DriveNoBrowserAuthURL(t, strings.NewReader(tc.prompt), tc.client)
			err, out := <-errCh, <-stderrCh
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Contains(t, out, strings.Split(tc.prompt, "\n")[0])
		})
	}
}

func TestMockOAuthMCPServerModes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, method, path, bodySub, wwwSub string
		cfg                                 testutil.MockOAuthMCPConfig
		wantCode                            int
		wantSSEHits                         int32
	}{
		{"NoAuthChallenge", http.MethodPost, "/mcp", `{"ok":true}`, "", testutil.MockOAuthMCPConfig{NoAuthChallenge: true}, http.StatusOK, 0},
		{"PlainForbidden", http.MethodPost, "/mcp", "forbidden", "", testutil.MockOAuthMCPConfig{PlainForbidden: true}, http.StatusForbidden, 0},
		{"ServerError", http.MethodPost, "/mcp", "internal error", "", testutil.MockOAuthMCPConfig{ServerError: true}, http.StatusInternalServerError, 0},
		{"InsufficientScope /mcp", http.MethodPost, "/mcp", "", `error="insufficient_scope"`, testutil.MockOAuthMCPConfig{InsufficientScope: true}, http.StatusForbidden, 0},
		{"InsufficientScope root", http.MethodPost, "/", "", `/.well-known/oauth-protected-resource"`, testutil.MockOAuthMCPConfig{InsufficientScope: true}, http.StatusForbidden, 0},
		{"bearer missing token", http.MethodPost, "/mcp", "unauthorized", `Bearer realm="test"`, testutil.MockOAuthMCPConfig{AuthMode: "bearer", BearerToken: "b-tok"}, http.StatusUnauthorized, 0},
		{"oauth unauth PRM", http.MethodPost, "/mcp", "", `resource_metadata=`, testutil.MockOAuthMCPConfig{AuthMode: "oauth"}, http.StatusUnauthorized, 0},
		{"SSEOnly POST 405", http.MethodPost, "/mcp", "", "", testutil.MockOAuthMCPConfig{SSEOnly: true, AuthMode: "oauth"}, http.StatusMethodNotAllowed, 0},
		{"SSEOnly GET oauth", http.MethodGet, "/mcp", "", `scope="mcp:read"`, testutil.MockOAuthMCPConfig{SSEOnly: true, AuthMode: "oauth"}, http.StatusUnauthorized, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := testutil.NewMockOAuthMCPServer(t, tc.cfg)
			code, hdr, body := doReq(t, srv.Server.Client(), tc.method, srv.Server.URL+tc.path, "", "", "")
			assert.Equal(t, tc.wantCode, code)
			assert.Contains(t, string(body), tc.bodySub)
			assert.Contains(t, hdr.Get("WWW-Authenticate"), tc.wwwSub)
			assert.Equal(t, tc.wantSSEHits, srv.SSEGetCalls.Load())
		})
	}
}

func TestMockOAuthMCPServerToolsAndSSE(t *testing.T) {
	t.Parallel()
	t.Run("streamable HTTP tools, progress, cancel, and faults", func(t *testing.T) {
		t.Parallel()
		started, canceled := make(chan struct{}, 1), make(chan struct{}, 1)
		var fail401, resetNext atomic.Bool
		var progCount atomic.Int32
		var lastProg atomic.Value
		srv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode: "bearer", BearerToken: "mcp-tok", Tag: "unit-tag",
			OnCancelStart: func() { started <- struct{}{} }, OnCancelDone: func() { canceled <- struct{}{} },
			FailCallsWith401: &fail401, ResetNextCall: &resetNext,
		})
		authClient := &http.Client{Transport: testutil.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			cp := r.Clone(r.Context())
			cp.Header.Set("Authorization", "Bearer mcp-tok")
			return srv.Server.Client().Transport.RoundTrip(cp)
		})}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		sess, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, &mcp.ClientOptions{
			ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
				lastProg.Store(req.Params.Message)
				progCount.Add(1)
			},
		}).Connect(ctx, &mcp.StreamableClientTransport{Endpoint: srv.Endpoint(), HTTPClient: authClient}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = sess.Close() })

		res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "ping", Arguments: map[string]any{"msg": "hi"}})
		require.NoError(t, err)
		assert.Equal(t, `unit-tag:1:{"msg":"hi"}`, extractText(t, res))
		progParams := &mcp.CallToolParams{Name: "emit_progress", Arguments: map[string]any{"steps": 3}}
		progParams.SetProgressToken("tok-1")
		res, err = sess.CallTool(ctx, progParams)
		require.NoError(t, err)
		assert.Equal(t, "progress-done", extractText(t, res))
		require.Eventually(t, func() bool { return progCount.Load() == 3 }, 2*time.Second, 10*time.Millisecond)
		assert.Equal(t, "step-3", lastProg.Load())

		callCtx, cancelCall := context.WithCancel(ctx)
		cancelErrCh := make(chan error, 1)
		go func() { _, e := sess.CallTool(callCtx, &mcp.CallToolParams{Name: "wait_cancel"}); cancelErrCh <- e }()
		waitCh(ctx, t, started, "start")
		cancelCall()
		require.ErrorIs(t, waitCh(ctx, t, cancelErrCh, "cancel"), context.Canceled)
		waitCh(ctx, t, canceled, "done")

		resetNext.Store(true)
		_, err = sess.CallTool(ctx, &mcp.CallToolParams{Name: "ping"})
		require.ErrorContains(t, err, "session expired")
		assert.False(t, resetNext.Load())
		fail401.Store(true)
		toolsRes, err := sess.ListTools(ctx, nil)
		require.NoError(t, err)
		assert.Len(t, toolsRes.Tools, 3)
		for _, tool := range toolsRes.Tools {
			require.NotNil(t, tool.Annotations)
			assert.Equal(t, new(false), tool.Annotations.DestructiveHint)
		}
		_, err = sess.CallTool(ctx, &mcp.CallToolParams{Name: "ping"})
		require.ErrorContains(t, err, http.StatusText(http.StatusUnauthorized))
		fail401.Store(false)
		assert.Equal(t, int32(1), srv.ToolCalls.Load())
	})
	t.Run("PingPlainTag on root path and legacy SSE", func(t *testing.T) {
		t.Parallel()
		srv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{SSEOnly: true, Tag: "plain-sse", PingPlainTag: true})
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		sess, err := mcp.NewClient(&mcp.Implementation{Name: "sse"}, nil).Connect(ctx, &mcp.SSEClientTransport{Endpoint: srv.Server.URL, HTTPClient: srv.Server.Client()}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = sess.Close() })
		res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "ping"})
		require.NoError(t, err)
		assert.Equal(t, "plain-sse", extractText(t, res))
		assert.GreaterOrEqual(t, srv.SSEGetCalls.Load(), int32(1))
	})
}

func TestMockOAuthLifecycle(t *testing.T) {
	t.Parallel()
	srv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
	c, noRedir := srv.Server.Client(), noRedirectClient(srv)
	assert.Nil(t, srv.LastAuthParams())
	assert.Nil(t, srv.LastRefreshParams())
	for path, want := range map[string]string{
		"/.well-known/oauth-protected-resource/mcp": `"resource":"` + srv.Endpoint() + `"`,
		"/.well-known/oauth-protected-resource":     `"resource":"` + srv.Server.URL + `"`,
		"/.well-known/oauth-authorization-server":   `"token_endpoint":"` + srv.Server.URL + `/token"`,
	} {
		_, _, data := doReq(t, c, http.MethodGet, srv.Server.URL+path, "", "", "")
		assert.Contains(t, string(data), want)
	}
	for _, tc := range []struct {
		body, wantSub string
		wantCode      int
	}{
		{"{not-json", "", http.StatusBadRequest},
		{`{"redirect_uris":[],"grant_types":["authorization_code","refresh_token"],"response_types":["code"],"token_endpoint_auth_method":"none","client_name":"mcp-hub"}`, "", http.StatusBadRequest},
		{`{"redirect_uris":["http://127.0.0.1/cb"],"grant_types":["authorization_code"],"response_types":["code"],"token_endpoint_auth_method":"client_secret_basic","client_name":"wrong"}`, "", http.StatusBadRequest},
		{`{"redirect_uris":["http://127.0.0.1:9999/cb"],"grant_types":["authorization_code","refresh_token"],"response_types":["code"],"token_endpoint_auth_method":"none","client_name":"mcp-hub"}`, `"dcr-client-001"`, http.StatusCreated},
	} {
		code, _, data := doReq(t, c, http.MethodPost, srv.Server.URL+"/register", tc.body, "application/json", "")
		assert.Equal(t, tc.wantCode, code)
		assert.Contains(t, string(data), tc.wantSub)
	}
	assert.Equal(t, int32(1), srv.DCRCalls.Load())
	badAuth, _, _ := doReq(t, noRedir, http.MethodGet, srv.Server.URL+"/authorize?client_id=dcr-client-001", "", "", "")
	assert.Equal(t, http.StatusBadRequest, badAuth)

	verifier := oauth2.GenerateVerifier()
	loc := mustAuthorize(t, noRedir, srv, "dcr-client-001", verifier)
	code := loc.Query().Get("code")
	require.NotEmpty(t, code)
	assert.Equal(t, "state-xyz", loc.Query().Get("state"))
	assert.Equal(t, srv.Server.URL, loc.Query().Get("iss"))
	assert.Equal(t, int32(2), srv.AuthorizeCalls.Load())
	params := srv.LastAuthParams()
	params.Set("code_challenge_method", "mutated")
	assert.Equal(t, "S256", srv.LastAuthParams().Get("code_challenge_method"))

	exBody := url.Values{"grant_type": {"authorization_code"}, "code": {code}, "client_id": {"dcr-client-001"}, "code_verifier": {verifier}, "resource": {srv.Endpoint()}}.Encode()
	tokCode, _, tokData := doReq(t, c, http.MethodPost, srv.Server.URL+"/token", exBody, formCT, "")
	require.Equal(t, http.StatusOK, tokCode)
	access1, refresh1 := srv.Tokens()
	assert.Contains(t, string(tokData), access1)
	assert.Contains(t, string(tokData), refresh1)
	assert.Equal(t, int32(1), srv.TokenCalls.Load())
	srv.SetTokens("seeded-tok", refresh1)
	gotAccess, _ := srv.Tokens()
	assert.Equal(t, "seeded-tok", gotAccess)
	mcpCode, _, _ := doReq(t, c, http.MethodPost, srv.Endpoint(), "{}", "application/json", "Bearer seeded-tok")
	assert.NotEqual(t, http.StatusUnauthorized, mcpCode)

	for _, tc := range []struct {
		name string
		form url.Values
	}{
		{
			name: "missing resource",
			form: url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refresh1}},
		},
		{
			name: "mismatched resource",
			form: url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refresh1}, "resource": {"https://other.example/mcp"}},
		},
	} {
		t.Run("refresh/"+tc.name, func(t *testing.T) {
			st, _, data := doReq(t, c, http.MethodPost, srv.Server.URL+"/token", tc.form.Encode(), formCT, "")
			assert.Equal(t, http.StatusBadRequest, st)
			assert.Contains(t, string(data), `"invalid_target"`)
			assert.Zero(t, srv.RefreshCalls.Load())
			assert.Equal(t, tc.form.Get("resource"), srv.LastRefreshParams().Get("resource"))
			gotAcc, gotRef := srv.Tokens()
			assert.Equal(t, "seeded-tok", gotAcc)
			assert.Equal(t, refresh1, gotRef)
		})
	}

	refForm := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refresh1},
		"resource":      {srv.Endpoint()},
	}
	refCode, _, _ := doReq(t, c, http.MethodPost, srv.Server.URL+"/token", refForm.Encode(), formCT, "")
	require.Equal(t, http.StatusOK, refCode)
	access2, refresh2 := srv.Tokens()
	assert.NotEqual(t, "seeded-tok", access2)
	assert.NotEqual(t, refresh1, refresh2)
	assert.Equal(t, int32(1), srv.RefreshCalls.Load())
	refParams := srv.LastRefreshParams()
	assert.Equal(t, srv.Endpoint(), refParams.Get("resource"))
	assert.Equal(t, refresh1, refParams.Get("refresh_token"))
	refParams.Set("resource", "mutated")
	assert.Equal(t, srv.Endpoint(), srv.LastRefreshParams().Get("resource"))

	for _, tc := range []struct {
		name    string
		body    string
		revoke  bool
		wantSub string
	}{
		{"replayed code", exBody, false, `"invalid_grant"`},
		{"unknown refresh token", "grant_type=refresh_token&refresh_token=wrong", false, `"invalid_grant"`},
		{"revoked refresh token", url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refresh2}, "resource": {srv.Endpoint()}}.Encode(), true, `"invalid_grant"`},
		{"unsupported grant", "grant_type=client_credentials", false, `"unsupported_grant_type"`},
		{"malformed form", "%zz", false, ""},
	} {
		t.Run("token_error/"+tc.name, func(t *testing.T) {
			srv.RevokeRefresh.Store(tc.revoke)
			st, _, data := doReq(t, c, http.MethodPost, srv.Server.URL+"/token", tc.body, formCT, "")
			assert.Equal(t, http.StatusBadRequest, st)
			assert.Contains(t, string(data), tc.wantSub)
		})
	}

	t.Run("refresh/unbound resource via SetTokens", func(t *testing.T) {
		t.Parallel()
		unbound := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
		unbound.SetTokens("seeded-access", "seeded-refresh")
		body := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {"seeded-refresh"}}.Encode()
		st, _, _ := doReq(t, unbound.Server.Client(), http.MethodPost, unbound.Server.URL+"/token", body, formCT, "")
		require.Equal(t, http.StatusOK, st)
		assert.Equal(t, int32(1), unbound.RefreshCalls.Load())
		assert.Equal(t, "seeded-refresh", unbound.LastRefreshParams().Get("refresh_token"))
		assert.Empty(t, unbound.LastRefreshParams().Get("resource"))
	})
}

func TestMockOAuthFaultsAndErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, query, wantLoc, notLoc string
		cfg                          testutil.MockOAuthMCPConfig
		wantCode                     int
	}{
		{"HangAuthorize", "redirect_uri=http://127.0.0.1/cb&state=orig", "", "", testutil.MockOAuthMCPConfig{HangAuthorize: true}, http.StatusOK},
		{"CallbackError", "redirect_uri=http://127.0.0.1/cb&state=orig", "error=access_denied&error_description=user+declined&state=orig", "", testutil.MockOAuthMCPConfig{CallbackError: "access_denied", CallbackErrorDesc: "user declined"}, http.StatusFound},
		{"CallbackError/TamperState", "redirect_uri=http://127.0.0.1/cb&state=orig", "error=access_denied&error_description=user+declined&state=tampered-state", "", testutil.MockOAuthMCPConfig{CallbackError: "access_denied", CallbackErrorDesc: "user declined", TamperState: true}, http.StatusFound},
		{"CallbackError/NoState", "redirect_uri=http://127.0.0.1/cb", "error=access_denied", "state=", testutil.MockOAuthMCPConfig{CallbackError: "access_denied"}, http.StatusFound},
		{"TamperState", "redirect_uri=http://127.0.0.1/cb&state=orig", "state=tampered-state", "", testutil.MockOAuthMCPConfig{TamperState: true}, http.StatusFound},
		{"OmitCode", "redirect_uri=http://127.0.0.1/cb&state=orig", "state=orig", "code=", testutil.MockOAuthMCPConfig{OmitCode: true}, http.StatusFound},
	} {
		t.Run("authorize/"+tc.name, func(t *testing.T) {
			t.Parallel()
			srv := testutil.NewMockOAuthMCPServer(t, tc.cfg)
			code, hdr, _ := doReq(t, noRedirectClient(srv), http.MethodGet, srv.Server.URL+"/authorize?"+tc.query, "", "", "")
			assert.Equal(t, tc.wantCode, code)
			assert.Contains(t, hdr.Get("Location"), tc.wantLoc)
			if tc.notLoc != "" {
				assert.NotContains(t, hdr.Get("Location"), tc.notLoc)
			}
		})
	}
	srv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth", ExpectedClientID: "pre-id", ExpectedClientSecret: "pre-sec"})
	noRedir, verifier := noRedirectClient(srv), oauth2.GenerateVerifier()
	for _, tc := range []struct {
		name, issued, formCID, basicAuth, ver, res, wantSub string
		wantCode                                            int
	}{
		{"client_id mismatch", "pre-id", "other", "", verifier, srv.Endpoint(), `"invalid_client"`, http.StatusBadRequest},
		{"unexpected client_id", "bad-id", "bad-id", "", verifier, srv.Endpoint(), `"invalid_client"`, http.StatusBadRequest},
		{"client_secret mismatch", "pre-id", "", "pre-id:wrong", verifier, srv.Endpoint(), `"invalid_client"`, http.StatusBadRequest},
		{"PKCE failure", "pre-id", "", "pre-id:pre-sec", "wrong-ver", srv.Endpoint(), `"invalid_grant"`, http.StatusBadRequest},
		{"resource mismatch", "pre-id", "", "pre-id:pre-sec", verifier, "https://other.example/mcp", `"invalid_target"`, http.StatusBadRequest},
		{"valid BasicAuth", "pre-id", "", "pre-id:pre-sec", verifier, srv.Endpoint(), `"access_token"`, http.StatusOK},
	} {
		t.Run("token/"+tc.name, func(t *testing.T) {
			form := url.Values{"grant_type": {"authorization_code"}, "code": {mustAuthorize(t, noRedir, srv, tc.issued, verifier).Query().Get("code")}, "client_id": {tc.formCID}, "code_verifier": {tc.ver}, "resource": {tc.res}}
			code, _, data := doReq(t, srv.Server.Client(), http.MethodPost, srv.Server.URL+"/token", form.Encode(), formCT, tc.basicAuth)
			assert.Equal(t, tc.wantCode, code)
			assert.Contains(t, string(data), tc.wantSub)
		})
	}
}

func mustAuthorize(t *testing.T, noRedir *http.Client, srv *testutil.MockOAuthMCPServer, clientID, verifier string) *url.URL {
	t.Helper()
	q := url.Values{"client_id": {clientID}, "redirect_uri": {"http://127.0.0.1:9999/cb"}, "state": {"state-xyz"}, "code_challenge": {oauth2.S256ChallengeFromVerifier(verifier)}, "code_challenge_method": {"S256"}, "resource": {srv.Endpoint()}, "scope": {"mcp:read"}}
	st, hdr, _ := doReq(t, noRedir, http.MethodGet, srv.Server.URL+"/authorize?"+q.Encode(), "", "", "")
	require.Equal(t, http.StatusFound, st)
	loc, err := url.Parse(hdr.Get("Location"))
	require.NoError(t, err)
	return loc
}

func stubClient(t *testing.T, wantURL string, status int, body string, err error) *http.Client {
	t.Helper()
	return &http.Client{Transport: testutil.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if wantURL != "" {
			assert.Equal(t, wantURL, r.URL.String())
		}
		if err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: testutil.NewTrackingReadCloser(body)}, nil
	})}
}

func noRedirectClient(srv *testutil.MockOAuthMCPServer) *http.Client {
	return &http.Client{Transport: srv.Server.Client().Transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func doReq(t *testing.T, c *http.Client, method, rawURL, body, ct, auth string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, rawURL, strings.NewReader(body))
	require.NoError(t, err)
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	if strings.HasPrefix(auth, "Bearer ") {
		req.Header.Set("Authorization", auth)
	} else if u, p, ok := strings.Cut(auth, ":"); ok {
		req.SetBasicAuth(u, p)
	}
	resp, err := c.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, resp.Header, data
}

func extractText(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	require.NotNil(t, res)
	require.NotEmpty(t, res.Content)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok)
	return tc.Text
}

func waitCh[T any](ctx context.Context, t *testing.T, ch <-chan T, label string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s", label)
		var zero T
		return zero
	}
}

type recordingTB struct {
	testing.TB
	mu   sync.Mutex
	logs []string
}

func (r *recordingTB) Logf(format string, args ...any) {
	r.mu.Lock()
	r.logs = append(r.logs, fmt.Sprintf(format, args...))
	r.mu.Unlock()
}

func (r *recordingTB) joinedLogs() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.logs, "\n")
}
