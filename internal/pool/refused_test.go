package pool

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

type askedHandler struct {
	*countingOAuthHandler
	asked atomic.Int32
}

func (h *askedHandler) Authorize(ctx context.Context, req *http.Request, resp *http.Response) error {
	h.asked.Add(1)
	return h.countingOAuthHandler.Authorize(ctx, req, resp)
}

// A handler may answer every Authorize with "sign in again". A plain 403 on a
// connected server must not reach it.
func TestConnectedPlainForbiddenIsNotAboutTheToken(t *testing.T) {
	challenge := `Bearer error="insufficient_scope"`
	tests := []struct {
		name      string
		legacySSE bool
		auth      string
		challenge string
		want      error
	}{
		{name: "streamable", want: auth.ErrForbidden},
		{name: "legacy sse", legacySSE: true, want: auth.ErrForbidden},
		{name: "streamable without auth", auth: AuthNone, want: auth.ErrForbidden},
		{name: "legacy sse without auth", legacySSE: true, auth: AuthNone, want: auth.ErrForbidden},
		{name: "streamable scope", challenge: challenge, want: auth.ErrAuthRequired},
		{name: "legacy sse scope", legacySSE: true, challenge: challenge, want: auth.ErrAuthRequired},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := newTestHTTPMCPServer(nil)
			getServer := func(*http.Request) *mcp.Server { return server }
			var inner http.Handler = mcp.NewStreamableHTTPHandler(getServer, nil)
			if tc.legacySSE {
				sse := mcp.NewSSEHandler(getServer, nil)
				inner = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "" {
						w.WriteHeader(http.StatusMethodNotAllowed)
						return
					}
					sse.ServeHTTP(w, r)
				})
			}
			ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					body, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(body))
					if bytes.Contains(body, []byte(`"name":"refused"`)) {
						if tc.challenge != "" {
							w.Header().Set("WWW-Authenticate", tc.challenge)
						}
						w.WriteHeader(http.StatusForbidden)
						return
					}
				}
				inner.ServeHTTP(w, r)
			}))
			handler := &askedHandler{countingOAuthHandler: &countingOAuthHandler{token: "tok"}}
			p := newTestPool(t, Options{OAuthHandlerFactory: func(UpstreamSpec) mcpauth.OAuthHandler {
				return handler
			}})
			u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
				Name: "oauth-test", Transport: TransportHTTP, URL: ts.URL, Auth: cmp.Or(tc.auth, AuthOAuth),
			})
			require.NoError(t, err)

			_, err = u.CallTool(context.Background(), "refused", nil)
			require.ErrorIs(t, err, tc.want)
			// A request for more scopes is still the handler's to answer.
			assert.Equal(t, tc.challenge != "", handler.asked.Load() > 0)
			if errors.Is(tc.want, auth.ErrForbidden) {
				require.NotErrorIs(t, err, auth.ErrAuthRequired)
				assert.LessOrEqual(t, strings.Count(err.Error(), "rejected by transport"), 1, err.Error())
				_, err = u.CallTool(context.Background(), "ping_tool", nil)
				require.NoError(t, err)
			}
		})
	}
}
