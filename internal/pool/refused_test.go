package pool

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
)

type askedSource struct {
	fixedToken
	asked atomic.Int32
}

func (s *askedSource) Rejected(context.Context, string, auth.Rejection) error {
	s.asked.Add(1)
	return nil
}

// A source may answer every Rejected with "sign in again". A plain 403 on a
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
			source := &askedSource{fixedToken: "tok"}
			p := newTestPool(t, Options{Tokens: func(UpstreamSpec) auth.TokenSource {
				return source
			}})
			u, err := p.Acquire(context.Background(), "s1", "", UpstreamSpec{
				Name: "oauth-test", Transport: TransportHTTP, URL: ts.URL, Auth: cmp.Or(tc.auth, AuthOAuth),
			})
			require.NoError(t, err)

			_, err = u.CallTool(context.Background(), "refused", nil)
			require.ErrorIs(t, err, tc.want)
			// A request for more scopes is still the source's to answer.
			assert.Equal(t, tc.challenge != "", source.asked.Load() > 0)
			if errors.Is(tc.want, auth.ErrForbidden) {
				require.NotErrorIs(t, err, auth.ErrAuthRequired)
				assert.LessOrEqual(t, strings.Count(err.Error(), "rejected by transport"), 1, err.Error())
				_, err = u.CallTool(context.Background(), "ping_tool", nil)
				require.NoError(t, err)
			}
		})
	}
}

// A list refused with a plain 403 while connecting is the error that Acquire
// gives, with a token or without a refusal of one. A refusal that the pool gets
// past does not become the error of a later failure.
func TestListRefusedWhileConnecting(t *testing.T) {
	tests := []struct {
		name      string
		tool      bool
		answers   map[string][]int // per method, request by request; 0 is the server's own answer
		want      string
		forbidden bool
	}{
		{name: "one list is refused", tool: true, answers: map[string][]int{"prompts/list": {403}}, want: "prompts/list", forbidden: true},
		// An empty tool list is read a second time, and that one may fail.
		{name: "a refusal got past", answers: map[string][]int{"tools/list": {0, 403}, "prompts/list": {500}}, want: "list prompts"},
	}
	for _, tc := range tests {
		for _, mode := range []string{AuthOAuth, AuthBearer} {
			t.Run(tc.name+" "+mode, func(t *testing.T) {
				server := mcp.NewServer(&mcp.Implementation{Name: "x", Version: "1"}, &mcp.ServerOptions{
					Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}, Prompts: &mcp.PromptCapabilities{}},
				})
				if tc.tool {
					server.AddTool(&mcp.Tool{Name: "t", InputSchema: map[string]any{"type": "object"}}, nil)
				}
				handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server },
					&mcp.StreamableHTTPOptions{Stateless: true})
				var mu sync.Mutex
				asked := map[string]int{}
				ts := newTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(body))
					var msg struct{ Method string }
					_ = json.Unmarshal(body, &msg)
					mu.Lock()
					n := asked[msg.Method]
					asked[msg.Method]++
					mu.Unlock()
					if all := tc.answers[msg.Method]; len(all) > 0 {
						if status := all[min(n, len(all)-1)]; status != 0 {
							w.WriteHeader(status)
							return
						}
					}
					handler.ServeHTTP(w, r)
				}))
				opts := Options{EnvLookup: func(string) (string, bool) { return "tok", true }}
				opts.Tokens = oauthTokens(opts, fixedToken("tok"))
				spec := UpstreamSpec{Name: "s", Transport: TransportHTTP, URL: ts.URL, Auth: mode}
				if mode == AuthBearer {
					spec.AuthEnv = "TOK"
				}

				_, err := newTestPool(t, opts).Acquire(context.Background(), "s1", "", spec)
				require.ErrorContains(t, err, tc.want)
				assert.Equal(t, tc.forbidden, errors.Is(err, auth.ErrForbidden), err)
			})
		}
	}
}
