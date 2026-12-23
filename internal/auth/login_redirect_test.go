package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// signInServer is an MCP server and its authorization server in one.
type signInServer struct {
	url      string
	redirect int    // status of the token endpoint; 0 issues a token
	to       string // where it redirects
	sseOnly  bool
	probeTo  string // where the SSE probe is redirected

	mu    sync.Mutex
	moved []string // what reached the redirect's target on this server
}

func (s *signInServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	writeJSON := func(status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	switch r.URL.Path {
	case "/mcp":
		switch {
		case s.sseOnly && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		case s.probeTo != "":
			http.Redirect(w, r, s.probeTo, http.StatusTemporaryRedirect)
			return
		}
		w.Header().Set("WWW-Authenticate", `Bearer resource_metadata="`+s.url+`/prm"`)
		w.WriteHeader(http.StatusUnauthorized)
	case "/prm":
		writeJSON(http.StatusOK, map[string]any{"resource": s.url + "/mcp", "authorization_servers": []string{s.url}})
	case "/.well-known/oauth-authorization-server":
		writeJSON(http.StatusOK, map[string]any{
			"issuer": s.url, "authorization_endpoint": s.url + "/authorize", "token_endpoint": s.url + "/token",
			"response_types_supported": []string{"code"}, "code_challenge_methods_supported": []string{"S256"},
			"token_endpoint_auth_methods_supported": []string{"client_secret_post"},
		})
	case "/token":
		if s.redirect != 0 {
			http.Redirect(w, r, s.to, s.redirect)
			return
		}
		writeJSON(http.StatusOK, map[string]any{"access_token": "a", "token_type": "Bearer", "refresh_token": "r"})
	default:
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.moved = append(s.moved, r.Method+" "+r.URL.Path+" "+string(body))
		s.mu.Unlock()
		writeJSON(http.StatusOK, map[string]any{"access_token": "a", "token_type": "Bearer"})
	}
}

func signIn(t *testing.T, s *signInServer) error {
	t.Helper()
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err := Login(ctx, LoginOptions{
		Server: "srv", Endpoint: s.url + "/mcp", Store: store,
		ClientID: "client", ClientSecret: "client-secret",
		OpenBrowser: func(ctx context.Context, rawURL string) error {
			u, err := url.Parse(rawURL)
			if err != nil {
				return err
			}
			back := u.Query().Get("redirect_uri") + "?code=the-code&state=" + url.QueryEscape(u.Query().Get("state"))
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, back, nil)
			if err != nil {
				return err
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			return resp.Body.Close()
		},
	})
	return err
}

func newSignInServer(t *testing.T, s *signInServer) *signInServer {
	t.Helper()
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	s.url = ts.URL
	return s
}

func TestCodeExchangeFollowsNoRedirect(t *testing.T) {
	for _, sse := range []bool{false, true} {
		// The setup signs in when the token endpoint does not redirect.
		require.NoError(t, signIn(t, newSignInServer(t, &signInServer{sseOnly: sse})))

		for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			for _, target := range []string{"another origin", "the same origin"} {
				t.Run(fmt.Sprintf("sse=%v/%d to %s", sse, status, target), func(t *testing.T) {
					other := newSignInServer(t, &signInServer{})
					s := newSignInServer(t, &signInServer{sseOnly: sse, redirect: status, to: "/elsewhere"})
					if target == "another origin" {
						s.to = other.url + "/elsewhere"
					}
					err := signIn(t, s)
					require.ErrorContains(t, err, "token exchange failed")
					assert.NotContains(t, err.Error(), "client-secret")
					assert.Empty(t, s.moved)
					assert.Empty(t, other.moved)
				})
			}
		}
	}
}

func TestSSEProbeStaysOnItsOrigin(t *testing.T) {
	other := newSignInServer(t, &signInServer{sseOnly: true})
	s := newSignInServer(t, &signInServer{sseOnly: true, probeTo: other.url + "/mcp"})
	require.ErrorContains(t, signIn(t, s), "returned HTTP 307 during OAuth discovery")
}
