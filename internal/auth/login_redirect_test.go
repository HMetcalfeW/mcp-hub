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
	prmTo    string // where the resource metadata is redirected
	tls      bool
	expired  bool // the exchange answers with a token that is already stale
	client   *http.Client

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
	case "/token/", "/moved-token":
		body, _ := io.ReadAll(r.Body)
		s.record(r, string(body))
		writeJSON(http.StatusOK, map[string]any{"access_token": "a", "token_type": "Bearer"})
	case "/mcp2":
		w.Header().Set("WWW-Authenticate", `Bearer resource_metadata="`+s.url+`/prm"`)
		w.WriteHeader(http.StatusUnauthorized)
	case "/prm":
		if s.prmTo != "" {
			http.Redirect(w, r, s.prmTo, http.StatusTemporaryRedirect)
			return
		}
		fallthrough
	case "/prm2":
		if r.URL.Path == "/prm2" {
			s.record(r, "")
		}
		writeJSON(http.StatusOK, map[string]any{"resource": s.url + "/mcp", "authorization_servers": []string{s.url}})
	case "/.well-known/oauth-authorization-server":
		writeJSON(http.StatusOK, map[string]any{
			"issuer": s.url, "authorization_endpoint": s.url + "/authorize", "token_endpoint": s.url + "/token",
			"response_types_supported": []string{"code"}, "code_challenge_methods_supported": []string{"S256"},
			"token_endpoint_auth_methods_supported": []string{"client_secret_post"},
		})
	case "/token":
		if s.expired && r.PostFormValue("grant_type") == "authorization_code" {
			writeJSON(http.StatusOK, map[string]any{"access_token": "a", "token_type": "Bearer", "refresh_token": "r", "expires_in": 1})
			return
		}
		if s.redirect != 0 {
			http.Redirect(w, r, s.to, s.redirect)
			return
		}
		writeJSON(http.StatusOK, map[string]any{"access_token": "a", "token_type": "Bearer", "refresh_token": "r"})
	default:
		body, _ := io.ReadAll(r.Body)
		s.record(r, string(body))
		writeJSON(http.StatusOK, map[string]any{"access_token": "a", "token_type": "Bearer"})
	}
}

func (s *signInServer) record(r *http.Request, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.moved = append(s.moved, r.Method+" "+r.URL.Path+" "+body)
}

func signIn(t *testing.T, s *signInServer) error {
	t.Helper()
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err := Login(ctx, LoginOptions{
		Server: "srv", Endpoint: s.url + "/mcp", Store: store,
		ClientID: "client", ClientSecret: "client-secret", HTTPClient: s.client,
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
	ts := httptest.NewUnstartedServer(s)
	if s.tls {
		ts.StartTLS()
		s.client = ts.Client()
	} else {
		ts.Start()
	}
	t.Cleanup(ts.Close)
	s.url = ts.URL
	return s
}

func TestCodeExchangeRedirects(t *testing.T) {
	for _, sse := range []bool{false, true} {
		for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			for _, target := range []string{"another path", "another port", "https to http", "away and back"} {
				t.Run(fmt.Sprintf("sse=%v/%d to %s", sse, status, target), func(t *testing.T) {
					secure := target == "https to http"
					other := newSignInServer(t, &signInServer{})
					s := newSignInServer(t, &signInServer{sseOnly: sse, tls: secure, redirect: status, to: "/moved-token"})
					switch target {
					case "another port", "https to http":
						s.to = other.url + "/moved-token"
					case "away and back":
						back := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							other.record(r, "")
							http.Redirect(w, r, s.url+"/moved-token", status)
						}))
						t.Cleanup(back.Close)
						s.to = back.URL + "/token"
					}

					err := signIn(t, s)
					assert.Empty(t, other.moved)
					if target == "another path" {
						require.NoError(t, err)
						require.Len(t, s.moved, 1)
						assert.Contains(t, s.moved[0], "code=the-code")
						assert.Contains(t, s.moved[0], "code_verifier=")
						return
					}
					require.ErrorContains(t, err, "token exchange failed")
					assert.NotContains(t, err.Error(), "client-secret")
					assert.Empty(t, s.moved)
				})
			}
		}
	}
}

// A token that is stale when it arrives is refreshed during sign-in, with the
// sign-in's own client.
func TestRefreshDuringSignInStaysOnItsOrigin(t *testing.T) {
	other := newSignInServer(t, &signInServer{})
	s := newSignInServer(t, &signInServer{expired: true, redirect: http.StatusTemporaryRedirect})
	s.to = other.url + "/moved-token"
	_ = signIn(t, s)
	assert.Empty(t, other.moved)
}

func TestCodeExchangeKeepsItsMethod(t *testing.T) {
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		s := newSignInServer(t, &signInServer{redirect: status, to: "/moved-token"})
		require.ErrorContains(t, signIn(t, s), "token exchange failed")
		s.mu.Lock()
		assert.Empty(t, s.moved, status)
		s.mu.Unlock()
	}
}

func TestSSEProbeStaysOnItsOrigin(t *testing.T) {
	other := newSignInServer(t, &signInServer{sseOnly: true})
	s := newSignInServer(t, &signInServer{sseOnly: true, probeTo: other.url + "/mcp"})
	require.ErrorContains(t, signIn(t, s), "returned HTTP 307 during OAuth discovery")

	require.NoError(t, signIn(t, newSignInServer(t, &signInServer{sseOnly: true, probeTo: "/mcp2"})))
}

// go-sdk refuses a discovery redirect into a loopback address. The rule for
// token requests, set before discovery, would take that check's place.
func TestDiscoveryKeepsGoSDKsRedirectChecks(t *testing.T) {
	s := newSignInServer(t, &signInServer{prmTo: "/prm2"})
	_ = signIn(t, s)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, request := range s.moved {
		assert.NotContains(t, request, "/prm2")
	}
}
