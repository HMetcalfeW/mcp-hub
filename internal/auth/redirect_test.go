package auth

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// tokenServers are a token endpoint behind TLS that redirects, and the places
// it can send the client.
type tokenServers struct {
	endpoint *httptest.Server
	to       map[string]string // by case
	client   *http.Client

	mu       sync.Mutex
	received []string // the path and body of what reached anything but /token
}

func newTokenServers(t *testing.T, status int, target string) *tokenServers {
	t.Helper()
	s := &tokenServers{}
	record := func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.received = append(s.received, r.URL.Path+" "+string(body))
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"new","token_type":"Bearer"}`)
	}
	other := httptest.NewTLSServer(http.HandlerFunc(record))
	t.Cleanup(other.Close)
	plain := httptest.NewServer(http.HandlerFunc(record))
	t.Cleanup(plain.Close)
	// Sends the client back to where it came from.
	back := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.received = append(s.received, "left")
		s.mu.Unlock()
		http.Redirect(w, r, s.endpoint.URL+"/moved", status)
	}))
	t.Cleanup(back.Close)

	s.endpoint = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			http.Redirect(w, r, s.to[target], status)
			return
		}
		record(w, r)
	}))
	t.Cleanup(s.endpoint.Close)
	s.to = map[string]string{
		"the same path": "/token?again=1",
		"another path":  "/moved",
		"another port":  other.URL + "/moved",
		"https to http": plain.URL + "/moved",
		"away and back": back.URL + "/moved",
	}
	if target == "the same path" {
		// The second request has to be told apart from the first.
		s.to[target] = "/token/"
	}
	s.client = s.endpoint.Client()
	return s
}

// The token requests follow a redirect within their origin and no other.
var redirectCases = map[string]bool{
	"the same path": true, "another path": true,
	"another port": false, "https to http": false, "away and back": false,
}

// These turn a POST into a GET, so no token request follows them.
func TestTokenRefreshKeepsItsMethod(t *testing.T) {
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		s := newTokenServers(t, status, "another path")
		source, err := NewPersistingTokenSource(nil, TokenRecord{
			Server: "srv", TokenURL: s.endpoint.URL + "/token", ClientID: "client",
			Token: &oauth2.Token{AccessToken: "old", RefreshToken: "r", Expiry: time.Now().Add(-time.Hour)},
		}, s.client, nil)
		require.NoError(t, err)

		_, err = source.Token()
		require.ErrorIs(t, err, ErrAuthRequired)
		s.mu.Lock()
		assert.Empty(t, s.received, status)
		s.mu.Unlock()
	}
}

func TestTokenRefreshRedirects(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		for target, followed := range redirectCases {
			for _, resource := range []string{"", "https://mcp.example.com/mcp"} {
				t.Run(fmt.Sprintf("%d/%s/resource=%q", status, target, resource), func(t *testing.T) {
					s := newTokenServers(t, status, target)
					source, err := NewPersistingTokenSource(nil, TokenRecord{
						Server:   "srv",
						Resource: resource,
						TokenURL: s.endpoint.URL + "/token",
						ClientID: "client",
						Token: &oauth2.Token{
							AccessToken:  "old",
							RefreshToken: "refresh-secret",
							Expiry:       time.Now().Add(-time.Hour),
						},
					}, s.client, nil)
					require.NoError(t, err)

					token, err := source.Token()
					s.mu.Lock()
					defer s.mu.Unlock()
					if !followed {
						require.ErrorIs(t, err, ErrAuthRequired)
						assert.NotContains(t, err.Error(), "refresh-secret")
						assert.Empty(t, s.received)
						return
					}
					require.NoError(t, err)
					assert.Equal(t, "new", token.AccessToken)
					require.Len(t, s.received, 1)
					assert.Contains(t, s.received[0], "refresh_token=refresh-secret")
					if resource != "" {
						assert.Contains(t, s.received[0], "resource=")
					}
				})
			}
		}
	}
}
