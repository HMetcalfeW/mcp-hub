package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// namingServer is an MCP server that names a resource metadata document. Its
// origin answers 404 to all else, which is where go-sdk looks for a sign-in
// server when it does not use the document.
type namingServer struct {
	path     string // of the MCP endpoint, with its query
	document string // path of the document the server names; "" names none
	resource string // in the document; a leading "/" is on this server
	sse      bool
}

func (s namingServer) signIn(t *testing.T) (base string, err error) {
	t.Helper()
	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, _, _ := strings.Cut(s.path, "?")
		switch r.URL.Path {
		case path:
			if s.sse && r.Method == http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			challenge := "Bearer"
			if s.document != "" {
				challenge += ` resource_metadata="` + ts.URL + s.document + `"`
			}
			w.Header().Set("WWW-Authenticate", challenge)
			w.WriteHeader(http.StatusUnauthorized)
		case s.document:
			resource := s.resource
			if strings.HasPrefix(resource, "/") {
				resource = ts.URL + resource
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"resource": resource, "authorization_servers": []string{ts.URL + "/as"}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err = Login(ctx, LoginOptions{
		Server: "srv", Endpoint: ts.URL + s.path, NoBrowser: true,
		Store: NewFileStore(filepath.Join(t.TempDir(), "tokens.json")),
	})
	return ts.URL, err
}

func TestLoginSaysWhyTheResourceMetadataCannotBeUsed(t *testing.T) {
	for name, sse := range map[string]bool{"streamable": false, "legacy sse": true} {
		t.Run(name, func(t *testing.T) {
			base, err := namingServer{path: "/mcp", document: "/prm", resource: "https://other.test/mcp", sse: sse}.signIn(t)

			require.ErrorContains(t, err, `the resource metadata the server named cannot be used: `+
				`got metadata resource "https://other.test/mcp", want "`+base+`/mcp"; `)
			assert.ErrorContains(t, err, "registration failed with status 404")
		})
	}
}

func TestLoginAddsNothingAboutResourceMetadataItCanUse(t *testing.T) {
	for name, s := range map[string]namingServer{
		"a good document": {path: "/mcp", document: "/prm", resource: "/mcp"},
		"none named":      {path: "/mcp"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := s.signIn(t)

			require.ErrorContains(t, err, "registration failed with status 404")
			assert.NotContains(t, err.Error(), "resource metadata")
		})
	}
}

// The document's address and the two resources can repeat the server's own path.
func TestLoginKeepsTheKeyOutOfWhatItSaysAboutResourceMetadata(t *testing.T) {
	for name, resource := range map[string]string{
		"another host":            "https://other.test/mcp",
		"the same host, one more": "/p-K3yPath/mcp/",
	} {
		t.Run(name, func(t *testing.T) {
			base, err := namingServer{
				path:     "/p-K3yPath/mcp?api_key=K3yQuery",
				document: "/.well-known/oauth-protected-resource/p-K3yPath/mcp",
				resource: resource,
			}.signIn(t)

			require.ErrorContains(t, err, "cannot be used: ")
			assert.NotContains(t, err.Error(), "K3y")
			if strings.HasPrefix(resource, "/") {
				// Cut to their hosts, the two would read the same.
				assert.ErrorContains(t, err, `cannot be used: metadata resource "`+base+`" differs from the expected one after the host; `)
			}
		})
	}
}

// A canceled sign-in cannot read the document again, and says nothing about it.
func TestACanceledLoginDoesNotBlameTheResourceMetadata(t *testing.T) {
	mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	_, err := Login(ctx, LoginOptions{
		Server:      "srv",
		Endpoint:    mock.Endpoint(),
		Store:       NewFileStore(filepath.Join(t.TempDir(), "tokens.json")),
		HTTPClient:  mock.Server.Client(),
		OpenBrowser: func(context.Context, string) error { cancel(); return nil },
	})

	require.ErrorIs(t, err, context.Canceled)
	assert.NotContains(t, err.Error(), "resource metadata")
}

// The second read keeps go-sdk's redirect checks, as the first did, though the
// sign-in has set the rule for token requests by then.
func TestResourceMetadataIsReadAgainUnderTheSameRedirectChecks(t *testing.T) {
	// The exchange of the code fails, so the sign-in gets as far as that rule.
	s := newSignInServer(t, &signInServer{prmTo: "/prm2", redirect: http.StatusFound, to: "/moved-token"})

	err := signIn(t, s)

	require.ErrorContains(t, err, "cannot be used: ")
	require.ErrorContains(t, err, "token exchange failed")
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, request := range s.moved {
		assert.NotContains(t, request, "/prm2")
	}
}
