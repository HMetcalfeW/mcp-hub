package auth

import (
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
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
	path     string   // of the MCP endpoint, with its query
	document string   // what the challenge names: a path here or a whole address; "" names none
	second   string   // what a second Bearer challenge names
	resource string   // in the document; a leading "/" is on this server
	issuers  []string // the document's authorization_servers; nil is this server's /as
	body     string   // the whole document, in place of one made of the two above
	// contentType is that of body; "" is JSON.
	contentType string

	answer    string // the origin is a sign-in server too, and sends this error back
	interrupt bool   // the person interrupts while the document is read again
	sse       bool
}

func (s namingServer) signIn(t *testing.T) (base string, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var reads atomic.Int32
	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, _, _ := strings.Cut(s.path, "?")
		writeJSON := func(v any) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(v)
		}
		switch r.URL.Path {
		case path:
			if s.sse && r.Method == http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			var challenges []string
			for _, document := range []string{s.document, s.second} {
				if strings.HasPrefix(document, "/") {
					document = ts.URL + document
				}
				if document != "" {
					challenges = append(challenges, `Bearer resource_metadata="`+document+`"`)
				}
			}
			if challenges == nil {
				challenges = []string{"Bearer"}
			}
			w.Header()["Www-Authenticate"] = challenges
			w.WriteHeader(http.StatusUnauthorized)
		case s.document:
			if s.interrupt && reads.Add(1) == 2 {
				cancel()
				<-r.Context().Done()
				return
			}
			if s.body != "" {
				w.Header().Set("Content-Type", cmp.Or(s.contentType, "application/json"))
				_, _ = io.WriteString(w, s.body)
				return
			}
			resource, issuers := s.resource, s.issuers
			if strings.HasPrefix(resource, "/") {
				resource = ts.URL + resource
			}
			if issuers == nil {
				issuers = []string{ts.URL + "/as"}
			}
			writeJSON(map[string]any{"resource": resource, "authorization_servers": issuers})
		case "/.well-known/oauth-authorization-server":
			if s.answer == "" {
				http.NotFound(w, r)
				return
			}
			writeJSON(map[string]any{
				"issuer": ts.URL, "authorization_endpoint": ts.URL + "/authorize", "token_endpoint": ts.URL + "/token",
				"response_types_supported": []string{"code"}, "code_challenge_methods_supported": []string{"S256"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)

	opts := LoginOptions{
		Server: "srv", Endpoint: ts.URL + s.path, NoBrowser: true,
		Store: NewFileStore(filepath.Join(t.TempDir(), "tokens.json")),
	}
	if s.answer != "" {
		opts.ClientID, opts.NoBrowser = "client", false
		opts.OpenBrowser = func(ctx context.Context, rawURL string) error {
			u, err := url.Parse(rawURL)
			if err != nil {
				return err
			}
			back := url.Values{"error": {s.answer}, "state": {u.Query().Get("state")}}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.Query().Get("redirect_uri")+"?"+back.Encode(), nil)
			if err != nil {
				return err
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			return resp.Body.Close()
		}
	}
	_, err = Login(ctx, opts)
	return ts.URL, err
}

func TestLoginSaysWhyTheResourceMetadataCannotBeUsed(t *testing.T) {
	for name, sse := range map[string]bool{"streamable": false, "legacy sse": true} {
		t.Run(name, func(t *testing.T) {
			base, err := namingServer{path: "/mcp", document: "/prm", resource: "https://other.test/mcp", sse: sse}.signIn(t)

			require.ErrorContains(t, err, `the resource metadata the server named cannot be used: `+
				`got metadata resource "https://other.test", want "`+base+`"; `)
			assert.ErrorContains(t, err, "registration failed with status 404")
		})
	}
}

func TestLoginAddsNothingAboutResourceMetadataItCanUse(t *testing.T) {
	for name, s := range map[string]namingServer{
		"a good document": {path: "/mcp", document: "/prm", resource: "/mcp"},
		"none named":      {path: "/mcp"},
		// go-sdk takes the first of two.
		"a good document, then one that is not there": {path: "/mcp", document: "/prm", second: "/gone", resource: "/mcp"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := s.signIn(t)

			require.ErrorContains(t, err, "registration failed with status 404")
			assert.NotContains(t, err.Error(), "resource metadata")
		})
	}
}

// The document's address, what it holds and the reason go-sdk gives can each
// repeat the server's own path and query.
func TestLoginKeepsTheKeyOutOfWhatItSaysAboutResourceMetadata(t *testing.T) {
	const endpoint = "/p-K3yPath/mcp?api_key=K3yQuery"
	const document = "/.well-known/oauth-protected-resource/p-K3yPath/mcp"
	const notJSON = "it is not the JSON expected"
	for name, tc := range map[string]struct {
		server namingServer
		says   string // what is left of the reason
	}{
		"a document over http":            {namingServer{document: "http://mcp.example" + document}, `URL "http://mcp.example" does not use HTTPS`},
		"a document on a private address": {namingServer{document: "https://10.0.0.5" + document}, `URL "https://10.0.0.5" refers to a non-public address`},
		"a document with a query":         {namingServer{document: "http://mcp.example/prm?k=K3yOther"}, `URL "http://mcp.example" does not use HTTPS`},
		"the same path on another host":   {namingServer{resource: "https://other.test/p-K3yPath/mcp"}, `got metadata resource "https://other.test", want "`},
		"another path on this host":       {namingServer{resource: "/p-K3yPath/other"}, `differs from the expected one after the host`},
		"the same host, one slash more":   {namingServer{resource: "/p-K3yPath/mcp/"}, `differs from the expected one after the host`},
		"a sign-in server over http": {
			namingServer{resource: endpoint, issuers: []string{"http://mcp.example/p-K3yPath"}},
			`authorization_servers[0]: URL "http://mcp.example" does not use HTTPS`,
		},
		"an address where a list is due": {namingServer{body: `{"authorization_servers":"https://mcp.example/p-K3yPath"}`}, notJSON},
		"a document that is not JSON":    {namingServer{body: `{"resource" "https://mcp.example/p-K3yPath"}`}, notJSON},
		"an address in the content type": {
			namingServer{body: "x", contentType: `text/html; url="https://mcp.example/p-K3yPath"`}, `bad content type "text/html"; `,
		},
		"a document address that cannot be parsed": {namingServer{document: "https://{K3yHost}/prm"}, "metadataURL: parse: not a valid URL; "},
	} {
		t.Run(name, func(t *testing.T) {
			s := tc.server
			s.path = endpoint
			if s.document == "" {
				s.document = document
			}

			_, err := s.signIn(t)

			require.ErrorContains(t, err, "cannot be used: ")
			assert.NotContains(t, err.Error(), "K3y")
			require.ErrorContains(t, err, tc.says)
			assert.ErrorContains(t, err, "failed to register client", "the login's own error")
		})
	}
}

// A server that is its own sign-in server can name a wrong document and still
// sign people in. Its own error then says nothing about the document.
func TestLoginDoesNotBlameTheResourceMetadataForTheSignInServersError(t *testing.T) {
	_, err := namingServer{path: "/mcp", document: "/prm", resource: "/", answer: "access_denied"}.signIn(t)

	require.ErrorContains(t, err, `authorization server returned error "access_denied"`)
	assert.NotContains(t, err.Error(), "resource metadata")
}

func TestAnInterruptWhileTheResourceMetadataIsReadAgainDoesNotBlameIt(t *testing.T) {
	_, err := namingServer{path: "/mcp", document: "/prm", resource: "https://other.test/mcp", interrupt: true}.signIn(t)

	require.ErrorContains(t, err, "registration failed with status 404")
	assert.NotContains(t, err.Error(), "resource metadata")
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
