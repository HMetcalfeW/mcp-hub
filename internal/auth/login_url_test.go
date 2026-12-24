package auth

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What signing in fails with is printed, and the address can hold a key.
func TestLoginKeepsTheKeyInAnAddressOutOfItsError(t *testing.T) {
	refused := httptest.NewServer(http.NotFoundHandler())
	refused.Close()
	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "/%zz"+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirecting.Close)
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Location", "/%zz"+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(fallback.Close)

	looping := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(looping.Close)

	// With no resource metadata, the issuer is looked for at the server's own
	// address, query and all.
	var issuer *httptest.Server
	issuer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/oauth-authorization-server":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"issuer":%q,"authorization_endpoint":%q,"token_endpoint":%q,`+
				`"code_challenge_methods_supported":["S256"]}`, issuer.URL, issuer.URL+"/a", issuer.URL+"/t")
		case "/p-K3yPath/mcp":
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(issuer.Close)

	for name, c := range map[string]struct{ base, says string }{
		"an issuer that does not match":  {issuer.URL, "differs from the expected one after the host"},
		"refused":                        {refused.URL, refused.URL},
		"a Location that does not parse": {redirecting.URL, "Location header"},
		"redirects for ever, to a path":  {looping.URL, "redirects"},
		"legacy sse":                     {fallback.URL, "Location header"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Login(t.Context(), LoginOptions{
				Server:    "keyed",
				Endpoint:  c.base + "/p-K3yPath/mcp?api_key=K3yQuery",
				Store:     NewFileStore(t.TempDir() + "/tokens.json"),
				NoBrowser: true,
			})
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "K3y")
			assert.Contains(t, err.Error(), c.says)
		})
	}
}

func TestIssuersOnDifferentHostsAreBothShown(t *testing.T) {
	const says = `metadata issuer "http://other.test" does not match issuer URL "http://h.test"`

	got := redactErrorURLs(errors.New(says[:len(says)-1]+`/p/K3y"`), "http://h.test/p/K3y")

	assert.EqualError(t, got, says)
}

func TestATokenEndpointsErrorKeepsTheKeyOut(t *testing.T) {
	sent := &url.Error{Op: "Post", URL: "http://h/K3y", Err: errors.New(
		`failed to parse Location header "/K3y%zz": parse "/K3y%zz": invalid URL escape "%zz"`)}

	got := classifyRefresh(sent, Credential{})

	assert.Equal(t, "no answer from the token endpoint: failed to parse the Location header", got.reason)
}
