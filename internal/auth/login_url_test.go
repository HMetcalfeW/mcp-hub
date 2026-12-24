package auth

import (
	"net/http"
	"net/http/httptest"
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

	for name, c := range map[string]struct{ base, says string }{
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
