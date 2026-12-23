package auth

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

func TestTokenRefreshFollowsNoRedirect(t *testing.T) {
	var reached atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		body, _ := io.ReadAll(r.Body)
		t.Errorf("the other server received %s", body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"a","token_type":"Bearer"}`)
	}))
	t.Cleanup(other.Close)

	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		for _, resource := range []string{"", "https://mcp.example.com/mcp"} {
			t.Run(fmt.Sprintf("%d/resource=%q", status, resource), func(t *testing.T) {
				token := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, other.URL+"/token", status)
				}))
				t.Cleanup(token.Close)

				source, err := NewPersistingTokenSource(nil, TokenRecord{
					Server:   "srv",
					Resource: resource,
					TokenURL: token.URL,
					ClientID: "client",
					Token: &oauth2.Token{
						AccessToken:  "old",
						RefreshToken: "refresh-secret",
						Expiry:       time.Now().Add(-time.Hour),
					},
				}, nil, nil)
				require.NoError(t, err)

				_, err = source.Token()
				require.ErrorIs(t, err, ErrAuthRequired)
				assert.NotContains(t, err.Error(), "refresh-secret")
				assert.Zero(t, reached.Load())
			})
		}
	}
}
