package auth

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// overtakenStore lets another caller run between the handler's read of a record
// and its use of it, as far as the handler's lock allows.
type overtakenStore struct {
	*FileStore
	afterRead func()
}

func (s *overtakenStore) Get(server string) (*TokenRecord, error) {
	rec, err := s.FileStore.Get(server)
	if f := s.afterRead; f != nil {
		s.afterRead = nil
		f()
	}
	return rec, err
}

// A rotating authorization server rejects a refresh token sent twice, and may
// then revoke the sign-in. Two things prevent it here: the handler reads under
// its lock, and a refresh reads the store again under the credential's lock
// before it sends. Either one alone passes this test, which fails only without
// both; TestRefresherIgnoresAnOlderRead covers the second.
func TestOAuthHandlerNeverSendsAUsedRefreshToken(t *testing.T) {
	t.Parallel()

	var refreshes, reuses atomic.Int32
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.FormValue("refresh_token") != "first" || refreshes.Add(1) > 1 {
			reuses.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "fresh", "token_type": "Bearer", "refresh_token": "second", "expires_in": 3600,
		})
	}))
	t.Cleanup(tokenSrv.Close)

	store := &overtakenStore{FileStore: NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))}
	require.NoError(t, store.Put(TokenRecord{
		Server:   "srv",
		Endpoint: "https://example.com/mcp",
		ClientID: "client",
		TokenURL: tokenSrv.URL,
		Token:    &oauth2.Token{AccessToken: "expired", RefreshToken: "first", Expiry: time.Now().Add(-time.Minute)},
	}))
	h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: "srv", Endpoint: "https://example.com/mcp", Store: store})

	use := func() {
		src, err := h.TokenSource(t.Context())
		require.NoError(t, err)
		tok, err := src.Token()
		require.NoError(t, err)
		assert.Equal(t, "fresh", tok.AccessToken)
	}
	store.afterRead = func() {
		// Without the lock held, a second caller can refresh right here.
		if h.mu.TryLock() {
			h.mu.Unlock()
			use()
		}
	}
	use()
	use()

	assert.Equal(t, int32(1), refreshes.Load())
	assert.Zero(t, reuses.Load())
}
