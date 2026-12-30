package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type failingPutStore struct {
	Store
	putErr error
}

func (s *failingPutStore) Put(TokenRecord) error {
	return s.putErr
}

// storedTokens puts rec in a store of its own and returns the source over it.
func storedTokens(t *testing.T, rec TokenRecord, client *http.Client) (*StoredTokens, *FileStore) {
	t.Helper()
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	require.NoError(t, store.Put(rec))
	return NewStoredTokens(StoredTokensOptions{
		Server: rec.Server, Endpoint: rec.Endpoint, Store: store, HTTPClient: client,
	}), store
}

// watched says when the call it is given to starts to wait.
type watched struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func watch(ctx context.Context) *watched {
	return &watched{Context: ctx, waiting: make(chan struct{})}
}

func (w *watched) Done() <-chan struct{} {
	w.once.Do(func() { close(w.waiting) })
	return w.Context.Done()
}

// within fails the test instead of hanging it when ch stays empty.
func within[T any](t *testing.T, ch <-chan T) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(30 * time.Second):
		t.Fatal("still waiting")
	}
	return v
}

type tokenOrError struct {
	token string
	err   error
}

func askFor(ctx context.Context, tokens *StoredTokens) <-chan tokenOrError {
	got := make(chan tokenOrError, 1)
	go func() {
		token, err := tokens.Token(ctx)
		got <- tokenOrError{token, err}
	}()
	return got
}

func TestStoredTokensRefreshAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("gives the stored token that has time left without a refresh", func(t *testing.T) {
		t.Parallel()
		var refreshHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			refreshHits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(srv.Close)

		tokens, _ := storedTokens(t, TokenRecord{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Token:    &oauth2.Token{AccessToken: "fresh-token", TokenType: "Bearer", Expiry: time.Now().UTC().Add(time.Hour)},
			TokenURL: srv.URL,
		}, srv.Client())

		token, err := tokens.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "fresh-token", token)
		assert.Zero(t, refreshHits.Load())
	})

	t.Run("rotates refresh token and persists atomically under concurrency", func(t *testing.T) {
		t.Parallel()
		var refreshHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			refreshHits.Add(1)
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
			assert.Equal(t, "old-refresh", r.Form.Get("refresh_token"))

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "rotated-access",
				"refresh_token": "rotated-refresh",
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		}))
		t.Cleanup(srv.Close)

		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		rec := TokenRecord{
			Server:   "linear",
			Endpoint: "https://mcp.linear.app/mcp",
			Token: &oauth2.Token{
				AccessToken:  "expired-access",
				RefreshToken: "old-refresh",
				TokenType:    "Bearer",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid-1",
			TokenURL:  srv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
		}
		require.NoError(t, store.Put(rec))

		const callers = 10
		var wg sync.WaitGroup
		tokens := make([]string, callers)
		errs := make([]error, callers)
		for i := range callers {
			source := NewStoredTokens(StoredTokensOptions{ // a connection of its own
				Server: "linear", Endpoint: rec.Endpoint, Store: store, HTTPClient: srv.Client(),
			})
			wg.Go(func() { tokens[i], errs[i] = source.Token(t.Context()) })
		}
		wg.Wait()

		for i := range callers {
			require.NoError(t, errs[i])
			assert.Equal(t, "rotated-access", tokens[i])
		}
		assert.Equal(t, int32(1), refreshHits.Load(), "concurrent connections must share one refresh")

		persisted, err := store.Get("linear")
		require.NoError(t, err)
		assert.Equal(t, "rotated-access", persisted.Token.AccessToken)
		assert.Equal(t, "rotated-refresh", persisted.Token.RefreshToken)
	})

	t.Run("preserves prior refresh token when response omits refresh_token", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "new-access-no-rot",
				"token_type":   "Bearer",
				"expires_in":   3600,
			})
		}))
		t.Cleanup(srv.Close)

		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		rec := TokenRecord{
			Server:   "notion",
			Endpoint: "https://mcp.notion.com/mcp",
			Token: &oauth2.Token{
				AccessToken:  "old-access",
				RefreshToken: "sticky-refresh",
				TokenType:    "Bearer",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  srv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
		}
		require.NoError(t, store.Put(rec))
		source := NewStoredTokens(StoredTokensOptions{Server: "notion", Store: store, HTTPClient: srv.Client()})

		token, err := source.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "new-access-no-rot", token)

		persisted, err := store.Get("notion")
		require.NoError(t, err)
		assert.Equal(t, "new-access-no-rot", persisted.Token.AccessToken)
		assert.Equal(t, "sticky-refresh", persisted.Token.RefreshToken)
	})

	t.Run("logs warning without secrets when store persistence fails after refresh", func(t *testing.T) {
		t.Parallel()
		const secretAccess = "super-secret-access-token-xyz"
		const secretRefresh = "super-secret-refresh-token-xyz"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  secretAccess,
				"refresh_token": secretRefresh,
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		}))
		t.Cleanup(srv.Close)

		var logBuf lockedBuffer // a later try to save may log while it is read
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		files := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		rec := TokenRecord{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Token: &oauth2.Token{
				AccessToken:  "old",
				RefreshToken: "old-ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  srv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
		}
		require.NoError(t, files.Put(rec))
		source := NewStoredTokens(StoredTokensOptions{
			Server: "github", Endpoint: rec.Endpoint, HTTPClient: srv.Client(), Logger: logger,
			Store: &failingPutStore{Store: files, putErr: errors.New("disk full")},
		})

		token, err := source.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, secretAccess, token)
		assert.Contains(t, logBuf.String(), "disk full")
		assert.NotContains(t, logBuf.String(), secretAccess)
		assert.NotContains(t, logBuf.String(), secretRefresh)
	})

	t.Run("expired without refresh token or token URL returns AuthRequiredError", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name string
			rec  TokenRecord
		}{
			{
				name: "missing refresh token",
				rec: TokenRecord{
					Server:   "srv-a",
					Endpoint: "https://a.example.com/mcp",
					Token:    &oauth2.Token{AccessToken: "old", Expiry: time.Now().UTC().Add(-time.Minute)},
					TokenURL: "https://a.example.com/token",
				},
			},
			{
				name: "missing token URL",
				rec: TokenRecord{
					Server:   "srv-b",
					Endpoint: "https://b.example.com/mcp",
					Token:    &oauth2.Token{AccessToken: "old", RefreshToken: "ref", Expiry: time.Now().UTC().Add(-time.Minute)},
					TokenURL: "",
				},
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				tokens, _ := storedTokens(t, tc.rec, nil)

				_, err := tokens.Token(t.Context())
				require.ErrorIs(t, err, ErrAuthRequired)
				assert.Contains(t, err.Error(), "hub login "+tc.rec.Server)
			})
		}
	})

	t.Run("invalid_grant maps to AuthRequiredError without wrapping RetrieveError", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error":             "invalid_grant",
				"error_description": "refresh token revoked",
			})
		}))
		t.Cleanup(srv.Close)

		tokens, store := storedTokens(t, TokenRecord{
			Server:   "revoked-srv",
			Endpoint: "https://revoked.example.com/mcp",
			Token: &oauth2.Token{
				AccessToken:  "old",
				RefreshToken: "revoked-refresh",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  srv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
		}, srv.Client())

		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "invalid_grant")
		_, err2 := store.Get("revoked-srv")
		require.ErrorIs(t, err2, ErrTokenNotFound, "the ended sign-in is deleted")

		var retrieveErr *oauth2.RetrieveError
		assert.NotErrorAs(t, err, &retrieveErr, "must NOT wrap *oauth2.RetrieveError so go-sdk setMCPHeaders aborts immediately")
	})

	t.Run("non-JSON 401 token error maps to AuthRequiredError with HTTP status", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("unauthorized"))
		}))
		t.Cleanup(srv.Close)

		tokens, _ := storedTokens(t, TokenRecord{
			Server:   "plain-err",
			Endpoint: "https://plain.example.com/mcp",
			Token: &oauth2.Token{
				AccessToken:  "old",
				RefreshToken: "ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  srv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
		}, srv.Client())

		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "HTTP 401")
	})

	t.Run("transient network error is not AuthRequiredError", func(t *testing.T) {
		t.Parallel()
		netErr := errors.New("dial tcp: connection refused")
		client := &http.Client{
			Transport: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, netErr
			}),
		}

		tokens, _ := storedTokens(t, TokenRecord{
			Server:   "flaky",
			Endpoint: "https://flaky.example.com/mcp",
			Token: &oauth2.Token{
				AccessToken:  "old",
				RefreshToken: "ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  "https://flaky.example.com/token",
			AuthStyle: oauth2.AuthStyleInParams,
		}, client)

		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, netErr)
		require.ErrorIs(t, err, ErrLater)
		assert.NotErrorIs(t, err, ErrAuthRequired)
	})
}

func TestStoredTokensReadTheStore(t *testing.T) {
	t.Parallel()

	t.Run("nil store returns AuthRequiredError", func(t *testing.T) {
		t.Parallel()
		tokens := NewStoredTokens(StoredTokensOptions{Server: "github", Endpoint: "https://mcp.example.com/mcp"})
		_, err := tokens.Token(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrAuthRequired)
	})

	t.Run("a call that is over gets its own error", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		tokens := NewStoredTokens(StoredTokensOptions{
			Server: "github",
			Store:  NewFileStore(filepath.Join(t.TempDir(), "tokens.json")),
		})
		_, err := tokens.Token(ctx)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("missing token and endpoint mismatch return AuthRequiredError", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		tokens := NewStoredTokens(StoredTokensOptions{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Store:    store,
		})

		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "hub login github")

		require.NoError(t, store.Put(TokenRecord{
			Server:   "github",
			Endpoint: "https://other.example.com/mcp",
			Token:    &oauth2.Token{AccessToken: "tok", Expiry: time.Now().UTC().Add(time.Hour)},
		}))
		_, err = tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "different endpoint")
	})

	t.Run("corrupt store propagates ErrInvalidStore", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "tokens.json")
		require.NoError(t, os.WriteFile(path, []byte("corrupt"), 0o600))

		tokens := NewStoredTokens(StoredTokensOptions{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Store:    NewFileStore(path),
		})
		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrInvalidStore)
		require.ErrorIs(t, err, ErrLater)
		assert.NotErrorIs(t, err, ErrAuthRequired)
	})

	t.Run("a sign-in or sign-out elsewhere counts at the next request", func(t *testing.T) {
		t.Parallel()
		tokens, store := storedTokens(t, TokenRecord{
			Server:   "github",
			Endpoint: "https://MCP.EXAMPLE.COM:443/mcp/",
			Token:    &oauth2.Token{AccessToken: "tok-v1", Expiry: time.Now().UTC().Add(time.Hour)},
		}, nil)

		token, err := tokens.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "tok-v1", token)

		// External `hub login` writes a newer record.
		require.NoError(t, store.Put(TokenRecord{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Token:    &oauth2.Token{AccessToken: "tok-v2", Expiry: time.Now().UTC().Add(time.Hour)},
		}))
		token, err = tokens.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "tok-v2", token)

		require.NoError(t, store.Delete("github"))
		_, err = tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
	})

	t.Run("a refreshed token is not refreshed again", func(t *testing.T) {
		t.Parallel()
		var refreshHits atomic.Int32
		tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			refreshHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "refreshed-access",
				"refresh_token": "refreshed-refresh",
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		}))
		t.Cleanup(tokenSrv.Close)

		tokens, _ := storedTokens(t, TokenRecord{
			Server:   "linear",
			Endpoint: "https://mcp.linear.app/mcp",
			Token: &oauth2.Token{
				AccessToken:  "expired",
				RefreshToken: "old-ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  tokenSrv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
		}, tokenSrv.Client())

		for range 2 {
			token, err := tokens.Token(t.Context())
			require.NoError(t, err)
			assert.Equal(t, "refreshed-access", token)
		}
		assert.Equal(t, int32(1), refreshHits.Load())
	})

	t.Run("an empty access token with nothing to refresh it asks for a sign-in", func(t *testing.T) {
		t.Parallel()
		tokens, _ := storedTokens(t, TokenRecord{Server: "srv", Token: &oauth2.Token{}}, nil)
		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
	})

	t.Run("in-flight refresh never resurrects deleted token after logout", func(t *testing.T) {
		t.Parallel()
		refreshStarted := make(chan struct{})
		releaseRefresh := make(chan struct{})
		tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(refreshStarted)
			<-releaseRefresh
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "stale-refreshed",
				"refresh_token": "stale-ref",
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		}))
		t.Cleanup(tokenSrv.Close)

		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		require.NoError(t, store.Put(TokenRecord{
			Server:   "linear",
			Endpoint: "https://mcp.linear.app/mcp",
			Token: &oauth2.Token{
				AccessToken:  "expired",
				RefreshToken: "old-ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  tokenSrv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
		}))

		tokens := NewStoredTokens(StoredTokensOptions{
			Server:     "linear",
			Endpoint:   "https://mcp.linear.app/mcp",
			Store:      store,
			HTTPClient: tokenSrv.Client(),
		})

		done := askFor(t.Context(), tokens)

		<-refreshStarted
		require.NoError(t, store.Delete("linear"))
		close(releaseRefresh)
		require.NoError(t, (<-done).err)

		_, err := store.Get("linear")
		require.ErrorIs(t, err, ErrTokenNotFound, "in-flight refresh must NOT resurrect a logged-out token")

		_, err = tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
	})

	t.Run("in-flight refresh never overwrites fresh hub login token", func(t *testing.T) {
		t.Parallel()
		refreshStarted := make(chan struct{})
		releaseRefresh := make(chan struct{})
		tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(refreshStarted)
			<-releaseRefresh
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "stale-refreshed",
				"refresh_token": "stale-ref",
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		}))
		t.Cleanup(tokenSrv.Close)

		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		t1 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
		require.NoError(t, store.Put(TokenRecord{
			Server:   "linear",
			Endpoint: "https://mcp.linear.app/mcp",
			Token: &oauth2.Token{
				AccessToken:  "expired",
				RefreshToken: "old-ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  tokenSrv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
			UpdatedAt: t1,
		}))

		tokens := NewStoredTokens(StoredTokensOptions{
			Server:     "linear",
			Endpoint:   "https://mcp.linear.app/mcp",
			Store:      store,
			HTTPClient: tokenSrv.Client(),
		})

		done := askFor(t.Context(), tokens)

		<-refreshStarted
		require.NoError(t, store.Put(TokenRecord{
			Server:   "linear",
			Endpoint: "https://mcp.linear.app/mcp",
			Token: &oauth2.Token{
				AccessToken:  "fresh-login-access",
				RefreshToken: "fresh-login-ref",
				Expiry:       time.Now().UTC().Add(time.Hour),
			},
			ClientID:  "cid-new",
			TokenURL:  tokenSrv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
			UpdatedAt: t1.Add(time.Minute),
		}))
		close(releaseRefresh)
		require.NoError(t, (<-done).err)

		persisted, err := store.Get("linear")
		require.NoError(t, err)
		assert.Equal(t, "fresh-login-access", persisted.Token.AccessToken, "in-flight refresh must NOT clobber fresher login")

		token, err := tokens.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "fresh-login-access", token)
	})

	t.Run("ConditionalStore PutIfMatch error logs warning without secrets", func(t *testing.T) {
		t.Parallel()
		const secretAccess = "cond-secret-access-token"
		storePath := filepath.Join(t.TempDir(), "tokens.json")
		tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			// Corrupt the file while the request is out, so that PutIfMatch returns ErrInvalidStore.
			assert.NoError(t, os.WriteFile(storePath, []byte("{corrupt"), 0o600))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": secretAccess,
				"token_type":   "Bearer",
				"expires_in":   3600,
			})
		}))
		t.Cleanup(tokenSrv.Close)

		store := NewFileStore(storePath)
		// A failed save keeps the credential's lock file open until a later try,
		// and Windows cannot remove an open file with the temporary directory.
		// Without the token file there is nothing left to save, so Flush lets go.
		t.Cleanup(func() {
			if err := os.Remove(storePath); !errors.Is(err, os.ErrNotExist) {
				assert.NoError(t, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			assert.NoError(t, store.Flush(ctx))
			unlock, err := store.lockKey(ctx, "linear")
			if assert.NoError(t, err, "the credential's lock is still held") {
				unlock()
			}
		})
		rec := TokenRecord{
			Server:   "linear",
			Endpoint: "https://mcp.linear.app/mcp",
			Token: &oauth2.Token{
				AccessToken:  "expired",
				RefreshToken: "ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  tokenSrv.URL,
			AuthStyle: oauth2.AuthStyleInParams,
		}
		require.NoError(t, store.Put(rec))

		var logBuf lockedBuffer // a later try to save may log while it is read
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		source := NewStoredTokens(StoredTokensOptions{
			Server: "linear", Endpoint: rec.Endpoint, Store: store, HTTPClient: tokenSrv.Client(), Logger: logger,
		})

		token, err := source.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, secretAccess, token)
		assert.NotContains(t, logBuf.String(), secretAccess)
		assert.Contains(t, logBuf.String(), "failed to persist refreshed OAuth token")
	})
}

// A record read before the turn is one that another holder of the turn, or a
// sign-in or sign-out meanwhile, has made old.
func TestStoredTokensReadTheStoreInTheCredentialsTurn(t *testing.T) {
	t.Parallel()
	signedIn := func(token string) TokenRecord {
		return TokenRecord{Server: "s", Token: &oauth2.Token{AccessToken: token, Expiry: time.Now().UTC().Add(time.Hour)}}
	}
	for name, tc := range map[string]struct {
		elsewhere func(*testing.T, *FileStore)
		want      string // "" asks for a sign-in
	}{
		"signed in again": {func(t *testing.T, s *FileStore) {
			t.Helper()
			require.NoError(t, s.Put(signedIn("second")))
		}, "second"},
		"signed out": {func(t *testing.T, s *FileStore) {
			t.Helper()
			require.NoError(t, s.Delete("s"))
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tokens, store := storedTokens(t, signedIn("first"), nil)
			turn := tokens.refresher.state.turn
			turn <- struct{}{} // another caller has it
			ctx := watch(t.Context())
			got := askFor(ctx, tokens)
			within(t, ctx.waiting)

			tc.elsewhere(t, store)
			<-turn

			answer := within(t, got)
			assert.Equal(t, tc.want, answer.token)
			assert.Equal(t, tc.want == "", errors.Is(answer.err, ErrAuthRequired))
		})
	}
}

// The record read again under the credential's lock file is checked too: another
// process may have signed in to another address while this one waited for it.
// Not parallel: it looks for the waiting call among all goroutines.
func TestStoredTokensCheckTheAddressOfTheSecondRead(t *testing.T) {
	record := func(endpoint, token string, in time.Duration) TokenRecord {
		return TokenRecord{
			Server: "s", Endpoint: endpoint, ClientID: "c", TokenURL: "http://127.0.0.1:1/token",
			Token: &oauth2.Token{AccessToken: token, RefreshToken: "r", Expiry: time.Now().UTC().Add(in)},
		}
	}
	path := filepath.Join(t.TempDir(), "tokens.json")
	other := NewFileStore(path)
	require.NoError(t, other.Put(record(tokenEndpoint, "old", -time.Minute)))
	unlock, err := other.lockKey(t.Context(), "s")
	require.NoError(t, err)
	defer unlock()

	got := askFor(t.Context(), NewStoredTokens(StoredTokensOptions{
		Server: "s", Endpoint: tokenEndpoint, Store: NewFileStore(path),
	}))
	stacks := make([]byte, 1<<20)
	require.Eventually(t, func() bool {
		return bytes.Contains(stacks[:runtime.Stack(stacks, true)], []byte("(*FileStore).lockKey("))
	}, 10*time.Second, 5*time.Millisecond, "the call does not wait for the credential")
	require.NoError(t, other.Put(record("https://other.example.com/mcp", "other", time.Hour)))
	unlock()

	answer := within(t, got)
	require.ErrorIs(t, answer.err, ErrAuthRequired)
	assert.Empty(t, answer.token)
}

// Connections whose addresses differ only in how they are written share one
// credential's state, so the second gets a token that could not be saved.
func TestStoredTokensShareAnUnsavedTokenAcrossSpellingsOfAnAddress(t *testing.T) {
	t.Parallel()
	u := newUnsavedToken(t)
	u.store(t, tokenEndpoint, expiredCredential())
	for _, endpoint := range []string{tokenEndpoint, tokenEndpoint + "/"} {
		assert.Equal(t, "access-1", u.token(t, endpoint), endpoint)
	}
	assert.Len(t, u.issuer.requests(), 1)

	u.blocked.unblock(t)
	require.NoError(t, u.files.Flush(t.Context()))
}

// A token refreshed for a server's new address and not saved yet is saved at
// the end, although the same server had a connection to the old address.
func TestFlushSavesTheTokenOfANewAddress(t *testing.T) {
	t.Parallel()
	const moved = "https://elsewhere.example/mcp"
	u := newUnsavedToken(t)
	fresh := expiredCredential()
	fresh.Expiry = time.Now().Add(time.Hour)
	u.store(t, tokenEndpoint, fresh)
	u.token(t, tokenEndpoint)
	u.store(t, moved, expiredCredential())
	require.Equal(t, "access-1", u.token(t, moved))

	u.blocked.unblock(t)
	require.NoError(t, u.files.Flush(t.Context()))
	saved, err := u.files.Get(testKey)
	require.NoError(t, err)
	assert.Equal(t, "refresh-1", saved.Token.RefreshToken)
}

// unsavedToken is a token file that cannot be written from the first refresh on.
type unsavedToken struct {
	files   *FileStore
	issuer  *memoryIssuer
	client  *http.Client
	blocked *blockedWrites
}

func newUnsavedToken(t *testing.T) *unsavedToken {
	t.Helper()
	dir, issuer := t.TempDir(), &memoryIssuer{}
	u := &unsavedToken{NewFileStore(filepath.Join(dir, "tokens.json")), issuer, issuer.client(), &blockedWrites{dir: dir}}
	inner := u.client.Transport
	u.client.Transport = testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		u.blocked.block(t)
		return inner.RoundTrip(req)
	})
	return u
}

func (u *unsavedToken) store(t *testing.T, endpoint string, c Credential) {
	t.Helper()
	require.NoError(t, u.files.Put(withCredential(TokenRecord{Server: testKey, Endpoint: endpoint}, c)))
}

func (u *unsavedToken) token(t *testing.T, endpoint string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	token, err := NewStoredTokens(StoredTokensOptions{
		Server: testKey, Endpoint: endpoint, Store: u.files, HTTPClient: u.client,
	}).Token(ctx)
	require.NoError(t, err, endpoint)
	return token
}

func TestStoredTokensStopWaitingWhenTheCallEnds(t *testing.T) {
	t.Parallel()
	var asked atomic.Int32
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(tokenSrv.Close)
	tokens, _ := storedTokens(t, TokenRecord{
		Server: "s", ClientID: "c", TokenURL: tokenSrv.URL,
		Token: &oauth2.Token{AccessToken: "old", RefreshToken: "r", Expiry: time.Now().UTC().Add(-time.Minute)},
	}, tokenSrv.Client())

	turn := tokens.refresher.state.turn
	turn <- struct{}{} // another caller has it
	defer func() { <-turn }()
	cancelled, cancel := context.WithCancel(t.Context())
	ctx := watch(cancelled)
	got := askFor(ctx, tokens)
	within(t, ctx.waiting)
	cancel()

	require.ErrorIs(t, within(t, got).err, context.Canceled)
	assert.Zero(t, asked.Load())
}

// Two connections in each of two processes share one credential. Each process
// has a FileStore of its own, so only the credential's lock file is between them.
func TestConnectionsAndProcessesSpendARefreshTokenOnce(t *testing.T) {
	t.Parallel()
	var (
		mu    sync.Mutex
		spent = map[string]bool{}
	)
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		refresh := r.PostFormValue("refresh_token")
		w.Header().Set("Content-Type", "application/json")
		if !assert.False(t, spent[refresh], "refresh token %q sent twice", refresh) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
			return
		}
		spent[refresh] = true
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "access-" + strconv.Itoa(len(spent)),
			"refresh_token": "refresh-" + strconv.Itoa(len(spent)),
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	t.Cleanup(tokenSrv.Close)

	path := filepath.Join(t.TempDir(), "tokens.json")
	require.NoError(t, NewFileStore(path).Put(TokenRecord{
		Server: "s", ClientID: "c", TokenURL: tokenSrv.URL, AuthStyle: oauth2.AuthStyleInParams,
		Token: &oauth2.Token{AccessToken: "access-0", RefreshToken: "refresh-0", Expiry: time.Now().UTC().Add(-time.Minute)},
	}))
	var connections []*StoredTokens
	for range 2 {
		process := NewFileStore(path)
		for range 2 {
			connections = append(connections, NewStoredTokens(StoredTokensOptions{
				Server: "s", Store: process, HTTPClient: tokenSrv.Client(),
			}))
		}
	}

	for round := 1; round <= 5; round++ {
		if round > 1 { // the token runs out
			rec, err := NewFileStore(path).Get("s")
			require.NoError(t, err)
			rec.Token.Expiry, rec.UpdatedAt = time.Now().UTC().Add(-time.Minute), time.Now().UTC()
			require.NoError(t, NewFileStore(path).Put(*rec))
		}
		answers := make([]tokenOrError, len(connections))
		var wg sync.WaitGroup
		for i, tokens := range connections {
			wg.Go(func() { answers[i].token, answers[i].err = tokens.Token(t.Context()) })
		}
		wg.Wait()
		for _, answer := range answers {
			require.NoError(t, answer.err)
			assert.Equal(t, "access-"+strconv.Itoa(round), answer.token)
		}
	}
}

func TestStoredTokensGoToTheirServer(t *testing.T) {
	t.Parallel()
	tokens, _ := storedTokens(t, TokenRecord{
		Server: "s", Endpoint: tokenEndpoint,
		Token: &oauth2.Token{AccessToken: "stored", Expiry: time.Now().UTC().Add(time.Hour)},
	}, nil)
	sent, err := authorization(t, tokens)
	require.NoError(t, err)
	assert.Equal(t, "Bearer stored", sent)
}

func TestARefusedRefreshSendsTheServerNothing(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	t.Cleanup(server.Close)
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
	}))
	t.Cleanup(tokenSrv.Close)
	tokens, _ := storedTokens(t, TokenRecord{
		Server: "remote", Endpoint: server.URL, ClientID: "cid", TokenURL: tokenSrv.URL,
		AuthStyle: oauth2.AuthStyleInParams,
		Token:     &oauth2.Token{AccessToken: "expired", RefreshToken: "revoked", Expiry: time.Now().UTC().Add(-time.Minute)},
	}, tokenSrv.Client())

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader("{}"))
	require.NoError(t, err)
	resp, err := NewTokenLayer(server.URL, tokens).Over(server.Client().Transport).RoundTrip(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.ErrorIs(t, err, ErrAuthRequired)
	assert.Zero(t, hits.Load())
}

func TestIsInsufficientScope(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		header http.Header
		want   bool
	}{
		{name: "nil header", header: nil, want: false},
		{name: "empty header", header: http.Header{}, want: false},
		{
			name:   "bearer insufficient_scope",
			header: http.Header{"Www-Authenticate": {`Bearer error="insufficient_scope", scope="mcp:write"`}},
			want:   true,
		},
		{
			name:   "case-insensitive scheme and error",
			header: http.Header{"Www-Authenticate": {`bearer error="INSUFFICIENT_SCOPE"`}},
			want:   true,
		},
		{
			name:   "multi-challenge header containing bearer insufficient_scope",
			header: http.Header{"Www-Authenticate": {`Basic realm="x", Bearer error="insufficient_scope"`}},
			want:   true,
		},
		{
			name:   "bearer invalid_token",
			header: http.Header{"Www-Authenticate": {`Bearer error="invalid_token"`}},
			want:   false,
		},
		{
			name:   "non-bearer scheme with insufficient_scope",
			header: http.Header{"Www-Authenticate": {`Basic error="insufficient_scope"`}},
			want:   false,
		},
		{
			name:   "malformed challenge",
			header: http.Header{"Www-Authenticate": {`"unterminated`}},
			want:   false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, IsInsufficientScope(tc.header))
		})
	}
}

func TestClassifyAuthResponse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		resp         *http.Response
		wantSentinel error
		wantAuthErr  bool
		wantSubstr   string
	}{
		{name: "nil response", resp: nil},
		{name: "200 OK returns nil", resp: &http.Response{StatusCode: http.StatusOK, Header: make(http.Header)}},
		{name: "500 returns nil", resp: &http.Response{StatusCode: http.StatusInternalServerError, Header: make(http.Header)}},
		{
			name:         "401 unauthorized",
			resp:         &http.Response{StatusCode: http.StatusUnauthorized, Header: make(http.Header)},
			wantSentinel: ErrAuthRequired,
			wantAuthErr:  true,
			wantSubstr:   "HTTP 401 Unauthorized",
		},
		{
			name: "403 insufficient_scope",
			resp: &http.Response{
				StatusCode: http.StatusForbidden,
				Header:     http.Header{"Www-Authenticate": {`Bearer error="insufficient_scope", scope="mcp:write"`}},
			},
			wantSentinel: ErrAuthRequired,
			wantAuthErr:  true,
			wantSubstr:   "insufficient_scope",
		},
		{
			name:         "403 plain forbidden",
			resp:         &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header)},
			wantSentinel: ErrForbidden,
			wantSubstr:   "403 Forbidden",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var body *testutil.TrackingReadCloser
			if tc.resp != nil {
				body = testutil.NewTrackingReadCloser("payload")
				tc.resp.Body = body
			}

			err := ClassifyAuthResponse("github", "https://mcp.example.com/mcp", "run `hub login github`", tc.resp)
			if tc.wantSentinel == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.wantSentinel)
				assert.Contains(t, err.Error(), tc.wantSubstr)
				if tc.wantAuthErr {
					var authErr *AuthRequiredError
					require.ErrorAs(t, err, &authErr)
					assert.Equal(t, "github", authErr.Server)
					assert.Equal(t, "https://mcp.example.com/mcp", authErr.Endpoint)
					assert.Equal(t, "run `hub login github`", authErr.Hint)
				}
			}

			if body != nil {
				assert.False(t, body.Closed(), "ClassifyAuthResponse must not close resp.Body")
				assert.Zero(t, body.BytesRead(), "ClassifyAuthResponse must not drain resp.Body")
			}
		})
	}
}

func TestStoredTokensKeepTheKeyToThemselves(t *testing.T) {
	t.Parallel()

	const (
		displayServer = "linear"
		tokenKey      = "repo:/Users/dev/project::linear"
		endpoint      = "https://mcp.linear.app/mcp"
		tokenURL      = "https://auth.linear.app/token"
	)

	assertDisplaysServerOnly := func(t *testing.T, err error) {
		t.Helper()
		require.Error(t, err)
		assert.Contains(t, err.Error(), displayServer)
		assert.NotContains(t, err.Error(), tokenKey)
	}

	t.Run("a blank Key is the Server", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name     string
			tokenKey string
		}{
			{name: "empty", tokenKey: ""},
			{name: "whitespace", tokenKey: "   "},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
				require.NoError(t, store.Put(TokenRecord{
					Server:   "github",
					Endpoint: "https://mcp.github.com/mcp",
					Token:    &oauth2.Token{AccessToken: "gh-tok", Expiry: time.Now().UTC().Add(time.Hour)},
				}))

				tokens := NewStoredTokens(StoredTokensOptions{
					Server:   "github",
					Key:      tc.tokenKey,
					Endpoint: "https://mcp.github.com/mcp",
					Store:    store,
				})

				token, err := tokens.Token(t.Context())
				require.NoError(t, err)
				assert.Equal(t, "gh-tok", token)
			})
		}
	})

	t.Run("looks up and refreshes under Key while displaying Server", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		var refreshHits atomic.Int32
		refreshClient := &http.Client{
			Transport: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
				refreshHits.Add(1)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body: io.NopCloser(strings.NewReader(
						`{"access_token":"refreshed-tok","refresh_token":"refreshed-ref","token_type":"Bearer","expires_in":3600}`,
					)),
				}, nil
			}),
		}

		tokens := NewStoredTokens(StoredTokensOptions{
			Server:     displayServer,
			Key:        tokenKey,
			Endpoint:   endpoint,
			Store:      store,
			HTTPClient: refreshClient,
		})

		// Missing token reports displayServer and never leaks tokenKey.
		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
		assertDisplaysServerOnly(t, err)
		var authErr *AuthRequiredError
		require.ErrorAs(t, err, &authErr)
		assert.Equal(t, displayServer, authErr.Server)
		assert.Equal(t, "run `hub login linear`", authErr.Hint)

		// Token stored under displayServer (wrong key) must NOT be matched.
		require.NoError(t, store.Put(TokenRecord{
			Server:   displayServer,
			Endpoint: endpoint,
			Token:    &oauth2.Token{AccessToken: "wrong-key-tok", Expiry: time.Now().UTC().Add(time.Hour)},
		}))
		_, err = tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
		assertDisplaysServerOnly(t, err)

		// Token stored under tokenKey with wrong endpoint reports displayServer.
		require.NoError(t, store.Put(TokenRecord{
			Server:   tokenKey,
			Endpoint: "https://other.linear.app/mcp",
			Token:    &oauth2.Token{AccessToken: "other-ep", Expiry: time.Now().UTC().Add(time.Hour)},
		}))
		_, err = tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
		assertDisplaysServerOnly(t, err)

		// Expired token under tokenKey refreshes and persists via PutIfMatch under tokenKey.
		require.NoError(t, store.Put(TokenRecord{
			Server:   tokenKey,
			Endpoint: endpoint,
			Token: &oauth2.Token{
				AccessToken:  "expired-tok",
				RefreshToken: "old-ref",
				TokenType:    "Bearer",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  tokenURL,
			AuthStyle: oauth2.AuthStyleInParams,
		}))

		token, err := tokens.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "refreshed-tok", token)
		assert.Equal(t, int32(1), refreshHits.Load())

		// Persisted under tokenKey; displayServer entry remains untouched.
		persisted, err := store.Get(tokenKey)
		require.NoError(t, err)
		assert.Equal(t, "refreshed-tok", persisted.Token.AccessToken)
		assert.Equal(t, "refreshed-ref", persisted.Token.RefreshToken)

		other, err := store.Get(displayServer)
		require.NoError(t, err)
		assert.Equal(t, "wrong-key-tok", other.Token.AccessToken)
	})

	t.Run("refresh errors and missing metadata display Server without leaking Key", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name         string
			rec          TokenRecord
			transport    http.RoundTripper
			wantSentinel error
			wantNotAuth  bool
		}{
			{
				name: "missing refresh token",
				rec: TokenRecord{
					Server:   tokenKey,
					Endpoint: endpoint,
					Token:    &oauth2.Token{AccessToken: "old", Expiry: time.Now().UTC().Add(-time.Minute)},
					TokenURL: tokenURL,
				},
				wantSentinel: ErrAuthRequired,
			},
			{
				name: "missing token URL",
				rec: TokenRecord{
					Server:   tokenKey,
					Endpoint: endpoint,
					Token:    &oauth2.Token{AccessToken: "old", RefreshToken: "ref", Expiry: time.Now().UTC().Add(-time.Minute)},
				},
				wantSentinel: ErrAuthRequired,
			},
			{
				name: "invalid_grant from token endpoint",
				rec: TokenRecord{
					Server:    tokenKey,
					Endpoint:  endpoint,
					Token:     &oauth2.Token{AccessToken: "old", RefreshToken: "revoked", Expiry: time.Now().UTC().Add(-time.Minute)},
					ClientID:  "cid",
					TokenURL:  tokenURL,
					AuthStyle: oauth2.AuthStyleInParams,
				},
				transport: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusBadRequest,
						Header:     http.Header{"Content-Type": {"application/json"}},
						Body:       io.NopCloser(strings.NewReader(`{"error":"invalid_grant"}`)),
					}, nil
				}),
				wantSentinel: ErrAuthRequired,
			},
			{
				name: "transient network error",
				rec: TokenRecord{
					Server:    tokenKey,
					Endpoint:  endpoint,
					Token:     &oauth2.Token{AccessToken: "old", RefreshToken: "ref", Expiry: time.Now().UTC().Add(-time.Minute)},
					ClientID:  "cid",
					TokenURL:  tokenURL,
					AuthStyle: oauth2.AuthStyleInParams,
				},
				transport: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, errors.New("connection reset")
				}),
				wantNotAuth: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
				require.NoError(t, store.Put(tc.rec))

				var client *http.Client
				if tc.transport != nil {
					client = &http.Client{Transport: tc.transport}
				}
				tokens := NewStoredTokens(StoredTokensOptions{
					Server:     displayServer,
					Key:        tokenKey,
					Endpoint:   endpoint,
					Store:      store,
					HTTPClient: client,
				})

				_, err := tokens.Token(t.Context())
				assertDisplaysServerOnly(t, err)
				if tc.wantNotAuth {
					assert.NotErrorIs(t, err, ErrAuthRequired)
					return
				}
				require.ErrorIs(t, err, tc.wantSentinel)
				var authErr *AuthRequiredError
				require.ErrorAs(t, err, &authErr)
				assert.Equal(t, displayServer, authErr.Server)
				assert.Equal(t, "run `hub login linear`", authErr.Hint)
				var retrieveErr *oauth2.RetrieveError
				assert.NotErrorAs(t, err, &retrieveErr)
			})
		}
	})

	t.Run("a corrupt store displays Server without leaking Key", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "tokens.json")
		require.NoError(t, os.WriteFile(path, []byte("{corrupt"), 0o600))

		tokens := NewStoredTokens(StoredTokensOptions{
			Server:   displayServer,
			Key:      tokenKey,
			Endpoint: endpoint,
			Store:    NewFileStore(path),
		})

		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrInvalidStore)
		assertDisplaysServerOnly(t, err)
	})
}

var autoDetectSeq atomic.Int64

type errReadCloser struct {
	err    error
	closed atomic.Bool
}

func (e *errReadCloser) Read([]byte) (int, error) {
	return 0, e.err
}

func (e *errReadCloser) Close() error {
	e.closed.Store(true)
	return nil
}

func TestStoredTokensRefreshResourceInjection(t *testing.T) {
	t.Parallel()

	const (
		tokenURL = "https://auth.example.com/token"
		resource = "https://mcp.example.com/mcp"
	)

	t.Run("injects resource across auth styles and omits when empty", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name         string
			resource     string
			authStyle    oauth2.AuthStyle
			wantResource string
			wantBasic    bool
		}{
			{
				name:         "AuthStyleInParams injects resource",
				resource:     resource,
				authStyle:    oauth2.AuthStyleInParams,
				wantResource: resource,
			},
			{
				name:         "AuthStyleInHeader preserves Basic auth and injects resource",
				resource:     "  " + resource + "  ",
				authStyle:    oauth2.AuthStyleInHeader,
				wantResource: resource,
				wantBasic:    true,
			},
			{
				name:         "empty resource omits resource parameter",
				resource:     "",
				authStyle:    oauth2.AuthStyleInParams,
				wantResource: "",
			},
			{
				name:         "whitespace-only resource omits resource parameter",
				resource:     "   ",
				authStyle:    oauth2.AuthStyleInParams,
				wantResource: "",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var (
					mu             sync.Mutex
					gotForm        url.Values
					gotBasicID     string
					gotBasicSecret string
					gotHasBasic    bool
					gotContentLen  int64
					gotBodyLen     int
				)

				client := &http.Client{
					Transport: testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						rawBody, readErr := io.ReadAll(req.Body)
						_ = req.Body.Close()
						if readErr != nil {
							return nil, readErr
						}
						parsed, parseErr := url.ParseQuery(string(rawBody))
						if parseErr != nil {
							return nil, parseErr
						}
						basicID, basicSecret, hasBasic := req.BasicAuth()

						mu.Lock()
						gotForm = parsed
						gotBasicID = basicID
						gotBasicSecret = basicSecret
						gotHasBasic = hasBasic
						gotContentLen = req.ContentLength
						gotBodyLen = len(rawBody)
						mu.Unlock()

						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     http.Header{"Content-Type": {"application/json"}},
							Body: io.NopCloser(strings.NewReader(
								`{"access_token":"rotated-access","refresh_token":"rotated-refresh","token_type":"Bearer","expires_in":3600}`,
							)),
						}, nil
					}),
				}

				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
				rec := TokenRecord{
					Server:   "linear",
					Endpoint: resource,
					Resource: tc.resource,
					Token: &oauth2.Token{
						AccessToken:  "expired",
						RefreshToken: "old-ref",
						TokenType:    "Bearer",
						Expiry:       time.Now().UTC().Add(-time.Minute),
					},
					ClientID:     "cid-1",
					ClientSecret: "csec-1",
					TokenURL:     tokenURL,
					AuthStyle:    tc.authStyle,
				}
				require.NoError(t, store.Put(rec))
				tokens := NewStoredTokens(StoredTokensOptions{Server: "linear", Endpoint: resource, Store: store, HTTPClient: client})

				token, err := tokens.Token(t.Context())
				require.NoError(t, err)
				assert.Equal(t, "rotated-access", token)
				stored, err := store.Get("linear")
				require.NoError(t, err)
				assert.Equal(t, "rotated-refresh", stored.Token.RefreshToken)

				mu.Lock()
				defer mu.Unlock()
				assert.Equal(t, int64(gotBodyLen), gotContentLen)
				assert.Equal(t, "refresh_token", gotForm.Get("grant_type"))
				assert.Equal(t, "old-ref", gotForm.Get("refresh_token"))
				if tc.wantResource == "" {
					assert.False(t, gotForm.Has("resource"))
				} else {
					assert.Equal(t, tc.wantResource, gotForm.Get("resource"))
				}
				if tc.wantBasic {
					assert.True(t, gotHasBasic)
					assert.Equal(t, "cid-1", gotBasicID)
					assert.Equal(t, "csec-1", gotBasicSecret)
					assert.Empty(t, gotForm.Get("client_id"))
				} else {
					assert.False(t, gotHasBasic)
					assert.Equal(t, "cid-1", gotForm.Get("client_id"))
					assert.Equal(t, "csec-1", gotForm.Get("client_secret"))
				}
			})
		}
	})

	t.Run("AuthStyleAutoDetect injects resource on Basic header probe and params fallback", func(t *testing.T) {
		t.Parallel()
		type capturedAttempt struct {
			hasBasic bool
			basicID  string
			form     url.Values
		}
		var (
			mu       sync.Mutex
			attempts []capturedAttempt
		)
		// Unique client_id prevents x/oauth2's process-wide AuthStyleCache from
		// skipping the Basic-auth probe across repeated test runs (-count=N).
		clientID := "cid-autodetect-" + strconv.FormatInt(autoDetectSeq.Add(1), 10)

		client := &http.Client{
			Transport: testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				rawBody, readErr := io.ReadAll(req.Body)
				_ = req.Body.Close()
				if readErr != nil {
					return nil, readErr
				}
				parsed, parseErr := url.ParseQuery(string(rawBody))
				if parseErr != nil {
					return nil, parseErr
				}
				basicID, _, hasBasic := req.BasicAuth()

				mu.Lock()
				attempts = append(attempts, capturedAttempt{
					hasBasic: hasBasic,
					basicID:  basicID,
					form:     parsed,
				})
				mu.Unlock()

				if hasBasic {
					return &http.Response{
						StatusCode: http.StatusUnauthorized,
						Header:     http.Header{"Content-Type": {"application/json"}},
						Body:       io.NopCloser(strings.NewReader(`{"error":"invalid_client"}`)),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body: io.NopCloser(strings.NewReader(
						`{"access_token":"autodetect-access","refresh_token":"autodetect-refresh","token_type":"Bearer","expires_in":3600}`,
					)),
				}, nil
			}),
		}

		tokens, store := storedTokens(t, TokenRecord{
			Server:   "auto-srv",
			Endpoint: resource,
			Resource: resource,
			Token: &oauth2.Token{
				AccessToken:  "expired",
				RefreshToken: "old-ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:     clientID,
			ClientSecret: "csec-auto",
			TokenURL:     tokenURL,
			AuthStyle:    oauth2.AuthStyleAutoDetect,
		}, client)

		token, err := tokens.Token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "autodetect-access", token)
		stored, err := store.Get("auto-srv")
		require.NoError(t, err)
		assert.Equal(t, "autodetect-refresh", stored.Token.RefreshToken)

		mu.Lock()
		defer mu.Unlock()
		require.Len(t, attempts, 2)
		assert.True(t, attempts[0].hasBasic)
		assert.Equal(t, clientID, attempts[0].basicID)
		assert.Equal(t, resource, attempts[0].form.Get("resource"))
		assert.False(t, attempts[1].hasBasic)
		assert.Equal(t, clientID, attempts[1].form.Get("client_id"))
		assert.Equal(t, "csec-auto", attempts[1].form.Get("client_secret"))
		assert.Equal(t, resource, attempts[1].form.Get("resource"))
	})

	t.Run("invalid_target rejection maps to AuthRequiredError without wrapping RetrieveError", func(t *testing.T) {
		t.Parallel()
		client := &http.Client{
			Transport: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"error":"invalid_target","error_description":"resource mismatch"}`)),
				}, nil
			}),
		}

		tokens, _ := storedTokens(t, TokenRecord{
			Server:   "target-srv",
			Endpoint: resource,
			Resource: "https://wrong.example.com/mcp",
			Token: &oauth2.Token{
				AccessToken:  "expired",
				RefreshToken: "ref",
				Expiry:       time.Now().UTC().Add(-time.Minute),
			},
			ClientID:  "cid",
			TokenURL:  tokenURL,
			AuthStyle: oauth2.AuthStyleInParams,
		}, client)

		_, err := tokens.Token(t.Context())
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "invalid_target")
		var retrieveErr *oauth2.RetrieveError
		assert.NotErrorAs(t, err, &retrieveErr)
	})
}

func TestRefreshResourceRoundTripper(t *testing.T) {
	t.Parallel()

	const targetResource = "https://mcp.example.com/mcp"

	t.Run("handles passthrough, injection, existing resource, and malformed query", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name         string
			method       string
			contentType  string
			body         string
			authHeader   string
			wantInjected bool
			wantResource string
			wantRawBody  string
		}{
			{
				name:        "GET request passes through untouched",
				method:      http.MethodGet,
				contentType: "application/x-www-form-urlencoded",
				body:        "grant_type=refresh_token&refresh_token=r1",
				wantRawBody: "grant_type=refresh_token&refresh_token=r1",
			},
			{
				name:        "non-form POST passes through untouched",
				method:      http.MethodPost,
				contentType: "application/json",
				body:        `{"grant_type":"refresh_token"}`,
				wantRawBody: `{"grant_type":"refresh_token"}`,
			},
			{
				name:        "non-refresh form POST omits resource",
				method:      http.MethodPost,
				contentType: "application/x-www-form-urlencoded",
				body:        "grant_type=authorization_code&code=abc",
				wantRawBody: "grant_type=authorization_code&code=abc",
			},
			{
				name:         "refresh form POST with charset injects resource and preserves Authorization",
				method:       http.MethodPost,
				contentType:  "application/x-www-form-urlencoded; charset=utf-8",
				body:         "grant_type=refresh_token&refresh_token=r1",
				authHeader:   "Basic dXNlcjpwYXNz",
				wantInjected: true,
				wantResource: targetResource,
			},
			{
				name:         "refresh form POST with existing resource preserves original",
				method:       http.MethodPost,
				contentType:  "application/x-www-form-urlencoded",
				body:         "grant_type=refresh_token&refresh_token=r1&resource=https%3A%2F%2Fexisting.example%2Fmcp",
				wantResource: "https://existing.example/mcp",
				wantRawBody:  "grant_type=refresh_token&refresh_token=r1&resource=https%3A%2F%2Fexisting.example%2Fmcp",
			},
			{
				name:        "malformed query string forwards original body unchanged",
				method:      http.MethodPost,
				contentType: "application/x-www-form-urlencoded",
				body:        "grant_type=refresh_token&bad=%ZZ",
				wantRawBody: "grant_type=refresh_token&bad=%ZZ",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var (
					gotBody       string
					gotLen        int64
					gotAuth       string
					gotGetBodyStr string
				)
				rt := &refreshResourceRoundTripper{
					resource: targetResource,
					base: testutil.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
						data, readErr := io.ReadAll(req.Body)
						_ = req.Body.Close()
						if readErr != nil {
							return nil, readErr
						}
						gotBody = string(data)
						gotLen = req.ContentLength
						gotAuth = req.Header.Get("Authorization")
						if req.GetBody != nil {
							rc, gbErr := req.GetBody()
							if gbErr != nil {
								return nil, gbErr
							}
							gbData, _ := io.ReadAll(rc)
							_ = rc.Close()
							gotGetBodyStr = string(gbData)
						}
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     make(http.Header),
							Body:       io.NopCloser(strings.NewReader("ok")),
						}, nil
					}),
				}

				origBody := testutil.NewTrackingReadCloser(tc.body)
				req, err := http.NewRequestWithContext(context.Background(), tc.method, "https://auth.example.com/token", origBody)
				require.NoError(t, err)
				req.Header.Set("Content-Type", tc.contentType)
				if tc.authHeader != "" {
					req.Header.Set("Authorization", tc.authHeader)
				}
				if tc.wantInjected {
					req.Header.Set("Content-Length", "1")
				}

				resp, err := rt.RoundTrip(req)
				require.NoError(t, err)
				_ = resp.Body.Close()

				assert.True(t, origBody.Closed(), "RoundTrip must always close original req.Body")
				assert.Equal(t, tc.authHeader, gotAuth)
				if tc.wantRawBody != "" {
					assert.Equal(t, tc.wantRawBody, gotBody)
				}
				if tc.wantInjected {
					assert.Equal(t, int64(len(gotBody)), gotLen)
					assert.Equal(t, gotBody, gotGetBodyStr, "GetBody must return identical re-readable body")
					vals, parseErr := url.ParseQuery(gotBody)
					require.NoError(t, parseErr)
					assert.Equal(t, tc.wantResource, vals.Get("resource"))
					assert.Equal(t, "refresh_token", vals.Get("grant_type"))
					assert.Equal(t, "r1", vals.Get("refresh_token"))
				}
			})
		}
	})

	t.Run("closes original body and fails on read error or oversized form body", func(t *testing.T) {
		t.Parallel()
		var baseCalled atomic.Bool
		rt := &refreshResourceRoundTripper{
			resource: targetResource,
			base: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
				baseCalled.Store(true)
				return nil, errors.New("should not delegate")
			}),
		}

		readBoom := errors.New("synthetic read error")
		errBody := &errReadCloser{err: readBoom}
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://auth.example.com/token", errBody)
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		resp, err := rt.RoundTrip(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		require.ErrorIs(t, err, readBoom)
		assert.True(t, errBody.closed.Load())
		assert.False(t, baseCalled.Load())

		oversized := testutil.NewTrackingReadCloser("grant_type=refresh_token&pad=" + strings.Repeat("a", maxRefreshFormBytes))
		req2, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://auth.example.com/token", oversized)
		require.NoError(t, err)
		req2.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		resp2, err := rt.RoundTrip(req2)
		if resp2 != nil {
			_ = resp2.Body.Close()
		}
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds")
		assert.True(t, oversized.Closed())
		assert.False(t, baseCalled.Load())
	})

	t.Run("refreshHTTPClient handles empty resource, nil client, and typed-nil transport", func(t *testing.T) {
		t.Parallel()
		base := &http.Client{Timeout: defaultRefreshTimeout}
		assert.Same(t, base, refreshHTTPClient(base, ""))
		assert.Same(t, base, refreshHTTPClient(base, "   "))

		wrappedNil := refreshHTTPClient(nil, targetResource)
		require.NotNil(t, wrappedNil)
		rrt, ok := wrappedNil.Transport.(*refreshResourceRoundTripper)
		require.True(t, ok)
		assert.Equal(t, targetResource, rrt.resource)
		assert.Same(t, http.DefaultTransport, rrt.base)

		typedNilBase := &http.Client{Transport: (*http.Transport)(nil)}
		wrappedTypedNil := refreshHTTPClient(typedNilBase, " "+targetResource+" ")
		require.NotNil(t, wrappedTypedNil)
		rrt2, ok := wrappedTypedNil.Transport.(*refreshResourceRoundTripper)
		require.True(t, ok)
		assert.Equal(t, targetResource, rrt2.resource)
		assert.Same(t, http.DefaultTransport, rrt2.base)
	})
}

func TestStoredTokensRefreshResourceWithMockOAuthServer(t *testing.T) {
	t.Parallel()

	t.Run("full Login then expired token refresh sends RFC 8707 resource and rotates tokens", func(t *testing.T) {
		t.Parallel()
		mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		t.Cleanup(cancel)

		_, err := Login(ctx, LoginOptions{
			Server:          "github",
			Endpoint:        mock.Endpoint(),
			Store:           store,
			OpenBrowser:     opener,
			HTTPClient:      mock.Server.Client(),
			CallbackTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		cbStatus, _ := waitCB()
		require.Equal(t, http.StatusOK, cbStatus)

		rec, err := store.Get("github")
		require.NoError(t, err)
		require.Equal(t, mock.Endpoint(), rec.Resource)

		// Force expiry to exercise the refresh.
		rec.Token.Expiry = time.Now().UTC().Add(-time.Minute)
		rec.UpdatedAt = rec.UpdatedAt.Add(time.Second)
		require.NoError(t, store.Put(*rec))

		tokens := NewStoredTokens(StoredTokensOptions{
			Server:     "github",
			Endpoint:   mock.Endpoint(),
			Store:      store,
			HTTPClient: mock.Server.Client(),
		})

		refreshed, err := tokens.Token(ctx)
		require.NoError(t, err)

		wantAccess, wantRefresh := mock.Tokens()
		assert.Equal(t, int32(1), mock.RefreshCalls.Load())
		assert.Equal(t, mock.Endpoint(), mock.LastRefreshParams().Get("resource"))
		assert.Equal(t, wantAccess, refreshed)

		persisted, err := store.Get("github")
		require.NoError(t, err)
		assert.Equal(t, wantAccess, persisted.Token.AccessToken)
		assert.Equal(t, wantRefresh, persisted.Token.RefreshToken)
	})

	t.Run("mismatched or missing resource rejected by MockOAuthMCPServer maps to AuthRequiredError", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name     string
			resource string
		}{
			{name: "wrong resource", resource: "https://wrong.example.com/mcp"},
			{name: "missing resource", resource: ""},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				mock := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: "oauth"})
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
				opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				t.Cleanup(cancel)

				_, err := Login(ctx, LoginOptions{
					Server:          "github",
					Endpoint:        mock.Endpoint(),
					Store:           store,
					OpenBrowser:     opener,
					HTTPClient:      mock.Server.Client(),
					CallbackTimeout: 5 * time.Second,
				})
				require.NoError(t, err)
				cbStatus, _ := waitCB()
				require.Equal(t, http.StatusOK, cbStatus)

				rec, err := store.Get("github")
				require.NoError(t, err)
				rec.Resource = tc.resource
				rec.Token.Expiry = time.Now().UTC().Add(-time.Minute)
				rec.UpdatedAt = rec.UpdatedAt.Add(time.Second)
				require.NoError(t, store.Put(*rec))

				tokens := NewStoredTokens(StoredTokensOptions{
					Server:     "github",
					Endpoint:   mock.Endpoint(),
					Store:      store,
					HTTPClient: mock.Server.Client(),
				})

				_, err = tokens.Token(ctx)
				require.ErrorIs(t, err, ErrAuthRequired)
				assert.Contains(t, err.Error(), "invalid_target")
				var retrieveErr *oauth2.RetrieveError
				assert.NotErrorAs(t, err, &retrieveErr)
				assert.Zero(t, mock.RefreshCalls.Load())
			})
		}
	})
}

func TestCloneRefreshHTTPClientIsolation(t *testing.T) {
	t.Parallel()

	t.Run("isolates nil, zero-value, typed-nil, and caller transports from http.DefaultTransport", func(t *testing.T) {
		t.Parallel()
		customStd := &http.Transport{}
		tests := []struct {
			name        string
			base        *http.Client
			wantNotSame http.RoundTripper
		}{
			{
				name: "nil client clones http.DefaultTransport",
				base: nil,
			},
			{
				name: "client with nil Transport clones http.DefaultTransport",
				base: &http.Client{Timeout: 5 * time.Second},
			},
			{
				name: "client with typed-nil *http.Transport clones http.DefaultTransport",
				base: &http.Client{Transport: (*http.Transport)(nil)},
			},
			{
				name:        "client with *http.Transport clones caller transport",
				base:        &http.Client{Transport: customStd, Timeout: 5 * time.Second},
				wantNotSame: customStd,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				cloned := cloneRefreshHTTPClient(tc.base)
				require.NotNil(t, cloned)
				assert.Equal(t, defaultRefreshTimeout, cloned.Timeout)

				tr, ok := cloned.Transport.(*http.Transport)
				require.True(t, ok, "cloned transport must be a concrete *http.Transport")
				require.NotNil(t, tr)
				assert.NotSame(t, http.DefaultTransport, cloned.Transport)
				if tc.wantNotSame != nil {
					assert.NotSame(t, tc.wantNotSame, cloned.Transport)
				}
				cloned.CloseIdleConnections()
			})
		}
	})

	t.Run("StoredTokens with nil HTTPClient never shares http.DefaultTransport", func(t *testing.T) {
		t.Parallel()
		tokens := NewStoredTokens(StoredTokensOptions{Server: "github", Endpoint: "https://mcp.example.com/mcp"})
		tr, ok := tokens.refresher.client.Transport.(*http.Transport)
		require.True(t, ok)
		require.NotNil(t, tr)
		assert.NotSame(t, http.DefaultTransport, tokens.refresher.client.Transport)
	})

	t.Run("the caller's client is left as it is", func(t *testing.T) {
		t.Parallel()
		caller := &http.Client{}
		tokens := NewStoredTokens(StoredTokensOptions{Server: "srv", HTTPClient: caller})
		assert.Zero(t, caller.Timeout)
		assert.Equal(t, defaultRefreshTimeout, tokens.refresher.client.Timeout)
	})
}

func TestForbiddenInvalidTokenSuggestsSignIn(t *testing.T) {
	header := http.Header{}
	header.Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	err := ClassifyAuthResponse("s", "", "sign in", &http.Response{StatusCode: http.StatusForbidden, Header: header})
	require.ErrorIs(t, err, ErrForbidden)
	require.NotErrorIs(t, err, ErrAuthRequired)
	assert.ErrorContains(t, err, "if this goes on, sign in")
}
