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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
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

func TestNewPersistingTokenSourceValidation(t *testing.T) {
	t.Parallel()

	t.Run("rejects invalid inputs", func(t *testing.T) {
		t.Parallel()
		_, err := NewPersistingTokenSource(nil, TokenRecord{Token: &oauth2.Token{AccessToken: "a"}}, nil, nil)
		require.ErrorIs(t, err, ErrInvalidStore)

		_, err = NewPersistingTokenSource(nil, TokenRecord{Server: "srv"}, nil, nil)
		require.ErrorIs(t, err, ErrInvalidStore)
	})

	t.Run("clones caller HTTP client without mutating timeout", func(t *testing.T) {
		t.Parallel()
		callerClient := &http.Client{Timeout: 0}
		ts, err := NewPersistingTokenSource(nil, TokenRecord{
			Server: "srv",
			Token:  &oauth2.Token{AccessToken: "valid", Expiry: time.Now().UTC().Add(time.Hour)},
		}, callerClient, nil)
		require.NoError(t, err)
		assert.Zero(t, callerClient.Timeout)
		assert.Equal(t, defaultRefreshTimeout, ts.httpClient.Timeout)
	})
}

func TestPersistingTokenSourceRefreshAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("returns valid cached token clone without refresh", func(t *testing.T) {
		t.Parallel()
		var refreshHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			refreshHits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(srv.Close)

		ts, err := NewPersistingTokenSource(nil, TokenRecord{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Token:    &oauth2.Token{AccessToken: "fresh-token", TokenType: "Bearer", Expiry: time.Now().UTC().Add(time.Hour)},
			TokenURL: srv.URL,
		}, srv.Client(), nil)
		require.NoError(t, err)

		tok, err := ts.Token()
		require.NoError(t, err)
		assert.Equal(t, "fresh-token", tok.AccessToken)
		assert.Zero(t, refreshHits.Load())

		// Mutating returned token must not alter cached token.
		tok.AccessToken = "tampered"
		tok2, err := ts.Token()
		require.NoError(t, err)
		assert.Equal(t, "fresh-token", tok2.AccessToken)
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
		storedRec, err := store.Get("linear")
		require.NoError(t, err)

		ts, err := NewPersistingTokenSource(store, *storedRec, srv.Client(), nil)
		require.NoError(t, err)

		const callers = 10
		var wg sync.WaitGroup
		tokens := make([]string, callers)
		errs := make([]error, callers)
		for i := range callers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				tok, tokErr := ts.Token()
				errs[idx] = tokErr
				if tok != nil {
					tokens[idx] = tok.AccessToken
				}
			}(i)
		}
		wg.Wait()

		for i := range callers {
			require.NoError(t, errs[i])
			assert.Equal(t, "rotated-access", tokens[i])
		}
		assert.Equal(t, int32(1), refreshHits.Load(), "concurrent callers must share one refresh mutex")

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
		storedRec, err := store.Get("notion")
		require.NoError(t, err)

		ts, err := NewPersistingTokenSource(store, *storedRec, srv.Client(), nil)
		require.NoError(t, err)

		tok, err := ts.Token()
		require.NoError(t, err)
		assert.Equal(t, "new-access-no-rot", tok.AccessToken)
		assert.Equal(t, "sticky-refresh", tok.RefreshToken)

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
		ts, err := NewPersistingTokenSource(&failingPutStore{Store: files, putErr: errors.New("disk full")}, rec, srv.Client(), logger)
		require.NoError(t, err)

		tok, err := ts.Token()
		require.NoError(t, err)
		assert.Equal(t, secretAccess, tok.AccessToken)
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
				ts, err := NewPersistingTokenSource(nil, tc.rec, nil, nil)
				require.NoError(t, err)

				_, err = ts.Token()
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

		ts, err := NewPersistingTokenSource(nil, TokenRecord{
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
		}, srv.Client(), nil)
		require.NoError(t, err)

		_, err = ts.Token()
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "invalid_grant")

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

		ts, err := NewPersistingTokenSource(nil, TokenRecord{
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
		}, srv.Client(), nil)
		require.NoError(t, err)

		_, err = ts.Token()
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

		ts, err := NewPersistingTokenSource(nil, TokenRecord{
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
		}, client, nil)
		require.NoError(t, err)

		_, err = ts.Token()
		require.ErrorIs(t, err, netErr)
		assert.NotErrorIs(t, err, ErrAuthRequired)
	})
}

func TestDaemonOAuthHandlerTokenSource(t *testing.T) {
	t.Parallel()

	t.Run("nil store returns AuthRequiredError", func(t *testing.T) {
		t.Parallel()
		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
		})
		_, err := h.TokenSource(context.Background())
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrAuthRequired)
	})

	t.Run("canceled context fails immediately", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server: "github",
			Store:  NewFileStore(filepath.Join(t.TempDir(), "tokens.json")),
		})
		_, err := h.TokenSource(ctx)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("missing token and endpoint mismatch return AuthRequiredError", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Store:    store,
		})

		_, err := h.TokenSource(context.Background())
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "hub login github")

		require.NoError(t, store.Put(TokenRecord{
			Server:   "github",
			Endpoint: "https://other.example.com/mcp",
			Token:    &oauth2.Token{AccessToken: "tok", Expiry: time.Now().UTC().Add(time.Hour)},
		}))
		_, err = h.TokenSource(context.Background())
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.Contains(t, err.Error(), "different endpoint")
	})

	t.Run("corrupt store propagates ErrInvalidStore", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "tokens.json")
		require.NoError(t, os.WriteFile(path, []byte("corrupt"), 0o600))

		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Store:    NewFileStore(path),
		})
		_, err := h.TokenSource(context.Background())
		require.ErrorIs(t, err, ErrInvalidStore)
		assert.NotErrorIs(t, err, ErrAuthRequired)
	})

	t.Run("caches TokenSource and detects external hub login updates", func(t *testing.T) {
		t.Parallel()
		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		t1 := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
		require.NoError(t, store.Put(TokenRecord{
			Server:    "github",
			Endpoint:  "https://MCP.EXAMPLE.COM:443/mcp/",
			Token:     &oauth2.Token{AccessToken: "tok-v1", Expiry: time.Now().UTC().Add(time.Hour)},
			UpdatedAt: t1,
		}))

		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
			Store:    store,
		})

		ts1, err := h.TokenSource(context.Background())
		require.NoError(t, err)
		ts2, err := h.TokenSource(context.Background())
		require.NoError(t, err)
		assert.Same(t, ts1, ts2, "unchanged UpdatedAt must reuse cached PersistingTokenSource")

		tok, err := ts1.Token()
		require.NoError(t, err)
		assert.Equal(t, "tok-v1", tok.AccessToken)

		// External `hub login` writes a newer record.
		require.NoError(t, store.Put(TokenRecord{
			Server:    "github",
			Endpoint:  "https://mcp.example.com/mcp",
			Token:     &oauth2.Token{AccessToken: "tok-v2", Expiry: time.Now().UTC().Add(time.Hour)},
			UpdatedAt: t1.Add(time.Second),
		}))

		ts3, err := h.TokenSource(context.Background())
		require.NoError(t, err)
		assert.NotSame(t, ts1, ts3, "external token update must refresh cached TokenSource")

		pts1, ok := ts1.(*PersistingTokenSource)
		require.True(t, ok)
		pts3, ok := ts3.(*PersistingTokenSource)
		require.True(t, ok)
		assert.Same(t, pts1.httpClient, pts3.httpClient, "cache misses must reuse the handler's single refresh HTTP client")

		tok3, err := ts3.Token()
		require.NoError(t, err)
		assert.Equal(t, "tok-v2", tok3.AccessToken)

		h.CloseIdleConnections()
		var nilHandler *DaemonOAuthHandler
		nilHandler.CloseIdleConnections()
	})

	t.Run("in-process refresh updates cachedUpdatedAt and stays cached without leaking transports", func(t *testing.T) {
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

		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:     "linear",
			Endpoint:   "https://mcp.linear.app/mcp",
			Store:      store,
			HTTPClient: tokenSrv.Client(),
		})
		t.Cleanup(h.CloseIdleConnections)

		ts1, err := h.TokenSource(context.Background())
		require.NoError(t, err)

		tok, err := ts1.Token()
		require.NoError(t, err)
		assert.Equal(t, "refreshed-access", tok.AccessToken)
		assert.Equal(t, int32(1), refreshHits.Load())

		// Subsequent TokenSource call must hit the cache instead of reconstructing a new source.
		ts2, err := h.TokenSource(context.Background())
		require.NoError(t, err)
		assert.Same(t, ts1, ts2, "in-process refresh must advance cachedUpdatedAt so subsequent calls hit cache")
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

		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:     "linear",
			Endpoint:   "https://mcp.linear.app/mcp",
			Store:      store,
			HTTPClient: tokenSrv.Client(),
		})
		t.Cleanup(h.CloseIdleConnections)

		ts, err := h.TokenSource(context.Background())
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			_, tokErr := ts.Token()
			done <- tokErr
		}()

		<-refreshStarted
		require.NoError(t, store.Delete("linear"))
		close(releaseRefresh)
		require.NoError(t, <-done)

		_, err = store.Get("linear")
		require.ErrorIs(t, err, ErrTokenNotFound, "in-flight refresh must NOT resurrect a logged-out token")

		_, err = h.TokenSource(context.Background())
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

		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:     "linear",
			Endpoint:   "https://mcp.linear.app/mcp",
			Store:      store,
			HTTPClient: tokenSrv.Client(),
		})
		t.Cleanup(h.CloseIdleConnections)

		ts1, err := h.TokenSource(context.Background())
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			_, tokErr := ts1.Token()
			done <- tokErr
		}()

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
		require.NoError(t, <-done)

		persisted, err := store.Get("linear")
		require.NoError(t, err)
		assert.Equal(t, "fresh-login-access", persisted.Token.AccessToken, "in-flight refresh must NOT clobber fresher login")

		ts2, err := h.TokenSource(context.Background())
		require.NoError(t, err)
		assert.NotSame(t, ts1, ts2)
		tok2, err := ts2.Token()
		require.NoError(t, err)
		assert.Equal(t, "fresh-login-access", tok2.AccessToken)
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
		storedRec, err := store.Get("linear")
		require.NoError(t, err)

		var logBuf lockedBuffer // a later try to save may log while it is read
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		ts, err := NewPersistingTokenSource(store, *storedRec, tokenSrv.Client(), logger)
		require.NoError(t, err)

		tok, err := ts.Token()
		require.NoError(t, err)
		assert.Equal(t, secretAccess, tok.AccessToken)
		assert.NotContains(t, logBuf.String(), secretAccess)
		assert.Contains(t, logBuf.String(), "failed to persist refreshed OAuth token")
	})
}

func TestDaemonOAuthHandlerAuthorize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		statusCode     int
		wwwAuthHeaders []string
		wantSentinel   error
		wantSubstr     string
	}{
		{
			name:         "401 unauthorized maps to AuthRequiredError",
			statusCode:   http.StatusUnauthorized,
			wantSentinel: ErrAuthRequired,
			wantSubstr:   "hub login github",
		},
		{
			name:           "403 insufficient_scope maps to AuthRequiredError",
			statusCode:     http.StatusForbidden,
			wwwAuthHeaders: []string{`Bearer error="insufficient_scope", scope="repo:write"`},
			wantSentinel:   ErrAuthRequired,
			wantSubstr:     "insufficient_scope",
		},
		{
			name:           "403 multi-challenge with Bearer insufficient_scope maps to AuthRequiredError",
			statusCode:     http.StatusForbidden,
			wwwAuthHeaders: []string{`Basic realm="x", Bearer error="insufficient_scope"`},
			wantSentinel:   ErrAuthRequired,
			wantSubstr:     "hub login github",
		},
		{
			name:         "plain 403 maps to ErrForbidden",
			statusCode:   http.StatusForbidden,
			wantSentinel: ErrForbidden,
			wantSubstr:   "403 Forbidden",
		},
		{
			name:           "403 non-insufficient_scope bearer error maps to ErrForbidden",
			statusCode:     http.StatusForbidden,
			wwwAuthHeaders: []string{`Bearer error="invalid_token"`},
			wantSentinel:   ErrForbidden,
			wantSubstr:     "403 Forbidden",
		},
		{
			name:           "403 malformed WWW-Authenticate maps to ErrForbidden",
			statusCode:     http.StatusForbidden,
			wwwAuthHeaders: []string{`"unterminated`},
			wantSentinel:   ErrForbidden,
			wantSubstr:     "403 Forbidden",
		},
		{
			name:         "unexpected status maps to AuthRequiredError",
			statusCode:   http.StatusProxyAuthRequired,
			wantSentinel: ErrAuthRequired,
			wantSubstr:   "HTTP 407",
		},
	}

	h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
		Server:   "github",
		Endpoint: "https://mcp.example.com/mcp",
	})

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := testutil.NewTrackingReadCloser("upstream error payload")
			header := make(http.Header)
			for _, v := range tc.wwwAuthHeaders {
				header.Add("WWW-Authenticate", v)
			}
			resp := &http.Response{
				StatusCode: tc.statusCode,
				Header:     header,
				Body:       body,
			}

			err := h.Authorize(context.Background(), nil, resp)
			require.ErrorIs(t, err, tc.wantSentinel)
			assert.Contains(t, err.Error(), tc.wantSubstr)
			assert.True(t, body.Closed(), "Authorize MUST close resp.Body")
			assert.Equal(t, int64(len("upstream error payload")), body.BytesRead(), "Authorize MUST drain resp.Body")
		})
	}

	t.Run("nil response and nil body and bounded 64KiB drain", func(t *testing.T) {
		t.Parallel()
		err := h.Authorize(context.Background(), nil, nil)
		require.ErrorIs(t, err, ErrAuthRequired)

		err = h.Authorize(context.Background(), nil, &http.Response{StatusCode: http.StatusUnauthorized, Body: nil})
		require.ErrorIs(t, err, ErrAuthRequired)

		oversized := testutil.NewTrackingReadCloser(string(bytes.Repeat([]byte("x"), 128<<10)))
		err = h.Authorize(context.Background(), nil, &http.Response{
			StatusCode: http.StatusUnauthorized,
			Body:       oversized,
		})
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.True(t, oversized.Closed())
		assert.Equal(t, netutil.DefaultMaxDrainBytes, oversized.BytesRead(), "drain must be bounded to 64 KiB")
	})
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

func TestStreamableClientTransportInvalidGrantDoesNotSendUnauthenticatedPOST(t *testing.T) {
	t.Parallel()

	var mcpHits atomic.Int32
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mcpHits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(mcpSrv.Close)

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
	}))
	t.Cleanup(tokenSrv.Close)

	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	require.NoError(t, store.Put(TokenRecord{
		Server:   "remote",
		Endpoint: mcpSrv.URL,
		Token: &oauth2.Token{
			AccessToken:  "expired",
			RefreshToken: "revoked",
			Expiry:       time.Now().UTC().Add(-time.Minute),
		},
		ClientID:  "cid",
		TokenURL:  tokenSrv.URL,
		AuthStyle: oauth2.AuthStyleInParams,
	}))

	handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
		Server:     "remote",
		Endpoint:   mcpSrv.URL,
		Store:      store,
		HTTPClient: tokenSrv.Client(),
	})

	transport := &mcp.StreamableClientTransport{
		Endpoint:             mcpSrv.URL,
		HTTPClient:           mcpSrv.Client(),
		OAuthHandler:         handler,
		DisableStandaloneSSE: true,
		MaxRetries:           -1,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)

	_, err := client.Connect(ctx, transport, nil)
	require.ErrorIs(t, err, ErrAuthRequired)
	assert.Zero(t, mcpHits.Load(), "go-sdk setMCPHeaders must abort without sending an unauthenticated POST")
}

func TestDaemonOAuthHandlerTokenKeySeparation(t *testing.T) {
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

	t.Run("defaults blank TokenKey to Server", func(t *testing.T) {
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

				h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
					Server:   "github",
					TokenKey: tc.tokenKey,
					Endpoint: "https://mcp.github.com/mcp",
					Store:    store,
				})
				t.Cleanup(h.CloseIdleConnections)

				ts, err := h.TokenSource(context.Background())
				require.NoError(t, err)
				tok, err := ts.Token()
				require.NoError(t, err)
				assert.Equal(t, "gh-tok", tok.AccessToken)
			})
		}
	})

	t.Run("looks up and refreshes under TokenKey while displaying Server", func(t *testing.T) {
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

		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:     displayServer,
			TokenKey:   tokenKey,
			Endpoint:   endpoint,
			Store:      store,
			HTTPClient: refreshClient,
		})
		t.Cleanup(h.CloseIdleConnections)

		// Missing token reports displayServer and never leaks tokenKey.
		_, err := h.TokenSource(context.Background())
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
		_, err = h.TokenSource(context.Background())
		require.ErrorIs(t, err, ErrAuthRequired)
		assertDisplaysServerOnly(t, err)

		// Token stored under tokenKey with wrong endpoint reports displayServer.
		require.NoError(t, store.Put(TokenRecord{
			Server:   tokenKey,
			Endpoint: "https://other.linear.app/mcp",
			Token:    &oauth2.Token{AccessToken: "other-ep", Expiry: time.Now().UTC().Add(time.Hour)},
		}))
		_, err = h.TokenSource(context.Background())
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

		ts1, err := h.TokenSource(context.Background())
		require.NoError(t, err)
		tok, err := ts1.Token()
		require.NoError(t, err)
		assert.Equal(t, "refreshed-tok", tok.AccessToken)
		assert.Equal(t, int32(1), refreshHits.Load())

		// Persisted under tokenKey; displayServer entry remains untouched.
		persisted, err := store.Get(tokenKey)
		require.NoError(t, err)
		assert.Equal(t, "refreshed-tok", persisted.Token.AccessToken)
		assert.Equal(t, "refreshed-ref", persisted.Token.RefreshToken)

		other, err := store.Get(displayServer)
		require.NoError(t, err)
		assert.Equal(t, "wrong-key-tok", other.Token.AccessToken)

		// Subsequent TokenSource reuses cached PersistingTokenSource.
		ts2, err := h.TokenSource(context.Background())
		require.NoError(t, err)
		assert.Same(t, ts1, ts2)
	})

	t.Run("refresh errors and missing metadata display Server without leaking TokenKey", func(t *testing.T) {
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
				h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
					Server:     displayServer,
					TokenKey:   tokenKey,
					Endpoint:   endpoint,
					Store:      store,
					HTTPClient: client,
				})
				t.Cleanup(h.CloseIdleConnections)

				ts, err := h.TokenSource(context.Background())
				require.NoError(t, err)
				_, err = ts.Token()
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

	t.Run("Authorize and corrupt store errors display Server without leaking TokenKey", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "tokens.json")
		require.NoError(t, os.WriteFile(path, []byte("{corrupt"), 0o600))

		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:   displayServer,
			TokenKey: tokenKey,
			Endpoint: endpoint,
			Store:    NewFileStore(path),
		})
		t.Cleanup(h.CloseIdleConnections)

		_, err := h.TokenSource(context.Background())
		require.ErrorIs(t, err, ErrInvalidStore)
		assertDisplaysServerOnly(t, err)

		authCases := []struct {
			name         string
			resp         *http.Response
			wantSentinel error
			wantAuthErr  bool
		}{
			{
				name:         "nil response",
				resp:         nil,
				wantSentinel: ErrAuthRequired,
				wantAuthErr:  true,
			},
			{
				name:         "401 unauthorized",
				resp:         &http.Response{StatusCode: http.StatusUnauthorized, Header: make(http.Header)},
				wantSentinel: ErrAuthRequired,
				wantAuthErr:  true,
			},
			{
				name: "403 insufficient_scope",
				resp: &http.Response{
					StatusCode: http.StatusForbidden,
					Header:     http.Header{"Www-Authenticate": {`Bearer error="insufficient_scope"`}},
				},
				wantSentinel: ErrAuthRequired,
				wantAuthErr:  true,
			},
			{
				name:         "plain 403 forbidden",
				resp:         &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header)},
				wantSentinel: ErrForbidden,
			},
			{
				name:         "unexpected 407",
				resp:         &http.Response{StatusCode: http.StatusProxyAuthRequired, Header: make(http.Header)},
				wantSentinel: ErrAuthRequired,
				wantAuthErr:  true,
			},
		}

		for _, tc := range authCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				err := h.Authorize(context.Background(), nil, tc.resp)
				require.ErrorIs(t, err, tc.wantSentinel)
				assertDisplaysServerOnly(t, err)
				if tc.wantAuthErr {
					var authErr *AuthRequiredError
					require.ErrorAs(t, err, &authErr)
					assert.Equal(t, displayServer, authErr.Server)
					assert.Equal(t, "run `hub login linear`", authErr.Hint)
				}
			})
		}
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

func TestPersistingTokenSourceRefreshResourceInjection(t *testing.T) {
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
				stored, err := store.Get("linear")
				require.NoError(t, err)

				ts, err := NewPersistingTokenSource(store, *stored, client, nil)
				require.NoError(t, err)

				tok, err := ts.Token()
				require.NoError(t, err)
				assert.Equal(t, "rotated-access", tok.AccessToken)
				assert.Equal(t, "rotated-refresh", tok.RefreshToken)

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

		ts, err := NewPersistingTokenSource(nil, TokenRecord{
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
		}, client, nil)
		require.NoError(t, err)

		tok, err := ts.Token()
		require.NoError(t, err)
		assert.Equal(t, "autodetect-access", tok.AccessToken)
		assert.Equal(t, "autodetect-refresh", tok.RefreshToken)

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

		ts, err := NewPersistingTokenSource(nil, TokenRecord{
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
		}, client, nil)
		require.NoError(t, err)

		_, err = ts.Token()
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

func TestDaemonOAuthHandlerRefreshResourceWithMockOAuthServer(t *testing.T) {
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

		// Force expiry to exercise DaemonOAuthHandler's refresh flow.
		rec.Token.Expiry = time.Now().UTC().Add(-time.Minute)
		rec.UpdatedAt = rec.UpdatedAt.Add(time.Second)
		require.NoError(t, store.Put(*rec))

		handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:     "github",
			Endpoint:   mock.Endpoint(),
			Store:      store,
			HTTPClient: mock.Server.Client(),
		})
		t.Cleanup(handler.CloseIdleConnections)

		ts, err := handler.TokenSource(ctx)
		require.NoError(t, err)

		refreshed, err := ts.Token()
		require.NoError(t, err)

		wantAccess, wantRefresh := mock.Tokens()
		assert.Equal(t, int32(1), mock.RefreshCalls.Load())
		assert.Equal(t, mock.Endpoint(), mock.LastRefreshParams().Get("resource"))
		assert.Equal(t, wantAccess, refreshed.AccessToken)
		assert.Equal(t, wantRefresh, refreshed.RefreshToken)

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

				handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
					Server:     "github",
					Endpoint:   mock.Endpoint(),
					Store:      store,
					HTTPClient: mock.Server.Client(),
				})
				t.Cleanup(handler.CloseIdleConnections)

				ts, err := handler.TokenSource(ctx)
				require.NoError(t, err)

				_, err = ts.Token()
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

	t.Run("DaemonOAuthHandler with nil HTTPClient never shares http.DefaultTransport", func(t *testing.T) {
		t.Parallel()
		h := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:   "github",
			Endpoint: "https://mcp.example.com/mcp",
		})
		require.NotNil(t, h.refreshClient)
		tr, ok := h.refreshClient.Transport.(*http.Transport)
		require.True(t, ok)
		require.NotNil(t, tr)
		assert.NotSame(t, http.DefaultTransport, h.refreshClient.Transport)
		h.CloseIdleConnections()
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
