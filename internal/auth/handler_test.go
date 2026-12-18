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
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

type failingPutStore struct {
	Store
	putErr error
}

func (s *failingPutStore) Put(TokenRecord) error {
	return s.putErr
}

type trackingReadCloser struct {
	r      io.Reader
	closed atomic.Bool
	readN  atomic.Int64
}

func newTrackingReadCloser(body string) *trackingReadCloser {
	return &trackingReadCloser{r: bytes.NewBufferString(body)}
}

func (t *trackingReadCloser) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	t.readN.Add(int64(n))
	return n, err
}

func (t *trackingReadCloser) Close() error {
	t.closed.Store(true)
	return nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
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

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		ts, err := NewPersistingTokenSource(&failingPutStore{putErr: errors.New("disk full")}, TokenRecord{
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
		}, srv.Client(), logger)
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
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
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
		tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": secretAccess,
				"token_type":   "Bearer",
				"expires_in":   3600,
			})
		}))
		t.Cleanup(tokenSrv.Close)

		storePath := filepath.Join(t.TempDir(), "tokens.json")
		store := NewFileStore(storePath)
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
		// Corrupt the file on disk before refresh so PutIfMatch returns ErrInvalidStore.
		require.NoError(t, os.WriteFile(storePath, []byte("{corrupt"), 0o600))

		var logBuf bytes.Buffer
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
			body := newTrackingReadCloser("upstream error payload")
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
			assert.True(t, body.closed.Load(), "Authorize MUST close resp.Body")
			assert.Equal(t, int64(len("upstream error payload")), body.readN.Load(), "Authorize MUST drain resp.Body")
		})
	}

	t.Run("nil response and nil body and bounded 64KiB drain", func(t *testing.T) {
		t.Parallel()
		err := h.Authorize(context.Background(), nil, nil)
		require.ErrorIs(t, err, ErrAuthRequired)

		err = h.Authorize(context.Background(), nil, &http.Response{StatusCode: http.StatusUnauthorized, Body: nil})
		require.ErrorIs(t, err, ErrAuthRequired)

		oversized := newTrackingReadCloser(string(bytes.Repeat([]byte("x"), 128<<10)))
		err = h.Authorize(context.Background(), nil, &http.Response{
			StatusCode: http.StatusUnauthorized,
			Body:       oversized,
		})
		require.ErrorIs(t, err, ErrAuthRequired)
		assert.True(t, oversized.closed.Load())
		assert.Equal(t, int64(maxErrorBodyDrainBytes), oversized.readN.Load(), "drain must be bounded to 64 KiB")
	})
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
