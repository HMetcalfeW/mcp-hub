package auth

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// The tests that hold a refresh token to one use were written against the handler
// that StoredTokens replaced. This gives StoredTokens the handler's names, so
// that they run as they were written.

type DaemonOAuthHandlerOptions struct {
	Server     string
	Endpoint   string
	Store      Store
	HTTPClient *http.Client
}

type DaemonOAuthHandler struct {
	tokens *StoredTokens
	mu     turnLock
}

func NewDaemonOAuthHandler(o DaemonOAuthHandlerOptions) *DaemonOAuthHandler {
	tokens := NewStoredTokens(StoredTokensOptions{
		Server: o.Server, Endpoint: o.Endpoint, Store: o.Store, HTTPClient: o.HTTPClient,
	})
	return &DaemonOAuthHandler{tokens: tokens, mu: tokens.refresher.state.turn}
}

func (h *DaemonOAuthHandler) TokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	return tokenFunc(func() (*oauth2.Token, error) {
		access, err := h.tokens.Token(ctx)
		if err != nil {
			return nil, err
		}
		return &oauth2.Token{AccessToken: access}, nil
	}), nil
}

// storedSource is a source over a store that holds rec and nothing else.
func storedSource(t *testing.T, rec TokenRecord, client *http.Client) (oauth2.TokenSource, error) {
	t.Helper()
	store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
	require.NoError(t, store.Put(rec))
	handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: rec.Server, Store: store, HTTPClient: client})
	return handler.TokenSource(t.Context())
}

// CloseIdleConnections does nothing: a StoredTokens holds nothing to close.
func (h *DaemonOAuthHandler) CloseIdleConnections() {}

type tokenFunc func() (*oauth2.Token, error)

func (f tokenFunc) Token() (*oauth2.Token, error) { return f() }

// turnLock is the credential's turn, inside which StoredTokens reads the store.
type turnLock chan struct{}

func (l turnLock) TryLock() bool {
	select {
	case l <- struct{}{}:
		return true
	default:
		return false
	}
}

func (l turnLock) Unlock() { <-l }
