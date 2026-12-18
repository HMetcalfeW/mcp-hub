package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"golang.org/x/oauth2"
)

const defaultRefreshTimeout = 15 * time.Second

// PersistingTokenSource wraps an OAuth token with mutex-serialized refresh and
// atomic persistence back to a Store when a refresh succeeds.
type PersistingTokenSource struct {
	mu         sync.Mutex
	store      Store
	record     TokenRecord
	httpClient *http.Client
	logger     *slog.Logger
	current    *oauth2.Token
	onPersist  func(ts *PersistingTokenSource, updatedAt time.Time)
}

var _ oauth2.TokenSource = (*PersistingTokenSource)(nil)

// NewPersistingTokenSource builds a PersistingTokenSource initialized from record.
func NewPersistingTokenSource(store Store, record TokenRecord, httpClient *http.Client, logger *slog.Logger) (*PersistingTokenSource, error) {
	return newPersistingTokenSourceWithClient(store, record, cloneRefreshHTTPClient(httpClient), logger, nil)
}

func newPersistingTokenSourceWithClient(
	store Store,
	record TokenRecord,
	refreshClient *http.Client,
	logger *slog.Logger,
	onPersist func(ts *PersistingTokenSource, updatedAt time.Time),
) (*PersistingTokenSource, error) {
	if strings.TrimSpace(record.Server) == "" {
		return nil, fmt.Errorf("%w: server name is required", ErrInvalidStore)
	}
	if record.Token == nil {
		return nil, fmt.Errorf("%w: token is required", ErrInvalidStore)
	}
	if logger == nil {
		logger = slog.Default()
	}
	if refreshClient == nil {
		refreshClient = cloneRefreshHTTPClient(nil)
	}

	cp := record.Clone()
	return &PersistingTokenSource{
		store:      store,
		record:     cp,
		httpClient: refreshClient,
		logger:     logger,
		current:    cloneToken(cp.Token),
		onPersist:  onPersist,
	}, nil
}

// Token returns a valid access token, refreshing and persisting on expiry.
// Missing refresh tokens and OAuth token-endpoint rejections return *AuthRequiredError
// (unwrapping only to ErrAuthRequired); transient network errors are returned unwrapped.
func (s *PersistingTokenSource) Token() (*oauth2.Token, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.current != nil && s.current.Valid() {
		return cloneToken(s.current), nil
	}
	if s.current == nil || s.current.RefreshToken == "" {
		return nil, NewAuthRequiredError(
			s.record.Server,
			s.record.Endpoint,
			loginHint(s.record.Server),
			"access token expired without refresh token",
		)
	}
	if strings.TrimSpace(s.record.TokenURL) == "" {
		return nil, NewAuthRequiredError(
			s.record.Server,
			s.record.Endpoint,
			loginHint(s.record.Server),
			"access token expired and token endpoint is unavailable",
		)
	}

	return s.refreshLocked()
}

func (s *PersistingTokenSource) refreshLocked() (*oauth2.Token, error) {
	refreshCtx, cancel := context.WithTimeout(context.Background(), defaultRefreshTimeout)
	defer cancel()
	refreshCtx = context.WithValue(refreshCtx, oauth2.HTTPClient, s.httpClient)

	expired := cloneToken(s.current)
	expired.AccessToken = ""

	newTok, err := s.record.OAuth2Config().TokenSource(refreshCtx, expired).Token()
	if err != nil {
		return nil, s.classifyRefreshError(err)
	}

	updated := cloneToken(newTok)
	if updated.RefreshToken == "" {
		updated.RefreshToken = s.current.RefreshToken
	}

	prevUpdatedAt := s.record.UpdatedAt
	nextUpdatedAt := time.Now().UTC()
	if !nextUpdatedAt.After(prevUpdatedAt) {
		nextUpdatedAt = prevUpdatedAt.Add(time.Nanosecond)
	}

	nextRecord := s.record.Clone()
	nextRecord.Token = cloneToken(updated)
	nextRecord.UpdatedAt = nextUpdatedAt

	s.current = updated
	if s.persistRefreshedLocked(nextRecord, prevUpdatedAt) {
		s.record = nextRecord
		if s.onPersist != nil {
			s.onPersist(s, nextUpdatedAt)
		}
	}
	return cloneToken(updated), nil
}

func (s *PersistingTokenSource) persistRefreshedLocked(nextRecord TokenRecord, prevUpdatedAt time.Time) bool {
	if s.store == nil {
		return true
	}

	if condStore, ok := s.store.(ConditionalStore); ok && !prevUpdatedAt.IsZero() {
		written, err := condStore.PutIfMatch(nextRecord.Clone(), prevUpdatedAt)
		if err != nil {
			s.logger.Warn("failed to persist refreshed OAuth token",
				"func", "auth.PersistingTokenSource.persistRefreshedLocked",
				"server", s.record.Server,
				"err", err,
			)
			return false
		}
		if !written {
			s.logger.Info("skipped persisting refreshed OAuth token because stored record changed concurrently",
				"func", "auth.PersistingTokenSource.persistRefreshedLocked",
				"server", s.record.Server,
			)
			return false
		}
		return true
	}

	if err := s.store.Put(nextRecord.Clone()); err != nil {
		s.logger.Warn("failed to persist refreshed OAuth token",
			"func", "auth.PersistingTokenSource.persistRefreshedLocked",
			"server", s.record.Server,
			"err", err,
		)
		return false
	}
	return true
}

func (s *PersistingTokenSource) classifyRefreshError(err error) error {
	var retrieveErr *oauth2.RetrieveError
	if errors.As(err, &retrieveErr) {
		code := retrieveErr.ErrorCode
		if code == "" {
			if retrieveErr.Response != nil {
				code = "HTTP " + strconv.Itoa(retrieveErr.Response.StatusCode)
			} else {
				code = "unknown_error"
			}
		}
		return NewAuthRequiredError(
			s.record.Server,
			s.record.Endpoint,
			loginHint(s.record.Server),
			"token refresh failed ("+code+")",
		)
	}
	return fmt.Errorf("refresh token for server %q: %w", s.record.Server, err)
}

// DaemonOAuthHandlerOptions configures a non-interactive DaemonOAuthHandler.
type DaemonOAuthHandlerOptions struct {
	Server     string
	Endpoint   string
	Store      Store
	HTTPClient *http.Client
	Logger     *slog.Logger
}

// DaemonOAuthHandler implements go-sdk's auth.OAuthHandler for the background daemon.
// It never initiates interactive browser flows and never returns nil from Authorize.
type DaemonOAuthHandler struct {
	server        string
	endpoint      string
	store         Store
	refreshClient *http.Client
	logger        *slog.Logger

	mu              sync.Mutex
	cachedTS        *PersistingTokenSource
	cachedUpdatedAt time.Time
	cachedEndpoint  string
}

var _ mcpauth.OAuthHandler = (*DaemonOAuthHandler)(nil)

// NewDaemonOAuthHandler constructs a non-interactive OAuthHandler backed by Store.
func NewDaemonOAuthHandler(opts DaemonOAuthHandlerOptions) *DaemonOAuthHandler {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &DaemonOAuthHandler{
		server:        opts.Server,
		endpoint:      opts.Endpoint,
		store:         opts.Store,
		refreshClient: cloneRefreshHTTPClient(opts.HTTPClient),
		logger:        logger,
	}
}

// CloseIdleConnections closes any idle keep-alive connections held by the
// handler's shared refresh HTTP client.
func (h *DaemonOAuthHandler) CloseIdleConnections() {
	if h != nil && h.refreshClient != nil {
		h.refreshClient.CloseIdleConnections()
	}
}

// TokenSource loads the server's TokenRecord from Store and returns a cached
// PersistingTokenSource keyed by (UpdatedAt, Endpoint), picking up external
// `hub login` writes immediately while sharing a single refresh mutex concurrently.
func (h *DaemonOAuthHandler) TokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if h.store == nil {
		return nil, NewAuthRequiredError(
			h.server,
			h.endpoint,
			loginHint(h.server),
			"OAuth token store is not configured",
		)
	}

	rec, err := h.store.Get(h.server)
	if err != nil {
		if errors.Is(err, ErrTokenNotFound) {
			return nil, NewAuthRequiredError(
				h.server,
				h.endpoint,
				loginHint(h.server),
				"no stored OAuth token",
			)
		}
		return nil, fmt.Errorf("load OAuth token for server %q: %w", h.server, err)
	}

	if h.endpoint != "" && !SameEndpoint(rec.Endpoint, h.endpoint) {
		return nil, NewAuthRequiredError(
			h.server,
			h.endpoint,
			loginHint(h.server),
			"stored token belongs to a different endpoint",
		)
	}

	return h.cachedTokenSource(*rec)
}

func (h *DaemonOAuthHandler) cachedTokenSource(rec TokenRecord) (*PersistingTokenSource, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.cachedTS != nil && h.cachedUpdatedAt.Equal(rec.UpdatedAt) && h.cachedEndpoint == rec.Endpoint {
		return h.cachedTS, nil
	}

	ts, err := newPersistingTokenSourceWithClient(h.store, rec, h.refreshClient, h.logger, h.onTokenPersisted)
	if err != nil {
		return nil, err
	}
	h.cachedTS = ts
	h.cachedUpdatedAt = rec.UpdatedAt
	h.cachedEndpoint = rec.Endpoint
	return ts, nil
}

func (h *DaemonOAuthHandler) onTokenPersisted(ts *PersistingTokenSource, updatedAt time.Time) {
	h.mu.Lock()
	if h.cachedTS == ts {
		h.cachedUpdatedAt = updatedAt
	}
	h.mu.Unlock()
}

// Authorize drains and closes resp.Body and maps 401 and 403 insufficient_scope
// to *AuthRequiredError, and non-insufficient_scope 403 to ErrForbidden.
// It always returns a non-nil error so StreamableClientTransport never retries POST.
func (h *DaemonOAuthHandler) Authorize(_ context.Context, _ *http.Request, resp *http.Response) error {
	if resp != nil && resp.Body != nil {
		defer func() {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyDrainBytes))
			_ = resp.Body.Close()
		}()
	}
	if resp == nil {
		return NewAuthRequiredError(
			h.server,
			h.endpoint,
			loginHint(h.server),
			"upstream server requires authentication",
		)
	}

	switch resp.StatusCode {
	case http.StatusUnauthorized:
		return NewAuthRequiredError(
			h.server,
			h.endpoint,
			loginHint(h.server),
			"upstream server returned HTTP 401 Unauthorized",
		)
	case http.StatusForbidden:
		if isInsufficientScope(resp.Header) {
			return NewAuthRequiredError(
				h.server,
				h.endpoint,
				loginHint(h.server),
				"upstream server requires additional OAuth scopes (insufficient_scope)",
			)
		}
		return fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", ErrForbidden, h.server)
	default:
		return NewAuthRequiredError(
			h.server,
			h.endpoint,
			loginHint(h.server),
			"upstream server returned HTTP "+strconv.Itoa(resp.StatusCode),
		)
	}
}

func cloneRefreshHTTPClient(base *http.Client) *http.Client {
	if base == nil {
		return &http.Client{Timeout: defaultRefreshTimeout}
	}
	cp := *base
	if t, ok := base.Transport.(*http.Transport); ok && t != nil {
		cp.Transport = t.Clone()
	}
	cp.Timeout = defaultRefreshTimeout
	return &cp
}
