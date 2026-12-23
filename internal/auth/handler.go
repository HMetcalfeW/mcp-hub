package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const (
	defaultRefreshTimeout = 15 * time.Second
	maxRefreshFormBytes   = 1 << 20
)

// PersistingTokenSource wraps an OAuth token with mutex-serialized refresh and
// atomic persistence back to a Store when a refresh succeeds.
type PersistingTokenSource struct {
	mu            sync.Mutex
	store         Store
	record        TokenRecord
	displayServer string
	httpClient    *http.Client
	logger        *slog.Logger
	current       *oauth2.Token
	onPersist     func(ts *PersistingTokenSource, updatedAt time.Time)
}

var _ oauth2.TokenSource = (*PersistingTokenSource)(nil)

// NewPersistingTokenSource builds a PersistingTokenSource initialized from record.
func NewPersistingTokenSource(store Store, record TokenRecord, httpClient *http.Client, logger *slog.Logger) (*PersistingTokenSource, error) {
	return newPersistingTokenSourceWithClient(store, record, cloneRefreshHTTPClient(httpClient), logger, record.Server, nil)
}

func newPersistingTokenSourceWithClient(
	store Store,
	record TokenRecord,
	refreshClient *http.Client,
	logger *slog.Logger,
	displayServer string,
	onPersist func(ts *PersistingTokenSource, updatedAt time.Time),
) (*PersistingTokenSource, error) {
	if strings.TrimSpace(record.Server) == "" {
		return nil, fmt.Errorf("%w: server name is required", ErrInvalidStore)
	}
	if record.Token == nil {
		return nil, fmt.Errorf("%w: token is required", ErrInvalidStore)
	}
	logger = hublog.Or(logger)
	if refreshClient == nil {
		refreshClient = cloneRefreshHTTPClient(nil)
	}

	cp := record.Clone()
	display := strings.TrimSpace(displayServer)
	if display == "" {
		display = cp.Server
	}
	return &PersistingTokenSource{
		store:         store,
		record:        cp,
		displayServer: display,
		httpClient:    refreshClient,
		logger:        logger,
		current:       cloneToken(cp.Token),
		onPersist:     onPersist,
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
			s.displayServer,
			s.record.Endpoint,
			loginHint(s.displayServer),
			"access token expired without refresh token",
		)
	}
	if strings.TrimSpace(s.record.TokenURL) == "" {
		return nil, NewAuthRequiredError(
			s.displayServer,
			s.record.Endpoint,
			loginHint(s.displayServer),
			"access token expired and token endpoint is unavailable",
		)
	}

	return s.refreshLocked()
}

func (s *PersistingTokenSource) refreshLocked() (*oauth2.Token, error) {
	refreshCtx, cancel := context.WithTimeout(context.Background(), defaultRefreshTimeout)
	defer cancel()
	refreshCtx = context.WithValue(refreshCtx, oauth2.HTTPClient, refreshHTTPClient(s.httpClient, s.record.Resource))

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
				"server", s.displayServer,
				"err", err,
			)
			return false
		}
		if !written {
			s.logger.Info("skipped persisting refreshed OAuth token because stored record changed concurrently",
				"func", "auth.PersistingTokenSource.persistRefreshedLocked",
				"server", s.displayServer,
			)
			return false
		}
		return true
	}

	if err := s.store.Put(nextRecord.Clone()); err != nil {
		s.logger.Warn("failed to persist refreshed OAuth token",
			"func", "auth.PersistingTokenSource.persistRefreshedLocked",
			"server", s.displayServer,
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
			s.displayServer,
			s.record.Endpoint,
			loginHint(s.displayServer),
			"token refresh failed ("+code+")",
		)
	}
	return fmt.Errorf("refresh token for server %q: %w", s.displayServer, err)
}

// DaemonOAuthHandlerOptions configures a non-interactive DaemonOAuthHandler.
type DaemonOAuthHandlerOptions struct {
	Server     string
	TokenKey   string // optional storage key in Store; defaults to Server when empty
	Endpoint   string
	Store      Store
	HTTPClient *http.Client
	Logger     *slog.Logger
}

// DaemonOAuthHandler implements go-sdk's auth.OAuthHandler for the background daemon.
// It never initiates interactive browser flows and never returns nil from Authorize.
type DaemonOAuthHandler struct {
	server        string
	tokenKey      string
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
	logger := hublog.Or(opts.Logger)
	server := strings.TrimSpace(opts.Server)
	tokenKey := strings.TrimSpace(opts.TokenKey)
	if tokenKey == "" {
		tokenKey = server
	}
	return &DaemonOAuthHandler{
		server:        server,
		tokenKey:      tokenKey,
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

	// The read stays under h.mu. A record read before another caller's refresh
	// was saved would otherwise replace the newer source, and its refresh token,
	// already used, would be sent again.
	h.mu.Lock()
	defer h.mu.Unlock()

	rec, err := h.store.Get(h.tokenKey)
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

	if strings.TrimSpace(rec.Server) == "" {
		rec.Server = h.tokenKey
	}
	return h.cachedTokenSourceLocked(*rec)
}

func (h *DaemonOAuthHandler) cachedTokenSourceLocked(rec TokenRecord) (*PersistingTokenSource, error) {
	if h.cachedTS != nil && h.cachedUpdatedAt.Equal(rec.UpdatedAt) && h.cachedEndpoint == rec.Endpoint {
		return h.cachedTS, nil
	}

	ts, err := newPersistingTokenSourceWithClient(h.store, rec, h.refreshClient, h.logger, h.server, h.onTokenPersisted)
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
	if resp != nil {
		defer netutil.DrainAndClose(resp.Body, 0)
	}
	if resp == nil {
		return NewAuthRequiredError(
			h.server,
			h.endpoint,
			loginHint(h.server),
			"upstream server requires authentication",
		)
	}

	hint := loginHint(h.server)
	if err := ClassifyAuthResponse(h.server, h.endpoint, hint, resp); err != nil {
		return err
	}
	return NewAuthRequiredError(
		h.server,
		h.endpoint,
		hint,
		"upstream server returned HTTP "+strconv.Itoa(resp.StatusCode),
	)
}

func refreshHTTPClient(base *http.Client, resource string) *http.Client {
	res := strings.TrimSpace(resource)
	if res == "" {
		return base
	}
	var cp http.Client
	if base != nil {
		cp = *base
	}
	baseRT := cp.Transport
	if isNilRoundTripper(baseRT) {
		baseRT = http.DefaultTransport
	}
	cp.Transport = &refreshResourceRoundTripper{
		base:     baseRT,
		resource: res,
	}
	return &cp
}

// refreshResourceRoundTripper injects RFC 8707's resource parameter into
// x/oauth2 refresh_token POST bodies because golang.org/x/oauth2 exposes no
// AuthCodeOption hook for refresh requests.
type refreshResourceRoundTripper struct {
	base     http.RoundTripper
	resource string
}

func (rt *refreshResourceRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	base := rt.base
	if isNilRoundTripper(base) {
		base = http.DefaultTransport
	}
	if req == nil || req.Method != http.MethodPost || req.Body == nil || rt.resource == "" {
		return base.RoundTrip(req)
	}
	mediaType, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/x-www-form-urlencoded" {
		return base.RoundTrip(req)
	}

	body, readErr := io.ReadAll(io.LimitReader(req.Body, maxRefreshFormBytes+1))
	_ = req.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if int64(len(body)) > maxRefreshFormBytes {
		return nil, fmt.Errorf("refresh form body exceeds %d bytes", maxRefreshFormBytes)
	}

	outBody := body
	if vals, parseErr := url.ParseQuery(string(body)); parseErr == nil &&
		vals.Get("grant_type") == "refresh_token" &&
		vals.Get("resource") == "" {
		vals.Set("resource", rt.resource)
		outBody = []byte(vals.Encode())
	}

	cloned := req.Clone(req.Context())
	cloned.Body = io.NopCloser(bytes.NewReader(outBody))
	cloned.ContentLength = int64(len(outBody))
	cloned.Header.Del("Content-Length")
	cloned.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(outBody)), nil
	}
	return base.RoundTrip(cloned)
}

// followWithinOrigin is a CheckRedirect that stays on the scheme, host and port
// of the first request and keeps its method, so a POST follows a 307 or 308
// only. Any other redirect is returned as the answer, and a token request's
// secrets go no further.
func followWithinOrigin(next *http.Request, via []*http.Request) error {
	if len(via) >= 10 || next.Method != via[0].Method || !sameOrigin(via[0].URL, next.URL) {
		return http.ErrUseLastResponse
	}
	return nil
}

// cloneRefreshHTTPClient makes the client for token requests.
func cloneRefreshHTTPClient(base *http.Client) *http.Client {
	cp := cloneIsolatedHTTPClient(base, defaultRefreshTimeout, true)
	cp.CheckRedirect = followWithinOrigin
	return cp
}

// cloneIsolatedHTTPClient clones any *http.Transport (falling back to a clone
// of http.DefaultTransport when nil) so CloseIdleConnections never flushes the
// process-wide DefaultTransport or a caller-owned transport.
func cloneIsolatedHTTPClient(base *http.Client, timeout time.Duration, forceTimeout bool) *http.Client {
	var cp http.Client
	if base != nil {
		cp = *base
	}

	if isNilRoundTripper(cp.Transport) {
		if def, ok := http.DefaultTransport.(*http.Transport); ok && def != nil {
			cp.Transport = def.Clone()
		}
	} else if t, ok := cp.Transport.(*http.Transport); ok {
		cp.Transport = t.Clone()
	}

	if forceTimeout || cp.Timeout <= 0 {
		cp.Timeout = timeout
	}
	return &cp
}

func isNilRoundTripper(rt http.RoundTripper) bool {
	if rt == nil {
		return true
	}
	t, ok := rt.(*http.Transport)
	return ok && t == nil
}
