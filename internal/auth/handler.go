package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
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
	// closeSaveTimeout outlasts a refresh that is in flight.
	closeSaveTimeout = defaultRefreshTimeout + 2*time.Second
)

// PersistingTokenSource is a Refresher over a token Store, for callers that want
// an oauth2.TokenSource.
type PersistingTokenSource struct {
	secretive
	refresher  *Refresher
	httpClient *http.Client
	offered    seed
	onPersist  func(ts *PersistingTokenSource, updatedAt time.Time)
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
	if refreshClient == nil {
		refreshClient = cloneRefreshHTTPClient(nil)
	}
	display := strings.TrimSpace(displayServer)
	if display == "" {
		display = record.Server
	}

	opts := RefresherOptions{
		Server:             display,
		Endpoint:           record.Endpoint,
		Key:                record.Server,
		Logger:             logger,
		PersistAccessToken: true,
	}
	if store != nil {
		opts.Store = &recordCredentials{records: store, endpoint: record.Endpoint}
	}
	return &PersistingTokenSource{
		refresher:  newRefresher(opts, refreshClient, stateFor(store, opts)),
		httpClient: refreshClient,
		offered:    seed{cred: credentialFrom(record)},
		onPersist:  onPersist,
	}, nil
}

// Token returns a valid access token, refreshing and persisting on expiry.
// Missing refresh tokens and OAuth token-endpoint rejections return *AuthRequiredError
// (unwrapping only to ErrAuthRequired). A token endpoint that cannot be reached or
// read returns ErrUnavailable.
func (s *PersistingTokenSource) Token() (*oauth2.Token, error) {
	cred, saved, err := s.refresher.token(context.Background(), &s.offered)
	if err != nil {
		return nil, err
	}
	if !saved.IsZero() && s.onPersist != nil {
		s.onPersist(s, saved)
	}
	return cred.oauth2Token(), nil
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
// handler's shared refresh HTTP client. The daemon calls it when it lets a
// handler go, so it also tries once more to save a token that could not be.
func (h *DaemonOAuthHandler) CloseIdleConnections() {
	if h == nil {
		return
	}
	h.mu.Lock()
	ts := h.cachedTS
	h.mu.Unlock()
	if ts != nil {
		ctx, cancel := context.WithTimeout(context.Background(), closeSaveTimeout)
		defer cancel()
		_ = ts.refresher.Flush(ctx) // Flush logs what is lost
	}
	if h.refreshClient != nil {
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
