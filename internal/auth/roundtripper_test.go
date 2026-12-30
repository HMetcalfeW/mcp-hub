package auth

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

type stubOAuthHandler struct {
	tsFn   func(context.Context) (oauth2.TokenSource, error)
	authFn func(context.Context, *http.Request, *http.Response) error
}

func (s *stubOAuthHandler) TokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	return s.tsFn(ctx)
}

func (s *stubOAuthHandler) Authorize(ctx context.Context, req *http.Request, resp *http.Response) error {
	return s.authFn(ctx, req, resp)
}

type errTokenSource struct {
	tok *oauth2.Token
	err error
}

func (e errTokenSource) Token() (*oauth2.Token, error) {
	return e.tok, e.err
}

func TestOAuthRoundTripper(t *testing.T) {
	t.Parallel()

	t.Run("injects OAuth token from DaemonOAuthHandler without mutating caller request", func(t *testing.T) {
		t.Parallel()
		var gotAuth string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		require.NoError(t, store.Put(TokenRecord{
			Server:   "sse-srv",
			Endpoint: srv.URL,
			Token:    &oauth2.Token{AccessToken: "oauth-tok-1", Expiry: time.Now().UTC().Add(time.Hour)},
		}))

		handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
			Server:   "sse-srv",
			Endpoint: srv.URL,
			Store:    store,
		})
		rt := NewOAuthRoundTripper(OAuthRoundTripperOptions{
			Server:   "sse-srv",
			Endpoint: srv.URL,
			Handler:  handler,
		})

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
		require.NoError(t, err)

		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()

		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "Bearer oauth-tok-1", gotAuth)
		assert.Empty(t, req.Header.Get("Authorization"))
	})

	t.Run("delegates 401 and 403 to DaemonOAuthHandler.Authorize", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name         string
			status       int
			wwwAuth      string
			wantSentinel error
		}{
			{name: "401 unauthorized", status: http.StatusUnauthorized, wantSentinel: ErrAuthRequired},
			{name: "403 plain", status: http.StatusForbidden, wantSentinel: ErrForbidden},
			{name: "403 insufficient_scope", status: http.StatusForbidden, wwwAuth: `Bearer error="insufficient_scope"`, wantSentinel: ErrAuthRequired},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				store := NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
				require.NoError(t, store.Put(TokenRecord{
					Server:   "sse-srv",
					Endpoint: "https://sse.example.com/sse",
					Token:    &oauth2.Token{AccessToken: "tok", Expiry: time.Now().UTC().Add(time.Hour)},
				}))
				handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{
					Server:   "sse-srv",
					Endpoint: "https://sse.example.com/sse",
					Store:    store,
				})

				body := testutil.NewTrackingReadCloser("rejected")
				rt := NewOAuthRoundTripper(OAuthRoundTripperOptions{
					Server:   "sse-srv",
					Endpoint: "https://sse.example.com/sse",
					Handler:  handler,
					Base: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
						hdr := make(http.Header)
						if tc.wwwAuth != "" {
							hdr.Set("WWW-Authenticate", tc.wwwAuth)
						}
						return &http.Response{
							StatusCode: tc.status,
							Header:     hdr,
							Body:       body,
						}, nil
					}),
				})

				req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://sse.example.com/sse", nil)
				require.NoError(t, err)

				resp, err := rt.RoundTrip(req)
				if resp != nil {
					_ = resp.Body.Close()
				}
				assert.Nil(t, resp)
				require.ErrorIs(t, err, tc.wantSentinel)
				assert.True(t, body.Closed())
			})
		}
	})

	t.Run("negative handler and token edge cases", func(t *testing.T) {
		t.Parallel()
		netErr := errors.New("tls handshake failed")
		tokErr := errors.New("token source failed")

		tests := []struct {
			name    string
			handler *stubOAuthHandler
			nilHdlr bool
			base    http.RoundTripper
			wantErr error
		}{
			{name: "nil handler", nilHdlr: true, wantErr: ErrAuthRequired},
			{
				name: "TokenSource error",
				handler: &stubOAuthHandler{
					tsFn: func(context.Context) (oauth2.TokenSource, error) {
						return nil, ErrAuthRequired
					},
				},
				wantErr: ErrAuthRequired,
			},
			{
				name: "nil TokenSource",
				handler: &stubOAuthHandler{
					tsFn: func(context.Context) (oauth2.TokenSource, error) {
						return nil, nil
					},
				},
				wantErr: ErrAuthRequired,
			},
			{
				name: "Token error",
				handler: &stubOAuthHandler{
					tsFn: func(context.Context) (oauth2.TokenSource, error) {
						return errTokenSource{err: tokErr}, nil
					},
				},
				wantErr: tokErr,
			},
			{
				name: "empty access token",
				handler: &stubOAuthHandler{
					tsFn: func(context.Context) (oauth2.TokenSource, error) {
						return errTokenSource{tok: &oauth2.Token{}}, nil
					},
				},
				wantErr: ErrAuthRequired,
			},
			{
				name: "base transport error",
				handler: &stubOAuthHandler{
					tsFn: func(context.Context) (oauth2.TokenSource, error) {
						return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
					},
				},
				base: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, netErr
				}),
				wantErr: netErr,
			},
			{
				name: "Authorize returning nil without closing body still drains and closes body",
				handler: &stubOAuthHandler{
					tsFn: func(context.Context) (oauth2.TokenSource, error) {
						return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
					},
					authFn: func(context.Context, *http.Request, *http.Response) error {
						// Deliberately return nil without closing resp.Body to verify defensive drain+close.
						return nil
					},
				},
				base: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusUnauthorized, Body: testutil.NewTrackingReadCloser("401")}, nil
				}),
				wantErr: ErrAuthRequired,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				opts := OAuthRoundTripperOptions{
					Server:   "srv",
					Endpoint: "https://example.com/sse",
					Base:     tc.base,
				}
				if !tc.nilHdlr {
					opts.Handler = tc.handler
				}
				rt := NewOAuthRoundTripper(opts)
				req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://example.com/sse", nil)
				require.NoError(t, err)

				resp, err := rt.RoundTrip(req)
				if resp != nil {
					_ = resp.Body.Close()
				}
				assert.Nil(t, resp)
				require.Error(t, err)
				assert.ErrorIs(t, err, tc.wantErr)
			})
		}

		t.Run("Authorize returning nil without closing oversized body still drains bounded 64KiB and closes", func(t *testing.T) {
			t.Parallel()
			oversized := testutil.NewTrackingReadCloser(string(bytes.Repeat([]byte("z"), 128<<10)))
			rt := NewOAuthRoundTripper(OAuthRoundTripperOptions{
				Server:   "srv",
				Endpoint: "https://example.com/sse",
				Handler: &stubOAuthHandler{
					tsFn: func(context.Context) (oauth2.TokenSource, error) {
						return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"}), nil
					},
					authFn: func(context.Context, *http.Request, *http.Response) error {
						return nil
					},
				},
				Base: testutil.RoundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusUnauthorized, Body: oversized}, nil
				}),
			})
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://example.com/sse", nil)
			require.NoError(t, err)

			resp, err := rt.RoundTrip(req)
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			assert.Nil(t, resp)
			require.ErrorIs(t, err, ErrAuthRequired)
			assert.True(t, oversized.Closed())
			assert.Equal(t, netutil.DefaultMaxDrainBytes, oversized.BytesRead())
		})
	})
}
