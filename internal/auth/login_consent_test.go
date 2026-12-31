package auth

import (
	"bytes"
	"context"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestLoginAsksForConsentWithOfflineAccess(t *testing.T) {
	const base = "https://as.example/authorize?client_id=c&state=s"
	for name, c := range map[string]struct {
		query           string
		noConsentPrompt bool
		added           string
	}{
		"offline_access":            {query: "&scope=mcp%3Aread+offline_access", added: "&prompt=consent"},
		"no offline_access":         {query: "&scope=mcp%3Aread"},
		"the word as part of other": {query: "&scope=x_offline_access+offline_access_x"},
		"a prompt is there":         {query: "&scope=offline_access&prompt=login"},
		"an empty prompt is there":  {query: "&scope=offline_access&prompt="},
		"turned off":                {query: "&scope=offline_access", noConsentPrompt: true},
	} {
		t.Run(name, func(t *testing.T) {
			cb, err := startCallbackServer(t.Context(), log.New(io.Discard, "", 0))
			require.NoError(t, err)
			defer cb.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var printed bytes.Buffer
			var opened string

			_, err = fetchAuthorizationCode(ctx, &resolvedLoginOpts{
				noConsentPrompt: c.noConsentPrompt,
				promptOut:       &printed,
				oauthClient:     &http.Client{},
				callbackTimeout: time.Minute,
				openBrowser: func(_ context.Context, rawURL string) error {
					opened = rawURL
					cancel() // there is no callback to wait for
					return nil
				},
			}, cb, &loginState{}, &mcpauth.AuthorizationArgs{URL: base + c.query})

			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, base+c.query+c.added, opened)
			assert.Contains(t, printed.String(), "\n"+base+c.query+c.added+"\n")
		})
	}
}

func TestLoginNamesTheFlagWhenTheServerRefusesAfterAPromptWasAdded(t *testing.T) {
	for name, c := range map[string]struct {
		server          testutil.MockOAuthMCPConfig
		noConsentPrompt bool
		says            string
		names           bool
	}{
		// Also what a server may send when the person may not consent.
		"access_denied":    {server: testutil.MockOAuthMCPConfig{CallbackError: "access_denied"}, says: "access_denied", names: true},
		"consent_required": {server: testutil.MockOAuthMCPConfig{CallbackError: "consent_required"}, says: "consent_required", names: true},
		"no prompt added":  {server: testutil.MockOAuthMCPConfig{CallbackError: "access_denied"}, says: "access_denied", noConsentPrompt: true},
		"no answer":        {server: testutil.MockOAuthMCPConfig{HangAuthorize: true}, says: "timed out"},
	} {
		t.Run(name, func(t *testing.T) {
			c.server.AuthMode = "oauth"
			mock := testutil.NewMockOAuthMCPServer(t, c.server)
			opener, waitCB := testutil.SimulateBrowser(t, mock.Server.Client())

			_, err := Login(t.Context(), LoginOptions{
				Server:          "srv",
				Endpoint:        mock.Endpoint(),
				Store:           NewFileStore(filepath.Join(t.TempDir(), "tokens.json")),
				NoConsentPrompt: c.noConsentPrompt,
				OpenBrowser:     opener,
				HTTPClient:      mock.Server.Client(),
				CallbackTimeout: 2 * time.Second,
			})
			waitCB()

			require.ErrorContains(t, err, c.says)
			if c.names {
				assert.ErrorContains(t, err, "try --no-consent-prompt")
			} else {
				assert.NotContains(t, err.Error(), "--no-consent-prompt")
			}
		})
	}
}
