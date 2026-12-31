package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

// A path can decode to bytes that are not UTF-8.
func TestRunLoginAtAPathThatIsNotUTF8(t *testing.T) {
	setupIsolatedEnv(t)
	ts := httptest.NewServer(http.NotFoundHandler())
	ts.Close() // signing in fails, and says why
	_, stderr, code := invokeRun(t.Context(), []string{"add", "latin", "--url", ts.URL + "/caf%E9/mcp", "--auth", "oauth"})
	require.Equal(t, exitOK, code, "stderr: %s", stderr)

	_, stderr, code = invokeRun(t.Context(), []string{"login", "latin", "--no-browser"})

	assert.Equal(t, exitError, code)
	assert.Contains(t, stderr, "login failed")
	assert.NotContains(t, stderr, "caf")
}

func TestRunLoginAndLogout(t *testing.T) {
	t.Run("full loopback login with --no-browser, reload, no token leak, and logout", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		oauthSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth})

		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "remote-oauth", "--url", oauthSrv.Endpoint(), "--auth", "oauth",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		var reloadCalls atomic.Int32
		startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/reload" && r.Method == http.MethodPost {
				reloadCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"status":"ok","server_count":1}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))

		errR, errW := io.Pipe()
		stderrDone, visitErrCh := testutil.DriveNoBrowserAuthURL(t, errR, oauthSrv.Server.Client())

		var outBuf bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		code = run(ctx, []string{"login", "remote-oauth", "--no-browser"}, appIO{
			stdin:  strings.NewReader(""),
			stdout: &outBuf,
			stderr: errW,
		})
		_ = errW.Close()

		loginStderr := <-stderrDone
		require.NoError(t, <-visitErrCh)
		require.Equal(t, exitOK, code, "stderr: %s", loginStderr)

		accessTok, refreshTok := oauthSrv.Tokens()
		require.NotEmpty(t, accessTok)
		require.NotEmpty(t, refreshTok)

		stdout := outBuf.String()
		assert.Contains(t, stdout, "authenticated server remote-oauth")
		assert.Contains(t, stdout, oauthSrv.Endpoint())
		assert.Contains(t, stdout, "refresh=yes")
		assert.NotContains(t, stdout, accessTok, "login stdout must never print access token")
		assert.NotContains(t, stdout, refreshTok, "login stdout must never print refresh token")
		assert.NotContains(t, loginStderr, accessTok, "login stderr must never print access token")
		assert.NotContains(t, loginStderr, refreshTok, "login stderr must never print refresh token")
		assert.Equal(t, int32(1), reloadCalls.Load())
		assert.Equal(t, int32(1), oauthSrv.DCRCalls.Load())

		// Verify token persisted to isolated tokens.json with 0600 permissions.
		tokensPath := config.TokensPath(filepath.Join(runtimeDir, "auth"))
		info, err := os.Stat(tokensPath)
		require.NoError(t, err)
		testutil.AssertMode(t, 0o600, info)

		store := auth.NewFileStore(tokensPath)
		rec, err := store.Get("remote-oauth")
		require.NoError(t, err)
		assert.Equal(t, accessTok, rec.Token.AccessToken)
		assert.Equal(t, refreshTok, rec.Token.RefreshToken)

		// hub logout deletes stored token and triggers daemon reload.
		logoutOut, logoutErr, logoutCode := invokeRun(context.Background(), []string{"logout", "remote-oauth"})
		assert.Equal(t, exitOK, logoutCode)
		assert.Equal(t, "logged out of server remote-oauth\n", logoutOut)
		assert.Empty(t, logoutErr)
		assert.Equal(t, int32(2), reloadCalls.Load())

		_, err = store.Get("remote-oauth")
		require.ErrorIs(t, err, auth.ErrTokenNotFound)

		// Repeated logout is idempotent.
		logoutOut, logoutErr, logoutCode = invokeRun(context.Background(), []string{"logout", "remote-oauth"})
		assert.Equal(t, exitOK, logoutCode)
		assert.Equal(t, "logged out of server remote-oauth\n", logoutOut)
		assert.Empty(t, logoutErr)
	})

	t.Run("preregistered client-id and client-secret-env with browser opener hook", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)
		oauthSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
			AuthMode:             config.AuthOAuth,
			ExpectedClientID:     "pre-client-123",
			ExpectedClientSecret: "pre-secret-xyz",
		})

		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "prereg", "--url", oauthSrv.Endpoint(), "--auth", "oauth",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		t.Setenv("TEST_OAUTH_CLIENT_SECRET", "pre-secret-xyz")

		openBrowser, waitBrowser := testutil.SimulateBrowser(t, oauthSrv.Server.Client())
		origOpener := loginOpenBrowser
		loginOpenBrowser = openBrowser
		t.Cleanup(func() { loginOpenBrowser = origOpener })

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		stdout, stderr, code := invokeRun(ctx, []string{
			"login", "--client-id", "pre-client-123", "--client-secret-env", "TEST_OAUTH_CLIENT_SECRET", "prereg",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		cbStatus, _ := waitBrowser()
		assert.Equal(t, http.StatusOK, cbStatus)
		assert.Contains(t, stdout, "authenticated server prereg")
		assert.NotContains(t, stdout, "pre-secret-xyz")
		assert.Equal(t, int32(0), oauthSrv.DCRCalls.Load(), "preregistered client must skip DCR")
	})

	t.Run("trusted repo-local oauth server login succeeds while untrusted is rejected", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)
		oauthSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth})

		repoDir := shortTempDir(t, "mcphub-auth-repo-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoCfgPath := filepath.Join(repoDir, config.RepoConfigFileName)
		repoTOML := fmt.Sprintf("[servers.repo-oauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", oauthSrv.Endpoint())
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		// Untrusted repo server must be rejected with hint to run hub trust.
		stdout, stderr, code := invokeRun(context.Background(), []string{"login", "repo-oauth", "--no-browser"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "hub trust")

		// Trust the repo config -> login succeeds.
		_, stderr, code = invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		errR, errW := io.Pipe()
		stderrDone, visitErrCh := testutil.DriveNoBrowserAuthURL(t, errR, oauthSrv.Server.Client())
		var outBuf bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		code = run(ctx, []string{"login", "repo-oauth", "--no-browser"}, appIO{
			stdin:  strings.NewReader(""),
			stdout: &outBuf,
			stderr: errW,
		})
		_ = errW.Close()
		loginStderr := <-stderrDone
		require.NoError(t, <-visitErrCh)
		require.Equal(t, exitOK, code, "stderr: %s", loginStderr)
		assert.Contains(t, outBuf.String(), "authenticated server repo-oauth")
		assert.Contains(t, loginStderr, `"repo-oauth"`)
		assert.NotContains(t, loginStderr, "repo:", "login prompt must display logical server name, not internal token store key")

		// Negative: repo-local OAuth server returning no auth challenge reports logical name, never repo: key.
		noChallengeSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{NoAuthChallenge: true})
		repoTOMLWithNoAuth := repoTOML + fmt.Sprintf("\n[servers.repo-noauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", noChallengeSrv.Endpoint())
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOMLWithNoAuth), 0o600))
		_, stderr, code = invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		stdout, stderr, code = invokeRun(context.Background(), []string{"login", "repo-noauth", "--no-browser"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, `"repo-noauth"`)
		assert.NotContains(t, stderr, "repo:")

		// Modify repo config -> changed hash rejects login with re-run hint.
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOMLWithNoAuth+"\n# changed\n"), 0o600))
		stdout, stderr, code = invokeRun(context.Background(), []string{"login", "repo-oauth", "--no-browser"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "re-run")
	})

	t.Run("two trusted repos with same oauth server name keep distinct tokens on login and logout (R3)", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		oauthA := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth, Tag: "repo-a"})
		oauthB := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth, Tag: "repo-b"})

		repoA := shortTempDir(t, "mcphub-r3-a-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoA, ".git"), 0o700))
		repoACfg := filepath.Join(repoA, config.RepoConfigFileName)
		require.NoError(t, os.WriteFile(repoACfg, []byte(fmt.Sprintf(
			"[servers.shared-oauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", oauthA.Endpoint(),
		)), 0o600))
		canonicalA, err := filepath.EvalSymlinks(repoACfg)
		require.NoError(t, err)

		repoB := shortTempDir(t, "mcphub-r3-b-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoB, ".git"), 0o700))
		repoBCfg := filepath.Join(repoB, config.RepoConfigFileName)
		require.NoError(t, os.WriteFile(repoBCfg, []byte(fmt.Sprintf(
			"[servers.shared-oauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", oauthB.Endpoint(),
		)), 0o600))
		canonicalB, err := filepath.EvalSymlinks(repoBCfg)
		require.NoError(t, err)

		_, stderr, code := invokeRun(context.Background(), []string{"trust", repoA})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		_, stderr, code = invokeRun(context.Background(), []string{"trust", repoB})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		loginInRepo := func(dir string, srv *testutil.MockOAuthMCPServer) string {
			t.Helper()
			t.Chdir(dir)
			errR, errW := io.Pipe()
			stderrDone, visitErrCh := testutil.DriveNoBrowserAuthURL(t, errR, srv.Server.Client())
			var outBuf bytes.Buffer
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			exitCode := run(ctx, []string{"login", "shared-oauth", "--no-browser"}, appIO{
				stdin:  strings.NewReader(""),
				stdout: &outBuf,
				stderr: errW,
			})
			_ = errW.Close()
			collectedErr := <-stderrDone
			require.NoError(t, <-visitErrCh)
			require.Equal(t, exitOK, exitCode, "stderr: %s", collectedErr)
			assert.Contains(t, collectedErr, `"shared-oauth"`)
			assert.NotContains(t, collectedErr, "repo:")
			return outBuf.String()
		}

		outA := loginInRepo(repoA, oauthA)
		assert.Contains(t, outA, "authenticated server shared-oauth")
		assert.NotContains(t, outA, "repo:")
		outB := loginInRepo(repoB, oauthB)
		assert.Contains(t, outB, "authenticated server shared-oauth")
		assert.NotContains(t, outB, "repo:")

		store := auth.NewFileStore(config.TokensPath(filepath.Join(runtimeDir, "auth")))
		keyA := daemon.TokenStoreKey(canonicalA, "shared-oauth")
		keyB := daemon.TokenStoreKey(canonicalB, "shared-oauth")
		require.NotEqual(t, keyA, keyB)

		recA, err := store.Get(keyA)
		require.NoError(t, err)
		recB, err := store.Get(keyB)
		require.NoError(t, err)
		tokA, _ := oauthA.Tokens()
		tokB, _ := oauthB.Tokens()
		assert.Equal(t, tokA, recA.Token.AccessToken)
		assert.Equal(t, oauthA.Endpoint(), recA.Endpoint)
		assert.Equal(t, tokB, recB.Token.AccessToken)
		assert.Equal(t, oauthB.Endpoint(), recB.Endpoint)

		// Logging out in Repo A deletes ONLY Repo A's token while preserving Repo B's token.
		t.Chdir(repoA)
		logoutOut, logoutErr, logoutCode := invokeRun(context.Background(), []string{"logout", "shared-oauth"})
		assert.Equal(t, exitOK, logoutCode)
		assert.Equal(t, "logged out of server shared-oauth\n", logoutOut)
		assert.Empty(t, logoutErr)

		_, err = store.Get(keyA)
		require.ErrorIs(t, err, auth.ErrTokenNotFound)
		recBAfter, err := store.Get(keyB)
		require.NoError(t, err)
		assert.Equal(t, tokB, recBAfter.Token.AccessToken)
	})

	t.Run("negative login and logout cases", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)
		noChallengeSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{NoAuthChallenge: true})

		_, _, code := invokeRun(context.Background(), []string{"add", "stdio-srv", "--", "/bin/echo"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "none-srv", "--url", "https://mcp.example.com/mcp"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "bearer-srv", "--url", "https://mcp.example.com/mcp", "--auth", "bearer", "--auth-env", "MY_TOK"})
		require.Equal(t, exitOK, code)
		_, _, code = invokeRun(context.Background(), []string{"add", "noauth-oauth", "--url", noChallengeSrv.Endpoint(), "--auth", "oauth"})
		require.Equal(t, exitOK, code)

		tests := []struct {
			name            string
			args            []string
			wantCode        int
			wantStderrSub   string
			forbidStderrSub string
		}{
			{
				name:          "login missing server name",
				args:          []string{"login"},
				wantCode:      exitUsage,
				wantStderrSub: "server name is required",
			},
			{
				name:          "login unexpected second positional",
				args:          []string{"login", "a", "b"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "b"`,
			},
			{
				name:          "login unknown flag",
				args:          []string{"login", "--bogus", "a"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:          "login client-secret-env without client-id",
				args:          []string{"login", "noauth-oauth", "--client-secret-env", "SOME_ENV"},
				wantCode:      exitUsage,
				wantStderrSub: "--client-secret-env requires --client-id",
			},
			{
				name:            "login client-secret-env containing = rejected without echoing secret",
				args:            []string{"login", "noauth-oauth", "--client-id", "cid", "--client-secret-env", "MY_SEC=SUPER_PLAIN_SECRET"},
				wantCode:        exitError,
				wantStderrSub:   "variable name only",
				forbidStderrSub: "SUPER_PLAIN_SECRET",
			},
			{
				name:          "login client-secret-env invalid leading digit rejected",
				args:          []string{"login", "noauth-oauth", "--client-id", "cid", "--client-secret-env", "9INVALID"},
				wantCode:      exitError,
				wantStderrSub: "invalid --client-secret-env variable name",
			},
			{
				name:          "login client-secret-env whitespace only rejected",
				args:          []string{"login", "noauth-oauth", "--client-id", "cid", "--client-secret-env", " "},
				wantCode:      exitError,
				wantStderrSub: "invalid --client-secret-env variable name",
			},
			{
				name:          "login client-secret-env unset env var",
				args:          []string{"login", "noauth-oauth", "--client-id", "cid", "--client-secret-env", "DEFINITELY_UNSET_MCP_HUB_SECRET"},
				wantCode:      exitError,
				wantStderrSub: "is not set or empty",
			},
			{
				name:          "login missing server in config",
				args:          []string{"login", "unknown-srv"},
				wantCode:      exitError,
				wantStderrSub: "not found in config",
			},
			{
				name:          "login stdio server rejected",
				args:          []string{"login", "stdio-srv"},
				wantCode:      exitError,
				wantStderrSub: "only supports http servers",
			},
			{
				name:          "login http none auth server rejected",
				args:          []string{"login", "none-srv"},
				wantCode:      exitError,
				wantStderrSub: `requires auth = "oauth"`,
			},
			{
				name:          "login http bearer auth server rejected",
				args:          []string{"login", "bearer-srv"},
				wantCode:      exitError,
				wantStderrSub: `requires auth = "oauth"`,
			},
			{
				name:          "login server without OAuth challenge fails",
				args:          []string{"login", "noauth-oauth", "--no-browser"},
				wantCode:      exitError,
				wantStderrSub: "did not require OAuth",
			},
			{
				name:          "logout missing server name",
				args:          []string{"logout"},
				wantCode:      exitUsage,
				wantStderrSub: "exactly one server name is required",
			},
			{
				name:          "logout extra positional",
				args:          []string{"logout", "a", "b"},
				wantCode:      exitUsage,
				wantStderrSub: "exactly one server name is required",
			},
			{
				name:          "logout unknown flag",
				args:          []string{"logout", "--bad", "a"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, stdout)
				assert.Contains(t, stderr, tc.wantStderrSub)
				if tc.forbidStderrSub != "" {
					assert.NotContains(t, stderr, tc.forbidStderrSub)
				}
			})
		}

		// Write errors on stdout return exit 1 for logout and writeLoginConfirmation.
		var errBuf bytes.Buffer
		code = run(context.Background(), []string{"logout", "noauth-oauth"}, appIO{
			stdin:  strings.NewReader(""),
			stdout: failWriter{err: errors.New("broken stdout")},
			stderr: &errBuf,
		})
		assert.Equal(t, exitError, code)
		assert.Contains(t, errBuf.String(), "broken stdout")

		require.Error(t, writeLoginConfirmation(failWriter{err: errors.New("boom")}, "s", &auth.LoginResult{
			Server:   "s",
			Endpoint: "https://example.com/mcp",
		}))

		// S8: writeLoginConfirmation redacts query strings/credentials from endpoint URLs.
		var confirmBuf bytes.Buffer
		require.NoError(t, writeLoginConfirmation(&confirmBuf, "linear", &auth.LoginResult{
			Server:     "linear",
			Endpoint:   "https://user:pass@mcp.example.com/mcp?token=LOGIN_CONFIRM_SECRET#frag",
			Scopes:     []string{"read"},
			HasRefresh: true,
		}))
		assert.Contains(t, confirmBuf.String(), "https://mcp.example.com/mcp")
		assert.NotContains(t, confirmBuf.String(), "LOGIN_CONFIRM_SECRET")
		assert.NotContains(t, confirmBuf.String(), "pass")
		assert.NotContains(t, confirmBuf.String(), "#frag")
	})
}

func TestRunLoginConsentPromptFlag(t *testing.T) {
	for name, c := range map[string]struct {
		flags  []string
		prompt string
	}{
		"added":    {prompt: "consent"},
		"left out": {flags: []string{"--no-consent-prompt"}},
	} {
		t.Run(name, func(t *testing.T) {
			setupIsolatedEnv(t)
			oauthSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth})
			_, stderr, code := invokeRun(t.Context(), []string{"add", "srv", "--url", oauthSrv.Endpoint(), "--auth", "oauth"})
			require.Equal(t, exitOK, code, "stderr: %s", stderr)
			openBrowser, waitBrowser := testutil.SimulateBrowser(t, oauthSrv.Server.Client())
			origOpener := loginOpenBrowser
			loginOpenBrowser = openBrowser
			t.Cleanup(func() { loginOpenBrowser = origOpener })

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			_, stderr, code = invokeRun(ctx, append([]string{"login", "srv"}, c.flags...))
			waitBrowser()

			require.Equal(t, exitOK, code, "stderr: %s", stderr)
			assert.Equal(t, c.prompt, oauthSrv.LastAuthParams().Get("prompt"))
		})
	}
}
