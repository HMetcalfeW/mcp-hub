package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestRunSync(t *testing.T) {
	mockBin := os.Args[0]

	t.Run("empty config offline text and json", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)

		stdout, stderr, code := invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitOK, code)
		assert.Equal(t, "no servers configured\n", stdout)
		assert.Empty(t, stderr)

		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)

		var report catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &report))
		assert.Equal(t, 0, report.Failed)
		assert.NotNil(t, report.Servers)
		assert.Empty(t, report.Servers)

		catPath := config.CatalogPath(filepath.Join(runtimeDir, "cache"))
		_, statErr := os.Stat(catPath)
		assert.NoError(t, statErr)
	})

	t.Run("all servers, single server, interspersed flags, drift, and copy-pasteable TOML", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		versionFile := filepath.Join(runtimeDir, "ver.txt")
		require.NoError(t, os.WriteFile(versionFile, []byte("v1\n"), 0o600))

		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "srv.one", "--scope", "shared",
			"--", mockBin, e2eMockFlag, "m2", "--version-file", versionFile,
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		_, stderr, code = invokeRun(context.Background(), []string{
			"add", "other", "--scope", "session",
			"--", mockBin, e2eMockFlag, "echo",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		// Interspersed --json before server name syncs only that server.
		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json", "srv.one"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)

		var singleReport catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &singleReport))
		assert.Equal(t, 0, singleReport.Failed)
		require.Len(t, singleReport.Servers, 1)
		assert.Equal(t, "srv.one", singleReport.Servers[0].Server)
		assert.Equal(t, 5, singleReport.Servers[0].ToolCount)
		assert.Equal(t, catalog.TierCounts{Read: 1, Write: 2, Destructive: 2}, singleReport.Servers[0].Tiers)
		require.Len(t, singleReport.Servers[0].CandidateOverrides, 1)
		v1Hash := singleReport.Servers[0].CandidateOverrides[0].DefinitionHash

		// Full text sync renders table + valid copy-pasteable TOML with quoted dotted server key.
		stdout, stderr, code = invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "SERVER")
		assert.Contains(t, stdout, "READ/WRITE/DESTRUCTIVE")
		assert.Contains(t, stdout, "srv.one")
		assert.Contains(t, stdout, "other")
		assert.Contains(t, stdout, "1/2/2")
		assert.Contains(t, stdout, "CANDIDATE read_only_overrides")
		assert.Contains(t, stdout, `[[servers."srv.one".read_only_overrides]]`)

		// Verify the emitted TOML snippet parses cleanly when appended to config.toml.
		_, snippet, found := strings.Cut(stdout, "CANDIDATE read_only_overrides (paste into config.toml after review):\n")
		require.True(t, found)
		rawCfg, err := os.ReadFile(cfgPath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(cfgPath, append(append(rawCfg, '\n'), []byte(snippet)...), 0o600))

		loadedCfg, err := config.Load(cfgPath)
		require.NoError(t, err)
		require.Len(t, loadedCfg.Servers["srv.one"].ReadOnlyOverrides, 1)
		assert.Equal(t, "get_report", loadedCfg.Servers["srv.one"].ReadOnlyOverrides[0].Tool)
		assert.Equal(t, v1Hash, loadedCfg.Servers["srv.one"].ReadOnlyOverrides[0].DefinitionHash)

		// Mutate server definition to v2 -> sync reports DRIFT WARNINGS + invalidated override.
		require.NoError(t, os.WriteFile(versionFile, []byte("v2\n"), 0o600))
		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "srv.one"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "~1 drift")
		assert.Contains(t, stdout, "DRIFT WARNINGS:")
		assert.Contains(t, stdout, "srv.one__get_report")
		assert.Contains(t, stdout, "override_invalidated")
		assert.Contains(t, stdout, "[read_only_override invalidated]")
	})

	t.Run("best-effort reload notifies running daemon and warns on HTTP error", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "srv", "--", mockBin, e2eMockFlag, "echo",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		var reloadCalls atomic.Int32
		var reloadStatus atomic.Int32
		reloadStatus.Store(http.StatusOK)

		startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/reload" && r.Method == http.MethodPost {
				reloadCalls.Add(1)
				st := int(reloadStatus.Load())
				w.WriteHeader(st)
				if st == http.StatusOK {
					_, _ = w.Write([]byte(`{"status":"ok","server_count":1}`))
				} else {
					_, _ = w.Write([]byte(`{"error":"simulated reload error"}`))
				}
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))

		stdout, stderr, code := invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "srv")
		assert.Equal(t, int32(1), reloadCalls.Load())

		reloadStatus.Store(http.StatusInternalServerError)
		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Contains(t, stderr, "warning: daemon reload failed")
		assert.Contains(t, stderr, "simulated reload error")
		var report catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &report))
		assert.Equal(t, 0, report.Failed)
		assert.Equal(t, int32(2), reloadCalls.Load())
	})

	t.Run("partial failure persists healthy servers and exits 1", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)

		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "healthy", "--", mockBin, e2eMockFlag, "echo",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		_, stderr, code = invokeRun(context.Background(), []string{
			"add", "broken", "--", mockBin, e2eMockFlag, "multiline-err",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		stdout, _, code := invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitError, code)
		assert.Contains(t, stdout, "ERROR")
		assert.Contains(t, stdout, "healthy")
		assert.Contains(t, stdout, "broken")

		// Every table line stays single-line despite multiline stderr from broken server.
		lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
		require.Len(t, lines, 3, "expected header + 2 rows, got:\n%s", stdout)
		for _, line := range lines {
			assert.NotContains(t, line, "\t")
			assert.NotContains(t, line, "\r")
		}

		// Healthy server was still persisted to catalog.json.
		catPath := config.CatalogPath(filepath.Join(runtimeDir, "cache"))
		cat, err := catalog.Load(catPath)
		require.NoError(t, err)
		require.Contains(t, cat.Servers, "healthy")
		assert.Empty(t, cat.Servers["healthy"].LastError)
		assert.Len(t, cat.Servers["healthy"].Tools, 1)
		require.Contains(t, cat.Servers, "broken")
		assert.NotEmpty(t, cat.Servers["broken"].LastError)

		// --json mode also exits 1 with valid JSON report.
		jsonOut, _, jsonCode := invokeRun(context.Background(), []string{"sync", "--json"})
		assert.Equal(t, exitError, jsonCode)
		var report catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &report))
		assert.Equal(t, 1, report.Failed)
		require.Len(t, report.Servers, 2)
	})

	t.Run("canceled context mid-sync exits 1 without modifying healthy catalog.json (R3)", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		catPath := config.CatalogPath(filepath.Join(runtimeDir, "cache"))

		// Seed a healthy catalog.json first.
		_, stderr, code := invokeRun(context.Background(), []string{
			"add", "healthy", "--", mockBin, e2eMockFlag, "echo",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		_, stderr, code = invokeRun(context.Background(), []string{"sync"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		beforeBytes, err := os.ReadFile(catPath)
		require.NoError(t, err)
		require.Contains(t, string(beforeBytes), `"healthy"`)

		// Stub daemon to assert POST /v1/reload is skipped when sync is canceled.
		var reloadCalls atomic.Int32
		startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/reload" {
				reloadCalls.Add(1)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok","server_count":2}`))
		}))

		// Pre-canceled context returns exit 1 immediately without touching catalog.json or reloading.
		preCanceled, preCancel := context.WithCancel(context.Background())
		preCancel()
		preOut, preErr, preCode := invokeRun(preCanceled, []string{"sync"})
		assert.Equal(t, exitError, preCode)
		assert.Empty(t, preOut)
		assert.Contains(t, preErr, context.Canceled.Error())
		assert.Equal(t, int32(0), reloadCalls.Load())

		afterPreBytes, err := os.ReadFile(catPath)
		require.NoError(t, err)
		assert.Equal(t, beforeBytes, afterPreBytes)

		// Add a hanging server that signals startup via readyFile so we cancel genuinely mid-sync.
		readyFile := filepath.Join(runtimeDir, "slow-started")
		_, stderr, code = invokeRun(context.Background(), []string{
			"add", "slow", "--", "/bin/sh", "-c", `printf ready > "$1"; exec sleep 30`, "_", readyFile,
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		// Reset reload counter after `hub add` triggered its own best-effort reload.
		reloadCalls.Store(0)

		syncCtx, cancelSync := context.WithCancel(context.Background())
		defer cancelSync()

		type syncResult struct {
			stdout string
			stderr string
			code   int
		}
		resCh := make(chan syncResult, 1)
		go func() {
			out, errOut, exitCode := invokeRun(syncCtx, []string{"sync"})
			resCh <- syncResult{stdout: out, stderr: errOut, code: exitCode}
		}()

		require.Eventually(t, func() bool {
			_, statErr := os.Stat(readyFile)
			return statErr == nil
		}, 5*time.Second, 20*time.Millisecond, "slow upstream did not start during sync")

		cancelSync()

		var res syncResult
		select {
		case res = <-resCh:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "timed out waiting for canceled hub sync to exit")
		}

		assert.Equal(t, exitError, res.code)
		assert.Empty(t, res.stdout)
		assert.Contains(t, res.stderr, context.Canceled.Error())
		assert.Equal(t, int32(0), reloadCalls.Load(), "canceled sync must not reload daemon")

		afterBytes, err := os.ReadFile(catPath)
		require.NoError(t, err)
		assert.Equal(t, beforeBytes, afterBytes, "canceled hub sync must leave healthy catalog.json untouched")

		cat, err := catalog.Load(catPath)
		require.NoError(t, err)
		require.Contains(t, cat.Servers, "healthy")
		assert.Empty(t, cat.Servers["healthy"].LastError)
		assert.Len(t, cat.Servers["healthy"].Tools, 1)
		assert.NotContains(t, cat.Servers, "slow")
	})

	t.Run("negative flags, missing server, corrupt config, corrupt catalog, and write error", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		tests := []struct {
			name          string
			args          []string
			wantCode      int
			wantStderrSub string
		}{
			{
				name:          "missing server in config",
				args:          []string{"sync", "nonexistent"},
				wantCode:      exitError,
				wantStderrSub: "server not found",
			},
			{
				name:          "extra positional argument",
				args:          []string{"sync", "first", "second"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "second"`,
			},
			{
				name:          "unknown flag",
				args:          []string{"sync", "--bogus"},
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
			})
		}

		// Corrupt catalog.json returns exit 1.
		cacheDir := filepath.Join(runtimeDir, "cache")
		require.NoError(t, os.MkdirAll(cacheDir, 0o700))
		catPath := config.CatalogPath(cacheDir)
		require.NoError(t, os.WriteFile(catPath, []byte("{corrupt"), 0o600))
		stdout, stderr, code := invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "parse catalog")
		require.NoError(t, os.Remove(catPath))

		// Corrupt config.toml returns exit 1.
		require.NoError(t, os.WriteFile(cfgPath, []byte("invalid = [toml"), 0o600))
		stdout, stderr, code = invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "invalid config")
		require.NoError(t, os.Remove(cfgPath))

		// Write errors on stdout return exit 1 for both text and --json.
		for _, args := range [][]string{{"sync"}, {"sync", "--json"}} {
			var errBuf bytes.Buffer
			code := run(context.Background(), args, appIO{
				stdin:  strings.NewReader(""),
				stdout: failWriter{err: errors.New("broken stdout")},
				stderr: &errBuf,
			})
			assert.Equal(t, exitError, code)
			assert.Contains(t, errBuf.String(), "broken stdout")
		}
	})
}

func TestSyncFormattingHelpers(t *testing.T) {
	t.Parallel()

	t.Run("formatSyncChanges covers all combinations", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name string
			in   catalog.ServerSyncReport
			want string
		}{
			{name: "no changes", in: catalog.ServerSyncReport{}, want: "-"},
			{name: "added only", in: catalog.ServerSyncReport{Added: 3}, want: "+3"},
			{name: "removed only", in: catalog.ServerSyncReport{Removed: 2}, want: "-2"},
			{
				name: "added removed and drift",
				in: catalog.ServerSyncReport{
					Added:   1,
					Removed: 2,
					Drift:   []catalog.DriftEntry{{ToolID: "s__t"}},
				},
				want: "+1 -2 ~1 drift",
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				assert.Equal(t, tc.want, formatSyncChanges(tc.in))
			})
		}
	})

	t.Run("formatDriftLine handles empty and present old hash/tier", func(t *testing.T) {
		t.Parallel()
		full := formatDriftLine(catalog.DriftEntry{
			ToolID:              "srv__get_x",
			Kind:                "override_invalidated",
			OldHash:             strings.Repeat("a", 64),
			NewHash:             strings.Repeat("b", 64),
			OldTier:             guard.TierRead,
			NewTier:             guard.TierWrite,
			OverrideInvalidated: true,
		})
		assert.Contains(t, full, "srv__get_x (override_invalidated)")
		assert.Contains(t, full, "hash aaaaaaaaaaaa -> bbbbbbbbbbbb")
		assert.Contains(t, full, "tier read -> write")
		assert.Contains(t, full, "[read_only_override invalidated]")

		firstSeen := formatDriftLine(catalog.DriftEntry{
			ToolID:  "srv__new_x",
			Kind:    "override_invalidated",
			NewHash: "short123",
			NewTier: guard.TierWrite,
		})
		assert.Contains(t, firstSeen, "hash short123")
		assert.Contains(t, firstSeen, "tier write")
		assert.NotContains(t, firstSeen, "->")
	})

	t.Run("formatTOMLKey quotes non-bare keys", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "simple_srv-1", formatTOMLKey("simple_srv-1"))
		assert.Equal(t, `"dotted.srv"`, formatTOMLKey("dotted.srv"))
		assert.Equal(t, `""`, formatTOMLKey(""))
	})

	t.Run("sanitizeTableError collapses whitespace and truncates cleanly on UTF-8 boundary", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, "a b c", sanitizeTableError("  a\n\tb\r\n c "))

		// 120 copies of 2-byte UTF-8 rune 'é' = 240 bytes -> truncated <= maxTableErrorBytes with valid UTF-8.
		longUTF8 := strings.Repeat("é", 120)
		got := sanitizeTableError(longUTF8)
		assert.LessOrEqual(t, len(got), maxTableErrorBytes)
		assert.True(t, strings.HasSuffix(got, "..."))
		assert.True(t, utf8.ValidString(got))
	})

	t.Run("writeSyncReport handles write errors cleanly", func(t *testing.T) {
		t.Parallel()
		rep := &catalog.SyncReport{
			Servers: []catalog.ServerSyncReport{
				{
					Server: "s",
					Status: "ok",
					Drift: []catalog.DriftEntry{
						{ToolID: "s__t", Kind: "modified", NewHash: "abc", NewTier: guard.TierWrite},
					},
					CandidateOverrides: []catalog.CandidateOverride{
						{Server: "s", Tool: "get_a", ToolID: "s__get_a", DefinitionHash: strings.Repeat("f", 64)},
					},
				},
			},
		}
		require.Error(t, writeSyncReport(failWriter{err: errors.New("write boom")}, rep))
		require.Error(t, writeSyncReport(failWriter{err: errors.New("write boom")}, nil))

		authRep := &catalog.SyncReport{
			Servers: []catalog.ServerSyncReport{
				{
					Server: "oauth-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  "authentication required",
				},
			},
		}
		require.Error(t, writeSyncAuthHints(failWriter{err: errors.New("hint boom")}, authRep.Servers))
		assert.Equal(t, "run: hub login oauth-srv", formatAuthRequiredHint(authRep.Servers[0]))
		assert.Equal(t, "set environment variable MY_TOK", formatAuthRequiredHint(catalog.ServerSyncReport{
			Server: "bearer-srv",
			Status: catalog.SyncStatusAuthRequired,
			Error:  `authentication required for server "bearer-srv": environment variable MY_TOK is not set; set environment variable MY_TOK`,
		}))
		assert.Equal(t, "missing environment variable MY_TOK", formatAuthRequiredHint(catalog.ServerSyncReport{
			Server: "bearer-srv",
			Status: catalog.SyncStatusAuthRequired,
			Error:  "missing environment variable MY_TOK",
		}))
	})
}

func TestRunSyncHTTPAuthAndRepoServers(t *testing.T) {
	t.Run("syncs HTTP, SSE, Bearer, and OAuth servers with auth_required hints", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)

		streamSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthNone, Tag: "stream"})
		sseSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthNone, SSEOnly: true, Tag: "sse"})
		bearerSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthBearer, BearerToken: "sync-bearer-tok"})
		oauthSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth})

		for _, args := range [][]string{
			{"add", "http-open", "--url", streamSrv.Endpoint()},
			{"add", "http-sse", "--url", sseSrv.Endpoint()},
			{"add", "http-bearer", "--url", bearerSrv.Endpoint(), "--auth", "bearer", "--auth-env", "SYNC_BEARER_TEST_TOK"},
			{"add", "http-oauth", "--url", oauthSrv.Endpoint(), "--auth", "oauth"},
		} {
			_, stderr, code := invokeRun(context.Background(), args)
			require.Equal(t, exitOK, code, "args=%v stderr=%s", args, stderr)
		}

		// Without Bearer env var or OAuth token, sync reports auth_required with actionable hints and exits 1.
		stdout, stderr, code := invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "http-open")
		assert.Contains(t, stdout, "http-sse")
		assert.Contains(t, stdout, catalog.SyncStatusAuthRequired)
		assert.Contains(t, stdout, "AUTH REQUIRED:")
		assert.Contains(t, stdout, "http-oauth: run: hub login http-oauth")
		assert.Contains(t, stdout, "http-bearer: set environment variable SYNC_BEARER_TEST_TOK")

		// JSON output includes auth_required status for both unauthenticated servers.
		jsonOut, _, jsonCode := invokeRun(context.Background(), []string{"sync", "--json"})
		assert.Equal(t, exitError, jsonCode)
		var authReport catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &authReport))
		assert.Equal(t, 2, authReport.Failed)
		bySrv := make(map[string]catalog.ServerSyncReport, len(authReport.Servers))
		for _, s := range authReport.Servers {
			bySrv[s.Server] = s
		}
		assert.Equal(t, catalog.SyncStatusOK, bySrv["http-open"].Status)
		assert.Equal(t, catalog.SyncStatusOK, bySrv["http-sse"].Status)
		assert.Equal(t, catalog.SyncStatusAuthRequired, bySrv["http-bearer"].Status)
		assert.Equal(t, catalog.SyncStatusAuthRequired, bySrv["http-oauth"].Status)

		// Authenticate Bearer (env var) + OAuth (store token matching mock server) -> full sync succeeds!
		t.Setenv("SYNC_BEARER_TEST_TOK", "sync-bearer-tok")
		oauthSrv.SetTokens("seeded-oauth-access-token", "")
		store := auth.NewFileStore(config.TokensPath(filepath.Join(runtimeDir, "auth")))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   "http-oauth",
			Endpoint: oauthSrv.Endpoint(),
			Token: &oauth2.Token{
				AccessToken: "seeded-oauth-access-token",
				TokenType:   "Bearer",
				Expiry:      time.Now().Add(time.Hour),
			},
		}))

		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		var okReport catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &okReport))
		assert.Equal(t, 0, okReport.Failed)
		require.Len(t, okReport.Servers, 4)
		for _, s := range okReport.Servers {
			assert.Equal(t, catalog.SyncStatusOK, s.Status)
			assert.Equal(t, 3, s.ToolCount)
		}
	})

	t.Run("repo-local server sync blocks untrusted, runs trusted offline and online without polluting catalog.json", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		repoHTTP := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthNone, Tag: "repo-sync"})

		repoDir := shortTempDir(t, "mcphub-sync-repo-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoCfgPath := filepath.Join(repoDir, config.RepoConfigFileName)
		repoTOML := fmt.Sprintf("[servers.repo-srv]\ntransport = \"http\"\nurl = %q\n", repoHTTP.Endpoint())
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		// Untrusted repo server must be blocked with exit 1.
		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "repo-srv"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "hub trust")

		// Trust repo config -> offline sync succeeds without writing repo-srv into global catalog.json.
		_, stderr, code = invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "repo-srv", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		var offlineRepoReport catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &offlineRepoReport))
		assert.Equal(t, 0, offlineRepoReport.Failed)
		require.Len(t, offlineRepoReport.Servers, 1)
		assert.Equal(t, "repo-srv", offlineRepoReport.Servers[0].Server)
		assert.Equal(t, 3, offlineRepoReport.Servers[0].ToolCount)

		globalCat, err := catalog.Load(config.CatalogPath(filepath.Join(runtimeDir, "cache")))
		require.NoError(t, err)
		assert.NotContains(t, globalCat.Servers, "repo-srv", "global catalog.json must never store repo servers")

		// With running daemon -> sync delegates via POST /v1/sync and updates daemon's in-memory repo catalog.
		_ = startInProcessDaemon(t, runtimeDir, cfgPath, Version)
		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "repo-srv", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		var onlineRepoReport catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &onlineRepoReport))
		assert.Equal(t, 0, onlineRepoReport.Failed)
		require.Len(t, onlineRepoReport.Servers, 1)
		assert.Equal(t, "repo-srv", onlineRepoReport.Servers[0].Server)

		globalCat, err = catalog.Load(config.CatalogPath(filepath.Join(runtimeDir, "cache")))
		require.NoError(t, err)
		assert.NotContains(t, globalCat.Servers, "repo-srv")

		// Forbidden [policy] in .mcp-hub.toml blocks explicit non-global sync while allowing global sync.
		require.NoError(t, os.WriteFile(repoCfgPath, []byte("[policy]\ndefault_destructive = \"allow\"\n"), 0o600))
		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "repo-srv"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, config.ErrRepoPolicyForbidden.Error())

		stdout, stderr, code = invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Equal(t, "no servers configured\n", stdout)
	})

	t.Run("offline repo OAuth sync uses repo-scoped token keys across two repos (R3)", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		oauthA := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth, Tag: "sync-a"})
		oauthB := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth, Tag: "sync-b"})

		oauthA.SetTokens("tok-repo-a", "")
		oauthB.SetTokens("tok-repo-b", "")

		repoA := shortTempDir(t, "mcphub-sync-r3a-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoA, ".git"), 0o700))
		repoACfg := filepath.Join(repoA, config.RepoConfigFileName)
		require.NoError(t, os.WriteFile(repoACfg, []byte(fmt.Sprintf(
			"[servers.repo-oauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", oauthA.Endpoint(),
		)), 0o600))
		canonicalA, err := filepath.EvalSymlinks(repoACfg)
		require.NoError(t, err)

		repoB := shortTempDir(t, "mcphub-sync-r3b-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoB, ".git"), 0o700))
		repoBCfg := filepath.Join(repoB, config.RepoConfigFileName)
		require.NoError(t, os.WriteFile(repoBCfg, []byte(fmt.Sprintf(
			"[servers.repo-oauth]\ntransport = \"http\"\nurl = %q\nauth = \"oauth\"\n", oauthB.Endpoint(),
		)), 0o600))
		canonicalB, err := filepath.EvalSymlinks(repoBCfg)
		require.NoError(t, err)

		_, stderr, code := invokeRun(context.Background(), []string{"trust", repoA})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		_, stderr, code = invokeRun(context.Background(), []string{"trust", repoB})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		// Before login, offline sync in Repo A reports auth_required with logical name (never internal repo: key).
		t.Chdir(repoA)
		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "repo-oauth"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, catalog.SyncStatusAuthRequired)
		assert.Contains(t, stdout, "repo-oauth: run: hub login repo-oauth")
		assert.NotContains(t, stdout, "repo:")

		// Seed distinct repo-scoped tokens in FileStore -> both repos sync offline cleanly.
		store := auth.NewFileStore(config.TokensPath(filepath.Join(runtimeDir, "auth")))
		keyA := daemon.TokenStoreKey(canonicalA, "repo-oauth")
		keyB := daemon.TokenStoreKey(canonicalB, "repo-oauth")
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   keyA,
			Endpoint: oauthA.Endpoint(),
			Token:    &oauth2.Token{AccessToken: "tok-repo-a", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)},
		}))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   keyB,
			Endpoint: oauthB.Endpoint(),
			Token:    &oauth2.Token{AccessToken: "tok-repo-b", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)},
		}))

		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "repo-oauth", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		var repA catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &repA))
		assert.Equal(t, 0, repA.Failed)
		require.Len(t, repA.Servers, 1)
		assert.Equal(t, 3, repA.Servers[0].ToolCount)

		// Delete Repo A's token -> Repo A returns auth_required while Repo B still succeeds!
		require.NoError(t, store.Delete(keyA))

		stdout, _, code = invokeRun(context.Background(), []string{"sync", "repo-oauth"})
		assert.Equal(t, exitError, code)
		assert.Contains(t, stdout, catalog.SyncStatusAuthRequired)

		t.Chdir(repoB)
		stdout, stderr, code = invokeRun(context.Background(), []string{"sync", "repo-oauth", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		var repB catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &repB))
		assert.Equal(t, 0, repB.Failed)
		require.Len(t, repB.Servers, 1)
		assert.Equal(t, 3, repB.Servers[0].ToolCount)
	})
}
