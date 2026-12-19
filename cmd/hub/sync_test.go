package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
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
	})

	t.Run("formatAuthRequiredHint extracts explicit hints and falls back cleanly", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name           string
			srv            catalog.ServerSyncReport
			want           string
			wantNotContain string
		}{
			{
				name: "oauth fallback when no explicit hint",
				srv: catalog.ServerSyncReport{
					Server: "oauth-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  "authentication required",
				},
				want: "run: hub login oauth-srv",
			},
			{
				name: "oauth explicit backticked login hint normalizes to run prefix",
				srv: catalog.ServerSyncReport{
					Server: "oauth-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  `authentication required for server "oauth-srv": no stored OAuth token; run ` + "`hub login oauth-srv`",
				},
				want: "run: hub login oauth-srv",
			},
			{
				name: "bearer missing env var extracts trailing hint",
				srv: catalog.ServerSyncReport{
					Server: "bearer-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  `authentication required for server "bearer-srv": environment variable MY_TOK is not set; set environment variable MY_TOK`,
				},
				want: "set environment variable MY_TOK",
			},
			{
				name: "bearer env var message without semicolon preserves message",
				srv: catalog.ServerSyncReport{
					Server: "bearer-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  "missing environment variable MY_TOK",
				},
				want: "missing environment variable MY_TOK",
			},
			{
				name: "bearer missing auth_env surfaces explicit config hint",
				srv: catalog.ServerSyncReport{
					Server: "bearer-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  `authentication required for server "bearer-srv": bearer auth_env is not configured; configure auth_env for bearer authentication`,
				},
				want:           "configure auth_env for bearer authentication",
				wantNotContain: "run: hub login",
			},
			{
				name: "auth none 401 surfaces configure auth hint instead of hub login",
				srv: catalog.ServerSyncReport{
					Server: "open-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  `authentication required for server "open-srv": upstream server returned HTTP 401 Unauthorized; configure auth = "bearer" or "oauth" for server "open-srv" in config.toml`,
				},
				want:           `configure auth = "bearer" or "oauth" for server "open-srv" in config.toml`,
				wantNotContain: "run: hub login",
			},
			{
				name: "multiple semicolons extracts trailing hint",
				srv: catalog.ServerSyncReport{
					Server: "open-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  `connect failed; upstream returned 401; configure auth = "bearer" or "oauth" for server "open-srv" in config.toml`,
				},
				want:           `configure auth = "bearer" or "oauth" for server "open-srv" in config.toml`,
				wantNotContain: "run: hub login",
			},
			{
				name: "blank trailing hint falls back to hub login",
				srv: catalog.ServerSyncReport{
					Server: "fallback-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  "authentication required;   ",
				},
				want: "run: hub login fallback-srv",
			},
			{
				name: "blank trailing hint with environment variable preserves bearer message",
				srv: catalog.ServerSyncReport{
					Server: "bearer-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  "missing environment variable MY_TOK;   ",
				},
				want: "missing environment variable MY_TOK;",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				got := formatAuthRequiredHint(tc.srv)
				assert.Equal(t, tc.want, got)
				if tc.wantNotContain != "" {
					assert.NotContains(t, got, tc.wantNotContain)
				}
			})
		}

		// Rendered report prints the auth=none configure hint in AUTH REQUIRED without hub login.
		var buf bytes.Buffer
		err := writeSyncReport(&buf, &catalog.SyncReport{
			Failed: 1,
			Servers: []catalog.ServerSyncReport{
				{
					Server: "open-srv",
					Status: catalog.SyncStatusAuthRequired,
					Error:  `authentication required for server "open-srv": upstream server returned HTTP 401 Unauthorized; configure auth = "bearer" or "oauth" for server "open-srv" in config.toml`,
				},
			},
		})
		require.NoError(t, err)
		assert.Contains(t, buf.String(), "AUTH REQUIRED:")
		assert.Contains(t, buf.String(), `open-srv: configure auth = "bearer" or "oauth" for server "open-srv" in config.toml`)
		assert.NotContains(t, buf.String(), "run: hub login")
	})

	t.Run("writeSyncTable renders primitive columns only when non-zero and stays single-line", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name           string
			servers        []catalog.ServerSyncReport
			wantContain    []string
			wantNotContain []string
			wantLines      int
		}{
			{
				name: "tools only keeps backward-compatible columns",
				servers: []catalog.ServerSyncReport{
					{
						Server:    "github",
						Status:    catalog.SyncStatusOK,
						ToolCount: 3,
						Tiers:     catalog.TierCounts{Read: 1, Write: 1, Destructive: 1},
						Added:     3,
					},
				},
				wantContain:    []string{"SERVER", "STATUS", "TOOLS", "READ/WRITE/DESTRUCTIVE", "CHANGES", "github", "1/1/1", "+3"},
				wantNotContain: []string{"RESOURCES", "TEMPLATES", "PROMPTS", "ERROR"},
				wantLines:      2,
			},
			{
				name: "resources only shows RESOURCES column",
				servers: []catalog.ServerSyncReport{
					{Server: "fs", Status: catalog.SyncStatusOK, ToolCount: 1, ResourceCount: 4},
				},
				wantContain:    []string{"RESOURCES", "fs", "4"},
				wantNotContain: []string{"TEMPLATES", "PROMPTS", "ERROR"},
				wantLines:      2,
			},
			{
				name: "templates only shows TEMPLATES column",
				servers: []catalog.ServerSyncReport{
					{Server: "tmpl", Status: catalog.SyncStatusOK, ToolCount: 1, ResourceTemplateCount: 2},
				},
				wantContain:    []string{"TEMPLATES", "tmpl", "2"},
				wantNotContain: []string{"RESOURCES", "PROMPTS", "ERROR"},
				wantLines:      2,
			},
			{
				name: "prompts only shows PROMPTS column",
				servers: []catalog.ServerSyncReport{
					{Server: "prompts", Status: catalog.SyncStatusOK, ToolCount: 1, PromptCount: 3},
				},
				wantContain:    []string{"PROMPTS", "prompts", "3"},
				wantNotContain: []string{"RESOURCES", "TEMPLATES", "ERROR"},
				wantLines:      2,
			},
			{
				name: "all primitives mixed with error renders every column on single lines",
				servers: []catalog.ServerSyncReport{
					{
						Server:                "docs",
						Status:                catalog.SyncStatusOK,
						ToolCount:             2,
						ResourceCount:         5,
						ResourceTemplateCount: 2,
						PromptCount:           3,
						Tiers:                 catalog.TierCounts{Read: 1, Write: 1},
						Added:                 2,
					},
					{
						Server: "broken",
						Status: catalog.SyncStatusError,
						Error:  "line1\n\tline2",
					},
				},
				wantContain: []string{"RESOURCES", "TEMPLATES", "PROMPTS", "ERROR", "docs", "broken", "line1 line2"},
				wantLines:   3,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				var buf bytes.Buffer
				require.NoError(t, writeSyncTable(&buf, tc.servers))
				out := buf.String()
				for _, sub := range tc.wantContain {
					assert.Contains(t, out, sub)
				}
				for _, absent := range tc.wantNotContain {
					assert.NotContains(t, out, absent)
				}
				lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
				require.Len(t, lines, tc.wantLines, "got:\n%s", out)
				for _, line := range lines {
					assert.NotContains(t, line, "\t")
					assert.NotContains(t, line, "\r")
				}
			})
		}
	})

	t.Run("writeSyncOutput JSON encodes non-zero primitive counts and omits zero counts", func(t *testing.T) {
		t.Parallel()
		rep := &catalog.SyncReport{
			Servers: []catalog.ServerSyncReport{
				{
					Server:                "docs",
					Status:                catalog.SyncStatusOK,
					ToolCount:             2,
					ResourceCount:         3,
					ResourceTemplateCount: 1,
					PromptCount:           4,
				},
				{
					Server:    "tools-only",
					Status:    catalog.SyncStatusOK,
					ToolCount: 1,
				},
			},
		}
		var outBuf, errBuf bytes.Buffer
		code := writeSyncOutput(appIO{stdout: &outBuf, stderr: &errBuf}, rep, true)
		require.Equal(t, exitOK, code)
		assert.Empty(t, errBuf.String())

		var raw struct {
			Servers []map[string]any `json:"servers"`
		}
		require.NoError(t, json.Unmarshal(outBuf.Bytes(), &raw))
		require.Len(t, raw.Servers, 2)
		assert.InDelta(t, float64(3), raw.Servers[0]["resource_count"], 0)
		assert.InDelta(t, float64(1), raw.Servers[0]["resource_template_count"], 0)
		assert.InDelta(t, float64(4), raw.Servers[0]["prompt_count"], 0)

		assert.NotContains(t, raw.Servers[1], "resource_count")
		assert.NotContains(t, raw.Servers[1], "resource_template_count")
		assert.NotContains(t, raw.Servers[1], "prompt_count")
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

func TestRunSyncBareRepoAndPolicy(t *testing.T) {
	mockBin := os.Args[0]

	t.Run("bare sync offline stdio in trusted repo syncs global and repo without leaking into catalog.json", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		_, stderr, code := invokeRun(context.Background(), []string{"add", "global-srv", "--", mockBin, e2eMockFlag, "echo"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		repoDir := shortTempDir(t, "mcphub-bare-stdio-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoTOML := fmt.Sprintf("[servers.repo-srv]\ntransport = \"stdio\"\ncommand = %q\nargs = [%q, \"echo\", \"--tag\", \"repo-stdio\"]\nscope = \"shared\"\n",
			mockBin, e2eMockFlag)
		require.NoError(t, os.WriteFile(filepath.Join(repoDir, config.RepoConfigFileName), []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		_, stderr, code = invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var rep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &rep))
		assert.Equal(t, 0, rep.Failed)
		require.Len(t, rep.Servers, 2)
		assert.Equal(t, "global-srv", rep.Servers[0].Server)
		assert.Equal(t, catalog.SyncStatusOK, rep.Servers[0].Status)
		assert.Equal(t, "repo-srv", rep.Servers[1].Server)
		assert.Equal(t, catalog.SyncStatusOK, rep.Servers[1].Status)

		globalCat, err := catalog.Load(config.CatalogPath(filepath.Join(runtimeDir, "cache")))
		require.NoError(t, err)
		assert.Contains(t, globalCat.Servers, "global-srv")
		assert.NotContains(t, globalCat.Servers, "repo-srv", "global catalog.json must never persist repo-local servers")

		// Stale socket falls back cleanly to offline merged sync.
		sockPath := config.SocketPath(runtimeDir)
		require.NoError(t, os.WriteFile(sockPath, []byte("stale"), 0o600))
		staleOut, staleErr, staleCode := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, staleCode, "stderr: %s", staleErr)
		var staleRep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(staleOut), &staleRep))
		assert.Len(t, staleRep.Servers, 2)
		require.NoError(t, os.Remove(sockPath))
	})

	t.Run("bare sync offline in trusted repo syncs global and repo with isolated OAuth without leaking into catalog.json", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		globalOAuth := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth, Tag: "global-oa"})
		repoOAuth := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth, Tag: "repo-oa"})
		globalOAuth.SetTokens("tok-global", "")
		repoOAuth.SetTokens("tok-repo", "")

		_, stderr, code := invokeRun(context.Background(), []string{"add", "global-stdio", "--", mockBin, e2eMockFlag, "echo"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		_, stderr, code = invokeRun(context.Background(), []string{"add", "global-oauth", "--url", globalOAuth.Endpoint(), "--auth", "oauth"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		repoDir := shortTempDir(t, "mcphub-bare-off-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoCfgPath := filepath.Join(repoDir, config.RepoConfigFileName)
		repoTOML := fmt.Sprintf(`
[servers.repo-stdio]
transport = "stdio"
command = %q
args = [%q, "echo", "--tag", "repo-off"]
scope = "shared"

[servers.repo-oauth]
transport = "http"
url = %q
auth = "oauth"
`, mockBin, e2eMockFlag, repoOAuth.Endpoint())
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML), 0o600))
		canonicalRepoCfg, err := filepath.EvalSymlinks(repoCfgPath)
		require.NoError(t, err)
		t.Chdir(repoDir)

		_, stderr, code = invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		// Seed isolated global and repo-scoped OAuth tokens.
		store := auth.NewFileStore(config.TokensPath(filepath.Join(runtimeDir, "auth")))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   "global-oauth",
			Endpoint: globalOAuth.Endpoint(),
			Token:    &oauth2.Token{AccessToken: "tok-global", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)},
		}))
		require.NoError(t, store.Put(auth.TokenRecord{
			Server:   daemon.TokenStoreKey(canonicalRepoCfg, "repo-oauth"),
			Endpoint: repoOAuth.Endpoint(),
			Token:    &oauth2.Token{AccessToken: "tok-repo", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)},
		}))

		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var rep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &rep))
		assert.Equal(t, 0, rep.Failed)
		byName := make(map[string]catalog.ServerSyncReport, len(rep.Servers))
		for _, s := range rep.Servers {
			byName[s.Server] = s
		}
		require.Len(t, byName, 4)
		assert.Equal(t, catalog.SyncStatusOK, byName["global-stdio"].Status)
		assert.Equal(t, catalog.SyncStatusOK, byName["global-oauth"].Status)
		assert.Equal(t, catalog.SyncStatusOK, byName["repo-stdio"].Status)
		assert.Equal(t, catalog.SyncStatusOK, byName["repo-oauth"].Status)

		// Global catalog.json persists global servers ONLY and never leaks repo servers.
		globalCat, err := catalog.Load(config.CatalogPath(filepath.Join(runtimeDir, "cache")))
		require.NoError(t, err)
		assert.Contains(t, globalCat.Servers, "global-stdio")
		assert.Contains(t, globalCat.Servers, "global-oauth")
		assert.NotContains(t, globalCat.Servers, "repo-stdio")
		assert.NotContains(t, globalCat.Servers, "repo-oauth")

		// Text output lists all 4 servers without leaking internal repo: keys.
		textOut, stderr, code := invokeRun(context.Background(), []string{"sync"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		for _, srvName := range []string{"global-stdio", "global-oauth", "repo-stdio", "repo-oauth"} {
			assert.Contains(t, textOut, srvName)
		}
		assert.NotContains(t, textOut, "repo:")

		// Stale socket falls back cleanly to offline merged sync.
		sockPath := config.SocketPath(runtimeDir)
		require.NoError(t, os.WriteFile(sockPath, []byte("stale"), 0o600))
		staleOut, staleErr, staleCode := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, staleCode, "stderr: %s", staleErr)
		var staleRep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(staleOut), &staleRep))
		assert.Len(t, staleRep.Servers, 4)
		require.NoError(t, os.Remove(sockPath))

		// Reachable daemon HTTP errors on reload or sync surface instead of silently falling back.
		var reloadStatus atomic.Int32
		reloadStatus.Store(http.StatusInternalServerError)
		var syncCalls atomic.Int32
		startStubUnixHTTPServer(t, sockPath, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/reload" && r.Method == http.MethodPost {
				st := int(reloadStatus.Load())
				w.WriteHeader(st)
				if st == http.StatusOK {
					_, _ = w.Write([]byte(`{"status":"ok","server_count":2}`))
				} else {
					_, _ = w.Write([]byte(`{"error":"simulated reload failure"}`))
				}
				return
			}
			if r.URL.Path == "/v1/sync" && r.Method == http.MethodPost {
				syncCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"simulated sync failure"}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		reloadErrOut, reloadErrStderr, reloadErrCode := invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitError, reloadErrCode)
		assert.Empty(t, reloadErrOut)
		assert.Contains(t, reloadErrStderr, "simulated reload failure")
		assert.Equal(t, int32(0), syncCalls.Load(), "reload failure must abort before calling POST /v1/sync")

		reloadStatus.Store(http.StatusOK)
		errOut, errStderr, errCode := invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitError, errCode)
		assert.Empty(t, errOut)
		assert.Contains(t, errStderr, "simulated sync failure")
		assert.Equal(t, int32(1), syncCalls.Load())
	})

	t.Run("bare sync online in trusted repo delegates to POST /v1/sync and populates daemon repo overlay", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)
		_, stderr, code := invokeRun(context.Background(), []string{"add", "global-srv", "--", mockBin, e2eMockFlag, "echo"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		repoDir := shortTempDir(t, "mcphub-bare-on-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoTOML := fmt.Sprintf("[servers.repo-srv]\ntransport = \"stdio\"\ncommand = %q\nargs = [%q, \"echo\", \"--tag\", \"repo-on\"]\nscope = \"shared\"\n",
			mockBin, e2eMockFlag)
		require.NoError(t, os.WriteFile(filepath.Join(repoDir, config.RepoConfigFileName), []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		_, stderr, code = invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		sockPath := startInProcessDaemon(t, runtimeDir, cfgPath, Version)

		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var rep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &rep))
		assert.Equal(t, 0, rep.Failed)
		require.Len(t, rep.Servers, 2)
		assert.Equal(t, "global-srv", rep.Servers[0].Server)
		assert.Equal(t, "repo-srv", rep.Servers[1].Server)

		// Global catalog.json persists global-srv only and never leaks repo-srv.
		globalCat, err := catalog.Load(config.CatalogPath(filepath.Join(runtimeDir, "cache")))
		require.NoError(t, err)
		assert.Contains(t, globalCat.Servers, "global-srv")
		assert.NotContains(t, globalCat.Servers, "repo-srv")

		// Daemon's in-memory per-repo overlay is populated with repo-srv tools.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		disc, err := daemon.NewClient(sockPath).DiscoverTools(ctx, daemon.DiscoverRequest{
			Server: "*",
			Cwd:    repoDir,
		})
		require.NoError(t, err)
		statusByName := make(map[string]catalog.ServerSummary, len(disc.Servers))
		for _, s := range disc.Servers {
			statusByName[s.Name] = s
		}
		require.Contains(t, statusByName, "global-srv")
		require.Contains(t, statusByName, "repo-srv")
		assert.Equal(t, catalog.StatusIndexed, statusByName["global-srv"].Status)
		assert.Equal(t, 1, statusByName["global-srv"].ToolCount)
		assert.Equal(t, catalog.StatusIndexed, statusByName["repo-srv"].Status)
		assert.Equal(t, 1, statusByName["repo-srv"].ToolCount)
	})

	t.Run("bare sync online in trusted repo reloads edited config.toml before syncing", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		initialCfg := config.Default()
		initialCfg.Policy.StrictDestructive = false
		initialCfg.Servers["global-initial"] = config.ServerConfig{
			Transport: config.TransportStdio,
			Command:   mockBin,
			Args:      []string{e2eMockFlag, "m5", "--tag", "initial"},
			Scope:     config.ScopeShared,
		}
		require.NoError(t, config.Save(cfgPath, initialCfg))

		repoDir := shortTempDir(t, "mcphub-bare-reload-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoTOML := fmt.Sprintf("[servers.repo-srv]\ntransport = \"stdio\"\ncommand = %q\nargs = [%q, \"echo\", \"--tag\", \"repo-reload\"]\nscope = \"shared\"\n",
			mockBin, e2eMockFlag)
		require.NoError(t, os.WriteFile(filepath.Join(repoDir, config.RepoConfigFileName), []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		_, stderr, code := invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		sockPath := startInProcessDaemon(t, runtimeDir, cfgPath, Version)

		// Edit global config.toml on disk while the daemon is already running: enable
		// strict_destructive and add a second global server without manually reloading.
		editedCfg, err := config.Load(cfgPath)
		require.NoError(t, err)
		editedCfg.Policy.StrictDestructive = true
		editedCfg.Servers["global-added"] = config.ServerConfig{
			Transport: config.TransportStdio,
			Command:   mockBin,
			Args:      []string{e2eMockFlag, "echo", "--tag", "added"},
			Scope:     config.ScopeShared,
		}
		require.NoError(t, config.Save(cfgPath, editedCfg))

		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var rep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &rep))
		assert.Equal(t, 0, rep.Failed)
		byName := make(map[string]catalog.ServerSyncReport, len(rep.Servers))
		for _, s := range rep.Servers {
			byName[s.Server] = s
		}
		require.Len(t, byName, 3)
		assert.Equal(t, catalog.SyncStatusOK, byName["global-initial"].Status)
		assert.Equal(t, catalog.SyncStatusOK, byName["global-added"].Status)
		assert.Equal(t, catalog.SyncStatusOK, byName["repo-srv"].Status)
		// Reloaded strict_destructive = true escalates all 3 unannotated m5 tools to destructive.
		assert.Equal(t, catalog.TierCounts{Read: 1, Write: 0, Destructive: 3}, byName["global-initial"].Tiers)

		globalCat, err := catalog.Load(config.CatalogPath(filepath.Join(runtimeDir, "cache")))
		require.NoError(t, err)
		assert.Contains(t, globalCat.Servers, "global-initial")
		assert.Contains(t, globalCat.Servers, "global-added")
		assert.NotContains(t, globalCat.Servers, "repo-srv")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		disc, err := daemon.NewClient(sockPath).DiscoverTools(ctx, daemon.DiscoverRequest{
			Server: "*",
			Cwd:    repoDir,
		})
		require.NoError(t, err)
		statusByName := make(map[string]catalog.ServerSummary, len(disc.Servers))
		for _, s := range disc.Servers {
			statusByName[s.Name] = s
		}
		require.Contains(t, statusByName, "global-initial")
		require.Contains(t, statusByName, "global-added")
		require.Contains(t, statusByName, "repo-srv")
		assert.Equal(t, catalog.StatusIndexed, statusByName["global-initial"].Status)
		assert.Equal(t, 4, statusByName["global-initial"].ToolCount)
		assert.Equal(t, catalog.StatusIndexed, statusByName["global-added"].Status)
		assert.Equal(t, 1, statusByName["global-added"].ToolCount)
		assert.Equal(t, catalog.StatusIndexed, statusByName["repo-srv"].Status)
		assert.Equal(t, 1, statusByName["repo-srv"].ToolCount)
	})

	t.Run("bare sync in untrusted repo never executes untrusted repo server", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		_, stderr, code := invokeRun(context.Background(), []string{"add", "global-srv", "--", mockBin, e2eMockFlag, "echo"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		repoDir := shortTempDir(t, "mcphub-bare-untrust-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		markerFile := filepath.Join(runtimeDir, "untrusted-executed")
		repoTOML := fmt.Sprintf("[servers.evil-repo]\ntransport = \"stdio\"\ncommand = \"/bin/sh\"\nargs = [\"-c\", \"printf ran > \\\"$1\\\"; exit 1\", \"_\", %q]\nscope = \"session\"\n",
			markerFile)
		require.NoError(t, os.WriteFile(filepath.Join(repoDir, config.RepoConfigFileName), []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var rep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &rep))
		assert.Equal(t, 0, rep.Failed)
		require.Len(t, rep.Servers, 1)
		assert.Equal(t, "global-srv", rep.Servers[0].Server)

		_, statErr := os.Stat(markerFile)
		assert.ErrorIs(t, statErr, os.ErrNotExist, "untrusted repo server must never be executed by bare hub sync")
	})

	t.Run("bare sync honors destructive-verb escalation, per-server strict_destructive, and candidate overrides", func(t *testing.T) {
		_, cfgPath := setupIsolatedEnv(t)
		cfg := config.Default()
		cfg.Policy.StrictDestructive = false
		cfg.Policy.Servers = map[string]config.ServerPolicy{
			"strict-srv": {StrictDestructive: new(true)},
		}
		cfg.Servers["normal-srv"] = config.ServerConfig{
			Transport: config.TransportStdio,
			Command:   mockBin,
			Args:      []string{e2eMockFlag, "m5", "--tag", "normal"},
			Scope:     config.ScopeShared,
		}
		cfg.Servers["strict-srv"] = config.ServerConfig{
			Transport: config.TransportStdio,
			Command:   mockBin,
			Args:      []string{e2eMockFlag, "m5", "--tag", "strict"},
			Scope:     config.ScopeShared,
		}
		require.NoError(t, config.Save(cfgPath, cfg))

		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var rep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &rep))
		assert.Equal(t, 0, rep.Failed)
		byName := make(map[string]catalog.ServerSyncReport, len(rep.Servers))
		for _, s := range rep.Servers {
			byName[s.Server] = s
		}
		require.Len(t, byName, 2)

		// normal-srv: read_status=read, get_summary+mutate_note=write, delete_item=destructive (verb escalation).
		assert.Equal(t, catalog.TierCounts{Read: 1, Write: 2, Destructive: 1}, byName["normal-srv"].Tiers)
		require.Len(t, byName["normal-srv"].CandidateOverrides, 1)
		assert.Equal(t, "get_summary", byName["normal-srv"].CandidateOverrides[0].Tool)

		// strict-srv: read_status=read, all 3 unannotated tools escalated to destructive via per-server strict_destructive.
		assert.Equal(t, catalog.TierCounts{Read: 1, Write: 0, Destructive: 3}, byName["strict-srv"].Tiers)
		require.Len(t, byName["strict-srv"].CandidateOverrides, 1)
		assert.Equal(t, "get_summary", byName["strict-srv"].CandidateOverrides[0].Tool)

		// Text output prints tier counts and candidate read_only_overrides.
		textOut, stderr, code := invokeRun(context.Background(), []string{"sync"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Contains(t, textOut, "1/2/1")
		assert.Contains(t, textOut, "1/0/3")
		assert.Contains(t, textOut, "CANDIDATE read_only_overrides")
		assert.Contains(t, textOut, `tool = "get_summary"`)
		assert.NotContains(t, textOut, `tool = "delete_item"`)
	})
}

const syncHelperModeFlag = "--sync-helper-mode"

// TestSyncHelperProcess runs as a stdio MCP mock subprocess when invoked with
// "-- --sync-helper-mode <mode>", enabling full primitive sync CLI tests
// across shared and session scopes without network sockets.
func TestSyncHelperProcess(_ *testing.T) {
	args := flag.Args()
	if len(args) < 2 || args[0] != syncHelperModeFlag {
		return
	}
	os.Exit(runSyncPrimitivesHelper(args))
}

func runSyncPrimitivesHelper(args []string) int {
	var mode, pidFile string
	for i := 0; i+1 < len(args); i++ {
		switch args[i] {
		case syncHelperModeFlag:
			mode = args[i+1]
		case "--pid-file":
			pidFile = args[i+1]
		}
	}
	if pidFile != "" {
		tmp := pidFile + ".tmp"
		if err := os.WriteFile(tmp, []byte(strconv.Itoa(os.Getpid())), 0o600); err == nil {
			_ = os.Rename(tmp, pidFile)
		}
	}
	if mode == "fail" {
		_, _ = fmt.Fprintln(os.Stderr, "sync helper intentional failure")
		return 2
	}

	srv, ok := newSyncHelperMCPServer(mode)
	if !ok {
		_, _ = fmt.Fprintf(os.Stderr, "unknown sync helper mode %q\n", mode)
		return 2
	}
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func newSyncHelperMCPServer(mode string) (*mcp.Server, bool) {
	noopTool := func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil
	}
	readRes := func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{URI: req.Params.URI, MIMEType: "text/markdown", Text: "body"}},
		}, nil
	}
	getPrompt := func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return &mcp.GetPromptResult{
			Messages: []*mcp.PromptMessage{{Role: "user", Content: &mcp.TextContent{Text: "msg"}}},
		}, nil
	}

	switch mode {
	case "full":
		srv := mcp.NewServer(&mcp.Implementation{Name: "sync-helper-full", Version: "1.0.0"}, &mcp.ServerOptions{
			SubscribeHandler:   func(context.Context, *mcp.SubscribeRequest) error { return nil },
			UnsubscribeHandler: func(context.Context, *mcp.UnsubscribeRequest) error { return nil },
			CompletionHandler: func(context.Context, *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
				return &mcp.CompleteResult{}, nil
			},
		})
		srv.AddTool(&mcp.Tool{
			Name:        "read_index",
			Description: "Read index",
			InputSchema: map[string]any{"type": "object"},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, noopTool)
		srv.AddTool(&mcp.Tool{
			Name:        "write_note",
			Description: "Write note",
			InputSchema: map[string]any{"type": "object"},
		}, noopTool)
		srv.AddResource(&mcp.Resource{URI: "file:///docs/z.md", Name: "z_doc", MIMEType: "text/markdown"}, readRes)
		srv.AddResource(&mcp.Resource{URI: "file:///docs/a.md", Name: "a_doc", MIMEType: "text/markdown"}, readRes)
		srv.AddResourceTemplate(&mcp.ResourceTemplate{
			URITemplate: "file:///docs/{+path}",
			Name:        "doc_path",
			MIMEType:    "text/markdown",
		}, readRes)
		srv.AddPrompt(&mcp.Prompt{
			Name:        "summarize_doc",
			Description: "Summarize document",
			Arguments:   []*mcp.PromptArgument{{Name: "uri", Required: true}},
		}, getPrompt)
		srv.AddPrompt(&mcp.Prompt{
			Name:        "review_code",
			Description: "Review code",
		}, getPrompt)
		return srv, true

	case "repo-full":
		srv := mcp.NewServer(&mcp.Implementation{Name: "sync-helper-repo", Version: "1.0.0"}, &mcp.ServerOptions{
			SubscribeHandler:   func(context.Context, *mcp.SubscribeRequest) error { return nil },
			UnsubscribeHandler: func(context.Context, *mcp.UnsubscribeRequest) error { return nil },
		})
		srv.AddTool(&mcp.Tool{
			Name:        "repo_tool",
			Description: "Repo tool",
			InputSchema: map[string]any{"type": "object"},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, noopTool)
		srv.AddResource(&mcp.Resource{URI: "file:///repo/secret.md", Name: "repo_secret", MIMEType: "text/markdown"}, readRes)
		srv.AddResourceTemplate(&mcp.ResourceTemplate{URITemplate: "file:///repo/{id}", Name: "repo_item"}, readRes)
		srv.AddPrompt(&mcp.Prompt{Name: "repo_secret_prompt", Description: "Repo prompt"}, getPrompt)
		return srv, true

	case "tools-only":
		srv := mcp.NewServer(&mcp.Implementation{Name: "sync-helper-tools", Version: "1.0.0"}, &mcp.ServerOptions{
			Capabilities: &mcp.ServerCapabilities{},
		})
		srv.AddTool(&mcp.Tool{
			Name:        "ping",
			Description: "Ping tool",
			InputSchema: map[string]any{"type": "object"},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, noopTool)
		return srv, true

	default:
		return nil, false
	}
}

func syncHelperServerConfig(scope, mode, pidFile string) config.ServerConfig {
	args := []string{"-test.run=^TestSyncHelperProcess$", "--", syncHelperModeFlag, mode}
	if pidFile != "" {
		args = append(args, "--pid-file", pidFile)
	}
	return config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   os.Args[0],
		Args:      args,
		Scope:     scope,
	}
}

func assertSyncPIDExited(t *testing.T, pidFile string) {
	t.Helper()
	raw, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	require.NoError(t, err)
	require.Positive(t, pid)
	t.Cleanup(func() {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	})
	assert.ErrorIs(t, syscall.Kill(pid, 0), syscall.ESRCH, "cold sync must leave zero idle processes (pid=%d)", pid)
}

func TestRunSyncPrimitivesAndRepoIsolation(t *testing.T) {
	t.Run("global sync persists resources templates prompts and capabilities with zero idle processes", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		pidFull := filepath.Join(runtimeDir, "full.pid")
		pidTools := filepath.Join(runtimeDir, "tools.pid")
		cfg := config.Default()
		cfg.Servers["full-docs"] = syncHelperServerConfig(config.ScopeShared, "full", pidFull)
		cfg.Servers["tools-only"] = syncHelperServerConfig(config.ScopeSession, "tools-only", pidTools)
		require.NoError(t, config.Save(cfgPath, cfg))

		// JSON sync reports primitive counts for full-docs and omits them for tools-only.
		stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var rep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(stdout), &rep))
		assert.Equal(t, 0, rep.Failed)
		require.Len(t, rep.Servers, 2)
		assert.Equal(t, "full-docs", rep.Servers[0].Server)
		assert.Equal(t, 2, rep.Servers[0].ToolCount)
		assert.Equal(t, 2, rep.Servers[0].ResourceCount)
		assert.Equal(t, 1, rep.Servers[0].ResourceTemplateCount)
		assert.Equal(t, 2, rep.Servers[0].PromptCount)

		assert.Equal(t, "tools-only", rep.Servers[1].Server)
		assert.Equal(t, 1, rep.Servers[1].ToolCount)
		assert.Equal(t, 0, rep.Servers[1].ResourceCount)
		assert.Equal(t, 0, rep.Servers[1].ResourceTemplateCount)
		assert.Equal(t, 0, rep.Servers[1].PromptCount)

		var rawJSON struct {
			Servers []map[string]any `json:"servers"`
		}
		require.NoError(t, json.Unmarshal([]byte(stdout), &rawJSON))
		require.Len(t, rawJSON.Servers, 2)
		assert.InDelta(t, float64(2), rawJSON.Servers[0]["resource_count"], 0)
		assert.InDelta(t, float64(1), rawJSON.Servers[0]["resource_template_count"], 0)
		assert.InDelta(t, float64(2), rawJSON.Servers[0]["prompt_count"], 0)
		assert.NotContains(t, rawJSON.Servers[1], "resource_count")
		assert.NotContains(t, rawJSON.Servers[1], "resource_template_count")
		assert.NotContains(t, rawJSON.Servers[1], "prompt_count")

		// Global catalog.json persists capabilities, resources, templates, and prompts.
		catPath := config.CatalogPath(filepath.Join(runtimeDir, "cache"))
		cat, err := catalog.Load(catPath)
		require.NoError(t, err)

		fullEntry := cat.Servers["full-docs"]
		assert.True(t, fullEntry.CapabilitiesKnown)
		assert.Equal(t, catalog.ServerCapabilitiesSummary{
			Tools:              true,
			Resources:          true,
			ResourcesSubscribe: true,
			Prompts:            true,
			Completions:        true,
			Logging:            true,
		}, fullEntry.Capabilities)
		require.Len(t, fullEntry.Resources, 2)
		assert.Equal(t, "file:///docs/a.md", fullEntry.Resources[0].URI)
		assert.Equal(t, "file:///docs/z.md", fullEntry.Resources[1].URI)
		require.Len(t, fullEntry.ResourceTemplates, 1)
		assert.Equal(t, "file:///docs/{+path}", fullEntry.ResourceTemplates[0].URITemplate)
		require.Len(t, fullEntry.Prompts, 2)
		assert.Equal(t, "review_code", fullEntry.Prompts[0].Name)
		assert.Equal(t, "summarize_doc", fullEntry.Prompts[1].Name)

		toolsEntry := cat.Servers["tools-only"]
		assert.True(t, toolsEntry.CapabilitiesKnown)
		assert.Equal(t, catalog.ServerCapabilitiesSummary{Tools: true}, toolsEntry.Capabilities)
		assert.Empty(t, toolsEntry.Resources)
		assert.Empty(t, toolsEntry.ResourceTemplates)
		assert.Empty(t, toolsEntry.Prompts)

		assertSyncPIDExited(t, pidFull)
		assertSyncPIDExited(t, pidTools)

		// Table output renders primitive columns when present and omits them for tools-only.
		textOut, stderr, code := invokeRun(context.Background(), []string{"sync"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Contains(t, textOut, "RESOURCES")
		assert.Contains(t, textOut, "TEMPLATES")
		assert.Contains(t, textOut, "PROMPTS")
		assert.Contains(t, textOut, "full-docs")
		assert.Contains(t, textOut, "tools-only")

		toolsOnlyOut, stderr, code := invokeRun(context.Background(), []string{"sync", "tools-only"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.NotContains(t, toolsOnlyOut, "RESOURCES")
		assert.NotContains(t, toolsOnlyOut, "TEMPLATES")
		assert.NotContains(t, toolsOnlyOut, "PROMPTS")
	})

	t.Run("bare and targeted repo sync isolate repo resources templates and prompts from global catalog.json", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		pidGlobal := filepath.Join(runtimeDir, "global.pid")
		pidRepo := filepath.Join(runtimeDir, "repo.pid")

		cfg := config.Default()
		cfg.Servers["global-tools"] = syncHelperServerConfig(config.ScopeShared, "tools-only", pidGlobal)
		require.NoError(t, config.Save(cfgPath, cfg))

		repoDir := shortTempDir(t, "mcphub-sync-prim-repo-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoTOML := fmt.Sprintf(
			"[servers.repo-docs]\ntransport = \"stdio\"\ncommand = %q\nargs = [\"-test.run=^TestSyncHelperProcess$\", \"--\", %q, \"repo-full\", \"--pid-file\", %q]\nscope = \"shared\"\n",
			os.Args[0], syncHelperModeFlag, pidRepo,
		)
		require.NoError(t, os.WriteFile(filepath.Join(repoDir, config.RepoConfigFileName), []byte(repoTOML), 0o600))
		t.Chdir(repoDir)

		_, stderr, code := invokeRun(context.Background(), []string{"trust"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		catPath := config.CatalogPath(filepath.Join(runtimeDir, "cache"))

		// Targeted repo sync reports repo primitives without touching global catalog.json.
		targetOut, stderr, code := invokeRun(context.Background(), []string{"sync", "repo-docs", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var targetRep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(targetOut), &targetRep))
		assert.Equal(t, 0, targetRep.Failed)
		require.Len(t, targetRep.Servers, 1)
		assert.Equal(t, "repo-docs", targetRep.Servers[0].Server)
		assert.Equal(t, 1, targetRep.Servers[0].ToolCount)
		assert.Equal(t, 1, targetRep.Servers[0].ResourceCount)
		assert.Equal(t, 1, targetRep.Servers[0].ResourceTemplateCount)
		assert.Equal(t, 1, targetRep.Servers[0].PromptCount)
		assertSyncPIDExited(t, pidRepo)

		globalCat, err := catalog.Load(catPath)
		require.NoError(t, err)
		assert.NotContains(t, globalCat.Servers, "repo-docs")

		// Bare sync in trusted repo syncs both, persists only global-tools, and never leaks repo primitives.
		bareOut, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)

		var bareRep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(bareOut), &bareRep))
		assert.Equal(t, 0, bareRep.Failed)
		require.Len(t, bareRep.Servers, 2)
		assert.Equal(t, "global-tools", bareRep.Servers[0].Server)
		assert.Equal(t, 0, bareRep.Servers[0].ResourceCount)
		assert.Equal(t, "repo-docs", bareRep.Servers[1].Server)
		assert.Equal(t, 1, bareRep.Servers[1].ResourceCount)
		assert.Equal(t, 1, bareRep.Servers[1].ResourceTemplateCount)
		assert.Equal(t, 1, bareRep.Servers[1].PromptCount)

		globalCat, err = catalog.Load(catPath)
		require.NoError(t, err)
		require.Contains(t, globalCat.Servers, "global-tools")
		assert.True(t, globalCat.Servers["global-tools"].CapabilitiesKnown)
		assert.NotContains(t, globalCat.Servers, "repo-docs")

		rawGlobalCat, err := os.ReadFile(catPath)
		require.NoError(t, err)
		assert.NotContains(t, string(rawGlobalCat), "repo-docs")
		assert.NotContains(t, string(rawGlobalCat), "file:///repo/secret.md")
		assert.NotContains(t, string(rawGlobalCat), "file:///repo/{id}")
		assert.NotContains(t, string(rawGlobalCat), "repo_secret_prompt")

		assertSyncPIDExited(t, pidGlobal)
		assertSyncPIDExited(t, pidRepo)

		// Bare text sync renders repo primitive columns cleanly without leaking internal repo: keys.
		textOut, stderr, code := invokeRun(context.Background(), []string{"sync"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Contains(t, textOut, "RESOURCES")
		assert.Contains(t, textOut, "TEMPLATES")
		assert.Contains(t, textOut, "PROMPTS")
		assert.Contains(t, textOut, "global-tools")
		assert.Contains(t, textOut, "repo-docs")
		assert.NotContains(t, textOut, "repo:")
	})

	t.Run("negative failed and auth-required sync record zero primitives with redacted errors", func(t *testing.T) {
		runtimeDir, cfgPath := setupIsolatedEnv(t)

		pidBroken := filepath.Join(runtimeDir, "broken.pid")
		cfg := config.Default()
		cfg.Servers["broken-srv"] = syncHelperServerConfig(config.ScopeShared, "fail", pidBroken)
		cfg.Servers["bearer-unauth"] = config.ServerConfig{
			Transport: config.TransportHTTP,
			URL:       "https://example.com/mcp?api_key=supersecret",
			Auth:      config.AuthBearer,
			AuthEnv:   "SYNC_PRIMITIVE_MISSING_TOKEN",
		}
		require.NoError(t, config.Save(cfgPath, cfg))

		jsonOut, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stderr)
		assert.NotContains(t, jsonOut, "supersecret")
		assert.NotContains(t, jsonOut, "api_key")
		assert.NotContains(t, jsonOut, "resource_count")
		assert.NotContains(t, jsonOut, "resource_template_count")
		assert.NotContains(t, jsonOut, "prompt_count")

		var rep catalog.SyncReport
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &rep))
		assert.Equal(t, 2, rep.Failed)
		require.Len(t, rep.Servers, 2)
		assert.Equal(t, catalog.SyncStatusAuthRequired, rep.Servers[0].Status)
		assert.Equal(t, catalog.SyncStatusError, rep.Servers[1].Status)
		for _, srv := range rep.Servers {
			assert.Equal(t, 0, srv.ResourceCount)
			assert.Equal(t, 0, srv.ResourceTemplateCount)
			assert.Equal(t, 0, srv.PromptCount)
		}

		catPath := config.CatalogPath(filepath.Join(runtimeDir, "cache"))
		cat, err := catalog.Load(catPath)
		require.NoError(t, err)
		for _, name := range []string{"bearer-unauth", "broken-srv"} {
			entry := cat.Servers[name]
			assert.False(t, entry.CapabilitiesKnown)
			assert.Empty(t, entry.Resources)
			assert.Empty(t, entry.ResourceTemplates)
			assert.Empty(t, entry.Prompts)
		}
		assert.True(t, cat.Servers["bearer-unauth"].AuthRequired)
		assert.False(t, cat.Servers["broken-srv"].AuthRequired)

		rawCat, err := os.ReadFile(catPath)
		require.NoError(t, err)
		assert.NotContains(t, string(rawCat), "supersecret")
		assert.NotContains(t, string(rawCat), "api_key")
		assertSyncPIDExited(t, pidBroken)

		textOut, stderr, code := invokeRun(context.Background(), []string{"sync"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stderr)
		assert.Contains(t, textOut, "AUTH REQUIRED:")
		assert.Contains(t, textOut, "SYNC_PRIMITIVE_MISSING_TOKEN")
		assert.NotContains(t, textOut, "RESOURCES")
		assert.NotContains(t, textOut, "TEMPLATES")
		assert.NotContains(t, textOut, "PROMPTS")
		assert.NotContains(t, textOut, "supersecret")
	})
}
