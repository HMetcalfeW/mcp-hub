package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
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
	})
}
