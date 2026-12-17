package catalog

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const mockCatalogFlag = "--mock-catalog-mcp-server"

func TestMain(m *testing.M) {
	if len(os.Args) >= 3 && os.Args[1] == mockCatalogFlag {
		os.Exit(runMockCatalogServer(os.Args[2], os.Args[3:]))
	}
	os.Exit(m.Run())
}

func runMockCatalogServer(mode string, extra []string) int {
	var pidFile string
	for i := 0; i+1 < len(extra); i++ {
		if extra[i] == "--pid-file" {
			pidFile = extra[i+1]
		}
	}
	if pidFile != "" {
		tmp := pidFile + ".tmp"
		if err := os.WriteFile(tmp, []byte(strconv.Itoa(os.Getpid())), 0o600); err == nil {
			_ = os.Rename(tmp, pidFile)
		}
	}

	if mode == "fail" {
		_, _ = fmt.Fprintln(os.Stderr, "mock catalog server intentional failure")
		return 2
	}
	if mode == "slow" {
		time.Sleep(10 * time.Second)
		return 0
	}

	server := mcp.NewServer(&mcp.Implementation{Name: "mock-catalog-" + mode, Version: "1.0.0"}, nil)
	noopHandler := func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "ok"}},
		}, nil
	}

	switch mode {
	case "v1":
		server.AddTool(&mcp.Tool{
			Name:        "get_repo",
			Description: "Fetch repository details v1",
			InputSchema: &jsonschema.Schema{
				Type:       "object",
				Properties: map[string]*jsonschema.Schema{"repo": {Type: "string"}},
				Required:   []string{"repo"},
			},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "list_issues",
			Description: "List issues for repository",
			InputSchema: &jsonschema.Schema{
				Type:       "object",
				Properties: map[string]*jsonschema.Schema{"repo": {Type: "string"}},
			},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "create_issue",
			Description: "Create an issue",
			InputSchema: &jsonschema.Schema{Type: "object"},
			Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(false)},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "delete_repo",
			Description: "Permanently delete a repository",
			InputSchema: &jsonschema.Schema{Type: "object"},
			Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)},
		}, noopHandler)
	case "v2":
		server.AddTool(&mcp.Tool{
			Name:        "get_repo",
			Description: "Fetch repository details v2 (modified definition)",
			InputSchema: &jsonschema.Schema{
				Type:       "object",
				Properties: map[string]*jsonschema.Schema{"repo": {Type: "string"}, "force": {Type: "boolean"}},
				Required:   []string{"repo"},
			},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "list_issues",
			Description: "List issues for repository",
			InputSchema: &jsonschema.Schema{
				Type:       "object",
				Properties: map[string]*jsonschema.Schema{"repo": {Type: "string"}},
			},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "delete_repo",
			Description: "Permanently delete a repository",
			InputSchema: &jsonschema.Schema{Type: "object"},
			Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "search_code",
			Description: "Search repository code",
			InputSchema: &jsonschema.Schema{Type: "object"},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, noopHandler)
	default:
		_, _ = fmt.Fprintf(os.Stderr, "unknown mock mode %q\n", mode)
		return 2
	}

	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func mockServerConfig(t *testing.T, scope, mode, pidFile string) config.ServerConfig {
	t.Helper()
	args := []string{mockCatalogFlag, mode}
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

func fastPoolOpts() pool.Options {
	return pool.Options{
		ConnectTimeout:    5 * time.Second,
		ListToolsTimeout:  5 * time.Second,
		TerminateDuration: 300 * time.Millisecond,
	}
}

func assertPIDExited(t *testing.T, pidFile string) {
	t.Helper()
	raw, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	require.NoError(t, err)
	require.Positive(t, pid)
	t.Cleanup(func() {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	})
	assert.ErrorIs(t, syscall.Kill(pid, 0), syscall.ESRCH, "cold sync must leave zero idle upstream processes (pid=%d)", pid)
}

func TestSyncServer(t *testing.T) {
	ctx := context.Background()

	t.Run("cold syncs shared and session servers and exits upstream process", func(t *testing.T) {
		for _, scope := range []string{config.ScopeShared, config.ScopeSession} {
			t.Run("scope_"+scope, func(t *testing.T) {
				pidFile := filepath.Join(t.TempDir(), "srv.pid")
				srvCfg := mockServerConfig(t, scope, "v1", pidFile)

				entry, report := SyncServer(ctx, "github", srvCfg, config.DefaultPolicy(), nil, t.TempDir(), fastPoolOpts())
				assert.Equal(t, "ok", report.Status)
				assert.Empty(t, report.Error)
				assert.Equal(t, 4, report.ToolCount)
				assert.Equal(t, 4, report.Added)
				assert.Equal(t, 0, report.Removed)
				assert.Equal(t, TierCounts{Read: 1, Write: 2, Destructive: 1}, report.Tiers)
				assert.Empty(t, entry.LastError)
				assert.Len(t, entry.Tools, 4)

				// get_repo is unannotated write-tier with leading token "get" -> read-only candidate.
				require.Len(t, report.CandidateOverrides, 1)
				assert.Equal(t, "github__get_repo", report.CandidateOverrides[0].ToolID)
				assert.Len(t, report.CandidateOverrides[0].DefinitionHash, 64)

				assertPIDExited(t, pidFile)
			})
		}
	})

	t.Run("re-sync detects drift and invalidated read_only_override", func(t *testing.T) {
		pidV1 := filepath.Join(t.TempDir(), "v1.pid")
		srvV1 := mockServerConfig(t, config.ScopeShared, "v1", pidV1)
		entryV1, repV1 := SyncServer(ctx, "github", srvV1, config.DefaultPolicy(), nil, "", fastPoolOpts())
		require.Equal(t, "ok", repV1.Status)
		require.Len(t, repV1.CandidateOverrides, 1)
		assertPIDExited(t, pidV1)

		pidV2 := filepath.Join(t.TempDir(), "v2.pid")
		srvV2 := mockServerConfig(t, config.ScopeShared, "v2", pidV2)
		srvV2.ReadOnlyOverrides = []config.ReadOnlyOverride{
			{Tool: "get_repo", DefinitionHash: repV1.CandidateOverrides[0].DefinitionHash},
		}

		entryV2, repV2 := SyncServer(ctx, "github", srvV2, config.DefaultPolicy(), &entryV1, "", fastPoolOpts())
		assert.Equal(t, "ok", repV2.Status)
		assert.Equal(t, 4, repV2.ToolCount)
		assert.Equal(t, 1, repV2.Added)
		assert.Equal(t, 1, repV2.Removed)
		assert.Len(t, entryV2.Tools, 4)
		require.Len(t, repV2.Drift, 1)
		assert.Equal(t, "get_repo", repV2.Drift[0].Tool)
		assert.Equal(t, "override_invalidated", repV2.Drift[0].Kind)
		assert.True(t, repV2.Drift[0].OverrideInvalidated)
		assert.Equal(t, guard.TierRead, repV2.Drift[0].OldTier)
		assert.Equal(t, guard.TierWrite, repV2.Drift[0].NewTier)
		assertPIDExited(t, pidV2)
	})

	t.Run("failing binary records LastError cleanly without leaking processes", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "fail.pid")
		srvCfg := mockServerConfig(t, config.ScopeShared, "fail", pidFile)

		entry, report := SyncServer(ctx, "broken", srvCfg, config.DefaultPolicy(), nil, "", fastPoolOpts())
		assert.Equal(t, "error", report.Status)
		assert.NotEmpty(t, report.Error)
		assert.Equal(t, report.Error, entry.LastError)
		assert.Equal(t, StaticConfigHash(srvCfg), entry.StaticConfigHash)
		assert.Empty(t, entry.Tools)
		assertPIDExited(t, pidFile)
	})

	t.Run("unsupported transport and missing binary record error cleanly", func(t *testing.T) {
		httpSrv := config.ServerConfig{Transport: "http", URL: "https://example.com"}
		entry, report := SyncServer(ctx, "remote", httpSrv, config.DefaultPolicy(), nil, "", fastPoolOpts())
		assert.Equal(t, "error", report.Status)
		assert.Contains(t, report.Error, "unsupported transport")
		assert.Equal(t, report.Error, entry.LastError)

		missingSrv := config.ServerConfig{Transport: config.TransportStdio, Command: filepath.Join(t.TempDir(), "does-not-exist")}
		entry2, report2 := SyncServer(ctx, "missing", missingSrv, config.DefaultPolicy(), nil, "", fastPoolOpts())
		assert.Equal(t, "error", report2.Status)
		assert.NotEmpty(t, entry2.LastError)

		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		opts := fastPoolOpts()
		opts.Logger = slog.New(slog.DiscardHandler)
		srvCfg := mockServerConfig(t, config.ScopeShared, "v1", "")
		entry3, report3 := SyncServer(cancelCtx, "canceled", srvCfg, config.DefaultPolicy(), nil, "", opts)
		assert.Equal(t, "error", report3.Status)
		assert.NotEmpty(t, entry3.LastError)
	})
}

func TestSyncAll(t *testing.T) {
	ctx := context.Background()

	t.Run("full sync persists healthy and errored servers prunes removed and leaves zero processes", func(t *testing.T) {
		dir := t.TempDir()
		pidA := filepath.Join(dir, "a.pid")
		pidB := filepath.Join(dir, "b.pid")
		pidC := filepath.Join(dir, "c.pid")
		pidD := filepath.Join(dir, "d.pid")
		pidE := filepath.Join(dir, "e.pid")

		cfg := config.Default()
		cfg.Servers["alpha"] = mockServerConfig(t, config.ScopeShared, "v1", pidA)
		cfg.Servers["beta"] = mockServerConfig(t, config.ScopeSession, "v1", pidB)
		cfg.Servers["charlie"] = mockServerConfig(t, config.ScopeShared, "fail", pidC)
		cfg.Servers["delta"] = mockServerConfig(t, config.ScopeShared, "v1", pidD)
		cfg.Servers["echo"] = mockServerConfig(t, config.ScopeSession, "v1", pidE)

		existing := NewCatalog()
		existing.Servers["removed_old"] = ServerEntry{Name: "removed_old", StaticConfigHash: strings.Repeat("9", 64)}

		nextCat, report, err := SyncAll(ctx, cfg, existing, "", dir, fastPoolOpts())
		require.NoError(t, err)
		require.NotNil(t, nextCat)
		require.NotNil(t, report)

		assert.Equal(t, 1, report.Failed)
		require.Len(t, report.Servers, 5)
		assert.Equal(t, []string{"alpha", "beta", "charlie", "delta", "echo"}, []string{
			report.Servers[0].Server,
			report.Servers[1].Server,
			report.Servers[2].Server,
			report.Servers[3].Server,
			report.Servers[4].Server,
		})
		assert.Equal(t, "ok", report.Servers[0].Status)
		assert.Equal(t, "ok", report.Servers[1].Status)
		assert.Equal(t, "error", report.Servers[2].Status)
		assert.Equal(t, "ok", report.Servers[3].Status)
		assert.Equal(t, "ok", report.Servers[4].Status)

		assert.NotContains(t, nextCat.Servers, "removed_old", "full sync must prune removed servers")
		assert.Contains(t, nextCat.Servers, "alpha")
		assert.NotEmpty(t, nextCat.Servers["charlie"].LastError)

		// Verify existing catalog was not mutated in place.
		assert.Contains(t, existing.Servers, "removed_old")

		for _, pf := range []string{pidA, pidB, pidC, pidD, pidE} {
			assertPIDExited(t, pf)
		}
	})

	t.Run("filtered sync updates only target server and preserves existing entries", func(t *testing.T) {
		dir := t.TempDir()
		pidA := filepath.Join(dir, "alpha.pid")

		cfg := config.Default()
		cfg.Servers["alpha"] = mockServerConfig(t, config.ScopeShared, "v1", pidA)
		cfg.Servers["beta"] = mockServerConfig(t, config.ScopeShared, "fail", "")

		existing := NewCatalog()
		existing.Servers["untouched"] = ServerEntry{Name: "untouched", StaticConfigHash: strings.Repeat("1", 64)}

		nextCat, report, err := SyncAll(ctx, cfg, existing, "alpha", dir, fastPoolOpts())
		require.NoError(t, err)
		assert.Equal(t, 0, report.Failed)
		require.Len(t, report.Servers, 1)
		assert.Equal(t, "alpha", report.Servers[0].Server)
		assert.Contains(t, nextCat.Servers, "alpha")
		assert.Contains(t, nextCat.Servers, "untouched", "filtered sync must not prune other catalog entries")
		assertPIDExited(t, pidA)
	})

	t.Run("empty config returns empty report", func(t *testing.T) {
		nextCat, report, err := SyncAll(ctx, config.Default(), nil, "", "", fastPoolOpts())
		require.NoError(t, err)
		assert.Empty(t, nextCat.Servers)
		assert.Empty(t, report.Servers)
		assert.Equal(t, 0, report.Failed)
	})

	t.Run("canceled context during SyncAll returns context.Canceled without overwriting existing catalog", func(t *testing.T) {
		dir := t.TempDir()
		pidHealthyInit := filepath.Join(dir, "healthy-init.pid")
		pidSlow := filepath.Join(dir, "slow.pid")
		pidHealthyRetry := filepath.Join(dir, "healthy-retry.pid")

		initCfg := config.Default()
		initCfg.Servers["alpha"] = mockServerConfig(t, config.ScopeShared, "v1", pidHealthyInit)
		existing, initReport, err := SyncAll(ctx, initCfg, nil, "", dir, fastPoolOpts())
		require.NoError(t, err)
		require.Equal(t, 0, initReport.Failed)
		require.Len(t, existing.Servers["alpha"].Tools, 4)
		assertPIDExited(t, pidHealthyInit)

		// Snapshot original healthy entry so we can verify existing is untouched.
		origAlpha := cloneServerEntry(existing.Servers["alpha"])

		// Mid-sync cancellation while a slow upstream is in flight.
		cancelCfg := config.Default()
		cancelCfg.Servers["alpha"] = mockServerConfig(t, config.ScopeShared, "v1", pidHealthyRetry)
		cancelCfg.Servers["slow"] = mockServerConfig(t, config.ScopeShared, "slow", pidSlow)

		syncCtx, cancel := context.WithCancel(ctx)
		type syncResult struct {
			cat    *Catalog
			report *SyncReport
			err    error
		}
		resCh := make(chan syncResult, 1)
		go func() {
			c, r, sErr := SyncAll(syncCtx, cancelCfg, existing, "", dir, fastPoolOpts())
			resCh <- syncResult{cat: c, report: r, err: sErr}
		}()

		require.Eventually(t, func() bool {
			_, statErr := os.Stat(pidSlow)
			return statErr == nil
		}, 5*time.Second, 10*time.Millisecond)
		cancel()

		res := <-resCh
		require.ErrorIs(t, res.err, context.Canceled)
		assert.Nil(t, res.cat)
		assert.Nil(t, res.report)
		assert.Equal(t, origAlpha, existing.Servers["alpha"])
		assert.Empty(t, existing.Servers["alpha"].LastError)
		assertPIDExited(t, pidSlow)

		// Already-canceled context also fails fast with nil catalog/report.
		preCat, preRep, preErr := SyncAll(syncCtx, cancelCfg, existing, "", dir, fastPoolOpts())
		require.ErrorIs(t, preErr, context.Canceled)
		assert.Nil(t, preCat)
		assert.Nil(t, preRep)
		assert.Equal(t, origAlpha, existing.Servers["alpha"])

		// Active caller context with a failing server still persists healthy servers.
		partialPID := filepath.Join(dir, "partial-alpha.pid")
		failPID := filepath.Join(dir, "partial-fail.pid")
		partialCfg := config.Default()
		partialCfg.Servers["alpha"] = mockServerConfig(t, config.ScopeShared, "v1", partialPID)
		partialCfg.Servers["broken"] = mockServerConfig(t, config.ScopeShared, "fail", failPID)

		partialCat, partialRep, partialErr := SyncAll(ctx, partialCfg, existing, "", dir, fastPoolOpts())
		require.NoError(t, partialErr)
		require.NotNil(t, partialCat)
		require.NotNil(t, partialRep)
		assert.Equal(t, 1, partialRep.Failed)
		assert.Len(t, partialCat.Servers["alpha"].Tools, 4)
		assert.Empty(t, partialCat.Servers["alpha"].LastError)
		assert.NotEmpty(t, partialCat.Servers["broken"].LastError)
		assertPIDExited(t, partialPID)
		assertPIDExited(t, failPID)
	})

	t.Run("negative cases unknown serverFilter and nil config", func(t *testing.T) {
		cfg := config.Default()
		_, _, err := SyncAll(ctx, cfg, nil, "missing-srv", "", fastPoolOpts())
		require.ErrorIs(t, err, ErrServerNotFound)

		_, _, err = SyncAll(ctx, nil, nil, "", "", fastPoolOpts())
		require.Error(t, err)
	})
}
