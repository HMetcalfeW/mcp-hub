package catalog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const mockCatalogFlag = "--mock-catalog-mcp-server"

func TestMain(m *testing.M) {
	if len(os.Args) >= 3 && os.Args[1] == mockCatalogFlag {
		os.Exit(runMockCatalogServer(os.Args[2], os.Args[3:]))
	}
	os.Exit(testutil.RunWithThrowawayHome(m.Run))
}

func runMockCatalogServer(mode string, extra []string) int {
	var pidFile string
	var listenMarker string
	for i := 0; i+1 < len(extra); i++ {
		switch extra[i] {
		case "--pid-file":
			pidFile = extra[i+1]
		case "--listen-marker":
			listenMarker = extra[i+1]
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

	server, ok := newMockCatalogMCPServer(mode)
	if !ok {
		_, _ = fmt.Fprintf(os.Stderr, "unknown mock mode %q\n", mode)
		return 2
	}
	if listenMarker != "" {
		server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				if method == "subscriptions/listen" {
					_ = os.WriteFile(listenMarker, []byte("seen"), 0o600)
				}
				return next(ctx, method, req)
			}
		})
	}

	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func newMockCatalogMCPServer(mode string) (*mcp.Server, bool) {
	var opts *mcp.ServerOptions
	switch mode {
	case "full":
		opts = &mcp.ServerOptions{
			SubscribeHandler:   func(context.Context, *mcp.SubscribeRequest) error { return nil },
			UnsubscribeHandler: func(context.Context, *mcp.UnsubscribeRequest) error { return nil },
			CompletionHandler: func(context.Context, *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
				return &mcp.CompleteResult{}, nil
			},
		}
	case "empty_caps":
		opts = &mcp.ServerOptions{
			Capabilities: &mcp.ServerCapabilities{},
		}
	}

	server := mcp.NewServer(&mcp.Implementation{Name: "mock-catalog-" + mode, Version: "1.0.0"}, opts)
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
	case "unannotated_verbs":
		server.AddTool(&mcp.Tool{
			Name:        "get_item",
			Description: "Unannotated read-like tool",
			InputSchema: &jsonschema.Schema{Type: "object"},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "delete_item",
			Description: "Unannotated destructive-verb tool",
			InputSchema: &jsonschema.Schema{Type: "object"},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "get_and_purge",
			Description: "Unannotated mixed read and destructive-verb tool",
			InputSchema: &jsonschema.Schema{Type: "object"},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "safe_delete_preview",
			Description: "Explicitly non-destructive tool with delete in name",
			InputSchema: &jsonschema.Schema{Type: "object"},
			Annotations: &mcp.ToolAnnotations{DestructiveHint: new(false)},
		}, noopHandler)
		server.AddTool(&mcp.Tool{
			Name:        "read_status",
			Description: "Annotated read-only tool",
			InputSchema: &jsonschema.Schema{Type: "object"},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, noopHandler)
	case "full":
		addFullCatalogMockPrimitives(server, noopHandler)
	case "empty_caps":
		// Intentionally advertises no tools, resources, prompts, completions, or logging.
	default:
		return nil, false
	}

	return server, true
}

func addFullCatalogMockPrimitives(server *mcp.Server, noopHandler mcp.ToolHandler) {
	server.AddTool(&mcp.Tool{
		Name:        "get_doc",
		Description: "Fetch documentation entry",
		InputSchema: &jsonschema.Schema{
			Type:       "object",
			Properties: map[string]*jsonschema.Schema{"uri": {Type: "string"}},
			Required:   []string{"uri"},
		},
	}, noopHandler)
	server.AddTool(&mcp.Tool{
		Name:        "read_index",
		Description: "Read documentation index",
		InputSchema: &jsonschema.Schema{Type: "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, noopHandler)

	readRes := func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{URI: req.Params.URI, MIMEType: "text/markdown", Text: "content"}},
		}, nil
	}
	server.AddResource(&mcp.Resource{
		URI:         "file:///docs/z.md",
		Name:        "z_doc",
		Title:       "Z Doc",
		Description: "Last document",
		MIMEType:    "text/markdown",
	}, readRes)
	server.AddResource(&mcp.Resource{
		URI:         "file:///docs/a.md",
		Name:        "a_doc",
		Title:       "A Doc",
		Description: "First document",
		MIMEType:    "text/markdown",
	}, readRes)

	server.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "file:///docs/{+path}",
		Name:        "doc_by_path",
		Description: "Read doc by relative path",
		MIMEType:    "text/markdown",
	}, readRes)
	server.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "file:///api/{version}/{id}",
		Name:        "api_item",
		Description: "Read API item",
		MIMEType:    "application/json",
	}, readRes)

	getPrompt := func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return &mcp.GetPromptResult{
			Messages: []*mcp.PromptMessage{
				{Role: "user", Content: &mcp.TextContent{Text: "prompt"}},
			},
		}, nil
	}
	server.AddPrompt(&mcp.Prompt{
		Name:        "summarize_doc",
		Title:       "Summarize Document",
		Description: "Summarize a document URI",
		Arguments: []*mcp.PromptArgument{
			{Name: "uri", Description: "Document URI", Required: true},
			{Name: "style", Description: "Summary style", Required: false},
		},
	}, getPrompt)
	server.AddPrompt(&mcp.Prompt{
		Name:        "analyze_repo",
		Title:       "Analyze Repository",
		Description: "Analyze repository structure",
		Arguments: []*mcp.PromptArgument{
			{Name: "repo", Description: "Repository name", Required: true},
		},
	}, getPrompt)
}

func newStreamableTestServer(t *testing.T, mode, expectedToken string) *httptest.Server {
	t.Helper()
	mcpSrv, ok := newMockCatalogMCPServer(mode)
	require.True(t, ok, "unknown mock mode %q", mode)
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return mcpSrv
	}, nil)
	ts := httptest.NewServer(testutil.RequireBearerAuth(expectedToken, handler))
	t.Cleanup(ts.Close)
	return ts
}

func newSSETestServer(t *testing.T, mode, expectedToken string) *httptest.Server {
	t.Helper()
	mcpSrv, ok := newMockCatalogMCPServer(mode)
	require.True(t, ok, "unknown mock mode %q", mode)
	sseHandler := mcp.NewSSEHandler(func(*http.Request) *mcp.Server {
		return mcpSrv
	}, nil)
	handler := testutil.LegacySSEHandler(sseHandler, http.StatusMethodNotAllowed)
	ts := httptest.NewServer(testutil.RequireBearerAuth(expectedToken, handler))
	t.Cleanup(ts.Close)
	return ts
}

func mockServerConfig(t *testing.T, scope, mode, pidFile string) servercfg.ServerConfig {
	t.Helper()
	args := []string{mockCatalogFlag, mode}
	if pidFile != "" {
		args = append(args, "--pid-file", pidFile)
	}
	return servercfg.ServerConfig{
		Transport: servercfg.TransportStdio,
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
		testutil.KillProcess(pid)
	})
	assert.True(t, testutil.ProcessGone(pid), "cold sync must leave zero idle upstream processes (pid=%d)", pid)
}

func TestSyncServer(t *testing.T) {
	ctx := context.Background()

	t.Run("cold syncs shared and session servers and exits upstream process", func(t *testing.T) {
		for _, scope := range []string{servercfg.ScopeShared, servercfg.ScopeSession} {
			t.Run("scope_"+scope, func(t *testing.T) {
				pidFile := filepath.Join(t.TempDir(), "srv.pid")
				srvCfg := mockServerConfig(t, scope, "v1", pidFile)

				entry, report := SyncServer(ctx, "github", srvCfg, servercfg.DefaultPolicy(), nil, t.TempDir(), fastPoolOpts())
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
		srvV1 := mockServerConfig(t, servercfg.ScopeShared, "v1", pidV1)
		entryV1, repV1 := SyncServer(ctx, "github", srvV1, servercfg.DefaultPolicy(), nil, "", fastPoolOpts())
		require.Equal(t, "ok", repV1.Status)
		require.Len(t, repV1.CandidateOverrides, 1)
		assertPIDExited(t, pidV1)

		pidV2 := filepath.Join(t.TempDir(), "v2.pid")
		srvV2 := mockServerConfig(t, servercfg.ScopeShared, "v2", pidV2)
		srvV2.ReadOnlyOverrides = []servercfg.ReadOnlyOverride{
			{Tool: "get_repo", DefinitionHash: repV1.CandidateOverrides[0].DefinitionHash},
		}

		entryV2, repV2 := SyncServer(ctx, "github", srvV2, servercfg.DefaultPolicy(), &entryV1, "", fastPoolOpts())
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
		srvCfg := mockServerConfig(t, servercfg.ScopeShared, "fail", pidFile)

		entry, report := SyncServer(ctx, "broken", srvCfg, servercfg.DefaultPolicy(), nil, "", fastPoolOpts())
		assert.Equal(t, "error", report.Status)
		assert.NotEmpty(t, report.Error)
		assert.Equal(t, report.Error, entry.LastError)
		assert.Equal(t, StaticConfigHash(srvCfg), entry.StaticConfigHash)
		assert.Empty(t, entry.Tools)
		assertPIDExited(t, pidFile)
	})

	t.Run("unsupported transport and missing binary record error cleanly", func(t *testing.T) {
		unsupportedSrv := servercfg.ServerConfig{Transport: "grpc", URL: "https://example.com"}
		entry, report := SyncServer(ctx, "remote", unsupportedSrv, servercfg.DefaultPolicy(), nil, "", fastPoolOpts())
		assert.Equal(t, SyncStatusError, report.Status)
		assert.Contains(t, report.Error, "unsupported transport")
		assert.Equal(t, report.Error, entry.LastError)
		assert.False(t, entry.AuthRequired)

		missingSrv := servercfg.ServerConfig{Transport: servercfg.TransportStdio, Command: filepath.Join(t.TempDir(), "does-not-exist")}
		entry2, report2 := SyncServer(ctx, "missing", missingSrv, servercfg.DefaultPolicy(), nil, "", fastPoolOpts())
		assert.Equal(t, "error", report2.Status)
		assert.NotEmpty(t, entry2.LastError)

		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		opts := fastPoolOpts()
		opts.Logger = slog.New(slog.DiscardHandler)
		srvCfg := mockServerConfig(t, servercfg.ScopeShared, "v1", "")
		entry3, report3 := SyncServer(cancelCtx, "canceled", srvCfg, servercfg.DefaultPolicy(), nil, "", opts)
		assert.Equal(t, "error", report3.Status)
		assert.NotEmpty(t, entry3.LastError)
	})

	t.Run("respects per-server strict_destructive and destructive-verb escalation", func(t *testing.T) {
		cases := []struct {
			name       string
			serverName string
			policy     servercfg.PolicyConfig
			wantTiers  TierCounts
		}{
			{
				name:       "global false escalates only destructive-verb unannotated tools",
				serverName: "svc",
				policy:     servercfg.DefaultPolicy(),
				wantTiers:  TierCounts{Read: 1, Write: 2, Destructive: 2},
			},
			{
				name:       "per-server true overrides global false",
				serverName: "svc",
				policy: servercfg.PolicyConfig{
					StrictDestructive: false,
					Servers: map[string]servercfg.ServerPolicy{
						"svc": {StrictDestructive: new(true)},
					},
				},
				wantTiers: TierCounts{Read: 1, Write: 1, Destructive: 3},
			},
			{
				name:       "per-server false overrides global true while preserving destructive-verb escalation",
				serverName: "svc",
				policy: servercfg.PolicyConfig{
					StrictDestructive: true,
					Servers: map[string]servercfg.ServerPolicy{
						"svc": {StrictDestructive: new(false)},
					},
				},
				wantTiers: TierCounts{Read: 1, Write: 2, Destructive: 2},
			},
			{
				name:       "unlisted server inherits global true",
				serverName: "other",
				policy: servercfg.PolicyConfig{
					StrictDestructive: true,
					Servers: map[string]servercfg.ServerPolicy{
						"svc": {StrictDestructive: new(false)},
					},
				},
				wantTiers: TierCounts{Read: 1, Write: 1, Destructive: 3},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				pidFile := filepath.Join(t.TempDir(), "verbs.pid")
				srvCfg := mockServerConfig(t, servercfg.ScopeShared, "unannotated_verbs", pidFile)

				_, report := SyncServer(ctx, tc.serverName, srvCfg, tc.policy, nil, t.TempDir(), fastPoolOpts())
				require.Equal(t, SyncStatusOK, report.Status)
				assert.Equal(t, 5, report.ToolCount)
				assert.Equal(t, tc.wantTiers, report.Tiers)
				// Only get_item is a read-only candidate; get_and_purge must never be suggested.
				require.Len(t, report.CandidateOverrides, 1)
				assert.Equal(t, CanonicalToolID(tc.serverName, "get_item"), report.CandidateOverrides[0].ToolID)
				assertPIDExited(t, pidFile)
			})
		}
	})
}

// A sync that fails keeps the lists read before, marked stale.
func TestSyncAllKeepsTheListsOfAServerItCannotRead(t *testing.T) {
	for name, fail := range map[string]func(t *testing.T, ts *httptest.Server){
		"gone": func(_ *testing.T, ts *httptest.Server) { ts.Close() },
		"token refused": func(t *testing.T, _ *httptest.Server) {
			t.Helper()
			t.Setenv("CATALOG_TEST_TOKEN", "another")
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("CATALOG_TEST_TOKEN", "token")
			ts := newStreamableTestServer(t, "v1", "token")
			cfg := servercfg.Default()
			cfg.Servers["s"] = servercfg.ServerConfig{Transport: servercfg.TransportHTTP, URL: ts.URL,
				Scope: servercfg.ScopeShared, Auth: servercfg.AuthBearer, AuthEnv: "CATALOG_TEST_TOKEN"}
			before, report, err := SyncAll(t.Context(), cfg, nil, "", "", fastPoolOpts())
			require.NoError(t, err)
			require.Zero(t, report.Failed)
			require.NotEmpty(t, before.Servers["s"].Tools)

			fail(t, ts)
			after, report, err := SyncAll(t.Context(), cfg, before, "", "", fastPoolOpts())
			require.NoError(t, err)
			require.Equal(t, 1, report.Failed)
			assert.Len(t, after.Servers["s"].Tools, len(before.Servers["s"].Tools))
			assert.True(t, after.Servers["s"].ToolsStale)
		})
	}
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

		cfg := servercfg.Default()
		cfg.Servers["alpha"] = mockServerConfig(t, servercfg.ScopeShared, "v1", pidA)
		cfg.Servers["beta"] = mockServerConfig(t, servercfg.ScopeSession, "v1", pidB)
		cfg.Servers["charlie"] = mockServerConfig(t, servercfg.ScopeShared, "fail", pidC)
		cfg.Servers["delta"] = mockServerConfig(t, servercfg.ScopeShared, "v1", pidD)
		cfg.Servers["echo"] = mockServerConfig(t, servercfg.ScopeSession, "v1", pidE)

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

		cfg := servercfg.Default()
		cfg.Servers["alpha"] = mockServerConfig(t, servercfg.ScopeShared, "v1", pidA)
		cfg.Servers["beta"] = mockServerConfig(t, servercfg.ScopeShared, "fail", "")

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
		nextCat, report, err := SyncAll(ctx, servercfg.Default(), nil, "", "", fastPoolOpts())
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

		initCfg := servercfg.Default()
		initCfg.Servers["alpha"] = mockServerConfig(t, servercfg.ScopeShared, "v1", pidHealthyInit)
		existing, initReport, err := SyncAll(ctx, initCfg, nil, "", dir, fastPoolOpts())
		require.NoError(t, err)
		require.Equal(t, 0, initReport.Failed)
		require.Len(t, existing.Servers["alpha"].Tools, 4)
		assertPIDExited(t, pidHealthyInit)

		// Snapshot original healthy entry so we can verify existing is untouched.
		origAlpha := cloneServerEntry(existing.Servers["alpha"])

		// Mid-sync cancellation while a slow upstream is in flight.
		cancelCfg := servercfg.Default()
		cancelCfg.Servers["alpha"] = mockServerConfig(t, servercfg.ScopeShared, "v1", pidHealthyRetry)
		cancelCfg.Servers["slow"] = mockServerConfig(t, servercfg.ScopeShared, "slow", pidSlow)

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
		partialCfg := servercfg.Default()
		partialCfg.Servers["alpha"] = mockServerConfig(t, servercfg.ScopeShared, "v1", partialPID)
		partialCfg.Servers["broken"] = mockServerConfig(t, servercfg.ScopeShared, "fail", failPID)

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
		cfg := servercfg.Default()
		_, _, err := SyncAll(ctx, cfg, nil, "missing-srv", "", fastPoolOpts())
		require.ErrorIs(t, err, ErrServerNotFound)

		_, _, err = SyncAll(ctx, nil, nil, "", "", fastPoolOpts())
		require.Error(t, err)
	})
}

func TestSyncServerHTTPAndSSE(t *testing.T) {
	ctx := context.Background()

	t.Run("cold syncs streamable HTTP across shared and session scopes and detects drift", func(t *testing.T) {
		tsV1 := newStreamableTestServer(t, "v1", "")
		tsV2 := newStreamableTestServer(t, "v2", "")

		for _, scope := range []string{servercfg.ScopeShared, servercfg.ScopeSession} {
			t.Run("scope_"+scope, func(t *testing.T) {
				srvV1 := servercfg.ServerConfig{
					Transport: servercfg.TransportHTTP,
					URL:       tsV1.URL,
					Scope:     scope,
				}
				opts := fastPoolOpts()
				opts.HTTPClient = tsV1.Client()

				entryV1, repV1 := SyncServer(ctx, "remote", srvV1, servercfg.DefaultPolicy(), nil, "", opts)
				assert.Equal(t, SyncStatusOK, repV1.Status)
				assert.Empty(t, repV1.Error)
				assert.Equal(t, 4, repV1.ToolCount)
				assert.Equal(t, 4, repV1.Added)
				assert.Equal(t, TierCounts{Read: 1, Write: 2, Destructive: 1}, repV1.Tiers)
				assert.False(t, entryV1.AuthRequired)
				assert.Empty(t, entryV1.LastError)
				assert.Equal(t, StaticConfigHash(srvV1), entryV1.StaticConfigHash)
				assert.Len(t, entryV1.Tools, 4)

				srvV2 := servercfg.ServerConfig{
					Transport: servercfg.TransportHTTP,
					URL:       tsV2.URL,
					Scope:     scope,
				}
				opts.HTTPClient = tsV2.Client()
				entryV2, repV2 := SyncServer(ctx, "remote", srvV2, servercfg.DefaultPolicy(), &entryV1, "", opts)
				assert.Equal(t, SyncStatusOK, repV2.Status)
				assert.Equal(t, 1, repV2.Added)
				assert.Equal(t, 1, repV2.Removed)
				require.Len(t, repV2.Drift, 1)
				assert.Equal(t, "get_repo", repV2.Drift[0].Tool)
				assert.False(t, entryV2.AuthRequired)
			})
		}
	})

	t.Run("cold syncs legacy SSE server via automatic fallback", func(t *testing.T) {
		ts := newSSETestServer(t, "v1", "")
		srvCfg := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       ts.URL,
		}
		opts := fastPoolOpts()
		opts.HTTPClient = ts.Client()

		entry, report := SyncServer(ctx, "legacy", srvCfg, servercfg.DefaultPolicy(), nil, "", opts)
		assert.Equal(t, SyncStatusOK, report.Status)
		assert.Empty(t, report.Error)
		assert.Equal(t, 4, report.ToolCount)
		assert.False(t, entry.AuthRequired)
		assert.Empty(t, entry.LastError)
		assert.Len(t, entry.Tools, 4)
	})

	t.Run("bearer HTTP sync records auth_required on missing or rejected token and clears on success", func(t *testing.T) {
		const validToken = "bearer-valid-token"
		ts := newStreamableTestServer(t, "v1", validToken)
		srvCfg := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       ts.URL,
			Auth:      servercfg.AuthBearer,
			AuthEnv:   "TEST_MCP_BEARER_TOKEN",
		}

		// Missing env var -> AuthRequired persisted and surfaced as auth_required.
		missingOpts := fastPoolOpts()
		missingOpts.HTTPClient = ts.Client()
		missingOpts.EnvLookup = func(string) (string, bool) { return "", false }

		entryMissing, repMissing := SyncServer(ctx, "bearer_srv", srvCfg, servercfg.DefaultPolicy(), nil, "", missingOpts)
		assert.Equal(t, SyncStatusAuthRequired, repMissing.Status)
		assert.Contains(t, repMissing.Error, "TEST_MCP_BEARER_TOKEN")
		assert.True(t, entryMissing.AuthRequired)
		assert.Equal(t, repMissing.Error, entryMissing.LastError)
		assert.Equal(t, StaticConfigHash(srvCfg), entryMissing.StaticConfigHash)
		assert.Empty(t, entryMissing.Tools)

		cat := NewCatalog()
		cat.Servers["bearer_srv"] = entryMissing
		cfg := servercfg.Default()
		cfg.Servers["bearer_srv"] = srvCfg

		status, gotEntry := ServerIndexStatus(cat, "bearer_srv", srvCfg)
		assert.Equal(t, StatusAuthRequired, status)
		require.NotNil(t, gotEntry)
		assert.True(t, gotEntry.AuthRequired)
		assert.Equal(t, "Servers: bearer_srv[auth_required]", FormatManifest(cat, cfg, ""))

		// Rejected bearer token (HTTP 401) -> AuthRequired.
		wrongOpts := fastPoolOpts()
		wrongOpts.HTTPClient = ts.Client()
		wrongOpts.EnvLookup = func(k string) (string, bool) {
			if k == "TEST_MCP_BEARER_TOKEN" {
				return "wrong-token", true
			}
			return "", false
		}
		entry401, rep401 := SyncServer(ctx, "bearer_srv", srvCfg, servercfg.DefaultPolicy(), &entryMissing, "", wrongOpts)
		assert.Equal(t, SyncStatusAuthRequired, rep401.Status)
		assert.True(t, entry401.AuthRequired)
		assert.NotEmpty(t, entry401.LastError)

		// Valid bearer token -> succeeds and clears AuthRequired and LastError.
		validOpts := fastPoolOpts()
		validOpts.HTTPClient = ts.Client()
		validOpts.EnvLookup = func(k string) (string, bool) {
			if k == "TEST_MCP_BEARER_TOKEN" {
				return validToken, true
			}
			return "", false
		}
		entryOK, repOK := SyncServer(ctx, "bearer_srv", srvCfg, servercfg.DefaultPolicy(), &entry401, "", validOpts)
		assert.Equal(t, SyncStatusOK, repOK.Status)
		assert.Empty(t, repOK.Error)
		assert.False(t, entryOK.AuthRequired)
		assert.Empty(t, entryOK.LastError)
		assert.Len(t, entryOK.Tools, 4)
	})

	t.Run("oauth HTTP and SSE sync persist auth_required without token and succeed with FileStore token", func(t *testing.T) {
		const validToken = "oauth-access-token"
		streamTS := newStreamableTestServer(t, "v1", validToken)
		sseTS := newSSETestServer(t, "v1", validToken)

		tokenStore := auth.NewFileStore(filepath.Join(t.TempDir(), "tokens.json"))
		oauthCfg := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       streamTS.URL,
			Auth:      servercfg.AuthOAuth,
		}
		opts := fastPoolOpts()
		opts.HTTPClient = streamTS.Client()
		opts.TokenStore = tokenStore

		// Without token in store -> AuthRequired + hub login hint.
		entryNoTok, repNoTok := SyncServer(ctx, "oauth_srv", oauthCfg, servercfg.DefaultPolicy(), nil, "", opts)
		assert.Equal(t, SyncStatusAuthRequired, repNoTok.Status)
		assert.Contains(t, repNoTok.Error, "hub login oauth_srv")
		assert.True(t, entryNoTok.AuthRequired)
		assert.Equal(t, repNoTok.Error, entryNoTok.LastError)

		// Verify Save/Load persistence preserves AuthRequired and ServerIndexStatus reports StatusAuthRequired.
		catPath := filepath.Join(t.TempDir(), "catalog.json")
		savedCat := NewCatalog()
		savedCat.Servers["oauth_srv"] = entryNoTok
		require.NoError(t, Save(catPath, savedCat))
		loadedCat, err := Load(catPath)
		require.NoError(t, err)
		status, loadedEntry := ServerIndexStatus(loadedCat, "oauth_srv", oauthCfg)
		assert.Equal(t, StatusAuthRequired, status)
		require.NotNil(t, loadedEntry)
		assert.True(t, loadedEntry.AuthRequired)
		assert.Equal(t, entryNoTok.LastError, loadedEntry.LastError)

		// Wrong token stored -> server returns 401 -> AuthRequired.
		require.NoError(t, tokenStore.Put(auth.TokenRecord{
			Server:   "oauth_srv",
			Endpoint: streamTS.URL,
			Token: &oauth2.Token{
				AccessToken: "rejected-token",
				TokenType:   "Bearer",
				Expiry:      time.Now().Add(time.Hour),
			},
		}))
		entryBadTok, repBadTok := SyncServer(ctx, "oauth_srv", oauthCfg, servercfg.DefaultPolicy(), &entryNoTok, "", opts)
		assert.Equal(t, SyncStatusAuthRequired, repBadTok.Status)
		assert.True(t, entryBadTok.AuthRequired)

		// Valid token stored -> cold sync succeeds and clears AuthRequired/LastError.
		require.NoError(t, tokenStore.Put(auth.TokenRecord{
			Server:   "oauth_srv",
			Endpoint: streamTS.URL,
			Token: &oauth2.Token{
				AccessToken: validToken,
				TokenType:   "Bearer",
				Expiry:      time.Now().Add(time.Hour),
			},
		}))
		entryOK, repOK := SyncServer(ctx, "oauth_srv", oauthCfg, servercfg.DefaultPolicy(), &entryBadTok, "", opts)
		assert.Equal(t, SyncStatusOK, repOK.Status)
		assert.Empty(t, repOK.Error)
		assert.False(t, entryOK.AuthRequired)
		assert.Empty(t, entryOK.LastError)
		assert.Len(t, entryOK.Tools, 4)

		// Legacy SSE OAuth cold sync with valid token succeeds.
		require.NoError(t, tokenStore.Put(auth.TokenRecord{
			Server:   "oauth_sse",
			Endpoint: sseTS.URL,
			Token: &oauth2.Token{
				AccessToken: validToken,
				TokenType:   "Bearer",
				Expiry:      time.Now().Add(time.Hour),
			},
		}))
		sseCfg := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       sseTS.URL,
			Auth:      servercfg.AuthOAuth,
		}
		opts.HTTPClient = sseTS.Client()
		sseEntry, sseRep := SyncServer(ctx, "oauth_sse", sseCfg, servercfg.DefaultPolicy(), nil, "", opts)
		assert.Equal(t, SyncStatusOK, sseRep.Status)
		assert.False(t, sseEntry.AuthRequired)
		assert.Len(t, sseEntry.Tools, 4)
	})

	t.Run("plain HTTP 403 and invalid HTTP config record error without auth_required", func(t *testing.T) {
		forbiddenTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "forbidden", http.StatusForbidden)
		}))
		t.Cleanup(forbiddenTS.Close)

		opts := fastPoolOpts()
		opts.HTTPClient = forbiddenTS.Client()
		forbiddenCfg := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       forbiddenTS.URL,
		}
		entry403, rep403 := SyncServer(ctx, "forbidden", forbiddenCfg, servercfg.DefaultPolicy(), nil, "", opts)
		assert.Equal(t, SyncStatusError, rep403.Status)
		assert.False(t, entry403.AuthRequired)
		assert.NotEmpty(t, entry403.LastError)

		invalidCfg := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       "http://example.com/mcp", // non-loopback plaintext HTTP rejected
		}
		entryBad, repBad := SyncServer(ctx, "insecure", invalidCfg, servercfg.DefaultPolicy(), nil, "", opts)
		assert.Equal(t, SyncStatusError, repBad.Status)
		assert.False(t, entryBad.AuthRequired)
		assert.NotEmpty(t, entryBad.LastError)
	})

	t.Run("cold syncs full streamable HTTP server capturing resources templates prompts and capabilities", func(t *testing.T) {
		ts := newStreamableTestServer(t, "full", "")
		srvCfg := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       ts.URL,
			Scope:     servercfg.ScopeShared,
		}
		opts := fastPoolOpts()
		opts.HTTPClient = ts.Client()

		entry, report := SyncServer(ctx, "docs-http", srvCfg, servercfg.DefaultPolicy(), nil, "", opts)
		require.Equal(t, SyncStatusOK, report.Status)
		assert.Equal(t, 2, report.ToolCount)
		assert.Equal(t, 2, report.ResourceCount)
		assert.Equal(t, 2, report.ResourceTemplateCount)
		assert.Equal(t, 2, report.PromptCount)
		assert.True(t, entry.CapabilitiesKnown)
		assert.Equal(t, ServerCapabilitiesSummary{
			Tools:              true,
			Resources:          true,
			ResourcesSubscribe: true,
			Prompts:            true,
			Completions:        true,
			Logging:            true,
		}, entry.Capabilities)
		require.Len(t, entry.Resources, 2)
		assert.Equal(t, "file:///docs/a.md", entry.Resources[0].URI)
		assert.Equal(t, "file:///docs/z.md", entry.Resources[1].URI)
		require.Len(t, entry.ResourceTemplates, 2)
		assert.Equal(t, "file:///api/{version}/{id}", entry.ResourceTemplates[0].URITemplate)
		assert.Equal(t, "file:///docs/{+path}", entry.ResourceTemplates[1].URITemplate)
		require.Len(t, entry.Prompts, 2)
		assert.Equal(t, "analyze_repo", entry.Prompts[0].Name)
		assert.Equal(t, "summarize_doc", entry.Prompts[1].Name)
	})
}

func TestSyncAllMixedHTTPAuthAndBroken(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pidStdio := filepath.Join(dir, "stdio.pid")
	pidBroken := filepath.Join(dir, "broken.pid")

	streamTS := newStreamableTestServer(t, "v1", "")
	sseTS := newSSETestServer(t, "v1", "")
	authTS := newStreamableTestServer(t, "v1", "needed-token")
	errTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(errTS.Close)

	cfg := servercfg.Default()
	cfg.Servers["a_stdio"] = mockServerConfig(t, servercfg.ScopeShared, "v1", pidStdio)
	cfg.Servers["b_http"] = servercfg.ServerConfig{Transport: servercfg.TransportHTTP, URL: streamTS.URL}
	cfg.Servers["c_sse"] = servercfg.ServerConfig{Transport: servercfg.TransportHTTP, URL: sseTS.URL}
	cfg.Servers["d_oauth"] = servercfg.ServerConfig{Transport: servercfg.TransportHTTP, URL: authTS.URL, Auth: servercfg.AuthOAuth}
	cfg.Servers["e_bearer"] = servercfg.ServerConfig{Transport: servercfg.TransportHTTP, URL: authTS.URL, Auth: servercfg.AuthBearer, AuthEnv: "MISSING_BEARER_ENV"}
	cfg.Servers["f_broken_stdio"] = mockServerConfig(t, servercfg.ScopeShared, "fail", pidBroken)
	cfg.Servers["g_broken_http"] = servercfg.ServerConfig{Transport: servercfg.TransportHTTP, URL: errTS.URL}

	opts := fastPoolOpts()
	opts.TokenStore = auth.NewFileStore(filepath.Join(dir, "tokens.json"))
	opts.EnvLookup = func(string) (string, bool) { return "", false }

	nextCat, report, err := SyncAll(ctx, cfg, nil, "", dir, opts)
	require.NoError(t, err)
	require.NotNil(t, nextCat)
	require.NotNil(t, report)

	assert.Equal(t, 4, report.Failed)
	require.Len(t, report.Servers, 7)

	gotStatus := make(map[string]string, len(report.Servers))
	for _, sr := range report.Servers {
		gotStatus[sr.Server] = sr.Status
	}
	assert.Equal(t, map[string]string{
		"a_stdio":        SyncStatusOK,
		"b_http":         SyncStatusOK,
		"c_sse":          SyncStatusOK,
		"d_oauth":        SyncStatusAuthRequired,
		"e_bearer":       SyncStatusAuthRequired,
		"f_broken_stdio": SyncStatusError,
		"g_broken_http":  SyncStatusError,
	}, gotStatus)

	// Healthy servers have tools and no errors.
	for _, okName := range []string{"a_stdio", "b_http", "c_sse"} {
		entry := nextCat.Servers[okName]
		assert.Len(t, entry.Tools, 4)
		assert.False(t, entry.AuthRequired)
		assert.Empty(t, entry.LastError)
	}

	// Auth-required servers are persisted with AuthRequired: true and actionable LastError.
	for _, authName := range []string{"d_oauth", "e_bearer"} {
		entry := nextCat.Servers[authName]
		assert.True(t, entry.AuthRequired)
		assert.NotEmpty(t, entry.LastError)
		assert.Empty(t, entry.Tools)
	}

	// Broken servers have AuthRequired: false and non-empty LastError.
	for _, errName := range []string{"f_broken_stdio", "g_broken_http"} {
		entry := nextCat.Servers[errName]
		assert.False(t, entry.AuthRequired)
		assert.NotEmpty(t, entry.LastError)
	}

	manifest := FormatManifest(nextCat, cfg, "")
	assert.Equal(t,
		"Servers: a_stdio[4]: create_issue, delete_repo, get_repo, list_issues; b_http[4]: create_issue, delete_repo, get_repo, list_issues; c_sse[4]: create_issue, delete_repo, get_repo, list_issues; d_oauth[auth_required]; e_bearer[auth_required]; f_broken_stdio[error]; g_broken_http[error]",
		manifest,
	)

	assertPIDExited(t, pidStdio)
	assertPIDExited(t, pidBroken)
}

func TestSyncErrorScrubsQueryBearingURLs(t *testing.T) {
	ctx := context.Background()

	t.Run("dial failure redacts query string from report, catalog.json, and logs", func(t *testing.T) {
		closedTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		closedBase := closedTS.URL
		closedTS.Close()

		rawURL := closedBase + "/mcp?api_key=supersecret"

		var logBuf bytes.Buffer
		opts := fastPoolOpts()
		opts.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))

		cfg := servercfg.Default()
		cfg.Servers["dial_fail"] = servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       rawURL,
		}

		nextCat, report, err := SyncAll(ctx, cfg, nil, "", t.TempDir(), opts)
		require.NoError(t, err)
		require.Equal(t, 1, report.Failed)
		require.Len(t, report.Servers, 1)

		sr := report.Servers[0]
		assert.Equal(t, SyncStatusError, sr.Status)
		assert.NotEmpty(t, sr.Error)
		assert.Contains(t, sr.Error, closedBase+`": `)
		assert.NotContains(t, sr.Error, "supersecret")
		assert.NotContains(t, sr.Error, "api_key")

		entry := nextCat.Servers["dial_fail"]
		assert.Equal(t, sr.Error, entry.LastError)
		assert.NotContains(t, logBuf.String(), "supersecret")
		assert.NotContains(t, logBuf.String(), "api_key")

		catPath := filepath.Join(t.TempDir(), "catalog.json")
		require.NoError(t, Save(catPath, nextCat))
		rawCatalog, err := os.ReadFile(catPath)
		require.NoError(t, err)
		assert.NotContains(t, string(rawCatalog), "supersecret")
		assert.NotContains(t, string(rawCatalog), "api_key")
		assert.Contains(t, string(rawCatalog), closedBase)
		assert.NotContains(t, string(rawCatalog), closedBase+"/mcp")
	})

	t.Run("HTTP 500 failure redacts query string from report, catalog.json, and logs", func(t *testing.T) {
		errTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "upstream failure at http://"+r.Host+r.URL.RequestURI(), http.StatusInternalServerError)
		}))
		t.Cleanup(errTS.Close)

		rawURL := errTS.URL + "/mcp?api_key=supersecret"

		var logBuf bytes.Buffer
		opts := fastPoolOpts()
		opts.HTTPClient = errTS.Client()
		opts.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))

		cfg := servercfg.Default()
		cfg.Servers["http500"] = servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       rawURL,
		}

		nextCat, report, err := SyncAll(ctx, cfg, nil, "", t.TempDir(), opts)
		require.NoError(t, err)
		require.Equal(t, 1, report.Failed)
		require.Len(t, report.Servers, 1)

		sr := report.Servers[0]
		assert.Equal(t, SyncStatusError, sr.Status)
		assert.NotEmpty(t, sr.Error)
		assert.NotContains(t, sr.Error, "supersecret")
		assert.NotContains(t, sr.Error, "api_key")

		entry := nextCat.Servers["http500"]
		assert.Equal(t, sr.Error, entry.LastError)
		assert.NotContains(t, logBuf.String(), "supersecret")
		assert.NotContains(t, logBuf.String(), "api_key")

		catPath := filepath.Join(t.TempDir(), "catalog.json")
		require.NoError(t, Save(catPath, nextCat))
		rawCatalog, err := os.ReadFile(catPath)
		require.NoError(t, err)
		assert.NotContains(t, string(rawCatalog), "supersecret")
		assert.NotContains(t, string(rawCatalog), "api_key")
	})
}

func TestScrubSyncError(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		serverURL   string
		wantExact   string
		wantContain []string
		wantExclude []string
	}{
		{
			name:      "nil error returns empty string",
			err:       nil,
			serverURL: "https://example.com/mcp?api_key=secret",
			wantExact: "",
		},
		{
			name:      "plain error without url is unchanged",
			err:       errors.New("exec: binary not found"),
			serverURL: "",
			wantExact: "exec: binary not found",
		},
		{
			name:      "clean url without sensitive parts is unchanged",
			err:       fmt.Errorf("connect: %w", &url.Error{Op: "Post", URL: "https://example.com/mcp", Err: errors.New("eof")}),
			serverURL: "https://example.com/mcp",
			wantExact: `connect: Post "https://example.com/mcp": eof`,
		},
		{
			name: "nested url.Error chain scrubs redirect and original urls",
			err: fmt.Errorf("connect HTTP upstream remote: %w", &url.Error{
				Op:  "Post",
				URL: "https://example.com/mcp?api_key=outersecret",
				Err: &url.Error{
					Op:  "Get",
					URL: "https://redirect.example.com/sse?token=innersecret#frag",
					Err: errors.New("connection refused"),
				},
			}),
			serverURL:   "https://example.com/mcp?api_key=outersecret",
			wantContain: []string{`"https://example.com/mcp"`, `"https://redirect.example.com/sse"`, "connection refused"},
			wantExclude: []string{"outersecret", "innersecret", "api_key", "token=", "#frag"},
		},
		{
			name:        "non-url.Error embedding raw server url is scrubbed",
			err:         errors.New(`500 from https://example.com/mcp?api_key=supersecret ("https://example.com/mcp?api_key=supersecret")`),
			serverURL:   "https://example.com/mcp?api_key=supersecret",
			wantExact:   `500 from https://example.com/mcp ("https://example.com/mcp")`,
			wantExclude: []string{"supersecret", "api_key"},
		},
		{
			name:        "whitespace-padded server url scrubs both raw and trimmed forms",
			err:         errors.New("dial failed for https://user:pw@example.com/mcp?tok=leak"),
			serverURL:   "  https://user:pw@example.com/mcp?tok=leak  ",
			wantContain: []string{"https://example.com/mcp"},
			wantExclude: []string{"user", "pw", "leak"},
		},
		{
			name:        "malformed credential-bearing server url scrubs to sentinel",
			err:         errors.New("bad endpoint https://user:secret@[::1:bad?tok=abc"),
			serverURL:   "https://user:secret@[::1:bad?tok=abc",
			wantContain: []string{"[redacted-invalid-url]"},
			wantExclude: []string{"user", "secret", "abc"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := scrubSyncError(tc.err, tc.serverURL)
			if tc.wantExact != "" || tc.err == nil {
				assert.Equal(t, tc.wantExact, got)
			}
			for _, sub := range tc.wantContain {
				assert.Contains(t, got, sub)
			}
			for _, forbidden := range tc.wantExclude {
				assert.NotContains(t, got, forbidden)
			}
		})
	}
}

func TestSummarizeCapabilities(t *testing.T) {
	fullCaps := &mcp.ServerCapabilities{
		Tools:       &mcp.ToolCapabilities{ListChanged: true},
		Resources:   &mcp.ResourceCapabilities{Subscribe: true, ListChanged: true},
		Prompts:     &mcp.PromptCapabilities{ListChanged: true},
		Completions: &mcp.CompletionCapabilities{},
	}
	//nolint:staticcheck // SA1019: test coverage for summarizing upstream Logging capability
	fullCaps.Logging = &mcp.LoggingCapabilities{}

	tests := []struct {
		name string
		caps *mcp.ServerCapabilities
		want ServerCapabilitiesSummary
	}{
		{
			name: "nil capabilities returns zero summary",
			caps: nil,
			want: ServerCapabilitiesSummary{},
		},
		{
			name: "empty capabilities returns all false",
			caps: &mcp.ServerCapabilities{},
			want: ServerCapabilitiesSummary{},
		},
		{
			name: "tools only",
			caps: &mcp.ServerCapabilities{
				Tools: &mcp.ToolCapabilities{},
			},
			want: ServerCapabilitiesSummary{Tools: true},
		},
		{
			name: "resources without subscribe sets Resources true and ResourcesSubscribe false",
			caps: &mcp.ServerCapabilities{
				Resources: &mcp.ResourceCapabilities{Subscribe: false, ListChanged: true},
			},
			want: ServerCapabilitiesSummary{Resources: true, ResourcesSubscribe: false},
		},
		{
			name: "all capabilities enabled",
			caps: fullCaps,
			want: ServerCapabilitiesSummary{
				Tools:              true,
				Resources:          true,
				ResourcesSubscribe: true,
				Prompts:            true,
				Completions:        true,
				Logging:            true,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, SummarizeCapabilities(tc.caps))
		})
	}
}

func TestBuildServerEntryFromSnapshot(t *testing.T) {
	srv := servercfg.ServerConfig{Command: "mock-bin", Args: []string{"--serve"}}

	t.Run("builds sorted deep-cloned entry with CapabilitiesKnown true", func(t *testing.T) {
		syncedAt := time.Date(2026, 7, 1, 10, 0, 0, 0, time.FixedZone("EDT", -4*3600))
		resAnn := &mcp.Annotations{Audience: []mcp.Role{"user"}, LastModified: "2026-07-01T00:00:00Z"}
		resAnn.SetPriority(0)
		tmplAnn := &mcp.Annotations{Audience: []mcp.Role{"assistant"}, Priority: 0.5}

		snap := ServerSnapshot{
			Capabilities: ServerCapabilitiesSummary{
				Tools:              true,
				Resources:          true,
				ResourcesSubscribe: true,
				Prompts:            true,
				Completions:        true,
				Logging:            true,
			},
			Tools: []*mcp.Tool{
				{Name: "z_tool", Description: "Second"},
				nil,
				{Name: "bad_tool", InputSchema: make(chan int)},
				{Name: "a_tool", Description: "First"},
			},
			Resources: []*mcp.Resource{
				nil,
				{
					URI:         "file:///z.md",
					Name:        "z",
					Meta:        mcp.Meta{"k": "v"},
					Annotations: resAnn,
					Icons:       []mcp.Icon{{Source: "https://example.com/r.png", Sizes: []string{"16x16"}}},
				},
				{URI: "file:///a.md", Name: "b_name"},
				{URI: "file:///a.md", Name: "a_name"},
			},
			ResourceTemplates: []*mcp.ResourceTemplate{
				nil,
				{
					URITemplate: "file:///docs/{+path}",
					Name:        "docs",
					Meta:        mcp.Meta{"tk": "tv"},
					Annotations: tmplAnn,
					Icons:       []mcp.Icon{{Source: "https://example.com/t.png", Sizes: []string{"32x32"}}},
				},
				{URITemplate: "file:///a/{id}", Name: "z_tmpl"},
				{URITemplate: "file:///a/{id}", Name: "a_tmpl"},
			},
			Prompts: []*mcp.Prompt{
				nil,
				{
					Name:        "z_prompt",
					Description: "Second prompt",
					Arguments:   []*mcp.PromptArgument{{Name: "uri", Required: true}},
					Meta:        mcp.Meta{"pk": "pv"},
					Icons:       []mcp.Icon{{Source: "https://example.com/p.png", Sizes: []string{"48x48"}}},
				},
				{Name: "a_prompt", Description: "First prompt"},
			},
		}

		entry := BuildServerEntryFromSnapshot("docs", srv, snap, syncedAt, nil)
		assert.Equal(t, "docs", entry.Name)
		assert.Equal(t, StaticConfigHash(srv), entry.StaticConfigHash)
		assert.Equal(t, time.UTC, entry.SyncedAt.Location())
		assert.True(t, entry.CapabilitiesKnown)
		assert.Equal(t, snap.Capabilities, entry.Capabilities)

		require.Len(t, entry.Tools, 2)
		assert.Equal(t, "a_tool", entry.Tools[0].Name)
		assert.Equal(t, "z_tool", entry.Tools[1].Name)

		require.Len(t, entry.Resources, 3)
		assert.Equal(t, "file:///a.md", entry.Resources[0].URI)
		assert.Equal(t, "a_name", entry.Resources[0].Name)
		assert.Equal(t, "file:///a.md", entry.Resources[1].URI)
		assert.Equal(t, "b_name", entry.Resources[1].Name)
		assert.Equal(t, "file:///z.md", entry.Resources[2].URI)

		require.Len(t, entry.ResourceTemplates, 3)
		assert.Equal(t, "file:///a/{id}", entry.ResourceTemplates[0].URITemplate)
		assert.Equal(t, "a_tmpl", entry.ResourceTemplates[0].Name)
		assert.Equal(t, "file:///a/{id}", entry.ResourceTemplates[1].URITemplate)
		assert.Equal(t, "z_tmpl", entry.ResourceTemplates[1].Name)
		assert.Equal(t, "file:///docs/{+path}", entry.ResourceTemplates[2].URITemplate)

		require.Len(t, entry.Prompts, 2)
		assert.Equal(t, "a_prompt", entry.Prompts[0].Name)
		assert.Equal(t, "z_prompt", entry.Prompts[1].Name)

		// Mutate caller's snapshot to confirm deep cloning isolates entry.
		snap.Tools[0].Description = "mutated"
		snap.Resources[1].URI = "file:///mutated.md"
		snap.Resources[1].Meta["k"] = "mutated"
		snap.Resources[1].Annotations.Audience[0] = "assistant"
		snap.Resources[1].Icons[0].Sizes[0] = "99x99"
		snap.ResourceTemplates[1].URITemplate = "file:///mutated/{id}"
		snap.ResourceTemplates[1].Meta["tk"] = "mutated"
		snap.Prompts[1].Name = "mutated"
		snap.Prompts[1].Arguments[0].Name = "mutated_arg"
		snap.Prompts[1].Meta["pk"] = "mutated"

		assert.Equal(t, "Second", entry.Tools[1].Tool.Description)
		assert.Equal(t, "file:///z.md", entry.Resources[2].URI)
		assert.Equal(t, "v", entry.Resources[2].Meta["k"])
		assert.Equal(t, mcp.Role("user"), entry.Resources[2].Annotations.Audience[0])
		assert.Equal(t, "16x16", entry.Resources[2].Icons[0].Sizes[0])
		assert.Equal(t, "file:///docs/{+path}", entry.ResourceTemplates[2].URITemplate)
		assert.Equal(t, "tv", entry.ResourceTemplates[2].Meta["tk"])
		assert.Equal(t, "z_prompt", entry.Prompts[1].Name)
		assert.Equal(t, "uri", entry.Prompts[1].Arguments[0].Name)
		assert.Equal(t, "pv", entry.Prompts[1].Meta["pk"])
	})

	t.Run("empty and nil-only slices normalize cleanly and keep CapabilitiesKnown true", func(t *testing.T) {
		entry := BuildServerEntryFromSnapshot("bare", srv, ServerSnapshot{
			Resources:         []*mcp.Resource{nil},
			ResourceTemplates: []*mcp.ResourceTemplate{nil},
			Prompts:           []*mcp.Prompt{nil},
		}, time.Time{}, nil)
		assert.True(t, entry.CapabilitiesKnown)
		assert.Equal(t, ServerCapabilitiesSummary{}, entry.Capabilities)
		assert.True(t, entry.SyncedAt.IsZero())
		assert.Empty(t, entry.Tools)
		assert.Nil(t, entry.Resources)
		assert.Nil(t, entry.ResourceTemplates)
		assert.Nil(t, entry.Prompts)

		// Backward-compatible BuildServerEntry keeps CapabilitiesKnown false.
		legacy := BuildServerEntry("bare", srv, nil, time.Time{}, nil)
		assert.False(t, legacy.CapabilitiesKnown)
		assert.True(t, legacy.SyncedAt.IsZero())
	})
}

func TestSyncServerPrimitivesAndCapabilities(t *testing.T) {
	ctx := context.Background()

	t.Run("captures resources templates prompts capabilities persists to catalog.json and exits processes", func(t *testing.T) {
		for _, scope := range []string{servercfg.ScopeShared, servercfg.ScopeSession} {
			t.Run("scope_"+scope, func(t *testing.T) {
				dir := t.TempDir()
				pidFile := filepath.Join(dir, "full.pid")
				srvCfg := mockServerConfig(t, scope, "full", pidFile)

				entry, report := SyncServer(ctx, "docs", srvCfg, servercfg.DefaultPolicy(), nil, dir, fastPoolOpts())
				require.Equal(t, SyncStatusOK, report.Status)
				assert.Empty(t, report.Error)
				assert.Equal(t, 2, report.ToolCount)
				assert.Equal(t, 2, report.ResourceCount)
				assert.Equal(t, 2, report.ResourceTemplateCount)
				assert.Equal(t, 2, report.PromptCount)
				assert.Equal(t, TierCounts{Read: 1, Write: 1, Destructive: 0}, report.Tiers)
				require.Len(t, report.CandidateOverrides, 1)
				assert.Equal(t, "docs__get_doc", report.CandidateOverrides[0].ToolID)

				assert.True(t, entry.CapabilitiesKnown)
				assert.Equal(t, ServerCapabilitiesSummary{
					Tools:              true,
					Resources:          true,
					ResourcesSubscribe: true,
					Prompts:            true,
					Completions:        true,
					Logging:            true,
				}, entry.Capabilities)

				require.Len(t, entry.Resources, 2)
				assert.Equal(t, "file:///docs/a.md", entry.Resources[0].URI)
				assert.Equal(t, "file:///docs/z.md", entry.Resources[1].URI)
				require.Len(t, entry.ResourceTemplates, 2)
				assert.Equal(t, "file:///api/{version}/{id}", entry.ResourceTemplates[0].URITemplate)
				assert.Equal(t, "file:///docs/{+path}", entry.ResourceTemplates[1].URITemplate)
				require.Len(t, entry.Prompts, 2)
				assert.Equal(t, "analyze_repo", entry.Prompts[0].Name)
				assert.Equal(t, "summarize_doc", entry.Prompts[1].Name)
				require.Len(t, entry.Prompts[1].Arguments, 2)
				assert.Equal(t, "uri", entry.Prompts[1].Arguments[0].Name)
				assert.True(t, entry.Prompts[1].Arguments[0].Required)

				catPath := filepath.Join(dir, "catalog.json")
				cat := NewCatalog()
				cat.Servers["docs"] = entry
				require.NoError(t, Save(catPath, cat))

				loaded, err := Load(catPath)
				require.NoError(t, err)
				got := loaded.Servers["docs"]
				assert.True(t, got.CapabilitiesKnown)
				assert.Equal(t, entry.Capabilities, got.Capabilities)
				assert.Len(t, got.Resources, 2)
				assert.Len(t, got.ResourceTemplates, 2)
				assert.Len(t, got.Prompts, 2)
				assert.Equal(t, "file:///docs/a.md", got.Resources[0].URI)
				assert.Equal(t, "file:///docs/{+path}", got.ResourceTemplates[1].URITemplate)
				assert.Equal(t, "summarize_doc", got.Prompts[1].Name)

				assertPIDExited(t, pidFile)
			})
		}
	})

	t.Run("forces poolOpts.Events nil so zero background subscriptions/listen streams open", func(t *testing.T) {
		dir := t.TempDir()
		pidFile := filepath.Join(dir, "events.pid")
		listenMarker := filepath.Join(dir, "listen-seen")
		srvCfg := servercfg.ServerConfig{
			Transport: servercfg.TransportStdio,
			Command:   os.Args[0],
			Args:      []string{mockCatalogFlag, "full", "--pid-file", pidFile, "--listen-marker", listenMarker},
			Scope:     servercfg.ScopeShared,
		}

		var callbackFired atomic.Bool
		opts := fastPoolOpts()
		opts.Events = &pool.UpstreamEventCallbacks{
			OnResourceUpdated:     func(string, string, string) { callbackFired.Store(true) },
			OnResourceListChanged: func(string, string) { callbackFired.Store(true) },
			OnPromptListChanged:   func(string, string) { callbackFired.Store(true) },
			OnToolListChanged:     func(string, string) { callbackFired.Store(true) },
		}

		entry, report := SyncServer(ctx, "docs", srvCfg, servercfg.DefaultPolicy(), nil, dir, opts)
		require.Equal(t, SyncStatusOK, report.Status)
		assert.Equal(t, 2, report.ResourceCount)
		assert.Equal(t, 2, report.ResourceTemplateCount)
		assert.Equal(t, 2, report.PromptCount)
		assert.True(t, entry.CapabilitiesKnown)
		assert.False(t, callbackFired.Load())

		_, statErr := os.Stat(listenMarker)
		require.ErrorIs(t, statErr, os.ErrNotExist, "cold sync must never open background subscriptions/listen streams")
		assertPIDExited(t, pidFile)
	})

	t.Run("server without resources or prompts sets CapabilitiesKnown true with empty lists", func(t *testing.T) {
		cases := []struct {
			name      string
			mode      string
			wantTools int
			wantCaps  ServerCapabilitiesSummary
		}{
			{
				name:      "tools only server",
				mode:      "v1",
				wantTools: 4,
				wantCaps:  ServerCapabilitiesSummary{Tools: true, Logging: true},
			},
			{
				name:      "bare server with zero capabilities",
				mode:      "empty_caps",
				wantTools: 0,
				wantCaps:  ServerCapabilitiesSummary{},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				pidFile := filepath.Join(dir, tc.mode+".pid")
				srvCfg := mockServerConfig(t, servercfg.ScopeShared, tc.mode, pidFile)

				entry, report := SyncServer(ctx, tc.mode, srvCfg, servercfg.DefaultPolicy(), nil, dir, fastPoolOpts())
				require.Equal(t, SyncStatusOK, report.Status)
				assert.Equal(t, tc.wantTools, report.ToolCount)
				assert.Equal(t, 0, report.ResourceCount)
				assert.Equal(t, 0, report.ResourceTemplateCount)
				assert.Equal(t, 0, report.PromptCount)
				assert.True(t, entry.CapabilitiesKnown)
				assert.Equal(t, tc.wantCaps, entry.Capabilities)
				assert.Nil(t, entry.Resources)
				assert.Nil(t, entry.ResourceTemplates)
				assert.Nil(t, entry.Prompts)
				assertPIDExited(t, pidFile)
			})
		}
	})

	t.Run("SyncAll persists mixed full empty and failing servers cleanly", func(t *testing.T) {
		dir := t.TempDir()
		pidFull := filepath.Join(dir, "full.pid")
		pidEmpty := filepath.Join(dir, "empty.pid")
		pidFail := filepath.Join(dir, "fail.pid")

		cfg := servercfg.Default()
		cfg.Servers["docs"] = mockServerConfig(t, servercfg.ScopeShared, "full", pidFull)
		cfg.Servers["empty"] = mockServerConfig(t, servercfg.ScopeShared, "empty_caps", pidEmpty)
		cfg.Servers["broken"] = mockServerConfig(t, servercfg.ScopeShared, "fail", pidFail)

		nextCat, report, err := SyncAll(ctx, cfg, nil, "", dir, fastPoolOpts())
		require.NoError(t, err)
		assert.Equal(t, 1, report.Failed)
		require.Len(t, report.Servers, 3)

		byName := make(map[string]ServerSyncReport, len(report.Servers))
		for _, sr := range report.Servers {
			byName[sr.Server] = sr
		}
		assert.Equal(t, SyncStatusOK, byName["docs"].Status)
		assert.Equal(t, 2, byName["docs"].ResourceCount)
		assert.Equal(t, 2, byName["docs"].ResourceTemplateCount)
		assert.Equal(t, 2, byName["docs"].PromptCount)

		assert.Equal(t, SyncStatusOK, byName["empty"].Status)
		assert.Equal(t, 0, byName["empty"].ResourceCount)
		assert.Equal(t, 0, byName["empty"].ResourceTemplateCount)
		assert.Equal(t, 0, byName["empty"].PromptCount)

		assert.Equal(t, SyncStatusError, byName["broken"].Status)
		assert.Equal(t, 0, byName["broken"].ResourceCount)
		assert.Equal(t, 0, byName["broken"].ResourceTemplateCount)
		assert.Equal(t, 0, byName["broken"].PromptCount)

		assert.True(t, nextCat.Servers["docs"].CapabilitiesKnown)
		assert.Len(t, nextCat.Servers["docs"].Resources, 2)
		assert.Len(t, nextCat.Servers["docs"].ResourceTemplates, 2)
		assert.Len(t, nextCat.Servers["docs"].Prompts, 2)
		assert.True(t, nextCat.Servers["empty"].CapabilitiesKnown)
		assert.Empty(t, nextCat.Servers["empty"].Resources)
		assert.False(t, nextCat.Servers["broken"].CapabilitiesKnown)
		assert.Empty(t, nextCat.Servers["broken"].Resources)
		assert.Empty(t, nextCat.Servers["broken"].ResourceTemplates)
		assert.Empty(t, nextCat.Servers["broken"].Prompts)

		for _, pf := range []string{pidFull, pidEmpty, pidFail} {
			assertPIDExited(t, pf)
		}
	})

	t.Run("negative auth-required and failed sync record zero primitives and preserve error redaction", func(t *testing.T) {
		dir := t.TempDir()
		tests := []struct {
			name        string
			serverName  string
			srvCfg      servercfg.ServerConfig
			opts        pool.Options
			wantStatus  string
			wantAuthReq bool
			wantExclude []string
		}{
			{
				name:       "missing bearer env var with secret query string",
				serverName: "bearer_unauth",
				srvCfg: servercfg.ServerConfig{
					Transport: servercfg.TransportHTTP,
					URL:       "https://example.com/mcp?api_key=supersecret",
					Auth:      servercfg.AuthBearer,
					AuthEnv:   "MISSING_SYNC_PRIMITIVE_TOK",
				},
				opts: func() pool.Options {
					o := fastPoolOpts()
					o.EnvLookup = func(string) (string, bool) { return "", false }
					return o
				}(),
				wantStatus:  SyncStatusAuthRequired,
				wantAuthReq: true,
				wantExclude: []string{"supersecret", "api_key"},
			},
			{
				name:       "missing oauth token with secret query string",
				serverName: "oauth_unauth",
				srvCfg: servercfg.ServerConfig{
					Transport: servercfg.TransportHTTP,
					URL:       "https://example.com/mcp?token=topsecret",
					Auth:      servercfg.AuthOAuth,
				},
				opts: func() pool.Options {
					o := fastPoolOpts()
					o.TokenStore = auth.NewFileStore(filepath.Join(dir, "tokens.json"))
					return o
				}(),
				wantStatus:  SyncStatusAuthRequired,
				wantAuthReq: true,
				wantExclude: []string{"topsecret", "token="},
			},
			{
				name:       "failing stdio server",
				serverName: "broken_stdio",
				srvCfg:     mockServerConfig(t, servercfg.ScopeShared, "fail", ""),
				opts:       fastPoolOpts(),
				wantStatus: SyncStatusError,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				entry, report := SyncServer(ctx, tc.serverName, tc.srvCfg, servercfg.DefaultPolicy(), nil, dir, tc.opts)
				assert.Equal(t, tc.wantStatus, report.Status)
				assert.Equal(t, tc.wantAuthReq, entry.AuthRequired)
				assert.False(t, entry.CapabilitiesKnown)
				assert.Equal(t, ServerCapabilitiesSummary{}, entry.Capabilities)
				assert.Equal(t, 0, report.ToolCount)
				assert.Equal(t, 0, report.ResourceCount)
				assert.Equal(t, 0, report.ResourceTemplateCount)
				assert.Equal(t, 0, report.PromptCount)
				assert.Empty(t, entry.Tools)
				assert.Empty(t, entry.Resources)
				assert.Empty(t, entry.ResourceTemplates)
				assert.Empty(t, entry.Prompts)
				assert.NotEmpty(t, report.Error)
				assert.Equal(t, report.Error, entry.LastError)
				for _, secret := range tc.wantExclude {
					assert.NotContains(t, report.Error, secret)
					assert.NotContains(t, entry.LastError, secret)
				}
			})
		}
	})
}
