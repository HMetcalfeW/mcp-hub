package catalog

import (
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
)

func TestTokenize(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  []string
	}{
		{name: "snake_case", input: "list_pull_requests", want: []string{"list", "pull", "requests"}},
		{name: "kebab-case", input: "create-issue-comment", want: []string{"create", "issue", "comment"}},
		{name: "camelCase", input: "getUserID", want: []string{"get", "user", "id"}},
		{name: "acronym middle", input: "parseHTMLDoc", want: []string{"parse", "html", "doc"}},
		{name: "acronym prefix", input: "HTMLParser", want: []string{"html", "parser"}},
		{name: "path and dots", input: "foo/bar.baz", want: []string{"foo", "bar", "baz"}},
		{name: "canonical tool id", input: "github__list_issues", want: []string{"github", "list", "issues"}},
		{name: "digits with camelCase", input: "s3Bucket oauth2Token sha256", want: []string{"s3", "bucket", "oauth2", "token", "sha256"}},
		{name: "no Porter stemming", input: "running issues repositories postgres kubernetes", want: []string{"running", "issues", "repositories", "postgres", "kubernetes"}},
		{name: "empty and punctuation only", input: "  ___---...///  ", want: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, Tokenize(tc.input))
		})
	}
}

func TestServerIndexStatus(t *testing.T) {
	srv := config.ServerConfig{Command: "mock-bin", Args: []string{"v1"}}
	srvChanged := config.ServerConfig{Command: "mock-bin", Args: []string{"v2"}}
	now := time.Now().UTC()

	indexedCat := NewCatalog()
	indexedCat.Servers["github"] = BuildServerEntry("github", srv, []*mcp.Tool{{Name: "list_issues"}}, now)
	indexedCat.Servers["broken"] = ServerEntry{
		Name:             "broken",
		StaticConfigHash: StaticConfigHash(srv),
		SyncedAt:         now,
		LastError:        "connection failed",
	}

	tests := []struct {
		name       string
		cat        *Catalog
		server     string
		srvCfg     config.ServerConfig
		wantStatus string
		wantEntry  bool
	}{
		{"nil catalog", nil, "github", srv, "unindexed", false},
		{"missing server", indexedCat, "postgres", srv, "unindexed", false},
		{"indexed server", indexedCat, "github", srv, "indexed", true},
		{"error server", indexedCat, "broken", srv, "error", true},
		{"config drifted indexed server becomes unindexed", indexedCat, "github", srvChanged, "unindexed", true},
		{"config drifted error server becomes unindexed", indexedCat, "broken", srvChanged, "unindexed", true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			status, entry := ServerIndexStatus(tc.cat, tc.server, tc.srvCfg)
			assert.Equal(t, tc.wantStatus, status)
			if tc.wantEntry {
				assert.NotNil(t, entry)
			} else {
				assert.Nil(t, entry)
			}
		})
	}
}

func buildSearchFixture(t *testing.T) (*Catalog, *config.Config) {
	t.Helper()
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	cfg := config.Default()

	ghSrv := config.ServerConfig{Command: "gh-mcp", Tags: []string{"vcs", "git"}}
	pgSrv := config.ServerConfig{Command: "pg-mcp", Tags: []string{"database", "sql"}}
	workSrv := config.ServerConfig{Command: "jira-mcp", Profiles: []string{"work"}, Tags: []string{"tickets"}}
	unindexedSrv := config.ServerConfig{Command: "redis-mcp", Tags: []string{"cache"}}
	errSrv := config.ServerConfig{Command: "broken-mcp"}

	cfg.Servers["github"] = ghSrv
	cfg.Servers["postgres"] = pgSrv
	cfg.Servers["jira"] = workSrv
	cfg.Servers["redis"] = unindexedSrv
	cfg.Servers["broken"] = errSrv

	cat := NewCatalog()
	cat.Servers["github"] = BuildServerEntry("github", ghSrv, []*mcp.Tool{
		{
			Name:        "list_issues",
			Title:       "List GitHub Issues",
			Description: "List issues in a GitHub repository.\nSupports pagination and state filters.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"repo":  map[string]any{"type": "string"},
					"state": map[string]any{"type": "string"},
				},
				"required": []string{"repo"},
			},
			OutputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"items": map[string]any{"type": "array"},
				},
			},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "create_pull_request",
			Description: "Open a new pull request from a branch.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"repo":       map[string]any{"type": "string"},
					"issue_link": map[string]any{"type": "string"},
				},
				"required": []string{"repo"},
			},
			Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(false)},
		},
		{
			Name:        "getUserID",
			Description: "Resolve username to numeric user identifier.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"username": map[string]any{"type": "string"},
				},
				"required": []string{"username"},
			},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
	}, now)

	cat.Servers["postgres"] = BuildServerEntry("postgres", pgSrv, []*mcp.Tool{
		{
			Name:        "run_query",
			Description: "Execute a SQL query and mention issues in a long description " + strings.Repeat("🚀details ", 20),
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"sql": map[string]any{"type": "string"},
				},
				"required": []string{"sql"},
			},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
		{
			Name:        "drop_table",
			Description: "Drop a database table permanently.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"table": map[string]any{"type": "string"},
				},
				"required": []string{"table"},
			},
			Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)},
		},
	}, now)

	cat.Servers["jira"] = BuildServerEntry("jira", workSrv, []*mcp.Tool{
		{
			Name:        "list_tickets",
			Description: "List sprint tickets in Jira.",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
	}, now)

	cat.Servers["broken"] = ServerEntry{
		Name:             "broken",
		StaticConfigHash: StaticConfigHash(errSrv),
		SyncedAt:         now,
		LastError:        "dial stdio failed",
	}

	return cat, cfg
}

func TestSearch(t *testing.T) {
	cat, cfg := buildSearchFixture(t)

	t.Run("server wildcard lists profile-active servers with status", func(t *testing.T) {
		resp := Search(cat, cfg, "", SearchRequest{Server: "*"})
		assert.Empty(t, resp.Matches)
		assert.Empty(t, resp.Tools)
		require.Len(t, resp.Servers, 4) // jira excluded from default profile

		assert.Equal(t, ServerSummary{Name: "broken", Status: "error", LastError: "dial stdio failed"}, resp.Servers[0])
		assert.Equal(t, ServerSummary{Name: "github", Status: "indexed", ToolCount: 3, Tags: []string{"vcs", "git"}}, resp.Servers[1])
		assert.Equal(t, ServerSummary{Name: "postgres", Status: "indexed", ToolCount: 2, Tags: []string{"database", "sql"}}, resp.Servers[2])
		assert.Equal(t, ServerSummary{Name: "redis", Status: "unindexed", Tags: []string{"cache"}}, resp.Servers[3])

		workResp := Search(cat, cfg, "work", SearchRequest{Server: "*"})
		require.Len(t, workResp.Servers, 5)
		assert.Equal(t, "jira", workResp.Servers[2].Name)
		assert.Equal(t, "indexed", workResp.Servers[2].Status)
	})

	t.Run("query ranks tool name above params and description and handles camelCase", func(t *testing.T) {
		resp := Search(cat, cfg, "", SearchRequest{Query: "issues"})
		require.NotEmpty(t, resp.Matches)
		assert.Equal(t, "github__list_issues", resp.Matches[0].ID)
		assert.Equal(t, guard.TierRead, resp.Matches[0].Tier)
		assert.Equal(t, "github__list_issues(repo: str, state?: str) [read]", resp.Matches[0].Signature)
		assert.NotContains(t, resp.Matches[0].Summary, "\n")

		// Verify long multibyte UTF-8 description summary is truncated cleanly on a rune boundary.
		pgResp := Search(cat, cfg, "", SearchRequest{Query: "sql sql", Limit: 2})
		require.NotEmpty(t, pgResp.Matches)
		assert.Equal(t, "postgres__run_query", pgResp.Matches[0].ID)
		assert.LessOrEqual(t, len(pgResp.Matches[0].Summary), maxSummaryBytes)
		assert.True(t, strings.HasSuffix(pgResp.Matches[0].Summary, "..."))
		assert.True(t, utf8.ValidString(pgResp.Matches[0].Summary))

		// CamelCase query tokens match getUserID.
		camelResp := Search(cat, cfg, "", SearchRequest{Query: "user id"})
		require.NotEmpty(t, camelResp.Matches)
		assert.Equal(t, "github__getUserID", camelResp.Matches[0].ID)

		// Exact canonical ID gets top rank.
		exactResp := Search(cat, cfg, "", SearchRequest{Query: "postgres__drop_table"})
		require.NotEmpty(t, exactResp.Matches)
		assert.Equal(t, "postgres__drop_table", exactResp.Matches[0].ID)

		// Exact tool name boost.
		exactToolResp := Search(cat, cfg, "", SearchRequest{Query: "drop_table"})
		require.NotEmpty(t, exactToolResp.Matches)
		assert.Equal(t, "postgres__drop_table", exactToolResp.Matches[0].ID)

		// Server tag match ("vcs").
		tagResp := Search(cat, cfg, "", SearchRequest{Query: "vcs"})
		require.Len(t, tagResp.Matches, 3)
		for _, m := range tagResp.Matches {
			assert.Equal(t, "github", m.Server)
		}

		// Param name match ("issue_link").
		paramResp := Search(cat, cfg, "", SearchRequest{Query: "issue link"})
		require.NotEmpty(t, paramResp.Matches)
		assert.Equal(t, "github__create_pull_request", paramResp.Matches[0].ID)
	})

	t.Run("server filter scopes search and browse", func(t *testing.T) {
		resp := Search(cat, cfg, "", SearchRequest{Server: "postgres"})
		assert.Equal(t, 2, resp.TotalMatches)
		require.Len(t, resp.Matches, 2)
		assert.Equal(t, "postgres__drop_table", resp.Matches[0].ID)
		assert.Equal(t, "postgres__run_query", resp.Matches[1].ID)

		// Out-of-profile server returns empty matches.
		excluded := Search(cat, cfg, "", SearchRequest{Server: "jira"})
		assert.Empty(t, excluded.Matches)
		assert.Equal(t, 0, excluded.TotalMatches)
	})

	t.Run("ids expansion resolves canonical and unambiguous dotted ids and reports missing or out-of-profile", func(t *testing.T) {
		resp := Search(cat, cfg, "", SearchRequest{
			IDs: []string{
				"github__list_issues",
				"github.list_issues", // duplicate of canonical -> deduplicated
				"postgres.drop_table",
				"jira__list_tickets", // out of default profile -> NotFound
				"redis__get",         // unindexed -> NotFound
				"broken__ping",       // error -> NotFound
				"github__no_such",    // missing tool -> NotFound
				"bad_format",         // invalid id -> NotFound
			},
		})
		assert.Empty(t, resp.Matches)
		require.Len(t, resp.Tools, 2)

		assert.Equal(t, "github__list_issues", resp.Tools[0].ID)
		assert.Equal(t, guard.TierRead, resp.Tools[0].Tier)
		assert.NotNil(t, resp.Tools[0].InputSchema)
		assert.NotNil(t, resp.Tools[0].OutputSchema)
		require.NotNil(t, resp.Tools[0].Annotations)
		assert.True(t, resp.Tools[0].Annotations.ReadOnlyHint)
		assert.Len(t, resp.Tools[0].DefinitionHash, 64)

		assert.Equal(t, "postgres__drop_table", resp.Tools[1].ID)
		assert.Equal(t, guard.TierDestructive, resp.Tools[1].Tier)

		assert.Equal(t, []string{
			"jira__list_tickets",
			"redis__get",
			"broken__ping",
			"github__no_such",
			"bad_format",
		}, resp.NotFound)

		// With work profile, jira__list_tickets resolves cleanly.
		workResp := Search(cat, cfg, "work", SearchRequest{IDs: []string{"jira.list_tickets"}})
		require.Len(t, workResp.Tools, 1)
		assert.Equal(t, "jira__list_tickets", workResp.Tools[0].ID)
		assert.Empty(t, workResp.NotFound)
	})

	t.Run("limit defaults to 6 and caps at 50", func(t *testing.T) {
		bigCfg := config.Default()
		srv := config.ServerConfig{Command: "big-mcp"}
		bigCfg.Servers["big"] = srv
		tools := make([]*mcp.Tool, 60)
		for i := range tools {
			tools[i] = &mcp.Tool{
				Name:        "tool_" + strconv.Itoa(100+i),
				Description: "common tool",
			}
		}
		bigCat := NewCatalog()
		bigCat.Servers["big"] = BuildServerEntry("big", srv, tools, time.Now().UTC())

		defaultResp := Search(bigCat, bigCfg, "", SearchRequest{})
		assert.Equal(t, 60, defaultResp.TotalMatches)
		assert.Len(t, defaultResp.Matches, 6)

		cappedResp := Search(bigCat, bigCfg, "", SearchRequest{Query: "common", Limit: 100})
		assert.Equal(t, 60, cappedResp.TotalMatches)
		assert.Len(t, cappedResp.Matches, 50)
	})

	t.Run("nil config and empty punctuation query are safe", func(t *testing.T) {
		assert.Equal(t, SearchResponse{}, Search(cat, nil, "", SearchRequest{Query: "issues"}))

		punctResp := Search(cat, cfg, "", SearchRequest{Query: "___---"})
		assert.Empty(t, punctResp.Matches)
		assert.Equal(t, 0, punctResp.TotalMatches)
	})
}

func TestFormatManifest(t *testing.T) {
	cat, cfg := buildSearchFixture(t)

	t.Run("default profile sorted compact one-liner with [N] [unindexed] [error]", func(t *testing.T) {
		manifest := FormatManifest(cat, cfg, "")
		assert.Equal(t, "Servers: broken[error], github[3], postgres[2], redis[unindexed]", manifest)
		assert.NotContains(t, manifest, "\n")
	})

	t.Run("named profile includes matching profile servers", func(t *testing.T) {
		manifest := FormatManifest(cat, cfg, "work")
		assert.Equal(t, "Servers: broken[error], github[3], jira[1], postgres[2], redis[unindexed]", manifest)
	})

	t.Run("zero tools indexed server renders [0] and nil or empty config renders (none)", func(t *testing.T) {
		emptySrv := config.ServerConfig{Command: "empty-mcp"}
		c := config.Default()
		c.Servers["empty"] = emptySrv
		ec := NewCatalog()
		ec.Servers["empty"] = BuildServerEntry("empty", emptySrv, nil, time.Now().UTC())

		assert.Equal(t, "Servers: empty[0]", FormatManifest(ec, c, ""))
		assert.Equal(t, "Servers: (none)", FormatManifest(ec, config.Default(), ""))
		assert.Equal(t, "Servers: (none)", FormatManifest(ec, nil, ""))
	})
}
