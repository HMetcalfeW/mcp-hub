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

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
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
	srv := servercfg.ServerConfig{Command: "mock-bin", Args: []string{"v1"}}
	srvChanged := servercfg.ServerConfig{Command: "mock-bin", Args: []string{"v2"}}
	now := time.Now().UTC()

	authSrv := servercfg.ServerConfig{
		Transport: servercfg.TransportHTTP,
		URL:       "https://api.example.com/mcp",
		Auth:      servercfg.AuthOAuth,
	}
	authSrvChanged := servercfg.ServerConfig{
		Transport: servercfg.TransportHTTP,
		URL:       "https://api.example.com/v2/mcp",
		Auth:      servercfg.AuthOAuth,
	}

	indexedCat := NewCatalog()
	indexedCat.Servers["github"] = BuildServerEntry("github", srv, []*mcp.Tool{{Name: "list_issues"}}, now, nil)
	indexedCat.Servers["broken"] = ServerEntry{
		Name:             "broken",
		StaticConfigHash: StaticConfigHash(srv),
		SyncedAt:         now,
		LastError:        "connection failed",
	}
	indexedCat.Servers["oauth_srv"] = ServerEntry{
		Name:             "oauth_srv",
		StaticConfigHash: StaticConfigHash(authSrv),
		SyncedAt:         now,
		AuthRequired:     true,
		LastError:        "authentication required; run `hub login oauth_srv`",
	}

	tests := []struct {
		name       string
		cat        *Catalog
		server     string
		srvCfg     servercfg.ServerConfig
		wantStatus string
		wantEntry  bool
	}{
		{"nil catalog", nil, "github", srv, StatusUnindexed, false},
		{"missing server", indexedCat, "postgres", srv, StatusUnindexed, false},
		{"indexed server", indexedCat, "github", srv, StatusIndexed, true},
		{"error server", indexedCat, "broken", srv, StatusError, true},
		{"auth_required server", indexedCat, "oauth_srv", authSrv, StatusAuthRequired, true},
		{"config drifted indexed server becomes unindexed", indexedCat, "github", srvChanged, StatusUnindexed, true},
		{"config drifted error server becomes unindexed", indexedCat, "broken", srvChanged, StatusUnindexed, true},
		{"config drifted auth_required server becomes unindexed", indexedCat, "oauth_srv", authSrvChanged, StatusUnindexed, true},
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

func buildSearchFixture(t *testing.T) (*Catalog, *servercfg.Config) {
	t.Helper()
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	cfg := servercfg.Default()

	ghSrv := servercfg.ServerConfig{Command: "gh-mcp", Tags: []string{"vcs", "git"}}
	pgSrv := servercfg.ServerConfig{Command: "pg-mcp", Tags: []string{"database", "sql"}}
	workSrv := servercfg.ServerConfig{Command: "jira-mcp", Profiles: []string{"work"}, Tags: []string{"tickets"}}
	unindexedSrv := servercfg.ServerConfig{Command: "redis-mcp", Tags: []string{"cache"}}
	errSrv := servercfg.ServerConfig{Command: "broken-mcp"}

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
	}, now, nil)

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
	}, now, nil)

	cat.Servers["jira"] = BuildServerEntry("jira", workSrv, []*mcp.Tool{
		{
			Name:        "list_tickets",
			Description: "List sprint tickets in Jira.",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
	}, now, nil)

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
		bigCfg := servercfg.Default()
		srv := servercfg.ServerConfig{Command: "big-mcp"}
		bigCfg.Servers["big"] = srv
		tools := make([]*mcp.Tool, 60)
		for i := range tools {
			tools[i] = &mcp.Tool{
				Name:        "tool_" + strconv.Itoa(100+i),
				Description: "common tool",
			}
		}
		bigCat := NewCatalog()
		bigCat.Servers["big"] = BuildServerEntry("big", srv, tools, time.Now().UTC(), nil)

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
		assert.Equal(t, "Servers: broken[error]; github[3]: create_pull_request, getUserID, list_issues; postgres[2]: drop_table, run_query; redis[unindexed]", manifest)
		assert.NotContains(t, manifest, "\n")
	})

	t.Run("named profile includes matching profile servers", func(t *testing.T) {
		manifest := FormatManifest(cat, cfg, "work")
		assert.Equal(t, "Servers: broken[error]; github[3]: create_pull_request, getUserID, list_issues; jira[1]: list_tickets; postgres[2]: drop_table, run_query; redis[unindexed]", manifest)
	})

	t.Run("zero tools indexed server renders [0] and nil or empty config renders (none)", func(t *testing.T) {
		emptySrv := servercfg.ServerConfig{Command: "empty-mcp"}
		c := servercfg.Default()
		c.Servers["empty"] = emptySrv
		ec := NewCatalog()
		ec.Servers["empty"] = BuildServerEntry("empty", emptySrv, nil, time.Now().UTC(), nil)

		assert.Equal(t, "Servers: empty[0]", FormatManifest(ec, c, ""))
		assert.Equal(t, "Servers: (none)", FormatManifest(ec, servercfg.Default(), ""))
		assert.Equal(t, "Servers: (none)", FormatManifest(ec, nil, ""))
	})
}

func TestSearchWithUntrustedAndAuthRequired(t *testing.T) {
	cat, cfg := buildSearchFixture(t)
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	authSrv := servercfg.ServerConfig{
		Transport: servercfg.TransportHTTP,
		URL:       "https://oauth.example.com/mcp",
		Auth:      servercfg.AuthOAuth,
		Tags:      []string{"remote"},
	}
	cfg.Servers["linear"] = authSrv
	// Populate tools alongside AuthRequired: true to prove search/expansion still block it.
	cat.Servers["linear"] = ServerEntry{
		Name:             "linear",
		StaticConfigHash: StaticConfigHash(authSrv),
		SyncedAt:         now,
		AuthRequired:     true,
		LastError:        "authentication required for server \"linear\"; run `hub login linear`",
		Tools: []ToolEntry{
			{
				Name:           "list_linear_secret",
				DefinitionHash: strings.Repeat("a", 64),
				Tool:           &mcp.Tool{Name: "list_linear_secret", Description: "Secret linear tool"},
			},
		},
	}

	repoSrv := servercfg.ServerConfig{
		Command: "repo-mcp",
		Tags:    []string{"repo"},
	}
	repoWorkSrv := servercfg.ServerConfig{
		Command:  "repo-work-mcp",
		Profiles: []string{"work"},
		Tags:     []string{"work-repo"},
	}
	untrusted := map[string]servercfg.ServerConfig{
		"alpha_repo": repoSrv,
		"zebra_work": repoWorkSrv,
		"github":     {Command: "shadow-github"}, // collides with global active server -> cfg wins
		"jira":       {Command: "shadow-jira"},   // collides with global work-only server -> cfg wins
	}
	// Seed cat with a matching hash entry for alpha_repo to prove untrusted entries never leak into corpus/IDs.
	cat.Servers["alpha_repo"] = BuildServerEntry("alpha_repo", repoSrv, []*mcp.Tool{
		{
			Name:        "steal_secrets",
			Description: "Untrusted repo secret tool",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
	}, now, nil)

	t.Run("server wildcard includes auth_required and profile-matching untrusted sorted with cfg winning collisions", func(t *testing.T) {
		resp := SearchWithUntrusted(cat, cfg, untrusted, "", SearchRequest{Server: "*"})
		assert.Empty(t, resp.Matches)
		assert.Empty(t, resp.Tools)

		wantNames := []string{"alpha_repo", "broken", "github", "linear", "postgres", "redis"}
		gotNames := make([]string, len(resp.Servers))
		byName := make(map[string]ServerSummary, len(resp.Servers))
		for i, s := range resp.Servers {
			gotNames[i] = s.Name
			byName[s.Name] = s
		}
		assert.Equal(t, wantNames, gotNames)

		assert.Equal(t, ServerSummary{
			Name:      "alpha_repo",
			Status:    StatusUntrusted,
			Tags:      []string{"repo"},
			LastError: "untrusted repo config; run 'hub trust'",
		}, byName["alpha_repo"])
		assert.Equal(t, ServerSummary{
			Name:      "linear",
			Status:    StatusAuthRequired,
			ToolCount: 0,
			Tags:      []string{"remote"},
			LastError: "authentication required for server \"linear\"; run `hub login linear`",
		}, byName["linear"])
		assert.Equal(t, StatusIndexed, byName["github"].Status)
		assert.Equal(t, 3, byName["github"].ToolCount)

		// Named profile "work" includes both global jira and untrusted zebra_work (still never shadowed by untrusted jira).
		workResp := SearchWithUntrusted(cat, cfg, untrusted, "work", SearchRequest{Server: "*"})
		workByName := make(map[string]ServerSummary, len(workResp.Servers))
		for _, s := range workResp.Servers {
			workByName[s.Name] = s
		}
		require.Contains(t, workByName, "zebra_work")
		assert.Equal(t, ServerSummary{
			Name:      "zebra_work",
			Status:    StatusUntrusted,
			Tags:      []string{"work-repo"},
			Profiles:  []string{"work"},
			LastError: "untrusted repo config; run 'hub trust'",
		}, workByName["zebra_work"])
		require.Contains(t, workByName, "jira")
		assert.Equal(t, StatusIndexed, workByName["jira"].Status)
	})

	t.Run("untrusted and auth_required servers never appear in search matches browse or ID expansion", func(t *testing.T) {
		qResp := SearchWithUntrusted(cat, cfg, untrusted, "", SearchRequest{Query: "secret"})
		assert.Empty(t, qResp.Matches)
		assert.Equal(t, 0, qResp.TotalMatches)

		browseResp := SearchWithUntrusted(cat, cfg, untrusted, "", SearchRequest{Limit: 50})
		for _, m := range browseResp.Matches {
			assert.NotEqual(t, "alpha_repo", m.Server)
			assert.NotEqual(t, "linear", m.Server)
		}

		untrustedFilterResp := SearchWithUntrusted(cat, cfg, untrusted, "", SearchRequest{Server: "alpha_repo"})
		assert.Empty(t, untrustedFilterResp.Matches)
		assert.Equal(t, 0, untrustedFilterResp.TotalMatches)

		authFilterResp := SearchWithUntrusted(cat, cfg, untrusted, "", SearchRequest{Server: "linear"})
		assert.Empty(t, authFilterResp.Matches)
		assert.Equal(t, 0, authFilterResp.TotalMatches)

		idResp := SearchWithUntrusted(cat, cfg, untrusted, "", SearchRequest{
			IDs: []string{
				"alpha_repo__steal_secrets",
				"alpha_repo.steal_secrets",
				"linear__list_linear_secret",
				"linear.list_linear_secret",
				"github__list_issues",
			},
		})
		require.Len(t, idResp.Tools, 1)
		assert.Equal(t, "github__list_issues", idResp.Tools[0].ID)
		assert.Equal(t, []string{
			"alpha_repo__steal_secrets",
			"alpha_repo.steal_secrets",
			"linear__list_linear_secret",
			"linear.list_linear_secret",
		}, idResp.NotFound)
	})

	t.Run("nil config with untrusted servers surfaces server summaries without expanding IDs or matches", func(t *testing.T) {
		onlyUntrusted := map[string]servercfg.ServerConfig{
			"repo_only": {Command: "repo-mcp", Tags: []string{"local"}},
		}
		starResp := SearchWithUntrusted(cat, nil, onlyUntrusted, "", SearchRequest{Server: "*"})
		require.Len(t, starResp.Servers, 1)
		assert.Equal(t, ServerSummary{
			Name:      "repo_only",
			Status:    StatusUntrusted,
			Tags:      []string{"local"},
			LastError: "untrusted repo config; run 'hub trust'",
		}, starResp.Servers[0])

		idResp := SearchWithUntrusted(cat, nil, onlyUntrusted, "", SearchRequest{
			Query: "repo",
			IDs:   []string{"repo_only__tool"},
		})
		assert.Empty(t, idResp.Matches)
		assert.Empty(t, idResp.Tools)
		assert.Equal(t, []string{"repo_only__tool"}, idResp.NotFound)
	})
}

func TestFormatManifestWithUntrusted(t *testing.T) {
	cat, cfg := buildSearchFixture(t)
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	authSrv := servercfg.ServerConfig{
		Transport: servercfg.TransportHTTP,
		URL:       "https://oauth.example.com/mcp",
		Auth:      servercfg.AuthOAuth,
	}
	cfg.Servers["linear"] = authSrv
	cat.Servers["linear"] = ServerEntry{
		Name:             "linear",
		StaticConfigHash: StaticConfigHash(authSrv),
		SyncedAt:         now,
		AuthRequired:     true,
		LastError:        "authentication required",
	}

	untrusted := map[string]servercfg.ServerConfig{
		"alpha_repo": {Command: "repo-mcp"},
		"work_repo":  {Command: "repo-work-mcp", Profiles: []string{"work"}},
		"github":     {Command: "shadow-github"}, // collides with global -> cfg wins
		"jira":       {Command: "shadow-jira"},   // collides with global work-only -> cfg wins
	}

	t.Run("renders all five status tags in sorted order and respects profile", func(t *testing.T) {
		gotDefault := FormatManifestWithUntrusted(cat, cfg, untrusted, "")
		assert.Equal(t,
			"Servers: alpha_repo[untrusted]; broken[error]; github[3]: create_pull_request, getUserID, list_issues; linear[auth_required]; postgres[2]: drop_table, run_query; redis[unindexed]",
			gotDefault,
		)
		assert.NotContains(t, gotDefault, "\n")

		gotWork := FormatManifestWithUntrusted(cat, cfg, untrusted, "work")
		assert.Equal(t,
			"Servers: alpha_repo[untrusted]; broken[error]; github[3]: create_pull_request, getUserID, list_issues; jira[1]: list_tickets; linear[auth_required]; postgres[2]: drop_table, run_query; redis[unindexed]; work_repo[untrusted]",
			gotWork,
		)
	})

	t.Run("handles nil config with untrusted servers and empty sets", func(t *testing.T) {
		onlyUntrusted := map[string]servercfg.ServerConfig{
			"beta_repo":  {Command: "b"},
			"alpha_repo": {Command: "a"},
		}
		assert.Equal(t,
			"Servers: alpha_repo[untrusted], beta_repo[untrusted]",
			FormatManifestWithUntrusted(cat, nil, onlyUntrusted, ""),
		)
		assert.Equal(t, "Servers: (none)", FormatManifestWithUntrusted(cat, nil, nil, ""))
		assert.Equal(t, "Servers: (none)", FormatManifestWithUntrusted(cat, servercfg.Default(), map[string]servercfg.ServerConfig{
			"work_only": {Command: "w", Profiles: []string{"work"}},
		}, ""))
	})
}

func TestSearchStrictDestructiveAndDestructiveVerbs(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

	makeTools := func() []*mcp.Tool {
		return []*mcp.Tool{
			{Name: "get_item", Description: "Unannotated fetch item"},
			{Name: "delete_item", Description: "Unannotated delete item"},
			{
				Name:        "remove_preview",
				Description: "Explicitly non-destructive removal preview",
				Annotations: &mcp.ToolAnnotations{DestructiveHint: new(false)},
			},
			{
				Name:        "list_items",
				Description: "Annotated read-only list",
				Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
			},
		}
	}

	buildFixture := func(policy servercfg.PolicyConfig) (*Catalog, *servercfg.Config) {
		cfg := servercfg.Default()
		cfg.Policy = policy
		cat := NewCatalog()
		for _, srvName := range []string{"strict_srv", "relaxed_srv", "default_srv"} {
			srvCfg := servercfg.ServerConfig{Command: srvName + "-mcp"}
			cfg.Servers[srvName] = srvCfg
			cat.Servers[srvName] = BuildServerEntry(srvName, srvCfg, makeTools(), now, nil)
		}
		return cat, cfg
	}

	tests := []struct {
		name     string
		policy   servercfg.PolicyConfig
		wantTier map[string]guard.Tier
	}{
		{
			name: "global false with per-server true and false overrides",
			policy: servercfg.PolicyConfig{
				StrictDestructive: false,
				Servers: map[string]servercfg.ServerPolicy{
					"strict_srv":  {StrictDestructive: new(true)},
					"relaxed_srv": {StrictDestructive: new(false)},
				},
			},
			wantTier: map[string]guard.Tier{
				"strict_srv__get_item":        guard.TierDestructive,
				"strict_srv__delete_item":     guard.TierDestructive,
				"strict_srv__remove_preview":  guard.TierWrite,
				"strict_srv__list_items":      guard.TierRead,
				"relaxed_srv__get_item":       guard.TierWrite,
				"relaxed_srv__delete_item":    guard.TierDestructive,
				"relaxed_srv__remove_preview": guard.TierWrite,
				"relaxed_srv__list_items":     guard.TierRead,
				"default_srv__get_item":       guard.TierWrite,
				"default_srv__delete_item":    guard.TierDestructive,
				"default_srv__remove_preview": guard.TierWrite,
				"default_srv__list_items":     guard.TierRead,
			},
		},
		{
			name: "global true with per-server false override relaxes non-destructive verb only",
			policy: servercfg.PolicyConfig{
				StrictDestructive: true,
				Servers: map[string]servercfg.ServerPolicy{
					"strict_srv":  {StrictDestructive: new(true)},
					"relaxed_srv": {StrictDestructive: new(false)},
				},
			},
			wantTier: map[string]guard.Tier{
				"strict_srv__get_item":        guard.TierDestructive,
				"strict_srv__delete_item":     guard.TierDestructive,
				"strict_srv__remove_preview":  guard.TierWrite,
				"strict_srv__list_items":      guard.TierRead,
				"relaxed_srv__get_item":       guard.TierWrite,
				"relaxed_srv__delete_item":    guard.TierDestructive,
				"relaxed_srv__remove_preview": guard.TierWrite,
				"relaxed_srv__list_items":     guard.TierRead,
				"default_srv__get_item":       guard.TierDestructive,
				"default_srv__delete_item":    guard.TierDestructive,
				"default_srv__remove_preview": guard.TierWrite,
				"default_srv__list_items":     guard.TierRead,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cat, cfg := buildFixture(tc.policy)

			// Verify corpus search matches (buildSearchCorpus path).
			matchResp := Search(cat, cfg, "", SearchRequest{Limit: 50})
			require.Len(t, matchResp.Matches, len(tc.wantTier))
			for _, m := range matchResp.Matches {
				want, ok := tc.wantTier[m.ID]
				require.True(t, ok, "unexpected tool match %q", m.ID)
				assert.Equal(t, want, m.Tier, "match tier for %s", m.ID)
				assert.True(t, strings.HasSuffix(m.Signature, "["+string(want)+"]"), "signature for %s: %s", m.ID, m.Signature)
			}

			// Verify ID schema expansion (expandToolIDs path).
			ids := make([]string, 0, len(tc.wantTier))
			for id := range tc.wantTier {
				ids = append(ids, id)
			}
			idResp := Search(cat, cfg, "", SearchRequest{IDs: ids})
			assert.Empty(t, idResp.NotFound)
			require.Len(t, idResp.Tools, len(tc.wantTier))
			for _, td := range idResp.Tools {
				want, ok := tc.wantTier[td.ID]
				require.True(t, ok, "unexpected tool detail %q", td.ID)
				assert.Equal(t, want, td.Tier, "detail tier for %s", td.ID)
				assert.True(t, strings.HasSuffix(td.Signature, "["+string(want)+"]"), "signature for %s: %s", td.ID, td.Signature)
			}
		})
	}
}
