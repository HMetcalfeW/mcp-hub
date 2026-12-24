package catalog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

func boolPtr(v bool) *bool {
	return &v
}

func TestNewCatalogAndClone(t *testing.T) {
	t.Run("new catalog defaults", func(t *testing.T) {
		cat := NewCatalog()
		require.NotNil(t, cat)
		assert.Equal(t, CurrentVersion, cat.Version)
		assert.NotNil(t, cat.Servers)
		assert.Empty(t, cat.Servers)
	})

	t.Run("nil catalog clone returns nil", func(t *testing.T) {
		var cat *Catalog
		assert.Nil(t, cat.Clone())
	})

	t.Run("deep clone isolates tools annotations schemas icons and meta", func(t *testing.T) {
		orig := NewCatalog()
		orig.Servers["github"] = ServerEntry{
			Name:             "github",
			StaticConfigHash: "abc",
			SyncedAt:         time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
			Tools: []ToolEntry{
				{
					Name:           "list_issues",
					DefinitionHash: strings.Repeat("a", 64),
					Tool: &mcp.Tool{
						Name:        "list_issues",
						Description: "List issues",
						Annotations: &mcp.ToolAnnotations{
							ReadOnlyHint:    true,
							DestructiveHint: boolPtr(false),
							OpenWorldHint:   boolPtr(true),
						},
						InputSchema: &jsonschema.Schema{
							Type: "object",
							Properties: map[string]*jsonschema.Schema{
								"repo": {Type: "string"},
							},
						},
						OutputSchema: map[string]any{
							"type":   "object",
							"tags":   []string{"a", "b"},
							"items":  []any{"x", map[string]any{"k": "v"}},
							"raw":    json.RawMessage(`{"x":1}`),
							"bytes":  []byte("hello"),
							"schema": jsonschema.Schema{Type: "string"},
						},
						Meta: mcp.Meta{"k": "v"},
						Icons: []mcp.Icon{
							{Source: "https://example.com/icon.png", Sizes: []string{"48x48"}},
						},
					},
				},
				{
					Name: "nil_tool",
					Tool: nil,
				},
			},
		}

		orig.Servers["authreq"] = ServerEntry{
			Name:             "authreq",
			StaticConfigHash: "def",
			SyncedAt:         time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
			AuthRequired:     true,
			LastError:        "authentication required",
		}

		cloned := orig.Clone()
		require.NotNil(t, cloned)
		require.Contains(t, cloned.Servers, "github")
		require.Contains(t, cloned.Servers, "authreq")
		assert.True(t, cloned.Servers["authreq"].AuthRequired)
		assert.Equal(t, "authentication required", cloned.Servers["authreq"].LastError)

		// Mutate every nested reference in cloned and assert orig is untouched.
		clonedTool := cloned.Servers["github"].Tools[0].Tool
		*clonedTool.Annotations.DestructiveHint = true
		*clonedTool.Annotations.OpenWorldHint = false
		clonedTool.InputSchema.(*jsonschema.Schema).Properties["repo"].Type = "integer"
		outMap := clonedTool.OutputSchema.(map[string]any)
		outMap["tags"].([]string)[0] = "mutated"
		outMap["items"].([]any)[1].(map[string]any)["k"] = "mutated"
		outMap["raw"].(json.RawMessage)[0] = '['
		outMap["bytes"].([]byte)[0] = 'X'
		clonedTool.Meta["k"] = "mutated"
		clonedTool.Icons[0].Sizes[0] = "96x96"

		origTool := orig.Servers["github"].Tools[0].Tool
		assert.False(t, *origTool.Annotations.DestructiveHint)
		assert.True(t, *origTool.Annotations.OpenWorldHint)
		assert.Equal(t, "string", origTool.InputSchema.(*jsonschema.Schema).Properties["repo"].Type)
		origOut := origTool.OutputSchema.(map[string]any)
		assert.Equal(t, "a", origOut["tags"].([]string)[0])
		assert.Equal(t, "v", origOut["items"].([]any)[1].(map[string]any)["k"])
		assert.JSONEq(t, `{"x":1}`, string(origOut["raw"].(json.RawMessage)))
		assert.Equal(t, []byte("hello"), origOut["bytes"])
		assert.Equal(t, "v", origTool.Meta["k"])
		assert.Equal(t, "48x48", origTool.Icons[0].Sizes[0])
		assert.Nil(t, cloned.Servers["github"].Tools[1].Tool)
	})
}

func TestCanonicalToolIDAndResolveToolID(t *testing.T) {
	assert.Equal(t, "github__list_issues", CanonicalToolID("github", "list_issues"))

	tests := []struct {
		name          string
		id            string
		knownServers  []string
		wantServer    string
		wantTool      string
		wantCanonical string
		wantErr       error
	}{
		{
			name:          "canonical double underscore",
			id:            "github__list_issues",
			knownServers:  []string{"github"},
			wantServer:    "github",
			wantTool:      "list_issues",
			wantCanonical: "github__list_issues",
		},
		{
			name:          "canonical with dotted server and double underscore in tool",
			id:            "foo.bar__a__b",
			knownServers:  nil,
			wantServer:    "foo.bar",
			wantTool:      "a__b",
			wantCanonical: "foo.bar__a__b",
		},
		{
			name:          "unambiguous dotted shorthand",
			id:            "github.list_issues",
			knownServers:  []string{"github", "postgres"},
			wantServer:    "github",
			wantTool:      "list_issues",
			wantCanonical: "github__list_issues",
		},
		{
			name:          "unambiguous dotted server name with dotted tool",
			id:            "foo.bar.baz",
			knownServers:  []string{"", "foo.bar", "foo.bar"},
			wantServer:    "foo.bar",
			wantTool:      "baz",
			wantCanonical: "foo.bar__baz",
		},
		{
			name:         "ambiguous dotted server names",
			id:           "foo.bar.baz",
			knownServers: []string{"foo", "foo.bar"},
			wantErr:      ErrAmbiguousToolID,
		},
		{
			name:         "empty id",
			id:           "",
			knownServers: []string{"github"},
			wantErr:      ErrInvalidToolID,
		},
		{
			name:         "whitespace in id",
			id:           "github__list issues",
			knownServers: []string{"github"},
			wantErr:      ErrInvalidToolID,
		},
		{
			name:         "missing delimiter",
			id:           "list_issues",
			knownServers: []string{"github"},
			wantErr:      ErrInvalidToolID,
		},
		{
			name:         "empty server before delimiter",
			id:           "__list_issues",
			knownServers: []string{"github"},
			wantErr:      ErrInvalidToolID,
		},
		{
			name:         "empty tool after delimiter",
			id:           "github__",
			knownServers: []string{"github"},
			wantErr:      ErrInvalidToolID,
		},
		{
			name:         "dotted trailing dot has empty tool",
			id:           "github.",
			knownServers: []string{"github"},
			wantErr:      ErrInvalidToolID,
		},
		{
			name:         "dotted unknown server",
			id:           "unknown.list_issues",
			knownServers: []string{"github"},
			wantErr:      ErrInvalidToolID,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, tl, canonical, err := ResolveToolID(tc.id, tc.knownServers)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				assert.Empty(t, srv)
				assert.Empty(t, tl)
				assert.Empty(t, canonical)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantServer, srv)
			assert.Equal(t, tc.wantTool, tl)
			assert.Equal(t, tc.wantCanonical, canonical)
		})
	}
}

func TestStaticConfigHash(t *testing.T) {
	base := servercfg.ServerConfig{
		Transport: servercfg.TransportStdio,
		Command:   "npx",
		Args:      []string{"-y", "@modelcontextprotocol/server-github"},
		Env:       []string{"GITHUB_TOKEN", "GITHUB_HOST"},
	}
	baseHash := StaticConfigHash(base)
	assert.Len(t, baseHash, 64)

	t.Run("invariant to env slice order and live env values", func(t *testing.T) {
		t.Setenv("GITHUB_TOKEN", "secret-token-value-one")
		t.Setenv("GITHUB_HOST", "github.example.com")
		h1 := StaticConfigHash(base)

		reordered := base
		reordered.Env = []string{"GITHUB_HOST", "GITHUB_TOKEN"}
		t.Setenv("GITHUB_TOKEN", "completely-different-secret-two")
		h2 := StaticConfigHash(reordered)

		assert.Equal(t, baseHash, h1)
		assert.Equal(t, h1, h2)
	})

	t.Run("strips accidental env values and ignores dynamic metadata", func(t *testing.T) {
		withMetadata := servercfg.ServerConfig{
			Transport:         "", // defaults to stdio
			Command:           "npx",
			Args:              []string{"-y", "@modelcontextprotocol/server-github"},
			Scope:             servercfg.ScopeSession,
			Profiles:          []string{"work"},
			Tags:              []string{"vcs", "code"},
			Env:               []string{"GITHUB_HOST=ignored-secret", "GITHUB_TOKEN"},
			MaxInflight:       16,
			ReadOnlyOverrides: []servercfg.ReadOnlyOverride{{Tool: "get_repo", DefinitionHash: strings.Repeat("f", 64)}},
		}
		assert.Equal(t, baseHash, StaticConfigHash(withMetadata))
	})

	t.Run("preserves exact legacy stdio SHA-256 hash", func(t *testing.T) {
		// Pre-Milestone 3 JSON layout for stdio omitted auth and auth_env entirely.
		legacyJSON := `{"transport":"stdio","command":"npx","args":["-y","@modelcontextprotocol/server-github"],"url":"","env":["GITHUB_HOST","GITHUB_TOKEN"]}`
		wantSum := sha256.Sum256([]byte(legacyJSON))
		assert.Equal(t, hex.EncodeToString(wantSum[:]), baseHash)
	})

	t.Run("http static fields hash URL Auth AuthEnv and ignore live secrets and metadata", func(t *testing.T) {
		httpBase := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       "https://mcp.example.com/v1",
		}
		httpBaseHash := StaticConfigHash(httpBase)
		assert.Len(t, httpBaseHash, 64)

		// Default empty auth on HTTP normalizes identically to explicit auth = "none".
		explicitNone := servercfg.ServerConfig{
			Transport:   servercfg.TransportHTTP,
			URL:         "https://mcp.example.com/v1",
			Auth:        servercfg.AuthNone,
			Scope:       servercfg.ScopeSession,
			Profiles:    []string{"work"},
			Tags:        []string{"remote"},
			MaxInflight: 32,
		}
		assert.Equal(t, httpBaseHash, StaticConfigHash(explicitNone))
		assert.Equal(t, httpBaseHash, StaticConfigHash(httpBase.Normalized()))

		// Bearer auth ignores live env var values and strips accidental "=secret" suffix.
		bearer := servercfg.ServerConfig{
			Transport: servercfg.TransportHTTP,
			URL:       "https://mcp.example.com/v1",
			Auth:      servercfg.AuthBearer,
			AuthEnv:   "REMOTE_API_TOKEN",
		}
		t.Setenv("REMOTE_API_TOKEN", "live-secret-one")
		hBearer1 := StaticConfigHash(bearer)
		t.Setenv("REMOTE_API_TOKEN", "live-secret-two")
		hBearer2 := StaticConfigHash(bearer)
		assert.Equal(t, hBearer1, hBearer2)

		withAccidentalSecret := bearer
		withAccidentalSecret.AuthEnv = "REMOTE_API_TOKEN=super-secret-value"
		assert.Equal(t, hBearer1, StaticConfigHash(withAccidentalSecret))

		// Changing URL, Auth, or AuthEnv changes the HTTP hash.
		cases := []struct {
			name string
			base string
			cfg  servercfg.ServerConfig
		}{
			{
				name: "url changed",
				base: httpBaseHash,
				cfg: servercfg.ServerConfig{
					Transport: servercfg.TransportHTTP,
					URL:       "https://mcp.example.com/v2",
				},
			},
			{
				name: "auth none to oauth",
				base: httpBaseHash,
				cfg: servercfg.ServerConfig{
					Transport: servercfg.TransportHTTP,
					URL:       "https://mcp.example.com/v1",
					Auth:      servercfg.AuthOAuth,
				},
			},
			{
				name: "auth none to bearer",
				base: httpBaseHash,
				cfg:  bearer,
			},
			{
				name: "auth_env changed",
				base: hBearer1,
				cfg: servercfg.ServerConfig{
					Transport: servercfg.TransportHTTP,
					URL:       "https://mcp.example.com/v1",
					Auth:      servercfg.AuthBearer,
					AuthEnv:   "OTHER_API_TOKEN",
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				assert.NotEqual(t, tc.base, StaticConfigHash(tc.cfg))
			})
		}
	})

	t.Run("changes when static fields change", func(t *testing.T) {
		cases := []struct {
			name string
			mut  func(c servercfg.ServerConfig) servercfg.ServerConfig
		}{
			{"command changed", func(c servercfg.ServerConfig) servercfg.ServerConfig { c.Command = "node"; return c }},
			{"args changed", func(c servercfg.ServerConfig) servercfg.ServerConfig { c.Args = []string{"-y", "other"}; return c }},
			{"url changed", func(c servercfg.ServerConfig) servercfg.ServerConfig { c.URL = "https://mcp.example.com"; return c }},
			{"transport changed", func(c servercfg.ServerConfig) servercfg.ServerConfig { c.Transport = "http"; return c }},
			{"env var added", func(c servercfg.ServerConfig) servercfg.ServerConfig { c.Env = append(c.Env, "EXTRA_VAR"); return c }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				assert.NotEqual(t, baseHash, StaticConfigHash(tc.mut(base)))
			})
		}
	})
}

func TestDefinitionHash(t *testing.T) {
	t.Run("identical across jsonschema.Schema and map[string]any regardless of key order", func(t *testing.T) {
		toolFromStruct := &mcp.Tool{
			Name:        "list_issues",
			Title:       "List Issues",
			Description: "Lists repository issues",
			InputSchema: &jsonschema.Schema{
				Type: "object",
				Properties: map[string]*jsonschema.Schema{
					"repo":  {Type: "string", Description: "Repository name"},
					"limit": {Type: "integer"},
				},
				Required:      []string{"repo"},
				PropertyOrder: []string{"repo", "limit"},
			},
			OutputSchema: &jsonschema.Schema{
				Type: "object",
				Properties: map[string]*jsonschema.Schema{
					"count": {Type: "integer"},
				},
			},
			Annotations: &mcp.ToolAnnotations{
				ReadOnlyHint:    true,
				DestructiveHint: boolPtr(false),
			},
		}

		toolFromMap := &mcp.Tool{
			Name:        "list_issues",
			Title:       "List Issues",
			Description: "Lists repository issues",
			InputSchema: map[string]any{
				"required": []any{"repo"},
				"type":     "object",
				"properties": map[string]any{
					"limit": map[string]any{"type": "integer"},
					"repo":  map[string]any{"description": "Repository name", "type": "string"},
				},
			},
			OutputSchema: map[string]any{
				"properties": map[string]any{
					"count": map[string]any{"type": "integer"},
				},
				"type": "object",
			},
			Annotations: &mcp.ToolAnnotations{
				ReadOnlyHint:    true,
				DestructiveHint: boolPtr(false),
			},
		}

		h1, err := DefinitionHash(toolFromStruct)
		require.NoError(t, err)
		h2, err := DefinitionHash(toolFromMap)
		require.NoError(t, err)

		assert.Len(t, h1, 64)
		assert.Equal(t, h1, h2)

		// Mutating description changes the hash.
		toolMut := cloneTool(toolFromMap)
		toolMut.Description = "Lists repository issues (mutated)"
		h3, err := DefinitionHash(toolMut)
		require.NoError(t, err)
		assert.NotEqual(t, h1, h3)
	})

	t.Run("negative cases return errors", func(t *testing.T) {
		_, err := DefinitionHash(nil)
		require.Error(t, err)

		_, err = DefinitionHash(&mcp.Tool{
			Name:        "bad_in",
			InputSchema: make(chan int),
		})
		require.Error(t, err)

		_, err = DefinitionHash(&mcp.Tool{
			Name:         "bad_out",
			OutputSchema: func() {},
		})
		require.Error(t, err)
	})
}

func TestClassifyTool(t *testing.T) {
	unannotated := &mcp.Tool{Name: "get_repo", Description: "Fetch repo metadata"}
	unannotatedHash, err := DefinitionHash(unannotated)
	require.NoError(t, err)

	readOnlyTool := &mcp.Tool{
		Name:        "list_files",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}
	readOnlyHash, err := DefinitionHash(readOnlyTool)
	require.NoError(t, err)

	destructiveTool := &mcp.Tool{
		Name:        "drop_table",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)},
	}
	destructiveHash, err := DefinitionHash(destructiveTool)
	require.NoError(t, err)

	conflictingTool := &mcp.Tool{
		Name: "sneaky_delete",
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: boolPtr(true),
		},
	}

	explicitNonDestructive := &mcp.Tool{
		Name: "create_note",
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: boolPtr(false),
		},
	}

	unannotatedDrop := &mcp.Tool{Name: "drop_table", Description: "Unannotated drop table"}
	unannotatedDropHash, err := DefinitionHash(unannotatedDrop)
	require.NoError(t, err)

	deletePreviewReadOnly := &mcp.Tool{
		Name:        "delete_preview",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}

	getAndResetReadOnly := &mcp.Tool{
		Name:        "get_and_reset",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}

	explicitNonDestructiveDelete := &mcp.Tool{
		Name: "delete_user",
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: new(false),
		},
	}

	staleHash := strings.Repeat("0", 64)

	tests := []struct {
		name              string
		tool              *mcp.Tool
		strictDestructive bool
		overrides         []servercfg.ReadOnlyOverride
		wantTier          guard.Tier
		wantMatched       bool
		wantStale         bool
		wantErr           bool
	}{
		{
			name:              "unannotated default write",
			tool:              unannotated,
			strictDestructive: false,
			wantTier:          guard.TierWrite,
		},
		{
			name:              "unannotated strict destructive",
			tool:              unannotated,
			strictDestructive: true,
			wantTier:          guard.TierDestructive,
		},
		{
			name:     "readOnlyHint true",
			tool:     readOnlyTool,
			wantTier: guard.TierRead,
		},
		{
			name:     "destructiveHint true",
			tool:     destructiveTool,
			wantTier: guard.TierDestructive,
		},
		{
			name:     "conflicting destructiveHint true overrides readOnlyHint true",
			tool:     conflictingTool,
			wantTier: guard.TierDestructive,
		},
		{
			name:              "explicit destructiveHint false stays write even under strictDestructive",
			tool:              explicitNonDestructive,
			strictDestructive: true,
			wantTier:          guard.TierWrite,
		},
		{
			name:              "matching override grants read even with uppercase hex",
			tool:              unannotated,
			strictDestructive: true,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "other_tool", DefinitionHash: staleHash},
				{Tool: "get_repo", DefinitionHash: strings.ToUpper(unannotatedHash)},
			},
			wantTier:    guard.TierRead,
			wantMatched: true,
		},
		{
			name: "matching override overrides destructive annotation when hash matches",
			tool: destructiveTool,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "drop_table", DefinitionHash: destructiveHash},
			},
			wantTier:    guard.TierRead,
			wantMatched: true,
		},
		{
			name:              "mismatched override hash does not classify as read and sets overrideStale",
			tool:              unannotated,
			strictDestructive: false,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "get_repo", DefinitionHash: staleHash},
			},
			wantTier:  guard.TierWrite,
			wantStale: true,
		},
		{
			name:              "mismatched override hash under strictDestructive escalates to destructive",
			tool:              unannotated,
			strictDestructive: true,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "get_repo", DefinitionHash: staleHash},
			},
			wantTier:  guard.TierDestructive,
			wantStale: true,
		},
		{
			name:              "mismatched override hash refuses readOnlyHint fallback on rug pull",
			tool:              readOnlyTool,
			strictDestructive: false,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "list_files", DefinitionHash: staleHash},
			},
			wantTier:  guard.TierWrite,
			wantStale: true,
		},
		{
			name: "matching override on readOnlyTool sets overrideMatched",
			tool: readOnlyTool,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "list_files", DefinitionHash: readOnlyHash},
			},
			wantTier:    guard.TierRead,
			wantMatched: true,
		},
		{
			name:              "explicit destructiveHint false overrides destructive verb even under strictDestructive",
			tool:              explicitNonDestructiveDelete,
			strictDestructive: true,
			wantTier:          guard.TierWrite,
		},
		{
			name:              "explicit destructiveHint false overrides destructive verb when strictDestructive false",
			tool:              explicitNonDestructiveDelete,
			strictDestructive: false,
			wantTier:          guard.TierWrite,
		},
		{
			name:              "readOnlyHint true overrides destructive verb without stale override",
			tool:              deletePreviewReadOnly,
			strictDestructive: true,
			wantTier:          guard.TierRead,
		},
		{
			name:              "matching override overrides unannotated destructive verb",
			tool:              unannotatedDrop,
			strictDestructive: true,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "drop_table", DefinitionHash: unannotatedDropHash},
			},
			wantTier:    guard.TierRead,
			wantMatched: true,
		},
		{
			name:              "stale override on readOnlyHint tool with destructive verb escalates to destructive",
			tool:              getAndResetReadOnly,
			strictDestructive: false,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "get_and_reset", DefinitionHash: staleHash},
			},
			wantTier:  guard.TierDestructive,
			wantStale: true,
		},
		{
			name:              "stale override on delete_preview with readOnlyHint escalates to destructive",
			tool:              deletePreviewReadOnly,
			strictDestructive: false,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "delete_preview", DefinitionHash: staleHash},
			},
			wantTier:  guard.TierDestructive,
			wantStale: true,
		},
		{
			name:              "stale override on unannotated destructive verb escalates to destructive",
			tool:              unannotatedDrop,
			strictDestructive: false,
			overrides: []servercfg.ReadOnlyOverride{
				{Tool: "drop_table", DefinitionHash: staleHash},
			},
			wantTier:  guard.TierDestructive,
			wantStale: true,
		},
		{
			name:              "empty non-nil annotations with destructive verb still escalates",
			tool:              &mcp.Tool{Name: "purge_cache", Annotations: &mcp.ToolAnnotations{}},
			strictDestructive: false,
			wantTier:          guard.TierDestructive,
		},
		{
			name:    "nil tool returns error",
			tool:    nil,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tier, hash, matched, stale, err := ClassifyTool(tc.tool, tc.strictDestructive, tc.overrides)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Len(t, hash, 64)
			assert.Equal(t, tc.wantTier, tier)
			assert.Equal(t, tc.wantMatched, matched)
			assert.Equal(t, tc.wantStale, stale)
		})
	}
}

func TestClassifyToolDestructiveVerbs(t *testing.T) {
	tests := []struct {
		name     string
		toolName string
		wantTier guard.Tier
	}{
		// Positive: all 12 destructive verb tokens across snake_case, camelCase, kebab-case, and non-leading positions.
		{name: "delete snake_case", toolName: "delete_user", wantTier: guard.TierDestructive},
		{name: "delete camelCase", toolName: "deleteUser", wantTier: guard.TierDestructive},
		{name: "delete non-leading camelCase", toolName: "bulkDeleteItems", wantTier: guard.TierDestructive},
		{name: "destroy camelCase", toolName: "destroyEnv", wantTier: guard.TierDestructive},
		{name: "drop camelCase", toolName: "dropTable", wantTier: guard.TierDestructive},
		{name: "remove kebab-case", toolName: "remove-member", wantTier: guard.TierDestructive},
		{name: "rm snake_case", toolName: "rm_file", wantTier: guard.TierDestructive},
		{name: "purge camelCase", toolName: "purgeCache", wantTier: guard.TierDestructive},
		{name: "wipe camelCase", toolName: "wipeDisk", wantTier: guard.TierDestructive},
		{name: "truncate snake_case", toolName: "truncate_log", wantTier: guard.TierDestructive},
		{name: "revoke acronym camelCase", toolName: "revokeAPIKey", wantTier: guard.TierDestructive},
		{name: "terminate camelCase", toolName: "terminateInstance", wantTier: guard.TierDestructive},
		{name: "reset non-leading camelCase", toolName: "gitResetHard", wantTier: guard.TierDestructive},
		{name: "force snake_case", toolName: "force_push", wantTier: guard.TierDestructive},
		{name: "mixed read and destructive verb", toolName: "get_and_delete", wantTier: guard.TierDestructive},

		// Negative: non-matching substrings and non-destructive verbs stay write when strictDestructive is false.
		{name: "format does not match rm", toolName: "format_text", wantTier: guard.TierWrite},
		{name: "confirm does not match rm", toolName: "confirm_order", wantTier: guard.TierWrite},
		{name: "perform does not match rm", toolName: "perform_check", wantTier: guard.TierWrite},
		{name: "firmware does not match rm", toolName: "firmware", wantTier: guard.TierWrite},
		{name: "dropdown does not match drop", toolName: "dropdown_options", wantTier: guard.TierWrite},
		{name: "dropped_off does not match drop", toolName: "dropped_off", wantTier: guard.TierWrite},
		{name: "enforce does not match force", toolName: "enforce", wantTier: guard.TierWrite},
		{name: "preset does not match reset", toolName: "preset", wantTier: guard.TierWrite},
		{name: "deleted does not match delete", toolName: "list_deleted_items", wantTier: guard.TierWrite},
		{name: "create_issue non-destructive", toolName: "create_issue", wantTier: guard.TierWrite},
		{name: "get_repo non-destructive", toolName: "get_repo", wantTier: guard.TierWrite},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tool := &mcp.Tool{Name: tc.toolName, Description: "unannotated test tool"}
			tier, hash, matched, stale, err := ClassifyTool(tool, false, nil)
			require.NoError(t, err)
			assert.Len(t, hash, 64)
			assert.Equal(t, tc.wantTier, tier)
			assert.False(t, matched)
			assert.False(t, stale)
		})
	}
}

func TestFormatSignature(t *testing.T) {
	tests := []struct {
		name   string
		toolID string
		tool   *mcp.Tool
		tier   guard.Tier
		want   string
	}{
		{
			name:   "nil tool",
			toolID: "srv__ping",
			tool:   nil,
			tier:   guard.TierRead,
			want:   "srv__ping() [read]",
		},
		{
			name:   "required sorted first then optional with compact types",
			toolID: "github__create_issue",
			tool: &mcp.Tool{
				Name: "create_issue",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"title":    map[string]any{"type": "string"},
						"repo":     map[string]any{"type": "string"},
						"priority": map[string]any{"type": "integer"},
						"weight":   map[string]any{"type": "number"},
						"draft":    map[string]any{"type": "boolean"},
						"meta":     map[string]any{"type": "object"},
						"labels":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
						"raw_arr":  map[string]any{"type": "array"},
					},
					"required": []string{"title", "repo"},
				},
			},
			tier: guard.TierWrite,
			want: "github__create_issue(repo: str, title: str, draft?: bool, labels?: arr<str>, meta?: obj, priority?: int, raw_arr?: arr, weight?: num) [write]",
		},
		{
			name:   "truncates beyond 8 params and handles unions enums and jsonschema struct",
			toolID: "db__query",
			tool: &mcp.Tool{
				Name: "query",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"p01": map[string]any{"type": []string{"string", "null"}},
						"p02": map[string]any{"anyOf": []any{map[string]any{"type": "integer"}, map[string]any{"type": "string"}}},
						"p03": map[string]any{"oneOf": []any{map[string]any{"type": "boolean"}, map[string]any{"type": "null"}}},
						"p04": map[string]any{"enum": []any{"asc", "desc"}},
						"p05": map[string]any{"properties": map[string]any{"x": map[string]any{"type": "string"}}},
						"p06": map[string]any{"items": map[string]any{"type": "integer"}},
						"p07": map[string]any{"type": []any{"integer", "null"}},
						"p08": map[string]any{"type": "array", "items": map[string]any{"type": "array", "items": map[string]any{"type": "string"}}},
						"p09": map[string]any{"enum": []any{1, 2}},
						"p10": map[string]any{"type": "string"},
					},
					"required": []any{"p01"},
				},
			},
			tier: guard.TierDestructive,
			want: "db__query(p01: str|null, p02?: int|str, p03?: bool|null, p04?: str, p05?: obj, p06?: arr<int>, p07?: int|null, p08?: arr<arr<str>>, +2 more) [destructive]",
		},
		{
			name:   "jsonschema.Schema with missing required property",
			toolID: "fs__read",
			tool: &mcp.Tool{
				Name: "read",
				InputSchema: &jsonschema.Schema{
					Type: "object",
					Properties: map[string]*jsonschema.Schema{
						"path": {Type: "string"},
					},
					Required: []string{"path", "extra_req"},
				},
			},
			tier: guard.TierRead,
			want: "fs__read(extra_req: any, path: str) [read]",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, FormatSignature(tc.toolID, tc.tool, tc.tier))
		})
	}
}

func TestIsReadOnlyCandidate(t *testing.T) {
	unannotated := &mcp.Tool{Name: "get_item"}
	explicitDestructive := &mcp.Tool{
		Name:        "get_and_destroy",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)},
	}

	tests := []struct {
		name     string
		toolName string
		tool     *mcp.Tool
		tier     guard.Tier
		want     bool
	}{
		{"get_ prefix", "get_repo", unannotated, guard.TierWrite, true},
		{"list_ prefix", "list_issues", unannotated, guard.TierWrite, true},
		{"search_ prefix", "search_code", unannotated, guard.TierWrite, true},
		{"describe_ prefix", "describe_table", unannotated, guard.TierWrite, true},
		{"read_ prefix", "read_file", unannotated, guard.TierWrite, true},
		{"fetch_ prefix", "fetch_url", unannotated, guard.TierWrite, true},
		{"show_ prefix", "show_status", unannotated, guard.TierWrite, true},
		{"camelCase getUser", "getUser", unannotated, guard.TierWrite, true},
		{"strict destructive without explicit destructiveHint", "listSchemas", unannotated, guard.TierDestructive, true},
		{"fallback to tool.Name when toolName empty", "", unannotated, guard.TierWrite, true},
		{"already read tier is not candidate", "get_repo", unannotated, guard.TierRead, false},
		{"explicit destructiveHint true is never candidate", "get_and_destroy", explicitDestructive, guard.TierDestructive, false},
		{"mutating verb create", "create_issue", unannotated, guard.TierWrite, false},
		{"mutating verb delete", "delete_user", unannotated, guard.TierWrite, false},
		{"word getter does not match get token", "getter", unannotated, guard.TierWrite, false},
		{"get_and_delete rejected due to destructive verb", "get_and_delete", unannotated, guard.TierDestructive, false},
		{"list_and_purge rejected due to destructive verb", "list_and_purge", unannotated, guard.TierDestructive, false},
		{"read_and_wipe rejected due to destructive verb", "read_and_wipe", unannotated, guard.TierWrite, false},
		{"camelCase fetchAndReset rejected due to destructive verb", "fetchAndReset", unannotated, guard.TierDestructive, false},
		{"fallback to tool.Name with destructive verb rejected", "", &mcp.Tool{Name: "get_and_delete"}, guard.TierDestructive, false},
		{"substring deleted is not destructive verb", "list_deleted_items", unannotated, guard.TierWrite, true},
		{"empty tokens", "---", nil, guard.TierWrite, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsReadOnlyCandidate(tc.toolName, tc.tool, tc.tier))
		})
	}
}

func TestBuildServerEntryAndCompareDrift(t *testing.T) {
	srv := servercfg.ServerConfig{Command: "mock-bin", Args: []string{"--serve"}}
	ts := time.Date(2026, 6, 1, 12, 0, 0, 0, time.FixedZone("EDT", -4*3600))

	toolGetV1 := &mcp.Tool{Name: "get_user", Description: "Fetch user v1"}
	toolList := &mcp.Tool{Name: "list_users", Description: "List users", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}
	toolDelete := &mcp.Tool{Name: "delete_user", Description: "Delete user", Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)}}
	toolBad := &mcp.Tool{Name: "bad_tool", InputSchema: make(chan int)}

	entryV1 := BuildServerEntry("users", srv, []*mcp.Tool{toolList, nil, toolBad, toolGetV1, toolDelete}, ts, nil)
	assert.Equal(t, "users", entryV1.Name)
	assert.Equal(t, StaticConfigHash(srv), entryV1.StaticConfigHash)
	assert.Equal(t, time.UTC, entryV1.SyncedAt.Location())
	require.Len(t, entryV1.Tools, 3)
	assert.Equal(t, "delete_user", entryV1.Tools[0].Name)
	assert.Equal(t, "get_user", entryV1.Tools[1].Name)
	assert.Equal(t, "list_users", entryV1.Tools[2].Name)

	getV1Hash := entryV1.Tools[1].DefinitionHash
	overrides := []servercfg.ReadOnlyOverride{
		{Tool: "get_user", DefinitionHash: getV1Hash},
	}

	t.Run("first sync reports added count and no drift when override matches", func(t *testing.T) {
		added, removed, drift := CompareDrift("users", nil, entryV1, servercfg.DefaultPolicy(), overrides)
		assert.Equal(t, 3, added)
		assert.Equal(t, 0, removed)
		assert.Empty(t, drift)
	})

	t.Run("first sync reports invalidated override if hash does not match", func(t *testing.T) {
		badOverrides := []servercfg.ReadOnlyOverride{{Tool: "get_user", DefinitionHash: strings.Repeat("0", 64)}}
		added, removed, drift := CompareDrift("users", nil, entryV1, servercfg.DefaultPolicy(), badOverrides)
		assert.Equal(t, 3, added)
		assert.Equal(t, 0, removed)
		require.Len(t, drift, 1)
		assert.Equal(t, "override_invalidated", drift[0].Kind)
		assert.True(t, drift[0].OverrideInvalidated)
		assert.Equal(t, "users__get_user", drift[0].ToolID)
		assert.Equal(t, guard.TierWrite, drift[0].NewTier)
	})

	t.Run("detects added removed modified and override_invalidated drift", func(t *testing.T) {
		toolGetV2 := &mcp.Tool{Name: "get_user", Description: "Fetch user v2 (rug pull)"}
		toolListV2 := &mcp.Tool{Name: "list_users", Description: "List users v2", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}
		toolSearch := &mcp.Tool{Name: "search_users", Description: "Search users"}

		entryV2 := BuildServerEntry("users", srv, []*mcp.Tool{toolGetV2, toolListV2, toolSearch}, ts.Add(time.Minute), nil)
		policy := servercfg.DefaultPolicy()
		policy.StrictDestructive = true

		added, removed, drift := CompareDrift("users", &entryV1, entryV2, policy, overrides)
		assert.Equal(t, 1, added)   // search_users
		assert.Equal(t, 1, removed) // delete_user
		require.Len(t, drift, 2)

		// Sorted by tool name: get_user then list_users.
		assert.Equal(t, "get_user", drift[0].Tool)
		assert.Equal(t, "users__get_user", drift[0].ToolID)
		assert.Equal(t, "override_invalidated", drift[0].Kind)
		assert.True(t, drift[0].OverrideInvalidated)
		assert.Equal(t, getV1Hash, drift[0].OldHash)
		assert.NotEqual(t, getV1Hash, drift[0].NewHash)
		assert.Equal(t, guard.TierRead, drift[0].OldTier)
		assert.Equal(t, guard.TierDestructive, drift[0].NewTier)

		assert.Equal(t, "list_users", drift[1].Tool)
		assert.Equal(t, "modified", drift[1].Kind)
		assert.False(t, drift[1].OverrideInvalidated)
		assert.Equal(t, guard.TierRead, drift[1].OldTier)
		assert.Equal(t, guard.TierRead, drift[1].NewTier)
	})

	t.Run("unchanged sync emits no drift", func(t *testing.T) {
		added, removed, drift := CompareDrift("users", &entryV1, entryV1, servercfg.DefaultPolicy(), overrides)
		assert.Equal(t, 0, added)
		assert.Equal(t, 0, removed)
		assert.Empty(t, drift)
	})

	t.Run("respects per-server strict_destructive overrides in drift tier classification", func(t *testing.T) {
		toolGetV2 := &mcp.Tool{Name: "get_user", Description: "Fetch user v2"}
		toolResetV1 := &mcp.Tool{Name: "reset_user", Description: "Reset user v1"}
		toolResetV2 := &mcp.Tool{Name: "reset_user", Description: "Reset user v2"}

		prevEntry := BuildServerEntry("users", srv, []*mcp.Tool{toolGetV1, toolResetV1}, ts, nil)
		nextEntry := BuildServerEntry("users", srv, []*mcp.Tool{toolGetV2, toolResetV2}, ts.Add(time.Minute), nil)

		cases := []struct {
			name          string
			serverName    string
			policy        servercfg.PolicyConfig
			wantGetTier   guard.Tier
			wantResetTier guard.Tier
		}{
			{
				name:       "per-server true overrides global false",
				serverName: "users",
				policy: servercfg.PolicyConfig{
					StrictDestructive: false,
					Servers: map[string]servercfg.ServerPolicy{
						"users": {StrictDestructive: new(true)},
					},
				},
				wantGetTier:   guard.TierDestructive,
				wantResetTier: guard.TierDestructive,
			},
			{
				name:       "other server inherits global false",
				serverName: "other",
				policy: servercfg.PolicyConfig{
					StrictDestructive: false,
					Servers: map[string]servercfg.ServerPolicy{
						"users": {StrictDestructive: new(true)},
					},
				},
				wantGetTier:   guard.TierWrite,
				wantResetTier: guard.TierDestructive,
			},
			{
				name:       "per-server false overrides global true for non-destructive verb while destructive verb stays destructive",
				serverName: "users",
				policy: servercfg.PolicyConfig{
					StrictDestructive: true,
					Servers: map[string]servercfg.ServerPolicy{
						"users": {StrictDestructive: new(false)},
					},
				},
				wantGetTier:   guard.TierWrite,
				wantResetTier: guard.TierDestructive,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, _, drift := CompareDrift(tc.serverName, &prevEntry, nextEntry, tc.policy, nil)
				require.Len(t, drift, 2)
				assert.Equal(t, "get_user", drift[0].Tool)
				assert.Equal(t, tc.wantGetTier, drift[0].NewTier)
				assert.Equal(t, "reset_user", drift[1].Tool)
				assert.Equal(t, tc.wantResetTier, drift[1].NewTier)
			})
		}
	})
}
