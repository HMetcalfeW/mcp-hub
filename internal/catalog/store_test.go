package catalog

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		assert.NotContains(t, entry.Name(), ".tmp-", "unexpected leftover temp file %q", entry.Name())
	}
}

func TestLoad(t *testing.T) {
	t.Run("missing file returns empty catalog", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "nested", "catalog.json")
		cat, err := Load(path)
		require.NoError(t, err)
		require.NotNil(t, cat)
		assert.Equal(t, CurrentVersion, cat.Version)
		assert.NotNil(t, cat.Servers)
		assert.Empty(t, cat.Servers)
	})

	t.Run("minimal JSON defaults version and servers map", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "catalog.json")
		require.NoError(t, os.WriteFile(path, []byte("{}\n"), 0o600))

		cat, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, CurrentVersion, cat.Version)
		assert.NotNil(t, cat.Servers)
		assert.Empty(t, cat.Servers)
	})

	t.Run("legacy v1 catalog without capability or primitive fields loads cleanly", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "catalog.json")
		legacy := `{
  "version": 1,
  "servers": {
    "github": {
      "name": "github",
      "static_config_hash": "` + strings.Repeat("a", 64) + `",
      "synced_at": "2026-07-01T08:30:00Z",
      "tools": [
        {
          "name": "list_issues",
          "definition_hash": "` + strings.Repeat("b", 64) + `",
          "tool": {
            "name": "list_issues",
            "description": "List issues",
            "inputSchema": {"type": "object"}
          }
        }
      ]
    }
  }
}`
		require.NoError(t, os.WriteFile(path, []byte(legacy), 0o600))

		cat, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, CurrentVersion, cat.Version)
		require.Contains(t, cat.Servers, "github")

		entry := cat.Servers["github"]
		assert.False(t, entry.CapabilitiesKnown)
		assert.Equal(t, ServerCapabilitiesSummary{}, entry.Capabilities)
		assert.Nil(t, entry.Resources)
		assert.Nil(t, entry.ResourceTemplates)
		assert.Nil(t, entry.Prompts)
		require.Len(t, entry.Tools, 1)
		assert.Equal(t, "list_issues", entry.Tools[0].Name)
	})

	negativeTests := []struct {
		name      string
		setupPath func(t *testing.T) string
		wantMsg   string
	}{
		{
			name: "empty path",
			setupPath: func(t *testing.T) string {
				t.Helper()
				return "   "
			},
			wantMsg: "required",
		},
		{
			name: "path is directory",
			setupPath: func(t *testing.T) string {
				t.Helper()
				return t.TempDir()
			},
			wantMsg: "read catalog",
		},
		{
			name: "corrupt JSON",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "catalog.json")
				require.NoError(t, os.WriteFile(p, []byte("{not valid json"), 0o600))
				return p
			},
			wantMsg: "parse catalog",
		},
		{
			name: "unsupported catalog version",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "catalog.json")
				require.NoError(t, os.WriteFile(p, []byte(`{"version": 99, "servers": {}}`), 0o600))
				return p
			},
			wantMsg: "unsupported catalog version",
		},
	}

	for _, tc := range negativeTests {
		t.Run(tc.name, func(t *testing.T) {
			cat, err := Load(tc.setupPath(t))
			require.Error(t, err)
			assert.Nil(t, cat)
			assert.Contains(t, err.Error(), tc.wantMsg)
		})
	}
}

func TestSaveAndRoundTrip(t *testing.T) {
	t.Run("atomic 0600 file inside 0700 dir with sorted tools and no temp files", func(t *testing.T) {
		cacheDir := filepath.Join(t.TempDir(), "mcp-hub-cache")
		path := filepath.Join(cacheDir, "catalog.json")

		srv := servercfg.ServerConfig{Command: "mock-bin", Args: []string{"--serve"}}
		toolB := &mcp.Tool{
			Name:        "z_tool",
			Description: "Second tool",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id": map[string]any{"type": "string"},
				},
				"required": []any{"id"},
			},
			OutputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"ok": map[string]any{"type": "boolean"},
				},
			},
			Annotations: &mcp.ToolAnnotations{
				ReadOnlyHint:    true,
				DestructiveHint: boolPtr(false),
			},
		}
		toolA := &mcp.Tool{Name: "a_tool", Description: "First tool"}
		entry := BuildServerEntry("github", srv, []*mcp.Tool{toolB, toolA}, time.Date(2026, 7, 1, 8, 30, 0, 0, time.UTC), nil)

		cat := NewCatalog()
		cat.Servers["github"] = entry
		cat.Servers["broken"] = ServerEntry{
			Name:             "broken",
			StaticConfigHash: strings.Repeat("b", 64),
			SyncedAt:         time.Date(2026, 7, 1, 8, 30, 0, 0, time.UTC),
			LastError:        "exec: binary not found",
		}

		require.NoError(t, Save(path, cat))

		dirInfo, err := os.Stat(cacheDir)
		require.NoError(t, err)
		testutil.AssertMode(t, 0o700, dirInfo)

		fileInfo, err := os.Stat(path)
		require.NoError(t, err)
		testutil.AssertMode(t, 0o600, fileInfo)

		lockInfo, err := os.Stat(path + ".lock")
		require.NoError(t, err)
		testutil.AssertMode(t, 0o600, lockInfo)

		assertNoTempFiles(t, cacheDir)

		loaded, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, CurrentVersion, loaded.Version)
		require.Contains(t, loaded.Servers, "github")
		require.Contains(t, loaded.Servers, "broken")
		assert.Equal(t, "exec: binary not found", loaded.Servers["broken"].LastError)

		ghTools := loaded.Servers["github"].Tools
		require.Len(t, ghTools, 2)
		assert.Equal(t, "a_tool", ghTools[0].Name)
		assert.Equal(t, "z_tool", ghTools[1].Name)

		// Round-tripped DefinitionHash matches live calculation identically.
		rehashed, err := DefinitionHash(ghTools[1].Tool)
		require.NoError(t, err)
		assert.Equal(t, ghTools[1].DefinitionHash, rehashed)
	})

	t.Run("concurrent saves remain valid JSON without temp files", func(t *testing.T) {
		cacheDir := t.TempDir()
		path := filepath.Join(cacheDir, "catalog.json")

		const workers = 8
		var wg sync.WaitGroup
		errs := make([]error, workers)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				cat := NewCatalog()
				name := "srv-" + strconv.Itoa(idx)
				cat.Servers[name] = ServerEntry{
					Name:             name,
					StaticConfigHash: strings.Repeat("a", 64),
					SyncedAt:         time.Now().UTC(),
				}
				errs[idx] = Save(path, cat)
			}(i)
		}
		wg.Wait()

		for _, err := range errs {
			require.NoError(t, err)
		}
		loaded, err := Load(path)
		require.NoError(t, err)
		assert.Len(t, loaded.Servers, 1)
		assertNoTempFiles(t, cacheDir)
	})

	t.Run("negative save errors", func(t *testing.T) {
		require.Error(t, Save("   ", NewCatalog()))
		require.Error(t, Save(filepath.Join(t.TempDir(), "catalog.json"), nil))
		require.Error(t, Save(filepath.Join(t.TempDir(), "catalog.json"), &Catalog{Version: 42}))

		// Unmarshalable tool schema fails encoding cleanly before touching disk.
		badCat := NewCatalog()
		badCat.Servers["bad"] = ServerEntry{
			Name: "bad",
			Tools: []ToolEntry{
				{Name: "t", Tool: &mcp.Tool{Name: "t", InputSchema: make(chan int)}},
			},
		}
		badDir := t.TempDir()
		require.Error(t, Save(filepath.Join(badDir, "catalog.json"), badCat))
		assertNoTempFiles(t, badDir)

		// Target path is an existing directory -> rename fails and cleans up temp file.
		parentDir := t.TempDir()
		dirTarget := filepath.Join(parentDir, "catalog.json")
		require.NoError(t, os.MkdirAll(dirTarget, 0o700))
		require.Error(t, Save(dirTarget, NewCatalog()))
		assertNoTempFiles(t, parentDir)

		// Parent path is an existing regular file -> MkdirAll fails cleanly.
		blocker := filepath.Join(t.TempDir(), "file-not-dir")
		require.NoError(t, os.WriteFile(blocker, []byte("x"), 0o600))
		require.Error(t, Save(filepath.Join(blocker, "catalog.json"), NewCatalog()))
	})

	t.Run("round trips capabilities resources templates and prompts with deterministic sorting", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "catalog.json")

		resAnn := &mcp.Annotations{
			Audience:     []mcp.Role{"user", "assistant"},
			LastModified: "2026-07-01T12:00:00Z",
		}
		resAnn.SetPriority(0)
		tmplAnn := &mcp.Annotations{
			Audience: []mcp.Role{"user"},
			Priority: 0.5,
		}

		cat := NewCatalog()
		cat.Servers["docs"] = ServerEntry{
			Name:              "docs",
			StaticConfigHash:  strings.Repeat("c", 64),
			SyncedAt:          time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC),
			CapabilitiesKnown: true,
			Capabilities: ServerCapabilitiesSummary{
				Tools:              true,
				Resources:          true,
				ResourcesSubscribe: true,
				Prompts:            true,
				Completions:        true,
				Logging:            true,
			},
			Resources: []*mcp.Resource{
				nil,
				{
					URI:         "file:///z.md",
					Name:        "z",
					Title:       "Z Doc",
					Description: "Last file",
					MIMEType:    "text/markdown",
					Size:        42,
					Annotations: resAnn,
					Meta:        mcp.Meta{"k": "z"},
					Icons:       []mcp.Icon{{Source: "https://example.com/z.png", Sizes: []string{"48x48"}}},
				},
				{URI: "file:///a.md", Name: "b_name"},
				{URI: "file:///a.md", Name: "a_name"},
			},
			ResourceTemplates: []*mcp.ResourceTemplate{
				nil,
				{
					URITemplate: "file:///docs/{+path}",
					Name:        "docs_path",
					Title:       "Docs Path",
					Description: "Any doc path",
					MIMEType:    "text/markdown",
					Annotations: tmplAnn,
					Meta:        mcp.Meta{"tmpl": true},
					Icons:       []mcp.Icon{{Source: "https://example.com/t.png", Sizes: []string{"16x16"}}},
				},
				{URITemplate: "file:///a/{id}", Name: "z_tmpl"},
				{URITemplate: "file:///a/{id}", Name: "a_tmpl"},
			},
			Prompts: []*mcp.Prompt{
				nil,
				{
					Name:        "z_prompt",
					Title:       "Z Prompt",
					Description: "Second prompt",
					Arguments: []*mcp.PromptArgument{
						{Name: "second_arg", Title: "Second", Description: "Keep arg order", Required: true},
						{Name: "first_arg", Description: "Optional arg", Required: false},
					},
					Meta:  mcp.Meta{"prompt_k": "prompt_v"},
					Icons: []mcp.Icon{{Source: "https://example.com/p.png", Sizes: []string{"24x24"}}},
				},
				{Name: "a_prompt", Description: "First prompt"},
			},
		}
		cat.Servers["legacy"] = ServerEntry{
			Name:             "legacy",
			StaticConfigHash: strings.Repeat("d", 64),
			SyncedAt:         time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC),
		}

		require.NoError(t, Save(path, cat))

		// Original catalog slices must not have been mutated by normalizeForSave.
		assert.Len(t, cat.Servers["docs"].Resources, 4)
		assert.Nil(t, cat.Servers["docs"].Resources[0])
		assert.Len(t, cat.Servers["docs"].ResourceTemplates, 4)
		assert.Len(t, cat.Servers["docs"].Prompts, 3)

		// Zero Capabilities should be omitted from JSON via omitzero.
		rawBytes, err := os.ReadFile(path)
		require.NoError(t, err)
		var decodedRaw map[string]any
		require.NoError(t, json.Unmarshal(rawBytes, &decodedRaw))
		rawServers := decodedRaw["servers"].(map[string]any)
		legacyObj := rawServers["legacy"].(map[string]any)
		assert.NotContains(t, legacyObj, "capabilities")
		assert.NotContains(t, legacyObj, "capabilities_known")

		loaded, err := Load(path)
		require.NoError(t, err)
		docs := loaded.Servers["docs"]
		assert.True(t, docs.CapabilitiesKnown)
		assert.Equal(t, ServerCapabilitiesSummary{
			Tools:              true,
			Resources:          true,
			ResourcesSubscribe: true,
			Prompts:            true,
			Completions:        true,
			Logging:            true,
		}, docs.Capabilities)

		require.Len(t, docs.Resources, 3)
		assert.Equal(t, "file:///a.md", docs.Resources[0].URI)
		assert.Equal(t, "a_name", docs.Resources[0].Name)
		assert.Equal(t, "file:///a.md", docs.Resources[1].URI)
		assert.Equal(t, "b_name", docs.Resources[1].Name)
		assert.Equal(t, "file:///z.md", docs.Resources[2].URI)
		assert.Equal(t, int64(42), docs.Resources[2].Size)
		assert.Equal(t, "z", docs.Resources[2].Meta["k"])
		require.NotNil(t, docs.Resources[2].Annotations)
		assert.True(t, docs.Resources[2].Annotations.HasPriority())
		assert.InDelta(t, 0.0, docs.Resources[2].Annotations.Priority, 0)
		assert.Equal(t, []mcp.Role{"user", "assistant"}, docs.Resources[2].Annotations.Audience)
		assert.Equal(t, "2026-07-01T12:00:00Z", docs.Resources[2].Annotations.LastModified)
		require.Len(t, docs.Resources[2].Icons, 1)
		assert.Equal(t, []string{"48x48"}, docs.Resources[2].Icons[0].Sizes)

		require.Len(t, docs.ResourceTemplates, 3)
		assert.Equal(t, "file:///a/{id}", docs.ResourceTemplates[0].URITemplate)
		assert.Equal(t, "a_tmpl", docs.ResourceTemplates[0].Name)
		assert.Equal(t, "file:///a/{id}", docs.ResourceTemplates[1].URITemplate)
		assert.Equal(t, "z_tmpl", docs.ResourceTemplates[1].Name)
		assert.Equal(t, "file:///docs/{+path}", docs.ResourceTemplates[2].URITemplate)
		assert.Equal(t, true, docs.ResourceTemplates[2].Meta["tmpl"])
		require.NotNil(t, docs.ResourceTemplates[2].Annotations)
		assert.InDelta(t, 0.5, docs.ResourceTemplates[2].Annotations.Priority, 0)

		require.Len(t, docs.Prompts, 2)
		assert.Equal(t, "a_prompt", docs.Prompts[0].Name)
		assert.Equal(t, "z_prompt", docs.Prompts[1].Name)
		assert.Equal(t, "prompt_v", docs.Prompts[1].Meta["prompt_k"])
		require.Len(t, docs.Prompts[1].Arguments, 2)
		assert.Equal(t, "second_arg", docs.Prompts[1].Arguments[0].Name)
		assert.True(t, docs.Prompts[1].Arguments[0].Required)
		assert.Equal(t, "first_arg", docs.Prompts[1].Arguments[1].Name)
		assert.False(t, docs.Prompts[1].Arguments[1].Required)
	})

	t.Run("ServerSyncReport omits zero primitive counts and encodes non-zero counts", func(t *testing.T) {
		zeroBytes, err := json.Marshal(ServerSyncReport{Server: "s", Status: SyncStatusOK})
		require.NoError(t, err)
		assert.NotContains(t, string(zeroBytes), "resource_count")
		assert.NotContains(t, string(zeroBytes), "resource_template_count")
		assert.NotContains(t, string(zeroBytes), "prompt_count")

		full := ServerSyncReport{
			Server:                "s",
			Status:                SyncStatusOK,
			ToolCount:             3,
			ResourceCount:         4,
			ResourceTemplateCount: 2,
			PromptCount:           5,
		}
		fullBytes, err := json.Marshal(full)
		require.NoError(t, err)
		var decoded ServerSyncReport
		require.NoError(t, json.Unmarshal(fullBytes, &decoded))
		assert.Equal(t, full, decoded)
	})
}

func TestCloneServerEntry(t *testing.T) {
	resAnn := &mcp.Annotations{Audience: []mcp.Role{"user"}, LastModified: "2026-07-01T00:00:00Z"}
	resAnn.SetPriority(0)
	tmplAnn := &mcp.Annotations{Audience: []mcp.Role{"assistant"}, Priority: 0.7}

	orig := ServerEntry{
		Name:              "docs",
		StaticConfigHash:  strings.Repeat("a", 64),
		CapabilitiesKnown: true,
		Capabilities:      ServerCapabilitiesSummary{Resources: true, Prompts: true},
		Resources: []*mcp.Resource{
			{
				URI:         "file:///a.md",
				Name:        "a",
				Meta:        mcp.Meta{"k": "v"},
				Annotations: resAnn,
				Icons:       []mcp.Icon{{Source: "https://example.com/r.png", Sizes: []string{"16x16"}}},
			},
			nil,
		},
		ResourceTemplates: []*mcp.ResourceTemplate{
			{
				URITemplate: "file:///docs/{id}",
				Name:        "doc",
				Meta:        mcp.Meta{"tk": "tv"},
				Annotations: tmplAnn,
				Icons:       []mcp.Icon{{Source: "https://example.com/t.png", Sizes: []string{"32x32"}}},
			},
			nil,
		},
		Prompts: []*mcp.Prompt{
			{
				Name:      "summarize",
				Meta:      mcp.Meta{"pk": "pv"},
				Arguments: []*mcp.PromptArgument{{Name: "topic", Required: true}, nil},
				Icons:     []mcp.Icon{{Source: "https://example.com/p.png", Sizes: []string{"48x48"}}},
			},
			nil,
		},
	}

	cloned := orig.Clone()
	require.Len(t, cloned.Resources, 2)
	require.Len(t, cloned.ResourceTemplates, 2)
	require.Len(t, cloned.Prompts, 2)
	assert.Nil(t, cloned.Resources[1])
	assert.Nil(t, cloned.ResourceTemplates[1])
	assert.Nil(t, cloned.Prompts[1])
	assert.Nil(t, cloned.Prompts[0].Arguments[1])
	assert.True(t, cloned.Resources[0].Annotations.HasPriority())

	// Mutate every nested mutable field on the clone.
	cloned.Resources[0].URI = "file:///mutated.md"
	cloned.Resources[0].Meta["k"] = "mutated"
	cloned.Resources[0].Annotations.Audience[0] = "assistant"
	cloned.Resources[0].Icons[0].Sizes[0] = "99x99"

	cloned.ResourceTemplates[0].URITemplate = "file:///mutated/{id}"
	cloned.ResourceTemplates[0].Meta["tk"] = "mutated"
	cloned.ResourceTemplates[0].Annotations.Audience[0] = "user"
	cloned.ResourceTemplates[0].Icons[0].Sizes[0] = "99x99"

	cloned.Prompts[0].Name = "mutated"
	cloned.Prompts[0].Meta["pk"] = "mutated"
	cloned.Prompts[0].Arguments[0].Name = "mutated_arg"
	cloned.Prompts[0].Icons[0].Sizes[0] = "99x99"

	// Assert original is completely isolated.
	assert.Equal(t, "file:///a.md", orig.Resources[0].URI)
	assert.Equal(t, "v", orig.Resources[0].Meta["k"])
	assert.Equal(t, mcp.Role("user"), orig.Resources[0].Annotations.Audience[0])
	assert.Equal(t, "16x16", orig.Resources[0].Icons[0].Sizes[0])

	assert.Equal(t, "file:///docs/{id}", orig.ResourceTemplates[0].URITemplate)
	assert.Equal(t, "tv", orig.ResourceTemplates[0].Meta["tk"])
	assert.Equal(t, mcp.Role("assistant"), orig.ResourceTemplates[0].Annotations.Audience[0])
	assert.Equal(t, "32x32", orig.ResourceTemplates[0].Icons[0].Sizes[0])

	assert.Equal(t, "summarize", orig.Prompts[0].Name)
	assert.Equal(t, "pv", orig.Prompts[0].Meta["pk"])
	assert.Equal(t, "topic", orig.Prompts[0].Arguments[0].Name)
	assert.Equal(t, "48x48", orig.Prompts[0].Icons[0].Sizes[0])
}

func TestCloneResource(t *testing.T) {
	t.Run("nil input returns nil", func(t *testing.T) {
		assert.Nil(t, CloneResource(nil))
	})

	t.Run("deep clones nested meta annotations and icons", func(t *testing.T) {
		ann := &mcp.Annotations{
			Audience:     []mcp.Role{"user"},
			LastModified: "2026-07-01T00:00:00Z",
		}
		ann.SetPriority(0)
		orig := &mcp.Resource{
			URI:         "file:///README.md",
			Name:        "readme",
			Title:       "README",
			Description: "Repo readme",
			MIMEType:    "text/markdown",
			Size:        256,
			Meta: mcp.Meta{
				"nested": map[string]any{"k": "v"},
				"list":   []any{map[string]any{"elem": "orig"}},
				"tags":   []string{"docs"},
			},
			Annotations: ann,
			Icons: []mcp.Icon{
				{Source: "https://example.com/r.png", MIMEType: "image/png", Sizes: []string{"16x16"}, Theme: "light"},
			},
		}

		cloned := CloneResource(orig)
		require.NotNil(t, cloned)
		assert.NotSame(t, orig, cloned)
		assert.NotSame(t, orig.Annotations, cloned.Annotations)
		assert.Equal(t, orig.URI, cloned.URI)
		assert.Equal(t, orig.Name, cloned.Name)
		assert.Equal(t, orig.Title, cloned.Title)
		assert.Equal(t, orig.Description, cloned.Description)
		assert.Equal(t, orig.MIMEType, cloned.MIMEType)
		assert.Equal(t, orig.Size, cloned.Size)
		assert.True(t, cloned.Annotations.HasPriority())
		assert.InDelta(t, 0.0, cloned.Annotations.Priority, 0)

		cloned.URI = "mcp-hub://server/fs/file:///README.md"
		cloned.Meta["nested"].(map[string]any)["k"] = "mutated"
		cloned.Meta["list"].([]any)[0].(map[string]any)["elem"] = "mutated"
		cloned.Meta["tags"].([]string)[0] = "mutated"
		cloned.Annotations.Audience[0] = "assistant"
		cloned.Icons[0].Sizes[0] = "64x64"

		assert.Equal(t, "file:///README.md", orig.URI)
		assert.Equal(t, "v", orig.Meta["nested"].(map[string]any)["k"])
		assert.Equal(t, "orig", orig.Meta["list"].([]any)[0].(map[string]any)["elem"])
		assert.Equal(t, "docs", orig.Meta["tags"].([]string)[0])
		assert.Equal(t, mcp.Role("user"), orig.Annotations.Audience[0])
		assert.Equal(t, "16x16", orig.Icons[0].Sizes[0])
	})
}

func TestCloneResourceTemplate(t *testing.T) {
	t.Run("nil input returns nil", func(t *testing.T) {
		assert.Nil(t, CloneResourceTemplate(nil))
	})

	t.Run("deep clones nested meta annotations and icons", func(t *testing.T) {
		ann := &mcp.Annotations{
			Audience:     []mcp.Role{"assistant"},
			LastModified: "2026-07-02T00:00:00Z",
		}
		ann.SetPriority(0)
		orig := &mcp.ResourceTemplate{
			URITemplate: "file:///docs/{+path}",
			Name:        "docs",
			Title:       "Docs",
			Description: "Doc files",
			MIMEType:    "text/markdown",
			Meta: mcp.Meta{
				"nested": map[string]any{"k": "v"},
				"list":   []any{"a", "b"},
			},
			Annotations: ann,
			Icons: []mcp.Icon{
				{Source: "https://example.com/t.png", Sizes: []string{"32x32"}},
			},
		}

		cloned := CloneResourceTemplate(orig)
		require.NotNil(t, cloned)
		assert.NotSame(t, orig, cloned)
		assert.NotSame(t, orig.Annotations, cloned.Annotations)
		assert.Equal(t, orig.URITemplate, cloned.URITemplate)
		assert.Equal(t, orig.Name, cloned.Name)
		assert.True(t, cloned.Annotations.HasPriority())
		assert.InDelta(t, 0.0, cloned.Annotations.Priority, 0)

		cloned.URITemplate = "mcp-hub://server/docs/file:///docs/{+path}"
		cloned.Meta["nested"].(map[string]any)["k"] = "mutated"
		cloned.Meta["list"].([]any)[0] = "mutated"
		cloned.Annotations.Audience[0] = "user"
		cloned.Icons[0].Sizes[0] = "128x128"

		assert.Equal(t, "file:///docs/{+path}", orig.URITemplate)
		assert.Equal(t, "v", orig.Meta["nested"].(map[string]any)["k"])
		assert.Equal(t, "a", orig.Meta["list"].([]any)[0])
		assert.Equal(t, mcp.Role("assistant"), orig.Annotations.Audience[0])
		assert.Equal(t, "32x32", orig.Icons[0].Sizes[0])
	})
}

func TestClonePrompt(t *testing.T) {
	t.Run("nil input returns nil", func(t *testing.T) {
		assert.Nil(t, ClonePrompt(nil))
	})

	t.Run("deep clones nested meta arguments and icons", func(t *testing.T) {
		orig := &mcp.Prompt{
			Name:        "review_pr",
			Title:       "Review PR",
			Description: "Review a pull request",
			Meta: mcp.Meta{
				"nested": map[string]any{"k": "v"},
				"list":   []any{map[string]any{"item": "orig"}},
			},
			Arguments: []*mcp.PromptArgument{
				{Name: "pr", Title: "PR", Description: "Pull request number", Required: true},
				nil,
			},
			Icons: []mcp.Icon{
				{Source: "https://example.com/p.png", Sizes: []string{"48x48"}},
			},
		}

		cloned := ClonePrompt(orig)
		require.NotNil(t, cloned)
		assert.NotSame(t, orig, cloned)
		require.Len(t, cloned.Arguments, 2)
		assert.NotSame(t, orig.Arguments[0], cloned.Arguments[0])
		assert.Nil(t, cloned.Arguments[1])
		assert.Equal(t, orig.Name, cloned.Name)
		assert.Equal(t, orig.Title, cloned.Title)
		assert.Equal(t, orig.Description, cloned.Description)

		cloned.Name = "github__review_pr"
		cloned.Meta["nested"].(map[string]any)["k"] = "mutated"
		cloned.Meta["list"].([]any)[0].(map[string]any)["item"] = "mutated"
		cloned.Arguments[0].Name = "mutated_arg"
		cloned.Arguments[0].Required = false
		cloned.Icons[0].Sizes[0] = "96x96"

		assert.Equal(t, "review_pr", orig.Name)
		assert.Equal(t, "v", orig.Meta["nested"].(map[string]any)["k"])
		assert.Equal(t, "orig", orig.Meta["list"].([]any)[0].(map[string]any)["item"])
		assert.Equal(t, "pr", orig.Arguments[0].Name)
		assert.True(t, orig.Arguments[0].Required)
		assert.Equal(t, "48x48", orig.Icons[0].Sizes[0])
	})
}
