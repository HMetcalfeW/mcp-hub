package catalog

import (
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

	"github.com/HMetcalfeW/mcp-hub/internal/config"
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

		srv := config.ServerConfig{Command: "mock-bin", Args: []string{"--serve"}}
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
		entry := BuildServerEntry("github", srv, []*mcp.Tool{toolB, toolA}, time.Date(2026, 7, 1, 8, 30, 0, 0, time.UTC))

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
		assert.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())

		fileInfo, err := os.Stat(path)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), fileInfo.Mode().Perm())

		lockInfo, err := os.Stat(path + ".lock")
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), lockInfo.Mode().Perm())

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
}
