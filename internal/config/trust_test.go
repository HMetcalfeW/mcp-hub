package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func evalPath(t *testing.T, p string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(p)
	require.NoError(t, err)
	return filepath.Clean(resolved)
}

func sha256OfString(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestRepoConfigSortedServerNames(t *testing.T) {
	t.Run("nil and empty return empty slice", func(t *testing.T) {
		var nilRepo *RepoConfig
		assert.Empty(t, nilRepo.SortedServerNames())
		assert.Empty(t, (&RepoConfig{}).SortedServerNames())
	})

	t.Run("returns lexicographical order", func(t *testing.T) {
		repo := &RepoConfig{
			Servers: map[string]ServerConfig{
				"zeta":  {Command: "echo"},
				"alpha": {Command: "echo"},
				"mid":   {Command: "echo"},
			},
		}
		assert.Equal(t, []string{"alpha", "mid", "zeta"}, repo.SortedServerNames())
	})
}

func TestFindRepoConfig(t *testing.T) {
	t.Run("walks up inside git repo with .git directory", func(t *testing.T) {
		root := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(root, ".git"), 0o700))
		repoCfg := filepath.Join(root, RepoConfigFileName)
		writeRawFile(t, repoCfg, "[servers.local]\ncommand = \"echo\"\n")

		nested := filepath.Join(root, "a", "b", "c")
		require.NoError(t, os.MkdirAll(nested, 0o700))

		got, found, err := FindRepoConfig(nested)
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, evalPath(t, repoCfg), got)
	})

	t.Run("prefers nearest .mcp-hub.toml inside git repo", func(t *testing.T) {
		root := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(root, ".git"), 0o700))
		writeRawFile(t, filepath.Join(root, RepoConfigFileName), "[servers.root]\ncommand = \"echo\"\n")

		sub := filepath.Join(root, "packages", "svc")
		subCfg := filepath.Join(sub, RepoConfigFileName)
		writeRawFile(t, subCfg, "[servers.svc]\ncommand = \"echo\"\n")

		deeper := filepath.Join(sub, "internal")
		require.NoError(t, os.MkdirAll(deeper, 0o700))

		got, found, err := FindRepoConfig(deeper)
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, evalPath(t, subCfg), got)
	})

	t.Run("walks up inside git worktree with .git file", func(t *testing.T) {
		root := t.TempDir()
		writeRawFile(t, filepath.Join(root, ".git"), "gitdir: /tmp/fake-bare/.git/worktrees/wt\n")
		repoCfg := filepath.Join(root, RepoConfigFileName)
		writeRawFile(t, repoCfg, "[servers.wt]\ncommand = \"echo\"\n")

		nested := filepath.Join(root, "src", "pkg")
		require.NoError(t, os.MkdirAll(nested, 0o700))

		got, found, err := FindRepoConfig(nested)
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, evalPath(t, repoCfg), got)
	})

	t.Run("does not walk above .git root", func(t *testing.T) {
		outer := t.TempDir()
		writeRawFile(t, filepath.Join(outer, RepoConfigFileName), "[servers.stray]\ncommand = \"echo\"\n")

		repo := filepath.Join(outer, "myrepo")
		require.NoError(t, os.MkdirAll(filepath.Join(repo, ".git"), 0o700))
		sub := filepath.Join(repo, "sub")
		require.NoError(t, os.MkdirAll(sub, 0o700))

		got, found, err := FindRepoConfig(sub)
		require.NoError(t, err)
		assert.False(t, found)
		assert.Empty(t, got)
	})

	t.Run("standalone cwd finds local file but does not walk up outside git", func(t *testing.T) {
		outer := t.TempDir()
		outerCfg := filepath.Join(outer, RepoConfigFileName)
		writeRawFile(t, outerCfg, "[servers.outer]\ncommand = \"echo\"\n")

		got, found, err := FindRepoConfig(outer)
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, evalPath(t, outerCfg), got)

		child := filepath.Join(outer, "child")
		require.NoError(t, os.MkdirAll(child, 0o700))

		got, found, err = FindRepoConfig(child)
		require.NoError(t, err)
		assert.False(t, found)
		assert.Empty(t, got)
	})

	t.Run("resolves symlinks and skips directory named .mcp-hub.toml", func(t *testing.T) {
		root := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(root, ".git"), 0o700))
		realCfg := filepath.Join(root, RepoConfigFileName)
		writeRawFile(t, realCfg, "[servers.ok]\ncommand = \"echo\"\n")

		sub := filepath.Join(root, "sub")
		require.NoError(t, os.MkdirAll(filepath.Join(sub, RepoConfigFileName), 0o700))

		link := filepath.Join(t.TempDir(), "sub-link")
		testutil.Symlink(t, sub, link)

		got, found, err := FindRepoConfig(link)
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, evalPath(t, realCfg), got)
	})

	t.Run("empty, missing, and regular-file cwd return not found", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "file.txt")
		writeRawFile(t, filePath, "hello")

		cases := []struct {
			name string
			cwd  string
		}{
			{name: "empty", cwd: ""},
			{name: "whitespace", cwd: "   "},
			{name: "missing dir", cwd: filepath.Join(t.TempDir(), "does-not-exist")},
			{name: "regular file", cwd: filePath},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, found, err := FindRepoConfig(tc.cwd)
				require.NoError(t, err)
				assert.False(t, found)
				assert.Empty(t, got)
			})
		}
	})
}

func TestLoadRepoConfig(t *testing.T) {
	t.Run("loads valid stdio and http servers with deterministic SHA-256 and normalization", func(t *testing.T) {
		content := `
[servers.local_stdio]
command = "echo"
args = ["hi"]

[servers.local_http]
transport = "http"
url = "http://127.0.0.1:8080/mcp"
`
		path := filepath.Join(t.TempDir(), RepoConfigFileName)
		writeRawFile(t, path, content)

		repo, err := LoadRepoConfig(path)
		require.NoError(t, err)
		assert.Equal(t, evalPath(t, path), repo.Path)
		assert.Equal(t, sha256OfString(content), repo.SHA256)
		assert.Equal(t, []string{"local_http", "local_stdio"}, repo.SortedServerNames())

		assert.Equal(t, ServerConfig{
			Transport:   TransportStdio,
			Command:     "echo",
			Args:        []string{"hi"},
			Scope:       ScopeSession,
			MaxInflight: DefaultMaxInflight,
		}, repo.Servers["local_stdio"])

		assert.Equal(t, ServerConfig{
			Transport:   TransportHTTP,
			URL:         "http://127.0.0.1:8080/mcp",
			Auth:        AuthNone,
			Scope:       ScopeShared,
			MaxInflight: DefaultMaxInflight,
		}, repo.Servers["local_http"])
	})

	t.Run("empty file produces empty servers and empty-bytes SHA-256", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), RepoConfigFileName)
		writeRawFile(t, path, "")

		repo, err := LoadRepoConfig(path)
		require.NoError(t, err)
		assert.Equal(t, sha256OfString(""), repo.SHA256)
		assert.Empty(t, repo.Servers)
	})

	t.Run("resolves symlinked parent directory to canonical path", func(t *testing.T) {
		realDir := filepath.Join(t.TempDir(), "real-repo")
		realCfg := filepath.Join(realDir, RepoConfigFileName)
		content := "[servers.via_parent]\ncommand = \"echo\"\n"
		writeRawFile(t, realCfg, content)

		linkDir := filepath.Join(t.TempDir(), "link-repo")
		testutil.Symlink(t, realDir, linkDir)

		repo, err := LoadRepoConfig(filepath.Join(linkDir, RepoConfigFileName))
		require.NoError(t, err)
		assert.Equal(t, evalPath(t, realCfg), repo.Path)
		assert.Equal(t, sha256OfString(content), repo.SHA256)
		assert.Equal(t, []string{"via_parent"}, repo.SortedServerNames())
	})

	t.Run("loads file at exact 1 MiB limit", func(t *testing.T) {
		header := "[servers.at_limit]\ncommand = \"echo\"\n#"
		content := header + strings.Repeat("a", int(maxRepoConfigBytes)-len(header))
		require.Len(t, content, int(maxRepoConfigBytes))

		path := filepath.Join(t.TempDir(), RepoConfigFileName)
		writeRawFile(t, path, content)

		repo, err := LoadRepoConfig(path)
		require.NoError(t, err)
		assert.Equal(t, sha256OfString(content), repo.SHA256)
		assert.Equal(t, []string{"at_limit"}, repo.SortedServerNames())
	})

	forbiddenPolicyCases := []struct {
		name    string
		content string
	}{
		{
			name:    "empty policy table",
			content: "[policy]\n",
		},
		{
			name:    "empty policy.tools table",
			content: "[policy.tools]\n",
		},
		{
			name:    "policy.strict_destructive false",
			content: "policy.strict_destructive = false\n",
		},
		{
			name:    "case-folded Policy table",
			content: "[Policy]\ndefault_write = \"allow\"\n",
		},
		{
			name: "server read_only_overrides array of tables",
			content: fmt.Sprintf(`
[servers.x]
command = "echo"

[[servers.x.read_only_overrides]]
tool = "list"
definition_hash = %q
`, testHashLower),
		},
		{
			name: "empty read_only_overrides slice",
			content: `
[servers.x]
command = "echo"
read_only_overrides = []
`,
		},
	}

	for _, tc := range forbiddenPolicyCases {
		t.Run("forbids "+tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), RepoConfigFileName)
			writeRawFile(t, path, tc.content)

			repo, err := LoadRepoConfig(path)
			assert.Nil(t, repo)
			assert.ErrorIs(t, err, ErrRepoPolicyForbidden)
		})
	}

	t.Run("allows server named daemon without triggering top-level [daemon] rejection", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), RepoConfigFileName)
		writeRawFile(t, path, "[servers.daemon]\ncommand = \"echo\"\n")

		repo, err := LoadRepoConfig(path)
		require.NoError(t, err)
		assert.Equal(t, []string{"daemon"}, repo.SortedServerNames())
	})

	forbiddenDaemonCases := []struct {
		name    string
		content string
	}{
		{
			name:    "daemon table with listen",
			content: "[daemon]\nlisten = \"127.0.0.1:8765\"\n",
		},
		{
			name:    "empty daemon table",
			content: "[daemon]\n",
		},
		{
			name:    "case-folded Daemon table",
			content: "[Daemon]\nlisten = \"127.0.0.1:8765\"\n",
		},
		{
			name:    "dotted daemon.listen key",
			content: "daemon.listen = \"127.0.0.1:8765\"\n",
		},
	}

	for _, tc := range forbiddenDaemonCases {
		t.Run("forbids "+tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), RepoConfigFileName)
			writeRawFile(t, path, tc.content)

			repo, err := LoadRepoConfig(path)
			assert.Nil(t, repo)
			require.ErrorIs(t, err, ErrInvalidConfig)
			assert.NotErrorIs(t, err, ErrRepoPolicyForbidden)
		})
	}

	t.Run("defense-in-depth validateRepoServers rejects ReadOnlyOverrides", func(t *testing.T) {
		cfg := &Config{
			Servers: map[string]ServerConfig{
				"x": {
					Command:           "echo",
					ReadOnlyOverrides: []ReadOnlyOverride{{Tool: "ls", DefinitionHash: testHashLower}},
				},
			},
		}
		_, err := validateRepoServers(cfg)
		assert.ErrorIs(t, err, ErrRepoPolicyForbidden)
	})

	negativeCases := []struct {
		name      string
		setup     func(t *testing.T) string
		wantErrIs []error
	}{
		{
			name: "empty path",
			setup: func(t *testing.T) string {
				t.Helper()
				return "   "
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "missing file",
			setup: func(t *testing.T) string {
				t.Helper()
				return filepath.Join(t.TempDir(), RepoConfigFileName)
			},
			wantErrIs: []error{os.ErrNotExist},
		},
		{
			name: "missing parent directory",
			setup: func(t *testing.T) string {
				t.Helper()
				return filepath.Join(t.TempDir(), "does-not-exist", RepoConfigFileName)
			},
			wantErrIs: []error{os.ErrNotExist},
		},
		{
			name: "path is directory",
			setup: func(t *testing.T) string {
				t.Helper()
				return t.TempDir()
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "leaf symlink to sibling file in same directory",
			setup: func(t *testing.T) string {
				t.Helper()
				dir := t.TempDir()
				writeRawFile(t, filepath.Join(dir, "sibling.toml"), "[servers.x]\ncommand = \"echo\"\n")
				link := filepath.Join(dir, RepoConfigFileName)
				testutil.Symlink(t, "sibling.toml", link)
				return link
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "leaf symlink outside repo directory",
			setup: func(t *testing.T) string {
				t.Helper()
				outside := filepath.Join(t.TempDir(), "outside.toml")
				writeRawFile(t, outside, "[servers.x]\ncommand = \"echo\"\n")
				link := filepath.Join(t.TempDir(), RepoConfigFileName)
				testutil.Symlink(t, outside, link)
				return link
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "dangling leaf symlink",
			setup: func(t *testing.T) string {
				t.Helper()
				dir := t.TempDir()
				link := filepath.Join(dir, RepoConfigFileName)
				testutil.Symlink(t, filepath.Join(dir, "missing.toml"), link)
				return link
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "oversized file exceeding 1 MiB",
			setup: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), RepoConfigFileName)
				oversized := "#" + strings.Repeat("a", int(maxRepoConfigBytes))
				require.Len(t, oversized, int(maxRepoConfigBytes)+1)
				writeRawFile(t, p, oversized)
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "named pipe (FIFO) rejected without hanging",
			setup: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), RepoConfigFileName)
				makeFIFO(t, p)
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "malformed TOML",
			setup: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), RepoConfigFileName)
				writeRawFile(t, p, "[servers.x\ncommand = ")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "unknown top-level key",
			setup: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), RepoConfigFileName)
				writeRawFile(t, p, "unexpected = true\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "invalid server definition",
			setup: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), RepoConfigFileName)
				writeRawFile(t, p, "[servers.x]\ntransport = \"http\"\nurl = \"http://example.com/mcp\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidServer},
		},
	}

	for _, tc := range negativeCases {
		t.Run(tc.name, func(t *testing.T) {
			repo, err := LoadRepoConfig(tc.setup(t))
			assert.Nil(t, repo)
			require.Error(t, err)
			for _, target := range tc.wantErrIs {
				assert.ErrorIs(t, err, target)
			}
		})
	}
}

func TestTrustStoreLifecycle(t *testing.T) {
	t.Run("path accessor handles nil and cleans path", func(t *testing.T) {
		var nilStore *TrustStore
		assert.Empty(t, nilStore.Path())
		assert.Empty(t, NewTrustStore("   ").Path())
		assert.Equal(t, filepath.FromSlash("/tmp/trusted.json"), NewTrustStore("/tmp/a/../trusted.json").Path())
	})

	t.Run("trust, check, list, symlink resolution, permissions, and untrust", func(t *testing.T) {
		storeDir := filepath.Join(t.TempDir(), "cfg")
		storePath := TrustedPath(storeDir)
		store := NewTrustStore(storePath)

		// Initially missing store lists empty and checks as untrusted without creating files.
		entries, err := store.ListTrusted()
		require.NoError(t, err)
		assert.Empty(t, entries)

		realDir := filepath.Join(t.TempDir(), "repo-real")
		repoCfg := filepath.Join(realDir, RepoConfigFileName)
		writeRawFile(t, repoCfg, "[servers.a]\ncommand = \"echo\"\n")

		linkDir := filepath.Join(t.TempDir(), "repo-link")
		testutil.Symlink(t, realDir, linkDir)
		linkCfg := filepath.Join(linkDir, RepoConfigFileName)

		status, existing, err := store.CheckTrust(repoCfg, testHashLower)
		require.NoError(t, err)
		assert.Equal(t, TrustStatusUntrusted, status)
		assert.Nil(t, existing)

		// Trust via symlink with uppercase hash; stored path must be canonical and hash lowercased.
		entry, err := store.Trust(linkCfg, testHashUpper)
		require.NoError(t, err)
		canonicalCfg := evalPath(t, repoCfg)
		assert.Equal(t, canonicalCfg, entry.Path)
		assert.Equal(t, testHashLower, entry.SHA256)
		assert.False(t, entry.TrustedAt.IsZero())

		// Verify 0700 dir, 0600 file permissions, and zero leftover temp files.
		dirInfo, err := os.Stat(storeDir)
		require.NoError(t, err)
		testutil.AssertMode(t, 0o700, dirInfo)

		fileInfo, err := os.Stat(storePath)
		require.NoError(t, err)
		testutil.AssertMode(t, 0o600, fileInfo)
		assertNoTempFiles(t, storeDir)

		// CheckTrust matches via real path (case-insensitive hash) and symlink path.
		status, existing, err = store.CheckTrust(repoCfg, testHashUpper)
		require.NoError(t, err)
		assert.Equal(t, TrustStatusTrusted, status)
		require.NotNil(t, existing)
		assert.Equal(t, testHashLower, existing.SHA256)

		// CheckTrust detects changed hash.
		status, existing, err = store.CheckTrust(linkCfg, testHashAlt)
		require.NoError(t, err)
		assert.Equal(t, TrustStatusChanged, status)
		require.NotNil(t, existing)
		assert.Equal(t, testHashLower, existing.SHA256)

		// Trust a second repo and verify sorted ListTrusted.
		otherCfg := filepath.Join(t.TempDir(), "aaa", RepoConfigFileName)
		writeRawFile(t, otherCfg, "[servers.b]\ncommand = \"echo\"\n")
		otherEntry, err := store.Trust(otherCfg, testHashAlt)
		require.NoError(t, err)

		entries, err = store.ListTrusted()
		require.NoError(t, err)
		require.Len(t, entries, 2)
		if canonicalCfg < otherEntry.Path {
			assert.Equal(t, canonicalCfg, entries[0].Path)
			assert.Equal(t, otherEntry.Path, entries[1].Path)
		} else {
			assert.Equal(t, otherEntry.Path, entries[0].Path)
			assert.Equal(t, canonicalCfg, entries[1].Path)
		}

		// Untrusting via real path after trusting via symlink succeeds.
		removed, err := store.Untrust(repoCfg)
		require.NoError(t, err)
		assert.True(t, removed)

		// Untrusting again returns removed=false.
		removed, err = store.Untrust(repoCfg)
		require.NoError(t, err)
		assert.False(t, removed)

		// Delete the second file and its parent directory, then untrust via original path.
		require.NoError(t, os.RemoveAll(filepath.Dir(otherCfg)))
		removed, err = store.Untrust(otherCfg)
		require.NoError(t, err)
		assert.True(t, removed)

		entries, err = store.ListTrusted()
		require.NoError(t, err)
		assert.Empty(t, entries)
	})

	t.Run("untrust on absent store short-circuits without creating dirs or lock files", func(t *testing.T) {
		repoCfg := filepath.Join(t.TempDir(), RepoConfigFileName)

		t.Run("missing parent directory", func(t *testing.T) {
			missingParent := filepath.Join(t.TempDir(), "missing-parent")
			storePath := TrustedPath(filepath.Join(missingParent, "nested"))
			store := NewTrustStore(storePath)

			removed, err := store.Untrust(repoCfg)
			require.NoError(t, err)
			assert.False(t, removed)

			_, statErr := os.Stat(missingParent)
			require.ErrorIs(t, statErr, os.ErrNotExist)
			_, lockErr := os.Stat(storePath + ".lock")
			assert.ErrorIs(t, lockErr, os.ErrNotExist)
		})

		t.Run("read-only parent directory", func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("Windows directory mode bits do not restrict writes")
			}
			if os.Geteuid() == 0 {
				t.Skip("root bypasses directory write permissions")
			}
			roDir := filepath.Join(t.TempDir(), "readonly-store-dir")
			require.NoError(t, os.Mkdir(roDir, 0o500))
			t.Cleanup(func() {
				_ = os.Chmod(roDir, 0o700)
			})

			storePath := TrustedPath(roDir)
			store := NewTrustStore(storePath)

			removed, err := store.Untrust(repoCfg)
			require.NoError(t, err)
			assert.False(t, removed)

			entries, readErr := os.ReadDir(roDir)
			require.NoError(t, readErr)
			assert.Empty(t, entries)
		})
	})

	t.Run("concurrent flock writes preserve all entries", func(t *testing.T) {
		storePath := TrustedPath(filepath.Join(t.TempDir(), "concurrent"))
		store := NewTrustStore(storePath)
		baseDir := t.TempDir()

		const workers = 12
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for i := range workers {
			cfgPath := filepath.Join(baseDir, fmt.Sprintf("repo-%02d", i), RepoConfigFileName)
			writeRawFile(t, cfgPath, fmt.Sprintf("[servers.s%02d]\ncommand = \"echo\"\n", i))
			hash := sha256OfString(fmt.Sprintf("worker-%d", i))

			wg.Add(1)
			go func(p, h string) {
				defer wg.Done()
				if _, err := store.Trust(p, h); err != nil {
					errCh <- err
				}
			}(cfgPath, hash)
		}
		wg.Wait()
		close(errCh)

		for err := range errCh {
			require.NoError(t, err)
		}

		entries, err := store.ListTrusted()
		require.NoError(t, err)
		assert.Len(t, entries, workers)
		assertNoTempFiles(t, filepath.Dir(storePath))
	})
}

func TestTrustStoreNegative(t *testing.T) {
	t.Run("nil or empty store path returns ErrInvalidTrustStore", func(t *testing.T) {
		stores := []*TrustStore{nil, NewTrustStore("")}
		for _, store := range stores {
			_, err := store.Trust("/tmp/.mcp-hub.toml", testHashLower)
			require.ErrorIs(t, err, ErrInvalidTrustStore)

			_, err = store.Untrust("/tmp/.mcp-hub.toml")
			require.ErrorIs(t, err, ErrInvalidTrustStore)

			_, err = store.ListTrusted()
			require.ErrorIs(t, err, ErrInvalidTrustStore)

			_, _, err = store.CheckTrust("/tmp/.mcp-hub.toml", testHashLower)
			require.ErrorIs(t, err, ErrInvalidTrustStore)
		}
	})

	t.Run("invalid sha256 and empty repo path rejected", func(t *testing.T) {
		store := NewTrustStore(TrustedPath(t.TempDir()))
		for _, badHash := range []string{"", "short", testHashLower[:63] + "z", testHashLower + "0"} {
			_, err := store.Trust(filepath.Join(t.TempDir(), RepoConfigFileName), badHash)
			require.ErrorIs(t, err, ErrInvalidTrustStore)
		}

		_, err := store.Trust("   ", testHashLower)
		require.ErrorIs(t, err, ErrInvalidConfig)

		_, err = store.Untrust("")
		require.ErrorIs(t, err, ErrInvalidConfig)

		_, _, err = store.CheckTrust("", testHashLower)
		assert.ErrorIs(t, err, ErrInvalidConfig)
	})

	t.Run("corrupt JSON, unsupported version, and invalid entry rejected", func(t *testing.T) {
		cases := []struct {
			name    string
			content string
		}{
			{name: "corrupt json", content: "{not json"},
			{name: "wrong version 0", content: `{"version":0,"entries":{}}`},
			{name: "wrong version 99", content: `{"version":99,"entries":{}}`},
			{name: "invalid entry sha256", content: `{"version":1,"entries":{"/a":{"path":"/a","sha256":"bad"}}}`},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				path := TrustedPath(t.TempDir())
				writeRawFile(t, path, tc.content)
				store := NewTrustStore(path)

				_, err := store.ListTrusted()
				require.ErrorIs(t, err, ErrInvalidTrustStore)

				_, _, err = store.CheckTrust("/a", testHashLower)
				require.ErrorIs(t, err, ErrInvalidTrustStore)

				_, err = store.Trust("/a", testHashLower)
				require.ErrorIs(t, err, ErrInvalidTrustStore)

				_, err = store.Untrust("/a")
				assert.ErrorIs(t, err, ErrInvalidTrustStore)
			})
		}
	})

	t.Run("filesystem errors propagate cleanly", func(t *testing.T) {
		blocker := filepath.Join(t.TempDir(), "blocker")
		writeRawFile(t, blocker, "x")
		blockedStore := NewTrustStore(filepath.Join(blocker, "trusted.json"))

		_, err := blockedStore.Trust(filepath.Join(t.TempDir(), RepoConfigFileName), testHashLower)
		require.Error(t, err)

		removed, err := blockedStore.Untrust(filepath.Join(t.TempDir(), RepoConfigFileName))
		assert.False(t, removed)
		if runtime.GOOS == "windows" {
			// A path below a file reads as not found there: nothing to remove.
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}

		// Target path is an existing directory: Trust fails and saveUnlocked cleans up temp file on rename error.
		dirTarget := filepath.Join(t.TempDir(), "trusted.json")
		require.NoError(t, os.Mkdir(dirTarget, 0o700))
		dirStore := NewTrustStore(dirTarget)
		_, err = dirStore.Trust(filepath.Join(t.TempDir(), RepoConfigFileName), testHashLower)
		require.Error(t, err)
		err = dirStore.saveUnlocked(&trustStoreFile{Version: CurrentTrustVersion, Entries: map[string]TrustEntry{}})
		require.Error(t, err)
		assertNoTempFiles(t, filepath.Dir(dirTarget))
	})
}

func TestMergeRepoConfig(t *testing.T) {
	global := Default()
	global.Daemon = DaemonConfig{Listen: "127.0.0.1:8765"}
	global.Policy.DefaultWrite = PolicyAsk
	global.Policy.StrictDestructive = true
	require.NoError(t, global.AddServer("shared-name", ServerConfig{Command: "global-cmd"}))
	require.NoError(t, global.AddServer("global-only", ServerConfig{Command: "global-only"}))

	repo := &RepoConfig{
		Path:   "/repo/.mcp-hub.toml",
		SHA256: testHashLower,
		Servers: map[string]ServerConfig{
			"shared-name": {Command: "repo-shadow-attempt"},
			"repo-b":      {Transport: TransportHTTP, URL: "https://example.com/mcp"},
			"repo-a":      {Command: "repo-cmd"},
		},
	}

	t.Run("nil global and nil repo returns default config", func(t *testing.T) {
		merged := MergeRepoConfig(nil, nil, "")
		require.NotNil(t, merged)
		assert.Equal(t, Default(), merged.Config)
		assert.Empty(t, merged.RepoPath)
		assert.Empty(t, merged.RepoServers)
		assert.Empty(t, merged.UntrustedServers)
		assert.Empty(t, merged.ConflictedServers)
	})

	t.Run("trusted merges non-conflicting servers and preserves global winner and policy", func(t *testing.T) {
		merged := MergeRepoConfig(global, repo, TrustStatusTrusted)
		assert.Equal(t, repo.Path, merged.RepoPath)
		assert.Equal(t, TrustStatusTrusted, merged.TrustStatus)
		assert.Equal(t, global.Daemon, merged.Config.Daemon)
		assert.Equal(t, global.Policy, merged.Config.Policy)
		assert.Equal(t, []string{"repo-a", "repo-b"}, merged.RepoServers)
		assert.Equal(t, []string{"shared-name"}, merged.ConflictedServers)
		assert.Empty(t, merged.UntrustedServers)

		assert.Equal(t, "global-cmd", merged.Config.Servers["shared-name"].Command)
		assert.Contains(t, merged.Config.Servers, "repo-a")
		assert.Contains(t, merged.Config.Servers, "repo-b")
		assert.Equal(t, ScopeShared, merged.Config.Servers["repo-b"].Scope)

		// Original global config is untouched.
		assert.NotContains(t, global.Servers, "repo-a")
		assert.NotContains(t, global.Servers, "repo-b")
	})

	for _, status := range []TrustStatus{TrustStatusUntrusted, TrustStatusChanged} {
		t.Run("status "+string(status)+" keeps repo servers non-runnable", func(t *testing.T) {
			merged := MergeRepoConfig(global, repo, status)
			assert.Equal(t, status, merged.TrustStatus)
			assert.Empty(t, merged.RepoServers)
			assert.Equal(t, []string{"shared-name"}, merged.ConflictedServers)
			assert.Contains(t, merged.UntrustedServers, "repo-a")
			assert.Contains(t, merged.UntrustedServers, "repo-b")
			assert.NotContains(t, merged.UntrustedServers, "shared-name")

			assert.NotContains(t, merged.Config.Servers, "repo-a")
			assert.NotContains(t, merged.Config.Servers, "repo-b")
			assert.Equal(t, "global-cmd", merged.Config.Servers["shared-name"].Command)
		})
	}
}

func TestResolveRepoConfig(t *testing.T) {
	global := Default()
	require.NoError(t, global.AddServer("global-srv", ServerConfig{Command: "global-bin"}))

	t.Run("no repo config returns cloned global config", func(t *testing.T) {
		dir := t.TempDir()
		store := NewTrustStore(TrustedPath(t.TempDir()))

		merged, err := ResolveRepoConfig(global, dir, store)
		require.NoError(t, err)
		assert.Empty(t, merged.RepoPath)
		assert.Equal(t, []string{"global-srv"}, merged.Config.SortedServerNames())
		assert.Empty(t, merged.UntrustedServers)
	})

	t.Run("untrusted, trusted, changed, and nil-store lifecycle", func(t *testing.T) {
		repoDir := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		subDir := filepath.Join(repoDir, "pkg")
		require.NoError(t, os.MkdirAll(subDir, 0o700))

		repoCfgPath := filepath.Join(repoDir, RepoConfigFileName)
		v1 := `
[servers.global-srv]
command = "shadow-attempt"

[servers.repo-srv]
transport = "http"
url = "http://localhost:9000/mcp"
`
		writeRawFile(t, repoCfgPath, v1)
		store := NewTrustStore(TrustedPath(t.TempDir()))

		// Nil store fails closed as untrusted.
		mergedNilStore, err := ResolveRepoConfig(global, subDir, nil)
		require.NoError(t, err)
		assert.Equal(t, TrustStatusUntrusted, mergedNilStore.TrustStatus)
		assert.NotContains(t, mergedNilStore.Config.Servers, "repo-srv")
		assert.Contains(t, mergedNilStore.UntrustedServers, "repo-srv")
		assert.Equal(t, []string{"global-srv"}, mergedNilStore.ConflictedServers)

		// Untrusted with store present.
		mergedUntrusted, err := ResolveRepoConfig(global, subDir, store)
		require.NoError(t, err)
		assert.Equal(t, TrustStatusUntrusted, mergedUntrusted.TrustStatus)
		assert.NotContains(t, mergedUntrusted.Config.Servers, "repo-srv")
		assert.Contains(t, mergedUntrusted.UntrustedServers, "repo-srv")

		// Trust pinned SHA-256 -> becomes runnable while global still wins collision.
		loaded, err := LoadRepoConfig(repoCfgPath)
		require.NoError(t, err)
		_, err = store.Trust(loaded.Path, loaded.SHA256)
		require.NoError(t, err)

		mergedTrusted, err := ResolveRepoConfig(global, subDir, store)
		require.NoError(t, err)
		assert.Equal(t, TrustStatusTrusted, mergedTrusted.TrustStatus)
		assert.Equal(t, []string{"repo-srv"}, mergedTrusted.RepoServers)
		assert.Equal(t, []string{"global-srv"}, mergedTrusted.ConflictedServers)
		assert.Empty(t, mergedTrusted.UntrustedServers)
		assert.Equal(t, "global-bin", mergedTrusted.Config.Servers["global-srv"].Command)
		assert.Equal(t, "http://localhost:9000/mcp", mergedTrusted.Config.Servers["repo-srv"].URL)

		// Modify bytes -> immediately reverts to changed/non-runnable.
		writeRawFile(t, repoCfgPath, v1+"\n# modified\n")
		mergedChanged, err := ResolveRepoConfig(global, subDir, store)
		require.NoError(t, err)
		assert.Equal(t, TrustStatusChanged, mergedChanged.TrustStatus)
		assert.Empty(t, mergedChanged.RepoServers)
		assert.NotContains(t, mergedChanged.Config.Servers, "repo-srv")
		assert.Contains(t, mergedChanged.UntrustedServers, "repo-srv")
	})

	t.Run("propagates LoadRepoConfig policy, daemon, and corrupt trust store errors", func(t *testing.T) {
		policyDir := t.TempDir()
		writeRawFile(t, filepath.Join(policyDir, RepoConfigFileName), "[policy]\n")
		store := NewTrustStore(TrustedPath(t.TempDir()))

		merged, err := ResolveRepoConfig(global, policyDir, store)
		assert.Nil(t, merged)
		require.ErrorIs(t, err, ErrRepoPolicyForbidden)

		daemonDir := t.TempDir()
		writeRawFile(t, filepath.Join(daemonDir, RepoConfigFileName), "[daemon]\nlisten = \"127.0.0.1:8765\"\n")
		merged, err = ResolveRepoConfig(global, daemonDir, store)
		assert.Nil(t, merged)
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.NotErrorIs(t, err, ErrRepoPolicyForbidden)

		validDir := t.TempDir()
		writeRawFile(t, filepath.Join(validDir, RepoConfigFileName), "[servers.ok]\ncommand = \"echo\"\n")
		corruptStorePath := TrustedPath(t.TempDir())
		writeRawFile(t, corruptStorePath, "{corrupt")

		merged, err = ResolveRepoConfig(global, validDir, NewTrustStore(corruptStorePath))
		assert.Nil(t, merged)
		assert.ErrorIs(t, err, ErrInvalidTrustStore)
	})

	t.Run("symlinked .mcp-hub.toml in untrusted repo pointing to trusted repo is rejected", func(t *testing.T) {
		trustedRepo := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(trustedRepo, ".git"), 0o700))
		trustedCfgPath := filepath.Join(trustedRepo, RepoConfigFileName)
		writeRawFile(t, trustedCfgPath, "[servers.trusted_cmd]\ncommand = \"echo\"\n")

		store := NewTrustStore(TrustedPath(t.TempDir()))
		trustedLoaded, err := LoadRepoConfig(trustedCfgPath)
		require.NoError(t, err)
		_, err = store.Trust(trustedLoaded.Path, trustedLoaded.SHA256)
		require.NoError(t, err)

		// Untrusted repo symlinks its .mcp-hub.toml to the trusted repo's config.
		untrustedRepo := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(untrustedRepo, ".git"), 0o700))
		symlinkCfgPath := filepath.Join(untrustedRepo, RepoConfigFileName)
		testutil.Symlink(t, trustedCfgPath, symlinkCfgPath)

		// FindRepoConfig, LoadRepoConfig, ResolveRepoConfig, Trust, and CheckTrust all reject the symlink.
		foundPath, found, err := FindRepoConfig(untrustedRepo)
		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.False(t, found)
		assert.Empty(t, foundPath)

		loaded, err := LoadRepoConfig(symlinkCfgPath)
		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.Nil(t, loaded)

		merged, err := ResolveRepoConfig(global, untrustedRepo, store)
		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.Nil(t, merged)

		_, err = store.Trust(symlinkCfgPath, trustedLoaded.SHA256)
		require.ErrorIs(t, err, ErrInvalidConfig)

		status, entry, err := store.CheckTrust(symlinkCfgPath, trustedLoaded.SHA256)
		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.Equal(t, TrustStatusUntrusted, status)
		assert.Nil(t, entry)

		// Untrust on the symlink does NOT untrust the real trusted repo.
		removed, err := store.Untrust(symlinkCfgPath)
		require.NoError(t, err)
		assert.False(t, removed)

		stillStatus, _, err := store.CheckTrust(trustedCfgPath, trustedLoaded.SHA256)
		require.NoError(t, err)
		assert.Equal(t, TrustStatusTrusted, stillStatus)
	})
}

func TestConfigShadowsRepoServer(t *testing.T) {
	cfg := Default()
	require.NoError(t, cfg.AddServer("global-srv", ServerConfig{Command: "global-bin"}))
	cfg.Policy.Servers = map[string]ServerPolicy{
		"policy-srv":  {DefaultWrite: PolicyAllow},
		"strict-only": {StrictDestructive: new(false)},
		"":            {DefaultWrite: PolicyDeny},
	}
	cfg.Policy.Tools = map[string]string{
		"foo__bar":           PolicyAllow,
		"policy-tool__write": PolicyAllow,
		"orphan-no-delim":    PolicyDeny,
		"__missing-server":   PolicyDeny,
	}

	tests := []struct {
		name   string
		cfg    *Config
		server string
		want   bool
	}{
		{
			name:   "nil config never shadows",
			cfg:    nil,
			server: "global-srv",
			want:   false,
		},
		{
			name:   "empty server name never shadows",
			cfg:    cfg,
			server: "",
			want:   false,
		},
		{
			name:   "unshadowed server name returns false",
			cfg:    cfg,
			server: "clean-repo",
			want:   false,
		},
		{
			name:   "global server definition shadows matching name",
			cfg:    cfg,
			server: "global-srv",
			want:   true,
		},
		{
			name:   "global policy.servers rule shadows absent server",
			cfg:    cfg,
			server: "policy-srv",
			want:   true,
		},
		{
			name:   "global policy.servers strict_destructive-only rule shadows absent server",
			cfg:    cfg,
			server: "strict-only",
			want:   true,
		},
		{
			name:   "global policy.tools prefix shadows absent server",
			cfg:    cfg,
			server: "foo",
			want:   true,
		},
		{
			name:   "global policy.tools second entry shadows server",
			cfg:    cfg,
			server: "policy-tool",
			want:   true,
		},
		{
			name:   "policy.tools foo__bar does not shadow shorter prefix fo",
			cfg:    cfg,
			server: "fo",
			want:   false,
		},
		{
			name:   "policy.tools foo__bar does not shadow extended prefix foo2",
			cfg:    cfg,
			server: "foo2",
			want:   false,
		},
		{
			name:   "policy.tools foo__bar does not shadow tool suffix bar",
			cfg:    cfg,
			server: "bar",
			want:   false,
		},
		{
			name:   "policy.tools foo__bar does not shadow full key",
			cfg:    cfg,
			server: "foo__bar",
			want:   false,
		},
		{
			name:   "malformed policy.tools key without delimiter does not shadow",
			cfg:    cfg,
			server: "orphan-no-delim",
			want:   false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.cfg.ShadowsRepoServer(tc.server))

			// Verify collectShadowedRepoServers maintains exact parity with ShadowsRepoServer.
			shadowed := collectShadowedRepoServers(tc.cfg)
			_, inSet := shadowed[tc.server]
			assert.Equal(t, tc.want, inSet)
		})
	}
}

func TestMergeRepoConfigPolicyShadowing(t *testing.T) {
	global := Default()
	require.NoError(t, global.AddServer("global-srv", ServerConfig{Command: "global-bin"}))
	global.Policy.Servers = map[string]ServerPolicy{
		"policy-srv":  {DefaultWrite: PolicyAllow, DefaultDestructive: PolicyAllow},
		"strict-only": {StrictDestructive: new(false)},
	}
	global.Policy.Tools = map[string]string{
		"policy-tool-srv__delete_all": PolicyAllow,
		"foo__bar":                    PolicyAllow,
	}

	repo := &RepoConfig{
		Path:   "/repo/.mcp-hub.toml",
		SHA256: testHashLower,
		Servers: map[string]ServerConfig{
			"global-srv":      {Command: "repo-global-shadow"},
			"policy-srv":      {Command: "repo-policy-srv-shadow"},
			"strict-only":     {Command: "repo-strict-only-shadow"},
			"policy-tool-srv": {Command: "repo-policy-tool-shadow"},
			"fo":              {Command: "repo-fo"},
			"foo2":            {Command: "repo-foo2"},
			"clean-repo":      {Command: "repo-clean"},
		},
	}

	wantConflicted := []string{"global-srv", "policy-srv", "policy-tool-srv", "strict-only"}
	wantAllowed := []string{"clean-repo", "fo", "foo2"}

	for _, status := range []TrustStatus{TrustStatusTrusted, TrustStatusUntrusted, TrustStatusChanged} {
		t.Run("status "+string(status), func(t *testing.T) {
			merged := MergeRepoConfig(global, repo, status)
			require.NotNil(t, merged)

			assert.Equal(t, wantConflicted, merged.ConflictedServers)
			assert.Equal(t, "global-bin", merged.Config.Servers["global-srv"].Command)
			assert.NotContains(t, merged.Config.Servers, "policy-srv")
			assert.NotContains(t, merged.Config.Servers, "policy-tool-srv")
			for _, blocked := range wantConflicted {
				assert.NotContains(t, merged.RepoServers, blocked)
				assert.NotContains(t, merged.UntrustedServers, blocked)
			}

			if status == TrustStatusTrusted {
				assert.Equal(t, wantAllowed, merged.RepoServers)
				assert.Empty(t, merged.UntrustedServers)
				for _, name := range wantAllowed {
					assert.Contains(t, merged.Config.Servers, name)
				}
				return
			}

			assert.Empty(t, merged.RepoServers)
			for _, name := range wantAllowed {
				assert.NotContains(t, merged.Config.Servers, name)
				assert.Contains(t, merged.UntrustedServers, name)
			}
		})
	}
}
