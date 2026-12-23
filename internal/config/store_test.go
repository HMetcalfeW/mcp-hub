package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func writeRawFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		assert.NotContains(t, entry.Name(), ".tmp-", "unexpected leftover temp file %q", entry.Name())
	}
}

func TestLoad(t *testing.T) {
	t.Run("missing file returns empty default config", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "does-not-exist", "config.toml")
		cfg, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, DefaultPolicy(), cfg.Policy)
		assert.Empty(t, cfg.Servers)
	})

	t.Run("empty file returns empty default config", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		writeRawFile(t, path, "")

		cfg, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, DefaultPolicy(), cfg.Policy)
		assert.Empty(t, cfg.Servers)
	})

	t.Run("applies defaults on load with empty policy section", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		writeRawFile(t, path, `
[policy]

[servers."my.server_1"]
command = "echo"
args = ["hello"]
`)

		cfg, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, DefaultPolicy(), cfg.Policy)
		require.Contains(t, cfg.Servers, "my.server_1")
		assert.Equal(t, ServerConfig{
			Transport:   TransportStdio,
			Command:     "echo",
			Args:        []string{"hello"},
			Scope:       ScopeSession,
			MaxInflight: DefaultMaxInflight,
		}, cfg.Servers["my.server_1"])
	})

	t.Run("loads legacy M1 config without policy section and normalizes override hashes", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		writeRawFile(t, path, fmt.Sprintf(`
[servers.fs]
command = "echo"

[[servers.fs.read_only_overrides]]
tool = "list_dir"
definition_hash = %q
`, testHashUpper))

		cfg, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, DefaultPolicy(), cfg.Policy)
		require.Contains(t, cfg.Servers, "fs")
		assert.Equal(t, []ReadOnlyOverride{
			{Tool: "list_dir", DefinitionHash: testHashLower},
		}, cfg.Servers["fs"].ReadOnlyOverrides)
	})

	negativeTests := []struct {
		name      string
		setupPath func(t *testing.T) string
		wantErrIs []error
	}{
		{
			name: "empty path",
			setupPath: func(t *testing.T) string {
				t.Helper()
				return "   "
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "path is directory",
			setupPath: func(t *testing.T) string {
				t.Helper()
				return t.TempDir()
			},
		},
		{
			name: "malformed TOML syntax",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[servers.fs\ncommand = ")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "unknown top-level key",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "unexpected = true\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "unknown policy key",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[policy]\nfuture_flag = 1\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "unknown server key",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[servers.fs]\ncommand = \"echo\"\nbogus = 1\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "invalid server negative max_inflight",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[servers.fs]\ncommand = \"echo\"\nmax_inflight = -3\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidServer},
		},
		{
			name: "invalid server shared with env",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[servers.fs]\ncommand = \"echo\"\nscope = \"shared\"\nenv = [\"FOO\"]\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidServer},
		},
		{
			name: "invalid server env with equals",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[servers.fs]\ncommand = \"echo\"\nenv = [\"FOO=bar\"]\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidServer},
		},
		{
			name: "invalid server unsupported transport",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[servers.fs]\ntransport = \"http\"\ncommand = \"echo\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidServer},
		},
		{
			name: "invalid policy default_write",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[policy]\ndefault_write = \"yolo\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidPolicy},
		},
		{
			name: "invalid policy negative max_output_bytes",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[policy]\nmax_output_bytes = -1\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidPolicy},
		},
		{
			name: "invalid policy negative max_error_bytes",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[policy]\nmax_error_bytes = -1\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidPolicy},
		},
		{
			name: "invalid policy result_cache_ttl",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[policy]\nresult_cache_ttl = \"0s\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidPolicy},
		},
		{
			name: "invalid policy tool key",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[policy.tools]\n\"fs.read\" = \"allow\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidPolicy},
		},
		{
			name: "unknown key inside policy.servers",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[policy.servers.fs]\nbogus = \"allow\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "invalid read_only_overrides hash",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[servers.fs]\ncommand = \"echo\"\n[[servers.fs.read_only_overrides]]\ntool = \"ls\"\ndefinition_hash = \"short\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig, ErrInvalidServer},
		},
		{
			name: "unknown key inside daemon",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[daemon]\nunknown = true\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "invalid daemon.listen non-loopback 0.0.0.0",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[daemon]\nlisten = \"0.0.0.0:8080\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "invalid daemon.listen empty host",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[daemon]\nlisten = \":8080\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
		{
			name: "invalid daemon.listen internal whitespace",
			setupPath: func(t *testing.T) string {
				t.Helper()
				p := filepath.Join(t.TempDir(), "config.toml")
				writeRawFile(t, p, "[daemon]\nlisten = \"127.0.0.1 :8080\"\n")
				return p
			},
			wantErrIs: []error{ErrInvalidConfig},
		},
	}

	for _, tc := range negativeTests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(tc.setupPath(t))
			assert.Nil(t, cfg)
			require.Error(t, err)
			for _, target := range tc.wantErrIs {
				assert.ErrorIs(t, err, target)
			}
		})
	}
}

func TestSaveAndLoadRoundTrip(t *testing.T) {
	parentDir := filepath.Join(t.TempDir(), "nested-config")
	path := filepath.Join(parentDir, "config.toml")

	cfg := Default()
	cfg.Policy = PolicyConfig{
		DefaultWrite:       PolicyAsk,
		DefaultDestructive: PolicyDeny,
		DefaultSampling:    PolicyDeny,
		StrictDestructive:  true,
		MaxOutputBytes:     8192,
		MaxErrorBytes:      16384,
		ResultCacheTTL:     "15m",
		Servers: map[string]ServerPolicy{
			"fs": {DefaultWrite: PolicyAllow, DefaultDestructive: PolicyAsk, Sampling: PolicyAllow},
		},
		Tools: map[string]string{
			"fs__delete": PolicyDeny,
			"fs__write":  PolicyAllow,
		},
	}
	require.NoError(t, cfg.AddServer("fs", ServerConfig{
		Transport:   TransportStdio,
		Command:     "npx",
		Args:        []string{"-y", "@modelcontextprotocol/server-filesystem", "/workspace"},
		Scope:       ScopeSession,
		Profiles:    []string{"dev", "work"},
		Tags:        []string{"files", "local"},
		Env:         []string{"FS_ROOT", "LOG_LEVEL"},
		MaxInflight: 12,
		ReadOnlyOverrides: []ReadOnlyOverride{
			{Tool: "list_dir", DefinitionHash: testHashUpper},
			{Tool: "stat_file", DefinitionHash: testHashAlt},
		},
	}))
	require.NoError(t, cfg.AddServer("docs.shared_1", ServerConfig{
		Command: "docs-mcp",
		Scope:   ScopeShared,
	}))

	require.NoError(t, Save(path, cfg))

	dirInfo, err := os.Stat(parentDir)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o700, dirInfo)

	fileInfo, err := os.Stat(path)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, fileInfo)
	assertNoTempFiles(t, parentDir)

	loaded, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, cfg, loaded)
	assert.Equal(t, testHashLower, loaded.Servers["fs"].ReadOnlyOverrides[0].DefinitionHash)

	// Verify atomic overwrite updates content and leaves no temp files.
	require.NoError(t, cfg.RemoveServer("docs.shared_1"))
	require.NoError(t, Save(path, cfg))
	assertNoTempFiles(t, parentDir)

	reloaded, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, []string{"fs"}, reloaded.SortedServerNames())

	// Verify saving a zero-policy Config populates default policy on disk.
	zeroPolicyPath := filepath.Join(t.TempDir(), "zero-policy.toml")
	zeroCfg := &Config{
		Servers: map[string]ServerConfig{
			"echo": {Command: "echo"},
		},
	}
	require.NoError(t, Save(zeroPolicyPath, zeroCfg))
	loadedZero, err := Load(zeroPolicyPath)
	require.NoError(t, err)
	assert.Equal(t, DefaultPolicy(), loadedZero.Policy)
	assert.Equal(t, []string{"echo"}, loadedZero.SortedServerNames())
}

func TestSaveAndLoadDaemonAndStrictDestructiveRoundTrip(t *testing.T) {
	t.Run("daemon.listen round-trip persists and trims surrounding whitespace on load", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		cfg := Default()
		cfg.Daemon = DaemonConfig{Listen: "127.0.0.1:8765"}

		require.NoError(t, Save(path, cfg))
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Contains(t, string(raw), "[daemon]")
		assert.Contains(t, string(raw), `listen = "127.0.0.1:8765"`)

		loaded, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, cfg, loaded)
		assert.Equal(t, "127.0.0.1:8765", loaded.Daemon.Listen)

		// Surrounding whitespace in hand-edited TOML is trimmed during Load normalization.
		trimmedPath := filepath.Join(t.TempDir(), "trimmed.toml")
		writeRawFile(t, trimmedPath, "[daemon]\nlisten = \"  [::1]:8765  \"\n")
		trimmedLoaded, err := Load(trimmedPath)
		require.NoError(t, err)
		assert.Equal(t, "[::1]:8765", trimmedLoaded.Daemon.Listen)
	})

	t.Run("empty or whitespace-only DaemonConfig omits [daemon] from saved TOML", func(t *testing.T) {
		for _, listen := range []string{"", "   \t "} {
			path := filepath.Join(t.TempDir(), "config.toml")
			cfg := Default()
			cfg.Daemon = DaemonConfig{Listen: listen}

			require.NoError(t, Save(path, cfg))
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.NotContains(t, string(raw), "[daemon]")
			assert.NotContains(t, string(raw), "listen")

			loaded, err := Load(path)
			require.NoError(t, err)
			assert.Empty(t, loaded.Daemon.Listen)
		}
	})

	t.Run("per-server strict_destructive round-trip preserves true false and nil", func(t *testing.T) {
		for _, globalStrict := range []bool{false, true} {
			t.Run(fmt.Sprintf("global_strict=%t", globalStrict), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.toml")
				cfg := Default()
				cfg.Policy.StrictDestructive = globalStrict
				cfg.Policy.Servers = map[string]ServerPolicy{
					"a": {StrictDestructive: new(true)},
					"b": {StrictDestructive: new(false)},
					"c": {DefaultWrite: PolicyAsk},
				}

				require.NoError(t, Save(path, cfg))
				raw, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Contains(t, string(raw), "strict_destructive = true")
				assert.Contains(t, string(raw), "strict_destructive = false")

				loaded, err := Load(path)
				require.NoError(t, err)
				assert.Equal(t, cfg, loaded)

				require.NotNil(t, loaded.Policy.Servers["a"].StrictDestructive)
				assert.True(t, *loaded.Policy.Servers["a"].StrictDestructive)

				require.NotNil(t, loaded.Policy.Servers["b"].StrictDestructive)
				assert.False(t, *loaded.Policy.Servers["b"].StrictDestructive)

				assert.Nil(t, loaded.Policy.Servers["c"].StrictDestructive)

				assert.True(t, loaded.Policy.EffectiveStrictDestructive("a"))
				assert.False(t, loaded.Policy.EffectiveStrictDestructive("b"))
				assert.Equal(t, globalStrict, loaded.Policy.EffectiveStrictDestructive("c"))
				assert.Equal(t, globalStrict, loaded.Policy.EffectiveStrictDestructive("unknown"))
			})
		}
	})
}

func TestSaveNegative(t *testing.T) {
	t.Run("empty path rejected", func(t *testing.T) {
		assert.ErrorIs(t, Save("", Default()), ErrInvalidConfig)
	})

	t.Run("nil config rejected", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		require.ErrorIs(t, Save(path, nil), ErrInvalidConfig)
		_, statErr := os.Stat(path)
		assert.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("invalid config rejected without writing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "should-not-exist", "config.toml")
		cfg := Default()
		cfg.Servers["bad"] = ServerConfig{Command: "echo", Scope: ScopeShared, Env: []string{"FOO"}}

		err := Save(path, cfg)
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.ErrorIs(t, err, ErrInvalidServer)

		_, statErr := os.Stat(filepath.Dir(path))
		assert.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("invalid policy rejected without writing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "should-not-exist-policy", "config.toml")
		cfg := Default()
		cfg.Policy.ResultCacheTTL = "-1m"

		err := Save(path, cfg)
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.ErrorIs(t, err, ErrInvalidPolicy)

		_, statErr := os.Stat(filepath.Dir(path))
		assert.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("invalid daemon.listen rejected without writing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "should-not-exist-daemon", "config.toml")
		cfg := Default()
		cfg.Daemon.Listen = "0.0.0.0:8080"

		err := Save(path, cfg)
		require.ErrorIs(t, err, ErrInvalidConfig)

		_, statErr := os.Stat(filepath.Dir(path))
		assert.ErrorIs(t, statErr, os.ErrNotExist)
	})

	t.Run("parent path is regular file", func(t *testing.T) {
		blocker := filepath.Join(t.TempDir(), "file-as-dir")
		writeRawFile(t, blocker, "not a dir")

		err := Save(filepath.Join(blocker, "config.toml"), Default())
		assert.Error(t, err)
	})

	t.Run("target path is existing directory cleans up temp file", func(t *testing.T) {
		root := t.TempDir()
		targetDir := filepath.Join(root, "config.toml")
		require.NoError(t, os.Mkdir(targetDir, 0o700))

		err := Save(targetDir, Default())
		require.Error(t, err)
		assertNoTempFiles(t, root)
	})

	t.Run("read-only parent directory fails temp creation", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("Windows directory mode bits do not restrict writes")
		}
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory write permissions")
		}
		roDir := filepath.Join(t.TempDir(), "readonly")
		require.NoError(t, os.Mkdir(roDir, 0o500))
		t.Cleanup(func() {
			_ = os.Chmod(roDir, 0o700)
		})

		err := Save(filepath.Join(roDir, "config.toml"), Default())
		assert.Error(t, err)
	})
}

func TestUpdate(t *testing.T) {
	t.Run("creates, updates, and persists config", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "cfg", "config.toml")

		updated, err := Update(path, func(cfg *Config) error {
			return cfg.AddServer("alpha", ServerConfig{Command: "echo"})
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"alpha"}, updated.SortedServerNames())
		assert.Equal(t, DefaultMaxInflight, updated.Servers["alpha"].MaxInflight)

		updated, err = Update(path, func(cfg *Config) error {
			if err := cfg.AddServer("beta", ServerConfig{Command: "cat", Scope: ScopeShared}); err != nil {
				return err
			}
			return cfg.RemoveServer("alpha")
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"beta"}, updated.SortedServerNames())

		loaded, err := Load(path)
		require.NoError(t, err)
		assert.Equal(t, updated, loaded)
	})

	t.Run("negative cases leave existing file untouched", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		initial := Default()
		require.NoError(t, initial.AddServer("keep", ServerConfig{Command: "echo"}))
		require.NoError(t, Save(path, initial))

		sentinel := errors.New("abort mutation")
		cases := []struct {
			name    string
			target  string
			fn      func(*Config) error
			wantErr []error
		}{
			{
				name:    "empty path",
				target:  "",
				fn:      func(*Config) error { return nil },
				wantErr: []error{ErrInvalidConfig},
			},
			{
				name:    "nil callback",
				target:  path,
				fn:      nil,
				wantErr: []error{ErrInvalidConfig},
			},
			{
				name:   "callback error aborts write",
				target: path,
				fn: func(cfg *Config) error {
					_ = cfg.RemoveServer("keep")
					return sentinel
				},
				wantErr: []error{sentinel},
			},
			{
				name:   "invalid mutation rejected before write",
				target: path,
				fn: func(cfg *Config) error {
					cfg.Servers["invalid"] = ServerConfig{Command: "echo", MaxInflight: -5}
					return nil
				},
				wantErr: []error{ErrInvalidConfig, ErrInvalidServer},
			},
			{
				name:   "invalid policy mutation rejected before write",
				target: path,
				fn: func(cfg *Config) error {
					cfg.Policy.DefaultWrite = "yolo"
					return nil
				},
				wantErr: []error{ErrInvalidConfig, ErrInvalidPolicy},
			},
			{
				name:   "invalid daemon.listen mutation rejected before write",
				target: path,
				fn: func(cfg *Config) error {
					cfg.Daemon.Listen = "0.0.0.0:8080"
					return nil
				},
				wantErr: []error{ErrInvalidConfig},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := Update(tc.target, tc.fn)
				for _, target := range tc.wantErr {
					require.ErrorIs(t, err, target)
				}
				loaded, loadErr := Load(path)
				require.NoError(t, loadErr)
				assert.Equal(t, []string{"keep"}, loaded.SortedServerNames())
			})
		}
	})

	t.Run("fails when parent path is a file", func(t *testing.T) {
		blocker := filepath.Join(t.TempDir(), "blocker")
		writeRawFile(t, blocker, "x")

		_, err := Update(filepath.Join(blocker, "config.toml"), func(*Config) error { return nil })
		assert.Error(t, err)
	})

	t.Run("fails when existing config is malformed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.toml")
		writeRawFile(t, path, "[broken")

		_, err := Update(path, func(*Config) error { return nil })
		assert.ErrorIs(t, err, ErrInvalidConfig)
	})
}

func TestUpdateConcurrentSerialization(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent", "config.toml")
	const workers = 16

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("srv-%02d", idx)
			_, err := Update(path, func(cfg *Config) error {
				return cfg.AddServer(name, ServerConfig{Command: "echo", Args: []string{name}})
			})
			if err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}

	loaded, err := Load(path)
	require.NoError(t, err)
	assert.Len(t, loaded.Servers, workers)
	for i := range workers {
		name := fmt.Sprintf("srv-%02d", i)
		assert.Contains(t, loaded.Servers, name)
	}
	assertNoTempFiles(t, filepath.Dir(path))
}
