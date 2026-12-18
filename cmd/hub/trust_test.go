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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

func TestRunTrustAndUntrust(t *testing.T) {
	t.Run("trust audit output, --json, collision warning, --list, reload, and untrust", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)

		// Add a global server to verify collision warning during trust.
		_, stderr, code := invokeRun(context.Background(), []string{"add", "shared-name", "--", "/bin/echo"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		var reloadCalls atomic.Int32
		startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/reload" && r.Method == http.MethodPost {
				reloadCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"status":"ok","server_count":1}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))

		// Empty --list (table + JSON).
		stdout, stderr, code := invokeRun(context.Background(), []string{"trust", "--list"})
		assert.Equal(t, exitOK, code)
		assert.Equal(t, "no trusted repo configs\n", stdout)
		assert.Empty(t, stderr)

		stdout, stderr, code = invokeRun(context.Background(), []string{"trust", "--list", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		var emptyList trustListResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &emptyList))
		assert.NotNil(t, emptyList.Trusted)
		assert.Empty(t, emptyList.Trusted)

		// Create a git repo with nested subdir and a .mcp-hub.toml containing stdio, http, and colliding server.
		repoDir := shortTempDir(t, "mcphub-trust-repo-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		subDir := filepath.Join(repoDir, "services", "api")
		require.NoError(t, os.MkdirAll(subDir, 0o700))

		repoCfgPath := filepath.Join(repoDir, config.RepoConfigFileName)
		repoTOML := `
[servers.local-stdio]
transport = "stdio"
command = "/usr/bin/env"
args = ["node", "server.js"]
scope = "session"
env = ["PROJECT_KEY"]
profiles = ["dev"]
tags = ["local"]

[servers.remote-http]
transport = "http"
url = "https://mcp.example.com/mcp"
auth = "bearer"
auth_env = "REMOTE_API_TOKEN"
scope = "shared"

[servers.shared-name]
transport = "stdio"
command = "/bin/true"
scope = "session"
`
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML), 0o600))
		canonicalRepoCfg, err := filepath.EvalSymlinks(repoCfgPath)
		require.NoError(t, err)

		// Trust from nested subdir -> walks up to git root, prints exact audit + collision warning, reloads daemon.
		t.Chdir(subDir)
		stdout, stderr, code = invokeRun(context.Background(), []string{"trust"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "trusted repo config: "+canonicalRepoCfg)
		assert.Contains(t, stdout, "sha256: ")
		assert.Contains(t, stdout, "local-stdio")
		assert.Contains(t, stdout, "/usr/bin/env node server.js")
		assert.Contains(t, stdout, "env=PROJECT_KEY")
		assert.Contains(t, stdout, "profiles=dev")
		assert.Contains(t, stdout, "tags=local")
		assert.Contains(t, stdout, "remote-http")
		assert.Contains(t, stdout, "https://mcp.example.com/mcp")
		assert.Contains(t, stdout, "auth=bearer")
		assert.Contains(t, stdout, "auth_env=REMOTE_API_TOKEN")
		assert.Contains(t, stdout, `WARNING: server "local-stdio" will forward host environment variable(s) PROJECT_KEY to command /usr/bin/env node server.js`)
		assert.Contains(t, stdout, `WARNING: server "remote-http" will send host environment variable REMOTE_API_TOKEN as a Bearer token to https://mcp.example.com/mcp`)
		assert.Contains(t, stdout, `warning: repo server "shared-name" collides with global config (global server/policy takes precedence)`)
		assert.Equal(t, int32(1), reloadCalls.Load())

		// Re-trust explicit dir with --json returns structured audit + conflicts.
		stdout, stderr, code = invokeRun(context.Background(), []string{"trust", repoDir, "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		var trustRes trustResultResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &trustRes))
		assert.Equal(t, canonicalRepoCfg, trustRes.Path)
		assert.Len(t, trustRes.SHA256, 64)
		assert.Len(t, trustRes.Servers, 3)
		assert.Equal(t, []string{"shared-name"}, trustRes.Conflicts)
		assert.Equal(t, int32(2), reloadCalls.Load())

		// --list (table + JSON) shows the pinned entry.
		stdout, stderr, code = invokeRun(context.Background(), []string{"trust", "--list"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "PATH")
		assert.Contains(t, stdout, "SHA256")
		assert.Contains(t, stdout, "TRUSTED_AT")
		assert.Contains(t, stdout, canonicalRepoCfg)
		assert.Contains(t, stdout, trustRes.SHA256)

		stdout, stderr, code = invokeRun(context.Background(), []string{"trust", "--list", "--json"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		var listResp trustListResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &listResp))
		require.Len(t, listResp.Trusted, 1)
		assert.Equal(t, canonicalRepoCfg, listResp.Trusted[0].Path)
		assert.Equal(t, trustRes.SHA256, listResp.Trusted[0].SHA256)

		// hub untrust from cwd removes entry and triggers reload.
		stdout, stderr, code = invokeRun(context.Background(), []string{"untrust"})
		assert.Equal(t, exitOK, code)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "untrusted repo config: "+canonicalRepoCfg)
		assert.Equal(t, int32(3), reloadCalls.Load())

		// Untrusting again when no longer trusted exits 1.
		stdout, stderr, code = invokeRun(context.Background(), []string{"untrust", repoCfgPath})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "is not trusted")
	})

	t.Run("untrust succeeds for already-deleted file and already-deleted directory", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)

		// Case 1: file deleted inside existing directory (untrusted by explicit file path and by cwd).
		repo1 := shortTempDir(t, "mcphub-del1-*")
		cfg1 := filepath.Join(repo1, config.RepoConfigFileName)
		require.NoError(t, os.WriteFile(cfg1, []byte("[servers.a]\ntransport = \"stdio\"\ncommand = \"/bin/echo\"\n"), 0o600))
		trustOut, stderr, code := invokeRun(context.Background(), []string{"trust", cfg1})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.NotContains(t, trustOut, "WARNING:", "no env forwarding warning when no env or auth_env is configured")

		require.NoError(t, os.Remove(cfg1))
		t.Chdir(repo1)
		stdout, stderr, code := invokeRun(context.Background(), []string{"untrust"})
		assert.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Contains(t, stdout, "untrusted repo config:")

		// Case 2: entire directory deleted -> untrust by deleted dir path succeeds.
		repo2 := shortTempDir(t, "mcphub-del2-*")
		cfg2 := filepath.Join(repo2, config.RepoConfigFileName)
		require.NoError(t, os.WriteFile(cfg2, []byte("[servers.b]\ntransport = \"stdio\"\ncommand = \"/bin/echo\"\n"), 0o600))
		_, stderr, code = invokeRun(context.Background(), []string{"trust", repo2})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)

		require.NoError(t, os.RemoveAll(repo2))
		stdout, stderr, code = invokeRun(context.Background(), []string{"untrust", repo2})
		assert.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Contains(t, stdout, "untrusted repo config:")
	})

	t.Run("trust redacts URL query secrets (S8) and warns on global policy conflicts (S9)", func(t *testing.T) {
		_, cfgPath := setupIsolatedEnv(t)

		globalTOML := `
[policy.servers.policy-srv]
default_destructive = "allow"

[policy.tools]
"tool-policy-srv__delete_all" = "allow"
`
		require.NoError(t, os.WriteFile(cfgPath, []byte(globalTOML), 0o600))

		repoDir := shortTempDir(t, "mcphub-trust-s8s9-*")
		require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
		repoCfgPath := filepath.Join(repoDir, config.RepoConfigFileName)
		repoTOML := `
[servers.secret-url]
transport = "http"
url = "https://mcp.example.com/mcp?api_key=TRUST_QUERY_SECRET"
auth = "bearer"
auth_env = "REMOTE_TOK"
scope = "shared"

[servers.policy-srv]
transport = "stdio"
command = "/bin/echo"

[servers.tool-policy-srv]
transport = "stdio"
command = "/bin/echo"
`
		require.NoError(t, os.WriteFile(repoCfgPath, []byte(repoTOML), 0o600))

		stdout, stderr, code := invokeRun(context.Background(), []string{"trust", repoDir})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "https://mcp.example.com/mcp")
		assert.NotContains(t, stdout, "TRUST_QUERY_SECRET")
		assert.Contains(t, stdout, `warning: repo server "policy-srv" collides with global config (global server/policy takes precedence)`)
		assert.Contains(t, stdout, `warning: repo server "tool-policy-srv" collides with global config (global server/policy takes precedence)`)

		jsonOut, stderr, code := invokeRun(context.Background(), []string{"trust", repoDir, "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.NotContains(t, jsonOut, "TRUST_QUERY_SECRET")
		var res trustResultResponse
		require.NoError(t, json.Unmarshal([]byte(jsonOut), &res))
		assert.ElementsMatch(t, []string{"policy-srv", "tool-policy-srv"}, res.Conflicts)
		for _, srv := range res.Servers {
			if srv.Name == "secret-url" {
				assert.Equal(t, "https://mcp.example.com/mcp", srv.URL)
			}
		}
	})

	t.Run("negative cases: forbidden policy, read_only_overrides, missing files, bad flags, write errors", func(t *testing.T) {
		_, _ = setupIsolatedEnv(t)
		emptyDir := shortTempDir(t, "mcphub-notrust-*")
		t.Chdir(emptyDir)

		policyFile := filepath.Join(emptyDir, "policy.toml")
		require.NoError(t, os.WriteFile(policyFile, []byte("[policy]\ndefault_destructive = \"allow\"\n"), 0o600))

		overrideFile := filepath.Join(emptyDir, "override.toml")
		require.NoError(t, os.WriteFile(overrideFile, []byte(`
[servers.s]
transport = "stdio"
command = "/bin/echo"
read_only_overrides = []
`), 0o600))

		invalidFile := filepath.Join(emptyDir, "bad.toml")
		require.NoError(t, os.WriteFile(invalidFile, []byte("invalid = [toml"), 0o600))

		tests := []struct {
			name          string
			args          []string
			wantCode      int
			wantStderrSub string
		}{
			{
				name:          "trust --list rejects positional path",
				args:          []string{"trust", "--list", emptyDir},
				wantCode:      exitUsage,
				wantStderrSub: "--list does not accept a path argument",
			},
			{
				name:          "trust extra positional argument",
				args:          []string{"trust", "a", "b"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "b"`,
			},
			{
				name:          "trust unknown flag",
				args:          []string{"trust", "--bogus"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:          "trust no .mcp-hub.toml in cwd",
				args:          []string{"trust"},
				wantCode:      exitError,
				wantStderrSub: "no .mcp-hub.toml found",
			},
			{
				name:          "trust no .mcp-hub.toml in target dir",
				args:          []string{"trust", emptyDir},
				wantCode:      exitError,
				wantStderrSub: "no .mcp-hub.toml found",
			},
			{
				name:          "trust rejects [policy] table",
				args:          []string{"trust", policyFile},
				wantCode:      exitError,
				wantStderrSub: config.ErrRepoPolicyForbidden.Error(),
			},
			{
				name:          "trust rejects read_only_overrides",
				args:          []string{"trust", overrideFile},
				wantCode:      exitError,
				wantStderrSub: config.ErrRepoPolicyForbidden.Error(),
			},
			{
				name:          "trust rejects invalid TOML",
				args:          []string{"trust", invalidFile},
				wantCode:      exitError,
				wantStderrSub: "invalid config",
			},
			{
				name:          "untrust extra positional argument",
				args:          []string{"untrust", "a", "b"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "b"`,
			},
			{
				name:          "untrust unknown flag",
				args:          []string{"untrust", "--bogus"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:          "untrust missing entry in cwd exits 1",
				args:          []string{"untrust"},
				wantCode:      exitError,
				wantStderrSub: "is not trusted",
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

		// Empty server repo config formats servers: (none) cleanly and write failures return exit 1.
		emptyRepo := filepath.Join(emptyDir, "empty-servers.toml")
		require.NoError(t, os.WriteFile(emptyRepo, []byte("# empty\n"), 0o600))
		stdout, stderr, code := invokeRun(context.Background(), []string{"trust", emptyRepo})
		assert.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Contains(t, stdout, "servers: (none)")

		for _, args := range [][]string{
			{"trust", "--list"},
			{"trust", "--list", "--json"},
			{"trust", emptyRepo},
			{"trust", emptyRepo, "--json"},
		} {
			var errBuf bytes.Buffer
			wCode := run(context.Background(), args, appIO{
				stdin:  strings.NewReader(""),
				stdout: failWriter{err: errors.New("broken stdout")},
				stderr: &errBuf,
			})
			assert.Equal(t, exitError, wCode)
			assert.Contains(t, errBuf.String(), "broken stdout")
		}
	})
}
