package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const (
	smokeVersion            = "smoke-1.0.0"
	smokeStdioServer        = "smoke-list"
	smokeHTTPServer         = "remote-api"
	smokeEnvVar             = "API_SECRET"
	smokeInlineSecret       = "smoke-inline-secret-value"
	smokeBearerEnvVar       = "REMOTE_API_TOKEN"
	smokeInlineBearerToken  = "smoke-inline-bearer-token"
	smokeRuntimeBearerToken = "smoke-runtime-bearer-valid"
)

type smokeHarness struct {
	hubBin     string
	runtimeDir string
	homeDir    string
	workDir    string
	cfgPath    string
	cacheDir   string
	authDir    string
	imported   bool
	synced     bool
}

func resolveSmokeHubBinary(t *testing.T) string {
	t.Helper()
	if envBin := strings.TrimSpace(os.Getenv("HUB_BIN")); envBin != "" {
		absBin, err := filepath.Abs(envBin)
		require.NoError(t, err)
		info, err := os.Stat(absBin)
		require.NoError(t, err, "HUB_BIN %q must exist", absBin)
		require.True(t, info.Mode().IsRegular(), "HUB_BIN %q must be a regular file", absBin)
		if runtime.GOOS != "windows" { // no execute bit there
			require.NotZero(t, info.Mode()&0o111, "HUB_BIN %q must be executable", absBin)
		}
		return absBin
	}
	return buildHubBinary(t, smokeVersion)
}

func newSmokeHarness(t *testing.T, hubBin string) *smokeHarness {
	t.Helper()
	// Keep runtimeDir short under /tmp to stay well below macOS's 104-byte sun_path limit.
	runtimeDir := testutil.ShortTempDir(t, "mcphub-*")
	homeDir := testutil.ShortTempDir(t, "mcphub-home-*")
	workDir := testutil.ShortTempDir(t, "mcphub-work-*")
	// Registered after all ShortTempDir cleanups so LIFO teardown stops any daemon
	// before runtimeDir, homeDir, or workDir are removed.
	t.Cleanup(func() {
		stopDaemonInDir(t, runtimeDir)
	})
	return &smokeHarness{
		hubBin:     hubBin,
		runtimeDir: runtimeDir,
		homeDir:    homeDir,
		workDir:    workDir,
		cfgPath:    filepath.Join(runtimeDir, "config.toml"),
		cacheDir:   filepath.Join(runtimeDir, "cache"),
		authDir:    filepath.Join(runtimeDir, "auth"),
	}
}

func (h *smokeHarness) env(extra ...string) []string {
	env := make([]string, 0, len(os.Environ())+9+len(extra))
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "HOME=") ||
			strings.HasPrefix(entry, "USERPROFILE=") ||
			strings.HasPrefix(entry, "XDG_") ||
			strings.HasPrefix(entry, config.EnvConfigPath+"=") ||
			strings.HasPrefix(entry, config.EnvRuntimeDir+"=") ||
			strings.HasPrefix(entry, config.EnvCacheDir+"=") ||
			strings.HasPrefix(entry, config.EnvAuthDir+"=") ||
			strings.HasPrefix(entry, smokeEnvVar+"=") ||
			strings.HasPrefix(entry, smokeBearerEnvVar+"=") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env, testutil.HomeEnv(h.homeDir)...)
	env = append(env,
		"XDG_CONFIG_HOME="+filepath.Join(h.homeDir, ".config"),
		"XDG_CACHE_HOME="+h.cacheDir,
		"XDG_DATA_HOME="+h.authDir,
		"XDG_RUNTIME_DIR="+h.runtimeDir,
		config.EnvConfigPath+"="+h.cfgPath,
		config.EnvRuntimeDir+"="+h.runtimeDir,
		config.EnvCacheDir+"="+h.cacheDir,
		config.EnvAuthDir+"="+h.authDir,
	)
	return append(env, extra...)
}

func (h *smokeHarness) runHub(t *testing.T, extraEnv []string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, h.hubBin, args...)
	cmd.Dir = h.workDir
	cmd.Env = h.env(extraEnv...)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf

	err := cmd.Run()
	if err == nil {
		return outBuf.String(), errBuf.String(), 0
	}
	require.NoError(t, ctx.Err(), "hub %v timed out; stderr: %s", args, errBuf.String())
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "unexpected error running hub %v: %v (stderr: %s)", args, err, errBuf.String())
	return outBuf.String(), errBuf.String(), exitErr.ExitCode()
}

func (h *smokeHarness) startListenDaemon(
	t *testing.T,
	extraEnv []string,
) (health *daemon.HealthResponse, stdoutBuf, stderrBuf *e2eLockedBuffer, stopDaemon func() error) {
	t.Helper()
	stdoutBuf = &e2eLockedBuffer{}
	stderrBuf = &e2eLockedBuffer{}

	cmd := exec.CommandContext(context.Background(), h.hubBin, "daemon", "--listen", "127.0.0.1:0")
	cmd.Dir = h.workDir
	cmd.Env = h.env(extraEnv...)
	cmd.Stdout = stdoutBuf
	cmd.Stderr = stderrBuf
	require.NoError(t, cmd.Start())

	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()

	stopDaemon = makeGracefulStop(cmd, done, &waitErr)
	t.Cleanup(func() {
		_ = stopDaemon()
	})

	health = waitForListenDaemonHealth(t, h.runtimeDir, done, &waitErr, stderrBuf)
	return health, stdoutBuf, stderrBuf, stopDaemon
}

func waitForListenDaemonHealth(
	t *testing.T,
	runtimeDir string,
	done <-chan struct{},
	waitErr *error,
	stderrBuf *e2eLockedBuffer,
) *daemon.HealthResponse {
	t.Helper()
	udsClient := daemon.NewClient(config.SocketPath(runtimeDir))
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()

	for {
		if hr := probeListenDaemonHealth(udsClient); hr != nil {
			return hr
		}
		select {
		case <-done:
			require.FailNowf(t, "daemon --listen exited before becoming healthy", "err=%v\nstderr:\n%s", *waitErr, stderrBuf.String())
		case <-deadline.C:
			require.FailNowf(t, "daemon --listen did not become healthy", "stderr:\n%s", stderrBuf.String())
		case <-ticker.C:
		}
	}
}

func probeListenDaemonHealth(client *daemon.Client) *daemon.HealthResponse {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	hr, err := client.Health(ctx)
	if err != nil || hr.Status != "ok" || hr.HTTPListenAddr == "" {
		return nil
	}
	return hr
}

func makeGracefulStop(cmd *exec.Cmd, done <-chan struct{}, waitErr *error) func() error {
	var (
		stopOnce sync.Once
		stopErr  error
	)
	return func() error {
		stopOnce.Do(func() {
			select {
			case <-done:
				stopErr = *waitErr
				return
			default:
			}
			if cmd.Process != nil {
				_ = testutil.StopProcess(cmd.Process)
			}
			timer := time.NewTimer(10 * time.Second)
			defer timer.Stop()
			select {
			case <-done:
				if testutil.CanStopGracefully { // else the exit status is our own termination
					stopErr = *waitErr
				}
			case <-timer.C:
				if cmd.Process != nil {
					_ = cmd.Process.Kill()
				}
				<-done
				if *waitErr != nil {
					stopErr = fmt.Errorf("daemon did not exit within 10s after SIGTERM: %w", *waitErr)
				} else {
					stopErr = errors.New("daemon did not exit within 10s after SIGTERM")
				}
			}
		})
		return stopErr
	}
}

func assertNoSmokeSecrets(t *testing.T, content string) {
	t.Helper()
	assert.NotContains(t, content, smokeInlineSecret)
	assert.NotContains(t, content, smokeInlineBearerToken)
	assert.NotContains(t, content, smokeRuntimeBearerToken)
}

func assertHubdLogRedacted(t *testing.T, runtimeDir string) {
	t.Helper()
	raw, err := os.ReadFile(config.LogPath(runtimeDir))
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	require.NoError(t, err)
	assertNoSmokeSecrets(t, string(raw))
}

func seedSmokeHomeConfigs(t *testing.T, homeDir, mockBin, httpEndpoint string) {
	t.Helper()
	claudeDoc, err := json.MarshalIndent(map[string]any{
		"mcpServers": map[string]any{
			smokeStdioServer: map[string]any{
				"command": mockBin,
				"args":    []string{e2eMockFlag, "m5", "--tag", "smoke"},
				"env": map[string]string{
					smokeEnvVar: smokeInlineSecret,
				},
			},
		},
	}, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(homeDir, ".claude.json"), claudeDoc, 0o600))

	codexDir := filepath.Join(homeDir, ".codex")
	require.NoError(t, os.MkdirAll(codexDir, 0o700))
	codexTOML := fmt.Sprintf(`[mcp_servers.%s]
command = %q
args = [%q, "m5", "--tag", "dup"]

[mcp_servers.%s]
url = %q

[mcp_servers.%s.http_headers]
Authorization = "Bearer %s"
`, smokeStdioServer, mockBin, e2eMockFlag, smokeHTTPServer, httpEndpoint, smokeHTTPServer, smokeInlineBearerToken)
	require.NoError(t, os.WriteFile(filepath.Join(codexDir, "config.toml"), []byte(codexTOML), 0o600))
}

func TestCLISmokeRegression(t *testing.T) {
	hubBin := resolveSmokeHubBinary(t)
	// Always execute the compiled test binary for mock MCP subprocesses even when
	// HUB_BIN points at the production ./bin/hub binary.
	mockBin, err := os.Executable()
	require.NoError(t, err)

	bearerSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
		AuthMode:     config.AuthBearer,
		BearerToken:  smokeRuntimeBearerToken,
		Tag:          "smoke-http",
		PingPlainTag: true,
	})

	h := newSmokeHarness(t, hubBin)
	seedSmokeHomeConfigs(t, h.homeDir, mockBin, bearerSrv.Endpoint())

	t.Run("version", func(t *testing.T) {
		runSmokeVersion(t, h)
	})
	t.Run("import dry-run", func(t *testing.T) {
		runSmokeImportDryRun(t, h)
	})
	if !t.Run("import and ls", func(t *testing.T) {
		runSmokeImportAndLs(t, h, bearerSrv.Endpoint())
	}) {
		return
	}
	if !t.Run("sync", func(t *testing.T) {
		runSmokeSync(t, h)
	}) {
		return
	}
	if !t.Run("discover schema and call", func(t *testing.T) {
		runSmokeDiscoverSchemaCall(t, h)
	}) {
		return
	}
	t.Run("daemon listen loopback HTTP", func(t *testing.T) {
		runSmokeLoopbackHTTPDaemon(t, h)
	})
}

func runSmokeVersion(t *testing.T, h *smokeHarness) {
	t.Helper()

	stdout, stderr, code := h.runHub(t, nil, "version")
	assert.Equal(t, exitOK, code)
	assert.Empty(t, stderr)
	assert.True(t, strings.HasPrefix(stdout, "hub "), "expected version prefix, got %q", stdout)

	jsonOut, jsonErr, jsonCode := h.runHub(t, nil, "version", "--json")
	assert.Equal(t, exitOK, jsonCode)
	assert.Empty(t, jsonErr)
	var resp versionResponse
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &resp))
	assert.NotEmpty(t, resp.Version)
	assert.Equal(t, "hub "+resp.Version+"\n", stdout)
	if strings.TrimSpace(os.Getenv("HUB_BIN")) == "" {
		assert.Equal(t, smokeVersion, resp.Version)
	}

	badOut, badErr, badCode := h.runHub(t, nil, "version", "--unknown-flag")
	assert.Equal(t, exitUsage, badCode)
	assert.Empty(t, badOut)
	assert.Contains(t, badErr, "flag provided but not defined")
}

func runSmokeImportDryRun(t *testing.T, h *smokeHarness) {
	t.Helper()

	stdout, stderr, code := h.runHub(t, nil, "import", "--dry-run")
	assert.Equal(t, exitOK, code, "stderr: %s", stderr)
	assert.Empty(t, stderr)
	assert.Contains(t, stdout, "dry run: would import 2 server(s) (skipped 1)")
	assert.Contains(t, stdout, smokeStdioServer)
	assert.Contains(t, stdout, smokeHTTPServer)
	assert.Contains(t, stdout, "auth=bearer, auth_env="+smokeBearerEnvVar)
	assert.Contains(t, stdout, "already imported from earlier source")
	assert.Contains(t, stdout, "stripped inline env values for "+smokeEnvVar)
	assert.Contains(t, stdout, "security:")
	assert.Contains(t, stdout, "stripped inline Bearer token from Authorization header; set "+smokeBearerEnvVar)
	assertNoSmokeSecrets(t, stdout+stderr)

	_, statErr := os.Stat(h.cfgPath)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func runSmokeImportAndLs(t *testing.T, h *smokeHarness, httpEndpoint string) {
	t.Helper()

	stdout, stderr, code := h.runHub(t, nil, "import")
	require.Equal(t, exitOK, code, "stderr: %s", stderr)
	assert.Empty(t, stderr)
	assert.Contains(t, stdout, "imported 2 server(s) (skipped 1)")
	assertNoSmokeSecrets(t, stdout+stderr)

	info, err := os.Stat(h.cfgPath)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, info)

	rawCfg, err := os.ReadFile(h.cfgPath)
	require.NoError(t, err)
	assertNoSmokeSecrets(t, string(rawCfg))

	cfg, err := config.Load(h.cfgPath)
	require.NoError(t, err)
	require.Contains(t, cfg.Servers, smokeStdioServer)
	require.Contains(t, cfg.Servers, smokeHTTPServer)
	assert.Equal(t, []string{smokeEnvVar}, cfg.Servers[smokeStdioServer].Env)
	assert.Equal(t, config.AuthBearer, cfg.Servers[smokeHTTPServer].Auth)
	assert.Equal(t, smokeBearerEnvVar, cfg.Servers[smokeHTTPServer].AuthEnv)
	assert.Equal(t, httpEndpoint, cfg.Servers[smokeHTTPServer].URL)

	// Re-running import must be idempotent with zero new servers imported.
	reOut, reErr, reCode := h.runHub(t, nil, "import")
	assert.Equal(t, exitOK, reCode, "stderr: %s", reErr)
	assert.Empty(t, reErr)
	assert.Contains(t, reOut, "imported 0 server(s)")
	assertNoSmokeSecrets(t, reOut+reErr)

	verifySmokeLs(t, h)
	h.imported = true
}

func verifySmokeLs(t *testing.T, h *smokeHarness) {
	t.Helper()

	lsOut, lsErr, lsCode := h.runHub(t, nil, "ls")
	assert.Equal(t, exitOK, lsCode, "stderr: %s", lsErr)
	assert.Empty(t, lsErr)
	assert.Contains(t, lsOut, smokeStdioServer)
	assert.Contains(t, lsOut, smokeHTTPServer)
	assert.Contains(t, lsOut, "stopped")

	lsJSON, lsJSONErr, lsJSONCode := h.runHub(t, nil, "ls", "--json")
	assert.Equal(t, exitOK, lsJSONCode, "stderr: %s", lsJSONErr)
	assert.Empty(t, lsJSONErr)
	var lsResp daemon.ServersResponse
	require.NoError(t, json.Unmarshal([]byte(lsJSON), &lsResp))
	assert.Len(t, lsResp.Servers, 2)
}

func runSmokeSync(t *testing.T, h *smokeHarness) {
	t.Helper()
	if !h.imported {
		t.Skip("prerequisite smoke stage did not run")
	}

	// Negative: missing Bearer env var fails closed with auth_required and exit 1.
	unauthOut, unauthErr, unauthCode := h.runHub(t, nil, "sync", smokeHTTPServer)
	assert.Equal(t, exitError, unauthCode)
	assert.Empty(t, unauthErr)
	assert.Contains(t, unauthOut, catalog.SyncStatusAuthRequired)
	assert.Contains(t, unauthOut, "AUTH REQUIRED:")
	assert.Contains(t, unauthOut, smokeBearerEnvVar)
	assertNoSmokeSecrets(t, unauthOut+unauthErr)

	// Positive: full sync with Bearer env var indexes both servers and escalates unannotated delete_item.
	authEnv := []string{smokeBearerEnvVar + "=" + smokeRuntimeBearerToken}
	stdout, stderr, code := h.runHub(t, authEnv, "sync")
	require.Equal(t, exitOK, code, "stderr: %s\nstdout: %s", stderr, stdout)
	assert.Empty(t, stderr)
	assert.Contains(t, stdout, "READ/WRITE/DESTRUCTIVE")
	assert.Contains(t, stdout, "1/2/1")
	assert.Contains(t, stdout, "3/0/0")
	assert.Contains(t, stdout, "CANDIDATE read_only_overrides")
	assert.Contains(t, stdout, "[[servers."+smokeStdioServer+".read_only_overrides]]")
	assert.Contains(t, stdout, `tool = "get_summary"`)
	assert.NotContains(t, stdout, `tool = "delete_item"`)
	assertNoSmokeSecrets(t, stdout+stderr)

	catPath := config.CatalogPath(h.cacheDir)
	info, err := os.Stat(catPath)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, info)

	rawCat, err := os.ReadFile(catPath)
	require.NoError(t, err)
	assertNoSmokeSecrets(t, string(rawCat))

	cat, err := catalog.Load(catPath)
	require.NoError(t, err)
	require.Contains(t, cat.Servers, smokeStdioServer)
	require.Contains(t, cat.Servers, smokeHTTPServer)
	assert.Len(t, cat.Servers[smokeStdioServer].Tools, 4)
	assert.Len(t, cat.Servers[smokeHTTPServer].Tools, 3)
	h.synced = true
}

func runSmokeDiscoverSchemaCall(t *testing.T, h *smokeHarness) {
	t.Helper()
	if !h.imported || !h.synced {
		t.Skip("prerequisite smoke stage did not run")
	}
	t.Cleanup(func() {
		stopDaemonInDir(t, h.runtimeDir)
	})

	sockPath := config.SocketPath(h.runtimeDir)
	_, statErr := os.Stat(sockPath)
	require.ErrorIs(t, statErr, os.ErrNotExist)

	authEnv := []string{smokeBearerEnvVar + "=" + smokeRuntimeBearerToken}
	readToolID := smokeStdioServer + "__read_status"
	destructiveToolID := smokeStdioServer + "__delete_item"

	discOut, discErr, discCode := h.runHub(t, authEnv, "discover", "list")
	require.Equal(t, exitOK, discCode, "stderr: %s", discErr)
	assert.Empty(t, discErr)
	assert.Contains(t, discOut, readToolID)
	assert.Contains(t, discOut, "[read]")
	assert.Contains(t, discOut, destructiveToolID)
	assert.Contains(t, discOut, "[destructive]")
	assertNoSmokeSecrets(t, discOut+discErr)

	sockInfo, err := os.Stat(sockPath)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, sockInfo)

	discJSON, discJSONErr, discJSONCode := h.runHub(t, authEnv, "discover", "list", "--json")
	require.Equal(t, exitOK, discJSONCode, "stderr: %s", discJSONErr)
	assert.Empty(t, discJSONErr)
	assertNoSmokeSecrets(t, discJSON+discJSONErr)
	var discResp catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(discJSON), &discResp))
	assertSmokeDiscoverMatches(t, discResp.Matches)

	verifySmokeSchema(t, h, authEnv, readToolID)
	verifySmokeCalls(t, h, authEnv, readToolID, destructiveToolID)
	stopAutoStartedSmokeDaemon(t, h.runtimeDir)
	assertHubdLogRedacted(t, h.runtimeDir)
}

func verifySmokeSchema(t *testing.T, h *smokeHarness, authEnv []string, readToolID string) {
	t.Helper()

	schemaText, schemaTextErr, schemaTextCode := h.runHub(t, authEnv, "schema", readToolID)
	require.Equal(t, exitOK, schemaTextCode, "stderr: %s", schemaTextErr)
	assert.Empty(t, schemaTextErr)
	assert.Contains(t, schemaText, "ID: "+readToolID)
	assert.Contains(t, schemaText, "Tier: read")
	assert.Contains(t, schemaText, "Input Schema:")
	assertNoSmokeSecrets(t, schemaText+schemaTextErr)

	schemaJSON, schemaErr, schemaCode := h.runHub(t, authEnv, "schema", readToolID, "--json")
	require.Equal(t, exitOK, schemaCode, "stderr: %s", schemaErr)
	assert.Empty(t, schemaErr)
	assertNoSmokeSecrets(t, schemaJSON+schemaErr)
	var detail catalog.ToolDetail
	require.NoError(t, json.Unmarshal([]byte(schemaJSON), &detail))
	assert.Equal(t, readToolID, detail.ID)
	assert.Equal(t, guard.TierRead, detail.Tier)
	schemaMap, ok := detail.InputSchema.(map[string]any)
	require.True(t, ok, "expected JSON object input_schema, got %T", detail.InputSchema)
	assert.Equal(t, "object", schemaMap["type"])
	assert.Contains(t, schemaMap, "properties")
	assert.Len(t, detail.DefinitionHash, 64)
	_, hexErr := hex.DecodeString(detail.DefinitionHash)
	require.NoError(t, hexErr)

	// Negative: unknown tool exits 1 with a not-found error.
	missingOut, missingErr, missingCode := h.runHub(t, authEnv, "schema", smokeStdioServer+"__nonexistent")
	assert.Equal(t, exitError, missingCode)
	assert.Empty(t, missingOut)
	assert.Contains(t, missingErr, "not found")
	assertNoSmokeSecrets(t, missingOut+missingErr)
}

func verifySmokeCalls(t *testing.T, h *smokeHarness, authEnv []string, readToolID, destructiveToolID string) {
	t.Helper()

	readOut, readErr, readCode := h.runHub(t, authEnv, "call", readToolID)
	assert.Equal(t, exitOK, readCode, "stderr: %s", readErr)
	assert.Empty(t, readErr)
	assert.Equal(t, "status:smoke\n", readOut)
	assertNoSmokeSecrets(t, readOut+readErr)

	httpOut, httpErr, httpCode := h.runHub(t, authEnv, "call", smokeHTTPServer+"__ping")
	assert.Equal(t, exitOK, httpCode, "stderr: %s", httpErr)
	assert.Empty(t, httpErr)
	assert.Equal(t, "smoke-http\n", httpOut)
	assertNoSmokeSecrets(t, httpOut+httpErr)

	// Negative: default destructive policy denies unannotated destructive-verb tool.
	denyOut, denyErr, denyCode := h.runHub(t, authEnv, "call", destructiveToolID)
	assert.Equal(t, exitError, denyCode)
	assert.Empty(t, denyOut)
	assert.Contains(t, denyErr, "denied")
	assertNoSmokeSecrets(t, denyOut+denyErr)
}

func assertSmokeDiscoverMatches(t *testing.T, matches []catalog.ToolMatch) {
	t.Helper()
	tiersByID := make(map[string]guard.Tier, len(matches))
	for _, m := range matches {
		tiersByID[m.ID] = m.Tier
	}
	assert.Equal(t, guard.TierRead, tiersByID[smokeStdioServer+"__read_status"])
	assert.Equal(t, guard.TierDestructive, tiersByID[smokeStdioServer+"__delete_item"])
}

func stopAutoStartedSmokeDaemon(t *testing.T, runtimeDir string) {
	t.Helper()
	sockPath := config.SocketPath(runtimeDir)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	health, err := daemon.NewClient(sockPath).Health(ctx)
	require.NoError(t, err)
	assert.Equal(t, "ok", health.Status)
	require.Positive(t, health.PID)

	testutil.TerminatePID(health.PID)
	waitForPIDExit(t, health.PID)

	testutil.RequireRemovedOnStop(t, sockPath)
}

func runSmokeLoopbackHTTPDaemon(t *testing.T, h *smokeHarness) {
	t.Helper()
	if !h.imported || !h.synced {
		t.Skip("prerequisite smoke stage did not run")
	}

	authEnv := []string{smokeBearerEnvVar + "=" + smokeRuntimeBearerToken}
	health, stdoutBuf, stderrBuf, stopDaemon := h.startListenDaemon(t, authEnv)

	require.NotEmpty(t, health.HTTPListenAddr)
	assert.Equal(t, config.HTTPTokenPath(h.runtimeDir), health.HTTPTokenPath)
	token := readE2EHTTPToken(t, health.HTTPTokenPath)

	require.Eventually(t, func() bool {
		logs := stderrBuf.String()
		return strings.Contains(logs, health.HTTPListenAddr) && strings.Contains(logs, health.HTTPTokenPath)
	}, 2*time.Second, 20*time.Millisecond, "expected daemon stderr to log listen addr and token path; got:\n%s", stderrBuf)
	assert.NotContains(t, stderrBuf.String(), token)
	assertNoSmokeSecrets(t, stderrBuf.String())
	assert.Empty(t, stdoutBuf.String())

	verifyE2ELoopbackSecurity(t, health.HTTPListenAddr, token)
	verifySmokeLoopbackMCPClient(t, health.HTTPListenAddr, token)

	require.NoError(t, stopDaemon())

	testutil.RequireRemovedOnStop(t, config.SocketPath(h.runtimeDir))
	testutil.RequireRemovedOnStop(t, health.HTTPTokenPath)
	assert.NotContains(t, stderrBuf.String(), token)
	assert.NotContains(t, stdoutBuf.String(), token)
	assertNoSmokeSecrets(t, stderrBuf.String()+stdoutBuf.String())
	assertHubdLogRedacted(t, h.runtimeDir)
}

func verifySmokeLoopbackMCPClient(t *testing.T, addr, token string) {
	t.Helper()
	sess, closeSess := connectE2EStreamableMCP(t, "http://"+addr+"/mcp", token, nil)
	defer closeSess()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	listRes, err := sess.ListTools(ctx, nil)
	require.NoError(t, err)
	toolNames := make([]string, 0, len(listRes.Tools))
	for _, tool := range listRes.Tools {
		toolNames = append(toolNames, tool.Name)
	}
	assert.ElementsMatch(t, []string{"discover_tools", "call_read", "call_write", "call_destructive"}, toolNames)

	discRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "discover_tools",
		Arguments: map[string]any{"query": "list"},
	})
	require.NoError(t, err)
	assert.False(t, discRes.IsError)
	var disc catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, discRes)), &disc))
	assertSmokeDiscoverMatches(t, disc.Matches)

	readRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": smokeStdioServer + "__read_status"},
	})
	require.NoError(t, err)
	assert.False(t, readRes.IsError)
	assert.Equal(t, "status:smoke", extractE2EResultText(t, readRes))

	// Negative: call_read rejects destructive tool with TierMismatch guidance.
	mismatchRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": smokeStdioServer + "__delete_item"},
	})
	require.NoError(t, err)
	assert.True(t, mismatchRes.IsError)
	mismatchText := extractE2EResultText(t, mismatchRes)
	assert.Contains(t, mismatchText, "destructive")
	assert.Contains(t, mismatchText, "call_destructive")
	assert.Contains(t, mismatchText, "call_read")
}
