package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
)

const (
	e2eMockFlag        = "--e2e-mock-mcp"
	e2eVersion         = "e2e-1.0.0"
	e2eLegacyProto     = "2025-11-25"
	e2eAllowedEnvName  = "TEST_HUB_VAR"
	e2eUnlistedEnvName = "UNLISTED_SECRET"
)

func TestMain(m *testing.M) {
	if len(os.Args) >= 3 && os.Args[1] == e2eMockFlag {
		os.Exit(runE2EMockMCP(os.Args[2], os.Args[3:]))
	}
	os.Exit(m.Run())
}

type e2eEchoPayload struct {
	PID     int               `json:"pid"`
	Cwd     string            `json:"cwd"`
	Tag     string            `json:"tag"`
	RawArgs string            `json:"raw_args"`
	Env     map[string]string `json:"env"`
}

func runE2EMockMCP(mode string, extra []string) int {
	switch mode {
	case "echo":
		return runEchoMockServer(extra)
	case "legacy":
		return runLegacyMockServer()
	case "malformed-schema":
		return runMalformedSchemaMockServer()
	default:
		_, _ = fmt.Fprintf(os.Stderr, "unknown e2e mock mode: %s\n", mode)
		return 2
	}
}

func runEchoMockServer(extra []string) int {
	tag := "default"
	for i := 0; i < len(extra)-1; i++ {
		if extra[i] == "--tag" {
			tag = extra[i+1]
		}
	}

	falseVal := false
	srv := mcp.NewServer(&mcp.Implementation{Name: "e2e-echo", Version: "1.0.0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "echo",
		Title:       "Echo Process Info",
		Description: "returns server PID, working directory, env, and raw arguments",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"msg": map[string]any{"type": "string"},
			},
		},
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"pid":      map[string]any{"type": "integer"},
				"cwd":      map[string]any{"type": "string"},
				"tag":      map[string]any{"type": "string"},
				"raw_args": map[string]any{"type": "string"},
				"env":      map[string]any{"type": "object"},
			},
			"required": []string{"pid", "cwd", "tag"},
		},
		Annotations: &mcp.ToolAnnotations{
			Title:           "Echo Tool Annotation",
			ReadOnlyHint:    true,
			IdempotentHint:  true,
			DestructiveHint: &falseVal,
			OpenWorldHint:   &falseVal,
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		cwd, _ := os.Getwd()
		envMap := make(map[string]string)
		for _, kv := range os.Environ() {
			if k, v, ok := strings.Cut(kv, "="); ok {
				envMap[k] = v
			}
		}
		payload := e2eEchoPayload{
			PID:     os.Getpid(),
			Cwd:     cwd,
			Tag:     tag,
			RawArgs: string(req.Params.Arguments),
			Env:     envMap,
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: string(raw)}},
			StructuredContent: payload,
		}, nil
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func runLegacyMockServer() int {
	br := bufio.NewReader(os.Stdin)
	line, err := br.ReadBytes('\n')
	if err != nil {
		return 1
	}
	var rpc struct {
		Method string `json:"method"`
	}
	if err := json.Unmarshal(line, &rpc); err == nil && rpc.Method == "server/discover" {
		_, _ = fmt.Fprintln(os.Stderr, "legacy server rejects server/discover")
		_ = os.Stdout.Close()
		return 1
	}

	srv := mcp.NewServer(
		&mcp.Implementation{Name: "e2e-legacy", Version: "1.0.0"},
		&mcp.ServerOptions{SupportedProtocolVersions: []string{e2eLegacyProto}},
	)
	srv.AddTool(&mcp.Tool{
		Name:        "ping",
		Description: "legacy protocol ping",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "legacy-pong:" + strconv.Itoa(os.Getpid())}},
		}, nil
	})

	transport := &mcp.IOTransport{
		Reader: io.NopCloser(io.MultiReader(bytes.NewReader(line), br)),
		Writer: os.Stdout,
	}
	if err := srv.Run(context.Background(), transport); err != nil {
		return 1
	}
	return 0
}

func runMalformedSchemaMockServer() int {
	srv := mcp.NewServer(&mcp.Implementation{Name: "e2e-malformed", Version: "1.0.0"}, nil)
	objSchema := map[string]any{"type": "object"}

	srv.AddTool(&mcp.Tool{
		Name:        "nil_schema",
		Description: "advertises nil inputSchema on wire",
		InputSchema: objSchema,
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "nil-schema-ok"}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "missing_type",
		Description: "advertises inputSchema without type on wire",
		InputSchema: objSchema,
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "missing-type:" + string(req.Params.Arguments)}},
		}, nil
	})

	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if err != nil || method != "tools/list" {
				return res, err
			}
			listRes, ok := res.(*mcp.ListToolsResult)
			if !ok {
				return res, nil
			}
			for _, tool := range listRes.Tools {
				switch tool.Name {
				case "nil_schema":
					tool.InputSchema = nil
				case "missing_type":
					tool.InputSchema = map[string]any{
						"properties": map[string]any{
							"q": map[string]any{"type": "string"},
						},
					}
				}
			}
			return listRes, nil
		}
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

type e2eHarness struct {
	hubBin     string
	runtimeDir string
	cfgPath    string
}

func buildHubBinary(t *testing.T, version string) string {
	t.Helper()
	buildDir := shortTempDir(t, "mcphub-e2e-*")
	binPath := filepath.Join(buildDir, "hub")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "go", "build", "-ldflags", "-X main.Version="+version, "-o", binPath, ".")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "build hub binary failed:\n%s", string(out))
	return binPath
}

func newE2EHarness(t *testing.T, hubBin string) *e2eHarness {
	t.Helper()
	runtimeDir := shortTempDir(t, "mcphub-*")
	// Registered after shortTempDir's RemoveAll so LIFO cleanup stops the daemon first.
	t.Cleanup(func() {
		stopDaemonInDir(t, runtimeDir)
	})
	return &e2eHarness{
		hubBin:     hubBin,
		runtimeDir: runtimeDir,
		cfgPath:    filepath.Join(runtimeDir, "config.toml"),
	}
}

func stopDaemonInDir(t *testing.T, runtimeDir string) {
	t.Helper()
	pid := findDaemonPID(runtimeDir)
	if pid <= 0 {
		return
	}

	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		t.Logf("failed to SIGTERM daemon pid %d: %v", pid, err)
		return
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}

	_ = syscall.Kill(pid, syscall.SIGKILL)
	t.Errorf("daemon pid %d did not exit cleanly after SIGTERM", pid)
}

func findDaemonPID(runtimeDir string) int {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	sockPath := config.SocketPath(runtimeDir)
	if health, err := daemon.NewClient(sockPath).Health(ctx); err == nil && health.PID > 0 {
		return health.PID
	}

	raw, err := os.ReadFile(config.LockPath(runtimeDir))
	if err != nil {
		return 0
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 0 {
		return 0
	}
	return pid
}

func (h *e2eHarness) baseEnv(extra ...string) []string {
	env := make([]string, 0, len(os.Environ())+2+len(extra))
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, config.EnvConfigPath+"=") ||
			strings.HasPrefix(entry, config.EnvRuntimeDir+"=") ||
			strings.HasPrefix(entry, e2eAllowedEnvName+"=") ||
			strings.HasPrefix(entry, e2eUnlistedEnvName+"=") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env,
		config.EnvConfigPath+"="+h.cfgPath,
		config.EnvRuntimeDir+"="+h.runtimeDir,
	)
	env = append(env, extra...)
	return env
}

func (h *e2eHarness) runHub(t *testing.T, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, h.hubBin, args...)
	cmd.Env = h.baseEnv()
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf

	err := cmd.Run()
	if err == nil {
		return outBuf.String(), errBuf.String(), 0
	}
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "unexpected error running hub %v: %v (stderr: %s)", args, err, errBuf.String())
	return outBuf.String(), errBuf.String(), exitErr.ExitCode()
}

func (h *e2eHarness) connectMCP(
	t *testing.T,
	cwd string,
	extraEnv []string,
	stdioArgs ...string,
) (*mcp.ClientSession, func()) {
	t.Helper()
	args := append([]string{"stdio"}, stdioArgs...)
	cmd := exec.CommandContext(context.Background(), h.hubBin, args...)
	cmd.Dir = cwd
	cmd.Env = h.baseEnv(extraEnv...)

	client := mcp.NewClient(&mcp.Implementation{Name: "e2e-mcp-client", Version: "1.0.0"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	session, err := client.Connect(ctx, &mcp.CommandTransport{
		Command:           cmd,
		TerminateDuration: 2 * time.Second,
	}, nil)
	require.NoError(t, err)

	var closed bool
	closeFn := func() {
		if closed {
			return
		}
		closed = true
		_ = session.Close()
	}
	t.Cleanup(closeFn)
	return session, closeFn
}

func decodeEchoResult(t *testing.T, res *mcp.CallToolResult) e2eEchoPayload {
	t.Helper()
	require.NotNil(t, res)
	require.False(t, res.IsError)
	require.NotEmpty(t, res.Content)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok, "expected *mcp.TextContent, got %T", res.Content[0])

	var payload e2eEchoPayload
	require.NoError(t, json.Unmarshal([]byte(tc.Text), &payload))
	return payload
}

func waitForPIDExit(t *testing.T, pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
	}, 5*time.Second, 25*time.Millisecond, "expected process %d to terminate", pid)
}

func evalPath(t *testing.T, p string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(p)
	require.NoError(t, err)
	return resolved
}

func TestE2E(t *testing.T) {
	hubBin := buildHubBinary(t, e2eVersion)
	mockBin := os.Args[0]

	t.Run("CLI management, autostart, passthrough, scopes, profiles, and live reload", func(t *testing.T) {
		h := newE2EHarness(t, hubBin)

		// Scenario 1: hub add (session+env, shared, profiled) -> hub ls (table & JSON) -> hub version.
		stdout, stderr, code := h.runHub(t,
			"add", "sess", "--scope", "session", "--env", e2eAllowedEnvName,
			"--", mockBin, e2eMockFlag, "echo", "--tag", "sess-srv",
		)
		require.Equal(t, 0, code, "stderr: %s", stderr)
		assert.Equal(t, "added server sess (stdio, scope=session)\n", stdout)

		stdout, stderr, code = h.runHub(t,
			"add", "--scope", "shared", "shrd",
			"--", mockBin, e2eMockFlag, "echo", "--tag", "shared-srv",
		)
		require.Equal(t, 0, code, "stderr: %s", stderr)
		assert.Equal(t, "added server shrd (stdio, scope=shared)\n", stdout)

		stdout, stderr, code = h.runHub(t,
			"add", "spec", "--profile", "special",
			"--", mockBin, e2eMockFlag, "echo", "--tag", "special-srv",
		)
		require.Equal(t, 0, code, "stderr: %s", stderr)
		assert.Equal(t, "added server spec (stdio, scope=session)\n", stdout)

		// Offline hub ls (table + JSON).
		stdout, stderr, code = h.runHub(t, "ls")
		require.Equal(t, 0, code, "stderr: %s", stderr)
		assert.Contains(t, stdout, "sess")
		assert.Contains(t, stdout, "shrd")
		assert.Contains(t, stdout, "spec")
		assert.Contains(t, stdout, "stopped")

		stdout, stderr, code = h.runHub(t, "ls", "--json")
		require.Equal(t, 0, code, "stderr: %s", stderr)
		var offlineServers daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &offlineServers))
		require.Len(t, offlineServers.Servers, 3)

		// hub version (text + JSON).
		stdout, stderr, code = h.runHub(t, "version")
		require.Equal(t, 0, code, "stderr: %s", stderr)
		assert.Equal(t, "hub "+e2eVersion+"\n", stdout)

		stdout, stderr, code = h.runHub(t, "version", "--json")
		require.Equal(t, 0, code, "stderr: %s", stderr)
		assert.JSONEq(t, fmt.Sprintf(`{"version":%q}`, e2eVersion), stdout)
		assert.True(t, strings.HasSuffix(stdout, "\n"))

		// Scenario 2: Real mcp.Client connects via `hub stdio --mode passthrough` -> autostart & perms.
		client1Dir := shortTempDir(t, "mcphub-cwd1-*")
		stdioEnv := []string{
			e2eAllowedEnvName + "=allowed-secret-value",
			e2eUnlistedEnvName + "=must-not-leak",
		}
		sess1, closeSess1 := h.connectMCP(t, client1Dir, stdioEnv, "--mode", "passthrough")

		dirInfo, err := os.Stat(h.runtimeDir)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())

		sockPath := config.SocketPath(h.runtimeDir)
		sockInfo, err := os.Stat(sockPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), sockInfo.Mode().Perm())

		health, err := daemon.NewClient(sockPath).Health(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "ok", health.Status)
		assert.Equal(t, e2eVersion, health.Version)
		assert.Positive(t, health.PID)

		// Scenario 3: ListTools returns <server>__<tool> for default servers (excluding --profile special),
		// preserving OutputSchema and Annotations.
		callCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		toolsRes, err := sess1.ListTools(callCtx, nil)
		require.NoError(t, err)
		toolByName := make(map[string]*mcp.Tool, len(toolsRes.Tools))
		for _, tool := range toolsRes.Tools {
			toolByName[tool.Name] = tool
		}
		assert.Contains(t, toolByName, "sess__echo")
		assert.Contains(t, toolByName, "shrd__echo")
		assert.NotContains(t, toolByName, "spec__echo")

		sessTool := toolByName["sess__echo"]
		require.NotNil(t, sessTool)
		assert.NotNil(t, sessTool.InputSchema)
		assert.NotNil(t, sessTool.OutputSchema)
		require.NotNil(t, sessTool.Annotations)
		assert.Equal(t, "Echo Tool Annotation", sessTool.Annotations.Title)
		assert.True(t, sessTool.Annotations.ReadOnlyHint)
		assert.True(t, sessTool.Annotations.IdempotentHint)

		// Scenario 4: CallTool succeeds for session & shared tools (including empty/nil args),
		// confirms session cwd + allowlisted env while hiding unlisted env.
		sessRes, err := sess1.CallTool(callCtx, &mcp.CallToolParams{
			Name:      "sess__echo",
			Arguments: map[string]any{"msg": "hello"},
		})
		require.NoError(t, err)
		sessInfo1 := decodeEchoResult(t, sessRes)
		assert.Equal(t, evalPath(t, client1Dir), evalPath(t, sessInfo1.Cwd))
		assert.Equal(t, "allowed-secret-value", sessInfo1.Env[e2eAllowedEnvName])
		assert.NotContains(t, sessInfo1.Env, e2eUnlistedEnvName)
		assert.JSONEq(t, `{"msg":"hello"}`, sessInfo1.RawArgs)

		sharedRes1, err := sess1.CallTool(callCtx, &mcp.CallToolParams{
			Name:      "shrd__echo",
			Arguments: nil,
		})
		require.NoError(t, err)
		sharedInfo1 := decodeEchoResult(t, sharedRes1)
		assert.Equal(t, "shared-srv", sharedInfo1.Tag)
		assert.JSONEq(t, `{}`, sharedInfo1.RawArgs)
		assert.NotContains(t, sharedInfo1.Env, e2eAllowedEnvName)
		assert.NotContains(t, sharedInfo1.Env, e2eUnlistedEnvName)

		// Scenario 5: Disconnecting client #1 kills session server PID while client #2 sees
		// SAME shared PID and NEW session PID.
		closeSess1()
		waitForPIDExit(t, sessInfo1.PID)

		client2Dir := shortTempDir(t, "mcphub-cwd2-*")
		sess2, closeSess2 := h.connectMCP(t, client2Dir, stdioEnv, "--mode", "passthrough")

		sessRes2, err := sess2.CallTool(callCtx, &mcp.CallToolParams{Name: "sess__echo"})
		require.NoError(t, err)
		sessInfo2 := decodeEchoResult(t, sessRes2)
		assert.NotEqual(t, sessInfo1.PID, sessInfo2.PID)
		assert.Equal(t, evalPath(t, client2Dir), evalPath(t, sessInfo2.Cwd))

		sharedRes2, err := sess2.CallTool(callCtx, &mcp.CallToolParams{Name: "shrd__echo"})
		require.NoError(t, err)
		sharedInfo2 := decodeEchoResult(t, sharedRes2)
		assert.Equal(t, sharedInfo1.PID, sharedInfo2.PID)
		closeSess2()
		waitForPIDExit(t, sessInfo2.PID)

		// Scenario 6: Connecting with --profile special exposes the profiled server's tools.
		sessSpec, closeSpec := h.connectMCP(t, client1Dir, stdioEnv, "--mode", "passthrough", "--profile", "special")
		specTools, err := sessSpec.ListTools(callCtx, nil)
		require.NoError(t, err)
		specNames := make([]string, 0, len(specTools.Tools))
		for _, tool := range specTools.Tools {
			specNames = append(specNames, tool.Name)
		}
		assert.Contains(t, specNames, "spec__echo")
		assert.Contains(t, specNames, "sess__echo")
		assert.Contains(t, specNames, "shrd__echo")
		closeSpec()

		// Scenario 7: Live reload via `hub add` and `hub rm` updates /v1/servers and next stdio session.
		_, stderr, code = h.runHub(t,
			"add", "dynamic", "--scope", "shared",
			"--", mockBin, e2eMockFlag, "echo", "--tag", "dynamic-srv",
		)
		require.Equal(t, 0, code, "stderr: %s", stderr)

		stdout, stderr, code = h.runHub(t, "ls", "--json")
		require.Equal(t, 0, code, "stderr: %s", stderr)
		var reloadedServers daemon.ServersResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &reloadedServers))
		reloadedNames := make([]string, 0, len(reloadedServers.Servers))
		for _, srv := range reloadedServers.Servers {
			reloadedNames = append(reloadedNames, srv.Name)
		}
		assert.True(t, slices.Contains(reloadedNames, "dynamic"))

		sessReload1, closeReload1 := h.connectMCP(t, client1Dir, stdioEnv, "--mode", "passthrough")
		reloadTools1, err := sessReload1.ListTools(callCtx, nil)
		require.NoError(t, err)
		reloadToolNames1 := make([]string, 0, len(reloadTools1.Tools))
		for _, tool := range reloadTools1.Tools {
			reloadToolNames1 = append(reloadToolNames1, tool.Name)
		}
		assert.Contains(t, reloadToolNames1, "dynamic__echo")
		closeReload1()

		stdout, stderr, code = h.runHub(t, "rm", "dynamic")
		require.Equal(t, 0, code, "stderr: %s", stderr)
		assert.Equal(t, "removed server dynamic\n", stdout)

		sessReload2, closeReload2 := h.connectMCP(t, client1Dir, stdioEnv, "--mode", "passthrough")
		reloadTools2, err := sessReload2.ListTools(callCtx, nil)
		require.NoError(t, err)
		for _, tool := range reloadTools2.Tools {
			assert.NotEqual(t, "dynamic__echo", tool.Name)
		}
		closeReload2()
	})

	t.Run("legacy protocol fallback and malformed input schema normalization", func(t *testing.T) {
		h := newE2EHarness(t, hubBin)

		_, stderr, code := h.runHub(t,
			"add", "legacy", "--scope", "session",
			"--", mockBin, e2eMockFlag, "legacy",
		)
		require.Equal(t, 0, code, "stderr: %s", stderr)

		_, stderr, code = h.runHub(t,
			"add", "malformed", "--scope", "session",
			"--", mockBin, e2eMockFlag, "malformed-schema",
		)
		require.Equal(t, 0, code, "stderr: %s", stderr)

		workDir := shortTempDir(t, "mcphub-compat-*")
		sess, closeSess := h.connectMCP(t, workDir, nil, "--mode", "passthrough")
		defer closeSess()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		toolsRes, err := sess.ListTools(ctx, nil)
		require.NoError(t, err)
		toolsByName := make(map[string]*mcp.Tool, len(toolsRes.Tools))
		for _, tool := range toolsRes.Tools {
			toolsByName[tool.Name] = tool
		}

		require.Contains(t, toolsByName, "legacy__ping")
		require.Contains(t, toolsByName, "malformed__nil_schema")
		require.Contains(t, toolsByName, "malformed__missing_type")

		// Verify malformed inputSchemas were normalized to valid object schemas.
		for _, toolName := range []string{"malformed__nil_schema", "malformed__missing_type"} {
			raw, err := json.Marshal(toolsByName[toolName].InputSchema)
			require.NoError(t, err)
			var schemaObj map[string]any
			require.NoError(t, json.Unmarshal(raw, &schemaObj))
			assert.Equal(t, "object", schemaObj["type"], "tool %s inputSchema missing object type", toolName)
		}

		legacyRes, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "legacy__ping"})
		require.NoError(t, err)
		require.NotEmpty(t, legacyRes.Content)
		tc, ok := legacyRes.Content[0].(*mcp.TextContent)
		require.True(t, ok)
		assert.True(t, strings.HasPrefix(tc.Text, "legacy-pong:"))

		nilRes, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "malformed__nil_schema"})
		require.NoError(t, err)
		require.NotEmpty(t, nilRes.Content)
		tc, ok = nilRes.Content[0].(*mcp.TextContent)
		require.True(t, ok)
		assert.Equal(t, "nil-schema-ok", tc.Text)

		missRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
			Name:      "malformed__missing_type",
			Arguments: map[string]any{"q": "search-term"},
		})
		require.NoError(t, err)
		require.NotEmpty(t, missRes.Content)
		tc, ok = missRes.Content[0].(*mcp.TextContent)
		require.True(t, ok)
		assert.Contains(t, tc.Text, "search-term")
	})

	t.Run("negative E2E cases and stale socket recovery", func(t *testing.T) {
		h := newE2EHarness(t, hubBin)

		// Scenario 8a: stale api.sock cleaned up on autostart.
		staleSock := config.SocketPath(h.runtimeDir)
		require.NoError(t, os.WriteFile(staleSock, []byte("stale-socket-file"), 0o600))

		_, stderr, code := h.runHub(t,
			"add", "ok-srv", "--", mockBin, e2eMockFlag, "echo", "--tag", "stale-recovery",
		)
		require.Equal(t, 0, code, "stderr: %s", stderr)

		workDir := shortTempDir(t, "mcphub-neg-*")
		sess, closeSess := h.connectMCP(t, workDir, nil, "--mode", "passthrough")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		toolsRes, err := sess.ListTools(ctx, nil)
		require.NoError(t, err)
		require.Len(t, toolsRes.Tools, 1)
		assert.Equal(t, "ok-srv__echo", toolsRes.Tools[0].Name)
		closeSess()

		// Scenario 8b: hub stdio --mode unknown exits non-zero with zero stdout.
		stdout, stderr, code := h.runHub(t, "stdio", "--mode", "unknown")
		assert.NotEqual(t, 0, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, `unsupported --mode "unknown"`)

		// Scenario 8c: hub add --scope shared --env SECRET exits non-zero.
		stdout, stderr, code = h.runHub(t, "add", "bad-shared", "--scope", "shared", "--env", "SECRET", "--", "/bin/echo")
		assert.NotEqual(t, 0, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "forbids forwarded env vars")

		// Scenario 8d: hub rm missing exits non-zero.
		stdout, stderr, code = h.runHub(t, "rm", "missing")
		assert.NotEqual(t, 0, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "server not found")
	})
}
