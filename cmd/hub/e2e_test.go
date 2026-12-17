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
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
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
	case "m2":
		return runM2MockServer(extra)
	case "multiline-err":
		_, _ = fmt.Fprint(os.Stderr, "boot error line 1\n\tindented line 2\r\n\tline 3\n")
		return 1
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

type m2MockFlags struct {
	pidFile     string
	counterFile string
	versionFile string
	listCounter string
}

func parseM2MockFlags(extra []string) m2MockFlags {
	var f m2MockFlags
	for i := 0; i < len(extra)-1; i++ {
		switch extra[i] {
		case "--pid-file":
			f.pidFile = extra[i+1]
		case "--counter-file":
			f.counterFile = extra[i+1]
		case "--version-file":
			f.versionFile = extra[i+1]
		case "--list-counter":
			f.listCounter = extra[i+1]
		}
	}
	return f
}

func appendFileLine(path, line string) {
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintln(f, line)
	_ = f.Close()
}

func readMockVersion(path string) string {
	if path == "" {
		return "v1"
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "v1"
	}
	ver := strings.TrimSpace(string(data))
	if ver == "" {
		return "v1"
	}
	return ver
}

func runM2MockServer(extra []string) int {
	flags := parseM2MockFlags(extra)
	if flags.pidFile != "" {
		_ = os.WriteFile(flags.pidFile, []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600)
	}

	var schemaV2 atomic.Bool
	srv := mcp.NewServer(&mcp.Implementation{Name: "e2e-m2", Version: "1.0.0"}, nil)
	registerM2ReadAndReportTools(srv, flags)
	registerM2WriteAndDestructiveTools(srv, flags, &schemaV2)

	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if err != nil || method != "tools/list" {
				return res, err
			}
			appendFileLine(flags.listCounter, "list")
			listRes, ok := res.(*mcp.ListToolsResult)
			if !ok {
				return res, nil
			}
			applyM2DynamicListMutations(listRes, readMockVersion(flags.versionFile), schemaV2.Load())
			return listRes, nil
		}
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func registerM2ReadAndReportTools(srv *mcp.Server, flags m2MockFlags) {
	falseVal := false
	srv.AddTool(&mcp.Tool{
		Name:        "read_items",
		Description: "Fetch paginated JSON items with optional multimodal image or error payload.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"count":      map[string]any{"type": "integer"},
				"multimodal": map[string]any{"type": "boolean"},
				"is_error":   map[string]any{"type": "boolean"},
				"error_size": map[string]any{"type": "integer"},
			},
		},
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"items": map[string]any{"type": "array"},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			IdempotentHint:  true,
			DestructiveHint: &falseVal,
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(flags.counterFile, "read_items")
		return handleM2ReadItems(req)
	})

	// Intentionally unannotated with leading "get" verb so hub sync suggests read_only_overrides.
	srv.AddTool(&mcp.Tool{
		Name:        "get_report",
		Description: "Fetch summary report (v1)",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"id": map[string]any{"type": "string"},
			},
		},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(flags.counterFile, "get_report")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "report:" + readMockVersion(flags.versionFile)}},
		}, nil
	})
}

func handleM2ReadItems(req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	var args struct {
		Count      int  `json:"count"`
		Multimodal bool `json:"multimodal"`
		IsError    bool `json:"is_error"`
		ErrorSize  int  `json:"error_size"`
	}
	if len(req.Params.Arguments) > 0 {
		_ = json.Unmarshal(req.Params.Arguments, &args)
	}
	if args.IsError {
		sz := max(args.ErrorSize, 64)
		return &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{
				Text: "ERR_HEAD:" + strings.Repeat("X", sz) + ":ERR_TAIL",
			}},
		}, nil
	}
	n := max(args.Count, 1)
	type item struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
		Pad  string `json:"pad"`
	}
	items := make([]item, n)
	for i := range n {
		items[i] = item{ID: i + 1, Name: "item-" + strconv.Itoa(i+1), Pad: "0123456789abcdef"}
	}
	raw, err := json.Marshal(map[string]any{"items": items})
	if err != nil {
		return nil, err
	}
	blocks := []mcp.Content{&mcp.TextContent{Text: string(raw)}}
	if args.Multimodal {
		blocks = append(blocks, &mcp.ImageContent{
			Data:     []byte("fake-png-bytes"),
			MIMEType: "image/png",
		})
	}
	return &mcp.CallToolResult{Content: blocks}, nil
}

func registerM2WriteAndDestructiveTools(srv *mcp.Server, flags m2MockFlags, schemaV2 *atomic.Bool) {
	falseVal := false
	trueVal := true

	srv.AddTool(&mcp.Tool{
		Name:        "write_doc",
		Description: "Write a document accepting object payload, array tags, and raw string content.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"payload":                map[string]any{"type": "object"},
				"tags":                   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"content":                map[string]any{"type": "string"},
				"trigger_invalid_params": map[string]any{"type": "boolean"},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: &falseVal,
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(flags.counterFile, "write_doc")
		var args map[string]any
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if trig, ok := args["trigger_invalid_params"].(bool); ok && trig {
			schemaV2.Store(true)
			return nil, &jsonrpc.Error{
				Code:    jsonrpc.CodeInvalidParams,
				Message: "missing required parameter v2_required",
			}
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(req.Params.Arguments)}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "delete_records",
		Description: "Permanently delete target records.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"target": map[string]any{"type": "string"},
			},
			"required": []string{"target"},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: &trueVal,
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(flags.counterFile, "delete_records")
		var args struct {
			Target string `json:"target"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "deleted:" + args.Target}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "purge_all",
		Description: "Purge every record in the target namespace.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"scope": map[string]any{"type": "string"},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: &trueVal,
		},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(flags.counterFile, "purge_all")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "purged"}},
		}, nil
	})
}

func applyM2DynamicListMutations(listRes *mcp.ListToolsResult, version string, refreshedSchema bool) {
	for _, tool := range listRes.Tools {
		if tool.Name == "get_report" && version != "v1" {
			tool.Description = "Fetch summary report (" + version + " modified)"
		}
		if tool.Name == "write_doc" && refreshedSchema {
			tool.InputSchema = map[string]any{
				"type": "object",
				"properties": map[string]any{
					"v2_required": map[string]any{"type": "string"},
				},
				"required": []string{"v2_required"},
			}
		}
	}
}

type e2eHarness struct {
	hubBin     string
	runtimeDir string
	cfgPath    string
	cacheDir   string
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
		cacheDir:   filepath.Join(runtimeDir, "cache"),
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
	env := make([]string, 0, len(os.Environ())+3+len(extra))
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, config.EnvConfigPath+"=") ||
			strings.HasPrefix(entry, config.EnvRuntimeDir+"=") ||
			strings.HasPrefix(entry, config.EnvCacheDir+"=") ||
			strings.HasPrefix(entry, e2eAllowedEnvName+"=") ||
			strings.HasPrefix(entry, e2eUnlistedEnvName+"=") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env,
		config.EnvConfigPath+"="+h.cfgPath,
		config.EnvRuntimeDir+"="+h.runtimeDir,
		config.EnvCacheDir+"="+h.cacheDir,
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
	return h.connectMCPWithOptions(t, cwd, extraEnv, nil, nil, stdioArgs...)
}

func (h *e2eHarness) connectMCPWithOptions(
	t *testing.T,
	cwd string,
	extraEnv []string,
	clientOpts *mcp.ClientOptions,
	sessionOpts *mcp.ClientSessionOptions,
	stdioArgs ...string,
) (*mcp.ClientSession, func()) {
	t.Helper()
	args := append([]string{"stdio"}, stdioArgs...)
	cmd := exec.CommandContext(context.Background(), h.hubBin, args...)
	cmd.Dir = cwd
	cmd.Env = h.baseEnv(extraEnv...)

	client := mcp.NewClient(&mcp.Implementation{Name: "e2e-mcp-client", Version: "1.0.0"}, clientOpts)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	session, err := client.Connect(ctx, &mcp.CommandTransport{
		Command:           cmd,
		TerminateDuration: 2 * time.Second,
	}, sessionOpts)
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

	t.Run("Milestone 2: hub sync cold introspection, zero idle processes, and F9 errors", func(t *testing.T) {
		runE2EM2SyncAndF9(t, hubBin, mockBin)
	})

	t.Run("Milestone 2: meta-mode discovery, coercion, slicing, multimodal, and -32602 refresh", func(t *testing.T) {
		runE2EM2MetaWorkflow(t, hubBin, mockBin)
	})

	t.Run("Milestone 2: policy deny and ask elicitation on 2025-11-25 and 2026-07-28", func(t *testing.T) {
		runE2EM2PolicyElicitation(t, hubBin, mockBin)
	})

	t.Run("Milestone 2: rug-pull drift detection and read_only_override invalidation", func(t *testing.T) {
		runE2EM2RugPullDrift(t, hubBin, mockBin)
	})
}

var resultIDPattern = regexp.MustCompile(`result_id="([^"]+)"`)

func extractE2EResultText(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	require.NotNil(t, res)
	require.NotEmpty(t, res.Content)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok, "expected *mcp.TextContent, got %T", res.Content[0])
	return tc.Text
}

func extractE2EResultID(t *testing.T, text string) string {
	t.Helper()
	m := resultIDPattern.FindStringSubmatch(text)
	require.Len(t, m, 2, "expected result_id in %q", text)
	return m[1]
}

func countFileLinesMatching(t *testing.T, path, target string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	require.NoError(t, err)
	count := 0
	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.TrimSpace(line) == target {
			count++
		}
	}
	return count
}

func runE2EM2SyncAndF9(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	h := newE2EHarness(t, hubBin)
	pidFile := filepath.Join(h.runtimeDir, "m2.pid")

	_, stderr, code := h.runHub(t,
		"add", "m2", "--scope", "shared",
		"--", mockBin, e2eMockFlag, "m2", "--pid-file", pidFile,
	)
	require.Equal(t, 0, code, "stderr: %s", stderr)

	_, stderr, code = h.runHub(t,
		"add", "broken", "--scope", "session",
		"--", mockBin, e2eMockFlag, "multiline-err",
	)
	require.Equal(t, 0, code, "stderr: %s", stderr)

	// Single-server JSON sync succeeds, writes catalog.json (0600 in 0700 dir), and leaves zero idle PIDs.
	stdout, stderr, code := h.runHub(t, "sync", "m2", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	assert.Empty(t, stderr)

	var report catalog.SyncReport
	require.NoError(t, json.Unmarshal([]byte(stdout), &report))
	assert.Equal(t, 0, report.Failed)
	require.Len(t, report.Servers, 1)
	assert.Equal(t, "ok", report.Servers[0].Status)
	assert.Equal(t, 5, report.Servers[0].ToolCount)
	assert.Equal(t, catalog.TierCounts{Read: 1, Write: 2, Destructive: 2}, report.Servers[0].Tiers)
	require.Len(t, report.Servers[0].CandidateOverrides, 1)
	assert.Equal(t, "m2__get_report", report.Servers[0].CandidateOverrides[0].ToolID)
	assert.Len(t, report.Servers[0].CandidateOverrides[0].DefinitionHash, 64)

	pidRaw, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	mockPID, err := strconv.Atoi(strings.TrimSpace(string(pidRaw)))
	require.NoError(t, err)
	waitForPIDExit(t, mockPID)

	cacheDirInfo, err := os.Stat(h.cacheDir)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o700), cacheDirInfo.Mode().Perm())
	catInfo, err := os.Stat(config.CatalogPath(h.cacheDir))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), catInfo.Mode().Perm())

	// Full sync with broken server returns exit 1 while persisting healthy m2 and rendering single-line table.
	stdout, _, code = h.runHub(t, "sync")
	assert.Equal(t, 1, code)
	assert.Contains(t, stdout, "READ/WRITE/DESTRUCTIVE")
	assert.Contains(t, stdout, "1/2/2")
	assert.Contains(t, stdout, "CANDIDATE read_only_overrides")
	assert.Contains(t, stdout, "[[servers.m2.read_only_overrides]]")
	assert.Contains(t, stdout, "ERROR")

	// Trigger live daemon acquire of broken server so LastError has real multiline stderr (F9).
	workDir := shortTempDir(t, "mcphub-f9-*")
	sess, closeSess := h.connectMCP(t, workDir, nil, "--mode", "meta")
	callCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = sess.CallTool(callCtx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "broken__anything"},
	})
	require.NoError(t, err)
	closeSess()

	lsTable, lsErr, lsCode := h.runHub(t, "ls")
	require.Equal(t, 0, lsCode, "stderr: %s", lsErr)
	tableLines := strings.Split(strings.TrimSuffix(lsTable, "\n"), "\n")
	require.Len(t, tableLines, 3, "F9: expected header + 2 single-line rows, got:\n%s", lsTable)
	for _, line := range tableLines {
		assert.NotContains(t, line, "\t")
		assert.NotContains(t, line, "\r")
	}

	lsJSON, lsErr, lsCode := h.runHub(t, "ls", "--json")
	require.Equal(t, 0, lsCode, "stderr: %s", lsErr)
	var lsResp daemon.ServersResponse
	require.NoError(t, json.Unmarshal([]byte(lsJSON), &lsResp))
	var brokenErr string
	for _, srv := range lsResp.Servers {
		if srv.Name == "broken" {
			brokenErr = srv.LastError
		}
	}
	assert.Contains(t, brokenErr, "boot error line 1")
	assert.Contains(t, brokenErr, "\n", "F9: --json must preserve raw multiline LastError")
}

func runE2EM2MetaWorkflow(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	h := newE2EHarness(t, hubBin)
	counterFile := filepath.Join(h.runtimeDir, "calls.log")
	listCounter := filepath.Join(h.runtimeDir, "lists.log")

	cfg := config.Default()
	cfg.Policy.MaxOutputBytes = 420
	cfg.Policy.MaxErrorBytes = 220
	cfg.Servers["indexed"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      []string{e2eMockFlag, "m2", "--counter-file", counterFile, "--list-counter", listCounter},
		Scope:     config.ScopeShared,
	}
	cfg.Servers["lazy"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      []string{e2eMockFlag, "m2"},
		Scope:     config.ScopeShared,
	}
	cfg.Servers["ops-only"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      []string{e2eMockFlag, "m2"},
		Scope:     config.ScopeShared,
		Profiles:  []string{"ops"},
	}
	require.NoError(t, config.Save(h.cfgPath, cfg))

	// Cold-sync only "indexed" so "lazy" starts [unindexed] in the frozen manifest.
	_, stderr, code := h.runHub(t, "sync", "indexed")
	require.Equal(t, 0, code, "stderr: %s", stderr)

	var listChangedCount atomic.Int32
	clientOpts := &mcp.ClientOptions{
		ToolListChangedHandler: func(_ context.Context, _ *mcp.ToolListChangedRequest) {
			listChangedCount.Add(1)
		},
	}

	workDir := shortTempDir(t, "mcphub-m2-meta-*")
	sess, closeSess := h.connectMCPWithOptions(t, workDir, nil, clientOpts, nil, "--mode", "meta")
	defer closeSess()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	verifyMetaHandshakeAndDiscovery(ctx, t, sess, &listChangedCount)
	verifyMetaCoercionAndTiers(ctx, t, sess, counterFile)
	verifyMetaSlicingMultimodalAndErrors(ctx, t, sess, counterFile, listCounter)
}

func verifyMetaHandshakeAndDiscovery(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	listChangedCount *atomic.Int32,
) {
	t.Helper()
	initRes := sess.InitializeResult()
	require.NotNil(t, initRes)
	require.NotNil(t, initRes.Capabilities)
	require.NotNil(t, initRes.Capabilities.Tools)
	assert.False(t, initRes.Capabilities.Tools.ListChanged)
	assert.Contains(t, initRes.Instructions, "indexed[5]")
	assert.Contains(t, initRes.Instructions, "lazy[unindexed]")
	assert.NotContains(t, initRes.Instructions, "ops-only")

	toolsRes, err := sess.ListTools(ctx, nil)
	require.NoError(t, err)
	require.Len(t, toolsRes.Tools, 4)
	byName := make(map[string]*mcp.Tool, 4)
	for _, tool := range toolsRes.Tools {
		byName[tool.Name] = tool
	}
	require.Contains(t, byName, "discover_tools")
	require.Contains(t, byName, "call_read")
	require.Contains(t, byName, "call_write")
	require.Contains(t, byName, "call_destructive")

	assert.Contains(t, byName["discover_tools"].Description, "indexed[5]")
	assert.Contains(t, byName["discover_tools"].Description, "lazy[unindexed]")
	assert.True(t, byName["discover_tools"].Annotations.ReadOnlyHint)
	assert.True(t, byName["discover_tools"].Annotations.IdempotentHint)
	assert.True(t, byName["call_read"].Annotations.ReadOnlyHint)
	assert.False(t, byName["call_write"].Annotations.ReadOnlyHint)
	assert.True(t, *byName["call_destructive"].Annotations.DestructiveHint)

	// server="*" reports live inventory before lazy sync (indexed=5, lazy=unindexed).
	starRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "discover_tools",
		Arguments: map[string]any{"server": "*"},
	})
	require.NoError(t, err)
	assert.False(t, starRes.IsError)
	var starSearch catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, starRes)), &starSearch))
	require.Len(t, starSearch.Servers, 2)
	assert.Equal(t, "indexed", starSearch.Servers[0].Name)
	assert.Equal(t, "indexed", starSearch.Servers[0].Status)
	assert.Equal(t, 5, starSearch.Servers[0].ToolCount)
	assert.Equal(t, "lazy", starSearch.Servers[1].Name)
	assert.Equal(t, "unindexed", starSearch.Servers[1].Status)

	// Targeting server="lazy" triggers lazy cold sync without emitting tools/list_changed.
	lazyRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "discover_tools",
		Arguments: map[string]any{"server": "lazy"},
	})
	require.NoError(t, err)
	assert.False(t, lazyRes.IsError)
	var lazySearch catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, lazyRes)), &lazySearch))
	assert.Equal(t, 5, lazySearch.TotalMatches)
	assert.Equal(t, int32(0), listChangedCount.Load())

	// After lazy sync, server="*" reflects lazy as indexed with 5 tools.
	starAfterRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "discover_tools",
		Arguments: map[string]any{"server": "*"},
	})
	require.NoError(t, err)
	var starAfter catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, starAfterRes)), &starAfter))
	require.Len(t, starAfter.Servers, 2)
	for _, s := range starAfter.Servers {
		assert.Equal(t, "indexed", s.Status)
		assert.Equal(t, 5, s.ToolCount)
	}
	assert.Equal(t, int32(0), listChangedCount.Load())

	// query + ids[] expansion (dotted shorthand + out-of-profile not_found).
	queryRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "discover_tools",
		Arguments: map[string]any{"query": "read items", "server": "indexed"},
	})
	require.NoError(t, err)
	var qSearch catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, queryRes)), &qSearch))
	require.NotEmpty(t, qSearch.Matches)
	assert.Equal(t, "indexed__read_items", qSearch.Matches[0].ID)

	idsRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "discover_tools",
		Arguments: map[string]any{"ids": []string{"indexed.read_items", "ops-only__read_items"}},
	})
	require.NoError(t, err)
	var idSearch catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, idsRes)), &idSearch))
	require.Len(t, idSearch.Tools, 1)
	assert.Equal(t, "indexed__read_items", idSearch.Tools[0].ID)
	assert.NotNil(t, idSearch.Tools[0].InputSchema)
	assert.NotNil(t, idSearch.Tools[0].OutputSchema)
	assert.NotNil(t, idSearch.Tools[0].Annotations)
	assert.Equal(t, []string{"ops-only__read_items"}, idSearch.NotFound)
}

func verifyMetaCoercionAndTiers(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	counterFile string,
) {
	t.Helper()
	writeRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: "call_write",
		Arguments: map[string]any{
			"id": "indexed__write_doc",
			"args": map[string]any{
				"payload": `{"k": 42}`,
				"tags":    `["alpha", "beta"]`,
				"content": `{"keep":"as-string"}`,
			},
		},
	})
	require.NoError(t, err)
	assert.False(t, writeRes.IsError)

	var echoed map[string]any
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, writeRes)), &echoed))
	assert.IsType(t, map[string]any{}, echoed["payload"])
	assert.IsType(t, []any{}, echoed["tags"])
	contentStr, ok := echoed["content"].(string)
	require.True(t, ok, "string property must not be coerced")
	assert.JSONEq(t, `{"keep":"as-string"}`, contentStr)
	assert.Equal(t, 1, countFileLinesMatching(t, counterFile, "write_doc"))

	// Strict tier mismatches must never hit upstream.
	tierChecks := []struct {
		caller   string
		targetID string
		wantNeed string
	}{
		{caller: "call_read", targetID: "indexed__write_doc", wantNeed: "call_write"},
		{caller: "call_write", targetID: "indexed__delete_records", wantNeed: "call_destructive"},
		{caller: "call_destructive", targetID: "indexed__read_items", wantNeed: "call_read"},
	}
	for _, tc := range tierChecks {
		res, callErr := sess.CallTool(ctx, &mcp.CallToolParams{
			Name:      tc.caller,
			Arguments: map[string]any{"id": tc.targetID},
		})
		require.NoError(t, callErr)
		assert.True(t, res.IsError)
		assert.Contains(t, extractE2EResultText(t, res), tc.wantNeed)
	}
	assert.Equal(t, 1, countFileLinesMatching(t, counterFile, "write_doc"))
	assert.Equal(t, 0, countFileLinesMatching(t, counterFile, "delete_records"))
	assert.Equal(t, 0, countFileLinesMatching(t, counterFile, "read_items"))
}

func verifyMetaSlicingMultimodalAndErrors(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	counterFile, listCounter string,
) {
	t.Helper()
	// Oversized JSON -> cached with shape skeleton + result_id; slicing keeps upstream count == 1.
	bigRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: "call_read",
		Arguments: map[string]any{
			"id":   "indexed__read_items",
			"args": map[string]any{"count": 40},
		},
	})
	require.NoError(t, err)
	assert.False(t, bigRes.IsError)
	bigText := extractE2EResultText(t, bigRes)
	assert.Contains(t, bigText, "Shape:")
	resultID := extractE2EResultID(t, bigText)
	assert.Equal(t, 1, countFileLinesMatching(t, counterFile, "read_items"))

	jqRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: "call_read",
		Arguments: map[string]any{
			"result_id": resultID,
			"select":    ".items | length",
		},
	})
	require.NoError(t, err)
	assert.False(t, jqRes.IsError)
	var jqSlice guard.SliceResult
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, jqRes)), &jqSlice))
	assert.Equal(t, "40", jqSlice.Content)

	offRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: "call_read",
		Arguments: map[string]any{
			"result_id": resultID,
			"offset":    10,
			"max_bytes": 64,
		},
	})
	require.NoError(t, err)
	assert.False(t, offRes.IsError)
	var offSlice guard.SliceResult
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, offRes)), &offSlice))
	assert.Equal(t, 10, offSlice.Offset)
	assert.True(t, offSlice.Truncated)
	assert.Equal(t, 74, offSlice.NextOffset)
	assert.Equal(t, 1, countFileLinesMatching(t, counterFile, "read_items"), "slicing must not re-call upstream")

	// Multimodal preservation: ImageContent intact alongside truncated TextContent.
	mmRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: "call_read",
		Arguments: map[string]any{
			"id":   "indexed__read_items",
			"args": map[string]any{"count": 40, "multimodal": true},
		},
	})
	require.NoError(t, err)
	assert.False(t, mmRes.IsError)
	require.Len(t, mmRes.Content, 2)
	_, okText := mmRes.Content[0].(*mcp.TextContent)
	img, okImg := mmRes.Content[1].(*mcp.ImageContent)
	assert.True(t, okText)
	require.True(t, okImg)
	assert.Equal(t, []byte("fake-png-bytes"), img.Data)
	assert.Equal(t, "image/png", img.MIMEType)

	// IsError: true head+tail truncation.
	errRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: "call_read",
		Arguments: map[string]any{
			"id":   "indexed__read_items",
			"args": map[string]any{"is_error": true, "error_size": 1000},
		},
	})
	require.NoError(t, err)
	assert.True(t, errRes.IsError)
	errTxt := extractE2EResultText(t, errRes)
	assert.LessOrEqual(t, len(errTxt), 220)
	assert.Contains(t, errTxt, "ERR_HEAD:")
	assert.Contains(t, errTxt, ":ERR_TAIL")

	// Upstream -32602 refreshes tools/list once and returns refreshed schema without re-calling tool.
	listsBefore := countFileLinesMatching(t, listCounter, "list")
	writesBefore := countFileLinesMatching(t, counterFile, "write_doc")

	invRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: "call_write",
		Arguments: map[string]any{
			"id":   "indexed__write_doc",
			"args": map[string]any{"trigger_invalid_params": true},
		},
	})
	require.NoError(t, err)
	assert.True(t, invRes.IsError)
	invTxt := extractE2EResultText(t, invRes)
	assert.Contains(t, invTxt, "Refreshed signature:")
	assert.Contains(t, invTxt, "v2_required")
	assert.Equal(t, writesBefore+1, countFileLinesMatching(t, counterFile, "write_doc"))
	assert.Equal(t, listsBefore+1, countFileLinesMatching(t, listCounter, "list"))
}

func runE2EM2PolicyElicitation(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	protocols := []string{e2eLegacyProto, "2026-07-28"}

	for _, proto := range protocols {
		t.Run(proto, func(t *testing.T) {
			h := newE2EHarness(t, hubBin)
			counterFile := filepath.Join(h.runtimeDir, "policy-calls.log")

			cfg := config.Default()
			cfg.Policy.DefaultDestructive = config.PolicyAsk
			cfg.Policy.Tools = map[string]string{
				"srv__purge_all": config.PolicyDeny,
			}
			cfg.Servers["srv"] = config.ServerConfig{
				Transport: config.TransportStdio,
				Command:   mockBin,
				Args:      []string{e2eMockFlag, "m2", "--counter-file", counterFile},
				Scope:     config.ScopeShared,
			}
			require.NoError(t, config.Save(h.cfgPath, cfg))

			_, stderr, code := h.runHub(t, "sync")
			require.Equal(t, 0, code, "stderr: %s", stderr)

			workDir := shortTempDir(t, "mcphub-pol-*")
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			// 1. deny blocks upstream AND ask without ElicitationHandler fails closed.
			noElicitSess, closeNoElicit := h.connectMCPWithOptions(
				t, workDir, nil,
				&mcp.ClientOptions{Capabilities: &mcp.ClientCapabilities{}},
				&mcp.ClientSessionOptions{ProtocolVersion: proto},
				"--mode", "meta",
			)
			denyRes, err := noElicitSess.CallTool(ctx, &mcp.CallToolParams{
				Name:      "call_destructive",
				Arguments: map[string]any{"id": "srv__purge_all"},
			})
			require.NoError(t, err)
			assert.True(t, denyRes.IsError)
			assert.Contains(t, extractE2EResultText(t, denyRes), "denied by policy")

			failClosedRes, err := noElicitSess.CallTool(ctx, &mcp.CallToolParams{
				Name:      "call_destructive",
				Arguments: map[string]any{"id": "srv__delete_records", "args": map[string]any{"target": "prod"}},
			})
			require.NoError(t, err)
			assert.True(t, failClosedRes.IsError)
			assert.Contains(t, extractE2EResultText(t, failClosedRes), "does not support")
			closeNoElicit()

			assert.Equal(t, 0, countFileLinesMatching(t, counterFile, "purge_all"))
			assert.Equal(t, 0, countFileLinesMatching(t, counterFile, "delete_records"))

			// 2. ask with ElicitationHandler declining blocks upstream.
			declineSess, closeDecline := h.connectMCPWithOptions(
				t, workDir, nil,
				&mcp.ClientOptions{
					ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
						return &mcp.ElicitResult{Action: "decline"}, nil
					},
				},
				&mcp.ClientSessionOptions{ProtocolVersion: proto},
				"--mode", "meta",
			)
			decRes, err := declineSess.CallTool(ctx, &mcp.CallToolParams{
				Name:      "call_destructive",
				Arguments: map[string]any{"id": "srv__delete_records", "args": map[string]any{"target": "prod"}},
			})
			require.NoError(t, err)
			assert.True(t, decRes.IsError)
			assert.Contains(t, extractE2EResultText(t, decRes), "decline")
			closeDecline()
			assert.Equal(t, 0, countFileLinesMatching(t, counterFile, "delete_records"))

			// 3. ask with ElicitationHandler accepting executes upstream once.
			acceptSess, closeAccept := h.connectMCPWithOptions(
				t, workDir, nil,
				&mcp.ClientOptions{
					ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
						return &mcp.ElicitResult{
							Action:  "accept",
							Content: map[string]any{"confirm": true},
						}, nil
					},
				},
				&mcp.ClientSessionOptions{ProtocolVersion: proto},
				"--mode", "meta",
			)
			accRes, err := acceptSess.CallTool(ctx, &mcp.CallToolParams{
				Name:      "call_destructive",
				Arguments: map[string]any{"id": "srv__delete_records", "args": map[string]any{"target": "prod-db"}},
			})
			require.NoError(t, err)
			assert.False(t, accRes.IsError)
			assert.Equal(t, "deleted:prod-db", extractE2EResultText(t, accRes))
			closeAccept()
			assert.Equal(t, 1, countFileLinesMatching(t, counterFile, "delete_records"))
		})
	}
}

func runE2EM2RugPullDrift(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	h := newE2EHarness(t, hubBin)
	versionFile := filepath.Join(h.runtimeDir, "version.txt")
	require.NoError(t, os.WriteFile(versionFile, []byte("v1\n"), 0o600))

	_, stderr, code := h.runHub(t,
		"add", "srv", "--scope", "session",
		"--", mockBin, e2eMockFlag, "m2", "--version-file", versionFile,
	)
	require.Equal(t, 0, code, "stderr: %s", stderr)

	// Step 1: hub sync --json gives the exact v1 definition_hash for candidate get_report.
	syncJSON, stderr, code := h.runHub(t, "sync", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	var firstReport catalog.SyncReport
	require.NoError(t, json.Unmarshal([]byte(syncJSON), &firstReport))
	require.Len(t, firstReport.Servers, 1)
	require.Len(t, firstReport.Servers[0].CandidateOverrides, 1)
	v1Hash := firstReport.Servers[0].CandidateOverrides[0].DefinitionHash

	// Step 2: Pin read_only_overrides with v1 hash -> call_read succeeds.
	_, err := config.Update(h.cfgPath, func(cfg *config.Config) error {
		srv := cfg.Servers["srv"]
		srv.ReadOnlyOverrides = []config.ReadOnlyOverride{
			{Tool: "get_report", DefinitionHash: v1Hash},
		}
		cfg.Servers["srv"] = srv
		return nil
	})
	require.NoError(t, err)

	_, stderr, code = h.runHub(t, "sync")
	require.Equal(t, 0, code, "stderr: %s", stderr)

	workDir := shortTempDir(t, "mcphub-drift-*")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess1, closeSess1 := h.connectMCP(t, workDir, nil, "--mode", "meta")
	resV1, err := sess1.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "srv__get_report"},
	})
	require.NoError(t, err)
	assert.False(t, resV1.IsError)
	assert.Equal(t, "report:v1", extractE2EResultText(t, resV1))
	closeSess1()

	// Step 3: Mutate upstream definition to v2 -> hub sync warns of drift + invalidated override.
	require.NoError(t, os.WriteFile(versionFile, []byte("v2\n"), 0o600))

	driftOut, stderr, code := h.runHub(t, "sync")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	assert.Contains(t, driftOut, "DRIFT WARNINGS:")
	assert.Contains(t, driftOut, "srv__get_report")
	assert.Contains(t, driftOut, "override_invalidated")
	assert.Contains(t, driftOut, "[read_only_override invalidated]")

	// Step 4: call_read now rejects fail-safe because the pinned override hash no longer matches!
	sess2, closeSess2 := h.connectMCP(t, workDir, nil, "--mode", "meta")
	defer closeSess2()
	resV2, err := sess2.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "srv__get_report"},
	})
	require.NoError(t, err)
	assert.True(t, resV2.IsError)
	assert.Contains(t, extractE2EResultText(t, resV2), "call_write")
}
