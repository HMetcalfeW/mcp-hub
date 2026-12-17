package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	mockUpstreamFlag = "--mock-daemon-upstream"
	testSpawnEnv     = "MCP_HUB_DAEMON_TEST_SPAWN"
)

func TestMain(m *testing.M) {
	if len(os.Args) >= 3 && os.Args[1] == mockUpstreamFlag {
		os.Exit(runMockUpstream(os.Args[2], os.Args[3:]))
	}
	if os.Getenv(testSpawnEnv) == "1" && len(os.Args) >= 2 && os.Args[1] == "daemon" {
		os.Exit(runTestSpawnedDaemon())
	}
	os.Exit(m.Run())
}

func runTestSpawnedDaemon() int {
	fmt.Fprintln(os.Stderr, "test detached daemon starting")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	// Hard upper bound guarantees no orphan test daemon can ever outlive a failed test run.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	d, err := New(Options{
		Version: "test-spawn-1.0",
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "test daemon init failed: %v\n", err)
		return 1
	}
	if err := d.Run(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "test daemon run failed: %v\n", err)
		return 1
	}
	return 0
}

type richToolPayload struct {
	PID     int               `json:"pid"`
	Cwd     string            `json:"cwd"`
	RawArgs string            `json:"raw_args"`
	Tag     string            `json:"tag"`
	Env     map[string]string `json:"env"`
}

func runMockUpstream(mode string, extra []string) int {
	switch mode {
	case "rich":
		return runRichMockUpstream(extra)
	case "meta":
		return runMetaMockUpstream(extra)
	case "fail":
		fmt.Fprintln(os.Stderr, "intentional upstream startup failure")
		return 1
	default:
		fmt.Fprintf(os.Stderr, "unknown mock upstream mode: %s\n", mode)
		return 2
	}
}

func runRichMockUpstream(extra []string) int {
	tag := "default"
	var closeDelay time.Duration
	for i := 0; i < len(extra)-1; i++ {
		switch extra[i] {
		case "--tag":
			tag = extra[i+1]
		case "--close-delay-ms":
			if ms, err := strconv.Atoi(extra[i+1]); err == nil && ms > 0 {
				closeDelay = time.Duration(ms) * time.Millisecond
			}
		}
	}

	srv := mcp.NewServer(
		&mcp.Implementation{Name: "mock-rich", Version: "1.0.0"},
		nil,
	)

	falseVal := false
	validInputSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"msg":   map[string]any{"type": "string"},
			"count": map[string]any{"type": "integer"},
		},
	}
	validOutputSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"pid":      map[string]any{"type": "integer"},
			"cwd":      map[string]any{"type": "string"},
			"raw_args": map[string]any{"type": "string"},
			"tag":      map[string]any{"type": "string"},
			"env":      map[string]any{"type": "object"},
		},
		"required": []string{"pid", "cwd", "tag"},
	}

	srv.AddTool(&mcp.Tool{
		Name:         "valid_tool",
		Title:        "Valid Tool",
		Description:  "returns process info and structured content",
		InputSchema:  validInputSchema,
		OutputSchema: validOutputSchema,
		Annotations: &mcp.ToolAnnotations{
			Title:           "Valid Tool Annotation",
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
		payload := richToolPayload{
			PID:     os.Getpid(),
			Cwd:     cwd,
			RawArgs: string(req.Params.Arguments),
			Tag:     tag,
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

	srv.AddTool(&mcp.Tool{
		Name:        "error_tool",
		Description: "returns a tool error with structured content",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"size": map[string]any{"type": "integer"},
			},
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		msg := "tool failed cleanly"
		var args struct {
			Size int `json:"size"`
		}
		if len(req.Params.Arguments) > 0 && json.Unmarshal(req.Params.Arguments, &args) == nil && args.Size > 0 {
			msg = "HEAD:" + strings.Repeat("E", args.Size) + ":TAIL"
		}
		return &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{Text: msg}},
			StructuredContent: map[string]any{
				"code":      "E_FAIL",
				"retryable": false,
			},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "nil_schema_tool",
		Description: "advertises nil inputSchema on tools/list",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "nil-schema-ok"}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "missing_type_tool",
		Description: "advertises inputSchema without type on tools/list",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "missing-type:" + string(req.Params.Arguments)}},
		}, nil
	})

	// Intercept tools/list responses so the upstream emits malformed InputSchemas over the wire
	// that would panic go-sdk's Server.AddTool unless the daemon normalizes them.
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
				case "nil_schema_tool":
					tool.InputSchema = nil
				case "missing_type_tool":
					tool.InputSchema = map[string]any{
						"properties": map[string]any{
							"q": map[string]any{"type": "string"},
						},
						"required": []string{"q"},
					}
				}
			}
			return listRes, nil
		}
	})

	err := srv.Run(context.Background(), &mcp.StdioTransport{})
	if closeDelay > 0 {
		time.Sleep(closeDelay)
	}
	if err != nil {
		return 1
	}
	return 0
}

// shortTempDir allocates a short directory under /tmp to stay well below macOS's
// 104-byte Unix domain socket sun_path limit.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "mcphub-*")
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = os.RemoveAll(dir)
	})
	return dir
}

func mockUpstreamConfig(scope, mode string, extraArgs ...string) config.ServerConfig {
	args := make([]string, 0, 2+len(extraArgs))
	args = append(args, mockUpstreamFlag, mode)
	args = append(args, extraArgs...)
	return config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   os.Args[0],
		Args:      args,
		Scope:     scope,
	}
}

func writeTestConfig(t *testing.T, dir string, cfg *config.Config) string {
	t.Helper()
	cfgPath := filepath.Join(dir, "config.toml")
	require.NoError(t, config.Save(cfgPath, cfg))
	return cfgPath
}

func startTestDaemon(t *testing.T, opts Options) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	if opts.RuntimeDir == "" {
		opts.RuntimeDir = shortTempDir(t)
	}
	if opts.ConfigPath == "" {
		opts.ConfigPath = filepath.Join(opts.RuntimeDir, "config.toml")
	}
	if opts.CacheDir == "" {
		opts.CacheDir = filepath.Join(opts.RuntimeDir, "cache")
	}
	if opts.Version == "" {
		opts.Version = "1.0.0"
	}
	if opts.PoolOpts.ConnectTimeout == 0 {
		opts.PoolOpts.ConnectTimeout = 5 * time.Second
	}
	if opts.PoolOpts.ListToolsTimeout == 0 {
		opts.PoolOpts.ListToolsTimeout = 5 * time.Second
	}
	if opts.PoolOpts.TerminateDuration == 0 {
		opts.PoolOpts.TerminateDuration = 300 * time.Millisecond
	}

	d, err := New(opts)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		errCh <- d.Run(ctx)
	}()

	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Errorf("timed out waiting for test daemon shutdown")
			}
		})
	}
	t.Cleanup(stop)

	select {
	case <-d.Ready():
	case runErr := <-errCh:
		require.NoError(t, runErr, "daemon exited before becoming ready")
		t.Fatal("daemon exited unexpectedly before Ready()")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon Ready()")
	}

	return config.SocketPath(opts.RuntimeDir), cancel, errCh
}

func dialTestMCPClient(t *testing.T, opts DialMCPOptions) *mcp.ClientSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := DialMCP(ctx, opts)
	require.NoError(t, err)

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, nil)
	transport := &mcp.IOTransport{
		Reader: io.NopCloser(conn),
		Writer: conn,
	}
	session, err := client.Connect(ctx, transport, nil)
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = session.Close()
	})
	return session
}

func waitForProcessGone(t *testing.T, pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
	}, 4*time.Second, 25*time.Millisecond, "expected process %d to exit", pid)
}

func reapOrWaitProcessGone(t *testing.T, pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var ws syscall.WaitStatus
		wpid, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
		if wpid == pid {
			return true
		}
		if errors.Is(err, syscall.ECHILD) {
			return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
		}
		return false
	}, 4*time.Second, 25*time.Millisecond, "expected child process %d to exit", pid)
}

func TestNormalizeInputSchema(t *testing.T) {
	t.Parallel()

	var typedNilSchema *jsonschema.Schema
	var typedNilMap map[string]any
	var typedNilRaw json.RawMessage

	tests := []struct {
		name      string
		input     any
		wantKeys  []string
		checkProp string
	}{
		{
			name:     "nil schema",
			input:    nil,
			wantKeys: []string{"type"},
		},
		{
			name:     "typed nil jsonschema.Schema",
			input:    typedNilSchema,
			wantKeys: []string{"type"},
		},
		{
			name:     "typed nil map",
			input:    typedNilMap,
			wantKeys: []string{"type"},
		},
		{
			name:     "typed nil json.RawMessage",
			input:    typedNilRaw,
			wantKeys: []string{"type"},
		},
		{
			name:     "json null",
			input:    json.RawMessage("null"),
			wantKeys: []string{"type"},
		},
		{
			name:     "non-object json string",
			input:    json.RawMessage(`"string"`),
			wantKeys: []string{"type"},
		},
		{
			name:     "non-object json array",
			input:    json.RawMessage(`[1, 2, 3]`),
			wantKeys: []string{"type"},
		},
		{
			name:     "unmarshalable value",
			input:    make(chan int),
			wantKeys: []string{"type"},
		},
		{
			name: "missing type preserves properties and required",
			input: map[string]any{
				"properties": map[string]any{
					"query": map[string]any{"type": "string"},
				},
				"required": []string{"query"},
			},
			wantKeys:  []string{"type", "properties", "required"},
			checkProp: "query",
		},
		{
			name: "wrong type overwritten while preserving other keys",
			input: map[string]any{
				"type":        "array",
				"description": "preserve me",
			},
			wantKeys: []string{"type", "description"},
		},
		{
			name: "valid jsonschema.Schema preserved",
			input: &jsonschema.Schema{
				Type: "object",
				Properties: map[string]*jsonschema.Schema{
					"path": {Type: "string"},
				},
			},
			wantKeys:  []string{"type", "properties"},
			checkProp: "path",
		},
		{
			name: "valid object schema map preserved",
			input: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id": map[string]any{"type": "integer"},
				},
			},
			wantKeys:  []string{"type", "properties"},
			checkProp: "id",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := normalizeInputSchema(tc.input)
			require.NotNil(t, got)
			assert.Equal(t, "object", got["type"])
			for _, key := range tc.wantKeys {
				assert.Contains(t, got, key)
			}
			if tc.checkProp != "" {
				props, ok := got["properties"].(map[string]any)
				require.True(t, ok)
				assert.Contains(t, props, tc.checkProp)
			}

			// Verify go-sdk Server.AddTool accepts the normalized schema without panicking.
			srv := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "1.0"}, nil)
			assert.NotPanics(t, func() {
				srv.AddTool(&mcp.Tool{
					Name:        "t",
					InputSchema: got,
				}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					return &mcp.CallToolResult{}, nil
				})
			})
		})
	}
}

func TestSanitizeOutputSchema(t *testing.T) {
	t.Parallel()

	var typedNilSchema *jsonschema.Schema
	validMap := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"ok": map[string]any{"type": "boolean"},
		},
	}
	validStruct := &jsonschema.Schema{Type: "array"}

	tests := []struct {
		name    string
		input   any
		wantNil bool
	}{
		{name: "untyped nil", input: nil, wantNil: true},
		{name: "typed nil jsonschema.Schema", input: typedNilSchema, wantNil: true},
		{name: "json null", input: json.RawMessage("null"), wantNil: true},
		{name: "invalid json raw message", input: json.RawMessage("{bad"), wantNil: true},
		{name: "unmarshalable value", input: make(chan int), wantNil: true},
		{name: "valid map preserved", input: validMap, wantNil: false},
		{name: "valid struct preserved", input: validStruct, wantNil: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := sanitizeOutputSchema(tc.input)
			if tc.wantNil {
				assert.Nil(t, got)
			} else {
				assert.Equal(t, tc.input, got)
			}

			srv := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "1.0"}, nil)
			assert.NotPanics(t, func() {
				srv.AddTool(&mcp.Tool{
					Name:         "t",
					InputSchema:  map[string]any{"type": "object"},
					OutputSchema: got,
				}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					return &mcp.CallToolResult{}, nil
				})
			})
		})
	}
}

func TestSafeAddToolRecoversPanic(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.DiscardHandler)
	srv := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "1.0"}, nil)
	noop := func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	}

	// Nil InputSchema causes go-sdk Server.AddTool to panic; safeAddTool must recover.
	assert.False(t, safeAddTool(srv, &mcp.Tool{Name: "broken_tool", InputSchema: nil}, noop, logger))

	// Valid tool registers cleanly.
	assert.True(t, safeAddTool(srv, &mcp.Tool{
		Name:        "healthy_tool",
		InputSchema: map[string]any{"type": "object"},
	}, noop, logger))
}

type closeCountConn struct {
	net.Conn
	mu     sync.Mutex
	closes int
}

func (c *closeCountConn) Close() error {
	c.mu.Lock()
	c.closes++
	c.mu.Unlock()
	return c.Conn.Close()
}

func (c *closeCountConn) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closes
}

func TestBuildHijackedTransportDrainsBufferWithoutDoubleClose(t *testing.T) {
	t.Parallel()

	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	counted := &closeCountConn{Conn: c1}

	go func() {
		_, _ = c2.Write([]byte("buffered-prefix|rest-of-stream"))
		_ = c2.Close()
	}()

	br := bufio.NewReader(counted)
	_, err := br.Peek(len("buffered-prefix|"))
	require.NoError(t, err)
	require.Positive(t, br.Buffered())

	transport := buildHijackedTransport(counted, br)
	all, err := io.ReadAll(transport.Reader)
	require.NoError(t, err)
	assert.Equal(t, "buffered-prefix|rest-of-stream", string(all))

	// Closing both Reader and Writer (as go-sdk IOTransport.rwc.Close does) must close conn only once.
	require.NoError(t, transport.Reader.Close())
	require.NoError(t, transport.Writer.Close())
	assert.Equal(t, 1, counted.closeCount())

	// Also verify nil/unbuffered reader path.
	p1, p2 := net.Pipe()
	t.Cleanup(func() {
		_ = p1.Close()
		_ = p2.Close()
	})
	t2 := buildHijackedTransport(p1, bufio.NewReader(bytes.NewReader(nil)))
	assert.NotNil(t, t2)
}

func TestPassthroughEndToEnd(t *testing.T) {
	runtimeDir := shortTempDir(t)
	customCwd := shortTempDir(t)
	resolvedCwd, err := filepath.EvalSymlinks(customCwd)
	require.NoError(t, err)

	t.Setenv("TEST_HUB_ALLOWED", "allowed-val")
	t.Setenv("TEST_HUB_SECRET", "must-not-leak")

	sessSrv := mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "sess")
	sessSrv.Env = []string{"TEST_HUB_ALLOWED"}

	sharedSrv := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "shared")

	profSrv := mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "profiled")
	profSrv.Profiles = []string{"special"}

	brokenSrv := mockUpstreamConfig(config.ScopeSession, "fail")

	cfg := &config.Config{
		Servers: map[string]config.ServerConfig{
			"sess":   sessSrv,
			"shr":    sharedSrv,
			"prof":   profSrv,
			"broken": brokenSrv,
		},
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.2.3",
	})

	// Session 1: default profile (should expose sess + shr, skip prof, survive broken).
	session1 := dialTestMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModePassthrough,
		Cwd:        customCwd,
		Version:    "1.2.3",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	listRes, err := session1.ListTools(ctx, nil)
	require.NoError(t, err)

	toolsByName := make(map[string]*mcp.Tool, len(listRes.Tools))
	for _, tool := range listRes.Tools {
		toolsByName[tool.Name] = tool
	}

	// Verify expected <server>__<tool> registrations.
	for _, want := range []string{
		"sess__valid_tool",
		"sess__error_tool",
		"sess__nil_schema_tool",
		"sess__missing_type_tool",
		"shr__valid_tool",
		"shr__error_tool",
		"shr__nil_schema_tool",
		"shr__missing_type_tool",
	} {
		assert.Contains(t, toolsByName, want)
	}
	assert.NotContains(t, toolsByName, "prof__valid_tool")

	// Verify InputSchema, OutputSchema, and Annotations preservation on valid_tool.
	validTool := toolsByName["sess__valid_tool"]
	require.NotNil(t, validTool)
	assert.Equal(t, "Valid Tool", validTool.Title)
	require.NotNil(t, validTool.Annotations)
	assert.Equal(t, "Valid Tool Annotation", validTool.Annotations.Title)
	assert.True(t, validTool.Annotations.ReadOnlyHint)
	assert.True(t, validTool.Annotations.IdempotentHint)
	require.NotNil(t, validTool.Annotations.DestructiveHint)
	assert.False(t, *validTool.Annotations.DestructiveHint)
	require.NotNil(t, validTool.Annotations.OpenWorldHint)
	assert.False(t, *validTool.Annotations.OpenWorldHint)

	outSchema, ok := validTool.OutputSchema.(map[string]any)
	require.True(t, ok, "expected OutputSchema map, got %T", validTool.OutputSchema)
	assert.Equal(t, "object", outSchema["type"])
	assert.Contains(t, outSchema, "properties")

	// Verify malformed upstream InputSchemas were normalized while preserving properties.
	nilSchemaTool := toolsByName["sess__nil_schema_tool"]
	require.NotNil(t, nilSchemaTool)
	nilInMap, ok := nilSchemaTool.InputSchema.(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "object", nilInMap["type"])

	missingTypeTool := toolsByName["sess__missing_type_tool"]
	require.NotNil(t, missingTypeTool)
	missingMap, ok := missingTypeTool.InputSchema.(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "object", missingMap["type"])
	assert.Contains(t, missingMap, "properties")
	assert.Contains(t, missingMap, "required")

	// Invoke sess__valid_tool with arguments and verify cwd, env isolation, and StructuredContent.
	sessCall, err := session1.CallTool(ctx, &mcp.CallToolParams{
		Name:      "sess__valid_tool",
		Arguments: map[string]any{"msg": "hello", "count": 2},
	})
	require.NoError(t, err)
	assert.False(t, sessCall.IsError)
	require.NotNil(t, sessCall.StructuredContent)

	sessPayload := decodeRichPayload(t, sessCall)
	assert.Equal(t, resolvedCwd, sessPayload.Cwd)
	assert.Equal(t, "sess", sessPayload.Tag)
	assert.Equal(t, "allowed-val", sessPayload.Env["TEST_HUB_ALLOWED"])
	assert.NotContains(t, sessPayload.Env, "TEST_HUB_SECRET")
	assert.Contains(t, sessPayload.RawArgs, `"msg":"hello"`)

	// Invoke with nil/empty arguments.
	emptyCall, err := session1.CallTool(ctx, &mcp.CallToolParams{
		Name: "sess__valid_tool",
	})
	require.NoError(t, err)
	emptyPayload := decodeRichPayload(t, emptyCall)
	assert.NotEqual(t, "null", strings.TrimSpace(emptyPayload.RawArgs))

	// Invoke error_tool and verify IsError + StructuredContent are preserved verbatim.
	errCall, err := session1.CallTool(ctx, &mcp.CallToolParams{
		Name: "sess__error_tool",
	})
	require.NoError(t, err)
	assert.True(t, errCall.IsError)
	require.NotEmpty(t, errCall.Content)
	errText, ok := errCall.Content[0].(*mcp.TextContent)
	require.True(t, ok)
	assert.Equal(t, "tool failed cleanly", errText.Text)
	errStruct, ok := errCall.StructuredContent.(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "E_FAIL", errStruct["code"])

	// Invoke tools whose schemas were normalized.
	nilCall, err := session1.CallTool(ctx, &mcp.CallToolParams{Name: "sess__nil_schema_tool"})
	require.NoError(t, err)
	require.NotEmpty(t, nilCall.Content)
	assert.Equal(t, "nil-schema-ok", nilCall.Content[0].(*mcp.TextContent).Text)

	// Record shared upstream PID and verify /v1/servers reflects running + error + idle states.
	shrCall1, err := session1.CallTool(ctx, &mcp.CallToolParams{Name: "shr__valid_tool"})
	require.NoError(t, err)
	shrPayload1 := decodeRichPayload(t, shrCall1)
	assert.Equal(t, "shared", shrPayload1.Tag)

	apiClient := NewClient(sockPath)
	srvResp, err := apiClient.Servers(ctx, "")
	require.NoError(t, err)
	byName := make(map[string]ServerStatus, len(srvResp.Servers))
	for _, s := range srvResp.Servers {
		byName[s.Name] = s
	}
	assert.Equal(t, pool.StateRunning, byName["sess"].State)
	assert.Equal(t, 4, byName["sess"].ToolCount)
	assert.Equal(t, pool.StateRunning, byName["shr"].State)
	assert.Equal(t, 4, byName["shr"].ToolCount)
	assert.Equal(t, stateIdle, byName["prof"].State)
	assert.Equal(t, pool.StateError, byName["broken"].State)
	assert.NotEmpty(t, byName["broken"].LastError)

	// Closing session 1 must tear down session-scoped upstream while keeping shared upstream alive.
	require.NoError(t, session1.Close())
	waitForProcessGone(t, sessPayload.PID)
	require.NoError(t, syscall.Kill(shrPayload1.PID, 0), "shared upstream must remain alive after client disconnect")

	// Session 2 with profile="special" exposes prof__* too, reuses shared PID, and spawns fresh sess PID.
	session2 := dialTestMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModePassthrough,
		Profile:    "special",
		Version:    "1.2.3",
	})
	listRes2, err := session2.ListTools(ctx, nil)
	require.NoError(t, err)
	names2 := make([]string, 0, len(listRes2.Tools))
	for _, tool := range listRes2.Tools {
		names2 = append(names2, tool.Name)
	}
	assert.True(t, slices.Contains(names2, "prof__valid_tool"))
	assert.True(t, slices.Contains(names2, "sess__valid_tool"))
	assert.True(t, slices.Contains(names2, "shr__valid_tool"))

	shrCall2, err := session2.CallTool(ctx, &mcp.CallToolParams{Name: "shr__valid_tool"})
	require.NoError(t, err)
	shrPayload2 := decodeRichPayload(t, shrCall2)
	assert.Equal(t, shrPayload1.PID, shrPayload2.PID)

	sessCall2, err := session2.CallTool(ctx, &mcp.CallToolParams{Name: "sess__valid_tool"})
	require.NoError(t, err)
	sessPayload2 := decodeRichPayload(t, sessCall2)
	assert.NotEqual(t, sessPayload.PID, sessPayload2.PID)
}

func TestPassthroughOutputGuardErrorCapAndSchemaPreservation(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.MaxOutputBytes = 64
	cfg.Policy.MaxErrorBytes = 200
	cfg.Servers["rich"] = mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "passthrough-guard")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	sess := dialTestMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModePassthrough,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Normal schema-backed result exceeds MaxOutputBytes (64), yet StructuredContent is preserved verbatim.
	okRes, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "rich__valid_tool"})
	require.NoError(t, err)
	assert.False(t, okRes.IsError)
	require.NotNil(t, okRes.StructuredContent)
	payload := decodeRichPayload(t, okRes)
	assert.Equal(t, "passthrough-guard", payload.Tag)

	// Oversized IsError: true result is head+tail truncated to MaxErrorBytes while keeping StructuredContent.
	errRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "rich__error_tool",
		Arguments: map[string]any{"size": 1000},
	})
	require.NoError(t, err)
	assert.True(t, errRes.IsError)
	require.NotEmpty(t, errRes.Content)
	txt, ok := errRes.Content[0].(*mcp.TextContent)
	require.True(t, ok)
	assert.LessOrEqual(t, len(txt.Text), 200)
	assert.Contains(t, txt.Text, "HEAD:")
	assert.Contains(t, txt.Text, ":TAIL")
	assert.Contains(t, txt.Text, "[truncated ")
	errStruct, ok := errRes.StructuredContent.(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "E_FAIL", errStruct["code"])
}

func decodeRichPayload(t *testing.T, res *mcp.CallToolResult) richToolPayload {
	t.Helper()
	require.NotNil(t, res)
	require.NotEmpty(t, res.Content)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok, "expected *mcp.TextContent, got %T", res.Content[0])
	var payload richToolPayload
	require.NoError(t, json.Unmarshal([]byte(tc.Text), &payload))
	return payload
}
