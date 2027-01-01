package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const (
	mockUpstreamFlag = "--mock-daemon-upstream"
	testSpawnEnv     = "MCP_HUB_DAEMON_TEST_SPAWN"
	// testSpawnDirPrefix marks the line naming the spawned daemon's directory.
	testSpawnDirPrefix = "test daemon directory: "
)

func TestMain(m *testing.M) {
	if len(os.Args) >= 3 && os.Args[1] == mockUpstreamFlag {
		os.Exit(runMockUpstream(os.Args[2], os.Args[3:]))
	}
	if os.Getenv(testSpawnEnv) == "1" && len(os.Args) >= 2 && os.Args[1] == "daemon" {
		os.Exit(runTestSpawnedDaemon())
	}
	os.Exit(testutil.RunWithThrowawayHome(m.Run))
}

func runTestSpawnedDaemon() int {
	fmt.Fprintln(os.Stderr, "test detached daemon starting")
	if wd, err := os.Getwd(); err == nil {
		fmt.Fprintln(os.Stderr, testSpawnDirPrefix+wd)
	}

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
	case "progress":
		return runProgressMockUpstream(extra)
	case "silent": // counts its start in the file named, and answers nothing
		appendCounterLine(extra[0], "start")
		_, _ = io.Copy(io.Discard, os.Stdin)
		return 0
	case "fail": // counts its start where a file is named
		if len(extra) > 0 {
			appendCounterLine(extra[0], "start")
		}
		fmt.Fprintln(os.Stderr, "intentional upstream startup failure")
		return 1
	default:
		fmt.Fprintf(os.Stderr, "unknown mock upstream mode: %s\n", mode)
		return 2
	}
}

func runRichMockUpstream(extra []string) int {
	tag := "default"
	var closeDelay, startDelay time.Duration
	var pidFile string
	for i := 0; i < len(extra)-1; i++ {
		switch extra[i] {
		case "--tag":
			tag = extra[i+1]
		case "--close-delay-ms":
			if ms, err := strconv.Atoi(extra[i+1]); err == nil && ms > 0 {
				closeDelay = time.Duration(ms) * time.Millisecond
			}
		case "--start-delay-ms":
			if ms, err := strconv.Atoi(extra[i+1]); err == nil && ms > 0 {
				startDelay = time.Duration(ms) * time.Millisecond
			}
		case "--pid-file":
			pidFile = extra[i+1]
		}
	}
	if pidFile != "" {
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600)
	}
	if startDelay > 0 {
		time.Sleep(startDelay)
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
	return testutil.ShortTempDir(t, "mcphub-*")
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
	if opts.AuthDir == "" {
		opts.AuthDir = filepath.Join(opts.RuntimeDir, "auth")
	}
	if opts.TrustPath == "" {
		opts.TrustPath = config.TrustedPath(filepath.Dir(opts.ConfigPath))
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
		return testutil.ProcessGone(pid)
	}, 4*time.Second, 25*time.Millisecond, "expected process %d to exit", pid)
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
	// Windows may report the same folder under its short (8.3) name.
	gotCwd, err := filepath.EvalSymlinks(sessPayload.Cwd)
	require.NoError(t, err)
	assert.Equal(t, resolvedCwd, gotCwd)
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
	require.True(t, testutil.ProcessAlive(shrPayload1.PID), "shared upstream must remain alive after client disconnect")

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

func runProgressMockUpstream(extra []string) int {
	var startedFile, canceledFile string
	for i := 0; i < len(extra)-1; i++ {
		switch extra[i] {
		case "--started-file":
			startedFile = extra[i+1]
		case "--canceled-file":
			canceledFile = extra[i+1]
		}
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-progress", Version: "1.0.0"}, nil)
	falseVal := false

	srv.AddTool(&mcp.Tool{
		Name:        "emit_progress",
		Description: "emits ordered progress notifications back to the caller",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"steps": map[string]any{"type": "integer"},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: &falseVal,
		},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		steps := 3
		var args struct {
			Steps int `json:"steps"`
		}
		if len(req.Params.Arguments) > 0 && json.Unmarshal(req.Params.Arguments, &args) == nil && args.Steps > 0 {
			steps = args.Steps
		}
		tok := req.Params.GetProgressToken()
		if tok != nil {
			for i := 1; i <= steps; i++ {
				_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
					ProgressToken: tok,
					Progress:      float64(i),
					Total:         float64(steps),
					Message:       fmt.Sprintf("step-%d", i),
				})
			}
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("steps:%d", steps)}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "wait_cancel",
		Description: "blocks until canceled by client notifications/cancelled",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: &falseVal,
		},
	}, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if startedFile != "" {
			_ = os.WriteFile(startedFile, []byte("started\n"), 0o600)
		}
		select {
		case <-ctx.Done():
			if canceledFile != "" {
				_ = os.WriteFile(canceledFile, []byte("canceled\n"), 0o600)
			}
			return nil, ctx.Err()
		case <-time.After(10 * time.Second):
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "timed-out"}},
			}, nil
		}
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func dialTestMCPClientWithOpts(t *testing.T, opts DialMCPOptions, clientOpts *mcp.ClientOptions) *mcp.ClientSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := DialMCP(ctx, opts)
	require.NoError(t, err)

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, clientOpts)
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

func TestNormalizeProgressTokenAndSink(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		input  any
		want   any
		wantOK bool
	}{
		{name: "non-empty string", input: "tok-1", want: "tok-1", wantOK: true},
		{name: "empty string rejected", input: "", wantOK: false},
		{name: "int preserved", input: int(7), want: int(7), wantOK: true},
		{name: "int32 preserved", input: int32(8), want: int32(8), wantOK: true},
		{name: "int64 preserved", input: int64(9), want: int64(9), wantOK: true},
		{name: "whole float64 normalized to int64", input: float64(42), want: int64(42), wantOK: true},
		{name: "negative whole float64 normalized", input: float64(-5), want: int64(-5), wantOK: true},
		{name: "fractional float64 rejected", input: float64(1.5), wantOK: false},
		{name: "NaN rejected", input: math.NaN(), wantOK: false},
		{name: "Inf rejected", input: math.Inf(1), wantOK: false},
		{name: "overflow float64 rejected", input: float64(1 << 63), wantOK: false},
		{name: "json.Number integer", input: json.Number("123"), want: int64(123), wantOK: true},
		{name: "json.Number whole float", input: json.Number("12.0"), want: int64(12), wantOK: true},
		{name: "json.Number fractional rejected", input: json.Number("12.5"), wantOK: false},
		{name: "json.Number invalid rejected", input: json.Number("abc"), wantOK: false},
		{name: "nil rejected", input: nil, wantOK: false},
		{name: "bool rejected", input: true, wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := normalizeProgressToken(tc.input)
			assert.Equal(t, tc.wantOK, ok)
			if tc.wantOK {
				assert.Equal(t, tc.want, got)
			}
		})
	}

	t.Run("progressSinkForRequest returns nil for nil/missing/invalid tokens", func(t *testing.T) {
		t.Parallel()
		logger := slog.New(slog.DiscardHandler)
		assert.Nil(t, progressSinkForRequest(nil, logger))
		assert.Nil(t, progressSinkForRequest(&mcp.CallToolRequest{}, logger))
		assert.Nil(t, progressSinkForRequest(&mcp.CallToolRequest{
			Params:  &mcp.CallToolParamsRaw{},
			Session: &mcp.ServerSession{},
		}, logger))

		badParams := &mcp.CallToolParamsRaw{}
		badParams.SetMeta(map[string]any{"progressToken": 1.25})
		assert.Nil(t, progressSinkForRequest(&mcp.CallToolRequest{
			Params:  badParams,
			Session: &mcp.ServerSession{},
		}, logger))
	})
}

func TestPassthroughProgressAndCancellationForwarding(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	startedFile := filepath.Join(runtimeDir, "cancel-started")
	canceledFile := filepath.Join(runtimeDir, "cancel-done")

	httpSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{tag: "http-prog"})

	cfg := config.Default()
	cfg.Servers["prog"] = mockUpstreamConfig(
		config.ScopeSession, "progress",
		"--started-file", startedFile,
		"--canceled-file", canceledFile,
	)
	cfg.Servers["rhttp"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       httpSrv.server.URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	var (
		mu       sync.Mutex
		received []*mcp.ProgressNotificationParams
	)
	sess := dialTestMCPClientWithOpts(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModePassthrough,
		Version:    "1.0.0",
	}, &mcp.ClientOptions{
		ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
			mu.Lock()
			cp := *req.Params
			received = append(received, &cp)
			mu.Unlock()
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("forwards string and numeric float64->int64 progress tokens over stdio and HTTP", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			toolName string
			token    any
			wantTok  any
		}{
			{name: "stdio string token", toolName: "prog__emit_progress", token: "str-tok-1", wantTok: "str-tok-1"},
			{name: "stdio numeric token", toolName: "prog__emit_progress", token: int64(42), wantTok: float64(42)},
			{name: "http numeric token", toolName: "rhttp__emit_progress", token: int64(99), wantTok: float64(99)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mu.Lock()
				received = nil
				mu.Unlock()

				params := &mcp.CallToolParams{
					Name:      tc.toolName,
					Arguments: map[string]any{"steps": 3},
				}
				params.SetProgressToken(tc.token)

				res, err := sess.CallTool(ctx, params)
				require.NoError(t, err)
				assert.False(t, res.IsError)

				require.Eventually(t, func() bool {
					mu.Lock()
					defer mu.Unlock()
					return len(received) == 3
				}, 2*time.Second, 15*time.Millisecond)

				mu.Lock()
				got := slices.Clone(received)
				mu.Unlock()
				for i, p := range got {
					assert.Equal(t, tc.wantTok, p.ProgressToken)
					assert.InDelta(t, float64(i+1), p.Progress, 0.001)
					assert.InDelta(t, 3.0, p.Total, 0.001)
					assert.Equal(t, fmt.Sprintf("step-%d", i+1), p.Message)
				}
			})
		}
	})

	t.Run("canceling downstream callCtx sends notifications/cancelled upstream", func(t *testing.T) {
		callCtx, cancelCall := context.WithCancel(ctx)
		callErrCh := make(chan error, 1)
		go func() {
			_, err := sess.CallTool(callCtx, &mcp.CallToolParams{Name: "prog__wait_cancel"})
			callErrCh <- err
		}()

		waitForFile(t, startedFile)
		cancelCall()

		select {
		case err := <-callErrCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for canceled CallTool to return")
		}
		waitForFile(t, canceledFile)
	})
}

func TestPassthroughHTTPAuthRequiredSessionResetAndRepoIsolation(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	authDir := filepath.Join(runtimeDir, "auth")
	var failCalls401, resetNextCall atomic.Bool
	streamSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:              "stream-ok",
		requireBearer:    "valid-oauth-tok",
		failCallsWith401: &failCalls401,
		resetNextCall:    &resetNextCall,
	})
	sseSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		mode: "sse",
		tag:  "sse-ok",
	})

	// Seed valid OAuth token so initial passthrough connect registers streamSrv's tools.
	tokenStore := auth.NewFileStore(config.TokensPath(authDir))
	require.NoError(t, tokenStore.Put(auth.TokenRecord{
		Server:   "oauthsrv",
		Endpoint: streamSrv.server.URL,
		Token: &oauth2.Token{
			AccessToken: "valid-oauth-tok",
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Hour),
		},
	}))

	cfg := config.Default()
	cfg.Servers["oauthsrv"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       streamSrv.server.URL,
		Auth:      config.AuthOAuth,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["ssesrv"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       sseSrv.server.URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	// Create Repo A (trusted), Repo B (trusted, same server name "local"), and Repo C (untrusted).
	repoA := createTestGitRepo(t, "repo-a")
	repoACfg := writeRepoConfig(t, repoA, map[string]config.ServerConfig{
		"local": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "repo-a"),
	})
	trustRepoConfig(t, trustPath, repoACfg)

	repoB := createTestGitRepo(t, "repo-b")
	repoBCfg := writeRepoConfig(t, repoB, map[string]config.ServerConfig{
		"local": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "repo-b"),
	})
	trustRepoConfig(t, trustPath, repoBCfg)

	repoC := createTestGitRepo(t, "repo-c")
	_ = writeRepoConfig(t, repoC, map[string]config.ServerConfig{
		"secret_repo": mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "must-never-run"),
	})

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		AuthDir:    authDir,
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Session A in repoA sees repoA's "local" + global HTTP/SSE servers.
	sessA := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Mode: ModePassthrough, Cwd: repoA})
	resA := decodeRichPayload(t, mustCallTool(ctx, t, sessA, "local__valid_tool"))
	assert.Equal(t, "repo-a", resA.Tag)

	sseCall := mustCallTool(ctx, t, sessA, "ssesrv__ping")
	assert.False(t, sseCall.IsError)
	assert.Equal(t, "sse-ok", extractResultText(t, sseCall))

	// Session B in repoB sees repoB's "local" independently (different PID & tag).
	sessB := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Mode: ModePassthrough, Cwd: repoB})
	resB := decodeRichPayload(t, mustCallTool(ctx, t, sessB, "local__valid_tool"))
	assert.Equal(t, "repo-b", resB.Tag)
	assert.NotEqual(t, resA.PID, resB.PID)

	// Session C in untrusted repoC MUST NOT expose or spawn "secret_repo".
	sessC := dialTestMCPClient(t, DialMCPOptions{SocketPath: sockPath, Mode: ModePassthrough, Cwd: repoC})
	listC, err := sessC.ListTools(ctx, nil)
	require.NoError(t, err)
	for _, tool := range listC.Tools {
		assert.NotContains(t, tool.Name, "secret_repo__")
		assert.NotContains(t, tool.Name, "local__")
	}

	// Runtime 401 on oauthsrv__ping returns IsError: true naming `hub login oauthsrv` and sets state: auth_required.
	failCalls401.Store(true)
	authRes := mustCallTool(ctx, t, sessA, "oauthsrv__ping")
	assert.True(t, authRes.IsError)
	assert.Contains(t, extractResultText(t, authRes), "hub login oauthsrv")

	apiClient := NewClient(sockPath)
	srvResp, err := apiClient.Servers(ctx, "")
	require.NoError(t, err)
	byName := make(map[string]ServerStatus, len(srvResp.Servers))
	for _, s := range srvResp.Servers {
		byName[s.Name] = s
	}
	assert.Equal(t, StateAuthRequired, byName["oauthsrv"].State)

	// Clear 401 and verify post-session HTTP 404 returns IsError: true mentioning session reset without retry,
	// and a subsequent retry on the SAME passthrough session automatically reconnects and succeeds (R2/S1).
	failCalls401.Store(false)
	callsBefore := streamSrv.callCount.Load()
	resetNextCall.Store(true)
	resetRes := mustCallTool(ctx, t, sessA, "oauthsrv__ping")
	assert.True(t, resetRes.IsError)
	assert.Contains(t, strings.ToLower(extractResultText(t, resetRes)), "session")
	assert.Equal(t, callsBefore, streamSrv.callCount.Load(), "post-session 404 must not retry CallTool")

	retryRes := mustCallTool(ctx, t, sessA, "oauthsrv__ping")
	assert.False(t, retryRes.IsError, "subsequent retry after 404 reset must reconnect seamlessly")
	assert.Equal(t, "stream-ok", extractResultText(t, retryRes))
	assert.Equal(t, callsBefore+1, streamSrv.callCount.Load())

	// Evict shared OAuth upstream via logout + reload; live passthrough session must detect dead handle,
	// fail with actionable `hub login oauthsrv` hint, and recover once logged back in.
	require.NoError(t, tokenStore.Delete("oauthsrv"))
	_, err = apiClient.Reload(ctx)
	require.NoError(t, err)

	loggedOutRes := mustCallTool(ctx, t, sessA, "oauthsrv__ping")
	assert.True(t, loggedOutRes.IsError)
	assert.Contains(t, extractResultText(t, loggedOutRes), "hub login oauthsrv")

	require.NoError(t, tokenStore.Put(auth.TokenRecord{
		Server:   "oauthsrv",
		Endpoint: streamSrv.server.URL,
		Token: &oauth2.Token{
			AccessToken: "valid-oauth-tok",
			TokenType:   "Bearer",
			Expiry:      time.Now().Add(time.Hour),
		},
	}))
	reloginRes := mustCallTool(ctx, t, sessA, "oauthsrv__ping")
	assert.False(t, reloginRes.IsError)
	assert.Equal(t, "stream-ok", extractResultText(t, reloginRes))
}

func TestUntrustReloadTerminatesSessionScopeRepoUpstreams(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["global_sess"] = mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "global-alive")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	repoDir := createTestGitRepo(t, "session-untrust")
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
		"repo_sess": mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "repo-sess-v1"),
	})
	trustRepoConfig(t, trustPath, repoCfgPath)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		TrustPath:  trustPath,
		Version:    "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Start a live passthrough session and a live meta session using session-scope repo_sess.
	ptSess := dialTestMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModePassthrough,
		Cwd:        repoDir,
		Version:    "1.0.0",
	})
	ptRepoPayload := decodeRichPayload(t, mustCallTool(ctx, t, ptSess, "repo_sess__valid_tool"))
	assert.Equal(t, "repo-sess-v1", ptRepoPayload.Tag)
	ptGlobalPayload := decodeRichPayload(t, mustCallTool(ctx, t, ptSess, "global_sess__valid_tool"))
	assert.Equal(t, "global-alive", ptGlobalPayload.Tag)

	metaSess := dialMetaMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModeMeta,
		Cwd:        repoDir,
		Version:    "1.0.0",
	}, nil, nil)
	metaCall, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "repo_sess__valid_tool"},
	})
	require.NoError(t, err)
	assert.False(t, metaCall.IsError)
	metaRepoPayload := decodeRichPayload(t, metaCall)
	assert.NotEqual(t, ptRepoPayload.PID, metaRepoPayload.PID)

	// Untrust repo and trigger POST /v1/reload: BOTH session-scope repo subprocesses must exit,
	// while the global session-scope subprocess in ptSess remains running.
	removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
	require.NoError(t, err)
	assert.True(t, removed)

	apiClient := NewClient(sockPath)
	_, err = apiClient.Reload(ctx)
	require.NoError(t, err)

	waitForProcessGone(t, ptRepoPayload.PID)
	waitForProcessGone(t, metaRepoPayload.PID)
	require.True(t, testutil.ProcessAlive(ptGlobalPayload.PID), "global session upstream must survive repo untrust")

	// Subsequent calls on BOTH still-connected sessions must fail closed without respawning repo_sess.
	ptAfter := mustCallTool(ctx, t, ptSess, "repo_sess__valid_tool")
	assert.True(t, ptAfter.IsError)
	assert.Contains(t, extractResultText(t, ptAfter), "hub trust")

	ptGlobalAfter := decodeRichPayload(t, mustCallTool(ctx, t, ptSess, "global_sess__valid_tool"))
	assert.Equal(t, ptGlobalPayload.PID, ptGlobalAfter.PID)

	metaAfter, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "repo_sess__valid_tool"},
	})
	require.NoError(t, err)
	assert.True(t, metaAfter.IsError)
	assert.Contains(t, extractResultText(t, metaAfter), "hub trust")
}

func TestExecPassthroughToolCallReconnectCanceled(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "rich")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	d := newTestDaemonDirect(t, Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath})

	t.Run("canceled context during reconnect returns error and aborts pending MRTR", func(t *testing.T) {
		b := d.bridges.ensure("sess-cancel")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-cancel") })

		meta := mrtrCallMeta{
			method:     mcpMethodCallTool,
			poolKey:    "srv",
			serverName: "srv",
			targetKey:  "srv__valid_tool",
		}
		token, err := b.mrtr.storeNativeEntry(meta, false, nativePhaseForwardUpstream, "up-state", nil, nil, nil)
		require.NoError(t, err)

		callCtx, cancel := context.WithCancel(t.Context())
		cancel()
		callCtx, rec := newCallRecord(callCtx, doorPassthrough, "srv__valid_tool", nil)
		callCtx = context.WithValue(callCtx, callRecordKey{}, rec)

		handle := &passthroughServerHandle{
			serverName: "srv",
			sessionID:  "sess-cancel",
		}
		req := &mcp.CallToolRequest{
			Params: &mcp.CallToolParamsRaw{
				Name:         "srv__valid_tool",
				RequestState: token,
			},
		}

		res, callErr := d.execPassthroughToolCall(callCtx, req, handle, "valid_tool", "srv__valid_tool", false, func() int { return 1024 })
		assert.Nil(t, res)
		require.ErrorIs(t, callErr, context.Canceled)
		assert.Equal(t, outcomeCancelled, rec.outcome)

		_, _, consumeErr := b.mrtr.consumeToken(token, meta)
		assert.Error(t, consumeErr, "pending MRTR token should be aborted on reconnect cancellation")
	})

	t.Run("unconfigured server returns tool error without transport error", func(t *testing.T) {
		handle := &passthroughServerHandle{
			serverName: "missing",
			sessionID:  "sess-missing",
		}
		res, callErr := d.execPassthroughToolCall(t.Context(), nil, handle, "tool", "missing__tool", false, func() int { return 1024 })
		require.NoError(t, callErr)
		require.NotNil(t, res)
		assert.True(t, res.IsError)
		assert.Contains(t, extractResultText(t, res), "no longer configured")
	})
}
