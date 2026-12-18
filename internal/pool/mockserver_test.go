package pool

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
)

const (
	testHelperEnv  = "MCP_HUB_POOL_TEST_HELPER"
	mockServerFlag = "--mock-mcp-server"
)

func TestMain(m *testing.M) {
	if len(os.Args) >= 3 && os.Args[1] == mockServerFlag {
		os.Exit(runMockServer(os.Args[2], os.Args[3:]))
	}
	if mode := os.Getenv(testHelperEnv); mode != "" {
		os.Exit(runMockServer(mode, nil))
	}
	os.Exit(m.Run())
}

type echoInfoPayload struct {
	PID              int               `json:"pid"`
	Cwd              string            `json:"cwd"`
	Env              map[string]string `json:"env"`
	RawArgs          string            `json:"raw_args"`
	ProtocolVersion  string            `json:"protocol_version"`
	HasRootsV2       bool              `json:"has_roots_v2"`
	RootsListChanged bool              `json:"roots_list_changed"`
	HasSampling      bool              `json:"has_sampling"`
	HasElicitation   bool              `json:"has_elicitation"`
	ClientName       string            `json:"client_name"`
	ClientVersion    string            `json:"client_version"`
}

type slowCallPayload struct {
	PID           int   `json:"pid"`
	ActiveAtStart int64 `json:"active_at_start"`
	MaxConcurrent int64 `json:"max_concurrent"`
}

type grandchildPayload struct {
	PID           int `json:"pid"`
	GrandchildPID int `json:"grandchild_pid"`
}

func mockSpec(t *testing.T, name, scope, mode string, extraArgs ...string) UpstreamSpec {
	t.Helper()
	args := make([]string, 0, 2+len(extraArgs))
	args = append(args, mockServerFlag, mode)
	args = append(args, extraArgs...)
	return UpstreamSpec{
		Name:    name,
		Command: os.Args[0],
		Args:    args,
		Scope:   scope,
	}
}

func newTestPool(t *testing.T, opts Options) *Pool {
	t.Helper()
	if opts.ConnectTimeout == 0 {
		opts.ConnectTimeout = 5 * time.Second
	}
	if opts.ListToolsTimeout == 0 {
		opts.ListToolsTimeout = 5 * time.Second
	}
	if opts.TerminateDuration == 0 {
		opts.TerminateDuration = 300 * time.Millisecond
	}
	p := New(opts)
	t.Cleanup(func() {
		_ = p.Close(context.Background())
	})
	return p
}

func decodeTextJSON[T any](t *testing.T, res *mcp.CallToolResult) T {
	t.Helper()
	require.NotNil(t, res)
	require.NotEmpty(t, res.Content)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok, "expected *mcp.TextContent, got %T", res.Content[0])
	var out T
	require.NoError(t, json.Unmarshal([]byte(tc.Text), &out))
	return out
}

func runMockServer(mode string, extra []string) int {
	switch mode {
	case "normal":
		return runNormalMockServer(extra)
	case "no-tools":
		return runNoToolsMockServer()
	case "slow":
		return runSlowMockServer()
	case "legacy":
		return runLegacyMockServer()
	case "fail-handshake":
		return runFailHandshakeMockServer()
	case "grandchild":
		return runGrandchildMockServer(extra)
	case "crash":
		return runCrashMockServer(extra)
	case "hang-tools":
		return runHangToolsMockServer(extra)
	case "hang-handshake":
		time.Sleep(30 * time.Second)
		return 1
	case "progress":
		return runProgressMockServer()
	default:
		fmt.Fprintf(os.Stderr, "unknown mock mode: %s\n", mode)
		return 2
	}
}

func parseMockFlags(args []string) map[string]string {
	flags := make(map[string]string)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "--") {
			continue
		}
		if i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") {
			flags[arg] = args[i+1]
			i++
		} else {
			flags[arg] = "true"
		}
	}
	return flags
}

func appendLineFile(path, line string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = f.WriteString(line + "\n")
	return err
}

func buildEchoInfoHandler() mcp.ToolHandler {
	return func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		cwd, _ := os.Getwd()
		envMap := make(map[string]string)
		for _, kv := range os.Environ() {
			k, v, ok := strings.Cut(kv, "=")
			if ok {
				envMap[k] = v
			}
		}

		payload := echoInfoPayload{
			PID:     os.Getpid(),
			Cwd:     cwd,
			Env:     envMap,
			RawArgs: string(req.Params.Arguments),
		}
		if initParams := req.Session.InitializeParams(); initParams != nil {
			payload.ProtocolVersion = initParams.ProtocolVersion
			if initParams.ClientInfo != nil {
				payload.ClientName = initParams.ClientInfo.Name
				payload.ClientVersion = initParams.ClientInfo.Version
			}
			if caps := initParams.Capabilities; caps != nil {
				//nolint:staticcheck // SA1019: explicitly verify deprecated roots/sampling capabilities are disabled
				payload.HasRootsV2 = caps.RootsV2 != nil
				//nolint:staticcheck // SA1019: explicitly verify deprecated roots/sampling capabilities are disabled
				payload.RootsListChanged = caps.Roots.ListChanged
				//nolint:staticcheck // SA1019: explicitly verify deprecated roots/sampling capabilities are disabled
				payload.HasSampling = caps.Sampling != nil
				payload.HasElicitation = caps.Elicitation != nil
			}
		}

		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	}
}

func runNormalMockServer(extra []string) int {
	flags := parseMockFlags(extra)
	if startsFile := flags["--starts-file"]; startsFile != "" {
		_ = appendLineFile(startsFile, strconv.Itoa(os.Getpid()))
	}
	if delayStr := flags["--start-delay-ms"]; delayStr != "" {
		if ms, err := strconv.Atoi(delayStr); err == nil && ms > 0 {
			time.Sleep(time.Duration(ms) * time.Millisecond)
		}
	}

	fmt.Fprintln(os.Stderr, "mock-normal ready")

	srv := mcp.NewServer(
		&mcp.Implementation{Name: "mock-normal", Version: "1.0.0"},
		&mcp.ServerOptions{PageSize: 2},
	)
	objSchema := map[string]any{"type": "object"}

	srv.AddTool(&mcp.Tool{Name: "echo_info", Description: "echo process info", InputSchema: objSchema}, buildEchoInfoHandler())
	for _, name := range []string{"tool_2", "tool_3", "tool_4"} {
		toolName := name
		srv.AddTool(&mcp.Tool{Name: toolName, Description: "static tool", InputSchema: objSchema},
			func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{
					Content: []mcp.Content{&mcp.TextContent{Text: toolName}},
				}, nil
			})
	}
	srv.AddTool(&mcp.Tool{Name: "tool_5", Description: "optionally registers a dynamic tool", InputSchema: objSchema},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			var args struct {
				AddTool string `json:"add_tool"`
			}
			_ = json.Unmarshal(req.Params.Arguments, &args)
			if args.AddTool != "" {
				added := args.AddTool
				srv.AddTool(&mcp.Tool{Name: added, Description: "dynamic tool", InputSchema: objSchema},
					func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
						return &mcp.CallToolResult{
							Content: []mcp.Content{&mcp.TextContent{Text: added}},
						}, nil
					})
			}
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "tool_5"}},
			}, nil
		})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func runNoToolsMockServer() int {
	srv := mcp.NewServer(
		&mcp.Implementation{Name: "mock-no-tools", Version: "1.0.0"},
		&mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{}},
	)
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func runSlowMockServer() int {
	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-slow", Version: "1.0.0"}, nil)
	var active atomic.Int64
	var maxSeen atomic.Int64

	srv.AddTool(&mcp.Tool{
		Name:        "sleep",
		Description: "sleeps for ms milliseconds",
		InputSchema: map[string]any{"type": "object"},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			MS int `json:"ms"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.MS <= 0 {
			args.MS = 150
		}

		cur := active.Add(1)
		defer active.Add(-1)
		for {
			prev := maxSeen.Load()
			if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
				break
			}
		}

		timer := time.NewTimer(time.Duration(args.MS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}

		raw, err := json.Marshal(slowCallPayload{
			PID:           os.Getpid(),
			ActiveAtStart: cur,
			MaxConcurrent: maxSeen.Load(),
		})
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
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
		fmt.Fprintln(os.Stderr, "legacy server rejects server/discover")
		_ = os.Stdout.Close()
		return 1
	}

	srv := mcp.NewServer(
		&mcp.Implementation{Name: "mock-legacy", Version: "1.0.0"},
		&mcp.ServerOptions{SupportedProtocolVersions: []string{LegacyProtocolVersion}},
	)
	srv.AddTool(&mcp.Tool{
		Name:        "echo_info",
		Description: "echo process info on legacy protocol",
		InputSchema: map[string]any{"type": "object"},
	}, buildEchoInfoHandler())

	transport := &mcp.IOTransport{
		Reader: io.NopCloser(io.MultiReader(bytes.NewReader(line), br)),
		Writer: os.Stdout,
	}
	if err := srv.Run(context.Background(), transport); err != nil {
		return 1
	}
	return 0
}

func runFailHandshakeMockServer() int {
	br := bufio.NewReader(os.Stdin)
	_, _ = br.ReadBytes('\n')
	fmt.Fprintln(os.Stderr, "fatal handshake failure")
	return 1
}

func runGrandchildMockServer(extra []string) int {
	flags := parseMockFlags(extra)
	child := exec.CommandContext(context.Background(), "sleep", "30")
	if flags["--inherit-stdout"] == "true" {
		child.Stdout = os.Stdout
	}
	if err := child.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "spawn grandchild: %v\n", err)
		return 1
	}
	grandchildPID := child.Process.Pid

	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-grandchild", Version: "1.0.0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "grandchild_pid",
		Description: "returns server and grandchild PIDs",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		raw, err := json.Marshal(grandchildPayload{
			PID:           os.Getpid(),
			GrandchildPID: grandchildPID,
		})
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func runCrashMockServer(extra []string) int {
	flags := parseMockFlags(extra)
	counterFile := flags["--counter"]
	crashOnceFile := flags["--crash-once"]

	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-crash", Version: "1.0.0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "boom",
		Description: "crashes on first call without retrying",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if counterFile != "" {
			_ = appendLineFile(counterFile, strconv.Itoa(os.Getpid()))
		}
		if crashOnceFile != "" {
			if _, err := os.Stat(crashOnceFile); os.IsNotExist(err) {
				_ = os.WriteFile(crashOnceFile, []byte("crashed\n"), 0o600)
				os.Exit(42)
			}
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "recovered"}},
			}, nil
		}
		os.Exit(42)
		return nil, nil
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func runHangToolsMockServer(extra []string) int {
	flags := parseMockFlags(extra)
	if pidFile := flags["--pid-file"]; pidFile != "" {
		child := exec.CommandContext(context.Background(), "sleep", "30")
		if err := child.Start(); err == nil {
			_ = os.WriteFile(pidFile, []byte(strconv.Itoa(child.Process.Pid)), 0o600)
		}
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-hang-tools", Version: "1.0.0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "dummy",
		Description: "never listed due to hang",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/list" {
				time.Sleep(30 * time.Second)
				return nil, context.DeadlineExceeded
			}
			return next(ctx, method, req)
		}
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

type progressCallPayload struct {
	TokenType string `json:"token_type"`
	Token     string `json:"token"`
	StepsSent int    `json:"steps_sent"`
}

func runProgressMockServer() int {
	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-progress", Version: "1.0.0"}, nil)
	objSchema := map[string]any{"type": "object"}

	srv.AddTool(&mcp.Tool{
		Name:        "emit_progress",
		Description: "emits progress notifications for the caller token",
		InputSchema: objSchema,
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Steps   int    `json:"steps"`
			DelayMS int    `json:"delay_ms"`
			Label   string `json:"label"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.Steps <= 0 {
			args.Steps = 3
		}
		if args.Label == "" {
			args.Label = "step"
		}

		tok := req.Params.GetProgressToken()
		var payload progressCallPayload
		if tok != nil {
			payload.TokenType = fmt.Sprintf("%T", tok)
			if s, ok := tok.(string); ok {
				payload.Token = s
			}
		}

		for i := 1; i <= args.Steps; i++ {
			if tok != nil {
				_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
					ProgressToken: tok,
					Progress:      float64(i),
					Total:         float64(args.Steps),
					Message:       args.Label + "-" + strconv.Itoa(i),
				})
				payload.StepsSent++
			}
			if args.DelayMS > 0 {
				timer := time.NewTimer(time.Duration(args.DelayMS) * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				case <-timer.C:
				}
			}
		}
		// Give jsonrpc2's async notification goroutine a brief scheduling window
		// to deliver the final notification before the tool response returns.
		if tok != nil {
			time.Sleep(15 * time.Millisecond)
		}

		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "wait_cancel",
		Description: "waits until context cancellation and writes marker files",
		InputSchema: objSchema,
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			StartedFile   string `json:"started_file"`
			CancelledFile string `json:"cancelled_file"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.StartedFile != "" {
			_ = os.WriteFile(args.StartedFile, []byte("started\n"), 0o600)
		}
		if tok := req.Params.GetProgressToken(); tok != nil {
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: tok,
				Progress:      0,
				Total:         1,
				Message:       "waiting",
			})
		}

		select {
		case <-ctx.Done():
			if args.CancelledFile != "" {
				_ = os.WriteFile(args.CancelledFile, []byte("cancelled\n"), 0o600)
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
