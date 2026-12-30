package pool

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
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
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
	os.Exit(testutil.RunWithThrowawayHome(m.Run))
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
	// Cleanups run last first: the servers end before the folders they run in are
	// removed. Windows does not remove a folder that is in use.
	_ = t.TempDir()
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
	case "sleep":
		time.Sleep(30 * time.Second)
		return 0
	case "ignore-term":
		signal.Ignore(syscall.SIGTERM)
		if err := os.WriteFile(parseMockFlags(extra)["--ready"], nil, 0o600); err != nil {
			return 1
		}
		time.Sleep(30 * time.Second)
		return 0
	case "tree":
		child := exec.CommandContext(context.Background(), os.Args[0], mockServerFlag, "sleep")
		if err := child.Start(); err != nil {
			return 1
		}
		if err := appendLineFile(parseMockFlags(extra)["--pid-file"], strconv.Itoa(child.Process.Pid)); err != nil {
			return 1
		}
		time.Sleep(30 * time.Second)
		return 0
	case "linger":
		// Serves as usual, then ignores its closed input and SIGTERM.
		signal.Ignore(syscall.SIGTERM)
		runNormalMockServer(extra)
		time.Sleep(30 * time.Second)
		return 0
	case "hang-handshake":
		time.Sleep(30 * time.Second)
		return 1
	case "helper", "helper-hang-handshake", "helper-quiet":
		return runHelperMockServer(mode, extra)
	case "progress":
		return runProgressMockServer()
	case "full":
		return runFullMockServer(extra)
	case "bridge":
		return runBridgeMockServer(extra)
	default:
		fmt.Fprintf(os.Stderr, "unknown mock mode: %s\n", mode)
		return 2
	}
}

// runHelperMockServer starts a process in its own group that ignores SIGTERM and,
// unless the mode is quiet, holds stderr. It exits itself once its input is closed.
func runHelperMockServer(mode string, extra []string) int {
	flags := parseMockFlags(extra)
	ready := flags["--pid-file"] + ".ready"
	child := exec.CommandContext(context.Background(), os.Args[0], mockServerFlag, "ignore-term", "--ready", ready)
	if mode != "helper-quiet" {
		child.Stderr = os.Stderr
	}
	if err := child.Start(); err != nil {
		return 1
	}
	for _, err := os.Stat(ready); err != nil; _, err = os.Stat(ready) {
		time.Sleep(time.Millisecond)
	}
	if err := appendLineFile(flags["--pid-file"], strconv.Itoa(child.Process.Pid)); err != nil {
		return 1
	}
	if mode != "helper-hang-handshake" {
		return runNormalMockServer(extra)
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
	return 0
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

// waitForFile returns once the test has written path. It is bounded, so that a
// server whose test process died does not stay.
func waitForFile(path string) {
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if _, err := os.Stat(path); err == nil {
			return
		}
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
	if release := flags["--start-after"]; release != "" {
		waitForFile(release)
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
		Description: "sleeps for ms milliseconds, or until the file until is written",
		InputSchema: map[string]any{"type": "object"},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			MS    int    `json:"ms"`
			Until string `json:"until"`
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

		if args.Until != "" {
			_ = appendLineFile(args.Until+".entered", "entered")
			waitForFile(args.Until)
		} else {
			timer := time.NewTimer(time.Duration(args.MS) * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-timer.C:
			}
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
	child := exec.CommandContext(context.Background(), os.Args[0], mockServerFlag, "sleep")
	if flags["--inherit-stdout"] == "true" {
		child.Stdout = os.Stdout
	}
	if flags["--detach"] == "true" {
		detach(child)
		child.Stderr = os.Stderr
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
		child := exec.CommandContext(context.Background(), os.Args[0], mockServerFlag, "sleep")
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

type fullMockConfig struct {
	legacy           bool
	resourcesErrCode int
	templatesErrCode int
	promptsErrCode   int
	slowStartedFile  string
	slowStartedCh    chan<- struct{}
}

type fullMockState struct {
	mu               sync.Mutex
	subscribed       map[string]int
	listenCount      atomic.Int32
	subscribeCalls   atomic.Int32
	unsubscribeCalls atomic.Int32
	activeSlow       atomic.Int64
	maxSlow          atomic.Int64
}

type fullStatsPayload struct {
	ProtocolVersion  string   `json:"protocol_version"`
	ListenCount      int32    `json:"listen_count"`
	SubscribeCalls   int32    `json:"subscribe_calls"`
	UnsubscribeCalls int32    `json:"unsubscribe_calls"`
	SubscribedURIs   []string `json:"subscribed_uris"`
	ActiveSlow       int64    `json:"active_slow"`
	MaxSlow          int64    `json:"max_slow"`
}

func runFullMockServer(extra []string) int {
	flags := parseMockFlags(extra)
	cfg := fullMockConfig{
		legacy:          flags["--legacy"] == "true",
		slowStartedFile: flags["--slow-started-file"],
	}
	if code, err := strconv.Atoi(flags["--resources-err-code"]); err == nil {
		cfg.resourcesErrCode = code
	}
	if code, err := strconv.Atoi(flags["--templates-err-code"]); err == nil {
		cfg.templatesErrCode = code
	}
	if code, err := strconv.Atoi(flags["--prompts-err-code"]); err == nil {
		cfg.promptsErrCode = code
	}

	srv, _ := newFullMCPServer(cfg)
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func newFullMCPServer(cfg fullMockConfig) (*mcp.Server, *fullMockState) {
	state := &fullMockState{
		subscribed: make(map[string]int),
	}
	opts := &mcp.ServerOptions{
		PageSize: 2,
		SubscribeHandler: func(_ context.Context, req *mcp.SubscribeRequest) error {
			state.subscribeCalls.Add(1)
			state.mu.Lock()
			state.subscribed[req.Params.URI]++
			state.mu.Unlock()
			return nil
		},
		UnsubscribeHandler: func(_ context.Context, req *mcp.UnsubscribeRequest) error {
			state.unsubscribeCalls.Add(1)
			state.mu.Lock()
			if cur := state.subscribed[req.Params.URI]; cur <= 1 {
				delete(state.subscribed, req.Params.URI)
			} else {
				state.subscribed[req.Params.URI] = cur - 1
			}
			state.mu.Unlock()
			return nil
		},
		CompletionHandler: buildFullCompletionHandler(state, cfg),
	}
	if cfg.legacy {
		opts.SupportedProtocolVersions = []string{LegacyProtocolVersion}
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-full", Version: "1.0.0"}, opts)
	srv.AddReceivingMiddleware(buildFullMockMiddleware(state, cfg))
	addFullMockResources(srv, state, cfg)
	addFullMockResourceTemplates(srv)
	addFullMockPrompts(srv, state, cfg)
	addFullMockTools(srv, state)
	return srv, state
}

func buildFullMockMiddleware(state *fullMockState, cfg fullMockConfig) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "subscriptions/listen":
				state.listenCount.Add(1)
			case "resources/list":
				if cfg.resourcesErrCode != 0 {
					return nil, &jsonrpc.Error{Code: int64(cfg.resourcesErrCode), Message: "resources/list unsupported"}
				}
			case "resources/templates/list":
				if cfg.templatesErrCode != 0 {
					return nil, &jsonrpc.Error{Code: int64(cfg.templatesErrCode), Message: "resources/templates/list unsupported"}
				}
			case "prompts/list":
				if cfg.promptsErrCode != 0 {
					return nil, &jsonrpc.Error{Code: int64(cfg.promptsErrCode), Message: "prompts/list unsupported"}
				}
			}
			return next(ctx, method, req)
		}
	}
}

func buildFullCompletionHandler(
	state *fullMockState,
	cfg fullMockConfig,
) func(context.Context, *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
	return func(ctx context.Context, req *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
		if req.Params.Argument.Value == "slow" {
			if err := waitSlowOperation(ctx, state, cfg); err != nil {
				return nil, err
			}
			return &mcp.CompleteResult{
				Completion: mcp.CompletionResultDetails{Values: []string{"slow-done"}},
			}, nil
		}

		prefix := req.Params.Argument.Value
		var candidates []string
		hasMore := false
		switch req.Params.Ref.Type {
		case "ref/prompt":
			candidates = []string{"alpha", "alpine", "beta", "gamma"}
			if req.Params.Context != nil && req.Params.Context.Arguments["scope"] == "short" {
				candidates = []string{"alpha"}
			}
		case "ref/resource":
			candidates = []string{"item-1", "item-2", "item-10"}
			hasMore = true
		}

		matched := make([]string, 0, len(candidates))
		for _, c := range candidates {
			if strings.HasPrefix(c, prefix) {
				matched = append(matched, c)
			}
		}
		total := len(matched)
		if hasMore && total > 0 {
			total++
		}
		return &mcp.CompleteResult{
			Completion: mcp.CompletionResultDetails{
				Values:  matched,
				Total:   total,
				HasMore: hasMore && len(matched) > 0,
			},
		}, nil
	}
}

func addFullMockResources(srv *mcp.Server, state *fullMockState, cfg fullMockConfig) {
	doc1Ann := &mcp.Annotations{
		Audience:     []mcp.Role{"user"},
		LastModified: "2026-01-01T00:00:00Z",
	}
	doc1Ann.SetPriority(0)
	srv.AddResource(&mcp.Resource{
		URI:         "file:///doc-1.md",
		Name:        "doc-1",
		Title:       "Document 1",
		Description: "first mock document",
		MIMEType:    "text/markdown",
		Size:        13,
		Annotations: doc1Ann,
		Icons: []mcp.Icon{{
			Source:   "https://example.com/doc.svg",
			MIMEType: "image/svg+xml",
			Sizes:    []string{"any"},
			Theme:    mcp.IconThemeLight,
		}},
		Meta: mcp.Meta{
			"nested": map[string]any{"owner": "team-a"},
			"tags":   []any{"alpha", "beta"},
		},
	}, staticTextResourceHandler("doc-1 content"))

	srv.AddResource(&mcp.Resource{URI: "file:///doc-2.md", Name: "doc-2", MIMEType: "text/plain"}, staticTextResourceHandler("doc-2 content"))
	srv.AddResource(&mcp.Resource{URI: "file:///doc-3.md", Name: "doc-3", MIMEType: "text/plain"}, staticTextResourceHandler("doc-3 content"))

	srv.AddResource(&mcp.Resource{URI: "file:///progress", Name: "progress-doc", MIMEType: "text/plain"},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			emitMockProgress(ctx, req.Session, req.Params.GetProgressToken(), "res-step", 3)
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{{
					URI:      req.Params.URI,
					MIMEType: "text/plain",
					Text:     "progress-resource-done",
				}},
			}, nil
		})

	srv.AddResource(&mcp.Resource{URI: "file:///slow", Name: "slow-doc", MIMEType: "text/plain"},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			if err := waitSlowOperation(ctx, state, cfg); err != nil {
				return nil, err
			}
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{{
					URI:      req.Params.URI,
					MIMEType: "text/plain",
					Text:     "slow-resource-done",
				}},
			}, nil
		})
}

func staticTextResourceHandler(text string) mcp.ResourceHandler {
	return func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      req.Params.URI,
				MIMEType: "text/plain",
				Text:     text,
			}},
		}, nil
	}
}

func addFullMockResourceTemplates(srv *mcp.Server) {
	tmplAnn := &mcp.Annotations{
		Audience:     []mcp.Role{"assistant"},
		LastModified: "2026-02-01T00:00:00Z",
	}
	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "file:///items/{id}",
		Name:        "items",
		Title:       "Item Lookup",
		Description: "lookup item by id",
		MIMEType:    "application/json",
		Annotations: tmplAnn,
		Icons:       []mcp.Icon{{Source: "https://example.com/item.png", Sizes: []string{"32x32"}}},
		Meta:        mcp.Meta{"nested": map[string]any{"kind": "item"}},
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      req.Params.URI,
				MIMEType: "application/json",
				Text:     "item:" + req.Params.URI,
			}},
		}, nil
	})

	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "file:///docs/{+path}",
		Name:        "docs-path",
		MIMEType:    "text/markdown",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      req.Params.URI,
				MIMEType: "text/markdown",
				Text:     "doc:" + req.Params.URI,
			}},
		}, nil
	})

	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "file:///logs/{service}{?level}",
		Name:        "logs",
		MIMEType:    "text/plain",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      req.Params.URI,
				MIMEType: "text/plain",
				Text:     "log:" + req.Params.URI,
			}},
		}, nil
	})
}

func addFullMockPrompts(srv *mcp.Server, state *fullMockState, cfg fullMockConfig) {
	srv.AddPrompt(&mcp.Prompt{
		Name:        "summarize",
		Title:       "Summarize",
		Description: "summarize a topic",
		Arguments: []*mcp.PromptArgument{
			{Name: "topic", Description: "topic to summarize", Required: true},
			{Name: "tone", Description: "optional tone"},
		},
		Icons: []mcp.Icon{{Source: "https://example.com/prompt.svg", Sizes: []string{"16x16"}}},
		Meta:  mcp.Meta{"nested": map[string]any{"category": "writing"}},
	}, func(_ context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		topic := req.Params.Arguments["topic"]
		tone := req.Params.Arguments["tone"]
		text := "Summarize " + topic
		if tone != "" {
			text += " (" + tone + ")"
		}
		return &mcp.GetPromptResult{
			Description: "Summary prompt",
			Messages: []*mcp.PromptMessage{{
				Role:    "user",
				Content: &mcp.TextContent{Text: text},
			}},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "review",
		Description: "review a file",
		Arguments:   []*mcp.PromptArgument{{Name: "file", Required: true}},
	}, func(_ context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return &mcp.GetPromptResult{
			Description: "Review prompt",
			Messages: []*mcp.PromptMessage{{
				Role:    "user",
				Content: &mcp.TextContent{Text: "Review " + req.Params.Arguments["file"]},
			}},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "progress_prompt",
		Description: "emits progress before returning prompt",
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		emitMockProgress(ctx, req.Session, req.Params.GetProgressToken(), "prompt-step", 3)
		return &mcp.GetPromptResult{
			Description: "Progress prompt",
			Messages: []*mcp.PromptMessage{{
				Role:    "user",
				Content: &mcp.TextContent{Text: "progress-prompt-done"},
			}},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "slow_prompt",
		Description: "blocks until cancelled or timeout",
	}, func(ctx context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		if err := waitSlowOperation(ctx, state, cfg); err != nil {
			return nil, err
		}
		return &mcp.GetPromptResult{
			Description: "Slow prompt",
			Messages: []*mcp.PromptMessage{{
				Role:    "user",
				Content: &mcp.TextContent{Text: "slow-prompt-done"},
			}},
		}, nil
	})
}

func addFullMockTools(srv *mcp.Server, state *fullMockState) {
	objSchema := map[string]any{"type": "object"}

	srv.AddTool(&mcp.Tool{
		Name:        "stats",
		Description: "returns protocol and subscription stats",
		InputSchema: objSchema,
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		state.mu.Lock()
		uris := make([]string, 0, len(state.subscribed))
		for uri := range state.subscribed {
			uris = append(uris, uri)
		}
		state.mu.Unlock()
		slices.Sort(uris)

		payload := fullStatsPayload{
			ListenCount:      state.listenCount.Load(),
			SubscribeCalls:   state.subscribeCalls.Load(),
			UnsubscribeCalls: state.unsubscribeCalls.Load(),
			SubscribedURIs:   uris,
			ActiveSlow:       state.activeSlow.Load(),
			MaxSlow:          state.maxSlow.Load(),
		}
		if ip := req.Session.InitializeParams(); ip != nil {
			payload.ProtocolVersion = ip.ProtocolVersion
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
		Name:        "trigger_resource_update",
		Description: "emits notifications/resources/updated for uri",
		InputSchema: objSchema,
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			URI string `json:"uri"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if err := srv.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: args.URI}); err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "updated:" + args.URI}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "mutate_lists",
		Description: "dynamically adds a resource, template, prompt, or tool",
		InputSchema: objSchema,
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			AddResource string `json:"add_resource"`
			AddTemplate string `json:"add_template"`
			AddPrompt   string `json:"add_prompt"`
			AddTool     string `json:"add_tool"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.AddResource != "" {
			uri := args.AddResource
			srv.AddResource(&mcp.Resource{URI: uri, Name: uri, MIMEType: "text/plain"}, staticTextResourceHandler("dynamic:"+uri))
		}
		if args.AddTemplate != "" {
			tmpl := args.AddTemplate
			srv.AddResourceTemplate(&mcp.ResourceTemplate{URITemplate: tmpl, Name: tmpl}, staticTextResourceHandler("dynamic-tmpl"))
		}
		if args.AddPrompt != "" {
			name := args.AddPrompt
			srv.AddPrompt(&mcp.Prompt{Name: name, Description: "dynamic prompt"}, func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
				return &mcp.GetPromptResult{
					Messages: []*mcp.PromptMessage{{Role: "user", Content: &mcp.TextContent{Text: "dynamic:" + name}}},
				}, nil
			})
		}
		if args.AddTool != "" {
			name := args.AddTool
			srv.AddTool(&mcp.Tool{Name: name, Description: "dynamic tool", InputSchema: objSchema},
				func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: name}}}, nil
				})
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "mutated"}},
		}, nil
	})
}

func emitMockProgress(ctx context.Context, sess *mcp.ServerSession, tok any, label string, steps int) {
	if tok == nil || sess == nil {
		return
	}
	for i := 1; i <= steps; i++ {
		_ = sess.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
			ProgressToken: tok,
			Progress:      float64(i),
			Total:         float64(steps),
			Message:       label + "-" + strconv.Itoa(i),
		})
	}
}

func waitSlowOperation(ctx context.Context, state *fullMockState, cfg fullMockConfig) error {
	cur := state.activeSlow.Add(1)
	defer state.activeSlow.Add(-1)
	for {
		prev := state.maxSlow.Load()
		if cur <= prev || state.maxSlow.CompareAndSwap(prev, cur) {
			break
		}
	}
	if cfg.slowStartedFile != "" {
		_ = os.WriteFile(cfg.slowStartedFile, []byte("started\n"), 0o600)
	}
	if cfg.slowStartedCh != nil {
		select {
		case cfg.slowStartedCh <- struct{}{}:
		default:
		}
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type bridgeMockConfig struct {
	legacy bool
}

type bridgeMockState struct {
	listenCount       atomic.Int32
	rootsChangedCount atomic.Int32
	lastSetLevel      atomic.Value
}

type bridgeCapsPayload struct {
	ProtocolVersion    string `json:"protocol_version"`
	HasRootsV2         bool   `json:"has_roots_v2"`
	RootsListChanged   bool   `json:"roots_list_changed"`
	HasSampling        bool   `json:"has_sampling"`
	HasSamplingTools   bool   `json:"has_sampling_tools"`
	HasSamplingContext bool   `json:"has_sampling_context"`
	HasElicitation     bool   `json:"has_elicitation"`
	HasElicitationForm bool   `json:"has_elicitation_form"`
	HasElicitationURL  bool   `json:"has_elicitation_url"`
	ListenCount        int32  `json:"listen_count"`
	RootsChangedCount  int32  `json:"roots_changed_count"`
	LastSetLevel       string `json:"last_set_level"`
	MetaLogLevel       string `json:"meta_log_level"`
}

type bridgeRootsPayload struct {
	//nolint:staticcheck // SA1019: test mock exercises MCP roots during SEP-2577 deprecation window
	Roots        []*mcp.Root `json:"roots"`
	RequestState string      `json:"request_state,omitempty"`
}

type bridgeSamplingPayload struct {
	Model        string   `json:"model"`
	Role         string   `json:"role"`
	StopReason   string   `json:"stop_reason"`
	Texts        []string `json:"texts"`
	ToolUseNames []string `json:"tool_use_names,omitempty"`
	RequestState string   `json:"request_state,omitempty"`
}

type bridgeElicitPayload struct {
	Action       string         `json:"action"`
	Content      map[string]any `json:"content,omitempty"`
	RequestState string         `json:"request_state,omitempty"`
}

type bridgeLogsPayload struct {
	Sent         int    `json:"sent"`
	MetaLogLevel string `json:"meta_log_level,omitempty"`
}

func runBridgeMockServer(extra []string) int {
	flags := parseMockFlags(extra)
	srv, _ := newBridgeMCPServer(bridgeMockConfig{
		legacy: flags["--legacy"] == "true",
	})
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func newBridgeMCPServer(cfg bridgeMockConfig) (*mcp.Server, *bridgeMockState) {
	state := &bridgeMockState{}
	opts := &mcp.ServerOptions{
		Capabilities: &mcp.ServerCapabilities{
			//nolint:staticcheck // SA1019: test mock advertises MCP logging during SEP-2577 deprecation window
			Logging:   &mcp.LoggingCapabilities{},
			Tools:     &mcp.ToolCapabilities{ListChanged: true},
			Resources: &mcp.ResourceCapabilities{},
			Prompts:   &mcp.PromptCapabilities{},
		},
		//nolint:staticcheck // SA1019: test mock handles notifications/roots/list_changed during SEP-2577 deprecation window
		RootsListChangedHandler: func(_ context.Context, _ *mcp.RootsListChangedRequest) {
			state.rootsChangedCount.Add(1)
		},
	}
	if cfg.legacy {
		opts.SupportedProtocolVersions = []string{LegacyProtocolVersion}
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-bridge", Version: "1.0.0"}, opts)
	srv.AddReceivingMiddleware(buildBridgeMockMiddleware(state))
	addBridgeMockTools(srv, state)
	addBridgeMockResources(srv)
	addBridgeMockPrompts(srv)
	return srv, state
}

func buildBridgeMockMiddleware(state *bridgeMockState) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case methodSubscriptionsListen:
				state.listenCount.Add(1)
			case "logging/setLevel":
				if mcp.HasParams(req) {
					//nolint:staticcheck // SA1019: test mock inspects logging/setLevel params during SEP-2577 deprecation window
					if p, ok := req.GetParams().(*mcp.SetLoggingLevelParams); ok && p != nil {
						state.lastSetLevel.Store(string(p.Level))
					}
				}
			}
			return next(ctx, method, req)
		}
	}
}

func addBridgeMockTools(srv *mcp.Server, state *bridgeMockState) {
	objSchema := map[string]any{"type": "object"}

	srv.AddTool(&mcp.Tool{Name: "inspect_caps", Description: "inspect client capabilities and state", InputSchema: objSchema},
		buildBridgeInspectCapsHandler(state))
	srv.AddTool(&mcp.Tool{Name: "trigger_list_roots", Description: "trigger roots/list", InputSchema: objSchema},
		buildBridgeListRootsHandler())
	srv.AddTool(&mcp.Tool{Name: "trigger_sampling", Description: "trigger sampling/createMessage", InputSchema: objSchema},
		buildBridgeSamplingHandler())
	srv.AddTool(&mcp.Tool{Name: "trigger_elicit", Description: "trigger elicitation/create", InputSchema: objSchema},
		buildBridgeElicitHandler())
	srv.AddTool(&mcp.Tool{Name: "trigger_notify_elicit_complete", Description: "emit notifications/elicitation/complete", InputSchema: objSchema},
		buildBridgeNotifyElicitCompleteHandler())
	srv.AddTool(&mcp.Tool{Name: "trigger_url_elicit_error", Description: "return -32042 URLElicitationRequiredError", InputSchema: objSchema},
		buildBridgeURLElicitErrorHandler())
	srv.AddTool(&mcp.Tool{Name: "trigger_logs", Description: "emit notifications/message log entries", InputSchema: objSchema},
		buildBridgeLogsHandler())
	srv.AddTool(&mcp.Tool{Name: "echo_ping", Description: "fast health ping tool", InputSchema: objSchema},
		func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "pong"}},
			}, nil
		})
}

func buildBridgeInspectCapsHandler(state *bridgeMockState) mcp.ToolHandler {
	return func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		payload := bridgeCapsPayload{
			ProtocolVersion:   req.ProtocolVersion(),
			ListenCount:       state.listenCount.Load(),
			RootsChangedCount: state.rootsChangedCount.Load(),
			MetaLogLevel:      extractMetaLogLevel(req.Params.GetMeta()),
		}
		if v, ok := state.lastSetLevel.Load().(string); ok {
			payload.LastSetLevel = v
		}
		if caps := req.ClientCapabilities(); caps != nil {
			//nolint:staticcheck // SA1019: test mock inspects RootsV2 capability during SEP-2577 deprecation window
			if caps.RootsV2 != nil {
				payload.HasRootsV2 = true
				//nolint:staticcheck // SA1019: test mock inspects RootsV2.ListChanged during SEP-2577 deprecation window
				payload.RootsListChanged = caps.RootsV2.ListChanged
			}
			//nolint:staticcheck // SA1019: test mock inspects Sampling capability during SEP-2577 deprecation window
			if caps.Sampling != nil {
				payload.HasSampling = true
				//nolint:staticcheck // SA1019: test mock inspects Sampling.Tools during SEP-2577 deprecation window
				payload.HasSamplingTools = caps.Sampling.Tools != nil
				//nolint:staticcheck // SA1019: test mock inspects Sampling.Context during SEP-2577 deprecation window
				payload.HasSamplingContext = caps.Sampling.Context != nil
			}
			if caps.Elicitation != nil {
				payload.HasElicitation = true
				payload.HasElicitationForm = caps.Elicitation.Form != nil
				payload.HasElicitationURL = caps.Elicitation.URL != nil
			}
		}
		return marshalJSONToolResult(payload)
	}
}

func buildBridgeListRootsHandler() mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if req.ProtocolVersion() >= sep2575ProtocolVersion {
			if req.Params.InputResponses == nil {
				return &mcp.CallToolResult{
					//nolint:staticcheck // SA1019: test mock emits MRTR ListRootsParams during SEP-2577 deprecation window
					InputRequests: mcp.InputRequestMap{"roots": &mcp.ListRootsParams{}},
					RequestState:  "state-roots",
				}, nil
			}
			//nolint:staticcheck // SA1019: test mock reads MRTR ListRootsResult during SEP-2577 deprecation window
			rr, ok := req.Params.InputResponses["roots"].(*mcp.ListRootsResult)
			if !ok || rr == nil {
				return nil, errors.New("missing roots input response")
			}
			return marshalJSONToolResult(bridgeRootsPayload{
				Roots:        rr.Roots,
				RequestState: req.Params.RequestState,
			})
		}

		//nolint:staticcheck // SA1019: test mock calls ServerSession.ListRoots during SEP-2577 deprecation window
		res, err := req.Session.ListRoots(ctx, &mcp.ListRootsParams{})
		if err != nil {
			return nil, err
		}
		return marshalJSONToolResult(bridgeRootsPayload{Roots: res.Roots})
	}
}

func buildBridgeSamplingHandler() mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			WithTools bool   `json:"with_tools"`
			Prompt    string `json:"prompt"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.Prompt == "" {
			args.Prompt = "hello"
		}

		if req.ProtocolVersion() >= sep2575ProtocolVersion {
			return handleBridgeSamplingMRTR(req, args.WithTools, args.Prompt)
		}
		return handleBridgeSamplingLegacy(ctx, req.Session, args.WithTools, args.Prompt)
	}
}

func handleBridgeSamplingMRTR(req *mcp.CallToolRequest, withTools bool, prompt string) (*mcp.CallToolResult, error) {
	if req.Params.InputResponses == nil {
		var ir mcp.InputRequest
		if withTools {
			ir = newMockSamplingWithToolsParams(prompt)
		} else {
			//nolint:staticcheck // SA1019: test mock creates basic CreateMessageParams during SEP-2577 deprecation window
			ir = &mcp.CreateMessageParams{
				MaxTokens: 128,
				//nolint:staticcheck // SA1019: test mock creates SamplingMessage during SEP-2577 deprecation window
				Messages: []*mcp.SamplingMessage{{Role: "user", Content: &mcp.TextContent{Text: prompt}}},
			}
		}
		return &mcp.CallToolResult{
			InputRequests: mcp.InputRequestMap{"sample": ir},
			RequestState:  "state-sample",
		}, nil
	}
	//nolint:staticcheck // SA1019: test mock reads CreateMessageWithToolsResult during SEP-2577 deprecation window
	sr, ok := req.Params.InputResponses["sample"].(*mcp.CreateMessageWithToolsResult)
	if !ok || sr == nil {
		return nil, errors.New("missing sample input response")
	}
	payload := samplingResultToPayload(sr)
	payload.RequestState = req.Params.RequestState
	return marshalJSONToolResult(payload)
}

func handleBridgeSamplingLegacy(
	ctx context.Context,
	ss *mcp.ServerSession,
	withTools bool,
	prompt string,
) (*mcp.CallToolResult, error) {
	if withTools {
		//nolint:staticcheck // SA1019: test mock calls CreateMessageWithTools during SEP-2577 deprecation window
		res, err := ss.CreateMessageWithTools(ctx, newMockSamplingWithToolsParams(prompt))
		if err != nil {
			return nil, err
		}
		return marshalJSONToolResult(samplingResultToPayload(res))
	}
	//nolint:staticcheck // SA1019: test mock calls CreateMessage during SEP-2577 deprecation window
	res, err := ss.CreateMessage(ctx, &mcp.CreateMessageParams{
		MaxTokens: 64,
		//nolint:staticcheck // SA1019: test mock creates SamplingMessage during SEP-2577 deprecation window
		Messages: []*mcp.SamplingMessage{{Role: "user", Content: &mcp.TextContent{Text: prompt}}},
	})
	if err != nil {
		return nil, err
	}
	var texts []string
	if tc, ok := res.Content.(*mcp.TextContent); ok {
		texts = append(texts, tc.Text)
	}
	return marshalJSONToolResult(bridgeSamplingPayload{
		Model:      res.Model,
		Role:       string(res.Role),
		StopReason: res.StopReason,
		Texts:      texts,
	})
}

//nolint:staticcheck // SA1019: test mock builds CreateMessageWithToolsParams during SEP-2577 deprecation window
func newMockSamplingWithToolsParams(prompt string) *mcp.CreateMessageWithToolsParams {
	//nolint:staticcheck // SA1019: test mock builds CreateMessageWithToolsParams during SEP-2577 deprecation window
	return &mcp.CreateMessageWithToolsParams{
		MaxTokens: 256,
		//nolint:staticcheck // SA1019: test mock builds SamplingMessageV2 during SEP-2577 deprecation window
		Messages: []*mcp.SamplingMessageV2{{
			Role:    "user",
			Content: []mcp.Content{&mcp.TextContent{Text: prompt}},
		}},
		Tools: []*mcp.Tool{{
			Name:        "lookup_weather",
			Description: "look up weather",
			InputSchema: map[string]any{"type": "object"},
		}},
		//nolint:staticcheck // SA1019: test mock builds ToolChoice during SEP-2577 deprecation window
		ToolChoice: &mcp.ToolChoice{Mode: "auto"},
	}
}

//nolint:staticcheck // SA1019: test mock reads CreateMessageWithToolsResult during SEP-2577 deprecation window
func samplingResultToPayload(res *mcp.CreateMessageWithToolsResult) bridgeSamplingPayload {
	payload := bridgeSamplingPayload{
		Model:      res.Model,
		Role:       string(res.Role),
		StopReason: res.StopReason,
	}
	for _, c := range res.Content {
		switch blk := c.(type) {
		case *mcp.TextContent:
			payload.Texts = append(payload.Texts, blk.Text)
		case *mcp.ToolUseContent:
			payload.ToolUseNames = append(payload.ToolUseNames, blk.Name)
		}
	}
	return payload
}

func buildBridgeElicitHandler() mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Mode           string `json:"mode"`
			Message        string `json:"message"`
			URL            string `json:"url"`
			ElicitationID  string `json:"elicitation_id"`
			NotifyComplete bool   `json:"notify_complete"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.Mode == "" {
			args.Mode = "form"
		}
		if args.Message == "" {
			args.Message = "Please confirm"
		}
		ep := &mcp.ElicitParams{
			Mode:          args.Mode,
			Message:       args.Message,
			URL:           args.URL,
			ElicitationID: args.ElicitationID,
		}
		if args.Mode == "form" {
			ep.RequestedSchema = map[string]any{
				"type": "object",
				"properties": map[string]any{
					"approved": map[string]any{"type": "boolean"},
				},
			}
		}

		if req.ProtocolVersion() >= sep2575ProtocolVersion {
			if req.Params.InputResponses == nil {
				return &mcp.CallToolResult{
					InputRequests: mcp.InputRequestMap{"elicit": ep},
					RequestState:  "state-elicit",
				}, nil
			}
			er, ok := req.Params.InputResponses["elicit"].(*mcp.ElicitResult)
			if !ok || er == nil {
				return nil, errors.New("missing elicit input response")
			}
			if args.NotifyComplete && args.ElicitationID != "" {
				_ = req.Session.NotifyElicitationComplete(ctx, &mcp.ElicitationCompleteParams{
					ElicitationID: args.ElicitationID,
				})
			}
			return marshalJSONToolResult(bridgeElicitPayload{
				Action:       er.Action,
				Content:      er.Content,
				RequestState: req.Params.RequestState,
			})
		}

		res, err := req.Session.Elicit(ctx, ep)
		if err != nil {
			return nil, err
		}
		if args.NotifyComplete && args.ElicitationID != "" {
			_ = req.Session.NotifyElicitationComplete(ctx, &mcp.ElicitationCompleteParams{
				ElicitationID: args.ElicitationID,
			})
		}
		return marshalJSONToolResult(bridgeElicitPayload{
			Action:  res.Action,
			Content: res.Content,
		})
	}
}

func buildBridgeNotifyElicitCompleteHandler() mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			ElicitationID string `json:"elicitation_id"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.ElicitationID == "" {
			args.ElicitationID = "elicit-1"
		}
		if err := req.Session.NotifyElicitationComplete(ctx, &mcp.ElicitationCompleteParams{
			ElicitationID: args.ElicitationID,
		}); err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "notified:" + args.ElicitationID}},
		}, nil
	}
}

func buildBridgeURLElicitErrorHandler() mcp.ToolHandler {
	return func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			URL           string `json:"url"`
			ElicitationID string `json:"elicitation_id"`
			Message       string `json:"message"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.URL == "" {
			args.URL = "https://auth.example.com/connect"
		}
		if args.ElicitationID == "" {
			args.ElicitationID = "url-elicit-42"
		}
		if args.Message == "" {
			args.Message = "Authorize via browser"
		}
		return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{{
			Mode:          "url",
			URL:           args.URL,
			ElicitationID: args.ElicitationID,
			Message:       args.Message,
		}})
	}
}

func buildBridgeLogsHandler() mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Count   int    `json:"count"`
			Level   string `json:"level"`
			Logger  string `json:"logger"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.Count <= 0 {
			args.Count = 1
		}
		if args.Level == "" {
			args.Level = "info"
		}
		if args.Logger == "" {
			args.Logger = "worker"
		}
		if args.Message == "" {
			args.Message = "log-entry"
		}

		for i := range args.Count {
			//nolint:staticcheck // SA1019: test mock emits notifications/message during SEP-2577 deprecation window
			if err := req.Session.Log(ctx, &mcp.LoggingMessageParams{
				//nolint:staticcheck // SA1019: test mock sets LoggingLevel during SEP-2577 deprecation window
				Level:  mcp.LoggingLevel(args.Level),
				Logger: args.Logger,
				Data:   args.Message + "-" + strconv.Itoa(i),
			}); err != nil {
				return nil, err
			}
		}
		return marshalJSONToolResult(bridgeLogsPayload{
			Sent:         args.Count,
			MetaLogLevel: extractMetaLogLevel(req.Params.GetMeta()),
		})
	}
}

func addBridgeMockResources(srv *mcp.Server) {
	srv.AddResource(&mcp.Resource{URI: "file:///mrtr-res", Name: "mrtr-res", MIMEType: "text/plain"},
		func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			if req.ProtocolVersion() >= sep2575ProtocolVersion && req.Params.InputResponses == nil {
				return &mcp.ReadResourceResult{
					InputRequests: mcp.InputRequestMap{
						"confirm": &mcp.ElicitParams{Mode: "form", Message: "read resource?"},
					},
					RequestState: "res-state-1",
				}, nil
			}
			action := "none"
			if er, ok := req.Params.InputResponses["confirm"].(*mcp.ElicitResult); ok && er != nil {
				action = er.Action
			}
			metaLvl := extractMetaLogLevel(req.Params.GetMeta())
			if metaLvl != "" {
				//nolint:staticcheck // SA1019: test mock emits notifications/message during SEP-2577 deprecation window
				_ = req.Session.Log(ctx, &mcp.LoggingMessageParams{
					Level:  "warning",
					Logger: "res",
					Data:   "read-log:" + req.Params.URI,
				})
			}
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{{
					URI:      req.Params.URI,
					MIMEType: "text/plain",
					Text:     "state=" + req.Params.RequestState + ";action=" + action + ";log=" + metaLvl,
				}},
			}, nil
		})

	srv.AddResource(&mcp.Resource{URI: "file:///elicit-err-res", Name: "elicit-err-res", MIMEType: "text/plain"},
		func(_ context.Context, _ *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{{
				Mode:          "url",
				URL:           "https://auth.example.com/resource",
				ElicitationID: "res-elicit-1",
				Message:       "Sign in to read resource",
			}})
		})
}

func addBridgeMockPrompts(srv *mcp.Server) {
	srv.AddPrompt(&mcp.Prompt{Name: "mrtr_prompt", Description: "prompt supporting MRTR and logLevel"},
		func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
			if req.ProtocolVersion() >= sep2575ProtocolVersion && req.Params.InputResponses == nil {
				return &mcp.GetPromptResult{
					InputRequests: mcp.InputRequestMap{
						"confirm": &mcp.ElicitParams{Mode: "form", Message: "get prompt?"},
					},
					RequestState: "prompt-state-1",
				}, nil
			}
			action := "none"
			if er, ok := req.Params.InputResponses["confirm"].(*mcp.ElicitResult); ok && er != nil {
				action = er.Action
			}
			metaLvl := extractMetaLogLevel(req.Params.GetMeta())
			if metaLvl != "" {
				//nolint:staticcheck // SA1019: test mock emits notifications/message during SEP-2577 deprecation window
				_ = req.Session.Log(ctx, &mcp.LoggingMessageParams{
					Level:  "error",
					Logger: "prompt",
					Data:   "prompt-log:" + req.Params.Name,
				})
			}
			return &mcp.GetPromptResult{
				Description: "MRTR prompt",
				Messages: []*mcp.PromptMessage{{
					Role:    "user",
					Content: &mcp.TextContent{Text: "state=" + req.Params.RequestState + ";action=" + action + ";log=" + metaLvl},
				}},
			}, nil
		})

	srv.AddPrompt(&mcp.Prompt{Name: "elicit_err_prompt", Description: "prompt returning -32042"},
		func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
			return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{{
				Mode:          "url",
				URL:           "https://auth.example.com/prompt",
				ElicitationID: "prompt-elicit-1",
				Message:       "Sign in to get prompt",
			}})
		})
}

func extractMetaLogLevel(meta mcp.Meta) string {
	if meta == nil {
		return ""
	}
	//nolint:staticcheck // SA1019: test mock reads SEP-2575 _meta logLevel during SEP-2577 deprecation window
	raw, ok := meta[mcp.MetaKeyLogLevel]
	if !ok {
		return ""
	}
	s, _ := raw.(string)
	return s
}

func marshalJSONToolResult(v any) (*mcp.CallToolResult, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
	}, nil
}
