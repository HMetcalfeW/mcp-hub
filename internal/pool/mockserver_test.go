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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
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
	case "full":
		return runFullMockServer(extra)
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
	time.Sleep(15 * time.Millisecond)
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
