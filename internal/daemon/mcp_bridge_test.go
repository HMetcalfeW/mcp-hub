package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const bridgeMockUpstreamFlag = "--mock-bridge-upstream"

func init() {
	if len(os.Args) >= 3 && os.Args[1] == bridgeMockUpstreamFlag {
		os.Exit(runBridgeMockUpstream(os.Args[2:]))
	}
}

type bridgeMockFlags struct {
	tag            string
	startCounter   string
	subCounter     string
	unsubCounter   string
	wireLog        string
	failSubFile    string
	hangSubFile    string
	holdSubFile    string
	holdUnsubFile  string
	dieOnceSubFile string
	subDelayMS     int
	unsubDelayMS   int
	noSubscribe    bool
	noCompletions  bool
	legacyOnly     bool
	badPrompts     bool
	extraCount     int
}

func parseBridgeMockFlags(args []string) bridgeMockFlags {
	cfg := bridgeMockFlags{tag: "default"}
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--tag":
			if i+1 < len(args) {
				cfg.tag = args[i+1]
				i++
			}
		case "--start-counter":
			if i+1 < len(args) {
				cfg.startCounter = args[i+1]
				i++
			}
		case "--sub-counter":
			if i+1 < len(args) {
				cfg.subCounter = args[i+1]
				i++
			}
		case "--unsub-counter":
			if i+1 < len(args) {
				cfg.unsubCounter = args[i+1]
				i++
			}
		case "--wire-log":
			if i+1 < len(args) {
				cfg.wireLog = args[i+1]
				i++
			}
		case "--hold-sub-file":
			if i+1 < len(args) {
				cfg.holdSubFile = args[i+1]
				i++
			}
		case "--hold-unsub-file":
			if i+1 < len(args) {
				cfg.holdUnsubFile = args[i+1]
				i++
			}
		case "--hang-sub-file":
			if i+1 < len(args) {
				cfg.hangSubFile = args[i+1]
				i++
			}
		case "--die-once-sub-file":
			if i+1 < len(args) {
				cfg.dieOnceSubFile = args[i+1]
				i++
			}
		case "--fail-sub-file":
			if i+1 < len(args) {
				cfg.failSubFile = args[i+1]
				i++
			}
		case "--sub-delay-ms":
			if i+1 < len(args) {
				if n, err := strconv.Atoi(args[i+1]); err == nil && n >= 0 {
					cfg.subDelayMS = n
				}
				i++
			}
		case "--unsub-delay-ms":
			if i+1 < len(args) {
				if n, err := strconv.Atoi(args[i+1]); err == nil && n >= 0 {
					cfg.unsubDelayMS = n
				}
				i++
			}
		case "--extra-count":
			if i+1 < len(args) {
				if n, err := strconv.Atoi(args[i+1]); err == nil && n >= 0 {
					cfg.extraCount = n
				}
				i++
			}
		case "--no-subscribe":
			cfg.noSubscribe = true
		case "--no-completions":
			cfg.noCompletions = true
		case "--legacy-only":
			cfg.legacyOnly = true
		case "--bad-prompts":
			cfg.badPrompts = true
		}
	}
	return cfg
}

func runBridgeMockUpstream(args []string) int {
	cfg := parseBridgeMockFlags(args)
	appendCounterLine(cfg.startCounter, strconv.Itoa(os.Getpid()))

	srv := buildBridgeMockMCPServer(cfg)
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

// waitWhileFileExists keeps a request in flight until the test removes path, so
// that a test a busy machine holds up still finds it there. It is bounded, so
// that a server whose test process died does not stay.
func waitWhileFileExists(path string) {
	if path == "" {
		return
	}
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if _, err := os.Stat(path); err != nil {
			return
		}
	}
}

func buildBridgeMockMCPServer(cfg bridgeMockFlags) *mcp.Server {
	caps := &mcp.ServerCapabilities{
		Tools:     &mcp.ToolCapabilities{ListChanged: true},
		Resources: &mcp.ResourceCapabilities{Subscribe: !cfg.noSubscribe, ListChanged: true},
		Prompts:   &mcp.PromptCapabilities{ListChanged: true},
	}
	opts := &mcp.ServerOptions{
		Capabilities: caps,
	}
	if cfg.legacyOnly {
		opts.SupportedProtocolVersions = []string{"2025-11-25"}
	}
	if !cfg.noCompletions {
		caps.Completions = &mcp.CompletionCapabilities{}
		opts.CompletionHandler = func(_ context.Context, req *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
			prefix := req.Params.Argument.Value
			if req.Params.Ref.Type == "ref/prompt" {
				return &mcp.CompleteResult{
					Completion: mcp.CompletionResultDetails{
						Values: []string{cfg.tag + ":" + req.Params.Ref.Name + ":" + req.Params.Argument.Name + ":" + prefix},
					},
				}, nil
			}
			return &mcp.CompleteResult{
				Completion: mcp.CompletionResultDetails{
					Values: []string{cfg.tag + ":" + req.Params.Ref.URI + ":" + req.Params.Argument.Name + ":" + prefix},
				},
			}, nil
		}
	}
	if !cfg.noSubscribe {
		opts.SubscribeHandler = func(_ context.Context, req *mcp.SubscribeRequest) error {
			if cfg.subDelayMS > 0 {
				time.Sleep(time.Duration(cfg.subDelayMS) * time.Millisecond)
			}
			waitWhileFileExists(cfg.holdSubFile)
			if cfg.hangSubFile != "" {
				if _, err := os.Stat(cfg.hangSubFile); err == nil {
					appendCounterLine(cfg.subCounter, "HANG:"+req.Params.URI)
					select {}
				}
			}
			if cfg.dieOnceSubFile != "" && os.Remove(cfg.dieOnceSubFile) == nil {
				os.Exit(1)
			}
			if cfg.failSubFile != "" {
				if _, err := os.Stat(cfg.failSubFile); err == nil {
					appendCounterLine(cfg.subCounter, "FAIL:"+req.Params.URI)
					appendCounterLine(cfg.wireLog, "SUB_FAIL:"+req.Params.URI)
					return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "subscribe rejected"}
				}
			}
			appendCounterLine(cfg.subCounter, req.Params.URI)
			appendCounterLine(cfg.wireLog, "SUB:"+req.Params.URI)
			return nil
		}
		opts.UnsubscribeHandler = func(_ context.Context, req *mcp.UnsubscribeRequest) error {
			if cfg.unsubDelayMS > 0 {
				time.Sleep(time.Duration(cfg.unsubDelayMS) * time.Millisecond)
			}
			waitWhileFileExists(cfg.holdUnsubFile)
			appendCounterLine(cfg.unsubCounter, req.Params.URI)
			appendCounterLine(cfg.wireLog, "UNSUB:"+req.Params.URI)
			return nil
		}
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-bridge-" + cfg.tag, Version: "1.0.0"}, opts)
	var (
		listenMu      sync.Mutex
		listenCancels []context.CancelFunc
	)
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "subscriptions/listen" && mcp.HasParams(req) {
				if p, ok := req.GetParams().(*mcp.SubscriptionsListenParams); ok && p != nil && p.Notifications != nil && len(p.Notifications.ResourceSubscriptions) > 0 {
					listenCtx, cancel := context.WithCancel(ctx)
					listenMu.Lock()
					listenCancels = append(listenCancels, cancel)
					listenMu.Unlock()
					defer cancel()
					return next(listenCtx, method, req)
				}
			}
			return next(ctx, method, req)
		}
	})
	registerBridgeMockResources(srv, cfg)
	registerBridgeMockPrompts(srv, cfg)
	registerBridgeMockTools(srv, cfg, func() {
		listenMu.Lock()
		cancels := listenCancels
		listenCancels = nil
		listenMu.Unlock()
		for _, cancel := range cancels {
			cancel()
		}
	})
	return srv
}

func registerBridgeMockResources(srv *mcp.Server, cfg bridgeMockFlags) {
	srv.AddResource(&mcp.Resource{
		URI:      "file:///README.md",
		Name:     "README",
		MIMEType: "text/markdown",
		Meta:     mcp.Meta{"source": cfg.tag},
		Annotations: &mcp.Annotations{
			Audience: []mcp.Role{"user", "assistant"},
			Priority: 0.9,
		},
		Icons: []mcp.Icon{{Source: "https://example.test/icon.png", Sizes: []string{"16x16"}}},
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		if tok := req.Params.GetProgressToken(); tok != nil {
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: tok,
				Progress:      1,
				Total:         2,
				Message:       "reading:" + cfg.tag,
			})
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: tok,
				Progress:      2,
				Total:         2,
				Message:       "done:" + cfg.tag,
			})
			time.Sleep(15 * time.Millisecond)
		}
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     "readme-from-" + cfg.tag,
				},
			},
		}, nil
	})

	for i := range cfg.extraCount {
		uri := fmt.Sprintf("file:///doc-%02d.txt", i+1)
		text := fmt.Sprintf("doc-%02d-from-%s", i+1, cfg.tag)
		srv.AddResource(&mcp.Resource{
			URI:      uri,
			Name:     fmt.Sprintf("doc-%02d", i+1),
			MIMEType: "text/plain",
		}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{{URI: req.Params.URI, MIMEType: "text/plain", Text: text}},
			}, nil
		})
	}

	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "repo://items/{id}{?fmt}",
		Name:        "item-by-id",
		MIMEType:    "application/json",
		Meta:        mcp.Meta{"source": cfg.tag},
		Annotations: &mcp.Annotations{Audience: []mcp.Role{"assistant"}},
		Icons:       []mcp.Icon{{Source: "https://example.test/tmpl.png", Sizes: []string{"32x32"}}},
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "application/json",
					Text:     "template:" + cfg.tag + ":" + req.Params.URI,
				},
			},
		}, nil
	})

	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "dynamic://{+path}",
		Name:        "dynamic-link-target",
		MIMEType:    "text/plain",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/plain",
					Text:     "dynamic-content:" + cfg.tag + ":" + req.Params.URI,
				},
			},
		}, nil
	})

	// Allow reading an unlisted URI directly (simulating a server returning a ResourceLink
	// whose URI is not statically enumerated in resources/list or templates).
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == mcpMethodReadResource {
				if r, ok := req.(*mcp.ReadResourceRequest); ok && r.Params != nil && strings.HasPrefix(r.Params.URI, "unlisted://") {
					return &mcp.ReadResourceResult{
						Contents: []*mcp.ResourceContents{
							{
								URI:      r.Params.URI,
								MIMEType: "text/plain",
								Text:     "unlisted:" + cfg.tag + ":" + r.Params.URI,
							},
						},
					}, nil
				}
			}
			return next(ctx, method, req)
		}
	})
}

func registerBridgeMockPrompts(srv *mcp.Server, cfg bridgeMockFlags) {
	srv.AddPrompt(&mcp.Prompt{
		Name:        "review",
		Description: "Review code for " + cfg.tag,
		Meta:        mcp.Meta{"source": cfg.tag},
		Icons:       []mcp.Icon{{Source: "https://example.test/prompt.png", Sizes: []string{"16x16"}}},
		Arguments: []*mcp.PromptArgument{
			{Name: "topic", Required: true},
		},
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		if tok := req.Params.GetProgressToken(); tok != nil {
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: tok,
				Progress:      1,
				Total:         1,
				Message:       "prompt:" + cfg.tag,
			})
			time.Sleep(15 * time.Millisecond)
		}
		topic := req.Params.Arguments["topic"]
		return &mcp.GetPromptResult{
			Description: "review-from-" + cfg.tag,
			Messages: []*mcp.PromptMessage{
				{
					Role:    "user",
					Content: &mcp.TextContent{Text: "topic=" + topic + " tag=" + cfg.tag},
				},
				{
					Role: "assistant",
					Content: &mcp.EmbeddedResource{
						Resource: &mcp.ResourceContents{
							URI:      "file:///README.md",
							MIMEType: "text/markdown",
							Text:     "embedded-readme-" + cfg.tag,
						},
					},
				},
				{
					Role: "assistant",
					Content: &mcp.ResourceLink{
						URI:  "unlisted://notes/1",
						Name: "linked-note",
					},
				},
			},
		}, nil
	})

	for i := range cfg.extraCount {
		promptName := fmt.Sprintf("prompt_%02d", i+1)
		srv.AddPrompt(&mcp.Prompt{
			Name:        promptName,
			Description: "extra prompt " + promptName,
		}, func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
			return &mcp.GetPromptResult{
				Messages: []*mcp.PromptMessage{
					{Role: "user", Content: &mcp.TextContent{Text: promptName + ":" + cfg.tag}},
				},
			}, nil
		})
	}

	if cfg.badPrompts {
		for _, badName := range []string{" leading", "trailing ", "ctrl\nname", "tab\tname"} {
			srv.AddPrompt(&mcp.Prompt{
				Name:        badName,
				Description: "malformed prompt",
			}, func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
				return &mcp.GetPromptResult{}, nil
			})
		}
	}
}

func registerBridgeMockTools(srv *mcp.Server, cfg bridgeMockFlags, dropSubscriptions func()) {
	objSchema := map[string]any{"type": "object"}
	readAnn := &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: new(false)}

	srv.AddTool(&mcp.Tool{
		Name:        "emit_links",
		Description: "Returns ResourceLink, EmbeddedResource, and StructuredContent.",
		InputSchema: objSchema,
		Annotations: readAnn,
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{
				&mcp.TextContent{Text: "links from " + cfg.tag},
				&mcp.ResourceLink{
					URI:      "unlisted://artifact/42",
					Name:     "artifact-42",
					MIMEType: "text/plain",
				},
				&mcp.EmbeddedResource{
					Resource: &mcp.ResourceContents{
						URI:      "file:///README.md",
						MIMEType: "text/markdown",
						Text:     "embedded-body-" + cfg.tag,
					},
				},
			},
			StructuredContent: map[string]any{
				"raw_uri": "unlisted://artifact/42",
				"tag":     cfg.tag,
			},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "trigger_update",
		Description: "Triggers a resources/updated notification.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"uri": map[string]any{"type": "string"},
			},
		},
		Annotations: readAnn,
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			URI string `json:"uri"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.URI == "" {
			args.URI = "file:///README.md"
		}
		if err := srv.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: args.URI}); err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "updated:" + args.URI}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "add_dynamic_resource",
		Description: "Registers a new resource to trigger notifications/resources/list_changed.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"uri": map[string]any{"type": "string"},
			},
		},
		Annotations: readAnn,
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			URI string `json:"uri"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.URI == "" {
			args.URI = "file:///added.txt"
		}
		srv.AddResource(&mcp.Resource{
			URI:      args.URI,
			Name:     "added",
			MIMEType: "text/plain",
		}, func(_ context.Context, r *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{
				Contents: []*mcp.ResourceContents{{URI: r.Params.URI, Text: "added:" + cfg.tag}},
			}, nil
		})
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "added-resource:" + args.URI}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "add_dynamic_prompt",
		Description: "Registers a new prompt to trigger notifications/prompts/list_changed.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"name": map[string]any{"type": "string"},
			},
		},
		Annotations: readAnn,
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		if args.Name == "" {
			args.Name = "added_prompt"
		}
		srv.AddPrompt(&mcp.Prompt{
			Name:        args.Name,
			Description: "dynamically added prompt",
		}, func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
			return &mcp.GetPromptResult{
				Messages: []*mcp.PromptMessage{
					{Role: "user", Content: &mcp.TextContent{Text: "dynamic-prompt:" + cfg.tag}},
				},
			}, nil
		})
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "added-prompt:" + args.Name}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "crash_process",
		Description: "Terminates the mock upstream process to test crash recovery.",
		InputSchema: objSchema,
		Annotations: readAnn,
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		os.Exit(1)
		return nil, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "drop_subscriptions",
		Description: "Terminates active 2026-07-28 resource subscriptions/listen streams unexpectedly.",
		InputSchema: objSchema,
		Annotations: readAnn,
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if dropSubscriptions != nil {
			dropSubscriptions()
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "dropped"}},
		}, nil
	})
}

func bridgeMockServerConfig(scope string, extraArgs ...string) config.ServerConfig {
	args := make([]string, 0, 1+len(extraArgs))
	args = append(args, bridgeMockUpstreamFlag)
	args = append(args, extraArgs...)
	return config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   os.Args[0],
		Args:      args,
		Scope:     scope,
	}
}

const mcpNotificationSubscriptionsAck = "notifications/subscriptions/acknowledged"

func attachSubscriptionsAckSignal(cl *mcp.Client) <-chan struct{} {
	acked := make(chan struct{}, 8)
	cl.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method == mcpNotificationSubscriptionsAck {
				select {
				case acked <- struct{}{}:
				default:
				}
			}
			return res, err
		}
	})
	return acked
}

func waitForSubscriptionAck(t *testing.T, acked <-chan struct{}) {
	t.Helper()
	select {
	case <-acked:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for notifications/subscriptions/acknowledged")
	}
}

func connectInMemoryBridgeSession(
	t *testing.T,
	d *Daemon,
	mode, sessionID string,
	params passthroughParams,
	protocolVersion string,
	clientOpts *mcp.ClientOptions,
) *mcp.ClientSession {
	t.Helper()
	cs, _ := connectInMemoryBridgeSessionWithAck(t, d, mode, sessionID, params, protocolVersion, clientOpts)
	return cs
}

func connectInMemoryBridgeSessionWithAck(
	t *testing.T,
	d *Daemon,
	mode, sessionID string,
	params passthroughParams,
	protocolVersion string,
	clientOpts *mcp.ClientOptions,
) (*mcp.ClientSession, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var srv *mcp.Server
	if mode == ModeMeta {
		srv = d.buildMetaMCPServer(sessionID, params, nil)
	} else {
		view := d.resolveEffectiveView(params.cwd)
		upstreams := d.acquireSessionUpstreams(ctx, sessionID, view, params)
		srv, _ = d.buildPassthroughMCPServerForSession(sessionID, params, upstreams, nil)
	}

	ct, st := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(ctx, st, nil)
	require.NoError(t, err)

	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		_ = ss.Wait()
		d.releaseSessionUpstreams(sessionID)
	}()

	cl := mcp.NewClient(&mcp.Implementation{Name: "bridge-test-client", Version: "1.0"}, clientOpts)
	acked := attachSubscriptionsAckSignal(cl)
	var csOpts *mcp.ClientSessionOptions
	if protocolVersion != "" {
		csOpts = &mcp.ClientSessionOptions{ProtocolVersion: protocolVersion}
	}
	cs, err := cl.Connect(ctx, ct, csOpts)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = cs.Close()
		select {
		case <-waitDone:
		case <-time.After(5 * time.Second):
		}
	})
	return cs, acked
}

func newDirectBridgeDaemon(t *testing.T, cfg *config.Config) (*Daemon, string) {
	t.Helper()
	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		AuthDir:    filepath.Join(runtimeDir, "auth"),
		TrustPath:  config.TrustedPath(runtimeDir),
		Version:    "1.0.0",
	})
	return d, runtimeDir
}

// pipeResponseWriter implements http.ResponseWriter + http.Flusher over an io.Pipe so
// StreamableHTTPHandler can be exercised with full SSE streaming and zero network sockets.
type pipeResponseWriter struct {
	header      http.Header
	pw          *io.PipeWriter
	wroteHeader atomic.Bool
	statusCh    chan int
	headerCopy  http.Header
	mu          sync.Mutex
}

func newPipeResponseWriter() (*pipeResponseWriter, *io.PipeReader) {
	pr, pw := io.Pipe()
	return &pipeResponseWriter{
		header:   make(http.Header),
		pw:       pw,
		statusCh: make(chan int, 1),
	}, pr
}

func (w *pipeResponseWriter) Header() http.Header { return w.header }

func (w *pipeResponseWriter) WriteHeader(code int) {
	if w.wroteHeader.CompareAndSwap(false, true) {
		w.mu.Lock()
		w.headerCopy = w.header.Clone()
		w.mu.Unlock()
		w.statusCh <- code
	}
}

func (w *pipeResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader.Load() {
		w.WriteHeader(http.StatusOK)
	}
	return w.pw.Write(p)
}

func (w *pipeResponseWriter) Flush() {
	if !w.wroteHeader.Load() {
		w.WriteHeader(http.StatusOK)
	}
}

type handlerStreamRoundTripper struct {
	handler http.Handler
	headers http.Header
}

func (rt *handlerStreamRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	for k, vals := range rt.headers {
		cloned.Header.Del(k)
		for _, v := range vals {
			cloned.Header.Add(k, v)
		}
	}
	if cloned.Host == "" {
		cloned.Host = cloned.URL.Host
	}

	rw, pr := newPipeResponseWriter()
	go func() {
		defer func() {
			if !rw.wroteHeader.Load() {
				rw.WriteHeader(http.StatusOK)
			}
			_ = rw.pw.Close()
		}()
		rt.handler.ServeHTTP(rw, cloned)
	}()

	select {
	case status := <-rw.statusCh:
		rw.mu.Lock()
		hdr := rw.headerCopy
		rw.mu.Unlock()
		return &http.Response{
			StatusCode: status,
			Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
			Header:     hdr,
			Body:       pr,
			Request:    cloned,
		}, nil
	case <-req.Context().Done():
		_ = pr.Close()
		return nil, req.Context().Err()
	}
}

func readCounterLines(path string) []string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var lines []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func waitForCounterLine(t *testing.T, path string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return len(readCounterLines(path)) >= 1
	}, 5*time.Second, 20*time.Millisecond, "counter file %s did not receive a line (got %v)", path, readCounterLines(path))
}

func TestMCPBridgeMetaAndPassthroughProtocol(t *testing.T) {
	t.Parallel()

	modes := []string{ModeMeta, ModePassthrough}
	versions := []string{"2025-11-25", "2026-07-28"}

	for _, mode := range modes {
		for _, ver := range versions {
			t.Run(mode+"_"+ver, func(t *testing.T) {
				t.Parallel()

				cfg := config.Default()
				cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "alpha", "--extra-count", "3")
				cfg.Servers["beta"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "beta")
				cfg.Servers["nocomp"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "nocomp", "--no-completions", "--no-subscribe")
				d, _ := newDirectBridgeDaemon(t, cfg)
				d.bridgePageSize = 2

				var (
					progressMu sync.Mutex
					progresses []string
				)
				clientOpts := &mcp.ClientOptions{
					ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
						progressMu.Lock()
						progresses = append(progresses, req.Params.Message)
						progressMu.Unlock()
					},
				}

				cs := connectInMemoryBridgeSession(t, d, mode, "bridge-"+mode+"-"+ver, passthroughParams{}, ver, clientOpts)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				// Verify advertised capabilities.
				initRes := cs.InitializeResult()
				require.NotNil(t, initRes)
				require.NotNil(t, initRes.Capabilities)
				require.NotNil(t, initRes.Capabilities.Tools)
				if mode == ModeMeta {
					assert.False(t, initRes.Capabilities.Tools.ListChanged, "meta mode must suppress tools/list_changed")
					toolsRes, err := cs.ListTools(ctx, nil)
					require.NoError(t, err)
					assert.Len(t, toolsRes.Tools, 4, "meta mode must keep exactly 4 static tools")
				}
				require.NotNil(t, initRes.Capabilities.Resources)
				assert.True(t, initRes.Capabilities.Resources.Subscribe)
				assert.True(t, initRes.Capabilities.Resources.ListChanged)
				require.NotNil(t, initRes.Capabilities.Prompts)
				assert.True(t, initRes.Capabilities.Prompts.ListChanged)
				assert.NotNil(t, initRes.Capabilities.Completions)

				// Paginated resources/list across multiple pages + URI collision isolation.
				firstPage, err := cs.ListResources(ctx, nil)
				require.NoError(t, err)
				assert.Len(t, firstPage.Resources, 2)
				assert.NotEmpty(t, firstPage.NextCursor)

				var allURIs []string
				for res, iterErr := range cs.Resources(ctx, nil) {
					require.NoError(t, iterErr)
					allURIs = append(allURIs, res.URI)
				}
				assert.Contains(t, allURIs, "mcp-hub://server/alpha/file:///README.md")
				assert.Contains(t, allURIs, "mcp-hub://server/beta/file:///README.md")
				assert.Contains(t, allURIs, "mcp-hub://server/alpha/file:///doc-03.txt")

				// Invalid cursor returns -32602.
				_, err = cs.ListResources(ctx, &mcp.ListResourcesParams{Cursor: "!!!not-base64!!!"})
				require.Error(t, err)
				var rpcErr *jsonrpc.Error
				require.ErrorAs(t, err, &rpcErr)
				assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

				_, err = cs.ListResourceTemplates(ctx, &mcp.ListResourceTemplatesParams{Cursor: "e30"})
				require.Error(t, err)
				require.ErrorAs(t, err, &rpcErr)
				assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

				_, err = cs.ListPrompts(ctx, &mcp.ListPromptsParams{Cursor: "e30"})
				require.Error(t, err)
				require.ErrorAs(t, err, &rpcErr)
				assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

				// Read colliding file:///README.md from alpha vs beta with progress forwarding.
				readAlphaParams := &mcp.ReadResourceParams{URI: "mcp-hub://server/alpha/file:///README.md"}
				readAlphaParams.SetProgressToken("read-alpha-tok")
				alphaDoc, err := cs.ReadResource(ctx, readAlphaParams)
				require.NoError(t, err)
				require.Len(t, alphaDoc.Contents, 1)
				assert.Equal(t, "mcp-hub://server/alpha/file:///README.md", alphaDoc.Contents[0].URI)
				assert.Equal(t, "readme-from-alpha", alphaDoc.Contents[0].Text)

				betaDoc, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/beta/file:///README.md"})
				require.NoError(t, err)
				require.Len(t, betaDoc.Contents, 1)
				assert.Equal(t, "mcp-hub://server/beta/file:///README.md", betaDoc.Contents[0].URI)
				assert.Equal(t, "readme-from-beta", betaDoc.Contents[0].Text)

				// Resource templates pagination + RFC 6570 expansion -> resources/read.
				var tmplURIs []string
				for rt, iterErr := range cs.ResourceTemplates(ctx, nil) {
					require.NoError(t, iterErr)
					tmplURIs = append(tmplURIs, rt.URITemplate)
				}
				wantTmpl := "mcp-hub://server/alpha/repo://items/{id}{?fmt}"
				assert.Contains(t, tmplURIs, wantTmpl)

				// Verify RFC 6570 template validity via go-sdk's AddResourceTemplate (uses uritemplate/v3
				// internally without promoting an indirect dependency in go.mod), then read expanded URI.
				tmplVerifier := mcp.NewServer(&mcp.Implementation{Name: "tmpl-check", Version: "1.0"}, nil)
				assert.NotPanics(t, func() {
					tmplVerifier.AddResourceTemplate(&mcp.ResourceTemplate{URITemplate: wantTmpl, Name: "check"}, nil)
				})
				expandedURI := strings.ReplaceAll(strings.ReplaceAll(wantTmpl, "{id}", "99"), "{?fmt}", "?fmt=yaml")
				assert.Equal(t, "mcp-hub://server/alpha/repo://items/99?fmt=yaml", expandedURI)

				tmplRead, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: expandedURI})
				require.NoError(t, err)
				require.Len(t, tmplRead.Contents, 1)
				assert.Equal(t, expandedURI, tmplRead.Contents[0].URI)
				assert.Equal(t, "template:alpha:repo://items/99?fmt=yaml", tmplRead.Contents[0].Text)

				// Tool call returning ResourceLink + EmbeddedResource + StructuredContent.
				var toolRes *mcp.CallToolResult
				if mode == ModeMeta {
					toolRes, err = cs.CallTool(ctx, &mcp.CallToolParams{
						Name:      metaToolCallRead,
						Arguments: map[string]any{"id": "alpha__emit_links"},
					})
				} else {
					toolRes, err = cs.CallTool(ctx, &mcp.CallToolParams{
						Name: "alpha__emit_links",
					})
				}
				require.NoError(t, err)
				require.False(t, toolRes.IsError)
				require.Len(t, toolRes.Content, 3)

				rl, ok := toolRes.Content[1].(*mcp.ResourceLink)
				require.True(t, ok, "expected *mcp.ResourceLink, got %T", toolRes.Content[1])
				assert.Equal(t, "mcp-hub://server/alpha/unlisted://artifact/42", rl.URI)

				er, ok := toolRes.Content[2].(*mcp.EmbeddedResource)
				require.True(t, ok, "expected *mcp.EmbeddedResource, got %T", toolRes.Content[2])
				require.NotNil(t, er.Resource)
				assert.Equal(t, "mcp-hub://server/alpha/file:///README.md", er.Resource.URI)

				// StructuredContent MUST NOT be mutated.
				scMap, ok := toolRes.StructuredContent.(map[string]any)
				require.True(t, ok)
				assert.Equal(t, "unlisted://artifact/42", scMap["raw_uri"])

				// Follow the rewritten ResourceLink URI with resources/read (dynamic/unlisted URI).
				linkedRead, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: rl.URI})
				require.NoError(t, err)
				require.Len(t, linkedRead.Contents, 1)
				assert.Equal(t, rl.URI, linkedRead.Contents[0].URI)
				assert.Equal(t, "unlisted:alpha:unlisted://artifact/42", linkedRead.Contents[0].Text)

				// Paginated prompts/list + prompts/get with progress & embedded/linked URI rewriting.
				var promptNames []string
				for p, iterErr := range cs.Prompts(ctx, nil) {
					require.NoError(t, iterErr)
					promptNames = append(promptNames, p.Name)
				}
				assert.Contains(t, promptNames, "alpha__review")
				assert.Contains(t, promptNames, "beta__review")
				assert.Contains(t, promptNames, "alpha__prompt_03")

				getPromptParams := &mcp.GetPromptParams{
					Name:      "alpha__review",
					Arguments: map[string]string{"topic": "security"},
				}
				getPromptParams.SetProgressToken("prompt-alpha-tok")
				promptRes, err := cs.GetPrompt(ctx, getPromptParams)
				require.NoError(t, err)
				assert.Equal(t, "review-from-alpha", promptRes.Description)
				require.Len(t, promptRes.Messages, 3)

				promptEmbedded, ok := promptRes.Messages[1].Content.(*mcp.EmbeddedResource)
				require.True(t, ok)
				assert.Equal(t, "mcp-hub://server/alpha/file:///README.md", promptEmbedded.Resource.URI)

				promptLink, ok := promptRes.Messages[2].Content.(*mcp.ResourceLink)
				require.True(t, ok)
				assert.Equal(t, "mcp-hub://server/alpha/unlisted://notes/1", promptLink.URI)

				// Verify progress notifications arrived for both resources/read and prompts/get.
				progressMu.Lock()
				gotProgress := append([]string(nil), progresses...)
				progressMu.Unlock()
				assert.Contains(t, gotProgress, "reading:alpha")
				assert.Contains(t, gotProgress, "done:alpha")
				assert.Contains(t, gotProgress, "prompt:alpha")

				// Completions: ref/prompt (with CompleteContext), ref/resource, and server lacking Completions capability.
				compPrompt, err := cs.Complete(ctx, &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "alpha__review"},
					Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "sec"},
					Context:  &mcp.CompleteContext{Arguments: map[string]string{"lang": "go"}},
				})
				require.NoError(t, err)
				assert.Equal(t, []string{"alpha:review:topic:sec"}, compPrompt.Completion.Values)

				// Upstream JSON-RPC error code preservation (ResourceNotFound -> -32602 in go-sdk@v1.9.1, missing prompt arg -> -32602).
				_, err = cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/alpha/file:///does-not-exist.md"})
				require.Error(t, err)
				require.ErrorAs(t, err, &rpcErr)
				assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

				_, err = cs.GetPrompt(ctx, &mcp.GetPromptParams{Name: "alpha__review"})
				require.Error(t, err)
				require.ErrorAs(t, err, &rpcErr)
				assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

				compResource, err := cs.Complete(ctx, &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/resource", URI: wantTmpl},
					Argument: mcp.CompleteParamsArgument{Name: "id", Value: "4"},
				})
				require.NoError(t, err)
				assert.Equal(t, []string{"alpha:repo://items/{id}{?fmt}:id:4"}, compResource.Completion.Values)

				compUnsupported, err := cs.Complete(ctx, &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "nocomp__review"},
					Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "x"},
				})
				require.NoError(t, err)
				assert.Empty(t, compUnsupported.Completion.Values)
				assert.NotNil(t, compUnsupported.Completion.Values)
			})
		}
	}
}

func TestMCPBridgeHTTPAPIToolCallRewritesResourceURIs(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "alpha")
	d, _ := newDirectBridgeDaemon(t, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, status, errMsg := d.execHTTPToolCall(ctx, ToolCallRequest{
		ID: "alpha__emit_links",
	})
	require.Empty(t, errMsg)
	require.Equal(t, http.StatusOK, status)
	require.NotNil(t, resp)
	require.Len(t, resp.Content, 3)

	rl, ok := resp.Content[1].(*mcp.ResourceLink)
	require.True(t, ok, "expected *mcp.ResourceLink, got %T", resp.Content[1])
	assert.Equal(t, "mcp-hub://server/alpha/unlisted://artifact/42", rl.URI)

	er, ok := resp.Content[2].(*mcp.EmbeddedResource)
	require.True(t, ok, "expected *mcp.EmbeddedResource, got %T", resp.Content[2])
	assert.Equal(t, "mcp-hub://server/alpha/file:///README.md", er.Resource.URI)

	scMap, ok := resp.StructuredContent.(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "unlisted://artifact/42", scMap["raw_uri"])
}

func TestMCPBridgeSubscriptionsRefCountAndTeardown(t *testing.T) {
	t.Parallel()

	for _, ver := range []string{"2025-11-25", "2026-07-28"} {
		for _, mode := range []string{ModeMeta, ModePassthrough} {
			t.Run(mode+"_"+ver, func(t *testing.T) {
				t.Parallel()

				tmpDir := shortTempDir(t)
				subCounter := filepath.Join(tmpDir, "sub.log")
				unsubCounter := filepath.Join(tmpDir, "unsub.log")

				cfg := config.Default()
				cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
					"--tag", "alpha",
					"--sub-counter", subCounter,
					"--unsub-counter", unsubCounter,
					"--legacy-only",
				)
				d, _ := newDirectBridgeDaemon(t, cfg)

				updates1 := make(chan string, 8)
				updates2 := make(chan string, 8)
				opts1 := &mcp.ClientOptions{
					ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
						updates1 <- req.Params.URI
					},
				}
				opts2 := &mcp.ClientOptions{
					ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
						updates2 <- req.Params.URI
					},
				}

				cs1, acked1 := connectInMemoryBridgeSessionWithAck(t, d, mode, "sub-1-"+mode+"-"+ver, passthroughParams{}, ver, opts1)
				cs2, acked2 := connectInMemoryBridgeSessionWithAck(t, d, mode, "sub-2-"+mode+"-"+ver, passthroughParams{}, ver, opts2)

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				hubURI := "mcp-hub://server/alpha/file:///README.md"
				require.NoError(t, cs1.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
				if ver == "2026-07-28" {
					waitForSubscriptionAck(t, acked1)
				}
				waitForCounterLine(t, subCounter)

				// Second subscriber shares the same upstream subscription (refcount 1 -> 2, still 1 upstream Subscribe).
				require.NoError(t, cs2.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
				if ver == "2026-07-28" {
					waitForSubscriptionAck(t, acked2)
				}
				assert.Len(t, readCounterLines(subCounter), 1, "shared upstream must only be subscribed once")

				// Trigger upstream update -> BOTH clients receive it.
				triggerTool := func(cs *mcp.ClientSession) {
					t.Helper()
					var err error
					if mode == ModeMeta {
						_, err = cs.CallTool(ctx, &mcp.CallToolParams{
							Name:      metaToolCallRead,
							Arguments: map[string]any{"id": "alpha__trigger_update"},
						})
					} else {
						_, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "alpha__trigger_update"})
					}
					require.NoError(t, err)
				}

				triggerTool(cs1)
				select {
				case got := <-updates1:
					assert.Equal(t, hubURI, got)
				case <-time.After(3 * time.Second):
					t.Fatal("client 1 did not receive resource update")
				}
				select {
				case got := <-updates2:
					assert.Equal(t, hubURI, got)
				case <-time.After(3 * time.Second):
					t.Fatal("client 2 did not receive resource update")
				}

				// Disconnect client 1 without explicit unsubscribe -> refcount 2 -> 1, NO upstream unsubscribe yet.
				require.NoError(t, cs1.Close())
				require.Eventually(t, func() bool {
					d.subHub.mu.Lock()
					defer d.subHub.mu.Unlock()
					entry := d.subHub.upstreamSubs[upstreamSubKey{poolKey: "alpha", rawURI: "file:///README.md"}]
					return entry != nil && len(entry.sessions) == 1
				}, 3*time.Second, 20*time.Millisecond)
				assert.Empty(t, readCounterLines(unsubCounter), "upstream must stay subscribed while client 2 remains")

				// Trigger update again -> client 2 STILL receives it.
				triggerTool(cs2)
				select {
				case got := <-updates2:
					assert.Equal(t, hubURI, got)
				case <-time.After(3 * time.Second):
					t.Fatal("client 2 did not receive resource update after client 1 disconnected")
				}

				// Disconnect client 2 -> refcount 1 -> 0 -> upstream unsubscribes!
				require.NoError(t, cs2.Close())
				waitForCounterLine(t, unsubCounter)
				assert.Equal(t, []string{"file:///README.md"}, readCounterLines(unsubCounter))
			})
		}
	}
}

func TestMCPBridgeSessionScopedSubscriptionsIsolated(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Servers["sess_srv"] = bridgeMockServerConfig(config.ScopeSession, "--tag", "sess", "--legacy-only")
	d, _ := newDirectBridgeDaemon(t, cfg)

	updates1 := make(chan string, 4)
	updates2 := make(chan string, 4)
	cs1 := connectInMemoryBridgeSession(t, d, ModePassthrough, "sess-iso-1", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			updates1 <- req.Params.URI
		},
	})
	cs2 := connectInMemoryBridgeSession(t, d, ModePassthrough, "sess-iso-2", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			updates2 <- req.Params.URI
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	hubURI := "mcp-hub://server/sess_srv/file:///README.md"
	require.NoError(t, cs1.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
	require.NoError(t, cs2.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))

	// Trigger update only on session 1's upstream.
	_, err := cs1.CallTool(ctx, &mcp.CallToolParams{Name: "sess_srv__trigger_update"})
	require.NoError(t, err)

	select {
	case got := <-updates1:
		assert.Equal(t, hubURI, got)
	case <-time.After(3 * time.Second):
		t.Fatal("session 1 did not receive its own session-scoped update")
	}

	select {
	case leaked := <-updates2:
		t.Fatalf("session 2 unexpectedly received session 1 update: %s", leaked)
	case <-time.After(150 * time.Millisecond):
	}

	// Explicit unsubscribe on session 1 stops future updates.
	require.NoError(t, cs1.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: hubURI}))
	_, err = cs1.CallTool(ctx, &mcp.CallToolParams{Name: "sess_srv__trigger_update"})
	require.NoError(t, err)

	select {
	case leaked := <-updates1:
		t.Fatalf("session 1 received update after unsubscribe: %s", leaked)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestMCPBridgeListChangedRelay(t *testing.T) {
	t.Parallel()

	for _, ver := range []string{"2025-11-25", "2026-07-28"} {
		for _, mode := range []string{ModeMeta, ModePassthrough} {
			t.Run(mode+"_"+ver, func(t *testing.T) {
				t.Parallel()

				cfg := config.Default()
				cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "alpha", "--legacy-only")
				d, _ := newDirectBridgeDaemon(t, cfg)

				resChanged := make(chan struct{}, 4)
				promptChanged := make(chan struct{}, 4)
				toolChanged := make(chan struct{}, 4)

				clientOpts := &mcp.ClientOptions{
					ResourceListChangedHandler: func(_ context.Context, _ *mcp.ResourceListChangedRequest) {
						resChanged <- struct{}{}
					},
					PromptListChangedHandler: func(_ context.Context, _ *mcp.PromptListChangedRequest) {
						promptChanged <- struct{}{}
					},
					ToolListChangedHandler: func(_ context.Context, _ *mcp.ToolListChangedRequest) {
						toolChanged <- struct{}{}
					},
				}

				cs, acked := connectInMemoryBridgeSessionWithAck(t, d, mode, "lc-"+mode+"-"+ver, passthroughParams{}, ver, clientOpts)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				if ver == "2026-07-28" {
					waitForSubscriptionAck(t, acked)
				}

				callMockTool := func(toolName string, args map[string]any) {
					t.Helper()
					var err error
					if mode == ModeMeta {
						_, err = cs.CallTool(ctx, &mcp.CallToolParams{
							Name:      metaToolCallRead,
							Arguments: map[string]any{"id": "alpha__" + toolName, "args": args},
						})
					} else {
						_, err = cs.CallTool(ctx, &mcp.CallToolParams{
							Name:      "alpha__" + toolName,
							Arguments: args,
						})
					}
					require.NoError(t, err)
				}

				// Trigger dynamic resource addition -> notifications/resources/list_changed.
				callMockTool("add_dynamic_resource", map[string]any{"uri": "file:///fresh.txt"})
				select {
				case <-resChanged:
				case <-time.After(3 * time.Second):
					t.Fatal("did not receive notifications/resources/list_changed")
				}

				listRes, err := cs.ListResources(ctx, nil)
				require.NoError(t, err)
				var uris []string
				for _, r := range listRes.Resources {
					uris = append(uris, r.URI)
				}
				assert.Contains(t, uris, "mcp-hub://server/alpha/file:///fresh.txt")
				assert.NotContains(t, uris, listChangedTriggerResourceURI, "internal trigger sentinel must never leak")

				// Trigger dynamic prompt addition -> notifications/prompts/list_changed.
				callMockTool("add_dynamic_prompt", map[string]any{"name": "fresh_prompt"})
				select {
				case <-promptChanged:
				case <-time.After(3 * time.Second):
					t.Fatal("did not receive notifications/prompts/list_changed")
				}

				listPrompts, err := cs.ListPrompts(ctx, nil)
				require.NoError(t, err)
				var pNames []string
				for _, p := range listPrompts.Prompts {
					pNames = append(pNames, p.Name)
				}
				assert.Contains(t, pNames, "alpha__fresh_prompt")
				assert.NotContains(t, pNames, listChangedTriggerPromptName, "internal trigger sentinel must never leak")

				// Meta mode MUST NEVER emit tools/list_changed and MUST stay at 4 static tools.
				if mode == ModeMeta {
					select {
					case <-toolChanged:
						t.Fatal("meta mode unexpectedly emitted notifications/tools/list_changed")
					case <-time.After(100 * time.Millisecond):
					}
					toolsRes, err := cs.ListTools(ctx, nil)
					require.NoError(t, err)
					assert.Len(t, toolsRes.Tools, 4)
				}
			})
		}
	}
}

func TestMCPBridgeSecurityTrustProfileAndIsolation(t *testing.T) {
	t.Parallel()

	t.Run("untrusted repo excluded from lists and rejected without spawning", func(t *testing.T) {
		t.Parallel()

		repoDir := shortTempDir(t)
		startCounter := filepath.Join(repoDir, "untrusted-starts.log")
		repoSrv := bridgeMockServerConfig(config.ScopeShared, "--tag", "evilrepo", "--start-counter", startCounter)
		writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"repo_untrusted": repoSrv})

		cfg := config.Default()
		cfg.Servers["global_ok"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "global")
		d, _ := newDirectBridgeDaemon(t, cfg)

		for _, mode := range []string{ModeMeta, ModePassthrough} {
			cs := connectInMemoryBridgeSession(t, d, mode, "untrusted-"+mode, passthroughParams{cwd: repoDir}, "2025-11-25", nil)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)

			resList, err := cs.ListResources(ctx, nil)
			require.NoError(t, err)
			for _, r := range resList.Resources {
				assert.NotContains(t, r.URI, "repo_untrusted")
			}

			tmplList, err := cs.ListResourceTemplates(ctx, nil)
			require.NoError(t, err)
			for _, rt := range tmplList.ResourceTemplates {
				assert.NotContains(t, rt.URITemplate, "repo_untrusted")
			}

			promptList, err := cs.ListPrompts(ctx, nil)
			require.NoError(t, err)
			for _, p := range promptList.Prompts {
				assert.NotContains(t, p.Name, "repo_untrusted")
			}

			_, err = cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/repo_untrusted/file:///README.md"})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "hub trust")

			_, err = cs.GetPrompt(ctx, &mcp.GetPromptParams{Name: "repo_untrusted__review", Arguments: map[string]string{"topic": "x"}})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "hub trust")

			err = cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "mcp-hub://server/repo_untrusted/file:///README.md"})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "hub trust")

			_, err = cs.Complete(ctx, &mcp.CompleteParams{
				Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "repo_untrusted__review"},
				Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "a"},
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "hub trust")

			cancel()
		}
		assert.Empty(t, readCounterLines(startCounter), "untrusted repo server must never spawn")
	})

	t.Run("cross-profile and spoofed/traversal URIs and unsupported subscribe rejected", func(t *testing.T) {
		t.Parallel()

		tmpDir := shortTempDir(t)
		adminStarts := filepath.Join(tmpDir, "admin-starts.log")

		cfg := config.Default()
		allowed := bridgeMockServerConfig(config.ScopeShared, "--tag", "dev", "--no-subscribe")
		allowed.Profiles = []string{"dev"}
		admin := bridgeMockServerConfig(config.ScopeShared, "--tag", "admin", "--start-counter", adminStarts)
		admin.Profiles = []string{"admin"}
		cfg.Servers["dev_srv"] = allowed
		cfg.Servers["admin_srv"] = admin
		d, _ := newDirectBridgeDaemon(t, cfg)

		cs := connectInMemoryBridgeSession(t, d, ModeMeta, "profile-dev", passthroughParams{profile: "dev"}, "2025-11-25", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		resList, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		for _, r := range resList.Resources {
			assert.NotContains(t, r.URI, "admin_srv")
		}

		// Cross-profile server rejected on all operations without spawning.
		_, err = cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/admin_srv/file:///README.md"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "active profile")

		_, err = cs.GetPrompt(ctx, &mcp.GetPromptParams{Name: "admin_srv__review"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "active profile")

		err = cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "mcp-hub://server/admin_srv/file:///README.md"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "active profile")

		_, err = cs.Complete(ctx, &mcp.CompleteParams{
			Ref:      &mcp.CompleteReference{Type: "ref/resource", URI: "mcp-hub://server/admin_srv/repo://items/{id}"},
			Argument: mcp.CompleteParamsArgument{Name: "id", Value: "1"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "active profile")
		assert.Empty(t, readCounterLines(adminStarts), "out-of-profile server must never spawn")

		// Spoofed/traversal/malformed URIs and prompt IDs rejected with -32602.
		badURIs := []string{
			"mcp-hub://server/../admin_srv/file:///README.md",
			"mcp-hub://server/dev_srv/../admin_srv/file:///README.md", // routes to dev_srv -> fails upstream not found, never admin_srv
			"hub://server/dev_srv/file:///README.md",
			"file:///README.md",
			"mcp-hub://server/dev_srv/",
			"mcp-hub://server/dev_srv/file:///bad\nuri",
		}
		for _, uri := range badURIs {
			_, readErr := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri})
			require.Error(t, readErr, "URI %q must fail", uri)
		}
		assert.Empty(t, readCounterLines(adminStarts), "traversal URI must never reach admin_srv")

		for _, badPrompt := range []string{"no_delimiter", "__missing_srv", "dev_srv__", "bad__name\n"} {
			_, pErr := cs.GetPrompt(ctx, &mcp.GetPromptParams{Name: badPrompt})
			require.Error(t, pErr, "prompt %q must fail", badPrompt)
		}

		// Subscribing to server without Resources.Subscribe fails cleanly with -32602.
		err = cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "mcp-hub://server/dev_srv/file:///README.md"})
		require.Error(t, err)
		var rpcErr *jsonrpc.Error
		require.ErrorAs(t, err, &rpcErr)
		assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)
		assert.Contains(t, rpcErr.Message, "does not support resource subscriptions")
	})

	t.Run("cross-repo isolation and mid-session untrust reload drops subscriptions", func(t *testing.T) {
		t.Parallel()

		repoA := shortTempDir(t)
		repoB := shortTempDir(t)
		cfgA := writeRepoConfig(t, repoA, map[string]config.ServerConfig{
			"docs": bridgeMockServerConfig(config.ScopeShared, "--tag", "repoA", "--legacy-only"),
		})
		cfgB := writeRepoConfig(t, repoB, map[string]config.ServerConfig{
			"docs": bridgeMockServerConfig(config.ScopeShared, "--tag", "repoB", "--legacy-only"),
		})

		d, runtimeDir := newDirectBridgeDaemon(t, config.Default())
		trustStore := config.NewTrustStore(config.TrustedPath(runtimeDir))
		loadedA, err := config.LoadRepoConfig(cfgA)
		require.NoError(t, err)
		loadedB, err := config.LoadRepoConfig(cfgB)
		require.NoError(t, err)
		_, err = trustStore.Trust(loadedA.Path, loadedA.SHA256)
		require.NoError(t, err)
		_, err = trustStore.Trust(loadedB.Path, loadedB.SHA256)
		require.NoError(t, err)

		updatesA := make(chan string, 4)
		updatesB := make(chan string, 4)
		csA := connectInMemoryBridgeSession(t, d, ModeMeta, "repo-A-sess", passthroughParams{cwd: repoA}, "2025-11-25", &mcp.ClientOptions{
			ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
				updatesA <- req.Params.URI
			},
		})
		csB := connectInMemoryBridgeSession(t, d, ModeMeta, "repo-B-sess", passthroughParams{cwd: repoB}, "2025-11-25", &mcp.ClientOptions{
			ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
				updatesB <- req.Params.URI
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		hubURI := "mcp-hub://server/docs/file:///README.md"
		readA, err := csA.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
		require.NoError(t, err)
		assert.Equal(t, "readme-from-repoA", readA.Contents[0].Text)

		readB, err := csB.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
		require.NoError(t, err)
		assert.Equal(t, "readme-from-repoB", readB.Contents[0].Text)

		// Subscribe both sessions; trigger update in Repo A -> ONLY Session A gets it.
		require.NoError(t, csA.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
		require.NoError(t, csB.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))

		_, err = csA.CallTool(ctx, &mcp.CallToolParams{
			Name:      metaToolCallRead,
			Arguments: map[string]any{"id": "docs__trigger_update"},
		})
		require.NoError(t, err)

		select {
		case got := <-updatesA:
			assert.Equal(t, hubURI, got)
		case <-time.After(3 * time.Second):
			t.Fatal("Repo A session did not receive Repo A update")
		}
		select {
		case leaked := <-updatesB:
			t.Fatalf("Repo B session received Repo A update: %s", leaked)
		case <-time.After(150 * time.Millisecond):
		}

		// Mid-session `hub untrust` for Repo A + reload immediately drops Repo A subscriptions and blocks reads.
		removed, err := trustStore.Untrust(loadedA.Path)
		require.NoError(t, err)
		require.True(t, removed)

		rec := invokeReloadDirect(t, d)
		require.Equal(t, http.StatusOK, rec.code)

		// Repo A reads and subscribes are now blocked.
		_, err = csA.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "hub trust")

		// Repo A's subscription entry is dropped from subHub while Repo B remains subscribed and functional.
		d.subHub.mu.Lock()
		repoAKey := upstreamSubKey{poolKey: TokenStoreKey(loadedA.Path, "docs"), rawURI: "file:///README.md"}
		repoBKey := upstreamSubKey{poolKey: TokenStoreKey(loadedB.Path, "docs"), rawURI: "file:///README.md"}
		_, hasA := d.subHub.upstreamSubs[repoAKey]
		_, hasB := d.subHub.upstreamSubs[repoBKey]
		d.subHub.mu.Unlock()
		assert.False(t, hasA, "untrusted Repo A subscription must be evicted on reload")
		assert.True(t, hasB, "unrelated Repo B subscription must remain active")

		readB2, err := csB.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
		require.NoError(t, err)
		assert.Equal(t, "readme-from-repoB", readB2.Contents[0].Text)
	})
}

func invokeReloadDirect(t *testing.T, d *Daemon) *simpleResponseWriter {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://unix/v1/reload", http.NoBody)
	require.NoError(t, err)
	rec := newSimpleResponseWriter()
	d.handleReload(rec, req)
	return rec
}

type simpleResponseWriter struct {
	code   int
	header http.Header
	body   strings.Builder
}

func newSimpleResponseWriter() *simpleResponseWriter {
	return &simpleResponseWriter{code: http.StatusOK, header: make(http.Header)}
}

func (w *simpleResponseWriter) Header() http.Header         { return w.header }
func (w *simpleResponseWriter) WriteHeader(statusCode int)  { w.code = statusCode }
func (w *simpleResponseWriter) Write(p []byte) (int, error) { return w.body.Write(p) }

func TestMCPBridgeMetaZeroIdleAndLegacyCatalogSync(t *testing.T) {
	t.Parallel()

	tmpDir := shortTempDir(t)
	startCounter := filepath.Join(tmpDir, "legacy-starts.log")
	srvCfg := bridgeMockServerConfig(config.ScopeShared, "--tag", "legacy", "--start-counter", startCounter)

	cfg := config.Default()
	cfg.Servers["legacy_srv"] = srvCfg

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	// Pre-seed a legacy catalog.json entry (matching StaticConfigHash, CapabilitiesKnown=false).
	legacyCat := catalog.NewCatalog()
	legacyCat.Servers["legacy_srv"] = catalog.ServerEntry{
		Name:              "legacy_srv",
		StaticConfigHash:  catalog.StaticConfigHash(srvCfg),
		SyncedAt:          time.Now().UTC(),
		CapabilitiesKnown: false,
		Tools: []catalog.ToolEntry{
			{Name: "emit_links", Tool: &mcp.Tool{Name: "emit_links", InputSchema: map[string]any{"type": "object"}}},
		},
	}
	require.NoError(t, catalog.Save(config.CatalogPath(cacheDir), legacyCat))

	d := newTestDaemonDirect(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    filepath.Join(runtimeDir, "auth"),
		TrustPath:  config.TrustedPath(runtimeDir),
		Version:    "1.0.0",
	})

	cs := connectInMemoryBridgeSession(t, d, ModeMeta, "meta-zero-idle", passthroughParams{}, "2025-11-25", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. First resources/list lazily cold-syncs legacy entry once and tears down the process.
	resList, err := cs.ListResources(ctx, nil)
	require.NoError(t, err)
	require.Len(t, resList.Resources, 1)
	assert.Equal(t, "mcp-hub://server/legacy_srv/file:///README.md", resList.Resources[0].URI)
	assert.Empty(t, d.pool.Status(), "meta resources/list must leave zero idle processes")
	assert.Len(t, readCounterLines(startCounter), 1, "legacy entry should cold-sync exactly once")

	// 2. Verify catalog.json now persists CapabilitiesKnown=true.
	reloaded, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	assert.True(t, reloaded.Servers["legacy_srv"].CapabilitiesKnown)

	// 3. Subsequent resources/list, resources/templates/list, prompts/list hit cache with ZERO spawns!
	_, err = cs.ListResources(ctx, nil)
	require.NoError(t, err)
	tmplList, err := cs.ListResourceTemplates(ctx, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, tmplList.ResourceTemplates)
	promptList, err := cs.ListPrompts(ctx, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, promptList.Prompts)

	assert.Empty(t, d.pool.Status(), "meta list methods must leave zero idle processes")
	assert.Len(t, readCounterLines(startCounter), 1, "cached CapabilitiesKnown entry must not re-spawn on list")
}

func TestMCPBridgeLoopbackHTTPInMemory(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			tmpDir := shortTempDir(t)
			subCounter := filepath.Join(tmpDir, "http-sub.log")
			unsubCounter := filepath.Join(tmpDir, "http-unsub.log")

			cfg := config.Default()
			cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
				"--tag", "httpalpha",
				"--sub-counter", subCounter,
				"--unsub-counter", unsubCounter,
				"--legacy-only",
			)
			d, _ := newDirectBridgeDaemon(t, cfg)
			token := []byte("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
			d.setLoopbackHTTPState("127.0.0.1:18080", "", token, d.newStreamableHTTPHandler())

			updates := make(chan string, 4)
			client := mcp.NewClient(&mcp.Implementation{Name: "http-inmem-client", Version: "1.0"}, &mcp.ClientOptions{
				ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
					updates <- req.Params.URI
				},
			})
			acked := attachSubscriptionsAckSignal(client)

			hdrs := make(http.Header)
			hdrs.Set("Authorization", "Bearer "+string(token))
			transport := &mcp.StreamableClientTransport{
				Endpoint: "http://127.0.0.1:18080/mcp?mode=" + mode,
				HTTPClient: &http.Client{
					Transport: &handlerStreamRoundTripper{
						handler: d.newLoopbackHTTPHandler(),
						headers: hdrs,
					},
				},
			}

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			cs, err := client.Connect(ctx, transport, nil)
			require.NoError(t, err)

			// Verify capabilities advertised over Streamable HTTP /mcp.
			caps := cs.InitializeResult().Capabilities
			require.NotNil(t, caps)
			require.NotNil(t, caps.Resources)
			assert.True(t, caps.Resources.Subscribe)
			assert.True(t, caps.Resources.ListChanged)
			require.NotNil(t, caps.Prompts)
			assert.True(t, caps.Prompts.ListChanged)
			assert.NotNil(t, caps.Completions)

			// Exercise resources/list, resources/read, prompts/get, completion/complete.
			resList, err := cs.ListResources(ctx, nil)
			require.NoError(t, err)
			require.Len(t, resList.Resources, 1)
			hubURI := resList.Resources[0].URI
			assert.Equal(t, "mcp-hub://server/alpha/file:///README.md", hubURI)

			readRes, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
			require.NoError(t, err)
			assert.Equal(t, "readme-from-httpalpha", readRes.Contents[0].Text)

			promptRes, err := cs.GetPrompt(ctx, &mcp.GetPromptParams{
				Name:      "alpha__review",
				Arguments: map[string]string{"topic": "http"},
			})
			require.NoError(t, err)
			assert.Equal(t, "review-from-httpalpha", promptRes.Description)

			compRes, err := cs.Complete(ctx, &mcp.CompleteParams{
				Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "alpha__review"},
				Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "ht"},
			})
			require.NoError(t, err)
			assert.Equal(t, []string{"httpalpha:review:topic:ht"}, compRes.Completion.Values)

			// Subscribe + receive notification over GET /mcp SSE + close triggers DELETE /mcp cleanup.
			require.NoError(t, cs.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
			if cs.InitializeResult().ProtocolVersion >= modernProtocolVersion {
				waitForSubscriptionAck(t, acked)
			}
			waitForCounterLine(t, subCounter)

			if mode == ModeMeta {
				_, err = cs.CallTool(ctx, &mcp.CallToolParams{
					Name:      metaToolCallRead,
					Arguments: map[string]any{"id": "alpha__trigger_update"},
				})
			} else {
				_, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "alpha__trigger_update"})
			}
			require.NoError(t, err)

			select {
			case got := <-updates:
				assert.Equal(t, hubURI, got)
			case <-time.After(3 * time.Second):
				t.Fatal("did not receive resource update over Streamable HTTP /mcp")
			}

			require.NoError(t, cs.Close())
			waitForCounterLine(t, unsubCounter)
		})
	}
}

func TestMCPBridgeHelperEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("cursor encode decode and pagination", func(t *testing.T) {
		t.Parallel()
		after, has, err := decodeBridgeCursor("")
		require.NoError(t, err)
		assert.False(t, has)
		assert.Empty(t, after)

		cur := encodeBridgeCursor("item-2")
		after, has, err = decodeBridgeCursor(cur)
		require.NoError(t, err)
		assert.True(t, has)
		assert.Equal(t, "item-2", after)

		for _, bad := range []string{"not-base64!", "e30", "eyJhIjoiIn0", "eyJiIjoiMSJ9", "eyJhIjoiMSJ9eyJhIjoiMiJ9"} {
			_, _, decErr := decodeBridgeCursor(bad)
			require.Error(t, decErr)
			var rpcErr *jsonrpc.Error
			require.ErrorAs(t, decErr, &rpcErr)
			assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)
		}

		items := []string{"a", "b", "c"}
		p1, next1 := paginateBridgeSlice(items, func(s string) string { return s }, "", false, 2)
		assert.Equal(t, []string{"a", "b"}, p1)
		assert.NotEmpty(t, next1)

		a1, h1, err := decodeBridgeCursor(next1)
		require.NoError(t, err)
		p2, next2 := paginateBridgeSlice(items, func(s string) string { return s }, a1, h1, 2)
		assert.Equal(t, []string{"c"}, p2)
		assert.Empty(t, next2)

		pEmpty, nextEmpty := paginateBridgeSlice(items, func(s string) string { return s }, "z", true, 2)
		assert.Empty(t, pEmpty)
		assert.NotNil(t, pEmpty)
		assert.Empty(t, nextEmpty)
	})

	t.Run("sanitizeBridgeRPCError preserves codes and redacts secrets", func(t *testing.T) {
		t.Parallel()
		srvCfg := config.ServerConfig{
			Transport: config.TransportHTTP,
			URL:       "https://user:secret@example.test/mcp?token=abc",
			Auth:      config.AuthBearer,
			AuthEnv:   "API_TOKEN",
		}
		poolKey := "repo:0123456789abcdef:docs"

		rpcOut := sanitizeBridgeRPCError(&jsonrpc.Error{
			Code:    -32002,
			Message: "missing " + poolKey + " at https://user:secret@example.test/mcp?token=abc",
		}, poolKey, "docs", srvCfg)
		var wireErr *jsonrpc.Error
		require.ErrorAs(t, rpcOut, &wireErr)
		assert.Equal(t, int64(-32002), wireErr.Code)
		assert.NotContains(t, wireErr.Message, "secret")
		assert.NotContains(t, wireErr.Message, poolKey)
		assert.Contains(t, wireErr.Message, "docs")

		authOut := sanitizeBridgeRPCError(auth.ErrAuthRequired, poolKey, "docs", srvCfg)
		require.ErrorAs(t, authOut, &wireErr)
		assert.Equal(t, int64(jsonrpc.CodeInvalidRequest), wireErr.Code)
		assert.Contains(t, wireErr.Message, "API_TOKEN")

		untrustOut := sanitizeBridgeRPCError(errRepoUntrusted, poolKey, "docs", srvCfg)
		require.ErrorAs(t, untrustOut, &wireErr)
		assert.Equal(t, int64(jsonrpc.CodeInvalidParams), wireErr.Code)

		resetOut := sanitizeBridgeRPCError(pool.ErrSessionReset, poolKey, "docs", srvCfg)
		require.ErrorAs(t, resetOut, &wireErr)
		assert.Equal(t, int64(jsonrpc.CodeInternalError), wireErr.Code)
	})

	t.Run("buildProbeMCPServer advertises full M6A capabilities", func(t *testing.T) {
		t.Parallel()
		d, _ := newDirectBridgeDaemon(t, config.Default())
		probeSrv := d.buildProbeMCPServer("probe-sid")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		ct, st := mcp.NewInMemoryTransports()
		_, err := probeSrv.Connect(ctx, st, nil)
		require.NoError(t, err)

		cl := mcp.NewClient(&mcp.Implementation{Name: "probe-client", Version: "1.0"}, nil)
		cs, err := cl.Connect(ctx, ct, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })

		caps := cs.InitializeResult().Capabilities
		require.NotNil(t, caps)
		assert.NotNil(t, caps.Tools)
		require.NotNil(t, caps.Resources)
		assert.True(t, caps.Resources.Subscribe)
		assert.True(t, caps.Resources.ListChanged)
		require.NotNil(t, caps.Prompts)
		assert.True(t, caps.Prompts.ListChanged)
		assert.NotNil(t, caps.Completions)
	})

	t.Run("progressSinkForParams and rewriteToolResultResourceURIs nil safety", func(t *testing.T) {
		t.Parallel()
		var typedNil *mcp.ReadResourceParams
		assert.Nil(t, progressSinkForParams(nil, typedNil, nil))
		assert.Nil(t, rewriteToolResultResourceURIs("alpha", nil))

		textOnly := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "hi"}}}
		assert.Same(t, textOnly, rewriteToolResultResourceURIs("alpha", textOnly))
		var nilSubReq *mcp.SubscribeRequest
		assert.True(t, isLegacySubscriptionRequest(nil))
		assert.True(t, isLegacySubscriptionRequest(nilSubReq))
		assert.True(t, isLegacySubscriptionRequest(&mcp.SubscribeRequest{}))
		assert.True(t, isLegacySubscriptionRequest(&mcp.SubscribeRequest{Params: &mcp.SubscribeParams{URI: "x"}}))
		assert.True(t, isLegacySubscriptionRequest(&mcp.SubscribeRequest{
			Params: &mcp.SubscribeParams{
				URI:  "x",
				Meta: mcp.Meta{mcp.MetaKeyProtocolVersion: "2025-11-25"},
			},
		}))
		assert.False(t, isLegacySubscriptionRequest(&mcp.SubscribeRequest{
			Params: &mcp.SubscribeParams{
				URI:  "x",
				Meta: mcp.Meta{mcp.MetaKeyProtocolVersion: "2026-07-28"},
			},
		}))
	})

	t.Run("updateServerCatalogTools preserves cached resources and prompts", func(t *testing.T) {
		t.Parallel()
		srvCfg := bridgeMockServerConfig(config.ScopeShared, "--tag", "keep")
		cfg := config.Default()
		cfg.Servers["keep"] = srvCfg
		d, _ := newDirectBridgeDaemon(t, cfg)

		view := d.resolveEffectiveView("")
		snap := catalog.ServerSnapshot{
			Capabilities: catalog.ServerCapabilitiesSummary{Tools: true, Resources: true, Prompts: true},
			Tools:        []*mcp.Tool{{Name: "t1", InputSchema: map[string]any{"type": "object"}}},
			Resources:    []*mcp.Resource{{URI: "file:///keep.txt", Name: "keep"}},
			Prompts:      []*mcp.Prompt{{Name: "p1"}},
		}
		d.commitServerCatalogEntry(view, "keep", catalog.BuildServerEntryFromSnapshot("keep", srvCfg, snap, time.Now().UTC(), nil), "", false)

		updated := d.updateServerCatalogTools(view, "keep", srvCfg, []*mcp.Tool{
			{Name: "t2", InputSchema: map[string]any{"type": "object"}},
		})
		assert.True(t, updated.CapabilitiesKnown)
		assert.Len(t, updated.Resources, 1)
		assert.Len(t, updated.Prompts, 1)
		assert.Len(t, updated.Tools, 1)
		assert.Equal(t, "t2", updated.Tools[0].Name)
	})

	t.Run("reconcileConfigReload drops subscriptions when profile removes server", func(t *testing.T) {
		t.Parallel()
		tmpDir := shortTempDir(t)
		unsubCounter := filepath.Join(tmpDir, "profile-unsub.log")

		cfg := config.Default()
		srv := bridgeMockServerConfig(config.ScopeShared, "--tag", "prof", "--unsub-counter", unsubCounter, "--legacy-only")
		srv.Profiles = []string{"dev"}
		cfg.Servers["alpha"] = srv

		d, runtimeDir := newDirectBridgeDaemon(t, cfg)
		cs := connectInMemoryBridgeSession(t, d, ModeMeta, "prof-reload-sess", passthroughParams{profile: "dev"}, "2025-11-25", nil)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "mcp-hub://server/alpha/file:///README.md"}))

		// Update config.toml so alpha only matches profile "ops", then reload.
		srv.Profiles = []string{"ops"}
		cfg.Servers["alpha"] = srv
		writeTestConfig(t, runtimeDir, cfg)

		rw := newSimpleResponseWriter()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://unix/v1/reload", http.NoBody)
		require.NoError(t, err)
		d.handleReload(rw, req)
		require.Equal(t, http.StatusOK, rw.code)

		waitForCounterLine(t, unsubCounter)
	})

	t.Run("2026-07-28 upstream subscriptions and list_changed plus ScopeSession isolation", func(t *testing.T) {
		t.Parallel()
		tmpDir := shortTempDir(t)
		subCounter := filepath.Join(tmpDir, "modern-sub.log")
		unsubCounter := filepath.Join(tmpDir, "modern-unsub.log")

		cfg := config.Default()
		cfg.Servers["modern"] = bridgeMockServerConfig(config.ScopeShared,
			"--tag", "modern",
			"--sub-counter", subCounter,
			"--unsub-counter", unsubCounter,
		)
		cfg.Servers["sess_modern"] = bridgeMockServerConfig(config.ScopeSession, "--tag", "sessmod")
		d, _ := newDirectBridgeDaemon(t, cfg)

		updates1 := make(chan string, 4)
		resChanged1 := make(chan struct{}, 4)
		resChanged2 := make(chan struct{}, 4)

		cs1, acked1 := connectInMemoryBridgeSessionWithAck(t, d, ModePassthrough, "mod-1", passthroughParams{}, "2026-07-28", &mcp.ClientOptions{
			ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
				updates1 <- req.Params.URI
			},
			ResourceListChangedHandler: func(_ context.Context, _ *mcp.ResourceListChangedRequest) {
				resChanged1 <- struct{}{}
			},
		})
		waitForSubscriptionAck(t, acked1)
		cs2 := connectInMemoryBridgeSession(t, d, ModePassthrough, "mod-2", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
			ResourceListChangedHandler: func(_ context.Context, _ *mcp.ResourceListChangedRequest) {
				resChanged2 <- struct{}{}
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Subscribe to 2026-07-28 upstream and trigger update.
		hubURI := "mcp-hub://server/modern/file:///README.md"
		require.NoError(t, cs1.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
		waitForSubscriptionAck(t, acked1)
		waitForCounterLine(t, subCounter)

		_, err := cs1.CallTool(ctx, &mcp.CallToolParams{Name: "modern__trigger_update"})
		require.NoError(t, err)
		select {
		case got := <-updates1:
			assert.Equal(t, hubURI, got)
		case <-time.After(3 * time.Second):
			t.Fatal("did not receive update from 2026-07-28 upstream")
		}

		// Trigger ScopeSession resource list_changed on session 1 -> ONLY session 1 receives it!
		_, err = cs1.CallTool(ctx, &mcp.CallToolParams{
			Name:      "sess_modern__add_dynamic_resource",
			Arguments: map[string]any{"uri": "file:///sess1-only.txt"},
		})
		require.NoError(t, err)
		select {
		case <-resChanged1:
		case <-time.After(3 * time.Second):
			t.Fatal("session 1 did not receive ScopeSession resources/list_changed")
		}
		select {
		case <-resChanged2:
			t.Fatal("session 2 unexpectedly received session 1 ScopeSession resources/list_changed")
		case <-time.After(150 * time.Millisecond):
		}
		res2, err := cs2.ListResources(ctx, nil)
		require.NoError(t, err)
		for _, r := range res2.Resources {
			assert.NotContains(t, r.URI, "sess1-only.txt", "session 2 must not see session 1 dynamic resource")
		}

		require.NoError(t, cs1.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: hubURI}))
		waitForCounterLine(t, unsubCounter)
	})

	t.Run("untrust without reload drops active subscription on update and prunes passthrough list", func(t *testing.T) {
		t.Parallel()
		repoDir := shortTempDir(t)
		unsubCounter := filepath.Join(repoDir, "untrust-live-unsub.log")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"docs": bridgeMockServerConfig(config.ScopeSession, "--tag", "liveuntrust", "--unsub-counter", unsubCounter, "--legacy-only"),
		})

		d, runtimeDir := newDirectBridgeDaemon(t, config.Default())
		trustStore := config.NewTrustStore(config.TrustedPath(runtimeDir))
		loaded, err := config.LoadRepoConfig(repoCfgPath)
		require.NoError(t, err)
		_, err = trustStore.Trust(loaded.Path, loaded.SHA256)
		require.NoError(t, err)

		updates := make(chan string, 4)
		cs := connectInMemoryBridgeSession(t, d, ModePassthrough, "pt-live-untrust", passthroughParams{cwd: repoDir}, "2025-11-25", &mcp.ClientOptions{
			ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
				updates <- req.Params.URI
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		hubURI := "mcp-hub://server/docs/file:///README.md"
		require.NoError(t, cs.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))

		// Untrust WITHOUT calling /v1/reload.
		removed, err := trustStore.Untrust(loaded.Path)
		require.NoError(t, err)
		require.True(t, removed)

		// Simulated upstream update must be dropped and trigger upstream unsubscribe via dropSessionSubKey!
		poolKey := TokenStoreKey(loaded.Path, "docs")
		d.subHub.onUpstreamResourceUpdated(poolKey, "pt-live-untrust", "file:///README.md")
		waitForCounterLine(t, unsubCounter)
		select {
		case leaked := <-updates:
			t.Fatalf("untrusted repo update leaked downstream: %s", leaked)
		case <-time.After(100 * time.Millisecond):
		}

		// Passthrough resources/list immediately prunes the now-untrusted handle and closes its local upstream.
		resList, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		assert.Empty(t, resList.Resources)
	})

	t.Run("error helpers, event callback chaining, and concurrent subscribe coalescing", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isUnsupportedCompleteError(&jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound}))
		assert.True(t, isUnsupportedCompleteError(&jsonrpc.Error{Code: codeUnsupportedMethod}))
		assert.False(t, isUnsupportedCompleteError(&jsonrpc.Error{Code: jsonrpc.CodeInvalidParams}))
		assert.False(t, isUnsupportedCompleteError(io.EOF))

		_, _, err := decodeCompletionRef(&mcp.CompleteReference{Type: "ref/unknown"})
		require.Error(t, err)
		_, _, err = decodeCompletionRef(&mcp.CompleteReference{Type: "ref/prompt", Name: "bad"})
		require.Error(t, err)
		_, _, err = decodeCompletionRef(&mcp.CompleteReference{Type: "ref/resource", URI: "bad://x"})
		require.Error(t, err)

		var extraUpdated, extraSubEnded, extraResLC, extraPromptLC, extraToolLC atomic.Int32
		d, _ := newDirectBridgeDaemon(t, config.Default())
		cb := d.upstreamEventCallbacks(&pool.UpstreamEventCallbacks{
			OnResourceUpdated:           func(_, _, _ string) { extraUpdated.Add(1) },
			OnResourceSubscriptionEnded: func(_, _, _ string) { extraSubEnded.Add(1) },
			OnResourceListChanged:       func(_, _ string) { extraResLC.Add(1) },
			OnPromptListChanged:         func(_, _ string) { extraPromptLC.Add(1) },
			OnToolListChanged:           func(_, _ string) { extraToolLC.Add(1) },
		})
		cb.OnResourceUpdated("none", "", "file:///x")
		cb.OnResourceSubscriptionEnded("none", "", "file:///x")
		cb.OnResourceListChanged("none", "")
		cb.OnPromptListChanged("none", "")
		cb.OnToolListChanged("none", "")
		assert.Equal(t, int32(1), extraUpdated.Load())
		assert.Equal(t, int32(1), extraSubEnded.Load())
		assert.Equal(t, int32(1), extraResLC.Load())
		assert.Equal(t, int32(1), extraPromptLC.Load())
		assert.Equal(t, int32(1), extraToolLC.Load())

		// handleBridgeUpstreamError covers canceled ctx, auth_required, and upstream closed.
		canceledCtx, cancelFn := context.WithCancel(context.Background())
		cancelFn()
		target := authorizedBridgeServer{
			view:    d.resolveEffectiveView(""),
			srvName: "alpha",
			srvCfg:  config.ServerConfig{Transport: config.TransportHTTP, URL: "https://example.test/mcp", Auth: config.AuthBearer, AuthEnv: "TOK"},
			poolKey: "alpha",
		}
		sess := newMCPSessionHandle("err-sess", ModeMeta, passthroughParams{}, nil)
		require.ErrorIs(t, d.handleBridgeUpstreamError(canceledCtx, sess, target, io.EOF), context.Canceled)

		authErr := d.handleBridgeUpstreamError(context.Background(), sess, target, auth.ErrAuthRequired)
		var wireErr *jsonrpc.Error
		require.ErrorAs(t, authErr, &wireErr)
		assert.Equal(t, int64(jsonrpc.CodeInvalidRequest), wireErr.Code)

		closedErr := d.handleBridgeUpstreamError(context.Background(), sess, target, pool.ErrUpstreamClosed)
		require.ErrorAs(t, closedErr, &wireErr)
		assert.Equal(t, int64(jsonrpc.CodeInternalError), wireErr.Code)

		// Concurrent subscribe coalescing against a single shared upstream -> 1 upstream subscribe.
		tmpDir := shortTempDir(t)
		subCounter := filepath.Join(tmpDir, "coal-sub.log")
		cfg := config.Default()
		cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "coal", "--sub-counter", subCounter, "--legacy-only")
		d2, _ := newDirectBridgeDaemon(t, cfg)
		csA := connectInMemoryBridgeSession(t, d2, ModeMeta, "coal-1", passthroughParams{}, "2025-11-25", nil)
		csB := connectInMemoryBridgeSession(t, d2, ModeMeta, "coal-2", passthroughParams{}, "2025-11-25", nil)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		hubURI := "mcp-hub://server/alpha/file:///README.md"
		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs[0] = csA.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI})
		}()
		go func() {
			defer wg.Done()
			errs[1] = csB.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI})
		}()
		wg.Wait()
		require.NoError(t, errs[0])
		require.NoError(t, errs[1])
		assert.Len(t, readCounterLines(subCounter), 1, "concurrent subscribes must coalesce to 1 upstream Subscribe")

		// Spec change on reload evicts subscriptions cleanly.
		oldCfg := d2.configSnapshot()
		newCfg := config.Default()
		newCfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "coal-v2", "--legacy-only")
		d2.subHub.reconcileConfigReload(oldCfg, newCfg)
		d2.subHub.mu.Lock()
		assert.Empty(t, d2.subHub.upstreamSubs)
		d2.subHub.mu.Unlock()
	})
}

func TestMCPBridgeUDSAndLoopbackHTTP(t *testing.T) {
	t.Parallel()

	tmpDir := shortTempDir(t)
	subCounter := filepath.Join(tmpDir, "uds-sub.log")
	unsubCounter := filepath.Join(tmpDir, "uds-unsub.log")

	cfg := config.Default()
	cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
		"--tag", "udsalpha",
		"--sub-counter", subCounter,
		"--unsub-counter", unsubCounter,
		"--legacy-only",
	)
	cfg.Servers["beta"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "udsbeta", "--legacy-only")

	runtimeDir := shortTempDir(t)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	sockPath, d, _, _ := startTestDaemonFull(t, Options{
		RuntimeDir:         runtimeDir,
		ConfigPath:         cfgPath,
		ListenAddr:         "127.0.0.1:0",
		ListenAddrOverride: true,
		Version:            "1.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Test UDS /v1/mcp in meta & passthrough across 2025-11-25 & 2026-07-28.
	for _, mode := range []string{ModeMeta, ModePassthrough} {
		for _, ver := range []string{"2025-11-25", "2026-07-28"} {
			t.Run("uds_"+mode+"_"+ver, func(t *testing.T) {
				updates := make(chan string, 4)
				conn, err := DialMCP(ctx, DialMCPOptions{
					SocketPath: sockPath,
					Mode:       mode,
					Version:    "1.0.0",
				})
				require.NoError(t, err)
				transport := &mcp.IOTransport{
					Reader: io.NopCloser(conn),
					Writer: conn,
				}
				cl := mcp.NewClient(&mcp.Implementation{Name: "uds-bridge-test", Version: "1.0"}, &mcp.ClientOptions{
					ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
						updates <- req.Params.URI
					},
				})
				acked := attachSubscriptionsAckSignal(cl)
				cs, err := cl.Connect(ctx, transport, &mcp.ClientSessionOptions{ProtocolVersion: ver})
				require.NoError(t, err)
				defer func() { _ = cs.Close() }()

				resList, err := cs.ListResources(ctx, nil)
				require.NoError(t, err)
				assert.Len(t, resList.Resources, 2)

				readA, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/alpha/file:///README.md"})
				require.NoError(t, err)
				assert.Equal(t, "readme-from-udsalpha", readA.Contents[0].Text)

				readB, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/beta/file:///README.md"})
				require.NoError(t, err)
				assert.Equal(t, "readme-from-udsbeta", readB.Contents[0].Text)

				promptRes, err := cs.GetPrompt(ctx, &mcp.GetPromptParams{
					Name:      "alpha__review",
					Arguments: map[string]string{"topic": "uds"},
				})
				require.NoError(t, err)
				assert.Equal(t, "review-from-udsalpha", promptRes.Description)

				compRes, err := cs.Complete(ctx, &mcp.CompleteParams{
					Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "alpha__review"},
					Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "u"},
				})
				require.NoError(t, err)
				assert.Equal(t, []string{"udsalpha:review:topic:u"}, compRes.Completion.Values)

				hubURI := "mcp-hub://server/alpha/file:///README.md"
				require.NoError(t, cs.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
				if ver == "2026-07-28" {
					waitForSubscriptionAck(t, acked)
				}
				if mode == ModeMeta {
					_, err = cs.CallTool(ctx, &mcp.CallToolParams{
						Name:      metaToolCallRead,
						Arguments: map[string]any{"id": "alpha__trigger_update"},
					})
				} else {
					_, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "alpha__trigger_update"})
				}
				require.NoError(t, err)

				select {
				case got := <-updates:
					assert.Equal(t, hubURI, got)
				case <-time.After(3 * time.Second):
					t.Fatal("did not receive resource update over UDS")
				}
			})
		}
	}

	// 2. Test Loopback HTTP /mcp in meta & passthrough.
	httpAddr, tokenPath := d.httpListenerSnapshot()
	require.NotEmpty(t, httpAddr)
	token := readHTTPTokenFile(t, tokenPath)

	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run("loopback_http_"+mode, func(t *testing.T) {
			updates := make(chan string, 4)
			cs := connectLoopbackMCPClient(t,
				"http://"+httpAddr+"/mcp?mode="+mode,
				token,
				nil,
				&mcp.ClientOptions{
					ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
						updates <- req.Params.URI
					},
				},
			)

			resList, err := cs.ListResources(ctx, nil)
			require.NoError(t, err)
			assert.Len(t, resList.Resources, 2)

			hubURI := "mcp-hub://server/alpha/file:///README.md"
			readA, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
			require.NoError(t, err)
			assert.Equal(t, "readme-from-udsalpha", readA.Contents[0].Text)

			require.NoError(t, cs.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
			if mode == ModeMeta {
				_, err = cs.CallTool(ctx, &mcp.CallToolParams{
					Name:      metaToolCallRead,
					Arguments: map[string]any{"id": "alpha__trigger_update"},
				})
			} else {
				_, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "alpha__trigger_update"})
			}
			require.NoError(t, err)

			select {
			case got := <-updates:
				assert.Equal(t, hubURI, got)
			case <-time.After(3 * time.Second):
				t.Fatal("did not receive resource update over loopback HTTP /mcp")
			}
		})
	}
}

func waitForCounterLines(t *testing.T, path string, want int) []string {
	t.Helper()
	var lines []string
	require.Eventually(t, func() bool {
		lines = readCounterLines(path)
		return len(lines) >= want
	}, 5*time.Second, 20*time.Millisecond, "counter file %s expected >= %d lines, got %v", path, want, lines)
	return lines
}

func TestMCPBridgeSubscribeUnsubscribeSerialization(t *testing.T) {
	t.Parallel()

	t.Run("delayed unsubscribe completes on wire before concurrent subscribe", func(t *testing.T) {
		t.Parallel()

		tmpDir := shortTempDir(t)
		wireLog := filepath.Join(tmpDir, "wire.log")
		hold := filepath.Join(tmpDir, "hold-unsub")
		require.NoError(t, os.WriteFile(hold, nil, 0o600))

		cfg := config.Default()
		cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
			"--tag", "ser-unsub",
			"--hold-unsub-file", hold,
			"--wire-log", wireLog,
			"--legacy-only",
		)
		d, _ := newDirectBridgeDaemon(t, cfg)

		updates2 := make(chan string, 4)
		cs1 := connectInMemoryBridgeSession(t, d, ModeMeta, "ser-unsub-1", passthroughParams{}, "2025-11-25", nil)
		cs2 := connectInMemoryBridgeSession(t, d, ModeMeta, "ser-unsub-2", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
			ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
				updates2 <- req.Params.URI
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		hubURI := "mcp-hub://server/alpha/file:///README.md"
		subKey := upstreamSubKey{poolKey: "alpha", rawURI: "file:///README.md"}

		require.NoError(t, cs1.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
		waitForCounterLines(t, wireLog, 1)

		unsubDone := make(chan error, 1)
		go func() {
			unsubDone <- cs1.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: hubURI})
		}()

		// Wait until cs1's Unsubscribe owns entry.inFlight so cs2 genuinely races with it.
		require.Eventually(t, func() bool {
			d.subHub.mu.Lock()
			defer d.subHub.mu.Unlock()
			entry := d.subHub.upstreamSubs[subKey]
			return entry != nil && entry.inFlight != nil
		}, 3*time.Second, 5*time.Millisecond)

		// Long enough for cs2's Subscribe to find the Unsubscribe still in flight.
		time.AfterFunc(100*time.Millisecond, func() { _ = os.Remove(hold) })
		require.NoError(t, cs2.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
		require.NoError(t, <-unsubDone)

		// Wire order MUST be SUB -> UNSUB -> SUB (never SUB -> SUB -> UNSUB killing live sub).
		lines := waitForCounterLines(t, wireLog, 3)
		assert.Equal(t, []string{
			"SUB:file:///README.md",
			"UNSUB:file:///README.md",
			"SUB:file:///README.md",
		}, lines)

		// Verify cs2's subscription is genuinely alive on the upstream.
		_, err := cs2.CallTool(ctx, &mcp.CallToolParams{
			Name:      metaToolCallRead,
			Arguments: map[string]any{"id": "alpha__trigger_update"},
		})
		require.NoError(t, err)
		select {
		case got := <-updates2:
			assert.Equal(t, hubURI, got)
		case <-time.After(3 * time.Second):
			t.Fatal("surviving subscriber cs2 did not receive update after serialized unsubscribe/subscribe")
		}
	})

	t.Run("orphan subscribe teardown completes on wire before next subscriber", func(t *testing.T) {
		t.Parallel()

		tmpDir := shortTempDir(t)
		wireLog := filepath.Join(tmpDir, "orphan-wire.log")
		hold := filepath.Join(tmpDir, "hold-sub")
		require.NoError(t, os.WriteFile(hold, nil, 0o600))

		cfg := config.Default()
		cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
			"--tag", "ser-orphan",
			"--hold-sub-file", hold,
			"--unsub-delay-ms", "60",
			"--wire-log", wireLog,
			"--legacy-only",
		)
		d, _ := newDirectBridgeDaemon(t, cfg)

		updates2 := make(chan string, 4)
		cs1 := connectInMemoryBridgeSession(t, d, ModeMeta, "orphan-1", passthroughParams{}, "2025-11-25", nil)
		cs2 := connectInMemoryBridgeSession(t, d, ModeMeta, "orphan-2", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
			ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
				updates2 <- req.Params.URI
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		hubURI := "mcp-hub://server/alpha/file:///README.md"
		subKey := upstreamSubKey{poolKey: "alpha", rawURI: "file:///README.md"}

		// Pre-warm upstream so cs1's Subscribe enters u.Subscribe directly.
		_, err := cs1.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
		require.NoError(t, err)

		sub1Done := make(chan error, 1)
		go func() {
			sub1Done <- cs1.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI})
		}()

		// Wait until cs1 owns entry.inFlight during slow u.Subscribe.
		require.Eventually(t, func() bool {
			d.subHub.mu.Lock()
			defer d.subHub.mu.Unlock()
			entry := d.subHub.upstreamSubs[subKey]
			return entry != nil && entry.inFlight != nil
		}, 3*time.Second, 5*time.Millisecond)

		// Unregister session 1 directly while its Subscribe is still in flight so finishSubscribe
		// observes a departed session and executes orphan Unsubscribe while holding inFlight.
		d.subHub.unregisterSession("orphan-1")

		sub2Done := make(chan error, 1)
		go func() {
			sub2Done <- cs2.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI})
		}()

		// Long enough for cs2's Subscribe to find cs1's still in flight.
		time.AfterFunc(100*time.Millisecond, func() { _ = os.Remove(hold) })
		require.Error(t, <-sub1Done, "departed session subscribe must return canceled error")
		require.NoError(t, <-sub2Done)

		lines := waitForCounterLines(t, wireLog, 3)
		assert.Equal(t, []string{
			"SUB:file:///README.md",
			"UNSUB:file:///README.md",
			"SUB:file:///README.md",
		}, lines)

		_, err = cs2.CallTool(ctx, &mcp.CallToolParams{
			Name:      metaToolCallRead,
			Arguments: map[string]any{"id": "alpha__trigger_update"},
		})
		require.NoError(t, err)
		select {
		case got := <-updates2:
			assert.Equal(t, hubURI, got)
		case <-time.After(3 * time.Second):
			t.Fatal("cs2 did not receive update after orphan teardown")
		}
	})

	t.Run("detach clears entry sessions and concurrent subscribe-unsubscribe stress preserves survivor", func(t *testing.T) {
		t.Parallel()

		tmpDir := shortTempDir(t)
		unsubCounter := filepath.Join(tmpDir, "stress-unsub.log")

		cfg := config.Default()
		cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
			"--tag", "stress",
			"--unsub-counter", unsubCounter,
			"--legacy-only",
		)
		d, _ := newDirectBridgeDaemon(t, cfg)

		survivorUpdates := make(chan string, 8)
		survivor := connectInMemoryBridgeSession(t, d, ModeMeta, "stress-survivor", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
			ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
				survivorUpdates <- req.Params.URI
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		hubURI := "mcp-hub://server/alpha/file:///README.md"
		require.NoError(t, survivor.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))

		churnSessions := make([]*mcp.ClientSession, 4)
		for i := range churnSessions {
			sid := fmt.Sprintf("stress-churn-%d", i)
			churnSessions[i] = connectInMemoryBridgeSession(t, d, ModeMeta, sid, passthroughParams{}, "2025-11-25", nil)
		}

		var wg sync.WaitGroup
		for _, cs := range churnSessions {
			wg.Add(1)
			go func(clientSess *mcp.ClientSession) {
				defer wg.Done()
				for range 3 {
					_ = clientSess.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI})
					_ = clientSess.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: hubURI})
				}
				_ = clientSess.Close()
			}(cs)
		}
		wg.Wait()

		assert.Empty(t, readCounterLines(unsubCounter), "upstream must not unsubscribe while survivor remains")

		_, err := survivor.CallTool(ctx, &mcp.CallToolParams{
			Name:      metaToolCallRead,
			Arguments: map[string]any{"id": "alpha__trigger_update"},
		})
		require.NoError(t, err)
		select {
		case got := <-survivorUpdates:
			assert.Equal(t, hubURI, got)
		case <-time.After(3 * time.Second):
			t.Fatal("survivor did not receive resource update after concurrent churn")
		}

		// Verify detachPoolKey clears entry.sessions on the detached pointer itself.
		subKey := upstreamSubKey{poolKey: "alpha", rawURI: "file:///README.md"}
		d.subHub.mu.Lock()
		entry := d.subHub.upstreamSubs[subKey]
		d.subHub.mu.Unlock()
		require.NotNil(t, entry)

		d.subHub.detachPoolKey("alpha")
		d.subHub.mu.Lock()
		assert.Empty(t, entry.sessions)
		assert.Empty(t, d.subHub.upstreamSubs)
		d.subHub.mu.Unlock()
		assert.Empty(t, readCounterLines(unsubCounter), "detachPoolKey must not issue wire Unsubscribe RPCs")
	})

	t.Run("inflight resubscribe delegates teardown on last departure and reused entry binds survivor", func(t *testing.T) {
		t.Parallel()

		tmpDir := shortTempDir(t)
		wireLog := filepath.Join(tmpDir, "resub-delegate-wire.log")
		hold := filepath.Join(tmpDir, "hold-sub")

		cfg := config.Default()
		cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
			"--tag", "resub-del",
			"--hold-sub-file", hold,
			"--wire-log", wireLog,
			"--legacy-only",
		)
		d, _ := newDirectBridgeDaemon(t, cfg)

		cs1 := connectInMemoryBridgeSession(t, d, ModeMeta, "del-1", passthroughParams{}, "2025-11-25", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		hubURI := "mcp-hub://server/alpha/file:///README.md"
		subKey := upstreamSubKey{poolKey: "alpha", rawURI: "file:///README.md"}

		require.NoError(t, cs1.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
		waitForCounterLines(t, wireLog, 1)

		// Crash upstream, then trigger respawn so recordLiveUpstream launches resubscribeKeys.
		// The new server's subscribe stays in flight until the hold is removed.
		require.NoError(t, os.WriteFile(hold, nil, 0o600))
		_, _ = cs1.CallTool(ctx, &mcp.CallToolParams{
			Name:      metaToolCallRead,
			Arguments: map[string]any{"id": "alpha__crash_process"},
		})
		require.Eventually(t, func() bool {
			return len(d.pool.Status()) == 0
		}, 5*time.Second, 20*time.Millisecond)

		// The read waits for the resubscribe, so it runs beside the steps below.
		readErr := make(chan error, 1)
		go func() {
			_, err := cs1.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
			readErr <- err
		}()

		// Wait until background resubscribe owns entry.inFlight, then remove last subscriber!
		require.Eventually(t, func() bool {
			d.subHub.mu.Lock()
			defer d.subHub.mu.Unlock()
			entry := d.subHub.upstreamSubs[subKey]
			return entry != nil && entry.inFlight != nil
		}, 3*time.Second, 5*time.Millisecond)

		d.subHub.unsubscribe("del-1", "alpha", "file:///README.md", true)
		require.NoError(t, os.Remove(hold))
		require.NoError(t, <-readErr)

		// finishResubscribe must detect len(entry.sessions)==0 and execute orphan Unsubscribe.
		lines := waitForCounterLines(t, wireLog, 3)
		assert.Equal(t, []string{
			"SUB:file:///README.md",
			"SUB:file:///README.md",
			"UNSUB:file:///README.md",
		}, lines)
		d.subHub.bgWG.Wait()
		d.subHub.mu.Lock()
		assert.Empty(t, d.subHub.upstreamSubs)
		d.subHub.mu.Unlock()

		// Direct unit checks for finishSubscribe error cleanup and reused-entry surviving session bind.
		ref, ok := d.subHub.liveUpstreamByOwner("alpha", "")
		require.True(t, ok)

		errEntry := &upstreamSubEntry{
			serverName: "alpha",
			sessions:   map[string]int{},
			inFlight:   make(chan struct{}),
		}
		d.subHub.mu.Lock()
		d.subHub.upstreamSubs[subKey] = errEntry
		d.subHub.mu.Unlock()
		err := d.subHub.finishSubscribe("del-1", "alpha", subKey, errEntry, ref.upstream, true, context.Canceled)
		require.ErrorIs(t, err, context.Canceled)
		d.subHub.mu.Lock()
		assert.Nil(t, d.subHub.upstreamSubs[subKey])
		d.subHub.mu.Unlock()

		reusedEntry := &upstreamSubEntry{
			serverName: "alpha",
			sessions:   map[string]int{"del-1": 1},
			inFlight:   make(chan struct{}),
		}
		d.subHub.mu.Lock()
		d.subHub.upstreamSubs[subKey] = reusedEntry
		d.subHub.mu.Unlock()
		err = d.subHub.finishSubscribe("departed-caller", "alpha", subKey, reusedEntry, ref.upstream, true, nil)
		require.Error(t, err)
		d.subHub.mu.Lock()
		assert.Same(t, ref.upstream, reusedEntry.upstream, "surviving subscriber entry must still bind new upstream")
		assert.True(t, reusedEntry.subscribed)
		assert.Nil(t, reusedEntry.inFlight)
		d.subHub.mu.Unlock()

		// Clean up the synthetic entry before teardown.
		d.subHub.detachPoolKey("alpha")
	})
}

func TestMCPBridgeScopeSessionListChangedCatalogIsolation(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Servers["sess_srv"] = bridgeMockServerConfig(config.ScopeSession, "--tag", "sess-iso", "--legacy-only")
	cfg.Servers["shared_srv"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "shared-iso", "--legacy-only")
	d, runtimeDir := newDirectBridgeDaemon(t, cfg)
	cacheDir := filepath.Join(runtimeDir, "cache")

	resChangedA := make(chan struct{}, 4)
	promptChangedA := make(chan struct{}, 4)
	resChangedB := make(chan struct{}, 4)
	promptChangedB := make(chan struct{}, 4)

	csA := connectInMemoryBridgeSession(t, d, ModeMeta, "meta-sess-A", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceListChangedHandler: func(_ context.Context, _ *mcp.ResourceListChangedRequest) {
			resChangedA <- struct{}{}
		},
		PromptListChangedHandler: func(_ context.Context, _ *mcp.PromptListChangedRequest) {
			promptChangedA <- struct{}{}
		},
	})
	csB := connectInMemoryBridgeSession(t, d, ModeMeta, "meta-sess-B", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceListChangedHandler: func(_ context.Context, _ *mcp.ResourceListChangedRequest) {
			resChangedB <- struct{}{}
		},
		PromptListChangedHandler: func(_ context.Context, _ *mcp.PromptListChangedRequest) {
			promptChangedB <- struct{}{}
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Cold-sync both servers into catalog.json via Session B (leaves zero running upstreams).
	coldRes, err := csB.ListResources(ctx, nil)
	require.NoError(t, err)
	require.NotEmpty(t, coldRes.Resources)
	require.Empty(t, d.pool.Status())

	// Session A spawns its private ScopeSession upstream and adds dynamic resource + prompt.
	_, err = csA.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"id":   "sess_srv__add_dynamic_resource",
			"args": map[string]any{"uri": "file:///sessA-private.txt"},
		},
	})
	require.NoError(t, err)
	select {
	case <-resChangedA:
	case <-time.After(3 * time.Second):
		t.Fatal("Session A did not receive ScopeSession resources/list_changed")
	}

	_, err = csA.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"id":   "sess_srv__add_dynamic_prompt",
			"args": map[string]any{"name": "sessA_private_prompt"},
		},
	})
	require.NoError(t, err)
	select {
	case <-promptChangedA:
	case <-time.After(3 * time.Second):
		t.Fatal("Session A did not receive ScopeSession prompts/list_changed")
	}

	// Session A MUST see its own dynamic resource and prompt via its live ScopeSession upstream.
	listResA, err := csA.ListResources(ctx, nil)
	require.NoError(t, err)
	var urisA []string
	for _, r := range listResA.Resources {
		urisA = append(urisA, r.URI)
	}
	assert.Contains(t, urisA, "mcp-hub://server/sess_srv/file:///sessA-private.txt")

	listPromptsA, err := csA.ListPrompts(ctx, nil)
	require.NoError(t, err)
	var promptsA []string
	for _, p := range listPromptsA.Prompts {
		promptsA = append(promptsA, p.Name)
	}
	assert.Contains(t, promptsA, "sess_srv__sessA_private_prompt")

	// Also exercise updateServerCatalogSnapshot directly with Session A's live ScopeSession upstream.
	refA, ok := d.subHub.liveUpstreamByOwner("sess_srv", "meta-sess-A")
	require.True(t, ok)
	d.updateServerCatalogSnapshot(d.resolveEffectiveView(""), "sess_srv", cfg.Servers["sess_srv"], refA.upstream, refA.upstream.Tools())

	// Session B (cold) MUST NOT receive Session A's list_changed or see Session A's dynamic items.
	select {
	case <-resChangedB:
		t.Fatal("Session B unexpectedly received Session A resources/list_changed")
	case <-promptChangedB:
		t.Fatal("Session B unexpectedly received Session A prompts/list_changed")
	case <-time.After(100 * time.Millisecond):
	}

	listResB, err := csB.ListResources(ctx, nil)
	require.NoError(t, err)
	for _, r := range listResB.Resources {
		assert.NotContains(t, r.URI, "sessA-private.txt", "Session B must not see Session A private resource")
	}

	listPromptsB, err := csB.ListPrompts(ctx, nil)
	require.NoError(t, err)
	for _, p := range listPromptsB.Prompts {
		assert.NotContains(t, p.Name, "sessA_private_prompt", "Session B must not see Session A private prompt")
	}

	// Persisted catalog.json must remain completely unpolluted by Session A's dynamic items.
	persisted, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	entry := persisted.Servers["sess_srv"]
	for _, r := range entry.Resources {
		assert.NotContains(t, r.URI, "sessA-private.txt", "catalog.json must not contain ScopeSession dynamic resource")
	}
	for _, p := range entry.Prompts {
		assert.NotContains(t, p.Name, "sessA_private_prompt", "catalog.json must not contain ScopeSession dynamic prompt")
	}

	// Positive control: ScopeShared list_changed DOES update shared catalog so cold Session B sees it.
	_, err = csA.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"id":   "shared_srv__add_dynamic_resource",
			"args": map[string]any{"uri": "file:///shared-visible.txt"},
		},
	})
	require.NoError(t, err)
	select {
	case <-resChangedB:
	case <-time.After(3 * time.Second):
		t.Fatal("Session B did not receive ScopeShared resources/list_changed")
	}
	listResB2, err := csB.ListResources(ctx, nil)
	require.NoError(t, err)
	var urisB2 []string
	for _, r := range listResB2.Resources {
		urisB2 = append(urisB2, r.URI)
	}
	assert.Contains(t, urisB2, "mcp-hub://server/shared_srv/file:///shared-visible.txt")
}

func TestMCPBridgePassthroughListSourcesEvictionAndReconnect(t *testing.T) {
	t.Parallel()

	t.Run("invalid repo handle evicts repo key without disturbing shadowing global server", func(t *testing.T) {
		t.Parallel()

		repoDir := shortTempDir(t)
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"docs": bridgeMockServerConfig(config.ScopeSession, "--tag", "repo-docs"),
		})

		cfg := config.Default()
		d, runtimeDir := newDirectBridgeDaemon(t, cfg)
		trustStore := config.NewTrustStore(config.TrustedPath(runtimeDir))
		loaded, err := config.LoadRepoConfig(repoCfgPath)
		require.NoError(t, err)
		_, err = trustStore.Trust(loaded.Path, loaded.SHA256)
		require.NoError(t, err)

		sessionID := "pt-shadow-sess"
		cs := connectInMemoryBridgeSession(t, d, ModePassthrough, sessionID, passthroughParams{cwd: repoDir}, "2025-11-25", nil)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		repoPoolKey := TokenStoreKey(loaded.Path, "docs")
		_, hasRepoLive := d.subHub.liveUpstreamByOwner(repoPoolKey, sessionID)
		require.True(t, hasRepoLive, "repo ScopeSession upstream must be registered initially")

		// Add a global ScopeSession server with the exact same name "docs" so it shadows the repo server.
		cfg.Servers["docs"] = bridgeMockServerConfig(config.ScopeSession, "--tag", "global-docs")
		writeTestConfig(t, runtimeDir, cfg)
		rec := invokeReloadDirect(t, d)
		require.Equal(t, http.StatusOK, rec.code)

		// Acquire a live global ScopeSession upstream under the same sessionID to confirm it is NOT evicted.
		globalView := globalOnlyView(d.configSnapshot())
		globalU, err := d.acquireUpstream(ctx, globalView, sessionID, "", "docs", cfg.Servers["docs"])
		require.NoError(t, err)
		require.True(t, globalU.Healthy())

		// Re-seed the repo live key so we specifically observe passthroughListSources evicting ONLY the repo key.
		d.subHub.recordLiveUpstream(repoPoolKey, sessionID, "docs", loaded.Path, cfg.Servers["docs"], globalU)

		resList, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		assert.Empty(t, resList.Resources, "shadowed invalid repo handle must be pruned from passthrough list")

		_, repoStillPresent := d.subHub.liveUpstreamByOwner(repoPoolKey, sessionID)
		assert.False(t, repoStillPresent, "invalid repo handle must evict its repo poolKey")

		globalRef, globalStillPresent := d.subHub.liveUpstreamByOwner("docs", sessionID)
		assert.True(t, globalStillPresent, "invalid repo handle must NOT evict live global server of same name")
		assert.Same(t, globalU, globalRef.upstream)
	})

	t.Run("valid passthrough handle reconnects after upstream crash and propagates context cancellation", func(t *testing.T) {
		t.Parallel()

		tmpDir := shortTempDir(t)
		startCounter := filepath.Join(tmpDir, "pt-reconnect-starts.log")

		cfg := config.Default()
		cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "pt-rec", "--start-counter", startCounter)
		d, _ := newDirectBridgeDaemon(t, cfg)

		cs := connectInMemoryBridgeSession(t, d, ModePassthrough, "pt-reconnect-sess", passthroughParams{}, "2025-11-25", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		firstList, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		require.Len(t, firstList.Resources, 1)
		require.Len(t, readCounterLines(startCounter), 1)

		// Kill the shared upstream (simulating crash / HTTP 404 session reset).
		require.NoError(t, d.pool.EvictShared(ctx, "alpha"))

		// Negative case: canceled context during reconnect returns ctx error instead of silent empty list.
		d.subHub.mu.Lock()
		sess := d.subHub.sessions["pt-reconnect-sess"]
		d.subHub.mu.Unlock()
		require.NotNil(t, sess)

		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		_, cancelErr := d.passthroughListSources(canceledCtx, d.resolveEffectiveView(""), sess)
		require.ErrorIs(t, cancelErr, context.Canceled)

		// Positive case: ListResources transparently reconnects the crashed handle and returns resources.
		recoveredList, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		require.Len(t, recoveredList.Resources, 1)
		assert.Equal(t, "mcp-hub://server/alpha/file:///README.md", recoveredList.Resources[0].URI)
		assert.Len(t, readCounterLines(startCounter), 2, "passthroughListSources must reconnect crashed upstream")
	})
}

func TestMCPBridgeMetaSubscribeFastRejectWithoutSpawning(t *testing.T) {
	t.Parallel()

	tmpDir := shortTempDir(t)
	startCounter := filepath.Join(tmpDir, "nosub-starts.log")

	cfg := config.Default()
	cfg.Servers["nosub"] = bridgeMockServerConfig(config.ScopeShared,
		"--tag", "nosub",
		"--no-subscribe",
		"--start-counter", startCounter,
	)
	d, _ := newDirectBridgeDaemon(t, cfg)

	cs := connectInMemoryBridgeSession(t, d, ModeMeta, "meta-nosub-fast", passthroughParams{}, "2025-11-25", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Cold-sync populates CapabilitiesKnown=true, ResourcesSubscribe=false and leaves zero running processes.
	resList, err := cs.ListResources(ctx, nil)
	require.NoError(t, err)
	require.Len(t, resList.Resources, 1)
	require.Empty(t, d.pool.Status())
	require.Len(t, readCounterLines(startCounter), 1)

	// Subscribe MUST fast-reject with -32602 without spawning an upstream.
	err = cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "mcp-hub://server/nosub/file:///README.md"})
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)
	assert.Contains(t, rpcErr.Message, "does not support resource subscriptions")
	assert.Empty(t, d.pool.Status(), "fast-reject subscribe must leave zero running upstreams")
	assert.Len(t, readCounterLines(startCounter), 1, "fast-reject subscribe must not spawn upstream")
}

func TestMCPBridgeResubscribeAfterUpstreamRespawn(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		mode string
	}{
		{name: "meta_shared_crash_and_read_respawn", mode: ModeMeta},
		{name: "passthrough_shared_crash_and_list_respawn", mode: ModePassthrough},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tmpDir := shortTempDir(t)
			startCounter := filepath.Join(tmpDir, "respawn-starts.log")
			subCounter := filepath.Join(tmpDir, "respawn-subs.log")

			cfg := config.Default()
			cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
				"--tag", "respawn-"+tc.mode,
				"--start-counter", startCounter,
				"--sub-counter", subCounter,
				"--legacy-only",
			)
			d, _ := newDirectBridgeDaemon(t, cfg)

			updates := make(chan string, 4)
			cs := connectInMemoryBridgeSession(t, d, tc.mode, "respawn-"+tc.mode, passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
				ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
					updates <- req.Params.URI
				},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			hubURI := "mcp-hub://server/alpha/file:///README.md"
			require.NoError(t, cs.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
			waitForCounterLines(t, subCounter, 1)
			require.Len(t, readCounterLines(startCounter), 1)

			// Crash the upstream process naturally (as on crash or HTTP 404 session reset).
			if tc.mode == ModeMeta {
				_, _ = cs.CallTool(ctx, &mcp.CallToolParams{
					Name:      metaToolCallRead,
					Arguments: map[string]any{"id": "alpha__crash_process"},
				})
			} else {
				_, _ = cs.CallTool(ctx, &mcp.CallToolParams{Name: "alpha__crash_process"})
			}
			require.Eventually(t, func() bool {
				return len(d.pool.Status()) == 0
			}, 5*time.Second, 20*time.Millisecond, "crashed upstream must be evicted from pool")

			// Trigger transparent respawn without re-calling Subscribe.
			if tc.mode == ModeMeta {
				readRes, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
				require.NoError(t, err)
				require.Len(t, readRes.Contents, 1)
			} else {
				listRes, err := cs.ListResources(ctx, nil)
				require.NoError(t, err)
				require.Len(t, listRes.Resources, 1)
			}

			// Active subscription must be re-established automatically on the replacement upstream.
			waitForCounterLines(t, startCounter, 2)
			waitForCounterLines(t, subCounter, 2)
			// The server counts a subscription before it holds it; the reply ends the wait.
			d.subHub.bgWG.Wait()

			if tc.mode == ModeMeta {
				_, err := cs.CallTool(ctx, &mcp.CallToolParams{
					Name:      metaToolCallRead,
					Arguments: map[string]any{"id": "alpha__trigger_update"},
				})
				require.NoError(t, err)
			} else {
				_, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "alpha__trigger_update"})
				require.NoError(t, err)
			}

			select {
			case got := <-updates:
				assert.Equal(t, hubURI, got)
			case <-time.After(3 * time.Second):
				t.Fatal("did not receive resource update after transparent upstream respawn")
			}
		})
	}
}

func TestMCPBridgeRepoReloadProfileOnlyEvictsSubscriptions(t *testing.T) {
	t.Parallel()

	repoDir := shortTempDir(t)
	unsubCounter := filepath.Join(repoDir, "repo-prof-unsub.log")
	repoSrv := bridgeMockServerConfig(config.ScopeShared,
		"--tag", "repo-prof",
		"--unsub-counter", unsubCounter,
		"--legacy-only",
	)
	repoSrv.Profiles = []string{"dev", "ops"}
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"docs": repoSrv})

	d, runtimeDir := newDirectBridgeDaemon(t, config.Default())
	trustStore := config.NewTrustStore(config.TrustedPath(runtimeDir))
	trustRepo := func() *config.RepoConfig {
		t.Helper()
		loaded, err := config.LoadRepoConfig(repoCfgPath)
		require.NoError(t, err)
		_, err = trustStore.Trust(loaded.Path, loaded.SHA256)
		require.NoError(t, err)
		return loaded
	}
	loaded := trustRepo()

	updatesDev := make(chan string, 4)
	updatesOps := make(chan string, 4)
	csDev := connectInMemoryBridgeSession(t, d, ModeMeta, "repo-prof-dev", passthroughParams{profile: "dev", cwd: repoDir}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			updatesDev <- req.Params.URI
		},
	})
	csOps := connectInMemoryBridgeSession(t, d, ModeMeta, "repo-prof-ops", passthroughParams{profile: "ops", cwd: repoDir}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			updatesOps <- req.Params.URI
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	hubURI := "mcp-hub://server/docs/file:///README.md"
	require.NoError(t, csDev.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
	require.NoError(t, csOps.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))

	// Change ONLY profiles in .mcp-hub.toml from ["dev", "ops"] to ["ops"], re-trust, and reload.
	repoSrv.Profiles = []string{"ops"}
	writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"docs": repoSrv})
	trustRepo()

	rec := invokeReloadDirect(t, d)
	require.Equal(t, http.StatusOK, rec.code)

	// Dev session must be immediately removed while Ops remains subscribed (no upstream Unsubscribe yet).
	subKey := upstreamSubKey{poolKey: TokenStoreKey(loaded.Path, "docs"), rawURI: "file:///README.md"}
	d.subHub.mu.Lock()
	entry := d.subHub.upstreamSubs[subKey]
	var hasDev, hasOps bool
	if entry != nil {
		_, hasDev = entry.sessions["repo-prof-dev"]
		_, hasOps = entry.sessions["repo-prof-ops"]
	}
	d.subHub.mu.Unlock()
	assert.False(t, hasDev, "ineligible dev session must be evicted immediately on repo profile-only reload")
	assert.True(t, hasOps, "eligible ops session must remain subscribed")
	assert.Empty(t, readCounterLines(unsubCounter), "upstream must stay subscribed while ops session remains")

	_, err := csOps.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "docs__trigger_update"},
	})
	require.NoError(t, err)
	select {
	case got := <-updatesOps:
		assert.Equal(t, hubURI, got)
	case <-time.After(3 * time.Second):
		t.Fatal("eligible ops session did not receive resource update")
	}
	select {
	case leaked := <-updatesDev:
		t.Fatalf("evicted dev session unexpectedly received update: %s", leaked)
	case <-time.After(100 * time.Millisecond):
	}

	// Change profiles again so NO subscribed session remains eligible -> upstream unsubscribes!
	repoSrv.Profiles = []string{"admin"}
	writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"docs": repoSrv})
	trustRepo()

	rec = invokeReloadDirect(t, d)
	require.Equal(t, http.StatusOK, rec.code)
	waitForCounterLines(t, unsubCounter, 1)
}

func TestMCPBridgeConcurrentResourceUpdatedFanout(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "fanout", "--legacy-only")
	d, _ := newDirectBridgeDaemon(t, cfg)

	blockSlow := make(chan struct{})
	slowEntered := make(chan struct{}, 1)
	fastUpdates := make(chan string, 4)

	csSlow := connectInMemoryBridgeSession(t, d, ModeMeta, "fanout-slow", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, _ *mcp.ResourceUpdatedNotificationRequest) {
			select {
			case slowEntered <- struct{}{}:
			default:
			}
			<-blockSlow
		},
	})
	csFast := connectInMemoryBridgeSession(t, d, ModeMeta, "fanout-fast", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			fastUpdates <- req.Params.URI
		},
	})
	var releaseSlowOnce sync.Once
	releaseSlow := func() {
		releaseSlowOnce.Do(func() {
			close(blockSlow)
		})
	}
	t.Cleanup(releaseSlow)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	hubURI := "mcp-hub://server/alpha/file:///README.md"
	require.NoError(t, csSlow.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
	require.NoError(t, csFast.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))

	_, err := csFast.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "alpha__trigger_update"},
	})
	require.NoError(t, err)

	// Fast sibling receives update promptly even while slow client handler is blocked.
	select {
	case got := <-fastUpdates:
		assert.Equal(t, hubURI, got)
	case <-time.After(3 * time.Second):
		t.Fatal("healthy sibling subscriber stalled behind slow client")
	}
	select {
	case <-slowEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("slow client handler was never invoked")
	}
	releaseSlow()

	// Verify saturated semaphore drops cleanly without blocking.
	for range cap(d.subHub.notifySem) {
		d.subHub.notifySem <- struct{}{}
	}
	d.subHub.dispatchResourceUpdated(sessionNotifyTarget{
		sessionID:  "fanout-fast",
		serverName: "alpha",
	}, hubURI)
	for range cap(d.subHub.notifySem) {
		<-d.subHub.notifySem
	}
}

func TestMCPBridgeRecordLiveUpstreamNoRedundantResubscribe(t *testing.T) {
	t.Parallel()

	tmpDir := shortTempDir(t)
	startCounter := filepath.Join(tmpDir, "f1-starts.log")
	subCounter := filepath.Join(tmpDir, "f1-subs.log")
	failSubMarker := filepath.Join(tmpDir, "fail-sub.marker")

	cfg := config.Default()
	cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
		"--tag", "f1",
		"--start-counter", startCounter,
		"--sub-counter", subCounter,
		"--fail-sub-file", failSubMarker,
		"--legacy-only",
	)
	d, _ := newDirectBridgeDaemon(t, cfg)

	updates := make(chan string, 4)
	cs := connectInMemoryBridgeSession(t, d, ModeMeta, "f1-sess", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			updates <- req.Params.URI
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	hubURI := "mcp-hub://server/alpha/file:///README.md"
	require.NoError(t, cs.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
	waitForCounterLines(t, subCounter, 1)

	// Crash upstream and force respawned instance to permanently reject Subscribe.
	_, _ = cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "alpha__crash_process"},
	})
	require.Eventually(t, func() bool {
		return len(d.pool.Status()) == 0
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, os.WriteFile(failSubMarker, []byte("fail"), 0o600))

	// First request spawns u2 -> recordLiveUpstream attempts resubscribe ONCE (fails).
	_, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
	require.NoError(t, err)
	waitForCounterLines(t, startCounter, 2)
	waitForCounterLines(t, subCounter, 2)
	d.subHub.bgWG.Wait()

	// Negative case: repeated acquires of the SAME upstream pointer u2 must NOT retry Subscribe.
	for range 4 {
		_, err = cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
		require.NoError(t, err)
	}
	d.subHub.bgWG.Wait()
	assert.Equal(t, []string{
		"file:///README.md",
		"FAIL:file:///README.md",
	}, readCounterLines(subCounter), "repeated recordLiveUpstream on same pointer must not retry failed resubscribe")

	// Positive case: crashing again and allowing Subscribe spawns u3 (new pointer) and resubscribes cleanly.
	require.NoError(t, os.Remove(failSubMarker))
	_, _ = cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "alpha__crash_process"},
	})
	require.Eventually(t, func() bool {
		return len(d.pool.Status()) == 0
	}, 5*time.Second, 20*time.Millisecond)

	_, err = cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: hubURI})
	require.NoError(t, err)
	waitForCounterLines(t, startCounter, 3)
	waitForCounterLines(t, subCounter, 3)
	d.subHub.bgWG.Wait() // as above: the update is lost until the subscribe returns

	_, err = cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "alpha__trigger_update"},
	})
	require.NoError(t, err)
	select {
	case got := <-updates:
		assert.Equal(t, hubURI, got)
	case <-time.After(3 * time.Second):
		t.Fatal("did not receive update after fresh replacement upstream resubscribed")
	}
}

func TestMCPBridgeUpstreamSubscriptionEndedResetsState(t *testing.T) {
	t.Parallel()

	tmpDir := shortTempDir(t)
	subCounter := filepath.Join(tmpDir, "f2-subs.log")
	unsubCounter := filepath.Join(tmpDir, "f2-unsubs.log")

	cfg := config.Default()
	cfg.Servers["modern"] = bridgeMockServerConfig(config.ScopeShared,
		"--tag", "f2-modern",
		"--sub-counter", subCounter,
		"--unsub-counter", unsubCounter,
	)
	d, _ := newDirectBridgeDaemon(t, cfg)

	updates1 := make(chan string, 4)
	updates2 := make(chan string, 4)
	cs1 := connectInMemoryBridgeSession(t, d, ModeMeta, "f2-sess-1", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			updates1 <- req.Params.URI
		},
	})
	cs2 := connectInMemoryBridgeSession(t, d, ModeMeta, "f2-sess-2", passthroughParams{}, "2025-11-25", &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			updates2 <- req.Params.URI
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	hubURI := "mcp-hub://server/modern/file:///README.md"
	subKey := upstreamSubKey{poolKey: "modern", rawURI: "file:///README.md"}

	require.NoError(t, cs1.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
	waitForCounterLines(t, subCounter, 1)

	// Have the 2026-07-28 upstream terminate the subscriptions/listen stream unexpectedly.
	_, err := cs1.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "modern__drop_subscriptions"},
	})
	require.NoError(t, err)

	// OnResourceSubscriptionEnded must clear entry.subscribed while preserving entry.sessions.
	require.Eventually(t, func() bool {
		d.subHub.mu.Lock()
		defer d.subHub.mu.Unlock()
		entry := d.subHub.upstreamSubs[subKey]
		return entry != nil && !entry.subscribed && entry.upstream == nil && entry.sessions["f2-sess-1"] == 1
	}, 3*time.Second, 20*time.Millisecond)

	// Subsequent Subscribe MUST NOT short-circuit on stale subscribed==true; it re-subscribes upstream.
	require.NoError(t, cs2.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))
	waitForCounterLines(t, subCounter, 2)

	_, err = cs2.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "modern__trigger_update"},
	})
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		ch   <-chan string
	}{
		{name: "sess1", ch: updates1},
		{name: "sess2", ch: updates2},
	} {
		select {
		case got := <-tc.ch:
			assert.Equal(t, hubURI, got, "%s did not receive re-established update", tc.name)
		case <-time.After(3 * time.Second):
			t.Fatalf("%s timed out waiting for update after re-subscribe", tc.name)
		}
	}

	// Negative case: onUpstreamResourceSubscriptionEnded is a no-op while entry.inFlight != nil.
	inFlightCh := make(chan struct{})
	d.subHub.mu.Lock()
	entry := d.subHub.upstreamSubs[subKey]
	require.NotNil(t, entry)
	entry.inFlight = inFlightCh
	d.subHub.mu.Unlock()

	d.subHub.onUpstreamResourceSubscriptionEnded("modern", "", "file:///README.md")
	d.subHub.mu.Lock()
	assert.True(t, entry.subscribed, "callback must not clear subscribed while inFlight is active")
	entry.inFlight = nil
	d.subHub.mu.Unlock()
	close(inFlightCh)

	// Ended subscription followed by last session departure cleans up without redundant wire Unsubscribe.
	unsubBefore := len(readCounterLines(unsubCounter))
	d.subHub.onUpstreamResourceSubscriptionEnded("modern", "", "file:///README.md")
	require.NoError(t, cs1.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: hubURI}))
	require.NoError(t, cs2.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: hubURI}))
	d.subHub.mu.Lock()
	assert.Empty(t, d.subHub.upstreamSubs)
	d.subHub.mu.Unlock()
	assert.Len(t, readCounterLines(unsubCounter), unsubBefore, "already-ended subscription must not emit redundant Unsubscribe")
}

func TestMCPBridgeRepoProfileReloadListChangedPreservesProfiles(t *testing.T) {
	t.Parallel()

	repoDir := shortTempDir(t)
	repoSrv := bridgeMockServerConfig(config.ScopeShared, "--tag", "f3-repo", "--legacy-only")
	repoSrv.Profiles = []string{"dev", "ops"}
	repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"docs": repoSrv})

	globalSrv := bridgeMockServerConfig(config.ScopeShared, "--tag", "f3-global", "--legacy-only")
	globalSrv.Profiles = []string{"dev", "ops"}
	cfg := config.Default()
	cfg.Servers["glob"] = globalSrv

	d, runtimeDir := newDirectBridgeDaemon(t, cfg)
	trustStore := config.NewTrustStore(config.TrustedPath(runtimeDir))
	trustRepo := func() *config.RepoConfig {
		t.Helper()
		loaded, err := config.LoadRepoConfig(repoCfgPath)
		require.NoError(t, err)
		_, err = trustStore.Trust(loaded.Path, loaded.SHA256)
		require.NoError(t, err)
		return loaded
	}
	loaded := trustRepo()
	repoPoolKey := TokenStoreKey(loaded.Path, "docs")

	resChanged := make(chan struct{}, 4)
	cs := connectInMemoryBridgeSession(t, d, ModeMeta, "f3-ops", passthroughParams{profile: "ops", cwd: repoDir}, "2025-11-25", &mcp.ClientOptions{
		ResourceListChangedHandler: func(_ context.Context, _ *mcp.ResourceListChangedRequest) {
			resChanged <- struct{}{}
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Warm both shared upstreams so trackedRepo and liveUpstreams hold initial ["dev", "ops"].
	_, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/docs/file:///README.md"})
	require.NoError(t, err)
	_, err = cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/glob/file:///README.md"})
	require.NoError(t, err)

	// Profile-only reload on BOTH repo and global servers: ["dev", "ops"] -> ["ops"].
	repoSrv.Profiles = []string{"ops"}
	writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"docs": repoSrv})
	trustRepo()

	globalSrv.Profiles = []string{"ops"}
	cfg.Servers["glob"] = globalSrv
	writeTestConfig(t, runtimeDir, cfg)

	rec := invokeReloadDirect(t, d)
	require.Equal(t, http.StatusOK, rec.code)

	repoRef, hasRepoRef := d.subHub.liveUpstreamByOwner(repoPoolKey, "")
	require.True(t, hasRepoRef)
	assert.Equal(t, []string{"ops"}, repoRef.srvCfg.Profiles, "repo liveUpstreamRef profiles must update on reload")

	globRef, hasGlobRef := d.subHub.liveUpstreamByOwner("glob", "")
	require.True(t, hasGlobRef)
	assert.Equal(t, []string{"ops"}, globRef.srvCfg.Profiles, "global liveUpstreamRef profiles must update on reload")

	// Emit list_changed on shared repo upstream -> commitRefSnapshotToCatalog must NOT clobber profiles!
	_, err = cs.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"id":   "docs__add_dynamic_resource",
			"args": map[string]any{"uri": "file:///after-profile-reload.txt"},
		},
	})
	require.NoError(t, err)

	select {
	case <-resChanged:
	case <-time.After(3 * time.Second):
		t.Fatal("did not receive resources/list_changed from shared repo server")
	}

	require.Eventually(t, func() bool {
		d.catMu.RLock()
		defer d.catMu.RUnlock()
		rc := d.repoCats[loaded.Path]
		if rc == nil {
			return false
		}
		for _, r := range rc.Servers["docs"].Resources {
			if r != nil && r.URI == "file:///after-profile-reload.txt" {
				return true
			}
		}
		return false
	}, 3*time.Second, 20*time.Millisecond)

	d.repoMu.Lock()
	tracked := d.trackedRepo[repoPoolKey]
	d.repoMu.Unlock()
	assert.Equal(t, []string{"ops"}, tracked.srvCfg.Profiles, "list_changed commit must not clobber trackedRepo profiles")

	// Negative case: untrusting the repo makes commitRefSnapshotToCatalog skip committing completely.
	removed, err := trustStore.Untrust(loaded.Path)
	require.NoError(t, err)
	require.True(t, removed)
	d.deleteRepoCatalog(loaded.Path)

	d.subHub.commitRefSnapshotToCatalog(repoRef)
	d.catMu.RLock()
	_, resurrected := d.repoCats[loaded.Path]
	d.catMu.RUnlock()
	assert.False(t, resurrected, "commitRefSnapshotToCatalog must skip untrusted repo servers")

	// Negative case: removing a global server makes commitRefSnapshotToCatalog skip committing.
	delete(cfg.Servers, "glob")
	writeTestConfig(t, runtimeDir, cfg)
	rec = invokeReloadDirect(t, d)
	require.Equal(t, http.StatusOK, rec.code)
	d.subHub.commitRefSnapshotToCatalog(globRef)
	assert.NotContains(t, d.catalogSnapshot().Servers, "glob", "commitRefSnapshotToCatalog must skip removed global servers")
}

func TestMCPBridgePassthroughListReloadsScopeSessionSpec(t *testing.T) {
	t.Parallel()

	t.Run("global ScopeSession spec reload rolls over on ListResources and ListPrompts without prior tool call", func(t *testing.T) {
		t.Parallel()

		tmpDir := shortTempDir(t)
		startCounter := filepath.Join(tmpDir, "f4-global-starts.log")

		cfg := config.Default()
		cfg.Servers["sess"] = bridgeMockServerConfig(config.ScopeSession,
			"--tag", "v1",
			"--start-counter", startCounter,
			"--legacy-only",
		)
		d, runtimeDir := newDirectBridgeDaemon(t, cfg)

		cs := connectInMemoryBridgeSession(t, d, ModePassthrough, "f4-global-sess", passthroughParams{}, "2025-11-25", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Initial list sees v1 and leaves start count at 1.
		res1, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		require.Len(t, res1.Resources, 1)
		require.Len(t, readCounterLines(startCounter), 1)

		// Unchanged spec must hit fast path with ZERO reconnects.
		_, err = cs.ListResources(ctx, nil)
		require.NoError(t, err)
		assert.Len(t, readCounterLines(startCounter), 1, "unchanged ScopeSession spec must not reconnect")

		// Reload ScopeSession server to v2 with an extra resource; old v1 process stays Healthy().
		cfg.Servers["sess"] = bridgeMockServerConfig(config.ScopeSession,
			"--tag", "v2",
			"--extra-count", "1",
			"--start-counter", startCounter,
			"--legacy-only",
		)
		writeTestConfig(t, runtimeDir, cfg)
		rec := invokeReloadDirect(t, d)
		require.Equal(t, http.StatusOK, rec.code)

		// ListResources immediately picks up v2 without needing any prior tool/read call.
		res2, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		var uris []string
		for _, r := range res2.Resources {
			uris = append(uris, r.URI)
		}
		assert.Contains(t, uris, "mcp-hub://server/sess/file:///doc-01.txt")
		assert.Len(t, readCounterLines(startCounter), 2)

		// Reload again to v3 -> ListPrompts immediately picks up v3 without prior tool/read call.
		cfg.Servers["sess"] = bridgeMockServerConfig(config.ScopeSession,
			"--tag", "v3",
			"--extra-count", "2",
			"--start-counter", startCounter,
			"--legacy-only",
		)
		writeTestConfig(t, runtimeDir, cfg)
		rec = invokeReloadDirect(t, d)
		require.Equal(t, http.StatusOK, rec.code)

		prompts3, err := cs.ListPrompts(ctx, nil)
		require.NoError(t, err)
		var promptNames []string
		for _, p := range prompts3.Prompts {
			promptNames = append(promptNames, p.Name)
		}
		assert.Contains(t, promptNames, "sess__prompt_02")
		assert.Len(t, readCounterLines(startCounter), 3)
	})

	t.Run("re-trusted ScopeSession repo edit rolls over on ListResources immediately", func(t *testing.T) {
		t.Parallel()

		repoDir := shortTempDir(t)
		startCounter := filepath.Join(repoDir, "f4-repo-starts.log")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"docs": bridgeMockServerConfig(config.ScopeSession,
				"--tag", "repo-v1",
				"--start-counter", startCounter,
				"--legacy-only",
			),
		})

		d, runtimeDir := newDirectBridgeDaemon(t, config.Default())
		trustStore := config.NewTrustStore(config.TrustedPath(runtimeDir))
		trustRepo := func() {
			t.Helper()
			loaded, err := config.LoadRepoConfig(repoCfgPath)
			require.NoError(t, err)
			_, err = trustStore.Trust(loaded.Path, loaded.SHA256)
			require.NoError(t, err)
		}
		trustRepo()

		cs := connectInMemoryBridgeSession(t, d, ModePassthrough, "f4-repo-sess", passthroughParams{cwd: repoDir}, "2025-11-25", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		res1, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		require.Len(t, res1.Resources, 1)
		require.Len(t, readCounterLines(startCounter), 1)

		// Edit repo ScopeSession spec and re-trust WITHOUT reloading or calling any tool.
		writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"docs": bridgeMockServerConfig(config.ScopeSession,
				"--tag", "repo-v2",
				"--extra-count", "1",
				"--start-counter", startCounter,
				"--legacy-only",
			),
		})
		trustRepo()

		res2, err := cs.ListResources(ctx, nil)
		require.NoError(t, err)
		var uris []string
		for _, r := range res2.Resources {
			uris = append(uris, r.URI)
		}
		assert.Contains(t, uris, "mcp-hub://server/docs/file:///doc-01.txt")
		assert.Len(t, readCounterLines(startCounter), 2)
	})
}

func TestMCPBridgeLegacyInitializeProposingModernVersion(t *testing.T) {
	t.Parallel()

	tmpDir := shortTempDir(t)
	subCounter := filepath.Join(tmpDir, "m6a03-sub.log")
	unsubCounter := filepath.Join(tmpDir, "m6a03-unsub.log")

	cfg := config.Default()
	cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared,
		"--tag", "m6a03",
		"--sub-counter", subCounter,
		"--unsub-counter", unsubCounter,
		"--legacy-only",
	)
	d, _ := newDirectBridgeDaemon(t, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sessionID := "legacy-propose-modern"
	srv := d.buildMetaMCPServer(sessionID, passthroughParams{}, nil)
	ct, st := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(ctx, st, nil)
	require.NoError(t, err)

	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		_ = ss.Wait()
		d.releaseSessionUpstreams(sessionID)
	}()

	conn, err := ct.Connect(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		select {
		case <-waitDone:
		case <-time.After(5 * time.Second):
		}
	})

	callRaw := func(idVal int64, method string, params any) *jsonrpc.Response {
		t.Helper()
		id, makeErr := jsonrpc.MakeID(float64(idVal))
		require.NoError(t, makeErr)
		rawParams, marshalErr := json.Marshal(params)
		require.NoError(t, marshalErr)
		require.NoError(t, conn.Write(ctx, &jsonrpc.Request{
			ID:     id,
			Method: method,
			Params: rawParams,
		}))
		for {
			msg, readErr := conn.Read(ctx)
			require.NoError(t, readErr)
			if resp, ok := msg.(*jsonrpc.Response); ok && resp.ID == id {
				return resp
			}
		}
	}

	// Propose "2026-07-28" on legacy initialize -> server negotiates down to "2025-11-25"
	// while ss.InitializeParams().ProtocolVersion stays "2026-07-28".
	initResp := callRaw(1, "initialize", map[string]any{
		"protocolVersion": "2026-07-28",
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "legacy-modern-proposal", "version": "1.0"},
	})
	require.NoError(t, initResp.Error)
	var initResult mcp.InitializeResult
	require.NoError(t, json.Unmarshal(initResp.Result, &initResult))
	require.Equal(t, "2025-11-25", initResult.ProtocolVersion)
	require.Equal(t, "2026-07-28", ss.InitializeParams().ProtocolVersion)

	require.NoError(t, conn.Write(ctx, &jsonrpc.Request{
		Method: "notifications/initialized",
		Params: json.RawMessage(`{}`),
	}))

	hubURI := "mcp-hub://server/alpha/file:///README.md"
	sub1 := callRaw(2, "resources/subscribe", map[string]any{"uri": hubURI})
	require.NoError(t, sub1.Error)
	sub2 := callRaw(3, "resources/subscribe", map[string]any{"uri": hubURI})
	require.NoError(t, sub2.Error)
	assert.Len(t, readCounterLines(subCounter), 1)

	// Legacy semantics are idempotent: a single unsubscribe must release the upstream immediately.
	unsub := callRaw(4, "resources/unsubscribe", map[string]any{"uri": hubURI})
	require.NoError(t, unsub.Error)
	waitForCounterLines(t, unsubCounter, 1)

	d.subHub.mu.Lock()
	assert.Empty(t, d.subHub.upstreamSubs)
	d.subHub.mu.Unlock()
}

func TestMCPBridgeSanitizeRPCErrorOrderingAndDataRedaction(t *testing.T) {
	t.Parallel()

	srvCfg := config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       "https://user:secret@example.test/mcp?a=1&token=abc",
		Auth:      config.AuthBearer,
		AuthEnv:   "API_TOKEN",
	}
	poolKey := "repo:0123456789abcdef:docs"

	cases := []struct {
		name     string
		err      error
		wantCode int64
		check    func(t *testing.T, wireErr *jsonrpc.Error)
	}{
		{
			name: "ErrSessionReset wrapping jsonrpc.Error preserves session reset retry guidance",
			err: fmt.Errorf("%w: %w", pool.ErrSessionReset, &jsonrpc.Error{
				Code:    -32000,
				Message: "HTTP 404 session not found for " + poolKey + " at https://user:secret@example.test/mcp?a=1&token=abc",
			}),
			wantCode: jsonrpc.CodeInternalError,
			check: func(t *testing.T, wireErr *jsonrpc.Error) {
				t.Helper()
				assert.Contains(t, wireErr.Message, "expired and was reset")
				assert.Contains(t, wireErr.Message, "retry the call to reconnect")
				assert.NotContains(t, wireErr.Message, "secret")
				assert.NotContains(t, wireErr.Message, "token=abc")
				assert.NotContains(t, wireErr.Message, poolKey)
				assert.Nil(t, wireErr.Data)
			},
		},
		{
			name: "ErrAuthRequired wrapping jsonrpc.Error returns actionable auth guidance",
			err: fmt.Errorf("%w: %w", auth.ErrAuthRequired, &jsonrpc.Error{
				Code:    -32001,
				Message: "unauthorized at https://user:secret@example.test/mcp?a=1&token=abc",
			}),
			wantCode: jsonrpc.CodeInvalidRequest,
			check: func(t *testing.T, wireErr *jsonrpc.Error) {
				t.Helper()
				assert.Contains(t, wireErr.Message, "API_TOKEN")
				assert.NotContains(t, wireErr.Message, "secret")
				assert.Nil(t, wireErr.Data)
			},
		},
		{
			name: "structured jsonrpc.Error Data redacts credential URLs and repo poolKey while staying valid JSON",
			err: &jsonrpc.Error{
				Code:    -32002,
				Message: "failed at https://user:secret@example.test/mcp?a=1&token=abc",
				Data: json.RawMessage(
					`{"url":"https://user:secret@example.test/mcp?a=1\u0026token=abc",` +
						`"nested":["https://user:secret@example.test/mcp?a=1&token=abc",` +
						`"repo:0123456789abcdef:docs"],"status":502}`,
				),
			},
			wantCode: -32002,
			check: func(t *testing.T, wireErr *jsonrpc.Error) {
				t.Helper()
				assert.NotContains(t, wireErr.Message, "secret")
				require.NotEmpty(t, wireErr.Data)
				assert.True(t, json.Valid(wireErr.Data), "redacted Data must remain valid JSON")
				dataStr := string(wireErr.Data)
				assert.NotContains(t, dataStr, "secret")
				assert.NotContains(t, dataStr, "token=abc")
				assert.NotContains(t, dataStr, poolKey)
				assert.Contains(t, dataStr, "https://example.test/mcp")
				assert.Contains(t, dataStr, `"docs"`)
				assert.Contains(t, dataStr, `"status":502`)
			},
		},
		{
			name: "malformed non-JSON Data containing credential URL fails closed to nil",
			err: &jsonrpc.Error{
				Code:    -32003,
				Message: "upstream failure",
				Data:    json.RawMessage(`not-json https://user:secret@example.test/mcp?a=1&token=abc`),
			},
			wantCode: -32003,
			check: func(t *testing.T, wireErr *jsonrpc.Error) {
				t.Helper()
				assert.Nil(t, wireErr.Data)
			},
		},
		{
			name: "benign JSON Data without sensitive URL or poolKey is preserved unchanged",
			err: &jsonrpc.Error{
				Code:    -32004,
				Message: "rate limited",
				Data:    json.RawMessage(`{"retry_after":30}`),
			},
			wantCode: -32004,
			check: func(t *testing.T, wireErr *jsonrpc.Error) {
				t.Helper()
				assert.JSONEq(t, `{"retry_after":30}`, string(wireErr.Data))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := sanitizeBridgeRPCError(tc.err, poolKey, "docs", srvCfg)
			var wireErr *jsonrpc.Error
			require.ErrorAs(t, got, &wireErr)
			assert.Equal(t, tc.wantCode, wireErr.Code)
			tc.check(t, wireErr)
		})
	}
}

func TestMCPBridgePromptValidationAndMetaCompleteFastReject(t *testing.T) {
	t.Parallel()

	t.Run("collectSessionPrompts filters control chars and leading or trailing whitespace", func(t *testing.T) {
		t.Parallel()

		cfg := config.Default()
		cfg.Servers["alpha"] = bridgeMockServerConfig(config.ScopeShared, "--tag", "f8-prompts", "--bad-prompts", "--legacy-only")
		d, _ := newDirectBridgeDaemon(t, cfg)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		for _, mode := range []string{ModeMeta, ModePassthrough} {
			cs := connectInMemoryBridgeSession(t, d, mode, "f8-prompts-"+mode, passthroughParams{}, "2025-11-25", nil)
			listRes, err := cs.ListPrompts(ctx, nil)
			require.NoError(t, err)
			require.Len(t, listRes.Prompts, 1, "mode %s must filter malformed prompt names", mode)
			assert.Equal(t, "alpha__review", listRes.Prompts[0].Name)
			_, _, resolveErr := catalog.ResolvePromptID(listRes.Prompts[0].Name)
			assert.NoError(t, resolveErr)
		}
	})

	t.Run("ModeMeta Complete fast-rejects CapabilitiesKnown without Completions with zero spawns", func(t *testing.T) {
		t.Parallel()

		tmpDir := shortTempDir(t)
		startCounter := filepath.Join(tmpDir, "f8-nocomp-starts.log")
		srvCfg := bridgeMockServerConfig(config.ScopeShared,
			"--tag", "nocomp",
			"--no-completions",
			"--start-counter", startCounter,
		)

		cfg := config.Default()
		cfg.Servers["nocomp"] = srvCfg

		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		// Pre-seed catalog.json with CapabilitiesKnown=true and Completions=false so startCounter stays 0.
		seeded := catalog.NewCatalog()
		seeded.Servers["nocomp"] = catalog.ServerEntry{
			Name:              "nocomp",
			StaticConfigHash:  catalog.StaticConfigHash(srvCfg),
			SyncedAt:          time.Now().UTC(),
			CapabilitiesKnown: true,
			Capabilities: catalog.ServerCapabilitiesSummary{
				Tools:       true,
				Resources:   true,
				Prompts:     true,
				Completions: false,
			},
			Prompts: []*mcp.Prompt{{Name: "review"}},
		}
		require.NoError(t, catalog.Save(config.CatalogPath(cacheDir), seeded))

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   cacheDir,
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  config.TrustedPath(runtimeDir),
			Version:    "1.0.0",
		})

		cs := connectInMemoryBridgeSession(t, d, ModeMeta, "f8-nocomp-meta", passthroughParams{}, "2025-11-25", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		for _, ref := range []*mcp.CompleteReference{
			{Type: "ref/prompt", Name: "nocomp__review"},
			{Type: "ref/resource", URI: "mcp-hub://server/nocomp/repo://items/{id}"},
		} {
			res, err := cs.Complete(ctx, &mcp.CompleteParams{
				Ref:      ref,
				Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "x"},
			})
			require.NoError(t, err)
			assert.NotNil(t, res.Completion.Values)
			assert.Empty(t, res.Completion.Values)
		}
		assert.Empty(t, readCounterLines(startCounter), "fast-reject Complete must spawn ZERO upstream processes")
		assert.Empty(t, d.pool.Status(), "fast-reject Complete must leave pool empty")
	})

	t.Run("updateServerCatalogTools preserves cached primitives inside catUpdateMu for repo servers", func(t *testing.T) {
		t.Parallel()

		repoDir := shortTempDir(t)
		repoSrv := bridgeMockServerConfig(config.ScopeSession, "--tag", "f5-repo")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{"docs": repoSrv})

		d, runtimeDir := newDirectBridgeDaemon(t, config.Default())
		trustStore := config.NewTrustStore(config.TrustedPath(runtimeDir))
		loaded, err := config.LoadRepoConfig(repoCfgPath)
		require.NoError(t, err)
		_, err = trustStore.Trust(loaded.Path, loaded.SHA256)
		require.NoError(t, err)

		view := d.resolveEffectiveView(repoDir)
		snap := catalog.ServerSnapshot{
			Capabilities: catalog.ServerCapabilitiesSummary{Tools: true, Resources: true, Prompts: true},
			Tools:        []*mcp.Tool{{Name: "t1", InputSchema: map[string]any{"type": "object"}}},
			Resources:    []*mcp.Resource{{URI: "file:///repo-keep.txt", Name: "keep"}},
			Prompts:      []*mcp.Prompt{{Name: "repo_prompt"}},
		}
		d.commitServerCatalogEntry(view, "docs", catalog.BuildServerEntryFromSnapshot("docs", repoSrv, snap, time.Now().UTC(), nil), "", false)

		updated := d.updateServerCatalogTools(view, "docs", repoSrv, []*mcp.Tool{
			{Name: "t2", InputSchema: map[string]any{"type": "object"}},
		})
		assert.True(t, updated.CapabilitiesKnown)
		assert.Len(t, updated.Resources, 1)
		assert.Len(t, updated.Prompts, 1)
		assert.Len(t, updated.Tools, 1)
		assert.Equal(t, "t2", updated.Tools[0].Name)
	})
}
