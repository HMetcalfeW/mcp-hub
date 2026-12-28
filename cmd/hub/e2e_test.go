package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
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
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/resultcache"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const (
	e2eMockFlag        = "--e2e-mock-mcp"
	e2eVersion         = "e2e-1.0.0"
	e2eLegacyProto     = "2025-11-25"
	e2eModernProto     = "2026-07-28"
	e2eAllowedEnvName  = "TEST_HUB_VAR"
	e2eUnlistedEnvName = "UNLISTED_SECRET"
)

func TestMain(m *testing.M) {
	if len(os.Args) >= 3 && os.Args[1] == e2eMockFlag {
		os.Exit(runE2EMockMCP(os.Args[2], os.Args[3:]))
	}
	if len(os.Args) == 2 && os.Args[1] == e2eReaperFlag {
		os.Exit(runReaper(os.Stdin))
	}
	stopReaper, err := startReaper()
	if err != nil {
		fmt.Fprintln(os.Stderr, "daemon reaper:", err)
		os.Exit(1)
	}
	code := testutil.RunWithThrowawayHome(m.Run)
	stopReaper()
	os.Exit(code)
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
	case "m5":
		return runM5MockServer(extra)
	case "m6a":
		return runM6AMockServer(extra)
	case "m6b":
		return runM6BMockServer(extra)
	case "slow-init":
		return runSlowInitMockServer(extra)
	case "ready-sleep":
		if err := os.WriteFile(extra[0], []byte("ready"), 0o600); err != nil {
			return 1
		}
		time.Sleep(30 * time.Second)
		return 0
	case "touch-marker":
		_ = os.WriteFile(extra[0], []byte("ran"), 0o600)
		return 1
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

func runM5MockServer(extra []string) int {
	tag := "m5"
	var counterFile string
	for i := 0; i < len(extra)-1; i++ {
		switch extra[i] {
		case "--tag":
			tag = extra[i+1]
		case "--counter-file":
			counterFile = extra[i+1]
		}
	}

	falseVal := false
	srv := mcp.NewServer(&mcp.Implementation{Name: "e2e-m5", Version: "1.0.0"}, nil)
	objSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"id": map[string]any{"type": "string"},
		},
	}

	srv.AddTool(&mcp.Tool{
		Name:        "read_status",
		Description: "Read current service status.",
		InputSchema: objSchema,
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			IdempotentHint:  true,
			DestructiveHint: &falseVal,
		},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(counterFile, tag+":read_status")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "status:" + tag}},
		}, nil
	})

	// Unannotated leading "get" verb without destructive words: candidate read_only_override when non-strict.
	srv.AddTool(&mcp.Tool{
		Name:        "get_summary",
		Description: "Get summary metadata.",
		InputSchema: objSchema,
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(counterFile, tag+":get_summary")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "summary:" + tag}},
		}, nil
	})

	// Unannotated without destructive verb: write when non-strict, destructive when strict_destructive = true.
	srv.AddTool(&mcp.Tool{
		Name:        "mutate_note",
		Description: "Update note metadata.",
		InputSchema: objSchema,
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(counterFile, tag+":mutate_note")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "mutated:" + tag}},
		}, nil
	})

	// Unannotated destructive verb: auto-escalated to destructive even when strict_destructive = false.
	srv.AddTool(&mcp.Tool{
		Name:        "delete_item",
		Description: "Delete target item permanently.",
		InputSchema: objSchema,
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendFileLine(counterFile, tag+":delete_item")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "deleted:" + tag}},
		}, nil
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

type m6aMockFlags struct {
	tag          string
	pidFile      string
	subCounter   string
	unsubCounter string
}

func parseM6AMockFlags(extra []string) m6aMockFlags {
	flags := m6aMockFlags{tag: "m6a"}
	for i := 0; i < len(extra)-1; i++ {
		switch extra[i] {
		case "--tag":
			flags.tag = extra[i+1]
		case "--pid-file":
			flags.pidFile = extra[i+1]
		case "--sub-counter":
			flags.subCounter = extra[i+1]
		case "--unsub-counter":
			flags.unsubCounter = extra[i+1]
		}
	}
	return flags
}

func runM6AMockServer(extra []string) int {
	flags := parseM6AMockFlags(extra)
	appendFileLine(flags.pidFile, strconv.Itoa(os.Getpid()))

	srv := newM6AMockServer(flags)
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func newM6AMockServer(flags m6aMockFlags) *mcp.Server {
	opts := &mcp.ServerOptions{
		Capabilities: &mcp.ServerCapabilities{
			Tools:       &mcp.ToolCapabilities{ListChanged: true},
			Resources:   &mcp.ResourceCapabilities{Subscribe: true, ListChanged: true},
			Prompts:     &mcp.PromptCapabilities{ListChanged: true},
			Completions: &mcp.CompletionCapabilities{},
		},
		SubscribeHandler: func(_ context.Context, req *mcp.SubscribeRequest) error {
			// On 2026-07-28, record after subscriptions/acknowledged is sent (below) so
			// s.resourceSubscriptions is guaranteed populated before tests trigger updates.
			if req.Session == nil || req.Session.InitializeParams() == nil ||
				req.Session.InitializeParams().ProtocolVersion < "2026-07-28" {
				appendFileLine(flags.subCounter, req.Params.URI)
			}
			return nil
		},
		UnsubscribeHandler: func(_ context.Context, req *mcp.UnsubscribeRequest) error {
			appendFileLine(flags.unsubCounter, req.Params.URI)
			return nil
		},
		CompletionHandler: func(_ context.Context, req *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
			if req.Params.Ref.Type == "ref/prompt" {
				return &mcp.CompleteResult{
					Completion: mcp.CompletionResultDetails{
						Values: []string{
							flags.tag + ":prompt:" + req.Params.Ref.Name + ":" +
								req.Params.Argument.Name + ":" + req.Params.Argument.Value,
						},
					},
				}, nil
			}
			return &mcp.CompleteResult{
				Completion: mcp.CompletionResultDetails{
					Values: []string{
						flags.tag + ":resource:" + req.Params.Ref.URI + ":" +
							req.Params.Argument.Name + ":" + req.Params.Argument.Value,
					},
				},
			}, nil
		},
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "e2e-m6a-" + flags.tag, Version: "1.0.0"}, opts)
	srv.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if err == nil && method == "notifications/subscriptions/acknowledged" {
				if ack, ok := req.GetParams().(*mcp.SubscriptionsAcknowledgedParams); ok && ack != nil {
					for _, uri := range ack.Notifications.ResourceSubscriptions {
						appendFileLine(flags.subCounter, uri)
					}
				}
			}
			return res, err
		}
	})

	registerM6AMockResources(srv, flags)
	registerM6AMockPrompts(srv, flags)
	registerM6AMockTools(srv, flags)
	return srv
}

func registerM6AMockResources(srv *mcp.Server, flags m6aMockFlags) {
	srv.AddResource(&mcp.Resource{
		URI:      "file:///README.md",
		Name:     "README",
		MIMEType: "text/markdown",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		if tok := req.Params.GetProgressToken(); tok != nil {
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: tok,
				Progress:      1,
				Total:         1,
				Message:       "read:" + flags.tag,
			})
		}
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     "readme:" + flags.tag,
				},
			},
		}, nil
	})

	srv.AddResource(&mcp.Resource{
		URI:      "file:///guide.md",
		Name:     "Guide",
		MIMEType: "text/markdown",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "text/markdown",
					Text:     "guide:" + flags.tag,
				},
			},
		}, nil
	})

	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "doc://items/{id}",
		Name:        "item-by-id",
		MIMEType:    "application/json",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "application/json",
					Text:     "item:" + flags.tag + ":" + req.Params.URI,
				},
			},
		}, nil
	})
}

func registerM6AMockPrompts(srv *mcp.Server, flags m6aMockFlags) {
	srv.AddPrompt(&mcp.Prompt{
		Name:        "summarize",
		Description: "Summarize document for " + flags.tag,
		Arguments: []*mcp.PromptArgument{
			{Name: "topic", Required: true},
		},
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		if tok := req.Params.GetProgressToken(); tok != nil {
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
				ProgressToken: tok,
				Progress:      1,
				Total:         1,
				Message:       "summarize:" + flags.tag,
			})
		}
		return &mcp.GetPromptResult{
			Description: "summary:" + flags.tag,
			Messages: []*mcp.PromptMessage{
				{
					Role:    "user",
					Content: &mcp.TextContent{Text: "summarize:" + flags.tag + ":" + req.Params.Arguments["topic"]},
				},
				{
					Role: "assistant",
					Content: &mcp.EmbeddedResource{
						Resource: &mcp.ResourceContents{
							URI:      "file:///README.md",
							MIMEType: "text/markdown",
							Text:     "embedded:" + flags.tag,
						},
					},
				},
			},
		}, nil
	})
}

func registerM6AMockTools(srv *mcp.Server, flags m6aMockFlags) {
	readAnn := &mcp.ToolAnnotations{
		ReadOnlyHint:    true,
		IdempotentHint:  true,
		DestructiveHint: new(false),
	}

	srv.AddTool(&mcp.Tool{
		Name:        "get_item_link",
		Description: "Returns a ResourceLink to doc://items/42 and an EmbeddedResource.",
		InputSchema: map[string]any{"type": "object"},
		Annotations: readAnn,
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{
				&mcp.TextContent{Text: "linked:" + flags.tag},
				&mcp.ResourceLink{
					URI:      "doc://items/42",
					Name:     "item-42",
					MIMEType: "application/json",
				},
				&mcp.EmbeddedResource{
					Resource: &mcp.ResourceContents{
						URI:      "file:///README.md",
						MIMEType: "text/markdown",
						Text:     "embedded-tool:" + flags.tag,
					},
				},
			},
			StructuredContent: map[string]any{
				"raw_uri": "doc://items/42",
				"tag":     flags.tag,
			},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "trigger_update",
		Description: "Triggers notifications/resources/updated on file:///README.md.",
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
		if len(req.Params.Arguments) > 0 {
			_ = json.Unmarshal(req.Params.Arguments, &args)
		}
		if args.URI == "" {
			args.URI = "file:///README.md"
		}
		if err := srv.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: args.URI}); err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "updated:" + flags.tag + ":" + args.URI}},
		}, nil
	})
}

type e2eHarness struct {
	hubBin     string
	runtimeDir string
	cfgPath    string
	cacheDir   string
	authDir    string
}

func runSlowInitMockServer(extra []string) int {
	var pidFile string
	for i := 0; i < len(extra)-1; i++ {
		if extra[i] == "--pid-file" {
			pidFile = extra[i+1]
		}
	}
	if pidFile != "" {
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600)
	}
	// Hold initialize open for 10s so F7 early-disconnect tests verify cancellation
	// triggers the real 3s TerminateDuration + -pgid kill well before startup completes.
	time.Sleep(10 * time.Second)
	return runEchoMockServer(nil)
}

func buildHubBinary(t *testing.T, version string) string {
	t.Helper()
	buildDir := shortTempDir(t, "mcphub-e2e-*")
	binPath := filepath.Join(buildDir, testutil.ExeName("hub"))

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
		// The daemon's log says why a server was missing from a session, and
		// goes away with the runtime folder.
		if t.Failed() {
			if log, err := os.ReadFile(config.LogPath(runtimeDir)); err == nil {
				t.Logf("daemon log:\n%s", log)
			}
		}
	})
	return &e2eHarness{
		hubBin:     hubBin,
		runtimeDir: runtimeDir,
		cfgPath:    filepath.Join(runtimeDir, "config.toml"),
		cacheDir:   filepath.Join(runtimeDir, "cache"),
		authDir:    filepath.Join(runtimeDir, "auth"),
	}
}

func stopDaemonInDir(t *testing.T, runtimeDir string) {
	t.Helper()
	pid := findDaemonPID(runtimeDir)
	if pid <= 0 {
		return
	}

	if !terminateDaemon(pid) {
		t.Errorf("daemon pid %d did not exit cleanly after SIGTERM", pid)
	}
}

// terminateDaemon stops pid, and reports whether SIGTERM was enough.
func terminateDaemon(pid int) bool {
	testutil.TerminatePID(pid)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if testutil.ProcessGone(pid) {
			return true
		}
		time.Sleep(25 * time.Millisecond)
	}

	testutil.KillProcess(pid)
	return false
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
	env := make([]string, 0, len(os.Environ())+4+len(extra))
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, config.EnvConfigPath+"=") ||
			strings.HasPrefix(entry, config.EnvRuntimeDir+"=") ||
			strings.HasPrefix(entry, config.EnvCacheDir+"=") ||
			strings.HasPrefix(entry, config.EnvAuthDir+"=") ||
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
		config.EnvAuthDir+"="+h.authDir,
	)
	env = append(env, extra...)
	return env
}

func (h *e2eHarness) runHub(t *testing.T, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	return h.runHubInDirWithEnv(t, "", nil, args...)
}

func (h *e2eHarness) runHubInDirWithEnv(t *testing.T, cwd string, extraEnv []string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, h.hubBin, args...)
	cmd.Dir = cwd
	cmd.Env = h.baseEnv(extraEnv...)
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
		return testutil.ProcessGone(pid)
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
		testutil.AssertMode(t, 0o700, dirInfo)

		sockPath := config.SocketPath(h.runtimeDir)
		sockInfo, err := os.Stat(sockPath)
		require.NoError(t, err)
		testutil.AssertMode(t, 0o600, sockInfo)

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

	t.Run("Milestone 3: Streamable HTTP upstream, sync, passthrough, meta, and post-session 404 reset", func(t *testing.T) {
		runE2EM3StreamableHTTP(t, hubBin)
	})

	t.Run("Milestone 3: legacy SSE fallback over HTTP in passthrough and meta modes", func(t *testing.T) {
		runE2EM3LegacySSE(t, hubBin)
	})

	t.Run("Milestone 3: Bearer auth auth_required and authenticated calls", func(t *testing.T) {
		runE2EM3BearerAuth(t, hubBin)
	})

	t.Run("Milestone 3: full OAuth 2.1 lifecycle (PRM, DCR, PKCE, login, refresh rotation, invalid_grant, logout)", func(t *testing.T) {
		runE2EM3OAuthLifecycle(t, hubBin)
	})

	t.Run("Milestone 3: progress and cancellation forwarding in passthrough and meta modes", func(t *testing.T) {
		runE2EM3ProgressAndCancel(t, hubBin)
	})

	t.Run("Milestone 3: repo-local .mcp-hub.toml trust lifecycle, isolation, tamper detection, and untrust", func(t *testing.T) {
		runE2EM3RepoTrustLifecycle(t, hubBin, mockBin)
	})

	t.Run("Milestone 3: F7 early client disconnect during slow upstream startup", func(t *testing.T) {
		runE2EM3F7EarlyDisconnect(t, hubBin, mockBin)
	})

	t.Run("Milestone 4: hub import, discover, schema, call, result slicing, and auth/policy exits", func(t *testing.T) {
		runE2EM4CLIToolsAndImport(t, hubBin, mockBin)
	})

	t.Run("Milestone 5: loopback Streamable HTTP /mcp, security hardening, destructive-verb & per-server strict_destructive, and teardown", func(t *testing.T) {
		runE2EM5LoopbackHTTP(t, hubBin, mockBin)
	})

	t.Run("Milestone 6A: resources, templates, subscriptions, prompts, completions, and isolation over hub stdio", func(t *testing.T) {
		runE2EM6AStdio(t, hubBin, mockBin)
	})

	t.Run("Milestone 6A: resources, templates, subscriptions, prompts, completions, and isolation over loopback HTTP", func(t *testing.T) {
		runE2EM6ALoopbackHTTP(t, hubBin, mockBin)
	})

	t.Run("Milestone 6B: roots, sampling, elicitation, logging, and security over hub stdio", func(t *testing.T) {
		runE2EM6BStdio(t, hubBin, mockBin)
	})

	t.Run("Milestone 6B: roots, sampling, elicitation, logging, and shared isolation over loopback HTTP", func(t *testing.T) {
		runE2EM6BLoopbackHTTP(t, hubBin, mockBin)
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
	testutil.AssertMode(t, 0o700, cacheDirInfo)
	catInfo, err := os.Stat(config.CatalogPath(h.cacheDir))
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, catInfo)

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
	var jqSlice resultcache.SliceResult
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
	var offSlice resultcache.SliceResult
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

func runE2EM3StreamableHTTP(t *testing.T, hubBin string) {
	t.Helper()
	httpSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthNone, Tag: "stream-e2e"})
	h := newE2EHarness(t, hubBin)

	stdout, stderr, code := h.runHub(t, "add", "http-srv", "--url", httpSrv.Endpoint())
	require.Equal(t, 0, code, "stderr: %s", stderr)
	assert.Equal(t, "added server http-srv (http, scope=shared, auth=none)\n", stdout)

	syncJSON, stderr, code := h.runHub(t, "sync", "http-srv", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	var syncRep catalog.SyncReport
	require.NoError(t, json.Unmarshal([]byte(syncJSON), &syncRep))
	assert.Equal(t, 0, syncRep.Failed)
	require.Len(t, syncRep.Servers, 1)
	assert.Equal(t, 3, syncRep.Servers[0].ToolCount)

	lsJSON, stderr, code := h.runHub(t, "ls", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	var lsResp daemon.ServersResponse
	require.NoError(t, json.Unmarshal([]byte(lsJSON), &lsResp))
	require.Len(t, lsResp.Servers, 1)
	assert.Equal(t, config.TransportHTTP, lsResp.Servers[0].Transport)
	assert.Equal(t, config.ScopeShared, lsResp.Servers[0].Scope)
	assert.Equal(t, config.AuthNone, lsResp.Servers[0].Auth)

	workDir := shortTempDir(t, "mcphub-m3-http-*")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Passthrough mode call succeeds, handles post-session HTTP 404 reset without retry,
	// and transparently reconnects on the SAME passthrough session (R2/S1).
	ptSess, closePT := h.connectMCP(t, workDir, nil, "--mode", "passthrough")
	ptRes, err := ptSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "http-srv__ping",
		Arguments: map[string]any{"msg": "from-pt"},
	})
	require.NoError(t, err)
	assert.False(t, ptRes.IsError)
	assert.Contains(t, extractE2EResultText(t, ptRes), "stream-e2e:1:")

	ptCallsBeforeReset := httpSrv.ToolCalls.Load()
	httpSrv.ResetNextCall.Store(true)
	ptResetRes, err := ptSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "http-srv__ping",
		Arguments: map[string]any{"msg": "trigger-404"},
	})
	require.NoError(t, err)
	assert.True(t, ptResetRes.IsError)
	assert.Contains(t, strings.ToLower(extractE2EResultText(t, ptResetRes)), "session")
	assert.Equal(t, ptCallsBeforeReset, httpSrv.ToolCalls.Load(), "passthrough post-session 404 must never retry CallTool")

	ptReconnRes, err := ptSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "http-srv__ping",
		Arguments: map[string]any{"msg": "after-404"},
	})
	require.NoError(t, err)
	assert.False(t, ptReconnRes.IsError)
	assert.Contains(t, extractE2EResultText(t, ptReconnRes), "stream-e2e:2:")
	closePT()

	// Meta mode call succeeds and handles post-session HTTP 404 reset without duplicate retry.
	metaSess, closeMeta := h.connectMCP(t, workDir, nil, "--mode", "meta")
	defer closeMeta()

	metaRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "http-srv__ping", "args": map[string]any{"msg": "from-meta"}},
	})
	require.NoError(t, err)
	assert.False(t, metaRes.IsError)
	assert.Contains(t, extractE2EResultText(t, metaRes), "stream-e2e:3:")

	callsBeforeReset := httpSrv.ToolCalls.Load()
	httpSrv.ResetNextCall.Store(true)
	resetRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "http-srv__ping"},
	})
	require.NoError(t, err)
	assert.True(t, resetRes.IsError)
	assert.Contains(t, strings.ToLower(extractE2EResultText(t, resetRes)), "session")
	assert.Equal(t, callsBeforeReset, httpSrv.ToolCalls.Load(), "post-session 404 must never retry CallTool")

	// Next call reconnects cleanly.
	afterResetRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "http-srv__ping"},
	})
	require.NoError(t, err)
	assert.False(t, afterResetRes.IsError)
	assert.Contains(t, extractE2EResultText(t, afterResetRes), "stream-e2e:4:")
}

func runE2EM3LegacySSE(t *testing.T, hubBin string) {
	t.Helper()
	sseSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthNone, SSEOnly: true, Tag: "sse-e2e"})
	h := newE2EHarness(t, hubBin)

	_, stderr, code := h.runHub(t, "add", "sse-srv", "--url", sseSrv.Endpoint())
	require.Equal(t, 0, code, "stderr: %s", stderr)

	syncJSON, stderr, code := h.runHub(t, "sync", "sse-srv", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	var syncRep catalog.SyncReport
	require.NoError(t, json.Unmarshal([]byte(syncJSON), &syncRep))
	assert.Equal(t, 0, syncRep.Failed)
	require.Len(t, syncRep.Servers, 1)
	assert.Equal(t, 3, syncRep.Servers[0].ToolCount)

	workDir := shortTempDir(t, "mcphub-m3-sse-*")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ptSess, closePT := h.connectMCP(t, workDir, nil, "--mode", "passthrough")
	ptRes, err := ptSess.CallTool(ctx, &mcp.CallToolParams{Name: "sse-srv__ping"})
	require.NoError(t, err)
	assert.False(t, ptRes.IsError)
	assert.Contains(t, extractE2EResultText(t, ptRes), "sse-e2e:1:")
	closePT()

	metaSess, closeMeta := h.connectMCP(t, workDir, nil, "--mode", "meta")
	defer closeMeta()
	metaRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "sse-srv__ping"},
	})
	require.NoError(t, err)
	assert.False(t, metaRes.IsError)
	assert.Contains(t, extractE2EResultText(t, metaRes), "sse-e2e:2:")
}

func runE2EM3BearerAuth(t *testing.T, hubBin string) {
	t.Helper()
	const envVar = "E2E_BEARER_TOKEN"
	const secretTok = "e2e-secret-bearer-token"

	bearerSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
		AuthMode:    config.AuthBearer,
		BearerToken: secretTok,
		Tag:         "bearer-e2e",
	})
	h := newE2EHarness(t, hubBin)

	_, stderr, code := h.runHub(t, "add", "bearer-srv", "--url", bearerSrv.Endpoint(), "--auth", "bearer", "--auth-env", envVar)
	require.Equal(t, 0, code, "stderr: %s", stderr)

	// Phase 1: Missing env var -> sync exits 1 with auth_required, ls reports auth_required, HTTP call returns 401.
	syncOut, _, code := h.runHub(t, "sync", "bearer-srv")
	assert.Equal(t, 1, code)
	assert.Contains(t, syncOut, catalog.SyncStatusAuthRequired)
	assert.Contains(t, syncOut, envVar)

	workDir := shortTempDir(t, "mcphub-m3-bearer-*")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	unauthSess, closeUnauth := h.connectMCP(t, workDir, nil, "--mode", "meta")
	assert.Contains(t, unauthSess.InitializeResult().Instructions, "bearer-srv[auth_required]")

	unauthRes, err := unauthSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "bearer-srv__ping"},
	})
	require.NoError(t, err)
	assert.True(t, unauthRes.IsError)
	assert.Contains(t, extractE2EResultText(t, unauthRes), envVar)

	_, httpErr := daemon.NewClient(config.SocketPath(h.runtimeDir)).CallTool(ctx, daemon.ToolCallRequest{
		ID: "bearer-srv__ping",
	})
	require.Error(t, httpErr)
	assert.Contains(t, httpErr.Error(), "status 401")
	closeUnauth()

	// Restart daemon with bearer env var set -> sync and calls succeed.
	stopDaemonInDir(t, h.runtimeDir)

	bearerEnv := []string{envVar + "=" + secretTok}
	syncJSON, stderr, code := h.runHubInDirWithEnv(t, "", bearerEnv, "sync", "bearer-srv", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	var syncRep catalog.SyncReport
	require.NoError(t, json.Unmarshal([]byte(syncJSON), &syncRep))
	assert.Equal(t, 0, syncRep.Failed)

	authSess, closeAuth := h.connectMCP(t, workDir, bearerEnv, "--mode", "passthrough")
	defer closeAuth()
	callRes, err := authSess.CallTool(ctx, &mcp.CallToolParams{Name: "bearer-srv__ping"})
	require.NoError(t, err)
	assert.False(t, callRes.IsError)
	assert.Contains(t, extractE2EResultText(t, callRes), "bearer-e2e:1:")
}

func (h *e2eHarness) runHubLoginNoBrowser(t *testing.T, server string, oauthSrv *testutil.MockOAuthMCPServer) (stdout, stderr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, h.hubBin, "login", server, "--no-browser")
	cmd.Env = h.baseEnv()
	var outBuf bytes.Buffer
	cmd.Stdout = &outBuf
	stderrPipe, err := cmd.StderrPipe()
	require.NoError(t, err)

	require.NoError(t, cmd.Start())
	stderrDone, visitErrCh := testutil.DriveNoBrowserAuthURL(t, stderrPipe, oauthSrv.Server.Client())

	waitErr := cmd.Wait()
	collectedStderr := <-stderrDone
	require.NoError(t, <-visitErrCh)
	require.NoError(t, waitErr, "hub login failed; stderr:\n%s", collectedStderr)
	return outBuf.String(), collectedStderr
}

func runE2EM3OAuthLifecycle(t *testing.T, hubBin string) {
	t.Helper()
	oauthSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{AuthMode: config.AuthOAuth, Tag: "oauth-e2e"})
	h := newE2EHarness(t, hubBin)

	_, stderr, code := h.runHub(t, "add", "oauth-srv", "--url", oauthSrv.Endpoint(), "--auth", "oauth")
	require.Equal(t, 0, code, "stderr: %s", stderr)

	// Step 1: Pre-login sync, ls, meta manifest, and HTTP 401.
	syncOut, _, code := h.runHub(t, "sync", "oauth-srv")
	assert.Equal(t, 1, code)
	assert.Contains(t, syncOut, catalog.SyncStatusAuthRequired)
	assert.Contains(t, syncOut, "run: hub login oauth-srv")

	workDir := shortTempDir(t, "mcphub-m3-oauth-*")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	preSess, closePre := h.connectMCP(t, workDir, nil, "--mode", "meta")
	assert.Contains(t, preSess.InitializeResult().Instructions, "oauth-srv[auth_required]")
	preCall, err := preSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "oauth-srv__ping"},
	})
	require.NoError(t, err)
	assert.True(t, preCall.IsError)
	assert.Contains(t, extractE2EResultText(t, preCall), "hub login oauth-srv")

	sockPath := config.SocketPath(h.runtimeDir)
	_, httpErr := daemon.NewClient(sockPath).CallTool(ctx, daemon.ToolCallRequest{ID: "oauth-srv__ping"})
	require.Error(t, httpErr)
	assert.Contains(t, httpErr.Error(), "status 401")
	closePre()

	// Step 2: Real-binary `hub login oauth-srv --no-browser` completes PRM + AS + DCR + PKCE and writes 0600 tokens.json.
	loginOut, loginErr := h.runHubLoginNoBrowser(t, "oauth-srv", oauthSrv)
	access1, refresh1 := oauthSrv.Tokens()
	require.NotEmpty(t, access1)
	require.NotEmpty(t, refresh1)
	assert.Contains(t, loginOut, "authenticated server oauth-srv")
	assert.NotContains(t, loginOut, access1)
	assert.NotContains(t, loginOut, refresh1)
	assert.NotContains(t, loginErr, access1)
	assert.NotContains(t, loginErr, refresh1)
	assert.Equal(t, int32(1), oauthSrv.DCRCalls.Load())

	tokensPath := config.TokensPath(h.authDir)
	tokInfo, err := os.Stat(tokensPath)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, tokInfo)

	// Step 3: Post-login sync + calls succeed.
	_, stderr, code = h.runHub(t, "sync", "oauth-srv", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)

	metaSess, closeMeta := h.connectMCP(t, workDir, nil, "--mode", "meta")
	defer closeMeta()
	okRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "oauth-srv__ping"},
	})
	require.NoError(t, err)
	assert.False(t, okRes.IsError)
	assert.Contains(t, extractE2EResultText(t, okRes), "oauth-e2e:1:")

	// Step 4: Expire access token -> daemon automatically refreshes and persists rotated token.
	store := auth.NewFileStore(tokensPath)
	rec, err := store.Get("oauth-srv")
	require.NoError(t, err)
	rec.Token.Expiry = time.Now().Add(-time.Minute)
	rec.UpdatedAt = time.Now().UTC().Add(time.Second)
	require.NoError(t, store.Put(*rec))

	refRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "oauth-srv__ping"},
	})
	require.NoError(t, err)
	assert.False(t, refRes.IsError)
	assert.Contains(t, extractE2EResultText(t, refRes), "oauth-e2e:2:")
	assert.Equal(t, int32(1), oauthSrv.RefreshCalls.Load())
	assert.Equal(t, oauthSrv.Endpoint(), oauthSrv.LastRefreshParams().Get("resource"))

	rotatedAccess, rotatedRefresh := oauthSrv.Tokens()
	assert.NotEqual(t, access1, rotatedAccess)
	assert.NotEqual(t, refresh1, rotatedRefresh)
	persisted, err := store.Get("oauth-srv")
	require.NoError(t, err)
	assert.Equal(t, rotatedAccess, persisted.Token.AccessToken)
	assert.Equal(t, rotatedRefresh, persisted.Token.RefreshToken)

	// Step 5: Revoke refresh token (invalid_grant) -> expires -> auth_required.
	oauthSrv.RevokeRefresh.Store(true)
	persisted.Token.Expiry = time.Now().Add(-time.Minute)
	persisted.UpdatedAt = time.Now().UTC().Add(2 * time.Second)
	require.NoError(t, store.Put(*persisted))

	revRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "oauth-srv__ping"},
	})
	require.NoError(t, err)
	assert.True(t, revRes.IsError)
	assert.Contains(t, extractE2EResultText(t, revRes), "hub login oauth-srv")

	// Step 6: Re-login, establish active shared connection, then `hub logout` evicts shared conn and returns auth_required.
	oauthSrv.RevokeRefresh.Store(false)
	_, _ = h.runHubLoginNoBrowser(t, "oauth-srv", oauthSrv)

	reauthRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "oauth-srv__ping"},
	})
	require.NoError(t, err)
	assert.False(t, reauthRes.IsError)

	logoutOut, stderr, code := h.runHub(t, "logout", "oauth-srv")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	assert.Equal(t, "logged out of server oauth-srv\n", logoutOut)
	_, err = store.Get("oauth-srv")
	require.ErrorIs(t, err, auth.ErrTokenNotFound)

	postLogoutRes, err := metaSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "oauth-srv__ping"},
	})
	require.NoError(t, err)
	assert.True(t, postLogoutRes.IsError)
	assert.Contains(t, extractE2EResultText(t, postLogoutRes), "hub login oauth-srv")
}

func runE2EM3ProgressAndCancel(t *testing.T, hubBin string) {
	t.Helper()
	startedCh := make(chan struct{}, 4)
	canceledCh := make(chan struct{}, 4)

	progSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
		AuthMode: config.AuthNone,
		Tag:      "prog-e2e",
		OnCancelStart: func() {
			startedCh <- struct{}{}
		},
		OnCancelDone: func() {
			canceledCh <- struct{}{}
		},
	})
	h := newE2EHarness(t, hubBin)

	_, stderr, code := h.runHub(t, "add", "prog-srv", "--url", progSrv.Endpoint())
	require.Equal(t, 0, code, "stderr: %s", stderr)
	_, stderr, code = h.runHub(t, "sync", "prog-srv")
	require.Equal(t, 0, code, "stderr: %s", stderr)

	workDir := shortTempDir(t, "mcphub-m3-prog-*")
	modes := []struct {
		mode       string
		progTool   string
		progArgs   map[string]any
		cancelTool string
		cancelArgs map[string]any
	}{
		{
			mode:       "passthrough",
			progTool:   "prog-srv__emit_progress",
			progArgs:   map[string]any{"steps": 3},
			cancelTool: "prog-srv__wait_cancel",
		},
		{
			mode:       "meta",
			progTool:   "call_read",
			progArgs:   map[string]any{"id": "prog-srv__emit_progress", "args": map[string]any{"steps": 3}},
			cancelTool: "call_read",
			cancelArgs: map[string]any{"id": "prog-srv__wait_cancel"},
		},
	}

	for _, mc := range modes {
		t.Run(mc.mode, func(t *testing.T) {
			var (
				mu       sync.Mutex
				received []*mcp.ProgressNotificationParams
			)
			clientOpts := &mcp.ClientOptions{
				ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
					mu.Lock()
					cp := *req.Params
					received = append(received, &cp)
					mu.Unlock()
				},
			}

			sess, closeSess := h.connectMCPWithOptions(t, workDir, nil, clientOpts, nil, "--mode", mc.mode)
			defer closeSess()

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			// Test both string and numeric (float64 -> int64) progress tokens.
			for _, tc := range []struct {
				name    string
				token   any
				wantTok any
			}{
				{name: "string token", token: "e2e-str-tok", wantTok: "e2e-str-tok"},
				{name: "numeric token", token: int64(77), wantTok: float64(77)},
			} {
				mu.Lock()
				received = nil
				mu.Unlock()

				params := &mcp.CallToolParams{
					Name:      mc.progTool,
					Arguments: mc.progArgs,
				}
				params.SetProgressToken(tc.token)

				res, err := sess.CallTool(ctx, params)
				require.NoError(t, err)
				assert.False(t, res.IsError)
				assert.Equal(t, "progress-done", extractE2EResultText(t, res))

				require.Eventually(t, func() bool {
					mu.Lock()
					defer mu.Unlock()
					return len(received) == 3
				}, 3*time.Second, 20*time.Millisecond, "expected 3 progress notifications for %s", tc.name)

				mu.Lock()
				got := slices.Clone(received)
				mu.Unlock()
				for i, p := range got {
					assert.Equal(t, tc.wantTok, p.ProgressToken)
					assert.InDelta(t, float64(i+1), p.Progress, 0.001)
					assert.InDelta(t, 3.0, p.Total, 0.001)
					assert.Equal(t, "step-"+strconv.Itoa(i+1), p.Message)
				}
			}

			// Mid-call cancellation forwards notifications/cancelled to upstream.
			callCtx, cancelCall := context.WithCancel(ctx)
			callErrCh := make(chan error, 1)
			go func() {
				_, err := sess.CallTool(callCtx, &mcp.CallToolParams{
					Name:      mc.cancelTool,
					Arguments: mc.cancelArgs,
				})
				callErrCh <- err
			}()

			select {
			case <-startedCh:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for upstream wait_cancel tool to start")
			}

			cancelCall()

			select {
			case err := <-callErrCh:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for canceled CallTool to return")
			}

			select {
			case <-canceledCh:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for upstream context cancellation")
			}
		})
	}
}

func runE2EM3RepoTrustLifecycle(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	h := newE2EHarness(t, hubBin)

	repoDir := shortTempDir(t, "mcphub-m3-repo-*")
	require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
	otherDir := shortTempDir(t, "mcphub-m3-other-*")
	repoCfgPath := filepath.Join(repoDir, config.RepoConfigFileName)

	// Step 1: Forbidden [policy] rejected by hub trust.
	require.NoError(t, os.WriteFile(repoCfgPath, []byte("[policy]\ndefault_destructive = \"allow\"\n"), 0o600))
	_, stderr, code := h.runHubInDirWithEnv(t, repoDir, nil, "trust")
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr, config.ErrRepoPolicyForbidden.Error())

	// Step 2: Valid repo config (both shared and session scope) starts untrusted -> blocked everywhere.
	validTOML := fmt.Sprintf(`
[servers.repo-srv]
transport = "stdio"
command = %q
args = [%q, "echo", "--tag", "repo-e2e"]
scope = "shared"

[servers.repo-sess]
transport = "stdio"
command = %q
args = [%q, "echo", "--tag", "repo-sess-e2e"]
scope = "session"
`, mockBin, e2eMockFlag, mockBin, e2eMockFlag)
	require.NoError(t, os.WriteFile(repoCfgPath, []byte(validTOML), 0o600))

	lsJSON, stderr, code := h.runHubInDirWithEnv(t, repoDir, nil, "ls", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	var lsResp daemon.ServersResponse
	require.NoError(t, json.Unmarshal([]byte(lsJSON), &lsResp))
	require.Len(t, lsResp.Servers, 2)
	for _, s := range lsResp.Servers {
		assert.Equal(t, daemon.StateUntrusted, s.State)
		assert.Equal(t, "repo", s.Source)
	}

	_, stderr, code = h.runHubInDirWithEnv(t, repoDir, nil, "sync", "repo-srv")
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr, "hub trust")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	untrustedSess, closeUntrusted := h.connectMCP(t, repoDir, nil, "--mode", "meta")
	assert.Contains(t, untrustedSess.InitializeResult().Instructions, "repo-srv[untrusted]")
	blockedRes, err := untrustedSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "repo-srv__echo"},
	})
	require.NoError(t, err)
	assert.True(t, blockedRes.IsError)
	assert.Contains(t, extractE2EResultText(t, blockedRes), "hub trust")

	sockPath := config.SocketPath(h.runtimeDir)
	_, httpErr := daemon.NewClient(sockPath).CallTool(ctx, daemon.ToolCallRequest{
		ID:  "repo-srv__echo",
		Cwd: repoDir,
	})
	require.Error(t, httpErr)
	assert.Contains(t, httpErr.Error(), "status 403")
	closeUntrusted()

	// Step 3: `hub trust` audits and pins SHA-256 -> repo server works in repoDir and is isolated from otherDir.
	trustOut, stderr, code := h.runHubInDirWithEnv(t, repoDir, nil, "trust")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	assert.Contains(t, trustOut, "repo-srv")
	assert.Contains(t, trustOut, "sha256:")

	ptRepo, closePTRepo := h.connectMCP(t, repoDir, nil, "--mode", "passthrough")
	repoCall, err := ptRepo.CallTool(ctx, &mcp.CallToolParams{Name: "repo-srv__echo"})
	require.NoError(t, err)
	repoInfo := decodeEchoResult(t, repoCall)
	assert.Equal(t, "repo-e2e", repoInfo.Tag)
	closePTRepo()

	ptOther, closePTOther := h.connectMCP(t, otherDir, nil, "--mode", "passthrough")
	otherTools, err := ptOther.ListTools(ctx, nil)
	require.NoError(t, err)
	for _, tool := range otherTools.Tools {
		assert.NotEqual(t, "repo-srv__echo", tool.Name)
		assert.NotEqual(t, "repo-sess__echo", tool.Name)
	}
	closePTOther()

	// Step 3b (R1): A symlinked .mcp-hub.toml in an untrusted repo pointing at trusted repoDir/.mcp-hub.toml
	// MUST NOT bypass trust or inherit repoDir's trust pin.
	symlinkRepo := shortTempDir(t, "mcphub-m3-symlink-*")
	require.NoError(t, os.Mkdir(filepath.Join(symlinkRepo, ".git"), 0o700))
	testutil.Symlink(t, repoCfgPath, filepath.Join(symlinkRepo, config.RepoConfigFileName))

	_, symTrustErr, symTrustCode := h.runHubInDirWithEnv(t, symlinkRepo, nil, "trust")
	assert.Equal(t, 1, symTrustCode)
	assert.Contains(t, symTrustErr, "symlink")

	ptSym, closePTSym := h.connectMCP(t, symlinkRepo, nil, "--mode", "passthrough")
	symTools, err := ptSym.ListTools(ctx, nil)
	require.NoError(t, err)
	for _, tool := range symTools.Tools {
		assert.NotEqual(t, "repo-srv__echo", tool.Name, "symlinked .mcp-hub.toml must not inherit trust")
		assert.NotEqual(t, "repo-sess__echo", tool.Name, "symlinked .mcp-hub.toml must not inherit trust")
	}
	closePTSym()

	// Step 4: Tamper file -> immediately reverts to untrusted!
	tamperedTOML := validTOML + "\n# tampered\n"
	require.NoError(t, os.WriteFile(repoCfgPath, []byte(tamperedTOML), 0o600))

	lsTamperedJSON, stderr, code := h.runHubInDirWithEnv(t, repoDir, nil, "ls", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	var lsTampered daemon.ServersResponse
	require.NoError(t, json.Unmarshal([]byte(lsTamperedJSON), &lsTampered))
	require.Len(t, lsTampered.Servers, 2)
	for _, s := range lsTampered.Servers {
		assert.Equal(t, daemon.StateUntrusted, s.State)
		assert.Contains(t, s.LastError, "re-run")
	}

	// Step 5 (S4): Re-trust, keep a live passthrough session holding both shared & session-scope repo upstreams,
	// then run `hub untrust` -> BOTH subprocesses terminate and subsequent calls on the live session fail closed!
	_, stderr, code = h.runHubInDirWithEnv(t, repoDir, nil, "trust")
	require.Equal(t, 0, code, "stderr: %s", stderr)

	ptLive, closePTLive := h.connectMCP(t, repoDir, nil, "--mode", "passthrough")
	defer closePTLive()

	sharedCall, err := ptLive.CallTool(ctx, &mcp.CallToolParams{Name: "repo-srv__echo"})
	require.NoError(t, err)
	liveSharedPID := decodeEchoResult(t, sharedCall).PID

	sessCall, err := ptLive.CallTool(ctx, &mcp.CallToolParams{Name: "repo-sess__echo"})
	require.NoError(t, err)
	liveSessPID := decodeEchoResult(t, sessCall).PID

	untrustOut, stderr, code := h.runHubInDirWithEnv(t, repoDir, nil, "untrust")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	assert.Contains(t, untrustOut, "untrusted repo config:")
	waitForPIDExit(t, liveSharedPID)
	waitForPIDExit(t, liveSessPID)

	// Next tool call on the still-connected passthrough session MUST fail closed!
	revokedCall, err := ptLive.CallTool(ctx, &mcp.CallToolParams{Name: "repo-sess__echo"})
	require.NoError(t, err)
	assert.True(t, revokedCall.IsError, "call to untrusted repo session server must fail closed")
	assert.Contains(t, extractE2EResultText(t, revokedCall), "hub trust")

	// Untrusting again exits 1.
	_, stderr, code = h.runHubInDirWithEnv(t, repoDir, nil, "untrust")
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr, "is not trusted")
}

func runE2EM3F7EarlyDisconnect(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	h := newE2EHarness(t, hubBin)
	pidFile := filepath.Join(h.runtimeDir, "slow-init.pid")

	_, stderr, code := h.runHub(t,
		"add", "slow", "--scope", "session",
		"--", mockBin, e2eMockFlag, "slow-init", "--pid-file", pidFile,
	)
	require.Equal(t, 0, code, "stderr: %s", stderr)

	// Start the real hub daemon via a lightweight meta session so api.sock is live.
	workDir := shortTempDir(t, "mcphub-m3-f7-*")
	bootSess, closeBoot := h.connectMCP(t, workDir, nil, "--mode", "meta")
	closeBoot()
	_ = bootSess

	// Dial /v1/mcp in passthrough mode (triggers slow upstream startup) and close immediately once spawned.
	dialCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := daemon.DialMCP(dialCtx, daemon.DialMCPOptions{
		SocketPath: config.SocketPath(h.runtimeDir),
		Mode:       daemon.ModePassthrough,
		Cwd:        workDir,
		Version:    e2eVersion,
	})
	require.NoError(t, err)

	var slowPID int
	require.Eventually(t, func() bool {
		raw, readErr := os.ReadFile(pidFile)
		if readErr != nil {
			return false
		}
		pid, convErr := strconv.Atoi(strings.TrimSpace(string(raw)))
		if convErr != nil || pid <= 0 {
			return false
		}
		slowPID = pid
		return true
	}, 4*time.Second, 20*time.Millisecond, "slow upstream did not start")

	disconnectAt := time.Now()
	require.NoError(t, conn.Close())

	// F7 early-disconnect watcher cancels acquireCtx immediately; the real daemon's
	// default 3s TerminateDuration + -pgid teardown must kill the 10s hung upstream well before 10s.
	require.Eventually(t, func() bool {
		return testutil.ProcessGone(slowPID)
	}, 5*time.Second, 25*time.Millisecond, "slow upstream pid %d was not terminated promptly after early client disconnect", slowPID)
	assert.Less(t, time.Since(disconnectAt), 5500*time.Millisecond)
}

func runE2EM4CLIToolsAndImport(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	h := newE2EHarness(t, hubBin)
	bearerSrv := testutil.NewMockOAuthMCPServer(t, testutil.MockOAuthMCPConfig{
		AuthMode:    config.AuthBearer,
		BearerToken: "valid-bearer-e2e-token",
		Tag:         "m4-bearer",
	})

	homeDir := shortTempDir(t, "mcphub-m4-home-*")
	workDir := shortTempDir(t, "mcphub-m4-work-*")
	baseEnv := testutil.HomeEnv(homeDir)

	sentinels := []string{
		"E2E_ENV_SECRET_401",
		"E2E_BEARER_SECRET_402",
		"E2E_HDR_SECRET_403",
		"E2E_URL_SECRET_404",
		"E2E_ARG_TOKEN_405",
		"E2E_ARG_E_406",
		"E2E_ARG_HDR_407",
	}

	mcpJSON, err := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			"m2": map[string]any{
				"command": mockBin,
				"args":    []string{e2eMockFlag, "m2"},
				"env":     map[string]string{"INLINE_ENV_VAR": "E2E_ENV_SECRET_401"},
			},
			"self-hub": map[string]any{
				"command": hubBin,
				"args":    []string{"stdio", "--mode", "meta"},
			},
			"bearer-http": map[string]any{
				"url": bearerSrv.Endpoint(),
				"headers": map[string]string{
					"Authorization": "Bearer E2E_BEARER_SECRET_402",
					"X-Custom":      "E2E_HDR_SECRET_403",
				},
			},
			"bad-creds": map[string]any{
				"url": "https://u:E2E_URL_SECRET_404@example.com/mcp",
			},
			"secret-arg-token": map[string]any{
				"command": mockBin,
				"args":    []string{"--token=E2E_ARG_TOKEN_405"},
			},
			"secret-arg-env": map[string]any{
				"command": "docker",
				"args":    []string{"run", "-e", "API_KEY=E2E_ARG_E_406", "img"},
			},
			"secret-arg-hdr": map[string]any{
				"command": "npx",
				"args":    []string{"mcp-remote", "--header", "Authorization: Bearer E2E_ARG_HDR_407"},
			},
		},
	})
	require.NoError(t, err)
	localMCPFile := filepath.Join(workDir, ".mcp.json")
	require.NoError(t, os.WriteFile(localMCPFile, mcpJSON, 0o600))

	// Step 0 (S2): default hub import does NOT auto-import untrusted <cwd>/.mcp.json.
	defOut, defErr, defCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "import")
	require.Equal(t, 0, defCode, "stderr: %s", defErr)
	assert.Contains(t, defOut, "no source configs found")
	_, statErr := os.Stat(h.cfgPath)
	require.ErrorIs(t, statErr, os.ErrNotExist)

	// Step 1: explicit hub import --file .mcp.json --dry-run previews without creating config.toml or leaking secrets.
	dryOut, dryErr, dryCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "import", "--file", localMCPFile, "--dry-run")
	require.Equal(t, 0, dryCode, "stderr: %s", dryErr)
	assert.Contains(t, dryOut, "dry run: would import 2 server(s)")
	_, statErr = os.Stat(h.cfgPath)
	require.ErrorIs(t, statErr, os.ErrNotExist)

	// Step 2: real hub import --file .mcp.json writes config.toml with zero plaintext secrets, then second run is idempotent.
	impJSON, impErr, impCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "import", "--file", localMCPFile, "--json")
	require.Equal(t, 0, impCode, "stderr: %s", impErr)
	assert.Empty(t, impErr)

	rawCfg, err := os.ReadFile(h.cfgPath)
	require.NoError(t, err)
	for _, secret := range sentinels {
		assert.NotContains(t, string(rawCfg), secret)
		assert.NotContains(t, dryOut+dryErr+impJSON+impErr, secret)
	}

	var impReport importReport
	require.NoError(t, json.Unmarshal([]byte(impJSON), &impReport))
	assert.Len(t, impReport.Imported, 2)
	assert.Len(t, impReport.Skipped, 5)

	idempOut, idempErr, idempCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "import", "--file", localMCPFile)
	require.Equal(t, 0, idempCode, "stderr: %s", idempErr)
	assert.Contains(t, idempOut, "imported 0 server(s)")

	// Step 3: hub discover auto-starts daemon, lazily syncs, supports query/--server */--limit/--json.
	discOut, discErr, discCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "discover", "read", "items")
	require.Equal(t, 0, discCode, "stderr: %s", discErr)
	assert.Empty(t, discErr)
	assert.Contains(t, discOut, "m2__read_items")
	assert.Contains(t, discOut, "[read]")
	assert.Equal(t, 1, strings.Count(discOut, "m2__read_items"))

	starOut, starErr, starCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "discover", "--server", "*")
	require.Equal(t, 0, starCode, "stderr: %s", starErr)
	assert.Contains(t, starOut, "SERVER")
	assert.Contains(t, starOut, "m2")
	assert.Contains(t, starOut, "bearer-http")
	assert.Contains(t, starOut, catalog.StatusAuthRequired)

	limOut, limErr, limCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "discover", "--server", "m2", "--limit", "1")
	require.Equal(t, 0, limCode, "stderr: %s", limErr)
	assert.Contains(t, limOut, "showing 1 of")

	// Step 4: hub schema (canonical text, dotted --json, and auth_required failure).
	schemaOut, schemaErr, schemaCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "schema", "m2__read_items")
	require.Equal(t, 0, schemaCode, "stderr: %s", schemaErr)
	assert.Contains(t, schemaOut, "ID: m2__read_items")
	assert.Contains(t, schemaOut, "Tier: read")
	assert.Contains(t, schemaOut, "Input Schema:")
	assert.Contains(t, schemaOut, "Output Schema:")

	schemaJSON, schemaErr, schemaCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "schema", "m2.read_items", "--json")
	require.Equal(t, 0, schemaCode, "stderr: %s", schemaErr)
	var detail catalog.ToolDetail
	require.NoError(t, json.Unmarshal([]byte(schemaJSON), &detail))
	assert.Equal(t, "m2__read_items", detail.ID)

	_, authSchemaErr, authSchemaCode := h.runHubInDirWithEnv(t, workDir, baseEnv, "schema", "bearer-http__ping")
	assert.Equal(t, 1, authSchemaCode)
	assert.Contains(t, authSchemaErr, "BEARER_HTTP_TOKEN")

	// Step 5: hub call normal invocation with --arg coercion.
	writeOut, writeErr, writeCode := h.runHubInDirWithEnv(t, workDir, baseEnv,
		"call", "m2__write_doc",
		"--arg", `payload={"k":"v"}`,
		"--arg", `tags=["a","b"]`,
		"--arg", "content=hello",
	)
	require.Equal(t, 0, writeCode, "stderr: %s", writeErr)
	assert.Empty(t, writeErr)
	assert.JSONEq(t, `{"payload":{"k":"v"},"tags":["a","b"],"content":"hello"}`, writeOut)

	// Step 6: hub call overflow -> result_id hint on stderr -> hub call --result-id --select & --offset.
	overOut, overErr, overCode := h.runHubInDirWithEnv(t, workDir, baseEnv,
		"call", "m2__read_items", "--arg", "count=400", "--max-bytes", "1024",
	)
	require.Equal(t, 0, overCode, "stderr: %s", overErr)
	assert.Contains(t, overErr, "overflow cached as result_id=")
	resID := extractE2EResultID(t, overOut)

	selOut, selErr, selCode := h.runHubInDirWithEnv(t, workDir, baseEnv,
		"call", "--result-id", resID, "--select", ".items[0].name",
	)
	require.Equal(t, 0, selCode, "stderr: %s", selErr)
	assert.Empty(t, selErr)
	assert.Equal(t, "\"item-1\"\n", selOut)

	sliceOut, sliceErr, sliceCode := h.runHubInDirWithEnv(t, workDir, baseEnv,
		"call", "--result-id", resID, "--offset", "0", "--max-bytes", "128",
	)
	require.Equal(t, 0, sliceCode, "stderr: %s", sliceErr)
	assert.NotEmpty(t, sliceOut)
	assert.Contains(t, sliceErr, "[truncated:")

	// Step 7: upstream is_error: true, policy 403 deny, and 401 auth_required all exit 1.
	errToolOut, errToolErr, errToolCode := h.runHubInDirWithEnv(t, workDir, baseEnv,
		"call", "m2__read_items", "--arg", "is_error=true",
	)
	assert.Equal(t, 1, errToolCode)
	assert.Contains(t, errToolOut, "ERR_HEAD:")
	assert.Empty(t, errToolErr)

	denyOut, denyErr, denyCode := h.runHubInDirWithEnv(t, workDir, baseEnv,
		"call", "m2__delete_records", "--arg", "target=prod",
	)
	assert.Equal(t, 1, denyCode)
	assert.Empty(t, denyOut)
	assert.Contains(t, denyErr, "denied")

	unauthOut, unauthErr, unauthCode := h.runHubInDirWithEnv(t, workDir, baseEnv,
		"call", "bearer-http__ping",
	)
	assert.Equal(t, 1, unauthCode)
	assert.Empty(t, unauthOut)
	assert.Contains(t, unauthErr, "BEARER_HTTP_TOKEN")
}

type e2eLockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *e2eLockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *e2eLockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type e2eBearerRoundTripper struct {
	base  http.RoundTripper
	token string
}

func (rt *e2eBearerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	cloned.Header.Set("Authorization", "Bearer "+rt.token)
	return rt.base.RoundTrip(cloned)
}

func connectE2EStreamableMCP(
	t *testing.T,
	endpoint, token string,
	clientOpts *mcp.ClientOptions,
) (*mcp.ClientSession, func()) {
	t.Helper()
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)

	client := mcp.NewClient(&mcp.Implementation{Name: "e2e-streamable-client", Version: "1.0.0"}, clientOpts)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: endpoint,
		HTTPClient: &http.Client{
			Transport: &e2eBearerRoundTripper{base: tr, token: token},
		},
	}, nil)
	require.NoError(t, err)

	var closeOnce sync.Once
	closeFn := func() {
		closeOnce.Do(func() {
			_ = sess.Close()
		})
	}
	t.Cleanup(closeFn)
	return sess, closeFn
}

func readE2EHTTPToken(t *testing.T, tokenPath string) string {
	t.Helper()
	info, err := os.Stat(tokenPath)
	require.NoError(t, err)
	testutil.AssertMode(t, 0o600, info)

	raw, err := os.ReadFile(tokenPath)
	require.NoError(t, err)
	token := strings.TrimSuffix(string(raw), "\n")
	assert.Len(t, token, 64)
	_, err = hex.DecodeString(token)
	require.NoError(t, err)
	return token
}

func startE2EListenDaemon(
	t *testing.T,
	h *e2eHarness,
	listenAddr string,
) (health *daemon.HealthResponse, stdoutBuf, stderrBuf *e2eLockedBuffer, stopDaemon func() error) {
	t.Helper()
	stdoutBuf = &e2eLockedBuffer{}
	stderrBuf = &e2eLockedBuffer{}

	cmd := exec.CommandContext(context.Background(), h.hubBin, "daemon", "--listen", listenAddr)
	cmd.Env = h.baseEnv()
	cmd.Stdout = stdoutBuf
	cmd.Stderr = stderrBuf
	require.NoError(t, cmd.Start())

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	var (
		stopOnce sync.Once
		stopErr  error
	)
	stopDaemon = func() error {
		stopOnce.Do(func() {
			if cmd.Process != nil {
				_ = testutil.StopProcess(cmd.Process)
			}
			select {
			case stopErr = <-waitCh:
				if !testutil.CanStopGracefully {
					stopErr = nil // the exit status is our own termination
				}
			case <-time.After(5 * time.Second):
				if cmd.Process != nil {
					_ = cmd.Process.Kill()
				}
				stopErr = <-waitCh
			}
		})
		return stopErr
	}
	t.Cleanup(func() {
		_ = stopDaemon()
	})

	udsClient := daemon.NewClient(config.SocketPath(h.runtimeDir))
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		hr, err := udsClient.Health(ctx)
		if err != nil || hr.Status != "ok" || hr.HTTPListenAddr == "" {
			return false
		}
		health = hr
		return true
	}, 10*time.Second, 25*time.Millisecond, "daemon --listen did not become healthy; stderr:\n%s", stderrBuf.String())

	return health, stdoutBuf, stderrBuf, stopDaemon
}

func runE2EM5LoopbackHTTP(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	h := newE2EHarness(t, hubBin)
	counterFile := filepath.Join(h.runtimeDir, "m5-calls.log")

	cfg := config.Default()
	cfg.Policy.StrictDestructive = false
	cfg.Policy.DefaultWrite = config.PolicyAllow
	cfg.Policy.DefaultDestructive = config.PolicyDeny
	cfg.Policy.Servers = map[string]config.ServerPolicy{
		"strict-srv": {
			DefaultDestructive: config.PolicyAsk,
			StrictDestructive:  new(true),
		},
	}
	cfg.Servers["m5"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      []string{e2eMockFlag, "m5", "--tag", "m5", "--counter-file", counterFile},
		Scope:     config.ScopeShared,
	}
	cfg.Servers["strict-srv"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      []string{e2eMockFlag, "m5", "--tag", "strict", "--counter-file", counterFile},
		Scope:     config.ScopeShared,
	}
	cfg.Servers["sess"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      []string{e2eMockFlag, "echo", "--tag", "http-sess"},
		Scope:     config.ScopeSession,
	}
	require.NoError(t, config.Save(h.cfgPath, cfg))

	repoDir := shortTempDir(t, "mcphub-m5-repo-*")
	require.NoError(t, os.Mkdir(filepath.Join(repoDir, ".git"), 0o700))
	repoTOML := fmt.Sprintf("[servers.repo-srv]\ntransport = \"stdio\"\ncommand = %q\nargs = [%q, \"echo\", \"--tag\", \"http-repo\"]\nscope = \"shared\"\n",
		mockBin, e2eMockFlag)
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, config.RepoConfigFileName), []byte(repoTOML), 0o600))

	_, trustErr, trustCode := h.runHubInDirWithEnv(t, repoDir, nil, "trust")
	require.Equal(t, 0, trustCode, "stderr: %s", trustErr)

	// Bare `hub sync` offline inside trusted repo syncs global + repo without leaking repo into global catalog.json.
	syncJSON, syncErr, syncCode := h.runHubInDirWithEnv(t, repoDir, nil, "sync", "--json")
	require.Equal(t, 0, syncCode, "stderr: %s", syncErr)
	var syncRep catalog.SyncReport
	require.NoError(t, json.Unmarshal([]byte(syncJSON), &syncRep))
	assert.Equal(t, 0, syncRep.Failed)
	assert.Len(t, syncRep.Servers, 4)

	globalCat, err := catalog.Load(config.CatalogPath(h.cacheDir))
	require.NoError(t, err)
	assert.Contains(t, globalCat.Servers, "m5")
	assert.NotContains(t, globalCat.Servers, "repo-srv")

	// Start real `hub daemon --listen 127.0.0.1:0` and verify discovery & secret hygiene.
	health, stdoutBuf, stderrBuf, stopDaemon := startE2EListenDaemon(t, h, "127.0.0.1:0")
	require.NotEmpty(t, health.HTTPListenAddr)
	assert.Equal(t, config.HTTPTokenPath(h.runtimeDir), health.HTTPTokenPath)
	token := readE2EHTTPToken(t, health.HTTPTokenPath)

	// Wait briefly for the daemon's post-ready startup log line to flush across the stderr pipe.
	require.Eventually(t, func() bool {
		logs := stderrBuf.String()
		return strings.Contains(logs, health.HTTPListenAddr) && strings.Contains(logs, health.HTTPTokenPath)
	}, 2*time.Second, 20*time.Millisecond, "expected daemon stderr to log listen addr and token path; got:\n%s", stderrBuf.String())
	assert.NotContains(t, stderrBuf.String(), token, "daemon stderr must never print bearer token")
	assert.Empty(t, stdoutBuf.String())

	verifyE2ELoopbackSecurity(t, health.HTTPListenAddr, token)
	verifyE2ELoopbackMeta(t, health.HTTPListenAddr, token, repoDir, counterFile)
	verifyE2ELoopbackPassthrough(t, health.HTTPListenAddr, token, repoDir)

	// Clean SIGTERM shutdown removes both http.token and api.sock and never leaks token.
	require.NoError(t, stopDaemon())
	testutil.RequireRemovedOnStop(t, health.HTTPTokenPath)
	testutil.RequireRemovedOnStop(t, config.SocketPath(h.runtimeDir))
	assert.NotContains(t, stderrBuf.String(), token)
	assert.NotContains(t, stdoutBuf.String(), token)
}

func verifyE2ELoopbackSecurity(t *testing.T, addr, token string) {
	t.Helper()
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: tr,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	baseURL := "http://" + addr
	tests := []struct {
		name        string
		method      string
		path        string
		host        string
		origin      string
		authHeader  string
		wantStatus  int
		wantWWWAuth bool
	}{
		{
			name:        "missing Authorization returns 401",
			method:      http.MethodPost,
			path:        "/mcp",
			wantStatus:  http.StatusUnauthorized,
			wantWWWAuth: true,
		},
		{
			name:        "wrong Bearer token returns 401",
			method:      http.MethodPost,
			path:        "/mcp",
			authHeader:  "Bearer wrong-secret-token",
			wantStatus:  http.StatusUnauthorized,
			wantWWWAuth: true,
		},
		{
			name:       "non-loopback Host returns 403",
			method:     http.MethodPost,
			path:       "/mcp",
			host:       "evil.com:8765",
			authHeader: "Bearer " + token,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "non-loopback Origin returns 403",
			method:     http.MethodPost,
			path:       "/mcp",
			origin:     "https://evil.com",
			authHeader: "Bearer " + token,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "admin /v1/health on TCP returns 404",
			method:     http.MethodGet,
			path:       "/v1/health",
			authHeader: "Bearer " + token,
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(ctx, tc.method, baseURL+tc.path, http.NoBody)
			require.NoError(t, err)
			if tc.host != "" {
				req.Host = tc.host
			}
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}

			resp, err := client.Do(req)
			require.NoError(t, err)
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			require.NoError(t, readErr)

			assert.Equal(t, tc.wantStatus, resp.StatusCode)
			assert.NotContains(t, string(body), token)
			if tc.wantWWWAuth {
				assert.Contains(t, resp.Header.Get("WWW-Authenticate"), `Bearer realm="mcp-hub"`)
			}
		})
	}
}

func verifyE2ELoopbackMeta(t *testing.T, addr, token, repoDir, counterFile string) {
	t.Helper()
	var elicitCalls atomic.Int32
	endpoint := "http://" + addr + "/mcp?cwd=" + url.QueryEscape(repoDir)
	sess, closeSess := connectE2EStreamableMCP(t, endpoint, token, &mcp.ClientOptions{
		ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			elicitCalls.Add(1)
			return &mcp.ElicitResult{
				Action:  "accept",
				Content: map[string]any{"confirm": true},
			}, nil
		},
	})
	defer closeSess()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Default /mcp mode is meta with exact 4 static tools.
	listRes, err := sess.ListTools(ctx, nil)
	require.NoError(t, err)
	toolNames := make([]string, 0, len(listRes.Tools))
	for _, tool := range listRes.Tools {
		toolNames = append(toolNames, tool.Name)
	}
	assert.ElementsMatch(t, []string{"discover_tools", "call_read", "call_write", "call_destructive"}, toolNames)

	// discover_tools classifies unannotated delete_item as destructive.
	discRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "discover_tools",
		Arguments: map[string]any{"query": "delete item", "server": "m5"},
	})
	require.NoError(t, err)
	assert.False(t, discRes.IsError)
	var disc catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, discRes)), &disc))
	require.NotEmpty(t, disc.Matches)
	assert.Equal(t, "m5__delete_item", disc.Matches[0].ID)
	assert.Equal(t, guard.TierDestructive, disc.Matches[0].Tier)

	// call_read works for both global server and trusted repo server (?cwd=).
	readRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "m5__read_status"},
	})
	require.NoError(t, err)
	assert.False(t, readRes.IsError)
	assert.Equal(t, "status:m5", extractE2EResultText(t, readRes))

	repoReadRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_read",
		Arguments: map[string]any{"id": "repo-srv__echo"},
	})
	require.NoError(t, err)
	assert.Equal(t, "http-repo", decodeEchoResult(t, repoReadRes).Tag)

	// Unannotated destructive-verb tool is blocked on call_read/call_write and denied on call_destructive.
	for _, caller := range []string{"call_read", "call_write"} {
		res, callErr := sess.CallTool(ctx, &mcp.CallToolParams{
			Name:      caller,
			Arguments: map[string]any{"id": "m5__delete_item"},
		})
		require.NoError(t, callErr)
		assert.True(t, res.IsError)
		assert.Contains(t, extractE2EResultText(t, res), "call_destructive")
	}
	denyRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_destructive",
		Arguments: map[string]any{"id": "m5__delete_item"},
	})
	require.NoError(t, err)
	assert.True(t, denyRes.IsError)
	assert.Contains(t, extractE2EResultText(t, denyRes), "denied by policy")
	assert.Equal(t, 0, countFileLinesMatching(t, counterFile, "m5:delete_item"))

	// Per-server strict_destructive: m5__mutate_note is write, while strict-srv__mutate_note is destructive (ask).
	m5WriteRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_write",
		Arguments: map[string]any{"id": "m5__mutate_note"},
	})
	require.NoError(t, err)
	assert.False(t, m5WriteRes.IsError)
	assert.Equal(t, "mutated:m5", extractE2EResultText(t, m5WriteRes))

	strictWriteRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_write",
		Arguments: map[string]any{"id": "strict-srv__mutate_note"},
	})
	require.NoError(t, err)
	assert.True(t, strictWriteRes.IsError)
	assert.Contains(t, extractE2EResultText(t, strictWriteRes), "call_destructive")

	strictDestrRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_destructive",
		Arguments: map[string]any{"id": "strict-srv__mutate_note"},
	})
	require.NoError(t, err)
	assert.False(t, strictDestrRes.IsError)
	assert.Equal(t, "mutated:strict", extractE2EResultText(t, strictDestrRes))
	assert.Equal(t, int32(1), elicitCalls.Load())
}

func verifyE2ELoopbackPassthrough(t *testing.T, addr, token, repoDir string) {
	t.Helper()
	endpoint := "http://" + addr + "/mcp?mode=passthrough&cwd=" + url.QueryEscape(repoDir)
	sess, closeSess := connectE2EStreamableMCP(t, endpoint, token, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	toolsRes, err := sess.ListTools(ctx, nil)
	require.NoError(t, err)
	names := make([]string, 0, len(toolsRes.Tools))
	for _, tool := range toolsRes.Tools {
		names = append(names, tool.Name)
	}
	assert.Contains(t, names, "sess__echo")
	assert.Contains(t, names, "repo-srv__echo")

	sessCallRes, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "sess__echo"})
	require.NoError(t, err)
	sessPID := decodeEchoResult(t, sessCallRes).PID
	require.Positive(t, sessPID)

	repoCallRes, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "repo-srv__echo"})
	require.NoError(t, err)
	assert.Equal(t, "http-repo", decodeEchoResult(t, repoCallRes).Tag)

	// Closing StreamableClientTransport sends DELETE /mcp, reaping the session-scoped stdio subprocess.
	closeSess()
	waitForPIDExit(t, sessPID)
}

type m6aE2EEnv struct {
	h            *e2eHarness
	repoDir      string
	pidSrvA      string
	pidSrvB      string
	pidOps       string
	pidUntrusted string
	subSrvA      string
	unsubSrvA    string
}

type m6aListenError struct {
	uris []string
	err  error
}

type m6aClientTracker struct {
	updatesCh   chan string
	subAckCh    chan string
	listenErrCh chan m6aListenError

	progressMu sync.Mutex
	progresses []*mcp.ProgressNotificationParams
}

func newM6AClientTracker() *m6aClientTracker {
	return &m6aClientTracker{
		updatesCh:   make(chan string, 16),
		subAckCh:    make(chan string, 16),
		listenErrCh: make(chan m6aListenError, 16),
	}
}

func (tr *m6aClientTracker) newClient(name string) *mcp.Client {
	client := mcp.NewClient(&mcp.Implementation{Name: name, Version: "1.0.0"}, &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			if req != nil && req.Params != nil {
				tr.updatesCh <- req.Params.URI
			}
		},
		ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
			if req == nil || req.Params == nil {
				return
			}
			cp := *req.Params
			tr.progressMu.Lock()
			tr.progresses = append(tr.progresses, &cp)
			tr.progressMu.Unlock()
		},
	})
	client.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "notifications/subscriptions/acknowledged" {
				if ack, ok := req.GetParams().(*mcp.SubscriptionsAcknowledgedParams); ok && ack != nil {
					for _, uri := range ack.Notifications.ResourceSubscriptions {
						tr.subAckCh <- uri
					}
				}
			}
			return next(ctx, method, req)
		}
	})
	client.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if err != nil && method == "subscriptions/listen" && ctx.Err() == nil {
				var uris []string
				if p, ok := req.GetParams().(*mcp.SubscriptionsListenParams); ok && p != nil && p.Notifications != nil {
					uris = slices.Clone(p.Notifications.ResourceSubscriptions)
				}
				select {
				case tr.listenErrCh <- m6aListenError{uris: uris, err: err}:
				default:
				}
			}
			return res, err
		}
	})
	return client
}

func (tr *m6aClientTracker) waitForProgress(t *testing.T, wantToken, wantMsg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		tr.progressMu.Lock()
		defer tr.progressMu.Unlock()
		for _, p := range tr.progresses {
			if p.ProgressToken == wantToken && p.Message == wantMsg {
				return true
			}
		}
		return false
	}, 3*time.Second, 20*time.Millisecond, "timed out waiting for progress notification %q", wantMsg)
}

func readFileNonEmptyLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(t, err)
	var lines []string
	for line := range strings.SplitSeq(string(data), "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	return lines
}

func waitForAllPIDsExit(t *testing.T, pidFile string) []int {
	t.Helper()
	lines := readFileNonEmptyLines(t, pidFile)
	pids := make([]int, 0, len(lines))
	for _, line := range lines {
		pid, err := strconv.Atoi(line)
		require.NoError(t, err, "invalid PID line %q in %s", line, pidFile)
		pids = append(pids, pid)
		waitForPIDExit(t, pid)
	}
	return pids
}

func waitForFileLineCount(t *testing.T, path, target string, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return countFileLinesMatching(t, path, target) >= want
	}, 5*time.Second, 20*time.Millisecond, "timed out waiting for %d line(s) matching %q in %s", want, target, path)
}

func setupM6AE2EEnv(t *testing.T, hubBin, mockBin string, preSyncSrvA bool) m6aE2EEnv {
	t.Helper()
	h := newE2EHarness(t, hubBin)
	env := m6aE2EEnv{
		h:            h,
		repoDir:      shortTempDir(t, "mcphub-m6a-repo-*"),
		pidSrvA:      filepath.Join(h.runtimeDir, "srvA.pids"),
		pidSrvB:      filepath.Join(h.runtimeDir, "srvB.pids"),
		pidOps:       filepath.Join(h.runtimeDir, "ops.pids"),
		pidUntrusted: filepath.Join(h.runtimeDir, "untrusted.pids"),
		subSrvA:      filepath.Join(h.runtimeDir, "srvA.subs"),
		unsubSrvA:    filepath.Join(h.runtimeDir, "srvA.unsubs"),
	}

	cfg := config.Default()
	cfg.Servers["srvA"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args: []string{
			e2eMockFlag, "m6a",
			"--tag", "srvA",
			"--pid-file", env.pidSrvA,
			"--sub-counter", env.subSrvA,
			"--unsub-counter", env.unsubSrvA,
		},
		Scope: config.ScopeShared,
	}
	cfg.Servers["srvB"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      []string{e2eMockFlag, "m6a", "--tag", "srvB", "--pid-file", env.pidSrvB},
		Scope:     config.ScopeShared,
	}
	cfg.Servers["ops-srv"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      []string{e2eMockFlag, "m6a", "--tag", "ops", "--pid-file", env.pidOps},
		Scope:     config.ScopeShared,
		Profiles:  []string{"ops"},
	}
	require.NoError(t, config.Save(h.cfgPath, cfg))

	// Create an intentionally untrusted repo-local .mcp-hub.toml inside repoDir.
	require.NoError(t, os.Mkdir(filepath.Join(env.repoDir, ".git"), 0o700))
	repoTOML := fmt.Sprintf(
		"[servers.repo-untrusted]\ntransport = \"stdio\"\ncommand = %q\nargs = [%q, \"m6a\", \"--tag\", \"repo-untrusted\", \"--pid-file\", %q]\nscope = \"shared\"\n",
		mockBin, e2eMockFlag, env.pidUntrusted,
	)
	require.NoError(t, os.WriteFile(filepath.Join(env.repoDir, config.RepoConfigFileName), []byte(repoTOML), 0o600))

	if preSyncSrvA {
		verifyM6AColdSyncSrvA(t, env)
	}
	return env
}

func verifyM6AColdSyncSrvA(t *testing.T, env m6aE2EEnv) {
	t.Helper()
	syncJSON, stderr, code := env.h.runHub(t, "sync", "srvA", "--json")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	assert.Empty(t, stderr)

	var rep catalog.SyncReport
	require.NoError(t, json.Unmarshal([]byte(syncJSON), &rep))
	assert.Equal(t, 0, rep.Failed)
	require.Len(t, rep.Servers, 1)
	assert.Equal(t, "srvA", rep.Servers[0].Server)
	assert.Equal(t, 2, rep.Servers[0].ToolCount)
	assert.Equal(t, 2, rep.Servers[0].ResourceCount)
	assert.Equal(t, 1, rep.Servers[0].ResourceTemplateCount)
	assert.Equal(t, 1, rep.Servers[0].PromptCount)

	syncTable, stderr, code := env.h.runHub(t, "sync", "srvA")
	require.Equal(t, 0, code, "stderr: %s", stderr)
	assert.Contains(t, syncTable, "RESOURCES")
	assert.Contains(t, syncTable, "TEMPLATES")
	assert.Contains(t, syncTable, "PROMPTS")

	assert.NotEmpty(t, waitForAllPIDsExit(t, env.pidSrvA))
	// Reset pidSrvA so subsequent meta-mode list calls prove zero new spawns for pre-synced srvA.
	require.NoError(t, os.Remove(env.pidSrvA))
}

func connectE2EM6AStdio(
	t *testing.T,
	h *e2eHarness,
	cwd, proto string,
	stdioArgs ...string,
) (*mcp.ClientSession, *m6aClientTracker, func()) {
	t.Helper()
	args := append([]string{"stdio"}, stdioArgs...)
	cmd := exec.CommandContext(context.Background(), h.hubBin, args...)
	cmd.Dir = cwd
	cmd.Env = h.baseEnv()

	tr := newM6AClientTracker()
	client := tr.newClient("e2e-m6a-stdio-client")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := client.Connect(ctx, &mcp.CommandTransport{
		Command:           cmd,
		TerminateDuration: 2 * time.Second,
	}, &mcp.ClientSessionOptions{ProtocolVersion: proto})
	require.NoError(t, err)

	var closeOnce sync.Once
	closeFn := func() {
		closeOnce.Do(func() {
			_ = sess.Close()
		})
	}
	t.Cleanup(closeFn)
	return sess, tr, closeFn
}

func connectE2EM6AStreamable(
	t *testing.T,
	endpoint, token string,
) (*mcp.ClientSession, *m6aClientTracker, func()) {
	t.Helper()
	httpTr := &http.Transport{}
	t.Cleanup(httpTr.CloseIdleConnections)

	tr := newM6AClientTracker()
	client := tr.newClient("e2e-m6a-http-client")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: endpoint,
		HTTPClient: &http.Client{
			Transport: &e2eBearerRoundTripper{base: httpTr, token: token},
		},
	}, nil)
	require.NoError(t, err)

	var closeOnce sync.Once
	closeFn := func() {
		closeOnce.Do(func() {
			_ = sess.Close()
		})
	}
	t.Cleanup(closeFn)
	return sess, tr, closeFn
}

func runE2EM6AStdio(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	cases := []struct {
		mode  string
		proto string
	}{
		{mode: daemon.ModeMeta, proto: e2eLegacyProto},
		{mode: daemon.ModeMeta, proto: "2026-07-28"},
		{mode: daemon.ModePassthrough, proto: e2eLegacyProto},
		{mode: daemon.ModePassthrough, proto: "2026-07-28"},
	}

	for _, tc := range cases {
		t.Run(tc.mode+"_"+tc.proto, func(t *testing.T) {
			env := setupM6AE2EEnv(t, hubBin, mockBin, tc.mode == daemon.ModeMeta)
			sess, tr, closeSess := connectE2EM6AStdio(t, env.h, env.repoDir, tc.proto, "--mode", tc.mode)

			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			verifyE2EM6ASession(ctx, t, sess, tr, env, tc.mode, tc.proto, closeSess)
		})
	}

	t.Run("ops profile exposes profiled resources and prompts", func(t *testing.T) {
		env := setupM6AE2EEnv(t, hubBin, mockBin, false)
		sess, _, closeSess := connectE2EM6AStdio(t, env.h, env.repoDir, e2eLegacyProto, "--mode", daemon.ModeMeta, "--profile", "ops")
		defer closeSess()

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		verifyM6AOpsProfileAccess(ctx, t, sess)
	})
}

func startM6AListenDaemon(
	t *testing.T,
	h *e2eHarness,
) (health *daemon.HealthResponse, stdoutBuf, stderrBuf *e2eLockedBuffer, stopDaemon func() error) {
	t.Helper()
	stdoutBuf = &e2eLockedBuffer{}
	stderrBuf = &e2eLockedBuffer{}

	cmd := exec.CommandContext(context.Background(), h.hubBin, "daemon", "--listen", "127.0.0.1:0")
	cmd.Env = h.baseEnv()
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

func runE2EM6ALoopbackHTTP(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	for _, mode := range []string{daemon.ModeMeta, daemon.ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			env := setupM6AE2EEnv(t, hubBin, mockBin, mode == daemon.ModeMeta)
			health, stdoutBuf, stderrBuf, stopDaemon := startM6AListenDaemon(t, env.h)
			require.NotEmpty(t, health.HTTPListenAddr)
			token := readE2EHTTPToken(t, health.HTTPTokenPath)

			endpoint := "http://" + health.HTTPListenAddr + "/mcp?mode=" + mode + "&cwd=" + url.QueryEscape(env.repoDir)
			sess, tr, closeSess := connectE2EM6AStreamable(t, endpoint, token)

			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			verifyE2EM6ASession(ctx, t, sess, tr, env, mode, e2eLegacyProto, closeSess)

			if mode == daemon.ModeMeta {
				opsEndpoint := "http://" + health.HTTPListenAddr + "/mcp?mode=meta&profile=ops&cwd=" + url.QueryEscape(env.repoDir)
				opsSess, _, closeOps := connectE2EM6AStreamable(t, opsEndpoint, token)
				verifyM6AOpsProfileAccess(ctx, t, opsSess)
				closeOps()
			}

			require.NoError(t, stopDaemon())
			testutil.RequireRemovedOnStop(t, health.HTTPTokenPath)
			testutil.RequireRemovedOnStop(t, config.SocketPath(env.h.runtimeDir))
			assert.NotContains(t, stderrBuf.String(), token)
			assert.NotContains(t, stdoutBuf.String(), token)
		})
	}
}

func verifyE2EM6ASession(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6aClientTracker,
	env m6aE2EEnv,
	mode, proto string,
	closeSess func(),
) {
	t.Helper()
	verifyM6ACapabilitiesAndTools(ctx, t, sess, mode)
	verifyM6AListsAndZeroIdle(ctx, t, sess, env, mode)
	verifyM6ANegativeIsolation(ctx, t, sess, tr, env, proto)
	verifyM6AReadsAndResourceLink(ctx, t, sess, tr, mode)
	verifyM6APromptsAndCompletions(ctx, t, sess, tr)
	verifyM6ASubscriptionAndDisconnect(ctx, t, sess, tr, env, mode, proto, closeSess)
}

func verifyM6ACapabilitiesAndTools(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	mode string,
) {
	t.Helper()
	initRes := sess.InitializeResult()
	require.NotNil(t, initRes)
	require.NotNil(t, initRes.Capabilities)
	require.NotNil(t, initRes.Capabilities.Resources)
	assert.True(t, initRes.Capabilities.Resources.Subscribe)
	assert.True(t, initRes.Capabilities.Resources.ListChanged)
	require.NotNil(t, initRes.Capabilities.Prompts)
	assert.True(t, initRes.Capabilities.Prompts.ListChanged)
	assert.NotNil(t, initRes.Capabilities.Completions)

	if mode != daemon.ModeMeta {
		return
	}
	require.NotNil(t, initRes.Capabilities.Tools)
	assert.False(t, initRes.Capabilities.Tools.ListChanged)
	toolsRes, err := sess.ListTools(ctx, nil)
	require.NoError(t, err)
	toolNames := make([]string, 0, len(toolsRes.Tools))
	for _, tool := range toolsRes.Tools {
		toolNames = append(toolNames, tool.Name)
	}
	assert.ElementsMatch(t, []string{"discover_tools", "call_read", "call_write", "call_destructive"}, toolNames)
}

func verifyM6AListsAndZeroIdle(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	env m6aE2EEnv,
	mode string,
) {
	t.Helper()
	resList, err := sess.ListResources(ctx, nil)
	require.NoError(t, err)
	resURIs := make([]string, 0, len(resList.Resources))
	for _, r := range resList.Resources {
		resURIs = append(resURIs, r.URI)
	}
	assert.ElementsMatch(t, []string{
		"mcp-hub://server/srvA/file:///README.md",
		"mcp-hub://server/srvA/file:///guide.md",
		"mcp-hub://server/srvB/file:///README.md",
		"mcp-hub://server/srvB/file:///guide.md",
	}, resURIs)

	tmplList, err := sess.ListResourceTemplates(ctx, nil)
	require.NoError(t, err)
	tmplURIs := make([]string, 0, len(tmplList.ResourceTemplates))
	for _, rt := range tmplList.ResourceTemplates {
		tmplURIs = append(tmplURIs, rt.URITemplate)
	}
	assert.ElementsMatch(t, []string{
		"mcp-hub://server/srvA/doc://items/{id}",
		"mcp-hub://server/srvB/doc://items/{id}",
	}, tmplURIs)

	promptList, err := sess.ListPrompts(ctx, nil)
	require.NoError(t, err)
	promptNames := make([]string, 0, len(promptList.Prompts))
	for _, p := range promptList.Prompts {
		promptNames = append(promptNames, p.Name)
	}
	assert.ElementsMatch(t, []string{"srvA__summarize", "srvB__summarize"}, promptNames)

	if mode == daemon.ModeMeta {
		// Pre-synced srvA needed zero spawns; lazily cold-synced srvB exited cleanly with zero idle processes.
		assert.Empty(t, readFileNonEmptyLines(t, env.pidSrvA), "pre-synced srvA must not spawn on meta list calls")
		lazyPIDs := waitForAllPIDsExit(t, env.pidSrvB)
		assert.Len(t, lazyPIDs, 1, "unindexed srvB should cold-sync once and exit")

		// Repeat resources/list and prompts/list: zero additional spawns and zero idle processes.
		_, err = sess.ListResources(ctx, nil)
		require.NoError(t, err)
		_, err = sess.ListPrompts(ctx, nil)
		require.NoError(t, err)
		assert.Empty(t, readFileNonEmptyLines(t, env.pidSrvA))
		assert.Len(t, readFileNonEmptyLines(t, env.pidSrvB), 1)
	}

	assert.Empty(t, readFileNonEmptyLines(t, env.pidOps), "out-of-profile server must not spawn")
	assert.Empty(t, readFileNonEmptyLines(t, env.pidUntrusted), "untrusted repo server must not spawn")
}

func verifyM6AReadsAndResourceLink(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6aClientTracker,
	mode string,
) {
	t.Helper()
	// Colliding file:///README.md routes cleanly to srvA vs srvB with progress forwarding.
	readAParams := &mcp.ReadResourceParams{URI: "mcp-hub://server/srvA/file:///README.md"}
	readAParams.SetProgressToken("m6a-read-tok")
	readA, err := sess.ReadResource(ctx, readAParams)
	require.NoError(t, err)
	require.Len(t, readA.Contents, 1)
	assert.Equal(t, "mcp-hub://server/srvA/file:///README.md", readA.Contents[0].URI)
	assert.Equal(t, "readme:srvA", readA.Contents[0].Text)
	tr.waitForProgress(t, "m6a-read-tok", "read:srvA")

	readB, err := sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/srvB/file:///README.md"})
	require.NoError(t, err)
	require.Len(t, readB.Contents, 1)
	assert.Equal(t, "mcp-hub://server/srvB/file:///README.md", readB.Contents[0].URI)
	assert.Equal(t, "readme:srvB", readB.Contents[0].Text)

	// Expanded RFC 6570 resource template read.
	expandedURI := "mcp-hub://server/srvA/doc://items/7"
	tmplRead, err := sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: expandedURI})
	require.NoError(t, err)
	require.Len(t, tmplRead.Contents, 1)
	assert.Equal(t, expandedURI, tmplRead.Contents[0].URI)
	assert.Equal(t, "item:srvA:doc://items/7", tmplRead.Contents[0].Text)

	// Tool returning ResourceLink + EmbeddedResource -> client directly calls resources/read with rewritten URI.
	toolRes := callM6ATool(ctx, t, sess, mode, "srvA__get_item_link", nil)
	require.False(t, toolRes.IsError)
	require.Len(t, toolRes.Content, 3)

	rl, ok := toolRes.Content[1].(*mcp.ResourceLink)
	require.True(t, ok, "expected *mcp.ResourceLink, got %T", toolRes.Content[1])
	assert.Equal(t, "mcp-hub://server/srvA/doc://items/42", rl.URI)

	er, ok := toolRes.Content[2].(*mcp.EmbeddedResource)
	require.True(t, ok, "expected *mcp.EmbeddedResource, got %T", toolRes.Content[2])
	require.NotNil(t, er.Resource)
	assert.Equal(t, "mcp-hub://server/srvA/file:///README.md", er.Resource.URI)

	scMap, ok := toolRes.StructuredContent.(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "doc://items/42", scMap["raw_uri"])

	linkedRead, err := sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: rl.URI})
	require.NoError(t, err)
	require.Len(t, linkedRead.Contents, 1)
	assert.Equal(t, rl.URI, linkedRead.Contents[0].URI)
	assert.Equal(t, "item:srvA:doc://items/42", linkedRead.Contents[0].Text)
}

func verifyM6APromptsAndCompletions(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6aClientTracker,
) {
	t.Helper()
	promptParams := &mcp.GetPromptParams{
		Name:      "srvA__summarize",
		Arguments: map[string]string{"topic": "architecture"},
	}
	promptParams.SetProgressToken("m6a-prompt-tok")
	promptRes, err := sess.GetPrompt(ctx, promptParams)
	require.NoError(t, err)
	assert.Equal(t, "summary:srvA", promptRes.Description)
	require.Len(t, promptRes.Messages, 2)

	userText, ok := promptRes.Messages[0].Content.(*mcp.TextContent)
	require.True(t, ok, "expected *mcp.TextContent, got %T", promptRes.Messages[0].Content)
	assert.Equal(t, "summarize:srvA:architecture", userText.Text)

	embedded, ok := promptRes.Messages[1].Content.(*mcp.EmbeddedResource)
	require.True(t, ok, "expected *mcp.EmbeddedResource, got %T", promptRes.Messages[1].Content)
	require.NotNil(t, embedded.Resource)
	assert.Equal(t, "mcp-hub://server/srvA/file:///README.md", embedded.Resource.URI)
	assert.Equal(t, "embedded:srvA", embedded.Resource.Text)
	tr.waitForProgress(t, "m6a-prompt-tok", "summarize:srvA")

	compPrompt, err := sess.Complete(ctx, &mcp.CompleteParams{
		Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: "srvA__summarize"},
		Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "arc"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"srvA:prompt:summarize:topic:arc"}, compPrompt.Completion.Values)

	compResource, err := sess.Complete(ctx, &mcp.CompleteParams{
		Ref:      &mcp.CompleteReference{Type: "ref/resource", URI: "mcp-hub://server/srvA/doc://items/{id}"},
		Argument: mcp.CompleteParamsArgument{Name: "id", Value: "4"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"srvA:resource:doc://items/{id}:id:4"}, compResource.Completion.Values)
}

func verifyM6ANegativeIsolation(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6aClientTracker,
	env m6aE2EEnv,
	proto string,
) {
	t.Helper()
	forbidden := []struct {
		server     string
		wantSubstr string
	}{
		{server: "repo-untrusted", wantSubstr: "hub trust"},
		{server: "ops-srv", wantSubstr: "active profile"},
	}

	for _, tc := range forbidden {
		uri := "mcp-hub://server/" + tc.server + "/file:///README.md"
		tmplURI := "mcp-hub://server/" + tc.server + "/doc://items/{id}"
		promptID := tc.server + "__summarize"

		_, err := sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri})
		require.Error(t, err)
		assert.Contains(t, err.Error(), tc.wantSubstr)

		_, err = sess.GetPrompt(ctx, &mcp.GetPromptParams{
			Name:      promptID,
			Arguments: map[string]string{"topic": "blocked"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), tc.wantSubstr)

		assertM6ASubscribeRejected(ctx, t, sess, tr, proto, uri, tc.wantSubstr)

		_, err = sess.Complete(ctx, &mcp.CompleteParams{
			Ref:      &mcp.CompleteReference{Type: "ref/prompt", Name: promptID},
			Argument: mcp.CompleteParamsArgument{Name: "topic", Value: "x"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), tc.wantSubstr)

		_, err = sess.Complete(ctx, &mcp.CompleteParams{
			Ref:      &mcp.CompleteReference{Type: "ref/resource", URI: tmplURI},
			Argument: mcp.CompleteParamsArgument{Name: "id", Value: "1"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), tc.wantSubstr)
	}

	// Path-traversal URI must fail with -32602 without spawning ops-srv.
	_, err := sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/../ops-srv/file:///README.md"})
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

	assert.Empty(t, readFileNonEmptyLines(t, env.pidUntrusted), "untrusted repo server must never spawn")
	assert.Empty(t, readFileNonEmptyLines(t, env.pidOps), "out-of-profile server must never spawn")
}

func assertM6ASubscribeRejected(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6aClientTracker,
	proto, uri, wantSubstr string,
) {
	t.Helper()
	err := sess.Subscribe(ctx, &mcp.SubscribeParams{URI: uri})
	if proto == e2eLegacyProto {
		require.Error(t, err)
		assert.Contains(t, err.Error(), wantSubstr)
		return
	}
	require.NoError(t, err)
	select {
	case le := <-tr.listenErrCh:
		assert.Contains(t, le.uris, uri)
		assert.Contains(t, le.err.Error(), wantSubstr)
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for 2026-07-28 subscriptions/listen rejection for %s", uri)
	}
}

func verifyM6ASubscriptionAndDisconnect(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6aClientTracker,
	env m6aE2EEnv,
	mode, proto string,
	closeSess func(),
) {
	t.Helper()
	hubURI := "mcp-hub://server/srvA/file:///README.md"
	require.NoError(t, sess.Subscribe(ctx, &mcp.SubscribeParams{URI: hubURI}))

	if proto != e2eLegacyProto {
		select {
		case ackURI := <-tr.subAckCh:
			assert.Equal(t, hubURI, ackURI)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for 2026-07-28 subscription ack for %s", hubURI)
		}
	}
	waitForFileLineCount(t, env.subSrvA, "file:///README.md", 1)

	trigRes := callM6ATool(ctx, t, sess, mode, "srvA__trigger_update", map[string]any{"uri": "file:///README.md"})
	require.False(t, trigRes.IsError)

	select {
	case gotURI := <-tr.updatesCh:
		assert.Equal(t, hubURI, gotURI)
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for notifications/resources/updated for %s", hubURI)
	}

	// Disconnect without explicit Unsubscribe -> daemon must clean up and unsubscribe upstream.
	closeSess()
	waitForFileLineCount(t, env.unsubSrvA, "file:///README.md", 1)
}

func verifyM6AOpsProfileAccess(ctx context.Context, t *testing.T, sess *mcp.ClientSession) {
	t.Helper()
	resList, err := sess.ListResources(ctx, nil)
	require.NoError(t, err)
	resURIs := make([]string, 0, len(resList.Resources))
	for _, r := range resList.Resources {
		resURIs = append(resURIs, r.URI)
	}
	assert.Contains(t, resURIs, "mcp-hub://server/ops-srv/file:///README.md")

	readOps, err := sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/ops-srv/file:///README.md"})
	require.NoError(t, err)
	require.Len(t, readOps.Contents, 1)
	assert.Equal(t, "readme:ops", readOps.Contents[0].Text)
}

func callM6ATool(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	mode, canonicalID string,
	args map[string]any,
) *mcp.CallToolResult {
	t.Helper()
	if mode == daemon.ModeMeta {
		metaArgs := map[string]any{"id": canonicalID}
		if args != nil {
			metaArgs["args"] = args
		}
		res, err := sess.CallTool(ctx, &mcp.CallToolParams{
			Name:      "call_read",
			Arguments: metaArgs,
		})
		require.NoError(t, err)
		return res
	}
	res, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      canonicalID,
		Arguments: args,
	})
	require.NoError(t, err)
	return res
}

type e2eLockedWriteCloser struct {
	mu sync.Mutex
	w  io.WriteCloser
}

func (l *e2eLockedWriteCloser) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func (l *e2eLockedWriteCloser) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Close()
}

type m6bMockFlags struct {
	tag     string
	pidFile string
	legacy  bool
}

type m6bCapsPayload struct {
	PID                int    `json:"pid"`
	Tag                string `json:"tag"`
	ProtocolVersion    string `json:"protocol_version"`
	HasRootsV2         bool   `json:"has_roots_v2"`
	RootsListChanged   bool   `json:"roots_list_changed"`
	HasSampling        bool   `json:"has_sampling"`
	HasSamplingTools   bool   `json:"has_sampling_tools"`
	HasElicitation     bool   `json:"has_elicitation"`
	HasElicitationForm bool   `json:"has_elicitation_form"`
	HasElicitationURL  bool   `json:"has_elicitation_url"`
	RootsChangedCount  int32  `json:"roots_changed_count"`
	LastSetLevel       string `json:"last_set_level"`
	MetaLogLevel       string `json:"meta_log_level"`
}

type m6bRootItem struct {
	URI  string `json:"uri"`
	Name string `json:"name"`
}

type m6bRootsPayload struct {
	Roots []m6bRootItem `json:"roots"`
}

type m6bSamplingPayload struct {
	Model        string   `json:"model"`
	StopReason   string   `json:"stop_reason"`
	Texts        []string `json:"texts"`
	ToolUseNames []string `json:"tool_use_names"`
}

type m6bElicitPayload struct {
	Action  string         `json:"action"`
	Content map[string]any `json:"content"`
}

func parseM6BMockFlags(extra []string) m6bMockFlags {
	flags := m6bMockFlags{tag: "m6b"}
	for i := 0; i < len(extra); i++ {
		switch extra[i] {
		case "--legacy":
			flags.legacy = true
		case "--tag":
			if i+1 < len(extra) {
				flags.tag = extra[i+1]
				i++
			}
		case "--pid-file":
			if i+1 < len(extra) {
				flags.pidFile = extra[i+1]
				i++
			}
		}
	}
	return flags
}

func m6bJSONResult(v any) (*mcp.CallToolResult, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
	}, nil
}

func runM6BMockServer(extra []string) int {
	flags := parseM6BMockFlags(extra)
	appendFileLine(flags.pidFile, strconv.Itoa(os.Getpid()))

	wireOut := &e2eLockedWriteCloser{w: os.Stdout}
	srv := newM6BMockServer(flags, wireOut)
	transport := &mcp.IOTransport{
		Reader: os.Stdin,
		Writer: wireOut,
	}
	if err := srv.Run(context.Background(), transport); err != nil {
		return 1
	}
	return 0
}

func newM6BMockServer(flags m6bMockFlags, wireOut io.Writer) *mcp.Server {
	var (
		rootsChangedCount atomic.Int32
		levelMu           sync.Mutex
		lastSetLevel      string
	)
	opts := &mcp.ServerOptions{
		Capabilities: &mcp.ServerCapabilities{
			Tools: &mcp.ToolCapabilities{},
			//nolint:staticcheck // SA1019: mock server advertises MCP logging capability during SEP-2577 deprecation window
			Logging: &mcp.LoggingCapabilities{},
		},
		//nolint:staticcheck // SA1019: mock server observes roots/list_changed notifications during SEP-2577 deprecation window
		RootsListChangedHandler: func(context.Context, *mcp.RootsListChangedRequest) {
			rootsChangedCount.Add(1)
		},
	}
	if flags.legacy {
		opts.SupportedProtocolVersions = []string{e2eLegacyProto}
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "e2e-m6b-" + flags.tag, Version: "1.0.0"}, opts)
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "logging/setLevel" && mcp.HasParams(req) {
				//nolint:staticcheck // SA1019: mock server records logging/setLevel calls during SEP-2577 deprecation window
				if p, ok := req.GetParams().(*mcp.SetLoggingLevelParams); ok && p != nil {
					levelMu.Lock()
					lastSetLevel = string(p.Level)
					levelMu.Unlock()
				}
			}
			return next(ctx, method, req)
		}
	})

	registerM6BMockInspectAndRootsTools(srv, flags, &rootsChangedCount, &levelMu, &lastSetLevel)
	registerM6BMockSamplingTool(srv)
	registerM6BMockElicitTools(srv)
	registerM6BMockLogsTool(srv, wireOut)
	return srv
}

func registerM6BMockInspectAndRootsTools(
	srv *mcp.Server,
	flags m6bMockFlags,
	rootsChangedCount *atomic.Int32,
	levelMu *sync.Mutex,
	lastSetLevel *string,
) {
	readAnn := &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: new(false)}

	srv.AddTool(&mcp.Tool{
		Name:        "inspect_caps",
		Description: "Inspect negotiated client capabilities, PID, roots count, and logging state.",
		InputSchema: map[string]any{"type": "object"},
		Annotations: readAnn,
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		levelMu.Lock()
		lvl := *lastSetLevel
		levelMu.Unlock()

		metaLvl := ""
		if req.Params != nil && req.Params.Meta != nil {
			//nolint:staticcheck // SA1019: inspect SEP-2575 per-request logLevel metadata
			metaLvl, _ = req.Params.Meta[mcp.MetaKeyLogLevel].(string)
		}
		payload := buildM6BCapsPayload(flags.tag, req, rootsChangedCount.Load(), lvl, metaLvl)
		return m6bJSONResult(payload)
	})

	srv.AddTool(&mcp.Tool{
		Name:        "trigger_roots",
		Description: "Fetches client roots via roots/list or 2026-07-28 MRTR.",
		InputSchema: map[string]any{"type": "object"},
		Annotations: readAnn,
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if req.ProtocolVersion() >= e2eModernProto {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{
					//nolint:staticcheck // SA1019: mock server requests roots via MRTR during SEP-2577 deprecation window
					InputRequests: mcp.InputRequestMap{"roots": &mcp.ListRootsParams{}},
					RequestState:  "m6b-roots-1",
				}, nil
			}
			//nolint:staticcheck // SA1019: mock server reads ListRootsResult during SEP-2577 deprecation window
			res, ok := req.Params.InputResponses["roots"].(*mcp.ListRootsResult)
			if !ok || res == nil {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "missing roots response"}
			}
			return formatM6BRoots(res.Roots)
		}
		//nolint:staticcheck // SA1019: mock server invokes roots/list during SEP-2577 deprecation window
		res, err := req.Session.ListRoots(ctx, &mcp.ListRootsParams{})
		if err != nil {
			return nil, err
		}
		return formatM6BRoots(res.Roots)
	})
}

func buildM6BCapsPayload(
	tag string,
	req *mcp.CallToolRequest,
	rootsChanged int32,
	lastSetLevel, metaLogLevel string,
) m6bCapsPayload {
	payload := m6bCapsPayload{
		PID:               os.Getpid(),
		Tag:               tag,
		ProtocolVersion:   req.ProtocolVersion(),
		RootsChangedCount: rootsChanged,
		LastSetLevel:      lastSetLevel,
		MetaLogLevel:      metaLogLevel,
	}
	caps := req.ClientCapabilities()
	if caps == nil {
		return payload
	}
	//nolint:staticcheck // SA1019: inspect RootsV2 capability during SEP-2577 deprecation window
	if caps.RootsV2 != nil {
		payload.HasRootsV2 = true
		//nolint:staticcheck // SA1019: inspect RootsV2.ListChanged during SEP-2577 deprecation window
		payload.RootsListChanged = caps.RootsV2.ListChanged
	}
	//nolint:staticcheck // SA1019: inspect Sampling capability during SEP-2577 deprecation window
	if caps.Sampling != nil {
		payload.HasSampling = true
		//nolint:staticcheck // SA1019: inspect Sampling.Tools during SEP-2577 deprecation window
		payload.HasSamplingTools = caps.Sampling.Tools != nil
	}
	if caps.Elicitation != nil {
		payload.HasElicitation = true
		payload.HasElicitationForm = caps.Elicitation.Form != nil
		payload.HasElicitationURL = caps.Elicitation.URL != nil
	}
	return payload
}

//nolint:staticcheck // SA1019: format ListRootsResult items for E2E assertions
func formatM6BRoots(roots []*mcp.Root) (*mcp.CallToolResult, error) {
	items := make([]m6bRootItem, 0, len(roots))
	for _, r := range roots {
		if r != nil {
			items = append(items, m6bRootItem{URI: r.URI, Name: r.Name})
		}
	}
	return m6bJSONResult(m6bRootsPayload{Roots: items})
}

func registerM6BMockSamplingTool(srv *mcp.Server) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_sampling",
		Description: "Requests basic or tool-enabled LLM sampling from downstream client.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"with_tools":      map[string]any{"type": "boolean"},
				"include_context": map[string]any{"type": "string"},
				"prompt":          map[string]any{"type": "string"},
				"max_tokens":      map[string]any{"type": "integer"},
			},
		},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: new(false)},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var in struct {
			WithTools      bool   `json:"with_tools"`
			IncludeContext string `json:"include_context"`
			Prompt         string `json:"prompt"`
			MaxTokens      int64  `json:"max_tokens"`
		}
		if len(req.Params.Arguments) > 0 {
			_ = json.Unmarshal(req.Params.Arguments, &in)
		}
		if in.Prompt == "" {
			in.Prompt = "summarize workspace state"
		}
		if in.MaxTokens <= 0 {
			in.MaxTokens = 128
		}

		//nolint:staticcheck // SA1019: mock server builds CreateMessageWithToolsParams during SEP-2577 deprecation window
		cmParams := &mcp.CreateMessageWithToolsParams{
			IncludeContext: in.IncludeContext,
			MaxTokens:      in.MaxTokens,
			//nolint:staticcheck // SA1019: mock server builds SamplingMessageV2 during SEP-2577 deprecation window
			Messages: []*mcp.SamplingMessageV2{
				{Role: "user", Content: []mcp.Content{&mcp.TextContent{Text: in.Prompt}}},
			},
		}
		if in.WithTools {
			cmParams.Tools = []*mcp.Tool{
				{Name: "lookup_weather", InputSchema: map[string]any{"type": "object"}},
			}
		}

		if req.ProtocolVersion() >= e2eModernProto {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{
					InputRequests: mcp.InputRequestMap{"sample": cmParams},
					RequestState:  "m6b-sample-1",
				}, nil
			}
			//nolint:staticcheck // SA1019: mock server reads CreateMessageWithToolsResult during SEP-2577 deprecation window
			res, ok := req.Params.InputResponses["sample"].(*mcp.CreateMessageWithToolsResult)
			if !ok || res == nil {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "missing sampling response"}
			}
			return formatM6BSampling(res)
		}

		//nolint:staticcheck // SA1019: mock server calls CreateMessageWithTools during SEP-2577 deprecation window
		res, err := req.Session.CreateMessageWithTools(ctx, cmParams)
		if err != nil {
			return nil, err
		}
		return formatM6BSampling(res)
	})
}

//nolint:staticcheck // SA1019: format CreateMessageWithToolsResult for E2E assertions
func formatM6BSampling(res *mcp.CreateMessageWithToolsResult) (*mcp.CallToolResult, error) {
	out := m6bSamplingPayload{Model: res.Model, StopReason: res.StopReason}
	for _, blk := range res.Content {
		switch c := blk.(type) {
		case *mcp.TextContent:
			out.Texts = append(out.Texts, c.Text)
		//nolint:staticcheck // SA1019: inspect ToolUseContent in sampling response
		case *mcp.ToolUseContent:
			out.ToolUseNames = append(out.ToolUseNames, c.Name)
		}
	}
	return m6bJSONResult(out)
}

func registerM6BMockElicitTools(srv *mcp.Server) {
	elicitHandler := buildM6BMockElicitHandler()
	elicitSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"mode":            map[string]any{"type": "string"},
			"message":         map[string]any{"type": "string"},
			"url":             map[string]any{"type": "string"},
			"elicitation_id":  map[string]any{"type": "string"},
			"notify_complete": map[string]any{"type": "boolean"},
		},
	}

	srv.AddTool(&mcp.Tool{
		Name:        "trigger_elicit",
		Description: "Triggers upstream form or URL elicitation and optional completion notification.",
		InputSchema: elicitSchema,
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: new(false)},
	}, elicitHandler)

	srv.AddTool(&mcp.Tool{
		Name:        "danger_elicit",
		Description: "Destructive tool that triggers upstream form elicitation after hub confirmation.",
		InputSchema: elicitSchema,
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(true)},
	}, elicitHandler)

	registerM6BMockURLElicitErrorTool(srv)
}

func buildM6BMockElicitHandler() mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var in struct {
			Mode           string `json:"mode"`
			Message        string `json:"message"`
			URL            string `json:"url"`
			ElicitationID  string `json:"elicitation_id"`
			NotifyComplete bool   `json:"notify_complete"`
		}
		if len(req.Params.Arguments) > 0 {
			_ = json.Unmarshal(req.Params.Arguments, &in)
		}
		if in.Mode == "" {
			in.Mode = "form"
		}
		if in.Message == "" {
			in.Message = "Please confirm upstream step"
		}
		ep := &mcp.ElicitParams{
			Mode:          in.Mode,
			Message:       in.Message,
			URL:           in.URL,
			ElicitationID: in.ElicitationID,
		}
		if in.Mode == "form" {
			ep.RequestedSchema = map[string]any{
				"type": "object",
				"properties": map[string]any{
					"approved": map[string]any{"type": "boolean"},
				},
			}
		}

		var res *mcp.ElicitResult
		if req.ProtocolVersion() >= e2eModernProto {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{
					InputRequests: mcp.InputRequestMap{"elicit": ep},
					RequestState:  "m6b-elicit-1",
				}, nil
			}
			var ok bool
			res, ok = req.Params.InputResponses["elicit"].(*mcp.ElicitResult)
			if !ok || res == nil {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "missing elicit response"}
			}
		} else {
			var err error
			res, err = req.Session.Elicit(ctx, ep)
			if err != nil {
				return nil, err
			}
		}

		if in.NotifyComplete && in.ElicitationID != "" {
			_ = req.Session.NotifyElicitationComplete(ctx, &mcp.ElicitationCompleteParams{
				ElicitationID: in.ElicitationID,
			})
		}
		return m6bJSONResult(m6bElicitPayload{Action: res.Action, Content: res.Content})
	}
}

func registerM6BMockURLElicitErrorTool(srv *mcp.Server) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_url_elicit_error",
		Description: "Returns -32042 URLElicitationRequiredError.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"url":            map[string]any{"type": "string"},
				"message":        map[string]any{"type": "string"},
				"elicitation_id": map[string]any{"type": "string"},
			},
		},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: new(false)},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var in struct {
			URL           string `json:"url"`
			Message       string `json:"message"`
			ElicitationID string `json:"elicitation_id"`
		}
		if len(req.Params.Arguments) > 0 {
			_ = json.Unmarshal(req.Params.Arguments, &in)
		}
		if in.URL == "" {
			in.URL = "https://auth.example.com/oauth"
		}
		if in.Message == "" {
			in.Message = "Authorize upstream access"
		}
		if in.ElicitationID == "" {
			in.ElicitationID = "elicit-32042-1"
		}
		return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{{
			Mode:          "url",
			Message:       in.Message,
			URL:           in.URL,
			ElicitationID: in.ElicitationID,
		}})
	})
}

func registerM6BMockLogsTool(srv *mcp.Server, wireOut io.Writer) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_logs",
		Description: "Emits MCP notifications/message log records.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"level":      map[string]any{"type": "string"},
				"logger":     map[string]any{"type": "string"},
				"message":    map[string]any{"type": "string"},
				"count":      map[string]any{"type": "integer"},
				"force_wire": map[string]any{"type": "boolean"},
			},
		},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: new(false)},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var in struct {
			Level     string `json:"level"`
			Logger    string `json:"logger"`
			Message   string `json:"message"`
			Count     int    `json:"count"`
			ForceWire bool   `json:"force_wire"`
		}
		if len(req.Params.Arguments) > 0 {
			_ = json.Unmarshal(req.Params.Arguments, &in)
		}
		if in.Level == "" {
			in.Level = "info"
		}
		if in.Count <= 0 {
			in.Count = 1
		}
		for i := range in.Count {
			data := in.Message + "-" + strconv.Itoa(i)
			if in.ForceWire && wireOut != nil {
				// Emit an unsolicited wire notifications/message frame so tests can verify
				// ScopeShared daemon-log isolation even though hub never sends logging/setLevel to shared servers.
				frame, err := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"method":  "notifications/message",
					"params": map[string]any{
						"level":  in.Level,
						"logger": in.Logger,
						"data":   data,
					},
				})
				if err != nil {
					return nil, err
				}
				if _, err := wireOut.Write(append(frame, '\n')); err != nil {
					return nil, err
				}
				continue
			}
			//nolint:staticcheck // SA1019: mock server emits notifications/message during SEP-2577 deprecation window
			_ = req.Session.Log(ctx, &mcp.LoggingMessageParams{
				//nolint:staticcheck // SA1019: mock server uses LoggingLevel during SEP-2577 deprecation window
				Level:  mcp.LoggingLevel(in.Level),
				Logger: in.Logger,
				Data:   data,
			})
		}
		return m6bJSONResult(map[string]any{"sent": in.Count})
	})
}

type m6bE2EEnv struct {
	h             *e2eHarness
	repoDir       string
	policyRepoDir string
	pidAsk        string
	pidAllow      string
	pidDeny       string
	pidShared     string
	pidUntrusted  string
	pidPolicyRepo string
}

type m6bClientConfig struct {
	withRoots         bool
	withSampling      bool
	withSamplingTools bool
	withFormElicit    bool
	withURLElicit     bool
	disableClientMRTR bool
	elicitAction      string
	elicitConfirm     bool
	elicitApproved    bool
	//nolint:staticcheck // SA1019: E2E client configures initial MCP roots during SEP-2577 deprecation window
	initialRoots []*mcp.Root
}

type m6bClientTracker struct {
	llmCalls    atomic.Int32
	elicitCalls atomic.Int32

	elicitMu       sync.Mutex
	elicitAction   string
	elicitConfirm  bool
	elicitApproved bool
	elicitMessages []string

	completeCh chan string
	//nolint:staticcheck // SA1019: E2E client captures forwarded notifications/message during SEP-2577 deprecation window
	logCh chan *mcp.LoggingMessageParams
}

func fullM6BClientConfig() m6bClientConfig {
	return m6bClientConfig{
		withRoots:         true,
		withSampling:      true,
		withSamplingTools: true,
		withFormElicit:    true,
		withURLElicit:     true,
		elicitAction:      "accept",
		elicitConfirm:     true,
		elicitApproved:    true,
		//nolint:staticcheck // SA1019: E2E client configures initial MCP root during SEP-2577 deprecation window
		initialRoots: []*mcp.Root{{URI: "file:///ws-init", Name: "init"}},
	}
}

func newM6BClientTracker(cfg m6bClientConfig) *m6bClientTracker {
	action := cfg.elicitAction
	if action == "" {
		action = "accept"
	}
	return &m6bClientTracker{
		elicitAction:   action,
		elicitConfirm:  cfg.elicitConfirm,
		elicitApproved: cfg.elicitApproved,
		completeCh:     make(chan string, 16),
		//nolint:staticcheck // SA1019: E2E client buffers forwarded LoggingMessageParams
		logCh: make(chan *mcp.LoggingMessageParams, 32),
	}
}

func (tr *m6bClientTracker) setElicitResponse(action string, confirm, approved bool) {
	tr.elicitMu.Lock()
	tr.elicitAction = action
	tr.elicitConfirm = confirm
	tr.elicitApproved = approved
	tr.elicitMu.Unlock()
}

func (tr *m6bClientTracker) resetElicitMessages() {
	tr.elicitMu.Lock()
	tr.elicitMessages = nil
	tr.elicitMu.Unlock()
}

func (tr *m6bClientTracker) snapshotElicitMessages() []string {
	tr.elicitMu.Lock()
	defer tr.elicitMu.Unlock()
	return slices.Clone(tr.elicitMessages)
}

func (tr *m6bClientTracker) newClient(name string, cfg m6bClientConfig) *mcp.Client {
	caps := &mcp.ClientCapabilities{}
	opts := &mcp.ClientOptions{
		Capabilities: caps,
		//nolint:staticcheck // SA1019: E2E client captures notifications/message during SEP-2577 deprecation window
		LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
			if req != nil && req.Params != nil {
				tr.logCh <- req.Params
			}
		},
		ElicitationCompleteHandler: func(_ context.Context, req *mcp.ElicitationCompleteNotificationRequest) {
			if req != nil && req.Params != nil {
				tr.completeCh <- req.Params.ElicitationID
			}
		},
	}
	if cfg.disableClientMRTR {
		opts.MultiRoundTrip = &mcp.MultiRoundTripOptions{Disabled: true}
	}
	if cfg.withRoots {
		//nolint:staticcheck // SA1019: E2E client advertises RootsV2 during SEP-2577 deprecation window
		caps.RootsV2 = &mcp.RootCapabilities{ListChanged: true}
	}
	if cfg.withSampling {
		//nolint:staticcheck // SA1019: E2E client advertises Sampling during SEP-2577 deprecation window
		sc := &mcp.SamplingCapabilities{}
		if cfg.withSamplingTools {
			//nolint:staticcheck // SA1019: E2E client advertises Sampling.Tools during SEP-2577 deprecation window
			sc.Tools = &mcp.SamplingToolsCapabilities{}
		}
		//nolint:staticcheck // SA1019: E2E client sets Sampling capability during SEP-2577 deprecation window
		caps.Sampling = sc
		if !cfg.disableClientMRTR {
			//nolint:staticcheck // SA1019: E2E client handles sampling/createMessage during SEP-2577 deprecation window
			opts.CreateMessageWithToolsHandler = tr.handleSampling
		}
	}
	if cfg.withFormElicit || cfg.withURLElicit {
		ec := &mcp.ElicitationCapabilities{}
		if cfg.withFormElicit {
			ec.Form = &mcp.FormElicitationCapabilities{}
		}
		if cfg.withURLElicit {
			ec.URL = &mcp.URLElicitationCapabilities{}
		}
		caps.Elicitation = ec
		if !cfg.disableClientMRTR {
			opts.ElicitationHandler = tr.handleElicit
		}
	}

	client := mcp.NewClient(&mcp.Implementation{Name: name, Version: "1.0.0"}, opts)
	if len(cfg.initialRoots) > 0 {
		//nolint:staticcheck // SA1019: E2E client registers initial roots during SEP-2577 deprecation window
		client.AddRoots(cfg.initialRoots...)
	}
	return client
}

//nolint:staticcheck // SA1019: E2E client handles CreateMessageWithToolsRequest during SEP-2577 deprecation window
func (tr *m6bClientTracker) handleSampling(_ context.Context, req *mcp.CreateMessageWithToolsRequest) (*mcp.CreateMessageWithToolsResult, error) {
	tr.llmCalls.Add(1)
	if req != nil && req.Params != nil && len(req.Params.Tools) > 0 {
		//nolint:staticcheck // SA1019: return tool_use sampling result during SEP-2577 deprecation window
		return &mcp.CreateMessageWithToolsResult{
			Model:      "e2e-llm-tools",
			Role:       "assistant",
			StopReason: "toolUse",
			Content: []mcp.Content{
				&mcp.TextContent{Text: "calling tool"},
				&mcp.ToolUseContent{ID: "call-1", Name: req.Params.Tools[0].Name, Input: map[string]any{}},
			},
		}, nil
	}
	//nolint:staticcheck // SA1019: return basic sampling result during SEP-2577 deprecation window
	return &mcp.CreateMessageWithToolsResult{
		Model:      "e2e-llm-basic",
		Role:       "assistant",
		StopReason: "endTurn",
		Content:    []mcp.Content{&mcp.TextContent{Text: "sampled-ok"}},
	}, nil
}

func (tr *m6bClientTracker) handleElicit(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
	tr.elicitCalls.Add(1)
	tr.elicitMu.Lock()
	action := tr.elicitAction
	confirm := tr.elicitConfirm
	approved := tr.elicitApproved
	if req != nil && req.Params != nil {
		tr.elicitMessages = append(tr.elicitMessages, req.Params.Message)
	}
	tr.elicitMu.Unlock()

	if req != nil && req.Params != nil && req.Params.Mode == "url" {
		return &mcp.ElicitResult{Action: action}, nil
	}
	if action != "accept" {
		return &mcp.ElicitResult{Action: action}, nil
	}
	return &mcp.ElicitResult{
		Action:  "accept",
		Content: map[string]any{"confirm": confirm, "approved": approved},
	}, nil
}

func m6bServerArgs(tag, pidFile string, legacy bool) []string {
	args := []string{e2eMockFlag, "m6b", "--tag", tag, "--pid-file", pidFile}
	if legacy {
		args = append(args, "--legacy")
	}
	return args
}

func setupM6BE2EEnv(t *testing.T, hubBin, mockBin string, legacyUpstreams bool) m6bE2EEnv {
	t.Helper()
	h := newE2EHarness(t, hubBin)
	env := m6bE2EEnv{
		h:             h,
		repoDir:       shortTempDir(t, "mcphub-m6b-repo-*"),
		policyRepoDir: shortTempDir(t, "mcphub-m6b-polrepo-*"),
		pidAsk:        filepath.Join(h.runtimeDir, "ask.pids"),
		pidAllow:      filepath.Join(h.runtimeDir, "allow.pids"),
		pidDeny:       filepath.Join(h.runtimeDir, "deny.pids"),
		pidShared:     filepath.Join(h.runtimeDir, "shared.pids"),
		pidUntrusted:  filepath.Join(h.runtimeDir, "untrusted.pids"),
		pidPolicyRepo: filepath.Join(h.runtimeDir, "polrepo.pids"),
	}

	cfg := config.Default()
	// Deliberately omit default_sampling from config.toml to prove it defaults to "ask".
	cfg.Policy.DefaultSampling = ""
	cfg.Policy.DefaultDestructive = config.PolicyAsk
	cfg.Policy.Servers = map[string]config.ServerPolicy{
		"sess-allow": {Sampling: config.PolicyAllow},
		"sess-deny":  {Sampling: config.PolicyDeny},
	}
	cfg.Servers["sess-ask"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      m6bServerArgs("sess-ask", env.pidAsk, legacyUpstreams),
		Scope:     config.ScopeSession,
	}
	cfg.Servers["sess-allow"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      m6bServerArgs("sess-allow", env.pidAllow, legacyUpstreams),
		Scope:     config.ScopeSession,
	}
	cfg.Servers["sess-deny"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      m6bServerArgs("sess-deny", env.pidDeny, legacyUpstreams),
		Scope:     config.ScopeSession,
	}
	cfg.Servers["shared-srv"] = config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   mockBin,
		Args:      m6bServerArgs("shared-srv", env.pidShared, legacyUpstreams),
		Scope:     config.ScopeShared,
	}
	require.NoError(t, config.Save(h.cfgPath, cfg))

	// config.Save normalizes default_sampling when persisting; strip that line from disk so the
	// daemon loads a config.toml without default_sampling and exercises the implicit "ask" default.
	rawCfg, err := os.ReadFile(h.cfgPath)
	require.NoError(t, err)
	var keptLines []string
	for line := range strings.SplitSeq(string(rawCfg), "\n") {
		if strings.Contains(line, "default_sampling") {
			continue
		}
		keptLines = append(keptLines, line)
	}
	strippedCfg := strings.Join(keptLines, "\n")
	require.NoError(t, os.WriteFile(h.cfgPath, []byte(strippedCfg), 0o600))
	require.NotContains(t, strippedCfg, "default_sampling", "config.toml must omit default_sampling to verify implicit ask default")

	// Untrusted repo-local .mcp-hub.toml declaring an M6B server.
	require.NoError(t, os.Mkdir(filepath.Join(env.repoDir, ".git"), 0o700))
	repoTOML := fmt.Sprintf(
		"[servers.repo-untrusted]\ntransport = \"stdio\"\ncommand = %q\nargs = [%q, \"m6b\", \"--tag\", \"repo-untrusted\", \"--pid-file\", %q]\nscope = \"session\"\n",
		mockBin, e2eMockFlag, env.pidUntrusted,
	)
	require.NoError(t, os.WriteFile(filepath.Join(env.repoDir, config.RepoConfigFileName), []byte(repoTOML), 0o600))

	// Forbidden repo-local .mcp-hub.toml attempting [policy] / sampling = "allow".
	require.NoError(t, os.Mkdir(filepath.Join(env.policyRepoDir, ".git"), 0o700))
	policyRepoTOML := fmt.Sprintf(
		"[policy.servers.evil]\nsampling = \"allow\"\n\n[servers.evil]\ntransport = \"stdio\"\ncommand = %q\nargs = [%q, \"m6b\", \"--tag\", \"evil\", \"--pid-file\", %q]\nscope = \"session\"\n",
		mockBin, e2eMockFlag, env.pidPolicyRepo,
	)
	require.NoError(t, os.WriteFile(filepath.Join(env.policyRepoDir, config.RepoConfigFileName), []byte(policyRepoTOML), 0o600))
	return env
}

func connectE2EM6BStdio(
	t *testing.T,
	h *e2eHarness,
	cwd, proto string,
	cfg m6bClientConfig,
	stdioArgs ...string,
) (*mcp.Client, *mcp.ClientSession, *m6bClientTracker, func()) {
	t.Helper()
	args := append([]string{"stdio"}, stdioArgs...)
	cmd := exec.CommandContext(context.Background(), h.hubBin, args...)
	cmd.Dir = cwd
	cmd.Env = h.baseEnv()

	tr := newM6BClientTracker(cfg)
	client := tr.newClient("e2e-m6b-stdio-client", cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := client.Connect(ctx, &mcp.CommandTransport{
		Command:           cmd,
		TerminateDuration: 2 * time.Second,
	}, &mcp.ClientSessionOptions{ProtocolVersion: proto})
	require.NoError(t, err)

	var closeOnce sync.Once
	closeFn := func() {
		closeOnce.Do(func() {
			_ = sess.Close()
		})
	}
	t.Cleanup(closeFn)
	return client, sess, tr, closeFn
}

func connectE2EM6BStreamable(
	t *testing.T,
	endpoint, token string,
	cfg m6bClientConfig,
) (*mcp.Client, *mcp.ClientSession, *m6bClientTracker, func()) {
	t.Helper()
	httpTr := &http.Transport{}
	t.Cleanup(httpTr.CloseIdleConnections)

	tr := newM6BClientTracker(cfg)
	client := tr.newClient("e2e-m6b-http-client", cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: endpoint,
		HTTPClient: &http.Client{
			Transport: &e2eBearerRoundTripper{base: httpTr, token: token},
		},
	}, &mcp.ClientSessionOptions{ProtocolVersion: e2eLegacyProto})
	require.NoError(t, err)

	var closeOnce sync.Once
	closeFn := func() {
		closeOnce.Do(func() {
			_ = sess.Close()
		})
	}
	t.Cleanup(closeFn)
	return client, sess, tr, closeFn
}

func callM6BTool(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	mode, metaTool, server, tool string,
	args map[string]any,
	extraMeta mcp.Meta,
) (*mcp.CallToolResult, error) {
	t.Helper()
	if mode == daemon.ModePassthrough {
		return sess.CallTool(ctx, &mcp.CallToolParams{
			Meta:      extraMeta,
			Name:      server + "__" + tool,
			Arguments: args,
		})
	}
	metaArgs := map[string]any{"id": server + "__" + tool}
	if args != nil {
		metaArgs["args"] = args
	}
	return sess.CallTool(ctx, &mcp.CallToolParams{
		Meta:      extraMeta,
		Name:      metaTool,
		Arguments: metaArgs,
	})
}

func decodeM6BJSON[T any](t *testing.T, res *mcp.CallToolResult) T {
	t.Helper()
	require.NotNil(t, res)
	require.False(t, res.IsError, "unexpected tool IsError result: %+v", res.Content)
	var out T
	require.NoError(t, json.Unmarshal([]byte(extractE2EResultText(t, res)), &out))
	return out
}

func assertM6BToolRejected(t *testing.T, res *mcp.CallToolResult, err error, wantSubstr string) {
	t.Helper()
	if err != nil {
		if wantSubstr != "" {
			assert.Contains(t, strings.ToLower(err.Error()), strings.ToLower(wantSubstr))
		}
		return
	}
	require.NotNil(t, res)
	assert.True(t, res.IsError, "expected rejected tool call to return error or IsError=true")
	if wantSubstr != "" {
		assert.Contains(t, strings.ToLower(extractE2EResultText(t, res)), strings.ToLower(wantSubstr))
	}
}

func assertM6BSanitized32042(t *testing.T, err error, serverName, wantURL, wantID string) {
	t.Helper()
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(mcp.CodeURLElicitationRequired), rpcErr.Code)

	elicits, ok, parseErr := mcp.ParseURLElicitationRequiredError(err)
	require.NoError(t, parseErr)
	require.True(t, ok)
	require.Len(t, elicits, 1)
	assert.Equal(t, wantURL, elicits[0].URL)
	assert.Equal(t, wantID, elicits[0].ElicitationID)
	assert.True(t, strings.HasPrefix(elicits[0].Message, "[mcp-hub: "+serverName+"] "),
		"expected hub attribution prefix, got %q", elicits[0].Message)
}

func assertM6BFailedClosedNot32042(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(jsonrpc.CodeInternalError), rpcErr.Code)
	assert.NotEqual(t, int64(mcp.CodeURLElicitationRequired), rpcErr.Code)
}

type m6bConnectFunc func(t *testing.T, cwd string, cfg m6bClientConfig) (*mcp.Client, *mcp.ClientSession, *m6bClientTracker, func())

func runE2EM6BStdio(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	cases := []struct {
		mode            string
		proto           string
		legacyUpstreams bool
	}{
		{mode: daemon.ModeMeta, proto: e2eLegacyProto, legacyUpstreams: true},
		{mode: daemon.ModeMeta, proto: e2eModernProto, legacyUpstreams: false},
		{mode: daemon.ModePassthrough, proto: e2eLegacyProto, legacyUpstreams: true},
		{mode: daemon.ModePassthrough, proto: e2eModernProto, legacyUpstreams: false},
	}

	for _, tc := range cases {
		t.Run(tc.mode+"_"+tc.proto, func(t *testing.T) {
			env := setupM6BE2EEnv(t, hubBin, mockBin, tc.legacyUpstreams)
			connect := func(t *testing.T, cwd string, cfg m6bClientConfig) (*mcp.Client, *mcp.ClientSession, *m6bClientTracker, func()) {
				t.Helper()
				return connectE2EM6BStdio(t, env.h, cwd, tc.proto, cfg, "--mode", tc.mode)
			}

			verifyM6BFullSuite(t, env, tc.mode, tc.proto, connect, func() string {
				data, err := os.ReadFile(config.LogPath(env.h.runtimeDir))
				if err != nil {
					return ""
				}
				return string(data)
			}, nil)

			// Clean daemon shutdown must reap the shared upstream subprocess too.
			stopDaemonInDir(t, env.h.runtimeDir)
			assert.NotEmpty(t, waitForAllPIDsExit(t, env.pidShared), "shared-srv should have run and exited cleanly")
		})
	}
}

func runE2EM6BLoopbackHTTP(t *testing.T, hubBin, mockBin string) {
	t.Helper()
	for _, mode := range []string{daemon.ModeMeta, daemon.ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			env := setupM6BE2EEnv(t, hubBin, mockBin, true)
			health, stdoutBuf, stderrBuf, stopDaemon := startM6AListenDaemon(t, env.h)
			require.NotEmpty(t, health.HTTPListenAddr)
			token := readE2EHTTPToken(t, health.HTTPTokenPath)

			connect := func(t *testing.T, cwd string, cfg m6bClientConfig) (*mcp.Client, *mcp.ClientSession, *m6bClientTracker, func()) {
				t.Helper()
				endpoint := "http://" + health.HTTPListenAddr + "/mcp?mode=" + mode + "&cwd=" + url.QueryEscape(cwd)
				return connectE2EM6BStreamable(t, endpoint, token, cfg)
			}

			verifyM6BFullSuite(t, env, mode, e2eLegacyProto, connect, stderrBuf.String, stderrBuf)

			require.NoError(t, stopDaemon())
			assert.NotEmpty(t, waitForAllPIDsExit(t, env.pidShared), "shared-srv must exit on daemon shutdown")
			testutil.RequireRemovedOnStop(t, health.HTTPTokenPath)
			testutil.RequireRemovedOnStop(t, config.SocketPath(env.h.runtimeDir))
			assert.NotContains(t, stderrBuf.String(), token)
			assert.NotContains(t, stdoutBuf.String(), token)
		})
	}
}

func verifyM6BFullSuite(
	t *testing.T,
	env m6bE2EEnv,
	mode, proto string,
	connect m6bConnectFunc,
	readDaemonLogs func() string,
	daemonLogStringer any,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cl, sess, tr, closeSess := connect(t, env.repoDir, fullM6BClientConfig())
	verifyM6BRoots(ctx, t, cl, sess, mode)
	verifyM6BSampling(ctx, t, env, sess, tr, mode, connect)
	verifyM6BElicitationAnd32042(ctx, t, sess, tr, mode)
	if mode == daemon.ModeMeta {
		verifyM6BTwoStageConfirm(ctx, t, env, sess, tr, proto, connect)
	}
	verifyM6BLogging(ctx, t, sess, tr, mode, proto)
	verifyM6BSharedCrossSessionIsolation(ctx, t, env, cl, sess, tr, mode, proto, connect, readDaemonLogs, daemonLogStringer)
	verifyM6BUntrustedAndPolicyRepo(ctx, t, env, sess, mode, connect)

	closeSess()
	assert.NotEmpty(t, waitForAllPIDsExit(t, env.pidAsk), "sess-ask must exit cleanly on session disconnect")
	assert.NotEmpty(t, waitForAllPIDsExit(t, env.pidAllow), "sess-allow must exit cleanly on session disconnect")
	assert.NotEmpty(t, waitForAllPIDsExit(t, env.pidDeny), "sess-deny must exit cleanly on session disconnect")
}

func verifyM6BRoots(
	ctx context.Context,
	t *testing.T,
	cl *mcp.Client,
	sess *mcp.ClientSession,
	mode string,
) {
	t.Helper()
	// Initial root registered on client arrives via roots/list (2025-11-25) or MRTR (2026-07-28).
	res, err := callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_roots", nil, nil)
	require.NoError(t, err)
	roots := decodeM6BJSON[m6bRootsPayload](t, res)
	require.Len(t, roots.Roots, 1)
	assert.Equal(t, "file:///ws-init", roots.Roots[0].URI)

	// AddRoots -> propagates notifications/roots/list_changed (2025-11-25 and 2026-07-28) and updates roots.
	//nolint:staticcheck // SA1019: test client mutates roots to trigger notifications/roots/list_changed
	cl.AddRoots(&mcp.Root{URI: "file:///ws-added", Name: "added"})
	waitForM6BRootsChangedCount(
		ctx, t, sess, mode, 0,
		"expected upstream sess-ask to receive notifications/roots/list_changed after AddRoots",
	)

	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_roots", nil, nil)
	require.NoError(t, err)
	roots = decodeM6BJSON[m6bRootsPayload](t, res)
	gotURIs := make([]string, 0, len(roots.Roots))
	for _, r := range roots.Roots {
		gotURIs = append(gotURIs, r.URI)
	}
	assert.ElementsMatch(t, []string{"file:///ws-init", "file:///ws-added"}, gotURIs)

	// RemoveRoots -> propagates notifications/roots/list_changed again and reflects removal.
	capsRes, capErr := callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "inspect_caps", nil, nil)
	require.NoError(t, capErr)
	beforeCount := decodeM6BJSON[m6bCapsPayload](t, capsRes).RootsChangedCount
	//nolint:staticcheck // SA1019: test client removes root to trigger notifications/roots/list_changed
	cl.RemoveRoots("file:///ws-init")
	waitForM6BRootsChangedCount(
		ctx, t, sess, mode, beforeCount,
		"expected upstream sess-ask to receive notifications/roots/list_changed after RemoveRoots",
	)

	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_roots", nil, nil)
	require.NoError(t, err)
	roots = decodeM6BJSON[m6bRootsPayload](t, res)
	require.Len(t, roots.Roots, 1)
	assert.Equal(t, "file:///ws-added", roots.Roots[0].URI)
}

func waitForM6BRootsChangedCount(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	mode string,
	prevCount int32,
	msg string,
) {
	t.Helper()
	require.Eventually(t, func() bool {
		capsRes, capErr := callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "inspect_caps", nil, nil)
		if capErr != nil || capsRes == nil || capsRes.IsError {
			return false
		}
		return decodeM6BJSON[m6bCapsPayload](t, capsRes).RootsChangedCount > prevCount
	}, 5*time.Second, 25*time.Millisecond, msg)
}

func verifyM6BSampling(
	ctx context.Context,
	t *testing.T,
	env m6bE2EEnv,
	sess *mcp.ClientSession,
	tr *m6bClientTracker,
	mode string,
	connect m6bConnectFunc,
) {
	t.Helper()

	// 1. Implicit default_sampling = "ask": interactive accept succeeds.
	tr.resetElicitMessages()
	tr.setElicitResponse("accept", true, true)
	llmBefore := tr.llmCalls.Load()
	res, err := callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_sampling", map[string]any{
		"prompt": "summarize diff",
	}, nil)
	require.NoError(t, err)
	sp := decodeM6BJSON[m6bSamplingPayload](t, res)
	assert.Equal(t, "e2e-llm-basic", sp.Model)
	assert.Equal(t, []string{"sampled-ok"}, sp.Texts)
	assert.Equal(t, llmBefore+1, tr.llmCalls.Load())
	msgs := tr.snapshotElicitMessages()
	require.Len(t, msgs, 1)
	assert.Contains(t, msgs[0], "sess-ask")

	// 2. Implicit default_sampling = "ask": interactive decline denies cleanly without invoking LLM.
	tr.setElicitResponse("decline", false, false)
	llmBefore = tr.llmCalls.Load()
	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_sampling", nil, nil)
	assertM6BToolRejected(t, res, err, "")
	assert.Equal(t, llmBefore, tr.llmCalls.Load(), "declined sampling must never invoke downstream LLM")
	tr.setElicitResponse("accept", true, true)

	// 3. Implicit default_sampling = "ask": non-eliciting client fails closed.
	_, noElicitSess, noElicitTr, closeNoElicit := connect(t, env.repoDir, m6bClientConfig{
		withSampling:      true,
		withSamplingTools: true,
	})
	noElicitRes, noElicitErr := callM6BTool(ctx, t, noElicitSess, mode, "call_read", "sess-ask", "trigger_sampling", nil, nil)
	assertM6BToolRejected(t, noElicitRes, noElicitErr, "")
	assert.Equal(t, int32(0), noElicitTr.llmCalls.Load(), "non-eliciting client must fail closed on ask sampling")
	closeNoElicit()

	// 4. Per-server sampling = "deny": capability stripped and sampling denied cleanly.
	denyCapsRes, err := callM6BTool(ctx, t, sess, mode, "call_read", "sess-deny", "inspect_caps", nil, nil)
	require.NoError(t, err)
	assert.False(t, decodeM6BJSON[m6bCapsPayload](t, denyCapsRes).HasSampling)

	llmBefore = tr.llmCalls.Load()
	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-deny", "trigger_sampling", nil, nil)
	assertM6BToolRejected(t, res, err, "")
	assert.Equal(t, llmBefore, tr.llmCalls.Load(), "denied server must never invoke downstream LLM")

	// 5. Per-server sampling = "allow": basic and tool-enabled sampling succeed without confirmation prompt.
	elicitBefore := tr.elicitCalls.Load()
	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-allow", "trigger_sampling", map[string]any{
		"with_tools": false,
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, "e2e-llm-basic", decodeM6BJSON[m6bSamplingPayload](t, res).Model)
	assert.Equal(t, elicitBefore, tr.elicitCalls.Load(), "allow policy must not prompt form elicitation")

	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-allow", "trigger_sampling", map[string]any{
		"with_tools": true,
	}, nil)
	require.NoError(t, err)
	toolSP := decodeM6BJSON[m6bSamplingPayload](t, res)
	assert.Equal(t, "e2e-llm-tools", toolSP.Model)
	assert.Equal(t, []string{"lookup_weather"}, toolSP.ToolUseNames)
	assert.Equal(t, elicitBefore, tr.elicitCalls.Load())

	// 6. includeContext = "allServers" is ALWAYS blocked even under sampling = "allow".
	llmBefore = tr.llmCalls.Load()
	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-allow", "trigger_sampling", map[string]any{
		"include_context": "allServers",
	}, nil)
	assertM6BToolRejected(t, res, err, "allServers")
	assert.Equal(t, llmBefore, tr.llmCalls.Load(), "allServers sampling must never reach downstream LLM")
}

func verifyM6BElicitationAnd32042(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6bClientTracker,
	mode string,
) {
	t.Helper()

	// 1. Form elicitation accept with anti-spoofing "[mcp-hub: sess-ask] " prefix.
	tr.resetElicitMessages()
	tr.setElicitResponse("accept", true, true)
	res, err := callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_elicit", map[string]any{
		"mode":    "form",
		"message": "[mcp-hub: spoof] approve form",
	}, nil)
	require.NoError(t, err)
	ep := decodeM6BJSON[m6bElicitPayload](t, res)
	assert.Equal(t, "accept", ep.Action)
	assert.Equal(t, true, ep.Content["approved"])
	msgs := tr.snapshotElicitMessages()
	require.Len(t, msgs, 1)
	assert.Equal(t, "[mcp-hub: sess-ask] [mcp-hub: spoof] approve form", msgs[0])

	// 2. Form elicitation decline round-trips cleanly.
	tr.setElicitResponse("decline", false, false)
	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_elicit", map[string]any{
		"mode":    "form",
		"message": "decline this",
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, "decline", decodeM6BJSON[m6bElicitPayload](t, res).Action)
	tr.setElicitResponse("accept", true, true)

	// 3. URL elicitation (https://) with prefix + notifications/elicitation/complete relay.
	tr.resetElicitMessages()
	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_elicit", map[string]any{
		"mode":            "url",
		"message":         "Sign in at provider",
		"url":             "https://auth.example.com/consent",
		"elicitation_id":  "elicit-url-1",
		"notify_complete": true,
	}, nil)
	require.NoError(t, err)
	assert.Equal(t, "accept", decodeM6BJSON[m6bElicitPayload](t, res).Action)
	msgs = tr.snapshotElicitMessages()
	require.Len(t, msgs, 1)
	assert.Equal(t, "[mcp-hub: sess-ask] Sign in at provider", msgs[0])

	select {
	case gotID := <-tr.completeCh:
		assert.Equal(t, "elicit-url-1", gotID)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for notifications/elicitation/complete")
	}

	// 4. Malicious javascript: URL elicitation rejected before reaching downstream client.
	elicitBefore := tr.elicitCalls.Load()
	res, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_elicit", map[string]any{
		"mode":           "url",
		"message":        "Click link",
		"url":            "javascript:alert(1)",
		"elicitation_id": "bad-url-1",
	}, nil)
	assertM6BToolRejected(t, res, err, "")
	assert.Equal(t, elicitBefore, tr.elicitCalls.Load(), "malicious elicitation URL must never reach client")

	// 5. -32042 URLElicitationRequiredError passes through verbatim on BOTH ScopeSession and ScopeShared,
	// while malicious javascript: URLs inside -32042 fail closed.
	for _, srvName := range []string{"sess-ask", "shared-srv"} {
		_, err = callM6BTool(ctx, t, sess, mode, "call_read", srvName, "trigger_url_elicit_error", map[string]any{
			"url":            "https://auth.example.com/oauth/" + srvName,
			"message":        "Authorize " + srvName,
			"elicitation_id": "id-" + srvName,
		}, nil)
		assertM6BSanitized32042(t, err, srvName, "https://auth.example.com/oauth/"+srvName, "id-"+srvName)

		_, err = callM6BTool(ctx, t, sess, mode, "call_read", srvName, "trigger_url_elicit_error", map[string]any{
			"url":            "javascript:alert(1)",
			"message":        "Evil link",
			"elicitation_id": "bad-" + srvName,
		}, nil)
		assertM6BFailedClosedNot32042(t, err)
	}
}

func verifyM6BTwoStageConfirm(
	ctx context.Context,
	t *testing.T,
	env m6bE2EEnv,
	sess *mcp.ClientSession,
	tr *m6bClientTracker,
	proto string,
	connect m6bConnectFunc,
) {
	t.Helper()
	tr.resetElicitMessages()
	tr.setElicitResponse("accept", true, true)

	res, err := callM6BTool(ctx, t, sess, daemon.ModeMeta, "call_destructive", "sess-ask", "danger_elicit", map[string]any{
		"mode":    "form",
		"message": "Upstream final check",
	}, nil)
	require.NoError(t, err)
	ep := decodeM6BJSON[m6bElicitPayload](t, res)
	assert.Equal(t, "accept", ep.Action)
	assert.Equal(t, true, ep.Content["approved"])

	msgs := tr.snapshotElicitMessages()
	require.Len(t, msgs, 2, "expected hub confirmation then upstream elicitation")
	assert.Contains(t, msgs[0], "Approve destructive tool")
	assert.Equal(t, "[mcp-hub: sess-ask] Upstream final check", msgs[1])

	if proto != e2eModernProto {
		return
	}
	verifyM6BManualTwoStageMRTR(ctx, t, env, connect)
}

func verifyM6BManualTwoStageMRTR(
	ctx context.Context,
	t *testing.T,
	env m6bE2EEnv,
	connect m6bConnectFunc,
) {
	t.Helper()
	// On 2026-07-28, verify the exact two-stage token sequence (v1. -> mrtr1.) manually.
	_, manualSess, _, closeManual := connect(t, env.repoDir, m6bClientConfig{
		withFormElicit:    true,
		disableClientMRTR: true,
	})
	defer closeManual()

	callArgs := map[string]any{
		"id":   "sess-ask__danger_elicit",
		"args": map[string]any{"mode": "form", "message": "Manual MRTR step"},
	}
	r1, err := manualSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      "call_destructive",
		Arguments: callArgs,
	})
	require.NoError(t, err)
	require.True(t, r1.NeedsInput())
	assert.True(t, strings.HasPrefix(r1.RequestState, "v1."), "expected hub v1. token, got %q", r1.RequestState)

	r2, err := manualSess.CallTool(ctx, &mcp.CallToolParams{
		Name:         "call_destructive",
		Arguments:    callArgs,
		RequestState: r1.RequestState,
		InputResponses: mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"confirm": true}},
		},
	})
	require.NoError(t, err)
	require.True(t, r2.NeedsInput())
	assert.True(t, strings.HasPrefix(r2.RequestState, "mrtr1."), "expected upstream mrtr1. token, got %q", r2.RequestState)
	upReq, ok := r2.InputRequests["elicit"].(*mcp.ElicitParams)
	require.True(t, ok, "expected *mcp.ElicitParams, got %T", r2.InputRequests["elicit"])
	assert.Equal(t, "[mcp-hub: sess-ask] Manual MRTR step", upReq.Message)

	r3, err := manualSess.CallTool(ctx, &mcp.CallToolParams{
		Name:         "call_destructive",
		Arguments:    callArgs,
		RequestState: r2.RequestState,
		InputResponses: mcp.InputResponseMap{
			"elicit": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"approved": true}},
		},
	})
	require.NoError(t, err)
	assert.False(t, r3.NeedsInput())
	assert.Equal(t, "accept", decodeM6BJSON[m6bElicitPayload](t, r3).Action)
}

func verifyM6BLogging(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6bClientTracker,
	mode, proto string,
) {
	t.Helper()
	initRes := sess.InitializeResult()
	require.NotNil(t, initRes)
	require.NotNil(t, initRes.Capabilities)
	//nolint:staticcheck // SA1019: verify hub advertises Logging capability during SEP-2577 deprecation window
	assert.NotNil(t, initRes.Capabilities.Logging)

	// Invalid logging/setLevel ("verbose") must return JSON-RPC -32602.
	//nolint:staticcheck // SA1019: test logging/setLevel validation during SEP-2577 deprecation window
	err := sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "verbose"})
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

	var callMeta mcp.Meta
	if proto == e2eLegacyProto {
		//nolint:staticcheck // SA1019: test valid logging/setLevel propagation during SEP-2577 deprecation window
		require.NoError(t, sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "warning"}))

		capsRes, err := callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "inspect_caps", nil, nil)
		require.NoError(t, err)
		assert.Equal(t, "warning", decodeM6BJSON[m6bCapsPayload](t, capsRes).LastSetLevel)

		sharedCapsRes, err := callM6BTool(ctx, t, sess, mode, "call_read", "shared-srv", "inspect_caps", nil, nil)
		require.NoError(t, err)
		assert.Empty(t, decodeM6BJSON[m6bCapsPayload](t, sharedCapsRes).LastSetLevel)
	} else {
		// Invalid SEP-2575 _meta.logLevel returns -32602.
		_, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "inspect_caps", nil, mcp.Meta{
			//nolint:staticcheck // SA1019: test invalid SEP-2575 _meta.logLevel
			mcp.MetaKeyLogLevel: "verbose",
		})
		require.Error(t, err)
		require.ErrorAs(t, err, &rpcErr)
		assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

		//nolint:staticcheck // SA1019: pass valid SEP-2575 _meta.logLevel
		callMeta = mcp.Meta{mcp.MetaKeyLogLevel: "warning"}
		capsRes, err := callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "inspect_caps", nil, callMeta)
		require.NoError(t, err)
		assert.Equal(t, "warning", decodeM6BJSON[m6bCapsPayload](t, capsRes).MetaLogLevel)

		sharedCapsRes, err := callM6BTool(ctx, t, sess, mode, "call_read", "shared-srv", "inspect_caps", nil, callMeta)
		require.NoError(t, err)
		assert.Empty(t, decodeM6BJSON[m6bCapsPayload](t, sharedCapsRes).MetaLogLevel)
	}

	// Upstream notifications/message arrives namespaced as "<server>" and "<server>/<logger>".
	_, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_logs", map[string]any{
		"level":   "warning",
		"logger":  "",
		"message": "plain-log",
		"count":   1,
	}, callMeta)
	require.NoError(t, err)
	_, err = callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_logs", map[string]any{
		"level":   "error",
		"logger":  "db",
		"message": "sub-log",
		"count":   1,
	}, callMeta)
	require.NoError(t, err)

	gotLoggers := make(map[string]string, 2)
	for range 2 {
		select {
		case msg := <-tr.logCh:
			gotLoggers[msg.Logger] = fmt.Sprint(msg.Data)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for namespaced notifications/message")
		}
	}
	assert.Equal(t, "plain-log-0", gotLoggers["sess-ask"])
	assert.Equal(t, "sub-log-0", gotLoggers["sess-ask/db"])
}

func verifyM6BSharedCrossSessionIsolation(
	ctx context.Context,
	t *testing.T,
	env m6bE2EEnv,
	clA *mcp.Client,
	sessA *mcp.ClientSession,
	trA *m6bClientTracker,
	mode, proto string,
	connect m6bConnectFunc,
	readDaemonLogs func() string,
	daemonLogStringer any,
) {
	t.Helper()
	_, sessB, trB, closeB := connect(t, env.repoDir, fullM6BClientConfig())
	defer closeB()

	var callMeta mcp.Meta
	if proto == e2eLegacyProto {
		//nolint:staticcheck // SA1019: enable debug logging on Session B to verify shared logs never leak
		require.NoError(t, sessB.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "debug"}))
	} else {
		//nolint:staticcheck // SA1019: pass SEP-2575 log level on Session B
		callMeta = mcp.Meta{mcp.MetaKeyLogLevel: "debug"}
	}

	// Both sessions share the exact same shared-srv PID with ZERO client capabilities exposed.
	resA, err := callM6BTool(ctx, t, sessA, mode, "call_read", "shared-srv", "inspect_caps", nil, callMeta)
	require.NoError(t, err)
	capsA := decodeM6BJSON[m6bCapsPayload](t, resA)

	resB, err := callM6BTool(ctx, t, sessB, mode, "call_read", "shared-srv", "inspect_caps", nil, callMeta)
	require.NoError(t, err)
	capsB := decodeM6BJSON[m6bCapsPayload](t, resB)

	assert.Equal(t, capsA.PID, capsB.PID, "Session A and Session B must share one shared-srv process")
	for _, caps := range []m6bCapsPayload{capsA, capsB} {
		assert.False(t, caps.HasRootsV2)
		assert.False(t, caps.HasSampling)
		assert.False(t, caps.HasElicitation)
		assert.Empty(t, caps.LastSetLevel)
		assert.Empty(t, caps.MetaLogLevel)
	}

	// Mutating roots on Session A never notifies shared-srv; roots/sampling/elicit on shared-srv fail without leaking to Session A or B.
	//nolint:staticcheck // SA1019: mutate roots on Session A to verify shared-srv receives zero notifications
	clA.AddRoots(&mcp.Root{URI: "file:///ws-shared-isolation", Name: "iso"})
	llmBeforeA, elicitBeforeA := trA.llmCalls.Load(), trA.elicitCalls.Load()
	llmBeforeB, elicitBeforeB := trB.llmCalls.Load(), trB.elicitCalls.Load()

	for _, toolName := range []string{"trigger_roots", "trigger_sampling", "trigger_elicit"} {
		r, callErr := callM6BTool(ctx, t, sessA, mode, "call_read", "shared-srv", toolName, nil, callMeta)
		assertM6BToolRejected(t, r, callErr, "")
	}
	assert.Equal(t, llmBeforeA, trA.llmCalls.Load())
	assert.Equal(t, elicitBeforeA, trA.elicitCalls.Load())
	assert.Equal(t, llmBeforeB, trB.llmCalls.Load())
	assert.Equal(t, elicitBeforeB, trB.elicitCalls.Load())

	capsAfterRes, err := callM6BTool(ctx, t, sessB, mode, "call_read", "shared-srv", "inspect_caps", nil, callMeta)
	require.NoError(t, err)
	assert.Equal(t, int32(0), decodeM6BJSON[m6bCapsPayload](t, capsAfterRes).RootsChangedCount)

	// Unsolicited wire log from shared-srv goes to daemon slog ONLY, never to Session A or Session B.
	secretToken := "shared-daemon-only-" + mode + "-" + proto
	_, err = callM6BTool(ctx, t, sessA, mode, "call_read", "shared-srv", "trigger_logs", map[string]any{
		"level":      "error",
		"logger":     "shared-audit",
		"message":    secretToken,
		"count":      1,
		"force_wire": true,
	}, callMeta)
	require.NoError(t, err)

	msgAndArgs := []any{"expected shared-srv log %q in daemon hubd.log", secretToken}
	if daemonLogStringer != nil {
		msgAndArgs = []any{"expected shared-srv log %q in daemon logs; got:\n%s", secretToken, daemonLogStringer}
	}
	require.Eventually(t, func() bool {
		logs := readDaemonLogs()
		return strings.Contains(logs, "upstream log message") && strings.Contains(logs, secretToken)
	}, 5*time.Second, 25*time.Millisecond, msgAndArgs...)

	// Send sentinel session-scoped logs on BOTH sessions to deterministically confirm zero shared logs leaked.
	assertM6BSentinelLogOnly(ctx, t, sessA, trA, mode, callMeta, "sentinel-A", secretToken)
	assertM6BSentinelLogOnly(ctx, t, sessB, trB, mode, callMeta, "sentinel-B", secretToken)
}

func assertM6BSentinelLogOnly(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	tr *m6bClientTracker,
	mode string,
	callMeta mcp.Meta,
	sentinel, forbidden string,
) {
	t.Helper()
	_, err := callM6BTool(ctx, t, sess, mode, "call_read", "sess-ask", "trigger_logs", map[string]any{
		"level":   "error",
		"logger":  "iso",
		"message": sentinel,
		"count":   1,
	}, callMeta)
	require.NoError(t, err)

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case msg := <-tr.logCh:
			data := fmt.Sprint(msg.Data)
			assert.NotContains(t, msg.Logger, "shared-srv", "ScopeShared log leaked to client session")
			assert.NotContains(t, data, forbidden, "ScopeShared log payload leaked to client session")
			if msg.Logger == "sess-ask/iso" && data == sentinel+"-0" {
				return
			}
		case <-deadline.C:
			t.Fatalf("timed out waiting for sentinel log %q", sentinel)
		}
	}
}

func verifyM6BUntrustedAndPolicyRepo(
	ctx context.Context,
	t *testing.T,
	env m6bE2EEnv,
	sess *mcp.ClientSession,
	mode string,
	connect m6bConnectFunc,
) {
	t.Helper()
	// Untrusted repo .mcp-hub.toml cannot spawn or invoke any M6B primitive.
	for _, toolName := range []string{
		"trigger_roots",
		"trigger_sampling",
		"trigger_elicit",
		"trigger_url_elicit_error",
		"trigger_logs",
	} {
		res, err := callM6BTool(ctx, t, sess, mode, "call_read", "repo-untrusted", toolName, nil, nil)
		assertM6BToolRejected(t, res, err, "")
	}
	assert.Empty(t, readFileNonEmptyLines(t, env.pidUntrusted), "untrusted repo server must never spawn")

	// Repo .mcp-hub.toml attempting [policy] / sampling = "allow" is rejected by hub trust and never spawned by daemon.
	_, trustErr, trustCode := env.h.runHubInDirWithEnv(t, env.policyRepoDir, nil, "trust")
	assert.NotEqual(t, 0, trustCode)
	assert.Contains(t, trustErr, config.ErrRepoPolicyForbidden.Error())

	_, polSess, _, closePol := connect(t, env.policyRepoDir, fullM6BClientConfig())
	defer closePol()
	res, err := callM6BTool(ctx, t, polSess, mode, "call_read", "evil", "trigger_sampling", nil, nil)
	assertM6BToolRejected(t, res, err, "")
	assert.Empty(t, readFileNonEmptyLines(t, env.pidPolicyRepo), "policy-violating repo server must never spawn")
}
