package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	sessionBridgeMockFlag         = "--mock-session-bridge-upstream"
	sessionBridgeRawStateMockFlag = "--mock-raw-state-upstream"
)

func init() {
	if len(os.Args) >= 2 {
		switch os.Args[1] {
		case sessionBridgeMockFlag:
			os.Exit(runSessionBridgeMockUpstream(os.Args[2:]))
		case sessionBridgeRawStateMockFlag:
			os.Exit(runRawStateMockUpstream())
		}
	}
}

type sbMockConfig struct {
	legacy     bool
	markerFile string
}

type sbCapsPayload struct {
	ProtocolVersion    string `json:"protocol_version"`
	HasRootsV2         bool   `json:"has_roots_v2"`
	RootsListChanged   bool   `json:"roots_list_changed"`
	HasSampling        bool   `json:"has_sampling"`
	HasSamplingTools   bool   `json:"has_sampling_tools"`
	HasElicitation     bool   `json:"has_elicitation"`
	HasElicitationForm bool   `json:"has_elicitation_form"`
	HasElicitationURL  bool   `json:"has_elicitation_url"`
	RootsChangedCount  int32  `json:"roots_changed_count"`
	SetLevelCount      int32  `json:"set_level_count"`
	LastSetLevel       string `json:"last_set_level"`
	MetaLogLevel       string `json:"meta_log_level"`
}

type sbRootsPayload struct {
	Roots []sbRootItem `json:"roots"`
}

type sbRootItem struct {
	URI  string `json:"uri"`
	Name string `json:"name"`
}

type sbSamplingPayload struct {
	Model        string   `json:"model"`
	StopReason   string   `json:"stop_reason"`
	Texts        []string `json:"texts"`
	ToolUseNames []string `json:"tool_use_names"`
}

type sbElicitPayload struct {
	Action  string         `json:"action"`
	Content map[string]any `json:"content"`
}

func runSessionBridgeMockUpstream(args []string) int {
	var cfg sbMockConfig
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--legacy":
			cfg.legacy = true
		case "--marker-file":
			if i+1 < len(args) {
				cfg.markerFile = args[i+1]
				i++
			}
		}
	}
	srv := buildSessionBridgeMockServer(cfg)
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func buildSessionBridgeMockServer(cfg sbMockConfig) *mcp.Server {
	var (
		rootsChangedCount atomic.Int32
		setLevelCount     atomic.Int32
		levelMu           sync.Mutex
		lastSetLevel      string
	)
	opts := &mcp.ServerOptions{
		Capabilities: &mcp.ServerCapabilities{
			Tools:     &mcp.ToolCapabilities{ListChanged: false},
			Resources: &mcp.ResourceCapabilities{Subscribe: false, ListChanged: false},
			Prompts:   &mcp.PromptCapabilities{ListChanged: false},
			//nolint:staticcheck // SA1019: mock server advertises logging capability
			Logging: &mcp.LoggingCapabilities{},
		},
		//nolint:staticcheck // SA1019: mock server tracks roots/list_changed notifications
		RootsListChangedHandler: func(context.Context, *mcp.RootsListChangedRequest) {
			rootsChangedCount.Add(1)
		},
	}
	if cfg.legacy {
		opts.SupportedProtocolVersions = []string{pool.LegacyProtocolVersion}
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-sb-upstream", Version: "1.0.0"}, opts)
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == mcpMethodSetLevel && mcp.HasParams(req) {
				//nolint:staticcheck // SA1019: mock server records logging/setLevel calls
				if p, ok := req.GetParams().(*mcp.SetLoggingLevelParams); ok && p != nil {
					setLevelCount.Add(1)
					levelMu.Lock()
					lastSetLevel = string(p.Level)
					levelMu.Unlock()
				}
			}
			return next(ctx, method, req)
		}
	})

	addSBMockInspectTool(srv, &rootsChangedCount, &setLevelCount, &levelMu, &lastSetLevel)
	addSBMockRootsTool(srv)
	addSBMockSamplingTool(srv)
	addSBMockElicitTools(srv, cfg.markerFile)
	addSBMockMultiStepTool(srv)
	addSBMockStateOnlyTool(srv)
	addSBMockURLElicitErrorTool(srv)
	addSBMockLogsTool(srv)
	addSBMockResourcesAndPrompts(srv)
	return srv
}

func addSBMockInspectTool(
	srv *mcp.Server,
	rootsChangedCount *atomic.Int32,
	setLevelCount *atomic.Int32,
	levelMu *sync.Mutex,
	lastSetLevel *string,
) {
	srv.AddTool(&mcp.Tool{
		Name:        "inspect_caps",
		Description: "inspect negotiated client capabilities and logging state",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		caps := req.ClientCapabilities()
		levelMu.Lock()
		lvl := *lastSetLevel
		levelMu.Unlock()
		metaLvl := ""
		if req.Params != nil && req.Params.Meta != nil {
			//nolint:staticcheck // SA1019: inspect SEP-2575 logLevel metadata
			metaLvl, _ = req.Params.Meta[mcp.MetaKeyLogLevel].(string)
		}
		payload := sbCapsPayload{
			ProtocolVersion:   req.ProtocolVersion(),
			RootsChangedCount: rootsChangedCount.Load(),
			SetLevelCount:     setLevelCount.Load(),
			LastSetLevel:      lvl,
			MetaLogLevel:      metaLvl,
		}
		if caps != nil {
			//nolint:staticcheck // SA1019: inspect client RootsV2 capability
			if caps.RootsV2 != nil {
				payload.HasRootsV2 = true
				//nolint:staticcheck // SA1019: inspect client RootsV2.ListChanged
				payload.RootsListChanged = caps.RootsV2.ListChanged
			}
			//nolint:staticcheck // SA1019: inspect client Sampling capability
			if caps.Sampling != nil {
				payload.HasSampling = true
				//nolint:staticcheck // SA1019: inspect client Sampling.Tools
				payload.HasSamplingTools = caps.Sampling.Tools != nil
			}
			if caps.Elicitation != nil {
				payload.HasElicitation = true
				payload.HasElicitationForm = caps.Elicitation.Form != nil
				payload.HasElicitationURL = caps.Elicitation.URL != nil
			}
		}
		return jsonTextResult(payload)
	})
}

func addSBMockRootsTool(srv *mcp.Server) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_roots",
		Description: "fetches client roots",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if req.ProtocolVersion() >= modernProtocolVersion {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{
					//nolint:staticcheck // SA1019: mock server uses MRTR ListRootsParams
					InputRequests: mcp.InputRequestMap{"roots": &mcp.ListRootsParams{}},
					RequestState:  "up-roots-1",
				}, nil
			}
			//nolint:staticcheck // SA1019: mock server reads MRTR ListRootsResult
			res, ok := req.Params.InputResponses["roots"].(*mcp.ListRootsResult)
			if !ok || res == nil {
				return nil, invalidParamsError("missing roots response")
			}
			return formatRootsPayload(res.Roots)
		}
		//nolint:staticcheck // SA1019: mock server calls legacy ListRoots
		res, err := req.Session.ListRoots(ctx, &mcp.ListRootsParams{})
		if err != nil {
			return nil, err
		}
		return formatRootsPayload(res.Roots)
	})
}

//nolint:staticcheck // SA1019: format ListRootsResult items for test assertions
func formatRootsPayload(roots []*mcp.Root) (*mcp.CallToolResult, error) {
	out := sbRootsPayload{Roots: make([]sbRootItem, 0, len(roots))}
	for _, r := range roots {
		if r != nil {
			out.Roots = append(out.Roots, sbRootItem{URI: r.URI, Name: r.Name})
		}
	}
	return jsonTextResult(out)
}

func addSBMockSamplingTool(srv *mcp.Server) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_sampling",
		Description: "requests LLM sampling from downstream client",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"with_tools":      map[string]any{"type": "boolean"},
				"include_context": map[string]any{"type": "string"},
				"prompt":          map[string]any{"type": "string"},
				"max_tokens":      map[string]any{"type": "integer"},
			},
		},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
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
			in.Prompt = "hello from upstream"
		}
		if in.MaxTokens <= 0 {
			in.MaxTokens = 128
		}
		//nolint:staticcheck // SA1019: mock server constructs CreateMessageWithToolsParams
		cmParams := &mcp.CreateMessageWithToolsParams{
			IncludeContext: in.IncludeContext,
			MaxTokens:      in.MaxTokens,
			//nolint:staticcheck // SA1019: mock server constructs SamplingMessageV2
			Messages: []*mcp.SamplingMessageV2{
				{Role: "user", Content: []mcp.Content{&mcp.TextContent{Text: in.Prompt}}},
			},
		}
		if in.WithTools {
			cmParams.Tools = []*mcp.Tool{
				{Name: "lookup_weather", InputSchema: map[string]any{"type": "object"}},
			}
		}

		if req.ProtocolVersion() >= modernProtocolVersion {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{
					InputRequests: mcp.InputRequestMap{"sample": cmParams},
					RequestState:  "up-sample-1",
				}, nil
			}
			//nolint:staticcheck // SA1019: mock server reads CreateMessageWithToolsResult
			res, ok := req.Params.InputResponses["sample"].(*mcp.CreateMessageWithToolsResult)
			if !ok || res == nil {
				return nil, invalidParamsError("missing sampling response")
			}
			return formatSamplingPayload(res)
		}
		//nolint:staticcheck // SA1019: mock server calls legacy CreateMessageWithTools
		res, err := req.Session.CreateMessageWithTools(ctx, cmParams)
		if err != nil {
			return nil, err
		}
		return formatSamplingPayload(res)
	})
}

//nolint:staticcheck // SA1019: format CreateMessageWithToolsResult for test assertions
func formatSamplingPayload(res *mcp.CreateMessageWithToolsResult) (*mcp.CallToolResult, error) {
	p := sbSamplingPayload{Model: res.Model, StopReason: res.StopReason}
	for _, blk := range res.Content {
		switch c := blk.(type) {
		case *mcp.TextContent:
			p.Texts = append(p.Texts, c.Text)
		//nolint:staticcheck // SA1019: inspect ToolUseContent in sampling response
		case *mcp.ToolUseContent:
			p.ToolUseNames = append(p.ToolUseNames, c.Name)
		}
	}
	return jsonTextResult(p)
}

func addSBMockElicitTools(srv *mcp.Server, markerFile string) {
	elicitHandler := func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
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
			in.Mode = elicitModeForm
		}
		if in.Message == "" {
			in.Message = "Please approve action"
		}
		ep := &mcp.ElicitParams{
			Mode:          in.Mode,
			Message:       in.Message,
			URL:           in.URL,
			ElicitationID: in.ElicitationID,
		}
		if in.Mode == elicitModeForm {
			ep.RequestedSchema = map[string]any{
				"type": "object",
				"properties": map[string]any{
					"approved": map[string]any{"type": "boolean"},
				},
			}
		}

		var res *mcp.ElicitResult
		if req.ProtocolVersion() >= modernProtocolVersion {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{
					InputRequests: mcp.InputRequestMap{"elicit": ep},
					RequestState:  "up-elicit-1",
				}, nil
			}
			var ok bool
			res, ok = req.Params.InputResponses["elicit"].(*mcp.ElicitResult)
			if !ok || res == nil {
				return nil, invalidParamsError("missing elicit response")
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
		return jsonTextResult(sbElicitPayload{Action: res.Action, Content: res.Content})
	}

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
		Description: "triggers upstream elicitation",
		InputSchema: elicitSchema,
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, elicitHandler)

	srv.AddTool(&mcp.Tool{
		Name:        "danger_elicit",
		Description: "destructive tool that also elicits upstream input",
		InputSchema: elicitSchema,
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: new(true)},
	}, elicitHandler)

	srv.AddTool(&mcp.Tool{
		Name:        "slow_elicit",
		Description: "blocks in elicitation to test disconnect cleanup",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if markerFile != "" {
			_ = os.WriteFile(markerFile, []byte("entered\n"), 0o600)
		}
		res, err := req.Session.Elicit(ctx, &mcp.ElicitParams{
			Mode:    elicitModeForm,
			Message: "Waiting for disconnect",
			RequestedSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"ok": map[string]any{"type": "boolean"}},
			},
		})
		if err != nil {
			return nil, err
		}
		return jsonTextResult(sbElicitPayload{Action: res.Action, Content: res.Content})
	})
}

func addSBMockMultiStepTool(srv *mcp.Server) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_multi_step",
		Description: "chains roots then form elicitation across two rounds",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		ep := &mcp.ElicitParams{
			Mode:    elicitModeForm,
			Message: "Confirm step 2",
			RequestedSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"note": map[string]any{"type": "string"}},
			},
		}
		if req.ProtocolVersion() >= modernProtocolVersion {
			switch req.Params.RequestState {
			case "":
				return &mcp.CallToolResult{
					//nolint:staticcheck // SA1019: mock multi-step MRTR roots
					InputRequests: mcp.InputRequestMap{"step1": &mcp.ListRootsParams{}},
					RequestState:  "multi-step-1",
				}, nil
			case "multi-step-1":
				//nolint:staticcheck // SA1019: mock multi-step MRTR roots response
				rootsRes, ok := req.Params.InputResponses["step1"].(*mcp.ListRootsResult)
				if !ok || rootsRes == nil {
					return nil, invalidParamsError("missing step1 roots")
				}
				return &mcp.CallToolResult{
					InputRequests: mcp.InputRequestMap{"step2": ep},
					RequestState:  fmt.Sprintf("multi-step-2:%d", len(rootsRes.Roots)),
				}, nil
			default:
				elicitRes, ok := req.Params.InputResponses["step2"].(*mcp.ElicitResult)
				if !ok || elicitRes == nil {
					return nil, invalidParamsError("missing step2 elicit")
				}
				return jsonTextResult(map[string]any{
					"state":  req.Params.RequestState,
					"action": elicitRes.Action,
					"note":   elicitRes.Content["note"],
				})
			}
		}

		//nolint:staticcheck // SA1019: mock legacy multi-step roots
		rootsRes, err := req.Session.ListRoots(ctx, &mcp.ListRootsParams{})
		if err != nil {
			return nil, err
		}
		elicitRes, err := req.Session.Elicit(ctx, ep)
		if err != nil {
			return nil, err
		}
		return jsonTextResult(map[string]any{
			"state":  fmt.Sprintf("multi-step-2:%d", len(rootsRes.Roots)),
			"action": elicitRes.Action,
			"note":   elicitRes.Content["note"],
		})
	})
}

func addSBMockStateOnlyTool(srv *mcp.Server) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_state_only",
		Description: "returns state-only MRTR continuation with empty inputRequests",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if req.ProtocolVersion() >= modernProtocolVersion && req.Params.RequestState == "" {
			return &mcp.CallToolResult{RequestState: "up-state-only-1"}, nil
		}
		return jsonTextResult(map[string]any{"resumed": req.Params.RequestState})
	})
}

func addSBMockURLElicitErrorTool(srv *mcp.Server) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_url_elicit_error",
		Description: "returns -32042 URLElicitationRequiredError",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"url":            map[string]any{"type": "string"},
				"message":        map[string]any{"type": "string"},
				"elicitation_id": map[string]any{"type": "string"},
				"malformed":      map[string]any{"type": "boolean"},
			},
		},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var in struct {
			URL           string `json:"url"`
			Message       string `json:"message"`
			ElicitationID string `json:"elicitation_id"`
			Malformed     bool   `json:"malformed"`
		}
		if len(req.Params.Arguments) > 0 {
			_ = json.Unmarshal(req.Params.Arguments, &in)
		}
		if in.Malformed {
			return nil, &jsonrpc.Error{
				Code:    mcp.CodeURLElicitationRequired,
				Message: "bad payload",
				Data:    json.RawMessage(`{"elicitations":"not-an-array"}`),
			}
		}
		if in.URL == "" {
			in.URL = "https://auth.example.com/connect"
		}
		if in.Message == "" {
			in.Message = "Authorize upstream tool"
		}
		if in.ElicitationID == "" {
			in.ElicitationID = "elicit-tool-1"
		}
		return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
			{
				Mode:          elicitModeURL,
				Message:       in.Message,
				URL:           in.URL,
				ElicitationID: in.ElicitationID,
			},
		})
	})
}

func addSBMockLogsTool(srv *mcp.Server) {
	srv.AddTool(&mcp.Tool{
		Name:        "trigger_logs",
		Description: "emits MCP notifications/message log records",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"level":   map[string]any{"type": "string"},
				"logger":  map[string]any{"type": "string"},
				"message": map[string]any{"type": "string"},
				"count":   map[string]any{"type": "integer"},
			},
		},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var in struct {
			Level   string `json:"level"`
			Logger  string `json:"logger"`
			Message string `json:"message"`
			Count   int    `json:"count"`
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
			//nolint:staticcheck // SA1019: mock server emits notifications/message
			_ = req.Session.Log(ctx, &mcp.LoggingMessageParams{
				//nolint:staticcheck // SA1019: mock server uses LoggingLevel
				Level:  mcp.LoggingLevel(in.Level),
				Logger: in.Logger,
				Data:   fmt.Sprintf("%s-%d", in.Message, i),
			})
		}
		return jsonTextResult(map[string]any{"sent": in.Count})
	})
}

func addSBMockResourcesAndPrompts(srv *mcp.Server) {
	srv.AddResource(&mcp.Resource{
		URI:      "file:///mrtr-res",
		Name:     "mrtr-res",
		MIMEType: "text/plain",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		ep := &mcp.ElicitParams{
			Mode:    elicitModeForm,
			Message: "Read secret resource?",
			RequestedSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"ok": map[string]any{"type": "boolean"}},
			},
		}
		var res *mcp.ElicitResult
		if req.ProtocolVersion() >= modernProtocolVersion {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.ReadResourceResult{
					InputRequests: mcp.InputRequestMap{"confirm": ep},
					RequestState:  "res-state-1",
				}, nil
			}
			var ok bool
			res, ok = req.Params.InputResponses["confirm"].(*mcp.ElicitResult)
			if !ok || res == nil {
				return nil, invalidParamsError("missing resource confirm response")
			}
		} else {
			var err error
			res, err = req.Session.Elicit(ctx, ep)
			if err != nil {
				return nil, err
			}
		}
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{URI: req.Params.URI, MIMEType: "text/plain", Text: "res-action=" + res.Action},
			},
		}, nil
	})

	srv.AddResource(&mcp.Resource{
		URI:      "file:///elicit-err-res",
		Name:     "elicit-err-res",
		MIMEType: "text/plain",
	}, func(_ context.Context, _ *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
			{
				Mode:          elicitModeURL,
				Message:       "Sign in for resource",
				URL:           "https://auth.example.com/resource",
				ElicitationID: "res-elicit-1",
			},
		})
	})

	srv.AddResource(&mcp.Resource{
		URI:      "file:///bad-url-res",
		Name:     "bad-url-res",
		MIMEType: "text/plain",
	}, func(_ context.Context, _ *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
			{
				Mode:          elicitModeURL,
				Message:       "Malicious resource link",
				URL:           "javascript:alert(1)",
				ElicitationID: "bad-res-1",
			},
		})
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "mrtr_prompt",
		Description: "prompt that requests elicitation",
	}, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		ep := &mcp.ElicitParams{
			Mode:    elicitModeForm,
			Message: "Approve prompt render?",
			RequestedSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"ok": map[string]any{"type": "boolean"}},
			},
		}
		var res *mcp.ElicitResult
		if req.ProtocolVersion() >= modernProtocolVersion {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.GetPromptResult{
					InputRequests: mcp.InputRequestMap{"confirm": ep},
					RequestState:  "prompt-state-1",
				}, nil
			}
			var ok bool
			res, ok = req.Params.InputResponses["confirm"].(*mcp.ElicitResult)
			if !ok || res == nil {
				return nil, invalidParamsError("missing prompt confirm response")
			}
		} else {
			var err error
			res, err = req.Session.Elicit(ctx, ep)
			if err != nil {
				return nil, err
			}
		}
		return &mcp.GetPromptResult{
			Messages: []*mcp.PromptMessage{
				{Role: "user", Content: &mcp.TextContent{Text: "prompt-action=" + res.Action}},
			},
		}, nil
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "elicit_err_prompt",
		Description: "prompt returning -32042",
	}, func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
			{
				Mode:          elicitModeURL,
				Message:       "Sign in for prompt",
				URL:           "https://auth.example.com/prompt",
				ElicitationID: "prompt-elicit-1",
			},
		})
	})

	srv.AddPrompt(&mcp.Prompt{
		Name:        "bad_url_prompt",
		Description: "prompt returning bad -32042 URL",
	}, func(_ context.Context, _ *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return nil, mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
			{
				Mode:          elicitModeURL,
				Message:       "Bad file link",
				URL:           "file:///etc/passwd",
				ElicitationID: "bad-prompt-1",
			},
		})
	})
}

func sbMockServerConfig(scope string, extraArgs ...string) config.ServerConfig {
	args := append([]string{sessionBridgeMockFlag}, extraArgs...)
	return config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   os.Args[0],
		Args:      args,
		Scope:     scope,
	}
}

func connectUDSMCPClient(
	t *testing.T,
	sockPath, mode, protocolVersion string,
	clientOpts *mcp.ClientOptions,
	roots ...*mcp.Root, //nolint:staticcheck // SA1019: test helper configures client roots
) (*mcp.Client, *mcp.ClientSession) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := DialMCP(ctx, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       mode,
		Version:    "1.0.0",
	})
	require.NoError(t, err)

	cl := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, clientOpts)
	if len(roots) > 0 {
		//nolint:staticcheck // SA1019: test helper adds initial client roots
		cl.AddRoots(roots...)
	}
	var sessOpts *mcp.ClientSessionOptions
	if protocolVersion != "" {
		sessOpts = &mcp.ClientSessionOptions{ProtocolVersion: protocolVersion}
	}
	sess, err := cl.Connect(ctx, &mcp.IOTransport{Reader: io.NopCloser(conn), Writer: conn}, sessOpts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sess.Close() })
	return cl, sess
}

func callHubTool(
	ctx context.Context,
	t *testing.T,
	sess *mcp.ClientSession,
	mode, metaTool, server, tool string,
	args map[string]any,
	extraMeta mcp.Meta,
) (*mcp.CallToolResult, error) {
	t.Helper()
	if mode == ModePassthrough {
		p := &mcp.CallToolParams{
			Meta:      extraMeta,
			Name:      server + "__" + tool,
			Arguments: args,
		}
		return sess.CallTool(ctx, p)
	}
	metaArgs := map[string]any{"id": server + "__" + tool}
	if args != nil {
		metaArgs["args"] = args
	}
	p := &mcp.CallToolParams{
		Meta:      extraMeta,
		Name:      metaTool,
		Arguments: metaArgs,
	}
	return sess.CallTool(ctx, p)
}

func decodeToolJSONResult[T any](t *testing.T, res *mcp.CallToolResult) T {
	t.Helper()
	require.NotNil(t, res)
	require.False(t, res.IsError, "unexpected tool error result: %+v", res.Content)
	require.NotEmpty(t, res.Content)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok, "expected TextContent, got %T", res.Content[0])
	var out T
	require.NoError(t, json.Unmarshal([]byte(tc.Text), &out))
	return out
}

func TestSessionBridgeProtocolMatrix(t *testing.T) {
	t.Parallel()

	type matrixCell struct {
		name           string
		downstreamVer  string
		upstreamLegacy bool
		mode           string
	}
	cells := []matrixCell{
		{name: "2025-11-25_down_x_2025-11-25_up_meta", downstreamVer: pool.LegacyProtocolVersion, upstreamLegacy: true, mode: ModeMeta},
		{name: "2025-11-25_down_x_2026-07-28_up_meta", downstreamVer: pool.LegacyProtocolVersion, upstreamLegacy: false, mode: ModeMeta},
		{name: "2026-07-28_down_x_2025-11-25_up_meta", downstreamVer: modernProtocolVersion, upstreamLegacy: true, mode: ModeMeta},
		{name: "2026-07-28_down_x_2026-07-28_up_meta", downstreamVer: modernProtocolVersion, upstreamLegacy: false, mode: ModeMeta},
		{name: "2025-11-25_down_x_2025-11-25_up_passthrough", downstreamVer: pool.LegacyProtocolVersion, upstreamLegacy: true, mode: ModePassthrough},
		{name: "2025-11-25_down_x_2026-07-28_up_passthrough", downstreamVer: pool.LegacyProtocolVersion, upstreamLegacy: false, mode: ModePassthrough},
		{name: "2026-07-28_down_x_2025-11-25_up_passthrough", downstreamVer: modernProtocolVersion, upstreamLegacy: true, mode: ModePassthrough},
		{name: "2026-07-28_down_x_2026-07-28_up_passthrough", downstreamVer: modernProtocolVersion, upstreamLegacy: false, mode: ModePassthrough},
	}

	for _, tc := range cells {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			cfg.Policy.DefaultSampling = config.PolicyAllow
			var extra []string
			if tc.upstreamLegacy {
				extra = append(extra, "--legacy")
			}
			cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, extra...)
			cfgPath := writeTestConfig(t, runtimeDir, cfg)
			sockPath, _, _ := startTestDaemon(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				Version:    "1.0.0",
			})

			var (
				elicitMu       sync.Mutex
				elicitMessages []string
				completeCh     = make(chan string, 4)
			)

			clientOpts := &mcp.ClientOptions{
				Capabilities: &mcp.ClientCapabilities{
					//nolint:staticcheck // SA1019: test advertises RootsV2
					RootsV2: &mcp.RootCapabilities{ListChanged: true},
					//nolint:staticcheck // SA1019: test advertises Sampling with Tools
					Sampling: &mcp.SamplingCapabilities{Tools: &mcp.SamplingToolsCapabilities{}},
					Elicitation: &mcp.ElicitationCapabilities{
						Form: &mcp.FormElicitationCapabilities{},
						URL:  &mcp.URLElicitationCapabilities{},
					},
				},
				//nolint:staticcheck // SA1019: test sampling handler
				CreateMessageWithToolsHandler: func(_ context.Context, req *mcp.CreateMessageWithToolsRequest) (*mcp.CreateMessageWithToolsResult, error) {
					if len(req.Params.Tools) > 0 {
						//nolint:staticcheck // SA1019: return tool_use sampling result
						return &mcp.CreateMessageWithToolsResult{
							Model:      "test-llm-tools",
							Role:       "assistant",
							StopReason: "toolUse",
							Content: []mcp.Content{
								&mcp.TextContent{Text: "using tool"},
								&mcp.ToolUseContent{ID: "call-1", Name: req.Params.Tools[0].Name, Input: map[string]any{}},
							},
						}, nil
					}
					//nolint:staticcheck // SA1019: return basic sampling result
					return &mcp.CreateMessageWithToolsResult{
						Model:      "test-llm-basic",
						Role:       "assistant",
						StopReason: "endTurn",
						Content:    []mcp.Content{&mcp.TextContent{Text: "sampled-ok"}},
					}, nil
				},
				ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					elicitMu.Lock()
					elicitMessages = append(elicitMessages, req.Params.Message)
					elicitMu.Unlock()
					if req.Params.Mode == elicitModeURL {
						return &mcp.ElicitResult{Action: elicitActionAccept}, nil
					}
					return &mcp.ElicitResult{
						Action:  elicitActionAccept,
						Content: map[string]any{"approved": true, "ok": true, "note": "step2-ok"},
					}, nil
				},
				ElicitationCompleteHandler: func(_ context.Context, req *mcp.ElicitationCompleteNotificationRequest) {
					completeCh <- req.Params.ElicitationID
				},
			}

			//nolint:staticcheck // SA1019: configure client roots
			_, sess := connectUDSMCPClient(t, sockPath, tc.mode, tc.downstreamVer, clientOpts,
				&mcp.Root{URI: "file:///ws-alpha", Name: "alpha"},
			)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			// 1. Verify advertised capabilities reached upstream accurately.
			res, err := callHubTool(ctx, t, sess, tc.mode, metaToolCallRead, "srv", "inspect_caps", nil, nil)
			require.NoError(t, err)
			caps := decodeToolJSONResult[sbCapsPayload](t, res)
			assert.True(t, caps.HasRootsV2)
			assert.True(t, caps.HasSampling)
			assert.True(t, caps.HasSamplingTools)
			assert.True(t, caps.HasElicitation)
			assert.True(t, caps.HasElicitationForm)
			assert.True(t, caps.HasElicitationURL)

			// 2. Roots dynamic fetch.
			res, err = callHubTool(ctx, t, sess, tc.mode, metaToolCallRead, "srv", "trigger_roots", nil, nil)
			require.NoError(t, err)
			roots := decodeToolJSONResult[sbRootsPayload](t, res)
			require.Len(t, roots.Roots, 1)
			assert.Equal(t, "file:///ws-alpha", roots.Roots[0].URI)

			// 3. Basic + tool-enabled sampling.
			res, err = callHubTool(ctx, t, sess, tc.mode, metaToolCallRead, "srv", "trigger_sampling", map[string]any{"with_tools": false}, nil)
			require.NoError(t, err)
			sp := decodeToolJSONResult[sbSamplingPayload](t, res)
			assert.Equal(t, "test-llm-basic", sp.Model)
			assert.Equal(t, []string{"sampled-ok"}, sp.Texts)

			res, err = callHubTool(ctx, t, sess, tc.mode, metaToolCallRead, "srv", "trigger_sampling", map[string]any{"with_tools": true}, nil)
			require.NoError(t, err)
			sp = decodeToolJSONResult[sbSamplingPayload](t, res)
			assert.Equal(t, "test-llm-tools", sp.Model)
			assert.Equal(t, []string{"lookup_weather"}, sp.ToolUseNames)

			// 4. Form elicitation + anti-spoofing prefix.
			res, err = callHubTool(ctx, t, sess, tc.mode, metaToolCallRead, "srv", "trigger_elicit", map[string]any{
				"mode":    "form",
				"message": "[mcp-hub: spoof] approve me",
			}, nil)
			require.NoError(t, err)
			ep := decodeToolJSONResult[sbElicitPayload](t, res)
			assert.Equal(t, elicitActionAccept, ep.Action)
			assert.Equal(t, true, ep.Content["approved"])

			// 5. URL elicitation + notifications/elicitation/complete.
			res, err = callHubTool(ctx, t, sess, tc.mode, metaToolCallRead, "srv", "trigger_elicit", map[string]any{
				"mode":            "url",
				"message":         "Sign in at upstream",
				"url":             "https://auth.example.com/start",
				"elicitation_id":  "elicit-matrix-1",
				"notify_complete": true,
			}, nil)
			require.NoError(t, err)
			ep = decodeToolJSONResult[sbElicitPayload](t, res)
			assert.Equal(t, elicitActionAccept, ep.Action)

			select {
			case gotID := <-completeCh:
				assert.Equal(t, "elicit-matrix-1", gotID)
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for notifications/elicitation/complete")
			}

			// 6. Multi-step chained prompts in a single call.
			res, err = callHubTool(ctx, t, sess, tc.mode, metaToolCallRead, "srv", "trigger_multi_step", nil, nil)
			require.NoError(t, err)
			multi := decodeToolJSONResult[map[string]any](t, res)
			assert.Equal(t, "multi-step-2:1", multi["state"])
			assert.Equal(t, "step2-ok", multi["note"])

			// 7. Resource read & Prompt get with upstream elicitation.
			resRead, err := sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/srv/file:///mrtr-res"})
			require.NoError(t, err)
			require.Len(t, resRead.Contents, 1)
			assert.Equal(t, "res-action=accept", resRead.Contents[0].Text)

			promptRes, err := sess.GetPrompt(ctx, &mcp.GetPromptParams{Name: "srv__mrtr_prompt"})
			require.NoError(t, err)
			require.Len(t, promptRes.Messages, 1)
			ptc, ok := promptRes.Messages[0].Content.(*mcp.TextContent)
			require.True(t, ok)
			assert.Equal(t, "prompt-action=accept", ptc.Text)

			elicitMu.Lock()
			msgs := append([]string(nil), elicitMessages...)
			elicitMu.Unlock()
			require.NotEmpty(t, msgs)
			for _, m := range msgs {
				assert.True(t, strings.HasPrefix(m, "[mcp-hub: srv] "), "expected hub attribution prefix, got %q", m)
			}
		})
	}
}

func TestSessionBridgeRootsListChangedPropagation(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["sess_srv"] = sbMockServerConfig(config.ScopeSession, "--legacy")
	cfg.Servers["shared_srv"] = sbMockServerConfig(config.ScopeShared, "--legacy")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	clientOpts := &mcp.ClientOptions{
		Capabilities: &mcp.ClientCapabilities{
			//nolint:staticcheck // SA1019: test enables RootsV2.ListChanged
			RootsV2: &mcp.RootCapabilities{ListChanged: true},
		},
	}
	//nolint:staticcheck // SA1019: add initial client root
	cl, sess := connectUDSMCPClient(t, sockPath, ModePassthrough, pool.LegacyProtocolVersion, clientOpts,
		&mcp.Root{URI: "file:///root-1", Name: "r1"},
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Add a second root -> triggers downstream notifications/roots/list_changed -> SyncRoots on ScopeSession only.
	//nolint:staticcheck // SA1019: mutate client roots to trigger list_changed
	cl.AddRoots(&mcp.Root{URI: "file:///root-2", Name: "r2"})
	require.Eventually(t, func() bool {
		res, err := callHubTool(ctx, t, sess, ModePassthrough, "", "sess_srv", "inspect_caps", nil, nil)
		if err != nil {
			return false
		}
		return decodeToolJSONResult[sbCapsPayload](t, res).RootsChangedCount >= 1
	}, 3*time.Second, 25*time.Millisecond)

	// Dynamic roots/list reflects the updated roots list.
	res, err := callHubTool(ctx, t, sess, ModePassthrough, "", "sess_srv", "trigger_roots", nil, nil)
	require.NoError(t, err)
	roots := decodeToolJSONResult[sbRootsPayload](t, res)
	require.Len(t, roots.Roots, 2)

	// Remove a root -> propagates again.
	before := decodeToolJSONResult[sbCapsPayload](t, sbMustCallTool(ctx, t, sess, "sess_srv__inspect_caps")).RootsChangedCount
	//nolint:staticcheck // SA1019: remove client root to trigger list_changed
	cl.RemoveRoots("file:///root-1")
	require.Eventually(t, func() bool {
		res, err := callHubTool(ctx, t, sess, ModePassthrough, "", "sess_srv", "inspect_caps", nil, nil)
		if err != nil {
			return false
		}
		return decodeToolJSONResult[sbCapsPayload](t, res).RootsChangedCount > before
	}, 3*time.Second, 25*time.Millisecond)

	// ScopeShared upstream NEVER receives roots capability or list_changed notifications.
	sharedCaps := decodeToolJSONResult[sbCapsPayload](t, sbMustCallTool(ctx, t, sess, "shared_srv__inspect_caps"))
	assert.False(t, sharedCaps.HasRootsV2)
	assert.Equal(t, int32(0), sharedCaps.RootsChangedCount)
}

func startSBTestDaemon(t *testing.T, opts Options) (string, *Daemon) {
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
	if opts.Version == "" {
		opts.Version = "1.0.0"
	}
	d, err := New(opts)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(ctx) }()

	select {
	case <-d.Ready():
	case err := <-errCh:
		cancel()
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("timed out waiting for test daemon ready")
	}
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-errCh:
			assert.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Errorf("timed out waiting for daemon shutdown")
		}
	})
	return config.SocketPath(opts.RuntimeDir), d
}

func sbMustCallTool(ctx context.Context, t *testing.T, sess *mcp.ClientSession, name string) *mcp.CallToolResult {
	t.Helper()
	res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: name})
	require.NoError(t, err)
	return res
}

func TestSessionBridgeSamplingPolicyMatrix(t *testing.T) {
	t.Parallel()

	type samplingCase struct {
		name           string
		downstreamVer  string
		upstreamLegacy bool
		defaultPolicy  string
		serverPolicy   string
		clientHasTools bool
		clientHasForm  bool
		elicitAction   string
		elicitConfirm  any
		reqWithTools   bool
		includeContext string
		wantAllowed    bool
		wantLLMCalls   int32
	}

	cases := []samplingCase{
		{
			name:           "default ask policy accepts confirm=true on 2025-11-25",
			downstreamVer:  pool.LegacyProtocolVersion,
			upstreamLegacy: true,
			clientHasTools: true,
			clientHasForm:  true,
			elicitAction:   elicitActionAccept,
			elicitConfirm:  true,
			wantAllowed:    true,
			wantLLMCalls:   1,
		},
		{
			name:           "default ask policy accepts confirm=true on 2026-07-28 native MRTR",
			downstreamVer:  modernProtocolVersion,
			upstreamLegacy: false,
			clientHasTools: true,
			clientHasForm:  true,
			elicitAction:   elicitActionAccept,
			elicitConfirm:  true,
			wantAllowed:    true,
			wantLLMCalls:   1,
		},
		{
			name:           "default ask policy accepts confirm=true on 2026-07-28 x 2025-11-25 suspended",
			downstreamVer:  modernProtocolVersion,
			upstreamLegacy: true,
			clientHasTools: true,
			clientHasForm:  true,
			elicitAction:   elicitActionAccept,
			elicitConfirm:  true,
			wantAllowed:    true,
			wantLLMCalls:   1,
		},
		{
			name:           "ask policy decline blocks LLM on 2025-11-25",
			downstreamVer:  pool.LegacyProtocolVersion,
			upstreamLegacy: true,
			defaultPolicy:  config.PolicyAsk,
			clientHasForm:  true,
			elicitAction:   "decline",
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "ask policy decline blocks LLM on 2026-07-28 native MRTR",
			downstreamVer:  modernProtocolVersion,
			upstreamLegacy: false,
			defaultPolicy:  config.PolicyAsk,
			clientHasForm:  true,
			elicitAction:   "decline",
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "ask policy cancel blocks LLM",
			downstreamVer:  pool.LegacyProtocolVersion,
			upstreamLegacy: true,
			defaultPolicy:  config.PolicyAsk,
			clientHasForm:  true,
			elicitAction:   "cancel",
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "ask policy confirm=false blocks LLM",
			downstreamVer:  modernProtocolVersion,
			upstreamLegacy: false,
			defaultPolicy:  config.PolicyAsk,
			clientHasForm:  true,
			elicitAction:   elicitActionAccept,
			elicitConfirm:  false,
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "ask policy fails closed when client lacks form elicitation (2025-11-25)",
			downstreamVer:  pool.LegacyProtocolVersion,
			upstreamLegacy: true,
			defaultPolicy:  config.PolicyAsk,
			clientHasForm:  false,
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "ask policy fails closed when client lacks form elicitation (2026-07-28)",
			downstreamVer:  modernProtocolVersion,
			upstreamLegacy: false,
			defaultPolicy:  config.PolicyAsk,
			clientHasForm:  false,
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "deny policy blocks sampling without invoking LLM",
			downstreamVer:  pool.LegacyProtocolVersion,
			upstreamLegacy: true,
			defaultPolicy:  config.PolicyAllow,
			serverPolicy:   config.PolicyDeny,
			clientHasForm:  true,
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "tool-enabled sampling rejected when client lacks Sampling.Tools (2025-11-25)",
			downstreamVer:  pool.LegacyProtocolVersion,
			upstreamLegacy: true,
			defaultPolicy:  config.PolicyAllow,
			clientHasTools: false,
			reqWithTools:   true,
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "tool-enabled sampling rejected when client lacks Sampling.Tools (2026-07-28)",
			downstreamVer:  modernProtocolVersion,
			upstreamLegacy: false,
			defaultPolicy:  config.PolicyAllow,
			clientHasTools: false,
			reqWithTools:   true,
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "includeContext=allServers ALWAYS blocked even under allow (2025-11-25)",
			downstreamVer:  pool.LegacyProtocolVersion,
			upstreamLegacy: true,
			defaultPolicy:  config.PolicyAllow,
			includeContext: "allServers",
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "includeContext=allServers ALWAYS blocked even under allow (2026-07-28)",
			downstreamVer:  modernProtocolVersion,
			upstreamLegacy: false,
			defaultPolicy:  config.PolicyAllow,
			includeContext: "allServers",
			wantAllowed:    false,
			wantLLMCalls:   0,
		},
		{
			name:           "includeContext=thisServer allowed under allow",
			downstreamVer:  modernProtocolVersion,
			upstreamLegacy: false,
			defaultPolicy:  config.PolicyAllow,
			includeContext: "thisServer",
			wantAllowed:    true,
			wantLLMCalls:   1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			if tc.defaultPolicy != "" {
				cfg.Policy.DefaultSampling = tc.defaultPolicy
			}
			if tc.serverPolicy != "" {
				cfg.Policy.Servers = map[string]config.ServerPolicy{
					"srv": {Sampling: tc.serverPolicy},
				}
			}
			var extra []string
			if tc.upstreamLegacy {
				extra = append(extra, "--legacy")
			}
			cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, extra...)
			cfgPath := writeTestConfig(t, runtimeDir, cfg)
			sockPath, _, _ := startTestDaemon(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				Version:    "1.0.0",
			})

			var llmCalls atomic.Int32
			//nolint:staticcheck // SA1019: test client sampling capabilities
			sampCaps := &mcp.SamplingCapabilities{}
			if tc.clientHasTools {
				//nolint:staticcheck // SA1019: test client Sampling.Tools capability
				sampCaps.Tools = &mcp.SamplingToolsCapabilities{}
			}
			caps := &mcp.ClientCapabilities{
				//nolint:staticcheck // SA1019: test client sampling capability
				Sampling: sampCaps,
			}
			clientOpts := &mcp.ClientOptions{
				Capabilities: caps,
				//nolint:staticcheck // SA1019: test sampling handler
				CreateMessageWithToolsHandler: func(_ context.Context, _ *mcp.CreateMessageWithToolsRequest) (*mcp.CreateMessageWithToolsResult, error) {
					llmCalls.Add(1)
					//nolint:staticcheck // SA1019: return test sampling result
					return &mcp.CreateMessageWithToolsResult{
						Model:      "test-llm",
						Role:       "assistant",
						StopReason: "endTurn",
						Content:    []mcp.Content{&mcp.TextContent{Text: "ok"}},
					}, nil
				},
			}
			if tc.clientHasForm {
				caps.Elicitation = &mcp.ElicitationCapabilities{
					Form: &mcp.FormElicitationCapabilities{},
				}
				clientOpts.ElicitationHandler = func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					assert.Contains(t, req.Params.Message, "srv")
					content := map[string]any{}
					if tc.elicitConfirm != nil {
						content[samplingConfirmKey] = tc.elicitConfirm
					}
					return &mcp.ElicitResult{Action: tc.elicitAction, Content: content}, nil
				}
			} else {
				// URL-only elicitation (no Form support) must still fail closed on ActionAsk.
				caps.Elicitation = &mcp.ElicitationCapabilities{
					URL: &mcp.URLElicitationCapabilities{},
				}
			}

			_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, tc.downstreamVer, clientOpts)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			args := map[string]any{
				"with_tools":      tc.reqWithTools,
				"include_context": tc.includeContext,
				"prompt":          "summarize secrets",
			}
			res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "srv", "trigger_sampling", args, nil)
			if tc.wantAllowed {
				require.NoError(t, err)
				sp := decodeToolJSONResult[sbSamplingPayload](t, res)
				assert.Equal(t, "test-llm", sp.Model)
			} else if err == nil {
				require.NotNil(t, res)
				assert.True(t, res.IsError, "expected denied sampling to return error or IsError result")
			}
			assert.Equal(t, tc.wantLLMCalls, llmCalls.Load(), "downstream LLM invocation count mismatch")
		})
	}
}

func TestSessionBridgeElicitationSecurityAndURLError32042(t *testing.T) {
	t.Parallel()

	t.Run("bad URL schemes rejected on elicitation/create across protocols", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name           string
			downstreamVer  string
			upstreamLegacy bool
		}{
			{name: "2025-11-25_legacy", downstreamVer: pool.LegacyProtocolVersion, upstreamLegacy: true},
			{name: "2026-07-28_native", downstreamVer: modernProtocolVersion, upstreamLegacy: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				runtimeDir := shortTempDir(t)
				cfg := config.Default()
				var extra []string
				if tc.upstreamLegacy {
					extra = append(extra, "--legacy")
				}
				cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, extra...)
				cfgPath := writeTestConfig(t, runtimeDir, cfg)
				sockPath, _, _ := startTestDaemon(t, Options{
					RuntimeDir: runtimeDir,
					ConfigPath: cfgPath,
					Version:    "1.0.0",
				})

				var elicitCalled atomic.Int32
				clientOpts := &mcp.ClientOptions{
					Capabilities: &mcp.ClientCapabilities{
						Elicitation: &mcp.ElicitationCapabilities{
							Form: &mcp.FormElicitationCapabilities{},
							URL:  &mcp.URLElicitationCapabilities{},
						},
					},
					ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
						elicitCalled.Add(1)
						return &mcp.ElicitResult{Action: elicitActionAccept}, nil
					},
				}

				_, sess := connectUDSMCPClient(t, sockPath, ModePassthrough, tc.downstreamVer, clientOpts)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				for _, badURL := range []string{"javascript:alert(1)", "file:///etc/passwd", "data:text/html,hi", ""} {
					_, err := callHubTool(ctx, t, sess, ModePassthrough, "", "srv", "trigger_elicit", map[string]any{
						"mode":           "url",
						"url":            badURL,
						"elicitation_id": "bad-id",
					}, nil)
					require.Error(t, err, "bad URL %q must be rejected", badURL)
				}
				assert.Equal(t, int32(0), elicitCalled.Load(), "downstream elicitation handler must never be called for disallowed URLs")
			})
		}
	})

	t.Run("elicitation decline and cancel propagate cleanly", func(t *testing.T) {
		t.Parallel()
		for _, wantAction := range []string{"decline", "cancel"} {
			t.Run(wantAction, func(t *testing.T) {
				t.Parallel()
				runtimeDir := shortTempDir(t)
				cfg := config.Default()
				cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
				cfgPath := writeTestConfig(t, runtimeDir, cfg)
				sockPath, _, _ := startTestDaemon(t, Options{
					RuntimeDir: runtimeDir,
					ConfigPath: cfgPath,
					Version:    "1.0.0",
				})
				clientOpts := &mcp.ClientOptions{
					Capabilities: &mcp.ClientCapabilities{
						Elicitation: &mcp.ElicitationCapabilities{
							Form: &mcp.FormElicitationCapabilities{},
						},
					},
					ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
						return &mcp.ElicitResult{Action: wantAction}, nil
					},
				}
				_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, modernProtocolVersion, clientOpts)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "srv", "trigger_elicit", map[string]any{"mode": "form"}, nil)
				require.NoError(t, err)
				ep := decodeToolJSONResult[sbElicitPayload](t, res)
				assert.Equal(t, wantAction, ep.Action)
			})
		}
	})

	t.Run("-32042 URLElicitationRequiredError passthrough and bad-URL rejection across modes and scopes", func(t *testing.T) {
		t.Parallel()
		for _, mode := range []string{ModeMeta, ModePassthrough} {
			for _, scope := range []string{config.ScopeSession, config.ScopeShared} {
				t.Run(mode+"_"+scope, func(t *testing.T) {
					t.Parallel()
					runtimeDir := shortTempDir(t)
					cfg := config.Default()
					cfg.Servers["srv"] = sbMockServerConfig(scope)
					cfgPath := writeTestConfig(t, runtimeDir, cfg)
					sockPath, _, _ := startTestDaemon(t, Options{
						RuntimeDir: runtimeDir,
						ConfigPath: cfgPath,
						Version:    "1.0.0",
					})

					_, sess := connectUDSMCPClient(t, sockPath, mode, modernProtocolVersion, &mcp.ClientOptions{
						Capabilities: &mcp.ClientCapabilities{},
					})
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()

					// Tool -32042 passthrough (NOT wrapped in IsError: true!).
					_, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "srv", "trigger_url_elicit_error", map[string]any{
						"url":            "https://auth.example.com/tool",
						"message":        "Auth needed",
						"elicitation_id": "id-tool-42",
					}, nil)
					assertSanitized32042(t, err, "srv", "https://auth.example.com/tool", "id-tool-42")

					// Resource -32042 passthrough.
					_, err = sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/srv/file:///elicit-err-res"})
					assertSanitized32042(t, err, "srv", "https://auth.example.com/resource", "res-elicit-1")

					// Prompt -32042 passthrough.
					_, err = sess.GetPrompt(ctx, &mcp.GetPromptParams{Name: "srv__elicit_err_prompt"})
					assertSanitized32042(t, err, "srv", "https://auth.example.com/prompt", "prompt-elicit-1")

					// Negative: bad URL schemes & malformed JSON fail closed to -32603 (NEVER -32042!).
					for _, badArgs := range []map[string]any{
						{"url": "javascript:alert(1)"},
						{"url": "file:///etc/passwd"},
						{"url": "data:text/html,boom"},
						{"malformed": true},
					} {
						_, err = callHubTool(ctx, t, sess, mode, metaToolCallRead, "srv", "trigger_url_elicit_error", badArgs, nil)
						assertFailedClosedNot32042(t, err)
					}

					_, err = sess.ReadResource(ctx, &mcp.ReadResourceParams{URI: "mcp-hub://server/srv/file:///bad-url-res"})
					assertFailedClosedNot32042(t, err)

					_, err = sess.GetPrompt(ctx, &mcp.GetPromptParams{Name: "srv__bad_url_prompt"})
					assertFailedClosedNot32042(t, err)
				})
			}
		}
	})
}

func assertSanitized32042(t *testing.T, err error, serverName, wantURL, wantID string) {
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

func assertFailedClosedNot32042(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(jsonrpc.CodeInternalError), rpcErr.Code)
	assert.NotEqual(t, int64(mcp.CodeURLElicitationRequired), rpcErr.Code)
}

func TestSessionBridgeLoggingAndSEP2575(t *testing.T) {
	t.Parallel()

	t.Run("2025-11-25 logging/setLevel validation, propagation, and logger namespacing", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["alpha"] = sbMockServerConfig(config.ScopeSession, "--legacy")
		cfg.Servers["beta"] = sbMockServerConfig(config.ScopeSession, "--legacy")
		cfg.Servers["shared"] = sbMockServerConfig(config.ScopeShared, "--legacy")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		//nolint:staticcheck // SA1019: capture LoggingMessageParams in test
		logCh := make(chan *mcp.LoggingMessageParams, 16)
		clientOpts := &mcp.ClientOptions{
			Capabilities: &mcp.ClientCapabilities{},
			//nolint:staticcheck // SA1019: test client LoggingMessageHandler
			LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
				logCh <- req.Params
			},
		}

		_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, pool.LegacyProtocolVersion, clientOpts)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Verify Logging capability advertised.
		require.NotNil(t, sess.InitializeResult())
		require.NotNil(t, sess.InitializeResult().Capabilities)
		//nolint:staticcheck // SA1019: verify server advertises Logging capability
		assert.NotNil(t, sess.InitializeResult().Capabilities.Logging)

		// Invalid / empty levels MUST return -32602 Invalid Params.
		for _, bad := range []string{"", "verbose", "INFO", "trace", "warn"} {
			//nolint:staticcheck // SA1019: test invalid logging/setLevel values
			err := sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: mcp.LoggingLevel(bad)})
			require.Error(t, err, "level %q must be rejected", bad)
			var rpcErr *jsonrpc.Error
			require.ErrorAs(t, err, &rpcErr)
			assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)
		}

		// Spawn alpha first so we test propagation to existing ScopeSession upstreams.
		_, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "alpha", "inspect_caps", nil, nil)
		require.NoError(t, err)

		// All 8 RFC-5424 levels accepted; end on "warning".
		for _, valid := range []string{"debug", "info", "notice", "error", "critical", "alert", "emergency", "warning"} {
			//nolint:staticcheck // SA1019: test all 8 valid RFC-5424 levels
			require.NoError(t, sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: mcp.LoggingLevel(valid)}))
		}

		// Existing ScopeSession upstream received SetLoggingLevel("warning").
		res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "alpha", "inspect_caps", nil, nil)
		require.NoError(t, err)
		assert.Equal(t, "warning", decodeToolJSONResult[sbCapsPayload](t, res).LastSetLevel)

		// Newly acquired ScopeSession upstream (beta) automatically receives session logLevel("warning").
		res, err = callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "beta", "inspect_caps", nil, nil)
		require.NoError(t, err)
		assert.Equal(t, "warning", decodeToolJSONResult[sbCapsPayload](t, res).LastSetLevel)

		// ScopeShared upstream NEVER receives SetLoggingLevel.
		res, err = callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "shared", "inspect_caps", nil, nil)
		require.NoError(t, err)
		assert.Empty(t, decodeToolJSONResult[sbCapsPayload](t, res).LastSetLevel)

		// Emit log with empty logger -> namespaced as "alpha"; emit log with sublogger -> "alpha/db".
		_, err = callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "alpha", "trigger_logs", map[string]any{
			"level":   "warning",
			"logger":  "",
			"message": "root-log",
			"count":   1,
		}, nil)
		require.NoError(t, err)
		_, err = callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "alpha", "trigger_logs", map[string]any{
			"level":   "error",
			"logger":  "db",
			"message": "sub-log",
			"count":   1,
		}, nil)
		require.NoError(t, err)

		gotLoggers := make(map[string]string, 2)
		for range 2 {
			select {
			case msg := <-logCh:
				gotLoggers[msg.Logger] = fmt.Sprint(msg.Data)
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for forwarded notifications/message")
			}
		}
		assert.Equal(t, "root-log-0", gotLoggers["alpha"])
		assert.Equal(t, "sub-log-0", gotLoggers["alpha/db"])
	})

	t.Run("2026-07-28 SEP-2575 _meta.logLevel validation and forwarding", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["alpha"] = sbMockServerConfig(config.ScopeSession)
		cfg.Servers["shared"] = sbMockServerConfig(config.ScopeShared)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		//nolint:staticcheck // SA1019: capture LoggingMessageParams in test
		logCh := make(chan *mcp.LoggingMessageParams, 8)
		_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, modernProtocolVersion, &mcp.ClientOptions{
			Capabilities: &mcp.ClientCapabilities{},
			//nolint:staticcheck // SA1019: test client LoggingMessageHandler
			LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
				logCh <- req.Params
			},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Invalid _meta.logLevel rejected with -32602.
		for _, badVal := range []any{"bogus", "", 42} {
			_, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "alpha", "inspect_caps", nil, mcp.Meta{
				//nolint:staticcheck // SA1019: test invalid SEP-2575 _meta.logLevel
				mcp.MetaKeyLogLevel: badVal,
			})
			require.Error(t, err)
			var rpcErr *jsonrpc.Error
			require.ErrorAs(t, err, &rpcErr)
			assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)
		}

		// Valid _meta.logLevel forwarded to ScopeSession upstream and NOT to ScopeShared.
		res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "alpha", "inspect_caps", nil, mcp.Meta{
			//nolint:staticcheck // SA1019: test valid SEP-2575 _meta.logLevel
			mcp.MetaKeyLogLevel: "warning",
		})
		require.NoError(t, err)
		assert.Equal(t, "warning", decodeToolJSONResult[sbCapsPayload](t, res).MetaLogLevel)

		res, err = callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "shared", "inspect_caps", nil, mcp.Meta{
			//nolint:staticcheck // SA1019: verify ScopeShared ignores _meta.logLevel
			mcp.MetaKeyLogLevel: "warning",
		})
		require.NoError(t, err)
		assert.Empty(t, decodeToolJSONResult[sbCapsPayload](t, res).MetaLogLevel)

		// Upstream logs stream back on 2026-07-28 when _meta.logLevel permits them.
		_, err = callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "alpha", "trigger_logs", map[string]any{
			"level":   "error",
			"logger":  "worker",
			"message": "sep2575-log",
			"count":   1,
		}, mcp.Meta{
			//nolint:staticcheck // SA1019: pass SEP-2575 _meta.logLevel
			mcp.MetaKeyLogLevel: "warning",
		})
		require.NoError(t, err)

		select {
		case msg := <-logCh:
			assert.Equal(t, "alpha/worker", msg.Logger)
			assert.Equal(t, "sep2575-log-0", fmt.Sprint(msg.Data))
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for SEP-2575 forwarded log notification")
		}
	})
}

func TestSessionBridgeTwoStageConfirmAndMRTR(t *testing.T) {
	t.Parallel()

	t.Run("automatic two-stage v1 confirm then mrtr1 upstream elicit across protocols", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name           string
			downstreamVer  string
			upstreamLegacy bool
		}{
			{name: "2025-11-25_x_2025-11-25", downstreamVer: pool.LegacyProtocolVersion, upstreamLegacy: true},
			{name: "2025-11-25_x_2026-07-28", downstreamVer: pool.LegacyProtocolVersion, upstreamLegacy: false},
			{name: "2026-07-28_x_2025-11-25", downstreamVer: modernProtocolVersion, upstreamLegacy: true},
			{name: "2026-07-28_x_2026-07-28", downstreamVer: modernProtocolVersion, upstreamLegacy: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				runtimeDir := shortTempDir(t)
				cfg := config.Default()
				cfg.Policy.DefaultDestructive = config.PolicyAsk
				var extra []string
				if tc.upstreamLegacy {
					extra = append(extra, "--legacy")
				}
				cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, extra...)
				cfgPath := writeTestConfig(t, runtimeDir, cfg)
				sockPath, _, _ := startTestDaemon(t, Options{
					RuntimeDir: runtimeDir,
					ConfigPath: cfgPath,
					Version:    "1.0.0",
				})

				var (
					mu   sync.Mutex
					msgs []string
				)
				clientOpts := &mcp.ClientOptions{
					Capabilities: &mcp.ClientCapabilities{
						Elicitation: &mcp.ElicitationCapabilities{
							Form: &mcp.FormElicitationCapabilities{},
						},
					},
					ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
						mu.Lock()
						msgs = append(msgs, req.Params.Message)
						mu.Unlock()
						return &mcp.ElicitResult{
							Action:  elicitActionAccept,
							Content: map[string]any{"confirm": true, "approved": true},
						}, nil
					},
				}

				_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, tc.downstreamVer, clientOpts)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallDestructive, "srv", "danger_elicit", map[string]any{
					"mode":    "form",
					"message": "Upstream reason check",
				}, nil)
				require.NoError(t, err)
				ep := decodeToolJSONResult[sbElicitPayload](t, res)
				assert.Equal(t, elicitActionAccept, ep.Action)
				assert.Equal(t, true, ep.Content["approved"])

				mu.Lock()
				gotMsgs := append([]string(nil), msgs...)
				mu.Unlock()
				require.Len(t, gotMsgs, 2, "expected hub confirmation then upstream elicitation")
				assert.Contains(t, gotMsgs[0], "Approve destructive tool")
				assert.Equal(t, "[mcp-hub: srv] Upstream reason check", gotMsgs[1])
			})
		}
	})

	t.Run("manual two-stage verifies v1 vs mrtr1 prefixes and blocks forged bypass", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Policy.DefaultDestructive = config.PolicyAsk
		cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		clientOpts := &mcp.ClientOptions{
			MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
			Capabilities: &mcp.ClientCapabilities{
				Elicitation: &mcp.ElicitationCapabilities{
					Form: &mcp.FormElicitationCapabilities{},
				},
			},
		}
		_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, modernProtocolVersion, clientOpts)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		callArgs := map[string]any{
			"id":   "srv__danger_elicit",
			"args": map[string]any{"mode": "form", "message": "Confirm upstream"},
		}

		// Negative: forged mrtr1. token MUST NOT bypass hub confirmation.
		_, err := sess.CallTool(ctx, &mcp.CallToolParams{
			Name:         metaToolCallDestructive,
			Arguments:    callArgs,
			RequestState: "mrtr1.9999999999.00112233445566778899aabbccddeeff.0000000000000000000000000000000000000000000000000000000000000000",
			InputResponses: mcp.InputResponseMap{
				"elicit": &mcp.ElicitResult{Action: elicitActionAccept},
			},
		})
		require.Error(t, err)

		// Round 1: Hub confirmer emits "v1." token.
		res1, err := sess.CallTool(ctx, &mcp.CallToolParams{
			Name:      metaToolCallDestructive,
			Arguments: callArgs,
		})
		require.NoError(t, err)
		require.True(t, res1.NeedsInput())
		assert.True(t, strings.HasPrefix(res1.RequestState, "v1."), "expected v1. confirm token, got %q", res1.RequestState)

		// Round 2: Confirm "v1." -> upstream executes and emits "mrtr1." token.
		res2, err := sess.CallTool(ctx, &mcp.CallToolParams{
			Name:         metaToolCallDestructive,
			Arguments:    callArgs,
			RequestState: res1.RequestState,
			InputResponses: mcp.InputResponseMap{
				"confirm": &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"confirm": true}},
			},
		})
		require.NoError(t, err)
		require.True(t, res2.NeedsInput())
		assert.True(t, strings.HasPrefix(res2.RequestState, mrtrTokenPrefix), "expected mrtr1. token, got %q", res2.RequestState)

		// Negative: changing args on Round 3 fails HMAC verification (and leaves token unconsumed).
		_, err = sess.CallTool(ctx, &mcp.CallToolParams{
			Name: metaToolCallDestructive,
			Arguments: map[string]any{
				"id":   "srv__danger_elicit",
				"args": map[string]any{"mode": "form", "message": "TAMPERED"},
			},
			RequestState: res2.RequestState,
			InputResponses: mcp.InputResponseMap{
				"elicit": &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"approved": true}},
			},
		})
		require.Error(t, err)

		// Round 3: Original args + "mrtr1." completes cleanly.
		res3, err := sess.CallTool(ctx, &mcp.CallToolParams{
			Name:         metaToolCallDestructive,
			Arguments:    callArgs,
			RequestState: res2.RequestState,
			InputResponses: mcp.InputResponseMap{
				"elicit": &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"approved": true}},
			},
		})
		require.NoError(t, err)
		assert.False(t, res3.NeedsInput())
		ep := decodeToolJSONResult[sbElicitPayload](t, res3)
		assert.Equal(t, elicitActionAccept, ep.Action)
	})
}

func TestSessionBridgeMRTRTokenSecurityAndTeardown(t *testing.T) {
	t.Parallel()

	t.Run("tampered, replayed, cross-session, expired, and invalid-response tokens rejected", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, d := startSBTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		var nowOffset atomic.Int64
		d.bridges.mrtrNow = func() time.Time {
			return time.Now().Add(time.Duration(nowOffset.Load()))
		}

		manualOpts := &mcp.ClientOptions{
			MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
			Capabilities: &mcp.ClientCapabilities{
				Elicitation: &mcp.ElicitationCapabilities{
					Form: &mcp.FormElicitationCapabilities{},
				},
			},
		}
		_, sessA := connectUDSMCPClient(t, sockPath, ModePassthrough, modernProtocolVersion, manualOpts)
		_, sessB := connectUDSMCPClient(t, sockPath, ModePassthrough, modernProtocolVersion, manualOpts)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Mint a valid mrtr1. token on Session A.
		r1, err := sessA.CallTool(ctx, &mcp.CallToolParams{
			Name:      "srv__trigger_elicit",
			Arguments: map[string]any{"mode": "form"},
		})
		require.NoError(t, err)
		require.True(t, r1.NeedsInput())
		tokA := r1.RequestState
		require.True(t, strings.HasPrefix(tokA, mrtrTokenPrefix))

		// 1. Tampered signature rejected.
		tampered := tokA[:len(tokA)-1] + "0"
		if tampered == tokA {
			tampered = tokA[:len(tokA)-1] + "1"
		}
		_, err = sessA.CallTool(ctx, &mcp.CallToolParams{
			Name:           "srv__trigger_elicit",
			Arguments:      map[string]any{"mode": "form"},
			RequestState:   tampered,
			InputResponses: mcp.InputResponseMap{"elicit": &mcp.ElicitResult{Action: elicitActionAccept}},
		})
		require.Error(t, err)

		// 2. Cross-session replay (Session B using Session A's token) rejected.
		_, err = sessB.CallTool(ctx, &mcp.CallToolParams{
			Name:           "srv__trigger_elicit",
			Arguments:      map[string]any{"mode": "form"},
			RequestState:   tokA,
			InputResponses: mcp.InputResponseMap{"elicit": &mcp.ElicitResult{Action: elicitActionAccept}},
		})
		require.Error(t, err)

		// 3. Valid single use succeeds on Session A.
		r2, err := sessA.CallTool(ctx, &mcp.CallToolParams{
			Name:           "srv__trigger_elicit",
			Arguments:      map[string]any{"mode": "form"},
			RequestState:   tokA,
			InputResponses: mcp.InputResponseMap{"elicit": &mcp.ElicitResult{Action: elicitActionAccept}},
		})
		require.NoError(t, err)
		assert.False(t, r2.NeedsInput())

		// 4. Replay of already-used token rejected.
		_, err = sessA.CallTool(ctx, &mcp.CallToolParams{
			Name:           "srv__trigger_elicit",
			Arguments:      map[string]any{"mode": "form"},
			RequestState:   tokA,
			InputResponses: mcp.InputResponseMap{"elicit": &mcp.ElicitResult{Action: elicitActionAccept}},
		})
		require.Error(t, err)

		// 5. Expired token rejected after advancing clock past TTL.
		rExp, err := sessA.CallTool(ctx, &mcp.CallToolParams{
			Name:      "srv__trigger_elicit",
			Arguments: map[string]any{"mode": "form"},
		})
		require.NoError(t, err)
		require.True(t, rExp.NeedsInput())
		nowOffset.Store(int64(defaultMRTRTTL + time.Minute))
		_, err = sessA.CallTool(ctx, &mcp.CallToolParams{
			Name:           "srv__trigger_elicit",
			Arguments:      map[string]any{"mode": "form"},
			RequestState:   rExp.RequestState,
			InputResponses: mcp.InputResponseMap{"elicit": &mcp.ElicitResult{Action: elicitActionAccept}},
		})
		require.Error(t, err)
	})

	t.Run("bounded max 64 pending MRTR entries rejects 65th cleanly", func(t *testing.T) {
		t.Parallel()
		d := newTestDaemonDirect(t, Options{RuntimeDir: shortTempDir(t)})
		b := d.bridges.ensure("sess-cap-limit")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-cap-limit") })

		meta := mrtrCallMeta{method: mcpMethodCallTool, poolKey: "srv", serverName: "srv", targetKey: "srv__t"}
		for range maxPendingMRTRPerSession {
			tok, err := b.mrtr.storeNativeEntry(meta, false, nativePhaseForwardUpstream, "up", nil, nil, nil)
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(tok, mrtrTokenPrefix))
		}
		_, err := b.mrtr.storeNativeEntry(meta, false, nativePhaseForwardUpstream, "up", nil, nil, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "too many pending")
	})

	t.Run("session disconnect cancels suspended 2025-11-25 MRTR goroutines cleanly under -race", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		markerFile := filepath.Join(runtimeDir, "slow-elicit-entered")
		cfg := config.Default()
		cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, "--legacy", "--marker-file", markerFile)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, d := startSBTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		manualOpts := &mcp.ClientOptions{
			MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
			Capabilities: &mcp.ClientCapabilities{
				Elicitation: &mcp.ElicitationCapabilities{
					Form: &mcp.FormElicitationCapabilities{},
				},
			},
		}
		_, sess := connectUDSMCPClient(t, sockPath, ModePassthrough, modernProtocolVersion, manualOpts)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Round 1 suspends the 2025-11-25 upstream call inside mrtrBroker.
		res1, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: "srv__slow_elicit"})
		require.NoError(t, err)
		require.True(t, res1.NeedsInput())
		assert.True(t, strings.HasPrefix(res1.RequestState, mrtrTokenPrefix))

		// Disconnect client WITHOUT ever completing Round 2; bridge + suspended goroutine must clean up promptly.
		require.NoError(t, sess.Close())
		require.Eventually(t, func() bool {
			d.bridges.mu.RLock()
			n := len(d.bridges.sessions)
			d.bridges.mu.RUnlock()
			return n == 0 && len(d.pool.Status()) == 0
		}, 5*time.Second, 25*time.Millisecond)
	})
}

func TestSessionBridgeLoopbackHTTPSSEAndEarlyPeek(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			cfg.Policy.DefaultSampling = config.PolicyAllow
			cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, "--legacy")
			cfgPath := writeTestConfig(t, runtimeDir, cfg)

			_, d := startSBTestDaemon(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				Version:    "1.0.0",
				ListenAddr: "127.0.0.1:0",
			})
			httpAddr, tokenPath := d.httpListenerSnapshot()
			require.NotEmpty(t, httpAddr)
			tokenRaw, err := os.ReadFile(tokenPath)
			require.NoError(t, err)
			token := strings.TrimSpace(string(tokenRaw))

			//nolint:staticcheck // SA1019: capture LoggingMessageParams over HTTP SSE
			logCh := make(chan *mcp.LoggingMessageParams, 8)
			clientOpts := &mcp.ClientOptions{
				Capabilities: &mcp.ClientCapabilities{
					//nolint:staticcheck // SA1019: test HTTP client RootsV2
					RootsV2: &mcp.RootCapabilities{ListChanged: true},
					//nolint:staticcheck // SA1019: test HTTP client Sampling
					Sampling: &mcp.SamplingCapabilities{Tools: &mcp.SamplingToolsCapabilities{}},
					Elicitation: &mcp.ElicitationCapabilities{
						Form: &mcp.FormElicitationCapabilities{},
						URL:  &mcp.URLElicitationCapabilities{},
					},
				},
				//nolint:staticcheck // SA1019: test HTTP client sampling handler
				CreateMessageWithToolsHandler: func(_ context.Context, _ *mcp.CreateMessageWithToolsRequest) (*mcp.CreateMessageWithToolsResult, error) {
					//nolint:staticcheck // SA1019: return test sampling result
					return &mcp.CreateMessageWithToolsResult{
						Model:      "http-llm",
						Role:       "assistant",
						StopReason: "endTurn",
						Content:    []mcp.Content{&mcp.TextContent{Text: "http-sampled"}},
					}, nil
				},
				ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					assert.True(t, strings.HasPrefix(req.Params.Message, "[mcp-hub: srv] "))
					return &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"approved": true}}, nil
				},
				//nolint:staticcheck // SA1019: test HTTP client logging handler
				LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
					logCh <- req.Params
				},
			}

			endpoint := fmt.Sprintf("http://%s/mcp?mode=%s", httpAddr, mode)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			httpClient := newLoopbackAuthHTTPClient(t, token, nil)
			cl := mcp.NewClient(&mcp.Implementation{Name: "http-test-client", Version: "1.0.0"}, clientOpts)
			//nolint:staticcheck // SA1019: configure HTTP client roots
			cl.AddRoots(&mcp.Root{URI: "file:///http-ws", Name: "http-ws"})
			sess, err := cl.Connect(ctx, &mcp.StreamableClientTransport{
				Endpoint:   endpoint,
				HTTPClient: httpClient,
			}, &mcp.ClientSessionOptions{ProtocolVersion: pool.LegacyProtocolVersion})
			require.NoError(t, err)
			t.Cleanup(func() { _ = sess.Close() })

			// Early initialize peeking in passthrough mode MUST deliver exact client capabilities BEFORE acquireSessionUpstreams!
			res, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "srv", "inspect_caps", nil, nil)
			require.NoError(t, err)
			caps := decodeToolJSONResult[sbCapsPayload](t, res)
			assert.True(t, caps.HasRootsV2)
			assert.True(t, caps.HasSampling)
			assert.True(t, caps.HasSamplingTools)
			assert.True(t, caps.HasElicitationForm)
			assert.True(t, caps.HasElicitationURL)

			// Roots, Sampling, and Elicitation all correlate onto the active POST /mcp SSE stream!
			res, err = callHubTool(ctx, t, sess, mode, metaToolCallRead, "srv", "trigger_roots", nil, nil)
			require.NoError(t, err)
			roots := decodeToolJSONResult[sbRootsPayload](t, res)
			require.Len(t, roots.Roots, 1)
			assert.Equal(t, "file:///http-ws", roots.Roots[0].URI)

			res, err = callHubTool(ctx, t, sess, mode, metaToolCallRead, "srv", "trigger_sampling", nil, nil)
			require.NoError(t, err)
			assert.Equal(t, "http-llm", decodeToolJSONResult[sbSamplingPayload](t, res).Model)

			res, err = callHubTool(ctx, t, sess, mode, metaToolCallRead, "srv", "trigger_elicit", map[string]any{"mode": "form"}, nil)
			require.NoError(t, err)
			assert.Equal(t, elicitActionAccept, decodeToolJSONResult[sbElicitPayload](t, res).Action)

			// Logging over Streamable HTTP POST SSE.
			//nolint:staticcheck // SA1019: test HTTP logging/setLevel
			require.NoError(t, sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "info"}))
			_, err = callHubTool(ctx, t, sess, mode, metaToolCallRead, "srv", "trigger_logs", map[string]any{
				"level":   "warning",
				"logger":  "http",
				"message": "sse-log",
				"count":   1,
			}, nil)
			require.NoError(t, err)
			select {
			case msg := <-logCh:
				assert.Equal(t, "srv/http", msg.Logger)
				assert.Equal(t, "sse-log-0", fmt.Sprint(msg.Data))
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for Streamable HTTP SSE log notification")
			}
		})
	}
}

func TestSessionBridgeScopeSharedCrossSessionIsolation(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultSampling = config.PolicyAllow
	cfg.Servers["shared"] = sbMockServerConfig(config.ScopeShared, "--legacy")
	cfg.Servers["sentinel"] = sbMockServerConfig(config.ScopeSession, "--legacy")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
	})

	//nolint:staticcheck // SA1019: capture LoggingMessageParams for deterministic sentinel check
	logChA := make(chan *mcp.LoggingMessageParams, 16)
	//nolint:staticcheck // SA1019: capture LoggingMessageParams for deterministic sentinel check
	logChB := make(chan *mcp.LoggingMessageParams, 16)
	_, sessA := connectUDSMCPClient(t, sockPath, ModeMeta, pool.LegacyProtocolVersion, &mcp.ClientOptions{
		Capabilities: &mcp.ClientCapabilities{
			//nolint:staticcheck // SA1019: Session A advertises all capabilities
			RootsV2: &mcp.RootCapabilities{ListChanged: true},
			//nolint:staticcheck // SA1019: Session A advertises Sampling
			Sampling: &mcp.SamplingCapabilities{Tools: &mcp.SamplingToolsCapabilities{}},
			Elicitation: &mcp.ElicitationCapabilities{
				Form: &mcp.FormElicitationCapabilities{},
				URL:  &mcp.URLElicitationCapabilities{},
			},
		},
		//nolint:staticcheck // SA1019: Session A logging handler
		LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
			logChA <- req.Params
		},
	})
	_, sessB := connectUDSMCPClient(t, sockPath, ModeMeta, pool.LegacyProtocolVersion, &mcp.ClientOptions{
		Capabilities: &mcp.ClientCapabilities{},
		//nolint:staticcheck // SA1019: Session B logging handler
		LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
			logChB <- req.Params
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	//nolint:staticcheck // SA1019: Session A sets debug log level
	require.NoError(t, sessA.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "debug"}))
	//nolint:staticcheck // SA1019: Session B sets debug log level
	require.NoError(t, sessB.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "debug"}))

	// Both sessions inspect the shared upstream: ZERO client capabilities, ZERO SetLoggingLevel calls.
	for _, sess := range []*mcp.ClientSession{sessA, sessB} {
		res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "shared", "inspect_caps", nil, nil)
		require.NoError(t, err)
		caps := decodeToolJSONResult[sbCapsPayload](t, res)
		assert.False(t, caps.HasRootsV2)
		assert.False(t, caps.HasSampling)
		assert.False(t, caps.HasElicitation)
		assert.Empty(t, caps.LastSetLevel)
	}

	// Trigger logs from shared upstream: neither Session A nor Session B may receive them.
	_, err := callHubTool(ctx, t, sessA, ModeMeta, metaToolCallRead, "shared", "trigger_logs", map[string]any{
		"level":   "error",
		"logger":  "leak",
		"message": "secret",
		"count":   3,
	}, nil)
	require.NoError(t, err)

	// Deterministic round-trip barrier: emit one ScopeSession sentinel log on each session
	// and assert that ONLY the expected sentinel log arrives (never any log from "shared").
	for _, tc := range []struct {
		name string
		sess *mcp.ClientSession
		//nolint:staticcheck // SA1019: inspect LoggingMessageParams in test barrier
		ch  chan *mcp.LoggingMessageParams
		msg string
	}{
		{name: "Session A", sess: sessA, ch: logChA, msg: "sentinel-a"},
		{name: "Session B", sess: sessB, ch: logChB, msg: "sentinel-b"},
	} {
		_, err := callHubTool(ctx, t, tc.sess, ModeMeta, metaToolCallRead, "sentinel", "trigger_logs", map[string]any{
			"level":   "error",
			"logger":  "barrier",
			"message": tc.msg,
			"count":   1,
		}, nil)
		require.NoError(t, err)

		select {
		case got := <-tc.ch:
			assert.Equal(t, "sentinel/barrier", got.Logger, "%s received unexpected log before sentinel", tc.name)
			assert.Equal(t, tc.msg+"-0", fmt.Sprint(got.Data), "%s received unexpected log payload", tc.name)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for %s sentinel log barrier", tc.name)
		}
		assert.Empty(t, tc.ch, "%s must not have any buffered logs from ScopeShared upstream", tc.name)
	}
}

func TestSessionBridgeHelpersUnit(t *testing.T) {
	t.Parallel()

	t.Run("parseInitialMCPFrame handles initialize, 2026-07-28 meta, batch, and invalid JSON", func(t *testing.T) {
		t.Parallel()
		initJSON := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{"roots":{"listChanged":true},"sampling":{"tools":{}},"elicitation":{"form":{},"url":{}}}}}`
		p := parseInitialMCPFrame([]byte(initJSON))
		assert.True(t, p.hasInit)
		assert.Equal(t, "2025-11-25", p.protocolVersion)
		assert.True(t, clientHasRoots(p.caps))
		assert.True(t, supportsSamplingToolsCaps(p.caps))
		assert.True(t, supportsFormElicitationCaps(p.caps))
		assert.True(t, supportsURLElicitationCaps(p.caps))

		modernJSON := `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{"roots":{},"elicitation":{"form":{}}}}}}`
		pm := parseInitialMCPFrame([]byte(modernJSON))
		assert.True(t, pm.hasInit)
		assert.Equal(t, modernProtocolVersion, pm.protocolVersion)
		assert.True(t, clientHasRoots(pm.caps))
		assert.True(t, supportsFormElicitationCaps(pm.caps))
		assert.False(t, supportsURLElicitationCaps(pm.caps))

		batch := parseInitialMCPFrame([]byte("[" + initJSON + "]"))
		assert.True(t, batch.hasInit)
		assert.Equal(t, "2025-11-25", batch.protocolVersion)

		assert.False(t, parseInitialMCPFrame([]byte("{not-json")).hasInit)
		assert.False(t, parseInitialMCPFrame(nil).hasInit)
	})

	t.Run("peekInitialHTTPMCPRequest preserves oversized body non-destructively", func(t *testing.T) {
		t.Parallel()
		bigBody := strings.Repeat("x", maxProbeBodyPeekBytes+128)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(bigBody))
		peek := peekInitialHTTPMCPRequest(req)
		assert.False(t, peek.hasInit)
		assert.False(t, peek.isDiscoverProbe)
		got, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		assert.Equal(t, bigBody, string(got))
	})

	t.Run("sanitizeURLElicitationRequiredError validates URLs and rewrites messages", func(t *testing.T) {
		t.Parallel()
		_, ok := sanitizeURLElicitationRequiredError("srv", errors.New("plain error"))
		assert.False(t, ok)

		validErr := mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
			{Mode: elicitModeURL, URL: "https://example.com/auth", ElicitationID: "e1", Message: "Login"},
		})
		sanitized, ok := sanitizeURLElicitationRequiredError("other", validErr)
		require.True(t, ok)
		assertSanitized32042(t, sanitized, "other", "https://example.com/auth", "e1")

		badErr := mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
			{Mode: elicitModeURL, URL: "javascript:void(0)", ElicitationID: "e2", Message: "Click"},
		})
		failed, ok := sanitizeURLElicitationRequiredError("srv", badErr)
		require.True(t, ok)
		assertFailedClosedNot32042(t, failed)
	})

	t.Run("downstreamCallContext correlates single active call and falls back on overlap", func(t *testing.T) {
		t.Parallel()
		type testKey struct{}
		d := newTestDaemonDirect(t, Options{RuntimeDir: shortTempDir(t)})
		b := d.bridges.ensure("sess-ctx")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-ctx") })

		// 0 active calls -> fallback has no marker.
		c0, cancel0 := b.downstreamCallContext(context.Background(), "srv")
		assert.Nil(t, c0.Value(testKey{}))
		cancel0()

		// 1 active call -> inherits value.
		ctx1 := context.WithValue(context.Background(), testKey{}, "call-1")
		rel1 := b.enterServerCall(ctx1, "srv")
		c1, cancel1 := b.downstreamCallContext(context.Background(), "srv")
		assert.Equal(t, "call-1", c1.Value(testKey{}))
		cancel1()

		// 2 overlapping calls on same server -> ambiguous -> falls back to bridge ctx.
		ctx2 := context.WithValue(context.Background(), testKey{}, "call-2")
		rel2 := b.enterServerCall(ctx2, "srv")
		c2, cancel2 := b.downstreamCallContext(context.Background(), "srv")
		assert.Nil(t, c2.Value(testKey{}))
		cancel2()

		rel1()
		// Back to 1 active call -> correlates to call-2.
		c3, cancel3 := b.downstreamCallContext(context.Background(), "srv")
		assert.Equal(t, "call-2", c3.Value(testKey{}))
		cancel3()
		rel2()
	})

	t.Run("createMessageToWithTools and canonical hash helpers", func(t *testing.T) {
		t.Parallel()
		//nolint:staticcheck // SA1019: test legacy CreateMessageParams conversion
		converted := createMessageToWithTools(&mcp.CreateMessageParams{
			MaxTokens:    64,
			SystemPrompt: "sys",
			//nolint:staticcheck // SA1019: test legacy SamplingMessage conversion
			Messages: []*mcp.SamplingMessage{{Role: "user", Content: &mcp.TextContent{Text: "hi"}}},
		})
		require.Len(t, converted.Messages, 1)
		assert.Equal(t, int64(64), converted.MaxTokens)

		assert.Equal(t, canonicalJSONHash(json.RawMessage(`{"b":2,"a":1}`)), canonicalJSONHash(json.RawMessage(`{"a":1, "b":2}`)))
		assert.NotEqual(t, canonicalJSONHash(json.RawMessage(`{"a":1}`)), canonicalJSONHash(json.RawMessage(`{"a":2}`)))
		assert.Equal(t, canonicalStringMapHash(map[string]string{"b": "2", "a": "1"}), canonicalStringMapHash(map[string]string{"a": "1", "b": "2"}))
		assert.Equal(t, canonicalJSONHash(nil), canonicalJSONHash(json.RawMessage(`{}`)))
		assert.NotEmpty(t, canonicalJSONHash(json.RawMessage(`{invalid`)))
		assert.NotEmpty(t, canonicalJSONHash(json.RawMessage(`{"a":1} trailing`)))
	})

	t.Run("mrtrProtocolError Error and Unwrap plus validateAndSanitizeElicitParams edge cases", func(t *testing.T) {
		t.Parallel()
		inner := &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "bad state"}
		wrapped := wrapMRTRRPCError(inner)
		var protoErr *mrtrProtocolError
		require.ErrorAs(t, wrapped, &protoErr)
		assert.Equal(t, inner.Error(), protoErr.Error())
		assert.Equal(t, inner, protoErr.Unwrap())
		assert.Equal(t, wrapped, wrapMRTRRPCError(wrapped))
		require.NoError(t, wrapMRTRRPCError(nil))

		// Inferred modes & mode-capability mismatches.
		assert.Empty(t, resolveElicitMode(nil))
		assert.Equal(t, elicitModeForm, resolveElicitMode(&mcp.ElicitParams{Message: "hi"}))
		assert.Equal(t, elicitModeURL, resolveElicitMode(&mcp.ElicitParams{URL: "https://example.com"}))
		assert.Equal(t, elicitModeURL, resolveElicitMode(&mcp.ElicitParams{ElicitationID: "id-1"}))

		formOnly := &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}}
		urlOnly := &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{URL: &mcp.URLElicitationCapabilities{}}}
		_, err := validateAndSanitizeElicitParams("srv", nil, formOnly)
		require.Error(t, err)
		_, err = validateAndSanitizeElicitParams("srv", &mcp.ElicitParams{Mode: "other"}, formOnly)
		require.Error(t, err)
		_, err = validateAndSanitizeElicitParams("srv", &mcp.ElicitParams{Mode: elicitModeURL, URL: "https://example.com"}, formOnly)
		require.Error(t, err)
		_, err = validateAndSanitizeElicitParams("srv", &mcp.ElicitParams{Mode: elicitModeForm, Message: "hi"}, urlOnly)
		require.Error(t, err)
	})

	t.Run("mrtrBroker suspended TTL expiry, wrong response types, and native MRTR edge paths", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Policy.DefaultSampling = config.PolicyAsk
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		d := newTestDaemonDirect(t, Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath})
		d.bridges.mrtrTTL = 40 * time.Millisecond

		b := d.bridges.ensure("sess-expire")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-expire") })

		// 1. Suspended call expires cleanly via TTL timer when client never resumes.
		meta := mrtrCallMeta{method: mcpMethodCallTool, poolKey: "srv", serverName: "srv", targetKey: "srv__slow"}
		unblocked := make(chan error, 1)
		res, needsInput, err := startSuspendedMRTR(
			context.Background(),
			b.mrtr,
			meta,
			false,
			pool.CallOptions{},
			&mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}},
			func(workCtx context.Context, _ pool.CallOptions) (*mcp.CallToolResult, error) {
				_, reqErr := b.mrtr.requestInput(workCtx, "srv", &mcp.ElicitParams{Mode: elicitModeForm, Message: "wait"})
				unblocked <- reqErr
				return nil, reqErr
			},
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
			func(r *mcp.CallToolResult) (mcp.InputRequestMap, string, bool) {
				if !callToolResultNeedsInput(r) {
					return nil, "", false
				}
				return r.InputRequests, r.RequestState, true
			},
		)
		require.NoError(t, err)
		require.True(t, needsInput)
		require.True(t, callToolResultNeedsInput(res))

		select {
		case expErr := <-unblocked:
			require.Error(t, expErr)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for suspended call TTL expiration")
		}

		// 2. Native MRTR empty InputRequests with state-only continuation and response validation.
		d.bridges.mrtrTTL = defaultMRTRTTL
		b2 := d.bridges.ensure("sess-native-edge")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-native-edge") })

		stateOnly, stateNeedsInput, err := handleNativeNeedsInput(
			b2.mrtr,
			meta,
			false,
			"up-continue-only",
			nil,
			&mcp.ClientCapabilities{},
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
		)
		require.NoError(t, err)
		assert.True(t, stateNeedsInput)
		assert.True(t, strings.HasPrefix(stateOnly.RequestState, mrtrTokenPrefix))
		assert.Empty(t, stateOnly.InputRequests)

		// Wrong response type rejected for both suspended and native validation helpers.
		_, err = validateSingleSuspendedResponse(mcp.InputResponseMap{}, mrtrInputElicit)
		require.Error(t, err)
		//nolint:staticcheck // SA1019: test mismatched ListRootsResult against Elicit expectation
		_, err = validateSingleSuspendedResponse(mcp.InputResponseMap{mrtrSuspendedInputKey: &mcp.ListRootsResult{}}, mrtrInputElicit)
		require.Error(t, err)
		assert.True(t, matchesInputResponseKind(&mcp.ElicitResult{Action: elicitActionAccept}, mrtrInputElicit))
		//nolint:staticcheck // SA1019: test CreateMessageResult response matching
		assert.True(t, matchesInputResponseKind(&mcp.CreateMessageResult{Role: "assistant"}, mrtrInputSampling))
		//nolint:staticcheck // SA1019: test ListRootsResult response matching
		assert.True(t, matchesInputResponseKind(&mcp.ListRootsResult{}, mrtrInputRoots))
		assert.False(t, matchesInputResponseKind(nil, mrtrInputAny))

		_, err = validateNativeResponses(mcp.InputResponseMap{"a": &mcp.ElicitResult{Action: elicitActionAccept}}, map[string]mrtrInputKind{"a": mrtrInputRoots})
		require.Error(t, err)

		// Native CreateMessageParams (basic) with ActionAsk -> missing confirm key rejected, and live policy reload to deny rejected.
		fullCaps := &mcp.ClientCapabilities{
			//nolint:staticcheck // SA1019: test native MRTR sampling evaluation
			Sampling:    &mcp.SamplingCapabilities{},
			Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}},
		}
		confirmRes, confirmNeedsInput, err := handleNativeNeedsInput(
			b2.mrtr,
			meta,
			false,
			"up-samp-1",
			mcp.InputRequestMap{
				//nolint:staticcheck // SA1019: test legacy CreateMessageParams in native MRTR
				"s": &mcp.CreateMessageParams{
					MaxTokens: 32,
					//nolint:staticcheck // SA1019: test legacy SamplingMessage in native MRTR
					Messages: []*mcp.SamplingMessage{{Role: "user", Content: &mcp.TextContent{Text: "hi"}}},
				},
			},
			fullCaps,
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
		)
		require.NoError(t, err)
		assert.True(t, confirmNeedsInput)
		assert.Contains(t, confirmRes.InputRequests, mrtrConfirmKeyPrefix+"s")

		// Flip live policy to deny before confirming -> advanceSamplingConfirmPhase fails closed.
		d.cfgMu.Lock()
		d.cfg = d.cfg.Clone()
		d.cfg.Policy.DefaultSampling = config.PolicyDeny
		d.cfgMu.Unlock()

		entry, _, err := b2.mrtr.consumeToken(confirmRes.RequestState, meta)
		require.NoError(t, err)
		_, _, err = advanceSamplingConfirmPhase(
			b2.mrtr,
			entry,
			mcp.InputResponseMap{
				mrtrConfirmKeyPrefix + "s": &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"confirm": true}},
			},
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "denied by policy")
	})
}

func TestEvaluateNativeInputRequestsMultipleConfirmKeys(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultSampling = config.PolicyAsk
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	d := newTestDaemonDirect(t, Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath})

	b := d.bridges.ensure("sess-multi-confirm")
	t.Cleanup(func() { d.releaseSessionUpstreams("sess-multi-confirm") })

	fullCaps := &mcp.ClientCapabilities{
		//nolint:staticcheck // SA1019: test native MRTR sampling evaluation
		Sampling:    &mcp.SamplingCapabilities{},
		Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}},
	}
	makeSamplingReq := func(text string) mcp.InputRequest {
		//nolint:staticcheck // SA1019: test legacy CreateMessageParams in native MRTR
		return &mcp.CreateMessageParams{
			MaxTokens: 32,
			//nolint:staticcheck // SA1019: test legacy SamplingMessage in native MRTR
			Messages: []*mcp.SamplingMessage{{Role: "user", Content: &mcp.TextContent{Text: text}}},
		}
	}

	t.Run("multiple sampling requests reuse confirmKeys and confirmReqs maps", func(t *testing.T) {
		sanitized, confirmReqs, confirmKeys, expectedKinds, err := b.mrtr.evaluateNativeInputRequests(
			"srv",
			mcp.InputRequestMap{
				"e1": &mcp.ElicitParams{Mode: elicitModeForm, Message: "confirm field"},
				"s1": makeSamplingReq("first"),
				"s2": makeSamplingReq("second"),
			},
			fullCaps,
		)
		require.NoError(t, err)
		assert.Len(t, sanitized, 3)
		assert.Len(t, confirmReqs, 2)
		assert.Contains(t, confirmReqs, mrtrConfirmKeyPrefix+"s1")
		assert.Contains(t, confirmReqs, mrtrConfirmKeyPrefix+"s2")
		assert.Equal(t, map[string]string{
			mrtrConfirmKeyPrefix + "s1": "s1",
			mrtrConfirmKeyPrefix + "s2": "s2",
		}, confirmKeys)
		assert.Equal(t, map[string]mrtrInputKind{
			"e1": mrtrInputElicit,
			"s1": mrtrInputSampling,
			"s2": mrtrInputSampling,
		}, expectedKinds)
	})

	t.Run("evaluation failure returns error and nil maps", func(t *testing.T) {
		sanitized, confirmReqs, confirmKeys, expectedKinds, err := b.mrtr.evaluateNativeInputRequests(
			"srv",
			mcp.InputRequestMap{
				"s1": makeSamplingReq("first"),
			},
			&mcp.ClientCapabilities{},
		)
		require.Error(t, err)
		assert.Nil(t, sanitized)
		assert.Nil(t, confirmReqs)
		assert.Nil(t, confirmKeys)
		assert.Nil(t, expectedKinds)
	})
}

func TestSessionBridgeConcurrencyAndLifecycleSafety(t *testing.T) {
	t.Parallel()

	t.Run("concurrent triggerRootsSync, syncPoolBridge, observeRequest, and close under -race", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Policy.DefaultSampling = config.PolicyAllow
		cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})

		srv := mcp.NewServer(&mcp.Implementation{Name: "stress-srv", Version: "1.0"}, nil)
		ct, st := mcp.NewInMemoryTransports()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		ss, err := srv.Connect(ctx, st, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ss.Close() })

		cl := mcp.NewClient(&mcp.Implementation{Name: "stress-cli", Version: "1.0"}, nil)
		//nolint:staticcheck // SA1019: test client registers root for ListRoots stress
		cl.AddRoots(&mcp.Root{URI: "file:///stress-r1", Name: "r1"})
		cs, err := cl.Connect(ctx, ct, &mcp.ClientSessionOptions{ProtocolVersion: pool.LegacyProtocolVersion})
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })

		fullCaps := &mcp.ClientCapabilities{
			//nolint:staticcheck // SA1019: test seeds RootsV2 capability
			RootsV2: &mcp.RootCapabilities{ListChanged: true},
			//nolint:staticcheck // SA1019: test seeds Sampling capability
			Sampling:    &mcp.SamplingCapabilities{},
			Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}},
		}

		const iterations = 40
		for i := range iterations {
			sid := fmt.Sprintf("stress-sess-%d", i)
			b := d.bridges.ensure(sid)
			require.NotNil(t, b)
			b.seedInitialCapabilities(fullCaps, modernProtocolVersion)

			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(4)
			go func() {
				defer wg.Done()
				<-start
				for range 20 {
					b.triggerRootsSync(ss)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for range 20 {
					b.syncPoolBridge()
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				for j := range 20 {
					ver := modernProtocolVersion
					if j%2 == 1 {
						ver = pool.LegacyProtocolVersion
					}
					b.observeRequest(&mcp.ListToolsRequest{
						Session: ss,
						Params: &mcp.ListToolsParams{
							Meta: mcp.Meta{
								mcp.MetaKeyProtocolVersion:    ver,
								mcp.MetaKeyClientCapabilities: fullCaps,
							},
						},
					})
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				detached := d.bridges.detach(sid)
				if detached != nil {
					detached.waitClosed()
				}
			}()

			close(start)
			wg.Wait()
			assert.Nil(t, d.bridges.get(sid))
		}

		// Verify NO bridge leaked into d.pool for the closed session ID:
		// acquiring a fresh ScopeSession upstream for stress-sess-0 MUST see zero bridge.
		const verifySID = "stress-sess-0"
		spec := serverConfigToSpec("srv", cfg.Servers["srv"])
		u, err := d.pool.Acquire(ctx, verifySID, "", spec)
		require.NoError(t, err)
		t.Cleanup(func() { _ = d.pool.ReleaseSession(context.Background(), verifySID) })

		assert.False(t, u.ClientMRTRDisabled(), "closed bridge must not remain registered in pool.sessionBridges")
		assert.False(t, upstreamUsesNativeMRTR(u))
		res, err := u.CallTool(ctx, "inspect_caps", nil)
		require.NoError(t, err)
		caps := decodeToolJSONResult[sbCapsPayload](t, res)
		assert.False(t, caps.HasRootsV2)
		assert.False(t, caps.HasSampling)
		assert.False(t, caps.HasElicitation)
	})

	t.Run("post-detach dispatchProtocolBridge and handleBridgeSetLoggingLevel do not resurrect bridge", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})

		const sid = "sess-no-resurrect"
		sess := newMCPSessionHandle(sid, ModeMeta, passthroughParams{}, nil)
		b := d.bridges.ensure(sid)
		require.NotNil(t, b)
		b.seedInitialCapabilities(&mcp.ClientCapabilities{
			//nolint:staticcheck // SA1019: seed RootsV2 before detach
			RootsV2: &mcp.RootCapabilities{ListChanged: true},
		}, modernProtocolVersion)

		detached := d.bridges.detach(sid)
		require.NotNil(t, detached)
		detached.waitClosed()
		require.Nil(t, d.bridges.get(sid))

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		_, err := d.dispatchProtocolBridge(
			ctx,
			sess,
			mcpMethodInitialize,
			&mcp.InitializeRequest{Params: &mcp.InitializeParams{ProtocolVersion: modernProtocolVersion}},
			func(context.Context, string, mcp.Request) (mcp.Result, error) {
				return &mcp.InitializeResult{ProtocolVersion: modernProtocolVersion}, nil
			},
		)
		require.NoError(t, err)
		assert.Nil(t, d.bridges.get(sid), "dispatchProtocolBridge(initialize) must not resurrect detached bridge")

		_, err = d.dispatchProtocolBridge(
			ctx,
			sess,
			mcpMethodSetLevel,
			//nolint:staticcheck // SA1019: test logging/setLevel after detach
			&mcp.ServerRequest[*mcp.SetLoggingLevelParams]{Params: &mcp.SetLoggingLevelParams{Level: "debug"}},
			func(context.Context, string, mcp.Request) (mcp.Result, error) {
				return nil, nil
			},
		)
		require.NoError(t, err)
		assert.Nil(t, d.bridges.get(sid), "dispatchProtocolBridge(logging/setLevel) must not resurrect detached bridge")

		d.handleBridgeSetLoggingLevel(ctx, sess, "warning")
		assert.Nil(t, d.bridges.get(sid), "handleBridgeSetLoggingLevel must not resurrect detached bridge")

		spec := serverConfigToSpec("srv", cfg.Servers["srv"])
		u, err := d.pool.Acquire(ctx, sid, "", spec)
		require.NoError(t, err)
		t.Cleanup(func() { _ = d.pool.ReleaseSession(context.Background(), sid) })
		assert.False(t, u.ClientMRTRDisabled(), "no bridge should be re-installed in pool after detach")
	})

	t.Run("upstreamUsesNativeMRTR and unhealthy upstream pruning in upstreamLastLogLevel", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["modern"] = sbMockServerConfig(config.ScopeSession)
		cfg.Servers["legacy"] = sbMockServerConfig(config.ScopeSession, "--legacy")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
		})

		assert.False(t, upstreamUsesNativeMRTR(nil))
		assert.False(t, upstreamUsesNativeMRTR(&pool.Upstream{}))

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Modern downstream (DisableClientMRTR=true): modern upstream uses native MRTR; legacy upstream does not.
		const modernSID = "sess-native-check"
		bm := d.bridges.ensure(modernSID)
		t.Cleanup(func() { d.releaseSessionUpstreams(modernSID) })
		bm.seedInitialCapabilities(&mcp.ClientCapabilities{}, modernProtocolVersion)

		uModern, err := d.pool.Acquire(ctx, modernSID, "", serverConfigToSpec("modern", cfg.Servers["modern"]))
		require.NoError(t, err)
		uLegacy, err := d.pool.Acquire(ctx, modernSID, "", serverConfigToSpec("legacy", cfg.Servers["legacy"]))
		require.NoError(t, err)

		assert.True(t, upstreamUsesNativeMRTR(uModern))
		assert.False(t, upstreamUsesNativeMRTR(uLegacy))

		// Flip bridge protocol version after acquire: immutable u.ClientMRTRDisabled() keeps classification stable.
		bm.seedInitialCapabilities(&mcp.ClientCapabilities{}, pool.LegacyProtocolVersion)
		assert.True(t, upstreamUsesNativeMRTR(uModern), "native MRTR classification must remain immutable per upstream")

		// Legacy downstream (DisableClientMRTR=false): even a 2026-07-28 upstream must NOT use native MRTR.
		const legacySID = "sess-legacy-check"
		bl := d.bridges.ensure(legacySID)
		t.Cleanup(func() { d.releaseSessionUpstreams(legacySID) })
		bl.seedInitialCapabilities(&mcp.ClientCapabilities{}, pool.LegacyProtocolVersion)

		uModernForLegacy, err := d.pool.Acquire(ctx, legacySID, "", serverConfigToSpec("modern", cfg.Servers["modern"]))
		require.NoError(t, err)
		assert.False(t, upstreamUsesNativeMRTR(uModernForLegacy))

		// Pruning unhealthy upstreams from upstreamLastLogLevel.
		deadU := &pool.Upstream{}
		bl.mu.Lock()
		bl.upstreamLastLogLevel[deadU] = "debug"
		bl.mu.Unlock()

		bl.recordUpstreamLogLevel(uLegacy, "warning")
		bl.mu.RLock()
		_, hasDead := bl.upstreamLastLogLevel[deadU]
		gotLive := bl.upstreamLastLogLevel[uLegacy]
		bl.mu.RUnlock()
		assert.False(t, hasDead, "unhealthy upstream must be pruned from upstreamLastLogLevel")
		assert.Equal(t, "warning", gotLive)
	})
}

func TestSessionBridgeModernRootsListChangedAndSoleInitialRootRemoval(t *testing.T) {
	t.Parallel()

	t.Run("2026-07-28 downstream roots/list_changed propagates without forbidden ListRoots RPC", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["legacy_srv"] = sbMockServerConfig(config.ScopeSession, "--legacy")
		cfg.Servers["modern_srv"] = sbMockServerConfig(config.ScopeSession)
		cfg.Servers["shared_srv"] = sbMockServerConfig(config.ScopeShared, "--legacy")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		clientOpts := &mcp.ClientOptions{
			Capabilities: &mcp.ClientCapabilities{
				//nolint:staticcheck // SA1019: test enables RootsV2.ListChanged on 2026-07-28 client
				RootsV2: &mcp.RootCapabilities{ListChanged: true},
			},
		}
		//nolint:staticcheck // SA1019: add initial client root on 2026-07-28 client
		cl, sess := connectUDSMCPClient(t, sockPath, ModeMeta, modernProtocolVersion, clientOpts,
			&mcp.Root{URI: "file:///modern-r1", Name: "r1"},
		)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Warm up all three upstreams so ScopeSession upstreams are live.
		for _, srvName := range []string{"legacy_srv", "modern_srv", "shared_srv"} {
			res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, srvName, "inspect_caps", nil, nil)
			require.NoError(t, err)
			assert.Equal(t, int32(0), decodeToolJSONResult[sbCapsPayload](t, res).RootsChangedCount)
		}

		// Adding a root emits notifications/roots/list_changed from the 2026-07-28 client.
		// syncRootsOnce must notify both ScopeSession upstreams via NotifyRootsChanged (NOT ss.ListRoots).
		//nolint:staticcheck // SA1019: mutate 2026-07-28 client roots
		cl.AddRoots(&mcp.Root{URI: "file:///modern-r2", Name: "r2"})
		for _, srvName := range []string{"legacy_srv", "modern_srv"} {
			require.Eventually(t, func() bool {
				res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, srvName, "inspect_caps", nil, nil)
				if err != nil {
					return false
				}
				return decodeToolJSONResult[sbCapsPayload](t, res).RootsChangedCount >= 1
			}, 3*time.Second, 25*time.Millisecond, "server %s did not receive roots/list_changed", srvName)

			rootsRes, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, srvName, "trigger_roots", nil, nil)
			require.NoError(t, err)
			assert.Len(t, decodeToolJSONResult[sbRootsPayload](t, rootsRes).Roots, 2)
		}

		// Removing a root also propagates a second notification.
		//nolint:staticcheck // SA1019: remove 2026-07-28 client root
		cl.RemoveRoots("file:///modern-r2")
		for _, srvName := range []string{"legacy_srv", "modern_srv"} {
			require.Eventually(t, func() bool {
				res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, srvName, "inspect_caps", nil, nil)
				if err != nil {
					return false
				}
				return decodeToolJSONResult[sbCapsPayload](t, res).RootsChangedCount >= 2
			}, 3*time.Second, 25*time.Millisecond, "server %s did not receive second roots/list_changed", srvName)
		}

		// Negative: ScopeShared upstream still receives zero roots/list_changed notifications.
		sharedRes, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "shared_srv", "inspect_caps", nil, nil)
		require.NoError(t, err)
		assert.Equal(t, int32(0), decodeToolJSONResult[sbCapsPayload](t, sharedRes).RootsChangedCount)
	})

	t.Run("2025-11-25 removing sole initial root before any AddRoots propagates list_changed", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, "--legacy")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		clientOpts := &mcp.ClientOptions{
			Capabilities: &mcp.ClientCapabilities{
				//nolint:staticcheck // SA1019: test enables RootsV2.ListChanged
				RootsV2: &mcp.RootCapabilities{ListChanged: true},
			},
		}
		//nolint:staticcheck // SA1019: client starts with sole initial root file:///r1
		cl, sess := connectUDSMCPClient(t, sockPath, ModeMeta, pool.LegacyProtocolVersion, clientOpts,
			&mcp.Root{URI: "file:///r1", Name: "r1"},
		)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// Upstream observes [file:///r1] via roots/list before any AddRoots call.
		rootsRes, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "srv", "trigger_roots", nil, nil)
		require.NoError(t, err)
		require.Len(t, decodeToolJSONResult[sbRootsPayload](t, rootsRes).Roots, 1)

		capsRes, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "srv", "inspect_caps", nil, nil)
		require.NoError(t, err)
		require.Equal(t, int32(0), decodeToolJSONResult[sbCapsPayload](t, capsRes).RootsChangedCount)

		// Remove the sole initial root ([file:///r1] -> []) with no prior AddRoots.
		//nolint:staticcheck // SA1019: remove sole initial root
		cl.RemoveRoots("file:///r1")
		require.Eventually(t, func() bool {
			res, callErr := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "srv", "inspect_caps", nil, nil)
			if callErr != nil {
				return false
			}
			return decodeToolJSONResult[sbCapsPayload](t, res).RootsChangedCount == 1
		}, 3*time.Second, 25*time.Millisecond)

		rootsRes, err = callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "srv", "trigger_roots", nil, nil)
		require.NoError(t, err)
		assert.Empty(t, decodeToolJSONResult[sbRootsPayload](t, rootsRes).Roots)
	})
}

func TestSessionBridgeStateOnlyMRTRCapProtocolError(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	sockPath, d := startSBTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
	})

	clientOpts := &mcp.ClientOptions{
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
		Capabilities:   &mcp.ClientCapabilities{},
	}
	_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, modernProtocolVersion, clientOpts)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Positive: under cap, state-only continuation returns mrtr1. token and resumes cleanly.
	res1, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "srv__trigger_state_only"},
	})
	require.NoError(t, err)
	require.NotNil(t, res1)
	assert.True(t, strings.HasPrefix(res1.RequestState, mrtrTokenPrefix))
	assert.Empty(t, res1.InputRequests)

	res2, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:         metaToolCallRead,
		Arguments:    map[string]any{"id": "srv__trigger_state_only"},
		RequestState: res1.RequestState,
	})
	require.NoError(t, err)
	assert.False(t, res2.IsError)
	assert.Equal(t, "up-state-only-1", decodeToolJSONResult[map[string]string](t, res2)["resumed"])

	// Find the single active session bridge and fill its MRTR pending table to the 64-entry cap.
	var activeBridge *downstreamBridge
	d.bridges.mu.RLock()
	for _, b := range d.bridges.sessions {
		activeBridge = b
		break
	}
	d.bridges.mu.RUnlock()
	require.NotNil(t, activeBridge)

	fillMeta := mrtrCallMeta{method: mcpMethodCallTool, poolKey: "srv", serverName: "srv", targetKey: "srv__fill"}
	for i := range maxPendingMRTRPerSession {
		_, storeErr := activeBridge.mrtr.storeNativeEntry(
			fillMeta,
			false,
			nativePhaseForwardUpstream,
			fmt.Sprintf("up-%d", i),
			nil,
			nil,
			nil,
		)
		require.NoError(t, storeErr)
	}

	// Negative: at the 64-entry cap, a state-only native MRTR continuation MUST return
	// a JSON-RPC protocol error (NOT CallToolResult{IsError: true}) in meta mode.
	cappedRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "srv__trigger_state_only"},
	})
	assert.Nil(t, cappedRes)
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(jsonrpc.CodeInternalError), rpcErr.Code)
	assert.Contains(t, rpcErr.Message, "too many pending")
}

func TestSessionBridgeSamplingAskLivePolicyReloadToDeny(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		downstreamProto    string
		reloadPolicy       string
		wantSamplingCalled bool
	}{
		{
			name:               "2025-11-25 legacy ask reloaded to deny rejects sampling after user confirms",
			downstreamProto:    pool.LegacyProtocolVersion,
			reloadPolicy:       config.PolicyDeny,
			wantSamplingCalled: false,
		},
		{
			name:               "2026-07-28 suspended ask reloaded to deny rejects sampling after user confirms",
			downstreamProto:    modernProtocolVersion,
			reloadPolicy:       config.PolicyDeny,
			wantSamplingCalled: false,
		},
		{
			name:               "2025-11-25 legacy ask reloaded to allow permits sampling after user confirms",
			downstreamProto:    pool.LegacyProtocolVersion,
			reloadPolicy:       config.PolicyAllow,
			wantSamplingCalled: true,
		},
		{
			name:               "2026-07-28 suspended ask reloaded to allow permits sampling after user confirms",
			downstreamProto:    modernProtocolVersion,
			reloadPolicy:       config.PolicyAllow,
			wantSamplingCalled: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			cfg.Policy.DefaultSampling = config.PolicyAsk
			cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, "--legacy")
			cfgPath := writeTestConfig(t, runtimeDir, cfg)
			sockPath, d := startSBTestDaemon(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
			})

			var (
				elicitCalled   atomic.Bool
				samplingCalled atomic.Bool
			)
			clientOpts := &mcp.ClientOptions{
				Capabilities: &mcp.ClientCapabilities{
					//nolint:staticcheck // SA1019: test advertises Sampling capability
					Sampling:    &mcp.SamplingCapabilities{},
					Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}},
				},
				ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					elicitCalled.Store(true)
					// Mutate live daemon sampling policy while awaiting user confirmation.
					d.cfgMu.Lock()
					nextCfg := d.cfg.Clone()
					nextCfg.Policy.DefaultSampling = tc.reloadPolicy
					d.cfg = nextCfg
					d.cfgMu.Unlock()
					assert.Contains(t, req.Params.Message, "srv")
					return &mcp.ElicitResult{
						Action:  elicitActionAccept,
						Content: map[string]any{samplingConfirmKey: true},
					}, nil
				},
				//nolint:staticcheck // SA1019: test sampling handler
				CreateMessageWithToolsHandler: func(context.Context, *mcp.CreateMessageWithToolsRequest) (*mcp.CreateMessageWithToolsResult, error) {
					samplingCalled.Store(true)
					//nolint:staticcheck // SA1019: test sampling response
					return &mcp.CreateMessageWithToolsResult{
						Model:      "live-check-llm",
						Role:       "assistant",
						StopReason: "endTurn",
						Content:    []mcp.Content{&mcp.TextContent{Text: "ok"}},
					}, nil
				},
			}

			_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, tc.downstreamProto, clientOpts)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "srv", "trigger_sampling", nil, nil)
			assert.True(t, elicitCalled.Load(), "confirmation elicitation must have been presented")
			assert.Equal(t, tc.wantSamplingCalled, samplingCalled.Load())

			if tc.wantSamplingCalled {
				require.NoError(t, err)
				require.NotNil(t, res)
				assert.False(t, res.IsError)
				assert.Equal(t, "live-check-llm", decodeToolJSONResult[sbSamplingPayload](t, res).Model)
				return
			}

			if err != nil {
				assert.Contains(t, strings.ToLower(err.Error()), "denied")
			} else {
				require.NotNil(t, res)
				assert.True(t, res.IsError)
				require.NotEmpty(t, res.Content)
				tcBlock, ok := res.Content[0].(*mcp.TextContent)
				require.True(t, ok)
				assert.Contains(t, strings.ToLower(tcBlock.Text), "denied")
			}
		})
	}
}

func TestSessionBridgeCrossVersionLoggingTranslation(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run(mode+"/2025-11-25 logging/setLevel to 2026-07-28 _meta.logLevel", func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			cfg.Servers["modern"] = sbMockServerConfig(config.ScopeSession)
			cfgPath := writeTestConfig(t, runtimeDir, cfg)
			sockPath, _, _ := startTestDaemon(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				Version:    "1.0.0",
			})

			_, sess := connectUDSMCPClient(t, sockPath, mode, pool.LegacyProtocolVersion, &mcp.ClientOptions{
				Capabilities: &mcp.ClientCapabilities{},
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			//nolint:staticcheck // SA1019: 2025-11-25 client sends logging/setLevel
			require.NoError(t, sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "warning"}))
			res, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "modern", "inspect_caps", nil, nil)
			require.NoError(t, err)
			caps := decodeToolJSONResult[sbCapsPayload](t, res)
			assert.Equal(t, modernProtocolVersion, caps.ProtocolVersion)
			assert.Empty(t, caps.LastSetLevel, "2026-07-28 upstream should receive _meta.logLevel, not logging/setLevel")
			assert.Equal(t, "warning", caps.MetaLogLevel)

			// Updating session level updates translated _meta.logLevel on subsequent calls.
			//nolint:staticcheck // SA1019: 2025-11-25 client updates logging/setLevel
			require.NoError(t, sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "error"}))
			res, err = callHubTool(ctx, t, sess, mode, metaToolCallRead, "modern", "inspect_caps", nil, nil)
			require.NoError(t, err)
			assert.Equal(t, "error", decodeToolJSONResult[sbCapsPayload](t, res).MetaLogLevel)
		})

		t.Run(mode+"/2026-07-28 _meta.logLevel to 2025-11-25 logging/setLevel", func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			cfg.Servers["legacy"] = sbMockServerConfig(config.ScopeSession, "--legacy")
			cfgPath := writeTestConfig(t, runtimeDir, cfg)
			sockPath, _, _ := startTestDaemon(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				Version:    "1.0.0",
			})

			_, sess := connectUDSMCPClient(t, sockPath, mode, modernProtocolVersion, &mcp.ClientOptions{
				Capabilities: &mcp.ClientCapabilities{},
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// Negative: invalid _meta.logLevel fails closed with -32602.
			_, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "legacy", "inspect_caps", nil, mcp.Meta{
				//nolint:staticcheck // SA1019: test invalid _meta.logLevel rejection
				mcp.MetaKeyLogLevel: "verbose",
			})
			require.Error(t, err)
			var rpcErr *jsonrpc.Error
			require.ErrorAs(t, err, &rpcErr)
			assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

			// Positive: valid _meta.logLevel translates into upstream logging/setLevel RPC.
			res, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "legacy", "inspect_caps", nil, mcp.Meta{
				//nolint:staticcheck // SA1019: pass SEP-2575 _meta.logLevel to translate to 2025-11-25
				mcp.MetaKeyLogLevel: "warning",
			})
			require.NoError(t, err)
			caps := decodeToolJSONResult[sbCapsPayload](t, res)
			assert.Equal(t, pool.LegacyProtocolVersion, caps.ProtocolVersion)
			assert.Equal(t, "warning", caps.LastSetLevel)

			// Changing _meta.logLevel updates upstream logging/setLevel again.
			res, err = callHubTool(ctx, t, sess, mode, metaToolCallRead, "legacy", "inspect_caps", nil, mcp.Meta{
				//nolint:staticcheck // SA1019: update SEP-2575 _meta.logLevel
				mcp.MetaKeyLogLevel: "debug",
			})
			require.NoError(t, err)
			assert.Equal(t, "debug", decodeToolJSONResult[sbCapsPayload](t, res).LastSetLevel)
		})
	}
}

func TestSessionBridgeMidMRTRAllowToAskReload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		upstreamLegacy bool
		inputKey       string
	}{
		{name: "native_2026-07-28_upstream", upstreamLegacy: false, inputKey: "elicit"},
		{name: "suspended_2025-11-25_upstream", upstreamLegacy: true, inputKey: mrtrSuspendedInputKey},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			cfg.Policy.DefaultDestructive = config.PolicyAllow
			var extra []string
			if tc.upstreamLegacy {
				extra = append(extra, "--legacy")
			}
			cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, extra...)
			cfgPath := writeTestConfig(t, runtimeDir, cfg)
			sockPath, d := startSBTestDaemon(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
			})

			clientOpts := &mcp.ClientOptions{
				MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
				Capabilities: &mcp.ClientCapabilities{
					Elicitation: &mcp.ElicitationCapabilities{
						Form: &mcp.FormElicitationCapabilities{},
					},
				},
			}
			_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, modernProtocolVersion, clientOpts)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			callArgs := map[string]any{
				"id":   "srv__danger_elicit",
				"args": map[string]any{"mode": "form", "message": "Confirm mid-MRTR"},
			}

			// Round 1 under allow policy mints mrtr1. with hubConfirmed=false (no v1. prompt).
			res1, err := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:      metaToolCallDestructive,
				Arguments: callArgs,
			})
			require.NoError(t, err)
			require.True(t, res1.NeedsInput())
			require.True(t, strings.HasPrefix(res1.RequestState, mrtrTokenPrefix), "expected mrtr1. token, got %q", res1.RequestState)

			// Reload live policy from allow -> ask while the unconfirmed MRTR token is pending.
			d.cfgMu.Lock()
			nextCfg := d.cfg.Clone()
			nextCfg.Policy.DefaultDestructive = config.PolicyAsk
			d.cfg = nextCfg
			d.cfgMu.Unlock()

			// Negative: resuming with the unconfirmed mrtr1. token MUST fail closed and NOT bypass confirmation.
			res2, err := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:         metaToolCallDestructive,
				Arguments:    callArgs,
				RequestState: res1.RequestState,
				InputResponses: mcp.InputResponseMap{
					tc.inputKey: &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"approved": true}},
				},
			})
			require.NoError(t, err)
			require.NotNil(t, res2)
			assert.False(t, res2.NeedsInput())
			assert.True(t, res2.IsError, "mid-MRTR allow->ask reload must not bypass hub confirmation")
			require.NotEmpty(t, res2.Content)
			tcBlock, ok := res2.Content[0].(*mcp.TextContent)
			require.True(t, ok)
			assert.Contains(t, strings.ToLower(tcBlock.Text), "confirmation")

			// Negative: the aborted mrtr1. token must not remain reusable even if policy flips back to allow.
			d.cfgMu.Lock()
			revertCfg := d.cfg.Clone()
			revertCfg.Policy.DefaultDestructive = config.PolicyAllow
			d.cfg = revertCfg
			d.cfgMu.Unlock()

			_, err = sess.CallTool(ctx, &mcp.CallToolParams{
				Name:         metaToolCallDestructive,
				Arguments:    callArgs,
				RequestState: res1.RequestState,
				InputResponses: mcp.InputResponseMap{
					tc.inputKey: &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"approved": true}},
				},
			})
			require.Error(t, err, "aborted MRTR token must not remain usable")

			// Positive: under ask policy, retrying from scratch goes through v1. confirmation -> mrtr1. (hubConfirmed=true) -> success.
			d.cfgMu.Lock()
			askCfg := d.cfg.Clone()
			askCfg.Policy.DefaultDestructive = config.PolicyAsk
			d.cfg = askCfg
			d.cfgMu.Unlock()

			rConfirm, err := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:      metaToolCallDestructive,
				Arguments: callArgs,
			})
			require.NoError(t, err)
			require.True(t, rConfirm.NeedsInput())
			assert.True(t, strings.HasPrefix(rConfirm.RequestState, "v1."), "expected v1. confirm token, got %q", rConfirm.RequestState)

			rUpstream, err := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:         metaToolCallDestructive,
				Arguments:    callArgs,
				RequestState: rConfirm.RequestState,
				InputResponses: mcp.InputResponseMap{
					"confirm": &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"confirm": true}},
				},
			})
			require.NoError(t, err)
			require.True(t, rUpstream.NeedsInput())
			assert.True(t, strings.HasPrefix(rUpstream.RequestState, mrtrTokenPrefix))

			rDone, err := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:         metaToolCallDestructive,
				Arguments:    callArgs,
				RequestState: rUpstream.RequestState,
				InputResponses: mcp.InputResponseMap{
					tc.inputKey: &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"approved": true}},
				},
			})
			require.NoError(t, err)
			assert.False(t, rDone.NeedsInput())
			assert.Equal(t, elicitActionAccept, decodeToolJSONResult[sbElicitPayload](t, rDone).Action)
		})
	}
}

func TestSessionBridgeLoopbackHTTPOversizedInitFallback(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultSampling = config.PolicyAllow
	cfg.Policy.Servers = map[string]config.ServerPolicy{
		"denied_srv": {Sampling: config.PolicyDeny},
	}
	cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession, "--legacy")
	cfg.Servers["denied_srv"] = sbMockServerConfig(config.ScopeSession, "--legacy")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	_, d := startSBTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
		ListenAddr: "127.0.0.1:0",
	})
	httpAddr, tokenPath := d.httpListenerSnapshot()
	require.NotEmpty(t, httpAddr)
	tokenRaw, err := os.ReadFile(tokenPath)
	require.NoError(t, err)
	token := strings.TrimSpace(string(tokenRaw))

	clientOpts := &mcp.ClientOptions{
		Capabilities: &mcp.ClientCapabilities{
			//nolint:staticcheck // SA1019: test oversized HTTP client RootsV2
			RootsV2: &mcp.RootCapabilities{ListChanged: true},
			//nolint:staticcheck // SA1019: test oversized HTTP client Sampling
			Sampling: &mcp.SamplingCapabilities{Tools: &mcp.SamplingToolsCapabilities{}},
			Elicitation: &mcp.ElicitationCapabilities{
				Form: &mcp.FormElicitationCapabilities{},
				URL:  &mcp.URLElicitationCapabilities{},
			},
		},
		//nolint:staticcheck // SA1019: test oversized HTTP client sampling handler
		CreateMessageWithToolsHandler: func(_ context.Context, _ *mcp.CreateMessageWithToolsRequest) (*mcp.CreateMessageWithToolsResult, error) {
			//nolint:staticcheck // SA1019: return test sampling result
			return &mcp.CreateMessageWithToolsResult{
				Model:      "http-fallback-llm",
				Role:       "assistant",
				StopReason: "endTurn",
				Content:    []mcp.Content{&mcp.TextContent{Text: "fallback-ok"}},
			}, nil
		},
		ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			assert.True(t, strings.HasPrefix(req.Params.Message, "[mcp-hub: srv] "))
			return &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"approved": true}}, nil
		},
	}

	endpoint := fmt.Sprintf("http://%s/mcp?mode=%s", httpAddr, ModePassthrough)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Pad ClientInfo.Title past maxProbeBodyPeekBytes so peekInitialHTTPMCPRequest returns !peek.hasInit.
	httpClient := newLoopbackAuthHTTPClient(t, token, nil)
	cl := mcp.NewClient(&mcp.Implementation{
		Name:    "http-oversized-client",
		Title:   strings.Repeat("p", maxProbeBodyPeekBytes+1024),
		Version: "1.0.0",
	}, clientOpts)
	//nolint:staticcheck // SA1019: configure HTTP client roots for fallback test
	cl.AddRoots(&mcp.Root{URI: "file:///http-oversized-ws", Name: "oversized-ws"})

	sess, err := cl.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint:   endpoint,
		HTTPClient: httpClient,
	}, &mcp.ClientSessionOptions{ProtocolVersion: pool.LegacyProtocolVersion})
	require.NoError(t, err)
	t.Cleanup(func() { _ = sess.Close() })

	// Positive: passthrough fallback advertised capabilities before acquireSessionUpstreams.
	res, err := callHubTool(ctx, t, sess, ModePassthrough, "", "srv", "inspect_caps", nil, nil)
	require.NoError(t, err)
	caps := decodeToolJSONResult[sbCapsPayload](t, res)
	assert.True(t, caps.HasRootsV2)
	assert.True(t, caps.HasSampling)
	assert.True(t, caps.HasSamplingTools)
	assert.True(t, caps.HasElicitationForm)
	assert.True(t, caps.HasElicitationURL)

	// Negative: per-server sampling deny policy still withholds sampling capability during fallback.
	resDenied, err := callHubTool(ctx, t, sess, ModePassthrough, "", "denied_srv", "inspect_caps", nil, nil)
	require.NoError(t, err)
	deniedCaps := decodeToolJSONResult[sbCapsPayload](t, resDenied)
	assert.False(t, deniedCaps.HasSampling)
	assert.True(t, deniedCaps.HasRootsV2)

	// Roots, sampling, and elicitation all work end-to-end over the fallback HTTP passthrough session.
	res, err = callHubTool(ctx, t, sess, ModePassthrough, "", "srv", "trigger_roots", nil, nil)
	require.NoError(t, err)
	roots := decodeToolJSONResult[sbRootsPayload](t, res)
	require.Len(t, roots.Roots, 1)
	assert.Equal(t, "file:///http-oversized-ws", roots.Roots[0].URI)

	res, err = callHubTool(ctx, t, sess, ModePassthrough, "", "srv", "trigger_sampling", nil, nil)
	require.NoError(t, err)
	assert.Equal(t, "http-fallback-llm", decodeToolJSONResult[sbSamplingPayload](t, res).Model)

	res, err = callHubTool(ctx, t, sess, ModePassthrough, "", "srv", "trigger_elicit", map[string]any{"mode": "form"}, nil)
	require.NoError(t, err)
	assert.Equal(t, elicitActionAccept, decodeToolJSONResult[sbElicitPayload](t, res).Action)
}

func TestSessionBridgeRound2SecurityRegressions(t *testing.T) {
	t.Parallel()

	t.Run("parseInitialMCPFrame batch prefers initialize and discover over leading ping", func(t *testing.T) {
		t.Parallel()
		pingJSON := `{"jsonrpc":"2.0","id":1,"method":"ping"}`
		discoverJSON := `{"jsonrpc":"2.0","id":2,"method":"server/discover"}`
		initJSON := `{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{"roots":{"listChanged":true},"sampling":{"tools":{}},"elicitation":{"form":{}}}}}`
		toolsJSON := `{"jsonrpc":"2.0","id":4,"method":"tools/list"}`

		tests := []struct {
			name        string
			payload     string
			wantHasInit bool
			wantMethod  string
			wantProto   string
			wantRoots   bool
		}{
			{
				name:        "ping then initialize detects initialize capabilities",
				payload:     "[" + pingJSON + "," + initJSON + "]",
				wantHasInit: true,
				wantMethod:  mcpMethodInitialize,
				wantProto:   pool.LegacyProtocolVersion,
				wantRoots:   true,
			},
			{
				name:        "ping then server/discover detects discover probe",
				payload:     "[" + pingJSON + "," + discoverJSON + "]",
				wantHasInit: false,
				wantMethod:  httpMCPDiscoverMethod,
			},
			{
				name:        "server/discover then initialize prefers initialize",
				payload:     "[" + discoverJSON + "," + initJSON + "]",
				wantHasInit: true,
				wantMethod:  mcpMethodInitialize,
				wantProto:   pool.LegacyProtocolVersion,
				wantRoots:   true,
			},
			{
				name:        "ping then tools/list falls back to first non-empty method",
				payload:     "[" + pingJSON + "," + toolsJSON + "]",
				wantHasInit: false,
				wantMethod:  "ping",
			},
			{
				name:        "empty batch returns zero peek",
				payload:     "[]",
				wantHasInit: false,
				wantMethod:  "",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				p := parseInitialMCPFrame([]byte(tc.payload))
				assert.Equal(t, tc.wantHasInit, p.hasInit)
				assert.Equal(t, tc.wantMethod, p.method)
				assert.Equal(t, tc.wantProto, p.protocolVersion)
				assert.Equal(t, tc.wantRoots, clientHasRoots(p.caps))
			})
		}
	})

	t.Run("abortByToken ignores forged or unsigned tokens and aborts authentic tokens", func(t *testing.T) {
		t.Parallel()
		d := newTestDaemonDirect(t, Options{RuntimeDir: shortTempDir(t)})
		b := d.bridges.ensure("sess-abort-hmac")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-abort-hmac") })

		metaNative := mrtrCallMeta{method: mcpMethodCallTool, poolKey: "srv", serverName: "srv", targetKey: "srv__native"}
		nativeTok, err := b.mrtr.storeNativeEntry(metaNative, false, nativePhaseForwardUpstream, "up-1", nil, nil, nil)
		require.NoError(t, err)

		metaSusp := mrtrCallMeta{method: mcpMethodCallTool, poolKey: "srv", serverName: "srv", targetKey: "srv__susp"}
		unblocked := make(chan error, 1)
		suspRes, suspNeedsInput, err := startSuspendedMRTR(
			context.Background(),
			b.mrtr,
			metaSusp,
			false,
			pool.CallOptions{},
			&mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}},
			func(workCtx context.Context, _ pool.CallOptions) (*mcp.CallToolResult, error) {
				_, reqErr := b.mrtr.requestInput(workCtx, "srv", &mcp.ElicitParams{Mode: elicitModeForm, Message: "hold"})
				unblocked <- reqErr
				return nil, reqErr
			},
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
			func(r *mcp.CallToolResult) (mcp.InputRequestMap, string, bool) {
				if !callToolResultNeedsInput(r) {
					return nil, "", false
				}
				return r.InputRequests, r.RequestState, true
			},
		)
		require.NoError(t, err)
		require.True(t, suspNeedsInput)
		suspTok := suspRes.RequestState
		require.True(t, isMRTRToken(suspTok))

		// Build forged tokens reusing the real stateIDs with bad signatures / altered exp.
		forgeSig := func(tok string) string {
			parts := strings.Split(tok, ".")
			require.Len(t, parts, 4)
			return parts[0] + "." + parts[1] + "." + parts[2] + "." + strings.Repeat("0", 64)
		}
		forgeExp := func(tok string) string {
			parts := strings.Split(tok, ".")
			require.Len(t, parts, 4)
			return parts[0] + ".9999999999." + parts[2] + "." + parts[3]
		}

		for _, bad := range []string{
			"",
			"v1.123.abc.def",
			"mrtr1.notanumber.00112233445566778899aabbccddeeff." + strings.Repeat("a", 64),
			forgeSig(nativeTok),
			forgeExp(nativeTok),
			forgeSig(suspTok),
			forgeExp(suspTok),
		} {
			b.mrtr.abortByToken(bad)
		}

		// Negative: forged abort attempts MUST leave both native and suspended entries intact.
		_, err = b.mrtr.verifyTokenForConfirmBypass(nativeTok, metaNative)
		require.NoError(t, err, "forged abort must not remove live native entry")
		_, err = b.mrtr.verifyTokenForConfirmBypass(suspTok, metaSusp)
		require.NoError(t, err, "forged abort must not remove live suspended entry")
		select {
		case gotErr := <-unblocked:
			t.Fatalf("forged abort unexpectedly terminated suspended call: %v", gotErr)
		default:
		}

		// Positive: authentic signed tokens DO abort and terminate cleanly.
		b.mrtr.abortByToken(nativeTok)
		_, err = b.mrtr.verifyTokenForConfirmBypass(nativeTok, metaNative)
		require.Error(t, err, "authentic abort must remove native entry")

		b.mrtr.abortByToken(suspTok)
		select {
		case gotErr := <-unblocked:
			require.ErrorIs(t, gotErr, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for authentic abort to terminate suspended call")
		}
	})

	t.Run("validateAndSanitizeElicitParams rejects cross-mode fields", func(t *testing.T) {
		t.Parallel()
		bothCaps := &mcp.ClientCapabilities{
			Elicitation: &mcp.ElicitationCapabilities{
				Form: &mcp.FormElicitationCapabilities{},
				URL:  &mcp.URLElicitationCapabilities{},
			},
		}
		schema := map[string]any{"type": "object", "properties": map[string]any{"ok": map[string]any{"type": "boolean"}}}

		tests := []struct {
			name     string
			params   *mcp.ElicitParams
			wantErr  bool
			wantMode string
		}{
			{
				name:     "valid explicit form mode",
				params:   &mcp.ElicitParams{Mode: elicitModeForm, Message: "confirm", RequestedSchema: schema},
				wantErr:  false,
				wantMode: elicitModeForm,
			},
			{
				name:     "valid default form mode",
				params:   &mcp.ElicitParams{Message: "confirm", RequestedSchema: schema},
				wantErr:  false,
				wantMode: elicitModeForm,
			},
			{
				name:     "valid explicit url mode",
				params:   &mcp.ElicitParams{Mode: elicitModeURL, Message: "sign in", URL: "https://example.com/auth", ElicitationID: "e1"},
				wantErr:  false,
				wantMode: elicitModeURL,
			},
			{
				name:     "valid inferred url mode without schema",
				params:   &mcp.ElicitParams{Message: "sign in", URL: "https://example.com/auth"},
				wantErr:  false,
				wantMode: elicitModeURL,
			},
			{
				name:    "rejects form mode with URL",
				params:  &mcp.ElicitParams{Mode: elicitModeForm, Message: "confirm", URL: "https://example.com/auth", RequestedSchema: schema},
				wantErr: true,
			},
			{
				name:    "rejects form mode with bad URL",
				params:  &mcp.ElicitParams{Mode: elicitModeForm, Message: "confirm", URL: "javascript:alert(1)"},
				wantErr: true,
			},
			{
				name:    "rejects url mode with RequestedSchema",
				params:  &mcp.ElicitParams{Mode: elicitModeURL, Message: "sign in", URL: "https://example.com/auth", RequestedSchema: schema},
				wantErr: true,
			},
			{
				name:    "rejects inferred url mode with RequestedSchema",
				params:  &mcp.ElicitParams{Message: "sign in", URL: "https://example.com/auth", RequestedSchema: schema},
				wantErr: true,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				got, err := validateAndSanitizeElicitParams("srv", tc.params, bothCaps)
				if tc.wantErr {
					require.Error(t, err)
					var rpcErr *jsonrpc.Error
					require.ErrorAs(t, err, &rpcErr)
					assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)
					return
				}
				require.NoError(t, err)
				require.NotNil(t, got)
				assert.Equal(t, tc.wantMode, got.Mode)
			})
		}
	})

	t.Run("forwardSamplingRequest handles CreateMessageResult conversion on suspended MRTR", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, createMessageResultToWithTools(nil))
		//nolint:staticcheck // SA1019: verify CreateMessageResult without Content converts cleanly
		emptyConv := createMessageResultToWithTools(&mcp.CreateMessageResult{Model: "m0", Role: "assistant"})
		require.NotNil(t, emptyConv)
		assert.Nil(t, emptyConv.Content)

		d := newTestDaemonDirect(t, Options{RuntimeDir: shortTempDir(t)})
		b := d.bridges.ensure("sess-samp-conv")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-samp-conv") })
		b.seedInitialCapabilities(&mcp.ClientCapabilities{
			//nolint:staticcheck // SA1019: seed Sampling capability for unit test
			Sampling: &mcp.SamplingCapabilities{},
		}, modernProtocolVersion)

		runSuspendedSampling := func(resp mcp.InputResponse) (*mcp.CreateMessageWithToolsResult, error) { //nolint:staticcheck // SA1019: test helper returns CreateMessageWithToolsResult
			t.Helper()
			meta := mrtrCallMeta{method: mcpMethodCallTool, poolKey: "srv", serverName: "srv", targetKey: "srv__samp"}
			makeNeeds := func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			}
			extractNeeds := func(r *mcp.CallToolResult) (mcp.InputRequestMap, string, bool) {
				if !callToolResultNeedsInput(r) {
					return nil, "", false
				}
				return r.InputRequests, r.RequestState, true
			}
			type sampOut struct {
				//nolint:staticcheck // SA1019: capture CreateMessageWithToolsResult from forwardSamplingRequest
				res *mcp.CreateMessageWithToolsResult
				err error
			}
			outCh := make(chan sampOut, 1)
			r1, r1NeedsInput, err := startSuspendedMRTR(
				context.Background(),
				b.mrtr,
				meta,
				false,
				pool.CallOptions{},
				nil,
				func(workCtx context.Context, _ pool.CallOptions) (*mcp.CallToolResult, error) {
					//nolint:staticcheck // SA1019: exercise forwardSamplingRequest on 2026-07-28 suspended MRTR
					res, callErr := b.forwardSamplingRequest(workCtx, "srv", nil, modernProtocolVersion, &mcp.CreateMessageWithToolsParams{MaxTokens: 32})
					outCh <- sampOut{res: res, err: callErr}
					return &mcp.CallToolResult{}, callErr
				},
				makeNeeds,
				extractNeeds,
			)
			require.NoError(t, err)
			require.True(t, r1NeedsInput)
			require.True(t, callToolResultNeedsInput(r1))

			_, _, resumeErr := resumeMRTR(
				context.Background(),
				b.mrtr,
				meta,
				r1.RequestState,
				mcp.InputResponseMap{mrtrSuspendedInputKey: resp},
				pool.CallOptions{},
				nil,
				func(context.Context, pool.CallOptions) (*mcp.CallToolResult, error) {
					return &mcp.CallToolResult{}, nil
				},
				makeNeeds,
				extractNeeds,
			)
			out := <-outCh
			if resumeErr != nil {
				return nil, resumeErr
			}
			return out.res, out.err
		}

		// Positive 1: *mcp.CreateMessageResult converts cleanly into *mcp.CreateMessageWithToolsResult.
		//nolint:staticcheck // SA1019: construct CreateMessageResult for suspended MRTR response
		basicResp := &mcp.CreateMessageResult{
			Meta:       mcp.Meta{"trace": "abc"},
			Model:      "basic-model",
			Role:       "assistant",
			StopReason: "endTurn",
			Content:    &mcp.TextContent{Text: "basic-text"},
		}
		gotBasic, err := runSuspendedSampling(basicResp)
		require.NoError(t, err)
		require.NotNil(t, gotBasic)
		assert.Equal(t, "basic-model", gotBasic.Model)
		assert.Equal(t, mcp.Role("assistant"), gotBasic.Role)
		assert.Equal(t, "endTurn", gotBasic.StopReason)
		assert.Equal(t, "abc", gotBasic.Meta["trace"])
		require.Len(t, gotBasic.Content, 1)
		tcBlock, ok := gotBasic.Content[0].(*mcp.TextContent)
		require.True(t, ok)
		assert.Equal(t, "basic-text", tcBlock.Text)

		// Positive 2: *mcp.CreateMessageWithToolsResult passes through unchanged.
		//nolint:staticcheck // SA1019: construct CreateMessageWithToolsResult for suspended MRTR response
		toolsResp := &mcp.CreateMessageWithToolsResult{
			Model:      "tools-model",
			Role:       "assistant",
			StopReason: "toolUse",
			Content:    []mcp.Content{&mcp.TextContent{Text: "tools-text"}},
		}
		gotTools, err := runSuspendedSampling(toolsResp)
		require.NoError(t, err)
		assert.Equal(t, toolsResp, gotTools)

		// Negative: typed-nil *mcp.CreateMessageResult rejected cleanly.
		//nolint:staticcheck // SA1019: construct typed-nil CreateMessageResult for negative test
		var nilBasic *mcp.CreateMessageResult
		_, err = runSuspendedSampling(nilBasic)
		require.Error(t, err)
	})

	t.Run("advanceSamplingConfirmPhase and evaluateNativeSampling fail closed on unrecognized policy and nil bridge", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Policy.DefaultSampling = config.PolicyAsk
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		d := newTestDaemonDirect(t, Options{RuntimeDir: runtimeDir, ConfigPath: cfgPath})
		b := d.bridges.ensure("sess-samp-failclosed")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-samp-failclosed") })

		meta := mrtrCallMeta{method: mcpMethodCallTool, poolKey: "srv", serverName: "srv", targetKey: "srv__samp"}
		fullCaps := &mcp.ClientCapabilities{
			//nolint:staticcheck // SA1019: seed Sampling capability for native MRTR test
			Sampling:    &mcp.SamplingCapabilities{},
			Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}},
		}
		confirmRes, confirmNeeds, err := handleNativeNeedsInput(
			b.mrtr,
			meta,
			false,
			"up-samp-bad-policy",
			mcp.InputRequestMap{
				//nolint:staticcheck // SA1019: test CreateMessageWithToolsParams policy re-evaluation
				"s": &mcp.CreateMessageWithToolsParams{MaxTokens: 32},
			},
			fullCaps,
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
		)
		require.NoError(t, err)
		require.True(t, confirmNeeds)

		// Reload live policy to an unrecognized action -> must fail closed via guard.EvaluateSampling.
		d.cfgMu.Lock()
		nextCfg := d.cfg.Clone()
		nextCfg.Policy.DefaultSampling = "unrecognized_action"
		d.cfg = nextCfg
		d.cfgMu.Unlock()

		entry, _, err := b.mrtr.consumeToken(confirmRes.RequestState, meta)
		require.NoError(t, err)
		_, _, err = advanceSamplingConfirmPhase(
			b.mrtr,
			entry,
			mcp.InputResponseMap{
				mrtrConfirmKeyPrefix + "s": &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{samplingConfirmKey: true}},
			},
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unrecognized policy action")

		// Nil broker/bridge/daemon guards must fail closed without panicking.
		nilBridgeBroker := newMRTRBroker(nil, nil, defaultMRTRTTL, nil)
		_, _, err = advanceSamplingConfirmPhase(
			nilBridgeBroker,
			&mrtrPendingEntry{meta: meta},
			mcp.InputResponseMap{},
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "denied")

		//nolint:staticcheck // SA1019: verify evaluateNativeSampling nil bridge guard
		_, err = nilBridgeBroker.evaluateNativeSampling("srv", &mcp.CreateMessageWithToolsParams{MaxTokens: 16}, fullCaps)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "denied")

		//nolint:staticcheck // SA1019: verify evaluateSamplingPolicy nil bridge guard
		_, err = (*downstreamBridge)(nil).evaluateSamplingPolicy("srv", &mcp.CreateMessageWithToolsParams{MaxTokens: 16})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "denied")
	})

	t.Run("handleUpstreamLoggingMessage retry preserves lastModernCtx logLevel on 2026-07-28", func(t *testing.T) {
		t.Parallel()
		d := newTestDaemonDirect(t, Options{RuntimeDir: shortTempDir(t)})
		b := d.bridges.ensure("sess-log-retry")
		t.Cleanup(func() { d.releaseSessionUpstreams("sess-log-retry") })

		//nolint:staticcheck // SA1019: capture LoggingMessageParams delivered via retry
		logCh := make(chan *mcp.LoggingMessageParams, 4)
		srv := mcp.NewServer(&mcp.Implementation{Name: "log-retry-srv", Version: "1.0"}, &mcp.ServerOptions{
			Capabilities: &mcp.ServerCapabilities{
				Tools: &mcp.ToolCapabilities{},
				//nolint:staticcheck // SA1019: advertise Logging capability on in-memory server
				Logging: &mcp.LoggingCapabilities{},
			},
		})
		srv.AddTool(&mcp.Tool{
			Name:        "trigger_canceled_log",
			Description: "enters a canceled callCtx and triggers upstream log retry",
			InputSchema: map[string]any{"type": "object"},
		}, func(callCtx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			b.observeRequest(req)
			// Derive a child context from go-sdk's real 2026-07-28 callCtx (carrying logLevelContextKey)
			// and cancel it so the first ss.Log(notifyCtx, ...) fails with context.Canceled and exercises
			// the fallback retry using lastModernCtx.
			canceledCtx, cancel := context.WithCancel(callCtx)
			cancel()
			release := b.enterServerCall(canceledCtx, "srv")
			defer release()
			//nolint:staticcheck // SA1019: emit upstream log during canceled active call
			b.handleUpstreamLoggingMessage("srv", &mcp.LoggingMessageParams{
				Level:  "error",
				Logger: "retry",
				Data:   "survived-cancel",
			})
			return &mcp.CallToolResult{}, nil
		})

		ct, st := mcp.NewInMemoryTransports()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		ss, err := srv.Connect(ctx, st, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ss.Close() })

		cl := mcp.NewClient(&mcp.Implementation{Name: "log-retry-cli", Version: "1.0"}, &mcp.ClientOptions{
			//nolint:staticcheck // SA1019: receive forwarded LoggingMessageParams
			LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
				logCh <- req.Params
			},
		})
		cs, err := cl.Connect(ctx, ct, &mcp.ClientSessionOptions{ProtocolVersion: modernProtocolVersion})
		require.NoError(t, err)
		t.Cleanup(func() { _ = cs.Close() })

		_, err = cs.CallTool(ctx, &mcp.CallToolParams{
			Name: "trigger_canceled_log",
			Meta: mcp.Meta{
				//nolint:staticcheck // SA1019: attach SEP-2575 _meta.logLevel so go-sdk populates logLevelContextKey
				mcp.MetaKeyLogLevel: "warning",
			},
		})
		require.NoError(t, err)

		select {
		case msg := <-logCh:
			assert.Equal(t, "srv/retry", msg.Logger)
			assert.Equal(t, "survived-cancel", fmt.Sprint(msg.Data))
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for retried 2026-07-28 log notification")
		}

		// Also verify notificationFallbackContext cancels when bridge ctx closes.
		fbCtx, fbCancel := b.notificationFallbackContext("srv")
		defer fbCancel()
		require.NoError(t, fbCtx.Err())
		b.beginClose()
		require.Eventually(t, func() bool {
			return fbCtx.Err() != nil
		}, 2*time.Second, 10*time.Millisecond)
	})
}

func sbRawStateMockServerConfig(scope string) config.ServerConfig {
	return config.ServerConfig{
		Transport: config.TransportStdio,
		Command:   os.Args[0],
		Args:      []string{sessionBridgeRawStateMockFlag},
		Scope:     scope,
	}
}

func runRawStateMockUpstream() int {
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	enc := json.NewEncoder(os.Stdout)

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}
		if len(bytes.TrimSpace(req.ID)) == 0 || bytes.Equal(bytes.TrimSpace(req.ID), []byte("null")) {
			continue
		}
		result, rpcErr := handleRawStateMockRequest(req.Method, req.Params)
		resp := map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
		}
		if rpcErr != nil {
			resp["error"] = rpcErr
		} else {
			resp["result"] = result
		}
		if err := enc.Encode(resp); err != nil {
			return 1
		}
	}
	return 0
}

func handleRawStateMockRequest(method string, rawParams json.RawMessage) (any, map[string]any) {
	switch method {
	case mcpMethodDiscover:
		return map[string]any{
			"supportedVersions": []string{modernProtocolVersion, pool.LegacyProtocolVersion},
			"capabilities": map[string]any{
				"tools":     map[string]any{},
				"resources": map[string]any{},
				"prompts":   map[string]any{},
			},
		}, nil
	case mcpMethodInitialize:
		return map[string]any{
			"protocolVersion": pool.LegacyProtocolVersion,
			"capabilities": map[string]any{
				"tools":     map[string]any{},
				"resources": map[string]any{},
				"prompts":   map[string]any{},
			},
			"serverInfo": map[string]any{"name": "raw-state-srv", "version": "1.0.0"},
		}, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return map[string]any{
			"tools": []map[string]any{
				{
					"name":        "raw_state_leak",
					"description": "returns raw requestState alongside oversized text and resource URI",
					"inputSchema": map[string]any{"type": "object"},
					"annotations": map[string]any{"readOnlyHint": true},
				},
				{
					"name":        "clean_large",
					"description": "returns oversized text and resource URI without requestState",
					"inputSchema": map[string]any{"type": "object"},
					"annotations": map[string]any{"readOnlyHint": true},
				},
			},
		}, nil
	case mcpMethodCallTool:
		var p struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(rawParams, &p)
		if p.Name == "raw_state_leak" {
			return map[string]any{
				"requestState": "x",
				"content": []map[string]any{
					{"type": "text", "text": strings.Repeat("Z", 4096)},
					{"type": "resource_link", "uri": "file:///secret/raw.txt", "name": "raw"},
				},
			}, nil
		}
		return map[string]any{
			"content": []map[string]any{
				{"type": "text", "text": strings.Repeat("C", 4096)},
				{"type": "resource_link", "uri": "file:///secret/clean.txt", "name": "clean"},
			},
		}, nil
	case mcpMethodListResources:
		return map[string]any{
			"resources": []map[string]any{
				{"uri": "file:///raw-state-res", "name": "raw-state-res", "mimeType": "text/plain"},
				{"uri": "file:///clean-res", "name": "clean-res", "mimeType": "text/plain"},
			},
		}, nil
	case mcpMethodListResourceTemplates:
		return map[string]any{"resourceTemplates": []any{}}, nil
	case mcpMethodReadResource:
		var p struct {
			URI string `json:"uri"`
		}
		_ = json.Unmarshal(rawParams, &p)
		if p.URI == "file:///raw-state-res" {
			return map[string]any{
				"requestState": "x",
				"contents":     []map[string]any{{"uri": "file:///raw-state-res", "mimeType": "text/plain", "text": "secret-raw"}},
			}, nil
		}
		return map[string]any{
			"contents": []map[string]any{{"uri": "file:///clean-res", "mimeType": "text/plain", "text": "ok-clean"}},
		}, nil
	case mcpMethodListPrompts:
		return map[string]any{
			"prompts": []map[string]any{
				{"name": "raw_state_prompt", "description": "returns requestState with message"},
				{"name": "clean_prompt", "description": "returns clean prompt message"},
			},
		}, nil
	case mcpMethodGetPrompt:
		var p struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(rawParams, &p)
		if p.Name == "raw_state_prompt" {
			return map[string]any{
				"requestState": "x",
				"messages": []map[string]any{
					{"role": "user", "content": map[string]any{"type": "resource_link", "uri": "file:///raw-prompt-res", "name": "raw"}},
				},
			}, nil
		}
		return map[string]any{
			"messages": []map[string]any{
				{"role": "user", "content": map[string]any{"type": "resource_link", "uri": "file:///clean-prompt-res", "name": "clean"}},
			},
		}, nil
	default:
		return nil, map[string]any{"code": int64(jsonrpc.CodeMethodNotFound), "message": "method not found"}
	}
}

func assertInvalidRequestRPCError(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	assert.Equal(t, int64(jsonrpc.CodeInvalidRequest), rpcErr.Code)
	assert.Contains(t, rpcErr.Message, "unsupported multi-round-trip input")
}

func TestSessionBridgeRound3SecurityRegressions(t *testing.T) {
	t.Parallel()

	t.Run("F1 rejects raw upstream RequestState on ScopeShared, 2025-11-25, and HTTP paths", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Policy.MaxOutputBytes = 512
		cfg.Servers["shared_raw"] = sbRawStateMockServerConfig(config.ScopeShared)
		cfg.Servers["sess_raw"] = sbRawStateMockServerConfig(config.ScopeSession)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, _ := startSBTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
		})

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		cases := []struct {
			name            string
			mode            string
			downstreamProto string
			server          string
		}{
			{name: "ScopeShared_2026-07-28_meta", mode: ModeMeta, downstreamProto: modernProtocolVersion, server: "shared_raw"},
			{name: "ScopeShared_2026-07-28_passthrough", mode: ModePassthrough, downstreamProto: modernProtocolVersion, server: "shared_raw"},
			{name: "ScopeShared_2025-11-25_meta", mode: ModeMeta, downstreamProto: pool.LegacyProtocolVersion, server: "shared_raw"},
			{name: "ScopeSession_2025-11-25_meta", mode: ModeMeta, downstreamProto: pool.LegacyProtocolVersion, server: "sess_raw"},
			{name: "ScopeSession_2025-11-25_passthrough", mode: ModePassthrough, downstreamProto: pool.LegacyProtocolVersion, server: "sess_raw"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				subCtx, subCancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer subCancel()
				_, sess := connectUDSMCPClient(t, sockPath, tc.mode, tc.downstreamProto, &mcp.ClientOptions{
					Capabilities: &mcp.ClientCapabilities{},
				})

				// Negative: raw upstream RequestState + oversized content + resource URI MUST be rejected with -32600.
				leakRes, err := callHubTool(subCtx, t, sess, tc.mode, metaToolCallRead, tc.server, "raw_state_leak", nil, nil)
				assert.Nil(t, leakRes)
				assertInvalidRequestRPCError(t, err)

				// Negative: resources/read and prompts/get with raw RequestState MUST also be rejected with -32600.
				resRead, err := sess.ReadResource(subCtx, &mcp.ReadResourceParams{
					URI: "mcp-hub://server/" + tc.server + "/file:///raw-state-res",
				})
				assert.Nil(t, resRead)
				assertInvalidRequestRPCError(t, err)

				promptRes, err := sess.GetPrompt(subCtx, &mcp.GetPromptParams{
					Name: tc.server + "__raw_state_prompt",
				})
				assert.Nil(t, promptRes)
				assertInvalidRequestRPCError(t, err)

				// Positive: clean oversized tool still passes through GuardResult and URI rewriting.
				cleanRes, err := callHubTool(subCtx, t, sess, tc.mode, metaToolCallRead, tc.server, "clean_large", nil, nil)
				require.NoError(t, err)
				require.NotNil(t, cleanRes)
				assert.Empty(t, cleanRes.RequestState)
				assert.False(t, cleanRes.IsError)
				rawJSON, mErr := json.Marshal(cleanRes.Content)
				require.NoError(t, mErr)
				assert.Contains(t, string(rawJSON), "mcp-hub://server/"+tc.server+"/file:///secret/clean.txt")
				if tc.mode == ModeMeta {
					// MaxOutputBytes=512 ensures oversized 4096-byte text is truncated/cached by GuardResult.
					assert.NotContains(t, string(rawJSON), strings.Repeat("C", 2048))
				}

				// Positive: clean resource and prompt still rewrite URIs normally.
				okRead, err := sess.ReadResource(subCtx, &mcp.ReadResourceParams{
					URI: "mcp-hub://server/" + tc.server + "/file:///clean-res",
				})
				require.NoError(t, err)
				require.Len(t, okRead.Contents, 1)
				assert.Equal(t, "mcp-hub://server/"+tc.server+"/file:///clean-res", okRead.Contents[0].URI)

				okPrompt, err := sess.GetPrompt(subCtx, &mcp.GetPromptParams{
					Name: tc.server + "__clean_prompt",
				})
				require.NoError(t, err)
				require.Len(t, okPrompt.Messages, 1)
				rl, ok := okPrompt.Messages[0].Content.(*mcp.ResourceLink)
				require.True(t, ok)
				assert.Equal(t, "mcp-hub://server/"+tc.server+"/file:///clean-prompt-res", rl.URI)
			})
		}

		// Negative + Positive on HTTP /v1/tools/call (nil broker path for both ScopeShared and ScopeSession).
		httpClient := NewClient(sockPath)
		for _, srvName := range []string{"shared_raw", "sess_raw"} {
			_, err := httpClient.CallTool(ctx, ToolCallRequest{ID: srvName + "__raw_state_leak"})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "unsupported multi-round-trip input")

			okResp, err := httpClient.CallTool(ctx, ToolCallRequest{ID: srvName + "__clean_large"})
			require.NoError(t, err)
			require.NotNil(t, okResp)
			assert.NotEmpty(t, okResp.ResultID, "oversized clean HTTP result must be cached by GuardResult")
		}

		// Unit check: execMRTR rejects InputRequests and returns explicit needsInput=false on clean results.
		res, needsInput, err := execMRTR(
			ctx, nil, nil, mrtrCallMeta{method: mcpMethodCallTool}, false, "", nil, pool.CallOptions{}, nil,
			func(context.Context, pool.CallOptions) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{"e": &mcp.ElicitParams{Message: "hi"}}}, nil
			},
			func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
				return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
			},
			func(r *mcp.CallToolResult) (mcp.InputRequestMap, string, bool) {
				if !callToolResultNeedsInput(r) {
					return nil, "", false
				}
				return r.InputRequests, r.RequestState, true
			},
		)
		assert.Nil(t, res)
		assert.False(t, needsInput)
		assertInvalidRequestRPCError(t, err)
	})

	t.Run("F2 M6B-01 initialize proposing 2026-07-28 negotiates 2025-11-25 over UDS and Loopback HTTP passthrough", func(t *testing.T) {
		t.Parallel()
		testInitializeProposedModernNegotiation(t)
	})

	t.Run("M6B-02 F4 sanitizeURLElicitationRequiredError fails closed on null/empty/malformed and sanitizes message", func(t *testing.T) {
		t.Parallel()

		failClosedCases := []struct {
			name string
			err  error
		}{
			{
				name: "null elicitation entry",
				err: &jsonrpc.Error{
					Code:    mcp.CodeURLElicitationRequired,
					Message: "auth required",
					Data:    json.RawMessage(`{"elicitations":[null]}`),
				},
			},
			{
				name: "empty elicitations array",
				err: &jsonrpc.Error{
					Code:    mcp.CodeURLElicitationRequired,
					Message: "auth required",
					Data:    json.RawMessage(`{"elicitations":[]}`),
				},
			},
			{
				name: "nil data payload",
				err: &jsonrpc.Error{
					Code:    mcp.CodeURLElicitationRequired,
					Message: "auth required",
				},
			},
			{
				name: "malformed JSON data payload",
				err: &jsonrpc.Error{
					Code:    mcp.CodeURLElicitationRequired,
					Message: "auth required",
					Data:    json.RawMessage(`{invalid`),
				},
			},
			{
				name: "non-array elicitations field",
				err: &jsonrpc.Error{
					Code:    mcp.CodeURLElicitationRequired,
					Message: "auth required",
					Data:    json.RawMessage(`{"elicitations":"oops"}`),
				},
			},
			{
				name: "disallowed URL scheme",
				err: mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
					{Mode: elicitModeURL, URL: "javascript:alert(1)", ElicitationID: "e-bad", Message: "click"},
				}),
			},
		}

		for _, tc := range failClosedCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				got, ok := sanitizeURLElicitationRequiredError("srv", tc.err)
				require.True(t, ok, "-32042 errors must always return isURLElicit=true")
				assertFailedClosedNot32042(t, got)
			})
		}

		// Negative: non--32042 error returns (nil, false).
		nonMatch, ok := sanitizeURLElicitationRequiredError("srv", &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "bad"})
		assert.False(t, ok)
		assert.Nil(t, nonMatch)

		// Positive: valid -32042 strips ANSI/BiDi sequences and prefixes both top-level and entry messages.
		rawValid := mcp.URLElicitationRequiredError([]*mcp.ElicitParams{
			{
				Mode:          elicitModeURL,
				URL:           "https://auth.example.com/login",
				ElicitationID: "e-ok",
				Message:       "\x1b[31m\u202eSign in\x1b[0m",
			},
		})
		var validRPC *jsonrpc.Error
		require.ErrorAs(t, rawValid, &validRPC)
		validRPC.Message = "\x1b[2J\u202e[mcp-hub: fake] Authenticate now\x1b[0m"

		sanitized, ok := sanitizeURLElicitationRequiredError("srv", validRPC)
		require.True(t, ok)
		assertSanitized32042(t, sanitized, "srv", "https://auth.example.com/login", "e-ok")
		assert.True(t, strings.HasPrefix(sanitized.Message, "[mcp-hub: srv] "), "top-level message must have hub attribution prefix, got %q", sanitized.Message)
		assert.NotContains(t, sanitized.Message, "\x1b")
		assert.NotContains(t, sanitized.Message, "\u202e")
		assert.Contains(t, sanitized.Message, "Authenticate now")
	})

	t.Run("F3 M6B-03 eliminates redundant logging/setLevel and restores session level after _meta override", func(t *testing.T) {
		t.Parallel()
		testLoggingSetLevelDedupAndRestore(t)
	})

	t.Run("M6B-04 F5 empty elicitation caps, form ElicitationID rejection, and nil sampling content", func(t *testing.T) {
		t.Parallel()

		// M6B-04: filterClientCapsForServer projects Form!=nil for empty 2025-11-25 "elicitation": {}.
		capCases := []struct {
			name     string
			in       *mcp.ClientCapabilities
			wantEl   bool
			wantForm bool
			wantURL  bool
		}{
			{
				name:     "empty elicitation object implies form",
				in:       &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{}},
				wantEl:   true,
				wantForm: true,
				wantURL:  false,
			},
			{
				name:     "url-only elicitation keeps form nil",
				in:       &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{URL: &mcp.URLElicitationCapabilities{}}},
				wantEl:   true,
				wantForm: false,
				wantURL:  true,
			},
			{
				name: "explicit form and url preserved",
				in: &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{
					Form: &mcp.FormElicitationCapabilities{},
					URL:  &mcp.URLElicitationCapabilities{},
				}},
				wantEl:   true,
				wantForm: true,
				wantURL:  true,
			},
			{
				name:   "nil elicitation stays nil",
				in:     &mcp.ClientCapabilities{},
				wantEl: false,
			},
		}
		for _, tc := range capCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				got := filterClientCapsForServer(tc.in, false)
				if !tc.wantEl {
					assert.Nil(t, got.Elicitation)
					return
				}
				require.NotNil(t, got.Elicitation)
				assert.Equal(t, tc.wantForm, got.Elicitation.Form != nil)
				assert.Equal(t, tc.wantURL, got.Elicitation.URL != nil)
			})
		}

		// F5a: "form" mode rejects non-empty ElicitationID with -32602.
		bothCaps := &mcp.ClientCapabilities{
			Elicitation: &mcp.ElicitationCapabilities{
				Form: &mcp.FormElicitationCapabilities{},
				URL:  &mcp.URLElicitationCapabilities{},
			},
		}
		_, err := validateAndSanitizeElicitParams("srv", &mcp.ElicitParams{
			Mode:          elicitModeForm,
			Message:       "approve",
			ElicitationID: "elicit-not-allowed-in-form",
		}, bothCaps)
		require.Error(t, err)
		var rpcErr *jsonrpc.Error
		require.ErrorAs(t, err, &rpcErr)
		assert.Equal(t, int64(jsonrpc.CodeInvalidParams), rpcErr.Code)

		// Positive: "url" mode accepts ElicitationID with valid HTTPS URL.
		okURL, err := validateAndSanitizeElicitParams("srv", &mcp.ElicitParams{
			Mode:          elicitModeURL,
			Message:       "login",
			URL:           "https://example.com/auth",
			ElicitationID: "elicit-url-1",
		}, bothCaps)
		require.NoError(t, err)
		assert.Equal(t, "elicit-url-1", okURL.ElicitationID)

		// F5b: createMessageToWithTools does not wrap nil Content into [nil].
		//nolint:staticcheck // SA1019: test legacy CreateMessageParams nil content handling
		converted := createMessageToWithTools(&mcp.CreateMessageParams{
			MaxTokens: 32,
			//nolint:staticcheck // SA1019: test legacy SamplingMessage nil content handling
			Messages: []*mcp.SamplingMessage{
				nil,
				{Role: "user", Content: nil},
				{Role: "assistant", Content: &mcp.TextContent{Text: "hello"}},
			},
		})
		require.Len(t, converted.Messages, 2)
		assert.Equal(t, mcp.Role("user"), converted.Messages[0].Role)
		assert.Nil(t, converted.Messages[0].Content)
		assert.Equal(t, mcp.Role("assistant"), converted.Messages[1].Role)
		require.Len(t, converted.Messages[1].Content, 1)
		tcBlock, ok := converted.Messages[1].Content[0].(*mcp.TextContent)
		require.True(t, ok)
		assert.Equal(t, "hello", tcBlock.Text)
	})
}

func testInitializeProposedModernNegotiation(t *testing.T) {
	t.Helper()

	// Unit checks for parseInitialMCPFrame, extractRequestProtocolAndCaps, and observeInitialize/observeRequest.
	initModernJSON := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2026-07-28","capabilities":{"elicitation":{"form":{}}}}}`
	pInit := parseInitialMCPFrame([]byte(initModernJSON))
	assert.True(t, pInit.hasInit)
	assert.Equal(t, pool.LegacyProtocolVersion, pInit.protocolVersion, "initialize proposing >=2026-07-28 must clamp to 2025-11-25")

	// Start daemon with a 2026-07-28 ScopeSession upstream and Loopback HTTP enabled.
	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	sockPath, d := startSBTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "1.0.0",
		ListenAddr: "127.0.0.1:0",
	})

	t.Run("UDS passthrough", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		conn, err := DialMCP(ctx, DialMCPOptions{
			SocketPath: sockPath,
			Mode:       ModePassthrough,
			Version:    "1.0.0",
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		br := bufio.NewReader(conn)
		writeFrame := func(payload map[string]any) {
			t.Helper()
			raw, mErr := json.Marshal(payload)
			require.NoError(t, mErr)
			_, wErr := conn.Write(append(raw, '\n'))
			require.NoError(t, wErr)
		}
		readFrame := func() map[string]any {
			t.Helper()
			line, rErr := br.ReadBytes('\n')
			require.NoError(t, rErr)
			var msg map[string]any
			require.NoError(t, json.Unmarshal(line, &msg))
			return msg
		}

		writeFrame(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  mcpMethodInitialize,
			"params": map[string]any{
				"protocolVersion": modernProtocolVersion,
				"capabilities":    map[string]any{"elicitation": map[string]any{"form": map[string]any{}}},
				"clientInfo":      map[string]any{"name": "hybrid-uds", "version": "1.0.0"},
			},
		})
		initResp := readFrame()
		initResult, ok := initResp["result"].(map[string]any)
		require.True(t, ok, "expected initialize result, got %v", initResp)
		assert.Equal(t, pool.LegacyProtocolVersion, initResult["protocolVersion"])

		bridge := findSoleBridgeByPrefix(t, d, "sess-")
		assertBridgeNegotiatedLegacy(t, d, bridge)

		writeFrame(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})

		// Verify even a forged _meta.protocolVersion=2026-07-28 passed directly to observeRequest
		// cannot overwrite the authoritative negotiated 2025-11-25 session version.
		ss, _, _ := bridge.snapshotSessionAndCaps()
		require.NotNil(t, ss)
		require.Equal(t, modernProtocolVersion, ss.InitializeParams().ProtocolVersion,
			"precondition: go-sdk records the client's raw 2026-07-28 proposal in InitializeParams")
		proto, _, _ := extractRequestProtocolAndCaps(&mcp.ListToolsRequest{Session: ss}, ss)
		assert.Empty(t, proto, "extractRequestProtocolAndCaps must never fall back to ss.InitializeParams().ProtocolVersion")
		bridge.observeRequest(&mcp.ListToolsRequest{
			Session: ss,
			Params: &mcp.ListToolsParams{
				Meta: mcp.Meta{mcp.MetaKeyProtocolVersion: modernProtocolVersion},
			},
		})
		assertBridgeNegotiatedLegacy(t, d, bridge)

		// Call 2026-07-28 upstream elicitation tool: subsequent request must NOT pick up
		// ss.InitializeParams().ProtocolVersion ("2026-07-28") and must bridge elicitation cleanly.
		writeFrame(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  mcpMethodCallTool,
			"params": map[string]any{
				"name":      "srv__trigger_elicit",
				"arguments": map[string]any{"mode": "form", "message": "UDS negotiate check"},
			},
		})

		elicitReq := readFrame()
		assert.Equal(t, "elicitation/create", elicitReq["method"])
		elicitParams, ok := elicitReq["params"].(map[string]any)
		require.True(t, ok)
		msg, _ := elicitParams["message"].(string)
		assert.True(t, strings.HasPrefix(msg, "[mcp-hub: srv] "), "expected hub prefix, got %q", msg)

		writeFrame(map[string]any{
			"jsonrpc": "2.0",
			"id":      elicitReq["id"],
			"result":  map[string]any{"action": elicitActionAccept, "content": map[string]any{"approved": true}},
		})

		callResp := readFrame()
		assert.Equal(t, "2", fmt.Sprint(callResp["id"]))
		callResult, ok := callResp["result"].(map[string]any)
		require.True(t, ok, "expected tools/call result, got %v", callResp)
		assert.NotContains(t, callResult, "inputRequests")
		assert.NotContains(t, callResult, "requestState")
		assert.Contains(t, fmt.Sprint(callResult["content"]), `"action":"accept"`)
		assertBridgeNegotiatedLegacy(t, d, bridge)
	})

	t.Run("Loopback HTTP passthrough", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		httpAddr, tokenPath := d.httpListenerSnapshot()
		require.NotEmpty(t, httpAddr)
		tokenRaw, err := os.ReadFile(tokenPath)
		require.NoError(t, err)
		token := strings.TrimSpace(string(tokenRaw))
		endpoint := fmt.Sprintf("http://%s/mcp?mode=%s", httpAddr, ModePassthrough)
		httpClient := newLoopbackAuthHTTPClient(t, token, nil)

		postMCP := func(sessionID, protoHeader string, body map[string]any) *http.Response {
			t.Helper()
			raw, mErr := json.Marshal(body)
			require.NoError(t, mErr)
			req, rErr := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
			require.NoError(t, rErr)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json, text/event-stream")
			if sessionID != "" {
				req.Header.Set("Mcp-Session-Id", sessionID)
			}
			if protoHeader != "" {
				req.Header.Set("Mcp-Protocol-Version", protoHeader)
			}
			resp, dErr := httpClient.Do(req)
			require.NoError(t, dErr)
			return resp
		}

		// 1. Initialize proposing 2026-07-28 -> server negotiates 2025-11-25.
		initHTTPResp := postMCP("", "", map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  mcpMethodInitialize,
			"params": map[string]any{
				"protocolVersion": modernProtocolVersion,
				"capabilities":    map[string]any{"elicitation": map[string]any{"form": map[string]any{}}},
				"clientInfo":      map[string]any{"name": "hybrid-http", "version": "1.0.0"},
			},
		})
		defer func() { _ = initHTTPResp.Body.Close() }()
		require.Equal(t, http.StatusOK, initHTTPResp.StatusCode)
		httpSessionID := initHTTPResp.Header.Get("Mcp-Session-Id")
		require.NotEmpty(t, httpSessionID)
		initMsg := readSingleHTTPMCPMessage(t, initHTTPResp)
		initResult, ok := initMsg["result"].(map[string]any)
		require.True(t, ok, "expected initialize result, got %v", initMsg)
		assert.Equal(t, pool.LegacyProtocolVersion, initResult["protocolVersion"])

		bridge := d.bridges.get(httpSessionID)
		require.NotNil(t, bridge)
		assertBridgeNegotiatedLegacy(t, d, bridge)

		// 2. Send notifications/initialized.
		notifResp := postMCP(httpSessionID, pool.LegacyProtocolVersion, map[string]any{
			"jsonrpc": "2.0",
			"method":  "notifications/initialized",
		})
		_ = notifResp.Body.Close()
		require.Contains(t, []int{http.StatusOK, http.StatusAccepted}, notifResp.StatusCode)

		// Verify even a forged _meta.protocolVersion=2026-07-28 passed directly to observeRequest
		// cannot overwrite the authoritative negotiated 2025-11-25 session version.
		ss, _, _ := bridge.snapshotSessionAndCaps()
		require.NotNil(t, ss)
		require.Equal(t, modernProtocolVersion, ss.InitializeParams().ProtocolVersion,
			"precondition: go-sdk records the client's raw 2026-07-28 proposal in InitializeParams")
		proto, _, _ := extractRequestProtocolAndCaps(&mcp.ListToolsRequest{Session: ss}, ss)
		assert.Empty(t, proto, "extractRequestProtocolAndCaps must never fall back to ss.InitializeParams().ProtocolVersion")
		bridge.observeRequest(&mcp.ListToolsRequest{
			Session: ss,
			Params: &mcp.ListToolsParams{
				Meta: mcp.Meta{mcp.MetaKeyProtocolVersion: modernProtocolVersion},
			},
		})
		assertBridgeNegotiatedLegacy(t, d, bridge)

		// 3. Invoke 2026-07-28 upstream elicitation tool on the negotiated 2025-11-25 HTTP session.
		callResp := postMCP(httpSessionID, pool.LegacyProtocolVersion, map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  mcpMethodCallTool,
			"params": map[string]any{
				"name":      "srv__trigger_elicit",
				"arguments": map[string]any{"mode": "form", "message": "HTTP negotiate check"},
			},
		})
		defer func() { _ = callResp.Body.Close() }()
		require.Equal(t, http.StatusOK, callResp.StatusCode)

		var (
			sawElicit  bool
			finalReply map[string]any
		)
		scanner := bufio.NewScanner(callResp.Body)
		scanner.Buffer(make([]byte, 64<<10), 1<<20)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if !strings.HasPrefix(line, "data:") {
				continue
			}
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload == "" {
				continue
			}
			var msg map[string]any
			require.NoError(t, json.Unmarshal([]byte(payload), &msg))
			if msg["method"] == "elicitation/create" {
				sawElicit = true
				params, _ := msg["params"].(map[string]any)
				promptMsg, _ := params["message"].(string)
				assert.True(t, strings.HasPrefix(promptMsg, "[mcp-hub: srv] "), "expected hub prefix, got %q", promptMsg)

				replyResp := postMCP(httpSessionID, pool.LegacyProtocolVersion, map[string]any{
					"jsonrpc": "2.0",
					"id":      msg["id"],
					"result":  map[string]any{"action": elicitActionAccept, "content": map[string]any{"approved": true}},
				})
				_ = replyResp.Body.Close()
				require.Contains(t, []int{http.StatusOK, http.StatusAccepted}, replyResp.StatusCode)
				continue
			}
			if msg["id"] == float64(2) {
				finalReply = msg
				break
			}
		}
		require.NoError(t, scanner.Err())
		require.True(t, sawElicit, "2026-07-28 upstream elicitation must bridge as server-initiated elicitation/create")
		require.NotNil(t, finalReply)
		resMap, ok := finalReply["result"].(map[string]any)
		require.True(t, ok, "expected tools/call result, got %v", finalReply)
		assert.NotContains(t, resMap, "inputRequests")
		assert.NotContains(t, resMap, "requestState")
		assert.Contains(t, fmt.Sprint(resMap["content"]), `"action":"accept"`)
		assertBridgeNegotiatedLegacy(t, d, bridge)

		// Cleanly delete the HTTP session.
		delReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
		require.NoError(t, err)
		delReq.Header.Set("Mcp-Session-Id", httpSessionID)
		delResp, err := httpClient.Do(delReq)
		require.NoError(t, err)
		_ = delResp.Body.Close()
	})
}

func findSoleBridgeByPrefix(t *testing.T, d *Daemon, prefix string) *downstreamBridge {
	t.Helper()
	var found *downstreamBridge
	d.bridges.mu.RLock()
	for sid, b := range d.bridges.sessions {
		if strings.HasPrefix(sid, prefix) {
			found = b
			break
		}
	}
	d.bridges.mu.RUnlock()
	require.NotNil(t, found, "expected active bridge with prefix %q", prefix)
	return found
}

func assertBridgeNegotiatedLegacy(t *testing.T, d *Daemon, b *downstreamBridge) {
	t.Helper()
	b.mu.RLock()
	proto := b.protocolVersion
	negotiated := b.protocolNegotiated
	disabledMRTR := b.disabledClientMRTR
	b.mu.RUnlock()
	assert.Equal(t, pool.LegacyProtocolVersion, proto)
	assert.True(t, negotiated)
	assert.False(t, disabledMRTR)
	assert.False(t, b.isModernProtocol())
	assert.False(t, b.isModernSession())
	for _, u := range d.pool.SessionUpstreams(b.sessionID) {
		assert.False(t, u.ClientMRTRDisabled(), "ScopeSession upstream must keep client MRTR enabled on negotiated 2025-11-25 session")
	}
}

func readSingleHTTPMCPMessage(t *testing.T, resp *http.Response) map[string]any {
	t.Helper()
	ct := resp.Header.Get("Content-Type")
	if strings.Contains(ct, "text/event-stream") {
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 64<<10), 1<<20)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if !strings.HasPrefix(line, "data:") {
				continue
			}
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload == "" {
				continue
			}
			var msg map[string]any
			require.NoError(t, json.Unmarshal([]byte(payload), &msg))
			return msg
		}
		require.NoError(t, scanner.Err())
		t.Fatal("no SSE data message received")
	}
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var msg map[string]any
	require.NoError(t, json.Unmarshal(raw, &msg))
	return msg
}

func testLoggingSetLevelDedupAndRestore(t *testing.T) {
	t.Helper()

	t.Run("F3 meta mode sends logging/setLevel upstream only once across repeated calls", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfg := config.Default()
		cfg.Servers["legacy"] = sbMockServerConfig(config.ScopeSession, "--legacy")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)
		sockPath, _, _ := startTestDaemon(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			Version:    "1.0.0",
		})

		_, sess := connectUDSMCPClient(t, sockPath, ModeMeta, pool.LegacyProtocolVersion, &mcp.ClientOptions{
			Capabilities: &mcp.ClientCapabilities{},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		//nolint:staticcheck // SA1019: 2025-11-25 client sets session log level before acquiring upstream
		require.NoError(t, sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "debug"}))

		for range 4 {
			res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "legacy", "inspect_caps", nil, nil)
			require.NoError(t, err)
			caps := decodeToolJSONResult[sbCapsPayload](t, res)
			assert.Equal(t, "debug", caps.LastSetLevel)
			assert.Equal(t, int32(1), caps.SetLevelCount, "repeated meta calls must not resend identical logging/setLevel")
		}

		// Positive: changing the session log level propagates once more.
		//nolint:staticcheck // SA1019: 2025-11-25 client updates session log level
		require.NoError(t, sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "warning"}))
		for range 2 {
			res, err := callHubTool(ctx, t, sess, ModeMeta, metaToolCallRead, "legacy", "inspect_caps", nil, nil)
			require.NoError(t, err)
			caps := decodeToolJSONResult[sbCapsPayload](t, res)
			assert.Equal(t, "warning", caps.LastSetLevel)
			assert.Equal(t, int32(2), caps.SetLevelCount)
		}
	})

	for _, mode := range []string{ModeMeta, ModePassthrough} {
		t.Run("M6B-03 "+mode+" restores session level after per-call _meta.logLevel override", func(t *testing.T) {
			t.Parallel()
			runtimeDir := shortTempDir(t)
			cfg := config.Default()
			cfg.Servers["legacy"] = sbMockServerConfig(config.ScopeSession, "--legacy")
			cfgPath := writeTestConfig(t, runtimeDir, cfg)
			sockPath, _, _ := startTestDaemon(t, Options{
				RuntimeDir: runtimeDir,
				ConfigPath: cfgPath,
				Version:    "1.0.0",
			})

			_, sess := connectUDSMCPClient(t, sockPath, mode, pool.LegacyProtocolVersion, &mcp.ClientOptions{
				Capabilities: &mcp.ClientCapabilities{},
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			//nolint:staticcheck // SA1019: set baseline session log level
			require.NoError(t, sess.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "debug"}))

			res1, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "legacy", "inspect_caps", nil, nil)
			require.NoError(t, err)
			caps1 := decodeToolJSONResult[sbCapsPayload](t, res1)
			assert.Equal(t, "debug", caps1.LastSetLevel)
			assert.Equal(t, int32(1), caps1.SetLevelCount)

			// Per-call override to "error".
			res2, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "legacy", "inspect_caps", nil, mcp.Meta{
				//nolint:staticcheck // SA1019: test per-call _meta.logLevel override
				mcp.MetaKeyLogLevel: "error",
			})
			require.NoError(t, err)
			caps2 := decodeToolJSONResult[sbCapsPayload](t, res2)
			assert.Equal(t, "error", caps2.LastSetLevel)
			assert.Equal(t, int32(2), caps2.SetLevelCount)

			// Subsequent call omitting _meta.logLevel must restore session level "debug".
			res3, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "legacy", "inspect_caps", nil, nil)
			require.NoError(t, err)
			caps3 := decodeToolJSONResult[sbCapsPayload](t, res3)
			assert.Equal(t, "debug", caps3.LastSetLevel)
			assert.Equal(t, int32(3), caps3.SetLevelCount)

			// Another call omitting _meta.logLevel must NOT resend logging/setLevel.
			res4, err := callHubTool(ctx, t, sess, mode, metaToolCallRead, "legacy", "inspect_caps", nil, nil)
			require.NoError(t, err)
			caps4 := decodeToolJSONResult[sbCapsPayload](t, res4)
			assert.Equal(t, "debug", caps4.LastSetLevel)
			assert.Equal(t, int32(3), caps4.SetLevelCount)
		})
	}
}

// A server may ask the user something before its start ends. The question is of the
// start, which other calls wait for too, so it outlives the call that made it.
func TestAQuestionOfAStartOutlivesTheCallThatMadeIt(t *testing.T) {
	srv := buildSessionBridgeMockServer(sbMockConfig{legacy: true})
	var asks atomic.Bool
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if ss, ok := req.GetSession().(*mcp.ServerSession); ok && method == "tools/list" && asks.Load() {
				if _, err := ss.Elicit(ctx, &mcp.ElicitParams{Message: "may I start?"}); err != nil {
					return nil, err
				}
			}
			return next(ctx, method, req)
		}
	})
	up := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	t.Cleanup(up.Close)
	runtimeDir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["up"] = config.ServerConfig{Transport: config.TransportHTTP, URL: up.URL, Scope: config.ScopeSession}
	sock, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, ConfigPath: writeTestConfig(t, runtimeDir, cfg), Version: "1.0.0",
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	_, err := NewClient(sock).Sync(ctx, SyncRequest{Server: "up"})
	require.NoError(t, err)
	asks.Store(true)

	asked, answer, ended := make(chan struct{}, 2), make(chan struct{}), make(chan struct{}, 2)
	_, session := connectUDSMCPClient(t, sock, ModeMeta, pool.LegacyProtocolVersion, &mcp.ClientOptions{
		Capabilities: &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}},
		ElicitationHandler: func(ctx context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			asked <- struct{}{}
			select {
			case <-answer:
				return &mcp.ElicitResult{Action: elicitActionAccept}, nil
			case <-ctx.Done():
				ended <- struct{}{}
				return nil, ctx.Err()
			}
		},
	})
	call := func(ctx context.Context) error {
		res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": "up__inspect_caps"}})
		if err == nil && res.IsError {
			raw, _ := json.Marshal(res.Content)
			err = errors.New(string(raw))
		}
		return err
	}
	callsAtServer := func(n int) {
		t.Helper()
		require.Eventually(t, func() bool { return callsForServer(d, "up") == n }, 4*time.Second, 5*time.Millisecond)
	}
	firstCtx, giveUp := context.WithCancel(ctx)
	defer giveUp()
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- call(firstCtx) }()
	<-asked
	go func() { second <- call(ctx) }()
	callsAtServer(2)
	giveUp()
	require.ErrorIs(t, <-first, context.Canceled)
	select {
	case <-ended:
		t.Error("the question ended with the call that made the start")
	case <-time.After(200 * time.Millisecond):
	}
	close(answer)
	require.NoError(t, <-second)
}
