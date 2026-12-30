package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/resultcache"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func runMetaMockUpstream(extra []string) int {
	var stateFile, callCounter, listCounter, startCounter, listStartedFile, listReleaseFile, pidFile, onlyOne string
	for i := 0; i < len(extra)-1; i++ {
		switch extra[i] {
		case "--state-file":
			stateFile = extra[i+1]
		case "--call-counter":
			callCounter = extra[i+1]
		case "--list-counter":
			listCounter = extra[i+1]
		case "--start-counter":
			startCounter = extra[i+1]
		case "--list-started-file":
			listStartedFile = extra[i+1]
		case "--list-release-file":
			listReleaseFile = extra[i+1]
		case "--pid-file":
			pidFile = extra[i+1]
		case "--only-one":
			onlyOne = extra[i+1]
		}
	}
	if pidFile != "" {
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600)
	}

	appendCounterLine(startCounter, "start")
	// A server that can run only once at a time, as one with a browser profile.
	if onlyOne != "" {
		if err := os.Mkdir(onlyOne, 0o700); err != nil {
			fmt.Fprintln(os.Stderr, "already running")
			return 1
		}
		defer func() { _ = os.Remove(onlyOne) }()
	}

	hasStateFlag := func(flag string) bool {
		if stateFile == "" {
			return false
		}
		data, err := os.ReadFile(stateFile)
		if err != nil {
			return false
		}
		for part := range strings.FieldsFuncSeq(string(data), func(r rune) bool {
			return r == ',' || r == '\n' || r == '\r' || r == ' '
		}) {
			if part == flag {
				return true
			}
		}
		return false
	}

	var schemaV2 atomic.Bool
	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-meta", Version: "1.0.0"}, nil)

	srv.AddTool(&mcp.Tool{
		Name:        "get_items",
		Description: "Fetch paginated items list for testing read tier and output guardrails.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"count":      map[string]any{"type": "integer"},
				"plain_size": map[string]any{"type": "integer"},
				"multimodal": map[string]any{"type": "boolean"},
				"is_error":   map[string]any{"type": "boolean"},
				"error_size": map[string]any{"type": "integer"},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: boolPtr(false),
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendCounterLine(callCounter, "get_items")
		var args struct {
			Count      int  `json:"count"`
			PlainSize  int  `json:"plain_size"`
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
		if args.PlainSize > 0 {
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{
					Text: "PLAIN:" + strings.Repeat("P", args.PlainSize),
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
			items[i] = item{ID: i + 1, Name: fmt.Sprintf("item-%d", i+1), Pad: "0123456789abcdef"}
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
	})

	srv.AddTool(&mcp.Tool{
		Name:        "create_record",
		Description: "Create a record with structured object/array and raw string fields.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"payload":                map[string]any{"type": "object"},
				"tags":                   map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"content":                map[string]any{"type": "string"},
				"meta":                   map[string]any{"type": []string{"string", "object"}},
				"trigger_invalid_params": map[string]any{"type": "boolean"},
			},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: boolPtr(false),
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendCounterLine(callCounter, "create_record")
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
		Name:        "delete_record",
		Description: "Permanently delete a record.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"target": map[string]any{"type": "string"},
			},
			"required": []string{"target"},
		},
		Annotations: &mcp.ToolAnnotations{
			ReadOnlyHint:    false,
			DestructiveHint: boolPtr(true),
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendCounterLine(callCounter, "delete_record")
		var args struct {
			Target string `json:"target"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "deleted:" + args.Target}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "unannotated_get",
		Description: "fetches record v1",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"id": map[string]any{"type": "string"},
			},
		},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendCounterLine(callCounter, "unannotated_get")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "unannotated-ok"}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "newly_added_tool",
		Description: "Dynamically exposed tool for testing single unknown-tool RefreshTools.",
		InputSchema: map[string]any{"type": "object"},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendCounterLine(callCounter, "newly_added_tool")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "dynamic-ok"}},
		}, nil
	})

	srv.AddTool(&mcp.Tool{
		Name:        "delete_unannotated",
		Description: "Unannotated destructive-verb tool for testing verb escalation.",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		appendCounterLine(callCounter, "delete_unannotated")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "deleted-unannotated"}},
		}, nil
	})

	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if err != nil || method != "tools/list" {
				return res, err
			}
			appendCounterLine(listCounter, "list")
			if listStartedFile != "" {
				_ = os.WriteFile(listStartedFile, []byte("started\n"), 0o600)
			}
			if listReleaseFile != "" {
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					if _, statErr := os.Stat(listReleaseFile); statErr == nil {
						break
					}
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-time.After(10 * time.Millisecond):
					}
				}
			}
			listRes, ok := res.(*mcp.ListToolsResult)
			if !ok {
				return res, nil
			}
			isV2 := hasStateFlag("v2")
			enableDynamic := hasStateFlag("enable_dynamic")
			enableDestructiveUnannotated := hasStateFlag("enable_destructive_unannotated")
			useSchemaV2 := schemaV2.Load() || hasStateFlag("schema_v2")

			filtered := make([]*mcp.Tool, 0, len(listRes.Tools))
			for _, t := range listRes.Tools {
				if t.Name == "newly_added_tool" && !enableDynamic {
					continue
				}
				if t.Name == "delete_unannotated" && !enableDestructiveUnannotated {
					continue
				}
				cp := *t
				if cp.Name == "unannotated_get" && isV2 {
					cp.Description = "fetches record v2 (rug-pull)"
				}
				if cp.Name == "create_record" && useSchemaV2 {
					cp.InputSchema = map[string]any{
						"type": "object",
						"properties": map[string]any{
							"v2_required": map[string]any{"type": "string"},
						},
						"required": []string{"v2_required"},
					}
				}
				filtered = append(filtered, &cp)
			}
			listRes.Tools = filtered
			return listRes, nil
		}
	})

	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		return 1
	}
	return 0
}

func appendCounterLine(path, line string) {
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

func countLines(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return 0
	}
	require.NoError(t, err)
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return 0
	}
	return len(strings.Split(trimmed, "\n"))
}

func dialMetaMCPClient(
	t *testing.T,
	dialOpts DialMCPOptions,
	clientOpts *mcp.ClientOptions,
	sessionOpts *mcp.ClientSessionOptions,
) *mcp.ClientSession {
	t.Helper()
	if dialOpts.Mode == "" {
		dialOpts.Mode = ModeMeta
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := DialMCP(ctx, dialOpts)
	require.NoError(t, err)

	client := mcp.NewClient(&mcp.Implementation{Name: "meta-test-client", Version: "1.0.0"}, clientOpts)
	transport := &mcp.IOTransport{
		Reader: io.NopCloser(conn),
		Writer: conn,
	}
	session, err := client.Connect(ctx, transport, sessionOpts)
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = session.Close()
	})
	return session
}

func extractResultText(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	require.NotNil(t, res)
	require.NotEmpty(t, res.Content)
	tc, ok := res.Content[0].(*mcp.TextContent)
	require.True(t, ok, "expected *mcp.TextContent, got %T", res.Content[0])
	return tc.Text
}

var resultIDPattern = regexp.MustCompile(`result_id="(res_[0-9a-f]+)"`)

func extractResultID(t *testing.T, text string) string {
	t.Helper()
	m := resultIDPattern.FindStringSubmatch(text)
	require.Len(t, m, 2, "expected result_id in text: %s", text)
	return m[1]
}

func TestMetaModeToolsManifestAndLazySync(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	startCounter := filepath.Join(runtimeDir, "unidx-starts.log")

	cfg := config.Default()
	cfg.Servers["indexed"] = mockUpstreamConfig(config.ScopeShared, "meta")
	cfg.Servers["unidx"] = mockUpstreamConfig(config.ScopeShared, "meta", "--start-counter", startCounter)
	cfg.Servers["unidx2"] = mockUpstreamConfig(config.ScopeShared, "meta")
	cfg.Servers["broken"] = mockUpstreamConfig(config.ScopeSession, "fail")
	opsSrv := mockUpstreamConfig(config.ScopeShared, "meta")
	opsSrv.Profiles = []string{"ops"}
	cfg.Servers["ops_srv"] = opsSrv
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	// Pre-populate catalog.json with indexed (ok) and broken (error), leaving unidx unindexed.
	preCat := catalog.NewCatalog()
	preCat.Servers["indexed"] = catalog.BuildServerEntry("indexed", cfg.Servers["indexed"], []*mcp.Tool{
		{
			Name:        "get_items",
			Description: "pre-indexed get_items",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
	}, time.Now().UTC(), nil)
	preCat.Servers["broken"] = catalog.ServerEntry{
		Name:             "broken",
		StaticConfigHash: catalog.StaticConfigHash(cfg.Servers["broken"]),
		SyncedAt:         time.Now().UTC(),
		LastError:        "startup failed",
	}
	require.NoError(t, catalog.Save(config.CatalogPath(cacheDir), preCat))

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "2.0.0",
	})

	var listChangedCount atomic.Int32
	sess := dialMetaMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModeMeta,
		Version:    "2.0.0",
	}, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) {
			listChangedCount.Add(1)
		},
	}, nil)

	// Verify InitializeResult capabilities & frozen manifest in Instructions.
	initRes := sess.InitializeResult()
	require.NotNil(t, initRes)
	require.NotNil(t, initRes.Capabilities)
	require.NotNil(t, initRes.Capabilities.Tools)
	assert.False(t, initRes.Capabilities.Tools.ListChanged, "meta-mode must hard-suppress tools/list_changed")
	assert.Contains(t, initRes.Instructions, "indexed[1]")
	assert.Contains(t, initRes.Instructions, "unidx[unindexed]")
	assert.Contains(t, initRes.Instructions, "unidx2[unindexed]")
	assert.Contains(t, initRes.Instructions, "broken[error]")
	assert.NotContains(t, initRes.Instructions, "ops_srv")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Verify exact 4 static meta-tools and exact ToolAnnotations.
	listRes, err := sess.ListTools(ctx, nil)
	require.NoError(t, err)
	require.Len(t, listRes.Tools, 4)

	byName := make(map[string]*mcp.Tool, 4)
	for _, tool := range listRes.Tools {
		byName[tool.Name] = tool
	}
	for _, name := range []string{metaToolDiscover, metaToolCallRead, metaToolCallWrite, metaToolCallDestructive} {
		require.Contains(t, byName, name)
	}

	discTool := byName[metaToolDiscover]
	assert.Contains(t, discTool.Description, "indexed[1]")
	assert.Contains(t, discTool.Description, "unidx[unindexed]")
	assert.Contains(t, discTool.Description, "broken[error]")
	require.NotNil(t, discTool.Annotations)
	assert.True(t, discTool.Annotations.ReadOnlyHint)
	assert.True(t, discTool.Annotations.IdempotentHint)
	require.NotNil(t, discTool.Annotations.DestructiveHint)
	assert.False(t, *discTool.Annotations.DestructiveHint)
	require.NotNil(t, discTool.Annotations.OpenWorldHint)
	assert.False(t, *discTool.Annotations.OpenWorldHint)

	readTool := byName[metaToolCallRead]
	require.NotNil(t, readTool.Annotations)
	assert.True(t, readTool.Annotations.ReadOnlyHint)
	require.NotNil(t, readTool.Annotations.DestructiveHint)
	assert.False(t, *readTool.Annotations.DestructiveHint)

	writeTool := byName[metaToolCallWrite]
	require.NotNil(t, writeTool.Annotations)
	assert.False(t, writeTool.Annotations.ReadOnlyHint)
	require.NotNil(t, writeTool.Annotations.DestructiveHint)
	assert.False(t, *writeTool.Annotations.DestructiveHint)

	destTool := byName[metaToolCallDestructive]
	require.NotNil(t, destTool.Annotations)
	assert.False(t, destTool.Annotations.ReadOnlyHint)
	require.NotNil(t, destTool.Annotations.DestructiveHint)
	assert.True(t, *destTool.Annotations.DestructiveHint)

	// discover_tools(server="*") lists active servers without lazily syncing unidx yet.
	starRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolDiscover,
		Arguments: map[string]any{"server": "*"},
	})
	require.NoError(t, err)
	assert.False(t, starRes.IsError)
	var starSearch catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractResultText(t, starRes)), &starSearch))
	require.Len(t, starSearch.Servers, 4)
	assert.Equal(t, 0, countLines(t, startCounter), "server=\"*\" listing must not spawn unindexed servers")

	// Multi-server lazy sync via global query populates BOTH unidx and unidx2 while
	// concurrent callers deduplicate unidx to a single cold sync and emit zero list_changed.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, callErr := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:      metaToolDiscover,
				Arguments: map[string]any{"query": "items"},
			})
			assert.NoError(t, callErr)
			if res != nil {
				assert.False(t, res.IsError)
				var sr catalog.SearchResponse
				if assert.NoError(t, json.Unmarshal([]byte(extractResultText(t, res)), &sr)) {
					assert.NotEmpty(t, sr.Matches)
				}
			}
		}()
	}
	wg.Wait()

	assert.Equal(t, 1, countLines(t, startCounter), "concurrent lazy sync must deduplicate to a single cold sync")
	assert.Equal(t, int32(0), listChangedCount.Load(), "lazy sync must never emit tools/list_changed")

	// Expand tool schema via ids[] using dotted shorthand.
	idRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolDiscover,
		Arguments: map[string]any{"ids": []string{"unidx.get_items", "ops_srv__get_items"}},
	})
	require.NoError(t, err)
	assert.False(t, idRes.IsError)
	var idSearch catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractResultText(t, idRes)), &idSearch))
	require.Len(t, idSearch.Tools, 1)
	assert.Equal(t, "unidx__get_items", idSearch.Tools[0].ID)
	assert.NotNil(t, idSearch.Tools[0].InputSchema)
	assert.Equal(t, []string{"ops_srv__get_items"}, idSearch.NotFound)
}

func TestMetaModeCallReadSlicingMultimodalAndValidation(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	callCounter := filepath.Join(runtimeDir, "calls.log")

	cfg := config.Default()
	cfg.Policy.MaxOutputBytes = 380
	cfg.Policy.MaxErrorBytes = 200
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta", "--call-counter", callCounter)
	opsSrv := mockUpstreamConfig(config.ScopeShared, "meta")
	opsSrv.Profiles = []string{"ops"}
	cfg.Servers["ops"] = opsSrv
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "2.0.0",
	})

	sess := dialMetaMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModeMeta,
		Version:    "2.0.0",
	}, nil, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Large JSON read overflows into ResultCache with Shape skeleton and result_id hint.
	bigRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"id":   "srv__get_items",
			"args": map[string]any{"count": 40},
		},
	})
	require.NoError(t, err)
	assert.False(t, bigRes.IsError)
	bigText := extractResultText(t, bigRes)
	assert.Contains(t, bigText, "Shape:")
	resultID := extractResultID(t, bigText)
	assert.Equal(t, 1, countLines(t, callCounter))

	// Slice via gojq select AND byte offset/max_bytes; upstream call count MUST remain 1!
	jqRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"result_id": resultID,
			"select":    ".items | length",
		},
	})
	require.NoError(t, err)
	assert.False(t, jqRes.IsError)
	var jqSlice resultcache.SliceResult
	require.NoError(t, json.Unmarshal([]byte(extractResultText(t, jqRes)), &jqSlice))
	assert.Equal(t, "40", jqSlice.Content)
	assert.False(t, jqSlice.Truncated)

	offRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"result_id": resultID,
			"offset":    10,
			"max_bytes": 64,
		},
	})
	require.NoError(t, err)
	assert.False(t, offRes.IsError)
	var offSlice resultcache.SliceResult
	require.NoError(t, json.Unmarshal([]byte(extractResultText(t, offRes)), &offSlice))
	assert.Equal(t, 10, offSlice.Offset)
	assert.True(t, offSlice.Truncated)
	assert.Equal(t, 74, offSlice.NextOffset)

	assert.Equal(t, 1, countLines(t, callCounter), "result_id slicing must never touch upstream")

	// Multimodal preservation: ImageContent survives alongside truncated TextContent.
	mmRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"id":   "srv__get_items",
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

	// Oversized IsError: true result is head+tail truncated to MaxErrorBytes.
	errRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallRead,
		Arguments: map[string]any{
			"id":   "srv__get_items",
			"args": map[string]any{"is_error": true, "error_size": 1000},
		},
	})
	require.NoError(t, err)
	assert.True(t, errRes.IsError)
	errTxt := extractResultText(t, errRes)
	assert.LessOrEqual(t, len(errTxt), 200)
	assert.Contains(t, errTxt, "ERR_HEAD:")
	assert.Contains(t, errTxt, ":ERR_TAIL")

	// Negative validation cases for call_read.
	negCases := []struct {
		name      string
		args      map[string]any
		wantMatch string
	}{
		{name: "both id and result_id rejected", args: map[string]any{"id": "srv__get_items", "result_id": resultID}, wantMatch: "not both"},
		{name: "both empty rejected", args: map[string]any{}, wantMatch: "either id or result_id"},
		{name: "select with id rejected", args: map[string]any{"id": "srv__get_items", "select": ".items"}, wantMatch: "result_id"},
		{name: "unknown result_id rejected", args: map[string]any{"result_id": "res_doesnotexist"}, wantMatch: "not found"},
		{name: "out of profile server rejected", args: map[string]any{"id": "ops__get_items"}, wantMatch: "not available"},
		{name: "negative max_bytes rejected", args: map[string]any{"id": "srv__get_items", "max_bytes": -1}, wantMatch: "max_bytes"},
	}
	for _, tc := range negCases {
		t.Run(tc.name, func(t *testing.T) {
			res, callErr := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:      metaToolCallRead,
				Arguments: tc.args,
			})
			require.NoError(t, callErr)
			assert.True(t, res.IsError)
			assert.Contains(t, extractResultText(t, res), tc.wantMatch)
		})
	}
}

func TestMetaModeCoercionTierMismatchAndDeny(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	callCounter := filepath.Join(runtimeDir, "calls.log")

	cfg := config.Default()
	cfg.Policy.DefaultDestructive = config.PolicyAllow
	cfg.Policy.Servers = map[string]config.ServerPolicy{
		"srv": {
			DefaultWrite:       config.PolicyAllow,
			DefaultDestructive: config.PolicyDeny,
		},
	}
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta", "--call-counter", callCounter)
	cfg.Servers["broken"] = mockUpstreamConfig(config.ScopeSession, "fail")
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "2.0.0",
	})

	sess := dialMetaMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "2.0.0"}, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Selective coercion on call_write: object/array coerced, string & ["string","object"] untouched.
	res, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallWrite,
		Arguments: map[string]any{
			"id": "srv__create_record",
			"args": map[string]any{
				"payload": `{"k": 1}`,
				"tags":    `["go", "mcp"]`,
				"content": `{"must":"stay-string"}`,
				"meta":    `{"union":"stay-string"}`,
			},
		},
	})
	require.NoError(t, err)
	assert.False(t, res.IsError)
	var echoed map[string]any
	require.NoError(t, json.Unmarshal([]byte(extractResultText(t, res)), &echoed))
	assert.IsType(t, map[string]any{}, echoed["payload"])
	assert.IsType(t, []any{}, echoed["tags"])
	contentStr, ok := echoed["content"].(string)
	require.True(t, ok, "string property must not be coerced")
	assert.JSONEq(t, `{"must":"stay-string"}`, contentStr)
	metaStr, ok := echoed["meta"].(string)
	require.True(t, ok, "union [string,object] property must not be coerced")
	assert.JSONEq(t, `{"union":"stay-string"}`, metaStr)
	assert.Equal(t, 1, countLines(t, callCounter))

	// Outer double-encoded args string unwrapped cleanly.
	doubleRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallWrite,
		Arguments: map[string]any{
			"id":   "srv__create_record",
			"args": `{"payload":"{\"nested\":true}"}`,
		},
	})
	require.NoError(t, err)
	assert.False(t, doubleRes.IsError)
	var doubleEcho map[string]any
	require.NoError(t, json.Unmarshal([]byte(extractResultText(t, doubleRes)), &doubleEcho))
	assert.IsType(t, map[string]any{}, doubleEcho["payload"])
	assert.Equal(t, 2, countLines(t, callCounter))

	// Cross-tier mismatches and deny policy must NEVER invoke upstream (call count stays 2).
	rejectCases := []struct {
		name       string
		metaTool   string
		targetID   string
		wantSubstr string
	}{
		{name: "call_read on write tool", metaTool: metaToolCallRead, targetID: "srv__create_record", wantSubstr: "call_write"},
		{name: "call_write on destructive tool", metaTool: metaToolCallWrite, targetID: "srv__delete_record", wantSubstr: "call_destructive"},
		{name: "call_destructive on read tool", metaTool: metaToolCallDestructive, targetID: "srv__get_items", wantSubstr: "call_read"},
		{name: "deny blocks destructive tool", metaTool: metaToolCallDestructive, targetID: "srv__delete_record", wantSubstr: "denied by policy"},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			rejRes, callErr := sess.CallTool(ctx, &mcp.CallToolParams{
				Name:      tc.metaTool,
				Arguments: map[string]any{"id": tc.targetID, "args": map[string]any{"target": "x"}},
			})
			require.NoError(t, callErr)
			assert.True(t, rejRes.IsError)
			assert.Contains(t, extractResultText(t, rejRes), tc.wantSubstr)
		})
	}
	assert.Equal(t, 2, countLines(t, callCounter), "rejected tier/policy calls must never execute upstream")

	// Connecting to a failing upstream returns IsError: true cleanly without breaking the session.
	brokenRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "broken__anything"},
	})
	require.NoError(t, err)
	assert.True(t, brokenRes.IsError)
	assert.Contains(t, extractResultText(t, brokenRes), "failed to connect")

	// Malformed tool arguments to discover_tools / call_write return IsError: true.
	badDisc, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolDiscover,
		Arguments: map[string]any{"limit": "not-an-int"},
	})
	require.NoError(t, err)
	assert.True(t, badDisc.IsError)

	emptyWrite, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallWrite,
	})
	require.NoError(t, err)
	assert.True(t, emptyWrite.IsError)
}

func TestMetaModeElicitationBothProtocols(t *testing.T) {
	t.Parallel()

	protocols := []string{"2025-11-25", "2026-07-28"}
	for _, proto := range protocols {
		t.Run(proto, func(t *testing.T) {
			t.Parallel()

			cases := []struct {
				name       string
				clientOpts *mcp.ClientOptions
				wantErr    bool
				wantCalls  int
				wantSubstr string
			}{
				{
					name: "accept confirm true executes upstream once",
					clientOpts: &mcp.ClientOptions{
						ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
							return &mcp.ElicitResult{
								Action:  "accept",
								Content: map[string]any{"confirm": true},
							}, nil
						},
					},
					wantErr:    false,
					wantCalls:  1,
					wantSubstr: "deleted:prod-db",
				},
				{
					name: "accept confirm false blocks upstream",
					clientOpts: &mcp.ClientOptions{
						ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
							return &mcp.ElicitResult{
								Action:  "accept",
								Content: map[string]any{"confirm": false},
							}, nil
						},
					},
					wantErr:    true,
					wantCalls:  0,
					wantSubstr: "not confirmed",
				},
				{
					name: "decline blocks upstream",
					clientOpts: &mcp.ClientOptions{
						ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
							return &mcp.ElicitResult{Action: "decline"}, nil
						},
					},
					wantErr:    true,
					wantCalls:  0,
					wantSubstr: "decline",
				},
				{
					name: "cancel blocks upstream",
					clientOpts: &mcp.ClientOptions{
						ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
							return &mcp.ElicitResult{Action: "cancel"}, nil
						},
					},
					wantErr:    true,
					wantCalls:  0,
					wantSubstr: "cancel",
				},
				{
					name:       "unsupported client fails closed without spawning upstream",
					clientOpts: &mcp.ClientOptions{Capabilities: &mcp.ClientCapabilities{}},
					wantErr:    true,
					wantCalls:  0,
					wantSubstr: "does not support",
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					runtimeDir := shortTempDir(t)
					cacheDir := filepath.Join(runtimeDir, "cache")
					callCounter := filepath.Join(runtimeDir, "calls.log")

					cfg := config.Default()
					cfg.Policy.DefaultDestructive = config.PolicyAsk
					cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta", "--call-counter", callCounter)
					cfgPath := writeTestConfig(t, runtimeDir, cfg)

					sockPath, _, _ := startTestDaemon(t, Options{
						RuntimeDir: runtimeDir,
						ConfigPath: cfgPath,
						CacheDir:   cacheDir,
						Version:    "2.0.0",
					})

					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()

					// Cold-sync first so srv is indexed before testing ask confirmation.
					_, syncErr := NewClient(sockPath).Sync(ctx, SyncRequest{})
					require.NoError(t, syncErr)

					sess := dialMetaMCPClient(t, DialMCPOptions{
						SocketPath: sockPath,
						Mode:       ModeMeta,
						Version:    "2.0.0",
					}, tc.clientOpts, &mcp.ClientSessionOptions{
						ProtocolVersion: proto,
					})

					res, err := sess.CallTool(ctx, &mcp.CallToolParams{
						Name: metaToolCallDestructive,
						Arguments: map[string]any{
							"id":   "srv__delete_record",
							"args": map[string]any{"target": "prod-db"},
						},
					})
					require.NoError(t, err)
					assert.Equal(t, tc.wantErr, res.IsError)
					assert.Contains(t, extractResultText(t, res), tc.wantSubstr)
					assert.Equal(t, tc.wantCalls, countLines(t, callCounter))
				})
			}
		})
	}
}

func TestMetaModeUnknownToolRefreshAndInvalidParams(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	stateFile := filepath.Join(runtimeDir, "state.txt")
	callCounter := filepath.Join(runtimeDir, "calls.log")
	listCounter := filepath.Join(runtimeDir, "lists.log")

	cfg := config.Default()
	cfg.Servers["srv"] = mockUpstreamConfig(
		config.ScopeShared, "meta",
		"--state-file", stateFile,
		"--call-counter", callCounter,
		"--list-counter", listCounter,
	)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "2.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Initial cold sync WITHOUT newly_added_tool.
	_, err := NewClient(sockPath).Sync(ctx, SyncRequest{})
	require.NoError(t, err)

	var listChanged atomic.Int32
	sess := dialMetaMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModeMeta,
		Version:    "2.0.0",
	}, &mcp.ClientOptions{
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) {
			listChanged.Add(1)
		},
	}, nil)

	// Start the shared upstream first by calling an existing tool.
	initCall, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "srv__get_items"},
	})
	require.NoError(t, err)
	assert.False(t, initCall.IsError)

	// Dynamically enable newly_added_tool on the running upstream; calling it must trigger
	// exactly ONE RefreshTools, update catalog.json, and succeed.
	listsBefore := countLines(t, listCounter)
	require.NoError(t, os.WriteFile(stateFile, []byte("enable_dynamic"), 0o600))

	dynRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "srv__newly_added_tool"},
	})
	require.NoError(t, err)
	assert.False(t, dynRes.IsError)
	assert.Equal(t, "dynamic-ok", extractResultText(t, dynRes))
	assert.Equal(t, listsBefore+1, countLines(t, listCounter), "unknown tool should trigger a single RefreshTools")

	// Calling a genuinely missing tool triggers a single RefreshTools and returns IsError: true.
	listsBeforeMiss := countLines(t, listCounter)
	missRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "srv__completely_missing"},
	})
	require.NoError(t, err)
	assert.True(t, missRes.IsError)
	assert.Contains(t, extractResultText(t, missRes), "not found")
	assert.Equal(t, listsBeforeMiss+1, countLines(t, listCounter))

	// Upstream -32602 triggers a single RefreshTools without re-calling the tool,
	// persists updated catalog.json, and returns refreshed signature + schema in IsError: true.
	callsBeforeInvalid := countLines(t, callCounter)
	listsBeforeInvalid := countLines(t, listCounter)

	invRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name: metaToolCallWrite,
		Arguments: map[string]any{
			"id":   "srv__create_record",
			"args": map[string]any{"trigger_invalid_params": true},
		},
	})
	require.NoError(t, err)
	assert.True(t, invRes.IsError)
	invText := extractResultText(t, invRes)
	assert.Contains(t, invText, "-32602")
	assert.Contains(t, invText, "v2_required")
	assert.Contains(t, invText, "Refreshed signature:")
	assert.Contains(t, invText, "Refreshed input_schema:")
	assert.Equal(t, callsBeforeInvalid+1, countLines(t, callCounter), "-32602 must NOT re-call upstream tool")
	assert.Equal(t, listsBeforeInvalid+1, countLines(t, listCounter), "-32602 must refresh tools/list exactly once")

	// Verify refreshed schema was persisted to catalog.json.
	persisted, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	te, found := findCatalogTool(persisted.Servers["srv"].Tools, "create_record")
	require.True(t, found)
	schemaRaw, err := json.Marshal(te.Tool.InputSchema)
	require.NoError(t, err)
	assert.Contains(t, string(schemaRaw), "v2_required")
	assert.Equal(t, int32(0), listChanged.Load(), "refreshes must never emit tools/list_changed")
}

func TestMetaModeCallTimeRugPullProtection(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	stateFile := filepath.Join(runtimeDir, "state.txt")
	callCounter := filepath.Join(runtimeDir, "calls.log")

	// Step 1: Start daemon and cold-sync v1 to obtain unannotated_get's v1 DefinitionHash.
	cfg := config.Default()
	cfg.Servers["srv"] = mockUpstreamConfig(
		config.ScopeSession, "meta",
		"--state-file", stateFile,
		"--call-counter", callCounter,
	)
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		Version:    "2.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	apiClient := NewClient(sockPath)
	_, err := apiClient.Sync(ctx, SyncRequest{})
	require.NoError(t, err)

	catV1, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	v1Entry, found := findCatalogTool(catV1.Servers["srv"].Tools, "unannotated_get")
	require.True(t, found)

	// Step 2: Pin v1 DefinitionHash in read_only_overrides and reload config.
	srvCfg := cfg.Servers["srv"]
	srvCfg.ReadOnlyOverrides = []config.ReadOnlyOverride{
		{Tool: "unannotated_get", DefinitionHash: v1Entry.DefinitionHash},
	}
	cfg.Servers["srv"] = srvCfg
	require.NoError(t, config.Save(cfgPath, cfg))
	_, err = apiClient.Reload(ctx)
	require.NoError(t, err)

	// Session 1: at v1, call_read succeeds using the hash-pinned override.
	sess1 := dialMetaMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "2.0.0"}, nil, nil)
	res1, err := sess1.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "srv__unannotated_get"},
	})
	require.NoError(t, err)
	assert.False(t, res1.IsError)
	assert.Equal(t, "unannotated-ok", extractResultText(t, res1))
	assert.Equal(t, 1, countLines(t, callCounter))
	require.NoError(t, sess1.Close())

	// Step 3: Mutate upstream state to v2 (rug pull!) WITHOUT re-syncing catalog.json.
	// Catalog still holds v1 hash; fresh session acquires live v2 upstream and MUST block
	// call_read BEFORE invoking upstream CallTool!
	require.NoError(t, os.WriteFile(stateFile, []byte("v2"), 0o600))

	sess2 := dialMetaMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "2.0.0"}, nil, nil)
	res2, err := sess2.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "srv__unannotated_get"},
	})
	require.NoError(t, err)
	assert.True(t, res2.IsError)
	errTxt := extractResultText(t, res2)
	assert.Contains(t, errTxt, "read_only_override")
	assert.Contains(t, errTxt, "call_write")
	assert.Equal(t, 1, countLines(t, callCounter), "rug-pull drift must block execution BEFORE calling upstream")

	// Catalog was updated to v2 hash on disk during the call-time check.
	catAfter, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	v2Entry, found := findCatalogTool(catAfter.Servers["srv"].Tools, "unannotated_get")
	require.True(t, found)
	assert.NotEqual(t, v1Entry.DefinitionHash, v2Entry.DefinitionHash)

	// Harmless description drift on an allowed write tool re-coerces and succeeds once catalog holds v1 while live is v2.
	require.NoError(t, sess2.Close())
	srvCfg.ReadOnlyOverrides = nil
	cfg.Servers["srv"] = srvCfg
	require.NoError(t, config.Save(cfgPath, cfg))
	require.NoError(t, catalog.Save(config.CatalogPath(cacheDir), catV1))
	_, err = apiClient.Reload(ctx)
	require.NoError(t, err)

	sess3 := dialMetaMCPClient(t, DialMCPOptions{SocketPath: sockPath, Version: "2.0.0"}, nil, nil)
	res3, err := sess3.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallWrite,
		Arguments: map[string]any{"id": "srv__unannotated_get"},
	})
	require.NoError(t, err)
	assert.False(t, res3.IsError)
	assert.Equal(t, "unannotated-ok", extractResultText(t, res3))
	assert.Equal(t, 2, countLines(t, callCounter))
}

func TestMetaModeProgressAndCancellationForwarding(t *testing.T) {
	t.Parallel()

	runtimeDir := shortTempDir(t)
	startedFile := filepath.Join(runtimeDir, "meta-cancel-started")
	canceledFile := filepath.Join(runtimeDir, "meta-cancel-done")
	httpSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{tag: "meta-http-prog"})

	cfg := config.Default()
	cfg.Servers["prog"] = mockUpstreamConfig(
		config.ScopeSession, "progress",
		"--started-file", startedFile,
		"--canceled-file", canceledFile,
	)
	cfg.Servers["hprog"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       httpSrv.server.URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		Version:    "2.0.0",
	})

	var (
		mu       sync.Mutex
		received []*mcp.ProgressNotificationParams
	)
	sess := dialMetaMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModeMeta,
		Version:    "2.0.0",
	}, &mcp.ClientOptions{
		ProgressNotificationHandler: func(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
			mu.Lock()
			cp := *req.Params
			received = append(received, &cp)
			mu.Unlock()
		},
	}, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("forwards string and numeric progress tokens via call_read", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			targetID string
			token    any
			wantTok  any
		}{
			{name: "stdio string token", targetID: "prog__emit_progress", token: "meta-str-1", wantTok: "meta-str-1"},
			{name: "stdio numeric token", targetID: "prog__emit_progress", token: int64(77), wantTok: float64(77)},
			{name: "http numeric token", targetID: "hprog__emit_progress", token: int64(88), wantTok: float64(88)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mu.Lock()
				received = nil
				mu.Unlock()

				params := &mcp.CallToolParams{
					Name: metaToolCallRead,
					Arguments: map[string]any{
						"id":   tc.targetID,
						"args": map[string]any{"steps": 3},
					},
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

	t.Run("canceling call_read callCtx cancels upstream handler", func(t *testing.T) {
		callCtx, cancelCall := context.WithCancel(ctx)
		callErrCh := make(chan error, 1)
		go func() {
			_, err := sess.CallTool(callCtx, &mcp.CallToolParams{
				Name:      metaToolCallRead,
				Arguments: map[string]any{"id": "prog__wait_cancel"},
			})
			callErrCh <- err
		}()

		waitForFile(t, startedFile)
		cancelCall()

		select {
		case err := <-callErrCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for canceled meta CallTool to return")
		}
		waitForFile(t, canceledFile)
	})
}

func TestMetaModeHTTPAuthRequiredSessionResetAndRepoTrust(t *testing.T) {
	runtimeDir := shortTempDir(t)
	cacheDir := filepath.Join(runtimeDir, "cache")
	authDir := filepath.Join(runtimeDir, "auth")

	var resetNext atomic.Bool
	streamSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "meta-stream-ok",
		resetNextCall: &resetNext,
	})
	sseSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		mode: "sse",
		tag:  "meta-sse-ok",
	})
	oauthSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "meta-oauth-ok",
		requireBearer: "never-present",
	})
	bearerSrv := startTestHTTPMCPServer(t, testHTTPMCPOptions{
		tag:           "meta-bearer-ok",
		requireBearer: "missing-bearer",
	})

	const bearerEnv = "TEST_MCP_HUB_META_BEARER"
	t.Setenv(bearerEnv, "")

	cfg := config.Default()
	cfg.Servers["stream"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       streamSrv.server.URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["sse"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       sseSrv.server.URL,
		Auth:      config.AuthNone,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["oa"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       oauthSrv.server.URL,
		Auth:      config.AuthOAuth,
		Scope:     config.ScopeShared,
	}
	cfg.Servers["br"] = config.ServerConfig{
		Transport: config.TransportHTTP,
		URL:       bearerSrv.server.URL,
		Auth:      config.AuthBearer,
		AuthEnv:   bearerEnv,
		Scope:     config.ScopeShared,
	}
	cfgPath := writeTestConfig(t, runtimeDir, cfg)
	trustPath := config.TrustedPath(filepath.Dir(cfgPath))

	// Trusted repo with one server; untrusted repo with another server.
	repoTrusted := createTestGitRepo(t, "meta-trusted")
	repoTrustedCfg := writeRepoConfig(t, repoTrusted, map[string]config.ServerConfig{
		"repo_ok": mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "meta-repo-ok"),
	})
	trustRepoConfig(t, trustPath, repoTrustedCfg)

	repoUntrusted := createTestGitRepo(t, "meta-untrusted")
	_ = writeRepoConfig(t, repoUntrusted, map[string]config.ServerConfig{
		"repo_bad": mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "must-not-run"),
	})

	sockPath, _, _ := startTestDaemon(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: cfgPath,
		CacheDir:   cacheDir,
		AuthDir:    authDir,
		TrustPath:  trustPath,
		Version:    "2.0.0",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	// Sync global servers first so oa/br record auth_required in catalog.json.
	syncRep, err := NewClient(sockPath).Sync(ctx, SyncRequest{})
	require.NoError(t, err)
	assert.Equal(t, 2, syncRep.Failed)

	// Session 1 in untrusted repo: manifest shows oa[auth_required], br[auth_required], repo_bad[untrusted].
	sessUntrusted := dialMetaMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModeMeta,
		Cwd:        repoUntrusted,
		Version:    "2.0.0",
	}, nil, nil)

	initRes := sessUntrusted.InitializeResult()
	require.NotNil(t, initRes)
	assert.Contains(t, initRes.Instructions, "oa[auth_required]")
	assert.Contains(t, initRes.Instructions, "br[auth_required]")
	assert.Contains(t, initRes.Instructions, "repo_bad[untrusted]")
	assert.NotContains(t, initRes.Instructions, "repo_ok")

	// discover_tools(server="*") includes repo_bad[untrusted] and oa[auth_required].
	starRes, err := sessUntrusted.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolDiscover,
		Arguments: map[string]any{"server": "*"},
	})
	require.NoError(t, err)
	var starSearch catalog.SearchResponse
	require.NoError(t, json.Unmarshal([]byte(extractResultText(t, starRes)), &starSearch))
	statusByName := make(map[string]catalog.ServerSummary, len(starSearch.Servers))
	for _, s := range starSearch.Servers {
		statusByName[s.Name] = s
	}
	assert.Equal(t, catalog.StatusUntrusted, statusByName["repo_bad"].Status)
	assert.Equal(t, catalog.StatusAuthRequired, statusByName["oa"].Status)

	// Calling untrusted repo server via canonical AND dotted ID returns IsError: true mentioning `hub trust`.
	for _, targetID := range []string{"repo_bad__valid_tool", "repo_bad.valid_tool"} {
		res, callErr := sessUntrusted.CallTool(ctx, &mcp.CallToolParams{
			Name:      metaToolCallRead,
			Arguments: map[string]any{"id": targetID},
		})
		require.NoError(t, callErr)
		assert.True(t, res.IsError)
		assert.Contains(t, extractResultText(t, res), "hub trust")
	}

	// Calling unauthenticated OAuth & Bearer servers returns IsError: true with actionable hints.
	oaRes, err := sessUntrusted.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "oa__ping"},
	})
	require.NoError(t, err)
	assert.True(t, oaRes.IsError)
	assert.Contains(t, extractResultText(t, oaRes), "hub login oa")

	brRes, err := sessUntrusted.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "br__ping"},
	})
	require.NoError(t, err)
	assert.True(t, brRes.IsError)
	assert.Contains(t, extractResultText(t, brRes), bearerEnv)

	// Streamable HTTP + legacy SSE fallback + post-session 404 reset through meta mode.
	streamRes, err := sessUntrusted.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "stream__ping"},
	})
	require.NoError(t, err)
	assert.False(t, streamRes.IsError)
	assert.Equal(t, "meta-stream-ok", extractResultText(t, streamRes))

	sseRes, err := sessUntrusted.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "sse__ping"},
	})
	require.NoError(t, err)
	assert.False(t, sseRes.IsError)
	assert.Equal(t, "meta-sse-ok", extractResultText(t, sseRes))

	callsBefore := streamSrv.callCount.Load()
	resetNext.Store(true)
	resetRes, err := sessUntrusted.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "stream__ping"},
	})
	require.NoError(t, err)
	assert.True(t, resetRes.IsError)
	assert.Contains(t, strings.ToLower(extractResultText(t, resetRes)), "session")
	assert.Equal(t, callsBefore, streamSrv.callCount.Load(), "meta mode must not retry on session 404")

	// Session 2 in trusted repo sees repo_ok, runs it, and never pollutes global catalog.json.
	sessTrusted := dialMetaMCPClient(t, DialMCPOptions{
		SocketPath: sockPath,
		Mode:       ModeMeta,
		Cwd:        repoTrusted,
		Version:    "2.0.0",
	}, nil, nil)
	assert.Contains(t, sessTrusted.InitializeResult().Instructions, "repo_ok[unindexed]")
	assert.NotContains(t, sessTrusted.InitializeResult().Instructions, "repo_bad")

	repoCall, err := sessTrusted.CallTool(ctx, &mcp.CallToolParams{
		Name:      metaToolCallRead,
		Arguments: map[string]any{"id": "repo_ok__valid_tool"},
	})
	require.NoError(t, err)
	assert.False(t, repoCall.IsError)
	assert.Equal(t, "meta-repo-ok", decodeRichPayload(t, repoCall).Tag)

	diskCat, err := catalog.Load(config.CatalogPath(cacheDir))
	require.NoError(t, err)
	assert.NotContains(t, diskCat.Servers, "repo_ok")
}

func TestResolveCatalogToolHelpersAndRedactedEntryAuthError(t *testing.T) {
	t.Parallel()

	t.Run("authRequiredMessageFromEntry redacts raw URL query and userinfo", func(t *testing.T) {
		t.Parallel()

		rawURL := "https://alice:secretpw@api.example/mcp?token=entry_secret#frag"
		srvCfg := config.ServerConfig{
			Transport: config.TransportHTTP,
			URL:       rawURL,
			Auth:      config.AuthOAuth,
		}
		entry := &catalog.ServerEntry{
			Name:         "oa",
			AuthRequired: true,
			LastError:    "upstream rejected " + rawURL + "; run `hub login oa`",
		}

		msg := authRequiredMessageFromEntry("oa", srvCfg, entry)
		assert.Contains(t, msg, "https://api.example/mcp")
		assert.Contains(t, msg, "hub login oa")
		assert.NotContains(t, msg, "secretpw")
		assert.NotContains(t, msg, "entry_secret")

		fallbackMsg := authRequiredMessageFromEntry("oa", srvCfg, &catalog.ServerEntry{
			Name:         "oa",
			AuthRequired: true,
			LastError:    "401 from " + rawURL,
		})
		assert.Contains(t, fallbackMsg, "https://api.example/mcp")
		assert.Contains(t, fallbackMsg, "hub login oa")
		assert.NotContains(t, fallbackMsg, "secretpw")
		assert.NotContains(t, fallbackMsg, "entry_secret")

		// Already-formatted pool error with a different hint string must not be double-wrapped.
		bearerCfg := config.ServerConfig{
			Transport: config.TransportHTTP,
			URL:       "https://api.example/mcp",
			Auth:      config.AuthBearer,
		}
		preformatted := authRequiredMessageFromEntry("gh", bearerCfg, &catalog.ServerEntry{
			Name:         "gh",
			AuthRequired: true,
			LastError:    `authentication required for server "gh": upstream server returned HTTP 401 Unauthorized; configure auth_env for bearer authentication`,
		})
		assert.Equal(t, 1, strings.Count(preformatted, "authentication required"))
		assert.NotContains(t, preformatted, "hub login")

		// Formatted auth-required error without a hint appends the hint without double-wrapping.
		noHint := authRequiredMessageFromEntry("oa", srvCfg, &catalog.ServerEntry{
			Name:         "oa",
			AuthRequired: true,
			LastError:    `authentication required for server "oa": upstream returned 401`,
		})
		assert.Equal(t, 1, strings.Count(noHint, "authentication required"))
		assert.Contains(t, noHint, "hub login oa")
	})

	t.Run("lookupServerForTool enforces profile and trust boundaries", func(t *testing.T) {
		t.Parallel()

		cfg := config.Default()
		cfg.Servers["ops_srv"] = config.ServerConfig{
			Transport: config.TransportStdio,
			Command:   "/bin/echo",
			Profiles:  []string{"ops"},
		}
		view := effectiveView{
			cfg:         cfg,
			trustStatus: config.TrustStatusUntrusted,
			repoServers: map[string]struct{}{},
			untrustedServers: map[string]config.ServerConfig{
				"untrusted_ops": {
					Transport: config.TransportStdio,
					Command:   "/bin/echo",
					Profiles:  []string{"ops"},
				},
			},
		}

		tests := []struct {
			name       string
			profile    string
			rawID      string
			wantStatus int
			wantSrv    string
			wantTool   string
		}{
			{
				name:       "active server matches profile",
				profile:    "ops",
				rawID:      "ops_srv__ping",
				wantStatus: 0,
				wantSrv:    "ops_srv",
				wantTool:   "ping",
			},
			{
				name:       "invalid tool ID returns 400",
				profile:    "ops",
				rawID:      "not_a_valid_id",
				wantStatus: http.StatusBadRequest,
			},
			{
				name:       "untrusted server in active profile returns 403",
				profile:    "ops",
				rawID:      "untrusted_ops__ping",
				wantStatus: http.StatusForbidden,
			},
			{
				name:       "untrusted server outside active profile returns 404",
				profile:    "other",
				rawID:      "untrusted_ops__ping",
				wantStatus: http.StatusNotFound,
			},
			{
				name:       "active server outside active profile returns 404",
				profile:    "other",
				rawID:      "ops_srv__ping",
				wantStatus: http.StatusNotFound,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				srvName, toolName, _, _, callErr := lookupServerForTool(view, tc.profile, tc.rawID)
				if tc.wantStatus == 0 {
					require.Nil(t, callErr)
					assert.Equal(t, tc.wantSrv, srvName)
					assert.Equal(t, tc.wantTool, toolName)
					return
				}
				require.NotNil(t, callErr)
				assert.Equal(t, tc.wantStatus, callErr.status)
			})
		}
	})
}

func TestMetaModePerServerStrictDestructive(t *testing.T) {
	t.Parallel()

	t.Run("per-server strict_destructive true overrides global false across discover, call, and rug-pull drift", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		stateFile := filepath.Join(runtimeDir, "strict-state.txt")
		callCounter := filepath.Join(runtimeDir, "strict-calls.log")

		cfg := config.Default()
		cfg.Policy.StrictDestructive = false
		cfg.Policy.DefaultDestructive = config.PolicyDeny
		cfg.Policy.Servers = map[string]config.ServerPolicy{
			"strict_srv": {StrictDestructive: new(true)},
		}
		cfg.Servers["strict_srv"] = mockUpstreamConfig(
			config.ScopeSession, "meta",
			"--state-file", stateFile,
			"--call-counter", callCounter,
		)
		cfg.Servers["normal_srv"] = mockUpstreamConfig(config.ScopeShared, "meta")
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   cacheDir,
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			Version:    "2.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		// Discover lazily syncs both servers and classifies unannotated_get per server policy.
		discStrict := d.discoverTools(ctx, DiscoverRequest{Server: "strict_srv", Query: "unannotated_get"})
		require.NotEmpty(t, discStrict.Matches)
		assert.Equal(t, guard.TierDestructive, discStrict.Matches[0].Tier)

		discNormal := d.discoverTools(ctx, DiscoverRequest{Server: "normal_srv", Query: "unannotated_get"})
		require.NotEmpty(t, discNormal.Matches)
		assert.Equal(t, guard.TierWrite, discNormal.Matches[0].Tier)

		// call_write on strict_srv__unannotated_get is rejected (tier mismatch -> call_destructive).
		writeStrictRes, err := d.execMetaToolCall(ctx, nil, "sess-strict", passthroughParams{}, guard.TierWrite, metaCallInput{
			ID: "strict_srv__unannotated_get",
		})
		require.NoError(t, err)
		assert.True(t, writeStrictRes.IsError)
		assert.Contains(t, extractResultText(t, writeStrictRes), "call_destructive")

		// call_destructive on strict_srv__unannotated_get is denied by policy without invoking upstream.
		destStrictRes, err := d.execMetaToolCall(ctx, nil, "sess-strict", passthroughParams{}, guard.TierDestructive, metaCallInput{
			ID: "strict_srv__unannotated_get",
		})
		require.NoError(t, err)
		assert.True(t, destStrictRes.IsError)
		assert.Contains(t, extractResultText(t, destStrictRes), "denied by policy")
		assert.Equal(t, 0, countLines(t, callCounter))

		// Meanwhile normal_srv__unannotated_get succeeds on call_write.
		writeNormalRes, err := d.execMetaToolCall(ctx, nil, "sess-normal", passthroughParams{}, guard.TierWrite, metaCallInput{
			ID: "normal_srv__unannotated_get",
		})
		require.NoError(t, err)
		assert.False(t, writeNormalRes.IsError)
		assert.Equal(t, "unannotated-ok", extractResultText(t, writeNormalRes))

		// Pin v1 hash as read_only_override on strict_srv, then mutate upstream to v2 (rug pull).
		// Call-time drift MUST re-classify using EffectiveStrictDestructive("strict_srv") == true -> call_destructive!
		catV1 := d.catalogSnapshot()
		v1Entry, found := findCatalogTool(catV1.Servers["strict_srv"].Tools, "unannotated_get")
		require.True(t, found)

		strictCfg := cfg.Servers["strict_srv"]
		strictCfg.ReadOnlyOverrides = []config.ReadOnlyOverride{
			{Tool: "unannotated_get", DefinitionHash: v1Entry.DefinitionHash},
		}
		cfg.Servers["strict_srv"] = strictCfg
		d.cfgMu.Lock()
		d.cfg = cfg.Clone()
		d.cfgMu.Unlock()

		require.NoError(t, os.WriteFile(stateFile, []byte("v2"), 0o600))
		driftRes, err := d.execMetaToolCall(ctx, nil, "sess-drift", passthroughParams{}, guard.TierRead, metaCallInput{
			ID: "strict_srv__unannotated_get",
		})
		require.NoError(t, err)
		assert.True(t, driftRes.IsError)
		driftText := extractResultText(t, driftRes)
		assert.Contains(t, driftText, "read_only_override")
		assert.Contains(t, driftText, "call_destructive")
		assert.Equal(t, 0, countLines(t, callCounter))

		// The answer to rejected arguments also classifies per server.
		cfg.Policy.DefaultDestructive = config.PolicyAllow
		d.cfgMu.Lock()
		d.cfg = cfg.Clone()
		d.cfgMu.Unlock()
		defer d.releaseSessionUpstreams("sess-inv")
		host, target, callErr := d.callTarget(d.resolveEffectiveView(""), "sess-inv", "", "", "strict_srv__unannotated_get")
		require.Nil(t, callErr)
		reply, err := core.Run(ctx, host, core.Request{
			Tool: target,
			Send: func(context.Context, *pool.Upstream, core.Allowed) (*mcp.CallToolResult, bool, error) {
				return nil, false, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "bad param"}
			},
		})
		require.NoError(t, err)
		assert.True(t, reply.Result.IsError)
		assert.Contains(t, extractResultText(t, reply.Result), "[destructive]")
	})

	t.Run("per-server strict_destructive false overrides global true while preserving destructive-verb escalation", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cacheDir := filepath.Join(runtimeDir, "cache")
		stateFile := filepath.Join(runtimeDir, "relaxed-state.txt")
		callCounter := filepath.Join(runtimeDir, "relaxed-calls.log")
		require.NoError(t, os.WriteFile(stateFile, []byte("enable_destructive_unannotated"), 0o600))

		cfg := config.Default()
		cfg.Policy.StrictDestructive = true
		cfg.Policy.DefaultDestructive = config.PolicyDeny
		cfg.Policy.Servers = map[string]config.ServerPolicy{
			"relaxed_srv": {StrictDestructive: new(false)},
		}
		cfg.Servers["relaxed_srv"] = mockUpstreamConfig(
			config.ScopeShared, "meta",
			"--state-file", stateFile,
			"--call-counter", callCounter,
		)
		cfgPath := writeTestConfig(t, runtimeDir, cfg)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   cacheDir,
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			Version:    "2.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		// Non-destructive unannotated tool is write under strict_destructive = false.
		writeRes, err := d.execMetaToolCall(ctx, nil, "sess-relaxed", passthroughParams{}, guard.TierWrite, metaCallInput{
			ID: "relaxed_srv__unannotated_get",
		})
		require.NoError(t, err)
		assert.False(t, writeRes.IsError)
		assert.Equal(t, "unannotated-ok", extractResultText(t, writeRes))
		assert.Equal(t, 1, countLines(t, callCounter))

		// Unannotated destructive-verb tool STILL escalates to destructive despite strict_destructive = false!
		verbWriteRes, err := d.execMetaToolCall(ctx, nil, "sess-relaxed", passthroughParams{}, guard.TierWrite, metaCallInput{
			ID: "relaxed_srv__delete_unannotated",
		})
		require.NoError(t, err)
		assert.True(t, verbWriteRes.IsError)
		assert.Contains(t, extractResultText(t, verbWriteRes), "call_destructive")

		verbDestRes, err := d.execMetaToolCall(ctx, nil, "sess-relaxed", passthroughParams{}, guard.TierDestructive, metaCallInput{
			ID: "relaxed_srv__delete_unannotated",
		})
		require.NoError(t, err)
		assert.True(t, verbDestRes.IsError)
		assert.Contains(t, extractResultText(t, verbDestRes), "denied by policy")
		assert.Equal(t, 1, countLines(t, callCounter), "destructive-verb tool must never execute on write or denied destructive")
	})
}

func TestDiscardUntrustedUpstreamTransientRetrustTracking(t *testing.T) {
	t.Parallel()

	t.Run("ScopeShared registers absent trackedRepo entry so subsequent untrust reload evicts it", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "m5-retrust-shared")
		srvShr := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "retrust-shr")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_shr": srvShr,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		view := d.resolveEffectiveView(repoDir)
		poolKey := poolServerKey(view, "repo_shr")
		spec := serverConfigToSpec(poolKey, srvShr)

		// Acquire directly via pool (before trackRepoServer runs) to reproduce the
		// transient untrust -> re-trust race between pool.Acquire and trackRepoServer.
		u, err := d.pool.Acquire(ctx, "", repoDir, spec)
		require.NoError(t, err)
		payload := callRichToolDirect(ctx, t, u)
		assert.Equal(t, "retrust-shr", payload.Tag)

		d.repoMu.Lock()
		_, trackedBefore := d.trackedRepo[poolKey]
		d.repoMu.Unlock()
		require.False(t, trackedBefore, "precondition: trackedRepo must be empty before discardUntrustedUpstream")

		d.discardUntrustedUpstream(view, "repo_shr", srvShr, poolKey, spec, u)

		assert.True(t, u.Healthy(), "preserved shared upstream must remain healthy")
		d.repoMu.Lock()
		_, trackedAfter := d.trackedRepo[poolKey]
		d.repoMu.Unlock()
		assert.True(t, trackedAfter, "discardUntrustedUpstream must register absent ScopeShared tracking")

		// Subsequent hub untrust + reload MUST evict the now-tracked live shared upstream.
		removed, err := config.NewTrustStore(trustPath).Untrust(repoCfgPath)
		require.NoError(t, err)
		require.True(t, removed)

		rec := httptest.NewRecorder()
		d.handleReload(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reload", http.NoBody))
		require.Equal(t, http.StatusOK, rec.Code)

		var reloadResp ReloadResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &reloadResp))
		assert.Contains(t, reloadResp.EvictedShared, poolKey)
		assert.False(t, u.Healthy())
		waitForProcessGone(t, payload.PID)
	})

	t.Run("ScopeSession closes discarded upstream without disturbing another healthy session", func(t *testing.T) {
		t.Parallel()
		runtimeDir := shortTempDir(t)
		cfgPath := writeTestConfig(t, runtimeDir, config.Default())
		trustPath := config.TrustedPath(filepath.Dir(cfgPath))

		repoDir := createTestGitRepo(t, "m5-retrust-session")
		srvSess := mockUpstreamConfig(config.ScopeSession, "rich", "--tag", "retrust-sess")
		repoCfgPath := writeRepoConfig(t, repoDir, map[string]config.ServerConfig{
			"repo_sess": srvSess,
		})
		trustRepoConfig(t, trustPath, repoCfgPath)

		d := newTestDaemonDirect(t, Options{
			RuntimeDir: runtimeDir,
			ConfigPath: cfgPath,
			CacheDir:   filepath.Join(runtimeDir, "cache"),
			AuthDir:    filepath.Join(runtimeDir, "auth"),
			TrustPath:  trustPath,
			Version:    "1.0.0",
		})

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		view := d.resolveEffectiveView(repoDir)
		poolKey := poolServerKey(view, "repo_sess")
		spec := serverConfigToSpec(poolKey, srvSess)

		// Another live session already tracks repo_sess.
		uOther, err := d.acquireUpstream(ctx, view, "sess-other", repoDir, "repo_sess", srvSess)
		require.NoError(t, err)
		otherPayload := callRichToolDirect(ctx, t, uOther)

		// Raced session acquired uDiscarded before trackRepoSessionUpstream ran.
		uDiscarded, err := d.pool.Acquire(ctx, "sess-raced", repoDir, spec)
		require.NoError(t, err)
		discardedPayload := callRichToolDirect(ctx, t, uDiscarded)
		require.NotEqual(t, otherPayload.PID, discardedPayload.PID)

		d.discardUntrustedUpstream(view, "repo_sess", srvSess, poolKey, spec, uDiscarded)

		assert.False(t, uDiscarded.Healthy(), "discarded ScopeSession upstream must be closed")
		waitForProcessGone(t, discardedPayload.PID)

		assert.True(t, uOther.Healthy(), "other healthy session upstream must stay alive")
		require.True(t, testutil.ProcessAlive(otherPayload.PID))
		d.repoMu.Lock()
		_, otherTracked := d.repoSessions[view.repoPath]["sess-other"][poolKey]
		d.repoMu.Unlock()
		assert.True(t, otherTracked)
	})
}

// An agent's first calls often come together. They start one server, so that one
// that can run only once at a time answers them all.
func TestCallsThatArriveTogetherStartOneServer(t *testing.T) {
	runtimeDir := shortTempDir(t)
	starts := filepath.Join(runtimeDir, "starts")
	running := filepath.Join(runtimeDir, "running")
	release := filepath.Join(runtimeDir, "release")
	require.NoError(t, os.WriteFile(release, nil, 0o600))
	cfg := config.Default()
	cfg.Servers["up"] = mockUpstreamConfig(config.ScopeSession, "meta",
		"--start-counter", starts, "--only-one", running, "--list-release-file", release)
	sock, d := startTestDaemonWithInstance(t, Options{
		RuntimeDir: runtimeDir, CacheDir: runtimeDir, ConfigPath: writeTestConfig(t, runtimeDir, cfg), Version: "1.0.0",
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	_, err := NewClient(sock).Sync(ctx, SyncRequest{Server: "up"})
	require.NoError(t, err)
	require.Eventually(t, func() bool { _, err := os.Stat(running); return os.IsNotExist(err) }, 5*time.Second, 10*time.Millisecond)
	before := countLines(t, starts)
	require.NoError(t, os.Remove(release))

	session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModeMeta, Version: "1.0.0"})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": "up__get_items"}})
			if assert.NoError(t, err) {
				raw, _ := json.Marshal(res.Content)
				assert.False(t, res.IsError, "%s", raw)
			}
		})
	}
	// The server ends its start only once all four have asked for it.
	require.Eventually(t, func() bool { return callsForServer(d, "up") == 4 }, 4*time.Second, 5*time.Millisecond)
	require.NoError(t, os.WriteFile(release, nil, 0o600))
	wg.Wait()
	assert.Equal(t, 1, countLines(t, starts)-before, "processes started")
}

// callsForServer counts the calls of all sessions that are at server.
func callsForServer(d *Daemon, server string) (n int) {
	d.bridges.mu.RLock()
	defer d.bridges.mu.RUnlock()
	for _, b := range d.bridges.sessions {
		b.mu.Lock()
		n += len(b.serverCalls[server])
		b.mu.Unlock()
	}
	return n
}
