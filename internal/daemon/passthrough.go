package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const sessionTeardownTimeout = 5 * time.Second

type passthroughParams struct {
	profile string
	cwd     string
}

type acquiredUpstream struct {
	name     string
	upstream *pool.Upstream
}

func (d *Daemon) runPassthroughSession(
	sessionCtx context.Context,
	conn net.Conn,
	br *bufio.Reader,
	params passthroughParams,
) {
	sessionID := "sess-" + strconv.Itoa(os.Getpid()) + "-" + strconv.FormatUint(d.sessionSeq.Add(1), 10)
	defer d.releaseSessionUpstreams(sessionID)

	upstreams := d.acquireSessionUpstreams(sessionCtx, sessionID, params)

	mcpServer := mcp.NewServer(
		&mcp.Implementation{Name: "mcp-hub", Version: d.version},
		&mcp.ServerOptions{
			Logger: d.logger,
			Capabilities: &mcp.ServerCapabilities{
				Tools: &mcp.ToolCapabilities{},
			},
		},
	)

	toolCount := 0
	maxErrorBytes := func() int { return d.configSnapshot().Policy.MaxErrorBytes }
	for _, entry := range upstreams {
		toolCount += registerUpstreamTools(mcpServer, entry.name, entry.upstream, maxErrorBytes, d.logger)
	}

	d.logger.Info("starting passthrough MCP session",
		"func", "daemon.runPassthroughSession",
		"session_id", sessionID,
		"profile", params.profile,
		"upstreams", len(upstreams),
		"tools", toolCount,
	)

	transport := buildHijackedTransport(conn, br)
	err := mcpServer.Run(sessionCtx, transport)
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		d.logger.Debug("passthrough MCP session ended with error",
			"func", "daemon.runPassthroughSession",
			"session_id", sessionID,
			"error", err,
		)
	}
}

func (d *Daemon) releaseSessionUpstreams(sessionID string) {
	// Use a fresh background context so session subprocess teardown always completes
	// even when the parent session context was canceled.
	teardownCtx, cancel := context.WithTimeout(context.Background(), sessionTeardownTimeout)
	defer cancel()

	if err := d.pool.ReleaseSession(teardownCtx, sessionID); err != nil {
		d.logger.Warn("failed to release session upstreams",
			"func", "daemon.releaseSessionUpstreams",
			"session_id", sessionID,
			"error", err,
		)
	}
}

func (d *Daemon) acquireSessionUpstreams(
	ctx context.Context,
	sessionID string,
	params passthroughParams,
) []acquiredUpstream {
	cfg := d.configSnapshot()
	names := matchingServerNames(cfg, params.profile)
	if len(names) == 0 {
		return nil
	}

	results := make([]*pool.Upstream, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		srvCfg := cfg.Servers[name]
		spec := serverConfigToSpec(name, srvCfg)
		wg.Add(1)
		go func(idx int, serverName string, upstreamSpec pool.UpstreamSpec) {
			defer wg.Done()
			u, err := d.pool.Acquire(ctx, sessionID, params.cwd, upstreamSpec)
			if err != nil {
				if ctx.Err() == nil {
					d.setServerError(serverName, err.Error())
				}
				d.logger.Warn("failed to acquire upstream for session",
					"func", "daemon.acquireSessionUpstreams",
					"session_id", sessionID,
					"server", serverName,
					"error", err,
				)
				return
			}
			d.clearServerError(serverName)
			results[idx] = u
		}(i, name, spec)
	}
	wg.Wait()

	out := make([]acquiredUpstream, 0, len(names))
	for i, u := range results {
		if u != nil {
			out = append(out, acquiredUpstream{name: names[i], upstream: u})
		}
	}
	return out
}

func matchingServerNames(cfg *config.Config, profile string) []string {
	if cfg == nil {
		return nil
	}
	allNames := cfg.SortedServerNames()
	matched := make([]string, 0, len(allNames))
	for _, name := range allNames {
		if cfg.Servers[name].MatchesProfile(profile) {
			matched = append(matched, name)
		}
	}
	return matched
}

func registerUpstreamTools(
	mcpServer *mcp.Server,
	serverName string,
	upstream *pool.Upstream,
	maxErrorBytes func() int,
	logger *slog.Logger,
) int {
	registered := 0
	for _, orig := range upstream.Tools() {
		if orig == nil || orig.Name == "" {
			continue
		}
		proxied := buildProxiedTool(serverName, orig)
		origName := orig.Name
		toolID := proxied.Name
		hasOutputSchema := proxied.OutputSchema != nil
		handler := func(callCtx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			var rawArgs json.RawMessage
			if req != nil && req.Params != nil {
				rawArgs = req.Params.Arguments
			}
			res, err := upstream.CallTool(callCtx, origName, rawArgs)
			if err != nil || res == nil || !res.IsError {
				return res, err
			}
			// Cap oversized upstream tool errors without mutating schema-backed StructuredContent.
			guarded, _ := guard.GuardResult(res, guard.OutputOptions{
				Mode:            ModePassthrough,
				ToolID:          toolID,
				MaxErrorBytes:   maxErrorBytes(),
				HasOutputSchema: hasOutputSchema,
			})
			return guarded, nil
		}
		if safeAddTool(mcpServer, proxied, handler, logger) {
			registered++
		}
	}
	return registered
}

func buildProxiedTool(serverName string, orig *mcp.Tool) *mcp.Tool {
	return &mcp.Tool{
		Name:         serverName + "__" + orig.Name,
		Title:        orig.Title,
		Description:  orig.Description,
		Icons:        slices.Clone(orig.Icons),
		Meta:         orig.Meta,
		InputSchema:  normalizeInputSchema(orig.InputSchema),
		OutputSchema: sanitizeOutputSchema(orig.OutputSchema),
		Annotations:  orig.Annotations,
	}
}

func safeAddTool(srv *mcp.Server, tool *mcp.Tool, handler mcp.ToolHandler, logger *slog.Logger) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			logger.Warn("skipping upstream tool that panicked during registration",
				"func", "daemon.safeAddTool",
				"tool", tool.Name,
				"panic", r,
			)
			ok = false
		}
	}()
	// Server.AddTool (non-generic) preserves raw arguments and results without SDK validation rewrites.
	srv.AddTool(tool, handler)
	return true
}

func normalizeInputSchema(schema any) map[string]any {
	fallback := map[string]any{"type": "object"}
	if isNilSchemaValue(schema) {
		return fallback
	}

	raw, err := json.Marshal(schema)
	if err != nil {
		return fallback
	}

	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return fallback
	}

	if typ, ok := obj["type"].(string); !ok || typ != "object" {
		obj["type"] = "object"
	}
	return obj
}

func sanitizeOutputSchema(schema any) any {
	if isNilSchemaValue(schema) {
		return nil
	}

	raw, err := json.Marshal(schema)
	if err != nil {
		return nil
	}

	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded == nil {
		return nil
	}
	return schema
}

func isNilSchemaValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface, reflect.Func, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

func buildHijackedTransport(conn net.Conn, br *bufio.Reader) *mcp.IOTransport {
	var reader io.Reader = conn
	if br != nil {
		if n := br.Buffered(); n > 0 {
			reader = io.MultiReader(io.LimitReader(br, int64(n)), conn)
		}
	}
	// Wrap Reader in io.NopCloser so IOTransport.Close only closes conn once via Writer.
	return &mcp.IOTransport{
		Reader: io.NopCloser(reader),
		Writer: conn,
	}
}

func serverConfigToSpec(name string, srv config.ServerConfig) pool.UpstreamSpec {
	return pool.UpstreamSpec{
		Name:        name,
		Command:     srv.Command,
		Args:        srv.Args,
		Scope:       srv.Scope,
		Env:         srv.Env,
		MaxInflight: srv.MaxInflight,
	}
}
