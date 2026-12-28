package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/resultcache"
)

const (
	defaultDialTimeout    = 5 * time.Second
	defaultUpgradeTimeout = 10 * time.Second
	maxHTTPResponseBytes  = 4 << 20 // 4 MiB
	// A sync report has a row for every changed tool, so it grows with the catalog.
	maxSyncResponseBytes = 64 << 20
)

// Client calls the daemon's HTTP/1.1 API over its local Unix domain socket.
type Client struct {
	socketPath string
	httpClient *http.Client
}

// NewClient returns a Client targeting the daemon Unix domain socket at socketPath.
func NewClient(socketPath string) *Client {
	dialer := &net.Dialer{Timeout: defaultDialTimeout}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, "unix", socketPath)
			if err != nil {
				return nil, err
			}
			return localConn(conn), nil
		},
		DisableCompression: true,
		// Close local UDS connections after each request so ephemeral callers
		// such as EnsureRunning do not retain idle FDs or transport goroutines.
		DisableKeepAlives: true,
	}
	return &Client{
		socketPath: socketPath,
		httpClient: &http.Client{Transport: transport},
	}
}

// Health calls GET /v1/health on the daemon.
func (c *Client) Health(ctx context.Context) (*HealthResponse, error) {
	var resp HealthResponse
	if err := c.doJSON(ctx, http.MethodGet, "/v1/health", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Servers calls GET /v1/servers on the daemon, optionally filtering by profile.
func (c *Client) Servers(ctx context.Context, profile string) (*ServersResponse, error) {
	return c.ServersForCwd(ctx, profile, "")
}

// ServersForCwd calls GET /v1/servers on the daemon, optionally filtering by profile
// and resolving repo-local servers for cwd.
func (c *Client) ServersForCwd(ctx context.Context, profile, cwd string) (*ServersResponse, error) {
	path := "/v1/servers"
	q := url.Values{}
	if profile != "" {
		q.Set("profile", profile)
	}
	if cwd != "" {
		q.Set("cwd", cwd)
	}
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp ServersResponse
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Reload calls POST /v1/reload on the daemon to reload configuration from disk.
func (c *Client) Reload(ctx context.Context) (*ReloadResponse, error) {
	var resp ReloadResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/reload", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Sync calls POST /v1/sync on the daemon to cold-sync configured servers into catalog.json.
func (c *Client) Sync(ctx context.Context, req SyncRequest) (*catalog.SyncReport, error) {
	var resp catalog.SyncReport
	if err := c.doJSON(ctx, http.MethodPost, "/v1/sync", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// DiscoverTools calls POST /v1/tools/discover on the daemon.
func (c *Client) DiscoverTools(ctx context.Context, req DiscoverRequest) (*catalog.SearchResponse, error) {
	var resp catalog.SearchResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/tools/discover", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ListTools calls POST /v1/tools/list on the daemon.
func (c *Client) ListTools(ctx context.Context, req ToolsListRequest) (*ToolsListResponse, error) {
	var resp ToolsListResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/tools/list", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// CallTool calls POST /v1/tools/call on the daemon.
func (c *Client) CallTool(ctx context.Context, req ToolCallRequest) (*ToolCallResponse, error) {
	var resp ToolCallResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/tools/call", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// GetResult calls GET /v1/results/{id} on the daemon to slice a cached oversized output.
func (c *Client) GetResult(ctx context.Context, id, selectExpr string, offset, maxBytes int) (*resultcache.SliceResult, error) {
	trimmedID := strings.TrimSpace(id)
	if trimmedID == "" {
		return nil, errors.New("result id is required")
	}
	path := "/v1/results/" + url.PathEscape(trimmedID)
	q := url.Values{}
	if selectExpr != "" {
		q.Set("select", selectExpr)
	}
	if offset != 0 {
		q.Set("offset", strconv.Itoa(offset))
	}
	if maxBytes != 0 {
		q.Set("max_bytes", strconv.Itoa(maxBytes))
	}
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var resp resultcache.SliceResult
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, payload, out any) error {
	if strings.TrimSpace(c.socketPath) == "" {
		return errors.New("socket path is required")
	}
	var bodyReader io.Reader = http.NoBody
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("encode request %s %s: %w", method, path, err)
		}
		bodyReader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://unix"+path, bodyReader)
	if err != nil {
		return fmt.Errorf("build request %s %s: %w", method, path, err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("request %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()

	limit := maxHTTPResponseBytes
	if path == "/v1/sync" {
		limit = maxSyncResponseBytes
	}
	// One byte more tells an answer over the limit from one that just fits.
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(limit)+1))
	if err != nil {
		return fmt.Errorf("read response %s %s: %w", method, path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return &APIError{
			Method:     method,
			Path:       path,
			StatusCode: resp.StatusCode,
			Message:    decodeErrorMessage(body),
			Code:       decodeErrorCode(body),
		}
	}
	if len(body) > limit {
		return fmt.Errorf("%s %s: the daemon's answer is larger than %d MiB", method, path, limit>>20)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode response %s %s: %w", method, path, err)
	}
	return nil
}

// DialMCPOptions configures the HTTP/1.1 Upgrade request to GET /v1/mcp.
type DialMCPOptions struct {
	SocketPath string
	Mode       string
	Profile    string
	Cwd        string
	Version    string
}

// MCPConn wraps an upgraded Unix socket connection, draining any bytes buffered
// by the HTTP response reader before reading directly from the underlying net.Conn.
type MCPConn struct {
	conn net.Conn
	br   *bufio.Reader
}

type closeWriter interface {
	CloseWrite() error
}

// DialMCP connects to the daemon Unix socket, performs the GET /v1/mcp HTTP/1.1
// Upgrade handshake, clears the handshake deadline, and returns the raw MCP stream.
func DialMCP(ctx context.Context, opts DialMCPOptions) (*MCPConn, error) {
	if strings.TrimSpace(opts.SocketPath) == "" {
		return nil, fmt.Errorf("%w: socket path is required", ErrUpgradeFailed)
	}

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", opts.SocketPath)
	if err != nil {
		return nil, fmt.Errorf("dial mcp socket %s: %w", opts.SocketPath, err)
	}
	conn = localConn(conn)

	br, err := upgradeMCPConn(ctx, conn, opts)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &MCPConn{conn: conn, br: br}, nil
}

func upgradeMCPConn(ctx context.Context, conn net.Conn, opts DialMCPOptions) (*bufio.Reader, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		if err := conn.SetDeadline(time.Now().Add(defaultUpgradeTimeout)); err != nil {
			return nil, fmt.Errorf("set upgrade deadline: %w", err)
		}
	}
	// Interrupt blocked handshake I/O via AfterFunc so ctx.Err() is always populated
	// before conn.Read/Write unblocks (avoiding races with a parallel OS socket timer).
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})

	br, err := performUpgradeHandshake(ctx, conn, opts)
	if err != nil {
		stopCancel()
		if ctx.Err() != nil && !errors.Is(err, ErrUpgradeFailed) {
			return nil, ctx.Err()
		}
		return nil, err
	}

	if !stopCancel() {
		return nil, ctx.Err()
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, fmt.Errorf("clear upgrade deadline: %w", err)
	}
	return br, nil
}

func performUpgradeHandshake(ctx context.Context, conn net.Conn, opts DialMCPOptions) (*bufio.Reader, error) {
	req, err := buildUpgradeRequest(ctx, opts)
	if err != nil {
		return nil, err
	}
	if err := req.Write(conn); err != nil {
		return nil, fmt.Errorf("write upgrade request: %w", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		return nil, fmt.Errorf("read upgrade response: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if err := verifyUpgradeResponse(resp); err != nil {
		return nil, err
	}
	return br, nil
}

func buildUpgradeRequest(ctx context.Context, opts DialMCPOptions) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix/v1/mcp", http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("build upgrade request: %w", err)
	}
	req.Host = "unix"
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", UpgradeProtocol)
	if opts.Mode != "" {
		req.Header.Set(HeaderMode, opts.Mode)
	}
	if opts.Profile != "" {
		req.Header.Set(HeaderProfile, opts.Profile)
	}
	if opts.Cwd != "" {
		req.Header.Set(HeaderCwd, opts.Cwd)
	}
	if opts.Version != "" {
		req.Header.Set(HeaderVersion, opts.Version)
	}
	return req, nil
}

func verifyUpgradeResponse(resp *http.Response) error {
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponseBytes))
		msg := decodeErrorMessage(body)
		if resp.StatusCode == http.StatusConflict {
			return fmt.Errorf("%w: %w: status %d: %s", ErrUpgradeFailed, ErrVersionMismatch, resp.StatusCode, msg)
		}
		return fmt.Errorf("%w: status %d: %s", ErrUpgradeFailed, resp.StatusCode, msg)
	}
	upgrade := strings.TrimSpace(resp.Header.Get("Upgrade"))
	if !strings.EqualFold(upgrade, UpgradeProtocol) {
		return fmt.Errorf("%w: unexpected upgrade protocol %q", ErrUpgradeFailed, upgrade)
	}
	return nil
}

// Read drains any bytes buffered during the HTTP 101 handshake before reading
// directly from the underlying Unix socket connection.
func (c *MCPConn) Read(p []byte) (int, error) {
	if c.br != nil {
		if c.br.Buffered() > 0 {
			return c.br.Read(p)
		}
		c.br = nil
	}
	return c.conn.Read(p)
}

// Write writes raw JSON-RPC bytes to the underlying Unix socket connection.
func (c *MCPConn) Write(p []byte) (int, error) {
	return c.conn.Write(p)
}

// CloseWrite half-closes the write side of the underlying Unix socket connection.
func (c *MCPConn) CloseWrite() error {
	if cw, ok := c.conn.(closeWriter); ok {
		return cw.CloseWrite()
	}
	return nil
}

// Close closes the underlying Unix socket connection.
func (c *MCPConn) Close() error {
	return c.conn.Close()
}

func decodeErrorCode(body []byte) string {
	var errResp ErrorResponse
	_ = json.Unmarshal(body, &errResp) // a body that is not an ErrorResponse has no code
	return errResp.Code
}

func decodeErrorMessage(body []byte) string {
	var errResp ErrorResponse
	if err := json.Unmarshal(body, &errResp); err == nil && strings.TrimSpace(errResp.Error) != "" {
		return errResp.Error
	}
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return "empty error response"
	}
	return trimmed
}
