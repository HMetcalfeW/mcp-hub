// Package daemon implements the mcp-hub local Unix domain socket server,
// flock-backed autostart coordination, passthrough and meta MCP proxies,
// and UDS client.
package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
)

const (
	// UpgradeProtocol is the HTTP/1.1 Upgrade protocol token for MCP JSON-RPC framing.
	UpgradeProtocol = "mcp-jsonrpc"

	// HeaderMode selects the MCP proxy mode during /v1/mcp upgrade.
	HeaderMode = "X-Hub-Mode"
	// HeaderProfile selects an optional server profile during /v1/mcp upgrade.
	HeaderProfile = "X-Hub-Profile"
	// HeaderCwd conveys the client's working directory for session-scoped upstreams.
	HeaderCwd = "X-Hub-Cwd"
	// HeaderVersion conveys the client binary version for daemon compatibility checks.
	HeaderVersion = "X-Hub-Version"

	// ModePassthrough exposes upstream tools directly as <server>__<tool>.
	ModePassthrough = "passthrough"
	// ModeMeta exposes 4 static meta-tools backed by the catalog, policy, and output guardrails.
	ModeMeta = "meta"

	// StateAuthRequired indicates a server failed authentication and requires credentials or `hub login`.
	StateAuthRequired = "auth_required"
	// StateUntrusted indicates a repo-local server whose .mcp-hub.toml has not been trusted.
	StateUntrusted = "untrusted"

	stateIdle    = "idle"
	sourceGlobal = "global"
	sourceRepo   = "repo"
)

var (
	// ErrAlreadyRunning reports that another daemon already holds hubd.lock.
	ErrAlreadyRunning = errors.New("daemon already running")
	// ErrVersionMismatch reports that the running daemon version differs from the client version.
	ErrVersionMismatch = errors.New("daemon version mismatch")
	// ErrUpgradeFailed reports that the /v1/mcp HTTP/1.1 Upgrade handshake failed.
	ErrUpgradeFailed = errors.New("mcp upgrade failed")
)

// VersionMismatchError describes a mismatch between a running daemon and a client binary.
type VersionMismatchError struct {
	DaemonVersion string
	ClientVersion string
	DaemonPID     int
}

// Error formats an actionable mismatch message including the daemon PID when known.
func (e *VersionMismatchError) Error() string {
	if e.DaemonPID > 0 {
		return fmt.Sprintf(
			"daemon version %q (pid %d) does not match client version %q; restart the daemon",
			e.DaemonVersion, e.DaemonPID, e.ClientVersion,
		)
	}
	return fmt.Sprintf(
		"daemon version %q does not match client version %q; restart the daemon",
		e.DaemonVersion, e.ClientVersion,
	)
}

// Unwrap allows errors.Is(err, ErrVersionMismatch) checks.
func (e *VersionMismatchError) Unwrap() error {
	return ErrVersionMismatch
}

// APIError represents a non-200 HTTP response from the daemon Unix socket API.
type APIError struct {
	Method     string
	Path       string
	StatusCode int
	Message    string
	Code       string // ErrorResponse.Code
}

// Error preserves the exact legacy format: "<METHOD> <PATH> failed (status <CODE>): <MESSAGE>".
func (e *APIError) Error() string {
	if e == nil {
		return "daemon API error"
	}
	return fmt.Sprintf("%s %s failed (status %d): %s", e.Method, e.Path, e.StatusCode, e.Message)
}

// HealthResponse is returned by GET /v1/health.
type HealthResponse struct {
	Status         string `json:"status"`
	Version        string `json:"version"`
	PID            int    `json:"pid"`
	UptimeSeconds  int64  `json:"uptime_seconds"`
	HTTPListenAddr string `json:"http_listen_addr,omitempty"`
	HTTPTokenPath  string `json:"http_token_path,omitempty"`
}

// ServerStatus describes a single configured upstream server in GET /v1/servers.
type ServerStatus struct {
	Name        string   `json:"name"`
	Transport   string   `json:"transport"`
	URL         string   `json:"url,omitempty"`
	Auth        string   `json:"auth,omitempty"`
	Scope       string   `json:"scope"`
	Source      string   `json:"source,omitempty"` // "global" or "repo"
	Profiles    []string `json:"profiles,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	MaxInflight int      `json:"max_inflight"`
	State       string   `json:"state"`
	ToolCount   int      `json:"tool_count"`
	// Unmatched are the only_tools and hide_tools patterns that match no tool.
	Unmatched []string `json:"unmatched_patterns,omitempty"`
	Inflight  int      `json:"inflight"`
	LastError string   `json:"last_error,omitempty"`
}

// ServersResponse is returned by GET /v1/servers.
type ServersResponse struct {
	Servers []ServerStatus `json:"servers"`
}

// ReloadResponse is returned by POST /v1/reload.
type ReloadResponse struct {
	Status        string   `json:"status"`
	ServerCount   int      `json:"server_count"`
	EvictedShared []string `json:"evicted_shared,omitempty"`
}

// SyncRequest is the optional JSON body for POST /v1/sync.
type SyncRequest struct {
	Server string `json:"server,omitempty"`
	Cwd    string `json:"cwd,omitempty"`
}

// DiscoverRequest is the JSON body for POST /v1/tools/discover.
type DiscoverRequest struct {
	Query   string   `json:"query,omitempty"`
	Server  string   `json:"server,omitempty"`
	IDs     []string `json:"ids,omitempty"`
	Limit   int      `json:"limit,omitempty"`
	Profile string   `json:"profile,omitempty"`
	Cwd     string   `json:"cwd,omitempty"`
}

// ToolCallRequest is the JSON body for POST /v1/tools/call.
type ToolCallRequest struct {
	ID       string          `json:"id"`
	Args     json.RawMessage `json:"args,omitempty"`
	Tier     string          `json:"tier,omitempty"`
	Profile  string          `json:"profile,omitempty"`
	Cwd      string          `json:"cwd,omitempty"`
	MaxBytes int             `json:"max_bytes,omitempty"`
}

// ToolCallResponse is returned by POST /v1/tools/call.
type ToolCallResponse struct {
	ToolID            string `json:"tool_id"`
	Tier              string `json:"tier"`
	IsError           bool   `json:"is_error,omitempty"`
	Content           []any  `json:"content,omitempty"`
	StructuredContent any    `json:"structured_content,omitempty"`
	ResultID          string `json:"result_id,omitempty"`
	// UnlistedArguments are names the call used that the tool's schema does not
	// list, and ArgumentNote says so in words. Content holds only the server's.
	UnlistedArguments []string `json:"unlisted_arguments,omitempty"`
	ArgumentNote      string   `json:"argument_note,omitempty"`

	errorCode string
}

// CodeToolHidden is the ErrorResponse.Code of a call to a tool that only_tools or
// hide_tools removes.
const CodeToolHidden = "tool_hidden"

// ErrorResponse is returned on HTTP 4xx/5xx API errors.
type ErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code,omitempty"`
}

func versionsMismatch(daemonVersion, clientVersion string) bool {
	return daemonVersion != "" && clientVersion != "" && daemonVersion != clientVersion
}
