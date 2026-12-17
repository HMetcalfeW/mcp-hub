// Package daemon implements the mcp-hub local Unix domain socket server,
// flock-backed autostart coordination, passthrough MCP proxy, and UDS client.
package daemon

import (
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

	stateIdle = "idle"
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

// HealthResponse is returned by GET /v1/health.
type HealthResponse struct {
	Status        string `json:"status"`
	Version       string `json:"version"`
	PID           int    `json:"pid"`
	UptimeSeconds int64  `json:"uptime_seconds"`
}

// ServerStatus describes a single configured upstream server in GET /v1/servers.
type ServerStatus struct {
	Name        string   `json:"name"`
	Transport   string   `json:"transport"`
	Scope       string   `json:"scope"`
	Profiles    []string `json:"profiles,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	MaxInflight int      `json:"max_inflight"`
	State       string   `json:"state"`
	ToolCount   int      `json:"tool_count"`
	Inflight    int      `json:"inflight"`
	LastError   string   `json:"last_error,omitempty"`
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

// ErrorResponse is returned on HTTP 4xx/5xx API errors.
type ErrorResponse struct {
	Error string `json:"error"`
}

func versionsMismatch(daemonVersion, clientVersion string) bool {
	return daemonVersion != "" && clientVersion != "" && daemonVersion != clientVersion
}
