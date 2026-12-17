# Milestone 1 Implementation Plan — `mcp-hub` Core Daemon, Pool & Passthrough CLI

- **Repository:** `/Users/hunter/projects/mcp-hub` (`github.com/HMetcalfeW/mcp-hub`, Go 1.27.4)
- **Pinned dependencies:** `github.com/modelcontextprotocol/go-sdk v1.9.1`, `github.com/BurntSushi/toml v1.6.0`, `github.com/stretchr/testify v1.12.1`
- **Tooling:** `golangci-lint` v2.15.0, GNU Make 3.81 (macOS default)

---

## 1. Goal and Non-Goals

### Goal

Ship a working, single-binary local MCP multiplexer (`hub`) backed by an auto-started Unix-domain-socket daemon that manages `stdio` upstream MCP servers (`session` and `shared` scopes), proxies upstream tools in `passthrough` mode as `<server>__<tool>` over an upgraded HTTP/1.1 Unix socket (`api.sock`), and provides CLI server management (`add`, `rm`, `ls`, `version`, `daemon`, `stdio`) with full race-tested unit and end-to-end coverage (`>= 85.0%` total, `>= 80.0%` per exported function) and zero linter findings.

### Non-Goals (Deferred to Milestones 2–4)

- Meta-tools, BM25/identifier tool search, `catalog.json` index, and `result_id` response slicing (Milestone 2).
- `[policy]` runtime enforcement rules (only the `PolicyConfig` struct stub is defined in Milestone 1 for forward-compatible TOML decoding).
- Streamable HTTP / SSE upstream transports and OAuth (`hub login`) (Milestone 3).
- Repo-local configuration and `hub trust` approval workflow (Milestone 3/4).
- TypeScript / Python client SDKs (Milestone 4).
- Any TCP listener or remote network exposure (`api.sock` is local Unix domain socket only).
- Proxying MCP prompts, resources, roots, or sampling callbacks (Milestone 1 proxies tools only).

---

## 2. Architecture & Design

### 2.1 High-Level Data Flow

```text
  MCP Client (Claude Code / Cursor / Codex)
       │  stdin / stdout (newline-delimited JSON-RPC)
       ▼
  hub stdio [--mode passthrough] [--profile <p>]
       │  1. EnsureRunning via hubd.lock (flock autostart + stale sock cleanup + version check)
       │  2. HTTP/1.1 GET /v1/mcp (Connection: Upgrade, Upgrade: mcp-jsonrpc,
       │     X-Hub-Mode, X-Hub-Profile, X-Hub-Cwd, X-Hub-Version)
       │  3. 101 Switching Protocols -> raw bidirectional io.Copy (with half-close)
       ▼
  $RUNTIME_DIR/api.sock (0600 inside 0700 dir)
       │
       ▼
  hub daemon (internal/daemon)
       ├── GET  /v1/health   -> JSON {status, version, pid, uptime_seconds}
       ├── GET  /v1/servers  -> JSON {servers: [...]} (optional ?profile=)
       ├── POST /v1/reload   -> atomic config reload + evict changed/removed shared upstreams
       └── GET  /v1/mcp      -> Hijack net.Conn -> per-client mcp.Server over IOTransport
                                 (passthrough: registers <server>__<tool> via Server.AddTool)
                                      │
                                      ▼
                            Upstream Pool (internal/pool)
                               ├── shared upstreams  (keyed by server name; empty capabilities; no env forwarding)
                               └── session upstreams (keyed by sessionID+server; cmd.Dir=cwd; allowlisted env;
                                                      killed via -pgid on client disconnect)
```

### 2.2 Verified `go-sdk v1.9.1` & OS Constraints

Every builder MUST preserve these verified invariants:

1. **`Server.AddTool` only — never generic `mcp.AddTool`** (`mcp/tool.go:33`, `mcp/server.go:338-386`):
   - `ToolHandler` signature is `func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error)`.
   - `Server.AddTool` panics if `Tool.InputSchema == nil`, if `InputSchema` cannot remarshal to a JSON object, or if `"type"` is not `"object"`. It also panics if `Tool.OutputSchema` is a typed-nil `*jsonschema.Schema` or invalid JSON, or if `x-mcp-header` annotations are malformed.
   - Passthrough mode MUST normalize `InputSchema` before calling `Server.AddTool`, preserve valid `OutputSchema` and `Annotations` untouched, and wrap registration with a defensive recover so a malformed upstream tool is logged and skipped rather than crashing the daemon.
2. **`IOTransport` double-close guard** (`mcp/transport.go:521-530`):
   - `rwc.Close()` calls `Close()` on BOTH `Reader` and `Writer` and joins errors.
   - Hijacked UDS connections MUST use `&mcp.IOTransport{Reader: io.NopCloser(reader), Writer: conn}` (where `reader` drains any buffered bytes from `brw.Reader` first via `io.MultiReader` if `brw.Reader.Buffered() > 0`, else `conn` directly).
3. **Process-group `-pgid` cleanup** (`mcp/cmd.go:99,105`):
   - `CommandTransport.Close()` closes stdin, waits `TerminateDuration`, then signals only the direct child PID (`cmd.Process.Signal` / `cmd.Process.Kill`), leaving grandchildren alive.
   - `internal/pool` MUST set `cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}`, record `pgid := cmd.Process.Pid` after start, call `session.Close()` (ignoring expected `*exec.ExitError`), and explicitly signal `-pgid` (`SIGTERM`, brief poll for `ESRCH`, then `SIGKILL`) on BOTH normal teardown and failed-connect cleanup.
4. **Typed-nil `json.RawMessage` guard in `CallTool`** (`mcp/client.go:1240-1245`):
   - `CallToolParamsRaw.Arguments` is `json.RawMessage`. Passing a typed-nil `json.RawMessage(nil)` inside `any` bypasses `params.Arguments == nil` and marshals `"arguments": null`.
   - `internal/pool` MUST trim whitespace on `rawArgs`; if `len(trimmed) == 0` or `bytes.Equal(trimmed, []byte("null"))`, pass untyped `nil` as `CallToolParams.Arguments` so `go-sdk` sends `{}`.
5. **Client capabilities & protocol fallback** (`mcp/client.go:134-142, 315-380`):
   - `ClientOptions.Capabilities == nil` defaults to `{"roots":{"listChanged":true}}`. Explicitly pass `&mcp.ClientCapabilities{}` on `shared` upstreams (and on `session` upstreams in M1 since roots are not proxied).
   - `Client.Connect` defaults to `2026-07-28` (`server/discover`). While `go-sdk` falls back on a JSON-RPC error, legacy stdio servers that close stdout or crash on an unexpected `server/discover` before `initialize` will fail the first `Connect`. If attempt 1 started the subprocess (`cmd.Process != nil`) and handshake fails while `ctx.Err() == nil`, `internal/pool` MUST clean up `-pgid` and retry ONCE on a fresh subprocess with `&mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"}`. Do NOT retry spawn failures (`cmd.Process == nil`, e.g., binary not found).
6. **Single-lockfile `hubd.lock` autostart protocol (deadlock-free)**:
   - Invariant: `api.sock` is ONLY bound by a daemon while holding `LOCK_EX` on `hubd.lock`, and the daemon holds `LOCK_EX` until exit. Therefore, whenever any process holds `LOCK_EX` on `hubd.lock`, no live daemon owns `api.sock`.
   - `EnsureRunning` flow:
     1. Fast path: `GET /v1/health` on `api.sock`. If healthy, check daemon version against `ClientVersion` (return typed `*VersionMismatchError` on mismatch; return health on match).
     2. Slow path: ensure `runtimeDir` (`0700`), open `hubd.lock` (`0600`), attempt `syscall.Flock(fd, LOCK_EX|LOCK_NB)`.
        - If `EWOULDBLOCK`: a daemon is already starting or running — do NOT spawn; skip directly to step 3.
        - If acquired: no daemon is alive. Remove stale `api.sock` (if present), **unlock and close `hubd.lock`** immediately so the child daemon will not deadlock, then invoke `SpawnFunc(ctx)` (default: detached `exec.Command(os.Executable(), "daemon")` with `SysProcAttr{Setsid: true}`, `/dev/null` stdin/stdout, `hubd.log` `0600` stderr, `cmd.Process.Release()`).
     3. Poll `GET /v1/health` every `PollInterval` (50ms) until `StartTimeout` (5s) or `ctx.Done()`. Verify version match and return.
   - Inside `hub daemon`: acquire `LOCK_EX|LOCK_NB` on `hubd.lock` (if `EWOULDBLOCK`, return `ErrAlreadyRunning`), write PID for diagnostics, remove stale `api.sock`, `net.Listen("unix", sockPath)`, `os.Chmod(sockPath, 0o600)`, serve HTTP, and on shutdown remove `api.sock` and release lock.
7. **macOS 104-byte Unix socket `sun_path` limit**:
   - `t.TempDir()` on macOS frequently exceeds 104 bytes inside nested `t.Run` subtests, causing `bind: invalid argument`.
   - Every test creating a Unix domain socket MUST allocate its runtime dir with a short helper: `os.MkdirTemp("/tmp", "mcphub-*")` paired with `t.Cleanup(func() { _ = os.RemoveAll(dir) })`.
8. **HTTP/1.1 Upgrade & Hijack hygiene**:
   - `http.Server` sets `ReadHeaderTimeout: 10 * time.Second` (satisfies `gosec` G112) and no global `ReadTimeout`/`WriteTimeout`.
   - After `Hijack()`, immediately call `conn.SetDeadline(time.Time{})` so long-lived MCP sessions never time out.
   - Client `DialMCP` sets a handshake deadline from `ctx`, writes `GET /v1/mcp`, parses `http.ReadResponse(br, req)`, verifies `101 Switching Protocols` and `Upgrade: mcp-jsonrpc`, clears `conn.SetDeadline(time.Time{})`, and returns `*MCPConn` reading from `br` (preserving any bytes buffered after the 101 headers) and supporting `CloseWrite() error` for clean half-close on stdin EOF.
9. **Environment isolation (`shared` vs `session`)**:
   - Config `env` stores variable **names only** (`^[A-Za-z_][A-Za-z0-9_]*$`, rejecting `=` to prevent plaintext secrets in `config.toml`).
   - `scope = "shared"` forbids any `env` entries in BOTH `internal/config` validation and `internal/pool` (`ErrSharedEnvForbidden`).
   - `internal/pool` constructs subprocess `cmd.Env` from a minimal safe baseline (`PATH`, `HOME`, `USER`, `LOGNAME`, `TMPDIR`, `TEMP`, `TMP`, `SHELL`, `TERM`, `LANG`, `LC_ALL`, `LC_CTYPE`, `XDG_CONFIG_HOME`, `XDG_CACHE_HOME`, `XDG_DATA_HOME`, `XDG_RUNTIME_DIR`, `SSL_CERT_FILE`, `SSL_CERT_DIR`) plus (for `session` scope only) variables named in `spec.Env` resolved via `EnvLookup` (default `os.LookupEnv`). Unlisted host secrets never leak to upstreams.
10. **Profile matching semantics**:
    - `len(ServerConfig.Profiles) == 0`: active in default (`profile == ""`) AND every named profile.
    - `len(ServerConfig.Profiles) > 0`: active only when the requested `profile` is in `ServerConfig.Profiles` (excluded when `profile == ""`).
    - `hub ls` without `--profile` displays ALL configured servers (with their profiles column); `hub ls --profile <p>` filters via `MatchesProfile(p)`.

### 2.3 Shared Code & Playbook Standards

- **Logging:** `log/slog` everywhere; every log statement includes `"func", "<pkg>.<Func>"` (e.g., `"func", "daemon.handleMCP"`). Never log to `stdout` in `hub stdio`.
- **Style:** Early returns over nesting; keep functions single-responsibility (~50 lines max); comment only non-obvious *why*.
- **Linter hygiene:** Any intentional `gosec` exception in production code (`G204` subprocess exec, `G304` user config path read) MUST use a specific, explained `//nolint:gosec // G204: ...` comment (enforced by `nolintlint` + `nosec: true`). `_test.go` files exclude `gosec` in `.golangci.yml`.
- **Tests:** Table-driven with `t.Run`, `require` for preconditions, `assert` for claims, `t.Helper()` in helpers, `t.Cleanup()` for teardown.

---

## 3. Wave Dependency Graph & Work Packages

### 3.1 Wave Graph

```text
  Wave 1 (parallel)          Wave 2                 Wave 3
 ┌───────────────────┐
 │ WP1: tooling +    │─────┐
 │ internal/config   │     │   ┌──────────────────┐   ┌───────────────────────┐
 └───────────────────┘     ├──►│ WP3:             │──►│ WP4: cmd/hub +        │
 ┌───────────────────┐     │   │ internal/daemon  │   │ README.md + go.mod    │
 │ WP2:              │─────┘   └──────────────────┘   │ tidy + full E2E       │
 │ internal/pool     │                                └───────────────────────┘
 └───────────────────┘
```

### 3.2 Disjoint File Ownership Matrix

| WP | Wave | Depends On | Owned Files (Strictly Disjoint) |
|---|---|---|---|
| **WP1** | 1 | none | `.golangci.yml`, `.gitignore`, `Makefile`, `internal/config/config.go`, `internal/config/paths.go`, `internal/config/store.go`, `internal/config/config_test.go`, `internal/config/paths_test.go`, `internal/config/store_test.go` |
| **WP2** | 1 | none | `internal/pool/spec.go`, `internal/pool/proc.go`, `internal/pool/upstream.go`, `internal/pool/pool.go`, `internal/pool/mockserver_test.go`, `internal/pool/proc_test.go`, `internal/pool/pool_test.go` |
| **WP3** | 2 | WP1, WP2 | `internal/daemon/types.go`, `internal/daemon/lock.go`, `internal/daemon/client.go`, `internal/daemon/passthrough.go`, `internal/daemon/server.go`, `internal/daemon/lock_test.go`, `internal/daemon/client_test.go`, `internal/daemon/passthrough_test.go`, `internal/daemon/server_test.go` |
| **WP4** | 3 | WP1, WP3 | `cmd/hub/main.go`, `cmd/hub/daemon.go`, `cmd/hub/stdio.go`, `cmd/hub/manage.go`, `cmd/hub/main_test.go`, `cmd/hub/e2e_test.go`, `README.md`, `go.mod`, `go.sum` |

> **Wave 1 `go.sum` Pre-Flight Note:** `go.sum` currently records only the 3 top-level modules without transitive checksums. Neither WP1 nor WP2 may modify `go.mod`/`go.sum` in parallel. Before dispatching Wave 1, the orchestrator must populate transitive checksums once (e.g., `go get github.com/BurntSushi/toml@v1.6.0 github.com/modelcontextprotocol/go-sdk/mcp@v1.9.1 github.com/stretchr/testify/require@v1.12.1 github.com/stretchr/testify/assert@v1.12.1`), and **WP4** owns final `go mod tidy` so `make lint` (`go mod tidy -diff`) passes cleanly.

---

### 3.3 WP1 — Repo Tooling & `internal/config`

- **Wave:** 1 (runs in parallel with WP2)
- **Depends on:** none
- **Owned files:**
  - `.golangci.yml`
  - `.gitignore`
  - `Makefile`
  - `internal/config/config.go`
  - `internal/config/paths.go`
  - `internal/config/store.go`
  - `internal/config/config_test.go`
  - `internal/config/paths_test.go`
  - `internal/config/store_test.go`

#### Tooling Specification

1. **`.golangci.yml`** (`version: "2"`):
   - `linters.default: standard`
   - `linters.enable`: `bodyclose`, `copyloopvar`, `errcheck`, `errorlint`, `gocritic`, `gosec`, `govet`, `misspell`, `noctx`, `nolintlint`, `perfsprint`, `revive`, `staticcheck`, `thelper`, `testifylint`, `unconvert`, `unparam`, `usestdlibvars`.
   - `linters.settings`:
     - `gosec.config.global.nosec: true`
     - `govet`: `enable-all: true`, `disable: [fieldalignment, shadow]`
     - `thelper.tb.name: false`
     - `nolintlint`: `require-explanation: true`, `require-specific: true`
   - `linters.exclusions.rules`: exclude `gosec` on `_test\.go`.
   - `formatters`: `enable: [gofmt, goimports]` with `goimports.local-prefixes: [github.com/HMetcalfeW/mcp-hub]`.
2. **`Makefile`** (GNU Make 3.81 compatible):
   - `.DEFAULT_GOAL := help`, `.PHONY: help build fmt lint test clean`
   - `VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)`
   - `help`: awk target listing matching Hunter's `drydock/Makefile` convention.
   - `build`: `mkdir -p bin && go build -ldflags "-X main.Version=$(VERSION)" -o bin/hub ./cmd/hub` and `go build ./...`.
   - `fmt`: `golangci-lint fmt`
   - `lint`: check `golangci-lint` on PATH (exit 1 with install hint if missing), `go mod tidy -diff`, `golangci-lint run`.
   - `test`: `go test -race -count=1 -coverprofile=coverage.out ./...` followed by `awk` coverage check failing if total `< 85.0%`.
   - `clean`: `rm -rf bin coverage.out`
3. **`.gitignore`**: `/bin/`, `coverage.out`, `.DS_Store`.

#### Go Interface & Type Contracts (`package config`)

```go
package config

const (
	TransportStdio     = "stdio"
	ScopeSession       = "session"
	ScopeShared        = "shared"
	DefaultMaxInflight = 8
	MaxServerNameLen   = 64

	EnvConfigPath = "MCP_HUB_CONFIG"
	EnvRuntimeDir = "MCP_HUB_RUNTIME_DIR"
)

var (
	ErrNotFound      = errors.New("server not found")
	ErrAlreadyExists = errors.New("server already exists")
	ErrInvalidConfig = errors.New("invalid config")
	ErrInvalidServer = errors.New("invalid server config")
)

type Config struct {
	Policy  PolicyConfig            `toml:"policy"`
	Servers map[string]ServerConfig `toml:"servers"`
}

// PolicyConfig is stubbed for Milestone 2 policy and budget controls.
type PolicyConfig struct{}

type ServerConfig struct {
	Transport   string   `toml:"transport"`
	Command     string   `toml:"command,omitempty"`
	Args        []string `toml:"args,omitempty"`
	URL         string   `toml:"url,omitempty"`
	Scope       string   `toml:"scope,omitempty"`
	Profiles    []string `toml:"profiles,omitempty"`
	Tags        []string `toml:"tags,omitempty"`
	Env         []string `toml:"env,omitempty"`
	MaxInflight int      `toml:"max_inflight,omitempty"`
}

// Paths (internal/config/paths.go)
func ConfigPath() (string, error)               // MCP_HUB_CONFIG -> $XDG_CONFIG_HOME/mcp-hub/config.toml -> ~/.config/mcp-hub/config.toml
func RuntimeDir() (string, error)               // MCP_HUB_RUNTIME_DIR -> $XDG_RUNTIME_DIR/mcp-hub -> ~/Library/Caches/mcp-hub (darwin) -> $TMPDIR/mcp-hub-<uid>
func SocketPath(runtimeDir string) string       // filepath.Join(runtimeDir, "api.sock")
func LockPath(runtimeDir string) string         // filepath.Join(runtimeDir, "hubd.lock")
func LogPath(runtimeDir string) string          // filepath.Join(runtimeDir, "hubd.log")

// Validation & Helpers (internal/config/config.go)
func Default() *Config
func ValidateServerName(name string) error
func ValidateServer(name string, srv ServerConfig) error
func (s ServerConfig) Normalized() ServerConfig // fills defaults: transport="stdio", scope="session" (for stdio), max_inflight=8
func (s ServerConfig) MatchesProfile(profile string) bool
func (c *Config) Validate() error
func (c *Config) AddServer(name string, srv ServerConfig) error
func (c *Config) RemoveServer(name string) error
func (c *Config) SortedServerNames() []string
func (c *Config) Clone() *Config

// Atomic Store (internal/config/store.go)
func Load(path string) (*Config, error)                              // missing file -> empty Config; rejects unknown TOML keys
func Save(path string, cfg *Config) error                            // validates, mkdir 0700, CreateTemp in same dir, chmod 0600, encode, sync, close, rename
func Update(path string, fn func(*Config) error) (*Config, error)    // flock sibling <path>.lock around Load -> fn -> Save
```

#### Key Validation Rules

- `ValidateServerName`: non-empty, `<= 64` chars, matches `^[a-zA-Z0-9][a-zA-Z0-9._-]*$`, must NOT contain `"__"`.
- `ValidateServer`:
  - Reject `MaxInflight < 0` before applying default `8`.
  - `Transport`: `""` defaults to `"stdio"`; any value other than `"stdio"` fails with `ErrInvalidServer` (clearly noting Milestone 1 supports `stdio` only).
  - For `stdio`: `Command` must be non-empty (and non-whitespace); `URL` must be empty.
  - `Scope`: `""` defaults to `"session"`; must be `"session"` or `"shared"`.
  - `Env`: every item must match `^[A-Za-z_][A-Za-z0-9_]*$` (rejects `KEY=VAL`, empty strings, duplicates). If effective `Scope == "shared"` and `len(Env) > 0`, fail with `ErrInvalidServer`.
  - `Profiles` & `Tags`: reject empty or whitespace-only entries.
- `Load`: rejects undecoded TOML keys (`md.Undecoded()`) wrapping `ErrInvalidConfig`, applies `Normalized()` to each server entry, and validates the whole config.

#### Required Tests (WP1)

- **Positive:** default empty config when file missing; full TOML round-trip (`Save` -> `Load`) preserving `Policy`, `Servers`, `Args`, `Profiles`, `Tags`, `Env`, `MaxInflight`; file mode `0600` and parent dir `0700` verified; atomic overwrite leaves no `.config.toml.tmp-*` files; `Update` concurrent serialization; `MatchesProfile` (unprofiled matches default + named, profiled matches only listed); `Clone` deep-copy isolation; `SortedServerNames`; `ConfigPath` & `RuntimeDir` override precedence (`MCP_HUB_*`, `XDG_*`, platform default).
- **Negative:** unknown TOML keys; malformed TOML syntax; invalid server names (empty, `>64`, leading `-`, spaces, containing `__`); unsupported transport (`http`, `sse`, `bogus`); empty/whitespace command; non-empty `url` with `stdio`; invalid scope; `shared` scope with `env`; `env` containing `=` (plaintext secret guard) or invalid identifier or duplicate; negative `max_inflight`; empty profile/tag entries; `AddServer` duplicate (`ErrAlreadyExists`); `RemoveServer` missing (`ErrNotFound`); `Save` rejects invalid config without writing file.

#### Acceptance Command (WP1)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/config && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/config/...
```

---

### 3.4 WP2 — `internal/pool` (Upstream Stdio Process Pool)

- **Wave:** 1 (runs in parallel with WP1; **ZERO import of `internal/config`**)
- **Depends on:** none
- **Owned files:**
  - `internal/pool/spec.go`
  - `internal/pool/proc.go`
  - `internal/pool/upstream.go`
  - `internal/pool/pool.go`
  - `internal/pool/mockserver_test.go`
  - `internal/pool/proc_test.go`
  - `internal/pool/pool_test.go`

#### Go Interface & Type Contracts (`package pool`)

```go
package pool

const (
	ScopeSession          = "session"
	ScopeShared           = "shared"
	DefaultMaxInflight    = 8
	LegacyProtocolVersion = "2025-11-25"

	StateRunning = "running"
	StateStopped = "stopped"
	StateError   = "error"
)

var (
	ErrPoolClosed         = errors.New("pool closed")
	ErrInvalidSpec        = errors.New("invalid upstream spec")
	ErrSharedEnvForbidden = errors.New("shared scope forbids forwarded env vars")
	ErrUpstreamClosed     = errors.New("upstream closed")
)

// UpstreamSpec is self-contained with zero dependency on internal/config.
type UpstreamSpec struct {
	Name        string
	Command     string
	Args        []string
	Scope       string   // "session" (default) or "shared"
	Env         []string // Allowed env var names; MUST be empty when Scope == "shared"
	MaxInflight int      // <= 0 defaults to DefaultMaxInflight (8)
}

func (s UpstreamSpec) Normalized() UpstreamSpec
func (s UpstreamSpec) Validate() error
func (s UpstreamSpec) Equal(other UpstreamSpec) bool

type Options struct {
	Logger            *slog.Logger
	ClientInfo        *mcp.Implementation          // default: {Name: "mcp-hub", Version: "dev"}
	ConnectTimeout    time.Duration                // default: 15s
	ListToolsTimeout  time.Duration                // default: 15s
	TerminateDuration time.Duration                // default: 3s
	EnvLookup         func(string) (string, bool)  // default: os.LookupEnv
	StderrWriter      func(serverName string) io.Writer // optional override; default bounded slog line writer
}

type UpstreamStatus struct {
	Name      string
	Scope     string
	State     string
	ToolCount int
	Inflight  int
	LastError string
}

type Pool struct { /* unexported fields */ }

func New(opts Options) *Pool
func (p *Pool) Acquire(ctx context.Context, sessionID, cwd string, spec UpstreamSpec) (*Upstream, error)
func (p *Pool) ReleaseSession(ctx context.Context, sessionID string) error
func (p *Pool) EvictShared(ctx context.Context, serverName string) error
func (p *Pool) Status() []UpstreamStatus
func (p *Pool) Close(ctx context.Context) error

type Upstream struct { /* unexported fields */ }

func (u *Upstream) Name() string
func (u *Upstream) Scope() string
func (u *Upstream) Tools() []*mcp.Tool
func (u *Upstream) RefreshTools(ctx context.Context) ([]*mcp.Tool, error)
func (u *Upstream) CallTool(ctx context.Context, toolName string, rawArgs json.RawMessage) (*mcp.CallToolResult, error)
func (u *Upstream) SpecEqual(spec UpstreamSpec) bool
func (u *Upstream) Inflight() int
func (u *Upstream) Healthy() bool
func (u *Upstream) Close() error
```

#### Behavioral Specifications

1. **Subprocess setup (`proc.go`)**:
   - `exec.Command(spec.Command, spec.Args...)` (with audited `//nolint:gosec // G204: command and args come from configured upstream spec`).
   - `cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}`.
   - If `spec.Scope == ScopeSession && cwd != ""`, set `cmd.Dir = cwd`. Never set `cmd.Dir` to client `cwd` for `ScopeShared`.
   - `cmd.Env = buildEnv(spec, envLookup)`: sanitized baseline env keys + (only if `ScopeSession`) keys listed in `spec.Env` that exist in `envLookup`.
   - `cmd.Stderr`: mutex-protected bounded line logger (writes debug lines via `slog` with `"func", "pool.stderrWriter"`, keeps ring buffer of last 4 KiB so failed-connect errors include stderr tail).
2. **Connect & Legacy Protocol Fallback (`upstream.go`)**:
   - Create `mcp.NewClient(clientInfo, &mcp.ClientOptions{Logger: logger, Capabilities: &mcp.ClientCapabilities{}})` — explicitly sets empty `&mcp.ClientCapabilities{}` (disables `roots`).
   - Attempt 1: `connectOnce(connectCtx, spec, cwd, nil)` using `&mcp.CommandTransport{Command: cmd, TerminateDuration: opts.TerminateDuration}`.
   - If Attempt 1 fails:
     - If `cmd.Process == nil` (spawn failed — e.g., binary not found / bad `Dir`), return error immediately without retry.
     - Kill process group `-pgid` cleanly.
     - If `ctx.Err() != nil`, return error immediately.
     - Log fallback at `Warn` with `"func", "pool.connectUpstream"`, then retry ONCE with `&mcp.ClientSessionOptions{ProtocolVersion: LegacyProtocolVersion}` (`"2025-11-25"`).
     - On Attempt 2 failure, kill `-pgid` and return wrapped error with stderr tail.
3. **Paginated `Tools` Drain (`upstream.go`)**:
   - If `initRes := session.InitializeResult(); initRes != nil && initRes.Capabilities != nil && initRes.Capabilities.Tools == nil`, store empty tool slice.
   - Otherwise drain `for t, err := range session.Tools(listCtx, nil)` under `ListToolsTimeout`. On any error, close session + kill `-pgid` and fail `Acquire`.
4. **`CallTool` Concurrency & Safety (`upstream.go`)**:
   - Acquire slot from `u.sem` (`make(chan struct{}, maxInflight)`) via `select` over `u.sem <- struct{}{}`, `<-ctx.Done()`, `<-u.done`. Track active count with `atomic.Int64`.
   - No mutex held during RPC -> concurrent calls up to `max_inflight` execute without head-of-line blocking.
   - Normalize `rawArgs`: trim whitespace; if empty or `"null"`, set `args = nil` (untyped); else `args = json.RawMessage(trimmed)`.
   - Call `u.session.CallTool(ctx, &mcp.CallToolParams{Name: toolName, Arguments: args})` **exactly once** — NEVER auto-retry.
5. **Process-Group Teardown (`proc.go` + `upstream.go`)**:
   - `Upstream.Close()` (via `sync.Once`): mark closed, close `u.done`, call `session.Close()` (if `errors.As(err, &exitErr)` for `*exec.ExitError`, treat as expected exit and log at Debug), then call `killProcessGroup(pgid, terminateDuration)`:
     - Send `syscall.Kill(-pgid, syscall.SIGTERM)`.
     - If not `ESRCH`, poll `syscall.Kill(-pgid, 0)` every 25ms up to `terminateDuration`; if still alive, send `syscall.Kill(-pgid, syscall.SIGKILL)`.
     - Ignore `syscall.ESRCH`.
   - Background monitor goroutine runs `session.Wait()`, marks `healthy = false`, closes `u.done`, and triggers optional `onExit` callback (which removes a dead shared upstream from `Pool.shared` only if pointer-equal). `Close()` waits for the monitor goroutine to return (zero goroutine leaks under `-race`).
6. **Pool Concurrency (`pool.go`)**:
   - Singleflight map (`starting map[string]*pendingStart`) for `ScopeShared` so concurrent `Acquire` calls for the same shared server spawn only one subprocess. Never hold `p.mu` while starting or closing subprocesses.
   - `ScopeSession` requires non-empty `sessionID` (reject empty `sessionID` with `ErrInvalidSpec`).
   - `ReleaseSession` removes all upstreams for `sessionID` from the map under lock, then closes them concurrently outside the lock.

#### Required Tests (WP2)

Use `TestMain` in `mockserver_test.go` triggered by `MCP_HUB_POOL_TEST_HELPER` to run real stdio MCP servers in-process from the compiled test binary:
- **Mock modes:** `normal` (paginated `PageSize: 2` with 5 tools, echoes `cwd`, selected env vars, raw args JSON, and records client capabilities received during initialize), `slow` (sleeps on tool call to verify concurrency + semaphore + cancellation), `legacy` (immediately exits/closes stdout on `server/discover`, succeeds on `initialize` `2025-11-25`), `grandchild` (spawns a background child `sleep 30` in its process group and prints grandchild PID so tests assert `syscall.Kill(grandchildPID, 0) == ESRCH` after `Close()`!), `crash` (exits on first tool call without retrying), `hang-tools` (blocks on `tools/list` to test `ListToolsTimeout`).
- **Positive:** shared upstream reused across 2 session IDs (same server PID) and advertises empty client capabilities `{}` (no `roots`); singleflight concurrent `Acquire` spawns only 1 shared subprocess; session upstream sets `cmd.Dir = cwd` and forwards ONLY allowlisted `spec.Env` vars (host unlisted secrets NOT visible); paginated `Tools()` drains all 5 tools across 3 pages; `CallTool` with nil, empty, whitespace, and `"null"` `json.RawMessage` never sends `"arguments": null`; concurrent `CallTool` up to `max_inflight` runs in parallel (no head-of-line blocking) and blocks caller `N+1` until a slot frees; legacy server falls back to `"2025-11-25"` and succeeds; `ReleaseSession` kills session upstreams AND their grandchildren (`-pgid`) while leaving shared upstreams alive; `EvictShared` tears down shared upstream cleanly; `Status()` reports live tool counts and inflight counts; `RefreshTools` updates tools; `Pool.Close` tears down everything with zero leaks.
- **Negative:** `ScopeShared` with non-empty `Env` -> `ErrSharedEnvForbidden`; invalid spec (missing name/command, bad scope, invalid env var, empty sessionID for session scope) -> `ErrInvalidSpec`; non-existent binary fails fast without legacy retry; `ListToolsTimeout` cancels hanging `tools/list` and kills `-pgid`; `CallTool` context cancellation while waiting on full semaphore returns `context.Canceled`/`DeadlineExceeded`; crashed upstream during `CallTool` returns error and is **never retried** (call count == 1), and next `Acquire` spawns a healthy replacement; `Acquire` after `Pool.Close` returns `ErrPoolClosed`; `CallTool` on closed upstream returns `ErrUpstreamClosed`.

#### Acceptance Command (WP2)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/pool && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/pool/...
```

---

### 3.5 WP3 — `internal/daemon` (UDS HTTP/1.1 Server, Flock Autostart, Passthrough Proxy, UDS Client)

- **Wave:** 2
- **Depends on:** WP1 (`internal/config`), WP2 (`internal/pool`)
- **Owned files:**
  - `internal/daemon/types.go`
  - `internal/daemon/lock.go`
  - `internal/daemon/client.go`
  - `internal/daemon/passthrough.go`
  - `internal/daemon/server.go`
  - `internal/daemon/lock_test.go`
  - `internal/daemon/client_test.go`
  - `internal/daemon/passthrough_test.go`
  - `internal/daemon/server_test.go`

#### Go Interface & Type Contracts (`package daemon`)

```go
package daemon

const (
	UpgradeProtocol = "mcp-jsonrpc"

	HeaderMode    = "X-Hub-Mode"
	HeaderProfile = "X-Hub-Profile"
	HeaderCwd     = "X-Hub-Cwd"
	HeaderVersion = "X-Hub-Version"

	ModePassthrough = "passthrough"
)

var (
	ErrAlreadyRunning  = errors.New("daemon already running")
	ErrVersionMismatch = errors.New("daemon version mismatch")
	ErrUpgradeFailed   = errors.New("mcp upgrade failed")
)

type VersionMismatchError struct {
	DaemonVersion string
	ClientVersion string
	DaemonPID     int
}

func (e *VersionMismatchError) Error() string
func (e *VersionMismatchError) Unwrap() error // returns ErrVersionMismatch

// Wire DTOs (internal/daemon/types.go)
type HealthResponse struct {
	Status        string `json:"status"`
	Version       string `json:"version"`
	PID           int    `json:"pid"`
	UptimeSeconds int64  `json:"uptime_seconds"`
}

type ServerStatus struct {
	Name        string   `json:"name"`
	Transport   string   `json:"transport"`
	Scope       string   `json:"scope"`
	Profiles    []string `json:"profiles,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	MaxInflight int      `json:"max_inflight"`
	State       string   `json:"state"` // "running", "idle", "stopped", "error"
	ToolCount   int      `json:"tool_count"`
	Inflight    int      `json:"inflight"`
	LastError   string   `json:"last_error,omitempty"`
}

type ServersResponse struct {
	Servers []ServerStatus `json:"servers"`
}

type ReloadResponse struct {
	Status        string   `json:"status"`
	ServerCount   int      `json:"server_count"`
	EvictedShared []string `json:"evicted_shared,omitempty"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

// Daemon Server (internal/daemon/server.go)
type Options struct {
	RuntimeDir string
	ConfigPath string
	Version    string
	Logger     *slog.Logger
	PoolOpts   pool.Options
}

type Daemon struct { /* unexported fields */ }

func New(opts Options) (*Daemon, error)
func (d *Daemon) Run(ctx context.Context) error
func (d *Daemon) Ready() <-chan struct{}

// Lock & Autostart (internal/daemon/lock.go)
type Lock struct { /* unexported fields */ }

func AcquireDaemonLock(runtimeDir string) (*Lock, error) // mkdir 0700, chmod 0700, flock LOCK_EX|LOCK_NB on hubd.lock (0600), write PID
func (l *Lock) Release() error

type EnsureOptions struct {
	RuntimeDir    string
	ConfigPath    string
	ClientVersion string
	Logger        *slog.Logger
	SpawnFunc     func(ctx context.Context) error // default: detached exec.Command(os.Executable(), "daemon")
	StartTimeout  time.Duration                   // default: 5s
	PollInterval  time.Duration                   // default: 50ms
}

func EnsureRunning(ctx context.Context, opts EnsureOptions) (*HealthResponse, error)
func DefaultSpawnFunc(runtimeDir string) func(ctx context.Context) error

// UDS Client & Upgraded MCP Connection (internal/daemon/client.go)
type Client struct { /* unexported fields */ }

func NewClient(socketPath string) *Client
func (c *Client) Health(ctx context.Context) (*HealthResponse, error)
func (c *Client) Servers(ctx context.Context, profile string) (*ServersResponse, error)
func (c *Client) Reload(ctx context.Context) (*ReloadResponse, error)

type DialMCPOptions struct {
	SocketPath string
	Mode       string
	Profile    string
	Cwd        string
	Version    string
}

// MCPConn wraps an upgraded Unix socket connection, draining any bytes buffered
// by the HTTP response reader before reading directly from the underlying net.Conn.
type MCPConn struct { /* unexported fields */ }

func DialMCP(ctx context.Context, opts DialMCPOptions) (*MCPConn, error)
func (c *MCPConn) Read(p []byte) (int, error)
func (c *MCPConn) Write(p []byte) (int, error)
func (c *MCPConn) CloseWrite() error
func (c *MCPConn) Close() error
```

#### Behavioral Specifications

1. **HTTP Endpoints (`server.go`)**:
   - `GET /v1/health`: returns `200 OK` with `HealthResponse` (`Status: "ok"`, `Version`, `PID`, `UptimeSeconds`). Non-GET -> `405`.
   - `GET /v1/servers`: reads active config snapshot + `pool.Status()` + last-error map, applies optional `?profile=` query filter via `MatchesProfile`, returns sorted `ServersResponse`. Non-GET -> `405`.
   - `POST /v1/reload`: loads `ConfigPath` via `config.Load`; if invalid, returns `400 Bad Request` (`ErrorResponse`) and keeps the existing valid config untouched. Otherwise evicts any `shared` server removed or whose `UpstreamSpec` changed (`pool.EvictShared`), swaps active config under `RWMutex`, returns `200 OK` (`ReloadResponse`). Non-POST -> `405`.
   - `GET /v1/mcp`:
     - Non-GET -> `405`.
     - Validate `Connection` contains token `upgrade` (case-insensitive) and `Upgrade` equals `mcp-jsonrpc` (case-insensitive); else `426 Upgrade Required` with `Upgrade: mcp-jsonrpc` header and `ErrorResponse`.
     - Read `X-Hub-Mode` (default `passthrough` if empty); reject any value other than `passthrough` with `400 Bad Request` and `ErrorResponse`.
     - Read `X-Hub-Version`; if both daemon and client versions are non-empty and differ, return `409 Conflict` with `ErrorResponse`.
     - Hijack via `http.Hijacker`, clear deadline (`conn.SetDeadline(time.Time{})`), write `HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: mcp-jsonrpc\r\n\r\n` and `brw.Flush()`.
     - Track session in `d.sessionWG` and launch/run passthrough session on the hijacked connection.
2. **Passthrough Session (`passthrough.go`)**:
   - Mint unique `sessionID`, defer `d.pool.ReleaseSession(teardownCtx, sessionID)` with a fresh 5s background context so teardown always completes even on cancellation.
   - Snapshot config, filter by `profile` (`MatchesProfile`), sort server names, and acquire matching upstreams in parallel. Record per-server acquisition errors without aborting healthy upstreams.
   - Build per-client `mcp.NewServer(&mcp.Implementation{Name: "mcp-hub", Version: d.version}, &mcp.ServerOptions{Logger: logger, Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}})`.
   - For each connected upstream and each tool in `upstream.Tools()`:
     - Build cloned `*mcp.Tool`:
       - `Name: serverName + "__" + orig.Name`
       - `Title: orig.Title`, `Description: orig.Description`, `Icons: orig.Icons`, `Meta: orig.Meta`
       - `InputSchema: normalizeInputSchema(orig.InputSchema)` (nil, typed-nil `*jsonschema.Schema`, non-object, or missing `"type": "object"` -> normalized `map[string]any` with `"type": "object"`, preserving all other schema keys intact!)
       - `OutputSchema: sanitizeOutputSchema(orig.OutputSchema)` (preserves valid `OutputSchema` untouched; clears only typed-nil `*jsonschema.Schema` that would panic `Server.AddTool`)
       - `Annotations: orig.Annotations` (preserved untouched)
     - Register via `mcpServer.AddTool(proxied, handler)` (NEVER generic `mcp.AddTool`), guarded by a small `safeAddTool` recover helper.
     - Handler extracts `req.Params.Arguments` (`json.RawMessage`) and calls `upstream.CallTool(callCtx, orig.Name, rawArgs)` directly.
   - Construct transport:
     ```go
     var reader io.Reader = conn
     if n := brw.Reader.Buffered(); n > 0 {
         reader = io.MultiReader(io.LimitReader(brw.Reader, int64(n)), conn)
     }
     transport := &mcp.IOTransport{Reader: io.NopCloser(reader), Writer: conn}
     ```
   - Run `mcpServer.Run(sessionCtx, transport)`.
3. **Graceful Shutdown (`server.go`)**:
   - On `ctx.Done()`: cancel `sessionCtx`, call `httpServer.Shutdown` (5s timeout), close active hijacked conns, wait `sessionWG.Wait()`, call `pool.Close`, remove `api.sock`, release `hubd.lock`.

#### Required Tests (WP3)

Use short `/tmp/mcphub-*` dirs and a `TestMain` mock stdio MCP server helper (or reuse mock helper pattern inside `internal/daemon`) returning tools with: (a) valid schema + `OutputSchema` + `Annotations`, (b) `nil` `InputSchema`, (c) `InputSchema` missing `"type": "object"`, (d) tool returning `IsError: true` and structured output.
- **Positive:** runtime dir created `0700`, `api.sock` mode `0600`; `GET /v1/health`, `GET /v1/servers` (unfiltered + `?profile=`), `POST /v1/reload` (evicts changed/removed shared server, keeps unchanged shared server); `AcquireDaemonLock` + `Release`; stale `api.sock` cleaned up on startup and autostart; `EnsureRunning` fast-path (already running) + slow-path (autostart via mock `SpawnFunc`) + concurrent race (10 goroutines call `EnsureRunning` concurrently -> single daemon wins); `DialMCP` + `mcp.Client` over `*MCPConn` lists `<server>__<tool>` tools with normalized `InputSchema`, untouched `OutputSchema` and `Annotations`, invokes tools with args & empty/nil args, preserves `IsError` & `StructuredContent`; client disconnect tears down `session`-scoped upstream while keeping `shared`-scoped upstream alive; graceful daemon shutdown closes active sessions and removes `api.sock`.
- **Negative:** second `AcquireDaemonLock` returns `ErrAlreadyRunning`; `EnsureRunning` detects daemon version mismatch -> `*VersionMismatchError` (`errors.Is(err, ErrVersionMismatch)`); `EnsureRunning` timeout when `SpawnFunc` fails to bring up health; `GET /v1/mcp` missing Upgrade headers -> `426`; unknown `X-Hub-Mode: bogus` -> `400`; mismatched `X-Hub-Version` -> `409`; wrong HTTP methods (`POST /v1/health`, `GET /v1/reload`, `POST /v1/mcp`) -> `405`; `POST /v1/reload` with broken TOML returns `400` and preserves previously active config; failing upstream does not crash healthy upstreams and surfaces `state: "error"` + `last_error` in `/v1/servers`; `normalizeInputSchema` handles nil, typed-nil `*jsonschema.Schema`, non-object JSON (`"string"`/`[]`), and missing `"type"` without panicking `Server.AddTool`.

#### Acceptance Command (WP3)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/daemon && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/daemon/...
```

---

### 3.6 WP4 — `cmd/hub`, `README.md`, `go.mod`/`go.sum` Tidy & Full E2E Suite

- **Wave:** 3
- **Depends on:** WP1 (`internal/config`), WP3 (`internal/daemon`)
- **Owned files:**
  - `cmd/hub/main.go`
  - `cmd/hub/daemon.go`
  - `cmd/hub/stdio.go`
  - `cmd/hub/manage.go`
  - `cmd/hub/main_test.go`
  - `cmd/hub/e2e_test.go`
  - `README.md`
  - `go.mod`
  - `go.sum`

#### CLI Specification (`package main`, pure stdlib `flag`)

```go
var Version = "dev" // overridden via -ldflags "-X main.Version=..."

type appIO struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
}

func run(ctx context.Context, args []string, io appIO) int
```

| Subcommand | Flags & Arguments | Behavior & Output Paths |
|---|---|---|
| `hub daemon` | `[--log-level debug\|info\|warn\|error]` | Runs `daemon.New` + `d.Run(sigCtx)` in foreground until `SIGINT`/`SIGTERM`. Logs structured `slog` with `"func"` to `stderr`. Returns exit 1 if `ErrAlreadyRunning` or fatal error. |
| `hub stdio` | `[--mode passthrough] [--profile <name>]` | Calls `daemon.EnsureRunning` (autostarting detached `hub daemon` + checking version), dials `GET /v1/mcp` with `mode`, `profile`, `cwd`, `Version`, bridges `stdin`/`stdout` <-> `*daemon.MCPConn` with half-close (`CloseWrite` on stdin EOF). Never writes logs to `stdout`. |
| `hub add` | `<name> [--transport stdio] [--scope session\|shared] [--profile <p>]... [--tag <t>]... [--env <VAR>]... [--max-inflight <N>] -- <cmd> [args...]` | Supports `<name>` either before or after flags. Persists via `config.Update`. Best-effort `POST /v1/reload` if `api.sock` is reachable (ignores unreachable daemon; warns on reload error). Prints `added server <name> (<transport>, scope=<scope>)\n`. |
| `hub rm` | `<name>` | Removes server via `config.Update`. Best-effort `POST /v1/reload`. Prints `removed server <name>\n`. |
| `hub ls` | `[--json] [--profile <name>]` | Queries `GET /v1/servers` if daemon is running; falls back to `config.Load` (`state: "stopped"`) if daemon is not running. Supports human `text/tabwriter` table (or `no servers configured\n`) AND `--json` (`ServersResponse`). |
| `hub version` | `[--json]` | Prints `hub <Version>\n` (text) or `{"version":"<Version>"}\n` (`--json`). |
| `hub help` / `-h` / `--help` | none | Prints usage to `stdout` (exit 0). Unknown subcommand prints error + usage to `stderr` (exit 2). |

#### `README.md` Specification

Concise developer documentation covering:
- Overview & Milestone 1 architecture (`hub`, `api.sock`, `session` vs `shared` scopes).
- Build (`make build`) & CLI usage (`add`, `rm`, `ls`, `stdio`, `daemon`, `version`).
- Global config example (`~/.config/mcp-hub/config.toml`), env-name allowlist rule, and profile matching semantics.
- Example MCP client configuration (`hub stdio --mode passthrough`).
- Development commands (`make fmt`, `make lint`, `make test`).

#### Required Tests (WP4)

1. **Unit tests (`cmd/hub/main_test.go`)** — testing `run(...)` in-process across EVERY output path:
   - `version` (text + `--json`), `help` / `-h` / unknown subcommand (exit 2).
   - `add` (name-before-flags AND flags-before-name, repeated `--profile`/`--tag`/`--env`, `--max-inflight`, `--scope shared`) + negative cases (missing name, missing `-- <cmd>`, invalid `--env KEY=SECRET`, `--scope shared --env FOO`, duplicate name, unsupported `--transport http`).
   - `rm` (existing server, missing server, missing arg).
   - `ls` across ALL 4 output paths: (a) daemon stopped + table, (b) daemon stopped + `--json`, (c) daemon running + table + `--profile`, (d) daemon running + `--json`, plus empty config (`no servers configured`).
   - `daemon` invalid `--log-level`, already-running error.
   - `stdio` invalid `--mode` fails cleanly with zero output on `stdout` and actionable error on `stderr`.
2. **Full End-to-End Integration Tests (`cmd/hub/e2e_test.go`)**:
   - Compiles the real `hub` binary once into a short temp dir (`/tmp/mcphub-e2e-*`) and uses `TestMain` mock stdio MCP server modes (`echo`, `legacy`, `malformed-schema`) via `os.Args[0]`.
   - Always isolates `MCP_HUB_CONFIG` and `MCP_HUB_RUNTIME_DIR` and registers `t.Cleanup` to terminate any spawned daemon cleanly (so no orphan `hub daemon` survives `go test`).
   - Verifies end-to-end:
     1. `hub add` (one `session` server with `--env TEST_HUB_VAR`, one `shared` server, one `--profile special` server) -> `hub ls` (table + `--json`) -> `hub version` (text + `--json`).
     2. Real `mcp.Client` connects over `CommandTransport` running `hub stdio --mode passthrough` -> verifies `hub daemon` auto-started via `flock`, runtime dir is `0700`, `api.sock` is `0600`.
     3. `ListTools` returns `<server>__<tool>` for default servers (excluding `--profile special`), with normalized `InputSchema` and preserved `OutputSchema` & `Annotations`.
     4. `CallTool` succeeds for both session and shared tools (including empty/nil arguments), confirms session server ran in client's `cwd` and received `TEST_HUB_VAR` while NOT receiving unlisted `UNLISTED_SECRET`.
     5. Disconnecting client #1 kills the session server PID while client #2 sees the SAME shared server PID (shared persistence verified) and a NEW session server PID.
     6. Connecting with `hub stdio --profile special` exposes the profiled server's tools.
     7. Live reload: running `hub add` and `hub rm` while daemon is running updates `/v1/servers` and a new `hub stdio` session immediately reflects the change.
     8. Negative E2E: stale `api.sock` cleaned up on autostart; `hub stdio --mode unknown` exits non-zero; `hub add --scope shared --env SECRET -- ...` exits non-zero; `hub rm missing` exits non-zero.
3. **Final `go mod tidy`** so `go.mod` and `go.sum` are clean and `make lint` (`go mod tidy -diff`) passes.

#### Acceptance Commands (WP4 — Full Milestone 1 Gate)

```bash
go mod tidy && \
make fmt && \
make lint && \
make test && \
make build && \
go tool cover -func=coverage.out
```

---

## 4. Test Plan & Coverage Matrix

| Concern / Output Path | Positive Coverage | Negative Coverage | Package |
|---|---|---|---|
| Config TOML schema & defaults | Round-trip save/load, defaults (`stdio`, `session`, `8`), missing file -> empty | Unknown keys, bad TOML, invalid names/`__`, bad transport, `url` on stdio, negative `max_inflight`, `shared`+`env`, `KEY=VAL` in `env` | `internal/config` |
| Paths & atomic persistence | `MCP_HUB_*`, `XDG_*`, macOS/Linux defaults, `0700`/`0600`, no leftover temp files, concurrent `Update` | Invalid config rejected prior to write; duplicate add / missing rm | `internal/config` |
| Upstream pool lifecycle | Shared reuse, singleflight acquire, session `cmd.Dir=cwd`, env allowlist, empty capabilities on shared, paginated `Tools()`, `RefreshTools` | `shared`+`env` rejected, bad spec, missing binary (no retry), `ListToolsTimeout`, closed pool/upstream | `internal/pool` |
| Process group & RPC safety | `-pgid` kills grandchildren (`ESRCH`), legacy `2025-11-25` fallback, concurrent `max_inflight` semaphore, typed-nil/empty/`"null"` args -> `{}` | Sem wait canceled by `ctx`, mid-call crash returns error with **zero retries**, next acquire recovers | `internal/pool` |
| Daemon lock, UDS & HTTP API | `0700`/`0600` perms, `flock` singleton, stale `api.sock` cleanup, autostart race, `/v1/health`, `/v1/servers` (+/- `?profile=`), `/v1/reload` | `ErrAlreadyRunning`, `*VersionMismatchError`, start timeout, `405` wrong method, `400` bad reload preserves old config | `internal/daemon` |
| `/v1/mcp` Upgrade & Passthrough | `101` hijack, `IOTransport` no double-close, buffered reader drain, `<server>__<tool>`, `InputSchema` normalization, `OutputSchema` & `Annotations` preserved, disconnect tears down session only | `426` missing upgrade, `400` unknown mode, `409` version mismatch, nil/non-object `InputSchema` never panics, one broken upstream doesn't kill healthy upstreams | `internal/daemon` |
| CLI & full E2E | All 6 subcommands, table + `--json`, daemon running + stopped, real binary `hub stdio` autostart, profile filtering, live reload | Bad flags/args, unknown mode, missing server on `rm`, secret in `--env`, exit codes `1`/`2`, zero stdout pollution in `hub stdio` | `cmd/hub` |

### Coverage Gate

- **Overall:** `>= 85.0%` enforced automatically by `make test`.
- **Per exported function:** `>= 80.0%` verified from `go tool cover -func=coverage.out` at the end of every WP and in final verification.

---

## 5. Risks and Decisions

### Risks & Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| macOS 104-byte Unix socket `sun_path` limit triggers `bind: invalid argument` under `t.TempDir()` | Flaky/failing tests on macOS | All socket tests use short `os.MkdirTemp("/tmp", "mcphub-*")` helper with `t.Cleanup`. |
| Grandchild processes spawned by stdio servers inherit stdout/stderr pipes and outlive `CommandTransport.Close()` | Orphan processes / hung tests | Set `Setpgid: true`, configure bounded `TerminateDuration`, explicitly `SIGTERM` -> poll -> `SIGKILL` `-pgid` in `Upstream.Close()` and failed-connect paths, verified by grandchild PID `ESRCH` test. |
| Single `hubd.lock` held across `hub daemon` spawn could deadlock newly spawned daemon | Autostart hangs until timeout | `EnsureRunning` unlocks & closes `hubd.lock` immediately after stale-socket cleanup and before calling `SpawnFunc`; daemon's own `LOCK_EX` serializes concurrent spawns cleanly. |
| Pipelined bytes arriving after HTTP Upgrade or `101` headers dropped if reading raw `net.Conn` | Corrupted first JSON-RPC frame | Both server hijack and client `DialMCP` wrap `bufio.Reader` (`io.MultiReader` / `*MCPConn`) to drain buffered bytes before reading raw `net.Conn`. |
| Parallel Wave 1 builders colliding on `go.mod`/`go.sum` | Merge conflicts / missing `go.sum` errors | Orchestrator populates transitive `go.sum` entries before Wave 1; neither WP1 nor WP2 edits `go.mod`/`go.sum`; WP4 owns final `go mod tidy`. |
| Orphan `hub daemon` process left behind after E2E tests | Background process leak | `e2e_test.go` tracks spawned daemon PID via `GET /v1/health` and sends `SIGTERM` + waits for exit in `t.Cleanup`. |

### Architectural Decisions

All Milestone 1 product decisions are locked; zero items require further input.

- **Single `hubd.lock` non-blocking autostart handshake** — `architect decided: EnsureRunning acquires LOCK_EX|LOCK_NB, removes stale api.sock, releases the lock before spawning detached hub daemon, and polls /v1/health; the daemon holds LOCK_EX for its full lifetime so concurrent starts converge to one live daemon without deadlocking.`
- **Daemon version mismatch handling** — `architect decided: fail fast with typed *VersionMismatchError (HTTP 409 on /v1/mcp and client-side check on /v1/health) rather than silently killing a running daemon that other agent sessions may share.`
- **Profile matching semantics** — `architect decided: servers with empty profiles=[] are included in default (no --profile) and every named profile; servers with non-empty profiles=[...] are included only when the requested profile matches. hub ls without --profile lists all configured servers.`
- **Environment variable isolation** — `architect decided: upstream subprocesses receive a minimal safe baseline environment plus (for session scope only) variable names explicitly listed in server config env, resolved via EnvLookup (default os.LookupEnv). Both config.Validate and pool.Acquire reject non-empty env on shared servers and reject KEY=VAL entries.`
- **Live config reload from CLI mutations** — `architect decided: hub add and hub rm best-effort POST /v1/reload if api.sock is reachable (silently skipping when no daemon is running and warning on stderr if reload returns an error) while persisting config atomically first.`
- **Partial upstream startup failure on `/v1/mcp`** — `architect decided: if one configured upstream fails to connect during session setup, log the error, record last_error for /v1/servers, and continue serving all healthy upstreams rather than failing the entire hub session.`
- **Stdlib `flag` argument ordering for `hub add`** — `architect decided: accept <name> either before flags (hub add fs --scope session -- cmd) or after flags (hub add --scope session fs -- cmd) so stdlib flag parsing feels natural without third-party CLI dependencies.`
- **Self-contained `internal/pool`** — `architect decided: internal/pool defines its own UpstreamSpec with zero dependency on internal/config so WP1 and WP2 build in parallel in Wave 1 and internal/pool stays cleanly decoupled.`
- **Linter `gosec` policy** — `architect decided: keep gosec enabled on all production code with nosec: true so every intentional subprocess/path operation has an audited //nolint:gosec explanation; exclude gosec only on _test.go files in .golangci.yml.`
