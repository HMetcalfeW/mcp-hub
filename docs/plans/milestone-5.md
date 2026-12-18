# Milestone 5 Implementation Plan — Opt-in Loopback Streamable HTTP `/mcp`, Destructive Classification Hardening & PR #2 Polish

- **Repository:** `/Users/hunter/projects/mcp-hub` (`github.com/HMetcalfeW/mcp-hub`, branch `feat/milestone-5` off `main` `dab2e39`)
- **Runtime Toolchain:** Go `1.27.4`, `golangci-lint` `v2.15.0`, GNU Make `3.81`, Node `v26.15.0`, Python `3.15.2`
- **Dependencies:** **ZERO new external dependencies.** `go.mod` and `go.sum` remain untouched (`go mod tidy -diff` empty). Reuses existing `github.com/modelcontextprotocol/go-sdk v1.9.1`, `github.com/BurntSushi/toml v1.6.0`, `golang.org/x/oauth2 v0.35.0`, `github.com/stretchr/testify v1.12.1`, and Go stdlib (`crypto/rand`, `crypto/subtle`, `net/netip`, `net/http`, `net/url`).
- **Gates:** `make fmt`, `make lint`, `make test` (`-race`, `>= 85.0%` total coverage, `0` exported functions `< 80.0%`), `make build`, `make test-sdk`.

---

## 1. Goal and Non-Goals

### Goal

Deliver Milestone 5 of `mcp-hub`:
1. **Opt-in Loopback Streamable HTTP `/mcp` Listener (`internal/netutil`, `internal/config`, `internal/daemon`, `cmd/hub`):**
   - Optional loopback-only TCP listener enabled via `hub daemon --listen <addr>` or `[daemon]` `listen = "127.0.0.1:..."` in `config.toml` (CLI flag overrides config; omitted/empty = disabled, preserving default UDS-only behavior).
   - Strict loopback-only bind validation (`127.0.0.0/8`, `[::1]`, `localhost` + numeric port `0..65535`, supporting `:0` ephemeral ports, plus post-bind `net.TCPAddr.IP.IsLoopback()` kernel verification).
   - Fresh 256-bit cryptographically random hex bearer token generated per daemon start, persisted atomically (`0600` in `0700` dir via `atomicfile.WriteFile`) at `$RUNTIME_DIR/http.token`, removed on graceful shutdown (and stale files removed when HTTP is disabled), and NEVER logged or returned over any HTTP API.
   - Non-secret discovery via `GET /v1/health` (`http_listen_addr`, `http_token_path` with `omitempty`) and daemon startup info log (`http_listen_addr`, `http_token_path`).
   - Defense-in-depth HTTP security middleware blocking DNS rebinding (`Host` header check -> `403`), cross-origin browser CSRF (`Origin` header check -> `403`), and unauthenticated access (constant-time `Authorization: Bearer <token>` -> `401` with `WWW-Authenticate: Bearer realm="mcp-hub"`).
   - Serves **ONLY** MCP Streamable HTTP on `/mcp` (never exposes `/v1/*` admin endpoints on TCP). Supports `meta` (default on `/mcp`) and `passthrough` modes, `profile`, and `cwd` via query parameters (`?mode=`, `?profile=`, `?cwd=`) or headers (`X-Hub-Mode`, `X-Hub-Profile`, `X-Hub-Cwd`).
   - Shares MCP server construction cleanly with UDS `/v1/mcp` and guarantees complete session-scoped upstream cleanup on `DELETE /mcp`, failed initialization, idle timeout, and daemon shutdown.
2. **Tightened Destructive-Tool Classification (`internal/config`, `internal/catalog`, `internal/daemon`):**
   - Fail-safe destructive-verb escalation in `catalog.ClassifyTool`: unannotated tools whose tokenized name (`catalog.Tokenize`) contains any high-signal destructive verb (`delete`, `destroy`, `drop`, `remove`, `rm`, `purge`, `wipe`, `truncate`, `revoke`, `terminate`, `reset`, `force`) classify as `guard.TierDestructive`. Explicit annotations (`DestructiveHint: false`, `ReadOnlyHint: true`) and matching SHA-256 `read_only_overrides` take precedence. `IsReadOnlyCandidate` also refuses tools containing destructive verbs.
   - Per-server `strict_destructive` override (`*bool` in `config.ServerPolicy` under `[policy.servers.<name>]`) with `PolicyConfig.EffectiveStrictDestructive(serverName)` wired through `internal/catalog` and `internal/daemon`. Repo-local `.mcp-hub.toml` continues to strictly forbid `[policy]` and now also forbids `[daemon]`.
3. **Remaining PR #2 Pass-2 Non-Blocking Polish & Correctness Fixes:**
   - **RFC 8707 `resource` on OAuth refresh** (`internal/auth/handler.go`, `internal/testutil/oauth_mcp.go`): send `resource=<record.Resource>` on `grant_type=refresh_token` POST requests whenever `record.Resource != ""`, and validate `resource` in `MockOAuthMCPServer.handleRefreshExchange`.
   - **Transient untrust->re-trust tracking race** (`internal/daemon/meta.go`): in `discardUntrustedUpstream`'s preserved-spec branch, register live shared tracking via `trackRepoServer` (if absent) and close discarded `ScopeSession` upstreams `u` so live upstreams are never left untracked.
   - **Bare `hub sync` inside a trusted repo** (`cmd/hub/sync.go`, `internal/daemon/sync.go`): sync trusted repo-local servers alongside global servers (via `POST /v1/sync` with `Cwd` when daemon is running, or offline in-memory while persisting ONLY global entries to global `catalog.json`), preserving strict cross-repo isolation.
   - **Six targeted hygiene fixes:**
     1. `TrustStore.Untrust` (`internal/config/trust.go`): short-circuit `(false, nil)` via `os.Stat` `os.ErrNotExist` before acquiring `atomicfile.Lock`.
     2. `cmd/hub/auth.go` (`resolveLoginClientSecret`) & `cmd/hub/manage.go` (`--auth-env`): reuse `netutil.ValidateEnvVarName`.
     3. `internal/daemon/server.go` (`actionableAuthHint`): handle `config.AuthNone` explicitly instead of suggesting `hub login`.
     4. `internal/auth/handler.go` & `internal/auth/login.go` (`cloneRefreshHTTPClient` / `cloneLoginHTTPClient`): clone `http.DefaultTransport` when `base == nil || base.Transport == nil` so `CloseIdleConnections()` never flushes the process-wide `http.DefaultTransport`.
     5. `internal/auth/login.go` (`probeSSELogin`): defensively call `netutil.DrainAndClose(resp.Body, 0)` after `acHandler.Authorize` on `401` and `403 insufficient_scope` branches.
     6. `internal/testutil/oauth_mcp.go` (`handleAuthorize`): echo `state` on `CallbackError` redirects per RFC 6749 §4.1.2.1 (and remove the obsolete `statePreservingBrowserClient` workaround in `internal/auth/login_test.go`).
4. **Documentation (`README.md`):** Document opt-in loopback Streamable HTTP `/mcp` setup, `[daemon]` config / `--listen` flag, `http.token` security model, destructive-verb escalation rules, and per-server `strict_destructive`.

### Non-Goals

- **No non-loopback / LAN / TLS listener:** Binding to `0.0.0.0`, `::`, or LAN interfaces is strictly rejected. `mcp-hub` remains a local single-user daemon.
- **No `/v1/*` admin API over TCP:** Management and SDK endpoints (`/v1/health`, `/v1/servers`, `/v1/reload`, `/v1/sync`, `/v1/tools/*`, `/v1/results/*`, `/v1/mcp`) remain exclusively on the `0600` Unix domain socket `api.sock`.
- **No `hub token` subcommand:** Keep the CLI surface crisp and avoid adding a subcommand whose sole output is printing a secret to stdout; users/scripts read the `0600` `$RUNTIME_DIR/http.token` file directly.
- **No hot-rebind of TCP listener on `POST /v1/reload`:** Listener address changes in `config.toml` are validated on reload and take effect on daemon restart to avoid disrupting active SSE streams.
- **No changes to `internal/guard`, `internal/pool`, `sdk/ts`, `sdk/py`, `go.mod`, or `.github/workflows/`.**

---

## 2. Verified External SDK Findings & Architecture Design

### 2.1 `go-sdk@v1.9.1` `StreamableHTTPHandler` Lifecycle Findings

Direct inspection of `/Users/hunter/go/pkg/mod/github.com/modelcontextprotocol/go-sdk@v1.9.1/mcp/streamable.go` and `server.go` revealed four critical behaviors that govern our design:

1. **Stateful vs. Stateless & Protocol `2026-07-28` Probe (`streamable.go:919-924`, `client.go:320-380`, `server.go:989-1021`):**
   - `StreamableServerTransport.SupportsProtocolVersion("2026-07-28")` returns `true` ONLY when `Stateless == true`.
   - Because `mcp-hub` maintains per-session `scope = "session"` upstreams, supports standalone SSE streams, and bridges MCP Elicitation (`elicitation/create`) over active sessions, we MUST run `StreamableHTTPHandler` in **stateful** mode (`Stateless: false`).
   - When a `go-sdk@v1.9.1` client connects via `mcp.StreamableClientTransport` with default `ProtocolVersion`, `Client.Connect` first sends `POST /mcp` `server/discover` with `MCP-Protocol-Version: 2026-07-28` and no `Mcp-Session-Id`. Our stateful `StreamableHTTPHandler` invokes `getServer(req)`, returns `SupportedVersions: ["2025-11-25", ...]`, and immediately closes the probe session in `serveStatefulPOST`'s `defer` (`streamable.go:765-770`, because `session.InitializeParams() == nil`). The client then automatically falls back to `POST /mcp` `initialize` (`2025-11-25`) and receives `Mcp-Session-Id`.
   - **Optimization in `getServer(req)`:** For `passthrough` mode, when `req.Header.Get("MCP-Protocol-Version") >= "2026-07-28"` (and no `Mcp-Session-Id`), return a lightweight capability-only `*mcp.Server` (`Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}`) WITHOUT acquiring/spawning session-scoped stdio upstreams. This avoids a wasted spawn+teardown cycle during `server/discover` probing while still answering `server/discover` accurately (`meta` mode already spawns zero upstreams on connect).

2. **Session Teardown Without Exported `onClose` or `closeAll` (`streamable.go:316`, `streamable.go:648`, `streamable.go:721-775`, `server.go:910`, `server.go:2451-2485`):**
   - Both `StreamableHTTPHandler.closeAll()` and `ServerSessionOptions.onClose` are **unexported** in `go-sdk@v1.9.1`.
   - However, `(*mcp.Server).Sessions() iter.Seq[*mcp.ServerSession]`, `(*mcp.ServerSession).Wait() error`, `(*mcp.ServerSession).Close() error`, and `ServerOptions.GetSessionID func() string` ARE all exported!
   - Because our `getServer(req)` constructs a **dedicated per-session `*mcp.Server`** whose `GetSessionID` returns our cryptographically random `sessionID := "http-" + rand.Text()`:
     - Our wrapper handler `handleLoopbackMCP` attaches a request-scoped `*httpSessionSlot` into `r.Context()` before calling `d.streamableHandler.ServeHTTP(w, r)`.
     - Inside `getServer(req)`, we populate `slot.sessionID` and `slot.mcpServer` and return `mcpServer`.
     - Immediately after `d.streamableHandler.ServeHTTP(w, r)` returns:
       - If `slot.mcpServer == nil`: request targeted an existing session or was rejected before `getServer`; nothing to register.
       - Otherwise, inspect `slot.mcpServer.Sessions()`:
         - **Empty (`bound == nil`):** Either `Connect` failed, `initialize` failed (`streamable.go:768` already closed it), `server/discover` probe closed it, or a concurrent `DELETE /mcp` already closed it. Immediately call `d.releaseSessionUpstreams(slot.sessionID)`.
         - **Non-empty (`bound != nil`):** Call `d.registerHTTPSession(slot.sessionID, bound)` under `d.sessionsMu`. If `d.shuttingDown` is true, immediately call `_ = bound.Close()` and `d.releaseSessionUpstreams(slot.sessionID)`. Otherwise record `d.activeHTTPSessions[slot.sessionID] = bound`, call `d.sessionWG.Add(1)`, and spawn a single watcher goroutine:
           ```go
           go func(sid string, ss *mcp.ServerSession) {
               defer d.sessionWG.Done()
               _ = ss.Wait()
               d.unregisterHTTPSession(sid, ss)
               d.releaseSessionUpstreams(sid)
           }(slot.sessionID, bound)
           ```
     - Verified against `go-sdk@v1.9.1/internal/jsonrpc2/conn.go:496-510`: `Wait()` simply blocks on `<-c.done`, so even if `DELETE /mcp` or idle `SessionTimeout` closed `ss` BEFORE the watcher goroutine runs `ss.Wait()`, `ss.Wait()` returns immediately without deadlocking and cleans up `d.releaseSessionUpstreams(sid)`.
     - On daemon shutdown, `d.closeActiveHTTPSessions()` iterates `d.activeHTTPSessions` and calls `ss.Close()` on each session, unblocking both hanging SSE responses (`streamableServerConn.done`) and every watcher goroutine, and `d.sessionWG.Wait()` guarantees all session-scoped subprocesses are reaped before `d.pool.Close()`.

3. **SSE Stream & Server Timeouts (`streamable.go:1134-1183`, `streamable.go:1429-1435`, `streamable.go:1919-1927`):**
   - `StreamableHTTPHandler` already applies `http.MaxBytesReader` (default `4 MiB`) and periodic SSE keep-alive comments (default `30s`), and blocks hanging SSE `GET`/`POST` streams on `<-req.Context().Done()` and `<-c.done`.
   - The TCP `http.Server` MUST set `ReadHeaderTimeout: readHeaderTimeout` (`10s`), `IdleTimeout: idleTimeout` (`30s`), `BaseContext: func(net.Listener) context.Context { return d.sessionCtx }`, and leave `WriteTimeout: 0` and `ReadTimeout: 0` so long-running SSE streams and slow tool calls are never severed.

4. **Built-in Localhost Protection (`streamable.go:365-372`):**
   - Leave `StreamableHTTPOptions.DisableLocalhostProtection: false` (default) for defense-in-depth alongside our explicit outer `Host` + `Origin` + `Bearer` middleware (our middleware also executes when `http.LocalAddrContextKey` is absent in unit tests and enforces JSON error formatting + `Origin` + `Bearer` BEFORE `StreamableHTTPHandler`).

### 2.2 `golang.org/x/oauth2@v0.35.0` Refresh Findings

Direct inspection of `/Users/hunter/go/pkg/mod/golang.org/x/oauth2@v0.35.0/oauth2.go:274-291` and `internal/token.go:186-256` confirms:
- `tokenRefresher.Token()` hardcodes `url.Values{"grant_type": {"refresh_token"}, "refresh_token": {tf.refreshToken}}` with no `AuthCodeOption` hook for extra refresh parameters.
- Meanwhile, `internal.RetrieveToken` handles `AuthStyleAutoDetect` probing (`AuthStyleInHeader` -> fallback to `AuthStyleInParams`), RFC 6749 §2.3.1 Basic Auth URL-escaping, JSON & form-urlencoded token responses, string/integer `expires_in`, and `*oauth2.RetrieveError` construction.
- **Design (`architect decided:`):** When `s.record.Resource != ""` in `PersistingTokenSource.refreshLocked()`, wrap `s.httpClient` with a shallow-copied `*http.Client` using an unexported `refreshResourceRoundTripper` that intercepts `POST` requests with `Content-Type: application/x-www-form-urlencoded` and `grant_type=refresh_token`, injects `resource=<s.record.Resource>` (if absent), closes the original request body, clones the request with the updated body/`ContentLength`/`GetBody`, and delegates to `base.RoundTrip`. This preserves 100% of `x/oauth2`'s auth-style probing, response parsing, connection pooling, and `*oauth2.RetrieveError` mapping in ~35 lines with zero new dependencies.

### 2.3 Key Architectural Decisions

- **`architect decided:` Fresh 256-bit random hex token per daemon start at `$RUNTIME_DIR/http.token`, atomically written (`0600` in `0700` dir) and removed on clean shutdown.**
  - *Rationale:* `$RUNTIME_DIR` holds ephemeral per-daemon-instance runtime state (alongside `api.sock` and `hubd.lock`). Generating a fresh 256-bit token per daemon start bounds token lifetime to a single daemon process, invalidates any leaked token across restarts, and removing it on shutdown (plus pruning stale files when HTTP is disabled) ensures no dormant secret remains on disk when TCP listening is off.
- **`architect decided:` Expose non-secret `http_listen_addr` and `http_token_path` on `GET /v1/health` (with `omitempty`) and daemon startup logs; do NOT add a `hub token` subcommand.**
  - *Rationale:* Callers, scripts, and E2E tests discover the exact bound address (essential for `:0`) and token path from `/v1/health` over the `0600` UDS without any API or log ever printing the secret token. Reading the `0600` `$RUNTIME_DIR/http.token` file directly keeps the CLI surface crisp and avoids accidental secret capture in stdout logs.
- **`architect decided:` Default `/mcp` mode is `meta` (4 static tools, zero eager subprocess spawn), with query-param-first + header-fallback overrides (`?mode=`, `?profile=`, `?cwd=` over `X-Hub-Mode`, `X-Hub-Profile`, `X-Hub-Cwd`).**
  - *Rationale:* Remote/HTTP MCP client configurations commonly encode per-endpoint parameters in the URL (`http://127.0.0.1:8765/mcp?mode=passthrough&profile=ops`) while putting `Authorization: Bearer ...` in headers; supporting both query params and `X-Hub-*` headers covers all MCP clients cleanly. Invalid `mode` values return `400 Bad Request` before session creation.
- **`architect decided:` `POST /v1/reload` validates `[daemon].listen` (rejecting invalid addresses with `400`), logs a notice if `listen` changed, and requires daemon restart to rebind.**
  - *Rationale:* Hot-rebinding TCP ports during a config reload risks `EADDRINUSE` failures and abruptly drops live SSE MCP sessions.
- **`architect decided:` `Daemon.Options.HTTPSessionTimeout` defaults to `0` (no surprise idle eviction for long-lived IDE sessions) while supporting explicit configuration for tests.**
  - *Rationale:* `go-sdk`'s `StreamableClientTransport` sends `DELETE /mcp` on `Close()` (`streamable.go:2244`) and does not enable keep-alive pings by default; evicting idle IDE sessions mid-day would break clients that do not auto-reinitialize on 404. Daemon shutdown and `DELETE /mcp` handle teardown cleanly, while `HTTPSessionTimeout` lets unit tests verify idle expiry cleanup too.
- **`architect decided:` Keep `config.ServerPolicy` struct name (not `ServerPolicyConfig`) and add `StrictDestructive *bool`; do NOT modify `internal/guard`.**
  - *Rationale:* `config.ServerPolicy` is already the exported type in `internal/config/config.go:107`. Verified in `BurntSushi/toml v1.6.0/encode.go:678-704` that `omitempty` omits `nil` `*bool` while encoding both `&true` and `&false`, and omits zero-value `DaemonConfig` structs (`toml:"daemon,omitempty"`). `guard.Policy.Evaluate` consumes the already-classified `actualTier`, so `internal/guard` requires zero changes.
- **`architect decided:` Repo-local `.mcp-hub.toml` rejects `[daemon]` with `ErrInvalidConfig` (keeping `ErrRepoPolicyForbidden` scoped to `[policy]` and `read_only_overrides`).**
  - *Rationale:* `LoadRepoConfig` decodes into `config.Config`; adding `[daemon]` to `rejectForbiddenRepoKeys` guarantees untrusted repositories can never configure or pass validation with a `[daemon]` table.
- **`architect decided:` Bare `hub sync` inside a trusted repo delegates to `POST /v1/sync` with `Cwd` when the daemon is running, and offline syncs global + trusted repo servers while stripping repo entries before saving global `catalog.json`.**
  - *Rationale:* Preserves 100% repo isolation (repo tools never leak into global `catalog.json`), matches `POST /v1/sync` online behavior, keeps existing `/v1/reload`-only stub tests in `cmd/hub/sync_test.go` green when `len(merged.RepoServers) == 0`, and never executes untrusted repo servers.

### 2.4 Exported API, Config, HTTP & CLI Additions

#### `internal/netutil`
```go
// IsLoopbackHost reports whether host is "localhost" (case-insensitive) or a
// zone-free IPv4/IPv6 loopback address (127.0.0.0/8, ::1).
func IsLoopbackHost(host string) bool

// ValidateLoopbackListenAddr validates a host:port TCP bind address, strictly
// requiring a non-empty loopback host (127.0.0.0/8, ::1, or localhost; no zone)
// and numeric port in [0, 65535].
func ValidateLoopbackListenAddr(addr string) (host, port string, err error)

// ValidateLoopbackHostHeader validates an HTTP Host header value (host or
// host:port, with IPv6 brackets when applicable) and requires a loopback host.
func ValidateLoopbackHostHeader(hostHeader string) error

// ValidateLoopbackOriginHeader validates an HTTP Origin header value, requiring
// an http(s) origin with a loopback host and no userinfo, path, query, or fragment.
func ValidateLoopbackOriginHeader(origin string) error
```

#### `internal/config`
```go
// DaemonConfig configures optional daemon runtime listeners.
type DaemonConfig struct {
    Listen string `toml:"listen,omitempty"`
}

type Config struct {
    Daemon  DaemonConfig            `toml:"daemon,omitempty"`
    Policy  PolicyConfig            `toml:"policy"`
    Servers map[string]ServerConfig `toml:"servers"`
}

type ServerPolicy struct {
    DefaultWrite       string `toml:"default_write,omitempty"`
    DefaultDestructive string `toml:"default_destructive,omitempty"`
    StrictDestructive  *bool  `toml:"strict_destructive,omitempty"`
}

// ValidateDaemon validates optional daemon runtime settings.
func ValidateDaemon(d DaemonConfig) error

// EffectiveStrictDestructive reports whether strict_destructive classification
// applies to serverName, preferring [policy.servers.<name>].strict_destructive
// when explicitly set and falling back to global [policy].strict_destructive.
func (p PolicyConfig) EffectiveStrictDestructive(serverName string) bool

// HTTPTokenPath returns the loopback Streamable HTTP bearer token path inside runtimeDir.
func HTTPTokenPath(runtimeDir string) string // filepath.Join(runtimeDir, "http.token")
```

#### `internal/daemon`
```go
type Options struct {
    RuntimeDir         string
    ConfigPath         string
    CacheDir           string
    AuthDir            string
    TrustPath          string
    Version            string
    ListenAddr         string        // optional loopback TCP listen addr; overrides [daemon].listen when non-empty or ListenAddrOverride is true
    ListenAddrOverride bool          // when true, ListenAddr overrides [daemon].listen even when empty (disables listener)
    HTTPSessionTimeout time.Duration // optional idle timeout for Streamable HTTP sessions (0 = disabled)
    Logger             *slog.Logger
    PoolOpts           pool.Options
}

type HealthResponse struct {
    Status         string `json:"status"`
    Version        string `json:"version"`
    PID            int    `json:"pid"`
    UptimeSeconds  int64  `json:"uptime_seconds"`
    HTTPListenAddr string `json:"http_listen_addr,omitempty"`
    HTTPTokenPath  string `json:"http_token_path,omitempty"`
}

// HTTPListenAddr returns the bound loopback TCP address (host:port) when the
// Streamable HTTP /mcp listener is active, or "" when disabled.
func (d *Daemon) HTTPListenAddr() string
```

#### `internal/testutil`
```go
// LastRefreshParams returns a cloned copy of the form parameters from the last
// grant_type=refresh_token /token request.
func (m *MockOAuthMCPServer) LastRefreshParams() url.Values
```

#### CLI (`cmd/hub`)
```text
Usage: hub daemon [--log-level debug|info|warn|error] [--listen <loopback-addr>]

Options:
  --log-level    Structured log level written to stderr (default: info)
  --listen       Opt-in loopback TCP address for Streamable HTTP /mcp (e.g., 127.0.0.1:8765, [::1]:8765, localhost:8765; overrides [daemon].listen)
```

---

## 3. Wave Dependency Graph & Work Packages

### 3.1 Wave Graph

```text
  Wave 1 (2 parallel)              Wave 2 (2 parallel)             Wave 3                 Wave 4                     Wave 5
 ┌─────────────────────────┐      ┌────────────────────────┐
 │ WP1: internal/netutil   │─────►│ WP3: internal/config   │──────►┌──────────────────┐
 │ (loopback addr/Host/    │      │ ([daemon].listen,      │       │ WP5:             │
 │  Origin validators)     │      │  HTTPTokenPath,        │       │ internal/catalog │──►┌──────────────────────┐
 └─────────────────────────┘      │  ServerPolicy.Strict*, │       │ (destructive     │   │ WP6: internal/daemon │──►┌────────────────────────┐
                                  │  Untrust stat guard)   │       │  verbs, per-srv  │   │ (loopback HTTP /mcp, │   │ WP7: cmd/hub +         │
 ┌─────────────────────────┐      └────────────────────────┘       │  strict wiring)  │   │  security mw, token, │   │      README.md         │
 │ WP2: internal/testutil  │      ┌────────────────────────┐       └──────────────────┘   │  shared builders,    │   │ (--listen, bare sync,  │
 │ (RFC 8707 refresh check,│─────►│ WP4: internal/auth     │─────────────────────────────►│  tracking race fix,  │   │  ValidateEnvVarName,   │
 │  CallbackError state)   │      │ (RFC 8707 refresh RT,  │                              │  actionableAuthHint) │   │  E2E tests, docs)      │
 └─────────────────────────┘      │  clone transport fix,  │                              └──────────────────────┘   └────────────────────────┘
                                  │  probeSSELogin drain)  │
                                  └────────────────────────┘
```

### 3.2 Disjoint File Ownership Matrix

Every file across all 7 work packages has **strictly one owner** (zero overlap within or across waves):

| WP | Wave | Depends On | Owned Files (Strictly Disjoint) |
|---|---|---|---|
| **WP1** | Wave 1 | — | `internal/netutil/netutil.go`, `internal/netutil/netutil_test.go` |
| **WP2** | Wave 1 | — | `internal/testutil/oauth_mcp.go`, `internal/testutil/testutil_test.go` |
| **WP3** | Wave 2 | WP1 | `internal/config/config.go`, `internal/config/paths.go`, `internal/config/trust.go`, `internal/config/config_test.go`, `internal/config/paths_test.go`, `internal/config/store_test.go`, `internal/config/trust_test.go` |
| **WP4** | Wave 2 | WP1, WP2 | `internal/auth/handler.go`, `internal/auth/login.go`, `internal/auth/handler_test.go`, `internal/auth/login_test.go` |
| **WP5** | Wave 3 | WP3 | `internal/catalog/hash.go`, `internal/catalog/sync.go`, `internal/catalog/search.go`, `internal/catalog/hash_test.go`, `internal/catalog/sync_test.go`, `internal/catalog/search_test.go` |
| **WP6** | Wave 4 | WP1, WP2, WP3, WP4, WP5 | `internal/daemon/http_mcp.go` *(new)*, `internal/daemon/http_mcp_test.go` *(new)*, `internal/daemon/server.go`, `internal/daemon/types.go`, `internal/daemon/meta.go`, `internal/daemon/passthrough.go`, `internal/daemon/reload.go`, `internal/daemon/sync.go`, `internal/daemon/server_test.go`, `internal/daemon/meta_test.go` |
| **WP7** | Wave 5 | WP1–WP6 | `cmd/hub/daemon.go`, `cmd/hub/auth.go`, `cmd/hub/manage.go`, `cmd/hub/sync.go`, `cmd/hub/main_test.go`, `cmd/hub/auth_test.go`, `cmd/hub/sync_test.go`, `cmd/hub/e2e_test.go`, `README.md` |

---

## 4. Detailed Work Package Specifications

### WP1 — `internal/netutil`: Loopback Bind, Host & Origin Validation (Wave 1)

- **Owned files:** `internal/netutil/netutil.go`, `internal/netutil/netutil_test.go`
- **Out of scope:** All other packages.
- **Specification:**
  1. Tighten `IsLoopbackHost(host string) bool` (`internal/netutil/netutil.go:67`):
     - Continue accepting `"localhost"` (case-insensitive via `strings.EqualFold`).
     - Parse with `netip.ParseAddr(host)` and require `err == nil && addr.Zone() == "" && addr.IsLoopback()`. (Rejects IPv6 zone-qualified addresses like `::1%lo0`.)
  2. Add `ValidateLoopbackListenAddr(addr string) (host, port string, err error)`:
     - Reject empty string or any whitespace (`unicode.IsSpace`).
     - Split with `net.SplitHostPort(addr)`; reject missing port, unbracketed IPv6, or empty `host` (blocks `:8080`).
     - Reject if `!IsLoopbackHost(host)` (blocks `0.0.0.0`, `::`, `192.168.1.1`, `10.0.0.1`, `example.com`, `127.0.0.1.nip.io`, `::1%lo0`).
     - Validate `port` via strict decimal digits helper (`validateNumericPort(port, allowZero bool)`): reject non-ASCII digits (e.g., `"+80"`, `"-1"`, `"http"`, `""`), parse `strconv.Atoi`, and require `0 <= p && p <= 65535` (port `0` allowed for ephemeral allocation).
     - Return `(host, port, nil)`.
  3. Add `ValidateLoopbackHostHeader(hostHeader string) error`:
     - Reject empty string or any whitespace.
     - Parse host (and optional port):
       - If starts with `[`: if ends with `]`, strip brackets and verify no stray brackets/colons mismatch (must parse as valid IPv6 loopback via `IsLoopbackHost`); otherwise call `net.SplitHostPort(hostHeader)` and validate numeric port `1..65535`.
       - Else if contains `:`: call `net.SplitHostPort(hostHeader)` and require non-empty host + valid numeric port `1..65535`.
       - Else: use `hostHeader` directly as host.
     - Require `IsLoopbackHost(host)`.
  4. Add `ValidateLoopbackOriginHeader(origin string) error`:
     - Reject empty string, whitespace, or case-insensitive `"null"`.
     - Parse with `url.Parse(origin)`; require `err == nil`, scheme `"http"` or `"https"` (case-insensitive), `u.Opaque == ""`, `u.User == nil`, `u.Path == ""`, `u.RawQuery == ""`, `u.Fragment == ""`, `!strings.Contains(origin, "#")`, `!strings.Contains(origin, "?")`.
     - If `u.Port() != ""`, verify numeric port `1..65535`.
     - Require `u.Hostname() != ""` and `IsLoopbackHost(u.Hostname())`.
- **Tests (`internal/netutil/netutil_test.go`):**
  - Positive & negative table-driven tests for `IsLoopbackHost` (including `::1%lo0` rejection), `ValidateLoopbackListenAddr` (`127.0.0.1:0`, `127.0.0.1:8765`, `127.0.1.1:9000`, `[::1]:0`, `[::1]:8765`, `localhost:8765`, `LOCALHOST:8080` vs empty, whitespace, `:8080`, `0.0.0.0:8080`, `[::]:8080`, `192.168.1.5:8080`, `example.com:8080`, `127.0.0.1.nip.io:8080`, `127.0.0.1`, `127.0.0.1:abc`, `127.0.0.1:65536`, `127.0.0.1:-1`, `127.0.0.1:+80`, `[::1%lo0]:8080`), `ValidateLoopbackHostHeader` (bare & port forms for `localhost`, `127.0.0.1`, `[::1]` vs `evil.com`, `127.0.0.1.nip.io:8765`, `:8765`, `localhost:0`, `localhost:99999`, `[::1]:bad`, `127.0.0.1 evil.com`), and `ValidateLoopbackOriginHeader` (`http://localhost`, `http://localhost:3000`, `https://127.0.0.1:8443`, `http://[::1]:5173` vs `null`, `https://evil.com`, `http://127.0.0.1.evil.com`, `file:///etc/passwd`, `http://user:pass@127.0.0.1`, `http://127.0.0.1/path`, `http://127.0.0.1?x=1`, `http://127.0.0.1#frag`, `http://[::1%lo0]:3000`, `http://localhost:0`).
- **Acceptance command:**
  ```bash
  go test -race -count=1 -cover ./internal/netutil/... && golangci-lint run ./internal/netutil/...
  ```

---

### WP2 — `internal/testutil`: RFC 8707 Refresh Validation & RFC 6749 `CallbackError` State Echo (Wave 1)

- **Owned files:** `internal/testutil/oauth_mcp.go`, `internal/testutil/testutil_test.go`
- **Out of scope:** All production packages (`internal/testutil` is never imported by `bin/hub`).
- **Specification:**
  1. In `MockOAuthMCPServer` (`internal/testutil/oauth_mcp.go:64-85`):
     - Add fields under `m.mu`: `activeResource string`, `lastRefreshParams url.Values`.
     - Add exported accessor:
       ```go
       // LastRefreshParams returns a cloned copy of the form parameters from the last refresh_token call.
       func (m *MockOAuthMCPServer) LastRefreshParams() url.Values
       ```
  2. In `handleAuthorize` (`internal/testutil/oauth_mcp.go:536-589`):
     - Compute `state := q.Get("state")` (and apply `TamperState` if set) BEFORE the `CallbackError` branch.
     - Inside `if m.cfg.CallbackError != ""`: if `state != ""`, set `outQ.Set("state", state)` per RFC 6749 §4.1.2.1 before redirecting.
  3. In `handleAuthCodeExchange` (`internal/testutil/oauth_mcp.go:607-653`):
     - Persist `m.activeResource = issued.resource` under `m.mu` alongside `m.activeAccessToken` and `m.activeRefreshToken`.
     - Ensure `SetTokens(accessTok, refreshTok)` preserves `m.activeResource` so tests that override tokens after authorization keep the bound resource intact.
  4. In `handleRefreshExchange` (`internal/testutil/oauth_mcp.go:655-681`):
     - Record `m.lastRefreshParams = cloneURLValues(r.Form)` under `m.mu`.
     - Read `wantRefresh` and `wantResource` under `m.mu`.
     - After validating `refresh_token`, if `wantResource != "" && r.Form.Get("resource") != wantResource`, call `writeOAuthError(w, "invalid_target", "resource mismatch")` and return.
- **Tests (`internal/testutil/testutil_test.go`):**
  - Update `TestMockOAuthFullFlow` (`testutil_test.go:349`):
    - Assert missing `resource` and mismatched `resource` on `grant_type=refresh_token` return `400` with `"invalid_target"` and do NOT increment `RefreshCalls`.
    - Pass `resource=<srv.Endpoint()>` on the valid refresh POST, assert `200 OK`, `RefreshCalls == 1`, and `srv.LastRefreshParams().Get("resource") == srv.Endpoint()` (and mutation of returned `url.Values` does not affect subsequent `LastRefreshParams()` calls).
  - Update `TestMockOAuthFaultsAndErrors` (`testutil_test.go:379`):
    - Assert `CallbackError` redirect `Location` includes BOTH `error=access_denied&error_description=user+declined` AND `state=orig` (and test `CallbackError` + `TamperState` echoes `state=tampered-state`).
- **Acceptance command:**
  ```bash
  go test -race -count=1 -cover ./internal/testutil/... && golangci-lint run ./internal/testutil/...
  ```

---

### WP3 — `internal/config`: `[daemon].listen`, `HTTPTokenPath`, Per-Server `strict_destructive`, & `Untrust` Guard (Wave 2)

- **Depends on:** WP1 (`netutil.ValidateLoopbackListenAddr`).
- **Owned files:**
  - `internal/config/config.go`
  - `internal/config/paths.go`
  - `internal/config/trust.go`
  - `internal/config/config_test.go`
  - `internal/config/paths_test.go`
  - `internal/config/store_test.go`
  - `internal/config/trust_test.go`
- **Out of scope:** All other packages.
- **Specification:**
  1. `internal/config/config.go`:
     - Add `DaemonConfig`:
       ```go
       // DaemonConfig configures optional daemon runtime listeners.
       type DaemonConfig struct {
           Listen string `toml:"listen,omitempty"`
       }
       ```
     - Add `Daemon DaemonConfig `toml:"daemon,omitempty"`` to `Config`.
     - Add `ValidateDaemon(d DaemonConfig) error`:
       - If `strings.TrimSpace(d.Listen) == ""` -> return `nil`.
       - Call `_, _, err := netutil.ValidateLoopbackListenAddr(d.Listen)`; on error wrap with `ErrInvalidConfig`.
       - Call `ValidateDaemon(c.Daemon)` inside `(*Config).Validate()`.
     - Update `normalizeConfig`: trim `c.Daemon.Listen` via `DaemonConfig{Listen: strings.TrimSpace(c.Daemon.Listen)}`.
     - Update `(*Config).Clone`: copy `Daemon: c.Daemon`.
     - Add `StrictDestructive *bool `toml:"strict_destructive,omitempty"`` to `ServerPolicy` (`config.go:107`).
     - Update `PolicyConfig.Clone()` (`config.go:246`) to deep-copy `StrictDestructive *bool` for every entry in `p.Servers` so mutating a cloned pointer never mutates the original.
     - Add `PolicyConfig.EffectiveStrictDestructive(serverName string) bool`:
       ```go
       func (p PolicyConfig) EffectiveStrictDestructive(serverName string) bool {
           if sp, ok := p.Servers[serverName]; ok && sp.StrictDestructive != nil {
               return *sp.StrictDestructive
           }
           return p.StrictDestructive
       }
       ```
  2. `internal/config/paths.go`:
     - Add `httpTokenFileName = "http.token"` constant.
     - Add `HTTPTokenPath(runtimeDir string) string` returning `filepath.Join(runtimeDir, httpTokenFileName)`.
  3. `internal/config/trust.go`:
     - In `rejectForbiddenRepoKeys` (`trust.go:639`): reject `len(key) >= 1 && strings.EqualFold(key[0], "daemon")` with `fmt.Errorf("%w: key %q is forbidden in %s", ErrInvalidConfig, key.String(), RepoConfigFileName)`.
     - In `TrustStore.Untrust` (`trust.go:128`): after `validatePath()` and `canonicalPath(repoConfigPath, false)`, short-circuit before `atomicfile.Lock(s.path)`:
       ```go
       if _, statErr := os.Stat(s.path); errors.Is(statErr, os.ErrNotExist) {
           return false, nil
       }
       ```
- **Tests:**
  - `config_test.go`:
    - `ValidateDaemon` positive (`""`, `"127.0.0.1:8765"`, `"127.0.0.1:0"`, `"[::1]:8765"`, `"localhost:8765"`) and negative (`"0.0.0.0:8765"`, `":8765"`, `"[::]:8765"`, `"192.168.1.1:8765"`, `"example.com:8765"`, `"127.0.0.1"`) via both `ValidateDaemon` and `Config.Validate()`.
    - `PolicyConfig.EffectiveStrictDestructive`: global false + nil -> false; global false + true -> true; global true + nil -> true; global true + false -> false; unknown server inherits global.
    - `PolicyConfig.Clone` deep-copies `ServerPolicy.StrictDestructive` pointer (mutating clone does not affect original).
  - `store_test.go`:
    - Round-trip `Save` + `Load` for `[daemon] listen = "127.0.0.1:8765"` AND verify empty `DaemonConfig` omits `[daemon]` from saved TOML.
    - Round-trip `Save` + `Load` for `[policy.servers.a] strict_destructive = true`, `[policy.servers.b] strict_destructive = false`, and `[policy.servers.c]` (omitted -> `nil`) under global `strict_destructive = true` and `false`!
    - Reject invalid `[daemon] listen = "0.0.0.0:8080"` on `Load` and `Save`.
  - `paths_test.go`: verify `HTTPTokenPath(runtimeDir)`.
  - `trust_test.go`:
    - Verify `LoadRepoConfig` rejects `[daemon]\nlisten = "127.0.0.1:8765"` with `ErrInvalidConfig`.
    - Verify `ShadowsRepoServer` still blocks repo servers matching `[policy.servers.<name>]` that only set `strict_destructive = false`.
    - Verify `TrustStore.Untrust` on a non-existent `trusted.json` inside a non-existent parent directory returns `(false, nil)` and creates NEITHER the directory NOR `trusted.json.lock`.
- **Acceptance command:**
  ```bash
  go test -race -count=1 -cover ./internal/config/... && golangci-lint run ./internal/config/...
  ```

---

### WP4 — `internal/auth`: RFC 8707 Refresh `resource`, Transport Clone Fix & `probeSSELogin` Drain (Wave 2)

- **Depends on:** WP1, WP2 (`MockOAuthMCPServer` RFC 8707 refresh validation & `CallbackError` `state` echo).
- **Owned files:**
  - `internal/auth/handler.go`
  - `internal/auth/login.go`
  - `internal/auth/handler_test.go`
  - `internal/auth/login_test.go`
- **Out of scope:** All other packages. (`internal/auth` MUST NEVER import `internal/config`.)
- **Specification:**
  1. **RFC 8707 `resource` on OAuth refresh (`internal/auth/handler.go`):**
     - Add helper `refreshHTTPClient(base *http.Client, resource string) *http.Client`:
       - If `strings.TrimSpace(resource) == ""` -> return `base`.
       - Shallow-copy `*base` and wrap `cp.Transport` with `&refreshResourceRoundTripper{base: baseRT, resource: strings.TrimSpace(resource)}` (defaulting `baseRT` to `http.DefaultTransport` if nil).
     - Implement `(*refreshResourceRoundTripper).RoundTrip(req *http.Request) (*http.Response, error)`:
       - Only intercept `req.Method == http.MethodPost && req.Body != nil` where `mediaType, _, _ := mime.ParseMediaType(req.Header.Get("Content-Type"))` is `"application/x-www-form-urlencoded"`.
       - Read body (`io.ReadAll(io.LimitReader(req.Body, maxRefreshFormBytes))` e.g. `1 << 20`), parse via `url.ParseQuery(string(body))`.
       - Always close original `req.Body` before replacing it on the cloned request.
       - If `vals.Get("grant_type") == "refresh_token"` and `vals.Get("resource") == ""`: set `vals.Set("resource", rt.resource)`.
       - Re-encode `encoded := vals.Encode()`, clone `cloned := req.Clone(req.Context())`, set `cloned.Body = io.NopCloser(strings.NewReader(encoded))`, `cloned.ContentLength = int64(len(encoded))`, `cloned.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(encoded)), nil }`.
       - Call `rt.base.RoundTrip(cloned)`.
     - In `PersistingTokenSource.refreshLocked()` (`handler.go:109-120`):
       - Use `refreshCtx = context.WithValue(refreshCtx, oauth2.HTTPClient, refreshHTTPClient(s.httpClient, s.record.Resource))`.
  2. **Transport cloning isolation (`internal/auth/handler.go` & `internal/auth/login.go`):**
     - Replace `cloneRefreshHTTPClient` (`handler.go:359`) and `cloneLoginHTTPClient` (`login.go:243`) with a shared package helper `cloneIsolatedHTTPClient(base *http.Client, timeout time.Duration, forceTimeout bool) *http.Client`:
       - When `base == nil`, start from `&http.Client{}`.
       - When `cp.Transport == nil` (or typed-nil `*http.Transport`): if `def, ok := http.DefaultTransport.(*http.Transport); ok && def != nil`, set `cp.Transport = def.Clone()`.
       - When `t, ok := cp.Transport.(*http.Transport); ok && t != nil`, set `cp.Transport = t.Clone()`.
       - Set `cp.Timeout = timeout` when `forceTimeout || cp.Timeout <= 0`.
     - Guarantees `CloseIdleConnections()` on `DaemonOAuthHandler` or `Login` NEVER flushes the process-wide `http.DefaultTransport`.
  3. **Defensive body drain in `probeSSELogin` (`internal/auth/login.go:424-436`):**
     - In both `case http.StatusUnauthorized:` and `case http.StatusForbidden:` (when `IsInsufficientScope(resp.Header)` is true), call `err := acHandler.Authorize(ctx, req, resp)` followed immediately by `netutil.DrainAndClose(resp.Body, 0)` before returning on `err != nil` or falling through.
  4. **Remove obsolete test workaround (`internal/auth/login_test.go`):**
     - Delete `statePreservingBrowserClient` (lines 32-58) and pass `mock.Server.Client()` directly in the `CallbackError` tests (`login_test.go:434`, `login_test.go:1413`) now that `MockOAuthMCPServer.handleAuthorize` echoes `state` per RFC 6749 §4.1.2.1.
- **Tests:**
  - `handler_test.go`:
    - Positive: `TokenRecord{Resource: "https://mcp.example.com/mcp"}` sends `resource=https://mcp.example.com/mcp` on `grant_type=refresh_token` POST (test both `AuthStyleInParams` and `AuthStyleAutoDetect` fallback from Basic header -> form params!).
    - Positive: Full `Login` -> expire token -> `DaemonOAuthHandler.TokenSource` -> `Token()` refresh against `testutil.MockOAuthMCPServer` validates `resource == mock.Endpoint()` and rotates tokens!
    - Positive: `TokenRecord{Resource: ""}` omits `resource` form parameter on refresh.
    - Negative: Wrong `resource` rejected by `MockOAuthMCPServer` with `invalid_target` maps to `*AuthRequiredError` (`errors.Is(err, ErrAuthRequired)`).
    - Positive: `cloneRefreshHTTPClient(nil)` and `cloneRefreshHTTPClient(&http.Client{})` produce a non-nil `*http.Transport` distinct (`assert.NotSame`) from `http.DefaultTransport`.
  - `login_test.go`:
    - Verify `CallbackError` tests pass directly with `mock.Server.Client()` (without `statePreservingBrowserClient`).
    - Verify `cloneLoginHTTPClient(nil)` / `&http.Client{}` clones `http.DefaultTransport`.
    - Verify `probeSSELogin` drains & closes `resp.Body` on `401` and `403 insufficient_scope` error paths (using a `testutil.NewTrackingReadCloser` or `httptest` server asserting body read/closed).
- **Acceptance command:**
  ```bash
  go test -race -count=1 -cover ./internal/auth/... && golangci-lint run ./internal/auth/...
  ```

---

### WP5 — `internal/catalog`: Destructive-Verb Escalation & Per-Server `strict_destructive` Wiring (Wave 3)

- **Depends on:** WP3 (`config.PolicyConfig.EffectiveStrictDestructive`).
- **Owned files:**
  - `internal/catalog/hash.go`
  - `internal/catalog/sync.go`
  - `internal/catalog/search.go`
  - `internal/catalog/hash_test.go`
  - `internal/catalog/sync_test.go`
  - `internal/catalog/search_test.go`
- **Out of scope:** All other packages.
- **Specification:**
  1. **Destructive-verb token escalation (`internal/catalog/hash.go`):**
     - Define exact verb set:
       ```go
       var destructiveVerbTokens = map[string]struct{}{
           "delete":    {},
           "destroy":   {},
           "drop":      {},
           "remove":    {},
           "rm":        {},
           "purge":     {},
           "wipe":      {},
           "truncate":  {},
           "revoke":    {},
           "terminate": {},
           "reset":     {},
           "force":     {},
       }
       ```
     - Add helper `hasDestructiveVerb(toolName string) bool`: iterates `Tokenize(toolName)` and returns `true` if any token is in `destructiveVerbTokens`.
     - Update `classifyByAnnotations(toolName string, ann *mcp.ToolAnnotations, strictDestructive bool) guard.Tier` and `unannotatedDefaultTier(toolName string, strictDestructive bool) guard.Tier`:
       - Exact precedence in `ClassifyTool`:
         1. Matching SHA-256 `read_only_overrides` -> `guard.TierRead` (`overrideMatched = true`).
         2. `ann != nil && ann.DestructiveHint != nil && *ann.DestructiveHint` -> `guard.TierDestructive`.
         3. `ann != nil && ann.ReadOnlyHint` -> `guard.TierRead` (UNLESS `overrideStale`, in which case fall back to `unannotatedDefaultTier(tool.Name, strictDestructive)`!).
         4. `ann != nil && ann.DestructiveHint != nil` (i.e. explicit `false`) -> `guard.TierWrite` (explicit non-destructive hint overrides BOTH `strictDestructive` and verb heuristic!).
         5. Unannotated (`ann == nil || (ann.DestructiveHint == nil && !ann.ReadOnlyHint)`) -> `unannotatedDefaultTier(tool.Name, strictDestructive)`: returns `guard.TierDestructive` if `strictDestructive || hasDestructiveVerb(tool.Name)`, else `guard.TierWrite`.
     - Update `IsReadOnlyCandidate(toolName, tool, effectiveTier)` (`hash.go:377`):
       - Also return `false` if `hasDestructiveVerb(toolName)` is `true` so `hub sync` never suggests pinning `get_and_delete` or `read_and_wipe` as `read_only_overrides`.
  2. **Wire `policy.EffectiveStrictDestructive(serverName)` across all 4 call sites in `internal/catalog`:**
     - `internal/catalog/hash.go:457` (`CompareDrift`): `policy.EffectiveStrictDestructive(name)`.
     - `internal/catalog/sync.go:60` (`SyncServer`): `policy.EffectiveStrictDestructive(name)`.
     - `internal/catalog/search.go:378` (`expandToolIDs`): `policy.EffectiveStrictDestructive(srvName)`.
     - `internal/catalog/search.go:463` (`buildSearchCorpus`): `policy.EffectiveStrictDestructive(srvName)`.
- **Tests:**
  - `hash_test.go`:
    - Table-driven tests in `TestClassifyTool` covering EVERY ONE of the 12 destructive verbs across snake_case, camelCase, hyphenated, and non-leading positions (`delete_user`, `deleteUser`, `bulkDeleteItems`, `destroyEnv`, `dropTable`, `remove-member`, `rm_file`, `purgeCache`, `wipeDisk`, `truncate_log`, `revokeAPIKey`, `terminateInstance`, `gitResetHard`, `force_push`) -> `guard.TierDestructive` even with `strictDestructive = false`!
    - Negative boundary / no-false-positive cases: `format_text`, `confirm_order`, `perform_check`, `dropdown_options`, `list_deleted_items`, `create_issue`, `get_repo` -> `guard.TierWrite` when unannotated and `strictDestructive = false`.
    - Precedence tests:
      - Unannotated `delete_user` with explicit `DestructiveHint: new(false)` -> `guard.TierWrite` (even under `strictDestructive = true`).
      - `delete_preview` with `ReadOnlyHint: true` (and `DestructiveHint: nil`) -> `guard.TierRead` (unless stale override -> `guard.TierDestructive`!).
      - `drop_table` with matching SHA-256 `read_only_overrides` -> `guard.TierRead`.
      - Stale `read_only_overrides` on `readOnlyHint: true` tool named `get_and_reset` -> `guard.TierDestructive` (rug pull + destructive verb).
    - `TestIsReadOnlyCandidate`: unannotated `get_and_delete` and `read_and_wipe` return `false`.
    - `TestBuildServerEntryAndCompareDrift`: verify per-server `policy.Servers["users"].StrictDestructive = new(true)` escalates drift tier to `destructive` while global `StrictDestructive = false`, and `new(false)` keeps `write` when global `StrictDestructive = true`.
  - `sync_test.go`: verify `SyncServer` respects per-server `strict_destructive` (`true` overrides global `false`; `false` overrides global `true`) and counts unannotated destructive-verb tools under `Tiers.Destructive`.
  - `search_test.go`: verify `Search` matches and `ids[]` expansion classify tiers using `policy.EffectiveStrictDestructive(srvName)` AND destructive-verb escalation.
- **Acceptance command:**
  ```bash
  go test -race -count=1 -cover ./internal/catalog/... && golangci-lint run ./internal/catalog/...
  ```

---

### WP6 — `internal/daemon`: Loopback Streamable HTTP `/mcp`, Security Middleware, Session Lifecycle, & Daemon Fixes (Wave 4)

- **Depends on:** WP1, WP2, WP3, WP4, WP5.
- **Owned files:**
  - `internal/daemon/http_mcp.go` *(new)*
  - `internal/daemon/http_mcp_test.go` *(new)*
  - `internal/daemon/server.go`
  - `internal/daemon/types.go`
  - `internal/daemon/meta.go`
  - `internal/daemon/passthrough.go`
  - `internal/daemon/reload.go`
  - `internal/daemon/sync.go`
  - `internal/daemon/server_test.go`
  - `internal/daemon/meta_test.go`
- **Out of scope:** `cmd/hub/*`, `README.md`, `internal/config/*`, `internal/catalog/*`, `internal/auth/*`, `internal/pool/*`.
- **Specification:**
  1. **Types & Options (`internal/daemon/types.go`, `internal/daemon/server.go`):**
     - Add `ListenAddr string`, `ListenAddrOverride bool`, `HTTPSessionTimeout time.Duration` to `daemon.Options`.
     - Add `HTTPListenAddr string `json:"http_listen_addr,omitempty"`` and `HTTPTokenPath string `json:"http_token_path,omitempty"`` to `daemon.HealthResponse`.
     - In `daemon.New(opts)`:
       - Resolve effective `listenAddr`: if `opts.ListenAddrOverride` or `strings.TrimSpace(opts.ListenAddr) != ""` use `strings.TrimSpace(opts.ListenAddr)`; else use `strings.TrimSpace(cfg.Daemon.Listen)`.
       - If `listenAddr != ""`: validate eagerly via `netutil.ValidateLoopbackListenAddr(listenAddr)`; return wrapped error if invalid!
       - Initialize `activeHTTPSessions: make(map[string]*mcp.ServerSession)`.
     - Add `func (d *Daemon) HTTPListenAddr() string` (reads `d.boundHTTPAddr` under `d.httpMu.RLock()`).
     - Update `handleHealth` to populate `HTTPListenAddr` and `HTTPTokenPath` from `d.httpListenerSnapshot()`.
  2. **Shared MCP Server Builders (`internal/daemon/meta.go`, `internal/daemon/passthrough.go`):**
     - Extract `func (d *Daemon) buildMetaMCPServer(sessionID string, params passthroughParams, getSessionID func() string) *mcp.Server` in `meta.go` (called by both `runMetaSession` with `nil` and `http_mcp.go` with `func() string { return sessionID }`).
     - Extract `func (d *Daemon) buildPassthroughMCPServer(upstreams []*passthroughServerHandle, getSessionID func() string) (*mcp.Server, int)` in `passthrough.go` (called by both `runPassthroughSession` with `nil` and `http_mcp.go` with `func() string { return sessionID }`).
  3. **Loopback Streamable HTTP Listener & Middleware (`internal/daemon/http_mcp.go`):**
     - `listenLoopbackTCP(ctx context.Context, addr string) (net.Listener, error)`:
       - Re-validate `netutil.ValidateLoopbackListenAddr(addr)`.
       - Bind via `var lc net.ListenConfig; ln, err := lc.Listen(ctx, "tcp", addr)`.
       - Verify kernel bound IP: `tcpAddr, ok := ln.Addr().(*net.TCPAddr)`; if `!ok || tcpAddr.IP == nil || !tcpAddr.IP.IsLoopback()`, close `ln` and return refusal error.
     - `generateAndWriteHTTPToken(tokenPath string) ([]byte, error)`:
       - Read 32 bytes from `crypto/rand.Read`, hex-encode to 64 lowercase ASCII bytes.
       - Persist `append(tokenBytes, '\n')` via `atomicfile.WriteFile(tokenPath, ...)` (`0600` inside `0700` dir).
       - Return raw 64-byte token slice (without newline) for in-memory comparison; NEVER log it.
     - `newLoopbackHTTPServer() *http.Server`:
       - `Handler: d.newLoopbackHTTPHandler()`
       - `BaseContext: func(net.Listener) context.Context { return d.sessionCtx }`
       - `ReadHeaderTimeout: readHeaderTimeout` (`10s`)
       - `IdleTimeout: idleTimeout` (`30s`)
       - `WriteTimeout: 0`, `ReadTimeout: 0` (must NOT break long-running SSE streams!).
     - Security & routing handler chain in `newLoopbackHTTPHandler()`:
       1. `Host` check: `netutil.ValidateLoopbackHostHeader(r.Host)` -> on error `403 Forbidden` JSON error (`{"error":"forbidden: non-loopback Host header"}`).
       2. `Origin` check: read `origins := r.Header.Values("Origin")`; if `len(origins) > 1` -> `403 Forbidden`; if `len(origins) == 1` -> `netutil.ValidateLoopbackOriginHeader(origins[0])` -> on error `403 Forbidden` JSON error.
       3. Bearer auth check: read `authHeaders := r.Header.Values("Authorization")`; require `len(authHeaders) == 1`, `scheme, tok, ok := strings.Cut(authHeaders[0], " ")`, `ok && strings.EqualFold(scheme, "Bearer")`, and `subtle.ConstantTimeCompare([]byte(tok), d.httpToken) == 1`; on failure set `w.Header().Set("WWW-Authenticate", `Bearer realm="mcp-hub"`)` and return `401 Unauthorized` JSON error.
       4. Route check: only `r.URL.Path == "/mcp"` is served; every other path (including `/v1/health`, `/v1/reload`, `/v1/tools/call`, `/`) returns `404 Not Found` JSON error.
       5. Shutdown check: `if d.isShuttingDown()` -> `503 Service Unavailable`.
       6. Mode validation: extract `mode, params := extractLoopbackMCPParams(r)` (query `?mode=`, `?profile=`, `?cwd=` taking precedence over headers `X-Hub-Mode`, `X-Hub-Profile`, `X-Hub-Cwd`; empty `mode` defaults to `ModeMeta`). Reject unknown `mode` with `400 Bad Request`.
       7. Attach `*httpSessionSlot` to `r.Context()`, invoke `d.streamableHandler.ServeHTTP(w, r)`, and immediately finalize session tracking/cleanup via `d.finalizeHTTPSession(slot)` as designed in Section 2.1.
     - Inside `d.streamableServerForRequest(req *http.Request) *mcp.Server`:
       - Mint `sessionID := "http-" + rand.Text()`.
       - Extract `mode, params := extractLoopbackMCPParams(req)`.
       - Build per-session `*mcp.Server`:
         - `ModeMeta`: `d.buildMetaMCPServer(sessionID, params, func() string { return sessionID })`.
         - `ModePassthrough`:
           - If `req.Header.Get("Mcp-Protocol-Version") >= "2026-07-28"`: return lightweight capability-only `*mcp.Server` (`Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}`, `GetSessionID: func() string { return sessionID }`) so `server/discover` probe does not spawn and kill stdio subprocesses!
           - Else: resolve view for `params.cwd`, acquire session upstreams with `req.Context()`, and call `d.buildPassthroughMCPServer(upstreams, func() string { return sessionID })`.
       - Store `slot.sessionID` and `slot.mcpServer` on the request-scoped slot and return `mcpServer`.
  4. **Daemon Lifecycle (`internal/daemon/server.go`):**
     - In `Daemon.Run`:
       - After binding `api.sock`:
         - If `d.listenAddr == ""`: best-effort remove any stale `config.HTTPTokenPath(d.runtimeDir)`.
         - If `d.listenAddr != ""`: bind TCP loopback listener, generate & write `http.token`, construct `d.streamableHandler` + `tcpServer`, record `boundHTTPAddr`/`httpTokenPath`/`httpToken`, start `tcpServer.Serve(tcpLn)` goroutine. On any setup error, close UDS listener + remove `api.sock`, call `d.abortStartup()`, return error.
       - Call `d.markReady()`, log `"daemon listening"` (including `"http_listen_addr"` and `"http_token_path"` when enabled — NEVER the token value!).
       - Wait on `ctx.Done()` or `serveErrCh` (either UDS or TCP server exiting unexpectedly triggers full graceful shutdown of both servers + resources!).
     - In `shutdown` & `shutdownResources`:
       - Call `d.sessionCancel()`, `d.markSyncShuttingDown()`, `d.closeActiveHTTPSessions()`.
       - Shut down BOTH `udsServer` and `tcpServer` (if non-nil) cleanly within `shutdownTimeout` (falling back to `Close()` on error) and drain both `serveErrCh` results.
       - Call `d.closeActiveConns()` (which marks `d.shuttingDown = true` and closes both UDS `activeConns` AND any remaining `activeHTTPSessions`), wait `d.sessionWG.Wait()` + `d.syncWG.Wait()`, close `d.pool` + OAuth handlers, remove `api.sock` AND remove `http.token` (when `tokenPath != ""`).
  5. **Per-Server `strict_destructive` Wiring (`internal/daemon/meta.go`):**
     - Replace `cfg.Policy.StrictDestructive` -> `cfg.Policy.EffectiveStrictDestructive(rt.srvName)` at `meta.go:674`.
     - Replace `view.cfg.Policy.StrictDestructive` -> `view.cfg.Policy.EffectiveStrictDestructive(rt.srvName)` at `meta.go:784`.
     - Replace `policy.StrictDestructive` -> `policy.EffectiveStrictDestructive(srvName)` at `meta.go:923`.
  6. **Transient Untrust->Re-Trust Tracking Race Fix (`internal/daemon/meta.go:996-1012`):**
     - In `discardUntrustedUpstream`'s preserved-spec branch (`if stillActive && spec.Equal(activeSpec)`):
       - For `spec.Normalized().Scope == config.ScopeShared`: call `d.trackRepoServer(poolKey, view.repoPath, srvName, activeSrv, activeSpec)` so a live shared upstream whose `acquireUpstream` returned `errRepoUntrusted` before reaching line 980 is GUARANTEED to be tracked (and therefore evictable on future `hub untrust` + reload).
       - For `spec.Normalized().Scope == config.ScopeSession`: close `u` if `u != nil` (`_ = u.Close()`), because `acquireUpstream` / `acquireAndCheckRugPull` is returning `errRepoUntrusted` and the caller will never use or untrack `u`; also call `d.updateTrackedRepoServer(poolKey, activeSrv, activeSpec)` if other sessions already track `poolKey` without disturbing other sessions' live upstreams.
  7. **Reload & Sync Hygiene (`internal/daemon/reload.go`, `internal/daemon/sync.go`, `internal/daemon/server.go`):**
     - `reload.go`: in `handleReload`, if `newCfg.Daemon.Listen != oldCfg.Daemon.Listen`, log an `Info` notice (`"daemon.listen changed in config.toml; restart daemon to apply listener change"`).
     - `sync.go`: in `cloneRepoCatalogForSync`, prune repo entries removed from `view.repoServers` on full sync (`serverFilter == ""`).
     - `server.go:1148` (`actionableAuthHint`): handle `config.AuthBearer`, `config.AuthOAuth`, and `default` (`config.AuthNone` -> `fmt.Sprintf("configure auth = \"bearer\" or \"oauth\" for server %q in config.toml", serverName)`) explicitly instead of recommending `hub login` for `auth = "none"` servers.
- **Tests:**
  - `internal/daemon/http_mcp_test.go` *(new)*:
    - Startup & discovery: default (disabled) binds no TCP port, omits `http_listen_addr`/`http_token_path` in `/v1/health`, and cleans up stale `http.token`; enabled (`127.0.0.1:0` and `[::1]:0` if IPv6 loopback available) writes `0600` 64-hex `http.token`, reports bound addr + token path in `/v1/health`, never logs the token secret, and deletes `http.token` on shutdown!
    - Config `[daemon].listen` vs `Options.ListenAddr` / `ListenAddrOverride` precedence; invalid non-loopback addresses (`0.0.0.0:0`, `:8080`, `192.168.1.1:8080`) fail `daemon.New` cleanly.
    - Security hardening (table-driven):
      - Missing `Authorization`, wrong scheme (`Basic ...`), wrong bearer token, prefix/suffix token, duplicate `Authorization` headers -> `401 Unauthorized` with `WWW-Authenticate: Bearer realm="mcp-hub"`.
      - Non-loopback `Host` (`evil.com:8765`, `127.0.0.1.nip.io:8765`, `:8765`) -> `403 Forbidden`.
      - Non-loopback / invalid `Origin` (`https://evil.com`, `null`, `http://127.0.0.1.evil.com`, duplicate `Origin`) -> `403 Forbidden`.
      - Loopback `Origin` (`http://localhost:3000`, `http://127.0.0.1:5173`, `https://[::1]:8443`) + valid Bearer -> allowed!
      - Unknown paths (`/v1/health`, `/v1/reload`, `/v1/tools/call`, `/`) with valid Bearer -> `404 Not Found`.
      - Unsupported `?mode=bogus` / `X-Hub-Mode: bogus` -> `400 Bad Request`.
    - Functional MCP over Streamable HTTP (using real `mcp.NewClient` + `mcp.StreamableClientTransport` with `Authorization: Bearer <token>`):
      - Default `meta` mode: `ListTools` returns exact 4 static tools (`discover_tools`, `call_read`, `call_write`, `call_destructive`), `discover_tools`, `call_read`, `call_write`, destructive deny/elicitation ask, progress notifications, cancellation!
      - `passthrough` mode (`?mode=passthrough` AND `X-Hub-Mode: passthrough`): lists `<server>__<tool>`, calls session-scoped & shared upstreams, respects `?profile=` / `X-Hub-Profile` and `?cwd=` / `X-Hub-Cwd` (including trusted repo servers!).
      - Session teardown & leak-free verification:
        - `DELETE /mcp` (via `clientSession.Close()`) immediately reaps session-scoped stdio subprocess PID (`ESRCH`) while leaving shared upstreams running!
        - Idle `HTTPSessionTimeout` (e.g. `100ms` in test) closes idle session and reaps session-scoped stdio subprocess PID!
        - Failed `initialize` (malformed/non-init POST) leaks zero session upstreams!
        - Daemon shutdown with active Streamable HTTP session + hanging standalone SSE `GET /mcp` exits cleanly within timeout and reaps all subprocess PIDs + removes `http.token`!
  - `internal/daemon/meta_test.go`:
    - Per-server `strict_destructive = true` (under global `false`) escalates unannotated tool to `destructive` across `discover`, `call_write` rejection (`tier mismatch`), `call_destructive` enforcement, and call-time rug-pull drift!
    - Per-server `strict_destructive = false` (under global `true`) allows unannotated non-destructive-verb tool as `write` while STILL escalating unannotated destructive-verb tool (`delete_item`) to `destructive`!
    - Regression tests for `discardUntrustedUpstream` transient untrust->re-trust race:
      - `ScopeShared`: live shared upstream not yet in `d.trackedRepo` gets registered in `d.trackedRepo` and IS evicted on subsequent `hub untrust` + `POST /v1/reload`.
      - `ScopeSession`: discarded `u` is closed (`!u.Healthy()`) without killing another live session's tracked upstream.
  - `internal/daemon/server_test.go`:
    - `actionableAuthHint` for `AuthNone`, `AuthBearer` (with and without `AuthEnv`), and `AuthOAuth`.
    - `POST /v1/reload` rejects invalid `[daemon].listen` with `400`, accepts valid `[daemon].listen` change and logs restart notice.
- **Acceptance command:**
  ```bash
  go test -race -count=1 -cover ./internal/daemon/... && golangci-lint run ./internal/daemon/...
  ```

---

### WP7 — `cmd/hub` & `README.md`: `--listen` Flag, Bare `hub sync` Repo Support, Validation Hygiene, E2E Tests & Docs (Wave 5)

- **Depends on:** WP1–WP6.
- **Owned files:**
  - `cmd/hub/daemon.go`
  - `cmd/hub/auth.go`
  - `cmd/hub/manage.go`
  - `cmd/hub/sync.go`
  - `cmd/hub/main_test.go`
  - `cmd/hub/auth_test.go`
  - `cmd/hub/sync_test.go`
  - `cmd/hub/e2e_test.go`
  - `README.md`
- **Out of scope:** `internal/*`, `sdk/*`, `Makefile`, `go.mod`.
- **Specification:**
  1. **`hub daemon --listen` (`cmd/hub/daemon.go`):**
     - Add flag: `listenFlag := fs.String("listen", "", "opt-in loopback TCP address for Streamable HTTP /mcp (overrides [daemon].listen)")`.
     - Detect whether `--listen` was explicitly supplied via `fs.Visit(func(f *flag.Flag) { if f.Name == "listen" { listenSet = true } })`.
     - If `listenVal := strings.TrimSpace(*listenFlag); listenVal != ""`: eagerly validate via `netutil.ValidateLoopbackListenAddr(listenVal)`; on error print to stderr + usage and return `exitUsage`.
     - Pass `ListenAddr: listenVal`, `ListenAddrOverride: listenSet` into `daemon.Options`.
     - Update `printDaemonUsage` with `--listen`.
  2. **Consistent POSIX env-var validation (`cmd/hub/auth.go`, `cmd/hub/manage.go`):**
     - In `cmd/hub/auth.go` (`resolveLoginClientSecret`): replace manual `strings.Cut(..., "=")` with `netutil.ValidateEnvVarName("--client-secret-env", rawSecretEnv)` before checking `clientID == ""` and `os.LookupEnv(rawSecretEnv)`.
     - In `cmd/hub/manage.go` (`parseAddArgs`): when `flags.authEnv != ""`, replace manual `strings.Cut(..., "=")` with `netutil.ValidateEnvVarName("auth_env", flags.authEnv)`.
  3. **Bare `hub sync` inside a trusted repo (`cmd/hub/sync.go`):**
     - When `len(merged.RepoServers) > 0` AND (`serverFilter == ""` OR `slices.Contains(merged.RepoServers, serverFilter)`):
       - **Online path:** if `api.sock` exists, call `daemon.NewClient(sockPath).Sync(ctx, daemon.SyncRequest{Server: serverFilter, Cwd: cwd})`. On success return `(report, true, nil)`. On non-unreachable daemon error return error; if daemon is unreachable, fall through to offline path.
       - **Offline path:**
         - If `serverFilter != ""` (single repo server): preserve existing offline repo sync (`executeOfflineRepoSync`, never touching global `catalog.json`).
         - If `serverFilter == ""` (bare `hub sync` with trusted repo servers):
           - Build repo-aware `pool.Options` whose `OAuthHandlerFactory` maps ONLY servers in `repoSet` to `daemon.TokenStoreKey(merged.RepoPath, spec.Name)` (leaving global servers on `spec.Name`).
           - Clone `existing` and delete any keys in `repoSet` before calling `catalog.SyncAll(ctx, merged.Config, syncExisting, "", cwd, mergedPoolOpts)`.
           - Check `ctx.Err()`.
           - Build `globalOnlyCat := nextCat.Clone()`, delete every key not in `cfg.Servers` (stripping ALL repo servers!), and call `catalog.Save(catPath, globalOnlyCat)`.
           - Return `(report, false, nil)`.
     - Keep existing global-only path untouched when `len(merged.RepoServers) == 0` (preserving compatibility with `/v1/reload`-only stub tests and forbidden-repo fallback).
  4. **Documentation (`README.md`):**
     - Document opt-in loopback Streamable HTTP `/mcp` listener in Architecture diagram, Runtime Paths table (`http.token`), CLI Usage (`hub daemon --listen 127.0.0.1:8765`), Configuration (`[daemon] listen = "..."`, `[policy.servers.<name>] strict_destructive = true`), security model (`Host`/`Origin`/`Bearer`, loopback-only, `/mcp`-only), `?mode=meta|passthrough` / `?profile=` / `?cwd=` and `X-Hub-*` headers, destructive-verb auto-escalation rules & precedence, and an example Streamable HTTP MCP client config.
- **Tests:**
  - `cmd/hub/main_test.go`:
    - `hub daemon --help` mentions `--listen`.
    - `hub daemon --listen 0.0.0.0:8080` and `--listen :8080` fail with `exitUsage` (2).
    - `hub add ... --auth-env 123INVALID` rejected via `netutil.ValidateEnvVarName` (plus existing `=` redaction still verified).
  - `cmd/hub/auth_test.go`:
    - `hub login ... --client-id cid --client-secret-env 123INVALID` rejected via `netutil.ValidateEnvVarName` (plus existing `=` redaction still verified).
  - `cmd/hub/sync_test.go`:
    - Bare `hub sync` inside a trusted repo with BOTH global and trusted repo servers:
      - Offline: report includes BOTH global and trusted repo servers (including repo OAuth server using repo-scoped token key!), global `catalog.json` persists global server and NEVER contains repo server!
      - Online (with running daemon): delegates to `POST /v1/sync` with `Cwd`, updates daemon's in-memory repo catalog AND persists ONLY global server to `catalog.json`!
      - Untrusted repo server is NEVER executed by bare `hub sync`!
  - `cmd/hub/e2e_test.go`:
    - **Real-binary E2E test for loopback Streamable HTTP `/mcp`:**
      - Start real `bin/hub daemon --listen 127.0.0.1:0`, read `http_listen_addr` & `http_token_path` from `GET /v1/health` over `api.sock`, read `0600` `http.token`, verify daemon stderr log contains the address and token path and NEVER contains the token secret!
      - Verify security rejections against the live binary: missing/wrong Bearer -> `401` + `WWW-Authenticate`, non-loopback `Host` -> `403`, non-loopback `Origin` -> `403`, `/v1/health` on TCP -> `404`.
      - Connect a real `mcp.StreamableClientTransport` client in default `meta` mode -> `discover_tools`, `call_read`, destructive-verb auto-escalation (`delete_*` unannotated tool blocked by `call_write` and denied by `call_destructive`), per-server `strict_destructive` enforcement, and `call_read` against a trusted repo server (`?cwd=`)!
      - Connect a real `mcp.StreamableClientTransport` client in `?mode=passthrough` with a session-scoped stdio server -> call tool -> close client (`DELETE /mcp`) -> assert session subprocess PID exited (`ESRCH`)!
      - Stop daemon cleanly (`SIGTERM`) -> assert `http.token` and `api.sock` are both removed!
    - **Existing E2E OAuth refresh test (`cmd/hub/e2e_test.go:1994-2017`):** automatically verifies RFC 8707 `resource` validation end-to-end against `MockOAuthMCPServer`! Add explicit assertion on `oauthSrv.LastRefreshParams().Get("resource") == oauthSrv.Endpoint()`.
- **Acceptance commands:**
  ```bash
  make fmt && make lint && make test && make build && make test-sdk
  ```

---

## 5. Verification & Gate Plan

After all 5 waves complete, run the complete deterministic gate suite:

1. **Formatting & Linting (`golangci-lint v2.15.0`):**
   ```bash
   make fmt
   make lint
   ```
   Must pass with `0` issues and empty `go mod tidy -diff`.
2. **Full Race Test Suite & Coverage Gate:**
   ```bash
   make test
   go tool cover -func=coverage.out | awk '$1 != "total:" && $2 ~ /^[A-Z]/ { gsub("%","",$3); if ($3+0 < 80.0) print $0 }'
   ```
   Must achieve `>= 85.0%` total coverage and `0` exported functions `< 80.0%`.
3. **Production Binary Build & Import-Boundary Verification:**
   ```bash
   make build
   go list -f '{{.Deps}}' ./cmd/hub | tr ' ' '\n' | grep -E 'internal/testutil' && exit 1 || true
   go list -f '{{.Imports}}' ./internal/pool ./internal/auth | grep -E 'internal/config' && exit 1 || true
   ```
   Must confirm `bin/hub` never imports `internal/testutil` and `internal/pool` / `internal/auth` never import `internal/config`.
4. **SDK Integration Tests:**
   ```bash
   make test-sdk
   ```
   Must pass both TypeScript (`sdk/ts`) and Python (`sdk/py`) test suites against the newly built `bin/hub`.

---

## 6. Risks & Mitigations

| Risk | Mitigation |
|---|---|
| `go-sdk@v1.9.1` `Client.Connect` sends `server/discover` (`2026-07-28`) before falling back to `initialize` (`2025-11-25`) on stateful `StreamableHTTPHandler`, which calls `getServer(req)` twice | In `passthrough` mode, `streamableServerForRequest` returns a lightweight capability-only `*mcp.Server` when `MCP-Protocol-Version >= 2026-07-28` (avoiding wasted stdio spawns), and `finalizeHTTPSession` immediately releases session upstreams whenever `mcpServer.Sessions()` is empty after `ServeHTTP` returns. |
| Hanging standalone SSE `GET /mcp` streams could block `http.Server.Shutdown` during daemon stop | `tcpHTTPServer.BaseContext` returns `d.sessionCtx`, and shutdown calls `d.sessionCancel()` + `d.closeActiveHTTPSessions()` (closing every tracked `*mcp.ServerSession`) BEFORE `tcpHTTPServer.Shutdown`, unblocking `streamableServerConn.hangResponse` immediately. |
| Destructive-verb escalation could unexpectedly reclassify existing test tools | Audited every tool name across `internal/catalog`, `internal/daemon`, `cmd/hub`, and `sdk`: all existing destructive tools already carried `DestructiveHint: true`, and no unannotated test tool contains any of the 12 destructive verb tokens. Explicit `DestructiveHint: false`, `ReadOnlyHint: true`, and valid SHA-256 `read_only_overrides` retain strict precedence. |
| `/etc/hosts` tampering could resolve `localhost` to a non-loopback address | `listenLoopbackTCP` validates the configured string via `netutil.ValidateLoopbackListenAddr` AND verifies `ln.Addr().(*net.TCPAddr).IP.IsLoopback()` after binding, immediately closing the listener on mismatch. |
| `BurntSushi/toml` encoding of `*bool` (`strict_destructive = false`) or empty `[daemon]` | Verified `BurntSushi/toml@v1.6.0/encode.go:678-704`: `reflect.Ptr` `omitempty` skips only `nil` (so `&false` encodes `strict_destructive = false`), and `reflect.Struct` `omitempty` skips zero-value `DaemonConfig`. Covered by round-trip tests in `internal/config/store_test.go`. |
| Bare `hub sync` inside a repo could break `/v1/reload`-only stub tests or leak repo servers into global `catalog.json` | Online `POST /v1/sync` delegation triggers only when `len(merged.RepoServers) > 0`; offline bare sync explicitly deletes every non-global entry before `catalog.Save`. |
