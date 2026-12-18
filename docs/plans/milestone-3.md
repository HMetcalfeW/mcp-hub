# Milestone 3 Implementation Plan — `mcp-hub` HTTP/SSE Upstreams, OAuth 2.1, Progress/Cancellation, Repo Trust & F7

- **Repository:** `/Users/hunter/projects/mcp-hub` (`github.com/HMetcalfeW/mcp-hub`, Go 1.27.4, baseline `5cae5ce`)
- **Pinned dependencies (zero new external dependencies):** `github.com/modelcontextprotocol/go-sdk v1.9.1`, `github.com/BurntSushi/toml v1.6.0`, `github.com/google/jsonschema-go v0.4.3`, `github.com/itchyny/gojq v0.12.19`, `github.com/stretchr/testify v1.12.1`, `golang.org/x/oauth2 v0.35.0` (already in `go.mod` / `go.sum`; promoted from indirect to direct by WP6 via `go mod tidy`)
- **Tooling & Gates:** `golangci-lint` v2.15.0, GNU Make 3.81 (`make fmt`, `make lint`, `make test`, `make build`), coverage `>= 85.0%` overall and `>= 80.0%` per exported function.

---

## 1. Goal and Non-Goals

### Goal

Deliver Milestone 3 of `mcp-hub`: remote MCP upstream support over **Streamable HTTP** with automatic **legacy SSE fallback**, **Bearer** (`auth_env`) and **OAuth 2.1** authentication (`hub login` / `hub logout`, PKCE S256, RFC 9728 PRM, RFC 8414 AS metadata, RFC 7591 DCR + optional preregistered client, `0600` `tokens.json` with automatic daemon token refresh and `[auth_required]` reporting), **end-to-end progress and cancellation forwarding** across both `passthrough` and `meta` modes, **per-session repo-local `.mcp-hub.toml` configuration with SHA-256 hash-pinned trust** (`hub trust` / `hub untrust`, strictly forbidding `[policy]` and `read_only_overrides`), and Milestone 1 polish fix **F7** (race-free, byte-preserving early client disconnect cancellation before `mcpServer.Run`).

### Non-Goals (Deferred to Milestone 4)

- Direct CLI tool invocation commands (`hub call`, `hub schema`).
- TypeScript and Python client SDKs.
- Optional `hub import` config migration helper.
- Proxying MCP prompts, resources, roots, or sampling callbacks.
- Any network listener on the daemon (`api.sock` remains local Unix domain socket only; `hub login` binds an ephemeral loopback `127.0.0.1:0` OAuth callback server only for the duration of the interactive login flow).

---

## 2. Architecture & Design

### 2.1 High-Level Data Flow

```text
  MCP Client (Claude Code / Cursor / Codex)
       │  stdin / stdout (MCP JSON-RPC: 2025-11-25 or 2026-07-28)
       │  supports _meta.progressToken + notifications/cancelled
       ▼
  hub stdio --mode passthrough|meta [--profile <p>]
       │  1. EnsureRunning via hubd.lock (propagating MCP_HUB_AUTH_DIR)
       │  2. HTTP/1.1 GET /v1/mcp (Upgrade: mcp-jsonrpc, X-Hub-Cwd, X-Hub-Mode, X-Hub-Profile)
       ▼
  $RUNTIME_DIR/api.sock (0600 inside 0700 dir)
       │
       ▼
  hub daemon (internal/daemon)
       ├── Effective per-cwd config: global config.toml + trusted .mcp-hub.toml
       │   (untrusted/changed repo servers stay non-runnable as [untrusted];
       │    repo [policy]/read_only_overrides rejected; global names win conflicts)
       ├── F7 earlyDisconnectWatcher: cancels acquireSessionUpstreams if socket closes
       │   before mcpServer.Run while preserving any pipelined initialize bytes
       ├── Progress & cancellation bridge (passthrough + meta):
       │   callCtx cancellation -> upstream notifications/cancelled
       │   upstream progress (string token) -> non-blocking queue -> NotifyProgress(normalized token)
       └── Upstream Pool (internal/pool) + Catalog (internal/catalog) + Auth (internal/auth)
            ├── transport="stdio"  -> CommandTransport (-pgid teardown)
            └── transport="http"   -> StreamableClientTransport (observing RoundTripper)
                                       ├── 401/403 -> *auth.AuthRequiredError / ErrForbidden (NO SSE fallback)
                                       ├── 400/404/405 on connect -> legacy SSEClientTransport fallback
                                       ├── post-session 404 (incl. JSON-RPC 404) -> ErrSessionReset (NO retry)
                                       └── auth="oauth" -> DaemonOAuthHandler + FileStore (0600 tokens.json)
                                           auth="bearer" -> BearerRoundTripper (envLookup(auth_env))

  Interactive CLI commands (cmd/hub):
       ├── hub add <name> --url <url> [--auth none|bearer|oauth] [--auth-env VAR] [--scope shared|session]
       ├── hub login <server> [--no-browser] [--client-id ...] [--client-secret-env VAR]
       │      -> loopback 127.0.0.1:0 callback + go-sdk AuthorizationCodeHandler (PKCE S256, RFC 9728, DCR)
       │      -> persists TokenRecord to $AUTH_DIR/tokens.json (0600 + flock)
       ├── hub logout <server>     -> deletes TokenRecord + best-effort daemon reload (evicts shared conn)
       ├── hub trust [path|--list] -> audits servers, verifies no [policy]/read_only_overrides, pins SHA-256
       └── hub untrust [path]      -> removes trust entry + best-effort daemon reload (evicts repo shared conns)
```

### 2.2 Verified `go-sdk v1.9.1` Invariants

Every builder MUST preserve these source-verified `go-sdk v1.9.1` contracts:

1. **`mcp.StreamableClientTransport` (`go-sdk/mcp/streamable.go:2500-2850`)**:
   - `MaxRetries` governs ONLY standalone GET SSE reconnects; POST requests are never retried by `MaxRetries`.
   - `Write` retries a POST once ONLY on HTTP 401/403 when `OAuthHandler != nil && Authorize(ctx, req, resp) == nil`.
   - `Authorize(ctx, req, resp)` MUST drain and close `resp.Body`; any returned error is wrapped with `%w` and `jsonrpc2.ErrRejected`.
   - `setMCPHeaders` (`streamable.go:2688-2691`) ignores `*oauth2.RetrieveError{ErrorCode: "invalid_grant"}` so interactive handlers can fall through to 401->`Authorize`, but aborts on any other `TokenSource.Token()` error (including expired token with empty `RefreshToken`). Therefore `PersistingTokenSource.Token()` MUST return `*auth.AuthRequiredError` whose `Unwrap()` returns ONLY `ErrAuthRequired` (NOT `*oauth2.RetrieveError`), so the daemon aborts immediately with a typed `ErrAuthRequired` without sending a wasted unauthenticated POST!
   - `checkResponse` (`streamable.go:2829-2848`): post-init HTTP 404 wraps `mcp.ErrSessionMissing`, EXCEPT when the 404 response body decodes as a JSON-RPC error response (in which case it returns early at line 2833 without wrapping `ErrSessionMissing`). Other non-2xx statuses return untyped status-text errors. Therefore `internal/pool/http.go` MUST use a status-observing `http.RoundTripper` to detect:
     - 401/403 during connect (record auth error, cancel probe ctx, NEVER fall back to SSE);
     - 400/404/405 on POST during connect (Streamable HTTP unsupported -> fall back to `SSEClientTransport`);
     - HTTP 404 after initialization on any request carrying `Mcp-Session-Id` (even with a JSON-RPC error body -> mark unhealthy and wrap `pool.ErrSessionReset`, NEVER retrying `CallTool`).
   - `Client.Connect(ctx, t, nil)` (`client.go:320-397`) tries `2026-07-28` (`server/discover`) first and breaks to legacy `2025-11-25` (`initialize`) on any non-modern error, which would double-hit 401/`Authorize` unless short-circuited. The status-observing `RoundTripper` and `observingOAuthHandler` MUST cancel the per-connect `probeCtx` immediately upon recording an auth error so `initialize` aborts before making a second HTTP request.
   - `http.Client.Timeout` MUST remain `0` on clients passed to `StreamableClientTransport` and `SSEClientTransport` because a non-zero client timeout terminates long-lived SSE streams; bound handshake/list/call lifetimes via `context.Context` and transport dial/TLS timeouts instead.
2. **`mcp.SSEClientTransport` (`go-sdk/mcp/sse.go:428-610`)**:
   - Has NO `OAuthHandler` field; inject bearer/OAuth headers and detect 401/403 via custom `http.RoundTripper` on `HTTPClient`.
   - Connect with `&mcp.ClientSessionOptions{ProtocolVersion: LegacyProtocolVersion}` (`"2025-11-25"`) to go straight to `initialize` without wasting a `server/discover` round-trip.
3. **`auth.OAuthHandler` & `auth.AuthorizationCodeHandler` (`go-sdk/auth/authorization_code.go:203-807`)**:
   - Non-interactive daemon code MUST implement `auth.OAuthHandler` directly (`DaemonOAuthHandler`) rather than reusing `AuthorizationCodeHandler` with a failing fetcher (which still makes PRM/AS/DCR network calls and returns `nil` on non-`insufficient_scope` 403, triggering a duplicate POST).
   - Interactive `hub login` uses `auth.NewAuthorizationCodeHandler(&auth.AuthorizationCodeHandlerConfig{...})` with loopback `127.0.0.1:0` `AuthorizationCodeFetcher` (populating `Code`, `State`, `Iss`), `RequestRefreshToken: true`, `AcceptUnadvertisedIss: true`, DCR `Metadata` (`GrantTypes: []string{"authorization_code", "refresh_token"}`, `ResponseTypes: []string{"code"}`, `TokenEndpointAuthMethod: "none"`, `ClientName: "mcp-hub"`), optional `PreregisteredClient` (`*oauthex.ClientCredentials`), and `NewTokenSource` persisting `{oauth2.Config, oauth2.Token, Resource}` atomically to `0600` `tokens.json` on exchange and on every refresh.
   - `oauthex` discovery enforces an SSRF guard blocking non-loopback private IPs while permitting HTTPS and loopback `127.0.0.1`/`localhost` (enabling hermetic `httptest.NewServer` OAuth tests).
4. **Cancellation & Progress Forwarding (`go-sdk/mcp/shared.go:586-599`, `mcp/server.go:1649`)**:
   - Canceling downstream `callCtx` passed to `cs.CallTool(callCtx, params)` automatically transmits `notifications/cancelled` upstream with the upstream JSON-RPC request ID.
   - `CallToolParams.SetProgressToken(t)` PANICS on `float64` (which JSON numbers unmarshal into from `_meta.progressToken`; only `int`, `int32`, `int64`, `string` are accepted). ALWAYS mint a unique **string** upstream progress token (`"hub-prog-<seq>"`) per in-flight call and map it back to the normalized downstream token (converting whole-number `float64` and `json.Number` to `int64`) when calling `req.Session.NotifyProgress(fwdCtx, params)`.
   - `ClientOptions.ProgressNotificationHandler` executes synchronously on `jsonrpc2`'s sequential notification queue; dispatch into a bounded per-call channel via non-blocking `select` and forward in a dedicated goroutine using a bounded per-send timeout derived from downstream `callCtx`, draining cleanly before `CallToolWithProgress` returns.

### 2.3 Key Design Decisions (All Resolved)

- **`architect decided:` Clean acyclic package layering** — Wave 1 runs `internal/config` (WP1) and `internal/auth` (WP2) in parallel with zero mutual dependency; Wave 2 `internal/pool` (WP3) imports `internal/auth` and has **zero import of `internal/config`**; Wave 3 `internal/catalog` (WP4) imports `config`, `auth`, `guard`, `pool`; Wave 4 `internal/daemon` (WP5) wires all internal packages; Wave 5 `cmd/hub` (WP6) wires CLI, docs, `go mod tidy`, and full E2E.
- **`architect decided:` `auth_env` is permitted on `scope = "shared"` HTTP servers** — unlike subprocess `env` forwarding (which leaks session secrets into shared child processes and remains forbidden on `shared` stdio and all `http` servers), `auth_env` names a single env var read by the daemon for an HTTP upstream whose natural default scope is `shared`.
- **`architect decided:` Repo-local `.mcp-hub.toml` walk stops at `.git` root or checks `cwd` only** — `FindRepoConfig(cwd)` first checks whether `cwd` sits inside a git repository (`.git` directory or worktree file). If so, it walks upward from `cwd` to that `.git` root (inclusive) for the nearest `.mcp-hub.toml`; if no `.git` ancestor exists, it checks `cwd` alone so stray files in `$HOME` or `/tmp` are never silently picked up.
- **`architect decided:` Repo-local `.mcp-hub.toml` strictly forbids `[policy]` and `read_only_overrides` via TOML key inspection** — `LoadRepoConfig` inspects `md.Keys()` from `toml.Decode` (not just non-zero struct fields) so even `[policy]` with default/zero values or `read_only_overrides = []` fails closed with `ErrRepoPolicyForbidden`. Global server names always win collisions (`ConflictedServers`); repo servers never silently shadow global servers.
- **`architect decided:` Default `trusted.json` path derives from `filepath.Dir(ConfigPath())`** — ensures any test or user setting `MCP_HUB_CONFIG` automatically isolates `trusted.json` alongside `config.toml` without touching `~/.config/mcp-hub/trusted.json`.
- **`architect decided:` Per-repo pool keys and in-memory repo catalog overlays isolate repos in the shared daemon** — global servers use plain `name` in `d.pool`, `d.cat` (`catalog.json`), and `d.serverErrors`. Trusted repo servers use internal key `"repo:" + shortSHA256(repoPath) + ":" + name` in `d.pool`/`d.serverErrors`/`d.syncInflight` and an in-memory per-`repoPath` catalog map (`d.repoCats`) while still exposing logical `<server>__<tool>` names to that session's MCP client. Global `catalog.json` never persists repo servers, repos never collide or leak across `cwd`s, and `POST /v1/reload` immediately evicts shared repo upstreams whose `.mcp-hub.toml` was untrusted, removed, or modified.
- **`architect decided:` Manifest tags follow existing `name[tag]` syntax** — consistent with existing M2 tests (`search_test.go:353`: `broken[error], github[3], redis[unindexed]`), new manifest statuses format as `name[auth_required]` and `name[untrusted]` (preserving exact compatibility with existing manifest parsers and tests).
- **`architect decided:` `AuthRequiredError.Unwrap()` returns `ErrAuthRequired` only** — prevents `go-sdk`'s `setMCPHeaders` from matching `*oauth2.RetrieveError{ErrorCode: "invalid_grant"}` and sending a wasted unauthenticated POST after a failed refresh; transient non-OAuth refresh network errors are returned unwrapped (not `ErrAuthRequired`).
- **`architect decided:` `POST /v1/reload` reconciles OAuth token state** — reloading clears `auth_required` error caches for OAuth servers that now have stored tokens (after `hub login`) and evicts live shared OAuth upstreams whose tokens were deleted (after `hub logout`).
- **`architect decided:` `hub untrust` exits `1` when the target path was not trusted** — matches `hub rm`'s non-zero exit on missing entry so scripts detect typos cleanly.
- **`architect decided:` F7 uses `SetReadDeadline`-interrupted prefetching with happens-before handoff** — `earlyDisconnectWatcher` synchronously drains `br.Buffered()`, spawns one goroutine reading up to 64 KiB from `conn` until EOF/error (immediately canceling `acquireCtx`) or `StopAndBuildTransport()` (`stopping.Store(true)` + `conn.SetReadDeadline(time.Now())` + `<-done` + `conn.SetReadDeadline(time.Time{})`), replaying prefetched bytes ahead of `conn` into `mcp.IOTransport` with zero data race and zero lost first bytes.

---

## 3. Wave Dependency Graph & Work Packages

### 3.1 Wave Graph

```text
  Wave 1 (parallel)            Wave 2                 Wave 3                    Wave 4                    Wave 5
 ┌──────────────────────┐
 │ WP1: internal/config │──────────────────────────────────────────────┐
 │ (http, auth paths,   │                                              │
 │  repo trust)         │                                              ▼
 └──────────────────────┘                                     ┌──────────────────┐   ┌──────────────────┐   ┌──────────────────────┐
 ┌──────────────────────┐     ┌────────────────────┐          │ WP4:             │──►│ WP5:             │──►│ WP6: cmd/hub +       │
 │ WP2: internal/auth   │────►│ WP3: internal/pool │─────────►│ internal/catalog │   │ internal/daemon  │   │ README.md +          │
 │ (OAuth 2.1, store,   │     │ (HTTP/SSE,         │          │ (hash, auth_req, │   │ (repo cwd, auth, │   │ go.mod tidy +        │
 │  daemon handler, RT) │     │  progress, cancel) │          │  untrusted)      │   │  progress, F7)   │   │ full E2E             │
 └──────────────────────┘     └────────────────────┘          └──────────────────┘   └──────────────────┘   └──────────────────────┘
```

### 3.2 Disjoint File Ownership Matrix

| WP | Wave | Depends On | Owned Files (Strictly Disjoint) |
|---|---|---|---|
| **WP1** | 1 | none | `internal/config/config.go`, `internal/config/paths.go`, `internal/config/store.go`, `internal/config/trust.go`, `internal/config/config_test.go`, `internal/config/paths_test.go`, `internal/config/trust_test.go` |
| **WP2** | 1 | none | `internal/auth/errors.go`, `internal/auth/store.go`, `internal/auth/handler.go`, `internal/auth/roundtripper.go`, `internal/auth/login.go`, `internal/auth/store_test.go`, `internal/auth/handler_test.go`, `internal/auth/roundtripper_test.go`, `internal/auth/login_test.go` |
| **WP3** | 2 | WP2 | `internal/pool/spec.go`, `internal/pool/pool.go`, `internal/pool/upstream.go`, `internal/pool/http.go`, `internal/pool/progress.go`, `internal/pool/mockserver_test.go`, `internal/pool/pool_test.go`, `internal/pool/http_test.go`, `internal/pool/progress_test.go` |
| **WP4** | 3 | WP1, WP2, WP3 | `internal/catalog/types.go`, `internal/catalog/hash.go`, `internal/catalog/sync.go`, `internal/catalog/search.go`, `internal/catalog/hash_test.go`, `internal/catalog/sync_test.go`, `internal/catalog/search_test.go` |
| **WP5** | 4 | WP1, WP2, WP3, WP4 | `internal/daemon/types.go`, `internal/daemon/lock.go`, `internal/daemon/client.go`, `internal/daemon/server.go`, `internal/daemon/passthrough.go`, `internal/daemon/meta.go`, `internal/daemon/early_disconnect.go`, `internal/daemon/lock_test.go`, `internal/daemon/client_test.go`, `internal/daemon/server_test.go`, `internal/daemon/passthrough_test.go`, `internal/daemon/meta_test.go`, `internal/daemon/early_disconnect_test.go` |
| **WP6** | 5 | WP1, WP2, WP3, WP4, WP5 | `cmd/hub/main.go`, `cmd/hub/manage.go`, `cmd/hub/sync.go`, `cmd/hub/stdio.go`, `cmd/hub/auth.go`, `cmd/hub/trust.go`, `cmd/hub/main_test.go`, `cmd/hub/sync_test.go`, `cmd/hub/auth_test.go`, `cmd/hub/trust_test.go`, `cmd/hub/e2e_test.go`, `README.md`, `go.mod`, `go.sum` |

> **Wave 1–4 `go.mod`/`go.sum` Pre-Flight Note:** `golang.org/x/oauth2 v0.35.0` is already present in `go.mod` and `go.sum`. Wave 1–4 builders MUST NOT touch `go.mod` or `go.sum`, and MUST run package-scoped `golangci-lint run ./internal/<pkg>/...` rather than `make lint`. **WP6** runs `go mod tidy` (promoting `golang.org/x/oauth2` to direct `require`) and runs full repository gates (`make fmt`, `make lint`, `make test`, `make build`).

---

### 3.3 WP1 — `internal/config` (HTTP/Auth Schema, Auth/Trust Paths & Repo-Local Trust Store)

- **Wave:** 1 (parallel with WP2)
- **Depends on:** none
- **Owned files:**
  - `internal/config/config.go`
  - `internal/config/paths.go`
  - `internal/config/store.go`
  - `internal/config/trust.go` (new)
  - `internal/config/config_test.go`
  - `internal/config/paths_test.go`
  - `internal/config/trust_test.go` (new)

#### Go Interface & Type Contracts (`package config`)

```go
package config

const (
	// Existing M1/M2 constants preserved unchanged, plus:
	TransportHTTP = "http"

	AuthNone   = "none"
	AuthBearer = "bearer"
	AuthOAuth  = "oauth"

	EnvAuthDir         = "MCP_HUB_AUTH_DIR"
	RepoConfigFileName = ".mcp-hub.toml"

	CurrentTrustVersion = 1
)

var (
	// Existing M1/M2 errors preserved unchanged, plus:
	ErrRepoPolicyForbidden = errors.New("repo config forbids policy and read_only_overrides")
	ErrRepoServerConflict  = errors.New("repo server conflicts with global server")
	ErrInvalidTrustStore   = errors.New("invalid trust store")
)

type ServerConfig struct {
	Transport         string             `toml:"transport"`
	Command           string             `toml:"command,omitempty"`
	Args              []string           `toml:"args,omitempty"`
	URL               string             `toml:"url,omitempty"`
	Auth              string             `toml:"auth,omitempty"`
	AuthEnv           string             `toml:"auth_env,omitempty"`
	Scope             string             `toml:"scope,omitempty"`
	Profiles          []string           `toml:"profiles,omitempty"`
	Tags              []string           `toml:"tags,omitempty"`
	Env               []string           `toml:"env,omitempty"`
	MaxInflight       int                `toml:"max_inflight,omitempty"`
	ReadOnlyOverrides []ReadOnlyOverride `toml:"read_only_overrides,omitempty"`
}

// Paths (internal/config/paths.go)
func AuthDir() (string, error)            // MCP_HUB_AUTH_DIR -> $XDG_DATA_HOME/mcp-hub -> ~/Library/Application Support/mcp-hub (darwin) | ~/.local/share/mcp-hub (other)
func TokensPath(authDir string) string    // filepath.Join(authDir, "tokens.json")
func TrustedPath(configDir string) string // filepath.Join(configDir, "trusted.json")
func DefaultTrustedPath() (string, error) // TrustedPath(filepath.Dir(ConfigPath()))

// Repo-local config & trust store (internal/config/trust.go)
type TrustStatus string

const (
	TrustStatusTrusted   TrustStatus = "trusted"
	TrustStatusUntrusted TrustStatus = "untrusted"
	TrustStatusChanged   TrustStatus = "changed"
)

type RepoConfig struct {
	Path    string                  // canonical absolute path to .mcp-hub.toml
	SHA256  string                  // lowercase 64-hex SHA-256 of raw file bytes
	Servers map[string]ServerConfig // normalized, validated server configs
}

func (r *RepoConfig) SortedServerNames() []string

type TrustEntry struct {
	Path      string    `json:"path"`
	SHA256    string    `json:"sha256"`
	TrustedAt time.Time `json:"trusted_at"`
}

type TrustStore struct { /* path string */ }

func NewTrustStore(path string) *TrustStore
func (s *TrustStore) Path() string
func (s *TrustStore) Trust(repoConfigPath, sha256Hex string) (TrustEntry, error)
func (s *TrustStore) Untrust(repoConfigPath string) (removed bool, err error)
func (s *TrustStore) ListTrusted() ([]TrustEntry, error)
func (s *TrustStore) CheckTrust(repoConfigPath, sha256Hex string) (TrustStatus, *TrustEntry, error)

type MergedConfig struct {
	Config            *Config
	RepoPath          string
	TrustStatus       TrustStatus
	RepoServers       []string                // sorted trusted repo server names merged into Config
	UntrustedServers  map[string]ServerConfig // repo servers when status != trusted (NEVER runnable)
	ConflictedServers []string                // sorted repo server names colliding with global config
}

func FindRepoConfig(cwd string) (path string, found bool, err error)
func LoadRepoConfig(path string) (*RepoConfig, error)
func MergeRepoConfig(global *Config, repo *RepoConfig, status TrustStatus) *MergedConfig
func ResolveRepoConfig(global *Config, cwd string, store *TrustStore) (*MergedConfig, error)
```

#### Behavioral Specifications

1. **HTTP/Auth Validation & Normalization (`config.go`)**:
   - `ServerConfig.Normalized()`:
     - Default `Transport` = `TransportStdio`.
     - Default `Scope` = `ScopeSession` when `TransportStdio`, `ScopeShared` when `TransportHTTP`.
     - Default `Auth` = `AuthNone` when `TransportHTTP` (leave empty for `stdio` so invalid `auth` on `stdio` is still caught).
   - `ValidateServer(name, srv)`:
     - When `transport == TransportStdio`: require non-blank `Command`; reject non-empty `URL`, `Auth`, `AuthEnv`; preserve all existing `Scope`/`Env` checks.
     - When `transport == TransportHTTP`:
       - Reject non-empty `Command`, `len(Args) > 0`, `len(Env) > 0`.
       - Validate `URL`: non-empty, `url.Parse`, reject `u.User != nil` (no embedded credentials), reject `#` fragment, require non-empty `u.Hostname()`. Allow `scheme == "https"`, or `scheme == "http"` ONLY when `isLoopbackHost(u.Hostname())` (`strings.EqualFold(host, "localhost")` or `netip.ParseAddr(host)` with `addr.IsLoopback()`, covering `127.0.0.1`, `127.x.y.z`, and `[::1]`). Reject plaintext `http://` to non-loopback hosts and all other schemes.
       - `Scope`: default `ScopeShared`; allow `ScopeShared` or `ScopeSession`.
       - `Auth`: default `AuthNone`; allow `AuthNone`, `AuthBearer`, `AuthOAuth`.
       - When `Auth == AuthBearer`: require non-empty `AuthEnv`; check `strings.Cut(srv.AuthEnv, "=")` — if `=` present, return error mentioning only the key before `=` (NEVER echoing the secret value!); require `envNamePattern.MatchString(srv.AuthEnv)`.
       - When `Auth == AuthNone` or `AuthOAuth`: reject non-empty `AuthEnv`.
     - Reject any other transport.
2. **Auth & Trust Paths (`paths.go`)**:
   - `resolveAuthDir(goos, getenv, userHomeDir)`: `MCP_HUB_AUTH_DIR` > `$XDG_DATA_HOME/mcp-hub` > `~/Library/Application Support/mcp-hub` (darwin) | `~/.local/share/mcp-hub` (other).
   - `TokensPath(authDir)` -> `filepath.Join(authDir, "tokens.json")`.
   - `TrustedPath(configDir)` -> `filepath.Join(configDir, "trusted.json")`.
   - `DefaultTrustedPath()` -> calls `ConfigPath()`, returns `TrustedPath(filepath.Dir(cfgPath))`.
3. **Repo-Local Config & Trust Store (`trust.go`)**:
   - `FindRepoConfig(cwd)`:
     - Empty `cwd` or non-existent dir -> `"", false, nil`.
     - Canonicalize `cwd` (`filepath.Abs` + `filepath.EvalSymlinks`).
     - Search upward for `.git` (file or directory) to find `repoRoot`.
     - If `repoRoot` found: walk upward from `cwd` to `repoRoot` (inclusive), returning the first regular file `.mcp-hub.toml` (canonical path).
     - If no `.git` found: check ONLY `filepath.Join(cwd, ".mcp-hub.toml")`.
   - `LoadRepoConfig(path)`:
     - Canonicalize `path`, read raw file bytes, compute lowercase hex SHA-256.
     - `md, err := toml.Decode(string(data), cfg)` into `&Config{Servers: make(map[string]ServerConfig)}`.
     - Inspect `md.Keys()`:
       - If any key has `k[0] == "policy"` -> return `fmt.Errorf("%w: ...", ErrRepoPolicyForbidden)`.
       - If any key has `len(k) >= 3 && k[0] == "servers" && k[2] == "read_only_overrides"` -> return `fmt.Errorf("%w: ...", ErrRepoPolicyForbidden)`.
     - Reject `md.Undecoded()` with `ErrInvalidConfig`.
     - Validate every server (`len(srv.ReadOnlyOverrides) > 0` also returns `ErrRepoPolicyForbidden`; `ValidateServer` validates fields) and store normalized copies.
   - `TrustStore`:
     - JSON envelope `{ "version": 1, "entries": map[string]TrustEntry }` saved atomically (`0700` dir, `0600` temp file + `Sync` + `Rename`) under exclusive `flock` on `<path>.lock` (reusing `lockConfigFile` from `store.go`).
     - `canonicalPath`: `filepath.Abs` + `filepath.EvalSymlinks`; for `Untrust` when target file no longer exists, resolve symlinks on parent dir + `filepath.Base` so deleted files can still be untrusted.
     - `Trust` validates 64-hex `sha256Hex`, lowercases it, records `TrustedAt: time.Now().UTC()`.
     - `CheckTrust` returns `TrustStatusTrusted` (exact hash match), `TrustStatusChanged` (path exists, hash differs), or `TrustStatusUntrusted` (path absent).
   - `MergeRepoConfig(global, repo, status)`:
     - Clones `global` (preserving global `Policy` untouched).
     - Iterates `repo.SortedServerNames()`:
       - Collision with `global.Servers[name]` -> append to `ConflictedServers` (never override global!).
       - Else if `status == TrustStatusTrusted` -> add to `Config.Servers[name]` and `RepoServers`.
       - Else -> add to `UntrustedServers[name]` (NEVER in `Config.Servers`!).
   - `ResolveRepoConfig(global, cwd, store)`: composes `FindRepoConfig` -> `LoadRepoConfig` -> `CheckTrust` (if `store != nil`, else `TrustStatusUntrusted`) -> `MergeRepoConfig`.

#### Required Tests (WP1)

- **Positive:** HTTP server TOML round-trip (`none`, `bearer`, `oauth`, default `scope = "shared"`, explicit `scope = "session"`, `https://`, `http://127.0.0.1:8080/mcp`, `http://localhost:8080`, `http://[::1]:8080`); `AuthDir()` precedence on darwin and linux, `TokensPath`, `TrustedPath`, `DefaultTrustedPath`; `FindRepoConfig` inside nested git subdir, git worktree (`.git` file), and standalone `cwd`; `LoadRepoConfig` SHA-256 determinism & server normalization; `TrustStore` `Trust`/`CheckTrust`/`ListTrusted`/`Untrust` (including symlinked paths, `0600` file perms, concurrent `flock` writes, untrusting deleted file); `MergeRepoConfig` & `ResolveRepoConfig` for trusted, untrusted, changed-hash, and global-collision cases.
- **Negative:** HTTP server with plaintext non-loopback `http://example.com/mcp`, `http://10.0.0.1/mcp`, `ws://localhost`, embedded credentials `https://user:secret@host/mcp`, URL fragment, non-empty `command`/`args`/`env`; `auth = "bearer"` with missing `auth_env`, `auth_env = "TOKEN=supersecret"` (assert error does NOT contain `"supersecret"`!), invalid env name; `auth = "none"` or `"oauth"` with non-empty `auth_env`; `stdio` with non-empty `url`/`auth`/`auth_env`; `FindRepoConfig` does NOT walk above `.git` root and does NOT walk up outside a git repo; `LoadRepoConfig` rejects `[policy]`, `[policy.tools]`, `policy.strict_destructive = false`, `[[servers.x.read_only_overrides]]`, empty `read_only_overrides = []` with `ErrRepoPolicyForbidden`; `TrustStore` rejects invalid SHA-256, corrupt JSON (`ErrInvalidTrustStore`), untrust of unknown path returns `removed=false`.

#### Acceptance Command (WP1)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/config && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/config/...
```

---

### 3.4 WP2 — `internal/auth` (OAuth 2.1 Store, Non-Interactive Daemon Handler, RoundTrippers & Interactive Login)

- **Wave:** 1 (parallel with WP1; **ZERO import of `internal/config`, `internal/pool`, `internal/catalog`, or `internal/daemon`**)
- **Depends on:** none
- **Owned files:**
  - `internal/auth/errors.go`
  - `internal/auth/store.go`
  - `internal/auth/handler.go`
  - `internal/auth/roundtripper.go`
  - `internal/auth/login.go`
  - `internal/auth/store_test.go`
  - `internal/auth/handler_test.go`
  - `internal/auth/roundtripper_test.go`
  - `internal/auth/login_test.go`

#### Go Interface & Type Contracts (`package auth`)

```go
package auth

var (
	ErrAuthRequired  = errors.New("authentication required")
	ErrForbidden     = errors.New("access forbidden")
	ErrTokenNotFound = errors.New("token not found")
	ErrInvalidStore  = errors.New("invalid token store")
)

//nolint:revive // AuthRequiredError matches the ErrAuthRequired sentinel name in package auth.
type AuthRequiredError struct {
	Server   string
	Endpoint string
	Hint     string
	Reason   string
}

func NewAuthRequiredError(server, endpoint, hint, reason string) *AuthRequiredError
func (e *AuthRequiredError) Error() string
func (e *AuthRequiredError) Unwrap() error // returns ErrAuthRequired ONLY (never *oauth2.RetrieveError)

// --- Token Store (store.go) ---
const CurrentStoreVersion = 1

type TokenRecord struct {
	Server       string           `json:"server"`
	Endpoint     string           `json:"endpoint"`
	Token        *oauth2.Token    `json:"token"`
	ClientID     string           `json:"client_id,omitempty"`
	ClientSecret string           `json:"client_secret,omitempty"`
	AuthURL      string           `json:"auth_url,omitempty"`
	TokenURL     string           `json:"token_url,omitempty"`
	AuthStyle    oauth2.AuthStyle `json:"auth_style,omitempty"`
	Scopes       []string         `json:"scopes,omitempty"`
	Resource     string           `json:"resource,omitempty"`
	UpdatedAt    time.Time        `json:"updated_at"`
}

func (r TokenRecord) OAuth2Config() *oauth2.Config
func (r TokenRecord) Clone() TokenRecord

type Store interface {
	Get(server string) (*TokenRecord, error)
	Put(record TokenRecord) error
	Delete(server string) error
	List() ([]TokenRecord, error)
}

type FileStore struct { /* path string */ }

func NewFileStore(path string) *FileStore
func (s *FileStore) Path() string
func (s *FileStore) Get(server string) (*TokenRecord, error)
func (s *FileStore) Put(record TokenRecord) error
func (s *FileStore) Delete(server string) error
func (s *FileStore) List() ([]TokenRecord, error)

// --- Non-Interactive Daemon Handler & Persisting TokenSource (handler.go) ---
type PersistingTokenSource struct { /* mu, store, record, httpClient, logger, current, refreshTS */ }

func NewPersistingTokenSource(store Store, record TokenRecord, httpClient *http.Client, logger *slog.Logger) (*PersistingTokenSource, error)
func (s *PersistingTokenSource) Token() (*oauth2.Token, error)

type DaemonOAuthHandlerOptions struct {
	Server     string
	Endpoint   string
	Store      Store
	HTTPClient *http.Client
	Logger     *slog.Logger
}

type DaemonOAuthHandler struct { /* ... */ }

var _ mcpauth.OAuthHandler = (*DaemonOAuthHandler)(nil)

func NewDaemonOAuthHandler(opts DaemonOAuthHandlerOptions) *DaemonOAuthHandler
func (h *DaemonOAuthHandler) TokenSource(ctx context.Context) (oauth2.TokenSource, error)
func (h *DaemonOAuthHandler) Authorize(ctx context.Context, req *http.Request, resp *http.Response) error

// --- HTTP RoundTrippers for Bearer & SSE OAuth (roundtripper.go) ---
type BearerRoundTripperOptions struct {
	Server    string
	Endpoint  string
	EnvVar    string
	EnvLookup func(string) (string, bool) // default os.LookupEnv
	Base      http.RoundTripper           // default http.DefaultTransport
}

func NewBearerRoundTripper(opts BearerRoundTripperOptions) http.RoundTripper

type OAuthRoundTripperOptions struct {
	Server   string
	Endpoint string
	Handler  mcpauth.OAuthHandler
	Base     http.RoundTripper // default http.DefaultTransport
}

func NewOAuthRoundTripper(opts OAuthRoundTripperOptions) http.RoundTripper

// --- Interactive Loopback Login & Logout (login.go) ---
type LoginOptions struct {
	Server          string
	Endpoint        string
	Store           Store
	ClientID        string
	ClientSecret    string
	NoBrowser       bool
	OpenBrowser     func(ctx context.Context, rawURL string) error // optional override; default OS open/xdg-open
	PromptOut       io.Writer                                      // default io.Discard
	HTTPClient      *http.Client
	CallbackTimeout time.Duration // default 3m
	Logger          *slog.Logger
}

type LoginResult struct {
	Server     string
	Endpoint   string
	Scopes     []string
	ExpiresAt  time.Time
	HasRefresh bool
}

func Login(ctx context.Context, opts LoginOptions) (*LoginResult, error)
func Logout(store Store, server string) error
```

#### Behavioral Specifications

1. **`FileStore` (`store.go`)**:
   - `0700` parent directory (explicit `Chmod`), `0600` temp file + `Sync` + `Close` + atomic `Rename`, serialized via exclusive `flock` on sibling `<path>.lock` (`0600`).
   - `Get` on missing file or absent server returns `nil, ErrTokenNotFound`. `List` returns sorted cloned records (empty slice if file missing). `Delete` is idempotent.
   - `Put` rejects empty `Server` or nil `Token`, sets `UpdatedAt` to UTC now if zero, merges into locked store so concurrent updates to different servers never clobber each other.
   - Never log `AccessToken`, `RefreshToken`, or `ClientSecret`.
2. **`PersistingTokenSource` & `DaemonOAuthHandler` (`handler.go`)**:
   - `PersistingTokenSource.Token()` (mutex-serialized):
     - If `current != nil && current.Valid()` -> return cloned token.
     - If `current == nil || current.RefreshToken == "" || record.TokenURL == ""` -> return `nil, NewAuthRequiredError(server, endpoint, "run `hub login "+server+"`", "access token expired without refresh token")`.
     - Refresh using `oauth2Cfg.TokenSource(refreshCtx, expiredToken)` with a dedicated refresh HTTP client (`Timeout: 15s`, cloned transport from `opts.HTTPClient`, never mutating caller's client).
     - On `*oauth2.RetrieveError`: return `nil, NewAuthRequiredError(server, endpoint, "run `hub login "+server+"`", "token refresh failed ("+retrieveErr.ErrorCode+")")` — `Unwrap()` returns ONLY `ErrAuthRequired` so `go-sdk`'s `setMCPHeaders` aborts immediately!
     - On transient network error (not `*oauth2.RetrieveError`): return the network error directly.
     - On refresh success: if `newTok.RefreshToken == ""` preserve old `RefreshToken`; update `current` and `record`; persist via `store.Put(record)` (log warning if persistence fails without breaking the active token); return cloned token.
   - `DaemonOAuthHandler.TokenSource(ctx)`:
     - If `h.store == nil` -> `nil, NewAuthRequiredError(...)`.
     - Reads `rec, err := h.store.Get(h.server)`: on `ErrTokenNotFound` -> `nil, NewAuthRequiredError(...)`; on endpoint mismatch (`!sameEndpoint(rec.Endpoint, h.endpoint)`) -> `nil, NewAuthRequiredError(..., "stored token belongs to a different endpoint")`.
     - Caches `PersistingTokenSource` keyed by `(rec.UpdatedAt, rec.Endpoint)` under `h.mu` so concurrent requests share one refresh mutex while fresh `hub login` writes are picked up immediately without restarting the daemon!
   - `DaemonOAuthHandler.Authorize(ctx, req, resp)`:
     - ALWAYS drain and close `resp.Body` (`defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()`).
     - `401 Unauthorized` -> `*AuthRequiredError` with `hub login <server>` hint.
     - `403 Forbidden` -> parse `WWW-Authenticate` via `oauthex.ParseWWWAuthenticate`: if Bearer challenge has `error="insufficient_scope"` -> `*AuthRequiredError` naming `hub login <server>`; otherwise return `fmt.Errorf("%w: server %q returned HTTP 403 Forbidden", ErrForbidden, h.server)` (NEVER return `nil`!).
3. **`AuthRoundTripper` (`roundtripper.go`)**:
   - Never mutate incoming `*http.Request` (always `req.Clone(req.Context())`).
   - `BearerRoundTripper`: resolves token via `envLookup(EnvVar)`; empty/missing -> `*AuthRequiredError` hinting `set environment variable <EnvVar>` (never echoing secret). Injects `Authorization: Bearer <tok>`. On response `401` -> drain & close `resp.Body`, return `nil, *AuthRequiredError`. On `403` -> drain & close `resp.Body`, return `nil, ErrForbidden` (or `*AuthRequiredError` on `insufficient_scope`).
   - `OAuthRoundTripper` (used by `SSEClientTransport`): gets `ts` from `Handler.TokenSource(ctx)` -> `ts.Token()`, injects `Authorization: Bearer <tok>`. On response `401` or `403` -> delegate to `Handler.Authorize(ctx, cloned, resp)` (which drains & closes `resp.Body` and returns `*AuthRequiredError` / `ErrForbidden`).
4. **`Login` & `Logout` (`login.go`)**:
   - Binds loopback TCP listener `127.0.0.1:0` using `net.ListenConfig.Listen(ctx, "tcp", "127.0.0.1:0")`, serves `/callback` with `ReadHeaderTimeout: 10s`, delivers `(code, state, iss, oauthErr)` once via `sync.Once` + buffered channel, returns HTML-escaped status page, shuts down cleanly in `defer`.
   - Builds `mcpauth.NewAuthorizationCodeHandler` with `RedirectURL`, `RequestRefreshToken: true`, `AcceptUnadvertisedIss: true`, `Client`, `PreregisteredClient` (when `ClientID != ""`), `DynamicClientRegistrationConfig` (`GrantTypes: ["authorization_code", "refresh_token"]`, `ResponseTypes: ["code"]`, `TokenEndpointAuthMethod: "none"`, `ClientName: "mcp-hub"`), `AuthorizationCodeFetcher` (extracts `resource` query param, prints URL to `PromptOut`, optionally opens browser, waits for callback or timeout/cancel), and `NewTokenSource` (persists `TokenRecord` to `Store` — failing login if `Store.Put` fails — and returns `PersistingTokenSource`).
   - Triggers OAuth via `StreamableClientTransport` probe (`DisableStandaloneSSE: true, MaxRetries: -1`); if no token was persisted and server returned 400/404/405 (legacy SSE-only server), probes `GET` with `Accept: text/event-stream` and invokes `handler.Authorize` on `401`. Succeeds as soon as `savedRecord != nil`; returns clear error if server never requested auth (`200 OK`).
   - Default browser opener uses `open` on darwin and `xdg-open` on linux (`exec.CommandContext` with `//nolint:gosec`).

#### Required Tests (WP2)

- **Positive:** `FileStore` `Put`/`Get`/`List`/`Delete`, `0700`/`0600` permissions, concurrent `Put` for distinct servers preserves both; `PersistingTokenSource` valid cached token, automatic refresh on expired token with refresh-token rotation persisted to `FileStore`, refresh response omitting `refresh_token` retains prior refresh token; `DaemonOAuthHandler` returns cached `TokenSource`, detects external `FileStore` update (`hub login` while daemon running); `BearerRoundTripper` & `OAuthRoundTripper` inject header without mutating caller request; full `Login` against local `httptest.NewServer` OAuth 2.1 AS (RFC 9728 PRM + RFC 8414 AS metadata + RFC 7591 DCR + PKCE S256 verification + RFC 9207 `iss` + code exchange + `FileStore` persistence), preregistered client (`ClientID` + `ClientSecret`), legacy SSE-only OAuth server login (`POST` 405 -> `GET` 401 -> `Authorize`), `NoBrowser: true`, `Logout`.
- **Negative:** `FileStore` corrupt JSON (`ErrInvalidStore`), missing server (`ErrTokenNotFound`), invalid `Put` (empty server / nil token); `PersistingTokenSource` expired without refresh token -> `ErrAuthRequired`, `invalid_grant` -> `ErrAuthRequired` (assert `!errors.As(err, &retrieveErr)`!), transient TCP/DNS error -> NOT `ErrAuthRequired`; `DaemonOAuthHandler` missing token -> `ErrAuthRequired`, endpoint mismatch -> `ErrAuthRequired`, `Authorize` on 401 -> `ErrAuthRequired` (body closed), 403 `insufficient_scope` -> `ErrAuthRequired`, plain 403 -> `ErrForbidden` (non-nil, body closed); `BearerRoundTripper` missing env var -> `ErrAuthRequired`, 401 -> `ErrAuthRequired`, 403 -> `ErrForbidden`; `Login` state mismatch, callback OAuth `error=access_denied`, callback timeout/cancel, server returning 200 without auth challenge, `Store.Put` failure fails login; `Logout` validation error on nil store or empty server.

#### Acceptance Command (WP2)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/auth && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/auth/...
```

---

### 3.5 WP3 — `internal/pool` (HTTP/SSE Upstreams, Status Observer, Progress & Cancellation)

- **Wave:** 2
- **Depends on:** WP2 (`internal/auth`) — **ZERO import of `internal/config`**
- **Owned files:**
  - `internal/pool/spec.go`
  - `internal/pool/pool.go`
  - `internal/pool/upstream.go`
  - `internal/pool/http.go` (new)
  - `internal/pool/progress.go` (new)
  - `internal/pool/mockserver_test.go`
  - `internal/pool/pool_test.go`
  - `internal/pool/http_test.go` (new)
  - `internal/pool/progress_test.go` (new)

#### Go Interface & Type Contracts (`package pool`)

```go
package pool

const (
	// Existing M1/M2 constants preserved unchanged, plus:
	TransportStdio = "stdio"
	TransportHTTP  = "http"

	AuthNone   = "none"
	AuthBearer = "bearer"
	AuthOAuth  = "oauth"
)

var (
	// Existing M1/M2 errors preserved unchanged, plus:
	ErrSessionReset = errors.New("upstream HTTP session expired")
)

type UpstreamSpec struct {
	Name        string
	Transport   string   // "stdio" (default) or "http"
	Command     string
	Args        []string
	URL         string
	Auth        string   // "", "none", "bearer", "oauth" (http only)
	AuthEnv     string   // env var name only when Auth == "bearer"
	Scope       string   // "session" (default stdio) or "shared" (default http)
	Env         []string // allowed env var names (stdio + session only)
	MaxInflight int      // <= 0 defaults to DefaultMaxInflight (8)
}

type Options struct {
	Logger              *slog.Logger
	ClientInfo          *mcp.Implementation
	ConnectTimeout      time.Duration
	ListToolsTimeout    time.Duration
	TerminateDuration   time.Duration
	EnvLookup           func(string) (string, bool)
	StderrWriter        func(serverName string) io.Writer
	HTTPClient          *http.Client // optional base client (transport/TLS cloned; Timeout kept 0 for SSE)
	TokenStore          auth.Store
	OAuthHandlerFactory func(spec UpstreamSpec) mcpauth.OAuthHandler
}

// Progress forwarding (progress.go)
type ProgressUpdate struct {
	Progress float64
	Total    float64
	Message  string
}

type ProgressSink func(ctx context.Context, update ProgressUpdate)

// CallTool preserves existing signature, delegating to CallToolWithProgress(ctx, toolName, rawArgs, nil).
func (u *Upstream) CallTool(ctx context.Context, toolName string, rawArgs json.RawMessage) (*mcp.CallToolResult, error)
func (u *Upstream) CallToolWithProgress(ctx context.Context, toolName string, rawArgs json.RawMessage, sink ProgressSink) (*mcp.CallToolResult, error)
```

#### Behavioral Specifications

1. **Spec & Pool (`spec.go`, `pool.go`)**:
   - `UpstreamSpec.Normalized()`: defaults `Transport` -> `TransportStdio`, `Scope` -> `ScopeSession` (stdio) / `ScopeShared` (http), `Auth` -> `AuthNone` (http).
   - `UpstreamSpec.Validate()`: enforces transport-specific fields (`stdio` vs `http`), HTTPS-or-loopback-HTTP URL guard (no userinfo/fragment), `Auth` enum, and `AuthEnv` var-name-only rule without echoing secrets.
   - `UpstreamSpec.Equal(other)`: includes `Transport`, `URL`, `Auth`, `AuthEnv`.
   - `connectUpstream` dispatches `TransportHTTP` to `connectHTTP` (`http.go`) and `TransportStdio` to existing stdio connect path, attaching the `Upstream`'s `progressTracker` via `ClientOptions.ProgressNotificationHandler` on **both** stdio and HTTP/SSE clients!
2. **HTTP/SSE Transport, Auth Short-Circuit & Session 404 (`http.go`)**:
   - `httpStatusObserver` + `observingRoundTripper`:
     - During `phaseConnecting`:
       - Records `sawStreamableUnsupported = true` when a `POST` receives HTTP `400`, `404`, or `405`.
       - On HTTP `401`: records `*auth.AuthRequiredError` and immediately invokes `cancelProbe()` so `Client.Connect` does NOT fall through from `server/discover` to `initialize`!
       - On HTTP `403`: checks `WWW-Authenticate` (`insufficient_scope` -> `*auth.AuthRequiredError`, else `auth.ErrForbidden`) and invokes `cancelProbe()`.
     - During `phaseConnected`:
       - When a request carries `Mcp-Session-Id` and receives HTTP `404` (regardless of whether the body is plain text or JSON-RPC error!): sets `sessionReset.Store(true)`.
   - `observingOAuthHandler` wraps `DaemonOAuthHandler` (or `OAuthHandlerFactory` result): if `TokenSource` or `Authorize` returns `auth.ErrAuthRequired` or `auth.ErrForbidden`, records it on `observer` and invokes `cancelProbe()`.
   - Connect sequence in `connectHTTP`:
     1. Build streaming `*http.Client` with `Timeout: 0` (cloning transport/TLS from `opts.httpClient`).
     2. Try `mcp.StreamableClientTransport{Endpoint: spec.URL, HTTPClient: streamClient, OAuthHandler: oauthHandler, MaxRetries: 2}` with `probeCtx`.
     3. On error: if `observer.AuthErr() != nil` or `errors.Is(err, auth.ErrAuthRequired)` or `errors.Is(err, auth.ErrForbidden)` -> return auth error immediately (NEVER fall back to SSE!). If `connectCtx.Err() != nil` -> return error.
     4. If `observer.ShouldFallbackToSSE()` (`400`/`404`/`405` on `POST`): try `mcp.SSEClientTransport{Endpoint: spec.URL, HTTPClient: sseClient}` (using `auth.NewOAuthRoundTripper` for `oauth` or `auth.NewBearerRoundTripper` for `bearer`, wrapped by `sseObserver`) with `&mcp.ClientSessionOptions{ProtocolVersion: LegacyProtocolVersion}`. Check `sseObserver.AuthErr()` on failure!
     5. On success: `observer.markConnected()`, run `listTools(ctx, session, opts.listToolsTimeout)` (checking `AuthErr`/`SessionReset` on error and closing `session` on failure), return `&Upstream{pgid: 0, httpObserver: observer, progress: tracker, ...}`.
   - Runtime session reset handling (`upstream.go`):
     - In `CallToolWithProgress` and `RefreshTools`: if `errors.Is(err, mcp.ErrSessionMissing)` or `(u.httpObserver != nil && u.httpObserver.ConsumeSessionReset())`:
       - Mark `u.healthy.Store(false)`, `u.setLastError(ErrSessionReset.Error())`, `u.closeDone()`, close `u.session` (waking `monitor()` to evict from pool), and return `nil, fmt.Errorf("%w: %w", ErrSessionReset, err)` — **NEVER retry `CallTool`!**
     - In `CallToolWithProgress` and `RefreshTools`: if `errors.Is(err, auth.ErrAuthRequired)`: set `u.setLastError(err.Error())` and return `err`.
3. **Progress & Cancellation (`progress.go`)**:
   - `progressTracker` mounted on every `Upstream` (stdio and HTTP/SSE).
   - When `sink != nil`:
     - Mints unique string token `"hub-prog-" + strconv.FormatUint(seq.Add(1), 10)` and sets `params.SetProgressToken(tok)` (guaranteed string -> never panics).
     - Registers `progressSub{ctx: ctx, ch: make(chan ProgressUpdate, 32), done: make(chan struct{})}` and runs a per-call forwarder goroutine calling `sink(fwdCtx, update)` with 2s per-send timeout derived from `ctx`.
     - `dispatch(req)` acquires `mu.RLock()`, looks up string token, performs non-blocking `select { case sub.ch <- update: default: }` so a slow downstream client NEVER stalls `jsonrpc2`'s sequential notification loop!
     - `defer tracker.unregister(tok)` acquires `mu.Lock()`, deletes token, closes `sub.ch`, unlocks, and waits `<-sub.done` so all delivered progress updates flush BEFORE `CallToolWithProgress` returns and zero goroutines leak.
   - Cancellation: `ctx` is passed directly to `u.session.CallTool(ctx, params)`; canceling `ctx` triggers `go-sdk` to send `notifications/cancelled` upstream and unblocks the progress forwarder goroutine immediately.

#### Required Tests (WP3)

- **Positive:**
  - `UpstreamSpec` validation/normalization/equality for `http` (`none`, `bearer`, `oauth`, default `shared` scope).
  - Streamable HTTP connect + `Tools()` + `CallTool` + `Close` against real `mcp.NewStreamableHTTPHandler` over `httptest.NewServer`.
  - Automatic legacy SSE fallback against real `mcp.NewSSEHandler` (rejecting POST with 405, plus 400 and 404 cases) over `httptest.NewServer`.
  - Bearer HTTP (Streamable and SSE) and OAuth HTTP (Streamable and SSE, including automatic token refresh via `FileStore`) end-to-end.
  - Post-session HTTP 404 (both plain 404 AND 404 with JSON-RPC error body!) marks upstream unhealthy, returns `ErrSessionReset` WITHOUT retrying `CallTool` (assert upstream call count == 1), and next `Pool.Acquire` establishes a fresh session!
  - `CallToolWithProgress` over both stdio and Streamable HTTP: forwards ordered `ProgressUpdate` events to `sink`, flushes before return, handles concurrent calls with independent tokens.
  - Cancellation: canceling `ctx` mid-call sends `notifications/cancelled` upstream (upstream handler observes `ctx.Done()`!).
- **Negative:**
  - 401 Unauthorized on Streamable HTTP (`auth=none`, `auth=bearer`, `auth=oauth`) returns `auth.ErrAuthRequired`, hits server ONCE (no double-hit from `server/discover` -> `initialize`!), and NEVER attempts SSE GET fallback!
  - 403 Forbidden (plain and `insufficient_scope`) does NOT fall back to SSE and does NOT retry POST twice.
  - Missing bearer env var fails before sending HTTP request with `auth.ErrAuthRequired`.
  - Slow/blocked `ProgressSink` does NOT stall upstream notifications or deadlock; canceling `ctx` unblocks promptly with zero goroutine leaks under `-race`.
  - Invalid HTTP specs (non-loopback `http://`, `command` set on `http`, `auth_env` with `=`, `auth_env` set with `oauth`) fail `Validate()`.

#### Acceptance Command (WP3)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/pool && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/pool/...
```

---

### 3.6 WP4 — `internal/catalog` (HTTP Static Hash, `auth_required` Persistence & `untrusted` Manifest/Search)

- **Wave:** 3
- **Depends on:** WP1 (`internal/config`), WP2 (`internal/auth`), WP3 (`internal/pool`)
- **Owned files:**
  - `internal/catalog/types.go`
  - `internal/catalog/hash.go`
  - `internal/catalog/sync.go`
  - `internal/catalog/search.go`
  - `internal/catalog/hash_test.go`
  - `internal/catalog/sync_test.go`
  - `internal/catalog/search_test.go`

#### Go Interface & Type Contracts (`package catalog`)

```go
package catalog

const (
	// Existing CurrentVersion = 1 preserved, plus exported status constants:
	StatusIndexed      = "indexed"
	StatusUnindexed    = "unindexed"
	StatusError        = "error"
	StatusAuthRequired = "auth_required"
	StatusUntrusted    = "untrusted"

	SyncStatusOK           = "ok"
	SyncStatusError        = "error"
	SyncStatusAuthRequired = "auth_required"
)

type ServerEntry struct {
	Name             string      `json:"name"`
	StaticConfigHash string      `json:"static_config_hash"`
	SyncedAt         time.Time   `json:"synced_at"`
	AuthRequired     bool        `json:"auth_required,omitempty"`
	LastError        string      `json:"last_error,omitempty"`
	Tools            []ToolEntry `json:"tools,omitempty"`
}

// Existing FormatManifest and Search signatures preserved 100% unchanged, plus:
func FormatManifestWithUntrusted(cat *Catalog, cfg *config.Config, untrusted map[string]config.ServerConfig, profile string) string
func SearchWithUntrusted(cat *Catalog, cfg *config.Config, untrusted map[string]config.ServerConfig, profile string, req SearchRequest) SearchResponse
```

#### Behavioral Specifications

1. **`StaticConfigHash` (`hash.go`)**:
   - Include `Transport`, `Command`, `Args`, `URL`, `Auth` (`omitempty`, normalized for `http`), `AuthEnv` (`omitempty`, stripping any accidental `=value` suffix so secrets can never enter the hash), and sorted `Env` names. NEVER read live tokens or env var values!
   - Keeping `Auth` and `AuthEnv` `omitempty` preserves exact existing SHA-256 hashes for `stdio` servers.
2. **Cold Sync (`sync.go`)**:
   - Permit both `config.TransportStdio` and `config.TransportHTTP` in `SyncServer`.
   - Update `serverToUpstreamSpec` to populate `Transport`, `URL`, `Auth`, `AuthEnv` alongside stdio fields.
   - When `syncPool.Acquire` returns `err` matching `errors.Is(err, auth.ErrAuthRequired)`:
     - Persist `ServerEntry{Name, StaticConfigHash, SyncedAt, AuthRequired: true, LastError: err.Error()}` and return `ServerSyncReport{Server: name, Status: SyncStatusAuthRequired, Error: err.Error()}`.
     - `SyncAll` counts non-`SyncStatusOK` reports in `Failed` while persisting healthy servers and `AuthRequired: true` entries.
   - On successful sync, `BuildServerEntry` clears `AuthRequired` and `LastError`.
3. **Index Status, Search & Manifest (`search.go`)**:
   - `ServerIndexStatus(cat, name, srv)`:
     - Missing entry or `StaticConfigHash` mismatch -> `StatusUnindexed`.
     - `copied.AuthRequired` -> `StatusAuthRequired, &copied`.
     - `copied.LastError != ""` -> `StatusError, &copied`.
     - Otherwise -> `StatusIndexed, &copied`.
   - `FormatManifestWithUntrusted(cat, cfg, untrusted, profile)`:
     - Collects active profile-matching servers from `cfg` plus profile-matching servers from `untrusted` (sorted lexicographically by name; if a name appears in both, `cfg` wins).
     - Formats tags: `name[N]`, `name[auth_required]`, `name[error]`, `name[unindexed]`, `name[untrusted]`. Returns `"Servers: (none)"` when empty.
     - `FormatManifest(cat, cfg, profile)` delegates to `FormatManifestWithUntrusted(cat, cfg, nil, profile)`.
   - `SearchWithUntrusted(cat, cfg, untrusted, profile, req)`:
     - When `req.Server == "*"`: includes profile-matching `untrusted` servers in `resp.Servers` with `Status: StatusUntrusted` and `LastError: "untrusted repo config; run 'hub trust'"`, sorted by `Name`.
     - Untrusted servers NEVER enter `buildSearchCorpus` or `expandToolIDs`.
     - `buildServerSummaries` populates `LastError` for both `StatusError` and `StatusAuthRequired`.
     - `Search(cat, cfg, profile, req)` delegates to `SearchWithUntrusted(cat, cfg, nil, profile, req)`.

#### Required Tests (WP4)

- **Positive:** `StaticConfigHash` changes on `URL`/`Auth`/`AuthEnv` change, stays identical regardless of live env/token values, preserves existing stdio hash stability; `SyncServer`/`SyncAll` against real local Streamable HTTP and SSE `httptest` servers; `SyncServer` on 401 OAuth/Bearer server persists `AuthRequired: true`, returns `SyncStatusAuthRequired`, `ServerIndexStatus` returns `StatusAuthRequired`, and `FormatManifest` displays `name[auth_required]`; `FormatManifestWithUntrusted` and `SearchWithUntrusted(server="*")` display `name[untrusted]` in sorted order and respect `--profile`.
- **Negative:** `StaticConfigHash` strips accidental `=secret` from `AuthEnv`; `SearchWithUntrusted` never returns tools or schema expansions for untrusted or `auth_required` servers; `SyncAll` with mixed healthy + `auth_required` + broken servers saves healthy + `auth_required` entries and increments `Failed`; unsupported transport still fails cleanly.

#### Acceptance Command (WP4)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/catalog && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/catalog/...
```

---

### 3.7 WP5 — `internal/daemon` (AuthDir/Trust Isolation, Per-Cwd Repo Merge, 401/Auth Hints, Progress/Cancel & F7)

- **Wave:** 4
- **Depends on:** WP1 (`internal/config`), WP2 (`internal/auth`), WP3 (`internal/pool`), WP4 (`internal/catalog`)
- **Owned files:**
  - `internal/daemon/types.go`
  - `internal/daemon/lock.go`
  - `internal/daemon/client.go`
  - `internal/daemon/server.go`
  - `internal/daemon/passthrough.go`
  - `internal/daemon/meta.go`
  - `internal/daemon/early_disconnect.go` (new)
  - `internal/daemon/lock_test.go`
  - `internal/daemon/client_test.go`
  - `internal/daemon/server_test.go`
  - `internal/daemon/passthrough_test.go`
  - `internal/daemon/meta_test.go`
  - `internal/daemon/early_disconnect_test.go` (new)

#### Go Interface & Type Contracts (`package daemon`)

```go
package daemon

const (
	// Existing M1/M2 constants preserved unchanged, plus:
	StateAuthRequired = "auth_required"
	StateUntrusted    = "untrusted"
)

type Options struct {
	RuntimeDir string
	ConfigPath string
	CacheDir   string
	AuthDir    string // default: config.AuthDir() (respects MCP_HUB_AUTH_DIR)
	TrustPath  string // default: config.TrustedPath(filepath.Dir(configPath))
	Version    string
	Logger     *slog.Logger
	PoolOpts   pool.Options
}

type EnsureOptions struct {
	RuntimeDir    string
	ConfigPath    string
	CacheDir      string
	AuthDir       string // propagated via MCP_HUB_AUTH_DIR when auto-spawning daemon
	ClientVersion string
	Logger        *slog.Logger
	SpawnFunc     func(ctx context.Context) error
	StartTimeout  time.Duration
	PollInterval  time.Duration
}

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
	Inflight    int      `json:"inflight"`
	LastError   string   `json:"last_error,omitempty"`
}

// Existing Client.Servers(ctx, profile) preserved unchanged (delegates to ServersForCwd(ctx, profile, "")).
func (c *Client) ServersForCwd(ctx context.Context, profile, cwd string) (*ServersResponse, error)
```

#### Behavioral Specifications

1. **AuthDir, TrustPath & Isolation (`server.go`, `lock.go`)**:
   - `resolveDaemonPaths` resolves `AuthDir` (`config.AuthDir()`) and `TrustPath` (`config.TrustedPath(filepath.Dir(configPath))`).
   - Constructs `tokenStore := auth.NewFileStore(config.TokensPath(authDir))`; if `poolOpts.TokenStore == nil`, sets `poolOpts.TokenStore = tokenStore`. Constructs `trustStore := config.NewTrustStore(trustPath)`.
   - `spawnDaemonFunc` propagates `config.EnvAuthDir` when `opts.AuthDir != ""`.
   - Every daemon test helper MUST isolate `AuthDir: t.TempDir()` (and `ConfigPath` inside `t.TempDir()`, which auto-isolates `TrustPath`) so tests never touch real user auth/trust files.
2. **Per-Cwd Repo-Local Config & Cross-Repo Isolation (`server.go`, `passthrough.go`, `meta.go`)**:
   - `d.resolveEffectiveView(cwd string) effectiveView`:
     - Calls `config.ResolveRepoConfig(d.configSnapshot(), cwd, d.trustStore)`.
     - On repo load error (e.g., `ErrRepoPolicyForbidden` or invalid TOML), logs a warning and falls back to global config only (never blocking global servers and never loading forbidden repo settings!).
     - Builds `effectiveView{cfg, repoPath, trustStatus, repoServers map[string]struct{}, untrustedServers, conflicts}`.
   - Internal pool/error/sync keying via `poolServerKey(view, serverName)`:
     - Global servers -> `serverName`.
     - Trusted repo servers -> `"repo:" + shortSHA256(view.repoPath) + ":" + serverName` (prevents shared repo servers across different repos from colliding or leaking into other sessions' `GET /v1/servers`!).
     - Downstream MCP tool names still use the logical `<server>__<tool>` identifier!
   - Per-repo in-memory catalog (`d.repoCats map[string]*catalog.Catalog`):
     - `d.catalogForView(view)` overlays `d.repoCats[view.repoPath]` on top of `d.cat` for `view.repoServers` only.
     - `commitServerCatalogEntry` & `syncServerSingleflight` commit global servers to `d.cat` + `catalog.Save`, and trusted repo servers to `d.repoCats[view.repoPath]` (never persisting repo servers into global `catalog.json`!).
   - Untrusted enforcement:
     - `passthrough` only acquires servers in `view.cfg` (NEVER `view.untrustedServers`).
     - `meta` embeds `catalog.FormatManifestWithUntrusted(cat, view.cfg, view.untrustedServers, params.profile)` in `Instructions` and `discover_tools.Description`, uses `catalog.SearchWithUntrusted` in `discover_tools`, and rejects calls targeting `view.untrustedServers` with actionable `IsError: true` (MCP) / HTTP `403 Forbidden` (`/v1/tools/call`).
     - `GET /v1/servers?profile=&cwd=` returns both `view.cfg` servers (showing `running`/`idle`/`auth_required`/`error`) and profile-matching `view.untrustedServers` with `State: StateUntrusted`, `Source: "repo"`.
     - `POST /v1/sync` with `cwd` rejects `req.Server` targeting an untrusted repo server with `403 Forbidden`.
   - `POST /v1/reload` enhancements:
     - Evicts changed/removed global shared servers AND evicts any active shared repo upstreams whose `.mcp-hub.toml` was untrusted, deleted, or modified (re-checking `config.LoadRepoConfig` + `d.trustStore.CheckTrust`).
     - Reconciles OAuth token state: clears cached `auth_required` error entries for OAuth servers that now have a token in `d.tokenStore`, and evicts running shared OAuth servers whose token was removed by `hub logout`!
3. **Auth Errors & Session Reset Mapping (`server.go`, `passthrough.go`, `meta.go`)**:
   - Track auth-required server errors (`serverAuthErrors map[string]bool`) alongside `serverErrors` so `GET /v1/servers` reports `State: StateAuthRequired` when a server failed with `auth.ErrAuthRequired` (or when `catalog.ServerIndexStatus == catalog.StatusAuthRequired`).
   - When `acquireUpstream`, `RefreshTools`, or `CallToolWithProgress` returns `errors.Is(err, auth.ErrAuthRequired)`:
     - Persist/mark `AuthRequired: true` in catalog entry and record `serverAuthErrors[poolKey] = true`.
     - `POST /v1/tools/call` returns HTTP **`401 Unauthorized`** with actionable message naming `hub login <server>` (or `set <AUTH_ENV>` for bearer).
     - MCP `meta` and `passthrough` handlers return `&mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: actionableMsg}}}` naming `hub login <server>` (or `set <AUTH_ENV>`).
   - When `CallToolWithProgress` returns `errors.Is(err, pool.ErrSessionReset)`:
     - Return HTTP `502` (`/v1/tools/call`) or `IsError: true` (MCP) informing the caller the upstream HTTP session expired and was reset so they may retry safely (zero automatic retry!).
   - Update `serverConfigToSpec(poolKey, srvCfg)` to pass `Transport`, `URL`, `Auth`, `AuthEnv` into `pool.UpstreamSpec`!
4. **Progress & Cancellation Forwarding (`passthrough.go`, `meta.go`)**:
   - Implement `normalizeProgressToken(raw any) (any, bool)` (`string`, `int`, `int32`, `int64`, whole-number `float64` -> `int64`, `json.Number` -> `int64`) and `progressSinkForRequest(req *mcp.CallToolRequest, logger *slog.Logger) pool.ProgressSink` calling `req.Session.NotifyProgress(fwdCtx, &mcp.ProgressNotificationParams{ProgressToken: tok, Progress: u.Progress, Total: u.Total, Message: u.Message})`.
   - Wire into BOTH `registerUpstreamTools` (`passthrough.go`) and `execMetaToolCall` -> `invokeUpstreamAndGuard` (`meta.go`).
   - Propagate downstream `callCtx` directly into `CallToolWithProgress` so client `notifications/cancelled` automatically cancels the upstream call.
5. **F7 Early Disconnect Watcher (`early_disconnect.go` + `passthrough.go`)**:
   - `startEarlyDisconnectWatcher(conn net.Conn, br *bufio.Reader, cancelAcquire context.CancelFunc) *earlyDisconnectWatcher`:
     - Synchronously drains `br.Buffered()` bytes into `prefetched` before launching watcher goroutine (zero shared access to `br`).
     - Watcher goroutine reads from `conn` into `prefetched` (capped at `64 KiB`). On `io.EOF` or any non-timeout error (when `!stopping.Load()`), sets `closedEarly = true`, `readErr = err`, and calls `cancelAcquire()` immediately!
     - `StopAndBuildTransport() (*mcp.IOTransport, bool)`: sets `stopping.Store(true)`, calls `conn.SetReadDeadline(time.Now())` to wake any blocked `Read` immediately, waits `<-done`, clears `conn.SetReadDeadline(time.Time{})`.
     - If `closedEarly` is true -> returns `nil, true` (`runPassthroughSession` skips `mcpServer.Run` and runs `defer d.releaseSessionUpstreams(sessionID)` immediately!).
     - Otherwise -> builds `*mcp.IOTransport` with `Reader: io.NopCloser(replayReader(prefetched, conn))`, `Writer: conn` — preserving every pipelined first byte with zero race under `-race`!
   - Wire into `runPassthroughSession` wrapping `acquireSessionUpstreams` with `defer watcher.Stop()`.

#### Required Tests (WP5)

- **Positive:**
  - HTTP/SSE upstream proxied through daemon in both `passthrough` and `meta` modes and `POST /v1/tools/call`.
  - Per-session repo-local `.mcp-hub.toml` isolation: trusted repo A session sees repo A's servers (`passthrough`, `meta`, `GET /v1/servers?cwd=repoA`), concurrent session in repo B does NOT see repo A's servers, and two repos defining the same server name run independently without clobbering each other.
  - `POST /v1/reload` evicts shared repo upstream after `Untrust` or `.mcp-hub.toml` modification, clears `auth_required` after `hub login`, and evicts shared OAuth upstream after `hub logout`.
  - Progress forwarding in BOTH `passthrough` and `meta` modes with BOTH string and numeric (`float64` -> `int64`) `progressToken`s; cancellation forwarding in BOTH `passthrough` and `meta` modes cancels upstream `ctx`.
  - **F7:** client connects to `/v1/mcp` (passthrough) with slow-starting upstream (5s hang), closes socket after 50ms -> `acquireSessionUpstreams` cancels promptly (< 500ms) and session exits cleanly with zero leaked subprocesses; client that pipelines `initialize` immediately after 101 handshake before slow upstream finishes loses ZERO bytes and completes full MCP handshake + tool call under `-race`!
- **Negative:**
  - Untrusted and tampered-hash `.mcp-hub.toml` servers appear as `state: "untrusted"` / `[untrusted]`, NEVER connect in `passthrough` or `meta`, return `403` on `POST /v1/tools/call` and `POST /v1/sync`.
  - Repo `.mcp-hub.toml` with `[policy]` or `read_only_overrides` is rejected (logged) without breaking global servers.
  - Repo server colliding with global server name does NOT shadow global server.
  - Unauthenticated OAuth/Bearer server returns HTTP `401` on `POST /v1/tools/call`, `IsError: true` naming `hub login <server>` in `meta` and `passthrough`, and `state: "auth_required"` in `GET /v1/servers`.
  - Post-session HTTP 404 returns `502` / `IsError: true` mentioning session reset without retrying `CallTool`.

#### Acceptance Command (WP5)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/daemon && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/daemon/...
```

---

### 3.8 WP6 — `cmd/hub`, `README.md`, `go.mod`/`go.sum` Tidy & Full Real-Binary E2E

- **Wave:** 5
- **Depends on:** WP1, WP2, WP3, WP4, WP5
- **Owned files:**
  - `cmd/hub/main.go`
  - `cmd/hub/manage.go`
  - `cmd/hub/sync.go`
  - `cmd/hub/stdio.go`
  - `cmd/hub/auth.go` (new)
  - `cmd/hub/trust.go` (new)
  - `cmd/hub/main_test.go`
  - `cmd/hub/sync_test.go`
  - `cmd/hub/auth_test.go` (new)
  - `cmd/hub/trust_test.go` (new)
  - `cmd/hub/e2e_test.go`
  - `README.md`
  - `go.mod`
  - `go.sum`

#### CLI Contracts (`cmd/hub`)

1. **`hub add` (`manage.go`)**:
   - Usage:
     - `hub add <name> [options] -- <cmd> [args...]` (stdio)
     - `hub add <name> --url <url> [--auth none|bearer|oauth] [--auth-env <VAR>] [--scope shared|session] [options]` (http)
   - Flags added: `--url`, `--auth`, `--auth-env`; `--transport` accepts `stdio|http` and auto-infers `http` when `--url` is provided (default `stdio` otherwise); `--scope` defaults to `session` for `stdio` and `shared` for `http`.
   - Rejects `--url` combined with `-- <cmd>` or `--transport stdio`; rejects `--auth-env` containing `=` without echoing secret.
2. **`hub login` & `hub logout` (`auth.go`)**:
   - `hub login <server> [--no-browser] [--client-id <id>] [--client-secret-env <VAR>]`
     - Resolves effective config (global + trusted repo config for current `cwd`; rejects untrusted repo server with hint to run `hub trust` first!).
     - Validates server is `transport="http"` and `auth="oauth"`.
     - If `--client-secret-env` is set: requires `--client-id`, rejects `=` in var name, resolves secret via `os.LookupEnv` (fails if unset/empty).
     - Runs `auth.Login(sigCtx, ...)` writing auth URL/instructions to `streams.stderr`, persists to `tokens.json`, calls `bestEffortReload`, writes concise confirmation to `streams.stdout`.
   - `hub logout <server>`
     - Deletes token from `tokens.json` via `auth.Logout`, calls `bestEffortReload`, writes confirmation to `streams.stdout`.
3. **`hub trust` & `hub untrust` (`trust.go`)**:
   - `hub trust [path] [--list] [--json]`
     - `--list`: lists all trusted repo configs (`PATH\tSHA256\tTRUSTED_AT` or JSON); rejects positional `[path]`.
     - Without `--list`: locates `.mcp-hub.toml` (`[path]` file or dir, or `config.FindRepoConfig(cwd)`), validates with `config.LoadRepoConfig` (forbidding `[policy]`/`read_only_overrides`), prints exact audit summary of every server (name, transport, command+args or url+auth+auth_env, scope, env var names, canonical path, SHA-256) and any global name collision warnings, persists trust via `TrustStore.Trust`, calls `bestEffortReload`.
   - `hub untrust [path]`
     - Resolves `.mcp-hub.toml` path (handles already-deleted files via canonical parent), removes via `TrustStore.Untrust` (exit `1` if not trusted), calls `bestEffortReload`.
4. **`hub ls`, `hub sync`, `hub stdio` (`manage.go`, `sync.go`, `stdio.go`)**:
   - `hub ls [--json] [--profile <name>]`: passes `cwd` to `daemon.Client.ServersForCwd`; offline fallback resolves repo config (`config.ResolveRepoConfig`) + catalog `AuthRequired` state so `auth_required` and `untrusted` render accurately both online and offline.
   - `hub sync [<name>] [--json]`: wires `poolOpts.TokenStore` from `config.AuthDir()`; blocks explicitly syncing an untrusted repo server (exit `1`); supports syncing a trusted repo-local server by name (and triggers daemon `POST /v1/sync` when daemon is running) while keeping global `catalog.json` clean for global servers; displays `auth_required` status cleanly in sync table and JSON.
   - `hub stdio`: resolves `config.AuthDir()` and passes `AuthDir` in `daemon.EnsureOptions`.
5. **Module Hygiene & Documentation (`go.mod`, `go.sum`, `README.md`)**:
   - Run `go mod tidy` so `golang.org/x/oauth2 v0.35.0` moves cleanly to direct `require` with zero new dependencies.
   - Update `README.md` with HTTP/SSE transports, OAuth 2.1 + Bearer auth, `hub login`/`hub logout`/`hub trust`/`hub untrust`, `MCP_HUB_AUTH_DIR`/`tokens.json`/`trusted.json`, repo-local `.mcp-hub.toml` security rules, and progress/cancellation forwarding.

#### Required Tests (WP6)

- **Unit tests (`main_test.go`, `sync_test.go`, `auth_test.go`, `trust_test.go`)**:
  - `hub add` positive & negative cases for `http` (`--url` auto-infer, `--auth none|bearer|oauth`, `--auth-env`, default `shared` scope, rejecting `=secret`, rejecting `-- <cmd>` with `--url`, rejecting non-loopback `http://`).
  - `hub login` / `hub logout` positive & negative cases (missing server, non-oauth server, `--client-secret-env` without `--client-id`, missing secret env, untrusted repo server rejected, full loopback login + logout).
  - `hub trust` / `hub untrust` positive & negative cases (`--list`, `--json`, audit output shows exact command/URL/env names, rejecting `[policy]` and `read_only_overrides`, global collision warning, untrusting missing path exits 1, untrusting deleted file succeeds).
  - `hub ls` & `hub sync` online + offline paths with `http`, `auth_required`, and `untrusted` servers.
- **Full Real-Binary E2E Tests (`cmd/hub/e2e_test.go`)** — all isolated with temp `MCP_HUB_CONFIG`, `MCP_HUB_RUNTIME_DIR` (`/tmp/mcphub-*` `< 104` bytes), `MCP_HUB_CACHE_DIR`, `MCP_HUB_AUTH_DIR`:
  1. **Streamable HTTP MCP E2E**: `hub add --url` -> `hub sync` -> `hub ls` -> `hub stdio --mode passthrough` & `--mode meta` tool calls + post-session 404 reset (no duplicate call, next call reconnects).
  2. **Legacy SSE Fallback E2E**: `mcp.NewSSEHandler` server rejecting POST with 405 -> `hub sync` -> `hub stdio --mode passthrough` & `--mode meta` tool calls succeed over SSE.
  3. **Bearer Auth E2E**: missing env var -> `auth_required` + HTTP 401 -> setting env var -> sync & calls succeed.
  4. **Full OAuth 2.1 Lifecycle E2E**: local mock OAuth 2.1 AS (PRM + AS metadata + DCR + PKCE S256 + refresh rotation) + protected Streamable HTTP MCP server: pre-login `[auth_required]` + HTTP 401 -> `hub login --no-browser` -> `tokens.json` (`0600`) -> `hub sync` + calls succeed -> expire access token -> daemon auto-refreshes and persists rotated token -> revoke refresh (`invalid_grant`) -> `auth_required` -> `hub logout` deletes token and evicts shared connection.
  5. **Progress & Cancellation E2E**: both `passthrough` and `meta` modes verify numeric (`float64` -> `int64`) and string `progressToken` forwarding + mid-call client cancellation propagating `notifications/cancelled` upstream.
  6. **Repo-Local `.mcp-hub.toml` Trust Lifecycle E2E**: untrusted (`[untrusted]`, `403`, never connects) -> forbidden `[policy]`/`read_only_overrides` rejected -> `hub trust` -> trusted session runs repo server while separate-cwd session does NOT see it -> tampered bytes revert immediately to `[untrusted]` -> `hub untrust` evicts shared repo upstream.
  7. **F7 Early Disconnect E2E**: slow-starting upstream (5s delay) + `/v1/mcp` client closing socket immediately after 101 -> daemon cancels upstream startup promptly and leaves zero orphaned processes.

#### Acceptance Command (WP6 — Full Repository Gates)

```bash
make fmt && make lint && make test && make build && \
go tool cover -func=coverage.out | awk '$1 ~ /^github\.com\/HMetcalfeW\/mcp-hub/ && $2 ~ /^[A-Z]/ {gsub("%", "", $3); if ($3+0 < 80.0) {print "LOW:", $0; bad=1}} END {exit bad}'
```

---

## 4. Test Plan Summary

| Surface / Output Path | Positive Coverage | Negative Coverage |
|---|---|---|
| Config HTTP/Auth & Paths (`internal/config`) | `https://` + loopback `http://` (`127.0.0.1`, `localhost`, `[::1]`), `none`/`bearer`/`oauth`, default `scope=shared`, darwin/linux `AuthDir()`, `TokensPath`, `TrustedPath` | Non-loopback `http://`, embedded URL creds, URL fragments, `auth_env` with `=` (secret redacted), `command`/`env` on `http`, `url`/`auth` on `stdio` |
| Repo Trust (`internal/config`, `internal/daemon`, `cmd/hub`) | `.git` dir & worktree walk, standalone `cwd`, SHA-256 pin, symlink canonicalization, `0600`+`flock`, trusted merge isolated per `cwd`, `--list`/`--json` | `[policy]` & `read_only_overrides` (`ErrRepoPolicyForbidden`), untrusted & tampered hash blocked everywhere (`403`/`[untrusted]`), global name collision preserved, walk stops at `.git` |
| OAuth 2.1 & Bearer (`internal/auth`, `internal/pool`, `cmd/hub`) | PRM + AS metadata + DCR + PKCE S256 + `iss` + preregistered client + loopback login, `0600` `tokens.json`, auto-refresh + rotation, `hub logout`, bearer env header | Missing token, expired without refresh, `invalid_grant` (no unauthenticated retry), endpoint mismatch, 401/403-`insufficient_scope` vs plain 403 (`ErrForbidden`), state mismatch, timeout, missing bearer env |
| HTTP/SSE Transports (`internal/pool`, `internal/catalog`, `internal/daemon`) | Streamable HTTP, SSE fallback on 400/404/405, bearer & OAuth on both transports, post-session 404 reconnect on next `Acquire`, cold sync `catalog.json` | 401/403 NEVER falls back to SSE and NEVER double-hits `server/discover`+`initialize`, post-session 404 (incl. JSON-RPC 404 body) NEVER retries `CallTool` |
| Progress & Cancellation (`internal/pool`, `internal/daemon`, E2E) | String & numeric (`float64`->`int64`) `progressToken` in `passthrough` & `meta` over stdio & HTTP; `ctx` cancel sends `notifications/cancelled` upstream | Slow/blocked downstream `NotifyProgress` never stalls `jsonrpc2` queue; canceled call exits cleanly with zero goroutine leaks under `-race` |
| F7 Early Disconnect (`internal/daemon`, E2E) | Pipelined `initialize` bytes preserved intact with zero race under `-race`; immediate cancel when socket closes during slow upstream connect | Closed socket before upstream start aborts promptly (< 500ms) and leaves zero orphaned processes |

---

## 5. Risks & Resolved Decisions

| Risk / Question | Status & Mitigation |
|---|---|
| `go-sdk` `setMCPHeaders` ignores `*oauth2.RetrieveError{ErrorCode: "invalid_grant"}`, causing a wasted unauthenticated POST | `architect decided:` `AuthRequiredError.Unwrap()` returns ONLY `ErrAuthRequired` (never `*oauth2.RetrieveError`), so `PersistingTokenSource` aborts immediately with typed `ErrAuthRequired`. |
| `go-sdk` `Client.Connect` swallows `server/discover` errors and retries `initialize`, double-hitting 401/`Authorize` | `architect decided:` Status-observing `RoundTripper` and `observingOAuthHandler` cancel per-connect `probeCtx` immediately upon recording an auth error. |
| `go-sdk` `checkResponse` returns JSON-RPC error 404s without wrapping `mcp.ErrSessionMissing` | `architect decided:` `observingRoundTripper` tracks any post-init HTTP 404 on requests carrying `Mcp-Session-Id` so `Upstream` always detects session expiry, marks unhealthy, and returns `ErrSessionReset` without retrying `CallTool`. |
| `CallToolParams.SetProgressToken` panics on `float64` from JSON `_meta.progressToken` | `architect decided:` Always mint unique string upstream tokens (`"hub-prog-<seq>"`) and normalize downstream whole-number `float64`/`json.Number` -> `int64` when invoking `NotifyProgress`. |
| Repo-local `.mcp-hub.toml` privilege escalation or cross-repo server leakage in shared daemon | `architect decided:` `LoadRepoConfig` rejects any `policy.*` or `read_only_overrides` keys via `md.Keys()`; global servers win name collisions; repo servers use isolated internal pool keys (`repo:<hash>:<name>`) and per-repo in-memory catalogs; `POST /v1/reload` evicts untrusted/changed shared repo upstreams. |
| `hub stdio` / tests touching real developer `tokens.json` or `trusted.json` | `architect decided:` `DefaultTrustedPath()` derives from `filepath.Dir(ConfigPath())`, `daemon.Options`/`EnsureOptions` expose `AuthDir` (`MCP_HUB_AUTH_DIR`), and every daemon/CLI/E2E test isolates all four paths to temp dirs. |
| `revive` linter exported-stuttering check on `auth.AuthRequiredError` | `architect decided:` Keep the canonical `AuthRequiredError` type name with explicit `//nolint:revive // ...` explanation matching `.golangci.yml` `nolintlint` rules. |
| F7 early-disconnect watcher losing pipelined `initialize` bytes or racing on `conn` | `architect decided:` Synchronously drain `br.Buffered()`, interrupt watcher via `conn.SetReadDeadline(time.Now())`, wait on `<-done` happens-before barrier, clear deadline, and replay prefetched bytes into `mcp.IOTransport`. |
