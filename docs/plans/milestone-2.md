# Milestone 2 Implementation Plan — `mcp-hub` Meta-Mode, Catalog, Policy & Guardrails

- **Repository:** `/Users/hunter/projects/mcp-hub` (`github.com/HMetcalfeW/mcp-hub`, Go 1.27.4, baseline `e15466e`)
- **Pinned dependencies:** `github.com/modelcontextprotocol/go-sdk v1.9.1`, `github.com/BurntSushi/toml v1.6.0`, `github.com/google/jsonschema-go v0.4.3`, `github.com/itchyny/gojq v0.12.19`, `github.com/stretchr/testify v1.12.1`
- **Tooling & Gates:** `golangci-lint` v2.15.0, GNU Make 3.81 (`make fmt`, `make lint`, `make test`, `make build`), coverage `>= 85.0%` overall and `>= 80.0%` per exported function.

---

## 1. Goal and Non-Goals

### Goal

Deliver Milestone 2 of `mcp-hub`: a four-tool **meta-mode** (`hub stdio --mode meta`) backed by a persistent cold-synced `catalog.json` index (`hub sync`), identifier-aware tool discovery (`discover_tools`), tier-separated execution (`call_read`, `call_write`, `call_destructive`) with hash-pinned rug-pull-safe `read_only_overrides`, policy enforcement (`allow`/`ask`/`deny`) using unified MCP Elicitation / Multi-Round-Trip Requests across both `2025-11-25` and `2026-07-28` clients, selective JSON argument coercion, multimodal-preserving output guardrails with bounded `result_id` slicing (`gojq` + byte offset), new daemon HTTP endpoints (`/v1/sync`, `/v1/tools/discover`, `/v1/tools/call`, `/v1/results/{id}`), and Milestone 1 polish fixes **F6**, **F8**, **F9**, and **F10**.

### Non-Goals (Deferred to Milestones 3–4)

- Streamable HTTP and SSE upstream transports (Milestone 3).
- OAuth authentication and `hub login` / token storage (Milestone 3).
- Repo-local configuration discovery and `hub trust` approval workflow (Milestone 3/4).
- Direct CLI tool invocation commands (`hub call`, `hub schema`) and TypeScript / Python client SDKs (Milestone 3/4).
- Proxying MCP prompts, resources, roots, or sampling callbacks.
- Any TCP or network listener (`api.sock` remains local Unix domain socket only).

---

## 2. Architecture & Design

### 2.1 High-Level Data Flow

```text
  MCP Client (Claude Code / Cursor / Codex)
       │  stdin / stdout (MCP JSON-RPC: 2025-11-25 or 2026-07-28)
       ▼
  hub stdio --mode meta|passthrough [--profile <p>]   (default: passthrough)
       │  1. EnsureRunning via hubd.lock (with F6 shutdown-race re-acquire)
       │  2. HTTP/1.1 GET /v1/mcp (Upgrade: mcp-jsonrpc, X-Hub-Mode: meta|passthrough)
       ▼
  $RUNTIME_DIR/api.sock (0600 inside 0700 dir)
       │
       ▼
  hub daemon (internal/daemon)
       ├── GET  /v1/health          -> daemon version, PID, uptime
       ├── GET  /v1/servers         -> configured servers + pool status (?profile=)
       ├── POST /v1/reload          -> reload config.toml + catalog.json + F10 EvictSharedIfSpec
       ├── POST /v1/sync            -> cold sync via internal/catalog + atomic catalog.json save
       ├── POST /v1/tools/discover  -> lazy cold sync if unindexed + identifier search
       ├── POST /v1/tools/call      -> policy + coercion + upstream call + output guard
       ├── GET  /v1/results/{id}    -> slice cached result_id (?select=&offset=&max_bytes=)
       └── GET  /v1/mcp             -> Hijack net.Conn -> per-client mcp.Server:
                                       ├── passthrough: <server>__<tool> (M1 preserved)
                                       └── meta: 4 static tools (ListChanged: false,
                                                 Instructions + discover_tools embed frozen manifest)
                                            ├── discover_tools   (lazy cold sync + identifier search)
                                            ├── call_read        (read tier OR result_id slice)
                                            ├── call_write       (write tier + policy/elicitation)
                                            └── call_destructive (destructive tier + policy/elicitation)
                                                 │
                             ┌───────────────────┼───────────────────┐
                             ▼                   ▼                   ▼
                     internal/catalog     internal/guard      internal/pool
                     (catalog.json 0600,  (policy, MRTR HMAC, (stdio pool,
                      hashing, drift,      coercion, output    F8 once -pgid,
                      identifier search)   guard, ResultCache) F10 spec-evict)
```

### 2.2 Verified `go-sdk v1.9.1` & `gojq v0.12.19` Contracts

Every builder MUST preserve these source-verified invariants:

1. **Unified Elicitation via `serverMultiRoundTripMiddleware` (`go-sdk/mcp/server.go:293`, `mcp/mrtr.go:58-220`)**:
   - `mcp.NewServer(...)` installs `serverMultiRoundTripMiddleware()` automatically.
   - On `2026-07-28`: when a `Server.AddTool` handler returns `&mcp.CallToolResult{InputRequests: mcp.InputRequestMap{"confirm": &mcp.ElicitParams{...}}, RequestState: token}`, the server sends that input-required result to the client; the client's `clientMultiRoundTripMiddleware` invokes `ClientOptions.ElicitationHandler` and retries `tools/call` with `req.Params.InputResponses["confirm"]` (`*mcp.ElicitResult`) and `req.Params.RequestState`.
   - On `2025-11-25`: `serverMultiRoundTripMiddleware` intercepts the input-required result, calls `ss.Elicit(ctx, p)` over JSON-RPC, populates `req.Params.InputResponses["confirm"]` and `req.Params.RequestState`, and re-invokes the handler transparently.
   - **Critical invariant (`mrtr.go:62-68`)**: An input-required `*mcp.CallToolResult` MUST have empty `Content`, `nil` `StructuredContent`, and `IsError: false`, or `go-sdk` fails with `-32603 server bug: result has both content and inputRequests or requestState`.
   - **Capability check (`shared.go:837`, `server.go:1992-2002`)**: `caps := req.ClientCapabilities()` handles BOTH `2026-07-28` (`_meta`) and `2025-11-25` (`InitializeParams`). Form elicitation is supported iff `caps != nil && caps.Elicitation != nil && (caps.Elicitation.Form != nil || caps.Elicitation.URL == nil)`.
   - **Schema validation (`client.go:814-867, 1007`)**: `ElicitParams.RequestedSchema` MUST be a flat `"type": "object"` schema with primitive top-level properties only (`"confirm": {"type": "boolean", "title": ..., "description": ...}`, `"required": ["confirm"]`), and `Mode: "form"`.
2. **Hard-suppressing `tools/list_changed` in Meta-Mode (`mcp/server.go:151-161`)**:
   - Pass `&mcp.ServerOptions{Instructions: manifest, Logger: logger, Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{ListChanged: false}}}`. Because `Capabilities.Tools` is non-nil with `ListChanged: false`, `go-sdk` overrides capability inference and never advertises or emits `notifications/tools/list_changed`, preserving LLM prompt-prefix cache stability.
3. **Upstream `-32602` Detection (`go-sdk/jsonrpc/jsonrpc.go:21,55`)**:
   - Check `var rpcErr *jsonrpc.Error; if errors.As(err, &rpcErr) && rpcErr.Code == jsonrpc.CodeInvalidParams`.
4. **Multimodal `mcp.Content` Preservation (`go-sdk/mcp/content.go:22-188`)**:
   - Concrete content types: `*mcp.TextContent`, `*mcp.ImageContent`, `*mcp.AudioContent`, `*mcp.ResourceLink`, `*mcp.EmbeddedResource`. Guardrails type-switch ONLY on `*mcp.TextContent` and pass all other `mcp.Content` implementations through untouched.
5. **`gojq v0.12.19` Safety & Normalization (`gojq/encoder.go:66-75`, `gojq/option.go:16-23`)**:
   - `gojq` ONLY accepts decoded JSON Go types (`nil`, `bool`, `int`, `float64`, `*big.Int`, `json.Number`, `string`, `[]any`, `map[string]any`); passing `json.RawMessage` directly panics.
   - Always decode cached JSON with `dec := json.NewDecoder(...); dec.UseNumber(); var v any; dec.Decode(&v)` — this preserves 64-bit integer IDs via `json.Number` and turns JSON `null` into untyped `nil` (never `json.RawMessage("null")`).
   - Always compile via `gojq.Compile(query)` with NO `WithEnvironLoader` (default disables OS `env` access for security).
   - Always execute via `code.RunWithContext(jqCtx, v)` under a strict `500ms` timeout, enforce a hard output-collection byte/item ceiling during `iter.Next()` to prevent memory DoS (`range(10000000)`), and handle `*gojq.HaltError` cleanly (`haltErr.Value() == nil` stops iteration without error; non-nil returns the error).
6. **Cache Directory & Test Isolation**:
   - Every test that starts a daemon or invokes `hub` MUST isolate `MCP_HUB_CACHE_DIR` (or `daemon.Options.CacheDir`) to a temporary directory so tests never read or modify the developer's real `~/Library/Caches/mcp-hub/catalog.json` or `~/.cache/mcp-hub/catalog.json`.
   - Maintain macOS `< 104`-byte Unix socket path discipline (`os.MkdirTemp("/tmp", "mcphub-*")`) for all socket tests.

### 2.3 Key Design Decisions (All Resolved)

- **`architect decided:` `internal/guard` is self-contained (zero import of `internal/config` or `internal/daemon`)** — mirrors `internal/pool`'s decoupling so Wave 1 runs WP1, WP2, and WP3 in parallel with zero coupling; `internal/daemon` maps `config.PolicyConfig` to `guard.Policy`.
- **`architect decided:` Dynamic classification from cached tool definitions** — `catalog.json` persists full `mcp.Tool` metadata plus canonical `DefinitionHash`. Effective tier (`read`/`write`/`destructive`) is computed using live `config.Policy.StrictDestructive` and `ServerConfig.ReadOnlyOverrides` so policy edits take effect immediately on `POST /v1/reload` without forcing a re-sync, while rug-pull hash pinning stays strict.
- **`architect decided:` Fail-safe precedence on conflicting tool annotations** — explicit `destructiveHint: true` takes precedence over `readOnlyHint: true` so a misannotated destructive tool can never execute under `call_read`. Pinned `ReadOnlyOverrides` override annotations ONLY when `DefinitionHash` matches; a hash mismatch invalidates the override (never falls back to `read`) and emits a drift warning.
- **`architect decided:` HMAC-SHA256 `RequestState` with canonical-args binding and single-use nonces** — binds confirmation to `(tier, toolID, sha256(canonicalJSON(coercedArgs)), exp, nonce)` with a 5-minute TTL and bounded consumed-nonce map (4096 entries). Canonical JSON hashing tolerates `2026-07-28` client whitespace/key-order re-serialization across round trips while blocking any argument/tool tampering or replay.
- **`architect decided:` Selective coercion ignores union schemas that include `"string"`** — if top-level property `type` is `["object", "null"]` or `"object"`, a valid JSON object string is coerced; if `type` is `["string", "object"]` or `"string"`, the string is NEVER coerced so tools like `write_file(content: "{\"a\":1}")` are never corrupted.
- **`architect decided:` Cold sync uses a short-lived `pool.Pool` closed via `defer`** — `catalog.SyncServer` / `catalog.SyncAll` reuses `internal/pool`'s env sanitization, legacy `"2025-11-25"` fallback, paginated `Tools()` drain, and `-pgid` teardown while guaranteeing zero idle processes remain after `hub sync` or `POST /v1/sync` (and never disturbing active daemon sessions).
- **`architect decided:` Partial `hub sync` failure persists healthy servers and exits `1`** — when syncing multiple servers and one fails, healthy servers are still saved to `catalog.json` and the failed server's `LastError` is recorded so manifests show `[error]`, while `hub sync` returns exit code `1` so scripts detect failures.
- **`architect decided:` Direct HTTP `POST /v1/tools/call` fails closed (`403`) on `"ask"` policy** — HTTP callers have no MCP elicitation channel; `"ask"` actions require an MCP session (`hub stdio --mode meta`) or an explicit `"allow"` rule in `[policy]`.
- **`architect decided:` Call-time rug-pull check before upstream invocation** — when acquiring an upstream in meta-mode, if the live tool's `DefinitionHash` differs from the catalog entry, refresh the catalog entry and re-check tier + policy BEFORE invoking `CallTool`.
- **`architect decided:` Upstream `-32602` refreshes `tools/list` once without re-calling the tool** — updates `catalog.json` and includes the refreshed tool signature/schema in the `IsError: true` response so the LLM corrects its arguments safely without risking duplicate non-idempotent side effects.

---

## 3. Wave Dependency Graph & Work Packages

### 3.1 Wave Graph

```text
  Wave 1 (parallel)              Wave 2                  Wave 3                  Wave 4
 ┌──────────────────────┐
 │ WP1: internal/config │──────┐
 └──────────────────────┘      │
 ┌──────────────────────┐      │   ┌──────────────────┐   ┌──────────────────┐   ┌───────────────────────┐
 │ WP2: internal/pool   │──────┼──►│ WP4:             │──►│ WP5:             │──►│ WP6: cmd/hub +        │
 │      (F8 & F10)      │      │   │ internal/catalog │   │ internal/daemon  │   │ F9 + README.md +      │
 └──────────────────────┘      │   └──────────────────┘   │ (meta, APIs, F6) │   │ go.mod tidy + E2E     │
 ┌──────────────────────┐      │                          └──────────────────┘   └───────────────────────┘
 │ WP3: internal/guard  │──────┘
 │ (policy, MRTR, gojq) │
 └──────────────────────┘
```

### 3.2 Disjoint File Ownership Matrix

| WP | Wave | Depends On | Owned Files (Strictly Disjoint) |
|---|---|---|---|
| **WP1** | 1 | none | `internal/config/config.go`, `internal/config/paths.go`, `internal/config/store.go`, `internal/config/config_test.go`, `internal/config/paths_test.go`, `internal/config/store_test.go` |
| **WP2** | 1 | none | `internal/pool/proc.go`, `internal/pool/upstream.go`, `internal/pool/pool.go`, `internal/pool/proc_test.go`, `internal/pool/pool_test.go` |
| **WP3** | 1 | none | `internal/guard/policy.go`, `internal/guard/coerce.go`, `internal/guard/result_cache.go`, `internal/guard/output.go`, `internal/guard/policy_test.go`, `internal/guard/coerce_test.go`, `internal/guard/result_cache_test.go`, `internal/guard/output_test.go` |
| **WP4** | 2 | WP1, WP2, WP3 | `internal/catalog/types.go`, `internal/catalog/hash.go`, `internal/catalog/store.go`, `internal/catalog/sync.go`, `internal/catalog/search.go`, `internal/catalog/hash_test.go`, `internal/catalog/store_test.go`, `internal/catalog/sync_test.go`, `internal/catalog/search_test.go` |
| **WP5** | 3 | WP1, WP2, WP3, WP4 | `internal/daemon/types.go`, `internal/daemon/lock.go`, `internal/daemon/client.go`, `internal/daemon/server.go`, `internal/daemon/passthrough.go`, `internal/daemon/meta.go`, `internal/daemon/lock_test.go`, `internal/daemon/client_test.go`, `internal/daemon/server_test.go`, `internal/daemon/passthrough_test.go`, `internal/daemon/meta_test.go` |
| **WP6** | 4 | WP1, WP3, WP4, WP5 | `cmd/hub/main.go`, `cmd/hub/stdio.go`, `cmd/hub/manage.go`, `cmd/hub/sync.go`, `cmd/hub/main_test.go`, `cmd/hub/sync_test.go`, `cmd/hub/e2e_test.go`, `README.md`, `go.mod`, `go.sum` |

> **Wave 1 `go.mod`/`go.sum` Pre-Flight Note:** `github.com/itchyny/gojq v0.12.19` and its transitive checksum (`github.com/itchyny/timefmt-go v0.1.8`) are already populated in `go.mod`/`go.sum`. Wave 1–3 builders MUST NOT touch `go.mod` or `go.sum`; **WP6** runs final `go mod tidy` (promoting `gojq` to a direct requirement) so `make lint` (`go mod tidy -diff`) passes cleanly.

---

### 3.3 WP1 — `internal/config` (Policy Schema, Read-Only Overrides & Cache Paths)

- **Wave:** 1 (parallel with WP2, WP3)
- **Depends on:** none
- **Owned files:**
  - `internal/config/config.go`
  - `internal/config/paths.go`
  - `internal/config/store.go`
  - `internal/config/config_test.go`
  - `internal/config/paths_test.go`
  - `internal/config/store_test.go`

#### Go Interface & Type Contracts (`package config`)

```go
package config

const (
	// Existing M1 constants preserved unchanged, plus:
	EnvCacheDir = "MCP_HUB_CACHE_DIR"

	PolicyAllow = "allow"
	PolicyAsk   = "ask"
	PolicyDeny  = "deny"

	DefaultPolicyWrite            = PolicyAllow
	DefaultPolicyDestructive      = PolicyDeny
	DefaultMaxOutputBytes         = 16384
	DefaultMaxErrorBytes          = 32768
	DefaultResultCacheTTL         = "10m"
	DefaultResultCacheTTLDuration = 10 * time.Minute
)

var (
	// Existing M1 errors preserved unchanged, plus:
	ErrInvalidPolicy = errors.New("invalid policy config")
)

type ServerPolicy struct {
	DefaultWrite       string `toml:"default_write,omitempty"`
	DefaultDestructive string `toml:"default_destructive,omitempty"`
}

type PolicyConfig struct {
	DefaultWrite       string                  `toml:"default_write,omitempty"`
	DefaultDestructive string                  `toml:"default_destructive,omitempty"`
	StrictDestructive  bool                    `toml:"strict_destructive,omitempty"`
	MaxOutputBytes     int                     `toml:"max_output_bytes,omitempty"`
	MaxErrorBytes      int                     `toml:"max_error_bytes,omitempty"`
	ResultCacheTTL     string                  `toml:"result_cache_ttl,omitempty"`
	Servers            map[string]ServerPolicy `toml:"servers,omitempty"`
	Tools              map[string]string       `toml:"tools,omitempty"`
}

type ReadOnlyOverride struct {
	Tool           string `toml:"tool"`
	DefinitionHash string `toml:"definition_hash"`
}

type ServerConfig struct {
	Transport         string             `toml:"transport"`
	Command           string             `toml:"command,omitempty"`
	Args              []string           `toml:"args,omitempty"`
	URL               string             `toml:"url,omitempty"`
	Scope             string             `toml:"scope,omitempty"`
	Profiles          []string           `toml:"profiles,omitempty"`
	Tags              []string           `toml:"tags,omitempty"`
	Env               []string           `toml:"env,omitempty"`
	MaxInflight       int                `toml:"max_inflight,omitempty"`
	ReadOnlyOverrides []ReadOnlyOverride `toml:"read_only_overrides,omitempty"`
}

// New/Updated functions & methods
func DefaultPolicy() PolicyConfig
func ValidatePolicy(p PolicyConfig) error
func (p PolicyConfig) Normalized() PolicyConfig
func (p PolicyConfig) Clone() PolicyConfig
func (p PolicyConfig) ResultCacheTTLDuration() time.Duration

// Paths (internal/config/paths.go)
func CacheDir() (string, error)            // MCP_HUB_CACHE_DIR -> $XDG_CACHE_HOME/mcp-hub -> ~/Library/Caches/mcp-hub (darwin) | ~/.cache/mcp-hub (other)
func CatalogPath(cacheDir string) string   // filepath.Join(cacheDir, "catalog.json")
```

#### Behavioral Specifications

1. **`Default()` & `Load()`**:
   - `Default()` returns `&Config{Policy: DefaultPolicy(), Servers: make(map[string]ServerConfig)}`.
   - `Load()` decodes TOML into a zero-policy `&Config{Servers: make(map[string]ServerConfig)}` (preserving strict `md.Undecoded()` rejection), applies `normalizeConfig` (which calls `Policy.Normalized()` and each server's `Normalized()`), and validates via `Validate()`. Negative `MaxOutputBytes` / `MaxErrorBytes` stay negative through `Normalized()` so `Validate()` rejects them.
   - `Config.Clone()` deep-copies `Policy` via `Policy.Clone()` (cloning `Servers` and `Tools` maps) and each `ServerConfig` (including `slices.Clone(s.ReadOnlyOverrides)`).
2. **`ValidatePolicy(p PolicyConfig) error`**:
   - Wraps `ErrInvalidPolicy` (and `Config.Validate()` wraps `ErrInvalidConfig` around it).
   - `DefaultWrite` / `DefaultDestructive`: `""` or one of `"allow"`, `"ask"`, `"deny"`.
   - `MaxOutputBytes < 0` or `MaxErrorBytes < 0` -> reject.
   - `ResultCacheTTL`: if non-empty, `time.ParseDuration` must succeed and be `> 0`.
   - `Servers`: iterate keys in sorted order; validate each key with `ValidateServerName`; validate non-empty `DefaultWrite` and `DefaultDestructive` against `"allow"|"ask"|"deny"`.
   - `Tools`: iterate keys in sorted order; key must have form `<server>__<tool>` where `<server>` passes `ValidateServerName` and `<tool>` is non-empty without whitespace; value must be `"allow"|"ask"|"deny"`.
3. **`ReadOnlyOverrides` Validation (`ValidateServer`) & Normalization (`ServerConfig.Normalized`)**:
   - Each override requires non-empty `Tool` (no whitespace, no `"__"`) and `DefinitionHash` matching exact 64 hex chars (`^[0-9a-fA-F]{64}$`); reject duplicate `Tool` entries per server with `ErrInvalidServer`.
   - `Normalized()` lowercases every `DefinitionHash` and deep-copies the slice.
4. **Paths (`paths.go`)**:
   - Implement `resolveCacheDir(goos string, getenv func(string) string, userHomeDir func() (string, error)) (string, error)` mirroring `resolveRuntimeDir`.

#### Required Tests (WP1)

- **Positive:** `Default()` and `DefaultPolicy()` defaults; full TOML round-trip (`Save` -> `Load`) with `[policy]`, `[policy.servers.<name>]`, `[policy.tools]`, and `[[servers.<name>.read_only_overrides]]`; uppercase hex `DefinitionHash` normalized to lowercase; `Policy.ResultCacheTTLDuration()` parsing + fallback; `Config.Clone()` isolates `Policy.Servers`, `Policy.Tools`, and `ServerConfig.ReadOnlyOverrides`; `CacheDir()` precedence (`MCP_HUB_CACHE_DIR` > `XDG_CACHE_HOME` > darwin `Library/Caches/mcp-hub` / linux `.cache/mcp-hub`) and `CatalogPath()`.
- **Negative:** invalid `default_write`/`default_destructive` (`"yolo"`); negative `max_output_bytes`/`max_error_bytes`; invalid/zero/negative `result_cache_ttl` (`"bad"`, `"0s"`, `"-5m"`); invalid server name or action in `policy.servers`; malformed tool key (missing `__`, bad server prefix, whitespace tool) or invalid action in `policy.tools`; `read_only_overrides` with empty tool, tool containing `__`, non-hex or wrong-length `definition_hash` (63/65 chars), duplicate tool entries; `resolveCacheDir` home lookup error.

#### Acceptance Command (WP1)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/config && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/config/...
```

---

### 3.4 WP2 — `internal/pool` (Polish Fixes F8 & F10)

- **Wave:** 1 (parallel with WP1, WP3; zero import of `internal/config`)
- **Depends on:** none
- **Owned files:**
  - `internal/pool/proc.go`
  - `internal/pool/upstream.go`
  - `internal/pool/pool.go`
  - `internal/pool/proc_test.go`
  - `internal/pool/pool_test.go`

#### Go Interface & Type Contracts (`package pool`)

```go
package pool

// Existing Pool and Upstream exported APIs preserved 100% unchanged, plus:

// EvictSharedIfSpec removes and closes the running shared upstream and/or aborts
// an in-flight shared start for serverName ONLY when its spec matches oldSpec.
// A newly started replacement with a different spec (e.g., v2 during reload) is untouched.
func (p *Pool) EvictSharedIfSpec(ctx context.Context, serverName string, oldSpec UpstreamSpec) error
```

#### Behavioral Specifications

1. **F8 — Single Process-Group Signal (`upstream.go` + `proc.go`)**:
   - Add `killGroupOnce sync.Once` (and unexported `killGroupFn func(int, time.Duration, *slog.Logger)` test hook, nil -> `killProcessGroup`) on `Upstream`, plus method `func (u *Upstream) killProcessGroupOnce()`.
   - Update `closeSessionAndGroup` in `proc.go` to accept `killGroup func()` instead of calling `killProcessGroup` directly:
     - `Upstream.Close()` passes `u.killProcessGroupOnce`.
     - `Upstream.monitor()` calls `u.killProcessGroupOnce()` when `!u.closed.Load()`.
     - `connectUpstream` failure path (before `Upstream` is created) passes `func() { killProcessGroup(pgid, opts.terminateDuration, opts.logger) }`.
   - Guarantee: `-pgid` is signaled at most ONCE even when `monitor()` detects an unexpected exit concurrently with `Close()`.
2. **F10 — Spec-Guarded Shared Eviction (`pool.go`)**:
   - `EvictSharedIfSpec(ctx, serverName, oldSpec)`:
     - `target := oldSpec.Normalized()`.
     - Under `p.mu.Lock()`:
       - If `cur := p.shared[serverName]; cur != nil && cur.SpecEqual(target)`: detach `u = cur; delete(p.shared, serverName)`.
       - If `pend := p.starting[serverName]; pend != nil && pend.spec.Equal(target)`: mark `pend.evicted = true`, call `pend.cancel()`, keep `pending = pend`.
     - Outside lock: close `u` (if matched) via `closeUpstreams`, wait `pending.done` (if matched) via `waitPending`, return `errors.Join(closeErr, waitErr)`.
   - Existing `EvictShared(ctx, serverName)` stays unchanged for unconditional eviction.

#### Required Tests (WP2)

- **Positive (F8):** race `Upstream.monitor()` exit concurrently against `Upstream.Close()` with an instrumented `killGroupFn` atomic counter under `-race` and assert `killCount == 1`; verify repeated `killProcessGroupOnce()` calls execute once.
- **Positive (F10):**
  - Shared upstream `v1` running -> `EvictSharedIfSpec(ctx, "srv", v1)` evicts and closes `v1`.
  - Shared upstream `v2` running -> `EvictSharedIfSpec(ctx, "srv", v1)` is a no-op (`v2` remains healthy with same PID!).
  - Pending shared start with `v1` -> `EvictSharedIfSpec(ctx, "srv", v1)` cancels and awaits teardown.
  - Pending shared start with `v2` -> `EvictSharedIfSpec(ctx, "srv", v1)` leaves `v2` start uninterrupted and succeeding.
- **Negative:** `EvictSharedIfSpec` on unknown server name returns `nil` (no-op); canceled context during slow close returns `context.Canceled`.

#### Acceptance Command (WP2)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/pool && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/pool/...
```

---

### 3.5 WP3 — `internal/guard` (Policy, Unified MRTR Elicitation, Coercion, Output Guardrails & `ResultCache`)

- **Wave:** 1 (parallel with WP1, WP2; **ZERO import of `internal/config` or `internal/daemon`**)
- **Depends on:** none
- **Owned files:**
  - `internal/guard/policy.go`
  - `internal/guard/coerce.go`
  - `internal/guard/result_cache.go`
  - `internal/guard/output.go`
  - `internal/guard/policy_test.go`
  - `internal/guard/coerce_test.go`
  - `internal/guard/result_cache_test.go`
  - `internal/guard/output_test.go`

#### Go Interface & Type Contracts (`package guard`)

```go
package guard

// --- Policy & Confirmation (policy.go) ---
type Tier string

const (
	TierRead        Tier = "read"
	TierWrite       Tier = "write"
	TierDestructive Tier = "destructive"
)

type Action string

const (
	ActionAllow Action = "allow"
	ActionAsk   Action = "ask"
	ActionDeny  Action = "deny"
)

type ServerRule struct {
	DefaultWrite       Action
	DefaultDestructive Action
}

type Policy struct {
	DefaultWrite       Action
	DefaultDestructive Action
	StrictDestructive  bool
	Servers            map[string]ServerRule
	Tools              map[string]Action // canonical "<server>__<tool>"
}

type Decision struct {
	Allowed        bool
	Action         Action
	TierMismatch   bool
	RequiredCaller string
	Reason         string
}

func CallerForTier(t Tier) string
func (p Policy) Evaluate(toolID, serverName string, actualTier, calledTier Tier) Decision

type ConfirmStatus int

const (
	ConfirmApproved ConfirmStatus = iota
	ConfirmNeedsInput
	ConfirmDenied
)

type ConfirmOutcome struct {
	Status ConfirmStatus
	Result *mcp.CallToolResult
}

type ConfirmerOptions struct {
	SecretKey []byte        // optional 32-byte HMAC key; crypto/rand if empty
	TTL       time.Duration // default 5m
	MaxNonces int           // default 4096
	Now       func() time.Time
}

type Confirmer struct { /* unexported fields */ }

func NewConfirmer(opts ConfirmerOptions) *Confirmer
func SupportsFormElicitation(req *mcp.CallToolRequest) bool
func (c *Confirmer) CheckOrPrompt(req *mcp.CallToolRequest, tier Tier, toolID string, coercedArgs json.RawMessage) ConfirmOutcome

// --- Selective Coercion (coerce.go) ---
func CoerceArgs(rawArgs json.RawMessage, inputSchema any) (json.RawMessage, error)

// --- Bounded TTL ResultCache & gojq Slicing (result_cache.go) ---
const (
	DefaultCacheMaxEntries = 256
	DefaultCacheMaxBytes   = 64 << 20 // 64 MiB
	DefaultCacheTTL        = 10 * time.Minute
	DefaultJQTimeout       = 500 * time.Millisecond
	DefaultMaxOutputBytes  = 16384
	DefaultMaxErrorBytes   = 32768
)

var (
	ErrResultNotFound = errors.New("result_id not found or expired")
	ErrInvalidSlice   = errors.New("invalid result slice parameters")
	ErrSelectTimeout  = errors.New("select expression timed out")
	ErrNotJSON        = errors.New("result payload is not valid JSON")
)

type CachedResult struct {
	ID        string
	ToolID    string
	RawText   string
	IsJSON    bool
	ByteLen   int
	CreatedAt time.Time
	ExpiresAt time.Time
}

type ResultCacheOptions struct {
	MaxEntries int           // default 256
	MaxBytes   int64         // default 64 MiB
	TTL        time.Duration // default 10m
	JQTimeout  time.Duration // default 500ms
	Now        func() time.Time
}

type SliceResult struct {
	ResultID   string `json:"result_id"`
	ToolID     string `json:"tool_id,omitempty"`
	TotalBytes int    `json:"total_bytes"`
	Offset     int    `json:"offset,omitempty"`
	Returned   int    `json:"returned_bytes"`
	Truncated  bool   `json:"truncated"`
	NextOffset int    `json:"next_offset,omitempty"`
	Content    string `json:"content"`
}

type ResultCache struct { /* unexported fields */ }

func NewResultCache(opts ResultCacheOptions) *ResultCache
func (c *ResultCache) Put(toolID, payload string, isJSON bool) (string, bool)
func (c *ResultCache) Get(id string) (*CachedResult, bool)
func (c *ResultCache) Slice(ctx context.Context, id, selectExpr string, offset, maxBytes int) (*SliceResult, error)
func (c *ResultCache) SetTTL(ttl time.Duration)
func (c *ResultCache) Len() int
func (c *ResultCache) TotalBytes() int64

// --- Output Guardrails & Shape Skeleton (output.go) ---
type OutputOptions struct {
	Mode            string // "meta" or "passthrough"
	ToolID          string
	MaxOutputBytes  int
	MaxErrorBytes   int
	HasOutputSchema bool
	Cache           *ResultCache
}

func GuardResult(res *mcp.CallToolResult, opts OutputOptions) (guarded *mcp.CallToolResult, resultID string)
func ShapeSkeleton(raw []byte) (string, bool)
```

#### Behavioral Specifications

1. **Policy & Tier Evaluation (`policy.go`)**:
   - Strict tier match first: `actualTier != calledTier` -> `Allowed: false, TierMismatch: true, RequiredCaller: CallerForTier(actualTier)` with actionable error naming the required caller.
   - Precedence: `Policy.Tools[toolID]` -> (if `read`: `ActionAllow`) -> `Policy.Servers[serverName].Default{Write|Destructive}` -> `Policy.Default{Write|Destructive}` -> fallback (`write` = `allow`, `destructive` = `deny`).
2. **Unified MRTR Elicitation Confirmation (`policy.go`)**:
   - Round 1 (`req.Params.RequestState == ""` and `len(req.Params.InputResponses) == 0`):
     - If `!SupportsFormElicitation(req)` -> `ConfirmDenied` with actionable `IsError: true` text explaining elicitation is unsupported and how to override in `[policy.tools]`.
     - Otherwise mint `v1.<expUnix>.<16ByteRandHex>.<hmacSHA256Hex>` covering `v1|tier|toolID|sha256(canonicalJSON(coercedArgs))|expUnix|nonce`, and return `ConfirmNeedsInput` with `&mcp.CallToolResult{InputRequests: mcp.InputRequestMap{"confirm": &mcp.ElicitParams{Mode: "form", Message: ..., RequestedSchema: ...}}, RequestState: token}` (strictly empty `Content`, `nil` `StructuredContent`, `IsError: false`).
   - Round 2 (`RequestState != ""` or `len(InputResponses) > 0`):
     - Require BOTH present; verify version, `now <= exp`, constant-time `hmac.Equal` against current `(tier, toolID, canonicalArgsHash)`, and single-use nonce consumption (pruning expired nonces; capping map at `MaxNonces`).
     - Require `InputResponses["confirm"]` to be `*mcp.ElicitResult` with `Action == "accept"` AND `Content["confirm"] == true` (bool). On `"decline"`, `"cancel"`, or `confirm != true`, return `ConfirmDenied` (`IsError: true`).
3. **Selective Coercion (`coerce.go`)**:
   - Unmarshal `rawArgs` to `map[string]json.RawMessage`; leave untouched if empty, `"null"`, or non-object.
   - Extract top-level `properties` from `inputSchema` (`map[string]any`, `*jsonschema.Schema`, `json.RawMessage`).
   - Only coerce key `k` if its property schema accepts `"object"` or `"array"` AND does NOT accept `"string"`, AND `args[k]` is currently a JSON string whose trimmed value is valid JSON matching the expected container type (`{...}` for object, `[...]` for array).
   - Never touch `"string"` properties, union properties containing `"string"`, unknown properties, or invalid JSON strings. If nothing changed, return `rawArgs` verbatim.
4. **`ResultCache` & `gojq` Slicing (`result_cache.go`)**:
   - Thread-safe LRU cache with TTL expiry, `MaxEntries`, and `MaxBytes` eviction. Payloads exceeding `MaxBytes` alone return `"", false`.
   - `Slice`:
     - When `selectExpr != ""`: require `entry.IsJSON` (else `ErrNotJSON`), `gojq.Parse` -> `gojq.Compile` (NO `WithEnvironLoader`!), decode `entry.RawText` via `json.NewDecoder` + `UseNumber()` (normalizing `"null"` -> untyped `nil`), execute `code.RunWithContext(jqCtx, input)` with `500ms` timeout, bound collected output size/items to prevent memory DoS, handle `*gojq.HaltError` (`Value() == nil` stops cleanly; non-nil returns error), marshal single value or array of multiple values via `gojq.Marshal`, then apply UTF-8-safe `offset`/`maxBytes` pagination.
     - When `selectExpr == ""`: UTF-8-safe byte slice `[offset : end]` with `Truncated` and `NextOffset`.
5. **Output Guardrails & `ShapeSkeleton` (`output.go`)**:
   - `IsError == true`: preserve `IsError: true` and all non-text `mcp.Content` blocks; cap text blocks to `MaxErrorBytes` using head (~60%) + `\n... [truncated N bytes] ...\n` + tail (~40%), UTF-8 safe.
   - `Mode == "passthrough"`: preserve non-text blocks and NEVER mutate `StructuredContent` when `HasOutputSchema` is true.
   - `Mode == "meta"`: type-switch on `*mcp.TextContent` only; preserve `*mcp.ImageContent`, `*mcp.AudioContent`, `*mcp.ResourceLink`, `*mcp.EmbeddedResource`, and unknown `Content` types untouched. If text/structured payload exceeds `MaxOutputBytes`, cache full payload in `Cache`, clear `StructuredContent`, and replace text content with truncated preview + `ShapeSkeleton` (if valid JSON) + actionable `result_id` slice hint fitting cleanly inside the budget.
   - `ShapeSkeleton`: deterministic sorted-key structural outline (max depth 4, max 24 keys/object, max 2 KiB) showing object keys, array lengths, element shapes, and large string byte lengths.

#### Required Tests (WP3)

- **Positive:**
  - Policy: precedence (`Tools` > `Servers` > global defaults), `read`/`write`/`destructive` allow/ask/deny, `CallerForTier`.
  - Confirmer: full round-trip with real in-memory `mcp.Server` + `mcp.Client` on **BOTH** `ProtocolVersion: "2025-11-25"` AND `ProtocolVersion: "2026-07-28"` with `ElicitationHandler` accepting (`confirm: true`), plus whitespace/key-order re-serialization tolerance on retry.
  - Coerce: stringified JSON object -> object, stringified JSON array -> array, nullable `["object", "null"]` -> object, unchanged-args fast path.
  - ResultCache & Slice: `Put`/`Get`, LRU eviction on `MaxEntries` and `MaxBytes`, TTL expiration, `SetTTL`, `gojq` filter (`.items[0]`, `.items | length`, multi-output `.items[].id`, `json.Number` 64-bit int preservation, `"null"` input normalization, `halt` clean stop), byte `offset`/`maxBytes` multi-page UTF-8 slicing.
  - Output: small result untouched; meta-mode overflow caches payload + emits `ShapeSkeleton` + `result_id` hint; multimodal (`TextContent` + `ImageContent` + `AudioContent` + `ResourceLink` + `EmbeddedResource`) preserved untouched; `IsError: true` head+tail truncation; passthrough preserves `StructuredContent` when `HasOutputSchema == true`.
- **Negative:**
  - Policy: cross-tier rejection (`call_read` on write, `call_write` on destructive, `call_destructive` on read).
  - Confirmer: client without `Elicitation` capability (and URL-only elicitation client) fails closed; user `"decline"`, `"cancel"`, and `confirm: false` denied on BOTH `2025-11-25` and `2026-07-28`; tampered `RequestState`, swapped `toolID`, mutated `args`, expired token, replayed nonce, and missing `RequestState` or `InputResponses` all denied.
  - Coerce: `"string"` property containing `{"a":1}` (`write_file`) NEVER coerced; union `["string", "object"]` NEVER coerced; malformed JSON string for object property left unchanged; non-object raw args left unchanged.
  - ResultCache & Slice: unknown/expired `result_id` -> `ErrResultNotFound`; negative offset -> `ErrInvalidSlice`; `select` on non-JSON -> `ErrNotJSON`; invalid jq syntax -> `ErrInvalidSlice`; runaway jq query (`while(true; .+1)`) -> `ErrSelectTimeout` within ~500ms; `select: "env"` returns `{}` (never leaks OS env!); `halt_error(1)` returns error; payload > `MaxBytes` returns `"", false` without evicting existing cache.

#### Acceptance Command (WP3)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/guard && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/guard/...
```

---

### 3.6 WP4 — `internal/catalog` (Hashing, Cold Sync, Atomic `catalog.json`, Drift & Identifier Search)

- **Wave:** 2
- **Depends on:** WP1 (`internal/config`), WP2 (`internal/pool`), WP3 (`internal/guard`)
- **Owned files:**
  - `internal/catalog/types.go`
  - `internal/catalog/hash.go`
  - `internal/catalog/store.go`
  - `internal/catalog/sync.go`
  - `internal/catalog/search.go`
  - `internal/catalog/hash_test.go`
  - `internal/catalog/store_test.go`
  - `internal/catalog/sync_test.go`
  - `internal/catalog/search_test.go`

#### Go Interface & Type Contracts (`package catalog`)

```go
package catalog

const CurrentVersion = 1

var (
	ErrInvalidToolID   = errors.New("invalid tool id")
	ErrAmbiguousToolID = errors.New("ambiguous tool id")
	ErrServerNotFound  = errors.New("server not found in config")
)

type ToolEntry struct {
	Name           string    `json:"name"`
	DefinitionHash string    `json:"definition_hash"`
	Tool           *mcp.Tool `json:"tool"`
}

type ServerEntry struct {
	Name             string      `json:"name"`
	StaticConfigHash string      `json:"static_config_hash"`
	SyncedAt         time.Time   `json:"synced_at"`
	LastError        string      `json:"last_error,omitempty"`
	Tools            []ToolEntry `json:"tools,omitempty"`
}

type Catalog struct {
	Version int                    `json:"version"`
	Servers map[string]ServerEntry `json:"servers"`
}

type DriftEntry struct {
	Server              string     `json:"server"`
	Tool                string     `json:"tool"`
	ToolID              string     `json:"tool_id"`
	Kind                string     `json:"kind"` // "modified", "override_invalidated"
	OldHash             string     `json:"old_hash,omitempty"`
	NewHash             string     `json:"new_hash"`
	OldTier             guard.Tier `json:"old_tier,omitempty"`
	NewTier             guard.Tier `json:"new_tier"`
	OverrideInvalidated bool       `json:"override_invalidated,omitempty"`
}

type CandidateOverride struct {
	Server         string `json:"server"`
	Tool           string `json:"tool"`
	ToolID         string `json:"tool_id"`
	DefinitionHash string `json:"definition_hash"`
}

type TierCounts struct {
	Read        int `json:"read"`
	Write       int `json:"write"`
	Destructive int `json:"destructive"`
}

type ServerSyncReport struct {
	Server             string              `json:"server"`
	Status             string              `json:"status"` // "ok" or "error"
	ToolCount          int                 `json:"tool_count"`
	Tiers              TierCounts          `json:"tiers"`
	Added              int                 `json:"added,omitempty"`
	Removed            int                 `json:"removed,omitempty"`
	Drift              []DriftEntry        `json:"drift,omitempty"`
	CandidateOverrides []CandidateOverride `json:"candidate_overrides,omitempty"`
	Error              string              `json:"error,omitempty"`
}

type SyncReport struct {
	SyncedAt time.Time          `json:"synced_at"`
	Servers  []ServerSyncReport `json:"servers"`
	Failed   int                `json:"failed"`
}

// Canonical ID helpers (types.go)
func NewCatalog() *Catalog
func (c *Catalog) Clone() *Catalog
func CanonicalToolID(serverName, toolName string) string
func ResolveToolID(id string, knownServers []string) (server, tool, canonical string, err error)

// Hashing, Classification & Signatures (hash.go)
func StaticConfigHash(srv config.ServerConfig) string
func DefinitionHash(tool *mcp.Tool) (string, error)
func ClassifyTool(tool *mcp.Tool, strictDestructive bool, overrides []config.ReadOnlyOverride) (tier guard.Tier, defHash string, overrideMatched bool, overrideStale bool, err error)
func FormatSignature(toolID string, tool *mcp.Tool, tier guard.Tier) string
func IsReadOnlyCandidate(toolName string, tool *mcp.Tool, effectiveTier guard.Tier) bool
func BuildServerEntry(name string, srv config.ServerConfig, tools []*mcp.Tool, syncedAt time.Time) ServerEntry
func CompareDrift(name string, prev *ServerEntry, next ServerEntry, policy config.PolicyConfig, overrides []config.ReadOnlyOverride) (added, removed int, drift []DriftEntry)

// Atomic Store (store.go)
func Load(path string) (*Catalog, error)           // missing file -> empty NewCatalog()
func Save(path string, cat *Catalog) error         // 0700 dir, 0600 temp file + sync + atomic rename + sibling flock

// Cold Sync (sync.go)
func SyncServer(ctx context.Context, name string, srv config.ServerConfig, policy config.PolicyConfig, prev *ServerEntry, cwd string, poolOpts pool.Options) (ServerEntry, ServerSyncReport)
func SyncAll(ctx context.Context, cfg *config.Config, existing *Catalog, serverFilter, cwd string, poolOpts pool.Options) (*Catalog, *SyncReport, error)

// Identifier Search & Frozen Manifest (search.go)
type SearchRequest struct {
	Query  string   `json:"query,omitempty"`
	Server string   `json:"server,omitempty"` // "" = all active, "*" = list servers + status, "<name>" = single server
	IDs    []string `json:"ids,omitempty"`
	Limit  int      `json:"limit,omitempty"`  // default 6, max 50
}

type ServerSummary struct {
	Name      string   `json:"name"`
	Status    string   `json:"status"` // "indexed", "unindexed", "error"
	ToolCount int      `json:"tool_count"`
	Tags      []string `json:"tags,omitempty"`
	Profiles  []string `json:"profiles,omitempty"`
	LastError string   `json:"last_error,omitempty"`
}

type ToolMatch struct {
	ID        string     `json:"id"`
	Server    string     `json:"server"`
	Name      string     `json:"name"`
	Tier      guard.Tier `json:"tier"`
	Signature string     `json:"signature"`
	Summary   string     `json:"summary,omitempty"`
}

type ToolDetail struct {
	ID             string               `json:"id"`
	Server         string               `json:"server"`
	Name           string               `json:"name"`
	Tier           guard.Tier           `json:"tier"`
	Signature      string               `json:"signature"`
	Description    string               `json:"description,omitempty"`
	InputSchema    any                  `json:"input_schema,omitempty"`
	OutputSchema   any                  `json:"output_schema,omitempty"`
	Annotations    *mcp.ToolAnnotations `json:"annotations,omitempty"`
	DefinitionHash string               `json:"definition_hash"`
}

type SearchResponse struct {
	Servers      []ServerSummary `json:"servers,omitempty"`
	Matches      []ToolMatch     `json:"matches,omitempty"`
	Tools        []ToolDetail    `json:"tools,omitempty"`
	NotFound     []string        `json:"not_found,omitempty"`
	TotalMatches int             `json:"total_matches,omitempty"`
}

func Tokenize(s string) []string
func ServerIndexStatus(cat *Catalog, name string, srv config.ServerConfig) (status string, entry *ServerEntry)
func Search(cat *Catalog, cfg *config.Config, profile string, req SearchRequest) SearchResponse
func FormatManifest(cat *Catalog, cfg *config.Config, profile string) string
```

#### Behavioral Specifications

1. **`StaticConfigHash`**: SHA-256 of canonical JSON `{transport, command, args, url, env}` where `env` is a sorted copy of variable **names** only — never resolves or reads live env values!
2. **`DefinitionHash`**: SHA-256 of canonical sorted-key JSON over `{name, title, description, inputSchema, outputSchema, annotations}` (schemas normalized through JSON remarshal so `*jsonschema.Schema` and `map[string]any` yield identical hashes).
3. **`ClassifyTool`**:
   - Checks `overrides` matching `tool.Name`: exact `DefinitionHash` match -> `guard.TierRead, overrideMatched=true`; hash mismatch -> `overrideStale=true` (does NOT classify as `read`, falls through fail-safe!).
   - Checks annotations: `DestructiveHint != nil && *DestructiveHint` -> `TierDestructive`; else `ReadOnlyHint` -> `TierRead`; else `DestructiveHint != nil` (explicit `false`) -> `TierWrite`; else (`strictDestructive` ? `TierDestructive` : `TierWrite`).
4. **`FormatSignature`**: `<server>__<tool>(reqA: str, reqB: int, optA?: bool) [<tier>]` — required params sorted alphabetically first, optional params sorted alphabetically second, compact types (`str`, `int`, `num`, `bool`, `obj`, `arr`/`arr<T>`, `any`), truncated with `+N more` beyond 8 params.
5. **`IsReadOnlyCandidate`**: checks first identifier token (`get`, `list`, `search`, `describe`, `read`, `fetch`, `show`, case-insensitive) when tool is unannotated/currently `write` (or `destructive` solely via `strict_destructive` without explicit `destructiveHint: true`).
6. **`ResolveToolID`**: `<server>__<tool>` always unambiguous; `<server>.<tool>` matches configured `knownServers` with prefix `srv+"."` and succeeds iff **exactly 1** server matches (returns `ErrAmbiguousToolID` on `>1`, `ErrInvalidToolID` on invalid format).
7. **Cold Sync (`SyncServer` / `SyncAll`)**:
   - Spawns a dedicated short-lived `pool.New(poolOpts)`, calls `Acquire` once (using ephemeral session ID for session servers or direct spec for shared), collects `u.Tools()`, and immediately runs `defer syncPool.Close(teardownCtx)` (5s timeout) so **zero** idle processes remain.
   - `SyncAll` syncs matching servers (bounded concurrency of 4), merges into a cloned `Catalog`, prunes entries for servers removed from `cfg` (only when `serverFilter == ""`), and returns deterministic server-sorted `SyncReport`.
8. **Identifier Search (`Tokenize` + `Search`)**:
   - Splits on `_`, `-`, `.`, `/`, whitespace, punctuation, and `camelCase` / acronym boundaries (`getUserID` -> `["get", "user", "id"]`, `parseHTMLDoc` -> `["parse", "html", "doc"]`). **NO Porter stemming!**
   - Weighted BM25-like scoring: exact ID/tool name boost > tool name tokens > server/tags tokens > top-level parameter name tokens > description tokens + all-terms-matched bonus. Default `limit = 6`, max `50`.
   - `ids[]` resolves each ID (both `__` and unambiguous `.`), respects profile visibility, returns full `InputSchema`, `OutputSchema`, `Annotations`, and lists missing IDs in `NotFound`.
   - `server == "*"` returns `Servers` for all profile-active servers with status (`indexed`/`unindexed`/`error`).
9. **`FormatManifest`**: lists ALL profile-active configured servers with `[N]`, `[unindexed]`, or `[error]` status tags in sorted order.

#### Required Tests (WP4)

- **Positive:** `StaticConfigHash` invariant to `env` slice order and live env values (never includes secret env values) while changing on `command`/`args`/`env`-name changes; `DefinitionHash` identical between `map[string]any` and `*jsonschema.Schema`; `ClassifyTool` across all annotation + `strictDestructive` + matching `ReadOnlyOverride` combinations; `FormatSignature` required/optional sorting & compact types; `IsReadOnlyCandidate` on `get_*`, `list_*`, `search_*`, `describe_*`, `read_*`, `fetch_*`, `show_*` and `getUser`; `CompareDrift` detecting modified definitions + invalidated overrides; `Load`/`Save` atomic `0600` in `0700` dir with no leftover temp files; `SyncServer` & `SyncAll` against `TestMain` mock stdio MCP server verifying tool capture AND asserting upstream PID exits (`ESRCH` — zero idle processes left behind!); `Tokenize` (`snake_case`, `kebab-case`, `camelCase`, `HTMLParser`, `foo/bar.baz`, no Porter stemming); `Search` (`query`, `server`, `server="*"`, `ids[]` with both `__` and unambiguous `.`, `limit` default 6, profile filtering); `FormatManifest` with `[N]`, `[unindexed]`, `[error]`.
- **Negative:** `ReadOnlyOverride` hash mismatch -> NOT classified as `read` and sets `overrideStale=true`; `destructiveHint: true` + `readOnlyHint: true` -> `TierDestructive`; `ResolveToolID` rejecting ambiguous dotted server names (`foo` + `foo.bar` with `foo.bar.baz` -> `ErrAmbiguousToolID`), empty/missing delimiter -> `ErrInvalidToolID`; `SyncAll` with unknown `serverFilter` -> `ErrServerNotFound`; `SyncServer` on failing binary records `LastError` cleanly without panicking or leaving processes; `Load` corrupt JSON returns error; `Search` excludes servers outside requested profile and reports out-of-profile `ids` in `NotFound`.

#### Acceptance Command (WP4)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/catalog && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/catalog/...
```

---

### 3.7 WP5 — `internal/daemon` (Meta-Mode, New HTTP APIs, F6 & F10)

- **Wave:** 3
- **Depends on:** WP1 (`internal/config`), WP2 (`internal/pool`), WP3 (`internal/guard`), WP4 (`internal/catalog`)
- **Owned files:**
  - `internal/daemon/types.go`
  - `internal/daemon/lock.go`
  - `internal/daemon/client.go`
  - `internal/daemon/server.go`
  - `internal/daemon/passthrough.go`
  - `internal/daemon/meta.go`
  - `internal/daemon/lock_test.go`
  - `internal/daemon/client_test.go`
  - `internal/daemon/server_test.go`
  - `internal/daemon/passthrough_test.go`
  - `internal/daemon/meta_test.go`

#### Go Interface & Type Contracts (`package daemon`)

```go
package daemon

const (
	// Existing M1 constants preserved unchanged, plus:
	ModeMeta = "meta"
)

// Options adds optional CacheDir (defaults to config.CacheDir()).
type Options struct {
	RuntimeDir string
	ConfigPath string
	CacheDir   string
	Version    string
	Logger     *slog.Logger
	PoolOpts   pool.Options
}

// EnsureOptions adds optional CacheDir propagated when spawning detached daemon.
type EnsureOptions struct {
	RuntimeDir    string
	ConfigPath    string
	CacheDir      string
	ClientVersion string
	Logger        *slog.Logger
	SpawnFunc     func(ctx context.Context) error
	StartTimeout  time.Duration
	PollInterval  time.Duration
}

// New HTTP DTOs (types.go)
type SyncRequest struct {
	Server string `json:"server,omitempty"`
	Cwd    string `json:"cwd,omitempty"`
}

type DiscoverRequest struct {
	Query   string   `json:"query,omitempty"`
	Server  string   `json:"server,omitempty"`
	IDs     []string `json:"ids,omitempty"`
	Limit   int      `json:"limit,omitempty"`
	Profile string   `json:"profile,omitempty"`
	Cwd     string   `json:"cwd,omitempty"`
}

type ToolCallRequest struct {
	ID       string          `json:"id"`
	Args     json.RawMessage `json:"args,omitempty"`
	Tier     string          `json:"tier,omitempty"`
	Profile  string          `json:"profile,omitempty"`
	Cwd      string          `json:"cwd,omitempty"`
	MaxBytes int             `json:"max_bytes,omitempty"`
}

type ToolCallResponse struct {
	ToolID            string `json:"tool_id"`
	Tier              string `json:"tier"`
	IsError           bool   `json:"is_error,omitempty"`
	Content           []any  `json:"content,omitempty"`
	StructuredContent any    `json:"structured_content,omitempty"`
	ResultID          string `json:"result_id,omitempty"`
}

// New Client methods (client.go)
func (c *Client) Sync(ctx context.Context, req SyncRequest) (*catalog.SyncReport, error)
func (c *Client) DiscoverTools(ctx context.Context, req DiscoverRequest) (*catalog.SearchResponse, error)
func (c *Client) CallTool(ctx context.Context, req ToolCallRequest) (*ToolCallResponse, error)
func (c *Client) GetResult(ctx context.Context, id, selectExpr string, offset, maxBytes int) (*guard.SliceResult, error)
```

#### Behavioral Specifications

1. **F6 — `pollDaemonHealth` Lock Re-Acquisition (`lock.go`)**:
   - `maybeSpawnDaemon` returns `(spawned bool, err error)` (`spawned == false` when `AcquireDaemonLock` returned `ErrAlreadyRunning`).
   - Inside `pollDaemonHealth`, when `client.Health` fails with an unreachable-socket error (`os.ErrNotExist`, `syscall.ENOENT`, `syscall.ECONNREFUSED`, or `*net.OpError{Op: "dial"}`):
     - If `!spawned`, re-attempt `maybeSpawnDaemon` on subsequent poll ticks (recovers immediately once a shutting-down daemon releases `hubd.lock`!).
     - If `spawned`, allow a short grace backoff (`max(5*interval, 250ms)`) before re-attempting `maybeSpawnDaemon` so normal startup is never double-spawned while a crashed-on-boot daemon still recovers.
2. **F10 — Spec-Guarded Reload Eviction & Catalog Reload (`server.go`)**:
   - `changedSharedServers(oldCfg, newCfg)` returns `[]sharedEviction{{name, oldSpec}}`.
   - `evictSharedServers` calls `d.pool.EvictSharedIfSpec(evictCtx, ev.name, ev.oldSpec)`.
   - `handleReload` also reloads `catalog.json` from `config.CatalogPath(d.cacheDir)` (logging warning and preserving existing in-memory catalog on read/parse error) and updates `d.resultCache.SetTTL(newCfg.Policy.ResultCacheTTLDuration())`.
3. **New HTTP Routes (`server.go` + `client.go`)**:
   - `POST /v1/sync`: optional JSON body `SyncRequest`; validates target server exists (`404` if unknown), runs cold `catalog.SyncAll`, saves `catalog.json`, updates in-memory catalog & server error map, returns `200` with `*catalog.SyncReport`.
   - `POST /v1/tools/discover`: decodes `DiscoverRequest`, triggers lazy cold sync for any matching unindexed/config-drifted servers, runs `catalog.Search`, returns `200` with `catalog.SearchResponse`.
   - `POST /v1/tools/call`: decodes `ToolCallRequest`, runs full resolution + policy (`403` on `"deny"` or `"ask"` since HTTP has no elicitation channel; `400` on tier mismatch or bad ID; `404` on unknown server/tool) + coercion + upstream call (releasing ephemeral session upstream if `session`-scoped) + `guard.GuardResult` (`ModeMeta`, `d.resultCache`), returns `200` with `ToolCallResponse`.
   - `GET /v1/results/{id}` (routed via `/v1/results/`): parses optional `?select=`, `?offset=`, `?max_bytes=`, calls `d.resultCache.Slice`, maps `ErrResultNotFound` -> `404`, `ErrInvalidSlice`/`ErrNotJSON` -> `400`, `ErrSelectTimeout` -> `504`, success -> `200` (`guard.SliceResult`).
   - All routes enforce HTTP method (`405` + `Allow`) and bound request body size (`io.LimitReader`, e.g., 1 MiB).
4. **Meta-Mode Session (`meta.go` + `server.go`)**:
   - `validateMCPUpgrade` accepts `ModePassthrough` (default) and `ModeMeta`; `handleMCP` dispatches accordingly.
   - `runMetaSession`:
     - Mints unique `sessionID`, defers `d.releaseSessionUpstreams(sessionID)`.
     - Snapshots config & catalog -> computes frozen `manifest := catalog.FormatManifest(cat, cfg, params.profile)`.
     - Creates `mcp.NewServer` with `ServerOptions{Instructions: manifest, Logger: d.logger, Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{ListChanged: false}}}`.
     - Registers the **4 static meta-tools** via `Server.AddTool`:
       1. `discover_tools` (`ReadOnlyHint: true`, `IdempotentHint: true`, `DestructiveHint: ptr(false)`, `OpenWorldHint: ptr(false)`; description embeds frozen `manifest`). Lazily cold-syncs matching `[unindexed]` servers (serialized via per-server/catalog sync guard so concurrent callers don't double-sync).
       2. `call_read` (`ReadOnlyHint: true`, `DestructiveHint: ptr(false)`). Supports EITHER `result_id` slicing (`select`, `offset`, `max_bytes`, zero upstream call) OR read-tier tool execution (`id`, `args`, `max_bytes`).
       3. `call_write` (`ReadOnlyHint: false`, `DestructiveHint: ptr(false)`). Write-tier execution (`id`, `args`, `max_bytes`).
       4. `call_destructive` (`ReadOnlyHint: false`, `DestructiveHint: ptr(true)`). Destructive-tier execution (`id`, `args`, `max_bytes`).
     - Execution pipeline (`execMetaToolCall`):
       1. Resolve `id` against profile-active servers (`catalog.ResolveToolID`).
       2. Lookup tool in catalog -> if server `[unindexed]`, lazy cold sync -> if tool still missing, acquire upstream and call `u.RefreshTools(ctx)` ONCE (updating catalog + `catalog.json`) before rejecting!
       3. Classify tool (`catalog.ClassifyTool` with live `StrictDestructive` & `ReadOnlyOverrides`) + evaluate `guard.Policy.Evaluate`. Reject tier mismatch or `"deny"` as `IsError: true`.
       4. Coerce args via `guard.CoerceArgs(rawArgs, toolEntry.Tool.InputSchema)` (also gracefully unwrapping a stringified JSON object on outer `args` if an LLM double-encoded it).
       5. If policy decision is `"ask"`: call `d.confirmer.CheckOrPrompt(req, calledTier, canonicalID, coercedArgs)` -> return `ConfirmNeedsInput` or `ConfirmDenied` immediately before touching upstream!
       6. Acquire upstream (`d.pool.Acquire`); verify live tool's `DefinitionHash` against catalog — if drifted, update catalog and re-check tier + policy before calling upstream (rug-pull protection!).
       7. Invoke `u.CallTool(callCtx, toolName, coercedArgs)`. If `*jsonrpc.Error` with `Code == jsonrpc.CodeInvalidParams` (`-32602`), call `u.RefreshTools(callCtx)` ONCE, persist updated catalog, and return `IsError: true` with the error + refreshed tool signature/schema (no duplicate upstream call!).
       8. Apply `guard.GuardResult` with `Mode: ModeMeta`, `MaxOutputBytes` (min of requested `max_bytes` if `> 0` and policy cap, or explicit `max_bytes` capped safely), `MaxErrorBytes`, and `d.resultCache`.
5. **Passthrough Error Cap (`passthrough.go`)**:
   - Preserve Milestone 1 passthrough behavior verbatim for normal results; on `res.IsError == true`, apply `guard.GuardResult` (`Mode: ModePassthrough`, `HasOutputSchema: orig.OutputSchema != nil`, `MaxErrorBytes: cfg.Policy.MaxErrorBytes`) so huge upstream errors stay bounded without ever mutating `StructuredContent` when `outputSchema` is set.

#### Required Tests (WP5)

- **Positive:**
  - **F6:** hold `hubd.lock` with no healthy socket, start `EnsureRunning`, release lock after ~100ms -> `pollDaemonHealth` acquires lock, spawns daemon, and returns healthy `HealthResponse`.
  - **F10:** reload config from shared `v1` -> `v2` while a concurrent `v2` shared upstream is already started -> `handleReload` preserves `v2` (same PID) and evicts only `v1`.
  - HTTP API + `Client`: `POST /v1/sync` (all & single server), `POST /v1/tools/discover` (lazy sync + search + `server="*"` + `ids[]`), `POST /v1/tools/call` (coercion + overflow -> `result_id`), `GET /v1/results/{id}` (`select` + `offset`/`max_bytes`), `POST /v1/reload` reloading updated `catalog.json` and `ResultCacheTTL`.
  - Meta-mode (`meta_test.go`): `ListTools` returns exact 4 tools with exact `ToolAnnotations`; `InitializeResult.Capabilities.Tools.ListChanged == false`; `Instructions` and `discover_tools.Description` contain frozen manifest (`[N]`, `[unindexed]`, `[error]`); lazy cold sync populates `[unindexed]` server without emitting `tools/list_changed`; `call_read` executes read tool AND slices `result_id` via `gojq` + `offset` (upstream call count == 1); `call_write` selective coercion (`object`/`array` coerced, `string` untouched); `call_destructive` with `policy` `"ask"` succeeds via elicitation on **BOTH** `2025-11-25` and `2026-07-28`; unknown tool ID triggers single `RefreshTools` and succeeds if newly added; `-32602` triggers single `RefreshTools` and returns refreshed schema in `IsError: true`; call-time rug-pull drift invalidates stale `read_only_override` before executing upstream.
- **Negative:**
  - Wrong HTTP methods (`405`), bad JSON bodies (`400`), unknown server in `/v1/sync` (`404`), unknown/expired `result_id` in `/v1/results/{id}` (`404`), invalid jq/non-JSON (`400`), jq timeout (`504`), `"deny"` and `"ask"` on `/v1/tools/call` (`403`).
  - Meta-mode: unknown `X-Hub-Mode` (`400`), cross-tier calls rejected with required caller name, `"deny"` policy blocks upstream, `"ask"` fails closed when client lacks elicitation capability, `"ask"` blocks upstream on user `"decline"`/`"cancel"` on BOTH `2025-11-25` and `2026-07-28`, `call_read` rejects both `id` and `result_id` set simultaneously or both empty, out-of-profile server rejected.

#### Acceptance Command (WP5)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/daemon && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/daemon/...
```

---

### 3.8 WP6 — `cmd/hub` (`hub sync`, `--mode meta`, F9), `README.md`, `go.mod` Tidy & Full E2E Suite

- **Wave:** 4
- **Depends on:** WP1, WP3, WP4, WP5
- **Owned files:**
  - `cmd/hub/main.go`
  - `cmd/hub/stdio.go`
  - `cmd/hub/manage.go`
  - `cmd/hub/sync.go`
  - `cmd/hub/main_test.go`
  - `cmd/hub/sync_test.go`
  - `cmd/hub/e2e_test.go`
  - `README.md`
  - `go.mod`
  - `go.sum`

#### CLI & Behavior Specifications

| Subcommand / Change | Flags & Arguments | Behavior & Output Paths |
|---|---|---|
| `hub sync` (NEW, `sync.go`) | `[<name>] [--json]` (interspersed via `parseInterspersedFlags`) | Loads `config.toml` + existing `catalog.json`; if `<name>` missing from config -> exit 1. Runs cold `catalog.SyncAll` (connects once via `internal/pool`, tears down immediately -> zero idle processes), atomically saves `catalog.json` (`0600` in `0700` dir), triggers best-effort `POST /v1/reload`. Outputs either JSON (`*catalog.SyncReport`) or human table + `DRIFT WARNINGS` + copy-pasteable TOML `CANDIDATE read_only_overrides`. Returns exit 1 if any requested server failed to sync (still saving healthy servers). |
| `hub stdio` (`stdio.go`) | `[--mode passthrough\|meta] [--profile <name>]` | Default `--mode` remains `passthrough`. Accepts `meta` and `passthrough`; rejects any other value with exit 2 and zero stdout. Propagates `CacheDir` via `EnsureOptions` / env. |
| `hub ls` **F9** (`manage.go`) | `[--json] [--profile <name>]` | In `writeServersTable`, collapse `\r`, `\n`, `\t` in `LastError` into single spaces so multi-line errors never break `tabwriter` columns. Preserve raw multi-line `LastError` untouched in `--json`. |
| `hub` root (`main.go`) | adds `sync` dispatch & help line | Updates `run()` switch and `printUsage()`. |
| `README.md` | Milestone 2 documentation | Documents Milestone 2 architecture, `MCP_HUB_CACHE_DIR`/`catalog.json`, `hub sync`, `hub stdio --mode meta`, `[policy]` TOML schema, `read_only_overrides`, 4 meta-tools, elicitation, and `result_id` `gojq` slicing. |
| `go.mod` / `go.sum` | `go mod tidy` | Promotes `github.com/itchyny/gojq v0.12.19` from indirect to direct `require` so `make lint` (`go mod tidy -diff`) passes cleanly. |

#### Required Tests (WP6)

1. **Unit tests (`cmd/hub/main_test.go`, `cmd/hub/sync_test.go`)**:
   - Isolate `MCP_HUB_CACHE_DIR` in `setupIsolatedEnv`.
   - `hub sync` (all servers, single server, `--json`, text output with tier breakdown, drift warnings, candidate `read_only_overrides` TOML snippet, best-effort reload against stub daemon, missing server -> exit 1, extra positional args -> exit 2, `--help` -> exit 0 stdout).
   - `hub stdio --mode meta` flag parsing + `--mode bogus` exit 2 zero stdout + help output.
   - **F9:** `writeServersTable` collapses embedded `\n`, `\r`, `\t` in `LastError` to single-line clean columns while `hub ls --json` preserves exact newlines/tabs verbatim.
2. **Real-Binary E2E Tests (`cmd/hub/e2e_test.go`)**:
   - Keep ALL existing Milestone 1 E2E tests green (isolating `MCP_HUB_CACHE_DIR` inside `e2eHarness`).
   - Add Milestone 2 E2E scenarios using compiled `hub` binary and `TestMain` mock stdio servers:
     1. **`hub sync` cold introspection + zero idle processes**: `hub sync` and `hub sync --json`, verify `catalog.json` (`0600` inside `0700` dir), verify mock server PID exited (`ESRCH`), verify tier breakdown and candidate `read_only_overrides`.
     2. **Meta-mode full workflow (`hub stdio --mode meta`)**:
        - `ListTools` == exact 4 meta-tools with expected annotations; `Capabilities.Tools.ListChanged == false`; `Instructions` + `discover_tools.Description` embed frozen manifest.
        - `discover_tools` (`query`, `server`, `server="*"`, `ids[]` returning full `InputSchema` + `OutputSchema` + `Annotations`, plus lazy cold sync on an `[unindexed]` server without `tools/list_changed`).
        - Selective coercion via `call_write` (stringified object/array coerced; JSON-looking `string` arg untouched).
        - Strict tier mismatch errors across `call_read` / `call_write` / `call_destructive`.
        - **`result_id` slicing**: large JSON output truncated with preview + shape skeleton + `result_id`; follow-up `call_read(result_id=..., select=".items | length")` and `call_read(result_id=..., offset=..., max_bytes=...)` succeed AND counter file proves **upstream call count == 1**!
        - Multimodal preservation (`ImageContent` untouched alongside truncated `TextContent`) and `IsError: true` head+tail capping.
        - Upstream `-32602` triggers single live `tools/list` refresh before returning `IsError: true` with refreshed schema.
     3. **Policy (`allow` / `deny` / `ask`) via Elicitation on BOTH `2025-11-25` AND `2026-07-28`**:
        - `deny` blocks upstream without executing.
        - `ask` without client `ElicitationHandler` fails closed (0 upstream calls).
        - `ask` with `ElicitationHandler` accepting succeeds on BOTH `2025-11-25` and `2026-07-28`.
        - `ask` with `ElicitationHandler` declining blocks upstream on BOTH `2025-11-25` and `2026-07-28`.
     4. **Rug-pull drift detection**:
        - Pin `read_only_overrides` with `v1` `definition_hash` -> `call_read` succeeds.
        - Mutate mock server to `v2` -> `hub sync` emits drift warning + invalidated override -> `call_read` rejects (fail-safe).

#### Acceptance Command (WP6 & Full Repo Gate)

```bash
go mod tidy && \
make lint && \
make test && \
make build && \
go tool cover -func=coverage.out
```

---

## 4. Verification & Coverage Matrix

Every output path and gate must be verified before staging:

| Verification Dimension | Paths / Cases Covered |
|---|---|
| **CLI Output Paths** | `hub sync` (text + `--json` + drift + candidates + error), `hub ls` (F9 single-line table + raw `--json`), `hub stdio` (`--mode passthrough`, `--mode meta`, invalid mode) |
| **Protocol Versions** | MCP `2025-11-25` (server-side MRTR elicitation + legacy fallback) and `2026-07-28` (client-side MRTR elicitation) |
| **HTTP API Endpoints** | `POST /v1/sync`, `POST /v1/tools/discover`, `POST /v1/tools/call`, `GET /v1/results/{id}`, `POST /v1/reload` (F10 + catalog reload), `GET /v1/mcp` (`meta` + `passthrough`) |
| **Security & Safety** | HMAC-signed `RequestState` tamper/replay/expiry rejection, fail-closed missing elicitation capability, `gojq` `500ms` timeout + empty `env`, hash-pinned `read_only_overrides` rug-pull invalidation, `0700`/`0600` cache & `catalog.json` perms, `StaticConfigHash` excludes live env values |
| **Polish Regressions** | **F6** (`pollDaemonHealth` lock re-acquire), **F8** (`sync.Once` `-pgid` kill), **F9** (multiline `LastError` table sanitization), **F10** (`EvictSharedIfSpec` skips `v2`) |
| **Coverage & Lint Gates** | `make lint` (`go mod tidy -diff` + `golangci-lint run` = 0 issues), `make test` (`-race`, total coverage `>= 85.0%`, every exported function `>= 80.0%`), `make build` clean |

---

## 5. Risks & Mitigations

| Risk | Mitigation |
|---|---|
| **`go-sdk` MRTR rejects `CallToolResult` if `Content` is non-empty alongside `InputRequests`** | `Confirmer.CheckOrPrompt` constructs `&mcp.CallToolResult{InputRequests: ..., RequestState: ...}` exclusively (nil `Content`, nil `StructuredContent`, `IsError: false`), verified by tests on both `2025-11-25` and `2026-07-28`. |
| **Pathological `gojq` `select` expressions (`range(10000000)` / infinite loop) causing CPU or RAM DoS** | Enforce `500ms` `context.WithTimeout` via `code.RunWithContext`, bound collected output bytes/items while iterating `iter.Next()`, and never attach `WithEnvironLoader`. |
| **Test suites polluting host `~/Library/Caches/mcp-hub/catalog.json`** | `daemon.Options.CacheDir` / `MCP_HUB_CACHE_DIR` isolated to temp dirs in every unit and E2E test harness. |
| **Concurrent lazy cold sync storms in meta-mode** | Serialize/deduplicate lazy sync per server inside `Daemon` so concurrent `discover_tools` / `call_*` requests introspect an `[unindexed]` server once and write `catalog.json` atomically via sibling flock. |
| **Dotted server names colliding with `<server>.<tool>` shorthand** | `ResolveToolID` matches against configured server names and returns `ErrAmbiguousToolID` whenever `> 1` configured servers match, directing the caller to canonical `<server>__<tool>`. |
| **All architectural decisions resolved** | Zero `needs Hunter` items remain; every decision is documented as `architect decided:` in Section 2.3. |
