# Milestone 6 Implementation Plan — Full MCP Protocol Support (`v0.1.0`)

- **Repository:** `/Users/hunter/projects/mcp-hub` (`github.com/HMetcalfeW/mcp-hub`, off `main` `69f1c59`)
- **Runtime Toolchain:** Go `1.27.4`, `golangci-lint` `v2.x`, GNU Make `3.81`, Node, Python 3
- **Dependencies:** **ZERO new external dependencies.** `go.mod` and `go.sum` remain untouched (`go mod tidy -diff` empty). Everything required ships in `github.com/modelcontextprotocol/go-sdk v1.9.1` and the Go 1.27 standard library.
- **PR Strategy:** Split cleanly into two independently mergeable, reasonably sized PRs:
  - **PR #7 (M6A):** Server->Client Content Primitives — Resources, Resource Templates, Resource Subscriptions, `ResourceLink` / `EmbeddedResource` URI Rewriting, Prompts, and Completions (~1,500–2,000 prod LOC, ~1,800–2,200 test LOC).
  - **PR #8 (M6B):** Bidirectional & Operational Primitives — Roots, Sampling (with policy guard), Upstream Elicitation (form, URL, completion notifications, `-32042`, MRTR), and Logging (~1,400–1,900 prod LOC, ~1,800–2,200 test LOC).
- **Gates (every PR):** `make fmt`, `make lint` (`go mod tidy -diff` + `golangci-lint run`), `make test` (`-race`, `>= 85.0%` total coverage, no exported function `< 80.0%`), `make build`, `make smoke`, `make test-sdk`.

---

## 1. Non-Negotiable Architectural Invariants

1. **Meta-mode token advantage preserved:** Meta mode keeps **exactly 4 static tools** (`discover_tools`, `call_read`, `call_write`, `call_destructive`), frozen `Instructions` manifest, and `Capabilities.Tools = &mcp.ToolCapabilities{ListChanged: false}`. MCP `resources/*`, `prompts/*`, `completion/*`, `roots/*`, `sampling/*`, `elicitation/*`, and `logging/*` are bridged natively via MCP protocol capabilities in **both** `passthrough` and `meta` modes at **zero upfront LLM tool-schema token tax**.
2. **Repo-local `.mcp-hub.toml` trust enforcement:** Untrusted or modified repo servers NEVER spawn, NEVER connect, and NEVER expose resources, templates, subscriptions, prompts, completions, roots, sampling, elicitation, or logs. Global `config.toml` always wins server-name collisions. Repo `.mcp-hub.toml` continues to strictly forbid `[policy]`, `[daemon]`, and `read_only_overrides`.
3. **Cross-repo & cross-profile isolation:** Every `resources/*`, `prompts/*`, `completion/*`, and subscription operation re-evaluates `effectiveView` (`profile`, `cwd`, trust status, global-wins-over-repo) and isolates internal pool keys, in-memory repo catalogs, and subscription fan-out by `poolKey`.
4. **Strict `shared` vs `session` isolation:** Server-initiated client context primitives (`roots/list`, legacy `sampling/createMessage`, legacy upstream `elicitation/create`, and upstream `notifications/message`) NEVER leak across sessions sharing a `scope = "shared"` upstream.
5. **Package boundary hygiene:** `internal/pool`, `internal/auth`, and `internal/guard` NEVER import `internal/config` or `internal/daemon`. `internal/testutil` is NEVER imported by production code.
6. **Zero `go.mod` changes:** No new dependencies; `go mod tidy -diff` must remain empty.

---

## 2. Complete MCP Protocol Matrix (Verified Against `go-sdk@v1.9.1`)

All `file:line` references below are verified directly against `/Users/hunter/go/pkg/mod/github.com/modelcontextprotocol/go-sdk@v1.9.1/mcp/`.

| MCP Capability / Primitive | Protocol Methods & Notifications | Current `mcp-hub` Status (`69f1c59`) | Planned Target & Scope | Verified `go-sdk@v1.9.1` APIs & Gotchas |
|---|---|---|---|---|
| **Protocol Lifecycle & Discovery** | `initialize`, `notifications/initialized`, SEP-2575 `server/discover` | **Implemented** (UDS `2025-11-25` & `2026-07-28`; Loopback HTTP stateful `2025-11-25` + `server/discover` probe optimization). | **M6A + M6B:** Update `ServerOptions.Capabilities` in `buildMetaMCPServer`, `buildPassthroughMCPServer`, and `buildProbeMCPServer` so advertised capabilities match bridged features. | `server.go:682-730` (`Server.capabilities()`), `server.go:989-1021` (`discover`), `client.go:320-465` (`Connect`/`discover`), `streamable.go:919-924` (stateful HTTP negotiates `<= 2025-11-25`). |
| **Tools** | `tools/list`, `tools/call`, `notifications/tools/list_changed`, multimodal `Content`, `StructuredContent` | **Implemented** (`passthrough` `<server>__<tool>`; `meta` 4 static tools + catalog/policy/guard/coercion/cache). Gap: `ResourceLink.URI` and `EmbeddedResource.Resource.URI` in tool outputs are not rewritten to hub URIs. | **M6A:** Rewrite `ResourceLink.URI` and `EmbeddedResource.Resource.URI` in `CallToolResult.Content` (`meta`, `passthrough`, and `/v1/tools/call`) to `mcp-hub://server/<srv>/<rawURI>`. Never mutate `StructuredContent`. Keep `meta` `Tools.ListChanged: false`. **M6B:** Preserve `-32042` `URLElicitationRequiredError` + MRTR passthrough. | `content.go:128-188` (`ResourceLink`, `EmbeddedResource`), `server.go:1066-1089` (`callTool`), `server.go:879-889` (`shouldSendListChangedNotification` honors `Tools.ListChanged: false`). |
| **Resources** | `resources/list`, `resources/read`, `notifications/resources/list_changed` | **Not implemented.** | **M6A:** Full bridging in `meta` (cold-synced `catalog.json` + lazy singleflight sync, zero idle spawns) and `passthrough` (live upstreams) over UDS & Loopback HTTP. Lossless `mcp-hub://server/<server>/<rawURI>` URIs. Paginated aggregation, progress forwarding on `resources/read`, live `list_changed` relay. | `client.go:1315-1381, 1617-1624` (`ListResources`, `ReadResource`, `Resources` iterator); `server.go:644-659, 1091-1167`. **Gotcha:** `Server.readResource` rejects URIs not in static `s.resources`/`s.resourceTemplates`; using `AddReceivingMiddleware` enables dynamic/unlisted `ResourceLink` URIs, lazy `meta` sync, and real-time untrust revocation! **Gotcha:** `ss.NotifyResourceListChanged` (`server.go:1695`) is a NO-OP on `2025-11-25`; use `Server.AddResource` internal trigger (`server.go:645, 799-828`) to notify BOTH `2025-11-25` and `2026-07-28`. |
| **Resource Templates** | `resources/templates/list` (RFC 6570 URI templates) | **Not implemented.** | **M6A:** Cold-synced + live-proxied aggregation in `meta` and `passthrough` with lossless prefix `mcp-hub://server/<server>/<rawURITemplate>` preserving all RFC 6570 expressions (`{id}`, `{+path}`, `{?q,page}`, `{#frag}`). Graceful empty fallback if upstream returns `-32601` `MethodNotFound` for templates. | `client.go:1333-1348, 1630-1637` (`ListResourceTemplates`, `ResourceTemplates` iterator); `resource.go:181-188`; `uritemplate/v3/parse.go:38-49` (every char in `mcp-hub://server/<srv>/` is in RFC 6570 `rangeLiterals`). |
| **Resource Subscriptions** | `resources/subscribe`, `resources/unsubscribe`, `notifications/resources/updated`, SEP-2575 `subscriptions/listen` + `notifications/subscriptions/acknowledged` | **Not implemented.** | **M6A:** Full bridging via `ServerOptions.SubscribeHandler` + `UnsubscribeHandler` + ref-counted daemon `subscriptionHub` keyed by `(poolKey, rawURI)`. Works seamlessly on both `2025-11-25` (`resources/subscribe`) and `2026-07-28` (`subscriptions/listen`). Automatic cleanup on session disconnect and immediate revocation on `hub untrust`/reload. | `server.go:1247-1468` (`ResourceUpdated`, `subscribe`, `unsubscribe`, `subscriptionsListen`); `client.go:1398-1524` (`Subscribe`, `Unsubscribe`, `ResourceUpdatedHandler`). **Gotcha #1:** `ss.NotifyResourceUpdated` (`server.go:1721`) is a NO-OP on `2025-11-25` — MUST call `mcpServer.ResourceUpdated` (`server.go:1247`) which works on BOTH eras! **Gotcha #2:** `Server.disconnect` (`server.go:1536`) deletes subscriptions WITHOUT calling `UnsubscribeHandler` on `2025-11-25` — session teardown MUST clean up `subscriptionHub`. **Gotcha #3:** Setting `ResourceListChangedHandler`/`PromptListChangedHandler` on `2026-07-28` upstream clients spawns a background `subscriptions/listen` goroutine (`client.go:342-358`) — keep callbacks `nil` during cold sync! |
| **Prompts** | `prompts/list`, `prompts/get`, `notifications/prompts/list_changed` | **Not implemented.** | **M6A:** Full bridging in `meta` (cold-synced + lazy sync) and `passthrough` (live). Canonical `<server>__<prompt>` namespacing. Paginated `prompts/list`, live `prompts/get` with progress forwarding and `ResourceLink`/`EmbeddedResource` URI rewriting inside returned `PromptMessage`s, plus `list_changed` relay. | `client.go:1185-1208, 1643-1650` (`ListPrompts`, `GetPrompt`, `Prompts` iterator, `PromptListChangedHandler`); `server.go:301-313, 917-981`; `protocol.go:1040-1129, 1602-1671`. Same `2025-11-25` `list_changed` gotcha as Resources (`Server.AddPrompt` trigger notifies both eras). |
| **Completions** | `completion/complete` (`ref/prompt`, `ref/resource`) | **Not implemented.** | **M6A:** Wired via `ServerOptions.CompletionHandler` in both `meta` and `passthrough`. Resolves `ref/prompt` (`<server>__<prompt>`) and `ref/resource` (`mcp-hub://server/<srv>/<rawURITemplate>`), enforces `effectiveView` + `profile` + repo trust, forwards to upstream `ClientSession.Complete`. Returns empty `Values: []string{}` if upstream lacks `Completions` capability. | `server.go:116, 723-752` (`CompletionHandler`, `Server.complete` validates `Ref != nil` & `Argument.Name != ""` and normalizes `nil` Values); `client.go:1389-1394` (`Complete`); `protocol.go:660-752` (`CompleteReference` enforces mutually exclusive `Name` vs `URI`). |
| **Roots** | `roots/list`, `notifications/roots/list_changed` | **Not implemented** (`pool` explicitly disables roots via `Capabilities: &mcp.ClientCapabilities{}`). | **M6B:** 1:1 bridging on `scope = "session"` upstreams (both `2025-11-25` and `2026-07-28` MRTR). Disabled on `scope = "shared"` upstreams to prevent cross-session workspace leakage. Relays `notifications/roots/list_changed` from downstream -> all session upstreams. | `server.go:112, 1631-1636, 1893-1901` (`RootsListChangedHandler`, `ServerSession.ListRoots`); `client.go:642-720` (`AddRoots`, `RemoveRoots`, `RootsV2`). **Gotcha #1:** `mcp.Client` has NO `ListRootsHandler` option — intercept `"roots/list"` via `Client.AddReceivingMiddleware` (`client.go:1049, 1070`, works for both `2025-11-25` RPC and `2026-07-28` MRTR `mrtr.go:333`)! **Gotcha #2:** Deprecated in SEP-2577 -> targeted `//nolint:staticcheck` comments required. **Gotcha #3:** `ServerSession.ListRoots` errors on `2026-07-28` (`server.go:1870`) -> bridged via MRTR. |
| **Sampling** | `sampling/createMessage` (basic + tool-enabled `CreateMessageWithTools`, `tool_use` / `tool_result`, SEP-2322 MRTR) | **Not implemented.** | **M6B:** Policy-governed (`[policy].default_sampling` + `[policy.servers.<name>].sampling`: `allow`/`ask`/`deny`) 1:1 bridging on `scope = "session"` upstreams (both `2025-11-25` and `2026-07-28` MRTR). Blocks deprecated `includeContext = "allServers"` to prevent cross-server prompt exfiltration. Disabled for legacy server-initiated calls on `scope = "shared"`. | `client.go:62-64, 103-122, 722-750` (`CreateMessageWithToolsHandler`); `server.go:1914-1976` (`CreateMessage`, `CreateMessageWithTools`); `protocol.go:760-1038`. **Gotcha #1:** Setting BOTH `CreateMessageHandler` and `CreateMessageWithToolsHandler` **panics** (`client.go:62`) — use `CreateMessageWithToolsHandler` exclusively (marshals single-block results compatibly at `protocol.go:995`). **Gotcha #2:** Deprecated in SEP-2577 -> targeted `//nolint:staticcheck`. |
| **Elicitation** | `elicitation/create` (`form` & `url` modes), `notifications/elicitation/complete`, `CodeURLElicitationRequired` (`-32042`), SEP-2322 MRTR | **Partial:** Hub's own `policy = "ask"` confirmation uses MRTR form elicitation (`internal/guard/policy.go`). Upstream-initiated elicitation, `complete` notifications, and `-32042` error passthrough are **not implemented**. | **M6B:** Full 1:1 upstream elicitation bridging (form & URL modes) on `scope = "session"` upstreams across `2025-11-25` & `2026-07-28` (composing cleanly with hub `Confirmer` via `"v1."` vs `"mrtr1."` `RequestState` prefixes). Anti-spoofing `[mcp-hub: <server>] ` message prefix; strict `http(s)` URL validation for `url` mode; `notifications/elicitation/complete` forwarding; verbatim `-32042` `URLElicitationRequiredError` passthrough on BOTH `session` and `shared` upstreams! | `client.go:130, 177, 289-298, 752-810, 1585-1590` (`ElicitationHandler`, `ElicitationCompleteHandler`); `server.go:1979-2054` (`Elicit`, `NotifyElicitationComplete`); `shared.go:431, 446-514` (`CodeURLElicitationRequired`, `ParseURLElicitationRequiredError`); `mrtr.go:76-342`. |
| **Logging** | `logging/setLevel`, `notifications/message`, SEP-2575 `_meta["io.modelcontextprotocol/logLevel"]` | **Not implemented** (`Capabilities` omits `Logging`). | **M6B:** Advertise `Logging: &mcp.LoggingCapabilities{}`. Validate all 8 RFC-5424 levels in `logging/setLevel` middleware (reject invalid with `-32602`), propagate to `session`-scoped upstreams (existing & newly acquired), propagate `_meta.logLevel` on `2026-07-28`, and relay `notifications/message` via bounded non-blocking queue with `<server>` / `<server>/<logger>` logger namespacing. `shared` upstreams log to daemon `slog` only (no cross-session leak). | `server.go:2067-2084, 2302-2304, 2438-2444` (`Log`, `setLevel`); `client.go:190, 1309-1312, 1571-1576` (`LoggingMessageHandler`, `SetLoggingLevel`); `logging.go:22-90`; `protocol.go:2463` (`MetaKeyLogLevel`). **Gotcha #1:** `ServerSession.setLevel` does NOT validate level strings (`logging.go:72-78` defaults unknown to `debug`) — validate explicitly! **Gotcha #2:** Deprecated in SEP-2577 -> targeted `//nolint:staticcheck`. |
| **Progress** | `notifications/progress`, `_meta.progressToken` | **Implemented** on `tools/call` (`internal/pool/progress.go`, `daemon/passthrough.go:395`). | **M6A:** Extend existing `progressTracker` & `progressSinkForRequest` to also forward progress notifications on `resources/read` and `prompts/get`! | `protocol.go:1058-1059` (`GetPromptParams`), `protocol.go:1690-1691` (`ReadResourceParams`), `server.go:1649` (`NotifyProgress`). |
| **Cancellation** | `notifications/cancelled` | **Implemented** via `go-sdk` `jsonrpc2` + `addShutdownCancelMiddleware`. | **M6A + M6B:** Pass request `ctx` straight through on `resources/read`, `prompts/get`, `completion/complete`, and bidirectional calls so client `notifications/cancelled` automatically cancels upstream calls. | `server.go:2434`, `client.go:1138`, `daemon/server.go:1399-1420`. |
| **Ping / KeepAlive** | `ping` | **Implemented** natively by `go-sdk` (`ServerSession.ping`, `ClientSession.ping` on `<= 2025-11-25`). | No change needed (verified supported). | `server.go:1881, 2425`, `client.go:1129, 1170` (removed on `2026-07-28` per SEP-2575). |

---

## 3. Key Architectural Decisions & Items Needing Hunter Confirmation

### 3.1 Decisions Flagged for Hunter (`needs Hunter`)

1. **`needs Hunter:` Default sampling policy (`[policy].default_sampling`) — `"ask"` vs `"deny"`:**
   - **Recommendation (`"ask"`):** Matches human-in-the-loop MCP sampling spec guidance. Clients with form elicitation get an explicit confirmation prompt (`Approve sampling request from server "foo" (max_tokens=512, tools=0)?`) before spending LLM tokens; clients without form elicitation fail closed with an actionable `[policy.servers.<name>] sampling = "allow"` hint. Per-server `[policy.servers.<name>].sampling` overrides to `"allow"`, `"ask"`, or `"deny"`.
   - **Alternative (`"deny"`):** Strictly opt-in per server (mirrors `default_destructive = "deny"`). Zero surprise prompts on interactive clients, requires explicit config opt-in before any upstream can sample.
   - *Note:* Either default is a 1-line constant in `internal/config/config.go` (`DefaultPolicySampling`).

2. **`needs Hunter:` `scope = "shared"` upstream logging (`notifications/message`) — strict isolation vs opt-in broadcast:**
   - **Recommendation (Strict isolation):** Only `scope = "session"` upstreams forward `notifications/message` to their owning MCP client session; `scope = "shared"` upstreams write upstream `notifications/message` events into the daemon's own `slog` logger (`hubd.log`) so Session A's tool-call debug logs can never leak into Session B's session.
   - **Alternative (Broadcast to opted-in sessions):** Forward `shared` upstream logs to all connected sessions that called `logging/setLevel` and have that server in their `effectiveView` + `profile`. More convenient for single-user multi-IDE setups using shared HTTP servers, at the cost of potential cross-session log leakage when two sessions share an upstream.

3. **`needs Hunter:` Keep M6A & M6B MCP-native (deferring REST `/v1/resources` + `/v1/prompts` + CLI + TS/Py SDK wrappers):**
   - **Recommendation:** Yes — keep PR #7 (M6A) and PR #8 (M6B) focused 100% on full MCP protocol parity (UDS `/v1/mcp` + Loopback HTTP `/mcp` + `catalog.json`/`hub sync`), keeping PRs crisp and cleanly reviewable, and optionally add REST/CLI/SDK resource/prompt wrappers in a small follow-up PR if desired.

### 3.2 Resolved Technical Decisions (`architect decided:`)

- **`architect decided:` Lossless, RFC 3986 + RFC 6570 + WHATWG/Pydantic-safe Resource URI scheme: `mcp-hub://server/<server>/<rawURI>`**
  - *Why:*
    1. Scheme `mcp-hub` avoids colliding with any upstream `hub://` scheme.
    2. Fixed lowercase non-empty host `server` satisfies `net/url.Parse`, WHATWG `new URL()`, AND Python `pydantic.AnyUrl` (which rejects empty hosts like `hub:///` and lowercases hostnames).
    3. `<server>` lives in the case-sensitive first path segment and is validated with `config.ValidateServerName` (`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`, no `__`, `/`, `%`, `?`, `#`, `{`, `}`), so uppercase server names (e.g., `GitHub`) survive intact and path-traversal attempts (`mcp-hub://server/../global/...` or `mcp-hub://server/untrusted/../global/...`) NEVER escape `<server>` (decoder NEVER runs `path.Clean`).
    4. Appending `<rawURI>` or `<rawURITemplate>` verbatim without percent-encoding preserves every RFC 6570 template expression (`{id}`, `{+path}`, `{?q,page}`, `{#frag}`) verbatim — verified against `uritemplate/v3/parse.go:38-49` that every character in `mcp-hub://server/<server>/` is in RFC 6570 `rangeLiterals`. When any MCP client expands the template and sends `resources/read`, stripping `"mcp-hub://server/"` and cutting at the first `'/'` recovers the exact byte-for-byte `(server, rawURI)`!
    5. Recursive/spoofed upstream URIs (an evil server `evil` advertising raw URI `mcp-hub://server/good/secret`) encode to `mcp-hub://server/evil/mcp-hub://server/good/secret`, which ALWAYS decodes to `server = "evil"`, never hijacking `good`.

- **`architect decided:` Prompt namespacing: `<server>__<prompt>`**
  - Mirrors `<server>__<tool>` identically (`config.ValidateServerName` forbids `"__"`), so `strings.Cut(name, "__")` is 100% unambiguous and reversible for `prompts/list`, `prompts/get`, and `completion/complete` (`ref/prompt`).

- **`architect decided:` Dynamic `Server.AddReceivingMiddleware` dispatch for `resources/*` and `prompts/*` (paired with native `ServerOptions.{CompletionHandler, SubscribeHandler, UnsubscribeHandler, RootsListChangedHandler}`)**
  - Avoids static `AddResource`/`AddResourceTemplate`/`AddPrompt` limitations: preserves zero eager spawns in `meta` mode, enforces real-time `effectiveView` / `hub untrust` / `POST /v1/reload` revocation on every request, supports dynamic/unlisted `ResourceLink` URIs in `resources/read`, avoids `go-sdk` registration panics on unusual upstream URIs/templates, and cleanly supports paginated multi-server aggregation.
  - Note middleware registration order (`shared.go:130-134` wraps right-to-left, so later-added middleware runs outermost): install `protocolBridgeMiddleware` BEFORE `addShutdownCancelMiddleware` so daemon shutdown cancels `callCtx` outermost, before entering any bridge handler.

- **`architect decided:` Extend `catalog.ServerEntry` in-place (`CurrentVersion = 1`) with `omitempty` fields**
  - Keeps existing `catalog.json` files 100% forward-compatible (`catalog.Load` will not error on upgrade). A `CapabilitiesKnown bool` flag lets `meta`-mode `resources/list`, `resources/templates/list`, and `prompts/list` lazily cold-sync legacy entries once and then serve from cache with zero idle processes.

- **`architect decided:` `scope = "shared"` upstreams NEVER advertise `RootsV2`, `Sampling`, or legacy `Elicitation`**
  - On `<= 2025-11-25`, a `shared` upstream has no per-request caller correlation for server-initiated JSON-RPC requests; even "single active caller" heuristics are vulnerable to delayed-callback races after a caller cancels/returns. Enforcing 1:1 bridging strictly on `scope = "session"` upstreams guarantees zero cross-session context leaks. (Direct response errors like `-32042` `URLElicitationRequiredError` ARE 100% caller-attributed and pass through on both `shared` and `session`.)

- **`architect decided:` Full 2x2 protocol-era bridging (`2025-11-25` & `2026-07-28` downstream x `2025-11-25` & `2026-07-28` upstream) via `mrtrBroker` + `mrtr1.` HMAC tokens**
  - `2025-11-25` downstream + `2025-11-25` upstream: direct 1:1 `ServerSession.{Elicit, CreateMessageWithTools, ListRoots}` using the active downstream `callCtx` (preserving Streamable HTTP `idContextKey{}` so requests stream on the in-flight `POST /mcp` SSE stream!).
  - `2025-11-25` downstream + `2026-07-28` upstream: handled automatically by `go-sdk` `clientMultiRoundTripMiddleware` invoking our upstream handlers.
  - `2026-07-28` downstream + `2026-07-28` upstream: disable upstream `clientMultiRoundTripMiddleware` (`MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true}`), pass through `InputRequests` with HMAC-signed `mrtr1.` `RequestState` (distinct from `d.confirmer`'s `v1.` prefix so two-stage policy-confirm + upstream-elicit composes cleanly!).
  - `2026-07-28` downstream + `2025-11-25` upstream: bounded per-session `mrtrBroker` suspends the upstream callback, returns MRTR `InputRequests` + `mrtr1.` token to downstream, and resumes the upstream callback on downstream retry (capped at 64 pending/session, 5m TTL, canceled on session teardown).

- **`architect decided:` `staticcheck` `SA1019` discipline in M6B**
  - Never disable `staticcheck` in `.golangci.yml`. Annotate only the specific SEP-2577 compatibility wrappers/calls (`Roots`, `Sampling`, `Logging`) with `//nolint:staticcheck // SA1019: bridging MCP <feature> during SEP-2577 deprecation window for full protocol parity` (satisfying `nolintlint` `require-specific` + `require-explanation`).

---

## 4. PR #7 (M6A) — Content Primitives Implementation Plan

**Branch:** `feat/mcp-resources-prompts-completions` (off `main` `69f1c59`)
**Scope:** Resources, Resource Templates, Resource Subscriptions (`2025-11-25` + `2026-07-28`), `ResourceLink`/`EmbeddedResource` URI Rewriting, Prompts, Completions, Progress on `resources/read` & `prompts/get`, and Cold-Sync Catalog Indexing.

### M6A Exported Interfaces & Signatures

#### `internal/pool` (WP-M6A-1)
```go
// UpstreamEventCallbacks receives non-blocking notifications from live upstreams.
// sessionID is "" for ScopeShared upstreams and the owning sessionID for ScopeSession upstreams.
type UpstreamEventCallbacks struct {
    OnResourceUpdated     func(poolKey, sessionID, rawURI string)
    OnResourceListChanged func(poolKey, sessionID string)
    OnPromptListChanged   func(poolKey, sessionID string)
    OnToolListChanged     func(poolKey, sessionID string)
}

// Added to pool.Options:
//   Events *UpstreamEventCallbacks // optional; leave nil during cold sync to avoid background subscriptions/listen

// Added to *pool.Upstream:
func (u *Upstream) ServerCapabilities() *mcp.ServerCapabilities
func (u *Upstream) Resources() []*mcp.Resource
func (u *Upstream) ResourceTemplates() []*mcp.ResourceTemplate
func (u *Upstream) Prompts() []*mcp.Prompt
func (u *Upstream) RefreshResources(ctx context.Context) ([]*mcp.Resource, error)
func (u *Upstream) RefreshResourceTemplates(ctx context.Context) ([]*mcp.ResourceTemplate, error)
func (u *Upstream) RefreshPrompts(ctx context.Context) ([]*mcp.Prompt, error)
func (u *Upstream) ReadResource(ctx context.Context, uri string, sink ProgressSink) (*mcp.ReadResourceResult, error)
func (u *Upstream) GetPrompt(ctx context.Context, name string, args map[string]string, sink ProgressSink) (*mcp.GetPromptResult, error)
func (u *Upstream) Complete(ctx context.Context, params *mcp.CompleteParams) (*mcp.CompleteResult, error)
func (u *Upstream) Subscribe(ctx context.Context, uri string) error
func (u *Upstream) Unsubscribe(ctx context.Context, uri string) error
```
*Notes:*
- `ReadResource`, `GetPrompt`, and `Complete` acquire a semaphore slot from `u.sem` (same bounded concurrency helper as `CallToolWithProgress`); `Subscribe` and `Unsubscribe` do NOT block on `u.sem`.
- `introspectUpstream` lists tools/resources/templates/prompts based on `initRes.Capabilities`, tolerating `jsonrpc.CodeMethodNotFound` / `-31001` on `ListResources`, `ListResourceTemplates`, and `ListPrompts` as empty slices with debug logging.
- `ClientOptions.{ResourceUpdatedHandler, ResourceListChangedHandler, PromptListChangedHandler, ToolListChangedHandler}` are ONLY populated when the corresponding callback in `opts.Events` is non-nil, and dispatch via bounded non-blocking goroutine/channel delivery so `jsonrpc2`'s sequential notification loop never stalls.

#### `internal/catalog` (WP-M6A-2 & WP-M6A-3)
```go
// internal/catalog/uri.go
const ResourceURIPrefix = "mcp-hub://server/"

var (
    ErrInvalidResourceURI = errors.New("invalid hub resource URI")
    ErrInvalidPromptID    = errors.New("invalid prompt id")
)

func EncodeResourceURI(serverName, rawURI string) (string, error)
func DecodeResourceURI(hubURI string) (serverName, rawURI string, err error)
func CanonicalPromptID(serverName, promptName string) string
func ResolvePromptID(id string) (serverName, promptName string, err error)
func RewriteContentResourceURIs(serverName string, blocks []mcp.Content) []mcp.Content
func RewritePromptMessageResourceURIs(serverName string, msgs []*mcp.PromptMessage) []*mcp.PromptMessage
func RewriteReadResourceResultURIs(serverName, fallbackHubURI string, res *mcp.ReadResourceResult) *mcp.ReadResourceResult

// internal/catalog/types.go additions (CurrentVersion remains 1):
type ServerCapabilitiesSummary struct {
    Tools              bool `json:"tools,omitempty"`
    Resources          bool `json:"resources,omitempty"`
    ResourcesSubscribe bool `json:"resources_subscribe,omitempty"`
    Prompts            bool `json:"prompts,omitempty"`
    Completions        bool `json:"completions,omitempty"`
    Logging            bool `json:"logging,omitempty"`
}

// Added to ServerEntry:
//   Capabilities      ServerCapabilitiesSummary `json:"capabilities,omitempty"`
//   CapabilitiesKnown bool                      `json:"capabilities_known,omitempty"`
//   Resources         []*mcp.Resource           `json:"resources,omitempty"`
//   ResourceTemplates []*mcp.ResourceTemplate   `json:"resource_templates,omitempty"`
//   Prompts           []*mcp.Prompt             `json:"prompts,omitempty"`

// Added to ServerSyncReport:
//   ResourceCount         int `json:"resource_count,omitempty"`
//   ResourceTemplateCount int `json:"resource_template_count,omitempty"`
//   PromptCount           int `json:"prompt_count,omitempty"`

// internal/catalog/hash.go:
// Keep BuildServerEntry signature backward-compatible; add:
type ServerSnapshot struct {
    Capabilities      ServerCapabilitiesSummary
    Tools             []*mcp.Tool
    Resources         []*mcp.Resource
    ResourceTemplates []*mcp.ResourceTemplate
    Prompts           []*mcp.Prompt
}
func BuildServerEntryFromSnapshot(name string, srv config.ServerConfig, snap ServerSnapshot, syncedAt time.Time) ServerEntry
func SummarizeCapabilities(caps *mcp.ServerCapabilities) ServerCapabilitiesSummary
```
*Notes:*
- `EncodeResourceURI` validates `config.ValidateServerName(serverName)` and `rawURI != ""` with no ASCII control chars (`\r`, `\n`, `\x00`).
- `DecodeResourceURI` requires exact `"mcp-hub://server/"` prefix, splits on first `'/'`, validates `config.ValidateServerName(serverName)` (rejecting `..`, `.`, `%`, empty), requires non-empty `rawURI` with no control chars, and NEVER runs `path.Clean`.
- `RewriteContentResourceURIs` clones only modified `*mcp.ResourceLink` / `*mcp.EmbeddedResource` entries (deep-copying `ResourceContents`) without mutating upstream structs.

### M6A Wave-Structured Work Packages

#### Wave 1 (2 parallel builders — strictly disjoint packages)

- **WP-M6A-1 — `internal/pool` Content Primitives & Event Callbacks**
  - **Owned files:**
    - `internal/pool/primitives.go` *(new)*
    - `internal/pool/primitives_test.go` *(new)*
    - `internal/pool/pool.go`
    - `internal/pool/upstream.go`
    - `internal/pool/http.go`
    - `internal/pool/mockserver_test.go`
  - **Deliverables:**
    - Implement `UpstreamEventCallbacks`, `introspectUpstream`, cached `Resources`/`ResourceTemplates`/`Prompts`/`ServerCapabilities`, `Refresh*`, `ReadResource` (with `ProgressSink`), `GetPrompt` (with `ProgressSink`), `Complete`, `Subscribe`, `Unsubscribe`.
    - Refactor semaphore acquire/release into an internal helper shared by `CallToolWithProgress`, `ReadResource`, `GetPrompt`, and `Complete`.
    - Extend `mockserver_test.go` with a `"full"` mock mode supporting resources, templates, subscriptions (triggerable via a tool call), prompts, completions, and `list_changed` notifications.
  - **Tests (positive + negative):**
    - Positive: stdio & HTTP upstreams introspect tools/resources/templates/prompts, paginate across multiple pages, read resources & get prompts with progress notifications, run completions, subscribe/receive updates/unsubscribe on both `2025-11-25` and `2026-07-28`, receive `list_changed` callbacks.
    - Negative: server without resources/prompts/templates returns empty slices without error; server returning `-32601` for `resources/templates/list` still connects cleanly; calls on closed upstream return `ErrUpstreamClosed`; context cancel aborts in-flight `ReadResource`/`GetPrompt`/`Complete`; `Events == nil` opens zero background listen streams; HTTP 404 session reset properly marks upstream unhealthy on `ReadResource`/`GetPrompt`.
  - **Acceptance:** `go test -race -count=1 -cover ./internal/pool/...` (`>= 85%`) and `golangci-lint run ./internal/pool/...`.

- **WP-M6A-2 — `internal/catalog` URI/Prompt Namespacing & Extended Catalog Storage**
  - **Owned files:**
    - `internal/catalog/uri.go` *(new)*
    - `internal/catalog/uri_test.go` *(new)*
    - `internal/catalog/types.go`
    - `internal/catalog/store.go`
    - `internal/catalog/store_test.go`
  - **Deliverables:**
    - Implement `EncodeResourceURI`, `DecodeResourceURI`, `CanonicalPromptID`, `ResolvePromptID`, `RewriteContentResourceURIs`, `RewritePromptMessageResourceURIs`, `RewriteReadResourceResultURIs`.
    - Extend `ServerEntry` and `ServerSyncReport` with `Capabilities`, `CapabilitiesKnown`, `Resources`, `ResourceTemplates`, `Prompts` (and deep-cloning helpers + deterministic sorting in `normalizeForSave`).
  - **Tests (positive + negative):**
    - Positive: round-trip for `file:///README.md`, `https://host/p?a=1&b=2#frag`, `urn:isbn:123`, uppercase server name `GitHub`, RFC 6570 templates (`{id}`, `{+path}`, `{?q,page}`, `{#frag}`) parsed & expanded with `uritemplate/v3` then decoded losslessly, `ResourceLink` + `EmbeddedResource` rewriting without mutating input slices, catalog Save/Load round-trip preserving all resource/template/prompt metadata and backward-compatible loading of legacy `catalog.json` lacking the new fields.
    - Negative: spoofing/traversal (`mcp-hub://server/../global/x`, `mcp-hub://server/a/b` with invalid server name `a__b` or `.` or `..`), wrong scheme (`hub://`, `MCP-HUB://`, `file:///etc/passwd`), missing raw URI (`mcp-hub://server/fs/`), control characters (`\r`, `\n`, `\x00`), recursive upstream URI (`evil` returning `mcp-hub://server/good/secret` always routes to `evil`), malformed prompt IDs (no `__`, empty server, empty prompt, whitespace).
  - **Acceptance:** `go test -race -count=1 -cover ./internal/catalog/...` (`>= 85%`) and `golangci-lint run ./internal/catalog/...`.

#### Wave 2 (2 parallel builders — strictly disjoint packages, after Wave 1 merges)

- **WP-M6A-3 — Cold Sync Extension (`internal/catalog` sync + `cmd/hub/sync.go`)**
  - **Owned files:**
    - `internal/catalog/hash.go`
    - `internal/catalog/sync.go`
    - `internal/catalog/sync_test.go`
    - `cmd/hub/sync.go`
    - `cmd/hub/sync_test.go`
  - **Deliverables:**
    - Add `ServerSnapshot`, `SummarizeCapabilities`, `BuildServerEntryFromSnapshot` in `hash.go` (keep `BuildServerEntry` working for existing callers).
    - Update `SyncServer` / `introspectServerTools` -> `introspectServerSnapshot` to capture tools, resources, resource templates, prompts, and capabilities in one short-lived connection (zero idle processes!), populate `ServerSyncReport.{ResourceCount, ResourceTemplateCount, PromptCount}`.
    - Ensure `cmd/hub/sync.go` JSON output includes the new `omitempty` counts and table output stays crisp/backward-compatible.
  - **Tests (positive + negative):**
    - Positive: `SyncServer` / `SyncAll` persists resources, templates, prompts, and `CapabilitiesKnown: true` into `catalog.json` and tears down all upstream processes; repo-local sync keeps repo resources/prompts out of global `catalog.json`.
    - Negative: auth-required or failed sync records zero resources/prompts and preserves error redaction; server advertising no resources/prompts sets `CapabilitiesKnown: true` with empty lists.
  - **Acceptance:** `go test -race -count=1 -cover ./internal/catalog/... ./cmd/hub/...` and `golangci-lint run ./internal/catalog/... ./cmd/hub/...`.

- **WP-M6A-4 — `internal/daemon` Unified MCP Protocol Bridge & Subscription Hub**
  - **Owned files:**
    - `internal/daemon/mcp_bridge.go` *(new)*
    - `internal/daemon/subscriptions.go` *(new)*
    - `internal/daemon/mcp_bridge_test.go` *(new)*
    - `internal/daemon/server.go`
    - `internal/daemon/meta.go`
    - `internal/daemon/passthrough.go`
    - `internal/daemon/http_mcp.go`
    - `internal/daemon/reload.go`
    - `internal/daemon/sync.go`
  - **Deliverables:**
    - `subscriptions.go`: `subscriptionHub` managing:
      - Active downstream MCP sessions (`sessionID -> *mcpSessionHandle` holding `*mcp.Server`, `mode`, `profile`, `cwd`, subscribed `(poolKey, rawURI)` entries, and `passthrough` handles).
      - Ref-counted upstream resource subscriptions keyed by `(poolKey, rawURI)`: calls upstream `Subscribe` only on 0->1 transition, upstream `Unsubscribe` on 1->0 transition or session teardown, fans out `OnResourceUpdated` via `mcpServer.ResourceUpdated` (re-checking `effectiveView` + `profile` + repo trust before sending!).
      - `OnResourceListChanged` / `OnPromptListChanged`: refreshes upstream cached lists (and updates `meta` in-memory catalog if appropriate) and triggers debounced `list_changed` notifications on eligible downstream sessions (using internal `AddResource`/`AddPrompt` trigger so BOTH `2025-11-25` and `2026-07-28` receive notifications, NEVER touching `Tools`!).
      - Eviction hooks in `reload.go` & `discardUntrustedUpstream` so revoked/untrusted/removed servers immediately drop subscriptions and stop forwarding updates.
    - `mcp_bridge.go`:
      - Unified `attachProtocolBridge` wired into BOTH `buildMetaMCPServer` and `buildPassthroughMCPServer` (and `Capabilities` updated in `buildProbeMCPServer`).
      - `Server.AddReceivingMiddleware` handling:
        - `resources/list`: aggregates namespaced `mcp-hub://server/<srv>/<rawURI>` resources sorted by URI with opaque base64 cursor pagination (`-32602` on invalid cursor). In `meta` mode, reads live acquired upstreams + cold catalog (lazily syncing unindexed or `!CapabilitiesKnown` servers via singleflight without leaving idle processes); in `passthrough` mode, reads session's live handles filtered by current `effectiveView` + `profile`.
        - `resources/templates/list`: same for `ResourceTemplate`s (sorted by `URITemplate`).
        - `resources/read`: decodes hub URI, enforces `effectiveView` + `profile` + repo trust (`untrusted` -> `-32602` / error without connecting!), forwards `ReadResource` with `progressSinkForRequest`, rewrites returned `ResourceContents.URI`.
        - `prompts/list`: aggregates `<server>__<prompt>` prompts sorted by `Name` with opaque cursor pagination.
        - `prompts/get`: decodes `<server>__<prompt>`, enforces `effectiveView` + `profile` + repo trust, forwards `GetPrompt` with `progressSinkForRequest`, rewrites `ResourceLink`/`EmbeddedResource` URIs in `PromptMessage`s.
      - `ServerOptions.CompletionHandler`: routes `ref/prompt` and `ref/resource` after trust/profile checks; returns empty `Values: []string{}` when target server doesn't advertise `Completions`.
      - `ServerOptions.SubscribeHandler` / `UnsubscribeHandler`: decodes hub URI, verifies server is active/trusted/supports subscriptions, updates `subscriptionHub`.
    - Wire `catalog.RewriteContentResourceURIs` into `meta.go` (tool call + `/v1/tools/call`) and `passthrough.go` (tool call) before `guard.GuardResult`.
    - Register `pool.Options.Events` callbacks in `Daemon.New` (`server.go`).
  - **Tests (positive + negative):**
    - Both `meta` and `passthrough` modes; both UDS and Loopback HTTP `/mcp`; both `2025-11-25` and `2026-07-28`.
    - Pagination (multi-page + invalid cursor `-32602`), URI collision between 2 servers both exposing `file:///README.md`, RFC 6570 template expansion -> `resources/read`, `ResourceLink` from tool call -> `resources/read`, `prompts/get` with args & embedded resources, `completion/complete` for prompt & resource template, shared-upstream subscription ref-counting (2 sessions subscribe -> 1 upstream subscribe; 1 disconnects -> other still receives updates; 2nd disconnects -> upstream unsubscribes), `notifications/resources/list_changed` & `notifications/prompts/list_changed` while `meta` mode `Tools.ListChanged` remains `false` and tool list stays 4 static tools.
    - Negative: untrusted repo server excluded from `resources/list`, `resources/templates/list`, `prompts/list` and rejected on `resources/read`, `prompts/get`, `resources/subscribe`, `completion/complete`; cross-profile server rejected; cross-repo isolation (Repo A updates never reach Repo B); mid-session `hub untrust` + reload immediately blocks reads & drops subscriptions; spoofed/traversal URIs rejected; subscribing to server without `Resources.Subscribe` returns clear error; zero idle processes remain after `meta`-mode `resources/list` and `prompts/list`.
  - **Acceptance:** `go test -race -count=1 -cover ./internal/daemon/...` (`>= 85%`) and `golangci-lint run ./internal/daemon/...`.

#### Wave 3 (1 builder — E2E verification & docs, after Wave 2 merges)

- **WP-M6A-5 — Real-Binary E2E Suite & Documentation**
  - **Owned files:**
    - `cmd/hub/e2e_test.go`
    - `README.md`
  - **Deliverables:**
    - Add real-binary E2E tests exercising the compiled `bin/hub` over BOTH `hub stdio` (UDS) AND loopback Streamable HTTP (`/mcp`) in BOTH `meta` and `passthrough` modes across `2025-11-25` and `2026-07-28`:
      - Resources + Templates + `resources/read` + URI collision isolation + `ResourceLink` tool->read flow
      - Subscriptions (`resources/subscribe` on `2025-11-25`, `subscriptions/listen` / `cs.Subscribe` on `2026-07-28`) + disconnect cleanup
      - Prompts (`prompts/list`, `prompts/get`) + Completions (`ref/prompt`, `ref/resource`)
      - Untrusted repo rejection + profile filtering + zero idle processes in `meta` mode after `resources/list`/`prompts/list`
    - Update `README.md` with M6A capability documentation and URI/prompt namespacing reference.
  - **Acceptance:** `make fmt && make lint && make test && make build && make smoke && make test-sdk`.

---

## 5. PR #8 (M6B) — Bidirectional & Operational Primitives Implementation Plan

**Branch:** `feat/mcp-roots-sampling-elicitation-logging` (branched off merged PR #7)
**Scope:** Roots (`roots/list`, `notifications/roots/list_changed`), Sampling (`sampling/createMessage` basic + tools, policy guard, `includeContext: "allServers"` defense), Upstream Elicitation (`form` & `url` modes, `notifications/elicitation/complete`, `-32042` `URLElicitationRequiredError`, two-stage MRTR composition), and Logging (`logging/setLevel`, `notifications/message`, SEP-2575 `_meta.logLevel`).

### M6B Exported Interfaces & Signatures

#### `internal/config` (WP-M6B-1)
```go
const (
    // DefaultPolicySampling is the default policy action for upstream sampling/createMessage requests.
    // (Set to PolicyAsk or PolicyDeny per Hunter's decision in Section 3.1.)
    DefaultPolicySampling = PolicyAsk // confirm with Hunter: "ask" vs "deny"
)

// Added to PolicyConfig:
//   DefaultSampling string `toml:"default_sampling,omitempty"`

// Added to ServerPolicy:
//   Sampling string `toml:"sampling,omitempty"`

// EffectiveSamplingAction resolves [policy.servers.<name>].sampling > [policy].default_sampling > DefaultPolicySampling.
func (p PolicyConfig) EffectiveSamplingAction(serverName string) string
```

#### `internal/guard` (WP-M6B-2)
```go
// SamplingDecision describes the policy evaluation outcome for an upstream sampling/createMessage request.
type SamplingDecision struct {
    Allowed bool
    Action  Action // ActionAllow, ActionAsk, or ActionDeny
    Reason  string
}

// EvaluateSampling checks hard security invariants (blocking deprecated includeContext="allServers")
// and resolves the sampling policy action for serverName.
func EvaluateSampling(serverName string, action Action, params *mcp.CreateMessageWithToolsParams) SamplingDecision

// BuildSamplingConfirmElicitParams constructs the MCP form-elicitation confirmation prompt
// shown to the user when a server's sampling policy is ActionAsk.
func BuildSamplingConfirmElicitParams(serverName string, params *mcp.CreateMessageWithToolsParams) *mcp.ElicitParams

// ValidateElicitationURL enforces that an upstream URL-mode elicitation targets an http(s) URL
// (rejecting javascript:, file:, data:, empty, or malformed URLs).
func ValidateElicitationURL(rawURL string) error
```

#### `internal/pool` (WP-M6B-3)
```go
// SessionBridge binds a single downstream client session to its ScopeSession upstreams.
// Pool NEVER attaches a SessionBridge to ScopeShared upstreams.
type SessionBridge struct {
    // CapabilitiesForServer returns the ClientCapabilities to advertise to the named upstream
    // (filtering RootsV2, Sampling, Elicitation per downstream capabilities & policy).
    CapabilitiesForServer func(serverName string) *mcp.ClientCapabilities
    // DisableClientMRTR disables go-sdk's clientMultiRoundTripMiddleware so 2026-07-28 MRTR
    // InputRequests are returned directly to the caller for passthrough.
    DisableClientMRTR bool

    // Server-initiated handlers (invoked ONLY on ScopeSession upstreams):
    ListRoots             func(ctx context.Context, serverName string) (*mcp.ListRootsResult, error)
    CreateMessage         func(ctx context.Context, serverName string, params *mcp.CreateMessageWithToolsParams) (*mcp.CreateMessageWithToolsResult, error)
    Elicit                func(ctx context.Context, serverName string, params *mcp.ElicitParams) (*mcp.ElicitResult, error)
    OnElicitationComplete func(serverName string, params *mcp.ElicitationCompleteParams)
    OnLoggingMessage      func(serverName string, params *mcp.LoggingMessageParams)
}

// CallOptions carries optional per-call MCP metadata (progress, MRTR continuation, SEP-2575 log level).
type CallOptions struct {
    Progress       ProgressSink
    InputResponses mcp.InputResponseMap
    RequestState   string
    LogLevel       mcp.LoggingLevel // SEP-2575 _meta["io.modelcontextprotocol/logLevel"]
}

// Added to *pool.Pool:
func (p *Pool) SetSessionBridge(sessionID string, bridge *SessionBridge)
func (p *Pool) SessionUpstreams(sessionID string) []*Upstream

// Added to *pool.Upstream:
func (u *Upstream) ProtocolVersion() string
func (u *Upstream) SyncRoots(roots []*mcp.Root)
func (u *Upstream) SetLoggingLevel(ctx context.Context, level mcp.LoggingLevel) error
func (u *Upstream) CallToolWithOptions(ctx context.Context, toolName string, rawArgs json.RawMessage, opts CallOptions) (*mcp.CallToolResult, error)
func (u *Upstream) ReadResourceWithOptions(ctx context.Context, uri string, opts CallOptions) (*mcp.ReadResourceResult, error)
func (u *Upstream) GetPromptWithOptions(ctx context.Context, name string, args map[string]string, opts CallOptions) (*mcp.GetPromptResult, error)
```
*Notes:*
- `SessionBridge.OnLoggingMessage` is dispatched through a per-upstream bounded non-blocking queue (size 64, matching `progressTracker`) so chatty upstream logs never block `jsonrpc2`.
- `SyncRoots` computes the diff against the upstream `mcp.Client`'s last-pushed root URI set and calls `client.AddRoots` / `client.RemoveRoots` so `notifications/roots/list_changed` fires upstream accurately.
- `newMCPClient` attaches `Client.AddReceivingMiddleware` on `"roots/list"` when `bridge != nil && bridge.ListRoots != nil`, calling `bridge.ListRoots(ctx, serverName)` dynamically for both `2025-11-25` RPCs and `2026-07-28` MRTR.
- Existing `CallTool`, `CallToolWithProgress`, `ReadResource`, `GetPrompt` delegate cleanly to `*WithOptions`.

### M6B Wave-Structured Work Packages

#### Wave 1 (3 parallel builders — strictly disjoint packages)

- **WP-M6B-1 — `internal/config` Sampling Policy Schema & Validation**
  - **Owned files:**
    - `internal/config/config.go`
    - `internal/config/config_test.go`
  - **Deliverables:**
    - Add `DefaultSampling` to `PolicyConfig`, `Sampling` to `ServerPolicy`, `DefaultPolicySampling`, `EffectiveSamplingAction`, validation (`allow`/`ask`/`deny`), `Clone`, `Normalized`.
    - Confirm existing repo-config guard continues rejecting `[policy]` in `.mcp-hub.toml` (add explicit test proving repo config cannot set `sampling = "allow"`).
  - **Tests (positive + negative):**
    - Precedence: `[policy.servers.<name>].sampling` > `[policy].default_sampling` > `DefaultPolicySampling`; valid/invalid actions rejected with `ErrInvalidPolicy`; TOML round-trip; repo `.mcp-hub.toml` policy rejection.
  - **Acceptance:** `go test -race -count=1 -cover ./internal/config/...` (`>= 85%`) and `golangci-lint run ./internal/config/...`.

- **WP-M6B-2 — `internal/guard` Sampling Policy Guard & Elicitation URL Validator**
  - **Owned files:**
    - `internal/guard/sampling.go` *(new)*
    - `internal/guard/sampling_test.go` *(new)*
  - **Deliverables:**
    - Implement `EvaluateSampling` (always denies `includeContext == "allServers"` with clear reason; evaluates `ActionAllow`, `ActionAsk`, `ActionDeny`; rejects unrecognized actions fail-closed).
    - Implement `BuildSamplingConfirmElicitParams` (bounded message preview, server name, maxTokens, tool count, model hints, boolean `confirm` schema).
    - Implement `ValidateElicitationURL` (requires `http` or `https` scheme with non-empty host; rejects `javascript:`, `file:`, `data:`, opaque/schemeless URLs, control chars).
  - **Tests (positive + negative):**
    - Positive: `allow`/`ask`/`deny` decisions, `"none"` and `"thisServer"` allowed, `https://` and `http://` elicitation URLs valid, sampling confirmation prompt formatting & truncation on oversized messages.
    - Negative: `includeContext: "allServers"` ALWAYS denied even under `ActionAllow`; unknown action fails closed; `javascript:alert(1)`, `file:///etc/passwd`, `data:text/html,...`, empty/relative URLs rejected.
  - **Acceptance:** `go test -race -count=1 -cover ./internal/guard/...` (`>= 85%`) and `golangci-lint run ./internal/guard/...`.

- **WP-M6B-3 — `internal/pool` SessionBridge, Dynamic Roots Middleware, Sampling/Elicitation/Logging Hooks**
  - **Owned files:**
    - `internal/pool/bridge.go` *(new)*
    - `internal/pool/bridge_test.go` *(new)*
    - `internal/pool/pool.go`
    - `internal/pool/upstream.go`
    - `internal/pool/http.go`
    - `internal/pool/primitives.go`
    - `internal/pool/mockserver_test.go`
  - **Deliverables:**
    - Implement `SessionBridge`, `CallOptions`, `SetSessionBridge` (auto-deleted in `ReleaseSession`), `SessionUpstreams`, non-blocking `logQueue`, `SyncRoots`, `SetLoggingLevel`, `ProtocolVersion`, and `*WithOptions` methods.
    - Wire `SessionBridge` ONLY for `ScopeSession` upstreams in `acquireSession`; `acquireShared` strictly passes `nil` bridge and routes shared upstream `notifications/message` to `opts.logger` (never cross-session!).
    - Extend `mockserver_test.go` with upstream triggers for `roots/list`, `sampling/createMessage` (basic & with tools), `elicitation/create` (form & URL), `notifications/elicitation/complete`, `-32042` `URLElicitationRequiredError`, and `notifications/message` + `logging/setLevel`.
  - **Tests (positive + negative):**
    - Positive: `ScopeSession` upstream receives client capabilities, calls `roots/list` (live via middleware), receives `notifications/roots/list_changed` on `SyncRoots`, invokes `CreateMessageWithTools`, invokes `Elicit` (form & URL), sends `notifications/elicitation/complete`, respects `SetLoggingLevel` & streams `notifications/message` non-blockingly, passes `InputResponses`/`RequestState`/`MetaKeyLogLevel` in `*WithOptions`.
    - Negative: `ScopeShared` upstream NEVER advertises `RootsV2`/`Sampling`/`Elicitation` even when `SetSessionBridge` is set on the calling session; slow logging consumer drops excess messages without blocking `CallTool`; `ReleaseSession` cleans up bridge entry; `DisableClientMRTR: true` returns raw `NeedsInput()` result without auto-retrying.
  - **Acceptance:** `go test -race -count=1 -cover ./internal/pool/...` (`>= 85%`) and `golangci-lint run ./internal/pool/...`.

#### Wave 2 (1 cohesive builder — `internal/daemon` bidirectional & operational bridging, after Wave 1 merges)

- **WP-M6B-4 — `internal/daemon` Session Bridge, MRTR Broker, Logging & `-32042` Passthrough**
  - **Owned files:**
    - `internal/daemon/session_bridge.go` *(new)*
    - `internal/daemon/mrtr_bridge.go` *(new)*
    - `internal/daemon/session_bridge_test.go` *(new)*
    - `internal/daemon/server.go`
    - `internal/daemon/meta.go`
    - `internal/daemon/passthrough.go`
    - `internal/daemon/http_mcp.go`
    - `internal/daemon/mcp_bridge.go`
  - **Deliverables:**
    - `session_bridge.go`:
      - Per-session `downstreamBridge` bound on `initialize` / first `2026-07-28` request (and peeked from `initialize` JSON body on Loopback HTTP `/mcp` passthrough before `acquireSessionUpstreams`!).
      - Tracks active downstream `callCtx` per in-flight call so `2025-11-25` server->client calls (`Elicit`, `CreateMessageWithTools`, `ListRoots`, `Log`) carry `idContextKey{}` onto the active Streamable HTTP `POST /mcp` SSE stream (and `logLevelContextKey{}` on `2026-07-28`), falling back to `sessionCtx` when multiple calls overlap or out-of-band.
      - **Roots:** `ServerOptions.RootsListChangedHandler` fetches downstream roots and calls `upstream.SyncRoots` on all session upstreams; upstream `roots/list` calls `downstreamSession.ListRoots` (on `<= 2025-11-25`) or `mrtrBroker` (on `2026-07-28`).
      - **Sampling:** Evaluates `guard.EvaluateSampling` using live `d.configSnapshot().Policy.EffectiveSamplingAction(serverName)` (block `includeContext: "allServers"`; on `ActionAsk`, prompt user via `downstreamSession.Elicit` with `guard.BuildSamplingConfirmElicitParams`, failing closed if unsupported/declined); forwards `CreateMessageWithTools` (checking downstream `Sampling.Tools` if request has `Tools`!).
      - **Upstream Elicitation:** Validates `guard.ValidateElicitationURL` for `url` mode; applies anti-spoofing `[mcp-hub: <server>] ` prefix to `Message`; forwards via `downstreamSession.Elicit` (or MRTR on `2026-07-28`); relays `notifications/elicitation/complete` via `downstreamSession.NotifyElicitationComplete`.
      - **`-32042` `URLElicitationRequiredError`:** Preserved verbatim (after validating every elicitation URL with `guard.ValidateElicitationURL`) across `meta.go`, `passthrough.go`, and `mcp_bridge.go` (`resources/read`, `prompts/get`) on BOTH `session` and `shared` upstreams!
      - **Logging:** Advertise `Logging: &mcp.LoggingCapabilities{}` in `buildMetaMCPServer`, `buildPassthroughMCPServer`, `buildProbeMCPServer`. Validate the 8 RFC-5424 levels in `logging/setLevel` middleware (`-32602` on invalid), store on `downstreamBridge`, propagate to existing & newly acquired `session`-scoped upstreams. Propagate `_meta[mcp.MetaKeyLogLevel]` on `2026-07-28`. Forward upstream `notifications/message` with `<server>` / `<server>/<logger>` logger name via `downstreamSession.Log`.
    - `mrtr_bridge.go`:
      - Handles `2026-07-28` downstream MRTR seamlessly for BOTH `2026-07-28` upstreams (native MRTR passthrough with policy evaluation on `InputRequests` and HMAC-signed `mrtr1.` state wrapping upstream `RequestState`) AND `2025-11-25` upstreams (bounded per-session suspension broker: max 64 pending/session, 5m TTL, canceled on session teardown, composing cleanly with `d.confirmer`'s `"v1."` tokens!).
  - **Tests (positive + negative):**
    - Full unit & integration matrix in `session_bridge_test.go`:
      - Roots (`roots/list` + `roots/list_changed`), Sampling (`allow`, `ask` accept/decline/no-elicit-fail-closed, `deny`, tool-enabled sampling, `includeContext: "allServers"` blocked), Upstream Elicitation (`form` accept/decline/cancel, `url` accept, `notifications/elicitation/complete`, `-32042` passthrough, bad URL scheme rejected, anti-spoofing prefix verified), Logging (`logging/setLevel` valid & invalid `-32602`, `notifications/message` logger namespacing, SEP-2575 `_meta.logLevel`), two-stage hub `Confirmer` (`v1.`) + upstream elicitation (`mrtr1.`), all 4 cells of (`2025-11-25`, `2026-07-28`) x (`2025-11-25`, `2026-07-28`), and `ScopeShared` cross-session isolation (Session A & Session B sharing an upstream never leak roots/sampling/elicitation/logs).
  - **Acceptance:** `go test -race -count=1 -cover ./internal/daemon/...` (`>= 85%`) and `golangci-lint run ./internal/daemon/...`.

#### Wave 3 (1 builder — E2E verification & `v0.1.0` docs, after Wave 2 merges)

- **WP-M6B-5 — Real-Binary E2E Suite & `v0.1.0` Documentation**
  - **Owned files:**
    - `cmd/hub/e2e_test.go`
    - `README.md`
  - **Deliverables:**
    - Real-binary E2E tests over BOTH `hub stdio` (UDS) AND loopback Streamable HTTP (`/mcp`) in BOTH `meta` and `passthrough` modes covering:
      - Roots + `roots/list_changed`
      - Sampling (`deny`, `ask` accept/decline, `allow`, tool-enabled sampling, `allServers` blocked)
      - Upstream Elicitation (form, URL, `notifications/elicitation/complete`, `-32042`, two-stage confirm + upstream elicit)
      - Logging (`logging/setLevel`, `notifications/message` namespacing)
      - Cross-session isolation on `scope = "shared"` upstreams & untrusted repo rejection
    - Update `README.md` with the complete `v0.1.0` MCP protocol support matrix, `[policy].default_sampling` / `[policy.servers.<name>].sampling` configuration examples, and `scope = "session"` vs `scope = "shared"` behavioral documentation.
  - **Acceptance:** `make fmt && make lint && make test && make build && make smoke && make test-sdk`.

---

## 6. Security & Verification Checklist (Both PRs)

1. **Untrusted Repo Rejection:** Untrusted or byte-modified `.mcp-hub.toml` servers NEVER spawn and are excluded/rejected across `resources/list`, `resources/templates/list`, `resources/read`, `resources/subscribe`, `prompts/list`, `prompts/get`, `completion/complete`, `roots`, `sampling`, `elicitation`, and `logging`. Mid-session `hub untrust` + `POST /v1/reload` immediately revokes active reads/prompts/subscriptions.
2. **Cross-Repo & Cross-Profile Isolation:** Repo A and Repo B with identically named servers and identical raw URIs (`file:///README.md`) never collide or leak updates/subscriptions/logs; global config always wins server-name collisions; servers outside active `--profile` are hidden and rejected.
3. **URI Spoofing & Traversal Defense:** `mcp-hub://server/../global/x`, `mcp-hub://server/untrusted/../global/x`, `hub://...`, `file:///etc/passwd`, null/CRLF control chars, and recursive `mcp-hub://server/good/secret` emitted by `evil` are all safely rejected or strictly confined to `evil`.
4. **Sampling & Elicitation Abuse Defense:**
   - `includeContext: "allServers"` always blocked.
   - Repo `.mcp-hub.toml` cannot configure `sampling = "allow"`.
   - Upstream URL elicitation (`elicitation/create` `mode="url"` and `-32042` errors) rejects non-`http(s)` schemes (`javascript:`, `file:`, `data:`).
   - Upstream elicitation messages carry `[mcp-hub: <server>] ` attribution to prevent hub-confirmation spoofing.
   - `mrtr1.` continuation tokens are HMAC-signed, single-use, session-bound, TTL-bounded, and canceled on disconnect.
5. **Concurrency, Race & Leak Safety:**
   - Full `go test -race -count=1 ./...` pass.
   - Non-blocking notification forwarding (`progress`, `resources/updated`, `list_changed`, `notifications/message`) never deadlocks `jsonrpc2`.
   - Disconnecting clients cleanly release session upstreams, subscriptions, session bridges, and any suspended MRTR goroutines (`go test -race` + process-reap verification).
   - `meta` mode leaves **zero** idle upstream processes after `initialize`, `discover_tools`, `resources/list`, `resources/templates/list`, and `prompts/list`.
