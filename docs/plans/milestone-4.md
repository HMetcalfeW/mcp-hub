# Milestone 4 Implementation Plan — `mcp-hub` CLI Ergonomics, Import, Zero-Dep TS/Python SDKs & M3 Polish

- **Repository:** `/Users/hunter/projects/mcp-hub` (`github.com/HMetcalfeW/mcp-hub`, branch `feat/milestone-4` off `feat/milestone-3` `592bf42`)
- **Runtime Toolchain:** Go `1.27.4`, `golangci-lint` `v2.15.0`, GNU Make `3.81`, Node `v26.15.0`, Python `3.15.2`
- **Dependencies:** **ZERO new external Go, npm, or PyPI runtime/test dependencies.** Go uses only existing `go.mod` modules (`go-sdk v1.9.1`, `BurntSushi/toml v1.6.0`, `jsonschema-go v0.4.3`, `gojq v0.12.19`, `testify v1.12.1`, `golang.org/x/oauth2 v0.35.0`); TS SDK uses Node stdlib (`node:http`, `node:test`) only; Python SDK uses Python 3.10+ stdlib (`http.client`, `socket`, `json`, `urllib.parse`, `unittest`) only.
- **Gates:** `make fmt`, `make lint`, `make test` (`>= 85.0%` total Go coverage, `>= 80.0%` per exported function), `make build`, `make test-sdk`.

---

## 1. Goal and Non-Goals

### Goal

Deliver Milestone 4 of `mcp-hub`:
1. **Direct CLI Tool UX & Safe Config Import (`cmd/hub`)**:
   - `hub discover [query] [--server <name>] [--profile <p>] [--limit N] [--json]`
   - `hub schema <tool-id> [--profile <p>] [--json]`
   - `hub call <tool-id> [--args JSON | --args-file path] [--arg key=value]... [--result-id id] [--select jq-expr] [--offset N] [--max-bytes N] [--profile <p>] [--json]`
   - `hub import [--from claude,cursor,codex] [--file path] [--dry-run] [--json]` with strict secret-safety guarantees (never copying or echoing inline env values or Bearer/header secrets).
2. **Thin Zero-Dependency TypeScript/Node SDK (`sdk/ts/`)**: ESM module + `.d.ts` declarations over `api.sock` via `node:http` `socketPath`, with unit tests and real-binary integration tests against `HUB_BIN`.
3. **Thin Zero-Dependency Python SDK (`sdk/py/`)**: Python 3.10+ typed stdlib client over `api.sock` via an `AF_UNIX` `http.client.HTTPConnection` subclass, with unit tests and real-binary integration tests against `HUB_BIN`.
4. **Milestone 3 Low-Severity Polish & Hardening**:
   - **S8:** URL redaction (`config.RedactURL`) stripping userinfo, query strings, and fragments in status, audit, and error output.
   - **S9:** Repo-server policy-conflict blocking (`ShadowsRepoServer` in `MergeRepoConfig` and daemon `isRepoServerHashCurrent`) so repo servers cannot inherit relaxed global `[policy.servers]` or `[policy.tools]` rules.
   - **S10 / R9 / S12 (`internal/auth`):** `LoginOptions.DisplayServer`, pre-`sync.Once` constant-time `state` validation, `GET`-only & loopback `Host` header checks on `/callback`, control-character sanitization of `error`/`error_description`, and splitting `Login` into `<= 50`-line helpers.
   - **N2 / S11 (`internal/pool`):** Chaining `rawOAuth.CloseIdleConnections()` into HTTP upstream cleanup/error paths and resetting `httpStatusObserver`'s SSE-unsupported flag on subsequent transport errors.
   - **S11 / Shared OAuth Handler Cache / R9 / S12 (`internal/daemon`):** Clean handoff in `earlyDisconnectWatcher` on `io.EOF` when `len(prefetched) > 0`, daemon-wide shared `*auth.DaemonOAuthHandler` cache per `(storeKey, endpoint)` with eviction on reload/logout/shutdown, typed `*daemon.APIError`, `RedactURL` integration, and splitting `applySyncResult`, `reconcileOAuthOnReload`, and `resolveCatalogTool` into `<= 50`-line helpers.
5. **Developer Workflow & Docs**: `make test-sdk` in `Makefile` and updated `README.md`.

### Non-Goals

- **No `.github/workflows/ci.yml` changes:** GitHub Actions CI lives on the separate `ci/github-actions` branch off `main` to guarantee zero merge conflicts.
- **No external runtime or test dependencies** in Go (`go.mod` stays completely untouched), npm (`sdk/ts/` has zero `dependencies`/`devDependencies`), or PyPI (`sdk/py/` has zero `dependencies`).
- **No daemon network listeners:** `api.sock` remains a local Unix domain socket (`0600` inside `0700` dir) only.
- **No interactive CLI elicitation for `policy = "ask"` on `hub call`:** `POST /v1/tools/call` continues to fail closed with HTTP `403` and an actionable hint (MCP meta-mode remains the interactive elicitation channel).
- **No proxying of MCP prompts, resources, roots, or sampling callbacks.**

---

## 2. Architecture & Design

### 2.1 High-Level Data Flow

```text
  CLI User / Shell Scripts                     Node.js / TypeScript Apps          Python 3.10+ Apps
  ├── hub discover / schema / call             sdk/ts (@mcp-hub/client)           sdk/py (mcp_hub)
  │     └── EnsureRunning -> api.sock          └── node:http socketPath           └── AF_UNIX HTTPConnection
  └── hub import [--from ...] [--file ...]              │                                  │
        └── parse Claude/Cursor/Codex                   ▼                                  ▼
            strip inline secrets ──► config.toml   ┌─────────────────────────────────────────────┐
                                                   │  $RUNTIME_DIR/api.sock (0600 in 0700 dir)   │
                                                   └────────────────────┬────────────────────────┘
                                                                        ▼
                                                     hub daemon (internal/daemon)
                                                     ├── GET  /v1/health
                                                     ├── GET  /v1/servers       (RedactURL on URL)
                                                     ├── POST /v1/reload        (evicts OAuth handler cache)
                                                     ├── POST /v1/sync
                                                     ├── POST /v1/tools/discover
                                                     ├── POST /v1/tools/call
                                                     ├── GET  /v1/results/{id}
                                                     └── GET  /v1/mcp           (earlyDisconnect EOF+prefetch handoff)
                                                          │
                                                          ├── Shared DaemonOAuthHandler cache (storeKey, endpoint)
                                                          │     └── single refresh mutex across concurrent ScopeSession calls
                                                          └── internal/pool/http.go
                                                                ├── chains rawOAuth.CloseIdleConnections() on close/err
                                                                └── resets sawStreamableUnsupported on transport err
```

### 2.2 Key Design Decisions (All Resolved)

- **`architect decided:` `hub discover` and `hub schema` auto-start the daemon via `EnsureRunning` (same as `hub call` and `hub stdio`).** Auto-starting ensures `[unindexed]` servers lazily cold-sync on demand and repo-local trusted `.mcp-hub.toml` catalogs resolve consistently for the caller's `cwd` without duplicating offline search/sync logic.
- **`architect decided:` `hub discover` prints non-duplicated `<id> [<tier>] (<params>)` rows.** `catalog.FormatSignature` returns `<id>(<params>) [<tier>]`; `hub discover` extracts `(<params>)` from `match.Signature` and formats tab-aligned `<id>\t[<tier>]\t(<params>)\t<summary>` so neither `<id>` nor `[<tier>]` is duplicated. Multiple positional query words (`hub discover list pull requests`) join with `" "`.
- **`architect decided:` `hub schema <tool-id>` queries `POST /v1/tools/discover` with `{ ids: [toolID], server: "*", profile, cwd }`.** Verified against `internal/daemon/server.go:1798`: when `server == "*"`, `query == ""`, and `len(ids) > 0`, `discoverSyncTargets` lazily syncs ONLY the single target server while `SearchWithUntrusted` also returns `resp.Servers`. This lets `hub schema` surface actionable `auth_required` (`hub login <srv>`) or `untrusted` (`hub trust`) errors instead of a generic `not found`. With `--json`, `hub schema` outputs the single `catalog.ToolDetail` JSON object (ideal for `| jq .input_schema`).
- **`architect decided:` `hub call` exits `1` on HTTP errors (including `401` auth_required and `403` policy deny/ask/untrusted) AND on upstream `is_error: true`.** On `is_error: true`, output/JSON is still written to `stdout` so callers see the tool error payload, while exit code `1` prevents shell scripts (`hub call ... && next`) from treating upstream tool errors as success. Overflow/truncation CLI hints (`hub call --result-id ...`) write to `stderr` so `stdout` stays pipe-clean.
- **`architect decided:` `hub call --arg key=value` uses JSON-first value coercion with quoted-string escape hatch.** Values parse as JSON (`true`, `false`, `null`, numbers via `UseNumber()`, `{...}`, `[...]`, or quoted `"42"` -> string `"42"`), falling back to raw string for non-JSON values and empty values (`--arg empty=`). Precedence order is `--args` / `--args-file` (base object) < repeatable `--arg` (left-to-right override).
- **`architect decided:` `hub import` never copies or echoes secrets, suggests `<UPPER_SNAKE>_TOKEN` for inline Bearer headers, and deterministically sanitizes invalid server names.**
  - Inline `env` maps become sorted env-var NAME allowlists (`ServerConfig.Env`), with `scope = "session"`; warnings mention ONLY var names.
  - `Authorization: Bearer ${VAR}` / `$VAR` / `${env:VAR}` maps directly to `auth = "bearer"`, `auth_env = "VAR"`; inline literal Bearer secrets map to `auth = "bearer"`, `auth_env = "<UPPER_SNAKE_SERVER>_TOKEN"` with a warning that never echoes the token.
  - Non-Bearer or custom headers (`X-API-Key`, etc.) are omitted with a warning naming ONLY the header key.
  - Self-referential `hub stdio` entries are skipped (`reason: "self-referential mcp-hub entry"`).
  - Existing server names in `config.toml` are skipped (idempotent). Invalid source names are sanitized (`__` and invalid runes -> `-`, trimmed, capped at 64 chars) with a warning; unsanitizable names are skipped.
- **`architect decided:` `config.RedactURL` returns `"[redacted-invalid-url]"` on unparseable URLs.** Returning a fixed sentinel guarantees malformed credential-bearing strings (`https://user:pass@[bad?tok=x`) can never leak into logs, status tables, or CLI output.
- **`architect decided:` `config.(*Config).ShadowsRepoServer(name)` is the single source of truth for S9.** Both `config.MergeRepoConfig` and `daemon.isRepoServerHashCurrent` check `ShadowsRepoServer(name)`, which returns `true` if `name` appears in `Config.Servers`, `Config.Policy.Servers`, or as the `<server>` prefix of any `<server>__<tool>` key in `Config.Policy.Tools`.
- **`architect decided:` S10 validates `GET`, loopback `Host` (`127.0.0.1:<port>` or `localhost:<port>`), and constant-time `state` BEFORE consuming `sync.Once` on ALL `/callback` requests (both `code` and `error`).** This prevents stray local probes or DNS-rebinding requests from aborting an active `hub login`. `mockOAuthServer` in `internal/auth/login_test.go` is updated per RFC 6749 §4.1.2.1 to include `state` on `callbackError` redirects.
- **`architect decided:` Typed `*daemon.APIError` preserves the byte-identical `Error()` string (`"%s %s failed (status %d): %s"`).** Existing callers and tests remain 100% compatible while `cmd/hub` uses `errors.As` to classify `401` vs `403` cleanly.
- **`architect decided:` TS and Python SDKs default `cwd` to unset (`undefined` / `None`) unless passed in client options or per-call options.** Library callers never accidentally pick up an unrelated repo `.mcp-hub.toml`, while callers needing repo-scoped servers can pass `cwd` once at client construction or per call. Python names the first positional/keyword parameter of `HubClient.call` `tool_id` to avoid shadowing built-in `id`.
- **`architect decided:` Wave 4 runs TS and Python SDKs in parallel AFTER Wave 3 (`cmd/hub`) completes `make build`.** This guarantees zero race conditions on `bin/hub`, zero half-edited Go reads during SDK integration tests, and tests both SDKs against the final Milestone 4 `bin/hub` binary.

---

## 3. Wave Dependency Graph & Work Packages

### 3.1 Wave Graph

```text
  Wave 1 (3 parallel)            Wave 2                  Wave 3                       Wave 4 (2 parallel)
 ┌──────────────────────┐
 │ WP1: internal/config │────────────────┐
 │ (S8 RedactURL,       │                │
 │  S9 policy shadow)   │                ▼
 └──────────────────────┘       ┌──────────────────┐    ┌────────────────────────┐   ┌──────────────────┐
 ┌──────────────────────┐       │ WP4:             │    │ WP5: cmd/hub +         │   │ WP6: sdk/ts/     │
 │ WP2: internal/auth   │──────►│ internal/daemon  │───►│ Makefile + README.md   │──►│ (Node ESM + d.ts │
 │ (S10 callback,       │       │ (S11 EOF+pref.,  │    │ (discover, schema,     │   │  + unit & E2E)   │
 │  DisplayServer, S12) │       │  OAuth cache,    │    │  call, import, S8/S9,  │   └──────────────────┘
 └──────────────────────┘       │  APIError, S12)  │    │  test-sdk, docs)       │   ┌──────────────────┐
 ┌──────────────────────┐       └──────────────────┘    └────────────────────────┘──►│ WP7: sdk/py/     │
 │ WP3: internal/pool   │────────────────┘                                           │ (Python stdlib   │
 │ (N2 CloseIdle,       │                                                            │  + unit & E2E)   │
 │  S11 SSE flag reset) │                                                            └──────────────────┘
 └──────────────────────┘
```

### 3.2 Disjoint File Ownership Matrix

Every file across all 7 work packages has **strictly one owner** (zero overlap both within waves and across waves):

| WP | Wave | Depends On | Owned Files (Strictly Disjoint) |
|---|---|---|---|
| **WP1** | 1 | none | `internal/config/config.go`, `internal/config/trust.go`, `internal/config/config_test.go`, `internal/config/trust_test.go` |
| **WP2** | 1 | none | `internal/auth/errors.go`, `internal/auth/login.go`, `internal/auth/login_test.go` |
| **WP3** | 1 | none | `internal/pool/http.go`, `internal/pool/http_test.go` |
| **WP4** | 2 | WP1, WP2, WP3 | `internal/daemon/types.go`, `internal/daemon/client.go`, `internal/daemon/early_disconnect.go`, `internal/daemon/server.go`, `internal/daemon/meta.go`, `internal/daemon/client_test.go`, `internal/daemon/early_disconnect_test.go`, `internal/daemon/server_test.go`, `internal/daemon/meta_test.go` |
| **WP5** | 3 | WP1, WP2, WP4 | `cmd/hub/main.go`, `cmd/hub/manage.go`, `cmd/hub/auth.go`, `cmd/hub/trust.go`, `cmd/hub/tools.go` (new), `cmd/hub/import.go` (new), `cmd/hub/main_test.go`, `cmd/hub/auth_test.go`, `cmd/hub/trust_test.go`, `cmd/hub/tools_test.go` (new), `cmd/hub/import_test.go` (new), `cmd/hub/e2e_test.go`, `Makefile`, `README.md` |
| **WP6** | 4 | WP4, WP5 (`bin/hub`) | `sdk/ts/package.json`, `sdk/ts/index.mjs`, `sdk/ts/index.d.ts`, `sdk/ts/README.md`, `sdk/ts/index.test.mjs` |
| **WP7** | 4 | WP4, WP5 (`bin/hub`) | `sdk/py/pyproject.toml`, `sdk/py/mcp_hub/__init__.py`, `sdk/py/mcp_hub/client.py`, `sdk/py/mcp_hub/py.typed`, `sdk/py/README.md`, `sdk/py/tests/test_client.py` |

> **Pre-flight Linter & Module Note:** `go.mod` and `go.sum` MUST NOT be modified by any WP. Every Go file must pass `.golangci.yml` linters (`bodyclose`, `errcheck`, `errorlint`, `gocritic`, `gosec`, `govet`, `misspell`, `noctx`, `nolintlint` with specific linter + explanation, `perfsprint`, `revive`, `staticcheck`, `thelper`, `testifylint`, `unconvert`, `unparam`, `usestdlibvars`) and keep functions focused (`<= 50` lines).

---

### 3.3 WP1 — `internal/config` (S8 URL Redaction & S9 Repo Policy-Conflict Blocking)

- **Wave:** 1 (parallel with WP2, WP3)
- **Depends on:** none
- **Owned files:**
  - `internal/config/config.go`
  - `internal/config/trust.go`
  - `internal/config/config_test.go`
  - `internal/config/trust_test.go`

#### Go Interface & Type Contracts (`package config`)

```go
package config

// RedactURL returns rawURL with userinfo, query parameters (including bare '?'),
// and fragments stripped while preserving scheme, host, port, and path.
// Empty strings return "". Unparseable URLs return "[redacted-invalid-url]".
func RedactURL(rawURL string) string

// ShadowsRepoServer reports whether name collides with a global server definition
// or any global policy rule ([policy.servers.<name>] or [policy.tools] "<name>__*").
func (c *Config) ShadowsRepoServer(name string) bool
```

#### Behavioral Specifications

1. **`RedactURL` (`internal/config/config.go`)**:
   - If `strings.TrimSpace(rawURL) == ""` -> return `""`.
   - `u, err := url.Parse(rawURL)`: if `err != nil`, return `"[redacted-invalid-url]"` (never echoes malformed credential-bearing input).
   - Clear `u.User = nil`, `u.RawQuery = ""`, `u.ForceQuery = false`, `u.Fragment = ""`, `u.RawFragment = ""`.
   - Return `u.String()`.
2. **`ShadowsRepoServer` & `MergeRepoConfig` (`internal/config/trust.go`)**:
   - `(c *Config) ShadowsRepoServer(name string) bool`:
     - If `c == nil || name == ""` -> `false`.
     - If `_, exists := c.Servers[name]; exists` -> `true`.
     - If `_, exists := c.Policy.Servers[name]; exists` -> `true`.
     - For each `key` in `c.Policy.Tools`: if `srv, _, ok := strings.Cut(key, "__"); ok && srv == name` -> `true`.
     - Otherwise `false`.
   - In `MergeRepoConfig`: build a precomputed `shadowed := collectShadowedRepoServers(base)` set (union of `base.Servers` keys, `base.Policy.Servers` keys, and `<server>` prefixes of `base.Policy.Tools` keys) and check `if _, blocked := shadowed[name]; blocked` (so O(1) per repo server and exact semantic parity with `ShadowsRepoServer`). Blocked names append to `merged.ConflictedServers` and NEVER enter `Config.Servers`, `RepoServers`, or `UntrustedServers`.

#### Required Tests (WP1)

- **Positive:** `RedactURL` preserves scheme/host/port/path for `https://`, loopback `http://127.0.0.1:8080/mcp`, IPv6 `http://[::1]:9000/sse`, strips `?token=secret&a=1`, strips bare `?` (`ForceQuery`), strips `#fragment`, strips `user:pass@`, returns `""` for blank input; `ShadowsRepoServer` returns `false` for non-conflicting names and prefix-only non-matches (`"foo__bar"` does NOT shadow `"fo"` or `"foo2"`); `MergeRepoConfig` merges unshadowed trusted repo servers cleanly.
- **Negative:** `RedactURL` on malformed credential-bearing URL (`"https://user:supersecret@[::1:bad?tok=abc"`) returns `"[redacted-invalid-url]"` and contains neither `"supersecret"` nor `"abc"`; `MergeRepoConfig` and `ShadowsRepoServer` block repo server names present in global `Servers`, global `Policy.Servers` (when absent from global `Servers`), and global `Policy.Tools` (`"<name>__<tool>"` when absent from global `Servers`) into `ConflictedServers` (never in `Config.Servers`, `RepoServers`, or `UntrustedServers`).

#### Acceptance Command (WP1)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/config && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/config/...
```

---

### 3.4 WP2 — `internal/auth` (S10 Callback Hardening, `DisplayServer` & R9/S12 Split)

- **Wave:** 1 (parallel with WP1, WP3; **ZERO import of `internal/config`**)
- **Depends on:** none
- **Owned files:**
  - `internal/auth/errors.go`
  - `internal/auth/login.go`
  - `internal/auth/login_test.go`

#### Go Interface & Type Contracts (`package auth`)

```go
package auth

type LoginOptions struct {
	Server          string // storage key in Store (e.g. "linear" or "repo:<hash>:linear")
	DisplayServer   string // optional human-facing server name for prompts/errors; defaults to Server
	Endpoint        string
	Store           Store
	ClientID        string
	ClientSecret    string
	NoBrowser       bool
	OpenBrowser     func(ctx context.Context, rawURL string) error
	PromptOut       io.Writer
	HTTPClient      *http.Client
	CallbackTimeout time.Duration
	Logger          *slog.Logger
}
```

#### Behavioral Specifications

1. **`DisplayServer` (`internal/auth/login.go`)**:
   - In `resolveLoginOptions`, set `displayServer := strings.TrimSpace(opts.DisplayServer)`; if empty, default to `server`.
   - Use `opts.displayServer` in `fetchAuthorizationCode` (`PromptOut` message and log field), `probeSSELogin` error strings, `classifyUnchallengedLogin`, and `loginOAuthHandler` `ErrForbidden` error.
   - Keep `opts.server` for `TokenRecord.Server` and `store.Put(rec)` (so repo-scoped `tokens.json` isolation is preserved).
2. **Error URL Redaction (`internal/auth/errors.go`, `internal/auth/login.go`)**:
   - Add unexported `redactEndpointURL(raw string) string` in `errors.go` (same semantics as `config.RedactURL`, preserving `internal/auth`'s zero dependency on `internal/config`).
   - Apply `redactEndpointURL` in error messages in `resolveLoginOptions`, `probeSSELogin`, and `classifyUnchallengedLogin` (keeping real `endpoint` in `TokenRecord.Endpoint` and `LoginResult.Endpoint`).
3. **S10 Callback Hardening (`internal/auth/login.go`)**:
   - Store `listenPort string` (`strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)`) and mutex-guarded `expectedState string` on `callbackServer`, plus `SetExpectedState(state string)` and `matchesExpectedState(got string) bool` using `crypto/subtle.ConstantTimeCompare`.
   - In `fetchAuthorizationCode`: parse `args.URL`, extract `resource` AND `state`, call `cbServer.SetExpectedState(parsed.Query().Get("state"))` BEFORE writing to `PromptOut` or invoking `openBrowser`.
   - In `handleCallback(w, r)`:
     1. Reject non-`GET` methods with HTTP `405` (`Allow: GET`) WITHOUT calling `cb.deliver`.
     2. Validate `r.Host` via `isValidCallbackHost(r.Host, cb.listenPort)`: require `net.SplitHostPort` succeeds, `port == cb.listenPort`, and `host == "127.0.0.1" || strings.EqualFold(host, "localhost")`. Reject mismatches with HTTP `400` WITHOUT calling `cb.deliver`.
     3. Validate `state` BEFORE calling `cb.deliver`: if `expectedState` is set and `!cb.matchesExpectedState(q.Get("state"))`, return HTTP `400` (`"invalid or missing OAuth state parameter"`) WITHOUT calling `cb.deliver`.
     4. Sanitize `error` (max 64 bytes) and `error_description` (max 256 bytes) with `sanitizeCallbackText(raw string, maxBytes int) string`: strip all ASCII control chars (`r < 0x20 || r == 0x7f`, replacing `\t`/`\r`/`\n` with space and collapsing whitespace; stripping ESC `\x1b` and C0/DEL bytes), then UTF-8-safe truncate to `maxBytes`.
     5. If `oauthErr != ""`: deliver error via `cb.deliver` and return HTTP `400` HTML-escaped page.
     6. If `code == ""`: deliver missing-code error via `cb.deliver` and return HTTP `400`.
     7. Otherwise deliver `{code, state, iss}` and return HTTP `200`.
4. **R9/S12 Function Split (`internal/auth/login.go`)**:
   - Extract `probeStreamableLogin(ctx, resolved, acHandler, state)` so `Login` and every helper in `login.go` stay `<= 50` lines.

#### Required Tests (WP2)

- **Positive:** `Login` with `Server: "repo:deadbeef:linear"` and `DisplayServer: "linear"` prints `"linear"` (not `"repo:deadbeef:linear"`) in `PromptOut` while storing under `"repo:deadbeef:linear"`; stray probes (`wrong state`, missing `state` with `error=access_denied`, `POST /callback`, non-loopback `Host: evil.example.com`) receive HTTP `400`/`405` and do NOT abort `Login` — subsequent valid callback with matching `state` succeeds and persists token.
- **Negative:** AS returning only tampered `state` gets HTTP `400` and `Login` times out cleanly (short `CallbackTimeout`) without persisting; `error_description` containing `\x1b[31mANSI\x1b[0m\r\nforged` has all control bytes stripped before returning error (update `mockOAuthServer.handleAuthorize` to include `state` on `callbackError` per RFC 6749 §4.1.2.1); unreachable/invalid endpoint URL with `?token=secret123` never leaks `"secret123"` in returned error.

#### Acceptance Command (WP2)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/auth && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/auth/...
```

---

### 3.5 WP3 — `internal/pool` (N2 OAuth `CloseIdleConnections` Chaining & S11 SSE Flag Reset)

- **Wave:** 1 (parallel with WP1, WP2; **ZERO import of `internal/config`**)
- **Depends on:** none
- **Owned files:**
  - `internal/pool/http.go`
  - `internal/pool/http_test.go`

#### Behavioral Specifications

1. **N2 `rawOAuth.CloseIdleConnections()` Chaining (`internal/pool/http.go`)**:
   - Define unexported interface:
     ```go
     type idleConnectionCloser interface {
     	CloseIdleConnections()
     }
     ```
   - Add helpers:
     - `oauthCloseIdleFunc(h mcpauth.OAuthHandler) func()`: if `c, ok := h.(idleConnectionCloser); ok && c != nil`, return `c.CloseIdleConnections`, else `nil`.
     - `chainCloseIdle(fns ...func()) func()`: returns `nil` if all `fns` are nil; otherwise returns a `func()` calling every non-nil fn in order.
   - Lifecycle wiring in `connectHTTPSession`, `connectStreamableHTTP`, `connectLegacySSE`, and `connectHTTP`:
     - On `connectStreamableHTTP` success -> `res.closeIdle = chainCloseIdle(baseCloseIdle, oauthCloseIdleFunc(rawOAuth))` (executed on `listTools` failure in `connectHTTP`, unexpected exit in `Upstream.monitor`, and `Upstream.Close()`).
     - On `connectStreamableHTTP` failure -> close `baseCloseIdle` immediately; in `connectHTTPSession`, if NOT falling back to SSE (auth error, ctx canceled, or `!observer.ShouldFallbackToSSE()`), invoke `oauthCloseIdleFunc(rawOAuth)` immediately.
     - If falling back to SSE -> pass `rawOAuth` into `connectLegacySSE`; on SSE failure, call `chainCloseIdle(baseCloseIdle, oauthCloseIdleFunc(rawOAuth))()` immediately; on SSE success, attach `chainCloseIdle(baseCloseIdle, oauthCloseIdleFunc(rawOAuth))` to `res.closeIdle`.
2. **S11 SSE-Unsupported Flag Reset on Transport Errors (`internal/pool/http.go`)**:
   - Add `(o *httpStatusObserver) resetStreamableUnsupported()` setting `o.sawStreamableUnsupported = false` under `o.mu`.
   - In `observingRoundTripper.RoundTrip`, when `rt.base.RoundTrip(req)` returns `err != nil`:
     - If `rt.observer.isConnecting()`, call `rt.observer.resetStreamableUnsupported()`.
     - Preserve existing `if isAuthError(err) { rt.observer.recordAuthError(err) }`.
   - Result: if POST #1 (`server/discover`) returns HTTP 404 (`sawStreamableUnsupported = true`) and POST #2 (`initialize`) fails with a network/transport error, `ShouldFallbackToSSE()` is `false` and no spurious SSE fallback occurs.

#### Required Tests (WP3)

- **Positive:** Counting mock `OAuthHandler` implementing `CloseIdleConnections()` verifies cleanup runs on: (a) Streamable connect success -> `Upstream.Close()`, (b) Streamable connect success -> `listTools` failure, (c) Streamable connect failure without SSE fallback (HTTP 500 & HTTP 401), (d) Streamable 405 -> SSE fallback success (NOT closed prematurely between attempts; closed once on `Upstream.Close()`), and (e) Streamable 405 -> SSE fallback failure (closed once).
- **Negative:** Streamable POST #1 returns HTTP `404`, POST #2 fails with a transport error (`errors.New("connection reset")`) -> verify `ShouldFallbackToSSE()` resets to `false`, `Acquire` returns the transport error, and **zero** legacy SSE `GET` requests are issued; positive control confirms POST #1 `404` + POST #2 `405` still falls back to SSE.

#### Acceptance Command (WP3)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/pool && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/pool/...
```

---

### 3.6 WP4 — `internal/daemon` (S11 EOF+Prefetch, Shared OAuth Handler Cache, S8/S9, `APIError` & R9/S12 Splits)

- **Wave:** 2
- **Depends on:** WP1 (`config.RedactURL`, `Config.ShadowsRepoServer`), WP2 (`internal/auth`), WP3 (`internal/pool`)
- **Owned files:**
  - `internal/daemon/types.go`
  - `internal/daemon/client.go`
  - `internal/daemon/early_disconnect.go`
  - `internal/daemon/server.go`
  - `internal/daemon/meta.go`
  - `internal/daemon/client_test.go`
  - `internal/daemon/early_disconnect_test.go`
  - `internal/daemon/server_test.go`
  - `internal/daemon/meta_test.go`

#### Go Interface & Type Contracts (`package daemon`)

```go
package daemon

// APIError represents a non-200 HTTP response from the daemon Unix socket API.
type APIError struct {
	Method     string
	Path       string
	StatusCode int
	Message    string
}

// Error preserves the exact legacy format: "<METHOD> <PATH> failed (status <CODE>): <MESSAGE>".
func (e *APIError) Error() string
```

#### Behavioral Specifications

1. **Typed `*APIError` (`types.go`, `client.go`)**:
   - In `Client.doJSON`, when `resp.StatusCode != http.StatusOK`, return `&APIError{Method: method, Path: path, StatusCode: resp.StatusCode, Message: decodeErrorMessage(body)}`.
2. **S11 `earlyDisconnectWatcher` Half-Close Handoff (`early_disconnect.go`)**:
   - In `watch()`: after reading `(n, err)` and appending `buf[:n]` to `w.prefetched`, if `errors.Is(err, io.EOF) && len(w.prefetched) > 0`, return cleanly WITHOUT setting `w.closedEarly = true` and WITHOUT calling `w.cancelAcquire()`.
   - When `errors.Is(err, io.EOF) && len(w.prefetched) == 0`, OR on any non-EOF, non-timeout read error (even if `len(w.prefetched) > 0`), set `w.closedEarly = true`, `w.readErr = err`, and invoke `w.cancelAcquire()` immediately.
3. **Shared `*auth.DaemonOAuthHandler` Cache (`server.go`)**:
   - Add to `Daemon`:
     ```go
     oauthMu       sync.Mutex
     oauthHandlers map[oauthHandlerKey]*auth.DaemonOAuthHandler
     ```
     where `type oauthHandlerKey struct { storeKey, endpoint string }`.
   - In `New()`: construct `Daemon` with `oauthHandlers` initialized; when `opts.PoolOpts.OAuthHandlerFactory == nil`, set `d.poolOpts.OAuthHandlerFactory = d.oauthHandlerForSpec` BEFORE calling `pool.New(d.poolOpts)`.
   - `d.oauthHandlerForSpec(spec pool.UpstreamSpec) mcpauth.OAuthHandler`: looks up or inserts `*auth.DaemonOAuthHandler` keyed by `{storeKey: spec.Name, endpoint: strings.TrimSpace(spec.URL)}` under `d.oauthMu`. Because `poolOptsForView` rewrites repo `spec.Name` to `TokenStoreKey(repoPath, spec.Name)` and delegates to `baseFactory`, shared upstreams, concurrent `ScopeSession` upstreams, `POST /v1/sync`, and lazy sync all share ONE refresh mutex per `(storeKey, endpoint)`.
   - Add `d.evictOAuthHandlers(storeKey, keepEndpoint string)` and `d.closeAllOAuthHandlers()`, ALWAYS invoking `h.CloseIdleConnections()` outside `d.oauthMu`.
   - Evict cached handlers on:
     - `handleReload` global config changes (`evictChangedGlobalOAuthHandlers(oldCfg, newCfg)` — server removed, auth changed from `oauth`, or URL changed).
     - `reconcileOAuthOnReload` when `oauthTokenAbsent` (logout -> `d.evictOAuthHandlers(key, "")`).
     - `evictInvalidRepo` (`d.evictOAuthHandlers(rec.poolKey, "")`) and `reconcileTrustedRepo` (removed/shadowed -> `keepEndpoint = ""`, changed -> keep new URL only if still `oauth`).
     - Daemon teardown: call `d.closeAllOAuthHandlers()` in both `shutdownResources` and `abortStartup`.
4. **S8 & S9 Integration (`server.go`, `meta.go`)**:
   - Apply `config.RedactURL(srvCfg.URL)` in `buildServerStatus`, `buildUntrustedServerStatus`, `formatAuthRequiredMessage`, and `authRequiredMessageFromEntry`.
   - In `isRepoServerHashCurrent`, replace `if _, shadowed := d.configSnapshot().Servers[serverName]; shadowed` with `if d.configSnapshot().ShadowsRepoServer(serverName)` so global policy additions shadow live repo servers immediately.
5. **R9/S12 Function Splits (`server.go`, `meta.go`)**:
   - Split `applySyncResult` (`server.go`) into cohesive `<= 50`-line helpers (`mergeSyncedCatalogEntries`, `commitGlobalSyncCatalog`, `commitRepoSyncCatalog`).
   - Split `reconcileOAuthOnReload` (`server.go`) into `reconcileGlobalOAuthOnReload` and `reconcileRepoOAuthOnReload` (`<= 50` lines each).
   - Split `resolveCatalogTool` (`meta.go`) into `lookupServerForTool`, `lookupCachedCatalogTool`, and `refreshAndResolveCatalogTool` (`<= 50` lines each).

#### Required Tests (WP4)

- **Positive:**
  - `earlyDisconnectWatcher`: pipelined `initialize` + `tools/call` followed immediately by `CloseWrite()` (EOF with `len(prefetched) > 0`) completes startup and returns responses; unit + full slow-upstream integration test.
  - Shared OAuth handler cache: two concurrent `ScopeSession` HTTP OAuth upstreams (and repo-scoped upstreams) reuse the identical `*auth.DaemonOAuthHandler` pointer and issue **exactly 1** refresh request to a rotating-refresh-token mock OAuth server; reload after logout / URL change / repo untrust evicts the cached entry; shutdown clears the cache.
  - `GET /v1/servers` redacts `?token=secret` from both active and untrusted `ServerStatus.URL`.
  - `APIError` returned on non-200 HTTP API responses with accurate `StatusCode`, `Message`, and legacy `Error()` formatting.
- **Negative:**
  - `earlyDisconnectWatcher`: 0-byte EOF cancels `acquireCtx` immediately; non-EOF read error after prefetched bytes still cancels `acquireCtx` (`closedEarly == true`).
  - Global reload adding `[policy.servers.<repoSrv>]` or `[policy.tools] "<repoSrv>__op" = "allow"` causes `isRepoServerHashCurrent` to return `false` and `POST /v1/reload` to evict the shadowed repo server.

#### Acceptance Command (WP4)

```bash
go test -race -count=1 -coverprofile=coverage.out ./internal/daemon && \
go tool cover -func=coverage.out && \
golangci-lint run ./internal/daemon/...
```

---

### 3.7 WP5 — `cmd/hub` (`discover`, `schema`, `call`, `import`, S8/S9/DisplayServer) + `Makefile` + `README.md`

- **Wave:** 3
- **Depends on:** WP1, WP2, WP4
- **Owned files:**
  - `cmd/hub/main.go`
  - `cmd/hub/manage.go`
  - `cmd/hub/auth.go`
  - `cmd/hub/trust.go`
  - `cmd/hub/tools.go` (new)
  - `cmd/hub/import.go` (new)
  - `cmd/hub/main_test.go`
  - `cmd/hub/auth_test.go`
  - `cmd/hub/trust_test.go`
  - `cmd/hub/tools_test.go` (new)
  - `cmd/hub/import_test.go` (new)
  - `cmd/hub/e2e_test.go`
  - `Makefile`
  - `README.md`

#### CLI Subcommand & Flag Contracts

1. **`cmd/hub/main.go`**:
   - Dispatch `discover`, `schema`, `call`, `import` in `run(...)` and add all four to `printUsage`.
2. **S8 / S9 / `DisplayServer` Wiring (`manage.go`, `auth.go`, `trust.go`)**:
   - `manage.go`: apply `config.RedactURL(srv.URL)` in `loadStoppedServers` and `buildOfflineServerStatus`.
   - `auth.go`: pass `DisplayServer: parsed.server` to `auth.Login(...)`; apply `config.RedactURL(res.Endpoint)` in `writeLoginConfirmation`.
   - `trust.go`: apply `config.RedactURL(srv.URL)` in `buildTrustResultResponse`, `writeTrustEnvWarnings`, and `formatServerAuditLine`; update conflict warning text in `writeTrustAudit` to `"warning: repo server %q collides with global config (global server/policy takes precedence)\n"` (preserving `"warning: repo server %q collides with global config"`).
3. **`cmd/hub/tools.go` (`hub discover`, `hub schema`, `hub call`)**:
   - Shared `ensureDaemonClient(ctx, stderr)` helper calling `daemon.EnsureRunning` (with `RuntimeDir`, `ConfigPath`, `CacheDir`, `AuthDir`, `ClientVersion: Version`, warn-level stderr logger) and returning `(*daemon.Client, cwd, error)`.
   - **`hub discover [query...] [--server <name>] [--profile <p>] [--limit N] [--json]`**:
     - Interspersed flags; multiple positional args join with `" "`.
     - Reject `--limit < 0` (`exitUsage`).
     - Calls `client.DiscoverTools(sigCtx, daemon.DiscoverRequest{Query, Server, Limit, Profile, Cwd})`.
     - `--json`: encodes `*catalog.SearchResponse`.
     - Human output:
       - If `--server "*"`: `tabwriter` table `SERVER\tSTATUS\tTOOLS\tTAGS` (plus `\tERROR` when any server has `LastError`).
       - Otherwise: `tabwriter` rows `<id>\t[<tier>]\t<params>\t<summary>` (extracting `(<params>)` from `match.Signature` without duplicating `<id>`/`[<tier>]`), plus footer `showing N of M matches (use --limit to see more)` when `resp.TotalMatches > len(resp.Matches)`, or `no matching tools` when empty.
   - **`hub schema <tool-id> [--profile <p>] [--json]`**:
     - Interspersed flags; requires exactly 1 positional `<tool-id>` (`exitUsage`).
     - Calls `client.DiscoverTools(sigCtx, daemon.DiscoverRequest{IDs: []string{toolID}, Server: "*", Profile: profile, Cwd: cwd})`.
     - If `len(resp.Tools) == 0`: inspect `resp.Servers` for matching server prefix (`<server>__<tool>` or `<server>.<tool>`) to emit actionable `auth_required`, `untrusted`, or `error` message to `stderr` (exit `1`), else `error: tool %q not found` (exit `1`).
     - `--json`: encodes `resp.Tools[0]` (`catalog.ToolDetail`).
     - Human output: prints `ID`, `Server`, `Tier`, `Signature`, `Hash`, optional `Description`, optional formatted `Annotations`, indented JSON `Input Schema`, and optional indented JSON `Output Schema`.
   - **`hub call <tool-id> [--args JSON | --args-file path] [--arg key=value]... [--result-id id] [--select jq-expr] [--offset N] [--max-bytes N] [--profile <p>] [--json]`**:
     - Interspersed flags; strict mutual exclusions (`exitUsage`):
       - `--result-id` set: reject positional `<tool-id>`, `--args`, `--args-file`, `--arg`; validate `--offset >= 0`, `--max-bytes >= 0`. Calls `client.GetResult(sigCtx, resultID, selectExpr, offset, maxBytes)`.
       - `--result-id` empty: require exactly 1 positional `<tool-id>`; reject `--select` or `--offset != 0`; reject `--args` AND `--args-file` together; validate `--max-bytes >= 0`.
     - Argument building (`buildCallArgsJSON`):
       - Base JSON object from `--args` OR `--args-file` (`"-"` reads bounded `streams.stdin`, max 4 MiB; path reads bounded file). Reject non-object or malformed JSON (`exitUsage` for `--args`, `exitError` for I/O errors / bad file JSON).
       - Overlay repeatable `--arg key=value` in order (`key` non-empty, `=` required -> `exitUsage`); value parses as JSON (`UseNumber()`, single value) when valid (supporting bool, null, number, object, array, and `"quoted string"` escape hatch), falling back to raw `string` (empty value -> `""`).
     - Error handling: `errors.As(err, &apiErr)` prints `error: <apiErr.Message>` (surfacing actionable `401` `hub login`/env hint or `403` policy/trust hint) to `stderr` and exits `1`.
     - Output rendering:
       - `--json`: encodes `*daemon.ToolCallResponse` or `*guard.SliceResult`.
       - Human `--result-id`: writes `sliceRes.Content` (ensuring trailing newline); if `sliceRes.Truncated`, writes `[truncated: showing %d/%d bytes from offset %d; next: hub call --result-id %s --offset %d]\n` to `stderr`.
       - Human tool call: renders `text` blocks directly, `[image: <mimeType>, <N> bytes base64]`, `[audio: <mimeType>, <N> bytes base64]`, `[resource_link: <name> (<uri>)]`, `[resource: <uri>]` (+ text or blob size), or indented `StructuredContent` if no content blocks. If `resp.ResultID != ""`, writes `[overflow cached as result_id=%s; inspect with: hub call --result-id %s --select '<jq>' | --offset %d]\n` to `stderr`. Exits `1` when `resp.IsError` is true.
4. **`cmd/hub/import.go` (`hub import`)**:
   - Flags: `--from` (comma-separated subset of `claude,cursor,codex`), `--file` (explicit path), `--dry-run`, `--json`. Reject unexpected positionals (`exitUsage`), unknown `--from` sources (`exitUsage`), or `--file` combined with multiple `--from` sources (`exitUsage`).
   - Default source scan order when `--file` is unset:
     - `claude`: `<cwd>/.mcp.json`, `~/.claude.json` (top-level `mcpServers` and `projects[<canonicalCwd>].mcpServers`)
     - `cursor`: `<cwd>/.cursor/mcp.json`, `~/.cursor/mcp.json`
     - `codex`: `<cwd>/.codex/config.toml`, `~/.codex/config.toml` (`[mcp_servers.<name>]`)
   - Explicit `--file`: infer format from `--from` if provided, else `.toml` -> `codex` and `.json` -> Claude/Cursor JSON format; return error if file does not exist or fails parsing.
   - Secret-safe conversion rules (strictly enforced & tested):
     - **Stdio (`command`):** `transport = "stdio"`, `scope = "session"`. Skip self-referential `hub stdio` entries. Convert inline `env` map into sorted valid env var NAME allowlist `ServerConfig.Env` (plus Codex `env_vars`); NEVER store or echo map values! Emit warning naming ONLY var names.
     - **HTTP/SSE (`url`):** `transport = "http"`, `scope = "shared"`. Reject/skip invalid URLs (e.g. embedded credentials or non-loopback `http://`) with warning using `config.RedactURL` (never raw URL). Resolve auth:
       1. Codex `bearer_token_env_var` -> `auth = "bearer"`, `auth_env = <var>`.
       2. Codex `env_http_headers["Authorization"]` -> `auth = "bearer"`, `auth_env = <var>` (with note that `mcp-hub` prepends `Bearer `).
       3. `headers`/`http_headers` `Authorization: Bearer <rest>` -> if `<rest>` matches `${VAR}`, `${env:VAR}`, or `$VAR`, set `auth = "bearer"`, `auth_env = VAR`; otherwise (inline literal secret!) set `auth = "bearer"`, `auth_env = suggestedEnvVar(name)` (`<UPPER_SNAKE>_TOKEN`) and warn WITHOUT echoing the secret!
       4. Any other header key -> omit and warn naming ONLY the header key (never value).
       5. URLs containing `?query` -> warn recommending `auth = "bearer"` without echoing the query string!
     - **Codex `enabled = false`:** skip (`reason: "disabled in source config"`).
     - **Name sanitization & idempotency:** sanitize invalid names deterministically (with warning); skip names already in `config.toml` or earlier sources.
     - **Write / `--dry-run`:** when `!dryRun && len(imported) > 0`, persist atomically via a single `config.Update(cfgPath, ...)` and call `bestEffortReload(ctx, streams.stderr)`.
     - **Output:** JSON `importReport` (`dry_run`, `sources`, `imported` with redacted `url`, `skipped`, `warnings`) or clean summary + warnings.
5. **`Makefile` & `README.md`**:
   - Add `test-sdk` target to `Makefile` (depends on `build`; checks `node` and `python3`; runs `HUB_BIN="$(CURDIR)/bin/hub" node --test sdk/ts/*.test.mjs` and `HUB_BIN="$(CURDIR)/bin/hub" PYTHONPATH="$(CURDIR)/sdk/py" python3 -m unittest discover -s sdk/py/tests -v`). Do NOT create or modify `.github/workflows/ci.yml`.
   - Update `README.md` with `hub discover`, `hub schema`, `hub call`, `hub import`, `make test-sdk`, and TypeScript + Python SDK quickstart snippets.

#### Required Tests (WP5)

- **Positive:**
  - `tools_test.go`: `hub discover` (query, multi-word, `--server`, `--server "*"`, `--profile`, `--limit` + footer, `--json`); `hub schema` (canonical + dotted ID, full text summary with annotations + input/output schema, `--json`); `hub call` (`--args`, `--args-file` path & `-` stdin, repeatable `--arg` coercion for bool/null/number/object/array/quoted-string/raw-string/empty + precedence, multimodal rendering, overflow `result_id` hint + `--result-id` with `--select`/`--offset`/`--max-bytes`, `--json`).
  - `import_test.go`: Claude (`.mcp.json`, `~/.claude.json` global + project), Cursor (`mcp.json`), Codex (`config.toml` stdio + HTTP + `bearer_token_env_var` + `env_vars` + `env_http_headers` + `enabled = false`), `--file` auto-detect, `--dry-run` leaves `config.toml` untouched, `--json`, idempotent second run, skips self-referential `hub stdio`, sanitizes invalid names.
  - `auth_test.go` / `trust_test.go` / `main_test.go`: repo `hub login` displays logical server name & redacts URL, `hub trust` redacts URL & warns on global policy conflicts, `hub ls` offline redacts URL.
  - `e2e_test.go`: compiled binary E2E covering `hub import` -> `hub discover` -> `hub schema` -> `hub call` (normal, overflow + `--result-id --select`, `403` deny, `401` auth_required).
- **Negative & Secret Safety:**
  - `tools_test.go`: every mutual exclusion and invalid flag (`exitUsage`), invalid JSON/non-object `--args`, bad `--arg`, missing `--args-file`, unknown tool / `auth_required` / `untrusted` on `hub schema`, `401`/`403`/`is_error: true` exit `1` on `hub call`.
  - `import_test.go`: sentinel secret strings in inline `env`, inline `Authorization: Bearer <secret>`, custom header `X-API-Key: <secret>`, URL embedded creds `https://u:<secret>@host`, and URL query `?api_key=<secret>` are **asserted ABSENT** from `config.toml`, `stdout`, `stderr`, and `--json` output; invalid `--from`, `--file` + multi `--from`, nonexistent `--file`, corrupt JSON/TOML.

#### Acceptance Command (WP5)

```bash
make fmt && make lint && make test && make build
```

---

### 3.8 WP6 — Zero-Dependency TypeScript/Node SDK (`sdk/ts/`)

- **Wave:** 4 (parallel with WP7, after WP5 completes `make build`)
- **Depends on:** WP4 (HTTP API), WP5 (`bin/hub` built)
- **Owned files:**
  - `sdk/ts/package.json`
  - `sdk/ts/index.mjs`
  - `sdk/ts/index.d.ts`
  - `sdk/ts/README.md`
  - `sdk/ts/index.test.mjs`

#### TypeScript / ESM Interface Contracts (`sdk/ts/index.d.ts` & `sdk/ts/index.mjs`)

```ts
export interface RuntimeDirOptions {
  platform?: NodeJS.Platform;
  homedir?: string;
  tmpdir?: string;
  uid?: number;
}

export interface SocketPathOptions extends RuntimeDirOptions {
  socketPath?: string;
  runtimeDir?: string;
  env?: NodeJS.ProcessEnv;
}

export interface HubClientOptions extends SocketPathOptions {
  timeoutMs?: number;         // default 30_000
  cwd?: string;               // optional default cwd for servers/sync/discover/call
  profile?: string;           // optional default profile for servers/discover/call
  maxResponseBytes?: number;  // default 4 * 1024 * 1024
}

export interface ConnectHubOptions extends HubClientOptions {
  verify?: boolean;           // default true (calls health() before returning)
}

export interface RequestOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
}

export class HubError extends Error {
  readonly status: number;       // HTTP status code, or 0 for transport/decode errors
  readonly method: string;
  readonly path: string;
  readonly authRequired: boolean; // status === 401
  readonly policyDenied: boolean; // status === 403
  readonly body?: unknown;
}

export function resolveRuntimeDir(env?: NodeJS.ProcessEnv, opts?: RuntimeDirOptions): string;
export function resolveSocketPath(opts?: SocketPathOptions): string;

export class HubClient {
  readonly socketPath: string;
  constructor(opts?: HubClientOptions);
  health(opts?: RequestOptions): Promise<HealthResponse>;
  servers(opts?: ServersOptions): Promise<ServersResponse>;
  sync(opts?: SyncOptions): Promise<SyncReport>;
  discover(opts?: DiscoverOptions): Promise<SearchResponse>;
  call(opts: ToolCallOptions): Promise<ToolCallResponse>;
  getResult(resultId: string, opts?: GetResultOptions): Promise<SliceResult>;
  reload(opts?: RequestOptions): Promise<ReloadResponse>;
}

export function connectHub(opts?: ConnectHubOptions): Promise<HubClient>;
```

*(Full wire interfaces `HealthResponse`, `ServerStatus`, `ServersResponse`, `SyncReport`, `ServerSyncReport`, `SearchResponse`, `ToolMatch`, `ToolDetail`, `ServerSummary`, `ToolCallResponse`, `SliceResult`, `ReloadResponse` match `internal/daemon/types.go`, `internal/catalog/*`, and `internal/guard/result_cache.go` JSON field names 1:1.)*

#### Behavioral Specifications

1. **Zero dependencies:** imports ONLY Node stdlib (`node:http`, `node:os`, `node:path`). Uses `http.request({ socketPath: this.socketPath, method, path, headers: { Host: "unix", Connection: "close", ... } })` so idle sockets never keep the Node event loop alive.
2. **Exact Go path parity:** `resolveRuntimeDir` mirrors `internal/config/paths.go`: `MCP_HUB_RUNTIME_DIR` > `XDG_RUNTIME_DIR/mcp-hub` > `~/Library/Caches/mcp-hub` (darwin) | `$TMPDIR/mcp-hub-<uid>` (other).
3. **Validation & wire mapping:**
   - `call`: validates non-empty `id` (throws `TypeError`); maps `maxBytes` -> `max_bytes`; omits undefined optional fields; applies default client `profile`/`cwd` unless overridden.
   - `getResult`: validates non-empty `resultId` and non-negative `offset`/`maxBytes`; encodes path segment with `encodeURIComponent(resultId)` and query params `select`, `offset`, `max_bytes`.
   - Bounded response reading (`maxResponseBytes`); honors `timeoutMs` and `AbortSignal`; decodes daemon `{ "error": "..." }` into `HubError`.

#### Required Tests (`sdk/ts/index.test.mjs`)

- **Unit tests (mock local UDS `http.createServer`):**
  - Positive: `resolveRuntimeDir` (all 4 precedence levels, darwin & linux) and `resolveSocketPath`; `health`, `servers` (`profile`+`cwd`), `sync`, `discover`, `call` (verifies `max_bytes`, `result_id`, `content`, `structured_content`), `getResult` (URL encoding + query params), `reload`, `connectHub`, default `cwd`/`profile` inheritance & override.
  - Negative: HTTP `401` (`HubError.authRequired === true`), HTTP `403` (`HubError.policyDenied === true`), HTTP `404`/`500`, non-JSON error body, malformed 200 JSON, missing socket (`status === 0`), client timeout (`timeoutMs`), `AbortSignal` abort, oversized response rejection, empty `id`/`resultId` & negative `offset`/`maxBytes`.
- **Real-binary integration test (`HUB_BIN` or `../../bin/hub`):**
  - Spawns isolated `hub daemon` in a short temp runtime dir with an inline stdlib Node stdio MCP mock server (`echo`, >20 KiB `big_payload`, destructive `danger_delete`) plus a Bearer HTTP server with an unset env var; exercises `connectHub` -> `health`, `servers`, `sync`, `discover`, `call` (normal + overflow -> `getResult` with `select` + destructive `403` `policyDenied` + missing Bearer `401` `authRequired`), and `reload` with guaranteed daemon teardown.

#### Acceptance Command (WP6)

```bash
HUB_BIN="$(pwd)/bin/hub" node --test sdk/ts/*.test.mjs
```

---

### 3.9 WP7 — Zero-Dependency Python SDK (`sdk/py/`)

- **Wave:** 4 (parallel with WP6, after WP5 completes `make build`)
- **Depends on:** WP4 (HTTP API), WP5 (`bin/hub` built)
- **Owned files:**
  - `sdk/py/pyproject.toml`
  - `sdk/py/mcp_hub/__init__.py`
  - `sdk/py/mcp_hub/client.py`
  - `sdk/py/mcp_hub/py.typed`
  - `sdk/py/README.md`
  - `sdk/py/tests/test_client.py`

#### Python Interface Contracts (`mcp_hub`)

```python
class HubError(Exception):
    status: int          # HTTP status code, or 0 for transport/decode errors
    method: str
    path: str
    auth_required: bool  # status == 401
    policy_denied: bool  # status == 403
    body: Any

def resolve_runtime_dir(
    env: Mapping[str, str] | None = None,
    *,
    platform: str | None = None,
    home: str | None = None,
    tmpdir: str | None = None,
    uid: int | None = None,
) -> str: ...

def resolve_socket_path(
    *,
    socket_path: str | None = None,
    runtime_dir: str | None = None,
    env: Mapping[str, str] | None = None,
    platform: str | None = None,
    home: str | None = None,
    tmpdir: str | None = None,
    uid: int | None = None,
) -> str: ...

class HubClient:
    socket_path: str
    def __init__(
        self,
        *,
        socket_path: str | None = None,
        runtime_dir: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout: float = 30.0,
        cwd: str | None = None,
        profile: str | None = None,
        max_response_bytes: int = 4 * 1024 * 1024,
    ) -> None: ...
    def __enter__(self) -> HubClient: ...
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None: ...
    def close(self) -> None: ...
    def health(self, *, timeout: float | None = None) -> dict[str, Any]: ...
    def servers(self, *, profile: str | None = None, cwd: str | None = None, timeout: float | None = None) -> dict[str, Any]: ...
    def sync(self, *, server: str | None = None, cwd: str | None = None, timeout: float | None = None) -> dict[str, Any]: ...
    def discover(
        self,
        *,
        query: str | None = None,
        server: str | None = None,
        ids: Sequence[str] | None = None,
        limit: int | None = None,
        profile: str | None = None,
        cwd: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]: ...
    def call(
        self,
        tool_id: str,
        args: Mapping[str, Any] | None = None,
        *,
        tier: str | None = None,
        max_bytes: int | None = None,
        profile: str | None = None,
        cwd: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]: ...
    def get_result(
        self,
        result_id: str,
        *,
        select: str | None = None,
        offset: int | None = None,
        max_bytes: int | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]: ...
    def reload(self, *, timeout: float | None = None) -> dict[str, Any]: ...

def connect_hub(
    *,
    socket_path: str | None = None,
    runtime_dir: str | None = None,
    env: Mapping[str, str] | None = None,
    timeout: float = 30.0,
    cwd: str | None = None,
    profile: str | None = None,
    max_response_bytes: int = 4 * 1024 * 1024,
    verify: bool = True,
) -> HubClient: ...
```

#### Behavioral Specifications

1. **Zero dependencies:** Python 3.10+ stdlib only (`http.client`, `socket`, `json`, `os`, `sys`, `tempfile`, `urllib.parse`, `typing`). `_UnixHTTPConnection(http.client.HTTPConnection)` dials `socket.AF_UNIX` directly with `Host: unix` and `Connection: close`, closing sockets in `finally`.
2. **Exact Go path parity:** `resolve_runtime_dir` mirrors `internal/config/paths.go` across `MCP_HUB_RUNTIME_DIR`, `XDG_RUNTIME_DIR`, darwin `~/Library/Caches/mcp-hub`, and POSIX `$TMPDIR/mcp-hub-<uid>`.
3. **Validation & safety:** `call` validates non-empty `tool_id` and non-negative `max_bytes` (`ValueError`); `get_result` validates non-empty `result_id` and non-negative `offset`/`max_bytes` (`ValueError`), quotes path segment via `urllib.parse.quote(result_id, safe="")`; enforces `max_response_bytes`; `connect_hub(..., verify=True)` verifies `health()` and closes client on failure before raising `HubError`.

#### Required Tests (`sdk/py/tests/test_client.py`)

- **Unit tests (mock local UDS `socketserver.UnixStreamServer` + `BaseHTTPRequestHandler`):**
  - Positive: `resolve_runtime_dir` (all 4 precedence levels, darwin & linux) and `resolve_socket_path`; `with connect_hub(...) as client:` context manager; every method (`health`, `servers`, `sync`, `discover`, `call`, `get_result`, `reload`); default `cwd`/`profile` inheritance & per-call override.
  - Negative: HTTP `401` (`auth_required is True`), HTTP `403` (`policy_denied is True`), HTTP `404`/`500`, non-JSON error body, malformed 200 JSON, missing socket (`status == 0`), socket timeout, oversized response guard, `ValueError` on empty `tool_id`/`result_id` or negative `offset`/`max_bytes`.
- **Real-binary integration test (`HUB_BIN` or `../../bin/hub`):**
  - Spawns isolated `hub daemon` in a short temp runtime dir with an inline Python stdio MCP mock server (`echo`, >20 KiB `big_payload`, destructive `danger_delete`) plus a Bearer HTTP server with an unset env var; exercises `connect_hub` context manager -> `health`, `servers`, `sync`, `discover`, `call` (normal + overflow -> `get_result(select=...)` + `403` `policy_denied` + `401` `auth_required`), and `reload` with guaranteed daemon teardown.

#### Acceptance Command (WP7)

```bash
HUB_BIN="$(pwd)/bin/hub" PYTHONPATH="$(pwd)/sdk/py" python3 -m unittest discover -s sdk/py/tests -v
```

---

## 4. Test Plan & Verification Matrix

### 4.1 Output Paths & Coverage Targets

Every changed output format and transport path is tested on both positive and negative cases:
- **CLI outputs:** human table/text AND `--json` on `hub discover`, `hub schema`, `hub call` (normal, multimodal, overflow, `--result-id`, error), `hub import` (apply + `--dry-run`), `hub trust`, `hub ls`, `hub login`.
- **Import source formats:** Claude (`.mcp.json`, `~/.claude.json`), Cursor (`mcp.json`), Codex (`config.toml`), explicit `--file` (JSON & TOML).
- **SDK platforms & transports:** darwin + linux runtime dir resolution, mock UDS HTTP server unit tests + real `bin/hub` daemon integration tests in BOTH Node (`sdk/ts`) and Python (`sdk/py`).
- **Go Coverage Gate:** `>= 85.0%` overall across `./...` and `>= 80.0%` on every exported function (`config.RedactURL`, `config.(*Config).ShadowsRepoServer`, `auth.Login`, `daemon.(*APIError).Error`, etc.).

### 4.2 Full Repository Gates (Post-Wave 4 Checker)

```bash
make fmt
make lint
make test
make build
make test-sdk
```

---

## 5. Risks & Resolved Decisions

| # | Risk / Edge Case | Mitigation / Resolution | Status |
|---|---|---|---|
| 1 | **macOS 104-byte Unix socket path limit** in TS/Python SDK integration tests (`os.tmpdir()` can be long `/var/folders/...`) | SDK integration tests create short temp runtime dirs (`mkdtemp` under `/tmp/hubts-` / `/tmp/hubpy-`) and clean them up in `after()`/`tearDown()`. | `architect decided: use short /tmp runtime dirs in SDK E2E tests` |
| 2 | **Secret leakage during `hub import`** (inline `env` values, `Authorization: Bearer <secret>`, custom headers, URL credentials/queries) | Hard secret-safety contract + explicit negative tests asserting sentinel secrets never appear in `config.toml`, `stdout`, `stderr`, or `--json`. | `architect decided: never copy or echo inline secret values anywhere` |
| 3 | **S10 `state` validation breaking existing `login_test.go` fixtures** (`mockOAuthServer` omitted `state` on `callbackError` and `tamperState` expected `"state mismatch"`) | Update `mockOAuthServer` per RFC 6749 §4.1.2.1 to include `state` on error redirects; test both stray wrong-state rejection (HTTP 400 without aborting valid callback) and tampered-only timeout without persistence. | `architect decided: enforce constant-time state check pre-sync.Once on all /callback requests` |
| 4 | **Concurrent `bin/hub` build contention** if SDK WPs run alongside `cmd/hub` WP | Sequence WP5 (`cmd/hub` + `make build`) in Wave 3, then run WP6 (`sdk/ts`) and WP7 (`sdk/py`) in parallel in Wave 4 reading the built `bin/hub` read-only. | `architect decided: 4-wave schedule isolating bin/hub build before SDK wave` |
| 5 | **Shared `DaemonOAuthHandler` cache race or stale idle sockets across reload/logout** | Guard cache map with `d.oauthMu`, call `CloseIdleConnections()` outside `d.oauthMu`, evict on global/repo config change, logout (`oauthTokenAbsent`), and daemon shutdown (`shutdownResources`/`abortStartup`). | `architect decided: daemon-owned OAuth handler cache keyed by (storeKey, endpoint)` |
| 6 | **Node / Python UDS keep-alive sockets hanging process exit** | Both SDKs send `Connection: close` and close sockets deterministically per request (matching Go `daemon.Client`'s `DisableKeepAlives: true`). | `architect decided: non-keepalive local UDS requests in both SDKs` |
| 7 | **Zero merge conflicts with `ci/github-actions` PR** | Do NOT create or edit `.github/workflows/ci.yml` in Milestone 4; wire `test-sdk` only in `Makefile`. | `architect decided: leave .github/workflows/ci.yml untouched` |
