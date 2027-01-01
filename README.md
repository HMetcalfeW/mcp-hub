# mcp-hub

`mcp-hub` is a single-binary local Model Context Protocol (MCP) multiplexer (`hub`) backed by an auto-started Unix-domain-socket daemon with an optional loopback-only Streamable HTTP `/mcp` listener. It manages local `stdio` and remote Streamable HTTP / legacy SSE upstream MCP servers (with Bearer and OAuth 2.1 authentication), per-repository `.mcp-hub.toml` configurations with SHA-256 hash-pinned trust, and full `v0.1.0` MCP protocol bridging (Tools, Resources, Resource Templates, Subscriptions, Prompts, Completions, Roots, policy-governed Sampling, upstream Elicitation, Logging, Progress, and Cancellation). Clients connect in either `passthrough` mode (`<server>__<tool>`) or four-tool `meta` mode backed by a cold-synced `catalog.json` index, tiered policy enforcement, MCP Elicitation confirmation, and bounded `result_id` output slicing.

## Architecture

```text
MCP Client (Claude Code / Cursor / Codex)        HTTP MCP Client (opt-in loopback only)
     │  stdin / stdout (MCP JSON-RPC)                 │  http://127.0.0.1:<port>/mcp?mode=meta|passthrough
     │  full MCP 2025-11-25 & 2026-07-28 bridge       │  Authorization: Bearer <$RUNTIME_DIR/http.token>
     ▼                                                │  Host/Origin loopback defense (403), Bearer (401)
hub stdio [--mode passthrough|meta] [--profile ...]   ▼
     │  1. Ensures daemon via flock on hubd.lock   Loopback TCP (--listen / [daemon].listen; /mcp only)
     │  2. Upgrades HTTP/1.1 GET /v1/mcp              │
     ▼                                                │
$RUNTIME_DIR/api.sock (0600 inside 0700 directory)    │
     │                                                │
     └───────────────────────┬────────────────────────┘
                             ▼
                        hub daemon
     ├── GET  /v1/health          Daemon version, PID, uptime, and optional http_listen_addr/http_token_path
     ├── GET  /v1/servers         Global + per-cwd repo servers and status (?profile=&cwd=)
     ├── POST /v1/reload          Atomic config.toml + catalog.json reload, OAuth & repo-trust reconciliation
     ├── POST /v1/sync            Cold-sync upstream schemas into catalog.json (and per-repo overlay)
     ├── POST /v1/tools/discover  Lazy cold sync + identifier-aware tool search
     ├── POST /v1/tools/call      Policy + selective coercion + output guardrails
     ├── POST /v1/tools/list      Every tool, and why one is missing (hub tools)
     ├── GET  /v1/results/{id}    Slice cached oversized output (?select=&offset=&max_bytes=)
     └── /v1/mcp (UDS) & /mcp (opt-in loopback TCP):
            ├── passthrough       Direct <server>__<tool> proxy (default on hub stdio)
            ├── meta              4 static tools (discover_tools, call_read, call_write,
            │                     call_destructive) with frozen manifest (default on HTTP /mcp)
            └── protocol bridge   Resources, Templates, Subscriptions, Prompts (<server>__<prompt>),
                                  Completions, Roots, Sampling, Elicitation (-32042/MRTR) & Logging
            │
            ▼
      Upstream Pool, Auth & Guardrails
            ├── stdio transport   session (per-client cwd & allowlisted env, process-tree teardown) or shared
            ├── http transport    Streamable HTTP with automatic legacy SSE fallback (400/404/405),
            │                     Bearer (auth_env) or OAuth 2.1 (tokens.json auto-refresh),
            │                     post-session 404 reset without duplicate retry
            ├── repo trust        Per-cwd .mcp-hub.toml hash-pinned in trusted.json; isolated pool/catalog
            ├── catalog.json      Cold-synced tools, resources, templates, prompts, capabilities & drift hashes
            └── guard             Tool & sampling policy, HMAC-bound MRTR elicitation, coercion & ResultCache
```

### Runtime, Config, Cache & Auth Paths

| Purpose | Override Env Var | Default Location |
|---|---|---|
| Config file & repo trust store (`config.toml`, `trusted.json`) | `MCP_HUB_CONFIG` (`trusted.json` sits beside `config.toml`) | `$XDG_CONFIG_HOME/mcp-hub/` or `~/.config/mcp-hub/` |
| Runtime dir (`api.sock`, `hubd.lock`, `hubd.log` and `hubd.log.1`, optional `http.token` `0600`) | `MCP_HUB_RUNTIME_DIR` | `$XDG_RUNTIME_DIR/mcp-hub`, `~/Library/Caches/mcp-hub` (macOS), or `$TMPDIR/mcp-hub-<uid>` |
| Cache dir (`catalog.json`, `0600` in `0700` dir) | `MCP_HUB_CACHE_DIR` | `$XDG_CACHE_HOME/mcp-hub`, `~/Library/Caches/mcp-hub` (macOS), or `~/.cache/mcp-hub` |
| Auth dir (`tokens.json`, `0600` in `0700` dir) | `MCP_HUB_AUTH_DIR` | `$XDG_DATA_HOME/mcp-hub`, `~/Library/Application Support/mcp-hub` (macOS), or `~/.local/share/mcp-hub` |

On Windows the defaults are `%APPDATA%\mcp-hub\` for config and `%LOCALAPPDATA%\mcp-hub\` `run\`, `cache\` and `data\` for the runtime, cache and auth directories. The `XDG_*` and `MCP_HUB_*` variables override them on every platform.

### The daemon's log

The daemon writes one `tool call` line to `hubd.log` for every tool call, also for one it refuses. So the log names every tool that was called. That line holds no arguments, results, tokens, addresses or text from a server. When a call through `/v1/tools/call` or meta mode could not use its server, a line `tool call could not use the server` has the error the caller got. At 10 MiB `hubd.log` starts again, and its last 10 MiB replace `hubd.log.1`.

| Field | What it holds |
|---|---|
| `door` | How the call came in: `meta`, `http` (`/v1/tools/call`) or `passthrough` |
| `server`, `tool` | The names the caller asked for, each cut at 128 bytes. A name with characters other than letters, digits, `_`, `-`, `.` and `/` is logged as `(other)` |
| `outcome` | `ok`, `tool_error`, `refused`, `asked` (waiting for a person's answer), `unavailable`, `sign_in_required`, `timeout`, `cancelled` or `failed` |
| `sent` | Whether the server may have run the call |
| `cause`, `http_status` | What a failed request met, such as `dns`, `tls`, `forbidden` or `http`, and the status of the answer |
| `tier`, `policy`, `rule` | The tool's tier, the policy's answer and the setting that gave it |
| `reason` | Why the call was refused, asked about or cut short, in fixed words |
| `duration_ms`, `args_bytes`, `result_bytes` | The time the call took and the sizes of its arguments and result |

## Platform Notes

mcp-hub runs on Linux, macOS and Windows (10 version 1803 / Server 2019 or later, for Unix-domain sockets). On Windows:

- **Stopping servers:** each stdio server runs in its own job object, so stopping it also stops the processes it started, and servers die with the hub even if it is killed. There is no `SIGTERM`: the hub closes the server's stdin, waits up to 3 seconds for it to exit and 250 ms for anything it started, then terminates the job.
- **Daemon folder:** an auto-started daemon works from the `cwd` subfolder of its runtime directory, so it does not lock the folder you started it from. Relative `command`, `args` and file paths of a `shared` server resolve there, as do those of a `session` server whose client sends no folder.
- **Stopping the daemon:** end it with `taskkill /F /PID <pid>`. It cannot run its shutdown steps, so `api.sock` and `http.token` stay behind; the next start replaces them.
- **File protection:** Windows ignores the `0600`/`0700` modes described in this document. The runtime and auth directories instead get an access control list admitting only your account, `SYSTEM` and `Administrators`, and the hub refuses to use them if that cannot be set (for example on a FAT volume, or in a directory owned by another account). Because that list replaces the directory's existing one, point `MCP_HUB_RUNTIME_DIR`, `MCP_HUB_AUTH_DIR` and the matching `XDG_*` variables only at folders meant for mcp-hub. The config and cache directories keep the permissions they inherit, which under your user profile normally exclude other users; keep them there.
- **Secrets:** `tokens.json` and `http.token` are stored in plain text. The access control list keeps other users out, but not administrators or other programs running as you.
- **Commands:** `command` is run directly, not through a shell. A `.cmd` or `.bat` file (such as `npx`) is run by `cmd.exe`, which re-interprets characters like `&` and `%` in arguments.
- **Not supported:** the TypeScript and Python SDKs under `sdk/` have not been ported to or tested on Windows.

## Build

Requires Go 1.27+.

```bash
make build
```

This compiles `./bin/hub` (embedding `main.Version`) and verifies all packages build cleanly.

## CLI Usage

```bash
# Register a session-scoped stdio server with allowlisted environment variables
hub add fs --scope session --env PROJECT_TOKEN -- npx -y @modelcontextprotocol/server-filesystem .

# Register a shared stdio server reused across client sessions
hub add docs --scope shared --max-inflight 4 -- /path/to/docs-mcp

# Register a remote HTTP/SSE server (auto-infers --transport http, default --scope shared)
hub add remote --url https://mcp.example.com/mcp

# Register a remote HTTP/SSE server using a Bearer token from an environment variable
hub add sentry --url https://mcp.sentry.io/mcp --auth bearer --auth-env SENTRY_AUTH_TOKEN

# Register a remote HTTP/SSE server using OAuth 2.1
hub add linear --url https://mcp.linear.app/mcp --auth oauth

# Authenticate and log out of an OAuth 2.1 HTTP server
hub login linear
hub login linear --no-browser
hub login linear --no-consent-prompt   # where you may not consent yourself
hub login linear --client-id my-app --client-secret-env LINEAR_CLIENT_SECRET
hub logout linear

# Audit and SHA-256 pin a repo-local .mcp-hub.toml (or list / revoke trusted configs)
hub trust
hub trust ./path/to/repo
hub trust --list
hub trust --list --json
hub untrust
hub untrust ./path/to/repo/.mcp-hub.toml

# Cold-sync upstream tools, resources, templates, and prompts into catalog.json (spawns once, leaves zero idle processes)
hub sync
hub sync linear
hub sync --json

# Search indexed tools or list server catalog status (auto-starts daemon if needed)
hub discover "list pull requests"
hub discover --server github --limit 10
hub discover --server '*'
hub discover search issues --profile work --json

# Inspect full JSON schema, annotations, and definition hash for a tool
hub schema github__list_pull_requests
hub schema github.list_pull_requests --json

# Invoke an upstream tool directly or slice a cached oversized result
hub call github__list_pull_requests --arg owner=acme --arg repo=app --arg limit=5
hub call docs__search --args '{"query":"auth","filters":{"active":true}}'
hub call docs__search --args-file payload.json --arg limit=10
cat payload.json | hub call docs__search --args-file - --json
hub call --result-id res_abc123 --select '.items[0:5]'
hub call --result-id res_abc123 --offset 16384 --max-bytes 8192

# Import MCP server definitions from Claude Code, Cursor, or Codex (strips inline secrets)
hub import --dry-run
hub import --from claude,cursor,codex
hub import --file ./path/to/mcp.json --json

# List servers (queries running daemon for current cwd, or reads global + repo config offline)
hub ls
hub ls --profile ops
hub ls --json

# Remove a server (persists config and best-effort reloads running daemon)
hub rm sentry

# Bridge stdin/stdout to the local daemon (auto-starts `hub daemon` if needed)
hub stdio --mode passthrough
hub stdio --mode meta
hub stdio --mode meta --profile ops

# Run the daemon in the foreground (optionally enabling loopback Streamable HTTP /mcp)
hub daemon --log-level info
hub daemon --listen 127.0.0.1:8787
hub daemon --listen "" # explicitly disable [daemon].listen from config.toml

# Print binary version
hub version
hub version --json
```

`hub sync` cold-introspects each server in a single short-lived connection (capturing tools, resources, resource templates, prompts, and capabilities, then tearing down the upstream with zero idle processes). It reports per-server tool counts broken down by safety tier (`READ/WRITE/DESTRUCTIVE`), includes `RESOURCES`, `TEMPLATES`, and `PROMPTS` table columns whenever any synced server exposes them (and optional `resource_count`, `resource_template_count`, and `prompt_count` fields in `hub sync --json`), flags tool definition changes or invalidated `read_only_overrides` under `DRIFT WARNINGS`, highlights unauthenticated servers under `AUTH REQUIRED` (`run: hub login <server>` or Bearer env guidance), and prints copy-pasteable TOML snippets for candidate read-only tools. While a daemon is running, `hub sync` asks it to sync (`POST /v1/sync`), so the servers are started with the daemon's environment, not that of your shell: restart the daemon after changing a variable that a server needs. Restart it too after rebuilding a `shared` `stdio` server: the process it already runs keeps the old tools. After rebuilding a `session` one, start a new client session. A relative command or path is likewise looked up from the daemon's working folder for a `shared` server. No command stops the daemon: on macOS and Linux, find it with `pgrep -fl 'hub daemon'` and end it with `kill <pid>` (for Windows see [Platform Notes](#platform-notes)). The next daemon takes the environment of whatever starts it, and on macOS and Linux its working folder too. That may be an MCP client and not your shell; to give it your shell's, run `hub daemon` there yourself. When no daemon answers, `hub sync` lists the servers itself. When invoked without a server name inside a trusted repository, bare `hub sync` syncs both global and trusted repo-local servers (the daemon keeps the repo-local ones in its in-memory per-repo overlay, and global `catalog.json` holds global servers only); untrusted repo servers are never executed. If any synced server fails or requires authentication, healthy global servers are still saved to `catalog.json`, a failed one keeps the lists read before, and `hub sync` exits with status `1`.

`hub discover`, `hub schema`, and `hub call` talk to the local Unix-socket daemon (auto-starting it when needed) and support `--profile` and `--json`. `hub call` overlays repeatable `--arg key=value` flags (JSON-parsed with quoted-string fallback) on top of `--args` or `--args-file` (`-` for stdin), writes overflow/truncation hints to `stderr` so `stdout` stays pipe-clean, and exits `1` on HTTP errors (`401`/`403`) or upstream `is_error: true`.

`hub login` asks for the `offline_access` scope, which is for a refresh token, where the sign-in server lists it. An OpenID Connect provider may give no refresh token unless the request asks for consent (OpenID Connect Core 1.0, section 11), so a request for `offline_access` that names no `prompt` gets `prompt=consent`, and the server may show its consent page at every login. Where that stops you, for example where only an administrator may consent, use `hub login <server> --no-consent-prompt`; whether a refresh token comes is then the server's choice. When a login fails and the `resource_metadata` document the server named cannot be used, the message says why, unless the sign-in server sent the browser back with an error.

`hub import` scans user-owned Claude Code (`~/.claude.json`), Cursor (`~/.cursor/mcp.json`), and Codex (`~/.codex/config.toml`) configs by default, or an explicit `--file` (such as `hub import --file .mcp.json` for a local project file). Repo-controlled project files are never auto-imported on default scan so untrusted repositories cannot inject servers into global `config.toml`. It skips existing server names, self-referential `hub stdio` entries, and stdio commands with inline credential arguments, and never copies or echoes plaintext secrets: inline `env` maps become variable-name allowlists, inline Bearer tokens become suggested `auth_env` variable names, custom secret headers are omitted, and query parameters are stripped from imported URLs.

## Remote HTTP/SSE Upstreams & Authentication

- **Streamable HTTP + legacy SSE fallback:** HTTP servers (`transport = "http"`) connect via MCP Streamable HTTP and automatically fall back to legacy SSE (`2025-11-25`) when the initial POST receives HTTP `400`, `404`, or `405`. HTTP `401`/`403` auth errors never fall back to SSE.
- **Messages a server sends on its own:** before protocol `2026-07-28`, a Streamable HTTP server sends list changes, resource updates, log messages and requests made outside a call on a separate event stream. The stream is optional: if a server or a proxy refuses it, never answers it or cannot hold it open, the session continues without those messages, `hub` logs a warning once and keeps trying at growing intervals, up to one minute. A server that answers `405` has no such stream and is not asked again.
- **URL security:** Only `https://` URLs and loopback `http://` URLs (`localhost`, `127.0.0.0/8`, `[::1]`) are accepted. Embedded credentials (`https://user:pass@...`) and URL fragments (`#...`) are rejected.
- **Answer limit:** one HTTP response, or one event of an event stream, may be at most 64 MiB. A larger one is dropped, the call fails with `server "<name>" sent an answer over the limit of 64 MiB, which was dropped; the tool may have run`, and the next call is served as usual. Other calls waiting on the same `shared` server can fail with it, when the server speaks a protocol before `2026-07-28` and does not say how long its answer is. `hub sync` has the same limit. There is no setting, and `stdio` servers have no such limit.
- **Session expiry handling:** A post-initialization HTTP `404` on an active session marks the upstream unhealthy and returns a session-reset error without retrying `tools/call` (preventing duplicate non-idempotent side effects); the next call reconnects cleanly. Neither waits for calls still running on the old session, and `hub` does not cancel those. They can still fail: where the `404` ended the connection (from a Streamable HTTP server before protocol `2026-07-28`, one whose body is no JSON-RPC error for that request), they end with the same session error, though the tool may have run. A call that finds an HTTP server's settings changed connects anew without waiting too.
- **A session the server forgot while idle:** a server may drop an idle session and say so only to the next thing it is asked. Where the daemon's lists of that server are [due to be read again](#choose-which-tools-an-agent-sees), it reads the tool list before it sends anything of a request. If that read loses the connection, the daemon connects once more and the request goes on, so nobody has to repeat it. It does so when a command server exits, and when an HTTP server answers the old session with `404`, with a status such as `400` or `410` and no JSON-RPC error that has an `id` (on the older SSE transport, with any error status but `401` and `403`), or with `400` and a JSON-RPC error whose `id` is not the request's, where a `ping` on that session is answered that way too. Where no read is due, as in the 10 minutes after one, the request itself is the first to hear of it: it fails and is not sent again, and after a lost connection the next request connects anew. A Streamable HTTP server that answers the old session with `429`, `500`, `502`, `503` or `504`, or with a JSON-RPC error that has the request's `id` and a status other than `404`, or another `id` and a status other than `400` or `404`, keeps the connection: requests to a `shared` server then go on failing, also after a config reload that leaves it unchanged, until the daemon is restarted.
- **A tool call that never left:** where the connection to an HTTP server ends before anything of a tool call was sent on it, as it can for a call that waits its turn under `max_inflight`, the daemon connects anew and sends it, once. The server has nothing of it, and it is checked again as any [waiting call](#choose-which-tools-an-agent-sees) is. A call to a command server, an answer to a server's question, a prompt, a resource and a completion are not sent again.
- **Where a token goes:** only to the scheme, host and port of the server's `url`; a redirect elsewhere is refused, and so is one from a token endpoint to another origin. A legacy SSE server that names a message address elsewhere (`localhost` for `127.0.0.1`, say) gets those messages without the token, and if it answers `401` or `403` the error names the address.
- **Bearer auth (`auth = "bearer"`):** `auth_env` specifies the environment variable name only (values containing `=` are rejected without echoing the secret). `auth_env` is permitted on `scope = "shared"` HTTP servers. Missing variables or HTTP `401` responses report `auth_required` (`[auth_required]` in meta-mode manifest and HTTP `401` on `/v1/tools/call`). A rejected token keeps the tools already indexed, so search still finds them, and they are listed again before the next call; a `403` without `insufficient_scope` on a connected server is that call's own error.
- **OAuth 2.1 (`auth = "oauth"`):** `hub login <server>` runs an interactive Authorization Code + PKCE S256 flow using RFC 9728 Protected Resource Metadata, RFC 8414 Authorization Server Metadata, RFC 7591 Dynamic Client Registration (or optional `--client-id` / `--client-secret-env`), and an ephemeral `127.0.0.1:0` loopback callback server. Tokens are stored atomically in `$MCP_HUB_AUTH_DIR/tokens.json` (`0600` in a `0700` directory, `flock`-synchronized) and never printed to stdout/stderr. The daemon refreshes a token that has expired. It also refreshes one that the server answers `401` to before that, and sends the request again. A token less than a minute old is not refreshed for a `401`, so a server that refuses every token costs at most one refresh a minute. If there is no token, the refresh is refused (`invalid_grant`), or the server still refuses the token or asks for more scopes (`403` `insufficient_scope`), the daemon reports `auth_required` with a `hub login <server>` hint. If the token endpoint is down, the call fails and can be tried again. `hub logout <server>` deletes stored credentials and reloads the daemon to evict active shared connections.

## Loopback Streamable HTTP Listener (`/mcp`)

By default, `hub daemon` binds **only** the `0600` Unix domain socket `$RUNTIME_DIR/api.sock`. For MCP clients that speak Streamable HTTP instead of `stdio`, you can opt in to a loopback-only TCP listener serving `/mcp`:

- **Activation:** Start the daemon with `hub daemon --listen 127.0.0.1:8787` (also accepts `[::1]:8787`, `localhost:8787`, or ephemeral `:0`) or set `[daemon] listen = "127.0.0.1:8787"` in `config.toml`. The `--listen` flag overrides `config.toml`, and `--listen ""` disables a configured listener. Changes to `[daemon].listen` are validated on `POST /v1/reload` and take effect on daemon restart.
- **Bearer token lifecycle & discovery:** On each start with HTTP enabled, the daemon generates a fresh 256-bit cryptographically random hex token and writes it atomically (`0600` inside the `0700` runtime directory) to `$RUNTIME_DIR/http.token`. The secret token is never logged or returned by any HTTP API, and `$RUNTIME_DIR/http.token` is removed on graceful shutdown (and stale token files are cleaned up when HTTP is disabled). `GET /v1/health` over `api.sock` exposes non-secret `http_listen_addr` and `http_token_path` fields when the listener is active.
- **Security model:**
  - **Loopback-only binding:** Non-loopback bind addresses (`0.0.0.0`, `[::]`, LAN IPs, bare `:8787`, hostnames other than `localhost`) are rejected before and after `bind` (verifying `net.TCPAddr.IP.IsLoopback()`).
  - **DNS-rebinding & CSRF defense:** Requests with a non-loopback `Host` header or a non-loopback/malformed `Origin` header (including `null` or duplicate `Origin` headers) are rejected with `403 Forbidden`.
  - **Constant-time Bearer authentication:** Every request must present `Authorization: Bearer <token>` matching `$RUNTIME_DIR/http.token`; invalid or missing credentials return `401 Unauthorized` with `WWW-Authenticate: Bearer realm="mcp-hub"`.
  - **Strict `/mcp`-only surface:** Only `/mcp` is served over TCP. All management and SDK routes (`/v1/health`, `/v1/servers`, `/v1/reload`, `/v1/sync`, `/v1/tools/*`, `/v1/results/*`) return `404 Not Found` on TCP and remain exclusive to `api.sock`.
- **Modes & session parameters:** `/mcp` defaults to `meta` mode (4 static tools, zero eager upstream spawns). Pass `?mode=meta|passthrough`, `?profile=<name>`, and `?cwd=<path>` in the endpoint URL (or `X-Hub-Mode`, `X-Hub-Profile`, `X-Hub-Cwd` headers; query parameters take precedence). `DELETE /mcp` and daemon shutdown cleanly reap session-scoped upstream processes.

## Repo-Local `.mcp-hub.toml` & Trust Model

Repositories can check in a `.mcp-hub.toml` file declaring project-scoped MCP servers.

- **Discovery boundary:** Inside a Git repository (`.git` directory or worktree file), `hub` walks upward from `cwd` to the `.git` root (inclusive) for the nearest `.mcp-hub.toml`. Outside a Git repository, `hub` checks `cwd` alone so stray files in parent directories are never picked up.
- **Explicit SHA-256 hash pinning:** Untrusted or modified `.mcp-hub.toml` files are never executed. Their servers appear as `untrusted` (`[untrusted]` in the meta-mode manifest and HTTP `403` on `/v1/tools/call` and `/v1/sync`). Run `hub trust [path]` to inspect the exact server commands, URLs, auth settings, scopes, and env var references and pin the file's canonical path and SHA-256 digest in `trusted.json`. Any byte change immediately reverts the file to `untrusted` until re-audited with `hub trust`.
- **Privilege escalation prevention:** Repo-local `.mcp-hub.toml` files strictly forbid `[daemon]`, `[policy]` tables, and `read_only_overrides` (`hub trust` rejects them and the daemon ignores them). Global `config.toml` server names always win name collisions; repo servers never shadow global servers. A server of such a file is not used when `config.toml` declares its name or has a rule that names it: to write a rule for one, declare the server in `config.toml`. It then runs in every folder, also one you never trusted, so its command must take nothing from the current folder: use absolute paths, and no command that looks there first, such as `npx` or `python -m`. A client that is already connected has to connect again.
- **Cross-repo isolation:** Trusted repo servers are scoped per `cwd` inside the shared daemon with isolated pool keys and in-memory per-repo catalogs (never persisted to global `catalog.json`). `hub untrust [path]` removes the trust pin (including for already-deleted files) and reloads the daemon to evict running shared repo upstreams.

## MCP Protocol Coverage (`v0.1.0`)

Both `passthrough` and `meta` modes bridge the full MCP protocol surface natively over `hub stdio` (UDS `/v1/mcp`, negotiating `2025-11-25` and `2026-07-28`) and the opt-in loopback Streamable HTTP listener (`/mcp`, stateful HTTP negotiating `2025-11-25`), without adding extra tool schemas or breaking meta mode's cache-stable 4-tool prefix (`tools.listChanged = false`):

| Primitive | Protocol Methods & Notifications | Modes (`meta` / `passthrough`) | Transports (UDS / HTTP `/mcp`) | Protocol Versions (`2025-11-25` / `2026-07-28`) | Notes & Scope |
|---|---|---|---|---|---|
| **Tools** | `tools/list`, `tools/call`, `notifications/tools/list_changed`, `ResourceLink` & `EmbeddedResource` URI rewriting | Both (`meta`: 4 static tools, `listChanged=false`; `passthrough`: `<server>__<tool>`) | Both | Both | Both `session` & `shared`; `StructuredContent` preserved untouched |
| **Resources** | `resources/list`, `resources/read`, `notifications/resources/list_changed` | Both (`meta`: cold-synced `catalog.json` + lazy sync) | Both | Both | Lossless `mcp-hub://server/<server>/<rawURI>`; both `session` & `shared` |
| **Resource Templates** | `resources/templates/list` (RFC 6570) | Both (`meta`: cold-synced `catalog.json` + lazy sync) | Both | Both | `mcp-hub://server/<server>/<rawURITemplate>`; both `session` & `shared` |
| **Subscriptions** | `resources/subscribe`, `resources/unsubscribe`, `notifications/resources/updated`, `subscriptions/listen`, `notifications/subscriptions/acknowledged` | Both | Both | Both (`resources/subscribe` on `2025-11-25`, `subscriptions/listen` on `2026-07-28`) | Ref-counted coalescing, disconnect cleanup & reload/untrust revocation |
| **Prompts** | `prompts/list`, `prompts/get`, `notifications/prompts/list_changed` | Both (`meta`: cold-synced `catalog.json` + lazy sync) | Both | Both | Canonical `<server>__<prompt>` namespacing; rewrites embedded/linked URIs |
| **Completions** | `completion/complete` (`ref/prompt`, `ref/resource`) | Both | Both | Both | Profile & trust enforced; empty `values` fallback if unsupported upstream |
| **Roots** | `roots/list`, `notifications/roots/list_changed` | Both | Both | Both (RPC + `list_changed` on `2025-11-25`, MRTR on `2026-07-28`) | `scope = "session"` only (strictly disabled on `scope = "shared"`) |
| **Sampling** | `sampling/createMessage` (basic + `Tools` / `tool_use` / `tool_result`) | Both | Both | Both (RPC on `2025-11-25`, MRTR on `2026-07-28`) | `scope = "session"` only; policy-governed (`default_sampling = "ask"`), `allServers` blocked |
| **Elicitation** | `elicitation/create` (`form` & `url`), `notifications/elicitation/complete`, `-32042` `URLElicitationRequiredError`, two-stage confirm + MRTR | Both | Both | Both (push on `2025-11-25`, `v1.` + `mrtr1.` MRTR on `2026-07-28`) | `form`/`url`/`complete` on `session`; `-32042` on **both** `session` & `shared`; `http(s)`-only URLs & `[mcp-hub: <server>] ` prefix |
| **Logging** | `logging/setLevel`, `notifications/message`, SEP-2575 `_meta["io.modelcontextprotocol/logLevel"]` | Both | Both | Both (`setLevel` on `2025-11-25`, `_meta.logLevel` on `2026-07-28`) | Strict RFC-5424 validation (`-32602`); `<server>` / `<server>/<logger>` on `session`, daemon `slog` only on `shared` |
| **Progress & Cancellation** | `notifications/progress`, `_meta.progressToken`, `notifications/cancelled` | Both | Both | Both | End-to-end across `tools/call`, `resources/read`, `prompts/get`, `completion/complete` & bidirectional calls |

### Content Primitives (Resources, Templates, Subscriptions, Prompts & Completions)

- **Resource & template URI namespacing (`mcp-hub://server/<server>/<rawURI>`):** `resources/list`, `resources/read`, and `resources/templates/list` prefix every upstream URI or RFC 6570 URI template (`mcp-hub://server/<server>/<rawURITemplate>`) with the lossless `mcp-hub://server/<server>/` namespace. Multiple servers exposing identical URIs (such as `file:///README.md`) stay isolated, RFC 6570 expressions (`{id}`, `{+path}`, `{?q,page}`, `{#frag}`) remain verbatim so clients can expand templates and pass the expanded URI straight to `resources/read`, and `<server>` is strictly validated without path normalization to block traversal or spoofed URIs. List endpoints support deterministic sorted aggregation with opaque base64 cursor pagination (`-32602` on invalid cursor).
- **`ResourceLink` & `EmbeddedResource` URI rewriting:** Tool results (`meta`, `passthrough`, and `POST /v1/tools/call`) and prompt responses (`prompts/get`) automatically rewrite upstream `ResourceLink.URI` and `EmbeddedResource.Resource.URI` values to `mcp-hub://server/<server>/<rawURI>` (while leaving `StructuredContent` unmodified). Clients can follow rewritten `ResourceLink` URIs directly via `resources/read`, including dynamic or unlisted URIs.
- **Resource subscriptions (`2025-11-25` & `2026-07-28`):** Bridges legacy `resources/subscribe` / `resources/unsubscribe`, `notifications/resources/updated`, and SEP-2575 `subscriptions/listen` + `notifications/subscriptions/acknowledged` through a ref-counted daemon subscription hub. Shared upstream subscriptions coalesce across subscribers, fan out rewritten hub URIs only to authorized sessions, automatically unsubscribe upstream on client disconnect (`hub stdio` EOF or Streamable HTTP `DELETE /mcp`), and immediately drop subscriptions on config reload or `hub untrust`. Upstream `notifications/resources/list_changed` and `notifications/prompts/list_changed` are also relayed across both protocol versions without emitting `notifications/tools/list_changed` in `meta` mode.
- **Prompts (`<server>__<prompt>`):** `prompts/list` aggregates namespaced `<server>__<prompt>` definitions with cursor pagination, and `prompts/get` forwards arguments to the owning upstream while rewriting any embedded or linked resource URIs in the returned messages.
- **Completions (`completion/complete`):** Routes `ref/prompt` (`<server>__<prompt>`) and `ref/resource` (`mcp-hub://server/<server>/<rawURITemplate>`) completion requests to the target upstream, returning an empty `values` list when the server does not advertise `completions`.
- **Cold catalog & zero idle processes (`meta` mode):** In `meta` mode, `resources/list`, `resources/templates/list`, and `prompts/list` serve cached metadata from `catalog.json` (lazily cold-syncing each server whose entry lacks it, because it is unindexed or legacy or only a tool call has listed it, or because it could not be listed, and immediately shutting down the temporary connection), leaving zero idle upstream processes until a live read, prompt get, completion, or subscription runs.

### Bidirectional & Operational Primitives (Roots, Sampling, Elicitation & Logging)

- **Roots (`roots/list`, `notifications/roots/list_changed`):** Bridges downstream workspace roots 1:1 to `scope = "session"` upstreams across both `2025-11-25` RPCs and `2026-07-28` MRTR. Downstream `AddRoots`/`RemoveRoots` updates propagate `notifications/roots/list_changed` to active session upstreams.
- **Sampling policy & security defaults (`sampling/createMessage`):** Supports both basic sampling and tool-enabled sampling (`Tools`, `tool_use`, `tool_result`) on `scope = "session"` upstreams, governed by `[policy.servers.<name>].sampling` > `[policy].default_sampling` > `"ask"`:
  - **`"ask"` (default):** Prompts interactive clients via MCP form elicitation (with server name, `max_tokens`, tool count, model hints, and bounded prompt preview) before spending LLM tokens. Declined prompts and non-eliciting clients fail closed without invoking the downstream LLM.
  - **`"allow"` / `"deny"`:** `"allow"` forwards sampling requests directly; `"deny"` strips the `sampling` capability advertised to that upstream and rejects any sampling attempt.
  - **Hard security invariant:** `includeContext: "allServers"` is **always blocked**, even when `sampling = "allow"`, to prevent cross-server prompt exfiltration. Repo-local `.mcp-hub.toml` files cannot define `[policy]` or set `sampling = "allow"`.
- **Upstream elicitation & anti-spoofing (`form`, `url`, `-32042`, `complete`):**
  - Bridges upstream `elicitation/create` (`form` and `url` modes) and `notifications/elicitation/complete` across `2025-11-25` push RPCs and `2026-07-28` HMAC-signed, single-use, session-bound `mrtr1.` continuations (bounded per session and canceled cleanly on disconnect).
  - Every upstream elicitation message (both `elicitation/create` and `-32042`) is unconditionally prefixed with `[mcp-hub: <server>] ` so an upstream cannot spoof a hub confirmation prompt or impersonate another server.
  - Every URL in `mode = "url"` requests and `-32042` `URLElicitationRequiredError` payloads is strictly validated to allow only `http://` or `https://` URLs with a non-empty host (rejecting `javascript:`, `file:`, `data:`, empty, or malformed URLs; bad `-32042` payloads fail closed as `-32603`).
  - **Two-stage confirmation:** When an upstream tool triggers both hub policy confirmation (`"ask"`) and upstream elicitation, hub policy confirmation (`v1.` on `2026-07-28`) runs first, followed by upstream elicitation (`mrtr1.` on `2026-07-28` or push on `2025-11-25`).
- **Logging (`logging/setLevel`, `notifications/message`, SEP-2575 `_meta.logLevel`):** Validates all 8 RFC-5424 levels (`debug`, `info`, `notice`, `warning`, `error`, `critical`, `alert`, `emergency`) and rejects invalid values with JSON-RPC `-32602` on both `logging/setLevel` and `_meta["io.modelcontextprotocol/logLevel"]`. Propagates log levels to existing and newly acquired `scope = "session"` upstreams and forwards `notifications/message` via a bounded non-blocking queue with `<server>` or `<server>/<logger>` logger namespacing.
- **Trust & profile isolation:** Every `resources/*`, `prompts/*`, `completion/complete`, subscription, roots, sampling, elicitation, and logging flow re-evaluates `--profile` filtering and `.mcp-hub.toml` SHA-256 trust; untrusted repo servers and out-of-profile servers never spawn.

### Server Scope Guarantees (`session` vs `shared`)

| Behavior | `scope = "session"` | `scope = "shared"` |
|---|---|---|
| **Process / connection sharing** | Dedicated per client session (`cwd` & allowlisted `env` isolated; reaped on disconnect) | Single shared instance reused across client sessions (no `env` forwarding on `stdio`) |
| **Tools, Resources, Templates, Subscriptions, Prompts, Completions** | Full support | Full support (subscriptions ref-counted & fan-out filtered per session) |
| **Roots (`roots/list`, `roots/list_changed`)** | Bridged 1:1 to owning client session | Strictly disabled (never advertised; prevents cross-session workspace leakage) |
| **Sampling (`sampling/createMessage`)** | Policy-governed (`allow`/`ask`/`deny`) 1:1 bridge | Strictly disabled (never advertised; prevents cross-session LLM billing/prompt leaks) |
| **Upstream Elicitation (`elicitation/create`, `complete`)** | Bridged 1:1 (`form`, `url`, `complete`) with `[mcp-hub: <server>] ` prefix | Strictly disabled (never advertised; prevents cross-session prompt injection) |
| **`-32042` `URLElicitationRequiredError`** | Passed through verbatim (`http(s)`-validated, `[mcp-hub: <server>] ` prefixed) | Passed through verbatim (`http(s)`-validated, `[mcp-hub: <server>] ` prefixed) — direct response error is 100% caller-attributed |
| **Logging (`logging/setLevel`, `_meta.logLevel`, `notifications/message`)** | Propagated to upstream; notifications forwarded to owning session as `<server>` / `<server>/<logger>` | `setLevel`/`_meta.logLevel` never sent; any upstream `notifications/message` events are sanitized and written to daemon `slog` (`hubd.log` / `stderr`) only — never forwarded to client sessions |

**A server that is down.** After a `shared` server fails to connect, the daemon waits before the next try, longer each time and at most 30 seconds (a `Retry-After` is waited out as far as that allows). A call in the pause fails at once with `server is down, not tried again for <time>: <why>`. `hub sync`, `hub login`, `hub logout`, a config reload and the start of a passthrough session end the pause. A refused sign-in (`401`/`403`) never waits, and a `session` server (the default for `stdio`) is started again for each try. Calls of one session that arrive while it starts share that try: it is started once, and they all get its connection or its failure.

**A server that could not be listed** keeps the tools, resources and prompts read before under the same settings: search still finds its tools, and a call says why it fails. The daemon that saw the failure shows `error` or `auth_required` for it in `hub tools` and `hub ls`, but goes on showing `running` and `indexed` where a client session still has a connection to a server that is down. The next daemon shows `idle` and `indexed` for a server whose lists were kept, until it has tried it. It is tried again once that failure is 30 seconds old, or at the first chance by a new daemon: by a search or `hub tools` where nothing of it is kept, and by a lookup by id or a listing of resources or prompts either way. A refused sign-in with lists kept is tried at each such lookup or listing. One search or listing waits 3 seconds at most for all such servers together. The reads go on, and a later one shows what they found.

## Progress & Cancellation Forwarding

Both `passthrough` and `meta` modes forward long-running request lifecycle signals end to end across `stdio` and `http` upstreams:

- **Progress notifications:** Downstream `_meta.progressToken` values (both string and numeric) on `tools/call`, `resources/read`, and `prompts/get` are mapped through unique upstream progress tokens and relayed back via `notifications/progress` without blocking the JSON-RPC read loop.
- **Cancellation:** Downstream `notifications/cancelled` cancels the in-flight upstream context and transmits `notifications/cancelled` to the upstream MCP server for `tools/call`, `resources/read`, `prompts/get`, `completion/complete`, and bidirectional calls.

## Choose which tools an agent sees

Two settings on a server in `config.toml` remove tools:

```toml
[servers.github]
only_tools = ["get_*", "search_*"]   # only these
hide_tools = ["get_secret_*"]        # all but these; wins over only_tools
```

A pattern is a tool name, in which `*` stands for any run of characters. Nothing else is special and letter case counts, so a server that renames `delete_repo` to `Delete_Repo` gets past `hide_tools = ["delete_*"]`; `only_tools` lets no new name through. A hidden tool is not listed, searched or advertised, and cannot be called: meta mode and `hub call` answer with the setting that hides it (`/v1/tools/call` answers `403` with `"code": "tool_hidden"`), and a passthrough session does not know it. Resources and prompts are not affected. An older version of `hub` refuses to start while `hide_tools` or `only_tools` is set, and names the key. A repository's `.mcp-hub.toml` sets these for its own servers only and cannot change yours.

```bash
hub tools                        # every tool: tier, and what hides it
hub tools github --json
hub tools hide github 'delete_*'
hub tools show github 'delete_*'
```

A passthrough session is offered the tools of the servers that work when it starts: a server that recovers later reaches new sessions, not open ones. A server the session does have is connected to again when the session next uses it or lists resources or prompts, and where it then lists other tools the session offers those and receives `notifications/tools/list_changed`. While it cannot be connected to again, those lists leave it out, the daemon's log says why, and the client is not told when it is back. `POST /v1/tools/list` gives each missing tool or server a `reason` with a `code` (`hidden` or `unusable` for a tool, or the server's status: `untrusted`, `auth_required`, `error`, `unindexed`). A pattern that matches no tool hides nothing, so it is named by `hub tools`, `hub ls`, `hub sync` and the daemon's log. `hide` and `show` rewrite `config.toml` as `hub add` does, and drop its comments. `hide` and `show` reload a running daemon, and open passthrough sessions receive `notifications/tools/list_changed`. A hand edit of the file takes effect as other hand edits do: on `POST /v1/reload`, which the commands that change the config send. A meta-mode session keeps the manifest it started with.

The daemon reads a server's lists again once they are 10 minutes old, the server has reported a change of its tools, its event stream was cut, or `hub sync` has found other lists than the daemon holds: the tools at the next use of the server, or when a passthrough session lists them, and prompts and resources when a session lists them. `POST /v1/tools/list` and `discover_tools` do not ask a server for them again and show what was read last. If a list cannot be read again and only the age made the lists old (a server busy with a long call, say), they stay in use and the server is asked again a minute later. In the other cases, or when the server wants a sign-in, a listing shows the lists held and a call fails, unless `hub sync` found only other prompts or resources. A listing waits 3 seconds at most, then shows the lists held. The next use or listing asks for the tools again; prompts and resources go on being read, and a later listing shows them.

A server is sent at most `max_inflight` calls at once (8 unless set), and further calls wait. The limit is per connection: calls still running on a lost or replaced one are not counted. When a waiting call gets its turn, the daemon sends it only if the server is still trusted and its connection is configured as before, and the tool is not hidden and is still what the call was allowed or approved as: the same definition and the same tier for the same reason, under the server's settings and `strict_destructive` as they are then. The policy's rules are not asked again. Otherwise the call is refused and not sent, and calling again decides anew. A change to another tool of the server does not stop it. In passthrough mode without a written rule, the tool is compared with what was listed when the call arrived.

In meta mode the instructions name each server's tools when the whole line stays within 2,000 characters, and say that the names come from the servers; a longer line gives the counts alone. A name with characters other than letters, digits, `_`, `-`, `.` and `/`, or longer than 48, is counted and not shown, because the line reaches a model's instructions.

## Meta-Mode (`hub stdio --mode meta`)

Meta-mode keeps client tool lists constant and LLM prompt prefixes cache-stable by advertising exactly **4 static tools** with `tools.listChanged = false` (while bridging all `v0.1.0` MCP protocol capabilities natively at zero extra tool-schema token cost) and embedding a frozen server manifest (`Servers: docs[2]: get_document, search_docs; fs[14]: create_directory, edit_file and 12 more; k8s[unindexed]; linear[auth_required]; project[untrusted]`) in `InitializeResult.Instructions`; `discover_tools.Description` carries the counts alone:

| Meta-Tool | Purpose |
|---|---|
| `discover_tools` | Identifier-aware BM25 search across tool names, servers, tags, parameter names, and descriptions; the beginnings of words and simple plurals match too (`query`, `server`, `server="*"`, `ids[]` full schema expansion, `limit`). Lazily cold-syncs `[unindexed]` servers on demand, and tries again those that could not be listed, without emitting `tools/list_changed`. |
| `call_read` | Executes `read`-tier upstream tools by `id`, **or** inspects cached oversized outputs by `result_id` using `select` (`gojq` expression) and/or byte `offset` + `max_bytes` without re-calling upstream. |
| `call_write` | Executes `write`-tier (non-destructive state-mutating) upstream tools by `id`. |
| `call_destructive` | Executes `destructive`-tier upstream tools by `id`, subject to `[policy]` and interactive confirmation. |

A call to a server that was never listed, here or through `/v1/tools/call`, starts it or connects to it once: the tool list is read on the connection the call is sent on, and the catalog gets the tools.

### Safety, Coercion & Output Guardrails

- **Strict tier separation & fail-safe destructive-verb escalation:** Explicit `destructiveHint: true` always takes precedence over `readOnlyHint: true`. Cross-tier calls (e.g., calling a `write` tool via `call_read`) are rejected with the required caller name before contacting upstream. For unannotated tools (`annotations` omitted or neither `readOnlyHint` nor `destructiveHint` set), any tool whose tokenized name contains a destructive verb (`delete`, `destroy`, `drop`, `remove`, `rm`, `purge`, `wipe`, `truncate`, `revoke`, `terminate`, `reset`, or `force`) automatically escalates to `destructive` even when `strict_destructive = false`, and is never suggested as a `read_only_overrides` candidate. Explicit annotations (`destructiveHint: false`, `readOnlyHint: true`) and matching SHA-256 `read_only_overrides` take precedence.
- **Per-server `strict_destructive` & hash-pinned `read_only_overrides`:** Unannotated tools without destructive verbs default to `write` (or `destructive` when global `[policy].strict_destructive = true` or per-server `[policy.servers.<name>].strict_destructive = true`, with per-server settings overriding the global default). You can pin audited tools as read-only using the exact 64-hex SHA-256 `definition_hash` emitted by `hub sync`. If an upstream mutates a tool definition (rug pull), both `hub sync` and call-time verification invalidate the override and fail safe.
- **Policy & unified MCP Elicitation:** Tool actions (`allow`, `ask`, `deny`) resolve in precedence order `[policy.tools]` > `[policy.servers.<name>]` > `[policy]` global defaults (`default_write = "allow"`, `default_destructive = "deny"`). Sampling actions resolve as `[policy.servers.<name>].sampling` > `[policy].default_sampling` > `"ask"`. For `"ask"`, `hub` issues an HMAC-signed confirmation prompt via MCP Elicitation across both `2025-11-25` and `2026-07-28` clients (composing cleanly with upstream `mrtr1.` elicitations). An approval works once, expires after five minutes, and fits only the session that was asked, the tool's definition at that time and the exact arguments; a daemon restart voids the ones still open. An approval that no longer fits is refused with the reason, and calling again asks again. `hub` also fails closed if the client lacks form-elicitation support (or on direct HTTP `POST /v1/tools/call`).
- **Which rules hold where:** meta mode, `/v1/tools/call` and `hub call` apply your rules and, where you wrote none, the built-in defaults. `passthrough` applies only the rules written in `config.toml`, so that without one the agent's own permission prompts decide. An older `hub` wrote `default_write = "allow"` and `default_destructive = "deny"` into `config.toml` whenever it rewrote the file; delete those lines if you did not mean them, then run `hub sync`.
- **Selective argument coercion:** Top-level parameters typed strictly as `object` or `array` (and not `string` or unions containing `string`) automatically unwrap stringified JSON payloads from LLMs without ever corrupting genuine string arguments.
- **Unlisted arguments:** A call naming a top-level argument that the tool's input schema does not list is sent unchanged, and the hub says so: the server may ignore the name. In meta mode an extra text block follows the server's content, `/v1/tools/call` returns `unlisted_arguments` and `argument_note`, `hub call` prints the note to stderr, and a confirmation prompt includes it. Passthrough mode adds nothing. A name differing from a listed one only in letter case, `_` or `-` is noted with the listed name, and a schema that may allow other names (`additionalProperties` `true` or a schema, `patternProperties`, `$ref`, `allOf`/`anyOf`/`oneOf`, no `properties`) gets no note.
- **Multimodal-preserving output guardrails & `result_id` slicing:** Non-text MCP blocks (`image`, `audio`, resource links, embedded resources) pass through untouched. Oversized text/JSON outputs exceeding `max_output_bytes` are cached in an in-memory TTL LRU cache and replaced with a preview, a compact JSON `Shape:` skeleton, and a `result_id` hint for follow-up `call_read(result_id=..., select="<jq>")` or `call_read(result_id=..., offset=..., max_bytes=...)` inspection. `IsError: true` responses are head+tail capped to `max_error_bytes`.

## Configuration (`~/.config/mcp-hub/config.toml`)

A running daemon does not read a hand edit of `[policy]` by itself: run `hub sync` after it.

```toml
# Optional loopback-only Streamable HTTP /mcp listener (omitted/empty = disabled)
[daemon]
listen = "127.0.0.1:8787"

[policy]
default_write = "allow"
default_destructive = "deny"
default_sampling = "ask"   # "allow" | "ask" (default) | "deny"
strict_destructive = false
max_output_bytes = 16384
max_error_bytes = 32768
result_cache_ttl = "10m"

[policy.servers.fs]
sampling = "allow"         # allow LLM sampling for trusted session server (allServers still blocked)

[policy.servers.k8s]
default_write = "ask"
default_destructive = "ask"
sampling = "deny"          # explicitly forbid sampling on k8s
strict_destructive = true

[policy.tools]
"k8s__delete_namespace" = "deny"
"docs__rebuild_index" = "allow"

[servers.fs]
transport = "stdio"
command = "npx"
args = ["-y", "@modelcontextprotocol/server-filesystem", "."]
scope = "session"
env = ["PROJECT_TOKEN"]
max_inflight = 8
hide_tools = ["delete_*"]   # see "Choose which tools an agent sees"

[servers.docs]
transport = "stdio"
command = "/usr/local/bin/docs-mcp"
scope = "shared"
tags = ["reference"]
max_inflight = 4

[[servers.docs.read_only_overrides]]
tool = "get_document"
definition_hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

[servers.sentry]
transport = "http"
url = "https://mcp.sentry.io/mcp"
auth = "bearer"
auth_env = "SENTRY_AUTH_TOKEN"
scope = "shared"

[servers.linear]
transport = "http"
url = "https://mcp.linear.app/mcp"
auth = "oauth"
scope = "shared"

[servers.k8s]
transport = "stdio"
command = "/usr/local/bin/k8s-mcp"
scope = "session"
profiles = ["ops"]
env = ["KUBECONFIG"]
```

### Environment Allowlist Rule

- `env` and `auth_env` entries must contain **variable names only** (`^[A-Za-z_][A-Za-z0-9_]*$`). Entries containing `=` are rejected without echoing the secret so plaintext secrets are never stored in `config.toml`.
- Stdio upstreams receive a minimal safe baseline environment (`PATH`, `HOME`, `TMPDIR`, locale/XDG/TLS vars; on Windows also the system and profile variables programs need to start, such as `SystemRoot`, `PATHEXT` and `USERPROFILE`). For `session`-scoped stdio servers only, variables named in `env` are resolved from the daemon's environment at spawn time; `scope = "shared"` stdio servers and all `http` servers forbid `env`.
- `auth_env` is used only on `transport = "http"` with `auth = "bearer"` and is allowed on both `shared` and `session` scopes.

### Profile Matching Semantics

- Servers with no `profiles` configured are active in the default session (no `--profile`) **and** in every named profile.
- Servers with one or more `profiles` are excluded from the default session and active only when the requested `--profile` matches one of their entries.
- `hub ls` without `--profile` lists all configured servers; `hub ls --profile <name>` applies the same matching rule.

## Example MCP Client Configuration

Point your MCP client (e.g., Claude Code, Cursor, or Codex) at `hub stdio --mode meta` (or `--mode passthrough`, the default):

```json
{
  "mcpServers": {
    "hub": {
      "command": "/path/to/bin/hub",
      "args": ["stdio", "--mode", "meta"]
    }
  }
}
```

Pass `--profile <name>` in `args` to expose profile-specific servers for a particular workspace or workflow.

Or, when the loopback Streamable HTTP listener is enabled (`hub daemon --listen 127.0.0.1:8787` or `[daemon] listen = "127.0.0.1:8787"`), point an HTTP-capable MCP client at `/mcp` with the bearer token from `$RUNTIME_DIR/http.token`:

```json
{
  "mcpServers": {
    "hub": {
      "type": "http",
      "url": "http://127.0.0.1:8787/mcp?mode=meta",
      "headers": {
        "Authorization": "Bearer <contents-of-$RUNTIME_DIR/http.token>"
      }
    }
  }
}
```

Append `&mode=passthrough`, `&profile=<name>`, or `&cwd=<path>` (or pass `X-Hub-Mode`, `X-Hub-Profile`, `X-Hub-Cwd` headers) to customize session mode, profile filtering, or repo-local `.mcp-hub.toml` resolution.

## TypeScript & Python SDKs

Zero-dependency local clients talk directly to the running daemon over `$RUNTIME_DIR/api.sock`:

### TypeScript / Node.js (`sdk/ts`, `@mcp-hub/client`)

```ts
import { connectHub, HubError } from "./sdk/ts/index.mjs";

const hub = await connectHub({ cwd: process.cwd() });
const found = await hub.discover({ query: "list issues", limit: 5 });
const res = await hub.call({ id: "linear__list_issues", args: { limit: 5 } });
if (res.result_id) {
  const slice = await hub.getResult(res.result_id, { select: ".items[0:3]" });
  console.log(slice.content);
}
```

### Python 3.10+ (`sdk/py`, `mcp_hub`)

```python
from mcp_hub import HubError, connect_hub

with connect_hub(cwd=".") as hub:
    found = hub.discover(query="list issues", limit=5)
    res = hub.call("linear__list_issues", {"limit": 5})
    if res.get("result_id"):
        sliced = hub.get_result(res["result_id"], select=".items[0:3]")
        print(sliced["content"])
```

Both SDKs raise `HubError` on non-200 daemon responses with `authRequired`/`auth_required` (`401`) and `policyDenied`/`policy_denied` (`403`) helpers.

## Development

```bash
make fmt      # Format Go source files with gofmt and goimports via golangci-lint
make lint     # Verify go.mod/go.sum tidiness and run golangci-lint
make test     # Run all tests with -race and enforce >= 85.0% total coverage
make build    # Build bin/hub and all packages
make smoke    # Run real-binary CLI smoke regression suite against bin/hub
make test-sdk # Run TypeScript and Python SDK tests against bin/hub
make clean    # Remove bin/ and coverage.out
```

## License

mcp-hub, including the TypeScript and Python SDKs, is licensed under the [Apache License 2.0](LICENSE).
