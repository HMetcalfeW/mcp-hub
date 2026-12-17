# mcp-hub

`mcp-hub` is a single-binary local Model Context Protocol (MCP) multiplexer (`hub`) backed by an auto-started Unix-domain-socket daemon. It manages local `stdio` upstream MCP servers and exposes them to MCP clients in either `passthrough` mode (`<server>__<tool>`) or four-tool `meta` mode backed by a cold-synced `catalog.json` index, tiered policy enforcement, MCP Elicitation confirmation, and bounded `result_id` output slicing.

## Architecture

```text
MCP Client (Claude Code / Cursor / Codex)
     │  stdin / stdout (MCP JSON-RPC: 2025-11-25 or 2026-07-28)
     ▼
hub stdio [--mode passthrough|meta] [--profile <name>]
     │  1. Ensures local daemon is running via flock on hubd.lock
     │  2. Upgrades HTTP/1.1 GET /v1/mcp (Upgrade: mcp-jsonrpc, X-Hub-Mode)
     ▼
$RUNTIME_DIR/api.sock (0600 inside 0700 directory)
     │
     ▼
hub daemon
     ├── GET  /v1/health          Daemon version, PID, and uptime
     ├── GET  /v1/servers         Configured servers and pool status (?profile=)
     ├── POST /v1/reload          Atomic config.toml + catalog.json reload & shared eviction
     ├── POST /v1/sync            Cold-sync upstream schemas into catalog.json
     ├── POST /v1/tools/discover  Lazy cold sync + identifier-aware tool search
     ├── POST /v1/tools/call      Policy + selective coercion + output guardrails
     ├── GET  /v1/results/{id}    Slice cached oversized output (?select=&offset=&max_bytes=)
     └── GET  /v1/mcp             Per-client MCP server:
            ├── passthrough       Direct <server>__<tool> proxy (default)
            └── meta              4 static tools (discover_tools, call_read,
                                  call_write, call_destructive) with frozen manifest
            │
            ▼
      Upstream Stdio Pool & Guardrails
            ├── session scope     Per-client subprocess; inherits client cwd & allowlisted env;
            │                     process group (-pgid) terminated on client disconnect
            ├── shared scope      Single subprocess reused across sessions; isolated cwd/env;
            │                     empty client capabilities
            ├── catalog.json      Cold-synced tool schemas, SHA-256 definition hashes & drift checks
            └── guard             Policy, HMAC-bound MRTR elicitation, coercion & gojq ResultCache
```

### Runtime, Config & Cache Paths

| Purpose | Override Env Var | Default Location |
|---|---|---|
| Config file | `MCP_HUB_CONFIG` | `$XDG_CONFIG_HOME/mcp-hub/config.toml` or `~/.config/mcp-hub/config.toml` |
| Runtime dir (`api.sock`, `hubd.lock`, `hubd.log`) | `MCP_HUB_RUNTIME_DIR` | `$XDG_RUNTIME_DIR/mcp-hub`, `~/Library/Caches/mcp-hub` (macOS), or `$TMPDIR/mcp-hub-<uid>` |
| Cache dir (`catalog.json`, `0600` in `0700` dir) | `MCP_HUB_CACHE_DIR` | `$XDG_CACHE_HOME/mcp-hub`, `~/Library/Caches/mcp-hub` (macOS), or `~/.cache/mcp-hub` |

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

# Register a shared server reused across client sessions
hub add docs --scope shared --max-inflight 4 -- /path/to/docs-mcp

# Register a server scoped to specific profiles (name may appear before or after flags)
hub add --scope session --profile ops --tag infra k8s -- /path/to/k8s-mcp

# Cold-sync upstream tool definitions into catalog.json (spawns once, leaves zero idle processes)
hub sync
hub sync docs
hub sync --json

# List servers (queries running daemon, or reads config.toml offline with state=stopped)
hub ls
hub ls --profile ops
hub ls --json

# Remove a server (persists config and best-effort reloads running daemon)
hub rm k8s

# Bridge stdin/stdout to the local daemon (auto-starts `hub daemon` if needed)
hub stdio --mode passthrough
hub stdio --mode meta
hub stdio --mode meta --profile ops

# Run the daemon in the foreground (useful for debugging or service managers)
hub daemon --log-level info

# Print binary version
hub version
hub version --json
```

`hub sync` reports per-server tool counts broken down by safety tier (`READ/WRITE/DESTRUCTIVE`), flags tool definition changes or invalidated `read_only_overrides` under `DRIFT WARNINGS`, and prints copy-pasteable TOML snippets for candidate read-only tools. If any synced server fails, healthy servers are still saved to `catalog.json` and `hub sync` exits with status `1`.

## Meta-Mode (`hub stdio --mode meta`)

Meta-mode keeps client tool lists constant and LLM prompt prefixes cache-stable by advertising exactly **4 static tools** with `tools.listChanged = false` and embedding a frozen server manifest (`Servers: docs[4], fs[12], k8s[unindexed]`) in both `InitializeResult.Instructions` and `discover_tools.Description`:

| Meta-Tool | Purpose |
|---|---|
| `discover_tools` | Identifier-aware BM25 search across tool names, servers, tags, parameter names, and descriptions (`query`, `server`, `server="*"`, `ids[]` full schema expansion, `limit`). Lazily cold-syncs `[unindexed]` servers on demand without emitting `tools/list_changed`. |
| `call_read` | Executes `read`-tier upstream tools by `id`, **or** inspects cached oversized outputs by `result_id` using `select` (`gojq` expression) and/or byte `offset` + `max_bytes` without re-calling upstream. |
| `call_write` | Executes `write`-tier (non-destructive state-mutating) upstream tools by `id`. |
| `call_destructive` | Executes `destructive`-tier upstream tools by `id`, subject to `[policy]` and interactive confirmation. |

### Safety, Coercion & Output Guardrails

- **Strict tier separation & fail-safe classification:** Explicit `destructiveHint: true` always takes precedence over `readOnlyHint: true`. Cross-tier calls (e.g., calling a `write` tool via `call_read`) are rejected with the required caller name before contacting upstream.
- **Hash-pinned `read_only_overrides`:** Unannotated tools default to `write` (or `destructive` with `strict_destructive = true`). You can pin audited tools as read-only using the exact 64-hex SHA-256 `definition_hash` emitted by `hub sync`. If an upstream mutates a tool definition (rug pull), both `hub sync` and call-time verification invalidate the override and fail safe.
- **Policy & unified MCP Elicitation:** Actions (`allow`, `ask`, `deny`) resolve in precedence order `[policy.tools]` > `[policy.servers.<name>]` > `[policy]` global defaults (`default_write = "allow"`, `default_destructive = "deny"`). For `"ask"`, `hub` issues an HMAC-signed, single-use, argument-bound confirmation prompt via MCP Elicitation across both `2025-11-25` and `2026-07-28` clients, and fails closed if the client lacks form-elicitation support (or on direct HTTP `POST /v1/tools/call`).
- **Selective argument coercion:** Top-level parameters typed strictly as `object` or `array` (and not `string` or unions containing `string`) automatically unwrap stringified JSON payloads from LLMs without ever corrupting genuine string arguments.
- **Multimodal-preserving output guardrails & `result_id` slicing:** Non-text MCP blocks (`image`, `audio`, resource links, embedded resources) pass through untouched. Oversized text/JSON outputs exceeding `max_output_bytes` are cached in an in-memory TTL LRU cache and replaced with a preview, a compact JSON `Shape:` skeleton, and a `result_id` hint for follow-up `call_read(result_id=..., select="<jq>")` or `call_read(result_id=..., offset=..., max_bytes=...)` inspection. `IsError: true` responses are head+tail capped to `max_error_bytes`.

## Configuration (`~/.config/mcp-hub/config.toml`)

```toml
[policy]
default_write = "allow"
default_destructive = "deny"
strict_destructive = false
max_output_bytes = 16384
max_error_bytes = 32768
result_cache_ttl = "10m"

[policy.servers.k8s]
default_write = "ask"
default_destructive = "ask"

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

[servers.docs]
transport = "stdio"
command = "/usr/local/bin/docs-mcp"
scope = "shared"
tags = ["reference"]
max_inflight = 4

[[servers.docs.read_only_overrides]]
tool = "get_document"
definition_hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

[servers.k8s]
transport = "stdio"
command = "/usr/local/bin/k8s-mcp"
scope = "session"
profiles = ["ops"]
env = ["KUBECONFIG"]
```

### Environment Allowlist Rule

- `env` entries must contain **variable names only** (`^[A-Za-z_][A-Za-z0-9_]*$`). Entries containing `=` are rejected so plaintext secrets are never stored in `config.toml`.
- Upstreams receive a minimal safe baseline environment (`PATH`, `HOME`, `TMPDIR`, locale/XDG/TLS vars). For `session`-scoped servers only, variables named in `env` are resolved from the daemon's environment at spawn time.
- `scope = "shared"` forbids `env` entries to prevent leaking session secrets across clients.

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

## Development

```bash
make fmt    # Format Go source files with gofmt and goimports via golangci-lint
make lint   # Verify go.mod/go.sum tidiness and run golangci-lint
make test   # Run all tests with -race and enforce >= 85.0% total coverage
make build  # Build bin/hub and all packages
make clean  # Remove bin/ and coverage.out
```
