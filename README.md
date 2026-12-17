# mcp-hub

`mcp-hub` is a single-binary local Model Context Protocol (MCP) multiplexer (`hub`) backed by an auto-started Unix-domain-socket daemon. It manages local `stdio` upstream MCP servers and proxies their tools in `passthrough` mode (`<server>__<tool>`) to MCP clients over standard input/output.

## Architecture (Milestone 1)

```text
MCP Client (Claude Code / Cursor / Codex)
     │  stdin / stdout (JSON-RPC)
     ▼
hub stdio [--mode passthrough] [--profile <name>]
     │  1. Ensures local daemon is running via flock on hubd.lock
     │  2. Upgrades HTTP/1.1 GET /v1/mcp (Upgrade: mcp-jsonrpc)
     ▼
$RUNTIME_DIR/api.sock (0600 inside 0700 directory)
     │
     ▼
hub daemon
     ├── GET  /v1/health   Daemon version, PID, and uptime
     ├── GET  /v1/servers  Configured servers and pool status (?profile=)
     ├── POST /v1/reload   Atomic config reload and changed shared eviction
     └── GET  /v1/mcp      Per-client passthrough MCP server
            │
            ▼
      Upstream Stdio Pool
            ├── session scope  Per-client subprocess; inherits client cwd and allowlisted env;
            │                  process group (-pgid) terminated on client disconnect
            └── shared scope   Single subprocess reused across sessions; isolated cwd/env;
                               empty client capabilities
```

### Runtime & Config Paths

| Purpose | Override Env Var | Default Location |
|---|---|---|
| Config file | `MCP_HUB_CONFIG` | `$XDG_CONFIG_HOME/mcp-hub/config.toml` or `~/.config/mcp-hub/config.toml` |
| Runtime dir (`api.sock`, `hubd.lock`, `hubd.log`) | `MCP_HUB_RUNTIME_DIR` | `$XDG_RUNTIME_DIR/mcp-hub`, `~/Library/Caches/mcp-hub` (macOS), or `$TMPDIR/mcp-hub-<uid>` |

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

# List servers (queries running daemon, or reads config.toml offline with state=stopped)
hub ls
hub ls --profile ops
hub ls --json

# Remove a server (persists config and best-effort reloads running daemon)
hub rm k8s

# Bridge stdin/stdout to the local daemon (auto-starts `hub daemon` if needed)
hub stdio --mode passthrough
hub stdio --mode passthrough --profile ops

# Run the daemon in the foreground (useful for debugging or service managers)
hub daemon --log-level info

# Print binary version
hub version
hub version --json
```

## Configuration (`~/.config/mcp-hub/config.toml`)

```toml
[policy]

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

Point your MCP client (e.g., Claude Code, Cursor, or Codex) at `hub stdio`:

```json
{
  "mcpServers": {
    "hub": {
      "command": "/path/to/bin/hub",
      "args": ["stdio", "--mode", "passthrough"]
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
