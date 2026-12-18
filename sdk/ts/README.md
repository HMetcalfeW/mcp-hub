# `@mcp-hub/client` — Zero-Dependency TypeScript / Node.js SDK

Thin local client for talking directly to the `mcp-hub` daemon over its Unix domain socket (`$RUNTIME_DIR/api.sock`) using Node.js built-ins only (`node:http`, `node:os`, `node:path`).

## Requirements

- Node.js 18+ (ESM)
- Running `mcp-hub` daemon (`hub daemon` or auto-started via `hub discover` / `hub stdio`)

## Quickstart

```ts
import { connectHub, HubError } from "./index.mjs";

const hub = await connectHub({ cwd: process.cwd() });

// Discover indexed tools or inspect a specific schema
const found = await hub.discover({ query: "list issues", limit: 5 });
console.log(found.matches);

// Call a tool
try {
  const res = await hub.call({
    id: "linear__list_issues",
    args: { limit: 5 },
  });

  // Inspect cached overflow payloads with jq or byte pagination
  if (res.result_id) {
    const slice = await hub.getResult(res.result_id, {
      select: ".items[0:3]",
      maxBytes: 4096,
    });
    console.log(slice.content);
  } else {
    console.log(res.content);
  }
} catch (err) {
  if (err instanceof HubError) {
    if (err.authRequired) {
      console.error("Authentication required:", err.message);
    } else if (err.policyDenied) {
      console.error("Blocked by policy or untrusted repo:", err.message);
    } else {
      console.error(`Hub API error (status ${err.status}):`, err.message);
    }
  }
  throw err;
}
```

## Socket Path Resolution

`resolveRuntimeDir(env?, opts?)` and `resolveSocketPath(opts?)` match `mcp-hub`'s Go path resolution:

1. Explicit `socketPath` option
2. Explicit `runtimeDir` option (`<runtimeDir>/api.sock`)
3. `MCP_HUB_RUNTIME_DIR`
4. `$XDG_RUNTIME_DIR/mcp-hub`
5. `~/Library/Caches/mcp-hub` on macOS (`darwin`), or `$TMPDIR/mcp-hub-<uid>` on other POSIX systems

## API Reference

- `connectHub(opts?)` — creates a `HubClient` and verifies connectivity via `health()` unless `verify: false`.
- `new HubClient(opts?)` — supports `socketPath`, `runtimeDir`, `env`, `timeoutMs` (default `30_000`), `maxResponseBytes` (default `4 MiB`), and optional default `cwd` / `profile` (unset by default so library callers do not implicitly load unrelated `.mcp-hub.toml` files).
- `client.health(opts?)` — `GET /v1/health`
- `client.servers(opts?)` — `GET /v1/servers` (`profile`, `cwd`)
- `client.sync(opts?)` — `POST /v1/sync` (`server`, `cwd`)
- `client.discover(opts?)` — `POST /v1/tools/discover` (`query`, `server`, `ids`, `limit`, `profile`, `cwd`)
- `client.call(opts)` — `POST /v1/tools/call` (`id`, `args`, `tier`, `maxBytes`, `profile`, `cwd`)
- `client.getResult(resultId, opts?)` — `GET /v1/results/{id}` (`select`, `offset`, `maxBytes`)
- `client.reload(opts?)` — `POST /v1/reload`
- `HubError` — thrown on non-200 HTTP responses (`status`, `method`, `path`, `authRequired`, `policyDenied`, `body`) and transport/timeout/abort/decode errors (`status === 0`).

Every request sends `Connection: close` with `agent: false` so idle sockets never keep the Node.js event loop alive, and honors both `timeoutMs` and `AbortSignal`.

## Testing

```bash
# Unit tests only (mock UDS HTTP server)
npm test

# Unit tests + live integration tests against a built bin/hub binary
HUB_BIN=../../bin/hub npm test
```
