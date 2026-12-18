# `mcp_hub` — Zero-Dependency Python SDK for `mcp-hub`

Lightweight, typed Python 3.10+ client for talking directly to a running local `mcp-hub` daemon over its Unix domain socket (`api.sock`) using only the Python standard library (`http.client`, `socket`, `json`, `urllib.parse`).

- **Zero third-party runtime or test dependencies**
- **PEP 561 typed** (`py.typed`)
- **Leak-free UDS connections:** every request uses a fresh `AF_UNIX` connection with `Connection: close` and closes it deterministically in `finally`

## Installation

Install locally from the repository:

```bash
pip install -e sdk/py
```

Or import directly with `PYTHONPATH`:

```bash
PYTHONPATH=sdk/py python3 -c "import mcp_hub; print(mcp_hub.resolve_socket_path())"
```

## Quickstart

```python
from mcp_hub import HubError, connect_hub

with connect_hub(cwd=".") as hub:
    # Verify daemon health and inspect configured servers
    info = hub.health()
    servers = hub.servers()

    # Cold-sync and discover tools
    hub.sync()
    found = hub.discover(query="list issues", limit=5)

    # Call a tool and slice oversized results without re-calling upstream
    try:
        res = hub.call("linear__list_issues", {"limit": 5})
    except HubError as exc:
        if exc.auth_required:
            print(f"Authentication required: {exc}")
        elif exc.policy_denied:
            print(f"Blocked by policy: {exc}")
        else:
            raise
    else:
        if res.get("result_id"):
            sliced = hub.get_result(res["result_id"], select=".items[0:3]")
            print(sliced["content"])
```

## API Overview

- `resolve_runtime_dir(env=None, *, platform=None, home=None, tmpdir=None, uid=None) -> str`
  Mirrors `internal/config/paths.go` precedence:
  1. `MCP_HUB_RUNTIME_DIR`
  2. `$XDG_RUNTIME_DIR/mcp-hub`
  3. `~/Library/Caches/mcp-hub` on macOS (`darwin`)
  4. `$TMPDIR/mcp-hub-<uid>` on other POSIX platforms
- `resolve_socket_path(socket_path=None, runtime_dir=None, env=None, ...) -> str`
  Resolves an explicit socket path, `<runtime_dir>/api.sock`, or `<resolve_runtime_dir()>/api.sock`.
- `connect_hub(*, socket_path=None, runtime_dir=None, env=None, timeout=30.0, cwd=None, profile=None, max_response_bytes=4*1024*1024, verify=True) -> HubClient`
  Constructs a `HubClient` and verifies `GET /v1/health` when `verify=True`.
- `HubClient`: context manager (`with HubClient(...) as hub:`) exposing:
  - `health(*, timeout=None)` — `GET /v1/health`
  - `servers(*, profile=None, cwd=None, timeout=None)` — `GET /v1/servers`
  - `sync(*, server=None, cwd=None, timeout=None)` — `POST /v1/sync`
  - `discover(*, query=None, server=None, ids=None, limit=None, profile=None, cwd=None, timeout=None)` — `POST /v1/tools/discover`
  - `call(tool_id, args=None, *, tier=None, max_bytes=None, profile=None, cwd=None, timeout=None)` — `POST /v1/tools/call`
  - `get_result(result_id, *, select=None, offset=None, max_bytes=None, timeout=None)` — `GET /v1/results/{id}`
  - `reload(*, timeout=None)` — `POST /v1/reload`
  - `close()`
- `HubError(Exception)`: exposes `.status` (`0` on transport/decode errors), `.method`, `.path`, `.auth_required` (`status == 401`), `.policy_denied` (`status == 403`), and `.body`.

`cwd` defaults to `None` unless passed to `HubClient` / `connect_hub` or per call, so library callers do not implicitly pick up unrelated repo-local `.mcp-hub.toml` files.

## Running Tests

From the repository root (after `make build`):

```bash
HUB_BIN="$(pwd)/bin/hub" PYTHONPATH="$(pwd)/sdk/py" python3 -m unittest discover -s sdk/py/tests -v
```
