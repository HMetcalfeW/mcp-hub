"""Stdlib-only AF_UNIX HTTP/1.1 client for the local mcp-hub daemon."""

from __future__ import annotations

import http.client
import json
import math
import os
import socket
import sys
import tempfile
import time
import urllib.parse
from collections.abc import Mapping, Sequence
from http import HTTPStatus
from typing import Any

APP_DIR_NAME = "mcp-hub"
SOCKET_FILE_NAME = "api.sock"
ENV_RUNTIME_DIR = "MCP_HUB_RUNTIME_DIR"
DEFAULT_TIMEOUT = 30.0
DEFAULT_MAX_RESPONSE_BYTES = 4 * 1024 * 1024
_READ_CHUNK_BYTES = 65536


class HubError(Exception):
    """Error raised when a request to the mcp-hub daemon fails."""

    def __init__(
        self,
        message: str,
        *,
        status: int = 0,
        method: str = "",
        path: str = "",
        body: Any = None,
    ) -> None:
        super().__init__(message)
        self.status: int = status
        self.method: str = method
        self.path: str = path
        self.auth_required: bool = status == 401
        self.policy_denied: bool = status == 403
        self.body: Any = body


class _ResponseTooLargeError(Exception):
    """Internal sentinel raised when a response exceeds max_response_bytes."""

    def __init__(self, max_bytes: int) -> None:
        super().__init__(f"response exceeded {max_bytes} bytes")
        self.max_bytes = max_bytes


def resolve_runtime_dir(
    env: Mapping[str, str] | None = None,
    *,
    platform: str | None = None,
    home: str | None = None,
    tmpdir: str | None = None,
    uid: int | None = None,
) -> str:
    """Resolve the mcp-hub runtime directory matching internal/config/paths.go.

    Precedence:
      1. MCP_HUB_RUNTIME_DIR
      2. $XDG_RUNTIME_DIR/mcp-hub
      3. ~/Library/Caches/mcp-hub (darwin)
      4. $TMPDIR/mcp-hub-<uid> (other POSIX platforms)
    """
    environ = os.environ if env is None else env

    override = (environ.get(ENV_RUNTIME_DIR) or "").strip()
    if override:
        return os.path.normpath(override)

    xdg = (environ.get("XDG_RUNTIME_DIR") or "").strip()
    if xdg:
        return os.path.normpath(os.path.join(xdg, APP_DIR_NAME))

    plat = (sys.platform if platform is None else platform).lower()
    if plat == "darwin":
        home_dir = _resolve_home_dir(environ, home)
        return os.path.normpath(os.path.join(home_dir, "Library", "Caches", APP_DIR_NAME))

    tmp_dir = _resolve_tmp_dir(environ, tmpdir)
    user_id = uid if uid is not None else (os.getuid() if hasattr(os, "getuid") else 0)
    return os.path.normpath(os.path.join(tmp_dir, f"{APP_DIR_NAME}-{user_id}"))


def resolve_socket_path(
    socket_path: str | None = None,
    runtime_dir: str | None = None,
    env: Mapping[str, str] | None = None,
    *,
    platform: str | None = None,
    home: str | None = None,
    tmpdir: str | None = None,
    uid: int | None = None,
) -> str:
    """Resolve the daemon Unix domain socket path (api.sock)."""
    if socket_path is not None and socket_path.strip():
        return os.path.normpath(socket_path.strip())
    if runtime_dir is not None and runtime_dir.strip():
        return os.path.normpath(os.path.join(runtime_dir.strip(), SOCKET_FILE_NAME))
    resolved_dir = resolve_runtime_dir(
        env,
        platform=platform,
        home=home,
        tmpdir=tmpdir,
        uid=uid,
    )
    return os.path.normpath(os.path.join(resolved_dir, SOCKET_FILE_NAME))


def _resolve_home_dir(environ: Mapping[str, str], home: str | None) -> str:
    if home is not None:
        cleaned = home.strip()
        if not cleaned:
            raise ValueError("home directory must not be empty")
        return cleaned
    env_home = (environ.get("HOME") or "").strip()
    if env_home:
        return env_home
    expanded = os.path.expanduser("~")
    if not expanded or expanded == "~":
        raise OSError("cannot resolve home directory")
    return expanded


def _resolve_tmp_dir(environ: Mapping[str, str], tmpdir: str | None) -> str:
    if tmpdir is not None:
        cleaned = tmpdir.strip()
        if not cleaned:
            raise ValueError("tmpdir must not be empty")
        return cleaned
    env_tmp = (environ.get("TMPDIR") or "").strip()
    if env_tmp:
        return env_tmp
    return tempfile.gettempdir()


def _validate_timeout(timeout: float) -> float:
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise ValueError("timeout must be a positive finite number")
    val = float(timeout)
    if not math.isfinite(val) or val <= 0:
        raise ValueError("timeout must be a positive finite number")
    return val


def _validate_positive_int(value: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _validate_non_negative_int(value: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return value


def _read_bounded(
    resp: http.client.HTTPResponse,
    conn: _UnixHTTPConnection,
    max_bytes: int,
    deadline: float,
) -> bytes:
    chunks: list[bytes] = []
    total = 0
    remaining = max_bytes + 1
    while remaining > 0:
        conn.tighten_timeout(deadline)
        chunk = resp.read(min(remaining, _READ_CHUNK_BYTES))
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise _ResponseTooLargeError(max_bytes)
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _decode_error_body(raw_body: bytes) -> tuple[str, Any]:
    raw_text = raw_body.decode("utf-8", errors="replace")
    stripped = raw_text.strip()
    if not stripped:
        return "empty error response", None
    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError:
        return stripped, raw_text
    if isinstance(parsed, dict):
        err_msg = parsed.get("error")
        if isinstance(err_msg, str) and err_msg.strip():
            return err_msg, parsed
    return stripped, parsed


def _decode_json_object(raw_body: bytes, method: str, path: str) -> dict[str, Any]:
    raw_text = raw_body.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise HubError(
            f"decode response {method} {path}: {exc}",
            status=0,
            method=method,
            path=path,
            body=raw_text,
        ) from exc
    if not isinstance(parsed, dict):
        raise HubError(
            f"decode response {method} {path}: expected JSON object, got {type(parsed).__name__}",
            status=0,
            method=method,
            path=path,
            body=parsed,
        )
    return parsed


class _UnixHTTPConnection(http.client.HTTPConnection):
    """HTTP/1.1 connection over a local AF_UNIX stream socket."""

    def __init__(self, socket_path: str, timeout: float | None = None) -> None:
        super().__init__("unix", timeout=timeout)
        self._socket_path = socket_path
        self._raw_sock: socket.socket | None = None

    def connect(self) -> None:
        if not hasattr(socket, "AF_UNIX"):
            raise OSError("AF_UNIX sockets are not supported on this platform")
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            if self.timeout is not None:
                sock.settimeout(self.timeout)
            sock.connect(self._socket_path)
        except Exception:
            sock.close()
            raise
        self.sock = sock
        self._raw_sock = sock

    def tighten_timeout(self, deadline: float) -> None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("request timed out")
        # HTTPConnection.getresponse() detaches self.sock when Connection: close
        # transfers ownership to resp.fp, so fall back to the live socket handle.
        sock = self.sock or self._raw_sock
        if sock is not None and sock.fileno() != -1:
            sock.settimeout(remaining)

    def clear_raw_sock(self) -> None:
        self._raw_sock = None


class HubClient:
    """Synchronous HTTP/1.1 client over the local mcp-hub Unix domain socket."""

    socket_path: str

    def __init__(
        self,
        *,
        socket_path: str | None = None,
        runtime_dir: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        cwd: str | None = None,
        profile: str | None = None,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    ) -> None:
        self.socket_path = resolve_socket_path(
            socket_path=socket_path,
            runtime_dir=runtime_dir,
            env=env,
        )
        self._timeout = _validate_timeout(timeout)
        self._max_response_bytes = _validate_positive_int(
            max_response_bytes,
            "max_response_bytes",
        )
        self._cwd = cwd.strip() if cwd is not None and cwd.strip() else None
        self._profile = profile.strip() if profile is not None and profile.strip() else None
        self._closed = False

    def __enter__(self) -> HubClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Mark the client closed. Each request already closes its UDS socket."""
        self._closed = True

    def health(self, *, timeout: float | None = None) -> dict[str, Any]:
        """Call GET /v1/health on the daemon."""
        return self._request("GET", "/v1/health", timeout=timeout)

    def servers(
        self,
        *,
        profile: str | None = None,
        cwd: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Call GET /v1/servers with optional profile and cwd query parameters."""
        params: dict[str, str] = {}
        eff_profile = self._resolve_optional(profile, self._profile)
        eff_cwd = self._resolve_optional(cwd, self._cwd)
        if eff_profile is not None:
            params["profile"] = eff_profile
        if eff_cwd is not None:
            params["cwd"] = eff_cwd
        path = "/v1/servers"
        if params:
            path = f"{path}?{urllib.parse.urlencode(params)}"
        return self._request("GET", path, timeout=timeout)

    def sync(
        self,
        *,
        server: str | None = None,
        cwd: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Call POST /v1/sync to cold-sync configured servers into catalog.json."""
        payload: dict[str, Any] = {}
        if server is not None and server.strip():
            payload["server"] = server.strip()
        eff_cwd = self._resolve_optional(cwd, self._cwd)
        if eff_cwd is not None:
            payload["cwd"] = eff_cwd
        return self._request("POST", "/v1/sync", payload=payload, timeout=timeout)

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
    ) -> dict[str, Any]:
        """Call POST /v1/tools/discover to search tools, list servers, or expand schemas."""
        if limit is not None:
            _validate_non_negative_int(limit, "limit")
        if ids is not None and isinstance(ids, (str, bytes)):
            raise TypeError("ids must be a sequence of tool ID strings")

        payload: dict[str, Any] = {}
        if query is not None and query.strip():
            payload["query"] = query
        if server is not None and server.strip():
            payload["server"] = server.strip()
        if ids:
            payload["ids"] = list(ids)
        if limit is not None and limit > 0:
            payload["limit"] = limit
        eff_profile = self._resolve_optional(profile, self._profile)
        eff_cwd = self._resolve_optional(cwd, self._cwd)
        if eff_profile is not None:
            payload["profile"] = eff_profile
        if eff_cwd is not None:
            payload["cwd"] = eff_cwd
        return self._request("POST", "/v1/tools/discover", payload=payload, timeout=timeout)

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
    ) -> dict[str, Any]:
        """Call POST /v1/tools/call to execute an upstream tool."""
        if not isinstance(tool_id, str) or not tool_id.strip():
            raise ValueError("tool_id is required")
        if args is not None and not isinstance(args, Mapping):
            raise ValueError("args must be a mapping")
        if max_bytes is not None:
            _validate_non_negative_int(max_bytes, "max_bytes")

        payload: dict[str, Any] = {"id": tool_id.strip()}
        if args is not None:
            payload["args"] = dict(args)
        if tier is not None and tier.strip():
            payload["tier"] = tier.strip()
        if max_bytes is not None and max_bytes > 0:
            payload["max_bytes"] = max_bytes
        eff_profile = self._resolve_optional(profile, self._profile)
        eff_cwd = self._resolve_optional(cwd, self._cwd)
        if eff_profile is not None:
            payload["profile"] = eff_profile
        if eff_cwd is not None:
            payload["cwd"] = eff_cwd
        return self._request("POST", "/v1/tools/call", payload=payload, timeout=timeout)

    def get_result(
        self,
        result_id: str,
        *,
        select: str | None = None,
        offset: int | None = None,
        max_bytes: int | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Call GET /v1/results/{id} to slice or filter a cached oversized tool output."""
        if not isinstance(result_id, str) or not result_id.strip():
            raise ValueError("result_id is required")
        if offset is not None:
            _validate_non_negative_int(offset, "offset")
        if max_bytes is not None:
            _validate_non_negative_int(max_bytes, "max_bytes")

        encoded_id = urllib.parse.quote(result_id.strip(), safe="")
        path = f"/v1/results/{encoded_id}"
        params: dict[str, str] = {}
        if select:
            params["select"] = select
        if offset is not None:
            params["offset"] = str(offset)
        if max_bytes is not None:
            params["max_bytes"] = str(max_bytes)
        if params:
            path = f"{path}?{urllib.parse.urlencode(params)}"
        return self._request("GET", path, timeout=timeout)

    def reload(self, *, timeout: float | None = None) -> dict[str, Any]:
        """Call POST /v1/reload to reload daemon configuration and catalog from disk."""
        return self._request("POST", "/v1/reload", timeout=timeout)

    @staticmethod
    def _resolve_optional(value: str | None, default: str | None) -> str | None:
        effective = default if value is None else value
        if effective is None:
            return None
        stripped = effective.strip()
        return stripped or None

    def _request(
        self,
        method: str,
        path: str,
        *,
        payload: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        if self._closed:
            raise HubError("client is closed", status=0, method=method, path=path)

        effective_timeout = self._timeout if timeout is None else _validate_timeout(timeout)
        headers: dict[str, str] = {"Connection": "close"}
        body_bytes: bytes | None = None
        if payload is not None:
            body_bytes = json.dumps(payload, allow_nan=False).encode("utf-8")
            headers["Content-Type"] = "application/json"

        status, raw_body = self._send_unix_http(
            method,
            path,
            body_bytes=body_bytes,
            headers=headers,
            timeout=effective_timeout,
        )
        if status != HTTPStatus.OK:
            detail, err_body = _decode_error_body(raw_body)
            raise HubError(
                f"{method} {path} failed (status {status}): {detail}",
                status=status,
                method=method,
                path=path,
                body=err_body,
            )
        return _decode_json_object(raw_body, method, path)

    def _send_unix_http(
        self,
        method: str,
        path: str,
        *,
        body_bytes: bytes | None,
        headers: dict[str, str],
        timeout: float,
    ) -> tuple[int, bytes]:
        # Each call opens a fresh Connection: close UDS socket and closes both
        # response and connection in finally so zero idle FDs ever leak.
        deadline = time.monotonic() + timeout
        conn = _UnixHTTPConnection(self.socket_path, timeout=timeout)
        resp: http.client.HTTPResponse | None = None
        try:
            conn.request(method, path, body=body_bytes, headers=headers)
            conn.tighten_timeout(deadline)
            resp = conn.getresponse()
            raw_body = _read_bounded(resp, conn, self._max_response_bytes, deadline)
            return resp.status, raw_body
        except _ResponseTooLargeError as exc:
            raise HubError(
                f"response for {method} {path} exceeded {exc.max_bytes} byte limit",
                status=0,
                method=method,
                path=path,
            ) from exc
        except (OSError, http.client.HTTPException) as exc:
            raise HubError(
                f"request {method} {path} failed: {exc}",
                status=0,
                method=method,
                path=path,
            ) from exc
        finally:
            if resp is not None:
                resp.close()
            conn.close()
            conn.clear_raw_sock()


def connect_hub(
    *,
    socket_path: str | None = None,
    runtime_dir: str | None = None,
    env: Mapping[str, str] | None = None,
    timeout: float = DEFAULT_TIMEOUT,
    cwd: str | None = None,
    profile: str | None = None,
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    verify: bool = True,
) -> HubClient:
    """Create a HubClient and optionally verify connectivity via GET /v1/health."""
    client = HubClient(
        socket_path=socket_path,
        runtime_dir=runtime_dir,
        env=env,
        timeout=timeout,
        cwd=cwd,
        profile=profile,
        max_response_bytes=max_response_bytes,
    )
    if verify:
        try:
            client.health()
        except Exception:
            client.close()
            raise
    return client
