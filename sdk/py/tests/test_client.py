"""Unit and live-daemon integration tests for the zero-dependency mcp_hub SDK."""

from __future__ import annotations

import http.server
import json
import os
import pathlib
import shutil
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
from typing import Any, Callable

from mcp_hub import (
    HubClient,
    HubError,
    connect_hub,
    resolve_runtime_dir,
    resolve_socket_path,
)

# Inline zero-dependency MCP stdio mock server used by live bin/hub tests.
_MOCK_MCP_SERVER_SCRIPT = """\
import json
import sys

TOOLS = [
    {
        "name": "echo",
        "description": "Echo back a message payload.",
        "inputSchema": {
            "type": "object",
            "properties": {"message": {"type": "string"}},
        },
        "annotations": {
            "readOnlyHint": True,
            "idempotentHint": True,
            "destructiveHint": False,
            "openWorldHint": False,
        },
    },
    {
        "name": "big_payload",
        "description": "Return a >20 KiB JSON array to trigger result_id caching.",
        "inputSchema": {"type": "object", "properties": {}},
        "annotations": {
            "readOnlyHint": True,
            "idempotentHint": True,
            "destructiveHint": False,
            "openWorldHint": False,
        },
    },
    {
        "name": "danger_delete",
        "description": "Destructive delete operation blocked by default policy.",
        "inputSchema": {
            "type": "object",
            "properties": {"target": {"type": "string"}},
        },
        "annotations": {
            "readOnlyHint": False,
            "destructiveHint": True,
        },
    },
]


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\\n")
    sys.stdout.flush()


for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    msg = json.loads(line)
    if "id" not in msg:
        continue
    req_id = msg["id"]
    method = msg.get("method", "")
    params = msg.get("params") or {}

    if method == "initialize":
        proto = params.get("protocolVersion") or "2025-11-25"
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": proto,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "py-sdk-mock", "version": "1.0.0"},
            },
        })
    elif method == "ping":
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}})
    elif method == "tools/call":
        name = params.get("name", "")
        args = params.get("arguments") or {}
        if name == "echo":
            payload = {"echo": args.get("message", "")}
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(payload)}],
                    "structuredContent": payload,
                },
            })
        elif name == "big_payload":
            payload = {
                "items": [
                    {"index": i, "label": f"item-{i}", "pad": "x" * 120}
                    for i in range(180)
                ]
            }
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(payload)}],
                },
            })
        elif name == "danger_delete":
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": "deleted"}],
                },
            })
        else:
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "isError": True,
                    "content": [{"type": "text", "text": f"unknown tool: {name}"}],
                },
            })
    else:
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"method not found: {method}"},
        })
"""


class _ThreadingUnixHTTPServer(
    socketserver.ThreadingMixIn,
    socketserver.UnixStreamServer,
):
    daemon_threads = True


def _start_mock_uds_server(
    test_case: unittest.TestCase,
    handler: Callable[
        [str, str, dict[str, str], bytes],
        tuple[int, bytes, dict[str, str]],
    ],
) -> tuple[str, list[dict[str, Any]], threading.Event]:
    """Start a local AF_UNIX HTTP/1.1 mock server and register cleanup."""
    tmp_dir = tempfile.mkdtemp(prefix="mcphub-py-unit-", dir="/tmp")
    sock_path = os.path.join(tmp_dir, "api.sock")
    recorded: list[dict[str, Any]] = []
    record_lock = threading.Lock()
    stop_event = threading.Event()

    class _Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def address_string(self) -> str:
            return "unix"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _dispatch(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            hdrs = {k.lower(): v for k, v in self.headers.items()}
            with record_lock:
                recorded.append({
                    "method": self.command,
                    "path": self.path,
                    "headers": hdrs,
                    "body": body,
                })
            status, resp_body, resp_headers = handler(
                self.command,
                self.path,
                hdrs,
                body,
            )
            try:
                self.send_response(status)
                for key, val in resp_headers.items():
                    self.send_header(key, val)
                if "content-length" not in {k.lower() for k in resp_headers}:
                    self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if resp_body:
                    self.wfile.write(resp_body)
            except (BrokenPipeError, ConnectionResetError, OSError):
                # Expected when a client times out or aborts on oversized body.
                return

        def do_GET(self) -> None:
            self._dispatch()

        def do_POST(self) -> None:
            self._dispatch()

    server = _ThreadingUnixHTTPServer(sock_path, _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def _cleanup() -> None:
        stop_event.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        shutil.rmtree(tmp_dir, ignore_errors=False)

    test_case.addCleanup(_cleanup)
    return sock_path, recorded, stop_event


def _json_response(
    obj: Any,
    status: int = 200,
) -> tuple[int, bytes, dict[str, str]]:
    data = json.dumps(obj).encode("utf-8")
    return status, data, {"Content-Type": "application/json"}


def _resolve_hub_bin(test_case: unittest.TestCase) -> str:
    env_bin = os.environ.get("HUB_BIN", "").strip()
    if env_bin:
        if not os.path.isfile(env_bin) or not os.access(env_bin, os.X_OK):
            test_case.fail(f"HUB_BIN is set but not executable: {env_bin}")
        return env_bin
    default_bin = pathlib.Path(__file__).resolve().parents[3] / "bin" / "hub"
    if default_bin.is_file() and os.access(default_bin, os.X_OK):
        return str(default_bin)
    test_case.skipTest("hub binary not found; set HUB_BIN or run make build")
    return ""


class TestPathResolution(unittest.TestCase):
    """Verify exact Go internal/config/paths.go parity for runtime & socket paths."""

    def test_resolve_runtime_dir_precedence(self) -> None:
        cases = [
            (
                "MCP_HUB_RUNTIME_DIR wins over XDG_RUNTIME_DIR and defaults",
                {
                    "MCP_HUB_RUNTIME_DIR": "  /custom/runtime/dir/  ",
                    "XDG_RUNTIME_DIR": "/run/user/1000",
                },
                {"platform": "darwin", "home": "/Users/alice", "tmpdir": "/tmp", "uid": 501},
                "/custom/runtime/dir",
            ),
            (
                "whitespace-only MCP_HUB_RUNTIME_DIR falls through to XDG_RUNTIME_DIR",
                {
                    "MCP_HUB_RUNTIME_DIR": "   ",
                    "XDG_RUNTIME_DIR": "/run/user/1000/",
                },
                {"platform": "linux", "home": "/home/alice", "tmpdir": "/tmp", "uid": 1000},
                "/run/user/1000/mcp-hub",
            ),
            (
                "darwin default uses ~/Library/Caches/mcp-hub via home kwarg",
                {},
                {"platform": "darwin", "home": "/Users/alice", "tmpdir": "/tmp", "uid": 501},
                "/Users/alice/Library/Caches/mcp-hub",
            ),
            (
                "darwin default falls back to HOME in env mapping",
                {"HOME": "/Users/bob"},
                {"platform": "darwin", "tmpdir": "/tmp", "uid": 501},
                "/Users/bob/Library/Caches/mcp-hub",
            ),
            (
                "linux default uses $TMPDIR/mcp-hub-<uid> via kwargs",
                {},
                {"platform": "linux", "home": "/home/alice", "tmpdir": "/var/tmp/", "uid": 1000},
                "/var/tmp/mcp-hub-1000",
            ),
            (
                "linux default reads TMPDIR from env mapping",
                {"TMPDIR": "/custom/tmp"},
                {"platform": "linux", "uid": 42},
                "/custom/tmp/mcp-hub-42",
            ),
        ]
        for name, env, kwargs, expected in cases:
            with self.subTest(name):
                self.assertEqual(resolve_runtime_dir(env, **kwargs), expected)

    def test_resolve_runtime_dir_invalid_explicit_paths(self) -> None:
        with self.assertRaises(ValueError):
            resolve_runtime_dir({}, platform="darwin", home="   ")
        with self.assertRaises(ValueError):
            resolve_runtime_dir({}, platform="linux", tmpdir="   ", uid=1000)

    def test_resolve_runtime_dir_system_fallbacks(self) -> None:
        darwin_dir = resolve_runtime_dir({}, platform="darwin")
        self.assertTrue(darwin_dir.endswith(os.path.join("Library", "Caches", "mcp-hub")))
        linux_dir = resolve_runtime_dir({}, platform="linux", uid=777)
        self.assertTrue(linux_dir.endswith("mcp-hub-777"))

    def test_resolve_socket_path_precedence(self) -> None:
        self.assertEqual(
            resolve_socket_path("/custom/hub.sock", "/ignored/runtime", {"MCP_HUB_RUNTIME_DIR": "/ignored"}),
            "/custom/hub.sock",
        )
        self.assertEqual(
            resolve_socket_path(socket_path="  /custom/api.sock  ", runtime_dir="/ignored"),
            "/custom/api.sock",
        )
        self.assertEqual(
            resolve_socket_path(socket_path="   ", runtime_dir="/var/run/hub/"),
            "/var/run/hub/api.sock",
        )
        self.assertEqual(
            resolve_socket_path(
                env={"XDG_RUNTIME_DIR": "/run/user/500"},
                platform="linux",
            ),
            "/run/user/500/mcp-hub/api.sock",
        )
        self.assertEqual(
            resolve_socket_path(env={}, platform="darwin", home="/Users/dev"),
            "/Users/dev/Library/Caches/mcp-hub/api.sock",
        )


class TestHubClientMockUDS(unittest.TestCase):
    """Positive and negative unit tests against a local AF_UNIX mock HTTP server."""

    def test_all_endpoints_and_headers(self) -> None:
        def handler(
            method: str,
            path: str,
            headers: dict[str, str],
            body: bytes,
        ) -> tuple[int, bytes, dict[str, str]]:
            parsed = urllib.parse.urlsplit(path)
            if method == "GET" and parsed.path == "/v1/health":
                return _json_response({
                    "status": "ok",
                    "version": "1.2.3",
                    "pid": 999,
                    "uptime_seconds": 12,
                })
            if method == "GET" and parsed.path == "/v1/servers":
                qs = urllib.parse.parse_qs(parsed.query)
                return _json_response({
                    "servers": [{"name": "docs", "state": "idle"}],
                    "echo_query": qs,
                })
            if method == "POST" and parsed.path == "/v1/sync":
                return _json_response({
                    "synced_at": "2026-01-01T00:00:00Z",
                    "servers": [],
                    "failed": 0,
                    "echo_body": json.loads(body.decode("utf-8")),
                })
            if method == "POST" and parsed.path == "/v1/tools/discover":
                return _json_response({
                    "matches": [{"id": "docs__search", "tier": "read"}],
                    "total_matches": 1,
                    "echo_body": json.loads(body.decode("utf-8")),
                })
            if method == "POST" and parsed.path == "/v1/tools/call":
                return _json_response({
                    "tool_id": "docs__search",
                    "tier": "read",
                    "content": [{"type": "text", "text": "ok"}],
                    "structured_content": {"hits": 1},
                    "result_id": "res_abc123",
                    "echo_body": json.loads(body.decode("utf-8")),
                })
            if method == "GET" and parsed.path.startswith("/v1/results/"):
                return _json_response({
                    "result_id": urllib.parse.unquote(parsed.path[len("/v1/results/"):]),
                    "total_bytes": 100,
                    "offset": 10,
                    "returned_bytes": 20,
                    "truncated": True,
                    "next_offset": 30,
                    "content": "chunk",
                    "echo_path": parsed.path,
                    "echo_query": urllib.parse.parse_qs(parsed.query),
                })
            if method == "POST" and parsed.path == "/v1/reload":
                return _json_response({
                    "status": "ok",
                    "server_count": 2,
                    "evicted_shared": ["docs"],
                })
            return _json_response({"error": "not found"}, status=404)

        sock_path, recorded, _ = _start_mock_uds_server(self, handler)

        with connect_hub(socket_path=sock_path) as client:
            self.assertEqual(client.socket_path, sock_path)

            health = client.health()
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["version"], "1.2.3")

            srvs_default = client.servers()
            self.assertEqual(srvs_default["echo_query"], {})

            srvs = client.servers(profile="ops", cwd="/repo/dir")
            self.assertEqual(srvs["echo_query"], {"profile": ["ops"], "cwd": ["/repo/dir"]})

            synced = client.sync(server="docs", cwd="/repo/dir")
            self.assertEqual(synced["echo_body"], {"server": "docs", "cwd": "/repo/dir"})

            discovered = client.discover(
                query="search",
                server="docs",
                ids=["docs__search"],
                limit=5,
                profile="ops",
                cwd="/repo/dir",
            )
            self.assertEqual(
                discovered["echo_body"],
                {
                    "query": "search",
                    "server": "docs",
                    "ids": ["docs__search"],
                    "limit": 5,
                    "profile": "ops",
                    "cwd": "/repo/dir",
                },
            )

            called = client.call(
                "docs__search",
                {"q": "auth"},
                tier="read",
                max_bytes=2048,
                profile="ops",
                cwd="/repo/dir",
            )
            self.assertEqual(called["tool_id"], "docs__search")
            self.assertEqual(called["result_id"], "res_abc123")
            self.assertEqual(called["structured_content"], {"hits": 1})
            self.assertEqual(
                called["echo_body"],
                {
                    "id": "docs__search",
                    "args": {"q": "auth"},
                    "tier": "read",
                    "max_bytes": 2048,
                    "profile": "ops",
                    "cwd": "/repo/dir",
                },
            )

            sliced = client.get_result(
                "res/with space",
                select=".items[0]",
                offset=10,
                max_bytes=20,
            )
            self.assertEqual(sliced["echo_path"], "/v1/results/res%2Fwith%20space")
            self.assertEqual(
                sliced["echo_query"],
                {"select": [".items[0]"], "offset": ["10"], "max_bytes": ["20"]},
            )

            reloaded = client.reload()
            self.assertEqual(reloaded["status"], "ok")
            self.assertEqual(reloaded["server_count"], 2)
            self.assertEqual(reloaded["evicted_shared"], ["docs"])

        # Idempotent close after context exit and verification of Host + Connection headers.
        client.close()
        self.assertGreaterEqual(len(recorded), 8)
        for req in recorded:
            self.assertEqual(req["headers"].get("host"), "unix")
            self.assertEqual(req["headers"].get("connection"), "close")

        with self.assertRaises(HubError) as ctx:
            client.health()
        self.assertEqual(ctx.exception.status, 0)

    def test_default_cwd_profile_inheritance_and_override(self) -> None:
        def handler(
            method: str,
            path: str,
            _headers: dict[str, str],
            body: bytes,
        ) -> tuple[int, bytes, dict[str, str]]:
            parsed = urllib.parse.urlsplit(path)
            if method == "GET" and parsed.path == "/v1/servers":
                return _json_response({"query": urllib.parse.parse_qs(parsed.query)})
            return _json_response({"body": json.loads(body.decode("utf-8")) if body else {}})

        sock_path, recorded, _ = _start_mock_uds_server(self, handler)

        with connect_hub(
            socket_path=sock_path,
            cwd="/default/repo",
            profile="work",
            verify=False,
        ) as client:
            # verify=False must not trigger an initial GET /v1/health.
            self.assertEqual(len(recorded), 0)

            self.assertEqual(
                client.servers()["query"],
                {"profile": ["work"], "cwd": ["/default/repo"]},
            )
            self.assertEqual(
                client.servers(profile="ops", cwd="/override/repo")["query"],
                {"profile": ["ops"], "cwd": ["/override/repo"]},
            )
            # Explicit empty string clears inherited default rather than sending it.
            self.assertEqual(client.servers(profile="", cwd="")["query"], {})
            self.assertEqual(client.sync()["body"], {"cwd": "/default/repo"})
            self.assertEqual(
                client.discover(query="list")["body"],
                {"query": "list", "profile": "work", "cwd": "/default/repo"},
            )
            self.assertEqual(
                client.call("srv__op")["body"],
                {"id": "srv__op", "profile": "work", "cwd": "/default/repo"},
            )

    def test_http_error_classification(self) -> None:
        cases = [
            ("401 auth_required", 401, json.dumps({"error": "login needed"}).encode(), True, False, "login needed"),
            ("403 policy_denied", 403, json.dumps({"error": "blocked by policy"}).encode(), False, True, "blocked by policy"),
            ("404 not found", 404, json.dumps({"error": "missing tool"}).encode(), False, False, "missing tool"),
            ("429 json without error field", 429, json.dumps({"detail": "rate limited"}).encode(), False, False, "rate limited"),
            ("500 internal error", 500, json.dumps({"error": "boom"}).encode(), False, False, "boom"),
            ("502 plain text error", 502, b"upstream gateway unavailable", False, False, "upstream gateway unavailable"),
            ("503 empty body", 503, b"", False, False, "empty error response"),
        ]

        current: dict[str, Any] = {"status": 500, "body": b""}

        def handler(
            _method: str,
            _path: str,
            _headers: dict[str, str],
            _body: bytes,
        ) -> tuple[int, bytes, dict[str, str]]:
            return current["status"], current["body"], {"Content-Type": "application/json"}

        sock_path, _, _ = _start_mock_uds_server(self, handler)
        client = HubClient(socket_path=sock_path)
        self.addCleanup(client.close)

        for name, status, raw_body, want_auth, want_policy, want_msg in cases:
            with self.subTest(name):
                current["status"] = status
                current["body"] = raw_body
                with self.assertRaises(HubError) as ctx:
                    client.call("srv__op")
                err = ctx.exception
                self.assertEqual(err.status, status)
                self.assertEqual(err.method, "POST")
                self.assertEqual(err.path, "/v1/tools/call")
                self.assertIs(err.auth_required, want_auth)
                self.assertIs(err.policy_denied, want_policy)
                self.assertIn(want_msg, str(err))

    def test_malformed_and_non_object_200_json(self) -> None:
        payloads = [
            ("malformed JSON", b"{not valid json"),
            ("JSON array instead of object", b"[1, 2, 3]"),
            ("JSON string instead of object", b'"ok"'),
        ]
        current_body = [b""]

        def handler(
            _method: str,
            _path: str,
            _headers: dict[str, str],
            _body: bytes,
        ) -> tuple[int, bytes, dict[str, str]]:
            return 200, current_body[0], {"Content-Type": "application/json"}

        sock_path, recorded, _ = _start_mock_uds_server(self, handler)
        client = HubClient(socket_path=sock_path)
        self.addCleanup(client.close)

        for idx, (name, raw) in enumerate(payloads, start=1):
            with self.subTest(name):
                current_body[0] = raw
                with self.assertRaises(HubError) as ctx:
                    client.health()
                self.assertEqual(ctx.exception.status, 0)
                self.assertEqual(ctx.exception.method, "GET")
                self.assertEqual(ctx.exception.path, "/v1/health")
                self.assertIn("decode response", str(ctx.exception))
                self.assertEqual(len(recorded), idx)

    def test_missing_socket_and_connect_hub_verify_failure(self) -> None:
        missing_sock = os.path.join(
            tempfile.mkdtemp(prefix="mcphub-py-miss-", dir="/tmp"),
            "missing.sock",
        )
        self.addCleanup(shutil.rmtree, os.path.dirname(missing_sock))

        with self.assertRaises(HubError) as ctx:
            connect_hub(socket_path=missing_sock, verify=True)
        self.assertEqual(ctx.exception.status, 0)
        self.assertFalse(ctx.exception.auth_required)
        self.assertFalse(ctx.exception.policy_denied)
        self.assertIsInstance(ctx.exception.__cause__, FileNotFoundError)

        def fail_health(
            _method: str,
            _path: str,
            _headers: dict[str, str],
            _body: bytes,
        ) -> tuple[int, bytes, dict[str, str]]:
            return _json_response({"error": "unhealthy"}, status=503)

        bad_sock, _, _ = _start_mock_uds_server(self, fail_health)
        with self.assertRaises(HubError) as health_ctx:
            connect_hub(socket_path=bad_sock, verify=True)
        self.assertEqual(health_ctx.exception.status, 503)
        self.assertIn("unhealthy", str(health_ctx.exception))

    def test_timeout_and_oversized_response_guards(self) -> None:
        def handler(
            _method: str,
            path: str,
            _headers: dict[str, str],
            _body: bytes,
        ) -> tuple[int, bytes, dict[str, str]]:
            if path == "/v1/health":
                stop_event.wait(0.6)
                return _json_response({"status": "ok"})
            return _json_response({"data": "A" * 512})

        sock_path, _, stop_event = _start_mock_uds_server(self, handler)

        with HubClient(socket_path=sock_path, timeout=0.08, max_response_bytes=64) as client:
            with self.assertRaises(HubError) as timeout_ctx:
                client.health()
            self.assertEqual(timeout_ctx.exception.status, 0)
            self.assertIsInstance(timeout_ctx.exception.__cause__, TimeoutError)

            with self.assertRaises(HubError) as size_ctx:
                client.servers(timeout=2.0)
            self.assertEqual(size_ctx.exception.status, 0)
            self.assertIn("exceeded 64 byte limit", str(size_ctx.exception))

    def test_deadline_tightened_across_headers_and_stalled_body(self) -> None:
        tmp_dir = tempfile.mkdtemp(prefix="mcphub-py-stall-", dir="/tmp")
        sock_path = os.path.join(tmp_dir, "api.sock")
        stop_event = threading.Event()
        headers_sent = threading.Event()

        class _StallBodyHandler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def address_string(self) -> str:
                return "unix"

            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_GET(self) -> None:
                # Delay headers by ~50% of the 0.30s timeout, then stall the body.
                stop_event.wait(0.15)
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", "64")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.flush()
                    headers_sent.set()
                    stop_event.wait(1.0)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    return

        server = _ThreadingUnixHTTPServer(sock_path, _StallBodyHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def _cleanup() -> None:
            stop_event.set()
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
            shutil.rmtree(tmp_dir, ignore_errors=False)

        self.addCleanup(_cleanup)

        timeout = 0.30
        started = time.monotonic()
        with HubClient(socket_path=sock_path, timeout=timeout) as client:
            with self.assertRaises(HubError) as ctx:
                client.health()
        elapsed = time.monotonic() - started

        self.assertTrue(headers_sent.is_set())
        self.assertEqual(ctx.exception.status, 0)
        self.assertIsInstance(ctx.exception.__cause__, TimeoutError)
        # Without tightening, 0.15s header delay + 0.30s full body timeout would take >= 0.45s.
        self.assertLess(elapsed, 0.42, f"request exceeded single timeout budget: {elapsed:.3f}s")

    def test_client_validation_errors(self) -> None:
        with self.assertRaises(ValueError):
            HubClient(socket_path="/tmp/x.sock", timeout=0)
        with self.assertRaises(ValueError):
            HubClient(socket_path="/tmp/x.sock", timeout=-1.0)
        with self.assertRaises(ValueError):
            HubClient(socket_path="/tmp/x.sock", timeout=float("nan"))
        with self.assertRaises(ValueError):
            HubClient(socket_path="/tmp/x.sock", timeout=float("inf"))
        with self.assertRaises(ValueError):
            HubClient(socket_path="/tmp/x.sock", timeout=True)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            HubClient(socket_path="/tmp/x.sock", max_response_bytes=0)
        with self.assertRaises(ValueError):
            HubClient(socket_path="/tmp/x.sock", max_response_bytes=-10)
        with self.assertRaises(ValueError):
            HubClient(socket_path="/tmp/x.sock", max_response_bytes=False)  # type: ignore[arg-type]

        client = HubClient(socket_path="/tmp/unused.sock")
        self.addCleanup(client.close)

        with self.assertRaises(ValueError):
            client.call("")
        with self.assertRaises(ValueError):
            client.call("   ")
        with self.assertRaises(ValueError):
            client.call("srv__op", max_bytes=-1)
        with self.assertRaises(ValueError):
            client.call("srv__op", max_bytes=True)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            client.call("srv__op", ["not", "a", "dict"])  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            client.call("srv__op", {"bad": float("nan")})
        with self.assertRaises(ValueError):
            client.get_result("")
        with self.assertRaises(ValueError):
            client.get_result("   ")
        with self.assertRaises(ValueError):
            client.get_result("res_1", offset=-1)
        with self.assertRaises(ValueError):
            client.get_result("res_1", max_bytes=-5)
        with self.assertRaises(ValueError):
            client.get_result("res_1", offset=True)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            client.discover(limit=-1)
        with self.assertRaises(TypeError):
            client.discover(ids="srv__op")  # type: ignore[arg-type]


class TestHubClientLiveIntegration(unittest.TestCase):
    """End-to-end tests against a real isolated `bin/hub daemon` process."""

    def setUp(self) -> None:
        self.hub_bin = _resolve_hub_bin(self)
        # Keep runtime dir short under /tmp to stay well below macOS's 104-byte AF_UNIX limit.
        self.base_dir = tempfile.mkdtemp(prefix="mcphub-py-", dir="/tmp")
        self.runtime_dir = os.path.join(self.base_dir, "r")
        self.cache_dir = os.path.join(self.base_dir, "c")
        self.auth_dir = os.path.join(self.base_dir, "a")
        self.config_path = os.path.join(self.base_dir, "config.toml")
        self.mock_script = os.path.join(self.base_dir, "mock_mcp.py")

        os.makedirs(self.runtime_dir, mode=0o700)
        os.makedirs(self.cache_dir, mode=0o700)
        os.makedirs(self.auth_dir, mode=0o700)

        with open(self.mock_script, "w", encoding="utf-8") as fh:
            fh.write(_MOCK_MCP_SERVER_SCRIPT)

        self._write_config(extra_server=False)

        env = os.environ.copy()
        env["MCP_HUB_CONFIG"] = self.config_path
        env["MCP_HUB_RUNTIME_DIR"] = self.runtime_dir
        env["MCP_HUB_CACHE_DIR"] = self.cache_dir
        env["MCP_HUB_AUTH_DIR"] = self.auth_dir
        env.pop("MCP_HUB_PY_TEST_UNSET_TOKEN", None)

        self.daemon_proc = subprocess.Popen(
            [self.hub_bin, "daemon", "--log-level", "error"],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(self._cleanup_daemon_and_tmp)
        self._wait_for_daemon_ready()

    def _write_config(self, *, extra_server: bool) -> None:
        py_cmd = json.dumps(sys.executable)
        script_arg = json.dumps(self.mock_script)
        lines = [
            "[policy]",
            'default_write = "allow"',
            'default_destructive = "deny"',
            "max_output_bytes = 4096",
            "",
            "[servers.mock]",
            'transport = "stdio"',
            f"command = {py_cmd}",
            f"args = [{script_arg}]",
            'scope = "shared"',
            'tags = ["sdk", "demo"]',
            "",
            "[servers.ops_mock]",
            'transport = "stdio"',
            f"command = {py_cmd}",
            f"args = [{script_arg}]",
            'scope = "shared"',
            'profiles = ["ops"]',
            "",
            "[servers.unauth]",
            'transport = "http"',
            'url = "https://127.0.0.1:1/mcp"',
            'auth = "bearer"',
            'auth_env = "MCP_HUB_PY_TEST_UNSET_TOKEN"',
            'scope = "shared"',
            "",
        ]
        if extra_server:
            lines.extend([
                "[servers.reloaded_srv]",
                'transport = "stdio"',
                f"command = {py_cmd}",
                f"args = [{script_arg}]",
                'scope = "shared"',
                "",
            ])
        with open(self.config_path, "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines))

    def _wait_for_daemon_ready(self) -> None:
        deadline = time.monotonic() + 10.0
        last_err: Exception | None = None
        while time.monotonic() < deadline:
            rc = self.daemon_proc.poll()
            if rc is not None:
                stdout, stderr = self.daemon_proc.communicate(timeout=2)
                self.fail(
                    f"hub daemon exited early with code {rc}\n"
                    f"stdout: {stdout}\nstderr: {stderr}"
                )
            try:
                with HubClient(runtime_dir=self.runtime_dir, timeout=1.0) as probe:
                    resp = probe.health()
                    if resp.get("status") == "ok":
                        return
            except HubError as exc:
                last_err = exc
            time.sleep(0.05)
        self.fail(f"hub daemon did not become ready within 10s: {last_err}")

    def _cleanup_daemon_and_tmp(self) -> None:
        proc = self.daemon_proc
        try:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        finally:
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()
            shutil.rmtree(self.base_dir, ignore_errors=False)

    def test_end_to_end_lifecycle_and_errors(self) -> None:
        with connect_hub(runtime_dir=self.runtime_dir, timeout=15.0) as hub:
            # 1. Health
            health = hub.health()
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["pid"], self.daemon_proc.pid)
            self.assertIsInstance(health["uptime_seconds"], int)

            # 2. Servers (unfiltered and profile-filtered)
            all_servers = hub.servers()
            names = [s["name"] for s in all_servers["servers"]]
            self.assertEqual(names, ["mock", "ops_mock", "unauth"])

            ops_servers = hub.servers(profile="ops")
            ops_names = [s["name"] for s in ops_servers["servers"]]
            self.assertEqual(ops_names, ["mock", "ops_mock", "unauth"])

            dev_servers = hub.servers(profile="dev")
            dev_names = [s["name"] for s in dev_servers["servers"]]
            self.assertEqual(dev_names, ["mock", "unauth"])

            # 3. Cold sync
            sync_report = hub.sync(server="mock")
            self.assertEqual(sync_report["failed"], 0)
            self.assertEqual(len(sync_report["servers"]), 1)
            self.assertEqual(sync_report["servers"][0]["server"], "mock")
            self.assertEqual(sync_report["servers"][0]["status"], "ok")
            self.assertEqual(sync_report["servers"][0]["tool_count"], 3)

            # 4. Discover (query, schema expansion by ids, server="*" summary)
            found = hub.discover(query="echo", limit=5)
            match_ids = [m["id"] for m in found.get("matches", [])]
            self.assertIn("mock__echo", match_ids)

            expanded = hub.discover(ids=["mock__echo"])
            self.assertEqual(len(expanded["tools"]), 1)
            self.assertEqual(expanded["tools"][0]["id"], "mock__echo")
            self.assertEqual(expanded["tools"][0]["tier"], "read")
            self.assertTrue(expanded["tools"][0]["definition_hash"])

            listed = hub.discover(server="*")
            by_name = {s["name"]: s for s in listed["servers"]}
            self.assertEqual(by_name["mock"]["status"], "indexed")
            self.assertEqual(by_name["mock"]["tool_count"], 3)

            # 5. Normal tool call
            echo_res = hub.call("mock__echo", {"message": "hello python sdk"})
            self.assertEqual(echo_res["tool_id"], "mock__echo")
            self.assertEqual(echo_res["tier"], "read")
            self.assertFalse(echo_res.get("is_error", False))
            self.assertEqual(echo_res["structured_content"], {"echo": "hello python sdk"})

            # 6. Overflow tool call + get_result (jq select + offset pagination)
            big_res = hub.call("mock__big_payload")
            result_id = big_res.get("result_id", "")
            self.assertTrue(result_id.startswith("res_"), f"expected result_id, got {big_res}")

            selected = hub.get_result(result_id, select=".items[0].label")
            self.assertEqual(json.loads(selected["content"]), "item-0")
            self.assertFalse(selected["truncated"])

            page1 = hub.get_result(result_id, offset=0, max_bytes=128)
            self.assertTrue(page1["truncated"])
            self.assertGreater(page1["returned_bytes"], 0)
            self.assertLessEqual(page1["returned_bytes"], 128)
            self.assertGreater(page1["next_offset"], 0)

            page2 = hub.get_result(result_id, offset=page1["next_offset"], max_bytes=128)
            self.assertEqual(page2["offset"], page1["next_offset"])
            self.assertGreater(page2["returned_bytes"], 0)
            self.assertNotEqual(page1["content"], page2["content"])

            # 7. Policy denial (403)
            with self.assertRaises(HubError) as deny_ctx:
                hub.call("mock__danger_delete", {"target": "prod"})
            self.assertEqual(deny_ctx.exception.status, 403)
            self.assertTrue(deny_ctx.exception.policy_denied)
            self.assertFalse(deny_ctx.exception.auth_required)

            # 8. Auth required (401)
            with self.assertRaises(HubError) as auth_ctx:
                hub.call("unauth__ping")
            self.assertEqual(auth_ctx.exception.status, 401)
            self.assertTrue(auth_ctx.exception.auth_required)
            self.assertFalse(auth_ctx.exception.policy_denied)

            # 9. Not found errors (404)
            with self.assertRaises(HubError) as nf_result_ctx:
                hub.get_result("res_nonexistent_id")
            self.assertEqual(nf_result_ctx.exception.status, 404)

            with self.assertRaises(HubError) as nf_tool_ctx:
                hub.call("mock__nonexistent_tool")
            self.assertEqual(nf_tool_ctx.exception.status, 404)

            # 10. Reload config from disk
            self._write_config(extra_server=True)
            reloaded = hub.reload()
            self.assertEqual(reloaded["status"], "ok")
            self.assertEqual(reloaded["server_count"], 4)

            after_reload = [s["name"] for s in hub.servers()["servers"]]
            self.assertIn("reloaded_srv", after_reload)


if __name__ == "__main__":
    unittest.main()
