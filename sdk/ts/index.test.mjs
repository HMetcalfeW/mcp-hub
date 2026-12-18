import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { after, before, describe, test } from "node:test";
import { fileURLToPath } from "node:url";

import {
  HubClient,
  HubError,
  connectHub,
  resolveRuntimeDir,
  resolveSocketPath,
} from "./index.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function makeShortTempDir(prefix) {
  return fs.mkdtempSync(path.join("/tmp", prefix));
}

function readRequestBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

async function startMockUnixServer(handler) {
  const dir = makeShortTempDir("mcphub-ts-u-");
  const socketPath = path.join(dir, "api.sock");
  const server = http.createServer(handler);
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, () => {
      server.off("error", reject);
      resolve();
    });
  });
  const close = async () => {
    server.closeAllConnections?.();
    await new Promise((resolve) => server.close(() => resolve()));
    fs.rmSync(dir, { recursive: true, force: true });
  };
  return { dir, socketPath, server, close };
}

describe("resolveRuntimeDir and resolveSocketPath", () => {
  const cases = [
    {
      name: "MCP_HUB_RUNTIME_DIR takes highest precedence and cleans trailing slash",
      env: {
        MCP_HUB_RUNTIME_DIR: "  /custom/runtime/// ",
        XDG_RUNTIME_DIR: "/run/user/1000",
      },
      opts: { platform: "darwin", homedir: "/Users/alice", tmpdir: "/tmp", uid: 501 },
      wantDir: "/custom/runtime",
    },
    {
      name: "XDG_RUNTIME_DIR takes precedence over platform defaults",
      env: { MCP_HUB_RUNTIME_DIR: "   ", XDG_RUNTIME_DIR: "/run/user/1000/" },
      opts: { platform: "darwin", homedir: "/Users/alice", tmpdir: "/tmp", uid: 501 },
      wantDir: "/run/user/1000/mcp-hub",
    },
    {
      name: "darwin falls back to ~/Library/Caches/mcp-hub",
      env: {},
      opts: { platform: "darwin", homedir: "/Users/alice", tmpdir: "/var/tmp", uid: 501 },
      wantDir: "/Users/alice/Library/Caches/mcp-hub",
    },
    {
      name: "darwin uses env.HOME when homedir option is omitted",
      env: { HOME: "/Users/bob" },
      opts: { platform: "darwin" },
      wantDir: "/Users/bob/Library/Caches/mcp-hub",
    },
    {
      name: "linux falls back to $TMPDIR/mcp-hub-<uid>",
      env: {},
      opts: { platform: "linux", homedir: "/home/alice", tmpdir: "/var/tmp", uid: 1000 },
      wantDir: "/var/tmp/mcp-hub-1000",
    },
    {
      name: "linux supports uid 0 and env.TMPDIR",
      env: { TMPDIR: "/custom/tmp/" },
      opts: { platform: "linux", uid: 0 },
      wantDir: "/custom/tmp/mcp-hub-0",
    },
  ];

  for (const tc of cases) {
    test(tc.name, () => {
      assert.equal(resolveRuntimeDir(tc.env, tc.opts), tc.wantDir);
      assert.equal(
        resolveSocketPath({ env: tc.env, ...tc.opts }),
        path.join(tc.wantDir, "api.sock"),
      );
    });
  }

  test("resolveSocketPath precedence: explicit socketPath > runtimeDir > env", () => {
    assert.equal(
      resolveSocketPath({
        socketPath: " /tmp/direct.sock ",
        runtimeDir: "/tmp/ignored",
        env: { MCP_HUB_RUNTIME_DIR: "/tmp/env-ignored" },
      }),
      "/tmp/direct.sock",
    );
    assert.equal(
      resolveSocketPath({
        runtimeDir: "/tmp/custom-rt/",
        env: { MCP_HUB_RUNTIME_DIR: "/tmp/env-ignored" },
      }),
      "/tmp/custom-rt/api.sock",
    );
    assert.throws(() => resolveSocketPath({ socketPath: 123 }), TypeError);
    assert.throws(() => resolveSocketPath({ runtimeDir: 123 }), TypeError);
  });
});

describe("HubClient unit tests (mock UDS HTTP server)", () => {
  let mock;
  const recorded = [];
  let routeHandler = null;

  before(async () => {
    mock = await startMockUnixServer(async (req, res) => {
      const bodyText = await readRequestBody(req);
      const entry = {
        method: req.method,
        url: req.url,
        headers: req.headers,
        bodyText,
        body: bodyText ? JSON.parse(bodyText) : undefined,
      };
      recorded.push(entry);
      if (routeHandler) {
        await routeHandler(req, res, entry);
        return;
      }
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "unhandled mock route" }));
    });
  });

  after(async () => {
    await mock?.close();
  });

  test("positive: health, servers, sync, discover, call, getResult, reload, connectHub", async () => {
    recorded.length = 0;
    routeHandler = async (_req, res, entry) => {
      assert.equal(entry.headers.host, "unix");
      assert.equal(entry.headers.connection, "close");

      if (entry.method === "GET" && entry.url === "/v1/health") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ status: "ok", version: "0.4.0", pid: 4242, uptime_seconds: 12 }));
        return;
      }
      if (entry.method === "GET" && entry.url.startsWith("/v1/servers")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            servers: [
              {
                name: "docs",
                transport: "stdio",
                scope: "shared",
                source: "global",
                max_inflight: 4,
                state: "idle",
                tool_count: 2,
                inflight: 0,
              },
            ],
          }),
        );
        return;
      }
      if (entry.method === "POST" && entry.url === "/v1/sync") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            synced_at: "2026-01-01T00:00:00Z",
            servers: [
              {
                server: entry.body.server ?? "docs",
                status: "ok",
                tool_count: 2,
                tiers: { read: 2, write: 0, destructive: 0 },
              },
            ],
            failed: 0,
          }),
        );
        return;
      }
      if (entry.method === "POST" && entry.url === "/v1/tools/discover") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            matches: [
              {
                id: "docs__search",
                server: "docs",
                name: "search",
                tier: "read",
                signature: "docs__search(query) [read]",
                summary: "Search docs",
              },
            ],
            total_matches: 1,
          }),
        );
        return;
      }
      if (entry.method === "POST" && entry.url === "/v1/tools/call") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            tool_id: entry.body.id,
            tier: "read",
            content: [{ type: "text", text: "ok" }],
            structured_content: { count: 3 },
            result_id: "res_abc123",
          }),
        );
        return;
      }
      if (entry.method === "GET" && entry.url.startsWith("/v1/results/")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            result_id: "res/id?x=1",
            tool_id: "docs__search",
            total_bytes: 500,
            offset: 10,
            returned_bytes: 50,
            truncated: true,
            next_offset: 60,
            content: '{"ok":true}',
          }),
        );
        return;
      }
      if (entry.method === "POST" && entry.url === "/v1/reload") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ status: "ok", server_count: 1, evicted_shared: ["docs"] }));
        return;
      }
      res.writeHead(404);
      res.end(JSON.stringify({ error: "not found" }));
    };

    const unverified = await connectHub({ socketPath: mock.socketPath, verify: false });
    assert.equal(unverified.socketPath, mock.socketPath);
    assert.equal(recorded.length, 0);

    const client = await connectHub({
      socketPath: mock.socketPath,
      cwd: "/default/repo",
      profile: "ops",
    });
    assert.equal(recorded.length, 1);
    assert.equal(recorded[0].url, "/v1/health");

    const health = await client.health();
    assert.deepEqual(health, { status: "ok", version: "0.4.0", pid: 4242, uptime_seconds: 12 });

    // Inherited profile & cwd
    await client.servers();
    assert.equal(recorded.at(-1).url, "/v1/servers?profile=ops&cwd=%2Fdefault%2Frepo");

    // Per-call override
    await client.servers({ profile: "dev", cwd: "/override/repo" });
    assert.equal(recorded.at(-1).url, "/v1/servers?profile=dev&cwd=%2Foverride%2Frepo");

    // Explicit opt-out using empty string
    await client.servers({ profile: "", cwd: "" });
    assert.equal(recorded.at(-1).url, "/v1/servers");

    // sync inherits cwd and allows override
    const syncRes = await client.sync({ server: "docs" });
    assert.equal(syncRes.failed, 0);
    assert.deepEqual(recorded.at(-1).body, { server: "docs", cwd: "/default/repo" });
    await client.sync({ cwd: "/other" });
    assert.deepEqual(recorded.at(-1).body, { cwd: "/other" });

    // discover maps fields and inherits defaults
    const disc = await client.discover({ query: "search", server: "docs", ids: ["docs__search"], limit: 5 });
    assert.equal(disc.total_matches, 1);
    assert.deepEqual(recorded.at(-1).body, {
      query: "search",
      server: "docs",
      ids: ["docs__search"],
      limit: 5,
      profile: "ops",
      cwd: "/default/repo",
    });

    // call maps maxBytes -> max_bytes and preserves structured_content & result_id
    const callRes = await client.call({
      id: "docs__search",
      args: { q: "auth" },
      tier: "read",
      maxBytes: 2048,
      profile: "custom",
    });
    assert.equal(callRes.tool_id, "docs__search");
    assert.equal(callRes.result_id, "res_abc123");
    assert.deepEqual(callRes.structured_content, { count: 3 });
    assert.deepEqual(callRes.content, [{ type: "text", text: "ok" }]);
    assert.deepEqual(recorded.at(-1).body, {
      id: "docs__search",
      args: { q: "auth" },
      tier: "read",
      max_bytes: 2048,
      profile: "custom",
      cwd: "/default/repo",
    });

    // getResult encodes path segment and query params
    const slice = await client.getResult("res/id?x=1", {
      select: ".items[0]",
      offset: 10,
      maxBytes: 50,
    });
    assert.equal(slice.truncated, true);
    assert.equal(slice.next_offset, 60);
    assert.equal(
      recorded.at(-1).url,
      "/v1/results/res%2Fid%3Fx%3D1?select=.items%5B0%5D&offset=10&max_bytes=50",
    );

    // reload
    const reload = await client.reload();
    assert.deepEqual(reload, { status: "ok", server_count: 1, evicted_shared: ["docs"] });
  });

  test("negative: HTTP 401, 403, 404, 500, non-JSON error, empty error, malformed 200 JSON", async () => {
    const client = new HubClient({ socketPath: mock.socketPath });

    const statusCases = [
      {
        name: "401 sets authRequired",
        status: 401,
        body: JSON.stringify({ error: "run hub login linear" }),
        wantAuth: true,
        wantPolicy: false,
        wantMsg: "run hub login linear",
      },
      {
        name: "403 sets policyDenied",
        status: 403,
        body: JSON.stringify({ error: "denied by policy" }),
        wantAuth: false,
        wantPolicy: true,
        wantMsg: "denied by policy",
      },
      {
        name: "404 plain error",
        status: 404,
        body: JSON.stringify({ error: "result_id not found" }),
        wantAuth: false,
        wantPolicy: false,
        wantMsg: "result_id not found",
      },
      {
        name: "500 non-JSON error body",
        status: 500,
        body: "internal proxy crash",
        wantAuth: false,
        wantPolicy: false,
        wantMsg: "internal proxy crash",
      },
      {
        name: "502 empty error body",
        status: 502,
        body: "",
        wantAuth: false,
        wantPolicy: false,
        wantMsg: "empty error response",
      },
    ];

    for (const tc of statusCases) {
      routeHandler = async (_req, res) => {
        res.writeHead(tc.status, { "Content-Type": "application/json" });
        res.end(tc.body);
      };
      await assert.rejects(
        () => client.health(),
        (err) => {
          assert.ok(err instanceof HubError, tc.name);
          assert.equal(err.status, tc.status);
          assert.equal(err.method, "GET");
          assert.equal(err.path, "/v1/health");
          assert.equal(err.authRequired, tc.wantAuth);
          assert.equal(err.policyDenied, tc.wantPolicy);
          assert.match(err.message, new RegExp(tc.wantMsg));
          return true;
        },
      );
    }

    // Malformed 200 JSON
    routeHandler = async (_req, res) => {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end("{not valid json");
    };
    await assert.rejects(
      () => client.health(),
      (err) => {
        assert.ok(err instanceof HubError);
        assert.equal(err.status, 0);
        assert.equal(err.body, "{not valid json");
        assert.match(err.message, /invalid JSON/);
        return true;
      },
    );
  });

  test("negative: missing socket, timeoutMs, AbortSignal, oversized response, premature close", async () => {
    // Missing socket
    const missingClient = new HubClient({ socketPath: path.join(mock.dir, "missing.sock") });
    await assert.rejects(
      () => missingClient.health(),
      (err) => {
        assert.ok(err instanceof HubError);
        assert.equal(err.status, 0);
        assert.equal(err.authRequired, false);
        assert.equal(err.policyDenied, false);
        return true;
      },
    );
    await assert.rejects(
      () => connectHub({ socketPath: path.join(mock.dir, "missing.sock"), verify: true }),
      (err) => err instanceof HubError && err.status === 0,
    );

    // Timeout
    let releaseSlow = () => {};
    routeHandler = async (_req, res) => {
      await new Promise((resolve) => {
        releaseSlow = resolve;
        res.once("close", resolve);
      });
      if (!res.destroyed && !res.writableEnded) {
        res.writeHead(200);
        res.end("{}");
      }
    };
    const fastTimeoutClient = new HubClient({ socketPath: mock.socketPath, timeoutMs: 40 });
    await assert.rejects(
      () => fastTimeoutClient.health(),
      (err) => err instanceof HubError && err.status === 0 && /timed out/.test(err.message),
    );
    releaseSlow();

    // Pre-aborted AbortSignal
    const preAborted = new AbortController();
    preAborted.abort(new Error("already stopped"));
    const client = new HubClient({ socketPath: mock.socketPath });
    await assert.rejects(
      () => client.health({ signal: preAborted.signal }),
      (err) => err instanceof HubError && err.status === 0 && /aborted/.test(err.message),
    );

    // Mid-flight AbortSignal
    const inflight = new AbortController();
    routeHandler = async (_req, res) => {
      setTimeout(() => inflight.abort(new Error("cancel now")), 20);
      await new Promise((resolve) => res.once("close", resolve));
    };
    await assert.rejects(
      () => client.health({ signal: inflight.signal }),
      (err) => err instanceof HubError && err.status === 0 && /aborted/.test(err.message),
    );

    // Oversized response
    routeHandler = async (_req, res) => {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ data: "x".repeat(512) }));
    };
    const tinyClient = new HubClient({ socketPath: mock.socketPath, maxResponseBytes: 64 });
    await assert.rejects(
      () => tinyClient.health(),
      (err) => err instanceof HubError && err.status === 0 && /exceeded limit/.test(err.message),
    );

    // Premature server close mid-response
    routeHandler = async (_req, res) => {
      res.writeHead(200, { "Content-Type": "application/json", "Content-Length": "500" });
      res.write('{"partial":');
      res.socket?.destroy();
    };
    await assert.rejects(
      () => client.health(),
      (err) => err instanceof HubError && err.status === 0,
    );
  });

  test("negative: input validation rejects bad options, empty id/resultId, negative offset/maxBytes", async () => {
    assert.throws(() => new HubClient({ socketPath: mock.socketPath, timeoutMs: 0 }), RangeError);
    assert.throws(() => new HubClient({ socketPath: mock.socketPath, timeoutMs: -10 }), RangeError);
    assert.throws(() => new HubClient({ socketPath: mock.socketPath, maxResponseBytes: 0 }), RangeError);
    assert.throws(() => new HubClient({ socketPath: mock.socketPath, maxResponseBytes: 1.5 }), TypeError);

    const client = new HubClient({ socketPath: mock.socketPath });

    await assert.rejects(() => client.call(null), TypeError);
    await assert.rejects(() => client.call({ id: "" }), TypeError);
    await assert.rejects(() => client.call({ id: "   " }), TypeError);
    await assert.rejects(() => client.call({ id: "srv__op", maxBytes: -1 }), RangeError);
    await assert.rejects(() => client.call({ id: "srv__op", maxBytes: 1.5 }), TypeError);
    await assert.rejects(() => client.call({ id: "srv__op", args: ["bad"] }), TypeError);
    await assert.rejects(() => client.call({ id: "srv__op", args: null }), TypeError);

    await assert.rejects(() => client.getResult(""), TypeError);
    await assert.rejects(() => client.getResult("   "), TypeError);
    await assert.rejects(() => client.getResult("res_1", { offset: -1 }), RangeError);
    await assert.rejects(() => client.getResult("res_1", { offset: 1.2 }), TypeError);
    await assert.rejects(() => client.getResult("res_1", { maxBytes: -5 }), RangeError);
    await assert.rejects(() => client.getResult("res_1", { maxBytes: "10" }), TypeError);

    await assert.rejects(() => client.discover({ limit: -1 }), RangeError);
    await assert.rejects(() => client.discover({ ids: "not-array" }), TypeError);
    await assert.rejects(() => client.discover({ ids: [123] }), TypeError);
  });
});

function resolveHubBinary() {
  if (process.env.HUB_BIN) {
    if (!fs.existsSync(process.env.HUB_BIN)) {
      throw new Error(`HUB_BIN is set to ${process.env.HUB_BIN}, but file does not exist`);
    }
    return process.env.HUB_BIN;
  }
  const fallback = path.resolve(__dirname, "../../bin/hub");
  return fs.existsSync(fallback) ? fallback : null;
}

const MOCK_STDIO_MCP_SCRIPT = `
import readline from "node:readline";

const TOOLS = [
  {
    name: "echo",
    description: "Echo a message back",
    inputSchema: {
      type: "object",
      properties: { msg: { type: "string" } },
    },
    annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
  },
  {
    name: "big_payload",
    description: "Return a large JSON payload exceeding 20 KiB",
    inputSchema: { type: "object", properties: {} },
    annotations: { readOnlyHint: true, destructiveHint: false },
  },
  {
    name: "danger_delete",
    description: "Destructively delete a target",
    inputSchema: {
      type: "object",
      properties: { target: { type: "string" } },
      required: ["target"],
    },
    annotations: { readOnlyHint: false, destructiveHint: true },
  },
];

function send(obj) {
  process.stdout.write(JSON.stringify(obj) + "\\n");
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let msg;
  try {
    msg = JSON.parse(trimmed);
  } catch {
    return;
  }
  if (msg.id === undefined) {
    return;
  }
  if (msg.method === "initialize") {
    send({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        protocolVersion: msg.params?.protocolVersion || "2025-11-25",
        capabilities: { tools: { listChanged: false } },
        serverInfo: { name: "ts-sdk-mock", version: "1.0.0" },
      },
    });
    return;
  }
  if (msg.method === "ping") {
    send({ jsonrpc: "2.0", id: msg.id, result: {} });
    return;
  }
  if (msg.method === "tools/list") {
    send({ jsonrpc: "2.0", id: msg.id, result: { tools: TOOLS } });
    return;
  }
  if (msg.method === "tools/call") {
    const name = msg.params?.name;
    const args = msg.params?.arguments || {};
    if (name === "echo") {
      const payload = { echoed: String(args.msg ?? "") };
      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: {
          content: [{ type: "text", text: JSON.stringify(payload) }],
          structuredContent: payload,
        },
      });
      return;
    }
    if (name === "big_payload") {
      const items = Array.from({ length: 120 }, (_, index) => ({
        index,
        label: "item-" + index,
        pad: "x".repeat(180),
      }));
      const text = JSON.stringify({ items });
      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: { content: [{ type: "text", text }] },
      });
      return;
    }
    if (name === "danger_delete") {
      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: { content: [{ type: "text", text: "deleted " + String(args.target ?? "") }] },
      });
      return;
    }
    send({
      jsonrpc: "2.0",
      id: msg.id,
      error: { code: -32602, message: "unknown tool: " + name },
    });
    return;
  }
  send({
    jsonrpc: "2.0",
    id: msg.id,
    error: { code: -32601, message: "Method not found: " + msg.method },
  });
});
`;

async function waitForDaemon(runtimeDir, child, stderrChunks, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(
        `hub daemon exited early with code ${child.exitCode}: ${stderrChunks.join("")}`,
      );
    }
    try {
      return await connectHub({ runtimeDir, timeoutMs: 1000 });
    } catch (err) {
      lastErr = err;
      await new Promise((r) => setTimeout(r, 50));
    }
  }
  throw new Error(
    `timed out waiting for hub daemon: ${lastErr?.message}; stderr: ${stderrChunks.join("")}`,
  );
}

async function stopProcess(child) {
  if (!child || child.exitCode !== null) {
    return;
  }
  const exited = new Promise((resolve) => child.once("exit", resolve));
  child.kill("SIGTERM");
  const timer = setTimeout(() => {
    if (child.exitCode === null) {
      child.kill("SIGKILL");
    }
  }, 3000);
  await exited;
  clearTimeout(timer);
}

const hubBin = resolveHubBinary();

describe("HubClient live HUB_BIN integration tests", { skip: !hubBin }, () => {
  let tmpDir;
  let runtimeDir;
  let configPath;
  let mockScriptPath;
  let daemonProc;
  let client;
  const daemonStderr = [];

  before(async () => {
    tmpDir = makeShortTempDir("mcphub-ts-");
    runtimeDir = path.join(tmpDir, "rt");
    const cfgDir = path.join(tmpDir, "cfg");
    const cacheDir = path.join(tmpDir, "cache");
    const authDir = path.join(tmpDir, "auth");
    fs.mkdirSync(runtimeDir, { recursive: true, mode: 0o700 });
    fs.mkdirSync(cfgDir, { recursive: true, mode: 0o700 });
    fs.mkdirSync(cacheDir, { recursive: true, mode: 0o700 });
    fs.mkdirSync(authDir, { recursive: true, mode: 0o700 });

    mockScriptPath = path.join(tmpDir, "mock-mcp.mjs");
    fs.writeFileSync(mockScriptPath, MOCK_STDIO_MCP_SCRIPT, "utf8");

    configPath = path.join(cfgDir, "config.toml");
    const initialConfig = [
      "[policy]",
      'default_write = "allow"',
      'default_destructive = "deny"',
      "max_output_bytes = 4096",
      "",
      "[servers.mock]",
      'transport = "stdio"',
      `command = ${JSON.stringify(process.execPath)}`,
      `args = [${JSON.stringify(mockScriptPath)}]`,
      'scope = "shared"',
      'tags = ["demo"]',
      "",
      "[servers.secured]",
      'transport = "http"',
      'url = "http://127.0.0.1:1/mcp"',
      'auth = "bearer"',
      'auth_env = "MCP_HUB_TS_SDK_UNSET_TOKEN"',
      'scope = "shared"',
      "",
    ].join("\n");
    fs.writeFileSync(configPath, initialConfig, "utf8");

    const daemonEnv = {
      ...process.env,
      MCP_HUB_CONFIG: configPath,
      MCP_HUB_RUNTIME_DIR: runtimeDir,
      MCP_HUB_CACHE_DIR: cacheDir,
      MCP_HUB_AUTH_DIR: authDir,
    };
    delete daemonEnv.MCP_HUB_TS_SDK_UNSET_TOKEN;

    daemonProc = spawn(hubBin, ["daemon", "--log-level", "error"], {
      env: daemonEnv,
      stdio: ["ignore", "ignore", "pipe"],
    });
    daemonProc.stderr.on("data", (chunk) => daemonStderr.push(chunk.toString("utf8")));

    client = await waitForDaemon(runtimeDir, daemonProc, daemonStderr);
  });

  after(async () => {
    try {
      await stopProcess(daemonProc);
    } finally {
      if (tmpDir) {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    }
  });

  test("health and servers endpoints reflect running daemon and configured servers", async () => {
    const health = await client.health();
    assert.equal(health.status, "ok");
    assert.equal(health.pid, daemonProc.pid);
    assert.equal(typeof health.version, "string");
    assert.ok(health.version.length > 0);
    assert.ok(health.uptime_seconds >= 0);

    const serversRes = await client.servers();
    const names = serversRes.servers.map((s) => s.name);
    assert.deepEqual(names, ["mock", "secured"]);
    const secured = serversRes.servers.find((s) => s.name === "secured");
    assert.equal(secured.transport, "http");
    assert.equal(secured.auth, "bearer");
  });

  test("sync and discover index tools, search matches, and expand schemas", async () => {
    const report = await client.sync({ server: "mock" });
    assert.equal(report.failed, 0);
    assert.equal(report.servers.length, 1);
    assert.equal(report.servers[0].server, "mock");
    assert.equal(report.servers[0].status, "ok");
    assert.equal(report.servers[0].tool_count, 3);
    assert.deepEqual(report.servers[0].tiers, { read: 2, write: 0, destructive: 1 });

    const search = await client.discover({ query: "echo", limit: 5 });
    assert.ok(search.matches.some((m) => m.id === "mock__echo"));

    const expanded = await client.discover({ ids: ["mock__echo"] });
    assert.equal(expanded.tools.length, 1);
    assert.equal(expanded.tools[0].id, "mock__echo");
    assert.equal(expanded.tools[0].tier, "read");
    assert.ok(expanded.tools[0].definition_hash.length === 64);

    const overview = await client.discover({ server: "*" });
    assert.ok(overview.servers.some((s) => s.name === "mock" && s.status === "indexed"));
  });

  test("call executes read tools and handles oversized overflow via getResult select and offset", async () => {
    const echoRes = await client.call({ id: "mock__echo", args: { msg: "hello-ts-sdk" } });
    assert.equal(echoRes.tool_id, "mock__echo");
    assert.equal(echoRes.tier, "read");
    assert.ok(!echoRes.is_error);
    assert.equal(echoRes.result_id, undefined);
    assert.deepEqual(echoRes.structured_content, { echoed: "hello-ts-sdk" });

    const bigRes = await client.call({ id: "mock__big_payload" });
    assert.equal(bigRes.tool_id, "mock__big_payload");
    assert.ok(typeof bigRes.result_id === "string" && bigRes.result_id.startsWith("res_"));

    const selected = await client.getResult(bigRes.result_id, { select: ".items[0:2]" });
    const parsedItems = JSON.parse(selected.content);
    assert.equal(parsedItems.length, 2);
    assert.equal(parsedItems[0].index, 0);
    assert.equal(parsedItems[1].index, 1);

    const page1 = await client.getResult(bigRes.result_id, { offset: 0, maxBytes: 128 });
    assert.equal(page1.truncated, true);
    assert.ok(page1.returned_bytes > 0 && page1.returned_bytes <= 128);
    assert.ok(page1.next_offset > 0);

    const page2 = await client.getResult(bigRes.result_id, {
      offset: page1.next_offset,
      maxBytes: 128,
    });
    assert.equal(page2.offset, page1.next_offset);
    assert.ok(page2.returned_bytes > 0 && page2.returned_bytes <= 128);
  });

  test("errors: 403 policyDenied on destructive tool, 401 authRequired on bearer, 404 on unknown result", async () => {
    await assert.rejects(
      () => client.call({ id: "mock__danger_delete", args: { target: "prod" } }),
      (err) => {
        assert.ok(err instanceof HubError);
        assert.equal(err.status, 403);
        assert.equal(err.policyDenied, true);
        assert.equal(err.authRequired, false);
        return true;
      },
    );

    await assert.rejects(
      () => client.call({ id: "secured__ping" }),
      (err) => {
        assert.ok(err instanceof HubError);
        assert.equal(err.status, 401);
        assert.equal(err.authRequired, true);
        assert.equal(err.policyDenied, false);
        return true;
      },
    );

    await assert.rejects(
      () => client.getResult("res_does_not_exist"),
      (err) => {
        assert.ok(err instanceof HubError);
        assert.equal(err.status, 404);
        assert.equal(err.authRequired, false);
        assert.equal(err.policyDenied, false);
        return true;
      },
    );
  });

  test("reload picks up updated config.toml", async () => {
    const updated =
      fs.readFileSync(configPath, "utf8") +
      [
        "[servers.extra]",
        'transport = "stdio"',
        `command = ${JSON.stringify(process.execPath)}`,
        `args = [${JSON.stringify(mockScriptPath)}]`,
        'scope = "session"',
        "",
      ].join("\n");
    fs.writeFileSync(configPath, updated, "utf8");

    const reloadRes = await client.reload();
    assert.equal(reloadRes.status, "ok");
    assert.equal(reloadRes.server_count, 3);

    const serversRes = await client.servers();
    assert.deepEqual(
      serversRes.servers.map((s) => s.name),
      ["extra", "mock", "secured"],
    );
  });
});
