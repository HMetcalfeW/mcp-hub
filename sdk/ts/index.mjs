import http from "node:http";
import os from "node:os";
import path from "node:path";

const APP_DIR_NAME = "mcp-hub";
const SOCKET_FILE_NAME = "api.sock";
const DEFAULT_TIMEOUT_MS = 30_000;
const DEFAULT_MAX_RESPONSE_BYTES = 4 * 1024 * 1024;

/**
 * Error thrown for non-200 daemon HTTP responses and local UDS transport/decode failures.
 */
export class HubError extends Error {
  /**
   * @param {string} message
   * @param {{ status?: number, method?: string, path?: string, body?: unknown, cause?: unknown }} [details]
   */
  constructor(message, details = {}) {
    super(message, details.cause !== undefined ? { cause: details.cause } : undefined);
    this.name = "HubError";
    const status = typeof details.status === "number" ? details.status : 0;
    this.status = status;
    this.method = details.method ?? "";
    this.path = details.path ?? "";
    this.authRequired = status === 401;
    this.policyDenied = status === 403;
    if (details.body !== undefined) {
      this.body = details.body;
    }
  }
}

function escapeRegExp(s) {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function cleanPath(p) {
  const normalized = path.normalize(p);
  if (normalized.length > 1 && normalized.endsWith(path.sep)) {
    return normalized.replace(new RegExp(`${escapeRegExp(path.sep)}+$`), "") || path.sep;
  }
  return normalized;
}

function trimmedEnv(env, key) {
  const raw = env?.[key];
  return typeof raw === "string" ? raw.trim() : "";
}

/**
 * Resolves the mcp-hub runtime directory using the same precedence as internal/config/paths.go:
 * MCP_HUB_RUNTIME_DIR > $XDG_RUNTIME_DIR/mcp-hub > ~/Library/Caches/mcp-hub (darwin)
 * | $TMPDIR/mcp-hub-<uid> (other platforms).
 *
 * @param {NodeJS.ProcessEnv} [env]
 * @param {{ platform?: NodeJS.Platform, homedir?: string, tmpdir?: string, uid?: number }} [opts]
 * @returns {string}
 */
export function resolveRuntimeDir(env = process.env, opts = {}) {
  const sourceEnv = env ?? process.env;
  const options = opts ?? {};

  const explicit = trimmedEnv(sourceEnv, "MCP_HUB_RUNTIME_DIR");
  if (explicit) {
    return cleanPath(explicit);
  }

  const xdg = trimmedEnv(sourceEnv, "XDG_RUNTIME_DIR");
  if (xdg) {
    return cleanPath(path.join(xdg, APP_DIR_NAME));
  }

  const platform = options.platform ?? process.platform;
  if (platform === "darwin") {
    const home = options.homedir ?? (trimmedEnv(sourceEnv, "HOME") || os.homedir());
    return cleanPath(path.join(home, "Library", "Caches", APP_DIR_NAME));
  }

  const tmp = options.tmpdir ?? (trimmedEnv(sourceEnv, "TMPDIR") || os.tmpdir());
  const uid = options.uid ?? (typeof process.getuid === "function" ? process.getuid() : 0);
  return cleanPath(path.join(tmp, `${APP_DIR_NAME}-${uid}`));
}

/**
 * Resolves the daemon Unix domain socket path (api.sock).
 *
 * @param {{ socketPath?: string, runtimeDir?: string, env?: NodeJS.ProcessEnv, platform?: NodeJS.Platform, homedir?: string, tmpdir?: string, uid?: number }} [opts]
 * @returns {string}
 */
export function resolveSocketPath(opts = {}) {
  const options = opts ?? {};
  if (options.socketPath !== undefined) {
    if (typeof options.socketPath !== "string") {
      throw new TypeError("socketPath must be a string");
    }
    const trimmed = options.socketPath.trim();
    if (trimmed) {
      return cleanPath(trimmed);
    }
  }

  if (options.runtimeDir !== undefined) {
    if (typeof options.runtimeDir !== "string") {
      throw new TypeError("runtimeDir must be a string");
    }
    const trimmed = options.runtimeDir.trim();
    if (trimmed) {
      return cleanPath(path.join(trimmed, SOCKET_FILE_NAME));
    }
  }

  return cleanPath(path.join(resolveRuntimeDir(options.env, options), SOCKET_FILE_NAME));
}

function validatePositiveNumber(value, name) {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive finite number`);
  }
  return value;
}

function validatePositiveInteger(value, name) {
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new TypeError(`${name} must be an integer`);
  }
  if (value <= 0) {
    throw new RangeError(`${name} must be > 0`);
  }
  return value;
}

function validateOptionalNonNegativeInteger(value, name) {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new TypeError(`${name} must be an integer`);
  }
  if (value < 0) {
    throw new RangeError(`${name} must be >= 0`);
  }
  return value;
}

function resolveOptionalString(override, fallback, name) {
  const value = override !== undefined ? override : fallback;
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "string") {
    throw new TypeError(`${name} must be a string`);
  }
  return value === "" ? undefined : value;
}

function decodeErrorResponse(rawText) {
  const trimmed = rawText.trim();
  if (!trimmed) {
    return { message: "empty error response", body: undefined };
  }
  try {
    const parsed = JSON.parse(trimmed);
    if (parsed && typeof parsed === "object" && typeof parsed.error === "string" && parsed.error.trim()) {
      return { message: parsed.error.trim(), body: parsed };
    }
    return { message: trimmed, body: parsed };
  } catch {
    return { message: trimmed, body: trimmed };
  }
}

function finalizeResponse(method, reqPath, statusCode, rawText) {
  if (statusCode !== 200) {
    const { message, body } = decodeErrorResponse(rawText);
    return {
      error: new HubError(`${method} ${reqPath} failed (status ${statusCode}): ${message}`, {
        status: statusCode,
        method,
        path: reqPath,
        body,
      }),
    };
  }
  try {
    return { value: JSON.parse(rawText) };
  } catch (err) {
    return {
      error: new HubError(`${method} ${reqPath} returned invalid JSON: ${err.message}`, {
        status: 0,
        method,
        path: reqPath,
        body: rawText,
        cause: err,
      }),
    };
  }
}

function prepareRequestEnvelope(payload) {
  const headers = {
    Host: "unix",
    Connection: "close",
    Accept: "application/json",
  };
  if (payload === undefined) {
    return { headers, bodyBuf: undefined };
  }
  const bodyBuf = Buffer.from(JSON.stringify(payload), "utf8");
  headers["Content-Type"] = "application/json";
  headers["Content-Length"] = String(bodyBuf.byteLength);
  return { headers, bodyBuf };
}

function attachResponseHandlers(res, req, { method, reqPath, maxResponseBytes, isSettled, succeed, fail }) {
  const chunks = [];
  let totalBytes = 0;

  res.on("data", (chunk) => {
    if (isSettled()) {
      return;
    }
    totalBytes += chunk.length;
    if (totalBytes > maxResponseBytes) {
      fail(
        new HubError(`${method} ${reqPath} response exceeded limit of ${maxResponseBytes} bytes`, {
          status: 0,
          method,
          path: reqPath,
        }),
      );
      res.destroy();
      req.destroy();
      return;
    }
    chunks.push(chunk);
  });

  res.on("error", (err) => {
    fail(
      new HubError(`${method} ${reqPath} response error: ${err.message}`, {
        status: 0,
        method,
        path: reqPath,
        cause: err,
      }),
    );
  });

  res.on("close", () => {
    if (!isSettled() && !res.complete) {
      fail(
        new HubError(`${method} ${reqPath} connection closed before response completed`, {
          status: 0,
          method,
          path: reqPath,
        }),
      );
    }
  });

  res.on("end", () => {
    if (isSettled()) {
      return;
    }
    const rawText = Buffer.concat(chunks, totalBytes).toString("utf8");
    const outcome = finalizeResponse(method, reqPath, res.statusCode ?? 0, rawText);
    if (outcome.error) {
      fail(outcome.error);
      return;
    }
    succeed(outcome.value);
  });
}

function sendUnixJSONRequest({ socketPath, method, reqPath, payload, timeoutMs, maxResponseBytes, signal }) {
  if (signal?.aborted) {
    return Promise.reject(
      new HubError(`${method} ${reqPath} aborted`, {
        status: 0,
        method,
        path: reqPath,
        cause: signal.reason,
      }),
    );
  }

  const { headers, bodyBuf } = prepareRequestEnvelope(payload);

  return new Promise((resolve, reject) => {
    let settled = false;
    let activeRes = null;
    let timer;

    const cleanup = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
    };
    const isSettled = () => settled;
    const succeed = (value) => {
      if (settled) {
        return;
      }
      settled = true;
      cleanup();
      resolve(value);
    };
    const fail = (err) => {
      if (settled) {
        return;
      }
      settled = true;
      cleanup();
      reject(err);
    };

    // Disable keep-alive pooling so ephemeral UDS requests never retain idle sockets.
    const req = http.request({ socketPath, method, path: reqPath, agent: false, headers });

    const onAbort = () => {
      fail(new HubError(`${method} ${reqPath} aborted`, { status: 0, method, path: reqPath, cause: signal.reason }));
      activeRes?.destroy();
      req.destroy();
    };
    signal?.addEventListener("abort", onAbort, { once: true });

    timer = setTimeout(() => {
      fail(new HubError(`${method} ${reqPath} timed out after ${timeoutMs}ms`, { status: 0, method, path: reqPath }));
      activeRes?.destroy();
      req.destroy();
    }, timeoutMs);

    req.on("error", (err) => {
      fail(new HubError(`${method} ${reqPath} request failed: ${err.message}`, { status: 0, method, path: reqPath, cause: err }));
    });
    req.on("response", (res) => {
      activeRes = res;
      attachResponseHandlers(res, req, { method, reqPath, maxResponseBytes, isSettled, succeed, fail });
    });

    req.end(bodyBuf);
  });
}

/**
 * Local Unix domain socket HTTP/1.1 client for the mcp-hub daemon.
 */
export class HubClient {
  #timeoutMs;
  #maxResponseBytes;
  #cwd;
  #profile;

  /**
   * @param {import("./index.d.ts").HubClientOptions} [opts]
   */
  constructor(opts = {}) {
    const options = opts ?? {};
    this.socketPath = resolveSocketPath(options);
    this.#timeoutMs =
      options.timeoutMs !== undefined
        ? validatePositiveNumber(options.timeoutMs, "timeoutMs")
        : DEFAULT_TIMEOUT_MS;
    this.#maxResponseBytes =
      options.maxResponseBytes !== undefined
        ? validatePositiveInteger(options.maxResponseBytes, "maxResponseBytes")
        : DEFAULT_MAX_RESPONSE_BYTES;
    this.#cwd = resolveOptionalString(options.cwd, undefined, "cwd");
    this.#profile = resolveOptionalString(options.profile, undefined, "profile");
  }

  #request(method, reqPath, payload, reqOpts = {}) {
    const options = reqOpts ?? {};
    const timeoutMs =
      options.timeoutMs !== undefined
        ? validatePositiveNumber(options.timeoutMs, "timeoutMs")
        : this.#timeoutMs;
    return sendUnixJSONRequest({
      socketPath: this.socketPath,
      method,
      reqPath,
      payload,
      timeoutMs,
      maxResponseBytes: this.#maxResponseBytes,
      signal: options.signal,
    });
  }

  async health(opts = {}) {
    return this.#request("GET", "/v1/health", undefined, opts);
  }

  async servers(opts = {}) {
    const options = opts ?? {};
    const profile = resolveOptionalString(options.profile, this.#profile, "profile");
    const cwd = resolveOptionalString(options.cwd, this.#cwd, "cwd");
    const params = new URLSearchParams();
    if (profile) {
      params.set("profile", profile);
    }
    if (cwd) {
      params.set("cwd", cwd);
    }
    const qs = params.toString();
    return this.#request("GET", qs ? `/v1/servers?${qs}` : "/v1/servers", undefined, options);
  }

  async sync(opts = {}) {
    const options = opts ?? {};
    const server = resolveOptionalString(options.server, undefined, "server");
    const cwd = resolveOptionalString(options.cwd, this.#cwd, "cwd");
    const payload = {};
    if (server) {
      payload.server = server;
    }
    if (cwd) {
      payload.cwd = cwd;
    }
    return this.#request("POST", "/v1/sync", payload, options);
  }

  async discover(opts = {}) {
    const options = opts ?? {};
    const query = resolveOptionalString(options.query, undefined, "query");
    const server = resolveOptionalString(options.server, undefined, "server");
    const profile = resolveOptionalString(options.profile, this.#profile, "profile");
    const cwd = resolveOptionalString(options.cwd, this.#cwd, "cwd");
    const limit = validateOptionalNonNegativeInteger(options.limit, "limit");

    const payload = {};
    if (query) {
      payload.query = query;
    }
    if (server) {
      payload.server = server;
    }
    if (options.ids !== undefined) {
      if (!Array.isArray(options.ids) || !options.ids.every((id) => typeof id === "string")) {
        throw new TypeError("ids must be an array of strings");
      }
      if (options.ids.length > 0) {
        payload.ids = options.ids;
      }
    }
    if (limit !== undefined) {
      payload.limit = limit;
    }
    if (profile) {
      payload.profile = profile;
    }
    if (cwd) {
      payload.cwd = cwd;
    }
    return this.#request("POST", "/v1/tools/discover", payload, options);
  }

  async call(opts) {
    if (!opts || typeof opts !== "object") {
      throw new TypeError("call options object is required");
    }
    if (typeof opts.id !== "string" || opts.id.trim() === "") {
      throw new TypeError("id must be a non-empty string");
    }
    const maxBytes = validateOptionalNonNegativeInteger(opts.maxBytes, "maxBytes");
    const tier = resolveOptionalString(opts.tier, undefined, "tier");
    const profile = resolveOptionalString(opts.profile, this.#profile, "profile");
    const cwd = resolveOptionalString(opts.cwd, this.#cwd, "cwd");

    const payload = { id: opts.id.trim() };
    if (opts.args !== undefined) {
      if (typeof opts.args !== "object" || opts.args === null || Array.isArray(opts.args)) {
        throw new TypeError("args must be a plain JSON object");
      }
      payload.args = opts.args;
    }
    if (tier) {
      payload.tier = tier;
    }
    if (maxBytes !== undefined) {
      payload.max_bytes = maxBytes;
    }
    if (profile) {
      payload.profile = profile;
    }
    if (cwd) {
      payload.cwd = cwd;
    }
    return this.#request("POST", "/v1/tools/call", payload, opts);
  }

  async getResult(resultId, opts = {}) {
    if (typeof resultId !== "string" || resultId.trim() === "") {
      throw new TypeError("resultId must be a non-empty string");
    }
    const options = opts ?? {};
    const select = resolveOptionalString(options.select, undefined, "select");
    const offset = validateOptionalNonNegativeInteger(options.offset, "offset");
    const maxBytes = validateOptionalNonNegativeInteger(options.maxBytes, "maxBytes");

    const params = new URLSearchParams();
    if (select) {
      params.set("select", select);
    }
    if (offset !== undefined) {
      params.set("offset", String(offset));
    }
    if (maxBytes !== undefined) {
      params.set("max_bytes", String(maxBytes));
    }
    const qs = params.toString();
    const basePath = `/v1/results/${encodeURIComponent(resultId.trim())}`;
    return this.#request("GET", qs ? `${basePath}?${qs}` : basePath, undefined, options);
  }

  async reload(opts = {}) {
    return this.#request("POST", "/v1/reload", undefined, opts);
  }
}

/**
 * Constructs a HubClient and, unless verify is false, verifies daemon connectivity via health().
 *
 * @param {import("./index.d.ts").ConnectHubOptions} [opts]
 * @returns {Promise<HubClient>}
 */
export async function connectHub(opts = {}) {
  const options = opts ?? {};
  const { verify = true, signal, ...clientOpts } = options;
  const client = new HubClient(clientOpts);
  if (verify) {
    await client.health({ timeoutMs: clientOpts.timeoutMs, signal });
  }
  return client;
}
