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
  timeoutMs?: number;
  cwd?: string;
  profile?: string;
  maxResponseBytes?: number;
}

export interface ConnectHubOptions extends HubClientOptions {
  verify?: boolean;
  signal?: AbortSignal;
}

export interface RequestOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface ServersOptions extends RequestOptions {
  profile?: string;
  cwd?: string;
}

export interface SyncOptions extends RequestOptions {
  server?: string;
  cwd?: string;
}

export interface DiscoverOptions extends RequestOptions {
  query?: string;
  server?: string;
  ids?: string[];
  limit?: number;
  profile?: string;
  cwd?: string;
}

export type ToolTier = "read" | "write" | "destructive";

export interface ToolCallOptions extends RequestOptions {
  id: string;
  args?: Record<string, unknown>;
  tier?: ToolTier;
  maxBytes?: number;
  profile?: string;
  cwd?: string;
}

export interface GetResultOptions extends RequestOptions {
  select?: string;
  offset?: number;
  maxBytes?: number;
}

export interface HealthResponse {
  status: string;
  version: string;
  pid: number;
  uptime_seconds: number;
}

export interface ServerStatus {
  name: string;
  transport: "stdio" | "http" | string;
  url?: string;
  auth?: "none" | "bearer" | "oauth" | string;
  scope: "session" | "shared" | string;
  source?: "global" | "repo" | string;
  profiles?: string[];
  tags?: string[];
  max_inflight: number;
  state: string;
  tool_count: number;
  inflight: number;
  last_error?: string;
}

export interface ServersResponse {
  servers: ServerStatus[];
}

export interface TierCounts {
  read: number;
  write: number;
  destructive: number;
}

export interface DriftEntry {
  server: string;
  tool: string;
  tool_id: string;
  kind: string;
  old_hash?: string;
  new_hash: string;
  old_tier?: ToolTier | string;
  new_tier: ToolTier | string;
  override_invalidated?: boolean;
}

export interface CandidateOverride {
  server: string;
  tool: string;
  tool_id: string;
  definition_hash: string;
}

export interface ServerSyncReport {
  server: string;
  status: "ok" | "error" | "auth_required" | string;
  tool_count: number;
  tiers: TierCounts;
  added?: number;
  removed?: number;
  drift?: DriftEntry[];
  candidate_overrides?: CandidateOverride[];
  error?: string;
}

export interface SyncReport {
  synced_at: string;
  servers: ServerSyncReport[];
  failed: number;
}

export interface ServerSummary {
  name: string;
  status: "indexed" | "unindexed" | "error" | "auth_required" | "untrusted" | string;
  tool_count: number;
  tags?: string[];
  profiles?: string[];
  last_error?: string;
}

export interface ToolMatch {
  id: string;
  server: string;
  name: string;
  tier: ToolTier | string;
  signature: string;
  summary?: string;
}

export interface ToolAnnotations {
  title?: string;
  readOnlyHint?: boolean;
  destructiveHint?: boolean;
  idempotentHint?: boolean;
  openWorldHint?: boolean;
}

export interface ToolDetail {
  id: string;
  server: string;
  name: string;
  tier: ToolTier | string;
  signature: string;
  description?: string;
  input_schema?: unknown;
  output_schema?: unknown;
  annotations?: ToolAnnotations;
  definition_hash: string;
}

export interface SearchResponse {
  servers?: ServerSummary[];
  matches?: ToolMatch[];
  tools?: ToolDetail[];
  not_found?: string[];
  total_matches?: number;
  /** What to try next, when nothing matched or the matches were cut off. */
  hint?: string;
}

export interface TextContent {
  type: "text";
  text: string;
  [key: string]: unknown;
}

export interface ImageContent {
  type: "image";
  data: string;
  mimeType: string;
  [key: string]: unknown;
}

export interface AudioContent {
  type: "audio";
  data: string;
  mimeType: string;
  [key: string]: unknown;
}

export interface ResourceLinkContent {
  type: "resource_link";
  uri: string;
  name?: string;
  description?: string;
  mimeType?: string;
  [key: string]: unknown;
}

export interface EmbeddedResource {
  uri: string;
  mimeType?: string;
  text?: string;
  blob?: string;
  [key: string]: unknown;
}

export interface EmbeddedResourceContent {
  type: "resource";
  resource: EmbeddedResource;
  [key: string]: unknown;
}

export interface GenericContent {
  type: string;
  [key: string]: unknown;
}

export type ContentBlock =
  | TextContent
  | ImageContent
  | AudioContent
  | ResourceLinkContent
  | EmbeddedResourceContent
  | GenericContent;

export interface ToolCallResponse {
  tool_id: string;
  tier: ToolTier | string;
  is_error?: boolean;
  content?: ContentBlock[];
  structured_content?: unknown;
  result_id?: string;
  unlisted_arguments?: string[];
  argument_note?: string;
}

export interface SliceResult {
  result_id: string;
  tool_id?: string;
  total_bytes: number;
  offset?: number;
  returned_bytes: number;
  truncated: boolean;
  next_offset?: number;
  content: string;
}

export interface ReloadResponse {
  status: string;
  server_count: number;
  evicted_shared?: string[];
}

export interface HubErrorDetails {
  status?: number;
  method?: string;
  path?: string;
  body?: unknown;
  cause?: unknown;
}

export class HubError extends Error {
  readonly status: number;
  readonly method: string;
  readonly path: string;
  readonly authRequired: boolean;
  readonly policyDenied: boolean;
  readonly body?: unknown;

  constructor(message: string, details?: HubErrorDetails);
}

export function resolveRuntimeDir(
  env?: NodeJS.ProcessEnv,
  opts?: RuntimeDirOptions,
): string;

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
