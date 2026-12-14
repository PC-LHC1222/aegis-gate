/**
 * Strict TypeScript definitions for the aegis-gate Inference API,
 * Telemetry Probes, and Admin Control Plane.
 */

export type ProviderType = "openai" | "anthropic" | "gemini";
export type CircuitState = "closed" | "open" | "half_open";
export type GuardrailAction = "audit" | "redact" | "block";
export type KeyScope = "inference" | "admin" | "readonly";
export type CacheStatus = "HIT" | "SEMANTIC_HIT" | "MISS" | "BYPASS";

export interface AegisClientOptions {
  /** Base URL of the aegis-gate server (e.g. "http://127.0.0.1:8080"). */
  baseUrl: string;
  /** Virtual API key (ag_...) or admin token for Authorization: Bearer. */
  apiKey?: string;
  /** Optional dedicated admin token for client.admin.* calls (falls back to apiKey). */
  adminToken?: string;
  /** Default request timeout in milliseconds (default: 60000). */
  timeoutMs?: number;
  /** Additional default headers sent on every request. */
  defaultHeaders?: Record<string, string>;
  /** Optional custom fetch implementation (defaults to globalThis.fetch). */
  fetch?: typeof globalThis.fetch;
}

export interface RequestOptions {
  /** Optional AbortSignal to cancel the in-flight request. */
  signal?: AbortSignal;
  /** Per-request timeout override in milliseconds. */
  timeoutMs?: number;
  /** Optional W3C traceparent header value for distributed tracing. */
  traceparent?: string;
  /** Additional per-request headers. */
  headers?: Record<string, string>;
}

export interface RateLimitMetadata {
  limitRequests?: number;
  remainingRequests?: number;
  limitTokens?: number;
  remainingTokens?: number;
}

export interface AegisResponseMeta {
  status: number;
  traceId?: string;
  upstream?: string;
  cache?: CacheStatus;
  cacheScore?: number;
  hedged?: boolean;
  guardrails: string[];
  rateLimit: RateLimitMetadata;
  headers: Headers;
}

export interface AegisResponse<T> {
  data: T;
  meta: AegisResponseMeta;
}

/* -------------------------------------------------------------------------- */
/* Inference API (/v1/*)                                                      */
/* -------------------------------------------------------------------------- */

export type ChatRole = "system" | "developer" | "user" | "assistant" | "tool";

export interface ChatContentPart {
  type: "text" | "image_url";
  text?: string;
  image_url?: { url: string; detail?: "auto" | "low" | "high" };
}

export interface ChatToolCall {
  id: string;
  type: "function";
  function: {
    name: string;
    arguments: string;
  };
}

export interface ChatMessage {
  role: ChatRole;
  content: string | ChatContentPart[] | null;
  name?: string;
  tool_call_id?: string;
  tool_calls?: ChatToolCall[];
}

export interface ChatCompletionRequest {
  model: string;
  messages: ChatMessage[];
  temperature?: number;
  top_p?: number;
  max_tokens?: number;
  max_completion_tokens?: number;
  stream?: boolean;
  stop?: string | string[];
  presence_penalty?: number;
  frequency_penalty?: number;
  user?: string;
  response_format?: {
    type: "text" | "json_object" | "json_schema";
    json_schema?: Record<string, unknown>;
  };
  tools?: Array<Record<string, unknown>>;
  tool_choice?: string | Record<string, unknown>;
  [key: string]: unknown;
}

export interface TokenUsage {
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
}

export interface ChatCompletionChoice {
  index: number;
  message: {
    role: string;
    content: string | null;
    tool_calls?: ChatToolCall[];
  };
  finish_reason: string | null;
}

export interface ChatCompletionResponse {
  id: string;
  object: "chat.completion" | string;
  created: number;
  model: string;
  choices: ChatCompletionChoice[];
  usage?: TokenUsage;
}

export interface ChatCompletionChunkDelta {
  role?: string;
  content?: string | null;
  tool_calls?: Array<{
    index?: number;
    id?: string;
    type?: string;
    function?: { name?: string; arguments?: string };
  }>;
}

export interface ChatCompletionChunkChoice {
  index: number;
  delta: ChatCompletionChunkDelta;
  finish_reason: string | null;
}

export interface ChatCompletionChunk {
  id: string;
  object: "chat.completion.chunk" | string;
  created: number;
  model: string;
  choices: ChatCompletionChunkChoice[];
  usage?: TokenUsage;
}

export interface EmbeddingRequest {
  model: string;
  input: string | string[];
  encoding_format?: "float" | "base64";
  dimensions?: number;
  user?: string;
}

export interface EmbeddingData {
  object: "embedding" | string;
  index: number;
  embedding: number[];
}

export interface EmbeddingResponse {
  object: "list" | string;
  data: EmbeddingData[];
  model: string;
  usage: {
    prompt_tokens: number;
    total_tokens: number;
  };
}

export interface ModelInfo {
  id: string;
  object: "model" | string;
  created: number;
  owned_by: string;
}

export interface ModelsListResponse {
  object: "list";
  data: ModelInfo[];
}

export interface ResponsesRequest {
  model: string;
  input: string | Array<string | { role: string; content: string | ChatContentPart[] }>;
  instructions?: string;
  temperature?: number;
  top_p?: number;
  max_output_tokens?: number;
  [key: string]: unknown;
}

export interface ResponsesOutputMessage {
  id: string;
  type: "message";
  status: "completed" | string;
  role: "assistant" | string;
  content: Array<{ type: "output_text"; text: string }>;
}

export interface ResponsesResponse {
  id: string;
  object: "response";
  created_at: number;
  status: "completed" | string;
  model: string;
  output_text: string;
  output: ResponsesOutputMessage[];
  usage: {
    input_tokens: number;
    output_tokens: number;
    total_tokens: number;
  };
}

/* -------------------------------------------------------------------------- */
/* Probes & Telemetry                                                         */
/* -------------------------------------------------------------------------- */

export interface HealthResponse {
  status: "ok" | string;
  version: string;
}

export interface ReadinessResponse {
  status: "ready" | "degraded" | string;
  healthy_upstreams: number;
}

export interface MetricsSnapshot {
  uptime_seconds: number;
  active_requests: number;
  total_requests: number;
  error_requests: number;
  error_rate: number;
  total_tokens: number;
  total_cost_usd: number;
  avg_latency_ms: number;
  cache_hits: number;
  semantic_cache_hits?: number;
  cache_misses: number;
  guardrail_matches: number;
  shadow_requests?: number;
  hedged_wins?: number;
}

export interface CacheStats {
  enabled: boolean;
  semantic_enabled?: boolean;
  size: number;
  max_entries: number;
  hits: number;
  semantic_hits?: number;
  misses: number;
  hit_rate: number;
}

/* -------------------------------------------------------------------------- */
/* Admin Control Plane (/admin/*)                                             */
/* -------------------------------------------------------------------------- */

export interface UpstreamHealthSnapshot {
  name: string;
  state: CircuitState;
  window_requests: number;
  window_failures: number;
  error_rate: number;
  ewma_latency_ms: number;
  opened_at: number | null;
  manual_override: boolean;
}

export interface UpstreamStatus {
  name: string;
  provider: ProviderType;
  base_url: string;
  models: string[];
  priority: number;
  weight: number;
  enabled: boolean;
  health: UpstreamHealthSnapshot;
}

export interface AdminOverview {
  metrics: MetricsSnapshot;
  cache: CacheStats;
  upstreams: UpstreamStatus[];
  tenants_count: number;
  keys_count: number;
}

export interface UpstreamActionResponse {
  upstream: string;
  health: UpstreamHealthSnapshot;
}

export interface Tenant {
  id: string;
  name: string;
  rpm_limit: number;
  tpm_limit: number;
  daily_budget_usd: number;
  monthly_budget_usd: number;
  allowed_models: string[];
  enabled: boolean;
  created_at: number;
}

export interface TenantWithSpend extends Tenant {
  daily_spend_usd: number;
  monthly_spend_usd: number;
}

export interface CreateTenantRequest {
  name: string;
  rpm_limit?: number;
  tpm_limit?: number;
  daily_budget_usd?: number;
  monthly_budget_usd?: number;
  allowed_models?: string[];
}

export interface UpdateTenantRequest {
  rpm_limit?: number;
  tpm_limit?: number;
  daily_budget_usd?: number;
  monthly_budget_usd?: number;
  allowed_models?: string[];
  enabled?: boolean;
}

export interface VirtualKey {
  id: string;
  tenant_id: string;
  name: string;
  key_prefix: string;
  scopes: KeyScope[];
  revoked: boolean;
  created_at: number;
  last_used_at: number | null;
}

export interface CreateKeyRequest {
  tenant_id: string;
  name: string;
  scopes?: KeyScope[];
}

export interface CreateKeyResponse {
  key: VirtualKey;
  secret: string;
}

export interface RevokeKeyResponse {
  revoked: true;
  key_id: string;
}

export interface UsageRecord {
  id: string;
  timestamp: number;
  trace_id: string;
  tenant_id: string;
  key_id: string;
  upstream: string;
  model: string;
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
  cost_usd: number;
  latency_ms: number;
  status_code: number;
  cached: boolean;
  streamed: boolean;
}

export interface AuditEvent {
  id: string;
  timestamp: number;
  trace_id: string;
  tenant_id: string;
  event_type: string;
  severity: string;
  details: Record<string, unknown>;
}

export interface ClearCacheResponse {
  cleared: true;
}

export interface ReloadConfigResponse {
  reloaded: boolean;
  config_path: string | null;
  upstreams: number;
  routing_strategy: string;
}

export interface AlertDelivery {
  timestamp: number;
  event_type: string;
  dedupe_key: string;
  delivered: boolean;
  status_code: number | null;
  payload: Record<string, unknown>;
}

export interface ListUsageParams {
  tenantId?: string;
  limit?: number;
}

export interface ListAuditParams {
  limit?: number;
}
