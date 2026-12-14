/**
 * Zero-dependency TypeScript client for aegis-gate inference and Admin Control Plane.
 */

import { AegisError, buildAegisError } from "./errors.js";
import { parseSseStream } from "./sse.js";
import type {
  AdminOverview,
  AegisClientOptions,
  AegisResponse,
  AegisResponseMeta,
  AlertDelivery,
  AuditEvent,
  CacheStatus,
  ChatCompletionChunk,
  ChatCompletionRequest,
  ChatCompletionResponse,
  ClearCacheResponse,
  CreateKeyRequest,
  CreateKeyResponse,
  CreateTenantRequest,
  EmbeddingRequest,
  EmbeddingResponse,
  HealthResponse,
  ListAuditParams,
  ListUsageParams,
  ModelsListResponse,
  RateLimitMetadata,
  ReadinessResponse,
  ReloadConfigResponse,
  RequestOptions,
  ResponsesRequest,
  ResponsesResponse,
  RevokeKeyResponse,
  Tenant,
  TenantWithSpend,
  UpdateTenantRequest,
  UpstreamActionResponse,
  UpstreamStatus,
  UsageRecord,
  VirtualKey,
} from "./types.js";

function parseIntHeader(headers: Headers, name: string): number | undefined {
  const raw = headers.get(name);
  if (raw === null || raw.trim() === "") return undefined;
  const parsed = Number.parseInt(raw, 10);
  return Number.isNaN(parsed) ? undefined : parsed;
}

function parseCacheHeader(headers: Headers): CacheStatus | undefined {
  const raw = headers.get("x-aegis-cache")?.toUpperCase();
  if (raw === "HIT" || raw === "SEMANTIC_HIT" || raw === "MISS" || raw === "BYPASS") {
    return raw;
  }
  return undefined;
}

function extractResponseMeta(response: Response): AegisResponseMeta {
  const { headers, status } = response;
  const guardrailsRaw = headers.get("x-aegis-guardrails");
  const guardrails = guardrailsRaw
    ? guardrailsRaw
        .split(",")
        .map((s) => s.trim())
        .filter((s) => s.length > 0)
    : [];

  const rateLimit: RateLimitMetadata = {
    limitRequests: parseIntHeader(headers, "x-ratelimit-limit-requests"),
    remainingRequests: parseIntHeader(headers, "x-ratelimit-remaining-requests"),
    limitTokens: parseIntHeader(headers, "x-ratelimit-limit-tokens"),
    remainingTokens: parseIntHeader(headers, "x-ratelimit-remaining-tokens"),
  };

  const scoreRaw = headers.get("x-aegis-cache-score");
  const parsedScore = scoreRaw !== null ? Number.parseFloat(scoreRaw) : Number.NaN;

  return {
    status,
    traceId: headers.get("x-aegis-trace-id") ?? undefined,
    upstream: headers.get("x-aegis-upstream") ?? undefined,
    cache: parseCacheHeader(headers),
    cacheScore: Number.isFinite(parsedScore) ? parsedScore : undefined,
    hedged: headers.get("x-aegis-hedged")?.toLowerCase() === "true",
    guardrails,
    rateLimit,
    headers,
  };
}

async function readErrorBody(response: Response): Promise<unknown> {
  const text = await response.text();
  if (!text) return undefined;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return text;
  }
}

export class AegisAdminClient {
  private readonly requestJson: <T>(
    method: string,
    path: string,
    body: unknown,
    opts: RequestOptions | undefined,
    useAdminAuth: boolean,
  ) => Promise<AegisResponse<T>>;

  constructor(
    requestJson: <T>(
      method: string,
      path: string,
      body: unknown,
      opts: RequestOptions | undefined,
      useAdminAuth: boolean,
    ) => Promise<AegisResponse<T>>,
  ) {
    this.requestJson = requestJson;
  }

  async overview(opts?: RequestOptions): Promise<AdminOverview> {
    const res = await this.requestJson<AdminOverview>("GET", "/admin/overview", undefined, opts, true);
    return res.data;
  }

  async listUpstreams(opts?: RequestOptions): Promise<UpstreamStatus[]> {
    const res = await this.requestJson<{ upstreams: UpstreamStatus[] }>(
      "GET",
      "/admin/upstreams",
      undefined,
      opts,
      true,
    );
    return res.data.upstreams;
  }

  async tripUpstream(name: string, opts?: RequestOptions): Promise<UpstreamActionResponse> {
    const encoded = encodeURIComponent(name);
    const res = await this.requestJson<UpstreamActionResponse>(
      "POST",
      `/admin/upstreams/${encoded}/trip`,
      undefined,
      opts,
      true,
    );
    return res.data;
  }

  async resetUpstream(name: string, opts?: RequestOptions): Promise<UpstreamActionResponse> {
    const encoded = encodeURIComponent(name);
    const res = await this.requestJson<UpstreamActionResponse>(
      "POST",
      `/admin/upstreams/${encoded}/reset`,
      undefined,
      opts,
      true,
    );
    return res.data;
  }

  async listTenants(opts?: RequestOptions): Promise<TenantWithSpend[]> {
    const res = await this.requestJson<{ tenants: TenantWithSpend[] }>(
      "GET",
      "/admin/tenants",
      undefined,
      opts,
      true,
    );
    return res.data.tenants;
  }

  async createTenant(req: CreateTenantRequest, opts?: RequestOptions): Promise<Tenant> {
    const res = await this.requestJson<{ tenant: Tenant }>("POST", "/admin/tenants", req, opts, true);
    return res.data.tenant;
  }

  async updateTenant(
    tenantId: string,
    req: UpdateTenantRequest,
    opts?: RequestOptions,
  ): Promise<Tenant> {
    const encoded = encodeURIComponent(tenantId);
    const res = await this.requestJson<{ tenant: Tenant }>(
      "PATCH",
      `/admin/tenants/${encoded}`,
      req,
      opts,
      true,
    );
    return res.data.tenant;
  }

  async listKeys(tenantId?: string, opts?: RequestOptions): Promise<VirtualKey[]> {
    const query = tenantId ? `?tenant_id=${encodeURIComponent(tenantId)}` : "";
    const res = await this.requestJson<{ keys: VirtualKey[] }>(
      "GET",
      `/admin/keys${query}`,
      undefined,
      opts,
      true,
    );
    return res.data.keys;
  }

  async createKey(req: CreateKeyRequest, opts?: RequestOptions): Promise<CreateKeyResponse> {
    const res = await this.requestJson<CreateKeyResponse>("POST", "/admin/keys", req, opts, true);
    return res.data;
  }

  async revokeKey(keyId: string, opts?: RequestOptions): Promise<RevokeKeyResponse> {
    const encoded = encodeURIComponent(keyId);
    const res = await this.requestJson<RevokeKeyResponse>(
      "DELETE",
      `/admin/keys/${encoded}`,
      undefined,
      opts,
      true,
    );
    return res.data;
  }

  async listUsage(params?: ListUsageParams, opts?: RequestOptions): Promise<UsageRecord[]> {
    const qs = new URLSearchParams();
    if (params?.tenantId) qs.set("tenant_id", params.tenantId);
    if (params?.limit !== undefined) qs.set("limit", String(params.limit));
    const suffix = qs.size > 0 ? `?${qs.toString()}` : "";
    const res = await this.requestJson<{ usage: UsageRecord[] }>(
      "GET",
      `/admin/usage${suffix}`,
      undefined,
      opts,
      true,
    );
    return res.data.usage;
  }

  async listAuditEvents(params?: ListAuditParams, opts?: RequestOptions): Promise<AuditEvent[]> {
    const qs = new URLSearchParams();
    if (params?.limit !== undefined) qs.set("limit", String(params.limit));
    const suffix = qs.size > 0 ? `?${qs.toString()}` : "";
    const res = await this.requestJson<{ events: AuditEvent[] }>(
      "GET",
      `/admin/audit${suffix}`,
      undefined,
      opts,
      true,
    );
    return res.data.events;
  }

  async clearCache(opts?: RequestOptions): Promise<ClearCacheResponse> {
    const res = await this.requestJson<ClearCacheResponse>(
      "POST",
      "/admin/cache/clear",
      undefined,
      opts,
      true,
    );
    return res.data;
  }

  async reloadConfig(opts?: RequestOptions): Promise<ReloadConfigResponse> {
    const res = await this.requestJson<ReloadConfigResponse>(
      "POST",
      "/admin/config/reload",
      undefined,
      opts,
      true,
    );
    return res.data;
  }

  async listAlerts(limit?: number, opts?: RequestOptions): Promise<AlertDelivery[]> {
    const suffix = limit !== undefined ? `?limit=${limit}` : "";
    const res = await this.requestJson<{ alerts: AlertDelivery[] }>(
      "GET",
      `/admin/alerts${suffix}`,
      undefined,
      opts,
      true,
    );
    return res.data.alerts;
  }
}

export class AegisClient {
  private readonly baseUrl: string;
  private readonly apiKey: string | undefined;
  private readonly adminToken: string | undefined;
  private readonly timeoutMs: number;
  private readonly defaultHeaders: Record<string, string>;
  private readonly fetchImpl: typeof globalThis.fetch;

  public readonly admin: AegisAdminClient;

  constructor(options: AegisClientOptions) {
    if (!options.baseUrl || options.baseUrl.trim() === "") {
      throw new Error("AegisClient requires a non-empty baseUrl");
    }
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.apiKey = options.apiKey;
    this.adminToken = options.adminToken;
    this.timeoutMs = options.timeoutMs ?? 60_000;
    this.defaultHeaders = { ...(options.defaultHeaders ?? {}) };
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);

    this.admin = new AegisAdminClient(this.requestJson.bind(this));
  }

  private buildHeaders(
    opts: RequestOptions | undefined,
    useAdminAuth: boolean,
    hasBody: boolean,
    accept?: string,
  ): Record<string, string> {
    const headers: Record<string, string> = { ...this.defaultHeaders };
    const token = useAdminAuth ? (this.adminToken ?? this.apiKey) : this.apiKey;
    if (token) {
      headers["Authorization"] = `Bearer ${token}`;
    }
    if (hasBody) {
      headers["Content-Type"] = "application/json";
    }
    if (accept) {
      headers["Accept"] = accept;
    }
    if (opts?.traceparent) {
      headers["traceparent"] = opts.traceparent;
    }
    if (opts?.headers) {
      Object.assign(headers, opts.headers);
    }
    return headers;
  }

  private async executeFetch(
    method: string,
    path: string,
    body: unknown,
    opts: RequestOptions | undefined,
    useAdminAuth: boolean,
    accept?: string,
  ): Promise<Response> {
    const url = `${this.baseUrl}${path.startsWith("/") ? path : `/${path}`}`;
    const hasBody = body !== undefined;
    const headers = this.buildHeaders(opts, useAdminAuth, hasBody, accept);
    const timeoutMs = opts?.timeoutMs ?? this.timeoutMs;

    const controller = new AbortController();
    let timedOut = false;
    const timer =
      timeoutMs > 0
        ? setTimeout(() => {
            timedOut = true;
            controller.abort();
          }, timeoutMs)
        : undefined;

    const onExternalAbort = (): void => {
      controller.abort();
    };
    if (opts?.signal) {
      if (opts.signal.aborted) {
        controller.abort();
      } else {
        opts.signal.addEventListener("abort", onExternalAbort, { once: true });
      }
    }

    try {
      const response = await this.fetchImpl(url, {
        method,
        headers,
        body: hasBody ? JSON.stringify(body) : undefined,
        signal: controller.signal,
      });
      return response;
    } catch (err) {
      if (timedOut) {
        throw new AegisError(`Request to ${method} ${path} timed out after ${timeoutMs}ms`, {
          status: 504,
          errorType: "timeout_error",
          cause: err,
        });
      }
      throw err;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      opts?.signal?.removeEventListener("abort", onExternalAbort);
    }
  }

  private async requestJson<T>(
    method: string,
    path: string,
    body: unknown,
    opts: RequestOptions | undefined,
    useAdminAuth: boolean,
  ): Promise<AegisResponse<T>> {
    const response = await this.executeFetch(
      method,
      path,
      body,
      opts,
      useAdminAuth,
      "application/json",
    );

    if (!response.ok) {
      const errBody = await readErrorBody(response);
      throw buildAegisError(response.status, errBody, response.headers);
    }

    const data = (await response.json()) as T;
    return {
      data,
      meta: extractResponseMeta(response),
    };
  }

  /* ------------------------------------------------------------------------ */
  /* Inference API                                                            */
  /* ------------------------------------------------------------------------ */

  async chatCompletions(
    req: ChatCompletionRequest,
    opts?: RequestOptions,
  ): Promise<AegisResponse<ChatCompletionResponse>> {
    const payload: ChatCompletionRequest = { ...req, stream: false };
    return this.requestJson<ChatCompletionResponse>(
      "POST",
      "/v1/chat/completions",
      payload,
      opts,
      false,
    );
  }

  async *streamChatCompletions(
    req: ChatCompletionRequest,
    opts?: RequestOptions,
  ): AsyncGenerator<ChatCompletionChunk, AegisResponseMeta, void> {
    const payload: ChatCompletionRequest = { ...req, stream: true };
    const response = await this.executeFetch(
      "POST",
      "/v1/chat/completions",
      payload,
      opts,
      false,
      "text/event-stream",
    );

    if (!response.ok) {
      const errBody = await readErrorBody(response);
      throw buildAegisError(response.status, errBody, response.headers);
    }

    const meta = extractResponseMeta(response);
    if (!response.body) {
      throw new AegisError("Streaming response did not include a readable body", {
        status: response.status,
        traceId: meta.traceId,
      });
    }

    for await (const sseEvent of parseSseStream(response.body)) {
      const trimmed = sseEvent.data.trim();
      if (trimmed === "" || trimmed === "[DONE]") {
        if (trimmed === "[DONE]") {
          break;
        }
        continue;
      }
      const chunk = JSON.parse(trimmed) as ChatCompletionChunk;
      yield chunk;
    }

    return meta;
  }

  async embeddings(
    req: EmbeddingRequest,
    opts?: RequestOptions,
  ): Promise<AegisResponse<EmbeddingResponse>> {
    return this.requestJson<EmbeddingResponse>("POST", "/v1/embeddings", req, opts, false);
  }

  async responses(
    req: ResponsesRequest,
    opts?: RequestOptions,
  ): Promise<AegisResponse<ResponsesResponse>> {
    return this.requestJson<ResponsesResponse>("POST", "/v1/responses", req, opts, false);
  }

  async listModels(opts?: RequestOptions): Promise<AegisResponse<ModelsListResponse>> {
    return this.requestJson<ModelsListResponse>("GET", "/v1/models", undefined, opts, false);
  }

  async openApiSpec(opts?: RequestOptions): Promise<Record<string, unknown>> {
    const res = await this.requestJson<Record<string, unknown>>(
      "GET",
      "/openapi.json",
      undefined,
      opts,
      false,
    );
    return res.data;
  }

  /* ------------------------------------------------------------------------ */
  /* Health, Readiness & Prometheus Metrics                                   */
  /* ------------------------------------------------------------------------ */

  async health(opts?: RequestOptions): Promise<HealthResponse> {
    const res = await this.requestJson<HealthResponse>("GET", "/healthz", undefined, opts, false);
    return res.data;
  }

  async ready(opts?: RequestOptions): Promise<ReadinessResponse> {
    const response = await this.executeFetch(
      "GET",
      "/readyz",
      undefined,
      opts,
      false,
      "application/json",
    );
    // /readyz returns 200 (ready) or 503 (degraded) with the same JSON schema
    if (response.status === 200 || response.status === 503) {
      return (await response.json()) as ReadinessResponse;
    }
    const errBody = await readErrorBody(response);
    throw buildAegisError(response.status, errBody, response.headers);
  }

  async metricsText(opts?: RequestOptions): Promise<string> {
    const response = await this.executeFetch(
      "GET",
      "/metrics",
      undefined,
      opts,
      false,
      "text/plain",
    );
    if (!response.ok) {
      const errBody = await readErrorBody(response);
      throw buildAegisError(response.status, errBody, response.headers);
    }
    return response.text();
  }
}
