/**
 * Typed fetch client for the aegis-gate Admin Control Plane & Live Inference Playground.
 */

export type CircuitState = "closed" | "open" | "half_open";
export type KeyScope = "inference" | "admin" | "readonly";

export interface HealthResponse {
  status: string;
  version: string;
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
  cache_misses: number;
  guardrail_matches: number;
}

export interface CacheStats {
  enabled: boolean;
  size: number;
  max_entries: number;
  hits: number;
  misses: number;
  hit_rate: number;
}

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
  provider: string;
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

export interface CreateTenantPayload {
  name: string;
  rpm_limit?: number;
  tpm_limit?: number;
  daily_budget_usd?: number;
  monthly_budget_usd?: number;
  allowed_models?: string[];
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

export interface CreateKeyPayload {
  tenant_id: string;
  name: string;
  scopes: KeyScope[];
}

export interface CreateKeyResponse {
  key: VirtualKey;
  secret: string;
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

export interface PlaygroundResult {
  status: number;
  headers: Array<[string, string]>;
  content: string;
  rawJson?: unknown;
  elapsedMs: number;
}

const TOKEN_STORAGE_KEY = "aegis_admin_token";

export class ApiError extends Error {
  public readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

function extractMessage(body: unknown, status: number): string {
  if (typeof body === "object" && body !== null) {
    const rec = body as Record<string, unknown>;
    const err = rec["error"];
    if (typeof err === "object" && err !== null) {
      const msg = (err as Record<string, unknown>)["message"];
      if (typeof msg === "string" && msg.length > 0) return msg;
    }
    if (typeof rec["message"] === "string") return rec["message"];
  }
  return `Request failed with HTTP ${status}`;
}

export class ConsoleApi {
  getToken(): string {
    return window.sessionStorage.getItem(TOKEN_STORAGE_KEY) ?? "";
  }

  setToken(token: string): void {
    const trimmed = token.trim();
    if (trimmed) {
      window.sessionStorage.setItem(TOKEN_STORAGE_KEY, trimmed);
    } else {
      window.sessionStorage.removeItem(TOKEN_STORAGE_KEY);
    }
  }

  clearToken(): void {
    window.sessionStorage.removeItem(TOKEN_STORAGE_KEY);
  }

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    authRequired = true,
  ): Promise<T> {
    const headers: Record<string, string> = { Accept: "application/json" };
    if (authRequired) {
      const token = this.getToken();
      if (token) {
        headers["Authorization"] = `Bearer ${token}`;
      }
    }
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
    }

    const res = await fetch(path, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });

    const text = await res.text();
    let parsed: unknown = undefined;
    if (text) {
      try {
        parsed = JSON.parse(text) as unknown;
      } catch {
        parsed = text;
      }
    }

    if (!res.ok) {
      throw new ApiError(res.status, extractMessage(parsed, res.status));
    }
    return parsed as T;
  }

  health(): Promise<HealthResponse> {
    return this.request<HealthResponse>("GET", "/healthz", undefined, false);
  }

  overview(): Promise<AdminOverview> {
    return this.request<AdminOverview>("GET", "/admin/overview");
  }

  async listUpstreams(): Promise<UpstreamStatus[]> {
    const res = await this.request<{ upstreams: UpstreamStatus[] }>("GET", "/admin/upstreams");
    return res.upstreams;
  }

  tripUpstream(name: string): Promise<{ upstream: string; health: UpstreamHealthSnapshot }> {
    return this.request("POST", `/admin/upstreams/${encodeURIComponent(name)}/trip`);
  }

  resetUpstream(name: string): Promise<{ upstream: string; health: UpstreamHealthSnapshot }> {
    return this.request("POST", `/admin/upstreams/${encodeURIComponent(name)}/reset`);
  }

  async listTenants(): Promise<TenantWithSpend[]> {
    const res = await this.request<{ tenants: TenantWithSpend[] }>("GET", "/admin/tenants");
    return res.tenants;
  }

  async createTenant(payload: CreateTenantPayload): Promise<Tenant> {
    const res = await this.request<{ tenant: Tenant }>("POST", "/admin/tenants", payload);
    return res.tenant;
  }

  async listKeys(tenantId?: string): Promise<VirtualKey[]> {
    const qs = tenantId ? `?tenant_id=${encodeURIComponent(tenantId)}` : "";
    const res = await this.request<{ keys: VirtualKey[] }>("GET", `/admin/keys${qs}`);
    return res.keys;
  }

  createKey(payload: CreateKeyPayload): Promise<CreateKeyResponse> {
    return this.request<CreateKeyResponse>("POST", "/admin/keys", payload);
  }

  revokeKey(keyId: string): Promise<{ revoked: true; key_id: string }> {
    return this.request("DELETE", `/admin/keys/${encodeURIComponent(keyId)}`);
  }

  async listUsage(limit = 100): Promise<UsageRecord[]> {
    const res = await this.request<{ usage: UsageRecord[] }>("GET", `/admin/usage?limit=${limit}`);
    return res.usage;
  }

  async listAudit(limit = 100): Promise<AuditEvent[]> {
    const res = await this.request<{ events: AuditEvent[] }>("GET", `/admin/audit?limit=${limit}`);
    return res.events;
  }

  clearCache(): Promise<{ cleared: true }> {
    return this.request("POST", "/admin/cache/clear");
  }

  async runPlayground(params: {
    apiKey: string;
    model: string;
    systemPrompt: string;
    userMessage: string;
    temperature: number;
    stream: boolean;
    onChunk?: (delta: string, headers: Array<[string, string]>) => void;
  }): Promise<PlaygroundResult> {
    const started = performance.now();
    const messages: Array<{ role: string; content: string }> = [];
    if (params.systemPrompt.trim()) {
      messages.push({ role: "system", content: params.systemPrompt.trim() });
    }
    messages.push({ role: "user", content: params.userMessage });

    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      Accept: params.stream ? "text/event-stream" : "application/json",
    };
    if (params.apiKey.trim()) {
      headers["Authorization"] = `Bearer ${params.apiKey.trim()}`;
    }

    const res = await fetch("/v1/chat/completions", {
      method: "POST",
      headers,
      body: JSON.stringify({
        model: params.model,
        messages,
        temperature: params.temperature,
        stream: params.stream,
      }),
    });

    const interestingHeaderNames = [
      "x-aegis-trace-id",
      "x-aegis-upstream",
      "x-aegis-cache",
      "x-aegis-guardrails",
      "x-ratelimit-limit-requests",
      "x-ratelimit-remaining-requests",
      "x-ratelimit-limit-tokens",
      "x-ratelimit-remaining-tokens",
      "retry-after",
      "content-type",
    ];
    const capturedHeaders: Array<[string, string]> = [];
    for (const name of interestingHeaderNames) {
      const val = res.headers.get(name);
      if (val !== null) {
        capturedHeaders.push([name, val]);
      }
    }

    if (!res.ok) {
      const text = await res.text();
      let parsed: unknown = text;
      try {
        parsed = JSON.parse(text) as unknown;
      } catch {
        // leave as string
      }
      return {
        status: res.status,
        headers: capturedHeaders,
        content: extractMessage(parsed, res.status),
        rawJson: parsed,
        elapsedMs: performance.now() - started,
      };
    }

    if (!params.stream) {
      const json = (await res.json()) as {
        choices?: Array<{ message?: { content?: string | null } }>;
      };
      const content = json.choices?.[0]?.message?.content ?? JSON.stringify(json, null, 2);
      return {
        status: res.status,
        headers: capturedHeaders,
        content,
        rawJson: json,
        elapsedMs: performance.now() - started,
      };
    }

    // Streaming SSE reader
    if (!res.body) {
      return {
        status: res.status,
        headers: capturedHeaders,
        content: "",
        elapsedMs: performance.now() - started,
      };
    }

    const reader = res.body.getReader();
    const decoder = new TextDecoder("utf-8");
    let buffer = "";
    let fullContent = "";

    const handleSseLine = (rawLine: string): void => {
      const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine;
      if (!line.startsWith("data:")) return;
      const payload = line.slice(5).trim();
      if (!payload || payload === "[DONE]") return;
      try {
        const chunk = JSON.parse(payload) as {
          choices?: Array<{ delta?: { content?: string | null } }>;
        };
        const delta = chunk.choices?.[0]?.delta?.content ?? "";
        if (delta) {
          fullContent += delta;
          params.onChunk?.(delta, capturedHeaders);
        }
      } catch {
        // Ignore malformed SSE lines
      }
    };

    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        if (value) {
          buffer += decoder.decode(value, { stream: true });
          let idx = buffer.indexOf("\n");
          while (idx !== -1) {
            handleSseLine(buffer.slice(0, idx));
            buffer = buffer.slice(idx + 1);
            idx = buffer.indexOf("\n");
          }
        }
      }
      buffer += decoder.decode();
      if (buffer.trim()) {
        for (const line of buffer.split("\n")) {
          handleSseLine(line);
        }
      }
    } finally {
      reader.releaseLock();
    }

    return {
      status: res.status,
      headers: capturedHeaders,
      content: fullContent,
      elapsedMs: performance.now() - started,
    };
  }
}
