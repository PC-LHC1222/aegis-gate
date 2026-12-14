import assert from "node:assert/strict";
import http from "node:http";
import { after, before, describe, it } from "node:test";
import {
  AegisAuthError,
  AegisBudgetExceededError,
  AegisClient,
  AegisGuardrailError,
  AegisRateLimitError,
  AegisUpstreamError,
} from "../src/index.js";
import type {
  AuditEvent,
  TenantWithSpend,
  UpstreamStatus,
  UsageRecord,
  VirtualKey,
} from "../src/index.js";

interface MockState {
  upstreams: UpstreamStatus[];
  tenants: TenantWithSpend[];
  keys: VirtualKey[];
  usage: UsageRecord[];
  audit: AuditEvent[];
  readyDegraded: boolean;
  cacheClearedCount: number;
  nextError: {
    status: number;
    body: unknown;
    headers?: Record<string, string>;
  } | null;
}

function createInitialState(): MockState {
  return {
    upstreams: [
      {
        name: "openai-primary",
        provider: "openai",
        base_url: "https://api.openai.com",
        models: ["gpt-4o", "gpt-4o-mini"],
        priority: 1,
        weight: 100,
        enabled: true,
        health: {
          name: "openai-primary",
          state: "closed",
          window_requests: 12,
          window_failures: 0,
          error_rate: 0,
          ewma_latency_ms: 42.5,
          opened_at: null,
          manual_override: false,
        },
      },
    ],
    tenants: [
      {
        id: "ten_001",
        name: "acme-corp",
        rpm_limit: 120,
        tpm_limit: 240_000,
        daily_budget_usd: 100,
        monthly_budget_usd: 2000,
        allowed_models: ["*"],
        enabled: true,
        created_at: 1_700_000_000,
        daily_spend_usd: 12.34,
        monthly_spend_usd: 150.5,
      },
    ],
    keys: [
      {
        id: "key_001",
        tenant_id: "ten_001",
        name: "prod-backend",
        key_prefix: "ag_abcd1234",
        scopes: ["inference"],
        revoked: false,
        created_at: 1_700_000_100,
        last_used_at: 1_700_000_200,
      },
    ],
    usage: [
      {
        id: "usg_001",
        timestamp: 1_700_000_500,
        trace_id: "0123456789abcdef0123456789abcdef",
        tenant_id: "ten_001",
        key_id: "key_001",
        upstream: "openai-primary",
        model: "gpt-4o-mini",
        prompt_tokens: 25,
        completion_tokens: 15,
        total_tokens: 40,
        cost_usd: 0.00001275,
        latency_ms: 38.4,
        status_code: 200,
        cached: false,
        streamed: false,
      },
    ],
    audit: [
      {
        id: "aud_001",
        timestamp: 1_700_000_510,
        trace_id: "abcdef0123456789abcdef0123456789",
        tenant_id: "ten_001",
        event_type: "guardrail_triggered",
        severity: "medium",
        details: { model: "gpt-4o-mini", matches: [{ rule: "email", action: "redact", count: 1 }] },
      },
    ],
    readyDegraded: false,
    cacheClearedCount: 0,
    nextError: null,
  };
}

async function readBody(req: http.IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
  }
  return Buffer.concat(chunks).toString("utf-8");
}

function sendJson(
  res: http.ServerResponse,
  status: number,
  payload: unknown,
  headers: Record<string, string> = {},
): void {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(body).toString(),
    "X-Aegis-Trace-Id": "trace-abc-123",
    ...headers,
  });
  res.end(body);
}

describe("@aegis-gate/sdk", () => {
  let server: http.Server;
  let baseUrl: string;
  let state: MockState;
  let lastAuthHeader: string | undefined;
  let lastTraceparentHeader: string | undefined;

  before(async () => {
    state = createInitialState();

    server = http.createServer(async (req, res) => {
      const method = req.method ?? "GET";
      const parsedUrl = new URL(req.url ?? "/", "http://127.0.0.1");
      const path = parsedUrl.pathname;
      lastAuthHeader = req.headers.authorization;
      lastTraceparentHeader =
        typeof req.headers.traceparent === "string" ? req.headers.traceparent : undefined;

      if (state.nextError !== null) {
        const err = state.nextError;
        state.nextError = null;
        sendJson(res, err.status, err.body, err.headers);
        return;
      }

      if (method === "GET" && path === "/healthz") {
        sendJson(res, 200, { status: "ok", version: "0.1.0" });
        return;
      }

      if (method === "GET" && path === "/readyz") {
        if (state.readyDegraded) {
          sendJson(res, 503, { status: "degraded", healthy_upstreams: 0 });
        } else {
          sendJson(res, 200, { status: "ready", healthy_upstreams: 1 });
        }
        return;
      }

      if (method === "GET" && path === "/metrics") {
        const text =
          "# HELP aegis_active_requests Current in-flight gateway requests.\n" +
          "# TYPE aegis_active_requests gauge\n" +
          "aegis_active_requests 1\n";
        res.writeHead(200, { "Content-Type": "text/plain; version=0.0.4; charset=utf-8" });
        res.end(text);
        return;
      }

      if (method === "GET" && path === "/v1/models") {
        sendJson(res, 200, {
          object: "list",
          data: [
            { id: "gpt-4o", object: "model", created: 1_700_000_000, owned_by: "aegis-gate" },
            { id: "gpt-4o-mini", object: "model", created: 1_700_000_000, owned_by: "aegis-gate" },
          ],
        });
        return;
      }

      if (method === "POST" && path === "/v1/embeddings") {
        const body = JSON.parse(await readBody(req)) as { model: string; input: string | string[] };
        sendJson(
          res,
          200,
          {
            object: "list",
            model: body.model,
            data: [{ object: "embedding", index: 0, embedding: [0.1, 0.2, 0.3] }],
            usage: { prompt_tokens: 4, total_tokens: 4 },
          },
          {
            "X-Aegis-Upstream": "openai-primary",
            "X-Aegis-Cache": "MISS",
          },
        );
        return;
      }

      if (method === "POST" && path === "/v1/chat/completions") {
        const body = JSON.parse(await readBody(req)) as {
          model: string;
          stream?: boolean;
          messages: Array<{ role: string; content: string }>;
        };

        if (body.stream) {
          res.writeHead(200, {
            "Content-Type": "text/event-stream; charset=utf-8",
            "Cache-Control": "no-cache",
            "X-Aegis-Trace-Id": "stream-trace-999",
            "X-Aegis-Upstream": "openai-primary",
            "X-Aegis-Cache": "BYPASS",
          });

          const fullSse = [
            ": keep-alive comment\r\n\r\n",
            `data: ${JSON.stringify({
              id: "chatcmpl-1",
              object: "chat.completion.chunk",
              created: 1_700_000_000,
              model: body.model,
              choices: [{ index: 0, delta: { role: "assistant", content: "Hello " }, finish_reason: null }],
            })}\n\n`,
            `data: ${JSON.stringify({
              id: "chatcmpl-1",
              object: "chat.completion.chunk",
              created: 1_700_000_000,
              model: body.model,
              choices: [{ index: 0, delta: { content: "Aegis 🌍!" }, finish_reason: null }],
            })}\r\n\r\n`,
            `data: ${JSON.stringify({
              id: "chatcmpl-1",
              object: "chat.completion.chunk",
              created: 1_700_000_000,
              model: body.model,
              choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
            })}\n\n`,
            "data: [DONE]\n\n",
          ].join("");

          // Intentionally split into tiny 7-byte slices to test mid-UTF8 & mid-JSON reassembly
          const rawBytes = Buffer.from(fullSse, "utf-8");
          for (let offset = 0; offset < rawBytes.length; offset += 7) {
            res.write(rawBytes.subarray(offset, offset + 7));
            await new Promise((resolve) => setTimeout(resolve, 1));
          }
          res.end();
          return;
        }

        sendJson(
          res,
          200,
          {
            id: "chatcmpl-sync-1",
            object: "chat.completion",
            created: 1_700_000_000,
            model: body.model,
            choices: [
              {
                index: 0,
                message: { role: "assistant", content: "Gateway response OK" },
                finish_reason: "stop",
              },
            ],
            usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
          },
          {
            "X-Aegis-Trace-Id": "sync-trace-42",
            "X-Aegis-Upstream": "openai-primary",
            "X-Aegis-Cache": "HIT",
            "X-Aegis-Guardrails": "email, ssn",
            "X-RateLimit-Limit-Requests": "120",
            "X-RateLimit-Remaining-Requests": "119",
            "X-RateLimit-Limit-Tokens": "240000",
            "X-RateLimit-Remaining-Tokens": "239985",
          },
        );
        return;
      }

      // Admin Control Plane routes
      if (path.startsWith("/admin/")) {
        if (req.headers.authorization !== "Bearer admin-secret-token") {
          sendJson(res, 401, { error: { message: "Admin authentication required" } });
          return;
        }

        if (method === "GET" && path === "/admin/overview") {
          sendJson(res, 200, {
            metrics: {
              uptime_seconds: 123.45,
              active_requests: 2,
              total_requests: 50,
              error_requests: 1,
              error_rate: 0.02,
              total_tokens: 4200,
              total_cost_usd: 0.0125,
              avg_latency_ms: 41.2,
              cache_hits: 15,
              cache_misses: 35,
              guardrail_matches: 3,
            },
            cache: {
              enabled: true,
              size: 12,
              max_entries: 2048,
              hits: 15,
              misses: 35,
              hit_rate: 0.3,
            },
            upstreams: state.upstreams,
            tenants_count: state.tenants.length,
            keys_count: state.keys.length,
          });
          return;
        }

        if (method === "GET" && path === "/admin/upstreams") {
          sendJson(res, 200, { upstreams: state.upstreams });
          return;
        }

        if (method === "POST" && /^\/admin\/upstreams\/[^/]+\/(trip|reset)$/.test(path)) {
          const parts = path.split("/");
          const name = decodeURIComponent(parts[3] ?? "");
          const action = parts[4];
          const up = state.upstreams.find((u) => u.name === name);
          if (!up) {
            sendJson(res, 404, { error: { message: `Unknown upstream '${name}'` } });
            return;
          }
          if (action === "trip") {
            up.health = { ...up.health, state: "open", manual_override: true, opened_at: 1_700_001_000 };
          } else {
            up.health = { ...up.health, state: "closed", manual_override: false, opened_at: null };
          }
          sendJson(res, 200, { upstream: name, health: up.health });
          return;
        }

        if (method === "GET" && path === "/admin/tenants") {
          sendJson(res, 200, { tenants: state.tenants });
          return;
        }

        if (method === "POST" && path === "/admin/tenants") {
          const body = JSON.parse(await readBody(req)) as Record<string, unknown>;
          const created: TenantWithSpend = {
            id: `ten_00${state.tenants.length + 1}`,
            name: String(body["name"]),
            rpm_limit: Number(body["rpm_limit"] ?? 60),
            tpm_limit: Number(body["tpm_limit"] ?? 120_000),
            daily_budget_usd: Number(body["daily_budget_usd"] ?? 50),
            monthly_budget_usd: Number(body["monthly_budget_usd"] ?? 1000),
            allowed_models: Array.isArray(body["allowed_models"])
              ? (body["allowed_models"] as string[])
              : ["*"],
            enabled: true,
            created_at: 1_700_002_000,
            daily_spend_usd: 0,
            monthly_spend_usd: 0,
          };
          state.tenants.push(created);
          sendJson(res, 201, { tenant: created });
          return;
        }

        if (method === "PATCH" && path.startsWith("/admin/tenants/")) {
          const tid = decodeURIComponent(path.slice("/admin/tenants/".length));
          const body = JSON.parse(await readBody(req)) as Record<string, unknown>;
          const tenant = state.tenants.find((t) => t.id === tid);
          if (!tenant) {
            sendJson(res, 404, { error: { message: "Tenant not found" } });
            return;
          }
          if (body["rpm_limit"] !== undefined) tenant.rpm_limit = Number(body["rpm_limit"]);
          if (body["daily_budget_usd"] !== undefined) {
            tenant.daily_budget_usd = Number(body["daily_budget_usd"]);
          }
          if (body["enabled"] !== undefined) tenant.enabled = Boolean(body["enabled"]);
          sendJson(res, 200, { tenant });
          return;
        }

        if (method === "GET" && path === "/admin/keys") {
          const tid = parsedUrl.searchParams.get("tenant_id");
          const filtered = tid ? state.keys.filter((k) => k.tenant_id === tid) : state.keys;
          sendJson(res, 200, { keys: filtered });
          return;
        }

        if (method === "POST" && path === "/admin/keys") {
          const body = JSON.parse(await readBody(req)) as {
            tenant_id: string;
            name: string;
            scopes?: Array<"inference" | "admin" | "readonly">;
          };
          const created: VirtualKey = {
            id: `key_00${state.keys.length + 1}`,
            tenant_id: body.tenant_id,
            name: body.name,
            key_prefix: "ag_newkey00",
            scopes: body.scopes ?? ["inference"],
            revoked: false,
            created_at: 1_700_003_000,
            last_used_at: null,
          };
          state.keys.push(created);
          sendJson(res, 201, { key: created, secret: "ag_newkey00_supersecret_value" });
          return;
        }

        if (method === "DELETE" && path.startsWith("/admin/keys/")) {
          const kid = decodeURIComponent(path.slice("/admin/keys/".length));
          const key = state.keys.find((k) => k.id === kid);
          if (!key) {
            sendJson(res, 404, { error: { message: "Key not found" } });
            return;
          }
          key.revoked = true;
          sendJson(res, 200, { revoked: true, key_id: kid });
          return;
        }

        if (method === "GET" && path === "/admin/usage") {
          const tid = parsedUrl.searchParams.get("tenant_id");
          const limit = Number(parsedUrl.searchParams.get("limit") ?? "100");
          const rows = (tid ? state.usage.filter((u) => u.tenant_id === tid) : state.usage).slice(
            0,
            limit,
          );
          sendJson(res, 200, { usage: rows });
          return;
        }

        if (method === "GET" && path === "/admin/audit") {
          const limit = Number(parsedUrl.searchParams.get("limit") ?? "100");
          sendJson(res, 200, { events: state.audit.slice(0, limit) });
          return;
        }

        if (method === "POST" && path === "/admin/cache/clear") {
          state.cacheClearedCount += 1;
          sendJson(res, 200, { cleared: true });
          return;
        }
      }

      sendJson(res, 404, { error: { message: `Unhandled route ${method} ${path}` } });
    });

    await new Promise<void>((resolve) => {
      server.listen(0, "127.0.0.1", () => resolve());
    });
    const addr = server.address();
    assert.ok(addr && typeof addr === "object");
    baseUrl = `http://127.0.0.1:${addr.port}`;
  });

  after(async () => {
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
  });

  it("performs chat completions and parses all X-Aegis-* and X-RateLimit-* headers", async () => {
    const client = new AegisClient({ baseUrl, apiKey: "ag_test_inference_key" });
    const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const result = await client.chatCompletions(
      {
        model: "gpt-4o-mini",
        messages: [{ role: "user", content: "Hello" }],
      },
      { traceparent },
    );

    assert.equal(lastAuthHeader, "Bearer ag_test_inference_key");
    assert.equal(lastTraceparentHeader, traceparent);
    assert.equal(result.data.id, "chatcmpl-sync-1");
    assert.equal(result.data.choices[0]?.message.content, "Gateway response OK");
    assert.equal(result.meta.status, 200);
    assert.equal(result.meta.traceId, "sync-trace-42");
    assert.equal(result.meta.upstream, "openai-primary");
    assert.equal(result.meta.cache, "HIT");
    assert.deepEqual(result.meta.guardrails, ["email", "ssn"]);
    assert.deepEqual(result.meta.rateLimit, {
      limitRequests: 120,
      remainingRequests: 119,
      limitTokens: 240000,
      remainingTokens: 239985,
    });
  });

  it("reassembles SSE streaming chunks across arbitrary split TCP frames and UTF-8 boundaries", async () => {
    const client = new AegisClient({ baseUrl, apiKey: "ag_test_inference_key" });
    const gen = client.streamChatCompletions({
      model: "gpt-4o",
      messages: [{ role: "user", content: "Stream test" }],
    });

    const contents: string[] = [];
    let finishReason: string | null = null;
    while (true) {
      const step = await gen.next();
      if (step.done) {
        assert.equal(step.value.traceId, "stream-trace-999");
        assert.equal(step.value.upstream, "openai-primary");
        assert.equal(step.value.cache, "BYPASS");
        break;
      }
      const choice = step.value.choices[0];
      if (choice?.delta.content) {
        contents.push(choice.delta.content);
      }
      if (choice?.finish_reason) {
        finishReason = choice.finish_reason;
      }
    }

    assert.equal(contents.join(""), "Hello Aegis 🌍!");
    assert.equal(finishReason, "stop");
  });

  it("supports embeddings, listModels, health, ready (ok & degraded), and metricsText", async () => {
    const client = new AegisClient({ baseUrl, apiKey: "ag_test_inference_key" });

    const emb = await client.embeddings({ model: "text-embedding-3-small", input: "aegis" });
    assert.deepEqual(emb.data.data[0]?.embedding, [0.1, 0.2, 0.3]);
    assert.equal(emb.meta.upstream, "openai-primary");

    const models = await client.listModels();
    assert.equal(models.data.data.length, 2);
    assert.equal(models.data.data[0]?.id, "gpt-4o");

    const health = await client.health();
    assert.deepEqual(health, { status: "ok", version: "0.1.0" });

    const readyOk = await client.ready();
    assert.deepEqual(readyOk, { status: "ready", healthy_upstreams: 1 });

    state.readyDegraded = true;
    const readyDeg = await client.ready();
    assert.deepEqual(readyDeg, { status: "degraded", healthy_upstreams: 0 });
    state.readyDegraded = false;

    const metrics = await client.metricsText();
    assert.match(metrics, /aegis_active_requests 1/);
  });

  it("maps HTTP 401, 402, 400 guardrail, 429 rate-limit, and 503 upstream errors to typed subclasses", async () => {
    const client = new AegisClient({ baseUrl, apiKey: "ag_test_inference_key" });

    // 401 -> AegisAuthError
    state.nextError = {
      status: 401,
      body: { error: { type: "authentication_error", message: "Invalid API key" } },
    };
    await assert.rejects(
      () => client.chatCompletions({ model: "gpt-4o", messages: [{ role: "user", content: "hi" }] }),
      (err: unknown) =>
        err instanceof AegisAuthError &&
        err.status === 401 &&
        err.message === "Invalid API key" &&
        err.traceId === "trace-abc-123",
    );

    // 402 -> AegisBudgetExceededError
    state.nextError = {
      status: 402,
      body: { error: { type: "budget_exceeded", message: "Daily budget exceeded" } },
    };
    await assert.rejects(
      () => client.chatCompletions({ model: "gpt-4o", messages: [{ role: "user", content: "hi" }] }),
      (err: unknown) => err instanceof AegisBudgetExceededError && err.status === 402,
    );

    // 429 -> AegisRateLimitError with retryAfterSeconds
    state.nextError = {
      status: 429,
      body: { error: { type: "rate_limit_error", message: "RPM limit reached" } },
      headers: { "Retry-After": "12" },
    };
    await assert.rejects(
      () => client.chatCompletions({ model: "gpt-4o", messages: [{ role: "user", content: "hi" }] }),
      (err: unknown) =>
        err instanceof AegisRateLimitError &&
        err.status === 429 &&
        err.retryAfterSeconds === 12,
    );

    // 400 guardrail_violation -> AegisGuardrailError
    state.nextError = {
      status: 400,
      body: { error: { type: "guardrail_violation", message: "Blocked SSN" } },
      headers: { "X-Aegis-Guardrails": "ssn" },
    };
    await assert.rejects(
      () => client.chatCompletions({ model: "gpt-4o", messages: [{ role: "user", content: "hi" }] }),
      (err: unknown) =>
        err instanceof AegisGuardrailError &&
        err.status === 400 &&
        err.guardrails.includes("ssn"),
    );

    // 503 -> AegisUpstreamError
    state.nextError = {
      status: 503,
      body: { error: { type: "service_unavailable", message: "All upstreams OPEN" } },
    };
    await assert.rejects(
      () => client.chatCompletions({ model: "gpt-4o", messages: [{ role: "user", content: "hi" }] }),
      (err: unknown) => err instanceof AegisUpstreamError && err.status === 503,
    );
  });

  it("performs complete Admin Control Plane CRUD operations using adminToken", async () => {
    const client = new AegisClient({
      baseUrl,
      apiKey: "ag_regular_inference_key",
      adminToken: "admin-secret-token",
    });

    const overview = await client.admin.overview();
    assert.equal(overview.metrics.total_requests, 50);
    assert.equal(overview.cache.hit_rate, 0.3);
    assert.equal(overview.tenants_count, 1);

    const upstreams = await client.admin.listUpstreams();
    assert.equal(upstreams[0]?.name, "openai-primary");

    const tripped = await client.admin.tripUpstream("openai-primary");
    assert.equal(tripped.health.state, "open");
    assert.equal(tripped.health.manual_override, true);

    const reset = await client.admin.resetUpstream("openai-primary");
    assert.equal(reset.health.state, "closed");
    assert.equal(reset.health.manual_override, false);

    const createdTenant = await client.admin.createTenant({
      name: "beta-team",
      rpm_limit: 90,
      daily_budget_usd: 25,
      allowed_models: ["gpt-4o-mini"],
    });
    assert.equal(createdTenant.name, "beta-team");
    assert.equal(createdTenant.rpm_limit, 90);

    const updatedTenant = await client.admin.updateTenant(createdTenant.id, {
      rpm_limit: 180,
      daily_budget_usd: 75,
    });
    assert.equal(updatedTenant.rpm_limit, 180);
    assert.equal(updatedTenant.daily_budget_usd, 75);

    const tenants = await client.admin.listTenants();
    assert.equal(tenants.length, 2);

    const createdKey = await client.admin.createKey({
      tenant_id: createdTenant.id,
      name: "ci-runner",
      scopes: ["inference", "readonly"],
    });
    assert.equal(createdKey.key.tenant_id, createdTenant.id);
    assert.ok(createdKey.secret.startsWith("ag_"));

    const tenantKeys = await client.admin.listKeys(createdTenant.id);
    assert.equal(tenantKeys.length, 1);
    assert.equal(tenantKeys[0]?.id, createdKey.key.id);

    const revoked = await client.admin.revokeKey(createdKey.key.id);
    assert.deepEqual(revoked, { revoked: true, key_id: createdKey.key.id });

    const usage = await client.admin.listUsage({ tenantId: "ten_001", limit: 10 });
    assert.equal(usage.length, 1);
    assert.equal(usage[0]?.model, "gpt-4o-mini");

    const audit = await client.admin.listAuditEvents({ limit: 10 });
    assert.equal(audit.length, 1);
    assert.equal(audit[0]?.event_type, "guardrail_triggered");

    const clearRes = await client.admin.clearCache();
    assert.deepEqual(clearRes, { cleared: true });
    assert.equal(state.cacheClearedCount, 1);
  });
});
