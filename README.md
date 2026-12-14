# aegis-gate

**Enterprise AI/LLM API Gateway & Governance Control Plane — Python 3.11+ Async Data Plane + TypeScript SDK & Real-Time Web Console.**

[English](README.md) | [简体中文](README.zh-CN.md)

[![CI](https://github.com/PC-LHC1222/aegis-gate/actions/workflows/ci.yml/badge.svg)](https://github.com/PC-LHC1222/aegis-gate/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](#quick-start)
[![TypeScript SDK](https://img.shields.io/badge/TypeScript-SDK%20%26%20Console-3178C6.svg)](#typescript-sdk)
[![Zero Runtime Deps](https://img.shields.io/badge/runtime%20dependencies-0-brightgreen.svg)](#architecture)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

---

## Architecture

```mermaid
flowchart LR
    Client["Apps / @aegis-gate/sdk / OpenAI Clients"] --> Auth["Virtual Key Auth & RBAC"]
    Console["TypeScript Admin Console (/ui)"] --> AdminAPI["Admin Control Plane (/admin/*)"]
    Auth --> RL["Dual Rate Limiter (RPM Bucket + TPM Window)"]
    RL --> Budget["SQLite WAL Cost Ledger & Budget Guard"]
    Budget --> Guard["PII & Safety Guardrails (Luhn CC / SSN / API Keys / Regex)"]
    Guard --> Cache["Normalized LRU + TTL Response Cache"]
    Cache -- "HIT" --> Client
    Cache -- "MISS / Stream" --> Router["Multi-Provider Router (Priority / Weighted / EWMA Latency)"]
    Router --> CB1["Circuit Breaker (CLOSED / OPEN / HALF_OPEN)"]
    CB1 --> OpenAI["OpenAI / vLLM / Compatible Upstreams"]
    CB1 -- "Fallback + Wire Translation" --> Anthropic["Anthropic Messages API (JSON + SSE)"]
    Router --> Metrics["Prometheus (/metrics) & Grafana"]
    AdminAPI --> Budget
    AdminAPI --> CB1
```

## Enterprise Capabilities

| Layer | Implementation |
| ----- | -------------- |
| **Async Data Plane** | Native Python `asyncio` HTTP/1.1 + HTTPS reverse proxy with chunked **SSE streaming** and zero third-party runtime dependencies |
| **Protocol Translation** | Automatic **OpenAI `/v1/chat/completions` ↔ Anthropic `/v1/messages`** conversion for both non-streaming JSON and live SSE token streams |
| **Resilience & Failover** | Priority, weighted, and **EWMA latency-aware** routing; per-upstream sliding-window 3-state **Circuit Breaker** (`CLOSED → OPEN → HALF_OPEN`); exponential backoff + full-jitter retries; ordered fallback chains |
| **Multi-Tenant Governance** | SQLite WAL persistence; salted SHA-256 scoped virtual API keys (`ag_...`, `admin`/`inference`/`readonly`); per-tenant **Token Bucket RPM** + **Sliding Window TPM** rate limiters; atomic daily & monthly **USD budget caps** (`HTTP 402`) |
| **PII & Safety Guardrails** | Pre-flight inspection across chat messages, system prompts, and embedding inputs: **Luhn-verified** credit card detection, SSNs, emails, provider API keys, and custom regex rules (`audit` / `redact` / `block`) with persistent audit trail |
| **Response Cache** | Deterministic request-key LRU + TTL cache with optional SQLite persistence (`X-Aegis-Cache: HIT\|MISS\|BYPASS`) |
| **Observability** | Native Prometheus `/metrics` (request counters, latency histograms, token/USD counters, circuit-breaker states, guardrail matches), W3C `traceparent` propagation, `/healthz`, `/readyz`, and Grafana dashboard JSON |
| **TypeScript SDK & Console** | Zero-dependency strict TypeScript client (`@aegis-gate/sdk`) with Web Streams SSE parser + dark-theme operational Control Plane served at `/ui` |

---

## Quick Start

### 1. Install & Initialize Gateway (Python 3.11+)

```bash
git clone https://github.com/PC-LHC1222/aegis-gate.git
cd aegis-gate
pip install -e .

# Generate starter configuration
aegis-gate init -o aegis.toml
aegis-gate validate aegis.toml

# Provision a tenant and scoped virtual API key
aegis-gate keygen --db ./data/aegis_gate.db --tenant acme-prod --rpm 120 --daily-budget 25.0
```

### 2. Build Admin Console & Start Server

```bash
cd console && npm install && npm run build && cd ..

export AEGIS_ADMIN_TOKEN="change-me-admin-token"
export OPENAI_API_KEY="sk-..."
aegis-gate serve -c aegis.toml
```

- Gateway API: `http://127.0.0.1:8080/v1/chat/completions`
- Real-Time Admin Console: `http://127.0.0.1:8080/ui`
- Prometheus Metrics: `http://127.0.0.1:8080/metrics`
- Probes: `http://127.0.0.1:8080/healthz` & `/readyz`

### 3. Docker Compose (Gateway + Prometheus + Grafana)

```bash
cd deploy
docker compose up -d --build
```

- Gateway: `:8080` | Prometheus: `:9090` | Grafana: `:3000` (import `deploy/grafana-dashboard.json`)

---

## TypeScript SDK

`@aegis-gate/sdk` (`packages/sdk`) provides strict TypeScript bindings for both inference (including async-iterable SSE streaming) and Admin Control Plane operations with zero runtime dependencies.

```ts
import { AegisClient } from "@aegis-gate/sdk";

const client = new AegisClient({
  baseUrl: "http://127.0.0.1:8080",
  apiKey: process.env.AEGIS_VIRTUAL_KEY!,
});

// Non-streaming completion with gateway telemetry headers
const { data, meta } = await client.chatCompletions({
  model: "gpt-4o",
  messages: [{ role: "user", content: "Summarize circuit breaker states." }],
});
console.log(meta.upstream, meta.cache, meta.traceId, data.choices[0]?.message.content);

// Real-time SSE streaming (works transparently across OpenAI & Anthropic upstreams)
for await (const chunk of client.streamChatCompletions({
  model: "gpt-4o",
  messages: [{ role: "user", content: "Stream a haiku about reliability." }],
})) {
  process.stdout.write(chunk.choices[0]?.delta.content ?? "");
}
```

### Admin Control Plane via SDK

```ts
const admin = new AegisClient({
  baseUrl: "http://127.0.0.1:8080",
  adminToken: process.env.AEGIS_ADMIN_TOKEN!,
});

const tenant = await admin.admin.createTenant({
  name: "platform-team",
  rpm_limit: 300,
  tpm_limit: 500_000,
  daily_budget_usd: 100,
});
const { secret } = await admin.admin.createKey({
  tenant_id: tenant.id,
  name: "prod-service",
  scopes: ["inference"],
});
await admin.admin.tripUpstream("openai-primary");   // Emergency circuit break
await admin.admin.resetUpstream("openai-primary");  // Restore traffic
```

---

## Benchmark Results

Measured locally with `python benchmarks/bench_gateway.py -n 200 -c 16` (full virtual-key authentication, RPM/TPM rate limiting, PII guardrail scan, and SQLite WAL ledger enabled on every request):

| Path | Concurrency | Throughput | p50 Latency | p95 Latency | p99 Latency |
| ---- | ----------- | ---------- | ----------- | ----------- | ----------- |
| **Upstream Proxy (Cache MISS)** | 16 | **726.6 req/s** | 20.81 ms | 21.85 ms | 28.17 ms |
| **Response Cache (Cache HIT)** | 16 | **1,176.1 req/s** | 12.37 ms | 17.16 ms | 21.48 ms |

Reproduce on your hardware:

```bash
python benchmarks/bench_gateway.py -n 500 -c 32
```

---

## Testing & Verification

```bash
# Python unit, live TCP/HTTP E2E, and chaos-failover suite
pytest --cov=aegis_gate --cov-report=term-missing
ruff check src tests benchmarks
mypy src

# TypeScript SDK build & integration tests
cd packages/sdk && npm install && npm run build && npm test

# TypeScript Admin Console build
cd console && npm install && npm run build
```

## Contributing & License

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md). Licensed under the [MIT License](LICENSE).
