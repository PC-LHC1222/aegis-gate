# Changelog

All notable changes to **aegis-gate** are documented in this file.

## [0.5.0] - 2026-12-14

### Added

- **Google Gemini Native Protocol (`ProviderType.GEMINI`)**: translates OpenAI `/v1/chat/completions` requests, JSON responses, and live SSE streams to/from Gemini `generateContent` / `streamGenerateContent?alt=sse`.
- **Non-Blocking Traffic Shadowing (`[shadow]`)**: mirrors a configurable sample rate of live production requests in the background to a canary upstream without affecting client responses, exporting `aegis_shadow_requests_total` Prometheus metrics.
- **HMAC-SHA256 Webhook Alerting (`[alerts]`)**: non-blocking webhook dispatcher signing payloads with `X-Aegis-Signature-256` on `circuit_opened`, `budget_exceeded`, and `guardrail_blocked` events with cooldown deduplication and `GET /admin/alerts` history.
- **Runtime Config Hot-Reload (`POST /admin/config/reload`)**: atomically reloads routing strategy, upstreams, pricing, guardrails, shadow settings, and alert rules from disk without restarting the server or dropping tenant state.
- **TypeScript SDK `@aegis-gate/sdk@0.5.0`**: added `gemini` provider type, `admin.reloadConfig()`, `admin.listAlerts()`, and `shadow_requests` telemetry.

## [0.1.0] - 2026-12-14

### Added

- **Async Python Gateway (`aegis_gate`)**: native `asyncio` HTTP/1.1 + HTTPS reverse proxy with real chunked SSE streaming and zero runtime dependencies.
- **Multi-Provider Protocol Router**: priority, weighted, and EWMA latency-aware routing with automatic OpenAI ↔ Anthropic wire-protocol translation (both JSON and live SSE streams), exponential backoff + full-jitter retries, and ordered fallback chains.
- **Resilience Engine**: per-upstream sliding-window 3-state circuit breaker (`CLOSED` → `OPEN` → `HALF_OPEN`) with manual trip/reset admin overrides.
- **Multi-Tenant Governance & Cost Ledger**: SQLite WAL persistence for tenants, salted SHA-256 scoped virtual keys (`ag_...`), dual RPM Token Bucket + TPM Sliding Window rate limiters, and daily/monthly USD budget caps (`HTTP 402`).
- **PII & Safety Guardrail Pipeline**: Luhn-verified credit card detection, SSN, email, provider API keys, and custom regex policies with `audit` / `redact` / `block` modes and persistent audit trail.
- **Response Cache**: normalized deterministic LRU + TTL cache with optional SQLite persistence (`X-Aegis-Cache: HIT|MISS`).
- **Observability**: native Prometheus `/metrics` exposition format (counters, gauges, latency histograms, circuit-breaker states), W3C `traceparent` propagation, `/healthz`, `/readyz`, and Grafana dashboard JSON.
- **TypeScript SDK (`@aegis-gate/sdk`)**: zero-dependency strict TypeScript client with Web Streams SSE parsing, typed error hierarchy, and full Admin Control Plane API support.
- **TypeScript Admin Console (`console/`)**: dark-theme operational web UI served at `/ui` with live KPI metrics, circuit-breaker controls, tenant/key management, audit viewer, and inference playground.
- **Enterprise Ops**: multi-stage `Dockerfile`, `docker-compose.yml` (gateway + Prometheus + Grafana), reproducible async load benchmark (`benchmarks/bench_gateway.py`), and dual-language CI/Release GitHub Actions workflows.
