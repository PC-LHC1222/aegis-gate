# Changelog

All notable changes to **aegis-gate** are documented in this file.

## [1.0.1] - 2026-12-15

### Fixed

- Close upstream TCP writers cleanly on `asyncio.CancelledError` (`BaseException`) in `open_http_stream` to prevent socket leaks when tail-latency hedged requests cancel slower in-flight attempts (especially on macOS/BSD kqueue).
- Hardened tail-latency hedging integration test margins against shared CI runner jitter.

## [1.0.0] - 2026-12-14

### Added

- **OpenAI `/v1/responses` API**: unified modern Responses API endpoint (`POST /v1/responses`) routing transparently across OpenAI, Anthropic, and Gemini upstreams with full governance, guardrails, semantic caching, and cost accounting.
- **Tail-Latency Request Hedging (`[hedging]`)**: races a healthy backup upstream when the primary exceeds `hedge_delay_ms`, cancelling the slower coroutine cleanly, setting `X-Aegis-Hedged: true`, and recording `aegis_hedged_wins_total` Prometheus metrics.
- **Semantic Similarity Prompt Cache (`cache.semantic_enabled`)**: zero-dependency pure-Python word + character-trigram cosine similarity cache returning `X-Aegis-Cache: SEMANTIC_HIT` and `X-Aegis-Cache-Score` for near-duplicate prompts.
- **OpenAPI 3.1.0 Specification (`GET /openapi.json`)**: auto-generated machine-readable OpenAPI 3.1 schema covering Inference, Telemetry, and Admin Control Plane endpoints.
- **Production Readiness Diagnostics (`aegis-gate doctor`)**: validates config, admin token strength, SQLite WAL health, and resilience settings with `--json` support.
- **TypeScript SDK `@aegis-gate/sdk@1.0.0`**: added `client.responses()`, `client.openApiSpec()`, `meta.hedged`, `meta.cacheScore`, and `SEMANTIC_HIT` cache status; verified end-to-end against live Python v1.0.0 gateway.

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
