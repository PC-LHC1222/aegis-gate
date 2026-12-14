# Changelog

All notable changes to **aegis-gate** are documented in this file.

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
