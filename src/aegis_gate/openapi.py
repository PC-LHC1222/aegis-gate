"""OpenAPI 3.1.0 specification generator for aegis-gate."""

from __future__ import annotations

from typing import Any


def build_openapi_spec(version: str = "1.0.0") -> dict[str, Any]:
    """Build a complete OpenAPI 3.1.0 JSON schema for inference, telemetry, and admin APIs."""
    return {
        "openapi": "3.1.0",
        "info": {
            "title": "aegis-gate Enterprise AI/LLM Gateway API",
            "version": version,
            "description": (
                "Multi-provider AI gateway supporting OpenAI, Anthropic, and Gemini wire protocols, "
                "circuit breaking, tail-latency hedging, semantic caching, PII guardrails, "
                "multi-tenant RPM/TPM rate limiting, USD budget ledgers, and Prometheus observability."
            ),
            "license": {"name": "MIT", "url": "https://opensource.org/licenses/MIT"},
        },
        "components": {
            "securitySchemes": {
                "VirtualKeyBearer": {"type": "http", "scheme": "bearer", "bearerFormat": "ag_..."},
                "AdminBearer": {"type": "http", "scheme": "bearer"},
            }
        },
        "paths": {
            "/v1/chat/completions": {
                "post": {
                    "summary": "Create chat completion (OpenAI, Anthropic, or Gemini upstreams)",
                    "security": [{"VirtualKeyBearer": []}],
                    "responses": {
                        "200": {"description": "Chat completion JSON or text/event-stream SSE"},
                        "400": {"description": "Malformed request or guardrail policy block"},
                        "401": {"description": "Invalid or revoked virtual API key"},
                        "402": {"description": "Tenant daily or monthly USD budget exceeded"},
                        "429": {"description": "Tenant RPM or TPM rate limit exceeded"},
                        "503": {"description": "No healthy upstream available"},
                    },
                }
            },
            "/v1/responses": {
                "post": {
                    "summary": "Create model response (OpenAI Responses API unified across providers)",
                    "security": [{"VirtualKeyBearer": []}],
                    "responses": {
                        "200": {"description": "Unified response object"},
                        "400": {"description": "Invalid request or guardrail violation"},
                        "402": {"description": "Tenant budget exceeded"},
                        "429": {"description": "Rate limit exceeded"},
                    },
                }
            },
            "/v1/embeddings": {
                "post": {
                    "summary": "Create vector embeddings",
                    "security": [{"VirtualKeyBearer": []}],
                    "responses": {"200": {"description": "Embedding vectors"}},
                }
            },
            "/v1/models": {
                "get": {
                    "summary": "List configured models across enabled upstreams",
                    "security": [{"VirtualKeyBearer": []}],
                    "responses": {"200": {"description": "Model list"}},
                }
            },
            "/healthz": {
                "get": {
                    "summary": "Liveness probe",
                    "responses": {"200": {"description": "Gateway is alive"}},
                }
            },
            "/readyz": {
                "get": {
                    "summary": "Readiness probe (reports healthy upstream count)",
                    "responses": {
                        "200": {"description": "At least one healthy upstream"},
                        "503": {"description": "All upstreams degraded/open"},
                    },
                }
            },
            "/metrics": {
                "get": {
                    "summary": "Prometheus text exposition metrics",
                    "responses": {"200": {"description": "Prometheus 0.0.4 text payload"}},
                }
            },
            "/openapi.json": {
                "get": {
                    "summary": "OpenAPI 3.1.0 specification",
                    "responses": {"200": {"description": "OpenAPI JSON document"}},
                }
            },
            "/admin/overview": {
                "get": {
                    "summary": "Control Plane KPI overview",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Telemetry, cache, and upstream summary"}},
                }
            },
            "/admin/upstreams": {
                "get": {
                    "summary": "List upstreams with circuit-breaker and EWMA latency state",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Upstream status list"}},
                }
            },
            "/admin/upstreams/{name}/trip": {
                "post": {
                    "summary": "Manually force an upstream circuit breaker OPEN",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Updated circuit breaker state"}},
                }
            },
            "/admin/upstreams/{name}/reset": {
                "post": {
                    "summary": "Reset an upstream circuit breaker to CLOSED",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Updated circuit breaker state"}},
                }
            },
            "/admin/tenants": {
                "get": {
                    "summary": "List tenants with live daily/monthly USD spend",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Tenant list"}},
                },
                "post": {
                    "summary": "Create a tenant with RPM/TPM limits and USD budget caps",
                    "security": [{"AdminBearer": []}],
                    "responses": {"201": {"description": "Created tenant"}},
                },
            },
            "/admin/keys": {
                "get": {
                    "summary": "List scoped virtual API keys",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Virtual keys list"}},
                },
                "post": {
                    "summary": "Issue a new scoped virtual API key",
                    "security": [{"AdminBearer": []}],
                    "responses": {"201": {"description": "Created key and one-time secret"}},
                },
            },
            "/admin/config/reload": {
                "post": {
                    "summary": "Hot-reload gateway configuration from disk",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Hot-reload summary"}},
                }
            },
            "/admin/alerts": {
                "get": {
                    "summary": "List recent webhook alert deliveries",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Alert delivery log"}},
                }
            },
            "/admin/usage": {
                "get": {
                    "summary": "List recent token & USD usage ledger entries",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Usage records"}},
                }
            },
            "/admin/audit": {
                "get": {
                    "summary": "List recent guardrail & governance security audit events",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Audit events"}},
                }
            },
            "/admin/cache/clear": {
                "post": {
                    "summary": "Flush exact and semantic response caches",
                    "security": [{"AdminBearer": []}],
                    "responses": {"200": {"description": "Cache cleared"}},
                }
            },
        },
    }
