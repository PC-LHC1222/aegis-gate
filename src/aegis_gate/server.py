"""High-concurrency asyncio HTTP/1.1 enterprise gateway server and Admin Control Plane."""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import mimetypes
import secrets
import time
import uuid
from dataclasses import dataclass
from http import HTTPStatus
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from aegis_gate import __version__
from aegis_gate.alerts import AlertDispatcher
from aegis_gate.cache import ResponseCache, compute_cache_key
from aegis_gate.config import ConfigError, load_config
from aegis_gate.guardrails import GuardrailEngine
from aegis_gate.metrics import MetricsRegistry
from aegis_gate.models import GatewayConfig, KeyScope, Tenant, UsageRecord, VirtualKey
from aegis_gate.openapi import build_openapi_spec
from aegis_gate.protocol import (
    build_responses_object,
    calculate_cost_usd,
    chat_to_responses_payload,
    estimate_request_tokens,
    estimate_tokens_from_text,
    extract_chat_sse_delta,
    extract_openai_usage,
    format_responses_sse_event,
    responses_to_chat_request,
    translate_anthropic_sse_event,
    translate_gemini_sse_event,
)
from aegis_gate.ratelimit import TenantRateLimiter
from aegis_gate.router import AllUpstreamsFailedError, NoHealthyUpstreamError, UpstreamRouter
from aegis_gate.storage import GovernanceStore


class _PayloadTooLargeError(ValueError):
    """Raised when an incoming HTTP request body exceeds max_body_bytes."""


class _MalformedRequestError(ValueError):
    """Raised when incoming HTTP framing (Content-Length or chunked encoding) is invalid."""


@dataclass
class HttpRequest:
    """Parsed incoming HTTP/1.1 request."""

    method: str
    path: str
    query: dict[str, list[str]]
    headers: dict[str, str]
    body: bytes


def _parse_traceparent(header_val: str | None) -> tuple[str, str]:
    """Return `(trace_id, outbound_traceparent)` following W3C Trace Context."""
    span_id = secrets.token_hex(8)
    if header_val:
        parts = header_val.strip().split("-")
        if len(parts) >= 4 and len(parts[1]) == 32:
            trace_id = parts[1]
            return trace_id, f"00-{trace_id}-{span_id}-01"
    trace_id = secrets.token_hex(16)
    return trace_id, f"00-{trace_id}-{span_id}-01"


def _status_phrase(code: int) -> str:
    try:
        return HTTPStatus(code).phrase
    except ValueError:
        return "Status"


async def _write_http_response(
    writer: asyncio.StreamWriter,
    status_code: int,
    body: bytes,
    *,
    content_type: str = "application/json; charset=utf-8",
    headers: dict[str, str] | None = None,
) -> None:
    hdrs: dict[str, str] = {
        "Content-Type": content_type,
        "Content-Length": str(len(body)),
        "Connection": "close",
    }
    if headers:
        hdrs.update(headers)
    head = [f"HTTP/1.1 {status_code} {_status_phrase(status_code)}"]
    for k, v in hdrs.items():
        head.append(f"{k}: {v}")
    writer.write(("\r\n".join(head) + "\r\n\r\n").encode("utf-8") + body)
    await writer.drain()


async def _write_json(
    writer: asyncio.StreamWriter,
    status_code: int,
    payload: dict[str, Any],
    headers: dict[str, str] | None = None,
) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    await _write_http_response(writer, status_code, body, headers=headers)


class AegisGateway:
    """Complete async AI/LLM gateway + multi-tenant governance control plane."""

    def __init__(
        self,
        config: GatewayConfig,
        store: GovernanceStore | None = None,
    ) -> None:
        self.config = config
        self.store = store if store is not None else GovernanceStore(config.db_path)
        self.metrics = MetricsRegistry()
        self.rate_limiter = TenantRateLimiter()
        self.guardrails = GuardrailEngine(config.guardrails)
        self.cache = ResponseCache(config.cache, store=self.store)
        self.alerts = AlertDispatcher(config.alerts)
        self.router = UpstreamRouter(
            config,
            self.metrics,
            on_circuit_opened=self._on_circuit_opened,
        )
        self._server: asyncio.Server | None = None
        self._console_dir = self._discover_console_dir(config.console_dir)

    def _on_circuit_opened(self, upstream_name: str) -> None:
        self.alerts.emit_background(
            "circuit_opened",
            f"circuit:{upstream_name}",
            {"upstream": upstream_name, "state": "open"},
        )

    def reload_config(self, config_path: str | Path | None = None) -> dict[str, Any]:
        """Atomically hot-reload routing, upstreams, guardrails, alerts, and pricing from disk."""
        target = config_path or self.config.config_path
        if not target:
            raise ConfigError("No configuration file path associated with this gateway instance")
        new_cfg = load_config(target)
        # Preserve runtime server socket/db bindings while hot-reloading policies & upstreams
        new_cfg.host = self.config.host
        new_cfg.port = self.config.port
        new_cfg.db_path = self.config.db_path
        self.config = new_cfg
        self.guardrails = GuardrailEngine(new_cfg.guardrails)
        self.cache.reconfigure(new_cfg.cache)
        self.alerts.reconfigure(new_cfg.alerts)
        self.router.reconfigure(new_cfg)
        return {
            "reloaded": True,
            "config_path": new_cfg.config_path,
            "upstreams": len(new_cfg.upstreams),
            "routing_strategy": new_cfg.routing_strategy.value,
            "cache_enabled": new_cfg.cache.enabled,
        }

    @staticmethod
    def _discover_console_dir(configured: str | None) -> Path | None:
        if configured:
            p = Path(configured)
            return p if p.is_dir() else None
        # Auto-discover repository `console/` next to `src/`
        repo_console = Path(__file__).resolve().parents[2] / "console"
        return repo_console if repo_console.is_dir() else None

    @property
    def bound_port(self) -> int:
        if self._server is None or not self._server.sockets:
            return self.config.port
        return int(self._server.sockets[0].getsockname()[1])

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_connection,
            host=self.config.host,
            port=self.config.port,
        )
        if any(u.enabled and u.discover_models for u in self.config.upstreams):
            await self.router.refresh_discovered_models()
        self.router.start_model_discovery()

    async def stop(self) -> None:
        await self.router.stop_model_discovery()
        await self.router.flush_shadow_tasks()
        await self.alerts.flush()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        await self.store.drain_async()
        self.store.close()

    async def serve_forever(self) -> None:
        await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def _read_request(self, reader: asyncio.StreamReader) -> HttpRequest | None:
        req_line = await asyncio.wait_for(reader.readline(), timeout=15.0)
        if not req_line:
            return None
        parts = req_line.decode("latin-1").strip().split(" ")
        if len(parts) < 2:
            return None
        method = parts[0].upper()
        raw_target = parts[1]
        parsed_url = urlsplit(raw_target)

        headers: dict[str, str] = {}
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=15.0)
            if line in (b"", b"\r\n", b"\n"):
                break
            decoded = line.decode("latin-1").strip()
            if ":" in decoded:
                hk, hv = decoded.split(":", 1)
                headers[hk.strip().lower()] = hv.strip()

        body = b""
        transfer_encoding = headers.get("transfer-encoding", "").lower()
        cl_raw = headers.get("content-length")
        if "chunked" in transfer_encoding:
            body = await self._read_chunked_body(reader)
        elif cl_raw is not None:
            try:
                content_length = int(cl_raw)
            except ValueError as exc:
                raise _MalformedRequestError("Invalid Content-Length header") from exc
            if content_length < 0:
                raise _MalformedRequestError("Negative Content-Length header")
            if content_length > self.config.max_body_bytes:
                raise _PayloadTooLargeError("Request body exceeds max_body_bytes")
            if content_length > 0:
                body = await asyncio.wait_for(reader.readexactly(content_length), timeout=30.0)

        return HttpRequest(
            method=method,
            path=parsed_url.path,
            query=parse_qs(parsed_url.query),
            headers=headers,
            body=body,
        )

    async def _read_chunked_body(self, reader: asyncio.StreamReader) -> bytes:
        """Decode an HTTP/1.1 Transfer-Encoding: chunked body while enforcing max_body_bytes."""
        chunks: list[bytes] = []
        total_size = 0
        while True:
            size_line = await asyncio.wait_for(reader.readline(), timeout=30.0)
            if not size_line:
                raise _MalformedRequestError("Unexpected EOF while reading chunked request body")
            size_str = size_line.split(b";", 1)[0].strip()
            if not size_str:
                continue
            try:
                chunk_size = int(size_str, 16)
            except ValueError as exc:
                raise _MalformedRequestError(
                    "Malformed chunk size in chunked request body"
                ) from exc
            if chunk_size < 0:
                raise _MalformedRequestError("Negative chunk size in chunked request body")
            if chunk_size == 0:
                while True:
                    trailer = await asyncio.wait_for(reader.readline(), timeout=30.0)
                    if trailer in (b"", b"\r\n", b"\n"):
                        break
                break
            if total_size + chunk_size > self.config.max_body_bytes:
                raise _PayloadTooLargeError("Request body exceeds max_body_bytes")
            data = await asyncio.wait_for(reader.readexactly(chunk_size), timeout=30.0)
            crlf = await asyncio.wait_for(reader.readline(), timeout=30.0)
            if crlf not in (b"\r\n", b"\n"):
                raise _MalformedRequestError("Missing CRLF terminator after chunk payload")
            chunks.append(data)
            total_size += len(data)
        return b"".join(chunks)

    def _extract_bearer(self, headers: dict[str, str]) -> str:
        auth = headers.get("authorization", "")
        if auth.lower().startswith("bearer "):
            return auth[7:].strip()
        return headers.get("x-api-key", "").strip()

    def _resolve_cors_headers(self, path: str, request_origin: str | None) -> dict[str, str]:
        """Compute CORS response headers from configured cors_origins / admin_cors_origins."""
        allowed = (
            self.config.admin_cors_origins
            if (path.startswith("/admin/") and self.config.admin_cors_origins is not None)
            else self.config.cors_origins
        )
        cors: dict[str, str] = {
            "Access-Control-Allow-Headers": "Authorization, Content-Type, traceparent",
            "Access-Control-Allow-Methods": "GET, POST, PATCH, DELETE, OPTIONS",
            "Access-Control-Expose-Headers": (
                "X-Aegis-Trace-Id, X-Aegis-Upstream, X-Aegis-Cache, X-Aegis-Cache-Score, "
                "X-Aegis-Hedged, X-Aegis-Guardrails, "
                "X-RateLimit-Limit-Requests, X-RateLimit-Remaining-Requests, "
                "X-RateLimit-Limit-Tokens, X-RateLimit-Remaining-Tokens, Retry-After"
            ),
        }
        if "*" in allowed:
            cors["Access-Control-Allow-Origin"] = "*"
        elif request_origin and request_origin in allowed:
            cors["Access-Control-Allow-Origin"] = request_origin
            cors["Vary"] = "Origin"
        elif allowed:
            cors["Vary"] = "Origin"
        return cors

    async def _authenticate_admin_async(
        self, headers: dict[str, str], allow_readonly: bool = False
    ) -> bool:
        token = self._extract_bearer(headers)
        if not token:
            return False
        if self.config.admin_token and hmac.compare_digest(token, self.config.admin_token):
            return True
        auth_pair = await self.store.authenticate_key_async(token)
        if auth_pair is None:
            return False
        vkey, _ = auth_pair
        if vkey.has_scope(KeyScope.ADMIN):
            return True
        return allow_readonly and vkey.has_scope(KeyScope.READONLY)

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.metrics.inc_active()
        try:
            try:
                req = await self._read_request(reader)
            except _PayloadTooLargeError as exc:
                await _write_json(writer, 413, {"error": {"message": str(exc)}})
                return
            except _MalformedRequestError as exc:
                await _write_json(writer, 400, {"error": {"message": str(exc)}})
                return
            except ValueError as exc:
                await _write_json(writer, 413, {"error": {"message": str(exc)}})
                return
            except (TimeoutError, OSError, asyncio.IncompleteReadError):
                return

            if req is None:
                return

            trace_id, traceparent = _parse_traceparent(req.headers.get("traceparent"))
            cors_headers = self._resolve_cors_headers(req.path, req.headers.get("origin"))
            base_headers = {**cors_headers, "X-Aegis-Trace-Id": trace_id}

            if req.method == "OPTIONS":
                await _write_http_response(writer, 204, b"", headers=base_headers)
                return

            # Probes & Metrics
            if req.path == "/healthz" and req.method == "GET":
                await _write_json(
                    writer, 200, {"status": "ok", "version": __version__}, headers=base_headers
                )
                return
            if req.path == "/readyz" and req.method == "GET":
                healthy = self.router.healthy_upstream_count()
                status = 200 if healthy > 0 or not self.config.upstreams else 503
                await _write_json(
                    writer,
                    status,
                    {
                        "status": "ready" if status == 200 else "degraded",
                        "healthy_upstreams": healthy,
                    },
                    headers=base_headers,
                )
                return
            if req.path == "/metrics" and req.method == "GET":
                prom = self.metrics.render_prometheus(self.router.circuit_states())
                await _write_http_response(
                    writer,
                    200,
                    prom.encode("utf-8"),
                    content_type="text/plain; version=0.0.4; charset=utf-8",
                    headers=base_headers,
                )
                return
            if req.path == "/openapi.json" and req.method == "GET":
                await _write_json(
                    writer, 200, build_openapi_spec(__version__), headers=base_headers
                )
                return

            # Static Admin Console UI
            if req.path == "/ui" or req.path.startswith("/ui/"):
                await self._handle_console_static(req.path, writer, base_headers)
                return

            # Admin Control Plane API
            if req.path.startswith("/admin/"):
                await self._handle_admin(req, writer, base_headers)
                return

            # Inference API (/v1/*)
            if req.path == "/v1/models" and req.method == "GET":
                await self._handle_list_models(req, writer, base_headers)
                return
            if (
                req.path in ("/v1/chat/completions", "/v1/responses", "/v1/embeddings")
                and req.method == "POST"
            ):
                await self._handle_inference(req, writer, trace_id, traceparent, base_headers)
                return

            await _write_json(
                writer,
                404,
                {"error": {"message": f"Unknown route: {req.method} {req.path}"}},
                headers=base_headers,
            )
        except Exception as exc:  # pragma: no cover - defensive server boundary
            with contextlib.suppress(OSError):
                await _write_json(
                    writer, 500, {"error": {"message": f"Internal gateway error: {exc}"}}
                )
        finally:
            self.metrics.dec_active()
            with contextlib.suppress(OSError):
                writer.close()
                await writer.wait_closed()

    async def _handle_console_static(
        self, path: str, writer: asyncio.StreamWriter, base_headers: dict[str, str]
    ) -> None:
        if self._console_dir is None:
            await _write_json(
                writer,
                404,
                {"error": {"message": "Admin console assets not found"}},
                headers=base_headers,
            )
            return
        rel = path[len("/ui") :].lstrip("/") or "index.html"
        target = (self._console_dir / rel).resolve()
        try:
            target.relative_to(self._console_dir.resolve())
        except ValueError:
            await _write_json(
                writer, 403, {"error": {"message": "Forbidden"}}, headers=base_headers
            )
            return
        if not target.is_file():
            await _write_json(
                writer, 404, {"error": {"message": "Not found"}}, headers=base_headers
            )
            return
        ctype, _ = mimetypes.guess_type(str(target))
        await _write_http_response(
            writer,
            200,
            target.read_bytes(),
            content_type=ctype or "application/octet-stream",
            headers=base_headers,
        )

    async def _handle_list_models(
        self, req: HttpRequest, writer: asyncio.StreamWriter, base_headers: dict[str, str]
    ) -> None:
        if self.config.require_auth:
            token = self._extract_bearer(req.headers)
            if not token or (
                not await self._authenticate_admin_async(req.headers, allow_readonly=True)
                and await self.store.authenticate_key_async(token) is None
            ):
                await _write_json(
                    writer,
                    401,
                    {"error": {"message": "Invalid or missing API key"}},
                    headers=base_headers,
                )
                return
        now = int(time.time())
        models = [
            {"id": m, "object": "model", "created": now, "owned_by": "aegis-gate"}
            for m in self.router.list_models()
        ]
        await _write_json(writer, 200, {"object": "list", "data": models}, headers=base_headers)

    async def _handle_inference(
        self,
        req: HttpRequest,
        writer: asyncio.StreamWriter,
        trace_id: str,
        traceparent: str,
        base_headers: dict[str, str],
    ) -> None:
        t_start = time.perf_counter()

        # 1. Authentication & Tenant Resolution
        vkey: VirtualKey | None = None
        tenant: Tenant | None = None
        if self.config.require_auth:
            raw_token = self._extract_bearer(req.headers)
            auth_res = await self.store.authenticate_key_async(raw_token) if raw_token else None
            if auth_res is None:
                await _write_json(
                    writer,
                    401,
                    {
                        "error": {
                            "type": "authentication_error",
                            "message": "Invalid or revoked API key",
                        }
                    },
                    headers=base_headers,
                )
                return
            vkey, tenant = auth_res
            if not vkey.has_scope(KeyScope.INFERENCE):
                await _write_json(
                    writer,
                    403,
                    {
                        "error": {
                            "type": "permission_error",
                            "message": "Key lacks 'inference' scope",
                        }
                    },
                    headers=base_headers,
                )
                return
        else:
            tenant = Tenant(
                id="anonymous",
                name="anonymous",
                rpm_limit=0,
                tpm_limit=0,
                daily_budget_usd=0.0,
                monthly_budget_usd=0.0,
            )
            vkey = VirtualKey(
                id="anonymous", tenant_id="anonymous", name="anonymous", key_prefix="anon"
            )

        # 2. Parse JSON Body
        try:
            payload: dict[str, Any] = json.loads(req.body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            await _write_json(
                writer,
                400,
                {
                    "error": {
                        "type": "invalid_request_error",
                        "message": "Malformed JSON request body",
                    }
                },
                headers=base_headers,
            )
            return

        model = str(payload.get("model", "")).strip()
        if not model:
            await _write_json(
                writer,
                400,
                {
                    "error": {
                        "type": "invalid_request_error",
                        "message": "Missing required field 'model'",
                    }
                },
                headers=base_headers,
            )
            return

        if not tenant.allows_model(model):
            await _write_json(
                writer,
                403,
                {
                    "error": {
                        "type": "permission_error",
                        "message": f"Model '{model}' is not permitted for tenant '{tenant.name}'",
                    }
                },
                headers=base_headers,
            )
            return

        # 3. Rate Limiting (RPM Token Bucket + TPM Sliding Window)
        est_tokens = estimate_request_tokens(payload)
        rl_decision = self.rate_limiter.acquire(
            tenant.id,
            rpm_limit=tenant.rpm_limit,
            tpm_limit=tenant.tpm_limit,
            estimated_tokens=est_tokens,
        )
        resp_headers = {**base_headers, **rl_decision.headers()}
        if not rl_decision.allowed:
            self.metrics.record_request(
                tenant=tenant.name,
                upstream="gateway",
                model=model,
                status_code=429,
                latency_ms=(time.perf_counter() - t_start) * 1000.0,
            )
            await _write_json(
                writer,
                429,
                {"error": {"type": "rate_limit_error", "message": rl_decision.reason}},
                headers=resp_headers,
            )
            return

        # 4. Budget Enforcement (two-phase reserve -> settle to prevent concurrent TOCTOU overshoot)
        raw_max_out = (
            payload.get("max_tokens")
            or payload.get("max_completion_tokens")
            or payload.get("max_output_tokens")
            or 0
        )
        est_out_tokens = (
            int(raw_max_out)
            if isinstance(raw_max_out, int | float)
            and not isinstance(raw_max_out, bool)
            and raw_max_out > 0
            else 0
        )
        est_cost = calculate_cost_usd(model, est_tokens, est_out_tokens, self.config.pricing)
        budget_ok, budget_msg, reservation_id, _, _ = await self.store.reserve_budget_async(
            tenant, estimated_cost_usd=est_cost
        )
        if not budget_ok:
            self.store.enqueue_audit(
                trace_id=trace_id,
                tenant_id=tenant.id,
                event_type="budget_exceeded",
                severity="warning",
                details={"model": model, "reason": budget_msg},
            )
            self.alerts.emit_background(
                "budget_exceeded",
                f"budget:{tenant.id}",
                {
                    "tenant_id": tenant.id,
                    "tenant": tenant.name,
                    "model": model,
                    "reason": budget_msg,
                },
            )
            self.metrics.record_request(
                tenant=tenant.name,
                upstream="gateway",
                model=model,
                status_code=402,
                latency_ms=(time.perf_counter() - t_start) * 1000.0,
            )
            await _write_json(
                writer,
                402,
                {"error": {"type": "budget_exceeded", "message": budget_msg}},
                headers=resp_headers,
            )
            return

        settled_or_transferred = False
        try:
            # 5. Guardrail Pipeline (PII redaction / policy blocking)
            gr_outcome = self.guardrails.evaluate_payload(payload)
            if gr_outcome.matches:
                for match in gr_outcome.matches:
                    self.metrics.record_guardrail(match.rule, match.action.value, match.count)
                self.store.enqueue_audit(
                    trace_id=trace_id,
                    tenant_id=tenant.id,
                    event_type=(
                        "guardrail_blocked" if gr_outcome.blocked else "guardrail_triggered"
                    ),
                    severity="high" if gr_outcome.blocked else "medium",
                    details={
                        "model": model,
                        "matches": [m.to_dict() for m in gr_outcome.matches],
                    },
                )
                resp_headers["X-Aegis-Guardrails"] = ",".join(
                    sorted({m.rule for m in gr_outcome.matches})
                )
            if gr_outcome.blocked:
                self.alerts.emit_background(
                    "guardrail_blocked",
                    f"guardrail:{tenant.id}:{gr_outcome.block_reason}",
                    {
                        "tenant_id": tenant.id,
                        "tenant": tenant.name,
                        "model": model,
                        "reason": gr_outcome.block_reason,
                    },
                )
                self.metrics.record_request(
                    tenant=tenant.name,
                    upstream="gateway",
                    model=model,
                    status_code=400,
                    latency_ms=(time.perf_counter() - t_start) * 1000.0,
                )
                await _write_json(
                    writer,
                    400,
                    {"error": {"type": "guardrail_violation", "message": gr_outcome.block_reason}},
                    headers=resp_headers,
                )
                return

            sanitized_payload = gr_outcome.payload
            is_responses_api = req.path == "/v1/responses"
            upstream_endpoint = "/v1/chat/completions" if is_responses_api else req.path
            dispatch_payload = (
                responses_to_chat_request(sanitized_payload)
                if is_responses_api
                else sanitized_payload
            )

            # 6. Streaming SSE vs Non-Streaming Cached/JSON Dispatch
            if bool(sanitized_payload.get("stream", False)) and req.path in (
                "/v1/chat/completions",
                "/v1/responses",
            ):
                resp_headers["X-Aegis-Cache"] = "BYPASS"
                settled_or_transferred = True
                await self._handle_streaming_chat(
                    upstream_endpoint,
                    dispatch_payload,
                    writer,
                    tenant,
                    vkey,
                    trace_id,
                    traceparent,
                    resp_headers,
                    est_tokens,
                    is_responses_api=is_responses_api,
                    reservation_id=reservation_id,
                )
                return

            cache_key: str | None = None
            if self.cache.is_cacheable(sanitized_payload):
                cache_key = compute_cache_key(req.path, sanitized_payload)
                cache_status, cache_score, cached_body = self.cache.lookup(
                    cache_key, endpoint=req.path, payload=sanitized_payload
                )
                if cached_body is not None and cache_status != "MISS":
                    self.metrics.record_cache(hit=True, semantic=(cache_status == "SEMANTIC_HIT"))
                    latency_ms = (time.perf_counter() - t_start) * 1000.0
                    resp_headers["X-Aegis-Cache"] = cache_status
                    if cache_status == "SEMANTIC_HIT":
                        resp_headers["X-Aegis-Cache-Score"] = f"{cache_score:.4f}"
                    resp_headers["X-Aegis-Upstream"] = "cache"
                    self.metrics.record_request(
                        tenant=tenant.name,
                        upstream="cache",
                        model=model,
                        status_code=200,
                        latency_ms=latency_ms,
                    )
                    self.store.enqueue_settle_budget(
                        reservation_id,
                        UsageRecord(
                            id=f"usg_{uuid.uuid4().hex[:12]}",
                            timestamp=time.time(),
                            trace_id=trace_id,
                            tenant_id=tenant.id,
                            key_id=vkey.id,
                            upstream="cache",
                            model=model,
                            prompt_tokens=0,
                            completion_tokens=0,
                            total_tokens=0,
                            cost_usd=0.0,
                            latency_ms=latency_ms,
                            status_code=200,
                            cached=True,
                            streamed=False,
                        ),
                    )
                    settled_or_transferred = True
                    await _write_json(writer, 200, cached_body, headers=resp_headers)
                    return
                self.metrics.record_cache(hit=False)
                resp_headers["X-Aegis-Cache"] = "MISS"
            else:
                resp_headers["X-Aegis-Cache"] = "BYPASS"

            # 7. Dispatch to Upstream Router
            try:
                result = await self.router.dispatch_json(
                    upstream_endpoint, dispatch_payload, traceparent
                )
            except NoHealthyUpstreamError as exc:
                self.metrics.record_request(
                    tenant=tenant.name,
                    upstream="none",
                    model=model,
                    status_code=503,
                    latency_ms=(time.perf_counter() - t_start) * 1000.0,
                )
                await _write_json(
                    writer,
                    503,
                    {"error": {"type": "service_unavailable", "message": str(exc)}},
                    headers=resp_headers,
                )
                return
            except AllUpstreamsFailedError as exc:
                self.metrics.record_request(
                    tenant=tenant.name,
                    upstream="failed",
                    model=model,
                    status_code=exc.last_status,
                    latency_ms=(time.perf_counter() - t_start) * 1000.0,
                )
                await _write_json(
                    writer,
                    exc.last_status,
                    {"error": {"type": "upstream_error", "message": str(exc)}},
                    headers=resp_headers,
                )
                return

            resp_headers["X-Aegis-Upstream"] = result.upstream.name
            if result.hedged:
                resp_headers["X-Aegis-Hedged"] = "true"
            if result.status_code == 200:
                self.router.maybe_mirror_shadow(
                    upstream_endpoint, dispatch_payload, result.upstream.name, traceparent
                )
            prompt_toks, comp_toks, total_toks = extract_openai_usage(result.body)
            if result.status_code == 200 and total_toks == 0:
                prompt_toks = est_tokens
                total_toks = est_tokens

            response_body = (
                chat_to_responses_payload(result.body, requested_model=model)
                if (is_responses_api and result.status_code == 200)
                else result.body
            )

            cost_usd = (
                calculate_cost_usd(model, prompt_toks, comp_toks, self.config.pricing)
                if result.status_code == 200
                else 0.0
            )
            self.rate_limiter.record_actual_tokens(
                tenant.id, actual_tokens=total_toks, already_reserved=est_tokens
            )
            if result.status_code == 200 and cache_key is not None:
                self.cache.put(
                    cache_key, response_body, endpoint=req.path, payload=sanitized_payload
                )

            self.metrics.record_request(
                tenant=tenant.name,
                upstream=result.upstream.name,
                model=model,
                status_code=result.status_code,
                latency_ms=result.latency_ms,
                prompt_tokens=prompt_toks,
                completion_tokens=comp_toks,
                cost_usd=cost_usd,
            )
            self.store.enqueue_settle_budget(
                reservation_id,
                UsageRecord(
                    id=f"usg_{uuid.uuid4().hex[:12]}",
                    timestamp=time.time(),
                    trace_id=trace_id,
                    tenant_id=tenant.id,
                    key_id=vkey.id,
                    upstream=result.upstream.name,
                    model=model,
                    prompt_tokens=prompt_toks,
                    completion_tokens=comp_toks,
                    total_tokens=total_toks,
                    cost_usd=cost_usd,
                    latency_ms=result.latency_ms,
                    status_code=result.status_code,
                    cached=False,
                    streamed=False,
                ),
            )
            settled_or_transferred = True
            await _write_json(writer, result.status_code, response_body, headers=resp_headers)
        finally:
            if not settled_or_transferred:
                self.store.release_budget(reservation_id)

    async def _handle_streaming_chat(
        self,
        endpoint: str,
        payload: dict[str, Any],
        writer: asyncio.StreamWriter,
        tenant: Tenant,
        vkey: VirtualKey,
        trace_id: str,
        traceparent: str,
        resp_headers: dict[str, str],
        est_tokens: int,
        *,
        is_responses_api: bool = False,
        reservation_id: str | None = None,
    ) -> None:
        model = str(payload.get("model", ""))
        try:
            dispatch = await self.router.dispatch_stream(endpoint, payload, traceparent)
        except NoHealthyUpstreamError as exc:
            self.store.release_budget(reservation_id)
            await _write_json(
                writer,
                503,
                {"error": {"type": "service_unavailable", "message": str(exc)}},
                headers=resp_headers,
            )
            return
        except AllUpstreamsFailedError as exc:
            self.store.release_budget(reservation_id)
            await _write_json(
                writer,
                exc.last_status,
                {"error": {"type": "upstream_error", "message": str(exc)}},
                headers=resp_headers,
            )
            return

        resp_headers["X-Aegis-Upstream"] = dispatch.upstream.name
        if dispatch.stream.status_code >= 400:
            self.store.release_budget(reservation_id)
            err_raw = await dispatch.stream.read_all()
            await _write_http_response(
                writer, dispatch.stream.status_code, err_raw, headers=resp_headers
            )
            return

        # Write SSE response headers (chunked transfer)
        sse_headers = {
            "Content-Type": "text/event-stream; charset=utf-8",
            "Cache-Control": "no-cache",
            "Connection": "close",
            "Transfer-Encoding": "chunked",
            **resp_headers,
        }
        head_lines = ["HTTP/1.1 200 OK"] + [f"{k}: {v}" for k, v in sse_headers.items()]
        writer.write(("\r\n".join(head_lines) + "\r\n\r\n").encode("utf-8"))
        await writer.drain()

        async def _send_chunk(data: bytes) -> None:
            if not data:
                return
            writer.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
            await writer.drain()

        prompt_toks = est_tokens
        comp_toks = 0
        has_exact_comp_toks = False
        completion_id = f"chatcmpl-{uuid.uuid4().hex[:16]}"
        response_id = f"resp_{uuid.uuid4().hex[:16]}"
        message_id = f"msg_{uuid.uuid4().hex[:12]}"
        created_at = int(time.time())
        accumulated_text: list[str] = []
        responses_completed_sent = False
        stream_ok = True
        buffer = ""

        async def _emit_responses_completed() -> None:
            nonlocal responses_completed_sent, comp_toks
            if responses_completed_sent:
                return
            responses_completed_sent = True
            full_text = "".join(accumulated_text)
            if not has_exact_comp_toks:
                comp_toks = estimate_tokens_from_text(full_text)
            await _send_chunk(
                format_responses_sse_event(
                    "response.output_text.done",
                    {
                        "item_id": message_id,
                        "output_index": 0,
                        "content_index": 0,
                        "text": full_text,
                    },
                )
            )
            final_resp = build_responses_object(
                response_id=response_id,
                message_id=message_id,
                requested_model=model,
                text=full_text,
                prompt_tokens=prompt_toks,
                completion_tokens=comp_toks,
                status="completed",
                created_at=created_at,
            )
            await _send_chunk(
                format_responses_sse_event("response.completed", {"response": final_resp})
            )

        async def _forward_openai_sse_to_responses(openai_sse_bytes: bytes) -> None:
            nonlocal prompt_toks, comp_toks, has_exact_comp_toks
            for sse_line in openai_sse_bytes.decode("utf-8", errors="replace").splitlines():
                s = sse_line.strip()
                if not s.startswith("data:"):
                    continue
                delta_text, u_upd, is_done = extract_chat_sse_delta(s[5:].strip())
                if "prompt_tokens" in u_upd:
                    prompt_toks = u_upd["prompt_tokens"]
                if "completion_tokens" in u_upd:
                    comp_toks = u_upd["completion_tokens"]
                    has_exact_comp_toks = True
                if delta_text:
                    accumulated_text.append(delta_text)
                    await _send_chunk(
                        format_responses_sse_event(
                            "response.output_text.delta",
                            {
                                "item_id": message_id,
                                "output_index": 0,
                                "content_index": 0,
                                "delta": delta_text,
                            },
                        )
                    )
                if is_done:
                    await _emit_responses_completed()

        try:
            if is_responses_api:
                initial_resp = build_responses_object(
                    response_id=response_id,
                    message_id=message_id,
                    requested_model=model,
                    text="",
                    prompt_tokens=0,
                    completion_tokens=0,
                    status="in_progress",
                    created_at=created_at,
                )
                await _send_chunk(
                    format_responses_sse_event("response.created", {"response": initial_resp})
                )
                await _send_chunk(
                    format_responses_sse_event(
                        "response.output_item.added",
                        {
                            "output_index": 0,
                            "item": {
                                "id": message_id,
                                "type": "message",
                                "status": "in_progress",
                                "role": "assistant",
                                "content": [],
                            },
                        },
                    )
                )

            async for raw_chunk in dispatch.stream.iter_chunks():
                if dispatch.protocol_translation == "none" and not is_responses_api:
                    await _send_chunk(raw_chunk)
                    # Count delta tokens heuristically from streamed chunks
                    comp_toks += max(1, len(raw_chunk) // 24)
                else:
                    buffer += raw_chunk.decode("utf-8", errors="replace")
                    while "\n" in buffer:
                        line, buffer = buffer.split("\n", 1)
                        stripped = line.strip()
                        if not stripped.startswith("data:"):
                            continue
                        ev_data = stripped[5:].strip()
                        if dispatch.protocol_translation == "none":
                            await _forward_openai_sse_to_responses(f"data: {ev_data}\n\n".encode())
                        else:
                            if dispatch.protocol_translation == "anthropic":
                                translated, usage_upd = translate_anthropic_sse_event(
                                    ev_data, completion_id, model
                                )
                            else:
                                translated, usage_upd, _ = translate_gemini_sse_event(
                                    ev_data, completion_id, model
                                )
                            if "prompt_tokens" in usage_upd:
                                prompt_toks = usage_upd["prompt_tokens"]
                            if "completion_tokens" in usage_upd:
                                comp_toks = usage_upd["completion_tokens"]
                                has_exact_comp_toks = True
                            if translated:
                                if is_responses_api:
                                    await _forward_openai_sse_to_responses(translated)
                                else:
                                    await _send_chunk(translated)

            if is_responses_api and not responses_completed_sent:
                await _emit_responses_completed()
            writer.write(b"0\r\n\r\n")
            await writer.drain()
        except Exception:
            stream_ok = False
        finally:
            latency_ms = (time.perf_counter() - dispatch.started_at) * 1000.0
            self.router.record_stream_outcome(dispatch.upstream.name, stream_ok, latency_ms)
            total_toks = prompt_toks + comp_toks
            cost_usd = calculate_cost_usd(model, prompt_toks, comp_toks, self.config.pricing)
            self.rate_limiter.record_actual_tokens(
                tenant.id, actual_tokens=total_toks, already_reserved=est_tokens
            )
            self.metrics.record_request(
                tenant=tenant.name,
                upstream=dispatch.upstream.name,
                model=model,
                status_code=200 if stream_ok else 502,
                latency_ms=latency_ms,
                prompt_tokens=prompt_toks,
                completion_tokens=comp_toks,
                cost_usd=cost_usd,
            )
            self.store.enqueue_settle_budget(
                reservation_id,
                UsageRecord(
                    id=f"usg_{uuid.uuid4().hex[:12]}",
                    timestamp=time.time(),
                    trace_id=trace_id,
                    tenant_id=tenant.id,
                    key_id=vkey.id,
                    upstream=dispatch.upstream.name,
                    model=model,
                    prompt_tokens=prompt_toks,
                    completion_tokens=comp_toks,
                    total_tokens=total_toks,
                    cost_usd=cost_usd,
                    latency_ms=latency_ms,
                    status_code=200 if stream_ok else 502,
                    cached=False,
                    streamed=True,
                ),
            )

    async def _handle_admin(
        self, req: HttpRequest, writer: asyncio.StreamWriter, base_headers: dict[str, str]
    ) -> None:
        allow_readonly = req.method == "GET"
        if not await self._authenticate_admin_async(req.headers, allow_readonly=allow_readonly):
            await _write_json(
                writer,
                401,
                {"error": {"message": "Admin authentication required"}},
                headers=base_headers,
            )
            return

        path = req.path
        if path == "/admin/overview" and req.method == "GET":
            await _write_json(
                writer,
                200,
                {
                    "metrics": self.metrics.snapshot_json(),
                    "cache": self.cache.stats(),
                    "upstreams": self.router.list_upstreams(),
                    "tenants_count": len(self.store.list_tenants()),
                    "keys_count": len(self.store.list_virtual_keys()),
                },
                headers=base_headers,
            )
            return

        if path == "/admin/upstreams" and req.method == "GET":
            await _write_json(
                writer, 200, {"upstreams": self.router.list_upstreams()}, headers=base_headers
            )
            return

        if path.startswith("/admin/upstreams/") and req.method == "POST":
            parts = path.strip("/").split("/")
            if len(parts) == 4 and parts[3] in ("trip", "reset"):
                up_name, action = parts[2], parts[3]
                snap = (
                    self.router.trip_upstream(up_name)
                    if action == "trip"
                    else self.router.reset_upstream(up_name)
                )
                if snap is None:
                    await _write_json(
                        writer,
                        404,
                        {"error": {"message": f"Unknown upstream '{up_name}'"}},
                        headers=base_headers,
                    )
                    return
                await _write_json(
                    writer,
                    200,
                    {"upstream": up_name, "health": snap.to_dict()},
                    headers=base_headers,
                )
                return

        if path == "/admin/tenants" and req.method == "GET":
            tenants_out: list[dict[str, Any]] = []
            for t in self.store.list_tenants():
                daily, monthly = self.store.get_tenant_spend(t.id)
                item = t.to_dict()
                item["daily_spend_usd"] = round(daily, 6)
                item["monthly_spend_usd"] = round(monthly, 6)
                tenants_out.append(item)
            await _write_json(writer, 200, {"tenants": tenants_out}, headers=base_headers)
            return

        if path == "/admin/tenants" and req.method == "POST":
            body = json.loads(req.body.decode("utf-8"))
            if "name" not in body:
                await _write_json(
                    writer,
                    400,
                    {"error": {"message": "Field 'name' is required"}},
                    headers=base_headers,
                )
                return
            try:
                tenant = self.store.create_tenant(
                    name=str(body["name"]),
                    rpm_limit=int(body.get("rpm_limit", 60)),
                    tpm_limit=int(body.get("tpm_limit", 120_000)),
                    daily_budget_usd=float(body.get("daily_budget_usd", 50.0)),
                    monthly_budget_usd=float(body.get("monthly_budget_usd", 1000.0)),
                    allowed_models=tuple(body.get("allowed_models", ["*"])),
                )
            except Exception as exc:
                await _write_json(
                    writer, 409, {"error": {"message": str(exc)}}, headers=base_headers
                )
                return
            await _write_json(writer, 201, {"tenant": tenant.to_dict()}, headers=base_headers)
            return

        if path.startswith("/admin/tenants/") and req.method == "PATCH":
            tenant_id = path.split("/", 3)[3]
            body = json.loads(req.body.decode("utf-8"))
            updated = self.store.update_tenant(
                tenant_id,
                rpm_limit=int(body["rpm_limit"]) if "rpm_limit" in body else None,
                tpm_limit=int(body["tpm_limit"]) if "tpm_limit" in body else None,
                daily_budget_usd=(
                    float(body["daily_budget_usd"]) if "daily_budget_usd" in body else None
                ),
                monthly_budget_usd=(
                    float(body["monthly_budget_usd"]) if "monthly_budget_usd" in body else None
                ),
                allowed_models=(
                    tuple(body["allowed_models"]) if "allowed_models" in body else None
                ),
                enabled=bool(body["enabled"]) if "enabled" in body else None,
            )
            if updated is None:
                await _write_json(
                    writer,
                    404,
                    {"error": {"message": f"Tenant '{tenant_id}' not found"}},
                    headers=base_headers,
                )
                return
            await _write_json(writer, 200, {"tenant": updated.to_dict()}, headers=base_headers)
            return

        if path == "/admin/keys" and req.method == "GET":
            tid = req.query.get("tenant_id", [None])[0]
            keys = [k.to_dict() for k in self.store.list_virtual_keys(tenant_id=tid)]
            await _write_json(writer, 200, {"keys": keys}, headers=base_headers)
            return

        if path == "/admin/keys" and req.method == "POST":
            body = json.loads(req.body.decode("utf-8"))
            if "tenant_id" not in body or "name" not in body:
                await _write_json(
                    writer,
                    400,
                    {"error": {"message": "Fields 'tenant_id' and 'name' are required"}},
                    headers=base_headers,
                )
                return
            scopes_raw = body.get("scopes", ["inference"])
            try:
                scopes = tuple(KeyScope(s) for s in scopes_raw)
                vkey, secret = self.store.create_virtual_key(
                    tenant_id=str(body["tenant_id"]),
                    name=str(body["name"]),
                    scopes=scopes,
                )
            except ValueError as exc:
                await _write_json(
                    writer, 400, {"error": {"message": str(exc)}}, headers=base_headers
                )
                return
            await _write_json(
                writer, 201, {"key": vkey.to_dict(), "secret": secret}, headers=base_headers
            )
            return

        if path.startswith("/admin/keys/") and req.method == "DELETE":
            key_id = path.split("/", 3)[3]
            ok = self.store.revoke_virtual_key(key_id)
            if not ok:
                await _write_json(
                    writer,
                    404,
                    {"error": {"message": f"Key '{key_id}' not found"}},
                    headers=base_headers,
                )
                return
            await _write_json(
                writer, 200, {"revoked": True, "key_id": key_id}, headers=base_headers
            )
            return

        if path == "/admin/usage" and req.method == "GET":
            tid = req.query.get("tenant_id", [None])[0]
            limit = int(req.query.get("limit", ["100"])[0])
            records = [r.to_dict() for r in self.store.list_usage(tenant_id=tid, limit=limit)]
            await _write_json(writer, 200, {"usage": records}, headers=base_headers)
            return

        if path == "/admin/audit" and req.method == "GET":
            limit = int(req.query.get("limit", ["100"])[0])
            events = [e.to_dict() for e in self.store.list_audit_events(limit=limit)]
            await _write_json(writer, 200, {"events": events}, headers=base_headers)
            return

        if path == "/admin/cache/clear" and req.method == "POST":
            self.cache.clear()
            await _write_json(writer, 200, {"cleared": True}, headers=base_headers)
            return

        if path == "/admin/config/reload" and req.method == "POST":
            try:
                reload_info = self.reload_config()
            except ConfigError as exc:
                await _write_json(
                    writer, 400, {"error": {"message": str(exc)}}, headers=base_headers
                )
                return
            await _write_json(writer, 200, reload_info, headers=base_headers)
            return

        if path == "/admin/alerts" and req.method == "GET":
            limit = int(req.query.get("limit", ["50"])[0])
            await _write_json(
                writer,
                200,
                {"alerts": self.alerts.recent_deliveries(limit=limit)},
                headers=base_headers,
            )
            return

        await _write_json(
            writer,
            404,
            {"error": {"message": f"Unknown admin route: {req.method} {path}"}},
            headers=base_headers,
        )
