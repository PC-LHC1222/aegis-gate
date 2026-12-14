"""Live TCP/HTTP end-to-end & chaos-failover integration tests for aegis-gate."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from aegis_gate.cli import main as cli_main
from aegis_gate.http_client import http_request
from aegis_gate.models import (
    CacheConfig,
    CircuitBreakerConfig,
    GatewayConfig,
    GuardrailConfig,
    KeyScope,
    ModelPricing,
    ProviderType,
    UpstreamConfig,
)
from aegis_gate.server import AegisGateway
from aegis_gate.storage import GovernanceStore


@dataclass
class MockUpstream:
    """Configurable async HTTP/SSE mock LLM upstream for E2E and chaos tests."""

    provider: str = "openai"
    fail_status: int | None = None
    received_bodies: list[dict[str, Any]] = field(default_factory=list)
    server: asyncio.AbstractServer | None = None
    port: int = 0

    async def start(self) -> None:
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = int(self.server.sockets[0].getsockname()[1])

    async def stop(self) -> None:
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            req_line = await reader.readline()
            if not req_line:
                return
            content_len = 0
            while True:
                line = await reader.readline()
                if line in (b"", b"\r\n", b"\n"):
                    break
                if line.lower().startswith(b"content-length:"):
                    content_len = int(line.split(b":", 1)[1].strip())
            body_raw = await reader.readexactly(content_len) if content_len > 0 else b"{}"
            body = json.loads(body_raw.decode("utf-8"))
            self.received_bodies.append(body)

            if self.fail_status is not None:
                err = json.dumps({"error": {"message": "injected fault"}}).encode()
                writer.write(
                    f"HTTP/1.1 {self.fail_status} Error\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(err)}\r\nConnection: close\r\n\r\n".encode()
                    + err
                )
                await writer.drain()
                return

            if body.get("stream"):
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                    b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
                )
                await writer.drain()
                if self.provider == "anthropic":
                    events = [
                        b'data: {"type":"message_start","message":{"usage":{"input_tokens":10}}}\n\n',
                        b'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Hello "}}\n\n',
                        b'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Anthropic!"}}\n\n',
                        b'data: {"type":"message_delta","usage":{"output_tokens":4}}\n\n',
                        b'data: {"type":"message_stop"}\n\n',
                    ]
                else:
                    c1 = json.dumps(
                        {
                            "id": "chatcmpl-s1",
                            "object": "chat.completion.chunk",
                            "created": 1,
                            "model": body.get("model"),
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {"content": "Streamed "},
                                    "finish_reason": None,
                                }
                            ],
                        }
                    )
                    c2 = json.dumps(
                        {
                            "id": "chatcmpl-s1",
                            "object": "chat.completion.chunk",
                            "created": 1,
                            "model": body.get("model"),
                            "choices": [
                                {"index": 0, "delta": {"content": "OK!"}, "finish_reason": "stop"}
                            ],
                        }
                    )
                    events = [
                        f"data: {c1}\n\n".encode(),
                        f"data: {c2}\n\n".encode(),
                        b"data: [DONE]\n\n",
                    ]
                for ev in events:
                    writer.write(f"{len(ev):x}\r\n".encode() + ev + b"\r\n")
                    await writer.drain()
                writer.write(b"0\r\n\r\n")
                await writer.drain()
                return

            if self.provider == "anthropic":
                resp_obj = {
                    "id": "msg_fallback",
                    "type": "message",
                    "content": [{"type": "text", "text": "Fallback from Anthropic"}],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 20, "output_tokens": 10},
                }
            else:
                user_text = body.get("messages", [{}])[-1].get("content", "")
                resp_obj = {
                    "id": "chatcmpl-primary",
                    "object": "chat.completion",
                    "created": 1700000000,
                    "model": body.get("model"),
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": f"Echo: {user_text}"},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150},
                }
            resp_bytes = json.dumps(resp_obj).encode("utf-8")
            writer.write(
                f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(resp_bytes)}\r\nConnection: close\r\n\r\n".encode()
                + resp_bytes
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()


def test_full_gateway_e2e_failover_streaming_budget_guardrails_and_admin() -> None:
    async def _run() -> None:
        primary = MockUpstream(provider="openai")
        fallback = MockUpstream(provider="anthropic")
        await primary.start()
        await fallback.start()

        store = GovernanceStore(":memory:")
        cfg = GatewayConfig(
            host="127.0.0.1",
            port=0,
            admin_token="adm-secret-token",
            require_auth=True,
            retry_base_delay_seconds=0.01,
            retry_max_delay_seconds=0.02,
            circuit_breaker=CircuitBreakerConfig(
                failure_threshold=2,
                error_rate_threshold=0.5,
                recovery_timeout_seconds=60.0,
            ),
            cache=CacheConfig(enabled=True, ttl_seconds=60.0),
            guardrails=GuardrailConfig(enabled=True),
            pricing={
                "gpt-4o": ModelPricing(1000.0, 1000.0)
            },  # High test rate to trigger budget quickly
            upstreams=[
                UpstreamConfig(
                    name="openai-primary",
                    provider=ProviderType.OPENAI,
                    base_url=f"http://127.0.0.1:{primary.port}",
                    models=("gpt-4o",),
                    priority=1,
                    max_retries=1,
                ),
                UpstreamConfig(
                    name="anthropic-fallback",
                    provider=ProviderType.ANTHROPIC,
                    base_url=f"http://127.0.0.1:{fallback.port}",
                    models=("gpt-4o", "claude-sonnet-4"),
                    model_map={"gpt-4o": "claude-sonnet-4"},
                    priority=2,
                    max_retries=0,
                ),
            ],
        )
        gw = AegisGateway(cfg, store=store)
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        adm_hdr = {"Authorization": "Bearer adm-secret-token", "Content-Type": "application/json"}

        try:
            # 1. Health & readiness
            h = await http_request("GET", f"{base}/healthz")
            assert h.status_code == 200
            r = await http_request("GET", f"{base}/readyz")
            assert r.status_code == 200 and json.loads(r.body)["healthy_upstreams"] == 2

            # 2. Admin Control Plane: create tenant & virtual key
            t_resp = await http_request(
                "POST",
                f"{base}/admin/tenants",
                headers=adm_hdr,
                body=json.dumps(
                    {"name": "enterprise-a", "rpm_limit": 50, "daily_budget_usd": 0.40}
                ).encode(),
            )
            assert t_resp.status_code == 201
            tenant_id = json.loads(t_resp.body)["tenant"]["id"]

            k_resp = await http_request(
                "POST",
                f"{base}/admin/keys",
                headers=adm_hdr,
                body=json.dumps({"tenant_id": tenant_id, "name": "app-key"}).encode(),
            )
            assert k_resp.status_code == 201
            k_payload = json.loads(k_resp.body)
            api_secret = k_payload["secret"]
            inf_hdr = {"Authorization": f"Bearer {api_secret}", "Content-Type": "application/json"}

            # Unauthenticated request rejected
            unauth = await http_request("POST", f"{base}/v1/chat/completions", body=b"{}")
            assert unauth.status_code == 401

            # 3. Inference with PII redaction + Cache MISS then HIT
            req_body = json.dumps(
                {
                    "model": "gpt-4o",
                    "messages": [{"role": "user", "content": "Contact bob@corp.com please"}],
                }
            ).encode()
            c1 = await http_request(
                "POST", f"{base}/v1/chat/completions", headers=inf_hdr, body=req_body
            )
            assert c1.status_code == 200
            assert c1.headers["x-aegis-cache"] == "MISS"
            assert c1.headers["x-aegis-upstream"] == "openai-primary"
            assert "email" in c1.headers.get("x-aegis-guardrails", "")
            # Verify upstream never received raw email
            assert "bob@corp.com" not in primary.received_bodies[-1]["messages"][0]["content"]
            assert "[REDACTED:EMAIL]" in primary.received_bodies[-1]["messages"][0]["content"]

            c2 = await http_request(
                "POST", f"{base}/v1/chat/completions", headers=inf_hdr, body=req_body
            )
            assert c2.status_code == 200
            assert c2.headers["x-aegis-cache"] == "HIT"
            assert c2.headers["x-aegis-upstream"] == "cache"

            # 4. Chaos Failover: primary returns 502 -> trips circuit breaker -> automatic Anthropic protocol fallback!
            primary.fail_status = 502
            req_failover = json.dumps(
                {"model": "gpt-4o", "messages": [{"role": "user", "content": "Test failover"}]}
            ).encode()
            cf = await http_request(
                "POST", f"{base}/v1/chat/completions", headers=inf_hdr, body=req_failover
            )
            assert cf.status_code == 200
            assert cf.headers["x-aegis-upstream"] == "anthropic-fallback"
            assert (
                json.loads(cf.body)["choices"][0]["message"]["content"] == "Fallback from Anthropic"
            )
            assert fallback.received_bodies[-1]["model"] == "claude-sonnet-4"

            # Verify circuit breaker for openai-primary is now OPEN
            ups = json.loads(
                (await http_request("GET", f"{base}/admin/upstreams", headers=adm_hdr)).body
            )["upstreams"]
            primary_health = next(u["health"] for u in ups if u["name"] == "openai-primary")
            assert primary_health["state"] == "open"

            # 5. Live SSE Streaming translated transparently from Anthropic fallback!
            stream_req = json.dumps(
                {
                    "model": "gpt-4o",
                    "stream": True,
                    "messages": [{"role": "user", "content": "Stream test"}],
                }
            ).encode()
            cs = await http_request(
                "POST", f"{base}/v1/chat/completions", headers=inf_hdr, body=stream_req
            )
            assert cs.status_code == 200
            assert "text/event-stream" in cs.headers["content-type"]
            assert b"Hello " in cs.body and b"Anthropic!" in cs.body and b"[DONE]" in cs.body

            # 6. Admin reset circuit breaker & restore primary
            primary.fail_status = None
            rst = await http_request(
                "POST", f"{base}/admin/upstreams/openai-primary/reset", headers=adm_hdr
            )
            assert rst.status_code == 200
            assert json.loads(rst.body)["health"]["state"] == "closed"

            # 7. Exhaust daily USD budget (0.40 USD) -> HTTP 402
            # Spend so far: c1 (150 toks * $1000/1M = $0.15) + cf (30 toks = $0.03) + cs (~14 toks = $0.014) ~= $0.194
            # Two more calls on primary ($0.15 each) push spend > $0.40
            for idx in range(3):
                r_bud = await http_request(
                    "POST",
                    f"{base}/v1/chat/completions",
                    headers=inf_hdr,
                    body=json.dumps(
                        {
                            "model": "gpt-4o",
                            "messages": [{"role": "user", "content": f"burn {idx}"}],
                        }
                    ).encode(),
                )
                if r_bud.status_code == 402:
                    break
            else:
                raise AssertionError("Expected HTTP 402 budget_exceeded")

            # 8. Prometheus metrics & Admin audit log verification
            prom = (await http_request("GET", f"{base}/metrics")).body.decode("utf-8")
            assert "aegis_requests_total" in prom
            assert "aegis_upstream_latency_ms_bucket" in prom
            assert "aegis_circuit_breaker_state" in prom
            assert "aegis_guardrail_matches_total" in prom

            audit = json.loads(
                (await http_request("GET", f"{base}/admin/audit", headers=adm_hdr)).body
            )
            event_types = {e["event_type"] for e in audit["events"]}
            assert "guardrail_triggered" in event_types
            assert "budget_exceeded" in event_types

            # 9. Admin overview, models, tenant update, usage, cache clear, trip, key revoke
            ov = json.loads(
                (await http_request("GET", f"{base}/admin/overview", headers=adm_hdr)).body
            )
            assert ov["tenants_count"] == 1
            assert ov["keys_count"] == 1
            assert ov["metrics"]["total_requests"] >= 4

            models_resp = await http_request("GET", f"{base}/v1/models", headers=inf_hdr)
            assert models_resp.status_code == 200
            model_ids = {m["id"] for m in json.loads(models_resp.body)["data"]}
            assert "gpt-4o" in model_ids

            upd = await http_request(
                "PATCH",
                f"{base}/admin/tenants/{tenant_id}",
                headers=adm_hdr,
                body=json.dumps({"rpm_limit": 2, "daily_budget_usd": 100.0}).encode(),
            )
            assert upd.status_code == 200
            assert json.loads(upd.body)["tenant"]["rpm_limit"] == 2

            usage_resp = json.loads(
                (await http_request("GET", f"{base}/admin/usage?limit=20", headers=adm_hdr)).body
            )
            assert len(usage_resp["usage"]) >= 3

            clr = await http_request("POST", f"{base}/admin/cache/clear", headers=adm_hdr)
            assert clr.status_code == 200 and json.loads(clr.body)["cleared"] is True

            trip = await http_request(
                "POST", f"{base}/admin/upstreams/openai-primary/trip", headers=adm_hdr
            )
            assert trip.status_code == 200 and json.loads(trip.body)["health"]["state"] == "open"

            key_id = k_payload["key"]["id"]
            rev = await http_request("DELETE", f"{base}/admin/keys/{key_id}", headers=adm_hdr)
            assert rev.status_code == 200 and json.loads(rev.body)["revoked"] is True

            after_rev = await http_request(
                "POST", f"{base}/v1/chat/completions", headers=inf_hdr, body=req_body
            )
            assert after_rev.status_code == 401
        finally:
            await gw.stop()
            await primary.stop()
            await fallback.stop()

    asyncio.run(_run())


def test_cli_init_validate_and_keygen(tmp_path: Path) -> None:
    cfg_file = tmp_path / "aegis.toml"
    db_file = tmp_path / "test.db"

    assert cli_main(["init", "-o", str(cfg_file)]) == 0
    assert cli_main(["validate", str(cfg_file)]) == 0
    assert (
        cli_main(
            [
                "keygen",
                "--db",
                str(db_file),
                "--tenant",
                "ops",
                "--scope",
                "admin",
                "--json",
            ]
        )
        == 0
    )

    store = GovernanceStore(db_file)
    try:
        keys = store.list_virtual_keys()
        assert len(keys) == 1
        assert keys[0].has_scope(KeyScope.ADMIN)
    finally:
        store.close()
