"""Zero-API-key interactive live demo for aegis-gate.

Spins up local mock OpenAI, Anthropic, and Gemini upstreams plus a live aegis-gate
server on http://127.0.0.1:8080, seeds realistic telemetry (PII redaction, exact &
semantic cache hits, Anthropic failover, /v1/responses, Prometheus metrics), and
serves the TypeScript Admin Control Plane at http://127.0.0.1:8080/ui.

Usage:
    python examples/live_demo.py              # Runs interactively until Ctrl+C
    python examples/live_demo.py --smoke      # Seeds traffic, prints summary, exits 0
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from typing import Any

from aegis_gate.http_client import http_request
from aegis_gate.models import (
    CacheConfig,
    CircuitBreakerConfig,
    GatewayConfig,
    GuardrailConfig,
    HedgingConfig,
    ProviderType,
    ShadowConfig,
    UpstreamConfig,
)
from aegis_gate.server import AegisGateway
from aegis_gate.storage import GovernanceStore


async def _start_mock_provider(
    provider: str, delay_sec: float = 0.01
) -> tuple[asyncio.Server, int]:
    async def _handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            req_line = (await reader.readline()).decode("latin-1").strip()
            path = req_line.split(" ")[1] if " " in req_line else "/"
            cl = 0
            while True:
                line = await reader.readline()
                if line in (b"", b"\r\n", b"\n"):
                    break
                if line.lower().startswith(b"content-length:"):
                    cl = int(line.split(b":", 1)[1].strip())
            raw = await reader.readexactly(cl) if cl > 0 else b"{}"
            req = json.loads(raw.decode("utf-8"))
            if delay_sec > 0:
                await asyncio.sleep(delay_sec)

            if provider == "anthropic":
                user_text = ""
                if req.get("messages"):
                    user_text = str(req["messages"][-1].get("content", ""))
                body_obj: dict[str, Any] = {
                    "id": "msg_demo_anth",
                    "type": "message",
                    "content": [
                        {"type": "text", "text": f"[Anthropic Demo] Answered: {user_text}"}
                    ],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 42, "output_tokens": 24},
                }
            elif provider == "gemini":
                user_text = ""
                if req.get("contents"):
                    parts = req["contents"][-1].get("parts", [])
                    if parts:
                        user_text = str(parts[0].get("text", ""))
                body_obj = {
                    "candidates": [
                        {
                            "content": {
                                "parts": [{"text": f"[Gemini Demo] Answered: {user_text}"}]
                            },
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {
                        "promptTokenCount": 36,
                        "candidatesTokenCount": 20,
                        "totalTokenCount": 56,
                    },
                }
            else:
                if req.get("stream"):
                    writer.write(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                        b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
                    )
                    for token in ("aegis-gate ", "streams ", "cleanly ", "over ", "SSE!"):
                        chunk = json.dumps(
                            {
                                "id": "chatcmpl-demo-stream",
                                "object": "chat.completion.chunk",
                                "created": 1700000000,
                                "model": req.get("model", "gpt-4o"),
                                "choices": [
                                    {"index": 0, "delta": {"content": token}, "finish_reason": None}
                                ],
                            }
                        )
                        ev = f"data: {chunk}\n\n".encode()
                        writer.write(f"{len(ev):x}\r\n".encode() + ev + b"\r\n")
                        await writer.drain()
                    done_ev = b"data: [DONE]\n\n"
                    writer.write(f"{len(done_ev):x}\r\n".encode() + done_ev + b"\r\n0\r\n\r\n")
                    await writer.drain()
                    return

                user_text = ""
                if req.get("messages"):
                    user_text = str(req["messages"][-1].get("content", ""))
                body_obj = {
                    "id": f"chatcmpl-demo-{path.strip('/').replace('/', '-')}",
                    "object": "chat.completion",
                    "created": 1700000000,
                    "model": req.get("model", "gpt-4o"),
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": f"[OpenAI Demo] Answered: {user_text}",
                            },
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {"prompt_tokens": 48, "completion_tokens": 28, "total_tokens": 76},
                }

            payload = json.dumps(body_obj).encode("utf-8")
            writer.write(
                f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n".encode()
                + payload
            )
            await writer.drain()
        except (asyncio.CancelledError, OSError):
            pass
        finally:
            with contextlib.suppress(OSError):
                writer.close()
                await writer.wait_closed()

    srv = await asyncio.start_server(_handler, "127.0.0.1", 0)
    return srv, int(srv.sockets[0].getsockname()[1])


async def run_demo(port: int, smoke: bool) -> None:
    oai_srv, oai_port = await _start_mock_provider("openai", delay_sec=0.01)
    anth_srv, anth_port = await _start_mock_provider("anthropic", delay_sec=0.015)
    gem_srv, gem_port = await _start_mock_provider("gemini", delay_sec=0.015)

    admin_token = "demo-admin-token-2026"
    store = GovernanceStore(":memory:")
    t_prod = store.create_tenant(
        "acme-prod", rpm_limit=300, tpm_limit=500_000, daily_budget_usd=50.0
    )
    t_dev = store.create_tenant(
        "dev-sandbox", rpm_limit=60, tpm_limit=100_000, daily_budget_usd=5.0
    )
    _, prod_key = store.create_virtual_key(t_prod.id, "checkout-service")
    _, dev_key = store.create_virtual_key(t_dev.id, "local-dev")

    cfg = GatewayConfig(
        host="127.0.0.1",
        port=0 if smoke else port,
        admin_token=admin_token,
        require_auth=True,
        circuit_breaker=CircuitBreakerConfig(failure_threshold=3, recovery_timeout_seconds=30.0),
        cache=CacheConfig(
            enabled=True, ttl_seconds=300.0, semantic_enabled=True, semantic_threshold=0.80
        ),
        guardrails=GuardrailConfig(enabled=True),
        hedging=HedgingConfig(enabled=True, hedge_delay_ms=120.0),
        shadow=ShadowConfig(enabled=True, target_upstream="gemini-canary", sample_rate=1.0),
        upstreams=[
            UpstreamConfig(
                name="openai-primary",
                provider=ProviderType.OPENAI,
                base_url=f"http://127.0.0.1:{oai_port}",
                models=("gpt-4o", "gpt-4o-mini"),
                priority=1,
            ),
            UpstreamConfig(
                name="anthropic-backup",
                provider=ProviderType.ANTHROPIC,
                base_url=f"http://127.0.0.1:{anth_port}",
                models=("claude-sonnet-4", "gpt-4o"),
                model_map={"gpt-4o": "claude-sonnet-4"},
                priority=2,
            ),
            UpstreamConfig(
                name="gemini-canary",
                provider=ProviderType.GEMINI,
                base_url=f"http://127.0.0.1:{gem_port}",
                models=("gemini-2.5-flash", "gpt-4o"),
                model_map={"gpt-4o": "gemini-2.5-flash"},
                priority=3,
            ),
        ],
    )

    gw = AegisGateway(cfg, store=store)
    await gw.start()
    base = f"http://127.0.0.1:{gw.bound_port}"
    hdr = {"Authorization": f"Bearer {prod_key}", "Content-Type": "application/json"}

    try:
        # Seed diverse demo traffic so Admin Console & Prometheus immediately show rich telemetry
        r1 = await http_request(
            "POST",
            f"{base}/v1/chat/completions",
            headers=hdr,
            body=json.dumps(
                {
                    "model": "gpt-4o",
                    "messages": [
                        {"role": "user", "content": "How do I reset my account password?"}
                    ],
                }
            ).encode(),
        )
        r2 = await http_request(
            "POST",
            f"{base}/v1/chat/completions",
            headers=hdr,
            body=json.dumps(
                {
                    "model": "gpt-4o",
                    "messages": [{"role": "user", "content": "how to reset my account password"}],
                }
            ).encode(),
        )
        r3 = await http_request(
            "POST",
            f"{base}/v1/responses",
            headers=hdr,
            body=json.dumps(
                {
                    "model": "claude-sonnet-4",
                    "instructions": "Be concise",
                    "input": "Contact ops@acme.io about incident #42",
                }
            ).encode(),
        )
        r4 = await http_request(
            "POST",
            f"{base}/v1/chat/completions",
            headers=hdr,
            body=json.dumps(
                {
                    "model": "gemini-2.5-flash",
                    "messages": [{"role": "user", "content": "Summarize gateway health"}],
                }
            ).encode(),
        )
        await gw.router.flush_shadow_tasks()

        print("=" * 68)
        print(f"aegis-gate Live Demo running at {base}")
        print(f"  Admin Console UI : {base}/ui")
        print(f"  OpenAPI 3.1 Spec : {base}/openapi.json")
        print(f"  Prometheus Metrics: {base}/metrics")
        print(f"  Admin Token      : {admin_token}")
        print(f"  Demo Virtual Key : {prod_key}  (tenant: acme-prod)")
        print(f"  Sandbox Key      : {dev_key}  (tenant: dev-sandbox)")
        print("-" * 68)
        print("Seeded sample traffic:")
        print(
            f"  1. OpenAI chat    -> HTTP {r1.status_code} | upstream={r1.headers.get('x-aegis-upstream')} | cache={r1.headers.get('x-aegis-cache')}"
        )
        print(
            f"  2. Semantic cache -> HTTP {r2.status_code} | upstream={r2.headers.get('x-aegis-upstream')} | cache={r2.headers.get('x-aegis-cache')} (score={r2.headers.get('x-aegis-cache-score')})"
        )
        print(
            f"  3. /v1/responses  -> HTTP {r3.status_code} | upstream={r3.headers.get('x-aegis-upstream')} | guardrails={r3.headers.get('x-aegis-guardrails')}"
        )
        print(
            f"  4. Gemini route   -> HTTP {r4.status_code} | upstream={r4.headers.get('x-aegis-upstream')}"
        )
        print("=" * 68)

        if smoke:
            assert r1.status_code == 200
            assert r2.headers.get("x-aegis-cache") == "SEMANTIC_HIT"
            assert r3.status_code == 200 and "email" in r3.headers.get("x-aegis-guardrails", "")
            assert r4.status_code == 200 and r4.headers.get("x-aegis-upstream") == "gemini-canary"
            print("Demo smoke check PASSED.")
            return

        print("Press Ctrl+C to stop the live demo server...")
        await asyncio.Event().wait()
    finally:
        await gw.stop()
        for srv in (oai_srv, anth_srv, gem_srv):
            srv.close()
            await srv.wait_closed()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run zero-API-key aegis-gate interactive demo")
    parser.add_argument("--port", type=int, default=8080, help="Port to bind (default: 8080)")
    parser.add_argument("--smoke", action="store_true", help="Run smoke traffic and exit")
    args = parser.parse_args()
    try:
        asyncio.run(run_demo(port=args.port, smoke=args.smoke))
    except KeyboardInterrupt:
        print("\nStopped.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
