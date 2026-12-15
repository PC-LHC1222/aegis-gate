"""v1.0.0 GA tests: /v1/responses, tail-latency hedging, semantic cache, OpenAPI 3.1, and doctor."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from pathlib import Path

from aegis_gate.cache import ResponseCache, compute_cache_key, cosine_similarity, embed_ngram_vector
from aegis_gate.cli import main as cli_main
from aegis_gate.http_client import http_request
from aegis_gate.models import (
    CacheConfig,
    GatewayConfig,
    GuardrailConfig,
    HedgingConfig,
    ProviderType,
    UpstreamConfig,
)
from aegis_gate.server import AegisGateway
from aegis_gate.storage import GovernanceStore


def test_semantic_similarity_cache_unit() -> None:
    v1 = embed_ngram_vector("How do I reset my account password?")
    v2 = embed_ngram_vector("how to reset my account password")
    v3 = embed_ngram_vector("Explain Raft consensus leader election algorithm")
    assert cosine_similarity(v1, v2) >= 0.80
    assert cosine_similarity(v1, v3) < 0.25

    cache = ResponseCache(
        CacheConfig(enabled=True, ttl_seconds=60.0, semantic_enabled=True, semantic_threshold=0.80)
    )
    p1 = {
        "model": "gpt-4o",
        "messages": [{"role": "user", "content": "How do I reset my account password?"}],
    }
    k1 = compute_cache_key("/v1/chat/completions", p1)
    cache.put(k1, {"answer": "Click Forgot Password"}, endpoint="/v1/chat/completions", payload=p1)

    p2 = {
        "model": "gpt-4o",
        "messages": [{"role": "user", "content": "how to reset my account password"}],
    }
    k2 = compute_cache_key("/v1/chat/completions", p2)
    status, score, data = cache.lookup(k2, endpoint="/v1/chat/completions", payload=p2)
    assert status == "SEMANTIC_HIT"
    assert score >= 0.80
    assert data == {"answer": "Click Forgot Password"}

    p3 = {
        "model": "gpt-4o",
        "messages": [{"role": "user", "content": "Explain Raft leader election"}],
    }
    k3 = compute_cache_key("/v1/chat/completions", p3)
    status3, _, data3 = cache.lookup(k3, endpoint="/v1/chat/completions", payload=p3)
    assert status3 == "MISS"
    assert data3 is None


def test_v1_responses_hedging_semantic_cache_and_openapi() -> None:
    async def _start_delayed_upstream(
        name: str, delay_sec: float
    ) -> tuple[asyncio.AbstractServer, int]:
        async def _handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await reader.readline()
                cl = 0
                while True:
                    line = await reader.readline()
                    if line in (b"", b"\r\n", b"\n"):
                        break
                    if line.lower().startswith(b"content-length:"):
                        cl = int(line.split(b":", 1)[1].strip())
                raw = await reader.readexactly(cl) if cl > 0 else b"{}"
                req_json = json.loads(raw.decode("utf-8"))
                if delay_sec > 0:
                    await asyncio.sleep(delay_sec)
                user_msg = req_json.get("messages", [{}])[-1].get("content", "")
                body = json.dumps(
                    {
                        "id": f"chatcmpl-{name}",
                        "object": "chat.completion",
                        "created": 1700000000,
                        "model": req_json.get("model", "gpt-4o"),
                        "choices": [
                            {
                                "index": 0,
                                "message": {"role": "assistant", "content": f"[{name}] {user_msg}"},
                                "finish_reason": "stop",
                            }
                        ],
                        "usage": {"prompt_tokens": 10, "completion_tokens": 6, "total_tokens": 16},
                    }
                ).encode()
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                    + body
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

    async def _run() -> None:
        slow_srv, slow_port = await _start_delayed_upstream("slow-primary", 0.90)
        fast_srv, fast_port = await _start_delayed_upstream("fast-backup", 0.005)

        store = GovernanceStore(":memory:")
        t = store.create_tenant("ga-tenant", rpm_limit=200)
        _, secret = store.create_virtual_key(t.id, "ga-key")

        cfg = GatewayConfig(
            host="127.0.0.1",
            port=0,
            admin_token="ga-super-strong-admin-token",
            require_auth=True,
            cache=CacheConfig(
                enabled=True, ttl_seconds=60.0, semantic_enabled=True, semantic_threshold=0.80
            ),
            hedging=HedgingConfig(enabled=True, hedge_delay_ms=50.0, max_hedges=1),
            guardrails=GuardrailConfig(enabled=True),
            upstreams=[
                UpstreamConfig(
                    name="slow-primary",
                    provider=ProviderType.OPENAI,
                    base_url=f"http://127.0.0.1:{slow_port}",
                    models=("gpt-4o",),
                    priority=1,
                ),
                UpstreamConfig(
                    name="fast-backup",
                    provider=ProviderType.OPENAI,
                    base_url=f"http://127.0.0.1:{fast_port}",
                    models=("gpt-4o",),
                    priority=2,
                ),
            ],
        )
        gw = AegisGateway(cfg, store=store)
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        hdr = {"Authorization": f"Bearer {secret}", "Content-Type": "application/json"}

        try:
            # 1. OpenAPI 3.1.0 specification endpoint
            spec_resp = await http_request("GET", f"{base}/openapi.json")
            assert spec_resp.status_code == 200
            spec = json.loads(spec_resp.body)
            assert spec["openapi"] == "3.1.0"
            assert "/v1/responses" in spec["paths"]
            assert "/admin/config/reload" in spec["paths"]

            # 2. Tail-latency hedging on /v1/responses: fast-backup beats 350ms slow-primary!
            t0 = time.perf_counter()
            r1 = await http_request(
                "POST",
                f"{base}/v1/responses",
                headers=hdr,
                body=json.dumps(
                    {
                        "model": "gpt-4o",
                        "instructions": "Be helpful",
                        "input": "How do I reset my account password?",
                    }
                ).encode(),
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            assert r1.status_code == 200
            assert r1.headers["x-aegis-upstream"] == "fast-backup"
            assert r1.headers.get("x-aegis-hedged") == "true"
            assert elapsed_ms < 700.0  # Faster than slow-primary's 900ms!
            r1_body = json.loads(r1.body)
            assert r1_body["object"] == "response"
            assert r1_body["status"] == "completed"
            assert "[fast-backup]" in r1_body["output_text"]
            assert r1_body["usage"]["total_tokens"] == 16

            # 3. Semantic cache hit on near-duplicate /v1/responses prompt
            r2 = await http_request(
                "POST",
                f"{base}/v1/responses",
                headers=hdr,
                body=json.dumps(
                    {
                        "model": "gpt-4o",
                        "instructions": "Be helpful",
                        "input": "how to reset my account password",
                    }
                ).encode(),
            )
            assert r2.status_code == 200
            assert r2.headers["x-aegis-cache"] == "SEMANTIC_HIT"
            assert float(r2.headers["x-aegis-cache-score"]) >= 0.80
            assert r2.headers["x-aegis-upstream"] == "cache"

            # 4. Prometheus metrics include hedged wins and semantic_hit
            prom = (await http_request("GET", f"{base}/metrics")).body.decode()
            assert 'aegis_hedged_wins_total{upstream="fast-backup"} 1' in prom
            assert 'aegis_cache_events_total{result="semantic_hit"} 1' in prom
        finally:
            await gw.stop()
            slow_srv.close()
            await slow_srv.wait_closed()
            fast_srv.close()
            await fast_srv.wait_closed()

    asyncio.run(_run())


def test_cli_doctor_diagnostics(tmp_path: Path) -> None:
    weak_cfg = tmp_path / "weak.toml"
    weak_cfg.write_text(
        f'[server]\ndb_path = "{(tmp_path / "d1.db").as_posix()}"\nadmin_token = "changeme"\n',
        encoding="utf-8",
    )
    assert cli_main(["doctor", "-c", str(weak_cfg), "--json"]) == 1

    strong_cfg = tmp_path / "strong.toml"
    strong_cfg.write_text(
        f"""
[server]
db_path = "{(tmp_path / "d2.db").as_posix()}"
admin_token = "super-secure-production-token-2026"

[[upstreams]]
name = "primary"
provider = "openai"
base_url = "https://api.openai.com"
models = ["gpt-4o"]
""",
        encoding="utf-8",
    )
    assert cli_main(["doctor", "-c", str(strong_cfg), "--json"]) == 0
