"""Tests covering GitHub issues #2 through #11 for aegis-gate v1.1.0."""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import json
import os
import zlib
from pathlib import Path
from typing import Any

from aegis_gate.cache import ResponseCache, compute_cache_key, cosine_similarity, embed_ngram_vector
from aegis_gate.config import ConfigError, parse_config_dict
from aegis_gate.http_client import (
    _get_default_ssl_context,
    http_request,
    resolve_proxy_url,
)
from aegis_gate.models import (
    CacheConfig,
    GatewayConfig,
    GuardrailConfig,
    ModelPricing,
    ProviderType,
    UpstreamConfig,
    UsageRecord,
)
from aegis_gate.protocol import (
    anthropic_to_openai_response,
    gemini_to_openai_response,
    openai_to_anthropic_request,
    openai_to_gemini_request,
    translate_anthropic_sse_event,
    translate_gemini_sse_event,
)
from aegis_gate.server import AegisGateway
from aegis_gate.storage import GovernanceStore

# ---------------------------------------------------------------------------
# Issue #3: CJK / Unicode semantic cache tokenization
# ---------------------------------------------------------------------------


def test_cjk_unicode_semantic_cache() -> None:
    zh1 = embed_ngram_vector("请问如何重置我的账户密码\uff1f")
    zh2 = embed_ngram_vector("如何重置我的账户密码")
    zh_unrelated = embed_ngram_vector("解释一下分布式系统中的共识算法原理")
    assert zh1 and zh2
    assert cosine_similarity(zh1, zh2) >= 0.85
    assert cosine_similarity(zh1, zh_unrelated) < 0.25

    ja1 = embed_ngram_vector("パスワードをリセットする方法を教えてください")
    ja2 = embed_ngram_vector("パスワードをリセットする方法を教えて")
    assert cosine_similarity(ja1, ja2) >= 0.85

    ko1 = embed_ngram_vector("계정 비밀번호를 재설정하는 방법을 알려주세요")
    ko2 = embed_ngram_vector("계정 비밀번호를 재설정하는 방법")
    assert cosine_similarity(ko1, ko2) >= 0.78

    mixed1 = embed_ngram_vector("如何在 Python 中使用 asyncio 协程\uff1f")
    mixed2 = embed_ngram_vector("如何在 python 中使用 asyncio 协程")
    assert cosine_similarity(mixed1, mixed2) >= 0.99

    cache = ResponseCache(
        CacheConfig(enabled=True, ttl_seconds=60.0, semantic_enabled=True, semantic_threshold=0.85)
    )
    p1 = {
        "model": "gpt-4o",
        "messages": [{"role": "user", "content": "请问如何重置我的账户密码\uff1f"}],
    }
    cache.put(
        compute_cache_key("/v1/chat/completions", p1),
        {"answer": "请点击忘记密码链接"},
        endpoint="/v1/chat/completions",
        payload=p1,
    )

    p2 = {
        "model": "gpt-4o",
        "messages": [{"role": "user", "content": "如何重置我的账户密码"}],
    }
    status, score, data = cache.lookup(
        compute_cache_key("/v1/chat/completions", p2),
        endpoint="/v1/chat/completions",
        payload=p2,
    )
    assert status == "SEMANTIC_HIT"
    assert score >= 0.85
    assert data == {"answer": "请点击忘记密码链接"}

    p3 = {
        "model": "gpt-4o",
        "messages": [{"role": "user", "content": "解释一下分布式系统中的共识算法原理"}],
    }
    status3, _, data3 = cache.lookup(
        compute_cache_key("/v1/chat/completions", p3),
        endpoint="/v1/chat/completions",
        payload=p3,
    )
    assert status3 == "MISS"
    assert data3 is None


# ---------------------------------------------------------------------------
# Issue #4: Inbound Transfer-Encoding: chunked decoding + max_body_bytes
# ---------------------------------------------------------------------------


def test_inbound_chunked_request_and_body_limit() -> None:
    async def _mock_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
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
            req = json.loads(raw.decode("utf-8"))
            text = req.get("messages", [{}])[-1].get("content", "")
            resp = json.dumps(
                {
                    "id": "chatcmpl-chunk",
                    "object": "chat.completion",
                    "created": 1,
                    "model": req.get("model", "gpt-4o"),
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": f"chunk-ok:{text}"},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8},
                }
            ).encode()
            writer.write(
                f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(resp)}\r\nConnection: close\r\n\r\n".encode()
                + resp
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def _send_raw(port: int, raw_http: bytes) -> tuple[int, bytes]:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(raw_http)
            await writer.drain()
            status_line = await reader.readline()
            code = int(status_line.decode("latin-1").split(" ")[1])
            while True:
                hdr = await reader.readline()
                if hdr in (b"", b"\r\n", b"\n"):
                    break
            body = await reader.read()
            return code, body
        finally:
            writer.close()
            await writer.wait_closed()

    async def _run() -> None:
        up = await asyncio.start_server(_mock_upstream, "127.0.0.1", 0)
        up_port = int(up.sockets[0].getsockname()[1])
        cfg = GatewayConfig(
            host="127.0.0.1",
            port=0,
            require_auth=False,
            max_body_bytes=256,
            upstreams=[
                UpstreamConfig(
                    name="mock",
                    provider=ProviderType.OPENAI,
                    base_url=f"http://127.0.0.1:{up_port}",
                    models=("gpt-4o",),
                )
            ],
        )
        gw = AegisGateway(cfg, store=GovernanceStore(":memory:"))
        await gw.start()
        try:
            payload_bytes = json.dumps(
                {
                    "model": "gpt-4o",
                    "messages": [{"role": "user", "content": "hello chunked"}],
                }
            ).encode("utf-8")
            part1, part2 = payload_bytes[:20], payload_bytes[20:]
            chunked_req = (
                b"POST /v1/chat/completions HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Content-Type: application/json\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Connection: close\r\n\r\n"
                + f"{len(part1):x};ext=1\r\n".encode()
                + part1
                + b"\r\n"
                + f"{len(part2):x}\r\n".encode()
                + part2
                + b"\r\n0\r\n\r\n"
            )
            code, body = await _send_raw(gw.bound_port, chunked_req)
            assert code == 200
            parsed = json.loads(body)
            assert parsed["choices"][0]["message"]["content"] == "chunk-ok:hello chunked"

            # Exceeding max_body_bytes via chunked encoding -> HTTP 413
            big_chunk = b"x" * 300
            oversize_req = (
                b"POST /v1/chat/completions HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                + f"{len(big_chunk):x}\r\n".encode()
                + big_chunk
                + b"\r\n0\r\n\r\n"
            )
            code_big, _ = await _send_raw(gw.bound_port, oversize_req)
            assert code_big == 413

            # Malformed chunk size -> HTTP 400
            bad_req = (
                b"POST /v1/chat/completions HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                b"ZZZZ\r\nhello\r\n0\r\n\r\n"
            )
            code_bad, _ = await _send_raw(gw.bound_port, bad_req)
            assert code_bad == 400
        finally:
            await gw.stop()
            up.close()
            await up.wait_closed()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Issue #5: POST /admin/config/reload updates [cache] settings
# ---------------------------------------------------------------------------


def test_config_reload_reconfigures_cache(tmp_path: Path) -> None:
    async def _echo_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await reader.readline()
            cl = 0
            while True:
                line = await reader.readline()
                if line in (b"", b"\r\n", b"\n"):
                    break
                if line.lower().startswith(b"content-length:"):
                    cl = int(line.split(b":", 1)[1].strip())
            if cl:
                await reader.readexactly(cl)
            resp = json.dumps(
                {
                    "id": "chatcmpl-1",
                    "object": "chat.completion",
                    "created": 1,
                    "model": "gpt-4o",
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": "cached-answer"},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
                }
            ).encode()
            writer.write(
                f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(resp)}\r\nConnection: close\r\n\r\n".encode()
                + resp
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def _run() -> None:
        up = await asyncio.start_server(_echo_upstream, "127.0.0.1", 0)
        up_port = int(up.sockets[0].getsockname()[1])
        cfg_file = tmp_path / "aegis.toml"

        def _write_cfg(*, enabled: bool, semantic: bool, max_entries: int, ttl: float) -> None:
            cfg_file.write_text(
                f"""
[server]
host = "127.0.0.1"
port = 0
admin_token = "reload-admin-secret"
require_auth = false

[cache]
enabled = {"true" if enabled else "false"}
ttl_seconds = {ttl}
max_entries = {max_entries}
semantic_enabled = {"true" if semantic else "false"}
semantic_threshold = 0.80

[[upstreams]]
name = "mock"
provider = "openai"
base_url = "http://127.0.0.1:{up_port}"
models = ["gpt-4o"]
""",
                encoding="utf-8",
            )

        _write_cfg(enabled=True, semantic=False, max_entries=100, ttl=300.0)
        from aegis_gate.config import load_config

        gw = AegisGateway(load_config(cfg_file), store=GovernanceStore(":memory:"))
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        adm = {"Authorization": "Bearer reload-admin-secret"}
        try:
            # Reload with semantic_enabled=true and smaller max_entries
            _write_cfg(enabled=True, semantic=True, max_entries=8, ttl=120.0)
            rel = await http_request("POST", f"{base}/admin/config/reload", headers=adm)
            assert rel.status_code == 200

            ov = json.loads((await http_request("GET", f"{base}/admin/overview", headers=adm)).body)
            assert ov["cache"]["enabled"] is True
            assert ov["cache"]["semantic_enabled"] is True
            assert ov["cache"]["max_entries"] == 8
            assert ov["cache"]["ttl_seconds"] == 120.0

            # Seed cache then verify SEMANTIC_HIT works after hot-reload
            r1 = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {
                        "model": "gpt-4o",
                        "messages": [
                            {"role": "user", "content": "How do I reset my account password?"}
                        ],
                    }
                ).encode(),
            )
            assert r1.headers["x-aegis-cache"] == "MISS"

            r2 = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {
                        "model": "gpt-4o",
                        "messages": [
                            {"role": "user", "content": "how to reset my account password"}
                        ],
                    }
                ).encode(),
            )
            assert r2.headers["x-aegis-cache"] == "SEMANTIC_HIT"

            # Reload with cache disabled -> BYPASS
            _write_cfg(enabled=False, semantic=False, max_entries=8, ttl=60.0)
            rel2 = await http_request("POST", f"{base}/admin/config/reload", headers=adm)
            assert rel2.status_code == 200
            assert json.loads(rel2.body)["cache_enabled"] is False

            r3 = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {
                        "model": "gpt-4o",
                        "messages": [
                            {"role": "user", "content": "How do I reset my account password?"}
                        ],
                    }
                ).encode(),
            )
            assert r3.headers["x-aegis-cache"] == "BYPASS"
        finally:
            await gw.stop()
            up.close()
            await up.wait_closed()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Issue #6: POST /v1/responses with stream=true across OpenAI/Anthropic/Gemini
# ---------------------------------------------------------------------------


def test_v1_responses_streaming_openai_anthropic_gemini() -> None:
    async def _start_sse_upstream(kind: str) -> tuple[asyncio.AbstractServer, int]:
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
                if cl:
                    await reader.readexactly(cl)
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                    b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
                )
                await writer.drain()
                if kind == "openai":
                    events = [
                        b'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"OpenAI "},"finish_reason":null}]}\n\n',
                        b'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"Stream"},"finish_reason":"stop"}],"usage":{"prompt_tokens":11,"completion_tokens":4}}\n\n',
                        b"data: [DONE]\n\n",
                    ]
                elif kind == "anthropic":
                    events = [
                        b'data: {"type":"message_start","message":{"usage":{"input_tokens":12}}}\n\n',
                        b'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Claude "}}\n\n',
                        b'data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Stream"}}\n\n',
                        b'data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}\n\n',
                        b'data: {"type":"message_stop"}\n\n',
                    ]
                else:
                    events = [
                        b'data: {"candidates":[{"content":{"parts":[{"text":"Gemini "}]}}],"usageMetadata":{"promptTokenCount":13,"candidatesTokenCount":2}}\n\n',
                        b'data: {"candidates":[{"content":{"parts":[{"text":"Stream"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":13,"candidatesTokenCount":6}}\n\n',
                    ]
                for ev in events:
                    writer.write(f"{len(ev):x}\r\n".encode() + ev + b"\r\n")
                    await writer.drain()
                writer.write(b"0\r\n\r\n")
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        srv = await asyncio.start_server(_handler, "127.0.0.1", 0)
        return srv, int(srv.sockets[0].getsockname()[1])

    async def _run() -> None:
        oai_srv, oai_port = await _start_sse_upstream("openai")
        anth_srv, anth_port = await _start_sse_upstream("anthropic")
        gem_srv, gem_port = await _start_sse_upstream("gemini")
        cfg = GatewayConfig(
            host="127.0.0.1",
            port=0,
            require_auth=False,
            upstreams=[
                UpstreamConfig(
                    name="oai",
                    provider=ProviderType.OPENAI,
                    base_url=f"http://127.0.0.1:{oai_port}",
                    models=("gpt-4o",),
                ),
                UpstreamConfig(
                    name="anth",
                    provider=ProviderType.ANTHROPIC,
                    base_url=f"http://127.0.0.1:{anth_port}",
                    models=("claude-sonnet-4",),
                ),
                UpstreamConfig(
                    name="gem",
                    provider=ProviderType.GEMINI,
                    base_url=f"http://127.0.0.1:{gem_port}",
                    models=("gemini-2.5-flash",),
                ),
            ],
        )
        gw = AegisGateway(cfg, store=GovernanceStore(":memory:"))
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        try:
            for model, expected_text in [
                ("gpt-4o", "OpenAI Stream"),
                ("claude-sonnet-4", "Claude Stream"),
                ("gemini-2.5-flash", "Gemini Stream"),
            ]:
                resp = await http_request(
                    "POST",
                    f"{base}/v1/responses",
                    headers={"Content-Type": "application/json"},
                    body=json.dumps({"model": model, "input": "hello", "stream": True}).encode(),
                )
                assert resp.status_code == 200
                assert "text/event-stream" in resp.headers.get("content-type", "")
                text_body = resp.body.decode("utf-8")
                assert "event: response.created" in text_body
                assert "event: response.output_item.added" in text_body
                assert "event: response.output_text.delta" in text_body
                assert "event: response.output_text.done" in text_body
                assert "event: response.completed" in text_body

                # Parse completed event JSON
                completed_payload: dict[str, Any] | None = None
                for block in text_body.strip().split("\n\n"):
                    if "event: response.completed" in block:
                        for line in block.splitlines():
                            if line.startswith("data:"):
                                completed_payload = json.loads(line[5:].strip())
                assert completed_payload is not None
                assert completed_payload["response"]["output_text"] == expected_text
                assert completed_payload["response"]["status"] == "completed"
        finally:
            await gw.stop()
            for s in (oai_srv, anth_srv, gem_srv):
                s.close()
                await s.wait_closed()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Issue #10: Concurrent USD budget reserve/settle ledger prevents overshoot
# ---------------------------------------------------------------------------


def test_concurrent_budget_reserve_settle_prevents_overshoot() -> None:
    # Unit test for GovernanceStore reserve/settle/release
    unit_store = GovernanceStore(":memory:")
    try:
        tenant = unit_store.create_tenant("burst", daily_budget_usd=0.25, monthly_budget_usd=10.0)
        ok1, _, r1, _, _ = unit_store.reserve_budget(tenant, estimated_cost_usd=0.10)
        ok2, _, r2, _, _ = unit_store.reserve_budget(tenant, estimated_cost_usd=0.10)
        ok3, msg3, r3, _, _ = unit_store.reserve_budget(tenant, estimated_cost_usd=0.10)
        assert ok1 is True and r1 is not None
        assert ok2 is True and r2 is not None
        assert ok3 is False and r3 is None and "Daily budget exceeded" in msg3

        unit_store.release_budget(r2)
        ok4, _, r4, _, _ = unit_store.reserve_budget(tenant, estimated_cost_usd=0.10)
        assert ok4 is True and r4 is not None
    finally:
        unit_store.close()

    # Live concurrent burst E2E test
    async def _slow_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await reader.readline()
            cl = 0
            while True:
                line = await reader.readline()
                if line in (b"", b"\r\n", b"\n"):
                    break
                if line.lower().startswith(b"content-length:"):
                    cl = int(line.split(b":", 1)[1].strip())
            if cl:
                await reader.readexactly(cl)
            await asyncio.sleep(0.08)
            resp = json.dumps(
                {
                    "id": "chatcmpl-b",
                    "object": "chat.completion",
                    "created": 1,
                    "model": "gpt-4o",
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": "ok"},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 90, "total_tokens": 100},
                }
            ).encode()
            writer.write(
                f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(resp)}\r\nConnection: close\r\n\r\n".encode()
                + resp
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def _run() -> None:
        up = await asyncio.start_server(_slow_upstream, "127.0.0.1", 0)
        up_port = int(up.sockets[0].getsockname()[1])
        store = GovernanceStore(":memory:")
        tenant = store.create_tenant(
            "burst-e2e", rpm_limit=500, daily_budget_usd=0.25, monthly_budget_usd=10.0
        )
        _, secret = store.create_virtual_key(tenant.id, "k1")

        # Pricing: $1000 / 1M tokens -> 100 max_tokens reserves ~$0.105
        cfg = GatewayConfig(
            host="127.0.0.1",
            port=0,
            require_auth=True,
            cache=CacheConfig(enabled=False),
            guardrails=GuardrailConfig(enabled=False),
            pricing={"gpt-4o": ModelPricing(1000.0, 1000.0)},
            upstreams=[
                UpstreamConfig(
                    name="slow",
                    provider=ProviderType.OPENAI,
                    base_url=f"http://127.0.0.1:{up_port}",
                    models=("gpt-4o",),
                )
            ],
        )
        gw = AegisGateway(cfg, store=store)
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        hdr = {"Authorization": f"Bearer {secret}", "Content-Type": "application/json"}
        try:
            body = json.dumps(
                {
                    "model": "gpt-4o",
                    "max_tokens": 100,
                    "messages": [{"role": "user", "content": "hi"}],
                }
            ).encode()
            responses = await asyncio.gather(
                *(
                    http_request("POST", f"{base}/v1/chat/completions", headers=hdr, body=body)
                    for _ in range(6)
                )
            )
            codes = [r.status_code for r in responses]
            assert codes.count(200) == 2
            assert codes.count(402) == 4
            daily_spend, _ = store.get_tenant_spend(tenant.id)
            assert daily_spend <= 0.25
        finally:
            await gw.stop()
            up.close()
            await up.wait_closed()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Issue #11: Configurable CORS allowed origins (and admin_cors_origins)
# ---------------------------------------------------------------------------


def test_configurable_cors_origins_and_admin_allowlist() -> None:
    parsed = parse_config_dict(
        {
            "server": {
                "cors_origins": ["https://app.example.com"],
                "admin_cors_origins": ["https://admin.internal"],
            }
        }
    )
    assert parsed.cors_origins == ("https://app.example.com",)
    assert parsed.admin_cors_origins == ("https://admin.internal",)

    try:
        parse_config_dict({"server": {"cors_origins": "https://not-a-list.com"}})
        raise AssertionError("Expected ConfigError")
    except ConfigError:
        pass

    async def _run() -> None:
        cfg = GatewayConfig(
            host="127.0.0.1",
            port=0,
            admin_token="cors-admin-token",
            require_auth=False,
            cors_origins=("https://app.example.com",),
            admin_cors_origins=("https://admin.internal",),
        )
        gw = AegisGateway(cfg, store=GovernanceStore(":memory:"))
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        try:
            ok_inf = await http_request(
                "GET", f"{base}/v1/models", headers={"Origin": "https://app.example.com"}
            )
            assert ok_inf.headers.get("access-control-allow-origin") == "https://app.example.com"
            assert ok_inf.headers.get("vary") == "Origin"

            bad_inf = await http_request(
                "GET", f"{base}/v1/models", headers={"Origin": "https://evil.attacker.com"}
            )
            assert "access-control-allow-origin" not in bad_inf.headers

            # Admin route enforces admin_cors_origins (app.example.com is rejected on /admin/*)
            bad_adm = await http_request(
                "OPTIONS", f"{base}/admin/overview", headers={"Origin": "https://app.example.com"}
            )
            assert bad_adm.status_code == 204
            assert "access-control-allow-origin" not in bad_adm.headers

            ok_adm = await http_request(
                "OPTIONS", f"{base}/admin/overview", headers={"Origin": "https://admin.internal"}
            )
            assert ok_adm.status_code == 204
            assert ok_adm.headers.get("access-control-allow-origin") == "https://admin.internal"
        finally:
            await gw.stop()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Issue #7: HTTP_PROXY / HTTPS_PROXY / NO_PROXY, shared SSLContext, gzip/deflate
# ---------------------------------------------------------------------------


def test_http_client_proxy_connect_no_proxy_and_compression() -> None:
    # Shared SSLContext
    ctx1 = _get_default_ssl_context()
    ctx2 = _get_default_ssl_context()
    assert ctx1 is ctx2

    # Proxy resolution + NO_PROXY
    env = {
        "HTTP_PROXY": "http://proxy.corp:8080",
        "HTTPS_PROXY": "http://user:pass@secure-proxy.corp:8443",
        "NO_PROXY": "localhost,127.0.0.1,.internal.corp,exact.host:9000",
    }
    assert resolve_proxy_url("http://api.openai.com/v1/models", env) == "http://proxy.corp:8080"
    assert (
        resolve_proxy_url("https://api.openai.com/v1/models", env)
        == "http://user:pass@secure-proxy.corp:8443"
    )
    assert resolve_proxy_url("https://svc.internal.corp/v1/models", env) is None
    assert resolve_proxy_url("http://127.0.0.1:8080/healthz", env) is None
    assert resolve_proxy_url("http://exact.host:9000/test", env) is None
    assert resolve_proxy_url("http://exact.host:9001/test", env) == "http://proxy.corp:8080"

    async def _run() -> None:
        # 1. Mock server returning gzip, zlib-deflate, and raw-deflate responses
        async def _compressed_server(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            try:
                req_line = (await reader.readline()).decode("latin-1")
                path = req_line.split(" ")[1]
                while True:
                    line = await reader.readline()
                    if line in (b"", b"\r\n", b"\n"):
                        break
                plain = json.dumps({"ok": True, "path": path}).encode("utf-8")
                if path == "/gzip":
                    payload = gzip.compress(plain)
                    enc = "gzip"
                elif path == "/deflate":
                    payload = zlib.compress(plain)
                    enc = "deflate"
                else:
                    co = zlib.compressobj(wbits=-zlib.MAX_WBITS)
                    payload = co.compress(plain) + co.flush()
                    enc = "deflate"
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    f"Content-Encoding: {enc}\r\nContent-Length: {len(payload)}\r\n"
                    f"Connection: close\r\n\r\n".encode()
                    + payload
                )
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        # 2. Mock HTTP proxy server capturing absolute-URI HTTP request & CONNECT tunnel request
        proxy_seen: list[str] = []

        async def _mock_proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                req_line = (await reader.readline()).decode("latin-1").strip()
                proxy_seen.append(req_line)
                auth_hdr = ""
                while True:
                    line = await reader.readline()
                    if line in (b"", b"\r\n", b"\n"):
                        break
                    if line.lower().startswith(b"proxy-authorization:"):
                        auth_hdr = line.decode("latin-1").strip()
                if req_line.startswith("CONNECT "):
                    writer.write(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                    await writer.drain()
                    return
                body = json.dumps({"proxied": req_line, "auth": auth_hdr}).encode()
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                    + body
                )
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        comp_srv = await asyncio.start_server(_compressed_server, "127.0.0.1", 0)
        comp_port = int(comp_srv.sockets[0].getsockname()[1])
        proxy_srv = await asyncio.start_server(_mock_proxy, "127.0.0.1", 0)
        proxy_port = int(proxy_srv.sockets[0].getsockname()[1])

        old_env = {k: os.environ.get(k) for k in ("HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY")}
        try:
            for k in ("HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY"):
                os.environ.pop(k, None)

            # Test gzip, zlib deflate, and raw deflate decompression
            for p in ("/gzip", "/deflate", "/raw-deflate"):
                r = await http_request("GET", f"http://127.0.0.1:{comp_port}{p}")
                assert r.status_code == 200
                assert json.loads(r.body) == {"ok": True, "path": p}

            # Test HTTP proxy forwarding with Basic auth
            os.environ["HTTP_PROXY"] = f"http://alice:s3cr3t@127.0.0.1:{proxy_port}"
            os.environ["HTTPS_PROXY"] = f"http://alice:s3cr3t@127.0.0.1:{proxy_port}"
            proxied = await http_request("GET", "http://example.test/v1/models")
            assert proxied.status_code == 200
            pdata = json.loads(proxied.body)
            assert pdata["proxied"] == "GET http://example.test/v1/models HTTP/1.1"
            assert "Basic " in pdata["auth"]

            # Test HTTPS CONNECT handshake path (mock proxy replies 407 -> UpstreamConnectionError)
            try:
                await http_request("GET", "https://example.test/v1/models")
                raise AssertionError("Expected CONNECT rejection error")
            except Exception as exc:
                assert "407" in str(exc)
            assert any(line.startswith("CONNECT example.test:443") for line in proxy_seen)
        finally:
            for k, v in old_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            comp_srv.close()
            await comp_srv.wait_closed()
            proxy_srv.close()
            await proxy_srv.wait_closed()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Issue #8: Function Calling (tools/tool_calls) + Multimodal image_url
# ---------------------------------------------------------------------------


def test_protocol_tools_and_multimodal_translation() -> None:
    oai_req = {
        "model": "gpt-4o",
        "messages": [
            {"role": "system", "content": "Use tools carefully."},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "What is in this image?"},
                    {
                        "type": "image_url",
                        "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
                    },
                    {
                        "type": "image_url",
                        "image_url": {"url": "https://cdn.example.com/photo.jpg"},
                    },
                ],
            },
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call_weather_1",
                        "type": "function",
                        "function": {
                            "name": "get_weather",
                            "arguments": '{"city":"Tokyo"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": "call_weather_1",
                "content": '{"temp_c": 22}',
            },
        ],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "get_weather",
                    "description": "Fetch current weather",
                    "parameters": {
                        "type": "object",
                        "properties": {"city": {"type": "string"}},
                        "required": ["city"],
                    },
                },
            }
        ],
        "tool_choice": {"type": "function", "function": {"name": "get_weather"}},
    }

    # OpenAI -> Anthropic
    anth = openai_to_anthropic_request(oai_req, resolved_model="claude-sonnet-4")
    assert anth["tools"][0]["name"] == "get_weather"
    assert anth["tools"][0]["input_schema"]["required"] == ["city"]
    assert anth["tool_choice"] == {"type": "tool", "name": "get_weather"}
    user_blocks = anth["messages"][0]["content"]
    assert user_blocks[1] == {
        "type": "image",
        "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="},
    }
    assert user_blocks[2] == {
        "type": "image",
        "source": {"type": "url", "url": "https://cdn.example.com/photo.jpg"},
    }
    assert anth["messages"][1]["content"][0]["type"] == "tool_use"
    assert anth["messages"][1]["content"][0]["input"] == {"city": "Tokyo"}
    assert anth["messages"][2]["content"][0]["type"] == "tool_result"
    assert anth["messages"][2]["content"][0]["tool_use_id"] == "call_weather_1"

    # Anthropic -> OpenAI (JSON + SSE)
    anth_resp = {
        "id": "msg_tool_1",
        "content": [
            {"type": "tool_use", "id": "toolu_99", "name": "get_weather", "input": {"city": "NYC"}}
        ],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 50, "output_tokens": 20},
    }
    oai_from_anth = anthropic_to_openai_response(anth_resp, requested_model="gpt-4o")
    assert oai_from_anth["choices"][0]["finish_reason"] == "tool_calls"
    tc = oai_from_anth["choices"][0]["message"]["tool_calls"][0]
    assert tc["id"] == "toolu_99"
    assert tc["function"]["name"] == "get_weather"
    assert json.loads(tc["function"]["arguments"]) == {"city": "NYC"}

    sse_start, _ = translate_anthropic_sse_event(
        '{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"get_weather"}}',
        "cid-t",
        "gpt-4o",
    )
    sse_arg, _ = translate_anthropic_sse_event(
        '{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\\"city\\":\\"NYC\\"}"}}',
        "cid-t",
        "gpt-4o",
    )
    sse_end, _ = translate_anthropic_sse_event(
        '{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":9}}',
        "cid-t",
        "gpt-4o",
    )
    assert sse_start is not None and b"get_weather" in sse_start
    assert sse_arg is not None and b"NYC" in sse_arg
    assert sse_end is not None and b'"finish_reason": "tool_calls"' in sse_end

    # OpenAI -> Gemini
    gem = openai_to_gemini_request(oai_req)
    assert gem["tools"][0]["functionDeclarations"][0]["name"] == "get_weather"
    assert gem["toolConfig"]["functionCallingConfig"] == {
        "mode": "ANY",
        "allowedFunctionNames": ["get_weather"],
    }
    gem_user_parts = gem["contents"][0]["parts"]
    assert gem_user_parts[1] == {"inlineData": {"mimeType": "image/png", "data": "iVBORw0KGgo="}}
    assert gem_user_parts[2]["fileData"]["fileUri"] == "https://cdn.example.com/photo.jpg"
    assert gem["contents"][1]["parts"][0]["functionCall"] == {
        "name": "get_weather",
        "args": {"city": "Tokyo"},
    }
    assert gem["contents"][2]["parts"][0]["functionResponse"] == {
        "name": "get_weather",
        "response": {"temp_c": 22},
    }

    # Gemini -> OpenAI (JSON + SSE)
    gem_resp = {
        "candidates": [
            {
                "content": {
                    "role": "model",
                    "parts": [{"functionCall": {"name": "get_weather", "args": {"city": "Paris"}}}],
                },
                "finishReason": "STOP",
            }
        ],
        "usageMetadata": {
            "promptTokenCount": 30,
            "candidatesTokenCount": 12,
            "totalTokenCount": 42,
        },
    }
    oai_from_gem = gemini_to_openai_response(gem_resp, requested_model="gpt-4o")
    assert oai_from_gem["choices"][0]["finish_reason"] == "tool_calls"
    gtc = oai_from_gem["choices"][0]["message"]["tool_calls"][0]
    assert gtc["function"]["name"] == "get_weather"
    assert json.loads(gtc["function"]["arguments"]) == {"city": "Paris"}

    gem_sse, _, gem_done = translate_gemini_sse_event(json.dumps(gem_resp), "cid-g", "gpt-4o")
    assert gem_done is True
    assert gem_sse is not None and b"get_weather" in gem_sse and b"tool_calls" in gem_sse


# ---------------------------------------------------------------------------
# Issue #9: Async SQLite WAL write batching & last_used_at debounce
# ---------------------------------------------------------------------------


def test_async_sqlite_batched_writes_and_debounce(tmp_path: Path) -> None:
    db_file = tmp_path / "async_gov.db"

    async def _run() -> None:
        store = GovernanceStore(db_file, last_used_debounce_seconds=60.0)
        try:
            tenant = store.create_tenant("async-t", daily_budget_usd=10.0)
            vk, secret = store.create_virtual_key(tenant.id, "k-async")

            # First auth schedules last_used_at update
            t0 = 1_700_000_000.0
            auth1 = await store.authenticate_key_async(secret, now=t0)
            assert auth1 is not None
            await store.drain_async()
            keys1 = store.list_virtual_keys(tenant.id)
            assert keys1[0].last_used_at == t0

            # Second auth within 60s debounce window does NOT rewrite last_used_at
            auth2 = await store.authenticate_key_async(secret, now=t0 + 15.0)
            assert auth2 is not None
            await store.drain_async()
            keys2 = store.list_virtual_keys(tenant.id)
            assert keys2[0].last_used_at == t0

            # Third auth after 60s window updates last_used_at
            auth3 = await store.authenticate_key_async(secret, now=t0 + 65.0)
            assert auth3 is not None
            await store.drain_async()
            keys3 = store.list_virtual_keys(tenant.id)
            assert keys3[0].last_used_at == t0 + 65.0

            # Batched enqueue_settle_budget + enqueue_audit immediately reflected in spend
            ok, _, res_id, _, _ = await store.reserve_budget_async(tenant, estimated_cost_usd=0.20)
            assert ok and res_id is not None
            rec = UsageRecord(
                id="usg_async_1",
                timestamp=t0 + 70.0,
                trace_id="tr_async",
                tenant_id=tenant.id,
                key_id=vk.id,
                upstream="mock",
                model="gpt-4o",
                prompt_tokens=10,
                completion_tokens=20,
                total_tokens=30,
                cost_usd=0.42,
                latency_ms=12.0,
                status_code=200,
            )
            store.enqueue_settle_budget(res_id, rec)
            store.enqueue_audit("tr_async", tenant.id, "guardrail_triggered", "medium", {"a": 1})

            # Immediately visible to spend calculation before explicit drain
            daily_now, _ = store.get_tenant_spend(tenant.id, now=t0 + 70.0)
            assert abs(daily_now - 0.42) < 1e-6

            await store.drain_async()
        finally:
            store.close()

        # Reopen from disk to prove graceful drain persisted everything to SQLite WAL
        reopened = GovernanceStore(db_file)
        try:
            usage = reopened.list_usage()
            audits = reopened.list_audit_events()
            assert len(usage) == 1 and usage[0].id == "usg_async_1"
            assert len(audits) == 1 and audits[0].event_type == "guardrail_triggered"
        finally:
            reopened.close()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Issue #2: Auto-discover Ollama / vLLM models
# ---------------------------------------------------------------------------


def test_ollama_and_vllm_model_auto_discovery() -> None:
    cfg_parsed = parse_config_dict(
        {
            "upstreams": [
                {
                    "name": "local-ollama",
                    "provider": "openai",
                    "base_url": "http://localhost:11434/v1",
                    "discover_models": True,
                    "discover_interval_seconds": 30.0,
                }
            ]
        }
    )
    assert cfg_parsed.upstreams[0].discover_models is True
    assert cfg_parsed.upstreams[0].models == ()

    async def _start_vllm() -> tuple[asyncio.AbstractServer, int]:
        async def _handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                req_line = (await reader.readline()).decode("latin-1")
                method, path = req_line.split(" ")[0], req_line.split(" ")[1]
                cl = 0
                while True:
                    line = await reader.readline()
                    if line in (b"", b"\r\n", b"\n"):
                        break
                    if line.lower().startswith(b"content-length:"):
                        cl = int(line.split(b":", 1)[1].strip())
                raw = await reader.readexactly(cl) if cl > 0 else b"{}"
                if method == "GET" and path == "/v1/models":
                    resp = json.dumps(
                        {"object": "list", "data": [{"id": "Qwen/Qwen2.5-7B-Instruct"}]}
                    ).encode()
                else:
                    body = json.loads(raw.decode())
                    resp = json.dumps(
                        {
                            "id": "chatcmpl-vllm",
                            "object": "chat.completion",
                            "created": 1,
                            "model": body.get("model"),
                            "choices": [
                                {
                                    "index": 0,
                                    "message": {"role": "assistant", "content": "from-vllm"},
                                    "finish_reason": "stop",
                                }
                            ],
                            "usage": {
                                "prompt_tokens": 5,
                                "completion_tokens": 2,
                                "total_tokens": 7,
                            },
                        }
                    ).encode()
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(resp)}\r\nConnection: close\r\n\r\n".encode()
                    + resp
                )
                await writer.drain()
            finally:
                with contextlib.suppress(OSError):
                    writer.close()
                    await writer.wait_closed()

        srv = await asyncio.start_server(_handler, "127.0.0.1", 0)
        return srv, int(srv.sockets[0].getsockname()[1])

    async def _start_ollama() -> tuple[asyncio.AbstractServer, int]:
        async def _handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                req_line = (await reader.readline()).decode("latin-1")
                method, path = req_line.split(" ")[0], req_line.split(" ")[1]
                cl = 0
                while True:
                    line = await reader.readline()
                    if line in (b"", b"\r\n", b"\n"):
                        break
                    if line.lower().startswith(b"content-length:"):
                        cl = int(line.split(b":", 1)[1].strip())
                raw = await reader.readexactly(cl) if cl > 0 else b"{}"
                if method == "GET" and path == "/v1/models":
                    # Simulate older Ollama without /v1/models to exercise /api/tags fallback
                    writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                    await writer.drain()
                    return
                if method == "GET" and path == "/api/tags":
                    resp = json.dumps({"models": [{"name": "llama3.2:latest"}]}).encode()
                else:
                    assert path == "/v1/chat/completions"
                    body = json.loads(raw.decode())
                    resp = json.dumps(
                        {
                            "id": "chatcmpl-ollama",
                            "object": "chat.completion",
                            "created": 1,
                            "model": body.get("model"),
                            "choices": [
                                {
                                    "index": 0,
                                    "message": {"role": "assistant", "content": "from-ollama"},
                                    "finish_reason": "stop",
                                }
                            ],
                            "usage": {
                                "prompt_tokens": 5,
                                "completion_tokens": 2,
                                "total_tokens": 7,
                            },
                        }
                    ).encode()
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(resp)}\r\nConnection: close\r\n\r\n".encode()
                    + resp
                )
                await writer.drain()
            finally:
                with contextlib.suppress(OSError):
                    writer.close()
                    await writer.wait_closed()

        srv = await asyncio.start_server(_handler, "127.0.0.1", 0)
        return srv, int(srv.sockets[0].getsockname()[1])

    async def _run() -> None:
        vllm_srv, vllm_port = await _start_vllm()
        ollama_srv, ollama_port = await _start_ollama()
        cfg = GatewayConfig(
            host="127.0.0.1",
            port=0,
            require_auth=False,
            upstreams=[
                UpstreamConfig(
                    name="local-vllm",
                    provider=ProviderType.OPENAI,
                    base_url=f"http://127.0.0.1:{vllm_port}",
                    models=(),
                    discover_models=True,
                    discover_interval_seconds=10.0,
                ),
                UpstreamConfig(
                    name="local-ollama",
                    provider=ProviderType.OPENAI,
                    base_url=f"http://127.0.0.1:{ollama_port}/v1",
                    models=(),
                    discover_models=True,
                    discover_interval_seconds=10.0,
                ),
            ],
        )
        gw = AegisGateway(cfg, store=GovernanceStore(":memory:"))
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        try:
            models_resp = await http_request("GET", f"{base}/v1/models")
            assert models_resp.status_code == 200
            model_ids = {m["id"] for m in json.loads(models_resp.body)["data"]}
            assert "Qwen/Qwen2.5-7B-Instruct" in model_ids
            assert "llama3.2:latest" in model_ids

            r_vllm = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {
                        "model": "Qwen/Qwen2.5-7B-Instruct",
                        "messages": [{"role": "user", "content": "hi"}],
                    }
                ).encode(),
            )
            assert r_vllm.status_code == 200
            assert r_vllm.headers["x-aegis-upstream"] == "local-vllm"
            assert json.loads(r_vllm.body)["choices"][0]["message"]["content"] == "from-vllm"

            r_ollama = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers={"Content-Type": "application/json"},
                body=json.dumps(
                    {
                        "model": "llama3.2:latest",
                        "messages": [{"role": "user", "content": "hi"}],
                    }
                ).encode(),
            )
            assert r_ollama.status_code == 200
            assert r_ollama.headers["x-aegis-upstream"] == "local-ollama"
            assert json.loads(r_ollama.body)["choices"][0]["message"]["content"] == "from-ollama"
        finally:
            await gw.stop()
            vllm_srv.close()
            await vllm_srv.wait_closed()
            ollama_srv.close()
            await ollama_srv.wait_closed()

    asyncio.run(_run())
