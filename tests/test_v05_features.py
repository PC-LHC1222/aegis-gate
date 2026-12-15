"""Tests for v0.5.0 features: Gemini protocol, traffic shadowing, webhook alerts, and hot-reload."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from aegis_gate.alerts import sign_webhook_payload
from aegis_gate.config import load_config
from aegis_gate.http_client import http_request
from aegis_gate.protocol import (
    gemini_to_openai_response,
    openai_to_gemini_request,
    translate_gemini_sse_event,
)
from aegis_gate.server import AegisGateway
from tests.test_gateway_e2e import MockUpstream


def test_gemini_protocol_translation_unit() -> None:
    oai = {
        "model": "gemini-2.5-flash",
        "messages": [
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "Ping"},
            {"role": "assistant", "content": "Pong"},
        ],
        "temperature": 0.3,
        "max_tokens": 128,
    }
    gem_req = openai_to_gemini_request(oai)
    assert gem_req["systemInstruction"]["parts"][0]["text"] == "Be brief."
    assert gem_req["contents"][0]["role"] == "user"
    assert gem_req["contents"][1]["role"] == "model"
    assert gem_req["generationConfig"]["maxOutputTokens"] == 128

    gem_resp = {
        "candidates": [
            {"content": {"parts": [{"text": "Hello from Gemini"}]}, "finishReason": "STOP"}
        ],
        "usageMetadata": {"promptTokenCount": 12, "candidatesTokenCount": 5, "totalTokenCount": 17},
    }
    oai_resp = gemini_to_openai_response(gem_resp, "gemini-2.5-flash")
    assert oai_resp["choices"][0]["message"]["content"] == "Hello from Gemini"
    assert oai_resp["usage"]["total_tokens"] == 17

    chunk_bytes, usage, done = translate_gemini_sse_event(
        json.dumps(gem_resp), "cid-gem", "gemini-2.5-flash"
    )
    assert done is True
    assert usage["prompt_tokens"] == 12 and usage["completion_tokens"] == 5
    assert (
        chunk_bytes is not None and b"Hello from Gemini" in chunk_bytes and b"[DONE]" in chunk_bytes
    )


def test_v05_gemini_shadowing_webhooks_and_hot_reload(tmp_path: Path) -> None:
    async def _run() -> None:
        # 1. Mock Gemini HTTP/SSE server
        gem_requests: list[tuple[str, dict[str, Any]]] = []

        async def _gemini_handler(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            try:
                req_line = (await reader.readline()).decode("latin-1").strip()
                target_path = req_line.split(" ")[1] if " " in req_line else "/"
                cl = 0
                while True:
                    line = await reader.readline()
                    if line in (b"", b"\r\n", b"\n"):
                        break
                    if line.lower().startswith(b"content-length:"):
                        cl = int(line.split(b":", 1)[1].strip())
                raw = await reader.readexactly(cl) if cl > 0 else b"{}"
                gem_requests.append((target_path, json.loads(raw.decode("utf-8"))))

                if "streamGenerateContent" in target_path:
                    writer.write(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                        b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
                    )
                    ev1 = b'data: {"candidates":[{"content":{"parts":[{"text":"Gem "}]}}]}\n\n'
                    ev2 = (
                        b'data: {"candidates":[{"content":{"parts":[{"text":"Stream"}]},'
                        b'"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":8,"candidatesTokenCount":3}}\n\n'
                    )
                    for ev in (ev1, ev2):
                        writer.write(f"{len(ev):x}\r\n".encode() + ev + b"\r\n")
                    writer.write(b"0\r\n\r\n")
                    await writer.drain()
                else:
                    body = json.dumps(
                        {
                            "candidates": [
                                {
                                    "content": {"parts": [{"text": "Gemini reply"}]},
                                    "finishReason": "STOP",
                                }
                            ],
                            "usageMetadata": {
                                "promptTokenCount": 10,
                                "candidatesTokenCount": 4,
                                "totalTokenCount": 14,
                            },
                        }
                    ).encode()
                    writer.write(
                        f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                        f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                        + body
                    )
                    await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        gem_srv = await asyncio.start_server(_gemini_handler, "127.0.0.1", 0)
        gem_port = int(gem_srv.sockets[0].getsockname()[1])

        # 2. Mock Webhook receiver capturing HMAC signatures
        webhooks_received: list[tuple[dict[str, str], bytes]] = []

        async def _webhook_handler(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            try:
                await reader.readline()
                hdrs: dict[str, str] = {}
                cl = 0
                while True:
                    line = await reader.readline()
                    if line in (b"", b"\r\n", b"\n"):
                        break
                    dec = line.decode("latin-1").strip()
                    if ":" in dec:
                        k, v = dec.split(":", 1)
                        hdrs[k.strip().lower()] = v.strip()
                        if k.strip().lower() == "content-length":
                            cl = int(v.strip())
                raw = await reader.readexactly(cl) if cl > 0 else b""
                webhooks_received.append((hdrs, raw))
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        wh_srv = await asyncio.start_server(_webhook_handler, "127.0.0.1", 0)
        wh_port = int(wh_srv.sockets[0].getsockname()[1])

        # 3. Primary OpenAI upstream + Shadow Gemini upstream
        primary = MockUpstream(provider="openai")
        await primary.start()

        cfg_file = tmp_path / "aegis.toml"
        cfg_file.write_text(
            f"""
[server]
host = "127.0.0.1"
port = 0
db_path = "{(tmp_path / "v05.db").as_posix()}"
admin_token = "adm-v05"
require_auth = true

[routing]
strategy = "priority"

[cache]
enabled = false

[guardrails]
enabled = true
default_action = "block"
detect_emails = true

[shadow]
enabled = true
target_upstream = "gemini-canary"
sample_rate = 1.0

[alerts]
enabled = true
url = "http://127.0.0.1:{wh_port}/hook"
secret = "wh-hmac-secret"
events = ["guardrail_blocked", "circuit_opened"]
cooldown_seconds = 60.0

[[upstreams]]
name = "openai-primary"
provider = "openai"
base_url = "http://127.0.0.1:{primary.port}"
models = ["gpt-4o"]
priority = 1

[[upstreams]]
name = "gemini-canary"
provider = "gemini"
base_url = "http://127.0.0.1:{gem_port}"
api_key = "fake-gem-key"
models = ["gemini-2.5-flash", "gpt-4o"]
priority = 2
[upstreams.model_map]
"gpt-4o" = "gemini-2.5-flash"
""",
            encoding="utf-8",
        )

        cfg = load_config(cfg_file)
        gw = AegisGateway(cfg)
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        adm_hdr = {"Authorization": "Bearer adm-v05", "Content-Type": "application/json"}

        try:
            t = gw.store.create_tenant("v05-tenant", rpm_limit=100)
            _, secret = gw.store.create_virtual_key(t.id, "k1")
            inf_hdr = {"Authorization": f"Bearer {secret}", "Content-Type": "application/json"}

            # Direct Gemini non-streaming & streaming calls
            g_sync = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers=inf_hdr,
                body=json.dumps(
                    {
                        "model": "gemini-2.5-flash",
                        "messages": [{"role": "user", "content": "Hi Gemini"}],
                    }
                ).encode(),
            )
            assert g_sync.status_code == 200
            assert g_sync.headers["x-aegis-upstream"] == "gemini-canary"
            assert json.loads(g_sync.body)["choices"][0]["message"]["content"] == "Gemini reply"

            g_stream = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers=inf_hdr,
                body=json.dumps(
                    {
                        "model": "gemini-2.5-flash",
                        "stream": True,
                        "messages": [{"role": "user", "content": "Stream Gemini"}],
                    }
                ).encode(),
            )
            assert g_stream.status_code == 200
            assert (
                b"Gem " in g_stream.body
                and b"Stream" in g_stream.body
                and b"[DONE]" in g_stream.body
            )

            # Shadow traffic mirroring: call gpt-4o -> served by openai-primary, mirrored to gemini-canary
            before_gem = len(gem_requests)
            s_resp = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers=inf_hdr,
                body=json.dumps(
                    {"model": "gpt-4o", "messages": [{"role": "user", "content": "Shadow me"}]}
                ).encode(),
            )
            assert s_resp.status_code == 200
            assert s_resp.headers["x-aegis-upstream"] == "openai-primary"
            await gw.router.flush_shadow_tasks()
            assert len(gem_requests) == before_gem + 1
            prom = (await http_request("GET", f"{base}/metrics")).body.decode()
            assert 'aegis_shadow_requests_total{status="ok",upstream="gemini-canary"} 1' in prom

            # Guardrail block triggers HMAC-signed webhook alert (and cooldown deduplicates repeat)
            for _ in range(2):
                blk = await http_request(
                    "POST",
                    f"{base}/v1/chat/completions",
                    headers=inf_hdr,
                    body=json.dumps(
                        {
                            "model": "gpt-4o",
                            "messages": [{"role": "user", "content": "Email leak@acme.com"}],
                        }
                    ).encode(),
                )
                assert blk.status_code == 400
            await gw.alerts.flush()
            assert len(webhooks_received) == 1  # Cooldown deduplicated 2nd identical alert
            wh_hdrs, wh_body = webhooks_received[0]
            assert wh_hdrs["x-aegis-event"] == "guardrail_blocked"
            assert wh_hdrs["x-aegis-signature-256"] == sign_webhook_payload(
                "wh-hmac-secret", wh_body
            )

            alerts_api = json.loads(
                (await http_request("GET", f"{base}/admin/alerts", headers=adm_hdr)).body
            )
            assert len(alerts_api["alerts"]) == 1 and alerts_api["alerts"][0]["delivered"] is True

            # Hot-reload config from disk: change strategy to latency & disable guardrails
            updated_toml = (
                cfg_file.read_text(encoding="utf-8")
                .replace('strategy = "priority"', 'strategy = "latency"')
                .replace('default_action = "block"', 'default_action = "redact"')
            )
            cfg_file.write_text(updated_toml, encoding="utf-8")

            reloaded = await http_request("POST", f"{base}/admin/config/reload", headers=adm_hdr)
            assert reloaded.status_code == 200
            assert json.loads(reloaded.body)["routing_strategy"] == "latency"

            # Now email is redacted instead of blocked, while same virtual key still works!
            # Under latency-based routing, either openai-primary or gemini-canary may win.
            after_reload = await http_request(
                "POST",
                f"{base}/v1/chat/completions",
                headers=inf_hdr,
                body=json.dumps(
                    {
                        "model": "gpt-4o",
                        "messages": [{"role": "user", "content": "Email leak@acme.com"}],
                    }
                ).encode(),
            )
            assert after_reload.status_code == 200
            assert "email" in after_reload.headers.get("x-aegis-guardrails", "")
            chosen_upstream = after_reload.headers["x-aegis-upstream"]
            if chosen_upstream == "openai-primary":
                assert "[REDACTED:EMAIL]" in primary.received_bodies[-1]["messages"][0]["content"]
            else:
                assert chosen_upstream == "gemini-canary"
                assert "[REDACTED:EMAIL]" in gem_requests[-1][1]["contents"][0]["parts"][0]["text"]
        finally:
            await gw.stop()
            await primary.stop()
            gem_srv.close()
            await gem_srv.wait_closed()
            wh_srv.close()
            await wh_srv.wait_closed()

    asyncio.run(_run())
