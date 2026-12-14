"""Reproducible async throughput & latency benchmark for aegis-gate."""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
from typing import Any

from aegis_gate.http_client import http_request
from aegis_gate.models import (
    CacheConfig,
    GatewayConfig,
    GuardrailConfig,
    ProviderType,
    UpstreamConfig,
)
from aegis_gate.server import AegisGateway
from aegis_gate.storage import GovernanceStore


async def _start_mock_upstream() -> tuple[asyncio.AbstractServer, int]:
    body = json.dumps(
        {
            "id": "chatcmpl-bench",
            "object": "chat.completion",
            "created": 1700000000,
            "model": "gpt-4o-mini",
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "ok"},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 12, "completion_tokens": 2, "total_tokens": 14},
        }
    ).encode("utf-8")
    raw_resp = (
        f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n"
        "Connection: close\r\n\r\n"
    ).encode() + body

    async def _handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            # Consume request headers + body
            headers_done = False
            content_len = 0
            while not headers_done:
                line = await reader.readline()
                if line in (b"", b"\r\n", b"\n"):
                    headers_done = True
                elif line.lower().startswith(b"content-length:"):
                    content_len = int(line.split(b":", 1)[1].strip())
            if content_len > 0:
                await reader.readexactly(content_len)
            writer.write(raw_resp)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(_handler, "127.0.0.1", 0)
    port = int(server.sockets[0].getsockname()[1])
    return server, port


async def run_benchmark(total_requests: int = 200, concurrency: int = 16) -> dict[str, Any]:
    upstream_server, up_port = await _start_mock_upstream()
    store = GovernanceStore(":memory:")
    tenant = store.create_tenant(
        "bench", rpm_limit=100_000, tpm_limit=10_000_000, daily_budget_usd=1000.0
    )
    _, secret = store.create_virtual_key(tenant.id, "bench-key")

    cfg = GatewayConfig(
        host="127.0.0.1",
        port=0,
        require_auth=True,
        cache=CacheConfig(enabled=True, ttl_seconds=60.0),
        guardrails=GuardrailConfig(enabled=True),
        upstreams=[
            UpstreamConfig(
                name="mock-openai",
                provider=ProviderType.OPENAI,
                base_url=f"http://127.0.0.1:{up_port}",
                models=("gpt-4o-mini",),
            )
        ],
    )
    gw = AegisGateway(cfg, store=store)
    await gw.start()

    async def _run_phase(unique_prompts: bool) -> dict[str, float]:
        latencies: list[float] = []
        sem = asyncio.Semaphore(concurrency)
        headers = {
            "Authorization": f"Bearer {secret}",
            "Content-Type": "application/json",
        }
        url = f"http://127.0.0.1:{gw.bound_port}/v1/chat/completions"

        async def _one(i: int) -> None:
            payload = json.dumps(
                {
                    "model": "gpt-4o-mini",
                    "messages": [
                        {
                            "role": "user",
                            "content": f"Benchmark prompt #{i}"
                            if unique_prompts
                            else "Cached prompt",
                        }
                    ],
                }
            ).encode("utf-8")
            async with sem:
                t0 = time.perf_counter()
                resp = await http_request("POST", url, headers=headers, body=payload, timeout=10.0)
                if resp.status_code != 200:
                    raise RuntimeError(f"Unexpected status {resp.status_code}")
                latencies.append((time.perf_counter() - t0) * 1000.0)

        t_start = time.perf_counter()
        await asyncio.gather(*(_one(i) for i in range(total_requests)))
        elapsed = time.perf_counter() - t_start
        latencies.sort()
        return {
            "requests": float(total_requests),
            "rps": round(total_requests / elapsed, 1),
            "p50_ms": round(statistics.median(latencies), 2),
            "p95_ms": round(latencies[int(0.95 * (len(latencies) - 1))], 2),
            "p99_ms": round(latencies[int(0.99 * (len(latencies) - 1))], 2),
        }

    try:
        proxy_stats = await _run_phase(unique_prompts=True)
        cache_stats = await _run_phase(unique_prompts=False)
        return {"proxy_miss": proxy_stats, "cache_hit": cache_stats}
    finally:
        await gw.stop()
        upstream_server.close()
        await upstream_server.wait_closed()


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark aegis-gate proxy vs cache latency")
    parser.add_argument("-n", "--requests", type=int, default=200)
    parser.add_argument("-c", "--concurrency", type=int, default=16)
    args = parser.parse_args()
    results = asyncio.run(run_benchmark(total_requests=args.requests, concurrency=args.concurrency))
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
