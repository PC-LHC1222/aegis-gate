"""Cross-language E2E integration test: Node.js @aegis-gate/sdk against live Python AegisGateway."""

from __future__ import annotations

import asyncio
import json
import shutil
from pathlib import Path

import pytest

from aegis_gate.models import GatewayConfig, ProviderType, UpstreamConfig
from aegis_gate.server import AegisGateway
from aegis_gate.storage import GovernanceStore
from tests.test_gateway_e2e import MockUpstream

REPO_ROOT = Path(__file__).resolve().parents[1]
SDK_ENTRY = REPO_ROOT / "packages" / "sdk" / "dist" / "index.js"


@pytest.mark.skipif(
    shutil.which("node") is None or not SDK_ENTRY.is_file(),
    reason="Node.js or compiled @aegis-gate/sdk dist/index.js not available",
)
def test_typescript_sdk_against_live_python_gateway() -> None:
    async def _run() -> None:
        upstream = MockUpstream(provider="openai")
        await upstream.start()

        gw = AegisGateway(
            GatewayConfig(
                host="127.0.0.1",
                port=0,
                admin_token="cross-lang-admin",
                upstreams=[
                    UpstreamConfig(
                        name="up1",
                        provider=ProviderType.OPENAI,
                        base_url=f"http://127.0.0.1:{upstream.port}",
                        models=("gpt-4o",),
                    )
                ],
            ),
            store=GovernanceStore(":memory:"),
        )
        await gw.start()
        base = f"http://127.0.0.1:{gw.bound_port}"
        sdk_url = SDK_ENTRY.as_uri()

        script = f"""
import {{ AegisClient }} from {json.dumps(sdk_url)};

const admin = new AegisClient({{ baseUrl: {json.dumps(base)}, adminToken: "cross-lang-admin" }});
const health = await admin.health();
if (health.status !== "ok") throw new Error("Health check failed");

const uiResp = await fetch({json.dumps(base + "/ui")});
if (uiResp.status !== 200) throw new Error("Console /ui returned " + uiResp.status);

const tenant = await admin.admin.createTenant({{ name: "ts-e2e", rpm_limit: 100 }});
const {{ secret }} = await admin.admin.createKey({{ tenant_id: tenant.id, name: "ts-key" }});

const client = new AegisClient({{ baseUrl: {json.dumps(base)}, apiKey: secret }});
const {{ data, meta }} = await client.chatCompletions({{
  model: "gpt-4o",
  messages: [{{ role: "user", content: "Hello from TypeScript SDK" }}],
}});
if (meta.upstream !== "up1") throw new Error("Unexpected upstream: " + meta.upstream);
if (!data.choices[0]?.message?.content?.includes("Hello from TypeScript SDK")) {{
  throw new Error("Unexpected reply content");
}}

let streamed = "";
for await (const chunk of client.streamChatCompletions({{
  model: "gpt-4o",
  messages: [{{ role: "user", content: "Stream check" }}],
}})) {{
  streamed += chunk.choices[0]?.delta?.content ?? "";
}}
if (streamed !== "Streamed OK!") throw new Error("Unexpected stream: " + streamed);

const overview = await admin.admin.overview();
const respApi = await client.responses({{
  model: "gpt-4o",
  input: "Responses API from TS SDK",
}});
if (respApi.data.object !== "response" || !respApi.data.output_text.includes("Responses API from TS SDK")) {{
  throw new Error("Responses API mismatch");
}}
const openapi = await client.openApiSpec();
if (openapi.openapi !== "3.1.0") throw new Error("OpenAPI version mismatch");
console.log(JSON.stringify({{ ui: uiResp.status, upstream: meta.upstream, streamed, total: overview.metrics.total_requests, openapi: openapi.openapi }}));
"""
        try:
            proc = await asyncio.create_subprocess_exec(
                "node",
                "--input-type=module",
                "-e",
                script,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out_bytes, err_bytes = await proc.communicate()
            assert proc.returncode == 0, err_bytes.decode("utf-8", errors="replace")
            result = json.loads(out_bytes.decode("utf-8"))
            assert result["ui"] == 200
            assert result["upstream"] == "up1"
            assert result["streamed"] == "Streamed OK!"
            assert result["total"] == 2
        finally:
            await gw.stop()
            await upstream.stop()

    asyncio.run(_run())
