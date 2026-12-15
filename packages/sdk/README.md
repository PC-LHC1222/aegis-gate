# @aegis-gate/sdk

Zero-dependency TypeScript/ESM client SDK for **[aegis-gate](https://github.com/PC-LHC1222/aegis-gate)** — Enterprise AI/LLM API Gateway & Governance Control Plane.

## Features

- **Zero Runtime Dependencies**: Uses native Web `fetch`, `ReadableStream`, and `TextDecoder` (Node.js 18+, Deno, Bun, Cloudflare Workers, and browsers).
- **Unified Inference API**: `chatCompletions`, `streamChatCompletions` (chunk-safe SSE `AsyncGenerator`), `responses` (`/v1/responses`), `embeddings`, and `listModels` across OpenAI, Anthropic, and Google Gemini upstreams.
- **Gateway Telemetry Metadata**: Exposes `meta.traceId`, `meta.upstream`, `meta.cache` (`HIT | SEMANTIC_HIT | MISS | BYPASS`), `meta.cacheScore`, `meta.hedged`, `meta.guardrails`, and `meta.rateLimit`.
- **Typed Error Hierarchy**: `AegisAuthError` (`401`/`403`), `AegisBudgetExceededError` (`402`), `AegisGuardrailError` (`400`/`422`), `AegisRateLimitError` (`429` + `retryAfterSeconds`), and `AegisUpstreamError` (`502`/`503`/`504`).
- **Full Admin Control Plane**: Manage tenants, virtual keys, circuit breakers (`tripUpstream` / `resetUpstream`), hot-reload (`reloadConfig`), webhook alerts (`listAlerts`), usage ledger, audit trail, and cache.

## Installation

```bash
npm install @aegis-gate/sdk
```

## Quick Start

```ts
import { AegisClient } from "@aegis-gate/sdk";

const client = new AegisClient({
  baseUrl: "http://127.0.0.1:8080",
  apiKey: process.env.AEGIS_VIRTUAL_KEY!,
});

// Unified Responses API (works across OpenAI, Anthropic, and Gemini upstreams)
const { data, meta } = await client.responses({
  model: "gpt-4o",
  instructions: "Be concise.",
  input: "Explain tail-latency request hedging in 2 sentences.",
});
console.log(meta.upstream, meta.cache, meta.hedged, data.output_text);

// Streaming Chat Completions (SSE)
for await (const chunk of client.streamChatCompletions({
  model: "gpt-4o",
  messages: [{ role: "user", content: "Write a 3-line poem about uptime." }],
})) {
  process.stdout.write(chunk.choices[0]?.delta.content ?? "");
}
```

## License

MIT — see [LICENSE](https://github.com/PC-LHC1222/aegis-gate/blob/main/LICENSE).
