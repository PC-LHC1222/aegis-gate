# aegis-gate

**企业级 AI / LLM API 网关与治理控制平面 —— Python 3.11+ 异步高性能数据面 + TypeScript SDK 与实时可视化管理台。**

[English](README.md) | [简体中文](README.zh-CN.md)

[![CI](https://github.com/PC-LHC1222/aegis-gate/actions/workflows/ci.yml/badge.svg)](https://github.com/PC-LHC1222/aegis-gate/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](#快速上手)
[![TypeScript SDK](https://img.shields.io/badge/TypeScript-SDK%20%26%20Console-3178C6.svg)](#typescript-sdk)
[![Zero Runtime Deps](https://img.shields.io/badge/runtime%20dependencies-0-brightgreen.svg)](#核心架构)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

---

## 核心能力

- **异步高性能数据面（Python `asyncio`，零第三方运行时依赖）**：原生 HTTP/1.1 + HTTPS 反向代理与真实分块 SSE 流式透传。
- **三厂商统一协议与 `/v1/responses` API**：同时支持 **OpenAI `/v1/chat/completions`、`/v1/responses`、Anthropic `/v1/messages` 与 Google Gemini `generateContent`/`streamGenerateContent`**（非流式与实时 SSE 均自动转换）。
- **生产级容错、尾延迟对冲与流量镜像**：支持 Priority / Weighted / **EWMA 延迟感知** 路由、**尾延迟请求对冲（Hedging）**、非阻塞**金丝雀流量镜像（Shadowing）**、滑动窗口三态熔断器（`CLOSED → OPEN → HALF_OPEN`）、指数退避重试与多级 Fallback。
- **多租户治理、热更新与 Webhook 告警**：SQLite WAL 成本账本、加盐 SHA-256 虚拟密钥（`ag_...`）、**Token Bucket RPM + 滑动窗口 TPM** 双限流器、日/月美元预算封顶（`HTTP 402`）、**HMAC-SHA256 签名 Webhook 告警**与**配置零中断热重载（`POST /admin/config/reload`）**。
- **PII 脱敏与安全护栏流水线**：内置 **Luhn 算法校验的银行卡号**、SSN、邮箱、主流 API Key 及自定义正则策略，支持 `audit` / `redact` / `block` 模式并落库安全审计日志。
- **精确 + 语义相似度响应缓存**：零依赖词袋/字符三元组余弦相似度缓存，近似提示词直接返回 `X-Aegis-Cache: SEMANTIC_HIT` 与相似度分值。
- **企业级可观测性与 OpenAPI 3.1**：原生 Prometheus `/metrics`、`/openapi.json`、`aegis-gate doctor` 生产体检命令、W3C `traceparent` 链路透传、`/healthz`、`/readyz` 与 Grafana 仪表盘 JSON。
- **TypeScript SDK 与实时 Web 控制台**：零运行时依赖的严格类型 `@aegis-gate/sdk@1.0.0`（含 Web Streams SSE 解析）与内置深色运维控制平面（`/ui`）。

## 快速上手

### 10 秒免密钥体验（无需任何外部 API Key）

```bash
git clone https://github.com/PC-LHC1222/aegis-gate.git
cd aegis-gate
pip install -e .
python examples/live_demo.py
# 浏览器打开 http://127.0.0.1:8080/ui（Admin Token: demo-admin-token-2026）
```

### 生产配置启动

```bash
git clone https://github.com/PC-LHC1222/aegis-gate.git
cd aegis-gate
pip install -e .

# 生成配置并校验
aegis-gate init -o aegis.toml
aegis-gate validate aegis.toml

# 创建租户并签发虚拟密钥
aegis-gate keygen --db ./data/aegis_gate.db --tenant acme-prod --rpm 120 --daily-budget 25.0

# 编译 TypeScript 控制台并启动网关
cd console && npm install && npm run build && cd ..
aegis-gate serve -c aegis.toml
```

启动后访问：
- 推理入口：`http://127.0.0.1:8080/v1/chat/completions`
- 运维控制台：`http://127.0.0.1:8080/ui`
- Prometheus 指标：`http://127.0.0.1:8080/metrics`

## 压测基准（全鉴权 + 限流 + PII 护栏 + SQLite WAL 记账开启）

| 路径 | 并发数 | 吞吐量 | p50 延迟 | p95 延迟 | p99 延迟 |
| ---- | ------ | ------ | -------- | -------- | -------- |
| **上游代理（Cache MISS）** | 16 | **726.6 req/s** | 20.81 ms | 21.85 ms | 28.17 ms |
| **响应缓存（Cache HIT）** | 16 | **1,176.1 req/s** | 12.37 ms | 17.16 ms | 21.48 ms |

## 开源协议

基于 [MIT License](LICENSE) 开源，欢迎通过 [CONTRIBUTING.md](CONTRIBUTING.md) 参与共建。
