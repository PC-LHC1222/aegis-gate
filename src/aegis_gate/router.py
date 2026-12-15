"""Multi-upstream router with weighted/EWMA selection, circuit breaking, fallback, and retries."""

from __future__ import annotations

import asyncio
import contextlib
import json
import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from aegis_gate.circuit_breaker import UpstreamCircuitBreaker, UpstreamHealthSnapshot
from aegis_gate.http_client import (
    StreamingUpstreamResponse,
    UpstreamConnectionError,
    UpstreamResponse,
    http_request,
    open_http_stream,
)
from aegis_gate.metrics import MetricsRegistry
from aegis_gate.models import (
    CircuitState,
    GatewayConfig,
    ProviderType,
    RoutingStrategy,
    UpstreamConfig,
)
from aegis_gate.protocol import (
    anthropic_to_openai_response,
    gemini_to_openai_response,
    openai_to_anthropic_request,
    openai_to_gemini_request,
)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({408, 429, 500, 502, 503, 504})


class NoHealthyUpstreamError(Exception):
    """Raised when no configured upstream can serve the requested model."""


class AllUpstreamsFailedError(Exception):
    """Raised when every candidate upstream failed after retries/fallbacks."""

    def __init__(self, message: str, last_status: int = 502) -> None:
        super().__init__(message)
        self.last_status = last_status


@dataclass(frozen=True)
class DispatchResult:
    """Result of a non-streaming upstream dispatch."""

    upstream: UpstreamConfig
    status_code: int
    body: dict[str, Any]
    latency_ms: float
    attempts: int
    hedged: bool = False


@dataclass(frozen=True)
class StreamDispatchResult:
    """Open upstream stream along with routing metadata."""

    upstream: UpstreamConfig
    stream: StreamingUpstreamResponse
    protocol_translation: str  # "none" | "anthropic" | "gemini"
    started_at: float


class UpstreamRouter:
    """Routes requests across multiple LLM upstreams with resilience & protocol translation."""

    def __init__(
        self,
        config: GatewayConfig,
        metrics: MetricsRegistry,
        rng: random.Random | None = None,
        on_circuit_opened: Callable[[str], None] | None = None,
    ) -> None:
        self._cfg = config
        self._metrics = metrics
        self._rng = rng if rng is not None else random.Random()
        self._on_circuit_opened = on_circuit_opened
        self._upstreams: dict[str, UpstreamConfig] = {u.name: u for u in config.upstreams}
        self._breakers: dict[str, UpstreamCircuitBreaker] = {
            u.name: UpstreamCircuitBreaker(u.name, config.circuit_breaker) for u in config.upstreams
        }
        self._shadow_tasks: set[asyncio.Task[None]] = set()
        self._discovered_models: dict[str, tuple[str, ...]] = {}
        self._last_discovered_at: dict[str, float] = {}
        self._discovery_task: asyncio.Task[None] | None = None

    def reconfigure(self, config: GatewayConfig) -> None:
        """Hot-reload routing strategy, upstreams, shadow rules, and circuit breakers."""
        self._cfg = config
        new_upstreams = {u.name: u for u in config.upstreams}
        new_breakers: dict[str, UpstreamCircuitBreaker] = {}
        for u in config.upstreams:
            if u.name in self._breakers:
                new_breakers[u.name] = self._breakers[u.name]
            else:
                new_breakers[u.name] = UpstreamCircuitBreaker(u.name, config.circuit_breaker)
        self._upstreams = new_upstreams
        self._breakers = new_breakers
        self._discovered_models = {
            k: v for k, v in self._discovered_models.items() if k in new_upstreams
        }
        self._last_discovered_at = {
            k: v for k, v in self._last_discovered_at.items() if k in new_upstreams
        }

    async def discover_upstream_models(self, upstream: UpstreamConfig) -> tuple[str, ...]:
        """Query an upstream's `/v1/models` or Ollama `/api/tags` endpoint for available models."""
        headers: dict[str, str] = dict(upstream.extra_headers)
        if upstream.api_key:
            headers["Authorization"] = f"Bearer {upstream.api_key}"

        base = upstream.base_url.rstrip("/")
        openai_models_url = f"{base}/models" if base.endswith("/v1") else f"{base}/v1/models"
        ollama_root = base[:-3] if base.endswith("/v1") else base
        ollama_tags_url = f"{ollama_root}/api/tags"
        probe_timeout = min(upstream.timeout_seconds, 5.0)

        discovered: list[str] = []
        # 1. Try OpenAI-compatible GET /v1/models (works for vLLM, Ollama >=0.1.32, LiteLLM, etc.)
        try:
            resp = await http_request(
                "GET", openai_models_url, headers=headers, timeout=probe_timeout
            )
            if resp.status_code == 200:
                parsed = json.loads(resp.body.decode("utf-8"))
                data = parsed.get("data", []) if isinstance(parsed, dict) else []
                if isinstance(data, list):
                    for item in data:
                        if isinstance(item, dict) and isinstance(item.get("id"), str):
                            mid = item["id"].strip()
                            if mid:
                                discovered.append(mid)
        except Exception:
            pass

        # 2. Fallback to native Ollama GET /api/tags
        if not discovered:
            try:
                resp = await http_request(
                    "GET", ollama_tags_url, headers=headers, timeout=probe_timeout
                )
                if resp.status_code == 200:
                    parsed = json.loads(resp.body.decode("utf-8"))
                    models = parsed.get("models", []) if isinstance(parsed, dict) else []
                    if isinstance(models, list):
                        for item in models:
                            if isinstance(item, dict):
                                raw_name = item.get("name") or item.get("model")
                                if isinstance(raw_name, str) and raw_name.strip():
                                    discovered.append(raw_name.strip())
            except Exception:
                pass

        self._last_discovered_at[upstream.name] = time.monotonic()
        if discovered:
            unique = tuple(sorted(set(discovered)))
            self._discovered_models[upstream.name] = unique
            return unique
        return self._discovered_models.get(upstream.name, ())

    async def refresh_discovered_models(self) -> dict[str, list[str]]:
        """Refresh discovered models for all enabled upstreams with `discover_models=True`."""
        targets = [u for u in self._cfg.upstreams if u.enabled and u.discover_models]
        if not targets:
            return {}
        results = await asyncio.gather(
            *(self.discover_upstream_models(u) for u in targets),
            return_exceptions=True,
        )
        summary: dict[str, list[str]] = {}
        for u, res in zip(targets, results, strict=True):
            if isinstance(res, tuple):
                summary[u.name] = list(res)
            else:
                summary[u.name] = list(self._discovered_models.get(u.name, ()))
        return summary

    def start_model_discovery(self) -> None:
        """Start the background periodic model discovery loop if not already running."""
        if self._discovery_task is not None and not self._discovery_task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._discovery_task = loop.create_task(self._discovery_loop())

    async def stop_model_discovery(self) -> None:
        """Stop the background model discovery loop cleanly."""
        if self._discovery_task is None:
            return
        self._discovery_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._discovery_task
        self._discovery_task = None

    async def _discovery_loop(self) -> None:
        while True:
            targets = [u for u in self._cfg.upstreams if u.enabled and u.discover_models]
            if not targets:
                await asyncio.sleep(5.0)
                continue
            now = time.monotonic()
            due: list[UpstreamConfig] = []
            next_sleep = 60.0
            for u in targets:
                last = self._last_discovered_at.get(u.name)
                if last is None or (now - last) >= u.discover_interval_seconds:
                    due.append(u)
                    next_sleep = min(next_sleep, u.discover_interval_seconds)
                else:
                    remaining = max(0.05, u.discover_interval_seconds - (now - last))
                    next_sleep = min(next_sleep, remaining)
            if due:
                await asyncio.gather(
                    *(self.discover_upstream_models(u) for u in due),
                    return_exceptions=True,
                )
            await asyncio.sleep(max(0.05, next_sleep))

    def _record_breaker_failure(self, breaker: UpstreamCircuitBreaker, latency_ms: float) -> None:
        was_open = breaker.snapshot().state == CircuitState.OPEN
        breaker.record_failure(latency_ms)
        if (
            not was_open
            and breaker.snapshot().state == CircuitState.OPEN
            and self._on_circuit_opened is not None
        ):
            self._on_circuit_opened(breaker.name)

    def maybe_mirror_shadow(
        self,
        endpoint: str,
        payload: dict[str, Any],
        primary_upstream: str,
        traceparent: str,
    ) -> bool:
        """Schedule non-blocking canary/shadow mirror of a request if sampling matches."""
        shadow = self._cfg.shadow
        if not shadow.enabled or not shadow.target_upstream or shadow.sample_rate <= 0.0:
            return False
        if shadow.target_upstream == primary_upstream:
            return False
        target = self._upstreams.get(shadow.target_upstream)
        if target is None or not target.enabled:
            return False
        if shadow.sample_rate < 1.0 and self._rng.random() > shadow.sample_rate:
            return False

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return False

        task = loop.create_task(self._execute_shadow(target, endpoint, payload, traceparent))
        self._shadow_tasks.add(task)
        task.add_done_callback(self._shadow_tasks.discard)
        return True

    async def _execute_shadow(
        self,
        target: UpstreamConfig,
        endpoint: str,
        payload: dict[str, Any],
        traceparent: str,
    ) -> None:
        shadow_payload = dict(payload)
        shadow_payload["stream"] = False
        url, headers, body_bytes, _ = self._build_upstream_request(
            target, endpoint, shadow_payload, traceparent
        )
        try:
            stream = await open_http_stream(
                "POST",
                url,
                headers=headers,
                body=body_bytes,
                timeout=self._cfg.shadow.timeout_seconds,
            )
            await stream.read_all()
            status_label = "ok" if 200 <= stream.status_code < 400 else f"http_{stream.status_code}"
            self._metrics.record_shadow(target.name, status_label)
        except Exception:
            self._metrics.record_shadow(target.name, "error")

    async def flush_shadow_tasks(self) -> None:
        if self._shadow_tasks:
            await asyncio.gather(*list(self._shadow_tasks), return_exceptions=True)

    def list_upstreams(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for u in self._cfg.upstreams:
            result.append(
                {
                    "name": u.name,
                    "provider": u.provider.value,
                    "base_url": u.base_url,
                    "models": list(u.models),
                    "discover_models": u.discover_models,
                    "discovered_models": list(self._discovered_models.get(u.name, ())),
                    "priority": u.priority,
                    "weight": u.weight,
                    "enabled": u.enabled,
                    "health": self._breakers[u.name].snapshot().to_dict(),
                }
            )
        return result

    def list_models(self) -> list[str]:
        models: set[str] = set()
        for u in self._cfg.upstreams:
            if not u.enabled:
                continue
            for m in u.models:
                if m != "*":
                    models.add(m)
            for dm in self._discovered_models.get(u.name, ()):
                models.add(dm)
            for alias in u.model_map:
                models.add(alias)
        return sorted(models)

    def healthy_upstream_count(self) -> int:
        count = 0
        for u in self._cfg.upstreams:
            if not u.enabled:
                continue
            snap = self._breakers[u.name].snapshot()
            if snap.state.value != "open":
                count += 1
        return count

    def circuit_states(self) -> dict[str, str]:
        return {name: cb.snapshot().state.value for name, cb in self._breakers.items()}

    def trip_upstream(self, name: str) -> UpstreamHealthSnapshot | None:
        cb = self._breakers.get(name)
        if cb is None:
            return None
        cb.force_open()
        return cb.snapshot()

    def reset_upstream(self, name: str) -> UpstreamHealthSnapshot | None:
        cb = self._breakers.get(name)
        if cb is None:
            return None
        cb.reset()
        return cb.snapshot()

    def record_stream_outcome(self, upstream_name: str, ok: bool, latency_ms: float) -> None:
        cb = self._breakers.get(upstream_name)
        if cb is None:
            return
        if ok:
            cb.record_success(latency_ms)
        else:
            cb.record_failure(latency_ms)

    def select_candidates(self, model: str) -> list[UpstreamConfig]:
        """Return ordered candidate upstreams for `model` according to routing strategy."""
        eligible = [
            u
            for u in self._cfg.upstreams
            if u.enabled
            and (u.supports_model(model) or model in self._discovered_models.get(u.name, ()))
        ]
        if not eligible:
            return []

        strategy = self._cfg.routing_strategy
        if strategy == RoutingStrategy.LATENCY:
            # Prefer lower EWMA latency; untried upstreams (0.0ms) are tried first to gather samples
            return sorted(
                eligible,
                key=lambda u: (self._breakers[u.name].ewma_latency_ms, u.priority, u.name),
            )

        if strategy == RoutingStrategy.WEIGHTED:
            # Weighted randomized ordering without replacement
            remaining = list(eligible)
            ordered: list[UpstreamConfig] = []
            while remaining:
                total_weight = sum(u.weight for u in remaining)
                pick = self._rng.uniform(0, total_weight)
                acc = 0.0
                chosen_idx = 0
                for idx, u in enumerate(remaining):
                    acc += u.weight
                    if pick <= acc:
                        chosen_idx = idx
                        break
                ordered.append(remaining.pop(chosen_idx))
            return ordered

        # Default: PRIORITY (ascending priority number, then higher weight)
        return sorted(eligible, key=lambda u: (u.priority, -u.weight, u.name))

    def _build_upstream_request(
        self,
        upstream: UpstreamConfig,
        endpoint: str,
        payload: dict[str, Any],
        traceparent: str,
    ) -> tuple[str, dict[str, str], bytes, str]:
        """Build URL, headers, JSON body, and translation mode for the target upstream."""
        requested_model = str(payload.get("model", ""))
        resolved_model = upstream.resolve_model(requested_model)

        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "traceparent": traceparent,
            **upstream.extra_headers,
        }

        translation = "none"
        if upstream.provider == ProviderType.ANTHROPIC and endpoint == "/v1/chat/completions":
            translation = "anthropic"
            url = f"{upstream.base_url}/v1/messages"
            if upstream.api_key:
                headers["x-api-key"] = upstream.api_key
            headers.setdefault("anthropic-version", "2023-06-01")
            anth_payload = openai_to_anthropic_request(payload, resolved_model)
            body_bytes = json.dumps(anth_payload).encode("utf-8")
        elif upstream.provider == ProviderType.GEMINI and endpoint == "/v1/chat/completions":
            translation = "gemini"
            is_stream = bool(payload.get("stream", False))
            action = "streamGenerateContent?alt=sse" if is_stream else "generateContent"
            url = f"{upstream.base_url}/v1beta/models/{resolved_model}:{action}"
            if upstream.api_key:
                headers["x-goog-api-key"] = upstream.api_key
            gemini_payload = openai_to_gemini_request(payload)
            body_bytes = json.dumps(gemini_payload).encode("utf-8")
        else:
            if upstream.base_url.endswith("/v1") and endpoint.startswith("/v1/"):
                url = f"{upstream.base_url}{endpoint[3:]}"
            else:
                url = f"{upstream.base_url}{endpoint}"
            if upstream.api_key:
                headers["Authorization"] = f"Bearer {upstream.api_key}"
            fwd = dict(payload)
            if resolved_model:
                fwd["model"] = resolved_model
            body_bytes = json.dumps(fwd).encode("utf-8")

        return url, headers, body_bytes, translation

    def _backoff_delay(self, attempt: int) -> float:
        base = self._cfg.retry_base_delay_seconds * (2**attempt)
        capped = min(self._cfg.retry_max_delay_seconds, base)
        return self._rng.uniform(0.0, capped)

    async def _single_upstream_attempt(
        self,
        upstream: UpstreamConfig,
        endpoint: str,
        payload: dict[str, Any],
        traceparent: str,
    ) -> DispatchResult:
        """Execute one non-streaming request against a single upstream."""
        breaker = self._breakers[upstream.name]
        model = str(payload.get("model", ""))
        url, headers, body_bytes, translation = self._build_upstream_request(
            upstream, endpoint, payload, traceparent
        )
        t0 = time.perf_counter()
        stream = await open_http_stream(
            "POST",
            url,
            headers=headers,
            body=body_bytes,
            timeout=upstream.timeout_seconds,
        )
        raw_body = await stream.read_all()
        latency_ms = (time.perf_counter() - t0) * 1000.0
        if stream.status_code in RETRYABLE_STATUS_CODES:
            self._record_breaker_failure(breaker, latency_ms)
            raise AllUpstreamsFailedError(
                f"{upstream.name} returned HTTP {stream.status_code}",
                last_status=stream.status_code,
            )
        if stream.status_code >= 400:
            try:
                err_json = json.loads(raw_body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                err_json = {"error": {"message": raw_body.decode("utf-8", "replace")}}
            return DispatchResult(
                upstream=upstream,
                status_code=stream.status_code,
                body=err_json,
                latency_ms=latency_ms,
                attempts=1,
            )
        breaker.record_success(latency_ms)
        parsed: dict[str, Any] = json.loads(raw_body.decode("utf-8"))
        if translation == "anthropic":
            parsed = anthropic_to_openai_response(parsed, requested_model=model)
        elif translation == "gemini":
            parsed = gemini_to_openai_response(parsed, requested_model=model)
        return DispatchResult(
            upstream=upstream,
            status_code=stream.status_code,
            body=parsed,
            latency_ms=latency_ms,
            attempts=1,
        )

    async def _dispatch_hedged(
        self,
        candidates: list[UpstreamConfig],
        endpoint: str,
        payload: dict[str, Any],
        traceparent: str,
    ) -> DispatchResult | None:
        """Race a backup healthy upstream if the primary exceeds `hedge_delay_ms`."""
        healthy = [u for u in candidates if self._breakers[u.name].allow_request()]
        if len(healthy) < 2:
            return None

        primary = healthy[0]
        backups = healthy[1 : 1 + self._cfg.hedging.max_hedges]
        delay_sec = max(0.001, self._cfg.hedging.hedge_delay_ms / 1000.0)

        primary_task = asyncio.create_task(
            self._single_upstream_attempt(primary, endpoint, payload, traceparent)
        )
        done, _ = await asyncio.wait({primary_task}, timeout=delay_sec)
        if primary_task in done:
            try:
                return primary_task.result()
            except Exception:
                return None

        # Primary exceeded hedge_delay_ms -> launch backup race!
        tasks: dict[asyncio.Task[DispatchResult], bool] = {primary_task: False}
        for backup in backups:
            tasks[
                asyncio.create_task(
                    self._single_upstream_attempt(backup, endpoint, payload, traceparent)
                )
            ] = True

        pending: set[asyncio.Task[DispatchResult]] = set(tasks.keys())
        winner: DispatchResult | None = None
        while pending:
            finished, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for t in finished:
                try:
                    res = t.result()
                except Exception:
                    continue
                is_hedge = tasks[t]
                if is_hedge:
                    self._metrics.record_hedged_win(res.upstream.name)
                winner = DispatchResult(
                    upstream=res.upstream,
                    status_code=res.status_code,
                    body=res.body,
                    latency_ms=res.latency_ms,
                    attempts=len(tasks),
                    hedged=is_hedge,
                )
                break
            if winner is not None:
                break

        for p in pending:
            p.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        return winner

    async def dispatch_json(
        self,
        endpoint: str,
        payload: dict[str, Any],
        traceparent: str,
    ) -> DispatchResult:
        """Dispatch a non-streaming request with hedging, circuit breaking, retries, and fallback."""
        model = str(payload.get("model", ""))
        candidates = self.select_candidates(model)
        if not candidates:
            raise NoHealthyUpstreamError(f"No configured upstream supports model '{model}'")

        if self._cfg.hedging.enabled and len(candidates) >= 2:
            hedged_res = await self._dispatch_hedged(candidates, endpoint, payload, traceparent)
            if hedged_res is not None:
                return hedged_res

        last_error = "All upstreams rejected or failed"
        last_status = 503
        total_attempts = 0
        tried_any = False

        for upstream in candidates:
            breaker = self._breakers[upstream.name]
            if not breaker.allow_request():
                last_error = f"Circuit breaker OPEN for upstream '{upstream.name}'"
                continue

            tried_any = True
            url, headers, body_bytes, translation = self._build_upstream_request(
                upstream, endpoint, payload, traceparent
            )

            for attempt in range(upstream.max_retries + 1):
                total_attempts += 1
                if attempt > 0:
                    self._metrics.record_retry(upstream.name)
                    await asyncio.sleep(self._backoff_delay(attempt - 1))

                t0 = time.perf_counter()
                try:
                    stream = await open_http_stream(
                        "POST",
                        url,
                        headers=headers,
                        body=body_bytes,
                        timeout=upstream.timeout_seconds,
                    )
                    raw_body = await stream.read_all()
                    resp = UpstreamResponse(
                        status_code=stream.status_code, headers=stream.headers, body=raw_body
                    )
                    latency_ms = (time.perf_counter() - t0) * 1000.0
                except UpstreamConnectionError as exc:
                    latency_ms = (time.perf_counter() - t0) * 1000.0
                    self._record_breaker_failure(breaker, latency_ms)
                    last_error = f"{upstream.name}: {exc}"
                    last_status = 502
                    if not breaker.allow_request():
                        break
                    continue

                if resp.status_code in RETRYABLE_STATUS_CODES:
                    self._record_breaker_failure(breaker, latency_ms)
                    last_status = resp.status_code
                    last_error = f"{upstream.name} returned HTTP {resp.status_code}"
                    if not breaker.allow_request():
                        break
                    continue

                # Non-retryable 4xx (client error) does not trip the upstream circuit breaker
                if resp.status_code >= 400:
                    try:
                        err_json = json.loads(resp.body.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        err_json = {"error": {"message": resp.body.decode("utf-8", "replace")}}
                    return DispatchResult(
                        upstream=upstream,
                        status_code=resp.status_code,
                        body=err_json,
                        latency_ms=latency_ms,
                        attempts=total_attempts,
                    )

                breaker.record_success(latency_ms)
                parsed: dict[str, Any] = json.loads(resp.body.decode("utf-8"))
                if translation == "anthropic":
                    parsed = anthropic_to_openai_response(parsed, requested_model=model)
                elif translation == "gemini":
                    parsed = gemini_to_openai_response(parsed, requested_model=model)
                return DispatchResult(
                    upstream=upstream,
                    status_code=resp.status_code,
                    body=parsed,
                    latency_ms=latency_ms,
                    attempts=total_attempts,
                )

        if not tried_any:
            raise NoHealthyUpstreamError(
                f"All upstreams for model '{model}' have OPEN circuit breakers"
            )
        raise AllUpstreamsFailedError(last_error, last_status=last_status)

    async def dispatch_stream(
        self,
        endpoint: str,
        payload: dict[str, Any],
        traceparent: str,
    ) -> StreamDispatchResult:
        """Open a streaming upstream SSE response with circuit-breaker & fallback support."""
        model = str(payload.get("model", ""))
        candidates = self.select_candidates(model)
        if not candidates:
            raise NoHealthyUpstreamError(f"No configured upstream supports model '{model}'")

        last_error = "All streaming upstreams failed"
        last_status = 503
        tried_any = False

        for upstream in candidates:
            breaker = self._breakers[upstream.name]
            if not breaker.allow_request():
                continue

            tried_any = True
            url, headers, body_bytes, translation = self._build_upstream_request(
                upstream, endpoint, payload, traceparent
            )
            headers["Accept"] = "text/event-stream"

            t0 = time.perf_counter()
            try:
                stream = await open_http_stream(
                    "POST",
                    url,
                    headers=headers,
                    body=body_bytes,
                    timeout=upstream.timeout_seconds,
                )
            except UpstreamConnectionError as exc:
                self._record_breaker_failure(breaker, (time.perf_counter() - t0) * 1000.0)
                last_error = f"{upstream.name}: {exc}"
                last_status = 502
                continue

            if stream.status_code in RETRYABLE_STATUS_CODES:
                await stream.close()
                self._record_breaker_failure(breaker, (time.perf_counter() - t0) * 1000.0)
                last_status = stream.status_code
                last_error = f"{upstream.name} returned HTTP {stream.status_code}"
                continue

            return StreamDispatchResult(
                upstream=upstream,
                stream=stream,
                protocol_translation=translation,
                started_at=t0,
            )

        if not tried_any:
            raise NoHealthyUpstreamError(
                f"All upstreams for model '{model}' have OPEN circuit breakers"
            )
        raise AllUpstreamsFailedError(last_error, last_status=last_status)
