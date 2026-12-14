"""Native Prometheus text exposition format metrics registry and JSON telemetry snapshot."""

from __future__ import annotations

import threading
import time
from typing import Any

LATENCY_BUCKETS_MS: tuple[float, ...] = (
    5.0,
    10.0,
    25.0,
    50.0,
    100.0,
    250.0,
    500.0,
    1000.0,
    2500.0,
    5000.0,
    15000.0,
)


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _fmt_labels(labels: dict[str, str]) -> str:
    if not labels:
        return ""
    pairs = [f'{k}="{_escape_label(v)}"' for k, v in sorted(labels.items())]
    return "{" + ",".join(pairs) + "}"


class MetricsRegistry:
    """Thread-safe observability metrics store supporting Prometheus text and JSON output."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._started_at = time.time()
        self._requests_total: dict[tuple[str, str, str, str], int] = {}
        self._tokens_total: dict[tuple[str, str, str], int] = {}
        self._cost_usd_total: dict[tuple[str, str], float] = {}
        self._guardrail_hits: dict[tuple[str, str], int] = {}
        self._cache_events: dict[str, int] = {"hit": 0, "semantic_hit": 0, "miss": 0}
        self._retries_total: dict[str, int] = {}
        self._shadow_requests: dict[tuple[str, str], int] = {}
        self._hedged_wins: dict[str, int] = {}
        self._active_requests: int = 0
        self._latency_buckets: dict[str, list[int]] = {}
        self._latency_sum_ms: dict[str, float] = {}
        self._latency_count: dict[str, int] = {}

    def inc_active(self) -> None:
        with self._lock:
            self._active_requests += 1

    def dec_active(self) -> None:
        with self._lock:
            self._active_requests = max(0, self._active_requests - 1)

    def record_request(
        self,
        *,
        tenant: str,
        upstream: str,
        model: str,
        status_code: int,
        latency_ms: float,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        cost_usd: float = 0.0,
    ) -> None:
        with self._lock:
            rkey = (tenant, upstream, model, str(status_code))
            self._requests_total[rkey] = self._requests_total.get(rkey, 0) + 1

            if prompt_tokens > 0:
                pkey = (tenant, model, "prompt")
                self._tokens_total[pkey] = self._tokens_total.get(pkey, 0) + prompt_tokens
            if completion_tokens > 0:
                ckey = (tenant, model, "completion")
                self._tokens_total[ckey] = self._tokens_total.get(ckey, 0) + completion_tokens
            if cost_usd > 0:
                ukey = (tenant, model)
                self._cost_usd_total[ukey] = self._cost_usd_total.get(ukey, 0.0) + cost_usd

            buckets = self._latency_buckets.setdefault(
                upstream, [0] * (len(LATENCY_BUCKETS_MS) + 1)
            )
            for idx, bound in enumerate(LATENCY_BUCKETS_MS):
                if latency_ms <= bound:
                    buckets[idx] += 1
            buckets[-1] += 1  # +Inf
            self._latency_sum_ms[upstream] = self._latency_sum_ms.get(upstream, 0.0) + latency_ms
            self._latency_count[upstream] = self._latency_count.get(upstream, 0) + 1

    def record_cache(self, hit: bool, *, semantic: bool = False) -> None:
        with self._lock:
            key = ("semantic_hit" if semantic else "hit") if hit else "miss"
            self._cache_events[key] = self._cache_events.get(key, 0) + 1

    def record_hedged_win(self, upstream: str) -> None:
        with self._lock:
            self._hedged_wins[upstream] = self._hedged_wins.get(upstream, 0) + 1

    def record_retry(self, upstream: str) -> None:
        with self._lock:
            self._retries_total[upstream] = self._retries_total.get(upstream, 0) + 1

    def record_guardrail(self, rule: str, action: str, count: int = 1) -> None:
        with self._lock:
            key = (rule, action)
            self._guardrail_hits[key] = self._guardrail_hits.get(key, 0) + count

    def record_shadow(self, upstream: str, status: str) -> None:
        with self._lock:
            key = (upstream, status)
            self._shadow_requests[key] = self._shadow_requests.get(key, 0) + 1

    def render_prometheus(self, circuit_states: dict[str, str] | None = None) -> str:
        """Render all metrics in Prometheus text exposition format (0.0.4)."""
        lines: list[str] = []
        with self._lock:
            lines.extend(
                [
                    "# HELP aegis_active_requests Current in-flight gateway requests.",
                    "# TYPE aegis_active_requests gauge",
                    f"aegis_active_requests {self._active_requests}",
                    "# HELP aegis_uptime_seconds Gateway process uptime in seconds.",
                    "# TYPE aegis_uptime_seconds gauge",
                    f"aegis_uptime_seconds {time.time() - self._started_at:.2f}",
                ]
            )

            lines.extend(
                [
                    "# HELP aegis_requests_total Total gateway HTTP requests handled.",
                    "# TYPE aegis_requests_total counter",
                ]
            )
            for (tenant, upstream, model, status), count in sorted(self._requests_total.items()):
                lbl = _fmt_labels(
                    {"tenant": tenant, "upstream": upstream, "model": model, "status": status}
                )
                lines.append(f"aegis_requests_total{lbl} {count}")

            lines.extend(
                [
                    "# HELP aegis_tokens_total Total LLM tokens processed.",
                    "# TYPE aegis_tokens_total counter",
                ]
            )
            for (tenant, model, direction), count in sorted(self._tokens_total.items()):
                lbl = _fmt_labels({"tenant": tenant, "model": model, "type": direction})
                lines.append(f"aegis_tokens_total{lbl} {count}")

            lines.extend(
                [
                    "# HELP aegis_cost_usd_total Cumulative estimated LLM spend in USD.",
                    "# TYPE aegis_cost_usd_total counter",
                ]
            )
            for (tenant, model), usd in sorted(self._cost_usd_total.items()):
                lbl = _fmt_labels({"tenant": tenant, "model": model})
                lines.append(f"aegis_cost_usd_total{lbl} {usd:.8f}")

            lines.extend(
                [
                    "# HELP aegis_cache_events_total Cache lookups partitioned by hit/semantic_hit/miss.",
                    "# TYPE aegis_cache_events_total counter",
                    f'aegis_cache_events_total{{result="hit"}} {self._cache_events.get("hit", 0)}',
                    f'aegis_cache_events_total{{result="semantic_hit"}} {self._cache_events.get("semantic_hit", 0)}',
                    f'aegis_cache_events_total{{result="miss"}} {self._cache_events.get("miss", 0)}',
                ]
            )

            if self._hedged_wins:
                lines.extend(
                    [
                        "# HELP aegis_hedged_wins_total Requests won by a hedged backup upstream.",
                        "# TYPE aegis_hedged_wins_total counter",
                    ]
                )
                for upstream, count in sorted(self._hedged_wins.items()):
                    lines.append(
                        f'aegis_hedged_wins_total{{upstream="{_escape_label(upstream)}"}} {count}'
                    )

            if self._retries_total:
                lines.extend(
                    [
                        "# HELP aegis_upstream_retries_total Upstream retry attempts.",
                        "# TYPE aegis_upstream_retries_total counter",
                    ]
                )
                for upstream, count in sorted(self._retries_total.items()):
                    lines.append(
                        f'aegis_upstream_retries_total{{upstream="{_escape_label(upstream)}"}} {count}'
                    )

            if self._guardrail_hits:
                lines.extend(
                    [
                        "# HELP aegis_guardrail_matches_total PII and safety guardrail matches.",
                        "# TYPE aegis_guardrail_matches_total counter",
                    ]
                )
                for (rule, action), count in sorted(self._guardrail_hits.items()):
                    lbl = _fmt_labels({"rule": rule, "action": action})
                    lines.append(f"aegis_guardrail_matches_total{lbl} {count}")

            if self._shadow_requests:
                lines.extend(
                    [
                        "# HELP aegis_shadow_requests_total Mirrored canary/shadow traffic requests.",
                        "# TYPE aegis_shadow_requests_total counter",
                    ]
                )
                for (upstream, st), count in sorted(self._shadow_requests.items()):
                    lbl = _fmt_labels({"upstream": upstream, "status": st})
                    lines.append(f"aegis_shadow_requests_total{lbl} {count}")

            if self._latency_buckets:
                lines.extend(
                    [
                        "# HELP aegis_upstream_latency_ms Upstream request latency histogram in ms.",
                        "# TYPE aegis_upstream_latency_ms histogram",
                    ]
                )
                for upstream, buckets in sorted(self._latency_buckets.items()):
                    u_esc = _escape_label(upstream)
                    for idx, bound in enumerate(LATENCY_BUCKETS_MS):
                        lines.append(
                            f'aegis_upstream_latency_ms_bucket{{upstream="{u_esc}",le="{bound:g}"}} {buckets[idx]}'
                        )
                    lines.append(
                        f'aegis_upstream_latency_ms_bucket{{upstream="{u_esc}",le="+Inf"}} {buckets[-1]}'
                    )
                    lines.append(
                        f'aegis_upstream_latency_ms_sum{{upstream="{u_esc}"}} {self._latency_sum_ms[upstream]:.3f}'
                    )
                    lines.append(
                        f'aegis_upstream_latency_ms_count{{upstream="{u_esc}"}} {self._latency_count[upstream]}'
                    )

            if circuit_states:
                state_num = {"closed": 0, "half_open": 1, "open": 2}
                lines.extend(
                    [
                        "# HELP aegis_circuit_breaker_state Circuit breaker state (0=closed, 1=half_open, 2=open).",
                        "# TYPE aegis_circuit_breaker_state gauge",
                    ]
                )
                for upstream, st in sorted(circuit_states.items()):
                    val = state_num.get(st, 0)
                    lines.append(
                        f'aegis_circuit_breaker_state{{upstream="{_escape_label(upstream)}"}} {val}'
                    )

        return "\n".join(lines) + "\n"

    def snapshot_json(self) -> dict[str, Any]:
        """Return structured JSON telemetry for the Admin Control Plane UI."""
        with self._lock:
            total_requests = sum(self._requests_total.values())
            error_requests = sum(
                count
                for (_, _, _, status), count in self._requests_total.items()
                if int(status) >= 400
            )
            total_tokens = sum(self._tokens_total.values())
            total_cost = sum(self._cost_usd_total.values())
            avg_latency = (
                sum(self._latency_sum_ms.values()) / sum(self._latency_count.values())
                if sum(self._latency_count.values()) > 0
                else 0.0
            )
            return {
                "uptime_seconds": round(time.time() - self._started_at, 2),
                "active_requests": self._active_requests,
                "total_requests": total_requests,
                "error_requests": error_requests,
                "error_rate": round(error_requests / total_requests, 4) if total_requests else 0.0,
                "total_tokens": total_tokens,
                "total_cost_usd": round(total_cost, 6),
                "avg_latency_ms": round(avg_latency, 2),
                "cache_hits": self._cache_events.get("hit", 0),
                "semantic_cache_hits": self._cache_events.get("semantic_hit", 0),
                "cache_misses": self._cache_events.get("miss", 0),
                "guardrail_matches": sum(self._guardrail_hits.values()),
                "shadow_requests": sum(self._shadow_requests.values()),
                "hedged_wins": sum(self._hedged_wins.values()),
            }
