"""Sliding-window three-state circuit breaker and EWMA latency tracker."""

from __future__ import annotations

import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from aegis_gate.models import CircuitBreakerConfig, CircuitState


@dataclass(frozen=True)
class UpstreamHealthSnapshot:
    """Point-in-time resilience and latency state for one upstream."""

    name: str
    state: CircuitState
    window_requests: int
    window_failures: int
    error_rate: float
    ewma_latency_ms: float
    opened_at: float | None
    manual_override: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "state": self.state.value,
            "window_requests": self.window_requests,
            "window_failures": self.window_failures,
            "error_rate": round(self.error_rate, 4),
            "ewma_latency_ms": round(self.ewma_latency_ms, 2),
            "opened_at": self.opened_at,
            "manual_override": self.manual_override,
        }


class UpstreamCircuitBreaker:
    """Three-state circuit breaker (CLOSED -> OPEN -> HALF_OPEN) with EWMA latency."""

    def __init__(
        self,
        name: str,
        config: CircuitBreakerConfig,
        clock: Callable[[], float] | None = None,
        ewma_alpha: float = 0.25,
    ) -> None:
        self.name = name
        self._cfg = config
        self._clock = clock if clock is not None else time.monotonic
        self._ewma_alpha = ewma_alpha
        self._lock = threading.Lock()
        self._state = CircuitState.CLOSED
        self._events: deque[tuple[float, bool]] = deque()
        self._opened_at: float | None = None
        self._half_open_in_flight: int = 0
        self._half_open_successes: int = 0
        self._ewma_ms: float = 0.0
        self._manual_open: bool = False

    def _evict(self, now: float) -> None:
        cutoff = now - self._cfg.window_seconds
        while self._events and self._events[0][0] <= cutoff:
            self._events.popleft()

    def allow_request(self) -> bool:
        """Return True if a request may be dispatched to this upstream."""
        with self._lock:
            now = self._clock()
            if self._manual_open:
                self._state = CircuitState.OPEN
                return False

            if self._state == CircuitState.CLOSED:
                return True

            if self._state == CircuitState.OPEN:
                if (
                    self._opened_at is not None
                    and (now - self._opened_at) >= self._cfg.recovery_timeout_seconds
                ):
                    self._state = CircuitState.HALF_OPEN
                    self._half_open_in_flight = 1
                    self._half_open_successes = 0
                    return True
                return False

            # HALF_OPEN
            if self._half_open_in_flight < self._cfg.half_open_max_calls:
                self._half_open_in_flight += 1
                return True
            return False

    def record_success(self, latency_ms: float) -> None:
        with self._lock:
            now = self._clock()
            self._evict(now)
            self._events.append((now, True))
            if self._ewma_ms <= 0.0:
                self._ewma_ms = latency_ms
            else:
                self._ewma_ms = (
                    self._ewma_alpha * latency_ms + (1.0 - self._ewma_alpha) * self._ewma_ms
                )

            if self._state == CircuitState.HALF_OPEN:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
                self._half_open_successes += 1
                if self._half_open_successes >= self._cfg.half_open_max_calls:
                    self._state = CircuitState.CLOSED
                    self._opened_at = None
                    self._events.clear()

    def record_failure(self, latency_ms: float = 0.0) -> None:
        with self._lock:
            now = self._clock()
            self._evict(now)
            self._events.append((now, False))
            if latency_ms > 0:
                self._ewma_ms = (
                    latency_ms
                    if self._ewma_ms <= 0.0
                    else (self._ewma_alpha * latency_ms + (1.0 - self._ewma_alpha) * self._ewma_ms)
                )

            if self._state == CircuitState.HALF_OPEN:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
                self._state = CircuitState.OPEN
                self._opened_at = now
                return

            total = len(self._events)
            failures = sum(1 for _, ok in self._events if not ok)
            error_rate = failures / total if total else 0.0
            if failures >= self._cfg.failure_threshold and (
                error_rate >= self._cfg.error_rate_threshold
            ):
                self._state = CircuitState.OPEN
                self._opened_at = now

    def force_open(self) -> None:
        with self._lock:
            self._manual_open = True
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()

    def reset(self) -> None:
        with self._lock:
            self._manual_open = False
            self._state = CircuitState.CLOSED
            self._opened_at = None
            self._half_open_in_flight = 0
            self._half_open_successes = 0
            self._events.clear()

    @property
    def ewma_latency_ms(self) -> float:
        with self._lock:
            return self._ewma_ms

    def snapshot(self) -> UpstreamHealthSnapshot:
        with self._lock:
            now = self._clock()
            self._evict(now)
            state = self._state
            if (
                not self._manual_open
                and state == CircuitState.OPEN
                and self._opened_at is not None
                and (now - self._opened_at) >= self._cfg.recovery_timeout_seconds
            ):
                state = CircuitState.HALF_OPEN
            total = len(self._events)
            failures = sum(1 for _, ok in self._events if not ok)
            return UpstreamHealthSnapshot(
                name=self.name,
                state=state,
                window_requests=total,
                window_failures=failures,
                error_rate=(failures / total) if total else 0.0,
                ewma_latency_ms=self._ewma_ms,
                opened_at=self._opened_at,
                manual_override=self._manual_open,
            )
