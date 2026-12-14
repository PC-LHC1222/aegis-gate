"""Tests for circuit breaker state transitions, EWMA latency, and rate limiting."""

from __future__ import annotations

from aegis_gate.circuit_breaker import UpstreamCircuitBreaker
from aegis_gate.models import CircuitBreakerConfig, CircuitState
from aegis_gate.ratelimit import TenantRateLimiter


class _FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def test_circuit_breaker_closed_open_half_open_recovery() -> None:
    clock = _FakeClock()
    cb = UpstreamCircuitBreaker(
        "primary",
        CircuitBreakerConfig(
            failure_threshold=3,
            error_rate_threshold=0.5,
            window_seconds=60.0,
            recovery_timeout_seconds=10.0,
            half_open_max_calls=2,
        ),
        clock=clock,
    )

    assert cb.allow_request() is True
    cb.record_failure(120.0)
    cb.record_failure(150.0)
    assert cb.snapshot().state == CircuitState.CLOSED
    cb.record_failure(200.0)
    assert cb.snapshot().state == CircuitState.OPEN
    assert cb.allow_request() is False

    # Wait for recovery timeout -> transitions to HALF_OPEN
    clock.advance(10.5)
    assert cb.allow_request() is True
    assert cb.snapshot().state == CircuitState.HALF_OPEN
    assert cb.allow_request() is True
    # Third concurrent probe rejected while half_open_max_calls=2 in-flight
    assert cb.allow_request() is False

    cb.record_success(40.0)
    cb.record_success(30.0)
    assert cb.snapshot().state == CircuitState.CLOSED
    assert cb.ewma_latency_ms > 0.0

    # Manual force-open & reset
    cb.force_open()
    assert cb.allow_request() is False
    cb.reset()
    assert cb.allow_request() is True


def test_rate_limiter_rpm_token_bucket_and_tpm_sliding_window() -> None:
    clock = _FakeClock()
    limiter = TenantRateLimiter(clock=clock)

    # RPM limit = 2
    d1 = limiter.acquire("t1", rpm_limit=2, tpm_limit=1000, estimated_tokens=100)
    d2 = limiter.acquire("t1", rpm_limit=2, tpm_limit=1000, estimated_tokens=100)
    d3 = limiter.acquire("t1", rpm_limit=2, tpm_limit=1000, estimated_tokens=100)
    assert d1.allowed is True
    assert d2.allowed is True
    assert d3.allowed is False
    assert "RPM" in d3.reason
    assert "Retry-After" in d3.headers()

    # Refill after 35s (2/60 * 35 > 1 token)
    clock.advance(35.0)
    d4 = limiter.acquire("t1", rpm_limit=2, tpm_limit=1000, estimated_tokens=900)
    assert d4.allowed is False
    assert "TPM" in d4.reason

    # Advance past 60s window so earlier 200 tokens expire
    clock.advance(30.0)
    d5 = limiter.acquire("t1", rpm_limit=2, tpm_limit=1000, estimated_tokens=900)
    assert d5.allowed is True
