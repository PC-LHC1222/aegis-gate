"""Multi-tenant RPM (Token Bucket) and TPM (Sliding Window Log) rate limiters."""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RateLimitDecision:
    """Result of evaluating a tenant's RPM and TPM quotas."""

    allowed: bool
    rpm_limit: int
    rpm_remaining: int
    tpm_limit: int
    tpm_remaining: int
    retry_after_seconds: float = 0.0
    reason: str = ""

    def headers(self) -> dict[str, str]:
        hdrs = {
            "X-RateLimit-Limit-Requests": str(self.rpm_limit),
            "X-RateLimit-Remaining-Requests": str(max(0, self.rpm_remaining)),
            "X-RateLimit-Limit-Tokens": str(self.tpm_limit),
            "X-RateLimit-Remaining-Tokens": str(max(0, self.tpm_remaining)),
        }
        if not self.allowed and self.retry_after_seconds > 0:
            hdrs["Retry-After"] = str(max(1, round(self.retry_after_seconds)))
        return hdrs


class _TokenBucket:
    def __init__(self, capacity: int, refill_per_sec: float, now: float) -> None:
        self.capacity = float(max(1, capacity))
        self.refill_per_sec = refill_per_sec
        self.tokens = self.capacity
        self.last_refill = now

    def sync_limit(self, capacity: int, now: float) -> None:
        self._refill(now)
        new_cap = float(max(1, capacity))
        if new_cap != self.capacity:
            self.capacity = new_cap
            self.refill_per_sec = new_cap / 60.0
            self.tokens = min(self.tokens, self.capacity)

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self.last_refill)
        if elapsed > 0:
            self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_per_sec)
            self.last_refill = now

    def check_and_consume(self, now: float, cost: float = 1.0) -> tuple[bool, int, float]:
        self._refill(now)
        if self.tokens >= cost:
            self.tokens -= cost
            return True, int(self.tokens), 0.0
        deficit = cost - self.tokens
        retry_after = deficit / self.refill_per_sec if self.refill_per_sec > 0 else 60.0
        return False, 0, retry_after


class _SlidingTokenWindow:
    def __init__(self, window_seconds: float = 60.0) -> None:
        self.window_seconds = window_seconds
        self.events: deque[tuple[float, int]] = deque()
        self.total: int = 0

    def _evict(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self.events and self.events[0][0] <= cutoff:
            _, count = self.events.popleft()
            self.total -= count

    def remaining(self, limit: int, now: float) -> int:
        self._evict(now)
        return max(0, limit - self.total)

    def can_admit(self, limit: int, estimated_tokens: int, now: float) -> tuple[bool, int, float]:
        self._evict(now)
        if limit <= 0:
            return True, 0, 0.0
        if self.total + estimated_tokens <= limit:
            return True, limit - self.total, 0.0
        # Compute wait until enough tokens expire
        needed = (self.total + estimated_tokens) - limit
        freed = 0
        retry_after = self.window_seconds
        for ts, count in self.events:
            freed += count
            if freed >= needed:
                retry_after = max(0.1, (ts + self.window_seconds) - now)
                break
        return False, max(0, limit - self.total), retry_after

    def record(self, tokens: int, now: float) -> None:
        if tokens <= 0:
            return
        self._evict(now)
        self.events.append((now, tokens))
        self.total += tokens


class TenantRateLimiter:
    """Thread-safe RPM (Token Bucket) + TPM (Sliding Window) limiter per tenant."""

    def __init__(self, clock: Any = None) -> None:
        self._clock = clock if clock is not None else time.monotonic
        self._lock = threading.Lock()
        self._rpm_buckets: dict[str, _TokenBucket] = {}
        self._tpm_windows: dict[str, _SlidingTokenWindow] = {}

    def _now(self) -> float:
        return float(self._clock())

    def acquire(
        self,
        tenant_id: str,
        rpm_limit: int,
        tpm_limit: int,
        estimated_tokens: int = 0,
    ) -> RateLimitDecision:
        """Attempt to admit a request for `tenant_id` under RPM and TPM quotas."""
        with self._lock:
            now = self._now()
            window = self._tpm_windows.setdefault(tenant_id, _SlidingTokenWindow(60.0))

            # Check TPM before consuming RPM token so rejected TPM requests don't burn RPM
            tpm_ok, tpm_rem, tpm_retry = window.can_admit(tpm_limit, estimated_tokens, now)
            if not tpm_ok:
                bucket = self._rpm_buckets.get(tenant_id)
                rpm_rem = int(bucket.tokens) if bucket is not None else rpm_limit
                return RateLimitDecision(
                    allowed=False,
                    rpm_limit=rpm_limit,
                    rpm_remaining=rpm_rem,
                    tpm_limit=tpm_limit,
                    tpm_remaining=tpm_rem,
                    retry_after_seconds=tpm_retry,
                    reason=f"TPM quota exceeded ({tpm_limit} tokens/min)",
                )

            if rpm_limit > 0:
                bucket = self._rpm_buckets.get(tenant_id)
                if bucket is None:
                    bucket = _TokenBucket(rpm_limit, rpm_limit / 60.0, now)
                    self._rpm_buckets[tenant_id] = bucket
                else:
                    bucket.sync_limit(rpm_limit, now)
                rpm_ok, rpm_rem, rpm_retry = bucket.check_and_consume(now)
                if not rpm_ok:
                    return RateLimitDecision(
                        allowed=False,
                        rpm_limit=rpm_limit,
                        rpm_remaining=0,
                        tpm_limit=tpm_limit,
                        tpm_remaining=tpm_rem,
                        retry_after_seconds=rpm_retry,
                        reason=f"RPM quota exceeded ({rpm_limit} requests/min)",
                    )
            else:
                rpm_rem = 0

            if estimated_tokens > 0:
                window.record(estimated_tokens, now)

            return RateLimitDecision(
                allowed=True,
                rpm_limit=rpm_limit,
                rpm_remaining=rpm_rem,
                tpm_limit=tpm_limit,
                tpm_remaining=window.remaining(tpm_limit, now),
            )

    def record_actual_tokens(
        self,
        tenant_id: str,
        actual_tokens: int,
        already_reserved: int = 0,
    ) -> None:
        """Record any delta between actual completion tokens and pre-reserved estimate."""
        delta = actual_tokens - already_reserved
        if delta <= 0:
            return
        with self._lock:
            now = self._now()
            window = self._tpm_windows.setdefault(tenant_id, _SlidingTokenWindow(60.0))
            window.record(delta, now)
