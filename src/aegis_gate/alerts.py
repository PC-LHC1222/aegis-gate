"""Async HMAC-SHA256 signed webhook alerting with cooldown deduplication."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any

from aegis_gate.http_client import http_request
from aegis_gate.models import WebhookAlertConfig


@dataclass(frozen=True)
class AlertDelivery:
    """Record of an emitted governance alert and its delivery status."""

    timestamp: float
    event_type: str
    dedupe_key: str
    delivered: bool
    status_code: int | None
    payload: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp": self.timestamp,
            "event_type": self.event_type,
            "dedupe_key": self.dedupe_key,
            "delivered": self.delivered,
            "status_code": self.status_code,
            "payload": self.payload,
        }


def sign_webhook_payload(secret: str, body: bytes) -> str:
    """Compute `sha256=<hex>` HMAC signature for webhook verification."""
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


class AlertDispatcher:
    """Non-blocking webhook dispatcher with per-key cooldown suppression."""

    def __init__(self, config: WebhookAlertConfig) -> None:
        self._cfg = config
        self._lock = threading.Lock()
        self._last_sent: dict[str, float] = {}
        self._history: deque[AlertDelivery] = deque(maxlen=200)
        self._pending_tasks: set[asyncio.Task[None]] = set()

    def reconfigure(self, config: WebhookAlertConfig) -> None:
        with self._lock:
            self._cfg = config

    def should_emit(self, event_type: str, dedupe_key: str) -> bool:
        with self._lock:
            if not self._cfg.enabled or not self._cfg.url:
                return False
            if self._cfg.events and event_type not in self._cfg.events:
                return False
            now = time.monotonic()
            last = self._last_sent.get(dedupe_key)
            if last is not None and (now - last) < self._cfg.cooldown_seconds:
                return False
            self._last_sent[dedupe_key] = now
            return True

    async def send_now(
        self,
        event_type: str,
        dedupe_key: str,
        payload: dict[str, Any],
    ) -> AlertDelivery | None:
        """Deliver an alert webhook immediately (awaits HTTP response)."""
        if not self.should_emit(event_type, dedupe_key):
            return None

        envelope = {
            "event": event_type,
            "timestamp": time.time(),
            "data": payload,
        }
        body = json.dumps(envelope, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "X-Aegis-Event": event_type,
        }
        if self._cfg.secret:
            headers["X-Aegis-Signature-256"] = sign_webhook_payload(self._cfg.secret, body)

        delivered = False
        status_code: int | None = None
        try:
            resp = await http_request(
                "POST",
                self._cfg.url,
                headers=headers,
                body=body,
                timeout=self._cfg.timeout_seconds,
            )
            status_code = resp.status_code
            delivered = 200 <= resp.status_code < 300
        except Exception:
            delivered = False

        record = AlertDelivery(
            timestamp=time.time(),
            event_type=event_type,
            dedupe_key=dedupe_key,
            delivered=delivered,
            status_code=status_code,
            payload=payload,
        )
        with self._lock:
            self._history.appendleft(record)
        return record

    def emit_background(
        self,
        event_type: str,
        dedupe_key: str,
        payload: dict[str, Any],
    ) -> None:
        """Schedule non-blocking alert delivery on the running asyncio event loop."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self._safe_send(event_type, dedupe_key, payload))
        self._pending_tasks.add(task)
        task.add_done_callback(self._pending_tasks.discard)

    async def _safe_send(self, event_type: str, dedupe_key: str, payload: dict[str, Any]) -> None:
        await self.send_now(event_type, dedupe_key, payload)

    async def flush(self) -> None:
        """Wait for any in-flight background webhook tasks to finish."""
        if self._pending_tasks:
            await asyncio.gather(*list(self._pending_tasks), return_exceptions=True)

    def recent_deliveries(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            return [item.to_dict() for item in list(self._history)[:limit]]
