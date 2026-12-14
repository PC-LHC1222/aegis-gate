"""Normalized deterministic response cache with LRU eviction, TTL, and optional SQLite backing."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from aegis_gate.models import CacheConfig
from aegis_gate.storage import GovernanceStore


def compute_cache_key(endpoint: str, payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 key for a normalized inference request."""
    canonical = {
        "endpoint": endpoint,
        "model": payload.get("model"),
        "messages": payload.get("messages"),
        "system": payload.get("system"),
        "input": payload.get("input"),
        "temperature": payload.get("temperature", 1.0),
        "top_p": payload.get("top_p"),
        "max_tokens": payload.get("max_tokens"),
        "response_format": payload.get("response_format"),
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class ResponseCache:
    """Thread-safe LRU + TTL response cache with optional SQLite WAL persistence."""

    def __init__(
        self,
        config: CacheConfig,
        store: GovernanceStore | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._cfg = config
        self._store = store if config.persist_sqlite else None
        self._clock = clock if clock is not None else time.time
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
        self.hits: int = 0
        self.misses: int = 0

    def is_cacheable(self, payload: dict[str, Any]) -> bool:
        """Non-streaming deterministic/standard requests are eligible for caching."""
        if not self._cfg.enabled:
            return False
        return not bool(payload.get("stream", False))

    def get(self, key: str) -> dict[str, Any] | None:
        if not self._cfg.enabled:
            return None
        now = self._clock()
        with self._lock:
            item = self._entries.get(key)
            if item is not None:
                expires_at, data = item
                if expires_at > now:
                    self._entries.move_to_end(key)
                    self.hits += 1
                    return data
                del self._entries[key]

        if self._store is not None:
            persisted = self._store.cache_get(key, now=now)
            if persisted is not None:
                with self._lock:
                    self._put_memory(key, persisted, now + self._cfg.ttl_seconds)
                    self.hits += 1
                return persisted

        with self._lock:
            self.misses += 1
        return None

    def _put_memory(self, key: str, value: dict[str, Any], expires_at: float) -> None:
        self._entries[key] = (expires_at, value)
        self._entries.move_to_end(key)
        while len(self._entries) > self._cfg.max_entries:
            self._entries.popitem(last=False)

    def put(self, key: str, value: dict[str, Any]) -> None:
        if not self._cfg.enabled:
            return
        expires_at = self._clock() + self._cfg.ttl_seconds
        with self._lock:
            self._put_memory(key, value, expires_at)
        if self._store is not None:
            self._store.cache_put(key, value, expires_at)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self.hits + self.misses
            return {
                "enabled": self._cfg.enabled,
                "size": len(self._entries),
                "max_entries": self._cfg.max_entries,
                "hits": self.hits,
                "misses": self.misses,
                "hit_rate": round(self.hits / total, 4) if total else 0.0,
            }
