"""Normalized exact + semantic cosine-similarity response cache with LRU eviction and TTL."""

from __future__ import annotations

import hashlib
import json
import math
import re
import threading
import time
import unicodedata
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from aegis_gate.models import CacheConfig
from aegis_gate.storage import GovernanceStore

# Matches CJK (Han, Hiragana, Katakana, Hangul) runs that lack whitespace word boundaries
_CJK_RANGE = r"\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uac00-\ud7af"
_CJK_RUN_RE = re.compile(f"[{_CJK_RANGE}]+")
_NON_CJK_WORD_RE = re.compile(rf"[^\W_{_CJK_RANGE}]+", re.UNICODE)


def compute_cache_key(endpoint: str, payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 key for a normalized inference request."""
    canonical = {
        "endpoint": endpoint,
        "model": payload.get("model"),
        "messages": payload.get("messages"),
        "system": payload.get("system"),
        "instructions": payload.get("instructions"),
        "input": payload.get("input"),
        "temperature": payload.get("temperature", 1.0),
        "top_p": payload.get("top_p"),
        "max_tokens": payload.get("max_tokens", payload.get("max_output_tokens")),
        "response_format": payload.get("response_format"),
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def extract_prompt_text(payload: dict[str, Any]) -> str:
    """Extract normalized textual prompt content for semantic similarity indexing."""
    parts: list[str] = []
    if isinstance(payload.get("instructions"), str):
        parts.append(payload["instructions"])
    if isinstance(payload.get("system"), str):
        parts.append(payload["system"])
    messages = payload.get("messages")
    if isinstance(messages, list):
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            content = msg.get("content")
            if isinstance(content, str):
                parts.append(content)
            elif isinstance(content, list):
                for item in content:
                    if isinstance(item, dict) and isinstance(item.get("text"), str):
                        parts.append(item["text"])
    inp = payload.get("input")
    if isinstance(inp, str):
        parts.append(inp)
    elif isinstance(inp, list):
        for item in inp:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                item_content = item.get("content")
                if isinstance(item_content, str):
                    parts.append(item_content)
                elif isinstance(item_content, list):
                    for part in item_content:
                        if isinstance(part, dict) and isinstance(part.get("text"), str):
                            parts.append(part["text"])
    return " ".join(parts).strip().lower()


def embed_ngram_vector(text: str) -> dict[str, float]:
    """Compute an L2-normalized sparse Unicode word + character n-gram vector (zero dependencies).

    Handles both whitespace-delimited scripts (Latin, Cyrillic, etc.) and CJK ideographic/syllabic
    scripts (Chinese, Japanese, Korean) using character unigrams, bigrams, and trigrams.
    """
    if not text:
        return {}
    normalized = unicodedata.normalize("NFKC", text).lower()
    counts: dict[str, float] = {}

    words = _NON_CJK_WORD_RE.findall(normalized)
    for w in words:
        key = f"w:{w}"
        counts[key] = counts.get(key, 0.0) + 2.0
    compact = " ".join(words)
    if len(compact) >= 3:
        for i in range(len(compact) - 2):
            ckey = f"c:{compact[i : i + 3]}"
            counts[ckey] = counts.get(ckey, 0.0) + 1.0

    for run in _CJK_RUN_RE.findall(normalized):
        for ch in run:
            ukey = f"u:{ch}"
            counts[ukey] = counts.get(ukey, 0.0) + 1.5
        if len(run) >= 2:
            for i in range(len(run) - 1):
                bkey = f"b:{run[i : i + 2]}"
                counts[bkey] = counts.get(bkey, 0.0) + 2.0
        if len(run) >= 3:
            for i in range(len(run) - 2):
                tkey = f"t:{run[i : i + 3]}"
                counts[tkey] = counts.get(tkey, 0.0) + 1.0

    norm = math.sqrt(sum(v * v for v in counts.values()))
    if norm <= 0.0:
        return {}
    return {k: v / norm for k, v in counts.items()}


def cosine_similarity(vec_a: dict[str, float], vec_b: dict[str, float]) -> float:
    """Compute cosine similarity between two L2-normalized sparse vectors."""
    if not vec_a or not vec_b:
        return 0.0
    if len(vec_a) > len(vec_b):
        vec_a, vec_b = vec_b, vec_a
    return sum(val * vec_b[k] for k, val in vec_a.items() if k in vec_b)


class ResponseCache:
    """Thread-safe LRU + TTL response cache with optional semantic similarity & SQLite backing."""

    def __init__(
        self,
        config: CacheConfig,
        store: GovernanceStore | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._cfg = config
        self._backing_store = store
        self._store = store if config.persist_sqlite else None
        self._clock = clock if clock is not None else time.time
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
        # key -> (expires_at, scope_tuple, sparse_vector)
        self._semantic_index: dict[str, tuple[float, tuple[str, str], dict[str, float]]] = {}
        self.hits: int = 0
        self.semantic_hits: int = 0
        self.misses: int = 0

    def is_cacheable(self, payload: dict[str, Any]) -> bool:
        """Non-streaming requests are eligible for caching."""
        if not self._cfg.enabled:
            return False
        return not bool(payload.get("stream", False))

    def get(self, key: str) -> dict[str, Any] | None:
        """Exact-key lookup (preserves v0.1/v0.5 API)."""
        hit_type, _, data = self.lookup(key)
        return data if hit_type != "MISS" else None

    def lookup(
        self,
        key: str,
        *,
        endpoint: str = "",
        payload: dict[str, Any] | None = None,
    ) -> tuple[str, float, dict[str, Any] | None]:
        """Lookup exact match first, then optional semantic similarity match.

        Returns `(status, score, data)` where status is `"HIT"`, `"SEMANTIC_HIT"`, or `"MISS"`.
        """
        if not self._cfg.enabled:
            return "MISS", 0.0, None
        now = self._clock()
        with self._lock:
            item = self._entries.get(key)
            if item is not None:
                expires_at, data = item
                if expires_at > now:
                    self._entries.move_to_end(key)
                    self.hits += 1
                    return "HIT", 1.0, data
                del self._entries[key]
                self._semantic_index.pop(key, None)

        if self._store is not None:
            persisted = self._store.cache_get(key, now=now)
            if persisted is not None:
                with self._lock:
                    self._put_memory(key, persisted, now + self._cfg.ttl_seconds)
                    self.hits += 1
                return "HIT", 1.0, persisted

        # Semantic similarity fallback
        if self._cfg.semantic_enabled and payload is not None:
            prompt_text = extract_prompt_text(payload)
            query_vec = embed_ngram_vector(prompt_text)
            scope = (endpoint, str(payload.get("model", "")))
            best_key: str | None = None
            best_score = 0.0
            with self._lock:
                expired_keys: list[str] = []
                for cand_key, (exp, cand_scope, cand_vec) in self._semantic_index.items():
                    if exp <= now:
                        expired_keys.append(cand_key)
                        continue
                    if cand_scope != scope:
                        continue
                    score = cosine_similarity(query_vec, cand_vec)
                    if score >= self._cfg.semantic_threshold and score > best_score:
                        best_score = score
                        best_key = cand_key
                for ek in expired_keys:
                    self._semantic_index.pop(ek, None)
                    self._entries.pop(ek, None)
                if best_key is not None and best_key in self._entries:
                    self._entries.move_to_end(best_key)
                    self.semantic_hits += 1
                    return "SEMANTIC_HIT", round(best_score, 4), self._entries[best_key][1]

        with self._lock:
            self.misses += 1
        return "MISS", 0.0, None

    def _put_memory(self, key: str, value: dict[str, Any], expires_at: float) -> None:
        self._entries[key] = (expires_at, value)
        self._entries.move_to_end(key)
        while len(self._entries) > self._cfg.max_entries:
            evicted_key, _ = self._entries.popitem(last=False)
            self._semantic_index.pop(evicted_key, None)

    def put(
        self,
        key: str,
        value: dict[str, Any],
        *,
        endpoint: str = "",
        payload: dict[str, Any] | None = None,
    ) -> None:
        if not self._cfg.enabled:
            return
        expires_at = self._clock() + self._cfg.ttl_seconds
        with self._lock:
            self._put_memory(key, value, expires_at)
            if self._cfg.semantic_enabled and payload is not None:
                vec = embed_ngram_vector(extract_prompt_text(payload))
                if vec:
                    scope = (endpoint, str(payload.get("model", "")))
                    self._semantic_index[key] = (expires_at, scope, vec)
        if self._store is not None:
            self._store.cache_put(key, value, expires_at)

    def reconfigure(self, config: CacheConfig, store: GovernanceStore | None = None) -> None:
        """Hot-reload cache settings without dropping active in-memory entries unnecessarily."""
        with self._lock:
            self._cfg = config
            if store is not None:
                self._backing_store = store
            self._store = self._backing_store if config.persist_sqlite else None
            if not config.semantic_enabled:
                self._semantic_index.clear()
            while len(self._entries) > config.max_entries:
                evicted_key, _ = self._entries.popitem(last=False)
                self._semantic_index.pop(evicted_key, None)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._semantic_index.clear()

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total_hits = self.hits + self.semantic_hits
            total = total_hits + self.misses
            return {
                "enabled": self._cfg.enabled,
                "ttl_seconds": self._cfg.ttl_seconds,
                "semantic_enabled": self._cfg.semantic_enabled,
                "semantic_threshold": self._cfg.semantic_threshold,
                "size": len(self._entries),
                "max_entries": self._cfg.max_entries,
                "hits": self.hits,
                "semantic_hits": self.semantic_hits,
                "misses": self.misses,
                "hit_rate": round(total_hits / total, 4) if total else 0.0,
            }
