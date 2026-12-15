"""Durable SQLite WAL governance store for tenants, virtual keys, budgets, and audit logs."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import json
import secrets
import sqlite3
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from aegis_gate.models import AuditEvent, KeyScope, Tenant, UsageRecord, VirtualKey


def _hash_secret(raw_key: str, salt: str) -> str:
    return hashlib.sha256(f"{salt}:{raw_key}".encode()).hexdigest()


def _day_start_utc(now: float) -> float:
    dt = datetime.fromtimestamp(now, tz=UTC)
    return datetime(dt.year, dt.month, dt.day, tzinfo=UTC).timestamp()


def _month_start_utc(now: float) -> float:
    dt = datetime.fromtimestamp(now, tz=UTC)
    return datetime(dt.year, dt.month, 1, tzinfo=UTC).timestamp()


class GovernanceStore:
    """Thread-safe SQLite WAL persistence layer for multi-tenant governance and cost ledgers."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        *,
        last_used_debounce_seconds: float = 60.0,
    ) -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._closed = False
        # reservation_id -> (tenant_id, reserved_usd, timestamp)
        self._reservations: dict[str, tuple[str, float, float]] = {}
        # Async batched write queues & last_used_at debounce state
        self._last_used_debounce_seconds = max(0.0, last_used_debounce_seconds)
        self._last_used_persisted: dict[str, float] = {}
        self._pending_usage: list[UsageRecord] = []
        self._pending_audits: list[AuditEvent] = []
        self._pending_touches: dict[str, float] = {}
        self._flush_task: asyncio.Task[None] | None = None
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS tenants (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL UNIQUE,
                    rpm_limit INTEGER NOT NULL,
                    tpm_limit INTEGER NOT NULL,
                    daily_budget_usd REAL NOT NULL,
                    monthly_budget_usd REAL NOT NULL,
                    allowed_models TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    created_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS virtual_keys (
                    id TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    key_prefix TEXT NOT NULL,
                    key_salt TEXT NOT NULL,
                    key_hash TEXT NOT NULL UNIQUE,
                    scopes TEXT NOT NULL,
                    revoked INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    last_used_at REAL,
                    FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_vkeys_prefix ON virtual_keys(key_prefix);

                CREATE TABLE IF NOT EXISTS usage_ledger (
                    id TEXT PRIMARY KEY,
                    timestamp REAL NOT NULL,
                    trace_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    key_id TEXT NOT NULL,
                    upstream TEXT NOT NULL,
                    model TEXT NOT NULL,
                    prompt_tokens INTEGER NOT NULL,
                    completion_tokens INTEGER NOT NULL,
                    total_tokens INTEGER NOT NULL,
                    cost_usd REAL NOT NULL,
                    latency_ms REAL NOT NULL,
                    status_code INTEGER NOT NULL,
                    cached INTEGER NOT NULL DEFAULT 0,
                    streamed INTEGER NOT NULL DEFAULT 0
                );

                CREATE INDEX IF NOT EXISTS idx_usage_tenant_ts ON usage_ledger(tenant_id, timestamp);

                CREATE TABLE IF NOT EXISTS audit_events (
                    id TEXT PRIMARY KEY,
                    timestamp REAL NOT NULL,
                    trace_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    details TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_events(timestamp DESC);

                CREATE TABLE IF NOT EXISTS response_cache (
                    cache_key TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    expires_at REAL NOT NULL
                );
                """
            )
            self._conn.commit()

    def flush_pending_writes(self) -> int:
        """Atomically flush queued usage, audit, and debounced last_used_at writes in one txn."""
        with self._lock:
            if self._closed:
                return 0
            usage_batch = self._pending_usage
            audit_batch = self._pending_audits
            touch_batch = self._pending_touches
            total = len(usage_batch) + len(audit_batch) + len(touch_batch)
            if total == 0:
                return 0

            if usage_batch:
                self._conn.executemany(
                    """
                    INSERT INTO usage_ledger (
                        id, timestamp, trace_id, tenant_id, key_id, upstream, model,
                        prompt_tokens, completion_tokens, total_tokens, cost_usd,
                        latency_ms, status_code, cached, streamed
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            r.id,
                            r.timestamp,
                            r.trace_id,
                            r.tenant_id,
                            r.key_id,
                            r.upstream,
                            r.model,
                            r.prompt_tokens,
                            r.completion_tokens,
                            r.total_tokens,
                            r.cost_usd,
                            r.latency_ms,
                            r.status_code,
                            1 if r.cached else 0,
                            1 if r.streamed else 0,
                        )
                        for r in usage_batch
                    ],
                )
            if audit_batch:
                self._conn.executemany(
                    """
                    INSERT INTO audit_events (
                        id, timestamp, trace_id, tenant_id, event_type, severity, details
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            e.id,
                            e.timestamp,
                            e.trace_id,
                            e.tenant_id,
                            e.event_type,
                            e.severity,
                            json.dumps(e.details),
                        )
                        for e in audit_batch
                    ],
                )
            if touch_batch:
                self._conn.executemany(
                    "UPDATE virtual_keys SET last_used_at = ? WHERE id = ?",
                    [(ts, kid) for kid, ts in touch_batch.items()],
                )
            self._conn.commit()
            self._pending_usage = []
            self._pending_audits = []
            self._pending_touches = {}
            return total

    def _has_pending_writes(self) -> bool:
        with self._lock:
            return bool(self._pending_usage or self._pending_audits or self._pending_touches)

    def _schedule_async_flush(self) -> None:
        if self._closed:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if self._flush_task is None or self._flush_task.done():
            self._flush_task = loop.create_task(self._run_async_flush())

    async def _run_async_flush(self) -> None:
        # Yield once to let concurrent same-tick completions coalesce into a single SQLite batch
        await asyncio.sleep(0)
        while not self._closed and self._has_pending_writes():
            await asyncio.to_thread(self.flush_pending_writes)

    async def drain_async(self) -> int:
        """Await in-flight background SQLite flush tasks and drain any remaining queued writes."""
        if self._flush_task is not None and not self._flush_task.done():
            with contextlib.suppress(Exception):
                await self._flush_task
        self._flush_task = None
        if self._closed:
            return 0
        return await asyncio.to_thread(self.flush_pending_writes)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            with contextlib.suppress(sqlite3.Error):
                self.flush_pending_writes()
            self._closed = True
            self._conn.close()

    # --- Tenants ---

    def create_tenant(
        self,
        name: str,
        rpm_limit: int = 60,
        tpm_limit: int = 120_000,
        daily_budget_usd: float = 50.0,
        monthly_budget_usd: float = 1000.0,
        allowed_models: tuple[str, ...] = ("*",),
        tenant_id: str | None = None,
    ) -> Tenant:
        tid = tenant_id or f"ten_{uuid.uuid4().hex[:12]}"
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO tenants (
                    id, name, rpm_limit, tpm_limit, daily_budget_usd,
                    monthly_budget_usd, allowed_models, enabled, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
                """,
                (
                    tid,
                    name,
                    rpm_limit,
                    tpm_limit,
                    daily_budget_usd,
                    monthly_budget_usd,
                    json.dumps(list(allowed_models)),
                    now,
                ),
            )
            self._conn.commit()
        return Tenant(
            id=tid,
            name=name,
            rpm_limit=rpm_limit,
            tpm_limit=tpm_limit,
            daily_budget_usd=daily_budget_usd,
            monthly_budget_usd=monthly_budget_usd,
            allowed_models=allowed_models,
            enabled=True,
            created_at=now,
        )

    def _row_to_tenant(self, row: sqlite3.Row) -> Tenant:
        return Tenant(
            id=str(row["id"]),
            name=str(row["name"]),
            rpm_limit=int(row["rpm_limit"]),
            tpm_limit=int(row["tpm_limit"]),
            daily_budget_usd=float(row["daily_budget_usd"]),
            monthly_budget_usd=float(row["monthly_budget_usd"]),
            allowed_models=tuple(json.loads(str(row["allowed_models"]))),
            enabled=bool(row["enabled"]),
            created_at=float(row["created_at"]),
        )

    def get_tenant(self, tenant_id: str) -> Tenant | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM tenants WHERE id = ?", (tenant_id,)).fetchone()
        return self._row_to_tenant(row) if row is not None else None

    def get_tenant_by_name(self, name: str) -> Tenant | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM tenants WHERE name = ?", (name,)).fetchone()
        return self._row_to_tenant(row) if row is not None else None

    def list_tenants(self) -> list[Tenant]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM tenants ORDER BY created_at DESC").fetchall()
        return [self._row_to_tenant(r) for r in rows]

    def update_tenant(
        self,
        tenant_id: str,
        *,
        rpm_limit: int | None = None,
        tpm_limit: int | None = None,
        daily_budget_usd: float | None = None,
        monthly_budget_usd: float | None = None,
        allowed_models: tuple[str, ...] | None = None,
        enabled: bool | None = None,
    ) -> Tenant | None:
        current = self.get_tenant(tenant_id)
        if current is None:
            return None
        new_rpm = current.rpm_limit if rpm_limit is None else rpm_limit
        new_tpm = current.tpm_limit if tpm_limit is None else tpm_limit
        new_daily = current.daily_budget_usd if daily_budget_usd is None else daily_budget_usd
        new_monthly = (
            current.monthly_budget_usd if monthly_budget_usd is None else monthly_budget_usd
        )
        new_models = current.allowed_models if allowed_models is None else allowed_models
        new_enabled = current.enabled if enabled is None else enabled
        with self._lock:
            self._conn.execute(
                """
                UPDATE tenants
                SET rpm_limit = ?, tpm_limit = ?, daily_budget_usd = ?,
                    monthly_budget_usd = ?, allowed_models = ?, enabled = ?
                WHERE id = ?
                """,
                (
                    new_rpm,
                    new_tpm,
                    new_daily,
                    new_monthly,
                    json.dumps(list(new_models)),
                    1 if new_enabled else 0,
                    tenant_id,
                ),
            )
            self._conn.commit()
        return self.get_tenant(tenant_id)

    # --- Virtual Keys ---

    def create_virtual_key(
        self,
        tenant_id: str,
        name: str,
        scopes: tuple[KeyScope, ...] = (KeyScope.INFERENCE,),
    ) -> tuple[VirtualKey, str]:
        """Issue a new virtual key, storing only its salted SHA-256 hash.

        Returns `(VirtualKey, plaintext_secret)` — the plaintext is shown once.
        """
        if self.get_tenant(tenant_id) is None:
            raise ValueError(f"Tenant '{tenant_id}' does not exist")
        key_id = f"key_{uuid.uuid4().hex[:12]}"
        prefix = f"ag_{secrets.token_hex(4)}"
        raw_secret = f"{prefix}_{secrets.token_urlsafe(24)}"
        salt = secrets.token_hex(16)
        digest = _hash_secret(raw_secret, salt)
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO virtual_keys (
                    id, tenant_id, name, key_prefix, key_salt, key_hash,
                    scopes, revoked, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)
                """,
                (
                    key_id,
                    tenant_id,
                    name,
                    prefix,
                    salt,
                    digest,
                    json.dumps([s.value for s in scopes]),
                    now,
                ),
            )
            self._conn.commit()
        vk = VirtualKey(
            id=key_id,
            tenant_id=tenant_id,
            name=name,
            key_prefix=prefix,
            scopes=scopes,
            revoked=False,
            created_at=now,
            last_used_at=None,
        )
        return vk, raw_secret

    def _row_to_vkey(self, row: sqlite3.Row) -> VirtualKey:
        return VirtualKey(
            id=str(row["id"]),
            tenant_id=str(row["tenant_id"]),
            name=str(row["name"]),
            key_prefix=str(row["key_prefix"]),
            scopes=tuple(KeyScope(s) for s in json.loads(str(row["scopes"]))),
            revoked=bool(row["revoked"]),
            created_at=float(row["created_at"]),
            last_used_at=float(row["last_used_at"]) if row["last_used_at"] is not None else None,
        )

    def authenticate_key(
        self, raw_key: str, *, update_last_used: bool = True, now: float | None = None
    ) -> tuple[VirtualKey, Tenant] | None:
        """Constant-time verification of a virtual API key with debounced `last_used_at`."""
        parts = raw_key.split("_", 2)
        if len(parts) < 3 or parts[0] != "ag":
            return None
        prefix = f"{parts[0]}_{parts[1]}"
        ts = time.time() if now is None else now
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM virtual_keys WHERE key_prefix = ?", (prefix,)
            ).fetchall()
            for row in rows:
                expected = str(row["key_hash"])
                actual = _hash_secret(raw_key, str(row["key_salt"]))
                if hmac.compare_digest(expected, actual):
                    vk = self._row_to_vkey(row)
                    if vk.revoked:
                        return None
                    tenant = self.get_tenant(vk.tenant_id)
                    if tenant is None or not tenant.enabled:
                        return None
                    if update_last_used:
                        last_ts = self._last_used_persisted.get(vk.id, vk.last_used_at or 0.0)
                        if (ts - last_ts) >= self._last_used_debounce_seconds:
                            self._conn.execute(
                                "UPDATE virtual_keys SET last_used_at = ? WHERE id = ?",
                                (ts, vk.id),
                            )
                            self._conn.commit()
                            self._last_used_persisted[vk.id] = ts
                    return vk, tenant
        return None

    async def authenticate_key_async(
        self, raw_key: str, *, now: float | None = None
    ) -> tuple[VirtualKey, Tenant] | None:
        """Non-blocking key verification offloading SQLite reads & debounced last_used_at writes."""
        ts = time.time() if now is None else now
        auth_pair = await asyncio.to_thread(
            self.authenticate_key, raw_key, update_last_used=False, now=ts
        )
        if auth_pair is None:
            return None
        vk, _ = auth_pair
        should_flush = False
        with self._lock:
            last_ts = self._last_used_persisted.get(vk.id, vk.last_used_at or 0.0)
            if (ts - last_ts) >= self._last_used_debounce_seconds:
                self._pending_touches[vk.id] = ts
                self._last_used_persisted[vk.id] = ts
                should_flush = True
        if should_flush:
            self._schedule_async_flush()
        return auth_pair

    def list_virtual_keys(self, tenant_id: str | None = None) -> list[VirtualKey]:
        with self._lock:
            self.flush_pending_writes()
            if tenant_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM virtual_keys WHERE tenant_id = ? ORDER BY created_at DESC",
                    (tenant_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM virtual_keys ORDER BY created_at DESC"
                ).fetchall()
        return [self._row_to_vkey(r) for r in rows]

    def revoke_virtual_key(self, key_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("UPDATE virtual_keys SET revoked = 1 WHERE id = ?", (key_id,))
            self._conn.commit()
            return cur.rowcount > 0

    # --- Usage & Budget Ledger ---

    def _insert_usage_locked(self, record: UsageRecord) -> None:
        self._conn.execute(
            """
            INSERT INTO usage_ledger (
                id, timestamp, trace_id, tenant_id, key_id, upstream, model,
                prompt_tokens, completion_tokens, total_tokens, cost_usd,
                latency_ms, status_code, cached, streamed
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record.id,
                record.timestamp,
                record.trace_id,
                record.tenant_id,
                record.key_id,
                record.upstream,
                record.model,
                record.prompt_tokens,
                record.completion_tokens,
                record.total_tokens,
                record.cost_usd,
                record.latency_ms,
                record.status_code,
                1 if record.cached else 0,
                1 if record.streamed else 0,
            ),
        )
        self._conn.commit()

    def record_usage(self, record: UsageRecord) -> None:
        with self._lock:
            self._insert_usage_locked(record)

    def _get_reserved_spend_locked(self, tenant_id: str, now: float) -> tuple[float, float]:
        day_start = _day_start_utc(now)
        month_start = _month_start_utc(now)
        daily_res = 0.0
        monthly_res = 0.0
        for r_tenant, amount, r_ts in self._reservations.values():
            if r_tenant != tenant_id:
                continue
            if r_ts >= day_start:
                daily_res += amount
            if r_ts >= month_start:
                monthly_res += amount
        return daily_res, monthly_res

    def _get_pending_usage_spend_locked(self, tenant_id: str, now: float) -> tuple[float, float]:
        day_start = _day_start_utc(now)
        month_start = _month_start_utc(now)
        daily_p = 0.0
        monthly_p = 0.0
        for rec in self._pending_usage:
            if rec.tenant_id != tenant_id:
                continue
            if rec.timestamp >= day_start:
                daily_p += rec.cost_usd
            if rec.timestamp >= month_start:
                monthly_p += rec.cost_usd
        return daily_p, monthly_p

    def get_tenant_spend(self, tenant_id: str, now: float | None = None) -> tuple[float, float]:
        """Return `(daily_spend_usd, monthly_spend_usd)` for `tenant_id` (committed + queued)."""
        ts = time.time() if now is None else now
        day_start = _day_start_utc(ts)
        month_start = _month_start_utc(ts)
        with self._lock:
            daily = self._conn.execute(
                "SELECT COALESCE(SUM(cost_usd), 0.0) FROM usage_ledger "
                "WHERE tenant_id = ? AND timestamp >= ?",
                (tenant_id, day_start),
            ).fetchone()[0]
            monthly = self._conn.execute(
                "SELECT COALESCE(SUM(cost_usd), 0.0) FROM usage_ledger "
                "WHERE tenant_id = ? AND timestamp >= ?",
                (tenant_id, month_start),
            ).fetchone()[0]
            p_daily, p_monthly = self._get_pending_usage_spend_locked(tenant_id, ts)
        return float(daily) + p_daily, float(monthly) + p_monthly

    def check_budget(
        self, tenant: Tenant, estimated_cost_usd: float = 0.0, now: float | None = None
    ) -> tuple[bool, str, float, float]:
        """Check whether tenant is within daily and monthly USD budgets (including active holds)."""
        ts = time.time() if now is None else now
        with self._lock:
            daily, monthly = self.get_tenant_spend(tenant.id, now=ts)
            res_daily, res_monthly = self._get_reserved_spend_locked(tenant.id, ts)
            eff_daily = daily + res_daily
            eff_monthly = monthly + res_monthly
        if (
            tenant.daily_budget_usd > 0
            and (eff_daily + estimated_cost_usd) > tenant.daily_budget_usd
        ):
            return (
                False,
                f"Daily budget exceeded (${eff_daily:.4f} / ${tenant.daily_budget_usd:.2f})",
                eff_daily,
                eff_monthly,
            )
        if (
            tenant.monthly_budget_usd > 0
            and (eff_monthly + estimated_cost_usd) > tenant.monthly_budget_usd
        ):
            return (
                False,
                f"Monthly budget exceeded (${eff_monthly:.4f} / ${tenant.monthly_budget_usd:.2f})",
                eff_daily,
                eff_monthly,
            )
        return True, "", eff_daily, eff_monthly

    def reserve_budget(
        self, tenant: Tenant, estimated_cost_usd: float = 0.0, now: float | None = None
    ) -> tuple[bool, str, str | None, float, float]:
        """Atomically verify budgets and place an in-flight USD hold to prevent TOCTOU overshoot."""
        ts = time.time() if now is None else now
        hold = max(0.0, estimated_cost_usd)
        with self._lock:
            daily, monthly = self.get_tenant_spend(tenant.id, now=ts)
            res_daily, res_monthly = self._get_reserved_spend_locked(tenant.id, ts)
            eff_daily = daily + res_daily
            eff_monthly = monthly + res_monthly
            if tenant.daily_budget_usd > 0 and (eff_daily + hold) > tenant.daily_budget_usd:
                return (
                    False,
                    f"Daily budget exceeded (${eff_daily:.4f} / ${tenant.daily_budget_usd:.2f})",
                    None,
                    eff_daily,
                    eff_monthly,
                )
            if tenant.monthly_budget_usd > 0 and (eff_monthly + hold) > tenant.monthly_budget_usd:
                return (
                    False,
                    f"Monthly budget exceeded (${eff_monthly:.4f} / ${tenant.monthly_budget_usd:.2f})",
                    None,
                    eff_daily,
                    eff_monthly,
                )
            res_id = f"res_{uuid.uuid4().hex[:12]}"
            self._reservations[res_id] = (tenant.id, hold, ts)
            return True, "", res_id, eff_daily, eff_monthly

    async def reserve_budget_async(
        self, tenant: Tenant, estimated_cost_usd: float = 0.0, now: float | None = None
    ) -> tuple[bool, str, str | None, float, float]:
        """Non-blocking wrapper around `reserve_budget` using `asyncio.to_thread`."""
        return await asyncio.to_thread(
            self.reserve_budget, tenant, estimated_cost_usd=estimated_cost_usd, now=now
        )

    def settle_budget(self, reservation_id: str | None, record: UsageRecord | None = None) -> None:
        """Atomically commit actual usage cost and release the corresponding in-flight hold."""
        with self._lock:
            if record is not None:
                self._insert_usage_locked(record)
            if reservation_id is not None:
                self._reservations.pop(reservation_id, None)

    def enqueue_settle_budget(
        self, reservation_id: str | None, record: UsageRecord | None = None
    ) -> None:
        """Non-blocking settle: move hold -> queued usage atomically and schedule async flush."""
        with self._lock:
            if record is not None:
                self._pending_usage.append(record)
            if reservation_id is not None:
                self._reservations.pop(reservation_id, None)
        if record is not None:
            self._schedule_async_flush()

    def release_budget(self, reservation_id: str | None) -> None:
        """Release an in-flight budget reservation without recording spend."""
        if reservation_id is None:
            return
        with self._lock:
            self._reservations.pop(reservation_id, None)

    def list_usage(self, tenant_id: str | None = None, limit: int = 100) -> list[UsageRecord]:
        with self._lock:
            self.flush_pending_writes()
            if tenant_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM usage_ledger WHERE tenant_id = ? "
                    "ORDER BY timestamp DESC LIMIT ?",
                    (tenant_id, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM usage_ledger ORDER BY timestamp DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [
            UsageRecord(
                id=str(r["id"]),
                timestamp=float(r["timestamp"]),
                trace_id=str(r["trace_id"]),
                tenant_id=str(r["tenant_id"]),
                key_id=str(r["key_id"]),
                upstream=str(r["upstream"]),
                model=str(r["model"]),
                prompt_tokens=int(r["prompt_tokens"]),
                completion_tokens=int(r["completion_tokens"]),
                total_tokens=int(r["total_tokens"]),
                cost_usd=float(r["cost_usd"]),
                latency_ms=float(r["latency_ms"]),
                status_code=int(r["status_code"]),
                cached=bool(r["cached"]),
                streamed=bool(r["streamed"]),
            )
            for r in rows
        ]

    # --- Audit Trail ---

    def record_audit(
        self,
        trace_id: str,
        tenant_id: str,
        event_type: str,
        severity: str,
        details: dict[str, Any],
    ) -> AuditEvent:
        event = AuditEvent(
            id=f"aud_{uuid.uuid4().hex[:12]}",
            timestamp=time.time(),
            trace_id=trace_id,
            tenant_id=tenant_id,
            event_type=event_type,
            severity=severity,
            details=details,
        )
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO audit_events (
                    id, timestamp, trace_id, tenant_id, event_type, severity, details
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.id,
                    event.timestamp,
                    event.trace_id,
                    event.tenant_id,
                    event.event_type,
                    event.severity,
                    json.dumps(event.details),
                ),
            )
            self._conn.commit()
        return event

    def enqueue_audit(
        self,
        trace_id: str,
        tenant_id: str,
        event_type: str,
        severity: str,
        details: dict[str, Any],
    ) -> AuditEvent:
        """Non-blocking audit recording: enqueue in memory and flush asynchronously off-loop."""
        event = AuditEvent(
            id=f"aud_{uuid.uuid4().hex[:12]}",
            timestamp=time.time(),
            trace_id=trace_id,
            tenant_id=tenant_id,
            event_type=event_type,
            severity=severity,
            details=details,
        )
        with self._lock:
            self._pending_audits.append(event)
        self._schedule_async_flush()
        return event

    def list_audit_events(self, limit: int = 100) -> list[AuditEvent]:
        with self._lock:
            self.flush_pending_writes()
            rows = self._conn.execute(
                "SELECT * FROM audit_events ORDER BY timestamp DESC LIMIT ?", (limit,)
            ).fetchall()
        return [
            AuditEvent(
                id=str(r["id"]),
                timestamp=float(r["timestamp"]),
                trace_id=str(r["trace_id"]),
                tenant_id=str(r["tenant_id"]),
                event_type=str(r["event_type"]),
                severity=str(r["severity"]),
                details=json.loads(str(r["details"])),
            )
            for r in rows
        ]

    # --- Persistent Cache Backing ---

    def cache_get(self, cache_key: str, now: float | None = None) -> dict[str, Any] | None:
        ts = time.time() if now is None else now
        with self._lock:
            row = self._conn.execute(
                "SELECT payload, expires_at FROM response_cache WHERE cache_key = ?",
                (cache_key,),
            ).fetchone()
            if row is None:
                return None
            if float(row["expires_at"]) <= ts:
                self._conn.execute("DELETE FROM response_cache WHERE cache_key = ?", (cache_key,))
                self._conn.commit()
                return None
            parsed: dict[str, Any] = json.loads(str(row["payload"]))
            return parsed

    def cache_put(self, cache_key: str, payload: dict[str, Any], expires_at: float) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO response_cache (cache_key, payload, expires_at)
                VALUES (?, ?, ?)
                """,
                (cache_key, json.dumps(payload), expires_at),
            )
            self._conn.commit()
