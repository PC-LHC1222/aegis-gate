"""Tests for SQLite WAL GovernanceStore: tenants, virtual keys, budgets, and audit logs."""

from __future__ import annotations

import time
from pathlib import Path

from aegis_gate.models import KeyScope, UsageRecord
from aegis_gate.storage import GovernanceStore


def test_tenant_and_virtual_key_lifecycle_and_wal_persistence(tmp_path: Path) -> None:
    db_file = tmp_path / "gov.db"
    store = GovernanceStore(db_file)
    try:
        tenant = store.create_tenant(
            name="acme-prod",
            rpm_limit=120,
            tpm_limit=200_000,
            daily_budget_usd=10.0,
            monthly_budget_usd=100.0,
            allowed_models=("gpt-4o", "claude-sonnet-4"),
        )
        vkey, secret = store.create_virtual_key(
            tenant.id, name="backend-svc", scopes=(KeyScope.INFERENCE,)
        )
        assert secret.startswith("ag_")
        assert vkey.has_scope(KeyScope.INFERENCE)
        assert not vkey.has_scope(KeyScope.ADMIN)

        auth = store.authenticate_key(secret)
        assert auth is not None
        authed_key, authed_tenant = auth
        assert authed_key.id == vkey.id
        assert authed_tenant.name == "acme-prod"
        assert authed_tenant.allows_model("gpt-4o")
        assert not authed_tenant.allows_model("o3-mini")

        # Tampered key rejected
        assert store.authenticate_key(secret + "x") is None
        assert store.authenticate_key("invalid-format") is None
    finally:
        store.close()

    # Reopen DB to verify WAL persistence
    reopened = GovernanceStore(db_file)
    try:
        assert reopened.authenticate_key(secret) is not None
        assert reopened.revoke_virtual_key(vkey.id) is True
        assert reopened.authenticate_key(secret) is None
    finally:
        reopened.close()


def test_budget_ledger_and_audit_trail() -> None:
    store = GovernanceStore(":memory:")
    try:
        tenant = store.create_tenant("beta", daily_budget_usd=1.0, monthly_budget_usd=5.0)
        vkey, _ = store.create_virtual_key(tenant.id, "k1")

        ok, _, daily, monthly = store.check_budget(tenant, estimated_cost_usd=0.2)
        assert ok is True
        assert daily == 0.0 and monthly == 0.0

        store.record_usage(
            UsageRecord(
                id="usg_1",
                timestamp=time.time(),
                trace_id="trace123",
                tenant_id=tenant.id,
                key_id=vkey.id,
                upstream="openai-primary",
                model="gpt-4o",
                prompt_tokens=1000,
                completion_tokens=500,
                total_tokens=1500,
                cost_usd=0.95,
                latency_ms=42.5,
                status_code=200,
            )
        )
        ok2, msg, daily2, _ = store.check_budget(tenant, estimated_cost_usd=0.10)
        assert ok2 is False
        assert "Daily budget exceeded" in msg
        assert daily2 >= 0.95

        ev = store.record_audit("trace123", tenant.id, "budget_exceeded", "warning", {"k": "v"})
        listed = store.list_audit_events(limit=10)
        assert len(listed) == 1
        assert listed[0].id == ev.id
    finally:
        store.close()
