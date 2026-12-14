"""Command-line interface for aegis-gate."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from aegis_gate import __version__
from aegis_gate.config import ConfigError, generate_example_toml, load_config
from aegis_gate.models import KeyScope
from aegis_gate.server import AegisGateway
from aegis_gate.storage import GovernanceStore


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="aegis-gate",
        description=(
            "Enterprise AI/LLM API gateway with multi-provider routing, circuit breaking, "
            "RPM/TPM rate limiting, USD budget ledgers, PII guardrails, and Prometheus metrics."
        ),
    )
    parser.add_argument("-V", "--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="<command>")

    # serve
    p_serve = sub.add_parser("serve", help="Start the async HTTP/SSE gateway server")
    p_serve.add_argument("-c", "--config", required=True, help="Path to aegis.toml configuration")
    p_serve.add_argument("--host", default=None, help="Override bind host")
    p_serve.add_argument("--port", type=int, default=None, help="Override bind port")

    # validate
    p_val = sub.add_parser("validate", help="Validate an aegis.toml configuration file")
    p_val.add_argument("config", help="Path to aegis.toml")

    # doctor
    p_doc = sub.add_parser("doctor", help="Run production readiness diagnostics on config and DB")
    p_doc.add_argument("-c", "--config", required=True, help="Path to aegis.toml")
    p_doc.add_argument("--json", dest="as_json", action="store_true", help="Emit JSON output")

    # init
    p_init = sub.add_parser("init", help="Generate a starter aegis.toml configuration")
    p_init.add_argument("-o", "--output", default="aegis.toml", help="Output path")
    p_init.add_argument("--force", action="store_true", help="Overwrite existing file")

    # keygen
    p_key = sub.add_parser("keygen", help="Create a tenant (if needed) and issue a virtual API key")
    p_key.add_argument("--db", default="aegis_gate.db", help="Path to SQLite governance database")
    p_key.add_argument("--tenant", required=True, help="Tenant name")
    p_key.add_argument("--key-name", default="default", help="Human-readable key name")
    p_key.add_argument("--rpm", type=int, default=60, help="Tenant RPM limit")
    p_key.add_argument("--tpm", type=int, default=120_000, help="Tenant TPM limit")
    p_key.add_argument("--daily-budget", type=float, default=50.0, help="Daily budget in USD")
    p_key.add_argument("--monthly-budget", type=float, default=1000.0, help="Monthly budget in USD")
    p_key.add_argument(
        "--scope",
        action="append",
        choices=("inference", "admin", "readonly"),
        default=None,
        help="Key scope (repeatable, default: inference)",
    )
    p_key.add_argument("--json", dest="as_json", action="store_true", help="Emit JSON output")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 0

    try:
        if args.command == "init":
            out = Path(args.output)
            if out.exists() and not args.force:
                print(f"Error: '{out}' already exists. Use --force to overwrite.", file=sys.stderr)
                return 2
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(generate_example_toml(), encoding="utf-8", newline="\n")
            print(f"Created {out}")
            return 0

        if args.command == "validate":
            cfg = load_config(args.config)
            print(
                f"OK: {args.config} is valid "
                f"({len(cfg.upstreams)} upstream(s), strategy={cfg.routing_strategy.value}, "
                f"guardrails={'on' if cfg.guardrails.enabled else 'off'})"
            )
            return 0

        if args.command == "doctor":
            cfg = load_config(args.config)
            checks: list[dict[str, object]] = []
            # 1. Upstreams configured
            checks.append(
                {
                    "name": "upstreams",
                    "ok": len(cfg.upstreams) > 0,
                    "detail": f"{len(cfg.upstreams)} upstream(s) configured",
                }
            )
            # 2. Admin token strength
            weak_tokens = {"", "change-me-admin-token", "changeme", "admin"}
            strong_token = cfg.admin_token not in weak_tokens and len(cfg.admin_token) >= 12
            checks.append(
                {
                    "name": "admin_token",
                    "ok": strong_token,
                    "detail": "configured" if strong_token else "missing or weak placeholder token",
                }
            )
            # 3. SQLite WAL database health
            db_ok = True
            db_detail = cfg.db_path
            try:
                store = GovernanceStore(cfg.db_path)
                tenants_n = len(store.list_tenants())
                store.close()
                db_detail = f"{cfg.db_path} ({tenants_n} tenant(s))"
            except Exception as exc:
                db_ok = False
                db_detail = str(exc)
            checks.append({"name": "sqlite_wal", "ok": db_ok, "detail": db_detail})
            # 4. Semantic cache / hedging / guardrails summary
            checks.append(
                {
                    "name": "resilience",
                    "ok": True,
                    "detail": (
                        f"strategy={cfg.routing_strategy.value}, "
                        f"hedging={'on' if cfg.hedging.enabled else 'off'}, "
                        f"semantic_cache={'on' if cfg.cache.semantic_enabled else 'off'}, "
                        f"guardrails={'on' if cfg.guardrails.enabled else 'off'}"
                    ),
                }
            )
            all_ok = all(bool(c["ok"]) for c in checks)
            if args.as_json:
                print(
                    json.dumps({"ok": all_ok, "version": __version__, "checks": checks}, indent=2)
                )
            else:
                for c in checks:
                    mark = "OK" if c["ok"] else "WARN"
                    print(f"[{mark}] {c['name']}: {c['detail']}")
            return 0 if all_ok else 1

        if args.command == "keygen":
            store = GovernanceStore(args.db)
            try:
                tenant = store.get_tenant_by_name(args.tenant)
                if tenant is None:
                    tenant = store.create_tenant(
                        name=args.tenant,
                        rpm_limit=args.rpm,
                        tpm_limit=args.tpm,
                        daily_budget_usd=args.daily_budget,
                        monthly_budget_usd=args.monthly_budget,
                    )
                scopes = tuple(KeyScope(s) for s in (args.scope or ["inference"]))
                vkey, secret = store.create_virtual_key(
                    tenant_id=tenant.id, name=args.key_name, scopes=scopes
                )
            finally:
                store.close()

            if args.as_json:
                print(
                    json.dumps(
                        {"tenant": tenant.to_dict(), "key": vkey.to_dict(), "secret": secret},
                        indent=2,
                    )
                )
            else:
                print(f"Tenant: {tenant.name} ({tenant.id})")
                print(f"Key ID: {vkey.id} | Scopes: {', '.join(s.value for s in vkey.scopes)}")
                print(f"Secret (save now, shown once): {secret}")
            return 0

        if args.command == "serve":
            cfg = load_config(args.config)
            if args.host is not None:
                cfg.host = args.host
            if args.port is not None:
                cfg.port = args.port
            gw = AegisGateway(cfg)
            print(
                f"aegis-gate v{__version__} listening on http://{cfg.host}:{cfg.port} "
                f"(console: http://{cfg.host}:{cfg.port}/ui, metrics: /metrics)"
            )
            try:
                asyncio.run(gw.serve_forever())
            except KeyboardInterrupt:
                return 0
            return 0

    except (ConfigError, OSError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2

    return 0
