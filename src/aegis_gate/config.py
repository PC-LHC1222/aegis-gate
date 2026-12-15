"""TOML configuration loader with environment variable interpolation."""

from __future__ import annotations

import os
import re
import tomllib
from pathlib import Path
from typing import Any

from aegis_gate.models import (
    CacheConfig,
    CircuitBreakerConfig,
    GatewayConfig,
    GuardrailAction,
    GuardrailConfig,
    GuardrailRuleConfig,
    HedgingConfig,
    ModelPricing,
    ProviderType,
    RoutingStrategy,
    ShadowConfig,
    UpstreamConfig,
    WebhookAlertConfig,
)

_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")

DEFAULT_MODEL_PRICING: dict[str, ModelPricing] = {
    "gpt-4o": ModelPricing(2.50, 10.00),
    "gpt-4o-mini": ModelPricing(0.15, 0.60),
    "gpt-4.1": ModelPricing(2.00, 8.00),
    "gpt-4.1-mini": ModelPricing(0.40, 1.60),
    "o3-mini": ModelPricing(1.10, 4.40),
    "claude-sonnet-4": ModelPricing(3.00, 15.00),
    "claude-3-5-sonnet": ModelPricing(3.00, 15.00),
    "claude-3-5-haiku": ModelPricing(0.80, 4.00),
    "gemini-2.5-pro": ModelPricing(1.25, 10.00),
    "gemini-2.5-flash": ModelPricing(0.15, 0.60),
    "text-embedding-3-small": ModelPricing(0.02, 0.00),
    "text-embedding-3-large": ModelPricing(0.13, 0.00),
}


class ConfigError(ValueError):
    """Raised when aegis-gate configuration is malformed or invalid."""


def interpolate_env(value: str) -> str:
    """Resolve `${VAR}` and `${VAR:-default}` references from os.environ."""

    def _replace(match: re.Match[str]) -> str:
        var_name = match.group(1)
        default_val = match.group(2)
        env_val = os.environ.get(var_name)
        if env_val is not None:
            return env_val
        if default_val is not None:
            return default_val
        return ""

    return _ENV_VAR_RE.sub(_replace, value)


def _parse_upstream(raw: dict[str, Any]) -> UpstreamConfig:
    if "name" not in raw or "base_url" not in raw:
        raise ConfigError("Each [[upstreams]] entry requires 'name' and 'base_url'")
    provider_str = str(raw.get("provider", "openai")).lower()
    try:
        provider = ProviderType(provider_str)
    except ValueError as exc:
        raise ConfigError(f"Unsupported provider '{provider_str}'") from exc

    discover_models = bool(raw.get("discover_models", False))
    discover_interval = float(raw.get("discover_interval_seconds", 60.0))
    if discover_interval <= 0:
        raise ConfigError(f"Upstream '{raw['name']}' discover_interval_seconds must be > 0")

    default_models: list[str] = [] if discover_models else ["*"]
    models_raw = raw.get("models", default_models)
    if not isinstance(models_raw, list) or not all(isinstance(m, str) for m in models_raw):
        raise ConfigError(f"Upstream '{raw['name']}' models must be a list of strings")

    model_map_raw = raw.get("model_map", {})
    if not isinstance(model_map_raw, dict):
        raise ConfigError(f"Upstream '{raw['name']}' model_map must be a table")

    headers_raw = raw.get("extra_headers", {})
    if not isinstance(headers_raw, dict):
        raise ConfigError(f"Upstream '{raw['name']}' extra_headers must be a table")

    weight = int(raw.get("weight", 100))
    if weight <= 0:
        raise ConfigError(f"Upstream '{raw['name']}' weight must be > 0")

    return UpstreamConfig(
        name=str(raw["name"]),
        provider=provider,
        base_url=interpolate_env(str(raw["base_url"])).rstrip("/"),
        api_key=interpolate_env(str(raw.get("api_key", ""))),
        models=tuple(models_raw),
        model_map={str(k): str(v) for k, v in model_map_raw.items()},
        weight=weight,
        priority=int(raw.get("priority", 1)),
        timeout_seconds=float(raw.get("timeout_seconds", 60.0)),
        max_retries=int(raw.get("max_retries", 2)),
        extra_headers={str(k): interpolate_env(str(v)) for k, v in headers_raw.items()},
        enabled=bool(raw.get("enabled", True)),
        discover_models=discover_models,
        discover_interval_seconds=discover_interval,
    )


def parse_config_dict(data: dict[str, Any]) -> GatewayConfig:
    """Parse a dictionary loaded from TOML into a validated GatewayConfig."""
    server = data.get("server", {})
    routing = data.get("routing", {})
    cb = data.get("circuit_breaker", {})
    cache_raw = data.get("cache", {})
    gr_raw = data.get("guardrails", {})
    shadow_raw = data.get("shadow", {})
    alerts_raw = data.get("alerts", {})
    hedging_raw = data.get("hedging", {})
    pricing_raw = data.get("pricing", {})

    strategy_str = str(routing.get("strategy", "priority")).lower()
    try:
        strategy = RoutingStrategy(strategy_str)
    except ValueError as exc:
        raise ConfigError(f"Invalid routing strategy '{strategy_str}'") from exc

    upstreams_raw = data.get("upstreams", [])
    if not isinstance(upstreams_raw, list):
        raise ConfigError("'upstreams' must be an array of tables ([[upstreams]])")
    upstreams = [_parse_upstream(item) for item in upstreams_raw]
    names = [u.name for u in upstreams]
    if len(names) != len(set(names)):
        raise ConfigError("Duplicate upstream names are not allowed")

    cb_cfg = CircuitBreakerConfig(
        failure_threshold=int(cb.get("failure_threshold", 5)),
        error_rate_threshold=float(cb.get("error_rate_threshold", 0.5)),
        window_seconds=float(cb.get("window_seconds", 60.0)),
        recovery_timeout_seconds=float(cb.get("recovery_timeout_seconds", 30.0)),
        half_open_max_calls=int(cb.get("half_open_max_calls", 2)),
    )

    sem_threshold = float(cache_raw.get("semantic_threshold", 0.85))
    if not (0.0 < sem_threshold <= 1.0):
        raise ConfigError("cache.semantic_threshold must be in (0.0, 1.0]")
    cache_cfg = CacheConfig(
        enabled=bool(cache_raw.get("enabled", True)),
        ttl_seconds=float(cache_raw.get("ttl_seconds", 300.0)),
        max_entries=int(cache_raw.get("max_entries", 2048)),
        persist_sqlite=bool(cache_raw.get("persist_sqlite", False)),
        semantic_enabled=bool(cache_raw.get("semantic_enabled", False)),
        semantic_threshold=sem_threshold,
    )

    default_action_str = str(gr_raw.get("default_action", "redact")).lower()
    try:
        default_action = GuardrailAction(default_action_str)
    except ValueError as exc:
        raise ConfigError(f"Invalid guardrail action '{default_action_str}'") from exc

    custom_rules: list[GuardrailRuleConfig] = []
    for item in gr_raw.get("rules", []):
        action = GuardrailAction(str(item.get("action", default_action.value)).lower())
        pattern = str(item["pattern"])
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ConfigError(
                f"Invalid regex in guardrail rule '{item.get('name')}': {exc}"
            ) from exc
        custom_rules.append(
            GuardrailRuleConfig(
                name=str(item["name"]),
                pattern=pattern,
                action=action,
                replacement=str(item.get("replacement", "[REDACTED]")),
                enabled=bool(item.get("enabled", True)),
            )
        )

    gr_cfg = GuardrailConfig(
        enabled=bool(gr_raw.get("enabled", True)),
        default_action=default_action,
        detect_credit_cards=bool(gr_raw.get("detect_credit_cards", True)),
        detect_ssn=bool(gr_raw.get("detect_ssn", True)),
        detect_emails=bool(gr_raw.get("detect_emails", True)),
        detect_api_keys=bool(gr_raw.get("detect_api_keys", True)),
        custom_rules=tuple(custom_rules),
    )

    pricing = dict(DEFAULT_MODEL_PRICING)
    if isinstance(pricing_raw, dict):
        for model_name, p_entry in pricing_raw.items():
            if not isinstance(p_entry, dict):
                raise ConfigError(f"Pricing for '{model_name}' must be a table")
            pricing[model_name] = ModelPricing(
                input_per_million=float(p_entry.get("input_per_million", 0.0)),
                output_per_million=float(p_entry.get("output_per_million", 0.0)),
            )

    shadow_rate = float(shadow_raw.get("sample_rate", 0.0))
    if not (0.0 <= shadow_rate <= 1.0):
        raise ConfigError("shadow.sample_rate must be between 0.0 and 1.0")
    shadow_cfg = ShadowConfig(
        enabled=bool(shadow_raw.get("enabled", False)),
        target_upstream=str(shadow_raw.get("target_upstream", "")),
        sample_rate=shadow_rate,
        timeout_seconds=float(shadow_raw.get("timeout_seconds", 15.0)),
    )

    events_raw = alerts_raw.get(
        "events", ["circuit_opened", "budget_exceeded", "guardrail_blocked"]
    )
    alerts_cfg = WebhookAlertConfig(
        enabled=bool(alerts_raw.get("enabled", False)),
        url=interpolate_env(str(alerts_raw.get("url", ""))),
        secret=interpolate_env(str(alerts_raw.get("secret", ""))),
        events=tuple(str(e) for e in events_raw),
        cooldown_seconds=float(alerts_raw.get("cooldown_seconds", 60.0)),
        timeout_seconds=float(alerts_raw.get("timeout_seconds", 5.0)),
    )

    hedging_cfg = HedgingConfig(
        enabled=bool(hedging_raw.get("enabled", False)),
        hedge_delay_ms=float(hedging_raw.get("hedge_delay_ms", 150.0)),
        max_hedges=max(1, int(hedging_raw.get("max_hedges", 1))),
    )

    admin_token = interpolate_env(
        str(server.get("admin_token", os.environ.get("AEGIS_ADMIN_TOKEN", "")))
    )

    cors_raw = server.get("cors_origins", ["*"])
    if not isinstance(cors_raw, list) or not all(isinstance(o, str) for o in cors_raw):
        raise ConfigError("server.cors_origins must be a list of origin strings")
    cors_origins = tuple(o.strip() for o in cors_raw if o.strip())

    admin_cors_origins: tuple[str, ...] | None = None
    if "admin_cors_origins" in server:
        admin_cors_raw = server["admin_cors_origins"]
        if not isinstance(admin_cors_raw, list) or not all(
            isinstance(o, str) for o in admin_cors_raw
        ):
            raise ConfigError("server.admin_cors_origins must be a list of origin strings")
        admin_cors_origins = tuple(o.strip() for o in admin_cors_raw if o.strip())

    return GatewayConfig(
        host=str(server.get("host", "127.0.0.1")),
        port=int(server.get("port", 8080)),
        db_path=interpolate_env(str(server.get("db_path", "aegis_gate.db"))),
        admin_token=admin_token,
        require_auth=bool(server.get("require_auth", True)),
        routing_strategy=strategy,
        retry_base_delay_seconds=float(routing.get("retry_base_delay_seconds", 0.15)),
        retry_max_delay_seconds=float(routing.get("retry_max_delay_seconds", 2.0)),
        max_body_bytes=int(server.get("max_body_bytes", 10 * 1024 * 1024)),
        cors_origins=cors_origins,
        admin_cors_origins=admin_cors_origins,
        console_dir=str(server["console_dir"]) if "console_dir" in server else None,
        upstreams=upstreams,
        circuit_breaker=cb_cfg,
        cache=cache_cfg,
        guardrails=gr_cfg,
        shadow=shadow_cfg,
        alerts=alerts_cfg,
        hedging=hedging_cfg,
        pricing=pricing,
    )


def load_config(path: Path | str) -> GatewayConfig:
    """Load GatewayConfig from a TOML file on disk."""
    cfg_path = Path(path)
    if not cfg_path.is_file():
        raise ConfigError(f"Configuration file not found: {cfg_path}")
    try:
        raw = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"Failed to parse TOML '{cfg_path}': {exc}") from exc
    cfg = parse_config_dict(raw)
    cfg.config_path = str(cfg_path.resolve())
    return cfg


def generate_example_toml() -> str:
    """Return a production-ready annotated `aegis.toml` starter configuration."""
    return """# aegis-gate configuration
[server]
host = "0.0.0.0"
port = 8080
db_path = "./data/aegis_gate.db"
admin_token = "${AEGIS_ADMIN_TOKEN:-change-me-admin-token}"
require_auth = true
cors_origins = ["*"]
# admin_cors_origins = ["https://console.internal"]

[routing]
strategy = "priority"          # priority | weighted | latency
retry_base_delay_seconds = 0.15
retry_max_delay_seconds = 2.0

[circuit_breaker]
failure_threshold = 5
error_rate_threshold = 0.5
window_seconds = 60.0
recovery_timeout_seconds = 30.0
half_open_max_calls = 2

[cache]
enabled = true
ttl_seconds = 300.0
max_entries = 2048
persist_sqlite = false

[guardrails]
enabled = true
default_action = "redact"      # audit | redact | block
detect_credit_cards = true
detect_ssn = true
detect_emails = true
detect_api_keys = true

[[guardrails.rules]]
name = "internal_project_code"
pattern = "\\\\bPROJ-[0-9]{4,6}\\\\b"
action = "redact"
replacement = "[REDACTED:PROJECT_CODE]"

[[upstreams]]
name = "openai-primary"
provider = "openai"
base_url = "${OPENAI_BASE_URL:-https://api.openai.com}"
api_key = "${OPENAI_API_KEY}"
models = ["gpt-4o", "gpt-4o-mini", "gpt-4.1", "text-embedding-3-small"]
priority = 1
weight = 100
timeout_seconds = 60.0
max_retries = 2

[[upstreams]]
name = "anthropic-fallback"
provider = "anthropic"
base_url = "${ANTHROPIC_BASE_URL:-https://api.anthropic.com}"
api_key = "${ANTHROPIC_API_KEY}"
models = ["claude-sonnet-4", "claude-3-5-haiku", "gpt-4o"]
priority = 2
weight = 50
timeout_seconds = 60.0
max_retries = 1
[upstreams.model_map]
"gpt-4o" = "claude-sonnet-4"
"""
