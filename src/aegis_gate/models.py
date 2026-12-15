"""Strongly typed domain models for aegis-gate."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class ProviderType(StrEnum):
    """Supported upstream wire protocols."""

    OPENAI = "openai"
    ANTHROPIC = "anthropic"
    GEMINI = "gemini"


class RoutingStrategy(StrEnum):
    """Multi-upstream selection algorithms."""

    PRIORITY = "priority"
    WEIGHTED = "weighted"
    LATENCY = "latency"


class CircuitState(StrEnum):
    """Three-state circuit breaker lifecycle."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class GuardrailAction(StrEnum):
    """Action taken when a guardrail rule triggers."""

    AUDIT = "audit"
    REDACT = "redact"
    BLOCK = "block"


class KeyScope(StrEnum):
    """RBAC scopes for virtual API keys."""

    INFERENCE = "inference"
    ADMIN = "admin"
    READONLY = "readonly"


@dataclass(frozen=True)
class ModelPricing:
    """Per-1M-token USD pricing for cost ledger calculation."""

    input_per_million: float
    output_per_million: float


@dataclass(frozen=True)
class UpstreamConfig:
    """Configuration for a single upstream LLM provider endpoint."""

    name: str
    provider: ProviderType
    base_url: str
    api_key: str = ""
    models: tuple[str, ...] = ("*",)
    model_map: dict[str, str] = field(default_factory=dict)
    weight: int = 100
    priority: int = 1
    timeout_seconds: float = 60.0
    max_retries: int = 2
    extra_headers: dict[str, str] = field(default_factory=dict)
    enabled: bool = True
    discover_models: bool = False
    discover_interval_seconds: float = 60.0

    def supports_model(self, model: str) -> bool:
        if "*" in self.models:
            return True
        return model in self.models or model in self.model_map

    def resolve_model(self, model: str) -> str:
        return self.model_map.get(model, model)


@dataclass(frozen=True)
class CircuitBreakerConfig:
    """Sliding-window circuit breaker parameters."""

    failure_threshold: int = 5
    error_rate_threshold: float = 0.5
    window_seconds: float = 60.0
    recovery_timeout_seconds: float = 30.0
    half_open_max_calls: int = 2


@dataclass(frozen=True)
class CacheConfig:
    """Response caching parameters (exact + optional cosine semantic similarity)."""

    enabled: bool = True
    ttl_seconds: float = 300.0
    max_entries: int = 2048
    persist_sqlite: bool = False
    semantic_enabled: bool = False
    semantic_threshold: float = 0.85


@dataclass(frozen=True)
class HedgingConfig:
    """Tail-latency hedged request configuration (race backup upstream after delay)."""

    enabled: bool = False
    hedge_delay_ms: float = 150.0
    max_hedges: int = 1


@dataclass(frozen=True)
class GuardrailRuleConfig:
    """Custom or built-in PII / prompt-safety rule."""

    name: str
    pattern: str
    action: GuardrailAction = GuardrailAction.REDACT
    replacement: str = "[REDACTED]"
    enabled: bool = True


@dataclass(frozen=True)
class GuardrailConfig:
    """Guardrail pipeline configuration."""

    enabled: bool = True
    default_action: GuardrailAction = GuardrailAction.REDACT
    detect_credit_cards: bool = True
    detect_ssn: bool = True
    detect_emails: bool = True
    detect_api_keys: bool = True
    custom_rules: tuple[GuardrailRuleConfig, ...] = ()


@dataclass(frozen=True)
class ShadowConfig:
    """Non-blocking canary / traffic-shadowing configuration."""

    enabled: bool = False
    target_upstream: str = ""
    sample_rate: float = 0.0
    timeout_seconds: float = 15.0


@dataclass(frozen=True)
class WebhookAlertConfig:
    """HMAC-signed webhook alert dispatcher configuration."""

    enabled: bool = False
    url: str = ""
    secret: str = ""
    events: tuple[str, ...] = ("circuit_opened", "budget_exceeded", "guardrail_blocked")
    cooldown_seconds: float = 60.0
    timeout_seconds: float = 5.0


@dataclass
class GatewayConfig:
    """Top-level configuration for aegis-gate."""

    host: str = "127.0.0.1"
    port: int = 8080
    db_path: str = "aegis_gate.db"
    admin_token: str = ""
    require_auth: bool = True
    routing_strategy: RoutingStrategy = RoutingStrategy.PRIORITY
    retry_base_delay_seconds: float = 0.15
    retry_max_delay_seconds: float = 2.0
    max_body_bytes: int = 10 * 1024 * 1024
    cors_origins: tuple[str, ...] = ("*",)
    admin_cors_origins: tuple[str, ...] | None = None
    console_dir: str | None = None
    config_path: str | None = None
    upstreams: list[UpstreamConfig] = field(default_factory=list)
    circuit_breaker: CircuitBreakerConfig = field(default_factory=CircuitBreakerConfig)
    cache: CacheConfig = field(default_factory=CacheConfig)
    guardrails: GuardrailConfig = field(default_factory=GuardrailConfig)
    shadow: ShadowConfig = field(default_factory=ShadowConfig)
    alerts: WebhookAlertConfig = field(default_factory=WebhookAlertConfig)
    hedging: HedgingConfig = field(default_factory=HedgingConfig)
    pricing: dict[str, ModelPricing] = field(default_factory=dict)


@dataclass(frozen=True)
class Tenant:
    """Multi-tenant governance profile with RPM/TPM limits and USD budget caps."""

    id: str
    name: str
    rpm_limit: int = 60
    tpm_limit: int = 120_000
    daily_budget_usd: float = 50.0
    monthly_budget_usd: float = 1000.0
    allowed_models: tuple[str, ...] = ("*",)
    enabled: bool = True
    created_at: float = 0.0

    def allows_model(self, model: str) -> bool:
        return "*" in self.allowed_models or model in self.allowed_models

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "rpm_limit": self.rpm_limit,
            "tpm_limit": self.tpm_limit,
            "daily_budget_usd": self.daily_budget_usd,
            "monthly_budget_usd": self.monthly_budget_usd,
            "allowed_models": list(self.allowed_models),
            "enabled": self.enabled,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class VirtualKey:
    """Scoped virtual API key bound to a tenant (secret hash only stored at rest)."""

    id: str
    tenant_id: str
    name: str
    key_prefix: str
    scopes: tuple[KeyScope, ...] = (KeyScope.INFERENCE,)
    revoked: bool = False
    created_at: float = 0.0
    last_used_at: float | None = None

    def has_scope(self, scope: KeyScope) -> bool:
        return KeyScope.ADMIN in self.scopes or scope in self.scopes

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "tenant_id": self.tenant_id,
            "name": self.name,
            "key_prefix": self.key_prefix,
            "scopes": [s.value for s in self.scopes],
            "revoked": self.revoked,
            "created_at": self.created_at,
            "last_used_at": self.last_used_at,
        }


@dataclass(frozen=True)
class GuardrailMatch:
    """Single PII or policy match recorded by the guardrail pipeline."""

    rule: str
    action: GuardrailAction
    count: int
    field_path: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule": self.rule,
            "action": self.action.value,
            "count": self.count,
            "field_path": self.field_path,
        }


@dataclass(frozen=True)
class UsageRecord:
    """Persisted token & cost accounting ledger record."""

    id: str
    timestamp: float
    trace_id: str
    tenant_id: str
    key_id: str
    upstream: str
    model: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    cost_usd: float
    latency_ms: float
    status_code: int
    cached: bool = False
    streamed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "timestamp": self.timestamp,
            "trace_id": self.trace_id,
            "tenant_id": self.tenant_id,
            "key_id": self.key_id,
            "upstream": self.upstream,
            "model": self.model,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
            "cost_usd": round(self.cost_usd, 8),
            "latency_ms": round(self.latency_ms, 2),
            "status_code": self.status_code,
            "cached": self.cached,
            "streamed": self.streamed,
        }


@dataclass(frozen=True)
class AuditEvent:
    """Security / guardrail / governance audit trail entry."""

    id: str
    timestamp: float
    trace_id: str
    tenant_id: str
    event_type: str
    severity: str
    details: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "timestamp": self.timestamp,
            "trace_id": self.trace_id,
            "tenant_id": self.tenant_id,
            "event_type": self.event_type,
            "severity": self.severity,
            "details": self.details,
        }
