"""Tests for PII guardrails (Luhn CC, SSN, emails, API keys, custom rules) and protocol/cache."""

from __future__ import annotations

from aegis_gate.cache import ResponseCache, compute_cache_key
from aegis_gate.config import DEFAULT_MODEL_PRICING
from aegis_gate.guardrails import GuardrailEngine, luhn_valid
from aegis_gate.models import (
    CacheConfig,
    GuardrailAction,
    GuardrailConfig,
    GuardrailRuleConfig,
)
from aegis_gate.protocol import (
    anthropic_to_openai_response,
    calculate_cost_usd,
    openai_to_anthropic_request,
    translate_anthropic_sse_event,
)


def test_luhn_and_guardrails_redact_and_block() -> None:
    # Standard synthetic test card (valid Luhn) vs invalid Luhn
    valid_card = "4532" + "-0151-" + "1283-" + "0366"
    invalid_card = "4532" + "-0151-" + "1283-" + "0367"
    assert luhn_valid(valid_card) is True
    assert luhn_valid(invalid_card) is False

    # Construct synthetic token dynamically to avoid static scanner false positives
    fake_token = "ghp_" + "AbCdEfGhIjKlMnOpQrStUvWxYz012345"
    fake_ssn = "123" + "-45-" + "6789"

    engine = GuardrailEngine(
        GuardrailConfig(
            enabled=True,
            default_action=GuardrailAction.REDACT,
            custom_rules=(
                GuardrailRuleConfig(
                    name="secret_codename",
                    pattern=r"\bOMEGA-\d{4}\b",
                    action=GuardrailAction.BLOCK,
                ),
            ),
        )
    )

    payload = {
        "model": "gpt-4o",
        "messages": [
            {
                "role": "user",
                "content": (
                    f"Card {valid_card}, non-card {invalid_card}, "
                    f"SSN {fake_ssn}, email alice@acme.io, token {fake_token}"
                ),
            }
        ],
    }
    res = engine.evaluate_payload(payload)
    assert res.blocked is False
    redacted = res.payload["messages"][0]["content"]
    assert valid_card not in redacted
    assert invalid_card in redacted
    assert fake_ssn not in redacted
    assert "alice@acme.io" not in redacted
    assert fake_token not in redacted
    assert "[REDACTED:CREDIT_CARD]" in redacted
    assert "[REDACTED:SSN]" in redacted
    assert "[REDACTED:EMAIL]" in redacted
    assert "[REDACTED:API_KEY]" in redacted

    # Custom BLOCK rule
    blocked_res = engine.evaluate_payload(
        {"model": "gpt-4o", "messages": [{"role": "user", "content": "Launch OMEGA-9001"}]}
    )
    assert blocked_res.blocked is True
    assert "secret_codename" in blocked_res.block_reason


def test_guardrails_inspects_responses_instructions_and_structured_input() -> None:
    engine = GuardrailEngine(
        GuardrailConfig(
            enabled=True,
            default_action=GuardrailAction.REDACT,
            custom_rules=(
                GuardrailRuleConfig(
                    name="secret_codename",
                    pattern=r"\bOMEGA-\d{4}\b",
                    action=GuardrailAction.BLOCK,
                ),
            ),
        )
    )
    payload = {
        "model": "gpt-4o",
        "instructions": "Always cc security-audit@example.com",
        "input": [
            {"role": "user", "content": "Contact alice@example.com"},
            {
                "role": "user",
                "content": [{"type": "input_text", "text": "Reply to bob@example.com"}],
            },
        ],
    }
    outcome = engine.evaluate_payload(payload)
    assert outcome.blocked is False
    assert outcome.payload["instructions"] == "Always cc [REDACTED:EMAIL]"
    assert outcome.payload["input"][0]["content"] == "Contact [REDACTED:EMAIL]"
    assert outcome.payload["input"][1]["content"][0]["text"] == "Reply to [REDACTED:EMAIL]"
    paths = {m.field_path for m in outcome.matches}
    assert paths == {"instructions", "input[0].content", "input[1].content[0].text"}

    blocked = engine.evaluate_payload(
        {"model": "gpt-4o", "instructions": "Reference OMEGA-1234", "input": "ok"}
    )
    assert blocked.blocked is True
    assert "secret_codename" in blocked.block_reason


def test_protocol_translation_cost_and_cache() -> None:
    oai_req = {
        "model": "gpt-4o",
        "messages": [
            {"role": "system", "content": "Be concise."},
            {"role": "user", "content": "Hello"},
        ],
        "max_tokens": 256,
        "stream": True,
    }
    anth_req = openai_to_anthropic_request(oai_req, resolved_model="claude-sonnet-4")
    assert anth_req["model"] == "claude-sonnet-4"
    assert anth_req["system"] == "Be concise."
    assert anth_req["messages"] == [{"role": "user", "content": "Hello"}]
    assert anth_req["stream"] is True

    anth_resp = {
        "id": "msg_01",
        "content": [{"type": "text", "text": "Hi there!"}],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 100, "output_tokens": 50},
    }
    oai_resp = anthropic_to_openai_response(anth_resp, requested_model="gpt-4o")
    assert oai_resp["choices"][0]["message"]["content"] == "Hi there!"
    assert oai_resp["usage"]["total_tokens"] == 150

    # SSE translation
    b1, u1 = translate_anthropic_sse_event(
        '{"type":"message_start","message":{"usage":{"input_tokens":15}}}', "cid1", "gpt-4o"
    )
    b2, _ = translate_anthropic_sse_event(
        '{"type":"content_block_delta","delta":{"type":"text_delta","text":"Hel"}}',
        "cid1",
        "gpt-4o",
    )
    b3, u3 = translate_anthropic_sse_event(
        '{"type":"message_delta","usage":{"output_tokens":7}}', "cid1", "gpt-4o"
    )
    b4, _ = translate_anthropic_sse_event('{"type":"message_stop"}', "cid1", "gpt-4o")
    assert b1 is not None and u1["prompt_tokens"] == 15
    assert b2 is not None and b"Hel" in b2
    assert b3 is not None and u3["completion_tokens"] == 7
    assert b4 == b"data: [DONE]\n\n"

    # Pricing
    cost = calculate_cost_usd("gpt-4o-2024-08-06", 1_000_000, 1_000_000, DEFAULT_MODEL_PRICING)
    assert abs(cost - 12.50) < 1e-6

    # Cache
    now = [100.0]
    cache = ResponseCache(
        CacheConfig(enabled=True, ttl_seconds=10.0, max_entries=2), clock=lambda: now[0]
    )
    k1 = compute_cache_key(
        "/v1/chat/completions", {"model": "gpt-4o", "messages": [{"role": "user", "content": "a"}]}
    )
    assert cache.get(k1) is None
    cache.put(k1, {"ok": 1})
    assert cache.get(k1) == {"ok": 1}
    now[0] += 11.0
    assert cache.get(k1) is None
