"""PII detection, Luhn credit card verification, and prompt-safety guardrail pipeline."""

from __future__ import annotations

import copy
import re
from dataclasses import dataclass
from typing import Any

from aegis_gate.models import GuardrailAction, GuardrailConfig, GuardrailMatch

_CC_CANDIDATE_RE = re.compile(r"\b(?:\d[ -]*?){13,19}\b")
_SSN_RE = re.compile(r"\b(?!000|666|9\d\d)\d{3}-(?!00)\d{2}-(?!0000)\d{4}\b")
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_API_KEY_RE = re.compile(
    r"\b(?:"
    r"sk-(?:proj-|ant-|live-)?[A-Za-z0-9_-]{20,}"
    r"|gh[pousr]_[A-Za-z0-9]{20,}"
    r"|github_pat_[A-Za-z0-9_]{22,}"
    r"|(?:AKIA|ASIA)[0-9A-Z]{16}"
    r"|xox[baprs]-[0-9A-Za-z-]{16,}"
    r")\b"
)


def luhn_valid(number_str: str) -> bool:
    """Validate a candidate payment card number using the Luhn checksum algorithm."""
    digits = [int(ch) for ch in number_str if ch.isdigit()]
    if not (13 <= len(digits) <= 19):
        return False
    checksum = 0
    parity = len(digits) % 2
    for idx, digit in enumerate(digits):
        if idx % 2 == parity:
            digit *= 2
            if digit > 9:
                digit -= 9
        checksum += digit
    return checksum % 10 == 0


@dataclass(frozen=True)
class GuardrailOutcome:
    """Result of running the guardrail pipeline on an inference payload."""

    blocked: bool
    block_reason: str
    payload: dict[str, Any]
    matches: tuple[GuardrailMatch, ...]


class GuardrailEngine:
    """Configurable pre-flight PII redaction and policy enforcement pipeline."""

    def __init__(self, config: GuardrailConfig) -> None:
        self._cfg = config
        self._custom_compiled: list[tuple[str, re.Pattern[str], GuardrailAction, str]] = [
            (rule.name, re.compile(rule.pattern), rule.action, rule.replacement)
            for rule in config.custom_rules
            if rule.enabled
        ]

    def _inspect_text(
        self,
        text: str,
        field_path: str,
        matches: list[GuardrailMatch],
    ) -> tuple[str, bool, str]:
        current = text
        blocked = False
        block_reason = ""
        action = self._cfg.default_action

        # 1. Credit cards (Luhn-verified to eliminate arbitrary number false positives)
        if self._cfg.detect_credit_cards:
            cc_hits = 0

            def _replace_cc(match: re.Match[str]) -> str:
                nonlocal cc_hits
                raw = match.group(0)
                if not luhn_valid(raw):
                    return raw
                cc_hits += 1
                return "[REDACTED:CREDIT_CARD]" if action == GuardrailAction.REDACT else raw

            current = _CC_CANDIDATE_RE.sub(_replace_cc, current)
            if cc_hits > 0:
                matches.append(
                    GuardrailMatch(
                        rule="credit_card", action=action, count=cc_hits, field_path=field_path
                    )
                )
                if action == GuardrailAction.BLOCK:
                    blocked = True
                    block_reason = "Request blocked by guardrail: credit_card detected"

        # 2. US SSN
        if self._cfg.detect_ssn:
            ssn_found = _SSN_RE.findall(current)
            if ssn_found:
                matches.append(
                    GuardrailMatch(
                        rule="ssn", action=action, count=len(ssn_found), field_path=field_path
                    )
                )
                if action == GuardrailAction.REDACT:
                    current = _SSN_RE.sub("[REDACTED:SSN]", current)
                elif action == GuardrailAction.BLOCK:
                    blocked = True
                    block_reason = "Request blocked by guardrail: ssn detected"

        # 3. API keys
        if self._cfg.detect_api_keys:
            key_found = _API_KEY_RE.findall(current)
            if key_found:
                matches.append(
                    GuardrailMatch(
                        rule="api_key", action=action, count=len(key_found), field_path=field_path
                    )
                )
                if action == GuardrailAction.REDACT:
                    current = _API_KEY_RE.sub("[REDACTED:API_KEY]", current)
                elif action == GuardrailAction.BLOCK:
                    blocked = True
                    block_reason = "Request blocked by guardrail: api_key detected"

        # 4. Email addresses
        if self._cfg.detect_emails:
            email_found = _EMAIL_RE.findall(current)
            if email_found:
                matches.append(
                    GuardrailMatch(
                        rule="email", action=action, count=len(email_found), field_path=field_path
                    )
                )
                if action == GuardrailAction.REDACT:
                    current = _EMAIL_RE.sub("[REDACTED:EMAIL]", current)
                elif action == GuardrailAction.BLOCK:
                    blocked = True
                    block_reason = "Request blocked by guardrail: email detected"

        # 5. Custom regex policies
        for rule_name, pattern, rule_action, replacement in self._custom_compiled:
            found = pattern.findall(current)
            if found:
                matches.append(
                    GuardrailMatch(
                        rule=rule_name,
                        action=rule_action,
                        count=len(found),
                        field_path=field_path,
                    )
                )
                if rule_action == GuardrailAction.REDACT:
                    current = pattern.sub(replacement, current)
                elif rule_action == GuardrailAction.BLOCK:
                    blocked = True
                    block_reason = f"Request blocked by guardrail: {rule_name}"

        return current, blocked, block_reason

    def evaluate_payload(self, payload: dict[str, Any]) -> GuardrailOutcome:
        """Inspect and optionally redact/block an OpenAI or Anthropic inference payload."""
        if not self._cfg.enabled:
            return GuardrailOutcome(blocked=False, block_reason="", payload=payload, matches=())

        cloned = copy.deepcopy(payload)
        matches: list[GuardrailMatch] = []
        blocked = False
        block_reason = ""

        # Chat messages (OpenAI / Anthropic)
        messages = cloned.get("messages")
        if isinstance(messages, list):
            for idx, msg in enumerate(messages):
                if not isinstance(msg, dict):
                    continue
                content = msg.get("content")
                if isinstance(content, str):
                    new_text, is_blk, reason = self._inspect_text(
                        content, f"messages[{idx}].content", matches
                    )
                    msg["content"] = new_text
                    if is_blk and not blocked:
                        blocked, block_reason = True, reason
                elif isinstance(content, list):
                    for part_idx, part in enumerate(content):
                        if isinstance(part, dict) and isinstance(part.get("text"), str):
                            new_text, is_blk, reason = self._inspect_text(
                                part["text"],
                                f"messages[{idx}].content[{part_idx}].text",
                                matches,
                            )
                            part["text"] = new_text
                            if is_blk and not blocked:
                                blocked, block_reason = True, reason

        # System prompt (Anthropic top-level `system` and Responses `instructions`)
        for top_field in ("system", "instructions"):
            if isinstance(cloned.get(top_field), str):
                new_val, is_blk, reason = self._inspect_text(cloned[top_field], top_field, matches)
                cloned[top_field] = new_val
                if is_blk and not blocked:
                    blocked, block_reason = True, reason

        # Embeddings / Responses `input` (str, list[str], or list[message/content dicts])
        inp = cloned.get("input")
        if isinstance(inp, str):
            new_inp, is_blk, reason = self._inspect_text(inp, "input", matches)
            cloned["input"] = new_inp
            if is_blk and not blocked:
                blocked, block_reason = True, reason
        elif isinstance(inp, list):
            for idx, item in enumerate(inp):
                if isinstance(item, str):
                    new_item, is_blk, reason = self._inspect_text(item, f"input[{idx}]", matches)
                    inp[idx] = new_item
                    if is_blk and not blocked:
                        blocked, block_reason = True, reason
                elif isinstance(item, dict):
                    content = item.get("content")
                    if isinstance(content, str):
                        new_content, is_blk, reason = self._inspect_text(
                            content, f"input[{idx}].content", matches
                        )
                        item["content"] = new_content
                        if is_blk and not blocked:
                            blocked, block_reason = True, reason
                    elif isinstance(content, list):
                        for part_idx, part in enumerate(content):
                            if isinstance(part, dict) and isinstance(part.get("text"), str):
                                new_part, is_blk, reason = self._inspect_text(
                                    part["text"],
                                    f"input[{idx}].content[{part_idx}].text",
                                    matches,
                                )
                                part["text"] = new_part
                                if is_blk and not blocked:
                                    blocked, block_reason = True, reason
                    if isinstance(item.get("text"), str):
                        new_txt, is_blk, reason = self._inspect_text(
                            item["text"], f"input[{idx}].text", matches
                        )
                        item["text"] = new_txt
                        if is_blk and not blocked:
                            blocked, block_reason = True, reason

        return GuardrailOutcome(
            blocked=blocked,
            block_reason=block_reason,
            payload=cloned,
            matches=tuple(matches),
        )
