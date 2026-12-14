"""Wire-protocol translation (OpenAI <-> Anthropic), token estimation, and cost calculation."""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

from aegis_gate.models import ModelPricing


def estimate_tokens_from_text(text: str) -> int:
    """Fast heuristic token estimator (~4 chars/token) for pre-flight TPM admission."""
    if not text:
        return 0
    return max(1, (len(text) + 3) // 4)


def estimate_request_tokens(payload: dict[str, Any]) -> int:
    """Estimate input tokens for an OpenAI or Anthropic JSON request body."""
    total = 0
    messages = payload.get("messages")
    if isinstance(messages, list):
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            total += 4  # message framing overhead
            content = msg.get("content")
            if isinstance(content, str):
                total += estimate_tokens_from_text(content)
            elif isinstance(content, list):
                for part in content:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        total += estimate_tokens_from_text(part["text"])
    if isinstance(payload.get("system"), str):
        total += estimate_tokens_from_text(payload["system"])
    inp = payload.get("input")
    if isinstance(inp, str):
        total += estimate_tokens_from_text(inp)
    elif isinstance(inp, list):
        for item in inp:
            if isinstance(item, str):
                total += estimate_tokens_from_text(item)
    return max(1, total)


def calculate_cost_usd(
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
    pricing: dict[str, ModelPricing],
) -> float:
    """Calculate USD cost for a completion using exact or prefix-matched model pricing."""
    rate = pricing.get(model)
    if rate is None:
        # Prefix match e.g. `gpt-4o-2024-08-06` -> `gpt-4o`
        for known, known_rate in sorted(pricing.items(), key=lambda kv: len(kv[0]), reverse=True):
            if model.startswith(known):
                rate = known_rate
                break
    if rate is None:
        return 0.0
    return (prompt_tokens / 1_000_000.0) * rate.input_per_million + (
        completion_tokens / 1_000_000.0
    ) * rate.output_per_million


def openai_to_anthropic_request(payload: dict[str, Any], resolved_model: str) -> dict[str, Any]:
    """Translate an OpenAI `/v1/chat/completions` request into Anthropic `/v1/messages`."""
    system_parts: list[str] = []
    anth_messages: list[dict[str, Any]] = []

    for msg in payload.get("messages", []):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role", "user"))
        content = msg.get("content", "")
        if role == "system":
            if isinstance(content, str):
                system_parts.append(content)
            elif isinstance(content, list):
                for part in content:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        system_parts.append(part["text"])
        else:
            mapped_role = "assistant" if role == "assistant" else "user"
            anth_messages.append({"role": mapped_role, "content": content})

    out: dict[str, Any] = {
        "model": resolved_model,
        "max_tokens": int(
            payload.get("max_tokens") or payload.get("max_completion_tokens") or 1024
        ),
        "messages": anth_messages,
    }
    if system_parts:
        out["system"] = "\n\n".join(system_parts)
    if "temperature" in payload:
        out["temperature"] = payload["temperature"]
    if "top_p" in payload:
        out["top_p"] = payload["top_p"]
    if payload.get("stream"):
        out["stream"] = True
    return out


def anthropic_to_openai_response(anth_body: dict[str, Any], requested_model: str) -> dict[str, Any]:
    """Translate an Anthropic `/v1/messages` response into OpenAI chat.completion JSON."""
    text_chunks: list[str] = []
    for block in anth_body.get("content", []):
        if isinstance(block, dict) and block.get("type") == "text":
            text_chunks.append(str(block.get("text", "")))

    usage = anth_body.get("usage", {})
    prompt_tokens = int(usage.get("input_tokens", 0))
    completion_tokens = int(usage.get("output_tokens", 0))

    stop_reason_map = {
        "end_turn": "stop",
        "max_tokens": "length",
        "stop_sequence": "stop",
        "tool_use": "tool_calls",
    }
    finish_reason = stop_reason_map.get(str(anth_body.get("stop_reason", "end_turn")), "stop")

    return {
        "id": f"chatcmpl-{anth_body.get('id', uuid.uuid4().hex[:16])}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": requested_model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "".join(text_chunks)},
                "finish_reason": finish_reason,
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }


def translate_anthropic_sse_event(
    event_data: str,
    completion_id: str,
    requested_model: str,
) -> tuple[bytes | None, dict[str, int]]:
    """Translate one Anthropic SSE `data:` JSON line into an OpenAI SSE chunk.

    Returns `(openai_sse_bytes_or_None, token_usage_update)`.
    """
    usage_update: dict[str, int] = {}
    try:
        parsed = json.loads(event_data)
    except json.JSONDecodeError:
        return None, usage_update

    ev_type = parsed.get("type")
    if ev_type == "message_start":
        msg = parsed.get("message", {})
        usage = msg.get("usage", {})
        if "input_tokens" in usage:
            usage_update["prompt_tokens"] = int(usage["input_tokens"])
        chunk = {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": requested_model,
            "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}],
        }
        return f"data: {json.dumps(chunk)}\n\n".encode(), usage_update

    if ev_type == "content_block_delta":
        delta = parsed.get("delta", {})
        if delta.get("type") == "text_delta":
            text = str(delta.get("text", ""))
            chunk = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": requested_model,
                "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}],
            }
            return f"data: {json.dumps(chunk)}\n\n".encode(), usage_update

    if ev_type == "message_delta":
        usage = parsed.get("usage", {})
        if "output_tokens" in usage:
            usage_update["completion_tokens"] = int(usage["output_tokens"])
        chunk = {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": requested_model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        }
        return f"data: {json.dumps(chunk)}\n\n".encode(), usage_update

    if ev_type == "message_stop":
        return b"data: [DONE]\n\n", usage_update

    return None, usage_update


def extract_openai_usage(body: dict[str, Any]) -> tuple[int, int, int]:
    """Extract `(prompt_tokens, completion_tokens, total_tokens)` from an OpenAI response."""
    usage = body.get("usage")
    if not isinstance(usage, dict):
        return 0, 0, 0
    prompt = int(usage.get("prompt_tokens", usage.get("input_tokens", 0)) or 0)
    completion = int(usage.get("completion_tokens", usage.get("output_tokens", 0)) or 0)
    total = int(usage.get("total_tokens", prompt + completion) or (prompt + completion))
    return prompt, completion, total


def openai_to_gemini_request(payload: dict[str, Any]) -> dict[str, Any]:
    """Translate an OpenAI `/v1/chat/completions` request into Gemini `generateContent` JSON."""
    system_parts: list[dict[str, str]] = []
    contents: list[dict[str, Any]] = []

    for msg in payload.get("messages", []):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role", "user"))
        content = msg.get("content", "")
        text_parts: list[dict[str, str]] = []
        if isinstance(content, str):
            text_parts.append({"text": content})
        elif isinstance(content, list):
            for part in content:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    text_parts.append({"text": part["text"]})

        if role == "system":
            system_parts.extend(text_parts)
        else:
            gemini_role = "model" if role == "assistant" else "user"
            contents.append({"role": gemini_role, "parts": text_parts or [{"text": ""}]})

    out: dict[str, Any] = {"contents": contents}
    if system_parts:
        out["systemInstruction"] = {"parts": system_parts}

    gen_cfg: dict[str, Any] = {}
    if "temperature" in payload:
        gen_cfg["temperature"] = payload["temperature"]
    if "top_p" in payload:
        gen_cfg["topP"] = payload["top_p"]
    if "max_tokens" in payload or "max_completion_tokens" in payload:
        gen_cfg["maxOutputTokens"] = int(
            payload.get("max_tokens") or payload.get("max_completion_tokens") or 1024
        )
    if gen_cfg:
        out["generationConfig"] = gen_cfg
    return out


def gemini_to_openai_response(gemini_body: dict[str, Any], requested_model: str) -> dict[str, Any]:
    """Translate a Gemini `generateContent` response into OpenAI `chat.completion` JSON."""
    text_chunks: list[str] = []
    finish_reason = "stop"
    candidates = gemini_body.get("candidates", [])
    if isinstance(candidates, list) and candidates:
        first = candidates[0]
        if isinstance(first, dict):
            content = first.get("content", {})
            for part in content.get("parts", []):
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    text_chunks.append(part["text"])
            raw_finish = str(first.get("finishReason", "STOP")).upper()
            finish_map = {"STOP": "stop", "MAX_TOKENS": "length", "SAFETY": "content_filter"}
            finish_reason = finish_map.get(raw_finish, "stop")

    meta = gemini_body.get("usageMetadata", {})
    prompt_tokens = int(meta.get("promptTokenCount", 0) or 0)
    completion_tokens = int(meta.get("candidatesTokenCount", 0) or 0)
    total_tokens = int(meta.get("totalTokenCount", prompt_tokens + completion_tokens) or 0)

    return {
        "id": f"chatcmpl-gem-{uuid.uuid4().hex[:14]}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": requested_model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "".join(text_chunks)},
                "finish_reason": finish_reason,
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
        },
    }


def translate_gemini_sse_event(
    event_data: str,
    completion_id: str,
    requested_model: str,
) -> tuple[bytes | None, dict[str, int], bool]:
    """Translate one Gemini `streamGenerateContent?alt=sse` JSON data line to OpenAI SSE.

    Returns `(openai_sse_bytes_or_None, token_usage_update, is_finished)`.
    """
    usage_update: dict[str, int] = {}
    try:
        parsed = json.loads(event_data)
    except json.JSONDecodeError:
        return None, usage_update, False

    meta = parsed.get("usageMetadata", {})
    if isinstance(meta, dict):
        if "promptTokenCount" in meta:
            usage_update["prompt_tokens"] = int(meta["promptTokenCount"])
        if "candidatesTokenCount" in meta:
            usage_update["completion_tokens"] = int(meta["candidatesTokenCount"])

    text_chunks: list[str] = []
    finished = False
    finish_reason: str | None = None
    candidates = parsed.get("candidates", [])
    if isinstance(candidates, list) and candidates:
        first = candidates[0]
        if isinstance(first, dict):
            for part in first.get("content", {}).get("parts", []):
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    text_chunks.append(part["text"])
            if first.get("finishReason"):
                finished = True
                finish_reason = "length" if first["finishReason"] == "MAX_TOKENS" else "stop"

    delta: dict[str, Any] = {}
    if text_chunks:
        delta["content"] = "".join(text_chunks)
    if not delta and not finished:
        return None, usage_update, False

    chunk = {
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": int(time.time()),
        "model": requested_model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
    }
    encoded = f"data: {json.dumps(chunk)}\n\n".encode()
    if finished:
        encoded += b"data: [DONE]\n\n"
    return encoded, usage_update, finished


def responses_to_chat_request(payload: dict[str, Any]) -> dict[str, Any]:
    """Normalize an OpenAI `/v1/responses` request into `/v1/chat/completions` shape."""
    messages: list[dict[str, Any]] = []
    if isinstance(payload.get("instructions"), str) and payload["instructions"].strip():
        messages.append({"role": "system", "content": payload["instructions"]})

    inp = payload.get("input", "")
    if isinstance(inp, str):
        messages.append({"role": "user", "content": inp})
    elif isinstance(inp, list):
        for item in inp:
            if isinstance(item, str):
                messages.append({"role": "user", "content": item})
            elif isinstance(item, dict):
                role = str(item.get("role", "user"))
                content = item.get("content", "")
                if isinstance(content, list):
                    texts = [
                        str(p.get("text", ""))
                        for p in content
                        if isinstance(p, dict) and isinstance(p.get("text"), str)
                    ]
                    messages.append({"role": role, "content": "\n".join(texts)})
                else:
                    messages.append({"role": role, "content": str(content)})

    chat_req: dict[str, Any] = {
        "model": payload.get("model", ""),
        "messages": messages or [{"role": "user", "content": ""}],
    }
    if "temperature" in payload:
        chat_req["temperature"] = payload["temperature"]
    if "top_p" in payload:
        chat_req["top_p"] = payload["top_p"]
    if "max_output_tokens" in payload:
        chat_req["max_tokens"] = payload["max_output_tokens"]
    if payload.get("stream"):
        chat_req["stream"] = True
    return chat_req


def chat_to_responses_payload(chat_body: dict[str, Any], requested_model: str) -> dict[str, Any]:
    """Convert an OpenAI `chat.completion` JSON response into an OpenAI `response` object."""
    text = ""
    choices = chat_body.get("choices", [])
    if isinstance(choices, list) and choices:
        first = choices[0]
        if isinstance(first, dict):
            msg = first.get("message", {})
            if isinstance(msg, dict) and isinstance(msg.get("content"), str):
                text = msg["content"]

    prompt_toks, comp_toks, total_toks = extract_openai_usage(chat_body)
    resp_id = f"resp_{uuid.uuid4().hex[:16]}"
    return {
        "id": resp_id,
        "object": "response",
        "created_at": int(time.time()),
        "status": "completed",
        "model": requested_model,
        "output_text": text,
        "output": [
            {
                "id": f"msg_{uuid.uuid4().hex[:12]}",
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [{"type": "output_text", "text": text}],
            }
        ],
        "usage": {
            "input_tokens": prompt_toks,
            "output_tokens": comp_toks,
            "total_tokens": total_toks,
        },
    }
