"""Wire-protocol translation (OpenAI <-> Anthropic), token estimation, and cost calculation."""

from __future__ import annotations

import json
import mimetypes
import time
import uuid
from typing import Any

from aegis_gate.models import ModelPricing


def _parse_data_uri(url: str) -> tuple[str, str] | None:
    """Parse a base64 `data:<media_type>;base64,<payload>` URI."""
    if not url.startswith("data:") or "," not in url:
        return None
    meta, data = url[5:].split(",", 1)
    if ";base64" not in meta.lower():
        return None
    media_type = meta.split(";", 1)[0].strip() or "application/octet-stream"
    return media_type, data.strip()


def _parse_tool_arguments(raw_args: Any) -> dict[str, Any]:
    """Normalize OpenAI function `arguments` (JSON string or dict) to a JSON object."""
    if isinstance(raw_args, dict):
        return raw_args
    if isinstance(raw_args, str):
        text = raw_args.strip()
        if not text:
            return {}
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return parsed
            return {"value": parsed}
        except json.JSONDecodeError:
            return {"raw": raw_args}
    return {}


def _extract_image_url(part: dict[str, Any]) -> str:
    img = part.get("image_url")
    if isinstance(img, str):
        return img.strip()
    if isinstance(img, dict) and isinstance(img.get("url"), str):
        return str(img["url"]).strip()
    return ""


def _openai_content_to_anthropic_blocks(content: Any) -> list[dict[str, Any]]:
    """Convert OpenAI message `content` (string or multimodal list) into Anthropic blocks."""
    if isinstance(content, str):
        return [{"type": "text", "text": content}] if content else []
    if not isinstance(content, list):
        return []
    blocks: list[dict[str, Any]] = []
    for part in content:
        if not isinstance(part, dict):
            continue
        ptype = part.get("type")
        if ptype == "text" and isinstance(part.get("text"), str):
            blocks.append({"type": "text", "text": part["text"]})
        elif ptype == "image_url":
            url = _extract_image_url(part)
            if not url:
                continue
            parsed_uri = _parse_data_uri(url)
            if parsed_uri is not None:
                media_type, b64_data = parsed_uri
                blocks.append(
                    {
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": media_type,
                            "data": b64_data,
                        },
                    }
                )
            else:
                blocks.append({"type": "image", "source": {"type": "url", "url": url}})
        elif isinstance(part.get("text"), str):
            blocks.append({"type": "text", "text": part["text"]})
    return blocks


def _openai_content_to_gemini_parts(content: Any) -> list[dict[str, Any]]:
    """Convert OpenAI message `content` (string or multimodal list) into Gemini `parts`."""
    if isinstance(content, str):
        return [{"text": content}] if content else []
    if not isinstance(content, list):
        return []
    parts: list[dict[str, Any]] = []
    for part in content:
        if not isinstance(part, dict):
            continue
        ptype = part.get("type")
        if ptype == "image_url":
            url = _extract_image_url(part)
            if not url:
                continue
            parsed_uri = _parse_data_uri(url)
            if parsed_uri is not None:
                media_type, b64_data = parsed_uri
                parts.append({"inlineData": {"mimeType": media_type, "data": b64_data}})
            else:
                guessed, _ = mimetypes.guess_type(url.split("?", 1)[0])
                parts.append({"fileData": {"mimeType": guessed or "image/jpeg", "fileUri": url}})
        elif isinstance(part.get("text"), str):
            parts.append({"text": part["text"]})
    return parts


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
    """Translate an OpenAI `/v1/chat/completions` request into Anthropic `/v1/messages`.

    Preserves system prompts, multimodal `image_url` parts, `tools`, `tool_choice`,
    assistant `tool_calls` (`tool_use`), and `role="tool"` (`tool_result`) messages.
    """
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
        elif role == "tool":
            tool_use_id = str(msg.get("tool_call_id", ""))
            tool_content: Any = content if isinstance(content, str | list) else str(content)
            tr_block: dict[str, Any] = {
                "type": "tool_result",
                "tool_use_id": tool_use_id,
                "content": tool_content,
            }
            if (
                anth_messages
                and anth_messages[-1]["role"] == "user"
                and isinstance(anth_messages[-1]["content"], list)
                and all(
                    isinstance(b, dict) and b.get("type") == "tool_result"
                    for b in anth_messages[-1]["content"]
                )
            ):
                anth_messages[-1]["content"].append(tr_block)
            else:
                anth_messages.append({"role": "user", "content": [tr_block]})
        elif role == "assistant" and isinstance(msg.get("tool_calls"), list) and msg["tool_calls"]:
            blocks = _openai_content_to_anthropic_blocks(content)
            for tc in msg["tool_calls"]:
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function", {})
                if not isinstance(fn, dict):
                    continue
                blocks.append(
                    {
                        "type": "tool_use",
                        "id": str(tc.get("id", f"toolu_{uuid.uuid4().hex[:12]}")),
                        "name": str(fn.get("name", "")),
                        "input": _parse_tool_arguments(fn.get("arguments", "{}")),
                    }
                )
            anth_messages.append({"role": "assistant", "content": blocks})
        else:
            mapped_role = "assistant" if role == "assistant" else "user"
            if isinstance(content, str):
                anth_messages.append({"role": mapped_role, "content": content})
            elif isinstance(content, list):
                anth_messages.append(
                    {"role": mapped_role, "content": _openai_content_to_anthropic_blocks(content)}
                )
            else:
                anth_messages.append({"role": mapped_role, "content": ""})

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

    tools_raw = payload.get("tools")
    if isinstance(tools_raw, list) and tools_raw:
        anth_tools: list[dict[str, Any]] = []
        for tool in tools_raw:
            if not isinstance(tool, dict):
                continue
            fn = tool.get("function") if tool.get("type") == "function" else tool
            if not isinstance(fn, dict) or not fn.get("name"):
                continue
            anth_tool: dict[str, Any] = {
                "name": str(fn["name"]),
                "input_schema": fn.get("parameters", {"type": "object", "properties": {}}),
            }
            if isinstance(fn.get("description"), str):
                anth_tool["description"] = fn["description"]
            anth_tools.append(anth_tool)
        if anth_tools:
            out["tools"] = anth_tools

    tc_raw = payload.get("tool_choice")
    if isinstance(tc_raw, str):
        choice_map = {"auto": "auto", "required": "any", "none": "none"}
        if tc_raw in choice_map:
            out["tool_choice"] = {"type": choice_map[tc_raw]}
    elif isinstance(tc_raw, dict) and tc_raw.get("type") == "function":
        fn_obj = tc_raw.get("function")
        if isinstance(fn_obj, dict) and fn_obj.get("name"):
            out["tool_choice"] = {"type": "tool", "name": str(fn_obj["name"])}

    return out


def anthropic_to_openai_response(anth_body: dict[str, Any], requested_model: str) -> dict[str, Any]:
    """Translate an Anthropic `/v1/messages` response into OpenAI chat.completion JSON."""
    text_chunks: list[str] = []
    tool_calls: list[dict[str, Any]] = []
    for block in anth_body.get("content", []):
        if not isinstance(block, dict):
            continue
        btype = block.get("type")
        if btype == "text":
            text_chunks.append(str(block.get("text", "")))
        elif btype == "tool_use":
            tool_calls.append(
                {
                    "id": str(block.get("id", f"call_{uuid.uuid4().hex[:12]}")),
                    "type": "function",
                    "function": {
                        "name": str(block.get("name", "")),
                        "arguments": json.dumps(block.get("input", {}), ensure_ascii=False),
                    },
                }
            )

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
    if tool_calls and finish_reason == "stop":
        finish_reason = "tool_calls"

    msg_obj: dict[str, Any] = {
        "role": "assistant",
        "content": "".join(text_chunks) if text_chunks else (None if tool_calls else ""),
    }
    if tool_calls:
        msg_obj["tool_calls"] = tool_calls

    return {
        "id": f"chatcmpl-{anth_body.get('id', uuid.uuid4().hex[:16])}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": requested_model,
        "choices": [
            {
                "index": 0,
                "message": msg_obj,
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

    if ev_type == "content_block_start":
        block = parsed.get("content_block", {})
        if isinstance(block, dict) and block.get("type") == "tool_use":
            idx = int(parsed.get("index", 0))
            chunk = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": requested_model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": idx,
                                    "id": str(block.get("id", f"call_{uuid.uuid4().hex[:12]}")),
                                    "type": "function",
                                    "function": {
                                        "name": str(block.get("name", "")),
                                        "arguments": "",
                                    },
                                }
                            ]
                        },
                        "finish_reason": None,
                    }
                ],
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
        if delta.get("type") == "input_json_delta":
            idx = int(parsed.get("index", 0))
            partial = str(delta.get("partial_json", ""))
            chunk = {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": requested_model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "tool_calls": [{"index": idx, "function": {"arguments": partial}}]
                        },
                        "finish_reason": None,
                    }
                ],
            }
            return f"data: {json.dumps(chunk)}\n\n".encode(), usage_update

    if ev_type == "message_delta":
        usage = parsed.get("usage", {})
        if "output_tokens" in usage:
            usage_update["completion_tokens"] = int(usage["output_tokens"])
        stop_reason = str(parsed.get("delta", {}).get("stop_reason", "end_turn"))
        finish_map = {"tool_use": "tool_calls", "max_tokens": "length"}
        finish_reason = finish_map.get(stop_reason, "stop")
        chunk = {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": requested_model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": finish_reason}],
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
    """Translate an OpenAI `/v1/chat/completions` request into Gemini `generateContent` JSON.

    Preserves system instructions, multimodal `image_url` (`inlineData` / `fileData`),
    `tools` (`functionDeclarations`), `tool_choice` (`toolConfig`), `tool_calls` (`functionCall`),
    and `role="tool"` (`functionResponse`) messages.
    """
    system_parts: list[dict[str, Any]] = []
    contents: list[dict[str, Any]] = []
    call_id_to_name: dict[str, str] = {}

    for msg in payload.get("messages", []):
        if not isinstance(msg, dict):
            continue
        role = str(msg.get("role", "user"))
        content = msg.get("content", "")

        if role == "system":
            system_parts.extend(_openai_content_to_gemini_parts(content))
            continue

        if role == "tool":
            call_id = str(msg.get("tool_call_id", ""))
            fn_name = str(msg.get("name") or call_id_to_name.get(call_id) or "tool")
            resp_obj: dict[str, Any]
            if isinstance(content, dict):
                resp_obj = content
            elif isinstance(content, str):
                try:
                    parsed_c = json.loads(content)
                    resp_obj = parsed_c if isinstance(parsed_c, dict) else {"result": parsed_c}
                except json.JSONDecodeError:
                    resp_obj = {"result": content}
            else:
                resp_obj = {"result": str(content)}
            contents.append(
                {
                    "role": "user",
                    "parts": [{"functionResponse": {"name": fn_name, "response": resp_obj}}],
                }
            )
            continue

        parts = _openai_content_to_gemini_parts(content)
        if role == "assistant" and isinstance(msg.get("tool_calls"), list):
            for tc in msg["tool_calls"]:
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function", {})
                if not isinstance(fn, dict):
                    continue
                fn_name = str(fn.get("name", ""))
                if tc.get("id") and fn_name:
                    call_id_to_name[str(tc["id"])] = fn_name
                parts.append(
                    {
                        "functionCall": {
                            "name": fn_name,
                            "args": _parse_tool_arguments(fn.get("arguments", "{}")),
                        }
                    }
                )

        gemini_role = "model" if role == "assistant" else "user"
        contents.append({"role": gemini_role, "parts": parts or [{"text": ""}]})

    out: dict[str, Any] = {"contents": contents}
    if system_parts:
        out["systemInstruction"] = {"parts": system_parts}

    tools_raw = payload.get("tools")
    if isinstance(tools_raw, list) and tools_raw:
        decls: list[dict[str, Any]] = []
        for tool in tools_raw:
            if not isinstance(tool, dict):
                continue
            fn = tool.get("function") if tool.get("type") == "function" else tool
            if not isinstance(fn, dict) or not fn.get("name"):
                continue
            decl: dict[str, Any] = {"name": str(fn["name"])}
            if isinstance(fn.get("description"), str):
                decl["description"] = fn["description"]
            if isinstance(fn.get("parameters"), dict):
                decl["parameters"] = fn["parameters"]
            decls.append(decl)
        if decls:
            out["tools"] = [{"functionDeclarations": decls}]

    tc_raw = payload.get("tool_choice")
    if isinstance(tc_raw, str):
        mode_map = {"auto": "AUTO", "none": "NONE", "required": "ANY"}
        if tc_raw in mode_map:
            out["toolConfig"] = {"functionCallingConfig": {"mode": mode_map[tc_raw]}}
    elif isinstance(tc_raw, dict) and tc_raw.get("type") == "function":
        fn_obj = tc_raw.get("function")
        if isinstance(fn_obj, dict) and fn_obj.get("name"):
            out["toolConfig"] = {
                "functionCallingConfig": {
                    "mode": "ANY",
                    "allowedFunctionNames": [str(fn_obj["name"])],
                }
            }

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
    tool_calls: list[dict[str, Any]] = []
    finish_reason = "stop"
    candidates = gemini_body.get("candidates", [])
    if isinstance(candidates, list) and candidates:
        first = candidates[0]
        if isinstance(first, dict):
            content = first.get("content", {})
            for part in content.get("parts", []):
                if not isinstance(part, dict):
                    continue
                if isinstance(part.get("text"), str):
                    text_chunks.append(part["text"])
                elif isinstance(part.get("functionCall"), dict):
                    fc = part["functionCall"]
                    tool_calls.append(
                        {
                            "id": f"call_{uuid.uuid4().hex[:12]}",
                            "type": "function",
                            "function": {
                                "name": str(fc.get("name", "")),
                                "arguments": json.dumps(fc.get("args", {}), ensure_ascii=False),
                            },
                        }
                    )
            raw_finish = str(first.get("finishReason", "STOP")).upper()
            finish_map = {"STOP": "stop", "MAX_TOKENS": "length", "SAFETY": "content_filter"}
            finish_reason = finish_map.get(raw_finish, "stop")

    if tool_calls and finish_reason == "stop":
        finish_reason = "tool_calls"

    meta = gemini_body.get("usageMetadata", {})
    prompt_tokens = int(meta.get("promptTokenCount", 0) or 0)
    completion_tokens = int(meta.get("candidatesTokenCount", 0) or 0)
    total_tokens = int(meta.get("totalTokenCount", prompt_tokens + completion_tokens) or 0)

    msg_obj: dict[str, Any] = {
        "role": "assistant",
        "content": "".join(text_chunks) if text_chunks else (None if tool_calls else ""),
    }
    if tool_calls:
        msg_obj["tool_calls"] = tool_calls

    return {
        "id": f"chatcmpl-gem-{uuid.uuid4().hex[:14]}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": requested_model,
        "choices": [
            {
                "index": 0,
                "message": msg_obj,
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
    tool_calls: list[dict[str, Any]] = []
    finished = False
    finish_reason: str | None = None
    candidates = parsed.get("candidates", [])
    if isinstance(candidates, list) and candidates:
        first = candidates[0]
        if isinstance(first, dict):
            for idx, part in enumerate(first.get("content", {}).get("parts", [])):
                if not isinstance(part, dict):
                    continue
                if isinstance(part.get("text"), str):
                    text_chunks.append(part["text"])
                elif isinstance(part.get("functionCall"), dict):
                    fc = part["functionCall"]
                    tool_calls.append(
                        {
                            "index": idx,
                            "id": f"call_{uuid.uuid4().hex[:12]}",
                            "type": "function",
                            "function": {
                                "name": str(fc.get("name", "")),
                                "arguments": json.dumps(fc.get("args", {}), ensure_ascii=False),
                            },
                        }
                    )
            if first.get("finishReason"):
                finished = True
                if tool_calls:
                    finish_reason = "tool_calls"
                else:
                    finish_reason = "length" if first["finishReason"] == "MAX_TOKENS" else "stop"

    delta: dict[str, Any] = {}
    if text_chunks:
        delta["content"] = "".join(text_chunks)
    if tool_calls:
        delta["tool_calls"] = tool_calls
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


def build_responses_object(
    *,
    response_id: str,
    message_id: str,
    requested_model: str,
    text: str,
    prompt_tokens: int,
    completion_tokens: int,
    total_tokens: int | None = None,
    status: str = "completed",
    created_at: int | None = None,
) -> dict[str, Any]:
    """Construct an OpenAI `/v1/responses` response resource."""
    total = total_tokens if total_tokens is not None else prompt_tokens + completion_tokens
    output: list[dict[str, Any]] = []
    if status == "completed" or text:
        output.append(
            {
                "id": message_id,
                "type": "message",
                "status": status,
                "role": "assistant",
                "content": [{"type": "output_text", "text": text}],
            }
        )
    return {
        "id": response_id,
        "object": "response",
        "created_at": int(time.time()) if created_at is None else created_at,
        "status": status,
        "model": requested_model,
        "output_text": text,
        "output": output,
        "usage": {
            "input_tokens": prompt_tokens,
            "output_tokens": completion_tokens,
            "total_tokens": total,
        },
    }


def format_responses_sse_event(event_type: str, payload: dict[str, Any]) -> bytes:
    """Format one OpenAI `/v1/responses` Server-Sent Event frame."""
    body = {"type": event_type, **payload}
    return f"event: {event_type}\ndata: {json.dumps(body, ensure_ascii=False)}\n\n".encode()


def extract_chat_sse_delta(event_data: str) -> tuple[str, dict[str, int], bool]:
    """Extract `(delta_text, usage_update, is_done)` from an OpenAI chat SSE `data:` payload."""
    if event_data.strip() == "[DONE]":
        return "", {}, True
    try:
        parsed = json.loads(event_data)
    except json.JSONDecodeError:
        return "", {}, False
    if not isinstance(parsed, dict):
        return "", {}, False

    usage_update: dict[str, int] = {}
    usage = parsed.get("usage")
    if isinstance(usage, dict):
        if "prompt_tokens" in usage or "input_tokens" in usage:
            usage_update["prompt_tokens"] = int(
                usage.get("prompt_tokens", usage.get("input_tokens", 0)) or 0
            )
        if "completion_tokens" in usage or "output_tokens" in usage:
            usage_update["completion_tokens"] = int(
                usage.get("completion_tokens", usage.get("output_tokens", 0)) or 0
            )

    delta_text = ""
    choices = parsed.get("choices")
    if isinstance(choices, list) and choices:
        first = choices[0]
        if isinstance(first, dict):
            delta = first.get("delta")
            if isinstance(delta, dict) and isinstance(delta.get("content"), str):
                delta_text = delta["content"]
    return delta_text, usage_update, False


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
    return build_responses_object(
        response_id=f"resp_{uuid.uuid4().hex[:16]}",
        message_id=f"msg_{uuid.uuid4().hex[:12]}",
        requested_model=requested_model,
        text=text,
        prompt_tokens=prompt_toks,
        completion_tokens=comp_toks,
        total_tokens=total_toks,
    )
