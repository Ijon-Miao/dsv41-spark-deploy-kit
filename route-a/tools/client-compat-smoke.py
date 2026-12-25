#!/usr/bin/env python3
"""client-compat-smoke.py - explicit maintenance-window protocol compatibility smoke.

WARNING: THIS TOOL SENDS INFERENCE POST REQUESTS (/v1/chat/completions,
/v1/messages, /v1/responses, /v1/tokenize). It is NOT part of the read-only
patrol (scripts/verify-route-a.sh) and must NOT be added to automatic CI against
production. Run it only in an explicit maintenance window.

Covers 16 cases across OpenAI Chat, OpenAI Responses, Anthropic Messages and
vLLM tokenize/detokenize:
  Chat:       non-stream, stream, stream+include_usage, tool_calls, thinking_budget
  Responses:  non-stream, stream, previous_response_id chain (+GET/DELETE),
              function_call, reasoning.effort=33 + thinking_budget
  Anthropic:  non-stream thinking, typed SSE stream, tool_use, count_tokens
  vLLM:       tokenize (preflight fields) and detokenize round-trip

Key handling: read from an environment variable (ROUTE_A_API_KEY / TF_API_KEY /
TENSORFOLD_API_KEY, or --key-env NAME) or --key-file. The key is never printed,
logged or written. --dry-run constructs every request without reading the key
and without opening a socket.

Exit codes: 0 PASS, 1 WARN (assertions passed with soft warnings), 2 FAIL.

Usage:
  python client-compat-smoke.py --dry-run
  python client-compat-smoke.py --base-url http://127.0.0.1:8888 --key-file /run/dsv41-flash/api-key
  python client-compat-smoke.py --self-test
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import re
import ssl
import sys
import time
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

EXIT_PASS = 0
EXIT_WARN = 1
EXIT_FAIL = 2

DEFAULT_BASE_URL = "http://127.0.0.1:8888"
DEFAULT_MODEL = "DeepSeek-V4.1-Flash-1214-Uncensored"
DEFAULT_TIMEOUT = 180.0
KEY_ENV_NAMES = ("ROUTE_A_API_KEY", "TF_API_KEY", "TENSORFOLD_API_KEY")
LABEL_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

ALIGN_TOKENS = 2048
RESERVE_TOKENS = 50

# ---------------------------------------------------------------------------
# request construction: 16 cases
# ---------------------------------------------------------------------------


@dataclass
class RequestSpec:
    """One HTTP request, possibly carrying placeholders resolved at run time."""

    method: str
    path: str
    body: Optional[Any] = None
    stream: bool = False
    note: str = ""


@dataclass
class ResponseRecord:
    """One response, parsed for JSON or SSE."""

    method: str
    path: str
    status: int = 0
    headers: Dict[str, str] = field(default_factory=dict)
    json_body: Any = None
    events: List[Dict[str, Any]] = field(default_factory=list)
    sse_done: bool = False
    comments: int = 0
    error: str = ""
    excerpt: str = ""
    elapsed: float = 0.0


class Asserter:
    """Collects hard failures and soft warnings for one case."""

    def __init__(self) -> None:
        self.failures: List[str] = []
        self.warnings: List[str] = []

    def check(self, condition: Any, message: str) -> None:
        if not condition:
            self.failures.append(message)

    def warn(self, condition: Any, message: str) -> None:
        if not condition:
            self.warnings.append(message)


@dataclass
class Case:
    """A named smoke case: its requests and its verification function."""

    name: str
    protocol: str
    description: str
    specs: List[RequestSpec]
    verify: Callable[[List[ResponseRecord], Dict[str, Any], Asserter], None]


def get_path(obj: Any, *keys: Any, default: Any = None) -> Any:
    """Read a nested dict/list path safely (string keys index dicts, int keys index lists)."""
    cur = obj
    for key in keys:
        if isinstance(cur, dict) and key in cur:
            cur = cur[key]
        elif isinstance(cur, list) and isinstance(key, int) and -len(cur) <= key < len(cur):
            cur = cur[key]
        else:
            return default
    return cur


def align_forward(n: int, align: int) -> int:
    """Same rounding as server/admission.zig alignForward."""
    if align <= 1:
        return n
    rem = n % align
    return n if rem == 0 else n + (align - rem)


def text_of_message_output(body: Any) -> str:
    """Concatenate output_text parts of a Responses response body."""
    parts: List[str] = []
    output = body.get("output") if isinstance(body, dict) else None
    if not isinstance(output, list):
        return ""
    for item in output:
        if not isinstance(item, dict) or item.get("type") != "message":
            continue
        content = item.get("content")
        if not isinstance(content, list):
            continue
        for part in content:
            if isinstance(part, dict) and part.get("type") == "output_text" and isinstance(part.get("text"), str):
                parts.append(part["text"])
    return "".join(parts)


def build_cases(model: str) -> List[Case]:
    """Build the 16 smoke cases for `model`."""
    cases: List[Case] = []

    # ---- OpenAI Chat -----------------------------------------------------
    cases.append(
        Case(
            name="chat_nonstream",
            protocol="openai-chat",
            description="Chat non-stream reply with finish_reason=stop and usage details",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": model,
                        "messages": [{"role": "user", "content": "Reply with the single word OK."}],
                        "max_tokens": 32,
                        "temperature": 0,
                        "chat_template_kwargs": {"enable_thinking": False},
                    },
                )
            ],
            verify=verify_chat_nonstream,
        )
    )

    cases.append(
        Case(
            name="chat_stream",
            protocol="openai-chat",
            description="Chat SSE stream: role delta, content deltas, finish_reason and extras",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": model,
                        "messages": [{"role": "user", "content": "Reply with the single word OK."}],
                        "max_tokens": 32,
                        "temperature": 0,
                        "stream": True,
                        "chat_template_kwargs": {"enable_thinking": False},
                    },
                    stream=True,
                )
            ],
            verify=verify_chat_stream,
        )
    )

    cases.append(
        Case(
            name="chat_stream_usage",
            protocol="openai-chat",
            description="Chat SSE with stream_options.include_usage: separate usage chunk",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": model,
                        "messages": [{"role": "user", "content": "Reply with the single word OK."}],
                        "max_tokens": 32,
                        "temperature": 0,
                        "stream": True,
                        "stream_options": {"include_usage": True},
                        "chat_template_kwargs": {"enable_thinking": False},
                    },
                    stream=True,
                )
            ],
            verify=verify_chat_stream_usage,
        )
    )

    weather_chat_tool = {
        "type": "function",
        "function": {
            "name": "get_weather",
            "description": "Return the weather for a city.",
            "parameters": {
                "type": "object",
                "properties": {"city": {"type": "string"}},
                "required": ["city"],
            },
        },
    }
    cases.append(
        Case(
            name="chat_tool_call",
            protocol="openai-chat",
            description="Chat function tool_call with finish_reason=tool_calls",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": model,
                        "messages": [{"role": "user", "content": "Call get_weather for Paris."}],
                        "tools": [weather_chat_tool],
                        "tool_choice": "required",
                        "max_tokens": 128,
                        "temperature": 0,
                        "chat_template_kwargs": {"enable_thinking": False},
                    },
                )
            ],
            verify=verify_chat_tool_call,
        )
    )

    cases.append(
        Case(
            name="chat_thinking_budget",
            protocol="openai-chat",
            description="Chat integer reasoning_effort=33 with thinking_budget=1024",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": model,
                        "messages": [{"role": "user", "content": "What is 17 * 23? Answer with just the number."}],
                        "max_tokens": 4096,
                        "thinking_budget": 1024,
                        "reasoning_effort": 33,
                        "temperature": 0,
                    },
                )
            ],
            verify=verify_chat_thinking_budget,
        )
    )

    # ---- OpenAI Responses ------------------------------------------------
    cases.append(
        Case(
            name="responses_nonstream",
            protocol="openai-responses",
            description="Responses non-stream: completed response, output_text and usage",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/responses",
                    {
                        "model": model,
                        "input": "Reply with the single word OK.",
                        "max_output_tokens": 32,
                        "temperature": 0,
                        "reasoning": {"effort": "none"},
                    },
                )
            ],
            verify=verify_responses_nonstream,
        )
    )

    cases.append(
        Case(
            name="responses_stream",
            protocol="openai-responses",
            description="Responses typed SSE: created/in_progress/deltas/completed with sequence numbers",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/responses",
                    {
                        "model": model,
                        "input": "Reply with the single word OK.",
                        "max_output_tokens": 32,
                        "temperature": 0,
                        "reasoning": {"effort": "none"},
                        "stream": True,
                    },
                    stream=True,
                )
            ],
            verify=verify_responses_stream,
        )
    )

    cases.append(
        Case(
            name="responses_previous_chain",
            protocol="openai-responses",
            description="Responses store chain: previous_response_id, GET and DELETE stored response",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/responses",
                    {
                        "model": model,
                        "input": "Remember the number 17. Reply with the single word OK.",
                        "max_output_tokens": 32,
                        "temperature": 0,
                        "reasoning": {"effort": "none"},
                    },
                    note="stores the response",
                ),
                RequestSpec(
                    "POST",
                    "/v1/responses",
                    {
                        "model": model,
                        "input": "What number did I ask you to remember? Reply with just the number.",
                        "previous_response_id": "__LAST_ID__",
                        "max_output_tokens": 32,
                        "temperature": 0,
                        "reasoning": {"effort": "none"},
                    },
                    note="chains from the first response",
                ),
                RequestSpec("GET", "/v1/responses/__LAST_ID__", note="fetch latest stored response"),
                RequestSpec("DELETE", "/v1/responses/__LAST_ID__", note="delete latest stored response"),
            ],
            verify=verify_responses_chain,
        )
    )

    weather_responses_tool = {
        "type": "function",
        "name": "get_weather",
        "description": "Return the weather for a city.",
        "parameters": {
            "type": "object",
            "properties": {"city": {"type": "string"}},
            "required": ["city"],
        },
    }
    cases.append(
        Case(
            name="responses_tool_call",
            protocol="openai-responses",
            description="Responses function_call item with parsed arguments",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/responses",
                    {
                        "model": model,
                        "input": "Call get_weather for Paris.",
                        "tools": [weather_responses_tool],
                        "tool_choice": "required",
                        "max_output_tokens": 128,
                        "temperature": 0,
                        "reasoning": {"effort": "none"},
                    },
                )
            ],
            verify=verify_responses_tool_call,
        )
    )

    cases.append(
        Case(
            name="responses_thinking_effort",
            protocol="openai-responses",
            description="Responses reasoning.effort=33 with thinking_budget=512",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/responses",
                    {
                        "model": model,
                        "input": "What is 17 * 23? Answer with just the number.",
                        "max_output_tokens": 4096,
                        "thinking_budget": 512,
                        "reasoning": {"effort": 33},
                        "temperature": 0,
                    },
                )
            ],
            verify=verify_responses_thinking,
        )
    )

    # ---- Anthropic Messages ---------------------------------------------
    cases.append(
        Case(
            name="anthropic_nonstream",
            protocol="anthropic",
            description="Anthropic non-stream with thinking enabled, budget_tokens and effort=33",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/messages",
                    {
                        "model": model,
                        "max_tokens": 4096,
                        "temperature": 0,
                        "messages": [{"role": "user", "content": "What is 17 * 23? Answer with just the number."}],
                        "thinking": {"type": "enabled", "budget_tokens": 512},
                        "output_config": {"effort": 33},
                    },
                )
            ],
            verify=verify_anthropic_nonstream,
        )
    )

    cases.append(
        Case(
            name="anthropic_stream",
            protocol="anthropic",
            description="Anthropic typed SSE: message_start/content_block/delta/message_delta/message_stop",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/messages",
                    {
                        "model": model,
                        "max_tokens": 4096,
                        "temperature": 0,
                        "stream": True,
                        "messages": [{"role": "user", "content": "Reply with the single word OK."}],
                        "thinking": {"type": "enabled", "budget_tokens": 256},
                    },
                    stream=True,
                )
            ],
            verify=verify_anthropic_stream,
        )
    )

    weather_anthropic_tool = {
        "name": "get_weather",
        "description": "Return the weather for a city.",
        "input_schema": {
            "type": "object",
            "properties": {"city": {"type": "string"}},
            "required": ["city"],
        },
    }
    cases.append(
        Case(
            name="anthropic_tool_use",
            protocol="anthropic",
            description="Anthropic custom function tool_use block with stop_reason=tool_use",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/messages",
                    {
                        "model": model,
                        "max_tokens": 4096,
                        "temperature": 0,
                        "messages": [{"role": "user", "content": "Call get_weather for Paris."}],
                        "tools": [weather_anthropic_tool],
                        "tool_choice": {"type": "any"},
                        "thinking": {"type": "disabled"},
                    },
                )
            ],
            verify=verify_anthropic_tool_use,
        )
    )

    cases.append(
        Case(
            name="anthropic_count_tokens",
            protocol="anthropic",
            description="Anthropic count_tokens with additive reply budget and pool concurrency",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/messages/count_tokens",
                    {
                        "model": model,
                        "messages": [{"role": "user", "content": "Reply with the single word OK."}],
                    },
                )
            ],
            verify=verify_anthropic_count_tokens,
        )
    )

    # ---- vLLM tokenize / detokenize -------------------------------------
    cases.append(
        Case(
            name="vllm_tokenize",
            protocol="vllm",
            description="vLLM tokenize: count matches count_tokens, preflight fields and formulas",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/tokenize",
                    {
                        "messages": [{"role": "user", "content": "Reply with the single word OK."}],
                        "chat_template_kwargs": {"enable_thinking": False},
                        "max_tokens": 1024,
                        "return_token_strs": True,
                    },
                )
            ],
            verify=verify_vllm_tokenize,
        )
    )

    cases.append(
        Case(
            name="vllm_detokenize",
            protocol="vllm",
            description="vLLM detokenize round-trip of the tokenize token ids",
            specs=[
                RequestSpec(
                    "POST",
                    "/v1/detokenize",
                    {"tokens": "__LAST_TOKENS__"},
                    note="tokens from the previous tokenize response",
                )
            ],
            verify=verify_vllm_detokenize,
        )
    )

    return cases


# ---------------------------------------------------------------------------
# verification functions
# ---------------------------------------------------------------------------


def _require_ok(record: ResponseRecord, asserter: Asserter, label: str = "") -> None:
    """Assert HTTP 200 without a transport error."""
    prefix = f"{label}: " if label else ""
    asserter.check(
        record.error == "" and record.status == 200,
        f"{prefix}HTTP {record.status} error={record.error!r} body={record.excerpt!r}",
    )


def _chat_data(record: ResponseRecord) -> List[Dict[str, Any]]:
    """All dict data payloads of a Chat SSE response."""
    return [e["data"] for e in record.events if isinstance(e.get("data"), dict)]


def _has_error_payload(data_items: List[Dict[str, Any]]) -> bool:
    """True when any streamed payload carries an error object."""
    for data in data_items:
        if isinstance(data.get("error"), dict):
            return True
    return False


def verify_chat_nonstream(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    t.check(body.get("object") == "chat.completion", f"object={body.get('object')!r} != chat.completion")
    choices = body.get("choices") if isinstance(body.get("choices"), list) else []
    t.check(len(choices) == 1, f"choices length={len(choices)} != 1")
    choice = choices[0] if choices and isinstance(choices[0], dict) else {}
    message = choice.get("message") if isinstance(choice.get("message"), dict) else {}
    t.check(message.get("role") == "assistant", f"message.role={message.get('role')!r} != assistant")
    content = message.get("content")
    t.check(isinstance(content, str) and content.strip() != "", "message.content is empty")
    t.check(choice.get("finish_reason") == "stop", f"finish_reason={choice.get('finish_reason')!r} != stop")
    usage = body.get("usage") if isinstance(body.get("usage"), dict) else {}
    prompt_tokens = usage.get("prompt_tokens")
    completion_tokens = usage.get("completion_tokens")
    t.check(isinstance(prompt_tokens, int) and prompt_tokens > 0, "usage.prompt_tokens missing/zero")
    t.check(isinstance(completion_tokens, int) and completion_tokens >= 0, "usage.completion_tokens missing")
    t.check(
        usage.get("total_tokens") == (prompt_tokens or 0) + (completion_tokens or 0),
        "usage.total_tokens != prompt_tokens + completion_tokens",
    )
    t.check(
        isinstance(get_path(usage, "prompt_tokens_details", "cached_tokens"), int),
        "usage.prompt_tokens_details.cached_tokens missing",
    )
    t.check(
        isinstance(get_path(usage, "completion_tokens_details", "reasoning_tokens"), int),
        "usage.completion_tokens_details.reasoning_tokens missing",
    )
    t.check(body.get("exact_mode") == "exact", f"exact_mode={body.get('exact_mode')!r} != exact")
    t.check(isinstance(body.get("tensorfold"), dict), "tensorfold extras missing")


def verify_chat_stream(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    t.check("text/event-stream" in r.headers.get("content-type", ""), "content-type is not text/event-stream")
    t.check(r.sse_done, "SSE stream did not end with data: [DONE]")
    items = _chat_data(r)
    t.check(not _has_error_payload(items), "stream carried an error payload")
    role_seen = False
    content_seen = False
    finish_chunk: Optional[Dict[str, Any]] = None
    for data in items:
        choices = data.get("choices") if isinstance(data.get("choices"), list) else []
        if not choices or not isinstance(choices[0], dict):
            continue
        choice = choices[0]
        delta = choice.get("delta") if isinstance(choice.get("delta"), dict) else {}
        if delta.get("role") == "assistant":
            role_seen = True
        if isinstance(delta.get("content"), str) and delta["content"] != "":
            content_seen = True
        reason = choice.get("finish_reason")
        if isinstance(reason, str) and reason != "":
            finish_chunk = data
    t.check(role_seen, "no assistant role delta chunk")
    t.check(content_seen, "no non-empty content delta")
    t.check(finish_chunk is not None, "no chunk with finish_reason")
    if finish_chunk is not None:
        t.check(
            get_path(finish_chunk, "choices", 0, "finish_reason") == "stop",
            f"finish_reason={get_path(finish_chunk, 'choices', 0, 'finish_reason')!r} != stop",
        )
        t.check(finish_chunk.get("exact_mode") == "exact", "final chunk lacks exact_mode extra")
        t.check(isinstance(finish_chunk.get("tensorfold"), dict), "final chunk lacks tensorfold extra")
        t.check(isinstance(finish_chunk.get("usage"), dict), "final chunk lacks usage (include_usage not requested)")
        usage = finish_chunk.get("usage") if isinstance(finish_chunk.get("usage"), dict) else {}
        t.check(isinstance(usage.get("prompt_tokens"), int), "final chunk usage.prompt_tokens missing")
        t.check(isinstance(get_path(usage, "completion_tokens_details", "reasoning_tokens"), int), "usage reasoning_tokens missing")


def verify_chat_stream_usage(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    t.check("text/event-stream" in r.headers.get("content-type", ""), "content-type is not text/event-stream")
    t.check(r.sse_done, "SSE stream did not end with data: [DONE]")
    items = _chat_data(r)
    t.check(not _has_error_payload(items), "stream carried an error payload")
    finish_chunk: Optional[Dict[str, Any]] = None
    usage_chunk: Optional[Dict[str, Any]] = None
    content_seen = False
    for data in items:
        choices = data.get("choices") if isinstance(data.get("choices"), list) else []
        if choices and isinstance(choices[0], dict):
            delta = choices[0].get("delta") if isinstance(choices[0].get("delta"), dict) else {}
            if isinstance(delta.get("content"), str) and delta["content"] != "":
                content_seen = True
            if choices[0].get("finish_reason"):
                finish_chunk = data
        if choices == [] and isinstance(data.get("usage"), dict):
            usage_chunk = data
    t.check(content_seen, "no non-empty content delta")
    t.check(finish_chunk is not None, "no chunk with finish_reason")
    if finish_chunk is not None:
        t.check(
            get_path(finish_chunk, "choices", 0, "finish_reason") == "stop",
            f"finish_reason={get_path(finish_chunk, 'choices', 0, 'finish_reason')!r} != stop",
        )
        t.check("usage" not in finish_chunk, "finish chunk must not carry usage when include_usage=true")
    t.check(usage_chunk is not None, "no separate usage chunk with choices=[]")
    if usage_chunk is not None:
        usage = usage_chunk["usage"]
        prompt_tokens = usage.get("prompt_tokens")
        completion_tokens = usage.get("completion_tokens")
        t.check(isinstance(prompt_tokens, int) and prompt_tokens > 0, "usage.prompt_tokens missing/zero")
        t.check(isinstance(completion_tokens, int) and completion_tokens >= 0, "usage.completion_tokens missing")
        t.check(
            usage.get("total_tokens") == (prompt_tokens or 0) + (completion_tokens or 0),
            "usage.total_tokens != prompt_tokens + completion_tokens",
        )
        t.check(isinstance(get_path(usage, "prompt_tokens_details", "cached_tokens"), int), "cached_tokens missing")
        t.check(isinstance(get_path(usage, "completion_tokens_details", "reasoning_tokens"), int), "reasoning_tokens missing")


def verify_chat_tool_call(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    choices = body.get("choices") if isinstance(body.get("choices"), list) else []
    choice = choices[0] if choices and isinstance(choices[0], dict) else {}
    t.check(choice.get("finish_reason") == "tool_calls", f"finish_reason={choice.get('finish_reason')!r} != tool_calls")
    message = choice.get("message") if isinstance(choice.get("message"), dict) else {}
    calls = message.get("tool_calls") if isinstance(message.get("tool_calls"), list) else []
    t.check(len(calls) >= 1, "message.tool_calls missing")
    if calls:
        call = calls[0] if isinstance(calls[0], dict) else {}
        function = call.get("function") if isinstance(call.get("function"), dict) else {}
        t.check(function.get("name") == "get_weather", f"tool name={function.get('name')!r} != get_weather")
        raw_args = function.get("arguments")
        args: Any = None
        try:
            args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
        except Exception:
            args = None
        t.check(isinstance(args, dict), "tool arguments are not a JSON object")
        if isinstance(args, dict):
            t.check(isinstance(args.get("city"), str) and args["city"] != "", "tool arguments lack city")
    t.warn(message.get("content") is None, "message.content is not null when tool_calls are present")


def verify_chat_thinking_budget(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    choices = body.get("choices") if isinstance(body.get("choices"), list) else []
    choice = choices[0] if choices and isinstance(choices[0], dict) else {}
    t.check(choice.get("finish_reason") == "stop", f"finish_reason={choice.get('finish_reason')!r} != stop")
    message = choice.get("message") if isinstance(choice.get("message"), dict) else {}
    content = message.get("content")
    t.check(isinstance(content, str) and content.strip() != "", "message.content is empty")
    usage = body.get("usage") if isinstance(body.get("usage"), dict) else {}
    reasoning = get_path(usage, "completion_tokens_details", "reasoning_tokens")
    t.check(isinstance(reasoning, int) and reasoning >= 0, "usage reasoning_tokens missing")
    if isinstance(reasoning, int):
        t.warn(reasoning <= 1024 + 128, f"reasoning_tokens={reasoning} exceeded thinking_budget=1024 + 128 tolerance")
        t.warn(reasoning > 0, "reasoning_tokens=0 (thinking did not emit reasoning tokens)")
    tensorfold = body.get("tensorfold") if isinstance(body.get("tensorfold"), dict) else {}
    t.check(tensorfold.get("enable_thinking") is True, "tensorfold.enable_thinking is not true")
    t.check(tensorfold.get("reasoning_effort") == "33", f"tensorfold.reasoning_effort={tensorfold.get('reasoning_effort')!r} != '33'")


def verify_responses_nonstream(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    t.check(body.get("object") == "response", f"object={body.get('object')!r} != response")
    t.check(body.get("status") == "completed", f"status={body.get('status')!r} != completed")
    t.check(body.get("error") is None, f"error={body.get('error')!r} is not null")
    rid = body.get("id")
    t.check(isinstance(rid, str) and rid.startswith("resp_"), f"id={rid!r} is not resp_*")
    text = text_of_message_output(body)
    t.check(text.strip() != "", "output has no non-empty output_text")
    usage = body.get("usage") if isinstance(body.get("usage"), dict) else {}
    t.check(isinstance(usage.get("input_tokens"), int) and usage["input_tokens"] > 0, "usage.input_tokens missing/zero")
    t.check(isinstance(usage.get("output_tokens"), int) and usage["output_tokens"] >= 0, "usage.output_tokens missing")
    t.check(isinstance(usage.get("total_tokens"), int), "usage.total_tokens missing")
    t.check(isinstance(get_path(usage, "input_tokens_details", "cached_tokens"), int), "input_tokens_details.cached_tokens missing")
    t.check(isinstance(get_path(usage, "output_tokens_details", "reasoning_tokens"), int), "output_tokens_details.reasoning_tokens missing")
    t.check(isinstance(body.get("tensorfold"), dict), "tensorfold extras missing")


def verify_responses_stream(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    t.check("text/event-stream" in r.headers.get("content-type", ""), "content-type is not text/event-stream")
    typed = [e for e in r.events if e.get("event") is not None and isinstance(e.get("data"), dict)]
    t.check(len(typed) >= 5, f"too few typed events ({len(typed)})")
    names: List[str] = []
    last_seq = -1
    seq_ok = True
    for event in typed:
        data = event["data"]
        name = event["event"]
        names.append(name)
        t.check(data.get("type") == name, f"event {name!r} data.type={data.get('type')!r} mismatch")
        seq = data.get("sequence_number")
        if not isinstance(seq, int) or seq <= last_seq:
            seq_ok = False
        else:
            last_seq = seq
    t.check(seq_ok, "sequence_number is not strictly increasing")
    for required in ("response.created", "response.in_progress", "response.output_item.added", "response.output_text.delta", "response.output_item.done", "response.completed"):
        t.check(required in names, f"missing event {required}")
    t.check("response.failed" not in names, "stream ended with response.failed")
    delta_seen = False
    completed: Optional[Dict[str, Any]] = None
    for event in typed:
        data = event["data"]
        if event["event"] == "response.output_text.delta" and isinstance(data.get("delta"), str) and data["delta"] != "":
            delta_seen = True
        if event["event"] == "response.completed":
            completed = data.get("response") if isinstance(data.get("response"), dict) else None
    t.check(delta_seen, "no non-empty response.output_text.delta")
    t.check(completed is not None, "response.completed missing response object")
    if completed is not None:
        t.check(completed.get("status") == "completed", f"completed response status={completed.get('status')!r}")
        t.check(text_of_message_output(completed).strip() != "", "completed response output_text is empty")
        usage = completed.get("usage") if isinstance(completed.get("usage"), dict) else {}
        t.check(isinstance(usage.get("input_tokens"), int), "completed response usage.input_tokens missing")
        t.check(isinstance(get_path(usage, "output_tokens_details", "reasoning_tokens"), int), "completed response reasoning_tokens missing")
        t.check(isinstance(completed.get("tensorfold"), dict), "completed response tensorfold missing")


def verify_responses_chain(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    first, second, get_rec, delete_rec = rs
    _require_ok(first, t, "create")
    _require_ok(second, t, "continue")
    _require_ok(get_rec, t, "get")
    _require_ok(delete_rec, t, "delete")
    first_body = first.json_body if isinstance(first.json_body, dict) else {}
    second_body = second.json_body if isinstance(second.json_body, dict) else {}
    first_id = first_body.get("id")
    t.check(isinstance(first_id, str) and first_id.startswith("resp_"), "first response lacks resp_ id")
    t.check(first_body.get("status") == "completed", "first response not completed")
    t.check(second_body.get("status") == "completed", "second response not completed")
    t.check(second_body.get("previous_response_id") == first_id, "previous_response_id echo mismatch")
    second_text = text_of_message_output(second_body)
    t.check("17" in second_text, f"second answer did not recall 17: {second_text!r}")
    get_body = get_rec.json_body if isinstance(get_rec.json_body, dict) else {}
    t.check(get_body.get("id") == second_body.get("id"), "GET response id mismatch")
    t.check(get_body.get("object") == "response", "GET response object != response")
    delete_body = delete_rec.json_body if isinstance(delete_rec.json_body, dict) else {}
    t.check(delete_body.get("deleted") is True, "DELETE response deleted != true")
    t.check(delete_body.get("id") == second_body.get("id"), "DELETE response id mismatch")


def verify_responses_tool_call(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    t.check(body.get("status") == "completed", f"status={body.get('status')!r} != completed")
    output = body.get("output") if isinstance(body.get("output"), list) else []
    calls = [item for item in output if isinstance(item, dict) and item.get("type") == "function_call"]
    t.check(len(calls) >= 1, "output has no function_call item")
    if calls:
        call = calls[0]
        t.check(call.get("name") == "get_weather", f"function_call name={call.get('name')!r} != get_weather")
        t.check(isinstance(call.get("call_id"), str) and call["call_id"] != "", "function_call call_id missing")
        raw_args = call.get("arguments")
        args: Any = None
        try:
            args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
        except Exception:
            args = None
        t.check(isinstance(args, dict), "function_call arguments are not a JSON object")
        if isinstance(args, dict):
            t.check(isinstance(args.get("city"), str) and args["city"] != "", "function_call arguments lack city")


def verify_responses_thinking(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    t.check(body.get("status") == "completed", f"status={body.get('status')!r} != completed")
    text = text_of_message_output(body)
    t.check(text.strip() != "", "output_text is empty")
    output = body.get("output") if isinstance(body.get("output"), list) else []
    reasoning_items = [item for item in output if isinstance(item, dict) and item.get("type") == "reasoning"]
    t.warn(len(reasoning_items) >= 1, "no reasoning output item (model emitted no visible reasoning)")
    usage = body.get("usage") if isinstance(body.get("usage"), dict) else {}
    reasoning_tokens = get_path(usage, "output_tokens_details", "reasoning_tokens")
    t.check(isinstance(reasoning_tokens, int) and reasoning_tokens >= 0, "output_tokens_details.reasoning_tokens missing")
    if isinstance(reasoning_tokens, int):
        t.warn(reasoning_tokens <= 512 + 128, f"reasoning_tokens={reasoning_tokens} exceeded thinking_budget=512 + 128 tolerance")
        t.warn(reasoning_tokens > 0, "reasoning_tokens=0 (thinking did not emit reasoning tokens)")
    tensorfold = body.get("tensorfold") if isinstance(body.get("tensorfold"), dict) else {}
    t.check(tensorfold.get("enable_thinking") is True, "tensorfold.enable_thinking is not true")
    t.check(tensorfold.get("reasoning_effort") == "33", f"tensorfold.reasoning_effort={tensorfold.get('reasoning_effort')!r} != '33'")


def verify_anthropic_nonstream(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    t.check(body.get("type") == "message", f"type={body.get('type')!r} != message")
    t.check(body.get("role") == "assistant", f"role={body.get('role')!r} != assistant")
    t.check(isinstance(body.get("model"), str) and body["model"] != "", "model missing")
    content = body.get("content") if isinstance(body.get("content"), list) else []
    thinking_blocks = [b for b in content if isinstance(b, dict) and b.get("type") == "thinking"]
    text_blocks = [b for b in content if isinstance(b, dict) and b.get("type") == "text"]
    t.check(len(text_blocks) >= 1, "content has no text block")
    if text_blocks:
        text = text_blocks[0].get("text")
        t.check(isinstance(text, str) and text.strip() != "", "text block is empty")
    t.warn(len(thinking_blocks) >= 1, "content has no thinking block (model emitted no visible reasoning)")
    for block in thinking_blocks:
        t.check(block.get("signature") == "", "thinking block signature is not empty")
    t.check(body.get("stop_reason") == "end_turn", f"stop_reason={body.get('stop_reason')!r} != end_turn")
    usage = body.get("usage") if isinstance(body.get("usage"), dict) else {}
    t.check(isinstance(usage.get("input_tokens"), int) and usage["input_tokens"] > 0, "usage.input_tokens missing/zero")
    t.check(isinstance(usage.get("output_tokens"), int) and usage["output_tokens"] > 0, "usage.output_tokens missing/zero")
    t.check(usage.get("cache_creation_input_tokens") == 0, "cache_creation_input_tokens != 0")
    t.check(isinstance(usage.get("cache_read_input_tokens"), int), "cache_read_input_tokens missing")
    thinking_tokens = get_path(usage, "output_tokens_details", "thinking_tokens")
    t.check(isinstance(thinking_tokens, int) and thinking_tokens >= 0, "output_tokens_details.thinking_tokens missing")


def verify_anthropic_stream(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    t.check("text/event-stream" in r.headers.get("content-type", ""), "content-type is not text/event-stream")
    typed = [e for e in r.events if e.get("event") is not None and isinstance(e.get("data"), dict)]
    t.check(len(typed) >= 5, f"too few typed events ({len(typed)})")
    names: List[str] = []
    for event in typed:
        data = event["data"]
        names.append(event["event"])
        t.check(data.get("type") == event["event"], f"event {event['event']!r} data.type={data.get('type')!r} mismatch")
    t.check("error" not in names, "stream carried an error event")
    for required in ("message_start", "content_block_start", "content_block_delta", "content_block_stop", "message_delta", "message_stop"):
        t.check(required in names, f"missing event {required}")
    text_delta_seen = False
    message_delta: Optional[Dict[str, Any]] = None
    message_start: Optional[Dict[str, Any]] = None
    for event in typed:
        data = event["data"]
        if event["event"] == "content_block_delta":
            delta = data.get("delta") if isinstance(data.get("delta"), dict) else {}
            if delta.get("type") == "text_delta" and isinstance(delta.get("text"), str) and delta["text"] != "":
                text_delta_seen = True
        elif event["event"] == "message_delta":
            message_delta = data
        elif event["event"] == "message_start":
            message_start = data.get("message") if isinstance(data.get("message"), dict) else None
    t.check(text_delta_seen, "no non-empty text_delta")
    if message_start is not None:
        t.check(message_start.get("role") == "assistant", "message_start.message.role != assistant")
    t.check(message_delta is not None, "message_delta missing")
    if message_delta is not None:
        t.check(get_path(message_delta, "delta", "stop_reason") == "end_turn", f"stop_reason={get_path(message_delta, 'delta', 'stop_reason')!r} != end_turn")
        usage = message_delta.get("usage") if isinstance(message_delta.get("usage"), dict) else {}
        t.check(isinstance(usage.get("input_tokens"), int), "message_delta usage.input_tokens missing")
        t.check(isinstance(usage.get("output_tokens"), int), "message_delta usage.output_tokens missing")
        t.check(isinstance(get_path(usage, "output_tokens_details", "thinking_tokens"), int), "message_delta thinking_tokens missing")


def verify_anthropic_tool_use(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    t.check(body.get("stop_reason") == "tool_use", f"stop_reason={body.get('stop_reason')!r} != tool_use")
    content = body.get("content") if isinstance(body.get("content"), list) else []
    tool_blocks = [b for b in content if isinstance(b, dict) and b.get("type") == "tool_use"]
    t.check(len(tool_blocks) >= 1, "content has no tool_use block")
    if tool_blocks:
        block = tool_blocks[0]
        t.check(block.get("name") == "get_weather", f"tool_use name={block.get('name')!r} != get_weather")
        t.check(isinstance(block.get("id"), str) and block["id"] != "", "tool_use id missing")
        tool_input = block.get("input")
        t.check(isinstance(tool_input, dict), "tool_use input is not an object")
        if isinstance(tool_input, dict):
            t.check(isinstance(tool_input.get("city"), str) and tool_input["city"] != "", "tool_use input lacks city")
    usage = body.get("usage") if isinstance(body.get("usage"), dict) else {}
    t.check(isinstance(usage.get("input_tokens"), int) and usage["input_tokens"] > 0, "usage.input_tokens missing/zero")
    t.check(isinstance(usage.get("output_tokens"), int) and usage["output_tokens"] > 0, "usage.output_tokens missing/zero")


def verify_anthropic_count_tokens(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    input_tokens = body.get("input_tokens")
    t.check(isinstance(input_tokens, int) and input_tokens > 0, "input_tokens missing/zero")
    if isinstance(input_tokens, int):
        ctx["count_tokens_input"] = input_tokens
        ctx["count_tokens_window"] = None
    t.check(isinstance(body.get("reply_budget_tokens"), int) and body["reply_budget_tokens"] >= 0, "reply_budget_tokens missing")
    t.check("max_concurrent_streams_for_prompt" in body, "max_concurrent_streams_for_prompt missing")
    streams = body.get("max_concurrent_streams_for_prompt")
    t.check(streams is None or (isinstance(streams, int) and streams >= 0), "max_concurrent_streams_for_prompt is neither int nor null")


def verify_vllm_tokenize(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    count = body.get("count")
    tokens = body.get("tokens")
    t.check(isinstance(count, int) and count > 0, "count missing/zero")
    t.check(isinstance(tokens, list) and len(tokens) == count, "tokens length != count")
    token_strs = body.get("token_strs")
    t.check(isinstance(token_strs, list) and len(token_strs) == count, "token_strs length != count")
    window = body.get("max_model_len")
    t.check(isinstance(window, int) and window > 0, "max_model_len missing/zero")
    default_max = body.get("default_max_tokens")
    t.check(isinstance(default_max, int) and default_max > 0, "default_max_tokens missing/zero")
    reply_budget = body.get("reply_budget_tokens")
    t.check(isinstance(reply_budget, int) and reply_budget >= 0, "reply_budget_tokens missing")
    t.check(body.get("requested_max_tokens") == 1024, f"requested_max_tokens={body.get('requested_max_tokens')!r} != 1024")
    t.check(body.get("requested_max_tokens_fits") is True, "requested_max_tokens_fits is not true")
    recommended = body.get("recommended_max_tokens")
    t.check(isinstance(recommended, int) and recommended >= 0, "recommended_max_tokens missing")
    t.check(body.get("limits_exceeded") is False, "limits_exceeded is not false")
    t.check(body.get("align_tokens") == ALIGN_TOKENS, f"align_tokens={body.get('align_tokens')!r} != 2048")
    t.check(body.get("reserve_tokens") == RESERVE_TOKENS, f"reserve_tokens={body.get('reserve_tokens')!r} != 50")
    extent = body.get("extent_tokens")
    t.check(isinstance(extent, int) and extent > 0, "extent_tokens missing")
    streams = body.get("max_concurrent_streams_for_prompt")
    pool = body.get("context_pool_tokens")
    t.check(pool is None or (isinstance(pool, int) and pool > 0), "context_pool_tokens is neither positive int nor null")
    t.check(streams is None or (isinstance(streams, int) and streams >= 1), "max_concurrent_streams_for_prompt is neither >=1 nor null")
    if isinstance(window, int) and window > 0 and isinstance(count, int):
        aligned_cap = align_forward(window, ALIGN_TOKENS)
        expected_budget = max(0, aligned_cap - count - RESERVE_TOKENS)
        t.check(reply_budget == expected_budget, f"reply_budget_tokens={reply_budget} != formula {expected_budget}")
        if isinstance(default_max, int):
            expected_recommended = min(default_max, expected_budget)
            t.check(recommended == expected_recommended, f"recommended_max_tokens={recommended} != min(default, budget) {expected_recommended}")
            if isinstance(recommended, int):
                expected_extent = align_forward(count + recommended + RESERVE_TOKENS, ALIGN_TOKENS)
                t.check(extent == expected_extent, f"extent_tokens={extent} != formula {expected_extent}")
    if "count_tokens_input" in ctx:
        t.check(count == ctx["count_tokens_input"], f"tokenize count={count} != count_tokens input_tokens={ctx['count_tokens_input']}")
    if isinstance(tokens, list):
        ctx["last_tokens"] = tokens


def verify_vllm_detokenize(rs: List[ResponseRecord], ctx: Dict[str, Any], t: Asserter) -> None:
    r = rs[0]
    _require_ok(r, t)
    body = r.json_body if isinstance(r.json_body, dict) else {}
    prompt = body.get("prompt")
    t.check(isinstance(prompt, str), "prompt is not a string")
    if isinstance(prompt, str):
        t.check("Reply with the single word OK." in prompt, "detokenized prompt does not contain the original user text")


# ---------------------------------------------------------------------------
# SSE parsing, placeholders and transport
# ---------------------------------------------------------------------------


def parse_sse(raw: str) -> Tuple[List[Dict[str, Any]], bool, int]:
    """Parse an SSE body into events, [DONE] flag and keepalive comment count."""
    events: List[Dict[str, Any]] = []
    done = False
    comments = 0
    current_event: Optional[str] = None
    for line in raw.splitlines():
        if not line:
            continue
        if line.startswith(":"):
            comments += 1
            continue
        if line.startswith("event:"):
            current_event = line[6:].strip()
            continue
        if line.startswith("data:"):
            data_text = line[5:].strip()
            if data_text == "[DONE]":
                done = True
                current_event = None
                continue
            parsed: Any = None
            try:
                parsed = json.loads(data_text)
            except Exception:
                parsed = None
            events.append({"event": current_event, "data": parsed, "raw": data_text})
            current_event = None
    return events, done, comments


def sanitize(text: str, key: str) -> str:
    """Never let the key appear in diagnostics."""
    if key:
        text = text.replace(key, "<redacted>")
    return text


def substitute(value: Any, ctx: Dict[str, Any]) -> Any:
    """Resolve __LAST_ID__ / __LAST_TOKENS__ placeholders recursively."""
    if isinstance(value, str):
        if value == "__LAST_TOKENS__":
            return list(ctx.get("last_tokens", []))
        if value == "__LAST_ID__":
            return str(ctx.get("last_id", ""))
        if "__LAST_ID__" in value:
            return value.replace("__LAST_ID__", str(ctx.get("last_id", "")))
        return value
    if isinstance(value, list):
        return [substitute(item, ctx) for item in value]
    if isinstance(value, dict):
        return {k: substitute(v, ctx) for k, v in value.items()}
    return value


def parse_base_url(base_url: str) -> Tuple[str, str, int, str]:
    """Validate --base-url and return (scheme, host, port, path_prefix)."""
    parts = urllib.parse.urlsplit(base_url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError("--base-url must be http://host:port (or https://...)")
    port = parts.port if parts.port is not None else (443 if parts.scheme == "https" else 80)
    prefix = parts.path.rstrip("/")
    if prefix.endswith("/v1"):
        prefix = prefix[:-3]
    return parts.scheme, parts.hostname, port, prefix


def send_request(base_info: Tuple[str, str, int, str], spec: RequestSpec, key: str, timeout: float) -> ResponseRecord:
    """Send one request with stdlib http.client and parse JSON or SSE."""
    scheme, host, port, prefix = base_info
    path = prefix + spec.path
    record = ResponseRecord(method=spec.method, path=spec.path)
    headers = {
        "Accept": "text/event-stream" if spec.stream else "application/json",
        "User-Agent": "route-a-client-compat-smoke/1",
        "Authorization": "Bearer " + key,
    }
    body_bytes: Optional[bytes] = None
    if spec.body is not None:
        headers["Content-Type"] = "application/json"
        body_bytes = json.dumps(spec.body, ensure_ascii=False).encode("utf-8")
    started = time.time()
    connection: Optional[http.client.HTTPConnection] = None
    try:
        if scheme == "https":
            connection = http.client.HTTPSConnection(host, port, timeout=timeout, context=ssl.create_default_context())
        else:
            connection = http.client.HTTPConnection(host, port, timeout=timeout)
        connection.request(spec.method, path, body=body_bytes, headers=headers)
        response = connection.getresponse()
        record.status = response.status
        record.headers = {k.lower(): v for k, v in response.getheaders()}
        raw = response.read()
        record.elapsed = time.time() - started
        text = raw.decode("utf-8", "replace")
        if spec.stream:
            record.events, record.sse_done, record.comments = parse_sse(text)
            record.excerpt = sanitize(text[:200], key)
        else:
            record.excerpt = sanitize(text[:300], key)
            try:
                record.json_body = json.loads(text) if text.strip() else None
            except Exception:
                record.json_body = None
    except Exception as exc:  # network error, timeout, protocol error
        record.error = sanitize(f"{type(exc).__name__}: {exc}", key)
        record.elapsed = time.time() - started
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
    return record


def update_ctx(record: ResponseRecord, ctx: Dict[str, Any]) -> None:
    """Remember ids/tokens/input counts needed by later requests."""
    body = record.json_body
    if not isinstance(body, dict):
        return
    rid = body.get("id")
    if isinstance(rid, str) and rid.startswith("resp_"):
        ctx["last_id"] = rid
    if record.path.endswith("/tokenize") and isinstance(body.get("tokens"), list):
        ctx["last_tokens"] = body["tokens"]


# ---------------------------------------------------------------------------
# key handling
# ---------------------------------------------------------------------------


def parse_key_file_text(text: str) -> str:
    """Parse a server key file: first non-comment line, optional 'label: key'."""
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if ":" in line:
            label, rest = line.split(":", 1)
            if LABEL_RE.match(label.strip()) and rest.strip():
                return rest.strip()
        return line
    return ""


KEY_FILE_ROOTS = ("/run/dsv41-flash", "/root/route-a-1214/state/secrets")
KEY_FILE_MAX_BYTES = 1024 * 1024


def validated_key_file(raw: str) -> str:
    """Resolve --key-file and confine it to the known key directories or the current directory."""
    text = str(raw or "")
    if not text or "\x00" in text or "\n" in text or "\r" in text:
        raise RuntimeError("--key-file path is empty or contains control characters")
    if ".." in text.replace("\\", "/").split("/"):
        raise RuntimeError("--key-file must not contain parent-directory traversal")
    expanded = os.path.expanduser(text)
    resolved = os.path.realpath(os.path.abspath(expanded))
    roots = [os.path.realpath(p) for p in KEY_FILE_ROOTS]
    extra_root = os.environ.get("ROUTE_A_KEY_DIR", "")
    if extra_root:
        roots.append(os.path.realpath(extra_root))
    roots.append(os.path.realpath(os.getcwd()))
    if not any(resolved == root or resolved.startswith(root + os.sep) for root in roots):
        raise RuntimeError(
            "--key-file must be under /run/dsv41-flash, /root/route-a-1214/state/secrets, "
            "the current directory, or ROUTE_A_KEY_DIR"
        )
    if os.path.islink(expanded) or not os.path.isfile(resolved):
        raise RuntimeError("--key-file must be a regular non-symlink file")
    if os.path.getsize(resolved) > KEY_FILE_MAX_BYTES:
        raise RuntimeError("--key-file is larger than 1 MiB")
    return resolved


def read_key(args: argparse.Namespace) -> str:
    """Read the API key without printing it."""
    if args.key_file:
        try:
            key_path = validated_key_file(args.key_file)
            key = parse_key_file_text(Path(key_path).read_text(encoding="utf-8", errors="replace"))
        except OSError as exc:
            raise RuntimeError(f"cannot read --key-file: {exc.strerror or type(exc).__name__}") from exc
        if not key:
            raise RuntimeError("--key-file contains no usable key")
        return key
    names: Tuple[str, ...] = (args.key_env,) if args.key_env else KEY_ENV_NAMES
    for name in names:
        value = os.environ.get(name, "")
        for part in value.split(","):
            key = part.strip()
            if key:
                return key
    raise RuntimeError("no API key found; set ROUTE_A_API_KEY/TF_API_KEY/TENSORFOLD_API_KEY or pass --key-file")


# ---------------------------------------------------------------------------
# modes
# ---------------------------------------------------------------------------


def run_dry(cases: List[Case], base_url: str) -> int:
    """Construct every request locally; no key read and no network."""
    print(f"DRY-RUN client-compat-smoke: target={base_url} cases={len(cases)} (no network, key not read)")
    total_requests = 0
    failures = 0
    for case in cases:
        if not case.specs:
            print(f"FAIL dry-run case={case.name}: no requests constructed")
            failures += 1
            continue
        total_requests += len(case.specs)
        summaries: List[str] = []
        for spec in case.specs:
            size = 0
            if spec.body is not None:
                size = len(json.dumps(spec.body, ensure_ascii=False).encode("utf-8"))
            stream_tag = " stream" if spec.stream else ""
            body_tag = f" body_bytes={size}" if spec.body is not None else ""
            summaries.append(f"{spec.method} {spec.path}{stream_tag}{body_tag}")
        print(f"PASS dry-run case={case.name} protocol={case.protocol} requests={len(case.specs)} :: " + " ; ".join(summaries))
    if len(cases) < 15:
        print(f"FAIL dry-run: only {len(cases)} cases constructed (expected ~15)")
        failures += 1
    if failures > 0:
        print(f"FAIL dry-run: {failures} construction failure(s)")
        return EXIT_FAIL
    print(f"PASS dry-run: {len(cases)} cases / {total_requests} requests constructed; live mode sends inference POSTs (maintenance window only)")
    return EXIT_PASS


def run_live(cases: List[Case], args: argparse.Namespace) -> int:
    """Send the smoke requests to a running server."""
    try:
        key = read_key(args)
        base_info = parse_base_url(args.base_url)
    except (RuntimeError, ValueError) as exc:
        print(f"FAIL client-compat-smoke: {exc}")
        return EXIT_FAIL
    print(
        f"LIVE client-compat-smoke: target={args.base_url} model={args.model} cases={len(cases)} "
        "(sends inference POSTs; maintenance window only; not for read-only patrol)"
    )
    passed = 0
    warned = 0
    failed = 0
    # Case order shares tokens/ids/counts: keep one context across cases so detokenize and
    # tokenize↔count_tokens consistency checks see values produced by earlier cases.
    shared_ctx: Dict[str, Any] = {}
    for case in cases:
        ctx = shared_ctx
        records: List[ResponseRecord] = []
        asserter = Asserter()
        error: Optional[str] = None
        try:
            for spec in case.specs:
                resolved = RequestSpec(
                    method=spec.method,
                    path=substitute(spec.path, ctx),
                    body=substitute(spec.body, ctx) if spec.body is not None else None,
                    stream=spec.stream,
                    note=spec.note,
                )
                record = send_request(base_info, resolved, key, args.timeout)
                records.append(record)
                update_ctx(record, ctx)
                if record.error:
                    break
            case.verify(records, ctx, asserter)
        except Exception as exc:
            error = sanitize(f"{type(exc).__name__}: {exc}", key)
        elapsed = sum(r.elapsed for r in records)
        if error is not None:
            print(f"FAIL case={case.name} protocol={case.protocol} elapsed={elapsed:.2f}s error={error}")
            failed += 1
        elif asserter.failures:
            detail = "; ".join(asserter.failures)
            print(f"FAIL case={case.name} protocol={case.protocol} elapsed={elapsed:.2f}s failures=[{detail}]")
            failed += 1
        elif asserter.warnings:
            detail = "; ".join(asserter.warnings)
            print(f"WARN case={case.name} protocol={case.protocol} elapsed={elapsed:.2f}s warnings=[{detail}]")
            warned += 1
        else:
            print(f"PASS case={case.name} protocol={case.protocol} elapsed={elapsed:.2f}s requests={len(case.specs)}")
            passed += 1
    total = len(cases)
    summary = f"{passed}/{total} cases passed, {warned} warn, {failed} fail"
    if failed > 0:
        print(f"FAIL client-compat-smoke: {summary}")
        return EXIT_FAIL
    if warned > 0:
        print(f"WARN client-compat-smoke: {summary}")
        return EXIT_WARN
    print(f"PASS client-compat-smoke: {summary}")
    return EXIT_PASS


def run_self_test() -> int:
    """Offline self-test of parsing, formulas, placeholder substitution and case construction."""
    failures: List[str] = []

    def check(condition: bool, message: str) -> None:
        if not condition:
            failures.append(message)

    events, done, comments = parse_sse(
        ': keepalive\n\n'
        'event: message_start\ndata: {"type":"message_start","n":0}\n\n'
        'event: message_stop\ndata: {"type":"message_stop","n":1}\n\n'
    )
    check(len(events) == 2, f"parse_sse typed events={len(events)} != 2")
    check(done is False and comments == 1, "parse_sse done/comments mismatch")
    check(events and events[0]["event"] == "message_start" and events[0]["data"]["type"] == "message_start", "parse_sse event payload mismatch")

    events, done, comments = parse_sse('data: {"choices":[{"delta":{"content":"O"}}]}\n\ndata: [DONE]\n\n')
    check(len(events) == 1 and done is True and comments == 0, "parse_sse chat framing mismatch")
    check(events and events[0]["event"] is None, "parse_sse chat event name should be None")

    check(align_forward(0, 2048) == 0, "align_forward(0)")
    check(align_forward(2048, 2048) == 2048, "align_forward exact multiple")
    check(align_forward(2049, 2048) == 4096, "align_forward rounds up")
    check(align_forward(1048576, 2048) == 1048576, "align_forward window")

    ctx = {"last_id": "resp_1", "last_tokens": [1, 2, 3]}
    sub = substitute({"previous_response_id": "__LAST_ID__", "tokens": "__LAST_TOKENS__", "path": "/x/__LAST_ID__"}, ctx)
    check(sub["previous_response_id"] == "resp_1", "substitute LAST_ID failed")
    check(sub["tokens"] == [1, 2, 3], "substitute LAST_TOKENS failed")
    check(sub["path"] == "/x/resp_1", "substitute path failed")

    check(parse_key_file_text("# c\nops: sk-test\n") == "sk-test", "parse_key_file label:key failed")
    check(parse_key_file_text("sk-plain\n") == "sk-plain", "parse_key_file plain failed")
    check(parse_key_file_text("\n# only comment\n") == "", "parse_key_file empty failed")

    cases = build_cases(DEFAULT_MODEL)
    check(len(cases) == 16, f"build_cases len={len(cases)} != 16")
    check(len({c.name for c in cases}) == len(cases), "duplicate case names")
    check(all(c.specs and c.verify for c in cases), "case without specs/verify")
    check(any(c.protocol == "openai-chat" for c in cases), "missing openai-chat case")
    check(any(c.protocol == "openai-responses" for c in cases), "missing openai-responses case")
    check(any(c.protocol == "anthropic" for c in cases), "missing anthropic case")
    check(any(c.protocol == "vllm" for c in cases), "missing vllm case")

    if failures:
        for message in failures:
            print(f"FAIL self-test: {message}")
        return EXIT_FAIL
    print(f"PASS self-test: SSE parser, formulas, placeholders and {len(cases)} cases constructed")
    return EXIT_PASS


# ---------------------------------------------------------------------------
# command line
# ---------------------------------------------------------------------------


def parse_args(argv: List[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="client-compat-smoke.py",
        description=(
            "Explicit maintenance-window protocol smoke for route-a (sends inference POSTs; "
            "never part of read-only patrol). Key is read from env/--key-file and never printed."
        ),
    )
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL, help=f"server root URL (default {DEFAULT_BASE_URL})")
    parser.add_argument("--model", default=DEFAULT_MODEL, help=f"model name (default {DEFAULT_MODEL})")
    parser.add_argument("--key-file", default="", help="read key from file (first non-comment line; label: key accepted)")
    parser.add_argument("--key-env", default="", help="read key from this environment variable (default: ROUTE_A_API_KEY/TF_API_KEY/TENSORFOLD_API_KEY)")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help=f"per-request timeout seconds (default {DEFAULT_TIMEOUT:g})")
    parser.add_argument("--dry-run", action="store_true", help="construct all requests only: no key read, no network")
    parser.add_argument("--self-test", action="store_true", help="offline self-test of parser/formulas/cases")
    return parser.parse_args(argv)


def main(argv: List[str]) -> int:
    try:
        sys.stdout.reconfigure(errors="replace")  # type: ignore[attr-defined]
        sys.stderr.reconfigure(errors="replace")  # type: ignore[attr-defined]
    except Exception:
        pass
    args = parse_args(argv)
    if args.self_test:
        return run_self_test()
    cases = build_cases(args.model)
    if args.dry_run:
        return run_dry(cases, args.base_url)
    return run_live(cases, args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
