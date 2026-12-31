"""Multimodal video/keyframe visual review and anti-flake gate policy (stdlib-only).

Implements:
- Stage 0 zero-token deterministic media & telemetry pre-check (including pure-stdlib PNG
  decoder supporting color types 0/2/3/4/6 and filter types 0..4 for blank-screen detection).
- Multimodal runner capability gating keyed on ``(cli, model_family)`` with precedence
  resolution and automatic fallback chain.
- OS-isolated headless CLI invocation (disposable ``cwd``, ``0444``/``0555`` staged media
  bundle, sanitized environment, process-group timeout termination, single failover).
- Deterministic anti-flake P0/P1 gate policy, canonical error fingerprinting, and token/cost
  observability metadata.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field
import fnmatch
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import struct
import subprocess
import tempfile
import time
from typing import Any, Mapping
import zlib

from . import executor_manifest, model_stack, qa_closeout, v1_driver
from .contracts import (
    ENV_HFLOW_ACTOR,
    ENV_HFLOW_ATTEMPT_ID,
    ENV_HFLOW_ROLE,
    ENV_HFLOW_RUN_ID,
    ENV_HFLOW_TASK_ID,
    ENV_HFLOW_UI_VERIFY_EFFORT,
    ENV_HFLOW_UI_VERIFY_MODEL,
    ENV_HFLOW_UI_VERIFY_REVIEWER,
    ENV_HFLOW_WORKER,
    UI_VERIFY_REVIEW_MODES,
    UiVerifyPolicy,
    load_user_config,
    ui_verify_config,
)


DEFAULT_MIN_P0_CONFIDENCE = 0.80

P0_ELIGIBLE_CATEGORIES: frozenset[str] = frozenset({
    "blank_screen",
    "crash_or_error_overlay",
    "broken_layout_overlap",
    "clipped_or_unusable_control",
    "broken_media_or_icon",
    "interaction_no_response",
    "flicker_or_render_glitch",
    "infinite_loading_or_stall",
    "requirement_not_met",
    "state_mismatch",
    "telemetry_console_error",
    "telemetry_pageerror",
    "telemetry_http_5xx",
})

ALL_FINDING_CATEGORIES: tuple[str, ...] = (
    "blank_screen",
    "crash_or_error_overlay",
    "broken_layout_overlap",
    "clipped_or_unusable_control",
    "broken_media_or_icon",
    "interaction_no_response",
    "flicker_or_render_glitch",
    "infinite_loading_or_stall",
    "requirement_not_met",
    "state_mismatch",
    "text_contrast_or_readability",
    "alignment_or_spacing_polish",
    "copy_or_localization",
    "telemetry_console_error",
    "telemetry_pageerror",
    "telemetry_http_5xx",
    "other",
)

VLM_VERDICT_JSON_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "HflowUiVisualReviewVerdict",
    "type": "object",
    "additionalProperties": False,
    "required": [
        "decision",
        "summary",
        "inspected_artifacts",
        "blocking_p0",
        "advisory_p1",
    ],
    "properties": {
        "decision": {"type": "string", "enum": ["pass", "fail", "inconclusive"]},
        "summary": {"type": "string", "minLength": 1, "maxLength": 600},
        "inspected_artifacts": {"type": "array", "items": {"type": "string"}},
        "blocking_p0": {"type": "array", "maxItems": 20, "items": {"$ref": "#/$defs/finding"}},
        "advisory_p1": {"type": "array", "maxItems": 20, "items": {"$ref": "#/$defs/finding"}},
        "criteria_results": {
            "type": "array",
            "maxItems": 40,
            "items": {"$ref": "#/$defs/criterion_result"},
        },
        "visual_evidence": {
            "type": "array",
            "maxItems": 40,
            "items": {"type": "string", "minLength": 1, "maxLength": 240},
        },
    },
    "$defs": {
        "criterion_result": {
            "type": "object",
            "additionalProperties": False,
            "required": ["criterion", "status", "evidence", "timestamp_sec"],
            "properties": {
                "criterion": {"type": "string", "minLength": 1, "maxLength": 400},
                "status": {"type": "string", "enum": ["pass", "fail", "unverified"]},
                "evidence": {"type": "string", "maxLength": 400},
                "timestamp_sec": {"type": "number", "minimum": 0},
            },
        },
        "finding": {
            "type": "object",
            "additionalProperties": False,
            "required": [
                "timestamp_sec",
                "category",
                "summary",
                "evidence",
                "suggested_fix",
                "confidence",
            ],
            "properties": {
                "timestamp_sec": {"type": "number", "minimum": 0},
                "category": {"type": "string", "enum": list(ALL_FINDING_CATEGORIES)},
                "summary": {"type": "string", "minLength": 1, "maxLength": 240},
                "evidence": {"type": "string", "minLength": 1, "maxLength": 400},
                "suggested_fix": {"type": "string", "minLength": 1, "maxLength": 300},
                "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
            },
        },
    },
}

HARNESS_BASE_INPUT_TOKENS: dict[str, int] = {
    "agy": 30_500,
    "claude": 25_000,
    "codex": 34_000,
    "omp": 12_000,
    "cursor-agent": 20_000,
}

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
MIN_VIDEO_BYTES = 2048
MAX_VIDEO_BYTES = 20 * 1024 * 1024
MAX_VIDEO_DURATION_SECS = 20.0
MIN_VIDEO_DURATION_SECS = 0.2
BLANK_UNIFORMITY_THRESHOLD = 0.995
MAX_KEYFRAMES = 12
MAX_HYBRID_KEYFRAMES = 6
MAX_STAGED_KEYFRAME_DIM = 1600
MAX_TELEMETRY_PROMPT_CHARS = 8000
MAX_TELEMETRY_LIST_ITEMS = 50
MAX_SKYDRIVE_DEBUG_CHARS = 4000
MAX_SKYDRIVE_DEBUG_DEPTH = 8
MAX_SKYDRIVE_PROMPT_CHARS = 6000
DEFAULT_VLM_TIMEOUT_SECS = 120
AGY_HIGH_EFFORT_VLM_TIMEOUT_SECS = 240
MAX_VLM_TIMEOUT_SECS = 300
_MAX_PNG_DIM = 16384
_MAX_PNG_DECOMPRESSED_BYTES = 128 * 1024 * 1024

_AUTO_REVIEWER_CHAIN: tuple[str, ...] = ("agy", "codex", "grok", "claude", "omp")
_IMAGE_ONLY_CLIS: frozenset[str] = frozenset({"claude", "codex", "omp", "grok"})
_AGY_HIGH_EFFORT_RE = re.compile(r"-(?:high|xhigh|max)$", re.IGNORECASE)
_HEAVY_VLM_EFFORTS_STANDARD: frozenset[str] = frozenset({"high", "xhigh", "max", "ultra"})
_HEAVY_VLM_EFFORTS_HIGH_RISK: frozenset[str] = frozenset({"xhigh", "max", "ultra"})
_CRITERION_STATUSES: frozenset[str] = frozenset({"pass", "fail", "unverified"})

_CLI_DEFAULT_FAMILIES: dict[str, str] = {
    "agy": "gemini",
    "claude": "claude",
    "codex": "openai",
    "omp": "grok",
    "cursor-agent": "grok",
    "grok": "grok",
    "mock": "mock",
}

_SLOT_TO_CLI: dict[str, str] = {
    "cursor": "cursor-agent",
    "cursor-agent": "cursor-agent",
    "cursor-high": "cursor-agent",
    "cursor-mid": "cursor-agent",
    "cursor-sonnet": "cursor-agent",
    "cursor-low": "cursor-agent",
    "cursor-glm": "cursor-agent",
    "opus": "cursor-agent",
    "sonnet": "cursor-agent",
    "grok-cli": "grok",
    "glm": "cursor-agent",
    "glm-5.2": "cursor-agent",
    "glm-5.3": "omp",
    "glm-5p3": "omp",
    "omp-glm": "omp",
}

# ---------------------------------------------------------------------------
# Local privacy redactor (avoids circular import with selftest.py)
# ---------------------------------------------------------------------------

_PUBLIC_MODEL_PROVIDERS: frozenset[str] = frozenset({
    "openrouter",
    "huggingface",
    "hf",
    "github-copilot",
    "copilot",
    "bedrock",
    "amazon-bedrock",
    "vertex",
    "google-vertex",
    "azure",
    "azure-openai",
    "cloudflare",
    "together",
    "fireworks",
    "groq",
    "perplexity",
    "replicate",
    "ollama",
    "lmstudio",
    "vllm",
    "litellm",
    "anthropic",
    "openai",
    "google",
    "xai",
    "deepseek",
    "zai-org",
    "qwen",
    "mistral",
    "minimax",
    "moonshot",
    "meta-llama",
})

_SAFE_EMAIL_DOMAINS: tuple[str, ...] = (
    "example.com",
    "example.org",
    "example.net",
    "example.test",
    "example.invalid",
    "localhost",
    "users.noreply.github.com",
)

_SENSITIVE_TELEMETRY_KEYS: frozenset[str] = frozenset({
    "headers",
    "request_headers",
    "requestheaders",
    "response_headers",
    "responseheaders",
    "cookies",
    "cookie",
    "set-cookie",
    "set_cookie",
    "setcookie",
    "authorization",
    "token",
    "access_token",
    "accesstoken",
    "auth_token",
    "authtoken",
    "refresh_token",
    "refreshtoken",
    "id_token",
    "idtoken",
    "session_token",
    "sessiontoken",
    "xsec_token",
    "xsectoken",
    "api_key",
    "apikey",
    "secret",
    "client_secret",
    "clientsecret",
    "private_key",
    "privatekey",
    "password",
    "passwd",
})


def _is_sensitive_telemetry_key(key: str) -> bool:
    low = str(key or "").strip().lower()
    if low in _SENSITIVE_TELEMETRY_KEYS:
        return True
    norm = re.sub(r"[^a-z0-9]", "", low)
    return norm in _SENSITIVE_TELEMETRY_KEYS

_ANSI_FULL_RE = re.compile(
    r"(?:\x1b\]|\x9d)[\s\S]*?(?:\x07|\x1b\\|\x9c|\Z)"
    r"|(?:\x1b[P^_X]|[\x90\x98\x9e\x9f])[\s\S]*?(?:\x1b\\|\x9c|\Z)"
    r"|(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]"
    r"|\x1b[ -/]*[0-~]"
)
_HOME_PATH_REDACT_RE = re.compile(
    r"""(?<![A-Za-z0-9_])(/(?:Users|home)/[A-Za-z0-9._-]+(?:/[^\s"'<>|,;:()]*)?|[A-Za-z]:[/\\]Users[/\\][A-Za-z0-9._-]+(?:[/\\][^\s"'<>|,;:()]*)?)"""
)
_PRIVATE_IP_RE = re.compile(
    r"\b(?:"
    r"10\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
    r"|192\.168\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
    r"|172\.(?:1[6-9]|2\d|3[01])\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
    r"|100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
    r")\b"
)
_INTERNAL_DOMAIN_RE = re.compile(
    r"\b[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?(?:\.[A-Za-z0-9-]+)*\.(?:ts\.net|internal|corp|lan)\b",
    re.IGNORECASE,
)
_HOST_ALIAS_RE = re.compile(
    r"\b(?:"
    + "|".join(("cq" + "jump", "cq" + "21", "jm" + "s", "mac" + "-mini", "mac" + "book"))
    + r")\b",
    re.IGNORECASE,
)
_SSH_USER_IP_RE = re.compile(r"\b([A-Za-z0-9._-]+)@(\d{1,3}(?:\.\d{1,3}){3})\b")
_WEBHOOK_RE = re.compile(
    r"(?:https?://)?(?:"
    + "open." + "feishu.cn/open-apis/bot/v2/hook/" + r"[^\s\"'<>]+"
    + r"|"
    + "hooks." + "slack.com/services/" + r"[^\s\"'<>]+"
    + r"|"
    + "discord." + "com/api/webhooks/" + r"[^\s\"'<>]+"
    + r")",
    re.IGNORECASE,
)
_CRED_URL_RE = re.compile(r"https?://[^:\s/@]+:[^@\s/]+@[^\s\"'<>]+", re.IGNORECASE)
_SECRET_TOKEN_RE = re.compile(
    r"\b(?:"
    + "sk" + r"-[A-Za-z0-9_-]{16,}"
    + r"|"
    + "ghp" + r"_[A-Za-z0-9]{20,}"
    + r"|"
    + "gho" + r"_[A-Za-z0-9]{20,}"
    + r"|"
    + "github_pat" + r"_[A-Za-z0-9_]{20,}"
    + r"|"
    + "AI" + r"za[A-Za-z0-9_-]{20,}"
    + r"|"
    + "xox" + r"[baprs]-[A-Za-z0-9-]{10,}"
    + r"|"
    + "AK" + r"IA[0-9A-Z]{16}"
    + r")\b"
)
_BEARER_RE = re.compile(r"\bBearer\s+([A-Za-z0-9._~+/=-]{16,})\b")
_HEADER_SECRET_RE = re.compile(
    r"(?i)\b((?:authorization|cookie|set-cookie|x-api-key)\s*:\s*)([^\r\n;]+)"
)
_ENV_SECRET_RE = re.compile(
    r"(\b[A-Z0-9_]*(?:API_KEY|SECRET_KEY|ACCESS_TOKEN|AUTH_TOKEN|PRIVATE_KEY|PASSWORD|WEBHOOK_SECRET)\s*[:=]\s*)"
    r"([\"']?)([^\s\"';,]{6,})\2"
)
_EMAIL_RE = re.compile(r"\b([A-Za-z0-9._%+-]+)@([A-Za-z0-9.-]+\.[A-Za-z]{2,})\b")
_GATEWAY_MODEL_RE = re.compile(
    r"(?<![A-Za-z0-9_./<-])([a-z][a-z0-9_-]{1,24})/"
    r"(anthropic|openai|google|xai|zai-org|deepseek|alibaba|moonshot|minimax|meta-llama|mistralai|vendor|"
    r"grok|claude|codex|gemini|glm|qwen|kimi|mistral|group|copilot)/"
    r"([A-Za-z0-9._:@\[\]=-]+)",
    re.IGNORECASE,
)
_ABS_PATH_REDACT_RE = re.compile(
    r"""(?<![A-Za-z0-9_:/<])/(?:private|var|tmp|opt|etc|Volumes|mnt|srv|root|Library|Applications|usr|workspace|data|home|Users)(?:/[^\s"'<>|,;:()]+)+"""
)
_WIN_PATH_REDACT_RE = re.compile(r"""(?<![A-Za-z0-9_])[A-Za-z]:\\[^\s"'<>|,;:()]+""")
_QUERY_SECRET_RE = re.compile(
    r"""(?i)([?&](?:token|access_token|api_key|apikey|key|secret|auth|session|sig|signature|password)=)((?:\\(?![\"'])|[^&#\s"'<>\\])+)"""
)
_SKYDRIVE_INLINE_SECRET_RE = re.compile(
    r"""(?i)\b((?:xsec_token|access[_-]?token|accessToken|auth[_-]?token|authToken|refresh[_-]?token|refreshToken|id[_-]?token|idToken|session[_-]?token|sessionToken|api[_-]?key|apiKey|client[_-]?secret|clientSecret|private[_-]?key|privateKey|token|password|passwd|secret)\s*[=:]\s*)(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\s"'&,;]+)"""
)
_JSON_CREDENTIAL_RE = re.compile(
    r"""(?i)(["'])(xsec_token|access[_-]?token|accessToken|auth[_-]?token|authToken|refresh[_-]?token|refreshToken|id[_-]?token|idToken|session[_-]?token|sessionToken|api[_-]?key|apiKey|client[_-]?secret|clientSecret|private[_-]?key|privateKey|token|password|passwd|secret|authorization|cookie|set-cookie)\1(\s*:\s*)("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')"""
)
_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*(\{[\s\S]*?\})\s*```", re.IGNORECASE)
_AGY_ERROR_RE = re.compile(r"AGY_ERROR:\s*(\{.*\})")


def _redact_model_id(model_id: str) -> str:
    if not model_id:
        return ""

    def _scrub(match: re.Match[str]) -> str:
        if match.group(1).lower() in _PUBLIC_MODEL_PROVIDERS:
            return match.group(0)
        return f"<GATEWAY>/{match.group(2)}/{match.group(3)}"

    return _GATEWAY_MODEL_RE.sub(_scrub, str(model_id).strip())


def _redact_text(text: str, *, max_chars: int = 500) -> str:
    """Scrub ANSI codes, secrets, cookies, private hosts, emails, and filesystem paths."""
    if not text:
        return ""
    out = _ANSI_FULL_RE.sub("", str(text))
    out = _WEBHOOK_RE.sub("<REDACTED_URL>", out)
    out = _CRED_URL_RE.sub("<REDACTED_URL>", out)
    out = _JSON_CREDENTIAL_RE.sub(
        lambda m: f"{m.group(1)}{m.group(2)}{m.group(1)}{m.group(3)}{m.group(4)[0]}<REDACTED_SECRET>{m.group(4)[0]}",
        out,
    )
    out = _QUERY_SECRET_RE.sub(r"\1<REDACTED_SECRET>", out)
    out = _HEADER_SECRET_RE.sub(r"\1<REDACTED_SECRET>", out)
    out = _BEARER_RE.sub("Bearer <REDACTED_SECRET>", out)
    out = _SECRET_TOKEN_RE.sub("<REDACTED_SECRET>", out)
    out = _ENV_SECRET_RE.sub(r"\1<REDACTED_SECRET>", out)

    def _scrub_email(match: re.Match[str]) -> str:
        domain = match.group(2).lower()
        if any(domain == d or domain.endswith("." + d) for d in _SAFE_EMAIL_DOMAINS):
            return match.group(0)
        return "<REDACTED_EMAIL>"

    out = _EMAIL_RE.sub(_scrub_email, out)
    out = _SSH_USER_IP_RE.sub("<REDACTED_HOST>", out)
    out = _PRIVATE_IP_RE.sub("<REDACTED_HOST>", out)
    out = _INTERNAL_DOMAIN_RE.sub("<REDACTED_HOST>", out)
    out = _HOST_ALIAS_RE.sub("<REDACTED_HOST>", out)

    def _scrub_gateway(match: re.Match[str]) -> str:
        if match.group(1).lower() in _PUBLIC_MODEL_PROVIDERS:
            return match.group(0)
        return f"<GATEWAY>/{match.group(2)}/{match.group(3)}"

    out = _GATEWAY_MODEL_RE.sub(_scrub_gateway, out)
    out = _HOME_PATH_REDACT_RE.sub(
        lambda m: (
            "<HOME>/<PATH>"
            if (
                "/" in m.group(1).split("Users/", 1)[-1].split("home/", 1)[-1]
                or "\\" in m.group(1).split("Users\\", 1)[-1]
            )
            else "<HOME>"
        ),
        out,
    )
    out = _ABS_PATH_REDACT_RE.sub("<PATH>", out)
    out = _WIN_PATH_REDACT_RE.sub("<PATH>", out)
    lines = [" ".join(ln.split()) for ln in out.replace("\r\n", "\n").splitlines()]
    cleaned = "\n".join(ln for ln in lines if ln).strip()
    if max_chars > 0 and len(cleaned) > max_chars:
        return cleaned[:max_chars]
    return cleaned


def _redact_value(value: Any, *, depth: int = 0) -> Any:
    if depth > 6:
        return _redact_text(str(value), max_chars=200)
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else 0.0
    if isinstance(value, str):
        return _redact_text(value, max_chars=500)
    if isinstance(value, Mapping):
        clean: dict[str, Any] = {}
        for k, v in value.items():
            key = str(k)
            if _is_sensitive_telemetry_key(key):
                continue
            clean[key] = _redact_value(v, depth=depth + 1)
        return clean
    if isinstance(value, (list, tuple)):
        return [_redact_value(item, depth=depth + 1) for item in value[:MAX_TELEMETRY_LIST_ITEMS]]
    return _redact_text(str(value), max_chars=500)


def _telemetry_lookup(telemetry: Mapping[str, Any] | None, *keys: str) -> Any:
    if not isinstance(telemetry, Mapping):
        return None
    for key in keys:
        if key in telemetry:
            return telemetry.get(key)
    return None


def _coerce_structured_debug_payload(value: Any) -> Any:
    if isinstance(value, str):
        text = value.strip()
        if text[:1] in "{[":
            try:
                parsed = json.loads(text)
            except (TypeError, ValueError, json.JSONDecodeError):
                return value
            if isinstance(parsed, (dict, list)):
                return parsed
    return value


def _redact_debug_text(text: str, *, max_chars: int = MAX_SKYDRIVE_DEBUG_CHARS) -> str:
    cleaned = _redact_text(text, max_chars=0)
    cleaned = _JSON_CREDENTIAL_RE.sub(r"\1\2\1\3\4<REDACTED_SECRET>\4", cleaned)
    cleaned = _SKYDRIVE_INLINE_SECRET_RE.sub(r"\1<REDACTED_SECRET>", cleaned)
    if max_chars > 0 and len(cleaned) > max_chars:
        return cleaned[:max_chars]
    return cleaned


def _redact_structured_debug_payload(value: Any, *, depth: int = 0) -> Any:
    """Preserve Skydive report / server-log structure while redacting secrets in strings."""
    value = _coerce_structured_debug_payload(value)
    if depth > MAX_SKYDRIVE_DEBUG_DEPTH:
        return _redact_debug_text(str(value), max_chars=400)
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else 0.0
    if isinstance(value, str):
        return _redact_debug_text(value)
    if isinstance(value, Mapping):
        clean: dict[str, Any] = {}
        for raw_key, raw_val in value.items():
            key = str(raw_key)
            if _is_sensitive_telemetry_key(key):
                continue
            clean[key] = _redact_structured_debug_payload(raw_val, depth=depth + 1)
        return clean
    if isinstance(value, (list, tuple)):
        return [
            _redact_structured_debug_payload(item, depth=depth + 1)
            for item in value[:MAX_TELEMETRY_LIST_ITEMS]
        ]
    return _redact_debug_text(str(value), max_chars=400)


_AGENT_REPORT_ALIAS_KEYS: tuple[str, ...] = (
    "agent_report",
    "agentReport",
    "koto_report",
    "kotoReport",
)
_SKYDRIVE_REPORT_ALIAS_KEYS: tuple[str, ...] = ("skydive_report", "skydiveReport")
_SERVER_LOG_ALIAS_KEYS: tuple[str, ...] = ("server_logs", "serverLogs")
_KOTO_DEBUG_ALIAS_KEYS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("koto_logs", ("koto_logs", "kotoLogs")),
    ("koto_telemetry", ("koto_telemetry", "kotoTelemetry")),
    ("koto_snapshot", ("koto_snapshot", "kotoSnapshot")),
)
_AGENT_DEBUG_KEYS: tuple[tuple[str, ...], ...] = (
    _AGENT_REPORT_ALIAS_KEYS,
    _SKYDRIVE_REPORT_ALIAS_KEYS,
    _SERVER_LOG_ALIAS_KEYS,
    *(aliases for _canonical, aliases in _KOTO_DEBUG_ALIAS_KEYS),
)


def _lookup_alias_value(mapping: Mapping[str, Any] | None, keys: tuple[str, ...]) -> Any:
    """Return the first non-None value among alias ``keys`` (camelCase/snake_case tolerant)."""
    if not isinstance(mapping, Mapping):
        return None
    for key in keys:
        if key in mapping and mapping.get(key) is not None:
            return mapping.get(key)
    return None


def _telemetry_driver(telemetry: Mapping[str, Any] | None) -> str:
    if not isinstance(telemetry, Mapping):
        return ""
    return str(telemetry.get("driver") or "").strip().lower()


def _agent_report_label(telemetry: Mapping[str, Any] | None) -> str:
    """Human-readable label for the structured desktop-agent report source."""
    driver = _telemetry_driver(telemetry)
    if driver == "koto":
        return "Koto"
    if driver == "skydive" or _lookup_alias_value(telemetry, _SKYDRIVE_REPORT_ALIAS_KEYS) is not None:
        return "Skydive"
    return "Desktop agent"


def _lookup_agent_report(telemetry: Mapping[str, Any] | None) -> Any:
    """Prefer agent_report for Koto; preserve skydive_report precedence otherwise."""
    if not isinstance(telemetry, Mapping):
        return None
    if _telemetry_driver(telemetry) == "koto":
        order = (*_AGENT_REPORT_ALIAS_KEYS, *_SKYDRIVE_REPORT_ALIAS_KEYS)
    else:
        order = (*_SKYDRIVE_REPORT_ALIAS_KEYS, *_AGENT_REPORT_ALIAS_KEYS)
    return _lookup_alias_value(telemetry, order)


def _has_agent_debug_payload(telemetry_obj: Mapping[str, Any] | None) -> bool:
    """True when any structured desktop-agent report/log payload is present."""
    if not isinstance(telemetry_obj, Mapping):
        return False
    return any(_lookup_alias_value(telemetry_obj, keys) is not None for keys in _AGENT_DEBUG_KEYS)


def _redact_telemetry(telemetry: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(telemetry, Mapping):
        return {}
    sanitized = _redact_value(telemetry, depth=0)
    if not isinstance(sanitized, dict):
        return {}
    report = _telemetry_lookup(telemetry, "skydive_report", "skydiveReport")
    if report is not None:
        sanitized["skydive_report"] = _redact_structured_debug_payload(report)
        sanitized.pop("skydiveReport", None)
    logs = _telemetry_lookup(telemetry, "server_logs", "serverLogs")
    if logs is not None:
        sanitized["server_logs"] = _redact_structured_debug_payload(logs)
        sanitized.pop("serverLogs", None)
    agent_report = _lookup_alias_value(telemetry, _AGENT_REPORT_ALIAS_KEYS)
    if agent_report is not None:
        sanitized["agent_report"] = _redact_structured_debug_payload(agent_report)
    for alias in _AGENT_REPORT_ALIAS_KEYS[1:]:
        sanitized.pop(alias, None)
    for canonical, aliases in _KOTO_DEBUG_ALIAS_KEYS:
        debug_value = _lookup_alias_value(telemetry, aliases)
        if debug_value is not None:
            sanitized[canonical] = _redact_structured_debug_payload(debug_value)
        for alias in aliases:
            if alias != canonical:
                sanitized.pop(alias, None)
    return sanitized


def _agent_report_cases(report: Any) -> list[Any]:
    report = _coerce_structured_debug_payload(report)
    if not isinstance(report, Mapping):
        return []
    for key in ("cases", "criteria", "results", "checks"):
        raw = report.get(key)
        if isinstance(raw, list):
            return raw
    return []


def _skydive_report_cases(report: Any) -> list[Any]:
    """Backward-compatible alias for :func:`_agent_report_cases`."""
    return _agent_report_cases(report)


def _format_agent_vlm_section(telemetry_obj: Mapping[str, Any] | None) -> list[str]:
    """Render structured desktop-agent report/log context for the VLM prompt (Koto/Skydive/agent)."""
    if not isinstance(telemetry_obj, Mapping):
        return []
    label = _agent_report_label(telemetry_obj)
    report = _lookup_agent_report(telemetry_obj)
    logs = _lookup_alias_value(telemetry_obj, _SERVER_LOG_ALIAS_KEYS)
    koto_extras: list[tuple[str, str, Any]] = []
    for canonical, aliases in _KOTO_DEBUG_ALIAS_KEYS:
        value = _lookup_alias_value(telemetry_obj, aliases)
        if value is not None and value != {} and value != []:
            koto_extras.append((canonical, canonical.replace("_", " ").capitalize(), value))
    if report is None and logs is None:
        if not koto_extras:
            return []

    lines: list[str] = [
        "",
        f"{label} structured report and correlated server logs:",
        f"You MAY use the provided {label} report and server/application logs as debugging evidence in addition to visible keyframes.",
        f"Cross-check {label} case statuses (PASS/FAIL/BLOCKED) and evidence against the captured keyframes.",
        "Correlate any UI failures or BLOCKED cases with server_logs error lines and stack traces to pinpoint actionable root causes.",
        "Put those root causes and concrete fix suggestions in blocking_p0 defects (suggested_fix + evidence).",
    ]

    report_obj = _coerce_structured_debug_payload(report)
    if isinstance(report_obj, Mapping):
        status = str(
            report_obj.get("status") or report_obj.get("overall") or report_obj.get("overall_status") or ""
        ).strip()
        if status:
            lines.append(f"{label} overall status: {_redact_debug_text(status, max_chars=80)}")
        notes = report_obj.get("notes") or report_obj.get("summary")
        if isinstance(notes, str) and notes.strip():
            lines.append(f"{label} notes: {_redact_debug_text(notes, max_chars=400)}")
        observations = report_obj.get("observations")
        if isinstance(observations, str):
            observations = [observations]
        if isinstance(observations, list) and observations:
            rendered_obs: list[str] = []
            for obs in observations[:12]:
                text = _redact_debug_text(_extract_entry_text(obs), max_chars=300).strip()
                if text:
                    rendered_obs.append(f"- {text}")
            if rendered_obs:
                lines.append(f"{label} observations:")
                lines.extend(rendered_obs)
        cases = _agent_report_cases(report_obj)
        if cases:
            lines.append(f"{label} cases:")
            for index, case in enumerate(cases[:20], 1):
                if isinstance(case, Mapping):
                    name = str(
                        case.get("name")
                        or case.get("criterion")
                        or case.get("id")
                        or case.get("title")
                        or f"case-{index}"
                    )
                    case_status = str(case.get("status") or case.get("result") or "").strip() or "UNKNOWN"
                    evidence = case.get("evidence") or case.get("notes") or case.get("detail") or ""
                    evidence_text = _redact_debug_text(str(evidence), max_chars=240) if evidence else ""
                    case_label = _redact_debug_text(name, max_chars=160)
                    if evidence_text:
                        lines.append(f"- [{case_status}] {case_label}: {evidence_text}")
                    else:
                        lines.append(f"- [{case_status}] {case_label}")
                else:
                    lines.append(f"- {_redact_debug_text(str(case), max_chars=240)}")
    elif report is not None:
        lines.append(f"{label} report: {_redact_debug_text(str(report), max_chars=800)}")

    for _canonical, title, extra_value in koto_extras:
        dumped_extra = json.dumps(extra_value, ensure_ascii=False, separators=(",", ":"))
        if len(dumped_extra) > MAX_SKYDRIVE_DEBUG_CHARS:
            dumped_extra = dumped_extra[:MAX_SKYDRIVE_DEBUG_CHARS] + "...(truncated)"
        lines.extend([f"{title}:", dumped_extra])

    log_items = _coerce_structured_debug_payload(logs)
    if isinstance(log_items, Mapping):
        log_items = [log_items]
    if isinstance(log_items, list) and log_items:
        lines.append("Correlated server/application logs:")
        for entry in log_items[:12]:
            if not isinstance(entry, Mapping):
                lines.append(f"- {_redact_debug_text(str(entry), max_chars=240)}")
                continue
            source = _redact_debug_text(str(entry.get("source") or entry.get("kind") or "log"), max_chars=160)
            error_count = entry.get("error_count", entry.get("errorCount"))
            header = f"- source={source}"
            if isinstance(error_count, int) and not isinstance(error_count, bool):
                header += f" error_count={error_count}"
            lines.append(header)
            error_lines = entry.get("error_lines", entry.get("errorLines"))
            if isinstance(error_lines, list):
                for err in error_lines[:8]:
                    lines.append(f"  error: {_redact_debug_text(_extract_entry_text(err), max_chars=300)}")
            tail = entry.get("tail")
            if isinstance(tail, str) and tail.strip():
                lines.append(f"  tail: {_redact_debug_text(tail, max_chars=500)}")

    compact = {
        key: telemetry_obj.get(key)
        for key in (
            "driver",
            *_AGENT_REPORT_ALIAS_KEYS,
            *_SKYDRIVE_REPORT_ALIAS_KEYS,
            *_SERVER_LOG_ALIAS_KEYS,
            *(alias for _canonical, aliases in _KOTO_DEBUG_ALIAS_KEYS for alias in aliases),
        )
        if key in telemetry_obj
    }
    if compact:
        dumped = json.dumps(compact, ensure_ascii=False, separators=(",", ":"))
        if len(dumped) > MAX_SKYDRIVE_PROMPT_CHARS:
            dumped = dumped[:MAX_SKYDRIVE_PROMPT_CHARS] + "...(truncated)"
        header = (
            "Redacted Skydive/server-log payload:"
            if label == "Skydive"
            else f"Redacted {label}/logs payload:"
        )
        lines.extend([header, dumped])
    return lines


def _format_skydive_vlm_section(telemetry_obj: Mapping[str, Any] | None) -> list[str]:
    """Backward-compatible alias for :func:`_format_agent_vlm_section`."""
    return _format_agent_vlm_section(telemetry_obj)


# ---------------------------------------------------------------------------
# Frozen Dataclasses
# ---------------------------------------------------------------------------


@dataclass
class Stage0CheckResult:
    ok: bool = True
    short_circuit: bool = False
    decision: str = "pass"  # pass | fail | inconclusive
    reason: str = ""
    blocking_p0: list[dict[str, Any]] = field(default_factory=list)
    advisory_p1: list[dict[str, Any]] = field(default_factory=list)
    soft_signals: list[str] = field(default_factory=list)
    video_valid: bool = False
    valid_keyframes: list[str] = field(default_factory=list)
    duration_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ReviewerSelection:
    runner_id: str = "agy"
    cli: str = "agy"
    binary: str = "agy"
    model_id: str = ""
    model_family: str = "gemini"
    effort: str = ""
    capability: str = "video_native"  # video_native | image_only | unsupported_visual
    requested_tier: str = "auto"
    effective_tier: str = "video"  # video | hybrid | keyframes
    downgrade_reason: str = ""
    fallback_chain: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class VlmReviewResult:
    decision: str = "inconclusive"  # pass | fail | inconclusive
    summary: str = ""
    inspected_artifacts: list[str] = field(default_factory=list)
    blocking_p0: list[dict[str, Any]] = field(default_factory=list)
    advisory_p1: list[dict[str, Any]] = field(default_factory=list)
    gate_policy: dict[str, Any] = field(default_factory=dict)
    review_meta: dict[str, Any] = field(default_factory=dict)
    error_fingerprint: str = ""
    raw_output_tail: str = ""
    criteria_results: list[dict[str, Any]] = field(default_factory=list)
    visual_evidence: list[str] = field(default_factory=list)
    secondary_review: dict[str, Any] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return self.decision == "pass"

    def to_dict(self) -> dict[str, Any]:
        verdict: dict[str, Any] = {
            "decision": self.decision,
            "summary": self.summary,
            "inspected_artifacts": list(self.inspected_artifacts),
            "blocking_p0": list(self.blocking_p0),
            "advisory_p1": list(self.advisory_p1),
        }
        if self.criteria_results:
            verdict["criteria_results"] = [dict(item) for item in self.criteria_results]
        if self.visual_evidence:
            verdict["visual_evidence"] = list(self.visual_evidence)
        payload: dict[str, Any] = {
            "schema_version": 1,
            "verdict": verdict,
            "gate_policy": dict(self.gate_policy),
            "review_meta": dict(self.review_meta),
            "error_fingerprint": self.error_fingerprint,
        }
        if self.secondary_review:
            payload["review"] = {"secondary_review": dict(self.secondary_review)}
        return payload


# ---------------------------------------------------------------------------
# Fingerprinting & Token Estimation
# ---------------------------------------------------------------------------


def _safe_nonneg_float(value: Any, default: float = 0.0) -> float:
    if isinstance(value, bool):
        return default
    try:
        num = float(value)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(num) or num < 0.0:
        return default
    return num


def _safe_confidence(value: Any, default: float = 0.0) -> float:
    if isinstance(value, bool):
        return default
    try:
        num = float(value)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(num):
        return default
    return max(0.0, min(1.0, num))


def compute_ui_error_fingerprint(qualified_p0: list[dict[str, Any]]) -> str:
    """Stable canonical P0 fingerprint resilient to VLM wording variation."""
    if not qualified_p0:
        return ""
    canon_items: set[str] = set()
    for finding in qualified_p0:
        if not isinstance(finding, Mapping):
            continue
        cat = str(finding.get("category") or "other").strip().lower()
        if cat.startswith("telemetry_"):
            ev = str(finding.get("evidence") or finding.get("summary") or "")
            ev_fp = qa_closeout.compute_error_fingerprint(ev)[:12]
            canon_items.add(f"{cat}:{ev_fp}")
        else:
            ts = _safe_nonneg_float(finding.get("timestamp_sec"), 0.0)
            bucket = int(ts // 2) * 2
            canon_items.add(f"{cat}@{bucket}s")
    if not canon_items:
        return ""
    return hashlib.sha256("\n".join(sorted(canon_items)).encode("utf-8")).hexdigest()[:16]


def estimate_vlm_tokens(
    *,
    cli: str,
    effective_tier: str,
    video_secs: float = 0.0,
    keyframe_count: int = 0,
    keyframe_max_dim: int = 1280,
    prompt_chars: int = 2000,
) -> dict[str, int]:
    norm_cli = _normalize_cli_name(cli)
    base = HARNESS_BASE_INPUT_TOKENS.get(norm_cli, 25_000)
    prompt_tok = max(200, max(0, int(prompt_chars)) // 4)
    clamped_secs = min(MAX_VIDEO_DURATION_SECS, _safe_nonneg_float(video_secs, 0.0))
    video_tok = int(round(clamped_secs * 280)) if effective_tier in ("video", "hybrid") else 0
    per_img = 650 if keyframe_max_dim <= 800 else 1_360
    img_tok = (
        min(MAX_KEYFRAMES, max(0, int(keyframe_count))) * per_img
        if effective_tier in ("keyframes", "hybrid")
        else 0
    )
    est_in = base + prompt_tok + video_tok + img_tok
    est_out = 450
    return {
        "harness_overhead_tokens": base,
        "estimated_media_tokens": video_tok + img_tok,
        "input_tokens": est_in,
        "output_tokens": est_out,
        "total_tokens": est_in + est_out,
    }


# ---------------------------------------------------------------------------
# Stage 0: Pure-Stdlib Media Integrity, PNG Blank Detector & Telemetry Checks
# ---------------------------------------------------------------------------


def _is_safe_regular_file(path: Path) -> bool:
    """Return True iff path exists, is a regular file, and is not a symlink."""
    try:
        st = os.lstat(path)
    except OSError:
        return False
    if stat.S_ISLNK(st.st_mode):
        return False
    return stat.S_ISREG(st.st_mode)


def _read_regular_nofollow(path: Path, max_bytes: int | None = None) -> bytes | None:
    """Open and read a regular non-symlink file using O_NOFOLLOW when supported."""
    if not _is_safe_regular_file(path):
        return None
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None
        if max_bytes is not None and st.st_size > max_bytes:
            return None
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            total += len(chunk)
            if max_bytes is not None and total > max_bytes:
                return None
            chunks.append(chunk)
        return b"".join(chunks)
    except OSError:
        return None
    finally:
        os.close(fd)


def _probe_video_file(video_path: str | Path | None) -> dict[str, Any]:
    """Validate video media file (regular non-symlink, size >= 2048, optional ffprobe)."""
    info: dict[str, Any] = {
        "provided": False,
        "valid": False,
        "reason": "",
        "size_bytes": 0,
        "codec": "",
        "duration_secs": 0.0,
        "width": 0,
        "height": 0,
        "ffprobe_checked": False,
    }
    if not video_path:
        return info
    path = Path(video_path)
    info["provided"] = True
    if not _is_safe_regular_file(path):
        info["reason"] = "media_missing_or_empty"
        return info
    try:
        size_bytes = path.stat().st_size
    except OSError:
        info["reason"] = "media_missing_or_empty"
        return info
    info["size_bytes"] = size_bytes
    if size_bytes < MIN_VIDEO_BYTES:
        info["reason"] = "media_missing_or_empty"
        return info

    ffprobe_bin = shutil.which("ffprobe")
    if ffprobe_bin:
        try:
            proc = subprocess.run(
                [
                    ffprobe_bin,
                    "-v",
                    "error",
                    "-select_streams",
                    "v:0",
                    "-show_entries",
                    "stream=codec_name,width,height,duration",
                    "-show_entries",
                    "format=duration",
                    "-of",
                    "json",
                    str(path),
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                errors="replace",
                timeout=5,
                check=False,
            )
            info["ffprobe_checked"] = True
            if proc.returncode != 0:
                info["reason"] = "corrupt_video"
                return info
            payload = json.loads(proc.stdout or "{}")
            streams = payload.get("streams") if isinstance(payload, dict) else None
            fmt = payload.get("format") if isinstance(payload, dict) else None
            if not isinstance(streams, list) or not streams or not isinstance(streams[0], dict):
                info["reason"] = "corrupt_video"
                return info
            stream0 = streams[0]
            width = int(stream0.get("width") or 0)
            height = int(stream0.get("height") or 0)
            if width <= 0 or height <= 0:
                info["reason"] = "corrupt_video"
                return info
            info["width"] = width
            info["height"] = height
            info["codec"] = str(stream0.get("codec_name") or "").strip().lower()

            raw_dur = None
            if isinstance(fmt, dict) and fmt.get("duration") not in (None, "", "N/A"):
                raw_dur = fmt.get("duration")
            elif stream0.get("duration") not in (None, "", "N/A"):
                raw_dur = stream0.get("duration")
            if raw_dur is not None:
                try:
                    dur_val = float(raw_dur)
                    if math.isfinite(dur_val):
                        if dur_val < MIN_VIDEO_DURATION_SECS:
                            info["reason"] = "corrupt_video"
                            return info
                        info["duration_secs"] = dur_val
                except (TypeError, ValueError):
                    pass
            info["valid"] = True
            return info
        except (OSError, subprocess.SubprocessError, ValueError):
            # If ffprobe itself failed to launch or timed out, fall back to size check.
            pass

    suffix = path.suffix.lower()
    if suffix == ".mp4":
        info["codec"] = "h264"
    elif suffix == ".webm":
        info["codec"] = "vp9"
    info["valid"] = True
    return info


def _parse_png_chunks(data: bytes) -> tuple[int, int, int, int, int, bytes, bytes] | None:
    """Parse PNG signature, IHDR, optional PLTE, and concatenated IDAT payload."""
    if len(data) < 33 or not data.startswith(PNG_SIGNATURE):
        return None
    offset = 8
    width = height = bit_depth = color_type = interlace = 0
    saw_ihdr = False
    palette = b""
    idat_parts: list[bytes] = []
    data_len = len(data)
    while offset + 8 <= data_len:
        length, chunk_type = struct.unpack(">I4s", data[offset : offset + 8])
        offset += 8
        if offset + length + 4 > data_len:
            break
        chunk_data = data[offset : offset + length]
        offset += length + 4  # skip chunk data + CRC
        if chunk_type == b"IHDR":
            if length != 13:
                return None
            width, height, bit_depth, color_type, comp, filt, interlace = struct.unpack(
                ">IIBBBBB", chunk_data
            )
            if comp != 0 or filt != 0:
                return None
            if color_type not in (0, 2, 3, 4, 6):
                return None
            if bit_depth not in (1, 2, 4, 8, 16):
                return None
            if width <= 0 or height <= 0 or width > _MAX_PNG_DIM or height > _MAX_PNG_DIM:
                return None
            saw_ihdr = True
        elif chunk_type == b"PLTE":
            palette = chunk_data
        elif chunk_type == b"IDAT":
            idat_parts.append(chunk_data)
        elif chunk_type == b"IEND":
            break
    if not saw_ihdr:
        return None
    return width, height, bit_depth, color_type, interlace, palette, b"".join(idat_parts)


def _is_valid_png_file(path: Path) -> bool:
    """Verify non-symlink regular file with PNG signature and valid IHDR."""
    if not _is_safe_regular_file(path):
        return False
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError:
        return False
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size < 33:
            return False
        head = os.read(fd, 64)
    except OSError:
        return False
    finally:
        os.close(fd)
    if len(head) < 33 or not head.startswith(PNG_SIGNATURE):
        return False
    length, chunk_type = struct.unpack(">I4s", head[8:16])
    if chunk_type != b"IHDR" or length != 13:
        return False
    width, height, bit_depth, color_type, comp, filt, _interlace = struct.unpack(
        ">IIBBBBB", head[16:29]
    )
    return (
        width > 0
        and height > 0
        and width <= _MAX_PNG_DIM
        and height <= _MAX_PNG_DIM
        and comp == 0
        and filt == 0
        and color_type in (0, 2, 3, 4, 6)
        and bit_depth in (1, 2, 4, 8, 16)
    )


def _decode_png_uniformity(path: Path) -> tuple[bool, float, int, int] | None:
    """Decode PNG scanlines using pure stdlib and compute quantized-RGB uniformity.

    Supports PNG color types 0 (Gray), 2 (RGB), 3 (Indexed/PLTE), 4 (Gray+Alpha),
    6 (RGBA) and filter types 0..4 (None, Sub, Up, Average, Paeth).
    Returns ``(is_blank, dominant_ratio, width, height)`` or ``None`` if unreadable.
    """
    data = _read_regular_nofollow(path, max_bytes=32 * 1024 * 1024)
    if not data:
        return None
    parsed = _parse_png_chunks(data)
    if parsed is None:
        return None
    width, height, bit_depth, color_type, interlace, palette, idat = parsed
    if interlace != 0 or not idat:
        return None
    if color_type == 3 and len(palette) < 3:
        return None

    channels = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}[color_type]
    bits_per_pixel = channels * bit_depth
    bpp = max(1, (bits_per_pixel + 7) // 8)
    row_bytes = (width * bits_per_pixel + 7) // 8
    expected_raw = height * (1 + row_bytes)
    if expected_raw <= 0 or expected_raw > _MAX_PNG_DECOMPRESSED_BYTES:
        return None

    try:
        decompressor = zlib.decompressobj()
        raw = decompressor.decompress(idat, expected_raw + 16)
        if not decompressor.eof and len(raw) < expected_raw:
            raw += decompressor.flush()
    except zlib.error:
        return None
    if len(raw) < expected_raw:
        return None

    step_y = max(1, height // 64)
    step_x = max(1, width // 64)
    sample_rows = set(range(0, height, step_y))
    sample_cols = list(range(0, width, step_x))
    total_expected = len(sample_rows) * len(sample_cols)
    max_non_dominant = total_expected * (1.0 - BLANK_UNIFORMITY_THRESHOLD)

    palette_entries: list[tuple[int, int, int]] = []
    if color_type == 3:
        num_entries = len(palette) // 3
        palette_entries = [
            (palette[i * 3], palette[i * 3 + 1], palette[i * 3 + 2]) for i in range(num_entries)
        ]

    zero_row = bytes(row_bytes)
    zero_tail = bytes(max(0, row_bytes - bpp))
    prev = bytearray(row_bytes)
    prev_uniform = True
    buckets: Counter[tuple[int, int, int]] = Counter()
    total_sampled = 0
    stride = 1 + row_bytes
    raw_view = memoryview(raw)

    for y in range(height):
        pos = y * stride
        ftype = raw[pos]
        line = raw_view[pos + 1 : pos + stride]

        if ftype == 0:
            recon = bytearray(line)
        elif ftype == 1:
            if row_bytes > bpp and line[bpp:] == zero_tail:
                unit = bytes(line[:bpp])
                reps = (row_bytes + bpp - 1) // bpp
                recon = bytearray((unit * reps)[:row_bytes])
            else:
                recon = bytearray(row_bytes)
                recon[:bpp] = line[:bpp]
                for i in range(bpp, row_bytes):
                    recon[i] = (line[i] + recon[i - bpp]) & 0xFF
        elif ftype == 2:
            if line == zero_row:
                recon = bytearray(prev)
            else:
                recon = bytearray((line[i] + prev[i]) & 0xFF for i in range(row_bytes))
        elif ftype == 3:
            recon = bytearray(row_bytes)
            for i in range(bpp):
                recon[i] = (line[i] + (prev[i] >> 1)) & 0xFF
            for i in range(bpp, row_bytes):
                recon[i] = (line[i] + ((recon[i - bpp] + prev[i]) >> 1)) & 0xFF
        elif ftype == 4:
            if y > 0 and prev_uniform and line == zero_row:
                recon = bytearray(prev)
            else:
                recon = bytearray(row_bytes)
                for i in range(bpp):
                    recon[i] = (line[i] + prev[i]) & 0xFF
                for i in range(bpp, row_bytes):
                    a = recon[i - bpp]
                    b = prev[i]
                    c = prev[i - bpp]
                    p = a + b - c
                    pa = p - a if p >= a else a - p
                    pb = p - b if p >= b else b - p
                    pc = p - c if p >= c else c - p
                    if pa <= pb and pa <= pc:
                        pr = a
                    elif pb <= pc:
                        pr = b
                    else:
                        pr = c
                    recon[i] = (line[i] + pr) & 0xFF
        else:
            return None

        if y in sample_rows:
            if bit_depth == 8:
                if color_type == 2:
                    for x in sample_cols:
                        o = x * 3
                        buckets[(recon[o] >> 4, recon[o + 1] >> 4, recon[o + 2] >> 4)] += 1
                elif color_type == 6:
                    for x in sample_cols:
                        o = x * 4
                        if recon[o + 3] == 0:
                            buckets[(0, 0, 0)] += 1
                        else:
                            buckets[(recon[o] >> 4, recon[o + 1] >> 4, recon[o + 2] >> 4)] += 1
                elif color_type == 0:
                    for x in sample_cols:
                        g = recon[x] >> 4
                        buckets[(g, g, g)] += 1
                elif color_type == 4:
                    for x in sample_cols:
                        o = x * 2
                        if recon[o + 1] == 0:
                            buckets[(0, 0, 0)] += 1
                        else:
                            g = recon[o] >> 4
                            buckets[(g, g, g)] += 1
                elif color_type == 3:
                    plen = len(palette_entries)
                    for x in sample_cols:
                        idx = recon[x]
                        if idx < plen:
                            r, g, b = palette_entries[idx]
                            buckets[(r >> 4, g >> 4, b >> 4)] += 1
                        else:
                            q = idx >> 4
                            buckets[(q, q, q)] += 1
            elif bit_depth == 16:
                pixel_bytes = channels * 2
                for x in sample_cols:
                    o = x * pixel_bytes
                    if color_type == 2:
                        buckets[(recon[o] >> 4, recon[o + 2] >> 4, recon[o + 4] >> 4)] += 1
                    elif color_type == 6:
                        if recon[o + 6] == 0 and recon[o + 7] == 0:
                            buckets[(0, 0, 0)] += 1
                        else:
                            buckets[(recon[o] >> 4, recon[o + 2] >> 4, recon[o + 4] >> 4)] += 1
                    elif color_type == 0:
                        g = recon[o] >> 4
                        buckets[(g, g, g)] += 1
                    elif color_type == 4:
                        if recon[o + 2] == 0 and recon[o + 3] == 0:
                            buckets[(0, 0, 0)] += 1
                        else:
                            g = recon[o] >> 4
                            buckets[(g, g, g)] += 1
            else:
                # 1, 2, or 4 bit depth (color_type 0 or 3)
                ppb = 8 // bit_depth
                mask = (1 << bit_depth) - 1
                plen = len(palette_entries)
                for x in sample_cols:
                    bval = recon[x // ppb]
                    shift = 8 - bit_depth * ((x % ppb) + 1)
                    sample = (bval >> shift) & mask
                    if color_type == 3 and sample < plen:
                        r, g, b = palette_entries[sample]
                        buckets[(r >> 4, g >> 4, b >> 4)] += 1
                    else:
                        g8 = (sample * 255) // mask
                        q = g8 >> 4
                        buckets[(q, q, q)] += 1
            total_sampled += len(sample_cols)
            if height > 64 and buckets:
                cur_max = buckets.most_common(1)[0][1]
                if (total_sampled - cur_max) > max_non_dominant:
                    return False, cur_max / float(total_sampled), width, height

        # Track whether recon is pixel-uniform for Paeth zero-row fast path.
        if prev_uniform:
            unit = recon[:bpp]
            prev_uniform = recon == unit * (row_bytes // bpp) + unit[: row_bytes % bpp]
        prev = recon

    if total_sampled <= 0 or not buckets:
        return None
    dominant_count = buckets.most_common(1)[0][1]
    dominant_ratio = dominant_count / float(total_sampled)
    return dominant_ratio >= BLANK_UNIFORMITY_THRESHOLD, dominant_ratio, width, height


def _extract_entry_timestamp(entry: Any) -> float:
    if isinstance(entry, Mapping):
        if "timestamp_sec" in entry:
            return _safe_nonneg_float(entry.get("timestamp_sec"), 0.0)
        if "t_sec" in entry:
            return _safe_nonneg_float(entry.get("t_sec"), 0.0)
        if "t_ms" in entry:
            return _safe_nonneg_float(entry.get("t_ms"), 0.0) / 1000.0
        if "timestamp_ms" in entry:
            return _safe_nonneg_float(entry.get("timestamp_ms"), 0.0) / 1000.0
    return 0.0


def _extract_entry_text(entry: Any) -> str:
    if isinstance(entry, str):
        return entry
    if isinstance(entry, Mapping):
        parts: list[str] = []
        for key in ("message", "text", "error", "reason", "detail"):
            val = entry.get(key)
            if isinstance(val, str) and val.strip():
                parts.append(val.strip())
                break
        url = entry.get("url")
        if isinstance(url, str) and url.strip():
            parts.append(f"url={url.strip()}")
        stack = entry.get("stack")
        if isinstance(stack, str) and stack.strip():
            first_stack = stack.strip().splitlines()[0]
            parts.append(first_stack)
        return " | ".join(parts) if parts else json.dumps(entry, ensure_ascii=False, default=str)
    return str(entry)


def _compile_ignore_patterns(patterns: list[str] | tuple[str, ...]) -> list[re.Pattern[str]]:
    compiled: list[re.Pattern[str]] = []
    for raw in patterns:
        if not isinstance(raw, str) or not raw.strip():
            continue
        try:
            compiled.append(re.compile(raw, re.IGNORECASE))
        except re.error:
            compiled.append(re.compile(re.escape(raw), re.IGNORECASE))
    return compiled


def _allow_blank_screen(policy: UiVerifyPolicy | None) -> bool:
    if policy is None:
        return False
    if bool(getattr(policy, "allow_blank_screen", False)):
        return True
    scenario = getattr(policy, "scenario", None)
    if isinstance(scenario, Mapping):
        return bool(scenario.get("allow_blank_screen", scenario.get("allowBlankScreen", False)))
    return False


def run_stage0_precheck(
    *,
    video_path: str | Path | None = None,
    keyframe_paths: list[str | Path] | tuple[str | Path, ...] = (),
    telemetry: dict[str, Any] | None = None,
    policy: UiVerifyPolicy | None = None,
) -> Stage0CheckResult:
    """Deterministic zero-token pre-check over media integrity, blank screens, and telemetry."""
    started = time.monotonic()
    eff_policy = policy if policy is not None else UiVerifyPolicy()
    blocking_p0: list[dict[str, Any]] = []
    advisory_p1: list[dict[str, Any]] = []
    soft_signals: list[str] = []

    # 1. Media integrity checks (reject symlinks, verify video size / ffprobe, PNG sig)
    video_info = _probe_video_file(video_path)
    video_valid = bool(video_info["valid"])

    valid_keyframes: list[str] = []
    for kp in keyframe_paths or ():
        if not kp:
            continue
        path = Path(kp)
        if _is_valid_png_file(path):
            valid_keyframes.append(str(path))

    # 2. Pure-stdlib PNG blank/monochrome screen detector
    if valid_keyframes and not _allow_blank_screen(eff_policy):
        ratios: list[float] = []
        all_decoded = True
        for kp_str in valid_keyframes:
            decoded = _decode_png_uniformity(Path(kp_str))
            if decoded is None:
                all_decoded = False
                break
            is_blank, ratio, _w, _h = decoded
            if not is_blank:
                all_decoded = False
                break
            ratios.append(ratio)
        if all_decoded and len(ratios) == len(valid_keyframes):
            min_ratio = min(ratios)
            blocking_p0.append({
                "timestamp_sec": 0.0,
                "category": "blank_screen",
                "summary": f"All {len(valid_keyframes)} keyframe(s) are blank or monochrome",
                "evidence": (
                    f"Deterministic PNG check: {len(valid_keyframes)}/{len(valid_keyframes)} "
                    f"keyframes >=99.5% uniform single color (min_ratio={min_ratio:.4f})."
                ),
                "suggested_fix": (
                    "Inspect app bootstrap, route rendering, root mount container, and CSS visibility."
                ),
                "confidence": 0.98,
                "source": "stage0",
            })

    # 3. Telemetry hard checks & soft signals
    tel = telemetry if isinstance(telemetry, Mapping) else {}
    ignore_regexes = _compile_ignore_patterns(eff_policy.ignore_console_patterns)

    # 3a. Uncaught JS exceptions (pageerrors)
    raw_pageerrors = tel.get("pageerrors")
    if raw_pageerrors is None:
        raw_pageerrors = tel.get("page_errors")
    if isinstance(raw_pageerrors, list):
        for entry in raw_pageerrors[:5]:
            raw_msg = _extract_entry_text(entry)
            redacted_msg = _redact_text(raw_msg, max_chars=380) or "Uncaught pageerror"
            ts = _extract_entry_timestamp(entry)
            blocking_p0.append({
                "timestamp_sec": ts,
                "category": "telemetry_pageerror",
                "summary": _redact_text(f"Uncaught pageerror: {redacted_msg}", max_chars=240),
                "evidence": redacted_msg[:400],
                "suggested_fix": "Fix the uncaught JavaScript runtime exception reported by pageerror.",
                "confidence": 1.0,
                "source": "stage0",
            })
    elif isinstance(raw_pageerrors, int) and not isinstance(raw_pageerrors, bool) and raw_pageerrors > 0:
        blocking_p0.append({
            "timestamp_sec": 0.0,
            "category": "telemetry_pageerror",
            "summary": f"Uncaught pageerror count={raw_pageerrors}",
            "evidence": f"Telemetry reported pageerrors={raw_pageerrors}.",
            "suggested_fix": "Fix the uncaught JavaScript runtime exception reported by pageerror.",
            "confidence": 1.0,
            "source": "stage0",
        })

    # 3b. Console errors (respecting policy.ignore_console_patterns)
    raw_console = tel.get("console_errors")
    if raw_console is None:
        raw_console = tel.get("consoleErrors")
    if isinstance(raw_console, list):
        unignored_console: list[Any] = []
        for entry in raw_console:
            raw_msg = _extract_entry_text(entry)
            if any(pat.search(raw_msg) for pat in ignore_regexes):
                continue
            unignored_console.append((entry, raw_msg))
        for entry, raw_msg in unignored_console[:5]:
            redacted_msg = _redact_text(raw_msg, max_chars=380) or "Browser console.error"
            ts = _extract_entry_timestamp(entry)
            blocking_p0.append({
                "timestamp_sec": ts,
                "category": "telemetry_console_error",
                "summary": _redact_text(f"Console error: {redacted_msg}", max_chars=240),
                "evidence": redacted_msg[:400],
                "suggested_fix": "Resolve the unignored browser console error during the UI flow.",
                "confidence": 0.95,
                "source": "stage0",
            })
    elif isinstance(raw_console, int) and not isinstance(raw_console, bool) and raw_console > 0:
        blocking_p0.append({
            "timestamp_sec": 0.0,
            "category": "telemetry_console_error",
            "summary": f"Console error count={raw_console}",
            "evidence": f"Telemetry reported console_errors={raw_console}.",
            "suggested_fix": "Resolve the unignored browser console error during the UI flow.",
            "confidence": 0.95,
            "source": "stage0",
        })

    # 3c. HTTP 5xx (hard P0) and HTTP 4xx (soft signal)
    http_5xx_found = 0
    http_entries: list[Any] = []
    for key in ("http_errors", "httpErrors", "network_errors", "responses"):
        val = tel.get(key)
        if isinstance(val, list):
            http_entries.extend(val)

    for entry in http_entries:
        if not isinstance(entry, Mapping):
            continue
        raw_status = entry.get("status")
        if isinstance(raw_status, bool) or raw_status is None:
            continue
        try:
            status_code = int(raw_status)
        except (TypeError, ValueError):
            continue
        url = str(entry.get("url") or "").strip()
        method = str(entry.get("method") or "GET").strip().upper()
        redacted_url = _redact_text(url, max_chars=240)
        ts = _extract_entry_timestamp(entry)
        if 500 <= status_code <= 599:
            http_5xx_found += 1
            if http_5xx_found <= 5:
                ev = f"HTTP {status_code} {method} {redacted_url}".strip()
                blocking_p0.append({
                    "timestamp_sec": ts,
                    "category": "telemetry_http_5xx",
                    "summary": _redact_text(f"Server error {ev}", max_chars=240),
                    "evidence": ev[:400],
                    "suggested_fix": "Fix the backend/API handler returning HTTP 5xx during UI execution.",
                    "confidence": 1.0,
                    "source": "stage0",
                })
        elif 400 <= status_code <= 499:
            if "/favicon.ico" not in url.lower():
                soft_signals.append(_redact_text(f"HTTP {status_code} {method} {redacted_url}".strip(), max_chars=240))

    raw_http_5xx = tel.get("http_5xx")
    if http_5xx_found == 0:
        if isinstance(raw_http_5xx, list):
            for entry in raw_http_5xx[:5]:
                ev = _redact_text(_extract_entry_text(entry), max_chars=380) or "HTTP 5xx response"
                blocking_p0.append({
                    "timestamp_sec": _extract_entry_timestamp(entry),
                    "category": "telemetry_http_5xx",
                    "summary": _redact_text(f"Server error: {ev}", max_chars=240),
                    "evidence": ev[:400],
                    "suggested_fix": "Fix the backend/API handler returning HTTP 5xx during UI execution.",
                    "confidence": 1.0,
                    "source": "stage0",
                })
        elif isinstance(raw_http_5xx, int) and not isinstance(raw_http_5xx, bool) and raw_http_5xx > 0:
            blocking_p0.append({
                "timestamp_sec": 0.0,
                "category": "telemetry_http_5xx",
                "summary": f"Server HTTP 5xx count={raw_http_5xx}",
                "evidence": f"Telemetry reported http_5xx={raw_http_5xx}.",
                "suggested_fix": "Fix the backend/API handler returning HTTP 5xx during UI execution.",
                "confidence": 1.0,
                "source": "stage0",
            })

    # 3d. Soft signals (never short-circuit)
    raw_http_4xx = tel.get("http_4xx")
    if isinstance(raw_http_4xx, list):
        for entry in raw_http_4xx[:10]:
            text = _extract_entry_text(entry)
            if "/favicon.ico" not in text.lower():
                soft_signals.append(_redact_text(f"HTTP 4xx: {text}", max_chars=240))
    elif isinstance(raw_http_4xx, int) and not isinstance(raw_http_4xx, bool) and raw_http_4xx > 0:
        soft_signals.append(f"HTTP 4xx responses: {raw_http_4xx}")

    raw_cls = tel.get("cls") if "cls" in tel else tel.get("layout_shift")
    if isinstance(raw_cls, (int, float)) and not isinstance(raw_cls, bool) and math.isfinite(float(raw_cls)):
        if float(raw_cls) > 0.25:
            soft_signals.append(f"High Cumulative Layout Shift (CLS={float(raw_cls):.3f} > 0.25)")

    # Horizontal overflow
    overflow_flag = tel.get("horizontal_overflow", tel.get("horizontalOverflow"))
    overflow_elems = tel.get("overflow_elements", tel.get("overflowElements"))
    scroll_w = tel.get("scrollWidth", tel.get("scroll_width"))
    inner_w = tel.get("innerWidth", tel.get("inner_width"))
    if isinstance(overflow_flag, bool) and overflow_flag:
        soft_signals.append("Horizontal overflow detected on viewport")
    elif isinstance(overflow_elems, int) and not isinstance(overflow_elems, bool) and overflow_elems > 0:
        soft_signals.append(f"Horizontal overflow elements={overflow_elems}")
    elif isinstance(overflow_elems, list) and overflow_elems:
        soft_signals.append(f"Horizontal overflow elements={len(overflow_elems)}")
    elif (
        isinstance(scroll_w, (int, float))
        and isinstance(inner_w, (int, float))
        and not isinstance(scroll_w, bool)
        and not isinstance(inner_w, bool)
        and float(scroll_w) > float(inner_w) + 4.0
    ):
        soft_signals.append(
            f"Horizontal overflow: scrollWidth={int(scroll_w)} > innerWidth={int(inner_w)}"
        )

    # Broken images
    broken_imgs = tel.get("broken_images", tel.get("brokenImages"))
    if isinstance(broken_imgs, list) and broken_imgs:
        sample = _redact_text(_extract_entry_text(broken_imgs[0]), max_chars=160)
        soft_signals.append(f"Broken images={len(broken_imgs)} (e.g. {sample})")
    elif isinstance(broken_imgs, int) and not isinstance(broken_imgs, bool) and broken_imgs > 0:
        soft_signals.append(f"Broken images={broken_imgs}")

    # Failed network requests (soft)
    req_failed = tel.get("request_failed", tel.get("requestfailed", tel.get("failed_requests")))
    if isinstance(req_failed, list) and req_failed:
        sample = _redact_text(_extract_entry_text(req_failed[0]), max_chars=160)
        soft_signals.append(f"Failed network requests={len(req_failed)} (e.g. {sample})")
    elif isinstance(req_failed, int) and not isinstance(req_failed, bool) and req_failed > 0:
        soft_signals.append(f"Failed network requests={req_failed}")

    # Desktop-agent (Skydive/Koto) FAIL/BLOCKED cases and correlated server-log errors are
    # soft signals for VLM; they must not Stage-0 short-circuit, so reviewers can still
    # inspect keyframes + report + logs.
    report_label = _agent_report_label(tel)
    report = _coerce_structured_debug_payload(_lookup_agent_report(tel))
    if isinstance(report, Mapping):
        overall = str(
            report.get("status") or report.get("overall") or report.get("overall_status") or ""
        ).strip().upper()
        if overall in {"FAIL", "BLOCKED"}:
            soft_signals.append(f"{report_label} report status={overall}")
        for case in _agent_report_cases(report)[:12]:
            if not isinstance(case, Mapping):
                continue
            case_status = str(case.get("status") or case.get("result") or "").strip().upper()
            if case_status not in {"FAIL", "BLOCKED"}:
                continue
            case_name = str(case.get("name") or case.get("criterion") or case.get("id") or "case")
            soft_signals.append(
                _redact_text(f"{report_label} case {case_status}: {case_name}", max_chars=240)
            )
    server_logs = _coerce_structured_debug_payload(_telemetry_lookup(tel, "server_logs", "serverLogs"))
    if isinstance(server_logs, Mapping):
        server_logs = [server_logs]
    if isinstance(server_logs, list):
        for entry in server_logs[:8]:
            if not isinstance(entry, Mapping):
                continue
            error_lines = entry.get("error_lines", entry.get("errorLines"))
            error_count = entry.get("error_count", entry.get("errorCount"))
            source = str(entry.get("source") or entry.get("kind") or "server_log")
            if isinstance(error_lines, list) and error_lines:
                sample = _redact_text(_extract_entry_text(error_lines[0]), max_chars=160)
                soft_signals.append(
                    _redact_text(
                        f"Server log errors source={source} count={len(error_lines)} (e.g. {sample})",
                        max_chars=240,
                    )
                )
            elif isinstance(error_count, int) and not isinstance(error_count, bool) and error_count > 0:
                soft_signals.append(
                    _redact_text(f"Server log errors source={source} count={error_count}", max_chars=240)
                )

    # Deduplicate soft signals while preserving order
    soft_signals = list(dict.fromkeys(s for s in soft_signals if s))

    duration_ms = int((time.monotonic() - started) * 1000)

    if blocking_p0:
        categories = list(dict.fromkeys(f["category"] for f in blocking_p0))
        return Stage0CheckResult(
            ok=False,
            short_circuit=bool(eff_policy.fail_fast_on_telemetry),
            decision="fail",
            reason=",".join(categories),
            blocking_p0=blocking_p0,
            advisory_p1=advisory_p1,
            soft_signals=soft_signals,
            video_valid=video_valid,
            valid_keyframes=valid_keyframes,
            duration_ms=duration_ms,
        )

    # Keyframe-only captures, including Skydive/Koto desktop E2E (telemetry.driver in
    # ('skydive', 'koto') with PNG keyframes and no .mp4), are valid media when at least
    # one non-blank keyframe exists.
    if not video_valid and not valid_keyframes:
        reason = (
            "corrupt_video"
            if video_info["provided"] and video_info["reason"] == "corrupt_video"
            else "media_missing_or_empty"
        )
        return Stage0CheckResult(
            ok=False,
            short_circuit=True,
            decision="inconclusive",
            reason=reason,
            blocking_p0=[],
            advisory_p1=advisory_p1,
            soft_signals=soft_signals,
            video_valid=False,
            valid_keyframes=[],
            duration_ms=duration_ms,
        )

    return Stage0CheckResult(
        ok=True,
        short_circuit=False,
        decision="pass",
        reason="soft_signals_present" if soft_signals else "ok",
        blocking_p0=[],
        advisory_p1=advisory_p1,
        soft_signals=soft_signals,
        video_valid=video_valid,
        valid_keyframes=valid_keyframes,
        duration_ms=duration_ms,
    )


# ---------------------------------------------------------------------------
# Multimodal Runner Capability & Resolution
# ---------------------------------------------------------------------------


def _agy_catalog_models(stack: Any) -> list[Any]:
    cat = None
    cat_fn = getattr(stack, "catalog", None)
    if callable(cat_fn):
        try:
            cat = cat_fn(refresh=False)
        except TypeError:
            try:
                cat = cat_fn()
            except Exception:
                cat = None
        except Exception:
            cat = None
    if cat is None:
        return []
    models_for = getattr(cat, "models_for", None)
    if not callable(models_for):
        return []
    try:
        return list(models_for("agy") or [])
    except Exception:
        return []


def _catalog_lists_model(models: list[Any], model_id: str) -> bool:
    target = (model_id or "").strip().lower()
    if not target:
        return False
    return any(str(getattr(model, "model_id", "") or "").strip().lower() == target for model in models)


def _agy_effort_suffix_words(stack: Any = None) -> set[str]:
    """Effort tokens that must not be repeated as a separate ``--effort`` flag."""
    words = {*model_stack.DEFAULT_EFFORT_PREFERENCE, "none", "minimal", "med"}
    manifest = executor_manifest.get_executor_manifest("agy")
    order = manifest.effort_map.get("supported_order") if manifest is not None else None
    if isinstance(order, (list, tuple)):
        words.update(token.strip().lower() for token in order if isinstance(token, str) and token.strip())
    for model in _agy_catalog_models(stack):
        effort = str(getattr(model, "effort", "") or "").strip().lower()
        if effort:
            words.add(effort)
    return words


def _model_id_has_effort_suffix(model_id: str, words: set[str]) -> bool:
    leaf = (model_id or "").strip()
    if not leaf or not words:
        return False
    leaf = leaf.split("@", 1)[0].rsplit("/", 1)[-1]
    alternates = "|".join(re.escape(word) for word in sorted(words))
    return bool(re.search(rf"-(?:{alternates})\Z", leaf, re.IGNORECASE))


def _cli_for_unmapped_slot(slot: str, stack: Any = None) -> str:
    """Resolve a logical slot such as ``codex-vision`` to its underlying CLI."""
    try:
        canon = model_stack.canonical_slot(slot)
    except Exception:
        canon = slot
    if stack is not None:
        rules_fn = getattr(stack, "rules", None)
        if callable(rules_fn):
            try:
                rules = rules_fn()
                rule = rules.get(canon) or rules.get(slot) if isinstance(rules, Mapping) else None
                cli = str(getattr(rule, "cli", "") or "").strip().lower() if rule is not None else ""
                if cli:
                    return _SLOT_TO_CLI.get(cli, cli)
            except Exception:
                pass
        resolve = getattr(stack, "resolve_slot", None)
        if callable(resolve):
            try:
                resolved = resolve(slot)
                cli = str(getattr(resolved, "cli", "") or "").strip().lower()
                if cli:
                    return _SLOT_TO_CLI.get(cli, cli)
            except Exception:
                pass
    try:
        rules = getattr(model_stack, "DEFAULT_SLOT_RULES", {})
        rule = rules.get(canon) or rules.get(slot)
        cli = str(getattr(rule, "cli", "") or "").strip().lower() if rule is not None else ""
        if cli:
            return _SLOT_TO_CLI.get(cli, cli)
    except Exception:
        pass
    try:
        manifest = executor_manifest.get_executor_manifest(slot, config={})
        cli = str(getattr(manifest, "cli", "") or "").strip().lower() if manifest is not None else ""
        if cli:
            return _SLOT_TO_CLI.get(cli, cli)
    except Exception:
        pass
    return ""


def _normalize_cli_name(cli: str, stack: Any = None) -> str:
    low = (cli or "").strip().lower()
    if low in _SLOT_TO_CLI:
        return _SLOT_TO_CLI[low]
    resolved = _cli_for_unmapped_slot(low, stack)
    return resolved or low


def _classify_capability(cli: str, model_family: str, *, unified_cursor: bool = False) -> str:
    norm_cli = _normalize_cli_name(cli)
    fam = (model_family or "").strip().lower()
    if norm_cli == "agy":
        return "video_native" if fam == "gemini" else "image_only"
    if norm_cli == "grok":
        return "image_only" if fam == "grok" else "unsupported_visual"
    if norm_cli in _IMAGE_ONLY_CLIS:
        return "image_only"
    if norm_cli == "cursor-agent":
        return "unsupported_visual" if unified_cursor else "image_only"
    return "unsupported_visual"


def _get_model_stack(resources: Any, model_stack_obj: Any) -> Any:
    if model_stack_obj is not None:
        return model_stack_obj
    if resources is not None:
        stack_fn = getattr(resources, "_stack", None)
        if callable(stack_fn):
            try:
                return stack_fn()
            except Exception:
                pass
        direct = getattr(resources, "_model_stack", None)
        if direct is not None:
            return direct
    return model_stack.ModelStack()


def _executor_binary(stack: Any, cli: str) -> str:
    executors_fn = getattr(stack, "executors", None)
    if callable(executors_fn):
        try:
            ex = executors_fn()
            if isinstance(ex, Mapping) and cli in ex and isinstance(ex[cli], Mapping):
                b = str(ex[cli].get("bin") or "").strip()
                if b:
                    return b
        except Exception:
            pass
    return cli


def _executor_enabled(stack: Any, cli: str) -> bool:
    executors_fn = getattr(stack, "executors", None)
    if callable(executors_fn):
        try:
            ex = executors_fn()
            if isinstance(ex, Mapping) and cli in ex and isinstance(ex[cli], Mapping):
                return bool(ex[cli].get("enabled", True))
        except Exception:
            pass
    return True


def _is_model_disabled(stack: Any, cli: str, model_id: str) -> bool:
    if not model_id:
        return False
    fn = getattr(stack, "disabled_model_reason", None)
    if callable(fn):
        try:
            return bool(fn(cli, model_id))
        except Exception:
            return False
    return False


def _lighter_agy_gemini_variant(
    models: list[Any],
    stack: Any,
    pinned_attrs: Any,
    *,
    risk_tier: str = "medium",
) -> tuple[str, str] | None:
    """Find a lighter same-subfamily/same-version Gemini variant for a heavy coding pin."""
    risk = (risk_tier or "medium").strip().lower()
    target_efforts = ("medium", "low", "high") if risk in ("high", "critical") else ("low", "medium")
    pin_sub = str(getattr(pinned_attrs, "subfamily", "") or "").strip().lower()
    pin_ver_raw = tuple(getattr(pinned_attrs, "version", ()) or ())
    pin_ver = (
        pin_ver_raw[0] if len(pin_ver_raw) > 0 else 0,
        pin_ver_raw[1] if len(pin_ver_raw) > 1 else 0,
        pin_ver_raw[2] if len(pin_ver_raw) > 2 else 0,
    )
    by_effort: dict[str, tuple[str, str]] = {}
    for m in models:
        mid = str(getattr(m, "model_id", "") or "").strip()
        if not mid:
            continue
        low_mid = mid.lower()
        if any(fnmatch.fnmatchcase(low_mid, pat.lower()) for pat in model_stack.DEFAULT_EXCLUDE_PATTERNS):
            continue
        if _is_model_disabled(stack, "agy", mid):
            continue
        fam = str(getattr(m, "family", "") or "").strip().lower() or model_stack.detect_model_family(mid)
        if fam != "gemini":
            continue
        sub = str(getattr(m, "subfamily", "") or "").strip().lower()
        if pin_sub and sub != pin_sub:
            continue
        ver_raw = tuple(getattr(m, "version", ()) or model_stack.extract_version(mid))
        ver_norm = (
            ver_raw[0] if len(ver_raw) > 0 else 0,
            ver_raw[1] if len(ver_raw) > 1 else 0,
            ver_raw[2] if len(ver_raw) > 2 else 0,
        )
        if pin_ver != (0, 0, 0) and ver_norm != pin_ver:
            continue
        eff = str(getattr(m, "effort", "") or "").strip().lower()
        if eff in target_efforts and eff not in by_effort:
            by_effort[eff] = (mid, eff)
    for eff in target_efforts:
        if eff in by_effort:
            return by_effort[eff]
    return None


def _select_agy_gemini_model(
    stack: Any,
    *,
    risk_tier: str = "medium",
    preferred_effort: str = "",
) -> tuple[str, str]:
    """Select a healthy Gemini-family model and effort for automatic `agy` VLM review."""
    env_src = getattr(stack, "_env", None)
    if not isinstance(env_src, Mapping):
        env_src = os.environ

    # 1. Check HFLOW_AGY_MODEL env (only if Gemini family)
    agy_env = str(env_src.get("HFLOW_AGY_MODEL", "") or "").strip()
    if agy_env and model_stack.detect_model_family(agy_env) == "gemini" and not _is_model_disabled(stack, "agy", agy_env):
        attrs = model_stack.parse_model_attributes("agy", agy_env)
        return agy_env, preferred_effort or attrs.effort

    # 2. Check model_stack.pins["agy"] (only if Gemini family)
    ms_cfg: Mapping[str, Any] = {}
    ms_cfg_fn = getattr(stack, "_ms_config", None)
    if callable(ms_cfg_fn):
        try:
            raw_ms = ms_cfg_fn()
            if isinstance(raw_ms, Mapping):
                ms_cfg = raw_ms
        except Exception:
            pass
    pins = ms_cfg.get("pins")
    models = _agy_catalog_models(stack)
    risk = (risk_tier or "medium").strip().lower()
    if isinstance(pins, Mapping):
        pinned = str(pins.get("agy") or "").strip()
        if pinned and model_stack.detect_model_family(pinned) == "gemini" and not _is_model_disabled(stack, "agy", pinned):
            # A pin that has left the live catalog must fall through. Keeping it
            # locks review onto a model the CLI can no longer start.
            if _catalog_lists_model(models, pinned):
                attrs = model_stack.parse_model_attributes("agy", pinned)
                heavy_efforts = (
                    _HEAVY_VLM_EFFORTS_HIGH_RISK
                    if risk in ("high", "critical")
                    else _HEAVY_VLM_EFFORTS_STANDARD
                )
                if not preferred_effort and (attrs.effort or "").strip().lower() in heavy_efforts:
                    lighter = _lighter_agy_gemini_variant(models, stack, attrs, risk_tier=risk)
                    if lighter is not None:
                        return lighter
                return pinned, preferred_effort or attrs.effort

    # 3. Rank Gemini models from ModelStack catalog
    subfamily_order = (
        ("neon", "carbon", "hydrogen", "pro", "flash")
        if risk in ("high", "critical")
        else ("carbon", "neon", "hydrogen", "flash", "pro")
    )
    base_efforts = ("low", "medium", "high", "xhigh", "max", "ultra")
    effort_order = (
        (preferred_effort.lower(), *[e for e in base_efforts if e != preferred_effort.lower()])
        if preferred_effort
        else base_efforts
    )

    ranked: list[tuple[tuple[Any, ...], Any]] = []
    for m in models:
        mid = str(getattr(m, "model_id", "") or "").strip()
        if not mid:
            continue
        low_mid = mid.lower()
        if any(fnmatch.fnmatchcase(low_mid, pat.lower()) for pat in model_stack.DEFAULT_EXCLUDE_PATTERNS):
            continue
        if _is_model_disabled(stack, "agy", mid):
            continue
        fam = str(getattr(m, "family", "") or "").strip().lower() or model_stack.detect_model_family(mid)
        if fam != "gemini":
            continue
        sub = str(getattr(m, "subfamily", "") or "").strip().lower()
        eff = str(getattr(m, "effort", "") or "").strip().lower()
        ver = tuple(getattr(m, "version", ()) or model_stack.extract_version(mid))
        ver_norm = (
            ver[0] if len(ver) > 0 else 0,
            ver[1] if len(ver) > 1 else 0,
            ver[2] if len(ver) > 2 else 0,
        )
        sub_rank = (len(subfamily_order) - subfamily_order.index(sub)) if sub in subfamily_order else 0
        eff_rank = (len(effort_order) - effort_order.index(eff)) if eff in effort_order else 0
        is_def = 1 if getattr(m, "is_default", False) else 0
        ranked.append(((ver_norm, sub_rank, eff_rank, is_def, mid), m))

    if ranked:
        ranked.sort(key=lambda item: item[0], reverse=True)
        best = ranked[0][1]
        best_id = str(getattr(best, "model_id", "") or "")
        best_eff = preferred_effort or str(getattr(best, "effort", "") or "")
        return best_id, best_eff

    return "", preferred_effort


def _is_runner_healthy(runner_id: str, cli: str, binary: str, resources: Any, stack: Any) -> bool:
    if not _executor_enabled(stack, cli):
        return False
    if resources is not None:
        probe = getattr(resources, "probe_runner_health", None)
        if callable(probe):
            try:
                health = probe(runner_id)
                if health is not None:
                    usable_fn = getattr(health, "is_usable", None)
                    usable = bool(usable_fn()) if callable(usable_fn) else getattr(health, "status", "") in ("healthy", "degraded")
                    if usable:
                        return True
                    # If an explicit cli:model spec failed solely because a fake only knows bare cli:
                    reason = str(getattr(health, "reason", "") or "").lower()
                    if ":" in runner_id and "unknown runner" in reason:
                        h2 = probe(cli)
                        if h2 is not None:
                            u2 = getattr(h2, "is_usable", None)
                            return bool(u2()) if callable(u2) else getattr(h2, "status", "") in ("healthy", "degraded")
                    return False
            except Exception:
                return False
    return shutil.which(binary) is not None


def _build_candidate_dict(
    raw_spec: str,
    *,
    stack: Any,
    risk_tier: str,
    env_model: str = "",
    env_effort: str = "",
    explicit_override: bool = False,
) -> dict[str, Any]:
    raw = (raw_spec or "").strip()
    prefix, has_colon, model_part = raw.partition(":")
    cli = _normalize_cli_name(prefix, stack)
    binary = _executor_binary(stack, cli)
    model_id = model_part.strip() if has_colon else ""
    effort = env_effort.strip().lower()

    if not model_id and explicit_override and env_model:
        model_id = env_model.strip()

    if cli == "agy":
        if not model_id:
            if env_model and not explicit_override:
                model_id = env_model.strip()
            else:
                model_id, effort = _select_agy_gemini_model(
                    stack, risk_tier=risk_tier, preferred_effort=effort
                )
        if model_id:
            attrs = model_stack.parse_model_attributes("agy", model_id)
            family = attrs.family if attrs.family != "unknown" else "gemini"
            if not effort:
                effort = attrs.effort
        else:
            family = "gemini"
    else:
        if model_id:
            attrs = model_stack.parse_model_attributes(cli, model_id)
            family = attrs.family if attrs.family != "unknown" else _CLI_DEFAULT_FAMILIES.get(cli, "unknown")
            if not effort:
                effort = attrs.effort
        else:
            family = _CLI_DEFAULT_FAMILIES.get(cli, "unknown")

    unified_cursor = False
    if cli == "cursor-agent":
        try:
            unified_cursor = bool(v1_driver.cursor_agent_is_unified(binary))
        except Exception:
            unified_cursor = False

    capability = _classify_capability(cli, family, unified_cursor=unified_cursor)
    runner_id = f"{cli}:{model_id}" if model_id else cli
    return {
        "runner_id": runner_id,
        "cli": cli,
        "binary": binary,
        "model_id": model_id,
        "model_family": family,
        "effort": effort,
        "capability": capability,
    }


def _resolve_tier(
    requested_tier: str,
    *,
    capability: str,
    risk_tier: str,
    has_video: bool,
    video_duration_secs: float,
    cli: str = "",
    video_suffix: str = "",
) -> tuple[str, str]:
    """Return ``(effective_tier, downgrade_reason)``."""
    tier, reason = _resolve_tier_uncapped(
        requested_tier,
        capability=capability,
        risk_tier=risk_tier,
        has_video=has_video,
        video_duration_secs=video_duration_secs,
    )
    suffix = (video_suffix or "").strip().lower()
    if suffix and not suffix.startswith("."):
        suffix = f".{suffix}"
    if _normalize_cli_name(cli) == "agy" and suffix == ".webm" and tier in ("video", "hybrid"):
        return "keyframes", "webm_requires_mp4_transcode"
    return tier, reason


def _resolve_tier_uncapped(
    requested_tier: str,
    *,
    capability: str,
    risk_tier: str,
    has_video: bool,
    video_duration_secs: float,
) -> tuple[str, str]:
    req = (requested_tier or "auto").strip().lower()
    if req == "both":
        req = "hybrid"
    if req not in UI_VERIFY_REVIEW_MODES:
        req = "auto"

    if capability == "unsupported_visual":
        return "keyframes", "runner_unsupported_visual"

    if capability == "image_only":
        if req in ("video", "hybrid") or (req == "auto" and has_video):
            return "keyframes", "runner_no_native_video"
        return "keyframes", ""

    # video_native (agy + gemini)
    if not has_video:
        reason = "no_video_available" if req in ("video", "hybrid") else ""
        return "keyframes", reason

    if req in ("keyframes", "video", "hybrid"):
        return req, ""

    # Automatic tier resolution (review_mode == "auto")
    risk = (risk_tier or "medium").strip().lower()
    if risk in ("trivial", "low") or (0.0 < video_duration_secs < 1.5):
        return "keyframes", ""
    if risk in ("high", "critical"):
        return "hybrid", ""
    return "video", ""


def resolve_vlm_reviewer(
    policy: UiVerifyPolicy | None = None,
    *,
    risk_tier: str = "medium",
    has_video: bool = True,
    video_duration_secs: float = 0.0,
    resources: Any = None,
    model_stack_obj: Any = None,
    video_path: str | Path | None = None,
) -> ReviewerSelection:
    """Resolve multimodal reviewer capability, effective tier, and fallback chain."""
    stack = _get_model_stack(resources, model_stack_obj)

    # Reviewer precedence: policy.reviewer > HFLOW_UI_VERIFY_REVIEWER > config ui_verify.reviewer > auto chain
    policy_reviewer = (policy.reviewer or "").strip() if policy is not None else ""
    env_reviewer = os.environ.get(ENV_HFLOW_UI_VERIFY_REVIEWER, "").strip()
    user_cfg_reviewer = ""
    raw_cfg: dict[str, Any] | None = None
    cfg_fn = getattr(stack, "_config", None) if model_stack_obj is not None else None
    if callable(cfg_fn):
        try:
            loaded = cfg_fn()
            if isinstance(loaded, Mapping):
                raw_cfg = dict(loaded)
        except Exception:
            raw_cfg = None
    if raw_cfg is None:
        raw_cfg = load_user_config()
    if not policy_reviewer and not env_reviewer:
        raw_ui = raw_cfg.get("ui_verify")
        if isinstance(raw_ui, Mapping):
            user_cfg_reviewer = str(raw_ui.get("reviewer") or "").strip()
        if not user_cfg_reviewer:
            user_cfg_reviewer = str(ui_verify_config(raw_cfg).get("reviewer") or "").strip()

    explicit_spec = policy_reviewer or env_reviewer or user_cfg_reviewer
    env_model = os.environ.get(ENV_HFLOW_UI_VERIFY_MODEL, "").strip()
    env_effort = os.environ.get(ENV_HFLOW_UI_VERIFY_EFFORT, "").strip()

    if policy is not None:
        requested_tier = (policy.review_mode or "auto").strip().lower()
    else:
        requested_tier = str(ui_verify_config(raw_cfg).get("review_mode") or "auto").strip().lower()
    if requested_tier == "both":
        requested_tier = "hybrid"
    if requested_tier not in UI_VERIFY_REVIEW_MODES:
        requested_tier = "auto"

    # Build auto candidate list
    auto_candidates = [
        _build_candidate_dict(
            cli_name,
            stack=stack,
            risk_tier=risk_tier,
            env_model=env_model if cli_name == "agy" else "",
            env_effort=env_effort if cli_name == "agy" else "",
            explicit_override=False,
        )
        for cli_name in _AUTO_REVIEWER_CHAIN
    ]

    chosen: dict[str, Any] | None = None
    fallback_pool: list[dict[str, Any]] = []

    if explicit_spec:
        chosen = _build_candidate_dict(
            explicit_spec,
            stack=stack,
            risk_tier=risk_tier,
            env_model=env_model,
            env_effort=env_effort,
            explicit_override=True,
        )
        for cand in auto_candidates:
            if cand["cli"] == chosen["cli"] and cand["model_id"] == chosen["model_id"]:
                continue
            if cand["capability"] == "unsupported_visual":
                continue
            if _is_runner_healthy(cand["runner_id"], cand["cli"], cand["binary"], resources, stack):
                fallback_pool.append(cand)
    else:
        healthy_cands: list[dict[str, Any]] = []
        for cand in auto_candidates:
            if cand["capability"] == "unsupported_visual":
                continue
            if _is_runner_healthy(cand["runner_id"], cand["cli"], cand["binary"], resources, stack):
                healthy_cands.append(cand)
        if healthy_cands:
            chosen = healthy_cands[0]
            fallback_pool = healthy_cands[1:]
        else:
            chosen = auto_candidates[0]
            fallback_pool = []

    video_suffix = Path(video_path).suffix if video_path else ""
    effective_tier, downgrade_reason = _resolve_tier(
        requested_tier,
        capability=chosen["capability"],
        risk_tier=risk_tier,
        has_video=has_video,
        video_duration_secs=_safe_nonneg_float(video_duration_secs, 0.0),
        cli=str(chosen.get("cli") or ""),
        video_suffix=video_suffix,
    )

    return ReviewerSelection(
        runner_id=chosen["runner_id"],
        cli=chosen["cli"],
        binary=chosen["binary"],
        model_id=chosen["model_id"],
        model_family=chosen["model_family"],
        effort=chosen["effort"],
        capability=chosen["capability"],
        requested_tier=requested_tier,
        effective_tier=effective_tier,
        downgrade_reason=downgrade_reason,
        fallback_chain=fallback_pool,
    )


# ---------------------------------------------------------------------------
# OS-Isolated Headless Command Builder & Execution
# ---------------------------------------------------------------------------


def _effective_vlm_timeout_secs(selection: ReviewerSelection, policy: UiVerifyPolicy) -> int:
    """Resolve per-attempt VLM timeout, lifting default timeout for high-effort agy models."""
    base = max(1, min(MAX_VLM_TIMEOUT_SECS, int(policy.vlm_timeout_secs)))
    raw_explicit = getattr(policy, "explicit_fields", ())
    explicit = raw_explicit() if callable(raw_explicit) else (raw_explicit or ())
    if "vlm_timeout_secs" in explicit or base != DEFAULT_VLM_TIMEOUT_SECS:
        return base
    if _normalize_cli_name(selection.cli) == "agy":
        effort = (selection.effort or "").strip().lower()
        model_id = (selection.model_id or "").strip()
        if effort in ("high", "xhigh", "max") or _AGY_HIGH_EFFORT_RE.search(model_id):
            return max(base, min(MAX_VLM_TIMEOUT_SECS, AGY_HIGH_EFFORT_VLM_TIMEOUT_SECS))
    return base


def build_vlm_review_cmd(
    selection: ReviewerSelection,
    *,
    staged_media_dir: Path,
    schema_file: Path,
    prompt: str,
    timeout_secs: int = DEFAULT_VLM_TIMEOUT_SECS,
    keyframe_paths: list[Path] | tuple[Path, ...] = (),
    stack: Any = None,
) -> list[str]:
    """Build OS-isolated headless reviewer argv for `agy` or fallback vision CLIs."""
    cli = (selection.cli or "").strip().lower()
    if cli not in _CLI_DEFAULT_FAMILIES:
        cli = _normalize_cli_name(cli, stack)
    binary = (selection.binary or cli or "agy").strip()
    eff_timeout = max(1, min(MAX_VLM_TIMEOUT_SECS, int(timeout_secs)))

    if cli == "agy":
        cmd = [
            binary,
            "--sandbox",
            "--disable-slash-commands",
            "--add-dir",
            str(staged_media_dir),
            "--output-format",
            "json",
            "--json-schema",
            str(schema_file),
            "--print-timeout",
            f"{eff_timeout}s",
        ]
        if selection.model_id:
            cmd.extend(["--model", selection.model_id])
        # Model ids such as gemini-4-carbon-low already encode effort. Passing
        # --effort again makes current agy builds exit with a flag conflict.
        if selection.effort and not _model_id_has_effort_suffix(selection.model_id, _agy_effort_suffix_words(stack)):
            cmd.extend(["--effort", selection.effort])
        cmd.append(f"--print={prompt}")
        return cmd

    if cli == "claude":
        cmd = [
            binary,
            "--print",
            "--permission-mode",
            "plan",
            "--tools",
            "Read",
            "--strict-mcp-config",
            "--no-session-persistence",
            "--disable-slash-commands",
            "--add-dir",
            str(staged_media_dir),
            "--output-format",
            "json",
            "--json-schema",
            str(schema_file),
        ]
        if selection.model_id:
            cmd.extend(["--model", selection.model_id])
        cmd.extend(["--", prompt])
        return cmd

    if cli == "codex":
        cmd = [
            binary,
            "--ask-for-approval",
            "never",
            "exec",
            "--sandbox",
            "read-only",
            "--ephemeral",
            "--skip-git-repo-check",
            "--json",
            "--output-schema",
            str(schema_file),
        ]
        if selection.model_id:
            cmd.extend(["--model", selection.model_id])
        if keyframe_paths:
            cmd.append("-i")
            cmd.extend(str(p) for p in keyframe_paths)
        cmd.extend(["--", prompt])
        return cmd

    if cli == "omp":
        cmd = [
            binary,
            "--print",
            "--mode=json",
            "--no-session",
            "--no-tools",
            "--no-skills",
            "--no-rules",
            "--no-context-files",
        ]
        if selection.model_id:
            cmd.extend(["--model", selection.model_id])
        for kf in keyframe_paths:
            cmd.append(f"@{kf}")
        cmd.append(prompt)
        return cmd

    if cli == "cursor-agent" and selection.capability != "unsupported_visual":
        cmd = [
            binary,
            "--print",
            "--output-format",
            "json",
            "--mode",
            "ask",
            "--trust",
            "--add-dir",
            str(staged_media_dir),
        ]
        if selection.model_id:
            cmd.extend(["--model", selection.model_id])
        cmd.extend(["--", prompt])
        return cmd

    if cli == "grok":
        # grok >= 1.0.92 rejects --add-dir at runtime. Stage media via --cwd only.
        cmd = [binary]
        model_id = (selection.model_id or "").strip()
        if model_id and not model_stack.is_disallowed_grok_model(model_id):
            cmd.extend(["--model", model_id])
        cmd.extend([
            "--cwd",
            str(staged_media_dir),
            "--permission-mode",
            "plan",
            "--no-memory",
            "--no-plan",
            "--no-subagents",
            "--disable-web-search",
            "--disallowed-tools",
            "Bash,Write,Edit,MultiEdit",
            "--output-format",
            "json",
            "--json-schema",
            str(schema_file),
            "-p",
            prompt,
        ])
        return cmd

    raise ValueError(f"Unsupported VLM reviewer CLI: {selection.cli!r}")


def _clean_vlm_env() -> dict[str, str]:
    env = os.environ.copy()
    env[ENV_HFLOW_WORKER] = "0"
    for key in (
        ENV_HFLOW_RUN_ID,
        ENV_HFLOW_TASK_ID,
        ENV_HFLOW_ATTEMPT_ID,
        ENV_HFLOW_ACTOR,
        ENV_HFLOW_ROLE,
    ):
        env.pop(key, None)
    return env


def _terminate_process_group(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.terminate()
        except OSError:
            pass
    try:
        proc.wait(timeout=2.0)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except OSError:
                pass
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            pass


def _dedupe_consecutive_keyframes(valid_keyframes: list[str]) -> list[str]:
    """Drop consecutive byte-identical keyframes so static frames do not bloat VLM input."""
    if len(valid_keyframes) <= 1:
        return list(valid_keyframes)
    deduped: list[str] = []
    prev_digest: bytes | None = None
    for item in valid_keyframes:
        digest: bytes | None = None
        try:
            raw = _read_regular_nofollow(Path(item))
            if raw is not None:
                digest = hashlib.sha256(raw).digest()
        except OSError:
            digest = None
        if digest is not None and digest == prev_digest:
            continue
        deduped.append(item)
        prev_digest = digest
    return deduped or [valid_keyframes[0]]


def _select_keyframes_for_tier(valid_keyframes: list[str], effective_tier: str) -> list[str]:
    if not valid_keyframes:
        return []
    unique_frames = _dedupe_consecutive_keyframes(valid_keyframes)
    limit = MAX_HYBRID_KEYFRAMES if effective_tier == "hybrid" else MAX_KEYFRAMES
    if len(unique_frames) <= limit:
        return list(unique_frames)
    if limit == 1:
        return [unique_frames[0]]
    # Evenly sample including first and last anchor frames
    chosen: list[str] = []
    last_idx = len(unique_frames) - 1
    for i in range(limit):
        idx = int(round(i * last_idx / float(limit - 1)))
        item = unique_frames[idx]
        if item not in chosen:
            chosen.append(item)
    return chosen


def _downscale_staged_png(
    path: Path,
    *,
    width: int,
    height: int,
    size_bytes: int,
    max_dim: int = MAX_STAGED_KEYFRAME_DIM,
) -> tuple[int, int, int]:
    """Downscale oversized staged PNG copies in-place via macOS `sips` without touching originals."""
    if max(width, height) <= max_dim:
        return size_bytes, width, height
    sips_bin = shutil.which("sips")
    if not sips_bin:
        return size_bytes, width, height
    try:
        proc = subprocess.run(
            [sips_bin, "-Z", str(max_dim), str(path)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            check=False,
        )
        if proc.returncode == 0 and path.is_file():
            new_w, new_h = _read_png_dimensions(path)
            if new_w > 0 and new_h > 0:
                return path.stat().st_size, new_w, new_h
    except (OSError, subprocess.SubprocessError):
        pass
    return size_bytes, width, height


def _safe_basename(raw_name: str, fallback: str) -> str:
    clean = re.sub(r"[^A-Za-z0-9._-]+", "_", Path(raw_name).name).strip("._")
    return clean or fallback


def _copy_file_nofollow(src: Path, dst: Path) -> int:
    """Copy a regular non-symlink source file to dst without following symlinks."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(src), flags)
    written = 0
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(f"Refusing non-regular media file: {src.name}")
        with dst.open("wb") as out_fh:
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                out_fh.write(chunk)
                written += len(chunk)
    finally:
        os.close(fd)
    return written


def _lock_dir_readonly(directory: Path) -> None:
    for entry in directory.iterdir():
        if entry.is_file() and not entry.is_symlink():
            os.chmod(entry, 0o444)
    os.chmod(directory, 0o555)


def _unlock_and_remove_dir(directory: Path | None) -> None:
    if directory is None or not directory.exists():
        return
    try:
        os.chmod(directory, 0o700)
    except OSError:
        pass
    try:
        for entry in directory.rglob("*"):
            try:
                if entry.is_dir() and not entry.is_symlink():
                    os.chmod(entry, 0o700)
                elif not entry.is_symlink():
                    os.chmod(entry, 0o600)
            except OSError:
                pass
    except OSError:
        pass
    shutil.rmtree(directory, ignore_errors=True)


def _build_vlm_prompt(
    *,
    selection: ReviewerSelection,
    staged_media_dir: Path,
    video_name: str,
    keyframe_names: list[str],
    telemetry_obj: dict[str, Any],
    soft_signals: list[str],
    task_context: str,
    acceptance_criteria: list[str] | tuple[str, ...] = (),
) -> str:
    visual_files: list[str] = []
    if video_name:
        visual_files.append(video_name)
    visual_files.extend(keyframe_names)
    norm_cli = _normalize_cli_name(selection.cli)

    has_agent_debug = _has_agent_debug_payload(telemetry_obj)
    agent_report_label = _agent_report_label(telemetry_obj)
    lines: list[str] = [
        "You are an automated visual QA reviewer inspecting captured UI artifacts.",
        "Do NOT modify any files or run shell commands.",
    ]
    if has_agent_debug:
        lines.append(
            f"Cite visible keyframes first. You MAY also use the provided {agent_report_label} structured report "
            "and correlated server/application logs as debugging evidence."
        )
    else:
        lines.append(
            "ONLY cite what is directly visible on screen. Do not infer hidden state, network calls, or off-screen content."
        )
    if task_context.strip():
        lines.extend(["", "Task Context:", _redact_text(task_context, max_chars=2000)])

    criteria = [item.strip() for item in acceptance_criteria if isinstance(item, str) and item.strip()]
    if criteria:
        lines.extend(["", "Functional & Feature Acceptance Criteria:"])
        for index, criterion in enumerate(criteria, 1):
            lines.append(f"{index}. {_criterion_prompt_label(criterion)}")

    lines.extend(["", f"Staged read-only media directory: {staged_media_dir}"])
    lines.append("Visual artifacts to inspect:")
    for name in visual_files:
        lines.append(f"- {staged_media_dir / name} (basename: {name})")
    lines.append(f"- {staged_media_dir / 'telemetry.json'} (basename: telemetry.json)")

    if norm_cli == "grok":
        lines.extend([
            "",
            "Grok read-tool keyframe paths (inspect each file with the read tool; do not use Bash):",
        ])
        grok_names = list(keyframe_names) or ([video_name] if video_name else [])
        if grok_names:
            for name in grok_names:
                lines.append(str(staged_media_dir / name))
        else:
            lines.append(str(staged_media_dir))

    if soft_signals:
        lines.extend(["", "Telemetry soft signals to pay attention to:"])
        for sig in soft_signals[:12]:
            lines.append(f"- {sig}")

    tel_json = json.dumps(telemetry_obj, ensure_ascii=False, separators=(",", ":"))
    if len(tel_json) > MAX_TELEMETRY_PROMPT_CHARS:
        tel_json = tel_json[:MAX_TELEMETRY_PROMPT_CHARS] + "...(truncated)"
    if tel_json and tel_json != "{}":
        lines.extend(["", "Redacted telemetry summary:", tel_json])

    lines.extend(_format_skydive_vlm_section(telemetry_obj))

    lines.extend([
        "",
        "Instructions:",
        "1. Inspect EVERY listed visual file (via read_file in parallel if multiple, or attached images) and telemetry.json.",
        "2. List every inspected artifact basename in `inspected_artifacts`.",
        "3. Classify findings strictly:",
        "   - `blocking_p0`: User cannot complete the core flow or sees a broken product (blank_screen, crash_or_error_overlay, broken_layout_overlap, clipped_or_unusable_control, broken_media_or_icon, interaction_no_response, flicker_or_render_glitch, infinite_loading_or_stall, requirement_not_met, state_mismatch).",
        "   - `advisory_p1`: Functional UI with non-blocking polish suggestions (alignment_or_spacing_polish, text_contrast_or_readability, copy_or_localization, other).",
        "4. Only include P0 findings with concrete visual evidence and calibrated `confidence` (0.0 to 1.0).",
        "5. List at least 3 concrete text pieces that are directly visible (UI labels, URLs, or button text) in `visual_evidence`.",
        "6. For each Functional & Feature Acceptance Criterion, emit a `criteria_results` item with status pass, fail, or unverified, plus evidence and timestamp_sec.",
        "7. For any failed criterion, emit a blocking P0 with category `requirement_not_met` or `state_mismatch`, including timestamp_sec and the visible evidence. Do not drop or demote a failed criterion.",
    ])
    if norm_cli in ("omp", "cursor-agent", "grok"):
        lines.append(
            "8. Required JSON keys: decision (pass|fail|inconclusive), summary, inspected_artifacts, "
            "blocking_p0 (array of {timestamp_sec, category, summary, evidence, suggested_fix, confidence}), "
            "advisory_p1 (same finding shape). Optional keys: criteria_results, visual_evidence."
        )
    lines.append(
        "Return ONLY the raw JSON object matching the schema with zero prose, preamble, or markdown fences."
    )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Strict JSON Extraction & Runner Envelope Parsing
# ---------------------------------------------------------------------------


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"Duplicate JSON key: {key}")
        out[key] = value
    return out


def _reject_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")


def _finite_float(value: str) -> float:
    num = float(value)
    if not math.isfinite(num):
        raise ValueError(f"Non-finite JSON float: {value}")
    return num


def _loads_strict_object(text: str) -> dict[str, Any] | None:
    try:
        parsed = json.loads(
            text,
            object_pairs_hook=_unique_keys,
            parse_constant=_reject_constant,
            parse_float=_finite_float,
        )
    except (ValueError, RecursionError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _extract_strict_json_object(text: str) -> dict[str, Any] | None:
    """Parse a strict single JSON object or single ```json fenced object."""
    raw = (text or "").strip()
    if not raw:
        return None
    if raw.startswith("{"):
        return _loads_strict_object(raw)
    blocks = _JSON_FENCE_RE.findall(raw)
    if len(blocks) == 1:
        return _loads_strict_object(blocks[0].strip())
    return None


def _looks_like_verdict_dict(obj: Any) -> bool:
    if not isinstance(obj, dict):
        return False
    return (
        isinstance(obj.get("decision"), str)
        and obj.get("decision", "").strip().lower() in ("pass", "fail", "inconclusive")
        and isinstance(obj.get("summary"), str)
        and isinstance(obj.get("inspected_artifacts"), list)
        and isinstance(obj.get("blocking_p0"), list)
        and isinstance(obj.get("advisory_p1"), list)
    )


def _classify_runtime_error(text: str, *, timed_out: bool = False, finished_reason: str = "") -> str:
    low_reason = (finished_reason or "").strip().lower()
    if timed_out or low_reason == "print_timeout":
        return "print_timeout"
    low = (text or "").lower()
    if "print_timeout" in low or "deadline_exceeded" in low or re.search(r"\btimed?\s*out\b", low):
        return "print_timeout"
    if re.search(r"video/(?:mp4|webm)|not\s+supported\s+by\s+the\s+current\s+model", low):
        return "unsupported_media"
    if re.search(r"\b429\b|rate[\s_-]+limit|quota\s+exceeded|too\s+many\s+requests|resource_exhausted", low):
        return "rate_limit"
    if re.search(r"no\s+api\s+key\s+found|invalid\s+api\s+key", low):
        return "missing_key"
    if re.search(
        r"authentication\s+(?:required|failed)|session\s+(?:has\s+)?expired|"
        r"choose\s+a\s+sign[- ]in\s+method|\b401\b|\b403\b|\bunauthenticated\b|\bsign_in_unrenewed\b",
        low,
    ):
        return "auth"
    if re.search(r"\b(?:unknown|unrecognized|invalid)\s+(?:option|flag|argument)s?\b", low):
        return "cli_compat"
    if re.search(r"connection\s+failed|econnreset|network\s+error", low):
        return "network"
    return "runtime_error"


def _parse_agy_error_stderr(stderr_text: str) -> dict[str, Any] | None:
    for line in (stderr_text or "").splitlines():
        m = _AGY_ERROR_RE.search(line)
        if m:
            obj = _loads_strict_object(m.group(1))
            if obj is not None:
                return obj
    return None


def _absorb_token_usage(usage_meta: dict[str, Any], usage: Any) -> None:
    if not isinstance(usage, dict):
        return
    in_tok = _int_or_zero(usage.get("input_tokens"))
    cr_tok = _int_or_zero(usage.get("cache_read_tokens", usage.get("cache_read_input_tokens")))
    cw_tok = _int_or_zero(usage.get("cache_write_tokens", usage.get("cache_creation_input_tokens")))
    out_tok = _int_or_zero(usage.get("output_tokens"))
    th_tok = _int_or_zero(usage.get("thinking_tokens", usage.get("reasoning_output_tokens")))
    tot_tok = _int_or_zero(usage.get("total_tokens")) or (in_tok + out_tok + th_tok)
    usage_meta.update({
        "has_usage": True,
        "input_tokens": in_tok,
        "cache_read_tokens": cr_tok,
        "cache_write_tokens": cw_tok,
        "output_tokens": out_tok,
        "thinking_tokens": th_tok,
        "total_tokens": tot_tok,
    })


def _verdict_from_grok_payload(payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """Accept a grok verdict object or one wrapped in result/response/text."""
    if _looks_like_verdict_dict(payload):
        return dict(payload)
    for key in ("result", "response", "text", "structured_output"):
        value = payload.get(key)
        if isinstance(value, dict) and _looks_like_verdict_dict(value):
            return dict(value)
        if isinstance(value, str) and value.strip():
            extracted = _extract_strict_json_object(value)
            if _looks_like_verdict_dict(extracted):
                return extracted
    return None


def _int_or_zero(value: Any) -> int:
    if isinstance(value, bool) or value is None:
        return 0
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


def _parse_runner_output(
    *,
    cli: str,
    stdout_text: str,
    stderr_text: str,
    returncode: int,
    timed_out: bool,
) -> tuple[dict[str, Any] | None, dict[str, Any], str, str]:
    """Parse CLI envelope into ``(raw_verdict, usage_meta, error_kind, error_message)``."""
    norm_cli = _normalize_cli_name(cli)
    combined = (stdout_text + ("\n" + stderr_text if stderr_text else "")).strip()
    usage_meta: dict[str, Any] = {
        "has_usage": False,
        "input_tokens": 0,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
        "output_tokens": 0,
        "thinking_tokens": 0,
        "total_tokens": 0,
        "num_turns": 0,
        "duration_ms": None,
        "conversation_id": "",
        "actual_cost_usd": None,
    }

    if timed_out:
        return None, usage_meta, "print_timeout", f"{norm_cli} process timed out"

    agy_err = _parse_agy_error_stderr(stderr_text) if norm_cli == "agy" else None

    if norm_cli in ("agy", "claude"):
        envelope = _loads_strict_object((stdout_text or "").strip())
        if envelope is not None:
            usage = envelope.get("usage")
            if isinstance(usage, dict):
                in_tok = _int_or_zero(usage.get("input_tokens"))
                cr_tok = _int_or_zero(
                    usage.get("cache_read_tokens", usage.get("cache_read_input_tokens"))
                )
                cw_tok = _int_or_zero(
                    usage.get("cache_write_tokens", usage.get("cache_creation_input_tokens"))
                )
                out_tok = _int_or_zero(usage.get("output_tokens"))
                th_tok = _int_or_zero(usage.get("thinking_tokens"))
                tot_tok = _int_or_zero(usage.get("total_tokens")) or (in_tok + out_tok + th_tok)
                usage_meta.update({
                    "has_usage": True,
                    "input_tokens": in_tok,
                    "cache_read_tokens": cr_tok,
                    "cache_write_tokens": cw_tok,
                    "output_tokens": out_tok,
                    "thinking_tokens": th_tok,
                    "total_tokens": tot_tok,
                })
            if envelope.get("num_turns") is not None:
                usage_meta["num_turns"] = _int_or_zero(envelope.get("num_turns"))
            if isinstance(envelope.get("duration_seconds"), (int, float)) and not isinstance(
                envelope.get("duration_seconds"), bool
            ):
                usage_meta["duration_ms"] = int(round(float(envelope["duration_seconds"]) * 1000))
            elif isinstance(envelope.get("duration_ms"), (int, float)) and not isinstance(
                envelope.get("duration_ms"), bool
            ):
                usage_meta["duration_ms"] = int(round(float(envelope["duration_ms"])))
            usage_meta["conversation_id"] = str(
                envelope.get("conversation_id") or envelope.get("session_id") or ""
            ).strip()
            raw_cost = envelope.get("total_cost_usd")
            if isinstance(raw_cost, (int, float)) and not isinstance(raw_cost, bool) and math.isfinite(float(raw_cost)):
                usage_meta["actual_cost_usd"] = float(raw_cost)

            env_status = str(envelope.get("status") or "").strip().upper()
            finished_reason = str(envelope.get("finished_reason") or "").strip()
            is_error = (
                returncode != 0
                or env_status == "ERROR"
                or finished_reason == "print_timeout"
                or envelope.get("is_error") is True
                or bool(envelope.get("api_error_status"))
                or agy_err is not None
            )
            if is_error:
                err_parts: list[str] = []
                if finished_reason:
                    err_parts.append(f"finished_reason={finished_reason}")
                if agy_err:
                    err_parts.append(
                        str(agy_err.get("reason") or agy_err.get("short_error") or agy_err.get("status") or "AGY_ERROR")
                    )
                for key in ("error", "message", "result", "response"):
                    val = envelope.get(key)
                    if isinstance(val, str) and val.strip():
                        err_parts.append(val.strip())
                        break
                if stderr_text.strip():
                    err_parts.append(stderr_text.strip())
                err_detail = " | ".join(err_parts) or f"{norm_cli} exited {returncode}"
                err_kind = _classify_runtime_error(err_detail, finished_reason=finished_reason)
                return None, usage_meta, err_kind, err_detail

            # Prefer structured_output over narrative response/result
            structured = envelope.get("structured_output")
            if isinstance(structured, dict):
                if _looks_like_verdict_dict(structured):
                    return structured, usage_meta, "", ""
            # Fallback: strict single-object / single-fence extraction from response/result
            for field_name in ("response", "result"):
                text_val = envelope.get(field_name)
                if isinstance(text_val, str) and text_val.strip():
                    extracted = _extract_strict_json_object(text_val)
                    if _looks_like_verdict_dict(extracted):
                        return extracted, usage_meta, "", ""
                    # Check if response itself reported unsupported media error
                    if _classify_runtime_error(text_val) == "unsupported_media":
                        return None, usage_meta, "unsupported_media", text_val[:400]
            # Direct verdict object without envelope wrapper
            if _looks_like_verdict_dict(envelope):
                return envelope, usage_meta, "", ""
            return None, usage_meta, "parse_error", f"{norm_cli} returned JSON without valid verdict schema"

        if returncode != 0 or agy_err is not None:
            detail = combined or f"{norm_cli} exited {returncode}"
            return None, usage_meta, _classify_runtime_error(detail), detail

        extracted = _extract_strict_json_object(stdout_text)
        if _looks_like_verdict_dict(extracted):
            return extracted, usage_meta, "", ""
        return None, usage_meta, "parse_error", f"{norm_cli} returned unparseable output"

    if norm_cli == "codex":
        agent_messages: list[str] = []
        event_errors: list[str] = []
        turns = 0
        for line in (stdout_text or "").splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            ev = _loads_strict_object(stripped)
            if ev is None:
                continue
            ev_type = str(ev.get("type") or "").strip()
            if ev_type == "item.completed":
                item = ev.get("item")
                if isinstance(item, dict) and item.get("type") == "agent_message":
                    if isinstance(item.get("text"), str) and item["text"].strip():
                        agent_messages.append(item["text"])
                    elif isinstance(item.get("content"), list):
                        parts = [
                            str(blk.get("text"))
                            for blk in item["content"]
                            if isinstance(blk, dict) and isinstance(blk.get("text"), str)
                        ]
                        if parts:
                            agent_messages.append("\n".join(parts))
            elif ev_type == "turn.completed":
                turns += 1
                usage = ev.get("usage")
                if isinstance(usage, dict):
                    in_tok = _int_or_zero(usage.get("input_tokens"))
                    cr_tok = _int_or_zero(
                        usage.get("cached_input_tokens", usage.get("cache_read_tokens"))
                    )
                    out_tok = _int_or_zero(usage.get("output_tokens"))
                    th_tok = _int_or_zero(
                        usage.get("reasoning_output_tokens", usage.get("thinking_tokens"))
                    )
                    tot_tok = _int_or_zero(usage.get("total_tokens")) or (in_tok + out_tok + th_tok)
                    usage_meta.update({
                        "has_usage": True,
                        "input_tokens": usage_meta["input_tokens"] + in_tok,
                        "cache_read_tokens": usage_meta["cache_read_tokens"] + cr_tok,
                        "output_tokens": usage_meta["output_tokens"] + out_tok,
                        "thinking_tokens": usage_meta["thinking_tokens"] + th_tok,
                        "total_tokens": usage_meta["total_tokens"] + tot_tok,
                    })
            elif ev_type in ("error", "turn.failed"):
                err_val = ev.get("error") or ev.get("message") or stripped
                event_errors.append(str(err_val))
            elif ev_type == "thread.started" and isinstance(ev.get("thread_id"), str):
                usage_meta["conversation_id"] = ev["thread_id"]
        if turns > 0:
            usage_meta["num_turns"] = turns
        if returncode != 0 or (event_errors and not agent_messages):
            detail = " | ".join(event_errors) or combined or f"codex exited {returncode}"
            return None, usage_meta, _classify_runtime_error(detail), detail
        if agent_messages:
            extracted = _extract_strict_json_object(agent_messages[-1])
            if _looks_like_verdict_dict(extracted):
                return extracted, usage_meta, "", ""
        extracted = _extract_strict_json_object(stdout_text)
        if _looks_like_verdict_dict(extracted):
            return extracted, usage_meta, "", ""
        return None, usage_meta, "parse_error", "codex returned unparseable verdict JSON"

    if norm_cli == "grok":
        envelope = _loads_strict_object((stdout_text or "").strip())
        if envelope is not None:
            _absorb_token_usage(usage_meta, envelope.get("usage"))
            if returncode != 0 or envelope.get("is_error") is True:
                err_parts: list[str] = []
                for key in ("error", "message", "result", "response", "text"):
                    val = envelope.get(key)
                    if isinstance(val, str) and val.strip():
                        err_parts.append(val.strip())
                        break
                if stderr_text.strip():
                    err_parts.append(stderr_text.strip())
                err_detail = " | ".join(err_parts) or f"grok exited {returncode}"
                return None, usage_meta, _classify_runtime_error(err_detail), err_detail
            extracted = _verdict_from_grok_payload(envelope)
            if extracted is not None:
                return extracted, usage_meta, "", ""
            return None, usage_meta, "parse_error", "grok returned JSON without valid verdict schema"
        if returncode != 0:
            detail = combined or f"grok exited {returncode}"
            return None, usage_meta, _classify_runtime_error(detail), detail
        extracted = _extract_strict_json_object(stdout_text)
        if _looks_like_verdict_dict(extracted):
            return extracted, usage_meta, "", ""
        return None, usage_meta, "parse_error", "grok returned unparseable output"

    # omp / legacy cursor-agent
    if returncode != 0:
        detail = combined or f"{norm_cli} exited {returncode}"
        return None, usage_meta, _classify_runtime_error(detail), detail

    # Try single JSON envelope first
    single = _loads_strict_object((stdout_text or "").strip())
    if single is not None:
        if isinstance(single.get("usage"), dict):
            u = single["usage"]
            in_tok = _int_or_zero(u.get("input_tokens"))
            out_tok = _int_or_zero(u.get("output_tokens"))
            usage_meta.update({
                "has_usage": True,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "total_tokens": _int_or_zero(u.get("total_tokens")) or (in_tok + out_tok),
            })
        if _looks_like_verdict_dict(single):
            return single, usage_meta, "", ""
        for key in ("structured_output", "result", "response", "text", "content"):
            val = single.get(key)
            if isinstance(val, dict) and _looks_like_verdict_dict(val):
                return val, usage_meta, "", ""
            if isinstance(val, str):
                ext = _extract_strict_json_object(val)
                if _looks_like_verdict_dict(ext):
                    return ext, usage_meta, "", ""

    # Try JSONL event stream (omp --mode=json)
    last_text = ""
    for line in (stdout_text or "").splitlines():
        ev = _loads_strict_object(line.strip())
        if ev is None:
            continue
        if isinstance(ev.get("usage"), dict):
            u = ev["usage"]
            in_tok = _int_or_zero(u.get("input_tokens"))
            out_tok = _int_or_zero(u.get("output_tokens"))
            usage_meta.update({
                "has_usage": True,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "total_tokens": _int_or_zero(u.get("total_tokens")) or (in_tok + out_tok),
            })
        for key in ("text", "result", "response", "content"):
            val = ev.get(key)
            if isinstance(val, str) and val.strip():
                last_text = val
        msg = ev.get("message")
        if isinstance(msg, dict) and isinstance(msg.get("content"), str) and msg["content"].strip():
            last_text = msg["content"]
    if last_text:
        ext = _extract_strict_json_object(last_text)
        if _looks_like_verdict_dict(ext):
            return ext, usage_meta, "", ""

    ext = _extract_strict_json_object(stdout_text)
    if _looks_like_verdict_dict(ext):
        return ext, usage_meta, "", ""
    return None, usage_meta, "parse_error", f"{norm_cli} returned unparseable output"


# ---------------------------------------------------------------------------
# Deterministic Anti-Flake Gate Policy
# ---------------------------------------------------------------------------


def _normalize_finding(raw: Mapping[str, Any], *, from_stage0: bool = False) -> dict[str, Any]:
    category = str(raw.get("category") or "other").strip().lower()
    if category not in ALL_FINDING_CATEGORIES:
        category = "other"
    finding: dict[str, Any] = {
        "timestamp_sec": _safe_nonneg_float(raw.get("timestamp_sec"), 0.0),
        "category": category,
        "summary": _redact_text(str(raw.get("summary") or ""), max_chars=240),
        "evidence": _redact_text(str(raw.get("evidence") or ""), max_chars=400),
        "suggested_fix": _redact_text(str(raw.get("suggested_fix") or ""), max_chars=300),
        "confidence": _safe_confidence(raw.get("confidence"), 0.0),
    }
    if from_stage0 or raw.get("source") == "stage0":
        finding["source"] = "stage0"
    if raw.get("demoted_from"):
        finding["demoted_from"] = str(raw["demoted_from"])
    if raw.get("demote_reason"):
        finding["demote_reason"] = str(raw["demote_reason"])
    return finding


def _normalize_inspected_artifacts(raw_items: Any) -> list[str]:
    if not isinstance(raw_items, (list, tuple)):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        if not isinstance(item, str):
            continue
        cleaned = item.strip()
        if not cleaned:
            continue
        # Reduce filesystem paths to clean basenames to avoid leaking local paths.
        if "/" in cleaned or "\\" in cleaned:
            base = Path(cleaned.replace("\\", "/")).name
        else:
            base = cleaned
        base = _redact_text(base, max_chars=180)
        if base and base not in seen:
            seen.add(base)
            out.append(base)
    return out


def _normalize_criteria_results(raw_items: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_items, (list, tuple)):
        return []
    out: list[dict[str, Any]] = []
    for item in raw_items:
        if not isinstance(item, Mapping):
            continue
        criterion = _redact_text(str(item.get("criterion") or ""), max_chars=0).strip()
        status = str(item.get("status") or "").strip().lower()
        if status not in _CRITERION_STATUSES:
            status = "unverified"
        evidence = _redact_text(str(item.get("evidence") or ""), max_chars=400)
        if not criterion and not evidence.strip():
            continue
        out.append({
            "criterion": criterion,
            "status": status,
            "evidence": evidence,
            "timestamp_sec": _safe_nonneg_float(item.get("timestamp_sec"), 0.0),
        })
    return out


def _normalize_visual_evidence(raw_items: Any) -> list[str]:
    if not isinstance(raw_items, (list, tuple)):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        if not isinstance(item, str):
            continue
        text = _redact_text(item, max_chars=240).strip()
        if text and text not in seen:
            seen.add(text)
            out.append(text)
    return out


def _criterion_already_represented(
    criterion: str,
    evidence: str,
    blocking_p0: list[dict[str, Any]],
) -> bool:
    needle = criterion.strip().casefold()
    ev_needle = evidence.strip().casefold()
    for finding in blocking_p0:
        category = str(finding.get("category") or "")
        if category not in ("requirement_not_met", "state_mismatch"):
            continue
        blob = " ".join(
            str(finding.get(key) or "")
            for key in ("summary", "evidence", "criterion")
        ).casefold()
        if needle and needle in blob:
            return True
        if ev_needle and ev_needle in blob:
            return True
    return False


def _criterion_prompt_label(text: str) -> str:
    """Label actually shown to the reviewer: redacted, truncated, whitespace collapsed."""
    return " ".join(_redact_text(text, max_chars=400).split())


def _criterion_key(text: str) -> str:
    return _criterion_prompt_label(text).casefold()


def _criterion_identity(text: str) -> str:
    """Stable criterion id: redacted and whitespace-collapsed, but not truncated.

    The 400-character prompt label is only an echo alias. Using it as the id lets
    one row satisfy two different criteria that share a prefix, and lets a pass
    and a fail of the same label stay split when their spacing differs.
    """
    return " ".join(_redact_text(text, max_chars=0).split()).casefold()


def _dedupe_criteria(configured: list[str] | tuple[str, ...] | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for item in configured or []:
        if not isinstance(item, str):
            continue
        text = item.strip()
        key = _criterion_identity(text)
        if key and key not in seen:
            seen.add(key)
            out.append(text)
    return out


def _configured_acceptance_criteria(policy: UiVerifyPolicy | None) -> list[str]:
    raw = getattr(policy, "acceptance_criteria", None) if policy is not None else None
    if not isinstance(raw, (list, tuple)):
        return []
    return _dedupe_criteria(raw)


def _label_already_represented(label: str, blocking_p0: list[dict[str, Any]]) -> bool:
    """Match a configured criterion as a whole label, not as a shared evidence sentence."""
    needle = label.strip().casefold()
    if not needle:
        return False
    marker = f": {needle}"
    for finding in blocking_p0:
        category = str(finding.get("category") or "")
        if category not in ("requirement_not_met", "state_mismatch"):
            continue
        summary = " ".join(str(finding.get("summary") or "").split()).casefold()
        criterion = str(finding.get("criterion") or "").strip().casefold()
        if criterion == needle or summary == needle or summary.endswith(marker):
            return True
    return False


def _append_requirement_p0(
    qualified_p0: list[dict[str, Any]],
    *,
    label: str,
    evidence: str,
    summary: str,
    timestamp_sec: Any,
    exact_label: bool = False,
) -> None:
    represented = (
        _label_already_represented(label, qualified_p0)
        if exact_label
        else _criterion_already_represented(label, evidence, qualified_p0)
    )
    if represented:
        return
    qualified_p0.append(_normalize_finding({
        "timestamp_sec": timestamp_sec,
        "category": "requirement_not_met",
        "summary": summary,
        "evidence": evidence,
        "suggested_fix": "Satisfy the configured acceptance criterion with visible UI behavior.",
        "confidence": 1.0,
    }))


def _ensure_failed_criteria_p0(
    qualified_p0: list[dict[str, Any]],
    criteria_results: list[dict[str, Any]],
) -> None:
    """Promote failed acceptance criteria into blocking P0s when the model dropped them."""
    for item in criteria_results:
        if str(item.get("status") or "") != "fail":
            continue
        evidence = str(item.get("evidence") or "").strip()
        if not evidence:
            continue
        label = str(item.get("criterion") or "").strip() or "unspecified acceptance criterion"
        _append_requirement_p0(
            qualified_p0,
            label=label,
            evidence=evidence,
            summary=f"Acceptance criterion not met: {label}",
            timestamp_sec=item.get("timestamp_sec"),
        )


_CRITERION_STATUS_RANK = {"pass": 0, "unverified": 1, "fail": 2}


def _configured_criterion_gaps(
    criteria_results: list[dict[str, Any]],
    configured: list[str],
) -> list[dict[str, Any]]:
    """Gaps for criteria the user actually configured.

    Omitted and unverified rows do not pass. A failed row the user did not
    request is ignored so the model cannot invent extra blocking goals.
    A shortened prompt echo matches only when the row's own full identity
    literally equals that unique prompt label (not a different >400-char string
    sharing a 400-char prefix). When multiple rows match the same configured
    criterion (including full-label vs shortened-label contradictions), the
    worst status wins (fail > unverified > pass without evidence > pass).
    """
    rows = [item for item in criteria_results if isinstance(item, dict)]
    row_ids = [_criterion_identity(str(row.get("criterion") or "")) for row in rows]
    full_ids = [_criterion_identity(label) for label in configured]
    full_id_set = set(full_ids)
    prompt_of = [_criterion_key(label) for label in configured]
    prompt_counts: dict[str, int] = {}
    for key in prompt_of:
        prompt_counts[key] = prompt_counts.get(key, 0) + 1

    def _row_severity(row: dict[str, Any]) -> tuple[int, int]:
        st = str(row.get("status") or "").strip().lower()
        ev = str(row.get("evidence") or "").strip()
        if st == "fail":
            return (3, 1 if ev else 0)
        if st == "unverified":
            return (2, 1 if ev else 0)
        if st == "pass":
            return (0, 1) if ev else (1, 0)
        return (2, 0)

    assigned: list[dict[str, Any] | None] = [None] * len(configured)
    claimed_pass_rows: set[int] = set()
    for index, label in enumerate(configured):
        full_id = full_ids[index]
        prompt_id = prompt_of[index]
        allow_prompt_alias = (
            bool(prompt_id)
            and prompt_counts.get(prompt_id, 0) == 1
            and (prompt_id == full_id or prompt_id not in full_id_set)
        )
        matched: list[tuple[int, dict[str, Any]]] = []
        for row_idx, (row, rid) in enumerate(zip(rows, row_ids)):
            if not rid:
                continue
            if rid == full_id or (allow_prompt_alias and rid == prompt_id):
                matched.append((row_idx, row))
        if matched:
            non_pass = [
                (row_idx, row) for row_idx, row in matched
                if _row_severity(row)[0] >= 1
            ]
            if non_pass:
                best_idx, best = non_pass[0]
                best_sev = _row_severity(best)
                for cand_idx, cand in non_pass[1:]:
                    cand_sev = _row_severity(cand)
                    if cand_sev >= best_sev:
                        best_idx, best, best_sev = cand_idx, cand, cand_sev
                assigned[index] = best
            else:
                for row_idx, row in matched:
                    if row_idx not in claimed_pass_rows:
                        claimed_pass_rows.add(row_idx)
                        assigned[index] = row
                        break
    gaps: list[dict[str, Any]] = []
    for label, row in zip(configured, assigned):
        status = str(row.get("status") or "").strip().lower() if row else ""
        evidence = str(row.get("evidence") or "").strip() if row else ""
        timestamp = row.get("timestamp_sec") if row else 0
        if status == "pass" and evidence:
            continue
        if status == "fail":
            gaps.append({
                "criterion": label,
                "evidence": evidence or f"The reviewer marked configured acceptance criterion as failed: {label}.",
                "summary": f"Acceptance criterion not met: {label}",
                "timestamp_sec": timestamp,
            })
        elif status in ("unverified", "pass"):
            gaps.append({
                "criterion": label,
                "evidence": evidence or f"The reviewer left configured acceptance criterion unverified: {label}.",
                "summary": f"Acceptance criterion unverified: {label}",
                "timestamp_sec": timestamp,
            })
        else:
            gaps.append({
                "criterion": label,
                "evidence": f"The reviewer did not report configured acceptance criterion: {label}.",
                "summary": f"Acceptance criterion was not checked: {label}",
                "timestamp_sec": 0,
            })
    return gaps


def configured_criteria_satisfied(
    criteria_results: list[dict[str, Any]] | None,
    configured: list[str] | tuple[str, ...] | None,
) -> bool:
    """True when every configured criterion has a pass row with evidence."""
    labels = _dedupe_criteria(configured)
    if not labels:
        return True
    return not _configured_criterion_gaps(list(criteria_results or []), labels)


def _finding_dedupe_key(finding: Mapping[str, Any]) -> tuple[str, int, str]:
    category = str(finding.get("category") or "").strip().lower()
    bucket = int(_safe_nonneg_float(finding.get("timestamp_sec"), 0.0) // 2) * 2
    summary = re.sub(r"\s+", " ", str(finding.get("summary") or "").strip().lower())
    return category, bucket, summary


def _dedupe_findings(items: list[Any]) -> list[dict[str, Any]]:
    best: dict[tuple[str, int, str], dict[str, Any]] = {}
    order: list[tuple[str, int, str]] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        key = _finding_dedupe_key(item)
        candidate = dict(item)
        previous = best.get(key)
        if previous is None:
            best[key] = candidate
            order.append(key)
            continue
        if _safe_confidence(candidate.get("confidence"), 0.0) > _safe_confidence(previous.get("confidence"), 0.0):
            best[key] = candidate
    return [best[key] for key in order]


def _merge_criteria_results(primary: Any, secondary: Any) -> list[dict[str, Any]]:
    """Merge criterion rows. A fail outranks pass and unverified for the same criterion."""
    rank = {"pass": 0, "unverified": 1, "fail": 2}
    merged: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for source in (primary, secondary):
        if not isinstance(source, (list, tuple)):
            continue
        for item in source:
            if not isinstance(item, Mapping):
                continue
            criterion = str(item.get("criterion") or "").strip()
            key = _criterion_identity(criterion)
            if not key:
                continue
            status = str(item.get("status") or "").strip().lower()
            if status not in rank:
                status = "unverified"
            candidate = dict(item)
            candidate["criterion"] = criterion
            candidate["status"] = status
            previous = merged.get(key)
            if previous is None:
                merged[key] = candidate
                order.append(key)
                continue
            prev_rank = rank.get(str(previous.get("status") or ""), 0)
            new_rank = rank[status]
            if new_rank > prev_rank:
                merged[key] = candidate
            elif new_rank == prev_rank == 2 and not str(previous.get("evidence") or "").strip():
                if str(candidate.get("evidence") or "").strip():
                    merged[key] = candidate
    return [merged[key] for key in order]


def _merge_string_lists(*groups: Any) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for group in groups:
        if not isinstance(group, (list, tuple)):
            continue
        for item in group:
            if not isinstance(item, str):
                continue
            text = item.strip()
            if text and text not in seen:
                seen.add(text)
                out.append(text)
    return out


def _merge_dual_verdicts(primary: dict[str, Any], secondary: dict[str, Any]) -> dict[str, Any]:
    merged = dict(primary)
    merged["blocking_p0"] = _dedupe_findings(
        list(primary.get("blocking_p0") or []) + list(secondary.get("blocking_p0") or [])
    )
    merged["advisory_p1"] = _dedupe_findings(
        list(primary.get("advisory_p1") or []) + list(secondary.get("advisory_p1") or [])
    )
    merged["criteria_results"] = _merge_criteria_results(
        primary.get("criteria_results"), secondary.get("criteria_results")
    )
    merged["visual_evidence"] = _merge_string_lists(
        primary.get("visual_evidence"), secondary.get("visual_evidence")
    )
    inspected = _merge_string_lists(
        primary.get("inspected_artifacts"), secondary.get("inspected_artifacts")
    )
    if inspected:
        merged["inspected_artifacts"] = inspected
    if str(secondary.get("decision") or "").strip().lower() == "fail" and str(merged.get("decision") or "").strip().lower() == "pass":
        merged["decision"] = "fail"
        extra = str(secondary.get("summary") or "").strip()
        if extra:
            merged["summary"] = f"{merged.get('summary') or ''} Secondary review: {extra}".strip()
    return merged


def _format_defects(qualified_p0: list[dict[str, Any]]) -> list[str]:
    return [
        f"[{f['category']}@{_safe_nonneg_float(f.get('timestamp_sec'), 0.0):.1f}s] "
        f"{f.get('summary', '')} — {f.get('evidence', '')}".strip()
        for f in qualified_p0
    ]


def evaluate_gate_policy(
    raw_verdict: dict[str, Any] | None,
    *,
    policy: UiVerifyPolicy | None = None,
    stage0: Stage0CheckResult | None = None,
    expected_artifacts: list[str] | tuple[str, ...] = (),
) -> dict[str, Any]:
    """Deterministically apply P0/P1 anti-flake gate policy and compute canonical fingerprint."""
    min_conf = policy.min_p0_confidence if policy is not None else DEFAULT_MIN_P0_CONFIDENCE

    # Stage 0 short-circuit path (0 VLM tokens)
    if stage0 is not None and stage0.short_circuit:
        if stage0.decision == "fail":
            qualified_p0 = [_normalize_finding(f, from_stage0=True) for f in stage0.blocking_p0]
            advisory_p1 = [_normalize_finding(f, from_stage0=True) for f in stage0.advisory_p1]
            fp = compute_ui_error_fingerprint(qualified_p0)
            inspected = _normalize_inspected_artifacts(
                [Path(k).name for k in stage0.valid_keyframes] + ["telemetry.json"]
            )
            first_summary = qualified_p0[0]["summary"] if qualified_p0 else "Stage 0 check failed"
            summary = _redact_text(
                f"Stage 0 deterministic failure ({len(qualified_p0)} P0): {first_summary}",
                max_chars=600,
            )
            return {
                "decision": "fail",
                "summary": summary,
                "inspected_artifacts": inspected,
                "blocking_p0": qualified_p0,
                "advisory_p1": advisory_p1,
                "defects": _format_defects(qualified_p0),
                "gate_policy": {
                    "raw_model_decision": "",
                    "effective_decision": "fail",
                    "policy_adjusted": False,
                    "min_p0_confidence": min_conf,
                    "qualified_p0_count": len(qualified_p0),
                    "demoted_p0_count": 0,
                    "advisory_p1_count": len(advisory_p1),
                    "stage0_short_circuited": True,
                    "error_fingerprint": fp,
                },
                "error_fingerprint": fp,
                "criteria_results": [],
                "visual_evidence": [],
            }

        reason = stage0.reason or "media_missing_or_empty"
        return {
            "decision": "inconclusive",
            "summary": f"Stage 0 pre-check inconclusive: {reason}",
            "inspected_artifacts": [],
            "blocking_p0": [],
            "advisory_p1": [_normalize_finding(f, from_stage0=True) for f in stage0.advisory_p1],
            "defects": [],
            "gate_policy": {
                "raw_model_decision": "",
                "effective_decision": "inconclusive",
                "policy_adjusted": False,
                "min_p0_confidence": min_conf,
                "qualified_p0_count": 0,
                "demoted_p0_count": 0,
                "advisory_p1_count": len(stage0.advisory_p1),
                "stage0_short_circuited": True,
                "error_fingerprint": "",
            },
            "error_fingerprint": "",
            "criteria_results": [],
            "visual_evidence": [],
        }

    # Collect deterministic Stage 0 findings when fail_fast_on_telemetry was disabled
    qualified_p0: list[dict[str, Any]] = []
    advisory_p1: list[dict[str, Any]] = []
    has_stage0_p0 = False
    if stage0 is not None:
        for f in stage0.blocking_p0:
            qualified_p0.append(_normalize_finding(f, from_stage0=True))
            has_stage0_p0 = True
        for f in stage0.advisory_p1:
            advisory_p1.append(_normalize_finding(f, from_stage0=True))

    # Missing or unparseable VLM verdict
    if not isinstance(raw_verdict, Mapping):
        if has_stage0_p0:
            fp = compute_ui_error_fingerprint(qualified_p0)
            return {
                "decision": "fail",
                "summary": f"Stage 0 deterministic failure ({len(qualified_p0)} P0); VLM verdict unavailable.",
                "inspected_artifacts": [],
                "blocking_p0": qualified_p0,
                "advisory_p1": advisory_p1,
                "defects": _format_defects(qualified_p0),
                "gate_policy": {
                    "raw_model_decision": "",
                    "effective_decision": "fail",
                    "policy_adjusted": False,
                    "min_p0_confidence": min_conf,
                    "qualified_p0_count": len(qualified_p0),
                    "demoted_p0_count": 0,
                    "advisory_p1_count": len(advisory_p1),
                    "stage0_short_circuited": False,
                    "error_fingerprint": fp,
                },
                "error_fingerprint": fp,
                "criteria_results": [],
                "visual_evidence": [],
            }
        return {
            "decision": "inconclusive",
            "summary": "VLM visual review did not return a valid structured verdict.",
            "inspected_artifacts": [],
            "blocking_p0": [],
            "advisory_p1": advisory_p1,
            "defects": [],
            "gate_policy": {
                "raw_model_decision": "",
                "effective_decision": "inconclusive",
                "policy_adjusted": False,
                "min_p0_confidence": min_conf,
                "qualified_p0_count": 0,
                "demoted_p0_count": 0,
                "advisory_p1_count": len(advisory_p1),
                "stage0_short_circuited": False,
                "error_fingerprint": "",
            },
            "error_fingerprint": "",
            "criteria_results": [],
            "visual_evidence": [],
        }

    raw_decision = str(raw_verdict.get("decision") or "").strip().lower()
    if raw_decision not in ("pass", "fail", "inconclusive"):
        raw_decision = "inconclusive"

    summary = _redact_text(str(raw_verdict.get("summary") or ""), max_chars=600)
    inspected_artifacts = _normalize_inspected_artifacts(raw_verdict.get("inspected_artifacts"))
    demoted_p0_count = 0

    for item in raw_verdict.get("blocking_p0") or []:
        if not isinstance(item, Mapping):
            continue
        norm = _normalize_finding(item)
        if norm.get("source") == "stage0":
            qualified_p0.append(norm)
            continue
        cat_ok = norm["category"] in P0_ELIGIBLE_CATEGORIES
        conf_ok = norm["confidence"] >= min_conf
        ev_ok = bool(norm["evidence"].strip())
        if cat_ok and conf_ok and ev_ok:
            qualified_p0.append(norm)
        else:
            if not cat_ok:
                reason = "non_blocking_category"
            elif not conf_ok:
                reason = "low_confidence"
            else:
                reason = "missing_evidence"
            demoted = dict(norm)
            demoted["demoted_from"] = "p0"
            demoted["demote_reason"] = reason
            advisory_p1.append(demoted)
            demoted_p0_count += 1

    for item in raw_verdict.get("advisory_p1") or []:
        if not isinstance(item, Mapping):
            continue
        advisory_p1.append(_normalize_finding(item))

    criteria_results = _normalize_criteria_results(raw_verdict.get("criteria_results"))
    visual_evidence = _normalize_visual_evidence(raw_verdict.get("visual_evidence"))
    configured_criteria = _configured_acceptance_criteria(policy)
    if configured_criteria:
        criterion_gaps = _configured_criterion_gaps(criteria_results, configured_criteria)
        for gap in criterion_gaps:
            _append_requirement_p0(
                qualified_p0,
                label=str(gap["criterion"]),
                evidence=str(gap["evidence"]),
                summary=str(gap["summary"]),
                timestamp_sec=gap.get("timestamp_sec"),
                exact_label=True,
            )
    else:
        criterion_gaps = []
        _ensure_failed_criteria_p0(qualified_p0, criteria_results)

    # Guard against blind hallucinated passes: verify expected visual artifact inspection
    inspected_names = {Path(a).name for a in inspected_artifacts}
    expected_names = {Path(str(a)).name for a in expected_artifacts if str(a).strip()}
    if expected_names:
        missing_inspection = not bool(inspected_names & expected_names)
    else:
        missing_inspection = len(inspected_names) == 0

    if configured_criteria:
        forced_criteria_fail = bool(criterion_gaps)
    else:
        forced_criteria_fail = any(
            str(item.get("status") or "") == "fail" and str(item.get("evidence") or "").strip()
            for item in criteria_results
        )
    if has_stage0_p0 or forced_criteria_fail:
        effective_decision = "fail"
    elif raw_decision == "inconclusive" or missing_inspection:
        effective_decision = "inconclusive"
    elif len(qualified_p0) > 0:
        effective_decision = "fail"
    else:
        effective_decision = "pass"

    policy_adjusted = effective_decision != raw_decision
    fp = compute_ui_error_fingerprint(qualified_p0)

    gate_policy: dict[str, Any] = {
        "raw_model_decision": raw_decision,
        "effective_decision": effective_decision,
        "policy_adjusted": policy_adjusted,
        "min_p0_confidence": min_conf,
        "qualified_p0_count": len(qualified_p0),
        "demoted_p0_count": demoted_p0_count,
        "advisory_p1_count": len(advisory_p1),
        "stage0_short_circuited": False,
        "error_fingerprint": fp,
    }
    if missing_inspection and effective_decision == "inconclusive":
        gate_policy["inconclusive_reason"] = "no_expected_artifacts_inspected"
        if not summary:
            summary = "VLM verdict rejected as inconclusive: no expected visual artifact was inspected."

    return {
        "decision": effective_decision,
        "summary": summary or f"UI visual review: {effective_decision}",
        "inspected_artifacts": inspected_artifacts,
        "blocking_p0": qualified_p0,
        "advisory_p1": advisory_p1,
        "defects": _format_defects(qualified_p0),
        "gate_policy": gate_policy,
        "error_fingerprint": fp,
        "criteria_results": criteria_results,
        "visual_evidence": visual_evidence,
    }


# ---------------------------------------------------------------------------
# End-to-End Multimodal Visual Review Execution
# ---------------------------------------------------------------------------


def _record_runtime_failure_safe(resources: Any, runner_id: str, error_text: str) -> None:
    if resources is None:
        return
    fn = getattr(resources, "record_runtime_failure", None)
    if callable(fn):
        try:
            fn(runner_id, _redact_text(error_text, max_chars=500))
        except Exception:
            pass


def _read_png_dimensions(path: Path) -> tuple[int, int]:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError:
        return 0, 0
    try:
        head = os.read(fd, 32)
    except OSError:
        return 0, 0
    finally:
        os.close(fd)
    if len(head) >= 24 and head.startswith(PNG_SIGNATURE) and head[12:16] == b"IHDR":
        w, h = struct.unpack(">II", head[16:24])
        return int(w), int(h)
    return 0, 0


def _build_media_inputs_meta(
    *,
    video_name: str,
    video_codec: str,
    video_duration_secs: float,
    video_bytes: int,
    keyframe_count: int,
    keyframe_total_bytes: int,
    telemetry_bytes: int,
) -> dict[str, Any]:
    return {
        "video_file": video_name,
        "video_codec": video_codec,
        "video_duration_secs": round(float(video_duration_secs), 3),
        "video_bytes": int(video_bytes),
        "keyframe_count": int(keyframe_count),
        "keyframe_total_bytes": int(keyframe_total_bytes),
        "telemetry_bytes": int(telemetry_bytes),
    }


def _execute_vlm_attempt(
    *,
    active_selection: ReviewerSelection,
    stage0: Stage0CheckResult,
    video_path: str | Path | None,
    redacted_tel: dict[str, Any],
    task_context: str,
    acceptance_criteria: list[str],
    timeout_secs: int,
    stack: Any = None,
) -> dict[str, Any]:
    """Stage read-only media, invoke one reviewer, and parse its verdict."""
    outcome: dict[str, Any] = {
        "verdict": None,
        "usage": {},
        "err_kind": "",
        "err_msg": "",
        "raw_tail": "",
        "expected_artifacts": [],
        "staged_video_name": "",
        "staged_video_bytes": 0,
        "staged_kf_count": 0,
        "staged_kf_bytes": 0,
        "staged_max_kf_dim": 1280,
        "prompt_chars": 2000,
        "stage_media_ms": 0,
        "vlm_duration_ms": 0,
        "telemetry_bytes": 0,
    }
    cwd_dir: Path | None = None
    staged_dir: Path | None = None
    schema_dir: Path | None = None
    try:
        stage_started = time.monotonic()
        cwd_dir = Path(tempfile.mkdtemp(prefix="hflow-vlm-cwd-"))
        os.chmod(cwd_dir, 0o700)
        staged_dir = Path(tempfile.mkdtemp(prefix="hflow-vlm-media-"))
        os.chmod(staged_dir, 0o700)
        schema_dir = Path(tempfile.mkdtemp(prefix="hflow-vlm-schema-"))
        os.chmod(schema_dir, 0o700)

        schema_file = schema_dir / "verdict-schema.json"
        schema_file.write_text(
            json.dumps(VLM_VERDICT_JSON_SCHEMA, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        os.chmod(schema_file, 0o600)

        expected_artifacts: list[str] = []
        staged_keyframes: list[Path] = []
        staged_video_name = ""
        staged_video_bytes = 0
        staged_kf_bytes = 0
        staged_max_kf_dim = 0
        used_names: set[str] = {"telemetry.json"}

        if (
            active_selection.effective_tier in ("video", "hybrid")
            and stage0.video_valid
            and video_path is not None
        ):
            vp = Path(video_path)
            vname = _safe_basename(vp.name, f"recording{vp.suffix or '.mp4'}")
            if vname in used_names:
                vname = f"video_{vname}"
            used_names.add(vname)
            staged_video_bytes = _copy_file_nofollow(vp, staged_dir / vname)
            staged_video_name = vname
            expected_artifacts.append(vname)

        if active_selection.effective_tier in ("keyframes", "hybrid") and stage0.valid_keyframes:
            chosen_kfs = _select_keyframes_for_tier(
                stage0.valid_keyframes, active_selection.effective_tier
            )
            for idx, kf_str in enumerate(chosen_kfs, 1):
                kp = Path(kf_str)
                base = _safe_basename(kp.name, f"kf_{idx:02d}.png")
                if not base.lower().endswith(".png"):
                    base = f"{base}.png"
                if base in used_names:
                    base = f"{idx:02d}_{base}"
                used_names.add(base)
                dst = staged_dir / base
                copied_bytes = _copy_file_nofollow(kp, dst)
                width, height = _read_png_dimensions(dst)
                final_bytes, width, height = _downscale_staged_png(
                    dst, width=width, height=height, size_bytes=copied_bytes,
                )
                staged_kf_bytes += final_bytes
                staged_max_kf_dim = max(staged_max_kf_dim, width, height)
                staged_keyframes.append(dst)
                expected_artifacts.append(base)

        if staged_max_kf_dim <= 0:
            staged_max_kf_dim = 1280

        tel_payload = dict(redacted_tel)
        if stage0.soft_signals:
            tel_payload["soft_signals"] = list(stage0.soft_signals)
        tel_file = staged_dir / "telemetry.json"
        tel_text = json.dumps(tel_payload, ensure_ascii=False, indent=2) + "\n"
        tel_file.write_text(tel_text, encoding="utf-8")

        _lock_dir_readonly(staged_dir)
        prompt = _build_vlm_prompt(
            selection=active_selection,
            staged_media_dir=staged_dir,
            video_name=staged_video_name,
            keyframe_names=[path.name for path in staged_keyframes],
            telemetry_obj=tel_payload,
            soft_signals=stage0.soft_signals,
            task_context=task_context,
            acceptance_criteria=acceptance_criteria,
        )
        cmd = build_vlm_review_cmd(
            active_selection,
            staged_media_dir=staged_dir,
            schema_file=schema_file,
            prompt=prompt,
            timeout_secs=timeout_secs,
            keyframe_paths=staged_keyframes,
            stack=stack,
        )

        vlm_started = time.monotonic()
        stage_media_ms = int((vlm_started - stage_started) * 1000)
        timed_out = False
        stdout_text = ""
        stderr_text = ""
        returncode = -1
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=str(cwd_dir),
                env=_clean_vlm_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                errors="replace",
                start_new_session=True,
            )
            try:
                stdout_text, stderr_text = proc.communicate(timeout=timeout_secs + 15)
                returncode = int(proc.returncode if proc.returncode is not None else -1)
            except subprocess.TimeoutExpired:
                timed_out = True
                _terminate_process_group(proc)
                try:
                    out_rem, err_rem = proc.communicate(timeout=5)
                    stdout_text = out_rem or ""
                    stderr_text = err_rem or ""
                except Exception:
                    stdout_text, stderr_text = "", ""
        except OSError as exc:
            stderr_text = str(exc)
            returncode = -1
        vlm_duration_ms = int((time.monotonic() - vlm_started) * 1000)

        combined_tail = (stdout_text + ("\n" + stderr_text if stderr_text else "")).strip()
        parsed_verdict, usage_meta, err_kind, err_msg = _parse_runner_output(
            cli=active_selection.cli,
            stdout_text=stdout_text,
            stderr_text=stderr_text,
            returncode=returncode,
            timed_out=timed_out,
        )
        if usage_meta.get("duration_ms") is not None:
            vlm_duration_ms = int(usage_meta["duration_ms"])
        outcome.update({
            "usage": usage_meta,
            "raw_tail": _redact_text(combined_tail[-4000:], max_chars=4000),
            "expected_artifacts": expected_artifacts,
            "staged_video_name": staged_video_name,
            "staged_video_bytes": staged_video_bytes,
            "staged_kf_count": len(staged_keyframes),
            "staged_kf_bytes": staged_kf_bytes,
            "staged_max_kf_dim": staged_max_kf_dim,
            "prompt_chars": len(prompt),
            "stage_media_ms": stage_media_ms,
            "vlm_duration_ms": vlm_duration_ms,
            "telemetry_bytes": len(tel_text.encode("utf-8")),
        })
        if not err_kind and parsed_verdict is not None:
            outcome["verdict"] = parsed_verdict
        else:
            outcome["err_kind"] = err_kind or "runtime_error"
            outcome["err_msg"] = _redact_text(
                err_msg or f"{active_selection.cli} failed", max_chars=400
            )
    finally:
        _unlock_and_remove_dir(staged_dir)
        _unlock_and_remove_dir(cwd_dir)
        _unlock_and_remove_dir(schema_dir)
    return outcome


def _select_heterogeneous_image_reviewer(
    primary: ReviewerSelection,
    resources: Any,
    stack: Any,
    *,
    avoid: ReviewerSelection | None = None,
) -> ReviewerSelection | None:
    """Pick a healthy image-only reviewer from a different model family.

    ``primary`` supplies the fallback chain. ``avoid`` is the reviewer that
    already returned the first valid verdict, including after failover, so the
    second pass does not call that same reviewer again.
    """
    answered = avoid or primary
    answered_family = (answered.model_family or "").strip().lower()
    answered_cli = (answered.cli or "").strip()
    answered_model = (answered.model_id or "").strip()
    for cand in primary.fallback_chain:
        if not isinstance(cand, Mapping):
            continue
        if str(cand.get("capability") or "") != "image_only":
            continue
        family = str(cand.get("model_family") or "").strip().lower()
        cli = str(cand.get("cli") or "").strip()
        model_id = str(cand.get("model_id") or "").strip()
        if not cli:
            continue
        if cli == answered_cli and (not answered_model or model_id == answered_model):
            continue
        if not family or family == answered_family:
            continue
        if cli == primary.cli and model_id == primary.model_id:
            continue
        runner_id = str(cand.get("runner_id") or (f"{cli}:{model_id}" if model_id else cli))
        binary = str(cand.get("binary") or cli)
        if not _is_runner_healthy(runner_id, cli, binary, resources, stack):
            continue
        return ReviewerSelection(
            runner_id=runner_id,
            cli=cli,
            binary=binary,
            model_id=model_id,
            model_family=family,
            effort=str(cand.get("effort") or ""),
            capability="image_only",
            requested_tier=primary.requested_tier,
            effective_tier="keyframes",
            downgrade_reason="dual_review",
            fallback_chain=[],
        )
    return None


def _compact_secondary_review(selection: ReviewerSelection, outcome: Mapping[str, Any]) -> dict[str, Any]:
    verdict = outcome.get("verdict") if isinstance(outcome.get("verdict"), Mapping) else {}
    blocking = verdict.get("blocking_p0") if isinstance(verdict, Mapping) else []
    advisory = verdict.get("advisory_p1") if isinstance(verdict, Mapping) else []
    criteria = verdict.get("criteria_results") if isinstance(verdict, Mapping) else []
    fail_count = 0
    if isinstance(criteria, list):
        fail_count = sum(
            1
            for item in criteria
            if isinstance(item, Mapping) and str(item.get("status") or "").strip().lower() == "fail"
        )
    decision = ""
    if isinstance(verdict, Mapping):
        decision = str(verdict.get("decision") or "").strip().lower()
    if not decision and outcome.get("err_kind"):
        decision = "error"
    return {
        "runner_id": _redact_model_id(selection.runner_id),
        "cli": selection.cli,
        "model_id": _redact_model_id(selection.model_id),
        "model_family": selection.model_family,
        "effective_tier": "keyframes",
        "decision": decision,
        "p0_count": len(blocking) if isinstance(blocking, list) else 0,
        "p1_count": len(advisory) if isinstance(advisory, list) else 0,
        "criteria_fail_count": fail_count,
        "error_kind": str(outcome.get("err_kind") or ""),
    }


def _apply_koto_confirm_block_floor(
    result: VlmReviewResult,
    redacted_tel: Mapping[str, Any] | None,
) -> VlmReviewResult:
    """Enforce a hard fail-closed P0 floor on all VLM review exit paths when Koto blocked a confirmation."""
    if not isinstance(redacted_tel, Mapping):
        return result
    if _telemetry_driver(redacted_tel) != "koto" or redacted_tel.get("koto_confirm_blocked") is not True:
        return result
    final_p0 = list(result.blocking_p0 or [])
    if not any(
        isinstance(item, Mapping) and str(item.get("category") or "") == "koto_confirm_blocked"
        for item in final_p0
    ):
        report_obj = _coerce_structured_debug_payload(_lookup_agent_report(redacted_tel))
        evidence_src = (
            str(report_obj.get("summary") or report_obj.get("notes") or "")
            if isinstance(report_obj, Mapping)
            else ""
        )
        final_p0.append({
            "severity": "P0",
            "timestamp_sec": 0,
            "category": "koto_confirm_blocked",
            "summary": "Koto fail-closed policy blocked a confirmation prompt",
            "evidence": _redact_debug_text(
                evidence_src or "Koto encountered pendingConfirm and stopped fail-closed.",
                max_chars=400,
            ),
            "suggested_fix": "Avoid triggering interactive confirmation dialogs during automated verification.",
            "confidence": 1.0,
            "source": "agent_report",
        })
    result.blocking_p0 = final_p0
    result.decision = "fail"
    result.error_fingerprint = compute_ui_error_fingerprint(final_p0)
    if (
        not result.summary
        or result.summary.lower().startswith("pass")
        or result.summary.lower().startswith("inconclusive")
        or "no valid" in result.summary.lower()
    ):
        result.summary = "Koto fail-closed policy blocked a confirmation prompt"
    return result


def run_vlm_review(
    *,
    video_path: str | Path | None = None,
    keyframe_paths: list[str | Path] | tuple[str | Path, ...] = (),
    telemetry: dict[str, Any] | None = None,
    policy: UiVerifyPolicy | None = None,
    task_context: str = "",
    risk_tier: str = "medium",
    video_duration_secs: float = 0.0,
    resources: Any = None,
    model_stack_obj: Any = None,
) -> VlmReviewResult:
    """Execute Stage 0 zero-token pre-check, OS-isolated VLM review, and anti-flake gate policy."""
    total_started = time.monotonic()
    eff_policy = policy if policy is not None else UiVerifyPolicy()
    redacted_tel = _redact_telemetry(telemetry)
    tel_bytes = len(json.dumps(redacted_tel, ensure_ascii=False).encode("utf-8"))

    # Stage 0: Zero-token deterministic pre-check
    stage0 = run_stage0_precheck(
        video_path=video_path,
        keyframe_paths=keyframe_paths,
        telemetry=telemetry,
        policy=eff_policy,
    )
    video_info = _probe_video_file(video_path) if stage0.video_valid else {
        "valid": False,
        "size_bytes": 0,
        "codec": "",
        "duration_secs": 0.0,
    }
    eff_duration = (
        _safe_nonneg_float(video_duration_secs, 0.0)
        if _safe_nonneg_float(video_duration_secs, 0.0) > 0.0
        else _safe_nonneg_float(video_info.get("duration_secs"), 0.0)
    )
    video_basename = Path(video_path).name if (video_path and stage0.video_valid) else ""
    kf_total_bytes = sum(
        Path(k).stat().st_size for k in stage0.valid_keyframes if _is_safe_regular_file(Path(k))
    )

    if stage0.short_circuit or (not stage0.video_valid and not stage0.valid_keyframes):
        evaluated = evaluate_gate_policy(None, policy=eff_policy, stage0=stage0)
        total_ms = int((time.monotonic() - total_started) * 1000)
        review_meta: dict[str, Any] = {
            "runner_id": "",
            "cli": "",
            "model_id": "",
            "model_family": "",
            "effort": "",
            "capability": "",
            "requested_tier": eff_policy.review_mode,
            "effective_tier": "stage0",
            "downgrade_reason": "",
            "fallback_attempts": [],
            "conversation_id": "",
            "media_inputs": _build_media_inputs_meta(
                video_name=video_basename,
                video_codec=str(video_info.get("codec") or ""),
                video_duration_secs=eff_duration,
                video_bytes=int(video_info.get("size_bytes") or 0),
                keyframe_count=len(stage0.valid_keyframes),
                keyframe_total_bytes=kf_total_bytes,
                telemetry_bytes=tel_bytes,
            ),
            "tokens": {
                "source": "zero_short_circuit",
                "input_tokens": 0,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "output_tokens": 0,
                "thinking_tokens": 0,
                "total_tokens": 0,
                "estimated_media_tokens": 0,
                "harness_overhead_tokens": 0,
            },
            "timing": {
                "stage0_ms": stage0.duration_ms,
                "stage_media_ms": 0,
                "vlm_duration_ms": 0,
                "total_ms": total_ms,
                "num_turns": 0,
            },
            "cost_usd": {
                "source": "zero_short_circuit",
                "actual_usd": 0.0,
                "estimated_usd": 0.0,
            },
        }
        return _apply_koto_confirm_block_floor(
            VlmReviewResult(
                decision=evaluated["decision"],
                summary=evaluated["summary"],
                inspected_artifacts=evaluated["inspected_artifacts"],
                blocking_p0=evaluated["blocking_p0"],
                advisory_p1=evaluated["advisory_p1"],
                gate_policy=evaluated["gate_policy"],
                review_meta=review_meta,
                error_fingerprint=evaluated["error_fingerprint"],
                raw_output_tail="",
            ),
            redacted_tel,
        )

    # Stage 1: Resolve multimodal reviewer & effective tier
    selection = resolve_vlm_reviewer(
        eff_policy,
        risk_tier=risk_tier,
        has_video=stage0.video_valid,
        video_duration_secs=eff_duration,
        resources=resources,
        model_stack_obj=model_stack_obj,
        video_path=video_path if stage0.video_valid else None,
    )

    # Enforce hard 20 MB video cap before staging
    if selection.effective_tier in ("video", "hybrid") and int(video_info.get("size_bytes") or 0) > MAX_VIDEO_BYTES:
        if stage0.valid_keyframes:
            selection.effective_tier = "keyframes"
            selection.downgrade_reason = "video_exceeds_size_limit"
        else:
            evaluated = evaluate_gate_policy(None, policy=eff_policy, stage0=stage0)
            return _apply_koto_confirm_block_floor(
                VlmReviewResult(
                    decision=evaluated["decision"],
                    summary=(
                        evaluated["summary"]
                        if evaluated["decision"] == "fail"
                        else "Video exceeds 20 MB VLM input cap and no valid keyframes exist."
                    ),
                    inspected_artifacts=evaluated["inspected_artifacts"],
                    blocking_p0=evaluated["blocking_p0"],
                    advisory_p1=evaluated["advisory_p1"],
                    gate_policy=evaluated["gate_policy"],
                    review_meta={
                        "runner_id": _redact_model_id(selection.runner_id),
                        "cli": selection.cli,
                        "model_id": _redact_model_id(selection.model_id),
                        "model_family": selection.model_family,
                        "effort": selection.effort,
                        "capability": selection.capability,
                        "requested_tier": selection.requested_tier,
                        "effective_tier": selection.effective_tier,
                        "downgrade_reason": "video_exceeds_size_limit",
                        "fallback_attempts": [],
                        "conversation_id": "",
                        "media_inputs": _build_media_inputs_meta(
                            video_name=video_basename,
                            video_codec=str(video_info.get("codec") or ""),
                            video_duration_secs=eff_duration,
                            video_bytes=int(video_info.get("size_bytes") or 0),
                            keyframe_count=0,
                            keyframe_total_bytes=0,
                            telemetry_bytes=tel_bytes,
                        ),
                        "tokens": {
                            "source": "none",
                            "input_tokens": 0,
                            "cache_read_tokens": 0,
                            "cache_write_tokens": 0,
                            "output_tokens": 0,
                            "thinking_tokens": 0,
                            "total_tokens": 0,
                            "estimated_media_tokens": 0,
                            "harness_overhead_tokens": 0,
                        },
                        "timing": {
                            "stage0_ms": stage0.duration_ms,
                            "stage_media_ms": 0,
                            "vlm_duration_ms": 0,
                            "total_ms": int((time.monotonic() - total_started) * 1000),
                            "num_turns": 0,
                        },
                        "cost_usd": {"source": "unknown", "actual_usd": None, "estimated_usd": None},
                    },
                    error_fingerprint=evaluated["error_fingerprint"],
                    raw_output_tail="",
                ),
                redacted_tel,
            )

    # Guard unsupported CLI or keyframes-tier with zero keyframes
    if selection.capability == "unsupported_visual" or (
        selection.effective_tier == "keyframes" and not stage0.valid_keyframes
    ):
        evaluated = evaluate_gate_policy(None, policy=eff_policy, stage0=stage0)
        reason_text = (
            f"Reviewer {selection.cli!r} does not support visual inspection."
            if selection.capability == "unsupported_visual"
            else "Selected reviewer requires keyframes, but no valid PNG keyframes were provided."
        )
        return _apply_koto_confirm_block_floor(
            VlmReviewResult(
                decision=evaluated["decision"],
                summary=evaluated["summary"] if evaluated["decision"] == "fail" else reason_text,
                inspected_artifacts=evaluated["inspected_artifacts"],
                blocking_p0=evaluated["blocking_p0"],
                advisory_p1=evaluated["advisory_p1"],
                gate_policy=evaluated["gate_policy"],
                review_meta={
                    "runner_id": _redact_model_id(selection.runner_id),
                    "cli": selection.cli,
                    "model_id": _redact_model_id(selection.model_id),
                    "model_family": selection.model_family,
                    "effort": selection.effort,
                    "capability": selection.capability,
                    "requested_tier": selection.requested_tier,
                    "effective_tier": selection.effective_tier,
                    "downgrade_reason": selection.downgrade_reason,
                    "fallback_attempts": [],
                    "conversation_id": "",
                    "media_inputs": _build_media_inputs_meta(
                        video_name=video_basename,
                        video_codec=str(video_info.get("codec") or ""),
                        video_duration_secs=eff_duration,
                        video_bytes=int(video_info.get("size_bytes") or 0),
                        keyframe_count=len(stage0.valid_keyframes),
                        keyframe_total_bytes=kf_total_bytes,
                        telemetry_bytes=tel_bytes,
                    ),
                    "tokens": {
                        "source": "none",
                        "input_tokens": 0,
                        "cache_read_tokens": 0,
                        "cache_write_tokens": 0,
                        "output_tokens": 0,
                        "thinking_tokens": 0,
                        "total_tokens": 0,
                        "estimated_media_tokens": 0,
                        "harness_overhead_tokens": 0,
                    },
                    "timing": {
                        "stage0_ms": stage0.duration_ms,
                        "stage_media_ms": 0,
                        "vlm_duration_ms": 0,
                        "total_ms": int((time.monotonic() - total_started) * 1000),
                        "num_turns": 0,
                    },
                    "cost_usd": {"source": "unknown", "actual_usd": None, "estimated_usd": None},
                },
                error_fingerprint=evaluated["error_fingerprint"],
                raw_output_tail="",
            ),
            redacted_tel,
        )

    # Stage 2: Execute VLM call with OS isolation and at most ONE failover
    stack = _get_model_stack(resources, model_stack_obj)
    active_selection = selection
    fallback_attempts: list[dict[str, Any]] = []
    raw_verdict: dict[str, Any] | None = None
    last_usage: dict[str, Any] = {}
    last_err_kind = ""
    last_err_msg = ""
    last_raw_tail = ""
    expected_artifacts: list[str] = []
    staged_video_name = ""
    staged_video_bytes = 0
    staged_kf_count = 0
    staged_kf_bytes = 0
    staged_max_kf_dim = 1280
    last_prompt_chars = 2000
    stage_media_ms = 0
    vlm_duration_ms = 0

    acceptance_criteria = list(eff_policy.acceptance_criteria)
    for attempt_idx in (0, 1):
        timeout_secs = _effective_vlm_timeout_secs(active_selection, eff_policy)
        outcome = _execute_vlm_attempt(
            active_selection=active_selection,
            stage0=stage0,
            video_path=video_path,
            redacted_tel=redacted_tel,
            task_context=task_context,
            acceptance_criteria=acceptance_criteria,
            timeout_secs=timeout_secs,
            stack=stack,
        )
        expected_artifacts = list(outcome["expected_artifacts"])
        staged_video_name = str(outcome["staged_video_name"])
        staged_video_bytes = int(outcome["staged_video_bytes"])
        staged_kf_count = int(outcome["staged_kf_count"])
        staged_kf_bytes = int(outcome["staged_kf_bytes"])
        staged_max_kf_dim = int(outcome["staged_max_kf_dim"])
        last_prompt_chars = int(outcome["prompt_chars"])
        stage_media_ms = int(outcome["stage_media_ms"])
        vlm_duration_ms = int(outcome["vlm_duration_ms"])
        if int(outcome["telemetry_bytes"]) > 0:
            tel_bytes = int(outcome["telemetry_bytes"])
        last_usage = dict(outcome["usage"])
        last_raw_tail = str(outcome["raw_tail"])
        if outcome["verdict"] is not None and not outcome["err_kind"]:
            raw_verdict = outcome["verdict"]
            last_err_kind = ""
            last_err_msg = ""
            break

        last_err_kind = str(outcome["err_kind"] or "runtime_error")
        last_err_msg = str(outcome["err_msg"])
        # Record runtime failure and attempt at most ONE failover to fallback_chain at keyframes tier
        if last_err_kind in (
            "print_timeout",
            "rate_limit",
            "auth",
            "missing_key",
            "cli_compat",
            "network",
            "unsupported_media",
            "runtime_error",
        ):
            _record_runtime_failure_safe(resources, active_selection.runner_id, last_err_msg)

        fallback_attempts.append({
            "runner_id": _redact_model_id(active_selection.runner_id),
            "cli": active_selection.cli,
            "effective_tier": active_selection.effective_tier,
            "error_kind": last_err_kind,
            "reason": last_err_msg,
        })

        if attempt_idx == 0 and stage0.valid_keyframes and selection.fallback_chain:
            next_selection: ReviewerSelection | None = None
            for cand in selection.fallback_chain:
                cand_cli = str(cand.get("cli") or "")
                cand_model = str(cand.get("model_id") or "")
                if cand_cli == active_selection.cli and cand_model == active_selection.model_id:
                    continue
                cand_rid = str(cand.get("runner_id") or cand_cli)
                cand_bin = str(cand.get("binary") or cand_cli)
                if _is_runner_healthy(cand_rid, cand_cli, cand_bin, resources, stack):
                    next_selection = ReviewerSelection(
                        runner_id=cand_rid,
                        cli=cand_cli,
                        binary=cand_bin,
                        model_id=cand_model,
                        model_family=str(cand.get("model_family") or "unknown"),
                        effort=str(cand.get("effort") or ""),
                        capability=str(cand.get("capability") or "image_only"),
                        requested_tier=selection.requested_tier,
                        effective_tier="keyframes",
                        downgrade_reason=f"failover:{last_err_kind}",
                        fallback_chain=[],
                    )
                    break
            if next_selection is not None:
                active_selection = next_selection
                continue
        break

    secondary_review: dict[str, Any] = {}
    # Whenever --ui-dual-review is enabled and keyframes exist, always attempt a
    # second heterogeneous keyframe pass (including after native-video failover).
    if (
        raw_verdict is not None
        and eff_policy.dual_review
        and stage0.valid_keyframes
    ):
        dual_selection = _select_heterogeneous_image_reviewer(
            selection, resources, stack, avoid=active_selection,
        )
        if dual_selection is not None:
            dual_outcome = _execute_vlm_attempt(
                active_selection=dual_selection,
                stage0=stage0,
                video_path=video_path,
                redacted_tel=redacted_tel,
                task_context=task_context,
                acceptance_criteria=acceptance_criteria,
                timeout_secs=timeout_secs,
            )
            secondary_review = _compact_secondary_review(dual_selection, dual_outcome)
            if dual_outcome["err_kind"] in (
                "print_timeout",
                "rate_limit",
                "auth",
                "missing_key",
                "cli_compat",
                "network",
                "unsupported_media",
                "runtime_error",
            ):
                _record_runtime_failure_safe(resources, dual_selection.runner_id, str(dual_outcome["err_msg"]))
            dual_verdict = dual_outcome.get("verdict")
            if isinstance(dual_verdict, dict):
                raw_verdict = _merge_dual_verdicts(raw_verdict, dual_verdict)

    # Stage 3: Deterministic anti-flake gate evaluation & metadata assembly
    evaluated = evaluate_gate_policy(
        raw_verdict,
        policy=eff_policy,
        stage0=stage0,
        expected_artifacts=expected_artifacts,
    )
    summary = evaluated["summary"]
    if raw_verdict is None and evaluated["decision"] == "inconclusive" and last_err_msg:
        summary = _redact_text(
            f"VLM review inconclusive ({last_err_kind}): {last_err_msg}", max_chars=600
        )

    est_tokens = estimate_vlm_tokens(
        cli=active_selection.cli,
        effective_tier=active_selection.effective_tier,
        video_secs=eff_duration,
        keyframe_count=staged_kf_count,
        keyframe_max_dim=staged_max_kf_dim,
        prompt_chars=last_prompt_chars,
    )
    if last_usage.get("has_usage"):
        tokens_meta: dict[str, Any] = {
            "source": "cli_reported",
            "input_tokens": int(last_usage.get("input_tokens") or 0),
            "cache_read_tokens": int(last_usage.get("cache_read_tokens") or 0),
            "cache_write_tokens": int(last_usage.get("cache_write_tokens") or 0),
            "output_tokens": int(last_usage.get("output_tokens") or 0),
            "thinking_tokens": int(last_usage.get("thinking_tokens") or 0),
            "total_tokens": int(last_usage.get("total_tokens") or 0),
            "estimated_media_tokens": est_tokens["estimated_media_tokens"],
            "harness_overhead_tokens": est_tokens["harness_overhead_tokens"],
        }
    elif raw_verdict is not None:
        tokens_meta = {
            "source": "estimated",
            "input_tokens": est_tokens["input_tokens"],
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "output_tokens": est_tokens["output_tokens"],
            "thinking_tokens": 0,
            "total_tokens": est_tokens["total_tokens"],
            "estimated_media_tokens": est_tokens["estimated_media_tokens"],
            "harness_overhead_tokens": est_tokens["harness_overhead_tokens"],
        }
    else:
        tokens_meta = {
            "source": "none",
            "input_tokens": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "output_tokens": 0,
            "thinking_tokens": 0,
            "total_tokens": 0,
            "estimated_media_tokens": est_tokens["estimated_media_tokens"],
            "harness_overhead_tokens": est_tokens["harness_overhead_tokens"],
        }

    actual_cost = last_usage.get("actual_cost_usd")
    if isinstance(actual_cost, (int, float)) and not isinstance(actual_cost, bool) and math.isfinite(float(actual_cost)):
        cost_meta: dict[str, Any] = {
            "source": "cli_reported",
            "actual_usd": float(actual_cost),
            "estimated_usd": float(actual_cost),
        }
    else:
        cost_meta = {
            "source": "unknown",
            "actual_usd": None,
            "estimated_usd": None,
        }

    total_ms = int((time.monotonic() - total_started) * 1000)
    review_meta = {
        "runner_id": _redact_model_id(active_selection.runner_id),
        "cli": active_selection.cli,
        "model_id": _redact_model_id(active_selection.model_id),
        "model_family": active_selection.model_family,
        "effort": active_selection.effort,
        "capability": active_selection.capability,
        "requested_tier": active_selection.requested_tier,
        "effective_tier": active_selection.effective_tier,
        "downgrade_reason": active_selection.downgrade_reason,
        "fallback_attempts": fallback_attempts,
        "conversation_id": str(last_usage.get("conversation_id") or ""),
        "media_inputs": _build_media_inputs_meta(
            video_name=staged_video_name,
            video_codec=str(video_info.get("codec") or "") if staged_video_name else "",
            video_duration_secs=eff_duration if staged_video_name else 0.0,
            video_bytes=staged_video_bytes,
            keyframe_count=staged_kf_count,
            keyframe_total_bytes=staged_kf_bytes,
            telemetry_bytes=tel_bytes,
        ),
        "tokens": tokens_meta,
        "timing": {
            "stage0_ms": stage0.duration_ms,
            "stage_media_ms": stage_media_ms,
            "vlm_duration_ms": vlm_duration_ms,
            "total_ms": total_ms,
            "num_turns": int(last_usage.get("num_turns") or (1 if raw_verdict is not None else 0)),
        },
        "cost_usd": cost_meta,
    }

    return _apply_koto_confirm_block_floor(
        VlmReviewResult(
            decision=evaluated["decision"],
            summary=summary,
            inspected_artifacts=evaluated["inspected_artifacts"],
            blocking_p0=list(evaluated["blocking_p0"]),
            advisory_p1=evaluated["advisory_p1"],
            gate_policy=evaluated["gate_policy"],
            review_meta=review_meta,
            error_fingerprint=evaluated["error_fingerprint"],
            raw_output_tail=last_raw_tail,
            criteria_results=list(evaluated.get("criteria_results") or []),
            visual_evidence=list(evaluated.get("visual_evidence") or []),
            secondary_review=secondary_review,
        ),
        redacted_tel,
    )
