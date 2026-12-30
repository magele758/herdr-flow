"""Declarative adaptive model discovery, ranking, pinning, and catalog persistence.

Uses the Python 3.10+ standard library, executor manifests, and saved capabilities.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
import fnmatch
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import shutil
import subprocess
import tempfile
import threading
import time
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.parse import urlsplit

try:
    import tomllib  # type: ignore[import-not-found]
except ModuleNotFoundError:  # Python 3.10 fallback
    tomllib = None  # type: ignore[assignment]

from .contracts import RunnerTelemetryStats, hflow_home, load_user_config, new_id, utc_now_iso
from . import executor_manifest
from .executor_manifest import (
    BUILTIN_EXECUTOR_MANIFESTS,
    canonical_cli_name,
    detect_dialect,
    get_isolation_spec,
    load_executor_manifests,
    manifest_to_executor_default,
    parse_manifest_dict,
)

CATALOG_SCHEMA_VERSION = 2
DEFAULT_CATALOG_TTL_SECS = 21600  # 6 hours
DEFAULT_RELIABILITY_PRIOR = 0.75
DEFAULT_CLI_PROBE_CACHE_TTL_SECS = 300.0  # 5 minutes
_CLI_PROBE_CACHE_SCHEMA_VERSION = 1
_CLI_PROBE_LOCK = threading.Lock()
_CLI_PROBE_MEM_CACHE: dict[tuple[str, str, str, int, tuple[str, ...]], tuple[float, int, str, str]] = {}
_CLI_PROBE_INFLIGHT: dict[tuple[str, str, str, int, tuple[str, ...]], dict[str, Any]] = {}

_BUILTIN_CLI_ORDER: tuple[str, ...] = (
    "cursor-agent",
    "grok",
    "omp",
    "agy",
    "codex",
    "claude",
)


def _ordered_cli_names(names: Iterable[str]) -> tuple[str, ...]:
    ordered = dict.fromkeys(names)
    builtins = tuple(cli for cli in _BUILTIN_CLI_ORDER if cli in ordered)
    return (*builtins, *(cli for cli in ordered if cli not in _BUILTIN_CLI_ORDER))


def _build_builtin_executor_defaults() -> dict[str, dict[str, Any]]:
    ordered = _ordered_cli_names(BUILTIN_EXECUTOR_MANIFESTS.keys())
    return {
        cli: manifest_to_executor_default(
            parse_manifest_dict(BUILTIN_EXECUTOR_MANIFESTS[cli], source="builtin")
        )
        for cli in ordered
    }


_EXECUTOR_DEFAULTS: dict[str, dict[str, Any]] = _build_builtin_executor_defaults()
SUPPORTED_CLIS: tuple[str, ...] = tuple(_EXECUTOR_DEFAULTS.keys())


def supported_clis(
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    """Return dynamically supported CLIs from built-in and local ExecutorManifests."""
    manifests = load_executor_manifests(hflow_home=hflow_home, config=config)
    return _ordered_cli_names(manifests.keys())


CLI_DEFAULT_TIMEOUTS: dict[str, float] = {
    "cursor-agent": 10.0,
    "grok": 10.0,
    "omp": 10.0,
    "agy": 15.0,  # agy models cold-starts ~5s; require >= 12s
    "codex": 5.0,
    "claude": 5.0,
}

CLAUDE_ROLLING_ALIASES: tuple[str, ...] = ("opus", "sonnet", "haiku", "fable")

DEFAULT_EXCLUDE_PATTERNS: tuple[str, ...] = (
    "auto",
    "default",
    "default[]",
    "*composer*",
    "*orchestrator*",
    "*-mini*",
    "*-nano*",
)

CURSOR_BANNED_PATTERNS: tuple[str, ...] = (
    "auto",
    "default",
    "default[]",
    "composer*",
)

GROK_CLI_DEFAULT_EFFORT = "xhigh"
GROK_CLI_FALLBACK_MODEL = "grok-4.7@500k"
CURSOR_MID_UNIFIED_MODEL = "grok-4.7@500k"

INTENT_TIERS: dict[str, tuple[str, ...]] = {
    "high": ("codex", "claude", "agy", "cursor-high"),
    "mid": ("cursor-mid", "grok", "agy", "cursor-sonnet"),
    "low": ("omp", "omp-glm", "cursor-low", "cursor-glm"),
    "audit": ("cursor-mid", "codex", "claude", "agy", "cursor-high", "cursor-sonnet"),
}

SLOT_ALIASES: dict[str, str] = {
    "glm-5.3": "omp-glm",
    "glm-5p3": "omp-glm",
    "cursor": "cursor-mid",
    "cursor-agent": "cursor-mid",
    "cursor-opus": "cursor-high",
    "opus": "cursor-high",
    "sonnet": "cursor-sonnet",
    "grok-cli": "grok",
    "glm": "cursor-glm",
    "glm-5.2": "cursor-glm",
}

FALLBACK_SLOT_MODELS: dict[str, str] = {
    "codex": "",
    "claude": "",
    "agy": "",
    "cursor-high": "claude-opus-5-5-high",
    "grok": GROK_CLI_FALLBACK_MODEL,
    "cursor-mid": "grok-4.7-xhigh",
    "cursor-sonnet": "claude-sonnet-5-5-high",
    "omp": "grok-4.7",
    "omp-glm": "zai-org/GLM-5.3",
    "cursor-low": "grok-4.7-medium-fast",
    "cursor-glm": "glm-5.2-high",
}

_CLI_DEFAULT_FAMILIES: dict[str, str] = {
    cli: str(meta.get("default_family") or "unknown")
    for cli, meta in _EXECUTOR_DEFAULTS.items()
}

_CLI_DEFAULT_QUOTAS: dict[str, str] = {
    cli: str(meta.get("quota_bucket") or cli)
    for cli, meta in _EXECUTOR_DEFAULTS.items()
}

DEFAULT_EFFORT_PREFERENCE: tuple[str, ...] = (
    "ultra",
    "max",
    "xhigh",
    "high",
    "persistent",
    "medium",
    "low",
)


def _custom_executor_defaults(cli: str) -> dict[str, Any]:
    return {
        "enabled": True, "builtin": False, "bin": cli, "label": cli,
        "default_family": "unknown", "quota_bucket": cli, "model_flag": "--model",
        "extra_args": [], "headless_args": ["-p"], "supports_add_dir": False,
        "supports_readonly": None, "custom_models": [], "disabled_models": [],
    }


def executor_metadata(
    config: Mapping[str, Any] | None = None,
    *,
    hflow_home: Path | None = None,
) -> dict[str, dict[str, Any]]:
    """Return normalized built-in, manifest-backed, and user-configured executor metadata."""
    raw = config or {}
    configured = raw.get("executors", {}) if isinstance(raw, Mapping) else {}
    manifests = load_executor_manifests(hflow_home=hflow_home, config=None)
    out: dict[str, dict[str, Any]] = {}
    for cli in _ordered_cli_names(manifests.keys()):
        manifest = manifests[cli]
        is_builtin = cli in BUILTIN_EXECUTOR_MANIFESTS
        headless = None if is_builtin else (list(manifest.argv.headless) if manifest.argv.headless else ["-p"])
        out[cli] = {
            **_custom_executor_defaults(cli),
            **manifest_to_executor_default(manifest),
            "builtin": is_builtin,
            "headless_args": headless,
        }
    if isinstance(configured, Mapping):
        # Apply aliases before canonical names so an editor write supersedes older aliases.
        for cli in sorted(configured, key=lambda key: str(key) == _normalize_cli_name(str(key))):
            name = _normalize_cli_name(str(cli))
            value = configured[cli]
            if not name or not isinstance(value, Mapping):
                continue
            item = out.setdefault(name, _custom_executor_defaults(name))
            for key in (item.keys() & value.keys()) - {"builtin"}:
                supplied = value[key]
                if key in {"extra_args", "headless_args", "custom_models", "disabled_models"}:
                    if isinstance(supplied, list):
                        item[key] = list(supplied)
                    elif key == "headless_args" and supplied is None:
                        item[key] = None if item["builtin"] else ["-p"]
                else:
                    item[key] = supplied
    return out


_OMP_FAMILY_QUOTAS: dict[str, str] = {
    "grok": "xai-grok",
    "glm": "zai-glm",
    "claude": "anthropic",
    "openai": "openai",
}

_BINDING_POLICIES = frozenset({"track_latest", "track_family", "pin", "canary", "native"})

# Regex helpers
_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07]*(?:\x07|\x1b\\)")
_INVISIBLE_RE = re.compile(r"[\u200b-\u200d\ufeff\u2060]")
_BRACKET_RE = re.compile(r"\[([^\]]*)\]")
_AT_CTX_RE = re.compile(r"@(\d+(?:\.\d+)?)([kKmM])(?=$|[\s\[])")
_INLINE_CTX_RE = re.compile(r"(?<![a-z0-9.])(\d+(?:\.\d+)?)\s*([kKmM])(?![a-z0-9])")
_VALID_ID_RE = re.compile(r"^[\w./:@=,\[\]-]+$")

_FAMILY_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?:^|[._-])(?:claude|opus|sonnet|haiku|fable)(?=$|[\d._@-])"), "claude"),
    (re.compile(r"(?:^|[._-])grok(?=$|[\d._@-])"), "grok"),
    (re.compile(r"(?:^|[._-])gemini(?=$|[\d._@-])"), "gemini"),
    (re.compile(r"(?:^|[._-])glm(?=$|[\d._@-])"), "glm"),
    (
        re.compile(
            r"(?:^|[._-])(?:(?:gpt|codex)(?=$|[\d._@-])|o[134](?:-(?:mini|pro|high|preview))?(?=$|[._@-]))"
        ),
        "openai",
    ),
    (re.compile(r"(?:^|[._-])deepseek(?=$|[\d._@-])"), "deepseek"),
    (re.compile(r"(?:^|[._-])(?:qwen|qwq)(?=$|[\d._@-])"), "qwen"),
    (re.compile(r"(?:^|[._-])kimi(?=$|[\d._@-])"), "kimi"),
    (re.compile(r"(?:^|[._-])llama(?=$|[\d._@-])"), "llama"),
    (re.compile(r"(?:^|[._-])(?:mistral|codestral|devstral|magistral)(?=$|[\d._@-])"), "mistral"),
    (re.compile(r"(?:^|[._-])minimax(?=$|[\d._@-])"), "minimax"),
    (re.compile(r"(?:^|[._-])muse(?=$|[\d._@-])"), "muse"),
    (re.compile(r"(?:^|[._-])composer(?=$|[\d._@-])"), "composer"),
    (re.compile(r"(?:^|[._-])gemma(?=$|[\d._@-])"), "gemma"),
    (re.compile(r"(?:^|[._-])phi(?=$|[\d._@-])"), "phi"),
    (re.compile(r"(?:^|[._-])nemotron(?=$|[\d._@-])"), "nemotron"),
    (re.compile(r"(?:^|[._-])mimo(?=$|[\d._@-])"), "mimo"),
    (re.compile(r"(?:^|[._-])hunyuan(?=$|[\d._@-])"), "hunyuan"),
    (re.compile(r"(?:^|[._-])step(?=$|[\d._@-])"), "step"),
    (re.compile(r"(?:^|[._-])command(?=$|[\d._@-])"), "command"),
    (re.compile(r"(?:^|[._-])granite(?=$|[\d._@-])"), "granite"),
    (re.compile(r"(?:^|[._-])hermes(?=$|[\d._@-])"), "hermes"),
    (re.compile(r"(?:^|[._-])ling(?=$|[\d._@-])"), "ling"),
    (re.compile(r"(?:^|[._-])lfm(?=$|[\d._@-])"), "lfm"),
    (re.compile(r"(?:^|[._-])inkling(?=$|[\d._@-])"), "inkling"),
)

_SUBFAMILY_TOKENS_BY_FAMILY: dict[str, tuple[str, ...]] = {
    "claude": ("opus", "sonnet", "haiku", "fable"),
    "gemini": ("neon", "hydrogen", "helium", "carbon", "argon", "ultra", "pro", "flash", "lite"),
    "openai": ("codex", "sol", "astra", "terra", "luna", "pro", "mini", "nano"),
    "glm": ("flash", "air", "turbo"),
    "deepseek": ("chat", "reasoner", "coder", "flash"),
    "mistral": ("codestral", "devstral", "magistral", "large", "medium", "small"),
}

_VERSION_NOISE_PATTERNS: tuple[re.Pattern[str], ...] = (
    # Full ISO dates: 2026-05-28 or 2026_05_28
    re.compile(r"(?<![a-z0-9])20\d{2}[-_](?:0[1-9]|1[0-2])[-_](?:0[1-9]|[12]\d|3[01])(?![a-z0-9])"),
    # Compact YYYYMMDD: 20260528
    re.compile(r"(?<![a-z0-9])20\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])(?![a-z0-9])"),
    # MM-YYYY: 05-2026
    re.compile(r"(?<![a-z0-9])(?:0[1-9]|1[0-2])[-_]20\d{2}(?![a-z0-9])"),
    # Bare year: 2026
    re.compile(r"(?<![a-z0-9])20\d{2}(?![a-z0-9])"),
    # MMDD date suffixes like -0324, -0528, -0813, -1017
    re.compile(r"(?<![a-z0-9])(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])(?![a-z0-9])"),
    # Context sizes like 1m, 500k, 256k, 128k
    re.compile(r"(?<![a-z0-9.])\d+(?:\.\d+)?[km](?![a-z0-9])"),
    # Parameter counts like 72b, 120b, 7b, a22b, a2b
    re.compile(r"(?<![a-z0-9.])a?\d+(?:\.\d+)?b(?![a-z0-9])"),
    # Quantization / precision suffixes
    re.compile(r"(?<![a-z0-9])(?:bf16|fp16|fp8|fp4|int8|int4|nvfp4|awq|gptq)(?![a-z0-9])"),
    # Modifier tokens
    re.compile(
        r"(?<![a-z0-9])(?:none|minimal|low|medium|med|high|xhigh|max|ultra|persistent|fast|thinking|think|"
        r"build|preview|exp|experimental|beta|alpha|latest|instruct|chat|base|free|nitro|"
        r"turbo|flash|air|lite)(?![a-z0-9])"
    ),
)

_VER_DOTTED_RE = re.compile(r"(?:^|[-_a-z])v?(\d{1,2}(?:\.\d{1,2})+)(?=$|[-_a-z])")
_VER_POINT_RE = re.compile(r"(?:^|[-_a-z])v?(\d{1,2})p(\d{1,2})(?:p(\d{1,2}))?(?=$|[-_a-z])")
_VER_HYPHEN_RE = re.compile(
    r"(?:^|[-_])(?:opus|sonnet|haiku|fable|grok|gpt|gemini|glm|claude)[-_](\d{1,2})[-_](\d{1,2})(?=$|[-_])"
)
_VER_COMPACT_VXY_RE = re.compile(r"(?:^|[-_])v(\d)(\d)(?=$|[-_])")
_VER_SINGLE_RE = re.compile(r"(?:^|[-_])(?:v|k|o|r|m)?(\d{1,2})(?=$|[-_vo])")
_VER_GLUED_FAMILY_RE = re.compile(
    r"(?:^|[-_])(?:qwen|llama|glm|gpt|claude|grok|gemini|kimi|deepseek|minimax|mistral|gemma|phi|step|lfm)(\d{1,2})(?=$|[-_])"
)

_EFFORT_LEAF_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?:^|[._-])ultra(?=$|[._-])"), "ultra"),
    (re.compile(r"(?:^|[._-])persistent(?=$|[._-])"), "persistent"),
    (re.compile(r"(?:^|[._-])(?:xhigh|extra[-_]?high)(?=$|[._-])"), "xhigh"),
    (re.compile(r"(?:^|[._-])high(?=$|[._-])"), "high"),
    (re.compile(r"(?:^|[._-])max(?=$|[._-])"), "max"),
    (re.compile(r"(?:^|[._-])(?:medium|med)(?=$|[._-])"), "medium"),
    (re.compile(r"(?:^|[._-])low(?=$|[._-])"), "low"),
    (re.compile(r"(?:^|[._-])minimal(?=$|[._-])"), "minimal"),
    (re.compile(r"(?:^|[._-])none(?=$|[._-])"), "none"),
)

_EFFORT_DISPLAY_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bultra\b", re.I), "ultra"),
    (re.compile(r"\bpersistent\b", re.I), "persistent"),
    (re.compile(r"\b(?:xhigh|extra\s+high)\b", re.I), "xhigh"),
    (re.compile(r"\bhigh\b", re.I), "high"),
    (re.compile(r"\bmax\b", re.I), "max"),
    (re.compile(r"\bmedium\b", re.I), "medium"),
    (re.compile(r"\blow\b", re.I), "low"),
    (re.compile(r"\bminimal\b", re.I), "minimal"),
)


# ---------------------------------------------------------------------------
# Dataclasses
# ---------------------------------------------------------------------------


def _normalize_effort_label(value: Any) -> str:
    raw = str(value or "").strip().lower()
    if not raw:
        return ""
    compact = raw.replace("-", "").replace("_", "").replace(" ", "")
    if compact in ("xhigh", "extrahigh"):
        return "xhigh"
    if compact == "med":
        return "medium"
    return raw


def _normalize_str_tuple(
    raw: Any,
    *,
    lower: bool = True,
    effort: bool = False,
) -> tuple[str, ...]:
    if raw is None:
        return ()
    if isinstance(raw, str):
        items: list[Any] = [part for part in raw.split(",") if part.strip()]
    elif isinstance(raw, (list, tuple, set)):
        items = list(raw)
    else:
        return ()
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        if isinstance(item, Mapping):
            val = item.get("effort") or item.get("level") or item.get("name") or item.get("id") or ""
        else:
            val = item
        text = _normalize_effort_label(val) if effort else str(val or "").strip()
        if lower and not effort:
            text = text.lower()
        if not text:
            continue
        key = text.lower()
        if key not in seen:
            seen.add(key)
            out.append(text)
    return tuple(out)


def _safe_opt_int(raw: Any, *, positive_only: bool = False) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = int(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    if positive_only and val <= 0:
        return None
    return val


@dataclass
class DiscoveredModel:
    """Normalized metadata for a single model reported by a CLI or local config."""

    cli: str
    model_id: str
    display_name: str = ""
    family: str = "unknown"
    subfamily: str = ""
    version: tuple[int, ...] = ()
    effort: str = ""
    thinking: bool = False
    fast: bool = False
    context_tokens: int | None = None
    provider: str = ""
    is_default: bool = False
    no_zdr: bool = False
    source: str = "cli"
    supported_efforts: tuple[str, ...] = ()
    default_effort: str = ""
    modalities: tuple[str, ...] = ()
    visibility: str = "list"
    priority: int | None = None
    upgrade_to: str = ""
    retirement_at: str = ""
    max_context_tokens: int | None = None

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["version"] = list(self.version)
        d["supported_efforts"] = list(self.supported_efforts)
        d["modalities"] = list(self.modalities)
        return d

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "DiscoveredModel":
        raw_ver = raw.get("version")
        if isinstance(raw_ver, (list, tuple)):
            version = tuple(int(x) for x in raw_ver)
        else:
            version = ()
        ctx = _parse_context_value(raw.get("context_tokens")) or _parse_context_value(raw.get("context_window"))
        max_ctx = _parse_context_value(raw.get("max_context_tokens")) or _parse_context_value(raw.get("max_context_window"))
        priority = _safe_opt_int(raw.get("priority"))
        visibility = str(raw.get("visibility") or "list").strip().lower() or "list"
        return cls(
            cli=str(raw.get("cli", "")),
            model_id=str(raw.get("model_id", "")),
            display_name=str(raw.get("display_name", "")),
            family=str(raw.get("family", "unknown") or "unknown"),
            subfamily=str(raw.get("subfamily", "")),
            version=version,
            effort=str(raw.get("effort", "")),
            thinking=bool(raw.get("thinking", False)),
            fast=bool(raw.get("fast", False)),
            context_tokens=ctx,
            provider=str(raw.get("provider", "")),
            is_default=bool(raw.get("is_default", False)),
            no_zdr=bool(raw.get("no_zdr", False)),
            source=str(raw.get("source", "cli") or "cli"),
            supported_efforts=_normalize_str_tuple(raw.get("supported_efforts"), effort=True),
            default_effort=_normalize_effort_label(raw.get("default_effort")),
            modalities=_normalize_str_tuple(raw.get("modalities"), lower=True),
            visibility=visibility,
            priority=priority,
            upgrade_to=str(raw.get("upgrade_to") or "").strip(),
            retirement_at=str(raw.get("retirement_at") or "").strip(),
            max_context_tokens=max_ctx,
        )


@dataclass(frozen=True)
class SlotRule:
    """Declarative selection rule for a logical runner slot."""

    slot: str
    cli: str
    tier: str
    family: str
    quota_bucket: str
    include_patterns: tuple[str, ...] = ()
    exclude_patterns: tuple[str, ...] = DEFAULT_EXCLUDE_PATTERNS
    subfamilies: tuple[str, ...] = ()
    effort_preference: tuple[str, ...] = DEFAULT_EFFORT_PREFERENCE
    thinking_preference: str = "neutral"  # prefer | avoid | neutral
    fast_preference: str = "neutral"  # prefer | avoid | neutral
    prefer_native: bool = False
    exclude_no_zdr: bool = True
    fallback_model: str = ""
    prefer_unprefixed: bool = True
    provider_priority: tuple[str, ...] = ()
    readonly_capable: bool = False
    policy: str = ""
    lineage: str = ""
    previous_stable: str = ""
    canary_model: str = ""
    canary_ratio: float = 0.0
    allow_providers: tuple[str, ...] = ()
    deny_providers: tuple[str, ...] = ()

    def effective_policy(self, *, pinned: bool = False) -> str:
        """Return the configured policy or infer it from a legacy slot rule."""
        if canonical_slot(self.slot) == "grok" or _normalize_cli_name(self.cli) == "grok":
            return "track_family"
        policy = self.policy.strip().lower()
        if policy in _BINDING_POLICIES:
            return policy
        if pinned:
            return "pin"
        if self.prefer_native:
            return "native"
        if self.lineage or self.subfamilies or self.include_patterns:
            return "track_family"
        return "track_latest"

    def to_dict(self) -> dict[str, Any]:
        binding = {
            "policy": self.policy,
            "lineage": self.lineage,
            "previous_stable": self.previous_stable,
            "canary_model": self.canary_model,
            "canary_ratio": self.canary_ratio,
            "allow_providers": list(self.allow_providers),
            "deny_providers": list(self.deny_providers),
        }
        return {
            "slot": self.slot,
            "cli": self.cli,
            "tier": self.tier,
            "family": self.family,
            "quota_bucket": self.quota_bucket,
            "include_patterns": list(self.include_patterns),
            "exclude_patterns": list(self.exclude_patterns),
            "subfamilies": list(self.subfamilies),
            "effort_preference": list(self.effort_preference),
            "thinking_preference": self.thinking_preference,
            "fast_preference": self.fast_preference,
            "prefer_native": self.prefer_native,
            "exclude_no_zdr": self.exclude_no_zdr,
            "fallback_model": self.fallback_model,
            "prefer_unprefixed": self.prefer_unprefixed,
            "provider_priority": list(self.provider_priority),
            "readonly_capable": self.readonly_capable,
            **binding,
            "binding": binding,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any], *, base: "SlotRule | None" = None) -> "SlotRule":
        nested = raw.get("binding")
        binding = {**raw, **nested} if isinstance(nested, Mapping) else raw

        def _binding_value(key: str, default: Any) -> Any:
            value = binding.get(key)
            return (getattr(base, key) if base is not None else default) if value is None else value

        policy = str(_binding_value("policy", "")).strip().lower()
        try:
            canary_ratio = float(_binding_value("canary_ratio", 0.0))
        except (TypeError, ValueError, OverflowError):
            canary_ratio = 0.0
        binding_fields = {
            "policy": policy if policy in _BINDING_POLICIES else "",
            "lineage": str(_binding_value("lineage", "")).strip(),
            "previous_stable": str(_binding_value("previous_stable", "")).strip(),
            "canary_model": str(_binding_value("canary_model", "")).strip(),
            "canary_ratio": max(0.0, min(1.0, canary_ratio)) if math.isfinite(canary_ratio) else 0.0,
            "allow_providers": _normalize_str_tuple(_binding_value("allow_providers", ())),
            "deny_providers": _normalize_str_tuple(_binding_value("deny_providers", ())),
        }

        def _tuple_field(key: str, default: tuple[str, ...]) -> tuple[str, ...]:
            if key not in raw or raw[key] is None:
                return default
            val = raw[key]
            if isinstance(val, str):
                return (val,) if val.strip() else ()
            return tuple(str(x).strip() for x in val if str(x).strip())

        def _str_field(key: str, default: str) -> str:
            if key not in raw or raw[key] is None:
                return default
            return str(raw[key]).strip()

        def _bool_field(key: str, default: bool) -> bool:
            if key not in raw or raw[key] is None:
                return default
            return bool(raw[key])

        if base is not None:
            return cls(
                slot=_str_field("slot", base.slot),
                cli=_str_field("cli", base.cli),
                tier=_str_field("tier", base.tier),
                family=_str_field("family", base.family),
                quota_bucket=_str_field("quota_bucket", base.quota_bucket),
                include_patterns=_tuple_field("include_patterns", base.include_patterns),
                exclude_patterns=_tuple_field("exclude_patterns", base.exclude_patterns),
                subfamilies=_tuple_field("subfamilies", base.subfamilies),
                effort_preference=_tuple_field("effort_preference", base.effort_preference),
                thinking_preference=_str_field("thinking_preference", base.thinking_preference),
                fast_preference=_str_field("fast_preference", base.fast_preference),
                prefer_native=_bool_field("prefer_native", base.prefer_native),
                exclude_no_zdr=_bool_field("exclude_no_zdr", base.exclude_no_zdr),
                fallback_model=_str_field("fallback_model", base.fallback_model),
                prefer_unprefixed=_bool_field("prefer_unprefixed", base.prefer_unprefixed),
                provider_priority=_tuple_field("provider_priority", base.provider_priority),
                readonly_capable=_bool_field("readonly_capable", base.readonly_capable),
                **binding_fields,
            )
        cli = _str_field("cli", "")
        family = _str_field("family", _CLI_DEFAULT_FAMILIES.get(cli, "unknown"))
        return cls(
            slot=_str_field("slot", ""),
            cli=cli,
            tier=_str_field("tier", "mid"),
            family=family,
            quota_bucket=_str_field("quota_bucket", _CLI_DEFAULT_QUOTAS.get(cli, cli or "default")),
            include_patterns=_tuple_field("include_patterns", ()),
            exclude_patterns=_tuple_field("exclude_patterns", DEFAULT_EXCLUDE_PATTERNS),
            subfamilies=_tuple_field("subfamilies", ()),
            effort_preference=_tuple_field("effort_preference", DEFAULT_EFFORT_PREFERENCE),
            thinking_preference=_str_field("thinking_preference", "neutral"),
            fast_preference=_str_field("fast_preference", "neutral"),
            prefer_native=_bool_field("prefer_native", False),
            exclude_no_zdr=_bool_field("exclude_no_zdr", True),
            fallback_model=_str_field("fallback_model", ""),
            prefer_unprefixed=_bool_field("prefer_unprefixed", True),
            provider_priority=_tuple_field("provider_priority", ()),
            readonly_capable=_bool_field("readonly_capable", False),
            **binding_fields,
        )


@dataclass
class ResolvedSlot:
    """Concrete resolution output for one logical slot or explicit `cli:model`."""

    slot: str
    cli: str
    tier: str
    model_id: str
    effective_model: str
    model_family: str
    quota_bucket: str
    source: str
    score: float = 0.0
    pinned: bool = False
    warning: str = ""
    candidates_considered: int = 0
    runners_up: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["runners_up"] = list(self.runners_up)
        return d

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ResolvedSlot":
        raw_ru = raw.get("runners_up") or ()
        return cls(
            slot=str(raw.get("slot", "")),
            cli=str(raw.get("cli", "")),
            tier=str(raw.get("tier", "mid")),
            model_id=str(raw.get("model_id", "")),
            effective_model=str(raw.get("effective_model", "")),
            model_family=str(raw.get("model_family", "unknown") or "unknown"),
            quota_bucket=str(raw.get("quota_bucket", "")),
            source=str(raw.get("source", "fallback")),
            score=float(raw.get("score", 0.0)),
            pinned=bool(raw.get("pinned", False)),
            warning=str(raw.get("warning", "")),
            candidates_considered=int(raw.get("candidates_considered", 0)),
            runners_up=tuple(str(x) for x in raw_ru),
        )


@dataclass
class CliCatalogEntry:
    """Discovery result for one CLI binary inside a CatalogSnapshot."""

    binary: str
    version: str = ""
    unified: bool = False
    discovered_at: str = field(default_factory=utc_now_iso)
    ok: bool = False
    error: str = ""
    default_model: str = ""
    models: list[DiscoveredModel] = field(default_factory=list)
    snapshot_unconfirmed: bool = False
    warning: str = ""
    source_mtimes: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "binary": self.binary,
            "version": self.version,
            "unified": self.unified,
            "discovered_at": self.discovered_at,
            "ok": self.ok,
            "error": self.error,
            "default_model": self.default_model,
            "models": [m.to_dict() for m in self.models],
            "snapshot_unconfirmed": self.snapshot_unconfirmed,
            "warning": self.warning,
        }
        if self.source_mtimes:
            out["source_mtimes"] = {str(key): int(value) for key, value in self.source_mtimes.items()}
        return out

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any], *, cli_name: str = "") -> "CliCatalogEntry":
        raw_models = raw.get("models") or []
        models: list[DiscoveredModel] = []
        if isinstance(raw_models, list):
            for item in raw_models:
                if isinstance(item, Mapping):
                    m = DiscoveredModel.from_dict(item)
                    if not m.cli and cli_name:
                        m.cli = cli_name
                    models.append(m)
        source_mtimes: dict[str, int] = {}
        raw_mtimes = raw.get("source_mtimes") or {}
        if isinstance(raw_mtimes, Mapping):
            for key, value in raw_mtimes.items():
                try:
                    source_mtimes[str(key)] = int(value)
                except (TypeError, ValueError):
                    continue
        return cls(
            binary=str(raw.get("binary", cli_name)),
            version=str(raw.get("version", "")),
            unified=bool(raw.get("unified", False)),
            discovered_at=str(raw.get("discovered_at", "")),
            ok=bool(raw.get("ok", False)),
            error=str(raw.get("error", "")),
            default_model=str(raw.get("default_model", "")),
            models=models,
            snapshot_unconfirmed=bool(raw.get("snapshot_unconfirmed", False)),
            warning=str(raw.get("warning", "")),
            source_mtimes=source_mtimes,
        )


@dataclass
class CatalogSnapshot:
    """Persisted snapshot of locally discovered CLI models (`$HFLOW_HOME/model-catalog.json`)."""

    schema_version: int = CATALOG_SCHEMA_VERSION
    updated_at: str = field(default_factory=utc_now_iso)
    ttl_secs: int = DEFAULT_CATALOG_TTL_SECS
    clis: dict[str, CliCatalogEntry] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "updated_at": self.updated_at,
            "ttl_secs": self.ttl_secs,
            "clis": {k: v.to_dict() for k, v in self.clis.items()},
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "CatalogSnapshot":
        raw_clis = raw.get("clis") or {}
        clis: dict[str, CliCatalogEntry] = {}
        if isinstance(raw_clis, Mapping):
            for cli_name, entry in raw_clis.items():
                if isinstance(entry, Mapping):
                    clis[str(cli_name)] = CliCatalogEntry.from_dict(entry, cli_name=str(cli_name))
        return cls(
            schema_version=int(raw.get("schema_version", CATALOG_SCHEMA_VERSION)),
            updated_at=str(raw.get("updated_at", "")),
            ttl_secs=int(raw.get("ttl_secs", DEFAULT_CATALOG_TTL_SECS)),
            clis=clis,
        )

    def updated_at_epoch(self) -> float | None:
        return _parse_iso_utc(self.updated_at)

    def age_secs(self, *, now: float | None = None) -> float:
        ts = self.updated_at_epoch()
        if ts is None:
            return float("inf")
        current = time.time() if now is None else float(now)
        return max(0.0, current - ts)

    def is_expired(self, *, max_age_secs: float | None = None, now: float | None = None) -> bool:
        limit = float(self.ttl_secs) if max_age_secs is None else float(max_age_secs)
        if limit <= 0:
            return True
        return self.age_secs(now=now) > limit

    def cli_entry(self, cli: str) -> CliCatalogEntry | None:
        return self.clis.get(_normalize_cli_name(cli))

    def models_for(self, cli: str) -> list[DiscoveredModel]:
        entry = self.cli_entry(cli)
        return list(entry.models) if entry is not None else []

    def default_model_for(self, cli: str) -> str:
        entry = self.cli_entry(cli)
        if entry is None:
            return ""
        if entry.default_model:
            return entry.default_model
        for m in entry.models:
            if m.is_default:
                return m.model_id
        return ""

    def all_models(self) -> list[DiscoveredModel]:
        out: list[DiscoveredModel] = []
        for entry in self.clis.values():
            out.extend(entry.models)
        return out


# ---------------------------------------------------------------------------
# Built-in Declarative Slot Rules
# ---------------------------------------------------------------------------


DEFAULT_SLOT_RULES: dict[str, SlotRule] = {
    "codex": SlotRule(
        slot="codex",
        cli="codex",
        tier="high",
        family="openai",
        quota_bucket="openai",
        prefer_native=True,
        fallback_model=FALLBACK_SLOT_MODELS["codex"],
        readonly_capable=True,
    ),
    "claude": SlotRule(
        slot="claude",
        cli="claude",
        tier="high",
        family="claude",
        quota_bucket="anthropic",
        prefer_native=True,
        fallback_model=FALLBACK_SLOT_MODELS["claude"],
        readonly_capable=True,
    ),
    "agy": SlotRule(
        slot="agy",
        cli="agy",
        tier="high",
        family="gemini",
        quota_bucket="google-agy",
        include_patterns=("*gemini*",),
        subfamilies=("neon", "hydrogen", "carbon"),
        effort_preference=("xhigh", "high", "medium", "low"),
        prefer_native=True,
        fallback_model=FALLBACK_SLOT_MODELS["agy"],
        readonly_capable=True,
    ),
    "cursor-high": SlotRule(
        slot="cursor-high",
        cli="cursor-agent",
        tier="high",
        family="claude",
        quota_bucket="cursor",
        include_patterns=("claude-*opus*",),
        subfamilies=("opus",),
        effort_preference=("high", "xhigh", "max", "medium"),
        thinking_preference="prefer",
        fast_preference="avoid",
        prefer_native=False,
        fallback_model=FALLBACK_SLOT_MODELS["cursor-high"],
        readonly_capable=True,
    ),
    "grok": SlotRule(
        slot="grok",
        cli="grok",
        tier="mid",
        family="grok",
        quota_bucket="xai-grok",
        # Candidate validation checks the family and context even for IDs without a window suffix.
        exclude_patterns=("*fast*", "*auto*", "*composer*", "*/cursor/*", "cursor/*", "*/group/*", "group/*"),
        effort_preference=(GROK_CLI_DEFAULT_EFFORT, "high", "medium", "low"),
        fast_preference="avoid",
        prefer_native=False,
        fallback_model=GROK_CLI_FALLBACK_MODEL,
        readonly_capable=False,
    ),
    "cursor-mid": SlotRule(
        slot="cursor-mid",
        cli="cursor-agent",
        tier="mid",
        family="grok",
        quota_bucket="cursor",
        include_patterns=("*grok-4.7@500k*", "*grok*"),
        effort_preference=("xhigh", "high", "max", "medium"),
        thinking_preference="neutral",
        fast_preference="avoid",
        prefer_native=False,
        fallback_model=FALLBACK_SLOT_MODELS["cursor-mid"],
        readonly_capable=True,
    ),
    "cursor-sonnet": SlotRule(
        slot="cursor-sonnet",
        cli="cursor-agent",
        tier="mid",
        family="claude",
        quota_bucket="cursor",
        include_patterns=("claude-*sonnet*",),
        subfamilies=("sonnet",),
        effort_preference=("high", "xhigh", "max", "medium"),
        thinking_preference="prefer",
        fast_preference="avoid",
        prefer_native=False,
        fallback_model=FALLBACK_SLOT_MODELS["cursor-sonnet"],
        readonly_capable=True,
    ),
    "omp": SlotRule(
        slot="omp",
        cli="omp",
        tier="low",
        family="grok",
        quota_bucket="xai-grok",
        include_patterns=("*grok*",),
        effort_preference=("high", "xhigh", "medium"),
        thinking_preference="neutral",
        fast_preference="prefer",
        prefer_native=False,
        fallback_model=FALLBACK_SLOT_MODELS["omp"],
        readonly_capable=False,
    ),
    "omp-glm": SlotRule(
        slot="omp-glm",
        cli="omp",
        tier="low",
        family="glm",
        quota_bucket="zai-glm",
        include_patterns=("*glm*",),
        exclude_patterns=(*DEFAULT_EXCLUDE_PATTERNS, "*flash*", "*air*", "*turbo*", "*glm-*v*"),
        effort_preference=("high", "max", "medium"),
        thinking_preference="neutral",
        fast_preference="neutral",
        prefer_native=False,
        fallback_model=FALLBACK_SLOT_MODELS["omp-glm"],
        readonly_capable=False,
    ),
    "cursor-low": SlotRule(
        slot="cursor-low",
        cli="cursor-agent",
        tier="low",
        family="grok",
        quota_bucket="cursor",
        include_patterns=("*grok*",),
        effort_preference=("medium", "low", "high"),
        thinking_preference="neutral",
        fast_preference="prefer",
        prefer_native=False,
        fallback_model=FALLBACK_SLOT_MODELS["cursor-low"],
        readonly_capable=True,
    ),
    "cursor-glm": SlotRule(
        slot="cursor-glm",
        cli="cursor-agent",
        tier="low",
        family="glm",
        quota_bucket="cursor",
        include_patterns=("*glm*",),
        effort_preference=("high", "max", "medium", "xhigh"),
        thinking_preference="neutral",
        fast_preference="neutral",
        prefer_native=False,
        fallback_model=FALLBACK_SLOT_MODELS["cursor-glm"],
        readonly_capable=True,
    ),
}


# ---------------------------------------------------------------------------
# Normalization, Family Detection, Version Extraction & Attribute Parsing
# ---------------------------------------------------------------------------


def _parse_iso_utc(value: str) -> float | None:
    text = (value or "").strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            dt = datetime.fromisoformat(text[:-1] + "+00:00")
        else:
            dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def _normalize_cli_name(cli: str) -> str:
    return canonical_cli_name(cli)


def canonical_slot(slot: str) -> str:
    """Resolve legacy or shorthand slot aliases (e.g. `glm-5.3` -> `omp-glm`)."""
    low = (slot or "").strip().lower()
    return SLOT_ALIASES.get(low, low)


def strip_ansi_and_invisibles(text: str) -> str:
    """Strip ANSI escape sequences and zero-width invisible characters."""
    cleaned = _ANSI_RE.sub("", text or "")
    return _INVISIBLE_RE.sub("", cleaned)


def _parse_context_unit(amount_str: str, unit: str) -> int | None:
    try:
        val = float(amount_str)
    except ValueError:
        return None
    if val <= 0:
        return None
    u = unit.lower()
    if u == "m":
        return int(round(val * 1_000_000))
    if u == "k":
        return int(round(val * 1_000))
    return int(round(val))


def _parse_context_value(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        try:
            return _safe_opt_int(round(raw), positive_only=True)
        except (ValueError, OverflowError):
            return None
    text = str(raw).strip()
    if not text:
        return None
    if text.isdecimal():
        return _safe_opt_int(text, positive_only=True)
    cm = _INLINE_CTX_RE.search(text)
    if cm:
        return _parse_context_unit(cm.group(1), cm.group(2))
    return None


_BARE_BRACKET_CTX_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*([kKmM])$")


def _parse_bracket_overrides(model_id: str) -> tuple[str, dict[str, str]]:
    """Strip optional `[k=v,...]` or `[1M]`/`[500k]` overrides from model_id and return parsed key-values."""
    overrides: dict[str, str] = {}
    matched = False
    for match in _BRACKET_RE.finditer(model_id):
        matched = True
        inner = match.group(1).strip()
        if not inner:
            continue
        for item in inner.split(","):
            tok = item.strip()
            if not tok:
                continue
            k, sep, v = tok.partition("=")
            if sep and k.strip():
                overrides[k.strip().lower()] = v.strip().lower()
            else:
                bm = _BARE_BRACKET_CTX_RE.match(tok)
                if bm:
                    overrides.setdefault("context", f"{bm.group(1)}{bm.group(2).lower()}")
    if matched:
        stripped = _BRACKET_RE.sub("", model_id).strip()
        return stripped, overrides
    return model_id, overrides


def _split_model_parts(model_id: str) -> tuple[str, str, int | None, dict[str, str]]:
    """Normalize a raw model_id into (provider, leaf, context_tokens, bracket_overrides)."""
    cleaned = strip_ansi_and_invisibles(model_id).strip()
    base, overrides = _parse_bracket_overrides(cleaned)
    ctx_tokens: int | None = None
    at_match = _AT_CTX_RE.search(base)
    if at_match:
        ctx_tokens = _parse_context_unit(at_match.group(1), at_match.group(2))
        base = base[: at_match.start()] + base[at_match.end() :]
        base = base.strip()
    if "/" in base:
        provider, leaf = base.rsplit("/", 1)
    else:
        provider, leaf = "", base
    return provider.strip(), leaf.strip(), ctx_tokens, overrides


def _provider_domain(model_id: str, provider: str = "") -> str:
    identifier_provider, _, _, _ = _split_model_parts(model_id)
    return (identifier_provider or provider).split("/", 1)[0].strip().lower()


def resolve_quota_bucket(
    cli: str,
    model_id: str = "",
    *,
    slot_rule: SlotRule | None = None,
    executor_meta: Mapping[str, Any] | None = None,
) -> str:
    """Resolve a billing bucket for a launch, including the outer OMP provider."""
    cli = _normalize_cli_name(cli)
    meta = executor_meta or {}
    if cli == "omp" and model_id:
        provider = _provider_domain(model_id, str(meta.get("provider") or ""))
        if provider:
            return f"omp:{provider}"
        # Keep legacy buckets for unqualified selectors without provider attribution.
        return _OMP_FAMILY_QUOTAS.get(detect_model_family(model_id), "omp")
    if slot_rule is not None and slot_rule.quota_bucket:
        return slot_rule.quota_bucket
    return str(meta.get("quota_bucket") or _CLI_DEFAULT_QUOTAS.get(cli) or cli or "default")


def is_banned_cursor_model(model_id: str) -> bool:
    """Return True if a Cursor model ID matches policy-blocked `auto`/`composer*` patterns."""
    cleaned = strip_ansi_and_invisibles(model_id).strip().lower()
    _, leaf, _, _ = _split_model_parts(cleaned)
    leaf_low = leaf.lower()
    for pat in CURSOR_BANNED_PATTERNS:
        if cleaned == pat or leaf_low == pat or fnmatch.fnmatch(cleaned, pat) or fnmatch.fnmatch(leaf_low, pat):
            return True
    return False


def is_disallowed_grok_model(model_id: str, *, context_tokens: int | None = None) -> bool:
    """Check Grok CLI policy using the ID and any context window reported by the catalog."""
    cleaned = strip_ansi_and_invisibles(model_id or "").strip().lower()
    if not cleaned:
        return True
    if is_banned_cursor_model(cleaned):
        return True
    provider, leaf, ctx_from_at, overrides = _split_model_parts(cleaned)
    if _is_blocked_grok_provider(provider):
        return True
    if detect_model_family(cleaned) != "grok" or not re.match(r"^grok(?=$|[\d._-])", leaf):
        return True
    if re.search(r"(?:^|[._:-])(?:fast|auto|composer)(?=$|[\d._:-])", leaf):
        return True
    if _parse_bool_hint(overrides.get("fast")) is True:
        return True
    ctx = _parse_context_value(overrides.get("context") or overrides.get("context_window"))
    ctx = ctx or context_tokens or ctx_from_at or _parse_context_value(leaf)
    return ctx is None or ctx < 500_000


def _is_blocked_grok_provider(provider: str) -> bool:
    return any(part.strip().lower() in {"cursor", "group"} for part in provider.split("/"))


def _is_disallowed_catalog_grok_model(model: DiscoveredModel) -> bool:
    return (
        model.family.strip().lower() != "grok"
        or model.fast
        or _is_blocked_grok_provider(model.provider)
        or is_disallowed_grok_model(model.model_id, context_tokens=model.context_tokens)
    )


def detect_model_family(model_id: str) -> str:
    """Single-source-of-truth model family classifier (evaluates leaf before provider)."""
    if not model_id:
        return "unknown"
    _, leaf, _, _ = _split_model_parts(model_id)
    target = leaf.lower().split(":", 1)[0]
    if not target:
        return "unknown"
    for pattern, family in _FAMILY_PATTERNS:
        if pattern.search(target):
            return family
    return "unknown"


def extract_version(model_id: str) -> tuple[int, int, int]:
    """Extract normalized `(major, minor, patch)` semver tuple from a model ID."""
    if not model_id:
        return (0, 0, 0)
    _, leaf, _, _ = _split_model_parts(model_id)
    cleaned = leaf.lower().split(":", 1)[0]
    if not cleaned:
        return (0, 0, 0)

    # Iteratively strip non-version noise tokens (dates, context sizes, param counts, modifiers).
    for _ in range(3):
        prev = cleaned
        for pat in _VERSION_NOISE_PATTERNS:
            cleaned = pat.sub("-", cleaned)
        cleaned = re.sub(r"[-_]{2,}", "-", cleaned).strip("-_")
        if cleaned == prev:
            break

    # 1. Dotted version: 5.6, 6.2, 4.7, 5.3.1
    m = _VER_DOTTED_RE.search(cleaned)
    if m:
        parts = [int(p) for p in m.group(1).split(".")]
        return (
            parts[0],
            parts[1] if len(parts) > 1 else 0,
            parts[2] if len(parts) > 2 else 0,
        )

    # 2. Point-letter version: 5p3, 5p3p1 (e.g. glm-5p3-max)
    m = _VER_POINT_RE.search(cleaned)
    if m:
        return (int(m.group(1)), int(m.group(2)), int(m.group(3)) if m.group(3) else 0)

    # 3. Hyphenated major-minor: claude-opus-5-5, claude-opus-4-8, grok-4-7
    m = _VER_HYPHEN_RE.search(cleaned)
    if m:
        return (int(m.group(1)), int(m.group(2)), 0)

    # 3. Compact vXY: deepseek-v41
    m = _VER_COMPACT_VXY_RE.search(cleaned)
    if m:
        return (int(m.group(1)), int(m.group(2)), 0)

    # 4. Single major: claude-opus-5, kimi-k3, o3, gemini-4, glm-5
    m = _VER_SINGLE_RE.search(cleaned)
    if m:
        return (int(m.group(1)), 0, 0)

    # 5. Glued family + major: qwen3, llama4
    m = _VER_GLUED_FAMILY_RE.search(cleaned)
    if m:
        return (int(m.group(1)), 0, 0)

    return (0, 0, 0)


def _extract_subfamily(leaf_lower: str, display_lower: str, family: str) -> str:
    if family == "glm" and re.search(r"glm[-_]?\d+(?:\.\d+)?v(?=$|[-_])", leaf_lower):
        return "vision"
    candidates = _SUBFAMILY_TOKENS_BY_FAMILY.get(family, ())
    for tok in candidates:
        if re.search(rf"(?:^|[._-]){re.escape(tok)}(?=$|[\d._-])", leaf_lower):
            return tok
    for tok in candidates:
        if re.search(rf"\b{re.escape(tok)}\b", display_lower):
            return tok
    return ""


def _extract_effort(leaf_lower: str, display_lower: str, overrides: Mapping[str, str]) -> str:
    if "effort" in overrides and overrides["effort"]:
        raw = overrides["effort"].replace("-", "").replace("_", "")
        return "xhigh" if raw in ("xhigh", "extrahigh") else overrides["effort"]
    for pat, level in _EFFORT_LEAF_PATTERNS:
        if pat.search(leaf_lower):
            return level
    for pat, level in _EFFORT_DISPLAY_PATTERNS:
        if pat.search(display_lower):
            return level
    return ""


def _parse_bool_hint(val: Any) -> bool | None:
    if isinstance(val, bool):
        return val
    if isinstance(val, (list, tuple, set)):
        return bool(val)
    if isinstance(val, str):
        low = val.strip().lower()
        if low in ("1", "true", "yes", "on"):
            return True
        if low in ("0", "false", "no", "off", "none", "-"):
            return False
    return None


def parse_model_attributes(
    cli: str,
    model_id: str,
    display_name: str = "",
    **extra: Any,
) -> DiscoveredModel:
    """Parse a CLI model ID and optional display name into a structured DiscoveredModel."""
    clean_cli = _normalize_cli_name(cli)
    clean_id = strip_ansi_and_invisibles(model_id).strip()
    clean_display = re.sub(r"\s+", " ", strip_ansi_and_invisibles(display_name)).strip()
    provider_from_id, leaf, ctx_from_at, overrides = _split_model_parts(clean_id)
    leaf_low = leaf.lower()
    display_low = clean_display.lower()

    family = str(extra.get("family") or "").strip().lower() or detect_model_family(clean_id)
    subfamily = str(extra.get("subfamily") or "").strip().lower() or _extract_subfamily(
        leaf_low, display_low, family
    )

    if "version" in extra and extra["version"] is not None:
        raw_v = extra["version"]
        version = tuple(int(x) for x in raw_v)
    else:
        version = extract_version(clean_id)

    effort = str(extra.get("effort") or "").strip().lower() or _extract_effort(
        leaf_low, display_low, overrides
    )

    # Thinking detection
    thinking_override = _parse_bool_hint(extra.get("thinking"))
    if thinking_override is None and "reasoning" in extra:
        thinking_override = _parse_bool_hint(extra.get("reasoning"))
    if thinking_override is None and "thinking" in overrides:
        thinking_override = _parse_bool_hint(overrides.get("thinking"))
    if thinking_override is not None:
        thinking = thinking_override
    else:
        thinking = bool(
            re.search(r"(?:^|[._-])(?:thinking|think)(?=$|[._-])", leaf_low)
            or re.search(r"\bthinking\b", display_low)
        )

    # Fast detection
    fast_override = _parse_bool_hint(extra.get("fast"))
    if fast_override is None and "fast" in overrides:
        fast_override = _parse_bool_hint(overrides.get("fast"))
    if fast_override is not None:
        fast = fast_override
    else:
        fast = bool(
            re.search(r"(?:^|[._-])fast(?=$|[._-])", leaf_low)
            or re.search(r"\bfast\b", display_low)
        )

    # Context window detection
    context_tokens: int | None = _parse_context_value(extra.get("context_tokens"))
    if context_tokens is None and "context_window" in extra:
        context_tokens = _parse_context_value(extra.get("context_window"))
    if context_tokens is None:
        context_tokens = _parse_context_value(overrides.get("context") or overrides.get("context_window"))
    if context_tokens is None and ctx_from_at is not None:
        context_tokens = ctx_from_at
    if context_tokens is None:
        cm = _INLINE_CTX_RE.search(leaf_low)
        if cm:
            context_tokens = _parse_context_unit(cm.group(1), cm.group(2))
    if context_tokens is None and display_low:
        cm = _INLINE_CTX_RE.search(display_low)
        if cm:
            context_tokens = _parse_context_unit(cm.group(1), cm.group(2))

    # NO ZDR detection
    if "no_zdr" in extra and extra["no_zdr"] is not None:
        no_zdr = bool(extra["no_zdr"])
    else:
        no_zdr = bool(re.search(r"\bno[\s_-]?zdr\b", f"{clean_id} {clean_display}", re.I))

    # Default flag detection
    if "is_default" in extra and extra["is_default"] is not None:
        is_default = bool(extra["is_default"])
    else:
        is_default = bool(re.search(r"\((?:[^)]*\bdefault\b[^)]*)\)", clean_display, re.I))

    provider = str(extra.get("provider") or "").strip() or provider_from_id
    source = str(extra.get("source") or "cli").strip() or "cli"
    supported_efforts = _normalize_str_tuple(extra.get("supported_efforts"), effort=True)
    default_effort = _normalize_effort_label(extra.get("default_effort"))
    modalities = _normalize_str_tuple(extra.get("modalities"), lower=True)
    visibility = str(extra.get("visibility") or "list").strip().lower() or "list"
    priority = _safe_opt_int(extra.get("priority"))
    upgrade_to = str(extra.get("upgrade_to") or "").strip()
    retirement_at = str(extra.get("retirement_at") or "").strip()
    max_context_tokens = _parse_context_value(
        extra.get("max_context_tokens", extra.get("max_context_window"))
    )

    return DiscoveredModel(
        cli=clean_cli,
        model_id=clean_id,
        display_name=clean_display,
        family=family,
        subfamily=subfamily,
        version=version,
        effort=effort,
        thinking=thinking,
        fast=fast,
        context_tokens=context_tokens,
        provider=provider,
        is_default=is_default,
        no_zdr=no_zdr,
        source=source,
        supported_efforts=supported_efforts,
        default_effort=default_effort,
        modalities=modalities,
        visibility=visibility,
        priority=priority,
        upgrade_to=upgrade_to,
        retirement_at=retirement_at,
        max_context_tokens=max_context_tokens,
    )


# ---------------------------------------------------------------------------
# Verified CLI Discovery Parsers
# ---------------------------------------------------------------------------


def _dedupe_models(models: list[DiscoveredModel], default_model: str) -> tuple[list[DiscoveredModel], str]:
    """Deduplicate models by model_id while preserving order and propagating metadata."""
    by_id: dict[str, DiscoveredModel] = {}
    ordered: list[DiscoveredModel] = []
    for m in models:
        if not m.model_id:
            continue
        existing = by_id.get(m.model_id)
        if existing is None:
            by_id[m.model_id] = m
            ordered.append(m)
        else:
            if m.is_default:
                existing.is_default = True
            if not existing.display_name and m.display_name:
                existing.display_name = m.display_name
            if not existing.effort and m.effort:
                existing.effort = m.effort
            if not existing.supported_efforts and m.supported_efforts:
                existing.supported_efforts = m.supported_efforts
            if not existing.default_effort and m.default_effort:
                existing.default_effort = m.default_effort
            if not existing.modalities and m.modalities:
                existing.modalities = m.modalities
            if existing.priority is None and m.priority is not None:
                existing.priority = m.priority
            if not existing.upgrade_to and m.upgrade_to:
                existing.upgrade_to = m.upgrade_to
            if not existing.retirement_at and m.retirement_at:
                existing.retirement_at = m.retirement_at
            if existing.context_tokens is None and m.context_tokens is not None:
                existing.context_tokens = m.context_tokens
            if m.cli == "grok" and m.fast:
                existing.fast = True
            if existing.max_context_tokens is None and m.max_context_tokens is not None:
                existing.max_context_tokens = m.max_context_tokens
            if existing.family == "unknown" and m.family != "unknown":
                existing.family = m.family
    if default_model:
        if default_model in by_id:
            by_id[default_model].is_default = True
        else:
            # Also allow case-insensitive match
            low = default_model.lower()
            matched = next((m for m in ordered if m.model_id.lower() == low), None)
            if matched is not None:
                matched.is_default = True
                default_model = matched.model_id
    elif ordered:
        for m in ordered:
            if m.is_default:
                default_model = m.model_id
                break
    return ordered, default_model


def _parse_bullet_line(line: str) -> tuple[str, bool, str] | None:
    """Parse `- <id>`, `* <id> (default)`, or `• <id>` bullet rows."""
    m = re.match(r"^\s*([-*•])\s+(\S+)(?:\s+(.*))?$", line)
    if not m:
        return None
    marker, token, tail = m.group(1), m.group(2).strip(), (m.group(3) or "").strip()
    if not _VALID_ID_RE.match(token):
        return None
    is_def = marker == "*" or bool(re.search(r"\bdefault\b", tail, re.I))
    return token, is_def, tail.removeprefix("- ").strip()


def parse_cursor_models(output: str, *, unified: bool = False) -> tuple[list[DiscoveredModel], str]:
    """Parse `cursor-agent --list-models` output for BOTH legacy and unified formats."""
    del unified  # Auto-accepts both legacy (`id - display`) and unified (`Default model:` + bullets).
    models: list[DiscoveredModel] = []
    default_model = ""

    for raw_line in (output or "").splitlines():
        line = strip_ansi_and_invisibles(raw_line).strip()
        if not line:
            continue
        low = line.lower()
        if low.startswith(("available models", "tip:", "loading ", "fetching ", "you are logged in")):
            continue
        if low.startswith("default model:"):
            dm_rest = line.split(":", 1)[1].strip()
            dm = dm_rest.split()[0] if dm_rest else ""
            if dm and _VALID_ID_RE.match(dm):
                default_model = dm
            continue

        bullet = _parse_bullet_line(line)
        if bullet is not None:
            mid, is_def, _ = bullet
            if is_def and not default_model:
                default_model = mid
            models.append(parse_model_attributes("cursor-agent", mid, is_default=is_def))
            continue

        if " - " in line:
            mid, display = line.split(" - ", 1)
            mid = mid.strip()
            display = display.strip()
            if mid and _VALID_ID_RE.match(mid):
                m = parse_model_attributes("cursor-agent", mid, display_name=display)
                if m.is_default and not default_model:
                    default_model = m.model_id
                models.append(m)

    if default_model and not any(m.model_id == default_model for m in models):
        models.insert(0, parse_model_attributes("cursor-agent", default_model, is_default=True))
    return _dedupe_models(models, default_model)


def parse_grok_models(output: str) -> tuple[list[DiscoveredModel], str]:
    """Parse `grok --list-models` output (`Default model:` + `- id` / `* id (default)`)."""
    models: list[DiscoveredModel] = []
    default_model = ""

    for raw_line in (output or "").splitlines():
        line = strip_ansi_and_invisibles(raw_line).strip()
        if not line:
            continue
        low = line.lower()
        if low.startswith(("available models", "you are logged in", "tip:", "fetching ", "loading ")):
            continue
        if low.startswith("default model:"):
            dm_rest = line.split(":", 1)[1].strip()
            dm = dm_rest.split()[0] if dm_rest else ""
            if dm and _VALID_ID_RE.match(dm):
                default_model = dm
            continue

        bullet = _parse_bullet_line(line)
        if bullet is not None:
            mid, is_def, display = bullet
            if is_def and not default_model:
                default_model = mid
            models.append(parse_model_attributes("grok", mid, display_name=display, is_default=is_def))
            continue

        if " - " in line:
            mid, display = line.split(" - ", 1)
            mid = mid.strip()
            if mid and _VALID_ID_RE.match(mid):
                m = parse_model_attributes("grok", mid, display_name=display.strip())
                if m.is_default and not default_model:
                    default_model = m.model_id
                models.append(m)

    if default_model and not any(m.model_id == default_model for m in models):
        models.insert(0, parse_model_attributes("grok", default_model, is_default=True))
    return _dedupe_models(models, default_model)


def parse_omp_models(output: str) -> tuple[list[DiscoveredModel], str]:
    """Parse `omp models --json` JSON output with text table (`omp models`) fallback."""
    cleaned = strip_ansi_and_invisibles(output or "").strip()
    if not cleaned:
        return [], ""

    # 1. Primary path: JSON output from `omp models --json`
    if cleaned.startswith(("{", "[")):
        try:
            payload = json.loads(cleaned)
        except ValueError:
            payload = None
        if isinstance(payload, (dict, list)):
            raw_list = payload.get("models") if isinstance(payload, dict) else payload
            default_model = ""
            if isinstance(payload, dict):
                default_model = str(
                    payload.get("defaultModel")
                    or payload.get("default_model")
                    or payload.get("default")
                    or ""
                ).strip()
            models: list[DiscoveredModel] = []
            if isinstance(raw_list, list):
                for item in raw_list:
                    if not isinstance(item, Mapping):
                        continue
                    provider = str(item.get("provider") or "").strip()
                    raw_id = str(item.get("id") or "").strip()
                    selector = str(item.get("selector") or "").strip()
                    if selector:
                        mid = selector
                    elif provider and raw_id and not raw_id.startswith(provider + "/"):
                        mid = f"{provider}/{raw_id}"
                    else:
                        mid = raw_id
                    if not mid:
                        continue
                    name = str(item.get("name") or "").strip()
                    ctx_tokens = _parse_context_value(item.get("contextWindow") or item.get("context_window"))
                    max_ctx_raw = item.get("maxContextWindow", item.get("max_context_window"))
                    max_ctx_tokens = _parse_context_value(max_ctx_raw)
                    thinking_field = item.get("thinking")
                    reasoning_field = item.get("reasoning")
                    has_thinking = bool(reasoning_field) or bool(
                        _parse_bool_hint(thinking_field)
                        if _parse_bool_hint(thinking_field) is not None
                        else thinking_field
                    )
                    supported_efforts = (
                        _normalize_str_tuple(thinking_field, effort=True)
                        if isinstance(thinking_field, (list, tuple))
                        else ()
                    )
                    modalities = _normalize_str_tuple(
                        item.get("input_modalities", item.get("modalities", item.get("input"))),
                        lower=True,
                    )
                    is_def = bool(item.get("default") or item.get("isDefault"))
                    if is_def and not default_model:
                        default_model = mid
                    models.append(
                        parse_model_attributes(
                            "omp",
                            mid,
                            display_name=name,
                            provider=provider,
                            context_tokens=ctx_tokens,
                            max_context_tokens=max_ctx_tokens,
                            thinking=has_thinking,
                            supported_efforts=supported_efforts,
                            modalities=modalities,
                            is_default=is_def,
                        )
                    )
            return _dedupe_models(models, default_model)

    # 2. Fallback path: box-drawn table from `omp models`
    models = []
    current_provider = ""
    for raw_line in cleaned.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        sec = re.match(r"^([A-Za-z0-9._-]+)\s*\(\d+\)\s*$", line)
        if sec:
            current_provider = sec.group(1)
            continue
        if line[0] in ("┌", "├", "└", "─", "+"):
            continue
        if "│" in line or "|" in line:
            sep = "│" if "│" in line else "|"
            cols = [c.strip() for c in line.strip(sep).split(sep)]
            if not cols:
                continue
            first = cols[0]
            if not first or first.lower() in ("model", "id", "selector") or set(first) <= {"-", "─"}:
                continue
            if not _VALID_ID_RE.match(first):
                continue
            if current_provider and not first.startswith(current_provider + "/"):
                mid = f"{current_provider}/{first}"
            else:
                mid = first
            ctx_tokens: int | None = None
            if len(cols) >= 2 and cols[1] and cols[1] != "-":
                cm = _INLINE_CTX_RE.search(cols[1])
                if cm:
                    ctx_tokens = _parse_context_unit(cm.group(1), cm.group(2))
            thinking = False
            supported_efforts: tuple[str, ...] = ()
            if len(cols) >= 4:
                tcol = cols[3].strip().lower()
                thinking = tcol not in ("", "-", "no", "none", "false")
                if thinking and tcol not in ("yes", "true"):
                    supported_efforts = _normalize_str_tuple(tcol, effort=True)
            models.append(
                parse_model_attributes(
                    "omp",
                    mid,
                    provider=current_provider,
                    context_tokens=ctx_tokens,
                    thinking=thinking,
                    supported_efforts=supported_efforts,
                )
            )
    return _dedupe_models(models, "")


_AGY_NOISE_PREFIXES: tuple[str, ...] = (
    "fetching ",
    "loading ",
    "available models",
    "tip:",
    "usage:",
    "error:",
    "warning:",
    "note:",
    "you are ",
    "please ",
    "no models",
    "press ",
)
_AGY_HEADER_TOKENS = frozenset({"id", "model", "model_id", "models", "name", "slug", "available"})


def _looks_like_bare_model_id(token: str) -> bool:
    """Return True when a loose whitespace/bare token resembles a model ID rather than prose."""
    tok = (token or "").strip()
    if not tok or not _VALID_ID_RE.match(tok):
        return False
    low = tok.lower()
    if low in _AGY_HEADER_TOKENS or set(tok) <= {"-", "=", "_", "─"}:
        return False
    if tok.endswith((".", ":", ",")) or not tok[0].isalnum():
        return False
    if detect_model_family(tok) != "unknown":
        return True
    return any(ch in tok for ch in ("-", "_", "/", ".", ":", "@", "["))


def parse_agy_models(output: str, *, default_model: str = "") -> tuple[list[DiscoveredModel], str]:
    """Parse `agy models` stdout (TAB, >=2 spaces, single space, bullet, or bare IDs) and reconcile settings default."""
    models: list[DiscoveredModel] = []
    for raw_line in (output or "").splitlines():
        line = strip_ansi_and_invisibles(raw_line).strip()
        if not line:
            continue
        low = line.lower()
        if low.startswith(_AGY_NOISE_PREFIXES):
            continue
        if set(line) <= {"-", "=", "_", "─", " "}:
            continue

        mid = ""
        display = ""
        is_def_bullet = False

        if (bullet := _parse_bullet_line(line)) is not None:
            mid, is_def_bullet, _ = bullet
            if not _looks_like_bare_model_id(mid):
                continue
        elif (row := re.match(r"^(\S+)(\s+)(.+)$", line)) is not None:
            mid, separator, display = row.groups()
            if mid.lower() in _AGY_HEADER_TOKENS:
                continue
            if separator == " " and not _looks_like_bare_model_id(mid):
                continue
            display = display.removeprefix("- ").strip()
        else:
            if _looks_like_bare_model_id(line) or (
                line.lower() not in _AGY_HEADER_TOKENS and re.fullmatch(r"[a-z][a-z0-9]*", line)
            ):
                mid = line
            else:
                continue

        if mid and _VALID_ID_RE.match(mid):
            kwargs: dict[str, Any] = {"display_name": display}
            if is_def_bullet:
                kwargs["is_default"] = True
            models.append(parse_model_attributes("agy", mid, **kwargs))

    resolved_default = strip_ansi_and_invisibles(default_model).strip()
    if resolved_default:
        low_def = resolved_default.lower()
        for m in models:
            if m.model_id.lower() == low_def or (m.display_name and m.display_name.lower() == low_def):
                m.is_default = True
                resolved_default = m.model_id
                break
    return _dedupe_models(models, resolved_default)


def _parse_codex_toml(text: str, *, force_regex: bool = False) -> tuple[str, str]:
    """Extract top-level `(model, model_reasoning_effort)` from Codex config.toml."""
    if tomllib is not None and not force_regex:
        try:
            data = tomllib.loads(text)
            if isinstance(data, dict):
                model = str(data.get("model") or "").strip()
                effort = str(data.get("model_reasoning_effort") or "").strip().lower()
                return model, effort
        except ValueError:
            pass

    model = ""
    effort = ""
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("["):
            break  # Only inspect top-level keys before the first TOML section header
        m_mod = re.match(r'^model\s*=\s*["\']([^"\']+)["\']\s*$', line)
        if m_mod:
            model = m_mod.group(1).strip()
            continue
        m_eff = re.match(r'^model_reasoning_effort\s*=\s*["\']([^"\']+)["\']\s*$', line)
        if m_eff:
            effort = m_eff.group(1).strip().lower()
    return model, effort


def _resolve_codex_home(
    codex_home: Path | str | None = None,
    env: Mapping[str, str] | None = None,
) -> Path:
    if codex_home is not None:
        return Path(codex_home).expanduser()
    src_env = os.environ if env is None else env
    raw_codex = str(src_env.get("CODEX_HOME") or "").strip()
    if raw_codex:
        return Path(raw_codex).expanduser()
    if env is None or env is os.environ:
        return Path.home() / ".codex"
    raw_home = str(src_env.get("HOME") or "").strip()
    if raw_home:
        return Path(raw_home).expanduser() / ".codex"
    return Path(os.devnull) / ".codex"


def discover_codex_models_cache(
    codex_home: Path | str | None = None,
    env: Mapping[str, str] | None = None,
    *,
    cache_path: Path | str | None = None,
) -> list[DiscoveredModel]:
    """Read-only parse `${CODEX_HOME:-~/.codex}/models_cache.json` without retaining long prose."""
    if cache_path is not None:
        path = Path(cache_path).expanduser()
    else:
        path = _resolve_codex_home(codex_home=codex_home, env=env) / "models_cache.json"

    try:
        payload = json.loads(path.read_text(encoding="utf-8", errors="replace"))
    except (OSError, ValueError):
        return []

    if isinstance(payload, Mapping):
        raw_models = payload.get("models")
    elif isinstance(payload, list):
        raw_models = payload
    else:
        return []

    if not isinstance(raw_models, list):
        return []

    models: list[DiscoveredModel] = []
    for item in raw_models:
        if not isinstance(item, Mapping):
            continue
        slug = str(item.get("slug") or "").strip()
        if not slug:
            continue
        display_name = str(item.get("display_name") or "").strip()
        visibility = str(item.get("visibility") or "list").strip().lower() or "list"
        priority = _safe_opt_int(item.get("priority"))
        context_window = _parse_context_value(item.get("context_window"))
        max_context_window = _parse_context_value(item.get("max_context_window"))
        default_effort = _normalize_effort_label(item.get("default_reasoning_level"))
        supported_efforts = _normalize_str_tuple(
            item.get("supported_reasoning_levels"),
            effort=True,
        )
        modalities = _normalize_str_tuple(item.get("input_modalities"), lower=True)

        upgrade_to = ""
        retirement_at = ""
        raw_upgrade = item.get("upgrade")
        if isinstance(raw_upgrade, Mapping):
            upgrade_to = str(raw_upgrade.get("model") or raw_upgrade.get("slug") or "").strip()
            retirement_at = str(raw_upgrade.get("retirement_at") or "").strip()
        elif isinstance(raw_upgrade, str) and raw_upgrade.strip():
            upgrade_to = raw_upgrade.strip()
        if not upgrade_to:
            raw_uinfo = item.get("upgrade_info")
            if isinstance(raw_uinfo, Mapping):
                upgrade_to = str(raw_uinfo.get("model") or raw_uinfo.get("slug") or "").strip()
                if not retirement_at:
                    retirement_at = str(raw_uinfo.get("retirement_at") or "").strip()
        if not retirement_at and item.get("retirement_at"):
            retirement_at = str(item.get("retirement_at") or "").strip()

        models.append(
            parse_model_attributes(
                "codex",
                slug,
                display_name=display_name,
                effort=default_effort,
                context_tokens=context_window,
                max_context_tokens=max_context_window,
                supported_efforts=supported_efforts,
                default_effort=default_effort,
                modalities=modalities,
                visibility=visibility,
                priority=priority,
                upgrade_to=upgrade_to,
                retirement_at=retirement_at,
                source="models_cache",
            )
        )
    deduped, _ = _dedupe_models(models, "")
    return deduped


def discover_codex_config(
    *,
    codex_home: Path | str | None = None,
    config_path: Path | str | None = None,
    cache_path: Path | str | None = None,
    env: Mapping[str, str] | None = None,
    include_cache: bool = True,
) -> tuple[list[DiscoveredModel], str]:
    """Read `${CODEX_HOME:-~/.codex}/config.toml` and merge with `models_cache.json` when available."""
    if config_path is not None:
        path = Path(config_path).expanduser()
        resolved_cache = (
            Path(cache_path).expanduser()
            if cache_path is not None
            else (
                Path(codex_home).expanduser() / "models_cache.json"
                if codex_home is not None
                else path.parent / "models_cache.json"
            )
        )
    else:
        base = _resolve_codex_home(codex_home=codex_home, env=env)
        path = base / "config.toml"
        resolved_cache = Path(cache_path).expanduser() if cache_path is not None else (base / "models_cache.json")

    cache_models = (
        discover_codex_models_cache(cache_path=resolved_cache)
        if include_cache
        else []
    )

    config_model = ""
    config_effort = ""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
        config_model, config_effort = _parse_codex_toml(text)
    except OSError:
        pass

    if not cache_models:
        if not config_model:
            return [], ""
        discovered = parse_model_attributes(
            "codex",
            config_model,
            effort=config_effort,
            is_default=True,
            source="config",
        )
        return [discovered], config_model

    merged = list(cache_models)
    default_model = ""
    if config_model:
        low_cfg = config_model.lower()
        matched = next((m for m in merged if m.model_id.lower() == low_cfg), None)
        if matched is not None:
            matched.is_default = True
            matched.source = "config"
            if config_effort:
                matched.effort = _normalize_effort_label(config_effort)
            default_model = matched.model_id
        else:
            merged.insert(
                0,
                parse_model_attributes(
                    "codex",
                    config_model,
                    effort=config_effort,
                    is_default=True,
                    source="config",
                ),
            )
            default_model = config_model
    return _dedupe_models(merged, default_model)


_CLAUDE_ALIAS_ENV_KEYS: dict[str, str] = {
    "opus": "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "sonnet": "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "haiku": "ANTHROPIC_DEFAULT_HAIKU_MODEL",
    "fable": "ANTHROPIC_DEFAULT_FABLE_MODEL",
}
_CLAUDE_EXTRA_ENV_KEYS: tuple[str, ...] = (
    "ANTHROPIC_REASONING_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
    "CLAUDE_CODE_SUBAGENT_MODEL",
)
_CLAUDE_JSONL_TAIL_BYTES = 65536


def _read_json_dict(path: Path) -> dict[str, Any]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8", errors="replace"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, ValueError):
        return {}


def _is_valid_claude_model_hint(model_id: str) -> bool:
    cleaned = strip_ansi_and_invisibles(model_id or "").strip()
    if not cleaned or cleaned.startswith("<") or cleaned.endswith(">"):
        return False
    return bool(_VALID_ID_RE.match(cleaned))


def _claude_rolling_alias(model_id: str) -> str:
    provider, leaf, _, _ = _split_model_parts(model_id.lower())
    return leaf if not provider and leaf in CLAUDE_ROLLING_ALIASES else ""


def _is_claude_proxy_url(base_url: str) -> bool:
    if not base_url:
        return False
    try:
        host = (urlsplit(base_url).hostname or "").rstrip(".")
    except ValueError:
        return True
    return host != "anthropic.com" and not host.endswith(".anthropic.com")


def _sample_claude_project_models(projects_dir: Path, *, max_files: int = 2) -> list[str]:
    """Read-only tail sample of the newest 1-2 `~/.claude/projects/**/*.jsonl` files for `message.model`."""
    if not projects_dir.is_dir():
        return []
    candidates: list[tuple[float, Path]] = []
    try:
        for path in projects_dir.rglob("*.jsonl"):
            try:
                if path.is_file():
                    candidates.append((path.stat().st_mtime, path))
            except OSError:
                continue
    except OSError:
        return []
    if not candidates:
        return []
    candidates.sort(key=lambda item: item[0], reverse=True)
    found: list[str] = []
    seen: set[str] = set()
    for _, jsonl_path in candidates[: max(1, int(max_files))]:
        try:
            with jsonl_path.open("rb") as fh:
                fh.seek(0, os.SEEK_END)
                size = fh.tell()
                start = max(0, size - _CLAUDE_JSONL_TAIL_BYTES)
                fh.seek(start)
                chunk = fh.read().decode("utf-8", errors="replace")
        except OSError:
            continue
        lines = chunk.splitlines()
        if start > 0 and lines:
            lines = lines[1:]  # Drop potentially truncated leading line
        for line in reversed(lines):
            text = line.strip()
            if not text or not text.startswith("{"):
                continue
            try:
                obj = json.loads(text)
            except ValueError:
                continue
            if not isinstance(obj, Mapping):
                continue
            msg = obj.get("message")
            raw_mid = ""
            if isinstance(msg, Mapping) and isinstance(msg.get("model"), str):
                raw_mid = msg["model"].strip()
            elif isinstance(obj.get("model"), str):
                raw_mid = obj["model"].strip()
            if raw_mid and _is_valid_claude_model_hint(raw_mid):
                key = raw_mid.lower()
                if key not in seen:
                    seen.add(key)
                    found.append(raw_mid)
    return found


def _read_claude_stats_cache_models(stats_path: Path) -> list[str]:
    """Read-only extract model hints from `~/.claude/stats-cache.json`."""
    raw = _read_json_dict(stats_path)
    if not raw:
        return []
    found: list[str] = []
    seen: set[str] = set()

    def _add(mid: Any) -> None:
        if not isinstance(mid, str):
            return
        text = mid.strip()
        if text and _is_valid_claude_model_hint(text):
            key = text.lower()
            if key not in seen:
                seen.add(key)
                found.append(text)

    model_usage = raw.get("modelUsage")
    if isinstance(model_usage, Mapping):
        for mid in model_usage.keys():
            _add(mid)
    daily = raw.get("dailyModelTokens")
    if isinstance(daily, list):
        for row in reversed(daily):
            if isinstance(row, Mapping) and isinstance(row.get("tokensByModel"), Mapping):
                for mid in row["tokensByModel"].keys():
                    _add(mid)
    raw_models = raw.get("models")
    if isinstance(raw_models, list):
        for item in raw_models:
            if isinstance(item, str):
                _add(item)
            elif isinstance(item, Mapping):
                _add(item.get("id") or item.get("model"))
    return found


def extra_args_model_override_reason(
    cli: str,
    args: Sequence[str] | None,
    *,
    model_flag: str = "",
) -> str:
    """Return a non-empty block reason when `extra_args`/`headless_args` tries to smuggle a model override."""
    return executor_manifest.argv_model_override_reason(cli, args, model_flag=model_flag)


def executor_args_model_override_reason(
    cli: str,
    executor_meta: Mapping[str, Any] | None,
    *,
    config: Mapping[str, Any] | None = None,
    hflow_home: Path | None = None,
) -> str:
    """Validate executor `headless_args`, `extra_args`, and manifest argv in actual execution order."""
    meta = executor_meta or {}
    model_flag = str(meta.get("model_flag") or "")
    extra = list(meta.get("extra_args") or ())
    headless = list(meta.get("headless_args") or ())
    candidates: list[tuple[list[str], str]] = [
        ([*headless, *extra], "headless_args/extra_args"),
        (extra, "extra_args"),
    ]
    manifest = executor_manifest.get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    if manifest is not None:
        if manifest.argv.headless:
            candidates.append(([*manifest.argv.headless, *extra], "argv.headless/extra_args"))
        if manifest.argv.readonly:
            candidates.append(([*manifest.argv.readonly, *extra], "argv.readonly/extra_args"))
        if manifest.argv.interactive:
            candidates.append(([*manifest.argv.interactive, *extra], "argv.interactive/extra_args"))
        effort_flag = str(manifest.argv.effort_flag or "").strip()
        effort_map = manifest.effort_map if isinstance(manifest.effort_map, Mapping) else {}
        effort_default = str(effort_map.get("default") or "").strip()
        if effort_flag:
            candidates.append(([effort_flag, effort_default or "x"], "argv.effort_flag"))
        cfg_flag = str(effort_map.get("config_flag") or "").strip()
        cfg_key = str(effort_map.get("config_key") or "").strip()
        if cfg_key and re.match(r"""^['"]?model['"]?$""", cfg_key, re.IGNORECASE):
            return (
                f"Executor '{executor_manifest.canonical_cli_name(cli) or cli}' effort_map.config_key "
                "cannot override 'model'; configure model_stack pins/slots instead"
            )
        if cfg_flag:
            candidates.append(([cfg_flag, f"{cfg_key or 'effort'}=x"], "effort_map.config_flag"))
        raw_aliases = effort_map.get("aliases")
        if isinstance(raw_aliases, Mapping):
            for alias_target in raw_aliases.values():
                if isinstance(alias_target, str) and alias_target.strip():
                    candidates.append(([alias_target.strip(), "x"], "effort_map.aliases"))
    for arg_list, label in candidates:
        if reason := executor_manifest.argv_model_override_reason(
            cli, arg_list, model_flag=model_flag, field_label=label,
        ):
            return reason
    return ""


def _entry_default_came_from_live_config(
    entry: CliCatalogEntry | None,
    cli: str,
    *,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Return True when a cached Claude/Codex `default_model` originated from live config/env discovery."""
    if entry is None:
        return False
    dmid = (entry.default_model or next((m.model_id for m in entry.models if m.is_default), "")).strip().lower()
    if not dmid:
        return False
    valid_sources = ("config", "config_alias", "models_cache") if cli == "codex" else ("config", "config_alias")
    for m in entry.models:
        if m.model_id.strip().lower() == dmid and m.source in valid_sources:
            return True
    return False


def claude_default_and_aliases(
    *,
    env: Mapping[str, str] | None = None,
    claude_home: Path | str | None = None,
    settings_path: Path | str | None = None,
) -> tuple[str, dict[str, str]]:
    """Resolve Claude's configured default model and rolling alias targets from settings + env."""
    src_env = os.environ if env is None else env
    if settings_path is not None:
        primary_path = Path(settings_path).expanduser()
        claude_dir = Path(claude_home).expanduser() if claude_home is not None else primary_path.parent
    elif claude_home is not None:
        claude_dir = Path(claude_home).expanduser()
        primary_path = claude_dir / "settings.json"
    else:
        raw_dir = str(src_env.get("CLAUDE_CONFIG_DIR") or "").strip()
        raw_home = str(src_env.get("HOME") or "").strip()
        if raw_dir:
            claude_dir = Path(raw_dir).expanduser()
        elif env is None or env is os.environ:
            claude_dir = Path.home() / ".claude"
        elif raw_home:
            claude_dir = Path(raw_home).expanduser() / ".claude"
        else:
            claude_dir = None
        primary_path = (claude_dir / "settings.json") if claude_dir is not None else None

    base_settings = _read_json_dict(primary_path) if primary_path is not None else {}
    local_path = (claude_dir / "settings.local.json") if claude_dir is not None else None
    local_settings = (
        _read_json_dict(local_path)
        if local_path is not None and local_path != primary_path
        else {}
    )
    base_env = base_settings.get("env") if isinstance(base_settings.get("env"), Mapping) else {}
    local_env = local_settings.get("env") if isinstance(local_settings.get("env"), Mapping) else {}
    merged_env: dict[str, str] = {}
    for block in (base_env, local_env):
        for k, v in block.items():
            if isinstance(v, str) and v.strip():
                merged_env[str(k)] = v.strip()
    for key in ("ANTHROPIC_MODEL", *_CLAUDE_ALIAS_ENV_KEYS.values(), *_CLAUDE_EXTRA_ENV_KEYS):
        val = str(src_env.get(key) or "").strip()
        if val:
            merged_env[key] = val

    def _clean_str(val: Any) -> str:
        return val.strip() if isinstance(val, str) and val.strip() else ""

    default_model = (
        _clean_str(src_env.get("ANTHROPIC_MODEL"))
        or _clean_str(local_settings.get("model"))
        or _clean_str(local_env.get("ANTHROPIC_MODEL"))
        or _clean_str(base_settings.get("model"))
        or _clean_str(base_env.get("ANTHROPIC_MODEL"))
    )
    alias_targets: dict[str, str] = {}
    for alias, env_key in _CLAUDE_ALIAS_ENV_KEYS.items():
        target = merged_env.get(env_key, "")
        if target:
            alias_targets[alias] = target
    if merged_env.get("ANTHROPIC_SMALL_FAST_MODEL"):
        alias_targets.setdefault("haiku", merged_env["ANTHROPIC_SMALL_FAST_MODEL"])
    return default_model, alias_targets


def claude_alias_targets(
    *,
    env: Mapping[str, str] | None = None,
    claude_home: Path | str | None = None,
    settings_path: Path | str | None = None,
) -> dict[str, str]:
    """Resolve Claude rolling alias (`sonnet`/`opus`/`haiku`) target model IDs from settings + env."""
    _, alias_targets = claude_default_and_aliases(
        env=env, claude_home=claude_home, settings_path=settings_path,
    )
    return alias_targets


def discover_claude_config(
    *,
    claude_home: Path | str | None = None,
    settings_path: Path | str | None = None,
    env: Mapping[str, str] | None = None,
    include_history: bool = True,
) -> tuple[list[DiscoveredModel], str]:
    """Read-only multi-source Claude Code discovery (settings, settings.local, env, projects/*.jsonl, stats-cache)."""
    src_env = os.environ if env is None else env
    if settings_path is not None:
        primary_path = Path(settings_path).expanduser()
        claude_dir = Path(claude_home).expanduser() if claude_home is not None else primary_path.parent
    elif claude_home is not None:
        claude_dir = Path(claude_home).expanduser()
        primary_path = claude_dir / "settings.json"
    else:
        raw_dir = str(src_env.get("CLAUDE_CONFIG_DIR") or "").strip()
        raw_home = str(src_env.get("HOME") or "").strip()
        if raw_dir:
            claude_dir = Path(raw_dir).expanduser()
        elif env is None or env is os.environ:
            claude_dir = Path.home() / ".claude"
        elif raw_home:
            claude_dir = Path(raw_home).expanduser() / ".claude"
        else:
            # Explicit env mappings without HOME/CLAUDE_CONFIG_DIR must not
            # expand "~" against the process home and leak host Claude settings.
            claude_dir = None
        primary_path = (claude_dir / "settings.json") if claude_dir is not None else None

    base_settings = _read_json_dict(primary_path) if primary_path is not None else {}
    local_path = (claude_dir / "settings.local.json") if claude_dir is not None else None
    local_settings = (
        _read_json_dict(local_path)
        if local_path is not None and local_path != primary_path
        else {}
    )

    base_env = base_settings.get("env") if isinstance(base_settings.get("env"), Mapping) else {}
    local_env = local_settings.get("env") if isinstance(local_settings.get("env"), Mapping) else {}

    merged_env: dict[str, str] = {}
    for block in (base_env, local_env):
        for k, v in block.items():
            if isinstance(v, str) and v.strip():
                merged_env[str(k)] = v.strip()

    tracked_env_keys = (
        "ANTHROPIC_MODEL",
        "ANTHROPIC_BASE_URL",
        *_CLAUDE_ALIAS_ENV_KEYS.values(),
        *_CLAUDE_EXTRA_ENV_KEYS,
    )
    for key in tracked_env_keys:
        val = str(src_env.get(key) or "").strip()
        if val:
            merged_env[key] = val

    def _clean_str(val: Any) -> str:
        return val.strip() if isinstance(val, str) and val.strip() else ""

    env_override_model = _clean_str(src_env.get("ANTHROPIC_MODEL"))
    local_top_model = _clean_str(local_settings.get("model"))
    local_env_model = _clean_str(local_env.get("ANTHROPIC_MODEL"))
    base_top_model = _clean_str(base_settings.get("model"))
    base_env_model = _clean_str(base_env.get("ANTHROPIC_MODEL"))
    default_model = (
        env_override_model
        or local_top_model
        or local_env_model
        or base_top_model
        or base_env_model
    )

    alias_targets: dict[str, str] = {}
    for alias, env_key in _CLAUDE_ALIAS_ENV_KEYS.items():
        target = merged_env.get(env_key, "")
        if target:
            alias_targets[alias] = target
    if merged_env.get("ANTHROPIC_SMALL_FAST_MODEL"):
        alias_targets.setdefault("haiku", merged_env["ANTHROPIC_SMALL_FAST_MODEL"])

    session_hints = (
        _sample_claude_project_models(claude_dir / "projects", max_files=2)
        if include_history and claude_dir is not None
        else []
    )
    stats_hints = (
        _read_claude_stats_cache_models(claude_dir / "stats-cache.json")
        if include_history and claude_dir is not None
        else []
    )

    is_proxy_base_url = _is_claude_proxy_url(merged_env.get("ANTHROPIC_BASE_URL", ""))

    # Determine proxy vs native family mapping for rolling aliases (prevents fake heterogeneity).
    default_proxy_family = ""
    if default_model:
        target = alias_targets.get(_claude_rolling_alias(default_model), default_model)
        cand_fam = detect_model_family(target)
        if cand_fam not in ("", "unknown", "claude"):
            default_proxy_family = cand_fam
    if not default_proxy_family and merged_env.get("ANTHROPIC_MODEL"):
        cand_fam = detect_model_family(merged_env["ANTHROPIC_MODEL"])
        if cand_fam not in ("", "unknown", "claude"):
            default_proxy_family = cand_fam
    if not default_proxy_family and is_proxy_base_url:
        all_mapped_families = {detect_model_family(target) for target in alias_targets.values()}
        if len(all_mapped_families) == 1:
            family = next(iter(all_mapped_families))
            if family not in ("", "unknown", "claude"):
                default_proxy_family = family
        if not all_mapped_families:
            for hint_mid in (*session_hints, *stats_hints):
                if _claude_rolling_alias(hint_mid):
                    continue
                hint_fam = detect_model_family(hint_mid)
                if hint_fam != "unknown":
                    default_proxy_family = hint_fam if hint_fam != "claude" else ""
                    break

    alias_resolved_meta: dict[str, tuple[str, str, tuple[int, ...] | None, int | None]] = {}
    for alias in CLAUDE_ROLLING_ALIASES:
        target = alias_targets.get(alias, "")
        if target:
            parsed_target = parse_model_attributes("claude", target)
            # Never borrow another alias's proxy family for an explicitly bound unrecognizable model.
            target_fam = parsed_target.family if parsed_target.family else "unknown"
            display = (
                f"Claude {alias.title()} -> {target} (proxy)"
                if target_fam != "claude"
                else f"Claude {alias.title()} -> {target} (alias)"
            )
            alias_resolved_meta[alias] = (target_fam, display, parsed_target.version, parsed_target.context_tokens)
        elif default_proxy_family:
            alias_resolved_meta[alias] = (
                default_proxy_family,
                f"Claude {alias.title()} ({default_proxy_family} proxy)",
                None,
                None,
            )
        else:
            alias_resolved_meta[alias] = ("claude", f"Claude {alias.title()} (alias)", None, None)

    def _parse_configured_model(model_id: str, source: str) -> DiscoveredModel:
        is_default = model_id.lower() == default_model.lower()
        alias = _claude_rolling_alias(model_id)
        if not alias:
            return parse_model_attributes("claude", model_id, is_default=is_default, source=source)
        family, display, version, context = alias_resolved_meta[alias]
        model = parse_model_attributes(
            "claude", model_id, display_name=display, family=family,
            is_default=is_default, source=source,
        )
        bound_target = alias_targets.get(alias, "")
        if bound_target and not model.provider:
            bound_prov = _provider_domain(bound_target, "")
            if bound_prov:
                model.provider = bound_prov
        if version and any(version):
            model.version = version
        if model.context_tokens is None:
            model.context_tokens = context
        return model

    default_alias = _claude_rolling_alias(default_model) if default_model else ""
    default_source = (
        "config_alias"
        if default_alias and (default_alias in alias_targets or bool(default_proxy_family))
        else "config"
    )
    models = [_parse_configured_model(default_model, default_source)] if default_model else []

    extra_config_models = [
        base_top_model,
        local_top_model,
        *(merged_env.get(key, "") for key in tracked_env_keys if key != "ANTHROPIC_BASE_URL"),
    ]
    for mid in extra_config_models:
        if _is_valid_claude_model_hint(mid) and mid.lower() not in alias_resolved_meta:
            models.append(_parse_configured_model(mid, "config"))

    for alias in CLAUDE_ROLLING_ALIASES:
        explicitly_bound = alias in alias_targets or bool(default_proxy_family)
        models.append(_parse_configured_model(alias, "config_alias" if explicitly_bound else "alias"))

    for hint_mid in session_hints:
        if hint_mid.lower() in alias_resolved_meta:
            continue
        models.append(_parse_configured_model(hint_mid, "session_log"))

    for hint_mid in stats_hints:
        if hint_mid.lower() in alias_resolved_meta:
            continue
        models.append(_parse_configured_model(hint_mid, "stats_cache"))

    return _dedupe_models(models, default_model)


def _read_agy_default_model(settings_path: Path | str | None = None) -> str:
    path = (
        Path(settings_path).expanduser()
        if settings_path is not None
        else (Path.home() / ".gemini" / "antigravity-cli" / "settings.json")
    )
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            val = raw.get("model")
            if isinstance(val, str) and val.strip():
                return val.strip()
    except (OSError, ValueError):
        pass
    return ""


def _decode_stream(data: Any) -> str:
    if data is None:
        return ""
    if isinstance(data, bytes):
        return data.decode("utf-8", errors="replace")
    return str(data)


def cli_probe_cache_path(home: Path | None = None) -> Path:
    """Return path to machine-local CLI probe TTL cache (`$HFLOW_HOME/cache/cli-probe-cache.json`)."""
    base = hflow_home() if home is None else Path(home).expanduser().resolve()
    return base / "cache" / "cli-probe-cache.json"


def clear_cli_probe_cache(*, home: Path | None = None, memory_only: bool = False) -> None:
    """Clear in-memory (and optionally on-disk) CLI probe cache entries."""
    target = str(cli_probe_cache_path(home)) if home is not None else None
    with _CLI_PROBE_LOCK:
        if target is None:
            _CLI_PROBE_MEM_CACHE.clear()
        else:
            for key in [k for k in _CLI_PROBE_MEM_CACHE if k[0] == target]:
                _CLI_PROBE_MEM_CACHE.pop(key, None)
    if not memory_only:
        path = cli_probe_cache_path(home)
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


def _cli_probe_binary_identity(binary: str) -> tuple[str, str, int]:
    """Return ``(invoked_path, resolved_target_path, file_mtime_ns)`` (``-1`` when absent on disk).

    Keeping both ``invoked_path`` and ``resolved_target_path`` prevents multi-call shims
    (e.g., Volta/asdf/mise symlinks pointing at one launcher binary) from colliding while
    invalidating whenever either the symlink target or the underlying executable changes.
    """
    raw = str(binary or "").strip()
    if not raw:
        return "", "", -1
    has_sep = os.sep in raw or (bool(os.altsep) and os.altsep in raw)
    candidate = raw if has_sep else (shutil.which(raw) or raw)
    invoked = os.path.abspath(candidate) if (os.sep in candidate or (bool(os.altsep) and os.altsep in candidate)) else candidate
    path = Path(invoked)
    try:
        resolved = str(path.resolve())
        mtime_ns = int(path.stat().st_mtime_ns)
        return invoked, resolved, mtime_ns
    except OSError:
        return invoked, invoked, -1


_CLI_PROBE_ENV_SCOPE_KEYS: tuple[str, ...] = (
    "HOME", "XDG_CONFIG_HOME", "CODEX_HOME", "CLAUDE_CONFIG_DIR",
    "OMP_CODING_AGENT_DIR", "OMP_HOME", "GROK_HOME", "CURSOR_CONFIG_DIR",
    "GEMINI_CLI_HOME", "HFLOW_SANDBOX_MODE",
)
_CLI_PROBE_MAX_MEM_ENTRIES = 256
_CLI_PROBE_MAX_STREAM_CHARS = 65536


_CLI_PROBE_PURE_ARGS = frozenset({"--help", "-h", "--version", "-V", "-v"})


def _cli_probe_env_scope(
    env: Mapping[str, str] | None,
    cmd_args: tuple[str, ...] = (),
    cache_scope: str = "",
) -> str:
    # Help/version probes depend only on the binary + explicit sandbox scope, not account HOME;
    # model-catalog probes (--list-models, etc.) are scoped by config/home env vars.
    if cmd_args and all(arg in _CLI_PROBE_PURE_ARGS for arg in cmd_args):
        scoped: dict[str, str] = {}
    else:
        src = env if env is not None else os.environ
        scoped = {key: str(src.get(key) or "") for key in _CLI_PROBE_ENV_SCOPE_KEYS}
    payload = json.dumps({"scope": str(cache_scope or ""), "env": scoped}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


def _cli_probe_path_hash(path_str: str) -> str:
    return hashlib.sha256(str(path_str or "").encode("utf-8")).hexdigest()[:24]


def _cli_probe_disk_key(
    invoked_binary: str,
    resolved_binary: str,
    mtime_ns: int,
    cmd_args: tuple[str, ...],
    *,
    env_scope: str = "",
) -> str:
    payload = json.dumps(
        [invoked_binary, resolved_binary, int(mtime_ns), list(cmd_args), str(env_scope or "")],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _mem_cache_put(mem_key: tuple[Any, ...], value: tuple[float, int, str, str]) -> None:
    if mem_key in _CLI_PROBE_MEM_CACHE:
        _CLI_PROBE_MEM_CACHE.pop(mem_key, None)
    elif len(_CLI_PROBE_MEM_CACHE) >= _CLI_PROBE_MAX_MEM_ENTRIES:
        _CLI_PROBE_MEM_CACHE.pop(next(iter(_CLI_PROBE_MEM_CACHE)), None)
    _CLI_PROBE_MEM_CACHE[mem_key] = value


def _read_cli_probe_disk_cache(path: Path) -> dict[str, dict[str, Any]]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(raw, Mapping):
        return {}
    entries = raw.get("entries")
    if not isinstance(entries, Mapping):
        return {}
    return {str(k): dict(v) for k, v in entries.items() if isinstance(v, Mapping)}


def _write_cli_probe_disk_entry(
    path: Path,
    *,
    disk_key: str,
    invoked_binary: str,
    resolved_binary: str,
    mtime_ns: int,
    cmd_args: tuple[str, ...],
    returncode: int,
    stdout: str,
    stderr: str,
    cached_at: float,
    ttl_secs: float,
    env_scope: str = "",
) -> None:
    """Atomically merge and persist one probe cache entry under a cross-process file lock."""
    try:
        import fcntl as _fcntl
    except ImportError:
        _fcntl = None

    # Avoid persisting oversized stdout/stderr (>64 KiB UTF-8) that could bloat disk cache or
    # truncate JSON/model lists on a cross-process cache hit; keep oversized streams memory-only.
    if (
        len(stdout.encode("utf-8")) > _CLI_PROBE_MAX_STREAM_CHARS
        or len(stderr.encode("utf-8")) > _CLI_PROBE_MAX_STREAM_CHARS
    ):
        return

    def _merge_and_write() -> None:
        entries = _read_cli_probe_disk_cache(path)
        pruned: dict[str, dict[str, Any]] = {}
        for key, entry in entries.items():
            try:
                entry_at = float(entry.get("cached_at", 0.0))
                entry_ttl = float(entry.get("ttl_secs", DEFAULT_CLI_PROBE_CACHE_TTL_SECS))
            except (TypeError, ValueError):
                continue
            if entry_ttl <= 0.0:
                continue
            # Keep fresher entries written by a concurrent process that finished later
            # (entry_at > cached_at) instead of dropping them as negative age.
            age = cached_at - entry_at
            if age < entry_ttl:
                pruned[key] = entry
        existing = pruned.get(disk_key)
        if existing is not None:
            try:
                existing_at = float(existing.get("cached_at", 0.0))
            except (TypeError, ValueError):
                existing_at = -1.0
            if existing_at > cached_at:
                _atomic_write_json(path, {
                    "schema_version": _CLI_PROBE_CACHE_SCHEMA_VERSION,
                    "entries": pruned,
                })
                return
        pruned[disk_key] = {
            "invoked_hash": _cli_probe_path_hash(invoked_binary),
            "binary_hash": _cli_probe_path_hash(resolved_binary),
            "env_scope": str(env_scope or ""),
            "mtime_ns": int(mtime_ns),
            "cmd_args": list(cmd_args),
            "returncode": int(returncode),
            "stdout": stdout,
            "stderr": stderr,
            "cached_at": float(cached_at),
            "ttl_secs": float(ttl_secs),
        }
        _atomic_write_json(path, {
            "schema_version": _CLI_PROBE_CACHE_SCHEMA_VERSION,
            "entries": pruned,
        })

    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = path.with_name(f"{path.name}.lock")
        if _fcntl is not None and not lock_path.is_symlink():
            with lock_path.open("a+", encoding="utf-8") as lock_fh:
                _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_EX)
                try:
                    _merge_and_write()
                finally:
                    _fcntl.flock(lock_fh.fileno(), _fcntl.LOCK_UN)
        else:
            _merge_and_write()
    except OSError:
        pass


def run_cached_cli_probe(
    binary: str,
    cmd_args: Sequence[str],
    *,
    run_cmd: Callable[..., Any] | None = None,
    timeout: float = 10.0,
    env: Mapping[str, str] | None = None,
    text: bool = False,
    check: bool | None = None,
    ttl_secs: float = DEFAULT_CLI_PROBE_CACHE_TTL_SECS,
    force: bool = False,
    home: Path | None = None,
    now: float | None = None,
    use_cache: bool = True,
    cache_scope: str = "",
) -> tuple[int, str, str]:
    """Run a CLI probe with per-binary single-flight deduplication and TTL disk caching.

    Keyed by ``(invoked_path, resolved_binary_path, file_mtime_ns, tuple(cmd_args), env_scope)``
    within the active ``$HFLOW_HOME`` cache scope. Only zero-exit probes are persisted to
    cache; concurrent callers share the single in-flight probe execution.
    """
    args_tuple = tuple(str(a) for a in cmd_args)
    full_cmd = [str(binary), *args_tuple]
    runner = subprocess.run if run_cmd is None else run_cmd

    def _invoke() -> tuple[int, str, str]:
        kwargs: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "timeout": timeout,
        }
        if text:
            kwargs["text"] = True
        if check is not None:
            kwargs["check"] = check
        if env is not None:
            kwargs["env"] = env
        proc = runner(full_cmd, **kwargs)
        return (
            int(getattr(proc, "returncode", 1)),
            _decode_stream(getattr(proc, "stdout", "")),
            _decode_stream(getattr(proc, "stderr", "")),
        )

    if not use_cache:
        return _invoke()

    cache_path = cli_probe_cache_path(home)
    invoked_binary, resolved_binary, mtime_ns = _cli_probe_binary_identity(binary)
    env_scope = _cli_probe_env_scope(env, cmd_args=args_tuple, cache_scope=cache_scope)
    invoked_hash = _cli_probe_path_hash(invoked_binary)
    binary_hash = _cli_probe_path_hash(resolved_binary)
    mem_key = (str(cache_path), invoked_binary, resolved_binary, mtime_ns, args_tuple, env_scope)
    disk_key = _cli_probe_disk_key(
        invoked_binary, resolved_binary, mtime_ns, args_tuple, env_scope=env_scope,
    )
    effective_ttl = max(0.0, float(ttl_secs))
    current_now = time.time() if now is None else float(now)

    wait_state: dict[str, Any] | None = None
    leader_state: dict[str, Any] | None = None

    with _CLI_PROBE_LOCK:
        if not force and effective_ttl > 0.0:
            mem_entry = _CLI_PROBE_MEM_CACHE.get(mem_key)
            if mem_entry is not None:
                cached_at, rc, out, err = mem_entry
                if 0.0 <= (current_now - cached_at) < effective_ttl:
                    _mem_cache_put(mem_key, mem_entry)
                    return rc, out, err
            disk_entries = _read_cli_probe_disk_cache(cache_path)
            disk_entry = disk_entries.get(disk_key)
            if disk_entry is not None:
                try:
                    entry_mtime = int(disk_entry.get("mtime_ns", -2))
                    entry_at = float(disk_entry.get("cached_at", 0.0))
                    entry_rc = int(disk_entry.get("returncode", 1))
                except (TypeError, ValueError):
                    entry_mtime = -2
                    entry_at = -1.0
                    entry_rc = 1
                entry_args = tuple(str(a) for a in (disk_entry.get("cmd_args") or ()))
                hash_matches = (
                    (disk_entry.get("invoked_hash") == invoked_hash and disk_entry.get("binary_hash") == binary_hash)
                    or (disk_entry.get("invoked_path") == invoked_binary and disk_entry.get("binary_path") == resolved_binary)
                )
                if (
                    hash_matches
                    and str(disk_entry.get("env_scope") or "") == env_scope
                    and entry_mtime == mtime_ns
                    and entry_args == args_tuple
                    and entry_rc == 0
                    and 0.0 <= (current_now - entry_at) < effective_ttl
                ):
                    out = str(disk_entry.get("stdout") or "")
                    err = str(disk_entry.get("stderr") or "")
                    _mem_cache_put(mem_key, (entry_at, entry_rc, out, err))
                    return entry_rc, out, err

        if not force:
            existing_inflight = _CLI_PROBE_INFLIGHT.get(mem_key)
            if existing_inflight is not None:
                wait_state = existing_inflight
            else:
                leader_state = {"event": threading.Event(), "result": None, "error": None}
                _CLI_PROBE_INFLIGHT[mem_key] = leader_state

    if wait_state is not None:
        wait_state["event"].wait()
        if wait_state["error"] is not None:
            raise wait_state["error"]
        return wait_state["result"]

    result: tuple[int, str, str] | None = None
    caught: BaseException | None = None
    try:
        result = _invoke()
        rc, out, err = result
        store_now = time.time() if now is None else float(now)
        if rc == 0 and effective_ttl > 0.0:
            with _CLI_PROBE_LOCK:
                _mem_cache_put(mem_key, (store_now, rc, out, err))
            _write_cli_probe_disk_entry(
                cache_path,
                disk_key=disk_key,
                invoked_binary=invoked_binary,
                resolved_binary=resolved_binary,
                mtime_ns=mtime_ns,
                cmd_args=args_tuple,
                returncode=rc,
                stdout=out,
                stderr=err,
                cached_at=store_now,
                ttl_secs=effective_ttl,
                env_scope=env_scope,
            )
        return result
    except BaseException as exc:
        caught = exc
        raise
    finally:
        if leader_state is not None:
            with _CLI_PROBE_LOCK:
                if caught is not None:
                    leader_state["error"] = caught
                else:
                    leader_state["result"] = result
                if _CLI_PROBE_INFLIGHT.get(mem_key) is leader_state:
                    _CLI_PROBE_INFLIGHT.pop(mem_key, None)
                leader_state["event"].set()


def _exec_cli(
    run_cmd: Callable[..., Any],
    args: list[str],
    *,
    timeout: float,
    env: Mapping[str, str],
    use_probe_cache: bool = False,
    force_probe: bool = False,
    probe_home: Path | None = None,
) -> tuple[int, str, str]:
    if not args:
        return 1, "", "empty command"
    return run_cached_cli_probe(
        args[0],
        args[1:],
        run_cmd=run_cmd,
        timeout=timeout,
        env=env,
        text=True,
        check=False,
        force=force_probe,
        home=probe_home,
        use_cache=use_probe_cache,
    )


def _probe_version(
    run_cmd: Callable[..., Any],
    binary: str,
    *,
    env: Mapping[str, str],
    use_probe_cache: bool = False,
    force_probe: bool = False,
    probe_home: Path | None = None,
) -> str:
    try:
        rc, out, err = _exec_cli(
            run_cmd,
            [binary, "--version"],
            timeout=5.0,
            env=env,
            use_probe_cache=use_probe_cache,
            force_probe=force_probe,
            probe_home=probe_home,
        )
        text = strip_ansi_and_invisibles(out or err).strip()
        if rc == 0 and text:
            return text.splitlines()[0].strip()[:80]
    except Exception:
        pass
    return ""


def _resolve_omp_agent_dir(
    omp_home: Path | str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path | None:
    """Resolve the OMP agent directory. An explicit env with no home hints returns None."""
    if omp_home is not None:
        return Path(omp_home).expanduser() / "agent"
    src_env = os.environ if env is None else env
    coding = str(src_env.get("OMP_CODING_AGENT_DIR") or "").strip()
    if coding:
        return Path(coding).expanduser()
    raw_omp = str(src_env.get("OMP_HOME") or "").strip()
    if raw_omp:
        return Path(raw_omp).expanduser() / "agent"
    if env is None or env is os.environ:
        return Path.home() / ".omp" / "agent"
    raw_home = str(src_env.get("HOME") or "").strip()
    if raw_home:
        return Path(raw_home).expanduser() / ".omp" / "agent"
    return None


def _yaml_scalar(value: str) -> str:
    text = (value or "").strip()
    if not text:
        return ""
    if text[0] in {"'", '"'}:
        quote = text[0]
        end = text.find(quote, 1)
        if end > 0:
            return text[1:end].strip()
    return text.split("#", 1)[0].strip()


def _parse_omp_config_default_model(text: str) -> str:
    """Read `modelRoles.default` from an OMP agent config document (JSON or a small YAML subset)."""
    raw = text or ""
    stripped = raw.strip()
    if stripped.startswith("{"):
        try:
            payload = json.loads(stripped)
        except ValueError:
            payload = None
        if isinstance(payload, dict):
            roles = payload.get("modelRoles", payload.get("model_roles"))
            if isinstance(roles, Mapping):
                default = roles.get("default")
                if isinstance(default, str) and default.strip():
                    return default.strip()
            for key in ("defaultModel", "default_model", "model"):
                value = payload.get(key)
                if isinstance(value, str) and value.strip():
                    return value.strip()
            return ""

    top_level: dict[str, str] = {}
    in_roles = False
    roles_indent = -1
    for line in raw.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        indent = len(line) - len(line.lstrip(" \t"))
        content = line.strip()
        if indent == 0:
            in_roles = False
            header, _, inline = content.partition(":")
            key = header.strip()
            if key in {"modelRoles", "model_roles"} and not _yaml_scalar(inline):
                in_roles = True
                roles_indent = 0
                continue
            if key in {"defaultModel", "default_model"}:
                scalar = _yaml_scalar(inline)
                if scalar and scalar not in {"|", ">", "|-", ">-", "|+", ">+"}:
                    top_level[key] = scalar
            continue
        if not in_roles or indent <= roles_indent:
            in_roles = False
            continue
        header, sep, inline = content.partition(":")
        if sep and header.strip() == "default":
            scalar = _yaml_scalar(inline)
            if scalar and scalar not in {"|", ">", "|-", ">-", "|+", ">+"}:
                return scalar
    return top_level.get("defaultModel") or top_level.get("default_model") or ""


def _read_omp_default_model(
    config_path: Path | str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> str:
    """Return the OMP `modelRoles.default` from an explicit file or the agent config directory."""
    candidates: list[Path] = []
    if config_path is not None:
        candidates.append(Path(config_path).expanduser())
    else:
        agent = _resolve_omp_agent_dir(env=env)
        if agent is None:
            return ""
        candidates.extend(agent / name for name in ("config.yml", "config.yaml", "config.json"))
    for path in candidates:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            continue
        found = _parse_omp_config_default_model(text)
        if found:
            return found
    return ""


_CLI_SOURCE_LAYOUT: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "codex": ("CODEX_HOME", ".codex", ("models_cache.json", "config.toml")),
    "claude": ("CLAUDE_CONFIG_DIR", ".claude", ("settings.json", "settings.local.json")),
    "agy": ("", ".gemini/antigravity-cli", ("settings.json",)),
    "grok": ("GROK_HOME", ".grok", ("models_cache.json",)),
    "cursor-agent": ("CURSOR_CONFIG_DIR", ".cursor", ("cli-config.json",)),
}
_OMP_SOURCE_NAMES = (
    "models.yml", "models.yaml", "models.json",
    "config.yml", "config.yaml", "config.json",
)


def _configured_cli_home(
    env: Mapping[str, str] | None,
    override_key: str,
    default_rel: str,
) -> Path | None:
    src_env = os.environ if env is None else env
    if override_key:
        raw = str(src_env.get(override_key) or "").strip()
        if raw:
            return Path(raw).expanduser()
    if env is None or env is os.environ:
        return Path.home() / default_rel
    raw_home = str(src_env.get("HOME") or "").strip()
    if raw_home:
        return Path(raw_home).expanduser() / default_rel
    return None


def _cli_local_source_paths(cli: str, *, env: Mapping[str, str] | None = None) -> tuple[Path, ...]:
    """Declarative local config/cache files whose mtimes invalidate a CLI catalog entry."""
    norm = _normalize_cli_name(cli)
    if norm == "omp":
        agent = _resolve_omp_agent_dir(env=env)
        if agent is None:
            return ()
        return tuple(agent / name for name in _OMP_SOURCE_NAMES)
    layout = _CLI_SOURCE_LAYOUT.get(norm)
    if layout is None:
        return ()
    override_key, default_rel, filenames = layout
    root = _configured_cli_home(env, override_key, default_rel)
    if root is None:
        return ()
    return tuple(root / name for name in filenames)


def _snapshot_cli_source_mtimes(cli: str, *, env: Mapping[str, str] | None = None) -> dict[str, int]:
    stamps: dict[str, int] = {}
    for path in _cli_local_source_paths(cli, env=env):
        try:
            stamps[str(path)] = int(path.stat().st_mtime_ns)
        except OSError:
            continue
    return stamps


def _worker_env_set(env: Mapping[str, str] | None) -> bool:
    src_env = os.environ if env is None else env
    return bool(str(src_env.get("HFLOW_WORKER") or "").strip())


def _stamp_discovery(entry: CliCatalogEntry, *, env: Mapping[str, str] | None) -> CliCatalogEntry:
    """Record discovery time after CLI probes so touched files are not immediately stale."""
    return replace(
        entry,
        discovered_at=utc_now_iso(),
        source_mtimes=_snapshot_cli_source_mtimes(entry.binary, env=env),
    )


def _catalog_entry_usable(entry: CliCatalogEntry | None) -> bool:
    """True when a saved entry still has a model list worth keeping over a failed probe."""
    if entry is None:
        return False
    return bool(entry.ok or entry.models or entry.default_model)


def _keep_cached_models_on_probe_failure(
    old_entry: CliCatalogEntry,
    new_entry: CliCatalogEntry,
) -> CliCatalogEntry:
    """Keep a usable model list when a probe exits non-zero instead of saving an empty failure."""
    cached_ids = [model.model_id for model in old_entry.models if model.model_id]
    if old_entry.default_model and old_entry.default_model not in cached_ids:
        cached_ids.append(old_entry.default_model)
    note = "probe failed; preserved cached models"
    if cached_ids:
        shown = ", ".join(cached_ids[:8])
        note = f"{note}: {shown}"
    kept = replace(
        new_entry,
        default_model=new_entry.default_model or old_entry.default_model,
        models=list(old_entry.models),
        snapshot_unconfirmed=True,
        warning="; ".join(part for part in (new_entry.warning, note) if part),
        discovered_at=str(old_entry.discovered_at or "").strip(),
        source_mtimes=dict(old_entry.source_mtimes),
        unified=old_entry.unified,
        version=new_entry.version or old_entry.version,
    )
    return kept


def _catalog_any_entry_expired(catalog: CatalogSnapshot, now: float | None = None) -> bool:
    """True when any CLI entry is past its own TTL. An empty catalog uses the snapshot clock."""
    if not catalog.clis:
        return catalog.is_expired(now=now)
    return any(_entry_past_ttl(catalog, entry, now) for entry in catalog.clis.values())


def _entry_past_ttl(
    catalog: CatalogSnapshot,
    entry: CliCatalogEntry | None,
    now: float | None,
) -> bool:
    """Expire one CLI entry on its own discovery time, not the snapshot write time."""
    limit = float(catalog.ttl_secs)
    if limit <= 0:
        return True
    raw_discovered = str(entry.discovered_at or "").strip() if entry is not None else ""
    if raw_discovered:
        ts = _parse_iso_utc(raw_discovered)
        if ts is None:
            return True
    else:
        ts = _parse_iso_utc(catalog.updated_at)
    if ts is None:
        return True
    current = time.time() if now is None else float(now)
    return (current - ts) > limit


def _anchor_entry_ttl(entry: CliCatalogEntry, previous_updated_at: str) -> CliCatalogEntry:
    """Keep an untouched entry's TTL anchor when a sibling refresh rewrites the snapshot."""
    if str(entry.discovered_at or "").strip() or not str(previous_updated_at or "").strip():
        return entry
    return replace(entry, discovered_at=previous_updated_at)


def _iso_utc_from_timestamp(when: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(when))


def _rewind_failed_probe_clock(
    entry: CliCatalogEntry,
    old_entry: CliCatalogEntry | None,
    previous_updated_at: str,
    *,
    ttl_secs: float,
    now: float | None = None,
) -> CliCatalogEntry:
    """Keep a failed probe expired under the TTL this refresh writes."""
    if old_entry is None:
        return entry
    current = time.time() if now is None else float(now)
    limit = float(ttl_secs)
    stamp = ""
    stamp_ts: float | None = None
    for raw in (old_entry.discovered_at, previous_updated_at):
        text = str(raw or "").strip()
        parsed = _parse_iso_utc(text)
        if parsed is None:
            continue
        stamp = text
        stamp_ts = parsed
        break
    if limit <= 0 or stamp_ts is None or (current - stamp_ts) <= limit:
        stamp = _iso_utc_from_timestamp(current - max(limit, 0) - 1)
    return replace(entry, discovered_at=stamp, source_mtimes=dict(old_entry.source_mtimes))


def _build_discovery_probe_env(
    norm_cli: str,
    host_env: Mapping[str, str],
    *,
    manifest_home: Path | None = None,
) -> dict[str, str]:
    """Build non-intrusive discovery env preserving host auth while suppressing CLI auto-updates."""
    probe_env = dict(host_env)
    probe_env["NO_UPDATE_NOTIFIER"] = "1"
    manifest = executor_manifest.get_executor_manifest(norm_cli, hflow_home=manifest_home)
    if manifest is not None:
        for env_k, env_v in dict(manifest.isolation.disable_autoupdate_env or {}).items():
            probe_env[str(env_k)] = str(env_v)
    return probe_env


def discover_cli(
    cli: str,
    *,
    run_cmd: Callable[..., Any] | None = None,
    which: Callable[[str], str | None] | None = None,
    env: Mapping[str, str] | None = None,
    codex_config_path: Path | str | None = None,
    claude_settings_path: Path | str | None = None,
    agy_settings_path: Path | str | None = None,
    omp_config_path: Path | str | None = None,
    timeout_secs: float | None = None,
    use_probe_cache: bool | None = None,
    force_probe: bool = False,
) -> CliCatalogEntry:
    """Discover installed models and native default for a single CLI."""
    host_env = os.environ if env is None else env
    norm_cli = _normalize_cli_name(cli)
    runner = subprocess.run if run_cmd is None else run_cmd
    effective_probe_cache = (run_cmd is None) if use_probe_cache is None else bool(use_probe_cache)
    resolver = shutil.which if which is None else which
    binary_path = resolver(norm_cli)
    now_iso = utc_now_iso()

    def _finish(entry: CliCatalogEntry) -> CliCatalogEntry:
        return _stamp_discovery(entry, env=host_env)

    if not binary_path:
        return _finish(CliCatalogEntry(
            binary=norm_cli,
            discovered_at=now_iso,
            ok=False,
            error=f"Executable not found: {norm_cli}",
        ))

    return _discover_cli_probed(
        norm_cli,
        runner=runner,
        binary_path=binary_path,
        host_env=host_env,
        now_iso=now_iso,
        finish=_finish,
        codex_config_path=codex_config_path,
        claude_settings_path=claude_settings_path,
        agy_settings_path=agy_settings_path,
        omp_config_path=omp_config_path,
        timeout_secs=timeout_secs,
        use_probe_cache=effective_probe_cache,
        force_probe=force_probe,
    )


def _discover_cli_probed(
    norm_cli: str,
    *,
    runner: Callable[..., Any],
    binary_path: str,
    host_env: Mapping[str, str],
    now_iso: str,
    finish: Callable[[CliCatalogEntry], CliCatalogEntry],
    codex_config_path: Path | str | None,
    claude_settings_path: Path | str | None,
    agy_settings_path: Path | str | None,
    omp_config_path: Path | str | None,
    timeout_secs: float | None,
    use_probe_cache: bool = False,
    force_probe: bool = False,
) -> CliCatalogEntry:
    """Run one CLI discovery probe with anti-auto-update env and record whether Cursor dialect was verified."""
    timeout = CLI_DEFAULT_TIMEOUTS.get(norm_cli, 10.0) if timeout_secs is None else float(timeout_secs)
    raw_hflow_home = str(host_env.get("HFLOW_HOME") or "").strip()
    manifest_home = Path(raw_hflow_home).expanduser() if raw_hflow_home else None
    probe_env = _build_discovery_probe_env(norm_cli, host_env, manifest_home=manifest_home)
    version = _probe_version(
        runner,
        binary_path,
        env=probe_env,
        use_probe_cache=use_probe_cache,
        force_probe=force_probe,
        probe_home=manifest_home,
    )

    if norm_cli == "codex":
        models, default_model = discover_codex_config(config_path=codex_config_path, env=host_env)
        return finish(CliCatalogEntry(
            binary=norm_cli,
            version=version,
            discovered_at=now_iso,
            ok=True,
            default_model=default_model,
            models=models,
        ))

    if norm_cli == "claude":
        models, default_model = discover_claude_config(settings_path=claude_settings_path, env=host_env)
        return finish(CliCatalogEntry(
            binary=norm_cli,
            version=version,
            discovered_at=now_iso,
            ok=True,
            default_model=default_model,
            models=models,
        ))

    try:
        if norm_cli == "cursor-agent":
            unified = False
            dialect_verified = False
            try:
                help_rc, help_out, help_err = _exec_cli(
                    runner,
                    [binary_path, "--help"],
                    timeout=5.0,
                    env=probe_env,
                    use_probe_cache=use_probe_cache,
                    force_probe=force_probe,
                    probe_home=manifest_home,
                )
                combined_help = f"{help_out}\n{help_err}".strip()
                # Empty help matches the legacy detector because it requires no flags.
                if help_rc == 0 and combined_help:
                    dialect = detect_dialect(
                        "cursor-agent",
                        combined_help,
                        hflow_home=manifest_home,
                    )
                    # Legacy matches any text. Shared flags such as --model do not identify it.
                    help_flags = set(re.findall(
                        r"(?<![\w-])(--[\w][\w-]*|-[a-zA-Z])(?![\w-])",
                        combined_help,
                    ))
                    manifest = executor_manifest.get_executor_manifest(
                        "cursor-agent",
                        hflow_home=manifest_home,
                    )
                    unified_flags: set[str] = set()
                    if manifest is not None:
                        for detector in manifest.capability_probes.dialect_detectors:
                            if detector.get("name") == "unified":
                                unified_flags.update(str(flag) for flag in detector.get("all_flags") or ())
                    required_flags = set(executor_manifest.get_required_interactive_flags(
                        "cursor-agent",
                        hflow_home=manifest_home,
                    ))
                    legacy_flags = {
                        flag for flag in required_flags
                        if flag != "--model" and flag not in unified_flags
                    }
                    if dialect == "unified":
                        unified = True
                        dialect_verified = True
                    elif dialect == "legacy" and help_flags & legacy_flags:
                        unified = False
                        dialect_verified = True
            except Exception:
                unified = False
                dialect_verified = False
            rc, out, err = _exec_cli(
                runner,
                [binary_path, "--list-models"],
                timeout=timeout,
                env=probe_env,
                use_probe_cache=use_probe_cache,
                force_probe=force_probe,
                probe_home=manifest_home,
            )
            if rc != 0:
                return finish(CliCatalogEntry(
                    binary=norm_cli,
                    version=version,
                    unified=unified,
                    discovered_at=now_iso,
                    ok=False,
                    error=f"cursor-agent --list-models exited {rc}: {(err or out).strip()[:240]}",
                ))
            models, default_model = parse_cursor_models(out or err, unified=unified)
            if not models and not default_model:
                return finish(CliCatalogEntry(
                    binary=norm_cli,
                    version=version,
                    unified=unified,
                    discovered_at=now_iso,
                    ok=False,
                    error="cursor-agent --list-models returned no models",
                ))
            entry = finish(CliCatalogEntry(
                binary=norm_cli,
                version=version,
                unified=unified,
                discovered_at=now_iso,
                ok=True,
                default_model=default_model,
                models=models,
            ))
            entry.dialect_verified = dialect_verified
            return entry

        if norm_cli == "grok":
            rc, out, err = _exec_cli(
                runner,
                [binary_path, "--list-models"],
                timeout=timeout,
                env=probe_env,
                use_probe_cache=use_probe_cache,
                force_probe=force_probe,
                probe_home=manifest_home,
            )
            if rc != 0:
                return finish(CliCatalogEntry(
                    binary=norm_cli,
                    version=version,
                    discovered_at=now_iso,
                    ok=False,
                    error=f"grok --list-models exited {rc}: {(err or out).strip()[:240]}",
                ))
            models, default_model = parse_grok_models(out or err)
            if not models and not default_model:
                return finish(CliCatalogEntry(
                    binary=norm_cli,
                    version=version,
                    discovered_at=now_iso,
                    ok=False,
                    error="grok --list-models returned no models",
                ))
            return finish(CliCatalogEntry(
                binary=norm_cli,
                version=version,
                discovered_at=now_iso,
                ok=True,
                default_model=default_model,
                models=models,
            ))

        if norm_cli == "omp":
            # Critical: NEVER invoke `omp --list-models` (RC=2) or `omp list-models` (hangs).
            cfg_default = _read_omp_default_model(omp_config_path, env=host_env)
            errors = []
            for model_args in (["models", "--json"], ["models"]):
                rc, out, err = _exec_cli(
                    runner,
                    [binary_path, *model_args],
                    timeout=timeout,
                    env=probe_env,
                    use_probe_cache=use_probe_cache,
                    force_probe=force_probe,
                    probe_home=manifest_home,
                )
                models, default_model = parse_omp_models(out) if rc == 0 else ([], "")
                if models:
                    if not default_model:
                        default_model = cfg_default
                        models, default_model = _dedupe_models(models, cfg_default)
                    return finish(CliCatalogEntry(
                        binary=norm_cli,
                        version=version,
                        discovered_at=now_iso,
                        ok=True,
                        default_model=default_model,
                        models=models,
                    ))
                status = f"exited {rc}" if rc else "returned no usable models"
                detail = (err or out).strip()[:120]
                errors.append(f"omp {' '.join(model_args)} {status}" + (f": {detail}" if detail else ""))
            return finish(CliCatalogEntry(
                binary=norm_cli,
                version=version,
                discovered_at=now_iso,
                ok=False,
                default_model=cfg_default,
                error="; ".join(errors),
            ))

        if norm_cli == "agy":
            agy_timeout = max(12.0, timeout) if timeout_secs is None else timeout
            rc, out, err = _exec_cli(
                runner,
                [binary_path, "models"],
                timeout=agy_timeout,
                env=probe_env,
                use_probe_cache=use_probe_cache,
                force_probe=force_probe,
                probe_home=manifest_home,
            )
            if rc != 0:
                return finish(CliCatalogEntry(
                    binary=norm_cli,
                    version=version,
                    discovered_at=now_iso,
                    ok=False,
                    error=f"agy models exited {rc}: {(err or out).strip()[:240]}",
                ))
            settings_default = _read_agy_default_model(agy_settings_path)
            models, default_model = parse_agy_models(out, default_model=settings_default)
            if not models:
                return finish(CliCatalogEntry(
                    binary=norm_cli,
                    version=version,
                    discovered_at=now_iso,
                    ok=False,
                    error="agy models returned no models",
                ))
            return finish(CliCatalogEntry(
                binary=norm_cli,
                version=version,
                discovered_at=now_iso,
                ok=True,
                default_model=default_model,
                models=models,
            ))

        return finish(CliCatalogEntry(
            binary=norm_cli,
            version=version,
            discovered_at=now_iso,
            ok=False,
            error=f"Unsupported CLI for model discovery: {norm_cli}",
        ))
    except subprocess.TimeoutExpired as exc:
        return finish(CliCatalogEntry(
            binary=norm_cli,
            version=version,
            discovered_at=now_iso,
            ok=False,
            error=f"{norm_cli} model discovery timed out after {exc.timeout}s",
        ))
    except OSError as exc:
        return finish(CliCatalogEntry(
            binary=norm_cli,
            version=version,
            discovered_at=now_iso,
            ok=False,
            error=f"{norm_cli} discovery failed: {exc}",
        ))


def discover_all_clis(
    clis: Iterable[str] | None = None,
    *,
    run_cmd: Callable[..., Any] | None = None,
    which: Callable[[str], str | None] | None = None,
    env: Mapping[str, str] | None = None,
    codex_config_path: Path | str | None = None,
    claude_settings_path: Path | str | None = None,
    agy_settings_path: Path | str | None = None,
    omp_config_path: Path | str | None = None,
    ttl_secs: int = DEFAULT_CATALOG_TTL_SECS,
    max_workers: int = 6,
    use_probe_cache: bool | None = None,
    force_probe: bool = False,
) -> CatalogSnapshot:
    """Concurrently discover models across installed CLIs and return a CatalogSnapshot."""
    targets = (
        list(dict.fromkeys(_normalize_cli_name(c) for c in clis if str(c).strip()))
        if clis is not None
        else list(SUPPORTED_CLIS)
    )
    results: dict[str, CliCatalogEntry] = {}
    if targets:
        worker_count = max(1, min(int(max_workers), len(targets)))
        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            future_map = {
                pool.submit(
                    discover_cli,
                    cli_name,
                    run_cmd=run_cmd,
                    which=which,
                    env=env,
                    codex_config_path=codex_config_path,
                    claude_settings_path=claude_settings_path,
                    agy_settings_path=agy_settings_path,
                    omp_config_path=omp_config_path,
                    use_probe_cache=use_probe_cache,
                    force_probe=force_probe,
                ): cli_name
                for cli_name in targets
            }
            for fut in as_completed(future_map):
                cli_name = future_map[fut]
                try:
                    results[cli_name] = fut.result()
                except Exception as exc:
                    results[cli_name] = CliCatalogEntry(
                        binary=cli_name,
                        discovered_at=utc_now_iso(),
                        ok=False,
                        error=f"{type(exc).__name__}: {exc}",
                    )
    ordered_clis = {cli_name: results[cli_name] for cli_name in targets if cli_name in results}
    return CatalogSnapshot(
        schema_version=CATALOG_SCHEMA_VERSION,
        updated_at=utc_now_iso(),
        ttl_secs=int(ttl_secs),
        clis=ordered_clis,
    )


# ---------------------------------------------------------------------------
# Atomic Catalog & Config Persistence
# ---------------------------------------------------------------------------


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        newline="\n",
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
        delete=False,
    ) as fh:
        tmp = Path(fh.name)
        try:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
            fh.close()
            os.replace(tmp, path)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
    return path


def catalog_path() -> Path:
    """Return path to machine-local discovered model catalog (`$HFLOW_HOME/model-catalog.json`)."""
    return hflow_home() / "model-catalog.json"


def user_config_path() -> Path:
    """Return path to machine-local hflow user config (`$HFLOW_HOME/config.json`)."""
    return hflow_home() / "config.json"


def load_catalog(
    max_age_secs: float | None = None,
    *,
    path: Path | None = None,
    now: float | None = None,
) -> CatalogSnapshot | None:
    """Load persisted catalog from disk; return None if missing, corrupt, or older than max_age_secs."""
    target = catalog_path() if path is None else Path(path)
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, Mapping):
        return None
    snapshot = CatalogSnapshot.from_dict(raw)
    if max_age_secs is not None and snapshot.is_expired(max_age_secs=max_age_secs, now=now):
        return None
    return snapshot


def save_catalog(catalog: CatalogSnapshot, *, path: Path | None = None) -> Path:
    """Atomically persist a CatalogSnapshot to `$HFLOW_HOME/model-catalog.json`."""
    target = catalog_path() if path is None else Path(path)
    return _atomic_write_json(target, catalog.to_dict())


def _merge_omp_provider_domains(
    old_entry: CliCatalogEntry | None,
    new_entry: CliCatalogEntry,
) -> CliCatalogEntry:
    """Keep cached models from OMP providers the current refresh could not confirm."""
    if old_entry is None or not (old_entry.ok or old_entry.snapshot_unconfirmed):
        return new_entry

    old_models_by_domain = [(_provider_domain(m.model_id, m.provider), m) for m in old_entry.models]
    new_domains = {_provider_domain(m.model_id, m.provider) for m in new_entry.models}
    unconfirmed_domains = {domain for domain, _ in old_models_by_domain} - new_domains
    if not unconfirmed_domains:
        return new_entry
    fresh_ids = {m.model_id.lower() for m in new_entry.models}
    # A bare selector can be reported by two providers; keep the live selector authoritative.
    preserved = [
        m for domain, m in old_models_by_domain
        if domain in unconfirmed_domains and m.model_id.lower() not in fresh_ids
    ]

    merged_default = new_entry.default_model
    if not merged_default:
        merged_default = old_entry.default_model
    merged_models = [
        *new_entry.models,
        *(replace(m, is_default=False) for m in preserved),
    ]
    if not any(m.model_id.lower() == merged_default.lower() for m in merged_models):
        merged_default = ""
    deduped, resolved_default = _dedupe_models(merged_models, merged_default)
    domain_note = ", ".join(domain or "unprefixed" for domain in sorted(unconfirmed_domains))
    warning = (
        f"OMP refresh returned {len(new_entry.models)} models vs {len(old_entry.models)} cached "
        f"(unconfirmed provider domains: {domain_note}) and preserved {len(preserved)} "
        "cached entries"
    )
    return replace(
        new_entry,
        default_model=resolved_default,
        models=deduped,
        snapshot_unconfirmed=True,
        warning="; ".join(filter(None, (new_entry.warning, warning))),
    )


def refresh_catalog(
    clis: Iterable[str] | None = None,
    *,
    save: bool = True,
    path: Path | None = None,
    run_cmd: Callable[..., Any] | None = None,
    which: Callable[[str], str | None] | None = None,
    env: Mapping[str, str] | None = None,
    codex_config_path: Path | str | None = None,
    claude_settings_path: Path | str | None = None,
    agy_settings_path: Path | str | None = None,
    omp_config_path: Path | str | None = None,
    ttl_secs: int | None = None,
    config: Mapping[str, Any] | None = None,
    force_probe: bool = True,
) -> CatalogSnapshot:
    """Run live CLI discovery, merge with existing catalog on partial refresh, protect OMP domains, and save atomically."""
    cfg = dict(config) if isinstance(config, Mapping) else load_user_config()
    ms_cfg = cfg.get("model_stack") if isinstance(cfg.get("model_stack"), Mapping) else {}
    existing = load_catalog(path=path)
    effective_ttl = (
        int(ttl_secs)
        if ttl_secs is not None
        else int(ms_cfg.get("catalog_ttl_secs", DEFAULT_CATALOG_TTL_SECS))
    )
    fresh = discover_all_clis(
        clis=clis,
        run_cmd=run_cmd,
        which=which,
        env=env,
        codex_config_path=codex_config_path,
        claude_settings_path=claude_settings_path,
        agy_settings_path=agy_settings_path,
        omp_config_path=omp_config_path,
        ttl_secs=effective_ttl,
        force_probe=force_probe,
    )
    discovered_cursor = fresh.cli_entry("cursor-agent")
    cursor_dialect_verified = bool(
        discovered_cursor is not None
        and discovered_cursor.ok
        and getattr(discovered_cursor, "dialect_verified", False)
    )
    fresh_clis = dict(fresh.clis)
    if existing is not None:
        for cli_name, new_entry in list(fresh_clis.items()):
            old_entry = existing.cli_entry(cli_name)
            if cli_name == "omp":
                new_entry = _merge_omp_provider_domains(old_entry, new_entry)
            elif old_entry is not None and not new_entry.ok and _catalog_entry_usable(old_entry):
                new_entry = _keep_cached_models_on_probe_failure(old_entry, new_entry)
            elif (
                cli_name == "cursor-agent"
                and new_entry.ok
                and not cursor_dialect_verified
                and old_entry is not None
            ):
                new_entry = replace(new_entry, unified=old_entry.unified)
            if old_entry is not None and not new_entry.ok:
                new_entry = _rewind_failed_probe_clock(
                    new_entry,
                    old_entry,
                    existing.updated_at,
                    ttl_secs=effective_ttl,
                )
            fresh_clis[cli_name] = new_entry
    elif "omp" in fresh_clis and fresh_clis["omp"].ok:
        fresh_clis["omp"] = _merge_omp_provider_domains(None, fresh_clis["omp"])
    changed = existing is None or any(
        existing.cli_entry(name) is not entry for name, entry in fresh_clis.items()
    )
    if existing is not None and not changed:
        return existing
    if clis is not None and existing is not None:
        merged: dict[str, CliCatalogEntry] = {}
        for name, entry in existing.clis.items():
            if name in fresh_clis:
                continue
            merged[name] = _anchor_entry_ttl(entry, existing.updated_at)
        merged.update(fresh_clis)
        fresh = CatalogSnapshot(
            schema_version=CATALOG_SCHEMA_VERSION,
            updated_at=fresh.updated_at,
            ttl_secs=effective_ttl,
            clis=merged,
        )
    elif fresh_clis != dict(fresh.clis):
        fresh = replace(fresh, clis=fresh_clis)
    if save:
        save_catalog(fresh, path=path)
    if cursor_dialect_verified and discovered_cursor is not None:
        _persist_cursor_dialect_caps(discovered_cursor, catalog_file=path, env=env)
    return fresh


def _persist_cursor_dialect_caps(
    entry: CliCatalogEntry,
    *,
    catalog_file: Path | None,
    env: Mapping[str, str] | None,
) -> None:
    """Merge a verified Cursor dialect into the catalog home's adapt/caps.json."""
    if _worker_env_set(env):
        return
    target = catalog_path() if catalog_file is None else Path(catalog_file)
    try:
        from . import adapt_hooks

        home = target.parent
        current = adapt_hooks.load_executor_caps(home)
        if not isinstance(current, dict):
            current = {}
        previous = current.get("cursor-agent")
        merged = dict(previous) if isinstance(previous, Mapping) else {}
        merged.update({
            "status": "verified",
            "verified": True,
            "dialect": "unified" if entry.unified else "legacy",
        })
        current = dict(current)
        current["cursor-agent"] = merged
        adapt_hooks.save_executor_caps(current, home)
    except OSError:
        return


def stale_catalog_clis(
    catalog: CatalogSnapshot,
    *,
    clis: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
    now: float | None = None,
) -> list[str]:
    """Return CLI names whose catalog entries are past TTL or newer than their source files."""
    if clis is not None:
        targets = list(dict.fromkeys(_normalize_cli_name(item) for item in clis if str(item).strip()))
    else:
        targets = list(catalog.clis.keys())
    stale: list[str] = []
    for cli in targets:
        entry = catalog.clis.get(cli)
        if entry is None:
            continue
        if _entry_past_ttl(catalog, entry, now):
            stale.append(cli)
            continue
        current = _snapshot_cli_source_mtimes(cli, env=env)
        if entry.source_mtimes:
            if current != {str(key): int(value) for key, value in entry.source_mtimes.items()}:
                stale.append(cli)
            continue
        entry_ts = _parse_iso_utc(entry.discovered_at or catalog.updated_at)
        if entry_ts is None:
            continue
        limit = int(entry_ts)
        for mtime_ns in current.values():
            if int(mtime_ns // 1_000_000_000) > limit:
                stale.append(cli)
                break
    return stale


def load_or_refresh_catalog(
    *,
    clis: Iterable[str] | None = None,
    path: Path | None = None,
    env: Mapping[str, str] | None = None,
    config: Mapping[str, Any] | None = None,
    refresh_if_missing: bool = False,
    allow_refresh: bool = True,
    now: float | None = None,
    **refresh_kwargs: Any,
) -> CatalogSnapshot | None:
    """Load the on-disk catalog and refresh only the CLIs whose TTL or source mtimes are stale."""
    catalog = load_catalog(path=path)
    if not allow_refresh or _worker_env_set(env):
        return catalog
    if catalog is None:
        if not refresh_if_missing:
            return None
        return refresh_catalog(clis=clis, path=path, env=env, config=config, **refresh_kwargs)
    stale = stale_catalog_clis(catalog, clis=None if clis is None else tuple(clis), env=env, now=now)
    if not stale:
        return catalog
    try:
        return refresh_catalog(clis=stale, path=path, env=env, config=config, **refresh_kwargs)
    except Exception:
        return catalog


# ---------------------------------------------------------------------------
# Candidate Ranking & Declarative ModelStack Resolver
# ---------------------------------------------------------------------------


def _matches_pattern(model_id: str, pattern: str) -> bool:
    pat = (pattern or "").strip().lower()
    if not pat:
        return False
    clean_full = strip_ansi_and_invisibles(model_id).strip().lower()
    base_full, _ = _parse_bracket_overrides(clean_full)
    base_full = _AT_CTX_RE.sub("", base_full).strip()
    if "/" in pat:
        return (
            clean_full == pat
            or base_full == pat
            or fnmatch.fnmatch(clean_full, pat)
            or fnmatch.fnmatch(base_full, pat)
        )
    raw_leaf = clean_full.rsplit("/", 1)[-1]
    norm_leaf = base_full.rsplit("/", 1)[-1]
    return (
        raw_leaf == pat
        or norm_leaf == pat
        or clean_full == pat
        or fnmatch.fnmatch(raw_leaf, pat)
        or fnmatch.fnmatch(norm_leaf, pat)
    )


def _is_explicit_include_pattern(model_id: str, patterns: Sequence[str]) -> bool:
    """Return True when `patterns` explicitly names `model_id` without glob wildcards."""
    if not patterns:
        return False
    clean_full = strip_ansi_and_invisibles(model_id).strip().lower()
    raw_leaf = clean_full.rsplit("/", 1)[-1]
    for raw_pat in patterns:
        pat = (raw_pat or "").strip().lower()
        if not pat or any(ch in pat for ch in ("*", "?")):
            continue
        if pat == clean_full or pat == raw_leaf:
            return True
    return False


def _normalize_version_tuple(version: tuple[int, ...]) -> tuple[int, int, int]:
    return (
        int(version[0]) if len(version) > 0 else 0,
        int(version[1]) if len(version) > 1 else 0,
        int(version[2]) if len(version) > 2 else 0,
    )


def _is_retired_model(model: DiscoveredModel, now: float) -> bool:
    retirement = _parse_iso_utc(model.retirement_at) if model.retirement_at else None
    return retirement is not None and retirement <= now


def _lookup_model_telemetry(
    telemetry: Mapping[str, RunnerTelemetryStats] | None,
    cli: str,
    model_id: str,
    *,
    slot: str = "",
) -> RunnerTelemetryStats | None:
    if not telemetry or not model_id:
        return None
    cli_key = f"{_normalize_cli_name(cli)}:{model_id}"
    if slot and (stat := telemetry.get(f"{slot}|{cli_key}")) is not None:
        return stat
    return telemetry.get(cli_key)


def _is_stat_degraded(stat: RunnerTelemetryStats | None) -> bool:
    if stat is None:
        return False
    return bool(stat.degraded or (stat.total >= 5 and stat.reliability < 0.45 and stat.recent_failures >= 3))


def _provider_rank(
    model: DiscoveredModel,
    rule: SlotRule,
    provider_priority: Sequence[str],
) -> int:
    effective = tuple(p.strip().lower() for p in (provider_priority or rule.provider_priority) if str(p).strip())
    if effective:
        mid_low = model.model_id.lower()
        prov_low = model.provider.lower()
        total = len(effective)
        for idx, prefix in enumerate(effective):
            bare_prefix = prefix.rstrip("/")
            if mid_low.startswith(prefix) or prov_low == bare_prefix or prov_low.startswith(bare_prefix + "/"):
                return total - idx + 1
    return 1 if (not model.provider and rule.prefer_unprefixed) else 0


def _has_provider_policy(rule: SlotRule) -> bool:
    return bool(rule.allow_providers or rule.deny_providers)


def _provider_allowed(rule: SlotRule, model_id: str, provider: str = "") -> bool:
    if not _has_provider_policy(rule):
        return True
    domain = _provider_domain(model_id, provider)
    allow = {value.strip().rstrip("/").lower() for value in rule.allow_providers}
    deny = {value.strip().rstrip("/").lower() for value in rule.deny_providers}
    if not domain:
        return _normalize_cli_name(rule.cli) != "omp" and not allow
    return domain not in deny and (not allow or domain in allow)


def _subfamily_is_locked(rule: SlotRule) -> bool:
    # Singleton legacy constraints identify a named subfamily slot. Multiple
    # entries (e.g. AGY's Gemini variants) specify an order of preference.
    return len(rule.subfamilies) == 1 and rule.effective_policy() != "track_latest"


def _matches_lineage(model: DiscoveredModel, lineage: str) -> bool:
    return (
        lineage in (model.family.lower(), model.subfamily.lower())
        or _matches_pattern(model.model_id, lineage)
        or _matches_pattern(model.model_id, f"{lineage}-*")
        or _matches_pattern(model.model_id, f"*-{lineage}")
        or _matches_pattern(model.model_id, f"*-{lineage}-*")
    )


def rank_candidates(
    rule: SlotRule,
    models: Iterable[DiscoveredModel],
    *,
    telemetry: Mapping[str, RunnerTelemetryStats] | None = None,
    provider_priority: Sequence[str] = (),
    global_exclude_patterns: Sequence[str] = (),
    include_hidden: bool = False,
) -> list[tuple[tuple[Any, ...], DiscoveredModel]]:
    """Filter and lexicographically rank candidate models for a SlotRule (best first)."""
    excludes = (*rule.exclude_patterns, *global_exclude_patterns)
    subfamily_ranks = {name.lower(): len(rule.subfamilies) - i for i, name in enumerate(rule.subfamilies)}
    locked_subfamily = _subfamily_is_locked(rule)
    lineage = rule.lineage.strip().lower() if rule.effective_policy() in ("track_family", "canary") else ""
    efforts_low = [e.lower() for e in rule.effort_preference]
    rule_cli = _normalize_cli_name(rule.cli)
    rule_family = (rule.family or "").strip().lower()

    now = time.time()
    ranked: list[tuple[tuple[Any, ...], DiscoveredModel]] = []
    for m in models:
        if rule_cli and m.cli and _normalize_cli_name(m.cli) != rule_cli:
            continue
        if rule_cli == "grok" and _is_disallowed_catalog_grok_model(m):
            continue
        if _is_retired_model(m, now):
            continue
        if (
            not include_hidden
            and (m.visibility or "list").strip().lower() == "hide"
            and not _is_explicit_include_pattern(m.model_id, rule.include_patterns)
        ):
            continue
        if any(_matches_pattern(m.model_id, pat) for pat in excludes):
            continue
        if rule.exclude_no_zdr and m.no_zdr:
            continue
        if rule_family and rule_family != "any" and m.family.lower() != rule_family:
            continue
        if not _provider_allowed(rule, m.model_id, m.provider):
            continue
        if rule.include_patterns and not any(_matches_pattern(m.model_id, pat) for pat in rule.include_patterns):
            continue
        if lineage and not _matches_lineage(m, lineage):
            continue
        subfamily_rank = subfamily_ranks.get(m.subfamily.lower(), 0)
        if locked_subfamily and not subfamily_rank:
            continue

        stat = _lookup_model_telemetry(telemetry, m.cli or rule_cli, m.model_id, slot=rule.slot)
        health_tier = 0 if _is_stat_degraded(stat) else 1
        reliability = (
            float(stat.reliability)
            if (stat is not None and stat.total >= 3)
            else DEFAULT_RELIABILITY_PRIOR
        )

        ver_tuple = _normalize_version_tuple(m.version or extract_version(m.model_id))
        effort_low = _normalize_effort_label(m.effort or m.default_effort)
        if efforts_low and effort_low in efforts_low:
            effort_rank = len(efforts_low) - efforts_low.index(effort_low)
        else:
            effort_rank = 0

        if rule.thinking_preference == "prefer":
            thinking_rank = 1 if m.thinking else -1
        elif rule.thinking_preference == "avoid":
            thinking_rank = -1 if m.thinking else 1
        else:
            thinking_rank = 0

        if rule.fast_preference == "prefer":
            fast_rank = 1 if m.fast else -1
        elif rule.fast_preference == "avoid":
            fast_rank = -1 if m.fast else 1
        else:
            fast_rank = 0

        # Smaller vendor priority is better (e.g. 0 beats 5); unprioritized stays neutral (0, 0).
        vendor_priority_rank = (1, -m.priority) if m.priority is not None else (0, 0)

        key: tuple[Any, ...] = (
            _provider_rank(m, rule, provider_priority),
            health_tier,
            ver_tuple,
            subfamily_rank,
            effort_rank,
            thinking_rank,
            fast_rank,
            round(reliability, 2),
            vendor_priority_rank,
            int(m.context_tokens or 0),
            1 if m.is_default else 0,
            m.model_id,
        )
        ranked.append((key, m))

    ranked.sort(key=lambda item: item[0], reverse=True)
    return ranked


def _configured_custom_model(meta: Mapping[str, Any] | None, model_id: str) -> bool:
    target = str(model_id or "").strip().lower()
    if not target or not isinstance(meta, Mapping):
        return False
    for raw in meta.get("custom_models", ()) or ():
        if isinstance(raw, str):
            candidate = raw.strip().lower()
        elif isinstance(raw, Mapping):
            candidate = str(raw.get("model_id") or "").strip().lower()
        else:
            candidate = ""
        if candidate and candidate == target:
            return True
    return False


def _registration_model_covered(
    mid: str,
    *,
    cli: str,
    raw_entry: CliCatalogEntry | None,
    filtered_entry: CliCatalogEntry | None,
    meta: Mapping[str, Any] | None,
) -> bool:
    for entry in (raw_entry, filtered_entry):
        if entry is not None and _catalog_contains_model(entry, mid, cli=cli):
            return True
    return _configured_custom_model(meta, mid)


def _catalog_contains_model(entry: CliCatalogEntry, model_id: str, *, cli: str = "") -> bool:
    target = model_id.strip()
    if not target:
        return False
    low = target.lower()
    if entry.models:
        now = time.time()
        is_omp = cli == "omp" or entry.binary == "omp"
        for m in entry.models:
            if _is_retired_model(m, now):
                continue
            if m.model_id.lower() == low:
                return True
            if (is_omp or m.cli == "omp") and "/" in target and m.model_id.lower().endswith("/" + low):
                return True
        return False
    return bool(entry.default_model and entry.default_model.lower() == low)


def _restored_pin_policy(ms_cfg: Mapping[str, Any], slot: str, current_policy: str) -> str:
    """Resolve the policy restored when a slot with `policy=pin` falls back from a stale pin."""
    restored = current_policy
    for section in _slot_policy_sections(ms_cfg, slot):
        if "previous_policy" in section:
            previous = str(section["previous_policy"]).strip().lower()
            if previous != "pin":
                restored = previous if previous in _BINDING_POLICIES else ""
    return restored


def _slot_has_override_source(
    stack: "ModelStack",
    rule: SlotRule,
    *,
    unified_cursor: bool | None = None,
) -> bool:
    """Return True if env vars, pins, legacy config, or `policy=pin` may override ``rule``."""
    if rule.policy == "pin":
        return True
    ms_cfg = stack._ms_config()
    pins = ms_cfg.get("pins")
    if isinstance(pins, Mapping):
        for key, value in pins.items():
            if canonical_slot(str(key)) == rule.slot and isinstance(value, str) and value.strip():
                return True
    env = getattr(stack, "_env", os.environ)
    if rule.cli == "cursor-agent":
        use_unified = bool(unified_cursor)
        if unified_cursor is None:
            try:
                use_unified, _ = stack.cursor_capabilities(catalog=stack.catalog(refresh=False))
            except Exception:
                use_unified = False
        env_key = "HFLOW_CURSOR_UNIFIED_MODELS_JSON" if use_unified else "HFLOW_CURSOR_MODELS_JSON"
        if str(env.get(env_key, "") or "").strip():
            return True
        legacy_key = "cursor_unified_models" if use_unified else "cursor_models"
        cfg = stack._config()
        legacy_map = cfg.get(legacy_key)
        if isinstance(legacy_map, Mapping) and any(
            canonical_slot(str(k)) == rule.slot and isinstance(v, str) and v.strip()
            for k, v in legacy_map.items()
        ):
            return True
    elif rule.cli == "agy" and str(env.get("HFLOW_AGY_MODEL", "") or "").strip():
        return True
    return False


def effective_canary_rule(
    stack: "ModelStack",
    rule: SlotRule | None,
    *,
    resolved: ResolvedSlot | None = None,
    unified_cursor: bool | None = None,
    attempt_id: str | None = None,
) -> SlotRule | None:
    """Return an active canary SlotRule (accounting for stale pins that restored `previous_policy`).

    Returns ``None`` when the slot is actively pinned/overridden or its effective policy is not ``canary``.
    """
    if rule is None or not str(rule.canary_model or "").strip():
        return None
    if canonical_slot(rule.slot) == "grok" or _normalize_cli_name(rule.cli) == "grok":
        return None
    ms_cfg = stack._ms_config()
    if resolved is not None:
        if resolved.pinned:
            return None
        if rule.policy == "pin":
            restored = _restored_pin_policy(ms_cfg, rule.slot, rule.policy)
            if restored == "canary":
                return replace(rule, policy="canary")
            return None
        return rule if rule.effective_policy(pinned=False) == "canary" else None
    has_override = _slot_has_override_source(stack, rule, unified_cursor=unified_cursor)
    if not has_override:
        return rule if rule.effective_policy(pinned=False) == "canary" else None
    if rule.policy == "pin":
        if _restored_pin_policy(ms_cfg, rule.slot, rule.policy) != "canary":
            return None
    elif rule.effective_policy(pinned=False) != "canary":
        return None
    # Check whether a configured pin, env override, or `policy=pin` actually fell back to `canary`.
    try:
        probe_res = stack.resolve_slot(
            rule.slot,
            refresh=False,
            unified_cursor=unified_cursor if rule.cli == "cursor-agent" else None,
            attempt_id=attempt_id,
        )
    except Exception:
        return None
    return effective_canary_rule(
        stack, rule, resolved=probe_res, unified_cursor=unified_cursor, attempt_id=attempt_id,
    )


def effective_slot_policy(
    stack: "ModelStack",
    rule: SlotRule | None,
    *,
    resolved: ResolvedSlot | None = None,
    unified_cursor: bool | None = None,
    attempt_id: str | None = None,
) -> str:
    """Return the effective binding policy for ``rule`` (accounting for pins, env overrides, and stale-pin fallbacks)."""
    if rule is None:
        return "native"
    if canonical_slot(rule.slot) == "grok" or _normalize_cli_name(rule.cli) == "grok":
        return "track_family"
    if (
        effective_canary_rule(
            stack, rule, resolved=resolved, unified_cursor=unified_cursor, attempt_id=attempt_id,
        )
        is not None
    ):
        return "canary"
    ms_cfg = stack._ms_config()
    if resolved is not None:
        if resolved.pinned:
            return "pin"
        if rule.policy == "pin":
            restored = _restored_pin_policy(ms_cfg, rule.slot, rule.policy)
            if restored and restored != "pin":
                return restored
        return rule.effective_policy(pinned=False)
    if _slot_has_override_source(stack, rule, unified_cursor=unified_cursor):
        try:
            probe_res = stack.resolve_slot(
                rule.slot,
                refresh=False,
                unified_cursor=unified_cursor if rule.cli == "cursor-agent" else None,
                attempt_id=attempt_id,
            )
            return effective_slot_policy(
                stack, rule, resolved=probe_res, unified_cursor=unified_cursor, attempt_id=attempt_id,
            )
        except Exception:
            pass
    return rule.effective_policy(pinned=False)


def _selector_matching_ids(
    models: Iterable[DiscoveredModel],
    selector: str,
    *,
    cli: str = "",
    known_model_ids: Iterable[str] | None = None,
) -> set[str]:
    """Return lowercase model IDs matching ``selector``; exact match beats OMP suffix match.

    When ``known_model_ids`` is supplied and already contains an exact match for
    ``selector`` (for example, a direct OMP model filtered out by exclude patterns,
    disabled_models, or retirement), never fall back to OMP suffix matching.
    """
    sel = (selector or "").strip().lower()
    if not sel:
        return set()
    mids = [m.model_id.lower() for m in models]
    exact = {mid for mid in mids if mid == sel}
    if exact:
        return exact
    if known_model_ids is not None and any(str(mid).strip().lower() == sel for mid in known_model_ids):
        return set()
    if cli == "omp" and "/" in sel:
        return {mid for mid in mids if mid.endswith("/" + sel)}
    return set()


def _model_id_matches_selector(model_id: str, selector: str, *, cli: str = "") -> bool:
    mid = (model_id or "").strip().lower()
    sel = (selector or "").strip().lower()
    if not mid or not sel:
        return False
    if mid == sel:
        return True
    return cli == "omp" and "/" in sel and mid.endswith("/" + sel)


def _find_catalog_models(
    models: Iterable[DiscoveredModel],
    model_id: str,
    *,
    cli: str = "",
    known_model_ids: Iterable[str] | None = None,
) -> list[DiscoveredModel]:
    target = model_id.lower()
    model_list = list(models)
    exact = [model for model in model_list if model.model_id.lower() == target]
    if exact:
        return exact
    if known_model_ids is not None and any(str(mid).strip().lower() == target for mid in known_model_ids):
        return []
    if cli == "omp" and "/" in target:
        return [model for model in model_list if model.model_id.lower().endswith("/" + target)]
    return []


def _find_catalog_model(
    models: Iterable[DiscoveredModel],
    model_id: str,
    *,
    cli: str = "",
    known_model_ids: Iterable[str] | None = None,
) -> DiscoveredModel | None:
    matches = _find_catalog_models(models, model_id, cli=cli, known_model_ids=known_model_ids)
    return matches[0] if matches else None


class ModelStack:
    """Declarative slot-to-model resolver backed by cached discovery, user config, and telemetry."""

    def __init__(
        self,
        *,
        catalog: CatalogSnapshot | None = None,
        config: Mapping[str, Any] | None = None,
        env: Mapping[str, str] | None = None,
        run_cmd: Callable[..., Any] | None = None,
        which: Callable[[str], str | None] | None = None,
        catalog_file: Path | None = None,
        auto_refresh_stale: bool = False,
    ):
        self._explicit_catalog = catalog
        self._refreshed_catalog: CatalogSnapshot | None = None
        self._explicit_config = dict(config) if config is not None else None
        self._env = os.environ if env is None else env
        self._run_cmd = run_cmd
        self._which = which
        self._catalog_file = catalog_file
        self._auto_refresh_stale = bool(auto_refresh_stale)
        self._stale_refresh_sig: tuple[int, int] | None = None
        self._stale_refresh_failed = False
        self._canary_draws: dict[str, float] = {}

    def _config(self) -> dict[str, Any]:
        if self._explicit_config is not None:
            return dict(self._explicit_config)
        return load_user_config()

    def _ms_config(self, cfg: Mapping[str, Any] | None = None) -> Mapping[str, Any]:
        source = self._config() if cfg is None else cfg
        raw = source.get("model_stack")
        return raw if isinstance(raw, Mapping) else {}

    def executors(self) -> dict[str, dict[str, Any]]:
        return self._executors(self.rules())

    def _executors(self, rules: Mapping[str, SlotRule]) -> dict[str, dict[str, Any]]:
        executors = executor_metadata(self._config())
        for rule in rules.values():
            if rule.cli:
                executors.setdefault(rule.cli, _custom_executor_defaults(rule.cli))
        return executors

    def disabled_slots(self) -> set[str]:
        raw = self._ms_config().get("disabled_slots")
        if not isinstance(raw, (list, tuple)):
            return set()
        return {canonical_slot(str(item)) for item in raw if str(item).strip()}

    def _global_exclude_patterns(self) -> tuple[str, ...]:
        raw = self._ms_config().get("global_exclude_patterns")
        if not isinstance(raw, (list, tuple)):
            return ()
        return tuple(str(item).strip() for item in raw if str(item).strip())

    def _grok_model_disallowed(self, model_id: str, model: DiscoveredModel | None = None) -> bool:
        if model is None:
            # Keep metadata for policy-rejected models available when validating a direct selection.
            catalog = self._catalog(filter_grok=False)
            if catalog is not None:
                model = _find_catalog_model(catalog.models_for("grok"), model_id)
        if model is not None:
            return _is_disallowed_catalog_grok_model(model)
        return is_disallowed_grok_model(model_id)

    def is_disallowed_grok_model(self, model_id: str) -> bool:
        return self._grok_model_disallowed(model_id)

    def disabled_model_reason(self, cli: str, model_id: str) -> str:
        target = (model_id or "").strip()
        norm_cli = _normalize_cli_name(cli)
        if norm_cli == "grok" and self._grok_model_disallowed(target):
            return (
                "Grok CLI requires a non-fast Grok model with at least 500k context; "
                f"model '{target}' is not allowed"
            )
        return self._configured_model_disabled_reason(norm_cli, target)

    def _claude_alias_bound_variants(self, target: str) -> list[str]:
        """Return effective bound target variants for a Claude rolling alias (honoring caller suffix override)."""
        alias = _claude_rolling_alias(target)
        if not alias:
            return []
        bound = str(claude_alias_targets(env=self._env).get(alias) or "").strip()
        if not bound:
            return []
        caller_suffix_match = re.search(r"(\[\d+[km]\])$", target, flags=re.IGNORECASE)
        bound_base_raw = re.sub(r"\[\d+[km]\]$", "", bound, flags=re.IGNORECASE).strip() or bound
        effective_bound = (
            f"{bound_base_raw}{caller_suffix_match.group(1)}"
            if caller_suffix_match
            else bound
        )
        return list(dict.fromkeys([effective_bound, bound_base_raw]))

    def _claude_alias_matches_patterns(self, target: str, patterns: Sequence[str]) -> bool:
        if not patterns:
            return False
        for variant in self._claude_alias_bound_variants(target):
            v_low = variant.lower()
            for pat in patterns:
                if v_low == pat.lower() or _matches_pattern(variant, pat):
                    return True
        return False

    def _configured_model_disabled_reason(self, cli: str, target: str) -> str:
        if not target:
            return ""
        meta = self.executors().get(cli) or {}
        disabled = {str(item).strip().lower() for item in meta.get("disabled_models", ()) if str(item).strip()}
        low = target.lower()
        if low in disabled:
            return f"Model '{target}' is disabled for executor '{cli}' in config"
        if cli == "claude":
            base_low = re.sub(r"\[\d+[km]\]$", "", low)
            if base_low and base_low != low and base_low in disabled:
                return f"Model '{target}' is disabled for executor '{cli}' in config"
            for variant in self._claude_alias_bound_variants(target):
                v_low = variant.lower()
                if v_low in disabled:
                    return f"Model '{target}' (bound to '{variant}') is disabled for executor '{cli}' in config"
                for pat in self._global_exclude_patterns():
                    if v_low == pat.lower() or _matches_pattern(variant, pat):
                        return f"Model '{target}' (bound to '{variant}') matches excluded pattern '{pat}' in config"
        if cli == "omp" and "/" in low:
            suffix_disabled = any(item.endswith("/" + low) for item in disabled)
            if suffix_disabled:
                try:
                    entry = self.catalog(refresh=False).cli_entry(cli)
                    live_models = entry.models if entry is not None else []
                except Exception:
                    live_models = []
                now = time.time()
                live_matches = [
                    m for m in _find_catalog_models(live_models, target, cli=cli)
                    if not _is_retired_model(m, now)
                ]
                if not live_matches:
                    return f"Model '{target}' is disabled for executor '{cli}' in config"
        for pat in self._global_exclude_patterns():
            if low == pat.lower() or _matches_pattern(target, pat):
                return f"Model '{target}' matches excluded pattern '{pat}' in config"
        return ""

    def runner_executor(self, runner: str) -> tuple[str, dict[str, Any], SlotRule | None] | None:
        """Resolve a runner or slot to its executor identity, independent of the executable name."""
        prefix, explicit, _ = runner.partition(":")
        canon = canonical_slot(prefix)
        if not explicit and canon in self.disabled_slots():
            return None
        rules = self.rules()
        executors = self._executors(rules)
        cli = _normalize_cli_name(prefix)
        rule = rules.get(canon)
        if rule is not None and not (explicit and cli in executors):
            cli = rule.cli
        if cli in executors:
            return cli, executors[cli], rule
        return None

    def _quota_bucket(
        self,
        cli: str,
        model_id: str = "",
        *,
        slot_rule: SlotRule | None = None,
        executor_meta: Mapping[str, Any] | None = None,
        catalog: CatalogSnapshot | None = None,
    ) -> str:
        meta = executor_meta
        if _normalize_cli_name(cli) == "omp" and model_id and not _provider_domain(model_id):
            cat = catalog if catalog is not None else self.catalog()
            if cat is not None:
                providers = {
                    model.provider for model in cat.models_for("omp")
                    if model.model_id.lower() == model_id.lower() and model.provider
                }
                if len(providers) == 1:
                    meta = {**(meta or {}), "provider": next(iter(providers))}
        return resolve_quota_bucket(cli, model_id, slot_rule=slot_rule, executor_meta=meta)

    def cursor_capabilities(
        self,
        unified_cursor: bool | None = None,
        *,
        catalog: CatalogSnapshot | None = None,
    ) -> tuple[bool, bool]:
        """Return the Cursor dialect and readonly capability used for slot selection."""
        from . import adapt_hooks

        configured_home = self._env.get("HFLOW_HOME")
        caps = adapt_hooks.load_executor_caps(Path(configured_home) if configured_home else None)
        entry = caps.get("cursor-agent")
        if isinstance(entry, Mapping) and (
            entry.get("verified", True) is True and entry.get("status") in (None, "", "verified", "confirmed")
        ):
            dialect = entry.get("dialect")
            if dialect in ("legacy", "unified"):
                unified = dialect == "unified"
                if unified_cursor is None or unified_cursor == unified:
                    readonly = entry.get("supports_readonly")
                    return unified, readonly if isinstance(readonly, bool) else not unified
        cursor = catalog.cli_entry("cursor-agent") if catalog is not None else None
        unified = bool(cursor and cursor.unified) if unified_cursor is None else bool(unified_cursor)
        return unified, not unified

    def _select_canary(self, rule: SlotRule, *, attempt_id: str | None = None) -> bool:
        if rule.canary_ratio <= 0.0:
            return False
        if rule.canary_ratio >= 1.0:
            return True
        eff_attempt_id = str(attempt_id or self._env.get("HFLOW_ATTEMPT_ID") or "").strip()
        if eff_attempt_id:
            digest = hashlib.sha256(f"{eff_attempt_id}|{rule.slot}".encode()).digest()
            return int.from_bytes(digest[:8], "big") / 2**64 < rule.canary_ratio
        if rule.slot not in self._canary_draws:
            self._canary_draws[rule.slot] = random.random()
        return self._canary_draws[rule.slot] < rule.canary_ratio

    def catalog(self, *, refresh: bool = False) -> CatalogSnapshot | None:
        return self._catalog(refresh=refresh)

    def _catalog_disk_signature(self) -> tuple[int, int] | None:
        path = catalog_path() if self._catalog_file is None else Path(self._catalog_file)
        try:
            stat = path.stat()
        except OSError:
            return None
        return (int(stat.st_mtime_ns), int(stat.st_size))

    def _base_catalog(self) -> CatalogSnapshot | None:
        if self._explicit_catalog is not None:
            return self._explicit_catalog
        if not self._auto_refresh_stale:
            if self._refreshed_catalog is not None:
                return self._refreshed_catalog
            return load_catalog(path=self._catalog_file)
        # A one-shot cache hides later save_catalog writes (tests and other processes).
        # Re-read when the file changes, and skip repeat CLI probes only after a failed refresh.
        disk_sig = self._catalog_disk_signature()
        if (
            self._stale_refresh_failed
            and disk_sig == self._stale_refresh_sig
            and self._refreshed_catalog is not None
        ):
            return self._refreshed_catalog
        loaded = load_or_refresh_catalog(
            path=self._catalog_file,
            env=self._env,
            config=self._config(),
            refresh_if_missing=False,
            run_cmd=self._run_cmd,
            which=self._which,
        )
        after = self._catalog_disk_signature()
        if loaded is None:
            self._stale_refresh_failed = False
        else:
            try:
                still_stale = bool(stale_catalog_clis(loaded, env=self._env))
            except Exception:
                still_stale = False
            # A failed fallback keeps the old discovery time and still rewrites the file.
            # That signature change must not schedule another probe in this command.
            self._stale_refresh_failed = still_stale
        self._stale_refresh_sig = after
        self._refreshed_catalog = loaded
        return loaded

    def known_catalog_model_ids(self, cli: str) -> set[str]:
        """Return lowercase model IDs known for ``cli`` prior to disabled/exclude filtering."""
        norm_cli = _normalize_cli_name(cli)
        ids: set[str] = set()
        base = self._base_catalog()
        if base is not None:
            for model in base.models_for(norm_cli):
                mid = str(model.model_id or "").strip().lower()
                if mid:
                    ids.add(mid)
        meta = self.executors().get(norm_cli) or {}
        for item in meta.get("disabled_models", ()):
            mid = str(item or "").strip().lower()
            if mid:
                ids.add(mid)
        for raw in meta.get("custom_models", ()):
            if isinstance(raw, str):
                mid = raw.strip().lower()
            elif isinstance(raw, Mapping):
                mid = str(raw.get("model_id") or "").strip().lower()
            else:
                mid = ""
            if mid:
                ids.add(mid)
        return ids

    def _catalog(self, *, refresh: bool = False, filter_grok: bool = True) -> CatalogSnapshot | None:
        if refresh:
            self._refreshed_catalog = refresh_catalog(
                path=self._catalog_file,
                run_cmd=self._run_cmd,
                which=self._which,
                env=self._env,
                config=self._config(),
            )
        base = self._base_catalog()
        executors_meta = self.executors()
        if base is None:
            if not any(meta["enabled"] and meta["custom_models"] for meta in executors_meta.values()):
                return None
            base = CatalogSnapshot()
        entries = dict(base.clis)
        global_excludes = self._global_exclude_patterns()
        for cli, meta in executors_meta.items():
            if not meta["enabled"]:
                entries.pop(cli, None)
                continue
            disabled = {str(item).strip().lower() for item in meta["disabled_models"]}
            custom = meta["custom_models"]
            entry = entries.get(cli)
            default_excluded = bool(
                entry is not None
                and entry.default_model
                and global_excludes
                and any(_matches_pattern(entry.default_model, pat) for pat in global_excludes)
            )
            live_omp_possible = (
                cli == "omp"
                and self._explicit_catalog is None
                and _resolve_omp_agent_dir(env=self._env) is not None
            )
            if (
                not custom
                and not disabled
                and not default_excluded
                and not global_excludes
                and not live_omp_possible
                and (cli not in ("grok", "claude", "codex") or entry is None)
            ):
                continue
            synthesized = entry is None
            if entry is None:
                if not custom and not disabled and not live_omp_possible:
                    continue
                entry = CliCatalogEntry(binary=str(meta.get("bin") or cli), ok=False)
            models = list(entry.models)
            seen = {model.model_id.lower() for model in models}
            has_custom_model = False
            for raw in custom:
                if isinstance(raw, str):
                    raw = {"model_id": raw}
                model_id = raw.get("model_id") if isinstance(raw, Mapping) else None
                if not isinstance(model_id, str) or not (model_id := model_id.strip()):
                    continue
                # User `custom_models` entries are catalog hints only — never CLI-confirmed native defaults.
                model = DiscoveredModel.from_dict({
                    **raw, "model_id": model_id, "cli": cli, "source": "config", "is_default": False,
                })
                key = model.model_id.lower()
                if key in disabled:
                    continue
                if model.family == "unknown":
                    inferred = detect_model_family(model.model_id)
                    model.family = inferred if inferred != "unknown" else str(meta["default_family"] or "unknown")
                if cli == "grok" and filter_grok and _is_disallowed_catalog_grok_model(model):
                    continue
                has_custom_model = True
                if key not in seen:
                    models.append(model)
                    seen.add(key)
            clear_default = entry.default_model.lower() in disabled or default_excluded
            if cli == "grok" and filter_grok:
                default = _find_catalog_model(models, entry.default_model)
                clear_default = clear_default or (
                    _is_disallowed_catalog_grok_model(default)
                    if default is not None
                    else is_disallowed_grok_model(entry.default_model)
                )
                models = [model for model in models if not _is_disallowed_catalog_grok_model(model)]
            filtered_models = [
                model for model in models
                if model.model_id.lower() not in disabled
                and not (
                    global_excludes
                    and any(_matches_pattern(model.model_id, pat) for pat in global_excludes)
                )
            ]
            effective_default = "" if clear_default else entry.default_model
            if cli == "claude":
                try:
                    live_cl_default, live_cl_aliases = claude_default_and_aliases(env=self._env)
                except Exception:
                    live_cl_default, live_cl_aliases = "", {}
                has_cached_config_alias = (
                    self._explicit_catalog is None
                    and any(m.source == "config_alias" and _claude_rolling_alias(m.model_id) for m in filtered_models)
                )
                live_cl_alias_map: dict[str, DiscoveredModel] = {}
                if has_cached_config_alias:
                    try:
                        live_cl_models, _ = discover_claude_config(env=self._env, include_history=False)
                        live_cl_alias_map = {
                            alias: lm
                            for lm in live_cl_models
                            if (alias := _claude_rolling_alias(lm.model_id))
                        }
                    except Exception:
                        live_cl_alias_map = {}
                if live_cl_aliases or live_cl_alias_map:
                    updated_cl: list[DiscoveredModel] = []
                    for m in filtered_models:
                        alias = _claude_rolling_alias(m.model_id)
                        live_target = str(live_cl_aliases.get(alias) or "").strip() if alias else ""
                        if live_target:
                            live_prov = _provider_domain(live_target, "")
                            live_fam = detect_model_family(live_target)
                            m = replace(
                                m,
                                provider=live_prov,
                                family=live_fam if live_fam not in ("", "unknown") else "unknown",
                            )
                        elif alias and m.source == "config_alias" and alias in live_cl_alias_map:
                            lm = live_cl_alias_map[alias]
                            m = replace(
                                m,
                                provider=lm.provider,
                                family=lm.family,
                                source=lm.source,
                            )
                        updated_cl.append(m)
                    filtered_models = updated_cl
                filtered_models = [
                    m for m in filtered_models
                    if not self._configured_model_disabled_reason("claude", m.model_id)
                ]
                if effective_default and self._configured_model_disabled_reason("claude", effective_default):
                    effective_default = ""
                    clear_default = True
                cl_from_live = self._explicit_catalog is None and _entry_default_came_from_live_config(
                    entry, "claude", env=self._env,
                )
                if cl_from_live and not live_cl_default and (effective_default or any(m.is_default for m in filtered_models)):
                    effective_default = ""
                    filtered_models = [replace(m, is_default=False) if m.is_default else m for m in filtered_models]
                if (
                    live_cl_default
                    and (cl_from_live or not filtered_models or clear_default or not effective_default)
                    and not self._configured_model_disabled_reason("claude", live_cl_default)
                    and not (global_excludes and any(_matches_pattern(live_cl_default, pat) for pat in global_excludes))
                ):
                    effective_default = live_cl_default
                    if not filtered_models:
                        live_prov = self.model_effective_provider("claude", live_cl_default)
                        live_fam = self.model_effective_family("claude", live_cl_default, default_family="claude")
                        filtered_models.append(
                            parse_model_attributes(
                                "claude", live_cl_default, family=live_fam, provider=live_prov, is_default=True, source="config",
                            )
                        )
            elif cli == "codex":
                try:
                    live_cx_models, live_cx_default = discover_codex_config(env=self._env, include_cache=False)
                except Exception:
                    live_cx_models, live_cx_default = [], ""
                cx_from_live = self._explicit_catalog is None and _entry_default_came_from_live_config(
                    entry, "codex", env=self._env,
                )
                if cx_from_live and not live_cx_default and (effective_default or any(m.is_default for m in filtered_models)):
                    effective_default = ""
                    filtered_models = [replace(m, is_default=False) if m.is_default else m for m in filtered_models]
                if live_cx_default:
                    live_cx_blocked = (
                        live_cx_default.lower() in disabled
                        or bool(global_excludes and any(_matches_pattern(live_cx_default, pat) for pat in global_excludes))
                    )
                    if live_cx_blocked:
                        effective_default = ""
                    elif cx_from_live or not filtered_models or clear_default or not effective_default:
                        effective_default = live_cx_default
                        if not filtered_models:
                            live_match = _find_catalog_model(live_cx_models, live_cx_default, cli="codex")
                            filtered_models.append(
                                live_match
                                if live_match is not None
                                else parse_model_attributes("codex", live_cx_default, is_default=True, source="config")
                            )
            elif live_omp_possible:
                try:
                    live_omp_default = _read_omp_default_model(env=self._env)
                except Exception:
                    live_omp_default = ""
                if live_omp_default:
                    live_omp_blocked = (
                        live_omp_default.lower() in disabled
                        or bool(self._configured_model_disabled_reason("omp", live_omp_default))
                        or bool(
                            global_excludes
                            and any(_matches_pattern(live_omp_default, pat) for pat in global_excludes)
                        )
                    )
                    if live_omp_blocked:
                        effective_default = ""
                    elif not filtered_models or clear_default or not effective_default:
                        effective_default = live_omp_default
                        if not filtered_models:
                            filtered_models.append(
                                parse_model_attributes(
                                    "omp", live_omp_default, is_default=True, source="config",
                                )
                            )
            if (
                synthesized
                and not custom
                and not disabled
                and not has_custom_model
                and not filtered_models
                and not effective_default
            ):
                continue
            entries[cli] = replace(
                entry,
                ok=entry.ok or has_custom_model,
                default_model=effective_default,
                models=filtered_models,
            )
        return replace(base, clis=entries)

    def explicit_slot_exclude_patterns(self, rule: SlotRule | None) -> tuple[str, ...]:
        """Return user-configured or custom-slot exclude patterns (excluding unmodified built-in defaults)."""
        if rule is None:
            return ()
        raw_slots = self._ms_config().get("slots")
        if isinstance(raw_slots, Mapping):
            for raw_name, override in raw_slots.items():
                if isinstance(override, Mapping) and canonical_slot(str(raw_name)) == rule.slot:
                    if "exclude_patterns" in override:
                        return tuple(rule.exclude_patterns)
        default_rule = DEFAULT_SLOT_RULES.get(rule.slot)
        default_excludes = (
            set(default_rule.exclude_patterns)
            if default_rule is not None
            else set(DEFAULT_EXCLUDE_PATTERNS)
        )
        return tuple(p for p in rule.exclude_patterns if p not in default_excludes)

    def raw_native_default(self, cli: str) -> tuple[str, str]:
        """Return `(default_model_id, provider)` from live Claude settings or the unfiltered catalog.

        Unlike `catalog().default_model_for(cli)` (which clears `default_model` when disabled or
        globally excluded so catalog ranking never picks it), this preserves the actual native
        default model a CLI will launch when `--model` is omitted.
        """
        canon_cli = _normalize_cli_name(cli)
        raw_cat = self._base_catalog()
        raw_entry = raw_cat.cli_entry(canon_cli) if raw_cat is not None else None
        raw_models = raw_entry.models if raw_entry is not None else []
        known_raw = {m.model_id.lower() for m in raw_models}
        if canon_cli == "claude":
            try:
                cfg_default, _ = claude_default_and_aliases(env=self._env)
                if cfg_default:
                    match = _find_catalog_model(raw_models, cfg_default, cli=canon_cli, known_model_ids=known_raw)
                    prov = self.model_effective_provider(
                        canon_cli, cfg_default, match.provider if match is not None else "",
                    )
                    return cfg_default, prov
                if self._explicit_catalog is None and _entry_default_came_from_live_config(
                    raw_entry, "claude", env=self._env,
                ):
                    return "", ""
            except Exception:
                pass
        if canon_cli == "codex":
            try:
                live_models, live_default = discover_codex_config(env=self._env, include_cache=False)
                if live_default:
                    match = _find_catalog_model(raw_models, live_default, cli=canon_cli, known_model_ids=known_raw)
                    live_match = _find_catalog_model(live_models, live_default, cli=canon_cli)
                    prov = (
                        (match.provider if match is not None and match.provider else "")
                        or (live_match.provider if live_match is not None else "")
                    )
                    return live_default, prov
                if self._explicit_catalog is None and _entry_default_came_from_live_config(
                    raw_entry, "codex", env=self._env,
                ):
                    return "", ""
            except Exception:
                pass
        if canon_cli == "omp":
            unconfirmed = raw_entry is not None and raw_entry.snapshot_unconfirmed
            if (
                not unconfirmed
                and self._explicit_catalog is None
                and _resolve_omp_agent_dir(env=self._env) is not None
            ):
                try:
                    live_default = _read_omp_default_model(env=self._env)
                except Exception:
                    live_default = ""
                if live_default:
                    match = _find_catalog_model(
                        raw_models, live_default, cli=canon_cli, known_model_ids=known_raw,
                    )
                    prov = self.model_effective_provider(
                        canon_cli, live_default, match.provider if match is not None else "",
                    )
                    return live_default, prov
        if raw_entry is not None and raw_entry.default_model and not raw_entry.snapshot_unconfirmed:
            dmid = str(raw_entry.default_model).strip()
            if dmid:
                match = _find_catalog_model(raw_models, dmid, cli=canon_cli, known_model_ids=known_raw)
                prov = self.model_effective_provider(
                    canon_cli, dmid, match.provider if match is not None else "",
                )
                return dmid, prov
        return "", ""

    def native_model_family(self, cli: str, native_default: str, *, default_family: str = "unknown") -> str:
        """Resolve the actual model family of a CLI's local native default (respecting live Claude bindings)."""
        canon_cli = _normalize_cli_name(cli)
        target = str(native_default or "").strip()
        fam = ""
        if canon_cli == "claude" and target:
            alias = _claude_rolling_alias(target)
            live_target = ""
            if alias:
                try:
                    live_target = str(claude_alias_targets(env=self._env).get(alias) or "").strip()
                except Exception:
                    live_target = ""
            if live_target:
                cand_fam = detect_model_family(live_target)
                return cand_fam if cand_fam not in ("", "unknown") else "unknown"
            if not alias:
                cand_fam = detect_model_family(target)
                if cand_fam not in ("", "unknown"):
                    return cand_fam
            try:
                live_models, _ = discover_claude_config(env=self._env, include_history=False)
                live_match = _find_catalog_model(live_models, alias or target)
                if live_match is not None and live_match.family not in ("", "unknown"):
                    return live_match.family
            except Exception:
                pass
            if not alias and target.lower() not in ("default", "default[]", "auto"):
                # Explicit concrete Claude model (e.g. ANTHROPIC_MODEL=proxy/internal-prod) with
                # unrecognized family must stay "unknown", never fall back to static "claude".
                return "unknown"
        if target:
            raw_cat = self._base_catalog()
            raw_entry = raw_cat.cli_entry(canon_cli) if raw_cat is not None else None
            if raw_entry is not None and raw_entry.models:
                raw_match = _find_catalog_model(raw_entry.models, target, cli=canon_cli)
                if raw_match is not None and raw_match.family not in ("", "unknown", "any"):
                    fam = raw_match.family
            if not fam:
                fam = detect_model_family(target)
        if not fam or fam in ("unknown", "any"):
            clean_def = str(default_family or "unknown").strip().lower()
            fam = "unknown" if clean_def in ("", "any", "unknown") else clean_def
        return fam

    def model_effective_provider(self, cli: str, model_id: str, catalog_provider: str = "") -> str:
        """Return the effective provider domain for `model_id`, applying live Claude alias bindings."""
        canon_cli = _normalize_cli_name(cli)
        target = str(model_id or "").strip()
        if canon_cli == "claude" and target:
            alias = _claude_rolling_alias(target)
            if alias:
                try:
                    live_target = str(claude_alias_targets(env=self._env).get(alias) or "").strip()
                except Exception:
                    live_target = ""
                if live_target:
                    return _provider_domain(live_target, "")
        return _provider_domain(target, catalog_provider)

    def model_effective_family(
        self,
        cli: str,
        model_id: str,
        *,
        catalog_family: str = "",
        default_family: str = "unknown",
    ) -> str:
        """Return the effective model family for `model_id`, preferring live Claude alias bindings over stale cache."""
        canon_cli = _normalize_cli_name(cli)
        target = str(model_id or "").strip()
        if canon_cli == "claude" and target:
            alias = _claude_rolling_alias(target)
            if alias:
                try:
                    live_target = str(claude_alias_targets(env=self._env).get(alias) or "").strip()
                except Exception:
                    live_target = ""
                if live_target:
                    cand_fam = detect_model_family(live_target)
                    return cand_fam if cand_fam not in ("", "unknown") else "unknown"
        if catalog_family and catalog_family.strip().lower() not in ("unknown", "any"):
            return catalog_family.strip().lower()
        if target:
            det = detect_model_family(target)
            if det not in ("", "unknown"):
                return det
            if canon_cli == "claude" and not _claude_rolling_alias(target) and target.lower() not in ("default", "default[]", "auto"):
                return "unknown"
        clean_def = str(default_family or "unknown").strip().lower()
        return "unknown" if clean_def in ("", "any", "unknown") else clean_def

    def rules(self, *, include_disabled: bool = False) -> dict[str, SlotRule]:
        merged: dict[str, SlotRule] = dict(DEFAULT_SLOT_RULES)
        raw_slots = self._ms_config().get("slots")
        if isinstance(raw_slots, Mapping):
            for raw_name, override in raw_slots.items():
                if not isinstance(override, Mapping):
                    continue
                name = canonical_slot(str(raw_name))
                if not name:
                    continue
                base = merged.get(name)
                payload = dict(override)
                payload.setdefault("slot", name)
                if name == "grok":
                    payload["cli"] = "grok"
                elif isinstance(payload.get("cli"), str):
                    payload["cli"] = _normalize_cli_name(payload["cli"])
                merged[name] = SlotRule.from_dict(payload, base=base)
        if not include_disabled:
            for disabled in self.disabled_slots():
                merged.pop(disabled, None)
        return merged

    def effective_slot_tier(self, slot: str, *, default: str = "") -> str:
        """Return the slot's configured intent tier or its slot rule's tier."""
        canon = canonical_slot(slot)
        rule = self.rules(include_disabled=True).get(canon)
        base_tier = (rule.tier if rule is not None else "") or default or "mid"
        configured_tiers = self.configured_tiers(include_disabled=True)
        in_configured = any(
            canon in configured_tiers.get(tier_name, ()) for tier_name in ("high", "mid", "low")
        )
        removed_from_base = base_tier in configured_tiers and canon not in configured_tiers[base_tier]
        if in_configured or removed_from_base:
            for tier_name in ("high", "mid", "low"):
                if tier_name in configured_tiers:
                    if canon in configured_tiers[tier_name]:
                        return tier_name
                elif canon in INTENT_TIERS.get(tier_name, ()) and (
                    base_tier == tier_name or removed_from_base
                ):
                    return tier_name
        return base_tier

    def configured_tiers(self, *, include_disabled: bool = False) -> dict[str, tuple[str, ...]]:
        """Return explicitly configured pools with normalized tier and slot names."""
        raw_tiers = self._ms_config().get("tiers")
        if not isinstance(raw_tiers, Mapping):
            return {}
        disabled = set() if include_disabled else self.disabled_slots()
        return {
            str(tier_name).strip().lower(): tuple(
                canon for slot in slots
                if str(slot).strip() and (canon := canonical_slot(str(slot))) not in disabled
            )
            for tier_name, slots in raw_tiers.items() if isinstance(slots, (list, tuple))
        }

    def tiers(self) -> dict[str, tuple[str, ...]]:
        disabled = self.disabled_slots()
        merged = {**INTENT_TIERS, **self.configured_tiers(include_disabled=True)}
        return {
            tier_name: tuple(slot for slot in slots if slot not in disabled)
            for tier_name, slots in merged.items()
        }

    def _hflow_home_override(self) -> Path | None:
        configured_home = str(self._env.get("HFLOW_HOME") or "").strip()
        return Path(configured_home).expanduser() if configured_home else None

    def _resolve_flagless_native(
        self,
        *,
        slot_label: str,
        cli: str,
        tier: str,
        rule: SlotRule | None,
        exec_meta: Mapping[str, Any],
        cat: CatalogSnapshot | None,
        cli_models: list[DiscoveredModel],
        global_excludes: tuple[str, ...],
        telemetry: Mapping[str, RunnerTelemetryStats] | None = None,
        explicit_model: str = "",
    ) -> ResolvedSlot:
        """Resolve a non-OMP slot or explicit spec whose executor has an empty `model_flag`."""
        known_ids = self.known_catalog_model_ids(cli) | {m.model_id.lower() for m in cli_models}
        live_claude_aliases = claude_alias_targets(env=self._env) if cli == "claude" else {}

        def _provider_ok(model_id: str, raw_provider: str = "") -> bool:
            if rule is None or not _has_provider_policy(rule):
                return True
            if raw_provider:
                return _provider_allowed(rule, model_id, raw_provider)
            if cli == "claude":
                alias = _claude_rolling_alias(model_id)
                live_target = str(live_claude_aliases.get(alias) or "").strip() if alias else ""
                if live_target:
                    return _provider_allowed(rule, model_id, _provider_domain(live_target, ""))
            match = _find_catalog_model(cli_models, model_id, cli=cli, known_model_ids=known_ids)
            return _provider_allowed(rule, model_id, match.provider if match is not None else "")

        raw_default_mid, raw_default_provider = self.raw_native_default(cli)
        cat_entry_chk = cat.cli_entry(cli) if cat is not None else None
        confirmed_cat_default = (
            cat.default_model_for(cli)
            if (cat is not None and (cat_entry_chk is None or not cat_entry_chk.snapshot_unconfirmed))
            else ""
        )
        native_default = raw_default_mid or confirmed_cat_default
        slot_explicit_excludes = self.explicit_slot_exclude_patterns(rule)
        native_excludes = (*slot_explicit_excludes, *global_excludes)
        has_policy = bool(
            (rule is not None and _has_provider_policy(rule))
            or global_excludes
            or slot_explicit_excludes
            or exec_meta.get("disabled_models")
        )
        rule_is_any = rule is not None and (rule.family or "").strip().lower() == "any"
        default_fam = "unknown" if rule_is_any else str(exec_meta.get("default_family") or "unknown")
        if default_fam.strip().lower() == "any":
            default_fam = "unknown"

        blocked_reason = executor_args_model_override_reason(
            cli,
            exec_meta,
            config=self._config(),
            hflow_home=self._hflow_home_override(),
        )
        if not blocked_reason and explicit_model:
            if cli == "cursor-agent" and is_banned_cursor_model(explicit_model):
                blocked_reason = f"Cursor model '{explicit_model}' matches blocked auto/composer policy"
            elif disabled_explicit := self.disabled_model_reason(cli, explicit_model):
                blocked_reason = disabled_explicit
        if not blocked_reason:
            if native_default:
                if cli == "grok" and self._grok_model_disallowed(
                    native_default, _find_catalog_model(cli_models, native_default),
                ):
                    blocked_reason = f"Native default '{native_default}' for '{slot_label}' is disallowed on Grok CLI"
                elif not _provider_ok(native_default, raw_default_provider):
                    blocked_reason = f"Native default '{native_default}' for '{slot_label}' is disallowed by provider policy"
                elif disabled_native := self._configured_model_disabled_reason(cli, native_default):
                    blocked_reason = disabled_native
                elif native_excludes and (
                    any(_matches_pattern(native_default, pat) for pat in native_excludes)
                    or (cli == "claude" and self._claude_alias_matches_patterns(native_default, native_excludes))
                ):
                    blocked_reason = f"Native default '{native_default}' for '{slot_label}' is excluded by slot policy"
            elif cli == "grok":
                blocked_reason = f"Grok CLI native default for '{slot_label}' is undiscovered"
            elif has_policy:
                blocked_reason = f"Native default for '{slot_label}' is unconfirmed under active selection policy"

        if blocked_reason:
            return ResolvedSlot(
                slot=slot_label,
                cli=cli,
                tier=tier,
                model_id="",
                effective_model="",
                model_family=default_fam,
                quota_bucket=self._quota_bucket(cli, "", slot_rule=rule, executor_meta=exec_meta, catalog=cat),
                source="unavailable",
                score=0.0,
                pinned=False,
                warning=blocked_reason,
                candidates_considered=len(cli_models),
            )

        if native_default:
            fam = self.native_model_family(cli, native_default, default_family=default_fam)
        elif cli == "claude" and cli_models and not rule_is_any:
            alias_fams = {
                m.family
                for m in cli_models
                if m.model_id.lower() in CLAUDE_ROLLING_ALIASES and m.family not in ("", "unknown", "any")
            }
            fam = next(iter(alias_fams)) if len(alias_fams) == 1 else default_fam
        else:
            fam = default_fam
        if fam.strip().lower() == "any":
            fam = "unknown"
        stat = _lookup_model_telemetry(telemetry, cli, native_default, slot=slot_label)
        score = round(stat.reliability, 2) if (stat is not None and stat.total >= 3) else DEFAULT_RELIABILITY_PRIOR
        warn = ""
        if _is_stat_degraded(stat):
            warn = f"Native default '{native_default}' for '{slot_label}' is empirically degraded"
        return ResolvedSlot(
            slot=slot_label,
            cli=cli,
            tier=tier,
            model_id="",
            effective_model=native_default,
            model_family=fam,
            quota_bucket=self._quota_bucket(cli, native_default, slot_rule=rule, executor_meta=exec_meta, catalog=cat),
            source="native",
            score=score,
            pinned=False,
            warning=warn,
            candidates_considered=len(cli_models),
        )

    def _resolve_explicit(self, raw_spec: str, *, refresh: bool = False) -> ResolvedSlot:
        prefix, _, model = raw_spec.strip().partition(":")
        model = model.strip()
        cli = _normalize_cli_name(prefix)
        executor = self.runner_executor(raw_spec)
        cli, meta, rule = executor if executor is not None else (cli, {}, None)
        tier = (
            self.effective_slot_tier(prefix, default=rule.tier)
            if rule is not None
            else self.effective_slot_tier(prefix)
        )
        rule_fam = (rule.family or "").strip().lower() if rule is not None else ""
        if rule_fam == "any":
            default_fam = "unknown"
        elif rule_fam and rule_fam != "unknown":
            default_fam = rule_fam
        else:
            default_fam = str(meta.get("default_family") or "unknown")

        catalog = self.catalog(refresh=refresh)
        cli_models = catalog.models_for(cli) if catalog is not None else []
        if executor is not None and (
            extra_block := executor_args_model_override_reason(
                cli,
                meta,
                config=self._config(),
                hflow_home=self._hflow_home_override(),
            )
        ):
            return ResolvedSlot(
                slot=raw_spec.strip(),
                cli=cli,
                tier=tier,
                model_id="",
                effective_model="",
                model_family="unknown" if rule_fam == "any" else str(meta.get("default_family") or "unknown"),
                quota_bucket=self._quota_bucket(cli, "", slot_rule=rule, executor_meta=meta, catalog=catalog),
                source="unavailable",
                score=0.0,
                pinned=False,
                warning=extra_block,
                candidates_considered=len(cli_models),
            )
        if executor is not None and not str(meta.get("model_flag") or "").strip():
            if cli == "omp" and rule is not None and (rule.slot not in DEFAULT_SLOT_RULES or _has_provider_policy(rule)):
                return ResolvedSlot(
                    slot=raw_spec.strip(),
                    cli=cli,
                    tier=tier,
                    model_id="",
                    effective_model="",
                    model_family="unknown" if rule_fam == "any" else str(meta.get("default_family") or "unknown"),
                    quota_bucket=self._quota_bucket(cli, "", slot_rule=rule, executor_meta=meta, catalog=catalog),
                    source="unavailable",
                    score=0.0,
                    pinned=False,
                    warning=f"OMP slot '{rule.slot}' requires a model flag",
                    candidates_considered=len(cli_models),
                )
            return self._resolve_flagless_native(
                slot_label=raw_spec.strip(),
                cli=cli,
                tier=tier,
                rule=rule,
                exec_meta=meta,
                cat=catalog,
                cli_models=cli_models,
                global_excludes=self._global_exclude_patterns(),
                explicit_model=model,
            )
        match = _find_catalog_model(cli_models, model)
        if cli == "claude" and (alias := _claude_rolling_alias(model)):
            if match is None and alias != model.lower():
                match = _find_catalog_model(cli_models, alias)
            configured_models, _ = discover_claude_config(env=self._env, include_history=False)
            live_match = _find_catalog_model(configured_models, alias)
            live_explicit = live_match is not None and (
                live_match.source in ("config", "config_alias")
                or live_match.family not in ("", "unknown", "claude")
            )
            if live_explicit:
                # Any live explicit local alias/proxy binding always beats stale cached catalog metadata.
                match = live_match
            elif match is None or match.family in ("", "unknown"):
                match = live_match
        fam = self.model_effective_family(
            cli,
            model,
            catalog_family=match.family if match is not None else "",
            default_family=default_fam if cli in ("codex", "claude", "agy") else "unknown",
        )
        warning = ""
        score = 1.0
        if cli == "cursor-agent" and is_banned_cursor_model(model):
            warning = f"Cursor model '{model}' matches blocked auto/composer policy"
            score = 0.0
        elif disabled_reason := self.disabled_model_reason(cli, model):
            warning = disabled_reason
            score = 0.0
        return ResolvedSlot(
            slot=raw_spec.strip(),
            cli=cli,
            tier=tier,
            model_id=model,
            effective_model=model,
            model_family=fam,
            quota_bucket=self._quota_bucket(cli, model, slot_rule=rule, executor_meta=meta, catalog=catalog),
            source="explicit",
            score=score,
            pinned=False,
            warning=warning,
            candidates_considered=1,
        )

    def resolve_slot(
        self,
        slot: str,
        *,
        telemetry: Mapping[str, RunnerTelemetryStats] | None = None,
        refresh: bool = False,
        unified_cursor: bool | None = None,
        attempt_id: str | None = None,
    ) -> ResolvedSlot:
        """Resolve a logical slot (or explicit `cli:model`) following full precedence rules."""
        raw = (slot or "").strip()
        if not raw:
            raise ValueError("Slot name cannot be empty")
        if ":" in raw:
            return self._resolve_explicit(raw, refresh=refresh)

        canon = canonical_slot(raw)
        all_rules = self.rules()
        if canon not in all_rules:
            raise KeyError(f"Unknown model slot: {slot!r}")
        rule = all_rules[canon]
        tier = self.effective_slot_tier(canon, default=rule.tier)
        if rule.cli == "grok":
            include_patterns = rule.include_patterns
            if rule.policy == "track_latest":
                include_patterns = DEFAULT_SLOT_RULES["grok"].include_patterns
            rule = replace(rule, family="grok", lineage="", subfamilies=(), include_patterns=include_patterns)

        cfg = self._config()
        ms_cfg = self._ms_config(cfg)
        cat = self.catalog(refresh=refresh)
        cli_entry = cat.cli_entry(rule.cli) if cat is not None else None
        cli_models = cli_entry.models if cli_entry is not None else []
        global_excludes = self._global_exclude_patterns()
        use_unified = bool(unified_cursor)
        if rule.cli == "cursor-agent" and unified_cursor is None:
            use_unified, _ = self.cursor_capabilities(catalog=cat)

        def quota_for(model_id: str) -> str:
            return self._quota_bucket(rule.cli, model_id, slot_rule=rule, catalog=cat)

        known_ids = self.known_catalog_model_ids(rule.cli) | {m.model_id.lower() for m in cli_models}
        live_claude_aliases = claude_alias_targets(env=self._env) if rule.cli == "claude" else {}

        def _claude_live_provider(model_id: str) -> str:
            if rule.cli != "claude":
                return ""
            alias = _claude_rolling_alias(model_id)
            live_target = str(live_claude_aliases.get(alias) or "").strip() if alias else ""
            return _provider_domain(live_target, "") if live_target else ""

        def provider_allowed(model_id: str) -> bool:
            if not _has_provider_policy(rule):
                return True
            live_prov = _claude_live_provider(model_id)
            if live_prov:
                return _provider_allowed(rule, model_id, live_prov)
            model = _find_catalog_model(cli_models, model_id, cli=rule.cli, known_model_ids=known_ids)
            return _provider_allowed(rule, model_id, model.provider if model is not None else "")

        def has_selection_policy() -> bool:
            return bool(
                _has_provider_policy(rule) or global_excludes
                or self.explicit_slot_exclude_patterns(rule)
                or (self.executors().get(rule.cli) or {}).get("disabled_models")
            )

        confirmed_empty = (
            cli_entry is not None
            and cli_entry.ok
            and not cli_entry.snapshot_unconfirmed
            and not cli_entry.models
            and not cli_entry.default_model
        )
        rule_concrete_family = (
            "unknown"
            if (rule.family or "").strip().lower() in ("", "any", "unknown")
            else rule.family.strip().lower()
        )
        exec_meta = self.executors().get(rule.cli) or {}
        if extra_block := executor_args_model_override_reason(
            rule.cli,
            exec_meta,
            config=cfg,
            hflow_home=self._hflow_home_override(),
        ):
            return ResolvedSlot(
                slot=canon,
                cli=rule.cli,
                tier=tier,
                model_id="",
                effective_model="",
                model_family=rule_concrete_family,
                quota_bucket=quota_for(""),
                source="unavailable",
                score=0.0,
                pinned=False,
                warning=extra_block,
                candidates_considered=len(cli_models),
            )
        has_model_flag = bool(str(exec_meta.get("model_flag") or "").strip())
        if not has_model_flag:
            if rule.cli == "omp" and (canon not in DEFAULT_SLOT_RULES or _has_provider_policy(rule)):
                return ResolvedSlot(
                    slot=canon,
                    cli=rule.cli,
                    tier=tier,
                    model_id="",
                    effective_model="",
                    model_family=rule_concrete_family,
                    quota_bucket=quota_for(""),
                    source="unavailable",
                    score=0.0,
                    pinned=False,
                    warning=f"OMP slot '{canon}' requires a model flag",
                    candidates_considered=len(cli_models),
                )
            return self._resolve_flagless_native(
                slot_label=canon,
                cli=rule.cli,
                tier=tier,
                rule=rule,
                exec_meta=exec_meta,
                cat=cat,
                cli_models=cli_models,
                global_excludes=global_excludes,
                telemetry=telemetry,
            )
        if confirmed_empty:
            return ResolvedSlot(
                slot=canon,
                cli=rule.cli,
                tier=tier,
                model_id="",
                effective_model="",
                model_family=rule_concrete_family,
                quota_bucket=quota_for(""),
                source="unavailable",
                score=0.0,
                pinned=False,
                warning=f"Confirmed {rule.cli} catalog is empty for '{canon}'",
            )

        pin_excludes = (*self.explicit_slot_exclude_patterns(rule), *global_excludes)

        def _excluded_by_explicit_policy(mid: str) -> bool:
            if not pin_excludes or not mid:
                return False
            return any(_matches_pattern(mid, pat) for pat in pin_excludes) or (
                rule.cli == "claude" and self._claude_alias_matches_patterns(mid, pin_excludes)
            )

        # Precedence 2: Legacy env vars (`HFLOW_CURSOR_*_JSON`, `HFLOW_AGY_MODEL`)
        if rule.cli == "cursor-agent":
            env_key = "HFLOW_CURSOR_UNIFIED_MODELS_JSON" if use_unified else "HFLOW_CURSOR_MODELS_JSON"
            raw_env = str(self._env.get(env_key, "")).strip()
            if raw_env:
                try:
                    parsed = json.loads(raw_env)
                    if isinstance(parsed, Mapping):
                        env_val = parsed.get(canon) or parsed.get(raw.lower())
                        if isinstance(env_val, str) and env_val.strip():
                            mid = env_val.strip()
                            if (
                                not self.disabled_model_reason(rule.cli, mid)
                                and provider_allowed(mid)
                                and not _excluded_by_explicit_policy(mid)
                            ):
                                fam = detect_model_family(mid)
                                return ResolvedSlot(
                                    slot=canon,
                                    cli=rule.cli,
                                    tier=tier,
                                    model_id=mid,
                                    effective_model=mid,
                                    model_family=fam if fam not in ("", "unknown", "any") else rule_concrete_family,
                                    quota_bucket=quota_for(mid),
                                    source="env",
                                    score=1.0,
                                    pinned=True,
                                )
                except ValueError:
                    pass
        elif rule.cli == "agy":
            agy_env = str(self._env.get("HFLOW_AGY_MODEL", "")).strip()
            if (
                agy_env
                and not self.disabled_model_reason(rule.cli, agy_env)
                and provider_allowed(agy_env)
                and not _excluded_by_explicit_policy(agy_env)
            ):
                fam = detect_model_family(agy_env)
                return ResolvedSlot(
                    slot=canon,
                    cli=rule.cli,
                    tier=tier,
                    model_id=agy_env,
                    effective_model=agy_env,
                    model_family=fam if fam not in ("", "unknown", "any") else rule_concrete_family,
                    quota_bucket=quota_for(agy_env),
                    source="env",
                    score=1.0,
                    pinned=True,
                )

        # Precedence 3: `model_stack.pins` (validated against catalog; stale pin warns & falls back unless strict_pin)

        pin_warning = ""
        pins = ms_cfg.get("pins")
        pin_id = ""
        if isinstance(pins, Mapping):
            for key in dict.fromkeys((canon, raw.lower(), *pins)):
                value = pins.get(key)
                if canonical_slot(str(key)) == canon and isinstance(value, str) and value.strip():
                    pin_id = value.strip()
                    break
        policy = rule.effective_policy()
        if not pin_id and policy == "pin":
            pin_id = rule.previous_stable or rule.fallback_model
        if pin_id:
            pin_matches = _find_catalog_models(cli_models, pin_id, cli=rule.cli, known_model_ids=known_ids)
            pin_now = time.time()
            live_pin_matches = [m for m in pin_matches if not _is_retired_model(m, pin_now)]
            if pin_matches and not live_pin_matches:
                pin_warning = f"Pinned model '{pin_id}' for '{canon}' is retired"
            else:
                eligible_pin_matches = [
                    m for m in live_pin_matches
                    if not (rule.cli == "grok" and self._grok_model_disallowed(m.model_id, m))
                    and _provider_allowed(rule, m.model_id, self.model_effective_provider(rule.cli, m.model_id, m.provider))
                    and not self._configured_model_disabled_reason(rule.cli, m.model_id)
                    and not _excluded_by_explicit_policy(m.model_id)
                ]
                matched_pin = (
                    eligible_pin_matches[0]
                    if eligible_pin_matches
                    else (live_pin_matches[0] if live_pin_matches else None)
                )
                canonical_pin = matched_pin.model_id if matched_pin is not None else pin_id
                if rule.cli == "grok" and self._grok_model_disallowed(canonical_pin, matched_pin):
                    pin_warning = f"Pinned model '{pin_id}' for '{canon}' is disallowed on Grok CLI"
                elif not provider_allowed(canonical_pin):
                    pin_warning = f"Pinned model '{pin_id}' for '{canon}' is disallowed by provider policy"
                elif disabled_reason := (
                    self._configured_model_disabled_reason(rule.cli, pin_id)
                    or self._configured_model_disabled_reason(rule.cli, canonical_pin)
                ):
                    pin_warning = f"Pinned model '{pin_id}' for '{canon}' was rejected: {disabled_reason}"
                elif _excluded_by_explicit_policy(pin_id) or _excluded_by_explicit_policy(canonical_pin):
                    pin_warning = f"Pinned model '{pin_id}' for '{canon}' is excluded by slot policy"
                else:
                    can_validate = cli_entry is not None and cli_entry.ok and bool(cli_entry.models)
                    if not can_validate or _catalog_contains_model(cli_entry, canonical_pin, cli=rule.cli):
                        fam = self.model_effective_family(
                            rule.cli,
                            canonical_pin,
                            catalog_family=matched_pin.family if matched_pin is not None else "",
                            default_family=rule.family,
                        )
                        return ResolvedSlot(
                            slot=canon,
                            cli=rule.cli,
                            tier=tier,
                            model_id=canonical_pin,
                            effective_model=canonical_pin,
                            model_family=fam,
                            quota_bucket=quota_for(canonical_pin),
                            source="pin",
                            score=1.0,
                            pinned=True,
                        )
                    strict_pin = bool(ms_cfg.get("strict_pin", False))
                    if strict_pin:
                        fam = self.model_effective_family(rule.cli, pin_id, default_family=rule.family)
                        return ResolvedSlot(
                            slot=canon,
                            cli=rule.cli,
                            tier=tier,
                            model_id=pin_id,
                            effective_model=pin_id,
                            model_family=fam,
                            quota_bucket=quota_for(pin_id),
                            source="pin",
                            score=0.0,
                            pinned=True,
                            warning=(
                                f"Pinned model '{pin_id}' for '{canon}' is absent from {rule.cli} catalog "
                                "(kept because strict_pin=true)"
                            ),
                        )
                    pin_warning = (
                        f"Pinned model '{pin_id}' for '{canon}' is absent from {rule.cli} catalog; "
                        "falling back to adaptive selection"
                    )
        if pin_warning and rule.policy == "pin":
            restored_policy = _restored_pin_policy(ms_cfg, canon, rule.policy)
            if restored_policy != rule.policy:
                rule = replace(rule, policy=restored_policy)
            policy = rule.effective_policy()

        # Precedence 4: Legacy `config.json` `cursor_models` / `cursor_unified_models`
        if rule.cli == "cursor-agent":
            legacy_key = "cursor_unified_models" if use_unified else "cursor_models"
            legacy_map = cfg.get(legacy_key)
            if isinstance(legacy_map, Mapping):
                legacy_val = legacy_map.get(canon) or legacy_map.get(raw.lower())
                if isinstance(legacy_val, str) and legacy_val.strip():
                    mid = legacy_val.strip()
                    if (
                        not self.disabled_model_reason(rule.cli, mid)
                        and provider_allowed(mid)
                        and not _excluded_by_explicit_policy(mid)
                    ):
                        fam = detect_model_family(mid)
                        warn = pin_warning
                        if cli_entry is not None and cli_entry.ok and cli_entry.models and not _catalog_contains_model(cli_entry, mid):
                            miss_msg = f"Legacy config model '{mid}' for '{canon}' is absent from {rule.cli} catalog"
                            warn = f"{warn}; {miss_msg}" if warn else miss_msg
                        return ResolvedSlot(
                            slot=canon,
                            cli=rule.cli,
                            tier=tier,
                            model_id=mid,
                            effective_model=mid,
                            model_family=fam if fam not in ("", "unknown", "any") else rule_concrete_family,
                            quota_bucket=quota_for(mid),
                            source="legacy_config",
                            score=1.0,
                            pinned=True,
                            warning=warn,
                        )

        # Precedence 5: Native slots omit `--model` and track the discovered default.
        use_native = policy == "native"
        live_claude_default, _ = (
            claude_default_and_aliases(env=self._env)
            if (use_native and rule.cli == "claude")
            else ("", {})
        )
        raw_default_mid, raw_default_provider = self.raw_native_default(rule.cli) if use_native else ("", "")
        confirmed_cat_default = (
            cat.default_model_for(rule.cli)
            if (cat is not None and use_native and (cli_entry is None or not cli_entry.snapshot_unconfirmed))
            else ""
        )
        native_default = raw_default_mid or live_claude_default or confirmed_cat_default
        slot_excludes = (*rule.exclude_patterns, *global_excludes)
        native_excludes = (*self.explicit_slot_exclude_patterns(rule), *global_excludes)
        native_blocked_reason = ""
        if use_native and native_default:
            native_prov_ok = (
                _provider_allowed(rule, native_default, raw_default_provider)
                if raw_default_provider
                else provider_allowed(native_default)
            )
            if not native_prov_ok:
                native_blocked_reason = f"Native default '{native_default}' for '{canon}' is disallowed by provider policy"
                use_native = False
            elif disabled_native := self._configured_model_disabled_reason(rule.cli, native_default):
                native_blocked_reason = disabled_native
                use_native = False
            elif native_excludes and (
                any(_matches_pattern(native_default, pat) for pat in native_excludes)
                or (rule.cli == "claude" and self._claude_alias_matches_patterns(native_default, native_excludes))
            ):
                native_blocked_reason = f"Native default '{native_default}' for '{canon}' is excluded by slot policy"
                use_native = False
        elif use_native:
            if rule.cli == "omp" and canon not in DEFAULT_SLOT_RULES:
                return ResolvedSlot(
                    slot=canon,
                    cli=rule.cli,
                    tier=tier,
                    model_id="",
                    effective_model="",
                    model_family=rule_concrete_family,
                    quota_bucket=quota_for(""),
                    source="unavailable",
                    score=0.0,
                    pinned=False,
                    warning=f"Native default for OMP slot '{canon}' is unconfirmed",
                    candidates_considered=len(cli_models),
                )
            use_native = not has_selection_policy()
        if use_native:
            if native_default:
                fam = self.native_model_family(rule.cli, native_default, default_family=rule_concrete_family)
            elif rule.cli == "claude" and cli_models and (rule.family or "").strip().lower() != "any":
                alias_fams = {
                    m.family
                    for m in cli_models
                    if m.model_id.lower() in CLAUDE_ROLLING_ALIASES and m.family not in ("", "unknown", "any")
                }
                fam = next(iter(alias_fams)) if len(alias_fams) == 1 else rule_concrete_family
            else:
                fam = rule_concrete_family
            stat = _lookup_model_telemetry(telemetry, rule.cli, native_default, slot=canon)
            score = round(stat.reliability, 2) if (stat is not None and stat.total >= 3) else DEFAULT_RELIABILITY_PRIOR
            warn = pin_warning
            if _is_stat_degraded(stat):
                deg_msg = f"Native default '{native_default}' for '{canon}' is empirically degraded"
                warn = f"{warn}; {deg_msg}" if warn else deg_msg
            return ResolvedSlot(
                slot=canon,
                cli=rule.cli,
                tier=tier,
                model_id="",
                effective_model=native_default,
                model_family=fam,
                quota_bucket=quota_for(native_default),
                source="native",
                score=score,
                pinned=False,
                warning=warn,
                candidates_considered=len(cli_models),
            )

        unified_cursor_mid = use_unified and rule == DEFAULT_SLOT_RULES["cursor-mid"]
        raw_prio = ms_cfg.get("provider_priority")
        cli_prio: tuple[str, ...] = ()
        if isinstance(raw_prio, Mapping):
            p_val = raw_prio.get(rule.cli)
            if isinstance(p_val, (list, tuple)):
                cli_prio = tuple(str(x) for x in p_val if str(x).strip())
        # Precedence 6: Live/cached catalog rule engine
        if cli_models and rule.cli == "claude":
            eligible_cli_models: list[DiscoveredModel] = []
            for m in cli_models:
                if self._configured_model_disabled_reason(rule.cli, m.model_id):
                    continue
                if self._claude_alias_matches_patterns(m.model_id, slot_excludes):
                    continue
                alias = _claude_rolling_alias(m.model_id)
                live_target = str(live_claude_aliases.get(alias) or "").strip() if alias else ""
                if live_target:
                    live_prov = _provider_domain(live_target, "")
                    live_fam = detect_model_family(live_target)
                    updates: dict[str, Any] = {}
                    if live_prov and live_prov != m.provider:
                        updates["provider"] = live_prov
                    if live_fam not in ("", "unknown") and live_fam != m.family:
                        updates["family"] = live_fam
                    if updates:
                        m = replace(m, **updates)
                eligible_cli_models.append(m)
        else:
            eligible_cli_models = cli_models
        ranked = rank_candidates(
            rule,
            eligible_cli_models,
            telemetry=telemetry,
            provider_priority=cli_prio,
            global_exclude_patterns=global_excludes,
        ) if eligible_cli_models else []
        canary_id = rule.canary_model.lower() if policy == "canary" else ""
        source = "catalog"
        best_index = 0
        if ranked and policy == "canary":
            canary_matched = _selector_matching_ids(
                (m for _, m in ranked), canary_id, cli=rule.cli, known_model_ids=known_ids,
            )
            canary_index = next(
                (i for i, (_, model) in enumerate(ranked) if model.model_id.lower() in canary_matched),
                None,
            )
            if canary_index is not None and ranked[canary_index][0][1] and self._select_canary(rule, attempt_id=attempt_id):
                best_index, source = canary_index, "canary"
            else:
                if canary_matched:
                    ranked = [
                        item for item in ranked
                        if item[1].model_id.lower() not in canary_matched
                    ]
                stable_id = rule.previous_stable.lower()
                stable_matched = _selector_matching_ids(
                    (m for _, m in ranked), stable_id, cli=rule.cli, known_model_ids=known_ids,
                )
                best_index = next((
                    i for i, (key, model) in enumerate(ranked)
                    if key[1] and model.model_id.lower() in stable_matched
                ), 0)
        elif ranked and unified_cursor_mid:
            # Unified Cursor sets xHigh at launch, so the base ID carries no effort suffix.
            top_key = ranked[0][0]
            best_index = next((
                i for i, (key, model) in enumerate(ranked)
                if key[1] and (not cli_prio or key[0] == top_key[0]) and key[2] == top_key[2] and not model.fast
                and model.model_id.rsplit("/", 1)[-1].lower() == CURSOR_MID_UNIFIED_MODEL
            ), 0)
        if ranked:
            best_key, best = ranked.pop(best_index)
            warn = pin_warning
            if best_key[1] == 0:
                deg_msg = f"All matching candidates for '{canon}' are empirically degraded"
                warn = f"{warn}; {deg_msg}" if warn else deg_msg
            fam = best.family if best.family not in ("", "unknown", "any") else rule_concrete_family
            return ResolvedSlot(
                slot=canon,
                cli=rule.cli,
                tier=tier,
                model_id=best.model_id,
                effective_model=best.model_id,
                model_family=fam,
                quota_bucket=quota_for(best.model_id),
                source=source,
                score=float(best_key[7]),
                pinned=False,
                warning=warn,
                candidates_considered=len(ranked) + 1,
                runners_up=tuple(m.model_id for _, m in ranked[:3]),
            )

        # Precedence 7: Active same-family fallback (never resurrect retired dead names) -> Static fallback
        fb = rule.fallback_model
        if not fb and (legacy_fallback := FALLBACK_SLOT_MODELS.get(canon)) and not has_selection_policy():
            fb = legacy_fallback
        unavailable_warning = native_blocked_reason
        if unified_cursor_mid and (cli_entry is None or not (cli_entry.ok or cli_models)):
            fb = CURSOR_MID_UNIFIED_MODEL
        elif (unified_cursor_mid or (rule.cli == "cursor-agent" and fb.lower() == CURSOR_MID_UNIFIED_MODEL)) and (
            cli_entry is not None and (cli_entry.ok or cli_models) and not _catalog_contains_model(cli_entry, fb)
        ):
            unavailable_warning = f"No catalog model matches '{canon}' on Cursor"
            fb = ""
        if rule.cli == "grok" and self._grok_model_disallowed(fb, _find_catalog_model(cli_models, fb)):
            fb = GROK_CLI_FALLBACK_MODEL
        lineage = rule.lineage.strip().lower()
        if fb and lineage and policy in ("track_family", "canary") and not _matches_lineage(
            parse_model_attributes(rule.cli, fb), lineage,
        ):
            unavailable_warning = f"Fallback model '{fb}' does not match the lineage of '{canon}'"
            fb = ""
        if fb and _subfamily_is_locked(rule):
            allowed_subs = {s.lower() for s in rule.subfamilies}
            if parse_model_attributes(rule.cli, fb).subfamily.lower() not in allowed_subs:
                unavailable_warning = f"Fallback model '{fb}' does not match the subfamily of '{canon}'"
                fb = ""
        fb_matches = _find_catalog_models(cli_models, fb, cli=rule.cli, known_model_ids=known_ids) if fb else []
        fb_now = time.time()
        all_excludes = (*rule.exclude_patterns, *global_excludes)
        if fb and fb_matches:
            live_matches = [m for m in fb_matches if not _is_retired_model(m, fb_now)]
            if not live_matches:
                unavailable_warning = f"Fallback model '{fb}' for '{canon}' is retired"
                fb = ""
            else:
                non_excluded = [
                    m for m in live_matches
                    if not any(_matches_pattern(name, pat) for name in (fb, m.model_id) for pat in all_excludes)
                    and not (
                        rule.cli == "claude"
                        and (
                            self._claude_alias_matches_patterns(fb, all_excludes)
                            or self._claude_alias_matches_patterns(m.model_id, all_excludes)
                        )
                    )
                ]
                if not non_excluded:
                    unavailable_warning = f"Fallback model '{fb}' for '{canon}' is excluded by slot policy"
                    fb = ""
                else:
                    allowed = [
                        m for m in non_excluded
                        if _provider_allowed(rule, m.model_id, self.model_effective_provider(rule.cli, m.model_id, m.provider))
                        and provider_allowed(fb)
                        and not self.disabled_model_reason(rule.cli, fb)
                        and not self.disabled_model_reason(rule.cli, m.model_id)
                    ]
                    if not allowed:
                        unavailable_warning = f"Fallback model '{fb}' for '{canon}' is disallowed by slot policy"
                        fb = ""
                    else:
                        fb = allowed[0].model_id
        elif fb:
            if not provider_allowed(fb):
                unavailable_warning = f"Fallback model '{fb}' for '{canon}' is disallowed by provider policy"
                fb = ""
            elif disabled_reason := self.disabled_model_reason(rule.cli, fb):
                unavailable_warning = f"Fallback model '{fb}' for '{canon}' was rejected: {disabled_reason}"
                fb = ""
            elif any(_matches_pattern(fb, pat) for pat in all_excludes) or (
                rule.cli == "claude" and self._claude_alias_matches_patterns(fb, all_excludes)
            ):
                unavailable_warning = f"Fallback model '{fb}' for '{canon}' is excluded by slot policy"
                fb = ""
        canary_catalog_ids = (
            (_selector_matching_ids(cli_models, canary_id, cli=rule.cli, known_model_ids=known_ids) | {canary_id})
            if (canary_id and cli_models)
            else ({canary_id} if canary_id else set())
        )
        if fb and canary_id and (
            (fb.lower() in canary_catalog_ids)
            if cli_models
            else _model_id_matches_selector(fb, canary_id, cli=rule.cli)
        ):
            unavailable_warning = f"No stable model is available for '{canon}'"
            fb = ""

        if (
            cli_entry is not None
            and (cli_entry.ok or cli_entry.snapshot_unconfirmed)
            and cli_entry.models
            and (not fb or not _catalog_contains_model(cli_entry, fb, cli=rule.cli))
        ):
            same_family_rule = replace(rule, include_patterns=tuple(
                pattern for pattern in rule.include_patterns if not _is_literal_or_version_locked_pattern(pattern)
            ))
            relaxed = rank_candidates(
                same_family_rule,
                (
                    model for model in eligible_cli_models
                    if model.model_id.lower() not in canary_catalog_ids
                ),
                telemetry=telemetry,
                provider_priority=cli_prio,
                global_exclude_patterns=global_excludes,
            )
            if relaxed:
                best_key, best = relaxed.pop(0)
                fb_desc = (
                    f"Fallback model '{fb}' is absent from {rule.cli} catalog"
                    if fb
                    else f"No exact catalog match for '{canon}'"
                )
                revive_msg = (
                    f"{fb_desc}; fell back to active {best.family or rule.family} candidate '{best.model_id}'"
                )
                warn = f"{pin_warning}; {revive_msg}" if pin_warning else revive_msg
                fam = best.family if best.family not in ("", "unknown", "any") else rule_concrete_family
                return ResolvedSlot(
                    slot=canon,
                    cli=rule.cli,
                    tier=tier,
                    model_id=best.model_id,
                    effective_model=best.model_id,
                    model_family=fam,
                    quota_bucket=quota_for(best.model_id),
                    source="catalog_fallback",
                    score=float(best_key[7]),
                    pinned=False,
                    warning=warn,
                    candidates_considered=len(relaxed) + 1,
                    runners_up=tuple(m.model_id for _, m in relaxed[:3]),
                )

        confirmed_empty = (
            cli_entry is not None
            and cli_entry.ok
            and not cli_entry.snapshot_unconfirmed
            and not cli_entry.models
            and not cli_entry.default_model
        )
        if (
            fb
            and (has_selection_policy() or confirmed_empty)
            and cli_entry is not None
            and cli_entry.ok
            and not cli_entry.snapshot_unconfirmed
            and not _catalog_contains_model(cli_entry, fb, cli=rule.cli)
        ):
            unavailable_warning = f"Fallback model '{fb}' is absent from confirmed {rule.cli} catalog"
            fb = ""

        unavailable = not fb and bool(unavailable_warning or has_selection_policy() or confirmed_empty)
        if unavailable and not unavailable_warning:
            unavailable_warning = f"No eligible model or fallback is available for '{canon}'"
        fam = self.model_effective_family(rule.cli, fb, default_family=rule_concrete_family) if fb else rule_concrete_family
        return ResolvedSlot(
            slot=canon,
            cli=rule.cli,
            tier=tier,
            model_id=fb,
            effective_model=fb,
            model_family=fam,
            quota_bucket=quota_for(fb),
            source="unavailable" if unavailable else "fallback",
            score=0.0,
            pinned=False,
            warning="; ".join(filter(None, (pin_warning, unavailable_warning))),
            candidates_considered=0,
        )

    def resolve_all(
        self,
        *,
        cli: str | None = None,
        tier: str | None = None,
        telemetry: Mapping[str, RunnerTelemetryStats] | None = None,
        refresh: bool = False,
        unified_cursor: bool | None = None,
    ) -> list[ResolvedSlot]:
        """Resolve all configured slots, optionally filtered by CLI or intent tier."""
        if refresh:
            self.catalog(refresh=True)
        all_rules = self.rules()
        if tier is not None:
            tier_low = tier.strip().lower()
            tier_map = self.tiers()
            if tier_low in tier_map:
                slot_names = [s for s in tier_map[tier_low] if s in all_rules]
            else:
                slot_names = [name for name, rule in all_rules.items() if rule.tier.lower() == tier_low]
            if tier_low == "audit":
                cat = self.catalog(refresh=False)
                unified_cursor, cursor_readonly = self.cursor_capabilities(unified_cursor, catalog=cat)
                slot_names = [
                    s
                    for s in slot_names
                    if all_rules[s].readonly_capable and (all_rules[s].cli != "cursor-agent" or cursor_readonly)
                ]
        else:
            slot_names = list(all_rules.keys())

        if cli is not None:
            norm_cli = _normalize_cli_name(cli)
            slot_names = [s for s in slot_names if _normalize_cli_name(all_rules[s].cli) == norm_cli]

        return [
            self.resolve_slot(
                name,
                telemetry=telemetry,
                refresh=False,
                unified_cursor=unified_cursor,
            )
            for name in slot_names
        ]


# ---------------------------------------------------------------------------
# Atomic Pin / Unpin Config Helpers
# ---------------------------------------------------------------------------


def _load_config_dict(path: Path) -> dict[str, Any]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, ValueError):
        return {}


def _slot_policy_sections(ms_section: Mapping[str, Any], slot: str) -> Iterable[dict[str, Any]]:
    slots = ms_section.get("slots")
    if not isinstance(slots, Mapping):
        return
    for key, override in slots.items():
        if canonical_slot(str(key)) != slot or not isinstance(override, dict):
            continue
        if "policy" in override:
            yield override
        binding = override.get("binding")
        if isinstance(binding, dict) and "policy" in binding:
            yield binding


_SIM_STATUSES = ("proposed", "observed", "rejected")
_SIM_CONTEXT_FIELDS = ("model_family", "cli", "bench_or_verify_cmd", "subject_repo")


def sim_log_path(home: Path | None = None) -> Path:
    base = Path(home) if home is not None else hflow_home()
    return base / "adapt" / "sim.jsonl"


def adapt_events_path(home: Path | None = None) -> Path:
    return sim_log_path(home).with_name("events.jsonl")


def _normalize_sim_record(record: dict[str, Any]) -> dict[str, Any]:
    status = str(record.get("status") or "proposed").strip().lower()
    if status not in _SIM_STATUSES:
        raise ValueError(f"Invalid harness edit status: {status!r}")
    context_raw = record.get("eval_context") if isinstance(record.get("eval_context"), dict) else {}
    context = {name: str(context_raw.get(name) or "") for name in _SIM_CONTEXT_FIELDS}
    edit_id = str(record.get("edit_id") or "").strip() or new_id("edit")
    return {
        "edit_id": edit_id,
        "problem_cluster": str(record.get("problem_cluster") or ""),
        "predicted_outcome": str(record.get("predicted_outcome") or ""),
        "observed_outcome": str(record.get("observed_outcome") or ""),
        "eval_context": context,
        "diff_ref": str(record.get("diff_ref") or ""),
        "status": status,
    }


def _append_jsonl(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    with path.open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")


def append_harness_edit(record: dict[str, Any], *, home: Path | None = None) -> dict[str, Any]:
    """Append one SIM quadruplet to ``$HFLOW_HOME/adapt/sim.jsonl``."""
    stored = _normalize_sim_record(dict(record))
    _append_jsonl(sim_log_path(home), stored)
    return stored


def _iter_sim_records(home: Path | None = None):
    path = sim_log_path(home)
    if not path.is_file():
        return
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            parsed = json.loads(stripped)
        except ValueError:
            continue
        if isinstance(parsed, dict):
            yield parsed


def has_observed_sim_evidence(
    model_family: str,
    *,
    home: Path | None = None,
    problem_cluster: str = "",
) -> bool:
    """True when an observed SIM row exists for this model family."""
    family = str(model_family or "").strip().lower()
    if not family:
        return False
    cluster = str(problem_cluster or "").strip()
    for row in _iter_sim_records(home):
        if str(row.get("status") or "").strip().lower() != "observed":
            continue
        if cluster and str(row.get("problem_cluster") or "") != cluster:
            continue
        context = row.get("eval_context") if isinstance(row.get("eval_context"), dict) else {}
        if str(context.get("model_family") or "").strip().lower() == family:
            return True
    return False


class HarnessMigrationBlocked(ValueError):
    """Cross-model harness edit rejected because the target family has no observed SIM evidence."""

    def __init__(self, message: str, event: dict[str, Any]):
        super().__init__(message)
        self.event = event
        self.exit_code = 1


def guard_cross_model_migration(
    *,
    source_model_family: str,
    target_model_family: str,
    home: Path | None = None,
    cli: str = "",
    slot: str = "",
    model_id: str = "",
    subject_repo: str = "",
    bench_or_verify_cmd: str = "",
) -> None:
    """Reject a cross-family apply until the target family has an observed SIM row."""
    source = str(source_model_family or "").strip().lower()
    target = str(target_model_family or "").strip().lower()
    if not source or source == target:
        return
    if has_observed_sim_evidence(target, home=home):
        return
    event = {
        "type": "harness_edit.blocked",
        "reason": "missing_observed_sim_evidence",
        "source_model_family": source,
        "target_model_family": target,
        "cli": cli,
        "slot": slot,
        "model_id": model_id,
    }
    append_harness_edit(
        {
            "problem_cluster": "cross_model_migration",
            "predicted_outcome": f"transfer {source} -> {target}",
            "observed_outcome": "",
            "eval_context": {
                "model_family": target,
                "cli": cli,
                "bench_or_verify_cmd": bench_or_verify_cmd,
                "subject_repo": subject_repo,
            },
            "diff_ref": slot or model_id,
            "status": "rejected",
        },
        home=home,
    )
    _append_jsonl(adapt_events_path(home), event)
    raise HarnessMigrationBlocked(
        f"Cross-model migration {source} -> {target} blocked: no observed SIM evidence for {target}",
        event,
    )


# ---------------------------------------------------------------------------
# Model discovery registration helpers
# ---------------------------------------------------------------------------


_REGISTER_SLOT_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,47}$")
_REGISTER_RESERVED_SLOTS = frozenset({"mid", "mock", "all", "high", "low", "audit", "auto"})
_REGISTER_EFFORT_RANK = {
    "xhigh": 6,
    "high": 5,
    "max": 4,
    "medium": 3,
    "low": 2,
    "minimal": 1,
    "none": 0,
    "": 0,
}


def suggest_slot_id(
    cli: str,
    model_id: str,
    *,
    existing_slots: Iterable[str] = (),
    family: str = "",
    subfamily: str = "",
) -> str:
    """Suggest a stable, collision-free logical slot name for a discovered model."""
    cli_name = "cursor" if _normalize_cli_name(cli) == "cursor-agent" else _normalize_cli_name(cli)
    cli_name = re.sub(r"[^a-z0-9-]+", "-", cli_name.lower()).strip("-") or "model"
    _, leaf, _, _ = _split_model_parts(strip_ansi_and_invisibles(str(model_id or "")).strip())
    core = re.sub(
        r"(?:[-_.](?:xhigh|high|medium|low|max|minimal|none|fast|thinking|think))+$",
        "",
        leaf,
        flags=re.IGNORECASE,
    )
    core = re.sub(
        r"(?:^|[-_.])(?:xhigh|high|medium|low|max|minimal|none|fast|thinking|think)(?=$|[-_.])",
        "-",
        core,
        flags=re.IGNORECASE,
    )
    preferred = str(subfamily or "").strip() or core or str(family or "").strip() or "model"
    slug = re.sub(r"[^a-z0-9]+", "-", preferred.lower()).strip("-")
    if not slug:
        slug = "model"
    candidate = f"{cli_name}-{slug}"
    candidate = re.sub(r"-+", "-", candidate)[:48].rstrip("-")
    if candidate in _REGISTER_RESERVED_SLOTS or not _REGISTER_SLOT_RE.fullmatch(candidate):
        candidate = f"{cli_name}-model"[:48].rstrip("-")

    used = {canonical_slot(str(item)).strip().lower() for item in existing_slots if str(item).strip()}
    used.update(_REGISTER_RESERVED_SLOTS)
    base = candidate
    if canonical_slot(candidate) not in used:
        return candidate
    number = 2
    while True:
        suffix = f"-{number}"
        prefix = base[: 48 - len(suffix)].rstrip("-")
        candidate = f"{prefix}{suffix}"
        if canonical_slot(candidate) not in used and _REGISTER_SLOT_RE.fullmatch(candidate):
            return candidate
        number += 1


def _enrich_registration_model(model: DiscoveredModel) -> DiscoveredModel:
    """Backfill subfamily/family/effort/version on cached catalog rows when newer token rules exist."""
    sub = str(model.subfamily or "").strip().lower()
    fam = str(model.family or "").strip().lower()
    if sub and fam not in {"", "unknown"} and model.version:
        return model
    parsed = parse_model_attributes(
        model.cli,
        model.model_id,
        display_name=model.display_name,
        provider=model.provider,
    )
    return replace(
        model,
        family=parsed.family if fam in {"", "unknown"} else model.family,
        subfamily=parsed.subfamily if not sub else model.subfamily,
        version=model.version or parsed.version,
        effort=model.effort or parsed.effort,
    )


def infer_slot_tier(model: DiscoveredModel) -> str:
    """Infer an intent tier from model capability and effort metadata."""
    enriched = _enrich_registration_model(model)
    model_text = f"{enriched.model_id} {enriched.family} {enriched.subfamily}".lower()
    light_tokens = ("mini", "nano", "haiku", "flash", "lite", "small")
    if enriched.fast or any(re.search(rf"(?:^|[-_. ]){re.escape(token)}(?:$|[-_. ])", model_text) for token in light_tokens):
        return "low"
    subfamily = str(enriched.subfamily or "").strip().lower()
    if subfamily in {"helium", "hydrogen"} or any(
        re.search(rf"(?:^|[-_. ]){tok}(?:$|[-_. ])", model_text) for tok in ("helium", "hydrogen")
    ):
        return "mid"
    flagship_tokens = ("opus", "neon", "carbon", "argon", "astra", "sol", "codex", "reasoner", "large", "pro")
    if any(re.search(rf"(?:^|[-_. ]){re.escape(token)}(?:$|[-_. ])", model_text) for token in flagship_tokens):
        return "high"
    effort = _registration_effort(enriched)
    if effort in {"xhigh", "max"} or re.search(r"(?:^|[-_.])(?:xhigh|max)(?:$|[-_.])", model_text):
        return "high"
    return "mid"


def _registration_model_id_equal(left: str, right: str) -> bool:
    a = strip_ansi_and_invisibles(str(left or "")).strip().lower()
    b = strip_ansi_and_invisibles(str(right or "")).strip().lower()
    if not a or not b:
        return False
    return a == b or a.endswith("/" + b) or b.endswith("/" + a)


def _registration_base_slug_from_id(model_id: str) -> str:
    _, leaf, _, _ = _split_model_parts(str(model_id or ""))
    base = re.sub(
        r"(?:^|[-_.])(?:xhigh|high|medium|low|max|minimal|none|fast|thinking|think)(?=$|[-_.])",
        "-",
        leaf.lower(),
    )
    return re.sub(r"[-_.]+", "-", base).strip("-") or leaf.lower()


def _registration_base_slug(model: DiscoveredModel) -> str:
    return _registration_base_slug_from_id(model.model_id)


def _registration_version(model: DiscoveredModel) -> tuple[int, ...]:
    return tuple(model.version) or tuple(extract_version(model.model_id))


def _registration_effort(model: DiscoveredModel) -> str:
    effort = _normalize_effort_label(model.effort)
    if effort:
        return effort
    _, leaf, _, overrides = _split_model_parts(model.model_id)
    return _extract_effort(leaf.lower(), model.display_name.lower(), overrides)


def _registration_include_patterns(model: DiscoveredModel) -> list[str]:
    for value in (model.subfamily, _registration_base_slug(model), model.family):
        cleaned = re.sub(r"[^a-z0-9-]+", "-", str(value or "").strip().lower()).strip("-")
        if cleaned and cleaned not in {"unknown", "any"}:
            return [f"*{cleaned}*"]
    return ["*model*"]


def discover_unregistered_models(
    stack: ModelStack | None = None,
    *,
    cli: str | None = None,
    include_fast: bool = False,
    include_disabled: bool = False,
    refresh: bool = False,
) -> list[dict[str, Any]]:
    """Return catalog models that are not currently covered by an active slot."""
    target_stack = stack or ModelStack()
    norm_cli = _normalize_cli_name(cli) if cli else None
    try:
        if refresh:
            target_stack.catalog(refresh=True)
        catalog = target_stack._base_catalog()
        if catalog is None:
            catalog = target_stack.catalog(refresh=False)
    except Exception:
        catalog = None
    if catalog is None:
        return []

    executors = target_stack.executors()
    rules = target_stack.rules()
    active_ids_by_cli: dict[str, list[str]] = {}
    active_slugs_by_cli: dict[str, set[tuple[str, str]]] = {}

    def _record_active(slot_cli: str, mid_val: str) -> None:
        c = _normalize_cli_name(slot_cli)
        cleaned = strip_ansi_and_invisibles(str(mid_val or "")).strip()
        if not c or not cleaned:
            return
        active_ids_by_cli.setdefault(c, []).append(cleaned)
        prov = _provider_domain(cleaned).strip().lower()
        slug = _registration_base_slug_from_id(cleaned)
        active_slugs_by_cli.setdefault(c, set()).add((prov, slug))

    try:
        resolved = target_stack.resolve_all(cli=norm_cli, refresh=False)
    except Exception:
        resolved = []
    for item in resolved:
        _record_active(item.cli, item.model_id)
        _record_active(item.cli, item.effective_model)
    ms_cfg = target_stack._ms_config()
    pins = ms_cfg.get("pins") if isinstance(ms_cfg, Mapping) else None
    if isinstance(pins, Mapping):
        for slot_name, model_id in pins.items():
            canon_slot = canonical_slot(str(slot_name))
            rule = rules.get(canon_slot)
            if rule is not None and isinstance(model_id, str):
                _record_active(rule.cli, model_id)

    global_excludes = target_stack._global_exclude_patterns()
    candidates: list[DiscoveredModel] = []
    for entry_name, entry in catalog.clis.items():
        norm_entry_cli = _normalize_cli_name(entry_name)
        if norm_cli and norm_entry_cli != norm_cli:
            continue
        meta = executors.get(norm_entry_cli) or {}
        if not bool(meta.get("enabled", True)):
            continue
        cli_active_ids = active_ids_by_cli.get(norm_entry_cli, ())
        cli_active_slugs = active_slugs_by_cli.get(norm_entry_cli, set())
        for raw_model in entry.models:
            model = _enrich_registration_model(raw_model)
            model_cli = _normalize_cli_name(model.cli or norm_entry_cli)
            if model_cli != norm_entry_cli:
                model = replace(model, cli=norm_entry_cli)
            if _is_retired_model(model, time.time()):
                continue
            if str(model.visibility or "list").strip().lower() in {"hidden", "hide"}:
                continue
            if not include_fast and model.fast:
                continue
            if norm_entry_cli == "cursor-agent" and is_banned_cursor_model(model.model_id):
                continue
            if norm_entry_cli == "grok" and _is_disallowed_catalog_grok_model(model):
                continue
            if global_excludes and any(_matches_pattern(model.model_id, pat) for pat in global_excludes):
                continue
            disabled_reason = target_stack._configured_model_disabled_reason(norm_entry_cli, model.model_id)
            if disabled_reason and not include_disabled:
                continue
            if any(_registration_model_id_equal(model.model_id, bound) for bound in cli_active_ids):
                continue
            prov = str(model.provider or _provider_domain(model.model_id)).strip().lower()
            slug = _registration_base_slug(model)
            if (prov, slug) in cli_active_slugs or ("", slug) in cli_active_slugs:
                continue
            candidates.append(model)

    grouped: dict[tuple[str, str, str], tuple[DiscoveredModel, str]] = {}
    for model in candidates:
        norm_cand_cli = _normalize_cli_name(model.cli)
        provider = str(model.provider or _provider_domain(model.model_id)).strip().lower()
        key = (norm_cand_cli, provider, _registration_base_slug(model))
        cand_disabled = target_stack._configured_model_disabled_reason(norm_cand_cli, model.model_id)
        current_pair = grouped.get(key)
        rank = (
            0 if cand_disabled else 1,
            _REGISTER_EFFORT_RANK.get(_registration_effort(model), 0),
            0 if model.fast else 1,
            0 if model.thinking else 1,
            _registration_version(model),
            model.model_id.lower(),
        )
        if current_pair is None:
            grouped[key] = (model, cand_disabled)
            continue
        current, current_disabled = current_pair
        current_rank = (
            0 if current_disabled else 1,
            _REGISTER_EFFORT_RANK.get(_registration_effort(current), 0),
            0 if current.fast else 1,
            0 if current.thinking else 1,
            _registration_version(current),
            current.model_id.lower(),
        )
        if rank > current_rank:
            grouped[key] = (model, cand_disabled)

    covered_family_keys: set[tuple[str, str, str]] = set()
    for rule in rules.values():
        r_cli = _normalize_cli_name(rule.cli)
        r_fam = str(rule.family or "").strip().lower()
        if r_fam in {"", "unknown", "any"}:
            continue
        if rule.subfamilies:
            for sf in rule.subfamilies:
                covered_family_keys.add((r_cli, r_fam, str(sf).strip().lower()))
        else:
            covered_family_keys.add((r_cli, r_fam, ""))
    for item in resolved:
        r_cli = _normalize_cli_name(item.cli)
        r_fam = str(item.model_family or "").strip().lower()
        eff = str(item.effective_model or item.model_id or "").strip()
        if r_fam not in {"", "unknown", "any"} and eff:
            r_parsed = parse_model_attributes(r_cli, eff, family=r_fam)
            covered_family_keys.add((r_cli, r_fam, str(r_parsed.subfamily or "").strip().lower()))
    existing_slots = set(rules) | target_stack.disabled_slots()
    output: list[dict[str, Any]] = []
    tier_order = {"high": 0, "mid": 1, "low": 2}
    ordered_pairs = sorted(
        grouped.values(),
        key=lambda pair: (
            _normalize_cli_name(pair[0].cli),
            tier_order.get(infer_slot_tier(pair[0]), 1),
            tuple(-int(value) for value in _registration_version(pair[0])),
            pair[0].model_id.lower(),
        ),
    )
    for model, disabled_reason in ordered_pairs:
        norm_model_cli = _normalize_cli_name(model.cli)
        meta = executors.get(norm_model_cli) or {}
        tier = infer_slot_tier(model)
        slot = suggest_slot_id(
            norm_model_cli,
            model.model_id,
            existing_slots=existing_slots,
            family=model.family,
            subfamily=model.subfamily,
        )
        existing_slots.add(slot)
        provider = str(model.provider or _provider_domain(model.model_id)).strip()
        quota = resolve_quota_bucket(
            norm_model_cli,
            model.model_id,
            executor_meta={**meta, "provider": provider},
        )
        is_disabled = bool(disabled_reason)
        output.append({
            "cli": norm_model_cli,
            "model_id": model.model_id,
            "display_name": model.display_name or model.model_id,
            "family": model.family,
            "subfamily": model.subfamily,
            "effort": _registration_effort(model),
            "provider": provider,
            "suggested_slot": slot,
            "suggested_tier": tier,
            "suggested_policy": "pin",
            "suggested_include_patterns": _registration_include_patterns(model),
            "quota_bucket": quota,
            "readonly_capable": bool(meta.get("supports_readonly")),
            "disabled": is_disabled,
            "disabled_reason": disabled_reason,
            "requires_force": is_disabled,
            "already_covered_family": (
                (norm_model_cli, str(model.family or "").strip().lower(), str(model.subfamily or "").strip().lower()) in covered_family_keys
                or (not model.subfamily and (norm_model_cli, str(model.family or "").strip().lower(), "") in covered_family_keys)
            ),
            "reason": (
                "已禁用模型（需 --force）/ disabled model (requires --force)"
                if is_disabled
                else "发现未注册模型 / unregistered model"
            ),
            "version": list(_registration_version(model)),
        })
    output.sort(
        key=lambda item: (
            item["cli"],
            tier_order.get(item["suggested_tier"], 1),
            tuple(-int(value) for value in item.get("version", ())),
            str(item["model_id"]).lower(),
        )
    )
    for item in output:
        item.pop("version", None)
    return output


def _replace_mapping_in_place(target: dict[str, Any], source: Mapping[str, Any]) -> None:
    """Copy ``source`` onto ``target`` while keeping existing nested dict/list identities."""
    for key in tuple(target):
        if key not in source:
            del target[key]
    for key, value in source.items():
        existing = target.get(key)
        if isinstance(existing, dict) and isinstance(value, dict):
            _replace_mapping_in_place(existing, value)
        elif isinstance(existing, list) and isinstance(value, list):
            existing[:] = list(value)
        else:
            target[key] = value


def _canonical_slot_keys(mapping: Mapping[Any, Any], slot_name: str) -> list[Any]:
    """Return mapping keys whose canonical slot name equals ``slot_name``."""
    return [key for key in mapping if canonical_slot(str(key)) == slot_name]


def _prior_slot_payload_for_overwrite(slots: Mapping[Any, Any], slot_name: str) -> Mapping[str, Any] | None:
    """Reuse the exact canonical slot payload, otherwise any matching alias/case-variant."""
    exact = slots.get(slot_name)
    if isinstance(exact, Mapping):
        return exact
    for key in _canonical_slot_keys(slots, slot_name):
        value = slots.get(key)
        if isinstance(value, Mapping):
            return value
    return None


def _drop_canonical_slot_keys(mapping: dict[Any, Any], slot_name: str) -> None:
    for key in _canonical_slot_keys(mapping, slot_name):
        del mapping[key]


def _canonicalize_slot_in_tier_pools(raw_tiers: Any, slot_name: str) -> None:
    """Rewrite this slot's alias/case-variant tier entries to the canonical name."""
    if not isinstance(raw_tiers, dict):
        return
    for tier_name, pool in list(raw_tiers.items()):
        if isinstance(pool, list):
            target = pool
        elif isinstance(pool, tuple):
            target = list(pool)
        else:
            continue
        rewritten: list[Any] = []
        inserted = False
        for item in target:
            if str(item).strip() and canonical_slot(str(item)) == slot_name:
                if not inserted:
                    rewritten.append(slot_name)
                    inserted = True
            else:
                rewritten.append(item)
        if isinstance(pool, list):
            pool[:] = rewritten
        else:
            raw_tiers[tier_name] = rewritten


def register_model_slot_into_config(
    cfg: dict[str, Any],
    cli: str,
    model_id: str,
    *,
    slot: str | None = None,
    tier: str | None = None,
    policy: str = "pin",
    add_to_tier: bool = True,
    tier_position: str = "append",
    extra_tiers: Sequence[str] = (),
    include_patterns: Sequence[str] | None = None,
    force: bool = False,
    overwrite: bool = False,
    catalog: CatalogSnapshot | None = None,
    catalog_file: Path | None = None,
) -> dict[str, Any]:
    """Mutate a config dictionary with a discovered model slot and resolve it."""
    if not isinstance(cfg, dict):
        raise TypeError("cfg must be a dict")
    norm_cli = _normalize_cli_name(str(cli or ""))
    if not norm_cli:
        raise ValueError("cli must be non-empty")
    mid = strip_ansi_and_invisibles(str(model_id or "")).strip()
    if not mid:
        raise ValueError("model_id must be non-empty")
    working = deepcopy(cfg)
    initial_ms = working.get("model_stack")
    if not isinstance(initial_ms, dict):
        initial_ms = {}
        working["model_stack"] = initial_ms
    selected_policy = str(policy or "").strip().lower()
    if selected_policy not in {"pin", "track_family"}:
        raise ValueError("policy must be 'pin' or 'track_family'")

    stack = ModelStack(catalog=catalog, config=working, catalog_file=catalog_file)
    meta = stack.executors().get(norm_cli)
    if meta is None:
        if not force:
            raise ValueError(f"Unknown CLI executor: {norm_cli}")
        meta = _custom_executor_defaults(norm_cli)
    if not bool(meta.get("enabled", True)) and not force:
        raise ValueError(f"Executor '{norm_cli}' is disabled in config")
    if norm_cli == "cursor-agent" and is_banned_cursor_model(mid) and not force:
        raise ValueError(f"Cursor model '{mid}' is blocked by policy (auto/composer); pass force=True to override")
    disabled_reason = stack._configured_model_disabled_reason(norm_cli, mid)
    if disabled_reason and not force:
        raise ValueError(disabled_reason)

    warning_parts: list[str] = []
    filtered_catalog = stack.catalog(refresh=False)
    raw_catalog = stack._base_catalog()
    raw_entry = raw_catalog.cli_entry(norm_cli) if raw_catalog is not None else None
    filtered_entry = filtered_catalog.cli_entry(norm_cli) if filtered_catalog is not None else None
    matched = _find_catalog_model(raw_entry.models, mid, cli=norm_cli) if raw_entry is not None else None
    if matched is None and filtered_entry is not None:
        matched = _find_catalog_model(filtered_entry.models, mid, cli=norm_cli)
    if norm_cli == "grok":
        grok_context = matched.context_tokens if matched is not None else None
        grok_disallowed = is_disallowed_grok_model(mid, context_tokens=grok_context)
        if matched is not None:
            grok_disallowed = grok_disallowed or _is_disallowed_catalog_grok_model(matched)
        if grok_disallowed and not force:
            raise ValueError(f"Grok model '{mid}' is disallowed by policy; pass force=True to override")
    covered = _registration_model_covered(
        mid, cli=norm_cli, raw_entry=raw_entry, filtered_entry=filtered_entry, meta=meta,
    )
    if raw_catalog is None and filtered_catalog is None and not covered:
        message = "No cached model catalog"
        if not force:
            raise ValueError(f"{message} (pass force=True to register anyway)")
        warning_parts.append(f"{message} (registered due to force=True)")
    elif not covered:
        entry = raw_entry or filtered_entry
        if entry is None or not entry.ok or not entry.models:
            message = f"No cached {norm_cli} catalog"
            if not force:
                raise ValueError(f"{message} (pass force=True to register anyway)")
            warning_parts.append(f"{message} (registered due to force=True)")
        else:
            message = f"Model '{mid}' not found in {norm_cli} catalog"
            if not force:
                raise ValueError(f"{message} (pass force=True to register anyway)")
            warning_parts.append(f"{message} (registered due to force=True)")
    parsed = _enrich_registration_model(matched) if matched is not None else parse_model_attributes(
        norm_cli,
        mid,
        family=str(meta.get("default_family") or "unknown"),
        provider=_provider_domain(mid),
    )
    family = str(parsed.family or detect_model_family(mid) or meta.get("default_family") or "unknown").strip().lower()
    subfamily = str(parsed.subfamily or "").strip().lower()
    readonly_capable = bool(meta.get("supports_readonly"))
    selected_tier = infer_slot_tier(parsed) if tier is None else str(tier).strip().lower()
    if selected_tier not in INTENT_TIERS:
        raise ValueError(f"Invalid tier: {selected_tier!r}")
    if selected_tier == "audit" and not readonly_capable and not force:
        raise ValueError("A non-readonly slot cannot be registered directly in the audit tier")
    if tier_position not in {"append", "prepend"}:
        raise ValueError("tier_position must be 'append' or 'prepend'")
    extras: list[str] = []
    for value in extra_tiers:
        name = str(value).strip().lower()
        if name not in INTENT_TIERS:
            raise ValueError(f"Invalid extra tier: {name!r}")
        if name not in extras and name != selected_tier:
            extras.append(name)

    slots = initial_ms.get("slots")
    if not isinstance(slots, dict):
        slots = {}
        initial_ms["slots"] = slots
    existing_names = list(slots) + list(stack.rules(include_disabled=True)) + list(stack.disabled_slots())
    slot_name = str(slot or "").strip().lower()
    if not slot_name:
        slot_name = suggest_slot_id(norm_cli, mid, existing_slots=existing_names, family=family, subfamily=subfamily)
    slot_name = canonical_slot(slot_name)
    if not _REGISTER_SLOT_RE.fullmatch(slot_name) or slot_name in _REGISTER_RESERVED_SLOTS:
        raise ValueError(f"Invalid slot name: {slot_name!r}")
    active_rules = stack.rules()
    disabled_set = stack.disabled_slots()
    disabled_was = slot_name in disabled_set
    if slot_name in active_rules and not overwrite and not disabled_was:
        raise ValueError(f"Slot '{slot_name}' already exists")
    raw_patterns = include_patterns
    if raw_patterns is None:
        patterns = _registration_include_patterns(parsed)
    elif isinstance(raw_patterns, str):
        patterns = [raw_patterns.strip()] if raw_patterns.strip() else []
    else:
        patterns = [str(value).strip() for value in raw_patterns if str(value).strip()]
    if not patterns:
        patterns = _registration_include_patterns(parsed)

    disabled_raw = initial_ms.get("disabled_slots")
    if isinstance(disabled_raw, (list, tuple)):
        kept_disabled = [value for value in disabled_raw if canonical_slot(str(value)) != slot_name]
        if kept_disabled:
            initial_ms["disabled_slots"] = kept_disabled
        else:
            initial_ms.pop("disabled_slots", None)

    existing_payload = _prior_slot_payload_for_overwrite(slots, slot_name) if overwrite else None
    payload = dict(existing_payload) if isinstance(existing_payload, Mapping) else {}
    _drop_canonical_slot_keys(slots, slot_name)
    payload.update({
        "cli": norm_cli,
        "tier": selected_tier,
        "family": family,
        "quota_bucket": resolve_quota_bucket(norm_cli, mid, executor_meta={**meta, "provider": parsed.provider}),
        "include_patterns": patterns,
        "subfamilies": [subfamily] if subfamily else [],
        "prefer_native": False,
        "exclude_no_zdr": True,
        "fallback_model": mid,
        "readonly_capable": readonly_capable,
        "policy": selected_policy,
    })
    if payload["policy"] == "track_family":
        payload["exclude_patterns"] = list(DEFAULT_EXCLUDE_PATTERNS)
        payload["effort_preference"] = list(DEFAULT_EFFORT_PREFERENCE)
        payload["fast_preference"] = "avoid"
    slots[slot_name] = payload

    pins = initial_ms.get("pins")
    if not isinstance(pins, dict):
        pins = {}
        initial_ms["pins"] = pins
    _drop_canonical_slot_keys(pins, slot_name)
    if payload["policy"] == "pin":
        pins[slot_name] = mid

    tiers_updated: list[str] = []
    if add_to_tier:
        raw_tiers = initial_ms.get("tiers")
        if isinstance(raw_tiers, Mapping):
            tier_map: dict[str, list[str]] = {
                str(name).strip().lower(): list(values)
                for name, values in raw_tiers.items()
                if isinstance(values, (list, tuple))
            }
        else:
            tier_map = {name: list(values) for name, values in INTENT_TIERS.items()}
        target_tiers = [selected_tier, *extras]
        for target in target_tiers:
            if target == "audit" and not readonly_capable and not force:
                warning_parts.append(f"Skipped audit tier for non-readonly slot '{slot_name}'")
                continue
            values = [canonical_slot(str(value)) for value in tier_map.get(target, []) if str(value).strip()]
            values = [value for index, value in enumerate(values) if value and value not in values[:index]]
            if slot_name not in values:
                if tier_position == "prepend":
                    values.insert(0, slot_name)
                else:
                    values.append(slot_name)
                tiers_updated.append(target)
            tier_map[target] = values
        initial_ms["tiers"] = tier_map
    _canonicalize_slot_in_tier_pools(initial_ms.get("tiers"), slot_name)

    resolved_stack = ModelStack(catalog=catalog, config=working, catalog_file=catalog_file)
    resolved = resolved_stack.resolve_slot(slot_name)
    _replace_mapping_in_place(cfg, working)
    return {
        "ok": True,
        "dry_run": False,
        "slot": slot_name,
        "cli": norm_cli,
        "model_id": mid,
        "tier": selected_tier,
        "tiers_updated": tiers_updated,
        "policy": payload["policy"],
        "family": family,
        "quota_bucket": payload["quota_bucket"],
        "readonly_capable": readonly_capable,
        "include_patterns": patterns,
        "resolved": resolved.to_dict(),
        "warning": "; ".join(warning_parts),
    }


def register_model_slot(
    cli: str,
    model_id: str,
    *,
    slot: str | None = None,
    tier: str | None = None,
    policy: str = "pin",
    add_to_tier: bool = True,
    tier_position: str = "append",
    extra_tiers: Sequence[str] = (),
    include_patterns: Sequence[str] | None = None,
    force: bool = False,
    overwrite: bool = False,
    dry_run: bool = False,
    catalog: CatalogSnapshot | None = None,
    config_path: Path | None = None,
    catalog_file: Path | None = None,
) -> dict[str, Any]:
    """Register a model slot in the user config, optionally without writing it."""
    cfg_path = user_config_path() if config_path is None else Path(config_path)
    cfg = _load_config_dict(cfg_path)
    cat_file = catalog_file if catalog_file is not None else cfg_path.with_name("model-catalog.json")
    result = register_model_slot_into_config(
        cfg,
        cli,
        model_id,
        slot=slot,
        tier=tier,
        policy=policy,
        add_to_tier=add_to_tier,
        tier_position=tier_position,
        extra_tiers=extra_tiers,
        include_patterns=include_patterns,
        force=force,
        overwrite=overwrite,
        catalog=catalog,
        catalog_file=cat_file,
    )
    result["dry_run"] = bool(dry_run)
    result["config_path"] = str(cfg_path)
    if not dry_run:
        _atomic_write_json(cfg_path, cfg)
    return result


def pin_slot(
    slot: str,
    model_id: str,
    *,
    force: bool = False,
    catalog: CatalogSnapshot | None = None,
    config_path: Path | None = None,
    source_model_family: str = "",
    sim_home: Path | None = None,
) -> dict[str, Any]:
    """Atomically pin a logical slot to a specific model_id in `$HFLOW_HOME/config.json`."""
    canon = canonical_slot(slot)
    mid = strip_ansi_and_invisibles(model_id).strip()
    if not mid:
        raise ValueError("model_id must be non-empty")
    if str(source_model_family or "").strip():
        guard_cross_model_migration(
            source_model_family=source_model_family,
            target_model_family=detect_model_family(mid),
            home=sim_home,
            cli="",
            slot=canon,
            model_id=mid,
        )

    cfg_path = user_config_path() if config_path is None else Path(config_path)
    cfg = _load_config_dict(cfg_path)
    stack = ModelStack(catalog=catalog, config=cfg, catalog_file=cfg_path.with_name("model-catalog.json"))
    rules = stack.rules()
    if canon not in rules:
        raise ValueError(f"Unknown model slot: {slot!r}. Known slots: {', '.join(rules)}")
    rule = rules[canon]
    if canon in stack.disabled_slots():
        raise ValueError(f"Model slot '{canon}' is disabled in config")
    exec_meta = stack.executors().get(rule.cli) or {}
    if not exec_meta.get("enabled", True):
        raise ValueError(f"Executor '{rule.cli}' for slot '{canon}' is disabled in config")

    if rule.cli == "cursor-agent" and is_banned_cursor_model(mid) and not force:
        raise ValueError(
            f"Cursor model '{mid}' is blocked by policy (auto/composer); pass force=True to override"
        )

    cat = stack.catalog()
    warning = ""
    cli_entry = cat.cli_entry(rule.cli) if cat is not None else None
    match = _find_catalog_model(cli_entry.models, mid) if cli_entry is not None else None
    if not _provider_allowed(rule, mid, match.provider if match is not None else ""):
        raise ValueError(f"Model '{mid}' for '{canon}' is disallowed by provider policy")
    if reason := stack.disabled_model_reason(rule.cli, mid):
        raise ValueError(reason)
    if cli_entry is not None and cli_entry.ok and cli_entry.models and not _catalog_contains_model(cli_entry, mid):
        msg = f"Model '{mid}' not found in {rule.cli} catalog"
        if not force:
            raise ValueError(f"{msg} (pass force=True to pin anyway)")
        warning = f"{msg} (pinned due to force=True)"

    ms_section = cfg.get("model_stack")
    if not isinstance(ms_section, dict):
        ms_section = {}
        cfg["model_stack"] = ms_section
    pins = ms_section.get("pins")
    if not isinstance(pins, dict):
        pins = {}
        ms_section["pins"] = pins

    previous = pins.get(canon)
    pins[canon] = mid
    for section in _slot_policy_sections(ms_section, canon):
        policy = str(section["policy"]).strip().lower()
        if policy != "pin":
            section["previous_policy"] = section["policy"]
            section["policy"] = "pin"
    _atomic_write_json(cfg_path, cfg)
    return {
        "slot": canon,
        "cli": rule.cli,
        "model_id": mid,
        "previous": previous,
        "config_path": str(cfg_path),
        "warning": warning,
    }


def unpin_slot(slot: str, *, config_path: Path | None = None) -> dict[str, Any]:
    """Atomically remove a slot pin from `$HFLOW_HOME/config.json`."""
    canon = canonical_slot(slot)
    cfg_path = user_config_path() if config_path is None else Path(config_path)
    cfg = _load_config_dict(cfg_path)

    removed: str | None = None
    policy_removed = False
    ms_section = cfg.get("model_stack")
    if isinstance(ms_section, dict):
        pins = ms_section.get("pins")
        if isinstance(pins, dict):
            for key in list(pins):
                if canonical_slot(key) == canon:
                    value = str(pins.pop(key))
                    if removed is None or key == canon:
                        removed = value
        for section in _slot_policy_sections(ms_section, canon):
            if str(section["policy"]).strip().lower() != "pin":
                continue
            if "previous_policy" in section:
                previous = section.pop("previous_policy")
                if str(previous).strip().lower() != "pin":
                    section["policy"] = previous
                else:
                    section.pop("policy")
            else:
                section.pop("policy")
            policy_removed = True
        if removed is not None or policy_removed:
            _atomic_write_json(cfg_path, cfg)

    return {
        "slot": canon,
        "removed": removed,
        "was_pinned": removed is not None or policy_removed,
        "config_path": str(cfg_path),
    }


# ---------------------------------------------------------------------------
# Catalog Querying, Resolution Diffs, Diagnostics & Table Formatting
# ---------------------------------------------------------------------------


def list_catalog_models(
    catalog: CatalogSnapshot | None,
    *,
    cli: str | None = None,
    family: str | None = None,
    filter_kw: str | None = None,
) -> list[DiscoveredModel]:
    """Filter discovered models across CLIs by cli, family, and substring keyword."""
    if catalog is None:
        return []
    models = catalog.models_for(cli) if cli else catalog.all_models()
    fam_low = (family or "").strip().lower()
    kw_low = (filter_kw or "").strip().lower()
    out: list[DiscoveredModel] = []
    for m in models:
        if fam_low and m.family.lower() != fam_low:
            continue
        if kw_low and kw_low not in m.model_id.lower() and kw_low not in m.display_name.lower():
            continue
        out.append(m)
    return out


def diff_resolutions(
    before: Sequence[ResolvedSlot] | Mapping[str, ResolvedSlot],
    after: Sequence[ResolvedSlot] | Mapping[str, ResolvedSlot],
    *,
    include_source_changes: bool = False,
) -> list[dict[str, Any]]:
    """Compute slot-level model diffs between two resolution snapshots (for `hflow models refresh`)."""
    before_map = dict(before) if isinstance(before, Mapping) else {s.slot: s for s in before}
    after_map = dict(after) if isinstance(after, Mapping) else {s.slot: s for s in after}

    ordered_keys = list(dict.fromkeys([*before_map.keys(), *after_map.keys()]))
    diffs: list[dict[str, Any]] = []
    for key in ordered_keys:
        b = before_map.get(key)
        a = after_map.get(key)
        old_model = (b.effective_model or b.model_id) if b is not None else ""
        new_model = (a.effective_model or a.model_id) if a is not None else ""
        old_src = b.source if b is not None else ""
        new_src = a.source if a is not None else ""
        model_changed = old_model != new_model
        source_changed = old_src != new_src
        if model_changed or (include_source_changes and source_changed):
            diffs.append(
                {
                    "slot": key,
                    "cli": a.cli if a is not None else (b.cli if b is not None else ""),
                    "old_model": old_model,
                    "new_model": new_model,
                    "old_source": old_src,
                    "new_source": new_src,
                    "model_changed": model_changed,
                }
            )
    return diffs


def _flagship_group_key(model: DiscoveredModel) -> tuple[str, str] | None:
    fam = (model.family or "").strip().lower()
    if not fam or fam == "unknown":
        return None
    sub = (model.subfamily or "").strip().lower() if fam == "claude" else ""
    return fam, sub


def _is_flagship_eligible(model: DiscoveredModel, *, global_excludes: Sequence[str] = ()) -> bool:
    if (model.visibility or "list").strip().lower() == "hide":
        return False
    if model.no_zdr:
        return False
    if any(_matches_pattern(model.model_id, pat) for pat in (*DEFAULT_EXCLUDE_PATTERNS, *global_excludes)):
        return False
    if _normalize_cli_name(model.cli) == "grok" and _is_disallowed_catalog_grok_model(model):
        return False
    return True


def _flagship_sort_key(model: DiscoveredModel) -> tuple[Any, ...]:
    ver = _normalize_version_tuple(model.version or extract_version(model.model_id))
    prio_rank = (1, -model.priority) if model.priority is not None else (0, 0)
    efforts = DEFAULT_EFFORT_PREFERENCE
    eff_low = (model.effort or model.default_effort or "").strip().lower()
    eff_rank = (len(efforts) - efforts.index(eff_low)) if eff_low in efforts else 0
    return (ver, prio_rank, eff_rank, int(model.context_tokens or 0), model.model_id)


def _is_newer_flagship(candidate: DiscoveredModel, current: DiscoveredModel) -> bool:
    if candidate.model_id.lower() == current.model_id.lower():
        return False
    cand_ver = _normalize_version_tuple(candidate.version or extract_version(candidate.model_id))
    cur_ver = _normalize_version_tuple(current.version or extract_version(current.model_id))
    if cand_ver > cur_ver:
        return True
    if (
        cand_ver == cur_ver
        and candidate.priority is not None
        and current.priority is not None
        and candidate.priority < current.priority
    ):
        return True
    return False


def diff_catalog(
    old: CatalogSnapshot | None,
    new: CatalogSnapshot | None,
    *,
    cli: str | None = None,
) -> dict[str, Any]:
    """Compare two CatalogSnapshots and report added/removed/changed models and new flagships."""
    target_cli = _normalize_cli_name(cli) if cli else ""
    old_clis = old.clis if old is not None else {}
    new_clis = new.clis if new is not None else {}
    cli_names = list(dict.fromkeys([*old_clis.keys(), *new_clis.keys()]))
    if target_cli:
        cli_names = [name for name in cli_names if _normalize_cli_name(name) == target_cli]

    tracked_fields = (
        "visibility",
        "upgrade_to",
        "retirement_at",
        "priority",
        "context_tokens",
        "max_context_tokens",
        "default_effort",
        "supported_efforts",
        "modalities",
        "family",
    )

    per_cli: dict[str, dict[str, Any]] = {}
    all_added: list[dict[str, Any]] = []
    all_removed: list[dict[str, Any]] = []
    all_changed: list[dict[str, Any]] = []
    all_new_flagships: list[dict[str, Any]] = []
    any_change = False

    for cli_name in cli_names:
        old_entry = old_clis.get(cli_name)
        new_entry = new_clis.get(cli_name)
        old_models = {m.model_id: m for m in (old_entry.models if old_entry is not None else ())}
        new_models = {m.model_id: m for m in (new_entry.models if new_entry is not None else ())}

        added_ids = [mid for mid in new_models if mid not in old_models]
        removed_ids = [mid for mid in old_models if mid not in new_models]
        changed_rows: list[dict[str, Any]] = []
        for mid, new_m in new_models.items():
            old_m = old_models.get(mid)
            if old_m is None:
                continue
            field_diffs: dict[str, dict[str, Any]] = {}
            for attr in tracked_fields:
                old_val = getattr(old_m, attr)
                new_val = getattr(new_m, attr)
                if old_val != new_val:
                    field_diffs[attr] = {
                        "old": list(old_val) if isinstance(old_val, tuple) else old_val,
                        "new": list(new_val) if isinstance(new_val, tuple) else new_val,
                    }
            if field_diffs:
                row = {"cli": cli_name, "model_id": mid, "changes": field_diffs}
                changed_rows.append(row)
                all_changed.append(row)

        old_def = old_entry.default_model if old_entry is not None else ""
        new_def = new_entry.default_model if new_entry is not None else ""
        default_changed = {"old": old_def, "new": new_def} if old_def != new_def else None

        # Detect newly arrived flagships per family (and Claude subfamily)
        old_best_by_group: dict[tuple[str, str], DiscoveredModel] = {}
        for m in old_models.values():
            if not _is_flagship_eligible(m):
                continue
            gkey = _flagship_group_key(m)
            if gkey is None:
                continue
            prev = old_best_by_group.get(gkey)
            if prev is None or _flagship_sort_key(m) > _flagship_sort_key(prev):
                old_best_by_group[gkey] = m

        new_best_added_by_group: dict[tuple[str, str], DiscoveredModel] = {}
        for mid in added_ids:
            m = new_models[mid]
            if not _is_flagship_eligible(m):
                continue
            gkey = _flagship_group_key(m)
            if gkey is None or gkey not in old_best_by_group:
                continue
            if not _is_newer_flagship(m, old_best_by_group[gkey]):
                continue
            prev = new_best_added_by_group.get(gkey)
            if prev is None or _flagship_sort_key(m) > _flagship_sort_key(prev):
                new_best_added_by_group[gkey] = m

        cli_flagships: list[dict[str, Any]] = []
        for gkey, new_best in new_best_added_by_group.items():
            old_best = old_best_by_group[gkey]
            item = {
                "cli": cli_name,
                "family": gkey[0],
                "subfamily": gkey[1],
                "model_id": new_best.model_id,
                "previous_best": old_best.model_id,
                "old_version": list(_normalize_version_tuple(old_best.version or extract_version(old_best.model_id))),
                "new_version": list(_normalize_version_tuple(new_best.version or extract_version(new_best.model_id))),
            }
            cli_flagships.append(item)
            all_new_flagships.append(item)

        for mid in added_ids:
            all_added.append({"cli": cli_name, "model_id": mid, "family": new_models[mid].family})
        for mid in removed_ids:
            all_removed.append({"cli": cli_name, "model_id": mid, "family": old_models[mid].family})

        was_unconfirmed = old_entry.snapshot_unconfirmed if old_entry is not None else False
        is_unconfirmed = new_entry.snapshot_unconfirmed if new_entry is not None else False
        if added_ids or removed_ids or changed_rows or default_changed is not None or was_unconfirmed != is_unconfirmed:
            any_change = True

        per_cli[cli_name] = {
            "added": added_ids,
            "removed": removed_ids,
            "changed": changed_rows,
            "default_changed": default_changed,
            "new_flagships": cli_flagships,
            "old_count": len(old_models),
            "new_count": len(new_models),
            "snapshot_unconfirmed": is_unconfirmed,
        }

    return {
        "changed": any_change,
        "clis": per_cli,
        "added": all_added,
        "removed": all_removed,
        "changed_models": all_changed,
        "new_flagships": all_new_flagships,
        "summary": {
            "added": len(all_added),
            "removed": len(all_removed),
            "changed": len(all_changed),
            "new_flagships": len(all_new_flagships),
        },
    }


def _is_literal_or_version_locked_pattern(pattern: str) -> bool:
    pat = strip_ansi_and_invisibles(pattern or "").strip().lower()
    if not pat:
        return False
    if "*" not in pat and "?" not in pat:
        return True
    stripped = pat.replace("*", "").replace("?", "").strip("-_/")
    if not stripped:
        return False
    return extract_version(stripped) != (0, 0, 0)


def detect_model_drifts(
    stack: ModelStack | None = None,
    *,
    cli: str | None = None,
    now: float | None = None,
    retiring_window_days: int = 14,
) -> list[dict[str, Any]]:
    """Detect model drift signals: new_flagship, pin_lag, literal_lock, retiring, upgrade_available, hidden_default."""
    target_stack = ModelStack() if stack is None else stack
    target_cli = _normalize_cli_name(cli) if cli else ""
    now_ts = time.time() if now is None else float(now)
    window_days = float(retiring_window_days)

    cat = target_stack.catalog(refresh=False)
    cfg = target_stack._config()
    ms_cfg = target_stack._ms_config(cfg)
    all_rules = target_stack.rules()
    resolved_list = target_stack.resolve_all(cli=target_cli or None, refresh=False)
    resolved_map = {r.slot: r for r in resolved_list}
    global_excludes = target_stack._global_exclude_patterns()
    raw_prio = ms_cfg.get("provider_priority") if isinstance(ms_cfg.get("provider_priority"), Mapping) else {}
    raw_pins = ms_cfg.get("pins") if isinstance(ms_cfg.get("pins"), Mapping) else {}
    strict_pin = bool(ms_cfg.get("strict_pin", False))

    drifts: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str, str, str, str]] = set()

    def _add_drift(
        kind: str,
        *,
        severity: str,
        cli_name: str,
        slot: str = "",
        model_id: str = "",
        target_model: str = "",
        message: str = "",
        details: dict[str, Any] | None = None,
    ) -> None:
        norm_c = _normalize_cli_name(cli_name)
        if target_cli and norm_c != target_cli:
            return
        dedupe_key = (kind, norm_c, slot, model_id.lower(), target_model.lower())
        if dedupe_key in seen_keys:
            return
        seen_keys.add(dedupe_key)
        drifts.append(
            {
                "kind": kind,
                "severity": severity,
                "cli": norm_c,
                "slot": slot,
                "model_id": model_id,
                "target_model": target_model,
                "message": message,
                "details": dict(details or {}),
            }
        )

    # Index active models per CLI (defaults, pins, resolved slot models)
    active_ids_by_cli: dict[str, set[str]] = {}
    for r in resolved_list:
        c = _normalize_cli_name(r.cli)
        eff = (r.effective_model or r.model_id).strip()
        if eff:
            active_ids_by_cli.setdefault(c, set()).add(eff.lower())

    def _cli_prio(cli_name: str) -> tuple[str, ...]:
        val = raw_prio.get(cli_name) if isinstance(raw_prio, Mapping) else None
        if isinstance(val, (list, tuple)):
            return tuple(str(x) for x in val if str(x).strip())
        return ()

    # 1. Catalog-level checks: hidden_default, retiring, upgrade_available, native default new_flagship
    if cat is not None:
        for raw_cli_name, entry in cat.clis.items():
            cli_name = _normalize_cli_name(raw_cli_name)
            if target_cli and cli_name != target_cli:
                continue
            if not entry.ok and not entry.models:
                continue

            default_id = entry.default_model
            if not default_id:
                for m in entry.models:
                    if m.is_default:
                        default_id = m.model_id
                        break
            if default_id:
                active_ids_by_cli.setdefault(cli_name, set()).add(default_id.lower())

            # Best visible flagship per (family, claude-subfamily) in this CLI
            best_by_group: dict[tuple[str, str], DiscoveredModel] = {}
            for m in entry.models:
                if _is_retired_model(m, now_ts) or not _is_flagship_eligible(m, global_excludes=global_excludes):
                    continue
                gkey = _flagship_group_key(m)
                if gkey is None:
                    continue
                prev = best_by_group.get(gkey)
                if prev is None or _flagship_sort_key(m) > _flagship_sort_key(prev):
                    best_by_group[gkey] = m

            by_low = {m.model_id.lower(): m for m in entry.models}

            # hidden_default
            if default_id:
                def_model = by_low.get(default_id.lower())
                if def_model is not None and (def_model.visibility or "list").strip().lower() == "hide":
                    gkey = _flagship_group_key(def_model)
                    suggested = def_model.upgrade_to or (
                        best_by_group[gkey].model_id if gkey in best_by_group else ""
                    )
                    _add_drift(
                        "hidden_default",
                        severity="warning",
                        cli_name=cli_name,
                        model_id=def_model.model_id,
                        target_model=suggested,
                        message=(
                            f"{cli_name} default model '{def_model.model_id}' is marked visibility='hide'"
                        ),
                        details={"visibility": def_model.visibility},
                    )

                # Native default new_flagship
                if def_model is not None:
                    gkey = _flagship_group_key(def_model)
                    if gkey is not None and gkey in best_by_group:
                        best_m = best_by_group[gkey]
                        if _is_newer_flagship(best_m, def_model):
                            native_slot = next(
                                (
                                    s
                                    for s, r_obj in all_rules.items()
                                    if _normalize_cli_name(r_obj.cli) == cli_name and r_obj.prefer_native
                                ),
                                "",
                            )
                            _add_drift(
                                "new_flagship",
                                severity="info",
                                cli_name=cli_name,
                                slot=native_slot,
                                model_id=def_model.model_id,
                                target_model=best_m.model_id,
                                message=(
                                    f"Newer {gkey[0]} flagship '{best_m.model_id}' available on {cli_name} "
                                    f"(current default: '{def_model.model_id}')"
                                ),
                                details={
                                    "family": gkey[0],
                                    "old_version": list(_normalize_version_tuple(def_model.version or extract_version(def_model.model_id))),
                                    "new_version": list(_normalize_version_tuple(best_m.version or extract_version(best_m.model_id))),
                                },
                            )

            # retiring & upgrade_available across models in entry
            active_set = active_ids_by_cli.get(cli_name, set())
            for m in entry.models:
                is_active = m.model_id.lower() in active_set
                is_hidden = (m.visibility or "list").strip().lower() == "hide"
                if m.retirement_at:
                    ret_ts = _parse_iso_utc(m.retirement_at)
                    if ret_ts is not None:
                        days_remaining = (ret_ts - now_ts) / 86400.0
                        if days_remaining <= window_days and (not is_hidden or is_active):
                            expired = days_remaining <= 0.0
                            _add_drift(
                                "retiring",
                                severity="error" if expired else "warning",
                                cli_name=cli_name,
                                model_id=m.model_id,
                                target_model=m.upgrade_to,
                                message=(
                                    f"{cli_name} model '{m.model_id}' "
                                    + (
                                        f"passed retirement date ({m.retirement_at})"
                                        if expired
                                        else f"retires in {days_remaining:.1f}d ({m.retirement_at})"
                                    )
                                ),
                                details={
                                    "retirement_at": m.retirement_at,
                                    "days_remaining": round(days_remaining, 2),
                                    "expired": expired,
                                    "active": is_active,
                                },
                            )
                if m.upgrade_to and m.upgrade_to.lower() != m.model_id.lower() and (not is_hidden or is_active):
                    _add_drift(
                        "upgrade_available",
                        severity="warning" if is_active else "info",
                        cli_name=cli_name,
                        model_id=m.model_id,
                        target_model=m.upgrade_to,
                        message=(
                            f"{cli_name} model '{m.model_id}' advertises upgrade to '{m.upgrade_to}'"
                        ),
                        details={"active": is_active},
                    )

    # 2. Slot-level checks: literal_lock, pin_lag, and slot-level new_flagship
    for slot_name, rule in all_rules.items():
        cli_name = _normalize_cli_name(rule.cli)
        if target_cli and cli_name != target_cli:
            continue
        res = resolved_map.get(slot_name)
        cur_id = (res.effective_model or res.model_id) if res is not None else ""

        # literal_lock: version-locked / wildcard-free include_patterns
        if rule.include_patterns and all(_is_literal_or_version_locked_pattern(p) for p in rule.include_patterns):
            _add_drift(
                "literal_lock",
                severity="warning",
                cli_name=cli_name,
                slot=slot_name,
                model_id=cur_id or rule.include_patterns[0],
                message=(
                    f"Slot '{slot_name}' uses literal/version-locked include_patterns "
                    f"{list(rule.include_patterns)}"
                ),
                details={"reason": "include_patterns", "patterns": list(rule.include_patterns)},
            )

        # literal_lock: legacy config / env overrides
        if res is not None and res.source in ("legacy_config", "env"):
            _add_drift(
                "literal_lock",
                severity="warning",
                cli_name=cli_name,
                slot=slot_name,
                model_id=res.model_id,
                message=(
                    f"Slot '{slot_name}' is literally locked via {res.source} to '{res.model_id}'"
                ),
                details={"reason": res.source},
            )

        # Pin lookup
        pin_val = ""
        if isinstance(raw_pins, Mapping):
            for k, v in raw_pins.items():
                if canonical_slot(str(k)) == slot_name and isinstance(v, str) and v.strip():
                    pin_val = v.strip()
                    break

        if pin_val and strict_pin:
            _add_drift(
                "literal_lock",
                severity="warning",
                cli_name=cli_name,
                slot=slot_name,
                model_id=pin_val,
                message=f"Slot '{slot_name}' is strictly pinned (strict_pin=true) to '{pin_val}'",
                details={"reason": "strict_pin"},
            )

        cli_entry = cat.cli_entry(cli_name) if cat is not None else None
        if cli_entry is None or not cli_entry.ok or not cli_entry.models:
            continue

        by_low = {m.model_id.lower(): m for m in cli_entry.models}
        ranked = rank_candidates(
            rule,
            cli_entry.models,
            provider_priority=_cli_prio(cli_name),
            global_exclude_patterns=global_excludes,
        )

        # pin_lag
        if pin_val:
            pin_absent = not _catalog_contains_model(cli_entry, pin_val, cli=cli_name)
            pin_model = by_low.get(pin_val.lower())
            pin_ver = _normalize_version_tuple(
                pin_model.version if pin_model is not None else extract_version(pin_val)
            )
            pin_has_upgrade = bool(
                pin_model is not None
                and pin_model.upgrade_to
                and pin_model.upgrade_to.lower() != pin_val.lower()
            )
            if ranked:
                best = ranked[0][1]
                best_ver = _normalize_version_tuple(best.version or extract_version(best.model_id))
                better_prio = (
                    best_ver == pin_ver
                    and pin_model is not None
                    and best.priority is not None
                    and pin_model.priority is not None
                    and best.priority < pin_model.priority
                )
                if pin_val.lower() != best.model_id.lower() and (
                    pin_absent or best_ver > pin_ver or pin_has_upgrade or better_prio
                ):
                    _add_drift(
                        "pin_lag",
                        severity="error" if pin_absent else "warning",
                        cli_name=cli_name,
                        slot=slot_name,
                        model_id=pin_val,
                        target_model=best.model_id,
                        message=(
                            f"Pinned model '{pin_val}' on slot '{slot_name}' "
                            + (
                                f"is absent from {cli_name} catalog (latest: '{best.model_id}')"
                                if pin_absent
                                else f"lags behind newer candidate '{best.model_id}'"
                            )
                        ),
                        details={
                            "pin_absent": pin_absent,
                            "pin_version": list(pin_ver),
                            "best_version": list(best_ver),
                        },
                    )
            elif pin_absent:
                _add_drift(
                    "pin_lag",
                    severity="error",
                    cli_name=cli_name,
                    slot=slot_name,
                    model_id=pin_val,
                    target_model="",
                    message=f"Pinned model '{pin_val}' on slot '{slot_name}' is absent from {cli_name} catalog",
                    details={"pin_absent": True, "pin_version": list(pin_ver)},
                )

        # Slot-level new_flagship (e.g. locked slot or pin lagging behind broader same-family flagship)
        if cur_id and not rule.prefer_native:
            cur_model = by_low.get(cur_id.lower()) or parse_model_attributes(cli_name, cur_id)
            broad_rule = replace(rule, include_patterns=())
            broad_ranked = rank_candidates(
                broad_rule,
                cli_entry.models,
                provider_priority=_cli_prio(cli_name),
                global_exclude_patterns=global_excludes,
            )
            if broad_ranked:
                broad_best = broad_ranked[0][1]
                if _is_flagship_eligible(broad_best, global_excludes=global_excludes) and _is_newer_flagship(
                    broad_best, cur_model
                ):
                    _add_drift(
                        "new_flagship",
                        severity="info",
                        cli_name=cli_name,
                        slot=slot_name,
                        model_id=cur_id,
                        target_model=broad_best.model_id,
                        message=(
                            f"Newer flagship '{broad_best.model_id}' available for slot '{slot_name}' "
                            f"(currently resolved: '{cur_id}')"
                        ),
                        details={
                            "family": broad_best.family,
                            "old_version": list(_normalize_version_tuple(cur_model.version or extract_version(cur_id))),
                            "new_version": list(_normalize_version_tuple(broad_best.version or extract_version(broad_best.model_id))),
                        },
                    )

    return drifts


def diagnose_stack(
    stack: ModelStack,
    *,
    telemetry: Mapping[str, RunnerTelemetryStats] | None = None,
    refresh: bool = False,
) -> dict[str, Any]:
    """Inspect CLI discovery health, slot resolutions, pin warnings, drifts, and cross-family coverage."""
    cat = stack.catalog(refresh=refresh)
    baseline = {r.slot: r for r in stack.resolve_all(telemetry=None, refresh=False)}
    resolved = stack.resolve_all(telemetry=telemetry, refresh=False)
    cli_status = {
        name: {
            "ok": entry.ok,
            "version": entry.version,
            "unified": entry.unified,
            "model_count": len(entry.models),
            "default_model": entry.default_model,
            "error": entry.error,
            "snapshot_unconfirmed": entry.snapshot_unconfirmed,
            "warning": entry.warning,
        }
        for name, entry in (cat.clis.items() if cat is not None else ())
    }
    degraded_slots: list[str] = []
    adapted_slots: list[dict[str, str]] = []
    pin_warnings: list[dict[str, str]] = []
    for r in resolved:
        if r.warning:
            pin_warnings.append({"slot": r.slot, "warning": r.warning})
        base_r = baseline.get(r.slot)
        if base_r is not None:
            old_m = base_r.effective_model or base_r.model_id
            new_m = r.effective_model or r.model_id
            if old_m != new_m:
                adapted_slots.append(
                    {
                        "slot": r.slot,
                        "from": old_m,
                        "to": new_m,
                        "reason": "empirical_degradation",
                    }
                )
        target_id = r.effective_model or r.model_id
        stat = _lookup_model_telemetry(telemetry, r.cli, target_id, slot=r.slot)
        if stat is None and telemetry and (legacy := telemetry.get(r.slot)) is not None:
            if legacy.model_id == target_id and _normalize_cli_name(legacy.cli) == r.cli:
                stat = legacy
        if _is_stat_degraded(stat):
            degraded_slots.append(r.slot)

    degraded_models = sorted(
        key for key, stat in (telemetry.items() if telemetry else ()) if _is_stat_degraded(stat)
    )

    usable_clis = {name for name, st in cli_status.items() if st["ok"]}
    race_families = sorted(
        {
            r.model_family
            for r in resolved
            if r.model_family != "unknown" and (not cli_status or r.cli in usable_clis)
        }
    )
    audit_resolved = stack.resolve_all(tier="audit", telemetry=telemetry, refresh=False)
    audit_families = sorted(
        {
            r.model_family
            for r in audit_resolved
            if r.model_family != "unknown" and (not cli_status or r.cli in usable_clis)
        }
    )
    drifts = detect_model_drifts(stack)
    return {
        "catalog_present": cat is not None,
        "catalog_updated_at": cat.updated_at if cat is not None else "",
        "catalog_expired": _catalog_any_entry_expired(cat) if cat is not None else True,
        "clis": cli_status,
        "slots": [r.to_dict() for r in resolved],
        "adapted_slots": adapted_slots,
        "pin_warnings": pin_warnings,
        "degraded_slots": degraded_slots,
        "degraded_models": degraded_models,
        "drifts": drifts,
        "race_families": race_families,
        "audit_families": audit_families,
        "heterogeneous_race_ready": len(race_families) >= 2,
        "heterogeneous_audit_ready": len(audit_families) >= 2,
    }


def _render_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    widths = [len(h) for h in headers]
    for row in rows:
        for idx, cell in enumerate(row):
            if idx < len(widths):
                widths[idx] = max(widths[idx], len(cell))
    sep = "  "
    lines = [
        sep.join(h.ljust(widths[i]) for i, h in enumerate(headers)).rstrip(),
        sep.join("-" * widths[i] for i in range(len(headers))).rstrip(),
    ]
    for row in rows:
        lines.append(sep.join(row[i].ljust(widths[i]) for i in range(len(headers))).rstrip())
    return "\n".join(lines)


def format_slots_table(
    slots: Sequence[ResolvedSlot],
    *,
    telemetry: Mapping[str, RunnerTelemetryStats] | None = None,
    verbose: bool = False,
    catalog: CatalogSnapshot | None = None,
) -> str:
    """Format resolved slots into an aligned table matching `hflow models show`."""
    headers = ("SLOT", "TIER", "CLI", "RESOLVED MODEL", "FAMILY", "SOURCE", "RELIABILITY")
    rows: list[list[str]] = []
    for s in slots:
        display_model = s.effective_model or s.model_id or "(native)"
        stat = _lookup_model_telemetry(telemetry, s.cli, s.effective_model or s.model_id, slot=s.slot)
        if stat is not None and stat.total > 0:
            rel_txt = f"{stat.reliability:.2f} (n={stat.total})"
            if _is_stat_degraded(stat):
                rel_txt += " [DEGRADED]"
        else:
            rel_txt = "-"
        rows.append([s.slot, s.tier, s.cli, display_model, s.model_family, s.source, rel_txt])

    out = [_render_table(headers, rows)]
    if verbose:
        if catalog is not None:
            age = int(catalog.age_secs()) if catalog.updated_at_epoch() is not None else -1
            status = "expired" if _catalog_any_entry_expired(catalog) else "fresh"
            out.append(
                f"\nCatalog: updated_at={catalog.updated_at or 'unknown'} "
                f"age={age}s ttl={catalog.ttl_secs}s ({status})"
            )
        else:
            out.append("\nCatalog: none (using static fallbacks / native defaults)")
        for s in slots:
            details: list[str] = [f"candidates={s.candidates_considered}"]
            if s.runners_up:
                details.append("runners_up=" + ", ".join(s.runners_up[:3]))
            if s.warning:
                details.append(f"warning={s.warning}")
            out.append(f"  - {s.slot}: " + " | ".join(details))
    return "\n".join(out)


def format_stats_table(
    stats: Mapping[str, RunnerTelemetryStats] | Sequence[RunnerTelemetryStats],
    *,
    group_by: str = "runner",
) -> str:
    """Format empirical runner/model/family telemetry into an aligned table."""
    items = list(stats.values()) if isinstance(stats, Mapping) else list(stats)
    if not items:
        return "(no telemetry samples recorded)"

    items.sort(key=lambda s: (_is_stat_degraded(s), -s.reliability, -s.total, s.key))
    key_header = group_by.upper() if group_by else "KEY"
    headers = (
        key_header,
        "FAMILY",
        "SAMPLES",
        "OK%",
        "VERIFY%",
        "AVG(s)",
        "RELIABILITY",
        "STATUS",
        "TOP FAILURE",
    )
    rows: list[list[str]] = []
    for s in items:
        ok_pct = f"{(100.0 * s.ok_count / s.total):.0f}%" if s.total else "-"
        ver_pct = f"{(100.0 * s.verify_pass_count / s.verify_total):.0f}%" if s.verify_total else "-"
        if _is_stat_degraded(s):
            status = "DEGRADED"
        elif s.total < 3:
            status = "NEW"
        else:
            status = "OK"
        rows.append(
            [
                s.key,
                s.model_family,
                str(s.total),
                ok_pct,
                ver_pct,
                f"{s.avg_duration_secs:.1f}",
                f"{s.reliability:.2f}",
                status,
                s.top_failure_domain or "-",
            ]
        )
    return _render_table(headers, rows)


def format_catalog_table(models: Sequence[DiscoveredModel]) -> str:
    """Format a flat list of discovered models for `hflow models list`."""
    if not models:
        return "(no models matched)"
    headers = ("CLI", "MODEL ID", "FAMILY", "VERSION", "EFFORT", "FLAGS", "CONTEXT")
    rows: list[list[str]] = []
    for m in models:
        ver_str = ".".join(str(x) for x in m.version) if any(m.version) else "-"
        flags: list[str] = []
        if m.is_default:
            flags.append("default")
        if m.thinking:
            flags.append("thinking")
        if m.fast:
            flags.append("fast")
        if m.no_zdr:
            flags.append("no-zdr")
        if m.context_tokens:
            if m.context_tokens >= 1_000_000:
                ctx_str = f"{m.context_tokens / 1_000_000:.1f}M".replace(".0M", "M")
            elif m.context_tokens >= 1_000:
                ctx_str = f"{m.context_tokens // 1_000}K"
            else:
                ctx_str = str(m.context_tokens)
        else:
            ctx_str = "-"
        rows.append(
            [
                m.cli,
                m.model_id,
                m.family,
                ver_str,
                m.effort or "-",
                ",".join(flags) or "-",
                ctx_str,
            ]
        )
    return _render_table(headers, rows)


__all__ = [
    "CATALOG_SCHEMA_VERSION",
    "CLAUDE_ROLLING_ALIASES",
    "CLI_DEFAULT_TIMEOUTS",
    "CURSOR_BANNED_PATTERNS",
    "DEFAULT_CATALOG_TTL_SECS",
    "DEFAULT_CLI_PROBE_CACHE_TTL_SECS",
    "DEFAULT_EFFORT_PREFERENCE",
    "DEFAULT_EXCLUDE_PATTERNS",
    "DEFAULT_RELIABILITY_PRIOR",
    "DEFAULT_SLOT_RULES",
    "FALLBACK_SLOT_MODELS",
    "GROK_CLI_DEFAULT_EFFORT",
    "GROK_CLI_FALLBACK_MODEL",
    "INTENT_TIERS",
    "SLOT_ALIASES",
    "SUPPORTED_CLIS",
    "CatalogSnapshot",
    "CliCatalogEntry",
    "DiscoveredModel",
    "ModelStack",
    "ResolvedSlot",
    "SlotRule",
    "canonical_slot",
    "catalog_path",
    "cli_probe_cache_path",
    "clear_cli_probe_cache",
    "detect_model_drifts",
    "detect_model_family",
    "diagnose_stack",
    "diff_catalog",
    "diff_resolutions",
    "discover_all_clis",
    "discover_claude_config",
    "discover_cli",
    "discover_codex_config",
    "discover_codex_models_cache",
    "discover_unregistered_models",
    "executor_metadata",
    "extract_version",
    "format_catalog_table",
    "format_slots_table",
    "format_stats_table",
    "infer_slot_tier",
    "is_banned_cursor_model",
    "is_disallowed_grok_model",
    "list_catalog_models",
    "load_catalog",
    "load_or_refresh_catalog",
    "parse_agy_models",
    "parse_cursor_models",
    "parse_grok_models",
    "parse_model_attributes",
    "parse_omp_models",
    "pin_slot",
    "rank_candidates",
    "register_model_slot",
    "register_model_slot_into_config",
    "refresh_catalog",
    "resolve_quota_bucket",
    "run_cached_cli_probe",
    "save_catalog",
    "suggest_slot_id",
    "stale_catalog_clis",
    "strip_ansi_and_invisibles",
    "supported_clis",
    "unpin_slot",
    "user_config_path",
]
