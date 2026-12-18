"""Declarative ExecutorManifest registry with built-in 6-CLI specs and safe local JSON overrides.

Strictly non-mutating: manifests describe read-only discovery, capability probes,
CLI argv construction, error regexes, and shadow-sandbox isolation settings.
Auto-update/upgrade commands or host coding-CLI config writes are forbidden.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

MANIFEST_SCHEMA_VERSION = 1

_FORBIDDEN_UPDATE_WORDS = frozenset({
    "update", "upgrade", "self-update", "self-upgrade", "autoupdate", "auto-update",
})

# L2 version/help probes must stay read-only. Local hot-overrides cannot inject write commands.
_SAFE_L2_PROBE_TOKENS = frozenset({
    "--version", "-V", "-v", "version",
    "--help", "-h", "help",
    "exec", "models",
})
_VERSION_PROBE_MARKERS = frozenset({"--version", "-V", "-v", "version"})
_HELP_PROBE_MARKERS = frozenset({"--help", "-h", "help"})
_SAFE_HELP_SUBCOMMANDS = frozenset({"exec", "models"})
_UNSAFE_PROBE_TOKEN_CHARS = frozenset("/\\;|&$`\n\r><")

_HOST_CLI_HOME_MARKERS = (
    ".codex",
    ".grok",
    ".cursor",
    ".claude",
    ".gemini",
    ".omp",
)

_CLI_ALIASES: dict[str, str] = {
    "cursor": "cursor-agent",
    "cursor_agent": "cursor-agent",
    "cursor-agent": "cursor-agent",
    "grok-cli": "grok",
    "claude-code": "claude",
    "antigravity": "agy",
}

_EFFORT_ORDER = ("ultra", "max", "xhigh", "high", "medium", "low", "minimal", "none", "off")
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_HELP_FLAG = re.compile(r"(?<![\w-])(--[\w][\w-]*|-[a-zA-Z])(?![\w-])")

_COMMON_ERROR_REGEXES = {
    "model_missing": (
        r"(?i)\b(?:invalid|unknown|unsupported|retired)\s+model\b",
        r"""(?i)\bmodel\s+(?:['"`]?[\w./:@-]+['"`]?\s+)?"""
        r"(?:not\s+found|is\s+not\s+(?:available|supported)|does\s+not\s+exist)\b",
        r"(?i)\bmodel_not_found\b",
    ),
    "flag_rejected": (r"(?i)\b(?:unknown|unrecognized|invalid|unexpected|unsupported)\s+(?:option|flag|argument)s?\b",),
    "quota": (
        r"(?i)\b(?:quota|usage\s+limit)\s+(?:exceeded|exhausted|reached)\b|\bexhausted\s+(?:your\s+)?quota\b",
        r"(?i)\b(?:insufficient[_\s]+quota|credit\s+balance\s+is\s+too\s+low)\b",
    ),
    "rate_limit": (
        r"(?i)\b(?:429|rate_limit_error|too\s+many\s+requests)\b",
        r"(?i)\brate[_\s-]+limit(?:ed|[_\s-]+(?:exceeded|reached|hit))\b",
    ),
    "auth": (
        r"(?i)\b(?:401|unauthorized|not\s+logged\s+in|authentication\s+(?:required|failed))\b",
        r"(?i)\b(?:(?:invalid|missing|no)\s+api\s+key|session\s+(?:has\s+)?expired)\b",
    ),
}


def _error_regexes(**extras: tuple[str, ...]) -> dict[str, list[str]]:
    return {bucket: [*patterns, *extras.get(bucket, ())] for bucket, patterns in _COMMON_ERROR_REGEXES.items()}


def canonical_cli_name(cli: str) -> str:
    raw = str(cli or "").strip().lower()
    return _CLI_ALIASES.get(raw, raw)


def _hflow_home(hflow_home: Path | None = None) -> Path:
    if hflow_home is not None:
        return Path(hflow_home).expanduser()
    raw_env_home = os.environ.get("HFLOW_HOME", "")
    if raw_env_home.strip():
        return Path(raw_env_home).expanduser()
    return Path.home() / ".herdr" / "hflow"


def executors_dir(hflow_home: Path | None = None) -> Path:
    return _hflow_home(hflow_home) / "executors"


@dataclass(frozen=True)
class DiscoverySource:
    kind: str  # "cmd" | "file" | "config"
    argv: tuple[str, ...] = ()
    path: str = ""
    parser: str = ""
    cost: str = "free"  # "local" | "free"
    role: str = "catalog"  # "catalog" | "fingerprint" | "default"


@dataclass(frozen=True)
class CapabilityProbes:
    required_flags: tuple[str, ...] = ()
    headless_required_flags: tuple[str, ...] = ()
    runtime_reject_flags: tuple[str, ...] = ()
    deprecated_flags: tuple[str, ...] = ()
    dialect_detectors: tuple[dict[str, Any], ...] = ()
    optional_flags: tuple[str, ...] = ()


@dataclass(frozen=True)
class ArgvSpec:
    interactive: tuple[str, ...] = ()
    headless: tuple[str, ...] = ()
    readonly: tuple[str, ...] = ()
    model_flag: str = "--model"
    effort_flag: str = ""
    prompt_style: str = "positional"


@dataclass(frozen=True)
class IsolationSpec:
    home_env: str = ""
    stateless_flags: tuple[str, ...] = ()
    disable_autoupdate_env: dict[str, str] = field(default_factory=dict)
    writable_roots: tuple[str, ...] = ("$PROBE_ROOT",)


@dataclass(frozen=True)
class OutputSpec:
    json_envelope: str = "text"
    model_fields: tuple[str, ...] = ()
    assistant_text_path: str = ""


@dataclass(frozen=True)
class ExecutorManifest:
    cli: str
    bin: str
    label: str
    default_family: str = "unknown"
    quota_bucket: str = ""
    aliases: tuple[str, ...] = ()
    version_argv: tuple[str, ...] = ("--version",)
    help_argv: tuple[str, ...] = ("--help",)
    help_stream: str = "stdout+stderr"
    supports_add_dir: bool | None = False
    supports_readonly: bool | None = None
    discovery_sources: tuple[DiscoverySource, ...] = ()
    forbidden_argv: tuple[str, ...] = ()
    capability_probes: CapabilityProbes = field(default_factory=CapabilityProbes)
    argv: ArgvSpec = field(default_factory=ArgvSpec)
    effort_map: dict[str, Any] = field(default_factory=dict)
    error_regexes: dict[str, tuple[str, ...]] = field(default_factory=dict)
    isolation: IsolationSpec = field(default_factory=IsolationSpec)
    output: OutputSpec = field(default_factory=OutputSpec)
    source: str = "builtin"
    schema: int = MANIFEST_SCHEMA_VERSION


BUILTIN_EXECUTOR_MANIFESTS: dict[str, dict[str, Any]] = {
    "codex": {
        "schema": 1,
        "cli": "codex",
        "bin": "codex",
        "label": "Codex",
        "default_family": "openai",
        "quota_bucket": "openai",
        "aliases": [],
        "version_argv": ["--version"],
        "help_argv": ["--help"],
        "help_stream": "stdout+stderr",
        "supports_add_dir": True,
        "supports_readonly": True,
        "discovery": {
            "sources": [
                {"kind": "file", "path": "$CODEX_HOME/models_cache.json", "parser": "codex_models_cache", "cost": "local", "role": "catalog"},
                {"kind": "config", "path": "$CODEX_HOME/config.toml", "parser": "codex_config_toml", "cost": "local", "role": "default"},
            ],
            "forbidden_argv": [],
        },
        "capability_probes": {
            "required_flags": [
                "--no-daemon",
                "--dangerously-bypass-approvals-and-sandbox",
                "--dangerously-bypass-hook-trust",
                "--add-dir",
            ],
            "headless_required_flags": ["--sandbox", "--json", "--model"],
            "runtime_reject_flags": [],
            "deprecated_flags": ["-c"],
            "dialect_detectors": [],
        },
        "argv": {
            "interactive": [
                "--no-daemon",
                "--dangerously-bypass-approvals-and-sandbox",
                "--dangerously-bypass-hook-trust",
            ],
            "headless": ["--sandbox", "workspace-write", "--json"],
            "readonly": ["--sandbox", "read-only", "--json"],
            "model_flag": "--model",
            "effort_flag": "",
            "prompt_style": "codex_exec",
        },
        "effort_map": {
            "default": "",
            "config_flag": "-c",
            "config_key": "model_reasoning_effort",
            "supported_order": ["ultra", "max", "xhigh", "high", "medium", "low"],
        },
        "error_regexes": _error_regexes(
            quota=(r"(?i)\byou(?:'ve| have)\s+hit\s+your\s+usage\s+limit\b",),
        ),
        "isolation": {
            "home_env": "CODEX_HOME",
            "stateless_flags": ["--ephemeral", "--ignore-user-config", "--ignore-rules"],
            "disable_autoupdate_env": {},
            "writable_roots": ["$PROBE_ROOT"],
        },
        "output": {
            "json_envelope": "codex-jsonl",
            "model_fields": ["turn_context.model", "session_meta.model"],
            "assistant_text_path": "item.completed:agent_message.text",
        },
    },
    "grok": {
        "schema": 1,
        "cli": "grok",
        "bin": "grok",
        "label": "Grok CLI",
        "default_family": "grok",
        "quota_bucket": "xai-grok",
        "aliases": ["grok-cli"],
        "version_argv": ["--version"],
        "help_argv": ["--help"],
        "help_stream": "stdout+stderr",
        "supports_add_dir": False,
        "supports_readonly": False,
        "discovery": {
            "sources": [
                {"kind": "cmd", "argv": ["--list-models"], "parser": "grok_list", "cost": "free", "role": "catalog"},
                {"kind": "file", "path": "$GROK_HOME/models_cache.json", "parser": "grok_native_cache", "cost": "local", "role": "fingerprint"},
            ],
            "forbidden_argv": [],
        },
        "capability_probes": {
            "required_flags": [
                "--always-approve",
                "--permission-mode",
                "--sandbox",
                "--no-plan",
                "--model",
                "--reasoning-effort",
            ],
            "headless_required_flags": [
                "--single",
                "--always-approve",
                "--permission-mode",
                "--sandbox",
                "--no-plan",
                "--reasoning-effort",
                "--model",
            ],
            "runtime_reject_flags": ["--add-dir"],
            "deprecated_flags": [],
            "dialect_detectors": [],
        },
        "argv": {
            "interactive": [
                "--always-approve",
                "--permission-mode",
                "bypassPermissions",
                "--sandbox",
                "off",
                "--no-plan",
            ],
            "headless": [
                "--single",
                "--always-approve",
                "--permission-mode",
                "bypassPermissions",
                "--sandbox",
                "disabled",
                "--no-plan",
                "--reasoning-effort",
                "xhigh",
            ],
            "readonly": [],
            "model_flag": "--model",
            "effort_flag": "--reasoning-effort",
            "prompt_style": "single_eq",
        },
        "effort_map": {
            "default": "xhigh",
            "aliases": {"--effort": "--reasoning-effort"},
            "supported_order": ["xhigh", "high", "medium", "low", "none"],
        },
        "error_regexes": _error_regexes(
            flag_rejected=(r"(?i)\badditionalDirectories\s+is\s+not\s+supported\b",),
            auth=(r"(?i)\bsign_in_unrenewed\b",),
        ),
        "isolation": {
            "home_env": "GROK_HOME",
            "stateless_flags": ["--no-memory"],
            "disable_autoupdate_env": {"GROK_DISABLE_AUTOUPDATER": "1"},
            "writable_roots": ["$PROBE_ROOT"],
        },
        "output": {
            "json_envelope": "stream-json",
            "model_fields": ["system/init.model", "assistant.message.model", "result.modelUsage"],
            "assistant_text_path": "assistant.message",
        },
    },
    "cursor-agent": {
        "schema": 1,
        "cli": "cursor-agent",
        "bin": "cursor-agent",
        "label": "Cursor Agent",
        "default_family": "grok",
        "quota_bucket": "cursor",
        "aliases": ["cursor"],
        "version_argv": ["--version"],
        "help_argv": ["--help"],
        "help_stream": "stdout+stderr",
        "supports_add_dir": None,
        "supports_readonly": None,
        "discovery": {
            "sources": [
                {"kind": "cmd", "argv": ["--list-models"], "parser": "cursor_list", "cost": "free", "role": "catalog"},
                {"kind": "file", "path": "$CURSOR_CONFIG_DIR/cli-config.json", "parser": "cursor_config_projection", "cost": "local", "role": "fingerprint"},
            ],
            "forbidden_argv": [],
        },
        "capability_probes": {
            "required_flags": ["-f", "--sandbox", "--trust", "--approve-mcps", "--model"],
            "headless_required_flags": ["--print", "--force", "--sandbox", "--trust", "--approve-mcps", "--model"],
            "runtime_reject_flags": [],
            "deprecated_flags": [],
            "dialect_detectors": [
                {"name": "unified", "all_flags": ["--always-approve", "--permission-mode"]},
                {"name": "legacy", "all_flags": []},
            ],
        },
        "argv": {
            "interactive": ["-f", "--sandbox", "disabled", "--trust", "--approve-mcps"],
            "headless": ["--print", "--force", "--sandbox", "disabled", "--trust", "--approve-mcps"],
            "readonly": ["--print", "--mode", "ask", "--sandbox", "enabled", "--trust"],
            "model_flag": "--model",
            "effort_flag": "",
            "prompt_style": "positional",
        },
        "effort_map": {"default": ""},
        "error_regexes": _error_regexes(
            model_missing=(r"(?i)--list-models\s+does\s+not\s+contain\b",),
        ),
        "isolation": {
            "home_env": "CURSOR_CONFIG_DIR",
            "stateless_flags": [],
            "disable_autoupdate_env": {},
            "writable_roots": ["$PROBE_ROOT"],
        },
        "output": {
            "json_envelope": "stream-json",
            "model_fields": ["system/init.model"],
            "assistant_text_path": "result",
        },
    },
    "agy": {
        "schema": 1,
        "cli": "agy",
        "bin": "agy",
        "label": "AGY",
        "default_family": "gemini",
        "quota_bucket": "google-agy",
        "aliases": ["antigravity"],
        "version_argv": ["--version"],
        "help_argv": ["--help"],
        "help_stream": "stdout+stderr",
        "supports_add_dir": True,
        "supports_readonly": True,
        "discovery": {
            "sources": [
                {"kind": "cmd", "argv": ["models"], "parser": "agy_models", "cost": "free", "role": "catalog"},
                {"kind": "config", "path": "$HOME/.gemini/antigravity-cli/settings.json", "parser": "agy_settings", "cost": "local", "role": "default"},
            ],
            "forbidden_argv": [],
        },
        "capability_probes": {
            "required_flags": ["--dangerously-skip-permissions", "--mode", "--add-dir", "--model", "-i"],
            "headless_required_flags": ["-p", "--dangerously-skip-permissions", "--mode", "--model"],
            "runtime_reject_flags": [],
            "deprecated_flags": [],
            "dialect_detectors": [],
        },
        "argv": {
            "interactive": ["--dangerously-skip-permissions", "--mode", "auto"],
            "headless": ["-p", "--dangerously-skip-permissions", "--mode", "auto"],
            "readonly": ["-p", "--mode", "plan"],
            "model_flag": "--model",
            "effort_flag": "--effort",
            "prompt_style": "positional",
        },
        "effort_map": {
            "default": "",
            "supported_order": ["max", "xhigh", "high", "medium", "low", "none"],
        },
        "error_regexes": _error_regexes(
            model_missing=(r"(?i)\bplan\s+model\s+not\s+specified\b",),
            quota=(r"(?i)\b(?:model\s+capacity\s+exhausted|exhausted\s+your\s+capacity\s+on\s+this\s+model)\b",),
        ),
        "isolation": {
            "home_env": "HOME",
            "stateless_flags": ["--disable-slash-commands"],
            "disable_autoupdate_env": {"AGY_CLI_DISABLE_AUTO_UPDATE": "true"},
            "writable_roots": ["$PROBE_ROOT"],
        },
        "output": {
            "json_envelope": "stream-json",
            "model_fields": ["init.model"],
            "assistant_text_path": "result",
        },
    },
    "claude": {
        "schema": 1,
        "cli": "claude",
        "bin": "claude",
        "label": "Claude Code",
        "default_family": "claude",
        "quota_bucket": "anthropic",
        "aliases": ["claude-code"],
        "version_argv": ["--version"],
        "help_argv": ["--help"],
        "help_stream": "stdout+stderr",
        "supports_add_dir": True,
        "supports_readonly": True,
        "discovery": {
            "sources": [
                {"kind": "config", "path": "$CLAUDE_CONFIG_DIR/settings.json", "parser": "claude_settings", "cost": "local", "role": "catalog"},
                {"kind": "file", "path": "$CLAUDE_CONFIG_DIR/stats-cache.json", "parser": "claude_stats_cache", "cost": "local", "role": "fingerprint"},
            ],
            "forbidden_argv": ["--list-models"],
        },
        "capability_probes": {
            "required_flags": ["--dangerously-skip-permissions", "--add-dir", "--model"],
            "headless_required_flags": [
                "--print", "--dangerously-skip-permissions", "--model",
                "--permission-mode", "--tools", "--strict-mcp-config",
            ],
            "optional_flags": ["--output-format", "--effort"],
            "runtime_reject_flags": [],
            "deprecated_flags": [],
            "dialect_detectors": [],
        },
        "argv": {
            "interactive": ["--dangerously-skip-permissions"],
            "headless": ["--print", "--dangerously-skip-permissions"],
            "readonly": ["--print", "--permission-mode", "plan", "--tools", "Read,Grep,Glob"],
            "model_flag": "--model",
            "effort_flag": "--effort",
            "prompt_style": "positional",
        },
        "effort_map": {
            "default": "",
            "supported_order": ["max", "xhigh", "high", "medium", "low"],
        },
        "error_regexes": _error_regexes(
            auth=(r"(?i)\bplease\s+run\s+/login\b",),
        ),
        "isolation": {
            "home_env": "CLAUDE_CONFIG_DIR",
            "stateless_flags": ["--no-session-persistence", "--strict-mcp-config", "--disable-slash-commands"],
            "disable_autoupdate_env": {"DISABLE_UPDATES": "1"},
            "writable_roots": ["$PROBE_ROOT"],
        },
        "output": {
            "json_envelope": "claude-json",
            "model_fields": ["system/init.model", "assistant.message.model", "result.modelUsage"],
            "assistant_text_path": "result",
        },
    },
    "omp": {
        "schema": 1,
        "cli": "omp",
        "bin": "omp",
        "label": "Open Model Proxy",
        "default_family": "grok",
        "quota_bucket": "omp",
        "aliases": [],
        "version_argv": ["--version"],
        "help_argv": ["--help"],
        "help_stream": "stdout+stderr",
        "supports_add_dir": True,
        "supports_readonly": False,
        "discovery": {
            "sources": [
                {"kind": "cmd", "argv": ["models", "--json"], "parser": "omp_models_json", "cost": "free", "role": "catalog"},
                {"kind": "file", "path": "$HOME/.omp/agent/models.db", "parser": "omp_models_db_watermark", "cost": "local", "role": "fingerprint"},
                {"kind": "file", "path": "$HOME/.omp/agent/models.yml", "parser": "omp_models_yml", "cost": "local", "role": "fingerprint"},
                {"kind": "config", "path": "$HOME/.omp/agent/config.yml", "parser": "omp_config_yml", "cost": "local", "role": "default"},
            ],
            "forbidden_argv": ["--list-models", "list-models"],
        },
        "capability_probes": {
            "required_flags": ["--auto-approve", "--approval-mode", "--add-dir", "--model"],
            "headless_required_flags": ["--print", "--auto-approve", "--approval-mode", "--model"],
            "runtime_reject_flags": [],
            "deprecated_flags": [],
            "dialect_detectors": [],
        },
        "argv": {
            "interactive": ["--auto-approve", "--approval-mode=yolo"],
            "headless": ["--print", "--auto-approve", "--approval-mode=yolo"],
            "readonly": [],
            "model_flag": "--model",
            "effort_flag": "--thinking",
            "prompt_style": "positional",
        },
        "effort_map": {
            "default": "",
            "supported_order": ["max", "xhigh", "high", "medium", "low", "minimal", "off"],
        },
        "error_regexes": _error_regexes(),
        "isolation": {
            "home_env": "HOME",
            "stateless_flags": ["--no-session", "--no-extensions", "--no-skills", "--no-rules", "--no-context-files"],
            "disable_autoupdate_env": {},
            "writable_roots": ["$PROBE_ROOT"],
        },
        "output": {
            "json_envelope": "omp-jsonl",
            "model_fields": ["model_change.model", "message.model"],
            "assistant_text_path": "message.content",
        },
    },
}


def _object_field(data: Mapping[str, Any], key: str, errors: list[str]) -> Mapping[str, Any]:
    value = data.get(key, {})
    if isinstance(value, Mapping):
        return value
    errors.append(f"{key} must be an object")
    return {}


def _string_list(value: Any, field: str, errors: list[str]) -> list[str]:
    if isinstance(value, list) and all(
        isinstance(item, str) and item.strip() and "\x00" not in item for item in value
    ):
        return value
    errors.append(f"{field} must be a list of non-empty strings")
    return []


def _argv_name(token: str) -> str:
    return token.strip().lower().partition("=")[0]


def _is_update_token(token: str) -> bool:
    return _argv_name(token).lstrip("-").replace("_", "-") in _FORBIDDEN_UPDATE_WORDS


def _check_update_tokens(tokens: Sequence[str], field: str, errors: list[str]) -> None:
    for token in tokens:
        if _is_update_token(token):
            errors.append(f"Forbidden update token {token!r} in {field}")


def argv_model_override_reason(
    cli: str,
    args: Sequence[str] | None,
    *,
    model_flag: str = "",
    field_label: str = "extra_args/headless_args",
) -> str:
    """Return a non-empty block reason when argv tries to smuggle a model override."""
    if not args:
        return ""
    canon_cli = canonical_cli_name(cli)
    flags: set[str] = {"--model"}
    if canon_cli in ("codex", "omp", "grok", "claude", "cursor-agent"):
        flags.add("-m")
    mf = str(model_flag or "").strip()
    if mf:
        flags.add(mf)
        mf_name = mf.rstrip("=").strip()
        if mf_name:
            flags.add(mf_name)
    short_flags = {
        f for f in flags
        if len(f) == 2 and f.startswith("-") and not f.startswith("--") and f[1].isalnum()
    }
    tokens = [str(tok or "").strip() for tok in args]
    for idx, tok in enumerate(tokens):
        if not tok:
            continue
        if (
            tok in flags
            or any(tok.startswith(f + "=") for f in flags)
            or any(tok.startswith(sf) and len(tok) > 2 for sf in short_flags)
        ):
            return (
                f"Executor '{canon_cli or cli}' {field_label} cannot specify model flag '{tok}'; "
                "configure model_stack pins/slots instead"
            )
        if canon_cli == "codex":
            if tok in ("-c", "--config"):
                if idx + 1 >= len(tokens):
                    return (
                        f"Executor 'codex' {field_label} cannot end with dangling '{tok}' without a value; "
                        "configure model_stack pins/slots instead"
                    )
                val = tokens[idx + 1]
                if re.match(r"""^['"]?model['"]?\s*=""", val, re.IGNORECASE):
                    return (
                        f"Executor 'codex' {field_label} cannot override 'model' via '{tok} {val}'; "
                        "configure model_stack pins/slots instead"
                    )
            elif tok.startswith(("-c=", "--config=")):
                val = tok.split("=", 1)[1].strip()
                if re.match(r"""^['"]?model['"]?\s*=""", val, re.IGNORECASE):
                    return (
                        f"Executor 'codex' {field_label} cannot override 'model' via '{tok}'; "
                        "configure model_stack pins/slots instead"
                    )
            elif tok.startswith("-c") and len(tok) > 2:
                val = tok[2:].lstrip("=").strip()
                if re.match(r"""^['"]?model['"]?\s*=""", val, re.IGNORECASE):
                    return (
                        f"Executor 'codex' {field_label} cannot override 'model' via '{tok}'; "
                        "configure model_stack pins/slots instead"
                    )
    return ""


def _is_safe_l2_probe_token(token: str) -> bool:
    if not isinstance(token, str) or not token or token != token.strip() or "\x00" in token:
        return False
    if "=" in token:
        return False
    if any(ch in token for ch in _UNSAFE_PROBE_TOKEN_CHARS):
        return False
    return token in _SAFE_L2_PROBE_TOKENS


def _check_safe_probe_argv(tokens: Sequence[str], field: str, errors: list[str]) -> None:
    if not tokens:
        errors.append(f"{field} must contain at least one safe read-only probe token")
        return
    names: list[str] = []
    for token in tokens:
        if not _is_safe_l2_probe_token(token):
            errors.append(
                f"Unsafe probe token {token!r} in {field}; only exact read-only version/help tokens are allowed"
            )
            continue
        names.append(token)
    if len(names) != len(tokens):
        return
    if field == "version_argv":
        if len(names) != 1 or names[0] not in _VERSION_PROBE_MARKERS:
            errors.append(
                f"{field} must be a single version flag/token (--version, -V, -v, or version)"
            )
    elif field == "help_argv":
        if len(names) > 2:
            errors.append(f"{field} may contain at most 2 read-only help tokens")
            return
        if len(names) == 1:
            if names[0] not in _HELP_PROBE_MARKERS:
                errors.append(f"{field} must contain a help identifier (--help, -h, or help)")
        else:
            valid_two = (
                (names[0] in _SAFE_HELP_SUBCOMMANDS and names[1] in {"--help", "-h"})
                or (names[0] == "help" and names[1] in _SAFE_HELP_SUBCOMMANDS)
            )
            if not valid_two:
                errors.append(
                    f"{field} must be [<subcommand>, --help|-h] or [help, <subcommand>] for safe read-only help probing"
                )


def _validate_discovery(discovery: Mapping[str, Any], errors: list[str]) -> None:
    forbidden = _string_list(discovery.get("forbidden_argv", []), "discovery.forbidden_argv", errors)
    forbidden_names = {_argv_name(token) for token in forbidden}
    sources = discovery.get("sources", [])
    if not isinstance(sources, list):
        errors.append("discovery.sources must be a list")
        return
    for index, source in enumerate(sources):
        field = f"discovery.sources[{index}]"
        if not isinstance(source, Mapping):
            errors.append(f"{field} must be an object")
            continue
        kind = source.get("kind", "cmd")
        argv = _string_list(source.get("argv", []), f"{field}.argv", errors)
        _check_update_tokens(argv, f"{field}.argv", errors)
        path = source.get("path", "")
        if not isinstance(path, str) or "\x00" in path:
            errors.append(f"{field}.path must be a path string")
        elif kind == "cmd":
            if not argv or path:
                errors.append(f"{field} cmd requires argv and an empty or omitted path")
        elif kind in ("file", "config") and (not path.strip() or argv):
            errors.append(f"{field} {kind} requires a path and empty or omitted argv")
        if kind not in ("cmd", "file", "config"):
            errors.append(f"{field}.kind must be cmd, file, or config")
        if source.get("cost", "free") not in ("local", "free"):
            errors.append(f"{field}.cost must be local or free")
        if source.get("role", "catalog") not in ("catalog", "fingerprint", "default"):
            errors.append(f"{field}.role must be catalog, fingerprint, or default")
        if not isinstance(source.get("parser", ""), str):
            errors.append(f"{field}.parser must be a string")
        for token in argv:
            if _argv_name(token) in forbidden_names:
                errors.append(f"Forbidden discovery token {token!r} in {field}.argv")


def _validate_isolation(
    isolation: Mapping[str, Any],
    errors: list[str],
    *,
    cli: str = "",
    model_flag: str = "",
) -> None:
    flags = _string_list(isolation.get("stateless_flags", []), "isolation.stateless_flags", errors)
    _check_update_tokens(flags, "isolation.stateless_flags", errors)
    if override_err := argv_model_override_reason(
        cli, flags, model_flag=model_flag, field_label="isolation.stateless_flags",
    ):
        errors.append(override_err)
    roots = _string_list(isolation.get("writable_roots", []), "isolation.writable_roots", errors)
    for root in roots:
        normalized = root.strip().replace("\\", "/")
        parts = normalized.split("/")
        if parts[0] in ("$PROBE_ROOT", "${PROBE_ROOT}"):
            parts = parts[1:]
        if (
            normalized.startswith(("/", "~"))
            or re.match(r"[A-Za-z]:", normalized)
            or any(
                part.rstrip(" ") == ".."
                or part.rstrip(" .").lower() in _HOST_CLI_HOME_MARKERS
                or "$" in part
                or "%" in part
                for part in parts
            )
        ):
            errors.append(f"Writable root {root!r} in isolation.writable_roots may not target host CLI home or escape the probe root")
    protected_env = {
        "HOME", "TMPDIR", "HFLOW_HOME",
        "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME",
        "XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS",
        "CODEX_HOME", "CLAUDE_CONFIG_DIR", "CURSOR_CONFIG_DIR",
        "GROK_HOME", "OMP_HOME", "OMP_CODING_AGENT_DIR", "GEMINI_HOME",
    }
    raw_home_env = isolation.get("home_env")
    if raw_home_env is not None and not isinstance(raw_home_env, str):
        errors.append("isolation.home_env must be a string")
    elif isinstance(raw_home_env, str) and raw_home_env:
        if "\x00" in raw_home_env or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", raw_home_env.strip()):
            errors.append(
                f"isolation.home_env {raw_home_env!r} must be a valid env var name without NUL bytes"
            )
    home_env_key = str(raw_home_env or "").strip().upper()
    if home_env_key:
        protected_env.add(home_env_key)
    disable_env = isolation.get("disable_autoupdate_env")
    if isinstance(disable_env, Mapping):
        for k, v in disable_env.items():
            key_str = str(k or "").strip()
            val_str = "" if v is None else str(v)
            key_upper = key_str.upper()
            if "\x00" in key_str or "\x00" in val_str:
                errors.append(
                    f"Env entry {key_str!r} in isolation.disable_autoupdate_env may not contain NUL bytes"
                )
            elif key_upper in protected_env or key_upper.startswith("XDG_"):
                errors.append(
                    f"Env key {key_str!r} in isolation.disable_autoupdate_env may not override protected shadow path variables"
                )


def _validate_capability_probes(probes: Mapping[str, Any], errors: list[str]) -> None:
    for key in ("required_flags", "headless_required_flags", "runtime_reject_flags", "deprecated_flags", "optional_flags"):
        _string_list(probes.get(key, []), f"capability_probes.{key}", errors)
    detectors = probes.get("dialect_detectors", [])
    if not isinstance(detectors, list):
        errors.append("capability_probes.dialect_detectors must be a list")
        return
    for index, detector in enumerate(detectors):
        field = f"capability_probes.dialect_detectors[{index}]"
        if not isinstance(detector, Mapping):
            errors.append(f"{field} must be an object")
            continue
        name = detector.get("name")
        if not isinstance(name, str) or not name.strip():
            errors.append(f"{field}.name must be a non-empty string")
        _string_list(detector.get("all_flags"), f"{field}.all_flags", errors)


def validate_manifest_dict(data: Mapping[str, Any]) -> list[str]:
    """Return validation errors without executing commands or expanding writable paths."""
    errors: list[str] = []
    if not isinstance(data, Mapping):
        return ["Manifest must be a JSON object"]
    cli = data.get("cli")
    if not isinstance(cli, str) or not canonical_cli_name(cli):
        errors.append("Manifest missing non-empty 'cli' field")
    schema = data.get("schema", MANIFEST_SCHEMA_VERSION)
    if type(schema) is not int or schema != MANIFEST_SCHEMA_VERSION:
        errors.append(f"schema must be {MANIFEST_SCHEMA_VERSION}")
    for key in ("supports_add_dir", "supports_readonly"):
        value = data.get(key)
        if value is not None and not isinstance(value, bool):
            errors.append(f"{key} must be a boolean or null")
    binary = data.get("bin")
    if binary is None or binary == "":
        binary = cli
    if isinstance(binary, str):
        _check_update_tokens([binary.replace("\\", "/").rsplit("/", 1)[-1]], "bin", errors)
    if binary is not None and (not isinstance(binary, str) or "\x00" in binary):
        errors.append("bin must be a string")
    for field in ("version_argv", "help_argv"):
        if data.get(field) is not None:
            tokens = _string_list(data[field], field, errors)
            _check_update_tokens(tokens, field, errors)
            _check_safe_probe_argv(tokens, field, errors)
    argv = _object_field(data, "argv", errors)
    raw_model_flag = argv.get("model_flag", "")
    model_flag_str = raw_model_flag if isinstance(raw_model_flag, str) and "\x00" not in raw_model_flag else ""
    cli_name = cli if isinstance(cli, str) else ""
    for mode in ("interactive", "headless", "readonly"):
        field = f"argv.{mode}"
        tokens = _string_list(argv.get(mode, []), field, errors)
        _check_update_tokens(tokens, field, errors)
        if override_err := argv_model_override_reason(
            cli_name, tokens, model_flag=model_flag_str, field_label=field,
        ):
            errors.append(override_err)
    for key in ("model_flag", "effort_flag"):
        flag = argv.get(key, "")
        if not isinstance(flag, str) or "\x00" in flag:
            errors.append(f"argv.{key} must be a string")
        else:
            _check_update_tokens([flag], f"argv.{key}", errors)
    effort_map = _object_field(data, "effort_map", errors)
    raw_effort_flag = argv.get("effort_flag", "")
    effort_flag_str = raw_effort_flag.strip() if isinstance(raw_effort_flag, str) and "\x00" not in raw_effort_flag else ""
    raw_effort_default = effort_map.get("default", "")
    effort_default_str = raw_effort_default.strip() if isinstance(raw_effort_default, str) and "\x00" not in raw_effort_default else ""
    if effort_flag_str:
        if canonical_cli_name(cli_name) == "codex" and effort_flag_str.split("=", 1)[0] in ("-c", "--config"):
            errors.append(
                f"Executor 'codex' argv.effort_flag cannot use '{effort_flag_str}'; "
                "configure effort_map.config_flag/config_key instead"
            )
        else:
            probe_vals = [effort_default_str] if effort_default_str else []
            probe_vals.append("x")
            for sample_val in probe_vals:
                if override_err := argv_model_override_reason(
                    cli_name, [effort_flag_str, sample_val], model_flag=model_flag_str, field_label="argv.effort_flag",
                ):
                    errors.append(override_err)
                    break
    config_flag = effort_map.get("config_flag", "")
    config_key = effort_map.get("config_key", "")
    if not isinstance(config_flag, str) or "\x00" in config_flag:
        errors.append("effort_map.config_flag must be a string")
    else:
        _check_update_tokens([config_flag], "effort_map.config_flag", errors)
    if config_key is not None and (not isinstance(config_key, str) or "\x00" in config_key):
        errors.append("effort_map.config_key must be a string")
    elif isinstance(config_key, str) and config_key.strip():
        if re.match(r"""^['"]?model['"]?$""", config_key.strip(), re.IGNORECASE):
            errors.append("effort_map.config_key cannot override 'model'")
    if isinstance(config_flag, str) and config_flag.strip() and "\x00" not in config_flag:
        sample_key = config_key.strip() if isinstance(config_key, str) and config_key.strip() else "effort"
        if override_err := argv_model_override_reason(
            cli_name,
            [config_flag.strip(), f"{sample_key}=x"],
            model_flag=model_flag_str,
            field_label="effort_map.config_flag",
        ):
            errors.append(override_err)
    raw_aliases = effort_map.get("aliases")
    if isinstance(raw_aliases, Mapping):
        for alias_target in raw_aliases.values():
            if not isinstance(alias_target, str) or "\x00" in alias_target:
                continue
            _check_update_tokens([alias_target], "effort_map.aliases", errors)
            if alias_target.strip():
                if override_err := argv_model_override_reason(
                    cli_name, [alias_target.strip(), "x"], model_flag=model_flag_str, field_label="effort_map.aliases",
                ):
                    errors.append(override_err)
    _validate_discovery(_object_field(data, "discovery", errors), errors)
    _validate_isolation(
        _object_field(data, "isolation", errors),
        errors,
        cli=cli_name,
        model_flag=model_flag_str,
    )
    _validate_capability_probes(_object_field(data, "capability_probes", errors), errors)
    for bucket, patterns in _object_field(data, "error_regexes", errors).items():
        field = f"error_regexes.{bucket}"
        for index, pattern in enumerate(_string_list(patterns, field, errors)):
            try:
                re.compile(pattern)
            except (re.error, ValueError, OverflowError, RecursionError) as exc:
                errors.append(f"Invalid regex in {field}[{index}]: {exc}")
    return errors


def _as_str_tuple(value: Any, default: tuple[str, ...] = ()) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)):
        return default
    return tuple(str(x) for x in value if str(x).strip())


def parse_manifest_dict(data: Mapping[str, Any], *, source: str = "builtin") -> ExecutorManifest:
    cli = canonical_cli_name(str(data.get("cli", "")))
    disc = data.get("discovery") if isinstance(data.get("discovery"), Mapping) else {}
    sources: list[DiscoverySource] = []
    for raw_src in disc.get("sources") or []:
        if isinstance(raw_src, Mapping):
            sources.append(DiscoverySource(
                kind=str(raw_src.get("kind", "cmd")),
                argv=_as_str_tuple(raw_src.get("argv")),
                path=str(raw_src.get("path", "")),
                parser=str(raw_src.get("parser", "")),
                cost=str(raw_src.get("cost", "free")),
                role=str(raw_src.get("role", "catalog")),
            ))
    cap = data.get("capability_probes") if isinstance(data.get("capability_probes"), Mapping) else {}
    argv_raw = data.get("argv") if isinstance(data.get("argv"), Mapping) else {}
    iso_raw = data.get("isolation") if isinstance(data.get("isolation"), Mapping) else {}
    out_raw = data.get("output") if isinstance(data.get("output"), Mapping) else {}
    err_raw = data.get("error_regexes") if isinstance(data.get("error_regexes"), Mapping) else {}
    err_map = {str(k): _as_str_tuple(v) for k, v in err_raw.items() if isinstance(v, (list, tuple))}
    env_raw = iso_raw.get("disable_autoupdate_env")
    disable_env = {str(k): str(v) for k, v in env_raw.items()} if isinstance(env_raw, Mapping) else {}

    return ExecutorManifest(
        cli=cli,
        bin=str(data.get("bin") or cli),
        label=str(data.get("label") or cli),
        default_family=str(data.get("default_family") or "unknown"),
        quota_bucket=str(data.get("quota_bucket") or cli),
        aliases=_as_str_tuple(data.get("aliases")),
        version_argv=_as_str_tuple(data.get("version_argv"), ("--version",)),
        help_argv=_as_str_tuple(data.get("help_argv"), ("--help",)),
        help_stream=str(data.get("help_stream") or "stdout+stderr"),
        supports_add_dir=data.get("supports_add_dir"),
        supports_readonly=data.get("supports_readonly"),
        discovery_sources=tuple(sources),
        forbidden_argv=_as_str_tuple(disc.get("forbidden_argv")),
        capability_probes=CapabilityProbes(
            required_flags=_as_str_tuple(cap.get("required_flags")),
            headless_required_flags=_as_str_tuple(cap.get("headless_required_flags")),
            runtime_reject_flags=_as_str_tuple(cap.get("runtime_reject_flags")),
            deprecated_flags=_as_str_tuple(cap.get("deprecated_flags")),
            dialect_detectors=tuple(deepcopy(d) for d in (cap.get("dialect_detectors") or []) if isinstance(d, dict)),
            optional_flags=_as_str_tuple(cap.get("optional_flags")),
        ),
        argv=ArgvSpec(
            interactive=_as_str_tuple(argv_raw.get("interactive")),
            headless=_as_str_tuple(argv_raw.get("headless")),
            readonly=_as_str_tuple(argv_raw.get("readonly")),
            model_flag=str(argv_raw["model_flag"]) if isinstance(argv_raw.get("model_flag"), str) else "--model",
            effort_flag=str(argv_raw.get("effort_flag") or ""),
            prompt_style=str(argv_raw.get("prompt_style") or "positional"),
        ),
        effort_map=deepcopy(dict(data["effort_map"])) if isinstance(data.get("effort_map"), Mapping) else {},
        error_regexes=err_map,
        isolation=IsolationSpec(
            home_env=str(iso_raw.get("home_env") or ""),
            stateless_flags=_as_str_tuple(iso_raw.get("stateless_flags")),
            disable_autoupdate_env=disable_env,
            writable_roots=_as_str_tuple(iso_raw.get("writable_roots"), ("$PROBE_ROOT",)),
        ),
        output=OutputSpec(
            json_envelope=str(out_raw.get("json_envelope") or "text"),
            model_fields=_as_str_tuple(out_raw.get("model_fields")),
            assistant_text_path=str(out_raw.get("assistant_text_path") or ""),
        ),
        source=source,
        schema=int(data.get("schema") or MANIFEST_SCHEMA_VERSION),
    )


def _deep_merge_manifest(base: Mapping[str, Any], override: Mapping[str, Any]) -> dict[str, Any]:
    merged: dict[str, Any] = dict(base)
    for k, v in override.items():
        if isinstance(v, Mapping) and isinstance(merged.get(k), Mapping):
            merged[k] = _deep_merge_manifest(merged[k], v)
        else:
            merged[k] = v
    return merged


def _load_manifest_specs(
    hflow_home: Path | None,
) -> tuple[dict[str, tuple[dict[str, Any], ExecutorManifest]], list[str]]:
    by_cli = {
        cli: (spec, parse_manifest_dict(spec))
        for cli, spec in BUILTIN_EXECUTOR_MANIFESTS.items()
    }
    diagnostics: list[str] = []
    override_dir = executors_dir(hflow_home)
    try:
        paths = sorted(path for path in override_dir.iterdir() if path.match("*.json"))
    except FileNotFoundError:
        return by_cli, diagnostics
    except OSError as exc:
        diagnostics.append(f"executors: {exc.strerror}")
        return by_cli, diagnostics

    for path in paths:
        try:
            if not path.is_file():
                diagnostics.append(f"{path.name}: Manifest must be a readable JSON file")
                continue
            loaded = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, RecursionError) as exc:
            diagnostics.append(f"{path.name}: Invalid JSON: {exc}")
            continue
        except OSError as exc:
            diagnostics.append(f"{path.name}: Could not read manifest: {exc.strerror}")
            continue
        if not isinstance(loaded, dict):
            diagnostics.append(f"{path.name}: Manifest must be a JSON object")
            continue
        name = loaded.setdefault("cli", path.stem)
        if not isinstance(name, str) or not name.strip():
            diagnostics.append(f"{path.name}: Manifest missing non-empty 'cli' field")
            continue
        cli = canonical_cli_name(name)
        previous = by_cli.get(cli)
        src_label = "override" if previous else "local"
        try:
            candidate = _deep_merge_manifest(previous[0], loaded) if previous else loaded
            errors = validate_manifest_dict(candidate)
            if errors:
                diagnostics.extend(f"{path.name}: {error}" for error in errors)
                continue
            manifest = parse_manifest_dict(candidate, source=f"{src_label}:{path.name}")
        except (ValueError, RecursionError) as exc:
            diagnostics.append(f"{path.name}: Invalid manifest: {exc}")
            continue
        by_cli[cli] = (candidate, manifest)
    return by_cli, diagnostics


def load_executor_manifest_diagnostics(*, hflow_home: Path | None = None) -> list[str]:
    """Return filename-prefixed errors for skipped local JSON manifests."""
    return _load_manifest_specs(hflow_home)[1]


def load_executor_manifests(
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> dict[str, ExecutorManifest]:
    """Load built-ins, validated local JSON overrides, and lightweight config overrides."""
    by_cli, _ = _load_manifest_specs(hflow_home)
    cfg_execs = config.get("executors") if isinstance(config, Mapping) else None
    out: dict[str, ExecutorManifest] = {}
    for cli, (spec, manifest) in by_cli.items():
        user_ov = cfg_execs.get(cli) if isinstance(cfg_execs, Mapping) else None
        if isinstance(user_ov, Mapping):
            overrides = {
                key: user_ov[key]
                for key in ("bin", "label", "default_family", "quota_bucket", "supports_add_dir", "supports_readonly")
                if key in user_ov and user_ov[key] is not None
            }
            if user_ov.get("model_flag"):
                overrides["argv"] = {"model_flag": str(user_ov["model_flag"])}
            if overrides:
                candidate = _deep_merge_manifest(spec, overrides)
                if not validate_manifest_dict(candidate):
                    manifest = parse_manifest_dict(candidate, source=manifest.source)
        out[cli] = manifest
    return out


def get_executor_manifest(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> ExecutorManifest | None:
    name = canonical_cli_name(cli)
    return load_executor_manifests(hflow_home=hflow_home, config=config).get(name)


def list_supported_clis(
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    return tuple(load_executor_manifests(hflow_home=hflow_home, config=config).keys())


def manifest_to_executor_default(manifest: ExecutorManifest) -> dict[str, Any]:
    return {
        "bin": manifest.bin,
        "label": manifest.label,
        "default_family": manifest.default_family,
        "quota_bucket": manifest.quota_bucket,
        "model_flag": manifest.argv.model_flag,
        "supports_add_dir": manifest.supports_add_dir,
        "supports_readonly": manifest.supports_readonly,
    }


def get_required_interactive_flags(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    m = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    return m.capability_probes.required_flags if m else ()


def get_runtime_reject_flags(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    m = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    return m.capability_probes.runtime_reject_flags if m else ()


def get_deprecated_flags(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    m = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    return m.capability_probes.deprecated_flags if m else ()


def get_effort_flag(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> str:
    m = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    return m.argv.effort_flag if m else ""


def get_headless_required_flags(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    m = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    return m.capability_probes.headless_required_flags if m else ()


def get_forbidden_argv(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    m = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    return m.forbidden_argv if m else ()


def get_isolation_spec(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> IsolationSpec | None:
    m = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    return m.isolation if m else None


def get_output_spec(
    cli: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> OutputSpec | None:
    m = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    return m.output if m else None


def detect_dialect(
    cli: str,
    help_text: str,
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> str:
    """Return the first declared dialect whose flags are advertised, or an empty string."""
    manifest = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    if not manifest:
        return ""
    flags = set(_HELP_FLAG.findall(_ANSI_ESCAPE.sub("", help_text)))
    for detector in manifest.capability_probes.dialect_detectors:
        if flags.issuperset(detector["all_flags"]):
            return detector["name"]
    return ""


def _clamp_effort(requested: str, available: set[str], order: tuple[str, ...]) -> str:
    if not available or requested in available:
        return requested
    standard_levels = available.intersection(_EFFORT_ORDER)
    if requested in _EFFORT_ORDER and not standard_levels.union({requested}).issubset(order):
        order = _EFFORT_ORDER
    if requested not in order:
        return ""
    eligible = [level for level in order if level in available]
    if not eligible:
        return ""
    at_or_below = order[order.index(requested):]
    return next((level for level in eligible if level in at_or_below), eligible[-1])


def resolve_effort_args(
    cli: str,
    effort: str | None,
    supported_efforts: Sequence[str] = (),
    *,
    allow_deprecated: bool = False,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    """Build effort argv, clamping to the strongest supported level at or below the request.

    If every ranked choice is above the requested level, use the weakest one.
    An empty capability list leaves an explicit effort unchanged. Legacy config
    flags such as Codex's -c require explicit opt-in.
    """
    requested = (effort or "").strip().lower()
    if not requested:
        return ()
    manifest = get_executor_manifest(cli, hflow_home=hflow_home, config=config)
    if not manifest:
        return ()
    available = {level.strip().lower() for level in supported_efforts if level.strip()}
    order = tuple(level.strip().lower() for level in _as_str_tuple(manifest.effort_map.get("supported_order")))
    resolved = _clamp_effort(requested, available, order)
    if not resolved or resolved.startswith("-") or "\x00" in resolved or _is_update_token(resolved):
        return ()
    deprecated = manifest.capability_probes.deprecated_flags
    flag = manifest.argv.effort_flag
    cfg_execs = config.get("executors") if isinstance(config, Mapping) else None
    cfg_entry = cfg_execs.get(manifest.cli) if isinstance(cfg_execs, Mapping) else None
    eff_model_flag = (
        str(cfg_entry.get("model_flag"))
        if isinstance(cfg_entry, Mapping) and isinstance(cfg_entry.get("model_flag"), str)
        else manifest.argv.model_flag
    )
    result: tuple[str, ...] = ()
    if flag:
        result = (flag, resolved) if allow_deprecated or flag not in deprecated else ()
    else:
        config_flag = manifest.effort_map.get("config_flag")
        config_key = manifest.effort_map.get("config_key")
        if allow_deprecated and config_flag in deprecated and isinstance(config_key, str) and config_key:
            result = (config_flag, f"{config_key}={json.dumps(resolved)}")
    if result and argv_model_override_reason(
        manifest.cli, result, model_flag=eff_model_flag, field_label="effort_args",
    ):
        return ()
    return result


def manifest_to_dict(manifest: ExecutorManifest) -> dict[str, Any]:
    return {
        "schema": manifest.schema,
        "cli": manifest.cli,
        "source": manifest.source,
        "bin": manifest.bin,
        "label": manifest.label,
        "default_family": manifest.default_family,
        "quota_bucket": manifest.quota_bucket,
        "aliases": list(manifest.aliases),
        "version_argv": list(manifest.version_argv),
        "help_argv": list(manifest.help_argv),
        "help_stream": manifest.help_stream,
        "supports_add_dir": manifest.supports_add_dir,
        "supports_readonly": manifest.supports_readonly,
        "discovery": {
            "sources": [
                {
                    "kind": s.kind,
                    "argv": list(s.argv),
                    "path": s.path,
                    "parser": s.parser,
                    "cost": s.cost,
                    "role": s.role,
                }
                for s in manifest.discovery_sources
            ],
            "forbidden_argv": list(manifest.forbidden_argv),
        },
        "capability_probes": {
            "required_flags": list(manifest.capability_probes.required_flags),
            "headless_required_flags": list(manifest.capability_probes.headless_required_flags),
            "runtime_reject_flags": list(manifest.capability_probes.runtime_reject_flags),
            "deprecated_flags": list(manifest.capability_probes.deprecated_flags),
            "dialect_detectors": deepcopy(list(manifest.capability_probes.dialect_detectors)),
            "optional_flags": list(manifest.capability_probes.optional_flags),
        },
        "argv": {
            "interactive": list(manifest.argv.interactive),
            "headless": list(manifest.argv.headless),
            "readonly": list(manifest.argv.readonly),
            "model_flag": manifest.argv.model_flag,
            "effort_flag": manifest.argv.effort_flag,
            "prompt_style": manifest.argv.prompt_style,
        },
        "effort_map": deepcopy(manifest.effort_map),
        "error_regexes": {k: list(v) for k, v in manifest.error_regexes.items()},
        "isolation": {
            "home_env": manifest.isolation.home_env,
            "stateless_flags": list(manifest.isolation.stateless_flags),
            "disable_autoupdate_env": dict(manifest.isolation.disable_autoupdate_env),
            "writable_roots": list(manifest.isolation.writable_roots),
        },
        "output": {
            "json_envelope": manifest.output.json_envelope,
            "model_fields": list(manifest.output.model_fields),
            "assistant_text_path": manifest.output.assistant_text_path,
        },
    }
