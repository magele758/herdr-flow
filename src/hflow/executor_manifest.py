"""Declarative ExecutorManifest registry with built-in 6-CLI specs and safe local JSON overrides.

Strictly non-mutating: manifests describe read-only discovery, capability probes,
CLI argv construction, error regexes, and shadow-sandbox isolation settings.
Auto-update/upgrade commands or host coding-CLI config writes are forbidden.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
from typing import Any, Mapping

MANIFEST_SCHEMA_VERSION = 1

_FORBIDDEN_UPDATE_WORDS = frozenset({
    "update", "upgrade", "self-update", "autoupdate", "auto-update",
})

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


def canonical_cli_name(cli: str) -> str:
    raw = str(cli or "").strip().lower()
    return _CLI_ALIASES.get(raw, raw)


def _hflow_home(hflow_home: Path | None = None) -> Path:
    if hflow_home is not None:
        return Path(hflow_home).expanduser()
    env_home = os.environ.get("HFLOW_HOME", "").strip()
    if env_home:
        return Path(env_home).expanduser()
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
            "config_key": "model_reasoning_effort",
            "supported_order": ["ultra", "max", "xhigh", "high", "medium", "low"],
        },
        "error_regexes": {
            "quota": [],
            "rate_limit": [],
            "model_missing": [],
            "flag_rejected": [],
            "auth": [],
        },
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
        },
        "error_regexes": {
            "quota": [],
            "rate_limit": [],
            "model_missing": [],
            "flag_rejected": [],
            "auth": [],
        },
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
        "error_regexes": {
            "quota": [],
            "rate_limit": [],
            "model_missing": [],
            "flag_rejected": [],
            "auth": [],
        },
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
        "error_regexes": {
            "quota": [],
            "rate_limit": [],
            "model_missing": [],
            "flag_rejected": [],
            "auth": [],
        },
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
            "headless_required_flags": ["--print", "--dangerously-skip-permissions", "--model"],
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
        "error_regexes": {
            "quota": [],
            "rate_limit": [],
            "model_missing": [],
            "flag_rejected": [],
            "auth": [],
        },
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
        "error_regexes": {
            "quota": [],
            "rate_limit": [],
            "model_missing": [],
            "flag_rejected": [],
            "auth": [],
        },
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


def validate_manifest_dict(data: Mapping[str, Any]) -> list[str]:
    """Validate an ExecutorManifest dict, rejecting unsafe update/host-write directives."""
    errors: list[str] = []
    if not isinstance(data, Mapping):
        return ["Manifest must be a JSON object"]
    cli = canonical_cli_name(str(data.get("cli", "")))
    if not cli:
        errors.append("Manifest missing non-empty 'cli' field")
    for list_key in ("version_argv", "help_argv"):
        val = data.get(list_key)
        if val is not None and not isinstance(val, list):
            errors.append(f"'{list_key}' must be a list of strings")
        elif isinstance(val, list):
            for tok in val:
                if str(tok).strip().lower() in _FORBIDDEN_UPDATE_WORDS:
                    errors.append(f"Forbidden update token {tok!r} in '{list_key}'")
    disc = data.get("discovery")
    if isinstance(disc, Mapping):
        for src in disc.get("sources") or []:
            if isinstance(src, Mapping):
                for tok in src.get("argv") or []:
                    if str(tok).strip().lower() in _FORBIDDEN_UPDATE_WORDS:
                        errors.append(f"Forbidden update token {tok!r} in discovery source argv")
    iso = data.get("isolation")
    if isinstance(iso, Mapping):
        for root in iso.get("writable_roots") or []:
            r_str = str(root).strip()
            if any(marker in r_str for marker in _HOST_CLI_HOME_MARKERS):
                errors.append(f"Writable root {r_str!r} may not target host CLI home")
    err_rx = data.get("error_regexes")
    if isinstance(err_rx, Mapping):
        for bucket, patterns in err_rx.items():
            if not isinstance(patterns, list):
                errors.append(f"error_regexes.{bucket} must be a list")
                continue
            for pat in patterns:
                try:
                    re.compile(str(pat))
                except re.error as exc:
                    errors.append(f"Invalid regex in error_regexes.{bucket}: {exc}")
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
            dialect_detectors=tuple(d for d in (cap.get("dialect_detectors") or []) if isinstance(d, dict)),
        ),
        argv=ArgvSpec(
            interactive=_as_str_tuple(argv_raw.get("interactive")),
            headless=_as_str_tuple(argv_raw.get("headless")),
            readonly=_as_str_tuple(argv_raw.get("readonly")),
            model_flag=str(argv_raw.get("model_flag") or "--model"),
            effort_flag=str(argv_raw.get("effort_flag") or ""),
            prompt_style=str(argv_raw.get("prompt_style") or "positional"),
        ),
        effort_map=dict(data.get("effort_map")) if isinstance(data.get("effort_map"), Mapping) else {},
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


def load_executor_manifests(
    *,
    hflow_home: Path | None = None,
    config: Mapping[str, Any] | None = None,
) -> dict[str, ExecutorManifest]:
    """Load built-in manifests merged with validated local JSON overrides."""
    raw_by_cli: dict[str, tuple[dict[str, Any], str]] = {
        cli: (dict(spec), "builtin")
        for cli, spec in BUILTIN_EXECUTOR_MANIFESTS.items()
    }
    override_dir = executors_dir(hflow_home)
    if override_dir.is_dir():
        for path in sorted(override_dir.glob("*.json")):
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(loaded, Mapping):
                continue
            cli = canonical_cli_name(str(loaded.get("cli") or path.stem))
            candidate = _deep_merge_manifest(raw_by_cli[cli][0], loaded) if cli in raw_by_cli else dict(loaded, cli=cli)
            if validate_manifest_dict(candidate):
                continue
            src_label = f"override:{path.name}" if cli in raw_by_cli else f"local:{path.name}"
            raw_by_cli[cli] = (candidate, src_label)

    # Apply lightweight config.executors.<cli> overrides (bin/family/quota/model_flag/supports_*)
    cfg_execs = config.get("executors") if isinstance(config, Mapping) and isinstance(config.get("executors"), Mapping) else {}
    out: dict[str, ExecutorManifest] = {}
    for cli, (spec, src_label) in raw_by_cli.items():
        merged = dict(spec)
        user_ov = cfg_execs.get(cli) if isinstance(cfg_execs, Mapping) else None
        if isinstance(user_ov, Mapping):
            for key in ("bin", "label", "default_family", "quota_bucket", "supports_add_dir", "supports_readonly"):
                if key in user_ov and user_ov[key] is not None:
                    merged[key] = user_ov[key]
            if user_ov.get("model_flag"):
                argv_copy = dict(merged.get("argv") or {})
                argv_copy["model_flag"] = str(user_ov["model_flag"])
                merged["argv"] = argv_copy
        out[cli] = parse_manifest_dict(merged, source=src_label)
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
            "dialect_detectors": list(manifest.capability_probes.dialect_detectors),
        },
        "argv": {
            "interactive": list(manifest.argv.interactive),
            "headless": list(manifest.argv.headless),
            "readonly": list(manifest.argv.readonly),
            "model_flag": manifest.argv.model_flag,
            "effort_flag": manifest.argv.effort_flag,
            "prompt_style": manifest.argv.prompt_style,
        },
        "effort_map": dict(manifest.effort_map),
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
