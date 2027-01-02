#!/usr/bin/env python3
"""Stateful 2-level multi-agent orchestrator for Herdr (hc + herdr-app)."""

from __future__ import annotations

import argparse
import concurrent.futures
from collections.abc import Callable, Sequence
from contextlib import contextmanager
import fnmatch
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

if not __package__:  # Support invoking the legacy driver as a script.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from hflow import contracts, executor_manifest, model_stack
from hflow.workspace_hydration import hydrate_workspace, resolve_hydration_policy


def _default_extra_path() -> list[str]:
    home = Path.home()
    paths = [
        str(home / ".local" / "bin"),
        str(home / ".opencode" / "bin"),
    ]
    nvm_root = home / ".nvm" / "versions" / "node"
    if nvm_root.is_dir():
        versions = sorted(
            (p / "bin" for p in nvm_root.iterdir() if (p / "bin").is_dir()),
            reverse=True,
        )
        if versions:
            paths.append(str(versions[0]))
    paths.extend(["/opt/homebrew/bin", "/usr/local/bin"])
    return paths


EXTRA_PATH = _default_extra_path()

RUNNERS = {
    "codex": {"bin": "codex", "template": "worker-codex", "tier": "第一组·高难攻坚"},
    "claude": {"bin": "claude", "template": "worker-claude", "tier": "第一组·高难/复杂工程 (Claude Code)"},
    "agy": {"bin": "agy", "template": "worker-agy", "tier": "第一组·高难/跨模块"},
    "cursor-high": {
        "bin": "cursor-agent",
        "template": "worker-cursor-high",
        "tier": "第一组·机动高配 (claude-opus-5-5-high)",
    },
    "grok": {"bin": "grok", "template": "worker-grok", "tier": "第二组·中坚业务"},
    "cursor-mid": {
        "bin": "cursor-agent",
        "template": "worker-cursor-mid",
        "tier": "第二组·默认/机动中配 (grok-4.7-xhigh / @500k)",
    },
    "cursor-sonnet": {
        "bin": "cursor-agent",
        "template": "worker-cursor-sonnet",
        "tier": "第二组·机动中配 (claude-sonnet-5-5-high)",
    },
    "omp": {"bin": "omp", "template": "worker-omp", "tier": "第三组·轻量/单测"},
    "cursor-low": {
        "bin": "cursor-agent",
        "template": "worker-cursor-low",
        "tier": "第三组·机动低配 (grok-4.7-medium-fast)",
    },
    "cursor-glm": {
        "bin": "cursor-agent",
        "template": "worker-cursor-glm",
        "tier": "第三组·机动低配 (GLM 5.2 / glm-5.2-high)",
    },
    "mock": {"bin": sys.executable, "template": None, "tier": "零开销自测"},
}

CURSOR_TIER_MODELS = {
    "cursor-high": "claude-opus-5-5-high",
    "cursor-mid": "grok-4.7-xhigh",
    "cursor-sonnet": "claude-sonnet-5-5-high",
    "cursor-low": "grok-4.7-medium-fast",
    "cursor-glm": "glm-5.2-high",
}

CURSOR_UNIFIED_TIER_MODELS = {
    "cursor-high": "claude-opus-5-5-high",
    "cursor-mid": model_stack.CURSOR_MID_UNIFIED_MODEL,
    "cursor-sonnet": "claude-sonnet-5-5-high",
    "cursor-low": "grok-4.7-medium-fast",
    "cursor-glm": "glm-5.2-high",
}


def effective_cursor_tier_models(unified: bool | None = None) -> dict[str, str]:
    """Merge default Cursor tier models with ModelStack catalog/pins and legacy config/env overrides."""
    use_unified = cursor_agent_is_unified() if unified is None else unified
    models = dict(CURSOR_UNIFIED_TIER_MODELS if use_unified else CURSOR_TIER_MODELS)
    try:
        from hflow import model_stack
        stack = model_stack.ModelStack()
        for tier in tuple(models.keys()):
            try:
                resolved = stack.resolve_slot(tier, refresh=False, unified_cursor=use_unified)
            except KeyError:
                models.pop(tier, None)
                continue
            if resolved.source == "unavailable":
                models[tier] = ""
            elif resolved.source != "fallback" and resolved.model_id:
                models[tier] = resolved.model_id
        return models
    except Exception:
        pass
    cfg_path = Path(os.environ.get("HFLOW_HOME") or (Path.home() / ".herdr" / "hflow")).expanduser() / "config.json"
    try:
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        if isinstance(cfg, dict):
            key = "cursor_unified_models" if use_unified else "cursor_models"
            overrides = cfg.get(key)
            if isinstance(overrides, dict):
                for tier, val in overrides.items():
                    if isinstance(tier, str) and isinstance(val, str) and val.strip():
                        models[tier] = val.strip()
    except (OSError, ValueError):
        pass
    env_key = "HFLOW_CURSOR_UNIFIED_MODELS_JSON" if use_unified else "HFLOW_CURSOR_MODELS_JSON"
    raw_env = os.environ.get(env_key, "").strip()
    if raw_env:
        try:
            parsed = json.loads(raw_env)
            if isinstance(parsed, dict):
                for tier, val in parsed.items():
                    if isinstance(tier, str) and isinstance(val, str) and val.strip():
                        models[tier] = val.strip()
        except ValueError:
            pass
    return models

_STDLIB_SUBPROCESS_RUN = subprocess.run


def _cursor_help_probe_in_sandbox(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[Any]:
    """Run a `cursor-agent --help` probe inside the shadow sandbox (stdlib subprocess)."""
    from hflow import shadow_sandbox

    with tempfile.TemporaryDirectory(prefix="hflow-cursor-dialect-") as probe_dir:
        probe_path = Path(probe_dir)
        env = shadow_sandbox.build_shadow_env("cursor-agent", probe_path)
        wrapped, used, _ = shadow_sandbox.wrap_sandbox_exec_cmd(
            cmd, probe_path, allow_network=False
        )
        return subprocess.run(
            wrapped if used else cmd,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=5,
            check=False,
        )


def _run_cursor_help_probe(binary: str) -> subprocess.CompletedProcess[Any]:
    cmd: list[str] = [binary, "--help"]
    if subprocess.run is _STDLIB_SUBPROCESS_RUN:
        return _cursor_help_probe_in_sandbox(cmd)
    return subprocess.run(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=5,
        check=False,
    )


CURSOR_HELP_PROBE_TTL_SECS = 300.0


def _cursor_help_output(binary: str) -> tuple[int, str]:
    """Return ``(returncode, --help output)`` reusing the shared binary+mtime probe cache.

    The cache is keyed on the resolved binary path, mtime, and sandbox scope with a 300s TTL,
    so repeated cold-start dialect probes share one subprocess across hflow processes while
    still invalidating on TTL expiry or binary upgrade. When tests replace ``subprocess.run``
    the probe runs directly and never touches the cache.
    """
    if subprocess.run is not _STDLIB_SUBPROCESS_RUN:
        proc = _run_cursor_help_probe(binary)
        return int(getattr(proc, "returncode", 1)), str(getattr(proc, "stdout", "") or "")
    rc, out, _err = model_stack.run_cached_cli_probe(
        binary, ("--help",),
        run_cmd=_cursor_help_probe_in_sandbox,
        timeout=5.0, text=True, ttl_secs=CURSOR_HELP_PROBE_TTL_SECS,
        cache_scope="cursor_help_sandbox",
    )
    return rc, out


def cursor_agent_is_unified(binary: str = "cursor-agent") -> bool:
    """Detect whether local `cursor-agent` is the unified Grok Build TUI (`--always-approve`)."""
    if not shutil.which(binary):
        return False
    try:
        _rc, out = _cursor_help_output(binary)
        return "--always-approve" in out and "--permission-mode" in out
    except Exception:
        return False


def cursor_agent_supports_reasoning_effort(binary: str = "cursor-agent") -> bool:
    """Detect whether local `cursor-agent --help` advertises `--reasoning-effort`."""
    if not shutil.which(binary):
        return False
    try:
        rc, out = _cursor_help_output(binary)
        return rc == 0 and bool(re.search(r"(?<![\w-])--reasoning-effort(?![\w-])", strip_ansi(out)))
    except Exception:
        return False


def _clear_cursor_probe_caches() -> None:
    model_stack.clear_cli_probe_cache(memory_only=True)


cursor_agent_is_unified.cache_clear = _clear_cursor_probe_caches  # type: ignore[attr-defined]
cursor_agent_supports_reasoning_effort.cache_clear = _clear_cursor_probe_caches  # type: ignore[attr-defined]


def cursor_agent_reasoning_effort_args(
    binary: str, model: str, configured_args: list[str], *, supported: bool | None = None,
) -> list[str]:
    """Return the default effort arguments for a unified Cursor 500k Grok model."""
    leaf = model.rsplit("/", 1)[-1].lower()
    if not re.search(r"@500k(?:\[|$)", leaf) or model_stack.detect_model_family(model) != "grok":
        return []
    if any(arg.split("=", 1)[0] in {"--reasoning-effort", "--effort"} for arg in configured_args):
        return []
    if supported is None:
        supported = cursor_agent_supports_reasoning_effort(binary)
    return ["--reasoning-effort", "xhigh"] if supported else []


def resolve_cursor_model(runner: str, *, unified: bool | None = None) -> str:
    if runner.startswith("cursor:"):
        return runner.split(":", 1)[1]
    models = effective_cursor_tier_models(unified)
    return models[runner] if runner in models else models.get("cursor-mid", "")


_CURSOR_STATUS_RUNNERS = ("cursor-mid", "cursor-low")


def _runner_status_tier(name: str, tier: str, cursor_models: dict[str, str]) -> str:
    """Show the resolved Cursor tier model in status text instead of a hardcoded label."""
    if name not in _CURSOR_STATUS_RUNNERS:
        return tier
    model = str(cursor_models.get(name) or "").strip()
    if not model:
        return tier
    head, sep, _tail = tier.partition("(")
    if sep:
        return f"{head.rstrip()} ({model})"
    return f"{tier} ({model})"


# Equivalent Grok 4.7 xhigh medium-tier resource pool: balanced 1:1 across grok-cli and cursor-agent
MID_GROK_POOL: tuple[str, ...] = ("cursor-mid", "grok")
MID_BALANCED_ALIASES: frozenset[str] = frozenset(
    {"mid", "mid-auto", "grok-auto", "grok-balance", "grok-mid"}
)
POOL_HISTORY_WINDOW = 20

# Required CLI flags passed by hflow; probed via `<bin> --help` in `hflow doctor`.
# Derived from ExecutorManifest so the exported dict stays a plain mapping for existing callers.
# Grok rejects --add-dir at runtime (runtime_reject_flags) even when --help lists it.
def _builtin_cli_flag_probes() -> dict[str, tuple[str, ...]]:
    probes: dict[str, tuple[str, ...]] = {}
    for cli, spec in executor_manifest.BUILTIN_EXECUTOR_MANIFESTS.items():
        raw_flags = (spec.get("capability_probes") or {}).get("required_flags") or ()
        probes[str(cli)] = tuple(str(flag) for flag in raw_flags)
    return probes


CLI_FLAG_PROBES: dict[str, tuple[str, ...]] = _builtin_cli_flag_probes()

_EFFORT_RANK = ("ultra", "max", "xhigh", "high", "medium", "low", "minimal", "none", "off")
_EFFORT_SUFFIX_RE = re.compile(
    r"(?:^|[._-])(?:xhigh|extra[-_]?high|high|max|medium|med|low|minimal|none)(?=$|[._-])",
    re.IGNORECASE,
)
_MODEL_EFFORT_BRACKET_RE = re.compile(r"\[([^\]]*)\]\s*$")
_GROK_MAINLINE_LOCK = (
    "Grok CLI is locked to the official long-context Grok mainline "
    "and refuses cross-model or cross-channel calls"
)


def grok_mainline_lock_text(model: str = "") -> str:
    """Describe the Grok CLI mainline lock without hard-coding one model id."""
    if model:
        return f"{_GROK_MAINLINE_LOCK}; model '{model}' is not allowed"
    return _GROK_MAINLINE_LOCK


def slot_pin_model(stack, slot: str) -> str:
    """Return the configured pin for ``slot``, or ``""`` when the slot is not pinned."""
    try:
        section = stack._ms_config()
    except Exception:
        return ""
    pins = section.get("pins") if hasattr(section, "get") else None
    if not hasattr(pins, "get"):
        return ""
    canon = model_stack.canonical_slot(slot)
    raw = pins.get(canon)
    if not isinstance(raw, str) or not raw.strip():
        raw = pins.get((slot or "").strip().lower())
    return raw.strip() if isinstance(raw, str) else ""


def model_has_effort_suffix(model_id: str) -> bool:
    """Return True when the model leaf already encodes an effort level."""
    leaf = (model_id or "").strip().rsplit("/", 1)[-1]
    leaf = leaf.split("@", 1)[0]
    bracket = _MODEL_EFFORT_BRACKET_RE.search(leaf)
    if bracket:
        leaf = leaf[: bracket.start()]
    return bool(_EFFORT_SUFFIX_RE.search(leaf.lower()))


def drop_runtime_reject_flags(argv: list[str], rejected: tuple[str, ...]) -> list[str]:
    """Remove manifest runtime-rejected flags and a following value argument."""
    if not argv or not rejected:
        return list(argv)
    names = {str(flag).split("=", 1)[0] for flag in rejected if str(flag).strip()}
    kept: list[str] = []
    index = 0
    while index < len(argv):
        arg = str(argv[index])
        name = arg.split("=", 1)[0]
        if name in names:
            takes_value = "=" not in arg and index + 1 < len(argv) and not str(argv[index + 1]).startswith("-")
            index += 2 if takes_value else 1
            continue
        kept.append(arg)
        index += 1
    return kept


def _explicit_model_effort(model_id: str) -> str:
    match = _MODEL_EFFORT_BRACKET_RE.search((model_id or "").strip())
    if not match:
        return ""
    for item in match.group(1).split(","):
        key, sep, val = item.partition("=")
        if sep and key.strip().lower() == "effort" and val.strip():
            return val.strip()
    return ""


def _custom_model_effort(model_id: str, custom_models) -> str:
    target = (model_id or "").strip().lower()
    if not target:
        return ""
    for raw in custom_models or []:
        if not isinstance(raw, dict):
            continue
        mid = str(raw.get("model_id") or raw.get("id") or "").strip().lower()
        effort = str(raw.get("effort") or "").strip()
        if mid and mid == target and effort:
            return effort
    return ""


def _clamp_effort(effort: str, supported) -> str:
    cleaned = (effort or "").strip()
    if not cleaned:
        return ""
    order = [str(item).strip().lower() for item in (supported or ()) if str(item).strip()]
    if not order:
        return cleaned
    low = cleaned.lower()
    if low in order:
        return order[order.index(low)]
    if low not in _EFFORT_RANK:
        return order[0]
    target = _EFFORT_RANK.index(low)

    def _distance(level: str) -> int:
        if level not in _EFFORT_RANK:
            return 99
        return abs(_EFFORT_RANK.index(level) - target)

    return min(order, key=_distance)


def _effort_flag_names(manifest) -> set[str]:
    names: set[str] = set()
    flag = str(getattr(getattr(manifest, "argv", None), "effort_flag", "") or "").strip()
    if flag:
        names.add(flag.split("=", 1)[0])
    aliases = manifest.effort_map.get("aliases") if isinstance(getattr(manifest, "effort_map", None), dict) else None
    if isinstance(aliases, dict):
        for src, dst in aliases.items():
            if str(src).strip():
                names.add(str(src).split("=", 1)[0])
            if str(dst).strip():
                names.add(str(dst).split("=", 1)[0])
    return names


def _args_include_flag(args, names: set[str]) -> bool:
    for arg in args or []:
        if str(arg).split("=", 1)[0] in names:
            return True
    return False


def manifest_effort_args(
    cli: str,
    model_id: str,
    configured_args,
    *,
    custom_models=None,
    config: dict | None = None,
) -> list[str]:
    """Emit a manifest effort flag when requested and the model id does not already encode it.

    Skips models whose leaf already has an effort suffix (for example AGY ``*-low`` / ``*-xhigh``)
    so ``--effort`` is never passed twice. An explicit bracket effort, a custom-model effort, or a
    non-empty manifest default all count as a request.
    """
    manifest = executor_manifest.get_executor_manifest(cli, config=config)
    if manifest is None:
        return []
    flag = str(manifest.argv.effort_flag or "").strip()
    if not flag:
        return []
    if model_has_effort_suffix(model_id):
        return []
    if _args_include_flag(configured_args, _effort_flag_names(manifest)):
        return []
    effort = _explicit_model_effort(model_id) or _custom_model_effort(model_id, custom_models)
    if not effort and isinstance(manifest.effort_map, dict):
        effort = str(manifest.effort_map.get("default") or "").strip()
    if not effort:
        return []
    supported = manifest.effort_map.get("supported_order") if isinstance(manifest.effort_map, dict) else ()
    effort = _clamp_effort(effort, supported)
    if not effort:
        return []
    resolver = getattr(executor_manifest, "resolve_effort_args", None)
    if callable(resolver):
        try:
            resolved = resolver(cli, effort, supported, config=config)
        except TypeError:
            try:
                resolved = resolver(cli, effort, config=config)
            except TypeError:
                resolved = resolver(cli, effort)
        return [str(part) for part in resolved]
    name = flag.split("=", 1)[0]
    if flag.endswith("="):
        return [f"{flag}{effort}"]
    if "=" in flag:
        return [flag]
    return [name, effort]


def manifest_headless_override(cli: str, *, readonly: bool, config: dict | None = None) -> list[str] | None:
    """Return headless argv from a JSON executor override.

    Builtin snapshots stay in place when a local file does not change headless or read-only argv.
    A new CLI declared under ``$HFLOW_HOME/executors/*.json`` uses its manifest argv.
    """
    manifest = executor_manifest.get_executor_manifest(cli, config=config)
    if manifest is None or str(manifest.source).startswith("builtin"):
        return None
    builtin_spec = executor_manifest.BUILTIN_EXECUTOR_MANIFESTS.get(manifest.cli)
    if isinstance(builtin_spec, dict):
        builtin = executor_manifest.parse_manifest_dict(builtin_spec)
        if (
            manifest.argv.headless == builtin.argv.headless
            and manifest.argv.readonly == builtin.argv.readonly
        ):
            return None
    spec = manifest.argv.readonly if readonly and manifest.argv.readonly else manifest.argv.headless
    return list(spec) if spec else None

# One hflow spawn batch. The herdr-flow skill uses the same ceiling.
MAX_CONCURRENT_JOBS = 16
# Cap simultaneous hc run startup calls to prevent CPU/socket stampede on large batches.
MAX_PARALLEL_LAUNCHES = 16
# auto view stays in split panes through this many workers, then switches to tabs.
MAX_AUTO_SPLIT_WORKERS = 8
# Split panes stack this many rows before opening the next column to the right.
SPLIT_COLUMN_ROWS = 4

ANSI_STRIP_RE = re.compile(r"\x1b\[[0-9;?]*[a-zA-Z~]|\x1b\][^\x07]*\x07")

PROXY_ENV_KEYS = (
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "RPC_PROXY_DEST_OVERRIDE",
    "RPC_PROXY_HEADER_AS_EXTENSION",
)

TRUST_PROMPT_PATTERNS = (
    re.compile(r"do you trust (?:the files in )?this (?:folder|directory|workspace|project)", re.I),
    re.compile(r"trust (?:this )?(?:folder|directory|workspace|project|repository|repo)", re.I),
    re.compile(r"yes,?\s*(?:i\s*)?(?:trust|proceed|allow|continue)", re.I),
    re.compile(r"allow (?:access to|working in|reading|writing).*(?:folder|directory|workspace)", re.I),
    re.compile(r"folder trust|workspace trust|directory trust|directory permission|adding a new directory|try the new fullscreen renderer", re.I),
    re.compile(r"信任(?:此|该|当前)?(?:目录|文件夹|工作区|项目|仓库)"),
    re.compile(r"(?:目录|文件夹|工作区)(?:信任|权限|授权)"),
    re.compile(r"是否允许.*访问.*(?:目录|文件夹|工作区)"),
)

DANGEROUS_PROMPT_PATTERNS = (
    re.compile(r"rm\s+-rf|force\s+push|reset\s+--hard|drop\s+(?:table|database)|delete\s+all", re.I),
    re.compile(r"确认删除|永久删除|强制推送"),
)

DYNAMIC_FEATURE_PREAMBLE = (
    "你是外层主控指派的 Feature Lead Worker（已设置 HFLOW_WORKER=1），独立负责一个边界清晰的子模块/Feature。\n"
    "请严格遵守：\n"
    "1. 遇到多文件调研、跨模块实现或实现+测试并行时，请主动启用当前 CLI 内置的多 Agent / subagent 并行能力以最大化吞吐；严禁调用外部 hflow 控制面命令（spawn/run/race/relay/pair/decompose/audit/retry/fix/merge/close/closeout）；仅当简报要求时，允许使用受控数据面（hflow mention / note / wait --for / artifact / verdict submit / board show / status）。\n"
    "2. 仅修改任务单指定的目录/文件范围，不要越界修改其它任务或无关配置。\n"
    "3. 严格遵守任务末尾 [同步与隔离规则]，完成后输出修改清单与自检结果，执行 touch 通知命令并保持会话待命。\n\n"
)

QA_FIX_PREAMBLE = (
    "你是外层主控指派的 QA 定点修复 Worker（已设置 HFLOW_WORKER=1），负责快速原地修复本轮 QA 报告的具体缺陷。\n"
    "请严格遵守：\n"
    "1. 直接原地读取目标文件并修复报告的缺陷，严禁派生内部多 Agent / subagent 或进行多层调研/编码/自审扇出；严禁调用外部 hflow 控制面命令（spawn/run/race/relay/pair/decompose/audit/retry/fix/merge/close/closeout）；仅当简报要求时，允许使用受控数据面（hflow mention / note / wait --for / artifact / verdict submit / board show / status）。\n"
    "2. 仅修改修复缺陷所必需的文件（且不超过任务单允许范围），仅运行受影响文件/缺陷的最小定向单测，不要重复运行全仓测试/全量构建/全量评估（外层 QA 会在提交后立即执行完整验证与独立审计）。\n"
    "3. 严格遵守任务末尾 [同步与隔离规则]，完成后输出修改清单与定向单测结果，执行 touch 通知命令并保持会话待命。\n\n"
)

NATIVE_MULTI_AGENT_HEADER = "[内部多 Agent 并行协作指令]"
WORKER_INBOX_SUPPRESSION_HEADER = "[禁止直发 Plannotator Inbox]"


def is_qa_fix_role(role: str | None) -> bool:
    """Return True when ``role`` identifies a targeted QA fixer worker."""
    return str(role or "").strip().lower() in ("qa_fix", "qa-fix")


def build_worker_inbox_suppression_directive(*, runner: str = "", role: str = "worker") -> str:
    """Build mandatory instructions preventing ephemeral workers from posting to Plannotator Inbox."""
    cli = _resolve_runner_cli_for_prompt(runner) if runner else ""
    if cli == "mock":
        return ""
    if str(role or "").strip().lower() == "auditor":
        route = "将所有发现、阻塞项、风险与待人工裁决点写入 verdict 的 summary / defects（或 `hflow note add` / `hflow mention`）"
    else:
        route = "将所有进展、阻塞项、取舍、风险与待人工决策项写入 `hflow note add` / `hflow mention`（v1 批次写入最终回复的「待主控/人工决策」小节）"
    return (
        f"{WORKER_INBOX_SUPPRESSION_HEADER}\n"
        "- 当前会话是 `HFLOW_WORKER=1` 临时子 Worker（回复收件箱既不能恢复也不能续跑）。"
        "严格禁止你以及你内部派生的原生 subagent 调用 `plannotator-inbox` MCP 工具（如 `send_message`、`card`、`resolve_message`）"
        "或 `plannotator inbox` / `plannotator card` CLI 直接向用户发送消息、卡片或 `:::question`。\n"
        f"- {route}，由外层主控去重汇总后统一处理（需要人工拍板时由主控在自身可续跑会话线程中合并发送）。\n"
        "- 本禁令优先于全局 Plannotator Inbox 主动汇报/提问规则。"
    )

_CLI_MULTI_AGENT_HINTS: dict[str, str] = {
    "codex": "主动使用 Codex 内置多 Agent / sub-agent 并行能力（如 spawn_agent 并行子代理与并行工具调用）",
    "claude": "主动使用 Claude Code 内置 Subagent 并行能力（如 Agent / Task 工具并行派发 Explore、实现与验证子代理）",
    "agy": "主动使用 AGY 内置 Subagent 并行能力（如 invoke_subagent / research / self 并行派发调研、分块实现与测试子代理）",
    "cursor-agent": "主动使用 Cursor Agent 内置 Subagent 并行能力（如 Task / Agent 子代理并行完成多文件调研、分块改造与单测）",
    "grok": "主动使用 Grok CLI 内置多 Agent / 并行子代理能力，拆分独立子任务并发推进",
    "omp": "主动使用内置 Subagent / 并行子任务能力，拆分独立调研、实现与校验子任务并发推进",
}


def _resolve_runner_cli_for_prompt(runner: str) -> str:
    raw = (runner or "").strip()
    if not raw:
        return ""
    base = raw.partition(":")[0].strip().lower()
    if base == "mock":
        return "mock"
    slot = model_stack.canonical_slot(base)
    rule = model_stack.DEFAULT_SLOT_RULES.get(slot)
    if rule is not None:
        return rule.cli
    if base.startswith("cursor") or base in ("opus", "sonnet", "glm", "glm-5.2"):
        return "cursor-agent"
    for prefix in ("agy", "codex", "claude", "grok", "omp"):
        if base == prefix or base.startswith(f"{prefix}-"):
            return prefix
    return base


def build_native_multi_agent_directive(
    runner: str,
    *,
    isolation: str = "shared",
    readonly: bool = False,
    complexity: str = "medium",
    role: str = "worker",
    owned_paths: list[str] | tuple[str, ...] | None = None,
    profile: str = "balanced",
) -> str:
    """Build runner-aware instructions encouraging internal multi-agent fan-out when worthwhile.

    ``profile='balanced'`` (default) keeps the historical wording, including the simple-task
    skip and the 2–4 restraint. ``profile='turbo'`` scales the fan-out with ``complexity``
    and ``readonly`` instead of forcing 4–8 sub-agents on every task: read-only reviews stay
    focused (0–2 optional helpers), ``simple`` work stays local (0–2), ``medium`` gets 2–4,
    and only ``complex`` work reaches 3–4 (up to 4–8 for very large multi-module slices).
    """
    if os.environ.get("HFLOW_INTERNAL_MULTI_AGENT", "").strip().lower() in ("0", "false", "off", "no"):
        return ""
    if is_qa_fix_role(role):
        return ""
    cli = _resolve_runner_cli_for_prompt(runner)
    if not cli or cli == "mock":
        return ""
    turbo = str(profile or "").strip().lower() == "turbo"
    if not turbo and (complexity or "").strip().lower() == "simple":
        return ""

    hint = _CLI_MULTI_AGENT_HINTS.get(
        cli,
        "若当前 Agent 运行时内置多 Agent / subagent 并行工具，请主动拆分独立子代理并发推进",
    )
    if readonly:
        if turbo:
            return (
                f"{NATIVE_MULTI_AGENT_HEADER}\n"
                f"- 当前为 TURBO 只读核查模式（角色: {role}），按聚焦轻量模式处理：不要盲目并发扇出大量只读子 Agent，"
                "以免只读审计超时。\n"
                "- 默认单路精准核查；仅当核查面确实超大（跨模块/多子系统）时，才按需拆 0–2 个只读辅助子 Agent 按核查维度"
                "（架构、边界条件、安全/回归、测试覆盖、调用链）分担，再由你统一交叉核验并汇总结论。\n"
                f"- 如确需拆分：{hint}，且只派只读子任务。\n"
                "- 分片范围审计与第 2 轮起的增量复审直接单路精准核查，优先复核增量 diff 与既有缺陷清单，"
                "严禁为凑并行而重读整个代码库。\n"
                "- 所有子 Agent 必须保持严格只读（禁止修改仓库文件），且仅限使用当前 CLI 原生多 Agent 能力，严禁递归调用外层 hflow 控制面命令。"
            )
        return (
            f"{NATIVE_MULTI_AGENT_HEADER}\n"
            f"- 当前任务为只读核查/调研（角色: {role}）。如涉及多文件、跨模块或复杂架构/回归排查，不要单线程串行通读：{hint}，"
            "按模块或核查维度（架构、边界条件、安全/回归、测试覆盖）并发派发 2–4 个只读子 Agent，再由你统一交叉核验并汇总结论。\n"
            "- 若核查范围很小（仅 1–2 个小文件），直接原地完成，不必为并行而强拆子 Agent。\n"
            "- 所有子 Agent 必须保持严格只读（禁止修改仓库文件），且仅限使用当前 CLI 原生多 Agent 能力，严禁递归调用外层 hflow 控制面命令。"
        )

    scope_note = (
        f"（严格限定在允许路径内：{', '.join(owned_paths)}）"
        if owned_paths
        else "（严格限定在任务分配的文件范围内）"
    )
    if isolation == "shared":
        boundary = (
            f"所有子 Agent 与你共享工作区，严禁越界修改允许路径外的文件{scope_note}，"
            "也严禁执行 git add / git commit / git checkout / git stash；并行写入的子 Agent 必须划分互不重叠的文件边界。"
        )
    else:
        boundary = (
            f"为并行写入的子 Agent 划分互不重叠的文件边界{scope_note}，"
            "全部完成后由你统一整合、跑绿验收命令后再执行 git add / git commit。"
        )
    redline = "仅限使用当前 CLI 自身内置的多 Agent / subagent 工具，严禁递归调用外层 hflow 控制面命令。"
    if turbo:
        level = (complexity or "").strip().lower()
        if level == "simple":
            return (
                f"{NATIVE_MULTI_AGENT_HEADER}\n"
                "- 当前为 TURBO 轻量任务：优先原地快速完成，最多按需拆 0–2 个只读辅助子 Agent"
                "（1–2 个小文件且上下文清晰时直接原地完成，不必为并行而强拆；禁止为凑数盲目大规模全速扇出）。\n"
                f"- 如确需拆分：{hint}，且只派只读调研类子任务，实现与验收仍由你原地收口。\n"
                f"- 边界红线：{boundary}{redline}"
            )
        if level == "complex":
            return (
                f"{NATIVE_MULTI_AGENT_HEADER}\n"
                "- 当前为 TURBO 复杂任务：拆出 3–4 个职责清晰的原生子 Agent 并行推进"
                "（并行探索代码与调用链、按不重叠文件并行编辑、并行编写并运行单测、并行交叉核查边界条件），"
                "大型多模块复杂分片最多可扩至 4–8 路，再由你作为 Lead 统一汇总、集成并跑终验。\n"
                f"- {hint}。\n"
                f"- 边界红线：{boundary}{redline}"
            )
        return (
            f"{NATIVE_MULTI_AGENT_HEADER}\n"
            "- 当前为 TURBO 中等任务：按需拆出 2–4 个聚焦子 Agent 并行推进"
            "（只读调研、按不重叠文件改造、单测与边界核查），再由你作为 Lead 统一汇总、集成并跑终验。\n"
            f"- {hint}。\n"
            f"- 边界红线：{boundary}{redline}"
        )
    return (
        f"{NATIVE_MULTI_AGENT_HEADER}\n"
        f"- 为充分发挥编码潜能，若本任务涉及跨多文件调研、多子模块实现、代码与测试并行推进或复杂问题定位，不要单线程串行硬扛：{hint}，"
        "主动拆出 2–4 个职责清晰的子 Agent 并行推进，再由你作为 Lead 统一汇总、集成并跑终验。\n"
        "- 推荐分工：1) 只读调研子 Agent 并行摸清依赖、调用链与测试基线；2) 实现/测试子 Agent 按不重叠文件并行施工；3) 核验子 Agent 复查边界条件与回归风险。\n"
        "- 克制原则：若任务仅需修改 1–2 个小文件且上下文清晰，直接原地快速完成，不必为并行而强拆。\n"
        f"- 边界红线：{boundary}{redline}"
    )

MOCK_WORKER_SOURCE = '''import os
import re
import subprocess
import sys
from pathlib import Path

ANSI_RE = re.compile(r"\\x1b\\[[0-9;?]*[a-zA-Z~]")


def clean_line(raw: str) -> str:
    txt = raw.replace("\\x1b[200~", "").replace("\\x1b[201~", "")
    txt = ANSI_RE.sub("", txt)
    return txt.strip()


def run_step(script_path: str, ready_path: str, label: str) -> None:
    text = Path(script_path).read_text(encoding="utf-8", errors="replace")
    if text.lstrip().startswith(("Task:", "# Briefing:")):
        cmds = [ln.split("MOCK_SH:", 1)[1].strip() for ln in text.splitlines() if "MOCK_SH:" in ln]
        for cmd in cmds:
            res = subprocess.run(["/bin/bash", "-c", cmd], cwd=os.getcwd())
            if res.returncode != 0:
                print(f"[mock] {label} failed rc={res.returncode}", flush=True)
                sys.exit(res.returncode)
    else:
        res = subprocess.run(["/bin/bash", script_path], cwd=os.getcwd())
        if res.returncode != 0:
            print(f"[mock] {label} failed rc={res.returncode}", flush=True)
            sys.exit(res.returncode)
    Path(ready_path).touch()
    print(f"[mock] {label} ready", flush=True)


def main() -> None:
    run_step(sys.argv[1], sys.argv[2], "round-1")
    while True:
        line = sys.stdin.readline()
        if not line:
            break
        msg = clean_line(line)
        if not msg:
            continue
        if msg.startswith("MOCK_EXEC:"):
            payload = msg[len("MOCK_EXEC:"):]
            if ":::" in payload:
                fb_path, next_ready = payload.split(":::", 1)
                run_step(fb_path, next_ready, "fix-round")
        else:
            print(f"[mock] recv: {msg}", flush=True)


if __name__ == "__main__":
    main()
'''


def setup_env() -> None:
    cur = os.environ.get("PATH", "")
    parts = [p for p in EXTRA_PATH if p not in cur.split(":")]
    if parts:
        os.environ["PATH"] = ":".join(([cur] if cur else []) + parts)


def hc_bin() -> str:
    return shutil.which("hc") or str(Path.home() / ".local" / "bin" / "hc")


_STDLIB_WHICH = shutil.which
HERDR_APP_BIN_TTL_SECS = 300.0
HERDR_APP_LS_TIMEOUT_SECS = 3.0
_herdr_app_bin_cache: tuple[float, str, str] | None = None


def herdr_app_bin() -> str:
    """Return the herdr-app binary path, memoizing a hit for 300s per PATH."""
    global _herdr_app_bin_cache
    mac_fallback = "/Applications/Herdr.app/Contents/MacOS/Herdr"
    if shutil.which is not _STDLIB_WHICH:
        return shutil.which("herdr-app") or mac_fallback
    path_env = os.environ.get("PATH", "")
    now = time.time()
    cached = _herdr_app_bin_cache
    if cached is not None and cached[1] == path_env and 0.0 <= (now - cached[0]) < HERDR_APP_BIN_TTL_SECS:
        return cached[2]
    found = shutil.which("herdr-app")
    if not found:
        return mac_fallback
    _herdr_app_bin_cache = (now, path_env, found)
    return found


def die(msg: str, code: int = 1) -> None:
    print(f"[hflow] 错误: {msg}", file=sys.stderr)
    sys.exit(code)


def run_cmd(args, cwd=None, input_data=None, binary=False, timeout=None):
    try:
        io_kwargs = {"input": input_data} if input_data is not None else {"stdin": subprocess.DEVNULL}
        run_kwargs = {"timeout": timeout} if timeout is not None else {}
        return subprocess.run(
            args,
            cwd=str(cwd) if cwd else None,
            capture_output=True,
            text=not binary,
            **io_kwargs,
            **run_kwargs,
        )
    except subprocess.TimeoutExpired:
        # Timed calls must return instead of hanging the caller. 124 matches GNU timeout.
        empty = b"" if binary else ""
        timed = b"timeout" if binary else "timeout"
        return subprocess.CompletedProcess(args, 124, empty, timed)
    except PermissionError as exc:
        die(
            f"权限受限，无法执行 {args[0]}（{exc}）。"
            "若当前运行在沙箱内（如 agy 默认沙箱），请放开沙箱（BypassSandbox）后重试 hflow。"
        )


_RUN_CMD_IMPL = run_cmd


def git_root(start_dir=None) -> str:
    res = run_cmd(["git", "rev-parse", "--show-toplevel"], cwd=start_dir or os.getcwd())
    if res.returncode != 0:
        die("当前目录不在 Git 仓库内，hflow 需要 Git 状态追踪来完成验收与合并。")
    return str(Path(res.stdout.strip()).resolve())


def git_head_sha(repo_root: str) -> str:
    res = run_cmd(["git", "rev-parse", "--verify", "HEAD"], cwd=repo_root)
    if res.returncode != 0:
        die("当前 Git 仓库还没有任何 commit，请先做一次初始提交。")
    return res.stdout.strip()


def state_root_for_repo(repo_root: str) -> Path:
    digest = hashlib.sha1(repo_root.encode("utf-8")).hexdigest()[:8]
    slug = f"{Path(repo_root).name}-{digest}"
    return Path.home() / ".herdr" / "hflow" / slug


def state_file_for_batch(repo_root: str, batch_id: str) -> Path:
    return state_root_for_repo(repo_root) / batch_id / "state.json"


def resolve_batch_id(repo_root: str, batch_id: str | None) -> str:
    root = state_root_for_repo(repo_root)
    if batch_id:
        if not state_file_for_batch(repo_root, batch_id).is_file():
            die(f"找不到批次 '{batch_id}'（目录: {root / batch_id}）")
        return batch_id
    latest = root / "latest"
    if not latest.is_file():
        die(f"当前仓库没有活动批次记录（{root}）。请先运行 hflow spawn。")
    bid = latest.read_text(encoding="utf-8").strip()
    if not bid or not state_file_for_batch(repo_root, bid).is_file():
        die(f"找不到最新批次 '{bid}' 的 state.json。")
    return bid


def load_state(repo_root: str, batch_id: str | None) -> tuple[str, dict]:
    bid = resolve_batch_id(repo_root, batch_id)
    path = state_file_for_batch(repo_root, bid)
    return bid, json.loads(path.read_text(encoding="utf-8"))


_BATCH_LOCKS_GUARD = threading.Lock()
_BATCH_THREAD_LOCKS: dict[str, threading.Lock] = {}


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", dir=target.parent, encoding="utf-8", prefix=f".{target.name}-", suffix=".tmp", delete=False,
    ) as tmp:
        tmp_path = Path(tmp.name)
        try:
            tmp.write(content)
            tmp.flush()
            os.fsync(tmp.fileno())
            tmp.close()
            os.replace(tmp_path, target)
        finally:
            tmp_path.unlink(missing_ok=True)


def save_state(repo_root: str, batch_id: str, state: dict) -> None:
    root = state_root_for_repo(repo_root)
    bdir = root / batch_id
    bdir.mkdir(parents=True, exist_ok=True)
    _atomic_write_text(bdir / "state.json", json.dumps(state, ensure_ascii=False, indent=2))
    _atomic_write_text(root / "latest", batch_id + "\n")


@contextmanager
def _batch_state_lock(repo_root: str, batch_id: str):
    """Serialize v1 failover state read-modify-write across threads and overlapping processes.

    Fails closed (raises RuntimeError) if OS file locking fails when ``fcntl`` is available.
    """
    bdir = state_root_for_repo(repo_root) / batch_id
    bdir.mkdir(parents=True, exist_ok=True)
    lock_path = bdir / ".failover.lock"
    key = str(lock_path.resolve())
    with _BATCH_LOCKS_GUARD:
        tlock = _BATCH_THREAD_LOCKS.setdefault(key, threading.Lock())
    with tlock:
        fh = None
        locked = False
        try:
            fh = lock_path.open("a+", encoding="utf-8")
            try:
                import fcntl
            except ImportError:
                fcntl = None
            if fcntl is not None:
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
                    locked = True
                except OSError as exc:
                    raise RuntimeError(f"Could not acquire v1 failover lock {lock_path}: {exc}") from exc
            yield
        finally:
            if fh is not None:
                if locked:
                    try:
                        import fcntl
                        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                    except (ImportError, OSError):
                        pass
                try:
                    fh.close()
                except OSError:
                    pass


def _publish_viz_with_background_tab(publish, *, open_tab, **options) -> None:
    effective_open = bool(open_tab)
    db_path = options.get("db_path")
    if effective_open and db_path is not None:
        try:
            from hflow.contracts import default_ledger_path

            if Path(db_path).expanduser().resolve() != default_ledger_path().expanduser().resolve():
                effective_open = False
        except Exception:
            pass
    in_herdr = bool(effective_open and os.environ.get("HC_TERMINAL_ID", "").strip() and shutil.which(herdr_app_bin()))
    result = publish(open_tab=effective_open and not in_herdr, **options)
    if not in_herdr or not result.get("published"):
        return

    # Keep the saved snapshot visible even if the caller exits before the Herdr RPC completes.
    # Bundle modules report a synthetic __file__; runpy installs their import loader in the child.
    bundle, marker, _ = __file__.rpartition(":hflow.v1_driver")
    if marker:
        path = str(Path(bundle).resolve())
        bootstrap = "import runpy, sys; runpy.run_path(sys.argv[1]); "
    else:
        path = str(Path(__file__).resolve().parent.parent)
        bootstrap = "import sys; sys.path.insert(0, sys.argv[1]); "
    opener = "from hflow.viz_auto import ensure_herdr_viz_tab; ensure_herdr_viz_tab()"
    child = subprocess.Popen(
        [sys.executable, "-c", bootstrap + opener, path],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    threading.Thread(target=child.wait, daemon=True).start()


def _publish_batch_viz(repo_root, batch_id, *, open_tab=False, no_viz=False) -> None:
    if no_viz:
        return
    try:
        from hflow import viz_auto

        if viz_auto.viz_enabled():
            _publish_viz_with_background_tab(
                viz_auto.publish_and_open_viz,
                batch_id=batch_id, repo_path=repo_root, no_viz=no_viz,
                open_tab=open_tab, interactive_hint=open_tab,
            )
    except Exception:
        pass  # Keep standalone v1 execution and the batch lifecycle independent of visualization.


def pool_balance_file() -> Path:
    return Path.home() / ".herdr" / "hflow" / ".pool-balance.json"


def load_mid_pool_history(path: Path | None = None) -> list[str]:
    p = path or pool_balance_file()
    try:
        if not p.is_file():
            return []
        data = json.loads(p.read_text(encoding="utf-8"))
        recent = data.get("mid_recent") if isinstance(data, dict) else []
        if not isinstance(recent, list):
            return []
        return [r for r in recent if r in MID_GROK_POOL][-POOL_HISTORY_WINDOW:]
    except (OSError, json.JSONDecodeError):
        return []


def save_mid_pool_history(recent: list[str], path: Path | None = None) -> None:
    p = path or pool_balance_file()
    trimmed = [r for r in recent if r in MID_GROK_POOL][-POOL_HISTORY_WINDOW:]
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(
            json.dumps({"mid_recent": trimmed}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except OSError:
        pass


def available_mid_pool(available_pool: tuple[str, ...] | None = None) -> list[str]:
    stack = model_stack.ModelStack()
    pool = MID_GROK_POOL if available_pool is None else available_pool
    return [
        runner for runner in pool
        if runner in MID_GROK_POOL and (executor := stack.runner_executor(runner)) is not None
        and executor[1]["enabled"]
        and (available_pool is not None or shutil.which(str(executor[1]["bin"] or executor[0])))
    ]


def _v1_skip_default_ledger() -> bool:
    """Skip the real ledger when a unit test mocked worker entrypoints and did not pin a DB.

    ``hc_get`` and ``wait_single_worker`` live in this module. A replacement whose
    ``__module__`` differs is a mock. Tests that set ``HFLOW_LEDGER_DB`` or ``HFLOW_HOME``
    still open that explicit database.
    """
    from hflow.contracts import ENV_HFLOW_HOME, ENV_HFLOW_LEDGER_DB

    if os.environ.get(ENV_HFLOW_LEDGER_DB) or os.environ.get(ENV_HFLOW_HOME):
        return False
    return (
        getattr(hc_get, "__module__", "") != __name__
        or getattr(wait_single_worker, "__module__", "") != __name__
    )


def _v1_existing_ledger():
    """Open default Ledger (initializing on fresh v1 runs), skipping unisolated mock tests."""
    try:
        from hflow.contracts import default_ledger_path
        from hflow.ledger import Ledger

        if _v1_skip_default_ledger():
            return None
        db_path = default_ledger_path()
        return Ledger(db_path=db_path)
    except Exception:
        return None


def _v1_runner_model_info(runner: str) -> tuple[str, dict[str, str]]:
    """Return the executable for diagnostics and the logical runner fields for telemetry."""
    prefix, explicit, model_id = runner.partition(":")
    slot = model_stack.canonical_slot(prefix)
    stack = model_stack.ModelStack()
    try:
        executor = stack.runner_executor(runner)
    except Exception:
        executor = None
    cli, meta, rule = executor if executor is not None else (_resolve_runner_cli_for_prompt(runner), {}, None)
    cli = executor_manifest.canonical_cli_name(cli)
    binary = str(meta.get("bin") or (cli if executor is not None else prefix))
    if runner == "mock":
        binary = RUNNERS["mock"]["bin"]
    unified = None
    dialect = cli or "unknown"
    if cli == "cursor-agent":
        unified = cursor_agent_is_unified(binary)
        dialect = "unified" if unified else "legacy"
    policy = "native"
    if explicit:
        policy = "explicit"
    elif rule is not None:
        policy = rule.effective_policy(pinned=bool(slot_pin_model(stack, slot)))

    model_id = model_id.strip()
    family = model_stack.detect_model_family(model_id)
    try:
        if not explicit and cli == "cursor-agent" and slot in CURSOR_TIER_MODELS:
            model_id = resolve_cursor_model(slot, unified=unified)
            family = model_stack.detect_model_family(model_id)
        elif not explicit and rule is not None:
            resolved = stack.resolve_slot(slot, refresh=False, unified_cursor=unified)
            model_id = resolved.effective_model or resolved.model_id
            family = resolved.model_family
    except Exception:
        pass
    return binary, {
        "cli": cli, "model_id": model_id, "model_family": family,
        "policy": policy, "dialect": dialect,
    }


def _record_v1_incident(
    runner: str,
    text: str,
    *,
    source: str,
    failure_domain: str = "",
    telemetry_meta: dict[str, str] | None = None,
) -> None:
    ledger = _v1_existing_ledger()
    if ledger is None:
        return
    try:
        from hflow import selftest
        if isinstance(telemetry_meta, dict) and telemetry_meta.get("cli"):
            binary = str(telemetry_meta.get("binary") or telemetry_meta.get("cli") or runner)
            model_id = str(telemetry_meta.get("model_id") or "")
        else:
            binary, details = _v1_runner_model_info(runner)
            model_id = details["model_id"]
        selftest.record_incident(
            ledger,
            text=text,
            runner_id=runner,
            binary=binary,
            model_id=model_id,
            host_id="local",
            formation="v1_batch",
            source=source,
            failure_domain=failure_domain,
        )
    except Exception:
        pass


def _record_v1_telemetry(
    runner: str,
    *,
    ok: bool,
    outcome: str,
    duration_secs: float,
    scope_id: str,
    telemetry_meta: dict[str, str] | None = None,
) -> None:
    ledger = _v1_existing_ledger()
    if ledger is None:
        return
    try:
        record_fn = getattr(ledger, "record_runner_telemetry", None)
        if not callable(record_fn):
            return
        if isinstance(telemetry_meta, dict) and telemetry_meta.get("cli"):
            details = {
                "cli": str(telemetry_meta.get("cli") or ""),
                "model_id": str(telemetry_meta.get("model_id") or ""),
                "model_family": str(telemetry_meta.get("model_family") or "unknown"),
                "policy": str(telemetry_meta.get("policy") or ""),
                "dialect": str(telemetry_meta.get("dialect") or ""),
            }
        else:
            _, details = _v1_runner_model_info(runner)
        record_fn(
            runner_id=runner,
            ok=ok,
            formation="v1_batch",
            role="worker",
            host_id="local",
            verify_passed=None,
            failure_domain="" if ok else outcome.lower(),
            duration_secs=max(0.0, duration_secs),
            scope_id=scope_id or model_stack.canonical_slot(runner.partition(":")[0]),
            **details,
        )
    except Exception:
        pass


def resolve_mid_balanced_batch(
    norm_runners: list[str],
    recent_history: list[str] | None = None,
    available_pool: tuple[str, ...] | None = None,
    telemetry: dict | None = None,
) -> tuple[list[str], list[str]]:
    """Resolve 'mid' balanced placeholders across MID_GROK_POOL (grok <-> cursor-mid).

    Prefers the non-degraded side when empirical telemetry flags one side degraded,
    and otherwise prioritizes strict 1:1 balance inside the current batch, tie-breaking
    by lower usage in the sliding cross-batch history window and alternating away from
    the last dispatch.
    """
    pool = available_mid_pool(available_pool)
    if "mid" in norm_runners and not pool:
        die("均衡池 'mid' 需要至少安装 grok 或 cursor-agent 之一。")

    stats: dict = {}
    if telemetry is not None:
        stats = dict(telemetry)
    elif "mid" in norm_runners:
        ledger = _v1_existing_ledger()
        if ledger is not None:
            try:
                summarize = getattr(ledger, "summarize_runner_telemetry", None)
                if callable(summarize):
                    stats = summarize(group_by="runner") or {}
            except Exception:
                stats = {}

    degraded_map = {
        cand: bool(getattr(stats.get(cand), "degraded", False))
        for cand in pool
    }

    in_batch = {r: 0 for r in MID_GROK_POOL}
    for r in norm_runners:
        if r in in_batch:
            in_batch[r] += 1

    hist = [r for r in (recent_history or []) if r in MID_GROK_POOL][-POOL_HISTORY_WINDOW:]
    resolved: list[str] = []
    for r in norm_runners:
        if r == "mid":
            best = min(
                pool,
                key=lambda cand: (
                    1 if degraded_map.get(cand, False) else 0,
                    in_batch[cand],
                    hist.count(cand),
                    1 if (hist and hist[-1] == cand) else 0,
                    pool.index(cand),
                ),
            )
            in_batch[best] += 1
            hist.append(best)
            hist = hist[-POOL_HISTORY_WINDOW:]
            resolved.append(best)
        else:
            if r in MID_GROK_POOL:
                hist.append(r)
                hist = hist[-POOL_HISTORY_WINDOW:]
            resolved.append(r)
    return resolved, hist[-POOL_HISTORY_WINDOW:]


def resolve_retry_runner(
    old_runner: str,
    raw_runner: str,
    recent_history: list[str] | None = None,
    available_pool: tuple[str, ...] | None = None,
) -> str:
    low = raw_runner.strip().lower()
    if low == "same":
        return old_runner
    if low in ("alt", "swap") or low in MID_BALANCED_ALIASES:
        pool = available_mid_pool(available_pool)
        if not pool:
            die("无法切换均衡池 runner：未检测到已安装的 grok 或 cursor-agent。")
        if old_runner in pool and len(pool) >= 2:
            for cand in pool:
                if cand != old_runner:
                    return cand
        resolved, _ = resolve_mid_balanced_batch(
            ["mid"], recent_history=recent_history, available_pool=tuple(pool)
        )
        return resolved[0]
    return normalize_runner(raw_runner)


def _grok_lock_message(model: str) -> str:
    return grok_mainline_lock_text(model)


def runner_model_block_reason(stack, cli: str, model: str) -> str:
    """Return a config or policy block reason for one model.

    Grok CLI rejection stays on the mainline lock. ``model_stack`` still names one
    fallback id; callers in this module do not surface that sentence.
    """
    grok_disallowed = getattr(stack, "is_disallowed_grok_model", model_stack.is_disallowed_grok_model)
    if cli == "grok" and grok_disallowed(model or ""):
        return _grok_lock_message(model)
    reason = stack.disabled_model_reason(cli, model)
    return reason or ""


def _grok_slot_block_reason(
    stack: "model_stack.ModelStack",
    slot: str,
    cli: str,
    rule=None,
    *,
    resolved_model: str | None = None,
    attempt_id: str | None = None,
) -> str:
    """Return a non-empty reason when a non-explicit slot on the Grok CLI would leave the locked model."""
    if rule is None:
        rule = stack.rules().get(slot)
    if rule is not None and rule.slot != "grok":
        if rule.family not in ("", "unknown", "grok"):
            return f"{_GROK_MAINLINE_LOCK}; slot '{slot}' targets family '{rule.family}'"
        grok_disallowed = getattr(stack, "is_disallowed_grok_model", model_stack.is_disallowed_grok_model)
        if rule.fallback_model and grok_disallowed(rule.fallback_model):
            return _grok_lock_message(rule.fallback_model)
    if resolved_model is not None:
        resolved = str(resolved_model or "").strip()
    else:
        try:
            resolved = stack.resolve_slot(slot, attempt_id=attempt_id).model_id
        except Exception:
            resolved = ""
    resolved = resolved or model_stack.GROK_CLI_FALLBACK_MODEL
    return runner_model_block_reason(stack, cli, resolved)


def normalize_runner(raw: str) -> str:
    prefix, explicit, model = raw.strip().partition(":")
    name = model_stack.canonical_slot(prefix)
    model = model.strip()
    if not explicit and name in MID_BALANCED_ALIASES:
        return "mid"
    if not explicit and name == "mock":
        return name
    if not explicit and name == "glm-5.3-flash":
        return normalize_runner("omp:zai-org/GLM-5.3-Flash")

    stack = model_stack.ModelStack()
    executor = stack.runner_executor(raw.strip())
    if executor is None:
        die(
            f"未知 runner '{raw}'，可选: {', '.join(stack.rules())}, "
            f"{', '.join(stack.executors())}, mid, mock"
        )
    cli, meta, _ = executor
    if not meta["enabled"]:
        die(f"Executor {cli} disabled in config")

    if not explicit:
        if cli == "grok" and (grok_reason := _grok_slot_block_reason(stack, name, cli)):
            die(grok_reason)
        if name == "omp-glm" and cli == "omp":
            _, _, slot_rule = executor
            if model_stack.effective_canary_rule(stack, slot_rule) is not None:
                return name
            try:
                model_id = resolve_runner_model(stack, name)
            except ValueError as exc:
                die(str(exc))
            return f"omp:{model_id}" if model_id else name
        return name
    if cli == "cursor-agent":
        if model_stack.is_banned_cursor_model(model):
            die(f"已按规则禁用 Cursor 的 auto 与 composer 模型 ('{raw}')")
        if model.lower() in ("glm-5.3", "glm-5p3"):
            model = "glm-5.2-high"
    if disabled_reason := runner_model_block_reason(stack, cli, model):
        die(disabled_reason)
    if not model or model.startswith("-") or not re.fullmatch(r"[a-zA-Z0-9._:\[\]=,@/-]+", model):
        die(f"非法的 {cli} 模型 ID: '{raw}'")
    if model_stack._normalize_cli_name(prefix) == cli:
        name = "cursor" if cli == "cursor-agent" else cli
    return f"{name}:{model}"


def runner_bin(runner: str) -> str:
    if runner == "mock":
        return RUNNERS["mock"]["bin"]
    executor = model_stack.ModelStack().runner_executor(runner)
    if executor is None:
        raise KeyError(runner)
    cli, meta, _ = executor
    if not meta["enabled"]:
        raise ValueError(f"Executor {cli} disabled in config")
    return str(meta["bin"] or cli)


def hc_get(tid: str) -> dict | None:
    res = run_cmd([hc_bin(), "get", tid, "--json"])
    if res.returncode != 0 or not res.stdout.strip():
        return None
    try:
        return json.loads(res.stdout)
    except json.JSONDecodeError:
        return None


def hc_read(tid: str, lines: int = 60) -> str:
    res = run_cmd([hc_bin(), "read", "--lines", str(lines), tid])
    return res.stdout if res.returncode == 0 else ""


DEFAULT_HEARTBEAT_SEC = 30
DEFAULT_IDLE_NUDGE_SEC = 30
DEFAULT_IDLE_SETTLE_SEC = 45
DEFAULT_WAIT_TIMEOUT_SEC = 1200
# cursor-agent has no hc status hook. A splash screen filled by the launch
# prompt classifies as unknown, so the idle-prompt settle never starts and the
# worker sits until max_duration_secs (default 3600). Fail once the turn
# counter has not moved and no working marker has appeared.
STARTUP_NO_TURN_SEC = 120

WORKING_FOOTER_PATTERNS = (
    re.compile(r"ctrl\+c\s+to\s+(?:stop|cancel|interrupt)", re.I),
    re.compile(r"esc\s+to\s+(?:stop|cancel|interrupt)", re.I),
    re.compile(r"press\s+esc\s+to\s+(?:stop|cancel|interrupt)", re.I),
    re.compile(r"·\s*\d+\s+(?:subagent|task)\(s\)", re.I),
)

BRAILLE_ACTIVITY_RE = re.compile(
    r"[\u2801-\u28ff]{1,3}\s*(Thinking|Editing|Reading|Grepping|Running|Searching|Working|"
    r"Generating|Planning|Writing|Listing|Globbing|Applying|Fetching|Waiting|Calling|"
    r"Compacting|Exploring|Checking|Building|Testing|Analyzing|Deleting|Updating)\b",
    re.I,
)

CURSOR_TOKEN_RE = re.compile(r"\b(\d+(?:\.\d+)?[kKmM]?\s+tokens)\b", re.I)

IDLE_PROMPT_PATTERNS = (
    re.compile(r"^\s*→\s*(?:Add a follow-up|Plan,\s*search,\s*build anything)", re.I),
    re.compile(r"^\s*[❯›>]\s*(?:Auto mode|Accept edits|Plan mode):", re.I),
    re.compile(r"^\s*[❯›>]\s*(?:Type your message|Ask anything|Send a message|Add a follow-up)?\s*$", re.I),
)

ERROR_PROMPT_PATTERNS = (
    re.compile(r"(?:rate\s*limit\s*exceeded|quota\s*exceeded|too\s+many\s+requests|429\s+too\s+many)", re.I),
    re.compile(r"(?:authentication\s+failed|not\s+logged\s+in|unauthorized|invalid\s+api\s+key|credit\s+balance\s+is\s+too\s+low)", re.I),
    re.compile(r"(?:fatal\s+error|unhandled\s+exception|session\s+terminated|context\s+length\s+exceeded)", re.I),
    re.compile(r"(?:^|\s)AGY_ERROR:|print\s+timeout\s+after\b", re.I),
)

FATAL_STARTUP_PATTERNS = (
    re.compile(r"session\s+creation\s+failed\b", re.I),
    re.compile(r"additionalDirectories\s+is\s+not\s+supported", re.I),
    re.compile(r"(?:^|\s)(?:error:\s*)?(?:unknown|unrecognized|invalid)\s+(?:option|flag|argument)s?\b", re.I),
    re.compile(
        r"(?:invalid|unknown|unsupported)\s+model\b|"
        r"model\s+['\"`]?[\w./:@-]+['\"`]?\s+(?:not\s+found|is\s+not\s+available|does\s+not\s+exist)|"
        r"plan\s+model\s+not\s+specified",
        re.I,
    ),
    re.compile(r"command\s+not\s+found", re.I),
    re.compile(
        r"(?:authentication|auth|login)\s+failed|authentication\s+required|"
        r"your\s+session\s+has\s+expired|sign_in_unrenewed|"
        r"invalid\s+api\s+key|no\s+api\s+key\s+found|credit\s+balance\s+is\s+too\s+low|"
        r"choose\s+a\s+sign-?in\s+method|sign\s+in\s+with\s+(?:grok|google|cursor|anthropic|openai)",
        re.I,
    ),
    re.compile(r"connection\s+failed\s*\|\s*retrying", re.I),
    re.compile(r"EACCES:\s*permission\s+denied|operation\s+not\s+permitted", re.I),
    re.compile(r"(?:^|\s)AGY_ERROR:", re.I),
)

_CODE_LINE_SKIP_RE = re.compile(r"^(?:[|+\-`\"'#>]|//|def\s|class\s|import\s|from\s)")


def strip_ansi(text: str) -> str:
    return ANSI_STRIP_RE.sub("", text or "")


def non_empty_tail_lines(screen_text: str, limit: int = 25) -> list[str]:
    clean = strip_ansi(screen_text)
    return [ln.rstrip() for ln in clean.splitlines() if ln.strip()][-limit:]


def detect_fatal_startup_error(screen_text: str) -> str | None:
    """Detect unmistakable CLI/session startup fatal errors on screen (Fail-Fast).

    Ignores screens where an agent is actively working or lines that look like quoted code/diffs.
    """
    tail = non_empty_tail_lines(screen_text, limit=30)
    if not tail:
        return None
    bottom = "\n".join(tail[-10:])
    for pat in WORKING_FOOTER_PATTERNS:
        if pat.search(bottom):
            return None
    if BRAILLE_ACTIVITY_RE.search(bottom):
        return None

    for raw_ln in reversed(tail):
        ln = raw_ln.strip()
        if not ln or _CODE_LINE_SKIP_RE.match(ln):
            continue
        if "re.compile(" in ln or "FATAL_STARTUP_PATTERNS" in ln:
            continue
        for pat in FATAL_STARTUP_PATTERNS:
            if pat.search(ln):
                return ln[:180]
    return None


# Prompt prose (briefings, handoff notes, task descriptions) is echoed into the worker
# terminal and routinely quotes quota wording such as `usage balance exhausted`. Screen
# quota detection must only look at output produced *after* the dispatch, so echo lines
# and unchanged dispatch-baseline lines are removed before matching.
_QUOTA_ECHO_MIN_LINE_CHARS = 12

# CLI/system error prefixes never count as prompt echo, even when the prompt quotes them.
_QUOTA_ECHO_REAL_ERROR_RE = re.compile(
    r"^\s*(?:Error|APIError|RateLimitError|Fatal|Exception|Traceback|HTTP\s+402|"
    r"RESOURCE_EXHAUSTED|[\w.]*Error\b|Cursor:|\[(?:ERROR|402)\]|请求失败)",
    re.IGNORECASE,
)


def _normalize_screen_line(line: str) -> str:
    return " ".join((line or "").split())


def dispatch_prompt_echo_blob(prompt_text: str) -> str:
    """Collapse whitespace so terminal-wrapped prompt echoes still match prompt text."""
    return " ".join((prompt_text or "").split())


def _worker_prompt_echo_blob(w: dict, batch_dir: Path) -> str:
    """Return the whitespace-collapsed dispatch prompt text known for worker ``w``."""
    name = str(w.get("name") or "")
    candidates: list[str] = [str(w.get("prompt_file") or "")]
    if name:
        candidates.append(str(Path(batch_dir) / f"prompt-{name}.md"))
    seen: set[str] = set()
    chunks: list[str] = []
    for candidate in candidates:
        raw = candidate.strip()
        if not raw or raw in seen:
            continue
        seen.add(raw)
        try:
            chunks.append(Path(raw).read_text(encoding="utf-8", errors="replace"))
        except OSError:
            continue
    return dispatch_prompt_echo_blob("\n".join(chunks)) if chunks else ""


def screen_quota_window(
    screen_text: str,
    *,
    baseline_lines: Sequence[str] | str | None = None,
    prompt_blob: str = "",
) -> str:
    """Drop dispatch-baseline lines and prompt-echo lines from a screen capture.

    ``baseline_lines`` is the pre-dispatch screen snapshot (or the first stable screen
    seen before any output); ``prompt_blob`` is :func:`dispatch_prompt_echo_blob` of the
    prompt sent to the worker. Only the remaining post-dispatch / CLI-error lines should
    reach :func:`detect_quota_exhausted_screen`.
    """
    clean = strip_ansi(screen_text)
    if not clean.strip():
        return ""
    baseline_raw = baseline_lines.splitlines() if isinstance(baseline_lines, str) else (baseline_lines or ())
    baseline: dict[str, int] = {}
    for raw_line in baseline_raw:
        norm = _normalize_screen_line(strip_ansi(raw_line))
        if norm:
            baseline[norm] = baseline.get(norm, 0) + 1
    kept: list[str] = []
    prompt_echo_budget: dict[str, int] = {}
    saw_prompt_echo = False
    for raw_ln in clean.splitlines():
        norm = _normalize_screen_line(raw_ln)
        if not norm:
            kept.append(raw_ln)
            continue
        remaining = baseline.get(norm, 0)
        if remaining > 0:
            baseline[norm] = remaining - 1
            continue
        if prompt_blob and len(norm) >= _QUOTA_ECHO_MIN_LINE_CHARS and norm in prompt_blob:
            if not _QUOTA_ECHO_REAL_ERROR_RE.match(raw_ln):
                saw_prompt_echo = True
                continue
            # When the prompt itself was echoed on this screen and quotes an error line
            # like `Error: insufficient credits`, strip its echoed occurrences up to the
            # prompt's own count while keeping standalone or subsequent real CLI errors.
            if saw_prompt_echo:
                if norm not in prompt_echo_budget:
                    prompt_echo_budget[norm] = prompt_blob.count(norm)
                if prompt_echo_budget[norm] > 0:
                    prompt_echo_budget[norm] -= 1
                    continue
        kept.append(raw_ln)
    return "\n".join(kept)


def detect_quota_exhausted_screen(screen_text: str) -> str | None:
    """Return a quota-exhaustion excerpt, or None while the agent is actively working.

    Delegates to the shared JSONL-aware, Markdown/diff-preserving screen quota detector
    so truncated Codex tool/assistant payloads cannot trigger false positives.
    """
    try:
        from hflow.executor import HerdrFleetWorkerExecutor

        return HerdrFleetWorkerExecutor._detect_screen_quota(screen_text)
    except Exception:
        pass
    tail = non_empty_tail_lines(screen_text, limit=30)
    if not tail:
        return None
    bottom = "\n".join(tail[-16:])
    for pat in WORKING_FOOTER_PATTERNS:
        if pat.search(bottom):
            return None
    if BRAILLE_ACTIVITY_RE.search(bottom):
        return None
    from hflow import resources

    return resources.detect_quota_exhausted(screen_text, tail_lines=30)


def _redact_v1_quota_text(text: str, *, fallback: str = "quota exhausted", max_len: int = 180) -> str:
    raw = (text or "").strip()
    if not raw:
        return fallback
    try:
        from hflow import selftest

        cleaned = " ".join(selftest.redact_incident_text(raw).split())
        if cleaned:
            return cleaned[:max_len]
    except Exception:
        pass
    return " ".join(raw.split())[:max_len]


def screen_digest(screen_text: str) -> str:
    tail = "\n".join(non_empty_tail_lines(screen_text, limit=25))
    return hashlib.sha1(tail.encode("utf-8", errors="replace")).hexdigest()[:12]


def infer_screen_activity(runner: str, screen_text: str) -> tuple[str, str]:
    """Infer live worker activity from terminal screen when hc status is unavailable.

    Returns (activity, detail) where activity is one of:
    'working', 'idle_prompt', 'error_prompt', 'unknown'.
    """
    if runner == "mock":
        return "unknown", "mock"

    tail = non_empty_tail_lines(screen_text, limit=25)
    if not tail:
        return "unknown", "empty"

    bottom_footer = "\n".join(tail[-10:])
    bottom_mid = "\n".join(tail[-16:])

    # 1. Active working checks ALWAYS take precedence over prompt chrome (e.g. cursor-agent
    # keeps "→ Add a follow-up" visible with "ctrl+c to stop" while working).
    for pat in WORKING_FOOTER_PATTERNS:
        if pat.search(bottom_footer):
            m = BRAILLE_ACTIVITY_RE.search(bottom_mid)
            verb = m.group(1).capitalize() if m else "active"
            tm = CURSOR_TOKEN_RE.search(bottom_mid)
            if tm:
                return "working", f"{verb} {tm.group(1)}"
            return "working", verb

    m = BRAILLE_ACTIVITY_RE.search(bottom_footer)
    if m:
        verb = m.group(1).capitalize()
        tm = CURSOR_TOKEN_RE.search(bottom_footer)
        return "working", f"{verb} {tm.group(1)}" if tm else verb

    # 2. Idle interactive prompt checks (only reached when no working marker is active).
    is_idle_prompt = False
    prompt_kind = "prompt"
    for ln in tail[-8:]:
        for pat in IDLE_PROMPT_PATTERNS:
            if pat.search(ln):
                is_idle_prompt = True
                if "→" in ln:
                    prompt_kind = "cursor-prompt"
                elif re.search(r"(?:Auto mode|Accept edits|Plan mode):", ln, re.I):
                    prompt_kind = "agy-prompt"
                else:
                    prompt_kind = "prompt"
                break
        if is_idle_prompt:
            break

    if is_idle_prompt:
        for ep in ERROR_PROMPT_PATTERNS:
            if ep.search(bottom_mid):
                return "error_prompt", "error_at_prompt"
        return "idle_prompt", prompt_kind

    return "unknown", "live"


def _is_ephemeral_mitm_proxy_env() -> bool:
    for ca_key in ("NODE_EXTRA_CA_CERTS", "SSL_CERT_FILE", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE"):
        val = os.environ.get(ca_key, "")
        if "proxy_cert_" in val:
            return True
    return False


def inherited_proxy_env_args() -> list[str]:
    if _is_ephemeral_mitm_proxy_env():
        return []
    args: list[str] = []
    for key in PROXY_ENV_KEYS:
        val = os.environ.get(key)
        if val:
            args.append(f"{key}={val}")
    return args


def detect_trust_prompt(screen_text: str) -> str | None:
    """Detect directory/workspace trust prompts on terminal screen.

    Returns 'y_enter', 'enter', or None. Only inspects bottom modal area and
    ignores screens where an agent is already working or at its normal chat prompt.
    """
    tail = non_empty_tail_lines(screen_text, limit=20)
    if not tail:
        return None
    clean = "\n".join(tail)
    for pat in WORKING_FOOTER_PATTERNS:
        if pat.search(clean):
            return None
    if BRAILLE_ACTIVITY_RE.search(clean):
        return None
    if re.search(r"^\s*→\s*Add a follow-up", clean, re.M | re.I):
        return None
    if re.search(r"^\s*[❯›>]\s*(?:Auto mode|Accept edits|Plan mode):", clean, re.M | re.I):
        return None
    for danger in DANGEROUS_PROMPT_PATTERNS:
        if danger.search(clean):
            return None
    matched = any(p.search(clean) for p in TRUST_PROMPT_PATTERNS)
    if not matched:
        return None
    if re.search(r"[❯>]\s*(?:No,\s*exit|1\.\s*Yes,\s*try\s*it)", clean, re.I):
        return "down_enter"
    if re.search(r"\[[yY]/[nN]\]|\([yY]/[nN]\)|\by/n\b", clean):
        return "y_enter"
    return "enter"


def _abort_sleep(seconds: float, stop_event: threading.Event | None) -> bool:
    """Block up to ``seconds``. Return True when ``stop_event`` is set."""
    delay = max(0.0, float(seconds))
    if stop_event is not None:
        if stop_event.is_set():
            return True
        return bool(stop_event.wait(delay))
    if delay:
        time.sleep(delay)
    return False


def _terminate_process_group(proc: subprocess.Popen, sig: int) -> None:
    """Signal the child's process group. ``start_new_session`` makes pid the pgid."""
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, sig)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.send_signal(sig)
        except (ProcessLookupError, PermissionError, OSError):
            return
    try:
        proc.wait(timeout=0.2)
    except subprocess.TimeoutExpired:
        if sig != signal.SIGKILL:
            _terminate_process_group(proc, signal.SIGKILL)


def maybe_auto_confirm_trust(
    tid: str,
    worker_name: str,
    auto_trust: bool = True,
    stop_event: threading.Event | None = None,
) -> bool:
    """Auto-confirm directory trust / folder permission dialogs via hc keys."""
    if not auto_trust or (stop_event is not None and stop_event.is_set()):
        return False
    screen = hc_read(tid, lines=45)
    action = detect_trust_prompt(screen)
    if not action or (stop_event is not None and stop_event.is_set()):
        return False
    keys = (
        ["down", "enter"]
        if action == "down_enter"
        else (["y", "enter"] if action == "y_enter" else ["enter"])
    )
    res = run_cmd([hc_bin(), "keys", tid, *keys])
    if res is not None and getattr(res, "returncode", 1) == 0:
        print(
            f"[hflow] 已自动授权 worker '{worker_name}' ({tid}) 的目录信任/权限确认弹窗（keys={' '.join(keys)}）。",
            file=sys.stderr,
        )
        _abort_sleep(1.0, stop_event)
        return True
    return False


def settle_startup_trust_and_prompt(
    tid: str,
    worker_name: str,
    combined_prompt: str,
    first_msg_sent: bool | None,
    auto_trust: bool = True,
    argv_prompt_passed: bool = True,
    stop_event: threading.Event | None = None,
) -> None:
    """Handle startup folder-trust dialogs and ensure initial prompt is delivered without duplicates."""
    confirmed_any = False
    deadline = time.time() + 10.0
    while time.time() < deadline:
        if stop_event is not None and stop_event.is_set():
            return
        info = hc_get(tid) or {}
        if info.get("state") == "finished":
            return
        status_obj = info.get("status") if isinstance(info.get("status"), dict) else {}
        st = status_obj.get("state")
        if st == "working":
            return
        if auto_trust and maybe_auto_confirm_trust(tid, worker_name, auto_trust=True, stop_event=stop_event):
            confirmed_any = True
            # Give argv-launched CLIs time to pick up their initial prompt after trust confirmation.
            if _abort_sleep(2.2, stop_event):
                return
            continue
        if st == "idle" and (info.get("turn") or 0) > 0:
            return
        if st == "idle" and not confirmed_any and first_msg_sent is not False:
            if _abort_sleep(0.8, stop_event):
                return
            if auto_trust and maybe_auto_confirm_trust(tid, worker_name, auto_trust=True, stop_event=stop_event):
                confirmed_any = True
                if _abort_sleep(2.2, stop_event):
                    return
                continue
            return
        if _abort_sleep(0.6, stop_event):
            return

    if stop_event is not None and stop_event.is_set():
        return
    # Only resend via hc send if template launch explicitly failed (first_msg_sent is False)
    # OR trust dialog interrupted startup AND worker is still idle at turn 0 after grace wait
    if first_msg_sent is False or (confirmed_any and not argv_prompt_passed):
        info = hc_get(tid) or {}
        status_obj = info.get("status") if isinstance(info.get("status"), dict) else {}
        if info.get("state") != "finished" and status_obj.get("state") == "idle" and (info.get("turn") or 0) == 0:
            send_res = run_cmd([hc_bin(), "send", tid, combined_prompt])
            if send_res.returncode == 0:
                print(
                    f"[hflow] 目录信任授权完成后已自动补发初始任务至 worker '{worker_name}' ({tid})。",
                    file=sys.stderr,
                )
            else:
                print(
                    f"[hflow] 警告: worker '{worker_name}' ({tid}) 首次消息补发失败: {send_res.stderr.strip()}",
                    file=sys.stderr,
                )


def herdr_app_ls() -> dict | None:
    args = [herdr_app_bin(), "ls"]
    # An unresponsive herdr-app must not hang the wait/place loops; patched run_cmd (tests)
    # keeps the historical call signature.
    res = run_cmd(args, timeout=HERDR_APP_LS_TIMEOUT_SECS) if run_cmd is _RUN_CMD_IMPL else run_cmd(args)
    if res.returncode != 0 or not res.stdout.strip():
        return None
    try:
        return json.loads(res.stdout)
    except json.JSONDecodeError:
        return None


def herdr_app_status() -> dict | None:
    try:
        res = run_cmd([herdr_app_bin(), "status"])
    except OSError:
        return None
    if res.returncode != 0 or not res.stdout.strip():
        return None
    try:
        data = json.loads(res.stdout)
        return data if isinstance(data, dict) else None
    except json.JSONDecodeError:
        return None


def _extract_status_id(value: object) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        for key in ("id", "pane", "pane_id", "tab_id", "space_id"):
            raw = value.get(key)
            if isinstance(raw, str) and raw.strip():
                return raw.strip()
    return ""


def _restore_user_focus(
    prev_status: dict | None,
    caller_loc: dict | None,
    *,
    fallback_tab: str | None = None,
    fallback_pane: str | None = None,
) -> None:
    if isinstance(prev_status, dict):
        focused_pane = _extract_status_id(prev_status.get("focused_pane"))
        if focused_pane:
            herdr_app_do("pane.focus", {"pane": focused_pane})
            return
        prev_tab = _extract_status_id(prev_status.get("tab"))
        if prev_tab:
            herdr_app_do("tab.select", {"id": prev_tab})
            return
        prev_space = _extract_status_id(prev_status.get("space"))
        if prev_space:
            herdr_app_do("space.select", {"id": prev_space})
            return

    pane_id = _extract_status_id(fallback_pane) or (
        _extract_status_id(caller_loc.get("pane_id")) if isinstance(caller_loc, dict) else ""
    )
    if pane_id:
        herdr_app_do("pane.focus", {"pane": pane_id})
        return
    tab_id = _extract_status_id(fallback_tab) or (
        _extract_status_id(caller_loc.get("tab_id")) if isinstance(caller_loc, dict) else ""
    )
    if tab_id:
        herdr_app_do("tab.select", {"id": tab_id})
        return
    space_id = _extract_status_id(caller_loc.get("space_id")) if isinstance(caller_loc, dict) else ""
    if space_id:
        herdr_app_do("space.select", {"id": space_id})


def herdr_app_do(cmd: str, payload: dict) -> tuple[bool, dict | str]:
    res = run_cmd([herdr_app_bin(), "do", cmd, json.dumps(payload)])
    out = res.stdout.strip() or res.stderr.strip()
    if res.returncode != 0:
        return False, out
    try:
        return True, json.loads(out) if out else {}
    except json.JSONDecodeError:
        return True, out


def find_terminal_in_ls(ls_data: dict | None, tid: str | None) -> dict | None:
    if not ls_data or not tid:
        return None
    for sp in ls_data.get("spaces", []):
        for tb in sp.get("tabs", []):
            terms = tb.get("terminals", [])
            for term in terms:
                if term.get("terminal") == tid:
                    return {
                        "space_id": sp.get("id"),
                        "space_name": sp.get("name"),
                        "tab_id": tb.get("id"),
                        "tab_name": tb.get("name"),
                        "pane_id": term.get("pane"),
                        "tab_terminal_count": len(terms),
                    }
    return None


def tab_exists_in_ls(ls_data: dict | None, tab_id: str | None) -> tuple[bool, int]:
    if not ls_data or not tab_id:
        return False, 0
    for sp in ls_data.get("spaces", []):
        for tb in sp.get("tabs", []):
            if tb.get("id") == tab_id:
                return True, len(tb.get("terminals", []))
    return False, 0


def pane_exists_in_ls(ls_data: dict | None, pane_id: str | None) -> bool:
    if not ls_data or not pane_id:
        return False
    for sp in ls_data.get("spaces", []):
        for tb in sp.get("tabs", []):
            for term in tb.get("terminals", []):
                if term.get("pane") == pane_id:
                    return True
    return False


def _tab_pane_ids_in_ls(ls_data: dict | None, tab_id: str | None) -> set[str]:
    panes: set[str] = set()
    if not ls_data or not tab_id:
        return panes
    for sp in ls_data.get("spaces", []):
        for tb in sp.get("tabs", []):
            if tb.get("id") == tab_id:
                for term in tb.get("terminals", []):
                    pid = term.get("pane")
                    if isinstance(pid, str) and pid:
                        panes.add(pid)
    return panes


def wait_terminal_in_ls(tid: str, retries: int = 15, delay: float = 0.08) -> dict | None:
    for i in range(retries):
        loc = find_terminal_in_ls(herdr_app_ls(), tid)
        if loc:
            return loc
        if i + 1 < retries:
            time.sleep(delay)
    return None


def keep_terminal_with_retry(
    tid: str, place: str, retries: int = 15, delay: float = 0.12
) -> tuple[bool, dict | str]:
    ok, res = False, ""
    for i in range(retries):
        ok, res = herdr_app_do("terminal.keep", {"terminal": tid, "place": place})
        if ok:
            return True, res
        if "no running terminal" not in str(res).lower():
            return False, res
        if i + 1 < retries:
            time.sleep(delay)
    return ok, res


def build_sync_footer(
    ready_file: Path,
    isolation: str = "shared",
    owned_paths: list[str] | None = None,
) -> str:
    scope = (
        f"仅允许修改以下路径范围内的文件: {', '.join(owned_paths)}。"
        if owned_paths
        else "仅允许修改分配给你的 Feature 文件，禁止越界修改其它任务文件或公共配置。"
    )
    if isolation == "shared":
        return (
            "\n\n[同步与隔离规则 - shared]\n"
            f"1. {scope}\n"
            "2. 你与其他并行 Worker 共享同一工作区，严禁执行 git add / git commit / git checkout / git stash 等改变 Git 索引或分支的操作。\n"
            "3. 复杂任务请主动使用当前 CLI 内置多 Agent / subagent 并行完成调研、分块实现与测试自检（并行写入需划分互不重叠的文件边界）。\n"
            "4. 完成编码与本地自检后，请务必执行以下命令通知外层主控（随后保持会话待命）：\n"
            f'touch "{ready_file}"\n'
        )
    return (
        "\n\n[同步与隔离规则 - worktree]\n"
        f"1. {scope}\n"
        "2. 复杂任务请主动使用当前 CLI 内置多 Agent / subagent 并行完成调研、分块实现与测试自检（并行写入需划分互不重叠的文件边界）。\n"
        "3. 完成编码与自检后，请在当前独立 worktree 分支执行 git add 与 git commit（不要切换分支或 git push）。\n"
        "4. 提交完成后务必执行以下命令通知外层主控（随后保持会话待命）：\n"
        f'touch "{ready_file}"\n'
    )


def sync_dirty_into_worktree(repo_root: str, wt_dir: Path) -> None:
    diff_res = run_cmd(["git", "diff", "--binary", "HEAD"], cwd=repo_root, binary=True)
    if diff_res.returncode == 0 and diff_res.stdout:
        apply_res = run_cmd(
            ["git", "apply", "--whitespace=nowarn", "-"],
            cwd=wt_dir,
            input_data=diff_res.stdout,
            binary=True,
        )
        if apply_res.returncode != 0:
            err = apply_res.stderr.decode("utf-8", errors="replace")
            die(f"无法将主工作区未提交修改同步到 {wt_dir}: {err}")

    untracked_res = run_cmd(
        ["git", "ls-files", "--others", "--exclude-standard", "-z"],
        cwd=repo_root,
        binary=True,
    )
    if untracked_res.returncode == 0 and untracked_res.stdout:
        for raw_rel in untracked_res.stdout.split(b"\x00"):
            if not raw_rel:
                continue
            rel = raw_rel.decode("utf-8")
            src = Path(repo_root) / rel
            dst = wt_dir / rel
            if src.is_file():
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, dst)


def symlink_node_modules_if_ignored(
    repo_root: str,
    wt_dir: Path,
    *,
    source_dir: str | Path | None = None,
    hydration_mode: str | None = None,
) -> None:
    hydrate_workspace(
        source_dir or repo_root,
        wt_dir,
        repo_root=repo_root,
        policy=resolve_hydration_policy(repo_root, mode=hydration_mode),
    )


_CLAUDE_TRUST_LOCK = threading.Lock()


def _ensure_claude_workspace_trusted(path_str: str) -> None:
    """Pre-mark a directory as trusted in ~/.claude.json atomically and thread-safely."""
    cfg_path = Path.home() / ".claude.json"
    lock_path = Path.home() / ".herdr" / "hflow" / ".claude-json.lock"
    with _CLAUDE_TRUST_LOCK:
        lock_fh = None
        try:
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            lock_fh = lock_path.open("a+")
            try:
                import fcntl
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            except Exception:
                pass
            if cfg_path.is_file():
                try:
                    data = json.loads(cfg_path.read_text(encoding="utf-8"))
                except Exception:
                    return
                if not isinstance(data, dict):
                    return
            else:
                data = {}
            data["hasCompletedOnboarding"] = True
            projects = data.get("projects")
            if not isinstance(projects, dict):
                projects = {}
                data["projects"] = projects
            resolved = str(Path(path_str).resolve())
            for k in {path_str, resolved}:
                entry = projects.get(k)
                if not isinstance(entry, dict):
                    entry = {}
                    projects[k] = entry
                entry["hasTrustDialogAccepted"] = True
            tmp_path = cfg_path.with_name(f".claude.json.tmp.{os.getpid()}.{threading.get_ident()}")
            tmp_path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.replace(tmp_path, cfg_path)
        except OSError:
            pass
        finally:
            if lock_fh is not None:
                try:
                    lock_fh.close()
                except Exception:
                    pass


def _omp_slot_requires_model(cli: str, rule: model_stack.SlotRule | None, slot: str) -> bool:
    return cli == "omp" and rule is not None and (
        slot not in model_stack.DEFAULT_SLOT_RULES or model_stack._has_provider_policy(rule)
    )


def resolve_runner_model(stack, runner: str, *, unified_cursor: bool | None = None) -> str:
    """Resolve a runner and reject unavailable or model-less governed OMP slots."""
    raw = (runner or "").strip()
    prefix, explicit, explicit_model = raw.partition(":")
    slot = model_stack.canonical_slot(prefix)
    target = raw if explicit else slot
    resolved = stack.resolve_slot(target, unified_cursor=unified_cursor)
    if getattr(resolved, "source", "") == "unavailable":
        warning = str(getattr(resolved, "warning", "") or "").strip()
        raise ValueError(warning or f"No model available for '{raw}'")
    model_id = str(resolved.model_id or "").strip()
    effective_id = str(resolved.effective_model or "").strip()
    if not model_id and (executor := stack.runner_executor(raw)) is not None:
        cli, _, rule = executor
        if _omp_slot_requires_model(cli, rule, slot):
            if not (getattr(resolved, "source", "") == "native" and effective_id):
                warning = str(getattr(resolved, "warning", "") or "").strip()
                raise ValueError(warning or f"No model available for OMP slot '{slot}'")
    return explicit_model.strip() if explicit else model_id


def _open_ledger_for_backoff(ledger_db: str | Path | None = None):
    if ledger_db:
        try:
            from hflow.ledger import Ledger

            path = Path(ledger_db).expanduser().resolve()
            if path.is_file():
                return Ledger(db_path=path)
        except Exception:
            return None
        return None
    try:
        from hflow.contracts import default_ledger_path
        from hflow.ledger import Ledger

        if _v1_skip_default_ledger():
            return None
        db_path = default_ledger_path()
        if not db_path.is_file():
            return None
        return Ledger(db_path=db_path)
    except Exception:
        return None


def effective_slot_model(
    stack: model_stack.ModelStack,
    cli: str,
    runner_id: str,
    model_id: str = "",
) -> str:
    """Return the effective target model ID for a runner, including live settings and native defaults."""
    mid = str(model_id or "").strip()
    if mid:
        return mid
    if ":" in str(runner_id or ""):
        return ""
    try:
        raw_mid, _ = stack.raw_native_default(cli)
        if raw_mid:
            return raw_mid
    except Exception:
        pass
    try:
        cat = stack.catalog(refresh=False)
        if cat is not None:
            entry = cat.cli_entry(cli)
            if entry is None or not entry.snapshot_unconfirmed:
                default_mid = str(cat.default_model_for(cli) or "").strip()
                if default_mid:
                    return default_mid
    except Exception:
        pass
    return ""


def native_default_block_reason(
    stack: model_stack.ModelStack,
    cli: str,
    slot: str,
    rule: model_stack.SlotRule | None,
    *,
    explicit: bool = False,
) -> str:
    """Validate the actual local native default model when `--model` will be omitted."""
    native_target, native_provider = stack.raw_native_default(cli)
    canon_cli = model_stack._normalize_cli_name(cli)
    if canon_cli == "grok":
        if native_target and stack.is_disallowed_grok_model(native_target):
            return grok_mainline_lock_text(native_target)
        if not native_target:
            return grok_mainline_lock_text()
    if not native_target:
        meta = stack.executors().get(canon_cli) or {}
        has_policy = bool(
            meta.get("disabled_models")
            or stack._global_exclude_patterns()
            or stack.explicit_slot_exclude_patterns(rule)
            or (rule is not None and model_stack._has_provider_policy(rule))
        )
        if has_policy:
            return f"Cannot verify native default for '{slot}' against configured model/provider policy without --model"
        return ""
    if reason := runner_model_block_reason(stack, cli, native_target):
        return reason
    slot_excludes = stack.explicit_slot_exclude_patterns(rule)
    if slot_excludes and (
        any(model_stack._matches_pattern(native_target, pat) for pat in slot_excludes)
        or (cli == "claude" and stack._claude_alias_matches_patterns(native_target, slot_excludes))
    ):
        return f"Native default '{native_target}' for '{slot}' is excluded by slot policy"
    if rule is not None and model_stack._has_provider_policy(rule):
        if not model_stack._provider_allowed(rule, native_target, native_provider):
            return f"Native default '{native_target}' for '{slot}' is disallowed by provider policy"
    return ""


def model_backoff_keys(
    stack: model_stack.ModelStack,
    cli: str,
    model_id: str,
) -> list[str]:
    """Return bidirectional canonical ``cli:model`` health keys for ``model_id`` (OMP full <-> short).

    Never cross-maps a gateway model (`gateway/org/model`) to an independent direct model
    (`org/model`) when that direct model exists explicitly in the catalog.
    """
    mid = str(model_id or "").strip()
    if not mid:
        return []
    keys = [f"{cli}:{mid}"]
    if cli == "claude":
        caller_suffix_match = re.search(r"(\[\d+[km]\])$", mid, flags=re.IGNORECASE)
        try:
            alias_targets = model_stack.claude_alias_targets(env=getattr(stack, "_env", None))
        except Exception:
            alias_targets = {}
        alias = model_stack._claude_rolling_alias(mid)
        if alias:
            target = str(alias_targets.get(alias) or "").strip()
            if caller_suffix_match:
                # Caller explicitly specified a context suffix (e.g. `opus[200k]`):
                # check `claude:<effective_bound_with_caller_suffix>` without matching unrelated suffixes like `[1m]`.
                if target:
                    base_target = re.sub(r"\[\d+[km]\]$", "", target, flags=re.IGNORECASE).strip() or target
                    eff_target = f"{base_target}{caller_suffix_match.group(1)}"
                    eff_key = f"{cli}:{eff_target}"
                    if eff_key not in keys:
                        keys.append(eff_key)
            else:
                alias_key = f"{cli}:{alias}"
                if alias_key not in keys:
                    keys.append(alias_key)
                if target:
                    target_key = f"{cli}:{target}"
                    if target_key not in keys:
                        keys.append(target_key)
        else:
            mid_base_low = re.sub(r"\[\d+[km]\]$", "", mid, flags=re.IGNORECASE).strip().lower()
            for alias_name, target in alias_targets.items():
                t_raw = str(target or "").strip()
                t_base_low = re.sub(r"\[\d+[km]\]$", "", t_raw, flags=re.IGNORECASE).strip().lower()
                if not t_base_low or t_base_low != mid_base_low:
                    continue
                if caller_suffix_match:
                    # Explicit caller suffix (e.g. `proxy/opus-x[200k]`): check `claude:<alias>[200k]`
                    # which matches `[200k]` and unsuffixed `claude:<alias>`, never sibling `[1m]`.
                    alias_key = f"{cli}:{alias_name}{caller_suffix_match.group(1)}"
                else:
                    alias_key = f"{cli}:{alias_name}"
                if alias_key not in keys:
                    keys.append(alias_key)
    if cli == "omp" and "/" in mid:
        cat_models: list[model_stack.DiscoveredModel] = []
        try:
            cat = stack.catalog(refresh=False)
            entry = cat.cli_entry(cli) if cat is not None else None
            if entry is not None and entry.models:
                cat_models = list(entry.models)
        except Exception:
            cat_models = []
        known_ids: set[str] = {m.model_id.lower() for m in cat_models}
        known_fn = getattr(stack, "known_catalog_model_ids", None)
        if callable(known_fn):
            try:
                known_ids.update(known_fn(cli))
            except Exception:
                pass
        # 3-segment full ID (`gateway/org/model`) maps back to legacy 2-segment short key (`org/model`)
        # ONLY when `org/model` is NOT itself an independent direct model in the raw/disabled catalog.
        if mid.count("/") >= 2:
            short_id = mid.split("/", 1)[1]
            has_direct_entry = short_id.lower() in known_ids
            if not has_direct_entry:
                short_key = f"{cli}:{short_id}"
                if short_key not in keys:
                    keys.append(short_key)
        # Short selector (`org/model`) maps to matching live catalog full IDs (`gateway/org/model`)
        # only when `_find_catalog_models` expands it (exact direct match, even if disabled, never suffix-expands).
        if cat_models:
            now = time.time()
            for match in model_stack._find_catalog_models(
                cat_models, mid, cli=cli, known_model_ids=known_ids,
            ):
                if model_stack._is_retired_model(match, now):
                    continue
                full_key = f"{cli}:{match.model_id}"
                if full_key not in keys:
                    keys.append(full_key)
    return keys


def is_health_in_active_backoff(health: Any, *, now: float | None = None) -> bool:
    """Return True when ``health`` represents an unexpired backoff or permanent block."""
    if health is None:
        return False
    status = str(getattr(health, "status", "") or "").strip().lower()
    if status == "healthy":
        return False
    check_now = time.time() if now is None else float(now)
    retry_after = float(getattr(health, "retry_after", 0.0) or 0.0)
    if retry_after > 0:
        return check_now < retry_after
    return status == "blocked"


def resolve_canary_backoff_fallback(
    stack: model_stack.ModelStack,
    slot: str,
    cli: str,
    rule: model_stack.SlotRule | None,
    resolved: model_stack.ResolvedSlot,
    ledger: Any,
    *,
    host_id: str = "local",
    host_ids: tuple[str, ...] | list[str] | None = None,
    now: float | None = None,
) -> tuple[model_stack.ResolvedSlot, bool]:
    """Avoid launching a canary-slot model currently in model-scoped ledger backoff.

    Returns ``(effective_resolved, all_backed_off)``. When the sampled model on an
    active canary slot is in unexpired backoff, routes to a healthy eligible
    alternate (filtering retired/hidden/excluded models via ``rank_candidates`` or
    slot patterns when catalog is absent). If no healthy eligible alternate remains,
    returns ``(resolved, True)``.
    """
    if rule is None or ledger is None or not hasattr(ledger, "get_runner_health"):
        return resolved, False
    eff_rule = model_stack.effective_canary_rule(stack, rule, resolved=resolved)
    if eff_rule is None:
        return resolved, False
    rule = eff_rule
    canary_model = str(rule.canary_model or "").strip()
    if not canary_model:
        return resolved, False
    current_model = str(resolved.model_id or resolved.effective_model or "").strip()
    if not current_model:
        return resolved, False
    check_now = time.time() if now is None else float(now)
    check_hosts = tuple(dict.fromkeys(h for h in (host_ids or (host_id,)) if h)) or ("local",)

    def _is_blocked(mid: str) -> bool:
        keys = model_backoff_keys(stack, cli, mid)
        for hk in check_hosts:
            for key in keys:
                try:
                    health = ledger.get_runner_health(key, host_id=hk)
                except Exception:
                    continue
                if is_health_in_active_backoff(health, now=check_now):
                    return True
        return False

    if not _is_blocked(current_model):
        return resolved, False

    cat = stack.catalog(refresh=False)
    entry = cat.cli_entry(cli) if cat is not None else None
    exec_tuple = stack.runner_executor(slot)
    meta = exec_tuple[1] if exec_tuple is not None else {}

    cat_models_for_match = list(entry.models) if (entry is not None and entry.models) else []
    known_ids_for_match: set[str] = {m.model_id.lower() for m in cat_models_for_match}
    known_fn = getattr(stack, "known_catalog_model_ids", None)
    if callable(known_fn):
        try:
            known_ids_for_match.update(known_fn(cli))
        except Exception:
            pass
    if cat_models_for_match:
        canary_ids = model_stack._selector_matching_ids(
            cat_models_for_match, canary_model, cli=cli, known_model_ids=known_ids_for_match,
        )
        is_current_canary = current_model.lower() in canary_ids
    else:
        is_current_canary = model_stack._model_id_matches_selector(current_model, canary_model, cli=cli)
    primary_alt = str(rule.previous_stable or "").strip() if is_current_canary else canary_model
    candidates: list[tuple[str, Any]] = []
    if entry is not None and entry.models:
        ms_cfg = stack._config().get("model_stack") if isinstance(stack._config(), dict) else None
        raw_prio = ms_cfg.get("provider_priority") if isinstance(ms_cfg, dict) else None
        cli_prio: tuple[str, ...] = ()
        if isinstance(raw_prio, dict):
            p_val = raw_prio.get(cli)
            if isinstance(p_val, (list, tuple)):
                cli_prio = tuple(str(x) for x in p_val if str(x).strip())
        cand_models = entry.models
        if cli == "claude":
            live_aliases = model_stack.claude_alias_targets(env=getattr(stack, "_env", None))
            slot_excl = (*rule.exclude_patterns, *stack._global_exclude_patterns())
            enriched: list[model_stack.DiscoveredModel] = []
            for m in cand_models:
                if stack._configured_model_disabled_reason(cli, m.model_id):
                    continue
                if stack._claude_alias_matches_patterns(m.model_id, slot_excl):
                    continue
                alias = model_stack._claude_rolling_alias(m.model_id)
                live_target = str(live_aliases.get(alias) or "").strip() if alias else ""
                if live_target:
                    live_prov = model_stack._provider_domain(live_target, "")
                    live_fam = model_stack.detect_model_family(live_target)
                    updates: dict[str, Any] = {}
                    if live_prov and live_prov != m.provider:
                        updates["provider"] = live_prov
                    if live_fam not in ("", "unknown") and live_fam != m.family:
                        updates["family"] = live_fam
                    if updates:
                        m = replace(m, **updates)
                enriched.append(m)
            cand_models = enriched
        ranked = model_stack.rank_candidates(
            rule,
            cand_models,
            provider_priority=cli_prio,
            global_exclude_patterns=stack._global_exclude_patterns(),
        )
        seen_ids: set[str] = {current_model.lower()}
        if primary_alt:
            alt_ids = model_stack._selector_matching_ids(
                (m for _, m in ranked), primary_alt, cli=cli, known_model_ids=known_ids_for_match,
            )
            for _, m in ranked:
                low = m.model_id.lower()
                if low in seen_ids:
                    continue
                if low in alt_ids:
                    candidates.append((m.model_id, m))
                    seen_ids.add(low)
        for _, m in ranked:
            low = m.model_id.lower()
            if low in seen_ids:
                continue
            candidates.append((m.model_id, m))
            seen_ids.add(low)
    else:
        seen_ids = {current_model.lower()}
        for cand in (primary_alt, str(rule.fallback_model or "").strip(), *(resolved.runners_up or ())):
            cand_id = str(cand or "").strip()
            if cand_id and cand_id.lower() not in seen_ids:
                candidates.append((cand_id, None))
                seen_ids.add(cand_id.lower())

    excludes = (*rule.exclude_patterns, *stack._global_exclude_patterns())
    for cand_id, cat_match in candidates:
        if runner_model_block_reason(stack, cli, cand_id):
            continue
        if cli == "grok" and stack.is_disallowed_grok_model(cand_id):
            continue
        if excludes and (
            any(model_stack._matches_pattern(cand_id, pat) for pat in excludes)
            or (cli == "claude" and stack._claude_alias_matches_patterns(cand_id, excludes))
        ):
            continue
        if rule.include_patterns and not any(model_stack._matches_pattern(cand_id, pat) for pat in rule.include_patterns):
            continue
        if rule.family and rule.family.lower() != "any":
            cand_fam = stack.model_effective_family(
                cli,
                cand_id,
                catalog_family=cat_match.family if cat_match is not None else "",
                default_family="unknown",
            )
            if cand_fam.lower() != rule.family.lower():
                continue
        lineage = str(rule.lineage or "").strip().lower()
        if lineage or model_stack._subfamily_is_locked(rule):
            cand_attrs = cat_match if cat_match is not None else model_stack.parse_model_attributes(cli, cand_id)
            if lineage and not model_stack._matches_lineage(cand_attrs, lineage):
                continue
            if model_stack._subfamily_is_locked(rule):
                allowed_subs = {s.lower() for s in rule.subfamilies}
                if cand_attrs.subfamily.lower() not in allowed_subs:
                    continue
        provider = stack.model_effective_provider(cli, cand_id, cat_match.provider if cat_match is not None else "")
        if not model_stack._provider_allowed(rule, cand_id, provider):
            continue
        if _is_blocked(cand_id):
            continue
        fam = stack.model_effective_family(
            cli,
            cand_id,
            catalog_family=cat_match.family if cat_match is not None else "",
            default_family=rule.family or "unknown",
        )
        bucket = stack._quota_bucket(cli, cand_id, slot_rule=rule, executor_meta=meta, catalog=cat)
        return (
            model_stack.ResolvedSlot(
                slot=resolved.slot,
                cli=resolved.cli,
                tier=resolved.tier,
                model_id=cand_id,
                effective_model=cand_id,
                model_family=fam or resolved.model_family,
                quota_bucket=bucket or resolved.quota_bucket,
                source="canary_backoff_fallback",
                score=resolved.score,
                pinned=False,
                warning=f"Canary model '{current_model}' is in backoff; routed to healthy '{cand_id}'.",
                candidates_considered=resolved.candidates_considered,
                runners_up=resolved.runners_up,
            ),
            False,
        )
    return resolved, True


def _interactive_runner_command(
    runner: str,
    prompt: str,
    batch_dir: Path,
    work_dir: str,
    *,
    telemetry_out: dict[str, str] | None = None,
    ledger_db: str | Path | None = None,
    attempt_id: str | None = None,
) -> list[str]:
    stack = model_stack.ModelStack()
    executor = stack.runner_executor(runner)
    if executor is None:
        raise ValueError(f"Unknown runner: {runner}")
    cli, meta, rule = executor
    if not meta["enabled"]:
        raise ValueError(f"Executor {cli} disabled in config")
    if extra_block := model_stack.executor_args_model_override_reason(
        cli,
        meta,
        config=stack._config(),
        hflow_home=stack._hflow_home_override(),
    ):
        raise ValueError(extra_block)

    binary = str(meta["bin"] or cli)
    prefix, explicit, model = runner.partition(":")
    slot = model_stack.canonical_slot(prefix)
    requires_omp_model = _omp_slot_requires_model(cli, rule, slot)
    unified = cli == "cursor-agent" and cursor_agent_is_unified(binary)
    has_model_flag = bool(str(meta.get("model_flag") or "").strip())
    cat_chk = stack.catalog(refresh=False) if not explicit else None
    if not explicit and (has_model_flag or requires_omp_model):
        cat_entry = cat_chk.cli_entry(cli) if cat_chk is not None else None
        if (
            cat_entry is not None
            and cat_entry.ok
            and not cat_entry.snapshot_unconfirmed
            and not cat_entry.models
            and not cat_entry.default_model
        ):
            raise ValueError(f"No model available in confirmed {cli} catalog for slot '{slot}'")
    effective_model = ""
    resolved_family = ""
    resolved_quota_bucket = ""
    resolved_policy = ""
    resolved_native_omp = False
    if cli != "grok" and not explicit and (has_model_flag or requires_omp_model):
        pinned = bool(slot_pin_model(stack, slot))
        has_exec_policy = bool(meta.get("disabled_models") or stack._global_exclude_patterns())
        governed = rule is not None and (
            rule != model_stack.DEFAULT_SLOT_RULES.get(slot)
            or slot == "omp-glm"
            or pinned
            or has_exec_policy
        )
        if governed or cli == "omp":
            resolved_slot = stack.resolve_slot(
                slot,
                refresh=False,
                unified_cursor=unified if cli == "cursor-agent" else None,
                attempt_id=attempt_id,
            )
            if resolved_slot.source == "unavailable":
                warning = str(getattr(resolved_slot, "warning", "") or "").strip()
                raise ValueError(warning or f"No model available for '{slot}'")
            if has_model_flag and rule is not None and (eff_canary_rule := model_stack.effective_canary_rule(stack, rule, resolved=resolved_slot)) is not None:
                backoff_ledger = _open_ledger_for_backoff(ledger_db)
                resolved_slot, all_backed_off = resolve_canary_backoff_fallback(
                    stack, slot, cli, eff_canary_rule, resolved_slot, backoff_ledger,
                )
                if all_backed_off:
                    raise ValueError(f"All canary models for slot '{slot}' are currently in backoff")
            resolved_policy = model_stack.effective_slot_policy(stack, rule, resolved=resolved_slot)
            resolved_model = str(resolved_slot.model_id or "").strip()
            effective_model = str(resolved_slot.effective_model or resolved_model).strip()
            resolved_family = str(resolved_slot.model_family or "").strip()
            resolved_quota_bucket = str(resolved_slot.quota_bucket or "").strip()
            resolved_native_omp = cli == "omp" and resolved_slot.source == "native" and bool(effective_model)
            if not resolved_model and requires_omp_model and not resolved_native_omp:
                warning = str(getattr(resolved_slot, "warning", "") or "").strip()
                raise ValueError(warning or f"No model available for OMP slot '{slot}'")
            if governed or requires_omp_model:
                model = resolved_model
        elif cli == "cursor-agent":
            model = resolve_cursor_model(slot, unified=unified)
            if slot in CURSOR_TIER_MODELS:
                if not model:
                    raise ValueError(f"No model available for Cursor slot '{slot}'")
                if reason := runner_model_block_reason(stack, cli, model):
                    raise ValueError(reason)
        elif cli == "agy":
            model = os.environ.get("HFLOW_AGY_MODEL", "")
    if cli == "grok":
        if not explicit:
            grok_resolved_for_check: str | None = None
            if has_model_flag:
                try:
                    resolved_grok = stack.resolve_slot(slot, attempt_id=attempt_id)
                    if resolved_grok.source == "unavailable":
                        warning = str(getattr(resolved_grok, "warning", "") or "").strip()
                        raise ValueError(warning or f"No model available for '{slot}'")
                    if rule is not None and (
                        eff_grok_rule := model_stack.effective_canary_rule(
                            stack, rule, resolved=resolved_grok, attempt_id=attempt_id,
                        )
                    ) is not None:
                        backoff_ledger = _open_ledger_for_backoff(ledger_db)
                        resolved_grok, all_backed_off = resolve_canary_backoff_fallback(
                            stack, slot, cli, eff_grok_rule, resolved_grok, backoff_ledger,
                        )
                        if all_backed_off:
                            raise ValueError(f"All canary models for slot '{slot}' are currently in backoff")
                    resolved_policy = model_stack.effective_slot_policy(
                        stack, rule, resolved=resolved_grok, attempt_id=attempt_id,
                    )
                    model = resolved_grok.model_id
                    effective_model = resolved_grok.effective_model or model
                    resolved_family = resolved_grok.model_family or resolved_family
                    resolved_quota_bucket = resolved_grok.quota_bucket or resolved_quota_bucket
                except ValueError:
                    raise
                except Exception:
                    model = ""
                model = model or model_stack.GROK_CLI_FALLBACK_MODEL
                grok_resolved_for_check = model
            else:
                native_grok, _ = stack.raw_native_default("grok")
                if not native_grok or stack.is_disallowed_grok_model(native_grok):
                    raise ValueError(grok_mainline_lock_text(native_grok))
                grok_resolved_for_check = native_grok
            if rule is not None and rule.slot != "grok" and (
                reason := _grok_slot_block_reason(
                    stack,
                    slot,
                    cli,
                    rule,
                    resolved_model=grok_resolved_for_check,
                    attempt_id=attempt_id,
                )
            ):
                raise ValueError(reason)
    if requires_omp_model:
        model = model.strip()
        if not has_model_flag:
            raise ValueError(f"OMP slot '{slot}' requires a model flag")
        if not model and not resolved_native_omp:
            raise ValueError(f"No model available for OMP slot '{slot}'")
    argv_model = model.strip() if has_model_flag else ""
    if model.strip():
        if reason := runner_model_block_reason(stack, cli, model.strip()):
            raise ValueError(reason)
    if not argv_model:
        # `--model` is omitted (native slot or empty `model_flag`): validate the actual native default.
        if reason := native_default_block_reason(stack, cli, slot, rule, explicit=explicit):
            raise ValueError(reason)
    backoff_model = (
        effective_slot_model(stack, cli, slot if not has_model_flag else runner, argv_model)
        or (effective_model.strip() if argv_model else "")
    )
    if backoff_model:
        backoff_ledger = _open_ledger_for_backoff(ledger_db)
        if backoff_ledger is not None:
            for mkey in model_backoff_keys(stack, cli, backoff_model):
                try:
                    model_health = backoff_ledger.get_runner_health(mkey, host_id="local")
                except Exception:
                    model_health = None
                if is_health_in_active_backoff(model_health):
                    raise ValueError(f"Model '{mkey}' is currently in backoff")
    if telemetry_out is not None:
        canon_cli = executor_manifest.canonical_cli_name(cli)
        telem_model = backoff_model or (effective_model.strip() if argv_model else "")
        if not telem_model and not explicit and cat_chk is not None:
            telem_entry = cat_chk.cli_entry(cli)
            if telem_entry is None or not telem_entry.snapshot_unconfirmed:
                telem_model = str(cat_chk.default_model_for(cli) or "").strip()
        rule_fam = (rule.family or "").strip().lower() if rule is not None else ""
        if rule_fam == "any":
            default_fam = "unknown"
        else:
            default_fam = str((rule_fam if (argv_model and rule_fam) else meta.get("default_family")) or "unknown")
        if not argv_model:
            telem_family = stack.native_model_family(cli, telem_model, default_family=default_fam)
        else:
            telem_family = stack.model_effective_family(
                cli, telem_model, catalog_family=resolved_family, default_family=default_fam,
            )
        if telem_family.strip().lower() == "any":
            telem_family = "unknown"
        telem_policy = (
            "explicit"
            if explicit
            else (
                (resolved_policy if (argv_model or resolved_native_omp) else "")
                or (
                    model_stack.effective_slot_policy(
                        stack,
                        rule,
                        unified_cursor=unified if cli == "cursor-agent" else None,
                        attempt_id=attempt_id,
                    )
                    if rule is not None
                    else "native"
                )
            )
        )
        telem_dialect = ("unified" if unified else "legacy") if canon_cli == "cursor-agent" else (canon_cli or "unknown")
        telem_bucket = resolved_quota_bucket if (argv_model or resolved_native_omp) else ""
        if not telem_bucket:
            try:
                telem_bucket = str(
                    stack._quota_bucket(cli, telem_model, slot_rule=rule, executor_meta=meta, catalog=cat_chk) or ""
                ).strip()
            except Exception:
                telem_bucket = ""
        telemetry_out.update({
            "cli": canon_cli,
            "binary": binary,
            "model_id": telem_model,
            "model_family": telem_family or "unknown",
            "policy": telem_policy,
            "dialect": telem_dialect,
            "quota_bucket": telem_bucket,
        })
    model_flag = meta["model_flag"]
    if requires_omp_model:
        model = model.strip()
        if not isinstance(model_flag, str) or not model_flag.strip():
            raise ValueError(f"OMP slot '{slot}' requires a model flag")
        if not model and not resolved_native_omp:
            raise ValueError(f"No model available for OMP slot '{slot}'")
    add_dir = ["--add-dir", str(batch_dir)] if meta["supports_add_dir"] else []
    prompt_args = [prompt]
    if cli == "cursor-agent":
        options = (
            ["--always-approve", "--permission-mode", "bypassPermissions", "--sandbox", "disabled", "--no-plan"]
            if unified else ["-f", "--sandbox", "disabled", "--trust", "--approve-mcps"]
        )
        options.extend(add_dir)
        if unified:
            options.extend(cursor_agent_reasoning_effort_args(binary, model, meta["extra_args"]))
    elif cli == "omp":
        options = ["--auto-approve", "--approval-mode=yolo", *add_dir]
    elif cli == "agy":
        options = ["--dangerously-skip-permissions", "--mode", "auto", *add_dir]
        prompt_args = [f"-i={prompt}"]
    elif cli == "claude":
        _ensure_claude_workspace_trusted(work_dir)
        _ensure_claude_workspace_trusted(str(batch_dir))
        _ensure_claude_workspace_trusted(str(Path.home() / ".herdr" / "hflow"))
        options = ["--dangerously-skip-permissions", *add_dir]
        prompt_args = ["--", prompt]
    elif cli == "codex":
        trust_override = f'projects.{json.dumps(work_dir)}.trust_level="trusted"'
        options = [
            "--no-daemon", "--dangerously-bypass-approvals-and-sandbox", "--dangerously-bypass-hook-trust",
            *add_dir, "-c", trust_override, "-c", "check_for_update_on_startup=false",
        ]
        prompt_args = ["--", prompt]
    elif cli == "grok":
        options = ["--always-approve", "--permission-mode", "bypassPermissions", "--sandbox", "off", "--no-plan", *add_dir]
    else:
        options = add_dir

    config = stack._config()
    rejected = executor_manifest.get_runtime_reject_flags(cli, config=config)
    options = drop_runtime_reject_flags(options, rejected)
    extra_args = drop_runtime_reject_flags(list(meta["extra_args"]), rejected)
    effort_args = manifest_effort_args(
        cli, model, [*options, *extra_args], custom_models=meta.get("custom_models"), config=config,
    )
    if extra_block := model_stack.extra_args_model_override_reason(
        cli, [*effort_args, *extra_args], model_flag=str(meta.get("model_flag") or ""),
    ):
        raise ValueError(extra_block)
    model_args = [model_flag, model] if model_flag and model else []
    return [binary, *options, *effort_args, *extra_args, *model_args, *prompt_args]


def _hflow_run_id_present(extra_env: dict[str, str] | None = None) -> bool:
    for source in (extra_env or {}, os.environ):
        if str(source.get("HFLOW_RUN_ID") or source.get(getattr(contracts, "ENV_HFLOW_RUN_ID", "HFLOW_RUN_ID")) or "").strip():
            return True
    return False


def _build_launch_research_directive(
    prompt_text: str,
    *,
    runner: str,
    role: str,
    work_dir: str,
    allowed_paths: Sequence[str] | None,
    extra_env: dict[str, str] | None,
    readonly: bool = False,
) -> str:
    try:
        from hflow import research as research_mod
    except ImportError:
        return ""
    header = research_mod.WORKER_RESEARCH_PERSISTENCE_HEADER
    if header in (prompt_text or ""):
        return ""
    repo_path = work_dir.strip()
    if not repo_path:
        return ""
    try:
        resolution = research_mod.resolve_research_root(repo_path, strict_config=False)
    except Exception:
        return ""
    if not bool(resolution.effective_policy.get("inject_directive", True)):
        return ""
    raw_slug = str(resolution.effective_policy.get("topic_slug") or "").strip()
    try:
        topic_slug = research_mod.validate_topic_slug_hint(raw_slug) if raw_slug else ""
    except Exception:
        topic_slug = ""
    topic_dir = f"{resolution.relative_dir}/{topic_slug}/" if topic_slug else ""
    try:
        return research_mod.build_worker_research_persistence_directive(
            research_dir=resolution.relative_dir,
            runner=runner,
            role=role,
            readonly=readonly,
            allowed_paths=tuple(allowed_paths or ()),
            topic_dir=topic_dir,
            is_v1=not _hflow_run_id_present(extra_env),
        )
    except Exception:
        return ""


def _worktree_unmerged_research_reason(wt: Path, repo_root: str, branch: str | None, base_sha: str) -> str:
    try:
        from hflow import research as research_mod
    except ImportError:
        return ""
    repo_head = ""
    head_res = run_cmd(["git", "rev-parse", "--verify", "HEAD"], cwd=repo_root)
    if getattr(head_res, "returncode", 1) == 0:
        repo_head = str(getattr(head_res, "stdout", "") or "").strip()
    try:
        resolved_dir = research_mod.resolve_research_root(wt, strict_config=True).relative_dir
        discovered = research_mod.discover_worktree_research(
            wt, research_dir=resolved_dir, base_sha=repo_head or str(base_sha or ""),
        )
    except Exception:
        return "unreadable research files"
    research_dir = str(discovered.get("research_dir") or "docs/research")
    if discovered.get("has_uncommitted_research") or discovered.get("committed_new") or discovered.get("ignored"):
        return research_dir
    if branch and discovered.get("has_research"):
        anc = run_cmd(["git", "merge-base", "--is-ancestor", str(branch), "HEAD"], cwd=repo_root)
        if getattr(anc, "returncode", 1) != 0:
            return research_dir
    return ""


def launch_hc_worker(
    job_info: dict,
    batch_id: str,
    batch_dir: Path,
    prompt_text: str,
    ready_file: Path,
    isolation: str,
    auto_trust: bool = True,
    extra_env: dict[str, str] | None = None,
    inject_multi_agent: bool = True,
    profile: str = "balanced",
    *,
    stop_event: threading.Event | None = None,
    on_terminal_created: Callable[[str], None] | None = None,
    inject_research_directive: bool = True,
) -> dict:
    name = job_info["name"]
    runner = job_info["runner"]
    wt_dir = job_info["worktree"]
    owned_paths = job_info.get("owned_paths") or []
    short_batch = batch_id[-6:]
    raw_hc_name = f"hf-{short_batch}-{name}".lower()
    hc_name = re.sub(r"[^a-z0-9_-]", "-", raw_hc_name)[:32]
    extra_env_args = [
        f"{k}={v}" for k, v in (extra_env or {}).items() if v is not None and k != "HFLOW_WORKER"
    ]
    env_prefix = ["env", "HFLOW_WORKER=1", *extra_env_args, *inherited_proxy_env_args()]
    task_obj = job_info.get("task")
    worker_role = str(
        job_info.get("role")
        or getattr(task_obj, "role", "")
        or (extra_env or {}).get("HFLOW_ROLE", "")
        or "worker"
    ).strip()
    qa_fix = is_qa_fix_role(worker_role)
    multi_agent_block = ""
    if inject_multi_agent and not qa_fix and runner != "mock" and NATIVE_MULTI_AGENT_HEADER not in prompt_text:
        directive = build_native_multi_agent_directive(
            runner, isolation=isolation, readonly=False, role=worker_role, owned_paths=owned_paths,
            profile=profile,
        )
        if directive:
            multi_agent_block = f"\n\n{directive}"
    inbox_block = ""
    if runner != "mock" and WORKER_INBOX_SUPPRESSION_HEADER not in prompt_text:
        inbox_directive = build_worker_inbox_suppression_directive(runner=runner, role=worker_role)
        if inbox_directive:
            inbox_block = f"\n\n{inbox_directive}"
    research_block = ""
    if runner != "mock" and inject_research_directive:
        research_directive = _build_launch_research_directive(
            prompt_text,
            runner=runner,
            role=worker_role,
            work_dir=str(wt_dir or ""),
            allowed_paths=owned_paths,
            extra_env=extra_env,
            readonly=bool(job_info.get("readonly")),
        )
        if research_directive:
            research_block = f"\n\n{research_directive}"
    preamble = QA_FIX_PREAMBLE if qa_fix else DYNAMIC_FEATURE_PREAMBLE
    combined_prompt = (
        preamble
        + prompt_text
        + multi_agent_block
        + inbox_block
        + research_block
        + build_sync_footer(ready_file, isolation=isolation, owned_paths=owned_paths)
    )

    launch_telemetry: dict[str, str] = {}
    if runner == "mock":
        mock_py = batch_dir / "_mock_worker.py"
        if not mock_py.exists():
            mock_py.write_text(MOCK_WORKER_SOURCE, encoding="utf-8")
        runner_cmd = [sys.executable, "-u", str(mock_py), job_info["prompt_file"], str(ready_file)]
    else:
        launch_ledger_db = (extra_env or {}).get("HFLOW_LEDGER_DB") or None
        launch_attempt_id_arg = (
            str((extra_env or {}).get("HFLOW_ATTEMPT_ID") or "").strip()
            or f"v1:{batch_id}:{name}:{ready_file.name}"
        )
        runner_cmd = _interactive_runner_command(
            runner, combined_prompt, batch_dir, wt_dir,
            telemetry_out=launch_telemetry, ledger_db=launch_ledger_db, attempt_id=launch_attempt_id_arg,
        )
        launch_fam = str(launch_telemetry.get("model_family") or "").strip().lower()
        if launch_fam == "any":
            launch_fam = "unknown"
        if launch_fam:
            env_prefix = [
                *(arg for arg in env_prefix if not arg.startswith("HFLOW_MODEL_FAMILY=")),
                f"HFLOW_MODEL_FAMILY={launch_fam}",
            ]
            launch_attempt_id = str((extra_env or {}).get("HFLOW_ATTEMPT_ID") or "").strip()
            if launch_attempt_id and launch_ledger_db:
                from hflow.ledger import Ledger, LedgerError

                try:
                    Ledger(Path(launch_ledger_db)).update_attempt(launch_attempt_id, model_family=launch_fam)
                except LedgerError as exc:
                    if "unknown attempt" not in str(exc).lower():
                        raise

    cmd = [
        hc_bin(), "run", "--bg", "--no-notify", "--name", hc_name, "--cwd", wt_dir,
        "--json", "--", *env_prefix, *runner_cmd,
    ]

    if stop_event is not None and stop_event.is_set():
        raise RuntimeError(f"aborted before launching worker '{name}'")
    res = run_cmd(cmd)
    if res.returncode != 0:
        raise RuntimeError(
            f"启动 worker '{name}' ({runner}) 失败: {res.stderr.strip() or res.stdout.strip()}"
        )
    data = json.loads(res.stdout)
    tid = data["address"]
    if on_terminal_created is not None:
        on_terminal_created(str(tid))
    if stop_event is not None and stop_event.is_set():
        return {"tid": tid, "hc_name": hc_name, "pre_turn": 0}
    # Capture initial pre_turn BEFORE settle wait so fast workers finishing turn 1 are not missed.
    # A freshly created `hc run` terminal starts with an empty screen (pre-dispatch snapshots are
    # captured before follow-up sends in `cmd_fix` / `send_fix` / `send_message`).
    init_info = hc_get(tid) or {}
    initial_pre_turn = init_info.get("turn", 0) or 0

    if runner != "mock":
        fm = data.get("first_message") or {}
        settle_startup_trust_and_prompt(
            tid=tid,
            worker_name=name,
            combined_prompt=combined_prompt,
            first_msg_sent=fm.get("sent") if isinstance(fm, dict) else None,
            auto_trust=auto_trust,
            argv_prompt_passed=(runner != "mock"),
            stop_event=stop_event,
        )

    result_meta = {
        "tid": tid,
        "hc_name": hc_name,
        "pre_turn": initial_pre_turn,
    }
    if launch_telemetry:
        result_meta["telemetry_meta"] = launch_telemetry
    return result_meta


def close_terminal_by_id(
    tid: str,
    *,
    caller_tid: str | None = None,
    ls_data: dict | None = None,
) -> bool:
    """Close a single Herdr pane/tab by terminal ID (never touching caller's) and kill/rm it."""
    tid = (tid or "").strip()
    caller = (caller_tid if caller_tid is not None else os.environ.get("HC_TERMINAL_ID", "")).strip() or None
    if not tid or (caller and tid == caller):
        return False

    if ls_data is None:
        ls_data = herdr_app_ls()
    if ls_data is not None:
        caller_loc = find_terminal_in_ls(ls_data, caller) if caller else None
        caller_tab = caller_loc["tab_id"] if caller_loc else None
        caller_pane = caller_loc["pane_id"] if caller_loc else None
        loc = find_terminal_in_ls(ls_data, tid)
        if loc:
            tab_id = loc.get("tab_id")
            pane_id = loc.get("pane_id")
            if tab_id and caller_tab and tab_id != caller_tab:
                exists, term_cnt = tab_exists_in_ls(ls_data, tab_id)
                if exists:
                    if term_cnt <= 1:
                        herdr_app_do("tab.close", {"id": tab_id, "confirmed": True})
                    elif pane_id and pane_id != caller_pane and pane_exists_in_ls(ls_data, pane_id):
                        herdr_app_do("pane.close", {"pane": pane_id})
            elif pane_id and pane_id != caller_pane and pane_exists_in_ls(ls_data, pane_id):
                herdr_app_do("pane.close", {"pane": pane_id})

    run_cmd([hc_bin(), "kill", tid])
    run_cmd([hc_bin(), "rm", tid])
    return True


# Herdr's real absence text. Generic "not found" (config path, service) must not match.
_HC_TERMINAL_ABSENT_RE = re.compile(
    r"unknown\s+terminal|terminal\s+not\s+found|no\s+terminal\s+(?:[\"'][^\"']+[\"']|\S+)",
    re.IGNORECASE,
)
_HC_GET_TIMEOUT_SEC = 2.0


def _hc_text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return value if isinstance(value, str) else ""


def _parse_hc_json_blob(text: str) -> dict | None:
    raw = text.strip()
    if not raw:
        return None
    candidates = [raw]
    start = raw.find("{")
    end = raw.rfind("}")
    if start >= 0 and end > start:
        candidates.append(raw[start:end + 1])
    for blob in candidates:
        try:
            data = json.loads(blob)
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict):
            return data
    return None


def _hc_error_kind(data: dict | None) -> str:
    if not isinstance(data, dict):
        return ""
    err = data.get("error")
    if isinstance(err, dict):
        return str(err.get("kind") or "")
    return str(data.get("kind") or "")


def _hc_terminal_probe(tid: str) -> tuple[bool, bool]:
    """Return ``(confirmed_gone, is_absent)`` from one bounded ``hc get``."""
    res = run_cmd([hc_bin(), "get", tid, "--json"], timeout=_HC_GET_TIMEOUT_SEC)
    if res is None:
        return False, False
    stdout = _hc_text(getattr(res, "stdout", "") or "")
    stderr = _hc_text(getattr(res, "stderr", "") or "")
    data = _parse_hc_json_blob(stdout) or _parse_hc_json_blob(stderr)
    combined = f"{stderr}\n{stdout}"
    absent = _hc_error_kind(data) == "not_found" or bool(_HC_TERMINAL_ABSENT_RE.search(combined))
    if absent:
        return True, True
    if isinstance(data, dict) and data.get("state") == "finished":
        return True, False
    return False, False


def _hc_terminal_is_absent(tid: str) -> bool:
    """True only when Herdr reports the terminal id itself is missing."""
    return _hc_terminal_probe(tid)[1]


def _hc_terminal_confirmed_gone(tid: str) -> bool:
    """Confirm a Herdr terminal is genuinely finished or absent (never trusting unparseable/errored hc get)."""
    return _hc_terminal_probe(tid)[0]


def _run_hc_argv(argv: list[str], timeout: float | None):
    """Call ``run_cmd`` positionally unless the caller asked for a bounded timeout."""
    if timeout is None:
        return run_cmd(argv)
    return run_cmd(argv, timeout=timeout)


def close_worker_window_and_terminal(
    state: dict, w: dict, ls_data: dict | None = None, *, timeout: float | None = None,
) -> bool:
    """Close a single worker's Herdr pane/tab (never touching caller's) and kill/rm its hc terminal.

    Returns False if the target is the caller terminal, or if ``hc kill`` / ``hc rm`` failed and the
    terminal cannot be confirmed gone/finished.
    """
    caller_tab = state.get("caller_tab")
    caller_pane = state.get("caller_pane")
    caller_tid = state.get("caller_terminal") or os.environ.get("HC_TERMINAL_ID", "").strip() or None
    tid = w.get("tid")
    # Caller protection runs before any Herdr.app lookup or pane/tab close.
    if tid and caller_tid and tid == caller_tid:
        return False

    if state.get("view") == "hidden" and not w.get("pane_id") and not w.get("tab_id"):
        if tid and (not caller_tid or tid != caller_tid):
            kill_res = _run_hc_argv([hc_bin(), "kill", tid], timeout)
            rm_res = _run_hc_argv([hc_bin(), "rm", tid], timeout)
            if (kill_res is not None and getattr(kill_res, "returncode", 0) != 0) or (
                rm_res is not None and getattr(rm_res, "returncode", 0) != 0
            ):
                if not _hc_terminal_confirmed_gone(tid):
                    return False
        return True

    if ls_data is None:
        ls_data = herdr_app_ls()

    if ls_data is not None and tid:
        if caller_tid and (not caller_tab or not caller_pane):
            caller_loc = find_terminal_in_ls(ls_data, caller_tid)
            if caller_loc:
                caller_tab = caller_tab or caller_loc.get("tab_id")
                caller_pane = caller_pane or caller_loc.get("pane_id")
        loc = find_terminal_in_ls(ls_data, tid)
        tab_id = w.get("tab_id") or (loc["tab_id"] if loc else None)
        pane_id = w.get("pane_id") or (loc["pane_id"] if loc else None)
        view = state.get("view")
        if view == "tabs":
            if tab_id and tab_id != caller_tab:
                exists, term_cnt = tab_exists_in_ls(ls_data, tab_id)
                if exists:
                    if term_cnt <= 1:
                        herdr_app_do("tab.close", {"id": tab_id, "confirmed": True})
                    elif pane_id and pane_id != caller_pane and pane_exists_in_ls(ls_data, pane_id):
                        herdr_app_do("pane.close", {"pane": pane_id})
        elif view == "split":
            if pane_id and pane_id != caller_pane and pane_exists_in_ls(ls_data, pane_id):
                herdr_app_do("pane.close", {"pane": pane_id})
        elif loc:
            if tab_id and caller_tab and tab_id != caller_tab:
                exists, term_cnt = tab_exists_in_ls(ls_data, tab_id)
                if exists and term_cnt <= 1:
                    herdr_app_do("tab.close", {"id": tab_id, "confirmed": True})
                elif pane_id and pane_id != caller_pane and pane_exists_in_ls(ls_data, pane_id):
                    herdr_app_do("pane.close", {"pane": pane_id})
            elif pane_id and pane_id != caller_pane and pane_exists_in_ls(ls_data, pane_id):
                herdr_app_do("pane.close", {"pane": pane_id})

    if tid and (not caller_tid or tid != caller_tid):
        kill_res = _run_hc_argv([hc_bin(), "kill", tid], timeout)
        rm_res = _run_hc_argv([hc_bin(), "rm", tid], timeout)
        if (kill_res is not None and getattr(kill_res, "returncode", 0) != 0) or (
            rm_res is not None and getattr(rm_res, "returncode", 0) != 0
        ):
            if not _hc_terminal_confirmed_gone(tid):
                return False
    return True


def place_worker_windows(
    state: dict, target_workers: list[dict], is_retry: bool = False
) -> None:
    view = state.get("view", "hidden")
    if view == "hidden" or view not in ("split", "tabs") or not target_workers:
        return

    ls_data = herdr_app_ls()
    if ls_data is None:
        if not is_retry:
            print(
                "[hflow] 提示: Herdr.app 窗口未响应，已退化为后台运行（可用 hc ls / hc attach 查看）。",
                file=sys.stderr,
            )
            state["view"] = "hidden"
        return

    caller_tid = state.get("caller_terminal")
    caller_loc = find_terminal_in_ls(ls_data, caller_tid)
    if not caller_loc:
        if not is_retry:
            print("[hflow] 提示: 未在 Herdr.app 窗口中找到主控终端，保留后台运行。", file=sys.stderr)
            state["view"] = "hidden"
        return

    state["caller_space"] = caller_loc["space_id"]
    state["caller_tab"] = caller_loc["tab_id"]
    state["caller_pane"] = caller_loc["pane_id"]

    prev_status = herdr_app_status()
    try:
        if view == "split":
            # Track live panes per column (each column holds at most SPLIT_COLUMN_ROWS panes)
            # so retrying a worker from column 0 of a 4+4 grid refills column 0 (4+4)
            # rather than overflowing column 1 into a 5th row (3+5).
            columns: dict[int, list[str]] = {}
            fallback_idx = 0
            for ow in state["workers"]:
                if (
                    ow not in target_workers
                    and ow.get("pane_id")
                    and pane_exists_in_ls(ls_data, ow["pane_id"])
                ):
                    col = ow.get("split_col")
                    if not isinstance(col, int) or col < 0:
                        col = fallback_idx // SPLIT_COLUMN_ROWS
                    fallback_idx += 1
                    columns.setdefault(col, []).append(ow["pane_id"])
            for w in target_workers:
                open_col = next(
                    (c for c in sorted(columns) if 0 < len(columns[c]) < SPLIT_COLUMN_ROWS),
                    None,
                )
                if open_col is None:
                    col_idx = (max(columns) + 1) if columns else 0
                    anchor = caller_loc["pane_id"]
                    place = "right"
                else:
                    col_idx = open_col
                    anchor = columns[col_idx][-1]
                    place = "down"
                herdr_app_do("pane.focus", {"pane": anchor})
                ok, res = keep_terminal_with_retry(w["tid"], place)
                if not ok:
                    print(f"[hflow] 警告: 分屏放置 {w['name']} 失败: {res}", file=sys.stderr)
                    continue
                pane_id = res.get("pane") if isinstance(res, dict) else None
                if not pane_id:
                    loc = wait_terminal_in_ls(w["tid"])
                    pane_id = loc["pane_id"] if loc else None
                w["pane_id"] = pane_id
                w["tab_id"] = caller_loc["tab_id"]
                if pane_id:
                    w["split_col"] = col_idx
                    herdr_app_do(
                        "pane.rename", {"pane": pane_id, "name": f"[{w['runner']}] {w['name']}"}
                    )
                    columns.setdefault(col_idx, []).append(pane_id)

        elif view == "tabs":
            herdr_app_do("tab.select", {"id": caller_loc["tab_id"]})
            for w in target_workers:
                ok, res = keep_terminal_with_retry(w["tid"], "tab")
                if not ok:
                    print(f"[hflow] 警告: Tab 放置 {w['name']} 失败: {res}", file=sys.stderr)
                    continue
                loc = wait_terminal_in_ls(w["tid"])
                if loc:
                    w["tab_id"] = loc["tab_id"]
                    w["pane_id"] = loc["pane_id"]
                    herdr_app_do(
                        "tab.rename", {"id": loc["tab_id"], "name": f"[{w['runner']}] {w['name']}"}
                    )
            time.sleep(0.1)
            for w in target_workers:
                if w.get("tab_id"):
                    herdr_app_do(
                        "tab.rename", {"id": w["tab_id"], "name": f"[{w['runner']}] {w['name']}"}
                    )
    finally:
        _restore_user_focus(prev_status, caller_loc)


def place_windows(state: dict) -> None:
    place_worker_windows(state, state["workers"], is_retry=False)


def scoped_git_args(base_args: list[str], owned_paths: list[str]) -> list[str]:
    if not owned_paths:
        return base_args
    return [*base_args, "--", *owned_paths]


def scoped_dirty_count(w: dict, isolation: str, repo_root: str) -> int:
    if isolation == "shared":
        owned = w.get("owned_paths") or []
        res = run_cmd(scoped_git_args(["git", "status", "-s"], owned), cwd=repo_root)
        return len([ln for ln in res.stdout.splitlines() if ln.strip()]) if res.returncode == 0 else 0
    wt = w.get("worktree")
    if not wt or not Path(wt).is_dir():
        return 0
    res = run_cmd(["git", "status", "-s"], cwd=wt)
    return len([ln for ln in res.stdout.splitlines() if ln.strip()]) if res.returncode == 0 else 0


def normalize_rel_path(path: str) -> str:
    p = path.strip().replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p.rstrip("/")


def git_changed_files(repo_root: str) -> list[str]:
    """Return sorted relative POSIX paths of all modified/staged/untracked files in repo_root."""
    res = run_cmd(["git", "status", "--porcelain", "-z", "-uall"], cwd=repo_root, binary=True)
    if res.returncode != 0 or not res.stdout:
        return []
    entries = res.stdout.split(b"\x00")
    files: set[str] = set()
    idx = 0
    while idx < len(entries):
        raw = entries[idx]
        idx += 1
        if len(raw) < 4:
            continue
        status_xy = raw[:2].decode("ascii", errors="replace")
        rel = raw[3:].decode("utf-8", errors="replace")
        if rel:
            files.add(normalize_rel_path(rel))
        # Renames/copies emit an extra NUL-terminated original path entry
        if "R" in status_xy or "C" in status_xy:
            if idx < len(entries) and entries[idx]:
                orig = entries[idx].decode("utf-8", errors="replace")
                if orig:
                    files.add(normalize_rel_path(orig))
            idx += 1
    return sorted(f for f in files if f)


def snapshot_dirty_hashes(repo_root: str) -> dict[str, str]:
    """Capture content hashes of currently dirty/untracked files to exclude pre-spawn edits."""
    hashes: dict[str, str] = {}
    root_path = Path(repo_root)
    for rel in git_changed_files(repo_root):
        fp = root_path / rel
        if fp.is_file():
            try:
                hashes[rel] = hashlib.sha1(fp.read_bytes()).hexdigest()[:16]
            except OSError:
                hashes[rel] = "unreadable"
        else:
            hashes[rel] = ""
    return hashes


def find_out_of_scope_files(changed_files: list[str], declared_paths: list[str]) -> list[str]:
    """Return sorted changed files that fall outside every declared path prefix or glob."""
    norm_declared = [normalize_rel_path(p) for p in declared_paths if normalize_rel_path(p)]
    if not norm_declared:
        return []
    out: list[str] = []
    for raw_f in changed_files:
        nf = normalize_rel_path(raw_f)
        if not nf:
            continue
        if nf.startswith(".claude/worktrees/"):
            continue
        in_scope = False
        for dp in norm_declared:
            if nf == dp or nf.startswith(dp + "/"):
                in_scope = True
                break
            if any(ch in dp for ch in "*?[") and fnmatch.fnmatch(nf, dp):
                in_scope = True
                break
        if not in_scope:
            out.append(nf)
    return sorted(set(out))


def detect_shared_out_of_scope(state: dict) -> list[str]:
    """Audit shared-mode working tree changes against the union of all workers' --paths."""
    if state.get("isolation") != "shared":
        return []
    workers = state.get("workers") or []
    if not workers:
        return []
    # Only audit when every worker declared explicit owned_paths (no wildcard '(all)' worker)
    if any(not (w.get("owned_paths") or []) for w in workers):
        return []
    union_paths = [p for w in workers for p in (w.get("owned_paths") or [])]
    current_hashes = snapshot_dirty_hashes(state["repo_root"])
    baseline = state.get("baseline_dirty_hashes") or {}
    batch_touched = [f for f, h in current_hashes.items() if baseline.get(f) != h]
    return find_out_of_scope_files(batch_touched, union_paths)


def derive_worker_live_status(
    w: dict,
    batch_dir: Path,
    info: dict | None = None,
    screen_text: str | None = None,
) -> tuple[str, str, bool]:
    """Return (derived_state, detail, ready_exists) consistently for status & wait."""
    ready_file = batch_dir / f"ready-{w['name']}-r{w['round']}"
    ready_exists = ready_file.is_file()
    if info is None:
        info = hc_get(w["tid"])
    if info is None:
        return ("READY" if ready_exists else "MISSING"), ("ready_file" if ready_exists else "gone"), ready_exists

    state_str = info.get("state")
    status_obj = info.get("status") or {}
    status_state = status_obj.get("state") if isinstance(status_obj, dict) else None
    cur_turn = info.get("turn") or 0
    pre_turn = w.get("pre_turn") or 0

    if state_str == "finished":
        ec = info.get("exit_code")
        return ("READY" if (ready_exists and ec == 0) else f"EXITED({ec})"), f"exit={ec}", ready_exists

    if status_state in ("blocked", "error"):
        return status_state.upper(), f"hc:{status_state}", ready_exists

    if ready_exists:
        if status_state != "working":
            return "READY", "ready_file", True
        age = time.time() - ready_file.stat().st_mtime
        if age >= 5.0:
            return "READY", "ready_file", True
        return "WORKING", "ready_settling", True

    if status_state in ("done", "idle") and cur_turn > pre_turn:
        return "IDLE_NO_READY", f"hc:{status_state}/turn={cur_turn}", False

    if cur_turn == pre_turn and status_state != "working":
        if screen_text is None:
            screen_text = hc_read(w["tid"], lines=40)
        fatal_err = detect_fatal_startup_error(screen_text)
        if fatal_err:
            return "FAILED_STARTUP", fatal_err[:60], False

    if status_state is not None:
        return status_state.upper(), f"hc:{status_state}", False

    if screen_text is None:
        screen_text = hc_read(w["tid"], lines=40)
    act, det = infer_screen_activity(w["runner"], screen_text)
    if act == "working":
        return "WORKING", det, False
    if act == "idle_prompt":
        return "IDLE_NO_READY", det, False
    if act == "error_prompt":
        return "ERROR_PROMPT", det, False
    return "LIVE", det, False


def check_settled(w: dict, batch_dir: Path) -> tuple[str | None, dict | None]:
    tid = w["tid"]
    info = hc_get(tid)
    ready_file = batch_dir / f"ready-{w['name']}-r{w['round']}"
    ready_exists = ready_file.is_file()

    if info is None:
        return ("READY" if ready_exists else "EXITED"), None

    state_str = info.get("state")
    status_obj = info.get("status") or {}
    status_state = status_obj.get("state") if isinstance(status_obj, dict) else None
    cur_turn = info.get("turn") or 0
    pre_turn = w.get("pre_turn") or 0

    if state_str == "finished":
        ec = info.get("exit_code")
        return ("READY" if (ready_exists and ec == 0) else f"EXITED({ec})"), info

    if status_state in ("blocked", "error"):
        return status_state.upper(), info

    if ready_exists:
        if status_state != "working":
            return "READY", info
        age = time.time() - ready_file.stat().st_mtime
        if age >= 5.0:
            return "READY", info

    # Note: Do NOT blindly promote hc `done`/`idle` to READY without ready_file.
    # Claude compaction/handoff turns set status_state=done with 0 deliverables;
    # let wait_single_worker's idle nudge + IDLE_NO_READY handle forgotten touches safely.

    return None, info


def _screen_observe_context(w: dict) -> dict[str, str]:
    """Identity already on the worker record. No extra I/O and no trust/nudge."""
    task = w.get("task")
    identity = w.get("identity")
    runner = str(w.get("runner") or getattr(task, "runner", "") or "")
    cli = runner.split(":", 1)[0] if runner else ""
    requested = str(w.get("requested_model") or "")
    if not requested and ":" in runner:
        requested = runner.split(":", 1)[1].strip()
    attempt_id = str(
        w.get("attempt_id")
        or getattr(identity, "attempt_id", "")
        or getattr(task, "attempt_id", "")
        or ""
    )
    run_id = str(
        w.get("run_id")
        or getattr(identity, "run_id", "")
        or getattr(task, "run_id", "")
        or ""
    )
    slot = str(w.get("name") or getattr(task, "name", "") or "")
    scope_id = str(w.get("scope_id") or getattr(task, "task_id", "") or "")
    return {
        "cli": cli,
        "slot": slot,
        "attempt_id": attempt_id,
        "run_id": run_id,
        "requested_model": requested,
        "scope_id": scope_id,
    }


def _observe_screen_tail(w: dict, text: str) -> None:
    """Side-channel one already-captured screen tail. Swallows every observer error."""
    if not isinstance(text, str) or not text:
        return
    try:
        from hflow import adapt_observer

        adapt_observer.get_global_observer().observe_text_chunk(
            text, source="screen", **_screen_observe_context(w),
        )
    except Exception:
        return


def _hc_wait_slice(tid: str, slice_sec: int, stop_event: threading.Event | None) -> None:
    """Wait on one hc terminal. A stop event caps the slice at 1s and kills the process group."""
    if stop_event is None:
        run_cmd([hc_bin(), "wait", tid, "--timeout", str(slice_sec), "--json"])
        return
    if stop_event.is_set():
        return
    capped = 1
    proc = subprocess.Popen(
        [hc_bin(), "wait", tid, "--timeout", str(capped), "--json"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + capped + 0.5
        while proc.poll() is None:
            if stop_event.is_set():
                _terminate_process_group(proc, signal.SIGTERM)
                return
            if time.monotonic() >= deadline:
                _terminate_process_group(proc, signal.SIGKILL)
                return
            if stop_event.wait(0.1):
                _terminate_process_group(proc, signal.SIGTERM)
                return
    finally:
        if proc.poll() is None:
            _terminate_process_group(proc, signal.SIGKILL)


def wait_single_worker(
    w: dict,
    batch_dir: Path,
    deadline: float,
    auto_trust: bool = True,
    auto_nudge: bool = True,
    idle_nudge_sec: int = DEFAULT_IDLE_NUDGE_SEC,
    idle_settle_sec: int = DEFAULT_IDLE_SETTLE_SEC,
    progress: dict | None = None,
    progress_lock: threading.Lock | None = None,
    stop_event: threading.Event | None = None,
) -> tuple[str, dict | None]:
    tid = w["tid"]
    wname = w["name"]
    runner = w["runner"]
    ready_file = batch_dir / f"ready-{wname}-r{w['round']}"

    start_ts = time.time()
    blocked_since: float | None = None
    trust_attempts = 0
    last_screen_poll = 0.0
    last_fatal_poll = 0.0
    fatal_hits = 0
    last_quota_poll = 0.0
    quota_hits = 0
    last_digest: str | None = None
    last_change_ts = start_ts
    idle_since: float | None = None
    no_turn_since: float | None = None
    seen_working = False
    nudge_sent = False
    nudge_ts = 0.0
    positive_idles = [v for v in (idle_nudge_sec, idle_settle_sec) if v > 0]
    min_positive_idle = min(positive_idles) if positive_idles else 20
    screen_poll_interval = min(4.0, max(0.2, float(min_positive_idle) / 2.0))

    def record_progress(state_label: str, detail: str, idle_secs: float = 0.0) -> None:
        if progress is None or progress_lock is None:
            return
        with progress_lock:
            progress[wname] = {
                "state": state_label,
                "detail": detail,
                "idle_secs": int(idle_secs),
                "nudged": nudge_sent,
            }

    # Only post-dispatch screen output may trigger quota detection. The dispatch prompt
    # echo (briefing/handoff prose often quotes quota wording) and the unchanged
    # pre-dispatch baseline screen are stripped before matching.
    pre_dispatch = w.get("pre_dispatch_screen")
    baseline_lines: list[str] | None = (
        pre_dispatch.splitlines() if isinstance(pre_dispatch, str) and pre_dispatch.strip() else None
    )
    prompt_blob: list[str] = []

    def quota_window(screen_text: str) -> str:
        if not prompt_blob:
            prompt_blob.append(_worker_prompt_echo_blob(w, batch_dir))
        return screen_quota_window(
            screen_text, baseline_lines=baseline_lines, prompt_blob=prompt_blob[0],
        )

    def remember_quota_baseline(screen_text: str) -> None:
        # Only a startup screen (no worker output yet) may become the dispatch baseline;
        # a screen that already carries output must never mask later CLI errors.
        nonlocal baseline_lines
        if baseline_lines is not None:
            return
        lines = [ln for ln in strip_ansi(screen_text).splitlines() if ln.strip()]
        if lines:
            baseline_lines = lines[-60:]

    while True:
        if stop_event is not None and stop_event.is_set():
            return "CANCELLED", None
        outcome, info = check_settled(w, batch_dir)
        cur_turn = (info or {}).get("turn") or 0
        pre_turn = w.get("pre_turn") or 0
        if outcome == "BLOCKED":
            record_progress("BLOCKED", "awaiting_confirm")
            if auto_trust and trust_attempts < 5:
                if maybe_auto_confirm_trust(tid, wname, auto_trust=True, stop_event=stop_event):
                    trust_attempts += 1
                    blocked_since = None
                    continue
            now = time.time()
            if blocked_since is None:
                blocked_since = now
                print(
                    f"[hflow] 提示: worker '{wname}' ({tid}) 处于非目录信任类的交互阻塞状态，请在 Herdr 中确认（最多等待 45s）。",
                    file=sys.stderr,
                    flush=True,
                )
            if now - blocked_since >= 45.0 or now >= deadline:
                return "BLOCKED", info
        elif outcome is not None:
            if (
                runner != "mock"
                and not ready_file.is_file()
                and (outcome == "ERROR" or outcome == "EXITED" or outcome.startswith("EXITED("))
            ):
                try:
                    settled_screen = hc_read(tid, lines=40)
                except Exception:
                    settled_screen = ""
                _observe_screen_tail(w, settled_screen)
                if settled_screen:
                    settled_window = quota_window(settled_screen)
                    if outcome == "ERROR":
                        settled_quota = detect_quota_exhausted_screen(settled_window)
                    else:
                        try:
                            from hflow.executor import HerdrFleetWorkerExecutor

                            settled_quota = HerdrFleetWorkerExecutor._detect_audit_quota(
                                settled_window, "", tail_lines=30, allow_top_clipped_fence=True,
                            )
                        except Exception:
                            from hflow import resources

                            settled_quota = resources.detect_quota_exhausted(settled_window, tail_lines=30)
                    if settled_quota:
                        redacted = _redact_v1_quota_text(settled_quota)
                        ts_label = time.strftime("%H:%M:%S")
                        print(
                            f"[hflow] [{ts_label}] QUOTA-EXHAUSTED worker '{wname}' ({tid}, {runner}) "
                            f"检测到额度耗尽 ({outcome}): {redacted}",
                            file=sys.stderr,
                            flush=True,
                        )
                        _record_v1_incident(
                            runner,
                            redacted,
                            source="quota_exhausted",
                            failure_domain="quota_exhausted",
                            telemetry_meta=w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None,
                        )
                        info_out = dict(info) if isinstance(info, dict) else {}
                        info_out["quota_error"] = redacted
                        info_out["failure_domain"] = "quota_exhausted"
                        info_out["settled_outcome"] = outcome
                        record_progress("QUOTA_EXHAUSTED", redacted[:80], 0.0)
                        return "QUOTA_EXHAUSTED", info_out
            record_progress(outcome, "settled")
            return outcome, info
        else:
            blocked_since = None
            now = time.time()
            status_obj = (info or {}).get("status") or {}
            status_state = status_obj.get("state") if isinstance(status_obj, dict) else None
            cached_screen: str | None = None

            # Screen-based activity tracking + deadlock breaker for:
            # (a) CLIs without hc status hooks (cursor-*, omp, grok: status_state is None)
            # (b) hc-hooked CLIs sitting in idle/done without ready_file (including post-turn
            #     forgotten `touch` or Claude compaction/handoff pauses)
            needs_screen_guard = (
                runner != "mock"
                and (
                    status_state is None
                    or status_state in ("idle", "done")
                )
            )

            if status_state == "working":
                quota_hits = 0
                idle_since = None
                no_turn_since = None
                seen_working = True
                last_change_ts = now
                record_progress("WORKING", f"hc:{status_state}")
            elif status_state is not None and not (
                needs_screen_guard and (idle_since is not None or nudge_sent)
            ):
                record_progress(status_state.upper(), f"hc:{status_state}")

            # Only check startup trust dialogs during the initial 45s grace period while not working
            if (
                auto_trust
                and trust_attempts < 5
                and runner != "mock"
                and (now - start_ts) <= 45.0
                and cur_turn == pre_turn
                and status_state != "working"
            ):
                if maybe_auto_confirm_trust(tid, wname, auto_trust=True, stop_event=stop_event):
                    trust_attempts += 1
                    last_change_ts = time.time()
                    continue

            # Fast quota exhaustion at startup (cur_turn == pre_turn) and mid-run (cur_turn > pre_turn).
            # Two consecutive hits are required; working status or a non-match resets the streak.
            if (
                (cur_turn == pre_turn or cur_turn > pre_turn)
                and runner != "mock"
                and status_state != "working"
                and not ready_file.is_file()
                and (now - last_quota_poll) >= 1.5
            ):
                last_quota_poll = now
                if cached_screen is None:
                    cached_screen = hc_read(tid, lines=40)
                    _observe_screen_tail(w, cached_screen)
                quota_err = detect_quota_exhausted_screen(quota_window(cached_screen))
                if quota_err:
                    quota_hits += 1
                    if quota_hits >= 2:
                        if ready_file.is_file():
                            return "READY", info
                        redacted = _redact_v1_quota_text(quota_err)
                        ts_label = time.strftime("%H:%M:%S")
                        print(
                            f"[hflow] [{ts_label}] QUOTA-EXHAUSTED worker '{wname}' ({tid}, {runner}) "
                            f"检测到额度耗尽: {redacted}",
                            file=sys.stderr,
                            flush=True,
                        )
                        _record_v1_incident(
                            runner,
                            redacted,
                            source="quota_exhausted",
                            failure_domain="quota_exhausted",
                            telemetry_meta=w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None,
                        )
                        info_out = dict(info) if isinstance(info, dict) else {}
                        info_out["quota_error"] = redacted
                        info_out["failure_domain"] = "quota_exhausted"
                        record_progress("QUOTA_EXHAUSTED", redacted[:80], 0.0)
                        return "QUOTA_EXHAUSTED", info_out
                else:
                    quota_hits = 0
                    if cur_turn == pre_turn:
                        remember_quota_baseline(cached_screen)

            # Fail-Fast startup fatal error detection (applies to ALL runners while still at pre_turn)
            if (
                cur_turn == pre_turn
                and status_state != "working"
                and not ready_file.is_file()
                and (now - last_fatal_poll) >= 1.5
            ):
                last_fatal_poll = now
                if cached_screen is None:
                    cached_screen = hc_read(tid, lines=40)
                    _observe_screen_tail(w, cached_screen)
                fatal_err = detect_fatal_startup_error(cached_screen)
                if fatal_err:
                    fatal_hits += 1
                    record_progress("FAILED_STARTUP", fatal_err[:80], 0.0)
                    if fatal_hits >= 2:
                        if ready_file.is_file():
                            return "READY", info
                        ts_label = time.strftime("%H:%M:%S")
                        print(
                            f"[hflow] [{ts_label}] FAIL-FAST worker '{wname}' ({tid}, {runner}) "
                            f"启动致命错误: {fatal_err}",
                            file=sys.stderr,
                            flush=True,
                        )
                        _record_v1_incident(
                            runner,
                            fatal_err,
                            source="failed_startup",
                            telemetry_meta=w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None,
                        )
                        return "FAILED_STARTUP", info
                else:
                    fatal_hits = 0

            if needs_screen_guard and (now - last_screen_poll) >= screen_poll_interval:
                last_screen_poll = now
                if cached_screen is not None:
                    screen = cached_screen
                else:
                    screen = hc_read(tid, lines=40)
                    _observe_screen_tail(w, screen)
                act, det = infer_screen_activity(runner, screen)
                if status_state == "done" and act != "error_prompt":
                    act, det = "idle_prompt", f"hc:{status_state}/turn={cur_turn}"
                elif status_state == "idle" and act == "unknown":
                    act, det = "idle_prompt", f"hc:{status_state}/turn={cur_turn}"
                dig = screen_digest(screen)
                screen_changed = last_digest is not None and dig != last_digest
                if last_digest is None or dig != last_digest:
                    last_digest = dig
                    last_change_ts = now
                    if act == "working":
                        idle_since = None

                if act == "working":
                    quota_hits = 0
                    idle_since = None
                    no_turn_since = None
                    seen_working = True
                    last_change_ts = now
                    record_progress("WORKING", det, 0.0)
                elif act in ("idle_prompt", "error_prompt"):
                    if idle_since is None:
                        idle_since = now
                    idle_secs = now - idle_since
                    static_secs = now - last_change_ts
                    record_progress(
                        "ERROR_PROMPT" if act == "error_prompt" else "IDLE_NO_READY",
                        det,
                        idle_secs,
                    )

                    startup_grace = 0.0 if cur_turn > pre_turn else min(20.0, float(min_positive_idle))
                    if (now - start_ts) >= startup_grace:
                        if (
                            act == "error_prompt"
                            and idle_secs >= min(20.0, float(min_positive_idle))
                            and static_secs >= min(15.0, float(min_positive_idle))
                        ):
                            if ready_file.is_file():
                                return "READY", info
                            _record_v1_incident(
                                runner,
                                screen or "ERROR",
                                source="error_prompt",
                                telemetry_meta=w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None,
                            )
                            return "ERROR", info

                        if (
                            act == "idle_prompt"
                            and auto_nudge
                            and not nudge_sent
                            and idle_nudge_sec > 0
                            and idle_secs >= idle_nudge_sec
                            and static_secs >= idle_nudge_sec
                        ):
                            if ready_file.is_file():
                                return "READY", info
                            nudge_msg = (
                                "你当前已停在空闲提示符，但尚未生成完成标记文件。"
                                "如果你刚经历上下文压缩/交接摘要或尚未写出交付文件，请先立即完成全部交付文件写入与本地自检；"
                                f'全部完成后立即执行: touch "{ready_file}" 。'
                            )
                            sres = run_cmd([hc_bin(), "send", tid, nudge_msg])
                            nudge_sent = True
                            nudge_ts = now
                            idle_since = None
                            last_change_ts = now
                            ts_label = time.strftime("%H:%M:%S")
                            if sres.returncode == 0:
                                print(
                                    f"[hflow] [{ts_label}] 自动催办 worker '{wname}' ({tid}): "
                                    f"已在提示符静默 {int(idle_secs)}s 且未见 ready 文件，已发送 1 次 touch 提醒。",
                                    file=sys.stderr,
                                    flush=True,
                                )
                            else:
                                print(
                                    f"[hflow] [{ts_label}] 警告: 向空闲 worker '{wname}' ({tid}) 发送催办失败: {sres.stderr.strip()}",
                                    file=sys.stderr,
                                    flush=True,
                                )
                            record_progress("NUDGED", "awaiting_ready", 0.0)
                        elif idle_settle_sec > 0:
                            can_settle_after_nudge = (
                                nudge_sent
                                and (now - nudge_ts) >= min(15.0, float(idle_settle_sec))
                                and idle_secs >= idle_settle_sec
                                and static_secs >= idle_settle_sec
                            )
                            can_settle_no_nudge = (
                                (not auto_nudge or idle_nudge_sec <= 0)
                                and idle_secs >= idle_settle_sec
                                and static_secs >= idle_settle_sec
                            )
                            if can_settle_after_nudge or can_settle_no_nudge:
                                if ready_file.is_file():
                                    return "READY", info
                                idle_summary = (
                                    f"IDLE_NO_READY: worker idle without ready file "
                                    f"(state={status_state or 'idle'}, nudged={bool(nudge_sent)}, "
                                    f"idle={int(idle_secs)}s, static={int(static_secs)}s)"
                                )
                                _record_v1_incident(
                                    runner,
                                    idle_summary,
                                    source="idle_no_ready",
                                    failure_domain="compaction_stall",
                                    telemetry_meta=w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None,
                                )
                                return "IDLE_NO_READY", info
                else:
                    # Unknown/mid-output (e.g. silent shell build running): never false-trigger idle
                    # or startup stall once a turn/working state has started. A turn that never starts,
                    # with a static screen and no working marker, is parked on the splash screen.
                    idle_since = None
                    if (
                        not seen_working
                        and cur_turn == pre_turn
                        and status_state != "working"
                        and bool((screen or "").strip())
                        and not ready_file.is_file()
                    ):
                        if no_turn_since is None or screen_changed:
                            no_turn_since = now
                        stalled_for = now - no_turn_since
                        record_progress("STARTUP_NO_TURN", det, stalled_for)
                        if stalled_for >= STARTUP_NO_TURN_SEC:
                            if ready_file.is_file():
                                return "READY", info
                            detail = (
                                f"turn still {cur_turn} with no working marker "
                                f"for {int(stalled_for)}s"
                            )
                            ts_label = time.strftime("%H:%M:%S")
                            print(
                                f"[hflow] [{ts_label}] FAIL-FAST worker '{wname}' ({tid}, {runner}) "
                                f"启动后无回合: {detail}",
                                file=sys.stderr,
                                flush=True,
                            )
                            _record_v1_incident(
                                runner,
                                detail,
                                source="failed_startup",
                                telemetry_meta=w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None,
                            )
                            info_out = dict(info) if isinstance(info, dict) else {}
                            info_out["startup_error"] = detail
                            return "FAILED_STARTUP", info_out
                    else:
                        no_turn_since = None
                        record_progress("LIVE", det, 0.0)

        remaining = deadline - time.time()
        if remaining <= 0:
            return "TIMEOUT", info
        if stop_event is not None and stop_event.is_set():
            return "CANCELLED", None
        if runner == "mock":
            wait_dur = min(0.4, remaining)
            if stop_event is not None:
                stop_event.wait(wait_dur)
            else:
                time.sleep(wait_dur)
        else:
            status_obj = (info or {}).get("status") or {}
            status_state = status_obj.get("state") if isinstance(status_obj, dict) else None
            if status_state is not None and status_state not in ("idle", "done"):
                slice_cap = 2 if (stop_event is not None or cur_turn == pre_turn) else 3
                slice_sec = max(1, min(slice_cap, int(remaining)))
                _hc_wait_slice(tid, slice_sec, stop_event)
            else:
                base_sleep = 1.5 if cur_turn == pre_turn else 2.0
                wait_dur = min(base_sleep, screen_poll_interval, remaining)
                if stop_event is not None:
                    stop_event.wait(wait_dur)
                else:
                    time.sleep(wait_dur)


def run_batch_verify(repo_root: str, verify_cmd: str) -> int:
    """Execute batch-level verification command in repo_root and print structured summary."""
    t0 = time.time()
    res = run_cmd(["/bin/sh", "-c", verify_cmd], cwd=repo_root)
    dur = time.time() - t0
    combined = ((res.stdout or "") + ("\n" + res.stderr if res.stderr else "")).strip()
    tail_lines = combined.splitlines()[-40:] if combined else []
    status_label = "PASS" if res.returncode == 0 else "FAIL"
    print("=== BATCH VERIFY ===")
    print(f"CMD:  {verify_cmd}")
    print(f"EXIT: {res.returncode} ({status_label}, {dur:.1f}s)")
    if tail_lines:
        print("Output tail:")
        for ln in tail_lines:
            print(f"  | {ln}")
    print("====================")
    return res.returncode


def print_review_report(
    state: dict,
    target_names: set[str] | None = None,
    outcomes: dict | None = None,
    last_progress: dict | None = None,
    still_running_names: set[str] | None = None,
) -> int:
    repo_root = state["repo_root"]
    base_sha = state["base_sha"]
    batch_id = state["batch_id"]
    isolation = state.get("isolation", "worktree")
    batch_dir = state_root_for_repo(repo_root) / batch_id
    has_issue = False
    still_running = still_running_names or set()

    print(f"=== HFLOW REVIEW REPORT (batch={batch_id}, isolation={isolation}) ===")
    for w in state["workers"]:
        if target_names is not None and w["name"] not in target_names:
            continue
        if w["name"] in still_running:
            continue
        outcome = (outcomes or {}).get(w["name"])
        if not outcome:
            st, _ = check_settled(w, batch_dir)
            outcome = st or "WORKING"
        if outcome not in ("READY", "OK"):
            has_issue = True

        wt = w["worktree"]
        owned_paths = w.get("owned_paths") or []
        screen = hc_read(w["tid"], lines=60)
        tail_lines = [ln for ln in screen.splitlines() if ln.strip()][-35:]
        lp = (last_progress or {}).get(w["name"]) or {}
        extra_note = ""
        if outcome in ("TIMEOUT", "IDLE_NO_READY", "ERROR", "FAILED_STARTUP", "QUOTA_EXHAUSTED") and lp:
            extra_note = f"  LAST={lp.get('state')}:{lp.get('detail')}"

        print("------------------------------------------------------------")
        print(
            f"WORKER={w['name']}  RUNNER={w['runner']}  ROUND={w['round']}  "
            f"STATUS={outcome}{extra_note}  ISOLATION={isolation}"
        )
        if outcome == "FAILED_STARTUP":
            print(
                f"  [提示] 该 worker 启动阶段出现致命错误，已触发 Fail-Fast 提前收口；"
                f"可执行 hflow retry --wait -j {w['name']} <runner> 快速更换 runner 重跑。"
            )
        elif outcome == "QUOTA_EXHAUSTED":
            print(
                "  [提示] 该 worker 检测到额度耗尽，自动补位未完成或已达上限；"
                "可执行 hflow retry --wait -j "
                f"{w['name']} <runner> 换一个健康 runner 重跑。"
            )
        elif outcome == "IDLE_NO_READY":
            print(
                "  [提示] 该 worker 已回到空闲提示符且经自动催办仍未生成 ready 文件；"
                "请检查下方终端输出与变更文件（若已实质完成可直接验收，否则执行 hflow fix）。"
            )
        if isolation == "shared":
            paths_label = ",".join(owned_paths) if owned_paths else "(all)"
            print(f"TERMINAL={w['tid']}  PATHS={paths_label}")
            print(f"WORKDIR={wt}")
            st_res = run_cmd(scoped_git_args(["git", "status", "-s"], owned_paths), cwd=wt)
            dirty = st_res.stdout.strip() or "(无改动)"
            diff_res = run_cmd(
                scoped_git_args(["git", "diff", "--stat", "HEAD"], owned_paths), cwd=wt
            )
            diff_stat = diff_res.stdout.strip() or "(已跟踪文件无 diff)"
            print("Working tree status (scoped):")
            for ln in dirty.splitlines():
                print(f"  {ln}")
            print("Diff stat vs HEAD (scoped):")
            for ln in diff_stat.splitlines():
                print(f"  {ln}")
        else:
            print(f"TERMINAL={w['tid']}  BRANCH={w['branch']}")
            print(f"WORKTREE={wt}")
            commits_res = run_cmd(["git", "log", "--oneline", f"{base_sha}..HEAD"], cwd=wt)
            commits = commits_res.stdout.strip() or "(无新 commit)"
            st_res = run_cmd(["git", "status", "-s"], cwd=wt)
            dirty = st_res.stdout.strip() or "(干净)"
            diff_res = run_cmd(["git", "diff", "--stat", base_sha], cwd=wt)
            diff_stat = diff_res.stdout.strip() or "(与基准无差异)"
            print("Commits:")
            for ln in commits.splitlines():
                print(f"  {ln}")
            print("Working tree status:")
            for ln in dirty.splitlines():
                print(f"  {ln}")
            print("Diff stat vs base:")
            for ln in diff_stat.splitlines():
                print(f"  {ln}")

        print("Terminal tail:")
        for ln in tail_lines:
            print(f"  | {ln}")

    if still_running:
        print("------------------------------------------------------------")
        print(f"STILL RUNNING (--any mode): {', '.join(sorted(still_running))}")

    out_of_scope = detect_shared_out_of_scope(state)
    if out_of_scope:
        print("------------------------------------------------------------")
        print("=== OUT-OF-SCOPE / UNOWNED CHANGES (shared) ===")
        for fp in out_of_scope:
            print(f"  [WARN] {fp}  (不在本批任何 worker 的 --paths 声明范围内)")

    print("============================================================")
    return 1 if has_issue else 0


def select_v1_failover_runner(
    failed_runner: str,
    *,
    tried_runners=(),
    tried_buckets=(),
    failed_bucket: str | None = None,
    available_check=None,
    health_check=None,
) -> str | None:
    """Pick an installed, healthy replacement, preferring a different quota bucket and the same tier."""
    from hflow import resources

    ledger = _v1_existing_ledger() if health_check is None else None
    stack = None
    if available_check is None:
        try:
            from hflow import model_stack

            stack = model_stack.ModelStack()
        except Exception:
            stack = None
    now = time.time()

    candidates: list[str] = []
    for runner in RUNNERS:
        if runner == "mock":
            continue
        try:
            if available_check is not None:
                installed = bool(available_check(runner))
            else:
                installed = bool(shutil.which(runner_bin(runner)))
        except Exception:
            installed = False
        if not installed:
            continue
        if stack is not None:
            try:
                rid = resources._runner_id(runner)
                executor = stack.runner_executor(rid)
                if executor is not None and not executor[1].get("enabled", True):
                    continue
            except Exception:
                pass
        if health_check is not None:
            try:
                if not health_check(runner):
                    continue
            except Exception:
                continue
        elif ledger is not None:
            try:
                rid = resources._runner_id(runner)
                recorded = ledger.get_runner_health(rid, host_id="local")
                if recorded is not None and not recorded.is_usable(now=now):
                    if recorded.retry_after > 0 and now >= recorded.retry_after:
                        # Backoff expired: re-probe live when available_check is not mocked.
                        if available_check is None:
                            reprobed = resources.ResourceManager(ledger).probe_runner_health(rid, force=True)
                            if not reprobed.is_usable(now=now):
                                continue
                    else:
                        continue
            except Exception:
                pass
        candidates.append(runner)
    if not candidates:
        return None
    ranked = resources.rank_failover_candidates(
        failed_runner,
        candidates,
        tried_runners=tried_runners,
        tried_buckets=tried_buckets,
        failed_bucket=failed_bucket,
    )
    return ranked[0] if ranked else None


def _load_worker_prompt_text(w: dict, batch_dir: Path) -> str:
    paths: list[Path] = []
    raw = w.get("prompt_file")
    if raw:
        paths.append(Path(raw))
    paths.append(batch_dir / f"prompt-{w.get('name', '')}.md")
    for path in paths:
        try:
            if path.is_file():
                return path.read_text(encoding="utf-8")
        except OSError:
            continue
    return ""


def _record_quota_runtime_failure(
    runner: str,
    text: str,
    *,
    telemetry_meta: dict[str, str] | None = None,
) -> None:
    """Best-effort ResourceManager backoff for a quota-exhausted v1 runner."""
    try:
        from hflow import resources

        ledger = _v1_existing_ledger()
        if ledger is None:
            return
        kwargs: dict[str, Any] = {}
        if isinstance(telemetry_meta, dict) and telemetry_meta.get("cli"):
            kwargs["binary"] = str(telemetry_meta.get("binary") or telemetry_meta.get("cli") or "")
            kwargs["model_id"] = str(telemetry_meta.get("model_id") or "")
            if telemetry_meta.get("policy"):
                kwargs["policy"] = str(telemetry_meta.get("policy") or "")
        resources.ResourceManager(ledger).record_runtime_failure(
            runner, text or "quota_exhausted", **kwargs,
        )
    except Exception:
        pass


def _failover_quota_exhausted_worker(
    *,
    repo_root: str,
    batch_id: str,
    batch_dir: Path,
    state: dict,
    w: dict,
    info: dict | None,
    isolation: str,
    auto_trust: bool,
    tried_runners: list[str],
    tried_buckets: list[str],
    duration_secs: float,
) -> str | None:
    """Close the exhausted worker and spawn a replacement on the same worktree/branch.

    Returns the new runner name, or None when no healthy replacement can be launched.
    """
    from hflow import resources

    wname = w.get("name") or ""
    old_runner = w.get("runner") or ""
    quota_err = ""
    if isinstance(info, dict):
        quota_err = str(info.get("quota_error") or "")
    old_meta = w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None
    _record_quota_runtime_failure(old_runner, quota_err or "quota_exhausted", telemetry_meta=old_meta)
    if old_runner and old_runner not in tried_runners:
        tried_runners.append(old_runner)
    bucket = str((old_meta or {}).get("quota_bucket") or "").strip()
    if not bucket:
        try:
            bucket = resources.runner_quota_bucket(old_runner)
        except Exception:
            bucket = ""
    if bucket and bucket not in tried_buckets:
        tried_buckets.append(bucket)
    w["tried_runners"] = list(dict.fromkeys(tried_runners))
    w["tried_buckets"] = list(dict.fromkeys(tried_buckets))

    new_runner = select_v1_failover_runner(
        old_runner,
        tried_runners=tuple(tried_runners),
        tried_buckets=tuple(tried_buckets),
        failed_bucket=bucket,
    )
    ts_label = time.strftime("%H:%M:%S")
    if not new_runner or new_runner == old_runner:
        save_state(repo_root, batch_id, state)
        print(
            f"[hflow] [{ts_label}] worker '{wname}' ({old_runner}) 额度耗尽，没有其它健康 runner 可补位。",
            file=sys.stderr,
            flush=True,
        )
        return None

    original = _load_worker_prompt_text(w, batch_dir)
    next_round = int(w.get("round") or 1) + 1
    quota_note = _redact_v1_quota_text(quota_err, fallback="quota exhausted")
    handoff = (
        f"[Quota Failover Handoff] Previous runner '{old_runner}' exhausted quota: {quota_note}.\n"
        "Continue the same task in the existing worktree and branch. Do not discard partial work.\n\n"
        f"{original}"
    )
    handoff_path = batch_dir / f"prompt-{wname}-failover-r{next_round}.md"
    ready_file = batch_dir / f"ready-{wname}-r{next_round}"
    try:
        handoff_path.write_text(handoff, encoding="utf-8")
        if ready_file.exists():
            ready_file.unlink()
        if close_worker_window_and_terminal(state, w) is False:
            save_state(repo_root, batch_id, state)
            print(
                f"[hflow] [{ts_label}] 警告: worker '{wname}' 旧终端未能安全停止，中止自动补位以避免并发写入。",
                file=sys.stderr,
                flush=True,
            )
            return None
        meta = launch_hc_worker(
            {
                "name": wname,
                "runner": new_runner,
                "prompt_file": str(handoff_path),
                "owned_paths": list(w.get("owned_paths") or []),
                "branch": w.get("branch"),
                "worktree": w.get("worktree"),
            },
            batch_id,
            batch_dir,
            handoff,
            ready_file,
            isolation,
            auto_trust,
        )
    except Exception as exc:
        save_state(repo_root, batch_id, state)
        print(
            f"[hflow] [{ts_label}] 警告: worker '{wname}' 额度耗尽后补位失败: {exc}",
            file=sys.stderr,
            flush=True,
        )
        return None

    old_telemetry_meta = w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None
    w["runner"] = new_runner
    w["tid"] = meta["tid"]
    w["hc_name"] = meta["hc_name"]
    w["prompt_file"] = str(handoff_path)
    w["round"] = next_round
    w["pre_turn"] = meta["pre_turn"]
    w["telemetry_meta"] = meta.get("telemetry_meta")
    w["pane_id"] = None
    w["tab_id"] = None
    if new_runner not in tried_runners:
        tried_runners.append(new_runner)
    w["failover_count"] = max(0, int(w.get("failover_count") or 0)) + 1
    w["tried_runners"] = list(dict.fromkeys(tried_runners))
    w["tried_buckets"] = list(dict.fromkeys(tried_buckets))
    place_worker_windows(state, [w], is_retry=True)
    save_state(repo_root, batch_id, state)
    _publish_batch_viz(repo_root, batch_id, no_viz=state.get("no_viz", False))
    _record_v1_telemetry(
        old_runner,
        ok=False,
        outcome="QUOTA_EXHAUSTED",
        duration_secs=duration_secs,
        scope_id=batch_id,
        telemetry_meta=old_telemetry_meta,
    )
    print(
        f"[hflow] [{ts_label}] 额度耗尽自动补位: worker '{wname}' ({old_runner}) -> ({new_runner})",
        file=sys.stderr,
        flush=True,
    )
    return new_runner


def wait_batch(
    repo_root: str,
    batch_id: str,
    timeout: int,
    target_names: set[str] | None = None,
    auto_trust: bool | None = None,
    heartbeat_sec: int = DEFAULT_HEARTBEAT_SEC,
    auto_nudge: bool = True,
    idle_nudge_sec: int = DEFAULT_IDLE_NUDGE_SEC,
    idle_settle_sec: int = DEFAULT_IDLE_SETTLE_SEC,
    wait_any: bool = False,
    verify_cmd: str | None = None,
    skip_verify: bool = False,
    auto_failover: bool = True,
    max_failovers: int = 2,
) -> int:
    _, state = load_state(repo_root, batch_id)
    batch_dir = state_root_for_repo(repo_root) / batch_id
    isolation = state.get("isolation", "worktree")
    start_ts = time.time()
    deadline = start_ts + timeout
    targets = [w for w in state["workers"] if target_names is None or w["name"] in target_names]
    if not targets:
        die(f"批次 '{batch_id}' 中未匹配到要等待的 worker: {sorted(target_names or [])}")
    target_by_name = {w["name"]: w for w in targets}
    effective_auto_trust = state.get("auto_trust", True) if auto_trust is None else auto_trust
    outcomes: dict[str, str] = {}
    progress: dict[str, dict] = {}
    progress_lock = threading.Lock()
    stop_event = threading.Event()
    last_heartbeat = start_ts
    max_failovers = max(0, int(max_failovers))
    failover_counts: dict[str, int] = {
        w["name"]: max(0, int(w.get("failover_count") or 0)) for w in targets
    }
    tried_runners: dict[str, list[str]] = {
        w["name"]: list(w.get("tried_runners") or []) for w in targets
    }
    tried_buckets: dict[str, list[str]] = {
        w["name"]: list(w.get("tried_buckets") or []) for w in targets
    }

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(targets)))
    try:
        futs = {
            pool.submit(
                wait_single_worker,
                w,
                batch_dir,
                deadline,
                effective_auto_trust,
                auto_nudge,
                idle_nudge_sec,
                idle_settle_sec,
                progress,
                progress_lock,
                stop_event,
            ): w["name"]
            for w in targets
        }
        pending = set(futs.keys())
        while pending:
            done_set, pending = concurrent.futures.wait(
                pending, timeout=1.0, return_when=concurrent.futures.FIRST_COMPLETED
            )
            now = time.time()
            for fut in done_set:
                wname = futs[fut]
                outcome, info = fut.result()
                w = target_by_name[wname]
                if outcome == "QUOTA_EXHAUSTED" and auto_failover:
                    requeue_worker = False
                    try:
                        lock_ctx = _batch_state_lock(repo_root, batch_id)
                    except (OSError, RuntimeError) as exc:
                        print(
                            f"[hflow] 警告: worker '{wname}' 无法获取故障转移状态锁，中止自动补位: {exc}",
                            file=sys.stderr,
                            flush=True,
                        )
                        lock_ctx = None
                    if lock_ctx is not None:
                        try:
                            with lock_ctx:
                                try:
                                    _, fresh_state = load_state(repo_root, batch_id)
                                except SystemExit:
                                    fresh_state = state
                                fresh_w = next(
                                    (item for item in fresh_state.get("workers", []) if item.get("name") == wname),
                                    None,
                                )
                                if fresh_w is not None and (
                                    fresh_w.get("round") != w.get("round")
                                    or fresh_w.get("tid") != w.get("tid")
                                ):
                                    # An overlapping wait_batch already replaced this worker; adopt it instead of duplicating.
                                    w.update(fresh_w)
                                    state["workers"] = [
                                        w if item.get("name") == wname else item for item in fresh_state.get("workers", [])
                                    ]
                                    failover_counts[wname] = max(0, int(w.get("failover_count") or 0))
                                    tried_runners[wname] = list(w.get("tried_runners") or [])
                                    tried_buckets[wname] = list(w.get("tried_buckets") or [])
                                    requeue_worker = True
                                else:
                                    active_state = fresh_state if fresh_w is not None else state
                                    active_w = fresh_w if fresh_w is not None else w
                                    persisted_count = max(
                                        failover_counts.get(wname, 0),
                                        int(active_w.get("failover_count") or 0),
                                    )
                                    failover_counts[wname] = persisted_count
                                    merged_runners = list(
                                        dict.fromkeys([*list(active_w.get("tried_runners") or []), *tried_runners.get(wname, [])])
                                    )
                                    merged_buckets = list(
                                        dict.fromkeys([*list(active_w.get("tried_buckets") or []), *tried_buckets.get(wname, [])])
                                    )
                                    tried_runners[wname] = merged_runners
                                    tried_buckets[wname] = merged_buckets
                                    if persisted_count < max_failovers:
                                        replaced = _failover_quota_exhausted_worker(
                                            repo_root=repo_root,
                                            batch_id=batch_id,
                                            batch_dir=batch_dir,
                                            state=active_state,
                                            w=active_w,
                                            info=info if isinstance(info, dict) else None,
                                            isolation=isolation,
                                            auto_trust=bool(effective_auto_trust),
                                            tried_runners=tried_runners[wname],
                                            tried_buckets=tried_buckets[wname],
                                            duration_secs=max(0.0, now - start_ts),
                                        )
                                        if replaced:
                                            w.update(active_w)
                                            state["workers"] = [
                                                w if item.get("name") == wname else item
                                                for item in active_state.get("workers", [])
                                            ]
                                            failover_counts[wname] = max(
                                                persisted_count + 1,
                                                int(w.get("failover_count") or 0),
                                            )
                                            requeue_worker = True
                        except (OSError, RuntimeError) as exc:
                            print(
                                f"[hflow] 警告: worker '{wname}' 无法获取故障转移状态锁，中止自动补位: {exc}",
                                file=sys.stderr,
                                flush=True,
                            )
                    if requeue_worker:
                        with progress_lock:
                            progress.pop(wname, None)
                        new_fut = pool.submit(
                            wait_single_worker,
                            w,
                            batch_dir,
                            deadline,
                            effective_auto_trust,
                            auto_nudge,
                            idle_nudge_sec,
                            idle_settle_sec,
                            progress,
                            progress_lock,
                            stop_event,
                        )
                        futs[new_fut] = wname
                        pending.add(new_fut)
                        continue
                outcomes[wname] = outcome
                _publish_batch_viz(repo_root, batch_id, no_viz=state.get("no_viz", False))
                chg = scoped_dirty_count(w, isolation, repo_root)
                ts_label = time.strftime("%H:%M:%S")
                elapsed = int(now - start_ts)
                print(
                    f"[hflow] [{ts_label}] SETTLED {wname} [{w['runner']}:{w['tid']}] -> "
                    f"{outcome} (changed={chg}, {len(outcomes)}/{len(targets)} done, {elapsed}s)",
                    file=sys.stderr,
                    flush=True,
                )
                _record_v1_telemetry(
                    w["runner"],
                    ok=outcome in ("READY", "OK"),
                    outcome=outcome,
                    duration_secs=max(0.0, now - start_ts),
                    scope_id=batch_id,
                    telemetry_meta=w.get("telemetry_meta") if isinstance(w.get("telemetry_meta"), dict) else None,
                )

            if wait_any and outcomes:
                stop_event.set()
                break

            if pending and heartbeat_sec > 0 and (now - last_heartbeat) >= heartbeat_sec:
                last_heartbeat = now
                ts_label = time.strftime("%H:%M:%S")
                elapsed = int(now - start_ts)
                rem = max(0, int(deadline - now))
                parts = []
                with progress_lock:
                    snap = dict(progress)
                for fut in pending:
                    wname = futs[fut]
                    w = target_by_name[wname]
                    pinfo = snap.get(wname) or {"state": "LIVE", "detail": "starting", "idle_secs": 0}
                    chg = scoped_dirty_count(w, isolation, repo_root)
                    idle_tag = f", idle={pinfo['idle_secs']}s" if pinfo.get("idle_secs") else ""
                    parts.append(
                        f"{wname}[{w['runner']}:{w['tid']}]={pinfo['state']}({pinfo['detail']}, changed={chg}{idle_tag})"
                    )
                print(
                    f"[hflow] [{ts_label}] 等待中 ({len(outcomes)}/{len(targets)} done, "
                    f"已等待 {elapsed}s, 剩余 {rem}s): {'; '.join(parts)}",
                    file=sys.stderr,
                    flush=True,
                )
    finally:
        stop_event.set()
        pool.shutdown(wait=not wait_any, cancel_futures=True)
        _publish_batch_viz(repo_root, batch_id, no_viz=state.get("no_viz", False))

    with progress_lock:
        last_progress = dict(progress)
    still_running = (
        {w["name"] for w in targets if w["name"] not in outcomes} if wait_any else set()
    )
    report_rc = print_review_report(
        state,
        target_names=target_names,
        outcomes=outcomes,
        last_progress=last_progress,
        still_running_names=still_running,
    )

    eff_verify = None if skip_verify else (verify_cmd if verify_cmd is not None else state.get("verify_cmd"))
    final_rc = report_rc
    if eff_verify and not wait_any:
        if report_rc == 0:
            vrc = run_batch_verify(repo_root, eff_verify)
            final_rc = 0 if vrc == 0 else 1
        else:
            print(
                "[hflow] 提示: 存在未正常就绪的 worker，已跳过 --verify 自动验证。",
                file=sys.stderr,
            )
    if not wait_any:
        try:
            ledger = _v1_existing_ledger()
            if ledger is not None:
                from hflow import evolve_loop

                evolve_loop.maybe_run_post_run_review(
                    ledger,
                    batch_id=batch_id,
                    repo_path=repo_root,
                    formation="v1_batch",
                    terminal_status="completed" if final_rc == 0 else "failed",
                    stderr_fn=lambda msg: print(msg, file=sys.stderr, flush=True),
                )
        except Exception:
            pass
        try:
            from hflow import notify_sound

            notify_sound.maybe_play_completion_sound(
                batch_id=batch_id,
                origin="v1_batch",
                terminal_status="completed" if final_rc == 0 else "failed",
                stderr_fn=lambda msg: print(msg, file=sys.stderr, flush=True),
            )
        except Exception:
            pass
    return final_rc


def cmd_cursor_models(args) -> int:
    cbin = shutil.which("cursor-agent") or str(Path.home() / ".local" / "bin" / "cursor-agent")
    try:
        exists = Path(cbin).exists()
    except PermissionError as exc:
        die(f"权限受限，无法访问 {cbin}（{exc}）。请放开沙箱后重试 hflow。")
    if not exists:
        die(f"未找到 cursor-agent: {cbin}")
    res = run_cmd([cbin, "--list-models"])
    if res.returncode != 0:
        die(f"执行 cursor-agent --list-models 失败: {res.stderr.strip() or res.stdout.strip()}")
    lines = res.stdout.splitlines()
    if args.filter:
        kw = args.filter.lower()
        matched = [ln for ln in lines if kw in ln.lower()]
        if not matched:
            print(f"(未找到包含 '{args.filter}' 的 Cursor 模型)")
            return 0
        print("\n".join(matched))
    else:
        print(res.stdout, end="")
    return 0


def _probe_cli_flags(binary: str, req_flags: tuple[str, ...]) -> tuple[str, bool, list[str], str]:
    path = shutil.which(binary)
    if not path:
        return binary, False, list(req_flags), "未安装"
    r = run_cmd([path, "--help"])
    help_text = (r.stdout or "") + "\n" + (r.stderr or "")
    missing = [fl for fl in req_flags if fl not in help_text]
    return binary, (len(missing) == 0), missing, path


def cmd_doctor(args) -> int:
    from hflow import selftest
    from hflow.contracts import default_ledger_path
    from hflow.ledger import Ledger

    ledger = Ledger() if default_ledger_path().is_file() else None
    checks = selftest.run_l2_probes(ledger=ledger, record_incidents=ledger is not None)
    counts = {"PASS": 0, "WARN": 0, "FAIL": 0, "SKIP": 0}
    live_hf = 0
    finished_hc = None
    for chk in checks:
        counts[chk.status] = counts.get(chk.status, 0) + 1
        if chk.id == "l2.core.hc" and "live_hf_terminals=" in chk.detail:
            try:
                live_hf = int(chk.detail.split("live_hf_terminals=", 1)[1].split()[0])
            except ValueError:
                pass
        if chk.id == "l2.core.shell_hygiene":
            match = re.search(r"(?<!\S)finished_hc=([0-9]+)(?!\S)", chk.detail)
            if match:
                finished_hc = int(match.group(1))
    ok = counts["FAIL"] == 0
    if getattr(args, "json", False):
        report = {
            "ok": ok,
            "counts": counts,
            "live_hf_terminals": live_hf,
            "checks": [c.to_dict() for c in checks],
        }
        if finished_hc is not None:
            report["finished_hc_terminals"] = finished_hc
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(selftest.format_doctor_report(checks))
    return 0 if ok else 1


def cmd_status(args) -> int:
    caller_tid = os.environ.get("HC_TERMINAL_ID")
    print(f"HC_TERMINAL_ID={caller_tid or '(unset)'}")
    print(f"HFLOW_WORKER={os.environ.get('HFLOW_WORKER') or '0'}")
    if caller_tid:
        info = hc_get(caller_tid)
        if info:
            print(f"Caller cwd={info.get('cwd')} state={info.get('state')}")

    ls_data = herdr_app_ls()
    if ls_data is None:
        print("Herdr.app: 未连接（窗口未打开或无权限）")
    else:
        loc = find_terminal_in_ls(ls_data, caller_tid)
        if loc:
            print(
                f"Herdr.app: 已连接 space={loc['space_name']}({loc['space_id']}) "
                f"tab={loc['tab_name']}({loc['tab_id']}) pane={loc['pane_id']}"
            )
            caller_sp = next(
                (sp for sp in ls_data.get("spaces", []) if sp.get("id") == loc["space_id"]),
                None,
            )
            if caller_sp:
                tabs_summary = ", ".join(
                    f"{tb.get('name')}({tb.get('id')}) -> [{', '.join(tm.get('terminal') or '?' for tm in tb.get('terminals', []))}]"
                    for tb in caller_sp.get("tabs", [])
                )
                print(f"Tabs in caller space: {tabs_summary or '(none)'}")
        else:
            print(f"Herdr.app: 已连接（{len(ls_data.get('spaces', []))} spaces）")

    hf_terms = []
    hcls_res = run_cmd([hc_bin(), "ls", "--json"])
    if hcls_res.returncode == 0 and hcls_res.stdout.strip():
        try:
            raw_hc = json.loads(hcls_res.stdout)
            tlist = raw_hc.get("terminals", []) if isinstance(raw_hc, dict) else (raw_hc if isinstance(raw_hc, list) else [])
            for tm in tlist:
                tname = tm.get("name") or ""
                if tname.startswith("hf-"):
                    s_obj = tm.get("status") or {}
                    st_val = s_obj.get("state") if isinstance(s_obj, dict) else s_obj
                    hf_terms.append(f"{tm.get('address') or tm.get('id')}({tname}:{tm.get('state')}/{st_val})")
        except json.JSONDecodeError:
            pass
    print(f"Live hflow terminals: {', '.join(hf_terms) if hf_terms else '(none)'}")

    tmpl_res = run_cmd([hc_bin(), "templates", "--json"])
    if tmpl_res.returncode == 0:
        try:
            tmpls = json.loads(tmpl_res.stdout).get("templates", [])
            print("Templates:")
            for t in tmpls:
                err = t.get("error")
                mark = "ERR" if err else "OK"
                print(f"  [{mark}] {t['name']} -> {t.get('command')} {err or ''}")
        except json.JSONDecodeError:
            pass

    cursor_models = effective_cursor_tier_models()
    print("Runners:")
    for name, meta in RUNNERS.items():
        if name == "mock":
            continue
        p = shutil.which(meta["bin"])
        mark = "OK" if p else "MISS"
        tier_label = _runner_status_tier(name, str(meta.get("tier") or ""), cursor_models)
        print(f"  [{mark}] {name:<12} ({tier_label}) -> {p or '未安装'}")
    mid_model = str(cursor_models.get("cursor-mid") or "").strip() or "grok-4.7-xhigh"
    print(
        "  [TIP] 中坚均衡池: mid / grok-auto "
        f"(自动 1:1 均衡分配 grok [grok-4.7-build-fast@500k] 与 cursor-mid [{mid_model}])"
    )
    mid_hist = load_mid_pool_history()
    if mid_hist:
        g_cnt = mid_hist.count("grok")
        c_cnt = mid_hist.count("cursor-mid")
        print(f"  [BAL] 近 {len(mid_hist)} 次中坚 Grok 派发统计: grok={g_cnt}, cursor-mid={c_cnt} (最近: {mid_hist[-1]})")
    print("  [TIP] 动态模型: cursor:<model_id> (禁用 auto/composer) 或 omp:<model_id> (如 omp:zai-org/GLM-5.3)")

    res = run_cmd(["git", "rev-parse", "--show-toplevel"], cwd=os.getcwd())
    if res.returncode == 0:
        root = str(Path(res.stdout.strip()).resolve())
        sroot = state_root_for_repo(root)
        latest = sroot / "latest"
        if args.batch or latest.is_file():
            bid, st = load_state(root, args.batch)
            isolation = st.get("isolation", "worktree")
            batch_dir = sroot / bid
            print("")
            print(
                f"Active batch: {bid} (isolation={isolation}, view={st['view']}, closed={st.get('closed', False)})"
            )
            for w in st["workers"]:
                hc_info = hc_get(w["tid"])
                live_st = "missing"
                if hc_info:
                    s_obj = hc_info.get("status") or {}
                    live_st = f"{hc_info.get('state')}/{s_obj.get('state') if isinstance(s_obj, dict) else None}"
                derived_st, detail, ready_exists = derive_worker_live_status(w, batch_dir, info=hc_info)
                state_badge = f"{derived_st}({detail})"
                ready_str = "yes" if ready_exists else "no"
                if isolation == "shared":
                    owned = w.get("owned_paths") or []
                    st_res = run_cmd(scoped_git_args(["git", "status", "-s"], owned), cwd=root)
                    dirty_cnt = len([ln for ln in st_res.stdout.splitlines() if ln.strip()])
                    paths_str = ",".join(owned) if owned else "(all)"
                    print(
                        f"  - {w['name']} [{w['runner']}] tid={w['tid']} round={w['round']} "
                        f"state={state_badge} ready={ready_str} hc={live_st} changed={dirty_cnt} paths={paths_str}"
                    )
                else:
                    cnt_res = run_cmd(
                        ["git", "rev-list", "--count", f"{st['base_sha']}..HEAD"],
                        cwd=w["worktree"],
                    )
                    cnt = cnt_res.stdout.strip() if cnt_res.returncode == 0 else "?"
                    print(
                        f"  - {w['name']} [{w['runner']}] tid={w['tid']} round={w['round']} "
                        f"state={state_badge} ready={ready_str} hc={live_st} commits={cnt} branch={w['branch']}"
                    )
    return 0


def cmd_spawn(args) -> int:
    if os.environ.get("HFLOW_WORKER") == "1":
        die(
            "检测到 HFLOW_WORKER=1（当前处于子 Feature Worker 内），"
            "禁止嵌套调用 hflow spawn；请使用当前 CLI 内置的 subagent/task 工具。"
        )

    if not args.job:
        die("至少需要一个 -j / --job <name> <runner> <prompt_file>")
    if len(args.job) > MAX_CONCURRENT_JOBS:
        die(
            f"同一批最多 {MAX_CONCURRENT_JOBS} 个并发任务，"
            f"当前 {len(args.job)} 个。请拆成下一批再 spawn。"
        )

    repo_root = git_root()
    base_sha = git_head_sha(repo_root)
    br_res = run_cmd(["git", "branch", "--show-current"], cwd=repo_root)
    orig_branch = br_res.stdout.strip() or base_sha

    batch_id = args.batch or time.strftime("%Y%m%d-%H%M%S")
    batch_dir = state_root_for_repo(repo_root) / batch_id
    if batch_dir.exists():
        die(f"批次目录已存在: {batch_dir}，请换一个 --batch 名称。")
    try:
        batch_dir.mkdir(parents=True, exist_ok=True)
    except PermissionError as exc:
        die(f"权限受限，无法创建批次目录 {batch_dir}（{exc}）。请放开沙箱（BypassSandbox）后重试 hflow。")

    isolation = args.isolation
    seen = set()
    parsed_entries = []
    for name, raw_runner, prompt_path in args.job:
        if not re.match(r"^[a-zA-Z0-9_-]+$", name):
            die(f"任务名 '{name}' 不合法，仅支持字母/数字/_/-")
        if name in seen:
            die(f"重复的任务名: {name}")
        seen.add(name)
        norm_runner = normalize_runner(raw_runner)
        pfile = Path(prompt_path).resolve()
        if not pfile.is_file():
            die(f"找不到 prompt 文件: {prompt_path}")
        parsed_entries.append((name, norm_runner, pfile))

    norm_list = [e[1] for e in parsed_entries]
    had_mid_placeholder = "mid" in norm_list
    prev_hist = load_mid_pool_history()
    resolved_list, next_hist = resolve_mid_balanced_batch(norm_list, recent_history=prev_hist)
    if any(r in MID_GROK_POOL for r in resolved_list):
        save_mid_pool_history(next_hist)

    if had_mid_placeholder:
        routed = [
            f"{name}->{res}"
            for (name, nr, _), res in zip(parsed_entries, resolved_list)
            if nr == "mid"
        ]
        print(f"[hflow] 均衡路由 (mid -> grok / cursor-mid): {', '.join(routed)}", file=sys.stderr)
    else:
        g_cnt = resolved_list.count("grok")
        c_cnt = resolved_list.count("cursor-mid")
        if len(available_mid_pool()) == 2 and (
            (g_cnt >= 2 and c_cnt == 0) or (c_cnt >= 2 and g_cnt == 0)
        ):
            dominant = "grok" if g_cnt >= 2 else "cursor-mid"
            peer = "cursor-mid" if dominant == "grok" else "grok"
            print(
                f"[hflow] 提示: 本批有 {max(g_cnt, c_cnt)} 个任务全部指定为 {dominant}（{peer}=0）；"
                f"同级任务建议用 runner 'mid' 或 1:1 混派 grok 与 cursor-mid 以均衡利用双边 Grok 4.7 xhigh 资源。",
                file=sys.stderr,
            )

    jobs = []
    for (name, _, pfile), runner in zip(parsed_entries, resolved_list):
        if runner != "mock":
            b = runner_bin(runner)
            if not shutil.which(b):
                die(f"runner '{runner}' 对应的 CLI '{b}' 未安装")
        jobs.append(
            {
                "name": name,
                "runner": runner,
                "prompt_file": str(pfile),
                "prompt_text": pfile.read_text(encoding="utf-8"),
                "owned_paths": [],
                "branch": f"hflow/{batch_id}/{name}" if isolation == "worktree" else None,
                "worktree": str(batch_dir / f"wt-{name}") if isolation == "worktree" else repo_root,
            }
        )

    if args.paths:
        job_by_name = {j["name"]: j for j in jobs}
        for pname, pcsv in args.paths:
            if pname not in job_by_name:
                die(f"--paths 指定了未知任务名: {pname}")
            parsed = [p.strip() for p in pcsv.split(",") if p.strip()]
            job_by_name[pname]["owned_paths"].extend(parsed)

    view = contracts.resolve_worker_view(args.view)

    if isolation == "worktree":
        for j in jobs:
            wt_dir = Path(j["worktree"])
            wt_res = run_cmd(
                ["git", "worktree", "add", "-b", j["branch"], str(wt_dir), base_sha],
                cwd=repo_root,
            )
            if wt_res.returncode != 0:
                die(f"创建 worktree 失败 ({j['name']}): {wt_res.stderr.strip()}")
            symlink_node_modules_if_ignored(repo_root, wt_dir)
            if args.copy_dirty:
                sync_dirty_into_worktree(repo_root, wt_dir)

    baseline_dirty_hashes = snapshot_dirty_hashes(repo_root) if isolation == "shared" else {}

    ready_files = {}
    for j in jobs:
        rf = batch_dir / f"ready-{j['name']}-r1"
        if rf.exists():
            rf.unlink()
        ready_files[j["name"]] = rf
        # Save prompt snapshot in batch_dir so `hflow retry` still works even if /tmp prompt is removed
        (batch_dir / f"prompt-{j['name']}.md").write_text(j["prompt_text"], encoding="utf-8")

    auto_trust = not getattr(args, "no_auto_trust", False)
    launched = {}
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=min(len(jobs), MAX_PARALLEL_LAUNCHES)
    ) as pool:
        futs = {
            pool.submit(
                launch_hc_worker,
                j,
                batch_id,
                batch_dir,
                j["prompt_text"],
                ready_files[j["name"]],
                isolation,
                auto_trust,
            ): j["name"]
            for j in jobs
        }
        for fut in concurrent.futures.as_completed(futs):
            wname = futs[fut]
            launched[wname] = fut.result()

    workers = []
    for j in jobs:
        meta = launched[j["name"]]
        workers.append(
            {
                "name": j["name"],
                "runner": j["runner"],
                "tid": meta["tid"],
                "hc_name": meta["hc_name"],
                "prompt_file": j["prompt_file"],
                "owned_paths": j["owned_paths"],
                "branch": j["branch"],
                "worktree": j["worktree"],
                "round": 1,
                "pre_turn": meta["pre_turn"],
                "telemetry_meta": meta.get("telemetry_meta"),
                "pane_id": None,
                "tab_id": None,
            }
        )

    state = {
        "batch_id": batch_id,
        "repo_root": repo_root,
        "base_sha": base_sha,
        "orig_branch": orig_branch,
        "isolation": isolation,
        "auto_trust": auto_trust,
        "verify_cmd": getattr(args, "verify", None),
        "baseline_dirty_hashes": baseline_dirty_hashes,
        "dirty_synced": bool(args.copy_dirty) if isolation == "worktree" else True,
        "view": view,
        "caller_terminal": os.environ.get("HC_TERMINAL_ID"),
        "caller_space": None,
        "caller_tab": None,
        "caller_pane": None,
        "closed": False,
        "workers": workers,
    }

    no_viz = getattr(args, "no_viz", False)
    if no_viz:
        state["no_viz"] = True
    place_windows(state)
    save_state(repo_root, batch_id, state)
    _publish_batch_viz(repo_root, batch_id, open_tab=True, no_viz=no_viz)

    print(f"BATCH_ID={batch_id}  ISOLATION={isolation}  VIEW={state['view']}  BASE={base_sha[:8]}")
    for w in state["workers"]:
        extra = (
            f"paths={','.join(w['owned_paths']) or '(all)'}"
            if isolation == "shared"
            else f"branch={w['branch']} worktree={w['worktree']}"
        )
        print(f"  SPAWNED {w['name']} [{w['runner']}] tid={w['tid']} {extra}")

    if args.wait:
        return wait_batch(
            repo_root,
            batch_id,
            timeout=args.timeout,
            auto_trust=auto_trust,
            heartbeat_sec=args.heartbeat,
            auto_nudge=not args.no_auto_nudge,
            idle_nudge_sec=args.idle_nudge,
            idle_settle_sec=args.idle_settle,
            verify_cmd=getattr(args, "verify", None),
            skip_verify=getattr(args, "no_verify", False),
            auto_failover=not getattr(args, "no_auto_failover", False),
        )
    return 0


def cmd_wait(args) -> int:
    repo_root = git_root()
    bid, _ = load_state(repo_root, args.batch)
    auto_trust = False if getattr(args, "no_auto_trust", False) else None
    target_names = set(args.job) if getattr(args, "job", None) else None
    return wait_batch(
        repo_root,
        bid,
        timeout=args.timeout,
        target_names=target_names,
        auto_trust=auto_trust,
        heartbeat_sec=args.heartbeat,
        auto_nudge=not args.no_auto_nudge,
        idle_nudge_sec=args.idle_nudge,
        idle_settle_sec=args.idle_settle,
        wait_any=getattr(args, "wait_any", False),
        verify_cmd=getattr(args, "verify", None),
        skip_verify=getattr(args, "no_verify", False),
        auto_failover=not getattr(args, "no_auto_failover", False),
    )


def cmd_retry(args) -> int:
    if not args.job:
        die("至少需要一个 -j / --job <name> <runner>（传 same 保持原 runner）")

    repo_root = git_root()
    bid, state = load_state(repo_root, args.batch)
    if state.get("closed"):
        die(f"批次 '{bid}' 已关闭。")
    isolation = state.get("isolation", "worktree")
    batch_dir = state_root_for_repo(repo_root) / bid
    worker_map = {w["name"]: w for w in state["workers"]}

    prompt_overrides: dict[str, Path] = {}
    if getattr(args, "prompt", None):
        for pname, ppath in args.prompt:
            if pname not in worker_map:
                die(f"--prompt 指定了未知任务名: {pname}")
            pf = Path(ppath).resolve()
            if not pf.is_file():
                die(f"找不到指定的 prompt 文件: {ppath}")
            prompt_overrides[pname] = pf

    retry_specs = []
    seen = set()
    retry_hist = load_mid_pool_history()
    hist_dirty = False
    for name, raw_runner in args.job:
        if name not in worker_map:
            die(f"批次 '{bid}' 中不存在 worker '{name}'")
        if name in seen:
            die(f"重复指定重试任务: {name}")
        seen.add(name)
        w = worker_map[name]
        new_runner = resolve_retry_runner(w["runner"], raw_runner, recent_history=retry_hist)
        if new_runner in MID_GROK_POOL:
            retry_hist = [*retry_hist, new_runner][-POOL_HISTORY_WINDOW:]
            hist_dirty = True
        if new_runner != "mock":
            b = runner_bin(new_runner)
            if not shutil.which(b):
                die(f"runner '{new_runner}' 对应的 CLI '{b}' 未安装")

        # Resolve prompt file: explicit -P > saved prompt_file > batch_dir snapshot
        snap_file = batch_dir / f"prompt-{name}.md"
        if name in prompt_overrides:
            pfile = prompt_overrides[name]
        elif w.get("prompt_file") and Path(w["prompt_file"]).is_file():
            pfile = Path(w["prompt_file"])
        elif snap_file.is_file():
            pfile = snap_file
        else:
            die(f"找不到 worker '{name}' 的原 prompt 文件，请通过 -P {name} <prompt_file> 显式提供。")
        prompt_text = pfile.read_text(encoding="utf-8")
        snap_file.write_text(prompt_text, encoding="utf-8")
        retry_specs.append((w, w["runner"], new_runner, str(pfile), prompt_text))

    if hist_dirty:
        save_mid_pool_history(retry_hist)

    needs_ls = state.get("view") != "hidden" or any(
        w.get("pane_id") or w.get("tab_id") for w, _, _, _, _ in retry_specs
    )
    ls_data = herdr_app_ls() if needs_ls else None
    for w, _, _, _, _ in retry_specs:
        close_worker_window_and_terminal(state, w, ls_data=ls_data)

    auto_trust = False if getattr(args, "no_auto_trust", False) else state.get("auto_trust", True)
    launch_jobs = []
    ready_files: dict[str, Path] = {}
    for w, _, new_runner, pfile_str, prompt_text in retry_specs:
        next_round = (w.get("round") or 1) + 1
        rf = batch_dir / f"ready-{w['name']}-r{next_round}"
        if rf.exists():
            rf.unlink()
        ready_files[w["name"]] = rf
        launch_jobs.append(
            {
                "name": w["name"],
                "runner": new_runner,
                "prompt_file": pfile_str,
                "prompt_text": prompt_text,
                "owned_paths": w.get("owned_paths") or [],
                "branch": w.get("branch"),
                "worktree": w["worktree"],
                "next_round": next_round,
            }
        )

    launched = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(launch_jobs)) as pool:
        futs = {
            pool.submit(
                launch_hc_worker,
                lj,
                bid,
                batch_dir,
                lj["prompt_text"],
                ready_files[lj["name"]],
                isolation,
                auto_trust,
            ): lj["name"]
            for lj in launch_jobs
        }
        for fut in concurrent.futures.as_completed(futs):
            wname = futs[fut]
            launched[wname] = fut.result()

    retried_workers = []
    targeted = set()
    for (w, old_runner, new_runner, pfile_str, _), lj in zip(retry_specs, launch_jobs):
        meta = launched[w["name"]]
        w["runner"] = new_runner
        w["tid"] = meta["tid"]
        w["hc_name"] = meta["hc_name"]
        w["prompt_file"] = pfile_str
        w["round"] = lj["next_round"]
        w["pre_turn"] = meta["pre_turn"]
        w["telemetry_meta"] = meta.get("telemetry_meta")
        w["pane_id"] = None
        w["tab_id"] = None
        retried_workers.append(w)
        targeted.add(w["name"])
        print(
            f"RETRIED {w['name']} [{old_runner} -> {new_runner}] tid={w['tid']} round={w['round']}"
        )

    place_worker_windows(state, retried_workers, is_retry=True)
    save_state(repo_root, bid, state)
    _publish_batch_viz(repo_root, bid, no_viz=state.get("no_viz", False))

    if args.wait:
        return wait_batch(
            repo_root,
            bid,
            timeout=args.timeout,
            target_names=targeted,
            auto_trust=auto_trust,
            heartbeat_sec=args.heartbeat,
            auto_nudge=not args.no_auto_nudge,
            idle_nudge_sec=args.idle_nudge,
            idle_settle_sec=args.idle_settle,
            verify_cmd=getattr(args, "verify", None),
            skip_verify=getattr(args, "no_verify", False),
            auto_failover=not getattr(args, "no_auto_failover", False),
        )
    return 0


def cmd_tail(args) -> int:
    repo_root = git_root()
    bid, state = load_state(repo_root, args.batch)
    batch_dir = state_root_for_repo(repo_root) / bid
    worker_map = {w["name"]: w for w in state["workers"]}
    names = args.job if args.job else [w["name"] for w in state["workers"]]
    for name in names:
        if name not in worker_map:
            die(f"批次 '{bid}' 中不存在 worker '{name}'")
        w = worker_map[name]
        screen = hc_read(w["tid"], lines=args.lines)
        derived_st, detail, ready_exists = derive_worker_live_status(w, batch_dir, screen_text=screen)
        print(
            f"=== TAIL {w['name']} [{w['runner']}:{w['tid']}] round={w['round']} "
            f"state={derived_st}({detail}) ready={'yes' if ready_exists else 'no'} ==="
        )
        tail_lines = [ln for ln in strip_ansi(screen).splitlines() if ln.strip()][-args.lines :]
        for ln in tail_lines:
            print(ln)
    return 0


def cmd_fix(args) -> int:
    if not args.job:
        die("至少需要一个 -j / --job <name> <feedback_file>")

    repo_root = git_root()
    bid, state = load_state(repo_root, args.batch)
    if state.get("closed"):
        die(f"批次 '{bid}' 已关闭。")
    isolation = state.get("isolation", "worktree")
    batch_dir = state_root_for_repo(repo_root) / bid
    worker_map = {w["name"]: w for w in state["workers"]}
    targeted = set()

    for name, fb_path in args.job:
        if name not in worker_map:
            die(f"批次 '{bid}' 中不存在 worker '{name}'")
        pfile = Path(fb_path).resolve()
        if not pfile.is_file():
            die(f"找不到反馈文件: {fb_path}")
        w = worker_map[name]
        tid = w["tid"]
        info = hc_get(tid)
        if not info or info.get("state") == "finished":
            die(f"worker '{name}' ({tid}) 已退出，无法向原会话发送返修指令。")
        status_obj = info.get("status") or {}
        if isinstance(status_obj, dict) and status_obj.get("state") == "blocked":
            if state.get("auto_trust", True) and maybe_auto_confirm_trust(tid, name, auto_trust=True):
                info = hc_get(tid) or {}
                status_obj = info.get("status") or {}
        if isinstance(status_obj, dict) and status_obj.get("state") == "blocked":
            print(f"[hflow] 警告: worker '{name}' ({tid}) 处于 blocked 状态，屏幕如下:", file=sys.stderr)
            print(hc_read(tid, lines=30), file=sys.stderr)
            die("请先处理该 worker 的交互确认框后再发送返修指令。")

        w["round"] += 1
        w["pre_turn"] = info.get("turn") or 0
        rf = batch_dir / f"ready-{name}-r{w['round']}"
        if rf.exists():
            rf.unlink()

        if w["runner"] == "mock":
            msg = f"MOCK_EXEC:{pfile}:::{rf}"
        else:
            msg = pfile.read_text(encoding="utf-8") + build_sync_footer(
                rf, isolation=isolation, owned_paths=w.get("owned_paths")
            )

        pre_screen = ""
        try:
            pre_screen = hc_read(tid, lines=40) or ""
        except Exception:
            pre_screen = ""
        send_res = run_cmd([hc_bin(), "send", tid, msg])
        if send_res.returncode != 0:
            die(f"向 worker '{name}' ({tid}) 发送返修指令失败: {send_res.stderr.strip()}")
        if pre_screen:
            w["pre_dispatch_screen"] = pre_screen
        else:
            w.pop("pre_dispatch_screen", None)
        targeted.add(name)
        print(f"SENT_FIX {name} ({tid}) -> round={w['round']}")

    save_state(repo_root, bid, state)
    _publish_batch_viz(repo_root, bid, no_viz=state.get("no_viz", False))
    if args.wait:
        return wait_batch(
            repo_root,
            bid,
            timeout=args.timeout,
            target_names=targeted,
            heartbeat_sec=args.heartbeat,
            auto_nudge=not args.no_auto_nudge,
            idle_nudge_sec=args.idle_nudge,
            idle_settle_sec=args.idle_settle,
            verify_cmd=getattr(args, "verify", None),
            skip_verify=getattr(args, "no_verify", False),
            auto_failover=not getattr(args, "no_auto_failover", False),
        )
    return 0


def close_batch(repo_root: str, bid: str, state: dict, *, force: bool = False) -> None:
    view = state.get("view")
    if view != "hidden":
        ls_data = herdr_app_ls()
        caller_tab = state.get("caller_tab")
        caller_pane = state.get("caller_pane")

        if ls_data is not None:
            prev_status = herdr_app_status()
            closed_panes: set[str] = set()
            closed_tabs: set[str] = set()
            if view == "tabs":
                for w in state["workers"]:
                    loc = find_terminal_in_ls(ls_data, w["tid"])
                    tab_id = w.get("tab_id") or (loc["tab_id"] if loc else None)
                    pane_id = w.get("pane_id") or (loc["pane_id"] if loc else None)
                    if tab_id and tab_id != caller_tab:
                        exists, term_cnt = tab_exists_in_ls(ls_data, tab_id)
                        if exists:
                            if term_cnt <= 1:
                                herdr_app_do("tab.close", {"id": tab_id, "confirmed": True})
                                closed_tabs.add(tab_id)
                                if pane_id:
                                    closed_panes.add(pane_id)
                                closed_panes.update(_tab_pane_ids_in_ls(ls_data, tab_id))
                            elif pane_id and pane_id != caller_pane and pane_exists_in_ls(ls_data, pane_id):
                                herdr_app_do("pane.close", {"pane": pane_id})
                                closed_panes.add(pane_id)
            elif view == "split":
                for w in state["workers"]:
                    loc = find_terminal_in_ls(ls_data, w["tid"])
                    pane_id = w.get("pane_id") or (loc["pane_id"] if loc else None)
                    if pane_id and pane_id != caller_pane and pane_exists_in_ls(ls_data, pane_id):
                        herdr_app_do("pane.close", {"pane": pane_id})
                        closed_panes.add(pane_id)

            prev_pane = _extract_status_id(prev_status.get("focused_pane")) if isinstance(prev_status, dict) else ""
            prev_tab = _extract_status_id(prev_status.get("tab")) if isinstance(prev_status, dict) else ""
            should_refocus = (
                prev_status is None
                or (bool(prev_pane) and prev_pane in closed_panes)
                or (bool(prev_tab) and prev_tab in closed_tabs)
            )
            if should_refocus:
                if caller_tab:
                    herdr_app_do("tab.select", {"id": caller_tab})
                if caller_pane:
                    herdr_app_do("pane.focus", {"pane": caller_pane})

    repo_resolved = Path(repo_root).resolve()
    had_worktrees = False
    preserved: list[str] = []

    for w in state["workers"]:
        tid = w["tid"]
        run_cmd([hc_bin(), "kill", tid])
        run_cmd([hc_bin(), "rm", tid])
        wt_str = w.get("worktree")
        skip_worktree = False
        if wt_str:
            wt = Path(wt_str)
            if wt.resolve() != repo_resolved:
                had_worktrees = True
                if wt.exists() and not force:
                    reason = _worktree_unmerged_research_reason(
                        wt, repo_root, w.get("branch"), str(state.get("base_sha") or ""),
                    )
                    if reason:
                        skip_worktree = True
                        preserved.append(str(wt))
                        print(
                            f"[hflow] 拒绝删除含未合并研究文档的 worktree: {wt} ({reason}/)。"
                            f"请先 hflow merge，或 hflow research promote --from-worktree {wt} --topic <slug>，"
                            "或 hflow close --force。",
                            file=sys.stderr,
                        )
                if wt.exists() and not skip_worktree:
                    if not force:
                        from hflow import prune as _prune_mod

                        try:
                            with _prune_mod.guarded_worktree_remove_lock(wt, ledger=None) as (
                                allowed_rm,
                                _block_reason,
                            ):
                                if not allowed_rm:
                                    skip_worktree = True
                                    preserved.append(str(wt))
                                    print(
                                        f"[hflow] 拒绝删除含已沉淀研究目标的 worktree: {wt}。"
                                        "如需强制删除请使用 hflow close --force。",
                                        file=sys.stderr,
                                    )
                                else:
                                    rm_res = run_cmd(["git", "worktree", "remove", "--force", str(wt)], cwd=repo_root)
                                    if rm_res.returncode != 0 and wt.exists():
                                        shutil.rmtree(wt, ignore_errors=True)
                        except OSError as exc:
                            skip_worktree = True
                            preserved.append(str(wt))
                            print(
                                f"[hflow] 已沉淀研究校验失败，保留 worktree {wt}: {exc}",
                                file=sys.stderr,
                            )
                    else:
                        rm_res = run_cmd(["git", "worktree", "remove", "--force", str(wt)], cwd=repo_root)
                        if rm_res.returncode != 0 and wt.exists():
                            shutil.rmtree(wt, ignore_errors=True)
        if w.get("branch") and not skip_worktree:
            run_cmd(["git", "branch", "-D", w["branch"]], cwd=repo_root)

    if had_worktrees or state.get("isolation", "worktree") == "worktree":
        run_cmd(["git", "worktree", "prune"], cwd=repo_root)
    if preserved:
        save_state(repo_root, bid, state)
        _publish_batch_viz(repo_root, bid, no_viz=state.get("no_viz", False))
        print(
            f"PARTIAL CLOSE batch={bid}: 已关闭终端，但保留 {len(preserved)} 个含未合并研究文档的 worktree。"
            "使用 hflow close --force 可强制删除。"
        )
        return
    state["closed"] = True
    save_state(repo_root, bid, state)
    _publish_batch_viz(repo_root, bid, no_viz=state.get("no_viz", False))
    print(f"CLOSED batch={bid} (所有子终端与视图已关闭清理)")


def cmd_merge(args) -> int:
    repo_root = git_root()
    bid, state = load_state(repo_root, args.batch)
    if state.get("isolation", "worktree") == "shared":
        print(f"SHARED batch={bid}: 改动已直接在主工作区生效，无需分支合并。")
        if args.cleanup:
            close_batch(repo_root, bid, state)
        return 0

    base_sha = state["base_sha"]

    # 1. Auto-commit any cleanable uncommitted edits left in worker worktrees
    for w in state["workers"]:
        wt = w["worktree"]
        if not wt or not Path(wt).is_dir():
            continue
        st = run_cmd(["git", "status", "--porcelain"], cwd=wt)
        if st.stdout.strip():
            run_cmd(["git", "add", "-A"], cwd=wt)
            run_cmd(["git", "reset", "-q", "HEAD", "--", "node_modules"], cwd=wt)
            diff_cached = run_cmd(["git", "diff", "--cached", "--quiet"], cwd=wt)
            if diff_cached.returncode != 0:
                cm = run_cmd(
                    ["git", "commit", "-m", f"chore({w['name']}): auto-commit worker changes before merge"],
                    cwd=wt,
                )
                if cm.returncode != 0:
                    die(f"worktree '{w['name']}' 自动提交失败: {cm.stderr.strip()}")

    # 2. Identify worker branches with commits ahead of base_sha
    to_merge = []
    touched_files = set()
    for w in state["workers"]:
        if not w.get("branch"):
            continue
        cnt_res = run_cmd(["git", "rev-list", "--count", f"{base_sha}..{w['branch']}"], cwd=repo_root)
        cnt = int(cnt_res.stdout.strip() or "0") if cnt_res.returncode == 0 else 0
        if cnt > 0:
            to_merge.append(w)
            df = run_cmd(["git", "diff", "--name-only", f"{base_sha}...{w['branch']}"], cwd=repo_root)
            for ln in df.stdout.splitlines():
                if ln.strip():
                    touched_files.add(ln.strip())

    # 3. Pre-flight check on main repo_root dirty files
    dirty_main = set()
    for cmd_args in (
        ["git", "diff", "--name-only", "HEAD"],
        ["git", "diff", "--cached", "--name-only"],
        ["git", "ls-files", "--others", "--exclude-standard"],
    ):
        r = run_cmd(cmd_args, cwd=repo_root)
        for ln in r.stdout.splitlines():
            if ln.strip():
                dirty_main.add(ln.strip())

    collisions = sorted(dirty_main & touched_files)
    if collisions:
        die(
            "主工作区存在未提交改动且与子分支修改文件重叠，为防覆盖已中止合并；"
            f"请先 commit 或 stash 以下文件: {', '.join(collisions)}"
        )

    # 4. Merge each worker branch cleanly
    merged = []
    for w in to_merge:
        mres = run_cmd(["git", "merge", "--no-edit", w["branch"]], cwd=repo_root)
        if mres.returncode != 0:
            cres = run_cmd(["git", "diff", "--name-only", "--diff-filter=U"], cwd=repo_root)
            cfiles = [ln.strip() for ln in cres.stdout.splitlines() if ln.strip()]
            run_cmd(["git", "merge", "--abort"], cwd=repo_root)
            done_msg = f"已合入: {', '.join(merged)}；" if merged else ""
            die(
                f"{done_msg}合并 {w['branch']} 时发生冲突（已自动 merge --abort 回滚该分支），"
                f"冲突文件: {', '.join(cfiles) or mres.stderr.strip()}。"
                "可用 hflow fix 让对应 worker rebase/适配后重合并。"
            )
        merged.append(w["branch"])

    print(f"MERGED batch={bid}: {', '.join(merged) if merged else '(无新提交需要合并)'}")
    if args.cleanup:
        close_batch(repo_root, bid, state)
    return 0


def cmd_close(args) -> int:
    repo_root = git_root()
    bid, state = load_state(repo_root, args.batch)
    close_batch(repo_root, bid, state, force=bool(getattr(args, "force", False)))
    return 0


def register_v1_subcommands(sub, *, include_status: bool = True, include_wait: bool = True) -> None:
    if include_status:
        sp_status = sub.add_parser("status", help="查看当前 Herdr 环境、模板、CLI 与批次/运行状态")
        sp_status.add_argument("--batch", help="查看指定批次 ID（默认最新）")
        sp_status.set_defaults(func=cmd_status)

    sp_doctor = sub.add_parser("doctor", help="体检 hc/herdr-app、所有 Runner 与模型栈在线状态")
    sp_doctor.add_argument("--json", action="store_true", help="输出 JSON")
    sp_doctor.set_defaults(func=cmd_doctor)

    sp_cmodels = sub.add_parser("cursor-models", help="查询 cursor-agent 本机可用的全部模型 ID")
    sp_cmodels.add_argument("--filter", help="按关键字过滤模型（不区分大小写）")
    sp_cmodels.set_defaults(func=cmd_cursor_models)

    def add_wait_tuning_args(sp: argparse.ArgumentParser) -> None:
        sp.add_argument(
            "--heartbeat",
            type=int,
            default=DEFAULT_HEARTBEAT_SEC,
            help=f"等待期间每 N 秒输出 1 行实时心跳（默认 {DEFAULT_HEARTBEAT_SEC}，0 禁用）",
        )
        sp.add_argument(
            "--no-auto-nudge",
            action="store_true",
            help="禁用空闲未 touch ready 时的 1 次自动催办提醒",
        )
        sp.add_argument(
            "--idle-nudge",
            type=int,
            default=DEFAULT_IDLE_NUDGE_SEC,
            help=f"未生成 ready 文件且在提示符/空闲态静默 N 秒后自动催办（默认 {DEFAULT_IDLE_NUDGE_SEC}）",
        )
        sp.add_argument(
            "--idle-settle",
            type=int,
            default=DEFAULT_IDLE_SETTLE_SEC,
            help=f"催办后仍静默 N 秒则以 IDLE_NO_READY 提前破死锁收口（默认 {DEFAULT_IDLE_SETTLE_SEC}）",
        )
        sp.add_argument(
            "--no-auto-failover",
            action="store_true",
            help="禁用额度耗尽时自动切换到其它健康 runner（默认自动补位，最多 2 次）",
        )

    sp_spawn = sub.add_parser("spawn", help="按难度批量拉起 Feature Worker（支持 shared / worktree 双模式）")
    sp_spawn.add_argument("--batch", help="指定批次 ID（默认时间戳）")
    sp_spawn.add_argument(
        "--isolation",
        choices=["shared", "worktree"],
        default="shared",
        help="隔离模式：shared(默认，目录不重叠时直接同目录开发) | worktree(改重叠文件/赛马时用独立分支)",
    )
    sp_spawn.add_argument(
        "--view",
        choices=list(contracts.WORKER_VIEW_OPTIONS),
        default="auto",
        help="视图模式：auto(按本机默认，出厂 hidden 不抢焦点), hidden, split, tabs",
    )
    sp_spawn.add_argument("--copy-dirty", action="store_true", help="worktree 模式下把主工作区草稿改动带入各 worktree")
    sp_spawn.add_argument("--no-auto-trust", action="store_true", help="禁用自动确认目录信任/权限确认弹窗（默认自动授权）")
    sp_spawn.add_argument("--wait", action="store_true", help="派发后阻塞等待首轮全部完成并输出 Review 报告")
    sp_spawn.add_argument(
        "--timeout", type=int, default=DEFAULT_WAIT_TIMEOUT_SEC,
        help=f"等待超时秒数（默认 {DEFAULT_WAIT_TIMEOUT_SEC}）",
    )
    sp_spawn.add_argument("--verify", help="可选：全员就绪后在主工作区自动执行的验收命令（如 'npx tsc --noEmit && npm test'）")
    sp_spawn.add_argument("--no-verify", action="store_true", help="本次跳过 --verify 自动验证")
    sp_spawn.add_argument("--no-viz", action="store_true", help="关闭自动发布图快照与后台打开 Herdr Flow 面板")
    add_wait_tuning_args(sp_spawn)
    sp_spawn.add_argument(
        "-j",
        "--job",
        action="append",
        nargs=3,
        metavar=("NAME", "RUNNER", "PROMPT_FILE"),
        help=f"子任务（可重复，同一批最多 {MAX_CONCURRENT_JOBS} 个），RUNNER: codex|claude|agy|mid (自动1:1均衡grok与cursor-mid)|grok|omp|glm-5.3|cursor|cursor-high|cursor-mid|cursor-sonnet|cursor-low|cursor-glm|cursor:<model>|omp:<model>|agy:<model>|claude:<model>",
    )
    sp_spawn.add_argument(
        "-p",
        "--paths",
        action="append",
        nargs=2,
        metavar=("NAME", "PATHS_CSV"),
        help="可选：为某任务声明专属路径范围（逗号分隔，用于边界提示、scoped diff 与越界修改审计）",
    )
    sp_spawn.set_defaults(func=cmd_spawn)

    if include_wait:
        sp_wait = sub.add_parser("wait", help="等待当前批次（或指定批次/子任务）完成并打印 Review 报告")
        sp_wait.add_argument("--batch", help="指定批次 ID（默认最新）")
        sp_wait.add_argument("--no-auto-trust", action="store_true", help="禁用自动确认目录信任/权限确认弹窗")
        sp_wait.add_argument(
            "--timeout", type=int, default=DEFAULT_WAIT_TIMEOUT_SEC,
            help=f"等待超时秒数（默认 {DEFAULT_WAIT_TIMEOUT_SEC}）",
        )
        sp_wait.add_argument("--any", dest="wait_any", action="store_true", help="首完即返：任意一个目标 worker 就绪即刻返回其 Review 报告")
        sp_wait.add_argument("--verify", help="可选：覆盖或指定全员就绪后执行的验收命令")
        sp_wait.add_argument("--no-verify", action="store_true", help="跳过批次记录的 --verify 自动验证")
        sp_wait.add_argument(
            "-j",
            "--job",
            action="append",
            metavar="NAME",
            help="可选：仅等待指定的 worker 名称（可重复）",
        )
        add_wait_tuning_args(sp_wait)
        sp_wait.set_defaults(func=cmd_wait)

    sp_retry = sub.add_parser("retry", help="原地关闭故障 worker 并切换（或保持）runner 重跑同一任务")
    sp_retry.add_argument("--batch", help="指定批次 ID（默认最新）")
    sp_retry.add_argument("--no-auto-trust", action="store_true", help="禁用自动确认目录信任/权限确认弹窗")
    sp_retry.add_argument("--wait", action="store_true", help="重试后等待目标 worker 完成并输出报告")
    sp_retry.add_argument(
        "--timeout", type=int, default=DEFAULT_WAIT_TIMEOUT_SEC,
        help=f"等待超时秒数（默认 {DEFAULT_WAIT_TIMEOUT_SEC}）",
    )
    sp_retry.add_argument("--verify", help="可选：覆盖或指定就绪后执行的验收命令")
    sp_retry.add_argument("--no-verify", action="store_true", help="跳过批次记录的 --verify 自动验证")
    add_wait_tuning_args(sp_retry)
    sp_retry.add_argument(
        "-j",
        "--job",
        action="append",
        nargs=2,
        metavar=("NAME", "RUNNER"),
        help="指定要重试的 worker 及新 runner（传 same 保持原 runner，传 alt/mid 自动在 grok 与 cursor-mid 间互切，可重复）",
    )
    sp_retry.add_argument(
        "-P",
        "--prompt",
        action="append",
        nargs=2,
        metavar=("NAME", "PROMPT_FILE"),
        help="可选：为重试的 worker 替换新的 prompt 文件（默认复用原任务单）",
    )
    sp_retry.set_defaults(func=cmd_retry)

    sp_tail = sub.add_parser("tail", help="查看当前批次一个或多个 worker 的实时状态与终端尾部输出")
    sp_tail.add_argument("--batch", help="指定批次 ID（默认最新）")
    sp_tail.add_argument("-j", "--job", action="append", metavar="NAME", help="指定 worker 名称（默认全部）")
    sp_tail.add_argument("-n", "--lines", type=int, default=40, help="读取尾部行数（默认 40）")
    sp_tail.set_defaults(func=cmd_tail)

    sp_fix = sub.add_parser("fix", help="把 Review 问题发回对应 Feature Worker 原会话原地返修")
    sp_fix.add_argument("--batch", help="指定批次 ID（默认最新）")
    sp_fix.add_argument("--wait", action="store_true", help="发送后等待返修完成并打印报告")
    sp_fix.add_argument(
        "--timeout", type=int, default=DEFAULT_WAIT_TIMEOUT_SEC,
        help=f"等待超时秒数（默认 {DEFAULT_WAIT_TIMEOUT_SEC}）",
    )
    sp_fix.add_argument("--verify", help="可选：覆盖或指定返修就绪后执行的验收命令")
    sp_fix.add_argument("--no-verify", action="store_true", help="跳过批次记录的 --verify 自动验证")
    add_wait_tuning_args(sp_fix)
    sp_fix.add_argument(
        "-j",
        "--job",
        action="append",
        nargs=2,
        metavar=("NAME", "FEEDBACK_FILE"),
        help="指定要返修的子任务及反馈文件（可重复）",
    )
    sp_fix.set_defaults(func=cmd_fix)

    sp_merge = sub.add_parser("merge", help="收口合并（worktree 模式合入各分支；shared 模式跳过合并直接可清理）")
    sp_merge.add_argument("--batch", help="指定批次 ID（默认最新）")
    sp_merge.add_argument("--cleanup", action="store_true", help="完成后自动关闭分屏/Tab 并清理终端/worktree")
    sp_merge.set_defaults(func=cmd_merge)

    sp_close = sub.add_parser("close", help="关闭并清理指定批次的终端、分屏/Tab 与 worktree")
    sp_close.add_argument("--batch", help="指定批次 ID（默认最新）")
    sp_close.add_argument(
        "--force",
        action="store_true",
        help="即使 worktree 含未合并的项目研究文档也强制删除",
    )
    sp_close.set_defaults(func=cmd_close)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="hflow",
        description="Herdr 两层多 Agent 协同控制器（3组难度分级 + cursor-agent 跨组机动 + Review返修 + 合并关窗）",
    )
    p.add_argument("-C", "--cwd", help="切换目标 Git 仓库目录（类似 git -C <dir>）")
    sub = p.add_subparsers(dest="cmd", required=True)
    register_v1_subcommands(sub)
    return p


def main() -> int:
    setup_env()
    parser = build_parser()
    args = parser.parse_args()
    try:
        if args.cwd:
            target_dir = Path(args.cwd).expanduser().resolve()
            if not target_dir.is_dir():
                die(f"目录不存在: {args.cwd}")
            os.chdir(target_dir)
        return args.func(args)
    except PermissionError as exc:
        die(
            f"权限受限，无法访问所需文件或可执行程序（{exc}）。"
            "若当前运行在沙箱内（如 agy 默认沙箱），请放开沙箱（BypassSandbox）后重试 hflow。"
        )


if __name__ == "__main__":
    sys.exit(main())
