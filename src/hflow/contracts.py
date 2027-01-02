"""Frozen shared contracts for hflow v3 (3-layer substrate + 5 formations + OPC OS v2.0 compat).

Stdlib-only Python 3.10+ so it bundles cleanly into single-file ~/.local/bin/hflow.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, fields
import hashlib
import json
import ntpath
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import urlsplit
import uuid

HFLOW_VERSION = "3.0.0"
SCHEMA_VERSION = 1
GRAPH_SCHEMA_VERSION = 1

GRAPH_SCOPE_KINDS: tuple[str, ...] = ("run", "batch", "repo")
GRAPH_NODE_KINDS: tuple[str, ...] = (
    "run",
    "batch",
    "task",
    "attempt",
    "snapshot",
    "selection",
    "checkpoint",
    "verdict",
    "comparison",
)
GRAPH_EDGE_KINDS: tuple[str, ...] = (
    "continues",
    "depends_on",
    "from_base",
    "candidate_result",
    "produces",
    "consumes",
    "audits",
    "compares",
    "mention",
)
GRAPH_PROVENANCE_KINDS: tuple[str, ...] = ("next", "verdict", "sha_handoff")

FORMATION_MODES: tuple[str, ...] = (
    "auto",
    "solo",
    "decompose",
    "race",
    "relay",
    "pair",
    "audit",
)
SHORTCUT_MODES: tuple[str, ...] = ("race", "relay", "pair", "decompose", "audit")
RISK_TIERS: tuple[str, ...] = ("trivial", "low", "medium", "high", "critical")
CLOSEOUT_MODES: tuple[str, ...] = ("manual", "auto_merge", "open_pr")

VERIFY_STATUSES: tuple[str, ...] = ("pass", "fail", "not_run", "timeout", "error")
VERDICT_DECISIONS: tuple[str, ...] = ("pass", "fail", "inconclusive")
VERDICT_KINDS: tuple[str, ...] = (
    "candidate", "navigator", "independent_audit", "mainline", "qa", "summary", "ui_visual", "delivery_judge",
)
AUDIT_SUBSCORE_DIMENSIONS: tuple[str, ...] = ("correctness", "architecture", "edge_cases", "tests")
AUDIT_OVERSIZED_DIFF_TOTAL_LINES: int = 3000
AUDIT_OVERSIZED_DIFF_FILE_LINES: int = 1500
COMPARE_OUTCOMES: tuple[str, ...] = ("match_pass", "match_fail", "mismatch", "stale", "inconclusive")

UI_VERIFY_MODES: tuple[str, ...] = ("off", "auto", "always")
UI_VERIFY_REVIEW_MODES: tuple[str, ...] = ("auto", "hybrid", "video", "keyframes")
UI_VERIFY_ON_FAIL: tuple[str, ...] = ("block", "once", "warn")
UI_VERIFY_BLOCK_ON: tuple[str, ...] = ("p0", "p1", "never")
UI_VERIFY_ON_INCONCLUSIVE: tuple[str, ...] = ("warn", "block")
UI_VERIFY_STATUSES: tuple[str, ...] = ("not_run", "skipped_unavailable", "captured", "capture_error")
UI_VERIFY_RUNNERS: tuple[str, ...] = ("auto", "node", "python")
UI_VERIFY_DRIVERS: tuple[str, ...] = ("playwright", "skydive", "koto")
KOTO_CONFIRM_POLICIES: tuple[str, ...] = ("fail_closed",)
DEFAULT_KOTO_URL = "http://127.0.0.1:8790"
UI_TELEMETRY_SUMMARY_TYPE = "ui_telemetry_summary"

DELIVERY_AUTONOMY_MODES: tuple[str, ...] = ("manual", "judge", "strict")
DELIVERY_AUTONOMY_OPTIONS: tuple[str, ...] = ("auto", "manual", "judge", "strict")
DELIVERY_TARGETS: tuple[str, ...] = (
    "local_commit", "local_merge", "push_branch", "open_pr", "pr_auto_merge", "custom_ship",
)
DELIVERY_SHIP_MODES: tuple[str, ...] = ("shell", "agent")
DELIVERY_DECISIONS: tuple[str, ...] = ("ship", "fix", "ask_human", "abort")
DELIVERY_STATUSES: tuple[str, ...] = (
    "pending", "judging", "closing_out", "pr_waiting", "shipping", "post_verifying",
    "delivered", "needs_fix", "needs_human", "aborted", "cancelled", "failed",
)
DEFAULT_DELIVERY_AUTONOMY = "manual"
DEFAULT_DELIVERY_TARGET = "pr_auto_merge"
DEFAULT_DELIVERY_JUDGE_SLOT = "high"
DEFAULT_DELIVERY_MIN_CONFIDENCE = 0.80
DEFAULT_DELIVERY_MAX_FIX_ROUNDS = 2
DEFAULT_DELIVERY_CI_TIMEOUT_SECS = 900
DEFAULT_DELIVERY_JUDGE_TIMEOUT_SECS = 300
DEFAULT_DELIVERY_STALE_JUDGING_SECS = 900
DEFAULT_DELIVERY_REUSE_QA_VERDICT = True

RUN_STATUSES: tuple[str, ...] = (
    "planned",
    "preflight",
    "running",
    "paused",
    "awaiting_closeout",
    "completed",
    "failed",
    "blocked",
    "cancelled",
)
TASK_STATUSES: tuple[str, ...] = (
    "queued",
    "runnable",
    "claimed",
    "running",
    "delivered",
    "verified",
    "accepted",
    "integrated",
    "blocked",
    "failed",
    "cancelled",
    "superseded",
)

# Canonical Event Types (L1 Event Comms)
EVENT_TYPES: tuple[str, ...] = (
    "run.created",
    "briefing.ready",
    "board.updated",
    "job.started",
    "job.finished",
    "delivery.ready",
    "mention.sent",
    "mention.acked",
    "note.added",
    "next.published",
    "next.consumed",
    "artifact.published",
    "verify.finished",
    "ui_verify.finished",
    "verdict.submitted",
    "verdict.compared",
    "selection.decided",
    "integration.intent",
    "merge.announced",
    "pr.opened",
    "delivery.started",
    "delivery.judged",
    "delivery.shipped",
    "delivery.escalated",
    "delivery.failed",
    "escalation.triggered",
    "runner.failover",
    "speculative.started",
    "speculative.audited",
    "speculative.rejected",
    "speculative.won",
    "run.paused",
    "run.finished",
    # OPC OS v2.0 compatible aliases (emitted in NDJSON projection)
    "formation_resolved",
    "worker_spawned",
    "worker_completed",
    "qa_round_start",
    "verify_result",
    "ui_verify_result",
    "audit_result",
    "qa_escalation",
    "qa_fix_dispatched",
    "qa_passed",
    "qa_exhausted",
    "race_winner_selected",
    "relay_checkpoint",
    "pair_turn",
    "closeout_started",
    "closeout_completed",
    "execution_finished",
    "research.initialized",
    "research.indexed",
    "research.promoted",
    "research.salvaged",
)

# Worker boundary enforcement (global main() entrypoint guard)
CONTROL_PLANE_COMMANDS: frozenset[str] = frozenset({
    "spawn",
    "run",
    "race",
    "relay",
    "pair",
    "decompose",
    "audit",
    "retry",
    "fix",
    "merge",
    "close",
    "closeout",
    "stop",
    "deliver",
    "sync-nodes",
    "nodes",
    "doctor",
    "cursor-models",
    "tail",
    "verify",
    "switch",
    "resume",
    "graph",
    "watch",
    "ui",
    "models",
    "rules",
    "config",
    "selftest",
    "evolve",
    "retro",
    "ui-verify",
    "prune",
    "agy-switch",
    "executors",
    "compute",
    "sound",
})

WORKER_DATA_PLANE_COMMANDS: frozenset[str] = frozenset({
    "mention",
    "note",
    "wait",
    "artifact",
    "verdict",
    "board",
    "status",
    "research",
})

WORKER_BLOCKED_SUBCOMMANDS: frozenset[tuple[str, str]] = frozenset({
    ("board", "apply"),
    ("verdict", "compare"),
    ("research", "init"),
    ("research", "index"),
    ("research", "promote"),
})

# Standard exit codes
EXIT_OK = 0
EXIT_FAILED = 1
EXIT_INVALID_INPUT = 2
EXIT_FORBIDDEN = 3
EXIT_TIMEOUT = 4
EXIT_COMPAT_ERROR = 5
EXIT_CONFLICT = 6

DEFAULT_MAX_FIX_ROUNDS = 2
DEFAULT_MAX_QUOTA_FAILOVERS = 2
MAX_QUOTA_FAILOVERS = 8
DEFAULT_QUOTA_EXHAUSTED_BACKOFF_SECS = 1800
DEFAULT_MAX_CONCURRENT_JOBS = 16
MIN_CONCURRENT_JOBS = 1
MAX_CONCURRENT_JOBS = 64
EXECUTION_PROFILES: tuple[str, ...] = ("balanced", "turbo")
EXECUTION_PROFILE_OPTIONS: tuple[str, ...] = ("auto", "balanced", "turbo")
DEFAULT_EXECUTION_PROFILE = "balanced"
TURBO_DEFAULT_MAX_CONCURRENT_JOBS = 32
TURBO_DEFAULT_RACE_CANDIDATES = 5
TURBO_SPECULATIVE_REPAIR_RUNNERS = 2
TURBO_INTERNAL_MULTI_AGENT_RANGE: tuple[int, int] = (4, 8)
SPECULATIVE_REPAIR_MODES: tuple[str, ...] = ("quality_gated", "best_of_all")
DEFAULT_SPECULATIVE_REPAIR_MODE = "quality_gated"
DEFAULT_SPECULATIVE_REPAIR_MIN_SCORE = 0.85
DEFAULT_MIN_RACE_QUALITY_SCORE = 0.70
DEFAULT_MIN_QUALITY_RELIABILITY = 0.65
DEFAULT_MIN_RELIABILITY_SAMPLES = 3
DEFAULT_GIT_HUB_HOST = ""
DEFAULT_GIT_HUB_BASE = "~/hflow-git-hub"

WORKER_VIEW_MODES: tuple[str, ...] = ("hidden", "split", "tabs")
WORKER_VIEW_OPTIONS: tuple[str, ...] = ("auto", "hidden", "split", "tabs")
DEFAULT_WORKER_VIEW = "hidden"

# User-local config override env vars (optional, keeps personal hosts/models out of git)
ENV_HFLOW_GIT_HUB_HOST = "HFLOW_GIT_HUB_HOST"
ENV_HFLOW_GIT_HUB_BASE = "HFLOW_GIT_HUB_BASE"
ENV_HFLOW_MAX_CONCURRENT = "HFLOW_MAX_CONCURRENT_JOBS"
ENV_HFLOW_PROFILE = "HFLOW_PROFILE"
ENV_HFLOW_TURBO = "HFLOW_TURBO"
ENV_HFLOW_VIEW = "HFLOW_VIEW"
ENV_HFLOW_DELIVERY = "HFLOW_DELIVERY"
ENV_HFLOW_DELIVERY_TARGET = "HFLOW_DELIVERY_TARGET"
ENV_HFLOW_DELIVERY_INBOX = "HFLOW_DELIVERY_INBOX"
ENV_HFLOW_DELIVERY_JUDGE_TIMEOUT = "HFLOW_DELIVERY_JUDGE_TIMEOUT_SECS"
ENV_HFLOW_UI_VERIFY = "HFLOW_UI_VERIFY"
ENV_HFLOW_UI_VERIFY_REVIEWER = "HFLOW_UI_VERIFY_REVIEWER"
ENV_HFLOW_UI_VERIFY_MODEL = "HFLOW_UI_VERIFY_MODEL"
ENV_HFLOW_UI_VERIFY_EFFORT = "HFLOW_UI_VERIFY_EFFORT"
ENV_HFLOW_KOTO_URL = "HFLOW_KOTO_URL"
ENV_HFLOW_COMPUTE_POOL = "HFLOW_COMPUTE_POOL"
ENV_HFLOW_VERIFY_HOST = "HFLOW_VERIFY_HOST"
ENV_HFLOW_UI_HOST = "HFLOW_UI_HOST"
ENV_HFLOW_SRE_WEBHOOK_URL = "HFLOW_SRE_WEBHOOK_URL"
ENV_HFLOW_SRE_TOKEN_ENV = "HFLOW_SRE_TOKEN_ENV"
ENV_HFLOW_SRE_TOKEN_FILE = "HFLOW_SRE_TOKEN_FILE"
ENV_HFLOW_DISABLE_WATCHDOG = "HFLOW_DISABLE_WATCHDOG"
ENV_HFLOW_DISABLE_EVOLVE = "HFLOW_DISABLE_EVOLVE"
ENV_HFLOW_EVOLVE_NOTIFY = "HFLOW_EVOLVE_NOTIFY"
ENV_HFLOW_SOUND = "HFLOW_SOUND"
ENV_HFLOW_SOUND_FILE = "HFLOW_SOUND_FILE"
ENV_HFLOW_SOUND_TRIGGERS = "HFLOW_SOUND_TRIGGERS"
ENV_HFLOW_REVIEW_WORKER = "HFLOW_REVIEW_WORKER"
ENV_HFLOW_SELFTEST = "HFLOW_SELFTEST"
ENV_HFLOW_RESEARCH_DIR = "HFLOW_RESEARCH_DIR"
ENV_HFLOW_RESEARCH_CONTEXT = "HFLOW_RESEARCH_CONTEXT"

DEFAULT_RESEARCH_DIR = "docs/research"
RESEARCH_PRIVACY_MODES: tuple[str, ...] = ("block", "warn", "off")
DEFAULT_RESEARCH_INJECT_DIRECTIVE = True
DEFAULT_RESEARCH_INJECT_CONTEXT = True
DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS = 8
DEFAULT_RESEARCH_MAX_CONTEXT_CHARS = 1600
DEFAULT_RESEARCH_AUTO_INDEX_ON_CLOSEOUT = True
DEFAULT_RESEARCH_PRIVACY_CHECK = "block"
DEFAULT_RESEARCH_PRESERVE_RACE_LOSERS = True
FORBIDDEN_RESEARCH_ROOTS: frozenset[str] = frozenset({
    ".git", ".hflow", ".claude", ".codex", ".cursor", ".gemini", ".grok", ".omp", ".agent-state",
    "node_modules", ".venv", "venv", "__pycache__", "dist", "build",
})

EVOLVE_NOTIFY_MODES: tuple[str, ...] = ("inbox", "terminal", "off")
DEFAULT_EVOLVE_NOTIFY = "inbox"

SOUND_PRESETS: tuple[str, ...] = ("cow-mooing",)
SOUND_TRIGGERS: tuple[str, ...] = ("deliver", "closeout", "run", "audit", "v1_batch")
DEFAULT_SOUND_ENABLED = True
DEFAULT_SOUND_PRESET = "cow-mooing"
DEFAULT_SOUND_ON_FAILURE = False
DEFAULT_SOUND_TRIGGERS: tuple[str, ...] = ("deliver", "closeout")

COMPUTE_POOL_MODES: tuple[str, ...] = ("off", "auto", "remote")
DEFAULT_COMPUTE_MIN_FREE_MEM_MB = 1024
DEFAULT_COMPUTE_MIN_FREE_DISK_MB = 5120
DEFAULT_VERIFY_CACHE_TTL_SECS = 86400
DEFAULT_COMPUTE_CIRCUIT_COOLDOWN_SECS = 300
DEFAULT_COMPUTE_REMOTE_TIMEOUT_SECS = 600
DEFAULT_SRE_TOKEN_ENV = "AEGIS_WEBHOOK_TOKEN"
DEFAULT_SRE_WEBHOOK_TIMEOUT_SECS = 5
_SRE_TOKEN_ENV_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SRE_NODE_KEY_RE = re.compile(r"^[A-Za-z0-9._@-]{1,128}$")
_SRE_NODE_VALUE_RE = re.compile(r"^[A-Za-z0-9._@:/-]{1,192}$")
_SRE_NODE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._@-]+$")

# Bound Worker session environment variable names
ENV_HFLOW_HOME = "HFLOW_HOME"
ENV_HFLOW_WORKER = "HFLOW_WORKER"
ENV_HFLOW_RUN_ID = "HFLOW_RUN_ID"
ENV_HFLOW_TASK_ID = "HFLOW_TASK_ID"
ENV_HFLOW_ATTEMPT_ID = "HFLOW_ATTEMPT_ID"
ENV_HFLOW_ACTOR = "HFLOW_ACTOR"
ENV_HFLOW_ROLE = "HFLOW_ROLE"
ENV_HFLOW_LEDGER_DB = "HFLOW_LEDGER_DB"


def utc_now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def new_id(prefix: str = "") -> str:
    tok = uuid.uuid4().hex[:12]
    return f"{prefix}-{tok}" if prefix else tok


def hflow_home() -> Path:
    raw = os.environ.get(ENV_HFLOW_HOME)
    if raw:
        return Path(raw).expanduser().resolve()
    return (Path.home() / ".herdr" / "hflow").resolve()


def default_ledger_path() -> Path:
    raw = os.environ.get(ENV_HFLOW_LEDGER_DB)
    if raw:
        return Path(raw).expanduser().resolve()
    return hflow_home() / "ledger.db"


def load_user_config() -> dict[str, Any]:
    """Read optional machine-local JSON overrides from `$HFLOW_HOME/config.json`."""
    path = hflow_home() / "config.json"
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, ValueError):
        return {}


def default_git_hub_host() -> str:
    env = os.environ.get(ENV_HFLOW_GIT_HUB_HOST)
    if env is not None:
        return env.strip()
    cfg = load_user_config().get("git_hub_host")
    return str(cfg).strip() if isinstance(cfg, str) else DEFAULT_GIT_HUB_HOST


def default_git_hub_base() -> str:
    env = os.environ.get(ENV_HFLOW_GIT_HUB_BASE)
    if env is not None and env.strip():
        return env.strip()
    cfg = load_user_config().get("git_hub_base")
    if isinstance(cfg, str) and cfg.strip():
        return cfg.strip()
    return DEFAULT_GIT_HUB_BASE


def _clamp_concurrency(value: Any, fallback: int = DEFAULT_MAX_CONCURRENT_JOBS) -> int:
    if isinstance(value, bool):
        return fallback
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return fallback
    if parsed < MIN_CONCURRENT_JOBS:
        return MIN_CONCURRENT_JOBS
    if parsed > MAX_CONCURRENT_JOBS:
        return MAX_CONCURRENT_JOBS
    return parsed


def default_max_concurrent_jobs() -> int:
    env = os.environ.get(ENV_HFLOW_MAX_CONCURRENT)
    if env is not None and env.strip():
        return _clamp_concurrency(env.strip(), DEFAULT_MAX_CONCURRENT_JOBS)
    cfg = load_user_config().get("default_max_concurrent")
    if cfg is not None:
        return _clamp_concurrency(cfg, DEFAULT_MAX_CONCURRENT_JOBS)
    return DEFAULT_MAX_CONCURRENT_JOBS


def normalize_machine_concurrency(raw: Any) -> dict[str, int]:
    if not isinstance(raw, dict):
        return {}
    out: dict[str, int] = {}
    for key, value in raw.items():
        host = str(key or "").strip()
        if not host or value is None or isinstance(value, bool):
            continue
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            continue
        if parsed <= 0:
            continue
        norm = "local" if host.lower() in ("local", "auto") else host
        out[norm] = _clamp_concurrency(parsed, DEFAULT_MAX_CONCURRENT_JOBS)
    return out


def default_machine_concurrency() -> dict[str, int]:
    return normalize_machine_concurrency(load_user_config().get("machine_concurrency"))


def default_worker_view(config: dict[str, Any] | None = None) -> str:
    """Resolve effective default worker view (`hidden` | `split` | `tabs`)."""
    env = os.environ.get(ENV_HFLOW_VIEW)
    if env is not None and env.strip():
        norm = env.strip().lower()
        if norm in WORKER_VIEW_MODES:
            return norm
    cfg = config if isinstance(config, dict) else load_user_config()
    raw = cfg.get("default_view", cfg.get("worker_view"))
    if isinstance(raw, str):
        norm = raw.strip().lower()
        if norm in WORKER_VIEW_MODES:
            return norm
    return DEFAULT_WORKER_VIEW


def resolve_worker_view(requested: str | None = None, *, config: dict[str, Any] | None = None) -> str:
    """Resolve a requested view (`auto` | `hidden` | `split` | `tabs`) to a concrete placement mode."""
    if isinstance(requested, str):
        norm = requested.strip().lower()
        if norm in WORKER_VIEW_MODES:
            return norm
    return default_worker_view(config=config)


def execution_profile_config(config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Read validated machine-local execution profile (`balanced` | `turbo`) and Turbo tuning.

    Hard safety invariants enforced regardless of config:
    - ``local_only`` is always ``True`` (Turbo never auto-spills to remote SSH hosts).
    - ``allow_fast_models`` is always ``False`` (Turbo never enables ``*-fast`` / ``build-fast`` models).
    """
    cfg = config if isinstance(config, dict) else load_user_config()
    raw_profile = cfg.get("execution_profile", cfg.get("profile", DEFAULT_EXECUTION_PROFILE))
    turbo_data: dict[str, Any] = {}
    if isinstance(raw_profile, dict):
        turbo_data.update(raw_profile)
        raw_profile = raw_profile.get("profile", raw_profile.get("mode", DEFAULT_EXECUTION_PROFILE))
    if isinstance(cfg.get("turbo"), dict):
        turbo_data.update(cfg["turbo"])

    profile = str(raw_profile or DEFAULT_EXECUTION_PROFILE).strip().lower()
    if profile not in EXECUTION_PROFILES:
        profile = DEFAULT_EXECUTION_PROFILE

    env_turbo = os.environ.get(ENV_HFLOW_TURBO)
    if env_turbo is not None and env_turbo.strip():
        norm_t = env_turbo.strip().lower()
        if norm_t in ("1", "true", "yes", "on", "turbo"):
            profile = "turbo"
        elif norm_t in ("0", "false", "no", "off", "balanced"):
            profile = "balanced"

    env_profile = os.environ.get(ENV_HFLOW_PROFILE)
    if env_profile is not None and env_profile.strip():
        norm_p = env_profile.strip().lower()
        if norm_p in EXECUTION_PROFILES:
            profile = norm_p

    local_max_concurrent = _clamp_int(
        turbo_data.get("local_max_concurrent", turbo_data.get("localMaxConcurrent", TURBO_DEFAULT_MAX_CONCURRENT_JOBS)),
        low=MIN_CONCURRENT_JOBS,
        high=MAX_CONCURRENT_JOBS,
        fallback=TURBO_DEFAULT_MAX_CONCURRENT_JOBS,
    )
    race_candidates = _clamp_int(
        turbo_data.get("race_candidates", turbo_data.get("raceCandidates", TURBO_DEFAULT_RACE_CANDIDATES)),
        low=2,
        high=MAX_CONCURRENT_JOBS,
        fallback=TURBO_DEFAULT_RACE_CANDIDATES,
    )
    speculative_repair = bool(
        turbo_data.get("speculative_repair", turbo_data.get("speculativeRepair", True))
    )
    speculative_repair_runners = _clamp_int(
        turbo_data.get(
            "speculative_repair_runners",
            turbo_data.get("speculativeRepairRunners", TURBO_SPECULATIVE_REPAIR_RUNNERS),
        ),
        low=2,
        high=4,
        fallback=TURBO_SPECULATIVE_REPAIR_RUNNERS,
    )
    raw_repair_mode = turbo_data.get(
        "speculative_repair_mode",
        turbo_data.get("speculativeRepairMode", DEFAULT_SPECULATIVE_REPAIR_MODE),
    )
    speculative_repair_mode = (
        str(raw_repair_mode).strip().lower()
        if isinstance(raw_repair_mode, str) and raw_repair_mode.strip()
        else DEFAULT_SPECULATIVE_REPAIR_MODE
    )
    if speculative_repair_mode not in SPECULATIVE_REPAIR_MODES:
        speculative_repair_mode = DEFAULT_SPECULATIVE_REPAIR_MODE
    speculative_repair_min_score = _clamp_float(
        turbo_data.get(
            "speculative_repair_min_score",
            turbo_data.get("speculativeRepairMinScore", DEFAULT_SPECULATIVE_REPAIR_MIN_SCORE),
        ),
        low=0.0,
        high=1.0,
        fallback=DEFAULT_SPECULATIVE_REPAIR_MIN_SCORE,
    )
    min_race_quality_score = _clamp_float(
        turbo_data.get(
            "min_race_quality_score",
            turbo_data.get("minRaceQualityScore", DEFAULT_MIN_RACE_QUALITY_SCORE),
        ),
        low=0.0,
        high=1.0,
        fallback=DEFAULT_MIN_RACE_QUALITY_SCORE,
    )
    min_quality_reliability = _clamp_float(
        turbo_data.get(
            "min_quality_reliability",
            turbo_data.get("minQualityReliability", DEFAULT_MIN_QUALITY_RELIABILITY),
        ),
        low=0.0,
        high=1.0,
        fallback=DEFAULT_MIN_QUALITY_RELIABILITY,
    )
    parallel_qa = bool(turbo_data.get("parallel_qa", turbo_data.get("parallelQa", True)))
    parallel_worktree_prep = bool(
        turbo_data.get("parallel_worktree_prep", turbo_data.get("parallelWorktreePrep", True))
    )
    return {
        "profile": profile,
        "local_max_concurrent": local_max_concurrent,
        "race_candidates": race_candidates,
        "speculative_repair": speculative_repair,
        "speculative_repair_runners": speculative_repair_runners,
        "speculative_repair_mode": speculative_repair_mode,
        "speculative_repair_min_score": speculative_repair_min_score,
        "min_race_quality_score": min_race_quality_score,
        "min_quality_reliability": min_quality_reliability,
        "parallel_qa": parallel_qa,
        "parallel_worktree_prep": parallel_worktree_prep,
        "local_only": True,
        "allow_fast_models": False,
    }


def default_execution_profile(config: dict[str, Any] | None = None) -> str:
    """Resolve effective default execution profile (`balanced` | `turbo`)."""
    return execution_profile_config(config=config)["profile"]


def resolve_execution_profile(
    requested: str | None = None,
    *,
    turbo: bool | None = None,
    config: dict[str, Any] | None = None,
) -> str:
    """Resolve an execution profile request (`auto` | `balanced` | `turbo`) plus optional --turbo flag."""
    if turbo is True:
        return "turbo"
    if isinstance(requested, str):
        norm = requested.strip().lower()
        if norm in EXECUTION_PROFILES:
            return norm
    return default_execution_profile(config=config)


def resolve_effective_concurrency_limit(
    host_alias: str,
    *,
    profile: str = DEFAULT_EXECUTION_PROFILE,
    machine_limits: dict[str, int] | None = None,
    default_limit: int | None = None,
    local_limit_override: int | None = None,
    is_local: bool = False,
    config: dict[str, Any] | None = None,
) -> int:
    """Resolve a host's limit, applying any explicit local override before the Turbo default."""
    key = (host_alias or "local").strip().lower() or "local"
    local_key = key in ("local", "auto")
    local_host = is_local or local_key
    base = resolve_machine_concurrency_limit(host_alias, machine_limits, default_limit)
    if local_host and local_limit_override is not None:
        return _clamp_concurrency(local_limit_override, base)
    if local_host and str(profile or "").strip().lower() == "turbo":
        if not local_key:
            base = max(base, resolve_machine_concurrency_limit("local", machine_limits, default_limit))
        turbo_cap = execution_profile_config(config=config)["local_max_concurrent"]
        return _clamp_concurrency(max(base, turbo_cap), turbo_cap)
    return base


def delivery_config(config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Read validated machine-local autonomous delivery & Release Judge settings."""
    cfg = config if isinstance(config, dict) else load_user_config()
    raw = cfg.get("delivery")
    data = raw if isinstance(raw, dict) else {}

    autonomy = str(data.get("autonomy", DEFAULT_DELIVERY_AUTONOMY) or DEFAULT_DELIVERY_AUTONOMY).strip().lower()
    if autonomy not in DELIVERY_AUTONOMY_MODES:
        autonomy = DEFAULT_DELIVERY_AUTONOMY
    env_autonomy = os.environ.get(ENV_HFLOW_DELIVERY)
    if env_autonomy is not None and env_autonomy.strip():
        norm = env_autonomy.strip().lower()
        if norm in DELIVERY_AUTONOMY_MODES:
            autonomy = norm

    default_target = str(
        data.get("default_target", data.get("defaultTarget", DEFAULT_DELIVERY_TARGET)) or DEFAULT_DELIVERY_TARGET
    ).strip().lower()
    if default_target not in DELIVERY_TARGETS:
        default_target = DEFAULT_DELIVERY_TARGET
    env_target = os.environ.get(ENV_HFLOW_DELIVERY_TARGET)
    if env_target is not None and env_target.strip():
        norm_t = env_target.strip().lower()
        if norm_t in DELIVERY_TARGETS:
            default_target = norm_t

    judge_slot = str(data.get("judge_slot", data.get("judgeSlot", DEFAULT_DELIVERY_JUDGE_SLOT)) or DEFAULT_DELIVERY_JUDGE_SLOT).strip()
    dual_for_high_risk = bool(data.get("dual_for_high_risk", data.get("dualForHighRisk", True)))
    min_confidence = _clamp_float(
        data.get("min_confidence", data.get("minConfidence", DEFAULT_DELIVERY_MIN_CONFIDENCE)),
        low=0.0, high=1.0, fallback=DEFAULT_DELIVERY_MIN_CONFIDENCE,
    )
    max_fix_rounds = _clamp_int(
        data.get("max_fix_rounds", data.get("maxFixRounds", DEFAULT_DELIVERY_MAX_FIX_ROUNDS)),
        low=0, high=10, fallback=DEFAULT_DELIVERY_MAX_FIX_ROUNDS,
    )
    ci_timeout_secs = _clamp_int(
        data.get("ci_timeout_secs", data.get("ciTimeoutSecs", DEFAULT_DELIVERY_CI_TIMEOUT_SECS)),
        low=30, high=7200, fallback=DEFAULT_DELIVERY_CI_TIMEOUT_SECS,
    )
    judge_timeout_secs = _clamp_int(
        data.get("judge_timeout_secs", data.get("judgeTimeoutSecs", DEFAULT_DELIVERY_JUDGE_TIMEOUT_SECS)),
        low=30, high=1800, fallback=DEFAULT_DELIVERY_JUDGE_TIMEOUT_SECS,
    )
    env_judge_timeout = os.environ.get(ENV_HFLOW_DELIVERY_JUDGE_TIMEOUT)
    if env_judge_timeout is not None and env_judge_timeout.strip():
        judge_timeout_secs = _clamp_int(
            env_judge_timeout.strip(), low=30, high=1800, fallback=judge_timeout_secs,
        )
    notify_inbox = bool(data.get("notify_inbox", data.get("notifyInbox", True)))
    env_inbox = os.environ.get(ENV_HFLOW_DELIVERY_INBOX)
    if env_inbox is not None and env_inbox.strip():
        norm_i = env_inbox.strip().lower()
        if norm_i in ("0", "false", "no", "off"):
            notify_inbox = False
        elif norm_i in ("1", "true", "yes", "on"):
            notify_inbox = True
    notify_on_delivered = bool(data.get("notify_on_delivered", data.get("notifyOnDelivered", False)))
    raw_reuse = data.get("reuse_qa_verdict", data.get("reuseQaVerdict"))
    reuse_qa_verdict = raw_reuse if isinstance(raw_reuse, bool) else DEFAULT_DELIVERY_REUSE_QA_VERDICT
    return {
        "autonomy": autonomy,
        "default_target": default_target,
        "judge_slot": judge_slot,
        "dual_for_high_risk": dual_for_high_risk,
        "min_confidence": min_confidence,
        "max_fix_rounds": max_fix_rounds,
        "ci_timeout_secs": ci_timeout_secs,
        "judge_timeout_secs": judge_timeout_secs,
        "notify_inbox": notify_inbox,
        "notify_on_delivered": notify_on_delivered,
        "reuse_qa_verdict": reuse_qa_verdict,
    }


def _parse_sound_triggers(value: Any, *, fallback: tuple[str, ...] = DEFAULT_SOUND_TRIGGERS) -> list[str]:
    if isinstance(value, str):
        raw_text = value.strip().lower()
        if raw_text in ("none", "off", ""):
            return []
        items = [part.strip().lower() for part in raw_text.split(",")]
    elif isinstance(value, (list, tuple)):
        if not value:
            return []
        items = [str(item).strip().lower() for item in value if isinstance(item, str)]
    else:
        return list(fallback)
    deduped: list[str] = []
    for item in items:
        if item in SOUND_TRIGGERS and item not in deduped:
            deduped.append(item)
    return deduped if deduped or (isinstance(value, (list, tuple)) and not items) else list(fallback)


def sound_config(
    config: dict[str, Any] | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Read validated machine-local completion sound notification settings."""
    cfg = config if isinstance(config, dict) else load_user_config()
    raw = cfg.get("sound")
    data = raw if isinstance(raw, dict) else {}
    environ = os.environ if env is None else env

    enabled = data.get("enabled", DEFAULT_SOUND_ENABLED)
    if not isinstance(enabled, bool):
        enabled = DEFAULT_SOUND_ENABLED
    env_sound = environ.get(ENV_HFLOW_SOUND)
    if env_sound is not None and env_sound.strip():
        norm = env_sound.strip().lower()
        if norm in ("0", "false", "no", "off"):
            enabled = False
        elif norm in ("1", "true", "yes", "on"):
            enabled = True

    sound = str(data.get("sound", DEFAULT_SOUND_PRESET) or DEFAULT_SOUND_PRESET).strip().lower()
    if sound not in SOUND_PRESETS:
        sound = DEFAULT_SOUND_PRESET

    custom_file = _coerce_str_path(data.get("custom_file", data.get("customFile", data.get("file", ""))))
    env_file = environ.get(ENV_HFLOW_SOUND_FILE)
    if env_file is not None and env_file.strip():
        candidate = env_file.strip()
        if candidate.lower() in SOUND_PRESETS:
            sound = candidate.lower()
            custom_file = ""
        else:
            custom_file = candidate

    on_failure = data.get("on_failure", data.get("onFailure", DEFAULT_SOUND_ON_FAILURE))
    if not isinstance(on_failure, bool):
        on_failure = DEFAULT_SOUND_ON_FAILURE

    if "triggers" in data:
        triggers = _parse_sound_triggers(data.get("triggers"))
    else:
        triggers = list(DEFAULT_SOUND_TRIGGERS)
    env_triggers = environ.get(ENV_HFLOW_SOUND_TRIGGERS)
    if env_triggers is not None and env_triggers.strip():
        triggers = _parse_sound_triggers(env_triggers, fallback=tuple(triggers))

    return {
        "enabled": enabled,
        "sound": sound,
        "custom_file": custom_file,
        "on_failure": on_failure,
        "triggers": triggers,
    }


def _coerce_bool(value: Any, default: bool) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return bool(value)
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("1", "true", "yes", "on"):
            return True
        if lowered in ("0", "false", "no", "off"):
            return False
    return default


def _clamp_int(value: Any, *, low: int, high: int, fallback: int) -> int:
    if isinstance(value, bool):
        return fallback
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return fallback
    return max(low, min(high, parsed))


def _string_list(value: Any) -> list[str]:
    """Accept one non-empty string or a list of strings; strip and drop empties."""
    if isinstance(value, str):
        items = [value]
    elif isinstance(value, (list, tuple)):
        items = list(value)
    else:
        return []
    cleaned: list[str] = []
    for item in items:
        if not isinstance(item, str):
            continue
        text = item.strip()
        if text:
            cleaned.append(text)
    return cleaned


def _coerce_str_path(value: Any) -> str:
    """Coerce a string or PathLike into a stripped path string; return '' otherwise."""
    if isinstance(value, os.PathLike):
        value = os.fspath(value)
    return value.strip() if isinstance(value, str) else ""


def _coerce_path_list(value: Any) -> list[str]:
    """Accept one path string/PathLike or a sequence of them; strip, drop empties, deduplicate."""
    if isinstance(value, (str, os.PathLike)):
        items: Sequence[Any] = (value,)
    elif isinstance(value, (list, tuple)):
        items = value
    else:
        return []
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in items:
        text = _coerce_str_path(item)
        if text and text not in seen:
            seen.add(text)
            cleaned.append(text)
    return cleaned


def normalize_ui_verify_driver(value: Any, *, fallback: str = "playwright") -> str:
    """Validate a UI verification driver against `UI_VERIFY_DRIVERS`, falling back safely."""
    default = fallback if fallback in UI_VERIFY_DRIVERS else "playwright"
    if not isinstance(value, str):
        return default
    norm = value.strip().lower()
    return norm if norm in UI_VERIFY_DRIVERS else default


def normalize_koto_confirm_policy(value: Any, *, fallback: str = "fail_closed") -> str:
    """Validate a Koto confirmation policy against `KOTO_CONFIRM_POLICIES`, failing closed."""
    default = fallback if fallback in KOTO_CONFIRM_POLICIES else "fail_closed"
    if not isinstance(value, str):
        return default
    norm = value.strip().lower().replace("-", "_")
    return norm if norm in KOTO_CONFIRM_POLICIES else default


def _clamp_float(value: Any, *, low: float, high: float, fallback: float) -> float:
    if isinstance(value, bool):
        return fallback
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return fallback
    if parsed != parsed or parsed == float("inf") or parsed == float("-inf"):  # NaN / Inf
        return fallback
    return max(low, min(high, parsed))


def normalize_research_root_dir(raw: Any) -> str:
    """Return a safe repo-relative research directory, or '' when the value is unusable."""
    if not isinstance(raw, str):
        return ""
    text = raw.strip()
    if not text or "\0" in text or any(ord(char) < 32 for char in text):
        return ""
    if text.startswith(("/", "\\")):
        return ""
    drive, _ = ntpath.splitdrive(text)
    if drive or text.startswith(("//", "\\\\")):
        return ""
    parts: list[str] = []
    for part in text.replace("\\", "/").split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            return ""
        parts.append(part)
    if not parts:
        return ""
    normalized = "/".join(parts)
    if ntpath.splitdrive(normalized)[0] or any(ntpath.splitdrive(part)[0] for part in parts):
        return ""
    if any(part.lower() in FORBIDDEN_RESEARCH_ROOTS for part in parts):
        return ""
    return normalized


def research_config(config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Read validated machine-local project research persistence settings."""
    cfg = config if isinstance(config, dict) else load_user_config()
    raw = cfg.get("research")
    data = raw if isinstance(raw, dict) else {}

    default_dir = DEFAULT_RESEARCH_DIR
    raw_dir = data.get(
        "default_dir",
        data.get("defaultDir", data.get("root_dir", data.get("rootDir", DEFAULT_RESEARCH_DIR))),
    )
    normalized = normalize_research_root_dir(raw_dir) if isinstance(raw_dir, str) else ""
    if normalized:
        default_dir = normalized

    inject_directive = data.get("inject_directive", data.get("injectDirective", DEFAULT_RESEARCH_INJECT_DIRECTIVE))
    if not isinstance(inject_directive, bool):
        inject_directive = DEFAULT_RESEARCH_INJECT_DIRECTIVE
    inject_context = data.get("inject_context", data.get("injectContext", DEFAULT_RESEARCH_INJECT_CONTEXT))
    if not isinstance(inject_context, bool):
        inject_context = DEFAULT_RESEARCH_INJECT_CONTEXT
    auto_index = data.get(
        "auto_index_on_closeout",
        data.get("autoIndexOnCloseout", DEFAULT_RESEARCH_AUTO_INDEX_ON_CLOSEOUT),
    )
    if not isinstance(auto_index, bool):
        auto_index = DEFAULT_RESEARCH_AUTO_INDEX_ON_CLOSEOUT
    preserve_losers = data.get(
        "preserve_race_losers",
        data.get("preserveRaceLosers", DEFAULT_RESEARCH_PRESERVE_RACE_LOSERS),
    )
    if not isinstance(preserve_losers, bool):
        preserve_losers = DEFAULT_RESEARCH_PRESERVE_RACE_LOSERS

    max_topics = _clamp_int(
        data.get("max_context_topics", data.get("maxContextTopics", DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS)),
        low=0, high=50, fallback=DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS,
    )
    max_chars = _clamp_int(
        data.get("max_context_chars", data.get("maxContextChars", DEFAULT_RESEARCH_MAX_CONTEXT_CHARS)),
        low=0, high=8000, fallback=DEFAULT_RESEARCH_MAX_CONTEXT_CHARS,
    )
    privacy_check = str(
        data.get("privacy_check", data.get("privacyCheck", DEFAULT_RESEARCH_PRIVACY_CHECK))
        or DEFAULT_RESEARCH_PRIVACY_CHECK
    ).strip().lower()
    if privacy_check not in RESEARCH_PRIVACY_MODES:
        privacy_check = DEFAULT_RESEARCH_PRIVACY_CHECK
    return {
        "default_dir": default_dir,
        "inject_directive": inject_directive,
        "inject_context": inject_context,
        "max_context_topics": max_topics,
        "max_context_chars": max_chars,
        "auto_index_on_closeout": auto_index,
        "privacy_check": privacy_check,
        "preserve_race_losers": preserve_losers,
    }


def ui_verify_config(config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Read validated machine-local UI video verification settings with env overrides."""
    cfg = config if isinstance(config, dict) else load_user_config()
    raw = cfg.get("ui_verify")
    data = raw if isinstance(raw, dict) else {}

    raw_mode = str(data.get("mode", "auto") or "auto").strip().lower()
    if raw_mode not in UI_VERIFY_MODES:
        raw_mode = "auto"

    env_mode = os.environ.get(ENV_HFLOW_UI_VERIFY)
    if env_mode is not None and env_mode.strip():
        norm = env_mode.strip().lower()
        if norm in ("0", "false", "no", "off"):
            raw_mode = "off"
        elif norm in ("1", "true", "yes", "always"):
            raw_mode = "always"
        elif norm == "auto":
            raw_mode = "auto"

    reviewer = str(data.get("reviewer", "") or "").strip()
    env_reviewer = os.environ.get(ENV_HFLOW_UI_VERIFY_REVIEWER)
    if env_reviewer is not None and env_reviewer.strip():
        reviewer = env_reviewer.strip()

    review_mode = str(
        data.get("review_mode", data.get("reviewMode", "auto")) or "auto"
    ).strip().lower()
    if review_mode not in UI_VERIFY_REVIEW_MODES:
        review_mode = "auto"

    max_duration = _clamp_int(
        data.get("max_duration_secs", data.get("maxDurationSecs", 20)),
        low=5,
        high=300,
        fallback=20,
    )

    block_on = str(data.get("block_on", data.get("blockOn", "p0")) or "p0").strip().lower()
    if block_on not in UI_VERIFY_BLOCK_ON:
        block_on = "p0"

    return {
        "mode": raw_mode,
        "reviewer": reviewer,
        "review_mode": review_mode,
        "max_duration_secs": max_duration,
        "block_on": block_on,
        "dual_review": bool(data.get("dual_review", data.get("dualReview", False))),
        "cleanup_raw_capture": bool(data.get("cleanup_raw_capture", data.get("cleanupRawCapture", True))),
    }


def compute_pool_config(config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Read validated machine-local remote compute pool settings with env overrides."""
    cfg = config if isinstance(config, dict) else load_user_config()
    raw = cfg.get("compute_pool")
    data = raw if isinstance(raw, dict) else {}

    enabled = bool(data.get("enabled", False))
    raw_mode = str(data.get("mode", "") or "").strip().lower()
    if raw_mode not in COMPUTE_POOL_MODES:
        raw_mode = "auto" if enabled else "off"

    env_pool = os.environ.get(ENV_HFLOW_COMPUTE_POOL)
    if env_pool is not None and env_pool.strip():
        norm = env_pool.strip().lower()
        if norm in ("0", "false", "no", "off"):
            enabled = False
            raw_mode = "off"
        elif norm in ("1", "true", "yes", "auto"):
            enabled = True
            raw_mode = "auto"
        elif norm == "remote":
            enabled = True
            raw_mode = "remote"
    elif raw_mode == "off":
        enabled = False
    else:
        enabled = True

    def _clean_str_list(val: Any) -> list[str]:
        if isinstance(val, str):
            items = [part.strip() for part in val.split(",") if part.strip()]
        elif isinstance(val, (list, tuple, set)):
            items = [str(part).strip() for part in val if str(part).strip()]
        else:
            items = []
        return list(dict.fromkeys(items))

    hosts = _clean_str_list(data.get("hosts", []))
    exclude_hosts = _clean_str_list(data.get("exclude_hosts", data.get("excludeHosts", [])))

    raw_slots = data.get("max_slots", data.get("maxSlots", {}))
    max_slots: dict[str, int] = {}
    if isinstance(raw_slots, dict):
        for host_key, slot_val in raw_slots.items():
            alias = str(host_key).strip()
            if not alias:
                continue
            max_slots[alias] = _clamp_int(slot_val, low=1, high=MAX_CONCURRENT_JOBS, fallback=2)

    raw_wsl = data.get("host_wsl_distros", data.get("hostWslDistros", {}))
    host_wsl_distros: dict[str, str] = {}
    if isinstance(raw_wsl, dict):
        for host_key, distro_val in raw_wsl.items():
            alias = str(host_key).strip()
            distro = str(distro_val).strip()
            if alias and distro:
                host_wsl_distros[alias] = distro

    verify_host = str(data.get("verify_host", data.get("verifyHost", "")) or "").strip()
    env_verify_host = os.environ.get(ENV_HFLOW_VERIFY_HOST)
    if env_verify_host is not None and env_verify_host.strip():
        verify_host = env_verify_host.strip()
        if verify_host.lower() != "local" and not enabled:
            enabled = True
            raw_mode = "auto"

    ui_host = str(data.get("ui_host", data.get("uiHost", "auto")) or "auto").strip()
    env_ui_host = os.environ.get(ENV_HFLOW_UI_HOST)
    if env_ui_host is not None and env_ui_host.strip():
        ui_host = env_ui_host.strip()

    return {
        "enabled": enabled,
        "mode": raw_mode,
        "hosts": hosts,
        "exclude_hosts": exclude_hosts,
        "max_slots": max_slots,
        "host_wsl_distros": host_wsl_distros,
        "verify_host": verify_host,
        "ui_host": ui_host,
        "min_free_mem_mb": _clamp_int(
            data.get("min_free_mem_mb", data.get("minFreeMemMb", DEFAULT_COMPUTE_MIN_FREE_MEM_MB)),
            low=128,
            high=1024 * 1024,
            fallback=DEFAULT_COMPUTE_MIN_FREE_MEM_MB,
        ),
        "min_free_disk_mb": _clamp_int(
            data.get("min_free_disk_mb", data.get("minFreeDiskMb", DEFAULT_COMPUTE_MIN_FREE_DISK_MB)),
            low=256,
            high=1024 * 1024 * 10,
            fallback=DEFAULT_COMPUTE_MIN_FREE_DISK_MB,
        ),
        "fallback_local": bool(data.get("fallback_local", data.get("fallbackLocal", True))),
        "verify_cache_enabled": bool(data.get("verify_cache_enabled", data.get("verifyCacheEnabled", True))),
        "verify_cache_ttl_secs": _clamp_int(
            data.get("verify_cache_ttl_secs", data.get("verifyCacheTtlSecs", DEFAULT_VERIFY_CACHE_TTL_SECS)),
            low=60,
            high=86400 * 30,
            fallback=DEFAULT_VERIFY_CACHE_TTL_SECS,
        ),
        "remote_timeout_secs": _clamp_int(
            data.get("remote_timeout_secs", data.get("remoteTimeoutSecs", DEFAULT_COMPUTE_REMOTE_TIMEOUT_SECS)),
            low=15,
            high=7200,
            fallback=DEFAULT_COMPUTE_REMOTE_TIMEOUT_SECS,
        ),
        "circuit_cooldown_secs": _clamp_int(
            data.get("circuit_cooldown_secs", data.get("circuitCooldownSecs", DEFAULT_COMPUTE_CIRCUIT_COOLDOWN_SECS)),
            low=10,
            high=3600,
            fallback=DEFAULT_COMPUTE_CIRCUIT_COOLDOWN_SECS,
        ),
        "shard_verify": bool(data.get("shard_verify", data.get("shardVerify", True))),
    }


def validate_sre_node_key(raw: Any) -> str:
    """Validate an SRE node_map key (SSH host alias)."""
    if not isinstance(raw, str):
        raise ValueError("SRE node_map key must be a string")
    alias = raw.strip(" ")
    if not alias or ".." in alias or not _SRE_NODE_KEY_RE.fullmatch(alias):
        raise ValueError("Invalid SRE node_map key")
    return alias


def is_valid_sre_node_key(value: Any) -> bool:
    """Return True iff `value` is a valid SRE node_map key (SSH host alias)."""
    try:
        validate_sre_node_key(value)
    except ValueError:
        return False
    return True


def validate_sre_node_target(raw: Any) -> str:
    """Validate an SRE node_map value (hostname or AegisFleet target reference)."""
    if not isinstance(raw, str):
        raise ValueError("SRE node_map target must be a string")
    target = raw.strip(" ")
    if (
        not target
        or len(target) > 192
        or ".." in target
        or not _SRE_NODE_VALUE_RE.fullmatch(target)
    ):
        raise ValueError("Invalid SRE node_map target")
    if target.startswith("host:"):
        tail = target[len("host:"):]
        parts = tail.split("/")
        if len(parts) != 3 or any(
            not part
            or part == "."
            or ":" in part
            or ".." in part
            or not _SRE_NODE_SEGMENT_RE.fullmatch(part)
            for part in parts
        ):
            raise ValueError("Invalid SRE node_map target")
        return target
    if target == "." or ":" in target or "/" in target or not _SRE_NODE_SEGMENT_RE.fullmatch(target):
        raise ValueError("Invalid SRE node_map target")
    return target


def is_valid_sre_node_target(value: Any) -> bool:
    """Return True iff `value` is a valid SRE node_map target."""
    try:
        validate_sre_node_target(value)
    except ValueError:
        return False
    return True


def validate_sre_webhook_url(raw: Any, *, allow_empty: bool = False) -> str:
    """Validate an SRE alert webhook URL (http/https only, no query parameters, fragments, or embedded credentials)."""
    text = str(raw or "").strip(" ")
    if not text:
        if allow_empty:
            return ""
        raise ValueError("SRE webhook url cannot be empty")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in text):
        raise ValueError("SRE webhook url must not contain whitespace or control characters")
    try:
        parsed = urlsplit(text)
    except ValueError:
        raise ValueError("Invalid SRE webhook url") from None
    if parsed.scheme.lower() not in ("http", "https"):
        raise ValueError("SRE webhook url must use http or https scheme")
    try:
        hostname = parsed.hostname
    except ValueError:
        raise ValueError("Invalid SRE webhook url") from None
    if not hostname:
        raise ValueError("SRE webhook url must include a hostname")
    try:
        _ = parsed.port
    except ValueError:
        raise ValueError("SRE webhook url has an invalid port") from None
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("SRE webhook url must not contain embedded userinfo/credentials")
    if parsed.fragment or "#" in text:
        raise ValueError("SRE webhook url must not contain a fragment or embedded credentials")
    if parsed.query or "?" in text:
        raise ValueError("SRE webhook url must not contain query parameters or embedded credentials")
    return text


def validate_sre_token_env(raw: Any) -> str:
    """Validate the environment variable name holding the SRE webhook Bearer token."""
    text = str(raw or "").strip()
    if not text or not _SRE_TOKEN_ENV_RE.fullmatch(text):
        raise ValueError(f"Invalid SRE token env var name: {raw!r}")
    return text


def sre_webhook_config(config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Read validated machine-local SRE webhook settings (secret-free) with env overrides."""
    cfg = config if isinstance(config, dict) else load_user_config()
    raw = cfg.get("sre_webhook")
    data = raw if isinstance(raw, dict) else {}

    url = ""
    raw_url = data.get("url", "")
    if isinstance(raw_url, str) and raw_url.strip(" "):
        try:
            url = validate_sre_webhook_url(raw_url)
        except ValueError:
            url = ""

    explicit_enabled = "enabled" in data
    enabled = bool(data.get("enabled", False))

    env_url = os.environ.get(ENV_HFLOW_SRE_WEBHOOK_URL)
    if env_url is not None and env_url.strip(" "):
        try:
            url = validate_sre_webhook_url(env_url)
            if not explicit_enabled:
                enabled = True
        except ValueError:
            pass

    token_env = DEFAULT_SRE_TOKEN_ENV
    raw_token_env = str(data.get("token_env", data.get("tokenEnv", "")) or "").strip()
    if raw_token_env:
        try:
            token_env = validate_sre_token_env(raw_token_env)
        except ValueError:
            token_env = DEFAULT_SRE_TOKEN_ENV
    env_token_env = os.environ.get(ENV_HFLOW_SRE_TOKEN_ENV)
    if env_token_env is not None and env_token_env.strip():
        try:
            token_env = validate_sre_token_env(env_token_env.strip())
        except ValueError:
            pass

    token_file = str(data.get("token_file", data.get("tokenFile", "")) or "").strip()
    env_token_file = os.environ.get(ENV_HFLOW_SRE_TOKEN_FILE)
    if env_token_file is not None and env_token_file.strip():
        token_file = env_token_file.strip()

    timeout_secs = _clamp_int(
        data.get("timeout_secs", data.get("timeoutSecs", DEFAULT_SRE_WEBHOOK_TIMEOUT_SECS)),
        low=1,
        high=30,
        fallback=DEFAULT_SRE_WEBHOOK_TIMEOUT_SECS,
    )

    raw_map = data.get("node_map", data.get("nodeMap", {}))
    node_map: dict[str, str] = {}
    if isinstance(raw_map, dict):
        for k, v in raw_map.items():
            if not isinstance(k, str) or not isinstance(v, str):
                continue
            alias = k.strip(" ")
            target = v.strip(" ")
            if is_valid_sre_node_key(alias) and is_valid_sre_node_target(target):
                node_map[alias] = target

    notify_on_doctor = bool(data.get("notify_on_doctor", data.get("notifyOnDoctor", False)))

    if not url:
        enabled = False

    return {
        "enabled": enabled,
        "url": url,
        "token_env": token_env,
        "token_file": token_file,
        "timeout_secs": timeout_secs,
        "node_map": node_map,
        "notify_on_doctor": notify_on_doctor,
    }


def strip_sre_token_env(
    env: Mapping[str, str] | None = None,
    *,
    extra_token_envs: Sequence[str] = (),
) -> dict[str, str]:
    """Return a copy of `env` (or `os.environ`) with SRE webhook token env vars stripped."""
    source: Mapping[str, str] = os.environ if env is None else env
    cleaned = dict(source)
    names: set[str] = {DEFAULT_SRE_TOKEN_ENV}
    try:
        active = sre_webhook_config().get("token_env")
    except Exception:
        active = None
    if isinstance(active, str) and active.strip():
        names.add(active.strip())
    raw_os = os.environ.get(ENV_HFLOW_SRE_TOKEN_ENV)
    if isinstance(raw_os, str) and raw_os.strip():
        names.add(raw_os.strip())
    if env is not None:
        raw_src = source.get(ENV_HFLOW_SRE_TOKEN_ENV)
        if isinstance(raw_src, str) and raw_src.strip():
            names.add(raw_src.strip())
    for name in extra_token_envs or ():
        if isinstance(name, str) and name.strip():
            names.add(name.strip())
    for name in names:
        cleaned.pop(name, None)
    return cleaned


def resolve_machine_concurrency_limit(
    host_alias: str,
    machine_limits: dict[str, int] | None = None,
    default_limit: int | None = None,
) -> int:
    fallback = _clamp_concurrency(
        default_max_concurrent_jobs() if default_limit is None else default_limit,
        DEFAULT_MAX_CONCURRENT_JOBS,
    )
    limits = default_machine_concurrency() if machine_limits is None else machine_limits
    key = (host_alias or "local").strip() or "local"
    norm_key = "local" if key.lower() in ("local", "auto") else key
    if norm_key in limits:
        return _clamp_concurrency(limits[norm_key], fallback)
    lowered = norm_key.lower()
    for alias, limit in limits.items():
        if alias.lower() == lowered:
            return _clamp_concurrency(limit, fallback)
    return fallback


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_strict_bool(value: Any, *, field_name: str = "value") -> bool:
    if isinstance(value, bool):
        return value
    raise ValueError(f"Expected boolean for {field_name}, got {type(value).__name__}: {value!r}")


@dataclass
class WorkerIdentity:
    """Bound identity for a Worker executing controlled data-plane commands."""

    is_worker: bool = False
    run_id: str = ""
    task_id: str = ""
    attempt_id: str = ""
    actor: str = ""
    role: str = ""

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "WorkerIdentity":
        src = env if env is not None else os.environ
        flag = str(src.get(ENV_HFLOW_WORKER, "")).strip().lower()
        is_w = flag in ("1", "true", "yes", "on")
        return cls(
            is_worker=is_w,
            run_id=str(src.get(ENV_HFLOW_RUN_ID, "")).strip(),
            task_id=str(src.get(ENV_HFLOW_TASK_ID, "")).strip(),
            attempt_id=str(src.get(ENV_HFLOW_ATTEMPT_ID, "")).strip(),
            actor=str(src.get(ENV_HFLOW_ACTOR, "")).strip() or str(src.get(ENV_HFLOW_TASK_ID, "")).strip(),
            role=str(src.get(ENV_HFLOW_ROLE, "")).strip(),
        )

    def to_env_dict(self) -> dict[str, str]:
        return {
            ENV_HFLOW_WORKER: "1",
            ENV_HFLOW_RUN_ID: self.run_id,
            ENV_HFLOW_TASK_ID: self.task_id,
            ENV_HFLOW_ATTEMPT_ID: self.attempt_id,
            ENV_HFLOW_ACTOR: self.actor or self.task_id,
            ENV_HFLOW_ROLE: self.role,
        }


@dataclass
class QaPolicy:
    risk_tier: str = "medium"
    skip_audit: bool = False
    max_fix_rounds: int = DEFAULT_MAX_FIX_ROUNDS
    enable_auto_escalation: bool = True
    enable_quota_failover: bool = True
    max_quota_failovers: int = DEFAULT_MAX_QUOTA_FAILOVERS
    max_duration_secs: int = 3600
    max_cost_usd: float = 25.0
    min_consecutive_passes: int = 1
    safety_command: str = ""
    plateau_delta: float = 0.05
    plateau_switch_rounds: int = 2
    plateau_abort_rounds: int = 3
    severity_gate: bool = True
    non_convergence_abort_rounds: int | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None, risk_tier: str = "medium") -> "QaPolicy":
        data = raw or {}
        tier = str(data.get("riskTier") or data.get("risk_tier") or risk_tier or "medium").lower()
        if tier not in RISK_TIERS:
            tier = "medium"
        skip_audit = bool(data.get("skipAudit", data.get("skip_audit", tier == "trivial")))
        raw_rounds = data.get("maxFixRounds", data.get("max_fix_rounds"))
        max_rounds = (
            DEFAULT_MAX_FIX_ROUNDS
            if raw_rounds is None or isinstance(raw_rounds, bool)
            else int(raw_rounds)
        )
        max_rounds = max(1, min(10, max_rounds))
        raw_max_failovers = data.get(
            "maxQuotaFailovers",
            data.get("max_quota_failovers", DEFAULT_MAX_QUOTA_FAILOVERS),
        )
        try:
            max_failovers = int(raw_max_failovers)
        except (TypeError, ValueError):
            max_failovers = DEFAULT_MAX_QUOTA_FAILOVERS
        max_failovers = max(0, min(MAX_QUOTA_FAILOVERS, max_failovers))
        raw_passes = data.get("minConsecutivePasses", data.get("min_consecutive_passes", 1))
        try:
            min_passes = int(1 if raw_passes is None else raw_passes)
        except (TypeError, ValueError):
            min_passes = 1
        min_passes = max(1, min(20, min_passes))
        safety_command = str(data.get("safetyCommand", data.get("safety_command", "")) or "")
        abort_rounds = data.get("nonConvergenceAbortRounds", data.get("non_convergence_abort_rounds"))
        if isinstance(abort_rounds, bool):
            parsed_abort_rounds: int | None = None
        elif abort_rounds is None:
            parsed_abort_rounds = None
        else:
            parsed_abort_rounds = max(0, int(abort_rounds))
        return cls(
            risk_tier=tier,
            skip_audit=skip_audit,
            max_fix_rounds=max_rounds,
            severity_gate=_coerce_bool(data.get("severityGate", data.get("severity_gate", True)), True),
            non_convergence_abort_rounds=parsed_abort_rounds,
            enable_auto_escalation=bool(data.get("enableAutoEscalation", data.get("enable_auto_escalation", True))),
            enable_quota_failover=bool(data.get("enableQuotaFailover", data.get("enable_quota_failover", True))),
            max_quota_failovers=max_failovers,
            max_duration_secs=int(data.get("maxDurationSecs", data.get("max_duration_secs", 3600))),
            max_cost_usd=float(data.get("maxCostUsd", data.get("max_cost_usd", 25.0))),
            min_consecutive_passes=min_passes,
            safety_command=safety_command,
            plateau_delta=float(data.get("plateauDelta", data.get("plateau_delta", cls.plateau_delta))),
            plateau_switch_rounds=int(
                data.get("plateauSwitchRounds", data.get("plateau_switch_rounds", cls.plateau_switch_rounds))
            ),
            plateau_abort_rounds=int(
                data.get("plateauAbortRounds", data.get("plateau_abort_rounds", cls.plateau_abort_rounds))
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CloseoutPolicy:
    mode: str = "manual"  # manual | auto_merge | open_pr
    auto_push: bool = False
    protected_repo: bool = False
    cleanup_all: bool = True

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None, *, default_mode: str = "manual") -> "CloseoutPolicy":
        data = raw or {}
        protected = bool(data.get("protectedRepo", data.get("protected_repo", False)))
        raw_mode = data.get("mode")
        if raw_mode is None:
            mode = "open_pr" if protected else default_mode
        else:
            mode = str(raw_mode).lower()
        if protected and mode == "auto_merge":
            mode = "open_pr"
        if mode not in CLOSEOUT_MODES:
            mode = default_mode
        return cls(
            mode=mode,
            auto_push=bool(data.get("autoPush", data.get("auto_push", False))),
            protected_repo=protected,
            cleanup_all=bool(data.get("cleanupAll", data.get("cleanup_all", True))),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DeliveryPolicy:
    """Autonomous delivery & Release Judge contract (machine, repo-rule, or spec level)."""

    autonomy: str = "auto"  # auto | manual | judge | strict
    target: str = ""  # "" -> inherit from repo rule or machine default_target
    target_branch: str = ""
    required_gates: list[str] = field(default_factory=lambda: ["verify", "qa", "closeout", "ui_verify"])
    judge_slot: str = ""
    dual_for_high_risk: bool | None = None
    min_confidence: float | None = None
    max_fix_rounds: int | None = None
    ci_timeout_secs: int | None = None
    judge_timeout_secs: int | None = None
    ship_mode: str = "shell"  # shell | agent
    ship_steps: list[str] = field(default_factory=list)
    ship_instructions: str = ""
    post_ship_verify: list[str] = field(default_factory=list)
    rollback_command: str = ""
    forbid_patterns: list[str] = field(default_factory=list)
    human_escalation_triggers: list[str] = field(default_factory=list)
    notify_inbox: bool | None = None
    notify_on_delivered: bool | None = None
    source_pack: str = ""
    reuse_qa_verdict: bool | None = None
    _explicit_fields: tuple[str, ...] = field(default=(), repr=False, compare=False)

    @classmethod
    def from_dict(cls, raw: Any) -> "DeliveryPolicy":
        if isinstance(raw, cls):
            return raw
        if isinstance(raw, str):
            norm = raw.strip().lower()
            if norm in DELIVERY_AUTONOMY_OPTIONS:
                return cls(autonomy=norm, _explicit_fields=("autonomy",))
            if norm in DELIVERY_TARGETS:
                return cls(autonomy="judge", target=norm, _explicit_fields=("autonomy", "target"))
            return cls()
        if not isinstance(raw, dict) or not raw:
            return cls()
        data = dict(raw)
        judge_obj = data.get("judge") if isinstance(data.get("judge"), dict) else {}
        explicit: set[str] = set()
        if isinstance(data.get("_explicit_fields"), (list, tuple, set, frozenset)):
            explicit.update(str(item) for item in data["_explicit_fields"] if str(item))

        raw_autonomy = data.get("autonomy")
        if raw_autonomy is not None and str(raw_autonomy).strip():
            autonomy = str(raw_autonomy).strip().lower()
            if autonomy not in DELIVERY_AUTONOMY_OPTIONS:
                autonomy = "auto"
            explicit.add("autonomy")
        else:
            autonomy = "auto"

        raw_target = data.get("target", data.get("defaultTarget", data.get("default_target", "")))
        target = str(raw_target or "").strip().lower()
        if target and target in DELIVERY_TARGETS:
            explicit.add("target")
        else:
            target = ""

        target_branch = str(data.get("targetBranch", data.get("target_branch", "")) or "").strip()
        if target_branch:
            explicit.add("target_branch")

        req_gates_raw = data.get("requiredGates", data.get("required_gates"))
        if req_gates_raw is not None:
            required_gates = _string_list(req_gates_raw)
            explicit.add("required_gates")
        else:
            required_gates = ["verify", "qa", "closeout", "ui_verify"]

        judge_slot = str(
            data.get("judgeSlot", data.get("judge_slot", judge_obj.get("slot", ""))) or ""
        ).strip()
        if judge_slot:
            explicit.add("judge_slot")

        raw_dual = data.get("dualForHighRisk", data.get("dual_for_high_risk", judge_obj.get("dual_for_high_risk", judge_obj.get("dualForHighRisk"))))
        dual_for_high_risk: bool | None = None
        if isinstance(raw_dual, bool):
            dual_for_high_risk = raw_dual
            explicit.add("dual_for_high_risk")

        raw_conf = data.get("minConfidence", data.get("min_confidence", judge_obj.get("min_confidence", judge_obj.get("minConfidence"))))
        min_confidence: float | None = None
        if raw_conf is not None and not isinstance(raw_conf, bool):
            min_confidence = _clamp_float(raw_conf, low=0.0, high=1.0, fallback=DEFAULT_DELIVERY_MIN_CONFIDENCE)
            explicit.add("min_confidence")

        raw_fix = data.get("maxFixRounds", data.get("max_fix_rounds"))
        max_fix_rounds: int | None = None
        if raw_fix is not None and not isinstance(raw_fix, bool):
            max_fix_rounds = _clamp_int(raw_fix, low=0, high=10, fallback=DEFAULT_DELIVERY_MAX_FIX_ROUNDS)
            explicit.add("max_fix_rounds")

        raw_ci = data.get("ciTimeoutSecs", data.get("ci_timeout_secs"))
        ci_timeout_secs: int | None = None
        if raw_ci is not None and not isinstance(raw_ci, bool):
            ci_timeout_secs = _clamp_int(raw_ci, low=30, high=7200, fallback=DEFAULT_DELIVERY_CI_TIMEOUT_SECS)
            explicit.add("ci_timeout_secs")

        raw_judge_timeout = data.get(
            "judgeTimeoutSecs",
            data.get(
                "judge_timeout_secs",
                judge_obj.get("timeout_secs", judge_obj.get("timeoutSecs")),
            ),
        )
        judge_timeout_secs: int | None = None
        if raw_judge_timeout is not None and not isinstance(raw_judge_timeout, bool):
            judge_timeout_secs = _clamp_int(
                raw_judge_timeout, low=30, high=1800, fallback=DEFAULT_DELIVERY_JUDGE_TIMEOUT_SECS,
            )
            explicit.add("judge_timeout_secs")

        ship_mode = str(data.get("shipMode", data.get("ship_mode", "shell")) or "shell").strip().lower()
        if ship_mode not in DELIVERY_SHIP_MODES:
            ship_mode = "shell"
        if any(k in data for k in ("shipMode", "ship_mode")):
            explicit.add("ship_mode")

        ship_steps = _string_list(data.get("shipSteps", data.get("ship_steps")))
        if ship_steps:
            explicit.add("ship_steps")
        ship_instructions = str(data.get("shipInstructions", data.get("ship_instructions", "")) or "").strip()
        if ship_instructions:
            explicit.add("ship_instructions")
        post_ship_verify = _string_list(data.get("postShipVerify", data.get("post_ship_verify")))
        if post_ship_verify:
            explicit.add("post_ship_verify")
        rollback_command = str(data.get("rollbackCommand", data.get("rollback_command", "")) or "").strip()
        if rollback_command:
            explicit.add("rollback_command")
        forbid_patterns = _string_list(data.get("forbidPatterns", data.get("forbid_patterns")))
        if forbid_patterns:
            explicit.add("forbid_patterns")
        human_triggers = _string_list(
            data.get("humanEscalationTriggers", data.get("human_escalation_triggers"))
        )
        if human_triggers:
            explicit.add("human_escalation_triggers")

        raw_inbox = data.get("notifyInbox", data.get("notify_inbox"))
        notify_inbox: bool | None = None
        if isinstance(raw_inbox, bool):
            notify_inbox = raw_inbox
            explicit.add("notify_inbox")
        raw_delivered = data.get("notifyOnDelivered", data.get("notify_on_delivered"))
        notify_on_delivered: bool | None = None
        if isinstance(raw_delivered, bool):
            notify_on_delivered = raw_delivered
            explicit.add("notify_on_delivered")

        raw_reuse = data.get("reuseQaVerdict", data.get("reuse_qa_verdict"))
        reuse_qa_verdict: bool | None = None
        if isinstance(raw_reuse, bool):
            reuse_qa_verdict = raw_reuse
            explicit.add("reuse_qa_verdict")

        source_pack = str(data.get("sourcePack", data.get("source_pack", "")) or "").strip()
        return cls(
            autonomy=autonomy,
            target=target,
            target_branch=target_branch,
            required_gates=required_gates,
            judge_slot=judge_slot,
            dual_for_high_risk=dual_for_high_risk,
            min_confidence=min_confidence,
            max_fix_rounds=max_fix_rounds,
            ci_timeout_secs=ci_timeout_secs,
            judge_timeout_secs=judge_timeout_secs,
            ship_mode=ship_mode,
            ship_steps=ship_steps,
            ship_instructions=ship_instructions,
            post_ship_verify=post_ship_verify,
            rollback_command=rollback_command,
            forbid_patterns=forbid_patterns,
            human_escalation_triggers=human_triggers,
            notify_inbox=notify_inbox,
            notify_on_delivered=notify_on_delivered,
            source_pack=source_pack,
            reuse_qa_verdict=reuse_qa_verdict,
            _explicit_fields=tuple(sorted(explicit)),
        )

    def explicit_fields(self) -> frozenset[str]:
        raw = getattr(self, "_explicit_fields", ())
        return frozenset(str(item) for item in raw if str(item)) if isinstance(raw, (set, frozenset, list, tuple)) else frozenset()

    def is_default(self) -> bool:
        return self == DeliveryPolicy() and not self.explicit_fields()

    def resolve(self, config: dict[str, Any] | None = None) -> dict[str, Any]:
        """Resolve effective autonomous delivery policy merging policy fields with machine config."""
        cfg = delivery_config(config)
        autonomy = self.autonomy if self.autonomy in DELIVERY_AUTONOMY_MODES else cfg["autonomy"]
        target = self.target if self.target in DELIVERY_TARGETS else cfg["default_target"]
        return {
            "autonomy": autonomy,
            "target": target,
            "target_branch": self.target_branch,
            "required_gates": list(self.required_gates),
            "judge_slot": self.judge_slot or cfg["judge_slot"],
            "dual_for_high_risk": cfg["dual_for_high_risk"] if self.dual_for_high_risk is None else self.dual_for_high_risk,
            "min_confidence": cfg["min_confidence"] if self.min_confidence is None else self.min_confidence,
            "max_fix_rounds": cfg["max_fix_rounds"] if self.max_fix_rounds is None else self.max_fix_rounds,
            "ci_timeout_secs": cfg["ci_timeout_secs"] if self.ci_timeout_secs is None else self.ci_timeout_secs,
            "judge_timeout_secs": cfg["judge_timeout_secs"] if self.judge_timeout_secs is None else self.judge_timeout_secs,
            "ship_mode": self.ship_mode if self.ship_mode in DELIVERY_SHIP_MODES else "shell",
            "ship_steps": list(self.ship_steps),
            "ship_instructions": self.ship_instructions,
            "post_ship_verify": list(self.post_ship_verify),
            "rollback_command": self.rollback_command,
            "forbid_patterns": list(self.forbid_patterns),
            "human_escalation_triggers": list(self.human_escalation_triggers),
            "notify_inbox": cfg["notify_inbox"] if self.notify_inbox is None else self.notify_inbox,
            "notify_on_delivered": cfg["notify_on_delivered"] if self.notify_on_delivered is None else self.notify_on_delivered,
            "reuse_qa_verdict": cfg["reuse_qa_verdict"] if self.reuse_qa_verdict is None else self.reuse_qa_verdict,
            "source_pack": self.source_pack,
        }

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["_explicit_fields"] = sorted(self.explicit_fields())
        return data


@dataclass
class DeliveryVerdict:
    """Structured Release Judge verdict bound to a frozen commit SHA."""

    decision: str  # ship | fix | ask_human | abort
    confidence: float = 0.0
    rationale: str = ""
    selected_plan: str = ""
    dirty_tree_isolation: str = "clean"  # clean | safe_selective | mixed_conflict
    irreversible_actions: list[str] = field(default_factory=list)
    scope_drift: list[str] = field(default_factory=list)
    untested_paths: list[str] = field(default_factory=list)
    fix_instructions: list[str] = field(default_factory=list)
    escalation_reasons: list[str] = field(default_factory=list)
    human_question: dict[str, Any] | None = None
    judge_runner: str = ""
    judge_family: str = ""
    subject_sha: str = ""
    raw_verdicts: list[dict[str, Any]] = field(default_factory=list)
    schema_version: int = SCHEMA_VERSION

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "DeliveryVerdict":
        decision = str(raw.get("decision") or "ask_human").strip().lower()
        if decision not in DELIVERY_DECISIONS:
            decision = "ask_human"
        dirty_iso = str(raw.get("dirty_tree_isolation", raw.get("dirtyTreeIsolation", "clean")) or "clean").strip().lower()
        if dirty_iso not in ("clean", "safe_selective", "mixed_conflict"):
            dirty_iso = "clean"
        hq = raw.get("human_question", raw.get("humanQuestion"))
        return cls(
            decision=decision,
            confidence=_clamp_float(raw.get("confidence", 0.0), low=0.0, high=1.0, fallback=0.0),
            rationale=str(raw.get("rationale") or "").strip(),
            selected_plan=str(raw.get("selected_plan", raw.get("selectedPlan", "")) or "").strip(),
            dirty_tree_isolation=dirty_iso,
            irreversible_actions=_string_list(raw.get("irreversible_actions", raw.get("irreversibleActions"))),
            scope_drift=_string_list(raw.get("scope_drift", raw.get("scopeDrift"))),
            untested_paths=_string_list(raw.get("untested_paths", raw.get("untestedPaths"))),
            fix_instructions=_string_list(raw.get("fix_instructions", raw.get("fixInstructions"))),
            escalation_reasons=_string_list(raw.get("escalation_reasons", raw.get("escalationReasons"))),
            human_question=dict(hq) if isinstance(hq, dict) else None,
            judge_runner=str(raw.get("judge_runner", raw.get("judgeRunner", "")) or "").strip(),
            judge_family=str(raw.get("judge_family", raw.get("judgeFamily", "")) or "").strip(),
            subject_sha=str(raw.get("subject_sha", raw.get("subjectSha", "")) or "").strip(),
            raw_verdicts=list(raw.get("raw_verdicts") or []) if isinstance(raw.get("raw_verdicts"), list) else [],
            schema_version=int(raw.get("schema_version", SCHEMA_VERSION)),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DeliveryResult:
    """Idempotent delivery state machine record persisted to ledger."""

    delivery_id: str
    run_id: str = ""
    repo_path: str = ""
    subject_sha: str = ""
    autonomy: str = DEFAULT_DELIVERY_AUTONOMY
    target: str = ""
    status: str = "pending"
    ok: bool = False
    decision: str = ""
    summary: str = ""
    pr_url: str = ""
    commit_sha: str = ""
    branch: str = ""
    target_branch: str = ""
    verdict: dict[str, Any] | None = None
    closeout: dict[str, Any] | None = None
    completed_steps: list[str] = field(default_factory=list)
    step_logs: list[dict[str, Any]] = field(default_factory=list)
    escalation: dict[str, Any] | None = None
    inbox_notified: bool = False
    inbox_message_id: str = ""
    inbox_error: str = ""
    rule_pack: str = ""
    rule_onboarding_hint: str = ""
    created_at: str = field(default_factory=utc_now_iso)
    updated_at: str = field(default_factory=utc_now_iso)
    schema_version: int = SCHEMA_VERSION
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        if not self.notes:
            data.pop("notes", None)
        return data


@dataclass
class FleetConfig:
    target_host: str = "auto"
    preferred_nodes: list[str] = field(default_factory=list)
    git_hub_host: str = field(default_factory=default_git_hub_host)
    git_hub_base: str = field(default_factory=default_git_hub_base)
    load_balance_strategy: str = "balanced"
    pinned_runner: str | None = None
    default_max_concurrent: int = field(default_factory=default_max_concurrent_jobs)
    machine_concurrency: dict[str, int] = field(default_factory=default_machine_concurrency)
    local_max_concurrent_override: int | None = None
    allow_remote_spillover: bool = False

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "FleetConfig":
        data = raw or {}
        nodes = data.get("preferredNodes", data.get("preferred_nodes", []))
        host_default = default_git_hub_host()
        base_default = default_git_hub_base()
        max_default = default_max_concurrent_jobs()
        raw_max = data.get("defaultMaxConcurrent", data.get("default_max_concurrent", max_default))
        raw_machine_limits = data.get("machineConcurrency", data.get("machine_concurrency"))
        raw_override = data.get("localMaxConcurrentOverride", data.get("local_max_concurrent_override"))
        merged_limits = default_machine_concurrency()
        if isinstance(raw_machine_limits, dict):
            merged_limits.update(normalize_machine_concurrency(raw_machine_limits))
        return cls(
            target_host=str(data.get("targetHost", data.get("target_host", "auto")) or "auto"),
            allow_remote_spillover=_coerce_bool(
                data.get("allowRemoteSpillover", data.get("allow_remote_spillover", False)), False,
            ),
            preferred_nodes=[str(n) for n in nodes] if isinstance(nodes, list) else [],
            git_hub_host=str(data.get("gitHubHost", data.get("git_hub_host", host_default)) or host_default),
            git_hub_base=str(data.get("gitHubBase", data.get("git_hub_base", base_default)) or base_default),
            load_balance_strategy=str(data.get("loadBalanceStrategy", data.get("load_balance_strategy", "balanced"))),
            pinned_runner=data.get("pinnedRunner", data.get("pinned_runner")),
            default_max_concurrent=_clamp_concurrency(raw_max, max_default),
            machine_concurrency=merged_limits,
            local_max_concurrent_override=(
                _clamp_concurrency(raw_override)
                if isinstance(raw_override, int) and not isinstance(raw_override, bool) else None
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        if self.local_max_concurrent_override is None:
            data.pop("local_max_concurrent_override")
        return data


@dataclass
class UiVerifyPolicy:
    """Declarative post-unit-test UI / video verification policy on ExecutionSpec."""

    mode: str = "auto"  # off | auto | always
    enabled: bool | None = None
    required: bool = False
    record_command: str = ""
    dev_server_command: str = ""
    base_url: str = ""
    video_path: str = ""
    telemetry_path: str = ""
    context: str = ""
    allow_remote: bool = False
    scenario: dict[str, Any] = field(default_factory=dict)
    reviewer: str = ""
    review_mode: str = "auto"  # auto | hybrid | video | keyframes
    max_duration_secs: int = 20
    ready_timeout_secs: int = 30
    scenario_timeout_secs: int = 90
    record_timeout_secs: int = 180
    vlm_timeout_secs: int = 120
    on_fail: str = "block"  # block | once | warn
    block_on: str = "p0"  # p0 | p1 | never
    on_inconclusive: str = "warn"  # warn | block
    min_p0_confidence: float = 0.80
    fail_fast_on_telemetry: bool = True
    ignore_console_patterns: list[str] = field(default_factory=list)
    runner: str = "auto"  # auto | node | python
    acceptance_criteria: list[str] = field(default_factory=list)
    auto_action_screenshots: bool = True
    dual_review: bool = False
    cleanup_raw_capture: bool = True
    keep_raw_alt_video: bool = False
    capture_host: str = ""  # "" | local | auto | <ssh_alias>
    driver: str = "playwright"  # playwright | skydive | koto
    skydive_prompt: str = ""
    skydive_prompt_file: str = ""
    skydive_timeout_secs: int = 360
    server_log_paths: list[str] = field(default_factory=list)
    server_log_command: str = ""
    koto_prompt: str = ""
    koto_prompt_file: str = ""
    koto_url: str = ""
    koto_target_app: str = ""
    koto_max_turns: int | None = None
    koto_timeout_secs: int = 360
    koto_confirm_policy: str = "fail_closed"

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | bool | str | None) -> "UiVerifyPolicy":
        if raw is None:
            return cls()
        if isinstance(raw, bool):
            return cls(mode="always" if raw else "off", enabled=raw)
        if isinstance(raw, str):
            text = raw.strip()
            if not text:
                return cls()
            low = text.lower()
            if low in UI_VERIFY_MODES:
                return cls(mode=low, enabled=(low != "off"))
            return cls(mode="always", enabled=True, record_command=text)
        data = raw if isinstance(raw, dict) else {}
        if not data:
            return cls()

        raw_enabled = data.get("enabled")
        enabled = bool(raw_enabled) if isinstance(raw_enabled, bool) else None
        raw_mode = data.get("mode")
        if raw_mode is not None and str(raw_mode).strip():
            mode = str(raw_mode).strip().lower()
            if mode not in UI_VERIFY_MODES:
                mode = "auto"
        elif enabled is False:
            mode = "off"
        elif enabled is True:
            mode = "always"
        else:
            mode = "auto"

        record_command = str(
            data.get("recordCommand", data.get("record_command", data.get("command", ""))) or ""
        ).strip()
        dev_server_command = str(
            data.get("devServerCommand", data.get("dev_server_command", "")) or ""
        ).strip()
        base_url = str(data.get("baseUrl", data.get("base_url", data.get("url", ""))) or "").strip()
        video_path = str(data.get("videoPath", data.get("video_path", data.get("video", ""))) or "").strip()
        telemetry_path = str(data.get("telemetryPath", data.get("telemetry_path", data.get("telemetry", ""))) or "").strip()
        context = str(data.get("context", "") or "").strip()
        raw_scenario = data.get("scenario")
        scenario = dict(raw_scenario) if isinstance(raw_scenario, dict) else {}
        if not scenario and isinstance(data.get("actions"), list):
            scenario = {"actions": list(data["actions"])}

        review_mode = str(
            data.get("reviewMode", data.get("review_mode", data.get("review", "auto"))) or "auto"
        ).strip().lower()
        if review_mode == "both":
            review_mode = "hybrid"
        if review_mode not in UI_VERIFY_REVIEW_MODES:
            review_mode = "auto"

        on_fail = str(data.get("onFail", data.get("on_fail", "block")) or "block").strip().lower()
        if on_fail not in UI_VERIFY_ON_FAIL:
            on_fail = "block"

        block_on = str(
            data.get("blockOn", data.get("block_on", data.get("severity", "p0"))) or "p0"
        ).strip().lower()
        if block_on not in UI_VERIFY_BLOCK_ON:
            block_on = "p0"

        on_inconclusive = str(
            data.get("onInconclusive", data.get("on_inconclusive", "warn")) or "warn"
        ).strip().lower()
        if on_inconclusive not in UI_VERIFY_ON_INCONCLUSIVE:
            on_inconclusive = "warn"

        runner = str(data.get("runner", "auto") or "auto").strip().lower()
        if runner not in UI_VERIFY_RUNNERS:
            runner = "auto"

        raw_driver = next(
            (data[k] for k in ("driver", "uiDriver", "ui_driver") if k in data and data[k] is not None),
            "playwright",
        )
        driver = normalize_ui_verify_driver(raw_driver)

        raw_skydive_prompt = next(
            (data[k] for k in ("skydivePrompt", "skydive_prompt") if k in data and data[k] is not None),
            "",
        )
        skydive_prompt = raw_skydive_prompt.strip() if isinstance(raw_skydive_prompt, str) else ""

        raw_skydive_prompt_file = next(
            (data[k] for k in ("skydivePromptFile", "skydive_prompt_file") if k in data and data[k] is not None),
            "",
        )
        skydive_prompt_file = _coerce_str_path(raw_skydive_prompt_file)

        raw_skydive_timeout = next(
            (data[k] for k in ("skydiveTimeoutSecs", "skydive_timeout_secs") if k in data and data[k] is not None),
            360,
        )
        skydive_timeout_secs = _clamp_int(raw_skydive_timeout, low=30, high=1800, fallback=360)

        raw_koto_prompt = next(
            (data[k] for k in ("kotoPrompt", "koto_prompt") if k in data and data[k] is not None),
            "",
        )
        koto_prompt = raw_koto_prompt.strip() if isinstance(raw_koto_prompt, str) else ""

        raw_koto_prompt_file = next(
            (data[k] for k in ("kotoPromptFile", "koto_prompt_file") if k in data and data[k] is not None),
            "",
        )
        koto_prompt_file = _coerce_str_path(raw_koto_prompt_file)

        raw_koto_url = next(
            (data[k] for k in ("kotoUrl", "koto_url") if k in data and data[k] is not None),
            "",
        )
        koto_url = raw_koto_url.strip() if isinstance(raw_koto_url, str) else ""

        raw_koto_target_app = next(
            (data[k] for k in ("kotoTargetApp", "koto_target_app") if k in data and data[k] is not None),
            "",
        )
        koto_target_app = raw_koto_target_app.strip() if isinstance(raw_koto_target_app, str) else ""

        raw_koto_max_turns = next(
            (data[k] for k in ("kotoMaxTurns", "koto_max_turns") if k in data and data[k] is not None),
            None,
        )
        koto_max_turns: int | None = None
        if raw_koto_max_turns is not None and not isinstance(raw_koto_max_turns, bool):
            try:
                parsed_turns = int(raw_koto_max_turns)
            except (TypeError, ValueError):
                parsed_turns = None
            if parsed_turns is not None:
                koto_max_turns = max(1, min(200, parsed_turns))

        raw_koto_timeout = next(
            (data[k] for k in ("kotoTimeoutSecs", "koto_timeout_secs") if k in data and data[k] is not None),
            360,
        )
        koto_timeout_secs = _clamp_int(raw_koto_timeout, low=30, high=1800, fallback=360)

        raw_koto_confirm_policy = next(
            (
                data[k]
                for k in ("kotoConfirmPolicy", "koto_confirm_policy")
                if k in data and data[k] is not None
            ),
            "fail_closed",
        )
        koto_confirm_policy = normalize_koto_confirm_policy(raw_koto_confirm_policy)

        raw_server_log_paths = next(
            (
                data[k]
                for k in ("serverLogPaths", "server_log_paths", "serverLogPath", "server_log_path")
                if k in data and data[k] is not None
            ),
            None,
        )
        server_log_paths = _coerce_path_list(raw_server_log_paths)

        raw_server_log_command = next(
            (
                data[k]
                for k in ("serverLogCommand", "server_log_command", "serverLogCmd", "server_log_cmd")
                if k in data and data[k] is not None
            ),
            "",
        )
        server_log_command = raw_server_log_command.strip() if isinstance(raw_server_log_command, str) else ""

        raw_ignore = data.get("ignoreConsolePatterns", data.get("ignore_console_patterns", []))
        ignore_patterns = [str(p) for p in raw_ignore if isinstance(p, str) and p.strip()] if isinstance(raw_ignore, list) else []

        criteria_raw = None
        for criteria_key in ("acceptanceCriteria", "acceptance_criteria", "goals", "criteria"):
            if criteria_key in data:
                criteria_raw = data[criteria_key]
                break

        policy = cls(
            mode=mode,
            enabled=enabled,
            required=bool(data.get("required", False)),
            record_command=record_command,
            dev_server_command=dev_server_command,
            base_url=base_url,
            video_path=video_path,
            telemetry_path=telemetry_path,
            context=context,
            allow_remote=bool(data.get("allowRemote", data.get("allow_remote", False))),
            scenario=scenario,
            reviewer=str(data.get("reviewer", "") or "").strip(),
            review_mode=review_mode,
            max_duration_secs=_clamp_int(
                data.get("maxDurationSecs", data.get("max_duration_secs", 20)),
                low=5, high=300, fallback=20,
            ),
            ready_timeout_secs=_clamp_int(
                data.get("readyTimeoutSecs", data.get("ready_timeout_secs", 30)),
                low=1, high=300, fallback=30,
            ),
            scenario_timeout_secs=_clamp_int(
                data.get("scenarioTimeoutSecs", data.get("scenario_timeout_secs", 90)),
                low=5, high=600, fallback=90,
            ),
            record_timeout_secs=_clamp_int(
                data.get("recordTimeoutSecs", data.get("record_timeout_secs", data.get("timeoutSecs", data.get("timeout_secs", 180)))),
                low=5, high=1800, fallback=180,
            ),
            vlm_timeout_secs=_clamp_int(
                data.get("vlmTimeoutSecs", data.get("vlm_timeout_secs", 120)),
                low=10, high=600, fallback=120,
            ),
            on_fail=on_fail,
            block_on=block_on,
            on_inconclusive=on_inconclusive,
            min_p0_confidence=_clamp_float(
                data.get("minP0Confidence", data.get("min_p0_confidence", 0.80)),
                low=0.0, high=1.0, fallback=0.80,
            ),
            fail_fast_on_telemetry=bool(
                data.get("failFastOnTelemetry", data.get("fail_fast_on_telemetry", True))
            ),
            ignore_console_patterns=ignore_patterns,
            runner=runner,
            acceptance_criteria=_string_list(criteria_raw),
            auto_action_screenshots=bool(
                data.get("autoActionScreenshots", data.get("auto_action_screenshots", True))
            ),
            dual_review=bool(data.get("dualReview", data.get("dual_review", False))),
            cleanup_raw_capture=bool(
                data.get("cleanupRawCapture", data.get("cleanup_raw_capture", True))
            ),
            keep_raw_alt_video=bool(
                data.get("keepRawAltVideo", data.get("keep_raw_alt_video", False))
            ),
            capture_host=str(
                data.get("captureHost", data.get("capture_host", data.get("uiHost", data.get("ui_host", "")))) or ""
            ).strip(),
            driver=driver,
            skydive_prompt=skydive_prompt,
            skydive_prompt_file=skydive_prompt_file,
            skydive_timeout_secs=skydive_timeout_secs,
            koto_prompt=koto_prompt,
            koto_prompt_file=koto_prompt_file,
            koto_url=koto_url,
            koto_target_app=koto_target_app,
            koto_max_turns=koto_max_turns,
            koto_timeout_secs=koto_timeout_secs,
            koto_confirm_policy=koto_confirm_policy,
            server_log_paths=server_log_paths,
            server_log_command=server_log_command,
        )
        if "_explicit_fields" in data and isinstance(data.get("_explicit_fields"), (list, tuple, set, frozenset)):
            explicit = {str(item) for item in data["_explicit_fields"] if str(item)}
        else:
            explicit = set()
            if any(key in data for key in ("reviewMode", "review_mode", "review")):
                explicit.add("review_mode")
            if any(key in data for key in ("maxDurationSecs", "max_duration_secs")):
                explicit.add("max_duration_secs")
            if any(key in data for key in ("blockOn", "block_on", "severity")):
                explicit.add("block_on")
            if any(key in data for key in ("dualReview", "dual_review")):
                explicit.add("dual_review")
            if any(key in data for key in ("cleanupRawCapture", "cleanup_raw_capture")):
                explicit.add("cleanup_raw_capture")
            if any(key in data for key in ("vlmTimeoutSecs", "vlm_timeout_secs")):
                explicit.add("vlm_timeout_secs")
            if any(key in data for key in ("captureHost", "capture_host", "uiHost", "ui_host")):
                explicit.add("capture_host")
        if explicit:
            policy._explicit_fields = frozenset(explicit)
        return policy

    def explicit_fields(self) -> frozenset[str]:
        """Fields set by a spec dict. Machine defaults must not replace them."""
        raw = getattr(self, "_explicit_fields", ())
        if isinstance(raw, (set, frozenset, list, tuple)):
            return frozenset(str(item) for item in raw if str(item))
        return frozenset()

    def carry_explicit_fields(self, fields: frozenset[str] | set[str] | tuple[str, ...] | list[str]) -> "UiVerifyPolicy":
        if fields:
            self._explicit_fields = frozenset(str(item) for item in fields if str(item))
        return self

    def is_default(self) -> bool:
        return self == UiVerifyPolicy() and not self.explicit_fields()

    def has_capture_target(self) -> bool:
        actions = self.scenario.get("actions") if isinstance(self.scenario, dict) else None
        return bool(
            self.driver in ("skydive", "koto")
            or self.record_command.strip()
            or self.base_url.strip()
            or self.dev_server_command.strip()
            or self.video_path.strip()
            or (isinstance(actions, list) and len(actions) > 0)
        )

    def effective_mode(self, user_cfg: dict[str, Any] | None = None) -> str:
        env_raw = os.environ.get(ENV_HFLOW_UI_VERIFY)
        if env_raw is not None and env_raw.strip():
            norm = env_raw.strip().lower()
            if norm in ("0", "false", "no", "off"):
                return "off"
            if norm in ("1", "true", "yes", "always"):
                return "always"
            if norm == "auto":
                return "auto"
        if self.enabled is False or self.mode == "off":
            return "off"
        if self.enabled is True or self.mode == "always":
            return "always"
        cfg = user_cfg if isinstance(user_cfg, dict) else ui_verify_config()
        cfg_mode = str(cfg.get("mode", "auto") or "auto").strip().lower()
        if cfg_mode in UI_VERIFY_MODES:
            return cfg_mode
        return "auto"

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["_explicit_fields"] = sorted(self.explicit_fields())
        return data


@dataclass
class ResearchPolicy:
    """Project-scoped research persistence policy (machine, repo-rule, or spec level)."""

    root_dir: str = ""
    topic_slug: str = ""
    inject_directive: bool | None = None
    inject_context: bool | None = None
    max_context_topics: int | None = None
    max_context_chars: int | None = None
    auto_index_on_closeout: bool | None = None
    privacy_check: str = ""
    preserve_race_losers: bool | None = None
    source_pack: str = ""
    _explicit_fields: tuple[str, ...] = field(default=(), repr=False, compare=False)

    @classmethod
    def from_dict(cls, raw: Any) -> "ResearchPolicy":
        if isinstance(raw, cls):
            return raw
        if isinstance(raw, str):
            root_dir = normalize_research_root_dir(raw)
            if not root_dir:
                return cls()
            return cls(root_dir=root_dir, _explicit_fields=("root_dir",))
        if not isinstance(raw, dict) or not raw:
            return cls()
        data = dict(raw)
        has_explicit_list = (
            "_explicit_fields" in data
            and isinstance(data.get("_explicit_fields"), (list, tuple, set, frozenset))
        )
        explicit: set[str] = (
            {str(item) for item in data["_explicit_fields"] if str(item)}
            if has_explicit_list
            else set()
        )

        def _present(*keys: str) -> bool:
            return any(key in data and data[key] is not None for key in keys)

        def _first(*keys: str) -> Any:
            for key in keys:
                if key in data and data[key] is not None:
                    return data[key]
            return None

        root_dir = ""
        if _present("rootDir", "root_dir", "researchDir", "research_dir", "defaultDir", "default_dir"):
            raw_root = _first("rootDir", "root_dir", "researchDir", "research_dir", "defaultDir", "default_dir")
            if isinstance(raw_root, str):
                root_dir = normalize_research_root_dir(raw_root) or raw_root.strip()
            if not has_explicit_list:
                explicit.add("root_dir")

        topic_slug = ""
        if _present("topicSlug", "topic_slug"):
            raw_slug = _first("topicSlug", "topic_slug")
            topic_slug = str(raw_slug).strip() if isinstance(raw_slug, str) else ""
            if not has_explicit_list:
                explicit.add("topic_slug")

        inject_directive: bool | None = None
        if _present("injectDirective", "inject_directive"):
            raw_directive = _first("injectDirective", "inject_directive")
            if isinstance(raw_directive, bool):
                inject_directive = raw_directive
                if not has_explicit_list:
                    explicit.add("inject_directive")

        inject_context: bool | None = None
        if _present("injectContext", "inject_context"):
            raw_context = _first("injectContext", "inject_context")
            if isinstance(raw_context, bool):
                inject_context = raw_context
                if not has_explicit_list:
                    explicit.add("inject_context")

        max_context_topics: int | None = None
        if _present("maxContextTopics", "max_context_topics"):
            raw_topics = _first("maxContextTopics", "max_context_topics")
            if raw_topics is not None and not isinstance(raw_topics, bool):
                max_context_topics = _clamp_int(
                    raw_topics, low=0, high=50, fallback=DEFAULT_RESEARCH_MAX_CONTEXT_TOPICS,
                )
                if not has_explicit_list:
                    explicit.add("max_context_topics")

        max_context_chars: int | None = None
        if _present("maxContextChars", "max_context_chars"):
            raw_chars = _first("maxContextChars", "max_context_chars")
            if raw_chars is not None and not isinstance(raw_chars, bool):
                max_context_chars = _clamp_int(
                    raw_chars, low=0, high=8000, fallback=DEFAULT_RESEARCH_MAX_CONTEXT_CHARS,
                )
                if not has_explicit_list:
                    explicit.add("max_context_chars")

        auto_index_on_closeout: bool | None = None
        if _present("autoIndexOnCloseout", "auto_index_on_closeout"):
            raw_auto = _first("autoIndexOnCloseout", "auto_index_on_closeout")
            if isinstance(raw_auto, bool):
                auto_index_on_closeout = raw_auto
                if not has_explicit_list:
                    explicit.add("auto_index_on_closeout")

        privacy_check = ""
        if _present("privacyCheck", "privacy_check"):
            raw_privacy = _first("privacyCheck", "privacy_check")
            if isinstance(raw_privacy, str):
                candidate = raw_privacy.strip().lower()
                privacy_check = candidate if candidate in RESEARCH_PRIVACY_MODES else ""
            if not has_explicit_list:
                explicit.add("privacy_check")

        preserve_race_losers: bool | None = None
        if _present("preserveRaceLosers", "preserve_race_losers"):
            raw_preserve = _first("preserveRaceLosers", "preserve_race_losers")
            if isinstance(raw_preserve, bool):
                preserve_race_losers = raw_preserve
                if not has_explicit_list:
                    explicit.add("preserve_race_losers")

        source_pack = str(data.get("sourcePack", data.get("source_pack", "")) or "").strip()
        return cls(
            root_dir=root_dir,
            topic_slug=topic_slug,
            inject_directive=inject_directive,
            inject_context=inject_context,
            max_context_topics=max_context_topics,
            max_context_chars=max_context_chars,
            auto_index_on_closeout=auto_index_on_closeout,
            privacy_check=privacy_check,
            preserve_race_losers=preserve_race_losers,
            source_pack=source_pack,
            _explicit_fields=tuple(sorted(explicit)),
        )

    def explicit_fields(self) -> frozenset[str]:
        raw = getattr(self, "_explicit_fields", ())
        return (
            frozenset(str(item) for item in raw if str(item))
            if isinstance(raw, (set, frozenset, list, tuple))
            else frozenset()
        )

    def is_default(self) -> bool:
        return self == ResearchPolicy() and not self.explicit_fields()

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["_explicit_fields"] = sorted(self.explicit_fields())
        return data


@dataclass
class UiVerifyGateResult:
    """Read-only closeout gate evaluation for UI visual verification."""

    state: str = "off"  # off | missing | stale | blocked | inconclusive | pass
    blocked: bool = False
    reason: str = ""
    one_line: str = ""
    run_id: str = ""
    subject_sha: str = ""
    head_sha: str = ""
    verdict_id: str = ""
    manifest_id: str = ""
    decision: str = ""
    reviewer: str = ""
    review_mode: str = ""
    p0_count: int = 0
    p1_count: int = 0
    video_path: str = ""
    video_name: str = ""
    video_size_bytes: int = 0
    video_sha256: str = ""
    duration_ms: int = 0
    telemetry: dict[str, Any] = field(default_factory=dict)
    findings: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ExecutionSpec:
    task_id: str
    project: str
    repo_path: str
    title: str
    description: str
    formation: str = "auto"
    complexity: str = "medium"
    risk_tier: str = "medium"
    verify_command: str = ""
    ui_verify: UiVerifyPolicy = field(default_factory=UiVerifyPolicy)
    design_doc_path: str | None = None
    reference_repos: list[dict[str, Any]] = field(default_factory=list)
    qa_policy: QaPolicy = field(default_factory=QaPolicy)
    closeout_policy: CloseoutPolicy = field(default_factory=CloseoutPolicy)
    delivery: DeliveryPolicy = field(default_factory=DeliveryPolicy)
    fleet: FleetConfig = field(default_factory=FleetConfig)
    runners: list[str] = field(default_factory=list)
    subtasks: list[dict[str, Any]] = field(default_factory=list)
    dry_run: bool = False
    # v3 extensions (all optional for full OPC OS v2.0 compatibility)
    version: str = "3.0"
    run_id: str | None = None
    request_id: str | None = None
    from_next: str | None = None
    isolation: str = "auto"  # auto | shared | worktree
    view: str = "auto"  # auto | hidden | split | tabs
    profile: str = "auto"  # auto | balanced | turbo
    paths: list[str] = field(default_factory=list)
    hypotheses: list[dict[str, Any]] = field(default_factory=list)
    criteria: list[str] = field(default_factory=list)
    max_relays: int = 4
    max_pair_cycles: int = 4
    pair_timeout_secs: int = 1200
    target_sha: str | None = None
    target_branch: str | None = None
    mainline_verdict_ref: str | None = None
    incremental_from: str | None = field(default=None, kw_only=True)
    prior_verdict_ref: str | None = field(default=None, kw_only=True)
    post_formations: list[str] = field(default_factory=list)
    allow_same_family_race: bool = False
    verify_digest: str = ""
    research: ResearchPolicy = field(default_factory=ResearchPolicy)

    @classmethod
    def from_dict(cls, raw: dict[str, Any], *, strict_formation: bool = False) -> "ExecutionSpec":
        raw_formation = str(raw.get("formation") or "auto").lower()
        if raw_formation not in FORMATION_MODES:
            if strict_formation:
                raise ValueError(f"Unknown formation mode: {raw_formation!r}. Valid: {', '.join(FORMATION_MODES)}")
            raw_formation = "auto"
        complexity = str(raw.get("complexity") or "medium").lower()
        if complexity not in ("simple", "medium", "complex"):
            complexity = "medium"
        risk_tier = str(
            raw.get("riskTier", raw.get("risk_tier")) or ("high" if complexity == "complex" else "medium")
        ).lower()
        qa = QaPolicy.from_dict(raw.get("qaPolicy") or raw.get("qa_policy"), risk_tier=risk_tier)
        # Preserve OPC OS v2.0 spec default (auto_merge unless protected) when version == "2.0" or closeoutPolicy present
        spec_ver = str(raw.get("version") or "3.0")
        has_cp = bool(raw.get("closeoutPolicy") or raw.get("closeout_policy"))
        default_cm = "auto_merge" if (spec_ver.startswith("2.") or has_cp) else "manual"
        closeout = CloseoutPolicy.from_dict(
            raw.get("closeoutPolicy") or raw.get("closeout_policy"),
            default_mode=default_cm,
        )
        fleet = FleetConfig.from_dict(raw.get("fleet"))
        raw_paths = raw.get("paths") or raw.get("ownedPaths") or raw.get("owned_paths") or []
        if isinstance(raw_paths, str):
            raw_paths = [p.strip() for p in raw_paths.split(",") if p.strip()]
        raw_view = str(raw.get("view", raw.get("workerView", raw.get("worker_view", "auto"))) or "auto").strip().lower()
        if raw_view not in WORKER_VIEW_OPTIONS:
            raw_view = "auto"
        raw_profile = str(
            raw.get("profile", raw.get("executionProfile", raw.get("execution_profile", "auto"))) or "auto"
        ).strip().lower()
        if raw_profile not in EXECUTION_PROFILE_OPTIONS:
            raw_profile = "auto"
        if raw_profile == "auto" and bool(raw.get("turbo", False)):
            raw_profile = "turbo"
        research = ResearchPolicy.from_dict(
            raw.get("research", raw.get("researchPolicy", raw.get("research_policy")))
        )
        shorthand_dir = raw.get("researchDir", raw.get("research_dir"))
        if isinstance(shorthand_dir, str) and shorthand_dir.strip():
            research.root_dir = normalize_research_root_dir(shorthand_dir) or shorthand_dir.strip()
            research._explicit_fields = tuple(sorted(set(research.explicit_fields()) | {"root_dir"}))
        incremental_from = raw.get("incrementalFrom", raw.get("incremental_from"))
        prior_verdict_ref = raw.get(
            "priorVerdictRef", raw.get("prior_verdict_ref", raw.get("priorVerdict", raw.get("prior_verdict")))
        )
        return cls(
            task_id=str(raw.get("taskId", raw.get("task_id", f"task-{int(time.time())}"))),
            project=str(raw.get("project", "default")),
            repo_path=str(raw.get("repoPath", raw.get("repo_path", "."))),
            title=str(raw.get("title", "Untitled Task")),
            description=str(raw.get("description", "")),
            formation=raw_formation,
            complexity=complexity,
            risk_tier=qa.risk_tier,
            verify_command=str(raw.get("verifyCommand", raw.get("verify_command", ""))),
            ui_verify=UiVerifyPolicy.from_dict(raw.get("uiVerify", raw.get("ui_verify"))),
            design_doc_path=raw.get("designDocPath", raw.get("design_doc_path")),
            reference_repos=list(raw.get("referenceRepos", raw.get("reference_repos", [])) or []),
            qa_policy=qa,
            closeout_policy=closeout,
            delivery=DeliveryPolicy.from_dict(raw.get("delivery", raw.get("deliveryPolicy", raw.get("delivery_policy")))),
            research=research,
            fleet=fleet,
            runners=list(raw.get("runners") or []),
            subtasks=list(raw.get("subtasks") or []),
            dry_run=bool(raw.get("dryRun", raw.get("dry_run", False))),
            version=spec_ver,
            run_id=raw.get("runId", raw.get("run_id")),
            request_id=raw.get("requestId", raw.get("request_id")),
            from_next=raw.get("fromNext", raw.get("from_next")),
            isolation=str(raw.get("isolation", "auto") or "auto"),
            view=raw_view,
            profile=raw_profile,
            paths=list(raw_paths),
            hypotheses=list(raw.get("hypotheses") or []),
            criteria=list(raw.get("criteria") or []),
            max_relays=max(1, int(raw.get("maxRelays", raw.get("max_relays", 4)))),
            max_pair_cycles=max(1, int(raw.get("maxPairCycles", raw.get("max_pair_cycles", 4)))),
            pair_timeout_secs=max(30, int(raw.get("pairTimeoutSecs", raw.get("pair_timeout_secs", 1200)))),
            target_sha=raw.get("targetSha", raw.get("target_sha")),
            target_branch=raw.get("targetBranch", raw.get("target_branch")),
            mainline_verdict_ref=raw.get("mainlineVerdictRef", raw.get("mainline_verdict_ref")),
            incremental_from=(incremental_from.strip() or None) if isinstance(incremental_from, str) else None,
            prior_verdict_ref=(prior_verdict_ref.strip() or None) if isinstance(prior_verdict_ref, str) else None,
            post_formations=list(raw.get("postFormations", raw.get("post_formations", [])) or []),
            allow_same_family_race=bool(raw.get("allowSameFamilyRace", raw.get("allow_same_family_race", False))),
        )

    def effective_profile(self, config: dict[str, Any] | None = None) -> str:
        return resolve_execution_profile(self.profile, config=config)

    def is_turbo(self, config: dict[str, Any] | None = None) -> bool:
        return self.effective_profile(config=config) == "turbo"

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["fleet"] = self.fleet.to_dict()
        if self.profile == "auto":
            data.pop("profile", None)
        if self.ui_verify.is_default():
            data.pop("ui_verify", None)
        else:
            data["ui_verify"]["_explicit_fields"] = sorted(self.ui_verify.explicit_fields())
        if self.delivery.is_default():
            data.pop("delivery", None)
        else:
            data["delivery"]["_explicit_fields"] = sorted(self.delivery.explicit_fields())
        if self.research.is_default():
            data.pop("research", None)
        else:
            data["research"]["_explicit_fields"] = sorted(self.research.explicit_fields())
        return data


@dataclass
class EventEnvelope:
    run_id: str
    seq: int
    event_id: str
    type: str
    ts: str
    actor: str
    task_id: str = ""
    attempt_id: str = ""
    to: str = ""
    subject_sha: str = ""
    in_reply_to: str = ""
    payload_ref: str = ""
    payload: dict[str, Any] = field(default_factory=dict)
    schema_version: int = SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class Briefing:
    run_id: str
    task_id: str
    attempt_id: str
    role: str
    mode: str
    base_sha: str
    target_ref: str
    objective: str
    non_goals: list[str] = field(default_factory=list)
    allowed_paths: list[str] = field(default_factory=list)
    verify_commands: list[str] = field(default_factory=list)
    acceptance_criteria: list[str] = field(default_factory=list)
    dependency_refs: list[dict[str, Any]] = field(default_factory=list)
    next_checkpoint_ref: str = ""
    replay_after: int = 0
    constraints: list[str] = field(default_factory=list)
    schema_version: int = SCHEMA_VERSION
    research_context: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_markdown(self) -> str:
        lines = [
            f"# Briefing: {self.task_id} ({self.role} · {self.mode})",
            "",
            f"- **run_id**: `{self.run_id}`",
            f"- **attempt_id**: `{self.attempt_id}`",
            f"- **base_sha**: `{self.base_sha}`",
            f"- **target_ref**: `{self.target_ref}`",
            "",
            "## 目标",
            self.objective or "(未指定)",
            "",
        ]
        if self.research_context.strip():
            lines.extend(["## 项目已有研究上下文", self.research_context.strip(), ""])
        lines.extend([
            "## 非目标",
            *([f"- {x}" for x in self.non_goals] if self.non_goals else ["- 禁止修改未声明范围与外部仓"]),
            "",
            "## 允许路径",
            *([f"- `{p}`" for p in self.allowed_paths] if self.allowed_paths else ["- (整仓范围，遵循隔离模式约束)"]),
            "",
            "## 验收标准与硬检命令",
            *([f"- 命令: `{c}`" for c in self.verify_commands] if self.verify_commands else ["- (无显式验证命令)"]),
            *([f"- 标准: {c}" for c in self.acceptance_criteria]),
        ])
        if self.dependency_refs:
            lines.extend(["", "## 上游依赖产物", *[f"- {json.dumps(d, ensure_ascii=False)}" for d in self.dependency_refs]])
        if self.next_checkpoint_ref:
            lines.extend(["", f"## 接力检查点\n- `{self.next_checkpoint_ref}`"])
        if self.constraints:
            lines.extend(["", "## 约束", *[f"- {c}" for c in self.constraints]])
        return "\n".join(lines) + "\n"


@dataclass
class NextCheckpoint:
    checkpoint_id: str
    run_id: str
    task_id: str
    attempt_id: str
    base_sha: str
    snapshot_sha: str
    branch: str
    runner: str
    previous_checkpoint_id: str = ""
    round: int = 1
    completed: list[str] = field(default_factory=list)
    verified_delta: str = ""
    passing_tests: list[str] = field(default_factory=list)
    failed_dead_ends: list[str] = field(default_factory=list)
    remaining: list[str] = field(default_factory=list)
    next_instructions: str = ""
    evidence_refs: list[str] = field(default_factory=list)
    verify_passed: bool = False
    done: bool = False
    verify_command: str = ""
    verify_status: str = ""
    verify_failed_targets: list[str] = field(default_factory=list)
    created_at: str = field(default_factory=utc_now_iso)
    schema_version: int = SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "NextCheckpoint":
        return cls(
            checkpoint_id=str(raw.get("checkpoint_id") or raw.get("id") or new_id("next")),
            run_id=str(raw.get("run_id") or ""),
            task_id=str(raw.get("task_id") or ""),
            attempt_id=str(raw.get("attempt_id") or ""),
            base_sha=str(raw.get("base_sha") or ""),
            snapshot_sha=str(raw.get("snapshot_sha") or ""),
            branch=str(raw.get("branch") or ""),
            runner=str(raw.get("runner") or ""),
            previous_checkpoint_id=str(raw.get("previous_checkpoint_id") or raw.get("previous_next") or ""),
            round=int(raw.get("round", 1)),
            completed=list(raw.get("completed") or []),
            verified_delta=str(raw.get("verified_delta") or ""),
            passing_tests=list(raw.get("passing_tests") or []),
            failed_dead_ends=list(raw.get("failed_dead_ends") or raw.get("dead_ends") or []),
            remaining=list(raw.get("remaining") or raw.get("next_steps") or []),
            next_instructions=str(raw.get("next_instructions") or ""),
            evidence_refs=list(raw.get("evidence_refs") or []),
            verify_passed=bool(raw.get("verify_passed", False)),
            done=bool(raw.get("done", False)),
            verify_command=str(raw.get("verify_command") or ""),
            verify_status=str(raw.get("verify_status") or ""),
            verify_failed_targets=[str(item) for item in (raw.get("verify_failed_targets") or []) if str(item).strip()],
            created_at=str(raw.get("created_at") or utc_now_iso()),
        )


@dataclass
class BoardTask:
    id: str
    title: str
    description: str = ""
    role: str = "shard"
    depends_on: list[str] = field(default_factory=list)
    allowed_paths: list[str] = field(default_factory=list)
    runner_hint: str | None = None
    required_checks: list[str] = field(default_factory=list)
    priority: int = 0
    status: str = "queued"
    active_attempt_id: str = ""
    accepted_sha: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "BoardTask":
        raw_paths = raw.get("allowed_paths") or raw.get("paths") or raw.get("owned_paths") or raw.get("ownedPaths") or []
        if isinstance(raw_paths, str):
            raw_paths = [p.strip() for p in raw_paths.split(",") if p.strip()]
        raw_deps = raw.get("depends_on") or raw.get("dependsOn") or raw.get("deps") or []
        if isinstance(raw_deps, str):
            raw_deps = [d.strip() for d in raw_deps.split(",") if d.strip()]
        return cls(
            id=str(raw.get("id") or raw.get("name") or "").strip(),
            title=str(raw.get("title") or raw.get("name") or raw.get("id") or "").strip(),
            description=str(raw.get("description") or ""),
            role=str(raw.get("role") or "shard"),
            depends_on=list(raw_deps),
            allowed_paths=list(raw_paths),
            runner_hint=raw.get("runner_hint") or raw.get("runner"),
            required_checks=list(raw.get("required_checks") or []),
            priority=int(raw.get("priority", 0)),
            status=str(raw.get("status") or "queued"),
            active_attempt_id=str(raw.get("active_attempt_id") or ""),
            accepted_sha=str(raw.get("accepted_sha") or ""),
        )


@dataclass
class TaskBoard:
    run_id: str
    revision: int = 1
    tasks: list[BoardTask] = field(default_factory=list)
    schema_version: int = SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "run_id": self.run_id,
            "revision": self.revision,
            "tasks": [t.to_dict() for t in self.tasks],
        }


@dataclass
class WriteClaim:
    claim_id: str
    run_id: str
    task_id: str
    attempt_id: str
    workspace: str
    paths: list[str] = field(default_factory=list)
    lease_expires_at: float = 0.0
    active: bool = True

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ArtifactEntry:
    kind: str
    uri: str
    sha256: str
    size_bytes: int
    media_type: str = "application/octet-stream"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ArtifactManifest:
    manifest_id: str
    run_id: str
    task_id: str
    attempt_id: str
    base_sha: str
    subject_sha: str
    entries: list[ArtifactEntry] = field(default_factory=list)
    created_at: str = field(default_factory=utc_now_iso)
    schema_version: int = SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "manifest_id": self.manifest_id,
            "run_id": self.run_id,
            "task_id": self.task_id,
            "attempt_id": self.attempt_id,
            "base_sha": self.base_sha,
            "subject_sha": self.subject_sha,
            "entries": [e.to_dict() for e in self.entries],
            "created_at": self.created_at,
        }


@dataclass
class VerifyResult:
    check_id: str
    command: str
    subject_sha: str
    status: str  # pass | fail | not_run | timeout | error
    exit_code: int | None = None
    duration_ms: int = 0
    output_tail: str = ""
    log_ref: str = ""
    env_fingerprint: str = ""
    started_at: str = field(default_factory=utc_now_iso)
    host: str = "local"
    cached: bool = False
    failure_domain: str = ""  # "" | verify_fail | remote_env_error | timeout
    failed_targets: list[str] = field(default_factory=list)
    evidence_files: list[str] = field(default_factory=list)
    pass_index: int = 1
    safety_status: str = "not_run"  # pass | fail | not_run

    def __post_init__(self) -> None:
        if self.safety_status not in ("pass", "fail", "not_run"):
            self.safety_status = "not_run"
        if self.pass_index < 1:
            self.pass_index = 1
        self.evidence_files = [str(path) for path in self.evidence_files if str(path).strip()]

    @property
    def passed(self) -> bool:
        return self.status == "pass"

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["passed"] = self.passed
        return d


def normalize_audit_subscores(raw: Any, *, strict: bool = False) -> dict[str, float]:
    """Return canonical scores, with validation errors surfaced in strict mode."""
    if not isinstance(raw, Mapping):
        if strict:
            raise ValueError("audit subscores must be a mapping")
        return {}

    aliases = {
        "edgecases": "edge_cases",
        "code_architecture": "architecture",
        "code_cleanliness": "architecture",
        "test_rigor": "tests",
    }
    normalized: dict[str, float] = {}
    for key, value in raw.items():
        dimension = key.strip().lower() if isinstance(key, str) else None
        if dimension == "":
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0.0 <= value <= 1.0:
            if strict:
                raise ValueError(f"audit subscore {key!r} must be a finite number in [0, 1]")
            continue
        if dimension is None:
            continue
        dimension = aliases.get(dimension, dimension)
        if dimension in AUDIT_SUBSCORE_DIMENSIONS:
            normalized[dimension] = round(float(value), 4)
    return normalized


def aggregate_audit_subscores(subscores: Mapping[str, Any] | None) -> float | None:
    """Return the mean of the available audit dimensions."""
    normalized = normalize_audit_subscores(subscores)
    if not normalized:
        return None
    return round(sum(normalized.values()) / len(normalized), 4)


@dataclass
class AuditVerdict:
    passed: bool
    verify_passed: bool
    auditor_runner: str
    summary: str
    defects: list[str] = field(default_factory=list)
    error_fingerprint: str = ""
    verify_output_tail: str = ""
    skipped_audit: bool = False
    # v3 structured fields
    verdict_id: str = field(default_factory=lambda: new_id("vrd"))
    run_id: str = ""
    task_id: str = ""
    attempt_id: str = ""
    subject_sha: str = ""
    criteria_rev: str = "v1"
    kind: str = "independent_audit"
    decision: str = ""  # pass | fail | inconclusive
    model_family: str = ""
    evidence_refs: list[str] = field(default_factory=list)
    findings: list[dict[str, Any]] = field(default_factory=list)
    score: float | None = None
    created_at: str = field(default_factory=utc_now_iso)
    schema_version: int = SCHEMA_VERSION
    subscores: dict[str, float] = field(default_factory=dict)
    diff_warning: str = ""
    needs_human_triage: dict[str, Any] | None = None
    audit_round: int = 1
    non_convergence_streak: int = 0
    prior_verdict_id: str = ""
    incremental_from: str = ""

    def __post_init__(self) -> None:
        if not self.decision:
            self.decision = "pass" if self.passed else "fail"
        if self.decision not in VERDICT_DECISIONS:
            self.decision = "inconclusive"
            self.passed = False
        if self.decision != "pass":
            self.passed = False
        self.subscores = normalize_audit_subscores(self.subscores, strict=False) if self.subscores else {}
        if self.score is None and self.subscores:
            self.score = aggregate_audit_subscores(self.subscores)
        self.diff_warning = str(self.diff_warning or "")
        self.prior_verdict_id = str(self.prior_verdict_id or "")
        self.incremental_from = str(self.incremental_from or "")
        self.audit_round = max(1, int(self.audit_round or 1))
        self.non_convergence_streak = max(0, int(self.non_convergence_streak or 0))
        self.needs_human_triage = (
            dict(self.needs_human_triage) if isinstance(self.needs_human_triage, Mapping) else None
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "AuditVerdict":
        return cls(**{item.name: data[item.name] for item in fields(cls) if item.name in data})


@dataclass
class VerdictComparison:
    subject_sha: str
    criteria_rev: str
    mainline_verdict_id: str
    audit_verdict_id: str
    outcome: str  # match_pass | match_fail | mismatch | stale | inconclusive
    details: str = ""
    discrepancies: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RunnerProfile:
    id: str
    adapter: str  # herdr | headless | ssh_tmux | mock
    binary: str
    model_id: str
    model_family: str
    tier: str = "mid"  # high | mid | low
    quota_bucket: str = ""
    interactive: bool = True
    structured_output: bool = False
    supports_add_dir: bool = True
    supports_readonly: bool = False
    allowed_hosts: list[str] = field(default_factory=lambda: ["local"])

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RunnerHealth:
    runner_id: str
    host_id: str = "local"
    status: str = "unknown"  # healthy | degraded | blocked | unknown
    failure_domain: str = ""  # none | cli_compat | auth | rate_limit | network | missing_key
    reason: str = ""
    checked_at: float = field(default_factory=time.time)
    retry_after: float = 0.0
    binary_version: str = ""

    def is_usable(self, now: float | None = None) -> bool:
        t = time.time() if now is None else now
        if self.status == "healthy":
            return True
        if self.status == "degraded" and self.retry_after > 0 and t >= self.retry_after:
            return True
        return False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class QuotaBucket:
    bucket_id: str
    max_concurrent: int = 4
    in_flight: int = 0
    retry_after: float = 0.0
    status: str = "healthy"  # healthy | rate_limited | blocked

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CloseoutResult:
    ok: bool
    policy: str
    status: str  # plan_ready | committed | merged | pr_open | cleaned | failed
    commit_sha: str | None = None
    target_branch: str | None = None
    work_branch: str | None = None
    pr_url: str | None = None
    cleaned_worktrees: bool = False
    cleaned_branches: bool = False
    cleaned_temp_dirs: bool = False
    cleaned_terminals: bool = False
    cleaned_ui_scratch: bool = False
    summary: str = ""
    plan_only: bool = False
    verified_sha: str | None = None
    ui_verify: dict[str, Any] | None = None
    research_summary: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        if self.ui_verify is None:
            data.pop("ui_verify", None)
        if not self.research_summary:
            data.pop("research_summary", None)
        return data


@dataclass
class FleetNode:
    id: str
    host_alias: str
    hostname: str | None = None
    os: str = "linux"
    is_local: bool = False
    online: bool = False
    executor_kind: str = "ssh_tmux"  # herdr | ssh_tmux | ssh_wsl
    load1: float | None = None
    ncpu: int | None = None
    mem_free_mb: int | None = None
    gpus: list[dict[str, Any]] = field(default_factory=list)
    available_clis: list[str] = field(default_factory=list)
    active_jobs: int = 0
    git_hub_ready: bool = False
    max_concurrent: int | None = None
    arch: str = ""
    disk_free_mb: int | None = None
    wsl_distro: str = ""
    capabilities: list[str] = field(default_factory=list)
    active_sessions: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ComputeNodeStatus:
    host_alias: str
    online: bool = False
    os: str = "linux"
    arch: str = ""
    wsl_distro: str = ""
    ncpu: int | None = None
    mem_free_mb: int | None = None
    disk_free_mb: int | None = None
    load1: float | None = None
    gpus: list[dict[str, Any]] = field(default_factory=list)
    capabilities: list[str] = field(default_factory=list)
    max_slots: int = 2
    active_slots: int = 0
    excluded: bool = False
    circuit_open_until: float = 0.0
    last_error: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ComputeRunResult:
    ok: bool
    status: str  # pass | fail | timeout | error
    exit_code: int | None = None
    host: str = "local"
    slot: int = 0
    duration_ms: int = 0
    output: str = ""
    output_tail: str = ""
    failure_domain: str = ""  # "" | verify_fail | remote_env_error | timeout
    env_fingerprint: str = ""
    failed_targets: list[str] = field(default_factory=list)
    cached: bool = False
    shard_results: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class EventEmitter:
    """Emits NDJSON events (`--json-events`) for OPC OS & CLI observability, with optional ledger sink."""

    def __init__(
        self,
        json_mode: bool = False,
        stream: Any = None,
        callback: Callable[[dict[str, Any]], None] | None = None,
        run_id: str = "",
    ):
        self.json_mode = json_mode
        self.stream = stream or sys.stdout
        self.callback = callback
        self.run_id = run_id
        self.history: list[dict[str, Any]] = []

    def emit(self, event_type: str, **payload: Any) -> dict[str, Any]:
        evt: dict[str, Any] = {
            "ts": utc_now_iso(),
            "event": event_type,
            **payload,
        }
        if self.run_id and "run_id" not in evt:
            evt["run_id"] = self.run_id
        self.history.append(evt)
        if self.callback:
            self.callback(evt)
        if self.json_mode:
            self.stream.write(json.dumps(evt, ensure_ascii=False) + "\n")
            self.stream.flush()
        return evt


@dataclass(frozen=True)
class GraphNode:
    id: str
    kind: str  # GRAPH_NODE_KINDS
    owner: str | None
    label: str
    status: str
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "kind": self.kind,
            "owner": self.owner,
            "label": self.label,
            "status": self.status,
            "data": dict(self.data),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "GraphNode":
        return cls(
            id=str(raw["id"]),
            kind=str(raw["kind"]),
            owner=raw.get("owner"),
            label=str(raw.get("label", "")),
            status=str(raw.get("status", "unknown")),
            data=dict(raw.get("data") or {}),
        )


@dataclass(frozen=True)
class GraphEdge:
    id: str
    kind: str  # GRAPH_EDGE_KINDS
    source: str
    target: str
    data: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": self.id,
            "kind": self.kind,
            "from": self.source,
            "to": self.target,
        }
        if self.data is not None:
            out["data"] = dict(self.data)
        return out

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "GraphEdge":
        data = raw.get("data")
        return cls(
            id=str(raw["id"]),
            kind=str(raw["kind"]),
            source=str(raw["from"]),
            target=str(raw["to"]),
            data=dict(data) if isinstance(data, dict) else None,
        )


@dataclass(frozen=True)
class GraphLiveTerminal:
    address: str
    status: str
    pane_id: str | None = None
    tab_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"address": self.address, "status": self.status}
        if self.pane_id:
            out["pane_id"] = self.pane_id
        if self.tab_id:
            out["tab_id"] = self.tab_id
        return out


@dataclass(frozen=True)
class GraphLiveState:
    status: str  # ok | unavailable
    observed_at: str
    terminals: dict[str, GraphLiveTerminal] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "observed_at": self.observed_at,
            "terminals": {k: v.to_dict() for k, v in sorted(self.terminals.items())},
        }


@dataclass(frozen=True)
class GraphSnapshot:
    scope_kind: str  # run | batch | repo
    scope_id: str
    revision: str
    event_cursors: dict[str, int]
    nodes: tuple[GraphNode, ...] = ()
    edges: tuple[GraphEdge, ...] = ()
    live: GraphLiveState | None = None
    schema_version: int = GRAPH_SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "schema_version": self.schema_version,
            "scope": {"kind": self.scope_kind, "id": self.scope_id},
            "revision": self.revision,
            "event_cursors": dict(sorted(self.event_cursors.items())),
            "nodes": [n.to_dict() for n in self.nodes],
            "edges": [e.to_dict() for e in self.edges],
        }
        if self.live is not None:
            out["live"] = self.live.to_dict()
        return out


def default_viz_dir(ledger_db_path: Path | None = None) -> Path:
    """Return atomic viz snapshot cache directory alongside ledger.db (~/.herdr/hflow/viz)."""
    base = ledger_db_path.parent if ledger_db_path is not None else default_hflow_home()
    return base / "viz"


@dataclass(frozen=True)
class RunnerTelemetryStats:
    """Rolling reliability and latency metrics for one runner, model, or family."""

    key: str
    cli: str = ""
    model_id: str = ""
    model_family: str = "unknown"
    total: int = 0
    ok_count: int = 0
    verify_total: int = 0
    verify_pass_count: int = 0
    recent_failures: int = 0
    avg_duration_secs: float = 0.0
    reliability: float = 0.75
    degraded: bool = False
    top_failure_domain: str = ""
    last_recorded_at: float = 0.0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    cost_usd_micros: int = 0
    parsed_usage_samples: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "RunnerTelemetryStats":
        return cls(
            key=str(raw.get("key", "")),
            cli=str(raw.get("cli", "")),
            model_id=str(raw.get("model_id", "")),
            model_family=str(raw.get("model_family", "unknown")),
            total=int(raw.get("total", 0)),
            ok_count=int(raw.get("ok_count", 0)),
            verify_total=int(raw.get("verify_total", 0)),
            verify_pass_count=int(raw.get("verify_pass_count", 0)),
            recent_failures=int(raw.get("recent_failures", 0)),
            avg_duration_secs=float(raw.get("avg_duration_secs", 0.0)),
            reliability=float(raw.get("reliability", 0.75)),
            degraded=bool(raw.get("degraded", False)),
            top_failure_domain=str(raw.get("top_failure_domain", "")),
            last_recorded_at=float(raw.get("last_recorded_at", 0.0)),
            input_tokens=int(raw.get("input_tokens", 0) or 0),
            output_tokens=int(raw.get("output_tokens", 0) or 0),
            cache_read_tokens=int(raw.get("cache_read_tokens", 0) or 0),
            cache_write_tokens=int(raw.get("cache_write_tokens", 0) or 0),
            cost_usd_micros=int(raw.get("cost_usd_micros", 0) or 0),
            parsed_usage_samples=int(raw.get("parsed_usage_samples", 0) or 0),
        )
