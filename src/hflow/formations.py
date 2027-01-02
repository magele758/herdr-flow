"""Execution formations and their shared verification and closeout gates."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import CancelledError, FIRST_COMPLETED, Future, ThreadPoolExecutor, wait as wait_futures
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
import inspect
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
from statistics import median
import sys
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread, current_thread, main_thread
import time
from typing import Any, Protocol

from . import (
    evolve_loop,
    fleet as fleet_module,
    ledger as ledger_module,
    memory as memory_module,
    model_stack,
    repo_rules,
    resources as resources_module,
    ui_verify,
    v1_driver,
    viz_auto,
    worktree_gc,
)

try:
    from . import prune
except ImportError:  # flat import / single-file embed
    try:
        import prune
    except ImportError:
        prune = None
from .comms import EventComms
from .compute_pool import ComputePool, build_rerun_command, targets_within_command_scope
from .contracts import (
    AuditVerdict, BoardTask, Briefing, DEFAULT_MAX_CONCURRENT_JOBS, DEFAULT_MIN_QUALITY_RELIABILITY,
    DEFAULT_MIN_RACE_QUALITY_SCORE, DEFAULT_MIN_RELIABILITY_SAMPLES, DEFAULT_SPECULATIVE_REPAIR_MIN_SCORE,
    DEFAULT_SPECULATIVE_REPAIR_MODE, DeliveryPolicy, EventEmitter, ExecutionSpec, FleetNode,
    MAX_CONCURRENT_JOBS, NextCheckpoint, RunnerProfile,
    TURBO_DEFAULT_RACE_CANDIDATES, TURBO_SPECULATIVE_REPAIR_RUNNERS, VerifyResult, WriteClaim,
    compute_pool_config, execution_profile_config, new_id, resolve_effective_concurrency_limit, utc_now_iso,
)
from .delivery import DeliveryEngine, format_escalation_report
from .executor_manifest import canonical_cli_name
from .fleet import select_node
from .ledger import Ledger, LedgerConflictError
from .memory import SharedMemory, compare_verdicts, parse_strict_verdict_json, validate_board_dag
from .qa_closeout import (
    DEFAULT_NON_CONVERGENCE_ABORT_ROUNDS,
    _ADVISORY_DEFECT_RE,
    _BLOCKING_DEFECT_RE,
    _demote_adversarial_defects,
    _format_advisory_summary,
    _is_infra_or_timeout_result,
    _qa_risk,
    _verify_result,
    build_needs_human_triage,
    classify_audit_defects,
    compute_error_fingerprint,
    run_closeout,
    run_qa_loop,
    runner_family,
)
from .resources import ResourceManager, _BUILTINS, _runner_id
from .workspace_hydration import hydrate_workspace, resolve_hydration_policy


_RUNNER_TIER_RANK = {"high": 0, "mid": 1, "low": 2}
QA_FIX_SCOPE_CONSTRAINT = (
    "Fix ONLY the reported QA defects directly in place — NEVER spawn nested subagents "
    "(no multi-layer research/code/audit fan-out). Run ONLY minimal targeted unit tests for "
    "the affected files/defects; NEVER repeat the full-repo verify_command, full build, or "
    "full evaluation (the outer QA loop runs full verification and independent audit "
    "immediately after your commit)."
)


def _valid_score(score: Any) -> tuple[bool, float | None]:
    if score is None:
        return True, None
    if isinstance(score, bool) or not isinstance(score, (int, float)):
        return False, None
    try:
        value = float(score)
    except (TypeError, ValueError, OverflowError):
        return False, None
    if not math.isfinite(value):
        return False, None
    return True, value
_INTENT = {
    "audit": (
        "审计|盲审|独立核实|复核|核查|争议|比对判决",
        r"audit|verify\s+claim|independent\s+review|dispute",
    ),
    "relay": (
        "接力|跨会话|续跑|交棒|交接|分阶段推进",
        r"relay|handoff|multi[-\s]session|long[-\s]horizon|migration",
    ),
    "race": (
        "赛马|多路试探|多方案|对比方案|破题|择优|比选",
        r"race|benchmark|explore|prototype|multiple\s+approaches",
    ),
    "pair": (
        "结对|高频往返|双人攻坚|死锁|疑难|瓶颈|互评|挑刺",
        r"pair|deadlock|flaky|hard\s+bug|bottleneck|ping[-\s]pong",
    ),
    "decompose": ("拆解|分片|多模块|并行开发", r"decompose|shard|multi[-\s]module"),
}
_ROLES = {
    "solo": ["worker"],
    "race": ["candidate", "auditor"],
    "relay": ["relay"],
    "pair": ["driver", "navigator"],
    "decompose": ["shard", "integrator"],
    "audit": ["auditor"],
}
_HYPOTHESES = (
    "针对最小可行改动，验证关键假设并控制变更范围。",
    "从根因和替代架构切入，验证长期正确性和维护成本。",
    "从边界条件与真实约束切入，寻找可量化验证的方案。",
    "从性能与资源上限切入，验证吞吐、延迟和并发边界。",
    "从失败模式与回滚路径切入，验证可观测性与恢复成本。",
    "从接口契约与兼容性切入，验证调用方不受破坏。",
)


def resolve_formation(spec: ExecutionSpec) -> tuple[str, str]:
    """Resolve an explicit mode or apply the ordered intent signals."""
    if spec.formation != "auto":
        return spec.formation, "explicit_mode"
    if spec.from_next:
        return "relay", "从指定 Next 检查点续跑"

    text = f"{spec.title}\n{spec.description}"

    def matches(mode: str) -> bool:
        chinese, english = _INTENT[mode]
        return bool(re.search(rf"{chinese}|(?<![A-Za-z0-9_])(?:{english})(?![A-Za-z0-9_])", text, re.I))

    if spec.mainline_verdict_ref or matches("audit"):
        return "audit", "需要独立核实或比对主线判决"
    if matches("relay"):
        return "relay", "需要跨阶段交接与续跑"
    if len(spec.hypotheses) >= 2 or matches("race"):
        return "race", "需要并行探索并比较不同方案"
    if matches("pair"):
        return "pair", "需要双角色高频往返解决瓶颈"
    if len(spec.subtasks) >= 2 or len(spec.paths) >= 2 or matches("decompose"):
        return "decompose", "存在需要拆分的任务或路径"
    if spec.complexity == "simple":
        return "solo", "任务简单，交由单个执行者"
    if spec.complexity == "complex":
        return "decompose", "任务较复杂，按分片组织执行"
    return "solo", "没有匹配多角色协作信号"


@dataclass
class WorkerTask:
    name: str
    runner: str
    work_dir: str
    description: str = ""
    branch: str | None = None
    node: FleetNode | None = None
    role: str = "worker"
    paths: list[str] = field(default_factory=list)
    checkpoint: dict | None = None
    round_idx: int = 0
    defects: list[str] = field(default_factory=list)
    feedback_text: str = ""
    run_id: str = ""
    task_id: str = ""
    attempt_id: str = ""
    base_sha: str = ""
    readonly: bool = False
    hypothesis: str = ""


class WorkerExecutor(Protocol):
    def spawn_worker(self, task: WorkerTask) -> Any: ...
    def wait_worker(self, handle: Any) -> dict: ...
    def send_fix(self, handle: Any, round_idx: int, defects: list[str], feedback_text: str) -> Any: ...
    def send_message(self, handle: Any, text: str) -> bool: ...
    def run_verify(self, command: str, work_dir: str, *, subject_sha: str = "") -> Any: ...
    def run_audit(self, work_dir: str, runner: str, *, depth: str, subject_sha: str = "", criteria: list[str] | None = None, readonly: bool = True) -> AuditVerdict | dict | str: ...
    def cleanup(self) -> Any: ...
    def merge_branch(self, branch: str, work_dir: str) -> Any: ...
    def create_worktree(self, repo_path: str, branch: str, *, source_dir: str, base_sha: str = "") -> str: ...
    def read_checkpoint(self, path: str) -> dict | None: ...
    def write_checkpoint(self, path: str, checkpoint: dict) -> Any: ...


@dataclass
class _Attempt:
    task: WorkerTask
    handle: Any = None
    result: dict[str, Any] = field(default_factory=dict)
    sha: str = ""
    error: str = ""
    event_cursor: int = 0
    started_at: float = 0.0
    verify_passed: bool | None = None
    mode: str = ""
    objective: str = ""
    checks: list[str] | None = None
    checkpoint_obj: NextCheckpoint | None = None
    dependencies: list[dict[str, Any]] | None = None
    teardown_failed: bool = False
    failover_count: int = 0
    telemetry_meta: dict[str, str] = field(default_factory=dict)
    telemetry_override: bool = False
    cancel_requested: Event | None = None
    verifying: bool = False
    checked_at: int = 0
    cleanup_lock: Any = field(default_factory=Lock, repr=False, compare=False)
    audit_verdict: AuditVerdict | None = None
    verification: VerifyResult | None = None
    previous_verification: VerifyResult | None = None
    fix_handle: Any = None
    usage_log_path: str = ""

    def cancelled(self) -> bool:
        return self.cancel_requested is not None and self.cancel_requested.is_set()


class _RunEvents:
    """Bridge QA and closeout's emitter interface to both run event stores."""

    def __init__(
        self, orchestrator: FormationOrchestrator,
        on_verify_result: Callable[[dict[str, Any]], None] | None = None,
    ):
        self.orchestrator = orchestrator
        self.on_verify_result = on_verify_result

    def emit(self, event_type: str, **payload: Any) -> None:
        self.orchestrator._event(event_type, **payload)
        if event_type == "verify_result" and self.on_verify_result is not None:
            self.on_verify_result(payload)


class _RemoteVerificationStopped(Exception):
    """Exit QA after verification and before it schedules a code fix."""

    def __init__(self, round_idx: int):
        super().__init__(round_idx)
        self.round_idx = round_idx


def _verification_from_checkpoint(checkpoint: NextCheckpoint | None) -> VerifyResult | None:
    """Restore a failed verification so a resumed relay still fail-first reruns."""
    if checkpoint is None or checkpoint.verify_passed:
        return None
    targets = [str(item) for item in (checkpoint.verify_failed_targets or []) if str(item).strip()]
    if checkpoint.verify_status != "fail" or not targets:
        return None
    return VerifyResult(
        "relay-resume", checkpoint.verify_command or "", checkpoint.snapshot_sha, "fail",
        failure_domain="verify_fail", failed_targets=targets,
    )


_STALE_FAIL_FIRST_RE = re.compile(
    r"AttributeError:\s+.*has no attribute|"
    r"ModuleNotFoundError:|"
    r"ImportError:\s+Failed to import test module|"
    r"ERROR:\s+file or directory not found:|"
    r"\bcollected 0 items\b|"
    r"\bno tests ran\b|"
    r"\bNo tests found\b|"
    r"test file .* does not exist",
    re.IGNORECASE,
)


def _is_stale_fail_first_result(result: VerifyResult | None) -> bool:
    """True when a targeted fail-first rerun failed because a selector was renamed/deleted."""
    if result is None or result.status != "fail":
        return False
    if result.exit_code in (4, 5):
        return True
    tail = result.output_tail or ""
    return bool(_STALE_FAIL_FIRST_RE.search(tail))


def _command_matches_previous_fail_first(command: str, previous: VerifyResult, targeted: str) -> bool:
    """True when ``previous`` came from ``command`` (or from a prior fail-first rerun of ``command``)."""
    prev_cmd = (previous.command or "").strip()
    if not prev_cmd or prev_cmd == command.strip():
        return True
    if not (previous.check_id or "").endswith("-fail-first"):
        return False
    if not targets_within_command_scope(command, previous.failed_targets):
        return False
    if prev_cmd == targeted:
        return True
    if " -- " in targeted:
        if " -- " not in prev_cmd:
            return False
        return prev_cmd.partition(" -- ")[0] == targeted.partition(" -- ")[0]
    return build_rerun_command(prev_cmd, previous.failed_targets) == targeted


def _fail_first_feedback(feedback: str, verification: VerifyResult | None) -> str:
    if verification is None or verification.status != "fail" or not verification.failed_targets:
        return feedback
    targets = list(dict.fromkeys(verification.failed_targets))[:16]
    return f"{feedback}\n\n[Fail-First Targets]\n" + "\n".join(f"- {target}" for target in targets)


def _remote_verify_failure(result: VerifyResult) -> dict[str, Any]:
    return {
        "ok": False, "passed": False, "reason": "remote_env_error",
        "failure_domain": "remote_env_error", "verification": result.to_dict(),
    }


def _remote_verify_message(result: VerifyResult) -> str:
    host = f" ({result.host})" if result.host else ""
    return f"Remote verification infrastructure error{host}: {result.output_tail or result.failure_domain}"


def _git(work_dir: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "--no-optional-locks", "-C", work_dir, *args],
        stdin=subprocess.DEVNULL, text=True, capture_output=True, check=False,
    )


def _merge_host_counts(
    base: Mapping[str, int] | None,
    extra: Mapping[str, int] | None,
) -> dict[str, int]:
    merged: dict[str, int] = {}
    for source in (base, extra):
        if not source:
            continue
        for host, count in source.items():
            key = str(host or "").strip() or "local"
            try:
                val = max(0, int(count))
            except (TypeError, ValueError):
                continue
            if val > 0:
                merged[key] = merged.get(key, 0) + val
    return merged


def _mirror_allowed_untracked(
    source_dir: str | Path,
    dest_dir: str | Path,
    allowed_paths: list[str] | tuple[str, ...] | None,
) -> bool:
    """Mirror gitignored artifacts matching allowed_paths (including whole-repo '.'/[]) into a review clone."""
    if allowed_paths is None:
        return False
    src_root = Path(source_dir).resolve()
    dst_root = Path(dest_dir).resolve()
    if src_root == dst_root or not _is_repository(str(src_root)):
        return False
    skip_dirs = frozenset({
        ".hflow",
        ".agent-state",
        "__pycache__",
        ".pytest_cache",
        "node_modules",
        ".venv",
        "venv",
        ".tox",
        ".mypy_cache",
        ".ruff_cache",
        ".nox",
    })

    compiled_rules: list[tuple[memory_module._ScopePattern, set[str], str]] = []
    if len(allowed_paths) == 0:
        # Canonical normalized whole-repository scope (e.g. board normalized '.' / './' -> []).
        compiled_rules.append((memory_module._ScopePattern([]), set(), ""))
    else:
        for raw_pattern in allowed_paths:
            if not isinstance(raw_pattern, str):
                continue
            try:
                normalized_list = memory_module._normalize_paths([raw_pattern])
            except memory_module.MemoryValidationError:
                continue
            if not normalized_list:
                # Explicit whole-repository scope ('.' / './' / './.').
                compiled_rules.append((memory_module._ScopePattern([]), set(), ""))
                continue
            pattern = normalized_list[0]
            parts = pattern.split("/")
            if not parts or parts[0] == ".git":
                continue
            literal_parts: list[str] = []
            for part in parts:
                if any(ch in part for ch in ("*", "?", "[")):
                    break
                literal_parts.append(part)
            literal_prefix = "/".join(literal_parts)
            compiled_rules.append((memory_module._ScopePattern([pattern]), set(parts), literal_prefix))

    if not compiled_rules:
        return False

    queries: list[list[str]] = []
    has_unprefixed = any(not prefix for _, _, prefix in compiled_rules)
    if has_unprefixed:
        all_explicit: set[str] = set()
        for _, explicit_parts, _ in compiled_rules:
            all_explicit.update(explicit_parts)
        excludes: list[str] = []
        for d in sorted(skip_dirs - all_explicit):
            excludes.append(f":(exclude,literal){d}")
            excludes.append(f":(exclude,glob)**/{d}/**")
        queries.append([".", *excludes])
    else:
        seen_prefixes: set[str] = set()
        for _, _, prefix in compiled_rules:
            if prefix in seen_prefixes:
                continue
            seen_prefixes.add(prefix)
            prefix_parts = prefix.split("/")
            src_candidate = src_root / Path(*prefix_parts)
            if not src_candidate.exists() and not src_candidate.is_symlink():
                continue
            try:
                resolved_cand = src_candidate.resolve(strict=False)
            except OSError:
                continue
            if not resolved_cand.is_relative_to(src_root):
                continue
            queries.append([f":(literal){prefix}"])

    if not queries:
        return False

    has_artifacts = False
    seen_rel: set[str] = set()
    for pathspecs in queries:
        listing = subprocess.run(
            [
                "git", "--no-optional-locks", "-C", str(src_root),
                "ls-files", "--others", "--ignored", "--exclude-standard", "-z",
                "--", *pathspecs,
            ],
            env=memory_module._git_env(),
            stdin=subprocess.DEVNULL, text=False, capture_output=True, check=False,
        )
        if listing.returncode != 0 or not listing.stdout:
            continue
        for raw_entry in listing.stdout.split(b"\x00"):
            if not raw_entry:
                continue
            rel = os.fsdecode(raw_entry)
            if not rel or rel in seen_rel or "\x00" in rel or rel.startswith("/"):
                continue
            rel_parts = rel.split("/")
            if any(p in ("", ".", "..", ".git") for p in rel_parts):
                continue
            matched = False
            for matcher, explicit_parts, _ in compiled_rules:
                if not matcher.matches_path(rel):
                    continue
                if any(p in skip_dirs and p not in explicit_parts for p in rel_parts):
                    continue
                matched = True
                break
            if not matched:
                continue
            seen_rel.add(rel)
            rel_path = Path(*rel_parts)
            src_file = src_root / rel_path
            if src_file.is_dir() and not src_file.is_symlink():
                continue
            if not src_file.exists() and not src_file.is_symlink():
                continue
            try:
                src_resolved = src_file.resolve(strict=True)
            except OSError:
                continue
            if not src_resolved.is_relative_to(src_root):
                continue
            try:
                if ".git" in src_resolved.relative_to(src_root).parts:
                    continue
            except ValueError:
                continue
            dst_file = dst_root / rel_path
            # Reject any symlink escape along the destination path before mkdir or copy.
            escaped = False
            cursor = dst_root
            for part in rel_parts:
                cursor = cursor / part
                if cursor.exists() or cursor.is_symlink():
                    try:
                        if not cursor.resolve(strict=False).is_relative_to(dst_root):
                            escaped = True
                            break
                    except OSError:
                        escaped = True
                        break
            if escaped:
                # Never write through a symlink leaving dst_root; if hydrate_workspace
                # symlinked an artifact straight from src_root, still force local verify.
                try:
                    if dst_file.exists() and dst_file.resolve(strict=True).is_relative_to(src_root):
                        has_artifacts = True
                except OSError:
                    pass
                continue
            if dst_file.exists() or dst_file.is_symlink():
                has_artifacts = True
                continue
            try:
                dst_file.parent.mkdir(parents=True, exist_ok=True)
                if not dst_file.parent.resolve(strict=False).is_relative_to(dst_root):
                    continue
                if src_file.is_symlink():
                    target_raw = os.readlink(src_file)
                    link_target_resolved = (dst_file.parent / target_raw).resolve(strict=False)
                    if (
                        not os.path.isabs(target_raw)
                        and link_target_resolved.is_relative_to(dst_root)
                        and ".git" not in link_target_resolved.relative_to(dst_root).parts
                    ):
                        os.symlink(target_raw, dst_file)
                    elif src_resolved.is_file():
                        shutil.copy2(src_resolved, dst_file)
                    else:
                        continue
                elif src_resolved.is_file():
                    shutil.copy2(src_resolved, dst_file)
                else:
                    continue
                has_artifacts = True
            except OSError:
                continue
    return has_artifacts


def _is_repository(work_dir: str) -> bool:
    path = Path(work_dir).resolve()
    if not path.is_dir():
        return False
    try:
        result = _git(work_dir, "rev-parse", "--show-toplevel")
    except FileNotFoundError:
        return False
    return result.returncode == 0 and Path(result.stdout.strip()).resolve() == path


def _strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value] if value.strip() else []
    return [item for item in value if isinstance(item, str) and item.strip()] if isinstance(value, list) else []


def _blocking_p0_feedback(result: Any) -> tuple[list[str], str]:
    """Feedback for a single UI fix. Only blocking P0 findings are included."""
    lines: list[str] = []
    for item in list(getattr(result, "blocking_p0", None) or []):
        text = ""
        if isinstance(item, str):
            text = item.strip()
        elif isinstance(item, dict):
            for key in ("summary", "message", "detail", "reason", "title"):
                value = item.get(key)
                if isinstance(value, str) and value.strip():
                    text = value.strip()
                    break
            if not text:
                text = json.dumps(item, ensure_ascii=False, sort_keys=True)
        elif item is not None:
            text = str(item).strip()
        if text:
            lines.append(text)
    lines = list(dict.fromkeys(lines))
    feedback = "\n".join(lines)
    if not feedback:
        feedback = str(getattr(result, "reason", "") or "").strip() or "UI verification reported a blocking P0"
        lines = [feedback]
    return lines, feedback


def _display_value(value: Any) -> str | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None
        return f"{value:.3f}".rstrip("0").rstrip(".") or "0"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        text = " ".join(value.split())
        return text or None
    return None


def _is_failed_criterion(entry: dict[str, Any]) -> bool:
    for key in ("passed", "ok", "met"):
        value = entry.get(key)
        if isinstance(value, bool):
            return not value
    for key in ("status", "decision", "result"):
        value = entry.get(key)
        if isinstance(value, str) and value.strip():
            state = value.strip().lower()
            if state in {"pass", "passed", "ok", "met", "success"}:
                return False
            if state in {"fail", "failed", "block", "blocked", "error"}:
                return True
    return True


def _review_criteria_results(result: Any) -> list[Any]:
    review = getattr(result, "review", None)
    if not isinstance(review, dict):
        return []
    found = review.get("criteria_results")
    if found is None:
        verdict = review.get("verdict")
        if isinstance(verdict, dict):
            found = verdict.get("criteria_results")
    return list(found) if isinstance(found, list) else []


def _failed_criteria_lines(result: Any) -> list[str]:
    lines: list[str] = []
    for entry in _review_criteria_results(result):
        if isinstance(entry, str):
            text = " ".join(entry.split())
            if text:
                lines.append(f"Failed criterion: criterion={text}")
            continue
        if not isinstance(entry, dict) or not _is_failed_criterion(entry):
            continue
        parts: list[str] = []
        for key in ("criterion", "evidence", "timestamp_sec"):
            shown = _display_value(entry.get(key))
            if shown is not None:
                parts.append(f"{key}={shown}")
        if parts:
            lines.append("Failed criterion: " + "; ".join(parts))
    return lines


def _blocking_p0_detail_lines(result: Any) -> list[str]:
    """Structured P0 context beyond the one-line summary already sent to the worker."""
    lines: list[str] = []
    detail_keys = ("timestamp_sec", "category", "evidence", "suggested_fix")
    for item in list(getattr(result, "blocking_p0", None) or []):
        if not isinstance(item, dict):
            continue
        if not any(_display_value(item.get(key)) is not None for key in detail_keys):
            continue
        parts: list[str] = []
        for key in ("timestamp_sec", "category", "summary", "evidence", "suggested_fix"):
            shown = _display_value(item.get(key))
            if shown is not None:
                parts.append(f"{key}={shown}")
        if parts:
            lines.append("P0 " + "; ".join(parts))
    return lines


def _enrich_ui_fix_feedback(result: Any, feedback: str) -> str:
    extra = [*_failed_criteria_lines(result), *_blocking_p0_detail_lines(result)]
    if not extra:
        return feedback
    parts = [feedback, *extra] if feedback else extra
    return "\n".join(parts)


def _ui_payload_has_koto_confirm_block(payload: dict[str, Any] | None) -> bool:
    if not isinstance(payload, dict):
        return False
    for item in payload.get("blocking_p0") or []:
        if isinstance(item, dict) and str(item.get("category") or "") == "koto_confirm_blocked":
            return True
    capture = payload.get("capture")
    if isinstance(capture, dict):
        tel = capture.get("telemetry")
        if isinstance(tel, dict) and tel.get("driver") == "koto" and tel.get("koto_confirm_blocked") is True:
            return True
    return False


def _ui_verify_gate(payload: dict[str, Any], *, blocked: bool | None = None) -> dict[str, Any]:
    status = str(payload.get("status") or "")
    decision = str(payload.get("decision") or "")
    confirm_blocked = _ui_payload_has_koto_confirm_block(payload)
    is_blocked = True if confirm_blocked else (bool(payload.get("blocked")) if blocked is None else blocked)
    if is_blocked:
        state = "blocked"
    elif decision == "inconclusive" or status == "inconclusive":
        state = "inconclusive"
    elif decision == "pass" or status == "pass":
        state = "pass"
    elif status in ("not_run", "off"):
        state = "off"
    else:
        state = status or "pass"
    reason = str(payload.get("reason") or "")
    summary = str(payload.get("summary") or "")
    one_line = summary or reason
    if not one_line and state != "off":
        one_line = f"UI VERIFY {state.upper()} P0×{payload.get('p0_count', 0)} P1×{payload.get('p1_count', 0)}"
    return {
        "state": state,
        "blocked": is_blocked,
        "reason": reason,
        "one_line": one_line,
        "decision": decision,
        "status": status,
        "p0_count": payload.get("p0_count", 0),
        "p1_count": payload.get("p1_count", 0),
        "subject_sha": payload.get("subject_sha") or "",
        "verdict_id": payload.get("verdict_id") or "",
        "manifest_id": payload.get("manifest_id") or "",
    }


def _delivery_fix_instructions(verdict: Any) -> list[str]:
    if verdict is None:
        return []
    if isinstance(verdict, dict):
        raw = verdict.get("fix_instructions", verdict.get("fixInstructions"))
    else:
        raw = getattr(verdict, "fix_instructions", None)
    if isinstance(raw, str):
        text = raw.strip()
        return [text] if text else []
    if isinstance(raw, (list, tuple)):
        return [str(item).strip() for item in raw if str(item).strip()]
    return []


def _worker_error(result: dict[str, Any]) -> str:
    code = result.get("returncode", result.get("exit_code"))
    status = result.get("status")
    status_lower = status.lower() if isinstance(status, str) else ""
    if (
        result.get("ok") is False or result.get("passed") is False
        or status_lower in ("failed", "error", "timeout", "blocked", "cancelled", "quota_exhausted")
        or str(result.get("failure_domain") or "").lower() == "quota_exhausted"
        or (type(code) is int and code != 0)
    ):
        return str(result.get("error") or result.get("summary") or f"Worker failed ({code or status or 'error'})")
    return ""


class FormationOrchestrator:
    """Run the formations against the same ledger, comms, memory and compute resources."""

    def __init__(
        self,
        spec: ExecutionSpec,
        executor: WorkerExecutor,
        emitter: EventEmitter | None = None,
        fleet_nodes: list[FleetNode] | None = None,
        *,
        ledger: Ledger | None = None,
        comms: EventComms | None = None,
        memory: SharedMemory | None = None,
        resources: ResourceManager | None = None,
        no_viz: bool = False,
        delivery_engine: Any = None,
    ):
        self.spec, self._repo_rules = repo_rules.enrich_execution_spec(spec)
        self.executor = executor
        self.comms = comms or getattr(memory, "comms", None) or getattr(executor, "comms", None)
        self.ledger = ledger or next(
            (component.ledger for component in (self.comms, memory, resources)
             if component is not None), None
        ) or getattr(executor, "ledger", None)
        self.memory = memory
        self.resources = resources
        self.no_viz = no_viz
        self.delivery_engine = delivery_engine
        self.emitter = emitter or getattr(self.comms, "emitter", None) or EventEmitter()
        self.fleet_nodes = fleet_nodes if fleet_nodes is not None else getattr(executor, "fleet_nodes", [])
        self._fleet_warnings: set[tuple[str, str]] = set()
        self._compute_pool: ComputePool | None = None
        self.repo = str(Path(spec.repo_path).expanduser().resolve())
        self.run_id = ""
        self.base_sha = ""
        self.mode = ""
        self._abort_signum: int | None = None
        self._aborting = False
        self._event_lock = Lock()
        self._failover_lock = Lock()
        self._exhausted_runners: set[str] = set()
        self._exhausted_buckets: set[str] = set()
        self._exhausted_runner_buckets: dict[str, str] = {}
        self._active_pool: list[str] = []
        self._active_reviewers: list[str] = []
        self._run_events = _RunEvents(self)
        self._profiles: dict[str, RunnerProfile] = {}

    def _profile(self) -> str:
        return self.spec.effective_profile()

    def _is_turbo(self) -> bool:
        return self.spec.is_turbo()

    def _turbo_cfg(self) -> dict[str, Any]:
        return execution_profile_config()

    def _bind_services(self) -> None:
        self.ledger = self.ledger or Ledger()
        if self.comms is None or self.comms.ledger is not self.ledger:
            self.comms = EventComms(self.ledger, self.emitter)
        else:
            self.comms.emitter = self.emitter
        self.memory = self.memory or SharedMemory(self.ledger, self.comms)
        self.memory.comms = self.comms
        self.resources = self.resources or ResourceManager(self.ledger)

    def _event(self, event_type: str, *, actor: str = "coordinator", **payload: Any) -> None:
        fields = {key: payload[key] for key in ("task_id", "attempt_id", "subject_sha", "payload_ref") if key in payload}
        fields.setdefault("task_id", self.spec.task_id)
        payload.setdefault("task_id", fields["task_id"])
        payload.setdefault("taskId", self.spec.task_id)
        payload["run_id"] = self.run_id
        with self._event_lock:
            event = self.ledger.append_event(self.run_id, event_type, actor, payload=payload, **fields)
            self.emitter.emit(event.type, seq=event.seq, event_id=event.event_id, actor=actor, **payload)

    def _publish_viz(self, *, open_tab: bool = False) -> None:
        if self.no_viz or self.ledger is None or self._is_executor_aborted():
            return
        try:
            if viz_auto.viz_enabled():
                v1_driver._publish_viz_with_background_tab(
                    viz_auto.publish_and_open_viz,
                    db_path=self.ledger.db_path, run_id=self.run_id, repo_path=self.repo,
                    no_viz=self.no_viz, open_tab=open_tab,
                    interactive_hint=bool(open_tab and not self.emitter.json_mode),
                )
        except Exception:
            pass  # A missing or busy visualization cache must not affect the run.

    def _mock_runners(self) -> list[str] | None:
        available = getattr(self.executor, "available_runners", None)
        if available is None:
            return None
        available = available() if callable(available) else available
        if isinstance(available, dict):
            available = list(available.values()) if all(isinstance(p, RunnerProfile) for p in available.values()) else list(available)
        for profile in available:
            if isinstance(profile, RunnerProfile):
                self._profiles[profile.id] = profile
        return list(dict.fromkeys(p.id if isinstance(p, RunnerProfile) else p for p in available))

    def _runner_cli(self, runner: str) -> str:
        profile = self._profiles.get(runner) or self._profiles.get(_runner_id(runner))
        if profile is not None and profile.binary:
            return str(profile.binary)
        launched = ""
        return launched or _runner_id(runner).partition(":")[0]

    def _prefix_affinity_runner(self, pool: list[str], anchor: str, *, current: str = "") -> str:
        """Prefer the checkpoint runner, then the same CLI and model family."""
        if anchor and anchor in pool:
            return anchor
        ranked = resources_module.rank_prefix_affinity(
            list(pool),
            prefer_cli=self._runner_cli(anchor),
            prefer_family=self._family(anchor),
            cli_fn=self._runner_cli,
            family_fn=self._family,
            profiles=self._profiles,
        )
        if ranked and resources_module.prefix_affinity_rank(
            self._runner_cli(ranked[0]),
            self._family(ranked[0]),
            prefer_cli=self._runner_cli(anchor),
            prefer_family=self._family(anchor),
        ) == 0:
            return ranked[0]
        if current in pool:
            return current
        return ranked[0] if ranked else current

    def _family(self, runner: str) -> str:
        profile = self._profiles.get(runner)
        if profile is not None:
            return "unknown" if str(profile.model_family or "").strip().lower() == "any" else profile.model_family
        if getattr(self.executor, "available_runners", None) is None and runner != "mock" and ":" not in runner:
            stack = model_stack.ModelStack()
            canon = model_stack.canonical_slot(runner)
            rule = stack.rules().get(canon)
            if rule is not None:
                rule_fam = (rule.family or "").strip().lower()
                try:
                    exec_meta = stack.executors().get(rule.cli) or {}
                    if not str(exec_meta.get("model_flag") or "").strip() or (
                        rule == model_stack.DEFAULT_SLOT_RULES.get(canon) and rule.effective_policy() == "native"
                    ):
                        native_mid, _ = stack.raw_native_default(rule.cli)
                        return stack.native_model_family(
                            rule.cli,
                            native_mid,
                            default_family=(
                                "unknown"
                                if rule_fam == "any"
                                else str(exec_meta.get("default_family") or "unknown")
                            ),
                        )
                    if rule != model_stack.DEFAULT_SLOT_RULES.get(canon):
                        resolved = stack.resolve_slot(canon, refresh=False)
                        fam = str(resolved.model_family or "").strip().lower()
                        if fam:
                            fam = "unknown" if fam == "any" else fam
                            if fam != "unknown" or rule_fam == "any" or rule.cli == "claude":
                                return fam
                except Exception:
                    pass
                if rule_fam == "any":
                    return "unknown"
                if rule_fam and rule_fam != "unknown":
                    return rule_fam
        return runner_family(runner)

    def _interleave_quota_buckets(
        self, runners: list[str], *, stack: model_stack.ModelStack | None = None,
    ) -> list[str]:
        return resources_module.spread_runners_by_bucket(
            runners, self._profiles, preserve_tier_order=True, stack=stack,
        )

    def _quality_telemetry(self) -> dict[str, Any]:
        if self.resources is not None:
            try:
                telemetry = self.resources._model_telemetry(include_runners=True)
                if isinstance(telemetry, dict):
                    return telemetry
            except Exception:
                pass
        return {}

    def _explicit_runner_ids(self) -> set[str]:
        explicit: set[str] = set()
        for item in (self.spec.fleet.pinned_runner, *self.spec.runners):
            if not item:
                continue
            explicit.add(item)
            explicit.add(_runner_id(item))
        return explicit

    def _runner_is_degraded(
        self,
        runner: str,
        telemetry: dict[str, Any],
        stack: model_stack.ModelStack,
    ) -> bool:
        return resources_module.runner_is_degraded(
            runner, telemetry, profiles=self._profiles, stack=stack,
        )

    def _place_degraded_runners(
        self, runners: list[str], *, turbo: bool, telemetry: dict[str, Any] | None = None,
    ) -> list[str]:
        """Keep healthy runners ahead of empirical degraded ones.

        Empty telemetry or an all-healthy pool keeps the previous order, including Turbo
        quota interleave. Explicitly requested runners stay in the non-degraded group so
        a pinned slot is not silently moved. Turbo interleaves each group separately:
        a degraded high-tier slot such as ``cursor-high`` cannot round-robin ahead of a
        healthy slot such as ``cursor-mid`` in the same quota bucket.
        """
        if not runners:
            return runners
        if telemetry is None:
            telemetry = self._quality_telemetry()
        stack = model_stack.ModelStack()
        if not telemetry:
            return self._interleave_quota_buckets(runners, stack=stack) if turbo else runners
        explicit = self._explicit_runner_ids()
        front: list[str] = []
        back: list[str] = []
        for runner in runners:
            pinned = runner in explicit or _runner_id(runner) in explicit
            if pinned or not self._runner_is_degraded(runner, telemetry, stack):
                front.append(runner)
            else:
                back.append(runner)
        if not turbo:
            return front + back
        ordered = self._interleave_quota_buckets(front, stack=stack)
        if back:
            ordered.extend(self._interleave_quota_buckets(back, stack=stack))
        return ordered

    def _runner_quality_rank(self, runner: str, telemetry: dict[str, Any]) -> tuple[int, float]:
        tier = resources_module.runner_tier(runner, self._profiles)
        _, reliability = resources_module.runner_reliability_info(runner, telemetry, profiles=self._profiles)
        return _RUNNER_TIER_RANK.get(tier, 3), -round(reliability, 4)

    @staticmethod
    def _fast_model(model: str, *, stack: model_stack.ModelStack | None = None, cli: str = "") -> bool:
        models = [model]
        if cli == "claude" and stack is not None:
            models.extend(stack._claude_alias_bound_variants(model))
        return any(
            re.search(r"(?:^|[-_.:])fast(?:$|[-_.:@\[])", item.rsplit("/", 1)[-1].strip().lower())
            for item in models
        )

    def _candidate_ids(self, *, readonly: bool = False) -> list[str]:
        mock = self._mock_runners()
        requested = [self.spec.fleet.pinned_runner, *self.spec.runners]
        turbo = self._is_turbo()
        if mock is not None:
            candidates = list(dict.fromkeys([*(runner for runner in requested if runner in mock), *mock]))
            if not turbo:
                return candidates
            disabled = model_stack.ModelStack().disabled_slots()
            return self._interleave_quota_buckets([
                runner for runner in candidates
                if model_stack.canonical_slot(runner.partition(":")[0]) not in disabled
                and not self._fast_model(runner.partition(":")[2] or runner)
                and not (runner in self._profiles and self._fast_model(self._profiles[runner].model_id))
            ])

        explicit_mock = any(_runner_id(r) == "mock" for r in requested if r)
        stack = model_stack.ModelStack()
        tiers = stack.tiers()
        rules = stack.rules()
        mode = self.mode or resolve_formation(self.spec)[0]
        if readonly:
            default_slots = [
                *tiers.get("audit", ()),
                *(slot for slot, rule in rules.items() if rule.readonly_capable),
            ]
        elif self.spec.complexity == "simple":
            default_slots = [*tiers.get("low", ()), *tiers.get("mid", ()), *tiers.get("high", ()), *rules]
        elif mode == "decompose" and self.spec.complexity != "complex":
            default_slots = [*tiers.get("mid", ()), *tiers.get("high", ()), *tiers.get("low", ()), *rules]
        else:
            default_slots = [*tiers.get("high", ()), *tiers.get("mid", ()), *tiers.get("low", ()), *rules]
        disabled = stack.disabled_slots()
        req_ids = [_runner_id(runner) for runner in requested if runner]
        def_ids = [_runner_id(slot) for slot in default_slots if slot]
        builtin_ids = [rid for rid in _BUILTINS if rid != "mock" and model_stack.canonical_slot(rid) not in disabled]
        ordered = [*def_ids, *req_ids, *builtin_ids] if (readonly and mode != "audit") else [*req_ids, *def_ids, *builtin_ids]
        ids = list(dict.fromkeys(ordered))
        candidates = []
        target_nodes = self._target_fleet_nodes(shared_local_only=readonly)
        for runner in ids:
            base, explicit, model = runner.partition(":")
            if turbo and (model_stack.canonical_slot(base) in disabled or self._fast_model(model or base)):
                continue
            if base == "mock":
                if explicit_mock and not readonly:
                    candidates.append("mock")
                continue
            executor = stack.runner_executor(runner)
            if executor is None:
                continue
            cli, meta, rule = executor
            if not meta["enabled"]:
                continue
            if turbo:
                native = not meta.get("model_flag") or (
                    not explicit and (rule is None or rule.effective_policy() == "native")
                )
                if native and self._fast_model(stack.raw_native_default(cli)[0], stack=stack, cli=cli):
                    continue
                models = (model,)
                if not explicit and rule is not None:
                    models = (rule.fallback_model, rule.canary_model, rule.previous_stable)
                if any(self._fast_model(model_id, stack=stack, cli=cli) for model_id in models):
                    continue
            if explicit and stack.disabled_model_reason(cli, model):
                continue
            binary = str(meta["bin"] or cli)
            if readonly:
                ro = meta["supports_readonly"]
                if ro is None:
                    ro = (not v1_driver.cursor_agent_is_unified(binary)) if cli == "cursor-agent" else bool(rule and rule.readonly_capable)
                if not ro:
                    continue
            if any(node.online and binary in node.available_clis for node in target_nodes):
                candidates.append(runner)
            elif (not self.fleet_nodes or readonly) and shutil.which(binary):
                candidates.append(runner)
        return self._interleave_quota_buckets(candidates) if turbo else candidates

    def _remote_blocked(self, node: FleetNode) -> bool:
        if node.is_local:
            return False
        reason = fleet_module.node_unavailable_reason(node)
        if not reason and any(fleet_module.is_remote_host_tripped(host) for host in (node.host_alias, node.id)):
            reason = fleet_module.REMOTE_INFRA_CIRCUIT_OPEN
        if not reason:
            return False
        warning = (node.host_alias, reason)
        if warning not in self._fleet_warnings:
            self._fleet_warnings.add(warning)
            print(f"[hflow] skipping remote {node.host_alias}: {reason}; preferring local", file=sys.stderr)
            if self.run_id and self.ledger is not None:
                self._event("fleet.node_unavailable", host=node.host_alias, reason=reason)
        return True

    def _target_fleet_nodes(self, *, shared_local_only: bool = False) -> list[FleetNode]:
        if not self.fleet_nodes:
            return []
        target = (self.spec.fleet.target_host or "auto").strip() or "auto"
        local_only = shared_local_only or target == "local" or (
            target == "auto" and not self.spec.fleet.allow_remote_spillover
        )
        if local_only:
            return [node for node in self.fleet_nodes if node.is_local]
        candidates = [node for node in self.fleet_nodes if target == "auto" or target in (node.id, node.host_alias)]
        healthy = [node for node in candidates if not self._remote_blocked(node)]
        if candidates and not healthy:
            return [node for node in self.fleet_nodes if node.is_local]
        return healthy

    def _machine_limit(self, host: str, *, local: bool = False) -> int:
        fleet = self.spec.fleet
        return resolve_effective_concurrency_limit(
            host,
            profile=self._profile(),
            machine_limits=fleet.machine_concurrency,
            default_limit=fleet.default_max_concurrent,
            local_limit_override=fleet.local_max_concurrent_override,
            is_local=local,
        )

    def _fleet_limits(self, nodes: list[FleetNode]) -> dict[str, int]:
        limits = self.spec.fleet.machine_concurrency
        if not self._is_turbo() and self.spec.fleet.local_max_concurrent_override is None:
            return limits
        return {**limits, **{node.host_alias: self._machine_limit(node.host_alias, local=True)
                            for node in nodes if node.is_local}}

    def _external_running_by_host(self) -> dict[str, int]:
        counter = getattr(self.ledger, "count_running_attempts_by_host", None)
        if not callable(counter):
            return {}
        try:
            counts = counter(exclude_run_id=self.run_id or None)
        except Exception:
            return {}
        return _merge_host_counts(counts, None) if isinstance(counts, Mapping) else {}

    def _external_running_attempts(self) -> list[dict[str, Any]] | None:
        lister = getattr(self.ledger, "list_running_attempts", None)
        if not callable(lister):
            return None
        try:
            attempts = lister(exclude_run_id=self.run_id or None)
        except Exception:
            return None
        if not isinstance(attempts, list):
            return None
        return [dict(item) for item in attempts if isinstance(item, Mapping)]

    @staticmethod
    def _node_host_keys(node: FleetNode) -> set[str]:
        keys = {
            str(key or "").strip().lower()
            for key in (node.host_alias, node.id)
            if str(key or "").strip()
        }
        if node.is_local:
            keys.add("local")
        return keys

    def _reconciled_external_jobs(
        self,
        node: FleetNode,
        external_attempts: list[dict[str, Any]] | None,
        external_counts: Mapping[str, int],
    ) -> int:
        host_keys = self._node_host_keys(node)
        probed_sessions = {
            str(s).strip()
            for s in (getattr(node, "active_sessions", None) or ())
            if str(s).strip()
        }
        probed_total = max(max(0, int(node.active_jobs or 0)), len(probed_sessions))

        if external_attempts is not None:
            identified_tmux: set[str] = set()
            unidentified = 0
            non_tmux = 0
            for item in external_attempts:
                host = (str(item.get("host") or "").strip() or "local").lower()
                if host not in host_keys:
                    continue
                raw_tid = str(item.get("terminal_id") or "").strip()
                if not raw_tid:
                    unidentified += 1
                    continue
                tid = raw_tid
                if ":" in tid:
                    prefix, rest = tid.split(":", 1)
                    if prefix.strip().lower() in host_keys and rest.strip().startswith("hf-"):
                        tid = rest.strip()
                if tid.startswith("hf-"):
                    identified_tmux.add(tid)
                else:
                    non_tmux += 1
            matched = len(probed_sessions & identified_tmux)
            unmatched_named = len(probed_sessions - identified_tmux)
            extra_identified = len(identified_tmux - probed_sessions)
            unnamed_probed = max(0, probed_total - len(probed_sessions))
            if not node.is_local:
                remaining_unidentified = max(0, unidentified - unmatched_named)
                return matched + unmatched_named + max(unnamed_probed, extra_identified + remaining_unidentified) + non_tmux
            return matched + unmatched_named + unnamed_probed + extra_identified + non_tmux + unidentified

        ext_count = 0
        for host, count in external_counts.items():
            if (str(host or "").strip() or "local").lower() in host_keys:
                try:
                    ext_count += max(0, int(count))
                except (TypeError, ValueError):
                    pass
        if not node.is_local:
            return max(probed_total, ext_count)
        return probed_total + ext_count

    def _compute_wave_budget(self, *, shared: bool = False) -> int:
        external_attempts = self._external_running_attempts()
        external_counts = {} if external_attempts is not None else self._external_running_by_host()

        def _local_external() -> int:
            local_node = next((n for n in (self.fleet_nodes or ()) if n.is_local), None)
            if local_node is not None:
                return self._reconciled_external_jobs(local_node, external_attempts, external_counts)
            if external_attempts is not None:
                return sum(
                    1 for item in external_attempts
                    if (str(item.get("host") or "").strip() or "local").lower() == "local"
                )
            return sum(
                val for key, val in external_counts.items()
                if (str(key or "").strip() or "local").lower() == "local"
            )

        if self.fleet_nodes:
            if shared:
                return max(1, self._machine_limit("local", local=True) - _local_external())
            target = (self.spec.fleet.target_host or "auto").strip() or "auto"
            if target.lower() != "auto":
                target_nodes = self._target_fleet_nodes()
                node = next((n for n in target_nodes if n.online), None) or next(iter(target_nodes), None)
                if node is not None:
                    reconciled = self._reconciled_external_jobs(node, external_attempts, external_counts)
                    return max(1, self._machine_limit(node.host_alias, local=node.is_local) - reconciled)
                ext_target = (
                    sum(
                        1 for item in external_attempts
                        if (str(item.get("host") or "").strip() or "local").lower() == target.lower()
                    )
                    if external_attempts is not None
                    else sum(
                        val for key, val in external_counts.items()
                        if (str(key or "").strip() or "local").lower() == target.lower()
                    )
                )
                return max(1, self._machine_limit(target, local=target.lower() == "local") - ext_target)
            nodes = self._target_fleet_nodes()
            online_nodes = [n for n in nodes if n.online]
            if online_nodes:
                total = sum(
                    max(
                        0,
                        self._machine_limit(n.host_alias, local=n.is_local)
                        - self._reconciled_external_jobs(n, external_attempts, external_counts),
                    )
                    for n in online_nodes
                )
                return max(1, total)
        return max(1, self._machine_limit("local", local=True) - _local_external())

    def _runners(self, *, preview: bool = False, readonly: bool = False) -> list[str]:
        candidates = self._candidate_ids(readonly=readonly)
        if preview or getattr(self.executor, "available_runners", None) is not None:
            return candidates
        target_nodes = None if (readonly or not self.fleet_nodes) else self._target_fleet_nodes()
        profiles = self.resources.healthy_runners(
            candidates, require_readonly=readonly,
            fleet_nodes=target_nodes,
        )
        # A local canary draw can be cooling down remotely while the stable provider is healthy.
        # Re-resolve rejected canary slots on the actual host before excluding them.
        remotes = [n for n in target_nodes or () if not n.is_local and n.online]
        if remotes and isinstance(self.resources, ResourceManager):
            by_id = {profile.id: profile for profile in profiles}
            stack = self.resources._stack()
            for runner in candidates:
                rid = _runner_id(runner)
                if rid in by_id:
                    continue
                executor = stack.runner_executor(rid)
                if not self.resources._is_canary_slot(rid, stack, executor):
                    continue
                for node in remotes:
                    profile = self.resources._configured_profile(
                        rid, stack, executor, host_ids=(node.id, node.host_alias),
                    )
                    if profile and self.resources.usable_fleet_nodes(profile, [node]):
                        by_id[rid] = profile
                        break
            profiles = [by_id[rid] for rid in dict.fromkeys(map(_runner_id, candidates)) if rid in by_id]
        if self._is_turbo():
            stack = model_stack.ModelStack()
            eligible_profiles = []
            for profile in profiles:
                executor = None
                if model_stack._claude_rolling_alias(profile.model_id):
                    executor = stack.runner_executor(profile.id)
                cli = executor[0] if executor is not None else ""
                if not self._fast_model(profile.model_id, stack=stack, cli=cli):
                    eligible_profiles.append(profile)
            profiles = eligible_profiles
        self._profiles.update((profile.id, profile) for profile in profiles)
        runners = [profile.id for profile in profiles]
        return self._place_degraded_runners(runners, turbo=self._is_turbo())

    def _race_runners(self, pool: list[str], *, preview: bool = False) -> list[str]:
        requested = self.spec.runners
        qcfg = self._turbo_cfg()
        min_reliability = qcfg.get("min_quality_reliability", DEFAULT_MIN_QUALITY_RELIABILITY)
        allow_same = self.spec.allow_same_family_race
        turbo = self._is_turbo()
        if requested:
            requested_ids = {*requested, *map(_runner_id, requested)}
            pool = [runner for runner in pool if runner in requested_ids]
        else:
            telemetry = self._quality_telemetry()
            pool = resources_module.filter_quality_runners(
                pool, profiles=self._profiles, telemetry=telemetry,
                min_reliability=min_reliability, min_samples=DEFAULT_MIN_RELIABILITY_SAMPLES,
                allow_low_tier=False, explicit_runners=(), min_count=2,
                min_families=0 if allow_same else 2, family_fn=self._family,
            )
            if turbo:
                pool = self._place_degraded_runners(pool, turbo=True, telemetry=telemetry)
        default_count = qcfg.get("race_candidates", TURBO_DEFAULT_RACE_CANDIDATES) if turbo else 3
        desired = len(self.spec.hypotheses) or len(requested) or default_count
        count = max(2, min(MAX_CONCURRENT_JOBS if turbo else DEFAULT_MAX_CONCURRENT_JOBS, desired))
        if (self.resources is not None and not turbo and not preview and not self.fleet_nodes
                and getattr(self.executor, "available_runners", None) is None):
            if len(pool) < 2:
                return []
            profiles = self.resources.select_race_runners(
                pool, count=count, allow_same_family=allow_same, min_reliability=min_reliability,
                exclude_low_tier=not bool(requested), explicit_runners=requested,
            )
            self._profiles.update((profile.id, profile) for profile in profiles)
            return [profile.id for profile in profiles]
        selected, fallback = [], []
        families = {"", "unknown", "any", "mock"}
        for runner in pool:
            family = self._family(runner).strip().lower()
            if family in families:
                fallback.append(runner)
            else:
                selected.append(runner)
                families.add(family)
        selected = (selected + fallback if allow_same else selected)[:count]
        return selected if len(selected) >= 2 else []

    def _different_runner(
        self, primary: str, pool: list[str], *, family: str = "", avoid: str = "",
    ) -> str:
        family = family or self._family(primary)
        if family in ("", "unknown", "any", "mock"):
            return ""
        with self._failover_lock:
            exhausted = set(self._exhausted_runners)
            exhausted_buckets = set(self._exhausted_buckets)
        eligible = [
            runner for runner in pool if runner != primary
            and _runner_id(runner) not in exhausted
            and self._family(runner) not in (family, "", "unknown", "any", "mock")
        ]
        preferred = [
            runner for runner in eligible
            if resources_module.runner_quota_bucket(runner, self._profiles) not in exhausted_buckets
        ] or eligible
        return next((runner for runner in preferred if self._family(runner) != avoid), next(iter(preferred), ""))

    def _isolation(self, mode: str) -> str:
        if mode in ("race", "relay", "pair", "audit"):
            return "worktree"
        # Auto decompose already resolves to worktree, including the Turbo streaming DAG.
        return "shared" if self.spec.isolation == "shared" else "worktree"

    def _board_tasks(self) -> list[BoardTask]:
        if self.spec.subtasks:
            tasks = []
            for raw in self.spec.subtasks:
                raw = dict(raw)
                checks = raw.get("required_checks", raw.get("requiredChecks", []))
                raw["required_checks"] = _strings(checks)
                tasks.append(replace(BoardTask.from_dict(raw), status="queued", active_attempt_id="", accepted_sha=""))
            return tasks
        return [
            BoardTask(f"shard-{index}", f"实现 {path}", self.spec.description, allowed_paths=[path])
            for index, path in enumerate(self.spec.paths, 1)
        ] or [BoardTask(self.spec.task_id, self.spec.title, self.spec.description)]

    def _mainline(self) -> AuditVerdict | None:
        ref = self.spec.mainline_verdict_ref
        if not ref:
            return None
        verdict = self.ledger.get_verdict(ref) if self.ledger is not None else None
        if verdict is not None:
            return verdict
        path = Path(ref).expanduser()
        if not path.is_absolute():
            path = Path(self.repo) / path
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, Mapping):
                raise TypeError("verdict JSON must be an object")
            return AuditVerdict.from_dict(data)
        except (OSError, ValueError, TypeError) as exc:
            raise ValueError(f"Cannot load mainline verdict {ref!r}: {exc}") from exc

    def _resolve_prior_verdict(self) -> AuditVerdict | None:
        ref = (self.spec.prior_verdict_ref or "").strip()
        if not ref:
            return None
        verdict = self.ledger.get_verdict(ref) if self.ledger is not None else None
        if verdict is not None:
            return verdict
        path = Path(ref).expanduser()
        if not path.is_absolute():
            path = Path(self.repo) / path
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, Mapping):
                raise TypeError("verdict JSON must be an object")
            return AuditVerdict.from_dict(data)
        except (OSError, ValueError, TypeError) as exc:
            raise ValueError(f"Cannot load prior verdict {ref!r}: {exc}") from exc

    def _blockers(self, mode: str, pool: list[str], reviewers: list[str], *, preview: bool) -> list[str]:
        blockers = []
        if mode == "race":
            candidates = self._race_runners(pool, preview=preview)
            if not candidates:
                requirement = "two available runners" if self.spec.allow_same_family_race else "two available runners from different model families"
                blockers.append(f"Race requires at least {requirement}.")
            elif any(not self._different_runner(runner, reviewers) for runner in candidates):
                blockers.append("Race requires an available read-only auditor from a different model family for each candidate.")
        elif mode in ("audit", "pair"):
            try:
                mainline = self._mainline() if mode == "audit" else None
            except ValueError as exc:
                mainline = None
                if not preview or self.ledger is not None:
                    blockers.append(str(exc))
            if mode == "audit":
                try:
                    self._resolve_prior_verdict()
                except ValueError as exc:
                    if not preview or self.ledger is not None:
                        blockers.append(str(exc))
            primary = self._primary(pool)
            if mode == "audit":
                primary = self._audit_primary(primary)
            if mainline is not None:
                primary = mainline.auditor_runner
            if not primary or not self._different_runner(primary, reviewers, family=mainline.model_family if mainline else ""):
                blockers.append(f"{mode.title()} requires an available read-only runner from a different model family.")
        elif not pool:
            blockers.append("No worker runner is available.")
        if mode == "decompose" or (mode == "race" and self.spec.subtasks):
            try:
                validate_board_dag(self._board_tasks(), check_parallel_path_overlap=self._isolation("decompose") == "shared")
            except ValueError as exc:
                blockers.append(str(exc))
        return blockers

    def _primary(self, pool: list[str]) -> str:
        requested = self.spec.fleet.pinned_runner or next(iter(self.spec.runners), "")
        return next((runner for runner in (requested, _runner_id(requested)) if runner in pool), next(iter(pool), ""))

    def _audit_primary(self, default: str) -> str:
        requested = self.spec.fleet.pinned_runner or next(iter(self.spec.runners), "")
        return _runner_id(requested) if requested else default

    def plan_preview(self) -> dict[str, Any]:
        """Describe the plan using local inventory without probing, spawning or writing."""
        mode, reason = resolve_formation(self.spec)
        pool = self._runners(preview=True)
        reviewers = self._runners(preview=True, readonly=True)
        base_sha = self.spec.target_sha or ""
        blockers = self._blockers(mode, pool, reviewers, preview=True)
        if self.spec.from_next and self.ledger is not None:
            checkpoint = self.ledger.get_next_checkpoint(self.spec.from_next)
            if checkpoint is not None:
                base_sha = checkpoint.snapshot_sha
            else:
                blockers.append(f"Unknown Next checkpoint: {self.spec.from_next}")
        checks = _strings(self.spec.verify_command)
        if mode == "decompose" or (mode == "race" and self.spec.subtasks):
            for raw in self.spec.subtasks:
                checks.extend(_strings(raw.get("required_checks", raw.get("requiredChecks"))))
        preview = {
            "ok": True, "status": "planned", "dry_run": True, "mode": mode,
            "formation": mode, "resolved_mode": mode,
            "profile": self._profile(), "turbo": self._is_turbo(),
            "reason": reason, "base_sha": base_sha, "runners": pool, "candidate_runners": pool,
            "audit_runners": reviewers, "roles": list(_ROLES.get(mode, [])),
            "isolation": self._isolation(mode), "verify_command": self.spec.verify_command,
            "verify_commands": list(dict.fromkeys(checks)),
            "closeout_mode": self.spec.closeout_policy.mode,
            "blockers": blockers,
            "matched_rules": [pack.pack_id for pack in self._repo_rules],
        }
        if not self.spec.ui_verify.is_default():
            preview["ui_verify"] = self.spec.ui_verify.to_dict()
        return self._preview(preview)

    def _preview(self, preview: dict[str, Any]) -> dict[str, Any]:
        if not self.spec.delivery.is_default():
            preview["delivery"] = self.spec.delivery.resolve()
        return preview

    def _delivery_policy(self) -> DeliveryPolicy:
        policy = self.spec.delivery
        if policy.autonomy != "auto" or "autonomy" in policy.explicit_fields():
            return policy
        for pack in self._repo_rules:
            raw = getattr(pack, "delivery", None)
            if not raw:
                continue
            packed = raw if isinstance(raw, DeliveryPolicy) else DeliveryPolicy.from_dict(raw)
            if packed.is_default():
                continue
            explicit = policy.explicit_fields() - {"autonomy"}
            if not explicit:
                return packed
            merged = packed.to_dict()
            current = policy.to_dict()
            for name in explicit:
                if name in current:
                    merged[name] = current[name]
            return DeliveryPolicy.from_dict(merged)
        return policy

    def _resolved_delivery(self) -> dict[str, Any]:
        return self._delivery_policy().resolve()

    def _snapshot(self, work_dir: str, *, fallback: str = "", include_dirty: bool = True) -> str:
        if not _is_repository(work_dir):
            return fallback
        return memory_module.freeze_git_snapshot(self.repo, work_dir, include_dirty=include_dirty)

    def _fixed_base(self) -> str:
        if self.spec.from_next and self.mode == "relay":
            next_checkpoint = self.ledger.get_next_checkpoint(self.spec.from_next)
            if next_checkpoint is None:
                raise ValueError(f"Unknown Next checkpoint: {self.spec.from_next}")
            return next_checkpoint.snapshot_sha
        if self.spec.target_sha:
            if not _is_repository(self.repo):
                return self.spec.target_sha
            resolved = _git(self.repo, "rev-parse", "--verify", "--end-of-options", f"{self.spec.target_sha}^{{commit}}")
            if resolved.returncode:
                raise ValueError(f"Cannot resolve target SHA {self.spec.target_sha!r}")
            return resolved.stdout.strip()
        return self._snapshot(self.repo, include_dirty=self.mode != "audit")

    def execute(self) -> dict[str, Any]:
        if self.spec.dry_run:
            return self.plan_preview()
        self._bind_services()
        pool_config = compute_pool_config()
        # Compute discovery includes hosts that are ineligible for coding workers.
        self._compute_pool = ComputePool(config={"compute_pool": pool_config}) if pool_config["enabled"] else None
        self.mode, reason = resolve_formation(self.spec)
        self.base_sha = self._fixed_base()
        record = self.ledger.create_run(
            self.spec, base_sha=self.base_sha, target_ref=self.spec.target_branch or "HEAD", resolved_mode=self.mode,
        )
        self.run_id, self.base_sha = record["run_id"], record["base_sha"]
        try:
            event = self.ledger.append_event(
                self.run_id, "run.created", "coordinator", task_id=self.spec.task_id,
                event_id=f"run-created-{self.run_id}", payload={"execution_id": new_id("exec")},
            )
        except LedgerConflictError:
            existing = self.ledger.get_run(self.run_id)
            return existing["summary"] or {"ok": False, "run_id": self.run_id, "status": existing["status"]}
        self.comms._emit(event)
        self._event("formation_resolved", mode=self.mode, formation=self.mode, resolved_mode=self.mode,
                    reason=reason, base_sha=self.base_sha)
        pid_path = self._coordinator_pid_path()
        run_dir = pid_path.parent if pid_path is not None else None
        coordinator_lock = None
        watchdog_fd = None
        watchdog = None
        terminal_status_written = False
        prev_signals: dict[int, Any] = {}

        def release_coordinator() -> None:
            nonlocal watchdog_fd, coordinator_lock
            if watchdog_fd is not None:
                try:
                    if terminal_status_written:
                        os.write(watchdog_fd, b"OK\n")
                except OSError:
                    pass
                finally:
                    os.close(watchdog_fd)
                    watchdog_fd = None
            if coordinator_lock is not None:
                self._remove_coordinator_pid()
                worktree_gc.release_coordinator_lock(coordinator_lock, run_dir)
                coordinator_lock = None

        try:
            if run_dir is not None:
                coordinator_lock = worktree_gc.acquire_coordinator_lock(run_dir)
                if coordinator_lock is None:
                    raise RuntimeError(f"Cannot acquire coordinator lock for {self.run_id}")
                self._write_coordinator_pid()
            if current_thread() is main_thread():
                for sig in (signal.SIGTERM, signal.SIGINT, getattr(signal, "SIGHUP", None)):
                    if sig is not None:
                        prev_signals[sig] = signal.signal(sig, self._on_abort_signal)
            if run_dir is not None:
                watchdog_fd, watchdog = self._start_watchdog(run_dir)
            if self._is_herdr_executor():
                # Don't hold up dispatch on a slow Herdr core or ledger.
                reconcile = Thread(target=self._reconcile_dead_runs_on_startup, daemon=True)
                reconcile.start()
                reconcile.join(timeout=0.2)
            self.ledger.update_run_status(self.run_id, "running")
            self._publish_viz(open_tab=True)
            try:
                result = self._dispatch_formation()
            except Exception as exc:
                self._cleanup_all_workers()
                self._finish({"ok": False, "passed": False, "status": "failed", "reason": str(exc)})
                terminal_status_written = True
                raise
            if self._is_executor_aborted():
                raise KeyboardInterrupt("Executor aborted")
            self._cleanup_all_workers()
            result = self._finish(result)
            terminal_status_written = True
            return result
        except (KeyboardInterrupt, SystemExit):
            self._aborting = True
            self._signal_executor_abort()
            self._cleanup_aborted_run()
            terminal_status_written = self._cancel_interrupted_run()
            release_coordinator()
            self._cleanup_aborted_scratch()
            raise
        finally:
            release_coordinator()
            try:
                if watchdog is not None:
                    watchdog.wait(timeout=0.1)
            except (OSError, subprocess.TimeoutExpired):
                pass
            finally:
                for sig, prev in prev_signals.items():
                    signal.signal(sig, prev)

    def _dispatch_formation(self) -> dict[str, Any]:
        if self._is_turbo():
            preflight = ThreadPoolExecutor(max_workers=2)
            futures = []
            try:
                futures.append(preflight.submit(self._runners))
                futures.append(preflight.submit(self._runners, readonly=True))
                pool, reviewers = (future.result() for future in futures)
            except KeyboardInterrupt:
                self._abort_pool(preflight, futures)
                raise
            except BaseException:
                preflight.shutdown(cancel_futures=True)
                raise
            else:
                preflight.shutdown()
        else:
            pool = self._runners()
            reviewers = self._runners(readonly=True)
        self._active_pool = list(pool)
        self._active_reviewers = list(reviewers)
        blockers = self._blockers(self.mode, pool, reviewers, preview=False)
        if blockers:
            raise ValueError(" ".join(blockers))
        if self.mode == "audit":
            result = self._run_audit_only(reviewers, self._audit_primary(self._primary(pool)))
        elif self.mode == "race":
            result = self._run_race(pool, reviewers)
        elif self.mode == "relay":
            result = self._run_relay(self._primary(pool), reviewers)
        elif self.mode == "pair":
            result = self._run_pair(self._primary(pool), reviewers)
        elif self.mode == "decompose":
            result = self._run_decompose(pool, reviewers)
        elif self.mode == "solo":
            result = self._run_solo(self._primary(pool), reviewers)
        else:
            raise ValueError(f"Unknown formation: {self.mode}")
        return result

    def _is_herdr_executor(self) -> bool:
        from .executor import HerdrFleetWorkerExecutor

        return isinstance(self.executor, HerdrFleetWorkerExecutor)

    def _on_abort_signal(self, signum: int, _frame: Any) -> None:
        if self._abort_signum is not None or self._aborting:
            return
        self._abort_signum = signum
        self._signal_executor_abort()
        raise KeyboardInterrupt(f"Interrupted by signal {signum}")

    def _watchdog_command(self, r_fd: int, run_dir: Path) -> tuple[list[str], dict[str, str]] | None:
        args = [
            worktree_gc.WATCHDOG_INTERNAL_FLAG,
            "--pipe-fd", str(r_fd), "--run-id", self.run_id,
            "--ledger-db", str(self.ledger.db_path), "--run-dir", str(run_dir),
            "--caller-tid", os.environ.get("HC_TERMINAL_ID", ""),
        ]
        env = dict(os.environ)
        bundled = getattr(sys.modules.get("hflow"), "HFLOW_BUILD_MANIFEST", None) is not None
        cli_mod = sys.modules.get("hflow.cli")
        resolved_entry = str(getattr(cli_mod, "_RESOLVED_CLI_ENTRY", "") or "").strip()
        raw_argv0 = str(sys.argv[0] or "").strip() if sys.argv else ""
        candidates: list[Path] = []
        for raw in (resolved_entry, raw_argv0):
            if raw and raw != "-c":
                try:
                    p = Path(raw).expanduser()
                    if p.is_file():
                        candidates.append(p.resolve())
                except OSError:
                    continue
        if bundled:
            if not candidates:
                return None
            return [sys.executable, str(candidates[0]), *args], env
        # Source checkout: running hflow/cli.py directly breaks relative imports; use -m hflow.cli.
        for candidate in candidates:
            if not (candidate.name == "cli.py" and candidate.parent.name == "hflow"):
                return [sys.executable, str(candidate), *args], env
        pkg_root = Path(__file__).resolve().parents[1]
        if not (pkg_root / "hflow" / "cli.py").is_file():
            return None
        existing = env.get("PYTHONPATH", "")
        parts = [p for p in existing.split(os.pathsep) if p]
        if str(pkg_root) not in parts:
            parts.insert(0, str(pkg_root))
        env["PYTHONPATH"] = os.pathsep.join(parts)
        return [sys.executable, "-m", "hflow.cli", *args], env

    def _start_watchdog(self, run_dir: Path) -> tuple[int | None, subprocess.Popen | None]:
        if (
            not self._is_herdr_executor()
            or os.environ.get("HFLOW_DISABLE_WATCHDOG") == "1"
        ):
            return None, None
        try:
            r_fd, w_fd = os.pipe()
        except OSError:
            return None, None
        watchdog = None
        try:
            launch = self._watchdog_command(r_fd, run_dir)
            if launch is None:
                return None, None
            cmd, env = launch
            watchdog = subprocess.Popen(
                cmd,
                env=env,
                start_new_session=True, pass_fds=(r_fd,), stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except OSError:
            return None, None
        finally:
            os.close(r_fd)
            if watchdog is None:
                os.close(w_fd)
        return w_fd, watchdog

    def _reconcile_dead_runs_on_startup(self) -> None:
        try:
            if (
                self._is_herdr_executor()
                and callable(getattr(self.ledger, "list_runs", None))
                and Path(self.repo).is_dir()
            ):
                worktree_gc.reconcile_dead_runs(
                    self.ledger, [self.ledger.runs_root], repo_path=self.repo, apply=True,
                )
        except Exception:
            pass

    def _signal_executor_abort(self) -> None:
        abort_fn = getattr(self.executor, "signal_abort", None)
        if not callable(abort_fn):
            abort_fn = getattr(self.executor, "request_abort", None)
        if callable(abort_fn):
            try:
                abort_fn()
            except Exception:
                pass

    def _is_executor_aborted(self) -> bool:
        if self._aborting or self._abort_signum is not None:
            return True
        aborted_fn = getattr(self.executor, "is_aborted", None)
        if callable(aborted_fn):
            try:
                return aborted_fn() is True
            except Exception:
                return False
        return False

    def _abort_pool(self, workers: ThreadPoolExecutor, futures: list[Future[Any]], *, timeout: float = 0.5) -> None:
        self._signal_executor_abort()
        workers.shutdown(wait=False, cancel_futures=True)
        if futures:
            try:
                wait_futures(futures, timeout=max(0.0, float(timeout)))
            except Exception:
                pass

    def _coordinator_pid_path(self) -> Path | None:
        if self.ledger is None or not self.run_id:
            return None
        run_dir_fn = getattr(self.ledger, "run_dir", None)
        if not callable(run_dir_fn):
            return None
        try:
            return Path(run_dir_fn(self.run_id)) / "coordinator.pid"
        except Exception:
            return None

    def _write_coordinator_pid(self) -> None:
        path = self._coordinator_pid_path()
        if path is None:
            return
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            pid = os.getpid()
            record: dict[str, Any] = {
                "pid": pid,
                "run_id": self.run_id,
                "started_at": utc_now_iso(),
            }
            lstart = worktree_gc.process_start_time(pid)
            if lstart:
                record["lstart"] = lstart
            payload = json.dumps(record, ensure_ascii=False)
            path.write_text(payload + "\n", encoding="utf-8")
        except OSError:
            pass

    def _remove_coordinator_pid(self) -> None:
        path = self._coordinator_pid_path()
        if path is None:
            return
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass

    def _mark_aborted_attempts_and_claims(self) -> None:
        if self.ledger is None or not self.run_id:
            return
        try:
            for att in self.ledger.list_attempts(self.run_id):
                if att.get("status") == "running":
                    self.ledger.update_attempt(
                        att["attempt_id"], status="cancelled", error="interrupted",
                    )
        except Exception:
            pass
        try:
            for claim in self.ledger.list_active_claims(self.run_id):
                self.ledger.release_claim(claim.claim_id)
        except Exception:
            pass

    def _cancel_interrupted_run(self) -> bool:
        summary = {
            "ok": False, "passed": False, "status": "cancelled", "reason": "interrupted",
            "run_id": self.run_id, "mode": self.mode, "formation": self.mode, "base_sha": self.base_sha,
        }
        cancel_run = getattr(self.ledger, "cancel_run", None)
        if callable(cancel_run):
            try:
                cancelled = cancel_run(self.run_id, reason="interrupted", summary_extra=summary)
                return bool(cancelled.get("ok") or cancelled.get("reason") == "already_completed")
            except Exception:
                pass
        self._mark_aborted_attempts_and_claims()
        try:
            self.ledger.update_run_status(self.run_id, "cancelled", summary=summary)
        except Exception:
            return False
        return True

    def _preserve_race_losers_enabled(self) -> bool:
        try:
            from . import research

            resolution = research.resolve_research_root(
                self.repo,
                spec_policy=getattr(self.spec, "research", None),
                strict_config=False,
            )
            return bool(resolution.effective_policy.get("preserve_race_losers", True))
        except Exception:
            return True

    def _salvage_allows_worktree_removal(self, result: Any) -> bool:
        return isinstance(result, dict) and bool(result.get("ok")) and bool(result.get("complete", True))

    def _warn_incomplete_research_salvage(self, path: str, result: Any) -> None:
        detail = ""
        if isinstance(result, dict):
            errors = result.get("errors") or []
            if errors:
                detail = f": {errors[0]}"
        print(
            f"[hflow] warning: research salvage incomplete for worktree {path}; keeping worktree intact{detail}",
            file=sys.stderr,
        )

    def _salvage_losing_worktree_research(self, attempt: _Attempt | None = None, *, work_dir: str = "") -> dict[str, Any]:
        skipped = {"ok": True, "complete": True, "salvaged": False}
        if not self._preserve_race_losers_enabled():
            return skipped
        path = work_dir or (attempt.task.work_dir if attempt is not None else "")
        if not path:
            return skipped
        try:
            resolved = str(Path(path).expanduser().resolve())
            repo = str(Path(self.repo).expanduser().resolve())
        except OSError as exc:
            return {"ok": False, "complete": False, "salvaged": False, "errors": [str(exc)]}
        if resolved == repo or not Path(resolved).is_dir():
            return skipped
        run_id = str(self.run_id or getattr(self.spec, "run_id", "") or "").strip()
        if not run_id or self.ledger is None:
            return skipped
        try:
            from . import research

            resolution = research.resolve_research_root(
                resolved,
                spec_policy=getattr(self.spec, "research", None),
                strict_config=True,
            )
            result = research.salvage_worktree_research(
                resolved,
                ledger=self.ledger,
                memory=self.memory,
                run_id=run_id,
                task_id=(attempt.task.task_id if attempt is not None else self.spec.task_id) or "task",
                attempt_id=(attempt.task.attempt_id if attempt is not None else "") or "salvage",
                research_dir=resolution.relative_dir,
                base_sha=(attempt.task.base_sha if attempt is not None else "") or self.base_sha,
            )
        except Exception as exc:
            return {"ok": False, "complete": False, "salvaged": False, "errors": [str(exc)]}
        if not isinstance(result, dict):
            return {"ok": False, "complete": False, "salvaged": False, "errors": ["salvage returned no result"]}
        outcome = dict(result)
        outcome.setdefault("ok", True)
        outcome.setdefault("complete", True)
        return outcome

    def _cleanup_attempt_worker(self, attempt: _Attempt, *, prune_empty_worktree: bool = False) -> bool:
        if self._abort_signum is not None and self._is_herdr_executor():
            # The coordinator owns the fast sweep, including handles already being closed.
            return attempt.handle is None
        with attempt.cleanup_lock:
            return self._cleanup_attempt_handle(attempt, prune_empty_worktree=prune_empty_worktree)

    def _cleanup_attempt_handle(self, attempt: _Attempt, *, prune_empty_worktree: bool) -> bool:
        if attempt.handle is None:
            return True
        handle = attempt.handle
        if isinstance(handle, Mapping) and handle.get("log_path"):
            attempt.usage_log_path = str(handle["log_path"])
        self._capture_handle_telemetry(attempt, handle)
        cleanup_one = getattr(self.executor, "cleanup_worker", None)
        if callable(cleanup_one):
            try:
                res = cleanup_one(handle, prune_empty_worktree=prune_empty_worktree)
            except TypeError:
                try:
                    res = cleanup_one(handle)
                except Exception:
                    return False
            except Exception:
                return False
            if isinstance(res, dict) and res.get("ok") is False:
                return False
        attempt.handle = None
        if not attempt.task.readonly and not attempt.error:
            if self._is_herdr_executor():
                # send_fix can restart from the task and identity without contacting a closed terminal.
                if isinstance(handle, dict) and handle.get("identity") is not None:
                    attempt.fix_handle = {
                        "task": attempt.task, "identity": handle["identity"], "round": handle.get("round"),
                    }
            else:
                attempt.fix_handle = handle
        return True

    def _cleanup_all_workers(self) -> None:
        cleanup_all = getattr(self.executor, "cleanup_workers", None)
        if not callable(cleanup_all):
            return
        try:
            cleanup_all(prune_empty_worktrees=True)
        except TypeError:
            try:
                cleanup_all()
            except Exception:
                pass
        except Exception:
            pass

    def _cleanup_aborted_run(self) -> None:
        cleanup_workers = getattr(self.executor, "cleanup_workers", None)
        cleaned = False
        if callable(cleanup_workers):
            try:
                cleanup_workers(fast_abort=True)
                cleaned = True
            except Exception:
                pass
        if self._is_herdr_executor():
            self._close_ledger_workers()
        elif not cleaned:
            legacy_cleanup = getattr(self.executor, "cleanup", None) or cleanup_workers
            if callable(legacy_cleanup):
                try:
                    legacy_cleanup()
                except Exception:
                    pass

    def _close_ledger_workers(self) -> None:
        """Close live local terminals for this run that the in-memory executor sweep missed."""
        if prune is None:
            return
        try:
            attempts = [row for row in self.ledger.list_attempts(self.run_id) if worktree_gc._local_host(row)]
            errors: list[str] = []
            inventory = worktree_gc._inventory(errors)
            if not errors:
                live_ids = {tid for row in inventory for tid in prune._terminal_idents(row)}
                attempts = [row for row in attempts if str(row.get("terminal_id") or "").strip() in live_ids]
            terminals = worktree_gc._terminal_ids(self.run_id, attempts, inventory)
            if terminals:
                worktree_gc._close_terminals(terminals, worktree_gc._watchdog_close, errors)
        except Exception:
            pass

    def _cleanup_aborted_scratch(self) -> None:
        self._cleanup_ui_scratch()

        def gc() -> None:
            try:
                attempts = self.ledger.list_attempts(self.run_id)
                raw_run = self.ledger.get_run(self.run_id)
                run_row = dict(raw_run) if isinstance(raw_run, dict) else {}
                run_row.update({
                    "run_id": self.run_id,
                    "repo_path": self.repo,
                    "base_sha": self.base_sha,
                    "target_ref": self.spec.target_branch or "HEAD",
                    "spec": self.spec.to_dict(),
                })
                plans = worktree_gc._stop_git_plans(
                    self.ledger, run_row, attempts, discard_unmerged=False,
                )
                gc_errors: list[str] = []
                remove_guard = worktree_gc._make_stop_remove_guard(self.ledger, gc_errors)
                worktree_gc.apply_run_git_gc(plans, remove_guard=remove_guard)
            except Exception:
                pass

        # Git can take longer than the remaining signal grace period.
        cleanup = Thread(target=gc, daemon=True)
        cleanup.start()
        cleanup.join(timeout=0.2)

    def _cleanup_ui_scratch(self) -> None:
        """Drop this run's ui-verify scratch. Artifacts and symlinks stay untouched."""
        if self.ledger is None or not self.run_id:
            return
        run_dir = None
        try:
            run_dir = self.ledger.run_dir(self.run_id)
            if prune is not None:
                prune.cleanup_run_ui_scratch(run_dir)
                return
        except Exception:
            if prune is not None:
                return
        if run_dir is not None:
            self._remove_leftover_ui_verify(run_dir)

    @staticmethod
    def _remove_leftover_ui_verify(run_dir: Path | str) -> None:
        try:
            raw_root = Path(run_dir)
            if raw_root.parent.is_symlink() or raw_root.is_symlink() or not raw_root.is_dir():
                return
            scratch = raw_root / "ui-verify"
            if scratch.is_symlink() or not scratch.is_dir():
                return
            for dirpath, dirnames, filenames in os.walk(scratch, followlinks=False):
                base = Path(dirpath)
                if any((base / name).is_symlink() for name in (*dirnames, *filenames)):
                    return
            shutil.rmtree(scratch)
        except Exception:
            pass

    def _finish(self, result: dict[str, Any]) -> dict[str, Any]:
        result = {
            "run_id": self.run_id, "mode": self.mode, "formation": self.mode,
            "base_sha": self.base_sha, "status": "completed" if result["ok"] else "failed", **result,
        }
        self.ledger.update_run_status(self.run_id, result["status"], summary=result)
        if result["status"] == "paused":
            self._event("run.paused", **result)
        self._event("run.finished", **result)
        summary = {key: result[key] for key in ("ok", "passed", "status", "subject_sha") if key in result}
        if result.get("reason"):
            summary["reason"] = str(result["reason"])[:240]
        summary["task_count"] = len(result.get("tasks") or [])
        summary["failed_tasks"] = {
            key: str(error)[:240] for key, error in (result.get("failed_tasks") or {}).items()
        }
        if isinstance(qa := result.get("qa"), Mapping):
            summary["qa"] = {key: qa[key] for key in ("passed", "round", "max_rounds", "circuit_breaker") if key in qa}
        self._event("execution_finished", **summary)
        self._publish_viz()
        self._schedule_post_run_adapt()
        return result

    def _branch(self, name: str) -> str:
        label = re.sub(r"[^a-zA-Z0-9_-]", "-", name)[:36].strip("-") or "work"
        return f"hf-{label}-{new_id()}"

    def _worktree(self, name: str, base_sha: str, source_dir: str) -> tuple[str, str]:
        branch = self._branch(name)
        work_dir = self.executor.create_worktree(
            self.repo, branch, source_dir=source_dir, base_sha=base_sha,
        )
        return str(work_dir), branch

    def _prepare_worktrees_parallel(
        self, names: list[str], base_sha: str, source_dir: str,
    ) -> list[tuple[str, str] | Exception]:
        """Materialize independent worktrees, preserving input order and individual failures."""
        def prepare(name: str) -> tuple[str, str] | Exception:
            try:
                return self._worktree(name, base_sha, source_dir)
            except (OSError, RuntimeError, ValueError) as exc:
                return exc

        if len(names) <= 1:
            return [prepare(name) for name in names]
        workers = ThreadPoolExecutor(max_workers=min(len(names), MAX_CONCURRENT_JOBS))
        futures: list[Future[Any]] = []
        try:
            for name in names:
                futures.append(workers.submit(prepare, name))
            prepared = [future.result() for future in futures]
        except KeyboardInterrupt:
            self._abort_pool(workers, futures, timeout=0.2)
            raise
        except BaseException:
            workers.shutdown(cancel_futures=True)
            raise
        else:
            workers.shutdown()
        return prepared

    def _prepare(
        self, name: str, runner: str, *, mode: str, base_sha: str, work_dir: str,
        branch: str | None = None, role: str = "worker", task_id: str | None = None,
        attempt_id: str | None = None, paths: list[str] | None = None, objective: str = "",
        checks: list[str] | None = None, readonly: bool = False,
        checkpoint: NextCheckpoint | None = None, hypothesis: str = "",
        dependencies: list[dict[str, Any]] | None = None,
        planned_jobs: dict[str, int] | None = None,
        extra_constraints: list[str] | None = None,
        force_local: bool = False, audit_scope: Mapping[str, Any] | None = None,
    ) -> _Attempt:
        task_id = task_id or self.spec.task_id
        attempt_id = attempt_id or new_id("att")
        paths = list(self.spec.paths if paths is None else paths)
        constraints = ["只读评审。基于指定提交与验收标准独立判断。"] if readonly else []
        if extra_constraints:
            constraints.extend(c for c in extra_constraints if c)
        refs = list(dependencies or [])
        if checkpoint:
            refs.append(checkpoint.to_dict())
            constraints.append("交付结构化 Next，明确提供布尔 done、剩余工作与下一棒指令。")
        elif mode == "relay":
            constraints.append("交付结构化 Next，明确提供布尔 done、剩余工作与下一棒指令。")
        if hypothesis:
            constraints.append(f"探索假设：{hypothesis}")
        node = None
        if self.fleet_nodes and not readonly and runner in self._profiles:
            # Shared-isolation workers (no task worktree branch) cannot run over remote SSH/tmux.
            shared_local = force_local or (branch is None and self._isolation(mode) == "shared")
            hosts = (self.spec.fleet.target_host or "auto").strip() or "auto"
            target_nodes = self._target_fleet_nodes(shared_local_only=shared_local)
            if target_nodes and all(n.is_local for n in target_nodes):
                hosts = "local"
            eligible_nodes = (
                self.resources.usable_fleet_nodes(self._profiles[runner], target_nodes)
                if self.resources is not None and callable(getattr(self.resources, "usable_fleet_nodes", None))
                else target_nodes
            )
            external_attempts = self._external_running_attempts()
            external_counts = {} if external_attempts is not None else self._external_running_by_host()
            merged_planned: dict[str, int] = {}
            for candidate_node in eligible_nodes:
                reconciled = self._reconciled_external_jobs(candidate_node, external_attempts, external_counts)
                delta = max(0, reconciled - max(0, int(candidate_node.active_jobs or 0)))
                in_run = 0
                if planned_jobs:
                    node_keys = self._node_host_keys(candidate_node)
                    for host_k, count in planned_jobs.items():
                        if (str(host_k or "").strip() or "local").lower() in node_keys:
                            try:
                                in_run += max(0, int(count))
                            except (TypeError, ValueError):
                                pass
                total_extra = in_run + delta
                if total_extra > 0:
                    merged_planned[candidate_node.host_alias] = total_extra
            limit_kwargs = {
                "machine_limits": self._fleet_limits(eligible_nodes),
                "default_limit": self.spec.fleet.default_max_concurrent,
                "planned_jobs": merged_planned or None,
            }
            if hosts == "auto":
                if self.spec.fleet.preferred_nodes:
                    hosts = next((
                        preferred for preferred in self.spec.fleet.preferred_nodes
                        if select_node(
                            eligible_nodes,
                            preferred_host=preferred,
                            required_cli=self._profiles[runner].binary,
                            **limit_kwargs,
                        )
                    ), hosts)
                else:
                    node = select_node(
                        eligible_nodes,
                        preferred_host="local",
                        required_cli=self._profiles[runner].binary,
                        **limit_kwargs,
                    )
            if node is None:
                node = select_node(
                    eligible_nodes,
                    preferred_host=hosts,
                    required_cli=self._profiles[runner].binary,
                    **limit_kwargs,
                )
            if node is None:
                raise RuntimeError(f"No eligible fleet node for {runner} ({hosts})")
        is_qa_fix = v1_driver.is_qa_fix_role(role)
        if is_qa_fix:
            verify_commands = list(checks) if checks else []
        else:
            verify_commands = _strings(self.spec.verify_command) if checks is None else checks
        raw_objective = objective or f"{self.spec.title}\n\n{self.spec.description}"
        objective = raw_objective
        criteria = list(dict.fromkeys(self.spec.criteria))
        is_decompose_shard = (
            mode == "decompose"
            and not readonly
            and not is_qa_fix
            and role not in ("integrator", "auditor", "judge")
        )
        is_scoped_briefing = is_decompose_shard or is_qa_fix or bool(audit_scope)
        if self._repo_rules:
            rules = repo_rules.evaluate_repo_rules(
                self.repo, stage="briefing", work_dir=work_dir, base_sha=base_sha,
                run_id=self.run_id, repo_hint=self.repo, shard_scoped=is_scoped_briefing,
            )
            if rules.blocked:
                raise RuntimeError(rules.summary or "Blocked by repository rules")
            rule_constraints = (
                [c for c in rules.merged_constraints if c != repo_rules.SHARD_SCOPE_TEST_CONSTRAINT]
                if is_qa_fix
                else list(rules.merged_constraints)
            )
            constraints = list(dict.fromkeys([*constraints, *rule_constraints]))
            if is_scoped_briefing:
                rule_criteria = repo_rules.repo_rule_criteria_set(self._repo_rules)
                criteria = [c for c in criteria if c not in rule_criteria]
            else:
                # Enrichment folds pack constraints into spec.criteria; keep those under constraints only.
                folded = set(rules.merged_constraints) - set(rules.merged_criteria)
                criteria = [c for c in dict.fromkeys([*criteria, *rules.merged_criteria]) if c not in folded]
            verify_commands = list(dict.fromkeys([*verify_commands, *rules.extra_verify_commands]))
            if rules.briefing_blocks:
                objective = "\n\n".join([objective, *rules.briefing_blocks])
        elif is_decompose_shard:
            constraints = list(dict.fromkeys([*constraints, repo_rules.SHARD_SCOPE_TEST_CONSTRAINT]))
        if is_qa_fix:
            constraints = list(dict.fromkeys([*constraints, QA_FIX_SCOPE_CONSTRAINT]))
        if audit_scope:
            scope_title = str(audit_scope.get("title") or self.spec.title or "(unnamed shard)").strip()
            scope_desc = str(audit_scope.get("description") or "").strip()
            objective = f"{scope_title}\n\n{scope_desc}".strip()
            paths = list(audit_scope.get("allowed_paths") or ())
            criteria = list(audit_scope.get("required_checks") or ())
            verify_commands = list(criteria)
        if not readonly:  # auditors stay unbiased
            try:
                lessons = evolve_loop.format_briefing_lessons(
                    repo_path=self.repo, role=role, formation=mode, paths=paths, readonly=readonly,
                    home=evolve_loop.evolve_home_for_ledger(self.ledger),
                )
                constraints = list(dict.fromkeys([*constraints, *lessons]))
            except Exception:
                pass  # lessons are advisory and must never block a briefing
        design_doc = str(getattr(self.spec, "design_doc_path", None) or "").strip()
        if design_doc and design_doc not in objective:
            objective = f"{objective}\n\n设计文档: `{design_doc}`".strip()
        research_context = ""
        try:
            from . import research

            research_context = research.format_briefing_research_context(
                work_dir or self.repo,
                role=role,
                runner=runner,
                spec_policy=getattr(self.spec, "research", None),
            )
        except Exception:
            research_context = ""
        briefing = Briefing(
            self.run_id, task_id, attempt_id, role, mode, base_sha, branch or self.spec.target_branch or "HEAD",
            objective, allowed_paths=paths, verify_commands=verify_commands, acceptance_criteria=criteria,
            dependency_refs=refs, next_checkpoint_ref=checkpoint.checkpoint_id if checkpoint else "",
            replay_after=self.ledger.latest_seq(self.run_id), constraints=constraints,
            research_context=research_context,
        )
        path, event = self.comms.publish_briefing(briefing)
        self.ledger.register_attempt(
            self.run_id, task_id, attempt_id, runner=runner, role=role,
            host=node.id if node else "local", work_dir=work_dir, branch=branch or "",
        )
        task = WorkerTask(
            name, runner, work_dir, description=f"{briefing.to_markdown()}\nBriefing: {path}",
            branch=branch, node=node, role=role, paths=paths,
            checkpoint=checkpoint.to_dict() if checkpoint else None, run_id=self.run_id,
            task_id=task_id, attempt_id=attempt_id, base_sha=base_sha, readonly=readonly, hypothesis=hypothesis,
        )
        return _Attempt(
            task,
            event_cursor=event.seq,
            mode=mode,
            objective=raw_objective,
            checks=list(checks) if checks is not None else None,
            checkpoint_obj=checkpoint,
            dependencies=list(dependencies) if dependencies is not None else None,
        )

    def _worker_event(self, event_type: str, attempt: _Attempt, **payload: Any) -> None:
        task = attempt.task
        self._event(
            event_type, actor=task.role, task_id=task.task_id, attempt_id=task.attempt_id,
            name=task.name, runner=task.runner, role=task.role, branch=task.branch,
            host=task.node.host_alias if task.node else "local",
            work_dir=task.work_dir, subject_sha=attempt.sha, base_sha=task.base_sha, **payload,
        )
        self._publish_viz()

    def _dispatch_worker(self, task: WorkerTask) -> Any:
        node = task.node
        if node is None or node.is_local:
            return self.executor.spawn_worker(task)
        if self._remote_blocked(node):
            raise RuntimeError(f"Remote host unavailable: {node.host_alias}")
        aliases = tuple(k for k in (node.id,) if k and k != node.host_alias)
        try:
            handle = self.executor.spawn_worker(task)
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            if not self._quota_failure_reason({}, str(exc)):
                if not getattr(exc, "_infra_circuit_recorded", False):
                    fleet_module.record_remote_infra_failure(
                        node.host_alias,
                        self._redact_quota_excerpt(str(exc), fallback="remote_infra_error"),
                        aliases=aliases,
                    )
                self._remote_blocked(node)
            raise
        fleet_module.record_remote_infra_success(node.host_alias, aliases=aliases)
        return handle

    def _spawn(self, attempt: _Attempt) -> None:
        attempt.started_at = time.monotonic()
        attempt.handle = self._dispatch_worker(attempt.task)
        self._record_spawn(attempt)

    def _record_spawn(self, attempt: _Attempt) -> None:
        if not attempt.started_at:
            attempt.started_at = time.monotonic()
        handle = attempt.handle
        attempt.telemetry_override = False
        self._capture_handle_telemetry(attempt, handle)
        tid = (
            handle.get("terminal_id") or handle.get("tid") or handle.get("session_name")
            if isinstance(handle, dict)
            else getattr(handle, "terminal_id", "")
        )
        launch_fam = str(attempt.telemetry_meta.get("model_family") or "").strip().lower()
        if launch_fam == "any":
            launch_fam = "unknown"
        update_kwargs: dict[str, Any] = {}
        if tid:
            update_kwargs["terminal_id"] = str(tid)
        if launch_fam:
            update_kwargs["model_family"] = launch_fam
        if update_kwargs:
            self.ledger.update_attempt(attempt.task.attempt_id, **update_kwargs)
        self._worker_event("job.started", attempt)
        spawn_extra: dict[str, Any] = {"terminal_id": str(tid or "")}
        if launch_fam:
            spawn_extra["model_family"] = launch_fam
        if attempt.telemetry_meta.get("model_id"):
            spawn_extra["model_id"] = str(attempt.telemetry_meta["model_id"])
        self._worker_event("worker_spawned", attempt, **spawn_extra)

    def _reap_orphaned_claims(self, workspace: str, paths: list[str] | tuple[str, ...]) -> list[str]:
        reap_fn = getattr(self.ledger, "reap_orphaned_claims", None)
        if not callable(reap_fn):
            return []

        def _is_gone(tid: str) -> bool:
            try:
                return bool(v1_driver._hc_terminal_confirmed_gone(tid))
            except Exception:
                return False

        reaped = reap_fn(
            workspace,
            list(paths),
            exclude_run_id=self.run_id,
            is_terminal_gone=_is_gone,
        )
        if reaped:
            print(
                f"[hflow] Reaped {len(reaped)} orphaned write claim(s) from dead/completed run(s): "
                f"{', '.join(reaped)}",
                file=sys.stderr,
                flush=True,
            )
        return reaped

    def _claim(self, attempt: _Attempt, lease_secs: float = 3600.0):
        task = attempt.task

        def _acquire():
            if task.role == "integrator" or v1_driver.is_qa_fix_role(task.role):
                return self.ledger.acquire_claim(WriteClaim(
                    new_id("claim"), self.run_id, task.task_id, task.attempt_id, task.work_dir,
                    task.paths, time.time() + lease_secs,
                ))
            return self.memory.claim_write_scope(
                self.run_id, task.task_id, task.attempt_id, task.work_dir, task.paths, lease_secs=lease_secs,
            )

        try:
            return _acquire()
        except LedgerConflictError:
            if not self._reap_orphaned_claims(task.work_dir, task.paths):
                raise
            return _acquire()

    def _worker_result(self, attempt: _Attempt, raw: Any) -> None:
        attempt.result = raw if isinstance(raw, dict) else (
            {"returncode": raw} if type(raw) is int else {"ok": raw}
        )
        attempt.error = _worker_error(attempt.result)
        if raw is None:
            attempt.error = "Worker returned no completion result"

    def _capture(self, attempt: _Attempt, *, shared: bool = False) -> str:
        task = attempt.task
        snapshot = (
            attempt.result.get("subject_sha") or attempt.result.get("snapshot_sha")
            or attempt.result.get("commit_sha") or task.base_sha
        )
        # Parallel shared shards can only pin their per-wave base until their peers finish.
        return snapshot if shared else self._snapshot(task.work_dir, fallback=snapshot)

    def _adapt_hooks_disabled(self) -> bool:
        return os.environ.get("HFLOW_DISABLE_ADAPT_HOOKS", "").strip() == "1"

    def _runner_model_binding(self, runner: str) -> tuple[model_stack.ModelStack, str, model_stack.SlotRule | None]:
        stack = getattr(self.resources, "_stack", model_stack.ModelStack)()
        try:
            executor = stack.runner_executor(runner)
        except Exception:
            executor = None
        cli = canonical_cli_name(executor[0] if executor is not None else runner.partition(":")[0])
        if "/" in cli or "\\" in cli:
            cli = ""
        return stack, cli, executor[2] if executor is not None else None

    def _adapt_cli_name(self, runner: str) -> str:
        return self._runner_model_binding(runner)[1]

    def _adapt_run_clis(self) -> list[str]:
        runners: list[str] = []
        try:
            list_fn = getattr(self.ledger, "list_attempts", None)
            if self.run_id and callable(list_fn):
                for row in list_fn(self.run_id):
                    runner = str((row or {}).get("runner") or "")
                    if runner and runner not in runners:
                        runners.append(runner)
        except Exception:
            runners = []
        if not runners:
            for runner in [*self._active_pool, *self._active_reviewers]:
                text = str(runner or "")
                if text and text not in runners:
                    runners.append(text)
        clis: list[str] = []
        for runner in runners:
            cli = self._adapt_cli_name(runner)
            if cli and cli not in clis:
                clis.append(cli)
        return clis

    def _peek_attempt_observations(self, attempt_id: str) -> list[dict[str, Any]]:
        if not attempt_id:
            return []
        try:
            from . import adapt_observer

            observer = adapt_observer.get_global_observer()
            lock = getattr(observer, "_lock", None)
            queue = getattr(observer, "_queue", ())
            if lock is None:
                items = list(queue)
            else:
                with lock:
                    items = list(queue)
        except Exception:
            return []
        return [event for event in self._observation_dicts(items) if event.get("attempt_id") == attempt_id]

    @staticmethod
    def _observation_dicts(events: list[Any]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for event in events:
            if isinstance(event, dict):
                out.append(dict(event))
                continue
            to_dict = getattr(event, "to_dict", None)
            if not callable(to_dict):
                continue
            try:
                data = to_dict()
            except Exception:
                continue
            if isinstance(data, dict):
                out.append(data)
        return out

    @staticmethod
    def _supported_kwargs(record_fn: Any, metadata: dict[str, Any]) -> dict[str, Any]:
        try:
            params = inspect.signature(record_fn).parameters
        except (TypeError, ValueError):
            return {}
        if any(item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values()):
            return metadata
        return {
            key: value for key, value in metadata.items()
            if key in params and params[key].kind in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY,
            )
        }

    def _schedule_post_task_adapt(self, attempt: _Attempt) -> None:
        if self._adapt_hooks_disabled():
            return
        try:
            from . import adapt_hooks, adapt_observer

            task = attempt.task
            attempt_id = str(task.attempt_id or "")
            drained = adapt_observer.get_global_observer().drain(attempt_id=attempt_id)
            adapt_hooks.schedule_post_task_check(
                self._adapt_cli_name(task.runner),
                slot=task.name,
                attempt_id=attempt_id,
                run_id=self.run_id or task.run_id,
                observations=self._observation_dicts(drained),
                env=dict(os.environ),
            )
        except Exception:
            return

    def _schedule_post_run_adapt(self) -> None:
        if self._adapt_hooks_disabled():
            return
        try:
            from . import adapt_hooks

            adapt_hooks.schedule_post_run_check(self.run_id, clis=self._adapt_run_clis(), env=dict(os.environ))
        except Exception:
            return

    @staticmethod
    def _capture_handle_telemetry(attempt: _Attempt | None, handle: Any = None) -> dict[str, str]:
        if attempt is None:
            return {}
        saved = getattr(attempt, "telemetry_meta", None)
        if getattr(attempt, "telemetry_override", False) and isinstance(saved, dict) and saved:
            return dict(saved)
        source = handle if handle is not None else getattr(attempt, "handle", None)
        if isinstance(source, dict) and isinstance(source.get("telemetry_meta"), dict):
            captured = {str(k): str(v or "") for k, v in source["telemetry_meta"].items()}
            if captured:
                attempt.telemetry_meta = captured
                return captured
        return dict(saved) if isinstance(saved, dict) and saved else {}

    @staticmethod
    def _attempt_telemetry_meta(attempt: _Attempt | None) -> dict[str, str]:
        return FormationOrchestrator._capture_handle_telemetry(attempt)

    def _record_attempt_telemetry(
        self,
        attempt: _Attempt,
        *,
        ok: bool,
        verify_passed: bool | None = None,
        failure_domain: str = "",
    ) -> tuple[str, str]:
        requested_model = ""
        provider_model = ""
        try:
            task = attempt.task
            observations = self._peek_attempt_observations(task.attempt_id)
            provider_model = next((
                value for event in observations if (value := str(event.get("provider_reported_model") or "").strip())
            ), "")
            record_fn = getattr(self.ledger, "record_runner_telemetry", None)
            if not callable(record_fn):
                return "", provider_model
            launched_meta = self._attempt_telemetry_meta(attempt)
            runner = task.runner
            stack, cli_name, rule = self._runner_model_binding(runner)
            if launched_meta.get("cli", "").strip():
                cli_name = launched_meta["cli"].strip()
            handle_host = (
                str(attempt.handle.get("host") or "").strip()
                if isinstance(attempt.handle, dict)
                else ""
            )
            is_remote_host = bool(
                (task.node is not None and not task.node.is_local)
                or (handle_host and handle_host != "local")
            )
            has_launched_meta = bool(
                launched_meta and ("model_id" in launched_meta or launched_meta.get("cli") or launched_meta.get("model_family"))
            )
            pre_launch_failure = (not ok) and (attempt.handle is None) and (not has_launched_meta)
            exec_tuple = stack.runner_executor(runner)
            has_model_flag = bool(exec_tuple is None or str(exec_tuple[1].get("model_flag") or "").strip())
            effective_model = launched_meta.get("model_id", "").strip()
            if not effective_model and not is_remote_host and not pre_launch_failure and has_model_flag and not has_launched_meta:
                profile = self._profiles.get(runner)
                if profile is None and self.resources is not None:
                    profile = self.resources._profile(_runner_id(runner))
                effective_model = profile.model_id if profile is not None else ""
            if not effective_model and not is_remote_host and not pre_launch_failure and not has_launched_meta:
                try:
                    if has_model_flag:
                        canon = runner if ":" in runner else _runner_id(runner)
                        resolved = stack.resolve_slot(canon, refresh=False)
                        effective_model = resolved.effective_model or resolved.model_id
                    else:
                        effective_model = stack.raw_native_default(cli_name)[0]
                except Exception:
                    pass
            # model_id stays the requested model. The served model is an annotation.
            requested_model = effective_model
            launched_family = launched_meta.get("model_family", "").strip().lower()
            if launched_family:
                family = "unknown" if launched_family == "any" else launched_family
            elif launched_meta.get("model_id", "").strip():
                detected_family = model_stack.detect_model_family(effective_model)
                family = detected_family if detected_family != "unknown" else self._family(runner)
            else:
                family = self._family(runner)
            duration_secs = (
                max(0.0, time.monotonic() - attempt.started_at)
                if attempt.started_at > 0
                else 0.0
            )
            dom = failure_domain
            if not ok and not dom and attempt.error:
                try:
                    from . import selftest
                    cat, _, _ = selftest.classify_incident(attempt.error)
                    dom = cat if cat != "unknown" else "worker_error"
                except Exception:
                    dom = "worker_error"
            policy = launched_meta.get("policy", "").strip()
            if not policy:
                policy = "native"
                if ":" in runner:
                    policy = "explicit"
                elif rule is not None:
                    cursor_unified = None
                    if cli_name == "cursor-agent" and self.resources is not None:
                        try:
                            cursor_unified = self.resources._is_unified_cursor(
                                launched_meta.get("binary", "") or "cursor-agent",
                            )
                        except Exception:
                            cursor_unified = None
                    policy = model_stack.effective_slot_policy(stack, rule, unified_cursor=cursor_unified)
            dialect = launched_meta.get("dialect", "").strip()
            if not dialect:
                dialect = cli_name or "unknown"
                if cli_name == "cursor-agent":
                    try:
                        unified, _ = stack.cursor_capabilities(catalog=stack.catalog())
                        dialect = "unified" if unified else "legacy"
                    except Exception:
                        dialect = "unknown"
            scope_id = next((
                value for event in observations if (value := str(event.get("scope_id") or "").strip())
            ), task.task_id or task.run_id or self.run_id or "default")
            record_kwargs: dict[str, Any] = {
                "runner_id": runner,
                "ok": ok,
                "cli": cli_name,
                "model_id": effective_model,
                "model_family": family,
                "formation": self.mode or self.spec.formation,
                "role": task.role,
                "host_id": task.node.host_alias if task.node else (handle_host or "local"),
                "verify_passed": verify_passed,
                "failure_domain": dom,
                "duration_secs": duration_secs,
            }
            usage = self._supported_kwargs(record_fn, self._cli_usage_for_attempt(attempt))
            record_kwargs.update(usage)
            metadata = {"policy": policy, "dialect": dialect, "scope_id": scope_id}
            if provider_model:
                metadata["provider_reported_model"] = provider_model
            record_kwargs.update(self._supported_kwargs(record_fn, metadata))
            record_fn(**record_kwargs)
        except Exception:
            pass
        return requested_model, provider_model

    def _complete(
        self, attempt: _Attempt, *, status: str | None = None, failure_domain: str | None = None,
    ) -> None:
        status = status or ("failed" if attempt.error else "completed")
        ok = status == "completed"
        infra = failure_domain == "remote_env_error"
        with attempt.cleanup_lock:
            if attempt.cancelled() or self._is_executor_aborted():
                return
            self.ledger.update_attempt(
                attempt.task.attempt_id, status=status, subject_sha=attempt.sha, error=attempt.error,
            )
        if infra:
            # An infrastructure outage is not a driver failure and must not lower reliability.
            requested_model, provider_model = "", ""
        else:
            domain = failure_domain or ""
            if not domain and not ok and self._quota_failure_reason(attempt):
                domain = "quota_exhausted"
            requested_model, provider_model = self._record_attempt_telemetry(
                attempt, ok=ok, verify_passed=attempt.verify_passed, failure_domain=domain,
            )
        payload = {"ok": ok, "passed": ok, "status": status, "error": attempt.error}
        if requested_model:
            payload["requested_model"] = requested_model
        if provider_model:
            payload["provider_reported_model"] = provider_model
        if self._is_executor_aborted():
            return
        self._worker_event("job.finished", attempt, **payload)
        if self._is_executor_aborted():
            return
        self._worker_event("worker_completed", attempt, **payload)
        if ok and not self._is_executor_aborted():
            self._worker_event("delivery.ready", attempt)
        if not self._is_executor_aborted():
            self._schedule_post_task_adapt(attempt)

    def _failover_pool(self, pool: list[str] | None = None) -> list[str]:
        if pool:
            return list(pool)
        if self._active_pool:
            return list(self._active_pool)
        return self._runners()

    def _failover_reviewers(self, reviewers: list[str] | None = None) -> list[str]:
        if reviewers:
            return list(reviewers)
        if self._active_reviewers:
            return list(self._active_reviewers)
        return self._runners(readonly=True)

    @staticmethod
    def _redact_quota_excerpt(text: str, *, fallback: str = "quota_exhausted", max_len: int = 180) -> str:
        raw = (text or "").strip()
        if not raw:
            return fallback
        try:
            from . import selftest
            cleaned = " ".join(selftest.redact_incident_text(raw).split())
            if cleaned:
                return cleaned[:max_len]
        except Exception:
            pass
        return fallback

    @staticmethod
    def _quota_failure_reason(attempt_or_result: Any, error_text: str = "") -> str | None:
        result: dict[str, Any] = {}
        err = error_text
        if isinstance(attempt_or_result, _Attempt):
            if isinstance(attempt_or_result.result, dict):
                result = attempt_or_result.result
            err = err or attempt_or_result.error or _worker_error(result)
            if (
                not err
                and str(result.get("status") or "").upper() != "QUOTA_EXHAUSTED"
                and str(result.get("failure_domain") or "").lower() != "quota_exhausted"
            ):
                return None
        elif isinstance(attempt_or_result, AuditVerdict):
            if (attempt_or_result.passed or attempt_or_result.decision in ("pass", "fail")) and not err:
                return None
            result = attempt_or_result.to_dict()
            err = err or attempt_or_result.summary or "\n".join(attempt_or_result.defects)
        elif isinstance(attempt_or_result, dict):
            result = attempt_or_result
            if (
                not err
                and str(result.get("status") or "").upper() != "QUOTA_EXHAUSTED"
                and str(result.get("failure_domain") or "").lower() != "quota_exhausted"
                and (
                    result.get("passed") is True
                    or str(result.get("decision") or "").strip().lower() in ("pass", "fail")
                    or (result.get("ok") is True and result.get("decision") != "inconclusive")
                )
            ):
                return None
            err = err or _worker_error(result)
            if not err and result.get("decision") == "inconclusive":
                err = str(result.get("summary") or result.get("error") or "")
        elif isinstance(attempt_or_result, str):
            stripped = attempt_or_result.strip()
            if stripped.startswith("{") and stripped.endswith("}"):
                try:
                    parsed = json.loads(stripped)
                except ValueError:
                    parsed = None
                if isinstance(parsed, dict):
                    return FormationOrchestrator._quota_failure_reason(parsed, error_text=error_text)
            err = err or attempt_or_result

        status = str(result.get("status") or "").strip()
        domain = str(result.get("failure_domain") or "").strip().lower()
        decision = str(result.get("decision") or "").strip().lower()
        if (
            decision in ("pass", "fail")
            and status.upper() != "QUOTA_EXHAUSTED"
            and domain != "quota_exhausted"
            and not error_text
        ):
            return None
        candidates: list[str] = []
        if err:
            candidates.append(err)
        for key in ("error", "summary", "output_tail"):
            val = result.get(key)
            if isinstance(val, str) and val.strip():
                candidates.append(val)
        defects = result.get("defects")
        if isinstance(defects, list) and decision not in ("pass", "fail"):
            for item in defects:
                if isinstance(item, str) and item.strip():
                    candidates.append(item)

        if status.upper() == "QUOTA_EXHAUSTED" or domain == "quota_exhausted":
            for text in candidates:
                matched = resources_module.detect_quota_exhausted(text)
                if matched:
                    return matched
            fallback = next((text.strip() for text in candidates if text.strip()), "")
            return (fallback or "quota_exhausted")[:180]

        code = result.get("returncode", result.get("exit_code"))
        is_failure = bool(
            err
            or result.get("ok") is False
            or result.get("passed") is False
            or decision == "inconclusive"
            or (type(code) is int and code != 0)
        )
        if not is_failure:
            return None

        from .executor import HerdrFleetWorkerExecutor

        for text in candidates:
            matched = HerdrFleetWorkerExecutor._detect_audit_quota(text, "")
            if matched:
                return matched
        return None

    def _record_quota_exhaustion(
        self,
        runner: str,
        reason: str,
        *,
        host_id: str = "local",
        telemetry_meta: dict[str, str] | None = None,
    ) -> None:
        rid = _runner_id(runner)
        launched_bucket = str((telemetry_meta or {}).get("quota_bucket") or "").strip()
        bucket = launched_bucket or resources_module.runner_quota_bucket(rid, self._profiles)
        model_scoped = resources_module.is_model_capacity_error(reason)
        with self._failover_lock:
            if rid:
                self._exhausted_runners.add(rid)
                if bucket:
                    self._exhausted_runner_buckets[rid] = bucket
            if bucket and not model_scoped:
                self._exhausted_buckets.add(bucket)
        record_fn = getattr(self.resources, "record_runtime_failure", None) if self.resources is not None else None
        if callable(record_fn):
            failure_text = reason if resources_module.is_quota_exhausted(reason) else (
                f"quota_exhausted: {reason}" if reason else "quota_exhausted"
            )
            extra_kwargs: dict[str, str] = {}
            if isinstance(telemetry_meta, dict) and telemetry_meta.get("cli"):
                failure_meta = {
                    "binary": str(telemetry_meta.get("binary") or telemetry_meta.get("cli") or ""),
                    "model_id": str(telemetry_meta.get("model_id") or ""),
                }
                if telemetry_meta.get("policy"):
                    failure_meta["policy"] = str(telemetry_meta.get("policy") or "")
                extra_kwargs = self._supported_kwargs(record_fn, failure_meta)
            record_fn(rid or runner, failure_text, host_id=host_id, **extra_kwargs)

    def _pick_failover_runner(
        self,
        failed_runner: str,
        pool: list[str] | tuple[str, ...],
        *,
        tried_runners: set[str] | tuple[str, ...] = (),
        tried_buckets: set[str] | tuple[str, ...] = (),
        failed_bucket: str | None = None,
        exclude_families: set[str] | tuple[str, ...] = (),
        require_readonly: bool = False,
        allow_same_bucket_fallback: bool = True,
        require_known_family: bool = False,
        shared_local_only: bool = False,
        prefer_cli: str = "",
        prefer_family: str = "",
    ) -> str | None:
        with self._failover_lock:
            exhausted_runners = set(self._exhausted_runners)
            exhausted_buckets = set(self._exhausted_buckets)
            known_failed_bucket = self._exhausted_runner_buckets.get(_runner_id(failed_runner))
        effective_failed_bucket = (
            failed_bucket
            if failed_bucket is not None
            else (known_failed_bucket if known_failed_bucket else None)
        )
        all_tried_runners = {_runner_id(r) for r in tried_runners if r} | exhausted_runners
        all_tried_buckets = {b for b in tried_buckets if b} | exhausted_buckets
        candidates = [r for r in pool if _runner_id(r) not in all_tried_runners]
        ranked = resources_module.rank_failover_candidates(
            failed_runner,
            candidates,
            tried_runners=all_tried_runners,
            tried_buckets=all_tried_buckets,
            failed_bucket=effective_failed_bucket,
            exclude_families=exclude_families,
            profiles=self._profiles,
            family_fn=self._family,
            allow_same_bucket_fallback=allow_same_bucket_fallback,
            require_known_family=require_known_family,
            prefer_cli=prefer_cli,
            prefer_family=prefer_family,
            cli_fn=self._runner_cli,
        )
        use_live_probe = (
            self.resources is not None
            and getattr(self.executor, "available_runners", None) is None
        )
        for candidate in ranked:
            rid = _runner_id(candidate)
            profile = self._profiles.get(candidate) or self._profiles.get(rid)
            if profile is None and use_live_probe:
                try:
                    profile = self.resources._profile(rid)
                except Exception:
                    profile = None
            if require_readonly and profile is not None and not profile.supports_readonly:
                continue
            if use_live_probe:
                try:
                    if self.fleet_nodes and not require_readonly and profile is not None:
                        target_nodes = self._target_fleet_nodes(shared_local_only=shared_local_only)
                        eligible_nodes = self.resources.usable_fleet_nodes(profile, target_nodes)
                        hosts = "local" if all(n.is_local for n in target_nodes) else self.spec.fleet.target_host
                        usable = select_node(
                            eligible_nodes,
                            preferred_host=hosts,
                            required_cli=profile.binary,
                            machine_limits=self._fleet_limits(eligible_nodes),
                            default_limit=self.spec.fleet.default_max_concurrent,
                        ) is not None
                    else:
                        usable = self.resources.probe_runner_health(rid).is_usable()
                except Exception:
                    usable = False
                if not usable:
                    continue
            return candidate
        return None

    @staticmethod
    def _failover_handoff_note(from_runner: str, error_excerpt: str, failover_round: int) -> str:
        # Diagnostics belong only in the event and stderr, never in the next runner's input.
        return (
            f"[Failover Handoff #{failover_round}] Taking over workspace and branch from previous runner `{from_runner}` "
            "(handoff_code=capacity_switch). First inspect `git status`, `git diff`, and any existing commits or edits "
            "in this workspace, preserve valid progress, and finish the remaining task."
        )

    def _emit_failover(
        self,
        *,
        task_id: str,
        task_name: str,
        from_runner: str,
        to_runner: str,
        from_attempt_id: str,
        to_attempt_id: str,
        error_excerpt: str,
        failover_round: int,
        max_failovers: int,
        from_bucket: str = "",
    ) -> None:
        with self._failover_lock:
            recorded_from_bucket = self._exhausted_runner_buckets.get(_runner_id(from_runner), "")
        resolved_from_bucket = (
            str(from_bucket).strip()
            or recorded_from_bucket
            or resources_module.runner_quota_bucket(from_runner, self._profiles)
        )
        to_bucket = resources_module.runner_quota_bucket(to_runner, self._profiles)
        excerpt = self._redact_quota_excerpt(error_excerpt, fallback="quota_exhausted", max_len=180)
        self._event(
            "runner.failover",
            task_id=task_id or self.spec.task_id,
            attempt_id=to_attempt_id,
            from_runner=from_runner,
            to_runner=to_runner,
            from_bucket=resolved_from_bucket,
            to_bucket=to_bucket,
            from_attempt_id=from_attempt_id,
            to_attempt_id=to_attempt_id,
            reason="quota_exhausted",
            error_excerpt=excerpt,
            failover_round=failover_round,
        )
        print(
            f"[hflow] 额度耗尽自动补位: task '{task_name}' ({from_runner}) -> ({to_runner}) "
            f"(failover {failover_round}/{max_failovers}) error_excerpt={excerpt}",
            file=sys.stderr,
        )

    def _run_worker(
        self,
        attempt: _Attempt,
        *,
        shared: bool = False,
        relay: bool = False,
        preserve_worktree_on_quota: bool = False,
        keep_worker_open: bool = False,
        fix: tuple[int, list[str], str] | None = None,
    ) -> _Attempt:
        claim = None
        interrupted = False
        try:
            if attempt.cancelled() or self._is_executor_aborted():
                return attempt
            if not attempt.task.readonly:
                claim = self._claim(attempt)
            if attempt.cancelled() or self._is_executor_aborted():
                return attempt
            if fix is None:
                self._spawn(attempt)
            else:
                previous_handle = attempt.handle if attempt.handle is not None else attempt.fix_handle
                attempt.fix_handle = None
                attempt.task.round_idx, attempt.task.defects, attempt.task.feedback_text = fix
                attempt.result = {}
                attempt.usage_log_path = ""
                attempt.error = ""
                self.ledger.update_attempt(attempt.task.attempt_id, status="running")
                handle = self.executor.send_fix(previous_handle, *fix)
                if handle is False:
                    raise RuntimeError("Could not dispatch a worker fix")
                attempt.handle = previous_handle if handle is True or handle is None else handle
                if attempt.handle is not previous_handle:
                    attempt.telemetry_meta = {}
                    self._record_spawn(attempt)
            handle = attempt.handle
            if attempt.cancelled() or self._is_executor_aborted():
                return attempt
            raw = self.executor.wait_worker(handle)
            if attempt.cancelled() or self._is_executor_aborted():
                return attempt
            self._worker_result(attempt, raw)
            if not attempt.error:
                if relay:
                    attempt.result["handoff"] = self._read_handoff(attempt)
                attempt.sha = self._capture(attempt, shared=shared)
        except Exception as exc:
            attempt.error = str(exc) or type(exc).__name__
        except BaseException:
            interrupted = True
            raise
        finally:
            cancelled = interrupted or attempt.cancelled() or self._is_executor_aborted()
            teardown_ok = True
            if not keep_worker_open or cancelled or attempt.error:
                prune_empty = (
                    bool(attempt.error) and not cancelled and fix is None
                    and not (preserve_worktree_on_quota and self._quota_failure_reason(attempt))
                )
                teardown_ok = self._cleanup_attempt_worker(attempt, prune_empty_worktree=prune_empty)
                attempt.teardown_failed = not teardown_ok
                if not cancelled and not teardown_ok and not attempt.error:
                    attempt.error = "Could not close worker before verification"
            # Keep the claim active if a failed close could leave concurrent writers.
            if claim is not None and teardown_ok:
                self.ledger.release_claim(claim.claim_id)
            if not cancelled:
                self._complete(attempt)
        return attempt

    def _run_worker_with_failover(
        self,
        attempt: _Attempt,
        *,
        pool: list[str],
        shared: bool = False,
        relay: bool = False,
        mode: str | None = None,
        exclude_families: set[str] | tuple[str, ...] = (),
        on_replace: Any = None,
        pick_runner_fn: Any = None,
        initial_failover_round: int = 0,
        tried_runners: set[str] | tuple[str, ...] = (),
        tried_buckets: set[str] | tuple[str, ...] = (),
        require_known_family: bool = False,
    ) -> _Attempt:
        failover_round = max(0, int(initial_failover_round))
        max_failovers = max(0, int(self.spec.qa_policy.max_quota_failovers))
        seen_runners = {_runner_id(r) for r in tried_runners if r} | {_runner_id(attempt.task.runner)}
        seen_buckets = {b for b in tried_buckets if b}
        base_objective = attempt.objective or f"{self.spec.title}\n\n{self.spec.description}"
        self._run_worker(attempt, shared=shared, relay=relay, preserve_worktree_on_quota=True)

        while True:
            if attempt.cancelled() or self._is_executor_aborted():
                break
            node = attempt.task.node
            if (attempt.error and node and not node.is_local and not attempt.teardown_failed
                    and self._remote_blocked(node) and not self._quota_failure_reason(attempt)):
                # Stop any lingering remote worker before creating a local replacement
                # so two writers can never race on the same task/branch.
                if not self._cleanup_attempt_worker(attempt, prune_empty_worktree=False):
                    attempt.teardown_failed = True
                    attempt.error = (
                        f"Remote host '{node.host_alias}' circuit-opened and old worker teardown "
                        "failed; aborting local replacement to prevent concurrent writes"
                    )
                    break
                task = attempt.task
                local_work_dir = task.work_dir
                local_branch = task.branch
                if not shared:
                    worktree_valid = False
                    if local_work_dir and _is_repository(local_work_dir):
                        head_check = _git(local_work_dir, "rev-parse", "--verify", "HEAD")
                        if head_check.returncode == 0:
                            cur_head = head_check.stdout.strip()
                            if not task.base_sha or cur_head == task.base_sha:
                                worktree_valid = True
                    if not worktree_valid:
                        local_work_dir, local_branch = self._worktree(task.name, task.base_sha, self.repo)
                # Host is immutable in the ledger: use a fresh attempt and claim on the local worktree.
                replacement = self._prepare(
                    task.name, task.runner, mode=mode or attempt.mode or self.mode, base_sha=task.base_sha,
                    work_dir=local_work_dir, branch=local_branch, role=task.role, task_id=task.task_id,
                    paths=task.paths, objective=attempt.objective, checks=attempt.checks, checkpoint=attempt.checkpoint_obj,
                    hypothesis=task.hypothesis, dependencies=attempt.dependencies, force_local=True,
                )
                replacement.task.feedback_text = task.feedback_text
                if callable(on_replace):
                    on_replace(replacement)
                attempt = self._run_worker(replacement, shared=shared, relay=relay, preserve_worktree_on_quota=True)
                continue
            quota_reason = self._quota_failure_reason(attempt) if attempt.error else None
            if not quota_reason:
                break
            host_id = (attempt.task.node.id or attempt.task.node.host_alias) if attempt.task.node else "local"
            launched_meta = self._attempt_telemetry_meta(attempt)
            self._record_quota_exhaustion(
                attempt.task.runner, quota_reason, host_id=host_id, telemetry_meta=launched_meta,
            )
            redacted_reason = self._redact_quota_excerpt(quota_reason)
            if attempt.teardown_failed:
                attempt.error = (
                    f"Runner '{attempt.task.runner}' exhausted quota ({redacted_reason}), "
                    "and old worker teardown failed; aborting replacement to prevent concurrent writes"
                )
                break
            if attempt.cancel_requested is not None:
                break  # A newly hedged shard must not switch to its sibling's runner.
            if not self.spec.qa_policy.enable_quota_failover or failover_round >= max_failovers:
                break
            from_runner = attempt.task.runner
            from_bucket = (
                launched_meta.get("quota_bucket", "").strip()
                or resources_module.runner_quota_bucket(from_runner, self._profiles)
            )
            if from_bucket and not resources_module.is_model_capacity_error(quota_reason):
                seen_buckets.add(from_bucket)
            seen_runners.add(_runner_id(from_runner))
            if callable(pick_runner_fn):
                try:
                    params = inspect.signature(pick_runner_fn).parameters
                    accepts_failed_bucket = "failed_bucket" in params or any(
                        item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values()
                    )
                except (TypeError, ValueError):
                    accepts_failed_bucket = False
                if accepts_failed_bucket:
                    replacement_runner = pick_runner_fn(
                        from_runner, seen_runners, seen_buckets, failed_bucket=from_bucket,
                    )
                else:
                    replacement_runner = pick_runner_fn(from_runner, seen_runners, seen_buckets)
            else:
                affinity_mode = str(mode or self.mode or self.spec.formation or "")
                use_prefix = affinity_mode not in ("race", "audit") and not exclude_families
                replacement_runner = self._pick_failover_runner(
                    from_runner,
                    pool,
                    tried_runners=seen_runners,
                    tried_buckets=seen_buckets,
                    failed_bucket=from_bucket,
                    exclude_families=exclude_families,
                    require_readonly=attempt.task.readonly,
                    allow_same_bucket_fallback=True,
                    require_known_family=require_known_family,
                    shared_local_only=bool(shared and attempt.task.branch is None),
                    prefer_cli=self._runner_cli(from_runner) if use_prefix else "",
                    prefer_family=self._family(from_runner) if use_prefix else "",
                )
            if not replacement_runner:
                attempt.error = (
                    f"Runner '{from_runner}' exhausted quota ({redacted_reason}) "
                    "and no healthy replacement runner is available"
                )
                break
            if attempt.cancelled() or self._is_executor_aborted():
                break
            failover_round += 1
            seen_runners.add(_runner_id(replacement_runner))
            task = attempt.task
            handoff = self._failover_handoff_note(from_runner, quota_reason, failover_round)
            checkpoint_obj = attempt.checkpoint_obj
            if checkpoint_obj is None and isinstance(task.checkpoint, dict):
                try:
                    checkpoint_obj = NextCheckpoint(**task.checkpoint)
                except TypeError:
                    checkpoint_obj = None
            try:
                replacement = self._prepare(
                    task.name,
                    replacement_runner,
                    mode=mode or attempt.mode or self.mode or self.spec.formation or "solo",
                    base_sha=task.base_sha,
                    work_dir=task.work_dir,
                    branch=task.branch,
                    role=task.role,
                    task_id=task.task_id,
                    paths=list(task.paths),
                    objective=f"{handoff}\n\n{base_objective}",
                    checks=attempt.checks,
                    readonly=task.readonly,
                    checkpoint=checkpoint_obj,
                    hypothesis=task.hypothesis,
                    dependencies=attempt.dependencies,
                )
            except Exception as exc:
                attempt.error = (
                    f"Runner '{from_runner}' exhausted quota ({redacted_reason}); "
                    f"failed to prepare replacement '{replacement_runner}': {exc}"
                )
                break
            replacement.objective = base_objective
            replacement.failover_count = failover_round
            replacement.task.round_idx = task.round_idx
            replacement.task.defects = list(task.defects)
            replacement.task.feedback_text = task.feedback_text
            self._emit_failover(
                task_id=task.task_id,
                task_name=task.name,
                from_runner=from_runner,
                to_runner=replacement_runner,
                from_attempt_id=task.attempt_id,
                to_attempt_id=replacement.task.attempt_id,
                error_excerpt=quota_reason,
                failover_round=failover_round,
                max_failovers=max_failovers,
                from_bucket=from_bucket,
            )
            if callable(on_replace):
                on_replace(replacement)
            attempt = replacement
            self._run_worker(attempt, shared=shared, relay=relay, preserve_worktree_on_quota=True)
        attempt.failover_count = max(attempt.failover_count, failover_round)
        return attempt

    def _rerun_failed_targets(
        self, attempt: _Attempt, command: str, previous: VerifyResult | None, *,
        check_id: str, deadline: float | None = None,
        use_cache: bool = True, force_local: bool = False,
    ) -> VerifyResult | None:
        if previous is None or previous.status != "fail" or not previous.failed_targets:
            return None
        targeted = build_rerun_command(command, previous.failed_targets)
        if not targeted or targeted == command or attempt.cancelled():
            return None
        if not _command_matches_previous_fail_first(command, previous, targeted):
            return None
        base_check_id = check_id.removesuffix("-fail-first") or "default"
        return self._verify(
            attempt, targeted, check_id=f"{base_check_id}-fail-first", deadline=deadline, targeted=True,
            use_cache=use_cache, force_local=force_local,
        )

    def _verify(
        self, attempt: _Attempt, command: str, *, check_id: str = "default", deadline: float | None = None,
        previous: VerifyResult | None = None, targeted: bool = False,
        use_cache: bool = True, log_dir: Any = None,
        clean_untracked: bool = True, preserve_build_outputs: bool = False,
        prefer_host: str = "", force_local: bool = False,
    ) -> VerifyResult:
        if previous is not None:
            rerun = self._rerun_failed_targets(
                attempt, command, previous, check_id=check_id, deadline=deadline,
                use_cache=use_cache, force_local=force_local,
            )
            if rerun is not None and (not rerun.passed or attempt.cancelled()):
                if attempt.cancelled() or not _is_stale_fail_first_result(rerun):
                    return rerun
        task = attempt.task
        sha = attempt.sha
        if command.strip():
            try:
                run_verify = self.executor.run_verify
                verify_kwargs: dict[str, Any] = {
                    "subject_sha": sha,
                    "clean_untracked": clean_untracked,
                }
                if not use_cache:
                    verify_kwargs["use_cache"] = False
                if log_dir is not None:
                    verify_kwargs["log_dir"] = log_dir
                if preserve_build_outputs:
                    verify_kwargs["preserve_build_outputs"] = True
                if prefer_host:
                    verify_kwargs["prefer_host"] = prefer_host
                if force_local:
                    verify_kwargs["force_local"] = True
                if self._compute_pool is not None:
                    parameters = inspect.signature(run_verify).parameters
                    accepts_kwargs = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters.values())
                    if "compute_pool" not in parameters and not accepts_kwargs:
                        run_verify = self.resources.run_verification
                        accepts_kwargs = True
                    verify_kwargs["compute_pool"] = self._compute_pool
                    if (targeted or check_id == "candidate" or check_id.startswith("shard-")) and (
                        accepts_kwargs or "shard" in parameters
                    ):
                        # The formation already schedules these checks independently across the pool.
                        verify_kwargs["shard"] = False
                try:
                    accepted = inspect.signature(run_verify).parameters
                except (TypeError, ValueError):
                    accepted = None
                if accepted is not None and not any(
                    item.kind is inspect.Parameter.VAR_KEYWORD for item in accepted.values()
                ):
                    verify_kwargs = {key: value for key, value in verify_kwargs.items() if key in accepted}
                if deadline is None:
                    raw = run_verify(command, task.work_dir, **verify_kwargs)
                else:
                    raw = self._before_deadline(deadline, run_verify, command, task.work_dir, **verify_kwargs)
                status, output = _verify_result(raw)
            except subprocess.TimeoutExpired as exc:
                raw, status, output = None, "timeout", str(exc)
            except TimeoutError as exc:
                if deadline is not None:
                    raise
                raw, status, output = None, "timeout", str(exc)
            except Exception as exc:
                raw, status, output = None, "error", str(exc)
        else:
            raw, status, output = None, "not_run", ""
        if isinstance(raw, VerifyResult):
            result = replace(raw, check_id=check_id, command=command, subject_sha=sha, status=status)
            if raw.subject_sha and raw.subject_sha != sha:
                result.status, result.output_tail = "error", "Verification returned a different subject SHA"
        else:
            result = VerifyResult(check_id, command, sha, status, output_tail=output[-4000:])
        if attempt.cancelled():
            return result
        if result.passed and self._repo_rules and not targeted:
            try:
                rules = repo_rules.evaluate_repo_rules(
                    self.repo, stage="qa" if check_id == "qa" else "verify", work_dir=task.work_dir,
                    target_sha=sha, base_sha=self.base_sha, run_id=self.run_id, repo_hint=self.repo,
                )
                failure = "" if rules.passed else "\n".join(dict.fromkeys(
                    [rules.summary, *(defect for item in rules.results for defect in item.defects)]))
            except (OSError, ValueError) as exc:
                failure = f"Repository rules: {exc}"
            if failure:
                result.status = "fail"
                result.output_tail = "\n".join(filter(None, [result.output_tail, failure]))[-4000:]
        self.ledger.save_verify_result(self.run_id, task.task_id, task.attempt_id, result)
        if result.status != "not_run" and (not targeted or not result.passed):
            attempt.verify_passed = None if result.failure_domain == "remote_env_error" else result.passed
            self._record_attempt_telemetry(
                attempt,
                ok=not attempt.error,
                verify_passed=attempt.verify_passed,
                failure_domain="" if result.passed else result.failure_domain or f"verify_{result.status}",
            )
        self._worker_event("verify.finished", attempt, verify=result.to_dict(), passed=result.passed)
        return result

    def _verify_sequence(
        self,
        attempt: _Attempt,
        commands: Sequence[str],
        *,
        check_ids: Sequence[str] = (),
        deadline: float | None = None,
        targeted: bool = False,
        use_cache: bool = False,
        log_dir: Any = None,
        clean_untracked: bool = True,
        preserve_build_outputs: bool = False,
        force_local: bool = False,
    ) -> VerifyResult:
        cmd_pairs: list[tuple[str, str]] = []
        for idx, raw_cmd in enumerate(commands, 1):
            cmd = str(raw_cmd or "")
            cid = (
                str(check_ids[idx - 1])
                if idx - 1 < len(check_ids) and str(check_ids[idx - 1]).strip()
                else f"shard-{idx}"
            )
            cmd_pairs.append((cid, cmd))
        if not cmd_pairs:
            return VerifyResult("default", "", attempt.sha, "not_run")
        non_blank_pairs = [(cid, cmd) for cid, cmd in cmd_pairs if cmd.strip()]
        if not non_blank_pairs:
            return self._verify(
                attempt,
                cmd_pairs[0][1],
                check_id=cmd_pairs[0][0],
                deadline=deadline,
                targeted=targeted,
                use_cache=use_cache,
                log_dir=log_dir,
                clean_untracked=clean_untracked,
                preserve_build_outputs=preserve_build_outputs,
                force_local=force_local,
            )
        cmd_pairs = non_blank_pairs
        if len(cmd_pairs) == 1:
            cid, cmd = cmd_pairs[0]
            return self._verify(
                attempt,
                cmd,
                check_id=cid,
                deadline=deadline,
                targeted=targeted,
                use_cache=use_cache,
                log_dir=log_dir,
                clean_untracked=clean_untracked,
                preserve_build_outputs=preserve_build_outputs,
                force_local=force_local,
            )

        run_seq = getattr(self.executor, "run_verify_sequence", None)
        if self._compute_pool is not None:
            if not callable(run_seq):
                run_seq = getattr(self.resources, "run_verification_sequence", None)
            else:
                try:
                    params = inspect.signature(run_seq).parameters
                    if "compute_pool" not in params and not any(
                        p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
                    ):
                        run_seq = getattr(self.resources, "run_verification_sequence", None)
                except (TypeError, ValueError):
                    pass

        if not callable(run_seq):
            last_res: VerifyResult | None = None
            first_host = ""
            ran_local = False
            for idx, (cid, cmd) in enumerate(cmd_pairs, 1):
                if attempt.cancelled() or self._is_executor_aborted():
                    return VerifyResult(
                        cid,
                        cmd,
                        attempt.sha,
                        "error",
                        output_tail="verification aborted",
                        failure_domain="aborted",
                    )
                step_opts: dict[str, Any] = {
                    "check_id": cid,
                    "deadline": deadline,
                    "targeted": targeted,
                    "use_cache": False,
                    "log_dir": log_dir,
                    "clean_untracked": clean_untracked if idx == 1 else False,
                    "preserve_build_outputs": preserve_build_outputs if idx == 1 else True,
                    "force_local": force_local or ran_local,
                }
                if idx > 1 and first_host and first_host.lower() != "local":
                    step_opts["prefer_host"] = first_host
                last_res = self._verify(attempt, cmd, **step_opts)
                if idx == 1:
                    first_host = str(last_res.host or "").split(",")[0].strip()
                    ran_local = first_host.lower() == "local"
                if not last_res.passed:
                    break
            return last_res or VerifyResult(cmd_pairs[0][0], cmd_pairs[0][1], attempt.sha, "not_run")

        task = attempt.task
        sha = attempt.sha
        seq_commands = [cmd for _, cmd in cmd_pairs]
        seq_ids = [cid for cid, _ in cmd_pairs]
        seq_kwargs: dict[str, Any] = {
            "subject_sha": sha,
            "check_ids": seq_ids,
            "use_cache": False,
            "clean_untracked": clean_untracked,
        }
        if log_dir is not None:
            seq_kwargs["log_dir"] = log_dir
        if preserve_build_outputs:
            seq_kwargs["preserve_build_outputs"] = True
        if force_local:
            seq_kwargs["force_local"] = True
        if self._compute_pool is not None:
            seq_kwargs["compute_pool"] = self._compute_pool
        try:
            accepted = inspect.signature(run_seq).parameters
        except (TypeError, ValueError):
            accepted = None
        if accepted is not None and not any(
            item.kind is inspect.Parameter.VAR_KEYWORD for item in accepted.values()
        ):
            seq_kwargs = {k: v for k, v in seq_kwargs.items() if k in accepted}

        raw_list: list[Any] | None = None
        exc_result: VerifyResult | None = None
        try:
            if deadline is None:
                raw_list = list(run_seq(seq_commands, task.work_dir, **seq_kwargs))
            else:
                raw_list = list(self._before_deadline(deadline, run_seq, seq_commands, task.work_dir, **seq_kwargs))
        except subprocess.TimeoutExpired as exc:
            exc_result = VerifyResult(seq_ids[0], seq_commands[0], sha, "timeout", output_tail=str(exc)[-4000:])
        except TimeoutError as exc:
            if deadline is not None:
                raise
            exc_result = VerifyResult(seq_ids[0], seq_commands[0], sha, "timeout", output_tail=str(exc)[-4000:])
        except Exception as exc:
            exc_result = VerifyResult(seq_ids[0], seq_commands[0], sha, "error", output_tail=str(exc)[-4000:])

        normalized: list[VerifyResult] = []
        if exc_result is not None:
            normalized.append(exc_result)
        elif raw_list:
            for (cid, cmd), raw in zip(cmd_pairs, raw_list):
                status, output = _verify_result(raw)
                if isinstance(raw, VerifyResult):
                    res = replace(raw, check_id=cid, command=cmd, subject_sha=sha, status=status)
                    if raw.subject_sha and raw.subject_sha != sha:
                        res.status, res.output_tail = "error", "Verification returned a different subject SHA"
                else:
                    res = VerifyResult(cid, cmd, sha, status, output_tail=output[-4000:])
                normalized.append(res)
                if not res.passed:
                    break
            if normalized and all(step.passed for step in normalized) and len(normalized) < len(cmd_pairs):
                miss_cid, miss_cmd = cmd_pairs[len(normalized)]
                normalized.append(VerifyResult(
                    miss_cid, miss_cmd, sha, "error",
                    output_tail="Verification sequence terminated before running all commands",
                ))
        else:
            normalized.append(VerifyResult(
                seq_ids[0], seq_commands[0], sha, "error",
                output_tail="Empty verification sequence result",
            ))

        first_failure = next((step for step in normalized if not step.passed), None)
        final = first_failure if first_failure is not None else normalized[-1]
        if attempt.cancelled():
            return final
        if final.passed and self._repo_rules and not targeted:
            try:
                rules = repo_rules.evaluate_repo_rules(
                    self.repo, stage="verify", work_dir=task.work_dir,
                    target_sha=sha, base_sha=self.base_sha, run_id=self.run_id, repo_hint=self.repo,
                )
                failure = "" if rules.passed else "\n".join(dict.fromkeys(
                    [rules.summary, *(defect for item in rules.results for defect in item.defects)]))
            except (OSError, ValueError) as exc:
                failure = f"Repository rules: {exc}"
            if failure:
                final.status = "fail"
                final.output_tail = "\n".join(filter(None, [final.output_tail, failure]))[-4000:]

        for step_res in normalized:
            self.ledger.save_verify_result(self.run_id, task.task_id, task.attempt_id, step_res)
            self._worker_event("verify.finished", attempt, verify=step_res.to_dict(), passed=step_res.passed)
        any_ran = any(step_res.status != "not_run" for step_res in normalized)
        if (final.status != "not_run" or any_ran) and (not targeted or not final.passed):
            attempt.verify_passed = None if final.failure_domain == "remote_env_error" else final.passed
            self._record_attempt_telemetry(
                attempt,
                ok=not attempt.error,
                verify_passed=attempt.verify_passed,
                failure_domain="" if final.passed else final.failure_domain or f"verify_{final.status}",
            )
        return final

    def _cli_usage_for_attempt(self, attempt: _Attempt) -> dict[str, Any]:
        parse_usage = getattr(ledger_module, "parse_cli_usage", None) or ledger_module.parse_cli_usage_from_jsonl
        handle = attempt.handle if isinstance(attempt.handle, Mapping) else {}
        result = attempt.result if isinstance(attempt.result, Mapping) else {}
        logs = (result.get("log_path"), handle.get("log_path"), getattr(attempt, "usage_log_path", ""))
        chunks: list[str] = []
        for log_path in dict.fromkeys(str(path) for path in logs if path):
            try:
                chunks.append(Path(log_path).read_text(encoding="utf-8", errors="replace"))
            except (OSError, ValueError):
                continue
        for key in ("usage_text", "output_tail", "stdout", "output", "log", "jsonl"):
            blob = result.get(key)
            if isinstance(blob, str) and blob.strip():
                chunks.append(blob)
        # The executor can report a full log, its tail and a usage snippet from that same log.
        parsed = parse_usage("")
        for chunk in dict.fromkeys(chunks):
            usage = parse_usage(chunk)
            for key, value in usage.items():
                if value is not None and (parsed.get(key) is None or parsed.get(key) == "absent"):
                    parsed[key] = value
        return {
            "input_tokens": parsed["input_tokens"],
            "output_tokens": parsed["output_tokens"],
            "cache_read_tokens": parsed["cache_read_tokens"],
            "cache_write_tokens": parsed["cache_write_tokens"],
            "cost_usd_micros": parsed["cost_usd_micros"],
            "usage_source": parsed["usage_source"],
            "run_id": self.run_id or "",
        }

    def _attempt_family(self, attempt: _Attempt) -> str:
        """Return the actual launched model family for ``attempt``, falling back to configured slot family."""
        launched = self._attempt_telemetry_meta(attempt).get("model_family", "").strip().lower()
        if launched:
            return "unknown" if launched == "any" else launched
        return self._family(attempt.task.runner)

    def _verdict(self, raw: Any, attempt: _Attempt, verification: VerifyResult, kind: str) -> AuditVerdict:
        task = attempt.task
        raw_family = ""
        raw_payload: dict[str, Any] | None = None
        if isinstance(raw, AuditVerdict):
            raw_family = str(raw.model_family or "").strip().lower()
            raw_payload = raw.to_dict()
        elif isinstance(raw, dict):
            raw_family = str(raw.get("model_family") or "").strip().lower()
            raw_payload = dict(raw)
        launched_family = self._attempt_telemetry_meta(attempt).get("model_family", "").strip().lower()
        actual_family = raw_family or launched_family or self._family(task.runner)
        if actual_family == "any":
            actual_family = "unknown"
        context = dict(
            auditor_runner=task.runner, model_family=actual_family,
            verify_passed=verification.passed, subject_sha=attempt.sha, run_id=self.run_id,
            task_id=task.task_id, attempt_id=task.attempt_id, verify_output_tail=verification.output_tail,
        )

        def _preserved_meta(payload: Mapping[str, Any] | None) -> dict[str, Any]:
            if not isinstance(payload, Mapping):
                return {}
            meta: dict[str, Any] = {}
            if isinstance(payload.get("subscores"), Mapping) and payload.get("subscores"):
                meta["subscores"] = dict(payload["subscores"])
            if isinstance(payload.get("diff_warning"), str) and payload.get("diff_warning"):
                meta["diff_warning"] = payload["diff_warning"]
            if isinstance(payload.get("needs_human_triage"), Mapping):
                meta["needs_human_triage"] = dict(payload["needs_human_triage"])
            if type(payload.get("audit_round")) is int:
                meta["audit_round"] = payload["audit_round"]
            if type(payload.get("non_convergence_streak")) is int:
                meta["non_convergence_streak"] = payload["non_convergence_streak"]
            if isinstance(payload.get("prior_verdict_id"), str) and payload.get("prior_verdict_id"):
                meta["prior_verdict_id"] = payload["prior_verdict_id"]
            if isinstance(payload.get("incremental_from"), str) and payload.get("incremental_from"):
                meta["incremental_from"] = payload["incremental_from"]
            return meta

        reported_sha = raw_payload.get("subject_sha") if isinstance(raw_payload, dict) else None
        if reported_sha and reported_sha != attempt.sha:
            return AuditVerdict(
                False,
                summary="Auditor returned a different subject SHA",
                decision="inconclusive",
                kind=kind,
                diff_warning=str(raw_payload.get("diff_warning") or "") if isinstance(raw_payload, Mapping) else "",
                **context,
            )
        if isinstance(raw_payload, dict) and raw_payload.get("decision") == "inconclusive" and raw_payload.get("passed") is False:
            return AuditVerdict(
                False,
                summary=str(raw_payload.get("summary") or "Audit was inconclusive"),
                decision="inconclusive",
                defects=_strings(raw_payload.get("defects")),
                kind=kind,
                **_preserved_meta(raw_payload),
                **context,
            )
        if isinstance(raw_payload, dict):
            payload_for_parse = dict(raw_payload)
            if any(payload_for_parse.get(key) for key in ("blocking_defects", "blocking_p0", "advisory_defects", "advisory_p1")):
                blocking_raw, advisory_raw = classify_audit_defects(
                    _strings(payload_for_parse.get("defects")),
                    raw_payload=payload_for_parse,
                    demote_adversarial_env=False,
                )
                # AuditVerdict stores a flat list; retain explicit severity across strict parsing.
                payload_for_parse["defects"] = [
                    item if _BLOCKING_DEFECT_RE.search(item) else f"[P0] {item}"
                    for item in blocking_raw
                ] + [
                    item if _ADVISORY_DEFECT_RE.search(item) else f"[P1] {item}"
                    for item in advisory_raw
                ]
                for key in ("blocking_defects", "blocking_p0", "advisory_defects", "advisory_p1"):
                    payload_for_parse.pop(key, None)
            if payload_for_parse.get("decision") in ("pass", "fail"):
                payload_for_parse["decision"] = payload_for_parse["decision"] == "pass"
            try:
                raw_text = json.dumps(payload_for_parse, ensure_ascii=False, allow_nan=False)
            except (ValueError, TypeError):
                raw_text = ""
        else:
            raw_text = raw if isinstance(raw, str) else ""
        # Preserve the model decision when no hard check ran. Selection still requires a hard pass.
        effective_verify_ok = verification.passed or verification.status == "not_run"
        parse_context = {**context, "verify_passed": effective_verify_ok}
        parsed = parse_strict_verdict_json(raw_text, **parse_context)
        if parsed.decision == "inconclusive":
            preserve_warning = (
                not parsed.diff_warning
                and isinstance(raw_payload, Mapping)
                and isinstance(raw_payload.get("diff_warning"), str)
                and bool(raw_payload.get("diff_warning"))
            )
            return replace(
                parsed,
                verify_passed=verification.passed,
                kind=kind,
                **({"diff_warning": raw_payload["diff_warning"]} if preserve_warning else {}),
            )

        if kind == "qa":
            return replace(parsed, verify_passed=verification.passed, kind=kind)

        blocking, advisory = classify_audit_defects(parsed.defects, demote_adversarial_env=False)
        blocking, demoted_count = _demote_adversarial_defects(blocking, advisory)
        severity_gate = bool(self.spec.qa_policy.severity_gate)
        decision = parsed.decision
        defect_list = list(parsed.defects)
        summary = parsed.summary
        meta_for_infra = raw_payload if isinstance(raw_payload, Mapping) else {"summary": parsed.summary}
        is_infra = _is_infra_or_timeout_result(meta_for_infra)
        base_summary = "" if summary.strip().lower() in ("audit decision: pass", "audit decision: fail") else summary
        if decision == "pass" and blocking:
            decision = "fail"
            defect_list = list(blocking)
            if summary.strip().lower() in ("audit passed", "audit decision: pass"):
                summary = f"Audit blocked by {len(blocking)} blocking defect(s)"
        elif (
            severity_gate
            and decision == "fail"
            and effective_verify_ok
            and advisory
            and not blocking
            and not is_infra
        ):
            decision = "pass"
            defect_list = []
            summary = _format_advisory_summary(base_summary, advisory, promoted=True)
        elif decision == "pass" and advisory:
            defect_list = list(blocking)
            summary = _format_advisory_summary(base_summary, advisory, promoted=False)
        elif decision == "fail" and severity_gate and (blocking or advisory) and effective_verify_ok:
            defect_list = list(blocking)
        elif decision == "fail" and not defect_list and blocking:
            defect_list = list(blocking)
        raw_score = parsed.score
        score = raw_score
        if demoted_count and type(raw_score) in (int, float) and -math.inf < raw_score < math.inf:
            deduction = min(0.10, 0.03 * demoted_count)
            if decision == "pass":
                adjusted = min(raw_score, max(0.70, raw_score - deduction))
            else:
                adjusted = max(0.0, raw_score - deduction)
            score = round(adjusted, 4)
        # Candidate ranking and speculative early selection use the finding count.
        return replace(
            parsed,
            passed=decision == "pass",
            decision=decision,
            summary=summary,
            defects=advisory if kind == "candidate" and decision == "pass" else defect_list,
            score=score,
            verify_passed=verification.passed,
            kind=kind,
        )

    def _submit_audit(
        self,
        attempt: _Attempt,
        verification: VerifyResult,
        raw: Any,
        kind: str,
        *,
        exclude_families: set[str] | tuple[str, ...] = (),
        primary_family: str = "",
    ) -> tuple[AuditVerdict, Path]:
        verdict = self._verdict(raw, attempt, verification, kind)
        excluded = {str(f).strip().lower() for f in exclude_families if str(f).strip().lower() not in ("", "unknown", "any", "mock")}
        prim_fam = str(primary_family or "").strip().lower()
        if verdict.passed and prim_fam in ("unknown", "any"):
            verdict = replace(
                verdict,
                passed=False,
                decision="inconclusive",
                summary=f"Cannot verify heterogeneous audit when primary family is unknown (auditor '{verdict.auditor_runner}')",
            )
        elif excluded and verdict.passed:
            actual_fam = str(verdict.model_family or "").strip().lower()
            if actual_fam in excluded or actual_fam in ("", "unknown", "any"):
                verdict = replace(
                    verdict,
                    passed=False,
                    decision="inconclusive",
                    summary=(
                        f"Auditor '{verdict.auditor_runner}' resolved to non-heterogeneous family "
                        f"'{actual_fam or 'unknown'}' (excluded: {', '.join(sorted(excluded))})"
                    ),
                )
        path, verdict = self.memory.submit_verdict(verdict)
        if kind != "qa":
            self._worker_event(
                "audit_result", attempt, audit=verdict.to_dict(), verdict_path=str(path),
                kind=kind, decision=verdict.decision, passed=verdict.passed, verify_passed=verdict.verify_passed,
                summary=verdict.summary, defects=verdict.defects, auditor_runner=verdict.auditor_runner,
            )
        return verdict, path

    def _review_workspace(
        self, work_dir: str, sha: str, root: str, *, symlink_node_modules: bool = False,
        hydrate: bool | None = None, hydration_mode: str | None = None,
    ) -> str:
        if not _is_repository(work_dir):
            return work_dir
        path = str(Path(root) / "subject")
        cloned = _git(root, "clone", "--quiet", "--shared", "--no-checkout", "--", self.repo, path)
        if cloned.returncode:
            raise RuntimeError(cloned.stderr.strip() or "Could not create read-only review workspace")
        pinned = _git(path, "switch", "--detach", "--quiet", sha)
        if pinned.returncode:
            raise RuntimeError(pinned.stderr.strip() or f"Could not pin audit subject {sha}")
        should_hydrate = hydrate if hydrate is not None else symlink_node_modules
        if should_hydrate:
            hydrate_workspace(
                work_dir, Path(path), repo_root=self.repo,
                policy=resolve_hydration_policy(self.repo, mode=hydration_mode),
            )
        return path

    def _headless_audit(
        self, attempt: _Attempt, *, depth: str,
        audit_scope: Mapping[str, Any] | None = None, incremental_base_sha: str = "",
        prior_defects: list[str] | None = None, qa_round: int = 1,
    ) -> Any:
        try:
            audit_kwargs: dict[str, Any] = {
                "depth": depth, "subject_sha": attempt.sha,
                "criteria": list((audit_scope.get("required_checks") or ()) if audit_scope else self.spec.criteria),
                "readonly": True,
            }
            optional = {
                "audit_scope": audit_scope, "incremental_base_sha": incremental_base_sha,
                "prior_defects": prior_defects, "qa_round": qa_round,
            }
            if attempt.cancel_requested is not None:
                optional["cancel_event"] = attempt.cancel_requested
            audit_kwargs.update(self._supported_kwargs(self.executor.run_audit, optional))
            raw = self.executor.run_audit(
                attempt.task.work_dir, attempt.task.runner, **audit_kwargs,
            )
            usage_blob = (
                raw.get("usage_text")
                if isinstance(raw, dict)
                else getattr(raw, "_usage_text", None)
            )
            if isinstance(usage_blob, str) and usage_blob.strip():
                base_result = dict(attempt.result) if isinstance(attempt.result, Mapping) else {}
                base_result["usage_text"] = usage_blob
                attempt.result = base_result
            meta = None
            if isinstance(raw, dict) and isinstance(raw.get("telemetry_meta"), dict):
                meta = raw["telemetry_meta"]
            elif isinstance(getattr(raw, "_telemetry_meta", None), dict):
                meta = getattr(raw, "_telemetry_meta")
            if meta:
                attempt.telemetry_meta = {str(k): str(v or "") for k, v in meta.items()}
            elif isinstance(raw, AuditVerdict) and str(raw.model_family or "").strip():
                fam = str(raw.model_family).strip().lower()
                attempt.telemetry_meta = {
                    **attempt.telemetry_meta,
                    "model_family": "unknown" if fam == "any" else fam,
                }
            return raw
        except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
            from .executor import HerdrFleetWorkerExecutor

            summary = str(exc)
            payload: dict[str, Any] = {"passed": False, "decision": "inconclusive", "summary": summary}
            if HerdrFleetWorkerExecutor._detect_audit_quota(summary, ""):
                payload["failure_domain"] = "quota_exhausted"
            return payload

    def _run_audit(
        self, source: _Attempt, runner: str, *, kind: str, mode: str,
        verification: VerifyResult | None = None, depth: str = "strict",
        exclude_families: set[str] | tuple[str, ...] = (),
        audit_scope: Mapping[str, Any] | None = None, incremental_base_sha: str = "",
        prior_defects: list[str] | None = None, qa_round: int = 1,
    ) -> tuple[AuditVerdict, Path]:
        if source.cancelled():
            raise CancelledError()
        with TemporaryDirectory(prefix="hflow-audit-") as root:
            work_dir = self._review_workspace(
                source.task.work_dir, source.sha, root,
                hydrate=bool(verification is None and self.spec.verify_command),
            )
            if source.cancelled():
                raise CancelledError()
            def prepare_auditor(slot: str) -> _Attempt:
                prepared = self._prepare(
                    f"{source.task.name}-{kind}", slot, mode=mode, base_sha=source.sha, work_dir=work_dir,
                    task_id=source.task.task_id, role="auditor", readonly=True, objective="独立核实指定快照是否满足验收标准。",
                    audit_scope=audit_scope,
                )
                prepared.sha = source.sha
                prepared.cancel_requested = source.cancel_requested
                return prepared

            def review(auditor: _Attempt) -> Any:
                return self._headless_audit(
                    auditor, depth=depth, audit_scope=audit_scope, incremental_base_sha=incremental_base_sha,
                    prior_defects=prior_defects, qa_round=qa_round,
                )

            attempt = prepare_auditor(runner)
            attempt_status = "completed"
            attempt_error = ""
            try:
                if verification is None:
                    verification = self._verify(attempt, self.spec.verify_command)
                if source.cancelled():
                    raise CancelledError()
                if verification.failure_domain == "remote_env_error":
                    source.verification = verification
                    attempt_status, attempt_error = "failed", _remote_verify_message(verification)
                    return self._submit_audit(
                        attempt, verification,
                        {"passed": False, "decision": "inconclusive", "summary": attempt_error}, kind,
                    )
                raw = review(attempt)
                failover_round = 0
                max_failovers = max(0, int(self.spec.qa_policy.max_quota_failovers))
                tried_runners: set[str] = {_runner_id(runner)}
                tried_buckets: set[str] = set()
                reviewers_pool = self._failover_reviewers()
                src_family = self._attempt_family(source)
                if exclude_families:
                    excluded = {f for f in exclude_families if f and f not in ("unknown", "mock")}
                else:
                    excluded = {src_family} if src_family and src_family not in ("", "unknown", "mock") else set()
                while True:
                    if source.cancelled():
                        raise CancelledError()
                    quota_reason = self._quota_failure_reason(raw)
                    if not quota_reason:
                        break
                    launched_meta = self._attempt_telemetry_meta(attempt)
                    self._record_quota_exhaustion(
                        attempt.task.runner, quota_reason, host_id="local", telemetry_meta=launched_meta,
                    )
                    if not self.spec.qa_policy.enable_quota_failover or failover_round >= max_failovers:
                        attempt_status = "failed"
                        attempt_error = quota_reason
                        break
                    from_runner = attempt.task.runner
                    from_bucket = (
                        launched_meta.get("quota_bucket", "").strip()
                        or resources_module.runner_quota_bucket(from_runner, self._profiles)
                    )
                    if from_bucket and not resources_module.is_model_capacity_error(quota_reason):
                        tried_buckets.add(from_bucket)
                    tried_runners.add(_runner_id(from_runner))
                    replacement_runner = self._pick_failover_runner(
                        from_runner,
                        reviewers_pool,
                        tried_runners=tried_runners,
                        tried_buckets=tried_buckets,
                        failed_bucket=from_bucket,
                        exclude_families=excluded,
                        require_readonly=True,
                        allow_same_bucket_fallback=True,
                        require_known_family=True,
                    )
                    if not replacement_runner:
                        attempt_status = "failed"
                        attempt_error = quota_reason
                        break
                    self.ledger.update_attempt(
                        attempt.task.attempt_id, status="failed", subject_sha=attempt.sha, error=quota_reason,
                    )
                    failover_round += 1
                    tried_runners.add(_runner_id(replacement_runner))
                    old_attempt = attempt
                    attempt = prepare_auditor(replacement_runner)
                    self._emit_failover(
                        task_id=source.task.task_id,
                        task_name=old_attempt.task.name,
                        from_runner=from_runner,
                        to_runner=replacement_runner,
                        from_attempt_id=old_attempt.task.attempt_id,
                        to_attempt_id=attempt.task.attempt_id,
                        error_excerpt=quota_reason,
                        failover_round=failover_round,
                        max_failovers=max_failovers,
                        from_bucket=from_bucket,
                    )
                    if source.cancelled():
                        raise CancelledError()
                    raw = review(attempt)
                with source.cleanup_lock if source.cancel_requested is not None else nullcontext():
                    if source.cancelled():
                        raise CancelledError()
                    return self._submit_audit(
                        attempt, verification, raw, kind,
                        exclude_families=excluded,
                        primary_family="" if exclude_families else src_family,
                    )
            except CancelledError:
                attempt_status, attempt_error = "cancelled", "speculative_source_cancelled"
                raise
            finally:
                self.ledger.update_attempt(
                    attempt.task.attempt_id, status=attempt_status, subject_sha=attempt.sha, error=attempt_error,
                )

    def _run_audit_only(self, reviewers: list[str], primary: str) -> dict[str, Any]:
        mainline = self._mainline()
        prior_verdict = self._resolve_prior_verdict()
        incremental_base_sha = (
            self.spec.incremental_from
            or (prior_verdict.subject_sha if prior_verdict is not None else "")
            or ""
        ).strip()
        prior_defects: list[str] = []
        if prior_verdict is not None:
            prior_blocking_items, _ = classify_audit_defects(prior_verdict.defects)
            prior_defects = prior_blocking_items or list(prior_verdict.defects)
        incremental_enabled = bool(incremental_base_sha or prior_verdict is not None)
        qa_round = (
            max(2, (prior_verdict.audit_round + 1) if prior_verdict is not None else 2)
            if incremental_enabled
            else 1
        )
        audit_runner = self._different_runner(
            mainline.auditor_runner if mainline else primary, reviewers, family=mainline.model_family if mainline else "",
        )
        source = _Attempt(WorkerTask("audit", primary, self.repo, task_id=self.spec.task_id), sha=self.base_sha)
        exclude_families = (
            {mainline.model_family or self._family(mainline.auditor_runner)}
            if mainline is not None
            else {self._family(primary)}
        )
        verdict, path = self._run_audit(
            source, audit_runner, kind="independent_audit", mode="audit", exclude_families=exclude_families,
            incremental_base_sha=incremental_base_sha, prior_defects=prior_defects, qa_round=qa_round,
        )
        if (
            prior_verdict is not None
            and not prior_verdict.passed
            and prior_verdict.decision != "inconclusive"
            and not verdict.passed
            and verdict.decision != "inconclusive"
        ):
            cur_score = verdict.score if type(verdict.score) in (int, float) and math.isfinite(verdict.score) else None
            prev_score = (
                prior_verdict.score
                if type(prior_verdict.score) in (int, float) and math.isfinite(prior_verdict.score)
                else None
            )
            score_improved = (
                cur_score is not None
                and prev_score is not None
                and cur_score >= prev_score + self.spec.qa_policy.plateau_delta
            )
            cur_blocking, cur_advisory = classify_audit_defects(verdict.defects)
            prior_blocking, _ = classify_audit_defects(prior_verdict.defects)
            defects_reduced = len(cur_blocking) < len(prior_blocking)
            non_convergence_streak = (
                (prior_verdict.non_convergence_streak + 1)
                if (not score_improved and not defects_reduced)
                else 0
            )
            raw_threshold = self.spec.qa_policy.non_convergence_abort_rounds
            threshold = (
                raw_threshold
                if isinstance(raw_threshold, int) and not isinstance(raw_threshold, bool) and raw_threshold > 0
                else DEFAULT_NON_CONVERGENCE_ABORT_ROUNDS
            )
            if (
                non_convergence_streak >= threshold
                or (prior_verdict.needs_human_triage and not score_improved and not defects_reduced)
            ):
                triage = build_needs_human_triage(
                    reason=f"audit_non_convergence: {non_convergence_streak} consecutive non-converging audit rounds",
                    round_idx=qa_round,
                    consecutive_non_converging=non_convergence_streak,
                    blocking_defects=cur_blocking or verdict.defects,
                    advisory_defects=cur_advisory,
                    prior_verdict_id=prior_verdict.verdict_id,
                    subject_sha=verdict.subject_sha or source.sha,
                    incremental_from=incremental_base_sha,
                    score=cur_score,
                    prior_score=prev_score,
                )
            else:
                triage = None
            verdict = replace(
                verdict,
                audit_round=qa_round,
                non_convergence_streak=non_convergence_streak,
                prior_verdict_id=prior_verdict.verdict_id,
                incremental_from=incremental_base_sha,
                needs_human_triage=triage,
            )
            if self.ledger is not None:
                path = self.ledger.save_verdict(verdict)
        elif incremental_enabled:
            verdict = replace(
                verdict,
                audit_round=qa_round,
                prior_verdict_id=prior_verdict.verdict_id if prior_verdict is not None else "",
                incremental_from=incremental_base_sha,
            )
            if self.ledger is not None:
                path = self.ledger.save_verdict(verdict)
        comparison = None
        if mainline is not None:
            comparison = compare_verdicts(mainline, verdict).to_dict()
            self._event("verdict.compared", **comparison)
        passed = verdict.passed and verdict.verify_passed
        result = {
            "ok": passed, "passed": passed, "audit": verdict.to_dict(), "comparison": comparison,
            "verdict_path": str(path), "subject_sha": source.sha,
        }
        if verdict.needs_human_triage is not None:
            result["needs_human_triage"] = verdict.needs_human_triage
        if verdict.diff_warning:
            result["diff_warning"] = verdict.diff_warning
        if incremental_enabled:
            result["incremental"] = {
                "enabled": True,
                "incremental_from": incremental_base_sha,
                "prior_verdict_id": prior_verdict.verdict_id if prior_verdict is not None else "",
                "qa_round": qa_round,
                "non_convergence_streak": verdict.non_convergence_streak,
            }
        if source.verification is not None:
            return {**result, **_remote_verify_failure(source.verification)}
        policy = self.spec.ui_verify
        if passed and (policy.has_capture_target() or policy.effective_mode() == "always"):
            ui_payload = self._ui_verify_once(source)
            if ui_payload is not None:
                result["ui_verify"] = ui_payload
                result["subject_sha"] = source.sha
                confirm_blocked = _ui_payload_has_koto_confirm_block(ui_payload)
                if (ui_payload.get("blocked") or confirm_blocked) and (confirm_blocked or policy.on_fail != "warn"):
                    reason = (
                        "ui_verify_failed"
                        if confirm_blocked
                        else (ui_payload.get("failure_domain") or "ui_verify_failed")
                    )
                    result.update(ok=False, passed=False, reason=reason)
                    if reason == "remote_env_error":
                        result.update(failure_domain=reason, verification=ui_payload["verification"])
        return result

    def _closeout_workspace(self, attempt: _Attempt) -> _Attempt:
        task = attempt.task
        if not _is_repository(task.work_dir):
            return attempt
        head = _git(task.work_dir, "rev-parse", "HEAD").stdout.strip()
        status = _git(task.work_dir, "status", "--porcelain=v1", "--untracked-files=all")
        if status.returncode:
            raise RuntimeError(status.stderr.strip() or "Cannot check verified workspace")
        if head == attempt.sha and not status.stdout.strip():
            return attempt
        # QA can generate files. Close out a clean worktree at the exact verified snapshot.
        directory, branch = self._worktree("verified", attempt.sha, task.work_dir)
        return replace(attempt, task=replace(task, work_dir=directory, branch=branch))

    def _emit_ui_verify(self, attempt: _Attempt, result: Any) -> None:
        subject = str(getattr(result, "subject_sha", "") or attempt.sha or "")
        payload = {
            "status": getattr(result, "status", ""),
            "decision": getattr(result, "decision", ""),
            "blocked": bool(getattr(result, "blocked", False)),
            "reason": str(getattr(result, "reason", "") or ""),
            "p0_count": int(getattr(result, "p0_count", 0) or 0),
            "p1_count": int(getattr(result, "p1_count", 0) or 0),
            "manifest_id": str(getattr(result, "manifest_id", "") or ""),
            "verdict_id": str(getattr(result, "verdict_id", "") or ""),
            "subject_sha": subject,
        }
        self._event(
            "ui_verify.finished",
            task_id=attempt.task.task_id or self.spec.task_id,
            attempt_id=attempt.task.attempt_id,
            **payload,
        )
        self._event(
            "ui_verify_result",
            task_id=attempt.task.task_id or self.spec.task_id,
            attempt_id=attempt.task.attempt_id,
            **payload,
        )

    def _invoke_ui_verify(self, attempt: _Attempt, spec: ExecutionSpec | None = None) -> Any:
        active_spec = spec or self.spec
        ui_criteria = list(getattr(active_spec.ui_verify, "acceptance_criteria", None) or [])
        spec_criteria = list(getattr(active_spec, "criteria", None) or [])
        if not ui_criteria and spec_criteria:
            active_spec = replace(
                active_spec,
                ui_verify=replace(active_spec.ui_verify, acceptance_criteria=list(spec_criteria)),
            )
        run_dir = None
        if self.ledger is not None and self.run_id:
            run_dir = self.ledger.run_dir(self.run_id)
        return ui_verify.run_ui_verification(
            active_spec,
            work_dir=attempt.task.work_dir,
            run_dir=run_dir,
            base_sha=self.base_sha,
            subject_sha=attempt.sha,
            role=attempt.task.role,
            memory=self.memory,
            ledger=self.ledger,
            run_id=self.run_id,
            task_id=attempt.task.task_id or self.spec.task_id,
            attempt_id=attempt.task.attempt_id,
            resources=self.resources,
            compute_pool=self._compute_pool,
        )

    def _dispatch_ui_fix_once(self, attempt: _Attempt, defects: list[str], feedback: str) -> bool:
        """One targeted worker fix. Does not escalate and does not loop."""
        current = int(attempt.task.round_idx or 0)
        previous_handle = attempt.handle if attempt.handle is not None else attempt.fix_handle
        if isinstance(previous_handle, dict):
            try:
                current = max(current, int(previous_handle.get("round") or 0))
            except (TypeError, ValueError):
                pass
        round_idx = current + 1
        attempt.task.round_idx = round_idx
        attempt.task.defects = list(defects)
        attempt.task.feedback_text = feedback
        if previous_handle is not None and callable(getattr(self.executor, "send_fix", None)):
            self._run_worker(attempt, fix=(round_idx, list(defects), feedback))
            return not attempt.error and not self._is_executor_aborted()
        if not callable(getattr(self.executor, "spawn_worker", None)):
            return False
        task = attempt.task
        spawned = self._prepare(
            f"{task.name}-ui-fix", task.runner, mode=self.mode or self.spec.formation or "solo",
            base_sha=attempt.sha or task.base_sha or self.base_sha,
            work_dir=task.work_dir, branch=task.branch, paths=task.paths,
            task_id=task.task_id or self.spec.task_id, role=task.role or "worker",
            objective=f"{self.spec.title}\n\n修复 UI 验证 P0：\n{feedback}",
        )
        spawned.task.round_idx = round_idx
        spawned.task.defects = list(defects)
        spawned.task.feedback_text = feedback
        spawned = self._run_worker_with_failover(
            spawned, pool=self._failover_pool(), mode=self.mode or self.spec.formation or "solo",
        )
        attempt.handle = spawned.handle
        attempt.fix_handle = spawned.fix_handle
        attempt.result = spawned.result
        attempt.sha = spawned.sha or attempt.sha
        attempt.error = spawned.error
        attempt.task = spawned.task
        return not attempt.error

    def _ui_verify_once(self, attempt: _Attempt) -> dict[str, Any] | None:
        """Post-QA UI verification. `not_run` is silent. `on_fail=once` repairs at most once."""
        result = self._invoke_ui_verify(attempt)
        if getattr(result, "status", "not_run") == "not_run":
            return None
        self._emit_ui_verify(attempt, result)
        policy = self.spec.ui_verify
        unit_failed = False
        unit_infra = None
        has_p0_failure = (
            getattr(result, "decision", "") == "fail"
            and bool(getattr(result, "blocking_p0", None))
        )
        if bool(getattr(result, "blocked", False)) and policy.on_fail == "once" and has_p0_failure:
            defects, feedback = _blocking_p0_feedback(result)
            feedback = _enrich_ui_fix_feedback(result, feedback)
            fixed = self._dispatch_ui_fix_once(attempt, defects, feedback)
            if fixed and str(self.spec.verify_command or "").strip():
                verified = self._verify(attempt, self.spec.verify_command, check_id="ui_recheck")
                unit_failed = verified.status not in ("pass", "not_run")
                if verified.failure_domain == "remote_env_error":
                    unit_infra = verified
            if fixed and not unit_failed:
                recheck_spec = replace(self.spec, ui_verify=replace(policy, on_fail="block"))
                recheck = self._invoke_ui_verify(attempt, recheck_spec)
                if getattr(recheck, "status", "not_run") != "not_run":
                    self._emit_ui_verify(attempt, recheck)
                    result = recheck
        if getattr(result, "status", "not_run") == "not_run":
            return None
        data = result.to_dict()
        if unit_failed:
            data["blocked"] = True
            data["status"] = "fail"
            data["decision"] = "fail"
            data["reason"] = data.get("reason") or "unit_verify_failed"
        if unit_infra is not None:
            data.update(reason="remote_env_error", failure_domain="remote_env_error", verification=unit_infra.to_dict())
        return data

    def _qa_closeout(
        self,
        attempt: _Attempt,
        reviewers: list[str],
        *,
        included_tasks: list[str] | None = None,
        context: dict[str, Any] | None = None,
        exclude_families: set[str] | tuple[str, ...] = (),
        require_known_family: bool = False,
    ) -> dict[str, Any]:
        context = dict(context or {})
        active = attempt
        verification = VerifyResult("qa", "", active.sha, "not_run")
        previous_verification = None
        qa_spec = replace(self.spec, formation=self.mode)
        max_failovers = max(0, int(self.spec.qa_policy.max_quota_failovers))
        qa_failovers = max(0, int(attempt.failover_count))
        qa_escalations = []
        qa_exclude = {f for f in exclude_families if f and f not in ("", "unknown", "mock")}
        qa_require_known = bool(require_known_family) or (not self.spec.qa_policy.skip_audit)

        def verify(command: str, _work_dir: str, **verify_kwargs: Any) -> VerifyResult:
            nonlocal verification, previous_verification
            verification = self._verify(
                active, command, check_id="qa", previous=previous_verification,
                use_cache=bool(verify_kwargs.get("use_cache", True)),
                log_dir=verify_kwargs.get("evidence_dir") or verify_kwargs.get("log_dir"),
            )
            previous_verification = None
            return verification

        def stop_on_infrastructure_failure(payload: dict[str, Any]) -> None:
            if verification.failure_domain == "remote_env_error":
                raise _RemoteVerificationStopped(payload["round"])

        def audit(
            _work_dir: str, _runner: str, *, depth: str, incremental_base_sha: str = "",
            prior_defects: list[str] | None = None, qa_round: int = 1,
        ) -> AuditVerdict:
            active_fam = self._attempt_family(active)
            runner = self._different_runner(active.task.runner, reviewers, family=active_fam)
            audit_verification = (
                VerifyResult("qa", "", active.sha, "not_run")
                if (self._is_turbo() and self._turbo_cfg().get("parallel_qa", True))
                else verification
            )
            if not runner:
                return AuditVerdict(
                    False, audit_verification.passed, "", "QA requires an available auditor from a different model family",
                    decision="inconclusive", subject_sha=active.sha,
                )
            qa_audit_exclude = {active_fam} if active_fam and active_fam not in ("", "unknown", "mock") else set()
            return self._run_audit(
                active, runner, kind="qa", mode=self.mode, verification=audit_verification, depth=depth,
                exclude_families=qa_audit_exclude,
                incremental_base_sha=incremental_base_sha, prior_defects=prior_defects, qa_round=qa_round,
            )[0]

        def fix(round_idx: int, defects: list[str], feedback: str, runner: str) -> dict[str, Any]:
            nonlocal active, verification, previous_verification, qa_failovers
            feedback = _fail_first_feedback(feedback, verification)
            previous_verification = verification
            pool = self._failover_pool()
            with self._failover_lock:
                exhausted = set(self._exhausted_runners)
            swapped_from = ""
            can_send_fix = active.handle is not None or active.fix_handle is not None
            if _runner_id(runner) in exhausted:
                if can_send_fix and _runner_id(active.task.runner) not in exhausted:
                    runner = active.task.runner
                elif self.spec.qa_policy.enable_quota_failover and qa_failovers < max_failovers:
                    replacement = self._pick_failover_runner(
                        runner,
                        pool,
                        tried_runners={_runner_id(runner)},
                        tried_buckets=set(),
                        exclude_families=qa_exclude,
                        require_known_family=qa_require_known,
                    )
                    if replacement:
                        swapped_from = runner
                        runner = replacement
                    else:
                        verification = VerifyResult("qa", "", active.sha, "not_run")
                        return {
                            "ok": False,
                            "status": "QUOTA_EXHAUSTED",
                            "failure_domain": "quota_exhausted",
                            "error": active.error or f"Runner '{runner}' exhausted quota and no replacement is available",
                        }
                else:
                    verification = VerifyResult("qa", "", active.sha, "not_run")
                    return {
                        "ok": False,
                        "status": "QUOTA_EXHAUSTED",
                        "failure_domain": "quota_exhausted",
                        "error": active.error or f"Runner '{runner}' exhausted quota and failover limit reached",
                    }
            if not can_send_fix or runner != active.task.runner:
                task = active.task
                old_attempt_id = task.attempt_id
                old_name = task.name
                active = self._prepare(
                    f"{task.name}-fix-{round_idx}", runner, mode=self.mode, base_sha=active.sha,
                    work_dir=task.work_dir, branch=task.branch, paths=task.paths, task_id=task.task_id,
                    role="qa_fix", checks=[], objective=f"{self.spec.title}\n\n修复 QA 发现的问题：\n{feedback}",
                )
                if swapped_from:
                    qa_failovers += 1
                    self._emit_failover(
                        task_id=task.task_id,
                        task_name=old_name,
                        from_runner=swapped_from,
                        to_runner=runner,
                        from_attempt_id=old_attempt_id,
                        to_attempt_id=active.task.attempt_id,
                        error_excerpt="quota_exhausted",
                        failover_round=qa_failovers,
                        max_failovers=max_failovers,
                    )
                active.task.round_idx, active.task.defects, active.task.feedback_text = round_idx, defects, feedback
                active = self._run_worker_with_failover(
                    active,
                    pool=pool,
                    mode=self.mode,
                    initial_failover_round=qa_failovers,
                    exclude_families=qa_exclude,
                    require_known_family=qa_require_known,
                )
                qa_failovers = max(qa_failovers, active.failover_count)
            else:
                self._run_worker(active, fix=(round_idx, defects, feedback), preserve_worktree_on_quota=True)
                quota_reason = self._quota_failure_reason(active) if active.error else None
                if quota_reason:
                    host_id = (active.task.node.id or active.task.node.host_alias) if active.task.node else "local"
                    launched_meta = self._attempt_telemetry_meta(active)
                    self._record_quota_exhaustion(
                        active.task.runner, quota_reason, host_id=host_id, telemetry_meta=launched_meta,
                    )
                    redacted_reason = self._redact_quota_excerpt(quota_reason)
                    if active.teardown_failed:
                        active.error = (
                            f"Runner '{active.task.runner}' exhausted quota ({redacted_reason}), "
                            "and old worker teardown failed; aborting replacement to prevent concurrent writes"
                        )
                    elif self.spec.qa_policy.enable_quota_failover and qa_failovers < max_failovers:
                        from_runner = active.task.runner
                        from_bucket = (
                            launched_meta.get("quota_bucket", "").strip()
                            or resources_module.runner_quota_bucket(from_runner, self._profiles)
                        )
                        tried_buckets = (
                            {from_bucket}
                            if (from_bucket and not resources_module.is_model_capacity_error(quota_reason))
                            else set()
                        )
                        replacement_runner = self._pick_failover_runner(
                            from_runner,
                            pool,
                            tried_runners={_runner_id(from_runner)},
                            tried_buckets=tried_buckets,
                            failed_bucket=from_bucket,
                            exclude_families=qa_exclude,
                            allow_same_bucket_fallback=True,
                            require_known_family=qa_require_known,
                        )
                        if replacement_runner:
                            qa_failovers += 1
                            task = active.task
                            base_obj = f"{self.spec.title}\n\n修复 QA 发现的问题：\n{feedback}"
                            handoff = self._failover_handoff_note(from_runner, quota_reason, qa_failovers)
                            replacement = self._prepare(
                                f"{task.name}-fix-{round_idx}",
                                replacement_runner,
                                mode=self.mode,
                                base_sha=active.sha,
                                work_dir=task.work_dir,
                                branch=task.branch,
                                paths=list(task.paths),
                                task_id=task.task_id,
                                role="qa_fix",
                                checks=[],
                                objective=f"{handoff}\n\n{base_obj}",
                            )
                            replacement.objective = base_obj
                            replacement.failover_count = qa_failovers
                            replacement.task.round_idx = round_idx
                            replacement.task.defects = list(defects)
                            replacement.task.feedback_text = feedback
                            self._emit_failover(
                                task_id=task.task_id,
                                task_name=task.name,
                                from_runner=from_runner,
                                to_runner=replacement_runner,
                                from_attempt_id=task.attempt_id,
                                to_attempt_id=replacement.task.attempt_id,
                                error_excerpt=quota_reason,
                                failover_round=qa_failovers,
                                max_failovers=max_failovers,
                                from_bucket=from_bucket,
                            )
                            active = self._run_worker_with_failover(
                                replacement,
                                pool=pool,
                                mode=self.mode,
                                initial_failover_round=qa_failovers,
                                tried_runners={_runner_id(from_runner), _runner_id(replacement_runner)},
                                tried_buckets=tried_buckets,
                                exclude_families=qa_exclude,
                                require_known_family=qa_require_known,
                            )
                            qa_failovers = max(qa_failovers, active.failover_count)
                        else:
                            active.error = (
                                f"Runner '{from_runner}' exhausted quota ({redacted_reason}) "
                                "and no healthy replacement runner is available"
                            )
            verification = VerifyResult("qa", "", active.sha, "not_run")
            if active.teardown_failed and not self._quota_failure_reason(active):
                raise RuntimeError(active.error)
            if active.error and not self._quota_failure_reason(active):
                return {"ok": False, "error": active.error}
            return active.result

        def escalate(action: dict[str, Any]) -> dict[str, Any]:
            nonlocal qa_failovers
            self._event("escalation.triggered", **action)
            next_runner = str(action.get("next_runner") or "").strip()
            destination = next_runner or action.get("next_mode") or ""
            qa_escalations.append(f"Round {action['round']}: {action['reason']} → {destination}")
            with self._failover_lock:
                exhausted = set(self._exhausted_runners)
            primary_used = str(action.get("primary_runner") or active.task.runner or "").strip()
            primary_exhausted = bool(primary_used and _runner_id(primary_used) in exhausted)
            next_exhausted = bool(next_runner and _runner_id(next_runner) in exhausted)
            if (
                primary_exhausted
                and (not self.spec.qa_policy.enable_quota_failover or qa_failovers >= max_failovers)
            ):
                return {"applied": False}

            def _is_usable_runner(candidate: str) -> bool:
                if not candidate or _runner_id(candidate) in exhausted:
                    return False
                if primary_used and _runner_id(candidate) == _runner_id(primary_used):
                    return False
                if qa_require_known:
                    cand_fam = self._family(candidate)
                    if cand_fam in ("", "unknown", "mock") or cand_fam in qa_exclude:
                        return False
                return candidate in self._runners()

            is_formation_escalation = action.get("action") == "escalate_formation"
            if is_formation_escalation or not _is_usable_runner(next_runner):
                if (primary_exhausted or (next_exhausted and not is_formation_escalation)) and (
                    not self.spec.qa_policy.enable_quota_failover or qa_failovers >= max_failovers
                ):
                    return {"applied": False}
                seed = primary_used or next_runner
                tried = (
                    {_runner_id(primary_used)}
                    if primary_used
                    else ({_runner_id(next_runner)} if next_runner else set())
                )
                alt = self._pick_failover_runner(
                    seed,
                    self._failover_pool(),
                    tried_runners=tried,
                    tried_buckets=set(),
                    exclude_families=qa_exclude,
                    require_known_family=qa_require_known,
                )
                if alt:
                    if primary_exhausted or next_exhausted:
                        qa_failovers += 1
                    return {"applied": True, "primary_runner": alt}
                if is_formation_escalation and _is_usable_runner(next_runner):
                    return {"applied": True, "primary_runner": next_runner}
                return {"applied": False}
            return {"applied": True, "primary_runner": next_runner}

        try:
            def _parsed_run_cost() -> float:
                cost_of = getattr(self.ledger, "sum_run_cost_usd", None)
                if not callable(cost_of) or not self.run_id:
                    return 0.0
                try:
                    total = cost_of(self.run_id)
                except Exception:
                    return 0.0
                return 0.0 if total is None else float(total)

            qa = run_qa_loop(
                qa_spec, work_dir=attempt.task.work_dir, primary_runner=attempt.task.runner,
                run_verify_fn=verify, run_audit_fn=audit, run_fix_fn=fix, escalate_fn=escalate,
                emitter=_RunEvents(self, stop_on_infrastructure_failure), ledger=self.ledger,
                cost_fn=_parsed_run_cost,
            )
        except _RemoteVerificationStopped as exc:
            round_idx = exc.round_idx
            max_rounds = qa_spec.qa_policy.max_fix_rounds
            if _qa_risk(qa_spec) == "trivial":
                max_rounds = min(max_rounds, 3)
            verdict = AuditVerdict(
                False, False, "", _remote_verify_message(verification),
                decision="inconclusive", skipped_audit=True, verify_output_tail=verification.output_tail,
                subject_sha=active.sha,
            ).to_dict()
            qa = {
                "passed": False, "round": round_idx, "max_rounds": max_rounds, "escalations": qa_escalations,
                "last_verdict": verdict, "circuit_breaker": "remote_env_error",
            }
            self._event("qa_exhausted", round=round_idx, max_rounds=max_rounds,
                        circuit_breaker="remote_env_error", **verdict)
            return {**context, "qa": qa, "subject_sha": active.sha, **_remote_verify_failure(verification)}
        context.update(qa=qa, subject_sha=active.sha, passed=qa["passed"])
        if qa.get("needs_human_triage"):
            context["needs_human_triage"] = qa["needs_human_triage"]
        if not qa["passed"] or active.error:
            return {**context, "ok": False, "passed": False, "reason": active.error or "qa_failed"}
        ui_payload = self._ui_verify_once(active)
        context["subject_sha"] = active.sha
        ui_gate = None
        if ui_payload is not None:
            context["ui_verify"] = ui_payload
            confirm_blocked = _ui_payload_has_koto_confirm_block(ui_payload)
            if (ui_payload.get("blocked") or confirm_blocked) and (confirm_blocked or self.spec.ui_verify.on_fail != "warn"):
                if ui_payload.get("failure_domain") == "remote_env_error" and not confirm_blocked:
                    return {**context, "ok": False, "passed": False, "reason": "remote_env_error",
                            "failure_domain": "remote_env_error", "verification": ui_payload["verification"]}
                return {
                    **context, "ok": False, "passed": False, "reason": "ui_verify_failed",
                    "ui_verify": ui_payload, "qa": qa, "subject_sha": active.sha,
                }
            warn = self.spec.ui_verify.on_fail == "warn" and not confirm_blocked
            ui_gate = _ui_verify_gate(ui_payload, blocked=True if confirm_blocked else (False if warn else None))
        active = self._closeout_workspace(active)
        apply = self.spec.closeout_policy.mode in ("auto_merge", "open_pr")

        def cleanup_ui() -> None:
            if self.ledger is not None and self.run_id:
                self._cleanup_ui_scratch()

        resolved_delivery = self._resolved_delivery()
        use_delivery = (
            (not self.spec.dry_run)
            and self.spec.closeout_policy.mode == "manual"
            and resolved_delivery.get("autonomy") in ("judge", "strict")
        )
        raw_cleanup = getattr(self.executor, "cleanup", None)
        if callable(raw_cleanup):
            cleanup_params = inspect.signature(raw_cleanup).parameters
            if "skip_worktrees" in cleanup_params or any(
                p.kind is inspect.Parameter.VAR_KEYWORD for p in cleanup_params.values()
            ):
                def cleanup_terminals_cb(primary_wt_getter=lambda: active.task.work_dir):
                    return raw_cleanup(skip_worktrees=[primary_wt_getter()])
            else:
                cleanup_terminals_cb = raw_cleanup
        else:
            cleanup_terminals_cb = None

        if not use_delivery:
            closeout_kwargs: dict[str, Any] = {
                "repo_path": self.repo,
                "work_dir": active.task.work_dir,
                "work_branch": active.task.branch,
                "apply": apply,
                "emitter": self._run_events,
                "allowed_paths": qa_spec.paths or self.spec.paths or None,
                "expected_verified_sha": active.sha or None,
                "cleanup_terminals_fn": cleanup_terminals_cb,
                "comms": self.comms,
                "run_id": self.run_id,
                "included_tasks": included_tasks,
                "ui_gate": ui_gate,
                "cleanup_ui_fn": cleanup_ui,
                "ledger": self.ledger,
                "base_sha": self.base_sha or "",
            }
            accepted = inspect.signature(run_closeout).parameters
            if not any(param.kind is inspect.Parameter.VAR_KEYWORD for param in accepted.values()):
                for opt_key in ("cleanup_ui_fn", "allowed_paths", "ledger", "base_sha"):
                    if opt_key not in accepted:
                        closeout_kwargs.pop(opt_key, None)
            closeout = run_closeout(qa_spec, **closeout_kwargs)
            context.update(ok=closeout.ok, closeout=closeout.to_dict(), work_dir=active.task.work_dir, branch=active.task.branch)
            if not closeout.ok:
                context.update(status="failed", reason=closeout.summary)
            elif not apply:
                context["status"] = "awaiting_closeout"
            return context

        engine = self.delivery_engine or DeliveryEngine(ledger=self.ledger, emitter=self._run_events)
        max_fix = int(resolved_delivery.get("max_fix_rounds", 2))
        fix_round = 0
        while True:
            gates = {
                "verify": verification.to_dict(),
                "qa": qa,
                "ui_verify": ui_gate or {"state": "off", "passed": True, "blocked": False},
            }
            dres = engine.deliver(
                qa_spec,
                repo_path=self.repo,
                work_dir=active.task.work_dir,
                work_branch=active.task.branch,
                target_branch=resolved_delivery.get("target_branch") or self.spec.target_branch,
                subject_sha=active.sha,
                gates=gates,
                primary_runner=active.task.runner,
                available_runners=self._runners(),
                run_id=self.run_id,
                cleanup_terminals_fn=cleanup_terminals_cb,
                cleanup_ui_fn=cleanup_ui,
                comms=self.comms,
                included_tasks=included_tasks,
                ui_gate=ui_gate,
            )
            instructions = _delivery_fix_instructions(getattr(dres, "verdict", None))
            if dres.status == "needs_fix" and fix_round < max_fix and instructions:
                fix(fix_round + 1, instructions, "\n".join(instructions), active.task.runner)
                if self.spec.verify_command.strip():
                    verify(self.spec.verify_command, active.task.work_dir)
                    if verification.failure_domain == "remote_env_error":
                        return {**context, "subject_sha": active.sha, **_remote_verify_failure(verification)}
                active = self._closeout_workspace(active)
                fix_round += 1
                continue
            break

        context.update(
            delivery=dres.to_dict(),
            work_dir=active.task.work_dir,
            branch=active.task.branch,
            subject_sha=active.sha,
        )
        if getattr(dres, "closeout", None) is not None:
            context["closeout"] = dres.closeout
        if dres.status == "delivered" and dres.ok:
            context.update(ok=True, status="completed")
        elif dres.status == "needs_human":
            context.update(
                ok=False,
                status="blocked",
                reason=dres.summary or "delivery_needs_human",
                escalation_report=format_escalation_report(dres),
            )
        else:
            context.update(ok=False, status="failed", reason=dres.summary or dres.status)
        return context

    def _run_solo(self, runner: str, reviewers: list[str]) -> dict[str, Any]:
        work_dir, branch = self.repo, None
        if self._isolation("solo") == "worktree":
            work_dir, branch = self._worktree(self.spec.task_id, self.base_sha, self.repo)
        attempt = self._prepare(
            self.spec.task_id, runner, mode="solo", base_sha=self.base_sha, work_dir=work_dir, branch=branch,
        )
        attempt = self._run_worker_with_failover(attempt, pool=self._failover_pool(), mode="solo")
        if attempt.error:
            return {"ok": False, "passed": False, "reason": attempt.error}
        return self._qa_closeout(attempt, reviewers)

    def _run_race(self, pool: list[str], reviewers: list[str]) -> dict[str, Any]:
        qcfg = self._turbo_cfg()
        min_race_quality_score = float(qcfg.get("min_race_quality_score", DEFAULT_MIN_RACE_QUALITY_SCORE))
        min_quality_reliability = float(qcfg.get("min_quality_reliability", DEFAULT_MIN_QUALITY_RELIABILITY))
        runners = self._race_runners(pool)
        if len(runners) < 2:
            raise RuntimeError("Fewer than two eligible race runners remain available")
        telemetry = self._quality_telemetry()
        failover_pool = resources_module.filter_quality_runners(
            pool, profiles=self._profiles, telemetry=telemetry,
            min_reliability=min_quality_reliability, min_samples=DEFAULT_MIN_RELIABILITY_SAMPLES,
            allow_low_tier=False, explicit_runners=self.spec.runners, min_count=2,
            min_families=0 if self.spec.allow_same_family_race else 2, family_fn=self._family,
        )
        if self._is_turbo():
            failover_pool = self._place_degraded_runners(failover_pool, turbo=True, telemetry=telemetry)
        turbo = qcfg if self._is_turbo() else {}
        names = [f"candidate-{index}" for index in range(1, len(runners) + 1)]
        prepared = self._prepare_worktrees_parallel(names, self.base_sha, self.repo) if turbo.get("parallel_worktree_prep") else []
        attempts = []
        for index, (name, runner) in enumerate(zip(names, runners), 1):
            hypothesis = self.spec.hypotheses[index - 1] if index <= len(self.spec.hypotheses) else ""
            if isinstance(hypothesis, dict):
                hypothesis = (
                    hypothesis.get("hypothesis") or hypothesis.get("description") or hypothesis.get("title")
                    or hypothesis.get("name") or json.dumps(hypothesis, ensure_ascii=False)
                )
            worktree = prepared[index - 1] if prepared else self._worktree(name, self.base_sha, self.repo)
            if isinstance(worktree, Exception):
                raise worktree
            work_dir, branch = worktree
            attempts.append(self._prepare(
                name, runner, mode="race", base_sha=self.base_sha, work_dir=work_dir, branch=branch,
                role="candidate", hypothesis=str(hypothesis or _HYPOTHESES[(index - 1) % len(_HYPOTHESES)]),
            ))
        race_pick_lock = Lock()
        slot_runners: dict[str, str] = {attempt.task.name: attempt.task.runner for attempt in attempts}

        def run_candidate(attempt: _Attempt) -> _Attempt:
            slot_name = attempt.task.name

            def pick_race_replacement(
                failed_runner: str,
                tried_runners: set[str],
                tried_buckets: set[str],
                *,
                failed_bucket: str | None = None,
            ) -> str | None:
                with race_pick_lock:
                    with self._failover_lock:
                        other_runners = {
                            r for name, r in slot_runners.items() if name != slot_name and r
                        }
                    excluded: set[str] = set()
                    if not self.spec.allow_same_family_race:
                        for other in other_runners:
                            fam = self._family(other)
                            if fam and fam not in ("", "unknown", "mock"):
                                excluded.add(fam)
                    combined_tried = set(tried_runners) | {_runner_id(r) for r in other_runners}
                    chosen = self._pick_failover_runner(
                        failed_runner,
                        failover_pool,
                        tried_runners=combined_tried,
                        tried_buckets=tried_buckets,
                        failed_bucket=failed_bucket,
                        exclude_families=excluded,
                        require_readonly=False,
                        allow_same_bucket_fallback=True,
                        require_known_family=not self.spec.allow_same_family_race,
                    )
                    if chosen is not None:
                        with self._failover_lock:
                            slot_runners[slot_name] = chosen
                    return chosen

            return self._run_worker_with_failover(
                attempt,
                pool=failover_pool,
                mode="race",
                pick_runner_fn=pick_race_replacement,
            )

        workers = ThreadPoolExecutor(max_workers=len(attempts))
        futures: list[Future[Any]] = []
        try:
            futures = [workers.submit(run_candidate, attempt) for attempt in attempts]
            deliveries = [future.result() for future in futures]
        except BaseException:
            self._abort_pool(workers, futures)
            raise
        else:
            workers.shutdown(wait=True)

        def evaluate_candidate(attempt: _Attempt) -> tuple[dict[str, Any], AuditVerdict | None]:
            task = attempt.task
            candidate = {
                "name": task.name, "runner": task.runner, "attempt_id": task.attempt_id,
                "hypothesis": task.hypothesis, "branch": task.branch, "subject_sha": attempt.sha,
                "verified": False, "audit": None, "error": attempt.error,
            }
            if attempt.error:
                return candidate, None
            verification = self._verify(attempt, self.spec.verify_command, check_id="candidate")
            candidate.update(verified=verification.passed, verification=verification.to_dict())
            if verification.failure_domain == "remote_env_error":
                candidate["error"] = _remote_verify_message(verification)
                attempt.verification = verification
                return candidate, None
            if verification.status not in ("pass", "not_run"):
                return candidate, None
            cand_fam = self._attempt_family(attempt)
            audit_runner = self._different_runner(task.runner, reviewers, family=cand_fam)
            if not audit_runner:
                candidate["error"] = "No available read-only auditor from a different model family"
                return candidate, None
            cand_exclude = {cand_fam} if cand_fam and cand_fam not in ("", "unknown", "mock") else set()
            verdict, path = self._run_audit(
                attempt, audit_runner, kind="candidate", mode="race", verification=verification,
                exclude_families=cand_exclude,
            )
            candidate.update(audit=verdict.to_dict(), verdict_path=str(path))
            score_ok, score_val = _valid_score(verdict.score)
            if verification.passed and verdict.passed and not score_ok:
                candidate["error"] = f"Invalid audit quality score: {verdict.score!r}"
                return candidate, None
            if verification.passed and verdict.passed and score_val is not None and score_val < min_race_quality_score:
                candidate["error"] = (
                    f"Audit quality score below minimum threshold ({score_val:.2f} < {min_race_quality_score:.2f})"
                )
                return candidate, None
            return candidate, verdict if verification.passed and verdict.passed else None

        if len(deliveries) > 1 and turbo.get("parallel_qa"):
            evaluators = ThreadPoolExecutor(max_workers=len(deliveries))
            evaluation_futures = []
            try:
                for delivery in deliveries:
                    evaluation_futures.append(evaluators.submit(evaluate_candidate, delivery))
                evaluations = [future.result() for future in evaluation_futures]
            except KeyboardInterrupt:
                self._abort_pool(evaluators, evaluation_futures)
                raise
            except BaseException:
                evaluators.shutdown(cancel_futures=True)
                raise
            else:
                evaluators.shutdown()
        else:
            evaluations = [evaluate_candidate(delivery) for delivery in deliveries]
        candidates = [candidate for candidate, _ in evaluations]
        qualified = [(attempt, verdict) for attempt, (_, verdict) in zip(deliveries, evaluations) if verdict is not None]

        context = {"candidates": candidates, "winner": None}
        if not qualified:
            for delivery in deliveries:
                salvage = self._salvage_losing_worktree_research(delivery)
                prune = bool(delivery.error)
                if not self._salvage_allows_worktree_removal(salvage):
                    prune = False
                    self._warn_incomplete_research_salvage(delivery.task.work_dir, salvage)
                self._cleanup_attempt_worker(delivery, prune_empty_worktree=prune)
            self._event("selection.decided", outcome="no_best", candidates=candidates)
            infra = next((a.verification for a in deliveries if a.verification is not None), None)
            if infra is not None:
                return {**context, "outcome": "no_best", **_remote_verify_failure(infra)}
            return {**context, "ok": False, "passed": False, "outcome": "no_best", "reason": "No race candidate passed both verification and audit."}

        telemetry = self._quality_telemetry()
        qualified.sort(key=lambda item: (
            -(float(item[1].score) if item[1].score is not None else -1.0),
            len(item[1].defects or []),
            *self._runner_quality_rank(item[0].task.runner, telemetry),
            item[0].task.name,
        ))
        strict_race = not self.spec.allow_same_family_race
        if strict_race:
            deduped_qualified: list[tuple[_Attempt, AuditVerdict]] = []
            seen_race_families: set[str] = set()
            for item in qualified:
                item_attempt = item[0]
                item_fam = self._attempt_family(item_attempt)
                if item_fam == "mock":
                    deduped_qualified.append(item)
                    continue
                if item_fam in ("", "unknown", "any"):
                    continue
                if item_fam in seen_race_families:
                    continue
                seen_race_families.add(item_fam)
                deduped_qualified.append(item)
            qualified = deduped_qualified
            if not qualified:
                for delivery in deliveries:
                    salvage = self._salvage_losing_worktree_research(delivery)
                    prune = bool(delivery.error)
                    if not self._salvage_allows_worktree_removal(salvage):
                        prune = False
                        self._warn_incomplete_research_salvage(delivery.task.work_dir, salvage)
                    self._cleanup_attempt_worker(delivery, prune_empty_worktree=prune)
                self._event("selection.decided", outcome="no_best", candidates=candidates)
                return {**context, "ok": False, "passed": False, "outcome": "no_best", "reason": "No race candidate passed both verification and heterogeneous audit."}
        winner, verdict = qualified[0]
        for delivery in deliveries:
            if delivery is not winner:
                salvage = self._salvage_losing_worktree_research(delivery)
                prune = bool(delivery.error)
                if not self._salvage_allows_worktree_removal(salvage):
                    prune = False
                    self._warn_incomplete_research_salvage(delivery.task.work_dir, salvage)
                self._cleanup_attempt_worker(delivery, prune_empty_worktree=prune)
        rank = "Best" if len(qualified) > 1 else "unique_pass"
        selected = next(candidate for candidate in candidates if candidate["attempt_id"] == winner.task.attempt_id)
        selection = {**selected, "rank": rank, "outcome": rank, "verified_candidates": len(qualified)}
        if rank == "unique_pass":
            selection["reason"] = "Only one candidate passed both gates. No horizontal comparison was possible."
        else:
            alternative, alternative_verdict = qualified[1]
            content = (
                f"Runner-up {alternative.task.runner}\n\n"
                f"Hypothesis: {alternative.task.hypothesis}\n\n"
                f"{alternative.result.get('summary') or alternative_verdict.summary}\n\n"
                f"Diff: git diff {self.base_sha} {alternative.sha}\nBranch: {alternative.task.branch}\n"
            )
            note = self.ledger.save_note(self.run_id, alternative.task.task_id, alternative.task.attempt_id, "coordinator", content)
            selection["runner_up_note"] = note["path"]
            self._event("note.added", task_id=alternative.task.task_id, attempt_id=alternative.task.attempt_id,
                        subject_sha=alternative.sha, payload_ref=note["path"], note_id=note["note_id"])
        self._event("selection.decided", **selection)
        self._event("race_winner_selected", **selection)
        context.update(winner=selection, rank=rank, outcome=rank)

        if "audit" in self.spec.post_formations:
            winner_fam = self._attempt_family(winner)
            runner = self._different_runner(winner.task.runner, reviewers, family=winner_fam, avoid=verdict.model_family)
            if not runner:
                return {**context, "ok": False, "passed": False, "reason": "post_audit_unavailable"}
            independent, path = self._run_audit(winner, runner, kind="independent_audit", mode="audit")
            context.update(post_audit=independent.to_dict(), verdict_path=str(path))
            if winner.verification is not None:
                return {**context, **_remote_verify_failure(winner.verification)}
            if not independent.passed or not independent.verify_passed:
                return {**context, "ok": False, "passed": False, "reason": "post_audit_failed"}
        race_exclude: set[str] = set()
        if strict_race:
            for delivery in deliveries:
                if delivery is not winner:
                    fam = self._attempt_family(delivery)
                    if fam and fam not in ("", "unknown", "any", "mock"):
                        race_exclude.add(fam)
        if self.spec.subtasks:
            return self._run_decompose(
                pool,
                reviewers,
                source=winner,
                context=context,
                exclude_families=race_exclude,
                require_known_family=strict_race,
            )
        return self._qa_closeout(
            winner,
            reviewers,
            context=context,
            exclude_families=race_exclude,
            require_known_family=strict_race,
        )

    def _read_handoff(self, attempt: _Attempt) -> dict[str, Any]:
        task = attempt.task
        cursor = attempt.event_cursor
        published = None
        while True:
            events = self.ledger.list_events(
                self.run_id, after_seq=cursor, event_types=["next.published"], task_id=task.task_id,
            )
            if not events:
                break
            cursor = events[-1].seq
            for event in events:
                if event.attempt_id == task.attempt_id:
                    published = event.payload
        path = Path(task.work_dir) / ".hflow" / "next.json"
        data = None
        if path.is_file() and not path.is_symlink() and not path.parent.is_symlink():
            try:
                data = self.executor.read_checkpoint(str(path))
            except (OSError, ValueError):
                pass
            finally:
                # An untracked transport file belongs to the handoff, outside its Git snapshot.
                if _is_repository(task.work_dir):
                    tracked = _git(task.work_dir, "ls-files", "--error-unmatch", "--", ".hflow/next.json")
                    if tracked.returncode == 1:
                        path.unlink(missing_ok=True)
        if published is not None:
            return published
        if isinstance(data, dict) and data:
            return data
        raw = attempt.result
        if (
            raw.get("status") == "READY" and {"ok", "branch", "work_dir"} <= raw.keys()
            and not {"next_instructions", "verified_delta", "completed", "remaining"} & raw.keys()
        ):
            # Legacy transports mirror process readiness into done. Only their handoff
            # sources can distinguish a completed task from a completed process.
            return {key: value for key, value in raw.items() if key != "done"}
        return dict(raw)

    def _checkpoint(
        self, attempt: _Attempt, raw: dict[str, Any], verification: VerifyResult, *,
        previous: NextCheckpoint | None = None, round_idx: int, default_instructions: str,
    ) -> NextCheckpoint:
        task = attempt.task
        done = raw.get("done") is True
        remaining = _strings(raw.get("remaining") or raw.get("next_steps"))
        instructions = raw.get("next_instructions")
        instructions = instructions if isinstance(instructions, str) else ""
        failures = _strings(raw.get("failed_dead_ends") or raw.get("dead_ends"))
        if not verification.passed:
            done = False
            failures.append(verification.output_tail or f"Verification: {verification.status}")
        if not done and not remaining and not instructions.strip():
            instructions = default_instructions
        instructions = _fail_first_feedback(instructions, verification)
        passing_tests = _strings(raw.get("passing_tests"))
        if verification.passed and verification.command not in passing_tests:
            passing_tests.append(verification.command)
        checkpoint = NextCheckpoint(
            new_id("next"), self.run_id, task.task_id, task.attempt_id, self.base_sha,
            attempt.sha, task.branch or "", task.runner,
            previous_checkpoint_id=previous.checkpoint_id if previous else "", round=round_idx,
            completed=_strings(raw.get("completed")), verified_delta=str(raw.get("verified_delta") or ""),
            passing_tests=passing_tests, failed_dead_ends=failures, remaining=remaining,
            next_instructions=instructions, evidence_refs=_strings(raw.get("evidence_refs")),
            verify_passed=verification.passed, done=done,
            verify_command=verification.command, verify_status=verification.status,
            verify_failed_targets=list(verification.failed_targets),
        )
        path, checkpoint = self.memory.publish_next(checkpoint, actor="coordinator")
        self._worker_event(
            "relay_checkpoint", attempt, checkpoint=checkpoint.to_dict(),
            checkpoint_id=checkpoint.checkpoint_id, next_checkpoint_id=checkpoint.checkpoint_id,
            payload_ref=str(path), round=round_idx, done=checkpoint.done, verified=checkpoint.verify_passed,
        )
        return checkpoint

    def _run_relay(self, runner: str, reviewers: list[str]) -> dict[str, Any]:
        previous = None
        next_id = self.spec.from_next
        source_dir = self.repo
        pool = self._failover_pool()
        active_runner = runner
        verification = None
        for turn in range(1, self.spec.max_relays + 1):
            attempt_id = new_id("att")
            if next_id:
                previous = self.memory.resume_from_next(next_id, attempt_id)
                if verification is None:
                    verification = _verification_from_checkpoint(previous)
                if turn == 1 and self.spec.from_next and previous is not None and previous.runner:
                    active_runner = self._prefix_affinity_runner(
                        pool, previous.runner, current=active_runner,
                    )
            base_sha = previous.snapshot_sha if previous else self.base_sha
            round_idx = (previous.round + 1) if previous else 1
            name = f"relay-{round_idx}"
            work_dir, branch = self._worktree(name, base_sha, source_dir)
            attempt = self._prepare(
                name, active_runner, mode="relay", base_sha=base_sha, work_dir=work_dir, branch=branch,
                role="relay", attempt_id=attempt_id, checkpoint=previous,
            )
            attempt = self._run_worker_with_failover(attempt, pool=pool, relay=True, mode="relay")
            if attempt.error:
                return {"ok": False, "passed": False, "reason": attempt.error, "previous_checkpoint_id": next_id}
            active_runner = attempt.task.runner
            raw = attempt.result["handoff"]
            verification = self._verify(attempt, self.spec.verify_command, check_id="relay", previous=verification)
            if verification.failure_domain == "remote_env_error":
                return {"previous_checkpoint_id": next_id, "subject_sha": attempt.sha,
                        **_remote_verify_failure(verification)}
            previous = self._checkpoint(
                attempt, raw, verification, previous=previous, round_idx=round_idx,
                default_instructions="继续处理剩余任务，并在确认完成后提交结构化交接。",
            )
            if previous.done:
                return self._qa_closeout(attempt, reviewers, context={"next_checkpoint_id": previous.checkpoint_id})
            self._cleanup_attempt_worker(attempt)
            next_id, source_dir = previous.checkpoint_id, work_dir

        return {
            "ok": True, "passed": False, "status": "paused", "subject_sha": previous.snapshot_sha,
            "next_checkpoint_id": previous.checkpoint_id, "reason": "relay_limit_reached",
        }

    @staticmethod
    def _before_deadline(deadline: float, action, *args: Any, on_start: Any = None, **kwargs: Any) -> Any:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Pair deadline reached")
        if callable(on_start):
            on_start()
        result = Future()

        def invoke() -> None:
            try:
                result.set_result(action(*args, **kwargs))
            except BaseException as exc:
                result.set_exception(exc)

        Thread(target=invoke, daemon=True).start()
        return result.result(timeout=remaining)

    def _navigator_response(
        self, navigator: _Attempt, driver: _Attempt, deadline: float, round_idx: int,
    ) -> Any:
        if navigator.handle is None:
            return None
        cursor = self.ledger.latest_seq(self.run_id)
        text = (
            f"Review subject {driver.sha} for pair turn {round_idx}. "
            "Read this commit with git show. Publish a navigator verdict for this subject SHA "
            "with explicit passed and decision, defects, and supporting evidence."
        )
        try:
            if not self._before_deadline(deadline, self.executor.send_message, navigator.handle, text):
                return None
            response = self._before_deadline(deadline, self.executor.wait_worker, navigator.handle)
        except (OSError, RuntimeError):
            return None
        events = self.ledger.list_events(
            self.run_id, after_seq=cursor, event_types=["verdict.submitted"], subject_sha=driver.sha,
        )
        for event in reversed(events):
            if event.attempt_id == navigator.task.attempt_id:
                return event.payload
        if isinstance(response, AuditVerdict):
            return response if response.subject_sha == driver.sha else None
        if isinstance(response, dict):
            quota_reason = self._quota_failure_reason(response)
            if quota_reason:
                return {
                    "passed": False,
                    "decision": "inconclusive",
                    "failure_domain": "quota_exhausted",
                    "summary": quota_reason,
                }
            raw = response.get("verdict") or response.get("audit") or response
            if isinstance(raw, dict) and "decision" in raw and (
                raw.get("subject_sha") or response.get("subject_sha")
            ) == driver.sha:
                return raw
        return None

    def _run_pair(self, runner: str, reviewers: list[str]) -> dict[str, Any]:
        pool = self._failover_pool()
        reviewers_pool = self._failover_reviewers(reviewers)
        navigator_runner = self._different_runner(runner, reviewers_pool)
        work_dir, branch = self._worktree("pair-driver", self.base_sha, self.repo)
        driver = self._prepare(
            "driver", runner, mode="pair", base_sha=self.base_sha, work_dir=work_dir,
            branch=branch, role="driver",
        )
        driver.sha = self.base_sha
        verification = VerifyResult("pair", self.spec.verify_command, driver.sha, "not_run")
        previous_error, feedback, reason = "", "", "cycle_limit"
        defects: list[str] = []
        turns = 0
        consensual = False
        pair_interrupted = False
        claim = self._claim(driver, max(3600, self.spec.pair_timeout_secs))
        driver_failover_round = 0
        nav_failovers = 0
        max_failovers = max(0, int(self.spec.qa_policy.max_quota_failovers))
        tried_drivers: set[str] = {_runner_id(driver.task.runner)}
        tried_driver_buckets: set[str] = set()
        tried_navs: set[str] = {_runner_id(navigator_runner)}
        tried_nav_buckets: set[str] = set()
        driver_may_be_active = False
        base_driver_objective = driver.objective or f"{self.spec.title}\n\n{self.spec.description}"
        try:
            with TemporaryDirectory(prefix="hflow-navigator-") as root:
                review_dir = self._review_workspace(work_dir, self.base_sha, root)
                navigator = self._prepare(
                    "navigator", navigator_runner, mode="pair", base_sha=self.base_sha,
                    work_dir=review_dir, role="navigator", readonly=True,
                    objective="等待 Driver 提供快照 SHA，逐轮核对验收标准并给出独立评审。",
                )

                def _navigator_live_family() -> str:
                    if navigator.handle is not None:
                        handle_meta = navigator.handle.get("telemetry_meta") if isinstance(navigator.handle, dict) else None
                        handle_fam = str((handle_meta or {}).get("model_family") or "").strip().lower()
                        return ("unknown" if handle_fam == "any" else handle_fam) or self._family(navigator.task.runner)
                    return self._attempt_family(navigator)

                def _failover_driver(
                    quota_reason: str, *, turn_idx: int, turn_defects: list[str], turn_feedback: str,
                ) -> bool:
                    nonlocal driver, claim, driver_failover_round, driver_may_be_active
                    host_id = (driver.task.node.id or driver.task.node.host_alias) if driver.task.node else "local"
                    driver_meta = self._attempt_telemetry_meta(driver)
                    self._record_quota_exhaustion(
                        driver.task.runner, quota_reason, host_id=host_id, telemetry_meta=driver_meta,
                    )
                    if not self.spec.qa_policy.enable_quota_failover or driver_failover_round >= max_failovers:
                        return False
                    from_runner = driver.task.runner
                    redacted_reason = self._redact_quota_excerpt(quota_reason)
                    from_bucket = (
                        driver_meta.get("quota_bucket", "").strip()
                        or resources_module.runner_quota_bucket(from_runner, self._profiles)
                    )
                    if from_bucket and not resources_module.is_model_capacity_error(quota_reason):
                        tried_driver_buckets.add(from_bucket)
                    tried_drivers.add(_runner_id(from_runner))
                    nav_family = _navigator_live_family()
                    exclude_fams = (
                        {nav_family}
                        if nav_family and nav_family not in ("", "unknown", "mock")
                        else set()
                    )
                    replacement_runner = self._pick_failover_runner(
                        from_runner,
                        pool,
                        tried_runners=tried_drivers,
                        tried_buckets=tried_driver_buckets,
                        failed_bucket=from_bucket,
                        exclude_families=exclude_fams,
                        require_readonly=False,
                        allow_same_bucket_fallback=True,
                        require_known_family=True,
                    )
                    if not replacement_runner:
                        driver.error = (
                            f"Runner '{from_runner}' exhausted quota ({redacted_reason}) "
                            "and no healthy replacement runner is available"
                        )
                        return False
                    # Tear down old Driver BEFORE releasing its write claim; abort replacement if teardown fails.
                    teardown_ok = self._cleanup_attempt_worker(driver, prune_empty_worktree=False)
                    if not teardown_ok:
                        driver.teardown_failed = True
                        driver.error = (
                            f"Runner '{from_runner}' exhausted quota ({redacted_reason}), "
                            "and old driver teardown failed; aborting replacement to prevent concurrent writes"
                        )
                        self._complete(driver, status="failed")
                        return False
                    driver_may_be_active = False
                    if claim is not None:
                        self.ledger.release_claim(claim.claim_id)
                        claim = None
                    self._complete(driver, status="failed")
                    if deadline - time.monotonic() <= 0:
                        raise TimeoutError("Pair deadline reached")
                    driver_failover_round += 1
                    tried_drivers.add(_runner_id(replacement_runner))
                    handoff = self._failover_handoff_note(from_runner, quota_reason, driver_failover_round)
                    extra_feedback = (
                        f"\n\nCurrent pair turn {turn_idx} navigator feedback:\n{turn_feedback}"
                        if turn_feedback else ""
                    )
                    old_driver = driver
                    replacement = self._prepare(
                        "driver",
                        replacement_runner,
                        mode="pair",
                        base_sha=old_driver.task.base_sha or self.base_sha,
                        work_dir=work_dir,
                        branch=branch,
                        role="driver",
                        task_id=old_driver.task.task_id,
                        paths=list(old_driver.task.paths),
                        objective=f"{handoff}{extra_feedback}\n\n{base_driver_objective}",
                    )
                    replacement.objective = base_driver_objective
                    replacement.failover_count = driver_failover_round
                    replacement.sha = old_driver.sha or self.base_sha
                    replacement.task.round_idx = max(1, turn_idx)
                    replacement.task.defects = list(turn_defects)
                    replacement.task.feedback_text = turn_feedback
                    self._emit_failover(
                        task_id=old_driver.task.task_id,
                        task_name=old_driver.task.name,
                        from_runner=from_runner,
                        to_runner=replacement_runner,
                        from_attempt_id=old_driver.task.attempt_id,
                        to_attempt_id=replacement.task.attempt_id,
                        error_excerpt=quota_reason,
                        failover_round=driver_failover_round,
                        max_failovers=max_failovers,
                        from_bucket=from_bucket,
                    )
                    driver = replacement
                    claim = self._claim(driver, max(3600, self.spec.pair_timeout_secs))
                    return True

                # Git worktree and review-clone prep stay outside this budget. A short
                # pair_timeout must still enter executor waits and return without joining them.
                deadline = time.monotonic() + float(self.spec.pair_timeout_secs)

                def _mark_driver_active() -> None:
                    nonlocal driver_may_be_active
                    driver_may_be_active = True

                def _reconcile_navigator_for_driver(*, spawn_persistent: bool = False) -> bool:
                    nonlocal navigator, tried_navs
                    driver_fam = self._attempt_family(driver)
                    if driver_fam in ("", "unknown", "any", "mock"):
                        return True
                    nav_fam = _navigator_live_family() if navigator.handle is not None else self._family(navigator.task.runner)
                    if nav_fam not in (driver_fam, "", "unknown", "any") and navigator.task.runner != driver.task.runner:
                        return True
                    nav_candidates = (
                        [r for r in reviewers_pool if _runner_id(r) != _runner_id(navigator.task.runner)]
                        if navigator.handle is not None
                        else reviewers_pool
                    )
                    better_nav = self._different_runner(driver.task.runner, nav_candidates, family=driver_fam)
                    if not better_nav or better_nav == navigator.task.runner:
                        return True
                    if navigator.handle is not None:
                        if not self._cleanup_attempt_worker(navigator):
                            navigator.teardown_failed = True
                            navigator.error = "Failed to stop previous navigator before re-pairing"
                            return False
                    navigator = self._prepare(
                        "navigator", better_nav, mode="pair", base_sha=self.base_sha,
                        work_dir=review_dir, role="navigator", readonly=True,
                        objective="等待 Driver 提供快照 SHA，逐轮核对验收标准并给出独立评审。",
                    )
                    tried_navs = {_runner_id(better_nav)}
                    if spawn_persistent and persistent and callable(getattr(self.executor, "send_message", None)):
                        try:
                            navigator.handle = self._before_deadline(deadline, self.executor.spawn_worker, navigator.task)
                            self._record_spawn(navigator)
                        except TimeoutError:
                            raise
                        except (OSError, RuntimeError) as exc:
                            navigator.error = str(exc)
                    return True

                try:
                    driver_spawned = False
                    while not driver_spawned:
                        try:
                            driver.handle = self._before_deadline(
                                deadline, self._dispatch_worker, driver.task, on_start=_mark_driver_active,
                            )
                            self._record_spawn(driver)
                            driver_spawned = True
                        except TimeoutError:
                            raise
                        except Exception as exc:
                            driver_may_be_active = False
                            quota_reason = self._quota_failure_reason(driver, str(exc))
                            if quota_reason:
                                driver.error = str(exc) or type(exc).__name__
                                if _failover_driver(quota_reason, turn_idx=1, turn_defects=[], turn_feedback=""):
                                    continue
                                reason = "driver_failed"
                                feedback = driver.error
                                break
                            raise
                    persistent = getattr(self.executor, "supports_persistent_navigator", True)
                    if driver_spawned and not _reconcile_navigator_for_driver(spawn_persistent=False):
                        reason = "navigator_teardown_failed"
                        feedback = navigator.error
                        driver_spawned = False
                    if driver_spawned and persistent and callable(getattr(self.executor, "send_message", None)):
                        try:
                            navigator.handle = self._before_deadline(deadline, self.executor.spawn_worker, navigator.task)
                            self._record_spawn(navigator)
                        except TimeoutError:
                            raise
                        except (OSError, RuntimeError) as exc:
                            navigator.error = str(exc)
                    for turns in range(1, self.spec.max_pair_cycles + 1) if driver_spawned else ():
                        need_spawn = False
                        need_send_fix = turns > 1
                        turn_ok = False
                        while True:
                            if need_spawn:
                                try:
                                    driver.handle = self._before_deadline(
                                        deadline, self._dispatch_worker, driver.task, on_start=_mark_driver_active,
                                    )
                                    self._record_spawn(driver)
                                    need_spawn = False
                                except TimeoutError:
                                    raise
                                except Exception as exc:
                                    driver_may_be_active = False
                                    quota_reason = self._quota_failure_reason(driver, str(exc))
                                    if quota_reason:
                                        driver.error = str(exc) or type(exc).__name__
                                        if _failover_driver(
                                            quota_reason, turn_idx=turns, turn_defects=defects, turn_feedback=feedback,
                                        ):
                                            need_spawn = True
                                            need_send_fix = False
                                            continue
                                        reason = "driver_failed"
                                        feedback = driver.error
                                        break
                                    raise
                            elif need_send_fix:
                                old_driver_handle = driver.handle
                                try:
                                    handle = self._before_deadline(
                                        deadline, self.executor.send_fix, driver.handle, turns, defects, feedback,
                                    )
                                except TimeoutError:
                                    raise
                                except Exception as exc:
                                    quota_reason = self._quota_failure_reason(driver, str(exc))
                                    if quota_reason:
                                        driver.error = str(exc) or type(exc).__name__
                                        if _failover_driver(
                                            quota_reason, turn_idx=turns, turn_defects=defects, turn_feedback=feedback,
                                        ):
                                            need_spawn = True
                                            need_send_fix = False
                                            continue
                                        reason = "driver_failed"
                                        feedback = driver.error
                                        break
                                    raise
                                if handle is False:
                                    reason = "driver_dispatch_failed"
                                    break
                                if handle is not None and handle is not True:
                                    driver.handle = handle
                                    if handle is not old_driver_handle:
                                        driver.telemetry_meta = {}
                                        self._record_spawn(driver)
                                need_send_fix = False
                            try:
                                raw = self._before_deadline(deadline, self.executor.wait_worker, driver.handle)
                                self._worker_result(driver, raw)
                            except TimeoutError:
                                raise
                            except Exception as exc:
                                quota_reason = self._quota_failure_reason(driver, str(exc))
                                if quota_reason:
                                    driver.error = str(exc) or type(exc).__name__
                                else:
                                    raise
                            if driver.error:
                                quota_reason = self._quota_failure_reason(driver)
                                if quota_reason and _failover_driver(
                                    quota_reason, turn_idx=turns, turn_defects=defects, turn_feedback=feedback,
                                ):
                                    need_spawn = True
                                    need_send_fix = False
                                    continue
                                reason = "driver_failed"
                                feedback = driver.error
                                break
                            turn_ok = True
                            break
                        if not turn_ok:
                            break
                        driver.sha = self._capture(driver)
                        if not _reconcile_navigator_for_driver(spawn_persistent=True):
                            reason = "navigator_teardown_failed"
                            feedback = navigator.error
                            break
                        navigator.sha = driver.sha
                        outward = self.comms.send_mention(
                            self.run_id, actor="driver", to="navigator", text=f"请复核当前快照 {driver.sha}。",
                            task_id=driver.task.task_id, attempt_id=driver.task.attempt_id,
                            subject_sha=driver.sha, wakeup=False,
                        )
                        with TemporaryDirectory(prefix="hflow-pair-review-") as turn_root:
                            turn_dir = self._review_workspace(
                                work_dir, driver.sha, turn_root,
                                hydrate=bool(self.spec.verify_command),
                            )
                            nav_handle_meta = (
                                {str(k): str(v or "") for k, v in navigator.handle["telemetry_meta"].items()}
                                if isinstance(navigator.handle, dict) and isinstance(navigator.handle.get("telemetry_meta"), dict)
                                else dict(navigator.telemetry_meta)
                            )
                            reviewer = replace(
                                navigator,
                                task=replace(navigator.task, work_dir=turn_dir),
                                telemetry_meta=nav_handle_meta,
                                telemetry_override=False,
                            )
                            verification = self._verify(
                                reviewer, self.spec.verify_command, check_id=f"pair-{turns}", deadline=deadline,
                                previous=verification,
                            )
                            if verification.failure_domain == "remote_env_error":
                                reason = "remote_env_error"
                                break
                            raw = self._navigator_response(navigator, driver, deadline, turns)
                            if raw is None:
                                reviewer = replace(reviewer, handle=None, telemetry_meta={}, telemetry_override=False)
                                raw = self._before_deadline(deadline, self._headless_audit, reviewer, depth="strict")
                                if reviewer.telemetry_meta:
                                    navigator.telemetry_meta = dict(reviewer.telemetry_meta)
                                    navigator.telemetry_override = True
                            else:
                                navigator.telemetry_override = False
                                self._capture_handle_telemetry(navigator, navigator.handle)
                                reviewer = replace(
                                    reviewer,
                                    telemetry_override=False,
                                    telemetry_meta=dict(navigator.telemetry_meta),
                                )
                            nav_quota_reason = self._quota_failure_reason(raw)
                            driver_fam = self._attempt_family(driver)
                            pair_exclude = (
                                {driver_fam}
                                if driver_fam and driver_fam not in ("", "unknown", "mock")
                                else set()
                            )
                            if nav_quota_reason:
                                nav_meta = self._attempt_telemetry_meta(reviewer) or self._attempt_telemetry_meta(navigator)
                                self._record_quota_exhaustion(
                                    reviewer.task.runner, nav_quota_reason, host_id="local", telemetry_meta=nav_meta,
                                )
                                tried_navs.add(_runner_id(reviewer.task.runner))
                                nav_bucket = (
                                    nav_meta.get("quota_bucket", "").strip()
                                    or resources_module.runner_quota_bucket(reviewer.task.runner, self._profiles)
                                )
                                if nav_bucket and not resources_module.is_model_capacity_error(nav_quota_reason):
                                    tried_nav_buckets.add(nav_bucket)
                                nav_exclude = pair_exclude
                                while (
                                    nav_quota_reason
                                    and self.spec.qa_policy.enable_quota_failover
                                    and nav_failovers < max_failovers
                                ):
                                    alt_nav = self._pick_failover_runner(
                                        reviewer.task.runner,
                                        reviewers_pool,
                                        tried_runners=tried_navs,
                                        tried_buckets=tried_nav_buckets,
                                        failed_bucket=nav_bucket,
                                        exclude_families=nav_exclude,
                                        require_readonly=True,
                                        allow_same_bucket_fallback=True,
                                        require_known_family=True,
                                    )
                                    if not alt_nav:
                                        break
                                    old_nav = navigator
                                    if not self._cleanup_attempt_worker(old_nav):
                                        old_nav.teardown_failed = True
                                        self._complete(old_nav, status="failed")
                                        break
                                    self._complete(old_nav, status="failed")
                                    nav_failovers += 1
                                    tried_navs.add(_runner_id(alt_nav))
                                    navigator = self._prepare(
                                        "navigator",
                                        alt_nav,
                                        mode="pair",
                                        base_sha=self.base_sha,
                                        work_dir=review_dir,
                                        role="navigator",
                                        readonly=True,
                                        objective="等待 Driver 提供快照 SHA，逐轮核对验收标准并给出独立评审。",
                                    )
                                    navigator.sha = driver.sha
                                    self._emit_failover(
                                        task_id=driver.task.task_id,
                                        task_name=old_nav.task.name,
                                        from_runner=old_nav.task.runner,
                                        to_runner=alt_nav,
                                        from_attempt_id=old_nav.task.attempt_id,
                                        to_attempt_id=navigator.task.attempt_id,
                                        error_excerpt=nav_quota_reason,
                                        failover_round=nav_failovers,
                                        max_failovers=max_failovers,
                                        from_bucket=nav_bucket,
                                    )
                                    reviewer = replace(
                                        navigator,
                                        task=replace(navigator.task, work_dir=turn_dir),
                                        handle=None,
                                        telemetry_meta={},
                                        telemetry_override=False,
                                    )
                                    raw = self._before_deadline(deadline, self._headless_audit, reviewer, depth="strict")
                                    if reviewer.telemetry_meta:
                                        navigator.telemetry_meta = dict(reviewer.telemetry_meta)
                                        navigator.telemetry_override = True
                                    nav_quota_reason = self._quota_failure_reason(raw)
                                    if nav_quota_reason:
                                        alt_meta = self._attempt_telemetry_meta(reviewer)
                                        self._record_quota_exhaustion(
                                            alt_nav, nav_quota_reason, host_id="local", telemetry_meta=alt_meta,
                                        )
                                        nav_bucket = (
                                            alt_meta.get("quota_bucket", "").strip()
                                            or resources_module.runner_quota_bucket(alt_nav, self._profiles)
                                        )
                                        if nav_bucket and not resources_module.is_model_capacity_error(nav_quota_reason):
                                            tried_nav_buckets.add(nav_bucket)
                            verdict, path = self._submit_audit(
                                reviewer, verification, raw, "navigator",
                                exclude_families=pair_exclude,
                                primary_family=driver_fam,
                            )
                        defects = verdict.defects or ([] if verdict.passed else [verdict.summary])
                        feedback = "\n".join(dict.fromkeys([
                            verdict.summary, *defects, *([verification.output_tail] if not verification.passed else []),
                        ]))
                        feedback = _fail_first_feedback(feedback, verification)
                        self.comms.send_mention(
                            self.run_id, actor="navigator", to="driver", text=feedback,
                            task_id=driver.task.task_id, attempt_id=navigator.task.attempt_id,
                            subject_sha=driver.sha, in_reply_to=outward.event_id,
                            artifact_refs=[str(path)], wakeup=False,
                        )
                        consensual = verification.passed and verdict.decision == "pass" and verdict.passed
                        signature = (
                            verdict.error_fingerprint or "\n".join(defects) or verdict.summary
                            if verification.passed else verification.output_tail or verification.status
                        )
                        fingerprint = compute_error_fingerprint(signature) if not consensual else ""
                        self._worker_event(
                            "pair_turn", driver, round=turns, passed=consensual, decision=verdict.decision,
                            verify_passed=verification.passed, error_fingerprint=fingerprint, verdict_path=str(path),
                        )
                        if consensual:
                            break
                        if fingerprint == previous_error:
                            reason = "same_error_twice"
                            break
                        previous_error = fingerprint
                except TimeoutError:
                    reason = "pair_timeout"
                except (KeyboardInterrupt, SystemExit):
                    pair_interrupted = True
                    raise
                finally:
                    if not navigator.teardown_failed:
                        navigator.teardown_failed = not self._cleanup_attempt_worker(navigator)
                    if not pair_interrupted:
                        nav_status = "failed" if navigator.teardown_failed else ("completed" if navigator.sha else "blocked")
                        self._complete(navigator, status=nav_status)
                    if consensual and navigator.teardown_failed:
                        consensual = False
                        reason = "navigator_teardown_failed"
        finally:
            # Keep the claim on timeout only while a spawned Driver may still be active in work_dir,
            # or if teardown of the Driver failed.
            keep_claim_for_timeout = reason == "pair_timeout" and driver_may_be_active
            if not self._cleanup_attempt_worker(driver):
                driver.teardown_failed = True
                if consensual:
                    consensual = False
                    reason = "driver_teardown_failed"
            if claim is not None and not keep_claim_for_timeout and not driver.teardown_failed:
                self.ledger.release_claim(claim.claim_id)
            driver.failover_count = max(driver.failover_count, driver_failover_round)
            if reason == "remote_env_error":
                driver.verify_passed = None
            if not pair_interrupted:
                self._complete(
                    driver, status="completed" if consensual else "blocked",
                    failure_domain="remote_env_error" if reason == "remote_env_error" else None,
                )

        if reason == "remote_env_error":
            return {"status": "blocked", "pair_turns": turns, "subject_sha": driver.sha,
                    **_remote_verify_failure(verification)}
        if consensual:
            nav_fam = self._attempt_family(navigator)
            pair_exclude = {nav_fam} if nav_fam and nav_fam not in ("", "unknown", "mock") else set()
            return self._qa_closeout(
                driver,
                reviewers,
                context={"pair_turns": turns},
                exclude_families=pair_exclude,
                require_known_family=True,
            )
        checkpoint = self._checkpoint(
            driver, {
                "done": False, "completed": [f"Driver snapshot {driver.sha}"],
                "failed_dead_ends": defects, "remaining": [feedback or reason],
                "next_instructions": "复核双方分歧与当前快照，决定继续结对或升级为赛马。",
            }, verification, round_idx=max(1, turns), default_instructions="复核当前快照并继续处理。",
        )
        return {
            "ok": False, "passed": False, "status": "blocked", "reason": "pair_deadlock",
            "detail": reason, "pair_turns": turns, "subject_sha": driver.sha,
            "next_checkpoint_id": checkpoint.checkpoint_id,
        }

    def _board_status(self, task_id: str, status: str, **fields: Any) -> None:
        self.ledger.update_board_task(self.run_id, task_id, status=status, **fields)
        self._event("board.updated", task_id=task_id, status=status, **fields)
        self._publish_viz()

    def _merge_shard(self, attempt: _Attempt, integration_dir: str) -> None:
        pinned = self._closeout_workspace(attempt)
        response = self.executor.merge_branch(pinned.task.branch, integration_dir)
        if isinstance(response, dict):
            error = _worker_error(response)
            if error:
                raise RuntimeError(str(response.get("stderr") or error))
        elif response is False or type(response) is int and response != 0:
            raise RuntimeError(f"Could not integrate {pinned.task.branch}")
        if _is_repository(integration_dir):
            result = _git(integration_dir, "merge-base", "--is-ancestor", attempt.sha, "HEAD")
            if result.returncode != 0:
                raise RuntimeError(f"Integrated HEAD does not contain verified shard {attempt.sha}")

    def _run_decompose(
        self,
        pool: list[str],
        reviewers: list[str],
        *,
        source: _Attempt | None = None,
        context: dict[str, Any] | None = None,
        exclude_families: set[str] | tuple[str, ...] = (),
        require_known_family: bool = False,
    ) -> dict[str, Any]:
        context = dict(context or {})
        shared = self._isolation("decompose") == "shared"
        turbo = self._turbo_cfg() if self._is_turbo() else {}
        board = self.memory.create_board(self.run_id, self._board_tasks(), check_overlap=shared)
        integration_dir, branch, sha = self.repo, None, self.base_sha
        if source is not None:
            integration_dir, branch, sha = source.task.work_dir, source.task.branch, source.sha
            if self._isolation("decompose") != "shared":
                integration_dir, branch = self._worktree("integration", sha, integration_dir)
        elif not shared:
            integration_dir, branch = self._worktree("integration", sha, self.repo)

        records = {task.id: task for task in board.tasks}
        handoffs: dict[str, dict[str, Any]] = {}
        active_runner_counts: dict[str, int] = {}
        assigned_runner_counts: dict[str, int] = {}
        decompose_telemetry = self._quality_telemetry()
        shard_complexity = {
            str(item.get("id") or item.get("name") or "").strip(): item["complexity"]
            for item in self.spec.subtasks if item.get("complexity")
        }
        decompose_stack = model_stack.ModelStack() if decompose_telemetry else None
        decompose_explicit = self._explicit_runner_ids()
        degraded_cache: dict[str, bool] = {}

        def is_degraded(runner: str) -> bool:
            if not decompose_telemetry or decompose_stack is None:
                return False
            rid = _runner_id(runner)
            if runner in decompose_explicit or rid in decompose_explicit:
                return False
            cached = degraded_cache.get(rid)
            if cached is not None:
                return cached
            flag = self._runner_is_degraded(runner, decompose_telemetry, decompose_stack)
            degraded_cache[rid] = flag
            return flag

        def _shard_changed_files(work_dir: str, old_sha: str, new_sha: str) -> list[str]:
            if not old_sha or not new_sha or old_sha == new_sha or not _is_repository(work_dir):
                return []
            res = _git(work_dir, "diff", "--name-only", old_sha, new_sha)
            if res.returncode != 0:
                return []
            return [line.strip() for line in (res.stdout or "").splitlines() if line.strip()][:25]

        def _build_dependency_handoff(
            task: BoardTask,
            attempt: _Attempt,
            changed_files: list[str],
        ) -> dict[str, Any]:
            ref: dict[str, Any] = {
                "task_id": task.id,
                "subject_sha": attempt.sha,
            }
            if task.title and task.title != task.id:
                ref["title"] = task.title
            if changed_files:
                ref["changed_files"] = list(changed_files[:25])
            try:
                task_events = self.ledger.list_events(
                    self.run_id,
                    event_types=["note.added", "artifact.published"],
                    task_id=task.id,
                    limit=20,
                )
            except Exception:
                task_events = []
            note_excerpts: list[str] = []
            artifact_uris: list[str] = []
            for ev in task_events:
                if ev.type == "note.added":
                    note_text = ""
                    if ev.payload_ref:
                        try:
                            note_path = Path(ev.payload_ref)
                            if note_path.is_file():
                                note_text = note_path.read_text(encoding="utf-8", errors="replace").strip()
                        except OSError:
                            note_text = ""
                    if not note_text and isinstance(ev.payload, dict):
                        note_text = str(ev.payload.get("content") or ev.payload.get("text") or "").strip()
                    if note_text:
                        note_excerpts.append(" ".join(note_text.split())[:280])
                elif ev.type == "artifact.published" and isinstance(ev.payload, dict):
                    for entry in (ev.payload.get("entries") or []):
                        if isinstance(entry, dict) and entry.get("uri"):
                            artifact_uris.append(str(entry["uri"]))
            if artifact_uris:
                ref["artifacts"] = list(dict.fromkeys(artifact_uris))[:8]
            if note_excerpts:
                ref["notes"] = note_excerpts[-2:]
            return ref

        def _peer_collab_constraints(task: BoardTask) -> list[str]:
            if len(board.tasks) <= 1:
                return []
            peer_scopes = [
                f"{other.id}({', '.join(other.allowed_paths[:3])})"
                for other in board.tasks
                if other.id != task.id and other.allowed_paths
            ][:8]
            if peer_scopes:
                return [
                    "并发协作边界：同 run 其它分片负责 "
                    + "、".join(peer_scopes)
                    + "；严格留在自身允许路径内，完工前可用 `hflow note add` 留下关键接口/变更说明供下游衔接。"
                ]
            return ["并发协作：完工前可用 `hflow note add` 记录关键接口或变更摘要供下游分片直接衔接。"]

        def _pick_balanced_runner(candidates: list[str]) -> str:
            # Waves rotate through assigned_runner_counts; equal assignment counts keep
            # configured priority (item index), and non-explicit degraded runners lose
            # to healthy candidates even when their quota bucket is idle.
            if len(candidates) <= 1:
                return candidates[0]
            bucket_counts: dict[str, int] = {}
            for r_key, cnt in active_runner_counts.items():
                if cnt > 0:
                    b_key = resources_module.runner_quota_bucket(r_key, self._profiles)
                    if b_key:
                        bucket_counts[b_key] = bucket_counts.get(b_key, 0) + cnt
            return min(
                enumerate(candidates),
                key=lambda item: (
                    1 if is_degraded(item[1]) else 0,
                    active_runner_counts.get(_runner_id(item[1]), 0),
                    bucket_counts.get(resources_module.runner_quota_bucket(item[1], self._profiles), 0),
                    assigned_runner_counts.get(_runner_id(item[1]), 0),
                    item[0],
                ),
            )[1]

        def start(
            task: BoardTask,
            wave_sha: str,
            planned_jobs: dict[str, int] | None = None,
            *,
            force_isolated: bool = False,
            prepared_worktree: tuple[str, str] | None = None,
            fixed_runner: bool = False,
        ) -> _Attempt:
            with self._failover_lock:
                exhausted_runners = set(self._exhausted_runners)
                exhausted_buckets = set(self._exhausted_buckets)
            if task.runner_hint:
                runner = task.runner_hint
                runner = runner if runner in pool else _runner_id(runner)
                if runner not in pool:
                    raise ValueError(f"Runner {task.runner_hint!r} is unavailable for shard {task.id}")
                if self.spec.qa_policy.enable_quota_failover and _runner_id(runner) in exhausted_runners:
                    if fixed_runner:
                        raise RuntimeError(f"Runner {runner!r} exhausted quota before repair of shard {task.id}")
                    replacement = self._pick_failover_runner(
                        runner, pool, tried_runners={_runner_id(runner)}, tried_buckets=set(),
                        allow_same_bucket_fallback=True,
                    )
                    if not replacement:
                        raise RuntimeError(
                            f"Runner {runner!r} exhausted quota and no healthy replacement is available for shard {task.id}"
                        )
                    runner = replacement
            else:
                candidate_pool = pool
                if self.spec.qa_policy.enable_quota_failover and exhausted_runners:
                    healthy_pool = [r for r in pool if _runner_id(r) not in exhausted_runners]
                    if not healthy_pool:
                        raise RuntimeError(
                            f"All candidate runners exhausted quota; no healthy runner available for shard {task.id}"
                        )
                    candidate_pool = [
                        r for r in healthy_pool
                        if resources_module.runner_quota_bucket(r, self._profiles) not in exhausted_buckets
                    ] or healthy_pool
                ranked = resources_module.rank_runners_by_latency_and_complexity(
                    candidate_pool, decompose_telemetry, complexity=shard_complexity.get(task.id) or self.spec.complexity,
                    profiles=self._profiles,
                )
                # A configured slot order overrides empirical ranking, not concurrency balancing.
                if decompose_explicit:
                    explicit = [r for r in candidate_pool if r in decompose_explicit or _runner_id(r) in decompose_explicit]
                    ranked = explicit + [r for r in ranked if r not in explicit]
                runner = _pick_balanced_runner(ranked)
            use_shared_dir = shared and not force_isolated
            work_dir, shard_branch = (
                (integration_dir, branch)
                if use_shared_dir
                else prepared_worktree or self._worktree(task.id, wave_sha, integration_dir)
            )
            dependencies = [
                dict(handoffs[dependency])
                if dependency in handoffs
                else {"task_id": dependency, "subject_sha": records[dependency].accepted_sha}
                for dependency in task.depends_on
            ]
            attempt = self._prepare(
                task.id, runner, mode="decompose", base_sha=wave_sha, work_dir=work_dir, branch=shard_branch,
                role=task.role, task_id=task.id, paths=task.allowed_paths,
                objective=f"{task.title}\n\n{task.description}", checks=task.required_checks, dependencies=dependencies,
                planned_jobs=planned_jobs,
                extra_constraints=_peer_collab_constraints(task),
            )
            rid = _runner_id(runner)
            assigned_runner_counts[rid] = assigned_runner_counts.get(rid, 0) + 1
            self._board_status(task.id, "running", active_attempt_id=attempt.task.attempt_id)
            return attempt

        def check_shard(
            task: BoardTask, attempt: _Attempt, shared_sha: str, *,
            use_shared_clone: bool = False, fallback_verify: bool = False, previous: VerifyResult | None = None,
        ) -> VerifyResult | None:
            commands = task.required_checks
            if not commands and fallback_verify and self.spec.verify_command.strip():
                commands = [self.spec.verify_command]
            if attempt.error or attempt.cancelled() or self._is_executor_aborted() or not commands:
                return None
            check = None
            with TemporaryDirectory(prefix="hflow-shard-check-") as root:
                checked = attempt
                mirrored_local = False
                if use_shared_clone:
                    work_dir = self._review_workspace(
                        attempt.task.work_dir, shared_sha, root, symlink_node_modules=True,
                    )
                    mirrored_local = _mirror_allowed_untracked(
                        attempt.task.work_dir, work_dir, task.allowed_paths,
                    )
                    checked = replace(attempt, task=replace(attempt.task, work_dir=work_dir))
                if previous is not None and previous.status == "fail" and previous.failed_targets:
                    prev_base_id = (previous.check_id or "").removesuffix("-fail-first")
                    matched: tuple[int, str, str, str] | None = None
                    for index, cmd in enumerate(commands, 1):
                        targeted = build_rerun_command(cmd, previous.failed_targets)
                        if not targeted or targeted == cmd:
                            continue
                        if not _command_matches_previous_fail_first(cmd, previous, targeted):
                            continue
                        if prev_base_id == f"shard-{index}":
                            matched = (index, cmd, prev_base_id, targeted)
                            break
                        if matched is None:
                            matched = (index, cmd, f"shard-{index}", targeted)
                    if matched is not None and not attempt.cancelled() and not self._is_executor_aborted():
                        matched_index, prev_base, base_id, targeted_cmd = matched
                        if len(commands) > 1 and matched_index > 1:
                            prereq_cmds = [*commands[:matched_index - 1], targeted_cmd]
                            prereq_ids = [
                                *(f"shard-{i}" for i in range(1, matched_index)),
                                f"{base_id}-fail-first",
                            ]
                            check = self._verify_sequence(
                                checked,
                                prereq_cmds,
                                check_ids=prereq_ids,
                                targeted=True,
                                use_cache=False,
                                clean_untracked=True,
                                force_local=mirrored_local,
                            )
                        else:
                            rerun_opts: dict[str, Any] = {"check_id": base_id}
                            if mirrored_local:
                                rerun_opts["force_local"] = True
                                rerun_opts["use_cache"] = False
                            check = self._rerun_failed_targets(
                                checked, prev_base, previous, **rerun_opts,
                            )
                        if (
                            check is not None
                            and not attempt.cancelled()
                            and (check.check_id or "").endswith("-fail-first")
                            and _is_stale_fail_first_result(check)
                        ):
                            check = None
                if check is None or check.passed:
                    if not (attempt.cancelled() or self._is_executor_aborted()):
                        if len(commands) == 1:
                            verify_opts: dict[str, Any] = {
                                "check_id": "shard-1",
                                "clean_untracked": True,
                            }
                            if mirrored_local:
                                verify_opts["force_local"] = True
                                verify_opts["use_cache"] = False
                            check = self._verify(checked, commands[0], **verify_opts)
                        else:
                            check = self._verify_sequence(
                                checked,
                                commands,
                                check_ids=[f"shard-{i}" for i in range(1, len(commands) + 1)],
                                use_cache=False,
                                clean_untracked=True,
                                force_local=mirrored_local,
                            )
                with attempt.cleanup_lock:
                    if check is not None and not attempt.cancelled() and not self._is_executor_aborted():
                        attempt.verification = check
                        if not check.passed:
                            if check.failure_domain == "remote_env_error":
                                attempt.error = _remote_verify_message(check)
                            else:
                                attempt.error = check.output_tail or f"Shard check failed: {check.command} ({check.status})"
                            self.ledger.update_attempt(attempt.task.attempt_id, status="failed", error=attempt.error)
            return check

        def _wave_budget() -> int:
            return self._compute_wave_budget(shared=shared)

        errors: dict[str, str] = {}
        infrastructure_failures: dict[str, dict[str, Any]] = {}
        accepted: list[str] = []

        def infrastructure_failure(attempt: _Attempt) -> bool:
            return attempt.verification is not None and attempt.verification.failure_domain == "remote_env_error"

        if not shared:
            min_quality_reliability = turbo.get("min_quality_reliability", DEFAULT_MIN_QUALITY_RELIABILITY)
            min_race_quality_score = float(turbo.get("min_race_quality_score", DEFAULT_MIN_RACE_QUALITY_SCORE))
            speculative_repair_min_score = turbo.get("speculative_repair_min_score", DEFAULT_SPECULATIVE_REPAIR_MIN_SCORE)
            speculative_repair_mode = turbo.get("speculative_repair_mode", DEFAULT_SPECULATIVE_REPAIR_MODE)

            def audit_repair(shard_task: BoardTask, attempt: _Attempt, verification: VerifyResult | None) -> None:
                family = self._attempt_family(attempt)
                auditor = self._different_runner(attempt.task.runner, reviewers, family=family)
                if attempt.cancelled():
                    return
                if not auditor:
                    self._event(
                        "speculative.audit_skipped",
                        task_id=attempt.task.task_id,
                        attempt_id=attempt.task.attempt_id,
                        runner=attempt.task.runner,
                        reason="no_independent_auditor",
                    )
                    return
                try:
                    verdict, _ = self._run_audit(
                        attempt, auditor, kind="candidate", mode="decompose", depth="strict",
                        verification=verification, exclude_families={family},
                        audit_scope={
                            "task_id": shard_task.id, "title": shard_task.title, "description": shard_task.description,
                            "allowed_paths": list(shard_task.allowed_paths),
                            "required_checks": list(shard_task.required_checks), "diff_base_sha": attempt.task.base_sha,
                        },
                    )
                except CancelledError:
                    if not attempt.cancelled():
                        raise
                    return
                with attempt.cleanup_lock:
                    if attempt.cancelled():
                        return
                    attempt.audit_verdict = verdict
                    payload = dict(
                        task_id=attempt.task.task_id, runner=attempt.task.runner,
                        attempt_id=attempt.task.attempt_id, passed=verdict.passed, score=verdict.score,
                        defects_count=len(verdict.defects or []),
                    )
                    self._event("speculative.audited", auditor_runner=verdict.auditor_runner or auditor, **payload)
                    score_ok, score_val = _valid_score(verdict.score)
                    if not verdict.passed:
                        attempt.error = f"Speculative repair audit failed: {verdict.summary or verdict.decision}"
                    elif not score_ok:
                        attempt.error = f"Speculative repair audit returned invalid quality score: {verdict.score!r}"
                    elif score_val is not None and score_val < min_race_quality_score:
                        attempt.error = (
                            f"Speculative repair audit quality score below minimum threshold "
                            f"({score_val:.2f} < {min_race_quality_score:.2f})"
                        )
                    if attempt.error:
                        self.ledger.update_attempt(attempt.task.attempt_id, status="failed", error=attempt.error)
                        self._event("speculative.rejected", reason=attempt.error, **payload)

            # Event-driven streaming DAG pipeline: as soon as any isolated shard finishes,
            # verify/merge/accept it (or launch an isolated retry concurrently) and immediately
            # unlock downstream dependents without waiting for unrelated slow siblings.
            def check_candidate(shard_task: BoardTask, shard_attempt: _Attempt) -> _Attempt:
                shard_verify = check_shard(
                    shard_task, shard_attempt, "", fallback_verify=True, previous=shard_attempt.previous_verification,
                )
                if (
                    not shard_attempt.error and not shard_attempt.cancelled()
                    and not self._is_executor_aborted() and not self.spec.qa_policy.skip_audit
                ):
                    audit_repair(shard_task, shard_attempt, shard_verify)
                shard_attempt.checked_at = time.monotonic_ns()
                if shard_attempt.error:
                    self._cleanup_attempt_worker(shard_attempt, prune_empty_worktree=not shard_attempt.cancelled())
                return shard_attempt

            def run_isolated_shard(shard_task: BoardTask, shard_attempt: _Attempt) -> _Attempt:
                if shard_attempt.cancel_requested is not None:
                    # Keep the repair runners fixed so quota failover cannot converge on one family.
                    self._run_worker(shard_attempt, preserve_worktree_on_quota=True)
                    reason = self._quota_failure_reason(shard_attempt) if shard_attempt.error else None
                    if reason and not shard_attempt.cancelled() and not self._is_executor_aborted():
                        node = shard_attempt.task.node
                        self._record_quota_exhaustion(
                            shard_attempt.task.runner, reason,
                            host_id=(node.id or node.host_alias) if node else "local",
                            telemetry_meta=self._attempt_telemetry_meta(shard_attempt),
                        )
                    return check_candidate(shard_task, shard_attempt)
                done_attempt = self._run_worker_with_failover(
                    shard_attempt,
                    pool=pool,
                    shared=False,
                    mode="decompose",
                    on_replace=lambda rep, tid=shard_task.id: self._board_status(
                        tid, "running", active_attempt_id=rep.task.attempt_id,
                    ),
                )
                with done_attempt.cleanup_lock:
                    if done_attempt.cancel_requested is not None:
                        is_hedged = True
                    else:
                        done_attempt.verifying = True
                        is_hedged = False
                if is_hedged:
                    return check_candidate(shard_task, done_attempt)
                check_shard(
                    shard_task, done_attempt, "", use_shared_clone=False,
                    fallback_verify=bool(done_attempt.task.feedback_text),
                    previous=shard_attempt.previous_verification,
                )
                self._cleanup_attempt_worker(done_attempt, prune_empty_worktree=bool(done_attempt.error))
                done_attempt.checked_at = time.monotonic_ns()
                return done_attempt

            pool_workers = max(1, _wave_budget())
            repair_limit = min(
                pool_workers, turbo.get("speculative_repair_runners", TURBO_SPECULATIVE_REPAIR_RUNNERS),
            )
            workers = ThreadPoolExecutor(max_workers=pool_workers)
            in_flight: dict[Future[Any], tuple[BoardTask, _Attempt, str, str, bool]] = {}
            dispatched_ids: set[str] = set()
            retried_ids: set[str] = set()
            first_errors: dict[str, str] = {}
            active_hosts: dict[str, int] = {}
            pending_repairs: deque[tuple[BoardTask, _Attempt, list[str]]] = deque()
            repair_groups: dict[str, list[_Attempt]] = {}
            qualified_repairs: dict[str, list[_Attempt]] = {}
            discarded: dict[str, Future[Any]] = {}
            completed_durations: list[float] = []
            hedged_ids: set[str] = set()
            try:
                hedge_min_secs = float(os.getenv("HFLOW_STRAGGLER_MIN_SECS", "60"))
            except ValueError:
                hedge_min_secs = 60.0

            def _submit_shard(
                shard_task: BoardTask,
                shard_attempt: _Attempt,
                *,
                is_retry: bool = False,
            ) -> None:
                host_key = shard_attempt.task.node.host_alias if shard_attempt.task.node is not None else "local"
                runner_key = _runner_id(shard_attempt.task.runner)
                fut = workers.submit(run_isolated_shard, shard_task, shard_attempt)
                in_flight[fut] = (shard_task, shard_attempt, host_key, runner_key, is_retry)
                active_hosts[host_key] = active_hosts.get(host_key, 0) + 1
                active_runner_counts[runner_key] = active_runner_counts.get(runner_key, 0) + 1

            def _release_shard(fut: Future[Any]) -> tuple[BoardTask, _Attempt, bool]:
                task, attempt, host_key, runner_key, is_retry = in_flight.pop(fut)
                active_hosts[host_key] -= 1
                active_runner_counts[runner_key] -= 1
                return task, attempt, is_retry

            def _prepare_retry(
                task: BoardTask, failed: _Attempt, runner: str,
                planned_jobs: dict[str, int], worktree: tuple[str, str] | None = None,
                *, fixed_runner: bool = False,
            ) -> _Attempt:
                checks = task.required_checks
                if not checks and self.spec.verify_command.strip():
                    checks = [self.spec.verify_command]
                retry = start(
                    replace(task, runner_hint=runner, required_checks=checks), sha, planned_jobs=planned_jobs,
                    prepared_worktree=worktree, force_isolated=True, fixed_runner=fixed_runner,
                )
                retry.task.feedback_text = _fail_first_feedback(failed.error, failed.verification)
                retry.previous_verification = failed.verification
                return retry

            def _repair_runners(failed: _Attempt) -> list[str]:
                runner = failed.task.runner
                if not turbo.get("speculative_repair") or repair_limit < 2 or _runner_id(runner) == "mock":
                    return [runner]
                unknown_families = {"", "unknown", "any", "mock"}
                family = self._attempt_family(failed).strip().lower()
                telemetry = self._quality_telemetry()
                with self._failover_lock:
                    exhausted_runners = set(self._exhausted_runners)
                    exhausted_buckets = set(self._exhausted_buckets)
                runner_buckets = {
                    candidate: resources_module.runner_quota_bucket(candidate, self._profiles) for candidate in pool
                }
                eligible = [
                    candidate for candidate in pool
                    if _runner_id(candidate) not in exhausted_runners and runner_buckets[candidate] not in exhausted_buckets
                ]
                quality_options = dict(
                    profiles=self._profiles, telemetry=telemetry, min_reliability=min_quality_reliability,
                    min_samples=DEFAULT_MIN_RELIABILITY_SAMPLES, allow_low_tier=False, family_fn=self._family,
                )
                candidates = resources_module.filter_quality_runners(
                    eligible, min_count=2, min_families=2, **quality_options,
                )
                samples, reliability = resources_module.runner_reliability_info(
                    runner, telemetry, profiles=self._profiles,
                )
                failed_qualified = (
                    family not in unknown_families and resources_module.runner_tier(runner, self._profiles) != "low"
                    and not (samples >= DEFAULT_MIN_RELIABILITY_SAMPLES and reliability < min_quality_reliability)
                )
                selected = [runner]
                families = {family, self._family(runner).strip().lower()}
                buckets = {runner_buckets.get(runner) or resources_module.runner_quota_bucket(runner, self._profiles)}
                if not failed_qualified:
                    replacements = [candidate for candidate in eligible if _runner_id(candidate) != _runner_id(runner)]
                    strict = resources_module.filter_quality_runners(replacements, **quality_options)
                    strict_families = {self._family(candidate).strip().lower() for candidate in strict}
                    if len(strict_families - unknown_families) >= 2:
                        candidates = strict
                        selected, families, buckets = [], set(), set()
                candidate_families = {candidate: self._family(candidate).strip().lower() for candidate in candidates}
                while len(selected) < repair_limit:
                    alternative = min(
                        (candidate for candidate in candidates if candidate not in selected
                         and candidate_families[candidate] not in families | unknown_families),
                        key=lambda candidate: runner_buckets[candidate] in buckets,
                        default=None,
                    )
                    if alternative is None:
                        break
                    selected.append(alternative)
                    families.add(candidate_families[alternative])
                    buckets.add(runner_buckets[alternative])
                return selected

            def _launch_repairs() -> None:
                while pending_repairs:
                    task, failed, runners = pending_repairs[0]
                    if len(runners) > pool_workers - len(in_flight):
                        return
                    pending_repairs.popleft()
                    prepared = (
                        self._prepare_worktrees_parallel([task.id] * len(runners), sha, integration_dir)
                        if turbo.get("parallel_worktree_prep") else [None] * len(runners)
                    )
                    planned = dict(active_hosts)
                    retries: list[_Attempt] = []
                    prep_error = failed.error
                    for runner, worktree in zip(runners, prepared):
                        try:
                            if isinstance(worktree, Exception):
                                raise worktree
                            if worktree is None:
                                worktree = self._worktree(task.id, sha, integration_dir)
                            retry = _prepare_retry(task, failed, runner, planned, worktree, fixed_runner=True)
                        except (OSError, RuntimeError, ValueError) as exc:
                            if isinstance(worktree, tuple):
                                _remove_repair_worktree(worktree[0])
                            prep_error = str(exc)
                            continue
                        node = retry.task.node
                        host = node.host_alias if node is not None else "local"
                        planned[host] = planned.get(host, 0) + 1
                        retries.append(retry)
                    if not retries:
                        errors[task.id] = prep_error
                        self._board_status(task.id, "failed")
                        continue
                    repair_groups[task.id] = retries
                    for retry in retries:
                        retry.cancel_requested = Event()
                    self._event("speculative.started", task_id=task.id, runners=[a.task.runner for a in retries])
                    for retry in retries:
                        _submit_shard(task, retry, is_retry=True)

            def _fill_ready_slots() -> None:
                _launch_repairs()
                if pending_repairs:
                    return  # Reserve free slots so the repair group can start together.
                cap = min(pool_workers, _wave_budget()) if turbo else _wave_budget()
                runnable = deque(t for t in self.memory.runnable_tasks(self.run_id) if t.id not in dispatched_ids)
                while runnable and len(in_flight) < cap:
                    batch = [runnable.popleft() for _ in range(min(len(runnable), cap - len(in_flight)))]
                    prepared = (
                        self._prepare_worktrees_parallel([task.id for task in batch], sha, integration_dir)
                        if len(batch) > 1 and turbo.get("parallel_worktree_prep") else [None] * len(batch)
                    )
                    for task, worktree in zip(batch, prepared):
                        try:
                            if isinstance(worktree, Exception):
                                raise worktree
                            attempt = start(task, sha, planned_jobs=dict(active_hosts), prepared_worktree=worktree)
                        except (OSError, RuntimeError, ValueError) as exc:
                            if in_flight and "No eligible fleet node" in str(exc):
                                # Remaining runnable tasks retry automatically as soon as a slot frees.
                                continue
                            dispatched_ids.add(task.id)
                            errors[task.id] = str(exc)
                            self._board_status(task.id, "failed")
                            continue
                        dispatched_ids.add(task.id)
                        _submit_shard(task, attempt)

            def _remove_repair_worktree(work_dir: str, attempt: _Attempt | None = None) -> None:
                salvage = self._salvage_losing_worktree_research(attempt, work_dir=work_dir)
                if not self._salvage_allows_worktree_removal(salvage):
                    self._warn_incomplete_research_salvage(work_dir, salvage)
                    return
                remove_worktree = getattr(self.executor, "_remove_worktree", None)
                try:
                    if callable(remove_worktree):
                        remove_worktree(work_dir, self.repo)
                    elif _is_repository(work_dir):
                        with prune.guarded_worktree_remove_lock(work_dir, ledger=self.ledger) as (
                            allowed_rm,
                            _block_reason,
                        ):
                            if allowed_rm:
                                _git(self.repo, "worktree", "remove", "--force", "--", work_dir)
                except (OSError, RuntimeError, subprocess.SubprocessError):
                    pass

            def _cleanup_repair(attempt: _Attempt) -> None:
                if self._cleanup_attempt_worker(attempt):
                    _remove_repair_worktree(attempt.task.work_dir, attempt)

            def _retire_repairs(siblings: list[_Attempt], *, reason: str = "speculative_repair_lost") -> None:
                futures = {id(entry[1]): future for future, entry in in_flight.items()}
                for sibling in siblings:
                    attempt_id = sibling.task.attempt_id
                    if attempt_id in discarded:
                        continue
                    future = futures.get(id(sibling))
                    if future is None:
                        _cleanup_repair(sibling)
                        continue
                    try:
                        with sibling.cleanup_lock:
                            if not future.done():
                                assert sibling.cancel_requested is not None
                                sibling.cancel_requested.set()
                                discarded[attempt_id] = future
                                self.ledger.update_attempt(attempt_id, status="cancelled", error=reason)
                    finally:
                        _release_shard(future)
                        if attempt_id in discarded:
                            future.cancel()
                            try:
                                self._cleanup_attempt_worker(sibling, prune_empty_worktree=False)
                            finally:
                                # A running verification or audit may still need the worktree.
                                future.add_done_callback(lambda _, attempt=sibling: _cleanup_repair(attempt))
                        else:
                            _cleanup_repair(sibling)

            def _is_early_eligible(attempt: _Attempt) -> bool:
                verdict = attempt.audit_verdict
                if verdict is None or not verdict.passed or verdict.defects:
                    return False
                score_ok, score_val = _valid_score(verdict.score)
                return score_ok and score_val is not None and score_val >= speculative_repair_min_score

            def _repair_selection_mode(passing: list[_Attempt], live_siblings: bool) -> str:
                if not passing:
                    return ""
                if speculative_repair_mode == "best_of_all":
                    return "" if live_siblings else "best_of_all"
                if self.spec.qa_policy.skip_audit:
                    return "skip_audit"
                if not live_siblings:
                    return "quality_gated_best"
                if any(_is_early_eligible(attempt) for attempt in passing):
                    return "quality_gated_early"
                return ""

            def _best_repair(passing: list[_Attempt]) -> _Attempt:
                telemetry = self._quality_telemetry()

                def rank(attempt: _Attempt) -> tuple[float, int, int, float, int]:
                    verdict = attempt.audit_verdict
                    score_ok, score_val = _valid_score(verdict.score) if verdict is not None else (True, None)
                    score = score_val if (score_ok and score_val is not None) else -1.0
                    defects = len(verdict.defects or []) if verdict is not None else 0
                    tier_rank, neg_rel = self._runner_quality_rank(attempt.task.runner, telemetry)
                    return (-score, defects, tier_rank, neg_rel, attempt.checked_at)

                return min(passing, key=rank)

            def _hedge_delay() -> float | None:
                # Trigger lightweight quality-gated straggler hedge when >= 75% of shards
                # (>= 4 total) are already accepted, keeping at most one active hedge at a time.
                if (len(records) < 4 or len(accepted) * 4 < len(records) * 3 or not in_flight
                        or any(tid in repair_groups for tid in hedged_ids)
                        or not completed_durations or pool_workers < 2 or self.spec.qa_policy.skip_audit
                        or not math.isfinite(hedge_min_secs) or hedge_min_secs < 0):
                    return None
                threshold = max(hedge_min_secs, 2 * median(completed_durations))
                now_mono = time.monotonic()
                eligible_slow: list[tuple[float, BoardTask, _Attempt]] = []
                soonest_wait: float | None = None
                for future, (cand_task, cand_attempt, _, _, is_retry) in in_flight.items():
                    node = cand_attempt.task.node
                    if (future.done() or is_retry or cand_task.id in hedged_ids
                            or cand_task.id in repair_groups or _runner_id(cand_attempt.task.runner) == "mock"
                            or (node and not node.is_local)
                            or not (cand_task.required_checks or self.spec.verify_command)):
                        continue
                    if not cand_attempt.started_at:
                        soonest_wait = 1.0 if soonest_wait is None else min(soonest_wait, 1.0)
                        continue
                    elapsed = now_mono - cand_attempt.started_at
                    if elapsed <= threshold:
                        wait_left = max(0.01, threshold - elapsed)
                        soonest_wait = wait_left if soonest_wait is None else min(soonest_wait, wait_left)
                        continue
                    eligible_slow.append((elapsed, cand_task, cand_attempt))
                if not eligible_slow or _wave_budget() < 2:
                    return soonest_wait
                telemetry = self._quality_telemetry()
                healthy_pool = resources_module.filter_quality_runners(
                    pool, profiles=self._profiles, telemetry=telemetry, min_reliability=min_quality_reliability,
                )
                healthy_pool = [r for r in healthy_pool if not is_degraded(r) and self._different_runner(r, reviewers)]
                # Try longest-running eligible straggler shards in descending elapsed order so
                # an already-verifying longest shard never blocks hedging a remaining straggler.
                for elapsed, task, slow in sorted(eligible_slow, key=lambda item: item[0], reverse=True):
                    if slow.handle is None or slow.sha or slow.verifying:
                        continue
                    # A remote worktree's current HEAD is not observable here. For local worktrees
                    # check the actual commit, not the eventual result or an uncommitted snapshot.
                    head = _git(slow.task.work_dir, "rev-parse", "HEAD")
                    if head.returncode or head.stdout.strip() != slow.task.base_sha:
                        continue
                    family = self._attempt_family(slow)
                    if not self._different_runner(slow.task.runner, reviewers, family=family):
                        continue
                    alternate = self._pick_failover_runner(
                        slow.task.runner, healthy_pool, tried_runners={_runner_id(slow.task.runner)},
                        exclude_families={family}, require_known_family=True,
                    )
                    if not alternate:
                        continue
                    worktree = None
                    try:
                        worktree = self._worktree(task.id, slow.task.base_sha, integration_dir)
                        # Teardown and ordinary-verification transition share this lock. Never
                        # convert a shard after it has entered ordinary verification.
                        with slow.cleanup_lock:
                            head = _git(slow.task.work_dir, "rev-parse", "HEAD")
                            if (
                                slow.verifying
                                or slow.handle is None
                                or slow.sha
                                or head.returncode
                                or head.stdout.strip() != slow.task.base_sha
                            ):
                                _remove_repair_worktree(worktree[0])
                                continue
                            backup = start(
                                replace(task, runner_hint=alternate), slow.task.base_sha, planned_jobs=dict(active_hosts),
                                prepared_worktree=worktree, fixed_runner=True,
                            )
                            slow.cancel_requested = Event()
                            backup.cancel_requested = Event()
                    except Exception as exc:
                        if worktree:
                            _remove_repair_worktree(worktree[0])
                        self._event("straggler.skipped", task_id=task.id, reason=str(exc)[:240])
                        continue
                    hedged_ids.add(task.id)
                    repair_groups[task.id] = [slow, backup]
                    self._event("straggler.hedged", task_id=task.id, runners=[slow.task.runner, alternate],
                                elapsed_secs=elapsed, threshold_secs=threshold)
                    _submit_shard(task, backup, is_retry=True)
                    return None
                return soonest_wait

            try:
                _fill_ready_slots()
                while in_flight:
                    delay = _hedge_delay()
                    if delay is None:
                        done_futs, _ = wait_futures(list(in_flight), return_when=FIRST_COMPLETED)
                    else:
                        done_futs, _ = wait_futures(list(in_flight), timeout=delay, return_when=FIRST_COMPLETED)
                    if not done_futs:
                        continue
                    ordered_done = sorted(done_futs, key=lambda f: (in_flight[f][0].id, in_flight[f][1].checked_at))
                    for fut in ordered_done:
                        if fut not in in_flight:  # A winner may have retired another completed future.
                            continue
                        task, orig_attempt, is_retry = _release_shard(fut)
                        attempt = orig_attempt
                        speculative = orig_attempt.cancel_requested is not None
                        try:
                            try:
                                attempt = fut.result()
                            except (OSError, RuntimeError, ValueError) as exc:
                                if not speculative:
                                    raise
                                attempt = orig_attempt
                                attempt.error = str(exc) or type(exc).__name__
                                self.ledger.update_attempt(attempt.task.attempt_id, status="failed", error=attempt.error)
                                self._cleanup_attempt_worker(attempt)
                            if (
                                not is_retry
                                and not speculative
                                and attempt.error
                                and task.id not in retried_ids
                                and self.spec.qa_policy.enable_auto_escalation
                                and not infrastructure_failure(attempt)
                                and not self._quota_failure_reason(attempt)
                            ):
                                retried_ids.add(task.id)
                                first_errors[task.id] = attempt.error
                                runners = _repair_runners(attempt)
                                if len(runners) > 1:
                                    pending_repairs.append((task, attempt, runners))
                                    continue
                                retry_attempt = _prepare_retry(task, attempt, attempt.task.runner, dict(active_hosts))
                                _submit_shard(task, retry_attempt, is_retry=True)
                                continue
                            repair_siblings: list[_Attempt] = []
                            failed_repairs = [attempt]
                            selection_mode = ""
                            if speculative:
                                passing = qualified_repairs.setdefault(task.id, [])
                                if not attempt.error:
                                    passing.append(attempt)
                                live_siblings = [f for f, entry in in_flight.items() if entry[0].id == task.id]
                                # Consider siblings that have already finished before making an early selection.
                                if any(f.done() for f in live_siblings):
                                    continue
                                selection_mode = _repair_selection_mode(passing, bool(live_siblings))
                                if live_siblings and not selection_mode:
                                    continue
                                group = repair_groups[task.id]
                                if selection_mode:
                                    pool_for_pick = (
                                        [candidate for candidate in passing if _is_early_eligible(candidate)]
                                        if selection_mode == "quality_gated_early"
                                        else passing
                                    )
                                    attempt = _best_repair(pool_for_pick)
                                    repair_siblings = [repair for repair in group if repair is not attempt]
                                else:
                                    failed_repairs = group
                                    attempt = next((item for item in group if infrastructure_failure(item)), attempt)
                                    _retire_repairs(group)
                                    repair_groups.pop(task.id)
                                    qualified_repairs.pop(task.id)
                            if is_retry and attempt.error:
                                first_err = first_errors.get(task.id, "")
                                fingerprint = compute_error_fingerprint(first_err) if first_err else ""
                                repeated_failure = next((
                                    retry for retry in failed_repairs
                                    if not infrastructure_failure(retry) and compute_error_fingerprint(retry.error) == fingerprint
                                ), None) if fingerprint else None
                                if repeated_failure is not None:
                                    self._worker_event(
                                        "escalation.triggered", repeated_failure, next_mode="pair",
                                        reason="same_shard_failure_after_retry",
                                        error_fingerprint=fingerprint,
                                    )
                            if attempt.error:
                                raise RuntimeError(attempt.error)
                            try:
                                if repair_siblings:
                                    _retire_repairs(repair_siblings)
                                pre_merge_sha = sha
                                self._merge_shard(attempt, integration_dir)
                                sha = self._snapshot(integration_dir, fallback=sha)
                                changed_files = _shard_changed_files(integration_dir, pre_merge_sha, sha)
                                records[task.id].accepted_sha = attempt.sha
                                handoffs[task.id] = _build_dependency_handoff(task, attempt, changed_files)
                                accepted_fields = {"active_attempt_id": attempt.task.attempt_id} if speculative else {}
                                self._board_status(task.id, "accepted", accepted_sha=attempt.sha, **accepted_fields)
                                accepted.append(task.id)
                                if attempt.started_at and attempt.checked_at:
                                    completed_durations.append(attempt.checked_at / 1e9 - attempt.started_at)
                                if speculative:
                                    loser_runners = [sibling.task.runner for sibling in repair_siblings]
                                    verdict = attempt.audit_verdict
                                    self._event(
                                        "speculative.won", task_id=task.id, winner_runner=attempt.task.runner,
                                        loser_runner=next(iter(loser_runners), None), loser_runners=loser_runners,
                                        winner_score=verdict.score if verdict is not None else None,
                                        selection_mode=selection_mode,
                                    )
                            finally:
                                if speculative:
                                    self._cleanup_attempt_worker(attempt)
                            if speculative:
                                repair_groups.pop(task.id)
                                qualified_repairs.pop(task.id)
                        except (OSError, RuntimeError, ValueError) as exc:
                            if task.id in repair_groups:
                                _retire_repairs(repair_groups[task.id])
                                repair_groups.pop(task.id)
                                qualified_repairs.pop(task.id, None)
                            errors[task.id] = str(exc)
                            if infrastructure_failure(attempt):
                                infrastructure_failures[task.id] = attempt.verification.to_dict()
                            self._board_status(task.id, "failed")
                    _fill_ready_slots()
            except BaseException as exc:
                try:
                    if not isinstance(exc, (KeyboardInterrupt, SystemExit)) and not self._is_executor_aborted():
                        for group in repair_groups.values():
                            _retire_repairs(group, reason="interrupted")
                finally:
                    self._abort_pool(workers, [*in_flight, *discarded.values()])
                raise
            else:
                workers.shutdown(wait=all(future.done() for future in discarded.values()))
        else:
            # Shared-workspace mode: run wave workers concurrently, pin shared_sha, then run
            # shard checks and isolated auto-escalation retries in parallel across failed shards.
            while all_ready := self.memory.runnable_tasks(self.run_id):
                wave_cap = _wave_budget()
                ready = all_ready[:wave_cap]
                planned_jobs: dict[str, int] = {}
                jobs = []
                wave_runners: list[str] = []
                for task in ready:
                    try:
                        attempt = start(task, sha, planned_jobs=planned_jobs)
                        host_key = attempt.task.node.host_alias if attempt.task.node is not None else "local"
                        planned_jobs[host_key] = planned_jobs.get(host_key, 0) + 1
                        r_key = _runner_id(attempt.task.runner)
                        active_runner_counts[r_key] = active_runner_counts.get(r_key, 0) + 1
                        wave_runners.append(r_key)
                        jobs.append((task, attempt))
                    except (OSError, RuntimeError, ValueError) as exc:
                        if jobs and "No eligible fleet node" in str(exc):
                            continue
                        errors[task.id] = str(exc)
                        self._board_status(task.id, "failed")
                if not jobs:
                    break

                def run_shared_shard(shard_task: BoardTask, shard_attempt: _Attempt) -> _Attempt:
                    return self._run_worker_with_failover(
                        shard_attempt,
                        pool=pool,
                        shared=True,
                        mode="decompose",
                        on_replace=lambda rep, tid=shard_task.id: self._board_status(
                            tid, "running", active_attempt_id=rep.task.attempt_id,
                        ),
                    )

                workers = ThreadPoolExecutor(max_workers=max(1, len(jobs)))
                completed_jobs: list[tuple[BoardTask, _Attempt | None, Exception | None]] = []
                futures: list[tuple[BoardTask, Future[Any]]] = []
                try:
                    futures = [(task, workers.submit(run_shared_shard, task, attempt)) for task, attempt in jobs]
                    for task, future in futures:
                        try:
                            completed_jobs.append((task, future.result(), None))
                        except Exception as exc:
                            completed_jobs.append((task, None, exc))
                except BaseException:
                    self._abort_pool(workers, [f for _, f in futures])
                    raise
                else:
                    workers.shutdown(wait=True)
                finally:
                    for r_key in wave_runners:
                        active_runner_counts[r_key] = max(0, active_runner_counts.get(r_key, 1) - 1)

                prev_wave_sha = sha
                shared_sha = self._snapshot(integration_dir, fallback=sha)
                for _, attempt, exc in completed_jobs:
                    if exc is None and attempt is not None and not attempt.error:
                        attempt.sha = shared_sha
                        self.ledger.update_attempt(attempt.task.attempt_id, subject_sha=shared_sha)

                # Run isolated shard verification clones concurrently across the wave.
                def _verify_and_cleanup(task: BoardTask, attempt: _Attempt) -> _Attempt:
                    check_shard(task, attempt, shared_sha, use_shared_clone=True)
                    self._cleanup_attempt_worker(attempt, prune_empty_worktree=bool(attempt.error))
                    return attempt

                check_targets = [(task, attempt) for task, attempt, exc in completed_jobs if exc is None and attempt is not None]
                check_errors: dict[str, Exception] = {}
                if len(check_targets) > 1:
                    check_pool = ThreadPoolExecutor(max_workers=len(check_targets))
                    check_futs: list[tuple[BoardTask, Future[Any]]] = []
                    try:
                        check_futs = [(t, check_pool.submit(_verify_and_cleanup, t, a)) for t, a in check_targets]
                        for ct, fut in check_futs:
                            try:
                                fut.result()
                            except Exception as exc:
                                check_errors[ct.id] = exc
                    except BaseException:
                        self._abort_pool(check_pool, [f for _, f in check_futs])
                        raise
                    else:
                        check_pool.shutdown(wait=True)
                elif len(check_targets) == 1:
                    ct, ca = check_targets[0]
                    try:
                        _verify_and_cleanup(ct, ca)
                    except Exception as exc:
                        check_errors[ct.id] = exc

                # Launch isolated retries concurrently for any failed shards eligible for escalation.
                retry_specs: list[tuple[BoardTask, _Attempt, str]] = []
                retry_attempts: dict[str, tuple[_Attempt | None, str, Exception | None]] = {}
                wave_modified = False
                for task, attempt, exc in completed_jobs:
                    if (
                        exc is None
                        and task.id not in check_errors
                        and attempt is not None
                        and attempt.error
                        and self.spec.qa_policy.enable_auto_escalation
                        and not infrastructure_failure(attempt)
                        and not self._quota_failure_reason(attempt)
                    ):
                        first_error = attempt.error
                        wave_modified = True
                        retry = start(
                            replace(task, runner_hint=attempt.task.runner),
                            shared_sha or sha,
                            force_isolated=True,
                        )
                        retry.task.feedback_text = _fail_first_feedback(first_error, attempt.verification)
                        retry.previous_verification = attempt.verification
                        retry_specs.append((task, retry, first_error))

                if retry_specs:
                    def _run_shared_retry(r_task: BoardTask, r_attempt: _Attempt) -> _Attempt:
                        done_retry = self._run_worker_with_failover(
                            r_attempt,
                            pool=pool,
                            shared=False,
                            mode="decompose",
                            on_replace=lambda rep, tid=r_task.id: self._board_status(
                                tid, "running", active_attempt_id=rep.task.attempt_id,
                            ),
                        )
                        check_shard(
                            r_task, done_retry, done_retry.sha,
                            use_shared_clone=False, fallback_verify=True,
                            previous=r_attempt.previous_verification,
                        )
                        self._cleanup_attempt_worker(done_retry, prune_empty_worktree=bool(done_retry.error))
                        return done_retry

                    retry_pool = ThreadPoolExecutor(max_workers=len(retry_specs))
                    retry_futs: list[tuple[BoardTask, str, Future[Any]]] = []
                    try:
                        retry_futs = [
                            (rt, first_err, retry_pool.submit(_run_shared_retry, rt, ra))
                            for rt, ra, first_err in retry_specs
                        ]
                        for rt, first_err, rf in retry_futs:
                            try:
                                retry_attempts[rt.id] = (rf.result(), first_err, None)
                            except Exception as exc:
                                retry_attempts[rt.id] = (None, first_err, exc)
                    except BaseException:
                        self._abort_pool(retry_pool, [f for _, _, f in retry_futs])
                        raise
                    else:
                        retry_pool.shutdown(wait=True)

                wave_changed = _shard_changed_files(integration_dir, prev_wave_sha, shared_sha)
                for task, attempt, exc in completed_jobs:
                    try:
                        if exc is not None:
                            raise exc
                        if task.id in check_errors:
                            raise check_errors[task.id]
                        assert attempt is not None
                        from_retry = False
                        if task.id in retry_attempts:
                            retry_done, first_error, retry_exc = retry_attempts[task.id]
                            if retry_exc is not None:
                                raise retry_exc
                            assert retry_done is not None
                            attempt = retry_done
                            from_retry = True
                            if (attempt.error and not infrastructure_failure(attempt)
                                    and compute_error_fingerprint(attempt.error) == compute_error_fingerprint(first_error)):
                                self._worker_event(
                                    "escalation.triggered", attempt, next_mode="pair",
                                    reason="same_shard_failure_after_retry",
                                    error_fingerprint=compute_error_fingerprint(attempt.error),
                                )
                        if attempt.error:
                            raise RuntimeError(attempt.error)
                        shard_changed = list(wave_changed)
                        if from_retry:
                            pre_m = self._snapshot(integration_dir, fallback=shared_sha or sha)
                            self._merge_shard(attempt, integration_dir)
                            post_m = self._snapshot(integration_dir, fallback=pre_m)
                            shard_changed = _shard_changed_files(integration_dir, pre_m, post_m) or shard_changed
                        records[task.id].accepted_sha = attempt.sha
                        handoffs[task.id] = _build_dependency_handoff(task, attempt, shard_changed)
                        self._board_status(task.id, "accepted", accepted_sha=attempt.sha)
                        accepted.append(task.id)
                    except (OSError, RuntimeError, ValueError) as exc:
                        errors[task.id] = str(exc)
                        if attempt is not None and infrastructure_failure(attempt):
                            infrastructure_failures[task.id] = attempt.verification.to_dict()
                        self._board_status(task.id, "failed")
                sha = self._snapshot(integration_dir, fallback=sha) if wave_modified else (shared_sha or sha)

        board = self.ledger.get_board(self.run_id)
        blocked = [task.id for task in board.tasks if task.status in ("queued", "runnable")]
        for task_id in blocked:
            self._board_status(task_id, "blocked")
        context.update(tasks=self.ledger.get_board(self.run_id).to_dict()["tasks"], failed_tasks=errors, blocked_tasks=blocked)
        partial: dict[str, Any] = {}
        if integration_dir:
            partial["work_dir"] = integration_dir
        if branch:
            partial["branch"] = branch
        if infrastructure_failures:
            return {**context, "ok": False, "passed": False, "reason": "remote_env_error", "subject_sha": sha,
                    "failure_domain": "remote_env_error", "infrastructure_failures": infrastructure_failures,
                    **partial}
        if errors or blocked:
            return {**context, "ok": False, "passed": False, "reason": "shards_failed", "subject_sha": sha, **partial}

        integration_runner = (
            source.task.runner
            if source is not None and (exclude_families or require_known_family)
            else self._primary(pool)
        )
        if (
            (require_known_family and self._family(integration_runner) in ("", "unknown", "mock"))
            or (exclude_families and self._family(integration_runner) in exclude_families)
        ):
            alt_strict = self._pick_failover_runner(
                integration_runner,
                pool,
                tried_runners=set(),
                tried_buckets=set(),
                exclude_families=exclude_families,
                require_known_family=require_known_family,
            )
            if alt_strict:
                integration_runner = alt_strict
        if self.spec.qa_policy.enable_quota_failover:
            with self._failover_lock:
                primary_exhausted = _runner_id(integration_runner) in self._exhausted_runners
            if primary_exhausted:
                alt = self._pick_failover_runner(
                    integration_runner,
                    pool,
                    tried_runners={_runner_id(integration_runner)},
                    tried_buckets=set(),
                    exclude_families=exclude_families,
                    require_known_family=require_known_family,
                )
                if alt:
                    integration_runner = alt
        integration = _Attempt(WorkerTask(
            "integration", integration_runner, integration_dir, branch=branch, paths=list(self.spec.paths),
            role="integrator", run_id=self.run_id, task_id=self.spec.task_id, base_sha=self.base_sha,
        ), sha=sha)
        return self._qa_closeout(
            integration,
            reviewers,
            included_tasks=accepted,
            context=context,
            exclude_families=exclude_families,
            require_known_family=require_known_family,
        )
