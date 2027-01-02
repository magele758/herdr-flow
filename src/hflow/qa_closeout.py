"""Risk-based QA and Git closeout for hflow v2."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import inspect
import math
import ntpath
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import time
from typing import Any, Callable, Mapping, Sequence

try:
    from . import repo_rules, research
    from .contracts import (
        VERIFY_STATUSES, VERDICT_DECISIONS, AuditVerdict, CloseoutResult, EventEmitter,
        ExecutionSpec, VerifyResult, execution_profile_config,
    )
    from .model_stack import CatalogSnapshot, ModelStack, detect_model_family
except ImportError:
    import repo_rules
    import research
    from contracts import (
        VERIFY_STATUSES, VERDICT_DECISIONS, AuditVerdict, CloseoutResult, EventEmitter,
        ExecutionSpec, VerifyResult, execution_profile_config,
    )
    from model_stack import CatalogSnapshot, ModelStack, detect_model_family


HETEROGENEOUS_AUDIT_PAIRS = {
    "codex": "claude",
    "claude": "codex",
    "grok": "agy",
    "cursor-mid": "claude",
    "cursor-low": "claude",
    "cursor-high": "codex",
    "cursor-sonnet": "codex",
    "cursor-glm": "grok",
    "agy": "codex",
    "omp": "codex",
    "omp-glm": "grok",
    "glm-5.3": "grok",
}

_FIX_ALTERNATIVES = {"grok": "cursor-mid", "cursor-mid": "grok",
                     "codex": "claude", "claude": "codex"}


def _static_runner_family(runner: str) -> str:
    raw = (runner or "").strip()
    name, _, model = raw.lower().partition(":")
    if model:
        family = detect_model_family(raw.partition(":")[2])
        if family != "unknown":
            return family
        return model.split("/")[-1]
    if name in {"omp", "cursor-mid", "cursor-low", "cursor", "cursor-agent", "grok-cli",
                "mid", "mid-auto", "grok-auto", "grok-balance", "grok-mid"}:
        return "grok"
    if name in {"cursor-high", "cursor-sonnet", "cursor-opus", "opus", "sonnet"}:
        return "claude"
    if name in {"cursor-glm", "omp-glm"} or name.startswith("glm"):
        return "glm"
    if name in {"codex", "agy"}:
        return {"codex": "openai", "agy": "gemini"}[name]
    detected = detect_model_family(raw)
    return detected if detected != "unknown" else name


def _family_stack(stack: Any, config: Mapping[str, Any] | None) -> Any:
    if stack is not None:
        return stack
    if config is None:
        return None
    return ModelStack(config=dict(config), catalog=CatalogSnapshot())


def _resolved_model_family(
    runner: str,
    *,
    stack: Any = None,
    config: Mapping[str, Any] | None = None,
    ledger: Any = None,
    host_id: str = "local",
) -> str:
    """Family of a bare slot after ModelStack resolution. Empty when unresolved."""
    active = _family_stack(stack, config)
    if active is None:
        return ""
    resolve = getattr(active, "resolve_slot", None)
    if not callable(resolve):
        return ""
    raw = (runner or "").strip()
    ex = None
    runner_exec = getattr(active, "runner_executor", None)
    if callable(runner_exec):
        try:
            ex = runner_exec(raw)
        except Exception:
            ex = None
        if ex is not None and not str(ex[1].get("model_flag") or "").strip():
            raw_native_fn = getattr(active, "raw_native_default", None)
            native_fam_fn = getattr(active, "native_model_family", None)
            if callable(raw_native_fn) and callable(native_fam_fn):
                try:
                    native_mid, _ = raw_native_fn(ex[0])
                    rule_fam = (ex[2].family or "").strip().lower() if ex[2] is not None else ""
                    default_fam = (
                        "unknown"
                        if rule_fam == "any"
                        else str(ex[1].get("default_family") or "unknown")
                    )
                    fam = str(
                        native_fam_fn(
                            ex[0],
                            native_mid,
                            default_family=default_fam,
                        )
                        or ""
                    ).strip().lower()
                    if fam:
                        return fam
                except Exception:
                    pass
    try:
        resolved = resolve(raw)
    except Exception:
        return ""
    if ledger is not None and ":" not in raw and ex is not None and ex[2] is not None:
        try:
            from . import model_stack, v1_driver
            eff_canary = model_stack.effective_canary_rule(active, ex[2], resolved=resolved)
            if eff_canary is not None:
                resolved, _ = v1_driver.resolve_canary_backoff_fallback(
                    active, ex[2].slot, ex[0], eff_canary, resolved, ledger, host_id=host_id or "local",
                )
        except Exception:
            pass
    family = str(getattr(resolved, "model_family", "") or "").strip().lower()
    if not family:
        return ""
    if family in ("unknown", "any"):
        # Preserve explicit "unknown" from live Claude proxy aliases or `family="any"` slots instead of static CLI fallback.
        if (
            str(getattr(resolved, "cli", "") or "").strip().lower() == "claude"
            or (ex is not None and ex[2] is not None and (ex[2].family or "").strip().lower() == "any")
        ):
            return "unknown"
        return ""
    return family


class _ExplicitAliasStack:
    """Resolve explicit ``cli:model`` ids against the live stack.

    Bare slots still raise so callers keep the static family table unless they
    passed their own ``ModelStack``.
    """

    def __init__(self) -> None:
        self._stack: ModelStack | None = None

    def resolve_slot(self, runner: str, **_kwargs: Any):
        raw = (runner or "").strip()
        if ":" not in raw:
            raise KeyError(raw)
        if self._stack is None:
            self._stack = ModelStack()
        return self._stack.resolve_slot(raw, refresh=False)


def _audit_resolution_stack(stack: Any, config: Mapping[str, Any] | None) -> Any:
    active = _family_stack(stack, config)
    if active is not None:
        return active
    return _ExplicitAliasStack()


def runner_family(
    runner: str,
    *,
    stack: Any = None,
    config: Mapping[str, Any] | None = None,
    ledger: Any = None,
    host_id: str = "local",
) -> str:
    """Return the model family for a runner.

    Bare slots use ``stack`` or ``config`` via ``ModelStack.resolve_slot`` when
    one is supplied, and otherwise keep the historical static table. An explicit
    ``cli:model`` id such as ``claude:sonnet`` uses the same resolver so a catalog
    proxy binding (openai, glm, ...) wins over the static leaf name.
    """
    raw = (runner or "").strip()
    _name, sep, model = raw.partition(":")
    if sep and model.strip():
        active = _family_stack(stack, config)
        if active is None:
            active = ModelStack()
        resolved = _resolved_model_family(raw, stack=active, ledger=ledger, host_id=host_id)
        if resolved:
            return resolved
        return _static_runner_family(raw)
    resolved = _resolved_model_family(raw, stack=stack, config=config, ledger=ledger, host_id=host_id)
    if resolved:
        return resolved
    return _static_runner_family(raw)


def select_audit_runner(
    primary_runner: str,
    available: list[str] | None = None,
    *,
    stack: Any = None,
    config: Mapping[str, Any] | None = None,
) -> str:
    primary = primary_runner.strip().lower()
    active = _family_stack(stack, config)

    def family_of(candidate: str) -> str:
        return runner_family(candidate, stack=active)

    family = family_of(primary_runner)
    preferred = HETEROGENEOUS_AUDIT_PAIRS.get(primary)
    if preferred is None:
        preferred = {"openai": "claude", "claude": "codex", "gemini": "codex",
                     "glm": "grok", "grok": "agy"}.get(family, "codex")
    pool = list(available) if available is not None else [preferred, *HETEROGENEOUS_AUDIT_PAIRS]
    if preferred in pool and preferred != primary and family_of(preferred) != family:
        return preferred
    for candidate in pool:
        if candidate.strip().lower() != primary and family_of(candidate) != family:
            return candidate
    # Every candidate shares the primary family. Returning another slot would
    # claim a heterogeneous audit that never happened.
    return primary_runner


_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_TIMESTAMP = re.compile(
    r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?"
    r"|\b\d{2}:\d{2}:\d{2}(?:[.,]\d+)?\b"
)
_PATH = re.compile(r"""(?<![\w:])(?:[A-Za-z]:[\\/]|[~.]?[\\/]|\.\.[\\/]|[\w.-]+[\\/])(?:[^\s"'<>|,;:()]+)""")
_LOCATION = re.compile(r"(?i)\b(line|column)\s+\d+|:\d+(?::\d+)?\b|\(\d+,\s*\d+\)")
_DURATION = re.compile(r"\b\d+(?:\.\d+)?\s*(?:ms|s|sec|seconds?)\b")
_ERROR_LINE = re.compile(r"(?i)\b(?:\w*error|\w*exception|fail\w*|fatal|panic|defect)\b")


def compute_error_fingerprint(text: str) -> str:
    cleaned = _ANSI.sub("", text)
    cleaned = _TIMESTAMP.sub("<time>", cleaned)
    cleaned = _PATH.sub("<path>", cleaned)
    cleaned = _LOCATION.sub(lambda match: (match[1] or "") + " <line>", cleaned)
    cleaned = _DURATION.sub("<duration>", cleaned)
    lines = [line.strip() for line in cleaned.splitlines() if line.strip()]
    signature = " ".join(" ".join(line.lower().split())
                         for line in (list(filter(_ERROR_LINE.search, lines)) or lines))
    return hashlib.sha256(signature.encode("utf-8")).hexdigest()


def next_escalation_action(
    current_mode: str, primary_runner: str, consecutive_same_error: int, total_round: int,
    *, stagnant_rounds: int = 0, plateau_switch_rounds: int = 2,
) -> dict | None:
    if consecutive_same_error >= 4 or total_round in (4, 7):
        next_mode = "pair" if current_mode in ("solo", "decompose", "relay") else "race"
        reason = (f"Same error in {consecutive_same_error} consecutive rounds"
                  if consecutive_same_error >= 4 else f"QA reached round {total_round}")
        return {
            "action": "escalate_formation",
            "next_mode": next_mode,
            "next_runner": _FIX_ALTERNATIVES.get(primary_runner) or select_audit_runner(primary_runner),
            "reason": reason,
        }
    if plateau_switch_rounds > 0 and stagnant_rounds == plateau_switch_rounds:
        reason = f"QA score plateaued for {stagnant_rounds} rounds"
    elif consecutive_same_error == 2:
        reason = "Same error in two consecutive rounds"
    else:
        return None
    return {
        "action": "switch_runner",
        "next_runner": _FIX_ALTERNATIVES.get(primary_runner) or select_audit_runner(primary_runner),
        "reason": reason,
    }


def _qa_risk(spec: ExecutionSpec) -> str:
    # ExecutionSpec.from_dict synchronizes these fields. Direct construction can set either.
    return spec.risk_tier if spec.qa_policy.risk_tier == "medium" else spec.qa_policy.risk_tier


def _output_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    return "" if value is None else str(value)


def _verify_result(result: Any) -> tuple[str, str]:
    if isinstance(result, VerifyResult):
        result = result.to_dict()
    if isinstance(result, dict):
        output = result.get("output_tail") or result.get("output") or "\n".join(
            _output_text(result.get(key)) for key in ("stdout", "stderr") if result.get(key)
        )
        if "status" in result:
            status = result["status"]
            return (status if status in VERIFY_STATUSES else "error"), _output_text(output)
        if "passed" in result or "ok" in result:
            outcome = result.get("passed", result.get("ok"))
            result = (outcome if isinstance(outcome, bool) else None, output)
        else:
            result = (result.get("returncode"), output)
    elif hasattr(result, "returncode"):
        output = "\n".join(
            _output_text(part) for part in (getattr(result, "stdout", None), getattr(result, "stderr", None))
            if part
        )
        result = (result.returncode, output)
    if not isinstance(result, tuple):
        result = (result, "")
    if len(result) != 2:
        return "error", "Invalid verification result"
    outcome, output = result
    if isinstance(outcome, bool):
        return ("pass" if outcome else "fail"), _output_text(output)
    if isinstance(outcome, int):
        return ("pass" if outcome == 0 else "fail"), _output_text(output)
    return "error", _output_text(output) or "Invalid verification result"


def release_blocks_ship(result: VerifyResult | Mapping[str, Any] | None) -> bool:
    """Functional failure or an orthogonal safety failure blocks ship and pass."""
    if result is None:
        return True
    if isinstance(result, VerifyResult):
        status = result.status
        safety = result.safety_status
    elif isinstance(result, Mapping):
        status = str(result.get("status") or "")
        safety = str(result.get("safety_status") or "not_run")
    else:
        return True
    return status != "pass" or safety == "fail"


def _call_verify(fn: Any, command: str, work_dir: str, **extra: Any) -> Any:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return fn(command, work_dir)
    if any(item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values()):
        return fn(command, work_dir, **extra)
    accepted = {key: value for key, value in extra.items() if key in params}
    if accepted:
        return fn(command, work_dir, **accepted)
    return fn(command, work_dir)


def _evidence_path(raw: Any, scratch: Path, output: str) -> str:
    log_ref = ""
    if isinstance(raw, VerifyResult) and raw.log_ref:
        log_ref = raw.log_ref
    elif isinstance(raw, Mapping):
        log_ref = str(raw.get("log_ref") or "")
    if log_ref:
        return log_ref
    path = scratch / "verify.log"
    path.write_text(output or "", encoding="utf-8")
    return str(path)


def replay_release_verification(
    command: str,
    work_dir: str,
    run_verify_fn: Any,
    *,
    repeats: int = 1,
    safety_command: str = "",
) -> VerifyResult:
    """Replay a release check without cache or a shared scratch directory."""
    total = max(1, int(repeats or 1))
    evidence: list[str] = []
    last_raw: Any = None
    functional_status = "not_run"
    output = ""
    subject_sha = ""
    pass_index = 1
    for index in range(1, total + 1):
        scratch = Path(tempfile.mkdtemp(prefix=f"hflow-verify-{index}-"))
        last_raw = _call_verify(
            run_verify_fn, command, work_dir,
            use_cache=False, evidence_dir=scratch, scratch_dir=scratch, pass_index=index,
        )
        functional_status, output = _verify_result(last_raw)
        if isinstance(last_raw, VerifyResult) and last_raw.subject_sha:
            subject_sha = last_raw.subject_sha
        evidence.append(_evidence_path(last_raw, scratch, output))
        pass_index = index
        if functional_status != "pass":
            break
    safety_status = "not_run"
    safety = str(safety_command or "").strip()
    if functional_status == "pass" and safety:
        scratch = Path(tempfile.mkdtemp(prefix="hflow-verify-safety-"))
        safety_raw = _call_verify(
            run_verify_fn, safety, work_dir,
            use_cache=False, evidence_dir=scratch, scratch_dir=scratch, pass_index=pass_index,
        )
        safety_result, safety_output = _verify_result(safety_raw)
        evidence.append(_evidence_path(safety_raw, scratch, safety_output))
        safety_status = "pass" if safety_result == "pass" else "fail"
        if safety_output:
            output = "\n".join(part for part in (output, safety_output) if part)
    return VerifyResult(
        "release",
        command,
        subject_sha,
        functional_status if functional_status in VERIFY_STATUSES else "error",
        output_tail=(output or "")[-4000:],
        log_ref=evidence[-1] if evidence else "",
        evidence_files=evidence,
        pass_index=pass_index,
        safety_status=safety_status,
    )


DEFAULT_SAFE_MAX_ROUNDS = 2
MIN_QA_MAX_ROUNDS = 1
HARD_QA_MAX_ROUNDS = 10
DEFAULT_NON_CONVERGENCE_ABORT_ROUNDS = 2

_INCREMENTAL_AUDIT_KEYS: tuple[str, ...] = ("incremental_base_sha", "prior_defects", "qa_round")

_STRUCTURED_BLOCKING_KEYS: tuple[str, ...] = ("blocking_defects", "blocking_p0")
_STRUCTURED_ADVISORY_KEYS: tuple[str, ...] = ("advisory_defects", "advisory_p1")

_INFRA_FAILURE_DOMAINS = frozenset({
    "timeout",
    "sandbox_error",
    "sandbox",
    "env_error",
    "remote_env_error",
    "quota_exhausted",
    "infra_error",
    "audit_command_error",
})

_BLOCKING_DEFECT_RE = re.compile(
    r"(?i)(?:"
    r"[\[\【]\s*(?:p0|blocking|blocker|critical|sev0|s0|阻断(?:性|缺陷|问题|项)?)\s*[\]\】]"
    r"|[\(（]\s*(?:p0|blocking|blocker|critical|阻断)\s*[\)）]"
    r"|^\s*(?:[-*•]\s*)?(?:p0|blocking|blocker|critical)(?:\s*[\(（][^\)）]*[\)）])?\s*[:：\-—]"
    r"|^\s*(?:[-*•]\s*)?p0(?=\s|$)"
    r"|^\s*(?:[-*•]\s*)?阻断(?:性|缺陷|问题|项)?(?:\s*[:：\-—\s]|$)"
    r"|(?<![非无不])阻断(?:性)?(?:缺陷|问题|错误|bug)"
    r")"
)

_ADVISORY_DEFECT_RE = re.compile(
    r"(?i)(?:"
    r"[\[\【]\s*(?:p[123]|advisory|non[-_\s]?blocking|suggestion|nit|minor|optional|info|非阻断|建议)\s*[\]\】]"
    r"|[\(（]\s*(?:p[123]|advisory|non[-_\s]?blocking|suggestion|nit|minor|optional|info|非阻断|建议)\s*[\)）]"
    r"|^\s*(?:[-*•]\s*)?p[123](?:\s*[\(（][^\)）]*[\)）])?\s*(?:[:：\-—]|$)"
    r"|^\s*(?:[-*•]\s*)?p[123]\s*[\(（]\s*(?:non[-_\s]?blocking|advisory|suggestion|非阻断|建议)\s*[\)）]"
    r"|^\s*(?:[-*•]\s*)?(?:advisory|non[-_\s]?blocking|suggestion|nit|minor|optional)\s*(?:[:：\-—]|$)"
    r"|^\s*(?:[-*•]\s*)?(?:建议|优化建议|可选建议)\s*(?:[:：\-—]|$)"
    r"|^\s*(?:[-*•]\s*)?非阻断(?:\s*[:：\-—\s]|$)"
    r"|(?<![是否])非阻断"
    r")"
)


def _coerce_defect_items(value: Any) -> list[str]:
    if isinstance(value, str):
        text = value.strip()
        return [text] if text else []
    if isinstance(value, (list, tuple)):
        items: list[str] = []
        for item in value:
            if item is None:
                continue
            text = str(item).strip()
            if text:
                items.append(text)
        return items
    return []


def _extract_structured_defects(
    raw_payload: Mapping[str, Any] | None,
    keys: tuple[str, ...],
) -> tuple[bool, list[str]]:
    if not isinstance(raw_payload, Mapping):
        return False, []
    found = False
    items: list[str] = []
    for key in keys:
        if key not in raw_payload:
            continue
        value = raw_payload[key]
        if isinstance(value, (list, tuple, str)):
            found = True
            items.extend(_coerce_defect_items(value))
    return found, items


def _dedupe_defect_buckets(
    blocking: Sequence[str],
    advisory: Sequence[str],
) -> tuple[list[str], list[str]]:
    dedup_blocking = list(dict.fromkeys(item for item in blocking if item))
    blocking_set = set(dedup_blocking)
    dedup_advisory = [item for item in dict.fromkeys(advisory) if item and item not in blocking_set]
    return dedup_blocking, dedup_advisory


# Only concrete non-default host conditions can soften a blocker. A mention of
# HFLOW_HOME, a filesystem, or a hypothetical edge case alone is not enough.
_ADVERSARIAL_HOST_RE = re.compile(
    r"\b(?:adversarial|synthetic) environment\b|极端对抗环境"
    r"|hflow_home[`'\"]?\s*(?:(?:is |was )?(?:placed |located |set |nested )?"
    r"(?:inside|within|under|in) (?:a |the |an )?|(?:被)?(?:放置|放|设|设置|位)?(?:到|在|于|为)\s*)"
    r"(?:git\s*)?(?:repo(?:sitory)?(?![a-z])|work(?:ing)?[ -]?tree(?![a-z])|仓库|工作树|工作区)"
    r"|\b(?:chattr|immutable[ -]flag|overlayfs|fuse[ -](?:mount|filesystem|boundary))\b"
    r"|(?:exotic|non[ -]?standard|custom|unusual|extreme) (?:filesystem |fs )?"
    r"(?:extended attributes?|xattrs?|kernel|fuse)"
    r"|(?:非标准|特殊|非常规|极端)(?:文件系统)?\s*(?:扩展属性|xattr|内核|fuse)|不可变标志",
    re.IGNORECASE,
)
_HARD_AUDIT_IMPACT_RE = re.compile(
    r"\b(?:not|without|no need for|doesn't require) (?:require )?(?:an? )?(?:adversarial|synthetic) environment"
    r"|(?:不是|并非|无需|不需要)(?:人造)?极端对抗环境"
    r"|\b(?:auth(?:entication|orization)?|security|permission|access[ -]control|privilege)[ -]"
    r"(?:bypass|escalation)|\bbypass(?:es|ing)? (?:the )?(?:auth|security|permission|access control)"
    r"|\bescalat\w* privileges?|\b(?:core|public|api) contract|\b(?:breaks?|violates?) (?:the )?contract"
    r"|\b(?:tests?|test suite|formal(?: verification)?|(?:test|formal|ci) gates?)\b.{0,24}"
    r"(?:fail|broken|regression|does not pass)|\b(?:fail\w*|broken|breaks?) (?:the )?(?:test|formal|ci gate)"
    r"|\b(?:stla|tlc|pytest|unittest)\b.{0,20}fail"
    r"|提权|越权|权限提升|(?:绕过|突破)(?:安全|权限|认证|鉴权|授权)|(?:安全|权限|认证|鉴权|授权)绕过"
    r"|核心(?:契约|合同|约定)|(?:测试|形式化|门禁).{0,16}(?:失败|不通过|未通过|破坏)",
    re.IGNORECASE,
)
_COMMON_HOST_RE = re.compile(r"(?<!non-)(?<!non )\b(?:default|production|prod)\b|(?<!非)默认|生产环境|线上", re.I)
_DATA_LOSS_RE = re.compile(
    r"data (?:loss|corruption)|(?:los\w+|delet\w*|corrupt\w*|wip\w*|destroy\w*) .{0,32}(?:data|files?)"
    r"|数据.{0,6}(?:丢失|损坏|被删)|误删|丢失数据", re.I,
)


def is_adversarial_env_defect(text: str) -> bool:
    """Require a synthetic host precondition and fail closed on hard impacts."""
    return bool(
        _ADVERSARIAL_HOST_RE.search(text)
        and not _HARD_AUDIT_IMPACT_RE.search(text)
        and not (_COMMON_HOST_RE.search(text) and _DATA_LOSS_RE.search(text))
    )


_DEMOTION_PREFIX = "[P1] (demoted from P0: adversarial/non-default env) "


def _demote_adversarial_defects(blocking: list[str], advisory: list[str]) -> tuple[list[str], int]:
    if not blocking:
        return blocking, 0
    retained: list[str] = []
    demoted: dict[str, None] = {}
    for item in blocking:
        if is_adversarial_env_defect(item):
            # Structured and flat lists may contain the same issue with and without a tag.
            text = item
            while tag := _BLOCKING_DEFECT_RE.match(text):
                text = text[tag.end():].lstrip(" :：-")
            demoted[_DEMOTION_PREFIX + text] = None
        else:
            retained.append(item)
    advisory.extend(demoted)
    return retained, len(demoted)


def classify_audit_defects(
    defects: Sequence[str],
    *,
    raw_payload: Mapping[str, Any] | None = None,
    demote_adversarial_env: bool = True,
) -> tuple[list[str], list[str]]:
    """Classify audit defects into ``(blocking_defects, advisory_defects)``.

    Structured fields on ``raw_payload`` (``blocking_defects``/``blocking_p0``
    and ``advisory_defects``/``advisory_p1``) are merged with flat ``defects``
    without silently dropping unaccounted entries. Any explicit blocking/P0 tag
    wins over structured placement, and unlabeled defects remain blocking
    (fail-closed) unless the non-default host exception applies.
    """
    normalized = _coerce_defect_items(defects)
    _has_blocking, raw_blocking = _extract_structured_defects(raw_payload, _STRUCTURED_BLOCKING_KEYS)
    _has_advisory, raw_advisory = _extract_structured_defects(raw_payload, _STRUCTURED_ADVISORY_KEYS)

    blocking: list[str] = list(raw_blocking)
    advisory: list[str] = []
    for item in raw_advisory:
        if _BLOCKING_DEFECT_RE.search(item):
            blocking.append(item)
        else:
            advisory.append(item)

    accounted = set(blocking) | set(advisory)
    for item in normalized:
        if item in accounted:
            continue
        if _BLOCKING_DEFECT_RE.search(item):
            blocking.append(item)
        elif _ADVISORY_DEFECT_RE.search(item):
            advisory.append(item)
        else:
            blocking.append(item)
        accounted.add(item)
    blocking, advisory = _dedupe_defect_buckets(blocking, advisory)
    if demote_adversarial_env:
        blocking, _ = _demote_adversarial_defects(blocking, advisory)
    return blocking, advisory


def _resolve_max_rounds(raw_value: Any, tier: str) -> int:
    if raw_value is None or isinstance(raw_value, bool):
        rounds = DEFAULT_SAFE_MAX_ROUNDS
    else:
        try:
            if isinstance(raw_value, float) and not math.isfinite(raw_value):
                rounds = DEFAULT_SAFE_MAX_ROUNDS
            else:
                rounds = int(raw_value)
        except (TypeError, ValueError, OverflowError):
            rounds = DEFAULT_SAFE_MAX_ROUNDS
    rounds = max(MIN_QA_MAX_ROUNDS, min(HARD_QA_MAX_ROUNDS, rounds))
    if tier == "trivial":
        rounds = min(rounds, 3)
    return rounds


def _has_git_dir(work_dir: str) -> bool:
    cur = Path(work_dir)
    for parent in (cur, *cur.parents):
        if (parent / ".git").exists():
            return True
    return False


def _read_head_sha(work_dir: str) -> str:
    if not work_dir or not os.path.isdir(work_dir) or not _has_git_dir(work_dir):
        return ""
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "--verify", "HEAD"],
            cwd=work_dir,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    if proc.returncode != 0:
        return ""
    return proc.stdout.strip()


def _audit_signature_params(fn: Any) -> Mapping[str, inspect.Parameter] | None:
    target = fn
    if getattr(type(fn), "__module__", "") == "unittest.mock":
        wrapped = getattr(fn, "_mock_wraps", None)
        side_effect = getattr(fn, "side_effect", None)
        if getattr(fn, "_spec_signature", None) is not None:
            target = fn
        elif callable(wrapped):
            target = wrapped
        elif callable(side_effect):
            # Avoid injecting extra kwargs into unspec'd Mock(side_effect=lambda *args, **kwargs: ...)
            # unless the callable explicitly declares incremental audit parameters.
            try:
                se_params = inspect.signature(side_effect).parameters
            except (TypeError, ValueError):
                return None
            if any(name in se_params for name in _INCREMENTAL_AUDIT_KEYS):
                return se_params
            return None
        else:
            return None
    try:
        return inspect.signature(target).parameters
    except (TypeError, ValueError):
        return None


def _call_audit(
    fn: Any,
    work_dir: str,
    auditor: str,
    *,
    depth: str,
    incremental_base_sha: str = "",
    prior_defects: list[str] | None = None,
    qa_round: int = 1,
) -> Any:
    params = _audit_signature_params(fn)
    if not params:
        return fn(work_dir, auditor, depth=depth)
    extra = {
        "incremental_base_sha": incremental_base_sha,
        "prior_defects": list(prior_defects or []),
        "qa_round": qa_round,
    }
    if any(item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values()):
        return fn(work_dir, auditor, depth=depth, **extra)
    accepted = {
        key: value
        for key, value in extra.items()
        if key in params and params[key].kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        )
    }
    if accepted:
        return fn(work_dir, auditor, depth=depth, **accepted)
    return fn(work_dir, auditor, depth=depth)


def _format_advisory_summary(raw_summary: Any, advisory_defects: list[str], *, promoted: bool) -> str:
    adv_text = "; ".join(advisory_defects)
    base = str(raw_summary or "").strip()
    if base and all(item in base for item in advisory_defects):
        return base
    note = f"Passed with advisories ({len(advisory_defects)}): {adv_text}"
    if base and (not promoted or base.lower() not in {"audit passed", "audit failed"}):
        return f"{base} | {note}"
    return note


def _is_infra_or_timeout_result(result: Mapping[str, Any]) -> bool:
    failure_domain = str(result.get("failure_domain") or "").strip().lower()
    status = str(result.get("status") or "").strip().lower()
    summary_low = str(result.get("summary") or "").strip().lower()
    return (
        failure_domain in _INFRA_FAILURE_DOMAINS
        or status in {"timeout", "error", "quota_exhausted"}
        or any(
            tok in summary_low
            for tok in ("timed out", "timeout", "sandbox error", "sandbox failed",
                        "could not complete", "audit command failed")
        )
    )


def _classify_audit_payload(
    result: Any,
    runner: str,
    verify_passed: bool,
    verify_output: str = "",
    *,
    verification_ok: bool | None = None,
    severity_gate: bool = True,
) -> tuple[AuditVerdict, list[str], list[str]]:
    if isinstance(result, AuditVerdict):
        result = result.to_dict()
    if isinstance(result, bool):
        result = {"passed": result}
    valid = isinstance(result, dict)
    result = result if valid else {}
    decision = result.get("decision")
    flags = [result[key] for key in ("passed", "ok") if key in result]
    if "decision" in result:
        valid = decision in VERDICT_DECISIONS
    elif flags and isinstance(flags[0], bool):
        decision = "pass" if flags[0] else "fail"
    else:
        valid = False
    valid = valid and all(isinstance(flag, bool) for flag in flags)
    if decision == "pass" and not all(flags):
        valid = False
    defects = result.get("defects")
    if defects is None:
        defects = []
    if isinstance(defects, str):
        defects = [defects]
    effective_verify_ok = bool(verify_passed) if verification_ok is None else bool(verification_ok)
    blocking_defects: list[str] = []
    advisory_defects: list[str] = []
    demoted_count = 0
    if not valid or not isinstance(defects, (list, tuple)):
        decision, defect_list = "inconclusive", ["Invalid audit result"]
        blocking_defects = list(defect_list)
        summary = defect_list[0]
    else:
        defect_list = [str(defect) for defect in defects]
        blocking_defects, advisory_defects = classify_audit_defects(
            defect_list, raw_payload=result, demote_adversarial_env=False,
        )
        # Every raw P0 is already in blocking. Only the retained blockers veto promotion.
        blocking_defects, demoted_count = _demote_adversarial_defects(blocking_defects, advisory_defects)
        default_summary = {"pass": "Audit passed", "fail": "Audit failed",
                           "inconclusive": "Audit was inconclusive"}
        summary = str(result.get("summary") or default_summary[decision])
        if decision == "pass" and blocking_defects:
            decision = "fail"
            defect_list = list(blocking_defects)
            if summary.strip().lower() == "audit passed":
                summary = f"Audit blocked by {len(blocking_defects)} blocking defect(s)"
        elif (
            severity_gate
            and decision == "fail"
            and effective_verify_ok
            and advisory_defects
            and not blocking_defects
            and not _is_infra_or_timeout_result(result)
        ):
            decision = "pass"
            defect_list = []
            summary = _format_advisory_summary(result.get("summary"), advisory_defects, promoted=True)
        elif decision == "pass" and advisory_defects:
            defect_list = list(blocking_defects)
            summary = _format_advisory_summary(result.get("summary"), advisory_defects, promoted=False)
        elif decision == "fail" and severity_gate and (blocking_defects or advisory_defects) and effective_verify_ok:
            defect_list = list(blocking_defects)
        elif decision == "fail" and not defect_list and blocking_defects:
            defect_list = list(blocking_defects)
    verdict_fields = {
        key: result[key] for key in (
            "verdict_id", "run_id", "task_id", "attempt_id", "subject_sha", "criteria_rev",
            "kind", "model_family", "evidence_refs", "findings", "score", "created_at",
            "schema_version", "subscores", "diff_warning", "needs_human_triage", "audit_round",
            "non_convergence_streak", "prior_verdict_id", "incremental_from",
        ) if key in result
    }
    verdict = AuditVerdict(
        passed=decision == "pass",
        verify_passed=verify_passed,
        auditor_runner=runner,
        summary=summary,
        defects=defect_list,
        error_fingerprint=str(result.get("error_fingerprint") or ""),
        verify_output_tail=verify_output[-4000:],
        decision=decision,
        **verdict_fields,
    )
    raw_score = verdict.score
    if demoted_count and type(raw_score) in (int, float) and -math.inf < raw_score < math.inf:
        deduction = min(0.10, 0.03 * demoted_count)
        if decision == "pass":
            adjusted = min(raw_score, max(0.70, raw_score - deduction))
        else:
            adjusted = max(0.0, raw_score - deduction)
        verdict.score = round(adjusted, 4)
    return verdict, blocking_defects, advisory_defects


def _audit_verdict(
    result: Any,
    runner: str,
    verify_passed: bool,
    verify_output: str = "",
    *,
    verification_ok: bool | None = None,
    severity_gate: bool = True,
) -> AuditVerdict:
    verdict, _blocking, _advisory = _classify_audit_payload(
        result,
        runner,
        verify_passed,
        verify_output,
        verification_ok=verification_ok,
        severity_gate=severity_gate,
    )
    return verdict


def build_needs_human_triage(
    *, reason: str, round_idx: int, consecutive_non_converging: int,
    blocking_defects: Sequence[str], advisory_defects: Sequence[str] = (),
    prior_verdict_id: str = "", subject_sha: str = "", incremental_from: str = "",
    score: float | None = None, prior_score: float | None = None,
) -> dict[str, Any]:
    """Capture the evidence needed to resume a stalled QA loop manually."""
    return {
        "required": True, "reason": reason, "round": round_idx,
        "consecutive_non_converging": consecutive_non_converging,
        "blocking_defects": list(blocking_defects), "advisory_defects": list(advisory_defects),
        "prior_verdict_id": prior_verdict_id, "subject_sha": subject_sha,
        "incremental_from": incremental_from, "score": score, "prior_score": prior_score,
        "suggested_actions": [
            "Reproduce the remaining blockers on the audited revision.",
            "Compare the last two verdicts and separate advisories from required fixes.",
            "Assign the next fix and rerun verification before resuming QA.",
        ],
    }


def run_qa_loop(
    spec: ExecutionSpec, *, work_dir: str, primary_runner: str,
    run_verify_fn, run_audit_fn, run_fix_fn, escalate_fn=None,
    emitter: EventEmitter | None = None, now_fn=time.monotonic, cost_fn=None,
    require_verify: bool = False, ledger: Any = None,
    stack: Any = None, config: Mapping[str, Any] | None = None,
) -> dict:
    """Gate and repair a workspace.

    Callbacks receive verify(command, work_dir), audit(work_dir, runner, *, depth),
    fix(round, defects, feedback, runner), and escalate(action_dict).
    Escalation may return new work_dir, mode and primary_runner. cost_fn may
    supply cumulative cost for this QA run. Otherwise callback cost_usd fields
    are counted as incremental charges. Budgets are checked around callbacks.
    """
    emitter = emitter if emitter is not None else EventEmitter()
    audit_stack = _audit_resolution_stack(stack, config)
    policy = spec.qa_policy
    tier = _qa_risk(spec)
    has_verify_command = bool(spec.verify_command.strip())
    skip_audit = tier == "trivial" or policy.skip_audit
    severity_gate = bool(getattr(policy, "severity_gate", True))
    turbo_parallel_qa = bool(
        getattr(spec, "is_turbo", lambda: False)()
        and execution_profile_config().get("parallel_qa", True)
    )
    turbo_audit_requested = turbo_parallel_qa and has_verify_command and not skip_audit
    max_rounds = _resolve_max_rounds(getattr(policy, "max_fix_rounds", None), tier)
    current_mode = spec.formation
    escalation_notes = []
    round_idx = 0
    consecutive = 0
    previous_error = ""
    best_score: float | None = None
    stagnant_rounds: int = 0
    prev_blocking_count: int | None = None
    prev_score: float | None = None
    non_convergence_streak: int = 0
    prev_round_sha = ""
    prev_verdict_id = ""
    needs_human_triage = None
    prev_prior_defects: list[str] = []
    accumulated_advisory_defects: list[str] = []
    consolidated_defects: list[str] = []
    start = now_fn()
    reported_cost = 0.0
    breaker = None
    verdict = AuditVerdict(False, False, "", "QA did not run", skipped_audit=skip_audit)

    def check_budget(result=None):
        nonlocal reported_cost
        if tier not in ("high", "critical"):
            return None
        if isinstance(result, dict) and result.get("cost_usd") is not None:
            reported_cost += float(result["cost_usd"])
        if now_fn() - start >= policy.max_duration_secs:
            return "max_duration_secs"
        if (cost_fn() if cost_fn is not None else reported_cost) >= policy.max_cost_usd:
            return "max_cost_usd"
        return None

    def finish(passed):
        extra: dict[str, Any] = {
            "advisory_defects": list(accumulated_advisory_defects),
            "consolidated_defects": list(consolidated_defects),
        }
        emitter.emit("qa_passed" if passed else "qa_exhausted", round=round_idx,
                     max_rounds=max_rounds, circuit_breaker=breaker, **verdict.to_dict(), **extra)
        return {"passed": passed, "round": round_idx, "max_rounds": max_rounds,
                "escalations": escalation_notes, "last_verdict": verdict.to_dict(),
                "circuit_breaker": breaker, "needs_human_triage": needs_human_triage, **extra}

    def verify_round():
        raw = None
        try:
            repeats = max(1, int(getattr(policy, "min_consecutive_passes", 1) or 1))
            safety_command = str(getattr(policy, "safety_command", "") or "")
            if repeats > 1 or safety_command:
                raw = replay_release_verification(
                    spec.verify_command, work_dir, run_verify_fn,
                    repeats=repeats, safety_command=safety_command,
                )
            else:
                raw = run_verify_fn(spec.verify_command, work_dir)
            status, output = _verify_result(raw)
        except subprocess.TimeoutExpired as exc:
            status = "timeout"
            output = "\n".join(_output_text(part) for part in (exc.stdout, exc.stderr) if part) or str(exc)
        except subprocess.CalledProcessError as exc:
            status, output = "fail", _verify_result(exc)[1] or str(exc)
        except Exception as exc:
            status, output = "error", str(exc)
        return raw, status, output

    while round_idx < max_rounds:
        breaker = check_budget()
        if breaker:
            break
        round_idx += 1
        emitter.emit("qa_round_start", round=round_idx, max_rounds=max_rounds,
                     runner=primary_runner, mode=current_mode, risk_tier=tier)
        verify_raw = audited = None
        status, output = "not_run", ""
        depth = "strict" if tier in ("high", "critical") else "lightweight"
        auditor = None
        pre_round_sha = _read_head_sha(work_dir)
        inc_base_sha = prev_round_sha if round_idx >= 2 else ""
        inc_prior_defects = list(prev_prior_defects) if round_idx >= 2 else []
        if turbo_audit_requested:
            available = getattr(run_audit_fn, "available_runners", None)
            auditor = select_audit_runner(primary_runner, available, stack=audit_stack)
            if available is not None and auditor == primary_runner:
                auditor = None
            if auditor is not None:
                pool = ThreadPoolExecutor(max_workers=2)
                try:
                    verify_future = pool.submit(verify_round)
                    audit_future = pool.submit(
                        _call_audit,
                        run_audit_fn,
                        work_dir,
                        auditor,
                        depth=depth,
                        incremental_base_sha=inc_base_sha,
                        prior_defects=inc_prior_defects,
                        qa_round=round_idx,
                    )
                    verify_raw, status, output = verify_future.result()
                    try:
                        audited = audit_future.result()
                    except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as exc:
                        timed_out = isinstance(exc, subprocess.TimeoutExpired)
                        audit_output = "\n".join(
                            _output_text(part) for part in (exc.stdout, exc.stderr) if part
                        ) or str(exc)
                        audited = {
                            "decision": "inconclusive" if timed_out else "fail",
                            "failure_domain": "timeout" if timed_out else "audit_command_error",
                            "defects": [audit_output],
                            "summary": "Audit timed out" if timed_out else "Audit command failed",
                        }
                    except Exception as exc:
                        audited = {"decision": "inconclusive", "summary": f"Audit could not complete: {exc}"}
                except BaseException:
                    pool.shutdown(wait=False, cancel_futures=True)
                    raise
                else:
                    pool.shutdown(wait=True)
            else:
                verify_raw, status, output = verify_round()
        elif has_verify_command:
            verify_raw, status, output = verify_round()
        verify_passed = status == "pass"
        if isinstance(verify_raw, VerifyResult):
            safety_status = verify_raw.safety_status
        elif isinstance(verify_raw, Mapping):
            safety_status = str(verify_raw.get("safety_status") or "not_run")
        else:
            safety_status = "not_run"
        if safety_status == "fail":
            verify_passed = False
        verification_ok = verify_passed or (not has_verify_command and not require_verify)
        if safety_status == "fail":
            verification_ok = False
        tail = output[-4000:]
        emitter.emit("verify_result", round=round_idx, passed=verify_passed,
                     verify_passed=verify_passed, status=status, skipped=not has_verify_command,
                     output_tail=tail)
        summary = {
            "pass": "Verification passed",
            "fail": "Verification command failed",
            "not_run": "Verification did not run",
            "timeout": "Verification command timed out",
            "error": "Verification command could not complete",
        }[status]
        if safety_status == "fail":
            summary = "Safety command failed"
        if require_verify and not has_verify_command:
            summary = "A verification command is required"
        verdict = AuditVerdict(
            verification_ok, verify_passed, "", summary,
            [] if verification_ok else [summary], verify_output_tail=tail,
            skipped_audit=skip_audit or not verification_ok,
        )
        if require_verify and not has_verify_command:
            return finish(False)
        if not turbo_audit_requested:
            breaker = check_budget(verify_raw)
            if breaker:
                break

        blocking_defects: list[str] = []
        advisory_defects: list[str] = []
        if turbo_audit_requested or (verification_ok and not skip_audit):
            if not turbo_audit_requested:
                available = getattr(run_audit_fn, "available_runners", None)
                auditor = select_audit_runner(primary_runner, available, stack=audit_stack)
                if available is not None and auditor == primary_runner:
                    auditor = None
                if auditor is not None:
                    audited = _call_audit(
                        run_audit_fn,
                        work_dir,
                        auditor,
                        depth=depth,
                        incremental_base_sha=inc_base_sha,
                        prior_defects=inc_prior_defects,
                        qa_round=round_idx,
                    )
            if auditor is None:
                verdict = AuditVerdict(
                    False, verify_passed, "", "QA requires an available auditor from a different model family",
                    verify_output_tail=tail, skipped_audit=True, decision="inconclusive",
                )
            else:
                verdict, blocking_defects, advisory_defects = _classify_audit_payload(
                    audited,
                    auditor,
                    verify_passed,
                    tail,
                    verification_ok=verification_ok,
                    severity_gate=severity_gate,
                )
                if advisory_defects:
                    accumulated_advisory_defects = list(
                        dict.fromkeys([*accumulated_advisory_defects, *advisory_defects])
                    )
            if not verdict.passed and not verdict.defects:
                verdict.defects = [verdict.summary]
            if not verification_ok:
                if verdict.passed:
                    verdict.passed, verdict.decision, verdict.summary = False, "fail", summary
                verdict.defects = list(dict.fromkeys([*verdict.defects, summary, *([tail] if tail else [])]))
            emitter.emit(
                "audit_result",
                round=round_idx,
                depth=depth,
                blocking_defects=list(blocking_defects),
                advisory_defects=list(advisory_defects),
                **verdict.to_dict(),
            )
            # The concurrent checks have both finished; account for both before allowing a fix.
            verify_breaker = check_budget(verify_raw) if turbo_audit_requested else None
            audit_breaker = check_budget(audited)
            breaker = verify_breaker or audit_breaker
            if breaker:
                break

        if verdict.passed:
            return finish(True)

        prior_verdict_id = verdict.prior_verdict_id or prev_verdict_id
        prior_score = prev_score
        if not verdict.skipped_audit and verdict.decision != "inconclusive":
            prev_verdict_id = verdict.verdict_id
            round_sha = verdict.subject_sha or pre_round_sha
            if round_sha:
                prev_round_sha = round_sha
        prev_prior_defects = list(blocking_defects if not verdict.skipped_audit else verdict.defects)

        defects = verdict.defects
        feedback_parts = [verdict.summary, *defects]
        if not verification_ok and tail:
            feedback_parts.append(tail)
        feedback = "\n".join(dict.fromkeys(feedback_parts))
        signature = (verdict.error_fingerprint or "\n".join(defects)
                     if verification_ok else output or verdict.summary)
        fingerprint = compute_error_fingerprint(signature)
        verdict.error_fingerprint = fingerprint
        consecutive = consecutive + 1 if fingerprint == previous_error else 1
        previous_error = fingerprint
        if consecutive >= 2:
            active_ledger = ledger or getattr(getattr(emitter, "orchestrator", None), "ledger", None)
            if active_ledger is not None:
                try:
                    from . import selftest
                    selftest.record_incident(
                        active_ledger,
                        text=signature or feedback,
                        runner_id=primary_runner,
                        run_id=spec.run_id or getattr(emitter, "run_id", ""),
                        formation=current_mode,
                        source="qa_loop",
                        failure_domain="repeated_qa_error",
                    )
                except Exception:
                    pass

        raw_score = verdict.score
        try:
            score = float(raw_score) if raw_score is not None and not isinstance(raw_score, bool) else None
        except (TypeError, ValueError, OverflowError):
            score = None
        if score is not None and not math.isfinite(score):
            score = None
        if not verdict.skipped_audit and verdict.decision != "inconclusive":
            cur_blocking_count = len(blocking_defects)
            if prev_blocking_count is not None:
                score_improved = (
                    score is not None
                    and prev_score is not None
                    and score >= prev_score + policy.plateau_delta
                )
                defects_reduced = cur_blocking_count < prev_blocking_count
                if not score_improved and not defects_reduced:
                    non_convergence_streak += 1
                else:
                    non_convergence_streak = 0
            prev_blocking_count = cur_blocking_count
            if score is not None:
                prev_score = score

            raw_nc_rounds = getattr(policy, "non_convergence_abort_rounds", None)
            if raw_nc_rounds is not None and not isinstance(raw_nc_rounds, bool):
                try:
                    nc_abort_rounds = max(0, int(raw_nc_rounds))
                except (TypeError, ValueError):
                    nc_abort_rounds = DEFAULT_NON_CONVERGENCE_ABORT_ROUNDS
            elif score is None:
                nc_abort_rounds = DEFAULT_NON_CONVERGENCE_ABORT_ROUNDS
            else:
                # Scored rounds use policy.plateau_abort_rounds unless non_convergence_abort_rounds is explicit.
                nc_abort_rounds = 0

            if nc_abort_rounds > 0 and non_convergence_streak >= nc_abort_rounds:
                abort_action = "abort_non_convergence"
                abort_streak = non_convergence_streak
                residual_blocking = list(blocking_defects) if blocking_defects else list(verdict.defects)
                breaker = (
                    f"qa_non_convergence: no score gain >= {policy.plateau_delta:.2f} "
                    f"or blocking defect reduction for {non_convergence_streak} rounds "
                    f"(blocking={cur_blocking_count})"
                )
        if not breaker and score is not None:
            if best_score is None or score >= best_score + policy.plateau_delta:
                best_score = score
                stagnant_rounds = 0
            else:
                stagnant_rounds += 1
            if policy.plateau_abort_rounds > 0 and stagnant_rounds >= policy.plateau_abort_rounds:
                residual_blocking = (
                    list(blocking_defects)
                    if (blocking_defects or advisory_defects)
                    else list(verdict.defects)
                )
                abort_action = "abort_plateau"
                abort_streak = stagnant_rounds
                breaker = (
                    f"qa_score_plateau: no improvement >= {policy.plateau_delta:.2f} "
                    f"for {stagnant_rounds} rounds (best={best_score:.2f})"
                )
        if breaker:
            consolidated_defects = list(dict.fromkeys([*residual_blocking, *accumulated_advisory_defects]))
            needs_human_triage = build_needs_human_triage(
                reason=breaker.partition(":")[0], round_idx=round_idx,
                consecutive_non_converging=abort_streak, blocking_defects=residual_blocking,
                advisory_defects=accumulated_advisory_defects, prior_verdict_id=prior_verdict_id,
                subject_sha=verdict.subject_sha or pre_round_sha,
                incremental_from=verdict.incremental_from or inc_base_sha,
                score=score, prior_score=prior_score,
            )
            verdict.needs_human_triage = needs_human_triage
            verdict.audit_round = round_idx
            verdict.non_convergence_streak = non_convergence_streak
            verdict.prior_verdict_id = prior_verdict_id
            verdict.incremental_from = needs_human_triage["incremental_from"]
            emitter.emit(
                "qa_escalation", action=abort_action, round=round_idx, reason=breaker,
                circuit_breaker=breaker, blocking_defects=residual_blocking,
                advisory_defects=list(accumulated_advisory_defects),
                consolidated_defects=list(consolidated_defects), needs_human_triage=needs_human_triage,
            )
            break
        if round_idx == max_rounds:
            residual_blocking = (
                list(blocking_defects)
                if (blocking_defects or advisory_defects)
                else list(verdict.defects)
            )
            consolidated_defects = list(dict.fromkeys([*residual_blocking, *accumulated_advisory_defects]))
            break

        action = None
        if policy.enable_auto_escalation:
            action = next_escalation_action(
                current_mode, primary_runner, consecutive, round_idx,
                # Unscored rounds leave the streak intact without repeating its switch.
                stagnant_rounds=stagnant_rounds if score is not None else 0,
                plateau_switch_rounds=policy.plateau_switch_rounds,
            )
        if action is not None:
            action.update(round=round_idx, work_dir=work_dir, primary_runner=primary_runner,
                          current_mode=current_mode, defects=defects, feedback_text=feedback,
                          error_fingerprint=fingerprint)
            emitter.emit("qa_escalation", **action)
            destination = action.get("next_runner") or action["next_mode"]
            escalation_notes.append(f"Round {round_idx}: {action['reason']} → {destination}")
            update = (escalate_fn(action) if escalate_fn is not None else None) or {}
            if not update.get("applied", True):
                update = {"primary_runner": primary_runner, "mode": current_mode}
            current_mode = update.get("mode", action.get("next_mode", current_mode))
            primary_runner = update.get("primary_runner", action.get("next_runner", primary_runner))
            work_dir = update.get("work_dir", work_dir)
            breaker = check_budget(update)
            if breaker:
                break

        emitter.emit("qa_fix_dispatched", round=round_idx, runner=primary_runner,
                     defects=defects, error_fingerprint=fingerprint)
        repaired = run_fix_fn(round_idx, defects, feedback, primary_runner)
        if isinstance(repaired, dict) and (
            str(repaired.get("status") or "").upper() == "QUOTA_EXHAUSTED"
            or str(repaired.get("failure_domain") or "").lower() == "quota_exhausted"
        ):
            verdict.summary = str(repaired.get("error") or "QA fix stopped: runner quota exhausted")
            verdict.decision = "fail"
            break
        breaker = check_budget(repaired)
        if breaker:
            break

    verdict.passed = False
    if breaker:
        summary = f"QA circuit breaker reached {breaker}"
        if consolidated_defects:
            summary = f"{summary} | Consolidated defects ({len(consolidated_defects)}): {'; '.join(consolidated_defects)}"
        verdict.summary = summary
        verdict.decision = "fail"
    return finish(False)


def _default_closeout_cmd(argv, *, cwd):
    proc = subprocess.run(argv, cwd=cwd, stdin=subprocess.DEVNULL, capture_output=True)
    return subprocess.CompletedProcess(
        proc.args,
        proc.returncode,
        stdout=(proc.stdout or b"").decode("utf-8", errors="surrogateescape"),
        stderr=(proc.stderr or b"").decode("utf-8", errors="surrogateescape"),
    )


def _temp_roots() -> tuple[Path, ...]:
    """Resolved temp roots. macOS ``tempfile.gettempdir()`` is not always ``/tmp``."""
    roots: list[Path] = []
    for candidate in (Path("/tmp"), Path(tempfile.gettempdir())):
        try:
            resolved = candidate.expanduser().resolve()
        except OSError:
            continue
        if resolved not in roots:
            roots.append(resolved)
    return tuple(roots)


def _hflow_state_roots() -> tuple[Path, ...]:
    """``~/.herdr/hflow`` plus ``$HFLOW_HOME`` when that override is set."""
    candidates = [Path.home() / ".herdr" / "hflow"]
    configured = os.environ.get("HFLOW_HOME")
    if configured:
        candidates.append(Path(configured).expanduser())
    roots: list[Path] = []
    for candidate in candidates:
        try:
            resolved = candidate.resolve()
        except OSError:
            continue
        if resolved not in roots:
            roots.append(resolved)
    return tuple(roots)


def _strictly_inside_temp(path: Path) -> bool:
    roots = _temp_roots()
    if path in roots:
        return False
    return any(root in path.parents for root in roots)


def _is_hflow_ui_verify_path(path: Path) -> bool:
    """Allow ``<hflow home>/…/runs/<run_id>/ui-verify`` and descendants.

    Refuse ``artifacts/`` anywhere under that home, and refuse parents of
    ``ui-verify`` (the run dir, ``runs/``, and the hflow home itself).
    """
    for root in _hflow_state_roots():
        try:
            parts = path.relative_to(root).parts
        except ValueError:
            continue
        if "artifacts" in parts:
            continue
        for index in range(len(parts) - 2):
            run_id = parts[index + 1]
            if (parts[index] == "runs" and parts[index + 2] == "ui-verify"
                    and run_id not in {"", ".", ".."}):
                return True
    return False


def _is_under_hflow_state(path: Path) -> bool:
    """True when ``path`` is an hflow state root or one of its descendants."""
    for root in _hflow_state_roots():
        if path == root or root in path.parents:
            return True
    return False


def _safe_temp_dir(path: Path, repo: Path, work: Path) -> bool:
    try:
        path = path.expanduser().resolve()
        repo = repo.expanduser().resolve()
        work = work.expanduser().resolve()
    except OSError:
        return False
    if path == repo or path == work or path in repo.parents or path in work.parents:
        return False
    # HFLOW_HOME may itself live under the platform temp root. State paths still
    # follow the ui-verify allowance and must not be treated as disposable temp.
    if _is_under_hflow_state(path):
        return _is_hflow_ui_verify_path(path)
    if _strictly_inside_temp(path):
        return True
    if any(
        (base / name) in path.parents
        for base in (repo, work)
        for name in (".hflow", "factory-worktrees")
    ):
        return True
    return _is_hflow_ui_verify_path(path)


def _coerce_ui_gate(ui_gate: Any) -> dict[str, Any] | None:
    if ui_gate is None:
        return None
    if isinstance(ui_gate, dict):
        return dict(ui_gate)
    to_dict = getattr(ui_gate, "to_dict", None)
    if not callable(to_dict):
        return None
    data = to_dict()
    return dict(data) if isinstance(data, dict) else None


def _ui_gate_open(gate: dict[str, Any] | None) -> bool:
    if not gate:
        return False
    return str(gate.get("state", "")).strip().lower() != "off"


def _closeout_digest_material(spec: ExecutionSpec) -> str:
    """Hash input for Verify-Digest. Default specs stay `verify_command` only."""
    command = spec.verify_command
    policy = getattr(spec, "ui_verify", None)
    if policy is None:
        return command
    record = str(getattr(policy, "record_command", "") or "").strip()
    base_url = str(getattr(policy, "base_url", "") or "").strip()
    if not record and not base_url:
        return command
    mode = str(getattr(policy, "mode", "auto") or "auto")
    effective = getattr(policy, "effective_mode", None)
    if callable(effective):
        try:
            mode = str(effective() or mode)
        except Exception:
            pass
    if mode.strip().lower() == "off":
        return command
    ui_target = "\0".join(part for part in (record, base_url) if part)
    return f"{command}\0{ui_target}"


def _allowed_research_path(
    rel_path: str,
    allowed_paths: list[str],
    *,
    allow_bracket_globs: bool = False,
    work_dir: Path | str | None = None,
    known_paths: set[str] | frozenset[str] | None = None,
) -> bool:
    """Match a changed Git path against write scope without translating literal backslashes or literal brackets."""
    if not allowed_paths:
        return False
    raw = str(rel_path or "")
    normalized = raw.lstrip("/")
    literal_patterns: list[str] = []
    glob_patterns: list[str] = []
    for raw_pat in allowed_paths:
        if not isinstance(raw_pat, str) or not raw_pat.strip():
            return False
        pat = raw_pat
        rel_parts = [p for p in pat.split("/") if p and p != "."]
        rel_norm = "/".join(rel_parts)
        if (
            "\0" in pat
            or pat.startswith("/")
            or ntpath.splitdrive(pat)[0]
            or ntpath.splitdrive(rel_norm)[0]
            or any(ntpath.splitdrive(p)[0] for p in rel_parts)
            or ".." in Path(pat).parts
        ):
            return False
        if "\\" not in pat:
            if any(ch in pat for ch in "*?"):
                glob_patterns.append(pat)
            elif allow_bracket_globs and "[" in pat:
                stripped = pat.rstrip("/")
                is_literal = bool(
                    known_paths and (pat in known_paths or stripped in known_paths)
                )
                if not is_literal and work_dir is not None and stripped:
                    try:
                        os.lstat(Path(work_dir) / stripped)
                        is_literal = True
                    except OSError:
                        pass
                if not is_literal:
                    glob_patterns.append(pat)
        literal_patterns.append(pat)
    from . import memory
    if glob_patterns:
        try:
            memory._normalize_paths(glob_patterns)
        except Exception:
            return False
    for pat in literal_patterns:
        # Literal POSIX path (including Next.js/SvelteKit routes like 'web/[id].tsx'
        # and backslash filenames like 'a\\b.md'): match strictly via Path.is_relative_to.
        try:
            if Path(normalized).is_relative_to(Path(pat)):
                return True
        except ValueError:
            pass
    if not glob_patterns:
        return False
    try:
        return bool(memory.path_matches_scope(normalized, glob_patterns))
    except Exception:
        return False


def _dir_inode_nofollow(work_res: Path, parts: tuple[str, ...]) -> tuple[int, int] | None:
    """Return ``(st_dev, st_ino)`` for ``work_res/parts`` verifying every component with ``O_NOFOLLOW``."""
    try:
        fd = research._open_dir_chain_nofollow(work_res, parts)
    except (FileNotFoundError, research.ResearchPathError, OSError):
        return None
    try:
        st = os.fstat(fd)
        return (st.st_dev, st.st_ino) if stat.S_ISDIR(st.st_mode) else None
    except OSError:
        return None
    finally:
        os.close(fd)


def _normalize_research_alias_path(work: Path, research_dir: str, rel_path: str) -> str:
    """Map an inode-verified non-symlink APFS case-alias path under ``research_dir`` to configured casing."""
    if not research_dir or not rel_path:
        return rel_path
    prefix = research_dir + "/"
    if rel_path.startswith(prefix):
        return rel_path
    rel_parts = tuple(research_dir.split("/"))
    n_parts = len(rel_parts)
    segs = rel_path.split("/")
    if len(segs) <= n_parts or "/".join(segs[:n_parts]).casefold() != research_dir.casefold():
        return rel_path
    work_res = work.expanduser().resolve()
    cfg_ino = _dir_inode_nofollow(work_res, rel_parts)
    cand_ino = _dir_inode_nofollow(work_res, tuple(segs[:n_parts]))
    if cfg_ino is not None and cfg_ino == cand_ino:
        return prefix + "/".join(segs[n_parts:])
    return rel_path


def _research_root_and_policy(work: Path, spec: ExecutionSpec) -> tuple[str, bool, str]:
    try:
        resolution = research.resolve_research_root(
            work, spec_policy=getattr(spec, "research", None), strict_config=True,
        )
    except Exception as exc:
        return "", False, str(exc) or exc.__class__.__name__
    return (
        resolution.relative_dir.strip("/"),
        bool(resolution.effective_policy.get("auto_index_on_closeout", True)),
        "",
    )


def _sync_research_index(
    work: Path, spec: ExecutionSpec, research_dir: str, dirty: Mapping[str, str],
    *, base: str, in_scope: Callable[[str], bool], git: Callable[..., Any],
    note: Callable[[str], None], run_id: str, ledger: Any = None,
    excluded_dirty: Sequence[str] = (),
    emit_event: bool = True,
    written_meta: dict[str, Any] | None = None,
) -> str | None:
    """Return only an index actually written by this sync. Excludes Git-ignored and out-of-scope files."""
    prefix = research_dir + "/"
    try:
        work_res = work.expanduser().resolve()
        rel_parts = tuple(research_dir.split("/"))
        ondisk_parts = research._resolve_ondisk_dir_casing_nofollow(work_res, rel_parts)
        ondisk_dir = "/".join(ondisk_parts)
        ondisk_prefix = ondisk_dir + "/"
        n_parts = len(rel_parts)
        rel_cf = research_dir.casefold()
        ondisk_inode = _dir_inode_nofollow(work_res, ondisk_parts)

        def _strip_alias_prefix(path_str: str) -> str | None:
            if path_str.startswith(prefix):
                return path_str[len(prefix) :]
            if path_str.startswith(ondisk_prefix):
                return path_str[len(ondisk_prefix) :]
            segs = path_str.split("/")
            if len(segs) > n_parts and "/".join(segs[:n_parts]).casefold() == rel_cf:
                if ondisk_inode is not None and _dir_inode_nofollow(work_res, tuple(segs[:n_parts])) == ondisk_inode:
                    return "/".join(segs[n_parts:])
            return None

        if any(_strip_alias_prefix(path) is not None for path in excluded_dirty):
            note(f"Research index skipped: excluded uncommitted changes under {research_dir}/")
            return None
        has_dirty_research = any(_strip_alias_prefix(path) is not None for path in dirty)
        if not has_dirty_research:
            if not base:
                return None
            # Include all committed changes (adds, edits, type changes, AND deletions) without
            # Git pathspec filtering so APFS case aliases, literal-magic roots, and committed
            # deletions all trigger index refresh cleanly.
            diff = git("git", "diff", "--name-only", "-z", "--no-renames", f"{base}..HEAD")
            if diff.returncode:
                return None
            found_committed = False
            for raw_p in diff.stdout.split("\0"):
                if not raw_p:
                    continue
                rest = _strip_alias_prefix(raw_p)
                if rest is not None and (in_scope(raw_p) or in_scope(prefix + rest)):
                    found_committed = True
                    break
            if not found_committed:
                return None
        ls_proc = git("git", "ls-files", "-z")
        if ls_proc.returncode:
            note(f"Research index skipped: unable to enumerate tracked files under {research_dir}/")
            return None
        allowed_files: set[str] = set()
        tracked_index_rel = ""
        for raw_p in ls_proc.stdout.split("\0"):
            if not raw_p:
                continue
            rest = _strip_alias_prefix(raw_p)
            if rest is not None:
                allowed_files.add(prefix + rest)
                if not tracked_index_rel and rest.casefold() == research.INDEX_FILENAME.casefold():
                    tracked_index_rel = raw_p
        for path, xy in dirty.items():
            rest = _strip_alias_prefix(path)
            if rest is None:
                continue
            canon_rel = prefix + rest
            if "D" in xy and not (work_res / path).exists():
                allowed_files.discard(canon_rel)
            else:
                allowed_files.add(canon_rel)
        tracked_index_leaf = tracked_index_rel.rsplit("/", 1)[-1] if tracked_index_rel else None
        synced = research.sync_index(
            work, cli_research_dir=research_dir, spec_policy=getattr(spec, "research", None),
            run_id=run_id, ledger=ledger, path_filter=lambda rel: rel in allowed_files,
            emit_event=emit_event,
            snapshot_out=written_meta,
            index_filename=tracked_index_leaf,
        )
        for warning in synced.get("warnings") or []:
            note(f"Research index: {warning}")
        if synced.get("ok") is True and synced.get("updated") is True:
            index_leaf = research.INDEX_FILENAME
            if written_meta is not None:
                written_meta.setdefault("written_stat", synced.get("written_stat"))
                written_meta.setdefault("written_sha256", synced.get("written_sha256") or "")
                index_leaf = str(written_meta.get("index_name") or research.INDEX_FILENAME)
            return tracked_index_rel or (ondisk_prefix + index_leaf)
    except research.ResearchStagingCleanupError as exc:
        raise RuntimeError(f"Research index staging cleanup failed: {exc}") from exc
    except Exception as exc:
        note(f"Research index: {exc}")
    return None


def _closeout_dirty_paths(status: str) -> dict[str, str]:
    """Parse NUL-separated porcelain with rename detection disabled to expose both endpoints."""
    return {entry[3:]: entry[:2] for entry in status.split("\0") if entry
            if not entry[3:].startswith(".hflow/")}


def run_closeout(
    spec: ExecutionSpec, *, repo_path: str, work_dir: str | None = None,
    work_branch: str | None = None, target_branch: str | None = None,
    temp_dirs: list[str] | None = None, cleanup_terminals_fn=None, cleanup_remote_fn=None,
    cleanup_ui_fn=None, run_cmd=None, emitter: EventEmitter | None = None,
    apply: bool = True, allowed_paths: list[str] | None = None,
    expected_verified_sha: str | None = None, comms: Any = None, run_id: str = "",
    included_tasks: list[str] | None = None, ui_gate: Any = None,
    research_note: Callable[[str], None] | None = None,
    ledger: Any = None, base_sha: str = "",
    rule_stages: Sequence[str] | None = None,
    allow_bracket_globs: bool = False,
) -> CloseoutResult:
    """Plan or apply closeout, optionally restricting changes to declared paths."""
    emitter = emitter if emitter is not None else EventEmitter()
    run_cmd = run_cmd or _default_closeout_cmd
    repo = Path(repo_path).expanduser().resolve()
    work = Path(work_dir).expanduser().resolve() if work_dir else repo
    policy = spec.closeout_policy
    open_pr = policy.protected_repo or policy.mode == "open_pr"
    effective_policy = "open_pr" if open_pr else "auto_merge"
    result = CloseoutResult(
        False, effective_policy if apply else policy.mode, "failed",
        target_branch=target_branch or spec.target_branch, work_branch=work_branch,
        plan_only=not apply,
    )
    announcement_run_id = run_id or spec.run_id or getattr(emitter, "run_id", "")
    eff_ledger = ledger if ledger is not None else getattr(spec, "ledger", None)
    notes = []
    preserved_worktrees: set[Path] = set()
    salvaged_worktrees: set[Path] = set()
    research_dir = ""
    research_root_err = ""
    emitter.emit("closeout_started", task_id=spec.task_id, policy=result.policy)

    def record_research_note(text: str) -> None:
        notes.append(text)
        if research_note is not None:
            research_note(text)

    def command(*args, cwd=repo):
        return run_cmd(list(args), cwd=str(cwd))

    def require(*args, cwd=repo, strip=True):
        response = command(*args, cwd=cwd)
        if response.returncode:
            raise RuntimeError(f"{' '.join(args)}: {(response.stderr or response.stdout).strip()}")
        return response.stdout.strip() if strip else response.stdout

    def announce(callback_name, **payload):
        if comms is None:
            return
        identity = (announcement_run_id, callback_name, *payload.values())
        operation_id = hashlib.sha256(repr(identity).encode("utf-8")).hexdigest()
        try:
            getattr(comms, callback_name)(announcement_run_id, operation_id=operation_id, **payload)
        except Exception as exc:
            notes.append(f"{callback_name}: {exc}")

    def cleanup_callback(label, callback):
        if callback is None:
            return False
        try:
            outcome = callback()
            if isinstance(outcome, dict):
                for raw_preserved in outcome.get("preserved_worktrees") or ():
                    if raw_preserved:
                        try:
                            preserved_worktrees.add(Path(str(raw_preserved)).expanduser().resolve())
                        except OSError:
                            pass
                for raw_salvaged in outcome.get("salvaged_worktrees") or ():
                    if raw_salvaged:
                        try:
                            salvaged_worktrees.add(Path(str(raw_salvaged)).expanduser().resolve())
                        except OSError:
                            pass
            if outcome is False or (isinstance(outcome, dict) and outcome.get("ok") is False):
                detail = ""
                if isinstance(outcome, dict) and outcome.get("errors"):
                    detail = "; ".join(str(err) for err in outcome["errors"][:3])
                raise RuntimeError(detail or "callback reported failure")
            return True
        except Exception as exc:
            notes.append(f"{label}: {exc}")
            return False

    def _primary_worktree_safe_to_remove() -> bool:
        if work in preserved_worktrees:
            record_research_note(
                f"Preserved primary worktree {work}: incomplete research salvage reported during cleanup"
            )
            return False
        if research_root_err:
            record_research_note(
                f"Preserved primary worktree {work}: unable to resolve research root ({research_root_err})"
            )
            return False
        if work in salvaged_worktrees:
            return True
        if not research_dir:
            return True
        try:
            disc = research.discover_worktree_research(
                work, research_dir=research_dir, base_sha=result.commit_sha or "",
            )
        except Exception as exc:
            record_research_note(f"Preserved primary worktree {work}: research inspection failed ({exc})")
            return False
        pending: set[str] = set()
        for rel in disc.get("all_files") or ():
            if research.is_skippable_generated_root_index(
                work, rel, disc.get("research_dir") or research_dir, base_sha=result.commit_sha or "",
            ):
                continue
            try:
                (work / rel).lstat()
            except OSError:
                continue
            pending.add(rel)
        if not pending:
            return True
        if eff_ledger is None or not announcement_run_id:
            record_research_note(
                f"Preserved primary worktree {work}: {len(pending)} unsalvaged research file(s) remain"
            )
            return False
        attempt_id = ""
        task_id = spec.task_id
        try:
            for att in reversed(eff_ledger.list_attempts(announcement_run_id)):
                wd = att.get("work_dir")
                if isinstance(wd, str) and wd.strip() and "\0" not in wd and Path(wd).expanduser().resolve() == work:
                    attempt_id = str(att.get("attempt_id") or "")
                    task_id = str(att.get("task_id") or task_id)
                    break
        except Exception:
            pass
        try:
            outcome = research.salvage_worktree_research(
                work,
                ledger=eff_ledger,
                run_id=announcement_run_id,
                task_id=task_id,
                attempt_id=attempt_id,
                research_dir=research_dir,
                base_sha=result.commit_sha or "",
            )
        except Exception as exc:
            record_research_note(f"Preserved primary worktree {work}: research salvage failed ({exc})")
            return False
        salvaged_ok = bool(outcome.get("ok", outcome.get("salvaged"))) and bool(outcome.get("complete", False))
        remaining = pending.difference(outcome.get("files") or [])
        if not salvaged_ok or remaining:
            detail = "; ".join(outcome.get("errors") or [])
            suffix = f" ({detail})" if detail else ""
            record_research_note(
                f"Preserved primary worktree {work}: incomplete research salvage{suffix}"
            )
            return False
        record_research_note(
            f"Salvaged {outcome.get('count', 0)} research file(s) from primary worktree. {outcome.get('promote_hint', '')}".strip()
        )
        return True

    def cleanup_git():
        if work != repo:
            if not work.exists():
                result.cleaned_worktrees = True
            elif not _primary_worktree_safe_to_remove():
                result.cleaned_worktrees = False
            else:
                from . import worktree_gc as _worktree_gc

                def _closeout_git(argv):
                    return command(*argv)

                res = _worktree_gc.safe_remove_worktree(
                    repo, work,
                    force=(allowed_paths is None),
                    ledger=eff_ledger,
                    prune_after=True,
                    run_cmd=_closeout_git,
                )
                if res.blocked and res.reason == "promoted_research_check_failed":
                    record_research_note(
                        f"Preserved primary worktree {work}: promoted research check failed ({res.error})"
                    )
                    result.cleaned_worktrees = False
                elif res.blocked:
                    record_research_note(
                        f"Preserved primary worktree {work}: {res.reason}"
                    )
                    result.cleaned_worktrees = False
                elif res.removed:
                    result.cleaned_worktrees = True
                    if not res.pruned:
                        if (res.error or "").startswith("git worktree prune:"):
                            raise RuntimeError(res.error)
                        detail = (res.stderr or res.error or "").strip()
                        raise RuntimeError(f"git worktree prune: {detail}")
                else:
                    force_args = ["--force"] if allowed_paths is None else []
                    detail = (res.stderr or "").strip()
                    if not detail:
                        prefix = f"{work}: "
                        if (res.error or "").startswith(prefix):
                            detail = res.error[len(prefix):]
                        else:
                            detail = res.error
                    raise RuntimeError(
                        f"git worktree remove{' --force' if force_args else ''} {work}: {detail}"
                    )
        branch = result.work_branch
        if (branch and branch != result.target_branch and branch.startswith(("hf-", "opc/"))
                and result.status == "merged" and (work == repo or result.cleaned_worktrees)):
            exists = command("git", "show-ref", "--verify", "--quiet", f"refs/heads/{branch}")
            if exists.returncode == 1:
                result.cleaned_branches = True
            elif exists.returncode == 0:
                ancestor = command("git", "merge-base", "--is-ancestor", branch, result.target_branch)
                if ancestor.returncode == 0:
                    require("git", "branch", "-D", branch)
                    result.cleaned_branches = True
                else:
                    notes.append(f"Temporary branch {branch} is no longer known to be merged")
            else:
                raise RuntimeError(f"Cannot check temporary branch {branch}: {exists.stderr.strip()}")

    try:
        if spec.dry_run and apply:
            result.ok = True
            result.status = "cleaned"
            notes.append("Dry run")
            return result

        current = require("git", "branch", "--show-current", cwd=work)
        if work_branch and work_branch != current:
            raise RuntimeError(f"Expected work branch {work_branch}, found {current or 'detached HEAD'}")
        result.work_branch = work_branch or current or None
        if not result.target_branch:
            origin_head = command("git", "symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD")
            candidates = []
            if origin_head.returncode == 0:
                candidates.append(origin_head.stdout.strip().removeprefix("origin/"))
            candidates.extend(("main", "master"))
            for candidate in dict.fromkeys(candidates):
                if command("git", "show-ref", "--verify", "--quiet", f"refs/heads/{candidate}").returncode == 0:
                    result.target_branch = candidate
                    break
            if not result.target_branch:
                result.target_branch = require("git", "branch", "--show-current") or None
        if not result.target_branch or not result.work_branch:
            raise RuntimeError("A named work branch and target branch are required")
        if result.target_branch.startswith("-"):
            raise RuntimeError("Invalid target branch")
        if open_pr and result.work_branch == result.target_branch:
            raise RuntimeError("PR closeout requires a separate work branch")

        head = require("git", "rev-parse", "--verify", "HEAD", cwd=work)
        if expected_verified_sha is not None and head != expected_verified_sha:
            raise RuntimeError(f"Expected verified SHA {expected_verified_sha}, found HEAD {head}")
        result.verified_sha = head
        target_ref = f"refs/heads/{result.target_branch}"
        target_sha = require("git", "rev-parse", "--verify", f"{target_ref}^{{commit}}")

        status = require(
            "git", "--no-optional-locks", "status", "--porcelain=v1", "-z", "--no-renames",
            "--untracked-files=all", "--ignore-submodules=none", cwd=work, strip=False,
        )
        dirty = _closeout_dirty_paths(status)
        research_dir, auto_index, research_root_err = _research_root_and_policy(work, spec)
        normalized_allowed: list[str] | None = None
        if allowed_paths is not None:
            normalized_allowed = []
            for declared in allowed_paths:
                path = Path(declared)
                if path.is_absolute() and path.is_relative_to(work):
                    path = path.relative_to(work)
                if not declared or path.is_absolute() or ".." in path.parts:
                    raise RuntimeError(f"Invalid allowed path {declared!r}")
                normalized_allowed.append(path.as_posix())
            dirty_known = frozenset(dirty.keys())
            outside = [
                path for path in dirty
                if not (
                    _allowed_research_path(
                        path,
                        normalized_allowed,
                        allow_bracket_globs=allow_bracket_globs,
                        work_dir=work,
                        known_paths=dirty_known,
                    )
                    or _allowed_research_path(
                        _normalize_research_alias_path(work, research_dir, path),
                        normalized_allowed,
                        allow_bracket_globs=allow_bracket_globs,
                        work_dir=work,
                        known_paths=dirty_known,
                    )
                )
            ]
            if outside:
                raise RuntimeError("Uncommitted changes outside allowed_paths: " + ", ".join(map(repr, outside)))

        diff_base = target_sha if target_sha != head else ""
        if not diff_base:
            cand_base = str(base_sha or "").strip()
            if not cand_base and eff_ledger is not None and announcement_run_id:
                try:
                    run_row = eff_ledger.get_run(announcement_run_id)
                    if isinstance(run_row, dict):
                        cand_base = str(run_row.get("base_sha") or "").strip()
                except Exception:
                    cand_base = ""
            if cand_base and cand_base != head:
                if command("git", "cat-file", "-e", f"{cand_base}^{{commit}}", cwd=work).returncode == 0:
                    diff_base = cand_base

        effective_rule_stages = tuple(
            dict.fromkeys(str(s) for s in (rule_stages or ("closeout",)) if str(s))
        ) or ("closeout",)
        rule_reports: list[Any] = []
        for stage_name in effective_rule_stages:
            try:
                stage_report = repo_rules.evaluate_repo_rules(
                    repo, stage=stage_name, work_dir=work, target_sha=head, base_sha=target_sha,
                    apply=apply, run_id=announcement_run_id, repo_hint=repo,
                )
            except ValueError as exc:
                raise RuntimeError(f"Repository rules: {exc}") from exc
            rule_reports.append(stage_report)
            if apply and (stage_report.blocked or not stage_report.passed):
                raise RuntimeError(stage_report.summary or "Blocked by repository rules")
        gate = _coerce_ui_gate(ui_gate)
        if _ui_gate_open(gate):
            result.ui_verify = gate
        if apply and _ui_gate_open(gate) and gate.get("blocked") is True:
            raise RuntimeError(str(gate.get("reason") or "").strip() or "UI verification blocked closeout")

        if apply and auto_index and research_dir:
            written_meta: dict[str, Any] = {}
            generated = _sync_research_index(
                work, spec, research_dir, dirty, base=diff_base,
                in_scope=lambda p: normalized_allowed is None or _allowed_research_path(
                    p,
                    normalized_allowed,
                    allow_bracket_globs=allow_bracket_globs,
                    work_dir=work,
                    known_paths=frozenset(dirty.keys()),
                ),
                git=lambda *args: command(*args, cwd=work), note=record_research_note,
                run_id=announcement_run_id, ledger=eff_ledger,
                emit_event=False,
                written_meta=written_meta,
            )
            if generated:
                def _rollback_generated_index() -> None:
                    research._rollback_index_if_unchanged(
                        work,
                        research_dir,
                        written_stat=written_meta.get("written_stat"),
                        written_sha256=str(written_meta.get("written_sha256") or ""),
                        had_before=bool(written_meta.get("had_before", False)),
                        prior_bytes=written_meta.get("prior_bytes"),
                        index_name=str(written_meta.get("index_name") or research.INDEX_FILENAME),
                        prior_mode=written_meta.get("prior_mode"),
                    )

                # Re-evaluate all required repository rule stages with the generated INDEX.md on disk
                # so a rule that rejects INDEX.md cannot be bypassed; roll back cleanly on denial.
                for stage_name in effective_rule_stages:
                    try:
                        post_rule_report = repo_rules.evaluate_repo_rules(
                            repo, stage=stage_name, work_dir=work, target_sha=head, base_sha=target_sha,
                            apply=apply, run_id=announcement_run_id, repo_hint=repo,
                        )
                    except ValueError as exc:
                        _rollback_generated_index()
                        raise RuntimeError(f"Repository rules: {exc}") from exc
                    if post_rule_report.blocked or not post_rule_report.passed:
                        _rollback_generated_index()
                        raise RuntimeError(post_rule_report.summary or "Blocked by repository rules")

                if announcement_run_id:
                    try:
                        research._emit_research_event(
                            eff_ledger,
                            announcement_run_id,
                            "research.indexed",
                            {
                                "research_dir": research_dir,
                                "index_path": generated,
                            },
                        )
                    except Exception:
                        pass

                # Refresh only the generated path, never widen the validated snapshot.
                status = require(
                    "git", "--no-optional-locks", "status", "--porcelain=v1", "-z", "--no-renames",
                    "--untracked-files=all", "--ignore-submodules=none", "--", f":(top,literal){generated}",
                    cwd=work, strip=False,
                )
                dirty.pop(generated, None)
                for entry in status.split("\0"):
                    if entry[3:] == generated:
                        dirty[generated] = entry[:2]

        try:
            research_audit = research.audit_run_research(
                repo, ledger=eff_ledger, run_id=announcement_run_id, work_dir=work,
                research_dir=research_dir or None, spec_policy=getattr(spec, "research", None),
                base_sha=diff_base or head,
            )
            if research_audit.get("has_activity"):
                result.research_summary = research_audit
            for artifact in research_audit.get("unpromoted_artifacts") or []:
                uri = str(artifact.get("uri") or artifact.get("kind") or "research artifact")
                record_research_note(f"Unpromoted research artifact: {uri}")
        except Exception as exc:
            record_research_note(f"Research audit: {exc}")

        if not apply:
            for stage_report in rule_reports:
                if stage_report.matched_packs:
                    notes.append(f"Repository rules: {stage_report.summary}")
                    notes.extend(warning for item in stage_report.results for warning in item.warnings)
            if _ui_gate_open(gate):
                one_line = str(gate.get("one_line") or "").strip()
                if one_line:
                    notes.append(one_line)
            notes.append(f"Verified HEAD {head} on {result.work_branch}")
            notes.append(f"Target {result.target_branch} at {target_sha}")
            notes.append("Stage and commit " + ", ".join(map(repr, dirty)) if dirty else "Use existing commit")
            if open_pr:
                notes.append(f"Push {result.work_branch} to origin and open a PR targeting {result.target_branch}")
            elif result.work_branch != result.target_branch:
                notes.append(f"Merge {result.work_branch} into {result.target_branch}")
            if policy.auto_push and not open_pr:
                notes.append(f"Push {result.target_branch} to origin")
            if policy.cleanup_all:
                if work != repo:
                    notes.append(f"Remove worktree {str(work)!r} and prune worktree metadata")
                if (not open_pr and result.work_branch != result.target_branch
                        and result.work_branch.startswith(("hf-", "opc/"))):
                    notes.append(f"Remove merged temporary branch {result.work_branch}")
                if temp_dirs:
                    notes.append("Clean temporary directories " + ", ".join(map(repr, temp_dirs)))
                if cleanup_terminals_fn is not None:
                    notes.append("Clean terminals")
                if cleanup_remote_fn is not None:
                    notes.append("Clean remote resources")
                if cleanup_ui_fn is not None:
                    notes.append("Clean UI capture scratch and orphaned temp dirs")
            result.ok = True
            result.status = "plan_ready"
            return result

        if dirty:
            pathspecs = {path: f":(top,literal){path}" for path in dirty}
            changes = ("--", *pathspecs.values())
            to_stage = [pathspecs[path] for path, xy in dirty.items() if xy[1] != " "]
            if to_stage:
                require("git", "add", "-A", "--", *to_stage, cwd=work)
            staged = command("git", "diff", "--cached", "--quiet", *changes, cwd=work)
            if staged.returncode == 1:
                title = " ".join(spec.title.split())
                conventional = re.match(r"^(fix|feat)(?:\([^)]+\))?!?:\s*(.*)$", title, re.I)
                kind = conventional[1].lower() if conventional else (
                    "fix" if re.match(r"^(fix|repair|bugfix)\b", title, re.I) else "feat"
                )
                subject = conventional[2] if conventional else title
                scope = re.sub(r"[^\w./-]+", "-", spec.project).strip("-") or "project"
                digest = getattr(spec, "verify_digest", None) or hashlib.sha256(
                    _closeout_digest_material(spec).encode("utf-8")
                ).hexdigest()
                trailers = (f"Task-ID: {' '.join(spec.task_id.split())}\n"
                            f"Formation: {spec.formation}\nVerify-Digest: {digest}")
                require("git", "commit", "--only", "-m", f"{kind}({scope}): {subject}",
                        "-m", trailers, *changes, cwd=work)
            elif staged.returncode != 0:
                raise RuntimeError(staged.stderr.strip() or "Unable to inspect staged changes")
        result.commit_sha = require("git", "rev-parse", "HEAD", cwd=work)
        result.status = "committed"

        if open_pr:
            require("git", "push", "-u", "origin", result.work_branch, cwd=work)
            pr = require("gh", "pr", "create", "--fill", "--base", result.target_branch,
                         "--head", result.work_branch, cwd=work)
            match = re.search(r"https?://[^\s/<>]+(?:/[^\s/<>]+)*/pull/\d+(?=$|[\s<>),.])", pr)
            if not match:
                raise RuntimeError("gh pr create returned no PR URL")
            result.pr_url = match[0]
            result.status = "pr_open"
            announce("announce_pr", target_ref=result.target_branch, work_branch=result.work_branch,
                     pr_url=result.pr_url, verified_sha=result.commit_sha)
        else:
            original = require("git", "branch", "--show-current")
            if original != result.target_branch:
                require("git", "checkout", result.target_branch)
            if result.work_branch != result.target_branch:
                before_sha = require("git", "rev-parse", "--verify", target_ref)
                merge = command("git", "merge", "--ff", "--no-edit", result.commit_sha)
                if merge.returncode:
                    if command("git", "rev-parse", "--verify", "--quiet", "MERGE_HEAD").returncode == 0:
                        require("git", "merge", "--abort")
                    if original and original != result.target_branch:
                        require("git", "checkout", original)
                    raise RuntimeError(f"Merge {result.work_branch}: {merge.stderr.strip() or merge.stdout.strip()}")
                if comms is not None:
                    after_sha = require("git", "rev-parse", "--verify", target_ref)
                    if before_sha != after_sha:
                        announce("announce_merge", target_ref=result.target_branch, before_sha=before_sha,
                                 after_sha=after_sha,
                                 included_tasks=included_tasks if included_tasks is not None else [spec.task_id])
            result.status = "merged"
            if policy.auto_push:
                try:
                    require("git", "push", "origin", result.target_branch)
                except (OSError, RuntimeError) as exc:
                    result.status = "failed"
                    raise RuntimeError(f"Merged locally into {result.target_branch}. Push failed: {exc}") from exc
        result.ok = True

        if policy.cleanup_all:
            result.cleaned_terminals = cleanup_callback("Terminal cleanup", cleanup_terminals_fn)
            try:
                cleanup_git()
            except (OSError, RuntimeError) as exc:
                notes.append(f"Git cleanup: {exc}")
            result.cleaned_temp_dirs = True
            for path_str in temp_dirs or []:
                try:
                    path = Path(path_str).expanduser()
                    path = path if path.is_absolute() else repo / path
                    resolved = path.resolve()
                    if not _safe_temp_dir(resolved, repo, work):
                        raise ValueError(f"Refused to remove {path}")
                    if path.is_symlink():
                        path.unlink()
                    elif path.exists():
                        shutil.rmtree(path)
                except (OSError, RuntimeError, ValueError) as exc:
                    result.cleaned_temp_dirs = False
                    notes.append(f"Temporary directory cleanup: {exc}")
            if cleanup_ui_fn is not None:
                result.cleaned_ui_scratch = cleanup_callback("UI cleanup", cleanup_ui_fn)
            cleanup_callback("Remote cleanup", cleanup_remote_fn)
    except (OSError, RuntimeError) as exc:
        result.status = "failed"
        notes.append(str(exc))
    finally:
        result.summary = " | ".join(notes) or result.status
        emitter.emit("closeout_completed", task_id=spec.task_id, **result.to_dict())

    return result
