"""Autonomous delivery engine, high-tier Release Judge, and Plannotator Inbox escalation.

Implements:
- Repository delivery capability detection (GitHub/non-GitHub/local-only, CI workflows, branches).
- Heterogeneous high-tier Release Judge selection and headless read-only invocation.
- Brace-balanced strict JSON verdict parsing with safe escalation on malformed output.
- Deterministic Python safety guardrails that LLM judges cannot bypass (hard gates, dirty WIP
  isolation, confidence floor, dual-judge consensus, forbidden-pattern scanning, abort lock).
- Compliant Plannotator Inbox `:::question` formatting and idempotent CLI card dispatch.
- Ledger-backed idempotent `DeliveryEngine` supporting `local_commit`, `local_merge`,
  `push_branch`, `open_pr`, `pr_auto_merge`, `custom_ship`, `ship_steps`, agent shipping,
  `post_ship_verify`, and `rollback_command`.

Pure Python 3.10+ standard library only.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import replace
from fnmatch import fnmatchcase
import hashlib
import inspect
import json
import math
import ntpath
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import signal
import subprocess
import time
from types import SimpleNamespace
from typing import Any, Sequence
from urllib.parse import urlsplit

from . import model_stack, qa_closeout, repo_rules, resources, ui_verify, research
from .contracts import (
    DEFAULT_DELIVERY_AUTONOMY,
    DEFAULT_DELIVERY_CI_TIMEOUT_SECS,
    DEFAULT_DELIVERY_JUDGE_SLOT,
    DEFAULT_DELIVERY_JUDGE_TIMEOUT_SECS,
    DEFAULT_DELIVERY_MIN_CONFIDENCE,
    DEFAULT_DELIVERY_REUSE_QA_VERDICT,
    DEFAULT_DELIVERY_STALE_JUDGING_SECS,
    DELIVERY_AUTONOMY_MODES,
    DELIVERY_DECISIONS,
    DELIVERY_SHIP_MODES,
    DELIVERY_TARGETS,
    CloseoutPolicy,
    DeliveryPolicy,
    DeliveryResult,
    DeliveryVerdict,
    ENV_HFLOW_ACTOR,
    ENV_HFLOW_ATTEMPT_ID,
    ENV_HFLOW_ROLE,
    ENV_HFLOW_RUN_ID,
    ENV_HFLOW_TASK_ID,
    ENV_HFLOW_WORKER,
    EventEmitter,
    ExecutionSpec,
    delivery_config,
    load_user_config,
    new_id,
    utc_now_iso,
)

DEFAULT_FORBID_PATTERNS: tuple[str, ...] = (
    r"confirm_prod\s*[:=]\s*true",
    r"--confirm-prod\b",
    r"\benv\s*=\s*prod\b",
    r"git\s+push\b.*(?:--force(?:-with-lease)?|\s-f)(?=\s|$)",
    r"\bDROP\s+(?:DATABASE|TABLE|SCHEMA)\b",
    r"\brm\s+(?:-rf|-fr|-r\s+-f|-f\s+-r)\s+/(?:\s|$|\*|;|&&|\|\|)",
)

DEFAULT_ESCALATION_TRIGGERS: tuple[str, ...] = (
    "hard_gate_failed",
    "dirty_unrelated_wip_conflict",
    "ambiguous_product_tradeoff",
    "breaking_api_or_schema_migration",
    "secret_or_permission_or_billing",
    "gate_waiver_required",
    "judge_split_or_low_confidence",
    "forbidden_action_detected",
)

_HIGH_TIER_FALLBACK: tuple[str, ...] = ("agy", "cursor-high", "codex", "claude")
_FAILED_GATE_STATUSES: frozenset[str] = frozenset({
    "fail", "failed", "error", "timeout", "blocked", "cancelled", "canceled", "plan_error",
})
_FAILED_GATE_STATES: frozenset[str] = frozenset({
    "blocked", "failed", "fail", "error", "timeout",
})
_FAILED_SAFETY_STATUSES: frozenset[str] = frozenset({
    "fail", "failed", "error", "timeout",
})
_NON_PASS_GATE_STATUSES: frozenset[str] = frozenset({
    "not_run", "pending", "pending_gate", "running", "queued", "in_progress",
    "skipped", "skip", "skipped_unavailable", "inconclusive", "cancelled", "canceled",
    "fail", "failed", "error", "timeout", "blocked", "plan_error", "capture_error",
    "not_ready", "aborted", "unknown",
})
_NON_PASS_GATE_STATES: frozenset[str] = frozenset({
    "not_run", "missing", "stale", "blocked", "inconclusive", "pending", "pending_gate",
    "queued", "running", "in_progress", "skipped", "skip", "skipped_unavailable",
    "cancelled", "canceled", "failed", "fail", "error", "timeout", "plan_error",
    "aborted", "draft", "waived", "unknown",
})
_REUSABLE_QA_VERDICT_KINDS: frozenset[str] = frozenset({"qa", "audit", "independent_audit"})
_UNKNOWN_FAMILIES: frozenset[str] = frozenset({"", "unknown", "any"})
_NON_HETEROGENEOUS_CHECK_FAMILIES: frozenset[str] = frozenset({"", "unknown", "any", "mock"})
_KNOWN_MODEL_FAMILIES: frozenset[str] = frozenset(
    fam.strip().lower() for _, fam in model_stack._FAMILY_PATTERNS if fam
)
_NON_AUTHOR_ROLES: frozenset[str] = frozenset({"auditor", "navigator", "judge"})
_BLOCKING_FINDING_SEVERITIES: frozenset[str] = frozenset({
    "p0", "p1", "critical", "high", "error", "blocker", "blocking", "fatal", "must_fix", "severe",
})
_CI_FAIL_CONCLUSIONS: frozenset[str] = frozenset({
    "FAILURE", "TIMED_OUT", "CANCELLED", "ACTION_REQUIRED", "STARTUP_FAILURE", "ERROR", "STALE",
})
_CI_PENDING_STATES: frozenset[str] = frozenset({
    "QUEUED", "IN_PROGRESS", "PENDING", "WAITING", "REQUESTED", "EXPECTED",
})
_CI_PASS_CONCLUSIONS: frozenset[str] = frozenset({"SUCCESS", "NEUTRAL", "SKIPPED"})
_CI_PASS_STATES: frozenset[str] = frozenset({"SUCCESS"})
_DESTRUCTIVE_FORBID_RES: tuple[re.Pattern[str], ...] = (
    re.compile(r"git\s+push\b.*(?:--force(?:-with-lease)?|\s-f)(?=\s|$)", re.IGNORECASE),
    re.compile(r"\brm\s+(?:-rf|-fr|-r\s+-f|-f\s+-r)\s+/(?:\s|$|\*|;|&&|\|\|)", re.IGNORECASE),
)
_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07]*(?:\x07|\x1b\\)")
_FENCED_BLOCK_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)```", re.IGNORECASE)
_GITHUB_SCP_RE = re.compile(r"^(?:[^/@]+@)?github\.com:[^/].+", re.IGNORECASE)
_PR_URL_RE = re.compile(r"https?://[^\s/<>]+(?:/[^\s/<>]+)*/pull/\d+(?=$|[\s<>),.])")
_GH_ACTIONS_RUN_RE = re.compile(r"/actions/runs/(\d+)")
_INVALID_MODEL_RE = re.compile(
    r"\b(?:invalid|unknown|unrecogni[sz]ed|unsupported|no such)\s+(?:--)?model\b"
    r"|\bmodel\b[^\n]{0,160}\b(?:not\s+(?:found|supported|recogni[sz]ed|a\s+known\s+model)"
    r"|does\s+not\s+exist|is\s+(?:invalid|unknown|unsupported))\b"
    r"|\bmodel_not_found\b|\binvalid\s+value\b[^\n]{0,120}\bfor\s+['\"]?(?:--model|-m)\b",
    re.IGNORECASE,
)
_RECOMMENDED_TAG_RE = re.compile(r"\s*\(\s*recommended\s*\)\s*", re.IGNORECASE)
_NEGATIVE_STOP_WORDS: frozenset[str] = frozenset({"", "no", "none", "n/a", "na", "-", "--"})

_MAX_DIFF_EXCERPT_CHARS = 16000
_JUDGE_TIMEOUT_SECS = DEFAULT_DELIVERY_JUDGE_TIMEOUT_SECS
_SHIP_AGENT_TIMEOUT_SECS = 300
_SHELL_STEP_TIMEOUT_SECS = 600
_INBOX_TIMEOUT_SECS = 20
_CI_POLL_INTERVAL_SECS = 15.0
_CI_REGISTER_GRACE_SECS = 45.0
_CI_REGISTER_POLL_INTERVAL_SECS = 5.0

_SANITIZED_ENV_KEYS: tuple[str, ...] = (
    "PYTHONPATH",
    ENV_HFLOW_WORKER,
    ENV_HFLOW_RUN_ID,
    ENV_HFLOW_TASK_ID,
    ENV_HFLOW_ATTEMPT_ID,
    ENV_HFLOW_ACTOR,
    ENV_HFLOW_ROLE,
)


# ---------------------------------------------------------------------------
# Internal Process, Git, and Data Normalization Helpers
# ---------------------------------------------------------------------------


def _normalize_proc(raw: Any) -> SimpleNamespace:
    if isinstance(raw, SimpleNamespace):
        return raw
    if isinstance(raw, dict):
        return SimpleNamespace(
            returncode=int(raw.get("returncode", 0 if raw.get("ok") else 1)),
            stdout=str(raw.get("stdout") or ""),
            stderr=str(raw.get("stderr") or ""),
        )
    return SimpleNamespace(
        returncode=int(getattr(raw, "returncode", 0)),
        stdout=str(getattr(raw, "stdout", "") or ""),
        stderr=str(getattr(raw, "stderr", "") or ""),
    )


def _call_run_cmd(
    run_cmd: Any,
    argv: list[str],
    *,
    cwd: str | None = None,
    input_text: str | None = None,
    timeout: int | float | None = 30,
    env: dict[str, str] | None = None,
) -> SimpleNamespace:
    """Invoke either a custom `run_cmd` test double or stdlib `subprocess.run`."""
    if run_cmd is None:
        try:
            io_kwargs: dict[str, Any] = (
                {"input": input_text.encode("utf-8", errors="surrogateescape")}
                if input_text is not None
                else {"stdin": subprocess.DEVNULL}
            )
            proc = subprocess.run(
                argv,
                cwd=cwd,
                capture_output=True,
                timeout=timeout,
                env=env,
                check=False,
                **io_kwargs,
            )
            return SimpleNamespace(
                returncode=proc.returncode,
                stdout=(proc.stdout or b"").decode("utf-8", errors="surrogateescape"),
                stderr=(proc.stderr or b"").decode("utf-8", errors="surrogateescape"),
            )
        except subprocess.TimeoutExpired as exc:
            out_raw = exc.stdout
            err_raw = exc.stderr
            return SimpleNamespace(
                returncode=124,
                stdout=(
                    out_raw.decode("utf-8", errors="surrogateescape")
                    if isinstance(out_raw, bytes)
                    else str(out_raw or "")
                ),
                stderr=(
                    err_raw.decode("utf-8", errors="surrogateescape")
                    if isinstance(err_raw, bytes)
                    else str(err_raw or f"Command timed out after {timeout}s")
                ),
            )
        except OSError as exc:
            return SimpleNamespace(returncode=127, stdout="", stderr=str(exc))

    kwargs: dict[str, Any] = {}
    try:
        sig = inspect.signature(run_cmd)
        params = sig.parameters
        has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        if cwd is not None and (has_varkw or "cwd" in params):
            kwargs["cwd"] = cwd
        if input_text is not None:
            if has_varkw or "input" in params:
                kwargs["input"] = input_text
            elif "input_data" in params:
                kwargs["input_data"] = input_text
        if timeout is not None and (has_varkw or "timeout" in params):
            kwargs["timeout"] = timeout
        if env is not None and (has_varkw or "env" in params):
            kwargs["env"] = env
    except (TypeError, ValueError):
        if cwd is not None:
            kwargs["cwd"] = cwd
    try:
        return _normalize_proc(run_cmd(argv, **kwargs))
    except subprocess.TimeoutExpired as exc:
        return SimpleNamespace(
            returncode=124,
            stdout=str(exc.stdout or ""),
            stderr=str(exc.stderr or f"Command timed out after {timeout}s"),
        )
    except OSError as exc:
        return SimpleNamespace(returncode=127, stdout="", stderr=str(exc))


def _sanitized_headless_env() -> dict[str, str]:
    env = dict(os.environ)
    for key in _SANITIZED_ENV_KEYS:
        env.pop(key, None)
    return env


def _dedupe_strs(items: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        text = str(item or "").strip()
        if text and text not in seen:
            seen.add(text)
            out.append(text)
    return out


def _is_github_remote_url(remote_url: str) -> bool:
    url = (remote_url or "").strip()
    if not url:
        return False
    if "://" in url:
        try:
            parsed = urlsplit(url)
        except ValueError:
            return False
        host = (parsed.hostname or "").strip().lower()
        return host == "github.com"
    return bool(_GITHUB_SCP_RE.match(url))


def _unescape_git_c_quoted(raw: str) -> str:
    """Decode Git C-quoted porcelain path without translating literal backslashes into slashes."""
    if not (len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"'):
        return raw
    inner = raw[1:-1]
    out = bytearray()
    i = 0
    n = len(inner)
    simple = {"a": 7, "b": 8, "t": 9, "n": 10, "v": 11, "f": 12, "r": 13, '"': 34, "\\": 92}
    while i < n:
        ch = inner[i]
        if ch == "\\" and i + 1 < n:
            nxt = inner[i + 1]
            if nxt in simple:
                out.append(simple[nxt])
                i += 2
                continue
            if i + 3 < n and all(c in "01234567" for c in inner[i + 1 : i + 4]):
                out.append(int(inner[i + 1 : i + 4], 8) & 0xFF)
                i += 4
                continue
        out.extend(ch.encode("utf-8", errors="surrogateescape"))
        i += 1
    return out.decode("utf-8", errors="surrogateescape")


def _parse_porcelain_v1(output: str) -> dict[str, str]:
    """Parse `git status --porcelain=v1` (NUL-separated `-z` or legacy line output) excluding `.hflow/`."""
    if not output:
        return {}
    if "\0" in output:
        return qa_closeout._closeout_dirty_paths(output)
    dirty: dict[str, str] = {}
    for line in output.splitlines():
        if len(line) < 4:
            continue
        xy = line[:2]
        raw_path = line[3:]
        if " -> " in raw_path and not raw_path.startswith('"'):
            raw_path = raw_path.split(" -> ", 1)[1]
        elif '" -> "' in raw_path:
            raw_path = '"' + raw_path.split('" -> "', 1)[1]
        norm = _unescape_git_c_quoted(raw_path)
        while norm.startswith("./"):
            norm = norm[2:]
        norm = norm.lstrip("/")
        if not norm or norm == ".hflow" or norm.startswith(".hflow/"):
            continue
        dirty[norm] = xy
    return dirty


def _normalize_rel_posix(path_str: str) -> str:
    cleaned = str(path_str or "")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    return cleaned.rstrip("/")


def _is_existing_literal_scope(
    pat: str,
    *,
    work_dir: Path | str | None = None,
    known_paths: set[str] | frozenset[str] | None = None,
) -> bool:
    """Return True when a bracket-only pattern exists literally in ``work_dir`` or ``known_paths``."""
    stripped = pat.rstrip("/")
    if known_paths and (pat in known_paths or stripped in known_paths):
        return True
    if work_dir is not None and stripped:
        try:
            os.lstat(Path(work_dir) / stripped)
            return True
        except OSError:
            pass
    return False


def _path_in_allowed(
    rel_path: str,
    allowed_paths: list[str],
    *,
    work_dir: Path | str | None = None,
    known_paths: set[str] | frozenset[str] | None = None,
) -> bool:
    """Match a changed Git path against ``allowed_paths`` with worktree-aware literal bracket disambiguation.

    Literal paths always match via ``Path.is_relative_to``. Patterns containing ``*`` or ``?``
    (without backslashes) also match as repository globs. Bracket-only patterns (containing ``[``
    without ``*``, ``?``, or ``\\``) match strictly literally when the path exists in ``work_dir``
    or ``known_paths`` (protecting dynamic routes like ``web/[id].tsx`` from authorizing sibling
    files like ``web/i.tsx``), and otherwise preserve baseline bracket-glob matching (e.g.
    ``pkg/feature-[ab].py``).
    """
    norm_path = _normalize_rel_posix(rel_path)
    if not norm_path:
        return True
    if not allowed_paths:
        return False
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
            elif "[" in pat and not _is_existing_literal_scope(
                pat, work_dir=work_dir, known_paths=known_paths,
            ):
                glob_patterns.append(pat)
        literal_patterns.append(pat)
    from . import memory
    if glob_patterns:
        try:
            memory._normalize_paths(glob_patterns)
        except Exception:
            return False
    for pat in literal_patterns:
        try:
            if Path(norm_path).is_relative_to(Path(pat)):
                return True
        except ValueError:
            pass
    if not glob_patterns:
        return False
    try:
        return bool(memory.path_matches_scope(norm_path, glob_patterns))
    except Exception:
        # Fail closed on malformed scope patterns instead of falling back to slash-crossing fnmatch.
        return False


def _added_diff_lines(diff_text: str) -> list[str]:
    added: list[str] = []
    for line in (diff_text or "").splitlines():
        if line.startswith("+") and not line.startswith("+++"):
            added.append(line[1:])
    return added


def _compile_forbid_patterns(extra_patterns: list[str] | tuple[str, ...] | None = None) -> list[re.Pattern[str]]:
    compiled: list[re.Pattern[str]] = []
    seen: set[str] = set()
    for pat in (*DEFAULT_FORBID_PATTERNS, *(extra_patterns or ())):
        text = str(pat or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        try:
            compiled.append(re.compile(text, re.IGNORECASE))
        except re.error:
            continue
    return compiled


def _scan_forbidden(
    texts: list[str],
    *,
    extra_patterns: list[str] | tuple[str, ...] | None = None,
) -> tuple[bool, list[str]]:
    """Return `(is_destructive, matched_descriptions)` across candidate command/diff texts."""
    compiled = _compile_forbid_patterns(extra_patterns)
    destructive = False
    matches: list[str] = []
    for text in texts:
        if not text:
            continue
        for pat in _DESTRUCTIVE_FORBID_RES:
            if pat.search(text):
                destructive = True
                matches.append(f"destructive:{pat.pattern}")
        for pat in compiled:
            if pat.search(text):
                matches.append(pat.pattern)
    return destructive, _dedupe_strs(matches)


def _safety_failed(gate_entry: Any) -> bool:
    if isinstance(gate_entry, dict):
        raw = gate_entry.get("safety_status")
    else:
        raw = getattr(gate_entry, "safety_status", None)
    return str(raw or "").strip().lower() in _FAILED_SAFETY_STATUSES


def hard_gate_blockers(gates: dict[str, Any] | None) -> list[str]:
    """Names of verify / safety / rules gates that already failed."""
    if not isinstance(gates, dict):
        return []
    blocked: list[str] = []
    for name in ("verify", "safety", "rules"):
        entry = gates.get(name)
        if entry is None:
            continue
        if _gate_failed(entry) or _safety_failed(entry):
            blocked.append("safety" if _safety_failed(entry) and name != "rules" else name)
    return list(dict.fromkeys(blocked))


def _gate_failed(gate_entry: Any) -> bool:
    if gate_entry is None:
        return False
    if isinstance(gate_entry, bool):
        return gate_entry is False
    if not isinstance(gate_entry, dict):
        to_dict = getattr(gate_entry, "to_dict", None)
        if callable(to_dict):
            try:
                gate_entry = to_dict()
            except Exception:
                return False
        else:
            passed = getattr(gate_entry, "passed", None)
            ok = getattr(gate_entry, "ok", None)
            blocked = getattr(gate_entry, "blocked", None)
            status = str(getattr(gate_entry, "status", "") or "").strip().lower()
            state = str(getattr(gate_entry, "state", "") or "").strip().lower()
            return (
                (passed is False)
                or (ok is False)
                or (blocked is True)
                or (status in _FAILED_GATE_STATUSES)
                or (state in _FAILED_GATE_STATES)
            )
    if not isinstance(gate_entry, dict):
        return False
    if gate_entry.get("passed") is False:
        return True
    if gate_entry.get("ok") is False:
        return True
    if gate_entry.get("blocked") is True:
        return True
    status = str(gate_entry.get("status") or "").strip().lower()
    if status in _FAILED_GATE_STATUSES:
        return True
    state = str(gate_entry.get("state") or "").strip().lower()
    if state in _FAILED_GATE_STATES:
        return True
    return False


def _normalize_gate_dict(gate_entry: Any) -> dict[str, Any] | None:
    if isinstance(gate_entry, dict):
        return dict(gate_entry)
    to_dict = getattr(gate_entry, "to_dict", None)
    if callable(to_dict):
        try:
            data = to_dict()
            return dict(data) if isinstance(data, dict) else None
        except Exception:
            return None
    return None


def _verify_entry_is_standin_excluded(data: dict[str, Any]) -> bool:
    cid = str(data.get("check_id") or "").strip().lower()
    return cid == "ui_verify" or cid.endswith("-fail-first")


def _gate_strictly_passed(
    gate_name: str,
    gate_entry: Any,
    *,
    subject_sha: str = "",
    require_safety_pass: bool = False,
    expected_command: str = "",
) -> bool:
    """Strict positive whitelist gate check used exclusively by the QA-verdict reuse fast-path."""
    if gate_entry is None:
        return False
    if isinstance(gate_entry, bool):
        if gate_entry is not True:
            return False
        if require_safety_pass:
            return False
        return True
    data = _normalize_gate_dict(gate_entry)
    if not data:
        return False

    if _gate_failed(data) or _safety_failed(data):
        return False

    # Reject any contradictory or non-boolean truthiness on explicit boolean flags.
    for pos_key in ("passed", "ok", "verify_passed"):
        if pos_key in data and data[pos_key] is not None and data[pos_key] is not True:
            return False
    for neg_key in ("blocked", "skipped", "skipped_audit"):
        if neg_key in data and data[neg_key] is not None and data[neg_key] is not False:
            return False

    # Reject non-string values on status/state/decision/result fields.
    for str_key in ("status", "state", "decision", "result"):
        if str_key in data and data[str_key] is not None and not isinstance(data[str_key], str):
            return False

    status = str(data.get("status") or "").strip().lower()
    state = str(data.get("state") or "").strip().lower()
    decision = str(data.get("decision") or "").strip().lower()
    result_val = str(data.get("result") or "").strip().lower()

    if status in _NON_PASS_GATE_STATUSES:
        return False
    if state in _NON_PASS_GATE_STATES:
        return False
    if decision and decision != "pass":
        return False
    if result_val and result_val not in ("pass", "passed"):
        return False

    if "verdict" in data and data["verdict"] is not None:
        raw_verdict = data["verdict"]
        if isinstance(raw_verdict, str):
            v_str = raw_verdict.strip().lower()
            if v_str and v_str not in ("pass", "passed"):
                return False
        elif isinstance(raw_verdict, dict) or hasattr(raw_verdict, "to_dict"):
            if not _gate_strictly_passed("qa", raw_verdict, subject_sha=subject_sha):
                return False
        else:
            return False

    if data.get("circuit_breaker"):
        return False
    if "last_verdict" in data and data["last_verdict"] is not None:
        if not _gate_strictly_passed("qa", data["last_verdict"], subject_sha=subject_sha):
            return False

    if "failure_domain" in data and data["failure_domain"] is not None:
        if not isinstance(data["failure_domain"], str) or data["failure_domain"].strip() != "":
            return False

    if "exit_code" in data and data["exit_code"] is not None:
        exit_code = data["exit_code"]
        if isinstance(exit_code, bool) or exit_code != 0:
            return False

    raw_safety = data.get("safety_status")
    if raw_safety is not None and not isinstance(raw_safety, str):
        return False
    safety = str(raw_safety or "").strip().lower()
    if raw_safety is not None and safety != "":
        if safety not in ("pass", "not_run"):
            return False
    if require_safety_pass and safety != "pass":
        return False

    name = str(gate_name or "").strip().lower()
    sha_norm = str(subject_sha or "").strip()
    if sha_norm and not (name == "ui_verify" and state == "off"):
        entry_subject_sha = str(data.get("subject_sha") or "").strip()
        entry_head_sha = str(data.get("head_sha") or "").strip()
        if entry_subject_sha and entry_subject_sha != sha_norm:
            return False
        if entry_head_sha and entry_head_sha != sha_norm:
            return False

    if name == "verify":
        if status and status not in ("pass", "passed"):
            return False
        if state and state not in ("pass", "passed"):
            return False
        exp_cmd = str(expected_command or "").strip()
        if exp_cmd:
            if _verify_entry_is_standin_excluded(data):
                return False
            has_cmd_meta = ("command" in data) or bool(str(data.get("check_id") or "").strip())
            if has_cmd_meta:
                entry_cmd = str(data.get("command") or "").strip()
                if not entry_cmd or entry_cmd != exp_cmd:
                    return False
        return (
            status in ("pass", "passed")
            or state in ("pass", "passed")
            or data.get("passed") is True
            or data.get("ok") is True
        )

    if name in ("closeout", "release", "rules"):
        if state and state not in ("pass", "passed"):
            return False
        rule_ok = (
            data.get("passed") is True
            and data.get("blocked") is not True
            and status in ("", "pass", "passed", "no_rules", "warn")
        )
        closeout_ok = (
            data.get("ok") is True
            and status in ("plan_ready", "committed", "merged", "pr_open", "cleaned", "pass", "passed")
        )
        return rule_ok or closeout_ok

    if name == "ui_verify":
        if data.get("blocked") is True:
            return False
        if state == "off":
            return status in ("", "off", "pass", "passed")
        if state == "pass":
            return status in ("", "pass", "passed")
        if not state:
            if status and status not in ("pass", "passed"):
                return False
            return data.get("passed") is True
        return False

    if status and status not in ("pass", "passed"):
        return False
    if state and state not in ("pass", "passed"):
        return False
    return (
        data.get("passed") is True
        or data.get("ok") is True
        or status in ("pass", "passed")
        or state in ("pass", "passed")
        or decision == "pass"
        or result_val in ("pass", "passed")
    )


def _summarize_ledger_verify_results(
    results: Sequence[Any],
    *,
    subject_sha: str = "",
    expected_command: str = "",
    safety_command: str = "",
) -> dict[str, Any] | None:
    """Summarize ledger VerifyResult records for `subject_sha` (keyed by task_id+check_id+command, fail-closed)."""
    if not results:
        return None
    sha_norm = str(subject_sha or "").strip()
    latest_by_check: dict[tuple[str, str, str], dict[str, Any]] = {}
    ordered_keys: list[tuple[str, str, str]] = []
    for item in results:
        data = _normalize_gate_dict(item)
        if not data:
            continue
        item_sha = str(data.get("subject_sha") or "").strip()
        if sha_norm and item_sha != sha_norm:
            continue
        task_key = str(data.get("task_id") or "").strip()
        cid_key = str(data.get("check_id") or "").strip() or "__default__"
        cmd_key = str(data.get("command") or "").strip()
        check_key = (task_key, cid_key, cmd_key)
        if check_key in latest_by_check:
            ordered_keys.remove(check_key)
        ordered_keys.append(check_key)
        latest_by_check[check_key] = data

    if not ordered_keys:
        return None

    latest_items = [latest_by_check[k] for k in ordered_keys]
    safety_cmd = str(safety_command or "").strip()
    any_safety_fail = any(_safety_failed(entry) for entry in latest_items)
    any_safety_pass = any(
        str(entry.get("safety_status") or "").strip().lower() == "pass"
        or (
            bool(safety_cmd)
            and not _verify_entry_is_standin_excluded(entry)
            and str(entry.get("command") or "").strip() == safety_cmd
            and _gate_strictly_passed("verify", entry, subject_sha=sha_norm, require_safety_pass=False)
        )
        for entry in latest_items
    )

    # Any failing/non-passing latest check on subject_sha fails closed before command selection.
    for entry in reversed(latest_items):
        if not _gate_strictly_passed("verify", entry, subject_sha=sha_norm, require_safety_pass=False):
            out = dict(entry)
            if any_safety_fail:
                out["safety_status"] = "fail"
            return out

    exp_cmd = str(expected_command or "").strip()
    chosen: dict[str, Any] | None = None
    for entry in reversed(latest_items):
        if _verify_entry_is_standin_excluded(entry):
            continue
        if exp_cmd and str(entry.get("command") or "").strip() != exp_cmd:
            continue
        chosen = entry
        break

    if chosen is None:
        return None

    out = dict(chosen)
    if any_safety_fail:
        out["safety_status"] = "fail"
    elif any_safety_pass:
        out["safety_status"] = "pass"
    return out


def _normalize_known_family(value: str) -> str:
    low = str(value or "").strip().lower()
    if low in _NON_HETEROGENEOUS_CHECK_FAMILIES:
        return ""
    if low in _KNOWN_MODEL_FAMILIES:
        return low
    detected = str(model_stack.detect_model_family(low) or "").strip().lower()
    if detected not in _NON_HETEROGENEOUS_CHECK_FAMILIES and detected in _KNOWN_MODEL_FAMILIES:
        return detected
    return ""


def _resolve_known_family(
    runner: str,
    *,
    stored_family: str = "",
    config: dict[str, Any] | None = None,
    ledger: Any = None,
) -> str:
    """Resolve a concrete known model family, returning '' on any missing/unknown/mock/unrecognized value."""
    raw_stored = str(stored_family or "").strip()
    if raw_stored:
        low = raw_stored.lower()
        if low in _NON_HETEROGENEOUS_CHECK_FAMILIES:
            return ""
        return _normalize_known_family(low)

    runner_norm = str(runner or "").strip()
    if not runner_norm:
        return ""

    effective_cfg = config if isinstance(config, dict) else load_user_config()
    try:
        resolved_fam = str(
            qa_closeout._resolved_model_family(runner_norm, config=effective_cfg, ledger=ledger) or ""
        ).strip().lower()
    except Exception:
        resolved_fam = ""
    if resolved_fam in ("unknown", "any"):
        return ""
    if resolved_fam:
        return _normalize_known_family(resolved_fam)

    try:
        fallback_fam = str(
            qa_closeout.runner_family(runner_norm, config=effective_cfg, ledger=ledger) or ""
        ).strip().lower()
    except Exception:
        return ""
    if fallback_fam in _NON_HETEROGENEOUS_CHECK_FAMILIES:
        return ""
    return _normalize_known_family(fallback_fam)


def _sanitize_choice_label(label: str) -> str:
    cleaned = _RECOMMENDED_TAG_RE.sub(" ", str(label or "")).strip()
    return " ".join(cleaned.split())


def _normalize_human_question(
    hq: dict[str, Any] | None,
    *,
    reasons: list[str],
    rationale: str,
    decision: str = "ask_human",
) -> dict[str, Any]:
    """Ensure a valid, Plannotator-compliant `human_question` dict."""
    base = dict(hq) if isinstance(hq, dict) else {}
    reason_label = ", ".join(reasons) if reasons else "manual review requested"

    prompt = " ".join(str(base.get("prompt") or "").split())
    if not prompt:
        if "hard_gate_failed" in reasons:
            prompt = "A required delivery gate failed. How should we proceed?"
        elif "dirty_unrelated_wip_conflict" in reasons:
            prompt = "Unrelated uncommitted changes exist in the workspace. How should we handle delivery?"
        elif "forbidden_action_detected" in reasons:
            prompt = "A restricted or sensitive action was detected in the delivery plan. How should we proceed?"
        elif "judge_split" in reasons:
            prompt = "Dual Release Judges did not reach unanimous approval. How should we proceed?"
        elif "judge_low_confidence" in reasons:
            prompt = "Release Judge confidence is below the autonomous threshold. How should we proceed?"
        else:
            prompt = "Autonomous delivery paused for human review. How should we proceed?"

    context = str(base.get("context") or "").strip()
    if not context:
        context = rationale.strip() or f"Escalated ({decision}) due to: {reason_label}."

    stakes = " ".join(str(base.get("stakes") or "").split())
    if not stakes:
        stakes = (
            "Approving delivers the current commit to the configured target; "
            "holding keeps the repository unchanged for manual inspection."
        )

    stopped = " ".join(str(base.get("stopped") or "").split())
    if stopped.lower() in _NEGATIVE_STOP_WORDS:
        stopped = f"Autonomous delivery paused pending your decision ({reason_label})"

    raw_options = base.get("options")
    options: list[dict[str, str]] = []
    if isinstance(raw_options, list):
        for item in raw_options:
            if isinstance(item, dict):
                lbl = _sanitize_choice_label(str(item.get("label") or item.get("title") or ""))
                detail = " ".join(str(item.get("detail") or item.get("description") or "").split())
                if lbl:
                    options.append({"label": lbl, "detail": detail})
            elif isinstance(item, str) and item.strip():
                lbl_part, _, detail_part = item.partition("—")
                if not detail_part and " - " in item:
                    lbl_part, _, detail_part = item.partition(" - ")
                lbl = _sanitize_choice_label(lbl_part)
                if lbl:
                    options.append({"label": lbl, "detail": " ".join(detail_part.split())})

    if len(options) < 2:
        options = [
            {
                "label": "Hold and inspect locally",
                "detail": "Keep workspace untouched so you can inspect the diff, gates, and state",
            },
            {
                "label": "Return to fix round",
                "detail": "Run a targeted fix round to resolve the flagged issues and re-judge",
            },
            {
                "label": "Approve and deliver now",
                "detail": "Override this escalation and proceed with delivery",
            },
        ]

    option_labels = [opt["label"] for opt in options]
    recommended = _sanitize_choice_label(str(base.get("recommended") or ""))
    if recommended not in option_labels:
        if "hard_gate_failed" in reasons and "Return to fix round" in option_labels:
            recommended = "Return to fix round"
        else:
            recommended = option_labels[0]

    why = " ".join(str(base.get("why") or "").split())
    if not why:
        if recommended == "Return to fix round":
            why = "Fixing the failing verification gate before shipping preserves release safety."
        else:
            why = "Reviewing the flagged risk before shipping avoids unintended repository or release changes."

    return {
        "prompt": prompt,
        "context": context,
        "stakes": stakes,
        "stopped": stopped,
        "options": options,
        "recommended": recommended,
        "why": why,
    }


def _append_delivery_note(result: DeliveryResult, note: str) -> None:
    """Attach a non-fatal lifecycle hint once."""
    text = str(note or "").strip()
    if text and text not in result.notes:
        result.notes.append(text)


def _delivery_result_from_dict(data: dict[str, Any]) -> DeliveryResult:
    result = DeliveryResult(
        delivery_id=str(data.get("delivery_id") or new_id("dlv")),
        run_id=str(data.get("run_id") or ""),
        repo_path=str(data.get("repo_path") or ""),
        subject_sha=str(data.get("subject_sha") or ""),
        autonomy=str(data.get("autonomy") or DEFAULT_DELIVERY_AUTONOMY),
        target=str(data.get("target") or ""),
        status=str(data.get("status") or "pending"),
        ok=bool(data.get("ok", False)),
        decision=str(data.get("decision") or ""),
        summary=str(data.get("summary") or ""),
        pr_url=str(data.get("pr_url") or ""),
        commit_sha=str(data.get("commit_sha") or ""),
        branch=str(data.get("branch") or ""),
        target_branch=str(data.get("target_branch") or ""),
        verdict=dict(data["verdict"]) if isinstance(data.get("verdict"), dict) else None,
        closeout=dict(data["closeout"]) if isinstance(data.get("closeout"), dict) else None,
        completed_steps=[str(s) for s in (data.get("completed_steps") or []) if str(s)],
        step_logs=[dict(s) for s in (data.get("step_logs") or []) if isinstance(s, dict)],
        escalation=dict(data["escalation"]) if isinstance(data.get("escalation"), dict) else None,
        inbox_notified=bool(data.get("inbox_notified", False)),
        inbox_message_id=str(data.get("inbox_message_id") or ""),
        inbox_error=str(data.get("inbox_error") or ""),
        rule_pack=str(data.get("rule_pack") or ""),
        rule_onboarding_hint=str(data.get("rule_onboarding_hint") or ""),
        created_at=str(data.get("created_at") or utc_now_iso()),
        updated_at=str(data.get("updated_at") or utc_now_iso()),
        schema_version=int(data.get("schema_version", 1)),
    )
    notes = data.get("notes")
    if isinstance(notes, list):
        result.notes = [str(item) for item in notes if str(item).strip()]
    return result


# ---------------------------------------------------------------------------
# 1. Repository Delivery Capability Detection
# ---------------------------------------------------------------------------


def _find_ci_workflows(repo_path: str | Path) -> list[str]:
    ci_files: list[str] = []
    workflows_dir = Path(repo_path) / ".github" / "workflows"
    try:
        if workflows_dir.is_dir():
            for entry in sorted(workflows_dir.iterdir()):
                if entry.is_file() and entry.suffix.lower() in (".yml", ".yaml"):
                    ci_files.append(f".github/workflows/{entry.name}")
    except OSError:
        pass
    return ci_files


def detect_repo_delivery_capabilities(repo_path: str, *, run_cmd: Any = None) -> dict[str, Any]:
    """Detect remote host type (github/other/none), CI workflows presence, and default branch."""
    repo = Path(repo_path).expanduser().resolve()
    cwd = str(repo)

    remote_proc = _call_run_cmd(run_cmd, ["git", "remote", "get-url", "origin"], cwd=cwd, timeout=10)
    remote_url = remote_proc.stdout.strip() if remote_proc.returncode == 0 else ""
    has_remote = bool(remote_url)
    is_github = _is_github_remote_url(remote_url) if has_remote else False

    ci_files = _find_ci_workflows(repo)
    has_ci_workflows = bool(ci_files)

    cur_proc = _call_run_cmd(run_cmd, ["git", "branch", "--show-current"], cwd=cwd, timeout=10)
    current_branch = cur_proc.stdout.strip() if cur_proc.returncode == 0 else ""

    default_branch = ""
    head_proc = _call_run_cmd(
        run_cmd,
        ["git", "symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD"],
        cwd=cwd,
        timeout=10,
    )
    if head_proc.returncode == 0 and head_proc.stdout.strip():
        default_branch = head_proc.stdout.strip().removeprefix("origin/")
    if not default_branch:
        for candidate in ("main", "master"):
            chk = _call_run_cmd(
                run_cmd,
                ["git", "show-ref", "--verify", "--quiet", f"refs/heads/{candidate}"],
                cwd=cwd,
                timeout=10,
            )
            if chk.returncode == 0:
                default_branch = candidate
                break
    if not default_branch:
        for candidate in ("main", "master"):
            chk = _call_run_cmd(
                run_cmd,
                ["git", "show-ref", "--verify", "--quiet", f"refs/remotes/origin/{candidate}"],
                cwd=cwd,
                timeout=10,
            )
            if chk.returncode == 0:
                default_branch = candidate
                break
    if not default_branch:
        default_branch = current_branch or "main"

    return {
        "has_remote": has_remote,
        "remote_url": remote_url,
        "is_github": is_github,
        "has_ci_workflows": has_ci_workflows,
        "ci_files": ci_files,
        "default_branch": default_branch,
        "current_branch": current_branch,
    }


# ---------------------------------------------------------------------------
# 2. Heterogeneous High-Tier Release Judge Selection
# ---------------------------------------------------------------------------


def _resolve_model_stack_judge_pool(
    judge_slot: str, *, include_backups: bool = False,
) -> tuple[list[str], list[str]]:
    slot_raw = (judge_slot or DEFAULT_DELIVERY_JUDGE_SLOT).strip()
    slot_low = slot_raw.lower()
    try:
        stack = model_stack.ModelStack()
        rules = stack.rules()
        executors = stack.executors()
        tiers = stack.tiers()

        def _is_enabled(slot_name: str) -> bool:
            if ":" in slot_name:
                ex = stack.runner_executor(slot_name)
                return ex is None or bool(ex[1].get("enabled", True))
            canon = model_stack.canonical_slot(slot_name)
            rule = rules.get(canon)
            if rule is None:
                return False
            ex_meta = executors.get(rule.cli)
            return ex_meta is None or bool(ex_meta.get("enabled", True))

        high_slots = [s for s in tiers.get("high", ()) if _is_enabled(s)]
        if slot_low in tiers:
            pool = [s for s in tiers[slot_low] if _is_enabled(s)]
        elif ":" in slot_raw:
            pool = [slot_raw] if _is_enabled(slot_raw) else []
        else:
            canon = model_stack.canonical_slot(slot_low)
            pool = [canon] if canon in rules and _is_enabled(canon) else []
        if include_backups or slot_low not in tiers or not pool:
            pool.extend(high_slots)
        audit_slots = [s for s in tiers.get("audit", ()) if _is_enabled(s)] if include_backups else []
        if not pool and not include_backups:
            pool = list(_HIGH_TIER_FALLBACK)
        return list(dict.fromkeys(pool)), audit_slots
    except Exception:
        return list(_HIGH_TIER_FALLBACK), []


def _explicit_judge_pool(available: list[str], judge_slot: str) -> list[str]:
    pool = list(dict.fromkeys(str(r).strip() for r in available if str(r).strip()))
    slot = (judge_slot or "").strip().lower()
    if slot and slot not in ("high", "mid", "low", "audit"):
        canon = model_stack.canonical_slot(slot)
        for index, candidate in enumerate(pool):
            if candidate.lower() in (slot, canon):
                return [candidate, *pool[:index], *pool[index + 1:]]
    return pool


def _judge_family(runner: str) -> str:
    return qa_closeout.runner_family(runner) or runner.strip().lower()


def _prioritize_judge_pool(pool: list[str], primary_runner: str) -> list[str]:
    primary_norm = (primary_runner or "").strip().lower()
    if not primary_norm:
        return pool
    primary_family = qa_closeout.runner_family(primary_runner)

    def rank(candidate: str) -> int:
        if candidate.lower() == primary_norm:
            return 2
        return int(primary_family not in ("", "unknown") and _judge_family(candidate) == primary_family)

    return sorted(pool, key=rank)


def select_judge_candidates(
    *,
    primary_runner: str = "",
    judge_slot: str = "high",
    available: list[str] | None = None,
) -> list[str]:
    """Return prioritized Release Judge candidates, followed by configured audit backups."""
    if available is not None:
        return _prioritize_judge_pool(_explicit_judge_pool(available, judge_slot), primary_runner)
    pool, audit = _resolve_model_stack_judge_pool(judge_slot, include_backups=True)
    return list(dict.fromkeys([
        *_prioritize_judge_pool(pool, primary_runner),
        *_prioritize_judge_pool(audit, primary_runner),
    ]))


def _initial_judge_runners(candidates: list[str], dual: bool) -> list[str]:
    if not dual or len(candidates) < 2:
        return candidates[:1]
    first = candidates[0]
    family = _judge_family(first)
    second = next((r for r in candidates[1:] if _judge_family(r) != family), candidates[1])
    return [first, second]


def select_judge_runners(
    *,
    primary_runner: str = "",
    judge_slot: str = "high",
    available: list[str] | None = None,
    dual: bool = False,
) -> list[str]:
    """Select one or two heterogeneous high-tier Release Judge runners."""
    if available is not None:
        pool = _explicit_judge_pool(available, judge_slot)
    else:
        pool, _ = _resolve_model_stack_judge_pool(judge_slot)
    return _initial_judge_runners(_prioritize_judge_pool(pool, primary_runner), dual)


# ---------------------------------------------------------------------------
# 3. Strict Brace-Balanced Release Judge JSON Parser
# ---------------------------------------------------------------------------


def _extract_balanced_json_objects(text: str) -> list[dict[str, Any]]:
    """Extract all valid top-level JSON objects from `text` via string-aware brace balancing."""
    objects: list[dict[str, Any]] = []
    n = len(text)
    idx = 0
    while idx < n:
        start = text.find("{", idx)
        if start == -1:
            break
        depth = 0
        in_string = False
        escape = False
        end = -1
        for pos in range(start, n):
            ch = text[pos]
            if in_string:
                if escape:
                    escape = False
                elif ch == "\\":
                    escape = True
                elif ch == '"':
                    in_string = False
                continue
            if ch == '"':
                in_string = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    end = pos
                    break
        if end == -1:
            idx = start + 1
            continue
        snippet = text[start:end + 1]
        try:
            parsed = json.loads(snippet)
        except ValueError:
            idx = start + 1
            continue
        if isinstance(parsed, dict):
            objects.append(parsed)
        idx = end + 1
    return objects


def _is_verdict_dict(obj: dict[str, Any]) -> bool:
    if not isinstance(obj, dict) or "decision" not in obj:
        return False
    raw_dec = obj.get("decision")
    return isinstance(raw_dec, str) and raw_dec.strip().lower() in DELIVERY_DECISIONS


def _collect_nested_verdict_dicts(obj: Any, *, depth: int = 0) -> list[dict[str, Any]]:
    """Inspect CLI JSON event envelopes (e.g. codex `--json`) for embedded verdict JSON text."""
    if depth > 4:
        return []
    found: list[dict[str, Any]] = []
    if isinstance(obj, dict):
        if _is_verdict_dict(obj):
            found.append(obj)
        for val in obj.values():
            found.extend(_collect_nested_verdict_dicts(val, depth=depth + 1))
    elif isinstance(obj, list):
        for item in obj:
            found.extend(_collect_nested_verdict_dicts(item, depth=depth + 1))
    elif isinstance(obj, str) and "{" in obj and "decision" in obj:
        for nested in _extract_balanced_json_objects(obj):
            if _is_verdict_dict(nested):
                found.append(nested)
    return found


def _parse_release_judge_output(
    text: str,
    *,
    judge_runner: str = "",
    judge_family: str = "",
    subject_sha: str = "",
) -> DeliveryVerdict | None:
    effective_family = judge_family or (qa_closeout.runner_family(judge_runner) if judge_runner else "")
    cleaned = _ANSI_RE.sub("", text or "").strip()
    if not cleaned:
        return None

    candidates: list[dict[str, Any]] = []

    # 1. Prefer JSON inside fenced ```json ... ``` blocks first.
    for match in _FENCED_BLOCK_RE.finditer(cleaned):
        block = match.group(1).strip()
        for obj in _extract_balanced_json_objects(block):
            if _is_verdict_dict(obj):
                candidates.append(obj)

    # 2. Scan full text with brace-balanced extraction.
    top_objects: list[dict[str, Any]] = []
    if not candidates:
        top_objects = _extract_balanced_json_objects(cleaned)
        for obj in top_objects:
            if _is_verdict_dict(obj):
                candidates.append(obj)

    # 3. Unwrap nested CLI JSON envelopes (e.g. codex `--json` JSONL events).
    if not candidates and top_objects:
        for obj in top_objects:
            candidates.extend(_collect_nested_verdict_dicts(obj))

    if not candidates:
        return None

    chosen = candidates[-1]
    verdict = DeliveryVerdict.from_dict(chosen)
    if judge_runner:
        verdict.judge_runner = judge_runner
    if effective_family:
        verdict.judge_family = effective_family
    elif verdict.judge_runner and not verdict.judge_family:
        verdict.judge_family = qa_closeout.runner_family(verdict.judge_runner)
    if subject_sha:
        verdict.subject_sha = subject_sha
    return verdict


def parse_delivery_verdict_json(
    text: str,
    *,
    judge_runner: str = "",
    judge_family: str = "",
    subject_sha: str = "",
) -> DeliveryVerdict:
    """Parse strict JSON Release Judge output into a DeliveryVerdict."""
    verdict = _parse_release_judge_output(
        text, judge_runner=judge_runner, judge_family=judge_family, subject_sha=subject_sha,
    )
    return verdict if verdict is not None else DeliveryVerdict(
        decision="ask_human",
        rationale="Invalid judge JSON output",
        escalation_reasons=["invalid_judge_output"],
        judge_runner=judge_runner,
        judge_family=judge_family or (qa_closeout.runner_family(judge_runner) if judge_runner else ""),
        subject_sha=subject_sha,
    )


# ---------------------------------------------------------------------------
# 4. Deterministic Python Safety Guardrails
# ---------------------------------------------------------------------------


def enforce_delivery_guardrails(
    verdict: DeliveryVerdict,
    *,
    policy: dict[str, Any],
    gates: dict[str, Any],
    dirty_files: dict[str, str] | None = None,
    allowed_paths: list[str] | None = None,
    diff_text: str = "",
    ship_commands: list[str] | None = None,
    dual_verdicts: list[DeliveryVerdict] | None = None,
    work_dir: str | Path | None = None,
    research_dir: str = "",
) -> DeliveryVerdict:
    """Enforce deterministic Python safety guardrails that the LLM Judge cannot bypass."""
    out = DeliveryVerdict.from_dict(verdict.to_dict())
    reasons = list(out.escalation_reasons)

    def _add_reason(code: str) -> None:
        if code and code not in reasons:
            reasons.append(code)

    # (a) Never upgrade 'abort' into 'ship', 'fix', or 'ask_human'.
    forced_abort = out.decision == "abort"

    # (e) Dual-judge consensus
    if dual_verdicts and len(dual_verdicts) >= 2:
        out.raw_verdicts = [
            v.to_dict() if isinstance(v, DeliveryVerdict) else dict(v)
            for v in dual_verdicts
        ]
        decisions = [v.decision for v in dual_verdicts]
        for sub in dual_verdicts:
            if sub.dirty_tree_isolation == "mixed_conflict":
                out.dirty_tree_isolation = "mixed_conflict"
            for r in sub.escalation_reasons:
                _add_reason(r)
            if not out.human_question and sub.human_question:
                out.human_question = dict(sub.human_question)

        if any(d == "abort" for d in decisions):
            out.decision = "abort"
            forced_abort = True
            abort_v = next((v for v in dual_verdicts if v.decision == "abort"), None)
            if abort_v is not None and abort_v.rationale and out.rationale != abort_v.rationale:
                out.rationale = abort_v.rationale
        elif all(d == "ship" for d in decisions):
            out.confidence = min(v.confidence for v in dual_verdicts)
        else:
            if not forced_abort:
                out.decision = "ask_human"
            _add_reason("judge_split")

    # (b) Hard gates
    required_gates = list(policy.get("required_gates") or [])
    failed_gates: list[str] = []
    gates_map = gates if isinstance(gates, dict) else {}
    for gate_name in required_gates:
        if gate_name in gates_map and _gate_failed(gates_map[gate_name]):
            failed_gates.append(str(gate_name))

    safety_failed = any(
        _safety_failed(gates_map.get(name)) for name in ("verify", "safety", "rules") if name in gates_map
    )
    if safety_failed:
        _add_reason("safety")
        if out.decision == "ship":
            out.decision = "ask_human"
            _add_reason("hard_gate_failed")
        elif out.decision == "ask_human":
            _add_reason("hard_gate_failed")
    if failed_gates:
        if out.decision == "ship":
            out.decision = "ask_human"
            _add_reason("hard_gate_failed")
        elif out.decision == "fix":
            if not out.fix_instructions:
                out.decision = "ask_human"
                _add_reason("hard_gate_failed")
        elif out.decision == "ask_human":
            _add_reason("hard_gate_failed")

    # (c) Dirty WIP isolation
    dirty_conflict = out.dirty_tree_isolation == "mixed_conflict"
    if not dirty_conflict and dirty_files and allowed_paths:
        if out.dirty_tree_isolation != "safe_selective":
            dirty_paths = list(dirty_files.keys()) if isinstance(dirty_files, dict) else list(dirty_files)
            dirty_known = frozenset(_normalize_rel_posix(str(p)) for p in dirty_paths if str(p))
            work_path_obj = Path(work_dir) if work_dir else None
            for path in dirty_paths:
                norm = _normalize_rel_posix(str(path))
                if not norm or norm == ".hflow" or norm.startswith(".hflow/"):
                    continue
                in_allowed = _path_in_allowed(
                    norm, allowed_paths, work_dir=work_path_obj, known_paths=dirty_known,
                )
                if not in_allowed and work_path_obj is not None and research_dir:
                    aliased = qa_closeout._normalize_research_alias_path(work_path_obj, research_dir, norm)
                    in_allowed = _path_in_allowed(
                        aliased, allowed_paths, work_dir=work_path_obj, known_paths=dirty_known,
                    )
                if not in_allowed:
                    dirty_conflict = True
                    break
    if dirty_conflict:
        if out.decision == "ship":
            out.decision = "ask_human"
            _add_reason("dirty_unrelated_wip_conflict")
        elif out.decision == "ask_human":
            _add_reason("dirty_unrelated_wip_conflict")

    # (d) Confidence floor
    raw_min_conf = policy.get("min_confidence", DEFAULT_DELIVERY_MIN_CONFIDENCE)
    try:
        min_conf = float(DEFAULT_DELIVERY_MIN_CONFIDENCE if raw_min_conf is None else raw_min_conf)
    except (TypeError, ValueError):
        min_conf = DEFAULT_DELIVERY_MIN_CONFIDENCE
    if out.decision == "ship" and out.confidence < min_conf:
        out.decision = "ask_human"
        _add_reason("judge_low_confidence")

    # (f) Forbidden patterns in ship commands AND added diff lines
    scan_texts: list[str] = []
    cmd_texts = [str(c) for c in (ship_commands or []) if str(c).strip()]
    added_lines = _added_diff_lines(diff_text)
    scan_texts.extend(cmd_texts)
    scan_texts.extend(added_lines)

    extra_forbid = list(policy.get("forbid_patterns") or [])
    if scan_texts:
        is_destructive, matched = _scan_forbidden(scan_texts, extra_patterns=extra_forbid)
        if matched:
            _add_reason("forbidden_action_detected")
            if is_destructive:
                out.decision = "abort"
                forced_abort = True
            else:
                cmd_destructive, cmd_matched = _scan_forbidden(cmd_texts, extra_patterns=extra_forbid)
                if cmd_destructive:
                    out.decision = "abort"
                    forced_abort = True
                elif out.decision == "ship" or (cmd_matched and out.decision != "abort"):
                    out.decision = "ask_human"

    # Re-assert abort immutability (a).
    if forced_abort:
        out.decision = "abort"

    out.escalation_reasons = _dedupe_strs(reasons)

    # (g) Ensure compliant default human_question whenever decision is 'ask_human'.
    if out.decision == "ask_human":
        out.human_question = _normalize_human_question(
            out.human_question,
            reasons=out.escalation_reasons,
            rationale=out.rationale,
            decision=out.decision,
        )

    return out


# ---------------------------------------------------------------------------
# 5. Release Judge Prompt Builder & Headless Runner Invocation
# ---------------------------------------------------------------------------


def _build_release_judge_prompt(
    *,
    spec: ExecutionSpec,
    policy: dict[str, Any],
    capabilities: dict[str, Any],
    subject_sha: str,
    gates: dict[str, Any],
    dirty_files: dict[str, str],
    diff_stat: str,
    diff_excerpt: str,
) -> str:
    gate_snapshot = {
        k: (v.to_dict() if hasattr(v, "to_dict") and callable(v.to_dict) else v)
        for k, v in (gates or {}).items()
    }
    schema_hint = {
        "decision": "ship | fix | ask_human | abort",
        "confidence": 0.90,
        "rationale": "Concise evidence-backed explanation",
        "selected_plan": "Short description of delivery steps",
        "dirty_tree_isolation": "clean | safe_selective | mixed_conflict",
        "irreversible_actions": [],
        "scope_drift": [],
        "untested_paths": [],
        "fix_instructions": [],
        "escalation_reasons": [],
        "human_question": {
            "prompt": "Required only when decision is ask_human",
            "context": "1-3 plain sentences",
            "stakes": "One sentence on what the choice affects",
            "stopped": "What is paused waiting on the answer",
            "options": [
                {"label": "Choice A", "detail": "Consequence"},
                {"label": "Choice B", "detail": "Consequence"},
            ],
            "recommended": "Choice A",
            "why": "One sentence why recommended",
        },
    }
    sections = [
        "You are an independent, READ-ONLY Release Judge for autonomous software delivery.",
        "STRICT RULES: Do NOT edit, create, or delete any repository files. Do NOT run git commit, merge, or push.",
        "Evaluate whether this change is safe and ready to ship. Return ONLY a single strict JSON object matching the schema below.",
        f"## Task\n- Title: {spec.title}\n- Description: {spec.description}\n- Risk Tier: {spec.risk_tier}\n- Subject SHA: {subject_sha}",
        f"- Allowed Paths: {json.dumps(spec.paths, ensure_ascii=False)}",
        f"- Acceptance Criteria: {json.dumps(spec.criteria, ensure_ascii=False)}",
        f"## Delivery Policy\n{json.dumps({k: policy.get(k) for k in ('autonomy', 'target', 'target_branch', 'required_gates', 'min_confidence', 'ship_mode', 'ship_steps', 'ship_instructions', 'forbid_patterns')}, ensure_ascii=False, indent=2)}",
        f"## Repo Capabilities\n{json.dumps(capabilities, ensure_ascii=False)}",
        f"## Gate Results\n{json.dumps(gate_snapshot, ensure_ascii=False, indent=2)}",
        f"## Dirty Working Tree\n{json.dumps(dirty_files, ensure_ascii=False)}",
        f"## Diff Stat\n{diff_stat or '(empty)'}",
        f"## Diff Excerpt\n{diff_excerpt or '(empty)'}",
        f"## Required JSON Output Schema\n```json\n{json.dumps(schema_hint, ensure_ascii=False, indent=2)}\n```",
    ]
    return "\n\n".join(sections)


def _is_invalid_model_error(text: str) -> bool:
    return bool(_INVALID_MODEL_RE.search(_ANSI_RE.sub("", text)))


def _strip_model_flag(cmd: list[str]) -> list[str] | None:
    stripped = cmd[:1]
    index = 1
    while index < len(cmd):
        arg = cmd[index]
        if arg == "--":
            stripped.extend(cmd[index:])
            break
        index += 1
        if arg in ("--model", "-m"):
            if index < len(cmd) and not cmd[index].startswith("-"):
                index += 1
        elif not arg.startswith(("--model=", "-m=")):
            stripped.append(arg)
    return stripped if stripped != cmd else None


def _kill_headless_process(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError:
        proc.kill()


def _invoke_headless_cli(
    runner: str,
    prompt: str,
    work_dir: str,
    *,
    readonly: bool = True,
    timeout_secs: int = _JUDGE_TIMEOUT_SECS,
) -> tuple[bool, str]:
    """Run a coding-agent CLI headlessly with sanitized env and process-group timeout."""
    rm = resources.ResourceManager(None)
    cmd: list[str]
    try:
        cmd = rm.build_headless_cmd(runner, prompt, readonly=readonly)
    except ValueError as exc:
        if readonly and "read-only" in str(exc).lower():
            try:
                cmd = rm.build_headless_cmd(runner, prompt, readonly=False)
            except Exception as exc2:
                return False, f"Unable to build headless command for {runner}: {exc2}"
        else:
            return False, f"Unable to build headless command for {runner}: {exc}"
    except Exception as exc:
        return False, f"Unable to build headless command for {runner}: {exc}"

    env = _sanitized_headless_env()
    while True:
        try:
            with subprocess.Popen(
                cmd,
                cwd=work_dir,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                errors="replace",
                start_new_session=True,
            ) as proc:
                try:
                    stdout, stderr = proc.communicate(timeout=timeout_secs)
                except subprocess.TimeoutExpired:
                    _kill_headless_process(proc)
                    try:
                        proc.communicate(timeout=5)
                    except Exception:
                        pass
                    return False, f"Headless runner {runner} timed out after {timeout_secs}s"
                except BaseException:
                    _kill_headless_process(proc)
                    raise
                returncode = proc.returncode
        except OSError as exc:
            return False, f"Failed to start headless runner {runner}: {exc}"

        output = (stdout or "").strip()
        err_txt = (stderr or "").strip()
        if returncode == 0:
            return True, output or err_txt
        err_txt = err_txt or output or f"exited {returncode}"
        if _is_invalid_model_error(err_txt):
            stripped = _strip_model_flag(cmd)
            if stripped is not None:
                cmd = stripped
                continue
        elif not readonly and "{" in output and "decision" in output:
            # Preserve the ship agent's handling of a completed response on nonzero exit.
            return True, output
        return False, f"Headless runner {runner} exited {returncode}: {err_txt[-1000:]}"


def _collect_diff_context(
    work_dir: str,
    target_branch: str,
    *,
    run_cmd: Any = None,
) -> tuple[str, str, str, dict[str, str]]:
    """Collect `(diff_stat, bounded_diff_excerpt, full_diff_text, dirty_files)` read-only."""
    status_proc = _call_run_cmd(
        run_cmd,
        [
            "git", "status", "--porcelain=v1", "-z", "--no-renames",
            "--untracked-files=all", "--ignore-submodules=none",
        ],
        cwd=work_dir,
        timeout=15,
    )
    dirty_files = _parse_porcelain_v1(status_proc.stdout) if status_proc.returncode == 0 else {}

    diff_stat = ""
    diff_text = ""
    if target_branch:
        stat_proc = _call_run_cmd(
            run_cmd,
            ["git", "diff", "--stat", f"{target_branch}...HEAD"],
            cwd=work_dir,
            timeout=20,
        )
        if stat_proc.returncode == 0 and stat_proc.stdout.strip():
            diff_stat = stat_proc.stdout.strip()
        diff_proc = _call_run_cmd(
            run_cmd,
            ["git", "diff", f"{target_branch}...HEAD"],
            cwd=work_dir,
            timeout=25,
        )
        if diff_proc.returncode == 0 and diff_proc.stdout.strip():
            diff_text = diff_proc.stdout

    if not diff_text:
        head_diff = _call_run_cmd(run_cmd, ["git", "diff", "HEAD"], cwd=work_dir, timeout=20)
        if head_diff.returncode == 0 and head_diff.stdout.strip():
            diff_text = head_diff.stdout
            if not diff_stat:
                head_stat = _call_run_cmd(run_cmd, ["git", "diff", "--stat", "HEAD"], cwd=work_dir, timeout=15)
                if head_stat.returncode == 0:
                    diff_stat = head_stat.stdout.strip()
        else:
            show_proc = _call_run_cmd(
                run_cmd,
                ["git", "show", "--format=", "--patch", "HEAD"],
                cwd=work_dir,
                timeout=20,
            )
            if show_proc.returncode == 0 and show_proc.stdout.strip():
                diff_text = show_proc.stdout
            if not diff_stat:
                show_stat = _call_run_cmd(
                    run_cmd,
                    ["git", "show", "--stat", "--oneline", "-n", "1", "HEAD"],
                    cwd=work_dir,
                    timeout=15,
                )
                if show_stat.returncode == 0:
                    diff_stat = show_stat.stdout.strip()
    elif dirty_files:
        # Also append uncommitted working-tree diff so guardrails see staged/unstaged additions.
        wt_diff = _call_run_cmd(run_cmd, ["git", "diff", "HEAD"], cwd=work_dir, timeout=20)
        if wt_diff.returncode == 0 and wt_diff.stdout.strip():
            diff_text = diff_text.rstrip("\n") + "\n" + wt_diff.stdout

    if len(diff_text) > _MAX_DIFF_EXCERPT_CHARS:
        marker = "\n... [diff truncated]"
        diff_excerpt = diff_text[: _MAX_DIFF_EXCERPT_CHARS - len(marker)] + marker
    else:
        diff_excerpt = diff_text

    return diff_stat, diff_excerpt, diff_text, dirty_files


def run_release_judge(
    *,
    spec: ExecutionSpec,
    policy: dict[str, Any],
    repo_path: str,
    work_dir: str,
    subject_sha: str,
    gates: dict[str, Any],
    primary_runner: str = "",
    available_runners: list[str] | None = None,
    invoke_judge_fn: Any = None,
    run_cmd: Any = None,
    timeout_secs: int | None = None,
) -> DeliveryVerdict:
    """Invoke one or two heterogeneous high-tier read-only coding-agents as Release Judge."""
    blocked = hard_gate_blockers(gates)
    if blocked:
        return DeliveryVerdict(
            decision="ask_human",
            confidence=0.0,
            rationale="Hard gates failed before Release Judge: " + ", ".join(blocked),
            escalation_reasons=["hard_gate_failed", *blocked],
            subject_sha=subject_sha,
        )
    if timeout_secs is None:
        timeout_secs = int(policy.get("judge_timeout_secs") or _JUDGE_TIMEOUT_SECS)
    caps = detect_repo_delivery_capabilities(repo_path, run_cmd=run_cmd)
    target_branch = (
        str(policy.get("target_branch") or "").strip()
        or str(spec.target_branch or "").strip()
        or str(caps.get("default_branch") or "main")
    )
    diff_stat, diff_excerpt, full_diff_text, dirty_files = _collect_diff_context(
        work_dir, target_branch, run_cmd=run_cmd,
    )

    risk_tier = str(getattr(spec, "risk_tier", "medium") or "medium").strip().lower()
    dual = (
        str(policy.get("autonomy") or "").strip().lower() == "strict"
        or (bool(policy.get("dual_for_high_risk", True)) and risk_tier in ("high", "critical"))
    )

    judge_slot = str(policy.get("judge_slot") or DEFAULT_DELIVERY_JUDGE_SLOT)
    candidates = select_judge_candidates(
        primary_runner=primary_runner,
        judge_slot=judge_slot,
        available=available_runners,
    )
    runners = _initial_judge_runners(candidates, dual)

    ship_cmds = list(policy.get("ship_steps") or [])
    if policy.get("ship_instructions"):
        ship_cmds.append(str(policy["ship_instructions"]))

    judge_research_dir, _, _ = qa_closeout._research_root_and_policy(Path(work_dir), spec)

    if not runners:
        reasons = ["no_judge_runner_available"]
        if dual:
            reasons.append("judge_invocation_error")
        fallback = DeliveryVerdict(
            decision="ask_human",
            confidence=0.0,
            rationale="No eligible Release Judge runner available",
            escalation_reasons=reasons,
            subject_sha=subject_sha,
        )
        return enforce_delivery_guardrails(
            fallback,
            policy=policy,
            gates=gates,
            dirty_files=dirty_files,
            allowed_paths=spec.paths or None,
            diff_text=full_diff_text,
            ship_commands=ship_cmds,
            work_dir=work_dir,
            research_dir=judge_research_dir,
        )

    prompt = _build_release_judge_prompt(
        spec=spec,
        policy=policy,
        capabilities=caps,
        subject_sha=subject_sha,
        gates=gates,
        dirty_files=dirty_files,
        diff_stat=diff_stat,
        diff_excerpt=diff_excerpt,
    )

    def invoke(runner: str) -> DeliveryVerdict | str:
        family = _judge_family(runner)
        try:
            if invoke_judge_fn is not None:
                raw = invoke_judge_fn(runner, prompt, work_dir)
            else:
                ok, raw = _invoke_headless_cli(
                    runner, prompt, work_dir, readonly=True, timeout_secs=timeout_secs,
                )
                if not ok:
                    return str(raw or "Headless command failed without output")
            if isinstance(raw, DeliveryVerdict):
                parsed = DeliveryVerdict.from_dict(raw.to_dict())
                parsed.judge_runner = parsed.judge_runner or runner
                parsed.judge_family = parsed.judge_family or family
                parsed.subject_sha = parsed.subject_sha or subject_sha
                return parsed
            output = json.dumps(raw, ensure_ascii=False) if isinstance(raw, dict) else str(raw or "")
            parsed = _parse_release_judge_output(
                output, judge_runner=runner, judge_family=family, subject_sha=subject_sha,
            )
            if parsed is not None:
                return parsed
            detail = _ANSI_RE.sub("", output).strip()[-1000:]
            return f"Invalid judge JSON output: {detail}" if detail else "Empty judge output"
        except Exception as exc:
            return f"{type(exc).__name__}: {exc}"

    slots: list[tuple[str, DeliveryVerdict] | None] = [None] * (2 if dual else 1)
    failures: list[str] = []

    def record(slot: int, runner: str, outcome: DeliveryVerdict | str) -> None:
        if isinstance(outcome, DeliveryVerdict):
            slots[slot] = (runner, outcome)
        else:
            failures.append(f"{runner}: {outcome}")

    if len(runners) == 2:
        outcomes: dict[str, DeliveryVerdict | str] = {}
        executor = ThreadPoolExecutor(max_workers=2)
        try:
            futures = {executor.submit(invoke, runner): runner for runner in runners}
            for future in as_completed(futures):
                outcomes[futures[future]] = future.result()
        except BaseException:
            # Let the delivery ledger record the interruption immediately.
            executor.shutdown(wait=False, cancel_futures=True)
            raise
        else:
            executor.shutdown()
        for slot, runner in enumerate(runners):
            record(slot, runner, outcomes[runner])
    else:
        record(0, runners[0], invoke(runners[0]))

    backups = [runner for runner in candidates if runner not in runners]
    primary_family = _judge_family(primary_runner)
    for _ in range(2):
        if not backups or None not in slots:
            break
        if dual:
            excluded_families = {_judge_family(entry[0]) for entry in slots if entry is not None}

            def backup_rank(runner: str) -> tuple[bool, bool]:
                family = _judge_family(runner)
                return family in excluded_families, family == primary_family

            runner = min(backups, key=backup_rank)
        else:
            runner = backups[0]
        backups.remove(runner)
        record(slots.index(None), runner, invoke(runner))

    valid = [entry for entry in slots if entry is not None]
    verdicts = [verdict for _, verdict in valid]
    complete = len(verdicts) == len(slots)
    if complete:
        primary_verdict = verdicts[0]
    else:
        rationale = f"Release Judge obtained {len(verdicts)} of {len(slots)} required verdicts."
        if failures:
            rationale += " Invocation failures: " + "; ".join(failures)
        primary_verdict = DeliveryVerdict(
            decision="ask_human",
            rationale=rationale,
            escalation_reasons=["judge_invocation_error"],
            subject_sha=subject_sha,
            raw_verdicts=[verdict.to_dict() for verdict in verdicts],
        )
    result = enforce_delivery_guardrails(
        primary_verdict,
        policy=policy,
        gates=gates,
        dirty_files=dirty_files,
        allowed_paths=spec.paths or None,
        diff_text=full_diff_text,
        ship_commands=ship_cmds,
        dual_verdicts=verdicts if complete and dual else None,
        work_dir=work_dir,
        research_dir=judge_research_dir,
    )
    if complete and failures:
        judges = ", ".join(runner for runner, _ in valid)
        diagnostics = f"Release Judge failover obtained verdicts from {judges}. Invocation failures: "
        diagnostics += "; ".join(failures)
        result.rationale = "\n".join(filter(None, (result.rationale, diagnostics)))
    return result


# ---------------------------------------------------------------------------
# 6. Escalation Terminal Report & Plannotator Inbox Formatting / Dispatch
# ---------------------------------------------------------------------------


def _extract_escalation_question(result: DeliveryResult) -> tuple[dict[str, Any], list[str]]:
    reasons: list[str] = []
    hq: dict[str, Any] | None = None
    rationale = result.summary or ""

    if isinstance(result.verdict, dict):
        reasons.extend(str(r) for r in (result.verdict.get("escalation_reasons") or []) if str(r).strip())
        if isinstance(result.verdict.get("human_question"), dict):
            hq = dict(result.verdict["human_question"])
        if not rationale and result.verdict.get("rationale"):
            rationale = str(result.verdict["rationale"])

    if isinstance(result.escalation, dict):
        reasons.extend(str(r) for r in (result.escalation.get("reasons") or []) if str(r).strip())
        if isinstance(result.escalation.get("human_question"), dict):
            hq = dict(result.escalation["human_question"])
        elif result.escalation.get("prompt") or result.escalation.get("options"):
            hq = dict(result.escalation)

    deduped = _dedupe_strs(reasons)
    normalized = _normalize_human_question(
        hq,
        reasons=deduped,
        rationale=rationale,
        decision=result.decision or result.status or "ask_human",
    )
    return normalized, deduped


def _resume_commands(result: DeliveryResult) -> tuple[str, str]:
    if result.run_id:
        approve_cmd = f"hflow deliver --run {result.run_id} --approve"
        resume_cmd = f"hflow deliver --run {result.run_id} --resume {result.delivery_id}"
    else:
        approve_cmd = f"hflow deliver --resume {result.delivery_id} --approve"
        resume_cmd = f"hflow deliver --resume {result.delivery_id}"
    return approve_cmd, resume_cmd


def format_escalation_report(result: DeliveryResult) -> str:
    """Format a structured terminal escalation report when human decision is required."""
    hq, reasons = _extract_escalation_question(result)
    approve_cmd, resume_cmd = _resume_commands(result)
    branch_desc = result.branch or "(detached)"
    if result.target_branch and result.target_branch != result.branch:
        branch_desc = f"{branch_desc} -> {result.target_branch}"

    lines = [
        f"DELIVERY [{result.status}] {result.delivery_id}",
        f"Run:      {result.run_id or '(none)'}",
        f"Repo:     {result.repo_path or '(unknown)'}",
        f"Branch:   {branch_desc}",
        f"SHA:      {result.subject_sha or result.commit_sha or '(unknown)'}",
        f"Decision: {result.decision or result.status}",
    ]
    if isinstance(result.verdict, dict) and result.verdict.get("judge_runner"):
        conf = result.verdict.get("confidence")
        conf_str = f" (confidence={float(conf):.2f})" if isinstance(conf, (int, float)) else ""
        lines.append(f"Judge:    {result.verdict['judge_runner']}{conf_str}")
    if result.pr_url:
        lines.append(f"PR:       {result.pr_url}")
    if reasons:
        lines.append(f"Reasons:  {', '.join(reasons)}")
    if result.summary:
        lines.append(f"Summary:  {result.summary}")

    lines.append("")
    lines.append(f"Question: {hq['prompt']}")
    if hq.get("stopped"):
        lines.append(f"Stopped:  {hq['stopped']}")
    if hq.get("stakes"):
        lines.append(f"Stakes:   {hq['stakes']}")
    lines.append("Options:")
    for idx, opt in enumerate(hq["options"], 1):
        detail = f" — {opt['detail']}" if opt.get("detail") else ""
        lines.append(f"  {idx}. {opt['label']}{detail}")
    lines.append(f"Recommended: {hq['recommended']}")
    if hq.get("why"):
        lines.append(f"Why:         {hq['why']}")

    lines.append("")
    if result.inbox_notified:
        inbox_status = f"sent (message_id={result.inbox_message_id or 'ok'})"
    elif result.inbox_error:
        inbox_status = f"not sent ({result.inbox_error})"
    else:
        inbox_status = "not sent"
    lines.append(f"Plannotator Inbox: {inbox_status}")
    if result.rule_onboarding_hint:
        lines.append(f"Rule Hint: {result.rule_onboarding_hint}")
    lines.append(f"Approve:   {approve_cmd}")
    lines.append(f"Resume:    {resume_cmd}")
    return "\n".join(lines)


def format_inbox_question_body(result: DeliveryResult) -> str:
    """Render a Plannotator Inbox markdown body with a compliant :::question block."""
    hq, reasons = _extract_escalation_question(result)
    approve_cmd, resume_cmd = _resume_commands(result)
    branch_desc = result.branch or "(detached)"
    if result.target_branch and result.target_branch != result.branch:
        branch_desc = f"{branch_desc} -> {result.target_branch}"

    header_lines = [
        f"## Delivery Escalation (`{result.delivery_id}`)",
        "",
        f"- **Run**: `{result.run_id or 'none'}`",
        f"- **Repository**: `{result.repo_path or 'unknown'}`",
        f"- **Branch**: `{branch_desc}`",
        f"- **SHA**: `{result.subject_sha or result.commit_sha or 'unknown'}`",
        f"- **Target**: `{result.target or 'default'}`",
        f"- **Status / Decision**: `{result.status}` / `{result.decision or result.status}`",
    ]
    if reasons:
        header_lines.append(f"- **Reasons**: {', '.join(f'`{r}`' for r in reasons)}")
    if result.pr_url:
        header_lines.append(f"- **PR**: {result.pr_url}")
    if result.rule_onboarding_hint:
        header_lines.append(f"- **Rule Onboarding**: {result.rule_onboarding_hint}")

    choice_lines: list[str] = []
    for opt in hq["options"]:
        label = _sanitize_choice_label(opt["label"])
        detail = str(opt.get("detail") or "").strip()
        if detail:
            choice_lines.append(f"- [ ] {label} — {detail}")
        else:
            choice_lines.append(f"- [ ] {label}")

    question_lines = [
        ":::question",
        hq["prompt"],
        f"Stopped: {hq['stopped']}",
        f"Stakes: {hq['stakes']}",
        "",
    ]
    if hq.get("context"):
        question_lines.extend([hq["context"], ""])
    question_lines.extend(choice_lines)
    question_lines.extend([
        "",
        f"Recommended: {_sanitize_choice_label(hq['recommended'])}",
        f"Why: {hq['why']}",
        ":::",
    ])

    footer_lines = [
        "### Resume Commands",
        f"- Approve & deliver: `{approve_cmd}`",
        f"- Resume delivery: `{resume_cmd}`",
    ]

    return "\n".join([*header_lines, "", *question_lines, "", *footer_lines]) + "\n"


def send_plannotator_inbox_card(
    result: DeliveryResult,
    *,
    project_path: str = "",
    run_cmd: Any = None,
    plannotator_bin: str = "",
) -> dict[str, Any]:
    """Send an idempotent Plannotator Inbox escalation card via `plannotator inbox call send_message -`."""
    binary = (plannotator_bin or "").strip() or (shutil.which("plannotator") or "")
    if not binary:
        return {"ok": False, "error": "plannotator_not_found"}

    repo_name = Path(project_path or result.repo_path).name if (project_path or result.repo_path) else "repo"
    subject = " ".join(f"hflow delivery [{result.status}] {repo_name} ({result.delivery_id})".split())[:120]
    thread_suffix = result.run_id or result.delivery_id
    thread_name = re.sub(r"[^A-Za-z0-9_.-]+", "-", f"hflow-deliver-{thread_suffix}").strip("-")

    payload: dict[str, Any] = {
        "subject": subject,
        "thread": thread_name,
        "body": format_inbox_question_body(result),
        "idempotency_key": f"hflow-deliver-{result.delivery_id}",
    }
    resolved_project = (project_path or result.repo_path or "").strip()
    if resolved_project:
        payload["project_path"] = resolved_project
    if result.pr_url:
        payload["pulls"] = [result.pr_url]

    try:
        encoded = json.dumps(payload, ensure_ascii=False)
        proc = _call_run_cmd(
            run_cmd,
            [binary, "inbox", "call", "send_message", "-"],
            cwd=resolved_project or None,
            input_text=encoded,
            timeout=_INBOX_TIMEOUT_SECS,
        )
    except Exception as exc:
        return {"ok": False, "error": str(exc)}

    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"plannotator exited {proc.returncode}").strip()
        return {"ok": False, "error": err[:500]}

    raw_out = (proc.stdout or "").strip()
    parsed: Any = raw_out
    message_id = ""
    thread_id = ""
    if raw_out:
        try:
            obj = json.loads(raw_out)
            parsed = obj
            if isinstance(obj, dict):
                message_id = str(obj.get("message_id") or obj.get("id") or "")
                thread_id = str(obj.get("thread_id") or "")
        except ValueError:
            pass
    return {
        "ok": True,
        "message_id": message_id,
        "thread_id": thread_id,
        "raw": parsed,
    }


# ---------------------------------------------------------------------------
# 7. Idempotent Autonomous Delivery Engine
# ---------------------------------------------------------------------------


def _extract_reuse_qa_verdict(raw: Any) -> bool | None:
    if isinstance(raw, dict):
        for key in ("reuse_qa_verdict", "reuseQaVerdict"):
            if key in raw and raw[key] is not None:
                val = raw[key]
                return val if isinstance(val, bool) else None
        return None
    val = getattr(raw, "reuse_qa_verdict", None)
    return val if isinstance(val, bool) else None


def _resolve_reuse_qa_verdict(
    spec_policy: Any,
    pack_delivery: dict[str, Any],
    config: dict[str, Any] | None,
) -> bool:
    val = bool(delivery_config(config).get("reuse_qa_verdict", DEFAULT_DELIVERY_REUSE_QA_VERDICT))
    pack_val = _extract_reuse_qa_verdict(pack_delivery)
    if pack_val is not None:
        val = pack_val
    spec_val = _extract_reuse_qa_verdict(spec_policy)
    if spec_val is not None:
        val = spec_val
    return val


def _verdict_field(verdict: Any, key: str, default: Any = None) -> Any:
    if isinstance(verdict, dict):
        return verdict.get(key, default)
    return getattr(verdict, key, default)


def _has_blocking_defects_or_findings(verdict: Any) -> bool:
    defects = _verdict_field(verdict, "defects", None)
    if isinstance(defects, (list, tuple)):
        for defect in defects:
            if isinstance(defect, str) and defect.strip():
                return True
            if isinstance(defect, dict) and defect:
                return True
    elif isinstance(defects, str) and defects.strip():
        return True

    findings = _verdict_field(verdict, "findings", None)
    if isinstance(findings, (list, tuple)):
        for item in findings:
            if isinstance(item, str) and item.strip():
                return True
            if isinstance(item, dict):
                if item.get("blocking") is True:
                    return True
                sev = str(item.get("severity") or item.get("level") or "").strip().lower()
                if sev in _BLOCKING_FINDING_SEVERITIES:
                    return True
    return False


def _merge_delivery_policies(
    spec_policy: DeliveryPolicy,
    pack_id: str,
    pack_delivery: dict[str, Any],
    config: dict[str, Any] | None,
) -> dict[str, Any]:
    """Resolve delivery fields in precedence order: spec, rule pack, machine defaults."""
    if not pack_delivery:
        resolved = spec_policy.resolve(config)
        if not isinstance(resolved.get("reuse_qa_verdict"), bool):
            resolved["reuse_qa_verdict"] = _resolve_reuse_qa_verdict(spec_policy, {}, config)
        return resolved

    base_dict = {**pack_delivery, "source_pack": pack_id}
    merged = DeliveryPolicy.from_dict(base_dict)
    default = DeliveryPolicy()
    explicit = set(spec_policy.explicit_fields())
    if not explicit:
        explicit = {
            name
            for name in default.to_dict()
            if name != "_explicit_fields" and getattr(spec_policy, name) != getattr(default, name)
        }
    if spec_policy.judge_timeout_secs is not None:
        explicit.add("judge_timeout_secs")
    if spec_policy.reuse_qa_verdict is not None:
        explicit.add("reuse_qa_verdict")
    explicit.discard("source_pack")

    for name in explicit:
        val = getattr(spec_policy, name)
        if name == "autonomy" and val not in DELIVERY_AUTONOMY_MODES:
            continue
        if name == "target" and val not in DELIVERY_TARGETS:
            continue
        if name == "reuse_qa_verdict" and not isinstance(val, bool):
            continue
        if name in ("forbid_patterns", "human_escalation_triggers"):
            combined = _dedupe_strs([*getattr(merged, name), *val])
            setattr(merged, name, combined)
        else:
            setattr(merged, name, val)

    merged.source_pack = pack_id
    resolved = merged.resolve(config)
    if not isinstance(resolved.get("reuse_qa_verdict"), bool):
        resolved["reuse_qa_verdict"] = _resolve_reuse_qa_verdict(spec_policy, pack_delivery, config)
    return resolved


class DeliveryEngine:
    """Idempotent autonomous delivery orchestrator backed by Ledger and Release Judge."""

    def __init__(
        self,
        *,
        ledger: Any = None,
        emitter: EventEmitter | None = None,
        run_cmd: Any = None,
        invoke_judge_fn: Any = None,
        invoke_ship_agent_fn: Any = None,
        send_inbox_fn: Any = None,
        config: dict[str, Any] | None = None,
    ) -> None:
        self.ledger = ledger
        self.emitter = emitter if emitter is not None else EventEmitter()
        self.run_cmd = run_cmd
        self.invoke_judge_fn = invoke_judge_fn
        self.invoke_ship_agent_fn = invoke_ship_agent_fn
        self.send_inbox_fn = send_inbox_fn
        self.config = config

    def _cmd(self, argv: list[str], *, cwd: str, timeout: int | float = 60) -> SimpleNamespace:
        return _call_run_cmd(self.run_cmd, argv, cwd=cwd, timeout=timeout)

    def _git_stdout(self, cwd: str, *args: str) -> str:
        proc = self._cmd(["git", *args], cwd=cwd, timeout=15)
        return proc.stdout.strip() if proc.returncode == 0 else ""

    def _strict_git(self, cwd: str, *args: str, timeout: int | float = 20) -> tuple[bool, str]:
        try:
            proc = self._cmd(["git", *args], cwd=cwd, timeout=timeout)
        except Exception:
            return False, ""
        if getattr(proc, "returncode", 1) != 0:
            return False, ""
        return True, str(getattr(proc, "stdout", "") or "")

    def _ledger_verify_results(self, run_id: str, subject_sha: str) -> tuple[bool, list[Any]]:
        list_verify = getattr(self.ledger, "list_verify_result_records", None)
        if not callable(list_verify):
            list_verify = getattr(self.ledger, "list_verify_results", None)
        if not callable(list_verify):
            return True, []
        try:
            try:
                raw_results = list_verify(run_id, subject_sha=subject_sha)
            except TypeError:
                raw_results = list_verify(run_id)
        except Exception:
            return False, []
        if not isinstance(raw_results, (list, tuple)):
            return False, []
        sha_norm = str(subject_sha or "").strip()
        filtered: list[Any] = []
        for item in raw_results:
            item_sha = str(_verdict_field(item, "subject_sha", "") or "").strip()
            if not sha_norm or item_sha == sha_norm:
                filtered.append(item)
        return True, filtered

    def _resolve_author_evidence(
        self,
        *,
        run_id: str,
        run_row: dict[str, Any],
        primary_runner: str,
    ) -> tuple[set[str], set[str], bool]:
        """Derive concrete known author model families & runners (fail-closed)."""
        attempts: list[dict[str, Any]] = []
        list_attempts = getattr(self.ledger, "list_attempts", None)
        if callable(list_attempts):
            try:
                raw_attempts = list_attempts(run_id)
            except Exception:
                return set(), set(), False
            if not isinstance(raw_attempts, (list, tuple)):
                return set(), set(), False
            attempts = [a for a in raw_attempts if isinstance(a, dict)]

        author_attempts = [
            a for a in attempts
            if str(a.get("role") or "").strip().lower() not in _NON_AUTHOR_ROLES
        ]

        resolved_mode = str(run_row.get("resolved_mode") or "").strip().lower()
        if not resolved_mode:
            raw_spec = run_row.get("spec")
            if isinstance(raw_spec, dict):
                resolved_mode = str(raw_spec.get("formation") or "").strip().lower()

        if resolved_mode == "race":
            summary = run_row.get("summary")
            winner = summary.get("winner") if isinstance(summary, dict) else None
            winner_attempt_id = ""
            winner_task_id = ""
            winner_branch = ""
            if isinstance(winner, dict):
                winner_attempt_id = str(winner.get("attempt_id") or "").strip()
                winner_task_id = str(winner.get("task_id") or "").strip()
                winner_branch = str(winner.get("branch") or "").strip()
            elif isinstance(winner, str) and winner.strip():
                winner_attempt_id = winner.strip()
            if winner_attempt_id or winner_task_id or winner_branch:
                scoped: list[dict[str, Any]] = []
                matched_winner_candidate = False
                for attempt in author_attempts:
                    role = str(attempt.get("role") or "").strip().lower()
                    if role != "candidate":
                        scoped.append(attempt)
                        continue
                    a_id = str(attempt.get("attempt_id") or "").strip()
                    t_id = str(attempt.get("task_id") or "").strip()
                    br = str(attempt.get("branch") or "").strip()
                    matched = (
                        (winner_attempt_id and a_id == winner_attempt_id)
                        or (winner_attempt_id and winner_branch and br == winner_branch)
                        or (not winner_attempt_id and winner_task_id and t_id == winner_task_id)
                        or (not winner_attempt_id and not winner_task_id and winner_branch and br == winner_branch)
                    )
                    if matched:
                        scoped.append(attempt)
                        matched_winner_candidate = True
                if matched_winner_candidate:
                    author_attempts = scoped

        author_families: set[str] = set()
        author_runners: set[str] = set()
        for attempt in author_attempts:
            a_runner = str(attempt.get("runner") or "").strip()
            a_stored_fam = str(attempt.get("model_family") or "").strip()
            fam = _resolve_known_family(
                a_runner,
                stored_family=a_stored_fam,
                config=self.config,
                ledger=self.ledger,
            )
            if not fam:
                return set(), set(), False
            author_families.add(fam)
            if a_runner:
                author_runners.add(a_runner.lower())

        primary_norm = str(primary_runner or "").strip()
        if primary_norm:
            primary_fam = _resolve_known_family(
                primary_norm,
                config=self.config,
                ledger=self.ledger,
            )
            if not primary_fam:
                return set(), set(), False
            author_families.add(primary_fam)
            author_runners.add(primary_norm.lower())

        if not author_families:
            return set(), set(), False
        return author_families, author_runners, True

    def _persist(self, result: DeliveryResult) -> None:
        result.updated_at = utc_now_iso()
        upsert = getattr(self.ledger, "upsert_delivery", None)
        if callable(upsert):
            upsert(result)

    def _emit(self, event_type: str, result: DeliveryResult, **payload: Any) -> None:
        self.emitter.emit(
            event_type,
            delivery_id=result.delivery_id,
            run_id=result.run_id,
            repo_path=result.repo_path,
            subject_sha=result.subject_sha,
            **payload,
        )

    def _mark_step(self, result: DeliveryResult, step: str, detail: dict[str, Any] | None = None) -> None:
        if step not in result.completed_steps:
            result.completed_steps.append(step)
        entry: dict[str, Any] = {"step": step, "ts": utc_now_iso()}
        if detail:
            entry.update(detail)
        result.step_logs.append(entry)
        self._persist(result)

    def _notify_inbox(self, result: DeliveryResult, policy: dict[str, Any], *, project_path: str) -> None:
        if not policy.get("notify_inbox", True):
            return
        if self.send_inbox_fn is not None:
            try:
                sig = inspect.signature(self.send_inbox_fn)
                params = sig.parameters
                has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
                if has_varkw or "project_path" in params:
                    resp = self.send_inbox_fn(result, project_path=project_path)
                else:
                    resp = self.send_inbox_fn(result)
            except Exception as exc:
                resp = {"ok": False, "error": str(exc)}
        else:
            resp = send_plannotator_inbox_card(result, project_path=project_path, run_cmd=self.run_cmd)
        if not isinstance(resp, dict):
            resp = {"ok": bool(resp), "message_id": ""}
        result.inbox_notified = bool(resp.get("ok"))
        result.inbox_message_id = str(resp.get("message_id") or "")
        result.inbox_error = "" if result.inbox_notified else str(resp.get("error") or "inbox_send_failed")

    def _escalate(
        self,
        result: DeliveryResult,
        policy: dict[str, Any],
        *,
        status: str,
        decision: str | None,
        summary: str,
        reasons: list[str],
        human_question: dict[str, Any] | None = None,
        project_path: str,
    ) -> DeliveryResult:
        result.status = status
        result.ok = False
        if decision is not None:
            result.decision = decision
        result.summary = summary
        deduped = _dedupe_strs(reasons)
        hq = _normalize_human_question(
            human_question,
            reasons=deduped,
            rationale=summary,
            decision=result.decision or status,
        )
        result.escalation = {**hq, "reasons": deduped}
        self._notify_inbox(result, policy, project_path=project_path)
        event_type = "delivery.failed" if status == "failed" else "delivery.escalated"
        self._emit(
            event_type,
            result,
            status=result.status,
            decision=result.decision,
            reasons=deduped,
            summary=summary,
            inbox_notified=result.inbox_notified,
            inbox_message_id=result.inbox_message_id,
        )
        self._persist(result)
        return result

    def _commit_worktree(
        self,
        spec: ExecutionSpec,
        work: str,
        result: DeliveryResult,
        *,
        selective: bool = False,
        rule_stages: Sequence[str] = ("closeout", "release"),
    ) -> tuple[bool, str]:
        """Commit dirty files (excluding `.hflow/`) on the current work branch without merging."""
        status_args = ["git", "status", "--porcelain=v1", "-z", "--no-renames",
                       "--untracked-files=all", "--ignore-submodules=none"]
        status_proc = self._cmd(status_args, cwd=work, timeout=15)
        if status_proc.returncode != 0:
            return False, (status_proc.stderr or status_proc.stdout or "git status failed").strip()
        dirty = qa_closeout._closeout_dirty_paths(status_proc.stdout)
        research_dir, research_enabled, _ = qa_closeout._research_root_and_policy(Path(work), spec)
        work_path_obj = Path(work)
        index_protected = False
        dirty_known = frozenset(dirty.keys())
        outside: list[str] = []
        if spec.paths:
            outside = [
                p for p in dirty
                if not (
                    _path_in_allowed(p, spec.paths, work_dir=work_path_obj, known_paths=dirty_known)
                    or _path_in_allowed(
                        qa_closeout._normalize_research_alias_path(work_path_obj, research_dir, p),
                        spec.paths,
                        work_dir=work_path_obj,
                        known_paths=dirty_known,
                    )
                )
            ]
            if outside and not selective:
                return False, "Uncommitted changes outside allowed_paths: " + ", ".join(map(repr, outside))
            index_protected = bool(research_dir) and any(
                research.is_root_index_rel(p, research_dir) for p in outside
            )
            for path in outside:
                del dirty[path]
        target = result.target_branch or spec.target_branch
        head_sha = self._git_stdout(work, "rev-parse", "--verify", "HEAD")
        target_sha = ""
        if target:
            target_sha = (
                self._git_stdout(work, "rev-parse", "--verify", f"refs/heads/{target}^{{commit}}")
                or self._git_stdout(work, "rev-parse", "--verify", f"{target}^{{commit}}")
            )
        diff_base = target_sha if (target_sha and target_sha != head_sha) else ""
        if not diff_base and self.ledger is not None and result.run_id:
            try:
                run_row = self.ledger.get_run(result.run_id)
                cand_base = str((run_row or {}).get("base_sha") or "").strip() if isinstance(run_row, dict) else ""
                if cand_base and cand_base != head_sha:
                    if self._cmd(["git", "cat-file", "-e", f"{cand_base}^{{commit}}"], cwd=work, timeout=15).returncode == 0:
                        diff_base = cand_base
            except Exception:
                diff_base = ""
        work_path = Path(work)
        written_meta: dict[str, Any] = {}
        generated: str | None = None
        if research_dir and research_enabled and not index_protected:
            try:
                generated = qa_closeout._sync_research_index(
                    work_path, spec, research_dir, dirty,
                    base=diff_base,
                    in_scope=lambda p: not spec.paths or _path_in_allowed(
                        p, spec.paths, work_dir=work_path_obj, known_paths=dirty_known,
                    ),
                    git=lambda *args: self._cmd(list(args), cwd=work, timeout=15),
                    note=lambda text: _append_delivery_note(result, text), run_id=result.run_id, ledger=self.ledger,
                    excluded_dirty=outside,
                    emit_event=False,
                    written_meta=written_meta,
                )
            except RuntimeError as exc:
                return False, str(exc)
        has_dirty_index = bool(research_dir) and any(
            research.is_root_index_rel(
                qa_closeout._normalize_research_alias_path(work_path_obj, research_dir, p),
                research_dir,
            )
            for p in dirty
        )
        if generated or has_dirty_index:
            def _rollback_delivery_index() -> None:
                if not generated:
                    return
                research._rollback_index_if_unchanged(
                    work_path,
                    research_dir,
                    written_stat=written_meta.get("written_stat"),
                    written_sha256=str(written_meta.get("written_sha256") or ""),
                    had_before=bool(written_meta.get("had_before", False)),
                    prior_bytes=written_meta.get("prior_bytes"),
                    index_name=str(written_meta.get("index_name") or research.INDEX_FILENAME),
                    prior_mode=written_meta.get("prior_mode"),
                )

            repo_target = Path(result.repo_path or work)
            stages_to_check = tuple(dict.fromkeys(str(s) for s in (rule_stages or ("closeout",)) if str(s))) or ("closeout",)
            for stage_name in stages_to_check:
                try:
                    post_rules = repo_rules.evaluate_repo_rules(
                        repo_target,
                        stage=stage_name,
                        work_dir=work_path,
                        target_sha=head_sha,
                        base_sha=target_sha or diff_base,
                        apply=True,
                        run_id=result.run_id,
                        repo_hint=repo_target,
                    )
                except ValueError as exc:
                    _rollback_delivery_index()
                    return False, f"Repository rules: {exc}"
                if post_rules.blocked or not post_rules.passed:
                    _rollback_delivery_index()
                    return False, post_rules.summary or "Blocked by repository rules"
            if generated:
                if result.run_id:
                    try:
                        research._emit_research_event(
                            self.ledger,
                            result.run_id,
                            "research.indexed",
                            {
                                "research_dir": research_dir,
                                "index_path": generated,
                            },
                        )
                    except Exception:
                        pass
                status_proc = self._cmd(
                    [*status_args, "--", f":(top,literal){generated}"], cwd=work, timeout=15,
                )
                if status_proc.returncode != 0:
                    return False, (status_proc.stderr or status_proc.stdout or "git status failed").strip()
                dirty.pop(generated, None)
                refreshed = qa_closeout._closeout_dirty_paths(status_proc.stdout)
                if generated in refreshed:
                    dirty[generated] = refreshed[generated]
        try:
            audit = research.audit_run_research(
                work, ledger=self.ledger, run_id=result.run_id, work_dir=work,
                research_dir=research_dir or None, spec_policy=getattr(spec, "research", None),
            )
            for artifact in audit.get("unpromoted_artifacts") or []:
                uri = str(artifact.get("uri") or artifact.get("kind") or "research artifact")
                _append_delivery_note(result, f"Unpromoted research artifact: {uri}")
        except Exception as exc:
            _append_delivery_note(result, f"Research audit: {exc}")
        if dirty:
            paths = [f":(top,literal){path}" for path in sorted(dirty)]
            to_stage = [f":(top,literal){path}" for path, xy in dirty.items() if xy[1] != " "]
            if to_stage:
                add_proc = self._cmd(["git", "add", "-A", "--", *to_stage], cwd=work, timeout=30)
                if add_proc.returncode != 0:
                    return False, (add_proc.stderr or add_proc.stdout or "git add failed").strip()
            cached = self._cmd(["git", "diff", "--cached", "--quiet", "--", *paths], cwd=work, timeout=15)
            if cached.returncode == 1:
                title = " ".join((spec.title or "deliver changes").split())
                conv = re.match(r"^(fix|feat)(?:\([^)]+\))?!?:\s*(.*)$", title, re.I)
                kind = conv[1].lower() if conv else (
                    "fix" if re.match(r"^(fix|repair|bugfix)\b", title, re.I) else "feat"
                )
                subject = conv[2] if conv else title
                scope = re.sub(r"[^\w./-]+", "-", spec.project or "project").strip("-") or "project"
                digest = getattr(spec, "verify_digest", None) or hashlib.sha256(
                    (spec.verify_command or "").encode("utf-8")
                ).hexdigest()
                trailers = (
                    f"Task-ID: {' '.join((spec.task_id or 'delivery').split())}\n"
                    f"Formation: {spec.formation}\n"
                    f"Verify-Digest: {digest}"
                )
                commit_proc = self._cmd(
                    [
                        "git", "commit", "--only",
                        "-m", f"{kind}({scope}): {subject}",
                        "-m", trailers,
                        "--", *paths,
                    ],
                    cwd=work,
                    timeout=30,
                )
                if commit_proc.returncode != 0:
                    return False, (commit_proc.stderr or commit_proc.stdout or "git commit failed").strip()
            elif cached.returncode != 0:
                return False, (cached.stderr or "Unable to inspect staged diff").strip()

        head = self._git_stdout(work, "rev-parse", "--verify", "HEAD")
        if head:
            result.commit_sha = head
            if not result.subject_sha:
                result.subject_sha = head
        return True, ""

    def _run_pr_auto_merge_wait(
        self,
        work: str,
        pr_url: str,
        ci_timeout_secs: int,
        *,
        wait_until_merged: bool = False,
        has_ci_workflows: bool | None = None,
        ci_register_grace_secs: float | None = None,
        expected_ci_workflows: int | None = None,
        expected_head_sha: str = "",
    ) -> tuple[str, str]:
        """Enable auto-merge or poll CI checks and merge once green.

        When `wait_until_merged=True` (e.g. post-merge `ship_steps` or `post_ship_verify`
        must run against the merged target branch), keep polling after `--auto` until the
        PR actually reaches `state == "MERGED"` (or CI fails / times out).

        Returns `(outcome, detail)` where outcome is one of:
        `"merged"`, `"auto_merge_enabled"`, `"ci_failed"`, `"ci_timeout"`, `"merge_failed"`.
        """
        work_workflows = _find_ci_workflows(work)
        if expected_ci_workflows is not None:
            expected_min_checks = max(0, int(expected_ci_workflows))
        elif has_ci_workflows is None:
            expected_min_checks = len(work_workflows)
        else:
            expected_min_checks = max(1, len(work_workflows)) if has_ci_workflows else 0
        expect_ci_checks = expected_min_checks > 0
        grace_secs = (
            _CI_REGISTER_GRACE_SECS if ci_register_grace_secs is None
            else max(0.0, float(ci_register_grace_secs))
        )
        expected_head_norm = str(expected_head_sha or "").strip().lower()

        total_timeout = max(1, int(ci_timeout_secs))
        started_at = time.monotonic()
        deadline = started_at + total_timeout
        register_deadline = started_at + grace_secs

        auto_enabled = False
        auto_attempted = False
        if not expect_ci_checks:
            auto_remaining = deadline - time.monotonic()
            if auto_remaining <= 0:
                return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
            auto_argv = ["gh", "pr", "merge", pr_url, "--auto", "--merge", "--delete-branch"]
            if expected_head_norm:
                auto_argv.extend(["--match-head-commit", expected_head_norm])
            auto_proc = self._cmd(
                auto_argv,
                cwd=work,
                timeout=min(30.0, auto_remaining),
            )
            if auto_proc.returncode == 124 and time.monotonic() >= deadline:
                return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
            auto_attempted = True
            auto_enabled = auto_proc.returncode == 0
            if auto_enabled and not wait_until_merged:
                return "auto_merge_enabled", auto_proc.stdout.strip()

        while True:
            remaining_before_view = deadline - time.monotonic()
            if remaining_before_view <= 0:
                return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
            view_timeout = min(30.0, remaining_before_view)
            view_proc = self._cmd(
                ["gh", "pr", "view", pr_url, "--json", "state,mergeStateStatus,statusCheckRollup,headRefOid"],
                cwd=work,
                timeout=view_timeout,
            )
            if view_proc.returncode != 0:
                if view_proc.returncode == 124 and time.monotonic() >= deadline:
                    return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
                err = (view_proc.stderr or view_proc.stdout or "gh pr view failed").strip()
                return "merge_failed", err
            try:
                info = json.loads(view_proc.stdout or "{}")
            except ValueError as exc:
                return "merge_failed", f"Invalid gh pr view JSON: {exc}"
            if not isinstance(info, dict):
                return "merge_failed", "Unexpected gh pr view payload"

            state = str(info.get("state") or "").upper()
            merge_state = str(info.get("mergeStateStatus") or "").upper()
            head_oid = str(info.get("headRefOid") or "").strip()
            rollup = info.get("statusCheckRollup")
            checks = rollup if isinstance(rollup, list) else []

            if state == "MERGED":
                if expected_head_norm and head_oid and head_oid.lower() != expected_head_norm:
                    return (
                        "merge_failed",
                        f"PR merged with head SHA {head_oid[:12]}, expected {expected_head_norm[:12]}",
                    )
                return "merged", "PR merged"
            if state == "CLOSED":
                return "merge_failed", "PR was closed without merging"

            head_mismatch = bool(expected_head_norm and head_oid and head_oid.lower() != expected_head_norm)
            if head_mismatch:
                now = time.monotonic()
                remaining = deadline - now
                if remaining <= 0:
                    return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
                if now >= register_deadline:
                    return (
                        "merge_failed",
                        f"PR head SHA {head_oid[:12]} does not match expected commit {expected_head_norm[:12]}",
                    )
                sleep_secs = min(
                    _CI_POLL_INTERVAL_SECS, _CI_REGISTER_POLL_INTERVAL_SECS, register_deadline - now, remaining,
                )
                time.sleep(sleep_secs)
                continue

            failed_names: list[str] = []
            pending = False
            seen_sources: set[str] = set()
            for idx, chk in enumerate(checks):
                if not isinstance(chk, dict):
                    pending = True
                    continue
                c_name = str(chk.get("name") or chk.get("context") or "check")
                details_url = str(chk.get("detailsUrl") or chk.get("targetUrl") or "").strip()
                run_m = _GH_ACTIONS_RUN_RE.search(details_url) if details_url else None
                wf_name = str(chk.get("workflowName") or "").strip()
                if run_m:
                    c_source = f"actions-run:{run_m.group(1)}"
                elif wf_name:
                    c_source = f"wf:{wf_name}"
                else:
                    c_source = c_name or f"check-{idx}"
                seen_sources.add(c_source)
                c_status = str(chk.get("status") or "").upper()
                c_state = str(chk.get("state") or "").upper()
                c_concl = str(chk.get("conclusion") or "").upper()
                if c_concl in _CI_FAIL_CONCLUSIONS or c_state in _CI_FAIL_CONCLUSIONS:
                    failed_names.append(f"{c_name}({c_concl or c_state})")
                elif (
                    (c_status in ("", "COMPLETED") and c_concl in _CI_PASS_CONCLUSIONS)
                    or (not c_concl and not c_status and c_state in _CI_PASS_STATES)
                ):
                    continue
                else:
                    pending = True

            if failed_names:
                return "ci_failed", "CI checks failed: " + ", ".join(failed_names)
            if merge_state in ("DIRTY", "CONFLICTING"):
                return "merge_failed", f"PR has merge conflicts ({merge_state})"

            now = time.monotonic()
            remaining = deadline - now
            if remaining <= 0:
                return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"

            seen_checks = len(seen_sources)
            missing_expected_checks = expect_ci_checks and seen_checks < expected_min_checks
            in_register_grace = now < register_deadline
            waiting_for_unknown = merge_state == "UNKNOWN"
            waiting_for_ci_registration = in_register_grace and (
                missing_expected_checks or merge_state in ("BLOCKED", "UNSTABLE")
            )
            pin_sha = head_oid or expected_head_norm

            if not pending and merge_state == "UNSTABLE" and not checks and not waiting_for_ci_registration:
                return "ci_failed", "PR merge state is UNSTABLE with no passing CI checks"

            # On workflow repos, --auto can immediately merge a CLEAN PR before CI registers.
            if not auto_attempted and merge_state == "BLOCKED":
                cmd_remaining = deadline - time.monotonic()
                if cmd_remaining <= 0:
                    return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
                cmd_timeout = min(30.0, cmd_remaining)
                auto_argv = ["gh", "pr", "merge", pr_url, "--auto", "--merge", "--delete-branch"]
                if pin_sha:
                    auto_argv.extend(["--match-head-commit", pin_sha])
                auto_proc = self._cmd(auto_argv, cwd=work, timeout=cmd_timeout)
                if auto_proc.returncode == 124 and time.monotonic() >= deadline:
                    return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
                auto_attempted = True
                auto_enabled = auto_proc.returncode == 0
                if auto_enabled and not wait_until_merged:
                    return "auto_merge_enabled", auto_proc.stdout.strip()

            if not pending and not auto_enabled:
                if merge_state == "BLOCKED":
                    if not waiting_for_ci_registration:
                        return "merge_failed", (
                            "PR merge is blocked by branch protection or required checks (mergeStateStatus=BLOCKED)"
                        )
                elif not waiting_for_unknown and not waiting_for_ci_registration:
                    cmd_remaining = deadline - time.monotonic()
                    if cmd_remaining <= 0:
                        return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
                    cmd_timeout = min(30.0, cmd_remaining)
                    merge_argv = ["gh", "pr", "merge", pr_url, "--merge", "--delete-branch"]
                    if pin_sha:
                        merge_argv.extend(["--match-head-commit", pin_sha])
                    merge_proc = self._cmd(merge_argv, cwd=work, timeout=cmd_timeout)
                    if merge_proc.returncode == 0:
                        return "merged", merge_proc.stdout.strip()
                    if merge_proc.returncode == 124 and time.monotonic() >= deadline:
                        return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
                    err = (merge_proc.stderr or merge_proc.stdout or "gh pr merge failed").strip()
                    return "merge_failed", err

            now = time.monotonic()
            remaining = deadline - now
            if remaining <= 0:
                return "ci_timeout", f"Timed out waiting for CI checks after {ci_timeout_secs}s"
            poll_interval = _CI_POLL_INTERVAL_SECS
            if not pending and (waiting_for_unknown or waiting_for_ci_registration):
                poll_interval = min(poll_interval, _CI_REGISTER_POLL_INTERVAL_SECS)
                if now < register_deadline and not waiting_for_unknown:
                    poll_interval = min(poll_interval, register_deadline - now)
            sleep_secs = min(poll_interval, remaining)
            time.sleep(sleep_secs)

    def _run_rollback(self, result: DeliveryResult, policy: dict[str, Any], work: str) -> str:
        rollback_cmd = str(policy.get("rollback_command") or "").strip()
        if not rollback_cmd:
            return ""
        proc = self._cmd(["/bin/sh", "-c", rollback_cmd], cwd=work, timeout=_SHELL_STEP_TIMEOUT_SECS)
        detail = {
            "command": rollback_cmd,
            "returncode": proc.returncode,
            "output_tail": (proc.stderr or proc.stdout or "")[-500:],
        }
        result.step_logs.append({"step": "rollback", "ts": utc_now_iso(), **detail})
        return f"rollback rc={proc.returncode}"

    def _try_reuse_qa_verdict(
        self,
        *,
        spec: ExecutionSpec,
        policy: dict[str, Any],
        result: DeliveryResult,
        work: str,
        effective_target_branch: str,
        base_sha: str,
        merged_gates: dict[str, Any],
        primary_runner: str = "",
    ) -> tuple[DeliveryVerdict | None, str]:
        """Fail-closed fast-path reusing a verified heterogeneous QA verdict on an unchanged tree."""
        # 1. Autonomy must be 'judge' (never bypass 'strict') and reuse strictly enabled.
        autonomy = str(policy.get("autonomy") or "").strip().lower()
        if autonomy != "judge" or policy.get("reuse_qa_verdict", True) is not True:
            return None, ""

        # 2. Never bypass dual-judge requirement on high/critical risk tiers.
        risk_tier = str(getattr(spec, "risk_tier", "medium") or "medium").strip().lower()
        qa_risk_tier = str(
            getattr(getattr(spec, "qa_policy", None), "risk_tier", "") or ""
        ).strip().lower()
        if bool(policy.get("dual_for_high_risk", True)) and (
            risk_tier in ("high", "critical") or qa_risk_tier in ("high", "critical")
        ):
            return None, ""

        # Need ledger, run_id, subject_sha, target branch name, and resolved target branch base_sha.
        run_id = str(result.run_id or "").strip()
        subject_sha = str(result.subject_sha or "").strip()
        target_base_sha = str(base_sha or "").strip()
        target_ref_name = str(effective_target_branch or "").strip().removeprefix("refs/heads/")
        target_repo = str(result.repo_path or "").strip() or work
        if (
            self.ledger is None
            or not run_id
            or not subject_sha
            or not target_base_sha
            or not target_ref_name
        ):
            return None, ""
        target_ref_spec = f"refs/heads/{target_ref_name}^{{commit}}"

        # 3. Working tree must be completely clean (untracked + submodule reporting forced)
        #    and HEAD must strictly match subject_sha.
        ok_status, status_out = self._strict_git(
            work,
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
            "--ignore-submodules=none",
            timeout=15,
        )
        if not ok_status:
            return None, ""
        dirty_files = _parse_porcelain_v1(status_out)
        if dirty_files:
            return None, ""
        ok_head, head_out = self._strict_git(work, "rev-parse", "--verify", "HEAD", timeout=15)
        work_head = head_out.strip()
        if not ok_head or not work_head or work_head != subject_sha:
            return None, ""

        # 4. Target branch must NOT have drifted since the run's recorded base_sha
        #    (live ref check in target_repo closes any window from earlier rule evaluation),
        #    and run_base_sha must resolve as a valid commit in `work`.
        get_run = getattr(self.ledger, "get_run", None)
        if not callable(get_run):
            return None, ""
        try:
            run_row = get_run(run_id)
        except Exception:
            return None, ""
        if not isinstance(run_row, dict):
            return None, ""
        raw_run_base_sha = run_row.get("base_sha")
        if not isinstance(raw_run_base_sha, str):
            return None, ""
        run_base_sha = raw_run_base_sha.strip()
        if not run_base_sha or run_base_sha != target_base_sha:
            return None, ""

        ok_target_tip, target_tip_out = self._strict_git(
            target_repo, "rev-parse", "--verify", target_ref_spec, timeout=15,
        )
        if not ok_target_tip or target_tip_out.strip() != run_base_sha:
            return None, ""

        ok_base, base_out = self._strict_git(work, "rev-parse", "--verify", f"{run_base_sha}^{{commit}}", timeout=15)
        if not ok_base or base_out.strip() != run_base_sha:
            return None, ""

        ok_names, names_out = self._strict_git(
            work, "diff", "--name-only", f"{run_base_sha}...{subject_sha}", timeout=20,
        )
        if not ok_names:
            return None, ""
        changed_paths = [line.strip() for line in names_out.splitlines() if line.strip()]

        # 5. Strictly validate all present gates AND all required gates (whitelist semantics).
        if not isinstance(merged_gates, dict):
            return None, ""
        expected_verify_cmd = str(getattr(spec, "verify_command", "") or "").strip()
        safety_verify_cmd = str(
            getattr(getattr(spec, "qa_policy", None), "safety_command", "") or ""
        ).strip()
        require_safety_pass = bool(safety_verify_cmd)
        effective_gates: dict[str, Any] = dict(merged_gates)
        for gate_name, gate_val in merged_gates.items():
            g_norm = str(gate_name or "").strip().lower()
            if not _gate_strictly_passed(
                g_norm,
                gate_val,
                subject_sha=subject_sha,
                require_safety_pass=(require_safety_pass if g_norm == "verify" else False),
                expected_command=(expected_verify_cmd if g_norm == "verify" else ""),
            ):
                return None, ""

        required_gates = _dedupe_strs([
            "closeout",
            *(str(g).strip().lower() for g in (policy.get("required_gates") or []) if str(g).strip()),
        ])
        if expected_verify_cmd and "verify" not in required_gates:
            required_gates.append("verify")

        ok_lv, ledger_verify_items = self._ledger_verify_results(run_id, subject_sha)
        if not ok_lv:
            return None, ""
        ledger_verify_summary = (
            _summarize_ledger_verify_results(
                ledger_verify_items,
                subject_sha=subject_sha,
                expected_command=expected_verify_cmd,
                safety_command=safety_verify_cmd,
            )
            if ledger_verify_items
            else None
        )
        ledger_verify_any = (
            _summarize_ledger_verify_results(
                ledger_verify_items,
                subject_sha=subject_sha,
                expected_command="",
                safety_command=safety_verify_cmd,
            )
            if ledger_verify_items
            else None
        )

        # Any un-superseded failed verify row in the ledger for subject_sha always blocks reuse.
        if ledger_verify_any is not None and not _gate_strictly_passed(
            "verify", ledger_verify_any, subject_sha=subject_sha, require_safety_pass=False,
        ):
            return None, ""

        for req_gate in required_gates:
            if req_gate == "verify":
                if "verify" in merged_gates:
                    v_norm = _normalize_gate_dict(merged_gates["verify"]) or {}
                    has_explicit_cmd = bool(str(v_norm.get("command") or "").strip())
                    if (
                        expected_verify_cmd
                        and ledger_verify_items
                        and not has_explicit_cmd
                        and ledger_verify_summary is None
                    ):
                        return None, ""
                else:
                    if ledger_verify_summary is None or not _gate_strictly_passed(
                        "verify",
                        ledger_verify_summary,
                        subject_sha=subject_sha,
                        require_safety_pass=require_safety_pass,
                        expected_command=expected_verify_cmd,
                    ):
                        return None, ""
                    effective_gates["verify"] = ledger_verify_summary
            elif req_gate == "qa":
                # Present 'qa' gate was already strictly checked above; ledger QA verdict is checked in Step 6.
                continue
            elif req_gate == "ui_verify":
                if "ui_verify" not in merged_gates:
                    try:
                        evaluated_ui = ui_verify.closeout_gate(
                            self.ledger,
                            run_id,
                            head_sha=subject_sha,
                            cfg=self.config,
                            changed_paths=changed_paths,
                            policy=spec.ui_verify,
                            spec_criteria=spec.criteria,
                        )
                        ui_dict = evaluated_ui.to_dict() if hasattr(evaluated_ui, "to_dict") else evaluated_ui
                    except Exception:
                        return None, ""
                    if not _gate_strictly_passed("ui_verify", ui_dict, subject_sha=subject_sha):
                        return None, ""
                    effective_gates["ui_verify"] = ui_dict
            else:
                if req_gate not in merged_gates:
                    return None, ""
                if not _gate_strictly_passed(req_gate, merged_gates[req_gate], subject_sha=subject_sha):
                    return None, ""

        # 6. Ledger has a passing, verified, heterogeneous QA/audit verdict for this exact run_id + subject_sha.
        author_families, author_runners, author_ok = self._resolve_author_evidence(
            run_id=run_id,
            run_row=run_row,
            primary_runner=primary_runner,
        )
        if not author_ok or not author_families:
            return None, ""

        list_verdicts = getattr(self.ledger, "list_verdicts", None)
        if not callable(list_verdicts):
            return None, ""
        try:
            try:
                raw_verdicts = list_verdicts(run_id, subject_sha=subject_sha)
            except TypeError:
                raw_verdicts = list_verdicts(run_id)
        except Exception:
            return None, ""
        if not isinstance(raw_verdicts, (list, tuple)):
            return None, ""

        matching: list[Any] = []
        for item in raw_verdicts:
            v_run_id = str(_verdict_field(item, "run_id", "") or "").strip()
            v_sha = str(_verdict_field(item, "subject_sha", "") or "").strip()
            v_kind = str(_verdict_field(item, "kind", "") or "").strip().lower()
            if v_run_id == run_id and v_sha == subject_sha and v_kind in _REUSABLE_QA_VERDICT_KINDS:
                matching.append(item)
        if not matching:
            return None, ""

        raw_min_conf = policy.get("min_confidence", DEFAULT_DELIVERY_MIN_CONFIDENCE)
        try:
            min_conf = float(DEFAULT_DELIVERY_MIN_CONFIDENCE if raw_min_conf is None else raw_min_conf)
        except (TypeError, ValueError):
            min_conf = DEFAULT_DELIVERY_MIN_CONFIDENCE

        chosen: tuple[str, str, str, float | None] | None = None
        for item in reversed(matching):
            v_passed = _verdict_field(item, "passed", False)
            v_verify_passed = _verdict_field(item, "verify_passed", False)
            v_decision = str(_verdict_field(item, "decision", "") or "").strip().lower()
            if (
                v_passed is not True
                or v_verify_passed is not True
                or v_decision != "pass"
                or _has_blocking_defects_or_findings(item)
            ):
                # Do not look past a newer non-passing or unverified QA/audit verdict on the same SHA.
                return None, ""

            raw_score = _verdict_field(item, "score", None)
            qa_score: float | None = None
            if raw_score is not None:
                if isinstance(raw_score, bool):
                    return None, ""
                try:
                    qa_score = float(raw_score)
                except (TypeError, ValueError, OverflowError):
                    return None, ""
                if not math.isfinite(qa_score) or qa_score < min_conf:
                    # Do not look past a newer low-confidence or invalid-score verdict on the same SHA.
                    return None, ""

            if bool(_verdict_field(item, "skipped_audit", False)):
                continue

            qa_runner = str(_verdict_field(item, "auditor_runner", "") or "").strip()
            if not qa_runner:
                continue
            raw_qa_family = str(_verdict_field(item, "model_family", "") or "").strip()
            qa_family = _resolve_known_family(
                qa_runner,
                stored_family=raw_qa_family,
                config=self.config,
                ledger=self.ledger,
            )
            if not qa_family:
                continue
            if qa_family in author_families or qa_runner.lower() in author_runners:
                continue

            vid = str(_verdict_field(item, "verdict_id", "") or "").strip() or "qa"
            chosen = (vid, qa_runner, qa_family, qa_score)
            break

        if chosen is None:
            return None, ""

        vid, qa_runner, qa_family, qa_score = chosen
        confidence = min(1.0, max(min_conf, qa_score if qa_score is not None else min_conf))
        candidate = DeliveryVerdict(
            decision="ship",
            confidence=confidence,
            rationale=(
                f"Reused verified heterogeneous QA verdict {vid} on unchanged "
                f"{effective_target_branch} ({subject_sha[:8]}) with all deterministic gates passing."
            ),
            judge_runner=qa_runner,
            judge_family=qa_family,
            subject_sha=subject_sha,
            dirty_tree_isolation="clean",
            escalation_reasons=[],
        )

        # 7. Strict full committed diff collection (never swallow git failures or fall back to single-commit HEAD).
        ok_diff, full_diff_text = self._strict_git(
            work,
            "diff",
            "--no-color",
            "--no-ext-diff",
            f"{run_base_sha}...{subject_sha}",
            timeout=25,
        )
        if not ok_diff:
            return None, ""

        ok_status_recheck, status_recheck_out = self._strict_git(
            work,
            "status",
            "--porcelain=v1",
            "-z",
            "--no-renames",
            "--untracked-files=all",
            "--ignore-submodules=none",
            timeout=15,
        )
        if not ok_status_recheck or _parse_porcelain_v1(status_recheck_out):
            return None, ""
        ok_head_recheck, head_recheck_out = self._strict_git(work, "rev-parse", "--verify", "HEAD", timeout=15)
        if not ok_head_recheck or head_recheck_out.strip() != subject_sha:
            return None, ""
        ok_target_recheck, target_recheck_out = self._strict_git(
            target_repo, "rev-parse", "--verify", target_ref_spec, timeout=15,
        )
        if not ok_target_recheck or target_recheck_out.strip() != run_base_sha:
            return None, ""

        # Deterministic Python safety guardrails MUST NEVER be bypassed.
        ship_cmds = list(policy.get("ship_steps") or [])
        if policy.get("ship_instructions"):
            ship_cmds.append(str(policy["ship_instructions"]))
        guarded = enforce_delivery_guardrails(
            candidate,
            policy=policy,
            gates=effective_gates,
            dirty_files={},
            allowed_paths=spec.paths or None,
            diff_text=full_diff_text,
            ship_commands=ship_cmds,
        )
        return guarded, vid

    def deliver(
        self,
        spec: ExecutionSpec,
        *,
        repo_path: str,
        work_dir: str | None = None,
        work_branch: str | None = None,
        target_branch: str | None = None,
        subject_sha: str = "",
        gates: dict[str, Any] | None = None,
        primary_runner: str = "",
        available_runners: list[str] | None = None,
        run_id: str = "",
        plan_only: bool = False,
        approve: bool = False,
        resume_delivery_id: str = "",
        cleanup_terminals_fn: Any = None,
        cleanup_ui_fn: Any = None,
        comms: Any = None,
        included_tasks: list[str] | None = None,
        ui_gate: Any = None,
    ) -> DeliveryResult:
        repo = str(Path(repo_path).expanduser().resolve())
        work = str(Path(work_dir).expanduser().resolve()) if work_dir else repo
        resolved_run_id = run_id or spec.run_id or getattr(self.emitter, "run_id", "") or ""

        pack_id = ""
        pack_delivery: dict[str, Any] = {}
        try:
            _, matched_packs = repo_rules.match_rule_packs(repo)
            for pack in matched_packs:
                raw_deliv = getattr(pack, "delivery", None)
                if isinstance(raw_deliv, dict) and raw_deliv:
                    pack_id = pack.pack_id
                    pack_delivery = dict(raw_deliv)
                    break
        except Exception:
            pass

        policy = _merge_delivery_policies(spec.delivery, pack_id, pack_delivery, self.config)
        timeout_secs = policy["judge_timeout_secs"]
        try:
            reap_stale = getattr(self.ledger, "reap_stale_deliveries", None)
            if callable(reap_stale):
                reap_stale(max_judging_age_secs=max(DEFAULT_DELIVERY_STALE_JUDGING_SECS, 3 * timeout_secs))
        except Exception:
            pass

        # 1. Load existing delivery record on resume, or initialize a fresh record.
        resumed = False
        result: DeliveryResult | None = None
        if resume_delivery_id and self.ledger is not None:
            get_fn = getattr(self.ledger, "get_delivery", None)
            if callable(get_fn):
                existing = get_fn(resume_delivery_id)
                if isinstance(existing, dict):
                    result = _delivery_result_from_dict(existing)
                    resumed = True
        if result is None:
            result = DeliveryResult(
                delivery_id=resume_delivery_id or new_id("dlv"),
                run_id=resolved_run_id,
                repo_path=repo,
                subject_sha=subject_sha,
            )
        else:
            if resolved_run_id and not result.run_id:
                result.run_id = resolved_run_id
            if not result.repo_path:
                result.repo_path = repo
            if subject_sha and not result.subject_sha:
                result.subject_sha = subject_sha

        # Idempotent short-circuit: already delivered on a previous attempt.
        if resumed and result.status == "delivered" and result.ok and not plan_only:
            return result

        # 2. Detect repo capabilities and set delivery defaults for this repository.
        caps = detect_repo_delivery_capabilities(repo, run_cmd=self.run_cmd)
        if pack_id:
            result.rule_pack = pack_id
            result.rule_onboarding_hint = ""
        else:
            result.rule_pack = ""
            repo_name = Path(repo).name or "repo"
            result.rule_onboarding_hint = (
                f"No repo-specific delivery rule pack found for '{repo_name}'. "
                f"Create `$HFLOW_HOME/rules/{repo_name}/rule.json` with a `delivery` section "
                f"(or run `hflow rules init-delivery {repo_name} --repo {repo}`) to customize delivery."
            )

        effective_target_branch = (
            target_branch
            or result.target_branch
            or policy.get("target_branch")
            or spec.target_branch
            or caps.get("default_branch")
            or "main"
        )
        policy["target_branch"] = effective_target_branch

        result.autonomy = policy["autonomy"]
        result.target = policy["target"]
        result.target_branch = effective_target_branch
        if not result.branch:
            result.branch = (
                work_branch
                or self._git_stdout(work, "branch", "--show-current")
                or str(caps.get("current_branch") or "")
            )
        if not result.subject_sha:
            result.subject_sha = subject_sha or self._git_stdout(work, "rev-parse", "--verify", "HEAD")

        self._emit(
            "delivery.started",
            result,
            autonomy=result.autonomy,
            target=result.target,
            branch=result.branch,
            target_branch=result.target_branch,
            plan_only=plan_only,
            approve=approve,
            resumed=resumed,
        )
        self._persist(result)

        # 3. Plan-only or manual autonomy (without explicit --approve): evaluate plan without mutating.
        if plan_only or (policy["autonomy"] == "manual" and not approve):
            plan_closeout_mode = "open_pr" if result.target in ("open_pr", "pr_auto_merge") else "auto_merge"
            plan_spec = replace(
                spec,
                closeout_policy=CloseoutPolicy(
                    mode=plan_closeout_mode,
                    auto_push=(result.target == "push_branch"),
                    protected_repo=False,
                    cleanup_all=spec.closeout_policy.cleanup_all,
                ),
            )
            try:
                plan_run_base = ""
                if self.ledger is not None and result.run_id:
                    try:
                        run_row = self.ledger.get_run(result.run_id)
                        if isinstance(run_row, dict):
                            plan_run_base = str(run_row.get("base_sha") or "").strip()
                    except Exception:
                        plan_run_base = ""
                plan_kwargs: dict[str, Any] = {
                    "repo_path": repo,
                    "work_dir": work,
                    "work_branch": work_branch,
                    "target_branch": effective_target_branch,
                    "run_cmd": self.run_cmd,
                    "emitter": self.emitter,
                    "apply": False,
                    "allowed_paths": spec.paths or None,
                    "expected_verified_sha": None,
                    "cleanup_terminals_fn": cleanup_terminals_fn,
                    "cleanup_ui_fn": cleanup_ui_fn,
                    "comms": comms,
                    "run_id": result.run_id,
                    "included_tasks": included_tasks,
                    "ui_gate": ui_gate,
                    "research_note": lambda text: _append_delivery_note(result, text),
                    "ledger": self.ledger,
                    "base_sha": plan_run_base,
                }
                plan_params = inspect.signature(qa_closeout.run_closeout).parameters
                if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in plan_params.values()):
                    for opt_key in ("ledger", "base_sha", "research_note"):
                        if opt_key not in plan_params:
                            plan_kwargs.pop(opt_key, None)
                plan_res = qa_closeout.run_closeout(plan_spec, **plan_kwargs)
                result.closeout = plan_res.to_dict()
                plan_summary = plan_res.summary
            except Exception as exc:
                result.closeout = {"ok": False, "status": "plan_error", "summary": str(exc)}
                plan_summary = str(exc)

            result.status = "pending"
            result.ok = True
            mode_label = "plan-only" if plan_only else "manual autonomy"
            result.summary = (
                f"Delivery plan ready ({mode_label}, target={result.target}, branch={result.branch or 'HEAD'} "
                f"-> {result.target_branch}). {plan_summary}"
            ).strip()
            self._persist(result)
            return result

        # 4. Evaluate repo rules ('closeout', plus 'release' if required) and merge into gates.
        merged_gates: dict[str, Any] = dict(gates or {})
        if ui_gate is not None and "ui_verify" not in merged_gates:
            merged_gates["ui_verify"] = ui_gate.to_dict() if hasattr(ui_gate, "to_dict") else ui_gate

        base_sha = self._git_stdout(repo, "rev-parse", "--verify", f"refs/heads/{effective_target_branch}^{{commit}}")
        stages_to_eval = ["closeout"]
        if "release" in (policy.get("required_gates") or []):
            stages_to_eval.append("release")
        for stage_name in stages_to_eval:
            try:
                rule_report = repo_rules.evaluate_repo_rules(
                    repo,
                    stage=stage_name,
                    work_dir=work,
                    target_sha=result.subject_sha,
                    base_sha=base_sha,
                    apply=True,
                    run_id=result.run_id,
                    repo_hint=repo,
                )
                report_dict = rule_report.to_dict()
            except ValueError as exc:
                report_dict = {
                    "passed": False,
                    "blocked": True,
                    "status": "error",
                    "summary": str(exc),
                }
            if stage_name not in merged_gates or (not _gate_failed(merged_gates[stage_name]) and _gate_failed(report_dict)):
                merged_gates[stage_name] = report_dict

        # 5. Release Judge phase (skipped if approve=True or already approved on resume for the same SHA).
        verdict_obj: DeliveryVerdict | None = None
        same_judged_sha = (
            "judged" in result.completed_steps
            and (not subject_sha or not result.subject_sha or subject_sha == result.subject_sha)
        )
        if approve:
            result.decision = "ship"
            if "judged" not in result.completed_steps:
                self._mark_step(result, "judged", {"decision": "ship", "approved_by_human": True})
            self._emit("delivery.judged", result, decision="ship", approved_by_human=True)
        elif same_judged_sha and result.decision == "ship":
            # Never reuse a cached 'ship' decision on resume if live hard gates or repo rules
            # now fail (e.g. a leftover unvetted INDEX.md from a prior failed staging cleanup).
            resume_blockers: list[str] = list(hard_gate_blockers(merged_gates))
            for gname in (*(policy.get("required_gates") or ()), *stages_to_eval):
                gkey = str(gname).strip()
                if gkey and gkey in merged_gates and _gate_failed(merged_gates[gkey]) and gkey not in resume_blockers:
                    resume_blockers.append(gkey)
            if resume_blockers:
                return self._escalate(
                    result,
                    policy,
                    status="needs_human",
                    decision="ask_human",
                    summary="Hard gates failed on delivery resume: " + ", ".join(resume_blockers),
                    reasons=["hard_gate_failed", *resume_blockers],
                    project_path=repo,
                )
            if isinstance(result.verdict, dict):
                verdict_obj = DeliveryVerdict.from_dict(result.verdict)
        else:
            reused_verdict, reused_verdict_id = self._try_reuse_qa_verdict(
                spec=spec,
                policy=policy,
                result=result,
                work=work,
                effective_target_branch=effective_target_branch,
                base_sha=base_sha,
                merged_gates=merged_gates,
                primary_runner=primary_runner,
            )
            reused_qa_verdict = reused_verdict is not None
            if reused_verdict is not None:
                verdict_obj = reused_verdict
            else:
                result.status = "judging"
                self._persist(result)
                try:
                    verdict_obj = run_release_judge(
                        spec=spec,
                        policy=policy,
                        repo_path=repo,
                        work_dir=work,
                        subject_sha=result.subject_sha,
                        gates=merged_gates,
                        primary_runner=primary_runner,
                        available_runners=available_runners,
                        invoke_judge_fn=self.invoke_judge_fn,
                        run_cmd=self.run_cmd,
                        timeout_secs=timeout_secs,
                    )
                except BaseException as exc:
                    result.status = "failed"
                    result.ok = False
                    result.summary = f"Release Judge interrupted: {type(exc).__name__}: {exc}"
                    self._persist(result)
                    raise
            result.verdict = verdict_obj.to_dict()
            result.decision = verdict_obj.decision
            judged_extra: dict[str, Any] = {}
            if reused_qa_verdict:
                judged_extra = {
                    "reused_qa_verdict": True,
                    "reused_verdict_id": reused_verdict_id,
                }
            self._emit(
                "delivery.judged",
                result,
                decision=verdict_obj.decision,
                confidence=verdict_obj.confidence,
                judge_runner=verdict_obj.judge_runner,
                judge_family=verdict_obj.judge_family,
                escalation_reasons=verdict_obj.escalation_reasons,
                **judged_extra,
            )

            if verdict_obj.decision == "fix":
                result.status = "needs_fix"
                result.ok = False
                result.summary = verdict_obj.rationale or "Release Judge requested targeted fixes."
                self._persist(result)
                return result

            if verdict_obj.decision == "ask_human":
                return self._escalate(
                    result,
                    policy,
                    status="needs_human",
                    decision="ask_human",
                    summary=verdict_obj.rationale or "Release Judge escalated for human decision.",
                    reasons=verdict_obj.escalation_reasons or ["judge_escalation"],
                    human_question=verdict_obj.human_question,
                    project_path=repo,
                )

            if verdict_obj.decision == "abort":
                return self._escalate(
                    result,
                    policy,
                    status="aborted",
                    decision="abort",
                    summary=verdict_obj.rationale or "Release Judge aborted delivery due to safety policy.",
                    reasons=verdict_obj.escalation_reasons or ["judge_aborted"],
                    human_question=verdict_obj.human_question,
                    project_path=repo,
                )

            self._mark_step(
                result,
                "judged",
                {
                    "decision": "ship",
                    "confidence": verdict_obj.confidence,
                    "judge_runner": verdict_obj.judge_runner,
                    **judged_extra,
                },
            )

        selective_staging = bool(
            verdict_obj is not None and verdict_obj.dirty_tree_isolation == "safe_selective"
        )

        # 6. Execute configured delivery target idempotently.
        target = result.target
        extra_forbid = list(policy.get("forbid_patterns") or [])

        if target == "local_commit":
            result.status = "closing_out"
            self._persist(result)
            if "closeout_commit" not in result.completed_steps:
                ok, err = self._commit_worktree(
                    spec, work, result, selective=selective_staging, rule_stages=stages_to_eval,
                )
                if not ok:
                    return self._escalate(
                        result, policy, status="failed", decision=None,
                        summary=f"Local commit failed: {err}", reasons=["commit_failed"], project_path=repo,
                    )
                self._mark_step(result, "closeout_commit", {"commit_sha": result.commit_sha})

        elif target == "local_merge":
            result.status = "closing_out"
            self._persist(result)
            if "closeout_merge" not in result.completed_steps:
                merge_spec = replace(
                    spec,
                    closeout_policy=CloseoutPolicy(
                        mode="auto_merge",
                        auto_push=False,
                        protected_repo=False,
                        cleanup_all=spec.closeout_policy.cleanup_all,
                    ),
                )
                closeout_kwargs: dict[str, Any] = {
                    "repo_path": repo,
                    "work_dir": work,
                    "work_branch": result.branch or work_branch,
                    "target_branch": effective_target_branch,
                    "run_cmd": self.run_cmd,
                    "emitter": self.emitter,
                    "apply": True,
                    "allowed_paths": spec.paths or None,
                    "research_note": lambda text: _append_delivery_note(result, text),
                    "cleanup_terminals_fn": cleanup_terminals_fn,
                    "cleanup_ui_fn": cleanup_ui_fn,
                    "comms": comms,
                    "run_id": result.run_id,
                    "included_tasks": included_tasks,
                    "ui_gate": ui_gate,
                    "ledger": self.ledger,
                    "base_sha": str((self.ledger.get_run(result.run_id) or {}).get("base_sha") or "")
                    if (self.ledger is not None and result.run_id) else "",
                    "rule_stages": stages_to_eval,
                    "allow_bracket_globs": True,
                }
                accepted_params = inspect.signature(qa_closeout.run_closeout).parameters
                if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in accepted_params.values()):
                    for opt_key in ("ledger", "base_sha", "research_note", "rule_stages", "allow_bracket_globs"):
                        if opt_key not in accepted_params:
                            closeout_kwargs.pop(opt_key, None)
                c_res = qa_closeout.run_closeout(merge_spec, **closeout_kwargs)
                result.closeout = c_res.to_dict()
                if not c_res.ok:
                    return self._escalate(
                        result, policy, status="failed", decision=None,
                        summary=f"Local merge closeout failed: {c_res.summary}",
                        reasons=["closeout_failed"], project_path=repo,
                    )
                result.commit_sha = c_res.commit_sha or result.commit_sha
                result.target_branch = c_res.target_branch or result.target_branch
                self._mark_step(result, "closeout_merge", {"commit_sha": result.commit_sha})

        elif target == "push_branch":
            result.status = "closing_out"
            self._persist(result)
            if "closeout_merge" not in result.completed_steps:
                merge_spec = replace(
                    spec,
                    closeout_policy=CloseoutPolicy(
                        mode="auto_merge",
                        auto_push=False,
                        protected_repo=False,
                        cleanup_all=False,
                    ),
                )
                closeout_kwargs: dict[str, Any] = {
                    "repo_path": repo,
                    "work_dir": work,
                    "work_branch": result.branch or work_branch,
                    "target_branch": effective_target_branch,
                    "run_cmd": self.run_cmd,
                    "emitter": self.emitter,
                    "apply": True,
                    "allowed_paths": spec.paths or None,
                    "research_note": lambda text: _append_delivery_note(result, text),
                    "cleanup_terminals_fn": cleanup_terminals_fn,
                    "cleanup_ui_fn": cleanup_ui_fn,
                    "comms": comms,
                    "run_id": result.run_id,
                    "included_tasks": included_tasks,
                    "ui_gate": ui_gate,
                    "ledger": self.ledger,
                    "base_sha": str((self.ledger.get_run(result.run_id) or {}).get("base_sha") or "")
                    if (self.ledger is not None and result.run_id) else "",
                    "rule_stages": stages_to_eval,
                    "allow_bracket_globs": True,
                }
                accepted_params = inspect.signature(qa_closeout.run_closeout).parameters
                if not any(p.kind is inspect.Parameter.VAR_KEYWORD for p in accepted_params.values()):
                    for opt_key in ("ledger", "base_sha", "research_note", "rule_stages", "allow_bracket_globs"):
                        if opt_key not in accepted_params:
                            closeout_kwargs.pop(opt_key, None)
                c_res = qa_closeout.run_closeout(merge_spec, **closeout_kwargs)
                result.closeout = c_res.to_dict()
                if not c_res.ok:
                    return self._escalate(
                        result, policy, status="failed", decision=None,
                        summary=f"Closeout before push failed: {c_res.summary}",
                        reasons=["closeout_failed"], project_path=repo,
                    )
                result.commit_sha = c_res.commit_sha or result.commit_sha
                result.target_branch = c_res.target_branch or result.target_branch
                self._mark_step(result, "closeout_merge", {"commit_sha": result.commit_sha})

            if "git_push" not in result.completed_steps:
                push_proc = self._cmd(["git", "push", "origin", result.target_branch], cwd=repo, timeout=60)
                if push_proc.returncode != 0:
                    err = (push_proc.stderr or push_proc.stdout or "git push failed").strip()
                    return self._escalate(
                        result, policy, status="failed", decision=None,
                        summary=f"Push to origin/{result.target_branch} failed: {err}",
                        reasons=["push_failed"], project_path=repo,
                    )
                self._mark_step(result, "git_push", {"branch": result.target_branch})

        elif target in ("open_pr", "pr_auto_merge"):
            if not caps["has_remote"]:
                # Safe fallback when repository has no remote: local commit only.
                result.status = "closing_out"
                self._persist(result)
                if "closeout_commit" not in result.completed_steps:
                    ok, err = self._commit_worktree(
                    spec, work, result, selective=selective_staging, rule_stages=stages_to_eval,
                )
                    if not ok:
                        return self._escalate(
                            result, policy, status="failed", decision=None,
                            summary=f"Fallback local commit failed: {err}",
                            reasons=["commit_failed"], project_path=repo,
                        )
                    self._mark_step(
                        result,
                        "closeout_commit",
                        {"commit_sha": result.commit_sha, "fallback_reason": "no_remote"},
                    )
            elif not caps["is_github"]:
                has_custom_ship = bool(
                    result.rule_pack or policy.get("ship_steps") or policy.get("ship_instructions")
                )
                if not has_custom_ship:
                    return self._escalate(
                        result,
                        policy,
                        status="needs_human",
                        decision="ask_human",
                        summary=(
                            f"Remote '{caps['remote_url']}' is not GitHub and no repo-specific "
                            f"delivery rule pack is configured. {result.rule_onboarding_hint}"
                        ),
                        reasons=["non_github_remote_requires_rule_pack"],
                        project_path=repo,
                    )
                result.status = "closing_out"
                self._persist(result)
                if "closeout_commit" not in result.completed_steps:
                    ok, err = self._commit_worktree(
                    spec, work, result, selective=selective_staging, rule_stages=stages_to_eval,
                )
                    if not ok:
                        return self._escalate(
                            result, policy, status="failed", decision=None,
                            summary=f"Commit before custom ship failed: {err}",
                            reasons=["commit_failed"], project_path=repo,
                        )
                    self._mark_step(result, "closeout_commit", {"commit_sha": result.commit_sha})
            else:
                result.status = "closing_out"
                self._persist(result)

                # Ensure work branch is separate from target branch before opening a PR.
                if (
                    "pr_branch" not in result.completed_steps
                    and (not result.branch or result.branch == result.target_branch)
                ):
                    short_id = result.delivery_id.removeprefix("dlv-")[:8] or "ship"
                    new_branch = f"hf-deliver-{short_id}"
                    br_proc = self._cmd(["git", "checkout", "-b", new_branch], cwd=work, timeout=20)
                    if br_proc.returncode != 0:
                        err = (br_proc.stderr or br_proc.stdout or "git checkout -b failed").strip()
                        return self._escalate(
                            result, policy, status="failed", decision=None,
                            summary=f"Failed to create delivery branch {new_branch}: {err}",
                            reasons=["branch_create_failed"], project_path=repo,
                        )
                    result.branch = new_branch
                    self._mark_step(result, "pr_branch", {"branch": new_branch})

                if "closeout_commit" not in result.completed_steps:
                    ok, err = self._commit_worktree(
                    spec, work, result, selective=selective_staging, rule_stages=stages_to_eval,
                )
                    if not ok:
                        return self._escalate(
                            result, policy, status="failed", decision=None,
                            summary=f"Commit before PR push failed: {err}",
                            reasons=["commit_failed"], project_path=repo,
                        )
                    self._mark_step(result, "closeout_commit", {"commit_sha": result.commit_sha})

                if "git_push" not in result.completed_steps:
                    push_proc = self._cmd(["git", "push", "-u", "origin", result.branch], cwd=work, timeout=60)
                    if push_proc.returncode != 0:
                        err = (push_proc.stderr or push_proc.stdout or "git push failed").strip()
                        return self._escalate(
                            result, policy, status="failed", decision=None,
                            summary=f"Push branch {result.branch} failed: {err}",
                            reasons=["push_failed"], project_path=repo,
                        )
                    self._mark_step(result, "git_push", {"branch": result.branch})

                if "pr_open" not in result.completed_steps:
                    pr_url = result.pr_url
                    if not pr_url:
                        list_proc = self._cmd(
                            ["gh", "pr", "list", "--head", result.branch, "--state", "open", "--json", "url"],
                            cwd=work,
                            timeout=30,
                        )
                        if list_proc.returncode == 0 and list_proc.stdout.strip():
                            try:
                                listed = json.loads(list_proc.stdout)
                                if isinstance(listed, list) and listed and isinstance(listed[0], dict):
                                    pr_url = str(listed[0].get("url") or "").strip()
                            except ValueError:
                                pass
                    if not pr_url:
                        create_proc = self._cmd(
                            [
                                "gh", "pr", "create", "--fill",
                                "--base", result.target_branch,
                                "--head", result.branch,
                            ],
                            cwd=work,
                            timeout=45,
                        )
                        if create_proc.returncode != 0:
                            err = (create_proc.stderr or create_proc.stdout or "gh pr create failed").strip()
                            return self._escalate(
                                result, policy, status="needs_human", decision="ask_human",
                                summary=f"Failed to open GitHub PR: {err}",
                                reasons=["pr_create_failed"], project_path=repo,
                            )
                        match = _PR_URL_RE.search(create_proc.stdout or "")
                        if not match:
                            return self._escalate(
                                result, policy, status="needs_human", decision="ask_human",
                                summary="gh pr create succeeded without returning a PR URL.",
                                reasons=["pr_create_failed"], project_path=repo,
                            )
                        pr_url = match.group(0)
                    result.pr_url = pr_url
                    self._emit("pr.opened", result, pr_url=pr_url, branch=result.branch, target_branch=result.target_branch)
                    self._mark_step(result, "pr_open", {"pr_url": pr_url})

                if target == "pr_auto_merge" and "pr_auto_merge" not in result.completed_steps:
                    result.status = "pr_waiting"
                    self._persist(result)
                    ci_timeout = int(policy.get("ci_timeout_secs") or DEFAULT_DELIVERY_CI_TIMEOUT_SECS)
                    needs_merged_before_ship = bool(
                        policy.get("ship_steps")
                        or policy.get("post_ship_verify")
                        or (policy.get("ship_mode") == "agent" and policy.get("ship_instructions"))
                    )
                    workflow_files = sorted(set(caps.get("ci_files") or ()) | set(_find_ci_workflows(work)))
                    outcome, detail = self._run_pr_auto_merge_wait(
                        work, result.pr_url, ci_timeout, wait_until_merged=needs_merged_before_ship,
                        has_ci_workflows=bool(workflow_files), expected_ci_workflows=len(workflow_files),
                        expected_head_sha=result.commit_sha,
                    )
                    if outcome in ("auto_merge_enabled", "merged"):
                        self._mark_step(result, "pr_auto_merge", {"mode": outcome, "detail": detail})
                    elif outcome == "ci_failed":
                        return self._escalate(
                            result, policy, status="needs_human", decision="ask_human",
                            summary=f"PR auto-merge halted because CI failed: {detail}",
                            reasons=["ci_failed"], project_path=repo,
                        )
                    elif outcome == "ci_timeout":
                        return self._escalate(
                            result, policy, status="needs_human", decision="ask_human",
                            summary=f"PR auto-merge timed out waiting for CI: {detail}",
                            reasons=["ci_timeout"], project_path=repo,
                        )
                    else:
                        return self._escalate(
                            result, policy, status="needs_human", decision="ask_human",
                            summary=f"PR merge requires manual intervention: {detail}",
                            reasons=["pr_merge_failed"], project_path=repo,
                        )

        elif target == "custom_ship":
            has_custom = bool(
                policy.get("ship_steps")
                or (policy.get("ship_mode") == "agent" and policy.get("ship_instructions"))
            )
            if not has_custom:
                return self._escalate(
                    result,
                    policy,
                    status="needs_human",
                    decision="ask_human",
                    summary=f"Target 'custom_ship' requires ship_steps or agent ship_instructions. {result.rule_onboarding_hint}",
                    reasons=["missing_custom_ship_config"],
                    project_path=repo,
                )

        # 7. Execute ship_steps (shell mode) OR ship_mode == 'agent'.
        ship_mode = str(policy.get("ship_mode") or "shell").strip().lower()
        if ship_mode not in DELIVERY_SHIP_MODES:
            ship_mode = "shell"
        ship_steps = list(policy.get("ship_steps") or [])
        ship_instructions = str(policy.get("ship_instructions") or "").strip()

        if ship_mode == "agent" and ship_instructions:
            result.status = "shipping"
            self._persist(result)
            is_destructive, matched = _scan_forbidden([ship_instructions], extra_patterns=extra_forbid)
            if matched:
                return self._escalate(
                    result,
                    policy,
                    status="aborted" if is_destructive else "needs_human",
                    decision="abort" if is_destructive else "ask_human",
                    summary="Forbidden action detected in agent ship_instructions.",
                    reasons=["forbidden_action_detected"],
                    project_path=repo,
                )
            if "ship_agent" not in result.completed_steps:
                ship_runners = select_judge_runners(
                    primary_runner="",
                    judge_slot=str(policy.get("judge_slot") or DEFAULT_DELIVERY_JUDGE_SLOT),
                    available=available_runners,
                    dual=False,
                )
                ship_runner = ship_runners[0] if ship_runners else "agy"
                if self.invoke_ship_agent_fn is not None:
                    try:
                        agent_raw = self.invoke_ship_agent_fn(ship_runner, ship_instructions, work)
                        if isinstance(agent_raw, dict):
                            agent_ok = bool(agent_raw.get("ok", agent_raw.get("returncode", 1) == 0))
                            agent_out = str(agent_raw.get("output") or agent_raw.get("stdout") or agent_raw.get("error") or "")
                        elif hasattr(agent_raw, "returncode"):
                            agent_ok = int(getattr(agent_raw, "returncode", 1)) == 0
                            agent_out = str(getattr(agent_raw, "stdout", "") or getattr(agent_raw, "stderr", "") or "")
                        elif isinstance(agent_raw, bool):
                            agent_ok = agent_raw
                            agent_out = ""
                        else:
                            agent_ok = True
                            agent_out = str(agent_raw or "")
                    except Exception as exc:
                        agent_ok = False
                        agent_out = str(exc)
                else:
                    agent_ok, agent_out = _invoke_headless_cli(
                        ship_runner,
                        ship_instructions,
                        work,
                        readonly=False,
                        timeout_secs=_SHIP_AGENT_TIMEOUT_SECS,
                    )
                if not agent_ok:
                    rb = self._run_rollback(result, policy, work)
                    suffix = f" ({rb})" if rb else ""
                    return self._escalate(
                        result,
                        policy,
                        status="failed",
                        decision=None,
                        summary=f"Ship agent ({ship_runner}) failed: {agent_out[-500:]}{suffix}",
                        reasons=["ship_agent_failed"],
                        project_path=repo,
                    )
                self._mark_step(result, "ship_agent", {"runner": ship_runner, "output_tail": agent_out[-500:]})

        elif ship_steps:
            result.status = "shipping"
            self._persist(result)
            for idx, cmd in enumerate(ship_steps):
                step_key = f"ship_step:{idx}"
                if step_key in result.completed_steps:
                    continue
                is_destructive, matched = _scan_forbidden([cmd], extra_patterns=extra_forbid)
                if matched:
                    return self._escalate(
                        result,
                        policy,
                        status="aborted" if is_destructive else "needs_human",
                        decision="abort" if is_destructive else "ask_human",
                        summary=f"Forbidden action detected in ship step #{idx}: {cmd}",
                        reasons=["forbidden_action_detected"],
                        project_path=repo,
                    )
                proc = self._cmd(["/bin/sh", "-c", cmd], cwd=work, timeout=_SHELL_STEP_TIMEOUT_SECS)
                if proc.returncode != 0:
                    err = (proc.stderr or proc.stdout or f"exited {proc.returncode}").strip()
                    rb = self._run_rollback(result, policy, work)
                    suffix = f" ({rb})" if rb else ""
                    return self._escalate(
                        result,
                        policy,
                        status="failed",
                        decision=None,
                        summary=f"Ship step #{idx} failed ({cmd}): {err[-500:]}{suffix}",
                        reasons=["ship_step_failed"],
                        project_path=repo,
                    )
                self._mark_step(
                    result,
                    step_key,
                    {"command": cmd, "returncode": proc.returncode, "output_tail": (proc.stdout or "")[-300:]},
                )

        # 8. Post-ship verification (with automatic rollback on failure).
        post_verify = list(policy.get("post_ship_verify") or [])
        if post_verify:
            result.status = "post_verifying"
            self._persist(result)
            for idx, cmd in enumerate(post_verify):
                step_key = f"post_ship_verify:{idx}"
                if step_key in result.completed_steps:
                    continue
                proc = self._cmd(["/bin/sh", "-c", cmd], cwd=work, timeout=_SHELL_STEP_TIMEOUT_SECS)
                if proc.returncode != 0:
                    err = (proc.stderr or proc.stdout or f"exited {proc.returncode}").strip()
                    rb = self._run_rollback(result, policy, work)
                    suffix = f" ({rb})" if rb else ""
                    return self._escalate(
                        result,
                        policy,
                        status="failed",
                        decision=None,
                        summary=f"Post-ship verification #{idx} failed ({cmd}): {err[-500:]}{suffix}",
                        reasons=["post_ship_verify_failed"],
                        project_path=repo,
                    )
                self._mark_step(
                    result,
                    step_key,
                    {"command": cmd, "returncode": proc.returncode, "output_tail": (proc.stdout or "")[-300:]},
                )

        # 9. Finalize delivered state.
        result.status = "delivered"
        result.ok = True
        if not result.decision:
            result.decision = "ship"
        parts = [f"Delivered ({result.target})"]
        if result.branch:
            parts.append(f"branch={result.branch}")
        if result.commit_sha:
            parts.append(f"sha={result.commit_sha[:12]}")
        if result.pr_url:
            parts.append(f"pr={result.pr_url}")
        result.summary = " ".join(parts)

        if policy.get("notify_on_delivered", False):
            self._notify_inbox(result, policy, project_path=repo)

        self._emit(
            "delivery.shipped",
            result,
            target=result.target,
            branch=result.branch,
            target_branch=result.target_branch,
            commit_sha=result.commit_sha,
            pr_url=result.pr_url,
            completed_steps=list(result.completed_steps),
        )
        self._persist(result)
        return result


def deliver_run(
    spec: ExecutionSpec,
    *,
    repo_path: str,
    **kwargs: Any,
) -> DeliveryResult:
    """Convenience entrypoint for one-shot or resumed run delivery."""
    engine = DeliveryEngine(
        ledger=kwargs.pop("ledger", None),
        emitter=kwargs.pop("emitter", None),
        run_cmd=kwargs.pop("run_cmd", None),
        invoke_judge_fn=kwargs.pop("invoke_judge_fn", None),
        invoke_ship_agent_fn=kwargs.pop("invoke_ship_agent_fn", None),
        send_inbox_fn=kwargs.pop("send_inbox_fn", None),
        config=kwargs.pop("config", None),
    )
    return engine.deliver(spec, repo_path=repo_path, **kwargs)
