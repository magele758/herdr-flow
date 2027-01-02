"""One-click execution retrospective analytics and automated AGY review/self-repair.

Stdlib-only Python 3.10+ module bundled into single-file ~/.local/bin/hflow.
"""

from __future__ import annotations

from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import sqlite3
import subprocess
import sys
import tempfile
from typing import Any
import uuid

from . import model_stack, qa_closeout, selftest, v1_driver, worktree_gc
from .contracts import (
    ENV_HFLOW_ACTOR,
    ENV_HFLOW_ATTEMPT_ID,
    ENV_HFLOW_REVIEW_WORKER,
    ENV_HFLOW_ROLE,
    ENV_HFLOW_RUN_ID,
    ENV_HFLOW_TASK_ID,
    ENV_HFLOW_WORKER,
    load_user_config,
)
from .ledger import Ledger
from .resources import ResourceManager

DEFAULT_RETRO_RUNNER = "agy"
DEFAULT_RETRO_DAYS = 7
DEFAULT_RETRO_LIMIT = 200
STALLED_RUN_MINUTES = 30

_SUCCESS_RUN_STATUSES = frozenset({"completed", "awaiting_closeout"})
_FAILED_RUN_STATUSES = frozenset({"failed"})
_NON_TERMINAL_OR_CANCELLED = frozenset({"cancelled", "running", "planned", "preflight"})
_EXCLUDED_CANCEL_REASONS = ("stopped_by_operator", "speculative_repair_lost")
_SUCCESS_ATTEMPT_STATUSES = frozenset({
    "completed",
    "succeeded",
    "done",
    "delivered",
    "verified",
    "accepted",
    "integrated",
    "ready",
})
_FAILED_ATTEMPT_STATUSES = frozenset({"failed", "error", "timeout", "cancelled", "blocked"})
_MAX_CLUSTERS = 15
_MAX_SAMPLES_PER_CLUSTER = 10
_SQLITE_IN_CHUNK = 400


# ---------------------------------------------------------------------------
# Deterministic failure classification & heuristic diagnosis
# ---------------------------------------------------------------------------

_HEURISTIC_RULES: tuple[tuple[str, re.Pattern[str], str], ...] = (
    (
        "idle_send_rejected",
        re.compile(
            r"hc\s+send\s+--if\s+idle|idle[- ]send|not\s+idle|terminal\s+is\s+busy|"
            r"refused\s+to\s+send|send\s+rejected|could\s+not\s+dispatch\s+a\s+qa\s+fix|"
            r"\bIDLE_NO_READY\b|idle\s+without\s+ready|hc\s+done\s+without\s+ready|"
            r"status\s+is\s+done.*send|cannot\s+send\s+while",
            re.IGNORECASE,
        ),
        (
            "Terminal rejected `hc send --if idle` or sat idle without signalling ready; "
            "inspect `executor.py` (`send_message`/`send_fix`), `comms.py`, and `v1_driver.py` "
            "idle-nudge/screen activity detection."
        ),
    ),
    (
        "sandbox_readonly_tmp",
        re.compile(
            r"read[- ]?only\s+file\s*system|\bEROFS\b|"
            r"(?:permission\s+denied|operation\s+not\s+permitted)[^\n]{0,120}(?:/tmp|/var/folders|tmpdir|temp|sandbox)|"
            r"(?:/tmp|/var/folders|tmpdir|temp|sandbox)[^\n]{0,120}(?:read[- ]?only|permission\s+denied|operation\s+not\s+permitted)|"
            r"mkdtemp[^\n]{0,80}(?:read[- ]?only|denied|not\s+permitted)|"
            r"cannot\s+create\s+temp",
            re.IGNORECASE,
        ),
        (
            "Read-only sandbox or restricted temp directory blocked file creation; "
            "check `TMPDIR`/`tempfile` handling and `--sandbox` flags in `resources.py` and `executor.py`."
        ),
    ),
    (
        "cli_flag_error",
        re.compile(
            r"\b(?:unknown|unrecognized|invalid)\s+(?:option|flag|argument)s?\b|"
            r"unexpected\s+argument|option\s+[^\n]{1,40}\s+requires\s+an\s+argument|"
            r"flag\s+provided\s+but\s+not\s+defined|additionalDirectories\s+is\s+not\s+supported|"
            r"--help\s+is\s+missing|plan\s+model\s+not\s+specified|subcommand[s]?\s+missing|"
            r"\bcli_flag_drift\b|\bcli_compat\b",
            re.IGNORECASE,
        ),
        (
            "CLI flag or argument drift detected; inspect `resources.py` (`_headless_options`/"
            "`build_headless_cmd`) and `v1_driver.py` launch flags, then run `hflow selftest --tier l2`."
        ),
    ),
    (
        "out_of_scope",
        re.compile(
            r"\bout[- ]of[- ]scope\b|outside\s+(?:allowed|declared|the\s+repository|the\s+attempt\s+workspace)|"
            r"allowed_paths|write\s+scope|scope\s+violation|forbidden\s+path|"
            r"modified\s+disallowed|越界|超出[^\n]{0,16}范围",
            re.IGNORECASE,
        ),
        (
            "Worker touched paths outside declared `allowed_paths` / write scope; "
            "verify shard path boundaries, isolation mode (`worktree` vs `shared`), and `memory.py` scope checks."
        ),
    ),
    (
        "auth_or_quota",
        re.compile(
            r"authentication\s+(?:required|failed)|(?:auth|login)\s+failed|not\s+logged\s+in|"
            r"session\s+(?:has\s+)?expired|choose\s+a\s+sign[- ]in\s+method|\bsign_in_unrenewed\b|"
            r"unauthorized|\b401\b|\b403\b|\b429\b|no\s+api\s+key\s+found|invalid\s+api\s+key|"
            r"rate[\s_-]+limit|quota\s+exceeded|too\s+many\s+requests|credit\s+balance\s+is\s+too\s+low|"
            r"hit\s+your\s+(?:[\w-]+\s+)?usage\s+limit|reached\s+your\s+(?:[\w-]+\s+)?usage\s+limit|"
            r"\busage\s+limit\b(?!\s*:\s*only\s+\d+%\s+left)(?!\s+(?:remaining|left))|"
            r"\bquota_exhausted\b|\binsufficient_quota\b|\bresource_exhausted\b",
            re.IGNORECASE,
        ),
        (
            "Runner authentication, API key, or quota limit failed; "
            "renew CLI login or rotate runner pool via `hflow doctor` and `hflow models doctor`."
        ),
    ),
    (
        "model_not_found",
        re.compile(
            r"(?:invalid|unknown|unsupported|retired)\s+model\b|"
            r"model\s+['\"`]?[\w./:@<>-]+['\"`]?\s+(?:not\s+found|is\s+not\s+available|does\s+not\s+exist|retired)|"
            r"--list-models\s+does\s+not\s+contain",
            re.IGNORECASE,
        ),
        (
            "Configured model is unavailable or retired; run `hflow models refresh` or `hflow evolve apply` "
            "to refresh the catalog and adapt slots."
        ),
    ),
    (
        "host_remote_infra",
        re.compile(
            r"\ufffd[^\n]{0,80}Prepare\s+remote\s+worktree:|"
            r"Prepare\s+remote\s+worktree:[^\n]{0,80}\ufffd|"
            r"Prepare\s+remote\s+worktree:|"
            r"\bremote_env_error\b|"
            r"ssh:\s*connect\s+to\s+host|"
            r"remote\s+worktree[^\n]{0,60}(?:failed|error)",
            re.IGNORECASE,
        ),
        (
            "Remote host connectivity, SSH, or remote worktree preparation failed; "
            "verify node health, SSH/WSL2 connectivity, and locale/encoding via `hflow nodes` and `hflow compute doctor`."
        ),
    ),
    (
        "timeout_or_stall",
        re.compile(
            r"\bstalled\b|run\s+stalled|\btimed?\s*out\b|\btimeout\b|\bprobe_timeout\b|"
            r"\bcompaction_stall\b|compacting\s+(?:conversation|context)|context\s+compact|"
            r"deadline\s+exceeded|no\s+activity|\bhung\b|\bSIGTERM\b",
            re.IGNORECASE,
        ),
        (
            "Run or worker timed out or stalled in `running` state; inspect compaction/idle screen "
            "detection in `v1_driver.py`, worker timeouts, and orphaned Herdr terminals (`hc ls`)."
        ),
    ),
    (
        "startup_fatal",
        re.compile(
            r"session\s+creation\s+failed|command\s+not\s+found|executable\s+not\s+found|"
            r"EACCES:\s*permission\s+denied|operation\s+not\s+permitted",
            re.IGNORECASE,
        ),
        (
            "Runner binary failed at startup; verify binary installation, permissions, and environment "
            "via `hflow selftest --tier l2`."
        ),
    ),
)

_FALLBACK_HINTS: dict[str, str] = {
    "verify_failed": (
        "Verification command failed; inspect the failing test output tail and archived worker logs "
        "to distinguish flaky environment state from code regressions."
    ),
    "audit_defect": (
        "Independent auditor reported unresolved defects; review defect descriptions and archived logs "
        "for recurring specification or edge-case gaps."
    ),
    "repeated_qa_error": (
        "The same QA error repeated across rounds; consider strengthening briefings, switching runner "
        "family, or escalating formation earlier."
    ),
    "unknown": (
        "Inspect the redacted excerpt and archived worker logs, or run `hflow retro --review` "
        "for automated root-cause analysis."
    ),
}

_HEURISTIC_CATEGORIES = frozenset(c for c, _, _ in _HEURISTIC_RULES)
_FALLBACK_SPECIFIC_CATEGORIES = frozenset({"verify_failed", "audit_defect", "repeated_qa_error"})

_DOMAIN_BY_CATEGORY: dict[str, str] = {
    "auth_or_quota": "external_quota_auth",
    "model_not_found": "external_quota_auth",
    "model_retirement": "external_quota_auth",
    "model_drift": "external_quota_auth",
    "sign_in_unrenewed": "external_quota_auth",
    "quota_exhausted": "external_quota_auth",
    "host_remote_infra": "host_remote_infra",
    "remote_env_error": "host_remote_infra",
    "remote_worktree_error": "host_remote_infra",
    "startup_fatal": "host_remote_infra",
    "idle_send_rejected": "orchestrator_defect",
    "cli_flag_error": "orchestrator_defect",
    "cli_flag_deprecation": "orchestrator_defect",
    "sandbox_readonly_tmp": "orchestrator_defect",
    "sandbox_isolation": "orchestrator_defect",
    "timeout_or_stall": "orchestrator_defect",
    "compaction_stall": "orchestrator_defect",
    "probe_timeout": "orchestrator_defect",
    "verify_failed": "task_process_defect",
    "audit_defect": "task_process_defect",
    "repeated_qa_error": "task_process_defect",
    "out_of_scope": "task_process_defect",
    "unknown": "task_process_defect",
}

_TUI_INVISIBLE_RE = re.compile(r"[\u200b-\u200d\ufeff\u2060]+")
_TUI_GLYPHS_RE = re.compile(r"[\u2800-\u28ff\u2500-\u257f\u2580-\u259f❯›▸▹▶➤➜➔λ]+")
_TUI_CHROME_PHRASES_RE = re.compile(
    r"(?:"
    r"\(?\s*press\s+esc\s+to\s+(?:stop|cancel|interrupt)\s*\)?"
    r"|\(?\s*esc\s+to\s+(?:stop|cancel|interrupt)\s*\)?"
    r"|\(?\s*ctrl\s*\+\s*[cx]\s+to\s+(?:stop|cancel|exit|interrupt)\s*\)?"
    r"|\(?\s*shift\s*\+\s*tab\s+to\s+cycle\s*\)?"
    r"|add\s+a\s+follow[- ]?up"
    r"|(?:·|\|)?\s*\d+\s+subagents?(?:\s+running)?"
    r"|(?:·|\|)?\s*\d+(?:\.\d+)?[kKmM]?\s+tokens?"
    r")",
    re.IGNORECASE,
)
_TUI_STANDALONE_LINE_RE = re.compile(
    r"^(?:auto\s+mode|plan\s+mode|bypass\s+permissions\s+on|"
    r"(?:thinking|working|generating|running)(?:\.{1,3}|…)?)"
    r"(?:\s*\(\s*\))?$",
    re.IGNORECASE,
)
_TUI_SEP_ONLY_RE = re.compile(r"^[·|•\s]+$")


def _classify_domain(category: str) -> str:
    return _DOMAIN_BY_CATEGORY.get((category or "").strip().lower(), "task_process_defect")


def _category_specificity(category: str) -> int:
    cat = (category or "").strip().lower()
    if not cat or cat == "unknown":
        return 0
    if cat in _FALLBACK_SPECIFIC_CATEGORIES:
        return 1
    if cat in _HEURISTIC_CATEGORIES:
        return 3
    return 2


def _is_excluded_cancel_reason(status: str, error: str, failure_domain: str = "") -> bool:
    st_l = (status or "").strip().lower()
    err_l = (error or "").strip().lower()
    dom_l = (failure_domain or "").strip().lower()
    if st_l:
        if err_l in _EXCLUDED_CANCEL_REASONS:
            return True
        if st_l == "cancelled" and any(reason in err_l for reason in _EXCLUDED_CANCEL_REASONS):
            return True
        return False
    return (dom_l in _EXCLUDED_CANCEL_REASONS) or (err_l in _EXCLUDED_CANCEL_REASONS)


def _strip_tui_chrome(text: str) -> str:
    """Remove ANSI sequences, TUI chrome glyphs/footers, and blank lines from terminal output."""
    if not text:
        return ""
    out = str(text)
    ansi_re = getattr(selftest, "_ANSI_FULL_RE", None)
    if ansi_re is not None:
        out = ansi_re.sub("", out)
    out = v1_driver.strip_ansi(out)
    out = out.replace("\r\n", "\n").replace("\r", "\n")
    out = _TUI_INVISIBLE_RE.sub("", out)
    out = _TUI_GLYPHS_RE.sub(" ", out)
    out = _TUI_CHROME_PHRASES_RE.sub(" ", out)
    kept: list[str] = []
    for raw_ln in out.splitlines():
        ln = " ".join(raw_ln.split())
        if not ln:
            continue
        if _TUI_SEP_ONLY_RE.match(ln):
            continue
        if _TUI_STANDALONE_LINE_RE.match(ln.strip("·|•-–—* ")):
            continue
        kept.append(ln)
    return "\n".join(kept)


def _redact_home_prefix(path_str: str) -> str:
    """Replace local user home prefix with '~' for human-facing reports/prompts."""
    text = str(path_str or "")
    if not text:
        return ""
    homes_set: set[str] = set()
    env_home = os.environ.get("HOME", "").strip()
    if env_home:
        homes_set.add(env_home)
        try:
            homes_set.add(str(Path(env_home).resolve()))
        except OSError:
            pass
    try:
        p_home = Path.home()
        homes_set.add(str(p_home))
        try:
            homes_set.add(str(p_home.resolve()))
        except OSError:
            pass
    except (RuntimeError, OSError):
        pass
    homes = sorted(
        {h.rstrip("/\\") for h in homes_set if h.rstrip("/\\") and h.rstrip("/\\") != "/"},
        key=len,
        reverse=True,
    )
    for home in homes:
        if text == home:
            return "~"
        if text.startswith(home + "/") or text.startswith(home + os.sep):
            return "~" + text[len(home):]
    if os.path.isabs(text):
        try:
            resolved_text = str(Path(text).resolve())
        except OSError:
            resolved_text = ""
        if resolved_text:
            for home in homes:
                if resolved_text == home:
                    return "~"
                if resolved_text.startswith(home + "/") or resolved_text.startswith(home + os.sep):
                    return "~" + resolved_text[len(home):]
    return text


# ---------------------------------------------------------------------------
# Generic helpers
# ---------------------------------------------------------------------------


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        newline="\n",
        dir=path.parent,
        prefix=f".{path.name}.",
        delete=False,
    ) as stream:
        staged = Path(stream.name)
        try:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            staged.unlink(missing_ok=True)
            raise
    try:
        os.replace(staged, path)
    except OSError:
        staged.unlink(missing_ok=True)
        raise


def _parse_iso_ts(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value) if math.isfinite(float(value)) else None
    text = str(value).strip()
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


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 2)
    pos = (len(ordered) - 1) * (pct / 100.0)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return round(ordered[lo], 2)
    frac = pos - lo
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * frac, 2)


def _norm_path_variants(raw: str) -> tuple[str, str]:
    text = (raw or "").strip()
    if not text:
        return "", ""
    expanded = os.path.expanduser(text)
    normalized = os.path.normpath(expanded)
    try:
        resolved = str(Path(expanded).resolve())
    except OSError:
        resolved = normalized
    return normalized, resolved


def _repo_matches(row_repo: str, repo_filter: str) -> bool:
    if not repo_filter:
        return True
    f_norm, f_res = _norm_path_variants(repo_filter)
    r_norm, r_res = _norm_path_variants(row_repo)
    f_raw = repo_filter.strip()
    r_raw = (row_repo or "").strip()
    if not r_raw:
        return False
    for flt in {f_raw, f_norm, f_res}:
        if not flt:
            continue
        for cand in {r_raw, r_norm, r_res}:
            if cand and (flt == cand or flt in cand):
                return True
    return False


def _safe_json_loads(raw: Any, default: Any) -> Any:
    if isinstance(raw, (dict, list)):
        return raw
    if not isinstance(raw, str) or not raw.strip():
        return default
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, type(default)) else default
    except ValueError:
        return default


def _open_readonly_db(ledger: Ledger) -> sqlite3.Connection:
    connect = getattr(ledger, "_connect", None)
    if callable(connect):
        db = connect()
    else:
        db = sqlite3.connect(Path(ledger.db_path), timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA query_only = ON")
    except sqlite3.Error:
        pass
    return db


def _existing_tables(db: sqlite3.Connection) -> set[str]:
    rows = db.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    return {str(row[0]) for row in rows}


def _query_in_chunks(
    db: sqlite3.Connection,
    sql_template: str,
    values: list[str],
) -> list[sqlite3.Row]:
    if not values:
        return []
    out: list[sqlite3.Row] = []
    for idx in range(0, len(values), _SQLITE_IN_CHUNK):
        chunk = values[idx : idx + _SQLITE_IN_CHUNK]
        placeholders = ", ".join("?" for _ in chunk)
        out.extend(db.execute(sql_template.format(placeholders=placeholders), tuple(chunk)).fetchall())
    return out


def _classify_failure(
    raw_text: str,
    *,
    hint_category: str = "",
    source: str = "",
) -> tuple[str, str, str, str]:
    """Return `(category, fingerprint, redacted_excerpt, heuristic_hint)`."""
    stripped = _strip_tui_chrome(raw_text or "")
    if not stripped:
        return "", "", "", ""
    redacted = selftest.redact_incident_text(stripped)
    category = ""
    hint = ""
    for cat, pattern, diag in _HEURISTIC_RULES:
        if pattern.search(stripped) or pattern.search(redacted):
            category = cat
            hint = diag
            break
    if not category:
        if sum(1 for ch in stripped if ch.isalnum()) < 12:
            return "", "", "", ""
        hc = (hint_category or "").strip().lower()
        if hc == "cli_flag_drift":
            category = "cli_flag_error"
            hint = next(h for c, _, h in _HEURISTIC_RULES if c == "cli_flag_error")
        elif hc in ("compaction_stall", "probe_timeout"):
            category = "timeout_or_stall"
            hint = next(h for c, _, h in _HEURISTIC_RULES if c == "timeout_or_stall")
        elif hc in ("remote_env_error", "host_remote_infra", "remote_worktree_error"):
            category = "host_remote_infra"
            hint = next(h for c, _, h in _HEURISTIC_RULES if c == "host_remote_infra")
        elif hc in _HEURISTIC_CATEGORIES:
            category = hc
            hint = next(h for c, _, h in _HEURISTIC_RULES if c == hc)
        elif hc and hc != "unknown":
            category = hc
            hint = _FALLBACK_HINTS.get(hc, _FALLBACK_HINTS["unknown"])
        elif source == "verify_result":
            category = "verify_failed"
            hint = _FALLBACK_HINTS["verify_failed"]
        elif source == "verdict":
            category = "audit_defect"
            hint = _FALLBACK_HINTS["audit_defect"]
        else:
            category = "unknown"
            hint = _FALLBACK_HINTS["unknown"]

    fp_input = re.sub(r"\ufffd+", " ", redacted).strip()
    base_fp = qa_closeout.compute_error_fingerprint(fp_input or source or "empty")
    fingerprint = hashlib.sha256(base_fp.encode("utf-8")).hexdigest()[:16]
    return category, fingerprint, redacted, hint


def _discover_run_logs(ledger: Ledger, run_id: str) -> list[str]:
    rid = (run_id or "").strip()
    if not rid or rid in (".", "..") or any(ch in rid for ch in ("/", "\\", "\x00")):
        return []
    roots: list[Path] = []
    runs_root = getattr(ledger, "runs_root", None)
    if runs_root is not None:
        roots.append(Path(runs_root))
    default_runs = Path(ledger.db_path).parent / "runs"
    if default_runs not in roots:
        roots.append(default_runs)
    found: list[str] = []
    seen: set[str] = set()
    for root in roots:
        logs_dir = root / rid / "logs"
        if not logs_dir.is_dir():
            continue
        try:
            entries = sorted(logs_dir.glob("*.log"))
        except OSError:
            continue
        for entry in entries:
            if entry.is_file():
                s = str(entry)
                if s not in seen:
                    seen.add(s)
                    found.append(s)
    return found


def _query_live_hf_terminals() -> list[dict[str, Any]]:
    try:
        proc = subprocess.run(
            [v1_driver.hc_bin(), "ls", "--json"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    if proc.returncode != 0 or not (proc.stdout or "").strip():
        return []
    try:
        payload = json.loads(proc.stdout)
    except ValueError:
        return []
    rows = payload.get("terminals") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        return []
    live: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        ident_fields = (
            str(row.get("name") or ""),
            str(row.get("id") or ""),
            str(row.get("terminal_id") or ""),
            str(row.get("address") or ""),
        )
        if not any(val.lower().startswith("hf-") for val in ident_fields if val):
            continue
        raw_status = row.get("status")
        if isinstance(raw_status, dict):
            status_str = str(raw_status.get("state") or raw_status.get("status") or "unknown")
        else:
            status_str = str(raw_status or row.get("state") or "unknown")
        live.append({
            "id": str(row.get("id") or row.get("terminal_id") or row.get("address") or ""),
            "name": str(row.get("name") or ""),
            "status": status_str,
            "state": str(row.get("state") or status_str),
        })
    return live


def _format_duration(secs: float) -> str:
    if secs <= 0:
        return "0s"
    if secs < 60:
        return f"{secs:.1f}s"
    mins, rem = divmod(secs, 60.0)
    if mins < 60:
        return f"{int(mins)}m{rem:04.1f}s"
    hours, mins = divmod(int(mins), 60)
    return f"{hours}h{mins:02d}m"


def _md_cell(value: Any) -> str:
    text = str(value if value is not None else "")
    return text.replace("|", "\\|").replace("\r", " ").replace("\n", " ").strip()


def _short_error_label(text: str) -> str:
    stripped = _strip_tui_chrome(text or "")
    cleaned = selftest.redact_incident_text(stripped)
    if not cleaned:
        return ""
    saw_traceback = False
    candidates: list[str] = []
    for raw_ln in cleaned.splitlines():
        ln = raw_ln.strip()
        if not ln or len(ln) <= 1:
            continue
        if re.match(r"^E\s+\S", ln):
            ln = re.sub(r"^E\s+", "", ln).strip()
        if ln.lower() == "traceback (most recent call last):":
            saw_traceback = True
            continue
        if len(ln) <= 1 or sum(1 for ch in ln if ch.isalnum()) < 2:
            continue
        candidates.append(ln)
    if not candidates:
        return ""
    if saw_traceback:
        non_file = [ln for ln in candidates if not ln.startswith("File ")]
        chosen = non_file[-1] if non_file else candidates[0]
    else:
        chosen = candidates[0]
    return chosen[:96]


def _is_audit_completed_with_defects(
    rec: dict[str, Any],
    run_verdicts: list[dict[str, Any]],
    run_attempts: list[dict[str, Any]],
) -> bool:
    """Return True when an audit run completed cleanly and legitimately returned a 'fail' verdict."""
    if str(rec.get("_formation") or "").strip().lower() != "audit":
        return False
    if str(rec.get("status") or "").strip().lower() != "failed":
        return False
    summary = rec.get("_summary")
    if not isinstance(summary, dict):
        summary = _safe_json_loads(rec.get("summary"), {})
    if summary.get("execution_ok") is False:
        return False
    if bool(summary.get("reason")):
        return False
    if str(summary.get("failure_domain") or "").strip().lower() == "remote_env_error":
        return False
    audit_obj = summary.get("audit")
    non_excl = [
        a
        for a in run_attempts
        if not _is_excluded_cancel_reason(str(a.get("status") or ""), str(a.get("error") or ""))
    ]
    matched_audit_att: dict[str, Any] | None = None
    if isinstance(audit_obj, dict):
        audit_att_id = str(audit_obj.get("attempt_id") or "").strip()
        if audit_att_id:
            for att in non_excl:
                if str(att.get("attempt_id") or "").strip() == audit_att_id:
                    matched_audit_att = att
                    break
    if matched_audit_att is not None:
        st = str(matched_audit_att.get("status") or "").strip().lower()
        err = str(matched_audit_att.get("error") or "").strip()
        if st in ("failed", "error", "timeout") or bool(err):
            return False
    elif non_excl:
        has_succeeded = any(
            (str(a.get("status") or "").strip().lower() in _SUCCESS_ATTEMPT_STATUSES)
            and not str(a.get("error") or "").strip()
            for a in non_excl
        )
        if not has_succeeded:
            return False
    if summary.get("execution_ok") is True and str(summary.get("verdict") or "").strip().lower() == "fail":
        return True
    if isinstance(audit_obj, dict):
        dec = str(audit_obj.get("decision") or "").strip().lower()
        return dec == "fail"
    if run_verdicts:
        parsed_verdicts: list[dict[str, Any]] = []
        for v in run_verdicts:
            if not isinstance(v, dict):
                continue
            if "data" in v and "decision" not in v and "passed" not in v:
                vd = _safe_json_loads(v.get("data"), {})
                if isinstance(vd, dict):
                    parsed_verdicts.append(vd)
            else:
                parsed_verdicts.append(v)
        if parsed_verdicts:
            decisions = [
                str(v.get("decision") or ("pass" if v.get("passed") else "fail")).strip().lower()
                for v in parsed_verdicts
            ]
            return ("fail" in decisions) and ("inconclusive" not in decisions)
    return False


# ---------------------------------------------------------------------------
# 1. Core analytics: collect_retro_report
# ---------------------------------------------------------------------------


def collect_retro_report(
    ledger: Ledger,
    *,
    days: int = DEFAULT_RETRO_DAYS,
    limit: int = DEFAULT_RETRO_LIMIT,
    run_id: str = "",
    repo_path: str = "",
    formation: str = "",
    include_live: bool = True,
) -> dict[str, Any]:
    """Analyze ledger.db + archived worker logs and return structured retro metrics."""
    now_dt = datetime.now(timezone.utc)
    now_ts = now_dt.timestamp()
    generated_at = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    retro_id = f"retro-{now_dt.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"

    run_id_filter = (run_id or "").strip()
    repo_filter = (repo_path or "").strip()
    formation_filter = (formation or "").strip().lower()
    use_days_window = (not run_id_filter) and (days > 0)
    cutoff_ts = now_ts - float(days) * 86400.0 if use_days_window else None
    stalled_cutoff_ts = now_ts - float(STALLED_RUN_MINUTES) * 60.0

    selected_runs: list[dict[str, Any]] = []
    attempts_rows: list[dict[str, Any]] = []
    events_rows: list[dict[str, Any]] = []
    verdicts_rows: list[dict[str, Any]] = []
    verify_rows: list[dict[str, Any]] = []
    incidents_rows: list[dict[str, Any]] = []
    background_incidents_rows: list[dict[str, Any]] = []
    open_incidents_rows: list[dict[str, Any]] = []
    run_telemetry_rows: list[dict[str, Any]] = []
    window_telemetry_rows: list[dict[str, Any]] = []
    health_rows: list[dict[str, Any]] = []

    with closing(_open_readonly_db(ledger)) as db:
        tables = _existing_tables(db)

        if "runs" in tables:
            if run_id_filter:
                raw_runs = db.execute("SELECT * FROM runs WHERE run_id = ?", (run_id_filter,)).fetchall()
            else:
                raw_runs = db.execute("SELECT * FROM runs ORDER BY created_at DESC, rowid DESC").fetchall()

            for row in raw_runs:
                rec = dict(row)
                spec = _safe_json_loads(rec.get("spec"), {})
                summary = _safe_json_loads(rec.get("summary"), {})
                eff_formation = str(
                    rec.get("resolved_mode")
                    or summary.get("formation")
                    or summary.get("mode")
                    or spec.get("formation")
                    or "unknown"
                ).strip() or "unknown"
                rec["_spec"] = spec
                rec["_summary"] = summary
                rec["_formation"] = eff_formation
                rec["_created_ts"] = _parse_iso_ts(rec.get("created_at"))
                rec["_updated_ts"] = _parse_iso_ts(rec.get("updated_at"))

                if cutoff_ts is not None:
                    ref_ts = rec["_created_ts"] if rec["_created_ts"] is not None else rec["_updated_ts"]
                    if ref_ts is not None and ref_ts < cutoff_ts:
                        continue
                if repo_filter and not _repo_matches(str(rec.get("repo_path") or ""), repo_filter):
                    continue
                if formation_filter and eff_formation.lower() != formation_filter:
                    continue

                selected_runs.append(rec)
                if limit and limit > 0 and len(selected_runs) >= limit:
                    break

        run_ids = [str(r["run_id"]) for r in selected_runs]
        run_id_set = set(run_ids)

        if run_ids:
            if "attempts" in tables:
                attempts_rows = [
                    dict(r)
                    for r in _query_in_chunks(
                        db, "SELECT * FROM attempts WHERE run_id IN ({placeholders}) ORDER BY rowid", run_ids
                    )
                ]
            if "events" in tables:
                events_rows = [
                    dict(r)
                    for r in _query_in_chunks(
                        db, "SELECT * FROM events WHERE run_id IN ({placeholders}) ORDER BY run_id, seq", run_ids
                    )
                ]
            if "verdicts" in tables:
                verdicts_rows = [
                    dict(r)
                    for r in _query_in_chunks(
                        db, "SELECT * FROM verdicts WHERE run_id IN ({placeholders}) ORDER BY rowid", run_ids
                    )
                ]
            if "verify_results" in tables:
                verify_rows = [
                    dict(r)
                    for r in _query_in_chunks(
                        db, "SELECT * FROM verify_results WHERE run_id IN ({placeholders}) ORDER BY rowid", run_ids
                    )
                ]

        if "incidents" in tables:
            all_inc = [dict(r) for r in db.execute("SELECT * FROM incidents ORDER BY last_seen_at DESC, count DESC").fetchall()]
            for inc in all_inc:
                inc_rid = str(inc.get("run_id") or "").strip()
                inc_form = str(inc.get("formation") or "").strip().lower()
                inc_ts = _parse_iso_ts(inc.get("last_seen_at")) or _parse_iso_ts(inc.get("first_seen_at"))
                if inc.get("status") == "open":
                    if not run_id_filter or inc_rid == run_id_filter:
                        open_incidents_rows.append(inc)
                if not inc_rid:
                    in_window = cutoff_ts is None or inc_ts is None or inc_ts >= cutoff_ts
                    if (
                        not run_id_filter
                        and not repo_filter
                        and in_window
                        and ((not formation_filter) or (inc_form == formation_filter))
                    ):
                        background_incidents_rows.append(inc)
                    continue
                if run_id_filter:
                    if inc_rid == run_id_filter:
                        incidents_rows.append(inc)
                    continue
                if repo_filter:
                    if inc_rid in run_id_set:
                        incidents_rows.append(inc)
                    continue
                in_runs = inc_rid in run_id_set
                in_window = cutoff_ts is None or inc_ts is None or inc_ts >= cutoff_ts
                form_ok = (not formation_filter) or (inc_form == formation_filter) or in_runs
                if in_runs or (in_window and form_ok):
                    incidents_rows.append(inc)

        if "runner_telemetry" in tables:
            tel_cols = {
                str(r[1])
                for r in db.execute("PRAGMA table_info(runner_telemetry)").fetchall()
            }
            has_run_id_col = "run_id" in tel_cols
            if run_id_filter:
                if has_run_id_col and (
                    (not repo_filter and not formation_filter) or (run_id_filter in run_id_set)
                ):
                    run_telemetry_rows = [
                        dict(r)
                        for r in db.execute(
                            "SELECT * FROM runner_telemetry WHERE run_id = ? ORDER BY recorded_at DESC, id DESC",
                            (run_id_filter,),
                        ).fetchall()
                    ]
                window_telemetry_rows = []
            elif repo_filter:
                if has_run_id_col and run_ids:
                    run_telemetry_rows = [
                        dict(r)
                        for r in _query_in_chunks(
                            db,
                            "SELECT * FROM runner_telemetry WHERE run_id IN ({placeholders}) ORDER BY recorded_at DESC, id DESC",
                            run_ids,
                        )
                    ]
                window_telemetry_rows = []
            else:
                sql = "SELECT * FROM runner_telemetry WHERE 1=1"
                params: list[Any] = []
                if cutoff_ts is not None:
                    sql += " AND recorded_at >= ?"
                    params.append(cutoff_ts)
                if formation_filter:
                    sql += " AND lower(formation) = ?"
                    params.append(formation_filter)
                sql += " ORDER BY recorded_at DESC, id DESC"
                all_tel_rows = [dict(r) for r in db.execute(sql, tuple(params)).fetchall()]
                for r in all_tel_rows:
                    tel_rid = str(r.get("run_id") or "").strip() if has_run_id_col else ""
                    if tel_rid and tel_rid in run_id_set:
                        run_telemetry_rows.append(r)
                    else:
                        window_telemetry_rows.append(r)

        if "runner_health" in tables:
            health_rows = [
                dict(r)
                for r in db.execute("SELECT runner_id, host_id, data FROM runner_health ORDER BY runner_id, host_id").fetchall()
            ]

    # Index events, attempts, verdicts, and formations per run
    run_formation: dict[str, str] = {str(r["run_id"]): str(r["_formation"]) for r in selected_runs}
    attempts_by_id: dict[str, dict[str, Any]] = {str(a["attempt_id"]): a for a in attempts_rows}
    attempts_by_run: dict[str, list[dict[str, Any]]] = {}
    runners_by_run: dict[str, set[str]] = {}
    for att in attempts_rows:
        rid = str(att.get("run_id") or "")
        if rid:
            attempts_by_run.setdefault(rid, []).append(att)
        runner_name = str(att.get("runner") or "").strip()
        if rid and runner_name:
            runners_by_run.setdefault(rid, set()).add(runner_name)

    verdicts_by_run: dict[str, list[dict[str, Any]]] = {}
    for vrow in verdicts_rows:
        rid = str(vrow.get("run_id") or "")
        if rid:
            vdata = _safe_json_loads(vrow.get("data"), {})
            if isinstance(vdata, dict):
                verdicts_by_run.setdefault(rid, []).append(vdata)

    qa_rounds_events_by_run: Counter[str] = Counter()
    esc_triggered_by_run: Counter[str] = Counter()
    esc_qa_by_run: Counter[str] = Counter()
    latest_activity_by_run: dict[str, float] = {}
    for att in attempts_rows:
        rid = str(att.get("run_id") or "")
        for field in ("updated_at", "created_at"):
            ts = _parse_iso_ts(att.get(field))
            if rid and ts is not None and ts > latest_activity_by_run.get(rid, -1.0):
                latest_activity_by_run[rid] = ts
    for ev in events_rows:
        rid = str(ev.get("run_id") or "")
        etype = str(ev.get("type") or "")
        env = _safe_json_loads(ev.get("envelope"), {})
        ev_ts = _parse_iso_ts(env.get("ts") if isinstance(env, dict) else None)
        if rid and etype != "run.created" and ev_ts is not None and ev_ts > latest_activity_by_run.get(rid, -1.0):
            latest_activity_by_run[rid] = ev_ts
        if etype == "qa_round_start":
            qa_rounds_events_by_run[rid] += 1
        elif etype == "escalation.triggered":
            esc_triggered_by_run[rid] += 1
        elif etype == "qa_escalation":
            esc_qa_by_run[rid] += 1

    # Overview & per-formation aggregation
    by_status: Counter[str] = Counter()
    all_run_durations: list[float] = []
    stalled_run_ids: list[str] = []
    audit_defect_run_ids: set[str] = set()
    success_count = 0
    failed_count = 0
    cancelled_count = 0
    terminal_runs = 0
    audit_defects_found_count = 0
    audit_crashed_count = 0

    formation_buckets: dict[str, dict[str, Any]] = {}

    for rec in selected_runs:
        rid = str(rec["run_id"])
        status = str(rec.get("status") or "unknown")
        status_low = status.strip().lower()
        by_status[status] += 1
        form = str(rec["_formation"])
        summary = rec["_summary"]

        c_ts = rec["_created_ts"]
        u_ts = rec["_updated_ts"]
        activity_candidates = [t for t in (u_ts, c_ts, latest_activity_by_run.get(rid)) if t is not None]
        ref_u_ts = max(activity_candidates) if activity_candidates else None
        is_stalled = status_low == "running" and ref_u_ts is not None and ref_u_ts < stalled_cutoff_ts
        if is_stalled:
            stalled_run_ids.append(rid)

        if status_low == "cancelled":
            cancelled_count += 1
        is_terminal = status_low not in _NON_TERMINAL_OR_CANCELLED
        if is_terminal:
            terminal_runs += 1

        is_audit_defects = _is_audit_completed_with_defects(
            rec, verdicts_by_run.get(rid, []), attempts_by_run.get(rid, []),
        )
        is_ok = status_low in _SUCCESS_RUN_STATUSES
        is_failed = status_low in _FAILED_RUN_STATUSES
        if is_audit_defects:
            is_ok = True
            is_failed = False
            audit_defects_found_count += 1
            audit_defect_run_ids.add(rid)
        elif form.lower() == "audit" and is_failed:
            audit_crashed_count += 1

        if is_ok:
            success_count += 1
        elif is_failed:
            failed_count += 1

        dur_secs: float | None = None
        if is_terminal and c_ts is not None and u_ts is not None:
            dur_secs = max(0.0, u_ts - c_ts)
            if dur_secs == 0.0:
                if isinstance(summary.get("duration_secs"), (int, float)) and summary["duration_secs"] > 0:
                    dur_secs = float(summary["duration_secs"])
                elif isinstance(summary.get("duration_ms"), (int, float)) and summary["duration_ms"] > 0:
                    dur_secs = float(summary["duration_ms"]) / 1000.0
            all_run_durations.append(dur_secs)

        qa_summary = summary.get("qa") if isinstance(summary.get("qa"), dict) else {}
        summary_rounds = int(qa_summary.get("round") or 0) if isinstance(qa_summary.get("round"), (int, float)) else 0
        run_qa_rounds = max(qa_rounds_events_by_run.get(rid, 0), summary_rounds)

        summary_escs = len(qa_summary.get("escalations") or []) if isinstance(qa_summary.get("escalations"), list) else 0
        run_escalations = max(
            esc_triggered_by_run.get(rid, 0),
            esc_qa_by_run.get(rid, 0),
            summary_escs,
        )

        bucket = formation_buckets.setdefault(
            form,
            {
                "formation": form,
                "total": 0,
                "terminal": 0,
                "ok": 0,
                "failed": 0,
                "verdict_fail": 0,
                "stalled": 0,
                "other": 0,
                "durations": [],
                "qa_rounds": [],
                "escalations": 0,
            },
        )
        bucket["total"] += 1
        if is_terminal:
            bucket["terminal"] += 1
        if is_audit_defects:
            bucket["verdict_fail"] += 1
        if is_ok:
            bucket["ok"] += 1
        elif is_failed:
            bucket["failed"] += 1
        elif is_stalled:
            bucket["stalled"] += 1
        else:
            bucket["other"] += 1
        if dur_secs is not None:
            bucket["durations"].append(dur_secs)
        bucket["qa_rounds"].append(run_qa_rounds)
        bucket["escalations"] += run_escalations

    total_runs = len(selected_runs)
    overview = {
        "total_runs": total_runs,
        "by_status": dict(sorted(by_status.items())),
        "success_count": success_count,
        "failed_count": failed_count,
        "cancelled_count": cancelled_count,
        "terminal_runs": terminal_runs,
        "stalled_runs": len(stalled_run_ids),
        "success_rate": round(success_count / total_runs, 4) if total_runs > 0 else 0.0,
        "terminal_success_rate": round(success_count / terminal_runs, 4) if terminal_runs > 0 else 0.0,
        "audit_defects_found_count": audit_defects_found_count,
        "audit_crashed_count": audit_crashed_count,
        "duration_p50_secs": _percentile(all_run_durations, 50.0),
        "duration_p90_secs": _percentile(all_run_durations, 90.0),
    }

    by_formation: list[dict[str, Any]] = []
    for bucket in formation_buckets.values():
        total = bucket["total"]
        terminal = bucket["terminal"]
        durs: list[float] = bucket["durations"]
        qas: list[int] = bucket["qa_rounds"]
        by_formation.append({
            "formation": bucket["formation"],
            "total": total,
            "ok": bucket["ok"],
            "failed": bucket["failed"],
            "verdict_fail": bucket["verdict_fail"],
            "stalled": bucket["stalled"],
            "other": bucket["other"],
            "success_rate": round(bucket["ok"] / total, 4) if total > 0 else 0.0,
            "terminal_success_rate": round(bucket["ok"] / terminal, 4) if terminal > 0 else 0.0,
            "avg_duration_secs": round(sum(durs) / len(durs), 2) if durs else 0.0,
            "p90_duration_secs": _percentile(durs, 90.0),
            "avg_qa_rounds": round(sum(qas) / len(qas), 2) if qas else 0.0,
            "escalations": int(bucket["escalations"]),
        })
    by_formation.sort(key=lambda item: (-item["total"], item["formation"]))

    # Runner aggregation combining attempts & run/window runner_telemetry without inflating attempt counts
    runner_acc: dict[str, dict[str, Any]] = {}

    def _runner_entry(name: str) -> dict[str, Any]:
        return runner_acc.setdefault(
            name,
            {
                "att_ok": 0,
                "att_failed": 0,
                "att_other": 0,
                "att_durations": [],
                "run_tel_ok": 0,
                "run_tel_failed": 0,
                "run_tel_durations": [],
                "run_tel_models": {},
                "run_tel_domains": Counter(),
                "win_tel_ok": 0,
                "win_tel_failed": 0,
                "win_tel_durations": [],
                "win_tel_models": {},
                "win_tel_domains": Counter(),
                "errors": Counter(),
            },
        )

    for att in attempts_rows:
        st = str(att.get("status") or "").strip().lower()
        err = str(att.get("error") or "").strip()
        if _is_excluded_cancel_reason(st, err):
            continue
        raw_runner = str(att.get("runner") or "").strip()
        runner_name = selftest._redact_model_id(raw_runner) if raw_runner else "unknown"
        entry = _runner_entry(runner_name)
        if st in _SUCCESS_ATTEMPT_STATUSES and not err:
            entry["att_ok"] += 1
        elif st in _FAILED_ATTEMPT_STATUSES or err:
            entry["att_failed"] += 1
        else:
            entry["att_other"] += 1

        c_ts = _parse_iso_ts(att.get("created_at"))
        u_ts = _parse_iso_ts(att.get("updated_at"))
        if st != "running" and c_ts is not None and u_ts is not None:
            entry["att_durations"].append(max(0.0, u_ts - c_ts))
        if err:
            label = _short_error_label(err)
            if label:
                entry["errors"][label] += 1

    def _accumulate_telemetry(rows: list[dict[str, Any]], *, scoped: bool) -> None:
        ok_key = "run_tel_ok" if scoped else "win_tel_ok"
        fail_key = "run_tel_failed" if scoped else "win_tel_failed"
        dur_key = "run_tel_durations" if scoped else "win_tel_durations"
        models_key = "run_tel_models" if scoped else "win_tel_models"
        domains_key = "run_tel_domains" if scoped else "win_tel_domains"
        for tel in rows:
            ok_flag = bool(tel.get("ok"))
            dom = str(tel.get("failure_domain") or "").strip()
            if not ok_flag and _is_excluded_cancel_reason("", "", dom):
                continue
            raw_runner = str(tel.get("runner_id") or "").strip()
            runner_name = selftest._redact_model_id(raw_runner) if raw_runner else "unknown"
            entry = _runner_entry(runner_name)
            raw_model_id = str(tel.get("model_id") or "").strip()
            model_id = selftest._redact_model_id(raw_model_id) if raw_model_id else ""
            if model_id:
                m_stats = entry[models_key].setdefault(
                    model_id, {"model_id": model_id, "attempts": 0, "ok": 0, "failed": 0},
                )
                m_stats["attempts"] += 1
                if ok_flag:
                    m_stats["ok"] += 1
                else:
                    m_stats["failed"] += 1
            if ok_flag:
                entry[ok_key] += 1
            else:
                entry[fail_key] += 1
                if dom:
                    entry[domains_key][dom] += 1
            dur = tel.get("duration_secs")
            if isinstance(dur, (int, float)) and not isinstance(dur, bool) and dur >= 0:
                entry[dur_key].append(float(dur))

    _accumulate_telemetry(run_telemetry_rows, scoped=True)
    _accumulate_telemetry(window_telemetry_rows, scoped=False)

    allow_window_fallback = (not run_id_filter) and (not repo_filter)
    by_runner: list[dict[str, Any]] = []
    for runner_name, entry in runner_acc.items():
        att_total = entry["att_ok"] + entry["att_failed"] + entry["att_other"]
        run_tel_total = entry["run_tel_ok"] + entry["run_tel_failed"]
        win_tel_total = entry["win_tel_ok"] + entry["win_tel_failed"]
        if att_total > 0:
            ok_cnt = entry["att_ok"]
            fail_cnt = entry["att_failed"]
            total_cnt = att_total
        elif run_tel_total > 0:
            ok_cnt = entry["run_tel_ok"]
            fail_cnt = entry["run_tel_failed"]
            total_cnt = run_tel_total
        else:
            ok_cnt = entry["win_tel_ok"]
            fail_cnt = entry["win_tel_failed"]
            total_cnt = win_tel_total

        run_tel_durs: list[float] = entry["run_tel_durations"]
        win_tel_durs: list[float] = entry["win_tel_durations"]
        att_durs: list[float] = entry["att_durations"]
        if any(d > 0 for d in run_tel_durs):
            durs = run_tel_durs
        elif allow_window_fallback and any(d > 0 for d in win_tel_durs):
            durs = win_tel_durs
        elif any(d > 0 for d in att_durs):
            durs = att_durs
        else:
            durs = run_tel_durs or (win_tel_durs if allow_window_fallback else []) or att_durs

        err_counter: Counter[str] = Counter(entry["errors"])
        if not err_counter:
            if entry["run_tel_domains"]:
                err_counter.update(entry["run_tel_domains"])
            elif allow_window_fallback:
                err_counter.update(entry["win_tel_domains"])
        top_errors = [
            f"{msg} (x{cnt})" if cnt > 1 else msg
            for msg, cnt in err_counter.most_common(3)
        ]

        models_map = entry["run_tel_models"] if entry["run_tel_models"] else (
            entry["win_tel_models"] if allow_window_fallback else {}
        )
        models_list = sorted(
            models_map.values(),
            key=lambda m: (-m["attempts"], -m["failed"], m["model_id"]),
        )
        runner_item: dict[str, Any] = {
            "runner": runner_name,
            "attempts": total_cnt,
            "ok": ok_cnt,
            "failed": fail_cnt,
            "success_rate": round(ok_cnt / total_cnt, 4) if total_cnt > 0 else 0.0,
            "p50_duration_secs": _percentile(durs, 50.0),
            "p90_duration_secs": _percentile(durs, 90.0),
            "top_errors": top_errors,
            "models": models_list,
        }
        if win_tel_total > 0:
            runner_item["window_telemetry"] = {
                "attempts": win_tel_total,
                "ok": entry["win_tel_ok"],
                "failed": entry["win_tel_failed"],
            }
        by_runner.append(runner_item)
    by_runner.sort(key=lambda item: (-item["attempts"], -item["failed"], item["runner"]))

    # Failure clustering across incidents, attempts.error, failed verdicts, failed verify_results, stalled runs
    clusters: dict[str, dict[str, Any]] = {}

    def _record_cluster_signal(
        raw_text: str,
        *,
        source: str,
        hint_category: str = "",
        runner_name: str = "",
        extra_runners: set[str] | None = None,
        formation_name: str = "",
        rid: str = "",
        count_weight: int = 1,
        is_incident: bool = False,
    ) -> bool:
        if not (raw_text or "").strip():
            return False
        category, fp, excerpt, hint = _classify_failure(
            raw_text, hint_category=hint_category, source=source,
        )
        if not category or not fp:
            return False
        domain = _classify_domain(category)
        cl = clusters.get(fp)
        if cl is None:
            cl = {
                "fingerprint": fp,
                "category": category,
                "domain": domain,
                "obs_by_runner": Counter(),
                "inc_by_runner": Counter(),
                "affected_runners": set(),
                "affected_formations": set(),
                "sample_run_ids": [],
                "sample_run_id_set": set(),
                "sample_excerpt": excerpt,
                "heuristic_hint": hint,
            }
            clusters[fp] = cl
        elif _category_specificity(category) > _category_specificity(cl["category"]):
            cl["category"] = category
            cl["domain"] = domain
            cl["heuristic_hint"] = hint

        rkey = selftest._redact_model_id(runner_name.strip()) if (runner_name or "").strip() else ""
        if is_incident:
            cl["inc_by_runner"][rkey] += max(1, int(count_weight))
        else:
            cl["obs_by_runner"][rkey] += max(1, int(count_weight))
        if rkey:
            cl["affected_runners"].add(rkey)
        for er in (extra_runners or ()):
            if er and er.strip():
                cl["affected_runners"].add(selftest._redact_model_id(er.strip()))
        if formation_name and formation_name.strip():
            cl["affected_formations"].add(formation_name.strip())
        if rid and rid.strip() and rid not in cl["sample_run_id_set"]:
            cl["sample_run_id_set"].add(rid)
            if len(cl["sample_run_ids"]) < _MAX_SAMPLES_PER_CLUSTER:
                cl["sample_run_ids"].append(rid)
        if excerpt and len(excerpt) > len(cl["sample_excerpt"]):
            cl["sample_excerpt"] = excerpt
        return True

    for inc in incidents_rows:
        excerpt_raw = str(inc.get("excerpt_redacted") or "").strip()
        inc_dom = str(inc.get("failure_domain") or "").strip()
        if _is_excluded_cancel_reason("", excerpt_raw, inc_dom):
            continue
        rid = str(inc.get("run_id") or "").strip()
        form = str(inc.get("formation") or "").strip() or run_formation.get(rid, "")
        runner_name = str(inc.get("runner_id") or inc.get("binary") or "").strip()
        excerpt = excerpt_raw or f"Incident {inc.get('category', 'unknown')}"
        _record_cluster_signal(
            excerpt,
            source="incident",
            hint_category=str(inc.get("category") or ""),
            runner_name=runner_name,
            formation_name=form,
            rid=rid,
            count_weight=max(1, int(inc.get("count") or 1)),
            is_incident=True,
        )

    for att in attempts_rows:
        st = str(att.get("status") or "").strip().lower()
        err = str(att.get("error") or "").strip()
        if _is_excluded_cancel_reason(st, err):
            continue
        if not err and st not in _FAILED_ATTEMPT_STATUSES:
            continue
        rid = str(att.get("run_id") or "").strip()
        runner_name = str(att.get("runner") or "").strip()
        text = err or f"Attempt {st} (runner={runner_name or 'unknown'}, role={att.get('role') or 'worker'})"
        _record_cluster_signal(
            text,
            source="attempt",
            runner_name=runner_name,
            formation_name=run_formation.get(rid, ""),
            rid=rid,
        )

    for vrow in verdicts_rows:
        rid = str(vrow.get("run_id") or "").strip()
        data = _safe_json_loads(vrow.get("data"), {})
        passed = bool(data.get("passed", False))
        decision = str(data.get("decision") or ("pass" if passed else "fail")).lower()
        if passed and decision == "pass":
            continue
        auditor = str(data.get("auditor_runner") or "").strip()
        att = attempts_by_id.get(str(data.get("attempt_id") or ""))
        extra_runners = {str(att["runner"])} if att and att.get("runner") else set()
        defects = data.get("defects") if isinstance(data.get("defects"), list) else []
        non_empty_defects = [str(d).strip() for d in defects if str(d).strip()]
        if non_empty_defects:
            for defect in non_empty_defects:
                _record_cluster_signal(
                    defect,
                    source="verdict",
                    runner_name=auditor,
                    extra_runners=extra_runners,
                    formation_name=run_formation.get(rid, ""),
                    rid=rid,
                )
        else:
            summary_text = str(data.get("summary") or f"Audit verdict {decision}")
            _record_cluster_signal(
                summary_text,
                source="verdict",
                runner_name=auditor,
                extra_runners=extra_runners,
                formation_name=run_formation.get(rid, ""),
                rid=rid,
            )

    for vr in verify_rows:
        rid = str(vr.get("run_id") or "").strip()
        data = _safe_json_loads(vr.get("data"), {})
        st = str(data.get("status") or "").strip().lower()
        if st not in ("fail", "timeout", "error"):
            continue
        att = attempts_by_id.get(str(vr.get("attempt_id") or ""))
        runner_name = str(att["runner"]) if att and att.get("runner") else ""
        tail = str(data.get("output_tail") or "").strip()
        cmd_str = str(data.get("command") or "").strip()
        text = tail or f"Verify {st}: {cmd_str or 'unknown command'}"
        _record_cluster_signal(
            text,
            source="verify_result",
            hint_category="timeout_or_stall" if st == "timeout" else "",
            runner_name=runner_name,
            formation_name=run_formation.get(rid, ""),
            rid=rid,
        )

    for rid in stalled_run_ids:
        _record_cluster_signal(
            f"Run stalled in running state without updates for >{STALLED_RUN_MINUTES}m",
            source="stalled_run",
            hint_category="timeout_or_stall",
            runner_name="",
            extra_runners=runners_by_run.get(rid, set()),
            formation_name=run_formation.get(rid, ""),
            rid=rid,
        )

    # Scan archived worker terminal logs for failed runs that lack a structured error signal
    runs_with_clusters = {
        rid for cl in clusters.values() for rid in cl["sample_run_id_set"]
    }
    log_cache: dict[str, list[str]] = {}
    for rec in selected_runs:
        rid = str(rec["run_id"])
        status = str(rec.get("status") or "").strip().lower()
        if status not in _FAILED_RUN_STATUSES or rid in runs_with_clusters or rid in audit_defect_run_ids:
            continue
        logs = _discover_run_logs(ledger, rid)
        log_cache[rid] = logs
        for lp in logs[:3]:
            try:
                tail_text = Path(lp).read_text(encoding="utf-8", errors="replace")[-2000:]
            except OSError:
                continue
            err_lines = [
                ln.strip()
                for ln in tail_text.splitlines()
                if ln.strip() and re.search(r"\b(error|exception|traceback|failed|denied|timeout|exited)\b", ln, re.IGNORECASE)
            ]
            snippet = "\n".join(err_lines[-3:]) if err_lines else tail_text.strip()[-400:]
            if snippet and _record_cluster_signal(
                snippet,
                source="worker_log",
                runner_name="",
                extra_runners=runners_by_run.get(rid, set()),
                formation_name=run_formation.get(rid, ""),
                rid=rid,
            ):
                break

    failure_clusters: list[dict[str, Any]] = []
    for cl in clusters.values():
        keys = set(cl["obs_by_runner"]) | set(cl["inc_by_runner"])
        count = sum(max(cl["obs_by_runner"][k], cl["inc_by_runner"][k]) for k in keys)
        sample_logs: list[str] = []
        seen_logs: set[str] = set()
        for rid in cl["sample_run_ids"]:
            if rid not in log_cache:
                log_cache[rid] = _discover_run_logs(ledger, rid)
            for log_path in log_cache[rid]:
                if log_path not in seen_logs:
                    seen_logs.add(log_path)
                    sample_logs.append(log_path)
                    if len(sample_logs) >= _MAX_SAMPLES_PER_CLUSTER:
                        break
            if len(sample_logs) >= _MAX_SAMPLES_PER_CLUSTER:
                break

        failure_clusters.append({
            "fingerprint": cl["fingerprint"],
            "category": cl["category"],
            "domain": cl["domain"],
            "count": count,
            "distinct_run_count": len(cl["sample_run_id_set"]),
            "affected_runners": sorted(cl["affected_runners"]),
            "affected_formations": sorted(cl["affected_formations"]),
            "sample_run_ids": list(cl["sample_run_ids"]),
            "sample_excerpt": cl["sample_excerpt"],
            "sample_log_paths": sample_logs,
            "heuristic_hint": cl["heuristic_hint"],
        })
    failure_clusters.sort(
        key=lambda item: (-item["distinct_run_count"], -item["count"], item["category"], item["fingerprint"]),
    )
    failure_clusters = failure_clusters[:_MAX_CLUSTERS]

    # Hygiene: stalled runs, open incidents, background incidents, degraded runners, live hf-* terminals
    hygiene_open_incidents = [
        {
            "incident_id": str(inc.get("incident_id") or ""),
            "fingerprint": str(inc.get("fingerprint") or ""),
            "category": str(inc.get("category") or ""),
            "runner_id": selftest._redact_model_id(str(inc.get("runner_id") or "")),
            "count": int(inc.get("count") or 1),
            "run_id": str(inc.get("run_id") or ""),
            "formation": str(inc.get("formation") or ""),
            "last_seen_at": str(inc.get("last_seen_at") or ""),
            "excerpt_redacted": selftest.redact_incident_text(str(inc.get("excerpt_redacted") or "")),
        }
        for inc in open_incidents_rows[:50]
    ]

    hygiene_background_incidents = [
        {
            "incident_id": str(inc.get("incident_id") or ""),
            "fingerprint": str(inc.get("fingerprint") or ""),
            "category": str(inc.get("category") or ""),
            "runner_id": selftest._redact_model_id(str(inc.get("runner_id") or "")),
            "count": int(inc.get("count") or 1),
            "run_id": "",
            "formation": str(inc.get("formation") or ""),
            "last_seen_at": str(inc.get("last_seen_at") or ""),
            "excerpt_redacted": selftest.redact_incident_text(str(inc.get("excerpt_redacted") or "")),
        }
        for inc in background_incidents_rows[:50]
    ]

    # Scope degraded_runners when run_id_filter is set
    raw_scoped_runners: set[str] = set()
    all_base_slots: set[str] = set()
    scoped_models_by_slot: dict[str, set[str]] = {}
    redacted_incident_models_by_slot: dict[str, set[str]] = {}
    bare_slots_without_model: set[str] = set()
    if run_id_filter:
        for att in attempts_rows:
            r = str(att.get("runner") or "").strip()
            if r:
                raw_scoped_runners.add(r)
                if ":" in r:
                    slot_part, model_part = r.split(":", 1)
                    if slot_part and model_part:
                        scoped_models_by_slot.setdefault(slot_part, set()).add(model_part)
        for tel in run_telemetry_rows:
            r = str(tel.get("runner_id") or "").strip()
            m = str(tel.get("model_id") or "").strip()
            if r:
                raw_scoped_runners.add(r)
                slot_part = r.split(":", 1)[0]
                if ":" in r:
                    _, tel_model = r.split(":", 1)
                    if slot_part and tel_model:
                        scoped_models_by_slot.setdefault(slot_part, set()).add(tel_model)
                if m and slot_part:
                    scoped_models_by_slot.setdefault(slot_part, set()).add(m)
        for inc in incidents_rows:
            r = str(inc.get("runner_id") or "").strip()
            m = str(inc.get("model_id") or "").strip()
            if r:
                raw_scoped_runners.add(r)
                slot_part = r.split(":", 1)[0]
                if ":" in r:
                    _, inc_model = r.split(":", 1)
                    if slot_part and inc_model:
                        redacted_incident_models_by_slot.setdefault(slot_part, set()).add(
                            selftest._redact_model_id(inc_model)
                        )
                if m and slot_part:
                    redacted_incident_models_by_slot.setdefault(slot_part, set()).add(
                        selftest._redact_model_id(m)
                    )
        for vrow in verdicts_rows:
            vdata = _safe_json_loads(vrow.get("data"), {})
            if isinstance(vdata, dict):
                aud = str(vdata.get("auditor_runner") or "").strip()
                if aud:
                    raw_scoped_runners.add(aud)
                    if ":" in aud:
                        slot_part, model_part = aud.split(":", 1)
                        if slot_part and model_part:
                            scoped_models_by_slot.setdefault(slot_part, set()).add(model_part)
        for r in raw_scoped_runners:
            base_slot = r.split(":", 1)[0]
            if base_slot:
                all_base_slots.add(base_slot)
        bare_slots_without_model = {
            slot
            for slot in all_base_slots
            if not scoped_models_by_slot.get(slot)
            and not redacted_incident_models_by_slot.get(slot)
        }

    def _matches_run_scope(raw_runner_id: str) -> bool:
        if not run_id_filter:
            return True
        cand = (raw_runner_id or "").strip()
        if not cand:
            return False
        if cand in raw_scoped_runners:
            return True
        if ":" not in cand:
            return cand in all_base_slots
        slot_part, model_part = cand.split(":", 1)
        if slot_part not in all_base_slots:
            return False
        if slot_part in bare_slots_without_model:
            return True
        if model_part in scoped_models_by_slot.get(slot_part, set()):
            return True
        if selftest._redact_model_id(model_part) in redacted_incident_models_by_slot.get(slot_part, set()):
            return True
        return False

    degraded_runners: list[dict[str, Any]] = []
    seen_degraded: set[tuple[str, str]] = set()
    for hrow in health_rows:
        hdata = _safe_json_loads(hrow.get("data"), {})
        status_h = str(hdata.get("status") or "unknown").lower()
        retry_after = float(hdata.get("retry_after") or 0.0)
        is_usable = status_h == "healthy" or (status_h == "degraded" and retry_after > 0 and now_ts >= retry_after)
        if status_h in ("degraded", "blocked") or not is_usable:
            if status_h == "unknown":
                continue
            raw_rid_h = str(hrow.get("runner_id") or hdata.get("runner_id") or "")
            if not _matches_run_scope(raw_rid_h):
                continue
            rid_h = selftest._redact_model_id(raw_rid_h)
            host_h = str(hrow.get("host_id") or hdata.get("host_id") or "local")
            key = (rid_h, host_h)
            if key not in seen_degraded:
                seen_degraded.add(key)
                degraded_runners.append({
                    "runner_id": rid_h,
                    "host_id": host_h,
                    "status": status_h,
                    "failure_domain": str(hdata.get("failure_domain") or ""),
                    "reason": selftest.redact_incident_text(str(hdata.get("reason") or "")),
                })

    summarize_fn = getattr(ledger, "summarize_runner_telemetry", None)
    if callable(summarize_fn):
        try:
            tel_stats = summarize_fn(
                window_secs=float(days if days > 0 else DEFAULT_RETRO_DAYS) * 86400.0,
                group_by="runner",
                now=now_ts,
            )
            for rid_t, stat in (tel_stats or {}).items():
                if getattr(stat, "degraded", False):
                    raw_rid_t = str(rid_t)
                    if not _matches_run_scope(raw_rid_t):
                        continue
                    redacted_rid_t = selftest._redact_model_id(raw_rid_t)
                    key = (redacted_rid_t, "local")
                    if key not in seen_degraded:
                        seen_degraded.add(key)
                        degraded_runners.append({
                            "runner_id": redacted_rid_t,
                            "host_id": "local",
                            "status": "degraded",
                            "failure_domain": str(getattr(stat, "top_failure_domain", "") or ""),
                            "reason": f"Rolling reliability {getattr(stat, 'reliability', 0.0):.2f} "
                                      f"(recent_failures={getattr(stat, 'recent_failures', 0)})",
                        })
        except Exception:
            pass

    live_terminals = _query_live_hf_terminals() if include_live else None
    if live_terminals is not None and run_id_filter:
        run_terminal_ids = {
            str(att.get("terminal_id") or "").strip()
            for att in attempts_rows
            if str(att.get("terminal_id") or "").strip()
        }
        run_tokens: set[str] = {run_id_filter}
        stripped_rid = run_id_filter.removeprefix("run-")
        if len(stripped_rid) >= 6:
            run_tokens.add(stripped_rid)
        for att in attempts_rows:
            att_id = str(att.get("attempt_id") or "").strip()
            if att_id:
                run_tokens.add(att_id)
        filtered_live: list[dict[str, Any]] = []
        for term in live_terminals:
            tid = str(term.get("id") or "").strip()
            tname = str(term.get("name") or "").strip()
            if (tid and tid in run_terminal_ids) or (tname and tname in run_terminal_ids):
                filtered_live.append(term)
                continue
            haystacks = [h.lower() for h in (tid, tname) if h]
            if any(tok.lower() in h for tok in run_tokens if tok for h in haystacks):
                filtered_live.append(term)
        live_terminals = filtered_live

    return {
        "retro_id": retro_id,
        "generated_at": generated_at,
        "window": {
            "days": days,
            "limit": limit,
            "run_id": run_id_filter,
            "repo_path": repo_filter,
            "formation": formation_filter,
            "include_live": bool(include_live),
        },
        "overview": overview,
        "by_formation": by_formation,
        "by_runner": by_runner,
        "failure_clusters": failure_clusters,
        "hygiene": {
            "stalled_run_ids": stalled_run_ids,
            "open_incidents": hygiene_open_incidents,
            "background_incidents": hygiene_background_incidents,
            "degraded_runners": degraded_runners,
            "live_hf_terminals": live_terminals,
        },
    }


# ---------------------------------------------------------------------------
# 2. Report rendering (Markdown & Terminal)
# ---------------------------------------------------------------------------


def render_retro_markdown(report: dict[str, Any]) -> str:
    """Render structured retro report into concise Chinese/bilingual Markdown."""
    retro_id = str(report.get("retro_id") or "retro-unknown")
    generated_at = str(report.get("generated_at") or "")
    window = report.get("window") or {}
    ov = report.get("overview") or {}
    formations = report.get("by_formation") or []
    runners = report.get("by_runner") or []
    clusters = report.get("failure_clusters") or []
    hygiene = report.get("hygiene") or {}

    filter_parts: list[str] = []
    days_val = window.get("days", DEFAULT_RETRO_DAYS)
    filter_parts.append(f"days={days_val if days_val and days_val > 0 else 'all'}")
    filter_parts.append(f"limit={window.get('limit', DEFAULT_RETRO_LIMIT)}")
    if window.get("run_id"):
        filter_parts.append(f"run_id={window['run_id']}")
    if window.get("repo_path"):
        filter_parts.append(f"repo={selftest.redact_incident_text(str(window['repo_path']))}")
    if window.get("formation"):
        filter_parts.append(f"formation={window['formation']}")

    lines: list[str] = [
        f"# Herdr Flow 执行复盘报告 ({retro_id})",
        "",
        f"- **生成时间 (Generated)**: `{generated_at}`",
        f"- **分析窗口 (Window)**: `{', '.join(filter_parts)}`",
        "",
        "## 总览 KPI (Overview)",
        "",
        "| 指标 (Metric) | 数值 (Value) |",
        "| --- | --- |",
        f"| 总运行数 (Total Runs) | {ov.get('total_runs', 0)} |",
        f"| 成功数 (Completed + Awaiting Closeout) | {ov.get('success_count', 0)} |",
        f"| 失败数 (Failed) | {ov.get('failed_count', 0)} |",
        f"| 已取消数 (Cancelled) | {ov.get('cancelled_count', 0)} |",
        f"| 卡死数 (Stalled > {STALLED_RUN_MINUTES}m) | {ov.get('stalled_runs', 0)} |",
        f"| 终态成功率 (Terminal Success Rate) | {float(ov.get('terminal_success_rate', 0.0)) * 100:.1f}% "
        f"({ov.get('success_count', 0)}/{ov.get('terminal_runs', 0)}) |",
        f"| 成功率 (Success Rate) | {float(ov.get('success_rate', 0.0)) * 100:.1f}% |",
        f"| 耗时 P50 / P90 | {_format_duration(float(ov.get('duration_p50_secs', 0.0)))} / "
        f"{_format_duration(float(ov.get('duration_p90_secs', 0.0)))} |",
    ]
    audit_defects_cnt = int(ov.get("audit_defects_found_count", 0) or 0)
    if audit_defects_cnt > 0:
        lines.append(f"| 审计检出缺陷 (Audit Defects Found) | {audit_defects_cnt} |")
    by_status = ov.get("by_status") or {}
    if by_status:
        status_str = ", ".join(f"{k}={v}" for k, v in sorted(by_status.items()))
        lines.append(f"| 状态分布 (By Status) | `{status_str}` |")

    lines.extend(["", "## 队形表现 (By Formation)", ""])
    if formations:
        lines.extend([
            "| Formation | Total | OK | Failed | Stalled | Other | Success Rate | Avg Dur | P90 Dur | Avg QA | Escalations |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ])
        for row in formations:
            lines.append(
                f"| {_md_cell(row.get('formation'))} | {row.get('total', 0)} | {row.get('ok', 0)} | "
                f"{row.get('failed', 0)} | {row.get('stalled', 0)} | {row.get('other', 0)} | "
                f"{float(row.get('success_rate', 0.0)) * 100:.1f}% | "
                f"{_format_duration(float(row.get('avg_duration_secs', 0.0)))} | "
                f"{_format_duration(float(row.get('p90_duration_secs', 0.0)))} | "
                f"{float(row.get('avg_qa_rounds', 0.0)):.2f} | {row.get('escalations', 0)} |"
            )
    else:
        lines.append("*(当前时间窗口内无运行记录)*")

    lines.extend(["", "## Runner 表现 (By Runner)", ""])
    if runners:
        lines.extend([
            "| Runner | Attempts | OK | Failed | Success Rate | P50 Dur | P90 Dur | Top Errors |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
        ])
        for row in runners:
            errs = "; ".join(str(e) for e in (row.get("top_errors") or [])) or "-"
            lines.append(
                f"| {_md_cell(row.get('runner'))} | {row.get('attempts', 0)} | {row.get('ok', 0)} | "
                f"{row.get('failed', 0)} | {float(row.get('success_rate', 0.0)) * 100:.1f}% | "
                f"{_format_duration(float(row.get('p50_duration_secs', 0.0)))} | "
                f"{_format_duration(float(row.get('p90_duration_secs', 0.0)))} | {_md_cell(errs)} |"
            )
    else:
        lines.append("*(暂无 Runner 执行记录)*")

    lines.extend(["", "## 高频故障聚类 (Top Failure Clusters)", ""])
    if clusters:
        for idx, cl in enumerate(clusters, 1):
            affected_r = ", ".join(cl.get("affected_runners") or []) or "-"
            affected_f = ", ".join(cl.get("affected_formations") or []) or "-"
            sample_runs = ", ".join(cl.get("sample_run_ids") or []) or "-"
            excerpt = str(cl.get("sample_excerpt") or "").replace("`", "'")
            domain = cl.get("domain") or _classify_domain(str(cl.get("category") or ""))
            distinct_runs = cl.get("distinct_run_count", len(cl.get("sample_run_ids") or []))
            lines.extend([
                f"### {idx}. `[{cl.get('category', 'unknown')}]` ({domain}) x{cl.get('count', 0)} "
                f"(runs: {distinct_runs}, fp: `{cl.get('fingerprint', '')}`)",
                f"- **影响 Runner**: `{affected_r}` | **队形**: `{affected_f}` | **样本 Run**: `{sample_runs}`",
                f"- **诊断建议 (Heuristic)**: {cl.get('heuristic_hint', '')}",
                f"- **脱敏摘要**: `{excerpt[:300]}`",
            ])
            logs = cl.get("sample_log_paths") or []
            if logs:
                lines.append(
                    f"- **归档日志 ({len(logs)})**: "
                    + ", ".join(f"`{_redact_home_prefix(p)}`" for p in logs[:5])
                )
            lines.append("")
    else:
        lines.append("*(未检测到故障聚类)*")
        lines.append("")

    stalled_ids = hygiene.get("stalled_run_ids") or []
    open_incs = hygiene.get("open_incidents") or []
    bg_incs = hygiene.get("background_incidents") or []
    degraded = hygiene.get("degraded_runners") or []
    live_terms = hygiene.get("live_hf_terminals")

    lines.extend(["## 环境与卫生告警 (Hygiene Warnings)", ""])
    lines.append(
        f"- **卡死运行 (Stalled Runs)**: {len(stalled_ids)}"
        + (f" — `{', '.join(stalled_ids[:10])}`" if stalled_ids else " (none)")
    )
    lines.append(f"- **未关闭故障 (Open Incidents)**: {len(open_incs)}")
    lines.append(f"- **后台无 Run 故障 (Background Incidents)**: {len(bg_incs)}")
    if degraded:
        deg_text = ", ".join(
            f"{d.get('runner_id')}@{d.get('host_id')}[{d.get('status')}/{d.get('failure_domain') or '-'}]"
            for d in degraded[:10]
        )
        lines.append(f"- **降级/阻断 Runner (Degraded Runners)**: {len(degraded)} — `{deg_text}`")
    else:
        lines.append("- **降级/阻断 Runner (Degraded Runners)**: 0")
    if live_terms is None:
        lines.append("- **存活 `hf-*` Herdr 终端**: *(已跳过 `--no-live`)*")
    else:
        term_labels = ", ".join(t.get("name") or t.get("id") or "?" for t in live_terms[:10])
        lines.append(
            f"- **存活 `hf-*` Herdr 终端**: {len(live_terms)}"
            + (f" — `{term_labels}`" if term_labels else " (none)")
        )

    lines.extend([
        "",
        "## 建议下一步 (Suggested Next Commands)",
        "",
        "- 只读根因审查（调用 `agy` 分析报告与归档日志）:",
        "  `hflow retro --review`",
        "- 隔离 worktree 自动修复并跑 L0 + 打包硬验收（不改 `main`）:",
        "  `hflow retro --fix`",
        "- 验收通过后自动合入并重装 `~/.local/bin/hflow`:",
        "  `hflow retro --fix --apply`",
        "",
    ])
    return "\n".join(lines)


def render_retro_terminal(report: dict[str, Any]) -> str:
    """Render concise terminal summary of the retro report."""
    retro_id = str(report.get("retro_id") or "retro-unknown")
    window = report.get("window") or {}
    ov = report.get("overview") or {}
    formations = report.get("by_formation") or []
    runners = report.get("by_runner") or []
    clusters = report.get("failure_clusters") or []
    hygiene = report.get("hygiene") or {}

    days_val = window.get("days", DEFAULT_RETRO_DAYS)
    days_label = f"{days_val}d" if days_val and days_val > 0 else "all"
    audit_defects_cnt = int(ov.get("audit_defects_found_count", 0) or 0)
    audit_defects_seg = f"  audit_defects={audit_defects_cnt}" if audit_defects_cnt > 0 else ""
    lines: list[str] = [
        f"=== Herdr Flow Retro ({retro_id}) [{days_label}, limit={window.get('limit', DEFAULT_RETRO_LIMIT)}] ===",
        (
            f"Overview: runs={ov.get('total_runs', 0)}  ok={ov.get('success_count', 0)}  "
            f"failed={ov.get('failed_count', 0)}  cancelled={ov.get('cancelled_count', 0)}  "
            f"stalled={ov.get('stalled_runs', 0)}{audit_defects_seg}  "
            f"term_rate={float(ov.get('terminal_success_rate', 0.0)) * 100:.1f}%  "
            f"rate={float(ov.get('success_rate', 0.0)) * 100:.1f}%  "
            f"p50={_format_duration(float(ov.get('duration_p50_secs', 0.0)))}  "
            f"p90={_format_duration(float(ov.get('duration_p90_secs', 0.0)))}"
        ),
    ]

    lines.append("\n[Formations]")
    if formations:
        lines.append(
            f"  {'FORMATION':<12} {'TOTAL':>5} {'OK':>4} {'FAIL':>4} {'STAL':>4} "
            f"{'RATE':>6} {'AVG':>8} {'P90':>8} {'QA':>5} {'ESC':>4}"
        )
        for row in formations:
            lines.append(
                f"  {str(row.get('formation', '')):<12} {row.get('total', 0):>5} {row.get('ok', 0):>4} "
                f"{row.get('failed', 0):>4} {row.get('stalled', 0):>4} "
                f"{float(row.get('success_rate', 0.0)) * 100:>5.1f}% "
                f"{_format_duration(float(row.get('avg_duration_secs', 0.0))):>8} "
                f"{_format_duration(float(row.get('p90_duration_secs', 0.0))):>8} "
                f"{float(row.get('avg_qa_rounds', 0.0)):>5.2f} {row.get('escalations', 0):>4}"
            )
    else:
        lines.append("  (none)")

    lines.append("\n[Runners]")
    if runners:
        lines.append(
            f"  {'RUNNER':<16} {'ATT':>4} {'OK':>4} {'FAIL':>4} {'RATE':>6} {'P50':>8} {'P90':>8}  TOP ERRORS"
        )
        for row in runners:
            errs = "; ".join(str(e) for e in (row.get("top_errors") or []))[:60] or "-"
            lines.append(
                f"  {str(row.get('runner', '')):<16} {row.get('attempts', 0):>4} {row.get('ok', 0):>4} "
                f"{row.get('failed', 0):>4} {float(row.get('success_rate', 0.0)) * 100:>5.1f}% "
                f"{_format_duration(float(row.get('p50_duration_secs', 0.0))):>8} "
                f"{_format_duration(float(row.get('p90_duration_secs', 0.0))):>8}  {errs}"
            )
    else:
        lines.append("  (none)")

    lines.append(f"\n[Top Failure Clusters ({len(clusters)})]")
    if clusters:
        for idx, cl in enumerate(clusters[:8], 1):
            r_str = ",".join(cl.get("affected_runners") or []) or "-"
            excerpt = str(cl.get("sample_excerpt") or "").replace("\n", " ")[:90]
            log_cnt = len(cl.get("sample_log_paths") or [])
            log_note = f" logs={log_cnt}" if log_cnt else ""
            domain = cl.get("domain") or _classify_domain(str(cl.get("category") or ""))
            lines.append(
                f"  {idx}. [{cl.get('category', 'unknown')}/{domain}] x{cl.get('count', 0)} ({r_str}){log_note} — {excerpt}"
            )
            if cl.get("heuristic_hint"):
                lines.append(f"     hint: {cl['heuristic_hint']}")
    else:
        lines.append("  (none)")

    stalled_ids = hygiene.get("stalled_run_ids") or []
    open_incs = hygiene.get("open_incidents") or []
    bg_incs = hygiene.get("background_incidents") or []
    degraded = hygiene.get("degraded_runners") or []
    live_terms = hygiene.get("live_hf_terminals")
    live_str = "skipped" if live_terms is None else str(len(live_terms))
    lines.append(
        f"\n[Hygiene] stalled={len(stalled_ids)}  open_incidents={len(open_incs)}  "
        f"background_incidents={len(bg_incs)}  "
        f"degraded_runners={len(degraded)}  live_hf_terminals={live_str}"
    )
    if stalled_ids:
        lines.append(f"  stalled runs: {', '.join(stalled_ids[:8])}")
    if degraded:
        lines.append(
            "  degraded: "
            + ", ".join(f"{d.get('runner_id')}({d.get('status')})" for d in degraded[:8])
        )

    lines.extend([
        "\n[Next]",
        "  hflow retro --review        # 只读调用 agy 输出根因审查报告",
        "  hflow retro --fix           # 隔离 worktree 修复 + L0/打包硬验收",
        "  hflow retro --fix --apply   # 验收通过后自动合入并重新安装",
    ])
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 3. Persistence: save_retro_bundle
# ---------------------------------------------------------------------------


def save_retro_bundle(ledger: Ledger, report: dict[str, Any], *, out_path: str = "") -> dict[str, str]:
    """Persist report.json and report.md under <ledger_root>/retros/<retro_id>/ (and optional out_path)."""
    retro_id = str(report.get("retro_id") or "").strip()
    if not retro_id:
        now_dt = datetime.now(timezone.utc)
        retro_id = f"retro-{now_dt.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
    if retro_id in (".", "..") or any(ch in retro_id for ch in ("/", "\\", "\x00")):
        raise ValueError(f"Invalid retro_id: {retro_id!r}")

    retro_dir = Path(ledger.db_path).expanduser().resolve().parent / "retros" / retro_id
    retro_dir.mkdir(parents=True, exist_ok=True)

    report_json_path = retro_dir / "report.json"
    report_md_path = retro_dir / "report.md"

    json_text = json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n"
    md_text = render_retro_markdown(report)

    _atomic_write_text(report_json_path, json_text)
    _atomic_write_text(report_md_path, md_text)

    resolved_out = ""
    if out_path and str(out_path).strip():
        extra_path = Path(str(out_path).strip()).expanduser().resolve()
        _atomic_write_text(extra_path, md_text)
        resolved_out = str(extra_path)

    return {
        "retro_dir": str(retro_dir),
        "report_json": str(report_json_path),
        "report_md": str(report_md_path),
        "out_path": resolved_out,
    }


# ---------------------------------------------------------------------------
# 4. Generic source repository discovery: resolve_hflow_source_repo
# ---------------------------------------------------------------------------


def _is_valid_hflow_source_repo(candidate: Path) -> bool:
    try:
        resolved = candidate.expanduser().resolve()
        return (
            resolved.is_dir()
            and (resolved / "src" / "hflow" / "cli.py").is_file()
            and (resolved / "scripts" / "check.py").is_file()
        )
    except OSError:
        return False


def _load_configured_source_repo() -> str:
    loaders = []
    local_loader = getattr(model_stack, "load_local_config", None)
    if callable(local_loader):
        loaders.append(local_loader)
    loaders.append(load_user_config)
    for loader in loaders:
        try:
            cfg = loader()
        except Exception:
            continue
        if isinstance(cfg, dict):
            raw = cfg.get("source_repo")
            if isinstance(raw, str) and raw.strip():
                return raw.strip()
    return ""


def resolve_hflow_source_repo(explicit: str = "") -> Path | None:
    """Resolve the local herdr-flow source repository path generically (no personal paths)."""
    # (a) Explicit argument takes strict precedence.
    if explicit and str(explicit).strip():
        cand = Path(str(explicit).strip()).expanduser()
        return cand.resolve() if _is_valid_hflow_source_repo(cand) else None

    # (b) HFLOW_SOURCE_REPO environment variable
    env_repo = os.environ.get("HFLOW_SOURCE_REPO", "").strip()
    if env_repo:
        cand = Path(env_repo).expanduser()
        if _is_valid_hflow_source_repo(cand):
            return cand.resolve()

    # (c) User config (<HFLOW_HOME or ~/.herdr/hflow>/config.json) source_repo
    cfg_repo = _load_configured_source_repo()
    if cfg_repo:
        cand = Path(cfg_repo).expanduser()
        if _is_valid_hflow_source_repo(cand):
            return cand.resolve()

    # (d) Path.cwd() and its parents
    try:
        cwd = Path.cwd().resolve()
        for cand in (cwd, *cwd.parents):
            if _is_valid_hflow_source_repo(cand):
                return cand
    except OSError:
        pass

    # (e) Path(__file__).resolve().parents
    try:
        here = Path(__file__).resolve()
        for cand in here.parents:
            if _is_valid_hflow_source_repo(cand):
                return cand
    except OSError:
        pass

    return None


# ---------------------------------------------------------------------------
# 5. Automated AGY review & isolated worktree self-repair: run_retro_agent
# ---------------------------------------------------------------------------


def _git_run(repo: Path, *args: str, timeout: int = 60) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        errors="replace",
        timeout=timeout,
        check=False,
    )


def _git_head(repo: Path) -> str:
    res = _git_run(repo, "rev-parse", "--verify", "HEAD")
    return res.stdout.strip() if res.returncode == 0 else ""


def _git_status_porcelain(repo: Path) -> str:
    res = _git_run(repo, "status", "--porcelain")
    return res.stdout.strip() if res.returncode == 0 else ""


def _git_has_identity(repo: Path) -> bool:
    name = _git_run(repo, "config", "user.name")
    email = _git_run(repo, "config", "user.email")
    return (
        name.returncode == 0
        and bool(name.stdout.strip())
        and email.returncode == 0
        and bool(email.stdout.strip())
    )


def _cleanup_worktree(source_repo: Path, worktree_dir: Path, *, delete_branch: str = "") -> None:
    def _run(argv: list[str]) -> Any:
        if argv and argv[0] == "git":
            return _git_run(source_repo, *argv[1:])
        return subprocess.run(argv, cwd=source_repo, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)

    worktree_gc.safe_remove_worktree(
        source_repo,
        worktree_dir,
        force=True,
        ledger=None,
        rmtree_fallback=True,
        prune_after=True,
        delete_branch=delete_branch,
        run_cmd=_run,
    )


def _clean_agent_env(
    *,
    strip_pythonpath: bool = False,
    worker: bool = True,
    review_worker: bool = True,
) -> dict[str, str]:
    env = os.environ.copy()
    env[ENV_HFLOW_WORKER] = "1" if worker else "0"
    if review_worker:
        env[ENV_HFLOW_REVIEW_WORKER] = "1"
    else:
        env.pop(ENV_HFLOW_REVIEW_WORKER, None)
    for key in (
        ENV_HFLOW_RUN_ID,
        ENV_HFLOW_TASK_ID,
        ENV_HFLOW_ATTEMPT_ID,
        ENV_HFLOW_ACTOR,
        ENV_HFLOW_ROLE,
    ):
        env.pop(key, None)
    if strip_pythonpath:
        env.pop("PYTHONPATH", None)
        env.pop("PYTHONHOME", None)
    return env


def _select_auto_retro_runner(ledger: Ledger, report: dict[str, Any], *, mode: str) -> str | None:
    """Resolve runner='auto' to a healthy (preferably heterogeneous) runner for review/fix."""
    primary_runner = ""
    for row in (report.get("by_runner") or []):
        cand = str(row.get("runner") or "").strip() if isinstance(row, dict) else ""
        if cand and cand.lower() != "unknown":
            primary_runner = cand
            break
    if not primary_runner:
        for cl in (report.get("failure_clusters") or []):
            if not isinstance(cl, dict):
                continue
            for cand_raw in (cl.get("affected_runners") or []):
                cand = str(cand_raw or "").strip()
                if cand and cand.lower() != "unknown":
                    primary_runner = cand
                    break
            if primary_runner:
                break

    rm = ResourceManager(ledger)
    raw_candidates: list[str] = []
    try:
        stack = model_stack.ModelStack()
        tier_pool_fn = getattr(stack, "tier_pool", None)
        if callable(tier_pool_fn):
            for tier_name in ("audit", "high"):
                raw_candidates.extend(str(s).strip() for s in (tier_pool_fn(tier_name) or ()) if str(s).strip())
        else:
            tiers = stack.tiers()
            if isinstance(tiers, dict):
                for tier_name in ("audit", "high"):
                    raw_candidates.extend(str(s).strip() for s in (tiers.get(tier_name) or ()) if str(s).strip())
    except Exception:
        pass
    try:
        raw_candidates.extend(str(s).strip() for s in (rm._runner_ids() or ()) if str(s).strip())
    except Exception:
        pass

    candidates = list(dict.fromkeys(c for c in raw_candidates if c and c != "mock"))
    if not candidates:
        return None

    require_readonly = mode == "review"
    if primary_runner:
        prof = rm.select_heterogeneous_runner(
            primary_runner,
            candidates=candidates,
            require_readonly=require_readonly,
            strict_heterogeneous=True,
        )
        if prof is None:
            prof = rm.select_heterogeneous_runner(
                primary_runner,
                candidates=candidates,
                require_readonly=require_readonly,
                strict_heterogeneous=False,
            )
        if prof is not None:
            return prof.id

    healthy = rm.healthy_runners(candidates, require_readonly=require_readonly)
    if healthy:
        return healthy[0].id
    return None


def _build_retro_prompt(
    report: dict[str, Any],
    bundle_paths: dict[str, str],
    *,
    mode: str,
    source_repo: Path | None,
    review_json: bool = False,
) -> str:
    retro_id = str(report.get("retro_id") or "retro")
    ov = report.get("overview") or {}
    clusters = report.get("failure_clusters") or []
    hygiene = report.get("hygiene") or {}

    report_md = bundle_paths.get("report_md", "")
    report_json = bundle_paths.get("report_json", "")

    lines: list[str] = [
        f"# Herdr Flow Automated Retro ({mode.upper()}) — {retro_id}",
        "",
        "## Retro Artifacts",
        f"- Markdown report: `{report_md}`",
        f"- JSON report: `{report_json}`",
    ]
    if source_repo is not None:
        lines.append(f"- Source repository: `{source_repo}`")

    lines.extend([
        "",
        "## Overview",
        (
            f"- total_runs={ov.get('total_runs', 0)}, success={ov.get('success_count', 0)}, "
            f"failed={ov.get('failed_count', 0)}, cancelled={ov.get('cancelled_count', 0)}, "
            f"stalled={ov.get('stalled_runs', 0)}, "
            f"terminal_success_rate={float(ov.get('terminal_success_rate', 0.0)) * 100:.1f}%, "
            f"success_rate={float(ov.get('success_rate', 0.0)) * 100:.1f}%"
        ),
        "",
        "## Top Failure Clusters",
    ])

    archived_logs: list[str] = []
    seen_logs: set[str] = set()
    if clusters:
        for idx, cl in enumerate(clusters[:10], 1):
            runners = ", ".join(cl.get("affected_runners") or []) or "-"
            forms = ", ".join(cl.get("affected_formations") or []) or "-"
            domain = cl.get("domain") or _classify_domain(str(cl.get("category") or ""))
            distinct_runs = cl.get("distinct_run_count", len(cl.get("sample_run_ids") or []))
            lines.append(
                f"{idx}. [{cl.get('category', 'unknown')}] x{cl.get('count', 0)} "
                f"(domain={domain}, runs={distinct_runs}, fp={cl.get('fingerprint', '')}, "
                f"runners={runners}, formations={forms})"
            )
            if cl.get("sample_excerpt"):
                lines.append(f"   excerpt: {str(cl['sample_excerpt']).replace(chr(10), ' ')[:240]}")
            if cl.get("heuristic_hint"):
                lines.append(f"   hint: {cl['heuristic_hint']}")
            for log_p in cl.get("sample_log_paths") or []:
                if log_p not in seen_logs:
                    seen_logs.add(log_p)
                    archived_logs.append(log_p)
    else:
        lines.append("- (no failure clusters)")

    if archived_logs:
        lines.extend(["", "## Archived Worker Logs"])
        for log_p in archived_logs[:15]:
            lines.append(f"- `{_redact_home_prefix(log_p)}`")

    stalled_ids = hygiene.get("stalled_run_ids") or []
    degraded = hygiene.get("degraded_runners") or []
    open_incs = hygiene.get("open_incidents") or []
    bg_incs = hygiene.get("background_incidents") or []
    if stalled_ids or degraded or open_incs or bg_incs:
        lines.extend([
            "",
            "## Hygiene Signals",
            f"- stalled_runs: {len(stalled_ids)} ({', '.join(stalled_ids[:5]) or 'none'})",
            f"- open_incidents: {len(open_incs)}",
            f"- background_incidents: {len(bg_incs)}",
            f"- degraded_runners: {len(degraded)}",
        ])

    lines.append("")
    if mode == "review":
        if review_json:
            packet = report.get("evidence_packet") if isinstance(report.get("evidence_packet"), dict) else {}
            evidence = packet.get("evidence") if isinstance(packet.get("evidence"), list) else []
            lines.extend([
                "## Evidence Packet",
                json.dumps({"schema": "evo.review/1", "evidence": evidence[:40]}, ensure_ascii=False, indent=2),
                "",
                "## Task Instructions (READ-ONLY EVOLUTION REVIEW)",
                "1. Read the evidence packet and any listed retro artifacts.",
                "2. DO NOT modify, create, or delete any files in the repository.",
                "3. Reply with a single JSON object using schema `evo.review/1`.",
                "4. Each finding must include non-empty `evidence` (`id` + `quote` copied from the packet) and non-empty `counter_evidence`.",
                "5. Do not wrap the JSON in commentary; a fenced ```json block is acceptable.",
            ])
        else:
            lines.extend([
                "## Task Instructions (READ-ONLY REVIEW)",
                "1. Read the retro report files and any archived worker logs listed above.",
                "2. DO NOT modify, create, or delete any files in the repository.",
                "3. Produce a concise Markdown root-cause review with:",
                "   - Root cause for each high-frequency failure cluster",
                "   - Exact source files/functions in `herdr-flow` to fix",
                "   - Minimal, generalized fix plan and recommended regression tests",
            ])
    else:
        lines.extend([
            "## Task Instructions (ISOLATED SELF-REPAIR)",
            "1. Read the retro report files and any archived worker logs listed above.",
            "2. You are running inside an isolated git worktree of `herdr-flow`.",
            "3. Implement minimal, targeted, generalized fixes for genuine root-cause bugs found in `herdr-flow`.",
            "   - Keep `src/hflow/*.py` strictly stdlib-only.",
            "   - Strictly zero hardcoded personal paths, hostnames, private IPs, or private gateways.",
            "   - Add or update focused unit tests in `tests/` covering each fix.",
            "4. If no code defect in `herdr-flow` requires changes, leave all files untouched.",
            "5. Do NOT run `git commit`, `git merge`, or install scripts; independent verification and git operations are managed by `hflow retro`.",
        ])
    return "\n".join(lines) + "\n"


def _save_result_json(path: Path, payload: dict[str, Any]) -> None:
    _atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n")


def run_retro_agent(
    ledger: Ledger,
    report: dict[str, Any],
    bundle_paths: dict[str, str],
    *,
    mode: str = "review",
    runner: str = DEFAULT_RETRO_RUNNER,
    source_repo: Path | None = None,
    apply_fix: bool = False,
    dry_run: bool = False,
    timeout_secs: int = 900,
    review_json: bool = False,
) -> dict[str, Any]:
    """Invoke `agy` (or specified runner) to review or self-repair herdr-flow in an isolated worktree."""
    if mode not in ("review", "fix"):
        raise ValueError(f"Invalid retro mode: {mode!r} (expected 'review' or 'fix')")

    resolved_repo: Path | None
    if source_repo is not None:
        resolved_repo = Path(source_repo).expanduser().resolve()
    else:
        resolved_repo = resolve_hflow_source_repo()

    retro_dir_raw = bundle_paths.get("retro_dir")
    if retro_dir_raw:
        retro_dir = Path(retro_dir_raw).expanduser().resolve()
    elif bundle_paths.get("report_md"):
        retro_dir = Path(bundle_paths["report_md"]).expanduser().resolve().parent
    else:
        retro_id_fallback = str(report.get("retro_id") or f"retro-{uuid.uuid4().hex[:6]}")
        retro_dir = Path(ledger.db_path).expanduser().resolve().parent / "retros" / retro_id_fallback
    retro_dir.mkdir(parents=True, exist_ok=True)

    prompt = _build_retro_prompt(report, bundle_paths, mode=mode, source_repo=resolved_repo, review_json=review_json)
    prompt_file = retro_dir / "prompt.md"
    _atomic_write_text(prompt_file, prompt)

    selected_runner = runner
    if str(runner or "").strip().lower() == "auto":
        auto_runner = _select_auto_retro_runner(ledger, report, mode=mode)
        if auto_runner is None:
            no_runner_res: dict[str, Any] = {
                "ok": False,
                "mode": mode,
                "runner": "auto",
                "source_repo": str(resolved_repo or ""),
                "error": f"No healthy {'read-only ' if mode == 'review' else ''}runner available for runner='auto'",
                "prompt_file": str(prompt_file),
                "bundle": dict(bundle_paths),
            }
            if not dry_run:
                result_name = "review-result.json" if mode == "review" else "fix-result.json"
                _save_result_json(retro_dir / result_name, no_runner_res)
            return no_runner_res
        selected_runner = auto_runner

    cmd = ResourceManager(ledger).build_headless_cmd(
        selected_runner, prompt, readonly=(mode == "review"),
    )

    if dry_run:
        return {
            "ok": True,
            "dry_run": True,
            "mode": mode,
            "runner": selected_runner,
            "source_repo": str(resolved_repo or ""),
            "command": cmd,
            "prompt_file": str(prompt_file),
            "bundle": dict(bundle_paths),
        }

    agent_env = _clean_agent_env(strip_pythonpath=False)

    # ------------------------------------------------------------------
    # Mode: review (read-only)
    # ------------------------------------------------------------------
    if mode == "review":
        is_git_repo = bool(resolved_repo is not None and resolved_repo.is_dir() and _git_head(resolved_repo))
        before_head = _git_head(resolved_repo) if is_git_repo and resolved_repo is not None else ""
        before_status = _git_status_porcelain(resolved_repo) if is_git_repo and resolved_repo is not None else ""
        before_diff = (
            hashlib.sha256(_git_run(resolved_repo, "diff", "HEAD").stdout.encode("utf-8", errors="replace")).hexdigest()
            if is_git_repo and resolved_repo is not None
            else ""
        )

        # Isolate read-only review inside a detached git worktree snapshot so the live source
        # checkout cannot be mutated; abort immediately if worktree creation fails.
        review_wt: Path | None = None
        review_cwd = resolved_repo if (resolved_repo is not None and resolved_repo.is_dir()) else retro_dir
        review_path = retro_dir / "agy-review.md"
        if is_git_repo and resolved_repo is not None:
            cand_wt = retro_dir / f"review-snapshot-{uuid.uuid4().hex[:6]}"
            wt_res = _git_run(resolved_repo, "worktree", "add", "--detach", str(cand_wt), "HEAD")
            if wt_res.returncode != 0:
                detail = (wt_res.stderr or wt_res.stdout).strip()
                abort_res: dict[str, Any] = {
                    "ok": False,
                    "mode": "review",
                    "runner": selected_runner,
                    "source_repo": str(resolved_repo),
                    "review_path": str(review_path),
                    "prompt_file": str(prompt_file),
                    "output_tail": "",
                    "returncode": -1,
                    "repo_untouched": True,
                    "error": f"Failed to create isolated review worktree: {detail}",
                    "bundle": dict(bundle_paths),
                }
                _save_result_json(retro_dir / "review-result.json", abort_res)
                return abort_res
            review_wt = cand_wt
            review_cwd = cand_wt

        review_wt_clean = True
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(review_cwd),
                env=agent_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                errors="replace",
                timeout=timeout_secs,
                check=False,
            )
            stdout_text = proc.stdout or ""
            stderr_text = proc.stderr or ""
            returncode = int(proc.returncode)
            run_error = ""
        except subprocess.TimeoutExpired as exc:
            stdout_text = (exc.stdout or "") if isinstance(exc.stdout, str) else (exc.stdout or b"").decode("utf-8", errors="replace")
            stderr_text = (exc.stderr or "") if isinstance(exc.stderr, str) else (exc.stderr or b"").decode("utf-8", errors="replace")
            returncode = -1
            run_error = f"Retro review agent timed out after {timeout_secs}s"
        except OSError as exc:
            stdout_text = ""
            stderr_text = str(exc)
            returncode = -1
            run_error = f"Failed to execute retro review agent: {exc}"
        finally:
            if review_wt is not None and resolved_repo is not None:
                review_wt_clean = not _git_status_porcelain(review_wt)
                _cleanup_worktree(resolved_repo, review_wt)

        review_content = stdout_text if stdout_text.strip() else stderr_text
        _atomic_write_text(review_path, review_content)

        repo_untouched = review_wt_clean
        if is_git_repo and resolved_repo is not None:
            after_head = _git_head(resolved_repo)
            after_status = _git_status_porcelain(resolved_repo)
            after_diff = hashlib.sha256(
                _git_run(resolved_repo, "diff", "HEAD").stdout.encode("utf-8", errors="replace")
            ).hexdigest()
            repo_untouched = (
                review_wt_clean
                and (after_head == before_head)
                and (after_status == before_status)
                and (after_diff == before_diff)
            )
            if not repo_untouched and not run_error:
                run_error = "Read-only review modified source_repo"

        combined_out = (stdout_text + ("\n" + stderr_text if stderr_text else "")).strip()
        result: dict[str, Any] = {
            "ok": (returncode == 0) and repo_untouched and not run_error,
            "mode": "review",
            "runner": selected_runner,
            "source_repo": str(resolved_repo or ""),
            "review_path": str(review_path),
            "prompt_file": str(prompt_file),
            "output_tail": combined_out[-4000:],
            "review": review_content,
            "content": review_content,
            "returncode": returncode,
            "repo_untouched": repo_untouched,
            "bundle": dict(bundle_paths),
        }
        if run_error:
            result["error"] = run_error
        _save_result_json(retro_dir / "review-result.json", result)
        return result

    # ------------------------------------------------------------------
    # Mode: fix (isolated git worktree + independent verification gate)
    # ------------------------------------------------------------------
    fix_result_path = retro_dir / "fix-result.json"
    if resolved_repo is None or not resolved_repo.is_dir():
        res = {
            "ok": False,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo or ""),
            "changed": False,
            "verified": False,
            "applied": False,
            "error": "Could not resolve herdr-flow source repository (pass --hflow-repo or set HFLOW_SOURCE_REPO)",
            "prompt_file": str(prompt_file),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    base_head = _git_head(resolved_repo)
    if not base_head:
        res = {
            "ok": False,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo),
            "changed": False,
            "verified": False,
            "applied": False,
            "error": f"source_repo is not a valid git repository with commits: {resolved_repo}",
            "prompt_file": str(prompt_file),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    retro_id = str(report.get("retro_id") or f"retro-{uuid.uuid4().hex[:6]}")
    raw_suffix = retro_id.removeprefix("retro-")
    suffix = re.sub(r"[^a-zA-Z0-9._-]", "-", raw_suffix).strip("-") or uuid.uuid4().hex[:8]
    branch = f"hf-retro-fix-{suffix}"
    if _git_run(resolved_repo, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}").returncode == 0:
        branch = f"hf-retro-fix-{suffix}-{uuid.uuid4().hex[:4]}"

    worktree_dir = retro_dir / "worktree"
    if worktree_dir.exists():
        worktree_dir = retro_dir / f"worktree-{uuid.uuid4().hex[:6]}"

    wt_add = _git_run(resolved_repo, "worktree", "add", "-b", branch, str(worktree_dir), "HEAD")
    if wt_add.returncode != 0:
        detail = (wt_add.stderr or wt_add.stdout).strip()
        res = {
            "ok": False,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo),
            "changed": False,
            "verified": False,
            "applied": False,
            "error": f"Failed to create isolated git worktree: {detail}",
            "prompt_file": str(prompt_file),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    # Execute retro fix agent inside isolated worktree
    try:
        agent_proc = subprocess.run(
            cmd,
            cwd=str(worktree_dir),
            env=agent_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=timeout_secs,
            check=False,
        )
        agent_stdout = agent_proc.stdout or ""
        agent_stderr = agent_proc.stderr or ""
        agent_rc = int(agent_proc.returncode)
        agent_error = ""
    except subprocess.TimeoutExpired as exc:
        agent_stdout = (exc.stdout or "") if isinstance(exc.stdout, str) else (exc.stdout or b"").decode("utf-8", errors="replace")
        agent_stderr = (exc.stderr or "") if isinstance(exc.stderr, str) else (exc.stderr or b"").decode("utf-8", errors="replace")
        agent_rc = -1
        agent_error = f"Retro fix agent timed out after {timeout_secs}s"
    except OSError as exc:
        agent_stdout = ""
        agent_stderr = str(exc)
        agent_rc = -1
        agent_error = f"Failed to execute retro fix agent: {exc}"

    agent_combined = (agent_stdout + ("\n" + agent_stderr if agent_stderr else "")).strip()
    _atomic_write_text(retro_dir / "agy-fix.log", agent_combined + ("\n" if agent_combined else ""))

    porcelain = _git_status_porcelain(worktree_dir)
    wt_head = _git_head(worktree_dir)
    has_changes = bool(porcelain) or (bool(wt_head) and wt_head != base_head)

    if agent_rc != 0 or agent_error:
        err_msg = agent_error or f"Retro fix agent exited with code {agent_rc}"
        if not has_changes:
            _cleanup_worktree(resolved_repo, worktree_dir, delete_branch=branch)
            res = {
                "ok": False,
                "mode": "fix",
                "runner": selected_runner,
                "source_repo": str(resolved_repo),
                "changed": False,
                "verified": False,
                "applied": False,
                "returncode": agent_rc,
                "output_tail": agent_combined[-4000:],
                "error": err_msg,
                "prompt_file": str(prompt_file),
                "fix_result_path": str(fix_result_path),
                "bundle": dict(bundle_paths),
            }
        else:
            res = {
                "ok": False,
                "mode": "fix",
                "runner": selected_runner,
                "source_repo": str(resolved_repo),
                "changed": True,
                "verified": False,
                "applied": False,
                "worktree": str(worktree_dir),
                "branch": branch,
                "returncode": agent_rc,
                "output_tail": agent_combined[-4000:],
                "error": err_msg,
                "prompt_file": str(prompt_file),
                "fix_result_path": str(fix_result_path),
                "bundle": dict(bundle_paths),
            }
        _save_result_json(fix_result_path, res)
        return res

    if not has_changes:
        _cleanup_worktree(resolved_repo, worktree_dir, delete_branch=branch)
        res = {
            "ok": True,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo),
            "changed": False,
            "verified": True,
            "applied": False,
            "summary": "No source changes needed",
            "output_tail": agent_combined[-4000:],
            "prompt_file": str(prompt_file),
            "fix_result_path": str(fix_result_path),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    # Independent hard verification inside the isolated worktree
    verify_cmd = [sys.executable, "scripts/check.py", "--tier", "l0", "--build-verify"]
    verify_env = _clean_agent_env(strip_pythonpath=True, worker=False, review_worker=False)
    try:
        vproc = subprocess.run(
            verify_cmd,
            cwd=str(worktree_dir),
            env=verify_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=timeout_secs,
            check=False,
        )
        verify_out = ((vproc.stdout or "") + ("\n" + vproc.stderr if vproc.stderr else "")).strip()
        verify_rc = int(vproc.returncode)
    except subprocess.TimeoutExpired as exc:
        out_s = (exc.stdout or "") if isinstance(exc.stdout, str) else (exc.stdout or b"").decode("utf-8", errors="replace")
        err_s = (exc.stderr or "") if isinstance(exc.stderr, str) else (exc.stderr or b"").decode("utf-8", errors="replace")
        verify_out = (out_s + "\n" + err_s + f"\nVerification timed out after {timeout_secs}s").strip()
        verify_rc = -1
    except OSError as exc:
        verify_out = f"Verification failed to launch: {exc}"
        verify_rc = -1

    _atomic_write_text(retro_dir / "verify.log", verify_out + ("\n" if verify_out else ""))
    verify_tail = verify_out[-4000:]

    if verify_rc != 0:
        diff_parts = []
        dstat = _git_run(worktree_dir, "diff", "--stat")
        if dstat.returncode == 0 and dstat.stdout.strip():
            diff_parts.append(dstat.stdout.strip())
        if porcelain:
            diff_parts.append(porcelain)
        res = {
            "ok": False,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo),
            "changed": True,
            "verified": False,
            "applied": False,
            "worktree": str(worktree_dir),
            "branch": branch,
            "verify_returncode": verify_rc,
            "verify_output_tail": verify_tail,
            "diff_stat": "\n".join(diff_parts).strip(),
            "prompt_file": str(prompt_file),
            "fix_result_path": str(fix_result_path),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    # Verification passed: commit inside worktree if working tree has uncommitted changes
    if _git_status_porcelain(worktree_dir):
        add_res = _git_run(worktree_dir, "add", "-A")
        if add_res.returncode != 0:
            res = {
                "ok": False,
                "mode": "fix",
                "runner": selected_runner,
                "source_repo": str(resolved_repo),
                "changed": True,
                "verified": True,
                "applied": False,
                "worktree": str(worktree_dir),
                "branch": branch,
                "error": f"git add failed: {(add_res.stderr or add_res.stdout).strip()}",
                "verify_output_tail": verify_tail,
                "prompt_file": str(prompt_file),
                "fix_result_path": str(fix_result_path),
                "bundle": dict(bundle_paths),
            }
            _save_result_json(fix_result_path, res)
            return res

        commit_args: list[str] = []
        if not _git_has_identity(worktree_dir):
            commit_args.extend(["-c", "user.name=hflow-retro", "-c", "user.email=hflow-retro@example.invalid"])
        commit_args.extend(["commit", "-m", f"fix(retro): automated self-repair from {retro_id}"])
        commit_res = _git_run(worktree_dir, *commit_args)
        if commit_res.returncode != 0:
            res = {
                "ok": False,
                "mode": "fix",
                "runner": selected_runner,
                "source_repo": str(resolved_repo),
                "changed": True,
                "verified": True,
                "applied": False,
                "worktree": str(worktree_dir),
                "branch": branch,
                "error": f"git commit failed: {(commit_res.stderr or commit_res.stdout).strip()}",
                "verify_output_tail": verify_tail,
                "prompt_file": str(prompt_file),
                "fix_result_path": str(fix_result_path),
                "bundle": dict(bundle_paths),
            }
            _save_result_json(fix_result_path, res)
            return res

    commit_sha = _git_head(worktree_dir)
    diff_stat_res = _git_run(worktree_dir, "diff", "--stat", f"{base_head}..{commit_sha}")
    diff_stat = diff_stat_res.stdout.strip() if diff_stat_res.returncode == 0 else ""

    next_cmd = (
        f"git -C {shlex.quote(str(resolved_repo))} merge --ff-only {branch} "
        f"&& {shlex.quote(str(resolved_repo / 'scripts/install.sh'))}"
    )

    if not apply_fix:
        # Remove temporary worktree directory while preserving the verified commit on `branch`.
        _cleanup_worktree(resolved_repo, worktree_dir, delete_branch="")
        res = {
            "ok": True,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo),
            "changed": True,
            "verified": True,
            "applied": False,
            "branch": branch,
            "commit_sha": commit_sha,
            "diff_stat": diff_stat,
            "next_cmd": next_cmd,
            "verify_output_tail": verify_tail,
            "prompt_file": str(prompt_file),
            "fix_result_path": str(fix_result_path),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    # apply_fix=True: verify source_repo is on 'main' and completely clean before merging
    cur_branch_res = _git_run(resolved_repo, "symbolic-ref", "--short", "HEAD")
    cur_branch = cur_branch_res.stdout.strip() if cur_branch_res.returncode == 0 else ""
    if cur_branch != "main":
        _cleanup_worktree(resolved_repo, worktree_dir, delete_branch="")
        res = {
            "ok": False,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo),
            "changed": True,
            "verified": True,
            "applied": False,
            "installed": False,
            "branch": branch,
            "commit_sha": commit_sha,
            "diff_stat": diff_stat,
            "next_cmd": next_cmd,
            "error": f"source_repo must be on branch 'main' for --apply (current: {cur_branch or 'detached'})",
            "verify_output_tail": verify_tail,
            "prompt_file": str(prompt_file),
            "fix_result_path": str(fix_result_path),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    if _git_status_porcelain(resolved_repo):
        _cleanup_worktree(resolved_repo, worktree_dir, delete_branch="")
        res = {
            "ok": False,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo),
            "changed": True,
            "verified": True,
            "applied": False,
            "installed": False,
            "branch": branch,
            "commit_sha": commit_sha,
            "diff_stat": diff_stat,
            "next_cmd": next_cmd,
            "error": "source_repo has uncommitted changes",
            "verify_output_tail": verify_tail,
            "prompt_file": str(prompt_file),
            "fix_result_path": str(fix_result_path),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    # Remove temp worktree cleanly before merging and deleting branch
    _cleanup_worktree(resolved_repo, worktree_dir, delete_branch="")

    pre_merge_head = _git_head(resolved_repo)
    non_ff_merged = False
    merge_res = _git_run(resolved_repo, "merge", "--ff-only", "--", branch)
    if merge_res.returncode != 0:
        merge_args: list[str] = []
        if not _git_has_identity(resolved_repo):
            merge_args.extend(["-c", "user.name=hflow-retro", "-c", "user.email=hflow-retro@example.invalid"])
        merge_args.extend(["merge", "--no-ff", "-m", f"fix(retro): merge {branch} ({retro_id})", "--", branch])
        merge_res = _git_run(resolved_repo, *merge_args)
        if merge_res.returncode != 0:
            _git_run(resolved_repo, "merge", "--abort")
            res = {
                "ok": False,
                "mode": "fix",
                "runner": selected_runner,
                "source_repo": str(resolved_repo),
                "changed": True,
                "verified": True,
                "applied": False,
                "installed": False,
                "branch": branch,
                "commit_sha": commit_sha,
                "diff_stat": diff_stat,
                "error": f"Failed to merge {branch}: {(merge_res.stderr or merge_res.stdout).strip()}",
                "verify_output_tail": verify_tail,
                "prompt_file": str(prompt_file),
                "fix_result_path": str(fix_result_path),
                "bundle": dict(bundle_paths),
            }
            _save_result_json(fix_result_path, res)
            return res
        non_ff_merged = True

    if non_ff_merged:
        # main advanced while repairing; re-verify the combined tree before installing.
        post_vproc = subprocess.run(
            verify_cmd,
            cwd=str(resolved_repo),
            env=verify_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=timeout_secs,
            check=False,
        )
        post_out = ((post_vproc.stdout or "") + ("\n" + post_vproc.stderr if post_vproc.stderr else "")).strip()
        if post_vproc.returncode != 0:
            if pre_merge_head:
                _git_run(resolved_repo, "reset", "--hard", pre_merge_head)
            res = {
                "ok": False,
                "mode": "fix",
                "runner": selected_runner,
                "source_repo": str(resolved_repo),
                "changed": True,
                "verified": False,
                "applied": False,
                "installed": False,
                "branch": branch,
                "commit_sha": commit_sha,
                "diff_stat": diff_stat,
                "error": "Post-merge verification failed after main advanced; merge rolled back",
                "verify_output_tail": post_out[-4000:],
                "prompt_file": str(prompt_file),
                "fix_result_path": str(fix_result_path),
                "bundle": dict(bundle_paths),
            }
            _save_result_json(fix_result_path, res)
            return res

    merged_sha = _git_head(resolved_repo)

    # Rebuild & install single-file hflow binary with --verify
    install_cmd = [sys.executable, "scripts/build.py", "--install", "--verify"]
    install_env = _clean_agent_env(strip_pythonpath=True, worker=False, review_worker=False)
    try:
        iproc = subprocess.run(
            install_cmd,
            cwd=str(resolved_repo),
            env=install_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=timeout_secs,
            check=False,
        )
        install_out = ((iproc.stdout or "") + ("\n" + iproc.stderr if iproc.stderr else "")).strip()
        install_rc = int(iproc.returncode)
    except subprocess.TimeoutExpired as exc:
        out_s = (exc.stdout or "") if isinstance(exc.stdout, str) else (exc.stdout or b"").decode("utf-8", errors="replace")
        err_s = (exc.stderr or "") if isinstance(exc.stderr, str) else (exc.stderr or b"").decode("utf-8", errors="replace")
        install_out = (out_s + "\n" + err_s + f"\nInstall timed out after {timeout_secs}s").strip()
        install_rc = -1
    except OSError as exc:
        install_out = f"Install failed to launch: {exc}"
        install_rc = -1

    _atomic_write_text(retro_dir / "install.log", install_out + ("\n" if install_out else ""))
    install_tail = install_out[-4000:]

    if install_rc != 0:
        rolled_back = False
        rollback_detail = ""
        if pre_merge_head:
            reset_res = _git_run(resolved_repo, "reset", "--hard", pre_merge_head)
            rolled_back = reset_res.returncode == 0
            if not rolled_back:
                rollback_detail = (reset_res.stderr or reset_res.stdout).strip()
        if rolled_back:
            install_err = (
                f"scripts/build.py --install --verify failed (rc={install_rc}); "
                f"rolled back main to {pre_merge_head[:12]} (branch {branch} preserved)"
            )
        else:
            suffix_detail = f": {rollback_detail}" if rollback_detail else ""
            install_err = (
                f"scripts/build.py --install --verify failed (rc={install_rc}); "
                f"rollback to {pre_merge_head[:12] or 'pre-merge HEAD'} failed{suffix_detail}"
            )
        res = {
            "ok": False,
            "mode": "fix",
            "runner": selected_runner,
            "source_repo": str(resolved_repo),
            "changed": True,
            "verified": True,
            "applied": not rolled_back,
            "installed": False,
            "rolled_back": rolled_back,
            "branch": branch,
            "commit_sha": commit_sha if rolled_back else merged_sha,
            "diff_stat": diff_stat,
            "next_cmd": next_cmd,
            "error": install_err,
            "verify_output_tail": verify_tail,
            "install_output_tail": install_tail,
            "prompt_file": str(prompt_file),
            "fix_result_path": str(fix_result_path),
            "bundle": dict(bundle_paths),
        }
        _save_result_json(fix_result_path, res)
        return res

    # Delete temporary branch after successful merge & install
    del_res = _git_run(resolved_repo, "branch", "-d", "--", branch)
    if del_res.returncode != 0:
        _git_run(resolved_repo, "branch", "-D", "--", branch)

    res = {
        "ok": True,
        "mode": "fix",
        "runner": selected_runner,
        "source_repo": str(resolved_repo),
        "changed": True,
        "verified": True,
        "applied": True,
        "installed": True,
        "commit_sha": merged_sha,
        "diff_stat": diff_stat,
        "verify_output_tail": verify_tail,
        "install_output_tail": install_tail,
        "prompt_file": str(prompt_file),
        "fix_result_path": str(fix_result_path),
        "bundle": dict(bundle_paths),
    }
    _save_result_json(fix_result_path, res)
    return res
