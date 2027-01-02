"""Production worker execution through Herdr, headless runners and SSH/tmux."""

from __future__ import annotations

import inspect
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from dataclasses import replace
from typing import Any

from . import contracts, memory as memory_ops, model_stack, resources, v1_driver
from .comms import EventComms
from .contracts import (
    AuditVerdict, ENV_HFLOW_LEDGER_DB, ENV_HFLOW_PROFILE, ExecutionSpec, FleetNode, VerifyResult,
    WorkerIdentity, new_id,
)
from .fleet import GitBranchHub, RemoteTmuxExecutor, select_node
from .formations import WorkerTask
from .ledger import Ledger, LedgerError
from .memory import SharedMemory
from .qa_closeout import runner_family
from .resources import ResourceManager

_REAL_TIME_SLEEP = time.sleep
_REAL_POPEN = subprocess.Popen
_FAST_ABORT_CLOSE_WORKERS = 8


class _PromotedWorktreeProtectedError(RuntimeError):
    """Raised when a worktree holds a ledger-recorded promoted research destination."""


def _wait_or_sleep(stop_event: threading.Event | None, seconds: float) -> bool:
    """Sleep up to ``seconds``, waking immediately on abort while preserving patched ``time.sleep`` tests."""
    if stop_event is not None and stop_event.is_set():
        return True
    if seconds <= 0:
        return False
    if stop_event is None or time.sleep is not _REAL_TIME_SLEEP:
        time.sleep(seconds)
        return bool(stop_event is not None and stop_event.is_set())
    return stop_event.wait(seconds)


def _git(work_dir: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", work_dir, *args],
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120,
    )


def _git_output(work_dir: str, *args: str) -> str:
    result = _git(work_dir, *args)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"git {args[0]} failed")
    return result.stdout.strip()


def _require_ok(result: dict, operation: str) -> None:
    if result.get("ok") is not True:
        raise RuntimeError(f"{operation}: {result.get('error') or 'failed'}")


def _round_index(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        return 1
    try:
        return int(value)
    except ValueError:
        return 1


def _safe_log_component(value: object, fallback: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_-]", "-", str(value or "")).strip("-")
    return cleaned or fallback


def _inspect_audit_diff_scale(audit_dir: str, diff_base: str, subject_sha: str) -> dict[str, Any]:
    """Measure the audited diff and build a non-blocking oversized-diff notice.

    Never raises: an unreadable repository or empty range yields ``oversized=False``.
    """
    empty: dict[str, Any] = {
        "total_lines": 0, "file_count": 0, "max_file": "", "max_file_lines": 0,
        "oversized": False, "warning": "",
    }
    subject = str(subject_sha or "").strip()
    if not audit_dir or not subject:
        return empty
    try:
        result = None
        base = str(diff_base or "").strip()
        if base:
            verified = _git(audit_dir, "rev-parse", "--verify", "--quiet", f"{base}^{{commit}}")
            if verified.returncode == 0:
                result = _git(audit_dir, "diff", "--numstat", f"{base}..{subject}")
        if result is None or result.returncode != 0:
            result = _git(audit_dir, "show", "--numstat", "--format=", subject)
    except (OSError, subprocess.SubprocessError, ValueError):
        return empty
    if result is None or result.returncode != 0:
        return empty
    total_lines = 0
    file_count = 0
    max_file = ""
    max_file_lines = 0
    for line in result.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        added_raw, deleted_raw = parts[0].strip(), parts[1].strip()
        # Binary entries report "-" and carry no line counts.
        if not added_raw.isdigit() or not deleted_raw.isdigit():
            continue
        changed = int(added_raw) + int(deleted_raw)
        path = parts[-1].strip()
        file_count += 1
        total_lines += changed
        if changed > max_file_lines:
            max_file, max_file_lines = path, changed
    total_threshold = contracts.AUDIT_OVERSIZED_DIFF_TOTAL_LINES
    file_threshold = contracts.AUDIT_OVERSIZED_DIFF_FILE_LINES
    oversized = total_lines > total_threshold or max_file_lines > file_threshold
    warning = (
        f"Oversized diff notice: {total_lines} lines changed across {file_count} file(s) "
        f"(largest file: {max_file} with {max_file_lines} lines; thresholds: "
        f">{total_threshold} total or >{file_threshold} per file). "
        "Consider splitting into smaller PRs for higher-signal review."
        if oversized
        else ""
    )
    return {
        "total_lines": total_lines, "file_count": file_count,
        "max_file": max_file, "max_file_lines": max_file_lines,
        "oversized": oversized, "warning": warning,
    }


class HerdrFleetWorkerExecutor:
    """Execute worker attempts and keep ownership of their ephemeral resources."""

    _inspect_audit_diff_scale = staticmethod(_inspect_audit_diff_scale)

    def __init__(
        self,
        spec: ExecutionSpec,
        *,
        ledger: Ledger | None = None,
        comms: EventComms | None = None,
        memory: SharedMemory | None = None,
        resources: ResourceManager | None = None,
        fleet_nodes: list[FleetNode] | None = None,
        isolation: str | None = None,
        view: str | None = None,
    ):
        self.spec = spec
        self.ledger = ledger or Ledger()
        self.comms = comms or EventComms(self.ledger)
        self.memory = memory or SharedMemory(self.ledger, self.comms)
        self.resources = resources or ResourceManager(self.ledger)
        self.fleet_nodes = fleet_nodes or []
        self.isolation = isolation or spec.isolation
        self.view = view if view is not None else getattr(spec, "view", "auto")
        self.temp_dirs: list[str] = []
        self.git_hub = GitBranchHub(spec.fleet.git_hub_host, spec.fleet.git_hub_base)
        self.remote_tmux = RemoteTmuxExecutor()
        self._workers: list[dict] = []
        self._worktrees: dict[str, str] = {}
        self._worktree_meta: dict[str, tuple[str, str, str]] = {}
        self._groups: dict[tuple[str, str], dict] = {}
        self._lock = threading.RLock()
        self._state_cv = threading.Condition(self._lock)
        self._ui_lock = threading.RLock()
        self._procs_lock = threading.Lock()
        self._active_procs: dict[int, Any] = {}
        self._abort_event = threading.Event()

    def signal_abort(self) -> None:
        """Set the abort flag only. Safe inside an OS signal handler (no locks)."""
        self._abort_event.set()

    def request_abort(self) -> None:
        """Signal all in-flight worker waits/spawns to abort and kill live subprocesses."""
        self.signal_abort()
        self._kill_active_procs()
        with self._state_cv:
            self._state_cv.notify_all()

    def is_aborted(self) -> bool:
        return self._abort_event.is_set()

    def _track_proc(self, proc: Any) -> None:
        if proc is None:
            return
        with self._procs_lock:
            self._active_procs[id(proc)] = proc

    def _untrack_proc(self, proc: Any) -> None:
        if proc is None:
            return
        with self._procs_lock:
            self._active_procs.pop(id(proc), None)

    def _kill_active_procs(self) -> None:
        """Best-effort SIGKILL of every tracked verify/audit/headless process group."""
        with self._procs_lock:
            procs = list(self._active_procs.values())
        for proc in procs:
            pid = getattr(proc, "pid", None)
            if not isinstance(pid, int) or pid <= 0:
                continue
            try:
                os.killpg(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                pass

    @staticmethod
    def _json_event_error_text(event: dict[str, Any]) -> str:
        """Collect quota-relevant strings from a non-assistant JSON/JSONL event."""
        parts: list[str] = []
        ev_type = str(event.get("type") or "")
        if ev_type:
            parts.append(ev_type)
        def _collect_error_value(val: Any, depth: int = 0) -> None:
            if depth > 4 or val is None or isinstance(val, bool):
                return
            if isinstance(val, str):
                if val.strip():
                    parts.append(val)
            elif isinstance(val, int):
                parts.append(str(val))
            elif isinstance(val, list):
                for entry in val:
                    _collect_error_value(entry, depth + 1)
            elif isinstance(val, dict):
                for k in (
                    "error", "errors", "short_error", "message", "reason", "detail",
                    "subtype", "code", "type", "text",
                ):
                    if k in val:
                        _collect_error_value(val[k], depth + 1)

        for key in ("error", "errors", "short_error", "message", "reason", "detail", "subtype", "code"):
            if key in event:
                _collect_error_value(event.get(key), depth=0)
        item = event.get("item")
        if isinstance(item, dict):
            item_type = str(item.get("type") or "")
            if item_type:
                parts.append(item_type)
            for key in ("error", "errors", "short_error", "message", "text", "reason", "code"):
                if key in item:
                    _collect_error_value(item.get(key), depth=0)
        return " ".join(parts)

    @staticmethod
    def _reject_json_constant(token: str) -> Any:
        raise ValueError(f"Non-RFC8259 JSON constant: {token}")

    @staticmethod
    def _is_errorish_json_event(event: dict[str, Any]) -> bool:
        ev_type = str(event.get("type") or "").strip().lower()
        item = event.get("item") if isinstance(event.get("item"), dict) else {}
        item_type = str(item.get("type") or "").strip().lower()
        if ev_type in {"assistant", "user", "system", "init", "thread.started", "turn.started", "item.started"}:
            return False
        if ev_type == "item.completed" and item_type == "agent_message":
            return False
        return (
            ev_type in {"error", "turn.failed", "rate_limit", "rate_limit_event"}
            or "rate_limit" in ev_type
            or ev_type.endswith(".failed")
            or ev_type.endswith("_failed")
            or bool(event.get("is_error"))
            or item_type in {"error", "turn.failed"}
            or (ev_type == "result" and bool(event.get("is_error") or event.get("error") or event.get("errors")))
            or (not ev_type and bool(event.get("error") or event.get("short_error")))
        )

    _NON_ERROR_JSONL_MARKERS = (
        '"command_execution"',
        '"aggregated_output"',
        '"agent_message"',
        '"type":"item.completed"',
        '"type": "item.completed"',
        '"type":"item.started"',
        '"type": "item.started"',
        '"type":"assistant"',
        '"type": "assistant"',
        '"type":"thread.started"',
        '"type": "thread.started"',
        '"type":"turn.started"',
        '"type": "turn.started"',
    )
    _ERROR_JSONL_MARKERS = (
        '"type":"error"',
        '"type": "error"',
        '"type":"turn.failed"',
        '"type": "turn.failed"',
        '"is_error":true',
        '"is_error": true',
        '"short_error"',
    )

    _JSON_OUTSIDE_STR_CHARS = frozenset('{}[]:," \t\r\n0123456789.-+eEtruefalsn')
    _JSON_NUMBER_RE = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?", re.ASCII)
    _JSON_NUM_PREFIX_RE = re.compile(
        r"-(?:(?:0|[1-9][0-9]*)(?:\.[0-9]*)?(?:[eE][+-]?[0-9]*)?)?"
        r"|(?:0|[1-9][0-9]*)(?:\.[0-9]*)?(?:[eE][+-]?[0-9]*)?",
        re.ASCII,
    )
    _JSON_NUM_SPAN_RE = re.compile(r"[-0-9.+eE]+", re.ASCII)

    @staticmethod
    def _scan_json_string_end(s: str, pos: int) -> int:
        """Given s[pos] == '\"', return index just past the closing quote, or -1."""
        n = len(s)
        pos += 1
        while pos < n:
            ch = s[pos]
            if ch == "\\":
                pos += 2
                continue
            if ch == '"':
                return pos + 1
            pos += 1
        return -1

    @classmethod
    def _parse_json_lines_iterative(
        cls,
        raw_lines: list[str],
        start: int,
        block_skip: list[bool] | None = None,
        *,
        max_keep_depth: int = 8,
        max_lines: int | None = None,
        unclosable_out: set[int] | None = None,
    ) -> tuple[Any | None, int, str]:
        """Unified strict RFC 8259 incremental line-by-line JSON parser (zero recursion, amortized O(chars)).

        Validates strict RFC 8259 grammar across single-line or arbitrarily terminal-wrapped JSON
        objects/arrays while materializing containers up to ``max_keep_depth``. On syntax error or
        unclosed EOF, records provably failing interior opening lines in ``unclosable_out`` so
        nested malformed streams never degrade to O(N^2).
        """
        n = len(raw_lines)
        limit = n if max_lines is None else min(n, start + max_lines)
        # Frame: [bracket_ch, container_or_None, state, pending_key, open_line_idx]
        # States: 0=OBJ_START, 1=OBJ_KEY, 2=OBJ_COLON, 3=OBJ_VAL, 4=OBJ_NEXT, 5=ARR_START, 6=ARR_VAL, 7=ARR_NEXT
        stack: list[list[Any]] = []
        has_root = False
        root_val: Any = None
        in_str = False
        str_escape = False
        str_for_key = False
        str_open_line = -1
        str_parts: list[str] = []
        in_num = False
        num_parts: list[str] = []
        pending_tok = ""
        buf_parts: list[str] = []
        syntax_error = False
        collided_str_open_line: int | None = None
        wrapped_str_closes_since_reset = 0
        first_popped_error_child_line: int | None = None
        first_popped_error_child_depth = -1
        num_re = cls._JSON_NUMBER_RE
        num_span_re = cls._JSON_NUM_SPAN_RE

        def _record_popped_child(frame: list[Any], col: int) -> None:
            nonlocal first_popped_error_child_line, first_popped_error_child_depth
            ol = frame[4]
            if ol > start and (not stack or stack[-1][4] != ol):
                if col >= last_non_ws_col:
                    fval = frame[1]
                    has_err = False
                    if isinstance(fval, dict):
                        has_err = cls._is_errorish_json_event(fval)
                    elif isinstance(fval, list):
                        has_err = any(
                            isinstance(el, dict) and cls._is_errorish_json_event(el)
                            for el in fval
                        )
                    if has_err and (first_popped_error_child_line is None or ol < first_popped_error_child_line):
                        first_popped_error_child_line = ol
                        first_popped_error_child_depth = len(stack)
                if unclosable_out is not None and col < last_non_ws_col:
                    unclosable_out.add(ol)

        def _attach(val: Any) -> bool:
            nonlocal has_root, root_val
            if not stack:
                if has_root:
                    return False
                root_val = val
                has_root = True
                return True
            top = stack[-1]
            if top[0] == "{":
                if top[2] != 3:
                    return False
                if top[1] is not None and top[3] is not None:
                    top[1][top[3]] = val
                top[3] = None
                top[2] = 4
                return True
            if top[2] not in (5, 6):
                return False
            if top[1] is not None:
                top[1].append(val)
            top[2] = 7
            return True

        def _finish_number(tok: str) -> bool:
            if not num_re.fullmatch(tok):
                return False
            if len(stack) <= max_keep_depth:
                try:
                    nval: Any = json.loads(tok)
                except ValueError:
                    # Valid RFC 8259 integer exceeding Python's int_max_str_digits (>4300 digits).
                    nval = None
            else:
                nval = None
            return _attach(nval)

        idx = start
        while idx < limit:
            if idx > start and block_skip is not None and block_skip[idx]:
                break
            entered_clean = (not in_str) and (not in_num) and (not pending_tok)
            raw_seg = raw_lines[idx].rstrip("\r\n")
            buf_parts.append(raw_seg)
            seg = (pending_tok + raw_seg) if pending_tok else raw_seg
            pending_tok = ""
            sn = len(seg)
            last_non_ws_col = len(seg.rstrip(" \t\r\n")) - 1
            first_non_ws_col = sn - len(seg.lstrip(" \t\r\n")) if entered_clean else -1
            pos = 0

            while pos < sn:
                if in_str:
                    # Continue an open double-quoted JSON string across terminal-wrapped lines.
                    s_start = pos
                    closed_at = -1
                    while pos < sn:
                        c = seg[pos]
                        if str_escape:
                            str_escape = False
                            pos += 1
                            continue
                        if c == "\\":
                            str_escape = True
                            pos += 1
                            continue
                        if c == '"':
                            closed_at = pos
                            pos += 1
                            break
                        pos += 1
                    if closed_at < 0:
                        str_parts.append(seg[s_start:])
                        break
                    if idx > str_open_line >= start:
                        wrapped_str_closes_since_reset += 1
                        if collided_str_open_line is None:
                            collided_str_open_line = str_open_line
                    str_parts.append(seg[s_start:closed_at + 1])
                    raw_str_tok = "".join(str_parts)
                    str_parts.clear()
                    in_str = False
                    str_escape = False
                    try:
                        decoded_str = json.loads(raw_str_tok)
                    except ValueError:
                        syntax_error = True
                        break
                    if str_for_key:
                        top = stack[-1]
                        top[3] = decoded_str if top[1] is not None else None
                        top[2] = 2
                        str_for_key = False
                    else:
                        if not _attach(decoded_str if len(stack) <= max_keep_depth else None):
                            syntax_error = True
                            break
                    continue

                if in_num:
                    # Continue an open wrapped number token in O(len(seg)) without prefix copying.
                    ms = num_span_re.match(seg, pos)
                    if ms:
                        num_parts.append(ms.group(0))
                        pos = ms.end()
                        if pos == sn:
                            if (
                                idx + 1 < limit
                                and (block_skip is None or not block_skip[idx + 1])
                                and raw_lines[idx + 1]
                                and raw_lines[idx + 1][0] in "0123456789.+-eE"
                            ):
                                break
                            if idx + 1 == limit and cls._JSON_NUM_PREFIX_RE.fullmatch("".join(num_parts)):
                                break
                    full_num = "".join(num_parts)
                    num_parts.clear()
                    in_num = False
                    if not _finish_number(full_num):
                        syntax_error = True
                        break
                    continue

                while pos < sn and seg[pos] in " \t\r\n":
                    pos += 1
                if pos >= sn:
                    break
                ch = seg[pos]
                if not stack:
                    if has_root:
                        syntax_error = True
                        break
                else:
                    top = stack[-1]
                    st = top[2]
                    if top[0] == "{":
                        if st == 0:  # OBJ_START
                            if ch == "}":
                                col = pos
                                pos += 1
                                frame = stack.pop()
                                _record_popped_child(frame, col)
                                if not _attach(frame[1]):
                                    syntax_error = True
                                    break
                                if not stack and has_root:
                                    if col >= last_non_ws_col:
                                        if isinstance(root_val, (dict, list)):
                                            return root_val, idx + 1, "".join(buf_parts).strip()
                                        syntax_error = True
                                        break
                                    syntax_error = True
                                    break
                                continue
                            if ch != '"':
                                syntax_error = True
                                break
                            k_end = cls._scan_json_string_end(seg, pos)
                            if k_end < 0:
                                in_str = True
                                str_for_key = True
                                str_open_line = idx
                                str_escape = False
                                str_parts = [seg[pos:]]
                                bs = 0
                                j = sn - 1
                                while j > pos and seg[j] == "\\":
                                    bs += 1
                                    j -= 1
                                str_escape = (bs % 2) == 1
                                break
                            try:
                                key = json.loads(seg[pos:k_end])
                            except ValueError:
                                syntax_error = True
                                break
                            top[3] = key if top[1] is not None else None
                            top[2] = 2
                            pos = k_end
                            continue
                        if st == 1:  # OBJ_KEY
                            if ch != '"':
                                syntax_error = True
                                break
                            k_end = cls._scan_json_string_end(seg, pos)
                            if k_end < 0:
                                in_str = True
                                str_for_key = True
                                str_open_line = idx
                                str_parts = [seg[pos:]]
                                bs = 0
                                j = sn - 1
                                while j > pos and seg[j] == "\\":
                                    bs += 1
                                    j -= 1
                                str_escape = (bs % 2) == 1
                                break
                            try:
                                key = json.loads(seg[pos:k_end])
                            except ValueError:
                                syntax_error = True
                                break
                            top[3] = key if top[1] is not None else None
                            top[2] = 2
                            pos = k_end
                            continue
                        if st == 2:  # OBJ_COLON
                            if ch != ":":
                                syntax_error = True
                                break
                            pos += 1
                            top[2] = 3
                            continue
                        if st == 4:  # OBJ_NEXT
                            if ch == ",":
                                pos += 1
                                top[2] = 1
                                if (
                                    first_popped_error_child_line is not None
                                    and len(stack) <= first_popped_error_child_depth
                                ):
                                    # Parent object continued to its next key: the earlier popped child
                                    # was an embedded property value of this outer object, not a
                                    # standalone trailing error event.
                                    first_popped_error_child_line = None
                                    first_popped_error_child_depth = -1
                                continue
                            if ch == "}":
                                col = pos
                                pos += 1
                                frame = stack.pop()
                                _record_popped_child(frame, col)
                                if not _attach(frame[1]):
                                    syntax_error = True
                                    break
                                if not stack and has_root:
                                    if col >= last_non_ws_col:
                                        if isinstance(root_val, (dict, list)):
                                            return root_val, idx + 1, "".join(buf_parts).strip()
                                        syntax_error = True
                                        break
                                    syntax_error = True
                                    break
                                continue
                            syntax_error = True
                            break
                    else:  # Array frame
                        if st == 5:  # ARR_START
                            if ch == "]":
                                col = pos
                                pos += 1
                                frame = stack.pop()
                                _record_popped_child(frame, col)
                                if not _attach(frame[1]):
                                    syntax_error = True
                                    break
                                if not stack and has_root:
                                    if col >= last_non_ws_col:
                                        if isinstance(root_val, (dict, list)):
                                            return root_val, idx + 1, "".join(buf_parts).strip()
                                        syntax_error = True
                                        break
                                    syntax_error = True
                                    break
                                continue
                        elif st == 7:  # ARR_NEXT
                            if ch == ",":
                                pos += 1
                                top[2] = 6
                                continue
                            if ch == "]":
                                col = pos
                                pos += 1
                                frame = stack.pop()
                                _record_popped_child(frame, col)
                                if not _attach(frame[1]):
                                    syntax_error = True
                                    break
                                if not stack and has_root:
                                    if col >= last_non_ws_col:
                                        if isinstance(root_val, (dict, list)):
                                            return root_val, idx + 1, "".join(buf_parts).strip()
                                        syntax_error = True
                                        break
                                    syntax_error = True
                                    break
                                continue
                            syntax_error = True
                            break

                # Parse a JSON value at seg[pos]
                if ch == "{":
                    keep = len(stack) < max_keep_depth
                    frame_ol = idx if (entered_clean and (pos == first_non_ws_col or (stack and stack[-1][4] == idx))) else -1
                    stack.append(["{", {} if keep else None, 0, None, frame_ol])
                    pos += 1
                    continue
                if ch == "[":
                    keep = len(stack) < max_keep_depth
                    frame_ol = idx if (entered_clean and (pos == first_non_ws_col or (stack and stack[-1][4] == idx))) else -1
                    stack.append(["[", [] if keep else None, 5, None, frame_ol])
                    pos += 1
                    continue
                if ch == '"':
                    end_s = cls._scan_json_string_end(seg, pos)
                    if end_s < 0:
                        in_str = True
                        str_for_key = False
                        str_open_line = idx
                        str_parts = [seg[pos:]]
                        bs = 0
                        j = sn - 1
                        while j > pos and seg[j] == "\\":
                            bs += 1
                            j -= 1
                        str_escape = (bs % 2) == 1
                        break
                    try:
                        sval = json.loads(seg[pos:end_s])
                    except ValueError:
                        syntax_error = True
                        break
                    pos = end_s
                    if not _attach(sval if len(stack) <= max_keep_depth else None):
                        syntax_error = True
                        break
                    collided_str_open_line = None
                    wrapped_str_closes_since_reset = 0
                    continue
                if ch in ("t", "f", "n"):
                    target, lit_val = (
                        ("true", True) if ch == "t" else (("false", False) if ch == "f" else ("null", None))
                    )
                    tlen = len(target)
                    if seg.startswith(target, pos):
                        pos += tlen
                        if not _attach(lit_val):
                            syntax_error = True
                            break
                        continue
                    rem = seg[pos:]
                    if pos + len(rem) == sn and target.startswith(rem):
                        pending_tok = rem
                        break
                    syntax_error = True
                    break
                if ch == "-" or ("0" <= ch <= "9"):
                    ms = num_span_re.match(seg, pos)
                    if not ms:
                        syntax_error = True
                        break
                    if ms.end() == sn:
                        if (
                            idx + 1 < limit
                            and (block_skip is None or not block_skip[idx + 1])
                            and raw_lines[idx + 1]
                            and raw_lines[idx + 1][0] in "0123456789.+-eE"
                        ):
                            in_num = True
                            num_parts = [ms.group(0)]
                            break
                        if idx + 1 == limit and cls._JSON_NUM_PREFIX_RE.fullmatch(ms.group(0)):
                            in_num = True
                            num_parts = [ms.group(0)]
                            break
                    pos = ms.end()
                    if not _finish_number(ms.group(0)):
                        syntax_error = True
                        break
                    continue
                syntax_error = True
                break

            if syntax_error:
                break
            idx += 1

        recovery_line: int | None = None
        used_str_recovery = False
        if first_popped_error_child_line is not None and first_popped_error_child_line > start:
            recovery_line = first_popped_error_child_line
        if (
            syntax_error
            and collided_str_open_line is not None
            and collided_str_open_line + 1 > start
            and wrapped_str_closes_since_reset <= 4
        ):
            cand = collided_str_open_line + 1
            if recovery_line is None or cand < recovery_line:
                recovery_line = cand
                used_str_recovery = True

        if unclosable_out is not None and stack:
            err_line = recovery_line if used_str_recovery else idx
            for frame in stack:
                ol = frame[4]
                if start < ol < err_line:
                    unclosable_out.add(ol)
        if recovery_line is not None:
            # Root object never closed while an independent child completed or a wrapped string
            # collided with quotes on a later line: stop at the earliest recovery point so
            # subsequent standalone 429 JSON objects are parsed cleanly.
            prefix_count = recovery_line - start
            return None, recovery_line, "".join(buf_parts[:prefix_count]).strip()
        if syntax_error:
            if idx > start and entered_clean and pos <= first_non_ws_col:
                # Error occurred at the very start of an independent line `idx`: stop before `idx`
                # so standalone `{`, JSONL events, or plain-text quota lines on `idx` are preserved.
                return None, idx, "".join(buf_parts[:-1]).strip()
            return None, idx + 1 if idx < n else idx, "".join(buf_parts).strip()
        if in_str and str_open_line >= start and idx > str_open_line + 1:
            # Unterminated string never closed through EOF: treat lines `start..str_open_line` as
            # the truncated JSON fragment so subsequent plain-text diagnostics remain scannable.
            prefix_count = (str_open_line + 1) - start
            return None, str_open_line + 1, "".join(buf_parts[:prefix_count]).strip()
        return None, idx, "".join(buf_parts).strip()

    @classmethod
    def _consume_json_object_lines(
        cls,
        raw_lines: list[str],
        start: int,
        block_skip: list[bool] | None = None,
        *,
        allow_multiline: bool = True,
        unclosable_out: set[int] | None = None,
    ) -> tuple[Any | None, int, str]:
        """Consume a single-line or arbitrarily wrapped JSON object/array starting at `raw_lines[start]`.

        Fast-paths single-line JSON via C ``json.loads`` and falls back to the strict iterative
        RFC 8259 parser for deep JSON (``RecursionError``), huge integers (``>4300`` digits),
        and terminal-wrapped multi-line events in amortized O(chars).
        """
        first = raw_lines[start].strip()
        if not first or first[0] not in "{[":
            return None, start + 1, ""
        if len(first) >= 2 and first[-1] in "}]":
            try:
                parsed = json.loads(first, parse_constant=cls._reject_json_constant)
                if isinstance(parsed, (dict, list)):
                    return parsed, start + 1, first
                return None, start + 1, ""
            except RecursionError:
                parsed_i, end_i, joined_i = cls._parse_json_lines_iterative(
                    raw_lines, start, block_skip, max_keep_depth=8, max_lines=1,
                )
                if parsed_i is not None:
                    return parsed_i, end_i, joined_i
            except ValueError:
                if len(first) > 4300:
                    parsed_i, end_i, joined_i = cls._parse_json_lines_iterative(
                        raw_lines, start, block_skip, max_keep_depth=8, max_lines=1,
                    )
                    if parsed_i is not None:
                        return parsed_i, end_i, joined_i
        if not allow_multiline:
            return None, start + 1, ""
        return cls._parse_json_lines_iterative(
            raw_lines, start, block_skip, max_keep_depth=8, unclosable_out=unclosable_out,
        )

    @classmethod
    def _prepare_quota_scan_entries(
        cls,
        text: str,
        *,
        allow_top_clipped_fence: bool = True,
    ) -> list[tuple[str, str, str]]:
        """Build a chronological list of `(kind, raw_line, scannable_text)` entries.

        `kind` is one of:
          - `"skipped"`: line inside a Markdown code fence or unified diff (never parsed as JSONL or quota)
          - `"jsonl_non_error"`: non-error Codex/CLI JSONL event or top/bottom-clipped tool/assistant fragment
          - `"jsonl_error"`: genuine JSONL error/rate-limit event
          - `"plain"`: non-blank plaintext line outside Markdown fences and unified diffs

        Preserving 1 chronological slot per non-blank event/line guarantees that trailing
        normal JSONL events naturally age out stale earlier errors from `tail_lines` windows,
        and computing `quota_block_skip_mask` BEFORE JSONL parsing guarantees fenced/diff JSON
        examples can never bypass Markdown/diff protection.
        """
        raw_lines = [v1_driver.ANSI_STRIP_RE.sub("", ln) for ln in (text or "").splitlines()]
        n = len(raw_lines)
        if n == 0:
            return []
        block_skip = resources.quota_block_skip_mask(
            raw_lines, allow_top_clipped_fence=allow_top_clipped_fence,
        )
        entries: list[tuple[str, str, str]] = []
        idx = 0
        unclosable_multiline: set[int] = set()
        checked_next_jsonl: dict[int, bool] = {}

        next_nonempty = [n] * n
        nxt_ne = n
        for i in range(n - 1, -1, -1):
            next_nonempty[i] = nxt_ne
            if raw_lines[i].strip():
                nxt_ne = i

        def _is_json_obj_start(line_idx: int) -> bool:
            ls = raw_lines[line_idx].lstrip()
            if not ls.startswith("{"):
                return False
            rest = ls[1:].lstrip()
            if rest:
                return rest.startswith(('"', "}"))
            nxt_i = next_nonempty[line_idx]
            if nxt_i >= n or block_skip[nxt_i]:
                return False
            return raw_lines[nxt_i].lstrip().startswith(('"', "}"))

        # Detect top-clipped Codex non-error JSONL tail fragments whose opening `{` scrolled off the top,
        # tolerating leading blank lines and fragments whose text happens to start with `[` (not a JSON array).
        first_idx = next((i for i in range(n) if raw_lines[i].strip()), n)
        if first_idx < n and not block_skip[first_idx]:
            first_ls = raw_lines[first_idx].lstrip()
            starts_json_obj = _is_json_obj_start(first_idx)
            starts_valid_json_arr = False
            if first_ls.startswith("["):
                arr_parsed, _, _ = cls._consume_json_object_lines(
                    raw_lines, first_idx, block_skip, unclosable_out=unclosable_multiline,
                )
                starts_valid_json_arr = isinstance(arr_parsed, list)
                if not starts_valid_json_arr:
                    unclosable_multiline.add(first_idx)
            if not starts_json_obj and not starts_valid_json_arr:
                explicit_non_err = (
                    '"aggregated_output"',
                    '"command_execution"',
                    '"agent_message"',
                    '"exit_code":',
                    '"exit_code": ',
                    '"status":"completed"',
                    '"status": "completed"',
                )
                max_mlen = max(
                    max(len(m) for m in cls._ERROR_JSONL_MARKERS),
                    max(len(m) for m in explicit_non_err),
                )
                head_parts: list[str] = []
                carry = ""
                non_ws_tail = ""
                open_braces = 0
                close_braces = 0
                has_explicit_non_err = False
                for k in range(first_idx, n):
                    if block_skip[k]:
                        break
                    seg = raw_lines[k].rstrip("\r\n")
                    if k > first_idx and _is_json_obj_start(k):
                        break
                    head_parts.append(seg)
                    window = carry + seg
                    if any(m in window for m in cls._ERROR_JSONL_MARKERS):
                        break
                    if not has_explicit_non_err and any(m in window for m in explicit_non_err):
                        has_explicit_non_err = True
                    open_braces += seg.count("{")
                    close_braces += seg.count("}")
                    carry = window[-max_mlen:]
                    seg_compact = "".join(seg.split())
                    if seg_compact:
                        non_ws_tail = (non_ws_tail + seg_compact)[-4:]
                    if seg_compact.endswith("}"):
                        ends_nested_str_obj = non_ws_tail.endswith('"}}')
                        unbalanced_close = close_braces > open_braces
                        has_next_jsonl = False
                        if ends_nested_str_obj and not unbalanced_close:
                            nxt_i = next_nonempty[k]
                            if nxt_i < n and not block_skip[nxt_i] and _is_json_obj_start(nxt_i):
                                if nxt_i not in checked_next_jsonl:
                                    nxt_parsed, _, _ = cls._consume_json_object_lines(
                                        raw_lines,
                                        nxt_i,
                                        block_skip,
                                        allow_multiline=(nxt_i not in unclosable_multiline),
                                        unclosable_out=unclosable_multiline,
                                    )
                                    checked_next_jsonl[nxt_i] = (
                                        isinstance(nxt_parsed, dict)
                                        and isinstance(nxt_parsed.get("type"), str)
                                        and bool(nxt_parsed.get("type").strip())
                                    )
                                has_next_jsonl = checked_next_jsonl[nxt_i]
                        if has_explicit_non_err or (ends_nested_str_obj and (unbalanced_close or has_next_jsonl)):
                            entries.append(("jsonl_non_error", "".join(head_parts), ""))
                            idx = k + 1
                            break

        while idx < n:
            raw = raw_lines[idx]
            if block_skip[idx]:
                if raw.strip():
                    entries.append(("skipped", raw, ""))
                idx += 1
                continue
            line = raw.strip()
            if not line:
                idx += 1
                continue
            if line[0] in "{[":
                sub_parsed, end_idx, joined = cls._consume_json_object_lines(
                    raw_lines,
                    idx,
                    block_skip,
                    allow_multiline=(idx not in unclosable_multiline),
                    unclosable_out=unclosable_multiline,
                )
                if sub_parsed is not None:
                    events = sub_parsed if isinstance(sub_parsed, list) else [sub_parsed]
                    emitted_error = False
                    saw_recovery = False
                    for event in events:
                        if not isinstance(event, dict):
                            continue
                        ev_type = str(event.get("type") or "").strip().lower()
                        item = event.get("item") if isinstance(event.get("item"), dict) else {}
                        item_type = str(item.get("type") or "").strip().lower()
                        if ev_type == "assistant":
                            saw_recovery = True
                            continue
                        if ev_type == "item.completed" and item_type == "agent_message":
                            saw_recovery = True
                            continue
                        if ev_type in {"user", "system", "init", "thread.started", "turn.started", "item.started"}:
                            continue
                        errorish = cls._is_errorish_json_event(event)
                        if not errorish:
                            if ev_type in {"item.completed", "turn.completed", "result"}:
                                saw_recovery = True
                            continue
                        err_text = cls._json_event_error_text(event)
                        if err_text:
                            entries.append(("jsonl_error", raw, err_text))
                            emitted_error = True
                    if not emitted_error:
                        entries.append(("jsonl_recovery" if saw_recovery else "jsonl_non_error", raw, ""))
                    idx = end_idx
                    continue
                has_non_err = any(m in joined for m in cls._NON_ERROR_JSONL_MARKERS)
                has_err = any(m in joined for m in cls._ERROR_JSONL_MARKERS)
                if has_non_err and not has_err:
                    entries.append(("jsonl_non_error", raw, ""))
                    idx = end_idx
                    continue
                if line.startswith("{") and line[1:].lstrip().startswith('"') and "}" in line:
                    entries.append(("skipped", raw, ""))
                    idx += 1
                    continue
                entries.append(("plain", raw, line))
                idx += 1
                continue
            entries.append(("plain", raw, line))
            idx += 1
        return entries

    @classmethod
    def _jsonl_non_assistant_error_text(cls, stdout: str) -> str:
        """Extract error/rate-limit JSONL events, skipping assistant, tool, and fenced payloads."""
        return "\n".join(
            scannable
            for kind, _raw, scannable in cls._prepare_quota_scan_entries(stdout, allow_top_clipped_fence=False)
            if kind == "jsonl_error" and scannable
        )

    @classmethod
    def _detect_quota_in_stream(
        cls,
        text: str,
        *,
        include_plain: bool = True,
        tail_lines: int | None = 40,
        suppress_working_footer: bool = False,
        allow_top_clipped_fence: bool = True,
    ) -> str | None:
        if not text:
            return None
        entries = cls._prepare_quota_scan_entries(
            text, allow_top_clipped_fence=allow_top_clipped_fence,
        )
        if not entries:
            return None
        if suppress_working_footer:
            recent_plain = [
                scannable
                for kind, _raw, scannable in entries[-16:]
                if kind == "plain" and scannable
            ]
            if recent_plain:
                bottom = "\n".join(recent_plain)
                for pat in v1_driver.WORKING_FOOTER_PATTERNS:
                    if pat.search(bottom):
                        return None
                if v1_driver.BRAILLE_ACTIVITY_RE.search(bottom):
                    return None
        annotated: list[tuple[str, bool, bool]] = []
        rl_flags: list[bool] = []
        for kind, _raw, scannable in entries:
            if kind == "jsonl_error":
                is_warn = bool(resources._QUOTA_WARNING_NONZERO_LEFT_RE.search(scannable))
                annotated.append((scannable, False, is_warn))
                rl_flags.append(bool(resources._RATE_LIMIT_EXHAUSTION_RE.search(scannable)))
            elif kind == "plain" and include_plain:
                is_warn = bool(resources._QUOTA_WARNING_NONZERO_LEFT_RE.search(scannable))
                annotated.append((scannable, False, is_warn))
                rl_flags.append(False)
            else:
                annotated.append(("<skipped>", True, False))
                rl_flags.append(False)
        if tail_lines is None:
            recovery_positions = [i for i, (kind, _, _) in enumerate(entries) if kind == "jsonl_recovery"]
            start_idx = recovery_positions[-5] + 1 if len(recovery_positions) >= 5 else 0
            effective_tail = max(1, len(annotated) - start_idx)
        else:
            effective_tail = tail_lines
        return resources.match_quota_annotated_window(
            annotated,
            include_rate_limit=False,
            tail_lines=effective_tail,
            rate_limit_entries=rl_flags,
        )

    @classmethod
    def detect_headless_success_quota(cls, stdout: str, stderr: str) -> str | None:
        """Scan JSONL-filtered stderr plus non-assistant JSONL error events in stdout after zero exit."""
        matched = cls._detect_quota_in_stream(
            stderr or "", include_plain=True, tail_lines=40, allow_top_clipped_fence=False,
        )
        if matched:
            return matched
        return cls._detect_quota_in_stream(
            stdout or "", include_plain=False, tail_lines=40, allow_top_clipped_fence=False,
        )

    @classmethod
    def _detect_audit_quota(
        cls,
        stdout: str,
        stderr: str,
        *,
        tail_lines: int | None = 40,
        allow_top_clipped_fence: bool = False,
    ) -> str | None:
        """Detect quota exhaustion from audit/worker stdout+stderr without matching JSONL tool/fenced payloads."""
        matched = cls._detect_quota_in_stream(
            stderr or "", include_plain=True, tail_lines=tail_lines, allow_top_clipped_fence=allow_top_clipped_fence,
        )
        if matched:
            return matched
        return cls._detect_quota_in_stream(
            stdout or "", include_plain=True, tail_lines=tail_lines, allow_top_clipped_fence=allow_top_clipped_fence,
        )

    @classmethod
    def _detect_screen_quota(
        cls,
        screen_text: str,
        *,
        tail_lines: int | None = 30,
        allow_top_clipped_fence: bool = True,
    ) -> str | None:
        """Live screen/stream quota detector with unified Markdown/diff/JSONL filtering and working suppression."""
        return cls._detect_quota_in_stream(
            screen_text or "",
            include_plain=True,
            tail_lines=tail_lines,
            suppress_working_footer=True,
            allow_top_clipped_fence=allow_top_clipped_fence,
        )

    @classmethod
    def _audit_error_excerpt(
        cls,
        stdout: str,
        stderr: str,
        returncode: int,
        *,
        prefix: str = "Auditor",
        limit: int = 1200,
        tail_lines: int = 40,
        allow_top_clipped_fence: bool = False,
    ) -> str:
        """Extract a concise recent non-tool, non-fenced error excerpt from stderr/stdout."""
        for stream in (stderr or "", stdout or ""):
            if not stream.strip():
                continue
            entries = cls._prepare_quota_scan_entries(
                stream, allow_top_clipped_fence=allow_top_clipped_fence,
            )
            recent = entries[-max(1, int(tail_lines)):]
            error_events = [sc for kind, _raw, sc in recent if kind == "jsonl_error" and sc]
            if error_events:
                return "\n".join(error_events).strip()[-limit:]
            plain_lines = [raw for kind, raw, sc in recent if kind == "plain" and sc]
            plain_text = "\n".join(plain_lines).strip()
            if plain_text:
                return plain_text[-limit:]
        return f"{prefix} exited {returncode}"

    @staticmethod
    def _open_markdown_fence_state(lines: list[str]) -> tuple[str, int] | None:
        """Return `(fence_char, fence_len)` if `lines` ends inside an unclosed CommonMark fence
        outside unified diff hunks."""
        clean_lines = [v1_driver.ANSI_STRIP_RE.sub("", raw_ln) for raw_ln in lines]
        in_diff_hunk = False
        open_fence: tuple[str, int] | None = None
        for clean_ln in clean_lines:
            if resources._QUOTA_DIFF_START_RE.match(clean_ln):
                in_diff_hunk = True
                continue
            if in_diff_hunk:
                if not clean_ln or resources._QUOTA_DIFF_LINE_RE.match(clean_ln):
                    continue
                in_diff_hunk = False
            m = resources._QUOTA_FENCE_OPEN_RE.match(clean_ln)
            if not m:
                continue
            marker, rest = m.group(1), m.group(2)
            ch, flen, is_bare = marker[0], len(marker), not rest.strip()
            if open_fence is None:
                open_fence = (ch, flen)
            elif ch == open_fence[0] and flen >= open_fence[1] and is_bare:
                open_fence = None
        return open_fence

    @classmethod
    def _extract_complete_chunk_tail(cls, chunks: list[str], window: int = 60) -> str:
        """Return the last `window` chunks starting on a complete line boundary and preserving open fences.

        When the trailing `window` chunks contain no newline (e.g. a single >240 KB JSONL
        tool event whose opening `{` preceded the window), walk back to that line's start so
        the JSONL envelope remains intact. When earlier chunks are dropped, preserve any
        unclosed Markdown code fence from the dropped prefix so long fenced blocks stay masked.
        """
        if len(chunks) <= window:
            return "".join(chunks)
        tail = "".join(chunks[-window:])
        if "\n" in tail:
            dropped_tail, kept = tail.split("\n", 1)
            dropped_text = "".join(chunks[:-window]) + dropped_tail
            open_fence = cls._open_markdown_fence_state(dropped_text.splitlines())
            if open_fence is not None:
                return f"{open_fence[0] * open_fence[1]}text\n{kept}"
            return kept
        start_idx = len(chunks) - window
        while start_idx > 0 and "\n" not in chunks[start_idx - 1]:
            start_idx -= 1
        if start_idx > 0:
            dropped_part, prefix = chunks[start_idx - 1].rsplit("\n", 1)
            dropped_text = "".join(chunks[:start_idx - 1]) + dropped_part
            kept = prefix + "".join(chunks[start_idx:])
            open_fence = cls._open_markdown_fence_state(dropped_text.splitlines())
            if open_fence is not None:
                return f"{open_fence[0] * open_fence[1]}text\n{kept}"
            return kept
        return "".join(chunks)

    @staticmethod
    def _tail_clean_lines(text: str, limit: int) -> str:
        if len(text) <= limit:
            return text
        sliced = text[-limit:]
        if "\n" in sliced:
            first_nl = sliced.find("\n")
            head = sliced[:first_nl].lstrip()
            if head and head[0] not in "{[" and ("{" in text or "}" in head):
                sliced = sliced[first_nl + 1:]
        return sliced

    @staticmethod
    def _read_tail_text(path: str | Path, *, max_bytes: int = 65536) -> str:
        """Read up to the last ``max_bytes`` of a log file without loading multi-MiB logs."""
        try:
            with open(path, "rb") as fh:
                fh.seek(0, os.SEEK_END)
                size = fh.tell()
                if size > max_bytes:
                    fh.seek(size - max_bytes)
                else:
                    fh.seek(0)
                return fh.read().decode("utf-8", errors="replace")
        except OSError:
            return ""

    @staticmethod
    def _usage_text_excerpt(*streams: str, limit: int = 8000) -> str:
        """Return a bounded raw tail for ``ledger.parse_cli_usage`` token/cost telemetry.

        CLI usage payloads (Codex ``turn.completed``, Claude ``--output-format json`` summaries,
        ``Total cost:`` footers) live in stdout/stderr tails, so the raw text — not the cleaned
        error excerpt — is what telemetry needs.
        """
        parts = [text.strip() for text in streams if isinstance(text, str) and text.strip()]
        if not parts:
            return ""
        return HerdrFleetWorkerExecutor._tail_clean_lines("\n".join(parts), limit)

    @staticmethod
    def _redact_quota_text(text: str) -> str:
        raw = (text or "").strip()
        if not raw:
            return "quota exhausted"
        try:
            from . import selftest
            cleaned = selftest.redact_incident_text(raw)
            cleaned = " ".join(cleaned.split())
            if cleaned:
                return cleaned[:180]
        except Exception:
            pass
        return " ".join(raw.split())[:180]

    def _temp_dir(self, *, handle: dict | None = None) -> Path:
        path = Path(tempfile.mkdtemp(prefix="hflow-")).resolve()
        with self._lock:
            if handle is not None:
                handle["batch_dir"] = path
            self.temp_dirs.append(str(path))
        return path

    @property
    def supports_persistent_navigator(self) -> bool:
        return bool(os.environ.get("HC_TERMINAL_ID"))

    def _identity(self, task: WorkerTask) -> WorkerIdentity:
        return WorkerIdentity(
            is_worker=True, run_id=task.run_id or self.spec.run_id or "",
            task_id=task.task_id or self.spec.task_id,
            attempt_id=task.attempt_id or new_id("attempt"),
            actor=task.name, role=task.role,
        )

    def _execution_profile(self) -> str:
        raw = getattr(self.spec, "effective_profile", lambda: "balanced")()
        text = str(raw or "").strip().lower()
        return text or "balanced"

    def _worker_env(self, identity: WorkerIdentity) -> dict[str, str]:
        return {
            **identity.to_env_dict(),
            ENV_HFLOW_LEDGER_DB: str(self.ledger.db_path.resolve()),
            ENV_HFLOW_PROFILE: self._execution_profile(),
        }

    @staticmethod
    def _effective_prompt_role(task: WorkerTask) -> str:
        if v1_driver.is_qa_fix_role(task.role):
            return "qa_fix"
        if task.round_idx >= 1 and task.role != "driver" and (task.feedback_text or task.defects):
            return "qa_fix"
        return task.role

    def _prompt(self, task: WorkerTask) -> str:
        lines = [
            f"Task: {self.spec.title} / {task.name}",
            f"Role: {task.role}",
            task.description or self.spec.description,
        ]
        if task.paths:
            lines.append("Allowed paths: " + ", ".join(task.paths))
        if task.hypothesis:
            lines.append(f"Hypothesis: {task.hypothesis}")
        if task.checkpoint:
            lines.append("Continuation checkpoint:\n" + json.dumps(task.checkpoint, ensure_ascii=False))
        if task.readonly:
            lines.append("Inspect and report only. Keep all repository files unchanged.")
        if task.feedback_text or task.defects:
            lines.extend([task.feedback_text, *task.defects])
        isolation = self.isolation
        if isolation == "auto":
            isolation = "worktree" if task.branch else "shared"
        if task.readonly:
            isolation = "shared"
        profile = self._execution_profile()
        directive = v1_driver.build_native_multi_agent_directive(
            task.runner,
            isolation=isolation,
            readonly=task.readonly,
            complexity=self.spec.complexity,
            role=self._effective_prompt_role(task),
            owned_paths=task.paths,
            profile=profile,
        )
        if directive:
            lines.append(directive)
        inbox_directive = v1_driver.build_worker_inbox_suppression_directive(
            runner=task.runner, role=task.role,
        )
        if inbox_directive:
            lines.append(inbox_directive)
        prompt = "\n\n".join(lines)
        research_directive = self._research_persistence_directive(
            prompt,
            runner=task.runner,
            role=self._effective_prompt_role(task),
            readonly=task.readonly,
            allowed_paths=task.paths,
            work_dir=task.work_dir,
        )
        if research_directive:
            prompt = f"{prompt}\n\n{research_directive}" if prompt else research_directive
        return prompt

    def _research_policy_root(self, repo_path: str, *, strict_config: bool = False):
        from . import research

        return research.resolve_research_root(
            repo_path,
            spec_policy=getattr(self.spec, "research", None),
            strict_config=strict_config,
        )

    def _research_persistence_directive(
        self,
        prompt: str,
        *,
        runner: str,
        role: str,
        readonly: bool,
        allowed_paths: Sequence[str] | None,
        work_dir: str,
        is_v1: bool = False,
    ) -> str:
        try:
            from . import research
        except ImportError:
            return ""
        if research.WORKER_RESEARCH_PERSISTENCE_HEADER in (prompt or ""):
            return ""
        repo_path = work_dir or str(getattr(self.spec, "repo_path", "") or "")
        if not repo_path:
            return ""
        try:
            resolution = self._research_policy_root(repo_path)
        except Exception:
            return ""
        if not bool(resolution.effective_policy.get("inject_directive", True)):
            return ""
        raw_slug = str(resolution.effective_policy.get("topic_slug") or "").strip()
        try:
            topic_slug = research.validate_topic_slug_hint(raw_slug) if raw_slug else ""
        except research.ResearchError:
            topic_slug = ""
        topic_dir = f"{resolution.relative_dir}/{topic_slug}/" if topic_slug else ""
        try:
            return research.build_worker_research_persistence_directive(
                research_dir=resolution.relative_dir,
                runner=runner,
                role=role,
                readonly=readonly,
                allowed_paths=tuple(allowed_paths or ()),
                topic_dir=topic_dir,
                is_v1=is_v1,
            )
        except Exception:
            return ""

    def _preserve_race_losers_enabled(self) -> bool:
        try:
            repo = str(Path(self.spec.repo_path).expanduser().resolve())
            resolution = self._research_policy_root(repo)
            return bool(resolution.effective_policy.get("preserve_race_losers", True))
        except Exception:
            return True

    def _salvage_allows_worktree_removal(self, result: Any) -> bool:
        return isinstance(result, dict) and bool(result.get("ok")) and bool(result.get("complete", True))

    def _warn_incomplete_research_salvage(self, path: str, result: Any) -> str:
        detail = ""
        if isinstance(result, dict):
            errors = result.get("errors") or []
            if errors:
                detail = f": {errors[0]}"
        warning = (
            f"research salvage incomplete for worktree {path}; keeping worktree intact{detail}"
        )
        print(f"[hflow] warning: {warning}", file=sys.stderr)
        return warning

    def _salvage_worktree_research(self, path: str) -> dict[str, Any]:
        skipped = {"ok": True, "complete": True, "salvaged": False}
        if not path or not self._preserve_race_losers_enabled():
            return skipped
        run_id = str(self.spec.run_id or "").strip()
        if not run_id:
            return skipped
        try:
            resolved = str(Path(path).expanduser().resolve())
            repo = str(Path(self.spec.repo_path).expanduser().resolve())
        except OSError as exc:
            return {"ok": False, "complete": False, "salvaged": False, "errors": [str(exc)]}
        if resolved == repo or not Path(resolved).is_dir():
            return skipped
        try:
            from . import research
        except ImportError as exc:
            return {"ok": False, "complete": False, "salvaged": False, "errors": [str(exc)]}
        task_id = str(self.spec.task_id or "") or "task"
        attempt_id = ""
        base_sha = ""
        with self._lock:
            meta = self._worktree_meta.get(path) or self._worktree_meta.get(resolved)
        if meta:
            base_sha = str(meta[2] or "")
        try:
            for attempt in self.ledger.list_attempts(run_id):
                work_dir = str(attempt.get("work_dir") or "")
                if not work_dir:
                    continue
                try:
                    if str(Path(work_dir).expanduser().resolve()) == resolved:
                        attempt_id = str(attempt.get("attempt_id") or "")
                        task_id = str(attempt.get("task_id") or task_id)
                        break
                except OSError:
                    continue
        except Exception:
            pass
        try:
            resolution = self._research_policy_root(resolved, strict_config=True)
            research_dir = resolution.relative_dir
        except Exception as exc:
            return {"ok": False, "complete": False, "salvaged": False, "errors": [str(exc)]}
        try:
            result = research.salvage_worktree_research(
                resolved,
                ledger=self.ledger,
                memory=self.memory,
                run_id=run_id,
                task_id=task_id,
                attempt_id=attempt_id or "salvage",
                research_dir=research_dir,
                base_sha=base_sha,
            )
        except Exception as exc:
            return {"ok": False, "complete": False, "salvaged": False, "errors": [str(exc)]}
        if not isinstance(result, dict):
            return {"ok": False, "complete": False, "salvaged": False, "errors": ["salvage returned no result"]}
        outcome = dict(result)
        outcome.setdefault("ok", True)
        outcome.setdefault("complete", True)
        return outcome

    def _record_pre_spawn_family(
        self,
        attempt_id: str,
        launch_telemetry: dict[str, str] | None,
        extra_env: dict[str, str],
    ) -> None:
        fam = str((launch_telemetry or {}).get("model_family") or "").strip().lower()
        if fam == "any":
            fam = "unknown"
        if not fam:
            return
        extra_env["HFLOW_MODEL_FAMILY"] = fam
        update_fn = getattr(self.ledger, "update_attempt", None)
        if attempt_id and callable(update_fn):
            try:
                update_fn(attempt_id, model_family=fam)
            except LedgerError as exc:
                if "unknown attempt" not in str(exc).lower():
                    raise

    def spawn_worker(self, task: WorkerTask) -> dict[str, Any]:
        if self._abort_event.is_set():
            raise KeyboardInterrupt("Run aborted before spawning worker")
        node = task.node
        preferred = self.spec.fleet.target_host
        if node is None and not task.readonly and preferred not in ("auto", "local"):
            node = select_node(self.fleet_nodes, preferred_host=preferred)
            if node is None:
                raise RuntimeError(f"Execution node unavailable: {preferred}")
        identity = self._identity(task)
        extra_env = self._worker_env(identity)
        remote = node is not None and not node.is_local
        handle = {
            "task": task, "identity": identity, "branch": task.branch,
            "work_dir": str(Path(task.work_dir).resolve()), "round": max(1, task.round_idx),
            "host": node.host_alias if node is not None else "local", "remote": remote,
            "ok": True,
        }
        with self._state_cv:
            if self._abort_event.is_set():
                raise KeyboardInterrupt("Run aborted before spawning worker")
            handle["_spawning"] = True
            self._workers.append(handle)
        try:
            prompt = self._prompt(task)
            if remote:
                self._spawn_remote(handle, prompt, extra_env)
            elif caller := os.environ.get("HC_TERMINAL_ID"):
                self._spawn_herdr(handle, prompt, extra_env, caller)
            else:
                if not task.readonly and task.branch:
                    prompt += "\n\nFinish by committing your changes to the current task branch."
                command, launch_telemetry = self._build_headless_cmd(
                    task.runner, prompt, readonly=task.readonly, attempt_id=identity.attempt_id,
                )
                if launch_telemetry:
                    handle["telemetry_meta"] = launch_telemetry
                self._record_pre_spawn_family(identity.attempt_id, launch_telemetry, extra_env)
                proc = subprocess.Popen(
                    command, cwd=handle["work_dir"], env={**os.environ, **extra_env},
                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, errors="replace", start_new_session=True,
                )
                handle["proc"] = proc
                self._track_proc(proc)
        finally:
            with self._state_cv:
                handle.pop("_spawning", None)
                self._state_cv.notify_all()
        if self._abort_event.is_set():
            try:
                self.cleanup_worker(handle)
            except Exception:
                pass
            raise KeyboardInterrupt("Run aborted while spawning worker")
        return handle

    def _spawn_herdr(self, handle: dict, prompt: str, extra_env: dict[str, str], caller: str) -> None:
        task = handle["task"]
        identity = handle["identity"]
        batch_dir = self._temp_dir(handle=handle)
        safe_name = re.sub(r"[^a-zA-Z0-9_-]", "-", task.name).strip("-") or "worker"
        ready = batch_dir / f"ready-{safe_name}-r{handle['round']}"
        prompt_file = batch_dir / "prompt.md"
        prompt_file.write_text(prompt, encoding="utf-8")
        isolation = self.isolation
        if isolation == "auto":
            isolation = "worktree" if task.branch else "shared"
        if task.readonly:
            isolation = "shared"
        handle.update(
            name=safe_name, runner=task.runner, worktree=handle["work_dir"],
            owned_paths=task.paths, prompt_file=str(prompt_file), batch_dir=batch_dir,
            ready_file=ready, role=self._effective_prompt_role(task),
        )
        profile = self._execution_profile()

        def _on_terminal_created(tid: str) -> None:
            # Persist the terminal id before settle_startup_trust_and_prompt() so an
            # abort during trust/prompt still has a resource id to kill.
            text = str(tid or "")
            with self._lock:
                handle["tid"] = text
            attempt_id = str(getattr(identity, "attempt_id", "") or "")
            update_fn = getattr(self.ledger, "update_attempt", None)
            if text and attempt_id and callable(update_fn):
                try:
                    update_fn(attempt_id, terminal_id=text)
                except Exception:
                    pass

        inject_research_directive = True
        try:
            work_dir = str(handle.get("work_dir") or getattr(task, "work_dir", "") or "")
            if work_dir:
                resolution = self._research_policy_root(work_dir)
                inject_research_directive = bool(
                    resolution.effective_policy.get("inject_directive", True)
                )
        except Exception:
            inject_research_directive = True
        handle.update(v1_driver.launch_hc_worker(
            handle, new_id("batch"), batch_dir, prompt, ready, isolation,
            extra_env=extra_env, inject_multi_agent=False, profile=profile,
            stop_event=self._abort_event, on_terminal_created=_on_terminal_created,
            inject_research_directive=inject_research_directive,
        ))
        resolved_view = contracts.resolve_worker_view(self.view)
        with self._lock:
            group = self._groups.setdefault((identity.run_id, task.role), {
                "view": resolved_view,
                "caller_terminal": caller, "workers": [],
            })
            workers = group["workers"]
            workers.append(handle)
            is_retry = len(workers) > 1
        # Never hold self._lock across UI placement. Skip it entirely once abort is set.
        if self._abort_event.is_set():
            return
        with self._ui_lock:
            if self._abort_event.is_set():
                return
            v1_driver.place_worker_windows(group, [handle], is_retry=is_retry)

    def _spawn_remote(self, handle: dict, prompt: str, extra_env: dict[str, str]) -> None:
        task, identity = handle["task"], handle["identity"]
        work = handle["work_dir"]
        if work not in self._worktrees and not task.readonly:
            raise RuntimeError("Remote workers require a local task worktree created by this executor")
        repo = str(Path(self.spec.repo_path).resolve())
        if not task.readonly and work in self._worktrees:
            base_sha = memory_ops.freeze_git_snapshot(repo, work) or task.base_sha
        else:
            base_sha = task.base_sha or memory_ops.freeze_git_snapshot(repo, work)
        base_sha = _git_output(repo, "rev-parse", "--verify", "--end-of-options", f"{base_sha}^{{commit}}")
        slug = self.git_hub.repo_slug(repo)
        # Each launch owns a unique Git namespace and remote worktree.
        namespace = new_id("run-attempt")
        name = "worker"
        base = self.git_hub.push_base_branch(repo, slug, namespace, base_sha=base_sha)
        _require_ok(base, "Push remote baseline")
        endpoint = base["endpoint"]
        handle.update(remote_namespace=namespace, remote_slug=slug, base_branch=base["branch"], remote_url=endpoint)
        clone_url = _git_output(repo, "remote", "get-url", "origin") if endpoint == "origin" else endpoint
        wsl_distro = str(getattr(task.node, "wsl_distro", "") or "").strip()
        prepare_kwargs: dict[str, Any] = {
            "base_sha": base_sha,
            "wsl_distro": wsl_distro,
            "local_repo": repo,
        }
        try:
            prepare_params = inspect.signature(self.git_hub.prepare_remote_worktree).parameters
            has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in prepare_params.values())
            if "record_success" in prepare_params or has_var_kw:
                prepare_kwargs["record_success"] = False
            if task.node is not None and ("node" in prepare_params or has_var_kw):
                prepare_kwargs["node"] = task.node
        except (TypeError, ValueError):
            pass
        remote_work = self.git_hub.prepare_remote_worktree(
            handle["host"], clone_url, slug, namespace, name, base["branch"], **prepare_kwargs,
        )
        try:
            _require_ok(remote_work, "Prepare remote worktree")
        except RuntimeError as exc:
            if isinstance(remote_work, dict) and remote_work.get("circuit_recorded"):
                setattr(exc, "_infra_circuit_recorded", True)
            raise
        remote_transport = str(remote_work.get("transport") or "hub")
        remote_dir = remote_work["work_dir"]
        remote_branch = remote_work["branch"]
        push_remote_url = str(remote_work.get("push_remote_url") or clone_url)
        session = f"hf-{namespace}"
        if not task.readonly:
            prompt += "\n\nFinish by committing your changes on the current branch. The coordinator handles the push."
        node = task.node
        remote_hosts = tuple(dict.fromkeys([
            k for k in (getattr(node, "id", ""), getattr(node, "host_alias", ""), handle.get("host", "")) if k
        ])) or (str(handle.get("host") or "local"),)
        argv, launch_telemetry = self._build_headless_cmd(
            task.runner, prompt, readonly=task.readonly, host_ids=remote_hosts, attempt_id=identity.attempt_id,
        )
        if launch_telemetry:
            handle["telemetry_meta"] = launch_telemetry
        self._record_pre_spawn_family(identity.attempt_id, launch_telemetry, extra_env)
        command = shlex.join(["env", *(f"{key}={value}" for key, value in extra_env.items()), *argv])
        push = ""
        if not task.readonly:
            push = 'test -z "$(git status --porcelain)"'
            if remote_transport != "bundle":
                push += " && " + shlex.join(
                    ["git", "push", "--", push_remote_url, f"HEAD:refs/heads/{remote_branch}"]
                )
        handle.update(
            session_name=session,
            terminal_id=session,
            remote_branch=remote_branch,
            remote_work_dir=remote_dir,
            remote_clone_url=clone_url,
            remote_base_sha=base_sha,
            remote_transport=remote_transport,
            wsl_distro=wsl_distro,
        )
        spawn_kwargs: dict[str, Any] = {
            "attempt_id": identity.attempt_id,
            "push_command": push,
            "wsl_distro": wsl_distro,
        }
        try:
            spawn_params = inspect.signature(self.remote_tmux.spawn).parameters
            if task.node is not None and (
                "node" in spawn_params
                or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in spawn_params.values())
            ):
                spawn_kwargs["node"] = task.node
        except (TypeError, ValueError):
            pass
        launch = self.remote_tmux.spawn(
            handle["host"], session, remote_dir, command, f"{remote_dir}/ready",
            **spawn_kwargs,
        )
        try:
            _require_ok(launch, "Launch remote worker")
        except RuntimeError as exc:
            if isinstance(launch, dict) and launch.get("circuit_recorded"):
                setattr(exc, "_infra_circuit_recorded", True)
            raise
        handle["ready_file"] = launch["ready_file"]
        attempt_id = str(getattr(identity, "attempt_id", "") or "")
        update_fn = getattr(self.ledger, "update_attempt", None)
        if session and attempt_id and callable(update_fn):
            try:
                update_fn(attempt_id, terminal_id=session)
            except Exception:
                pass

    def _build_headless_cmd(
        self,
        runner: str,
        prompt: str,
        *,
        readonly: bool = False,
        host_ids: tuple[str, ...] | None = None,
        attempt_id: str | None = None,
    ) -> tuple[list[str], dict[str, str]]:
        fn = self.resources.build_headless_cmd
        meta: dict[str, str] = {}
        extra_kwargs: dict[str, Any] = {}
        try:
            params = inspect.signature(fn).parameters
            has_var_kw = any(item.kind is inspect.Parameter.VAR_KEYWORD for item in params.values())
            if "telemetry_out" in params or has_var_kw:
                extra_kwargs["telemetry_out"] = meta
            if host_ids is not None and ("host_ids" in params or has_var_kw):
                extra_kwargs["host_ids"] = host_ids
            if attempt_id is not None and ("attempt_id" in params or has_var_kw):
                extra_kwargs["attempt_id"] = attempt_id
        except (TypeError, ValueError):
            extra_kwargs = {}
        cmd = fn(runner, prompt, readonly=readonly, **extra_kwargs)
        return cmd, meta

    def _record_headless_incident(
        self,
        handle: dict,
        text: str,
        *,
        source: str = "headless_exit",
        failure_domain: str = "",
    ) -> None:
        try:
            from . import selftest
            task = handle["task"]
            launched_meta = handle.get("telemetry_meta") if isinstance(handle.get("telemetry_meta"), dict) else None
            if launched_meta and launched_meta.get("cli"):
                binary = str(launched_meta.get("binary") or launched_meta.get("cli") or "")
                model_id = str(launched_meta.get("model_id") or "")
            else:
                profile = self.resources._profile(task.runner) if self.resources is not None else None
                binary = profile.binary if profile is not None else ""
                model_id = profile.model_id if profile is not None else ""
            selftest.record_incident(
                self.ledger,
                text=text,
                runner_id=task.runner,
                binary=binary,
                model_id=model_id,
                host_id=str(handle.get("host") or "local"),
                run_id=task.run_id or self.spec.run_id or "",
                formation=self.spec.formation,
                source=source,
                failure_domain=failure_domain,
            )
        except Exception:
            pass

    def _worker_log_file(self, handle: dict, round_idx: int) -> Path:
        identity = handle.get("identity")
        task = handle.get("task")
        run_id = (
            getattr(identity, "run_id", "")
            or getattr(task, "run_id", "")
            or (self.spec.run_id or "")
        )
        attempt_id = getattr(identity, "attempt_id", "") or getattr(task, "attempt_id", "")
        raw_name = handle.get("name") or getattr(task, "name", "") or "worker"
        safe_attempt = _safe_log_component(attempt_id, "attempt")
        safe_name = _safe_log_component(raw_name, "worker")
        run_dir_fn = getattr(self.ledger, "run_dir", None)
        run_dir = None
        if callable(run_dir_fn) and run_id:
            try:
                run_dir = Path(run_dir_fn(run_id))
            except Exception:
                run_dir = None
        if run_dir is None:
            safe_run = _safe_log_component(run_id, "run")
            if callable(run_dir_fn):
                try:
                    run_dir = Path(run_dir_fn(safe_run))
                except Exception:
                    run_dir = Path(self.ledger.db_path).parent / "runs" / safe_run
            else:
                run_dir = Path(self.ledger.db_path).parent / "runs" / safe_run
        return run_dir / "logs" / f"{safe_attempt}-{safe_name}-r{round_idx}.log"

    def _archive_worker_log(self, handle: dict, *, lines: int = 400) -> str:
        """Save hc terminal output under the run logs directory.

        (tid, round) is recorded on the handle so a transcript taken in
        wait_worker is not replaced by empty output after cleanup kills hc.
        """
        tid = str(handle.get("tid") or "").strip()
        if not tid:
            return ""
        round_idx = _round_index(handle.get("round", 1))
        keys = handle.get("_archived_log_keys")
        if not isinstance(keys, set):
            keys = set()
            handle["_archived_log_keys"] = keys
        key = (tid, round_idx)
        if key in keys:
            return str(handle.get("log_path") or "")
        try:
            read_timeout = 1 if self._abort_event.is_set() else 3
            proc = subprocess.run(
                [v1_driver.hc_bin(), "read", "--lines", str(lines), tid],
                stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace", timeout=read_timeout,
            )
            output = proc.stdout or ""
            if not output:
                return ""
            log_path = self._worker_log_file(handle, round_idx)
            log_path.parent.mkdir(parents=True, exist_ok=True)
            log_path.write_text(output, encoding="utf-8")
        except (OSError, subprocess.SubprocessError):
            return ""
        keys.add(key)
        handle["log_path"] = str(log_path)
        return handle["log_path"]

    def _observer_context(self, handle: dict) -> dict[str, str]:
        """Fields already on the handle. No catalog refresh and no extra I/O."""
        task = handle.get("task") if isinstance(handle, dict) else None
        identity = handle.get("identity") if isinstance(handle, dict) else None
        runner = str(handle.get("runner") or "") if isinstance(handle, dict) else ""
        if not runner and task is not None:
            runner = str(getattr(task, "runner", "") or "")
        launched_meta = (
            handle.get("telemetry_meta")
            if isinstance(handle, dict) and isinstance(handle.get("telemetry_meta"), dict)
            else None
        )
        cli = str((launched_meta or {}).get("cli") or "").strip() or (runner.split(":", 1)[0] if runner else "")
        requested = str(handle.get("requested_model") or "") if isinstance(handle, dict) else ""
        if not requested and launched_meta:
            requested = str(launched_meta.get("model_id") or "").strip()
        if not requested and ":" in runner:
            requested = runner.split(":", 1)[1].strip()
        slot = str(handle.get("name") or "") if isinstance(handle, dict) else ""
        if not slot and task is not None:
            slot = str(getattr(task, "name", "") or "")
        attempt_id = str(getattr(identity, "attempt_id", "") or "")
        run_id = str(getattr(identity, "run_id", "") or "")
        if not attempt_id and task is not None:
            attempt_id = str(getattr(task, "attempt_id", "") or "")
        if not run_id and task is not None:
            run_id = str(getattr(task, "run_id", "") or "")
        if not run_id:
            run_id = str(getattr(getattr(self, "spec", None), "run_id", "") or "")
        scope_id = str(getattr(task, "task_id", "") or "") if task is not None else ""
        return {
            "cli": cli,
            "slot": slot,
            "attempt_id": attempt_id,
            "run_id": run_id,
            "requested_model": requested,
            "scope_id": scope_id,
        }

    def _observe_captured_output(
        self,
        handle: dict,
        *,
        stdout: str = "",
        stderr: str = "",
        text: str = "",
        source: str = "screen",
    ) -> None:
        """Side-channel output that wait already holds. Never raises and never blocks the wait."""
        try:
            from . import adapt_observer

            observer = adapt_observer.get_global_observer()
            ctx = self._observer_context(handle)
        except Exception:
            return

        def _feed_lines(blob: str, plain_source: str, *, parse_jsonl: bool) -> None:
            if not isinstance(blob, str) or not blob.strip():
                return
            plain: list[str] = []
            for line in blob.splitlines():
                stripped = line.strip()
                if not stripped:
                    continue
                if parse_jsonl and stripped.startswith("{") and stripped.endswith("}"):
                    try:
                        observer.observe_jsonl_line(stripped, **ctx)
                    except Exception:
                        pass
                else:
                    plain.append(stripped)
            if plain:
                try:
                    observer.observe_text_chunk("\n".join(plain), source=plain_source, **ctx)
                except Exception:
                    pass

        try:
            _feed_lines(stdout, "screen", parse_jsonl=True)
            if isinstance(stderr, str) and stderr.strip():
                try:
                    observer.observe_text_chunk(stderr, source="stderr", **ctx)
                except Exception:
                    pass
            _feed_lines(text, source, parse_jsonl=source != "screen")
        except Exception:
            return

    def wait_worker(self, handle: dict) -> dict:
        if "result" in handle:
            return handle["result"]
        timeout = max(1, self.spec.qa_policy.max_duration_secs)
        try:
            if handle["remote"]:
                details = self._wait_remote(handle, timeout)
            elif handle.get("tid"):
                status, info = v1_driver.wait_single_worker(
                    handle, handle["batch_dir"], time.time() + timeout,
                    auto_trust=True, auto_nudge=True, stop_event=self._abort_event,
                )
                if status == "CANCELLED" or self._abort_event.is_set():
                    details = {"ok": False, "status": "CANCELLED"}
                elif status == "QUOTA_EXHAUSTED":
                    quota_err = self._redact_quota_text(str((info or {}).get("quota_error") or "quota exhausted"))
                    details = {
                        "ok": False,
                        "status": "QUOTA_EXHAUSTED",
                        "failure_domain": "quota_exhausted",
                        "error": f"QUOTA_EXHAUSTED: {quota_err}",
                    }
                    if log_path := self._archive_worker_log(handle):
                        details["log_path"] = log_path
                    self._record_headless_incident(
                        handle,
                        details["error"],
                        source="herdr_quota",
                        failure_domain="quota_exhausted",
                    )
                else:
                    details = {"ok": status == "READY", "status": status}
                    log_path = self._archive_worker_log(handle)
                    is_error_exit = (
                        status in ("ERROR", "FAILED_STARTUP", "EXITED")
                        or status.startswith("EXITED(")
                    )
                    archived = ""
                    if log_path:
                        details["log_path"] = log_path
                        if is_error_exit:
                            try:
                                archived = Path(log_path).read_text(encoding="utf-8", errors="replace")
                            except OSError:
                                archived = ""
                        else:
                            archived = self._read_tail_text(log_path, max_bytes=65536)
                        usage_text = self._usage_text_excerpt(archived)
                        if usage_text:
                            details["usage_text"] = usage_text
                    if is_error_exit and archived:
                        prompt_blob = ""
                        prompt_path = str(handle.get("prompt_file") or "").strip()
                        if prompt_path:
                            try:
                                prompt_blob = v1_driver.dispatch_prompt_echo_blob(
                                    Path(prompt_path).read_text(encoding="utf-8", errors="replace")
                                )
                            except OSError:
                                prompt_blob = ""
                        archived_window = v1_driver.screen_quota_window(
                            archived,
                            baseline_lines=handle.get("pre_dispatch_screen"),
                            prompt_blob=prompt_blob,
                        )
                        if status in ("ERROR", "FAILED_STARTUP"):
                            matched = self._detect_screen_quota(archived_window, tail_lines=None)
                        else:
                            matched = self._detect_audit_quota(
                                archived_window, "", tail_lines=None, allow_top_clipped_fence=True,
                            )
                        if matched:
                            redacted = self._redact_quota_text(matched)
                            details.update(
                                ok=False,
                                status="QUOTA_EXHAUSTED",
                                failure_domain="quota_exhausted",
                                error=f"QUOTA_EXHAUSTED: {redacted}",
                            )
                            self._record_headless_incident(
                                handle,
                                details["error"],
                                source="herdr_quota",
                                failure_domain="quota_exhausted",
                            )
            else:
                proc = handle["proc"]
                try:
                    stdout, stderr, timed_out, stalled_match = self._communicate_headless(
                        proc, timeout, stop_event=self._abort_event,
                    )
                finally:
                    self._untrack_proc(proc)
                self._observe_captured_output(handle, stdout=stdout, stderr=stderr)
                if self._abort_event.is_set():
                    return {
                        "done": False, "branch": handle["branch"],
                        "work_dir": handle["work_dir"], "ok": False, "status": "CANCELLED",
                    }
                if stalled_match:
                    matched = stalled_match
                elif timed_out:
                    matched = self._detect_audit_quota(stdout, stderr)
                    if not matched:
                        self._record_headless_incident(
                            handle,
                            f"Headless worker timed out after {timeout}s",
                            source="headless_timeout",
                            failure_domain="probe_timeout",
                        )
                        raise subprocess.TimeoutExpired(getattr(proc, "args", "headless"), timeout)
                else:
                    ok = proc.returncode == 0
                    # A zero exit with no stdout can still be a quota error printed on stderr.
                    # Codex --json always prints JSONL on stdout, so exit 0 + nonempty stdout
                    # must still scan stderr and non-assistant error/rate_limit events.
                    if not ok:
                        matched = self._detect_audit_quota(stdout, stderr)
                    elif not stdout.strip():
                        matched = self._detect_audit_quota("", stderr)
                    else:
                        matched = self.detect_headless_success_quota(stdout, stderr)
                if matched:
                    ok = False
                    error = f"QUOTA_EXHAUSTED: {self._redact_quota_text(matched)}"
                    self._record_headless_incident(
                        handle,
                        error,
                        source="headless_quota",
                        failure_domain="quota_exhausted",
                    )
                    details = {
                        "ok": False,
                        "status": "QUOTA_EXHAUSTED",
                        "failure_domain": "quota_exhausted",
                        "error": error,
                        "output_tail": self._tail_clean_lines(stdout or stderr, 4000),
                    }
                    usage_text = self._usage_text_excerpt(stdout, stderr)
                    if usage_text:
                        details["usage_text"] = usage_text
                else:
                    ok = proc.returncode == 0
                    if not ok:
                        err_excerpt = self._audit_error_excerpt(
                            stdout, stderr, proc.returncode, prefix="Headless worker", limit=2000,
                        )
                        self._record_headless_incident(
                            handle,
                            err_excerpt,
                            source="headless_exit",
                        )
                    details = {
                        "ok": ok, "status": "READY" if ok else f"EXITED({proc.returncode})",
                        "output_tail": (
                            self._tail_clean_lines(stdout or stderr, 4000)
                            if ok
                            else self._audit_error_excerpt(
                                stdout, stderr, proc.returncode, prefix="Headless worker", limit=4000,
                            )
                        ),
                    }
                    usage_text = self._usage_text_excerpt(stdout, stderr)
                    if usage_text:
                        details["usage_text"] = usage_text
            if details["ok"] and not details.get("subject_sha"):
                head = _git(handle["work_dir"], "rev-parse", "--verify", "HEAD")
                if head.returncode == 0:
                    details["subject_sha"] = head.stdout.strip()
        except subprocess.TimeoutExpired:
            details = {"ok": False, "status": "TIMEOUT"}
        except (RuntimeError, OSError) as exc:
            details = {"ok": False, "status": "FAILED", "error": str(exc)}
        result = {
            "done": details["ok"], "branch": handle["branch"],
            "work_dir": handle["work_dir"], **details,
        }
        handle["result"] = result
        return result

    def _import_remote_ref_safely(
        self,
        repo: str,
        work_dir: str,
        branch: str,
        fetched_ref: str,
        *,
        remote_base_sha: str = "",
    ) -> dict[str, Any]:
        before = _git_output(work_dir, "rev-parse", "--verify", "HEAD")
        if _git(repo, "merge-base", "--is-ancestor", before, fetched_ref).returncode != 0:
            return {"ok": False, "error": "Remote delivery does not descend from the local task HEAD"}
        dirty = _git_output(work_dir, "status", "--porcelain", "--untracked-files=normal")
        if dirty and remote_base_sha:
            if _git(repo, "merge-base", "--is-ancestor", remote_base_sha, fetched_ref).returncode == 0:
                cur_snap = memory_ops.freeze_git_snapshot(repo, work_dir)
                cur_tree = _git_output(repo, "rev-parse", "--verify", f"{cur_snap}^{{tree}}")
                base_tree = _git_output(repo, "rev-parse", "--verify", f"{remote_base_sha}^{{tree}}")
                if cur_tree and cur_tree == base_tree:
                    # Every local edit in work_dir is already preserved inside remote_base_sha
                    # (an ancestor of fetched_ref); reset clean so import_fetched_ref succeeds.
                    _git(work_dir, "reset", "--hard", "HEAD")
                    _git(work_dir, "clean", "-fd")
        return self.git_hub.import_fetched_ref(work_dir, fetched_ref, target_branch=branch)

    @staticmethod
    def _wsl_kwargs(handle: dict) -> dict[str, str]:
        distro = str(handle.get("wsl_distro") or "").strip()
        return {"wsl_distro": distro} if distro else {}

    def _fetch_remote_delivery(self, handle: dict, repo: str) -> dict[str, Any]:
        """Bring the worker's commits into a local ref over the transport its checkout was created with."""
        attempt_id = handle["identity"].attempt_id
        if handle.get("remote_transport") == "bundle":
            return self.git_hub.pull_remote_branch_bundle(
                repo, handle["host"], handle["remote_work_dir"], handle["remote_branch"],
                base_sha=str(handle.get("remote_base_sha") or ""), attempt_id=attempt_id,
                **self._wsl_kwargs(handle),
            )
        return self.git_hub.fetch_worker_branch(
            repo, handle["remote_url"], handle["remote_branch"], attempt_id=attempt_id,
        )

    def _read_remote_output(self, handle: dict) -> str:
        remote_output = ""
        read_log = getattr(self.remote_tmux, "read_log", None)
        if callable(read_log):
            try:
                remote_output = read_log(
                    handle["host"], handle["session_name"], handle["ready_file"], lines=80,
                    **self._wsl_kwargs(handle),
                ) or ""
            except Exception:
                remote_output = ""
        if not remote_output.strip():
            tail_fn = getattr(self.remote_tmux, "tail", None)
            if callable(tail_fn):
                try:
                    remote_output = tail_fn(
                        handle["host"], handle["session_name"], lines=60, **self._wsl_kwargs(handle),
                    ) or ""
                except Exception:
                    remote_output = ""
        self._observe_captured_output(handle, text=remote_output, source="screen")
        return remote_output

    def _salvage_remote_partial_work(self, handle: dict) -> str:
        """Best-effort salvage of partial remote commits/edits into the local task worktree before cleanup."""
        task = handle.get("task")
        if task is None or getattr(task, "readonly", False):
            return ""
        remote_dir = handle.get("remote_work_dir") or ""
        clone_url = handle.get("remote_clone_url") or ""
        remote_branch = handle.get("remote_branch") or ""
        remote_url = handle.get("remote_url") or ""
        work_dir = handle.get("work_dir") or ""
        branch = handle.get("branch") or ""
        if not (remote_dir and clone_url and remote_branch and remote_url and work_dir and branch):
            return ""
        salvage_fn = getattr(self.remote_tmux, "salvage_git_work", None)
        if not callable(salvage_fn):
            return ""
        no_push = {"push": False} if handle.get("remote_transport") == "bundle" else {}
        try:
            salvaged = salvage_fn(
                handle["host"],
                remote_dir,
                clone_url,
                remote_branch,
                base_sha=str(handle.get("remote_base_sha") or ""),
                **no_push,
                **self._wsl_kwargs(handle),
            )
            if not (isinstance(salvaged, dict) and salvaged.get("ok") and salvaged.get("salvaged")):
                return ""
            repo = str(Path(self.spec.repo_path).resolve())
            fetched = self._fetch_remote_delivery(handle, repo)
            if not fetched.get("ok"):
                return ""
            handle["fetched_ref"] = fetched["ref"]
            imported = self._import_remote_ref_safely(
                repo,
                work_dir,
                branch,
                fetched["ref"],
                remote_base_sha=str(handle.get("remote_base_sha") or ""),
            )
            if imported.get("ok"):
                return str(imported.get("sha") or "")
        except Exception:
            return ""
        return ""

    @staticmethod
    def _communicate_headless(
        proc: subprocess.Popen, timeout: int, *, stop_event: threading.Event | None = None,
    ) -> tuple[str, str, bool, str | None]:
        """Stream headless stdout/stderr to detect quota-stalled workers fast and preserve output on timeout."""
        import codecs

        out_chunks: list[str] = []
        err_chunks: list[str] = []
        buf_lock = threading.Lock()
        now0 = time.monotonic()
        last_out_activity = [now0]
        last_err_activity = [now0]

        def _drain(pipe: Any, target: list[str], activity_ts: list[float]) -> None:
            if pipe is None:
                return
            fd = None
            try:
                fd = pipe.fileno()
            except (AttributeError, OSError, ValueError):
                fd = None
            try:
                if fd is not None:
                    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
                    while True:
                        raw = os.read(fd, 4096)
                        if not raw:
                            tail = decoder.decode(b"", final=True)
                            if tail:
                                with buf_lock:
                                    target.append(tail)
                                    activity_ts[0] = time.monotonic()
                            break
                        text = decoder.decode(raw, final=False)
                        if text:
                            with buf_lock:
                                target.append(text)
                                activity_ts[0] = time.monotonic()
                else:
                    while True:
                        chunk = pipe.readline()
                        if not chunk:
                            break
                        with buf_lock:
                            target.append(chunk)
                            activity_ts[0] = time.monotonic()
            except (OSError, ValueError):
                pass
            finally:
                try:
                    pipe.close()
                except OSError:
                    pass

        t_out = threading.Thread(target=_drain, args=(proc.stdout, out_chunks, last_out_activity), daemon=True)
        t_err = threading.Thread(target=_drain, args=(proc.stderr, err_chunks, last_err_activity), daemon=True)
        t_out.start()
        t_err.start()

        deadline = time.monotonic() + max(1, int(timeout))
        quota_hits = 0
        last_quota_check = 0.0
        stalled_match: str | None = None
        timed_out = False
        last_err_len = -1
        last_out_len = -1
        cached_err_match: str | None = None
        cached_out_match: str | None = None

        aborted = False
        while True:
            if stop_event is not None and stop_event.is_set():
                aborted = True
                break
            if proc.poll() is not None:
                break
            now = time.monotonic()
            if now >= deadline:
                timed_out = True
                break
            if (now - last_quota_check) >= 0.5:
                last_quota_check = now
                with buf_lock:
                    err_quiet = now - last_err_activity[0]
                    out_quiet = now - last_out_activity[0]
                    err_len = len(err_chunks)
                    out_len = len(out_chunks)
                    err_full = "".join(err_chunks) if (err_quiet >= 0.4 and err_len != last_err_len) else None
                    out_full = "".join(out_chunks) if (out_quiet >= 0.4 and out_len != last_out_len) else None
                matched = None
                if err_quiet >= 0.4 and err_len > 0:
                    if err_full is not None:
                        last_err_len = err_len
                        cached_err_match = (
                            HerdrFleetWorkerExecutor._detect_screen_quota(err_full, allow_top_clipped_fence=False)
                            if err_full.strip()
                            else None
                        )
                    matched = cached_err_match
                if not matched and out_quiet >= 0.4 and out_len > 0:
                    if out_full is not None:
                        last_out_len = out_len
                        cached_out_match = (
                            HerdrFleetWorkerExecutor._detect_screen_quota(out_full, allow_top_clipped_fence=False)
                            if out_full.strip()
                            else None
                        )
                    matched = cached_out_match
                if matched:
                    quota_hits += 1
                    if quota_hits >= 2:
                        stalled_match = matched
                        break
                else:
                    quota_hits = 0
            sleep_for = min(0.1, max(0.0, deadline - time.monotonic()))
            if _wait_or_sleep(stop_event, sleep_for):
                aborted = True
                break

        if aborted or timed_out or stalled_match is not None:
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                pass
        t_out.join(timeout=2)
        t_err.join(timeout=2)
        with buf_lock:
            stdout = "".join(out_chunks)
            stderr = "".join(err_chunks)
        return stdout, stderr, timed_out, stalled_match

    def _remote_quota_failure(
        self, handle: dict, matched: str, diag: str, *, kill_session: bool = False,
    ) -> dict[str, Any]:
        redacted = self._redact_quota_text(matched)
        salvaged_sha = ""
        can_salvage = True
        if kill_session and handle.get("session_name") and not handle.get("remote_session_killed"):
            if self.remote_tmux.kill(handle["host"], handle["session_name"], **self._wsl_kwargs(handle)):
                handle["remote_session_killed"] = True
            else:
                can_salvage = False
                handle["_salvage_pending"] = True
        if can_salvage:
            salvaged_sha = self._salvage_remote_partial_work(handle)
            handle.pop("_salvage_pending", None)
        failed: dict[str, Any] = {
            "ok": False,
            "status": "QUOTA_EXHAUSTED",
            "failure_domain": "quota_exhausted",
            "error": f"QUOTA_EXHAUSTED: {redacted}",
        }
        if diag:
            failed["output_tail"] = diag[-4000:]
        if salvaged_sha:
            failed["salvaged_sha"] = salvaged_sha
        self._record_headless_incident(
            handle,
            failed["error"],
            source="remote_quota",
            failure_domain="quota_exhausted",
        )
        return failed

    def _wait_remote(self, handle: dict, timeout: int) -> dict:
        deadline = time.monotonic() + timeout
        attempt_id = handle["identity"].attempt_id
        live_quota_hits = 0
        last_tail_check = 0.0
        while True:
            if self._abort_event.is_set():
                return {"ok": False, "status": "CANCELLED"}
            outcome = self.remote_tmux.poll(
                handle["host"], handle["session_name"], handle["ready_file"], attempt_id=attempt_id,
                **self._wsl_kwargs(handle),
            )
            if outcome.get("ok") is True:
                break
            if outcome["status"] not in ("running", "ssh_unreachable") and not outcome.get("ok"):
                error = str(outcome.get("error", "") or "")
                log_tail = str(outcome.get("log_tail") or "")
                remote_output = self._read_remote_output(handle)
                if not remote_output.strip():
                    remote_output = log_tail
                diag = "\n".join(part for part in (error, remote_output) if part)
                failed = {"ok": False, "status": "FAILED", "error": error}
                # An excerpt in `error` has lost its JSONL structure, so tool output that merely quotes
                # a quota message would match. Scan the structured log instead.
                scan_error = "" if log_tail else error
                if remote_output:
                    failed["output_tail"] = self._audit_error_excerpt(
                        remote_output, scan_error, 1, prefix="Remote worker", limit=4000,
                        allow_top_clipped_fence=True,
                    )
                matched = self._detect_audit_quota(remote_output, scan_error, allow_top_clipped_fence=True)
                if matched:
                    return self._remote_quota_failure(handle, matched, diag, kill_session=False)
                return failed
            now = time.monotonic()
            if outcome["status"] == "running" and (now - last_tail_check) >= 1.5:
                last_tail_check = now
                tail_fn = getattr(self.remote_tmux, "tail", None)
                live_tail = ""
                if callable(tail_fn):
                    try:
                        live_tail = tail_fn(
                            handle["host"], handle["session_name"], lines=40, **self._wsl_kwargs(handle),
                        ) or ""
                    except Exception:
                        live_tail = ""
                self._observe_captured_output(handle, text=live_tail, source="screen")
                live_matched = self._detect_screen_quota(live_tail) if live_tail else None
                if live_matched:
                    live_quota_hits += 1
                    if live_quota_hits >= 2:
                        return self._remote_quota_failure(handle, live_matched, live_tail, kill_session=True)
                else:
                    live_quota_hits = 0
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if outcome["status"] == "running":
                    tail_fn = getattr(self.remote_tmux, "tail", None)
                    live_tail = ""
                    if callable(tail_fn):
                        try:
                            live_tail = tail_fn(
                                handle["host"], handle["session_name"], lines=40, **self._wsl_kwargs(handle),
                            ) or ""
                        except Exception:
                            live_tail = ""
                    self._observe_captured_output(handle, text=live_tail, source="screen")
                    live_matched = self._detect_screen_quota(live_tail) if live_tail else None
                    if live_matched:
                        return self._remote_quota_failure(handle, live_matched, live_tail, kill_session=True)
                return {"ok": False, "status": "TIMEOUT", "error": outcome.get("error", "")}
            if _wait_or_sleep(self._abort_event, min(1, remaining)):
                return {"ok": False, "status": "CANCELLED"}

        if handle["task"].readonly:
            remote_output = self._read_remote_output(handle)
            matched = (
                self._detect_audit_quota(remote_output, "", allow_top_clipped_fence=True)
                if remote_output
                else None
            )
            if matched:
                return self._remote_quota_failure(handle, matched, remote_output, kill_session=False)
            return {"ok": True, "status": "READY"}
        repo = str(Path(self.spec.repo_path).resolve())
        fetched = self._fetch_remote_delivery(handle, repo)
        _require_ok(fetched, "Fetch remote delivery")
        handle["fetched_ref"] = fetched["ref"]
        remote_base_sha = str(handle.get("remote_base_sha") or "")
        if remote_base_sha and fetched.get("sha") == remote_base_sha:
            remote_output = self._read_remote_output(handle)
            matched = (
                self._detect_audit_quota(remote_output, "", allow_top_clipped_fence=True)
                if remote_output
                else None
            )
            if matched:
                return self._remote_quota_failure(handle, matched, remote_output, kill_session=False)
        imported = self._import_remote_ref_safely(
            repo,
            handle["work_dir"],
            handle["branch"],
            fetched["ref"],
            remote_base_sha=remote_base_sha,
        )
        _require_ok(imported, "Import remote delivery")
        return {"ok": True, "status": "READY", "subject_sha": imported["sha"]}

    def send_message(self, handle: dict, text: str) -> bool:
        if handle["remote"]:
            return self.remote_tmux.send(handle["host"], handle["session_name"], text, **self._wsl_kwargs(handle))
        if tid := handle.get("tid"):
            is_review = handle["task"].role == "navigator"
            if is_review:
                round_idx = handle["round"] + 1
                ready = handle["batch_dir"] / f"ready-{handle['name']}-r{round_idx}"
                verdict = handle["batch_dir"] / f"verdict-r{round_idx}.json"
                text += (
                    f"\nWrite the verdict JSON to {shlex.quote(str(verdict))} outside the repository, "
                    f"publish it with hflow verdict submit --file {shlex.quote(str(verdict))}, "
                    f"then run touch {shlex.quote(str(ready))}."
                )
            prev_result = handle.get("result") if isinstance(handle.get("result"), dict) else {}
            prev_log = str(prev_result.get("log_path") or "").strip()
            pre_screen = ""
            if prev_log:
                tail = self._read_tail_text(prev_log, max_bytes=16384)
                pre_screen = "\n".join(tail.splitlines()[-40:]) if tail else ""
            try:
                proc = subprocess.run(
                    [v1_driver.hc_bin(), "send", "--if", "idle", tid, text],
                    stdin=subprocess.DEVNULL, capture_output=True, timeout=5,
                )
                if proc.returncode != 0:
                    return False
                if pre_screen:
                    handle["pre_dispatch_screen"] = pre_screen
                else:
                    handle.pop("pre_dispatch_screen", None)
                if is_review:
                    handle.update(round=round_idx, ready_file=ready)
                    handle.pop("result", None)
                return True
            except (OSError, subprocess.TimeoutExpired):
                return False
        return False

    def send_fix(self, handle: dict, round_idx: int, defects: list[str], feedback_text: str) -> dict:
        fix_reminder = (
            "Fix ONLY the reported defects directly in place without spawning nested subagents, "
            "and run only minimal targeted tests for affected files "
            "(outer QA runs full verification after touch ready)."
        )
        if tid := handle.get("tid"):
            ready = handle["batch_dir"] / f"ready-{handle['name']}-r{round_idx}"
            ready.unlink(missing_ok=True)
            prev_result = handle.get("result") if isinstance(handle.get("result"), dict) else {}
            prev_log = str(prev_result.get("log_path") or "").strip()
            pre_screen = ""
            if prev_log:
                tail = self._read_tail_text(prev_log, max_bytes=16384)
                pre_screen = "\n".join(tail.splitlines()[-40:]) if tail else ""
            text = "\n".join([
                feedback_text, *defects, fix_reminder, f"Finish with: touch {shlex.quote(str(ready))}",
            ])
            sent = self.send_message(handle, text)
            if not sent:
                # `hc send --if idle` rejects agents whose post-turn status is `done`
                # (e.g. grok) or `None` (e.g. `--agent env` cursor-agent/omp). Since
                # wait_worker already verified the previous round finished, send directly.
                try:
                    proc = subprocess.run(
                        [v1_driver.hc_bin(), "send", tid, text],
                        stdin=subprocess.DEVNULL, capture_output=True, timeout=5,
                    )
                    sent = proc.returncode == 0
                except (OSError, subprocess.TimeoutExpired):
                    sent = False
            if sent:
                if pre_screen:
                    handle["pre_dispatch_screen"] = pre_screen
                else:
                    handle.pop("pre_dispatch_screen", None)
                handle.update(round=round_idx, ready_file=ready)
                handle.pop("result", None)
                return handle
            # Terminal exited or cannot accept input; archive it, then close and spawn a fresh fix worker.
            self._archive_worker_log(handle)
            identity, task = handle.get("identity"), handle.get("task")
            group = (
                self._groups.get((identity.run_id, task.role), {})
                if identity is not None and task is not None
                else {}
            )
            try:
                closed = v1_driver.close_worker_window_and_terminal(group, handle)
            except Exception:
                closed = None
            # A failed close leaves the dead terminal id in place and does not spawn a replacement.
            if closed is False:
                return handle
            handle["_killed_tid"] = tid
            handle.pop("tid", None)
        if handle.get("proc") is not None:
            self._stop_process(handle["proc"])
            self._untrack_proc(handle.get("proc"))
        elif handle.get("session_name"):
            self.remote_tmux.kill(handle["host"], handle["session_name"], **self._wsl_kwargs(handle))
        combined_feedback = "\n".join(filter(None, [feedback_text, fix_reminder]))
        task = replace(
            handle["task"], round_idx=round_idx, defects=defects, feedback_text=combined_feedback,
            attempt_id=handle["identity"].attempt_id, base_sha="",
        )
        return self.spawn_worker(task)

    def create_worktree(self, repo_path: str, branch: str, *, source_dir: str, base_sha: str = "") -> str:
        repo = str(Path(repo_path).resolve())
        base = base_sha or memory_ops.freeze_git_snapshot(repo, source_dir)
        return self._materialize(repo, branch, base, source_dir=source_dir)

    def _materialize(self, repo: str, branch: str, base: str, *, audit: bool = False, source_dir: str = "") -> str:
        root = Path(tempfile.mkdtemp(prefix="hflow-")).resolve()
        path = root / "worktree"
        try:
            with self._lock:
                # materialize_worktree uses -B. Reserve the name without replacing anyone's ref.
                _git_output(repo, "branch", "--", branch, base)
                self._worktrees[str(path)] = repo
                self._worktree_meta[str(path)] = (repo, branch, base)
                self.temp_dirs.append(str(root))
        except Exception:
            shutil.rmtree(root, ignore_errors=True)
            raise
        try:
            if audit:
                return str(memory_ops.materialize_worktree(repo, branch, base, path, symlink_node_modules=False))
            return str(memory_ops.materialize_worktree(repo, branch, base, path, source_dir=source_dir or repo))
        except Exception:
            self._remove_worktree(str(path), repo)
            _git(repo, "branch", "-D", "--", branch)
            raise

    def merge_branch(self, branch: str, work_dir: str) -> dict:
        status = _git_output(work_dir, "status", "--porcelain")
        if status:
            return {"ok": False, "stderr": "Target worktree has uncommitted changes"}
        ref = f"refs/heads/{branch.removeprefix('refs/heads/')}"
        oid = _git_output(work_dir, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}")
        result = _git(work_dir, "merge", "--no-ff", "--no-edit", oid)
        if result.returncode and _git(work_dir, "rev-parse", "--verify", "--quiet", "MERGE_HEAD").returncode == 0:
            _git_output(work_dir, "merge", "--abort")
        return {"ok": result.returncode == 0, "stderr": result.stderr.strip()}

    def run_verify(
        self, command: str, work_dir: str, *, subject_sha: str = "",
        use_cache: bool = True, log_dir: Path | None = None,
        shard: bool | None = None, compute_pool: Any = None,
        clean_untracked: bool = True, preserve_build_outputs: bool = False,
        prefer_host: str = "", force_local: bool = False,
    ) -> VerifyResult:
        tracked: list[subprocess.Popen] = []

        def _on_proc(proc: subprocess.Popen) -> None:
            tracked.append(proc)
            self._track_proc(proc)

        try:
            return self.resources.run_verification(
                command, work_dir, subject_sha=subject_sha,
                use_cache=use_cache, log_dir=log_dir,
                shard=shard, compute_pool=compute_pool,
                stop_event=self._abort_event, on_proc=_on_proc,
                clean_untracked=clean_untracked,
                preserve_build_outputs=preserve_build_outputs,
                prefer_host=prefer_host,
                force_local=force_local,
            )
        finally:
            for proc in tracked:
                self._untrack_proc(proc)

    def run_verify_sequence(
        self, commands: Sequence[str], work_dir: str, *, subject_sha: str = "",
        check_ids: Sequence[str] = (), use_cache: bool = False,
        log_dir: Path | None = None, compute_pool: Any = None,
        clean_untracked: bool = True, preserve_build_outputs: bool = False,
        force_local: bool = False,
    ) -> list[VerifyResult]:
        tracked: list[subprocess.Popen] = []

        def _on_proc(proc: subprocess.Popen) -> None:
            tracked.append(proc)
            self._track_proc(proc)

        try:
            return self.resources.run_verification_sequence(
                commands, work_dir, subject_sha=subject_sha,
                check_ids=check_ids, use_cache=use_cache, log_dir=log_dir,
                compute_pool=compute_pool,
                stop_event=self._abort_event, on_proc=_on_proc,
                clean_untracked=clean_untracked,
                preserve_build_outputs=preserve_build_outputs,
                force_local=force_local,
            )
        finally:
            for proc in tracked:
                self._untrack_proc(proc)

    def _quota_audit_verdict(
        self,
        runner: str,
        matched: str,
        *,
        telemetry_meta: dict[str, str] | None = None,
        usage_text: str = "",
    ) -> dict[str, Any]:
        summary = f"QUOTA_EXHAUSTED: {self._redact_quota_text(matched)}"
        try:
            from . import selftest
            if isinstance(telemetry_meta, dict) and telemetry_meta.get("cli"):
                binary = str(telemetry_meta.get("binary") or telemetry_meta.get("cli") or "")
                model_id = str(telemetry_meta.get("model_id") or "")
            else:
                profile = self.resources._profile(runner) if self.resources is not None else None
                binary = profile.binary if profile is not None else ""
                model_id = profile.model_id if profile is not None else ""
            selftest.record_incident(
                self.ledger,
                text=summary,
                runner_id=runner,
                binary=binary,
                model_id=model_id,
                run_id=self.spec.run_id or "",
                formation=self.spec.formation,
                source="headless_audit",
                failure_domain="quota_exhausted",
            )
        except Exception:
            pass
        result: dict[str, Any] = {
            "passed": False,
            "decision": "inconclusive",
            "failure_domain": "quota_exhausted",
            "summary": summary,
        }
        if isinstance(telemetry_meta, dict) and telemetry_meta:
            result["telemetry_meta"] = dict(telemetry_meta)
        if usage_text:
            result["usage_text"] = usage_text
        return result

    def run_audit(
        self, work_dir: str, runner: str, *, depth: str, subject_sha: str = "",
        criteria: list[str] | None = None, readonly: bool = True,
        cancel_event: threading.Event | None = None,
        audit_scope: Mapping[str, Any] | None = None,
        incremental_base_sha: str = "",
        prior_defects: list[str] | None = None,
        qa_round: int = 1,
    ) -> AuditVerdict | dict:
        repo = str(Path(self.spec.repo_path).resolve())
        branch = f"hf-audit-{new_id()}"
        audit_dir = ""
        live_stack = self.resources._stack() if self.resources is not None else model_stack.ModelStack()
        context = {
            "auditor_runner": runner, "model_family": "",
            "verify_passed": True, "subject_sha": subject_sha,
            "run_id": self.spec.run_id or "", "task_id": self.spec.task_id,
        }
        audit_meta: dict[str, str] = {}
        diff_warning = ""

        def _ensure_context_family() -> None:
            if not context["model_family"]:
                context["model_family"] = runner_family(runner, stack=live_stack, ledger=self.ledger)

        audit_usage = ""

        def _attach_audit_meta(verdict: AuditVerdict) -> AuditVerdict:
            if isinstance(verdict, AuditVerdict) and diff_warning and not verdict.diff_warning:
                # replace() drops ad-hoc attributes, so attach them after building the copy.
                verdict = replace(verdict, diff_warning=diff_warning)
            if audit_meta:
                setattr(verdict, "_telemetry_meta", dict(audit_meta))
            if audit_usage:
                setattr(verdict, "_usage_text", audit_usage)
            return verdict

        scope = dict(audit_scope) if isinstance(audit_scope, Mapping) else {}
        try:
            audit_round = max(1, int(qa_round or 1))
        except (TypeError, ValueError):
            audit_round = 1
        incremental_base = str(incremental_base_sha or "").strip()
        scope_base = str(scope.get("diff_base_sha") or "").strip()
        prior = [str(item).strip() for item in (prior_defects or ()) if str(item).strip()]
        incremental_audit = bool(incremental_base) or bool(prior)

        try:
            base = subject_sha or memory_ops.freeze_git_snapshot(repo, work_dir)
            audit_dir = self._materialize(repo, branch, base, audit=True)
            context["subject_sha"] = _git_output(audit_dir, "rev-parse", "--verify", "HEAD")
            scale_base = incremental_base or scope_base
            diff_scale = _inspect_audit_diff_scale(
                audit_dir, scale_base, context["subject_sha"],
            )
            diff_warning = str(diff_scale.get("warning") or "")
            audit_multi_agent = ""
            profile = self._execution_profile()
            # Read-only audits stay lightweight: a scoped shard audit, an incremental re-audit
            # (qa_round >= 2) or a non-deep pass must not force a 4-8 way fan-out (900s timeouts).
            light_audit = bool(scope) or audit_round >= 2 or incremental_audit or depth != "deep"
            if profile == "turbo":
                directive = v1_driver.build_native_multi_agent_directive(
                    runner, readonly=True, complexity="simple" if light_audit else "complex",
                    role="auditor", profile="turbo",
                )
            elif depth == "deep":
                directive = v1_driver.build_native_multi_agent_directive(
                    runner, readonly=True, complexity="complex", role="auditor", profile=profile,
                )
            else:
                directive = ""
            if directive:
                audit_multi_agent = f"\n{directive}\n"
            audit_inbox_block = ""
            inbox_directive = v1_driver.build_worker_inbox_suppression_directive(
                runner=runner, role="auditor",
            )
            if inbox_directive:
                audit_inbox_block = f"\n{inbox_directive}\n"
            audit_research_block = ""
            research_directive = self._research_persistence_directive(
                "",
                runner=runner,
                role="auditor",
                readonly=True,
                allowed_paths=(),
                work_dir=audit_dir or repo,
            )
            if research_directive:
                audit_research_block = f"\n{research_directive}\n"
            # A shard-scoped audit must never see the parent run's repo-wide title/description
            # or the sibling shard list; only the shard contract below is authoritative.
            if scope:
                scope_block = (
                    f"Task: {str(scope.get('title') or '(unnamed shard)').strip()}\n"
                    f"{str(scope.get('description') or '').strip()}\n"
                    f"Shard-scoped audit: inspect ONLY this shard's diff "
                    f"({scope_base or 'base'}..{context['subject_sha']}) against this shard's title, "
                    "description, allowed_paths, and required_checks. Do NOT reject or deduct points "
                    "because other unmerged sibling shards in the parent decompose run are not yet "
                    "present in this isolated worktree.\n"
                )
                scope_paths = [str(item) for item in (scope.get("allowed_paths") or ())]
                if scope_paths:
                    scope_block += f"Allowed paths: {json.dumps(scope_paths, ensure_ascii=False)}\n"
                scope_checks = [str(item) for item in (scope.get("required_checks") or ())]
                if scope_checks:
                    scope_block += f"Required checks: {json.dumps(scope_checks, ensure_ascii=False)}\n"
            else:
                scope_block = f"Task: {self.spec.title}\n{self.spec.description}\n"
            incremental_block = ""
            if incremental_audit:
                diff_base = incremental_base or scope_base
                diff_hint = (
                    f"`git diff {diff_base}..{context['subject_sha']}`" if diff_base
                    else "the diff since the previously audited snapshot"
                )
                incremental_block = (
                    f"Incremental re-audit (QA round {audit_round}): prioritize {diff_hint} instead of "
                    "re-reading the whole codebase from scratch. Verify each prior defect below is fixed "
                    "and check the incremental diff for newly introduced P0 regressions.\n"
                )
                if prior:
                    listed = prior[:100]
                    extra_notice = (
                        f"\n- ... (+{len(prior) - len(listed)} more prior blocking defect(s); "
                        "verify every prior blocking finding is resolved)"
                        if len(prior) > len(listed)
                        else ""
                    )
                    incremental_block += (
                        "Prior defects to verify:\n"
                        + "\n".join(f"- {defect}" for defect in listed)
                        + extra_notice
                        + "\n"
                    )
            if scope:
                audit_criteria = (
                    list(criteria)
                    if criteria is not None
                    else [str(item) for item in (scope.get("required_checks") or ())]
                )
            elif criteria is not None:
                audit_criteria = list(criteria)
            else:
                audit_criteria = list(self.spec.criteria)
            severity_block = (
                "Severity calibration (apply before labelling any defect):\n"
                "- [P0] (blocking) ONLY for defects triggerable under default/common production "
                "configurations causing data loss, security privilege escalation/bypass, core "
                "contract breakage, severe regression, or test/formal gate failure (including "
                "weakened or deleted tests).\n"
                "- [P1] / [P2] (advisory, non-blocking) for artificial extreme adversarial "
                "environments (e.g., placing HFLOW_HOME inside a Git repository, exotic or "
                "non-standard filesystem extended attributes, or non-standard kernel boundaries), "
                "stylistic nits, or optional improvements: deduct modestly from score where "
                "warranted, but do NOT label [P0] or veto PASS.\n"
                "Prefix every defect with [P0], [P1] or [P2]. When convenient, also return "
                "blocking_defects (array of strings, the [P0] items) and advisory_defects "
                "(array of strings, the [P1]/[P2] items) alongside the fields below; passed, "
                "decision, score, summary, defects, and evidence_refs keep their existing shape.\n"
            )
            diff_notice_block = (
                "Pre-audit diff scale notice (non-blocking; do NOT treat diff size alone as a "
                f"P0 defect): {diff_warning}\n"
                if diff_warning
                else ""
            )
            prompt = (
                f"Audit the frozen repository at {context['subject_sha']} ({depth}).\n"
                f"{scope_block}"
                "Inspect the subject commit and compare it with its baseline using Git history.\n"
                f"Criteria: {json.dumps(audit_criteria, ensure_ascii=False)}\n"
                "Note: Automated test verification already ran and passed outside this read-only audit sandbox; "
                "do not fail solely because the read-only sandbox blocks temporary-directory writes.\n"
                f"{incremental_block}"
                f"{diff_notice_block}"
                f"{audit_multi_agent}{audit_inbox_block}{audit_research_block}"
                "Evaluate strictly across four quality dimensions:\n"
                "- Correctness (正确性: meets requirements and contracts without bugs).\n"
                "- Code & architecture cleanliness (代码与架构整洁度: clean, maintainable, idiomatic).\n"
                "- Edge cases & regression protection (边界条件与回归防护: boundary handling and no regressions).\n"
                "- Test rigor (测试严谨度: thorough tests; strictly forbid weakening/deleting tests "
                "or taking speculative shortcuts/workarounds).\n"
                f"{severity_block}"
                "Inspect the repository without making changes. Return only a JSON object with "
                "boolean fields passed and decision (both equal), score (number, float from 0.0 to 1.0, "
                "also written 0.0..1.0), summary (string), defects (array of strings), and evidence_refs "
                "(array of strings). Include an optional subscores object with float keys correctness, "
                "architecture, edge_cases, and tests (each from 0.0 to 1.0), plus optional "
                "blocking_defects and advisory_defects arrays of strings. "
                "Score bands: >= 0.85 means a clean, high-quality implementation; "
                "0.70-0.84 means acceptable/usable with noticeable imperfections; "
                "< 0.70 means hacky/superficial, poor structure, weakened tests, or missed edge cases "
                "and must also set passed=false and decision=false."
            )
            identity = WorkerIdentity(
                True, self.spec.run_id or "", self.spec.task_id, new_id("audit"), runner, "auditor",
            )
            command, audit_meta = self._build_headless_cmd(
                runner, prompt, readonly=True, attempt_id=identity.attempt_id,
            )
            if audit_meta.get("model_family"):
                context["model_family"] = str(audit_meta["model_family"])
            else:
                _ensure_context_family()
            if self._abort_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
                raise CancelledError()
            timeout_secs = max(1, min(900, self.spec.qa_policy.max_duration_secs))
            run_env = {**os.environ, **self._worker_env(identity)}
            # Always a session-leader Popen so abort/cancel can SIGKILL the group.
            # Never block in subprocess.run(..., timeout=900).
            popen = subprocess.Popen(
                command, cwd=audit_dir, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, errors="replace", env=run_env,
                start_new_session=True,
            )
            self._track_proc(popen)
            deadline = time.monotonic() + timeout_secs
            stdout = ""
            stderr = ""
            returncode = 1
            try:
                while True:
                    if self._abort_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
                        self._stop_process(popen)
                        raise CancelledError()
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        out, err = self._kill_popen_output(popen)
                        raise subprocess.TimeoutExpired(command, timeout_secs, output=out, stderr=err)
                    try:
                        stdout, stderr = popen.communicate(timeout=min(0.2, remaining))
                        returncode = popen.returncode
                    except subprocess.TimeoutExpired:
                        continue
                    if self._abort_event.is_set() or (cancel_event is not None and cancel_event.is_set()):
                        self._stop_process(popen)
                        raise CancelledError()
                    break
            except BaseException:
                self._stop_process(popen)
                raise
            finally:
                self._untrack_proc(popen)
            stdout = stdout or ""
            stderr = stderr or ""
            audit_usage = self._usage_text_excerpt(stdout, stderr)
            if returncode == 0:
                verdict = memory_ops.parse_strict_verdict_json(self._audit_text(stdout), **context)
                if verdict.decision in ("pass", "fail"):
                    return _attach_audit_meta(verdict)
                # Zero exit with unparseable verdict (e.g. CLI printed a quota error and exited 0).
                matched = self._detect_audit_quota(stdout, stderr)
                if matched:
                    return self._quota_audit_verdict(
                        runner, matched, telemetry_meta=audit_meta, usage_text=audit_usage,
                    )
                return _attach_audit_meta(verdict)
            matched = self._detect_audit_quota(stdout, stderr)
            if matched:
                return self._quota_audit_verdict(
                    runner, matched, telemetry_meta=audit_meta, usage_text=audit_usage,
                )
            err_msg = self._audit_error_excerpt(stdout, stderr, returncode, prefix="Auditor", limit=1200)
            try:
                from . import selftest
                if audit_meta.get("cli"):
                    audit_binary = str(audit_meta.get("binary") or audit_meta.get("cli") or "")
                    audit_model = str(audit_meta.get("model_id") or "")
                else:
                    profile = self.resources._profile(runner) if self.resources is not None else None
                    audit_binary = profile.binary if profile is not None else ""
                    audit_model = profile.model_id if profile is not None else ""
                selftest.record_incident(
                    self.ledger,
                    text=err_msg,
                    runner_id=runner,
                    binary=audit_binary,
                    model_id=audit_model,
                    run_id=self.spec.run_id or "",
                    formation=self.spec.formation,
                    source="headless_audit",
                )
            except Exception:
                pass
            raise RuntimeError(err_msg)
        except subprocess.TimeoutExpired as exc:
            out_raw = exc.stdout.decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else str(exc.stdout or "")
            err_raw = exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else str(exc.stderr or "")
            audit_usage = self._usage_text_excerpt(out_raw, err_raw)
            matched = self._detect_audit_quota(out_raw, err_raw)
            if matched:
                return self._quota_audit_verdict(
                    runner, matched, telemetry_meta=audit_meta, usage_text=audit_usage,
                )
            try:
                from . import selftest
                if audit_meta.get("cli"):
                    audit_binary = str(audit_meta.get("binary") or audit_meta.get("cli") or "")
                    audit_model = str(audit_meta.get("model_id") or "")
                else:
                    profile = self.resources._profile(runner) if self.resources is not None else None
                    audit_binary = profile.binary if profile is not None else ""
                    audit_model = profile.model_id if profile is not None else ""
                selftest.record_incident(
                    self.ledger,
                    text=f"Headless auditor timed out: {exc}",
                    runner_id=runner,
                    binary=audit_binary,
                    model_id=audit_model,
                    run_id=self.spec.run_id or "",
                    formation=self.spec.formation,
                    source="headless_audit",
                    failure_domain="probe_timeout",
                )
            except Exception:
                pass
            _ensure_context_family()
            return _attach_audit_meta(
                AuditVerdict(passed=False, decision="inconclusive", summary=str(exc), **context)
            )
        except (OSError, RuntimeError, ValueError) as exc:
            _ensure_context_family()
            return _attach_audit_meta(
                AuditVerdict(passed=False, decision="inconclusive", summary=str(exc), **context)
            )
        finally:
            if audit_dir:
                self._remove_worktree(audit_dir, repo)
                _git_output(repo, "branch", "-D", "--", branch)

    @staticmethod
    def _audit_text(stdout: str) -> str:
        # Codex --json emits JSON Lines, with the final assistant text in an agent_message item.
        messages = []
        for line in stdout.splitlines():
            try:
                event = json.loads(line)
            except (ValueError, RecursionError):
                continue
            if not isinstance(event, dict) or event.get("type") != "item.completed":
                continue
            item = event.get("item")
            if isinstance(item, dict) and item.get("type") == "agent_message" and isinstance(item.get("text"), str):
                messages.append(item["text"])
        return messages[-1] if messages else stdout

    def read_checkpoint(self, path: str) -> dict | None:
        try:
            data = json.loads(Path(path).read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError, RecursionError):
            return None
        return data if isinstance(data, dict) else None

    def write_checkpoint(self, path: str, checkpoint: dict) -> None:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w", dir=target.parent, encoding="utf-8", prefix=".hflow-", delete=False,
        ) as file:
            staged = Path(file.name)
            try:
                json.dump(checkpoint, file, ensure_ascii=False, indent=2)
                file.write("\n")
                file.close()
                staged.replace(target)
            finally:
                staged.unlink(missing_ok=True)

    @staticmethod
    def _stop_process(proc: subprocess.Popen) -> None:
        HerdrFleetWorkerExecutor._kill_popen_output(proc)

    @staticmethod
    def _kill_popen_output(proc: subprocess.Popen) -> tuple[str, str]:
        """SIGKILL a session leader and return any output still readable after the kill."""
        pid = getattr(proc, "pid", None)
        if isinstance(pid, int) and pid > 0 and (isinstance(proc, _REAL_POPEN) or proc.poll() is None):
            try:
                os.killpg(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                pass
        if proc.poll() is None:
            try:
                proc.kill()
            except OSError:
                pass
        try:
            out, err = proc.communicate(timeout=2)
        except TypeError:
            out, err = proc.communicate()
        except subprocess.TimeoutExpired:
            for pipe in (getattr(proc, "stdout", None), getattr(proc, "stderr", None)):
                if pipe is not None:
                    try:
                        pipe.close()
                    except OSError:
                        pass
            return "", ""
        return out or "", err or ""

    def _remove_worktree(self, path: str, repo: str) -> None:
        from . import prune as _prune_mod

        with self._lock:
            if path not in self._worktrees:
                return
        with _prune_mod.guarded_worktree_remove_lock(path, ledger=self.ledger) as (
            allowed_rm,
            block_reason,
        ):
            if not allowed_rm:
                raise _PromotedWorktreeProtectedError(
                    f"Preserved worktree {path}: {block_reason}"
                )
            registered = _git_output(repo, "worktree", "list", "--porcelain", "-z").split("\0")
            if f"worktree {path}" in registered:
                _git_output(repo, "worktree", "remove", "--force", "--", path)
            with self._lock:
                self._worktrees.pop(path, None)
                self._worktree_meta.pop(path, None)

    def _is_unmodified_worktree(self, path: str, base_sha: str) -> bool:
        if not base_sha or not Path(path).is_dir():
            return False
        head = _git(path, "rev-parse", "--verify", "HEAD")
        if head.returncode != 0 or head.stdout.strip() != base_sha:
            return False
        status = _git(path, "status", "--porcelain")
        if status.returncode != 0 or status.stdout.strip():
            return False
        try:
            from . import research

            resolution = self._research_policy_root(path, strict_config=True)
            discovered = research.discover_worktree_research(
                path, research_dir=resolution.relative_dir, base_sha=base_sha,
            )
        except Exception:
            return False
        if discovered.get("has_research") or discovered.get("has_uncommitted_research") or discovered.get("ignored"):
            return False
        research_root = Path(path) / resolution.relative_dir
        try:
            if research_root.is_dir() and not research_root.is_symlink():
                for _dirpath, _dirnames, filenames in os.walk(research_root, followlinks=False):
                    if filenames:
                        return False
        except OSError:
            return False
        return True

    def _prune_empty_worktree(self, path: str) -> None:
        with self._lock:
            meta = self._worktree_meta.get(path)
        if meta is None:
            return
        repo, branch, base_sha = meta
        if not self._is_unmodified_worktree(path, base_sha):
            return
        try:
            self._remove_worktree(path, repo)
        except (_PromotedWorktreeProtectedError, OSError):
            return
        if branch and branch.startswith(("hf-", "opc/")):
            _git(repo, "branch", "-D", "--", branch)

    def _cleanup_temp_dirs(self) -> list[str]:
        errors = []
        with self._lock:
            candidates = list(self.temp_dirs)
        for directory in candidates:
            with self._lock:
                still_worktree = any(Path(path).is_relative_to(directory) for path in self._worktrees)
                still_worker = any(
                    handle.get("batch_dir") is not None and Path(handle["batch_dir"]).resolve() == Path(directory).resolve()
                    for handle in self._workers
                )
            if still_worktree or still_worker:
                continue
            try:
                if Path(directory).exists():
                    shutil.rmtree(directory)
                with self._lock:
                    if directory in self.temp_dirs:
                        self.temp_dirs.remove(directory)
            except OSError as exc:
                errors.append(str(exc))
        return errors

    @staticmethod
    def _spawning_without_resource(handle: dict) -> bool:
        """True while launch has not yet published a terminal, process, or remote session."""
        return bool(
            handle.get("_spawning")
            and not handle.get("tid")
            and handle.get("proc") is None
            and not handle.get("session_name")
        )

    def _handle_has_unkilled_resource(self, handle: dict) -> bool:
        tid = str(handle.get("tid") or "").strip()
        if tid and handle.get("_killed_tid") != tid:
            return True
        proc = handle.get("proc")
        if proc is not None:
            running = True
            poll = getattr(proc, "poll", None)
            if callable(poll):
                try:
                    running = poll() is None
                except Exception:
                    running = True
            if running:
                return True
        if handle.get("session_name") and not handle.get("remote_session_killed"):
            return True
        return False

    def _worker_group(self, handle: dict) -> dict:
        identity, task = handle.get("identity"), handle.get("task")
        if identity is None or task is None:
            return {}
        return self._groups.get((identity.run_id, task.role), {})

    def _worker_needs_app_ls(self, handle: dict) -> bool:
        tid = str(handle.get("tid") or "").strip()
        if not tid or handle.get("_killed_tid") == tid:
            return False
        group = self._worker_group(handle)
        if group.get("view") == "hidden" and not handle.get("pane_id") and not handle.get("tab_id"):
            return False
        return True

    def _claim_cleanup_handles(self) -> list[dict]:
        """Select workers to stop. Caller holds ``_state_cv``.

        Still-spawning handles with no resource id stay in ``_workers`` so their
        batch directory is not deleted out from under ``launch_hc_worker``.
        """
        claimed: list[dict] = []
        for handle in reversed(self._workers):
            if handle.get("_cleaning"):
                continue
            if self._spawning_without_resource(handle):
                continue
            if not handle.get("_spawning"):
                # A fresh sweep may close the same terminal again. The spawning race
                # keeps ``_killed_tid`` so the in-flight launch and this sweep do not double-kill.
                handle.pop("_killed_tid", None)
            handle["_cleaning"] = True
            claimed.append(handle)
        return claimed

    def _release_cleaning(self, handle: dict, *, remove: bool) -> None:
        """Clear ``_cleaning``. Drop the handle only after a clean stop."""
        try:
            with self._state_cv:
                handle.pop("_cleaning", None)
                if remove and handle in self._workers:
                    self._workers.remove(handle)
                self._state_cv.notify_all()
        except BaseException:
            handle.pop("_cleaning", None)
            try:
                self._state_cv.notify_all()
            except BaseException:
                pass

    def _close_tracked_terminal(
        self,
        handle: dict,
        *,
        fast_abort: bool = False,
        ls_data: dict | None = None,
        ls_fetched: bool = False,
    ) -> None:
        tid = str(handle.get("tid") or "").strip()
        if not tid or handle.get("_killed_tid") == tid:
            return
        identity, task = handle.get("identity"), handle.get("task")
        if identity is None or task is None:
            group: dict = {}
        else:
            group = self._groups.get((identity.run_id, task.role), {})
        if not fast_abort:
            self._archive_worker_log(handle)
        if fast_abort:
            if ls_fetched:
                closed = v1_driver.close_worker_window_and_terminal(
                    group, handle, ls_data if ls_data is not None else {},
                )
            else:
                closed = v1_driver.close_worker_window_and_terminal(group, handle)
        else:
            with self._ui_lock:
                closed = v1_driver.close_worker_window_and_terminal(group, handle)
        if closed is False:
            raise RuntimeError(f"Failed to stop Herdr worker terminal {tid}")
        handle["_killed_tid"] = tid
        with self._lock:
            workers = group.get("workers")
            if isinstance(workers, list) and handle in workers:
                workers.remove(handle)

    def _cleanup_worker(
        self,
        handle: dict,
        *,
        fast_abort: bool = False,
        ls_data: dict | None = None,
        ls_fetched: bool = False,
    ) -> None:
        self._close_tracked_terminal(
            handle, fast_abort=fast_abort, ls_data=ls_data, ls_fetched=ls_fetched,
        )
        if handle.get("proc") is not None:
            self._stop_process(handle["proc"])
            self._untrack_proc(handle.get("proc"))
        if namespace := handle.get("remote_namespace"):
            if (session := handle.get("session_name")) and not handle.get("remote_session_killed"):
                if self.remote_tmux.kill(handle["host"], session, **self._wsl_kwargs(handle)) is False:
                    raise RuntimeError(f"Failed to stop remote tmux session {session} on {handle['host']}")
                handle["remote_session_killed"] = True
            if handle.pop("_salvage_pending", False):
                self._salvage_remote_partial_work(handle)
            if ref := handle.get("fetched_ref"):
                _git_output(self.spec.repo_path, "update-ref", "-d", ref)
            repo = self.spec.repo_path
            if handle["remote_url"] == "origin":
                for branch in (handle["base_branch"], handle.get("remote_branch")):
                    if branch and _git_output(repo, "ls-remote", "--heads", "origin", f"refs/heads/{branch}"):
                        _git_output(repo, "push", "origin", f":refs/heads/{branch}")
            cleaned = self.git_hub.cleanup_task_branches(
                handle["remote_slug"], namespace, [(handle["host"], "worker")],
            )
            if not cleaned["ok"]:
                raise RuntimeError("; ".join(cleaned["errors"]))

    def _run_tracked_cleanup(
        self,
        handle: dict,
        *,
        fast_abort: bool = False,
        ls_data: dict | None = None,
        ls_fetched: bool = False,
    ) -> str | None:
        """Stop one claimed worker. An interrupt never drops it from ``_workers``."""
        failed = False
        interrupted = False
        error: str | None = None
        try:
            self._cleanup_worker(
                handle, fast_abort=fast_abort, ls_data=ls_data, ls_fetched=ls_fetched,
            )
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            failed = True
            error = str(exc)
        except BaseException as exc:
            if not isinstance(exc, Exception):
                interrupted = True
            raise
        finally:
            # Keep the handle tracked while stopping (and if stopping failed) so concurrent
            # temp-dir sweeps never delete its scratch directory out from under it.
            self._release_cleaning(handle, remove=not failed and not interrupted)
        return error

    def cleanup_worker(self, handle: dict, *, prune_empty_worktree: bool = False) -> dict:
        """Close a single spawned worker's terminal/pane/process without touching preserved worktrees."""
        errors = []
        with self._state_cv:
            while handle in self._workers and (handle.get("_spawning") or handle.get("_cleaning")):
                self._state_cv.wait()
            tracked = handle in self._workers
            live = self._handle_has_unkilled_resource(handle)
            if tracked:
                handle["_cleaning"] = True
        if tracked:
            try:
                error = self._run_tracked_cleanup(handle)
            except BaseException:
                raise
            if error:
                errors.append(error)
        elif live:
            # Already dropped from the roster, but the terminal/process/session is still live.
            try:
                self._cleanup_worker(handle)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                errors.append(str(exc))
            except BaseException as exc:
                if not isinstance(exc, Exception):
                    raise
                raise
        if not errors and prune_empty_worktree and handle.get("work_dir"):
            try:
                self._prune_empty_worktree(str(handle["work_dir"]))
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                errors.append(str(exc))
        errors.extend(self._cleanup_temp_dirs())
        return {"ok": not errors, "errors": errors}

    def cleanup_workers(
        self,
        *,
        prune_empty_worktrees: bool = False,
        wait_timeout: float | None = None,
        fast_abort: bool = False,
    ) -> dict:
        """Close all live worker terminals/panes/processes while preserving worktrees with commits/edits."""
        errors: list[str] = []
        if fast_abort:
            self._kill_active_procs()
        with self._state_cv:
            if not fast_abort:
                if wait_timeout is None and self._abort_event.is_set():
                    wait_timeout = 2.0
                wait_deadline = (
                    (time.monotonic() + max(0.0, float(wait_timeout))) if wait_timeout is not None else None
                )
                while any(h.get("_spawning") or h.get("_cleaning") for h in self._workers):
                    if wait_deadline is not None:
                        remaining = wait_deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        self._state_cv.wait(timeout=remaining)
                    else:
                        self._state_cv.wait()
            handles = self._claim_cleanup_handles()
        ls_data: dict | None = None
        ls_fetched = False
        if fast_abort and any(self._worker_needs_app_ls(handle) for handle in handles):
            ls_fetched = True
            try:
                ls_data = v1_driver.herdr_app_ls()
            except Exception:
                ls_data = None
            if ls_data is None:
                ls_data = {}
        if fast_abort and len(handles) > 1:
            workers = max(1, min(_FAST_ABORT_CLOSE_WORKERS, len(handles)))
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [
                    pool.submit(
                        self._run_tracked_cleanup,
                        handle,
                        fast_abort=True,
                        ls_data=ls_data,
                        ls_fetched=ls_fetched,
                    )
                    for handle in handles
                ]
                for future in as_completed(futures):
                    try:
                        error = future.result()
                    except Exception as exc:
                        errors.append(f"{type(exc).__name__}: {exc}")
                        continue
                    if error:
                        errors.append(error)
        else:
            for index, handle in enumerate(handles):
                try:
                    error = self._run_tracked_cleanup(
                        handle, fast_abort=fast_abort, ls_data=ls_data, ls_fetched=ls_fetched,
                    )
                except BaseException:
                    for pending in handles[index + 1:]:
                        self._release_cleaning(pending, remove=False)
                    raise
                if error:
                    errors.append(error)
        if prune_empty_worktrees:
            with self._lock:
                paths = list(self._worktrees.keys())
            for path in paths:
                try:
                    self._prune_empty_worktree(path)
                except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                    errors.append(str(exc))
        errors.extend(self._cleanup_temp_dirs())
        return {"ok": not errors, "errors": errors}

    def _fast_abort_prune_worktrees(self) -> list[str]:
        """Prune empty/clean ancestor checkouts. Keep dirty trees, unique commits, and promoted destinations."""
        from . import prune as _prune_mod, worktree_gc

        errors: list[str] = []
        with self._lock:
            meta_items = list(self._worktree_meta.items())
        if not meta_items:
            return errors
        try:
            prot_paths, _ = _prune_mod._collect_protected_research_from_ledger_or_default(
                self.ledger, raise_on_error=True,
            )
        except OSError as exc:
            errors.append(f"fast-abort research protection check failed: {exc}")
            return errors
        active_paths = tuple(str(p) for p in prot_paths)
        remove_guard = worktree_gc._make_stop_remove_guard(self.ledger, errors)
        target = str(getattr(self.spec, "target_branch", "") or "main")
        run_id = str(self.spec.run_id or "")
        removed: list[str] = []
        run_payload = {"spec": self.spec.to_dict()}
        for path, (repo, branch, base) in meta_items:
            try:
                self._research_policy_root(path, strict_config=True)
            except Exception:
                # Fail closed: preserve checkout if repo research config is invalid/unreadable.
                continue
            plans = worktree_gc.plan_run_git_gc(
                repo,
                [{"work_dir": path, "branch": branch, "host": "local"}],
                run_id=run_id,
                target_branch=target,
                base_sha=str(base or ""),
                discard_unmerged=False,
                active_paths=active_paths,
                run=run_payload,
            )
            report = worktree_gc.apply_run_git_gc(plans, remove_guard=remove_guard)
            errors.extend(report.errors)
            removed_set = set(report.removed_worktrees)
            if path in removed_set or str(Path(path)) in removed_set:
                removed.append(path)
        if removed:
            with self._lock:
                for path in removed:
                    self._worktrees.pop(path, None)
                    self._worktree_meta.pop(path, None)
        return errors

    def cleanup(self, *, fast_abort: bool = False, skip_worktrees: Sequence[str] = ()) -> dict:
        worker_cleanup = self.cleanup_workers(prune_empty_worktrees=False, fast_abort=fast_abort)
        errors = list(worker_cleanup.get("errors") or [])
        preserved_worktrees: list[str] = []
        skip_resolved: set[str] = set()
        for raw_skip in skip_worktrees or ():
            if raw_skip:
                try:
                    skip_resolved.add(str(Path(str(raw_skip)).expanduser().resolve()))
                except OSError:
                    skip_resolved.add(str(raw_skip))
        if fast_abort:
            errors.extend(self._fast_abort_prune_worktrees())
        else:
            with self._lock:
                worktrees = list(self._worktrees.items())
            for path, repo in worktrees:
                try:
                    resolved_path = str(Path(path).expanduser().resolve())
                except OSError:
                    resolved_path = str(path)
                if resolved_path in skip_resolved:
                    continue
                try:
                    salvage = self._salvage_worktree_research(path)
                    if not self._salvage_allows_worktree_removal(salvage):
                        preserved_worktrees.append(resolved_path)
                        errors.append(self._warn_incomplete_research_salvage(path, salvage))
                        continue
                    self._remove_worktree(path, repo)
                except _PromotedWorktreeProtectedError:
                    preserved_worktrees.append(resolved_path)
                except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                    preserved_worktrees.append(resolved_path)
                    errors.append(str(exc))
        errors.extend(self._cleanup_temp_dirs())
        return {"ok": not errors, "errors": errors, "preserved_worktrees": preserved_worktrees}
