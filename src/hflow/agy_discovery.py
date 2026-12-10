"""Stdlib-only discovery, conversation-ID resolution, and reload planning for local Herdr agy terminals.

Wave 0 frozen contract stub: Wave 1 shard implements the body while preserving
all exported constants, dataclass schemas, and function signatures.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
import json
import os
import re
import shlex
import subprocess
from typing import Any, Callable

SHELL_NAMES: frozenset[str] = frozenset({
    "zsh", "bash", "sh", "fish", "nu", "dash", "ksh", "tcsh", "csh",
})

ELIGIBLE_STATES: frozenset[str] = frozenset({"idle", "done", "error", ""})
WORKING_STATES: frozenset[str] = frozenset({"working"})
BLOCKED_STATES: frozenset[str] = frozenset({"blocked"})

UUID_RE: re.Pattern[str] = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)

CONVERSATION_LOG_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"(?:Streaming conversation|Created conversation|Switching to conversation"
        r"|Loaded conversation|Resuming conversation"
        r"|Forwarding (?:mid-turn )?user message(?: immediately)? to conversation"
        r"|Full redraw completed \(RerenderAll\) for conversation"
        r"|GetConversationDetail: found conversation)\s+"
        r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})",
        re.IGNORECASE,
    ),
)

DEFAULT_LOG_TAIL_BYTES: int = 524288

_LOG_PATH_MARK = "/antigravity-cli/log/cli-"
_DB_PATH_RE = re.compile(r"/conversations/([0-9a-f-]{36})\.db$", re.IGNORECASE)
_RESUME_VALUE_FLAGS = frozenset({"-r", "--resume", "--conversation"})
_RESUME_BARE_FLAGS = frozenset({"-c", "--continue"})
_VALUE_FLAGS = frozenset({
    "--add-dir",
    "--agent",
    "--effort",
    "--input-format",
    "--json-schema",
    "--log-file",
    "--mode",
    "--model",
    "--output-format",
    "--print",
    "--print-timeout",
    "--project",
    "--prompt",
    "--prompt-interactive",
    "--settings",
    "-i",
    "-p",
})


@dataclass
class AgyTerminalInfo:
    """Normalized snapshot of a Herdr terminal running Antigravity CLI (agy)."""

    address: str
    where: str = ""
    name: str = ""
    state: str = "live"
    status_state: str = ""
    status_app: str = ""
    status_msg: str = ""
    turn: int = 0
    root_argv: list[str] = field(default_factory=list)
    root_pid: int | None = None
    root_cwd: str = ""
    fg_name: str = ""
    fg_argv: list[str] = field(default_factory=list)
    fg_pid: int | None = None
    fg_cwd: str = ""
    labels: dict[str, str] = field(default_factory=dict)
    is_local: bool = True
    is_shell_hosted: bool = False
    is_hflow_worker: bool = False
    is_self: bool = False
    conversation_id: str | None = None
    conversation_source: str = ""  # "argv" | "log" | "db" | ""
    log_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ReloadPlanItem:
    """Planned reload or skip decision for a single Herdr agy terminal."""

    terminal: AgyTerminalInfo
    action: str  # "reload" | "skip"
    reason: str = ""
    resume_strategy: str = ""  # "resume" | "continue" | ""
    resume_argv: list[str] = field(default_factory=list)
    resume_command: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "terminal": self.terminal.to_dict(),
            "action": self.action,
            "reason": self.reason,
            "resume_strategy": self.resume_strategy,
            "resume_argv": list(self.resume_argv),
            "resume_command": self.resume_command,
        }


def sanitize_hc_env(env: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return a copy of env with HC_TERMINAL_ID removed so hc send never injects <hc> tags."""
    source = os.environ if env is None else env
    return {str(k): str(v) for k, v in source.items() if k != "HC_TERMINAL_ID"}


def is_local_address(address: str) -> bool:
    """Return True iff address targets a local Herdr terminal (no machine/ prefix)."""
    addr = str(address or "").strip()
    return bool(addr) and "/" not in addr


def _mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    return {}


def _basename(token: Any) -> str:
    return os.path.basename(str(token or "").strip())


def _is_agy_basename(token: Any) -> bool:
    return _basename(token) == "agy"


def _positive_pid(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return None
    return value


def _command_argv(command: str) -> list[str]:
    try:
        return shlex.split(command)
    except ValueError:
        return []


def _root_argv(source: Mapping[str, Any]) -> list[str]:
    argv = source.get("argv")
    if isinstance(argv, (list, tuple)) and argv:
        return [str(part) for part in argv]
    command = source.get("command")
    if isinstance(command, str) and command.strip():
        parsed = _command_argv(command)
        if parsed:
            return parsed
    if isinstance(argv, (list, tuple)):
        return [str(part) for part in argv]
    return []


def _foreground(source: Mapping[str, Any]) -> dict[str, Any]:
    return _mapping(source.get("foreground"))


def _record_has_agy_process(source: Mapping[str, Any]) -> bool:
    fg = _foreground(source)
    if fg:
        if fg.get("name") and _is_agy_basename(fg.get("name")):
            return True
        fg_argv = fg.get("argv") or []
        if isinstance(fg_argv, (list, tuple)) and fg_argv and _is_agy_basename(fg_argv[0]):
            return True
    root = _root_argv(source)
    return bool(root) and _is_agy_basename(root[0])


def _status_app_is_antigravity(source: Mapping[str, Any]) -> bool:
    status = source.get("status")
    return isinstance(status, Mapping) and status.get("app") == "antigravity"


def _capture(
    argv: list[str],
    *,
    timeout: float,
    run_cmd: Callable[..., Any] | None,
    env: Mapping[str, str] | None = None,
) -> Any:
    child_env = dict(env) if env is not None else None
    if run_cmd is None:
        return subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
            env=child_env,
        )
    return run_cmd(
        argv,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
        env=child_env,
    )


def _proc_output(proc: Any) -> tuple[int, str, str]:
    rc = getattr(proc, "returncode", None)
    if not isinstance(rc, int) or isinstance(rc, bool):
        rc = 1
    stdout = getattr(proc, "stdout", "") or ""
    stderr = getattr(proc, "stderr", "") or ""
    if isinstance(stdout, bytes):
        stdout = stdout.decode("utf-8", errors="replace")
    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", errors="replace")
    return rc, str(stdout), str(stderr)


def _clip(text: str) -> str:
    flat = " ".join(text.split())
    return flat[:180]


def _load_json_object(stdout: str) -> dict[str, Any] | None:
    try:
        payload = json.loads(stdout)
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    return payload


def _string_map(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        return {}
    return {str(key): str(item) for key, item in value.items()}


def _terminal_address(entry: Mapping[str, Any]) -> str:
    for key in ("address", "id", "terminal_id", "terminal"):
        raw = entry.get(key)
        if raw is None:
            continue
        text = str(raw).strip()
        if text:
            return text
    return ""


def _split_inline_flag(token: str) -> tuple[str, str] | None:
    if token.startswith("--") and "=" in token[2:]:
        name, value = token.split("=", 1)
        return name, value
    for prefix in ("-r=", "-i=", "-p="):
        if token.startswith(prefix):
            return prefix[:-1], token[len(prefix):]
    return None


def _read_log_tail(path: str, limit: int) -> str:
    byte_limit = max(0, int(limit))
    with open(path, "rb") as handle:
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        handle.seek(max(0, size - byte_limit))
        data = handle.read(byte_limit)
    return data.decode("utf-8", errors="ignore")


def _parse_lsof_names(text: str) -> tuple[str | None, list[str]]:
    log_path: str | None = None
    db_uuids: list[str] = []
    seen: set[str] = set()
    for raw_line in text.splitlines():
        if not raw_line.startswith("n"):
            continue
        path = raw_line[1:].strip()
        if not path:
            continue
        if log_path is None and _LOG_PATH_MARK in path and path.endswith(".log"):
            log_path = path
        match = _DB_PATH_RE.search(path)
        if match is None:
            continue
        uuid = match.group(1).lower()
        if UUID_RE.fullmatch(uuid) is None or uuid in seen:
            continue
        seen.add(uuid)
        db_uuids.append(uuid)
    return log_path, db_uuids


def _selected_addresses(target_terminals: Sequence[str] | None) -> set[str]:
    if not target_terminals:
        return set()
    selected: set[str] = set()
    for raw in target_terminals:
        for part in str(raw).split(","):
            item = part.strip()
            if item:
                selected.add(item)
    return selected


def _skip(terminal: AgyTerminalInfo, reason: str) -> ReloadPlanItem:
    return ReloadPlanItem(terminal=terminal, action="skip", reason=reason)


def is_hflow_worker_terminal(name: str | None, labels: Mapping[str, Any] | None) -> bool:
    """Return True if a terminal belongs to an hflow-managed worker."""
    normalized = str(name or "").strip().lower()
    if normalized.startswith("hf-"):
        return True
    if not isinstance(labels, Mapping):
        return False
    for key in labels:
        label = str(key)
        if label.startswith("hflow.") or label.startswith("hflow_") or label.startswith("herdr.flow"):
            return True
    return False


def is_agy_terminal(ls_entry: Mapping[str, Any], detail: Mapping[str, Any] | None = None) -> bool:
    """Return True if the Herdr terminal is running Antigravity CLI (agy)."""
    entry = _mapping(ls_entry)
    if entry.get("agent") == "antigravity":
        return True
    if detail is None:
        return _status_app_is_antigravity(entry) or _record_has_agy_process(entry)
    info = _mapping(detail)
    if info.get("agent") == "antigravity":
        return True
    if _status_app_is_antigravity(info):
        return True
    if any(key in info for key in ("argv", "command", "foreground")):
        return _record_has_agy_process(info)
    return _record_has_agy_process(entry)


_SHELL_VALUE_OPTIONS = frozenset({
    "-o",
    "+o",
    "-O",
    "+O",
    "--rcfile",
    "--init-file",
    "--config",
    "--env-config",
})
_SHELL_VALUE_PREFIXES = (
    "--rcfile=",
    "--init-file=",
    "--config=",
    "--env-config=",
)


def _shell_is_noninteractive(argv: Sequence[str]) -> bool:
    """True when the shell argv will not stay at an interactive prompt.

    A command flag, a script operand, or `-s`/`--stdin` without `-i` means the
    shell exits when that command finishes. Login and interactive flags, option
    arguments, and a bare `--` still count as an interactive host.
    """
    args = [str(part) for part in argv[1:]]
    interactive = False
    stdin_script = False
    index = 0
    while index < len(args):
        token = args[index]
        if token == "--":
            return bool(args[index + 1:]) or (stdin_script and not interactive)
        if token in _SHELL_VALUE_OPTIONS:
            index += 2
            continue
        if token.startswith(_SHELL_VALUE_PREFIXES):
            index += 1
            continue
        if token in {"-c", "--command"} or token.startswith("--command="):
            return True
        if token in {"-s", "--stdin"}:
            stdin_script = True
            index += 1
            continue
        if token in {"-i", "--interactive"}:
            interactive = True
            index += 1
            continue
        if token.startswith("--"):
            index += 1
            continue
        if (token.startswith("-") or token.startswith("+")) and len(token) > 1:
            body = token[1:]
            if token.startswith("-") and "c" in body:
                return True
            if token.startswith("-") and "s" in body:
                stdin_script = True
            if token.startswith("-") and "i" in body:
                interactive = True
            index += 1
            continue
        return True
    return stdin_script and not interactive


def _shell_invokes_command(argv: Sequence[str]) -> bool:
    """True for noninteractive wrappers such as `zsh -c` or `bash script.sh`."""
    return _shell_is_noninteractive(argv)


def is_shell_hosted_terminal(detail: Mapping[str, Any]) -> bool:
    """Return True if agy is running as a foreground job inside a persistent interactive shell."""
    info = _mapping(detail)
    root = _root_argv(info)
    if not root:
        return False
    shell_name = _basename(root[0]).lstrip("-").lower()
    if shell_name not in SHELL_NAMES:
        return False
    if _shell_invokes_command(root):
        return False
    fg = _foreground(info)
    fg_argv = fg.get("argv") if isinstance(fg.get("argv"), (list, tuple)) else []
    name_is_agy = bool(fg.get("name")) and _basename(fg.get("name")) == "agy"
    argv_is_agy = bool(fg_argv) and _basename(fg_argv[0]) == "agy"
    if not (name_is_agy or argv_is_agy):
        return False
    fg_pid = fg.get("pid")
    if isinstance(fg_pid, bool) or not isinstance(fg_pid, int) or fg_pid <= 0:
        return False
    return fg_pid != info.get("pid")


def extract_conversation_id_from_argv(argv: Sequence[str]) -> str | None:
    """Extract a validated conversation UUID from agy CLI flags (-r/--resume/--conversation)."""
    args = [str(part) for part in argv]
    last: str | None = None
    index = 1
    while index < len(args):
        token = args[index]
        if token == "--":
            break
        value: str | None = None
        consumed = 1
        inline = _split_inline_flag(token)
        if inline is not None and inline[0] in _RESUME_VALUE_FLAGS:
            value = inline[1]
        elif token in _RESUME_VALUE_FLAGS and index + 1 < len(args) and args[index + 1] != "--":
            value = args[index + 1]
            consumed = 2
        if value and UUID_RE.fullmatch(value):
            last = value.lower()
        index += consumed
    return last


def extract_conversation_id_from_log_text(text: str) -> str | None:
    """Extract the most recent active conversation UUID from agy cli-*.log text."""
    if not text:
        return None
    found: list[tuple[int, int, str]] = []
    for order, pattern in enumerate(CONVERSATION_LOG_PATTERNS):
        for match in pattern.finditer(text):
            value = match.group(1)
            if value and UUID_RE.fullmatch(value):
                found.append((match.start(1), order, value.lower()))
    if not found:
        return None
    found.sort()
    return found[-1][2]


def inspect_process_open_files(
    pid: int,
    *,
    run_cmd: Callable[..., Any] | None = None,
    timeout: float = 5.0,
) -> tuple[str | None, list[str]]:
    """Inspect a live agy process via lsof (stdin=DEVNULL) and return (log_path, db_uuids)."""
    try:
        proc = _capture(
            ["lsof", "-nP", "-Fn", "-p", str(pid)],
            timeout=timeout,
            run_cmd=run_cmd,
        )
    except (OSError, subprocess.SubprocessError):
        return None, []
    rc, stdout, _stderr = _proc_output(proc)
    if rc != 0:
        return None, []
    return _parse_lsof_names(stdout)


def detect_conversation_id(
    fg_argv: Sequence[str],
    fg_pid: int | None,
    *,
    run_cmd: Callable[..., Any] | None = None,
    log_tail_bytes: int = DEFAULT_LOG_TAIL_BYTES,
    ignore_argv: bool = False,
) -> tuple[str | None, str, str | None]:
    """Resolve the active conversation UUID from live process state, then argv.

    Priority is the open `cli-*.log` tail, then one unique open
    `conversations/<uuid>.db`, then startup argv. A user can launch
    `agy -r <old>` and later switch conversations inside the process; the live
    log or database is the session that must be resumed. `ignore_argv` skips
    that startup fallback when the caller wants only the live identity.
    """
    log_path: str | None = None
    db_uuids: list[str] = []
    if _positive_pid(fg_pid) is not None:
        log_path, db_uuids = inspect_process_open_files(int(fg_pid), run_cmd=run_cmd)
        if log_path and os.path.isfile(log_path):
            try:
                uuid = extract_conversation_id_from_log_text(_read_log_tail(log_path, log_tail_bytes))
            except OSError:
                uuid = None
            if uuid:
                return uuid, "log", log_path
        if len(db_uuids) == 1:
            return db_uuids[0], "db", log_path
    if not ignore_argv:
        argv_uuid = extract_conversation_id_from_argv(fg_argv or [])
        if argv_uuid:
            return argv_uuid, "argv", log_path
    return None, "", log_path


def build_resume_argv(
    fg_argv: Sequence[str],
    conversation_id: str | None,
    *,
    continue_only: bool = False,
) -> tuple[list[str], str]:
    """Build agy resume argv preserving original flags and selecting -r <uuid> or -c."""
    raw = [str(part) for part in fg_argv] if fg_argv else []
    binary = raw[0] if raw else "agy"
    kept: list[str] = [binary]
    index = 1
    while index < len(raw):
        token = raw[index]
        if token == "--":
            kept.extend(raw[index:])
            break
        inline = _split_inline_flag(token)
        if inline is not None:
            name, _value = inline
            if name in _RESUME_VALUE_FLAGS or name in _RESUME_BARE_FLAGS:
                index += 1
                continue
            kept.append(token)
            index += 1
            continue
        if token in _RESUME_BARE_FLAGS or token.startswith("--continue="):
            index += 1
            continue
        if token in _RESUME_VALUE_FLAGS:
            if index + 1 < len(raw) and raw[index + 1] != "--":
                index += 2
            else:
                index += 1
            continue
        kept.append(token)
        if token in _VALUE_FLAGS and index + 1 < len(raw) and raw[index + 1] != "--":
            kept.append(raw[index + 1])
            index += 2
            continue
        index += 1
    cid = str(conversation_id).strip() if conversation_id else ""
    if UUID_RE.fullmatch(cid) and not continue_only:
        extra = ["-r", cid.lower()]
        strategy = "resume"
    else:
        extra = ["-c"]
        strategy = "continue"
    if "--" in kept:
        split_at = kept.index("--")
        kept = kept[:split_at] + extra + kept[split_at:]
    else:
        kept.extend(extra)
    return kept, strategy


def format_shell_command(argv: Sequence[str]) -> str:
    """Format an argv list into a POSIX shell command string."""
    parts = [str(part) for part in argv if str(part)]
    return shlex.join(parts) if parts else "agy -c"


def _snapshot_terminal(
    entry: Mapping[str, Any],
    detail: Mapping[str, Any] | None,
    *,
    address: str,
    self_id: str,
    is_local: bool,
) -> AgyTerminalInfo:
    source = _mapping(detail) if detail is not None else _mapping(entry)
    fg = _foreground(source)
    fg_argv = fg.get("argv")
    labels = _string_map(source.get("labels"))
    name_raw = source.get("name")
    name = "" if name_raw is None else str(name_raw)
    status = source.get("status")
    if isinstance(status, Mapping):
        status_state = str(status.get("state") or "").strip()
        status_app = str(status.get("app") or "").strip()
        status_msg = str(status.get("msg") or "")
    elif isinstance(status, str):
        status_state, status_app, status_msg = status.strip(), "", ""
    else:
        status_state, status_app, status_msg = "", "", ""
    raw_turn = source.get("turn")
    if raw_turn is None:
        raw_turn = entry.get("turn")
    try:
        turn = int(raw_turn or 0)
    except (TypeError, ValueError):
        turn = 0
    where = str(source.get("where") or labels.get("where") or entry.get("where") or "")
    return AgyTerminalInfo(
        address=address,
        where=where,
        name=name,
        state=str(source.get("state") or "live").strip() or "live",
        status_state=status_state,
        status_app=status_app,
        status_msg=status_msg,
        turn=turn,
        root_argv=_root_argv(source),
        root_pid=_positive_pid(source.get("pid")),
        root_cwd=str(source.get("cwd") or ""),
        fg_name=str(fg.get("name") or ""),
        fg_argv=[str(part) for part in fg_argv] if isinstance(fg_argv, (list, tuple)) else [],
        fg_pid=_positive_pid(fg.get("pid")),
        fg_cwd=str(fg.get("cwd") or ""),
        labels=labels,
        is_local=is_local,
        is_shell_hosted=is_shell_hosted_terminal(source),
        is_hflow_worker=is_hflow_worker_terminal(name, labels),
        is_self=bool(self_id) and address == self_id,
    )


def _conversation_probe(info: AgyTerminalInfo) -> tuple[list[str], int | None]:
    fg_is_agy = _is_agy_basename(info.fg_name) or bool(info.fg_argv and _is_agy_basename(info.fg_argv[0]))
    root_is_agy = bool(info.root_argv) and _is_agy_basename(info.root_argv[0])
    if info.is_shell_hosted or fg_is_agy:
        return list(info.fg_argv), info.fg_pid
    if root_is_agy:
        return list(info.root_argv), info.root_pid
    return [], None


def discover_herdr_agy_terminals(
    *,
    current_terminal_id: str | None = None,
    run_cmd: Callable[..., Any] | None = None,
    timeout: float = 10.0,
) -> tuple[list[AgyTerminalInfo], list[str]]:
    """Discover local Herdr terminals running agy and return (terminals, warnings)."""
    if current_terminal_id is None:
        self_id = str(os.environ.get("HC_TERMINAL_ID", "") or "").strip()
    else:
        self_id = str(current_terminal_id).strip()
    hc_env = sanitize_hc_env()
    warnings: list[str] = []
    try:
        listing_proc = _capture(["hc", "ls"], timeout=timeout, run_cmd=run_cmd, env=hc_env)
    except (OSError, subprocess.SubprocessError) as exc:
        return [], [f"hc ls failed: {exc}"]
    rc, stdout, stderr = _proc_output(listing_proc)
    if rc != 0:
        detail = f": {_clip(stderr)}" if stderr.strip() else ""
        return [], [f"hc ls exited {rc}{detail}"]
    listing = _load_json_object(stdout)
    if listing is None or "terminals" not in listing:
        return [], ["hc ls returned invalid JSON"]
    rows = listing.get("terminals")
    if not isinstance(rows, list):
        return [], ["hc ls returned invalid JSON"]

    terminals: list[AgyTerminalInfo] = []
    for raw_entry in rows:
        if not isinstance(raw_entry, Mapping):
            warnings.append("skipping malformed terminal entry")
            continue
        entry = _mapping(raw_entry)
        address = _terminal_address(entry)
        if not address:
            warnings.append("skipping terminal with empty address")
            continue
        if not is_local_address(address):
            if is_agy_terminal(entry):
                terminals.append(_snapshot_terminal(
                    entry, None, address=address, self_id=self_id, is_local=False,
                ))
            continue
        try:
            detail_proc = _capture(
                ["hc", "get", "--json", address],
                timeout=timeout,
                run_cmd=run_cmd,
                env=hc_env,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            warnings.append(f"hc get {address} failed: {exc}")
            continue
        detail_rc, detail_out, detail_err = _proc_output(detail_proc)
        if detail_rc != 0:
            err = f": {_clip(detail_err)}" if detail_err.strip() else ""
            warnings.append(f"hc get {address} exited {detail_rc}{err}")
            continue
        detail = _load_json_object(detail_out)
        if detail is None:
            warnings.append(f"hc get {address} returned invalid JSON")
            continue
        if not is_agy_terminal(entry, detail):
            continue
        info = _snapshot_terminal(entry, detail, address=address, self_id=self_id, is_local=True)
        probe_argv, probe_pid = _conversation_probe(info)
        conversation_id, source, log_path = detect_conversation_id(probe_argv, probe_pid, run_cmd=run_cmd)
        info.conversation_id = conversation_id
        info.conversation_source = source
        info.log_path = log_path
        terminals.append(info)
    return terminals, warnings


def plan_herdr_reloads(
    terminals: Sequence[AgyTerminalInfo],
    *,
    include_working: bool = False,
    continue_only: bool = False,
    target_terminals: Sequence[str] | None = None,
) -> list[ReloadPlanItem]:
    """Classify discovered Herdr agy terminals into reload vs skip plan items."""
    selected = _selected_addresses(target_terminals)
    plan: list[ReloadPlanItem] = []
    for term in terminals:
        if not term.is_local:
            plan.append(_skip(term, "remote_terminal"))
            continue
        if selected and term.address not in selected:
            plan.append(_skip(term, "not_selected"))
            continue
        if term.is_self:
            plan.append(_skip(term, "self_terminal"))
            continue
        if term.is_hflow_worker:
            plan.append(_skip(term, "hflow_worker"))
            continue
        if term.state != "live":
            plan.append(_skip(term, "not_live"))
            continue
        if not term.is_shell_hosted:
            plan.append(_skip(term, "direct_process_not_shell_hosted"))
            continue
        if term.status_state in BLOCKED_STATES:
            plan.append(_skip(term, "blocked"))
            continue
        if term.status_state in WORKING_STATES:
            if not include_working:
                plan.append(_skip(term, "working"))
                continue
        elif term.status_state not in ELIGIBLE_STATES:
            # Allowlist: paused and any other unknown state are not safe to quit.
            plan.append(_skip(term, "ineligible_state"))
            continue
        resume_argv, strategy = build_resume_argv(
            term.fg_argv, term.conversation_id, continue_only=continue_only,
        )
        plan.append(ReloadPlanItem(
            terminal=term,
            action="reload",
            resume_strategy=strategy,
            resume_argv=resume_argv,
            resume_command=format_shell_command(resume_argv),
        ))
    return plan
