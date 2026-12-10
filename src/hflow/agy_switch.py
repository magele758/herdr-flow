"""Official Antigravity CLI account switch with seamless local Herdr batch reload.

Calls only the official `agy login --status`, `agy logout`, `agy login`, and
`agy usage` commands (never touches Keychain or private credential stores).
After login succeeds, gracefully quits eligible local shell-hosted Herdr `agy`
sessions and resumes each in place via `agy -r <uuid>` (fallback `agy -c`).

Wave 0 frozen contract stub: Wave 1 shard implements the body while preserving
all exported constants, dataclass schemas, and function signatures.
"""

from __future__ import annotations

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable

from . import agy_discovery
from .agy_discovery import ReloadPlanItem, sanitize_hc_env
from .contracts import hflow_home

DEFAULT_QUIT_TIMEOUT_SECS: float = 8.0
DEFAULT_RESUME_TIMEOUT_SECS: float = 15.0
DEFAULT_CONCURRENCY: int = 6
DEFAULT_POLL_INTERVAL_SECS: float = 0.25
DEFAULT_SETTLE_SECS: float = 0.30

_BUSY_SKIP_REASONS = frozenset({
    "working",
    "blocked",
    "state_changed_during_login",
})
_STATUS_LABELS = {
    "reloaded": "已重载",
    "skipped": "已跳过",
    "failed": "失败",
    "planned": "计划中",
}


@dataclass
class AgySwitchOptions:
    """Runtime options for `hflow agy-switch`."""

    force: bool = False
    reload_only: bool = False
    no_reload: bool = False
    dry_run: bool = False
    include_working: bool = False
    continue_only: bool = False
    use_browser: bool = False
    target_terminals: tuple[str, ...] = ()
    quit_timeout: float = DEFAULT_QUIT_TIMEOUT_SECS
    resume_timeout: float = DEFAULT_RESUME_TIMEOUT_SECS
    concurrency: int = DEFAULT_CONCURRENCY
    quiet: bool = False

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["target_terminals"] = list(self.target_terminals)
        return data


@dataclass
class TerminalReloadResult:
    """Outcome for one Herdr agy terminal during plan or reload."""

    address: str
    where: str = ""
    cwd: str = ""
    status: str = "skipped"  # "reloaded" | "skipped" | "failed" | "planned"
    reason: str = ""
    error: str = ""
    old_state: str = ""
    old_pid: int | None = None
    new_pid: int | None = None
    conversation_id: str | None = None
    conversation_source: str = ""
    resume_strategy: str = ""
    resume_command: str = ""
    quit_method: str = ""  # "slash_quit" | "ctrl_c_2x" | "sigterm" | "already_exited" | ""
    elapsed_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class AuthSwitchResult:
    """Result of the official `agy logout` / `agy login` / `agy usage` sequence."""

    executed: bool = False
    ok: bool = True
    cancelled: bool = False
    old_status: str = ""
    new_status: str = ""
    logout_rc: int | None = None
    login_rc: int | None = None
    usage_rc: int | None = None
    error: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class AgySwitchReport:
    """Structured report produced by `run_agy_switch`."""

    ok: bool
    dry_run: bool
    reload_only: bool
    no_reload: bool
    auth: AuthSwitchResult = field(default_factory=AuthSwitchResult)
    results: list[TerminalReloadResult] = field(default_factory=list)
    reloaded_count: int = 0
    skipped_count: int = 0
    failed_count: int = 0
    planned_count: int = 0
    warnings: list[str] = field(default_factory=list)
    summary: str = ""
    snapshot_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "dry_run": self.dry_run,
            "reload_only": self.reload_only,
            "no_reload": self.no_reload,
            "auth": self.auth.to_dict(),
            "results": [item.to_dict() for item in self.results],
            "reloaded_count": self.reloaded_count,
            "skipped_count": self.skipped_count,
            "failed_count": self.failed_count,
            "planned_count": self.planned_count,
            "warnings": list(self.warnings),
            "summary": self.summary,
            "snapshot_path": self.snapshot_path,
        }


def _returncode(proc: Any) -> int | None:
    if proc is None or isinstance(proc, BaseException):
        return None
    if isinstance(proc, int):
        return proc
    rc = getattr(proc, "returncode", None)
    if rc is None and isinstance(proc, dict):
        rc = proc.get("returncode")
    if rc is None:
        return None
    try:
        return int(rc)
    except (TypeError, ValueError):
        return None


def _stream_text(proc: Any, name: str) -> str:
    if proc is None or isinstance(proc, BaseException):
        return ""
    value = getattr(proc, name, "")
    if value is None and isinstance(proc, dict):
        value = proc.get(name, "")
    return value if isinstance(value, str) else ""


def _positive_pid(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if isinstance(value, str) and value.strip().isdigit():
        parsed = int(value.strip())
        return parsed if parsed > 0 else None
    return None


def _timeout_budget(seconds: float, *, floor: float = 0.1) -> float:
    try:
        value = float(seconds)
    except (TypeError, ValueError):
        value = floor
    if value < floor:
        return floor
    return value


@dataclass
class _HcView:
    state: str = ""
    status_state: str = ""
    fg_name: str = ""
    fg_pid: int | None = None
    fg_argv: list[str] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def is_agy(self) -> bool:
        if (self.fg_name or "").strip().lower() == "agy":
            return True
        if not self.fg_argv:
            return False
        base = str(self.fg_argv[0]).replace("\\", "/").rsplit("/", 1)[-1].lower()
        return base in {"agy", "agy.exe"}


def _parse_hc_view(proc: Any) -> _HcView | None:
    rc = _returncode(proc)
    if proc is None or isinstance(proc, BaseException) or rc not in (0, None):
        return None
    raw = _stream_text(proc, "stdout").strip()
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(data, dict):
        return None
    foreground = data.get("foreground")
    if not isinstance(foreground, dict):
        foreground = {}
    argv = foreground.get("argv")
    if not isinstance(argv, list):
        argv = []
    status = data.get("status")
    if isinstance(status, dict):
        status_state = str(status.get("state") or "")
    elif isinstance(status, str):
        status_state = status
    else:
        status_state = ""
    name = str(foreground.get("name") or "")
    return _HcView(
        state=str(data.get("state") or ""),
        status_state=status_state,
        fg_name=name,
        fg_pid=_positive_pid(foreground.get("pid")),
        fg_argv=[str(part) for part in argv],
        raw=data,
    )


def _capture(
    argv: Sequence[str],
    *,
    run_cmd: Callable[..., Any] | None,
    timeout: float,
    env: dict[str, str] | None = None,
) -> Any:
    """Run one headless command. stdin is always DEVNULL so hc/agy cannot block on a TTY."""
    fn = subprocess.run if run_cmd is None else run_cmd
    kwargs: dict[str, Any] = {
        "stdin": subprocess.DEVNULL,
        "capture_output": True,
        "text": True,
        "timeout": timeout,
        "check": False,
    }
    if env is not None:
        kwargs["env"] = env
    try:
        return fn(list(argv), **kwargs)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return exc


def _result_from_item(
    item: ReloadPlanItem,
    *,
    status: str,
    reason: str = "",
    error: str = "",
    old_state: str | None = None,
    old_pid: int | None = None,
    new_pid: int | None = None,
    quit_method: str = "",
    elapsed_ms: int = 0,
) -> TerminalReloadResult:
    term = item.terminal
    return TerminalReloadResult(
        address=term.address,
        where=term.where,
        cwd=term.fg_cwd or term.root_cwd or "",
        status=status,
        reason=reason,
        error=error,
        old_state=term.status_state if old_state is None else old_state,
        old_pid=term.fg_pid if old_pid is None else old_pid,
        new_pid=new_pid,
        conversation_id=term.conversation_id,
        conversation_source=term.conversation_source,
        resume_strategy=item.resume_strategy,
        resume_command=item.resume_command,
        quit_method=quit_method,
        elapsed_ms=max(0, int(elapsed_ms)),
    )


def _count_status(results: Sequence[TerminalReloadResult], status: str) -> int:
    return sum(1 for item in results if item.status == status)


def _busy_terminal_skipped(report: AgySwitchReport) -> bool:
    for item in report.results:
        if item.status != "skipped":
            continue
        reason = (item.reason or "").strip().lower()
        if reason in _BUSY_SKIP_REASONS or "working" in reason or "blocked" in reason:
            return True
        if (item.old_state or "") in {"working", "blocked"}:
            return True
    return False


def get_agy_login_status(
    *,
    run_cmd: Callable[..., Any] | None = None,
    timeout: float = 10.0,
) -> tuple[bool, str]:
    """Run `agy login --status` (stdin=DEVNULL) and return (signed_in, status_text)."""
    proc = _capture(
        ["agy", "login", "--status"],
        run_cmd=run_cmd,
        timeout=timeout,
    )
    if isinstance(proc, (OSError, subprocess.TimeoutExpired)):
        return False, str(proc)
    rc = _returncode(proc)
    text = (_stream_text(proc, "stdout") or _stream_text(proc, "stderr")).strip()
    return rc == 0, text


def run_official_auth_switch(
    *,
    use_browser: bool = False,
    quiet: bool = False,
    run_cmd: Callable[..., Any] | None = None,
    run_interactive: Callable[..., Any] | None = None,
) -> AuthSwitchResult:
    """Execute official `agy login --status`, `agy logout`, `agy login`, and `agy usage`.

    Interactive OAuth prompts stay on the terminal. In quiet / `--json` mode they
    are redirected to stderr so the caller's stdout remains a single JSON document.
    """
    interactive = run_interactive or subprocess.run
    sink = sys.stderr if quiet else None

    def _interact(argv: Sequence[str]) -> Any:
        # stdin=None keeps the official login/logout/usage prompts attached to the TTY.
        return interactive(
            list(argv),
            stdin=None,
            stdout=sink,
            stderr=sink,
            check=False,
        )

    _old_ok, old_status = get_agy_login_status(run_cmd=run_cmd)
    logout_rc: int | None = None
    try:
        logout_proc = _interact(["agy", "logout"])
        logout_rc = _returncode(logout_proc)
    except KeyboardInterrupt:
        return AuthSwitchResult(
            executed=True,
            ok=False,
            cancelled=True,
            old_status=old_status,
            error="cancelled_by_user",
        )
    except (OSError, subprocess.TimeoutExpired):
        # A non-zero or missing logout is tolerated when the CLI is already signed out.
        logout_rc = None

    login_argv = ["agy", "login"] if use_browser else ["agy", "login", "--no-browser"]
    try:
        login_proc = _interact(login_argv)
    except KeyboardInterrupt:
        return AuthSwitchResult(
            executed=True,
            ok=False,
            cancelled=True,
            old_status=old_status,
            logout_rc=logout_rc,
            error="cancelled_by_user",
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return AuthSwitchResult(
            executed=True,
            ok=False,
            old_status=old_status,
            logout_rc=logout_rc,
            error=str(exc),
        )
    login_rc = _returncode(login_proc)
    if login_rc != 0:
        return AuthSwitchResult(
            executed=True,
            ok=False,
            old_status=old_status,
            logout_rc=logout_rc,
            login_rc=login_rc,
            error="login_failed",
        )

    new_ok, new_status = get_agy_login_status(run_cmd=run_cmd)
    if not new_ok:
        return AuthSwitchResult(
            executed=True,
            ok=False,
            old_status=old_status,
            new_status=new_status,
            logout_rc=logout_rc,
            login_rc=login_rc,
            error="login_status_unverified",
        )

    usage_rc: int | None = None
    try:
        usage_proc = _interact(["agy", "usage"])
        usage_rc = _returncode(usage_proc)
    except (KeyboardInterrupt, OSError, subprocess.TimeoutExpired):
        usage_rc = None
    return AuthSwitchResult(
        executed=True,
        ok=True,
        old_status=old_status,
        new_status=new_status,
        logout_rc=logout_rc,
        login_rc=login_rc,
        usage_rc=usage_rc,
    )


def _normalized_conversation_id(value: str | None) -> str:
    text = str(value or "").strip().lower()
    if agy_discovery.UUID_RE.fullmatch(text):
        return text
    return ""


def _foreground_is_shell(view: _HcView | None) -> bool:
    """True only for an interactive shell prompt, never for vim or another program."""
    if view is None or view.is_agy:
        return False
    tokens: list[str] = []
    if view.fg_name:
        tokens.append(view.fg_name)
    if view.fg_argv:
        tokens.append(view.fg_argv[0])
    for token in tokens:
        base = os.path.basename(token.strip()).lstrip("-").lower()
        if base in agy_discovery.SHELL_NAMES:
            return True
    return False


def _status_blocks_reload(status_state: str, *, include_working: bool) -> bool:
    state = str(status_state or "")
    if state in agy_discovery.ELIGIBLE_STATES:
        return False
    if include_working and state in agy_discovery.WORKING_STATES:
        return False
    return True


def _session_was_replaced(
    item: ReloadPlanItem,
    view: _HcView,
    run_cmd: Callable[..., Any] | None,
) -> bool:
    """True when the live agy conversation is not the one captured before OAuth.

    A replacement process must not be quit and then resumed with the stale UUID.
    Live log and database identity outrank startup argv, matching discovery.
    """
    planned = _normalized_conversation_id(item.terminal.conversation_id)
    if not planned:
        return False
    live_pid = view.fg_pid
    detected, _source, _log = agy_discovery.detect_conversation_id(
        view.fg_argv,
        live_pid,
        run_cmd=run_cmd,
    )
    detected_id = _normalized_conversation_id(detected)
    if detected_id and detected_id != planned:
        return True
    planned_pid = item.terminal.fg_pid
    pid_replaced = (
        isinstance(planned_pid, int)
        and planned_pid > 0
        and isinstance(live_pid, int)
        and live_pid > 0
        and live_pid != planned_pid
    )
    # A new PID is the snapshotted session only when the live UUID still matches.
    # No confirming log, database, or argv leaves the replacement unidentified.
    if pid_replaced and detected_id != planned:
        return True
    return False


def _fallback_key_block_reason(
    snapshot: _HcView | None,
    old_pid: int | None,
    *,
    include_working: bool = False,
) -> str | None:
    """Why Ctrl+C must not be sent, or None when the original agy is still the target."""
    if snapshot is None or snapshot.state != "live" or not snapshot.is_agy:
        return "quit_timeout"
    pid_changed = (
        isinstance(old_pid, int)
        and old_pid > 0
        and isinstance(snapshot.fg_pid, int)
        and snapshot.fg_pid > 0
        and snapshot.fg_pid != old_pid
    )
    if pid_changed:
        return "session_changed"
    if snapshot.status_state == "blocked" or (
        snapshot.status_state == "working" and not include_working
    ):
        return "state_changed_during_login"
    return None


def _listing_discovery_failed(warnings: Sequence[str]) -> bool:
    for warning in warnings:
        text = str(warning)
        if text.startswith(("hc ls failed:", "hc ls exited ", "hc ls returned invalid JSON")):
            return True
    return False


def reload_single_terminal(
    item: ReloadPlanItem,
    *,
    options: AgySwitchOptions,
    run_cmd: Callable[..., Any] | None = None,
    kill_pid: Callable[[int, int], None] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    monotonic_fn: Callable[[], float] | None = None,
) -> TerminalReloadResult:
    """Re-verify, gracefully quit, and resume one shell-hosted local Herdr agy terminal.

    Every `hc` invocation gets `env=sanitize_hc_env()` and `stdin=DEVNULL`.
    `HC_TERMINAL_ID` in the environment would make `hc send` wrap `/quit` and
    the resume command in `<hc from='...'>` tags, which agy would treat as text.
    """
    sleep = sleep_fn or time.sleep
    now = monotonic_fn or time.monotonic
    started = now()
    address = item.terminal.address

    def elapsed() -> int:
        return max(0, int((now() - started) * 1000))

    def finish(**kwargs: Any) -> TerminalReloadResult:
        kwargs.setdefault("elapsed_ms", elapsed())
        return _result_from_item(item, **kwargs)

    if item.action != "reload":
        return finish(status="skipped", reason=item.reason or "")

    def hc(argv: Sequence[str], *, timeout: float) -> Any:
        # Fresh sanitized env on every call: never inherit HC_TERMINAL_ID.
        return _capture(
            argv,
            run_cmd=run_cmd,
            timeout=timeout,
            env=sanitize_hc_env(),
        )

    def hc_get() -> _HcView | None:
        return _parse_hc_view(hc(
            ["hc", "get", "--json", address],
            timeout=_timeout_budget(max(options.quit_timeout, options.resume_timeout, 1.0), floor=0.5),
        ))

    view = hc_get()
    if view is None or view.state != "live":
        return finish(
            status="skipped",
            reason="not_live",
            old_state="" if view is None else view.status_state,
            old_pid=None if view is None else (view.fg_pid or item.terminal.fg_pid),
        )
    if not view.is_agy:
        return finish(
            status="skipped",
            reason="exited_during_login",
            old_state=view.status_state,
            old_pid=view.fg_pid or item.terminal.fg_pid,
        )
    if _status_blocks_reload(view.status_state, include_working=options.include_working):
        return finish(
            status="skipped",
            reason="state_changed_during_login",
            old_state=view.status_state,
            old_pid=view.fg_pid or item.terminal.fg_pid,
        )

    def refuse_replaced_session(current: _HcView) -> TerminalReloadResult | None:
        if not _session_was_replaced(item, current, run_cmd):
            return None
        return finish(
            status="failed",
            reason="session_changed",
            error="session_changed",
            old_state=current.status_state,
            old_pid=current.fg_pid or item.terminal.fg_pid,
        )

    def refresh_after_open_file_probe(prior: _HcView) -> TerminalReloadResult | None:
        """Re-read hc after a live lsof/log probe, before /quit or interrupt.

        The open-file check can take seconds. Status, liveness, and fg pid may
        change during that window and must be observed again before any key is sent.
        """
        nonlocal view, observed_state
        if not _normalized_conversation_id(item.terminal.conversation_id):
            return None
        refreshed = hc_get()
        prior_pid = prior.fg_pid or item.terminal.fg_pid
        if refreshed is None or refreshed.state != "live":
            return finish(
                status="skipped",
                reason="not_live",
                old_state="" if refreshed is None else refreshed.status_state,
                old_pid=prior_pid,
            )
        if not refreshed.is_agy:
            return finish(
                status="skipped",
                reason="exited_during_login",
                old_state=refreshed.status_state,
                old_pid=refreshed.fg_pid or prior_pid,
            )
        if _status_blocks_reload(refreshed.status_state, include_working=options.include_working):
            return finish(
                status="skipped",
                reason="state_changed_during_login",
                old_state=refreshed.status_state,
                old_pid=refreshed.fg_pid or prior_pid,
            )
        refreshed_pid = refreshed.fg_pid
        probed_pid = prior.fg_pid
        if (
            isinstance(probed_pid, int)
            and probed_pid > 0
            and isinstance(refreshed_pid, int)
            and refreshed_pid > 0
            and refreshed_pid != probed_pid
        ):
            return finish(
                status="failed",
                reason="session_changed",
                error="session_changed",
                old_state=refreshed.status_state,
                old_pid=probed_pid,
            )
        view = refreshed
        observed_state = refreshed.status_state
        return None

    replaced = refuse_replaced_session(view)
    if replaced is not None:
        return replaced
    raced = refresh_after_open_file_probe(view)
    if raced is not None:
        return raced

    old_pid = view.fg_pid or item.terminal.fg_pid
    observed_state = view.status_state

    if options.include_working and view.status_state == "working":
        interrupt_budget = min(3.0, max(0.5, options.quit_timeout * 0.4))
        hc(["hc", "interrupt", address], timeout=interrupt_budget)
        interrupt_deadline = now() + interrupt_budget
        while True:
            refreshed = hc_get()
            if refreshed is not None:
                view = refreshed
                observed_state = view.status_state
                if view.status_state != "working":
                    break
            if now() >= interrupt_deadline:
                break
            delay = min(DEFAULT_POLL_INTERVAL_SECS, interrupt_deadline - now())
            if delay <= 0:
                break
            sleep(delay)
        if view is None or view.state != "live":
            return finish(
                status="skipped",
                reason="not_live",
                old_state=observed_state,
                old_pid=old_pid,
            )
        if not view.is_agy:
            return finish(
                status="skipped",
                reason="exited_during_login",
                old_state=view.status_state,
                old_pid=old_pid,
            )
        if _status_blocks_reload(view.status_state, include_working=True):
            return finish(
                status="skipped",
                reason="state_changed_during_login",
                old_state=view.status_state,
                old_pid=old_pid,
            )
        replaced = refuse_replaced_session(view)
        if replaced is not None:
            return replaced
        raced = refresh_after_open_file_probe(view)
        if raced is not None:
            return raced
        observed_state = view.status_state
        old_pid = view.fg_pid or old_pid

    def agy_has_left(snapshot: _HcView | None) -> bool:
        if snapshot is None or snapshot.state != "live" or snapshot.is_agy:
            return False
        return snapshot.fg_pid != old_pid

    def poll_until(deadline: float) -> tuple[str, _HcView | None]:
        while True:
            snapshot = hc_get()
            if snapshot is None:
                if now() >= deadline:
                    return "unreadable", None
            elif snapshot.state != "live":
                return "dead", snapshot
            elif agy_has_left(snapshot):
                return "exited", snapshot
            elif now() >= deadline:
                return "timeout", snapshot
            else:
                delay = min(DEFAULT_POLL_INTERVAL_SECS, deadline - now())
                if delay <= 0:
                    return "timeout", snapshot
                sleep(delay)
                continue
            delay = min(DEFAULT_POLL_INTERVAL_SECS, max(0.0, deadline - now()))
            if delay <= 0:
                return "unreadable", None
            sleep(delay)

    quit_started = now()
    quit_budget = max(0.0, float(options.quit_timeout))
    half_deadline = quit_started + quit_budget * 0.5
    full_deadline = quit_started + quit_budget
    hc(["hc", "send", address, "/quit"], timeout=_timeout_budget(quit_budget))
    kind, snapshot = poll_until(half_deadline)
    quit_method = ""
    if kind == "dead":
        return finish(
            status="failed",
            reason="terminal_exited_on_quit",
            error="terminal_exited_on_quit",
            old_state=observed_state,
            old_pid=old_pid,
        )
    if kind == "exited":
        quit_method = "slash_quit"
    else:
        def refuse_keys(snapshot_now: _HcView | None) -> TerminalReloadResult | None:
            reason = _fallback_key_block_reason(
                snapshot_now,
                old_pid,
                include_working=options.include_working,
            )
            if reason is None:
                return None
            return finish(
                status="failed",
                reason=reason,
                error=reason,
                old_state=observed_state,
                old_pid=old_pid,
            )

        def note_departure(snapshot_now: _HcView | None) -> TerminalReloadResult | None:
            """Record a clean return to the shell, or fail if the terminal died."""
            nonlocal quit_method
            if snapshot_now is not None and snapshot_now.state != "live":
                return finish(
                    status="failed",
                    reason="terminal_exited_on_quit",
                    error="terminal_exited_on_quit",
                    old_state=observed_state,
                    old_pid=old_pid,
                )
            if agy_has_left(snapshot_now):
                quit_method = "ctrl_c_2x"
            return None

        departed = note_departure(snapshot)
        if departed is not None:
            return departed
        if not quit_method:
            refused = refuse_keys(snapshot)
            if refused is not None:
                return refused
            hc(["hc", "keys", address, "ctrl+c"], timeout=_timeout_budget(quit_budget))
            sleep(0.3)
            mid = hc_get()
            departed = note_departure(mid)
            if departed is not None:
                return departed
        if not quit_method:
            refused = refuse_keys(mid)
            if refused is not None:
                return refused
            hc(["hc", "keys", address, "ctrl+c"], timeout=_timeout_budget(quit_budget))
            kind, snapshot = poll_until(full_deadline)
            if kind == "dead":
                return finish(
                    status="failed",
                    reason="terminal_exited_on_quit",
                    error="terminal_exited_on_quit",
                    old_state=observed_state,
                    old_pid=old_pid,
                )
            if kind == "exited":
                quit_method = "ctrl_c_2x"
            else:
                verified = snapshot
                if verified is None or not (verified.state == "live" and verified.is_agy):
                    verified = hc_get()
                same_process = (
                    verified is not None
                    and verified.state == "live"
                    and verified.is_agy
                    and verified.fg_pid is not None
                    and old_pid is not None
                    and verified.fg_pid == old_pid
                )
                if options.force and same_process:
                    killer = kill_pid or os.kill
                    try:
                        killer(int(old_pid), signal.SIGTERM)
                    except OSError:
                        pass
                    sig_budget = min(3.0, max(0.5, options.quit_timeout * 0.5))
                    kind, snapshot = poll_until(now() + sig_budget)
                    if kind == "dead":
                        return finish(
                            status="failed",
                            reason="terminal_exited_on_quit",
                            error="terminal_exited_on_quit",
                            old_state=observed_state,
                            old_pid=old_pid,
                        )
                    if kind == "exited":
                        quit_method = "sigterm"
                if not quit_method:
                    # Still running agy: never paste the resume command into it.
                    return finish(
                        status="failed",
                        reason="quit_timeout",
                        error="quit_timeout",
                        old_state=observed_state,
                        old_pid=old_pid,
                    )

    sleep(DEFAULT_SETTLE_SECS)
    settled = hc_get()
    if not _foreground_is_shell(settled):
        # agy left, but the pane is vim or another program — never type into it.
        return finish(
            status="failed",
            reason="foreground_not_shell",
            error="foreground_not_shell",
            old_state=observed_state,
            old_pid=old_pid,
            quit_method=quit_method,
        )
    resume = hc(
        ["hc", "send", address, item.resume_command],
        timeout=_timeout_budget(options.resume_timeout),
    )
    resume_rc = _returncode(resume)
    if isinstance(resume, BaseException) or resume_rc != 0:
        detail = resume if isinstance(resume, BaseException) else _stream_text(resume, "stderr")
        return finish(
            status="failed",
            reason="resume_send_failed",
            error=(str(detail).strip() or "resume_send_failed"),
            old_state=observed_state,
            old_pid=old_pid,
            quit_method=quit_method,
        )

    resume_deadline = now() + max(0.0, float(options.resume_timeout))
    while True:
        resumed = hc_get()
        if resumed is None:
            if now() >= resume_deadline:
                return finish(
                    status="failed",
                    reason="resume_timeout",
                    error="resume_timeout",
                    old_state=observed_state,
                    old_pid=old_pid,
                    quit_method=quit_method,
                )
        elif resumed.state != "live":
            return finish(
                status="failed",
                reason="terminal_exited_on_resume",
                error="terminal_exited_on_resume",
                old_state=observed_state,
                old_pid=old_pid,
                quit_method=quit_method,
            )
        elif (
            resumed.is_agy
            and isinstance(resumed.fg_pid, int)
            and resumed.fg_pid > 0
            and resumed.fg_pid != old_pid
        ):
            return finish(
                status="reloaded",
                reason="",
                old_state=observed_state,
                old_pid=old_pid,
                new_pid=resumed.fg_pid,
                quit_method=quit_method,
            )
        elif now() >= resume_deadline:
            return finish(
                status="failed",
                reason="resume_timeout",
                error="resume_timeout",
                old_state=observed_state,
                old_pid=old_pid,
                quit_method=quit_method,
            )
        delay = min(DEFAULT_POLL_INTERVAL_SECS, max(0.0, resume_deadline - now()))
        if delay <= 0:
            return finish(
                status="failed",
                reason="resume_timeout",
                error="resume_timeout",
                old_state=observed_state,
                old_pid=old_pid,
                quit_method=quit_method,
            )
        sleep(delay)


def reload_herdr_terminals(
    plan: Sequence[ReloadPlanItem],
    *,
    options: AgySwitchOptions,
    run_cmd: Callable[..., Any] | None = None,
    kill_pid: Callable[[int, int], None] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    monotonic_fn: Callable[[], float] | None = None,
) -> list[TerminalReloadResult]:
    """Reload planned terminals concurrently while preserving original plan order."""
    ordered = list(plan)
    results: list[TerminalReloadResult | None] = [None] * len(ordered)
    reload_indexes = [index for index, item in enumerate(ordered) if item.action == "reload"]
    for index, item in enumerate(ordered):
        if item.action == "reload":
            continue
        results[index] = reload_single_terminal(
            item,
            options=options,
            run_cmd=run_cmd,
            kill_pid=kill_pid,
            sleep_fn=sleep_fn,
            monotonic_fn=monotonic_fn,
        )
    if not reload_indexes:
        return [item for item in results if item is not None]

    workers = max(1, min(int(options.concurrency), len(reload_indexes)))

    def _reload_at(index: int) -> tuple[int, TerminalReloadResult]:
        try:
            outcome = reload_single_terminal(
                ordered[index],
                options=options,
                run_cmd=run_cmd,
                kill_pid=kill_pid,
                sleep_fn=sleep_fn,
                monotonic_fn=monotonic_fn,
            )
        except Exception as exc:  # a worker failure must not drop the plan slot
            outcome = _result_from_item(
                ordered[index],
                status="failed",
                reason="reload_exception",
                error=str(exc),
            )
        return index, outcome

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(_reload_at, index) for index in reload_indexes]
        for future in as_completed(futures):
            index, outcome = future.result()
            results[index] = outcome
    return [item for item in results if item is not None]


def save_last_report(
    report: AgySwitchReport,
    *,
    state_dir: Path | None = None,
) -> str:
    """Atomically save a sanitized JSON report to `$HFLOW_HOME/agy-switch-last.json`."""
    previous_path = report.snapshot_path
    tmp_name = ""
    try:
        directory = Path(state_dir) if state_dir is not None else hflow_home()
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / "agy-switch-last.json"
        report.snapshot_path = str(target)
        payload = json.dumps(report.to_dict(), ensure_ascii=False, indent=2) + "\n"
        fd, tmp_name = tempfile.mkstemp(prefix=".agy-switch-", suffix=".tmp", dir=directory)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
        tmp_name = ""
        return str(target)
    except OSError:
        report.snapshot_path = previous_path
        return ""
    finally:
        if tmp_name:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass


def format_switch_report(report: AgySwitchReport) -> str:
    """Format a concise human-readable summary of the switch and Herdr reload results."""
    title = "Antigravity 账号切换"
    flags: list[str] = []
    if report.dry_run:
        flags.append("演练")
    if report.reload_only:
        flags.append("仅重载")
    if report.no_reload:
        flags.append("不重载终端")
    if flags:
        title += "（" + "、".join(flags) + "）"
    lines = [title, ""]

    auth = report.auth
    if auth.old_status or auth.new_status:
        lines.append(f"切换前：{auth.old_status or '未知'}")
        if auth.executed or (auth.new_status and auth.new_status != auth.old_status):
            lines.append(f"切换后：{auth.new_status or '未知'}")
    if auth.cancelled:
        lines.append("认证：已取消（cancelled_by_user）")
    elif not auth.ok:
        lines.append(f"认证：失败（{auth.error or 'auth_failed'}）")
    elif auth.executed:
        lines.append("认证：成功")
    elif report.reload_only:
        lines.append("认证：未执行（仅重载已登录会话）")
    else:
        lines.append("认证：未执行")
    if auth.executed:
        lines.append(
            "命令退出码："
            f"logout={auth.logout_rc if auth.logout_rc is not None else '-'} "
            f"login={auth.login_rc if auth.login_rc is not None else '-'} "
            f"usage={auth.usage_rc if auth.usage_rc is not None else '-'}"
        )
    lines.append(
        "统计："
        f"重载 {report.reloaded_count}，"
        f"跳过 {report.skipped_count}，"
        f"失败 {report.failed_count}，"
        f"计划 {report.planned_count}"
    )
    if report.results:
        lines.append("")
        lines.append("终端\t位置\t状态\t原因\t退出方式\t旧PID\t新PID\t恢复命令")
        for item in report.results:
            label = _STATUS_LABELS.get(item.status, item.status)
            reason = item.reason or item.error or "-"
            lines.append(
                f"{item.address}\t{item.where or '-'}\t{label}\t{reason}\t"
                f"{item.quit_method or '-'}\t"
                f"{'' if item.old_pid is None else item.old_pid}\t"
                f"{'' if item.new_pid is None else item.new_pid}\t"
                f"{item.resume_command or '-'}"
            )
    if report.warnings:
        lines.append("")
        lines.append("警告：")
        for warning in report.warnings:
            lines.append(f"- {warning}")
    if _busy_terminal_skipped(report) and (report.auth.ok or report.dry_run or report.reload_only):
        lines.append("")
        lines.append("有工作中或阻塞的终端被跳过。确认它们空闲后可执行：hflow agy-switch --reload-only")
    if report.snapshot_path:
        lines.append("")
        lines.append(f"记录：{report.snapshot_path}")
    return "\n".join(lines).rstrip() + "\n"


def _preview_result(item: ReloadPlanItem) -> TerminalReloadResult:
    if item.action == "reload":
        return _result_from_item(item, status="planned", reason=item.reason or "dry_run")
    return _result_from_item(item, status="skipped", reason=item.reason or "")


def _aborted_result(item: ReloadPlanItem) -> TerminalReloadResult:
    if item.action == "reload":
        return _result_from_item(item, status="skipped", reason="auth_aborted")
    return _result_from_item(item, status="skipped", reason=item.reason or "")


def run_agy_switch(
    options: AgySwitchOptions,
    *,
    current_terminal_id: str | None = None,
    run_cmd: Callable[..., Any] | None = None,
    run_interactive: Callable[..., Any] | None = None,
    kill_pid: Callable[[int, int], None] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    monotonic_fn: Callable[[], float] | None = None,
    state_dir: Path | None = None,
) -> AgySwitchReport:
    """Orchestrate official agy account switch and post-login local Herdr batch reload."""
    warnings: list[str] = []
    plan: list[ReloadPlanItem] = []
    if not options.no_reload:
        discovered, found_warnings = agy_discovery.discover_herdr_agy_terminals(
            current_terminal_id=current_terminal_id,
            run_cmd=run_cmd,
        )
        if found_warnings:
            warnings.extend(str(item) for item in found_warnings)
        plan = list(agy_discovery.plan_herdr_reloads(
            discovered,
            include_working=options.include_working,
            continue_only=options.continue_only,
            target_terminals=options.target_terminals,
        ))

    auth = AuthSwitchResult()
    results: list[TerminalReloadResult]
    if options.dry_run:
        _signed_in, status_text = get_agy_login_status(run_cmd=run_cmd)
        auth = AuthSwitchResult(
            executed=False,
            ok=True,
            old_status=status_text,
            new_status=status_text,
        )
        results = [_preview_result(item) for item in plan]
    elif options.reload_only:
        auth = AuthSwitchResult(executed=False, ok=True)
        results = reload_herdr_terminals(
            plan,
            options=options,
            run_cmd=run_cmd,
            kill_pid=kill_pid,
            sleep_fn=sleep_fn,
            monotonic_fn=monotonic_fn,
        ) if plan else []
    else:
        auth = run_official_auth_switch(
            use_browser=options.use_browser,
            quiet=options.quiet,
            run_cmd=run_cmd,
            run_interactive=run_interactive,
        )
        if not auth.ok:
            # Login did not stick: do not quit or resume any Herdr terminal.
            results = [_aborted_result(item) for item in plan]
        elif plan:
            results = reload_herdr_terminals(
                plan,
                options=options,
                run_cmd=run_cmd,
                kill_pid=kill_pid,
                sleep_fn=sleep_fn,
                monotonic_fn=monotonic_fn,
            )
        else:
            results = []

    discovery_failed = (not options.no_reload) and _listing_discovery_failed(warnings)
    report = AgySwitchReport(
        ok=bool(auth.ok and not discovery_failed and _count_status(results, "failed") == 0),
        dry_run=options.dry_run,
        reload_only=options.reload_only,
        no_reload=options.no_reload,
        auth=auth,
        results=results,
        reloaded_count=_count_status(results, "reloaded"),
        skipped_count=_count_status(results, "skipped"),
        failed_count=_count_status(results, "failed"),
        planned_count=_count_status(results, "planned"),
        warnings=warnings,
    )
    report.summary = format_switch_report(report)
    if not options.dry_run:
        report.snapshot_path = save_last_report(report, state_dir=state_dir)
        if report.snapshot_path:
            report.summary = format_switch_report(report)
            save_last_report(report, state_dir=state_dir)
    return report
