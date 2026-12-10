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
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable

from .agy_discovery import ReloadPlanItem

DEFAULT_QUIT_TIMEOUT_SECS: float = 8.0
DEFAULT_RESUME_TIMEOUT_SECS: float = 15.0
DEFAULT_CONCURRENCY: int = 6
DEFAULT_POLL_INTERVAL_SECS: float = 0.25
DEFAULT_SETTLE_SECS: float = 0.30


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


def get_agy_login_status(
    *,
    run_cmd: Callable[..., Any] | None = None,
    timeout: float = 10.0,
) -> tuple[bool, str]:
    """Run `agy login --status` (stdin=DEVNULL) and return (signed_in, status_text)."""
    raise NotImplementedError("Wave 1 shard: switch-core")


def run_official_auth_switch(
    *,
    use_browser: bool = False,
    quiet: bool = False,
    run_cmd: Callable[..., Any] | None = None,
    run_interactive: Callable[..., Any] | None = None,
) -> AuthSwitchResult:
    """Execute official `agy login --status`, `agy logout`, `agy login`, and `agy usage`."""
    raise NotImplementedError("Wave 1 shard: switch-core")


def reload_single_terminal(
    item: ReloadPlanItem,
    *,
    options: AgySwitchOptions,
    run_cmd: Callable[..., Any] | None = None,
    kill_pid: Callable[[int, int], None] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    monotonic_fn: Callable[[], float] | None = None,
) -> TerminalReloadResult:
    """Re-verify, gracefully quit, and resume one shell-hosted local Herdr agy terminal."""
    raise NotImplementedError("Wave 1 shard: switch-core")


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
    raise NotImplementedError("Wave 1 shard: switch-core")


def save_last_report(
    report: AgySwitchReport,
    *,
    state_dir: Path | None = None,
) -> str:
    """Atomically save a sanitized JSON report to `$HFLOW_HOME/agy-switch-last.json`."""
    raise NotImplementedError("Wave 1 shard: switch-core")


def format_switch_report(report: AgySwitchReport) -> str:
    """Format a concise human-readable summary of the switch and Herdr reload results."""
    raise NotImplementedError("Wave 1 shard: switch-core")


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
    raise NotImplementedError("Wave 1 shard: switch-core")
