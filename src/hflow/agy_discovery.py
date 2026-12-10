"""Stdlib-only discovery, conversation-ID resolution, and reload planning for local Herdr agy terminals.

Wave 0 frozen contract stub: Wave 1 shard implements the body while preserving
all exported constants, dataclass schemas, and function signatures.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
import os
import re
import shlex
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


def is_hflow_worker_terminal(name: str | None, labels: Mapping[str, Any] | None) -> bool:
    """Return True if a terminal belongs to an hflow-managed worker."""
    raise NotImplementedError("Wave 1 shard: discovery")


def is_agy_terminal(ls_entry: Mapping[str, Any], detail: Mapping[str, Any] | None = None) -> bool:
    """Return True if the Herdr terminal is running Antigravity CLI (agy)."""
    raise NotImplementedError("Wave 1 shard: discovery")


def is_shell_hosted_terminal(detail: Mapping[str, Any]) -> bool:
    """Return True if agy is running as a foreground job inside a persistent interactive shell."""
    raise NotImplementedError("Wave 1 shard: discovery")


def extract_conversation_id_from_argv(argv: Sequence[str]) -> str | None:
    """Extract a validated conversation UUID from agy CLI flags (-r/--resume/--conversation)."""
    raise NotImplementedError("Wave 1 shard: discovery")


def extract_conversation_id_from_log_text(text: str) -> str | None:
    """Extract the most recent active conversation UUID from agy cli-*.log text."""
    raise NotImplementedError("Wave 1 shard: discovery")


def inspect_process_open_files(
    pid: int,
    *,
    run_cmd: Callable[..., Any] | None = None,
    timeout: float = 5.0,
) -> tuple[str | None, list[str]]:
    """Inspect a live agy process via lsof (stdin=DEVNULL) and return (log_path, db_uuids)."""
    raise NotImplementedError("Wave 1 shard: discovery")


def detect_conversation_id(
    fg_argv: Sequence[str],
    fg_pid: int | None,
    *,
    run_cmd: Callable[..., Any] | None = None,
    log_tail_bytes: int = DEFAULT_LOG_TAIL_BYTES,
) -> tuple[str | None, str, str | None]:
    """Resolve active conversation UUID with priority argv -> cli-*.log -> unique .db."""
    raise NotImplementedError("Wave 1 shard: discovery")


def build_resume_argv(
    fg_argv: Sequence[str],
    conversation_id: str | None,
    *,
    continue_only: bool = False,
) -> tuple[list[str], str]:
    """Build agy resume argv preserving original flags and selecting -r <uuid> or -c."""
    raise NotImplementedError("Wave 1 shard: discovery")


def format_shell_command(argv: Sequence[str]) -> str:
    """Format an argv list into a POSIX shell command string."""
    parts = [str(part) for part in argv if str(part)]
    return shlex.join(parts) if parts else "agy -c"


def discover_herdr_agy_terminals(
    *,
    current_terminal_id: str | None = None,
    run_cmd: Callable[..., Any] | None = None,
    timeout: float = 10.0,
) -> tuple[list[AgyTerminalInfo], list[str]]:
    """Discover local Herdr terminals running agy and return (terminals, warnings)."""
    raise NotImplementedError("Wave 1 shard: discovery")


def plan_herdr_reloads(
    terminals: Sequence[AgyTerminalInfo],
    *,
    include_working: bool = False,
    continue_only: bool = False,
    target_terminals: Sequence[str] | None = None,
) -> list[ReloadPlanItem]:
    """Classify discovered Herdr agy terminals into reload vs skip plan items."""
    raise NotImplementedError("Wave 1 shard: discovery")
