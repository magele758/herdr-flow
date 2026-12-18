"""Shared git worktree/branch GC, coordinator liveness, dead-run reconciliation, v3 stop, and SIGKILL watchdog.

Wave 0 contract module — all signatures below are frozen for Wave 2 shards.
Pure Python 3.10+ stdlib only.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable

MANAGED_BRANCH_PREFIXES: tuple[str, ...] = ("hf-", "opc/")
DEFAULT_LIVENESS_GRACE_SECS: float = 900.0
WATCHDOG_INTERNAL_FLAG: str = "__hflow_watchdog"


@dataclass
class WorktreeGcPlan:
    repo_path: str
    worktree_path: str
    branch: str = ""
    run_id: str = ""
    action: str = "keep"  # "remove" | "keep" | "prune_stale"
    reason: str = ""
    unique_commits: list[str] = field(default_factory=list)
    dirty: bool = False
    discard_unmerged: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class WorktreeGcReport:
    dry_run: bool = True
    ok: bool = True
    plans: list[WorktreeGcPlan] = field(default_factory=list)
    removed_worktrees: list[str] = field(default_factory=list)
    removed_branches: list[str] = field(default_factory=list)
    pruned_registrations: list[str] = field(default_factory=list)
    kept_paths: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "dry_run": self.dry_run,
            "ok": self.ok,
            "plans": [plan.to_dict() for plan in self.plans],
            "removed_worktrees": list(self.removed_worktrees),
            "removed_branches": list(self.removed_branches),
            "pruned_registrations": list(self.pruned_registrations),
            "kept_paths": list(self.kept_paths),
            "errors": list(self.errors),
        }


@dataclass
class StopRunReport:
    run_id: str
    dry_run: bool = True
    ok: bool = True
    previous_status: str = ""
    new_status: str = ""
    coordinator_liveness: str = "unknown"
    coordinator_pid: int = 0
    signalled_coordinator: bool = False
    closed_terminals: list[str] = field(default_factory=list)
    planned_terminals: list[str] = field(default_factory=list)
    git_gc: WorktreeGcReport = field(default_factory=WorktreeGcReport)
    errors: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "dry_run": self.dry_run,
            "ok": self.ok,
            "previous_status": self.previous_status,
            "new_status": self.new_status,
            "coordinator_liveness": self.coordinator_liveness,
            "coordinator_pid": self.coordinator_pid,
            "signalled_coordinator": self.signalled_coordinator,
            "closed_terminals": list(self.closed_terminals),
            "planned_terminals": list(self.planned_terminals),
            "git_gc": self.git_gc.to_dict(),
            "errors": list(self.errors),
            "notes": list(self.notes),
        }


def acquire_coordinator_lock(run_dir: Path | str) -> Any:
    """Acquire a non-blocking advisory lock on ``<run_dir>/coordinator.lock``."""
    return None


def release_coordinator_lock(lock_handle: Any, run_dir: Path | str | None = None) -> None:
    """Release an acquired coordinator lock handle."""
    return None


def coordinator_liveness(
    runs_dirs: list[Path],
    run_id: str,
    *,
    updated_at: str = "",
    now: float | None = None,
    grace_secs: float = DEFAULT_LIVENESS_GRACE_SECS,
) -> str:
    """Return ``'live'``, ``'dead'``, or ``'unknown'`` for a run's coordinator."""
    return "unknown"


def plan_run_git_gc(
    repo: Path | str,
    attempts: list[dict[str, Any]],
    *,
    run_id: str = "",
    target_branch: str = "main",
    base_sha: str = "",
    discard_unmerged: bool = False,
    active_paths: set[str] | tuple[str, ...] = (),
    extra_worktrees: list[tuple[str, str]] | None = None,
) -> list[WorktreeGcPlan]:
    """Plan safe git worktree & managed branch cleanup without mutating git state."""
    return []


def apply_run_git_gc(
    plans: list[WorktreeGcPlan],
    *,
    prune_registrations: bool = True,
) -> WorktreeGcReport:
    """Execute planned worktree removals, safe branch deletions, and stale registration prune."""
    return WorktreeGcReport(dry_run=False, ok=True, plans=list(plans))


def prune_stale_registrations(
    repo: Path | str,
    *,
    allowed_prefixes: tuple[str, ...] = MANAGED_BRANCH_PREFIXES,
) -> list[str]:
    """Safely prune stale git worktree registrations whose directories are already missing."""
    return []


def reconcile_dead_runs(
    ledger: Any,
    runs_dirs: list[Path],
    *,
    repo_path: str | Path | None = None,
    apply: bool = True,
    grace_secs: float = DEFAULT_LIVENESS_GRACE_SECS,
    close_terminal_fn: Callable[[str], bool] | None = None,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Detect dead-coordinator runs, close leaked live hf-* terminals, and mark ledger cancelled."""
    return {
        "ok": True,
        "reconciled_runs": [],
        "closed_terminals": [],
        "errors": [],
    }


def plan_stop_run(
    ledger: Any,
    run_id: str,
    *,
    runs_dirs: list[Path] | None = None,
    discard_unmerged: bool = False,
    keep_git: bool = False,
    reason: str = "stopped_by_operator",
) -> StopRunReport:
    """Build a dry-run stop plan for a v3 run without mutating state."""
    return StopRunReport(run_id=run_id, dry_run=True, ok=True)


def execute_stop_run(
    ledger: Any,
    run_id: str,
    *,
    runs_dirs: list[Path] | None = None,
    discard_unmerged: bool = False,
    keep_git: bool = False,
    reason: str = "stopped_by_operator",
    close_terminal_fn: Callable[[str], bool] | None = None,
    list_terminals_fn: Callable[[], list[dict[str, Any]]] | None = None,
    signal_wait_secs: float = 10.0,
) -> StopRunReport:
    """Stop a v3 run (live, dead-coordinator, or awaiting_closeout), close terminals, cancel ledger, and run safe git GC."""
    return StopRunReport(run_id=run_id, dry_run=False, ok=True)


def run_watchdog_loop(
    *,
    pipe_fd: int,
    run_id: str,
    ledger_db: str,
    run_dir: str,
    caller_tid: str = "",
) -> int:
    """Wait on coordinator pipe EOF; on unexpected coordinator death (SIGKILL), reap terminals and cancel run."""
    return 0
