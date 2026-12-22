"""Post-run deterministic process review and human-gated progressive evolution loop.

Stdlib-only Python 3.10+ module bundled into single-file ~/.local/bin/hflow.
Stores persistent state under `<hflow_home>/evolve/queue.json` (no new SQLite tables).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from .contracts import (
    DEFAULT_EVOLVE_NOTIFY,
    ENV_HFLOW_DISABLE_EVOLVE,
    ENV_HFLOW_EVOLVE_NOTIFY,
    ENV_HFLOW_REVIEW_WORKER,
    ENV_HFLOW_SELFTEST,
    EVOLVE_NOTIFY_MODES,
    hflow_home,
)

EVOLVE_SCHEMA_VERSION = 1
EVOLVE_REVIEW_SCHEMA = "evo.review/1"
EVOLVE_QUEUE_FILENAME = "queue.json"
EVOLVE_BACKUPS_DIRNAME = "backups"
EVOLVE_INBOX_THREAD = "hflow-evolve-queue"
EVOLVE_INBOX_TIMEOUT_SECS = 5
EVOLVE_INBOX_COOLDOWN_SECS = 86400
EVOLVE_INBOX_RETRY_SECS = 3600
EVOLVE_INBOX_REMIND_SECS = 7 * 86400
EVOLVE_INBOX_MAX_ITEMS = 3
DEFAULT_MAX_NEW_PROPOSALS = 3
DEFAULT_MAX_PENDING_PROPOSALS = 10
DEFAULT_SNOOZE_DAYS = 7
DEFAULT_DISMISS_COOLDOWN_DAYS = 30
DEFAULT_REVERT_COOLDOWN_DAYS = 60
DEFAULT_OUTCOME_WINDOW_RUNS = 20
DEFAULT_OUTCOME_MAX_DAYS = 45
MAX_BRIEFING_LESSONS = 3
MAX_BRIEFING_LESSONS_CHARS = 600


def evolve_dir(home: Path | None = None) -> Path:
    return (Path(home) if home is not None else hflow_home()) / "evolve"


def evolve_home_for_ledger(ledger: Any) -> Path:
    db_path = getattr(ledger, "db_path", None)
    if db_path:
        return Path(db_path).resolve().parent
    return hflow_home()


def resolve_notify_mode(env: Mapping[str, str] | None = None) -> str:
    source = env if env is not None else {}
    raw = str(source.get(ENV_HFLOW_EVOLVE_NOTIFY) or "").strip().lower()
    if raw in EVOLVE_NOTIFY_MODES:
        return raw
    return DEFAULT_EVOLVE_NOTIFY


def is_evolve_disabled(env: Mapping[str, str] | None = None) -> bool:
    source = env if env is not None else {}
    raw = str(source.get(ENV_HFLOW_DISABLE_EVOLVE) or "").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def should_suppress_post_run_review(
    *,
    env: Mapping[str, str] | None = None,
    dry_run: bool = False,
    origin: str = "",
) -> tuple[bool, str]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def analyze_run_evolution(
    ledger: Any,
    *,
    run_id: str = "",
    batch_id: str = "",
    repo_path: str = "",
    formation: str = "",
    terminal_status: str = "",
    days: int = 7,
    limit: int = 200,
    include_live: bool = False,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def parse_and_validate_review_json(
    raw_text: str,
    evidence_packet: Mapping[str, Any],
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def maybe_run_post_run_review(
    ledger: Any,
    *,
    run_id: str = "",
    batch_id: str = "",
    delivery_id: str = "",
    repo_path: str = "",
    formation: str = "",
    terminal_status: str = "",
    delivery_status: str = "",
    closeout_status: str = "",
    dry_run: bool = False,
    origin: str = "",
    delivery_inbox_sent: bool = False,
    env: Mapping[str, str] | None = None,
    stderr_fn: Callable[[str], None] | None = None,
    send_inbox_fn: Callable[..., dict[str, Any]] | None = None,
    plannotator_bin: str = "",
    run_cmd: Any = None,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def run_explicit_review(
    ledger: Any,
    *,
    run_id: str = "",
    repo_path: str = "",
    use_llm: bool = False,
    runner: str = "auto",
    plan: bool = False,
    source_repo: Path | None = None,
    timeout_secs: int = 300,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def list_proposals(
    ledger: Any,
    *,
    include_all: bool = False,
    home: Path | None = None,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def inspect_proposal(
    ledger: Any,
    proposal_id: str,
    *,
    home: Path | None = None,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def approve_proposal(
    ledger: Any,
    proposal_id: str,
    *,
    plan: bool = False,
    out_dir: str = "",
    actor: str = "user",
    home: Path | None = None,
    which: Callable[[str], str | None] | None = None,
    run_cmd: Any = None,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def snooze_proposal(
    ledger: Any,
    proposal_id: str,
    *,
    days: int = DEFAULT_SNOOZE_DAYS,
    reason: str = "",
    plan: bool = False,
    actor: str = "user",
    home: Path | None = None,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def dismiss_proposal(
    ledger: Any,
    proposal_id: str,
    *,
    reason: str = "",
    plan: bool = False,
    actor: str = "user",
    home: Path | None = None,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def undo_proposal(
    ledger: Any,
    proposal_id: str,
    *,
    plan: bool = False,
    actor: str = "user",
    home: Path | None = None,
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def evaluate_applied_outcomes(
    ledger: Any,
    *,
    home: Path | None = None,
) -> list[dict[str, Any]]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def format_briefing_lessons(
    *,
    repo_path: str,
    role: str = "",
    formation: str = "",
    paths: Sequence[str] = (),
    readonly: bool = False,
    home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> list[str]:
    return []


def format_pending_hint(
    ledger: Any,
    *,
    home: Path | None = None,
) -> str:
    return ""


def send_proposal_inbox_card(
    proposals: Sequence[Mapping[str, Any]],
    *,
    generation: str = "1",
    project_path: str = "",
    run_cmd: Any = None,
    plannotator_bin: str = "",
) -> dict[str, Any]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def render_proposals_terminal(data: Mapping[str, Any]) -> str:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def render_proposal_detail_terminal(data: Mapping[str, Any]) -> str:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def mark_backup_pruned(
    home: Path,
    op_id: str,
) -> bool:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")


def active_backup_op_ids(
    home: Path,
) -> set[str]:
    raise NotImplementedError("Contract stub — implemented by s2-evolve-loop-core")
