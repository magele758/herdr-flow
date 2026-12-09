"""Stdlib-only prune contract stub. Downstream shards fill in deletion."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any


@dataclass
class PrunePolicy:
    max_age_days: float = 7.0
    max_total_mb: float = 500.0
    tmp_max_age_hours: float = 24.0
    include_tmp: bool = True
    include_media: bool = True
    include_scratch: bool = True
    keep_verdicts: bool = True
    dry_run: bool = True
    runs_dir: Path | None = None
    tmp_dirs: list[Path] | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        if isinstance(data.get("runs_dir"), Path):
            data["runs_dir"] = str(data["runs_dir"])
        tmp_dirs = data.get("tmp_dirs")
        if isinstance(tmp_dirs, list):
            data["tmp_dirs"] = [str(path) for path in tmp_dirs]
        return data


@dataclass
class PruneItem:
    kind: str
    path: str
    size_bytes: int
    age_secs: float
    reason: str
    run_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class PruneReport:
    dry_run: bool
    ok: bool
    items: list[PruneItem]
    reclaimed_bytes: int
    deleted_count: int
    skipped_active_runs: list[str]
    errors: list[str]
    summary: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def cleanup_run_ui_scratch(run_dir: Path | str, *, dry_run: bool = False) -> dict[str, Any]:
    """Report UI scratch under one run. The stub does not delete."""
    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "run_dir": str(Path(run_dir)),
        "removed": [],
        "reclaimed_bytes": 0,
        "errors": [],
    }


def cleanup_orphaned_tmp(
    *,
    tmp_dirs: list[Path] | None = None,
    max_age_hours: float = 24.0,
    dry_run: bool = True,
    active_paths: set[str] | None = None,
) -> dict[str, Any]:
    """Report orphaned temp dirs. The stub does not delete."""
    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "max_age_hours": float(max_age_hours),
        "tmp_dirs": [str(Path(path)) for path in (tmp_dirs or [])],
        "active_paths": sorted(active_paths or ()),
        "removed": [],
        "skipped": [],
        "reclaimed_bytes": 0,
        "errors": [],
    }


def _empty_report(summary: str, *, dry_run: bool) -> PruneReport:
    return PruneReport(
        dry_run=dry_run,
        ok=True,
        items=[],
        reclaimed_bytes=0,
        deleted_count=0,
        skipped_active_runs=[],
        errors=[],
        summary=summary,
    )


def plan_prune(policy: PrunePolicy | None = None, *, ledger: Any = None) -> PruneReport:
    """Return an empty prune plan. The stub does not scan the ledger or filesystem."""
    del policy, ledger
    return _empty_report("prune plan", dry_run=True)


def run_prune(
    policy: PrunePolicy | None = None,
    *,
    ledger: Any = None,
    apply: bool = False,
) -> PruneReport:
    """Return the plan. ``apply`` only flips ``dry_run``; the stub never deletes."""
    chosen = policy if isinstance(policy, PrunePolicy) else PrunePolicy()
    dry_run = False if apply else chosen.dry_run
    report = plan_prune(chosen, ledger=ledger)
    report.dry_run = dry_run
    report.summary = "prune apply" if not dry_run else "prune dry-run"
    return report
