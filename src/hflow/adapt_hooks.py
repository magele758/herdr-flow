"""Post-task and post-run asynchronous fingerprint & drift detection hooks.

Strictly read-only against host CLI homes; persists snapshots and drift events
only under $HFLOW_HOME/adapt/. Never blocks task completion or closeout.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence


def adapt_dir(hflow_home: Path | None = None) -> Path:
    if hflow_home is not None:
        return Path(hflow_home).expanduser() / "adapt"
    env_home = os.environ.get("HFLOW_HOME", "").strip()
    base = Path(env_home).expanduser() if env_home else (Path.home() / ".herdr" / "hflow")
    return base / "adapt"


def compute_semantic_fingerprint(entries: Sequence[Mapping[str, Any]]) -> str:
    """Order/timestamp-independent SHA-256 over semantic model attributes."""
    normalized: list[dict[str, Any]] = []
    for item in entries:
        if not isinstance(item, Mapping):
            continue
        normalized.append({
            "model_id": str(item.get("model_id") or item.get("slug") or item.get("id") or "").strip(),
            "visibility": str(item.get("visibility") or "list").strip(),
            "context_tokens": item.get("context_tokens") or item.get("context_window"),
            "supported_efforts": sorted(str(x) for x in (item.get("supported_efforts") or ())),
            "upgrade_to": str(item.get("upgrade_to") or ""),
            "retirement_at": str(item.get("retirement_at") or ""),
        })
    normalized.sort(key=lambda x: (x["model_id"], x["visibility"]))
    raw = json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def collect_cli_fingerprint(
    cli: str,
    *,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "cli": cli,
        "fingerprint": "",
        "status": "snapshot_unconfirmed",
        "reason": "stub",
    }


def run_post_task_check(
    cli: str,
    *,
    slot: str = "",
    attempt_id: str = "",
    run_id: str = "",
    observations: Sequence[Any] = (),
    hflow_home: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "cli": cli,
        "slot": slot,
        "attempt_id": attempt_id,
        "run_id": run_id,
        "changed": False,
        "events": [],
    }


def schedule_post_task_check(
    cli: str,
    *,
    slot: str = "",
    attempt_id: str = "",
    run_id: str = "",
    observations: Sequence[Any] = (),
    hflow_home: Path | None = None,
    env: Mapping[str, str] | None = None,
    runner_fn: Callable[..., dict[str, Any]] | None = None,
) -> bool:
    return False


def schedule_post_run_check(
    run_id: str,
    *,
    clis: Sequence[str] = (),
    hflow_home: Path | None = None,
    env: Mapping[str, str] | None = None,
    runner_fn: Callable[..., dict[str, Any]] | None = None,
) -> bool:
    return False


def load_executor_caps(hflow_home: Path | None = None) -> dict[str, Any]:
    path = adapt_dir(hflow_home) / "caps.json"
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def list_adapt_events(
    *,
    hflow_home: Path | None = None,
    cli: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    return []
