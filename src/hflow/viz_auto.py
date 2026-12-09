"""Best-effort publishing and background Herdr Flow tab opening."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from typing import Any

from . import graph, v1_driver


def viz_enabled(*, no_viz: bool = False) -> bool:
    """Apply the caller's flag and environment switches."""
    disabled = os.environ.get("HFLOW_VIZ", "").strip().lower()
    return not (no_viz or os.environ.get("HFLOW_WORKER") == "1" or disabled in ("0", "false", "off", "no"))


def _caller_space(binary: str, listing: dict, caller_tid: str) -> dict | None:
    for terminal_id, space, _ in graph._terminal_locations(listing):
        if terminal_id == caller_tid:
            return space
    active = graph._command_json([binary, "status"]).get("space")
    if isinstance(active, dict):
        active = active.get("id") or active.get("name")
    if not active:
        return None
    spaces = listing["spaces"]
    for key in ("id", "space_id", "name"):
        matches = [space for space in spaces if space.get(key) == active]
        if len(matches) == 1:
            return matches[0]
    return None


def _mod_tab(tab: dict) -> bool:
    return (
        tab.get("mod") == "hflow-graph" or tab.get("name") == "Herdr Flow"
        or any(pane.get("mod") == "hflow-graph" for pane in graph._tab_terminals(tab))
    )


def ensure_herdr_viz_tab(
    *, run_id: str | None = None, batch_id: str | None = None,
    repo_path: str | None = None, caller_tid: str | None = None,
) -> dict[str, Any]:
    """Ensure the caller's Herdr space has a single background visualization tab."""
    try:
        caller_tid = (caller_tid or os.environ.get("HC_TERMINAL_ID", "")).strip()
        binary = shutil.which(v1_driver.herdr_app_bin()) if caller_tid else None
        if not binary:
            return {"opened": False, "reason": "not_in_herdr"}

        # Use an existing directory so concurrent callers share a lock without creating a file.
        herdr_dir = Path.home() / ".herdr"
        with graph._directory_lock(herdr_dir if herdr_dir.is_dir() else Path.home(), nonblocking=True):
            listing = graph._herdr_listing(binary)
            space = _caller_space(binary, listing, caller_tid)
            space_id = (space.get("id") or space.get("space_id")) if space else None
            if not space_id:
                return {"opened": False, "reason": "space_not_found"}
            for tab in space.get("tabs") or []:
                if _mod_tab(tab):
                    return {"opened": False, "reused": True, "space": space_id,
                            "tab_id": tab.get("id") or tab.get("tab_id")}

            payload = {"space": space_id, "mod": "hflow-graph", "name": "Herdr Flow", "focus": False, "props": {}}
            result = subprocess.run(
                [binary, "do", "tab.new", json.dumps(payload)], timeout=3.0,
                stdin=subprocess.DEVNULL, capture_output=True, text=True, check=True,
            )
            try:
                reply = json.loads(result.stdout)
            except ValueError:
                reply = None
            tab_id = None
            if isinstance(reply, dict):
                tab = reply.get("tab", reply)
                tab_id = (tab.get("tab_id") or tab.get("id")) if isinstance(tab, dict) else tab
            return {"opened": True, "space": space_id, "tab_id": tab_id}
    except BlockingIOError:
        return {"opened": False, "reason": "busy"}
    except Exception:
        return {"opened": False, "reason": "herdr_unavailable"}


def publish_and_open_viz(
    *, db_path: Path | None = None, run_id: str | None = None, batch_id: str | None = None,
    repo_path: str | None = None, no_viz: bool = False, open_tab: bool = True,
    interactive_hint: bool = False, viz_dir: Path | None = None,
) -> dict[str, Any]:
    """Publish the visualization cache and optionally ensure its Herdr tab exists."""
    result: dict[str, Any] = {"enabled": False}
    try:
        if not viz_enabled(no_viz=no_viz):
            return result
        result["enabled"] = True
        result.update(graph.publish_viz_snapshot(
            db_path, run_id=run_id, batch_id=batch_id, repo_path=repo_path, viz_dir=viz_dir,
        ))
        result["published"] = True
        if open_tab:
            result.update(ensure_herdr_viz_tab(run_id=run_id, batch_id=batch_id, repo_path=repo_path))
        if interactive_hint:
            print("[hflow] Herdr Flow graph published", file=sys.stderr)
    except Exception:
        result["reason"] = "viz_unavailable"
    return result


__all__ = ["viz_enabled", "ensure_herdr_viz_tab", "publish_and_open_viz"]
