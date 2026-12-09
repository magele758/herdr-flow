"""Read-only GraphSnapshot v1 projections and an atomic cache for visualization."""

from __future__ import annotations

from collections import defaultdict, deque
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import sqlite3
import subprocess
from typing import Any, Iterable, Iterator
from urllib.parse import quote

from . import v1_driver
from .contracts import (
    GRAPH_SCHEMA_VERSION, UI_TELEMETRY_SUMMARY_TYPE, BoardTask, GraphEdge, GraphLiveState, GraphLiveTerminal,
    GraphNode, GraphSnapshot, default_ledger_path, hflow_home, utc_now_iso,
)
from .ledger import _atomic_write

Record = dict[str, Any]
_EVENT_ALIASES = {
    "worker_spawned": "job.started",
    "worker_completed": "job.finished",
    "execution_finished": "run.finished",
    "race_winner_selected": "selection.decided",
    "relay_checkpoint": "next.published",
    "audit_result": "verdict.submitted",
}


def default_viz_dir(ledger_db_path: Path | None = None) -> Path:
    """Resolve the visualization cache directory next to the ledger or in HFLOW_HOME."""
    return (ledger_db_path.parent if ledger_db_path is not None else hflow_home()) / "viz"


def encode_id_segment(raw: str) -> str:
    """Percent-encode one ID segment with uppercase hexadecimal escapes."""
    return quote(str(raw), safe="-._~")


def _id(kind: str, *segments: str) -> str:
    return "/".join((kind, *(encode_id_segment(value) for value in segments)))


def _canonical_json(data: Record) -> str:
    return json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def compute_graph_revision(snapshot: Record) -> str:
    """Hash the stable GraphSnapshot data with nodes and edges in ID order."""
    core = {key: value for key, value in snapshot.items() if key not in ("revision", "live")}
    for key in ("nodes", "edges"):
        if key in core:
            core[key] = sorted(core[key], key=lambda item: item["id"])
    return "sha256:" + hashlib.sha256(_canonical_json(core).encode("utf-8")).hexdigest()


@contextmanager
def _reader(path: Path | None, *, allow_missing: bool = False) -> Iterator[sqlite3.Connection | None]:
    path = Path(path if path is not None else default_ledger_path()).expanduser().resolve()
    if not path.is_file():
        if not allow_missing:
            raise FileNotFoundError(f"Ledger database not found: {path}")
        yield None
        return
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=2.0)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        yield db


def _decode(row: sqlite3.Row, *columns: str) -> Record:
    record = dict(row)
    for column in columns:
        record[column] = json.loads(record[column])
    return record


def _edge(kind: str, source: str, target: str, data: Record | None = None, *, event_id: str = "") -> GraphEdge:
    edge_id = f"{kind}|{source}|{target}"
    if event_id:
        edge_id += "|" + event_id
    return GraphEdge(edge_id, kind, source, target, data)


def _mode(run: Record) -> str:
    return run["resolved_mode"] or run["spec"].get("formation") or "solo"


@dataclass
class _Catalog:
    runs: dict[str, Record]
    checkpoints: dict[str, Record]
    verdicts: dict[str, Record]
    pipes: dict[str, GraphEdge]


def _read_catalog(db: sqlite3.Connection | None, repo_path: str | None) -> _Catalog:
    if db is None:
        return _Catalog({}, {}, {}, {})
    where = " WHERE repo_path = ?" if repo_path is not None else ""
    params = (repo_path,) if repo_path is not None else ()
    runs = {
        row["run_id"]: _decode(row, "spec", "summary")
        for row in db.execute("SELECT rowid AS creation_order, * FROM runs" + where + " ORDER BY rowid", params)
    }
    scope = " WHERE r.repo_path = ?" if repo_path is not None else ""
    checkpoints = {
        row["checkpoint_id"]: _decode(row, "data")
        for row in db.execute(
            "SELECT n.*, a.run_id AS consumer_run_id FROM next_checkpoints n"
            " JOIN runs r ON r.run_id = n.run_id"
            " LEFT JOIN attempts a ON a.attempt_id = n.consumer_attempt_id" + scope + " ORDER BY n.rowid", params,
        )
    }
    verdicts = {
        row["verdict_id"]: _decode(row, "data")
        for row in db.execute(
            "SELECT v.* FROM verdicts v JOIN runs r ON r.run_id = v.run_id" + scope + " ORDER BY v.rowid", params,
        )
    }
    merges = {
        row["run_id"]: json.loads(row["envelope"])["payload"].get("after_sha")
        for row in db.execute(
            "SELECT e.run_id, e.envelope FROM events e JOIN runs r ON r.run_id = e.run_id"
            " WHERE e.type = 'merge.announced'" + (" AND r.repo_path = ?" if params else "") + " ORDER BY e.seq", params,
        )
    }
    return _Catalog(runs, checkpoints, verdicts, _derive_pipes(runs, checkpoints, verdicts, merges))


def _target_sha(run: Record) -> str:
    # The coordinator resolves target_sha into base_sha before creating a run.
    # A literal target in older rows can serve as the fallback evidence.
    return run["base_sha"] or run["spec"].get("target_sha") or ""


def _derive_pipes(runs: dict[str, Record], checkpoints: dict[str, Record],
                  verdicts: dict[str, Record], merges: dict[str, str]) -> dict[str, GraphEdge]:
    pipes: dict[str, GraphEdge] = {}
    outputs: dict[tuple[str, str], str] = {}
    consumed_refs: dict[str, Record] = {}
    for checkpoint in checkpoints.values():
        source = runs[checkpoint["run_id"]]
        consumer = runs.get(checkpoint["consumer_run_id"])
        if (consumer and source["repo_path"] == consumer["repo_path"]
                and source["creation_order"] < consumer["creation_order"]):
            consumed_refs.setdefault(consumer["run_id"], checkpoint)

    for run_id, run in runs.items():
        spec, summary = run["spec"], run["summary"]
        repo = run["repo_path"]
        target = _target_sha(run)
        parent = ""

        def earlier(source: str) -> bool:
            previous = runs.get(source)
            return bool(previous and previous["repo_path"] == repo
                        and previous["creation_order"] < run["creation_order"])

        checkpoint = checkpoints.get(spec.get("from_next"))
        if not spec.get("from_next") and _mode(run) == "relay":
            checkpoint = consumed_refs.get(run_id)
        mainline_ref = spec.get("mainline_verdict_ref")
        if not mainline_ref and _mode(run) == "audit":
            mainline_ref = (summary.get("comparison") or {}).get("mainline_verdict_id")
        verdict = verdicts.get(mainline_ref)
        subject = summary.get("subject_sha") or (summary.get("audit") or {}).get("subject_sha") or target
        if checkpoint and earlier(checkpoint["run_id"]):
            parent = checkpoint["run_id"]
            data = {"provenance": "next", "ref_id": checkpoint["checkpoint_id"],
                    "snapshot_sha": checkpoint["data"]["snapshot_sha"],
                    "consumed": checkpoint["consumer_run_id"] == run_id}
        elif verdict and subject and verdict["subject_sha"] == subject and earlier(verdict["run_id"]):
            parent = verdict["run_id"]
            data = {"provenance": "verdict", "ref_id": verdict["verdict_id"], "subject_sha": subject}
        elif target and (repo, target) in outputs:
            parent = outputs[repo, target]
            data = {"provenance": "sha_handoff", "subject_sha": target}

        if parent:
            pipes[run_id] = _edge("continues", _id("run", parent), _id("run", run_id), data)

        candidates = (summary.get("verified_sha"), summary.get("subject_sha"),
                      (summary.get("winner") or {}).get("subject_sha"), merges.get(run_id))
        output = next((sha for sha in candidates if sha and sha != target), None)
        if output:
            outputs[repo, output] = run_id
    return pipes


def _lineage(catalog: _Catalog, run_id: str) -> set[str]:
    run_ids = {_id("run", raw): raw for raw in catalog.runs}
    neighbors: dict[str, set[str]] = defaultdict(set)
    for edge in catalog.pipes.values():
        source, target = run_ids[edge.source], run_ids[edge.target]
        neighbors[source].add(target)
        neighbors[target].add(source)
    found = {run_id}
    pending = [run_id]
    while pending:
        for neighbor in neighbors[pending.pop()] - found:
            found.add(neighbor)
            pending.append(neighbor)
    return found


@dataclass
class _RunDetails:
    tasks: list[Record]
    attempts: list[Record]
    checks: list[Record]
    events: list[Record]
    cursor: int
    manifests: list[Record] = field(default_factory=list)


def _read_details(db: sqlite3.Connection, run: Record) -> _RunDetails:
    params = (run["run_id"],)
    tasks = [_decode(row, "data") for row in db.execute(
        "SELECT * FROM board_tasks WHERE run_id = ? ORDER BY position", params,
    )] if _mode(run) in ("decompose", "race") else []
    attempts = [dict(row) for row in db.execute(
        "SELECT * FROM attempts WHERE run_id = ? ORDER BY rowid", params,
    )]
    checks = [_decode(row, "data") for row in db.execute(
        "SELECT * FROM verify_results WHERE run_id = ? ORDER BY rowid", params,
    )]
    cursor = db.execute("SELECT coalesce(max(seq), 0) FROM events WHERE run_id = ?", params).fetchone()[0]
    sql = "SELECT envelope FROM events WHERE run_id = ?"
    types = {
        "decompose": ("worker_spawned",),
        "race": ("briefing.ready", "worker_spawned", "selection.decided", "race_winner_selected"),
        "relay": ("run.paused", "worker_spawned"),
        "pair": ("mention.sent", "mention.acked", "worker_spawned"),
        "audit": ("verdict.compared",),
    }.get(_mode(run))
    if types:
        sql += " AND type IN (" + ",".join("?" for _ in types) + ")"
        params += types
    events = [json.loads(row["envelope"]) for row in db.execute(sql + " ORDER BY seq", params)]
    return _RunDetails(tasks, attempts, checks, events, cursor, _read_ui_manifests(db, run["run_id"]))


def _read_ui_manifests(db: sqlite3.Connection, run_id: str) -> list[Record]:
    """Read artifact manifests that carry UI verification entries; tolerate ledgers without the table."""
    try:
        rows = db.execute("SELECT data FROM manifests WHERE run_id = ? ORDER BY rowid", (run_id,)).fetchall()
    except sqlite3.OperationalError:
        return []
    manifests = []
    for row in rows:
        try:
            manifest = json.loads(row["data"])
            entries = manifest["entries"]
            if isinstance(manifest["manifest_id"], str) and any(
                isinstance(entry, dict) and str(entry.get("kind", "")).startswith("ui_") for entry in entries
            ):
                manifests.append(manifest)
        except (ValueError, KeyError, TypeError):
            continue
    return manifests


def _latest_event(events: list[Record], *types: str) -> Record:
    return next((event["payload"] for event in reversed(events) if event["type"] in types), {})


def _recent_events(events: list[Record]) -> list[Record]:
    """Prefer the canonical entry when a compatibility event describes the same action."""
    canonical = set(_EVENT_ALIASES.values())

    def key(event: Record) -> tuple[str, str]:
        payload = event["payload"]
        kind = _EVENT_ALIASES.get(event["type"], event["type"])
        if kind == "next.published":
            identity = payload.get("checkpoint_id") or payload.get("next_checkpoint_id")
        elif kind == "verdict.submitted":
            identity = payload.get("verdict_id") or (payload.get("audit") or {}).get("verdict_id")
        else:
            identity = event["attempt_id"]
        return kind, identity or ""

    previous: dict[tuple[str, str], int] = {}
    kept: deque[Record] = deque(maxlen=20)
    for event in events:
        kind = event["type"]
        event_key = key(event)
        if kind in _EVENT_ALIASES:
            # Aliases follow the canonical event, sometimes interleaved across workers.
            if event_key in previous and previous.pop(event_key) < event["seq"]:
                continue
        elif kind in canonical:
            previous[event_key] = event["seq"]
        kept.append({
            name: event[name] for name in (
                "seq", "event_id", "type", "ts", "actor", "task_id", "attempt_id", "to", "in_reply_to", "subject_sha",
            ) if name in event
        })
    return list(kept)


class _Projection:
    def __init__(self) -> None:
        self.nodes: dict[str, GraphNode] = {}
        self.edges: dict[str, GraphEdge] = {}
        self.cursors: dict[str, int] = {}

    def node(self, node_id: str, owner: str | None, label: str, status: str, data: Record) -> None:
        self.nodes[node_id] = GraphNode(node_id, node_id.split("/", 1)[0], owner, label, status, data)

    def connect(self, kind: str, source: str, target: str, data: Record | None = None, *, event_id: str = "") -> None:
        edge = _edge(kind, source, target, data, event_id=event_id)
        self.edges[edge.id] = edge

    def snapshot(self, kind: str, scope_id: str, *, live: bool, if_revision: str | None) -> Record:
        snapshot = GraphSnapshot(
            kind, scope_id, "", self.cursors,
            tuple(self.nodes[key] for key in sorted(self.nodes)),
            tuple(edge for _, edge in sorted(self.edges.items())
                  if edge.source in self.nodes and edge.target in self.nodes),
        ).to_dict()
        revision = compute_graph_revision(snapshot)
        snapshot["revision"] = revision
        if revision == if_revision:
            del snapshot["nodes"], snapshot["edges"]
            snapshot["unchanged"] = True
        if live:
            snapshot["live"] = _live_state(self.nodes.values())
        return snapshot


def _project_tasks(graph: _Projection, run_id: str, rows: list[Record]) -> set[str]:
    tasks = {row["task_id"]: BoardTask.from_dict(row["data"]) for row in rows}
    dependents: dict[str, list[str]] = defaultdict(list)
    incoming: dict[str, int] = {}
    layer = dict.fromkeys(tasks, 0)
    for task_id, task in tasks.items():
        dependencies = sorted(set(task.depends_on) & tasks.keys())
        incoming[task_id] = len(dependencies)
        for dependency in dependencies:
            dependents[dependency].append(task_id)
            graph.connect("depends_on", _id("task", run_id, dependency), _id("task", run_id, task_id))
    ready = deque(task_id for task_id, count in incoming.items() if not count)
    while ready:
        task_id = ready.popleft()
        for dependent in dependents[task_id]:
            layer[dependent] = max(layer[dependent], layer[task_id] + 1)
            incoming[dependent] -= 1
            if not incoming[dependent]:
                ready.append(dependent)

    owner = _id("run", run_id)
    satisfied = {name for name, task in tasks.items() if task.status in ("accepted", "integrated")}
    for task_id, task in tasks.items():
        graph.node(_id("task", run_id, task_id), owner, task.title or task_id, task.status, {
            **task.to_dict(), "task_id": task_id, "layer": layer[task_id],
            "blocked_by": sorted(set(task.depends_on) - satisfied),
        })
    return set(tasks)


def _verdict_node(graph: _Projection, verdict_id: str, record: Record, owner: str | None) -> str:
    node_id = _id("verdict", verdict_id)
    data = {**record.get("data", {}), "verdict_id": verdict_id}
    if record:
        data.update(subject_sha=record["subject_sha"], kind=record["kind"], path=record["path"])
    graph.node(node_id, owner, verdict_id, data.get("decision") or "pending", data)
    return node_id


_UI_VISUAL = "ui_visual"
_UI_SEVERITIES = ("P0", "P1", "P2")
_UI_TELEMETRY_KEYS = (
    "duration_ms", "console_errors", "page_errors", "failed_requests", "http_5xx", "cls",
    "a11y_violations", "overflow_elements", "frames",
)
_UI_FINDING_KEYS = ("id", "severity", "source", "category", "summary", "frame", "selector")
_UI_MAX_FINDINGS = 50


def _number(value: Any) -> int | float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if math.isfinite(value) else None


def _ui_finding(finding: Record) -> Record:
    clean: Record = {key: str(finding[key])[:500] for key in _UI_FINDING_KEYS if finding.get(key) not in (None, "")}
    clean["severity"] = str(finding.get("severity", "")).upper()
    t_ms = _number(finding.get("t_ms"))
    if t_ms is not None:
        clean["t_ms"] = int(t_ms)
    return clean


def _ui_entry(index: int, entry: Record) -> Record:
    """Describe one manifest entry without revealing its stored URI beyond the basename."""
    return {"entry": index, "name": PurePosixPath(str(entry.get("uri", "")).replace("\\", "/")).name}


def _ui_verify(verdict: Record, manifests: dict[str, Record], current_sha: str,
               inherited: dict[str, str]) -> Record:
    """Build metadata-only UI verification evidence; never include paths, tokens or URLs."""
    data = verdict["data"]
    refs = [ref for ref in data.get("evidence_refs") or [] if isinstance(ref, str)]
    manifest_id = next((ref[len("artifact:"):] for ref in refs if ref.startswith("artifact:")), "")
    if not manifest_id:
        manifest_id = next((inherited[ref.split(":", 1)[-1]] for ref in refs if ref.split(":", 1)[-1] in inherited), "")
    manifest = manifests.get(manifest_id, {})
    entries = manifest.get("entries") or []

    findings = [item for item in data.get("findings") or [] if isinstance(item, dict)]
    summary = next((item for item in findings if item.get("type") == UI_TELEMETRY_SUMMARY_TYPE), {})
    reported = [_ui_finding(item) for item in findings
                if item is not summary and str(item.get("severity", "")).upper() in _UI_SEVERITIES]
    counts = {name: sum(1 for item in reported if item["severity"] == name) for name in _UI_SEVERITIES}

    videos, keyframes, telemetry, review = [], [], None, None
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            continue
        kind = entry.get("kind")
        digest, size = str(entry.get("sha256", "")), entry.get("size_bytes")
        base = _ui_entry(index, entry)
        if kind == "ui_video":
            videos.append({**base, "media_type": str(entry.get("media_type", "")), "sha256": digest,
                           "size_bytes": size, "duration_ms": _number(summary.get("duration_ms"))})
        elif kind == "ui_keyframe":
            keyframes.append({**base, "sha256": digest})
        elif kind == "ui_telemetry" and telemetry is None:
            telemetry = {"entry": index}
        elif kind == "ui_review" and review is None and base["name"].endswith(".json"):
            review = {"entry": index}
    if telemetry is not None or any(key in summary for key in _UI_TELEMETRY_KEYS):
        telemetry = {**(telemetry or {}), **{
            key: value for key in _UI_TELEMETRY_KEYS if (value := _number(summary.get(key))) is not None
        }}
    subject = data.get("subject_sha") or verdict["subject_sha"]
    stale = bool((current_sha and subject != current_sha) or (manifest and manifest.get("subject_sha") != subject))
    return {
        "manifest_id": manifest_id, "verdict_id": verdict["verdict_id"], "run_id": verdict["run_id"],
        "subject_sha": subject, "stale": stale, "decision": data.get("decision") or "inconclusive",
        "reviewer": data.get("auditor_runner") or "", "p0": counts["P0"], "p1": counts["P1"],
        "video": videos[0] if videos else None, "videos_alt": videos[1:], "keyframes": keyframes,
        "telemetry": telemetry, "review": review, "findings": reported[:_UI_MAX_FINDINGS],
        "created_at": data.get("created_at") or "",
    }


def _ui_flat(ui: Record) -> Record:
    video = (ui["video"] or {}).get("name") or ""
    return {"ui_verify": ui, "ui_verify_status": ui["decision"], "ui_p0": ui["p0"], "ui_p1": ui["p1"],
            "ui_video": video}


def _project_race(graph: _Projection, run: Record, details: _RunDetails, attempts: list[Record],
                  verdicts: list[Record]) -> None:
    run_id, summary = run["run_id"], run["summary"]
    owner = _id("run", run_id)
    sha = _target_sha(run)
    base = _id("snapshot", run_id, sha)
    graph.node(base, owner, sha, "frozen", {"subject_sha": sha, "base_sha": sha})
    selected = _latest_event(details.events, "selection.decided", "race_winner_selected")
    status = summary.get("outcome") or summary.get("rank") or selected.get("outcome") or selected.get("rank")
    if status not in ("Best", "unique_pass", "no_best"):
        status = "pending"
    winner = (summary.get("winner") or selected) if status in ("unique_pass", "Best") else {}
    selection = _id("selection", run_id)
    graph.node(selection, owner, "Selection", status, {
        "outcome": status, "winner_attempt_id": winner.get("attempt_id"), "winner": winner or None,
    })
    candidate_results = {
        candidate["attempt_id"]: candidate for candidate in summary.get("candidates") or selected.get("candidates") or []
    }
    if winner.get("attempt_id"):
        candidate_results.setdefault(winner["attempt_id"], winner)
    hypotheses = {}
    prefix = "探索假设："
    for event in details.events:
        if event["type"] == "briefing.ready":
            for constraint in event["payload"].get("constraints", []):
                if constraint.startswith(prefix):
                    hypotheses[event["attempt_id"]] = constraint[len(prefix):]

    candidates = [attempt for attempt in attempts if attempt["role"] == "candidate"]
    by_attempt = {}
    by_subject = defaultdict(list)
    candidate_counts = defaultdict(int)
    for attempt in candidates:
        candidate_counts[attempt["task_id"], attempt["subject_sha"]] += 1
    for record in verdicts:
        if record["kind"] == "candidate":
            data = record["data"]
            by_attempt[data.get("attempt_id")] = data
            by_subject[data.get("task_id"), record["subject_sha"]].append(data)

    for attempt in candidates:
        attempt_id = attempt["attempt_id"]
        node_id = _id("attempt", run_id, attempt_id)
        result = candidate_results.get(attempt_id, {})
        subject_key = (attempt["task_id"], attempt["subject_sha"])
        matching = by_subject[subject_key]
        audit = result.get("audit") or by_attempt.get(attempt_id)
        if not audit:
            audit = matching[0] if candidate_counts[subject_key] == 1 and len(matching) == 1 else {}
        verification = result.get("verification") or {}
        data = graph.nodes[node_id].data
        data.update(
            hypothesis=result.get("hypothesis") or hypotheses.get(attempt_id, ""),
            verify_status=verification.get("status") or data["verify_status"],
            decision=audit.get("decision"), score=audit.get("score"), verdict_id=audit.get("verdict_id"),
        )
        graph.connect("from_base", base, node_id)
        graph.connect("candidate_result", node_id, selection)


def _project_pair(graph: _Projection, run_id: str, events: list[Record], attempts: list[Record]) -> None:
    attempt_ids = {attempt["attempt_id"] for attempt in attempts}
    recipients = {attempt["task_id"]: attempt["attempt_id"] for attempt in attempts if attempt["task_id"]}
    recipients.update({attempt["role"]: attempt["attempt_id"] for attempt in attempts if attempt["role"]})
    recipients.update({attempt_id: attempt_id for attempt_id in attempt_ids})
    acknowledged = {event["in_reply_to"] for event in events if event["type"] == "mention.acked"}
    for event in events:
        if event["type"] != "mention.sent":
            continue
        sender = event["attempt_id"]
        if sender not in attempt_ids:
            sender = recipients.get(event["actor"]) or recipients.get(event["task_id"])
        recipient = recipients.get(event["to"])
        if sender and recipient:
            event_id = event["event_id"]
            graph.connect("mention", _id("attempt", run_id, sender), _id("attempt", run_id, recipient), {
                "event_id": event_id, "seq": event["seq"], "in_reply_to": event["in_reply_to"],
                "acknowledged": event_id in acknowledged,
            }, event_id=event_id)


def _project_audit(graph: _Projection, run: Record, details: _RunDetails, verdicts: list[Record],
                   catalog: _Catalog, selected: set[str]) -> None:
    run_id, summary = run["run_id"], run["summary"]
    owner = _id("run", run_id)
    audited = [row for row in verdicts if row["kind"] == "independent_audit"]
    audit = summary.get("audit") or (audited[-1]["data"] if audited else {})
    sha = audit.get("subject_sha") or summary.get("subject_sha") or _target_sha(run)
    snapshot = _id("snapshot", run_id, sha)
    graph.node(snapshot, owner, sha, "frozen", {"subject_sha": sha})
    for attempt in details.attempts:
        if attempt["role"] == "auditor" or any(
            row["data"].get("attempt_id") == attempt["attempt_id"] for row in audited
        ):
            graph.connect("audits", snapshot, _id("attempt", run_id, attempt["attempt_id"]))

    comparison = summary.get("comparison") or _latest_event(details.events, "verdict.compared")
    main_id = comparison.get("mainline_verdict_id") or run["spec"].get("mainline_verdict_ref")
    if not main_id:
        main_id = next((row["verdict_id"] for row in reversed(verdicts) if row["kind"] == "mainline"), None)
    if not main_id and not comparison:
        return
    audit_id = comparison.get("audit_verdict_id") or audit.get("verdict_id")
    node_id = _id("comparison", run_id, main_id or "pending", audit_id or "pending")
    outcome = comparison.get("outcome") or "pending"
    graph.node(node_id, owner, "Comparison", outcome, {
        **comparison, "mainline_verdict_id": main_id, "audit_verdict_id": audit_id,
        "outcome": outcome, "subject_sha": comparison.get("subject_sha") or sha,
    })
    for verdict_id in (main_id, audit_id):
        if verdict_id:
            record = catalog.verdicts.get(verdict_id, {})
            source_owner = _id("run", record["run_id"]) if record.get("run_id") in selected else None
            graph.connect("compares", _verdict_node(graph, verdict_id, record, source_owner), node_id)


def _project_runs(catalog: _Catalog, details: dict[str, _RunDetails]) -> _Projection:
    graph = _Projection()
    selected = set(details)
    verdicts_by_run: dict[str, list[Record]] = defaultdict(list)
    for row in catalog.verdicts.values():
        verdicts_by_run[row["run_id"]].append(row)

    for run_id, detail in details.items():
        run = catalog.runs[run_id]
        mode = _mode(run)
        owner = _id("run", run_id)
        summary = run["summary"]
        data = {
            "run_id": run_id, "repo_path": run["repo_path"], "formation": mode, "mode": mode, "resolved_mode": mode,
            "base_sha": run["base_sha"], "target_ref": run["target_ref"],
            "created_at": run["created_at"], "updated_at": run["updated_at"],
            "subject_sha": summary.get("subject_sha") or "", "summary": summary,
        }
        if mode == "relay" and run["status"] == "paused":
            data["next_checkpoint_id"] = summary.get("next_checkpoint_id") or _latest_event(
                detail.events, "run.paused",
            ).get("next_checkpoint_id")
        if mode not in ("decompose", "race", "relay", "pair", "audit"):
            data["recent_events"] = _recent_events(detail.events)
        graph.node(owner, None, run["spec"].get("title") or run_id, run["status"], data)
        graph.cursors[run_id] = detail.cursor

        task_ids = _project_tasks(graph, run_id, detail.tasks)
        checks: dict[str, list[Record]] = defaultdict(list)
        for result in detail.checks:
            checks[result["attempt_id"]].append(result["data"])
        names = {event["attempt_id"]: event["payload"].get("name")
                 for event in detail.events if event["type"] == "worker_spawned"}
        for attempt in detail.attempts:
            attempt_id, task_id = attempt["attempt_id"], attempt["task_id"]
            attempt_owner = _id("task", run_id, task_id) if task_id in task_ids else owner
            verification = checks[attempt_id]
            subject = attempt["subject_sha"]
            current_checks = [check for check in verification if not subject or check["subject_sha"] == subject]
            graph.node(_id("attempt", run_id, attempt_id), attempt_owner, names.get(attempt_id) or attempt["role"] or attempt_id,
                       attempt["status"], {
                           **attempt, "verify_status": current_checks[-1]["status"] if current_checks else "not_run",
                           "verify_results": verification,
                       })
        verdicts = verdicts_by_run[run_id]
        manifests = {item["manifest_id"]: item for item in detail.manifests}
        current_sha = summary.get("verified_sha") or summary.get("subject_sha") or ""
        manifest_of: dict[str, str] = {}
        latest_ui: Record | None = None
        for verdict in verdicts:
            verdict_node = _verdict_node(graph, verdict["verdict_id"], verdict, owner)
            attempt_id = verdict["data"].get("attempt_id")
            if attempt_id:
                graph.connect("produces", _id("attempt", run_id, attempt_id), verdict_node)
            if verdict["kind"] == _UI_VISUAL:
                ui = _ui_verify(verdict, manifests, current_sha, manifest_of)
                manifest_of[verdict["verdict_id"]] = ui["manifest_id"]
                latest_ui = ui
                graph.nodes[verdict_node].data.update(_ui_flat(ui))
                attempt_node = graph.nodes.get(_id("attempt", run_id, attempt_id)) if attempt_id else None
                if attempt_node is not None:
                    attempt_node.data.update(_ui_flat(ui))
        if latest_ui is not None:
            graph.nodes[owner].data.update(_ui_flat(latest_ui))
        if mode == "race":
            _project_race(graph, run, detail, detail.attempts, verdicts)
        elif mode == "pair":
            _project_pair(graph, run_id, detail.events, detail.attempts)
        elif mode == "audit":
            _project_audit(graph, run, detail, verdicts, catalog, selected)

    for row in catalog.checkpoints.values():
        run_id, consumer = row["run_id"], row["consumer_run_id"]
        local_consumer = (
            consumer in selected and catalog.runs[consumer]["repo_path"] == catalog.runs[run_id]["repo_path"]
        )
        if run_id not in selected and not local_consumer:
            continue
        data = {**row["data"], "consumer_attempt_id": row["consumer_attempt_id"], "consumed_at": row["consumed_at"]}
        checkpoint_id = row["checkpoint_id"]
        node_id = _id("checkpoint", checkpoint_id)
        status = "done" if data.get("done") else "available"
        if row["consumer_attempt_id"]:
            status = "consumed"
        elif run_id in selected and graph.nodes[_id("run", run_id)].data.get("next_checkpoint_id") == checkpoint_id:
            status = "paused"
        graph.node(node_id, _id("run", run_id) if run_id in selected else None, checkpoint_id, status, data)
        graph.connect("produces", _id("attempt", run_id, data["attempt_id"]), node_id)
        if local_consumer:
            graph.connect("consumes", node_id, _id("attempt", consumer, row["consumer_attempt_id"]))

    selected_nodes = {_id("run", run_id) for run_id in selected}
    graph.edges.update({edge.id: edge for edge in catalog.pipes.values()
                        if edge.source in selected_nodes and edge.target in selected_nodes})
    return graph


def _repo_path(repo_path: str | None) -> str:
    return str(Path(repo_path or ".").expanduser().resolve())


def _read_run(db: sqlite3.Connection, catalog: _Catalog, run_id: str, include_lineage: bool) -> dict[str, _RunDetails]:
    if run_id not in catalog.runs:
        raise ValueError(f"Unknown run: {run_id}")
    selected = _lineage(catalog, run_id) if include_lineage else {run_id}
    return {key: _read_details(db, catalog.runs[key]) for key in sorted(selected)}


def build_run_graph(
    db_path: Path | None, run_id: str, *, include_lineage: bool = True,
    live: bool = False, if_revision: str | None = None,
) -> Record:
    """Project a v3 run and, when requested, its connected Pipe."""
    with _reader(db_path) as db:
        row = db.execute("SELECT repo_path FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown run: {run_id}")
        catalog = _read_catalog(db, row["repo_path"])
        details = _read_run(db, catalog, run_id, include_lineage)
    return _project_runs(catalog, details).snapshot("run", run_id, live=live, if_revision=if_revision)


def _read_batch(repo_path: str, batch_id: str) -> tuple[Path, Record]:
    if not batch_id or Path(batch_id).name != batch_id or batch_id in (".", "..") or "\x00" in batch_id:
        raise ValueError(f"Invalid batch ID: {batch_id!r}")
    path = v1_driver.state_file_for_batch(repo_path, batch_id)
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"Batch {batch_id!r} not found: {path}") from exc
    return path.parent, state


def _project_batch(graph: _Projection, batch_id: str, repo_path: str, directory: Path, state: Record) -> None:
    owner = _id("batch", batch_id)
    isolation = state.get("isolation", "")
    closed = state.get("closed", False)
    workers = state.get("workers") or []
    status = "closed" if closed else "running"
    graph.node(owner, None, batch_id, status, {
        "batch_id": batch_id, "repo_path": repo_path, "isolation": isolation, "worker_count": len(workers),
        "base_sha": state.get("base_sha", ""), "closed": closed,
    })
    for worker in workers:
        name = worker["name"]
        round_number = worker.get("round") or 1
        round_key = f"r{round_number}"
        ready_name = f"ready-{name}-{round_key}"
        ready_exists = Path(ready_name).name == ready_name and (directory / ready_name).is_file()
        status = "ready" if ready_exists else ("closed" if closed else "running")
        data = {
            "name": name, "round": round_number, "runner": worker.get("runner", ""),
            "terminal_id": worker.get("tid") or worker.get("terminal_id") or "",
            "owned_paths": worker.get("owned_paths") or [], "isolation": isolation,
            "branch": worker.get("branch"), "ready_exists": ready_exists,
        }
        task_id = _id("task", "legacy", batch_id, name)
        graph.node(task_id, owner, name, status, data)
        graph.node(_id("attempt", "legacy", batch_id, name, round_key), task_id, name, status, data)


def build_batch_graph(repo_path: str, batch_id: str, *, live: bool = False, if_revision: str | None = None) -> Record:
    """Project the current worker round from a v1 batch and its ready files."""
    repo_path = _repo_path(repo_path)
    directory, state = _read_batch(repo_path, batch_id)
    graph = _Projection()
    _project_batch(graph, batch_id, repo_path, directory, state)
    return graph.snapshot("batch", batch_id, live=live, if_revision=if_revision)


def _recent_batches(
    repo_path: str | None, limit: int, base_dir: Path | None = None,
) -> list[tuple[Path, Record]]:
    if not limit:
        return []
    if repo_path is None:
        root = base_dir if base_dir is not None else hflow_home()
        candidates = root.glob("*/*/state.json")
    else:
        candidates = v1_driver.state_root_for_repo(repo_path).glob("*/state.json")
    paths = []
    for path in candidates:
        try:
            paths.append((path.stat().st_mtime_ns, path))
        except OSError:
            continue
    recent = []
    for _, path in sorted(paths, reverse=True):
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
            if state.get("batch_id") == path.parent.name and state.get("repo_root"):
                recent.append((path.parent, state))
        except (OSError, ValueError, AttributeError):
            continue
        if len(recent) == limit:
            break
    return recent


def build_repo_graph(
    db_path: Path | None = None, repo_path: str | None = None, *, limit: int = 20,
    include_batches: bool = True, live: bool = False, if_revision: str | None = None,
) -> Record:
    """Project recent runs and batches belonging to one repository."""
    repo_path = _repo_path(repo_path)
    limit = max(0, limit)
    with _reader(db_path, allow_missing=True) as db:
        catalog = _read_catalog(db, repo_path)
        recent = list(reversed(catalog.runs.values()))[:limit]
        details = {run["run_id"]: _read_details(db, run) for run in recent}
    graph = _project_runs(catalog, details)
    if include_batches:
        for directory, state in _recent_batches(repo_path, limit):
            _project_batch(graph, state["batch_id"], repo_path, directory, state)
    return graph.snapshot("repo", repo_path, live=live, if_revision=if_revision)


def read_run_events_page(
    db_path: Path | None, run_id: str, *, after_seq: int = 0, through_seq: int | None = None, limit: int = 100,
) -> Record:
    """Read a page of raw event envelopes bounded by a stable sequence watermark."""
    if after_seq < 0 or (through_seq is not None and through_seq < 0) or limit < 1:
        raise ValueError("Event cursors must be non-negative and limit must be positive")
    with _reader(db_path) as db:
        if db.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone() is None:
            raise ValueError(f"Unknown run: {run_id}")
        latest = db.execute("SELECT coalesce(max(seq), 0) FROM events WHERE run_id = ?", (run_id,)).fetchone()[0]
        high_watermark = latest if through_seq is None else min(latest, through_seq)
        rows = db.execute(
            "SELECT seq, envelope FROM events WHERE run_id = ? AND seq > ? AND seq <= ? ORDER BY seq LIMIT ?",
            (run_id, after_seq, high_watermark, limit + 1),
        ).fetchall()
    page = rows[:limit]
    return {
        "run_id": run_id, "after_seq": after_seq, "high_watermark": high_watermark,
        "next_after_seq": page[-1]["seq"] if page else after_seq, "has_more": len(rows) > limit,
        "events": [json.loads(row["envelope"]) for row in page],
    }


def _command_json(command: list[str], *, timeout: float = 2.0) -> Any:
    result = subprocess.run(command, timeout=timeout, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=True)
    return json.loads(result.stdout)


def _herdr_listing(binary: str) -> Record:
    # Herdr's ls command returns JSON by default.
    data = _command_json([binary, "ls"])
    if not isinstance(data, dict) or not isinstance(data.get("spaces"), list):
        raise ValueError("Invalid Herdr space listing")
    return data


def _tab_terminals(tab: Record) -> Iterator[Record]:
    yield from tab.get("terminals") or []
    for pane in tab.get("panes") or []:
        yield {**pane, "pane_id": pane.get("pane_id") or pane.get("id")}
        for term in pane.get("terminals") or []:
            yield {**term, "pane_id": term.get("pane_id") or pane.get("id")}


def _terminal_locations(listing: Record) -> Iterator[tuple[str, Record, Record]]:
    for space in listing["spaces"]:
        for tab in space.get("tabs") or []:
            for term in _tab_terminals(tab):
                ids = {term.get(key) for key in ("terminal", "terminal_id", "address")}
                for terminal_id in ids - {None, ""}:
                    yield terminal_id, space, {
                        "pane_id": term.get("pane_id") or term.get("pane"),
                        "tab_id": tab.get("id") or tab.get("tab_id"),
                    }


def _live_state(nodes: Iterable[GraphNode]) -> Record:
    by_address: dict[str, Record] = {}
    try:
        payload = _command_json([v1_driver.hc_bin(), "ls", "--json"])
        rows = payload.get("terminals") if isinstance(payload, dict) else payload
        if not isinstance(rows, list):
            raise ValueError("Invalid hc terminal listing")
        for row in rows:
            for key in ("address", "id", "terminal_id"):
                if row.get(key):
                    by_address[row[key]] = row
    except Exception:
        return GraphLiveState("unavailable", utc_now_iso()).to_dict()

    matched = {
        node.id: by_address[terminal_id]
        for node in nodes if node.kind == "attempt"
        and (terminal_id := node.data.get("terminal_id")) in by_address
    }
    locations = {}
    if matched:
        try:
            locations = {terminal_id: location for terminal_id, _, location
                         in _terminal_locations(_herdr_listing(v1_driver.herdr_app_bin()))}
        except Exception:
            pass
    terminals = {}
    for node_id, row in matched.items():
        address = row.get("address") or row.get("id") or row["terminal_id"]
        status = row.get("status")
        if isinstance(status, dict):
            status = status.get("state")
        location = locations.get(address) or locations.get(row.get("id")) or {}
        terminals[node_id] = GraphLiveTerminal(
            address, status or row.get("state") or "unknown",
            location.get("pane_id") or row.get("pane_id"), location.get("tab_id") or row.get("tab_id"),
        )
    return GraphLiveState("ok", utc_now_iso(), terminals).to_dict()


def _snapshot_file(kind: str, item_id: str) -> str:
    folder = "runs" if kind == "run" else "batches"
    return f"{folder}/{encode_id_segment(item_id)}.json"


def _item(kind: str, item_id: str, data: Record, label: str, status: str) -> Record:
    return {
        "kind": kind, "id": item_id, f"{kind}_id": item_id, "label": label, "status": status, **data,
        "snapshot_path": _snapshot_file(kind, item_id),
    }


def _index(catalog: _Catalog, batches: list[tuple[Path, Record]], recent: list[Record]) -> Record:
    items = [
        _item("run", run["run_id"], {
            "repo_path": run["repo_path"], "formation": _mode(run), "base_sha": run["base_sha"],
            "created_at": run["created_at"], "updated_at": run["updated_at"],
        }, run["spec"].get("title") or run["run_id"], run["status"])
        for run in recent
    ]
    items.extend(_item("batch", state["batch_id"], {
        "repo_path": state["repo_root"], "isolation": state.get("isolation"), "base_sha": state.get("base_sha"),
    }, state["batch_id"], "closed" if state.get("closed") else "running") for _, state in batches)
    run_nodes = {_id("run", run["run_id"]) for run in recent}
    return {
        "schema_version": GRAPH_SCHEMA_VERSION, "updated_at": utc_now_iso(),
        "active_run_id": recent[0]["run_id"] if recent else None,
        "active_batch_id": batches[0][1]["batch_id"] if batches else None,
        "items": items, "pipes": [edge.to_dict() for edge in sorted(catalog.pipes.values(), key=lambda edge: edge.id)
                                   if edge.source in run_nodes and edge.target in run_nodes],
    }


def list_viz_index(db_path: Path | None = None, *, repo_path: str | None = None, limit: int = 30) -> Record:
    """List recent runs, legacy batches and the Pipe edges between listed runs."""
    limit = max(0, limit)
    if repo_path is not None:
        repo_path = _repo_path(repo_path)
    with _reader(db_path, allow_missing=True) as db:
        catalog = _read_catalog(db, repo_path)
    batch_root = Path(db_path).parent if db_path is not None else hflow_home()
    return _index(catalog, _recent_batches(repo_path, limit, base_dir=batch_root), list(reversed(catalog.runs.values()))[:limit])


@contextmanager
def _directory_lock(directory: Path, *, nonblocking: bool = False) -> Iterator[None]:
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | (fcntl.LOCK_NB if nonblocking else 0))
        yield
    finally:
        os.close(descriptor)


def publish_viz_snapshot(
    db_path: Path | None = None, *, run_id: str | None = None, batch_id: str | None = None,
    repo_path: str | None = None, viz_dir: Path | None = None, live: bool = False,
) -> Record:
    """Atomically publish a snapshot before updating the shared viz index."""
    if bool(run_id) == bool(batch_id):
        raise ValueError("Specify exactly one of run_id or batch_id")
    root = Path(viz_dir) if viz_dir is not None else default_viz_dir(Path(db_path) if db_path is not None else None)
    kind, item_id = ("run", run_id) if run_id else ("batch", batch_id)
    active_key = f"active_{kind}_id"
    other_kind = "batch" if run_id else "run"
    other_key = f"active_{other_kind}_id"
    index_path = root / "index.json"
    root.mkdir(parents=True, exist_ok=True)
    with _directory_lock(root):
        with _reader(db_path, allow_missing=bool(batch_id)) as db:
            catalog = _read_catalog(db, None)
            details = _read_run(db, catalog, run_id, True) if run_id else {}
        if run_id:
            snapshot = _project_runs(catalog, details).snapshot(kind, item_id, live=live, if_revision=None)
        else:
            snapshot = build_batch_graph(repo_path, batch_id, live=live)

        recent = list(reversed(catalog.runs.values()))[:30]
        if run_id and catalog.runs[run_id] not in recent:
            recent.append(catalog.runs[run_id])
        batch_root = Path(db_path).parent if db_path is not None else hflow_home()
        index = _index(catalog, _recent_batches(None, 30, base_dir=batch_root), recent)
        node = next(node for node in snapshot["nodes"] if node["id"] == _id(kind, item_id))
        item = _item(kind, item_id, {"repo_path": node["data"]["repo_path"]}, node["label"], node["status"])
        listed = next((row for row in index["items"] if row["kind"] == kind and row["id"] == item_id), None)
        if listed is None:
            index["items"].insert(0, item)
        try:
            prior = json.loads(index_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            prior = {}
        other_id = (prior.get(other_key) if isinstance(prior, dict) else None) or index[other_key]
        index[other_key] = other_id if other_id and (root / _snapshot_file(other_kind, other_id)).is_file() else None
        index[active_key] = item_id
        snapshot_path = root / item["snapshot_path"]
        _atomic_write(snapshot_path, _canonical_json(snapshot) + "\n")
        _atomic_write(index_path, _canonical_json(index) + "\n")
    return {
        "snapshot_path": str(snapshot_path), "index_path": str(index_path),
        "scope": snapshot["scope"], "revision": snapshot["revision"],
    }


__all__ = [
    "GRAPH_SCHEMA_VERSION", "encode_id_segment", "compute_graph_revision", "build_run_graph",
    "build_batch_graph", "build_repo_graph", "read_run_events_page", "list_viz_index",
    "publish_viz_snapshot", "default_ledger_path", "default_viz_dir",
]
