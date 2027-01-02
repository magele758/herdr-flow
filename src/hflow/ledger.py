"""L1/L2 authoritative SQLite store with run artifacts and an NDJSON export."""

from __future__ import annotations

from contextlib import ExitStack, closing, contextmanager
from dataclasses import replace
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import sqlite3
import stat
import tempfile
import threading
import time
from typing import Any, Callable, Iterator, Sequence

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]

from .contracts import (
    DEFAULT_VERIFY_CACHE_TTL_SECS,
    ArtifactEntry,
    ArtifactManifest,
    AuditVerdict,
    BoardTask,
    Briefing,
    DeliveryResult,
    EventEnvelope,
    ExecutionSpec,
    NextCheckpoint,
    QuotaBucket,
    RunnerHealth,
    RunnerTelemetryStats,
    TaskBoard,
    VerifyResult,
    WriteClaim,
    default_ledger_path,
    hflow_home,
    new_id,
    sha256_bytes,
    utc_now_iso,
)
from .executor_manifest import BUILTIN_EXECUTOR_MANIFESTS, canonical_cli_name


_SCHEMA = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY, request_id TEXT UNIQUE, spec_hash TEXT NOT NULL,
    spec TEXT NOT NULL, repo_path TEXT NOT NULL, base_sha TEXT NOT NULL,
    target_ref TEXT NOT NULL, resolved_mode TEXT NOT NULL, status TEXT NOT NULL,
    summary TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    projected_seq INTEGER NOT NULL DEFAULT 0, projection_offset INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS runs_by_repo ON runs(repo_path);
CREATE TABLE IF NOT EXISTS events (
    run_id TEXT NOT NULL REFERENCES runs(run_id), seq INTEGER NOT NULL, event_id TEXT NOT NULL,
    type TEXT NOT NULL, task_id TEXT NOT NULL, recipient TEXT NOT NULL, subject_sha TEXT NOT NULL,
    envelope TEXT NOT NULL, PRIMARY KEY (run_id, seq), UNIQUE (run_id, event_id)
);
CREATE TABLE IF NOT EXISTS boards (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id),
    revision INTEGER NOT NULL, schema_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS board_tasks (
    run_id TEXT NOT NULL REFERENCES boards(run_id), task_id TEXT NOT NULL,
    position INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY (run_id, task_id)
);
CREATE TABLE IF NOT EXISTS attempts (
    attempt_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id), task_id TEXT NOT NULL,
    runner TEXT NOT NULL, role TEXT NOT NULL, host TEXT NOT NULL, work_dir TEXT NOT NULL,
    branch TEXT NOT NULL, terminal_id TEXT NOT NULL, status TEXT NOT NULL,
    subject_sha TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    model_family TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS attempts_by_run ON attempts(run_id, task_id);
CREATE TABLE IF NOT EXISTS write_claims (
    claim_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id), task_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL, workspace TEXT NOT NULL, paths TEXT NOT NULL,
    lease_expires_at REAL NOT NULL, active INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS claims_by_workspace ON write_claims(workspace, active, lease_expires_at);
CREATE TABLE IF NOT EXISTS briefings (
    run_id TEXT NOT NULL REFERENCES runs(run_id), attempt_id TEXT NOT NULL,
    path TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY (run_id, attempt_id)
);
CREATE TABLE IF NOT EXISTS notes (
    note_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id), task_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL, author TEXT NOT NULL, content TEXT NOT NULL,
    path TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS next_checkpoints (
    checkpoint_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id),
    path TEXT NOT NULL, data TEXT NOT NULL, consumer_attempt_id TEXT, consumed_at TEXT
);
CREATE TABLE IF NOT EXISTS manifests (
    manifest_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id), task_id TEXT NOT NULL,
    path TEXT NOT NULL, data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS manifests_by_run ON manifests(run_id, task_id);
CREATE TABLE IF NOT EXISTS verify_results (
    run_id TEXT NOT NULL REFERENCES runs(run_id), task_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
    subject_sha TEXT NOT NULL, data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS verify_results_by_run ON verify_results(run_id, subject_sha);
CREATE TABLE IF NOT EXISTS verify_cache (
    cache_key TEXT PRIMARY KEY,
    tree_sha TEXT NOT NULL,
    cmd_hash TEXT NOT NULL,
    env_key TEXT NOT NULL,
    repo_path TEXT NOT NULL DEFAULT '',
    host TEXT NOT NULL DEFAULT 'local',
    status TEXT NOT NULL,
    data TEXT NOT NULL,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS verify_cache_by_tree ON verify_cache(tree_sha, cmd_hash);
CREATE TABLE IF NOT EXISTS verdicts (
    verdict_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id),
    subject_sha TEXT NOT NULL, kind TEXT NOT NULL, path TEXT NOT NULL, data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS verdicts_by_run ON verdicts(run_id, subject_sha, kind);
CREATE TABLE IF NOT EXISTS runner_health (
    runner_id TEXT NOT NULL, host_id TEXT NOT NULL, data TEXT NOT NULL,
    PRIMARY KEY (runner_id, host_id)
);
CREATE TABLE IF NOT EXISTS quota_buckets (
    bucket_id TEXT PRIMARY KEY, max_concurrent INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS quota_leases (
    bucket_id TEXT NOT NULL REFERENCES quota_buckets(bucket_id), attempt_id TEXT NOT NULL,
    PRIMARY KEY (bucket_id, attempt_id)
);
CREATE TABLE IF NOT EXISTS event_acks (
    run_id TEXT NOT NULL, event_id TEXT NOT NULL, actor TEXT NOT NULL, acked_at TEXT NOT NULL,
    PRIMARY KEY (run_id, event_id, actor), FOREIGN KEY (run_id, event_id) REFERENCES events(run_id, event_id)
);
CREATE TABLE IF NOT EXISTS runner_telemetry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    runner_id TEXT NOT NULL,
    cli TEXT NOT NULL DEFAULT '',
    model_id TEXT NOT NULL DEFAULT '',
    model_family TEXT NOT NULL DEFAULT 'unknown',
    formation TEXT NOT NULL DEFAULT '',
    role TEXT NOT NULL DEFAULT 'worker',
    host_id TEXT NOT NULL DEFAULT 'local',
    policy TEXT NOT NULL DEFAULT '',
    dialect TEXT NOT NULL DEFAULT '',
    scope_id TEXT NOT NULL DEFAULT '',
    ok INTEGER NOT NULL,
    verify_passed INTEGER,
    failure_domain TEXT NOT NULL DEFAULT '',
    duration_secs REAL NOT NULL DEFAULT 0.0,
    recorded_at REAL NOT NULL,
    input_tokens INTEGER,
    output_tokens INTEGER,
    cache_read_tokens INTEGER,
    cache_write_tokens INTEGER,
    cost_usd_micros INTEGER,
    usage_source TEXT,
    run_id TEXT
);
CREATE INDEX IF NOT EXISTS telemetry_by_runner_time ON runner_telemetry(runner_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS telemetry_by_model_time ON runner_telemetry(cli, model_id, recorded_at DESC);
CREATE TABLE IF NOT EXISTS incidents (
    incident_id TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,
    category TEXT NOT NULL,
    failure_domain TEXT NOT NULL DEFAULT '',
    runner_id TEXT NOT NULL DEFAULT '',
    binary TEXT NOT NULL DEFAULT '',
    model_id TEXT NOT NULL DEFAULT '',
    host_id TEXT NOT NULL DEFAULT 'local',
    cli_version TEXT NOT NULL DEFAULT '',
    run_id TEXT NOT NULL DEFAULT '',
    formation TEXT NOT NULL DEFAULT '',
    excerpt_redacted TEXT NOT NULL,
    count INTEGER NOT NULL DEFAULT 1,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    resolution_hint TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS incidents_by_fp_runner_model ON incidents(fingerprint, runner_id, host_id, model_id);
CREATE INDEX IF NOT EXISTS incidents_by_status ON incidents(status, last_seen_at);
CREATE TABLE IF NOT EXISTS deliveries (
    delivery_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL DEFAULT '',
    repo_path TEXT NOT NULL DEFAULT '',
    subject_sha TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    target TEXT NOT NULL DEFAULT '',
    pr_url TEXT NOT NULL DEFAULT '',
    data TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS deliveries_by_run ON deliveries(run_id, updated_at DESC);
COMMIT;
"""

_RUNNER_TELEMETRY_EXTRA_COLUMNS: tuple[str, ...] = ("policy", "dialect", "scope_id")
_RUNNER_TELEMETRY_USAGE_COLUMNS: dict[str, str] = {
    "input_tokens": "INTEGER",
    "output_tokens": "INTEGER",
    "cache_read_tokens": "INTEGER",
    "cache_write_tokens": "INTEGER",
    "cost_usd_micros": "INTEGER",
    "usage_source": "TEXT",
    "run_id": "TEXT",
}
_ATTEMPT_EXTRA_COLUMNS: tuple[str, ...] = ("model_family",)
_INCIDENTS_EXTRA_COLUMNS: tuple[str, ...] = ("failure_domain",)



def _ensure_runner_telemetry_columns(db: sqlite3.Connection) -> None:
    """Add slot-accounting and CLI-usage columns on databases created before they existed."""
    rows = db.execute("PRAGMA table_info(runner_telemetry)").fetchall()
    if not rows:
        return
    present = {str(row[1]) for row in rows}
    for name in _RUNNER_TELEMETRY_EXTRA_COLUMNS:
        if name in present:
            continue
        try:
            db.execute(f"ALTER TABLE runner_telemetry ADD COLUMN {name} TEXT DEFAULT ''")
        except sqlite3.OperationalError as exc:
            if "duplicate column" not in str(exc).lower():
                raise
    for name, ddl in _RUNNER_TELEMETRY_USAGE_COLUMNS.items():
        if name in present:
            continue
        try:
            db.execute(f"ALTER TABLE runner_telemetry ADD COLUMN {name} {ddl}")
        except sqlite3.OperationalError as exc:
            if "duplicate column" not in str(exc).lower():
                raise


def _ensure_attempt_columns(db: sqlite3.Connection) -> None:
    """Add attempt launch-metadata columns on databases created before they existed."""
    rows = db.execute("PRAGMA table_info(attempts)").fetchall()
    if not rows:
        return
    present = {str(row[1]) for row in rows}
    for name in _ATTEMPT_EXTRA_COLUMNS:
        if name in present:
            continue
        try:
            db.execute(f"ALTER TABLE attempts ADD COLUMN {name} TEXT NOT NULL DEFAULT ''")
        except sqlite3.OperationalError as exc:
            if "duplicate column" not in str(exc).lower():
                raise


def _ensure_incidents_columns(db: sqlite3.Connection) -> None:
    """Add structured failure_domain column on incident databases created before it existed."""
    rows = db.execute("PRAGMA table_info(incidents)").fetchall()
    if not rows:
        return
    present = {str(row[1]) for row in rows}
    for name in _INCIDENTS_EXTRA_COLUMNS:
        if name in present:
            continue
        try:
            db.execute(f"ALTER TABLE incidents ADD COLUMN {name} TEXT NOT NULL DEFAULT ''")
        except sqlite3.OperationalError as exc:
            if "duplicate column" not in str(exc).lower():
                raise


def _ensure_incidents_index(db: sqlite3.Connection) -> None:
    """Upgrade legacy incidents unique index to include model_id so canary and stable stay separate."""
    try:
        db.execute("DROP INDEX IF EXISTS incidents_by_fp_runner")
        db.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS incidents_by_fp_runner_model "
            "ON incidents(fingerprint, runner_id, host_id, model_id)"
        )
    except sqlite3.OperationalError:
        pass


def _optional_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


_USAGE_TOKEN_FIELDS: dict[str, tuple[str, ...]] = {
    "input_tokens": (
        "input_tokens", "prompt_tokens", "inputTokens", "promptTokens", "promptTokenCount",
    ),
    "output_tokens": (
        "output_tokens", "completion_tokens", "outputTokens", "completionTokens",
        "candidatesTokenCount",
    ),
    "cache_read_tokens": (
        "cache_read_tokens", "cache_read_input_tokens", "cached_input_tokens",
        "cacheReadTokens", "cachedInputTokens", "cachedContentTokenCount",
    ),
    "cache_write_tokens": (
        "cache_write_tokens", "cache_creation_input_tokens", "cacheWriteTokens",
        "cacheCreationInputTokens", "cacheCreationTokenCount",
    ),
    "total_tokens": ("total_tokens", "totalTokens", "totalTokenCount"),
}
_USAGE_COST_FIELDS = ("cost_usd", "total_cost_usd", "actual_cost_usd", "totalCostUsd")
# Containers that may hold a usage object. Order is precedence: one node reports
# one authoritative usage object, so a node carrying several containers is not summed twice.
_USAGE_CONTAINER_KEYS: tuple[str, ...] = (
    "total_usage", "usage", "token_usage", "usageMetadata", "usage_metadata",
    "tokens", "metrics", "stats",
)
# Telemetry written from a parsed CLI log. ``absent`` never contributes to sums.
PARSED_USAGE_SOURCES: tuple[str, ...] = ("cli_json", "cli_text")


def _usd_to_micros(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or number < 0:
        return None
    return int(round(number * 1_000_000))


def _first_present(mapping: dict[str, Any], names: tuple[str, ...]) -> Any:
    for name in names:
        if name in mapping and mapping[name] is not None:
            return mapping[name]
    return None


def _usage_from_object(usage: dict[str, Any]) -> dict[str, int | None] | None:
    parsed = {name: _optional_int(_first_present(usage, aliases)) for name, aliases in _USAGE_TOKEN_FIELDS.items()}
    if "cost_usd_micros" in usage and usage["cost_usd_micros"] is not None:
        cost = _optional_int(usage["cost_usd_micros"])
    else:
        cost = _usd_to_micros(_first_present(usage, _USAGE_COST_FIELDS))
    if all(value is None for value in parsed.values()) and cost is None:
        return None
    parsed["cost_usd_micros"] = cost
    return parsed


def _looks_like_usage_object(node: dict[str, Any]) -> bool:
    for aliases in (*_USAGE_TOKEN_FIELDS.values(), _USAGE_COST_FIELDS):
        for name in aliases:
            if node.get(name) is not None:
                return True
    return False


def _usage_container(node: dict[str, Any]) -> dict[str, Any] | None:
    for key in _USAGE_CONTAINER_KEYS:
        value = node.get(key)
        if isinstance(value, dict) and _looks_like_usage_object(value):
            return value
    return None


def _iter_usage_pairs(node: Any, depth: int = 0) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
    if depth > 8:
        return
    if isinstance(node, dict):
        container = _usage_container(node)
        if container is not None:
            yield node, container
        elif _looks_like_usage_object(node):
            # Events such as codex ``turn.completed`` or claude ``result`` can carry
            # the token counters directly on the event object.
            yield node, node
        for value in node.values():
            if isinstance(value, (dict, list)):
                yield from _iter_usage_pairs(value, depth + 1)
    elif isinstance(node, list):
        for item in node:
            yield from _iter_usage_pairs(item, depth + 1)


def _is_usage_aggregate(document: Any) -> bool:
    """A final aggregate line already covers every earlier per-step usage object."""
    if not isinstance(document, dict):
        return False
    if str(document.get("type") or "") == "result":
        return True
    return isinstance(document.get("total_usage"), dict)


def _root_usage_pairs(document: Any) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Only the document's own usage object: nested per-model copies would double count."""
    if not isinstance(document, dict):
        return []
    container = _usage_container(document)
    if container is not None:
        return [(document, container)]
    if _looks_like_usage_object(document):
        return [(document, document)]
    return []


def _loads_json_object(text: str) -> Any:
    try:
        return json.loads(text)
    except (ValueError, TypeError):
        return None


def _json_documents(text: str) -> list[Any]:
    documents: list[Any] = []
    for line in (text or "").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parsed = _loads_json_object(stripped)
        if parsed is not None:
            documents.append(parsed)
    if not documents:
        whole = _loads_json_object((text or "").strip())
        if whole is not None:
            documents.append(whole)
    return documents


def _empty_usage() -> dict[str, Any]:
    return _usage_result({}, set(), "absent")


def _usage_result(totals: dict[str, int], observed: set[str], source: str) -> dict[str, Any]:
    """Report only fields the log actually carried; everything else stays ``None``."""
    return {
        name: totals[name] if name in observed else None
        for name in (*_USAGE_TOKEN_FIELDS, "cost_usd_micros")
    } | {"usage_source": source}


def _parse_usage_documents(text: str) -> dict[str, Any] | None:
    """Sum public CLI usage objects found in JSON output. ``None`` when nothing is present."""
    documents = _json_documents(text)
    if not documents:
        return None

    def collect(docs: list[Any]) -> tuple[dict[str, int], set[str]]:
        totals = {name: 0 for name in (*_USAGE_TOKEN_FIELDS, "cost_usd_micros")}
        seen: set[int] = set()
        observed: set[str] = set()
        for document in docs:
            pairs = _root_usage_pairs(document) if _is_usage_aggregate(document) else _iter_usage_pairs(document)
            for parent, usage in pairs:
                if id(usage) in seen:
                    continue
                seen.add(id(usage))
                parsed = _usage_from_object(usage)
                if parsed is None:
                    continue
                for name in _USAGE_TOKEN_FIELDS:
                    value = parsed[name]
                    if value is not None:
                        totals[name] += value
                        observed.add(name)
                cost = parsed["cost_usd_micros"]
                if cost is None:
                    cost = _usd_to_micros(_first_present(parent, _USAGE_COST_FIELDS))
                if cost is not None:
                    totals["cost_usd_micros"] += cost
                    observed.add("cost_usd_micros")
        return totals, observed

    aggregates = [doc for doc in documents if _is_usage_aggregate(doc)]
    totals: dict[str, int] | None = None
    observed: set[str] = set()
    if aggregates:
        # Each cumulative aggregate (`type == "result"` or `total_usage`) already reflects the
        # session total up to that point; summing multiple aggregates would double-count.
        for candidate_doc in reversed(aggregates):
            candidate, candidate_observed = collect([candidate_doc])
            if candidate_observed:
                totals, observed = candidate, candidate_observed
                break
    if totals is None:
        totals, observed = collect(documents)
    if not observed:
        return None
    return _usage_result(totals, observed, "cli_json")


_USAGE_TEXT_TAIL_LINES = 60
_USAGE_TEXT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    # Anchored trailing CLI summary footers only (e.g. codex "tokens used: 12,345",
    # "Input tokens: 1,200", "Total cost: $0.25", "cost_usd: 0.25"). Requiring
    # line-anchored or explicit currency/unit cues prevents ordinary prose such as
    # "Estimated project cost: 300" from being miscounted.
    ("total_tokens", re.compile(
        r"(?:^|[\s|•·,;]+)tokens[\s_-]*used\s*[:=]?\s*(?P<value>\d[\d,]*)(?=\s*(?:$|[|•·,;]|(?:input|output|prompt|completion|cache|total|cost)))",
        re.IGNORECASE | re.MULTILINE,
    )),
    ("total_tokens", re.compile(
        r"(?:^|[\s|•·,;]+)total[\s_-]*tokens\s*[:=]\s*(?P<value>\d[\d,]*)(?=\s*(?:$|[|•·,;]|(?:input|output|prompt|completion|cache|total|cost)))",
        re.IGNORECASE | re.MULTILINE,
    )),
    ("input_tokens", re.compile(
        r"(?:^|[\s|•·,;]+)(?:input|prompt)[\s_-]*tokens\s*[:=]\s*(?P<value>\d[\d,]*)(?=\s*(?:$|[|•·,;]|(?:input|output|prompt|completion|cache|total|cost)))",
        re.IGNORECASE | re.MULTILINE,
    )),
    ("output_tokens", re.compile(
        r"(?:^|[\s|•·,;]+)(?:output|completion)[\s_-]*tokens\s*[:=]\s*(?P<value>\d[\d,]*)(?=\s*(?:$|[|•·,;]|(?:input|output|prompt|completion|cache|total|cost)))",
        re.IGNORECASE | re.MULTILINE,
    )),
    ("cache_read_tokens", re.compile(
        r"(?:^|[\s|•·,;]+)(?:cached|cache[\s_-]*read)[\s_-]*tokens\s*[:=]\s*(?P<value>\d[\d,]*)(?=\s*(?:$|[|•·,;]|(?:input|output|prompt|completion|cache|total|cost)))",
        re.IGNORECASE | re.MULTILINE,
    )),
    ("cache_write_tokens", re.compile(
        r"(?:^|[\s|•·,;]+)(?:cache[\s_-]*write|cache[\s_-]*creation)[\s_-]*tokens\s*[:=]\s*(?P<value>\d[\d,]*)(?=\s*(?:$|[|•·,;]|(?:input|output|prompt|completion|cache|total|cost)))",
        re.IGNORECASE | re.MULTILINE,
    )),
    ("cost_usd_micros", re.compile(
        r"(?:^|[\s|•·,;]+)(?:(?:total[\s_-]*)?cost(?:[\s_-]*usd)?\s*[:=]\s*\$\s*(?P<value_dollar>\d+(?:\.\d+)?)"
        r"|(?:total[\s_-]*)?cost[\s_-]*usd\s*[:=]\s*\$?\s*(?P<value_usd>\d+(?:\.\d+)?)"
        r"|(?:total[\s_-]*)?cost\s*[:=]\s*(?P<value_suffix>\d+(?:\.\d+)?)\s*USD\b)",
        re.IGNORECASE | re.MULTILINE,
    )),
)


def _parse_usage_text(text: str) -> dict[str, Any] | None:
    """Parse trailing CLI text statistics. Unreported fields stay ``None``; nothing is estimated."""
    raw_lines = [ln.strip() for ln in (text or "").splitlines() if ln.strip()]
    if not raw_lines:
        return None
    # Restrict plain-text scanning to the trailing footer window and drop JSON lines.
    tail_lines = [ln for ln in raw_lines[-_USAGE_TEXT_TAIL_LINES:] if not ln.startswith("{")]
    if not tail_lines:
        return None
    blob = "\n".join(tail_lines)
    totals = {name: 0 for name in (*_USAGE_TOKEN_FIELDS, "cost_usd_micros")}
    observed: set[str] = set()
    for name, pattern in _USAGE_TEXT_PATTERNS:
        for match in pattern.finditer(blob):
            if name == "cost_usd_micros":
                raw = match.group("value_dollar") or match.group("value_usd") or match.group("value_suffix") or ""
                value = _usd_to_micros(raw)
            else:
                raw = match.group("value")
                value = _optional_int(raw.replace(",", ""))
            if value is None:
                continue
            totals[name] += value
            observed.add(name)
    if not observed:
        return None
    return _usage_result(totals, observed, "cli_text")


def parse_cli_usage(text: str) -> dict[str, Any]:
    """Parse token/cost usage from a CLI log: JSON documents first, supplementing missing fields from text."""
    parsed_json = _parse_usage_documents(text)
    parsed_text = _parse_usage_text(text)
    if parsed_json is None:
        return _empty_usage() if parsed_text is None else parsed_text
    if parsed_text is None:
        return parsed_json
    merged = dict(parsed_json)
    for key in (*_USAGE_TOKEN_FIELDS, "cost_usd_micros"):
        if merged.get(key) is None and parsed_text.get(key) is not None:
            merged[key] = parsed_text[key]
    return merged


def parse_cli_usage_from_jsonl(text: str) -> dict[str, Any]:
    """Back-compat entry point. CLI logs are JSONL, single JSON, or plain text."""
    return parse_cli_usage(text)


from .model_stack import (
    HarnessMigrationBlocked,
    adapt_events_path,
    append_harness_edit,
    guard_cross_model_migration,
    has_observed_sim_evidence,
    sim_log_path,
)


class LedgerError(RuntimeError):
    """Base error for ledger operations."""


class LedgerConflictError(LedgerError):
    """Raised on CAS mismatch, duplicate request with divergent payload, or claim conflict."""


def _json(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


# The events table is the bulk of a ledger database. Oversized free text is kept
# as a bounded tail; structured control fields always round-trip untouched.
MAX_EVENT_PAYLOAD_BYTES = 16384
EVENT_TEXT_TAIL_CHARS = 2048
_EVENT_TEXT_FLOOR_CHARS = 256
_EVENT_PROTECTED_FIELDS = frozenset({
    "run_id", "task_id", "attempt_id", "status", "ok", "passed", "decision",
    "verdict_id", "subject_sha", "error", "error_fingerprint", "allowed_paths",
    "verify_commands", "verify_passed", "failure_domain", "checkpoint_id",
    "next_checkpoint_id", "snapshot_sha", "base_sha", "target_ref",
})


def _shrink_text_tree(
    node: Any,
    limit: int,
    *,
    truncated: list[bool],
    list_limit: int | None = None,
    dict_limit: int | None = None,
) -> Any:
    if isinstance(node, str):
        if len(node) <= limit:
            return node
        truncated[0] = True
        return node[-limit:]
    if isinstance(node, dict):
        out: dict[str, Any] = {}
        extra_keys: list[Any] = []
        for key, value in node.items():
            if key in _EVENT_PROTECTED_FIELDS:
                # Preserve protected control fields (strings, lists, booleans, etc.) untouched.
                out[key] = value
            else:
                extra_keys.append(key)
        if dict_limit is not None and len(extra_keys) > dict_limit:
            truncated[0] = True
            kept_keys = extra_keys[:dict_limit]
            omitted = len(extra_keys) - len(kept_keys)
            for key in kept_keys:
                out[key] = _shrink_text_tree(
                    node[key], limit, truncated=truncated, list_limit=list_limit, dict_limit=dict_limit,
                )
            out["_omitted_keys"] = omitted
        else:
            for key in extra_keys:
                out[key] = _shrink_text_tree(
                    node[key], limit, truncated=truncated, list_limit=list_limit, dict_limit=dict_limit,
                )
        return out
    if isinstance(node, list):
        items = node
        if list_limit is not None and len(items) > list_limit:
            truncated[0] = True
            if list_limit <= 0:
                return [f"... (+{len(items)} omitted)"]
            head_n = max(1, list_limit // 2)
            tail_n = max(0, list_limit - head_n)
            omitted = len(items) - head_n - tail_n
            tail_part = items[-tail_n:] if tail_n > 0 else []
            items = [*items[:head_n], f"... (+{omitted} omitted)", *tail_part]
        return [
            _shrink_text_tree(item, limit, truncated=truncated, list_limit=list_limit, dict_limit=dict_limit)
            for item in items
        ]
    return node


def _encoded_size(data: Any) -> int | None:
    try:
        return len(_json(data).encode("utf-8"))
    except (TypeError, ValueError):
        return None


def shrink_event_payload(payload: dict[str, Any], *, payload_ref: str = "") -> dict[str, Any]:
    """Bound oversized event payloads while keeping protected control fields intact.

    Triggered when the event carries an on-disk ``payload_ref`` or when the serialized
    payload exceeds ``MAX_EVENT_PAYLOAD_BYTES``. Long strings keep their tail and
    oversized non-protected lists/dicts are compacted so final bytes stay bounded.
    """
    if not payload:
        return payload
    size = _encoded_size(payload)
    if size is None:
        return payload
    if not payload_ref and size <= MAX_EVENT_PAYLOAD_BYTES:
        return payload

    def _finalize(candidate: Any, did_truncate: bool) -> tuple[Any, int]:
        out = {**candidate, "truncated": True} if (did_truncate and isinstance(candidate, dict)) else candidate
        return out, (_encoded_size(out) or 0)

    truncated = [False]
    limit = EVENT_TEXT_TAIL_CHARS
    shrunk = _shrink_text_tree(payload, limit, truncated=truncated)
    final_obj, size = _finalize(shrunk, truncated[0])
    while size > MAX_EVENT_PAYLOAD_BYTES and limit > _EVENT_TEXT_FLOOR_CHARS:
        limit //= 2
        shrunk = _shrink_text_tree(payload, limit, truncated=truncated)
        final_obj, size = _finalize(shrunk, truncated[0])
    for list_cap, dict_cap in ((32, None), (12, 32), (4, 12), (2, 4), (0, 0)):
        if size <= MAX_EVENT_PAYLOAD_BYTES:
            break
        shrunk = _shrink_text_tree(
            payload, min(limit, _EVENT_TEXT_FLOOR_CHARS),
            truncated=truncated, list_limit=list_cap, dict_limit=dict_cap,
        )
        final_obj, size = _finalize(shrunk, truncated[0])
    if not truncated[0]:
        return payload
    return final_obj


def _verify_result_json(result: VerifyResult) -> str:
    data = result.to_dict()
    del data["passed"]
    return _json(data)


def _verify_cache_key(tree_sha: str, cmd_hash: str, env_key: str, cwd_key: str = "") -> str:
    """Digest every cache dimension, including the resolved working directory."""
    material = "\0".join((tree_sha, cmd_hash, env_key, cwd_key))
    return sha256_bytes(material.encode("utf-8"))


def _path_component(value: str) -> str:
    if not value or value in (".", "..") or any(ch in value for ch in ("/", "\\", "\x00")):
        raise LedgerError(f"Invalid artifact or run identifier: {value!r}")
    return value


@contextmanager
def _stage_file(path: Path, content: str) -> Iterator[Path]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n",
                                     dir=path.parent, prefix=".ledger-", delete=False) as out:
        temporary = Path(out.name)
        try:
            out.write(content)
            out.flush()
            os.fsync(out.fileno())
            out.close()
            yield temporary
        finally:
            temporary.unlink(missing_ok=True)


def _atomic_write(path: Path, content: str) -> None:
    with _stage_file(path, content) as temporary:
        os.replace(temporary, path)


def _claim_paths_overlap(left: list[str], right: list[str]) -> bool:
    if not left or not right:
        return True
    left_paths = [PurePosixPath(posixpath.normpath(path)).parts for path in left]
    right_paths = [PurePosixPath(posixpath.normpath(path)).parts for path in right]
    return any(a[:len(b)] == b or b[:len(a)] == a for a in left_paths for b in right_paths)


_LEDGER_IO_LOCK_STATE = threading.local()
_LEDGER_IO_FALLBACK_GUARD = threading.Lock()
_LEDGER_IO_FALLBACK_LOCKS: dict[tuple[int, int] | str, threading.RLock] = {}


def _nearest_existing_dir(path: Path) -> tuple[Path, bool]:
    """Return ``(existing_dir, is_exact_target)`` by walking up from ``path`` without creating dirs."""
    cur = path
    exact = True
    while True:
        try:
            st = os.stat(cur)
            if stat.S_ISDIR(st.st_mode):
                try:
                    return cur.resolve(), exact
                except OSError:
                    return cur, exact
        except OSError:
            pass
        parent = cur.parent
        if parent == cur:
            return cur, False
        cur = parent
        exact = False


@contextmanager
def ledger_io_lock(
    db_paths: Path | str | Sequence[Path | str],
    *,
    exclusive: bool = False,
) -> Iterator[None]:
    """Cross-process, cross-thread RW advisory lock on each ledger directory's kernel vnode.

    Locks ``db_path.parent`` directly via ``os.open(..., O_RDONLY | O_DIRECTORY)`` +
    ``fcntl.flock(dir_fd, LOCK_SH | LOCK_EX)`` without creating any lock files or modifying
    ``ledger.db``, ``-wal``, or ``-shm``. When a configured ledger's parent directory does not
    yet exist, locks its nearest existing ancestor directory (and re-checks post-acquire under
    ``exclusive=True``) so first-time ``Ledger.__init__`` cannot create the directory and commit
    between prune's final reload and deletion. Multiple directories are deduplicated and locked in
    canonical ``(depth, st_dev, st_ino)`` order (ancestors before descendants) to guarantee zero
    AB-BA deadlocks. Same-thread reentrant ``LOCK_SH`` (and same-thread ``LOCK_SH`` inside
    ``LOCK_EX``) are tracked via thread-local counters so writers never self-deadlock behind
    waiting exclusive locks.
    """
    if isinstance(db_paths, (str, Path)):
        raw_list: list[Path | str] = [db_paths]
    else:
        raw_list = list(db_paths)
    target_dirs = [Path(item).expanduser().parent for item in raw_list if item]
    if not target_dirs:
        yield
        return

    if fcntl is None:
        fallback_keys: list[tuple[int, str]] = []
        seen_fb: set[str] = set()
        for td in target_dirs:
            lock_dir, is_exact = _nearest_existing_dir(td)
            fb_dirs = [lock_dir]
            if exclusive and not is_exact and lock_dir.parent != lock_dir:
                fb_dirs.insert(0, lock_dir.parent)
            for ld in fb_dirs:
                key_str = str(ld)
                if key_str not in seen_fb:
                    seen_fb.add(key_str)
                    fallback_keys.append((len(ld.parts), key_str))
        acquired_fb: list[threading.RLock] = []
        try:
            for _depth, key_str in sorted(fallback_keys):
                with _LEDGER_IO_FALLBACK_GUARD:
                    lk = _LEDGER_IO_FALLBACK_LOCKS.get(key_str)
                    if lk is None:
                        lk = threading.RLock()
                        _LEDGER_IO_FALLBACK_LOCKS[key_str] = lk
                lk.acquire()
                acquired_fb.append(lk)
            yield
        finally:
            for lk in reversed(acquired_fb):
                lk.release()
        return

    sh_depths: dict[tuple[int, int], int] | None = getattr(_LEDGER_IO_LOCK_STATE, "sh", None)
    if sh_depths is None:
        sh_depths = {}
        _LEDGER_IO_LOCK_STATE.sh = sh_depths
    ex_depths: dict[tuple[int, int], int] | None = getattr(_LEDGER_IO_LOCK_STATE, "ex", None)
    if ex_depths is None:
        ex_depths = {}
        _LEDGER_IO_LOCK_STATE.ex = ex_depths

    def _release_batch(
        acquired_list: list[tuple[tuple[int, int], int, bool, bool]],
        fds: list[int],
    ) -> None:
        for key, dir_fd, was_ex, did_flock in reversed(acquired_list):
            if was_ex:
                nxt = ex_depths.get(key, 1) - 1
                if nxt <= 0:
                    ex_depths.pop(key, None)
                else:
                    ex_depths[key] = nxt
            else:
                nxt = sh_depths.get(key, 1) - 1
                if nxt <= 0:
                    sh_depths.pop(key, None)
                else:
                    sh_depths[key] = nxt
            if did_flock:
                try:
                    fcntl.flock(dir_fd, fcntl.LOCK_UN)
                except OSError:
                    pass
        for fd in fds:
            try:
                os.close(fd)
            except OSError:
                pass

    acquired: list[tuple[tuple[int, int], int, bool, bool]] = []
    opened_fds: list[int] = []
    for _attempt in range(32):
        candidates: dict[tuple[int, int], tuple[int, int]] = {}
        non_exact_targets: list[tuple[Path, Path]] = []
        opened_fds = []
        acquired = []
        try:
            for td in target_dirs:
                lock_dir, is_exact = _nearest_existing_dir(td)
                if not is_exact:
                    non_exact_targets.append((td, lock_dir))
                dirs_to_lock = [lock_dir]
                if exclusive and not is_exact and lock_dir.parent != lock_dir:
                    # Also lock lock_dir.parent (shallow -> deep) so prune blocks if a concurrent
                    # Ledger.__init__ just created lock_dir while still holding LOCK_SH on its
                    # parent and before acquiring LOCK_SH on lock_dir!
                    dirs_to_lock.insert(0, lock_dir.parent)
                vanished = False
                for ld in dirs_to_lock:
                    try:
                        dir_fd = os.open(
                            ld,
                            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
                        )
                    except FileNotFoundError:
                        vanished = True
                        break
                    try:
                        st = os.fstat(dir_fd)
                        key = (st.st_dev, st.st_ino)
                    except BaseException:
                        os.close(dir_fd)
                        raise
                    depth = len(ld.parts)
                    if key in candidates:
                        os.close(dir_fd)
                    else:
                        candidates[key] = (depth, dir_fd)
                        opened_fds.append(dir_fd)
                if vanished:
                    # Directory vanished concurrently -> re-resolve on next attempt.
                    break
            else:
                ordered = sorted(
                    ((depth, key[0], key[1], key, dir_fd) for key, (depth, dir_fd) in candidates.items()),
                )
                for _depth, _dev, _ino, key, dir_fd in ordered:
                    cur_ex = ex_depths.get(key, 0)
                    cur_sh = sh_depths.get(key, 0)
                    if exclusive:
                        if cur_ex > 0:
                            ex_depths[key] = cur_ex + 1
                            acquired.append((key, dir_fd, True, False))
                        elif cur_sh > 0:
                            raise OSError(f"Cannot upgrade shared ledger lock to exclusive on {key}")
                        else:
                            fcntl.flock(dir_fd, fcntl.LOCK_EX)
                            ex_depths[key] = 1
                            acquired.append((key, dir_fd, True, True))
                    else:
                        if cur_ex > 0 or cur_sh > 0:
                            sh_depths[key] = cur_sh + 1
                            acquired.append((key, dir_fd, False, False))
                        else:
                            fcntl.flock(dir_fd, fcntl.LOCK_SH)
                            sh_depths[key] = 1
                            acquired.append((key, dir_fd, False, True))

                # Re-check non-exact ancestor locks: if a target dir (or closer ancestor) was
                # created while waiting to acquire LOCK_EX, release and lock the closer target!
                if exclusive and non_exact_targets:
                    drifted = any(
                        _nearest_existing_dir(td)[0] != locked_anc
                        for td, locked_anc in non_exact_targets
                    )
                    if drifted:
                        _release_batch(acquired, opened_fds)
                        continue
                break
        except BaseException:
            _release_batch(acquired, opened_fds)
            raise
        _release_batch(acquired, opened_fds)
    else:
        raise OSError("Unable to stabilize ledger directory lock across concurrent directory changes")

    try:
        yield
    finally:
        _release_batch(acquired, opened_fds)


class Ledger:
    """Single-file SQLite (WAL) authoritative store with atomic file artifacts under run_dir."""

    def __init__(
        self,
        db_path: Path | None = None,
        runs_root: Path | None = None,
        *,
        read_only: bool = False,
    ):
        self._read_only = bool(read_only)
        self.db_path = Path(db_path) if db_path else default_ledger_path()
        self.runs_root = Path(runs_root) if runs_root else (self.db_path.parent / "runs")
        if self._read_only:
            return
        with ExitStack() as stack:
            target_parent = self.db_path.expanduser().resolve(strict=False).parent
            # Stepwise hand-over-hand directory creation & LOCK_SH locking (shallow -> deep)
            # so a concurrent prune --apply can never acquire LOCK_EX on an unlocked newly
            # created intermediate directory while multi-level mkdir is still in progress.
            while not target_parent.is_dir():
                anc, _ = _nearest_existing_dir(target_parent)
                stack.enter_context(ledger_io_lock(anc / "ledger.db", exclusive=False))
                try:
                    rel_parts = target_parent.relative_to(anc).parts
                except ValueError:
                    break
                if not rel_parts:
                    break
                next_dir = anc / rel_parts[0]
                next_dir.mkdir(exist_ok=True)
                stack.enter_context(ledger_io_lock(next_dir / "ledger.db", exclusive=False))
            stack.enter_context(ledger_io_lock(self.db_path, exclusive=False))
            self.runs_root.mkdir(parents=True, exist_ok=True)
            self._initialize_database()

    def _initialize_database(self) -> None:
        with closing(self._connect()) as db:
            # Switching a fresh DB to WAL can fail immediately during concurrent initialization.
            deadline = time.monotonic() + 10
            while True:
                try:
                    mode = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
                    break
                except sqlite3.OperationalError as exc:
                    if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.02)
            if mode != "wal":
                raise LedgerError(f"Database could not enter WAL mode: {self.db_path}")
            db.executescript(_SCHEMA)
            _ensure_runner_telemetry_columns(db)
            _ensure_attempt_columns(db)
            _ensure_incidents_columns(db)
            _ensure_incidents_index(db)

    def _connect(self) -> sqlite3.Connection:
        if self._read_only:
            uri = f"{self.db_path.resolve().as_uri()}?mode=ro"
            db = sqlite3.connect(uri, uri=True, timeout=10, isolation_level=None)
            try:
                db.row_factory = sqlite3.Row
                db.execute("PRAGMA busy_timeout=10000")
                db.execute("PRAGMA query_only=ON")
            except BaseException:
                db.close()
                raise
            return db
        db = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA busy_timeout=10000")
            db.execute("PRAGMA synchronous=NORMAL")
            db.execute("PRAGMA foreign_keys=ON")
        except BaseException:
            db.close()
            raise
        return db

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        if self._read_only:
            raise LedgerError("Ledger opened in read-only mode")
        with ledger_io_lock(self.db_path, exclusive=False):
            with closing(self._connect()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                yield db

    def _one(self, sql: str, params: tuple[Any, ...]) -> sqlite3.Row | None:
        with closing(self._connect()) as db:
            return db.execute(sql, params).fetchone()

    def _all(self, sql: str, params: tuple[Any, ...]) -> list[sqlite3.Row]:
        with closing(self._connect()) as db:
            return db.execute(sql, params).fetchall()

    @staticmethod
    def _require_run(db: sqlite3.Connection, run_id: str) -> None:
        if db.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone() is None:
            raise LedgerError(f"Unknown run: {run_id}")

    def run_dir(self, run_id: str) -> Path:
        return self.runs_root / _path_component(run_id)

    @staticmethod
    def _run_record(row: sqlite3.Row) -> dict[str, Any]:
        record = dict(row)
        del record["projected_seq"], record["projection_offset"]
        record["spec"] = json.loads(record["spec"])
        record["summary"] = json.loads(record["summary"])
        return record

    def create_run(
        self,
        spec: ExecutionSpec,
        *,
        run_id: str | None = None,
        base_sha: str = "",
        target_ref: str = "HEAD",
        resolved_mode: str = "",
    ) -> dict[str, Any]:
        spec_json = _json(spec.to_dict())
        spec_hash = sha256_bytes(spec_json.encode("utf-8"))
        request_id = spec.request_id or None
        with self._write() as db:
            if request_id is not None:
                existing = db.execute("SELECT * FROM runs WHERE request_id = ?", (request_id,)).fetchone()
                if existing is not None:
                    if existing["spec_hash"] != spec_hash:
                        raise LedgerConflictError(f"Request has a different spec: {request_id}")
                    return self._run_record(existing)
            run_id = run_id or spec.run_id or new_id("run")
            path = self.run_dir(run_id) / "run.json"
            if path.exists() or db.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone():
                raise LedgerConflictError(f"Run already exists: {run_id}")
            now = utc_now_iso()
            db.execute(
                """INSERT INTO runs (run_id, request_id, spec_hash, spec, repo_path, base_sha,
                                      target_ref, resolved_mode, status, summary, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'planned', '{}', ?, ?)""",
                (run_id, request_id, spec_hash, spec_json, spec.repo_path, base_sha, target_ref,
                 resolved_mode or spec.formation, now, now),
            )
            record = self._run_record(db.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone())
            _atomic_write(path, _json(record) + "\n")
            return record

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM runs WHERE run_id = ?", (run_id,))
        return self._run_record(row) if row is not None else None

    def list_runs(self, *, repo_path: str | None = None, limit: int = 20) -> list[dict[str, Any]]:
        rows = self._all(
            "SELECT * FROM runs WHERE (? IS NULL OR repo_path = ?) ORDER BY rowid DESC LIMIT ?",
            (repo_path, repo_path, limit),
        )
        return [self._run_record(row) for row in rows]

    def update_run_status(self, run_id: str, status: str, *, summary: dict[str, Any] | None = None) -> None:
        with self._write() as db:
            changed = db.execute(
                "UPDATE runs SET status = ?, summary = coalesce(?, summary), updated_at = ? WHERE run_id = ?",
                (status, None if summary is None else _json(summary), utc_now_iso(), run_id),
            )
            if not changed.rowcount:
                raise LedgerError(f"Unknown run: {run_id}")

    def cancel_run(
        self,
        run_id: str,
        *,
        reason: str = "interrupted",
        summary_extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Atomically cancel a run and release the resources tracked in its ledger."""
        with self._write() as db:
            run = db.execute("SELECT status, summary FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if run is None:
                return {"ok": False, "reason": "not_found"}
            if run["status"] == "completed":
                return {"ok": False, "reason": "already_completed"}

            now = utc_now_iso()
            summary = json.loads(run["summary"])
            if run["status"] == "cancelled":
                reason = str(summary.get("reason") or reason)
            else:
                summary.update(summary_extra or {})
                summary["reason"] = reason
                db.execute(
                    "UPDATE runs SET status = 'cancelled', summary = ?, updated_at = ? WHERE run_id = ?",
                    (_json(summary), now, run_id),
                )
            db.execute(
                "UPDATE attempts SET status = 'cancelled', error = ?, updated_at = ?"
                " WHERE run_id = ? AND status = 'running'",
                (reason, now, run_id),
            )
            db.execute("UPDATE write_claims SET active = 0 WHERE run_id = ? AND active = 1", (run_id,))
            db.execute(
                "DELETE FROM quota_leases WHERE attempt_id IN (SELECT attempt_id FROM attempts WHERE run_id = ?)",
                (run_id,),
            )

            board = self._load_board(db, run_id)
            pending = [task for task in board.tasks if task.status in ("running", "queued")] if board else []
            if pending:
                for task in pending:
                    task.status = "cancelled"
                db.executemany(
                    "UPDATE board_tasks SET data = ? WHERE run_id = ? AND task_id = ?",
                    ((_json(task.to_dict()), run_id, task.id) for task in pending),
                )
                board.revision += 1
                db.execute("UPDATE boards SET revision = ? WHERE run_id = ?", (board.revision, run_id))
                self._project_board(board)

            return {"ok": True, "status": "cancelled", "reason": reason}

    def append_event(
        self,
        run_id: str,
        event_type: str,
        actor: str,
        *,
        task_id: str = "",
        attempt_id: str = "",
        to: str = "",
        subject_sha: str = "",
        in_reply_to: str = "",
        payload_ref: str = "",
        payload: dict[str, Any] | None = None,
        event_id: str | None = None,
    ) -> EventEnvelope:
        body = shrink_event_payload({} if payload is None else payload, payload_ref=payload_ref)
        event = EventEnvelope(run_id, 0, event_id or new_id("evt"), event_type, utc_now_iso(), actor,
                              task_id, attempt_id, to, subject_sha, in_reply_to, payload_ref,
                              body)
        with self._write() as db:
            self._require_run(db, run_id)
            existing = db.execute("SELECT envelope FROM events WHERE run_id = ? AND event_id = ?",
                                  (run_id, event.event_id)).fetchone()
            if existing is not None:
                previous = EventEnvelope(**json.loads(existing["envelope"]))
                if _json(replace(event, seq=previous.seq, ts=previous.ts).to_dict()) != existing["envelope"]:
                    raise LedgerConflictError(f"Event has a different payload: {event.event_id}")
                event = previous
            else:
                event.seq = self._latest_seq(db, run_id) + 1
                envelope = _json(event.to_dict())
                db.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                           (run_id, event.seq, event.event_id, event_type, task_id, to, subject_sha, envelope))
                event = EventEnvelope(**json.loads(envelope))
        self._project_events(run_id)
        return event

    def _project_events(self, run_id: str) -> None:
        path = self.run_dir(run_id) / "events.jsonl"
        with self._write() as db:
            seq, offset = db.execute("SELECT projected_seq, projection_offset FROM runs WHERE run_id = ?",
                                     (run_id,)).fetchone()
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a+b") as out:
                # A short file needs a rebuild. Any extra tail was written before its cursor committed.
                if out.tell() < offset:
                    seq, offset = 0, 0
                out.truncate(offset)
                out.seek(offset)
                rows = db.execute("SELECT seq, envelope FROM events WHERE run_id = ? AND seq > ? ORDER BY seq",
                                  (run_id, seq))
                for seq, envelope in rows:
                    out.write((envelope + "\n").encode("utf-8"))
                out.flush()
                offset = out.tell()
            db.execute("UPDATE runs SET projected_seq = ?, projection_offset = ? WHERE run_id = ?",
                       (seq, offset, run_id))

    def list_events(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        event_types: list[str] | None = None,
        task_id: str | None = None,
        to: str | None = None,
        subject_sha: str | None = None,
        limit: int = 500,
    ) -> list[EventEnvelope]:
        sql = "SELECT envelope FROM events WHERE run_id = ? AND seq > ?"
        params: list[Any] = [run_id, after_seq]
        for column, value in (("task_id", task_id), ("recipient", to), ("subject_sha", subject_sha)):
            if value is not None:
                sql += f" AND {column} = ?"
                params.append(value)
        if event_types is not None:
            if not event_types:
                return []
            placeholders = ", ".join("?" for _ in event_types)
            sql += f" AND type IN ({placeholders})"
            params.extend(event_types)
        rows = self._all(sql + " ORDER BY seq LIMIT ?", (*params, limit))
        return [EventEnvelope(**json.loads(row["envelope"])) for row in rows]

    def latest_attempt_spawn_meta(self, run_id: str, attempt_id: str) -> dict[str, Any]:
        """Return payload of the latest ``worker_spawned`` event for ``attempt_id`` without a 500-row cap."""
        if not run_id or not attempt_id:
            return {}
        rows = self._all(
            "SELECT envelope FROM events WHERE run_id = ? AND type = 'worker_spawned' ORDER BY seq DESC",
            (run_id,),
        )
        for row in rows:
            try:
                env = json.loads(row["envelope"])
            except Exception:
                continue
            if str(env.get("attempt_id") or "") == attempt_id:
                payload = env.get("payload")
                return dict(payload) if isinstance(payload, dict) else {}
        return {}

    @staticmethod
    def _latest_seq(db: sqlite3.Connection, run_id: str) -> int:
        return db.execute("SELECT coalesce(max(seq), 0) FROM events WHERE run_id = ?", (run_id,)).fetchone()[0]

    def latest_seq(self, run_id: str) -> int:
        with closing(self._connect()) as db:
            return self._latest_seq(db, run_id)

    @contextmanager
    def _artifact_write(self, run_id: str, path: Path, content: str) -> Iterator[tuple[sqlite3.Connection, Path]]:
        with closing(self._connect()) as db:
            self._require_run(db, run_id)
        with _stage_file(path, content) as temporary, self._write() as db:
            yield db, temporary

    def save_briefing(self, briefing: Briefing) -> Path:
        path = self.run_dir(briefing.run_id) / "briefings" / f"{_path_component(briefing.attempt_id)}.md"
        data = _json(briefing.to_dict())
        with self._artifact_write(briefing.run_id, path, briefing.to_markdown()) as (db, temporary):
            db.execute("""INSERT INTO briefings VALUES (?, ?, ?, ?)
                          ON CONFLICT (run_id, attempt_id) DO UPDATE SET path = excluded.path, data = excluded.data""",
                       (briefing.run_id, briefing.attempt_id, str(path), data))
            os.replace(temporary, path)
        return path

    def save_board(self, board: TaskBoard, *, expected_revision: int | None = None) -> TaskBoard:
        if len({task.id for task in board.tasks}) != len(board.tasks):
            raise LedgerConflictError(f"Duplicate task ID in board: {board.run_id}")
        with self._write() as db:
            self._require_run(db, board.run_id)
            row = db.execute("SELECT revision FROM boards WHERE run_id = ?", (board.run_id,)).fetchone()
            revision = row["revision"] if row is not None else 0
            if expected_revision is not None and expected_revision != revision:
                raise LedgerConflictError(f"Expected board revision {expected_revision}, found {revision}")
            updated = replace(board, revision=revision + 1)
            db.execute("""INSERT INTO boards VALUES (?, ?, ?) ON CONFLICT (run_id) DO UPDATE SET
                          revision = excluded.revision, schema_version = excluded.schema_version""",
                       (updated.run_id, updated.revision, updated.schema_version))
            db.execute("DELETE FROM board_tasks WHERE run_id = ?", (updated.run_id,))
            db.executemany("INSERT INTO board_tasks VALUES (?, ?, ?, ?)",
                           ((updated.run_id, task.id, pos, _json(task.to_dict()))
                            for pos, task in enumerate(updated.tasks)))
            self._project_board(updated)
            return updated

    @staticmethod
    def _load_board(db: sqlite3.Connection, run_id: str) -> TaskBoard | None:
        rows = db.execute("""SELECT revision, schema_version, data FROM boards
                             LEFT JOIN board_tasks USING (run_id) WHERE run_id = ? ORDER BY position""",
                          (run_id,)).fetchall()
        if not rows:
            return None
        return TaskBoard(run_id, rows[0]["revision"], [BoardTask(**json.loads(row["data"])) for row in rows
                                                      if row["data"] is not None], rows[0]["schema_version"])

    def _project_board(self, board: TaskBoard) -> None:
        _atomic_write(self.run_dir(board.run_id) / "board.json", _json(board.to_dict()) + "\n")

    def get_board(self, run_id: str) -> TaskBoard | None:
        with closing(self._connect()) as db:
            return self._load_board(db, run_id)

    def update_board_task(
        self,
        run_id: str,
        task_id: str,
        *,
        status: str | None = None,
        active_attempt_id: str | None = None,
        accepted_sha: str | None = None,
    ) -> None:
        fields = {name: value for name, value in (("status", status), ("active_attempt_id", active_attempt_id),
                                                  ("accepted_sha", accepted_sha)) if value is not None}
        with self._write() as db:
            row = db.execute("SELECT data FROM board_tasks WHERE run_id = ? AND task_id = ?",
                             (run_id, task_id)).fetchone()
            if row is None:
                raise LedgerError(f"Unknown board task: {run_id}/{task_id}")
            if fields:
                data = json.loads(row["data"])
                data.update(fields)
                db.execute("UPDATE board_tasks SET data = ? WHERE run_id = ? AND task_id = ?",
                           (_json(data), run_id, task_id))
                db.execute("UPDATE boards SET revision = revision + 1 WHERE run_id = ?", (run_id,))
                board = self._load_board(db, run_id)
                self._project_board(board)

    def register_attempt(
        self,
        run_id: str,
        task_id: str,
        attempt_id: str,
        *,
        runner: str,
        role: str = "worker",
        host: str = "local",
        work_dir: str = "",
        branch: str = "",
        terminal_id: str = "",
        status: str = "running",
    ) -> dict[str, Any]:
        identity = dict(run_id=run_id, task_id=task_id, runner=runner, role=role, host=host,
                        work_dir=work_dir, branch=branch)
        with self._write() as db:
            self._require_run(db, run_id)
            row = db.execute("SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()
            if row is not None:
                if any(row[key] != value for key, value in identity.items()):
                    raise LedgerConflictError(f"Attempt already registered with different details: {attempt_id}")
                return dict(row)
            now = utc_now_iso()
            record = dict(attempt_id=attempt_id, **identity, terminal_id=terminal_id, status=status,
                          subject_sha="", error="", created_at=now, updated_at=now, model_family="")
            db.execute("""INSERT INTO attempts
                          (attempt_id, run_id, task_id, runner, role, host, work_dir, branch,
                           terminal_id, status, subject_sha, error, created_at, updated_at, model_family)
                          VALUES (:attempt_id, :run_id, :task_id, :runner, :role, :host, :work_dir, :branch,
                                  :terminal_id, :status, :subject_sha, :error, :created_at, :updated_at, :model_family)""",
                       record)
            return record

    def update_attempt(
        self,
        attempt_id: str,
        *,
        status: str | None = None,
        terminal_id: str | None = None,
        subject_sha: str | None = None,
        error: str | None = None,
        model_family: str | None = None,
    ) -> None:
        with self._write() as db:
            changed = db.execute("""UPDATE attempts SET status = coalesce(?, status),
                                    terminal_id = coalesce(?, terminal_id), subject_sha = coalesce(?, subject_sha),
                                    error = coalesce(?, error), model_family = coalesce(?, model_family),
                                    updated_at = ? WHERE attempt_id = ?""",
                                 (status, terminal_id, subject_sha, error, model_family, utc_now_iso(), attempt_id))
            if not changed.rowcount:
                raise LedgerError(f"Unknown attempt: {attempt_id}")

    def get_attempt(self, attempt_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,))
        return dict(row) if row is not None else None

    def list_attempts(self, run_id: str, *, task_id: str | None = None) -> list[dict[str, Any]]:
        rows = self._all("SELECT * FROM attempts WHERE run_id = ? AND (? IS NULL OR task_id = ?) ORDER BY rowid",
                         (run_id, task_id, task_id))
        return [dict(row) for row in rows]

    @classmethod
    def _parse_attempt_timestamp(cls, raw: Any) -> float | None:
        """Parse an attempt timestamp stored as ISO-8601 UTC text or a numeric epoch."""
        if raw is None or isinstance(raw, bool):
            return None
        if isinstance(raw, (int, float)):
            value = float(raw)
            return value if math.isfinite(value) else None
        text = str(raw).strip()
        if not text:
            return None
        try:
            value = float(text)
        except ValueError:
            pass
        else:
            return value if math.isfinite(value) else None
        dt = cls._parse_iso_utc(text[:-1] + "+00:00" if text.endswith("z") else text)
        if dt is None:
            return None
        try:
            value = dt.timestamp()
        except (OverflowError, OSError, ValueError):
            return None
        return value if math.isfinite(value) else None

    def list_running_attempts(
        self,
        *,
        exclude_run_id: str | None = None,
        max_age_secs: float = 7200.0,
    ) -> list[dict[str, Any]]:
        """List active ``running`` attempts across active runs with normalized host and terminal_id."""
        max_age = float(max_age_secs)
        filter_by_age = math.isfinite(max_age) and max_age > 0.0
        now_ts = time.time() if filter_by_age else 0.0
        try:
            rows = self._all(
                """SELECT a.attempt_id, a.run_id, a.task_id, a.host, a.terminal_id,
                          a.created_at, a.updated_at
                   FROM attempts a
                   JOIN runs r ON a.run_id = r.run_id
                   WHERE a.status = 'running'
                     AND r.status IN ('running', 'paused')
                     AND (? IS NULL OR a.run_id != ?)""",
                (exclude_run_id, exclude_run_id),
            )
        except sqlite3.OperationalError:
            rows = self._all(
                """SELECT a.attempt_id, a.run_id, '' AS task_id, a.host, '' AS terminal_id,
                          a.created_at, a.updated_at
                   FROM attempts a
                   JOIN runs r ON a.run_id = r.run_id
                   WHERE a.status = 'running'
                     AND r.status IN ('running', 'paused')
                     AND (? IS NULL OR a.run_id != ?)""",
                (exclude_run_id, exclude_run_id),
            )
        attempts: list[dict[str, Any]] = []
        for row in rows:
            if filter_by_age:
                ts = self._parse_attempt_timestamp(row["updated_at"])
                if ts is None:
                    ts = self._parse_attempt_timestamp(row["created_at"])
                if ts is None or (now_ts - ts) > max_age:
                    continue
            host = str(row["host"] or "").strip() or "local"
            attempts.append({
                "attempt_id": str(row["attempt_id"] or ""),
                "run_id": str(row["run_id"] or ""),
                "task_id": str(row["task_id"] or ""),
                "host": host,
                "terminal_id": str(row["terminal_id"] or "").strip(),
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            })
        return attempts

    def count_running_attempts_by_host(
        self,
        *,
        exclude_run_id: str | None = None,
        max_age_secs: float = 7200.0,
    ) -> dict[str, int]:
        """Count active ``running`` attempts across active runs grouped by normalized host."""
        counts: dict[str, int] = {}
        for item in self.list_running_attempts(
            exclude_run_id=exclude_run_id,
            max_age_secs=max_age_secs,
        ):
            host = item["host"]
            counts[host] = counts.get(host, 0) + 1
        return counts

    @staticmethod
    def _claim_record(row: sqlite3.Row) -> WriteClaim:
        data = dict(row)
        data["active"] = bool(data["active"])
        data["paths"] = json.loads(data["paths"])
        return WriteClaim(**data)

    def acquire_claim(self, claim: WriteClaim) -> WriteClaim:
        with self._write() as db:
            self._require_run(db, claim.run_id)
            existing = db.execute("SELECT * FROM write_claims WHERE claim_id = ?", (claim.claim_id,)).fetchone()
            if existing is not None:
                if self._claim_record(existing) == claim:
                    return claim
                raise LedgerConflictError(f"Claim ID already exists: {claim.claim_id}")
            now = time.time()
            if claim.active and (claim.lease_expires_at == 0 or claim.lease_expires_at > now):
                rows = db.execute(
                    """SELECT wc.claim_id, wc.run_id, wc.paths,
                              r.status AS run_status, a.status AS attempt_status
                       FROM write_claims wc
                       LEFT JOIN runs r ON wc.run_id = r.run_id
                       LEFT JOIN attempts a ON wc.attempt_id = a.attempt_id
                       WHERE wc.workspace = ? AND wc.active = 1
                         AND (wc.lease_expires_at = 0 OR wc.lease_expires_at > ?)""",
                    (claim.workspace, now),
                ).fetchall()
                stale_ids: list[str] = []
                for row in rows:
                    if not _claim_paths_overlap(claim.paths, json.loads(row["paths"])):
                        continue
                    if row["run_id"] != claim.run_id and (
                        row["run_status"] == "completed"
                        or row["attempt_status"] in ("completed", "delivered")
                    ):
                        stale_ids.append(row["claim_id"])
                        continue
                    raise LedgerConflictError(f"Write scope in {claim.workspace} conflicts with {row['claim_id']}")
                for cid in stale_ids:
                    db.execute("UPDATE write_claims SET active = 0 WHERE claim_id = ?", (cid,))
            db.execute("INSERT INTO write_claims VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                       (claim.claim_id, claim.run_id, claim.task_id, claim.attempt_id, claim.workspace,
                        _json(claim.paths), claim.lease_expires_at, claim.active))
            return claim

    def reap_orphaned_claims(
        self,
        workspace: str,
        paths: list[str] | tuple[str, ...],
        *,
        exclude_run_id: str = "",
        is_terminal_gone: Callable[[str], bool] | None = None,
    ) -> list[str]:
        """Deactivate overlapping cross-run write claims whose owner is cleanly finished or confirmed dead.

        Never touches claims belonging to ``exclude_run_id``, claims without a terminal_id on
        non-completed runs (preserving teardown-failure protection), live terminals, or remote hosts.
        """
        now = time.time()
        rows = self._all(
            """SELECT wc.claim_id, wc.run_id, wc.paths,
                      r.status AS run_status,
                      a.status AS attempt_status,
                      a.host AS attempt_host,
                      a.terminal_id AS attempt_terminal_id
               FROM write_claims wc
               LEFT JOIN runs r ON wc.run_id = r.run_id
               LEFT JOIN attempts a ON wc.attempt_id = a.attempt_id
               WHERE wc.workspace = ? AND wc.active = 1
                 AND (wc.lease_expires_at = 0 OR wc.lease_expires_at > ?)""",
            (workspace, now),
        )
        reap_ids: list[str] = []
        for row in rows:
            if exclude_run_id and row["run_id"] == exclude_run_id:
                continue
            if not _claim_paths_overlap(paths, json.loads(row["paths"])):
                continue
            if row["run_status"] == "completed" or row["attempt_status"] in ("completed", "delivered"):
                reap_ids.append(row["claim_id"])
                continue
            tid = str(row["attempt_terminal_id"] or "").strip()
            host = str(row["attempt_host"] or "local").strip() or "local"
            if tid and host == "local" and is_terminal_gone is not None:
                try:
                    if is_terminal_gone(tid):
                        reap_ids.append(row["claim_id"])
                except Exception:
                    continue
        if reap_ids:
            with self._write() as db:
                for cid in reap_ids:
                    db.execute("UPDATE write_claims SET active = 0 WHERE claim_id = ?", (cid,))
        return reap_ids

    def release_claim(self, claim_id: str) -> None:
        with self._write() as db:
            db.execute("UPDATE write_claims SET active = 0 WHERE claim_id = ?", (claim_id,))

    def list_active_claims(self, run_id: str | None = None, *, workspace: str | None = None) -> list[WriteClaim]:
        rows = self._all("""SELECT * FROM write_claims WHERE active = 1
                            AND (lease_expires_at = 0 OR lease_expires_at > ?)
                            AND (? IS NULL OR run_id = ?) AND (? IS NULL OR workspace = ?) ORDER BY rowid""",
                         (time.time(), run_id, run_id, workspace, workspace))
        return [self._claim_record(row) for row in rows]

    def save_note(self, run_id: str, task_id: str, attempt_id: str, author: str, content: str) -> dict[str, Any]:
        note_id = new_id("note")
        path = self.run_dir(run_id) / "notes" / f"{note_id}.md"
        note = dict(note_id=note_id, run_id=run_id, task_id=task_id, attempt_id=attempt_id,
                    author=author, content=content, path=str(path), created_at=utc_now_iso())
        with self._artifact_write(run_id, path, content) as (db, temporary):
            db.execute("""INSERT INTO notes VALUES (:note_id, :run_id, :task_id, :attempt_id,
                          :author, :content, :path, :created_at)""", note)
            os.replace(temporary, path)
        return note

    def save_next_checkpoint(self, checkpoint: NextCheckpoint) -> Path:
        path = self.run_dir(checkpoint.run_id) / "next" / f"{_path_component(checkpoint.checkpoint_id)}.json"
        data = _json(checkpoint.to_dict())
        with self._artifact_write(checkpoint.run_id, path, data + "\n") as (db, temporary):
            db.execute("INSERT INTO next_checkpoints (checkpoint_id, run_id, path, data) VALUES (?, ?, ?, ?) "
                       "ON CONFLICT (checkpoint_id) DO NOTHING",
                       (checkpoint.checkpoint_id, checkpoint.run_id, str(path), data))
            row = db.execute("SELECT data FROM next_checkpoints WHERE checkpoint_id = ?",
                             (checkpoint.checkpoint_id,)).fetchone()
            if row["data"] != data:
                raise LedgerConflictError(f"Checkpoint has a different payload: {checkpoint.checkpoint_id}")
            os.replace(temporary, path)
        return path

    def get_next_checkpoint(self, checkpoint_id: str) -> NextCheckpoint | None:
        row = self._one("SELECT data FROM next_checkpoints WHERE checkpoint_id = ?", (checkpoint_id,))
        return NextCheckpoint(**json.loads(row["data"])) if row is not None else None

    def consume_next_checkpoint(self, checkpoint_id: str, consumer_attempt_id: str) -> NextCheckpoint:
        if not consumer_attempt_id:
            raise LedgerError("A consumer attempt ID is required")
        with self._write() as db:
            db.execute("""UPDATE next_checkpoints SET consumer_attempt_id = ?, consumed_at = ?
                          WHERE checkpoint_id = ? AND consumer_attempt_id IS NULL""",
                       (consumer_attempt_id, utc_now_iso(), checkpoint_id))
            row = db.execute("SELECT data, consumer_attempt_id FROM next_checkpoints WHERE checkpoint_id = ?",
                             (checkpoint_id,)).fetchone()
            if row is None:
                raise LedgerError(f"Unknown checkpoint: {checkpoint_id}")
            if row["consumer_attempt_id"] != consumer_attempt_id:
                raise LedgerConflictError(f"Checkpoint already consumed by {row['consumer_attempt_id']}: {checkpoint_id}")
            return NextCheckpoint(**json.loads(row["data"]))

    def save_manifest(self, manifest: ArtifactManifest) -> Path:
        path = self.run_dir(manifest.run_id) / "artifacts" / f"{_path_component(manifest.manifest_id)}.json"
        data = _json(manifest.to_dict())
        with self._artifact_write(manifest.run_id, path, data + "\n") as (db, temporary):
            changed = db.execute("""INSERT INTO manifests VALUES (?, ?, ?, ?, ?)
                                    ON CONFLICT (manifest_id) DO UPDATE SET task_id = excluded.task_id,
                                        path = excluded.path, data = excluded.data WHERE run_id = excluded.run_id""",
                                 (manifest.manifest_id, manifest.run_id, manifest.task_id, str(path), data))
            if not changed.rowcount:
                raise LedgerConflictError(f"Manifest ID already belongs to another run: {manifest.manifest_id}")
            os.replace(temporary, path)
        return path

    def list_manifests(self, run_id: str, *, task_id: str | None = None) -> list[ArtifactManifest]:
        rows = self._all("SELECT data FROM manifests WHERE run_id = ? AND (? IS NULL OR task_id = ?) ORDER BY rowid",
                         (run_id, task_id, task_id))
        manifests = []
        for row in rows:
            data = json.loads(row["data"])
            entries = [ArtifactEntry(**entry) for entry in data.pop("entries")]
            manifests.append(ArtifactManifest(**data, entries=entries))
        return manifests

    def save_verify_result(self, run_id: str, task_id: str, attempt_id: str, result: VerifyResult) -> None:
        with self._write() as db:
            self._require_run(db, run_id)
            db.execute("INSERT INTO verify_results VALUES (?, ?, ?, ?, ?)",
                       (run_id, task_id, attempt_id, result.subject_sha, _verify_result_json(result)))

    def list_verify_results(self, run_id: str, *, subject_sha: str | None = None) -> list[VerifyResult]:
        rows = self._all("""SELECT data FROM verify_results WHERE run_id = ?
                            AND (? IS NULL OR subject_sha = ?) ORDER BY rowid""", (run_id, subject_sha, subject_sha))
        return [VerifyResult(**json.loads(row["data"])) for row in rows]

    def list_verify_result_records(
        self, run_id: str, *, subject_sha: str | None = None,
    ) -> list[dict[str, Any]]:
        rows = self._all(
            """SELECT task_id, attempt_id, subject_sha, data FROM verify_results WHERE run_id = ?
               AND (? IS NULL OR subject_sha = ?) ORDER BY rowid""",
            (run_id, subject_sha, subject_sha),
        )
        records: list[dict[str, Any]] = []
        for row in rows:
            data = json.loads(row["data"])
            if not isinstance(data, dict):
                continue
            entry = dict(data)
            entry.setdefault("subject_sha", str(row["subject_sha"] or ""))
            entry["task_id"] = str(row["task_id"] or "")
            entry["attempt_id"] = str(row["attempt_id"] or "")
            records.append(entry)
        return records

    def get_verify_cache(
        self,
        *,
        tree_sha: str,
        cmd_hash: str,
        env_key: str,
        cwd_key: str = "",
        now: float | None = None,
    ) -> VerifyResult | None:
        """Read an active result without changing the cache."""
        now = time.time() if now is None else now
        # Compare the components as well as their concatenated digest to avoid false hits.
        row = self._one(
            """SELECT data FROM verify_cache WHERE cache_key = ? AND tree_sha = ?
               AND cmd_hash = ? AND env_key = ? AND expires_at > ?""",
            (_verify_cache_key(tree_sha, cmd_hash, env_key, cwd_key), tree_sha, cmd_hash, env_key, now),
        )
        if row is None:
            return None
        data = json.loads(row["data"])
        data["cached"] = True
        return VerifyResult(**data)

    def put_verify_cache(
        self,
        *,
        tree_sha: str,
        cmd_hash: str,
        env_key: str,
        result: VerifyResult,
        ttl_secs: int = DEFAULT_VERIFY_CACHE_TTL_SECS,
        repo_path: str = "",
        cwd_key: str = "",
        now: float | None = None,
    ) -> None:
        """Store a passing result and refresh its TTL on replacement."""
        if not result.passed or result.failure_domain in ("remote_env_error", "error", "timeout"):
            return
        now = time.time() if now is None else now
        key = _verify_cache_key(tree_sha, cmd_hash, env_key, cwd_key)
        data = _verify_result_json(result)
        with self._write() as db:
            db.execute(
                """INSERT INTO verify_cache (cache_key, tree_sha, cmd_hash, env_key, repo_path,
                                             host, status, data, created_at, expires_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT (cache_key) DO UPDATE SET
                       tree_sha = excluded.tree_sha, cmd_hash = excluded.cmd_hash,
                       env_key = excluded.env_key, repo_path = excluded.repo_path,
                       host = excluded.host, status = excluded.status, data = excluded.data,
                       created_at = excluded.created_at, expires_at = excluded.expires_at""",
                (key, tree_sha, cmd_hash, env_key, repo_path, result.host,
                 result.status, data, now, now + ttl_secs),
            )

    def clear_verify_cache(self, *, repo_path: str = "") -> int:
        """Delete matching repository entries, or the whole cache when no path is given."""
        with self._write() as db:
            if repo_path:
                return db.execute("DELETE FROM verify_cache WHERE repo_path = ?", (repo_path,)).rowcount
            return db.execute("DELETE FROM verify_cache").rowcount

    def prune_expired_verify_cache(self, *, now: float | None = None) -> int:
        now = time.time() if now is None else now
        with self._write() as db:
            return db.execute("DELETE FROM verify_cache WHERE expires_at <= ?", (now,)).rowcount

    def verify_cache_stats(self) -> dict[str, Any]:
        row = self._one(
            "SELECT COUNT(*) AS count, COUNT(CASE WHEN expires_at > ? THEN 1 END) AS active_count FROM verify_cache",
            (time.time(),),
        )
        assert row is not None
        return {"count": row["count"], "active_count": row["active_count"],
                "expired_count": row["count"] - row["active_count"]}

    def save_verdict(self, verdict: AuditVerdict) -> Path:
        path = self.run_dir(verdict.run_id) / "verdicts" / f"{_path_component(verdict.verdict_id)}.json"
        data = _json(verdict.to_dict())
        with self._artifact_write(verdict.run_id, path, data + "\n") as (db, temporary):
            changed = db.execute("""INSERT INTO verdicts VALUES (?, ?, ?, ?, ?, ?)
                                    ON CONFLICT (verdict_id) DO UPDATE SET subject_sha = excluded.subject_sha,
                                        kind = excluded.kind, path = excluded.path, data = excluded.data
                                    WHERE run_id = excluded.run_id""",
                                 (verdict.verdict_id, verdict.run_id, verdict.subject_sha, verdict.kind,
                                  str(path), data))
            if not changed.rowcount:
                raise LedgerConflictError(f"Verdict ID already belongs to another run: {verdict.verdict_id}")
            os.replace(temporary, path)
        return path

    def get_verdict(self, verdict_id: str) -> AuditVerdict | None:
        row = self._one("SELECT data FROM verdicts WHERE verdict_id = ?", (verdict_id,))
        return AuditVerdict.from_dict(json.loads(row["data"])) if row is not None else None

    def list_verdicts(
        self,
        run_id: str,
        *,
        subject_sha: str | None = None,
        kind: str | None = None,
    ) -> list[AuditVerdict]:
        rows = self._all("""SELECT data FROM verdicts WHERE run_id = ? AND (? IS NULL OR subject_sha = ?)
                            AND (? IS NULL OR kind = ?) ORDER BY rowid""", (run_id, subject_sha, subject_sha, kind, kind))
        return [AuditVerdict.from_dict(json.loads(row["data"])) for row in rows]

    def upsert_runner_health(self, health: RunnerHealth) -> None:
        with self._write() as db:
            db.execute("""INSERT INTO runner_health VALUES (?, ?, ?)
                          ON CONFLICT (runner_id, host_id) DO UPDATE SET data = excluded.data""",
                       (health.runner_id, health.host_id, _json(health.to_dict())))

    def get_runner_health(self, runner_id: str, host_id: str = "local") -> RunnerHealth | None:
        if ":" not in runner_id:
            row = self._one("SELECT data FROM runner_health WHERE runner_id = ? AND host_id = ?", (runner_id, host_id))
            return RunnerHealth(**json.loads(row["data"])) if row is not None else None
        rows = self._all(
            "SELECT data FROM runner_health WHERE lower(runner_id) = lower(?) AND host_id = ? ORDER BY rowid DESC",
            (runner_id, host_id),
        )
        low_rid = runner_id.lower()
        if low_rid.startswith("claude:"):
            base_rid = re.sub(r"\[\d+[km]\]$", "", low_rid)
            seen_raw = {item["data"] for item in rows}
            if base_rid != low_rid:
                # Explicit context suffix requested (e.g. `claude:proxy/opus-x[200k]`):
                # also match unsuffixed `claude:proxy/opus-x`, but NEVER a different suffix like `[1m]`.
                for item in self._all(
                    "SELECT data FROM runner_health WHERE lower(runner_id) = ? AND host_id = ? ORDER BY rowid DESC",
                    (base_rid, host_id),
                ):
                    if item["data"] not in seen_raw:
                        rows.append(item)
                        seen_raw.add(item["data"])
            else:
                # Unsuffixed key requested (e.g. `claude:claude-sonnet-4-6`):
                # also match any suffixed backoff rows like `claude:claude-sonnet-4-6[1m]`.
                escaped_base = base_rid.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                extra = self._all(
                    "SELECT data FROM runner_health WHERE lower(runner_id) LIKE ? ESCAPE '\\' AND host_id = ? ORDER BY rowid DESC",
                    (f"{escaped_base}[%", host_id),
                )
                if extra:
                    for item in extra:
                        try:
                            cand_id = str(json.loads(item["data"]).get("runner_id") or "").lower()
                        except Exception:
                            continue
                        if cand_id.startswith(base_rid + "["):
                            suffix = cand_id[len(base_rid):]
                            if re.fullmatch(r"\[\d+[km]\]", suffix) and item["data"] not in seen_raw:
                                rows.append(item)
                                seen_raw.add(item["data"])
        if not rows:
            return None
        now = time.time()
        parsed = [RunnerHealth(**json.loads(item["data"])) for item in rows]
        exact = next((h for h in parsed if h.runner_id == runner_id), None)
        active_backoff = [
            h for h in parsed
            if h.status != "healthy"
            and ((h.retry_after > 0 and now < h.retry_after) or (h.retry_after <= 0 and h.status == "blocked"))
        ]
        if active_backoff:
            if exact is not None and exact in active_backoff:
                return exact
            active_backoff.sort(key=lambda h: float(h.checked_at or 0.0), reverse=True)
            return active_backoff[0]
        return exact if exact is not None else parsed[0]

    def list_runner_health(self, host_id: str | None = None) -> list[RunnerHealth]:
        rows = self._all("SELECT data FROM runner_health WHERE (? IS NULL OR host_id = ?) ORDER BY runner_id, host_id",
                         (host_id, host_id))
        return [RunnerHealth(**json.loads(row["data"])) for row in rows]

    def reserve_quota(self, bucket_id: str, attempt_id: str, *, max_concurrent: int = 4) -> bool:
        with self._write() as db:
            existing = db.execute("SELECT 1 FROM quota_leases WHERE bucket_id = ? AND attempt_id = ?",
                                  (bucket_id, attempt_id)).fetchone()
            if existing is not None:
                return True
            db.execute("""INSERT INTO quota_buckets VALUES (?, ?)
                          ON CONFLICT (bucket_id) DO UPDATE SET max_concurrent = excluded.max_concurrent""",
                       (bucket_id, max_concurrent))
            count = db.execute("SELECT count(*) FROM quota_leases WHERE bucket_id = ?", (bucket_id,)).fetchone()[0]
            if count >= max_concurrent:
                return False
            db.execute("INSERT INTO quota_leases VALUES (?, ?)", (bucket_id, attempt_id))
            return True

    def release_quota(self, bucket_id: str, attempt_id: str) -> None:
        with self._write() as db:
            db.execute("DELETE FROM quota_leases WHERE bucket_id = ? AND attempt_id = ?", (bucket_id, attempt_id))

    def get_quota_bucket(self, bucket_id: str) -> QuotaBucket:
        row = self._one("""SELECT max_concurrent, (SELECT count(*) FROM quota_leases WHERE bucket_id = ?) AS in_flight
                           FROM quota_buckets WHERE bucket_id = ?""", (bucket_id, bucket_id))
        return QuotaBucket(bucket_id, **dict(row)) if row is not None else QuotaBucket(bucket_id)

    def ack_event(self, run_id: str, event_id: str, actor: str) -> None:
        with self._write() as db:
            existing = db.execute("SELECT 1 FROM events WHERE run_id = ? AND event_id = ?", (run_id, event_id)).fetchone()
            if existing is None:
                raise LedgerError(f"Unknown event: {run_id}/{event_id}")
            db.execute("INSERT INTO event_acks VALUES (?, ?, ?, ?) ON CONFLICT (run_id, event_id, actor) DO NOTHING",
                       (run_id, event_id, actor, utc_now_iso()))

    def is_event_acked(self, run_id: str, event_id: str, actor: str) -> bool:
        return self._one("SELECT 1 FROM event_acks WHERE run_id = ? AND event_id = ? AND actor = ?",
                         (run_id, event_id, actor)) is not None

    def record_runner_telemetry(
        self,
        *,
        runner_id: str,
        ok: bool,
        cli: str = "",
        model_id: str = "",
        model_family: str = "unknown",
        formation: str = "",
        role: str = "worker",
        host_id: str = "local",
        verify_passed: bool | None = None,
        failure_domain: str = "",
        duration_secs: float = 0.0,
        recorded_at: float | None = None,
        policy: str = "",
        dialect: str = "",
        scope_id: str = "",
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        cache_read_tokens: int | None = None,
        cache_write_tokens: int | None = None,
        cost_usd_micros: int | None = None,
        usage_source: str | None = None,
        run_id: str | None = None,
    ) -> int:
        cli_name = canonical_cli_name(posixpath.basename(str(cli or "").strip().replace("\\", "/")))
        if cli_name.endswith("-wrapper"):
            wrapped_cli = canonical_cli_name(cli_name.removesuffix("-wrapper"))
            if wrapped_cli in BUILTIN_EXECUTOR_MANIFESTS:
                cli_name = wrapped_cli
        ts = time.time() if recorded_at is None else float(recorded_at)
        vp = None if verify_passed is None else (1 if verify_passed else 0)
        with self._write() as db:
            _ensure_runner_telemetry_columns(db)
            cur = db.execute(
                """INSERT INTO runner_telemetry
                   (runner_id, cli, model_id, model_family, formation, role, host_id,
                    policy, dialect, scope_id,
                    ok, verify_passed, failure_domain, duration_secs, recorded_at,
                    input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
                    cost_usd_micros, usage_source, run_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    str(runner_id), cli_name, str(model_id), str(model_family or "unknown"),
                    str(formation), str(role), str(host_id or "local"),
                    str(policy or ""), str(dialect or ""), str(scope_id or ""),
                    1 if ok else 0, vp, str(failure_domain), max(0.0, float(duration_secs)), ts,
                    _optional_int(input_tokens), _optional_int(output_tokens),
                    _optional_int(cache_read_tokens), _optional_int(cache_write_tokens),
                    _optional_int(cost_usd_micros),
                    None if usage_source is None else str(usage_source),
                    None if run_id is None else str(run_id),
                ),
            )
            return int(cur.lastrowid or 0)

    def summarize_runner_telemetry(
        self,
        *,
        window_secs: float = 604800.0,
        group_by: str = "runner",
        now: float | None = None,
        max_samples_per_key: int = 50,
    ) -> dict[str, RunnerTelemetryStats]:
        """Compute exponentially decayed reliability stats grouped by runner, model, family, or slot+model."""
        current = time.time() if now is None else float(now)
        cutoff = current - max(0.0, float(window_secs))
        group = (group_by or "runner").strip().lower().replace("-", "_")
        rows = self._all(
            """SELECT runner_id, cli, model_id, model_family, ok, verify_passed,
                      failure_domain, duration_secs, recorded_at,
                      input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
                      cost_usd_micros, usage_source
               FROM runner_telemetry
               WHERE recorded_at >= ?
               ORDER BY recorded_at DESC, id DESC""",
            (cutoff,),
        )
        grouped: dict[str, list[sqlite3.Row]] = {}
        for row in rows:
            if group == "model":
                if not row["model_id"]:
                    continue
                key = f"{row['cli']}:{row['model_id']}" if row["cli"] else str(row["model_id"])
            elif group == "family":
                key = str(row["model_family"] or "unknown")
            elif group == "slot_model":
                model_id = str(row["model_id"] or "").strip()
                if not model_id:
                    continue
                key = f"{row['runner_id']}|{row['cli']}:{model_id}"
            else:
                key = str(row["runner_id"])
            bucket = grouped.setdefault(key, [])
            if len(bucket) < max_samples_per_key:
                bucket.append(row)

        stats: dict[str, RunnerTelemetryStats] = {}
        prior_alpha = 2.0
        prior_mean = 0.75
        half_life_days = 3.5
        for key, items in grouped.items():
            total = len(items)
            ok_count = 0
            verify_total = 0
            verify_pass_count = 0
            dur_sum = 0.0
            dur_count = 0
            w_sum = 0.0
            wy_sum = 0.0
            domain_counts: dict[str, int] = {}
            recent_failures = 0
            token_sums = {
                "input_tokens": 0,
                "output_tokens": 0,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "cost_usd_micros": 0,
            }
            parsed_usage_samples = 0
            for idx, row in enumerate(items):
                ok = bool(row["ok"])
                vp = row["verify_passed"]
                if ok:
                    ok_count += 1
                if vp is not None:
                    verify_total += 1
                    if vp:
                        verify_pass_count += 1
                dur_val = float(row["duration_secs"] or 0.0)
                if dur_val > 0.0:
                    dur_sum += dur_val
                    dur_count += 1
                age_days = max(0.0, (current - float(row["recorded_at"])) / 86400.0)
                weight = 0.5 ** (age_days / half_life_days)
                outcome = 1.0 if (ok and vp != 0) else (0.5 if ok else 0.0)
                w_sum += weight
                wy_sum += weight * outcome
                if idx < 5 and not ok:
                    recent_failures += 1
                dom = str(row["failure_domain"] or "").strip()
                if dom:
                    domain_counts[dom] = domain_counts.get(dom, 0) + 1
                if str(row["usage_source"] or "") in PARSED_USAGE_SOURCES:
                    parsed_usage_samples += 1
                    for name in token_sums:
                        value = row[name]
                        if value is not None:
                            token_sums[name] += int(value)
            reliability = (prior_alpha * prior_mean + wy_sum) / (prior_alpha + w_sum)
            degraded = total >= 5 and reliability < 0.45 and recent_failures >= 3
            top_domain = max(domain_counts.items(), key=lambda kv: (kv[1], kv[0]))[0] if domain_counts else ""
            latest = items[0]
            stats[key] = RunnerTelemetryStats(
                key=key,
                cli=str(latest["cli"] or ""),
                model_id=str(latest["model_id"] or ""),
                model_family=str(latest["model_family"] or "unknown"),
                total=total,
                ok_count=ok_count,
                verify_total=verify_total,
                verify_pass_count=verify_pass_count,
                recent_failures=recent_failures,
                avg_duration_secs=round(dur_sum / dur_count, 2) if dur_count else 0.0,
                reliability=round(reliability, 4),
                degraded=degraded,
                top_failure_domain=top_domain,
                last_recorded_at=float(latest["recorded_at"]),
                input_tokens=token_sums["input_tokens"],
                output_tokens=token_sums["output_tokens"],
                cache_read_tokens=token_sums["cache_read_tokens"],
                cache_write_tokens=token_sums["cache_write_tokens"],
                cost_usd_micros=token_sums["cost_usd_micros"],
                parsed_usage_samples=parsed_usage_samples,
            )
        return stats

    def sum_run_cost_usd(self, run_id: str) -> float | None:
        """Sum CLI-reported dollars for one run. Absent or missing samples do not count."""
        row = self._one(
            """SELECT COUNT(cost_usd_micros) AS samples, COALESCE(SUM(cost_usd_micros), 0) AS micros
               FROM runner_telemetry
               WHERE run_id = ? AND usage_source IN ('cli_json', 'cli_text') AND cost_usd_micros IS NOT NULL""",
            (str(run_id),),
        )
        if row is None or int(row["samples"] or 0) == 0:
            return None
        return int(row["micros"]) / 1_000_000

    def upsert_incident(self, record: dict[str, Any]) -> dict[str, Any]:
        """Insert or increment a deduplicated (fingerprint, runner_id, host_id, model_id) incident."""
        now = utc_now_iso()
        fingerprint = str(record["fingerprint"])
        category = str(record["category"])
        failure_domain = str(record.get("failure_domain", ""))
        runner_id = str(record.get("runner_id", ""))
        binary = str(record.get("binary", ""))
        model_id = str(record.get("model_id", ""))
        host_id = str(record.get("host_id", "local") or "local")
        cli_version = str(record.get("cli_version", ""))
        run_id = str(record.get("run_id", ""))
        formation = str(record.get("formation", ""))
        excerpt = str(record.get("excerpt_redacted", ""))[:500]
        hint = str(record.get("resolution_hint", ""))
        incident_id = str(record.get("incident_id") or new_id("inc"))
        with self._write() as db:
            db.execute(
                """INSERT INTO incidents
                   (incident_id, fingerprint, category, failure_domain, runner_id, binary, model_id, host_id,
                    cli_version, run_id, formation, excerpt_redacted, count,
                    first_seen_at, last_seen_at, status, resolution_hint)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, 'open', ?)
                   ON CONFLICT (fingerprint, runner_id, host_id, model_id) DO UPDATE SET
                       category = excluded.category,
                       failure_domain = CASE WHEN excluded.failure_domain != '' THEN excluded.failure_domain ELSE incidents.failure_domain END,
                       binary = CASE WHEN excluded.binary != '' THEN excluded.binary ELSE incidents.binary END,
                       cli_version = CASE WHEN excluded.cli_version != '' THEN excluded.cli_version ELSE incidents.cli_version END,
                       run_id = CASE WHEN excluded.run_id != '' THEN excluded.run_id ELSE incidents.run_id END,
                       formation = CASE WHEN excluded.formation != '' THEN excluded.formation ELSE incidents.formation END,
                       excerpt_redacted = excluded.excerpt_redacted,
                       count = incidents.count + 1,
                       last_seen_at = excluded.last_seen_at,
                       status = CASE WHEN incidents.status = 'ignored' THEN 'ignored' ELSE 'open' END,
                       resolution_hint = CASE WHEN excluded.resolution_hint != '' THEN excluded.resolution_hint ELSE incidents.resolution_hint END""",
                (
                    incident_id, fingerprint, category, failure_domain, runner_id, binary, model_id, host_id,
                    cli_version, run_id, formation, excerpt, now, now, hint,
                ),
            )
            row = db.execute(
                "SELECT * FROM incidents WHERE fingerprint = ? AND runner_id = ? AND host_id = ? AND model_id = ?",
                (fingerprint, runner_id, host_id, model_id),
            ).fetchone()
            return dict(row)

    def list_incidents(self, *, status: str | None = "open", limit: int = 100) -> list[dict[str, Any]]:
        if status is None:
            rows = self._all(
                "SELECT * FROM incidents ORDER BY last_seen_at DESC, count DESC LIMIT ?",
                (max(1, int(limit)),),
            )
        else:
            rows = self._all(
                "SELECT * FROM incidents WHERE status = ? ORDER BY last_seen_at DESC, count DESC LIMIT ?",
                (status, max(1, int(limit))),
            )
        return [dict(row) for row in rows]

    def get_incident(self, incident_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM incidents WHERE incident_id = ?", (incident_id,))
        return dict(row) if row is not None else None

    def update_incident_status(self, incident_id: str, status: str) -> bool:
        with self._write() as db:
            cur = db.execute("UPDATE incidents SET status = ? WHERE incident_id = ?", (status, incident_id))
            return bool(cur.rowcount)

    def resolve_incidents_for_binary(self, binary: str, categories: list[str] | tuple[str, ...]) -> int:
        if not binary or not categories:
            return 0
        placeholders = ", ".join("?" for _ in categories)
        with self._write() as db:
            cur = db.execute(
                f"UPDATE incidents SET status = 'resolved' WHERE status = 'open' AND binary = ? AND category IN ({placeholders})",
                (binary, *categories),
            )
            return int(cur.rowcount or 0)

    def upsert_delivery(self, record: DeliveryResult | dict[str, Any]) -> dict[str, Any]:
        """Persist or update an idempotent delivery state-machine record."""
        data = record.to_dict() if isinstance(record, DeliveryResult) else dict(record)
        now = utc_now_iso()
        delivery_id = str(data.get("delivery_id") or new_id("dlv"))
        data["delivery_id"] = delivery_id
        data.setdefault("created_at", now)
        data["updated_at"] = now
        run_id = str(data.get("run_id") or "")
        repo_path = str(data.get("repo_path") or "")
        subject_sha = str(data.get("subject_sha") or "")
        status = str(data.get("status") or "pending")
        target = str(data.get("target") or "")
        pr_url = str(data.get("pr_url") or "")
        encoded = json.dumps(data, ensure_ascii=False, sort_keys=True)
        with self._write() as db:
            db.execute(
                """INSERT INTO deliveries
                   (delivery_id, run_id, repo_path, subject_sha, status, target, pr_url, data, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT (delivery_id) DO UPDATE SET
                       run_id = excluded.run_id,
                       repo_path = excluded.repo_path,
                       subject_sha = excluded.subject_sha,
                       status = excluded.status,
                       target = excluded.target,
                       pr_url = excluded.pr_url,
                       data = excluded.data,
                       updated_at = excluded.updated_at""",
                (delivery_id, run_id, repo_path, subject_sha, status, target, pr_url, encoded, data["created_at"], now),
            )
        return data

    def get_delivery(self, delivery_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT data FROM deliveries WHERE delivery_id = ?", (delivery_id,))
        return json.loads(row["data"]) if row is not None else None

    def latest_delivery_for_run(self, run_id: str) -> dict[str, Any] | None:
        row = self._one(
            "SELECT data FROM deliveries WHERE run_id = ? ORDER BY updated_at DESC, rowid DESC LIMIT 1",
            (run_id,),
        )
        return json.loads(row["data"]) if row is not None else None

    def list_deliveries(
        self,
        *,
        run_id: str = "",
        status: str = "",
        statuses: list[str] | tuple[str, ...] | set[str] | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if run_id:
            clauses.append("run_id = ?")
            params.append(run_id)
        wanted: list[str] = []
        if status and str(status).strip():
            wanted.extend(s.strip().lower() for s in str(status).split(",") if s.strip())
        if statuses:
            wanted.extend(str(s).strip().lower() for s in statuses if str(s).strip())
        wanted = list(dict.fromkeys(wanted))
        if wanted:
            placeholders = ", ".join("?" for _ in wanted)
            clauses.append(f"LOWER(status) IN ({placeholders})")
            params.extend(wanted)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, int(limit)))
        rows = self._all(
            f"SELECT data FROM deliveries {where} ORDER BY updated_at DESC, rowid DESC LIMIT ?",
            tuple(params),
        )
        return [json.loads(row["data"]) for row in rows]

    @staticmethod
    def _utc_now(now: datetime | None) -> datetime:
        if now is None:
            return datetime.now(timezone.utc)
        if now.tzinfo is None:
            return now.replace(tzinfo=timezone.utc)
        return now.astimezone(timezone.utc)

    @staticmethod
    def _norm_status(value: Any) -> str:
        return str(value or "").strip().lower()

    @staticmethod
    def _load_delivery_payload(raw: Any) -> dict[str, Any] | None:
        if isinstance(raw, dict):
            return dict(raw)
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            return None
        return dict(data) if isinstance(data, dict) else None

    @classmethod
    def _delivery_is_delivered(cls, sql_status: Any, data: dict[str, Any] | None) -> bool:
        if cls._norm_status(sql_status) == "delivered":
            return True
        return bool(data) and cls._norm_status(data.get("status")) == "delivered"

    @staticmethod
    def _parse_iso_utc(raw: str) -> datetime | None:
        text = str(raw or "").strip()
        if not text:
            return None
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    def reap_stale_deliveries(
        self,
        *,
        max_judging_age_secs: int = 900,
        now: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Transition orphaned `judging` deliveries older than `max_judging_age_secs` to `failed`."""
        ref_now = self._utc_now(now)
        now_iso = ref_now.strftime("%Y-%m-%dT%H:%M:%SZ")
        threshold = max(1, int(max_judging_age_secs))
        reaped: list[dict[str, Any]] = []
        with self._write() as db:
            rows = db.execute(
                """SELECT delivery_id, status, data, updated_at FROM deliveries
                   WHERE LOWER(status) = 'judging'
                      OR LOWER(COALESCE(json_extract(data, '$.status'), '')) = 'judging'
                   ORDER BY updated_at ASC"""
            ).fetchall()
            for row in rows:
                data = self._load_delivery_payload(row["data"])
                sql_status = self._norm_status(row["status"])
                json_status = self._norm_status((data or {}).get("status"))
                if self._delivery_is_delivered(row["status"], data):
                    continue
                if sql_status != "judging" and json_status != "judging":
                    continue
                if data is None:
                    data = {"delivery_id": row["delivery_id"]}
                ts = self._parse_iso_utc(str(data.get("updated_at") or row["updated_at"] or ""))
                age_secs = (ref_now - ts).total_seconds() if ts is not None else float(threshold + 1)
                if age_secs < threshold:
                    continue
                previous = json_status or sql_status or "judging"
                data["delivery_id"] = data.get("delivery_id") or row["delivery_id"]
                data["status"] = "failed"
                data["ok"] = False
                data["updated_at"] = now_iso
                data["summary"] = "Release Judge stalled in judging state (auto-reaped after stale timeout)"
                logs = list(data.get("step_logs") or [])
                logs.append({
                    "step": "reap_stale_judging",
                    "previous_status": previous,
                    "stale_age_secs": int(age_secs),
                    "at": now_iso,
                })
                data["step_logs"] = logs
                encoded = json.dumps(data, ensure_ascii=False, sort_keys=True)
                db.execute(
                    "UPDATE deliveries SET status = 'failed', data = ?, updated_at = ? WHERE delivery_id = ?",
                    (encoded, now_iso, row["delivery_id"]),
                )
                reaped.append(data)
        return reaped

    def dismiss_delivery(
        self,
        delivery_id: str,
        *,
        reason: str = "",
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        """Mark a non-delivered delivery record as `cancelled` atomically."""
        ref_now = self._utc_now(now)
        now_iso = ref_now.strftime("%Y-%m-%dT%H:%M:%SZ")
        clean_reason = str(reason or "").strip()
        with self._write() as db:
            row = db.execute(
                "SELECT status, data, updated_at FROM deliveries WHERE delivery_id = ?",
                (delivery_id,),
            ).fetchone()
            if row is None:
                return None
            data = self._load_delivery_payload(row["data"])
            if self._delivery_is_delivered(row["status"], data):
                raise ValueError(f"Delivery {delivery_id} is already delivered and cannot be dismissed")
            sql_status = self._norm_status(row["status"])
            json_status = self._norm_status((data or {}).get("status"))
            if data is None:
                data = {"delivery_id": delivery_id}
            if sql_status == "cancelled" and json_status == "cancelled":
                data.setdefault("delivery_id", delivery_id)
                data["status"] = "cancelled"
                data["ok"] = False
                return data
            prev_status = json_status or sql_status
            data["delivery_id"] = data.get("delivery_id") or delivery_id
            data["status"] = "cancelled"
            data["ok"] = False
            data["updated_at"] = now_iso
            old_summary = str(data.get("summary") or "").strip()
            if clean_reason:
                data["summary"] = f"Dismissed: {clean_reason}" + (f" (was: {old_summary})" if old_summary else "")
            elif old_summary:
                data["summary"] = f"Dismissed (was: {old_summary})"
            else:
                data["summary"] = "Dismissed"
            logs = list(data.get("step_logs") or [])
            logs.append({
                "step": "dismissed",
                "previous_status": prev_status,
                "reason": clean_reason,
                "at": now_iso,
            })
            data["step_logs"] = logs
            encoded = json.dumps(data, ensure_ascii=False, sort_keys=True)
            db.execute(
                "UPDATE deliveries SET status = 'cancelled', data = ?, updated_at = ? WHERE delivery_id = ?",
                (encoded, now_iso, delivery_id),
            )
            return data

    def dismiss_stale_deliveries(
        self,
        *,
        statuses: tuple[str, ...] | list[str] = ("needs_human", "judging", "pending", "needs_fix"),
        older_than_secs: int | float = 0,
        reason: str = "",
        now: datetime | None = None,
        dry_run: bool = False,
    ) -> list[dict[str, Any]]:
        """Batch-dismiss non-delivered records matching status and minimum age."""
        ref_now = self._utc_now(now)
        allowed = [
            self._norm_status(s) for s in statuses
            if self._norm_status(s) and self._norm_status(s) != "delivered"
        ]
        allowed = list(dict.fromkeys(allowed))
        if not allowed:
            return []
        min_age = max(0.0, float(older_than_secs))
        placeholders = ", ".join("?" for _ in allowed)
        rows = self._all(
            f"""SELECT delivery_id, status, data, created_at, updated_at FROM deliveries
                WHERE LOWER(status) IN ({placeholders})
                   OR LOWER(COALESCE(json_extract(data, '$.status'), '')) IN ({placeholders})
                ORDER BY updated_at DESC, rowid DESC""",
            tuple(allowed) + tuple(allowed),
        )
        matched: list[dict[str, Any]] = []
        for row in rows:
            data = self._load_delivery_payload(row["data"])
            if self._delivery_is_delivered(row["status"], data):
                continue
            sql_status = self._norm_status(row["status"])
            json_status = self._norm_status((data or {}).get("status"))
            if sql_status not in allowed and json_status not in allowed:
                continue
            rec = dict(data) if data is not None else {
                "delivery_id": row["delivery_id"],
                "status": sql_status,
                "updated_at": row["updated_at"],
                "created_at": row["created_at"],
            }
            rec.setdefault("delivery_id", row["delivery_id"])
            if min_age > 0:
                ts = self._parse_iso_utc(str(
                    rec.get("updated_at") or rec.get("created_at") or row["updated_at"] or row["created_at"] or ""
                ))
                age = (ref_now - ts).total_seconds() if ts is not None else min_age
                if age < min_age:
                    continue
            matched.append(rec)
        if dry_run:
            return matched
        out: list[dict[str, Any]] = []
        for rec in matched:
            delivery_id = str(rec.get("delivery_id") or "")
            if not delivery_id:
                continue
            try:
                updated = self.dismiss_delivery(delivery_id, reason=reason, now=ref_now)
            except ValueError:
                continue
            if updated is not None:
                out.append(updated)
        return out
