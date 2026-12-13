"""Read CLI cache projections and record drift after a task or run."""

from __future__ import annotations

from collections import defaultdict, deque
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import threading
from typing import Any, Callable, Iterator, Mapping, Sequence
import uuid

from .contracts import utc_now_iso
from .executor_manifest import canonical_cli_name
from .model_stack import (
    _CLAUDE_ALIAS_ENV_KEYS,
    _CLAUDE_EXTRA_ENV_KEYS,
    _CLAUDE_JSONL_TAIL_BYTES,
    _atomic_write_json,
    _normalize_str_tuple,
    _parse_context_value,
)


_CLI_HOMES = {
    "codex": ("CODEX_HOME", ".codex"),
    "grok": ("GROK_HOME", ".grok"),
    "cursor-agent": ("CURSOR_CONFIG_DIR", ".cursor"),
    "claude": ("CLAUDE_CONFIG_DIR", ".claude"),
    "omp": ("HOME", ".omp"),
}
_MODEL_ID = re.compile(r"[\w][\w./:@\[\]=,+-]{0,255}\Z", re.ASCII)
_SIGNAL_KINDS = {
    "model_served", "flag_deprecation", "dialect_banner", "retirement_notice",
    "model_missing", "quota_signal", "schema_change",
}
_INFLIGHT: set[tuple[str, ...]] = set()
_INFLIGHT_LOCK = threading.Lock()


def adapt_dir(hflow_home: Path | None = None) -> Path:
    if hflow_home is not None:
        return Path(hflow_home).expanduser() / "adapt"
    env_home = os.environ.get("HFLOW_HOME", "").strip()
    base = Path(env_home).expanduser() if env_home else (Path.home() / ".herdr" / "hflow")
    return base / "adapt"


def _text(value: Any) -> str:
    return value.strip() if isinstance(value, str) else ""


def _object(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value: Any) -> str:
    return hashlib.sha256(_json(value).encode("utf-8")).hexdigest()


def _model_id(value: Any) -> str:
    model = _text(value)
    return model if _MODEL_ID.fullmatch(model) and "://" not in model else ""


def _normalize_entry(item: Any) -> dict[str, Any]:
    if isinstance(item, str):
        item = {"model_id": item}
    item = _object(item)
    model = _model_id(item.get("model_id") or item.get("slug") or item.get("id") or item.get("model"))
    if not model:
        return {}
    upgrade = item.get("upgrade")
    upgrade_info = _object(upgrade) or _object(item.get("upgrade_info"))
    context = item.get("context_tokens") or item.get("context_window") or item.get("contextWindow")
    if isinstance(context, str) and len(context) > 32:
        context = None
    return {
        "model_id": model,
        "visibility": _text(item.get("visibility")).lower() or "list",
        "context_tokens": _parse_context_value(context),
        "supported_efforts": sorted(_normalize_str_tuple(
            item.get("supported_efforts") or item.get("supported_reasoning_levels")
            or item.get("supportedEfforts"), effort=True,
        )),
        "upgrade_to": _model_id(
            item.get("upgrade_to") or upgrade_info.get("model") or upgrade_info.get("slug") or upgrade
        ),
        "retirement_at": _normalize_retirement(item.get("retirement_at") or upgrade_info.get("retirement_at")),
    }


def _canonical_entries(entries: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    by_value = {}
    for item in entries:
        row = _normalize_entry(item)
        if row:
            by_value[_json(row)] = row
    return [by_value[key] for key in sorted(by_value)]


def compute_semantic_fingerprint(entries: Sequence[Mapping[str, Any]]) -> str:
    """Hash the normalized model fields independent of cache ordering and metadata."""
    return _digest(_canonical_entries(entries))


def _read_json(path: Path) -> Any:
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def _load_object(path: Path) -> dict[str, Any]:
    try:
        data = _read_json(path)
    except (OSError, ValueError, RecursionError):
        return {}
    return data if isinstance(data, dict) else {}


def _source_home(cli: str, env: Mapping[str, str]) -> Path:
    home = Path(env.get("HOME") or Path.home()).expanduser()
    override_key, default = _CLI_HOMES[cli]
    override = _text(env.get(override_key)) if cli != "omp" else ""
    if override.startswith("~/"):
        return home / override[2:]
    return Path(override).expanduser() if override else home / default


def _adapt_location(hflow_home: Path | None, env: Mapping[str, str] | None) -> Path:
    if hflow_home is None and env is not None:
        override = _text(env.get("HFLOW_HOME"))
        hflow_home = Path(override) if override else None
    return adapt_dir(hflow_home)


def _is_unconfirmed(payload: Any) -> bool:
    row = _object(payload)
    statuses = {
        "anonymous", "auth_required", "fallback", "logged_out", "not_logged_in", "partial", "snapshot_unconfirmed",
        "unauthenticated", "unauthorized", "unconfirmed", "incomplete",
    }
    for metadata in (row, _object(row.get("auth"))):
        if (
            any(metadata.get(key) is False for key in ("authenticated", "isAuthenticated", "authoritative", "complete", "ok"))
            or any(metadata.get(key) is True for key in ("fallback", "is_fallback", "snapshot_unconfirmed"))
            or any(_text(metadata.get(key)).lower().replace("-", "_") in statuses
                   for key in ("auth_status", "authStatus", "status", "source"))
        ):
            return True
    return False


def _catalog_entries(payload: Any) -> list[dict[str, Any]]:
    rows = payload if isinstance(payload, list) else _object(payload).get("models")
    if not isinstance(rows, list) or not rows:
        raise ValueError("missing model rows")
    entries = [_normalize_entry(row) for row in rows]
    if not all(entries) or any(_is_unconfirmed(row) for row in rows):
        raise ValueError("unconfirmed model rows")
    return entries


def _cursor_entries(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, Mapping):
        raise ValueError("invalid Cursor config")
    rows: list[Any] = []
    for key in ("models", "availableModels", "available_models"):
        if key in payload:
            values = payload[key]
            if not isinstance(values, list):
                raise ValueError("invalid Cursor models")
            rows.extend(values)
    for key in ("model", "selectedModel", "defaultModel", "selected_model", "default_model"):
        if key in payload and payload[key] not in (None, ""):
            rows.append(payload[key])
    return _catalog_entries(rows)


def _claude_tail_models(projects: Path) -> list[str]:
    newest = max(
        ((path.stat().st_mtime_ns, path) for path in projects.rglob("*.jsonl") if path.is_file()),
        default=None,
    )
    if newest is None:
        raise ValueError("missing Claude session")
    with newest[1].open("rb") as stream:
        size = stream.seek(0, os.SEEK_END)
        start = max(0, size - _CLAUDE_JSONL_TAIL_BYTES)
        if start:
            stream.seek(start - 1)
            if stream.read(1) != b"\n":
                stream.readline(_CLAUDE_JSONL_TAIL_BYTES)
        else:
            stream.seek(0)
        lines = stream.read(_CLAUDE_JSONL_TAIL_BYTES).splitlines()
    models = []
    for line in lines:
        if not line.strip():
            raise ValueError("empty Claude session record")
        row = json.loads(line)
        if not isinstance(row, dict) or _is_unconfirmed(row):
            raise ValueError("unconfirmed Claude session")
        if row.get("type") in (None, "assistant"):
            model = _model_id(_object(row.get("message")).get("model"))
            if model:
                models.append(model)
    if not models:
        raise ValueError("missing Claude session models")
    return models


def _claude_entries(home: Path) -> list[dict[str, Any]]:
    settings = _read_json(home / "settings.json")
    stats = _read_json(home / "stats-cache.json")
    if any(not isinstance(item, dict) or _is_unconfirmed(item) for item in (settings, stats)):
        raise ValueError("unconfirmed Claude settings or stats")
    setting_env = _object(settings.get("env"))
    env_keys = ("ANTHROPIC_MODEL", *_CLAUDE_ALIAS_ENV_KEYS.values(), *_CLAUDE_EXTRA_ENV_KEYS)
    rows: list[Any] = [settings.get("model"), *(setting_env.get(key) for key in env_keys)]
    model_usage = stats.get("modelUsage", {})
    daily_usage = stats.get("dailyModelTokens", [])
    exported_models = stats.get("models", [])
    if not isinstance(model_usage, dict) or not isinstance(daily_usage, list) or not isinstance(exported_models, list):
        raise ValueError("invalid Claude model stats")
    rows.extend(model_usage)
    for item in daily_usage:
        daily_models = _object(item).get("tokensByModel")
        if not isinstance(daily_models, dict):
            raise ValueError("invalid daily Claude model stats")
        rows.extend(daily_models)
    rows.extend(exported_models)
    rows.extend(_claude_tail_models(home / "projects"))
    return _catalog_entries([row for row in rows if row is not None and row != ""])


def _ensure_directory(directory: Path) -> None:
    if directory.is_symlink():
        raise OSError("adapt directory is a symlink")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)


def _file_stamp(path: Path) -> tuple[int, int, int, int, int] | None:
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _omp_watermarks(source: Path, directory: Path) -> list[dict[str, Any]]:
    """Copy the DB and its WAL to keep SQLite sidecar activity inside adapt."""
    wal = source.with_name(source.name + "-wal")
    paths = (source, wal)
    stamps = tuple(_file_stamp(path) for path in paths)
    if stamps[0] is None:
        raise ValueError("missing OMP models DB")
    _ensure_directory(directory)
    with tempfile.TemporaryDirectory(dir=directory, prefix=".omp-") as temporary:
        root = Path(temporary).absolute()
        for path, stamp in zip(paths, stamps):
            if stamp is not None:
                shutil.copyfile(path, root / path.name)
        if stamps != tuple(_file_stamp(path) for path in paths):
            raise ValueError("OMP models DB changed while being sampled")
        uri = (root / source.name).as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as conn:
            rows = conn.execute("SELECT provider_id, authoritative, models_hash FROM model_cache").fetchall()

    watermarks = []
    for provider, authoritative, models_hash in rows:
        if isinstance(models_hash, bytes):
            models_hash = models_hash.hex()
        if not _text(provider) or not _text(models_hash) or authoritative != 1:
            raise ValueError("unconfirmed OMP provider")
        watermarks.append({"provider_id": provider, "authoritative": True, "models_hash": models_hash})
    if not watermarks:
        raise ValueError("empty OMP model cache")
    return sorted(watermarks, key=_json)


def collect_cli_fingerprint(
    cli: str,
    *,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Read model metadata from local caches without invoking a CLI."""
    src_env = os.environ if env is None else env
    name = canonical_cli_name(cli)
    result: dict[str, Any] = {
        "cli": cli, "status": "snapshot_unconfirmed", "fingerprint": "", "complete": False,
    }
    if name not in _CLI_HOMES:
        return {**result, "reason": "unsupported_cli"}

    home = _source_home(name, src_env)
    result["scope_id"] = _digest([name, os.path.realpath(home)])
    try:
        if name == "omp":
            watermarks = _omp_watermarks(home / "agent" / "models.db", _adapt_location(None, src_env))
            return {**result, "status": "confirmed", "fingerprint": _digest(watermarks)}
        if name == "claude":
            entries = _claude_entries(home)
        else:
            filename = "cli-config.json" if name == "cursor-agent" else "models_cache.json"
            payload = _read_json(home / filename)
            if _is_unconfirmed(payload):
                raise ValueError("unconfirmed models cache")
            entries = _cursor_entries(payload) if name == "cursor-agent" else _catalog_entries(payload)
    except (OSError, ValueError, OverflowError, RecursionError, sqlite3.Error):
        return {**result, "reason": "unavailable_or_unconfirmed_cache"}

    return {
        **result,
        "status": "confirmed",
        "complete": name in {"codex", "grok"},
        "fingerprint": compute_semantic_fingerprint(entries),
        "entries": _canonical_entries(entries),
    }


@contextmanager
def _locked_adapt(directory: Path) -> Iterator[None]:
    _ensure_directory(directory)
    fd = os.open(directory / ".lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _redact(value: Any) -> str:
    from .selftest import redact_incident_text

    text = re.sub(r"https?://[^\s<>]+", "<REDACTED_URL>", _text(value), flags=re.IGNORECASE)
    return redact_incident_text(text.encode("utf-8", errors="replace").decode("utf-8"))


def _redact_model(value: str) -> str:
    from .selftest import _PUBLIC_MODEL_PROVIDERS

    provider, separator, model = _redact(value).partition("/")
    if separator and provider.lower() not in _PUBLIC_MODEL_PROVIDERS and provider != "<GATEWAY>":
        return f"<GATEWAY>/{model}"
    return provider + separator + model


def _retirement(value: Any) -> datetime | None:
    raw = _text(value)
    if not raw:
        return None
    try:
        date = datetime.fromisoformat(raw[:-1] + "+00:00" if raw.endswith("Z") else raw)
    except ValueError:
        return None
    return date if date.tzinfo else date.replace(tzinfo=timezone.utc)


def _normalize_retirement(value: Any) -> str:
    date = _retirement(value)
    if date is None:
        return ""
    try:
        return date.astimezone(timezone.utc).isoformat()
    except (OverflowError, ValueError):
        return ""


def _inventory(entries: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    by_model = defaultdict(list)
    for row in _canonical_entries(entries):
        by_model[row["model_id"]].append(row)
    result = {}
    for model, rows in by_model.items():
        retirement = min(
            (date for row in rows if (date := _retirement(row["retirement_at"])) is not None),
            default=None,
        )
        result[_digest(model)] = {
            "model_id": _redact_model(model),
            "fingerprint": _digest(rows),
            "retirement_at": retirement.isoformat() if retirement else "",
        }
    return result


def _snapshot_changes(
    snapshot: Mapping[str, Any],
    previous: Mapping[str, Any],
    pending: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
    old_models = _object(previous.get("models"))
    models = _inventory(snapshot.get("entries", ()))
    fingerprint = snapshot["fingerprint"]
    changed = fingerprint != previous.get("fingerprint")
    events: list[dict[str, Any]] = []
    missing: dict[str, Any] = {}
    if changed and "entries" not in snapshot and previous:
        events.append({"kind": "watermark_changed", "status": "candidate"})
    now = datetime.now(timezone.utc)

    for key, model in models.items():
        old = _object(old_models.get(key))
        if not old:
            events.append({"kind": "model_added", "model_id": model["model_id"], "status": "candidate"})
        elif model["fingerprint"] != old.get("fingerprint"):
            events.append({"kind": "model_changed", "model_id": model["model_id"], "status": "candidate"})

    for key in sorted(old_models.keys() - models.keys()):
        model = _object(old_models[key])
        if not snapshot.get("complete"):
            models[key] = dict(model)
        elif model:
            date = _retirement(model.get("retirement_at"))
            expired = date is not None and date <= now
            if expired or key in pending:
                events.append({
                    "kind": "model_removed", "model_id": _text(model.get("model_id")), "status": "confirmed",
                    "reason": "retirement_at" if expired else "consecutive_absence",
                })
            else:
                missing[key] = True
                models[key] = dict(model)

    return {"fingerprint": fingerprint, "models": models}, missing, events


_MODEL_FIELDS = ("requested_model", "client_reported_model", "provider_reported_model")


def _observation_rows(observations: Sequence[Any]) -> Iterator[Mapping[str, Any]]:
    # Pair separate init/assistant envelopes without pairing different attempts or model changes.
    routes: dict[tuple[str, ...], tuple[dict[str, Any], set[str]]] = {}
    groups: list[tuple[dict[str, Any], set[str]]] = []
    for observation in observations:
        if not isinstance(observation, Mapping) and callable(getattr(observation, "to_dict", None)):
            observation = observation.to_dict()
        row = _object(observation)
        if row.get("signal_kind") != "model_served":
            yield row
            continue
        context = (
            canonical_cli_name(_text(row.get("cli"))), _text(row.get("slot")),
            _text(row.get("attempt_id")) or _text(row.get("scope_id")) or _text(row.get("run_id")),
        )
        group = routes.get(context)
        models = {key: _model_id(row.get(key)) for key in _MODEL_FIELDS[:2]}
        specified = {key: value for key, value in models.items() if value}
        if group is None or any(group[0].get(key) not in (None, "", value) for key, value in specified.items()):
            carried = group[0].get("requested_model", "") if group else ""
            group = ({"signal_kind": "model_served", "slot": row.get("slot"), "source": row.get("source"),
                      "requested_model": carried}, set())
            routes[context] = group
            groups.append(group)
        group[0].update(specified)
        provider = _model_id(row.get("provider_reported_model"))
        if provider:
            group[1].add(provider)
    for metadata, providers in groups:
        for provider in sorted(providers or {""}):
            yield {**metadata, "provider_reported_model": provider}


def _observed_drift(observations: Sequence[Any], seen: set[str], slot: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for row in _observation_rows(observations):
        kind = _text(row.get("signal_kind"))
        source = _text(row.get("source"))
        if kind not in _SIGNAL_KINDS or source not in {"jsonl", "stderr", "screen"}:
            continue
        models = {key: _model_id(row.get(key)) for key in _MODEL_FIELDS}
        if kind == "model_served" and len(set(models.values()) - {""}) < 2:
            continue
        diagnostic = _redact(row.get("detail"))
        flags = sorted(set(re.findall(r"(?<!\w)--[a-z][a-z0-9-]{0,47}\b", diagnostic, re.IGNORECASE)))
        detail = "Grok Build" if kind == "dialect_banner" and "grok build" in diagnostic.lower() else ""
        fields = {
            "detail": detail,
            "flags": flags if kind in {"flag_deprecation", "schema_change"} else [],
            "normalized_error": kind,
            **{key: _redact_model(value) for key, value in models.items() if value},
        }
        signature = _digest([
            kind, source, _text(row.get("slot")) or slot, models, diagnostic, _redact(row.get("normalized_error")),
        ])
        if signature in seen:
            continue
        seen.add(signature)
        events.append({
            "kind": kind, "signal_kind": kind, "source": source, "status": "candidate",
            **{key: value for key, value in fields.items() if value},
        })
    return events


def _event_rows(lines: Iterator[bytes]) -> Iterator[dict[str, Any]]:
    for line in lines:
        try:
            event = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if isinstance(event, dict):
            yield event


def _append_events(path: Path, events: Sequence[Mapping[str, Any]], *, recover: bool) -> None:
    fd = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a+b") as stream:
        if recover:
            stream.seek(0)
            saved = {row.get("event_id") for row in _event_rows(stream) if isinstance(row.get("event_id"), str)}
            events = [event for event in events if event.get("event_id") not in saved]
        if not events:
            return
        if stream.seek(0, os.SEEK_END):
            stream.seek(-1, os.SEEK_END)
            if stream.read(1) != b"\n":
                stream.write(b"\n")
        for event in events:
            stream.write((_json(event) + "\n").encode("utf-8"))
        stream.flush()
        os.fsync(stream.fileno())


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
    directory = _adapt_location(hflow_home, env)
    src_env = {**(os.environ if env is None else env), "HFLOW_HOME": str(directory.parent)}
    path = directory / "fingerprints.json"
    events_path = directory / "events.jsonl"

    snapshot = collect_cli_fingerprint(cli, env=src_env)
    scope = _text(snapshot.get("scope_id")) or _digest(canonical_cli_name(cli))
    confirmed = snapshot.get("status") == "confirmed" and bool(snapshot.get("fingerprint"))
    result = {
        "cli": cli, "slot": slot, "attempt_id": attempt_id, "run_id": run_id, "scope_id": scope,
        "status": snapshot["status"], "fingerprint": snapshot["fingerprint"], "changed": False, "events": [],
    }
    # Skip creating adapt/ or lock files when there is nothing confirmed or observed to persist.
    if not confirmed and not observations and not path.is_file():
        return result

    with _locked_adapt(directory):
        store = _load_object(path)
        # Replay a durable event batch if a prior check stopped between the two files.
        if isinstance(store.get("outbox"), list):
            _append_events(
                events_path,
                [event for event in store.pop("outbox")
                 if isinstance(event, dict) and isinstance(event.get("event_id"), str)],
                recover=True,
            )
            _atomic_write_json(path, store)

        snapshots = dict(_object(store.get("snapshots")))
        pending = dict(_object(store.get("pending_removals")))
        seen = dict(_object(store.get("observations")))
        previous = _object(snapshots.get(scope))
        previous_clues = seen.get(scope)
        clues = {item for item in previous_clues if isinstance(item, str)} if isinstance(previous_clues, list) else set()
        events = _observed_drift(observations, clues, slot)
        if events:
            seen[scope] = sorted(clues)
        if confirmed:
            current, missing, model_events = _snapshot_changes(snapshot, previous, _object(pending.get(scope)))
            snapshots[scope] = current
            if missing:
                pending[scope] = missing
            else:
                pending.pop(scope, None)
            events = model_events + events
            result["changed"] = current["fingerprint"] != previous.get("fingerprint") or bool(model_events)
        common = {
            "cli": _redact(canonical_cli_name(cli)), "slot": _redact(slot), "run_id": _redact(run_id),
            "attempt_id": _redact(attempt_id), "scope_id": scope, "created_at": utc_now_iso(),
        }
        result["events"] = [{**common, **event, "event_id": uuid.uuid4().hex} for event in events]

        state = {"snapshots": snapshots, "pending_removals": pending, "observations": seen}
        if events:
            _atomic_write_json(path, {**state, "outbox": result["events"]})
            _append_events(events_path, result["events"], recover=False)
        if events or (confirmed and state != store):
            _atomic_write_json(path, state)
    return result


def _schedule(scope: tuple[str, ...], work: Callable[[], None]) -> bool:
    with _INFLIGHT_LOCK:
        if scope in _INFLIGHT:
            return False
        _INFLIGHT.add(scope)

    def run() -> None:
        try:
            work()
        finally:
            with _INFLIGHT_LOCK:
                _INFLIGHT.discard(scope)

    try:
        threading.Thread(target=run, name="hflow-adapt", daemon=True).start()
    except RuntimeError:
        with _INFLIGHT_LOCK:
            _INFLIGHT.discard(scope)
        return False
    return True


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
    """Queue one check per observation scope, attempt, or run/CLI/slot fallback."""
    runner = runner_fn or run_post_task_check
    captured = tuple(observations)
    captured_env = dict(os.environ if env is None else env)
    resolved_home = _adapt_location(hflow_home, captured_env).parent
    scopes = {
        value for observation in captured
        if (value := _text(
            observation.get("scope_id") if isinstance(observation, Mapping)
            else getattr(observation, "scope_id", "")
        ))
    }
    scope = (os.path.abspath(resolved_home / "adapt"), "task")
    if len(scopes) == 1:
        scope += (scopes.pop(),)
    elif attempt_id:
        scope += (attempt_id,)
    else:
        scope += (run_id, canonical_cli_name(cli), slot)

    def work() -> None:
        try:
            runner(cli, slot=slot, attempt_id=attempt_id, run_id=run_id, observations=captured,
                   hflow_home=resolved_home, env=captured_env)
        except Exception:
            # A background diagnostic must never interrupt task completion.
            pass

    return _schedule(scope, work)


def schedule_post_run_check(
    run_id: str,
    *,
    clis: Sequence[str] = (),
    hflow_home: Path | None = None,
    env: Mapping[str, str] | None = None,
    runner_fn: Callable[..., dict[str, Any]] | None = None,
) -> bool:
    """Queue one check for the involved executors in a run."""
    targets = tuple(dict.fromkeys(canonical_cli_name(cli) for cli in clis))
    if not targets:
        return False
    captured_env = dict(os.environ if env is None else env)
    resolved_home = _adapt_location(hflow_home, captured_env).parent
    scope = (os.path.abspath(resolved_home / "adapt"), "run", run_id)
    runner = runner_fn or run_post_task_check

    def work() -> None:
        for cli in targets:
            try:
                runner(cli, run_id=run_id, hflow_home=resolved_home, env=captured_env)
            except Exception:
                # Keep sampling the run's other executors if one cache fails.
                continue

    return _schedule(scope, work)


def load_executor_caps(hflow_home: Path | None = None) -> dict[str, Any]:
    return _load_object(adapt_dir(hflow_home) / "caps.json")


def save_executor_caps(caps: Mapping[str, Any], hflow_home: Path | None = None) -> Path:
    directory = adapt_dir(hflow_home)
    with _locked_adapt(directory):
        return _atomic_write_json(directory / "caps.json", dict(caps))


def list_adapt_events(
    *,
    hflow_home: Path | None = None,
    cli: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Return the most recent matching events in chronological order."""
    if limit <= 0:
        return []
    target = canonical_cli_name(cli) if cli is not None else None
    path = adapt_dir(hflow_home) / "events.jsonl"
    try:
        with path.open("rb") as stream:
            recent = deque(
                (event for event in _event_rows(stream)
                 if target is None or canonical_cli_name(_text(event.get("cli"))) == target),
                maxlen=limit,
            )
    except OSError:
        return []
    return list(recent)
