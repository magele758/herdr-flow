"""Read CLI cache projections and record drift after a task or run."""

from __future__ import annotations

import atexit
from collections import defaultdict, deque
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import threading
import time
from typing import Any, Callable, Iterator, Mapping, Sequence
import uuid

from .contracts import utc_now_iso
from .executor_manifest import canonical_cli_name
from .model_stack import (
    _CLAUDE_ALIAS_ENV_KEYS,
    _CLAUDE_EXTRA_ENV_KEYS,
    _CLAUDE_JSONL_TAIL_BYTES,
    _normalize_str_tuple,
    _parse_context_value,
)


_CLI_HOMES = {
    "codex": ("CODEX_HOME", ".codex"),
    "grok": ("GROK_HOME", ".grok"),
    "cursor-agent": ("CURSOR_CONFIG_DIR", ".cursor"),
    "claude": ("CLAUDE_CONFIG_DIR", ".claude"),
    "agy": ("HOME", ".gemini/antigravity-cli"),
    "omp": ("HOME", ".omp"),
}
_OMP_CONFIG_FILES = (
    "models.yml", "models.yaml", "models.json",
    "config.yml", "config.yaml", "config.json",
)
_SECRET_KEY = re.compile(
    r"(?i)^(?:api[_-]?key|base[_-]?url|token|secret|password|authorization|credential|access[_-]?token)$"
)
_CURSOR_PLACEHOLDERS = frozenset({"auto", "default"})
_YAML_BLOCK_MARK = frozenset({"|", ">", "|-", ">-", "|+", ">+"})
_MODEL_ID = re.compile(r"[\w][\w./:@\[\]=,+-]{0,255}\Z", re.ASCII)
_SIGNAL_KINDS = {
    "model_served", "flag_deprecation", "dialect_banner", "retirement_notice",
    "model_missing", "quota_signal", "schema_change",
}


@dataclass
class _Check:
    work: Callable[[], dict[str, Any]]
    cli: str
    scope_id: str
    run_id: str = ""
    attempt_id: str = ""
    slot: str = ""
    observations: Sequence[Any] = ()
    handoff_token: str = ""
    completed: bool = False


_INFLIGHT: dict[tuple[str, str], dict[tuple[str, ...], _Check]] = {}
_INFLIGHT_CHANGED = threading.Condition()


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
    model = _model_id(
        item.get("model_id") or item.get("slug") or item.get("modelId") or item.get("displayModelId")
        or item.get("id") or item.get("model")
    )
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


def _user_home(env: Mapping[str, str]) -> Path:
    raw = env.get("HOME")
    return Path(raw).expanduser() if _text(raw) else Path.home()


def _expand_env_path(value: str, user_home: Path) -> Path:
    text = value.strip()
    if text == "~":
        return user_home
    if text.startswith("~/"):
        return user_home / text[2:]
    return Path(text).expanduser()


def _omp_agent_dir(env: Mapping[str, str]) -> Path:
    """Resolve the OMP agent directory without creating it."""
    user_home = _user_home(env)
    coding = _text(env.get("OMP_CODING_AGENT_DIR"))
    if coding:
        return _expand_env_path(coding, user_home)
    omp_home = _text(env.get("OMP_HOME"))
    root = _expand_env_path(omp_home, user_home) if omp_home else user_home / ".omp"
    return root / "agent"


def _source_home(cli: str, env: Mapping[str, str]) -> Path:
    user_home = _user_home(env)
    if cli == "omp":
        coding = _text(env.get("OMP_CODING_AGENT_DIR"))
        if coding:
            return _expand_env_path(coding, user_home).parent
        omp_home = _text(env.get("OMP_HOME"))
        if omp_home:
            return _expand_env_path(omp_home, user_home)
        return user_home / ".omp"
    override_key, default = _CLI_HOMES[cli]
    override = "" if override_key == "HOME" else _text(env.get(override_key))
    if override.startswith("~/"):
        return user_home / override[2:]
    return Path(override).expanduser() if override else user_home / default


def _cache_scope(cli: str, env: Mapping[str, str]) -> str:
    if cli in _CLI_HOMES:
        return _digest([cli, os.path.realpath(_source_home(cli, env))])
    return _digest(cli)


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


def _drop_cursor_placeholders(entries: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    rows = [dict(row) for row in entries]
    real = [row for row in rows if row.get("model_id", "").casefold() not in _CURSOR_PLACEHOLDERS]
    return real or rows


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
    history = payload.get("modelSelectionHistory")
    if history is not None:
        if not isinstance(history, list):
            raise ValueError("invalid Cursor models")
        for item in history:
            if isinstance(item, str):
                if _model_id(item):
                    rows.append(item)
            elif isinstance(item, Mapping) and not _is_unconfirmed(item) and _normalize_entry(item):
                rows.append(item)
    return _drop_cursor_placeholders(_catalog_entries(rows))


def _grok_entries(payload: Any) -> list[dict[str, Any]]:
    if _is_unconfirmed(payload):
        raise ValueError("unconfirmed models cache")
    if isinstance(payload, list):
        return _catalog_entries(payload)
    if not isinstance(payload, Mapping):
        raise ValueError("invalid grok cache")
    models = payload.get("models")
    if isinstance(models, list):
        return _catalog_entries(models)
    if not isinstance(models, Mapping) or not models:
        raise ValueError("missing model rows")
    rows: list[Any] = []
    for key, value in models.items():
        if not isinstance(value, Mapping) or not value or _is_unconfirmed(value):
            raise ValueError("unconfirmed model rows")
        info = value.get("info")
        if isinstance(info, Mapping):
            if _is_unconfirmed(info):
                raise ValueError("unconfirmed model rows")
            row = dict(info)
        else:
            row = dict(value)
        if not _model_id(row.get("model_id") or row.get("slug") or row.get("modelId") or row.get("id") or row.get("model")):
            row["id"] = key
        efforts = row.get("reasoning_efforts")
        if efforts is not None and "supported_reasoning_levels" not in row and "supported_efforts" not in row:
            row["supported_reasoning_levels"] = efforts
        if row.get("hidden") is True:
            row["visibility"] = "hide"
        rows.append(row)
    return _catalog_entries(rows)


def _newest_claude_session(projects: Path) -> Path:
    newest = max(
        ((path.stat().st_mtime_ns, path) for path in projects.rglob("*.jsonl") if path.is_file()),
        default=None,
    )
    if newest is None:
        raise ValueError("missing Claude session")
    return newest[1]


def _claude_tail_models(session: Path) -> list[str]:
    with session.open("rb") as stream:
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
    saw_json = False
    for line in lines:
        if not line.strip():
            raise ValueError("empty Claude session record")
        row = json.loads(line)
        if not isinstance(row, dict) or _is_unconfirmed(row):
            raise ValueError("unconfirmed Claude session")
        saw_json = True
        if row.get("type") in (None, "assistant"):
            model = _model_id(_object(row.get("message")).get("model"))
            if model:
                models.append(model)
    if not models:
        if saw_json:
            return []
        raise ValueError("missing Claude session models")
    return models


def _claude_entries(home: Path, session: Path) -> list[dict[str, Any]]:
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
    rows.extend(_claude_tail_models(session))
    return _catalog_entries([row for row in rows if row is not None and row != ""])


def _ensure_directory(directory: Path, *, create_home: bool = True) -> None:
    if directory.is_symlink():
        raise OSError("adapt directory is a symlink")
    directory.mkdir(mode=0o700, parents=create_home, exist_ok=True)


def _file_stamp(path: Path) -> tuple[int, int, int, int, int] | None:
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _fingerprint_sources(name: str, home: Path, *, agent: Path | None = None) -> tuple[Path, ...]:
    if name == "omp":
        root = agent if agent is not None else home / "agent"
        database = root / "models.db"
        return (
            database,
            database.with_name(database.name + "-wal"),
            *(root / filename for filename in _OMP_CONFIG_FILES),
        )
    if name == "agy":
        return (home / "settings.json",)
    if name == "claude":
        return home / "settings.json", home / "stats-cache.json", _newest_claude_session(home / "projects")
    filename = "cli-config.json" if name == "cursor-agent" else "models_cache.json"
    return (home / filename,)


def _omp_hash_text(value: Any) -> str:
    if isinstance(value, bytes):
        value = value.hex()
    elif value is None or isinstance(value, bool):
        return ""
    elif not isinstance(value, str):
        value = str(value)
    return _text(value)


def _omp_watermarks(
    paths: tuple[Path, ...],
    stamps: Sequence[tuple[int, int, int, int, int] | None],
    directory: Path,
) -> list[dict[str, Any]]:
    """Copy the DB and its WAL so SQLite cannot write to the source directory.

    Non-authoritative or empty provider rows are skipped. An empty projection is
    allowed so custom models.yml entries can still confirm the snapshot.
    """
    if not stamps or stamps[0] is None:
        raise ValueError("missing OMP models DB")
    scratch = directory if directory.is_dir() and not directory.is_symlink() else None
    with tempfile.TemporaryDirectory(dir=scratch, prefix=".omp-") as temporary:
        root = Path(temporary).absolute()
        for path, stamp in zip(paths, stamps):
            if stamp is not None:
                shutil.copyfile(path, root / path.name)
        uri = (root / paths[0].name).as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as conn:
            rows = conn.execute(
                "SELECT provider_id, authoritative, models_hash FROM model_cache"
            ).fetchall()

    watermarks = []
    for provider, authoritative, models_hash in rows:
        models_hash = _omp_hash_text(models_hash)
        provider_id = _text(provider)
        if not provider_id or not models_hash or authoritative != 1:
            continue
        watermarks.append({
            "provider_id": provider_id, "authoritative": True, "models_hash": models_hash,
        })
    return sorted(watermarks, key=_json)


def _strip_yaml_comment(line: str) -> str:
    out: list[str] = []
    quote = ""
    escaped = False
    for char in line:
        if quote:
            out.append(char)
            if escaped:
                escaped = False
            elif char == "\\" and quote == '"':
                escaped = True
            elif char == quote:
                quote = ""
            continue
        if char in {"'", '"'}:
            quote = char
            out.append(char)
            continue
        if char == "#":
            break
        out.append(char)
    return "".join(out).rstrip()


def _yaml_lines(text: str) -> list[tuple[int, str]]:
    rows: list[tuple[int, str]] = []
    for raw in text.splitlines():
        if raw.startswith("\ufeff"):
            raw = raw.lstrip("\ufeff")
        commentless = _strip_yaml_comment(raw).rstrip()
        if not commentless.strip():
            continue
        indent = len(commentless) - len(commentless.lstrip(" "))
        if "\t" in commentless[:indent]:
            raise ValueError("yaml tabs are unsupported")
        stripped = commentless.strip()
        if stripped in {"---", "..."}:
            continue
        rows.append((indent, stripped))
    return rows


def _parse_yaml_scalar(text: str) -> Any:
    value = text.strip()
    if not value or value in {"null", "Null", "NULL", "~"}:
        return None
    lowered = value.lower()
    if lowered in {"true", "false"}:
        return lowered == "true"
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
        return value[1:-1]
    if value.startswith("[") and value.endswith("]"):
        inner = value[1:-1].strip()
        if not inner:
            return []
        return [_parse_yaml_scalar(part.strip()) for part in inner.split(",")]
    if re.fullmatch(r"-?\d+", value):
        return int(value)
    return value


def _skip_deeper(lines: Sequence[tuple[int, str]], index: int, indent: int) -> int:
    while index < len(lines) and lines[index][0] > indent:
        index += 1
    return index


def _parse_yaml_node(lines: Sequence[tuple[int, str]], index: int) -> tuple[Any, int]:
    _indent, content = lines[index]
    if content == "-" or content.startswith("- "):
        return _parse_yaml_list(lines, index, _indent)
    return _parse_yaml_map(lines, index, _indent)


def _store_yaml_value(data: dict[str, Any], key: str, value: Any) -> None:
    if not _SECRET_KEY.fullmatch(key):
        data[key] = value


def _parse_yaml_map(
    lines: Sequence[tuple[int, str]], index: int, indent: int,
) -> tuple[dict[str, Any], int]:
    data: dict[str, Any] = {}
    while index < len(lines):
        cur_indent, content = lines[index]
        if cur_indent < indent or content == "-" or content.startswith("- "):
            break
        if cur_indent > indent or ":" not in content:
            raise ValueError("invalid yaml map")
        key, _, rest = content.partition(":")
        key = key.strip().strip("'\"")
        rest = rest.strip()
        index += 1
        if rest in _YAML_BLOCK_MARK:
            index = _skip_deeper(lines, index, cur_indent)
            continue
        if not rest:
            if index < len(lines):
                nxt_indent, nxt = lines[index]
                nxt_is_list = nxt == "-" or nxt.startswith("- ")
                if nxt_indent > cur_indent or (nxt_indent == cur_indent and nxt_is_list):
                    if _SECRET_KEY.fullmatch(key):
                        index = _skip_deeper(lines, index, cur_indent)
                        while index < len(lines) and lines[index][0] == cur_indent and (
                            lines[index][1] == "-" or lines[index][1].startswith("- ")
                        ):
                            index = _skip_deeper(lines, index + 1, cur_indent)
                    else:
                        nested, index = _parse_yaml_node(lines, index)
                        data[key] = nested
                    continue
            if not _SECRET_KEY.fullmatch(key):
                data[key] = None
            continue
        _store_yaml_value(data, key, _parse_yaml_scalar(rest))
    return data, index


def _parse_yaml_list(
    lines: Sequence[tuple[int, str]], index: int, indent: int,
) -> tuple[list[Any], int]:
    items: list[Any] = []
    while index < len(lines):
        cur_indent, content = lines[index]
        if cur_indent < indent or (cur_indent == indent and content != "-" and not content.startswith("- ")):
            break
        if cur_indent != indent or not (content == "-" or content.startswith("- ")):
            raise ValueError("invalid yaml list")
        rest = content[1:].strip()
        index += 1
        if not rest:
            if index < len(lines) and lines[index][0] > cur_indent:
                value, index = _parse_yaml_node(lines, index)
            else:
                value = None
            items.append(value)
            continue
        if ":" not in rest:
            items.append(_parse_yaml_scalar(rest))
            continue
        key, _, tail = rest.partition(":")
        key = key.strip().strip("'\"")
        tail = tail.strip()
        item: dict[str, Any] = {}
        if tail in _YAML_BLOCK_MARK:
            index = _skip_deeper(lines, index, cur_indent)
        elif tail:
            _store_yaml_value(item, key, _parse_yaml_scalar(tail))
        elif index < len(lines) and lines[index][0] > cur_indent and not lines[index][1].startswith("-"):
            if _SECRET_KEY.fullmatch(key):
                index = _skip_deeper(lines, index, cur_indent)
            else:
                nested, index = _parse_yaml_node(lines, index)
                item[key] = nested
        elif not _SECRET_KEY.fullmatch(key):
            item[key] = None
        while index < len(lines) and lines[index][0] > cur_indent and not (
            lines[index][1] == "-" or lines[index][1].startswith("- ")
        ):
            sib_indent, sibling = lines[index]
            if ":" not in sibling:
                raise ValueError("invalid yaml list")
            sib_key, _, sib_rest = sibling.partition(":")
            sib_key = sib_key.strip().strip("'\"")
            sib_rest = sib_rest.strip()
            index += 1
            if sib_rest in _YAML_BLOCK_MARK or (not sib_rest and _SECRET_KEY.fullmatch(sib_key)):
                index = _skip_deeper(lines, index, sib_indent)
                continue
            if not sib_rest and index < len(lines) and lines[index][0] > sib_indent:
                nested, index = _parse_yaml_node(lines, index)
                _store_yaml_value(item, sib_key, nested)
            else:
                _store_yaml_value(item, sib_key, _parse_yaml_scalar(sib_rest) if sib_rest else None)
        items.append(item)
    return items, index


def _parse_simple_yaml(text: str) -> Any:
    lines = _yaml_lines(text)
    if not lines:
        return {}
    value, index = _parse_yaml_node(lines, 0)
    if index != len(lines):
        raise ValueError("invalid yaml")
    return value


def _parse_structured_document(text: str, suffix: str) -> Any:
    stripped = text.lstrip("\ufeff \t\r\n")
    if stripped.startswith(("{", "[")) or suffix.lower() == ".json":
        payload = json.loads(text)
        return payload
    return _parse_simple_yaml(text)


def _omp_effort_values(value: Any) -> list[Any]:
    if isinstance(value, list):
        return list(value)
    if isinstance(value, Mapping):
        for key in ("efforts", "levels", "ids", "supported"):
            nested = value.get(key)
            if isinstance(nested, list):
                return list(nested)
        return [key for key, item in value.items() if item not in (None, False)]
    return []


def _agy_model_token(value: Any) -> str:
    """Accept a model id or a short display label from agy settings.json."""
    model = _model_id(value)
    if model:
        return model
    text = _text(value)
    if not text or len(text) > 128 or "://" in text:
        return ""
    slug = re.sub(r"[^A-Za-z0-9._:@\[\]=,+/-]+", "-", text).strip("-")
    slug = re.sub(r"-{2,}", "-", slug)
    return _model_id(slug)


def _compose_omp_model_id(provider: str, raw_id: str) -> str:
    provider = _text(provider)
    raw_id = _text(raw_id)
    if not raw_id:
        return ""
    if provider and not raw_id.startswith(provider + "/"):
        return f"{provider}/{raw_id}"
    return raw_id


def _omp_model_row(provider: str, item: Any) -> dict[str, Any]:
    if isinstance(item, str):
        model = _model_id(_compose_omp_model_id(provider, item))
        return {"model_id": model} if model else {}
    if not isinstance(item, Mapping) or _is_unconfirmed(item):
        return {}
    raw_id = _text(item.get("id") or item.get("model_id") or item.get("modelId") or item.get("model") or item.get("slug"))
    model = _model_id(_compose_omp_model_id(provider or _text(item.get("provider")), raw_id))
    if not model:
        return {}
    efforts: list[Any] = []
    for key in ("reasoning", "thinking", "supported_efforts", "supportedEfforts", "thinkingLevelMap", "thinking_level_map"):
        efforts.extend(_omp_effort_values(item.get(key)))
    row: dict[str, Any] = {"model_id": model}
    context = item.get("context_tokens", item.get("context_window", item.get("contextWindow")))
    if context not in (None, ""):
        row["context_tokens"] = context
    if efforts:
        row["supported_efforts"] = efforts
    return row


def _omp_models_from_payload(payload: Any) -> tuple[list[dict[str, Any]], str]:
    if isinstance(payload, list):
        payload = {"models": payload}
    if not isinstance(payload, Mapping):
        raise ValueError("invalid omp config")
    roles = payload.get("modelRoles", payload.get("model_roles"))
    default_model = ""
    if isinstance(roles, Mapping):
        default_model = _model_id(roles.get("default"))
    rows: list[dict[str, Any]] = []
    providers = payload.get("providers")
    if isinstance(providers, Mapping):
        for provider, spec in providers.items():
            if isinstance(spec, Mapping):
                models = spec.get("models") or []
            elif isinstance(spec, list):
                models = spec
            else:
                continue
            if isinstance(models, list):
                for item in models:
                    row = _omp_model_row(str(provider), item)
                    if row:
                        rows.append(row)
    elif isinstance(providers, list):
        for spec in providers:
            if not isinstance(spec, Mapping):
                continue
            provider = _text(spec.get("id") or spec.get("provider") or spec.get("name"))
            models = spec.get("models") or []
            if isinstance(models, list):
                for item in models:
                    row = _omp_model_row(provider, item)
                    if row:
                        rows.append(row)
    models = payload.get("models")
    if isinstance(models, list):
        for item in models:
            provider = _text(item.get("provider")) if isinstance(item, Mapping) else ""
            row = _omp_model_row(provider, item)
            if row:
                rows.append(row)
    return rows, default_model


def _read_omp_config_file(path: Path) -> tuple[list[dict[str, Any]], str]:
    text = path.read_text(encoding="utf-8")
    return _omp_models_from_payload(_parse_structured_document(text, path.suffix))


def _read_omp_projection(
    paths: tuple[Path, ...],
    stamps: Sequence[tuple[int, int, int, int, int] | None],
    directory: Path,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
    watermarks: list[dict[str, Any]] = []
    if stamps and stamps[0] is not None:
        watermarks = _omp_watermarks(paths[:2], stamps[:2], directory)
    custom: list[dict[str, Any]] = []
    default_model = ""
    for path, stamp in zip(paths[2:], stamps[2:]):
        if stamp is None:
            continue
        rows, default = _read_omp_config_file(path)
        custom.extend(rows)
        if default:
            default_model = default
    known = {_text(row.get("model_id")) for row in custom}
    if default_model and default_model not in known:
        custom.append({"model_id": default_model})
    entries = _canonical_entries(custom)
    if not watermarks and not entries:
        raise ValueError("empty OMP model cache")
    return watermarks, entries, default_model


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
        "sampled_at_ns": time.monotonic_ns(), "source_mtime_ns": 0,
    }
    if name not in _CLI_HOMES:
        return {**result, "reason": "unsupported_cli"}

    agent = Path(os.path.realpath(_omp_agent_dir(src_env))) if name == "omp" else None
    home = Path(os.path.realpath(_source_home(name, src_env)))
    result["scope_id"] = _digest([name, str(home)])
    try:
        sources = _fingerprint_sources(name, home, agent=agent)
        stamps = tuple(_file_stamp(path) for path in sources)
        result["source_mtime_ns"] = max((stamp[3] for stamp in stamps if stamp is not None), default=0)
        if name == "omp":
            watermarks, entries, default_model = _read_omp_projection(
                sources, stamps, _adapt_location(None, src_env),
            )
            body: dict[str, Any] = {"models": entries, "watermarks": watermarks}
            if default_model:
                body["default_model"] = default_model
            result["fingerprint"] = _digest(body)
            if entries:
                result["entries"] = entries
        else:
            if name == "claude":
                entries = _claude_entries(home, sources[-1])
            elif name == "agy":
                payload = _read_json(sources[0])
                if not isinstance(payload, Mapping) or _is_unconfirmed(payload):
                    raise ValueError("unconfirmed models cache")
                token = _agy_model_token(payload.get("model"))
                if not token:
                    raise ValueError("missing agy model")
                entries = _catalog_entries([token])
            else:
                payload = _read_json(sources[0])
                if name == "grok":
                    entries = _grok_entries(payload)
                else:
                    if _is_unconfirmed(payload):
                        raise ValueError("unconfirmed models cache")
                    entries = _cursor_entries(payload) if name == "cursor-agent" else _catalog_entries(payload)
            result["fingerprint"] = compute_semantic_fingerprint(entries)
            result["entries"] = _canonical_entries(entries)
        fresh_agent = Path(os.path.realpath(_omp_agent_dir(src_env))) if name == "omp" else None
        fresh_home = Path(os.path.realpath(_source_home(name, src_env)))
        if sources != _fingerprint_sources(name, fresh_home, agent=fresh_agent) or stamps != tuple(
            _file_stamp(path) for path in sources
        ):
            raise ValueError("source changed while being sampled")
    except (OSError, ValueError, OverflowError, RecursionError, sqlite3.Error):
        result.pop("entries", None)
        result["fingerprint"] = ""
        return {**result, "reason": "unavailable_or_unconfirmed_cache"}

    return {**result, "status": "confirmed", "complete": name in {"codex", "grok"}}


@contextmanager
def _locked_file(path: Path) -> Iterator[None]:
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


@contextmanager
def _locked_adapt(directory: Path, *, create: bool = True, create_home: bool = True) -> Iterator[None]:
    if create:
        _ensure_directory(directory, create_home=create_home)
    elif directory.is_symlink():
        raise OSError("adapt directory is a symlink")
    with _locked_file(directory / ".lock"):
        yield


def _write_adapt_json(path: Path, data: Mapping[str, Any]) -> Path:
    # An atomic replacement must not recreate a directory being cleaned up.
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.", delete=False,
    ) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(data, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
    return path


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


def _observation_object(observation: Any) -> Mapping[str, Any]:
    if not isinstance(observation, Mapping) and callable(getattr(observation, "to_dict", None)):
        observation = observation.to_dict()
    return _object(observation)


def _observation_rows(observations: Sequence[Any]) -> Iterator[Mapping[str, Any]]:
    # Pair separate init/assistant envelopes without pairing different attempts or model changes.
    routes: dict[tuple[str, ...], tuple[dict[str, Any], set[str]]] = {}
    groups: list[tuple[dict[str, Any], set[str]]] = []
    for observation in observations:
        row = _observation_object(observation)
        if row.get("signal_kind") != "model_served":
            yield row
            continue
        context = (
            canonical_cli_name(_text(row.get("cli"))), _text(row.get("slot")), _text(row.get("source")),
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


def _observed_drift(observations: Sequence[Any], slot: str) -> dict[str, dict[str, Any]]:
    events: dict[str, dict[str, Any]] = {}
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
        events[signature] = {
            "kind": kind, "signal_kind": kind, "source": source,
            "status": "ephemeral_clue" if source == "screen" else "candidate",
            **{key: value for key, value in fields.items() if value},
        }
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


def _stale_snapshot(snapshot: Mapping[str, Any], previous: Mapping[str, Any]) -> bool:
    # Source versions also order samples taken across different processes.
    old_source, new_source = previous.get("source_mtime_ns"), snapshot.get("source_mtime_ns")
    if type(old_source) is int and type(new_source) is int and old_source and new_source and old_source != new_source:
        return old_source > new_source
    old_sample, new_sample = previous.get("sampled_at_ns"), snapshot.get("sampled_at_ns")
    return type(old_sample) is int and type(new_sample) is int and old_sample > new_sample


def _clear_handoffs(directory: Path, tokens: Mapping[str, str]) -> None:
    if not tokens:
        return
    path = directory / "pending.json"
    with _locked_file(directory / ".pending.lock"):
        pending = _load_object(path)
        consumed = [key for key, token in tokens.items() if _object(pending.get(key)).get("token") == token]
        if not consumed:
            return
        for key in consumed:
            pending.pop(key)
        if pending:
            _write_adapt_json(path, pending)
        else:
            path.unlink(missing_ok=True)


def run_post_task_check(
    cli: str,
    *,
    slot: str = "",
    attempt_id: str = "",
    run_id: str = "",
    observations: Sequence[Any] = (),
    hflow_home: Path | None = None,
    env: Mapping[str, str] | None = None,
    _create_home: bool = True,
) -> dict[str, Any]:
    directory = _adapt_location(hflow_home, env)
    src_env = {**(os.environ if env is None else env), "HFLOW_HOME": str(directory.parent)}
    path = directory / "fingerprints.json"
    events_path = directory / "events.jsonl"
    handoff_path = directory / "pending.json"

    observations_by_signature = _observed_drift(observations, slot)
    strong = {key: row for key, row in observations_by_signature.items() if row["status"] != "ephemeral_clue"}
    ephemeral = [row for row in observations_by_signature.values() if row["status"] == "ephemeral_clue"]
    with ExitStack() as lock:
        existing = directory.is_dir()
        if existing:
            lock.enter_context(_locked_adapt(directory, create=False))
        snapshot = collect_cli_fingerprint(cli, env=src_env)
        scope = _text(snapshot.get("scope_id")) or _digest(canonical_cli_name(cli))
        confirmed = snapshot.get("status") == "confirmed" and bool(snapshot.get("fingerprint"))
        result = {
            "cli": cli, "slot": slot, "attempt_id": attempt_id, "run_id": run_id, "scope_id": scope,
            "status": snapshot["status"], "fingerprint": snapshot["fingerprint"], "changed": False, "events": [],
            "stale_skipped": False, "ephemeral_clues": ephemeral,
        }
        if not confirmed and not strong and not path.is_file() and not handoff_path.is_file():
            return result
        if not existing:
            lock.enter_context(_locked_adapt(directory, create_home=_create_home))
        # Legacy files keyed a single run handoff by cache scope. New entries use a token per check.
        handoffs = {
            key: row for key, value in _load_object(handoff_path).items()
            if (row := _object(value)) and (row.get("scope_id") or key) == scope
        }

        store = _load_object(path)
        # Replay a durable event batch if a prior check stopped between the two files.
        if isinstance(store.get("outbox"), list):
            _append_events(
                events_path,
                [event for event in store.pop("outbox")
                 if isinstance(event, dict) and isinstance(event.get("event_id"), str)],
                recover=True,
            )
            _write_adapt_json(path, store)

        snapshots = dict(_object(store.get("snapshots")))
        pending = dict(_object(store.get("pending_removals")))
        seen = dict(_object(store.get("observations")))
        previous = _object(snapshots.get(scope))
        previous_clues = seen.get(scope)
        clues = {item for item in previous_clues if isinstance(item, str)} if isinstance(previous_clues, list) else set()
        stale = confirmed and _stale_snapshot(snapshot, previous)
        result["stale_skipped"] = stale
        model_events: list[dict[str, Any]] = []
        handoff = next(iter(handoffs.values()), {})
        if confirmed and not stale:
            if not run_id and handoff:
                result["run_id"] = _text(handoff.get("run_id"))
            current, missing, model_events = _snapshot_changes(snapshot, previous, _object(pending.get(scope)))
            current.update({key: snapshot[key] for key in ("sampled_at_ns", "source_mtime_ns") if key in snapshot})
            snapshots[scope] = current
            if missing:
                pending[scope] = missing
            else:
                pending.pop(scope, None)
            result["changed"] = current["fingerprint"] != previous.get("fingerprint") or bool(model_events)
        common = {
            "cli": _redact(canonical_cli_name(cli)), "slot": _redact(slot), "run_id": _redact(run_id),
            "attempt_id": _redact(attempt_id), "scope_id": scope, "created_at": utc_now_iso(),
        }
        context_keys = ("run_id", "attempt_id", "slot")
        model_context = {**common, **{key: _text(handoff.get(key)) for key in context_keys}} if handoff else common
        result["events"] = [
            {**model_context, **event, "event_id": uuid.uuid4().hex} for event in model_events
        ]
        # Replay each check's observations with its own metadata and one shared cache sample.
        batches = [*handoffs.values(), {**common, "observations": strong}]
        for batch in batches:
            context = {**common, **{key: _text(batch.get(key)) for key in context_keys}}
            batch_attempt = _text(context.get("attempt_id"))
            for signature, event in _object(batch.get("observations")).items():
                dedup_key = _digest([signature, batch_attempt]) if batch_attempt else signature
                if dedup_key not in clues and _object(event):
                    clues.add(dedup_key)
                    result["events"].append({**context, **event, "event_id": uuid.uuid4().hex})
        if len(result["events"]) > len(model_events):
            seen[scope] = sorted(clues)

        state = {"snapshots": snapshots, "pending_removals": pending, "observations": seen}
        if result["events"]:
            _write_adapt_json(path, {**state, "outbox": result["events"]})
            _append_events(events_path, result["events"], recover=False)
        if result["events"] or (confirmed and not stale and state != store):
            _write_adapt_json(path, state)
        _clear_handoffs(directory, {
            key: token for key, row in handoffs.items()
            if (token := _text(row.get("token"))) and ((confirmed and not stale) or row.get("observations"))
        })
        if strong:
            result["observations_processed"] = True
    return result


def _run_scheduled_checks(key: tuple[str, str]) -> None:
    while True:
        with _INFLIGHT_CHANGED:
            queue = _INFLIGHT[key]
            job_id = next(iter(queue))
            check = queue[job_id]
        try:
            outcome = _object(check.work())
        except Exception:
            # A background diagnostic must never interrupt task or run completion.
            outcome = {}

        with _INFLIGHT_CHANGED:
            check.completed = (
                outcome.get("scope_id") == check.scope_id
                and (outcome.get("observations_processed") or (
                    outcome.get("status") == "confirmed" and not outcome.get("stale_skipped")
                ))
            )
            token = check.handoff_token
        if token and check.completed:
            try:
                _clear_handoffs(Path(key[0]), {token: token})
            except OSError:
                pass
        with _INFLIGHT_CHANGED:
            queue.pop(job_id)
            if not queue:
                _INFLIGHT.pop(key)
            _INFLIGHT_CHANGED.notify_all()
            if not queue:
                return


def _schedule(key: tuple[str, str], job_id: tuple[str, ...], check: _Check) -> bool:
    with _INFLIGHT_CHANGED:
        queue = _INFLIGHT.get(key)
        if queue is not None:
            if job_id in queue:
                return False
            queue[job_id] = check
            return True

        _INFLIGHT[key] = {job_id: check}
        try:
            threading.Thread(target=_run_scheduled_checks, args=(key,), name="hflow-adapt", daemon=True).start()
        except RuntimeError:
            _INFLIGHT.pop(key)
            return False
        return True


def wait_for_idle(timeout_secs: float = 30.0) -> None:
    """Wait until background adapt checks release the adapt directory. Does not create files."""
    deadline = time.monotonic() + max(0.0, float(timeout_secs))
    with _INFLIGHT_CHANGED:
        while _INFLIGHT:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            _INFLIGHT_CHANGED.wait(remaining)


def flush_pending_checks(timeout_secs: float = 0.25) -> None:
    """Wait briefly for checks and hand off unfinished task and run checks."""
    deadline = time.monotonic() + max(0.0, timeout_secs)
    by_directory: dict[str, list[_Check]] = defaultdict(list)
    with _INFLIGHT_CHANGED:
        while _INFLIGHT and (remaining := deadline - time.monotonic()) > 0:
            _INFLIGHT_CHANGED.wait(remaining)
        for (location, _), queue in _INFLIGHT.items():
            for check in queue.values():
                if not check.completed and (check.run_id or check.observations):
                    check.handoff_token = check.handoff_token or uuid.uuid4().hex
                    by_directory[location].append(check)

    for location, checks in by_directory.items():
        directory = Path(location)
        if not directory.parent.is_dir():
            continue
        rows = []
        for check in checks:
            # Persist the same redacted drift projection used by the live sampler.
            observations = {
                key: row for key, row in _observed_drift(check.observations, check.slot).items()
                if row["status"] != "ephemeral_clue"
            }
            if check.run_id or observations:
                rows.append((check, {
                    "token": check.handoff_token, "scope_id": check.scope_id, "cli": _redact(check.cli),
                    "run_id": _redact(check.run_id), "attempt_id": _redact(check.attempt_id),
                    "slot": _redact(check.slot), "observations": observations,
                }))
        if not any(not check.completed for check, _ in rows):
            continue
        try:
            # Never recreate a home that has been removed during shutdown.
            _ensure_directory(directory, create_home=False)
            # The sampler can be holding .lock when a process times out.
            with _locked_file(directory / ".pending.lock"):
                unfinished = {check.handoff_token: row for check, row in rows if not check.completed}
                if unfinished:
                    path = directory / "pending.json"
                    _write_adapt_json(path, {**_load_object(path), **unfinished})
        except OSError:
            pass


atexit.register(flush_pending_checks)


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
    """Queue a deduplicated task check on the adapt directory's CLI worker."""
    runner = runner_fn or partial(run_post_task_check, _create_home=False)
    captured = tuple(observations)
    captured_env = dict(os.environ if env is None else env)
    location = os.path.abspath(_adapt_location(hflow_home, captured_env))
    resolved_home = Path(location).parent
    name = canonical_cli_name(cli)
    scope = _cache_scope(name, captured_env)
    rows = tuple(_observation_object(observation) for observation in captured)
    scopes = {value for row in rows if (value := _text(row.get("scope_id")))}
    observed_attempts = {value for row in rows if (value := _text(row.get("attempt_id")))}
    if not attempt_id and len(observed_attempts) == 1:
        attempt_id = observed_attempts.pop()
    # Different attempts can share an observation scope but carry distinct evidence.
    if attempt_id and captured:
        job_id = ("task", "attempt", scope, run_id, attempt_id)
    elif len(scopes) == 1:
        job_id = ("task", "scope", scopes.pop())
    elif attempt_id:
        job_id = ("task", "attempt", attempt_id)
    else:
        job_id = ("task", "slot", run_id, slot, scope)

    def work() -> dict[str, Any]:
        return runner(cli, slot=slot, attempt_id=attempt_id, run_id=run_id, observations=captured,
                      hflow_home=resolved_home, env=captured_env)

    check = _Check(work, name, scope, run_id=run_id, attempt_id=attempt_id, slot=slot, observations=captured)
    return _schedule((location, name), job_id, check)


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
    location = os.path.abspath(_adapt_location(hflow_home, captured_env))
    resolved_home = Path(location).parent
    runner = runner_fn or partial(run_post_task_check, _create_home=False)

    def work(cli: str) -> dict[str, Any]:
        return runner(cli, run_id=run_id, hflow_home=resolved_home, env=captured_env)

    queued = False
    for cli in targets:
        scope = _cache_scope(cli, captured_env)
        check = _Check(lambda cli=cli: work(cli), cli, scope, run_id=run_id)
        if _schedule((location, cli), ("run", run_id, scope), check):
            queued = True
    return queued


def load_executor_caps(hflow_home: Path | None = None) -> dict[str, Any]:
    return _load_object(adapt_dir(hflow_home) / "caps.json")


def save_executor_caps(caps: Mapping[str, Any], hflow_home: Path | None = None) -> Path:
    directory = adapt_dir(hflow_home)
    with _locked_adapt(directory):
        return _write_adapt_json(directory / "caps.json", dict(caps))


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
