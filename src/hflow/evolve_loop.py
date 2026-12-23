"""Deterministic post-run review and human-gated evolution state machine."""
from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import datetime
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import sqlite3
import time
import uuid
from typing import Any, Callable, Iterator, Mapping, Sequence

from .contracts import (
    DEFAULT_EVOLVE_NOTIFY, ENV_HFLOW_DISABLE_EVOLVE, ENV_HFLOW_EVOLVE_NOTIFY,
    ENV_HFLOW_REVIEW_WORKER, ENV_HFLOW_SELFTEST, ENV_HFLOW_WORKER,
    EVOLVE_NOTIFY_MODES, hflow_home,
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
DEFAULT_APPLY_CLAIM_SECS = 600
MAX_BRIEFING_LESSONS = 3
MAX_BRIEFING_LESSONS_CHARS = 600
_NON_TERMINAL = frozenset({"awaiting_closeout","pending","plan_ready","needs_fix","pr_waiting","running","paused","planned","preflight"})
_TERMINAL = frozenset({"completed","failed","blocked","cancelled","delivered","done","error","aborted","committed","merged","pr_open","cleaned","needs_human"})
_APPLY_KINDS = frozenset({"lesson","fixture","evolve_apply","rule","config_fix","code_fix"})
_SIGNAL_KIND_MAP = {
    "wasted_retry":"lesson","qa_churn":"lesson","runner_failover":"lesson","stale_pin":"config_fix",
    "briefing_rule_gap":"lesson","incident":"fixture","finding":"lesson",
}
_APPROVABLE_STATUSES = frozenset({"pending","snoozed"})
_MUTABLE_STATUSES = frozenset({"pending","snoozed"})

def evolve_dir(home: Path | None = None) -> Path:
    return (Path(home) if home is not None else hflow_home()) / "evolve"

def evolve_home_for_ledger(ledger: Any) -> Path:
    value = getattr(ledger, "db_path", None)
    if isinstance(value, Path):
        return value.expanduser().resolve().parent
    if isinstance(value, str) and value.strip():
        return Path(value).expanduser().resolve().parent
    return hflow_home()

def resolve_notify_mode(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    raw = str(source.get(ENV_HFLOW_EVOLVE_NOTIFY) or "").strip().lower()
    return raw if raw in EVOLVE_NOTIFY_MODES else DEFAULT_EVOLVE_NOTIFY

def _env_truthy(source: Mapping[str, Any], key: str) -> bool:
    return str(source.get(key) or "").strip().lower() in {"1", "true", "yes", "on"}

def is_evolve_disabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return _env_truthy(source, ENV_HFLOW_DISABLE_EVOLVE)

def should_suppress_post_run_review(*, env: Mapping[str, str] | None = None, dry_run: bool = False, origin: str = "") -> tuple[bool, str]:
    source = os.environ if env is None else env
    checks = ((is_evolve_disabled(source),"disabled"), (_env_truthy(source, ENV_HFLOW_WORKER),"worker"),
              (_env_truthy(source, ENV_HFLOW_REVIEW_WORKER),"review_worker"),
              (_env_truthy(source, ENV_HFLOW_SELFTEST),"selftest"), (bool(dry_run),"dry_run"),
              (str(origin or "").strip().lower()=="evolution","origin"))
    for matched, reason in checks:
        if matched: return True, reason
    return False, ""

def _queue_path(home: Path | None) -> Path: return evolve_dir(home) / EVOLVE_QUEUE_FILENAME
def _home_root(home: Path | None) -> Path:
    return Path(home) if home is not None else hflow_home()
def _is_within(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve()); return True
    except (OSError, ValueError):
        return False
def _symlink_under(path: Path, root: Path) -> bool:
    try:
        resolved_root = root.resolve()
        resolved_path = path.resolve()
    except OSError:
        return True
    try:
        rel = resolved_path.relative_to(resolved_root)
    except ValueError:
        # Also allow unresolved alias paths (e.g. /tmp -> /private/tmp on macOS)
        # only when absolute components resolve under resolved_root.
        return True
    # Check symlink status strictly for each segment BELOW resolved_root.
    current = resolved_root
    for part in rel.parts:
        current = current / part
        try:
            if current.is_symlink():
                return True
        except OSError:
            return True
    # Check the caller-supplied leaf/descendant under raw path if it differs only by root alias
    # (e.g. caller passed /tmp/.../link where /tmp -> /private/tmp and link itself is a symlink).
    try:
        if path.is_symlink():
            return True
    except OSError:
        return True
    raw_cur = path
    raw_root = root
    for _ in range(64):
        try:
            if raw_cur.resolve() == resolved_root:
                break
        except OSError:
            return True
        try:
            if raw_cur.is_symlink():
                return True
        except OSError:
            return True
        if raw_cur == raw_root:
            break
        parent = raw_cur.parent
        if parent == raw_cur:
            break
        raw_cur = parent
    return False
def _assert_safe_under(path: Path, root: Path) -> Path:
    if _symlink_under(path, root) or not _is_within(path, root):
        raise OSError(f"unsafe evolution path: {path}")
    return path
def _proposal_repo_path(proposal: Mapping[str, Any] | None) -> Path | None:
    proposal = proposal or {}
    for key in ("repo_path", "scope"):
        raw = str(proposal.get(key) or "").strip()
        if raw:
            return Path(raw).expanduser()
    return None
def _allowed_roots(home: Path, proposal: Mapping[str, Any] | None = None) -> list[Path]:
    roots = [Path(home)]
    proposal = proposal or {}
    declared = proposal.get("allowed_paths") or []
    if isinstance(declared, (str, Path)):
        declared = [declared]
    repo = _proposal_repo_path(proposal)
    if isinstance(declared, Sequence):
        for item in declared:
            if not item:
                continue
            path = Path(str(item)).expanduser()
            if not path.is_absolute():
                path = (repo or Path(home)) / path
            roots.append(path)
    return _unique_paths(roots)
def _normalize_proposal_path(raw: Any, home: Path, proposal: Mapping[str, Any] | None = None) -> Path:
    path = Path(str(raw)).expanduser()
    if not path.is_absolute():
        path = (_proposal_repo_path(proposal) or Path(home)) / path
    return path
def _path_allowed(path: Path, roots: Sequence[Path]) -> bool:
    try:
        resolved = path.expanduser().resolve()
    except OSError:
        return False
    for root in roots:
        try:
            root_res = Path(root).expanduser().resolve()
        except OSError:
            continue
        if resolved == root_res:
            return True
        try:
            resolved.relative_to(root_res)
            return True
        except ValueError:
            continue
    return False
def _assert_allowed_path(path: Path, roots: Sequence[Path]) -> Path:
    if not _path_allowed(path, roots):
        raise OSError(f"unsafe evolution path: {path}")
    for root in roots:
        if _path_allowed(path, [root]) and not _symlink_under(path, Path(root)):
            return path
    raise OSError(f"unsafe evolution path: {path}")
def _fixture_export_path(ledger: Any, incident_id: str, out_dir: Path) -> Path:
    getter = getattr(ledger, "get_incident", None)
    inc = getter(incident_id) if callable(getter) else None
    if not isinstance(inc, Mapping):
        return Path(out_dir) / "unknown.json"
    category = str(inc.get("category") or "unknown")
    binary = str(inc.get("binary") or "cli")
    fingerprint = str(inc.get("fingerprint") or "")
    slug = re.sub(r"[^a-z0-9_-]+", "-", f"{category}-{binary}-{fingerprint[:8]}".lower()).strip("-")
    return Path(out_dir) / f"{slug or 'incident'}.json"
def _run_matches_proposal(row: Mapping[str, Any], proposal: Mapping[str, Any]) -> bool:
    status = str(row.get("status") or "").strip().lower()
    if not status or status in _NON_TERMINAL or status not in _TERMINAL:
        return False
    scope = str(proposal.get("repo_path") or proposal.get("scope") or "").strip()
    if scope and str(row.get("repo_path") or "") != scope:
        return False
    formation = str(proposal.get("formation") or "").strip()
    if formation and str(row.get("resolved_mode") or row.get("formation") or "") != formation:
        return False
    return True
def _canonical_proposal_kind(kind: str, proposal: Mapping[str, Any] | None = None) -> str:
    proposal = proposal or {}
    raw = str(kind or proposal.get("kind") or "")
    if raw in _APPLY_KINDS:
        return raw
    mapped = _SIGNAL_KIND_MAP.get(raw) or _SIGNAL_KIND_MAP.get(str(proposal.get("signal") or proposal.get("signal_kind") or ""))
    if mapped == "fixture" and not (proposal.get("incident_id") or proposal.get("incident_ids")):
        return "lesson"
    return mapped or raw
def _extract_json_blob(raw: str) -> str:
    text = str(raw or "").strip()
    if not text:
        return text
    if text.startswith("{") and text.endswith("}"):
        return text
    lowered = text.lower()
    for marker in ("```json", "```"):
        start = lowered.find(marker)
        if start >= 0:
            body = text[start + len(marker):]
            end = body.find("```")
            if end >= 0:
                candidate = body[:end].strip()
                if candidate.startswith("{"):
                    return candidate
    start, end = text.find("{"), text.rfind("}")
    return text[start:end + 1] if start >= 0 and end > start else text
def _review_text_from_agent(result: Mapping[str, Any] | None) -> str:
    if not isinstance(result, Mapping):
        return ""
    for key in ("review", "content"):
        value = result.get(key)
        if isinstance(value, str) and value.strip():
            return value
    path = result.get("review_path")
    if path:
        try:
            text = Path(str(path)).read_text(encoding="utf-8")
            if text.strip():
                return text
        except OSError:
            pass
    tail = result.get("output_tail")
    return str(tail) if isinstance(tail, str) else ""
def _evidence_items(metrics: Sequence[Mapping[str, Any]], signals: Sequence[Mapping[str, Any]], current: Mapping[str, Any]) -> list[dict[str, str]]:
    items: list[dict[str, str]] = []
    seen: set[str] = set()
    def add(eid: str, excerpt: str) -> None:
        key = str(eid or "").strip()
        if not key or key in seen:
            return
        seen.add(key)
        items.append({"id": key, "excerpt": str(excerpt or key)})
    add("current", _canonical(current))
    for row in metrics:
        rid = str(row.get("run_id") or "")
        add(rid, _canonical(row))
    for signal in signals:
        key = str(signal.get("key") or signal.get("kind") or "")
        add(key, str(signal.get("summary") or key))
        for evid in signal.get("evidence") or []:
            add(str(evid), str(signal.get("summary") or evid))
    return items
def _packet_evidence(evidence_packet: Mapping[str, Any] | None) -> list[Mapping[str, Any]]:
    if not isinstance(evidence_packet, Mapping):
        return []
    items = evidence_packet.get("evidence")
    if isinstance(items, list) and items:
        return [x for x in items if isinstance(x, Mapping)]
    metrics = evidence_packet.get("runs") if isinstance(evidence_packet.get("runs"), list) else []
    current = evidence_packet.get("metrics") if isinstance(evidence_packet.get("metrics"), Mapping) else {}
    signals = evidence_packet.get("signals") if isinstance(evidence_packet.get("signals"), list) else []
    return _evidence_items(metrics, signals, current)
def _default_queue() -> dict[str, Any]:
    return {"schema_version":1,"reviews":{},"proposals":{},"lessons":{},
            "notifications":{"last_sent_at":0.0,"retry_after":0.0,"history":[]},
            "dismissed_keys":[],"backups":{}}
def _merge_queue(value: Any) -> dict[str, Any]:
    out = _default_queue()
    if isinstance(value, dict):
        for key in out:
            if key in value: out[key] = value[key]
    for key in ("reviews","proposals","lessons","backups"):
        if not isinstance(out.get(key), dict): out[key] = {}
    if not isinstance(out.get("dismissed_keys"), list): out["dismissed_keys"] = []
    if not isinstance(out.get("notifications"), dict): out["notifications"] = _default_queue()["notifications"]
    out["schema_version"] = 1
    return out
def _load_queue_unlocked(home: Path | None) -> dict[str, Any]:
    path = _queue_path(home)
    root = _home_root(home)
    if path.exists() or path.is_symlink():
        _assert_safe_under(path, root)
    if not path.exists():
        return _default_queue()
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"corrupt evolution queue (expected JSON object): {path}")
    return _merge_queue(raw)
def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    if path.parent.exists() or path.parent.is_symlink():
        if path.parent.is_symlink() or path.is_symlink():
            raise OSError(f"unsafe evolution path: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink() or path.parent.is_symlink():
        raise OSError(f"unsafe evolution path: {path}")
    temp = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    os.replace(temp, path)
@contextmanager
def _queue_locked(home: Path | None, *, write: bool = False, create: bool = False) -> Iterator[dict[str, Any]]:
    root = _home_root(home)
    directory = evolve_dir(home)
    if directory.exists() or directory.is_symlink():
        _assert_safe_under(directory, root)
    if create or write: directory.mkdir(parents=True, exist_ok=True)
    if directory.exists() or directory.is_symlink():
        _assert_safe_under(directory, root)
    lock_path = directory / "queue.lock"
    queue_path = _queue_path(home)
    if lock_path.exists() or lock_path.is_symlink():
        _assert_safe_under(lock_path, root)
    if queue_path.exists() or queue_path.is_symlink():
        _assert_safe_under(queue_path, root)
    if not lock_path.exists() and not (create or write):
        yield _load_queue_unlocked(home) if queue_path.exists() else _default_queue()
        return
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    if lock_path.is_symlink():
        raise OSError(f"unsafe evolution path: {lock_path}")
    with lock_path.open("a+", encoding="utf-8") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        data = _load_queue_unlocked(home)
        try: yield data
        finally:
            if write: _atomic_json(_queue_path(home), _merge_queue(data))
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
def _now() -> float: return time.time()
def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default
def _json_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, ValueError):
            return {}
    return {}
def _parse_time(value: Any) -> float:
    if isinstance(value,(int,float)): return float(value)
    text = str(value or "").strip()
    if not text: return 0.0
    try: return datetime.fromisoformat(text.replace("Z","+00:00")).timestamp()
    except ValueError: return 0.0
def _canonical(value: Any) -> str: return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",",":"), default=str)
def _stable_proposal_id(kind: str, signal: str, key: str, scope: str) -> str:
    return "prp-" + hashlib.sha256("|".join((str(kind),str(signal),str(key),str(scope))).encode()).hexdigest()[:12]
def _lesson_id(text: str, hint: str = "") -> str:
    return "L-" + hashlib.sha256((str(text).strip()+"|"+str(hint).strip()).encode()).hexdigest()[:8]
def _record_from(value: Any) -> dict[str, Any]:
    if isinstance(value,dict): return dict(value)
    if hasattr(value,"to_dict"):
        try:
            result=value.to_dict()
            if isinstance(result,dict): return dict(result)
        except Exception: pass
    return dict(vars(value)) if hasattr(value,"__dict__") else {}
def _ledger_rows(ledger: Any, table: str, run_id: str = "", limit: int = 200) -> list[dict[str, Any]]:
    query=getattr(ledger,"query",None)
    if callable(query):
        for args in ((table,run_id),(table,),(f"SELECT * FROM {table} WHERE run_id = ?",run_id),(f"SELECT * FROM {table}",)):
            try:
                rows=query(*args)
                if rows is not None: return [_record_from(x) for x in list(rows)[:limit]]
            except Exception: continue
    method={"runs":"list_runs","attempts":"list_attempts","events":"list_events","verify_results":"list_verify_results","verdicts":"list_verdicts","incidents":"list_incidents","deliveries":"list_deliveries"}.get(table)
    if method and callable(getattr(ledger,method,None)):
        try:
            if table=="runs": rows=getattr(ledger,method)(limit=limit)
            elif table=="incidents": rows=getattr(ledger,method)(status=None,limit=limit)
            elif table=="deliveries": rows=getattr(ledger,method)(run_id=run_id,limit=limit)
            else: rows=getattr(ledger,method)(run_id)
            return [_record_from(x) for x in list(rows)[:limit]]
        except Exception: pass
    connect=getattr(ledger,"_connect",None)
    if callable(connect):
        try:
            with closing(connect()) as db:
                sql=f"SELECT * FROM {table}"; params: tuple[Any,...]=()
                if run_id and table in {"runs","attempts","events","verify_results","verdicts","deliveries","briefings","runner_telemetry"}:
                    sql+=" WHERE run_id = ?"; params=(run_id,)
                rows=db.execute(sql+" LIMIT ?",(*params,limit)).fetchall()
                return [dict(row) for row in rows]
        except Exception: pass
    return []
def _event_payload(row: Mapping[str,Any]) -> dict[str,Any]:
    value=row
    if row.get("envelope"):
        try: value=json.loads(str(row["envelope"]))
        except Exception: value=row
    if not isinstance(value,dict): return {}
    payload=value.get("payload")
    return payload if isinstance(payload,dict) else value
def _config_home_for_ledger(ledger: Any) -> Path | None:
    value = getattr(ledger, "db_path", None)
    if isinstance(value, Path):
        return value.expanduser().resolve().parent
    if isinstance(value, str) and value.strip():
        return Path(value).expanduser().resolve().parent
    return None
def _detect_stale_pins(home: Path | None) -> list[dict[str, str]]:
    """Detect stale model pins against $HFLOW_HOME/model-catalog.json without false positives when no catalog is present."""
    if home is None:
        return []
    cfg_path = home / "config.json"
    if not cfg_path.exists():
        return []
    try:
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return []
    if not isinstance(cfg, dict):
        return []
    stack = cfg.get("model_stack", cfg)
    if not isinstance(stack, dict):
        return []
    pins = stack.get("pins")
    if not pins:
        return []
    stale: list[dict[str, str]] = []
    if isinstance(pins, list):
        for idx, pin in enumerate(pins):
            if isinstance(pin, dict) and (pin.get("stale") or pin.get("expired") or pin.get("active") is False):
                slot = str(pin.get("slot") or pin.get("name") or f"pin-{idx}").strip()
                model_id = str(pin.get("model") or pin.get("model_id") or "").strip()
                stale.append({"slot": slot, "pin": model_id, "reason": "pinned model is marked stale/expired/inactive"})
        return stale
    if not isinstance(pins, dict):
        return []

    disabled_raw = stack.get("disabled_slots") or []
    disabled_slots = {str(s).strip().lower() for s in disabled_raw if isinstance(s, str) and s.strip()}

    string_pins: list[tuple[str, str]] = []
    for raw_slot, pin in pins.items():
        slot = str(raw_slot or "").strip()
        if not slot:
            continue
        if isinstance(pin, dict):
            if pin.get("stale") or pin.get("expired") or pin.get("active") is False:
                model_id = str(pin.get("model") or pin.get("model_id") or "").strip()
                stale.append({"slot": slot, "pin": model_id, "reason": "pinned model is marked stale/expired/inactive"})
        elif isinstance(pin, str) and pin.strip():
            string_pins.append((slot, pin.strip()))

    if not string_pins:
        return stale

    catalog_file = home / "model-catalog.json"
    inline_catalog = stack.get("catalog")
    if catalog_file.exists():
        try:
            from . import model_stack
            catalog = model_stack.load_catalog(max_age_secs=None, path=catalog_file)
            if catalog is not None:
                clean_env = {k: v for k, v in os.environ.items() if not k.upper().startswith("HFLOW_MODEL_")}
                ms = model_stack.ModelStack(catalog=catalog, config=cfg, env=clean_env, auto_refresh_stale=False)
                seen_slots: set[str] = set()
                for raw_slot, pin_id in string_pins:
                    canon = model_stack.canonical_slot(raw_slot)
                    if canon in seen_slots or canon in disabled_slots or raw_slot.lower() in disabled_slots:
                        continue
                    seen_slots.add(canon)
                    try:
                        resolved = ms.resolve_slot(canon, refresh=False)
                    except Exception:
                        continue
                    warning = str(getattr(resolved, "warning", "") or "").strip()
                    if "Pinned model " in warning:
                        parts = [part.strip() for part in warning.split(";") if "Pinned model " in part]
                        reason = parts[0] if parts else warning
                        stale.append({"slot": canon, "pin": pin_id, "reason": reason})
                return stale
        except Exception:
            pass

    # Legacy fallback: validate only when a non-empty inline catalog dict is explicitly provided.
    if isinstance(inline_catalog, dict) and inline_catalog:
        for slot, pin_id in string_pins:
            if slot.lower() in disabled_slots:
                continue
            if pin_id not in inline_catalog:
                stale.append({"slot": slot, "pin": pin_id, "reason": f"Pinned model '{pin_id}' for '{slot}' is absent from catalog"})
    return stale
def _run_metrics(ledger: Any, run_id: str, run: Mapping[str,Any]|None=None, *, stale_pin_details: Sequence[Mapping[str, str]] | None = None) -> dict[str,Any]:
    run=run or next((r for r in _ledger_rows(ledger,"runs",run_id) if str(r.get("run_id"))==run_id),{})
    attempts=_ledger_rows(ledger,"attempts",run_id); events=_ledger_rows(ledger,"events",run_id)
    verify=_ledger_rows(ledger,"verify_results",run_id); verdicts=_ledger_rows(ledger,"verdicts",run_id)
    times=[_parse_time(run.get(k)) for k in ("created_at","updated_at")]
    wall=max(0.0,times[1]-times[0]) if all(times) else 0.0
    retry=[_event_payload(e) for e in events if str(e.get("type") or "").lower() in {"retry","job.retry","attempt.retry"}]
    failovers=[e for e in events if "failover" in str(e.get("type") or "").lower()]
    qa=[e for e in events if "qa" in str(e.get("type") or "").lower()]
    texts=[]
    for row in _ledger_rows(ledger,"briefings",run_id):
        raw=row.get("data",row.get("content",""))
        try: raw=json.loads(raw) if isinstance(raw,str) else raw
        except Exception: pass
        texts.append(_canonical(raw))
    status=str(run.get("status") or "").lower()
    outcome="pass" if status in {"completed","delivered","done"} else ("fail" if status in {"failed","blocked","cancelled","error"} else "unknown")
    delivery=_ledger_rows(ledger,"deliveries",run_id)
    telemetry=_ledger_rows(ledger,"runner_telemetry",run_id)
    slots={str(x.get("scope_id") or x.get("runner_id") or x.get("id") or "") for x in telemetry}
    ok=outcome=="pass" or any(bool(r.get("passed")) or str(r.get("status"))=="pass" for r in verify)
    resolved_stale = list(stale_pin_details) if stale_pin_details is not None else _detect_stale_pins(_config_home_for_ledger(ledger))
    stale_pins = len(resolved_stale)
    return {"run_id":run_id,"wall_duration_secs":round(wall,3),"attempt_count":len(attempts),
            "wasted_retries":len(retry),"wasted_retry_secs":round(sum(_safe_float(e.get("duration_secs") or e.get("duration") or 0) for e in retry),3),
            "failover_count":len(failovers),"qa_rounds":len(qa),"qa_exhausted":any("exhaust" in str(e.get("type") or "").lower() for e in events),
            "parallel_utilization":round(min(1.0, len(slots or attempts) / max(1, len(attempts))),3),
            "duplicate_briefing_items":len(texts)-len(set(texts)) if texts else 0,"stale_pins":stale_pins,
            "stale_pin_details":[dict(item) for item in resolved_stale],"execution_ok":ok,
            "verdict_outcome":outcome,"delivery_status":str(delivery[0].get("status") or "") if delivery else "",
            "positive_signals":["execution_ok"] if ok else [],"status":status,"formation":str(run.get("resolved_mode") or run.get("formation") or ""),
            "repo_path":str(run.get("repo_path") or "")}
def _impact(kind: str, finding: Mapping[str,Any]|None=None) -> tuple[float,dict[str,float]]:
    finding=finding or {}
    def val(name: str, default: float) -> float:
        try: return max(0.0,min(1.0,float(finding.get(name,default))))
        except (TypeError,ValueError): return default
    parts={"attribution":val("attribution",.75),"cost":val("cost",.6 if kind in {"wasted_retry","qa_churn","runner_failover"} else .4),
           "scope":val("scope",.5),"severity":val("severity",.6),"fixability":val("fixability",.7)}
    return round(100*parts["attribution"]*(0.4*parts["cost"]+0.3*parts["scope"]+0.2*parts["severity"]+0.1*parts["fixability"]),1),parts
def _run_batch_id(run: Mapping[str, Any]) -> str:
    direct = str(run.get("batch_id") or "").strip()
    if direct:
        return direct
    for key in ("summary", "spec"):
        found = str(_json_obj(run.get(key)).get("batch_id") or "").strip()
        if found:
            return found
    return ""
def _batch_member_run_ids(ledger: Any, batch_id: str) -> set[str]:
    want = str(batch_id or "").strip()
    ids: set[str] = set()
    if not want:
        return ids
    for row in _ledger_rows(ledger, "runner_telemetry", limit=1000):
        if str(row.get("scope_id") or "") == want:
            rid = str(row.get("run_id") or "").strip()
            if rid:
                ids.add(rid)
    attempts: list[dict[str, Any]] = []
    query = getattr(ledger, "query", None)
    if callable(query):
        try:
            attempts = [_record_from(x) for x in list(query("attempts") or [])]
        except Exception:
            attempts = []
    if not attempts:
        connect = getattr(ledger, "_connect", None)
        if callable(connect):
            try:
                with closing(connect()) as db:
                    attempts = [dict(row) for row in db.execute("SELECT run_id, attempt_id FROM attempts").fetchall()]
            except Exception:
                attempts = []
    prefix = f"v1:{want}:"
    for row in attempts:
        aid = str(row.get("attempt_id") or "")
        if aid.startswith(prefix) or str(row.get("batch_id") or "") == want:
            rid = str(row.get("run_id") or "").strip()
            if rid:
                ids.add(rid)
    return ids
def analyze_run_evolution(ledger: Any, *, run_id: str="", batch_id: str="", repo_path: str="", formation: str="", terminal_status: str="", days: int=7, limit: int=200, include_live: bool=False) -> dict[str,Any]:
    runs=_ledger_rows(ledger,"runs",limit=limit)
    selected=None
    if run_id:
        selected=next((r for r in runs if str(r.get("run_id"))==run_id),None)
        if selected is None:
            fetched=getattr(ledger,"get_run",lambda _x:None)(run_id)
            selected=_record_from(fetched) if fetched else {"run_id":run_id,"repo_path":repo_path,"status":terminal_status,"formation":formation}
        if selected and not any(str(r.get("run_id"))==run_id for r in runs):
            runs=list(runs)+[selected]
    if batch_id:
        members=_batch_member_run_ids(ledger, batch_id)
        runs=[r for r in runs if _run_batch_id(r)==str(batch_id) or str(r.get("run_id") or "") in members or str(r.get("run_id") or "")==str(batch_id) or (run_id and str(r.get("run_id") or "")==run_id)]
    if repo_path:
        runs=[r for r in runs if str(r.get("repo_path") or "")==repo_path or (run_id and str(r.get("run_id") or "")==run_id)]
    if formation and not batch_id:
        want=str(formation)
        runs=[r for r in runs if str(r.get("resolved_mode") or r.get("formation") or "")==want or (run_id and str(r.get("run_id") or "")==run_id)]
    if terminal_status and not batch_id:
        want_status=str(terminal_status).lower()
        runs=[r for r in runs if str(r.get("status") or "").lower()==want_status or (run_id and str(r.get("run_id") or "")==run_id)]
    if not include_live:
        runs=[r for r in runs if str(r.get("status") or "").lower() not in _NON_TERMINAL or (run_id and str(r.get("run_id") or "")==run_id)]
    cutoff=_now()-max(0,int(days))*86400
    runs=[r for r in runs if (run_id and str(r.get("run_id") or "")==run_id) or not _parse_time(r.get("updated_at") or r.get("created_at")) or _parse_time(r.get("updated_at") or r.get("created_at"))>=cutoff]
    stale_pin_details = _detect_stale_pins(_config_home_for_ledger(ledger))
    metrics=[_run_metrics(ledger,str(r.get("run_id") or ""),r,stale_pin_details=stale_pin_details) for r in runs if str(r.get("run_id") or "")]
    current=next((m for m in metrics if m["run_id"]==run_id),metrics[0] if metrics else _run_metrics(ledger,run_id,{"run_id":run_id,"repo_path":repo_path,"status":terminal_status,"formation":formation},stale_pin_details=stale_pin_details))
    signals=[]
    def recurring(kind: str,matches: list[dict[str,Any]],threshold: int=3,key: str=""):
        if len(matches)<threshold:return
        stable=key or kind; score,breakdown=_impact(kind)
        signals.append({"kind":kind,"signal":kind,"key":stable,"scope":repo_path or current.get("repo_path",""),"count":len(matches),"impact_score":score,"impact_breakdown":breakdown,"summary":f"{kind.replace('_',' ')} recurring across {len(matches)} runs","evidence":[m["run_id"] for m in matches]})
    recurring("wasted_retry",[m for m in metrics if m["wasted_retries"]>0])
    recurring("qa_churn",[m for m in metrics if m["qa_rounds"]>=3 or m["qa_exhausted"]])
    recurring("runner_failover",[m for m in metrics if m["failover_count"]>0])
    stale=[m for m in metrics if m.get("stale_pins",0)>0]
    if stale:
        sorted_details = sorted(
            stale_pin_details,
            key=lambda d: (str(d.get("slot") or ""), str(d.get("pin") or "")),
        )
        score, breakdown = _impact("stale_pin")
        if sorted_details:
            for item in sorted_details:
                slot_name = str(item.get("slot") or "").strip()
                pin_name = str(item.get("pin") or "").strip()
                reason = str(item.get("reason") or "").strip()
                label = f"{slot_name}={pin_name}" if pin_name else (slot_name or "unknown")
                stable_key = f"stale_pin:{label}"
                command = f"hflow models unpin {shlex.quote(slot_name)}" if slot_name else ""
                summary = f"stale pin: {label} ({reason})" if reason else f"stale pin: {label} across {len(stale)} run(s)"
                if command:
                    summary += f" — run '{command}' or update via 'hflow config'"
                signals.append({
                    "kind": "stale_pin",
                    "signal": "stale_pin",
                    "key": stable_key,
                    "scope": "",
                    "count": len(stale),
                    "impact_score": score,
                    "impact_breakdown": breakdown,
                    "summary": summary,
                    "command": command,
                    "stale_pins": [dict(item)],
                    "evidence": [m["run_id"] for m in stale],
                })
        else:
            signals.append({
                "kind": "stale_pin",
                "signal": "stale_pin",
                "key": "stale_pin",
                "scope": "",
                "count": len(stale),
                "impact_score": score,
                "impact_breakdown": breakdown,
                "summary": f"stale pin recurring across {len(stale)} runs",
                "evidence": [m["run_id"] for m in stale],
            })
    duplicates=[m for m in metrics if m["duplicate_briefing_items"]>0]
    if len(duplicates)>=3 or (metrics and sum(m["duplicate_briefing_items"] for m in metrics)/max(1,len(metrics))>=.3): recurring("briefing_rule_gap",duplicates,1)
    incidents=_ledger_rows(ledger,"incidents",limit=limit); run_ids={str(r.get("run_id")) for r in runs}
    for inc in incidents:
        if str(inc.get("status") or "open").lower()!="open" or not str(inc.get("run_id") or "") or str(inc.get("run_id")) not in run_ids: continue
        if _parse_time(inc.get("last_seen_at")) < _now()-14*86400 or str(inc.get("category") or "").lower() in {"quota","auth_or_quota"}: continue
        fp=str(inc.get("fingerprint") or inc.get("incident_id") or "incident"); key=f"incident:{fp}:{inc.get('category','')}"
        score,breakdown=_impact("incident",inc)
        summary=str(inc.get("resolution_hint") or inc.get("excerpt_redacted") or inc.get("category") or "Open incident")[:240]
        signals.append({"kind":"incident","signal":"incident","key":key,"scope":repo_path or current.get("repo_path",""),"incident_id":inc.get("incident_id"),"fingerprint":fp,"summary":summary,"count":int(inc.get("count") or 1),"priority":"high","impact_score":score,"impact_breakdown":breakdown,"evidence":[str(inc.get("run_id") or ""), key]})
    evidence=_evidence_items(metrics,signals,current)
    return {"run_id":run_id,"batch_id":batch_id,"repo_path":repo_path or current.get("repo_path",""),"formation":formation or current.get("formation",""),"metrics":current,"runs":metrics,"signals":signals,"positive_signals":current.get("positive_signals",[]),"evidence_packet":{"metrics":current,"runs":metrics,"signals":signals,"evidence":evidence}}
def _reject_constant(value: str) -> Any: raise ValueError(f"invalid JSON constant: {value}")
def _pairs_no_duplicates(pairs: list[tuple[str,Any]]) -> dict[str,Any]:
    result={}
    for key,value in pairs:
        if key in result: raise ValueError(f"duplicate JSON key: {key}")
        result[key]=value
    return result
def parse_and_validate_review_json(raw_text: str, evidence_packet: Mapping[str,Any]) -> dict[str,Any]:
    value=json.loads(_extract_json_blob(raw_text),object_pairs_hook=_pairs_no_duplicates,parse_constant=_reject_constant)
    if not isinstance(value,dict) or value.get("schema")!=EVOLVE_REVIEW_SCHEMA: raise ValueError("review JSON must use evo.review/1")
    findings=value.get("findings")
    if not isinstance(findings,list): raise ValueError("findings must be a list")
    packet_items=_packet_evidence(evidence_packet)
    packet={str(x["id"]):str(x.get("excerpt") or x.get("quote") or "") for x in packet_items if isinstance(x,Mapping) and x.get("id") is not None}
    clean=[]
    for item in findings:
        if not isinstance(item,dict) or not isinstance(item.get("evidence"),list) or not item.get("evidence") or not isinstance(item.get("counter_evidence"),list) or not item.get("counter_evidence"): continue
        if any((not isinstance(e,Mapping)) or str(e.get("id")) not in packet or not str(e.get("quote") or "").strip() or str(e.get("quote") or "") not in packet[str(e.get("id"))] for e in item["evidence"]): continue
        finding=dict(item); finding["impact_score"],finding["impact_breakdown"]=_impact(str(finding.get("kind") or "finding"),finding); clean.append(finding)
    out=dict(value); out["findings"]=clean; return out
def _pending(queue: Mapping[str,Any]) -> list[dict[str,Any]]:
    now=_now(); out=[]
    for p in queue.get("proposals",{}).values():
        if not isinstance(p,dict) or str(p.get("status") or "pending") not in {"pending","snoozed"}: continue
        if _parse_time(p.get("snooze_until"))>now: continue
        out.append(p)
    return sorted(out,key=lambda p:(-float(p.get("impact_score") or 0),str(p.get("id") or "")))
def maybe_run_post_run_review(ledger: Any, *, run_id: str="", batch_id: str="", delivery_id: str="", repo_path: str="", formation: str="", terminal_status: str="", delivery_status: str="", closeout_status: str="", dry_run: bool=False, origin: str="", delivery_inbox_sent: bool=False, env: Mapping[str,str]|None=None, stderr_fn: Callable[[str],None]|None=None, send_inbox_fn: Callable[...,dict[str,Any]]|None=None, plannotator_bin: str="", run_cmd: Any=None) -> dict[str,Any]:
    suppressed,reason=should_suppress_post_run_review(env=env,dry_run=dry_run,origin=origin)
    if suppressed:return {"reviewed":False,"suppressed":True,"reason":reason}
    status=str(terminal_status or closeout_status or delivery_status or "").strip().lower()
    if not status or status in _NON_TERMINAL or status not in _TERMINAL:
        return {"reviewed":False,"skipped":True,"reason":"non_terminal"}
    try:
        evaluate_applied_outcomes(ledger)
    except Exception:
        pass
    analysis=analyze_run_evolution(ledger,run_id=run_id,batch_id=batch_id,repo_path=repo_path,formation=formation,terminal_status=terminal_status or closeout_status or delivery_status)
    idem=hashlib.sha256(_canonical({"run_id":run_id,"batch_id":batch_id,"delivery_id":delivery_id,"analysis":analysis}).encode()).hexdigest()
    home=evolve_home_for_ledger(ledger)
    with _queue_locked(home,write=True,create=True) as queue:
        already=idem in queue["reviews"]
        surfaced=[]
        if not already:
            queue["reviews"][idem]={"idempotency_key":idem,"run_id":run_id,"created_at":_now(),"analysis":analysis}
            if len(queue["reviews"]) > 200:
                old=sorted(queue["reviews"].items(), key=lambda item: float(item[1].get("created_at") or 0))
                for key,_ in old[:-200]: queue["reviews"].pop(key, None)
            existing=queue["proposals"]
            for signal in analysis.get("signals",[])[:DEFAULT_MAX_NEW_PROPOSALS]:
                pid=_stable_proposal_id(signal.get("kind","finding"),signal.get("signal",""),signal.get("key",""),signal.get("scope",""))
                if pid in existing or signal.get("key") in queue.get("dismissed_keys",[]): continue
                if len(_pending(queue)) >= DEFAULT_MAX_PENDING_PROPOSALS: break
                signal_kind=str(signal.get("kind") or "finding")
                mapped=_canonical_proposal_kind(signal_kind, signal)
                p={"id":pid,"kind":mapped,"signal_kind":signal_kind,"signal":signal.get("signal",""),"key":signal.get("key",""),"scope":signal.get("scope",""),"summary":signal.get("summary",""),"text":signal.get("summary",""),"evidence":signal.get("evidence",[]),"impact_score":signal.get("impact_score",0.0),"impact_breakdown":signal.get("impact_breakdown",{}),"status":"pending","created_at":_now(),"last_seen_at":_now(),"quota_only":False}
                if signal.get("incident_id"): p["incident_id"]=signal.get("incident_id")
                if signal.get("fingerprint"): p["fingerprint"]=signal.get("fingerprint")
                if signal.get("command"): p["command"]=signal.get("command")
                if signal.get("stale_pins"): p["stale_pins"]=signal.get("stale_pins")
                existing[pid]=p; surfaced.append(p)
        pending=_pending(queue); actionable=[p for p in pending if not p.get("quota_only")]
        mode=resolve_notify_mode(env)
        if actionable and stderr_fn and mode!="off" and not already: stderr_fn(f"evolve review: {len(actionable)} pending proposal(s)")
        note=queue["notifications"]; now=_now()
        history=note.get("history") if isinstance(note.get("history"),list) else []
        previous=history[-1] if history and isinstance(history[-1],dict) else {}
        previous_keys=set(previous.get("keys") or [])
        current_keys={str(p.get("id")) for p in actionable}
        retry_due=now>=float(note.get("retry_after") or 0)
        failed_before=float(note.get("retry_after") or 0)>0 or (already and not history and float(note.get("last_sent_at") or 0)<=0)
        eligible=not history or bool(current_keys-previous_keys) or len(actionable)>=2*max(1,int(previous.get("count") or 1)) or now-float(note.get("last_sent_at") or 0)>=EVOLVE_INBOX_REMIND_SECS or failed_before
        cooldown_ok=failed_before or now-float(note.get("last_sent_at") or 0)>=EVOLVE_INBOX_COOLDOWN_SECS
        notify=bool(actionable) and eligible and mode=="inbox" and not delivery_inbox_sent and retry_due and cooldown_ok
        notified=False
        if notify:
            try:
                sender=send_inbox_fn or send_proposal_inbox_card
                result=sender(actionable[:EVOLVE_INBOX_MAX_ITEMS],generation=idem,project_path=repo_path,run_cmd=run_cmd,plannotator_bin=plannotator_bin)
                if result.get("ok",result.get("sent",False)):
                    note["last_sent_at"]=now; note["retry_after"]=0.0; note.setdefault("history",[]).append({"at":now,"generation":idem,"count":len(actionable),"keys":sorted(current_keys)}); notified=True
                else: note["retry_after"]=now+EVOLVE_INBOX_RETRY_SECS
            except Exception: note["retry_after"]=now+EVOLVE_INBOX_RETRY_SECS
        if already:
            return {"reviewed":False,"deduped":True,"idempotency_key":idem,"pending":pending,"notified":notified}
        return {"reviewed":True,"idempotency_key":idem,"analysis":analysis,"proposals":surfaced,"pending":pending,"notified":notified}
def run_explicit_review(ledger: Any, *, run_id: str="", repo_path: str="", use_llm: bool=False, runner: str="auto", plan: bool=False, source_repo: Path|None=None, timeout_secs: int=300) -> dict[str,Any]:
    report=analyze_run_evolution(ledger,run_id=run_id,repo_path=repo_path)
    if plan or not use_llm:return {"ok":True,"plan":bool(plan),"layer_a":report,"findings":report.get("signals",[])}
    try:
        from . import retro
        retro_dir=evolve_dir(evolve_home_for_ledger(ledger))/"reviews"/f"rev-{uuid.uuid4().hex[:12]}"
        retro_dir.mkdir(parents=True, exist_ok=True)
        packet_path=retro_dir/"evolve-review-packet.json"
        _atomic_json(packet_path, report)
        result=retro.run_retro_agent(ledger,report,{"retro_dir":str(retro_dir),"report_json":str(packet_path)},mode="review",runner=runner,source_repo=source_repo,timeout_secs=timeout_secs,review_json=True)
        agent_ok=bool(result.get("ok")) and int(result.get("returncode") or 0)==0
        if not agent_ok:
            return {"ok":False,"error":str(result.get("error") or "review_agent_failed"),"layer_a":report,"agent":{k:result.get(k) for k in ("review_path","runner","returncode","ok") if k in result}}
        raw=_review_text_from_agent(result)
        if not raw: return {"ok":False,"error":"empty_review","layer_a":report,"agent":result}
        parsed=parse_and_validate_review_json(raw,report.get("evidence_packet",{}))
        parsed["ok"]=True; parsed["layer_a"]=report; parsed["agent"]= {k:result.get(k) for k in ("review_path","runner","returncode") if k in result}
        parsed["review_dir"]=str(retro_dir)
        return parsed
    except Exception as exc:return {"ok":False,"error":str(exc),"layer_a":report}
def list_proposals(ledger: Any, *, include_all: bool=False, home: Path|None=None) -> dict[str,Any]:
    root = home or evolve_home_for_ledger(ledger)
    try:
        recover_stale_applications(root)
    except Exception:
        pass
    try:
        evaluate_applied_outcomes(ledger, home=home)
    except Exception:
        pass
    with _queue_locked(root,write=True,create=True) as queue:
        proposals=list(queue.get("proposals",{}).values()); proposals=proposals if include_all else [p for p in proposals if str(p.get("status") or "pending") in {"pending","snoozed"}]
        proposals.sort(key=lambda p:(-float(p.get("impact_score") or 0),str(p.get("id") or "")))
        lessons=list(queue.get("lessons",{}).values()) if include_all else [x for x in queue.get("lessons",{}).values() if isinstance(x,Mapping) and x.get("active")]
        reviews=list(queue.get("reviews",{}).values())
        reviews_summary={"count":len(reviews),"pending":len(_pending(queue)),"applied":sum(1 for p in queue.get("proposals",{}).values() if str(p.get("status"))=="applied"),"latest_run_id": (sorted(reviews, key=lambda r: float(r.get("created_at") or 0))[-1].get("run_id") if reviews else "")}
        return {"schema_version":1,"proposals":proposals,"pending_count":len(_pending(queue)),"lessons":lessons,"reviews_summary":reviews_summary}
def inspect_proposal(ledger: Any, proposal_id: str, *, home: Path|None=None) -> dict[str,Any]:
    with _queue_locked(home or evolve_home_for_ledger(ledger),create=True) as queue:
        found = proposal_id in queue.get("proposals", {})
        return {"ok": found, "proposal": queue.get("proposals", {}).get(proposal_id), "found": found}
def _backup_path(home: Path,op_id: str)->Path:return evolve_dir(home)/EVOLVE_BACKUPS_DIRNAME/op_id
def _unique_paths(paths: Sequence[Path]) -> list[Path]:
    seen: set[str] = set(); out: list[Path] = []
    for item in paths:
        path = Path(item)
        key = str(path)
        if not key or key in seen:
            continue
        seen.add(key); out.append(path)
    return out
def _proposal_declared_paths(proposal: Mapping[str, Any], home: Path | None = None) -> list[Path]:
    found: list[Path] = []
    root = Path(home) if home is not None else Path(".")
    raw_path = proposal.get("path")
    if raw_path:
        found.append(_normalize_proposal_path(raw_path, root, proposal))
    for key in ("paths", "files", "targets", "backup_paths"):
        value = proposal.get(key) or []
        if isinstance(value, (str, Path)):
            value = [value]
        if isinstance(value, Sequence):
            for item in value:
                if item:
                    found.append(_normalize_proposal_path(item, root, proposal))
    return _unique_paths(found)
def _evolve_apply_backup_files(ledger: Any, home: Path) -> list[Path]:
    files: list[Path] = [home / "model-catalog.json", home / "adapt" / "caps.json"]
    db = getattr(ledger, "db_path", None)
    if isinstance(db, (str, Path)) and str(db).strip():
        path = Path(db).expanduser()
        if _is_within(path, home):
            files.append(path)
    return _unique_paths(files)
def _backup_sqlite(src: Path, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    source = sqlite3.connect(str(src))
    try:
        target = sqlite3.connect(str(dest))
        try:
            source.backup(target)
        finally:
            target.close()
    finally:
        source.close()
def _make_backup(home: Path,op_id: str,files: Sequence[Path], *, allowed_roots: Sequence[Path] | None = None)->dict[str,Any]:
    evo=evolve_dir(home); _assert_safe_under(evo, _home_root(home) if home is not None else evo.parent)
    root=_backup_path(home,op_id)
    if root.exists() or root.is_symlink():
        _assert_safe_under(root, evo)
    roots = list(allowed_roots) if allowed_roots is not None else [Path(home)]
    root.mkdir(parents=True,exist_ok=True); records=[]
    for src in files:
        src=Path(src)
        _assert_allowed_path(src, roots)
        if src.is_symlink() or (src.parent.exists() and src.parent.is_symlink()):
            raise OSError(f"unsafe evolution path: {src}")
        if src.exists() and src.is_file():
            dest=root/"files"/str(len(records)); dest.parent.mkdir(parents=True,exist_ok=True)
            if src.suffix == ".db" or src.name.endswith(".db"):
                _backup_sqlite(src, dest)
            else:
                shutil.copy2(src,dest, follow_symlinks=False)
            records.append({"source":str(src),"backup":str(dest),"sha256":hashlib.sha256(dest.read_bytes()).hexdigest(),"existed":True})
        else:
            records.append({"source":str(src),"backup":"","sha256":"","existed":False})
    meta={"op_id":op_id,"files":records,"created_at":_now(),"pruned":False}; _atomic_json(root/"meta.json",meta); return meta
def _stamp_applied_hashes(home: Path, op_id: str) -> None:
    meta_path = _backup_path(home, op_id) / "meta.json"
    if not meta_path.exists():
        return
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    for item in meta.get("files") or []:
        src = Path(str(item.get("source") or ""))
        if src.exists() and src.is_file() and not src.is_symlink():
            item["applied_sha256"] = hashlib.sha256(src.read_bytes()).hexdigest()
            item["applied_existed"] = True
        else:
            item["applied_sha256"] = ""
            item["applied_existed"] = bool(src.exists())
    _atomic_json(meta_path, meta)
def _rule_target(root: Path, proposal: Mapping[str,Any]) -> Path:
    pack=str(proposal.get("pack") or proposal.get("pack_name") or "").strip()
    if not pack or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for ch in pack):
        raise ValueError("invalid_rule_pack")
    rules_dir=Path(proposal.get("rules_dir") or (root/"rules"))
    if not rules_dir.is_absolute():
        rules_dir=(root/rules_dir)
    _assert_safe_under(rules_dir, root)
    target=rules_dir/pack/"rule.json"
    _assert_safe_under(target, root)
    return target
def _claim_is_stale(proposal: Mapping[str, Any], now: float | None = None) -> bool:
    if str(proposal.get("status") or "") != "applying":
        return False
    started = _parse_time(proposal.get("applying_at") or 0)
    current = _now() if now is None else now
    return (not started) or (current - started >= DEFAULT_APPLY_CLAIM_SECS)
def _write_bytes_nofollow(path: Path, data: bytes, root: Path) -> None:
    _assert_safe_under(path, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    _assert_safe_under(path, root)
    temp = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(temp), flags, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    _assert_safe_under(path, root)
    os.replace(temp, path)
def _restore_backup_files(home: Path, op_id: str, proposal: Mapping[str, Any] | None = None) -> dict[str, Any]:
    meta_path = _backup_path(home, op_id) / "meta.json"
    if not op_id or not meta_path.exists():
        return {"ok": False, "error": "backup_not_found"}
    try:
        _assert_safe_under(meta_path, evolve_dir(home))
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except OSError:
        return {"ok": False, "error": "unsafe_restore_path", "path": str(meta_path)}
    except (ValueError, TypeError):
        return {"ok": False, "error": "invalid_backup"}
    files = meta.get("files") if isinstance(meta.get("files"), list) else []
    roots = list(_allowed_roots(home, proposal))
    planned: list[dict[str, Any]] = []
    for item in files:
        if not isinstance(item, Mapping):
            return {"ok": False, "error": "invalid_backup"}
        src, backup = Path(item.get("source", "")), Path(item.get("backup", ""))
        try:
            _assert_allowed_path(src, roots)
        except OSError:
            return {"ok": False, "error": "unsafe_restore_path", "path": str(src)}
        if src.is_symlink() or (str(backup) and backup.exists() and backup.is_symlink()):
            return {"ok": False, "error": "unsafe_restore_path", "path": str(src)}
        existed = item.get("existed", True if item.get("backup") else False)
        backup_bytes: bytes | None = None
        if existed:
            if not item.get("backup") or not backup.exists():
                return {"ok": False, "error": "backup_missing", "path": str(src)}
            try:
                _assert_safe_under(backup, evolve_dir(home))
            except OSError:
                return {"ok": False, "error": "unsafe_restore_path", "path": str(backup)}
            expected_sha = str(item.get("sha256") or "")
            backup_bytes = backup.read_bytes()
            actual_backup_sha = hashlib.sha256(backup_bytes).hexdigest()
            if not expected_sha or actual_backup_sha != expected_sha:
                return {"ok": False, "error": "backup_integrity_failed", "path": str(src)}
        applied_sha = str(item.get("applied_sha256") or "")
        current_sha = hashlib.sha256(src.read_bytes()).hexdigest() if src.exists() and src.is_file() and not src.is_symlink() else ""
        if applied_sha and current_sha and current_sha != applied_sha and current_sha != str(item.get("sha256") or ""):
            return {"ok": False, "error": "modified_externally", "path": str(src)}
        snapshot = None
        snapshot_existed = bool(src.exists() and src.is_file() and not src.is_symlink())
        if snapshot_existed:
            snapshot = src.read_bytes()
        containing = next((r for r in roots if _is_within(src, r)), Path(home))
        planned.append({
            "src": src, "root": containing, "existed": bool(existed),
            "backup_bytes": backup_bytes, "snapshot": snapshot, "snapshot_existed": snapshot_existed,
        })
    restored: list[str] = []
    try:
        for item in planned:
            src = item["src"]
            containing = item["root"]
            _assert_allowed_path(src, roots)
            if not item["existed"]:
                if src.exists() or src.is_symlink():
                    if src.is_symlink() or not src.is_file():
                        raise OSError(f"unsafe_restore_path:{src}")
                    src.unlink()
                    restored.append(str(src))
                continue
            if src.suffix == ".db" or src.name.endswith(".db"):
                for sidecar_suffix in ("-wal", "-shm"):
                    sidecar = Path(str(src) + sidecar_suffix)
                    if (sidecar.exists() or sidecar.is_symlink()) and not sidecar.is_symlink() and sidecar.is_file():
                        _assert_allowed_path(sidecar, roots)
                        sidecar.unlink()
            assert item["backup_bytes"] is not None
            _write_bytes_nofollow(src, item["backup_bytes"], containing)
            restored.append(str(src))
    except Exception as exc:
        for item in reversed(planned):
            src = item["src"]
            containing = item["root"]
            try:
                if item["snapshot_existed"] and item["snapshot"] is not None:
                    _write_bytes_nofollow(src, item["snapshot"], containing)
                elif src.exists() and src.is_file() and not src.is_symlink():
                    src.unlink()
            except OSError:
                pass
        message = str(exc)
        if message.startswith("unsafe_restore_path:") or "unsafe evolution path" in message:
            return {"ok": False, "error": "unsafe_restore_path", "path": message.split(":", 1)[-1].strip()}
        return {"ok": False, "error": "restore_failed", "detail": message}
    return {"ok": True, "restored": restored}
def recover_stale_applications(home: Path) -> list[str]:
    recovered: list[tuple[str, str, dict[str, Any]]] = []
    with _queue_locked(home, create=False) as queue:
        now = _now()
        for pid, proposal in list(queue.get("proposals", {}).items()):
            if not isinstance(proposal, dict) or not _claim_is_stale(proposal, now):
                continue
            recovered.append((str(pid), str(proposal.get("apply_op_id") or ""), dict(proposal)))
    if not recovered:
        return []
    restored_ids: list[str] = []
    for pid, op_id, proposal in recovered:
        restore_ok = True
        restore_err = ""
        if op_id and (_backup_path(home, op_id) / "meta.json").exists():
            res = _restore_backup_files(home, op_id, proposal)
            restore_ok = bool(res.get("ok"))
            if not restore_ok:
                restore_err = str(res.get("error") or "restore_failed")
        with _queue_locked(home, write=True, create=True) as queue:
            current = queue.get("proposals", {}).get(pid) or {}
            if str(current.get("status") or "") == "applying" and str(current.get("apply_op_id") or "") == op_id:
                if restore_ok:
                    current["status"] = "pending"
                    current.pop("apply_op_id", None)
                    current.pop("applying_at", None)
                    current.pop("recovery_error", None)
                else:
                    current["status"] = "recovery_failed"
                    current["recovery_error"] = restore_err
        restored_ids.append(pid)
    return restored_ids
def _claim_proposal(root: Path, proposal_id: str, op_id: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    recover_stale_applications(root)
    with _queue_locked(root, write=True, create=True) as queue:
        proposal = queue.get("proposals", {}).get(proposal_id)
        if not proposal:
            return None, {"ok": False, "error": "proposal_not_found", "proposal_id": proposal_id}
        status = str(proposal.get("status") or "pending")
        if status not in _APPROVABLE_STATUSES:
            return None, {"ok": False, "error": "proposal_not_pending", "proposal_id": proposal_id, "status": status}
        snapshot = dict(proposal)
        proposal.update({"status": "applying", "apply_op_id": op_id, "applying_at": _now()})
        return snapshot, None
def _unclaim_proposal(root: Path, proposal_id: str) -> None:
    with _queue_locked(root, write=True, create=True) as queue:
        current = queue.get("proposals", {}).get(proposal_id) or {}
        if str(current.get("status") or "") == "applying":
            current["status"] = "pending"
            current.pop("apply_op_id", None)
            current.pop("applying_at", None)
def _finalize_applied(root: Path, proposal_id: str, op_id: str, kind: str, extra: Mapping[str, Any] | None = None) -> dict[str, Any] | None:
    with _queue_locked(root, write=True, create=True) as queue:
        current = queue.get("proposals", {}).get(proposal_id) or {}
        if str(current.get("status") or "") != "applying":
            return {"ok": False, "error": "proposal_not_pending", "proposal_id": proposal_id, "status": current.get("status")}
        update = {"status": "applied", "backup_op_id": op_id, "applied_at": _now(), "kind": kind, "applying_at": 0}
        if extra:
            update.update(dict(extra))
        queue["proposals"][proposal_id].update(update)
        queue.setdefault("backups", {})[op_id] = {"op_id": op_id, "created_at": _now()}
    return None
def approve_proposal(ledger: Any, proposal_id: str, *, plan: bool=False, out_dir: str="", actor: str="user", home: Path|None=None, which: Callable[[str],str|None]|None=None, run_cmd: Any=None)->dict[str,Any]:
    root=home or evolve_home_for_ledger(ledger)
    if plan:return {"ok":True,"plan":True,"proposal_id":proposal_id}
    op_id="op-"+hashlib.sha256((proposal_id+str(_now())+uuid.uuid4().hex).encode()).hexdigest()[:12]
    proposal, claim_error = _claim_proposal(root, proposal_id, op_id)
    if claim_error:
        return claim_error
    assert proposal is not None
    result={"ok":True,"proposal_id":proposal_id,"op_id":op_id,"actor":actor}; kind=_canonical_proposal_kind(str(proposal.get("kind") or ""), proposal)
    try:
        if kind=="lesson":
            text=str(proposal.get("text") or proposal.get("summary") or ""); lid=proposal.get("lesson_id") or _lesson_id(text,str(proposal.get("hint") or ""))
            with _queue_locked(root,write=True,create=True) as queue:
                queue["lessons"][lid]={"id":lid,"text":text,"hint":str(proposal.get("hint") or "verify focused tests"),"repo_path":proposal.get("repo_path") or proposal.get("scope") or "","role":proposal.get("role") or "","formation":proposal.get("formation") or "","paths":list(proposal.get("paths") or []),"active":True,"created_at":_now()}
            failed=_finalize_applied(root, proposal_id, op_id, "lesson", {"lesson_id": lid})
            if failed:
                _unclaim_proposal(root, proposal_id)
                return failed
            return result|{"lesson_id":lid}
        if kind=="fixture":
            from . import selftest
            dest_dir = Path(out_dir or (root / "fixtures")).expanduser()
            if not dest_dir.is_absolute():
                dest_dir = root / dest_dir
            roots = _allowed_roots(root, proposal)
            try:
                _assert_allowed_path(dest_dir, roots)
            except OSError as exc:
                _unclaim_proposal(root, proposal_id)
                return {"ok":False,"error":"unsafe_fixture_path","detail":str(exc),"proposal_id":proposal_id}
            dest = _fixture_export_path(ledger, str(proposal.get("incident_id") or ""), dest_dir)
            try:
                _assert_allowed_path(dest, roots)
            except OSError as exc:
                _unclaim_proposal(root, proposal_id)
                return {"ok":False,"error":"unsafe_fixture_path","detail":str(exc),"proposal_id":proposal_id}
            _make_backup(root, op_id, [dest], allowed_roots=roots)
            path=selftest.export_incident_fixture(ledger,str(proposal.get("incident_id") or ""), dest_dir); result["path"]=str(path)
        elif kind=="evolve_apply":
            from . import selftest
            apply_roots = [root]
            _make_backup(root, op_id, _evolve_apply_backup_files(ledger, root), allowed_roots=apply_roots)
            applied=selftest.apply_local_evolution(ledger,which=which,run_cmd=run_cmd,sim_home=root); result["apply"]=applied
            if not applied.get("ok"):
                _unclaim_proposal(root, proposal_id)
                return {"ok":False,"error":"evolve_apply_failed","proposal_id":proposal_id,"apply":applied}
        elif kind == "rule":
            try:
                target=_rule_target(root, proposal)
            except ValueError:
                _unclaim_proposal(root, proposal_id)
                return {"ok":False,"error":"invalid_rule_pack"}
            except OSError as exc:
                _unclaim_proposal(root, proposal_id)
                return {"ok":False,"error":"unsafe_rule_path","detail":str(exc)}
            payload=proposal.get("rule") or proposal.get("data")
            if not isinstance(payload,dict):
                _unclaim_proposal(root, proposal_id)
                return {"ok":False,"error":"invalid_rule_payload"}
            _make_backup(root,op_id,[target], allowed_roots=[root])
            target.parent.mkdir(parents=True,exist_ok=True)
            _assert_safe_under(target, root)
            temp=target.with_name(f".{target.name}.{time.time_ns()}.tmp")
            temp.write_text(json.dumps(payload,ensure_ascii=False,sort_keys=True,indent=2)+"\n",encoding="utf-8")
            os.replace(temp,target); result["path"]=str(target)
        elif kind in {"config_fix","code_fix"}:
            # Security invariant: never execute arbitrary commands from proposals.
            # Return the copyable command for explicit manual execution instead.
            cmd_raw = proposal.get("command")
            cmd_text = " ".join(str(x) for x in cmd_raw) if isinstance(cmd_raw, (list, tuple)) else str(cmd_raw or "").strip()
            _unclaim_proposal(root, proposal_id)
            return {
                "ok": True,
                "proposal_id": proposal_id,
                "kind": kind,
                "executed": False,
                "manual_required": True,
                "command": cmd_text,
                "status": "pending",
                "summary": (
                    f"Manual command required for {proposal_id} ({kind}; not executed): {cmd_text}"
                    if cmd_text
                    else f"Manual action required for {proposal_id} ({kind}; not executed)"
                ),
            }
        else:
            _unclaim_proposal(root, proposal_id)
            return {"ok":False,"error":"unsupported_proposal_kind","kind":kind}
        _stamp_applied_hashes(root, op_id)
    except Exception as exc:
        _unclaim_proposal(root, proposal_id)
        return {"ok":False,"error":str(exc),"proposal_id":proposal_id}
    failed=_finalize_applied(root, proposal_id, op_id, kind)
    if failed:
        return failed
    return result
def snooze_proposal(ledger: Any, proposal_id: str, *, days: int=DEFAULT_SNOOZE_DAYS, reason: str="", plan: bool=False, actor: str="user", home: Path|None=None)->dict[str,Any]:
    if plan:return {"ok":True,"plan":True,"proposal_id":proposal_id,"days":days}
    root=home or evolve_home_for_ledger(ledger)
    recover_stale_applications(root)
    with _queue_locked(root,write=True,create=True) as queue:
        p=queue.get("proposals",{}).get(proposal_id)
        if not p:return {"ok":False,"error":"proposal_not_found"}
        status=str(p.get("status") or "pending")
        if status not in _MUTABLE_STATUSES:
            return {"ok":False,"error":"proposal_not_pending","proposal_id":proposal_id,"status":status}
        p.update({"status":"snoozed","snooze_until":_now()+max(0,int(days))*86400,"snooze_reason":reason,"actor":actor})
    return {"ok":True,"proposal_id":proposal_id}
def dismiss_proposal(ledger: Any, proposal_id: str, *, reason: str="", plan: bool=False, actor: str="user", home: Path|None=None)->dict[str,Any]:
    if plan:return {"ok":True,"plan":True,"proposal_id":proposal_id}
    root=home or evolve_home_for_ledger(ledger)
    recover_stale_applications(root)
    with _queue_locked(root,write=True,create=True) as queue:
        p=queue.get("proposals",{}).get(proposal_id)
        if not p:return {"ok":False,"error":"proposal_not_found"}
        status=str(p.get("status") or "pending")
        if status not in _MUTABLE_STATUSES:
            return {"ok":False,"error":"proposal_not_pending","proposal_id":proposal_id,"status":status}
        p.update({"status":"dismissed","dismissed_at":_now(),"dismiss_reason":reason,"actor":actor}); key=str(p.get("key") or proposal_id)
        if key not in queue["dismissed_keys"]:queue["dismissed_keys"].append(key)
    ids=p.get("incident_ids") or ([p.get("incident_id")] if p.get("incident_id") else [])
    for iid in ids:
        try:
            updater=getattr(ledger,"update_incident_status",None)
            if callable(updater):updater(str(iid),"ignored")
        except Exception:pass
    fingerprint=str(p.get("fingerprint") or "")
    if fingerprint:
        connect=getattr(ledger,"_connect",None)
        try:
            if callable(connect):
                with closing(connect()) as db:
                    db.execute("UPDATE incidents SET status = 'ignored' WHERE fingerprint = ?",(fingerprint,))
                    db.commit()
        except Exception: pass
    return {"ok":True,"proposal_id":proposal_id,"ignored_incidents":ids}
def undo_proposal(ledger: Any, proposal_id: str, *, plan: bool=False, actor: str="user", home: Path|None=None)->dict[str,Any]:
    root=home or evolve_home_for_ledger(ledger)
    if plan:return {"ok":True,"plan":True,"proposal_id":proposal_id}
    recover_stale_applications(root)
    with _queue_locked(root,create=True) as queue:
        p=queue.get("proposals",{}).get(proposal_id)
        if not p:return {"ok":False,"error":"proposal_not_found"}
        status=str(p.get("status") or "")
        if status not in {"applied","verified_improved"}:
            return {"ok":False,"error":"proposal_not_applied","proposal_id":proposal_id,"status":status}
        op_id=str(p.get("backup_op_id") or ""); lid=str(p.get("lesson_id") or "")
        proposal=dict(p)
    if lid:
        with _queue_locked(root,write=True,create=True) as queue:
            current=queue.get("proposals",{}).get(proposal_id) or {}
            if str(current.get("status") or "") not in {"applied","verified_improved"}:
                return {"ok":False,"error":"proposal_not_applied","proposal_id":proposal_id,"status":current.get("status")}
            if lid in queue["lessons"]:queue["lessons"][lid]["active"]=False
            queue["proposals"][proposal_id]["status"]="reverted"
        return {"ok":True,"proposal_id":proposal_id,"lesson_disabled":lid}
    meta_path=_backup_path(root,op_id)/"meta.json"
    if not op_id or not meta_path.exists():return {"ok":False,"error":"backup_not_found"}
    try:
        _assert_safe_under(meta_path, evolve_dir(root))
        meta=json.loads(meta_path.read_text(encoding="utf-8"))
    except OSError:
        return {"ok":False,"error":"unsafe_restore_path","path":str(meta_path)}
    except (ValueError, TypeError):
        return {"ok":False,"error":"invalid_backup"}
    files=meta.get("files") if isinstance(meta.get("files"), list) else []
    kind=str(proposal.get("kind") or "")
    if not files and kind in {"evolve_apply","config_fix","code_fix","rule","fixture"}:
        return {"ok":False,"error":"empty_backup","proposal_id":proposal_id}
    restored=_restore_backup_files(root, op_id, proposal)
    if not restored.get("ok"):
        return restored
    with _queue_locked(root,write=True,create=True) as queue:
        current=queue.get("proposals",{}).get(proposal_id) or {}
        if str(current.get("status") or "") in {"applied","verified_improved"}:
            queue["proposals"][proposal_id]["status"]="reverted"
    return {"ok":True,"proposal_id":proposal_id,"restored":restored.get("restored") or []}
def _beta_pdf(x: float,a: float,b: float)->float:
    if x<=0 or x>=1:return 0.0
    return math.exp((a-1)*math.log(x)+(b-1)*math.log1p(-x)-math.lgamma(a)-math.lgamma(b)+math.lgamma(a+b))
def _beta_cdf(x: float,a: float,b: float,steps: int=400)->float:
    x=max(0.0,min(1.0,float(x)))
    if x<=0 or x>=1:return x
    h=x/steps; total=_beta_pdf(1e-7,a,b)+_beta_pdf(x,a,b)
    for i in range(1,steps):total+=(4 if i%2 else 2)*_beta_pdf(i*h,a,b)
    return max(0.0,min(1.0,total*h/3))
def _run_success(row: Mapping[str, Any]) -> bool:
    return str(row.get("status") or "").lower() in {"completed","delivered","done"}
def _success_rate(rows: Sequence[Mapping[str, Any]]) -> float:
    if not rows:
        return 0.5
    successes=sum(1 for row in rows if _run_success(row))
    return (successes+1)/(len(rows)+2)
def evaluate_applied_outcomes(ledger: Any, *, home: Path|None=None)->list[dict[str,Any]]:
    root=home or evolve_home_for_ledger(ledger); now=_now(); results=[]
    try:
        recover_stale_applications(root)
    except Exception:
        pass
    with _queue_locked(root,create=True) as queue:applied=[dict(p) for p in queue["proposals"].values() if str(p.get("status"))=="applied"]
    runs=_ledger_rows(ledger,"runs",limit=DEFAULT_OUTCOME_WINDOW_RUNS*6)
    runs=sorted(runs, key=lambda row: _parse_time(row.get("updated_at") or row.get("created_at")))
    for p in applied:
        scoped=[r for r in runs if _run_matches_proposal(r, p)]
        applied_at=_parse_time(p.get("applied_at") or p.get("created_at"))
        pre=[r for r in scoped if 0 < _parse_time(r.get("updated_at") or r.get("created_at")) < applied_at][-DEFAULT_OUTCOME_WINDOW_RUNS:]
        post=[r for r in scoped if applied_at <= _parse_time(r.get("updated_at") or r.get("created_at")) <= now and _parse_time(r.get("updated_at") or r.get("created_at")) <= applied_at + DEFAULT_OUTCOME_MAX_DAYS*86400][:DEFAULT_OUTCOME_WINDOW_RUNS]
        age_days=(now-applied_at)/86400 if applied_at else 0.0
        baseline=_success_rate(pre)
        if age_days > DEFAULT_OUTCOME_MAX_DAYS and len(post) < 2:
            state="expired"
            result={"proposal_id":p.get("id"),"state":state,"runs":len(post),"success_rate":round(_success_rate(post),4),"posterior_probability":0.0,"baseline_rate":round(baseline,4)}
            results.append(result)
            with _queue_locked(root,write=True,create=True) as queue:
                if p.get("id") in queue["proposals"] and str(queue["proposals"][p["id"]].get("status"))=="applied":
                    queue["proposals"][p["id"]]["status"]=state
            continue
        if len(post)<2:continue
        successes=sum(1 for row in post if _run_success(row)); rate=_success_rate(post)
        prob=1-_beta_cdf(baseline,successes+1,len(post)-successes+1)
        if prob>=.9 and rate>baseline:
            state="verified_improved"
        elif prob<.1 and rate<baseline:
            state="reverted"
        elif len(post)>=DEFAULT_OUTCOME_WINDOW_RUNS or age_days>DEFAULT_OUTCOME_MAX_DAYS:
            state="expired"
        else:
            state="applied"
        result={"proposal_id":p.get("id"),"state":state,"runs":len(post),"success_rate":round(rate,4),"posterior_probability":round(prob,4),"baseline_rate":round(baseline,4)};results.append(result)
        if state=="reverted":
            undo_proposal(ledger, str(p.get("id") or ""), home=root)
        elif state!="applied":
            with _queue_locked(root,write=True,create=True) as queue:
                if p.get("id") in queue["proposals"] and str(queue["proposals"][p["id"]].get("status"))=="applied":
                    queue["proposals"][p["id"]]["status"]=state
    return results
def format_briefing_lessons(*, repo_path: str, role: str="", formation: str="", paths: Sequence[str]=(), readonly: bool=False, home: Path|None=None, env: Mapping[str,str]|None=None)->list[str]:
    source=os.environ if env is None else env
    if readonly or is_evolve_disabled(source) or _env_truthy(source, ENV_HFLOW_REVIEW_WORKER):return []
    try:
        path=_queue_path(home)
        if path.is_symlink() or path.parent.is_symlink():
            return []
        queue=_merge_queue(json.loads(path.read_text(encoding="utf-8")))
    except (OSError,ValueError,TypeError):return []
    requested={str(p).replace("\\","/") for p in paths}; out=[]
    for lesson in queue["lessons"].values():
        if not isinstance(lesson,Mapping) or not lesson.get("active"):continue
        exp=_parse_time(lesson.get("expires_at"))
        if exp and exp<_now():continue
        if str(lesson.get("repo_path") or "") not in {"",str(repo_path)} or str(lesson.get("role") or "") not in {"",str(role)} or str(lesson.get("formation") or "") not in {"",str(formation)}:continue
        lpaths={str(p).replace("\\","/") for p in lesson.get("paths",[])}
        if lpaths and requested and not lpaths&requested:continue
        text=f"[{lesson.get('id','L-unknown')}] {str(lesson.get('text') or '').strip()} (verify: {str(lesson.get('hint') or 'check results').strip()})"
        if len("; ".join(out+[text]))>MAX_BRIEFING_LESSONS_CHARS:break
        out.append(text)
        if len(out)>=MAX_BRIEFING_LESSONS:break
    return out
def format_pending_hint(ledger: Any, *, home: Path|None=None)->str:
    count=int(list_proposals(ledger,home=home).get("pending_count") or 0);return f"{count} evolution proposal(s) pending review" if count else ""
def send_proposal_inbox_card(proposals: Sequence[Mapping[str,Any]], *, generation: str="1", project_path: str="", run_cmd: Any=None, plannotator_bin: str="")->dict[str,Any]:
    from .delivery import _call_run_cmd,_sanitize_choice_label
    visible=list(proposals)[:3];lines=["Evolution review proposals","","Select a proposal to inspect or dismiss.",""]
    for p in visible:lines.append(f"- {_sanitize_choice_label(str(p.get('summary') or p.get('kind') or p.get('id') or 'proposal'))}")
    if len(proposals)>3:lines.append(f"+{len(proposals)-3} more")
    lines.extend(["",":::question","Which evolution proposal should be reviewed?","- Review proposals","- Dismiss this reminder","Recommended: Review proposals",":::"])
    payload={"subject":"hflow evolution review","thread":EVOLVE_INBOX_THREAD,"body":"\n".join(lines),"idempotency_key":f"evolve-{generation}","project_path":project_path}
    proc=_call_run_cmd(run_cmd,[plannotator_bin or "plannotator","inbox","send_message","--json"],input_text=json.dumps(payload,ensure_ascii=False),timeout=5)
    return {"ok":proc.returncode==0,"sent":proc.returncode==0,"returncode":proc.returncode,"stderr":proc.stderr,"payload":payload}
def render_proposals_terminal(data: Mapping[str,Any])->str:
    ps=data.get("proposals",[]) if isinstance(data,Mapping) else []
    return "No pending evolution proposals." if not ps else "\n".join(f"{p.get('id','')} [{p.get('status','pending')}] {p.get('summary','')}" for p in ps if isinstance(p,Mapping))
def render_proposal_detail_terminal(data: Mapping[str,Any])->str:
    p=data.get("proposal",{}) if isinstance(data,Mapping) else {}
    return "Proposal not found." if not isinstance(p,Mapping) else "\n".join(f"{k}: {v}" for k,v in p.items())
def mark_backup_pruned(home: Path, op_id: str) -> bool:
    """Record a pruned backup inside queue.json (works even after the backup dir was deleted)."""
    updated = False
    meta_path = evolve_dir(home) / EVOLVE_BACKUPS_DIRNAME / op_id / "meta.json"
    if meta_path.exists():
        try:
            _assert_safe_under(meta_path, evolve_dir(home))
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            if isinstance(meta, dict):
                meta["pruned"] = True
                _atomic_json(meta_path, meta)
                updated = True
        except (OSError, ValueError, TypeError):
            pass
    try:
        with _queue_locked(home, write=True, create=False) as queue:
            backups = queue.setdefault("backups", {})
            entry = backups.get(op_id)
            if isinstance(entry, dict):
                entry["pruned"] = True
                entry["undo_unavailable"] = True
                updated = True
            elif op_id:
                backups[op_id] = {"op_id": op_id, "pruned": True, "undo_unavailable": True}
                updated = True
            for prop in queue.get("proposals", {}).values():
                if isinstance(prop, dict) and str(prop.get("backup_op_id") or "") == op_id:
                    prop["undo_unavailable"] = True
                    updated = True
    except (OSError, ValueError, TypeError):
        return updated
    return updated


def active_backup_op_ids(home: Path) -> set[str]:
    """Return backup op IDs still required for active applied/verified/applying proposals."""
    active_statuses = frozenset({"applied", "verified_improved", "applying", "recovery_failed"})
    out: set[str] = set()
    try:
        with _queue_locked(home, create=False) as queue:
            for prop in queue.get("proposals", {}).values():
                if not isinstance(prop, Mapping):
                    continue
                if str(prop.get("status") or "") not in active_statuses:
                    continue
                for key in ("backup_op_id", "apply_op_id"):
                    op_id = str(prop.get(key) or "").strip()
                    if op_id:
                        out.add(op_id)
    except (OSError, ValueError, TypeError):
        # Fail closed on unreadable queue.json: protect existing backups rather than deleting blindly.
        root = evolve_dir(home) / EVOLVE_BACKUPS_DIRNAME
        if root.is_dir():
            for child in root.iterdir():
                if child.is_dir():
                    out.add(child.name)
    return out
