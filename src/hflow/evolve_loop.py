"""Deterministic post-run review and human-gated evolution state machine."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import time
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
MAX_BRIEFING_LESSONS = 3
MAX_BRIEFING_LESSONS_CHARS = 600
_NON_TERMINAL = frozenset({"awaiting_closeout","pending","plan_ready","needs_fix","pr_waiting","running","paused","planned","preflight"})
_TERMINAL = frozenset({"completed","failed","blocked","cancelled","delivered","done","error","aborted"})

def evolve_dir(home: Path | None = None) -> Path:
    return (Path(home) if home is not None else hflow_home()) / "evolve"

def evolve_home_for_ledger(ledger: Any) -> Path:
    value = getattr(ledger, "db_path", None)
    return Path(value).resolve().parent if value else hflow_home()

def resolve_notify_mode(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    raw = str(source.get(ENV_HFLOW_EVOLVE_NOTIFY) or "").strip().lower()
    return raw if raw in EVOLVE_NOTIFY_MODES else DEFAULT_EVOLVE_NOTIFY

def is_evolve_disabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(ENV_HFLOW_DISABLE_EVOLVE) or "").strip().lower() in {"1","true","yes","on"}

def should_suppress_post_run_review(*, env: Mapping[str, str] | None = None, dry_run: bool = False, origin: str = "") -> tuple[bool, str]:
    source = os.environ if env is None else env
    checks = ((is_evolve_disabled(source),"disabled"), (str(source.get(ENV_HFLOW_WORKER) or "")=="1","worker"),
              (str(source.get(ENV_HFLOW_REVIEW_WORKER) or "")=="1","review_worker"),
              (str(source.get(ENV_HFLOW_SELFTEST) or "")=="1","selftest"), (bool(dry_run),"dry_run"),
              (str(origin or "").strip().lower()=="evolution","origin"))
    for matched, reason in checks:
        if matched: return True, reason
    return False, ""

def _queue_path(home: Path | None) -> Path: return evolve_dir(home) / EVOLVE_QUEUE_FILENAME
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
    if not path.exists(): return _default_queue()
    try: return _merge_queue(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, ValueError, TypeError): return _default_queue()
def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    os.replace(temp, path)
@contextmanager
def _queue_locked(home: Path | None, *, write: bool = False, create: bool = False) -> Iterator[dict[str, Any]]:
    directory = evolve_dir(home)
    if create or write: directory.mkdir(parents=True, exist_ok=True)
    lock_path = directory / "queue.lock"
    if not lock_path.exists() and not (create or write):
        yield _default_queue(); return
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        data = _load_queue_unlocked(home)
        try: yield data
        finally:
            if write: _atomic_json(_queue_path(home), _merge_queue(data))
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
def _now() -> float: return time.time()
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
            with connect() as db:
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
def _run_metrics(ledger: Any, run_id: str, run: Mapping[str,Any]|None=None) -> dict[str,Any]:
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
    stale_pins=0
    try:
        cfg_path=Path(getattr(ledger,"db_path","")).resolve().parent/"config.json"
        cfg=json.loads(cfg_path.read_text(encoding="utf-8")) if cfg_path.exists() else {}
        stack=cfg.get("model_stack",cfg) if isinstance(cfg,dict) else {}
        pins=stack.get("pins",{}) if isinstance(stack,dict) else {}
        catalog=stack.get("catalog",{}) if isinstance(stack,dict) else {}
        if isinstance(pins,dict):
            for pin in pins.values():
                if isinstance(pin,dict) and (pin.get("stale") or pin.get("expired") or pin.get("active") is False): stale_pins+=1
                elif isinstance(pin,str) and isinstance(catalog,dict) and pin not in catalog: stale_pins+=1
        elif isinstance(pins,list): stale_pins=sum(1 for pin in pins if isinstance(pin,dict) and (pin.get("stale") or pin.get("expired") or pin.get("active") is False))
    except (OSError,ValueError,TypeError):
        stale_pins=0
    return {"run_id":run_id,"wall_duration_secs":round(wall,3),"attempt_count":len(attempts),
            "wasted_retries":len(retry),"wasted_retry_secs":round(sum(float(e.get("duration_secs") or e.get("duration") or 0) for e in retry),3),
            "failover_count":len(failovers),"qa_rounds":len(qa),"qa_exhausted":any("exhaust" in str(e.get("type") or "").lower() for e in events),
            "parallel_utilization":round(min(1.0, len(slots or attempts) / max(1, len(attempts))),3),
            "duplicate_briefing_items":len(texts)-len(set(texts)) if texts else 0,"stale_pins":stale_pins,"execution_ok":ok,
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
def analyze_run_evolution(ledger: Any, *, run_id: str="", batch_id: str="", repo_path: str="", formation: str="", terminal_status: str="", days: int=7, limit: int=200, include_live: bool=False) -> dict[str,Any]:
    runs=_ledger_rows(ledger,"runs",limit=limit)
    if run_id:
        selected=next((r for r in runs if str(r.get("run_id"))==run_id),None)
        if selected is None: selected=getattr(ledger,"get_run",lambda _x:None)(run_id) or {"run_id":run_id,"repo_path":repo_path,"status":terminal_status}
        runs=[selected]
    elif repo_path: runs=[r for r in runs if str(r.get("repo_path") or "")==repo_path]
    if not include_live: runs=[r for r in runs if str(r.get("status") or "").lower() not in _NON_TERMINAL]
    cutoff=_now()-max(0,int(days))*86400
    runs=[r for r in runs if not _parse_time(r.get("updated_at") or r.get("created_at")) or _parse_time(r.get("updated_at") or r.get("created_at"))>=cutoff]
    metrics=[_run_metrics(ledger,str(r.get("run_id") or ""),r) for r in runs if str(r.get("run_id") or "")]
    current=next((m for m in metrics if m["run_id"]==run_id),metrics[0] if metrics else _run_metrics(ledger,run_id,{"run_id":run_id,"repo_path":repo_path,"status":terminal_status}))
    signals=[]
    def recurring(kind: str,matches: list[dict[str,Any]],threshold: int=3,key: str=""):
        if len(matches)<threshold:return
        stable=key or kind; score,breakdown=_impact(kind)
        signals.append({"kind":kind,"signal":kind,"key":stable,"scope":repo_path or current.get("repo_path",""),"count":len(matches),"impact_score":score,"impact_breakdown":breakdown,"summary":f"{kind.replace('_',' ')} recurring across {len(matches)} runs","evidence":[m["run_id"] for m in matches]})
    recurring("wasted_retry",[m for m in metrics if m["wasted_retries"]>0])
    recurring("qa_churn",[m for m in metrics if m["qa_rounds"]>=3 or m["qa_exhausted"]])
    recurring("runner_failover",[m for m in metrics if m["failover_count"]>0])
    stale=[m for m in metrics if m.get("stale_pins",0)>0]
    recurring("stale_pin",stale,1)
    duplicates=[m for m in metrics if m["duplicate_briefing_items"]>0]
    if len(duplicates)>=3 or (metrics and sum(m["duplicate_briefing_items"] for m in metrics)/max(1,len(metrics))>=.3): recurring("briefing_rule_gap",duplicates,1)
    incidents=_ledger_rows(ledger,"incidents",limit=limit); run_ids={str(r.get("run_id")) for r in runs}
    for inc in incidents:
        if str(inc.get("status") or "open").lower()!="open" or not str(inc.get("run_id") or "") or str(inc.get("run_id")) not in run_ids: continue
        if _parse_time(inc.get("last_seen_at")) < _now()-14*86400 or str(inc.get("category") or "").lower() in {"quota","auth_or_quota"}: continue
        fp=str(inc.get("fingerprint") or inc.get("incident_id") or "incident"); key=f"incident:{fp}:{inc.get('category','')}"
        score,breakdown=_impact("incident",inc)
        signals.append({"kind":"incident","signal":"incident","key":key,"scope":repo_path or current.get("repo_path",""),"incident_id":inc.get("incident_id"),"summary":str(inc.get("resolution_hint") or inc.get("excerpt_redacted") or inc.get("category") or "Open incident")[:240],"count":int(inc.get("count") or 1),"priority":"high","impact_score":score,"impact_breakdown":breakdown})
    return {"run_id":run_id,"batch_id":batch_id,"repo_path":repo_path or current.get("repo_path",""),"formation":formation or current.get("formation",""),"metrics":current,"runs":metrics,"signals":signals,"positive_signals":current.get("positive_signals",[]),"evidence_packet":{"metrics":current,"runs":metrics,"signals":signals}}
def _reject_constant(value: str) -> Any: raise ValueError(f"invalid JSON constant: {value}")
def _pairs_no_duplicates(pairs: list[tuple[str,Any]]) -> dict[str,Any]:
    result={}
    for key,value in pairs:
        if key in result: raise ValueError(f"duplicate JSON key: {key}")
        result[key]=value
    return result
def parse_and_validate_review_json(raw_text: str, evidence_packet: Mapping[str,Any]) -> dict[str,Any]:
    value=json.loads(raw_text,object_pairs_hook=_pairs_no_duplicates,parse_constant=_reject_constant)
    if not isinstance(value,dict) or value.get("schema")!=EVOLVE_REVIEW_SCHEMA: raise ValueError("review JSON must use evo.review/1")
    findings=value.get("findings")
    if not isinstance(findings,list): raise ValueError("findings must be a list")
    packet_items=evidence_packet.get("evidence",[]) if isinstance(evidence_packet,Mapping) else []
    packet={str(x["id"]):str(x.get("excerpt") or x.get("quote") or "") for x in packet_items if isinstance(x,Mapping) and x.get("id") is not None}
    clean=[]
    for item in findings:
        if not isinstance(item,dict) or not isinstance(item.get("evidence"),list) or not item.get("evidence") or not isinstance(item.get("counter_evidence"),list) or not item.get("counter_evidence"): continue
        if any(not isinstance(e,Mapping) or str(e.get("id")) not in packet or str(e.get("quote") or "") not in packet[str(e.get("id"))] for e in item["evidence"]): continue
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
    status=str(terminal_status or closeout_status or "").lower()
    if status in _NON_TERMINAL or (status and status not in _TERMINAL): return {"reviewed":False,"skipped":True,"reason":"non_terminal"}
    analysis=analyze_run_evolution(ledger,run_id=run_id,batch_id=batch_id,repo_path=repo_path,formation=formation,terminal_status=terminal_status)
    idem=hashlib.sha256(_canonical({"run_id":run_id,"batch_id":batch_id,"delivery_id":delivery_id,"analysis":analysis}).encode()).hexdigest()
    home=evolve_home_for_ledger(ledger)
    with _queue_locked(home,write=True,create=True) as queue:
        if idem in queue["reviews"]: return {"reviewed":False,"deduped":True,"idempotency_key":idem}
        queue["reviews"][idem]={"idempotency_key":idem,"run_id":run_id,"created_at":_now(),"analysis":analysis}
        if len(queue["reviews"]) > 200:
            old=sorted(queue["reviews"].items(), key=lambda item: float(item[1].get("created_at") or 0))
            for key,_ in old[:-200]: queue["reviews"].pop(key, None)
        surfaced=[]; existing=queue["proposals"]
        for signal in analysis.get("signals",[])[:DEFAULT_MAX_NEW_PROPOSALS]:
            pid=_stable_proposal_id(signal.get("kind","finding"),signal.get("signal",""),signal.get("key",""),signal.get("scope",""))
            if pid in existing or signal.get("key") in queue.get("dismissed_keys",[]): continue
            if len(_pending(queue))+len(surfaced)>=DEFAULT_MAX_PENDING_PROPOSALS: break
            p={"id":pid,"kind":signal.get("kind","finding"),"signal":signal.get("signal",""),"key":signal.get("key",""),"scope":signal.get("scope",""),"summary":signal.get("summary",""),"evidence":signal.get("evidence",[]),"impact_score":signal.get("impact_score",0.0),"impact_breakdown":signal.get("impact_breakdown",{}),"status":"pending","created_at":_now(),"last_seen_at":_now(),"quota_only":False}
            existing[pid]=p; surfaced.append(p)
        pending=_pending(queue); actionable=[p for p in pending if not p.get("quota_only")]
        if actionable and stderr_fn: stderr_fn(f"evolve review: {len(actionable)} pending proposal(s)")
        mode=resolve_notify_mode(env); note=queue["notifications"]; now=_now()
        history=note.get("history") if isinstance(note.get("history"),list) else []
        previous=history[-1] if history and isinstance(history[-1],dict) else {}
        previous_keys=set(previous.get("keys") or [])
        current_keys={str(p.get("id")) for p in actionable}
        eligible=not history or bool(current_keys-previous_keys) or len(actionable)>=2*max(1,int(previous.get("count") or 1)) or now-float(note.get("last_sent_at") or 0)>=EVOLVE_INBOX_REMIND_SECS
        notify=bool(actionable) and eligible and mode=="inbox" and not delivery_inbox_sent and now>=float(note.get("retry_after") or 0) and now-float(note.get("last_sent_at") or 0)>=EVOLVE_INBOX_COOLDOWN_SECS
        if notify:
            try:
                sender=send_inbox_fn or send_proposal_inbox_card
                result=sender(actionable[:EVOLVE_INBOX_MAX_ITEMS],generation=idem,project_path=repo_path,run_cmd=run_cmd,plannotator_bin=plannotator_bin)
                if result.get("ok",result.get("sent",False)): note["last_sent_at"]=now; note["retry_after"]=0.0; note.setdefault("history",[]).append({"at":now,"generation":idem,"count":len(actionable),"keys":sorted(current_keys)})
                else: note["retry_after"]=now+EVOLVE_INBOX_RETRY_SECS
            except Exception: note["retry_after"]=now+EVOLVE_INBOX_RETRY_SECS
        return {"reviewed":True,"idempotency_key":idem,"analysis":analysis,"proposals":surfaced,"pending":pending,"notified":notify}
def run_explicit_review(ledger: Any, *, run_id: str="", repo_path: str="", use_llm: bool=False, runner: str="auto", plan: bool=False, source_repo: Path|None=None, timeout_secs: int=300) -> dict[str,Any]:
    report=analyze_run_evolution(ledger,run_id=run_id,repo_path=repo_path)
    if plan or not use_llm:return {"ok":True,"plan":bool(plan),"layer_a":report,"findings":report.get("signals",[])}
    try:
        from . import retro
        result=retro.run_retro_agent(ledger,report,{"retro_dir":str(evolve_dir(evolve_home_for_ledger(ledger)))},mode="review",runner=runner,source_repo=source_repo,timeout_secs=timeout_secs)
        raw=str(result.get("review") or result.get("content") or "")
        return parse_and_validate_review_json(raw,report.get("evidence_packet",{})) if raw else result
    except Exception as exc:return {"ok":False,"error":str(exc),"layer_a":report}
def list_proposals(ledger: Any, *, include_all: bool=False, home: Path|None=None) -> dict[str,Any]:
    with _queue_locked(home or evolve_home_for_ledger(ledger),write=True,create=True) as queue:
        proposals=list(queue.get("proposals",{}).values()); proposals=proposals if include_all else [p for p in proposals if str(p.get("status") or "pending") in {"pending","snoozed"}]
        proposals.sort(key=lambda p:(-float(p.get("impact_score") or 0),str(p.get("id") or "")))
        return {"schema_version":1,"proposals":proposals,"pending_count":len(_pending(queue))}
def inspect_proposal(ledger: Any, proposal_id: str, *, home: Path|None=None) -> dict[str,Any]:
    with _queue_locked(home or evolve_home_for_ledger(ledger),create=True) as queue:return {"proposal":queue.get("proposals",{}).get(proposal_id),"found":proposal_id in queue.get("proposals",{})}
def _backup_path(home: Path,op_id: str)->Path:return evolve_dir(home)/EVOLVE_BACKUPS_DIRNAME/op_id
def _make_backup(home: Path,op_id: str,files: Sequence[Path])->dict[str,Any]:
    root=_backup_path(home,op_id); root.mkdir(parents=True,exist_ok=True); records=[]
    for src in files:
        if src.exists() and src.is_file():
            dest=root/"files"/str(len(records)); dest.parent.mkdir(parents=True,exist_ok=True); shutil.copy2(src,dest)
            records.append({"source":str(src),"backup":str(dest),"sha256":hashlib.sha256(src.read_bytes()).hexdigest()})
    meta={"op_id":op_id,"files":records,"created_at":_now(),"pruned":False}; _atomic_json(root/"meta.json",meta); return meta
def approve_proposal(ledger: Any, proposal_id: str, *, plan: bool=False, out_dir: str="", actor: str="user", home: Path|None=None, which: Callable[[str],str|None]|None=None, run_cmd: Any=None)->dict[str,Any]:
    root=home or evolve_home_for_ledger(ledger)
    if plan:return {"ok":True,"plan":True,"proposal_id":proposal_id}
    with _queue_locked(root,create=True) as queue: proposal=queue.get("proposals",{}).get(proposal_id)
    if not proposal:return {"ok":False,"error":"proposal_not_found","proposal_id":proposal_id}
    op_id="op-"+hashlib.sha256((proposal_id+str(_now())).encode()).hexdigest()[:12]; result={"ok":True,"proposal_id":proposal_id,"op_id":op_id,"actor":actor}; kind=str(proposal.get("kind") or "")
    try:
        if kind=="lesson":
            text=str(proposal.get("text") or proposal.get("summary") or ""); lid=proposal.get("lesson_id") or _lesson_id(text,str(proposal.get("hint") or ""))
            with _queue_locked(root,write=True,create=True) as queue:
                queue["lessons"][lid]={"id":lid,"text":text,"hint":str(proposal.get("hint") or "verify focused tests"),"repo_path":proposal.get("repo_path") or proposal.get("scope") or "","role":proposal.get("role") or "","formation":proposal.get("formation") or "","paths":list(proposal.get("paths") or []),"active":True,"created_at":_now()}
                queue["proposals"][proposal_id].update({"status":"applied","backup_op_id":op_id,"lesson_id":lid,"applied_at":_now()})
            return result|{"lesson_id":lid}
        if kind=="fixture":
            from . import selftest
            path=selftest.export_incident_fixture(ledger,str(proposal.get("incident_id") or ""),Path(out_dir or root/"fixtures")); _make_backup(root,op_id,[Path(path)]); result["path"]=str(path)
        elif kind=="evolve_apply":
            from . import selftest
            result["apply"]=selftest.apply_local_evolution(ledger,which=which,run_cmd=run_cmd); _make_backup(root,op_id,[])
        elif kind == "rule":
            pack=str(proposal.get("pack") or proposal.get("pack_name") or "").strip()
            if not pack or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for ch in pack):
                return {"ok":False,"error":"invalid_rule_pack"}
            target=Path(proposal.get("rules_dir") or (root/"rules"))/pack/"rule.json"
            payload=proposal.get("rule") or proposal.get("data")
            if not isinstance(payload,dict): return {"ok":False,"error":"invalid_rule_payload"}
            _make_backup(root,op_id,[target])
            target.parent.mkdir(parents=True,exist_ok=True)
            temp=target.with_name(f".{target.name}.{time.time_ns()}.tmp")
            temp.write_text(json.dumps(payload,ensure_ascii=False,sort_keys=True,indent=2)+"\n",encoding="utf-8")
            os.replace(temp,target); result["path"]=str(target)
        elif kind in {"config_fix","code_fix"}: result["command"]=str(proposal.get("command") or "")
        else:return {"ok":False,"error":"unsupported_proposal_kind","kind":kind}
    except Exception as exc:return {"ok":False,"error":str(exc),"proposal_id":proposal_id}
    with _queue_locked(root,write=True,create=True) as queue:
        queue["proposals"][proposal_id].update({"status":"applied","backup_op_id":op_id,"applied_at":_now()}); queue.setdefault("backups",{})[op_id]={"op_id":op_id,"created_at":_now()}
    return result
def snooze_proposal(ledger: Any, proposal_id: str, *, days: int=DEFAULT_SNOOZE_DAYS, reason: str="", plan: bool=False, actor: str="user", home: Path|None=None)->dict[str,Any]:
    if plan:return {"ok":True,"plan":True,"proposal_id":proposal_id,"days":days}
    with _queue_locked(home or evolve_home_for_ledger(ledger),write=True,create=True) as queue:
        p=queue.get("proposals",{}).get(proposal_id)
        if not p:return {"ok":False,"error":"proposal_not_found"}
        p.update({"status":"snoozed","snooze_until":_now()+max(0,int(days))*86400,"snooze_reason":reason,"actor":actor})
    return {"ok":True,"proposal_id":proposal_id}
def dismiss_proposal(ledger: Any, proposal_id: str, *, reason: str="", plan: bool=False, actor: str="user", home: Path|None=None)->dict[str,Any]:
    if plan:return {"ok":True,"plan":True,"proposal_id":proposal_id}
    root=home or evolve_home_for_ledger(ledger)
    with _queue_locked(root,write=True,create=True) as queue:
        p=queue.get("proposals",{}).get(proposal_id)
        if not p:return {"ok":False,"error":"proposal_not_found"}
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
                with connect() as db:
                    db.execute("UPDATE incidents SET status = 'ignored' WHERE fingerprint = ?",(fingerprint,))
                    db.commit()
        except Exception: pass
    return {"ok":True,"proposal_id":proposal_id,"ignored_incidents":ids}
def undo_proposal(ledger: Any, proposal_id: str, *, plan: bool=False, actor: str="user", home: Path|None=None)->dict[str,Any]:
    root=home or evolve_home_for_ledger(ledger)
    if plan:return {"ok":True,"plan":True,"proposal_id":proposal_id}
    with _queue_locked(root,create=True) as queue:
        p=queue.get("proposals",{}).get(proposal_id)
        if not p:return {"ok":False,"error":"proposal_not_found"}
        op_id=str(p.get("backup_op_id") or ""); lid=str(p.get("lesson_id") or "")
    if lid:
        with _queue_locked(root,write=True,create=True) as queue:
            if lid in queue["lessons"]:queue["lessons"][lid]["active"]=False
            queue["proposals"][proposal_id]["status"]="reverted"
        return {"ok":True,"proposal_id":proposal_id,"lesson_disabled":lid}
    meta_path=_backup_path(root,op_id)/"meta.json"
    if not meta_path.exists():return {"ok":False,"error":"backup_not_found"}
    try:meta=json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError,ValueError):return {"ok":False,"error":"invalid_backup"}
    restored=[]
    for item in meta.get("files",[]):
        src,backup=Path(item.get("source","")),Path(item.get("backup",""))
        if src.exists() and hashlib.sha256(src.read_bytes()).hexdigest()!=item.get("sha256"):return {"ok":False,"error":"modified_externally","path":str(src)}
        if backup.exists():src.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(backup,src);restored.append(str(src))
    with _queue_locked(root,write=True,create=True) as queue:queue["proposals"][proposal_id]["status"]="reverted"
    return {"ok":True,"proposal_id":proposal_id,"restored":restored}
def _beta_pdf(x: float,a: float,b: float)->float:
    if x<=0 or x>=1:return 0.0
    return math.exp((a-1)*math.log(x)+(b-1)*math.log1p(-x)-math.lgamma(a)-math.lgamma(b)+math.lgamma(a+b))
def _beta_cdf(x: float,a: float,b: float,steps: int=400)->float:
    x=max(0.0,min(1.0,float(x)))
    if x<=0 or x>=1:return x
    h=x/steps; total=_beta_pdf(1e-7,a,b)+_beta_pdf(x,a,b)
    for i in range(1,steps):total+=(4 if i%2 else 2)*_beta_pdf(i*h,a,b)
    return max(0.0,min(1.0,total*h/3))
def evaluate_applied_outcomes(ledger: Any, *, home: Path|None=None)->list[dict[str,Any]]:
    root=home or evolve_home_for_ledger(ledger); now=_now(); results=[]
    with _queue_locked(root,create=True) as queue:applied=[p for p in queue["proposals"].values() if str(p.get("status"))=="applied"]
    runs=_ledger_rows(ledger,"runs",limit=DEFAULT_OUTCOME_WINDOW_RUNS*3)
    for p in applied:
        applied_at=_parse_time(p.get("applied_at") or p.get("created_at")); cand=[r for r in runs if _parse_time(r.get("updated_at") or r.get("created_at"))>=applied_at and _parse_time(r.get("updated_at") or r.get("created_at"))<=now]
        cand=cand[:DEFAULT_OUTCOME_WINDOW_RUNS]
        if len(cand)<2:continue
        successes=sum(str(r.get("status") or "").lower() in {"completed","delivered","done"} for r in cand); rate=(successes+1)/(len(cand)+2); baseline=min(rate,.5); prob=1-_beta_cdf(baseline,successes+1,len(cand)-successes+1)
        state="verified_improved" if prob>=.9 and rate>baseline else ("reverted" if prob<.1 else ("expired" if len(cand)>=DEFAULT_OUTCOME_WINDOW_RUNS else "applied"))
        result={"proposal_id":p.get("id"),"state":state,"runs":len(cand),"success_rate":round(rate,4),"posterior_probability":round(prob,4),"baseline_rate":baseline};results.append(result)
        if state!="applied":
            with _queue_locked(root,write=True,create=True) as queue:
                if p.get("id") in queue["proposals"]:queue["proposals"][p["id"]]["status"]=state
    return results
def format_briefing_lessons(*, repo_path: str, role: str="", formation: str="", paths: Sequence[str]=(), readonly: bool=False, home: Path|None=None, env: Mapping[str,str]|None=None)->list[str]:
    source=os.environ if env is None else env
    if readonly or is_evolve_disabled(source) or str(source.get(ENV_HFLOW_REVIEW_WORKER) or "")=="1":return []
    try:queue=_merge_queue(json.loads(_queue_path(home).read_text(encoding="utf-8")))
    except (OSError,ValueError,TypeError):return []
    requested={str(p).replace("\\\\","/") for p in paths}; out=[]
    for lesson in queue["lessons"].values():
        if not isinstance(lesson,Mapping) or not lesson.get("active"):continue
        exp=_parse_time(lesson.get("expires_at"))
        if exp and exp<_now():continue
        if str(lesson.get("repo_path") or "") not in {"",str(repo_path)} or str(lesson.get("role") or "") not in {"",str(role)} or str(lesson.get("formation") or "") not in {"",str(formation)}:continue
        lpaths={str(p).replace("\\\\","/") for p in lesson.get("paths",[])}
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
def mark_backup_pruned(home: Path, op_id: str)->bool:
    path=_queue_path(home).parent/EVOLVE_BACKUPS_DIRNAME/op_id/"meta.json"
    if not path.exists():return False
    try:meta=json.loads(path.read_text(encoding="utf-8"))
    except (OSError,ValueError):return False
    meta["pruned"]=True;_atomic_json(path,meta);return True
def active_backup_op_ids(home: Path)->set[str]:
    root=evolve_dir(home)/EVOLVE_BACKUPS_DIRNAME
    if not root.is_dir():return set()
    out=set()
    for p in root.iterdir():
        if not p.is_dir():continue
        try:
            if not json.loads((p/"meta.json").read_text(encoding="utf-8")).get("pruned"):out.add(p.name)
        except (OSError,ValueError,TypeError):continue
    return out
