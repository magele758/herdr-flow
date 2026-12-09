"""L1 event communication primitives."""

from __future__ import annotations

from dataclasses import dataclass, field
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Callable

from .contracts import Briefing, EventEmitter, EventEnvelope
from .ledger import Ledger

WAIT_EVENT_ALIASES: dict[str, list[str]] = {
    "ready": ["delivery.ready", "job.finished"], "mention": ["mention.sent"],
    "verdict": ["verdict.submitted"], "merged": ["merge.announced"],
    "next": ["next.published"], "finished": ["run.finished"],
    "selection": ["selection.decided"], "any": [],
}


def _hc_wakeup(terminal_id: str, pointer: str) -> bool:
    try:
        return subprocess.run(["hc", "send", "--if", "idle", terminal_id, pointer], timeout=5,
                              stdin=subprocess.DEVNULL, check=False, capture_output=True).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


@dataclass
class WaitResult:
    status: str
    events: list[EventEnvelope] = field(default_factory=list)
    cursor: int = 0
    unmet: list[str] = field(default_factory=list)
    diagnostics: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {"status": self.status, "events": [e.to_dict() for e in self.events],
                "cursor": self.cursor, "unmet": self.unmet, "diagnostics": self.diagnostics}


class EventComms:
    def __init__(self, ledger: Ledger, emitter: EventEmitter | None = None,
                 hc_wakeup_fn: Callable[[str, str], bool] | None = None, *, max_mentions_per_attempt: int = 50):
        self.ledger, self.emitter = ledger, emitter
        self.hc_wakeup_fn = hc_wakeup_fn or _hc_wakeup
        self.max_mentions_per_attempt = max_mentions_per_attempt

    def _emit(self, event: EventEnvelope) -> None:
        if self.emitter:
            self.emitter.emit(event.type, **event.to_dict())

    def publish_briefing(self, briefing: Briefing, *, actor: str = "coordinator") -> tuple[Path, EventEnvelope]:
        path = self.ledger.save_briefing(briefing)
        event = self.ledger.append_event(briefing.run_id, "briefing.ready", actor, task_id=briefing.task_id,
            attempt_id=briefing.attempt_id, subject_sha=briefing.base_sha, payload_ref=str(path), payload=briefing.to_dict())
        self._emit(event)
        return path, event

    def _wake(self, run_id: str, recipient: str, pointer: str) -> None:
        try:
            attempts = self.ledger.list_attempts(run_id)
            for attempt in attempts:
                if attempt.get("status") not in ("running", "active"):
                    continue
                if recipient not in (attempt.get("task_id"), attempt.get("role")):
                    continue
                tid = attempt.get("terminal_id")
                if tid:
                    threading.Thread(target=self.hc_wakeup_fn, args=(str(tid), pointer), daemon=True).start()
        except Exception:
            pass  # Wakeup is advisory; the event remains durable.

    def send_mention(self, run_id: str, *, actor: str, to: str, text: str, task_id: str = "",
        attempt_id: str = "", subject_sha: str = "", in_reply_to: str = "",
        artifact_refs: list[str] | None = None, wakeup: bool = True) -> EventEnvelope:
        if not to or not to.strip(): raise ValueError("to must be non-empty")
        if not text or not text.strip(): raise ValueError("text must be non-empty")
        text = text[:8000]
        if attempt_id:
            sent = sum(1 for e in self.ledger.list_events(run_id) if e.type == "mention.sent" and e.attempt_id == attempt_id)
            if sent >= self.max_mentions_per_attempt: raise ValueError("mention send limit exceeded for attempt")
        event = self.ledger.append_event(run_id, "mention.sent", actor, task_id=task_id, attempt_id=attempt_id,
            to=to, subject_sha=subject_sha, in_reply_to=in_reply_to,
            payload={"text": text, "artifact_refs": artifact_refs or []})
        self._emit(event)
        if wakeup:
            self._wake(run_id, to, f"hflow: mention {event.event_id} is ready; run hflow wait mention --after-seq {event.seq-1}")
        return event

    def ack_mention(self, run_id: str, event_id: str, *, actor: str) -> EventEnvelope:
        if self.ledger.is_event_acked(run_id, event_id, actor):
            prior = [e for e in self.ledger.list_events(run_id) if e.type == "mention.acked" and e.in_reply_to == event_id and e.actor == actor]
            if prior: return prior[-1]
        self.ledger.ack_event(run_id, event_id, actor)
        event = self.ledger.append_event(run_id, "mention.acked", actor, in_reply_to=event_id,
                                         event_id=f"mention-acked-{event_id}-{actor}")
        self._emit(event)
        return event

    def wait_for(self, run_id: str, *, for_event: str = "any", after_seq: int = 0,
        task_id: str | None = None, to: str | None = None, subject_sha: str | None = None,
        quorum: int = 1, wait_any: bool = False, timeout_secs: float = 60.0,
        poll_interval: float = 0.25, require_heterogeneous: bool = False,
        only_decision: str | None = None) -> WaitResult:
        names = [x.strip() for x in for_event.split(",") if x.strip()]
        types = [] if wait_any or "any" in names else list(dict.fromkeys(t for n in names for t in WAIT_EVENT_ALIASES.get(n, [n])))
        deadline = time.monotonic() + max(0, timeout_secs)
        cursor, found = after_seq, []
        while True:
            rows = self.ledger.list_events(run_id, after_seq=cursor, event_types=types or None,
                task_id=task_id, to=to, subject_sha=subject_sha)
            found.extend(rows)
            if rows: cursor = max(cursor, max(e.seq for e in rows))
            matches = [e for e in found if e.type == "verdict.submitted" and
                       (only_decision is None or e.payload.get("decision") == only_decision)] if "verdict" in names else found
            if quorum > 1 and "verdict" in names:
                distinct = {}
                for e in matches: distinct.setdefault(e.actor or e.task_id, e)
                matches = list(distinct.values())
                if require_heterogeneous:
                    families = {}
                    for e in matches: families.setdefault(e.payload.get("model_family", ""), e)
                    matches = list(families.values()) if "" not in families else []
            needed = 1 if wait_any or "any" in names else quorum
            if len(matches) >= needed: return WaitResult("matched", matches[:needed], cursor)
            terminal_rows = self.ledger.list_events(run_id, event_types=["run.finished"])
            terminal = bool(terminal_rows)
            if terminal and "finished" not in names:
                return WaitResult("impossible", found, cursor, diagnostics="run finished before condition was met")
            remaining = deadline - time.monotonic()
            if remaining <= 0: return WaitResult("timeout", matches, cursor)
            time.sleep(min(max(0.001, poll_interval), remaining))

    def announce_merge(self, run_id: str, *, operation_id: str, target_ref: str, before_sha: str,
        after_sha: str, included_tasks: list[str], manifest_refs: list[str] | None = None,
        actor: str = "coordinator", notify_active: bool = True) -> EventEnvelope:
        event = self.ledger.append_event(run_id, "merge.announced", actor, subject_sha=after_sha,
            payload={"operation_id": operation_id, "target_ref": target_ref, "before_sha": before_sha,
                     "after_sha": after_sha, "included_tasks": included_tasks, "manifest_refs": manifest_refs or []},
            event_id=f"merge-{operation_id}")
        self._emit(event)
        if notify_active:
            try:
                for a in self.ledger.list_attempts(run_id):
                    if a.get("status") in ("running", "active") and a.get("terminal_id"):
                        threading.Thread(target=self.hc_wakeup_fn, args=(a["terminal_id"], f"hflow: merge announced {after_sha}"), daemon=True).start()
            except Exception: pass
        return event

    def announce_pr(self, run_id: str, *, operation_id: str, target_ref: str, work_branch: str,
        pr_url: str, verified_sha: str, actor: str = "coordinator") -> EventEnvelope:
        event = self.ledger.append_event(run_id, "pr.opened", actor, subject_sha=verified_sha,
            payload={"operation_id": operation_id, "target_ref": target_ref, "work_branch": work_branch,
                     "pr_url": pr_url, "verified_sha": verified_sha}, event_id=f"pr-{operation_id}")
        self._emit(event)
        return event
