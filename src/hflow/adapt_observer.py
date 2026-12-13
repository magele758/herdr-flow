"""Non-blocking in-flight passive observer for CLI drift, model, and error signals.

Zero extra tokens, zero blocking I/O, bounded drop-on-full queue. Never triggers
auto-trust/auto-nudge or sends prompts to workers.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import threading
import time
from typing import Any


DEFAULT_QUEUE_CAPACITY = 64


@dataclass(frozen=True)
class ObservationEvent:
    cli: str
    slot: str = ""
    attempt_id: str = ""
    run_id: str = ""
    signal_kind: str = ""  # model_served | flag_deprecation | dialect_banner | retirement_notice | model_missing | quota_signal | schema_change
    source: str = ""  # jsonl | stderr | screen
    requested_model: str = ""
    client_reported_model: str = ""
    provider_reported_model: str = ""
    scope_id: str = ""
    exit_code: int | None = None
    normalized_error: str = ""
    detail: str = ""
    observed_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {
            "cli": self.cli,
            "slot": self.slot,
            "attempt_id": self.attempt_id,
            "run_id": self.run_id,
            "signal_kind": self.signal_kind,
            "source": self.source,
            "requested_model": self.requested_model,
            "client_reported_model": self.client_reported_model,
            "provider_reported_model": self.provider_reported_model,
            "scope_id": self.scope_id,
            "exit_code": self.exit_code,
            "normalized_error": self.normalized_error,
            "detail": self.detail,
            "observed_at": self.observed_at,
        }


class InFlightObserver:
    """Thread-safe bounded passive observer shared across worker loops."""

    def __init__(self, maxsize: int = DEFAULT_QUEUE_CAPACITY) -> None:
        self._maxsize = max(1, int(maxsize))
        self._queue: deque[ObservationEvent] = deque()
        self._lock = threading.Lock()
        self._seen: set[tuple[str, str, str, str]] = set()
        self.dropped_count: int = 0

    def emit(self, event: ObservationEvent) -> bool:
        dedup_key = (event.attempt_id, event.signal_kind, event.source, event.detail or event.provider_reported_model or event.normalized_error)
        with self._lock:
            if dedup_key in self._seen:
                return False
            if len(self._queue) >= self._maxsize:
                self.dropped_count += 1
                return False
            self._seen.add(dedup_key)
            self._queue.append(event)
            return True

    def observe_jsonl_line(
        self,
        line: str,
        *,
        cli: str,
        slot: str = "",
        attempt_id: str = "",
        run_id: str = "",
        requested_model: str = "",
        scope_id: str = "",
    ) -> list[ObservationEvent]:
        return []

    def observe_text_chunk(
        self,
        text: str,
        *,
        cli: str,
        source: str = "screen",
        slot: str = "",
        attempt_id: str = "",
        run_id: str = "",
        requested_model: str = "",
        scope_id: str = "",
    ) -> list[ObservationEvent]:
        return []

    def drain(self, *, attempt_id: str | None = None) -> list[ObservationEvent]:
        with self._lock:
            if attempt_id is None:
                items = list(self._queue)
                self._queue.clear()
                return items
            matched = [e for e in self._queue if e.attempt_id == attempt_id]
            self._queue = deque(e for e in self._queue if e.attempt_id != attempt_id)
            return matched

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"queued": len(self._queue), "dropped": self.dropped_count, "maxsize": self._maxsize}


_GLOBAL_OBSERVER = InFlightObserver()


def get_global_observer() -> InFlightObserver:
    return _GLOBAL_OBSERVER
