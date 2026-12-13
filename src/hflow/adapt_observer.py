"""Non-blocking in-flight passive observer for CLI drift, model, and error signals.

Zero extra tokens, zero blocking I/O, bounded drop-on-full queue. Never triggers
auto-trust/auto-nudge or sends prompts to workers.
"""

from __future__ import annotations

from collections import OrderedDict, deque
from dataclasses import dataclass, field
import json
import re
import threading
import time
from typing import Any, Iterator


DEFAULT_QUEUE_CAPACITY = 64

_MAX_DETAIL_CHARS = 320
_MAX_DIAGNOSTIC_LINE = 1024
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_CODE_FENCE = re.compile(r"^(?P<fence>`{3,}|~{3,})")
_FLAG = r"(?<![\w-])(?:--[\w][\w-]*|-[a-zA-Z])(?![\w-])"
_DEPRECATED_FLAG = re.compile(
    rf"\b(?:flag[_ -]deprecat(?:ion|ed)|deprecated[_ -]flag|cli_flag_deprecation)\b"
    rf"|\bdeprecated\s+(?:option|argument)\b"
    rf"|\b(?:flag|option|argument)\s+[\w'\x22`-]+\s+(?:is\s+)?deprecated\b"
    rf"|{_FLAG}['\x22`]?\s*(?:<[^>]*>\s*)?(?:[\[(]\s*)?(?:(?:is|was)\s+)?deprecated\b"
    rf"|\bdeprecated\b[\s:]+['\x22`]?{_FLAG}",
    re.IGNORECASE,
)
_DEPRECATED_WARNING = re.compile(
    r"^(?:(?:warning|warn)\s*:\s*.*\bdeprecated\b|deprecated\b)",
    re.IGNORECASE,
)
_LEGACY_CONFIG_WARNING = re.compile(
    r"^deprecated\.\s+override a legacy configuration key\b",
    re.IGNORECASE,
)
_DIALECT_BANNER = re.compile(
    r"^tip:\s*cursor cli is now grok build\b",
    re.IGNORECASE,
)
_RETIREMENT = re.compile(
    r"\b(?:(?:deprecated|retired|retiring|sunsetting)\s+model\b|model\s+retirement\b)"
    r"|(?<![\w-])model(?![\w-]).{0,100}?\b(?:retired|retiring|will\s+retire|(?:is|will\s+be)\s+deprecated"
    r"|will\s+(?:be\s+)?sunset|scheduled\s+for\s+retirement|end[- ]of[- ]life)\b",
    re.IGNORECASE,
)
_CLAP_ERROR = re.compile(
    r"^error:\s*(?:unexpected argument ['\x22`].+?['\x22`] found\b"
    r"|invalid value ['\x22`].*?['\x22`] for (?:['\x22`].+?['\x22`]|-\S+))",
    re.IGNORECASE,
)
_MODEL_MISSING = re.compile(
    r"\b(?:(?:model[_ -](?:not[_ -]found|retired|unavailable|not[_ -]supported)"
    r"|(?:invalid|unknown|unsupported|retired)[_ -]model)"
    r"|(?:no\s+such|unrecognized)\s+model"
    r"|model\s+(?:['\x22`]?[\w./:@-]+['\x22`]?\s+)?"
    r"(?:not\s+found|(?:is\s+)?not\s+(?:available|supported)|"
    r"does\s+not\s+exist|(?:has\s+been\s+)?retired))\b",
    re.IGNORECASE,
)
_QUOTA = re.compile(
    r"\b(?:429|too\s+many\s+requests|rate[_ -]?limit(?:ed|[_ -](?:error|exceeded|reached|hit))?"
    r"|(?:quota|usage\s+limit)[_ -](?:exceeded|exhausted|reached)"
    r"|(?:insufficient|exhausted)[_ -](?:your\s+)?quota|resource_exhausted)\b",
    re.IGNORECASE,
)
_SCHEMA_ERROR = re.compile(
    r"\b(?:schema[_ -](?:change|mismatch|error)|(?:invalid|unsupported)[_ -]schema"
    r"|unknown[_ -]field|invalid[_ -]type|unexpected[_ -]argument|invalid[_ -]value)\b",
    re.IGNORECASE,
)
_DRIFT_PATTERNS = (
    ("flag_deprecation", _DEPRECATED_FLAG),
    ("flag_deprecation", _DEPRECATED_WARNING),
    ("model_missing", _MODEL_MISSING),
    ("quota_signal", _QUOTA),
    ("schema_change", _SCHEMA_ERROR),
)
_QUOTA_KINDS = frozenset({
    "rate_limit", "rate_limit_event",
    "rate_limit_error", "rate_limit_warning", "rate_limit_exceeded",
    "quota_signal", "quota_exceeded",
})
_ERROR_KINDS = _QUOTA_KINDS | {
    "error", "warning", "turn.failed", "model_missing", "model_not_found",
    "flag_deprecation", "schema_change",
}
_ERROR_FIELDS = (
    "type", "subtype", "code", "status", "status_code", "statusCode",
    "error_code", "message", "reason", "detail",
)
_SCREEN_DIAGNOSTIC = re.compile(
    r"^(?:warning|warn|notice|error):\s*",
    re.IGNORECASE,
)


def _record(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _string(value: Any) -> str:
    return value.strip() if isinstance(value, str) else ""


def _detail(value: str) -> str:
    return " ".join(value[:_MAX_DIAGNOSTIC_LINE].split())[:_MAX_DETAIL_CHARS]


def _model_name(value: Any) -> str:
    if not isinstance(value, dict):
        return _string(value)
    model = _string(value.get("id") or value.get("model_id") or value.get("modelId") or value.get("slug"))
    provider = _string(value.get("provider"))
    return f"{provider}/{model}" if model and provider and not model.startswith(provider + "/") else model


def _model_signal(value: Any, path: str, *, served: bool = False) -> dict[str, str]:
    model = _model_name(value)
    if model:
        model_field = "provider_reported_model" if served else "client_reported_model"
        # Preserve both observations when init and serving report the same model.
        detail = f"served model: {model}" if served else f"client model: {model}"
        return {"signal_kind": "model_served", "detail": detail, model_field: model}
    return {"signal_kind": "schema_change", "detail": f"{path}: invalid model metadata"}


def _error_parts(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield _detail(value)
    elif isinstance(value, int) and not isinstance(value, bool):
        yield str(value)
    elif isinstance(value, dict):
        for field in _ERROR_FIELDS:
            field_value = value.get(field)
            if isinstance(field_value, (str, int)):
                yield from _error_parts(field_value)
        error = value.get("error")
        if isinstance(error, dict):
            for field in _ERROR_FIELDS:
                field_value = error.get(field)
                if isinstance(field_value, (str, int)):
                    yield from _error_parts(field_value)
        elif isinstance(error, str):
            yield _detail(error)


def _error_signals(kind: str, record: dict[str, Any]) -> Iterator[dict[str, str]]:
    if kind == "result":
        # The result field is final assistant text, even on a failed stream.
        errors = record.get("errors")
        values = [record.get("subtype"), record.get("error")]
        if isinstance(errors, list):
            values.extend(errors)
    else:
        values = [record, record.get("payload")]
    parts = dict.fromkeys(part for value in values for part in _error_parts(value) if part)
    evidence = " ".join(dict.fromkeys((kind, *parts)))
    explicit_kind = "quota_signal" if kind in _QUOTA_KINDS else kind
    for signal_kind in dict.fromkeys(
        signal_kind
        for signal_kind, pattern in _DRIFT_PATTERNS
        if signal_kind == explicit_kind or pattern.search(evidence)
    ):
        yield {
            "signal_kind": signal_kind,
            "normalized_error": signal_kind,
            "detail": _detail(evidence),
        }


def _jsonl_signals(record: dict[str, Any]) -> Iterator[dict[str, str]]:
    kind = _string(record.get("type")).lower()
    payload = _record(record.get("payload"))
    if kind == "event_msg":
        payload_kind = _string(payload.get("type")).lower()
        if payload_kind in _ERROR_KINDS:
            yield from _error_signals(payload_kind, payload)
        return
    if kind in {"item.completed", "item.updated"}:
        item = _record(record.get("item"))
        item_kind = _string(item.get("type")).lower()
        if item_kind in _ERROR_KINDS:
            yield from _error_signals(item_kind, item)
        return
    if kind in _ERROR_KINDS:
        yield from _error_signals(kind, record)
        return

    if kind == "result":
        usage = record.get("modelUsage")
        if isinstance(usage, dict):
            for model in usage:
                yield _model_signal(model, "result.modelUsage", served=True)
        elif "modelUsage" in record and usage is not None:
            yield {"signal_kind": "schema_change", "detail": "result.modelUsage: expected an object"}
        if record.get("is_error") is True or record.get("error") or record.get("errors") or (
            _string(record.get("subtype")).lower().startswith("error")
        ):
            yield from _error_signals(kind, record)
        return

    served = kind in {"assistant", "message", "message_start", "message_update", "message_end"}
    if served:
        message = _record(record.get("message"))
        if _string(message.get("role") or record.get("role")).lower() not in {"", "assistant"}:
            return
        model_data = message if kind == "assistant" else message or record
        path = f"{kind}.message.model"
    elif kind in {"turn_context", "session_meta", "model_change", "init", "system/init", "system.init"} or (
        kind == "system" and _string(record.get("subtype")).lower() == "init"
    ):
        model_data = payload if "model" in payload or "modelId" in payload else record
        path = f"{kind}.model"
    else:
        return

    model = model_data.get("model", model_data.get("modelId"))
    if model is not None:
        yield _model_signal(model, path, served=served)
    if not served:
        provider_model = model_data.get("provider_reported_model", model_data.get("providerReportedModel"))
        if provider_model is not None:
            yield _model_signal(provider_model, f"{kind}.provider_reported_model", served=True)


def _text_signals(text: str, source: str) -> Iterator[dict[str, str]]:
    fence = ""
    for raw in _ANSI_ESCAPE.sub("", text).splitlines():
        line = raw.strip(" \t│┃║╭╮╰╯─")[:_MAX_DIAGNOSTIC_LINE]
        marker = _CODE_FENCE.match(line)
        if marker:
            delimiter = marker["fence"]
            if not fence:
                fence = delimiter
            elif delimiter[0] == fence[0] and len(delimiter) >= len(fence) and not line[len(delimiter):].strip():
                fence = ""
            continue
        if fence or not line or line.startswith(("{", ">", "`")):
            continue

        if _DIALECT_BANNER.search(line):
            yield {"signal_kind": "dialect_banner", "detail": "Grok Build"}
        if _CLAP_ERROR.search(line):
            yield {"signal_kind": "schema_change", "detail": _detail(line), "normalized_error": "schema_change"}
        if _LEGACY_CONFIG_WARNING.search(line):
            yield {"signal_kind": "flag_deprecation", "detail": _detail(line)}
            continue
        # Screen captures also contain assistant prose. Require a diagnostic prefix
        # before inspecting their general warning and retirement text.
        if source == "screen" and not _SCREEN_DIAGNOSTIC.match(line):
            continue
        if _DEPRECATED_FLAG.search(line):
            yield {"signal_kind": "flag_deprecation", "detail": _detail(line)}
        elif _RETIREMENT.search(line):
            yield {"signal_kind": "retirement_notice", "detail": _detail(line)}
        elif _DEPRECATED_WARNING.search(line):
            yield {"signal_kind": "flag_deprecation", "detail": _detail(line)}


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
        self._seen: OrderedDict[tuple[str, str, str, str], None] = OrderedDict()
        self._seen_capacity = max(self._maxsize * 32, 2048)
        self.dropped_count: int = 0

    def emit(self, event: ObservationEvent) -> bool:
        detail = event.detail or event.provider_reported_model or event.normalized_error
        dedup_key = (event.attempt_id, event.signal_kind, event.source, detail)
        # Consumers briefly own the queue while draining it. Observation cannot
        # hold up the caller, even when that lock is contended.
        if not self._lock.acquire(blocking=False):
            return False
        try:
            if dedup_key in self._seen:
                return False
            if len(self._queue) >= self._maxsize:
                self.dropped_count += 1
                return False
            self._seen[dedup_key] = None
            if len(self._seen) > self._seen_capacity:
                self._seen.popitem(last=False)
            self._queue.append(event)
            return True
        finally:
            self._lock.release()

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
        try:
            decoded = json.loads(line)
        except (ValueError, TypeError, RecursionError):
            return []
        if not isinstance(decoded, dict):
            return []
        return self._emit_signals(
            _jsonl_signals(decoded),
            cli=cli,
            source="jsonl",
            slot=slot,
            attempt_id=attempt_id,
            run_id=run_id,
            requested_model=requested_model,
            scope_id=scope_id,
        )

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
        return self._emit_signals(
            _text_signals(text, source),
            cli=cli,
            source=source,
            slot=slot,
            attempt_id=attempt_id,
            run_id=run_id,
            requested_model=requested_model,
            scope_id=scope_id,
        )

    def _emit_signals(self, signals: Iterator[dict[str, str]], **context: str) -> list[ObservationEvent]:
        accepted: list[ObservationEvent] = []
        for signal in signals:
            event = ObservationEvent(**context, **signal)
            if self.emit(event):
                accepted.append(event)
        return accepted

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
