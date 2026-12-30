"""Pure-stdlib Koto local loopback desktop E2E driver."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass, field
from functools import partial
import http.client
import json
import os
from pathlib import Path
import re
import tempfile
import threading
import time
from typing import Any, Callable, Iterator
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .contracts import DEFAULT_KOTO_URL, ENV_HFLOW_KOTO_URL, KOTO_CONFIRM_POLICIES, normalize_koto_confirm_policy
from .desktop_e2e import (
    ServerLogCollector,
    _atomic_json,
    _default_capture_screen,
    _default_get_active_window_rect,
    _desktop_lock,
    _get_display_bounds,
    _load_report,
    _redact,
    capture_focused_keyframe,
    extract_structured_report,
    normalize_agent_report,
    purge_stale_keyframes,
    redact_structured_report,
    snapshot_log_offsets,
    start_report_server,
)

DEFAULT_LOCK_PATH = Path("/tmp/hflow-koto-desktop.lock")
REPORT_FILENAME = "koto-report.json"
_LOOPBACK_AUTHORITY = re.compile(r"(127\.0\.0\.1|localhost|\[::1\])(?::([0-9]+))?", re.I | re.ASCII)
_API = "/api/computer-use/"
_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
_POLL_REQUEST_TIMEOUT = 1.0
_CLEANUP_TIMEOUT = 1.0
_INACTIVE_STATES = {"inactive", "stopped", "off"}
_BUSY_STATES = {
    "accepted", "queued", "pending", "running", "active", "in_progress", "processing", "started",
    "working", "thinking", "listening",
}
_FAILED_STATES = {"error", "failed", "fail", "errored", "timeout", "timed_out"}
_BLOCKED_STATES = {"emergency_stopped", "blocked", "canceled", "cancelled", "confirm_blocked", "denied"}
_UNSUCCESSFUL_STATES = _FAILED_STATES | _BLOCKED_STATES
_TERMINAL_STATES = _UNSUCCESSFUL_STATES | {
    "done", "completed", "finished", "success", "succeeded", "pass", "passed",
}
_RESULT_FIELDS = ("report", "result", "assistantReply", "lastSummary", "summary", "error", "lastError")
_REPORT_FIELDS = (*_RESULT_FIELDS, "message")
_RECOVERY_HINT = "Open Koto.app and check --koto-url or HFLOW_KOTO_URL."


def resolve_koto_url(koto_url: str = "") -> str:
    """Resolve Koto base URL from explicit arg, ``HFLOW_KOTO_URL``, or default loopback."""
    raw = str(koto_url or "").strip() or str(os.environ.get(ENV_HFLOW_KOTO_URL) or "").strip() or DEFAULT_KOTO_URL
    return validate_koto_url(raw)


def validate_koto_url(url: str) -> str:
    """Validate and normalize an HTTP(S) base URL on a supported loopback host."""
    text = str(url or "").strip()
    if not text:
        raise ValueError("Koto URL must not be empty")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in text) or "\\" in text:
        raise ValueError("Koto URL contains invalid characters")
    if "?" in text or "#" in text:
        raise ValueError("Koto URL must not contain query or fragment")
    try:
        parsed = urlsplit(text)
    except ValueError as exc:
        raise ValueError("Malformed Koto URL") from exc
    if parsed.scheme not in ("http", "https"):
        raise ValueError("Koto URL must use http or https")
    if "@" in parsed.netloc:
        raise ValueError("Koto URL must not contain user credentials")
    match = _LOOPBACK_AUTHORITY.fullmatch(parsed.netloc)
    if not match:
        raise ValueError("Koto URL must use 127.0.0.1, localhost, or [::1] with an optional numeric port")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError("Invalid Koto URL port") from exc
    if port == 0:
        raise ValueError("Invalid Koto URL port")
    host = match[1].lower()
    netloc = host if port is None else f"{host}:{port}"
    return f"{parsed.scheme}://{netloc}{parsed.path.rstrip('/')}"


class _RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise HTTPError(req.full_url, code, msg, headers, fp)


class _KotoHTTPError(OSError):
    def __init__(self, code: int, body: bytes) -> None:
        super().__init__(f"HTTP {code}")
        self.code = code
        self.body = body


def _http_json(method: str, url: str, *, payload: dict[str, Any] | None = None, timeout: float) -> Any:
    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    opener = build_opener(ProxyHandler({}), _RejectRedirects())
    request = Request(url, data=data, headers=headers, method=method)
    try:
        with opener.open(request, timeout=timeout) as response:
            body = response.read(_MAX_RESPONSE_BYTES)
    except HTTPError as exc:
        with exc:
            # Only compatibility checks inspect the body of an HTTP rejection.
            body = exc.read(_MAX_RESPONSE_BYTES) if exc.code in {400, 422} else b""
        raise _KotoHTTPError(exc.code, body) from exc
    if len(body) >= _MAX_RESPONSE_BYTES:
        raise ValueError("Koto response exceeds the 2 MiB limit")
    if not body.strip():
        return None
    try:
        return json.loads(body)
    except ValueError:
        return body.decode("utf-8", errors="replace")


_HTTP_FAILURES = (OSError, http.client.HTTPException, ValueError, RecursionError)


def _as_object(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _permissions_denied(status: dict[str, Any]) -> bool:
    permissions = _as_object(status.get("permissions"))
    values = (
        status.get("accessibilityGranted"),
        status.get("screenRecordingGranted"),
        permissions.get("accessibility"),
        permissions.get("screenRecording"),
    )
    return any(
        value is False or isinstance(value, str) and value.lower() in {"denied", "not_granted"}
        for value in values
    )


def probe_koto_service(
    koto_url: str = "",
    *,
    timeout_secs: float = 5.0,
    _http_request: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Check the local health and status endpoints without starting a desktop session."""
    url = resolve_koto_url(koto_url)
    result: dict[str, Any] = {"available": False, "url": url, "reason": "", "health": {}, "status": {}}
    request = _http_request or _http_json
    deadline = time.monotonic() + max(0.0, float(timeout_secs))
    try:
        for key, endpoint in (("health", "/api/health"), ("status", _API + "status")):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("probe deadline elapsed")
            response = request("GET", url + endpoint, timeout=remaining)
            if key == "status" and not isinstance(response, dict):
                raise ValueError("computer-use status is not a JSON object")
            result[key] = _as_object(response)
    except _HTTP_FAILURES as exc:
        result["reason"] = f"Koto service probe failed ({_redact(str(exc))}). {_RECOVERY_HINT}"
        return result
    if _permissions_denied(result["status"]):
        result["reason"] = "Koto desktop permissions denied. Grant Koto.app Accessibility and Screen Recording permissions."
    elif any(result["health"].get(key) is False for key in ("healthy", "ok")):
        result["reason"] = f"Koto reports an unhealthy service. {_RECOVERY_HINT}"
    else:
        result["available"] = True
    return result


def is_koto_available(koto_url: str = "", *, timeout_secs: float = 5.0) -> tuple[bool, str]:
    """Return ``(available, reason_or_url)`` for local Koto computer-use service."""
    res = probe_koto_service(koto_url, timeout_secs=timeout_secs)
    return bool(res["available"]), str(res["reason"] or res["url"])


def build_koto_prompt(
    *,
    base_prompt: str,
    context: str = "",
    criteria: list[str] | None = None,
    target_app: str = "",
    report_url: str = "",
    report_file: str = "",
    server_log_hint: str = "",
    confirm_policy: str = "fail_closed",
) -> str:
    """Build a desktop verification prompt with the shared structured report protocol."""
    sections = [str(base_prompt or "Perform the requested desktop verification.")]
    if target_app:
        sections.append(f"Target application: {target_app}")
    if context:
        sections.append(f"Context:\n{context}")
    if criteria:
        sections.append("Acceptance criteria:\n" + "\n".join(f"- {criterion}" for criterion in criteria))
    if server_log_hint:
        sections.append(f"Server log sources: {server_log_hint}")
    policy = normalize_koto_confirm_policy(confirm_policy)
    sections.append(
        f"Safety guardrails (confirm_policy={policy}): Stay within the requested desktop task. "
        "Stop and report BLOCKED if continuing requires confirmation, expanded permissions, "
        "or a destructive or externally visible action outside the verification scope. "
        "Do not approve or bypass confirmation prompts. Keep credentials and private data out of the evidence."
    )
    sections.append(
        'Return a fenced JSON report block with this exact shape:\n'
        '```json\n'
        '{"overall":"PASS|FAIL|BLOCKED","cases":[{"criterion":"criterion text",'
        '"status":"PASS|FAIL|BLOCKED","evidence":"observed evidence"}],'
        '"observations":["observation"],"summary":"concise outcome"}\n'
        '```\n'
        "Use one status value per field. Include each requested criterion, and use BLOCKED "
        "where you could not verify it. Report only what you observed."
    )
    if report_url:
        sections.append(f"Submit the same JSON by POST with Content-Type: application/json to {report_url}.")
    if report_file:
        sections.append(f"If the report callback is unavailable, write the same JSON to {report_file}.")
    return "\n\n".join(sections) + "\n"


def _state(value: Any) -> str:
    data = _as_object(value)
    raw = data.get("taskState") or data.get("taskStatus") or data.get("state") or data.get("status")
    if isinstance(value, str):
        raw = value
    if not raw:
        nested = _as_object(data.get("result"))
        raw = nested.get("state") or nested.get("status")
    if not raw and any(data.get(key) is False for key in ("ok", "success")):
        raw = "error"
    return str(raw or "").strip().lower().replace("-", "_").replace(" ", "_")


def _inactive(status: dict[str, Any]) -> bool:
    return any(status.get(key) is False for key in ("running", "active", "sessionActive")) or (
        str(status.get("state") or "").strip().lower() in _INACTIVE_STATES or _state(status) in _INACTIVE_STATES
    )


def _pending_confirmation(status: dict[str, Any]) -> str | int | None:
    for key in ("pendingConfirm", "pending_confirm"):
        value = status.get(key)
        if isinstance(value, dict):
            value = value.get("id")
        if (isinstance(value, str) and value.strip()) or type(value) is int:
            return value
    return None


def _task_finished(value: Any) -> bool:
    state = _state(value)
    if state in _TERMINAL_STATES:
        return True
    if state in _BUSY_STATES:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    data = _as_object(value)
    if data.get("accepted") is True:
        return False
    if data.get("taskId") or data.get("task_id"):
        fields = _RESULT_FIELDS
    else:
        fields = _REPORT_FIELDS
    return any(data.get(key) for key in (*fields, "overall", "overall_status", "cases"))


def _new_result(status: dict[str, Any], initial: dict[str, Any]) -> bool:
    return any(status.get(key) and status[key] != initial.get(key) for key in _RESULT_FIELDS)


def _status_finished(status: dict[str, Any], initial: dict[str, Any], observed_busy: bool) -> bool:
    state = _state(status)
    if state == "idle":
        # Starting the session can expose idle before an accepted task runs.
        return observed_busy or _new_result(status, initial)
    return state in _TERMINAL_STATES and (
        observed_busy or state != _state(initial) or _new_result(status, initial)
        or any(status.get(key) and status[key] != initial.get(key) for key in ("taskId", "task_id"))
    )


def _remaining(deadline: float, maximum: float | None = None) -> float:
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("Koto task deadline elapsed")
    return seconds if maximum is None else min(seconds, maximum)


def _submit_task(
    request: Callable[..., Any],
    payload: dict[str, Any],
    deadline: float,
    interrupted: threading.Event,
    future: Future[Any],
) -> None:
    try:
        if interrupted.is_set():
            return
        try:
            response = request("POST", "task", payload=payload, timeout=_remaining(deadline))
        except _KotoHTTPError as exc:
            detail = exc.body.lower()
            if exc.code not in {400, 422} or not any(
                marker in detail for marker in (b"confirmpolicy", b"confirm_policy", b"unknown field")
            ):
                raise
            if interrupted.is_set():
                return
            legacy_payload = {key: value for key, value in payload.items() if key != "confirmPolicy"}
            response = request("POST", "task", payload=legacy_payload, timeout=_remaining(deadline))
        future.set_result(response)
    except Exception as exc:
        future.set_exception(exc)


def _try_request(request: Callable[..., Any], method: str, endpoint: str, **kwargs: Any) -> Any:
    try:
        return request(method, endpoint, timeout=_CLEANUP_TIMEOUT, **kwargs)
    except _HTTP_FAILURES:
        return None


@dataclass
class _TaskOutcome:
    task_result: Any = None
    status_result: dict[str, Any] = field(default_factory=dict)
    status: str = ""
    reason: str = ""
    confirm_blocked: bool = False


def _start_session(
    request: Callable[..., Any],
    initial_status: dict[str, Any],
    target_app: str,
    deadline: float,
) -> _TaskOutcome | None:
    if not _inactive(initial_status) or _pending_confirmation(initial_status) is not None:
        return None
    try:
        request(
            "POST", "start",
            payload={"targetApp": target_app} if target_app else {},
            timeout=_remaining(deadline),
        )
    except _HTTP_FAILURES as exc:
        if isinstance(exc, _KotoHTTPError) and exc.code == 409:
            return None
        cause = exc.reason if isinstance(exc, URLError) else exc
        if isinstance(cause, TimeoutError) or time.monotonic() >= deadline:
            _try_request(request, "POST", "emergency-stop", payload={})
            return _TaskOutcome(status="timeout", reason="Koto timed out starting the computer-use session")
        return _TaskOutcome(status="capture_error", reason=f"Koto session start failed: {_redact(str(exc))}")
    return None


def _watch_task(
    request: Callable[..., Any],
    payload: dict[str, Any],
    initial_status: dict[str, Any],
    deadline: float,
    poll_interval: float,
    report_ready: Callable[[], bool],
) -> _TaskOutcome:
    interrupted = threading.Event()

    def deny(confirmation: str | int) -> _TaskOutcome:
        interrupted.set()
        _try_request(request, "POST", "confirm", payload={"id": confirmation, "approve": False})
        _try_request(request, "POST", "emergency-stop", payload={})
        return _TaskOutcome(
            status="blocked",
            reason="Fail-closed policy blocked Koto confirmation and requested an emergency stop",
            confirm_blocked=True,
        )

    confirmation = _pending_confirmation(initial_status)
    if confirmation is not None:
        return deny(confirmation)

    future: Future[Any] = Future()
    threading.Thread(
        target=_submit_task,
        args=(request, payload, deadline, interrupted, future),
        name="hflow-koto-task",
        daemon=True,
    ).start()
    latest = {}
    observed_busy = False
    next_poll = 0.0
    task_result = None
    task_error = ""
    try:
        while time.monotonic() < deadline:
            if future.done():
                try:
                    task_result = future.result()
                except Exception as exc:
                    task_error = f"Koto task request failed: {_redact(str(exc))}"
            completion = report_ready() or _task_finished(task_result)
            now = time.monotonic()
            if completion or task_error or now >= next_poll:
                try:
                    status = _as_object(request("GET", "status", timeout=_remaining(deadline, _POLL_REQUEST_TIMEOUT)))
                except _HTTP_FAILURES:
                    status = {}
                next_poll = time.monotonic() + poll_interval
                confirmation = _pending_confirmation(status)
                if confirmation is not None:
                    return deny(confirmation)
                if status:
                    if _status_finished(status, initial_status, observed_busy):
                        return _TaskOutcome(task_result, status)
                    observed_busy |= (
                        _state(status) in _BUSY_STATES
                        or status.get("taskRunning") is True
                        or bool(status.get("activeTaskId") or status.get("active_task_id") or status.get("activeTurnId"))
                    )
                    if _new_result(status, initial_status) and _state(status) not in _TERMINAL_STATES:
                        latest = status
                if completion:
                    return _TaskOutcome(task_result, latest)
                if task_error and time.monotonic() < deadline:
                    interrupted.set()
                    _try_request(request, "POST", "emergency-stop", payload={})
                    return _TaskOutcome(task_result, latest, "capture_error", task_error)
            # A synchronous task or report callback can finish between status polls.
            time.sleep(max(0.0, min(0.05, next_poll - time.monotonic(), deadline - time.monotonic())))
        interrupted.set()
        _try_request(request, "POST", "emergency-stop", payload={})
        return _TaskOutcome(task_result, latest, "timeout", "Koto timed out waiting for task completion")
    finally:
        interrupted.set()


def _capture_frames(
    frames_dir: Path,
    interval: float,
    stop: threading.Event,
    capture: Callable[..., tuple[bool, int | None]],
    frame_paths: list[str],
    frame_displays: list[int | None],
) -> None:
    index = 0
    while True:
        finishing = stop.is_set()
        frame = frames_dir / f"frame-{index:04d}.png"
        written, display = capture(frame)
        if written:
            frame_paths.append(str(frame))
            frame_displays.append(display)
        if finishing or (stop.wait(interval) and frame_paths):
            return
        index += 1


def _snapshot_image(value: str) -> bool:
    return value.lstrip()[:5].lower() == "data:" or (
        len(value) > 2048 and re.fullmatch(r"[A-Za-z0-9+/=_-]+", value) is not None
    )


def _compact_value(value: Any, *, snapshot: bool = False, depth: int = 0) -> Any:
    # The shared redactor stringifies excessive nesting. Prune it before redaction
    # so nested structured secrets never become unstructured text.
    if depth > 6:
        return None
    if isinstance(value, list):
        return [_compact_value(item, snapshot=snapshot, depth=depth + 1) for item in value[:40]]
    if isinstance(value, dict):
        clean = {}
        for key, item in list(value.items())[:40]:
            name = re.sub(r"[^a-z0-9]", "", key.lower())
            if snapshot and isinstance(item, str) and (
                name in {"image", "screenshot", "dataurl", "base64", "imagedata", "screenshotdata"}
                or name.endswith(("dataurl", "base64"))
                or _snapshot_image(item)
            ):
                continue
            clean[key] = _compact_value(item, snapshot=snapshot, depth=depth + 1)
        return clean
    if snapshot and isinstance(value, str) and _snapshot_image(value):
        return None
    return value


def _report_candidates(value: Any, depth: int = 0) -> Iterator[str | dict[str, Any]]:
    if depth >= 5:
        return
    if isinstance(value, str) and value.strip():
        yield value
    elif isinstance(value, dict):
        if any(key in value for key in ("overall", "overall_status", "cases", "criteria", "checks")) or (
            _state(value) in {"pass", "fail", "blocked"} and "status" in value
        ):
            yield value
        for key in _REPORT_FIELDS:
            yield from _report_candidates(value.get(key), depth + 1)


def _verdict_fallback(outcome: _TaskOutcome) -> str:
    states = {_state(outcome.task_result), _state(outcome.status_result)}
    if outcome.confirm_blocked:
        return "BLOCKED"
    if outcome.status in {"timeout", "capture_error"}:
        return "FAIL"
    if states & _BLOCKED_STATES:
        return "BLOCKED"
    if states & _FAILED_STATES:
        return "FAIL"
    if any(
        isinstance(src, dict) and bool(str(src.get("lastError") or src.get("error") or "").strip())
        for src in (outcome.task_result, outcome.status_result)
    ):
        return "FAIL"
    return "PASS" if states & _TERMINAL_STATES else "BLOCKED"


def _resolve_report(outcome: _TaskOutcome, callback: dict[str, Any]) -> dict[str, Any]:
    fallback = _verdict_fallback(outcome)
    if outcome.confirm_blocked or outcome.status in {"timeout", "capture_error"}:
        return normalize_agent_report({"summary": outcome.reason}, fallback_status=fallback)
    if callback:
        return normalize_agent_report(_compact_value(callback), fallback_status=fallback)

    natural_report = None
    states = {_state(outcome.task_result), _state(outcome.status_result)}
    terminal_task = outcome.task_result if _task_finished(outcome.task_result) else None
    for source in (terminal_task, outcome.status_result):
        for candidate in _report_candidates(source):
            if isinstance(candidate, dict):
                report = normalize_agent_report(_compact_value(candidate), fallback_status=fallback)
            else:
                try:
                    report = extract_structured_report(candidate, fallback_status=fallback)
                except RecursionError:
                    continue
                if report.get("extracted_from") == "summary_text":
                    if natural_report is None:
                        natural_report = report
                    continue
                report = normalize_agent_report(_compact_value(report), fallback_status=fallback)
            if states & _UNSUCCESSFUL_STATES:
                report.update(overall=fallback, status=fallback)
            return report
    return natural_report or normalize_agent_report(
        {"summary": "Koto ended the task without a verification report."},
        fallback_status="BLOCKED" if fallback == "PASS" else fallback,
    )


def _read_local_report(path: Path) -> dict[str, Any]:
    try:
        if not path.is_symlink() and path.is_file() and path.stat().st_size <= _MAX_RESPONSE_BYTES:
            return _load_report(path)
    except (OSError, RecursionError):
        pass
    return {}


def run_koto_capture(
    *,
    output_dir: Path,
    prompt: str = "",
    context: str = "",
    criteria: list[str] | None = None,
    koto_url: str = "",
    target_app: str = "",
    max_turns: int | None = None,
    timeout_secs: int = 360,
    confirm_policy: str = "fail_closed",
    mode: str = "",
    frame_interval_secs: float = 10.0,
    poll_interval_secs: float = 1.5,
    server_log_paths: list[str] | None = None,
    server_log_command: str = "",
    work_dir: str = ".",
    lock_path: Path | None = None,
    _ops: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run local Koto computer-use desktop verification and collect evidence."""
    started = time.monotonic()
    policy = normalize_koto_confirm_policy(confirm_policy)
    result: dict[str, Any] = {
        "status": "capture_error",
        "reason": "",
        "report": {},
        "report_path": "",
        "keyframe_paths": [],
        "keyframe_displays": [],
        "server_logs": [],
        "koto_logs": [],
        "koto_telemetry": {},
        "koto_snapshot": {},
        "koto_url": "",
        "confirm_policy": policy,
        "confirm_blocked": False,
        "duration_ms": 0,
        "prompt_path": "",
    }
    try:
        url = resolve_koto_url(koto_url)
    except ValueError as exc:
        result["reason"] = f"invalid_koto_url: {exc}"
        return result
    result["koto_url"] = url
    ops = _ops or {}
    http_request = ops.get("http_request", _http_json)

    def request(method: str, endpoint: str, **kwargs: Any) -> Any:
        return http_request(method, url + _API + endpoint, **kwargs)

    paths = [str(path) for path in (server_log_paths or [])]
    offsets = snapshot_log_offsets(paths)
    out = Path(output_dir)
    frames_dir = out / "keyframes"
    report_path = out / REPORT_FILENAME
    prompt_path = out / "koto-prompt.txt"
    accepted = list(criteria or [])
    try:
        deadline = started + max(0.0, float(timeout_secs))
        probe = probe_koto_service(
            url,
            timeout_secs=max(0.0, min(5.0, deadline - time.monotonic())),
            _http_request=http_request,
        )
        with _desktop_lock(Path(lock_path) if lock_path is not None else DEFAULT_LOCK_PATH) as acquired:
            if not acquired:
                result.update(status="skipped_unavailable", reason="Koto desktop lock is busy")
                return result
            purge_stale_keyframes(frames_dir)
            report_path.unlink(missing_ok=True)
            if not probe["available"]:
                result.update(status="skipped_unavailable", reason=probe["reason"])
                return result

            # Stage callback writes so a late handler cannot overwrite the final report.
            with tempfile.TemporaryDirectory(prefix=".koto-callback-", dir=out) as staging:
                with start_report_server(
                    str(int(started * 1000)),
                    accepted,
                    Path(staging),
                    report_filename=REPORT_FILENAME,
                    title="Koto report",
                    heading_prefix="Koto run",
                    server_version="hflow-koto/1",
                    form_id="koto-report-form",
                ) as report_server:
                    prompt_text = build_koto_prompt(
                        base_prompt=prompt, context=context, criteria=accepted, target_app=target_app,
                        report_url=report_server.callback_url, report_file=str(report_path.resolve()),
                        server_log_hint=", ".join(paths), confirm_policy=policy,
                    )
                    prompt_path.unlink(missing_ok=True)
                    prompt_path.write_text(prompt_text, encoding="utf-8")
                    result["prompt_path"] = str(prompt_path)
                    initial_status = probe["status"]
                    startup_outcome = _start_session(request, initial_status, target_app, deadline)

                    payload: dict[str, Any] = {"text": prompt_text, "confirmPolicy": policy}
                    if mode:
                        payload["mode"] = mode
                    if target_app:
                        payload["targetApp"] = target_app
                    if max_turns is not None:
                        payload["maxTurns"] = max_turns
                    capture = partial(
                        capture_focused_keyframe,
                        get_active_window_rect=ops.get("get_active_window_rect", _default_get_active_window_rect),
                        get_display_bounds=ops.get("get_display_bounds", _get_display_bounds),
                        capture_screen=ops.get("capture_screen", _default_capture_screen),
                    )
                    stop_frames = threading.Event()
                    frame_thread = threading.Thread(
                        target=_capture_frames,
                        args=(frames_dir, max(0.01, float(frame_interval_secs)), stop_frames, capture,
                              result["keyframe_paths"], result["keyframe_displays"]),
                        name="hflow-koto-keyframes",
                        daemon=True,
                    )
                    frame_thread.start()
                    try:
                        outcome = startup_outcome or _watch_task(
                            request, payload, initial_status, deadline, max(0.01, float(poll_interval_secs)),
                            lambda: report_server.event.is_set() or bool(_read_local_report(report_path)),
                        )
                        callback = _read_local_report(report_server.report_path) or _read_local_report(report_path)
                        report = _resolve_report(outcome, callback)
                        result.update(
                            status=outcome.status or report["overall"].lower(),
                            reason=outcome.reason,
                            report=report,
                            confirm_blocked=outcome.confirm_blocked,
                        )
                        _atomic_json(report_path, report)
                        result["report_path"] = str(report_path)
                    finally:
                        stop_frames.set()
                        frame_thread.join()

            for endpoint, field_name in (
                ("logs", "koto_logs"), ("telemetry", "koto_telemetry"), ("snapshot", "koto_snapshot"),
            ):
                evidence = _try_request(request, "GET", endpoint)
                if evidence is not None:
                    result[field_name] = redact_structured_report(_compact_value(evidence, snapshot=endpoint == "snapshot"))
            result["server_logs"] = ServerLogCollector.collect_server_logs(
                paths, offsets, log_command=server_log_command, cwd=work_dir,
            )
    except _HTTP_FAILURES as exc:
        result.update(status="capture_error", reason=f"Koto capture failed: {_redact(str(exc))}")
    finally:
        result["duration_ms"] = int((time.monotonic() - started) * 1000)
    return result


__all__ = [
    "DEFAULT_KOTO_URL",
    "DEFAULT_LOCK_PATH",
    "ENV_HFLOW_KOTO_URL",
    "KOTO_CONFIRM_POLICIES",
    "REPORT_FILENAME",
    "build_koto_prompt",
    "is_koto_available",
    "probe_koto_service",
    "resolve_koto_url",
    "run_koto_capture",
    "validate_koto_url",
]
