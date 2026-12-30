"""Pure-stdlib Koto local loopback desktop E2E driver."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass, field
from functools import partial
import http.client
import io
import ipaddress
import json
import os
from pathlib import Path
import re
import socket
import tempfile
import threading
import time
from typing import Any, Callable, Iterator
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPHandler, HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener

from .contracts import DEFAULT_KOTO_URL, ENV_HFLOW_KOTO_URL, KOTO_CONFIRM_POLICIES, normalize_koto_confirm_policy
from .desktop_e2e import (
    DEFAULT_DESKTOP_LOCK_PATH,
    ServerLogCollector,
    _KOTO_IGNORED_DISPLAY_OWNERS,
    _atomic_json,
    _cg_frontmost_window_rect,
    _default_capture_screen,
    _default_get_active_window_rect,
    _desktop_lock,
    _get_display_bounds,
    _load_report,
    _redact,
    capture_focused_keyframe,
    extract_structured_report,
    has_symlink_component,
    normalize_agent_report,
    purge_stale_keyframes,
    redact_structured_report,
    snapshot_log_offsets,
    start_report_server,
)

DEFAULT_LOCK_PATH = DEFAULT_DESKTOP_LOCK_PATH
REPORT_FILENAME = "koto-report.json"
_LOOPBACK_AUTHORITY = re.compile(r"(127\.0\.0\.1|localhost|\[::1\])(?::([0-9]+))?", re.I | re.ASCII)
_API = "/api/computer-use/"
_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
_READ_CHUNK_BYTES = 65536
_POLL_REQUEST_TIMEOUT = 1.0
_CLEANUP_TIMEOUT = 1.0
_UNKNOWN_CONFIRM_POLICY_RE = re.compile(
    r"(?:"
    r"(?:unknown|unrecognized|unexpected|unsupported|extraneous|extra)\s+"
    r"(?:field|property|parameter|key)\s*(?:[:=]\s*)?[`\"']?confirm[_]?policy[`\"']?(?![A-Za-z0-9_])"
    r"|"
    r"(?<![A-Za-z0-9_])[`\"']?confirm[_]?policy[`\"']?\s*(?::\s*|\s+is\s+(?:an?\s+)?)?"
    r"(?:unknown|unrecognized|unexpected|extraneous|extra)\s+(?:field|property|parameter|key)\b"
    r"|"
    r"(?<![A-Za-z0-9_])[`\"']?confirm[_]?policy[`\"']?\s+field\s+is\s+not\s+(?:supported|allowed|recognized)\b"
    r")",
    re.IGNORECASE,
)
_ERR_PREFIX_RE = re.compile(
    r"^(?:(?:bad\s+request|invalid\s+(?:request|payload|body|input|params?|parameters?)|"
    r"validation\s+(?:error|failed)|unprocessable\s+entity|schema\s+error|request\s+body|body|payload)\s*[:\-]\s*)+",
    re.IGNORECASE,
)
_EXPECTED_HINT_SUFFIX_RE = re.compile(
    r"(?:,\s*expected\b.*|\s*\(\s*expected\b[^)]*\))\s*$",
    re.IGNORECASE,
)
_ERROR_CODE_TOKEN_RE = re.compile(r"^[A-Za-z0-9_./:-]{1,48}$")
_ERROR_METADATA_KEYS = frozenset({
    "code", "status", "statuscode", "type", "title", "requestid", "traceid", "path", "timestamp", "ok", "success",
})
_ERROR_LIST_KEYS = ("errors", "details", "issues", "violations", "validationErrors", "validation_errors")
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


class _DeadlineRawIO(io.RawIOBase):
    """RawIO adapter enforcing a total wall-clock deadline on every socket read."""

    def __init__(self, owner: _DeadlineSocket, sock: Any, deadline: float) -> None:
        self._owner = owner
        self._sock = sock
        self._deadline = deadline

    def readable(self) -> bool:
        return True

    def readinto(self, b: Any) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed file")
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Koto HTTP response exceeded wall-clock deadline")
        self._sock.settimeout(remaining)
        n = self._sock.recv_into(b)
        if time.monotonic() > self._deadline:
            raise TimeoutError("Koto HTTP response exceeded wall-clock deadline")
        return n

    def close(self) -> None:
        if not self.closed:
            super().close()
            self._owner._decref()


class _DeadlineSocket:
    """Socket wrapper pinning wall-clock deadlines across headers, chunked framing, and body."""

    def __init__(self, sock: Any, deadline: float) -> None:
        self._sock = sock
        self._deadline = deadline
        self._io_refs = 0
        self._closed = False

    def _remaining(self) -> float:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Koto HTTP request exceeded wall-clock deadline")
        return remaining

    def settimeout(self, value: float | None) -> None:
        remaining = self._remaining()
        effective = remaining if value is None else min(float(value), remaining)
        self._sock.settimeout(max(0.001, effective))

    def sendall(self, data: Any, flags: int = 0) -> None:
        self._sock.settimeout(self._remaining())
        self._sock.sendall(data, flags)
        if time.monotonic() > self._deadline:
            raise TimeoutError("Koto HTTP request exceeded wall-clock deadline")

    def makefile(self, mode: str = "r", buffering: int | None = None, *_args: Any, **_kwargs: Any) -> Any:
        if "b" not in mode or "w" in mode:
            return self._sock.makefile(mode, buffering)
        self._io_refs += 1
        raw = _DeadlineRawIO(self, self._sock, self._deadline)
        buf = io.DEFAULT_BUFFER_SIZE if (buffering is None or buffering < 0) else buffering
        if buf == 0:
            return raw
        return io.BufferedReader(raw, buffer_size=buf)

    def _decref(self) -> None:
        self._io_refs = max(0, self._io_refs - 1)
        if self._closed and self._io_refs == 0:
            self._sock.close()

    def close(self) -> None:
        self._closed = True
        if self._io_refs == 0:
            self._sock.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sock, name)


def _resolve_loopback_addrs(
    host: str,
    port: int,
    *,
    deadline: float | None = None,
) -> list[tuple[int, int, int, str, Any]]:
    bare_host = host.strip("[]")
    if deadline is None:
        infos = socket.getaddrinfo(bare_host, port, type=socket.SOCK_STREAM)
    else:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Koto DNS resolution exceeded wall-clock deadline")
        result_box: list[Any] = []
        err_box: list[BaseException] = []
        done = threading.Event()

        def _lookup() -> None:
            try:
                result_box.append(socket.getaddrinfo(bare_host, port, type=socket.SOCK_STREAM))
            except BaseException as exc:  # noqa: BLE001
                err_box.append(exc)
            finally:
                done.set()

        threading.Thread(target=_lookup, name="hflow-koto-dns", daemon=True).start()
        if not done.wait(timeout=max(0.001, remaining)):
            raise TimeoutError("Koto DNS resolution exceeded wall-clock deadline")
        if time.monotonic() > deadline:
            raise TimeoutError("Koto DNS resolution exceeded wall-clock deadline")
        if err_box:
            raise err_box[0]
        infos = result_box[0]
    if not infos:
        raise ValueError(f"Koto host did not resolve: {host}")
    verified: list[tuple[int, int, int, str, Any]] = []
    for family, socktype, proto, canonname, sockaddr in infos:
        ip_raw = str(sockaddr[0]).split("%", 1)[0]
        try:
            ip_obj = ipaddress.ip_address(ip_raw)
        except ValueError as exc:
            raise ValueError(f"Koto host resolved to invalid IP address: {ip_raw}") from exc
        if not ip_obj.is_loopback:
            raise ValueError(f"Koto host {host!r} resolved to non-loopback address: {ip_raw}")
        verified.append((family, socktype, proto, canonname, sockaddr))
    return verified


def _connect_loopback(
    host: str,
    port: int,
    *,
    timeout: Any,
    deadline: float,
    source_address: tuple[str, int] | None = None,
) -> Any:
    verified = _resolve_loopback_addrs(host, port, deadline=deadline)
    last_err: OSError | None = None
    for family, socktype, proto, _canonname, sockaddr in verified:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Koto HTTP connection exceeded wall-clock deadline")
        sock = socket.socket(family, socktype, proto)
        try:
            effective = remaining if timeout in (None, socket._GLOBAL_DEFAULT_TIMEOUT) else min(float(timeout), remaining)
            sock.settimeout(max(0.001, effective))
            if source_address is not None:
                sock.bind(source_address)
            sock.connect(sockaddr)
            if time.monotonic() > deadline:
                sock.close()
                raise TimeoutError("Koto HTTP connection exceeded wall-clock deadline")
            return sock
        except OSError as exc:
            last_err = exc
            sock.close()
            if isinstance(exc, TimeoutError):
                raise
    if last_err is not None:
        raise last_err
    raise OSError(f"Failed to connect to Koto host: {host}")


class _LoopbackHTTPConnection(http.client.HTTPConnection):
    def __init__(self, *args: Any, deadline: float, **kwargs: Any) -> None:
        self._deadline = deadline
        super().__init__(*args, **kwargs)

    def connect(self) -> None:
        raw_sock = _connect_loopback(
            self.host,
            self.port,
            timeout=self.timeout,
            deadline=self._deadline,
            source_address=self.source_address,
        )
        self.sock = _DeadlineSocket(raw_sock, self._deadline)
        if self._tunnel_host:
            self._tunnel()


class _LoopbackHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, *args: Any, deadline: float, **kwargs: Any) -> None:
        self._deadline = deadline
        super().__init__(*args, **kwargs)

    def connect(self) -> None:
        raw_sock = _connect_loopback(
            self.host,
            self.port,
            timeout=self.timeout,
            deadline=self._deadline,
            source_address=self.source_address,
        )
        server_hostname = self.host
        if self._tunnel_host:
            self.sock = _DeadlineSocket(raw_sock, self._deadline)
            self._tunnel()
            server_hostname = self._tunnel_host
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raw_sock.close()
            raise TimeoutError("Koto HTTPS handshake exceeded wall-clock deadline")
        raw_sock.settimeout(remaining)
        try:
            tls_sock = self._context.wrap_socket(raw_sock, server_hostname=server_hostname)
        except Exception:
            raw_sock.close()
            raise
        if time.monotonic() > self._deadline:
            tls_sock.close()
            raise TimeoutError("Koto HTTPS handshake exceeded wall-clock deadline")
        self.sock = _DeadlineSocket(tls_sock, self._deadline)


class _LoopbackHTTPHandler(HTTPHandler):
    def __init__(self, deadline: float) -> None:
        super().__init__()
        self._deadline = deadline

    def http_open(self, req: Request) -> Any:
        return self.do_open(partial(_LoopbackHTTPConnection, deadline=self._deadline), req)


class _LoopbackHTTPSHandler(HTTPSHandler):
    def __init__(self, deadline: float) -> None:
        super().__init__()
        self._deadline = deadline

    def https_open(self, req: Request) -> Any:
        return self.do_open(partial(_LoopbackHTTPSConnection, deadline=self._deadline), req)


def _read_bounded_with_deadline(response: Any, deadline: float, max_bytes: int) -> bytes:
    """Read up to ``max_bytes`` from an HTTP response while enforcing a strict wall-clock deadline."""
    chunks: list[bytes] = []
    total = 0
    raw_sock = None
    try:
        raw_sock = response.fp.raw._sock
    except AttributeError:
        raw_sock = None
    read_fn = getattr(response, "read1", None) or response.read
    while total < max_bytes:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Koto HTTP response exceeded wall-clock deadline")
        if raw_sock is not None:
            try:
                raw_sock.settimeout(remaining)
            except OSError:
                pass
        to_read = min(_READ_CHUNK_BYTES, max_bytes - total)
        chunk = read_fn(to_read)
        if time.monotonic() > deadline:
            raise TimeoutError("Koto HTTP response exceeded wall-clock deadline")
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)


def _http_json(method: str, url: str, *, payload: dict[str, Any] | None = None, timeout: float) -> Any:
    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    deadline = time.monotonic() + max(0.01, float(timeout))
    opener = build_opener(
        ProxyHandler({}),
        _LoopbackHTTPHandler(deadline),
        _LoopbackHTTPSHandler(deadline),
        _RejectRedirects(),
    )
    request = Request(url, data=data, headers=headers, method=method)
    try:
        with opener.open(request, timeout=max(0.01, deadline - time.monotonic())) as response:
            if time.monotonic() > deadline:
                raise TimeoutError("Koto HTTP response exceeded wall-clock deadline")
            body = _read_bounded_with_deadline(response, deadline, _MAX_RESPONSE_BYTES)
    except HTTPError as exc:
        with exc:
            # Only compatibility checks inspect the body of an HTTP rejection.
            if exc.code in {400, 422}:
                try:
                    body = _read_bounded_with_deadline(exc, deadline, _MAX_RESPONSE_BYTES)
                except TimeoutError:
                    raise
                except OSError:
                    body = b""
                if time.monotonic() > deadline:
                    raise TimeoutError("Koto HTTP error response exceeded wall-clock deadline") from exc
            else:
                body = b""
        raise _KotoHTTPError(exc.code, body) from exc
    except URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise exc.reason from exc
        raise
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


def _has_explicit_failure_flag(value: Any) -> bool:
    data = _as_object(value)
    nested = _as_object(data.get("result"))
    return any(obj.get(key) is False for obj in (data, nested) for key in ("ok", "success"))


def _pending_confirmation(status: dict[str, Any]) -> tuple[bool, str | int | None]:
    for key in ("pendingConfirm", "pending_confirm"):
        value = status.get(key)
        if value is None or value is False:
            continue
        if isinstance(value, dict):
            if not value:
                continue
            cid = value.get("id")
            if (isinstance(cid, str) and cid.strip()) or type(cid) is int:
                return True, cid
            return True, None
        if isinstance(value, str):
            if value.strip():
                return True, value
            continue
        if type(value) is int:
            return True, value
        if value is True:
            return True, None
    return False, None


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


def _task_id_from(value: Any) -> str:
    data = _as_object(value)
    for key in ("taskId", "task_id", "activeTaskId", "active_task_id"):
        raw = data.get(key)
        if raw is not None and not isinstance(raw, bool):
            text = str(raw).strip()
            if text:
                return text
    return ""


def _status_matches_task(status: dict[str, Any], submitted_task_id: str, initial_task_id: str) -> bool:
    st_id = _task_id_from(status)
    if submitted_task_id:
        return not st_id or st_id == submitted_task_id
    if initial_task_id and st_id == initial_task_id:
        return False
    return True


def _status_is_busy(status: dict[str, Any]) -> bool:
    return (
        _state(status) in _BUSY_STATES
        or status.get("taskRunning") is True
        or (
            _state(status) not in _TERMINAL_STATES
            and _state(status) != "idle"
            and bool(status.get("activeTaskId") or status.get("active_task_id") or status.get("activeTurnId"))
        )
    )


def _status_finished(
    status: dict[str, Any],
    initial: dict[str, Any],
    observed_busy: bool,
    *,
    submitted_task_id: str = "",
    initial_task_id: str = "",
) -> bool:
    if not _status_matches_task(status, submitted_task_id, initial_task_id):
        return False
    if _status_is_busy(status):
        return False
    state = _state(status)
    if state == "idle":
        # Starting the session can expose idle before an accepted task runs.
        return observed_busy or _new_result(status, initial)
    st_id = _task_id_from(status)
    return state in _TERMINAL_STATES and (
        observed_busy
        or state != _state(initial)
        or _new_result(status, initial)
        or (bool(st_id) and st_id != initial_task_id)
    )


def _terminal_post_status_confirmed(
    status: dict[str, Any],
    initial: dict[str, Any],
    observed_busy: bool,
    *,
    submitted_task_id: str = "",
    initial_task_id: str = "",
) -> bool:
    """Confirm a fresh status poll proves a terminal POST task settled without pending work."""
    if not status or not _status_matches_task(status, submitted_task_id, initial_task_id):
        return False
    if _status_is_busy(status):
        return False
    state = _state(status)
    st_id = _task_id_from(status)
    if submitted_task_id:
        if st_id == submitted_task_id and state in _TERMINAL_STATES:
            return True
        if observed_busy:
            return state == "idle" or state in _TERMINAL_STATES
        return _new_result(status, initial) and (state == "idle" or state in _TERMINAL_STATES)
    if state in _TERMINAL_STATES:
        return (
            observed_busy
            or _new_result(status, initial)
            or state != _state(initial)
            or (bool(st_id) and st_id != initial_task_id)
        )
    return state == "idle"


def _remaining(deadline: float, maximum: float | None = None) -> float:
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("Koto task deadline elapsed")
    return seconds if maximum is None else min(seconds, maximum)


def _is_sole_unknown_confirm_policy_text(message: str) -> bool:
    cleaned = str(message or "").strip()
    if not cleaned or "\n" in cleaned or ";" in cleaned:
        return False
    cleaned = _ERR_PREFIX_RE.sub("", cleaned).strip()
    cleaned = _EXPECTED_HINT_SUFFIX_RE.sub("", cleaned).strip()
    cleaned = cleaned.rstrip(". ").strip()
    return bool(_UNKNOWN_CONFIRM_POLICY_RE.fullmatch(cleaned))


def _is_sole_unknown_confirm_policy_entry(value: Any, depth: int = 0) -> bool:
    if depth > 6:
        return False
    if isinstance(value, str):
        return _is_sole_unknown_confirm_policy_text(value)
    if isinstance(value, list):
        if not value or len(value) > 40:
            return False
        return all(_is_sole_unknown_confirm_policy_entry(item, depth + 1) for item in value)
    if isinstance(value, dict):
        present_list_keys = [k for k in _ERROR_LIST_KEYS if k in value and isinstance(value[k], list)]
        if present_list_keys:
            for list_key in present_list_keys:
                items = value[list_key]
                if not items or len(items) > 40:
                    return False
                if not all(_is_sole_unknown_confirm_policy_entry(item, depth + 1) for item in items):
                    return False
            for k, v in value.items():
                if k in present_list_keys or re.sub(r"[^a-z0-9]", "", k.lower()) in _ERROR_METADATA_KEYS:
                    continue
                if isinstance(v, str) and v.strip():
                    if _ERROR_CODE_TOKEN_RE.fullmatch(v.strip()) or v.strip().lower() in {
                        "validation error", "validation failed", "bad request", "invalid request",
                    }:
                        continue
                    if not _is_sole_unknown_confirm_policy_text(v):
                        return False
                elif isinstance(v, (list, dict)):
                    if not _is_sole_unknown_confirm_policy_entry(v, depth + 1):
                        return False
            return True
        matched_any = False
        for k, v in list(value.items())[:40]:
            norm_k = re.sub(r"[^a-z0-9]", "", k.lower())
            if norm_k in _ERROR_METADATA_KEYS:
                continue
            if isinstance(v, str):
                text = v.strip()
                if not text:
                    continue
                if _is_sole_unknown_confirm_policy_text(text):
                    matched_any = True
                elif norm_k in {"field", "param", "parameter", "property", "key", "loc"} and text.lower().replace("_", "") == "confirmpolicy":
                    continue
                elif _ERROR_CODE_TOKEN_RE.fullmatch(text):
                    continue
                else:
                    return False
            elif isinstance(v, (dict, list)):
                if not _is_sole_unknown_confirm_policy_entry(v, depth + 1):
                    return False
                matched_any = True
        return matched_any
    return False


def _is_unknown_confirm_policy_error(exc: _KotoHTTPError) -> bool:
    if exc.code not in {400, 422}:
        return False
    text = exc.body.decode("utf-8", errors="replace").strip()
    if not text:
        return False
    try:
        parsed = json.loads(text)
    except ValueError:
        return _is_sole_unknown_confirm_policy_text(text)
    return _is_sole_unknown_confirm_policy_entry(parsed)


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
            if not _is_unknown_confirm_policy_error(exc):
                raise
            if interrupted.is_set():
                return
            legacy_payload = {key: value for key, value in payload.items() if key != "confirmPolicy"}
            response = request("POST", "task", payload=legacy_payload, timeout=_remaining(deadline))
        future.set_result(response)
    except Exception as exc:
        future.set_exception(exc)


def _try_request(request: Callable[..., Any], method: str, endpoint: str, *, timeout: float = _CLEANUP_TIMEOUT, **kwargs: Any) -> Any:
    cap = max(0.05, float(timeout))
    done: Future[Any] = Future()

    def _run() -> None:
        try:
            done.set_result(request(method, endpoint, timeout=cap, **kwargs))
        except _HTTP_FAILURES:
            done.set_result(None)
        except Exception:
            done.set_result(None)

    thread = threading.Thread(target=_run, name=f"hflow-koto-try-{endpoint}", daemon=True)
    thread.start()
    thread.join(timeout=cap)
    return done.result() if done.done() else None


def _cb_status_confirmed(
    status: dict[str, Any],
    initial: dict[str, Any],
    observed_busy: bool,
    *,
    submitted_task_id: str = "",
    initial_task_id: str = "",
) -> bool:
    """Confirm a fresh status poll proves the current task has finished before accepting a callback."""
    if not status or not _status_matches_task(status, submitted_task_id, initial_task_id):
        return False
    if _status_is_busy(status):
        return False
    if _status_finished(
        status,
        initial,
        observed_busy,
        submitted_task_id=submitted_task_id,
        initial_task_id=initial_task_id,
    ):
        return True
    state = _state(status)
    if state == "idle":
        return observed_busy or _new_result(status, initial)
    return False


@dataclass
class _TaskOutcome:
    task_result: Any = None
    status_result: dict[str, Any] = field(default_factory=dict)
    status: str = ""
    reason: str = ""
    confirm_blocked: bool = False
    observed_busy: bool = False
    error_cleared: bool = False
    recorded_failure: dict[str, Any] = field(default_factory=dict)


def _start_session(
    request: Callable[..., Any],
    initial_status: dict[str, Any],
    target_app: str,
    deadline: float,
) -> _TaskOutcome | None:
    has_pending, _pending_id = _pending_confirmation(initial_status)
    if not _inactive(initial_status) or has_pending:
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

    def deny(confirmation: str | int | None) -> _TaskOutcome:
        interrupted.set()
        if confirmation is not None:
            _try_request(
                request,
                "POST",
                "confirm",
                timeout=min(0.5, _CLEANUP_TIMEOUT),
                payload={"id": confirmation, "approve": False},
            )
        _try_request(request, "POST", "emergency-stop", timeout=_CLEANUP_TIMEOUT, payload={})
        return _TaskOutcome(
            status="blocked",
            reason="Fail-closed policy blocked Koto confirmation and requested an emergency stop",
            confirm_blocked=True,
        )

    has_pending, confirmation = _pending_confirmation(initial_status)
    if has_pending:
        return deny(confirmation)

    future: Future[Any] = Future()
    threading.Thread(
        target=_submit_task,
        args=(request, payload, deadline, interrupted, future),
        name="hflow-koto-task",
        daemon=True,
    ).start()
    latest: dict[str, Any] = {}
    recorded_failures_by_task: dict[str, dict[str, Any]] = {}
    busy_task_ids: set[str] = set()
    observed_busy_idless = False
    error_cleared = False
    next_poll = 0.0
    task_result = None
    task_error = ""
    initial_task_id = _task_id_from(initial_status)
    submitted_task_id = ""

    def _observed_busy_for_task() -> bool:
        if submitted_task_id:
            return (submitted_task_id in busy_task_ids) or observed_busy_idless
        return observed_busy_idless

    def _recorded_failure_for_task() -> dict[str, Any]:
        if submitted_task_id:
            return recorded_failures_by_task.get(submitted_task_id) or recorded_failures_by_task.get("") or {}
        return recorded_failures_by_task.get("") or {}

    def _capture_failure(status: dict[str, Any]) -> None:
        st_id = _task_id_from(status)
        if _state(status) in _UNSUCCESSFUL_STATES or _has_explicit_failure_flag(status):
            recorded_failures_by_task[st_id] = dict(status)
            return
        is_distinct = bool(st_id) and st_id != initial_task_id
        for key in ("lastError", "error"):
            val = str(status.get(key) or "").strip()
            if val and (val != str(initial_status.get(key) or "").strip() or is_distinct or error_cleared):
                recorded_failures_by_task[st_id] = dict(status)
                return

    try:
        while time.monotonic() < deadline:
            if future.done() and task_result is None and not task_error:
                try:
                    task_result = future.result()
                    submitted_task_id = _task_id_from(task_result)
                except Exception as exc:
                    task_error = f"Koto task request failed: {_redact(str(exc))}"
            if isinstance(task_result, dict):
                has_task_pending, task_confirm_id = _pending_confirmation(task_result)
                if has_task_pending:
                    return deny(task_confirm_id)
            post_settled = future.done()
            task_done = _task_finished(task_result)
            cb_ready = report_ready()
            completion = (cb_ready and post_settled) or task_done
            now = time.monotonic()
            if completion or task_error or now >= next_poll:
                status_ok = False
                matches_task = False
                try:
                    raw_status = request("GET", "status", timeout=_remaining(deadline, _POLL_REQUEST_TIMEOUT))
                    if isinstance(raw_status, dict):
                        status = raw_status
                        status_ok = True
                    else:
                        status = {}
                except _HTTP_FAILURES:
                    status = {}
                next_poll = time.monotonic() + poll_interval
                has_pending, confirmation = _pending_confirmation(status)
                if has_pending:
                    return deny(confirmation)
                if future.done() and task_result is None and not task_error:
                    try:
                        task_result = future.result()
                        submitted_task_id = _task_id_from(task_result)
                    except Exception as exc:
                        task_error = f"Koto task request failed: {_redact(str(exc))}"
                    post_settled = True
                    task_done = _task_finished(task_result)
                    if isinstance(task_result, dict):
                        has_task_pending, task_confirm_id = _pending_confirmation(task_result)
                        if has_task_pending:
                            return deny(task_confirm_id)
                observed_busy = _observed_busy_for_task()
                if status_ok and status:
                    matches_task = _status_matches_task(status, submitted_task_id, initial_task_id)
                    if matches_task:
                        if not str(status.get("lastError") or "").strip() and not str(status.get("error") or "").strip():
                            error_cleared = True
                        _capture_failure(status)
                if task_error and time.monotonic() < deadline:
                    interrupted.set()
                    _try_request(request, "POST", "emergency-stop", payload={})
                    return _TaskOutcome(
                        task_result,
                        latest,
                        "capture_error",
                        task_error,
                        observed_busy=observed_busy,
                        error_cleared=error_cleared,
                        recorded_failure=_recorded_failure_for_task(),
                    )
                if status_ok and status:
                    if post_settled and _status_finished(
                        status,
                        initial_status,
                        observed_busy,
                        submitted_task_id=submitted_task_id,
                        initial_task_id=initial_task_id,
                    ):
                        return _TaskOutcome(
                            task_result,
                            status,
                            observed_busy=observed_busy,
                            error_cleared=error_cleared,
                            recorded_failure=_recorded_failure_for_task(),
                        )
                    if matches_task:
                        if _status_is_busy(status):
                            st_id = _task_id_from(status)
                            if st_id:
                                if st_id != initial_task_id:
                                    busy_task_ids.add(st_id)
                            else:
                                observed_busy_idless = True
                            observed_busy = _observed_busy_for_task()
                        if _new_result(status, initial_status):
                            latest = status
                if task_done and status_ok and _terminal_post_status_confirmed(
                    status,
                    initial_status,
                    observed_busy,
                    submitted_task_id=submitted_task_id,
                    initial_task_id=initial_task_id,
                ):
                    return _TaskOutcome(
                        task_result,
                        status or latest,
                        observed_busy=observed_busy,
                        error_cleared=error_cleared,
                        recorded_failure=_recorded_failure_for_task(),
                    )
                if cb_ready and post_settled and status_ok and _cb_status_confirmed(
                    status,
                    initial_status,
                    observed_busy,
                    submitted_task_id=submitted_task_id,
                    initial_task_id=initial_task_id,
                ):
                    return _TaskOutcome(
                        task_result,
                        status or latest,
                        observed_busy=observed_busy,
                        error_cleared=error_cleared,
                        recorded_failure=_recorded_failure_for_task(),
                    )
            # A synchronous task or report callback can finish between status polls.
            time.sleep(max(0.0, min(0.05, next_poll - time.monotonic(), deadline - time.monotonic())))
        interrupted.set()
        _try_request(request, "POST", "emergency-stop", payload={})
        return _TaskOutcome(
            task_result,
            latest,
            "timeout",
            "Koto timed out waiting for task completion",
            observed_busy=_observed_busy_for_task(),
            error_cleared=error_cleared,
            recorded_failure=_recorded_failure_for_task(),
        )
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


def _native_error_text(outcome: _TaskOutcome, initial_status: dict[str, Any] | None = None) -> str:
    initial = initial_status or {}
    initial_task_id = _task_id_from(initial)
    if isinstance(outcome.task_result, dict):
        for key in ("lastError", "error"):
            val = str(outcome.task_result.get(key) or "").strip()
            if val:
                return _redact(val)
    for src in (outcome.status_result, outcome.recorded_failure):
        if not isinstance(src, dict) or not src:
            continue
        st_id = _task_id_from(src)
        is_distinct_task = bool(st_id) and st_id != initial_task_id
        for key in ("lastError", "error"):
            val = str(src.get(key) or "").strip()
            if not val:
                continue
            initial_val = str(initial.get(key) or "").strip()
            if (
                val != initial_val
                or is_distinct_task
                or outcome.error_cleared
                or _state(src) in _UNSUCCESSFUL_STATES
                or _has_explicit_failure_flag(src)
            ):
                return _redact(val)
    return ""


def _verdict_fallback(outcome: _TaskOutcome, initial_status: dict[str, Any] | None = None) -> str:
    states = {_state(outcome.task_result), _state(outcome.status_result), _state(outcome.recorded_failure)}
    if outcome.confirm_blocked:
        return "BLOCKED"
    if outcome.status in {"timeout", "capture_error"}:
        return "FAIL"
    if states & _BLOCKED_STATES:
        return "BLOCKED"
    if states & _FAILED_STATES:
        return "FAIL"
    if (
        _has_explicit_failure_flag(outcome.task_result)
        or _has_explicit_failure_flag(outcome.status_result)
        or _has_explicit_failure_flag(outcome.recorded_failure)
    ):
        return "FAIL"
    if _native_error_text(outcome, initial_status):
        return "FAIL"
    return "PASS" if states & _TERMINAL_STATES else "BLOCKED"


def _apply_native_failure(
    report: dict[str, Any],
    *,
    fallback: str,
    unsuccessful: bool,
    native_error: str,
) -> dict[str, Any]:
    if unsuccessful or native_error:
        report["overall"] = fallback
        report["status"] = fallback
        if native_error:
            observations = list(report.get("observations") or [])
            if native_error not in observations:
                observations.append(f"Koto native error: {native_error}")
            report["observations"] = observations
            if not str(report.get("summary") or "").strip():
                report["summary"] = native_error
                report["notes"] = native_error
    return report


def _resolve_report(
    outcome: _TaskOutcome,
    callback: dict[str, Any],
    *,
    initial_status: dict[str, Any] | None = None,
) -> dict[str, Any]:
    fallback = _verdict_fallback(outcome, initial_status)
    native_error = _native_error_text(outcome, initial_status)
    states = {_state(outcome.task_result), _state(outcome.status_result), _state(outcome.recorded_failure)}
    unsuccessful = (
        bool(states & _UNSUCCESSFUL_STATES)
        or _has_explicit_failure_flag(outcome.task_result)
        or _has_explicit_failure_flag(outcome.status_result)
        or _has_explicit_failure_flag(outcome.recorded_failure)
    )
    if outcome.confirm_blocked or outcome.status in {"timeout", "capture_error"}:
        report = normalize_agent_report({"summary": outcome.reason}, fallback_status=fallback)
        if native_error:
            return _apply_native_failure(report, fallback=fallback, unsuccessful=True, native_error=native_error)
        return report
    if callback:
        report = normalize_agent_report(_compact_value(callback), fallback_status=fallback)
        return _apply_native_failure(report, fallback=fallback, unsuccessful=unsuccessful, native_error=native_error)

    natural_report = None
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
            return _apply_native_failure(report, fallback=fallback, unsuccessful=unsuccessful, native_error=native_error)
    if natural_report is not None:
        return _apply_native_failure(natural_report, fallback=fallback, unsuccessful=unsuccessful, native_error=native_error)
    return normalize_agent_report(
        {"summary": native_error or "Koto ended the task without a verification report."},
        fallback_status="BLOCKED" if fallback == "PASS" else fallback,
    )


def _read_local_report(path: Path) -> dict[str, Any]:
    try:
        if not path.is_symlink() and path.is_file() and path.stat().st_size <= _MAX_RESPONSE_BYTES:
            return _load_report(path)
    except (OSError, RecursionError):
        pass
    return {}


def _koto_get_active_window_rect() -> tuple[float, float, float, float] | None:
    return _default_get_active_window_rect(
        cg_probe=partial(_cg_frontmost_window_rect, ignored_owners=_KOTO_IGNORED_DISPLAY_OWNERS),
    )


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
            if (
                has_symlink_component(out)
                or has_symlink_component(frames_dir, base=out)
                or has_symlink_component(report_path, base=out)
                or has_symlink_component(prompt_path, base=out)
            ):
                result.update(status="capture_error", reason="unsafe_output: symlink path rejected")
                return result
            purge_stale_keyframes(frames_dir, base_dir=out)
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
                        get_active_window_rect=ops.get("get_active_window_rect", _koto_get_active_window_rect),
                        get_display_bounds=ops.get("get_display_bounds", _get_display_bounds),
                        capture_screen=ops.get("capture_screen", _default_capture_screen),
                        base_dir=out,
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
                        report = _resolve_report(outcome, callback, initial_status=initial_status)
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
