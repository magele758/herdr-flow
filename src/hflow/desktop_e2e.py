"""Shared pure-stdlib desktop E2E capture substrate (logs, report server, display tracking, report extraction)."""

from __future__ import annotations

from contextlib import contextmanager
import ctypes
import fcntl
import html
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Iterator, Mapping
from urllib.parse import parse_qs

DEFAULT_REPORT_FILENAME = "desktop-report.json"
DEFAULT_DESKTOP_LOCK_PATH = Path("/tmp/hflow-desktop-e2e.lock")

_K_CG_WINDOW_LIST_ON_SCREEN_ONLY = 1
_K_CG_WINDOW_LIST_EXCLUDE_DESKTOP_ELEMENTS = 16
_K_CF_STRING_UTF8 = 0x08000100
_K_CF_NUMBER_SINT32 = 3
_K_AX_VALUE_CGPOINT = 1
_K_AX_VALUE_CGSIZE = 2
_AX_MESSAGING_TIMEOUT_SECS = 0.5
_IGNORED_DISPLAY_OWNERS = frozenset({
    "skydive",
    "dock",
    "control center",
    "notification center",
    "window server",
    "systemuiserver",
    "spotlight",
    "screensaverengine",
    "loginwindow",
})
_KOTO_IGNORED_DISPLAY_OWNERS = _IGNORED_DISPLAY_OWNERS | frozenset({"koto", "iah-desktop"})

_BEARER_RE = re.compile(r"Bearer\s+[A-Za-z0-9._+\-/=]+", re.I)
_SECRET_KEY_PATTERN = (
    r"xsec_token|access[_-]?token|accessToken|auth[_-]?token|authToken|"
    r"refresh[_-]?token|refreshToken|id[_-]?token|idToken|session[_-]?token|sessionToken|"
    r"api[_-]?key|apiKey|client[_-]?secret|clientSecret|private[_-]?key|privateKey|"
    r"token|password|passwd|secret|authorization|cookie|set-cookie"
)
_JSON_SECRET_RE = re.compile(
    rf"""(["'])({_SECRET_KEY_PATTERN})\1(\s*:\s*)("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')""",
    re.I,
)
_SECRET_RE = re.compile(
    rf"""(?i)\b({_SECRET_KEY_PATTERN})\s*[:=]\s*(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|([^\s&"',;]+))"""
)
_HTTP_5XX_PATTERN = (
    r"(?:"
    r"\bHTTP(?:/\d(?:\.\d)?)?[\"']?\s+5\d\d\b"
    r"|\b(?:status(?:_?code)?|http_?status)\s*[:=]\s*[\"']?5\d\d\b"
    r"|\b50[0-4]\s+(?:Internal\s+Server\s+Error|Not\s+Implemented|Bad\s+Gateway|Service\s+Unavailable|Gateway\s+Time-?out)\b"
    r")"
)
_ERROR_RE = re.compile(
    rf"(?:\bERROR\b|\bFATAL\b|\bException\b|\bTraceback\b|{_HTTP_5XX_PATTERN})",
    re.I,
)
_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*(\{[\s\S]*?\})\s*```", re.IGNORECASE)
_SENSITIVE_REPORT_KEYS = frozenset({
    "authorization",
    "cookie",
    "cookies",
    "setcookie",
    "headers",
    "requestheaders",
    "responseheaders",
    "token",
    "accesstoken",
    "authtoken",
    "refreshtoken",
    "idtoken",
    "sessiontoken",
    "xsectoken",
    "apikey",
    "secret",
    "clientsecret",
    "password",
    "passwd",
    "privatekey",
})
_VALID_OVERALL_STATUSES = frozenset({"PASS", "FAIL", "BLOCKED"})
_MAX_REPORT_SUMMARY_CHARS = 2000
_MAX_REPORT_LIST_ITEMS = 40
_MAX_REPORT_DEPTH = 6


def _is_sensitive_key(key: str) -> bool:
    norm = re.sub(r"[^a-z0-9]", "", str(key or "").lower())
    return norm in _SENSITIVE_REPORT_KEYS


def _redact(text: str) -> str:
    text = _BEARER_RE.sub("Bearer <REDACTED>", str(text or ""))
    text = _JSON_SECRET_RE.sub(
        lambda m: f"{m.group(1)}{m.group(2)}{m.group(1)}{m.group(3)}{m.group(4)[0]}<REDACTED>{m.group(4)[0]}",
        text,
    )
    return _SECRET_RE.sub(lambda m: f"{m.group(1)}=<REDACTED>", text)


redact_log_text = _redact


def _error_lines(text: str) -> list[str]:
    return [_redact(line).strip() for line in text.splitlines() if _ERROR_RE.search(line)]


def _bounded_tail(text: str, limit: int) -> str:
    data = text.encode("utf-8", "replace")
    if len(data) <= limit:
        return text
    return data[-limit:].decode("utf-8", "replace")


def snapshot_log_offsets(paths: list[str]) -> dict[str, int]:
    result: dict[str, int] = {}
    for raw in paths or []:
        name = str(raw)
        path = Path(name)
        try:
            if not path.is_symlink() and path.is_file():
                result[name] = path.stat().st_size
        except OSError:
            pass
    return result


def _read_log_delta(path: Path, offset: int, limit: int) -> tuple[str, int]:
    try:
        if path.is_symlink() or not path.is_file():
            return "", 0
        size = path.stat().st_size
        start = offset if size >= offset else max(0, size - limit)
        with path.open("rb") as handle:
            handle.seek(start)
            data = handle.read(limit)
        return data.decode("utf-8", "replace"), len(data)
    except OSError:
        return "", 0


def _terminate_process(proc: subprocess.Popen[Any]) -> None:
    try:
        os.killpg(proc.pid, signal.SIGTERM)
        time.sleep(0.05)
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
    except (OSError, ProcessLookupError):
        try:
            proc.kill()
        except OSError:
            pass


class ServerLogCollector:
    """Snapshot file log offsets before capture and collect bounded redacted deltas afterward."""

    snapshot_log_offsets = staticmethod(snapshot_log_offsets)

    @staticmethod
    def collect_server_logs(
        paths: list[str],
        offsets: dict[str, int],
        *,
        log_command: str = "",
        cwd: str = ".",
        max_bytes_per_source: int = 16384,
        command_timeout_secs: int = 15,
    ) -> list[dict[str, Any]]:
        limit = max(1, int(max_bytes_per_source))
        records: list[dict[str, Any]] = []
        for raw in paths or []:
            name = str(raw)
            text, byte_count = _read_log_delta(Path(name), int(offsets.get(name, 0)), limit)
            if not text and byte_count == 0:
                continue
            redacted = _redact(text)
            errors = _error_lines(redacted)
            records.append({
                "source": name,
                "kind": "file",
                "bytes_delta": byte_count,
                "error_count": len(errors),
                "error_lines": errors,
                "tail": _bounded_tail(redacted, limit),
            })
        if log_command and str(log_command).strip():
            output = ""
            timed_out = False
            proc: subprocess.Popen[Any] | None = None
            try:
                proc = subprocess.Popen(
                    str(log_command),
                    shell=True,
                    cwd=cwd,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
                try:
                    stdout, _ = proc.communicate(timeout=max(0.1, float(command_timeout_secs)))
                    output = (stdout or b"").decode("utf-8", "replace") if isinstance(stdout, bytes) else str(stdout or "")
                except subprocess.TimeoutExpired as exc:
                    timed_out = True
                    captured = exc.output or b""
                    _terminate_process(proc)
                    stdout, _ = proc.communicate()
                    if stdout:
                        captured = (captured or b"") + stdout
                    output = captured.decode("utf-8", "replace") if isinstance(captured, bytes) else str(captured or "")
            except (OSError, ValueError) as exc:
                output = f"ERROR log command failed: {exc}"
            redacted = _redact(output)
            errors = _error_lines(redacted)
            if timed_out:
                errors.append("ERROR log command timed out")
            records.append({
                "source": _redact(str(log_command)),
                "kind": "command",
                "bytes_delta": len(output.encode("utf-8", "replace")),
                "error_count": len(errors),
                "error_lines": errors,
                "tail": _bounded_tail(redacted, limit),
            })
        return records

    def __init__(self, paths: list[str] | None = None, **kwargs: Any) -> None:
        self.paths = list(paths or [])
        self.options = kwargs
        self.offsets: dict[str, int] = {}

    def snapshot(self) -> dict[str, int]:
        self.offsets = snapshot_log_offsets(self.paths)
        return dict(self.offsets)

    def collect(self, **kwargs: Any) -> list[dict[str, Any]]:
        options = dict(self.options)
        options.update(kwargs)
        return self.collect_server_logs(self.paths, self.offsets, **options)


collect_server_logs = ServerLogCollector.collect_server_logs


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(dict(payload), handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _load_report(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return dict(value) if isinstance(value, Mapping) else {"report": value}
    except (OSError, ValueError, UnicodeDecodeError):
        return {}


class ReportServer:
    """Loopback HTTP server collecting structured JSON or HTML form verification reports."""

    def __init__(
        self,
        server: ThreadingHTTPServer,
        thread: threading.Thread,
        out_dir: Path,
        run_id: str,
        event: threading.Event,
        *,
        report_filename: str = DEFAULT_REPORT_FILENAME,
    ) -> None:
        self.server, self.httpd, self.thread = server, server, thread
        self.out_dir, self.run_id, self.event = out_dir, run_id, event
        self.done = event
        self.report_path = out_dir / report_filename
        self.report_file = self.report_path
        self.url = self.report_url = f"http://127.0.0.1:{server.server_port}/report"
        self.api_url = self.callback_url = f"http://127.0.0.1:{server.server_port}/api/report"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        if self.thread.is_alive():
            self.thread.join(timeout=2)

    stop = close
    shutdown = close

    def __iter__(self):
        # Convenience for callers that prefer ``server, url, event = ...``.
        yield self.server
        yield self.url
        yield self.event

    def __enter__(self) -> "ReportServer":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()


def start_report_server(
    run_id: str,
    criteria: list[str],
    out_dir: Path,
    *,
    report_filename: str = DEFAULT_REPORT_FILENAME,
    title: str = "Desktop E2E report",
    heading_prefix: str = "Desktop E2E run",
    server_version: str = "hflow-desktop-e2e/1",
    form_id: str = "desktop-report-form",
    success_message: str = "Report submitted successfully. You may end this task now.",
    thread_name: str = "hflow-desktop-report",
    report_server_cls: type[ReportServer] = ReportServer,
) -> ReportServer:
    output = Path(out_dir)
    output.mkdir(parents=True, exist_ok=True)
    accepted = [str(item) for item in (criteria or [])]
    event = threading.Event()
    safe_title = html.escape(title)
    safe_heading = html.escape(f"{heading_prefix} {run_id}")
    safe_form_id = html.escape(form_id)
    safe_success = json.dumps(success_message)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_: Any) -> None:
            return

        def _write(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] not in ("/", "/report"):
                self._write(HTTPStatus.NOT_FOUND, b"not found", "text/plain; charset=utf-8")
                return
            rows = []
            for index, criterion in enumerate(accepted):
                safe = html.escape(criterion)
                rows.append(
                    f'<fieldset style="margin:10px 0;padding:10px;border:1px solid #d0d7de;border-radius:8px">'
                    f'<legend style="font-weight:600">{safe}</legend>'
                    f'<input type="hidden" name="criterion_{index}" value="{safe}">'
                    f'<select name="status_{index}" style="padding:6px;margin-right:8px"><option>PASS</option><option>FAIL</option><option>BLOCKED</option></select>'
                    f'<input name="evidence_{index}" placeholder="Evidence" size="64" style="padding:6px;width:78%">'
                    f"</fieldset>"
                )
            body = (
                f"<!doctype html><meta charset=utf-8><title>{safe_title}</title>"
                '<body style="font-family:-apple-system,BlinkMacSystemFont,sans-serif;max-width:860px;margin:20px auto;padding:0 16px">'
                f"<h1>{safe_heading}</h1>"
                f'<form id="{safe_form_id}" method="post" action="/api/report">'
                + "".join(rows)
                + '<div style="margin:12px 0"><label>Overall <select name="overall_status" style="padding:6px"><option>PASS</option><option>FAIL</option><option>BLOCKED</option></select></label></div>'
                + '<div style="margin:12px 0"><label>Notes<br><textarea name="notes" rows="4" style="width:100%;padding:6px"></textarea></label></div>'
                + '<button type="submit" style="padding:10px 20px;font-size:15px;font-weight:700;background:#1a7f37;color:#fff;border:none;border-radius:8px;cursor:pointer">Submit Report</button>'
                + "</form>"
                + '<div id="submit-result" style="display:none;margin-top:12px;padding:10px;border-radius:8px;background:#dafbe1;color:#116329;font-weight:600"></div>'
                + "<script>"
                + f"document.getElementById({json.dumps(form_id)}).addEventListener('submit', async function(e){{"
                + "e.preventDefault();const form=e.currentTarget;const fd=new URLSearchParams(new FormData(form));"
                + "const res=await fetch('/api/report',{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:fd.toString()});"
                + "const box=document.getElementById('submit-result');box.style.display='block';"
                + f"box.textContent=res.ok?{safe_success}:'Submit failed: HTTP '+res.status;"
                + "});"
                + "</script></body>"
            ).encode()
            self._write(HTTPStatus.OK, body, "text/html; charset=utf-8")

        def do_POST(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] != "/api/report":
                self._write(HTTPStatus.NOT_FOUND, b"not found", "text/plain; charset=utf-8")
                return
            try:
                length = min(int(self.headers.get("Content-Length", "0")), 2 * 1024 * 1024)
            except ValueError:
                length = 0
            raw = self.rfile.read(max(0, length))
            payload: dict[str, Any]
            is_json = "json" in self.headers.get("Content-Type", "").lower()
            if is_json:
                try:
                    parsed = json.loads(raw.decode())
                    payload = dict(parsed) if isinstance(parsed, Mapping) else {"report": parsed}
                except (ValueError, UnicodeDecodeError):
                    payload = {"status": "BLOCKED", "notes": "Invalid JSON callback"}
            else:
                values = parse_qs(raw.decode("utf-8", "replace"), keep_blank_values=True)
                payload = {key: vals[-1] if len(vals) == 1 else vals for key, vals in values.items()}
                payload["cases"] = [
                    {
                        "criterion": criterion,
                        "status": payload.get(f"status_{i}", "BLOCKED"),
                        "evidence": payload.get(f"evidence_{i}", ""),
                    }
                    for i, criterion in enumerate(accepted)
                ]
                payload["status"] = payload.get("overall_status", payload.get("status", "BLOCKED"))
            # JSON callbacks are an already-structured contract and are written
            # byte-for-byte as supplied. Form callbacks receive server metadata.
            if not is_json:
                payload.setdefault("run_id", run_id)
                payload.setdefault("criteria", accepted)
                payload["received_at"] = time.time()
            try:
                _atomic_json(output / report_filename, payload)
                event.set()
                self._write(HTTPStatus.OK, b'{"ok":true}', "application/json")
            except OSError as exc:
                self._write(HTTPStatus.INTERNAL_SERVER_ERROR, _redact(str(exc)).encode(), "text/plain; charset=utf-8")

    Handler.server_version = server_version
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, name=thread_name, daemon=True)
    thread.start()
    return report_server_cls(server, thread, output, str(run_id), event, report_filename=report_filename)


class _CGPoint(ctypes.Structure):
    _fields_ = [("x", ctypes.c_double), ("y", ctypes.c_double)]


class _CGSize(ctypes.Structure):
    _fields_ = [("width", ctypes.c_double), ("height", ctypes.c_double)]


class _CGRect(ctypes.Structure):
    _fields_ = [("origin", _CGPoint), ("size", _CGSize)]


def _load_cg_cf() -> tuple[Any, Any]:
    cg = ctypes.CDLL("/System/Library/Frameworks/CoreGraphics.framework/CoreGraphics")
    cf = ctypes.CDLL("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation")
    cg.CGEventCreateKeyboardEvent.argtypes = [ctypes.c_void_p, ctypes.c_uint16, ctypes.c_bool]
    cg.CGEventCreateKeyboardEvent.restype = ctypes.c_void_p
    cg.CGEventCreateMouseEvent.argtypes = [ctypes.c_void_p, ctypes.c_uint32, _CGPoint, ctypes.c_uint32]
    cg.CGEventCreateMouseEvent.restype = ctypes.c_void_p
    cg.CGEventSetFlags.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
    cg.CGEventSetFlags.restype = None
    cg.CGEventPost.argtypes = [ctypes.c_uint32, ctypes.c_void_p]
    cg.CGEventPost.restype = None
    cf.CFRelease.argtypes = [ctypes.c_void_p]
    cf.CFRelease.restype = None
    return cg, cf


def _load_cg_window_cf() -> tuple[Any, Any]:
    cg, cf = _load_cg_cf()
    cg.CGWindowListCopyWindowInfo.argtypes = [ctypes.c_uint32, ctypes.c_uint32]
    cg.CGWindowListCopyWindowInfo.restype = ctypes.c_void_p
    cg.CGRectMakeWithDictionaryRepresentation.argtypes = [ctypes.c_void_p, ctypes.POINTER(_CGRect)]
    cg.CGRectMakeWithDictionaryRepresentation.restype = ctypes.c_bool
    cg.CGGetActiveDisplayList.argtypes = [ctypes.c_uint32, ctypes.POINTER(ctypes.c_uint32), ctypes.POINTER(ctypes.c_uint32)]
    cg.CGGetActiveDisplayList.restype = ctypes.c_int32
    cg.CGDisplayBounds.argtypes = [ctypes.c_uint32]
    cg.CGDisplayBounds.restype = _CGRect
    cf.CFArrayGetCount.argtypes = [ctypes.c_void_p]
    cf.CFArrayGetCount.restype = ctypes.c_long
    cf.CFArrayGetValueAtIndex.argtypes = [ctypes.c_void_p, ctypes.c_long]
    cf.CFArrayGetValueAtIndex.restype = ctypes.c_void_p
    cf.CFDictionaryGetValue.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
    cf.CFDictionaryGetValue.restype = ctypes.c_void_p
    cf.CFStringCreateWithCString.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_uint32]
    cf.CFStringCreateWithCString.restype = ctypes.c_void_p
    cf.CFStringGetCString.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_long, ctypes.c_uint32]
    cf.CFStringGetCString.restype = ctypes.c_bool
    cf.CFBooleanGetValue.argtypes = [ctypes.c_void_p]
    cf.CFBooleanGetValue.restype = ctypes.c_bool
    cf.CFNumberGetValue.argtypes = [ctypes.c_void_p, ctypes.c_long, ctypes.c_void_p]
    cf.CFNumberGetValue.restype = ctypes.c_bool
    return cg, cf


def _load_ax_cf() -> tuple[Any, Any]:
    ax = ctypes.CDLL("/System/Library/Frameworks/ApplicationServices.framework/ApplicationServices")
    cf = ctypes.CDLL("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation")
    ax.AXUIElementCreateSystemWide.argtypes = []
    ax.AXUIElementCreateSystemWide.restype = ctypes.c_void_p
    ax.AXUIElementCopyAttributeValue.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p)]
    ax.AXUIElementCopyAttributeValue.restype = ctypes.c_int32
    ax.AXUIElementSetMessagingTimeout.argtypes = [ctypes.c_void_p, ctypes.c_float]
    ax.AXUIElementSetMessagingTimeout.restype = ctypes.c_int32
    ax.AXValueGetValue.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_void_p]
    ax.AXValueGetValue.restype = ctypes.c_bool
    cf.CFStringCreateWithCString.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_uint32]
    cf.CFStringCreateWithCString.restype = ctypes.c_void_p
    cf.CFRelease.argtypes = [ctypes.c_void_p]
    cf.CFRelease.restype = None
    return ax, cf


def _copy_ax_attribute(ax: Any, cf: Any, element: Any, label: str) -> int | None:
    key = cf.CFStringCreateWithCString(None, label.encode("ascii"), _K_CF_STRING_UTF8)
    if not key:
        return None
    try:
        value = ctypes.c_void_p()
        if ax.AXUIElementCopyAttributeValue(element, key, ctypes.byref(value)) == 0:
            return value.value
        return None
    finally:
        cf.CFRelease(key)


def _cf_string_to_py(cf: Any, ref: Any) -> str:
    if not ref:
        return ""
    buf = ctypes.create_string_buffer(1024)
    return buf.value.decode("utf-8", "replace") if cf.CFStringGetCString(ref, buf, len(buf), _K_CF_STRING_UTF8) else ""


def _get_frontmost_app(*, platform: str | None = None, run_fn: Callable[..., Any] | None = None) -> tuple[int | None, str]:
    """Return ``(pid, name)`` of the frontmost macOS application via ``lsappinfo``."""
    plat = sys.platform if platform is None else platform
    if plat != "darwin":
        return None, ""
    runner = subprocess.run if run_fn is None else run_fn
    try:
        front = runner(
            ["lsappinfo", "front"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        asn = (front.stdout or "").strip()
        if front.returncode != 0 or not asn:
            return None, ""
        info = runner(
            ["lsappinfo", "info", "-only", "pid", "-only", "name", asn],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
        out = info.stdout or ""
        if info.returncode != 0 or not out:
            return None, ""
        pid_match = re.search(r"\bpid\s*=\s*(\d+)", out)
        name_match = re.match(r'\s*"([^"]+)"', out)
        pid = int(pid_match.group(1)) if pid_match else None
        name = name_match.group(1).strip() if name_match else ""
        return pid, name
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return None, ""


def _list_onscreen_app_windows(
    *,
    platform: str | None = None,
    load_cg_window_cf_fn: Callable[[], tuple[Any, Any]] | None = None,
) -> list[dict[str, Any]] | None:
    """List normal-layer onscreen app windows in front-to-back Z-order via CoreGraphics."""
    plat = sys.platform if platform is None else platform
    if plat != "darwin":
        return None
    loader = _load_cg_window_cf if load_cg_window_cf_fn is None else load_cg_window_cf_fn
    try:
        cg, cf = loader()
    except (OSError, AttributeError):
        return None
    arr = cg.CGWindowListCopyWindowInfo(
        _K_CG_WINDOW_LIST_ON_SCREEN_ONLY | _K_CG_WINDOW_LIST_EXCLUDE_DESKTOP_ELEMENTS, 0
    )
    if not arr:
        return None
    keys: dict[str, Any] = {}
    windows: list[dict[str, Any]] = []
    try:
        for label in (
            "kCGWindowOwnerName",
            "kCGWindowOwnerPID",
            "kCGWindowName",
            "kCGWindowBounds",
            "kCGWindowIsOnscreen",
            "kCGWindowLayer",
            "kCGWindowNumber",
        ):
            keys[label] = cf.CFStringCreateWithCString(None, label.encode("ascii"), _K_CF_STRING_UTF8)
        count = cf.CFArrayGetCount(arr)
        for index in range(count):
            entry = cf.CFArrayGetValueAtIndex(arr, index)
            if not entry:
                continue
            layer_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowLayer"])
            layer_val = ctypes.c_int(0)
            if layer_ref:
                cf.CFNumberGetValue(layer_ref, _K_CF_NUMBER_SINT32, ctypes.byref(layer_val))
            if int(layer_val.value) != 0:
                continue
            onscreen_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowIsOnscreen"])
            if onscreen_ref and not bool(cf.CFBooleanGetValue(onscreen_ref)):
                continue
            bounds_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowBounds"])
            rect = _CGRect()
            if not bounds_ref or not cg.CGRectMakeWithDictionaryRepresentation(bounds_ref, ctypes.byref(rect)):
                continue
            if float(rect.size.width) < 200.0 or float(rect.size.height) < 150.0:
                continue
            pid_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowOwnerPID"])
            pid_val = ctypes.c_int(0)
            if pid_ref:
                cf.CFNumberGetValue(pid_ref, _K_CF_NUMBER_SINT32, ctypes.byref(pid_val))
            num_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowNumber"])
            num_val = ctypes.c_int(0)
            if num_ref:
                cf.CFNumberGetValue(num_ref, _K_CF_NUMBER_SINT32, ctypes.byref(num_val))
            windows.append({
                "id": int(num_val.value),
                "pid": int(pid_val.value),
                "owner": _cf_string_to_py(cf, cf.CFDictionaryGetValue(entry, keys["kCGWindowOwnerName"])),
                "name": _cf_string_to_py(cf, cf.CFDictionaryGetValue(entry, keys["kCGWindowName"])),
                "rect": (float(rect.origin.x), float(rect.origin.y), float(rect.size.width), float(rect.size.height)),
            })
        return windows
    except (OSError, AttributeError, TypeError, ValueError):
        return None
    finally:
        for ref in keys.values():
            if ref:
                cf.CFRelease(ref)
        cf.CFRelease(arr)


def _cg_frontmost_window_rect(
    *,
    frontmost_app: tuple[int | None, str] | None = None,
    app_windows: list[dict[str, Any]] | None = None,
    frontmost_app_fn: Callable[[], tuple[int | None, str]] | None = None,
    app_windows_fn: Callable[[], list[dict[str, Any]] | None] | None = None,
    ignored_owners: frozenset[str] = _IGNORED_DISPLAY_OWNERS,
) -> tuple[float, float, float, float] | None:
    """Resolve the active non-overlay app's topmost onscreen window via lsappinfo + CoreGraphics."""
    windows = (app_windows_fn() if app_windows_fn is not None else _list_onscreen_app_windows()) if app_windows is None else app_windows
    if not windows:
        return None
    pid, name = (frontmost_app_fn() if frontmost_app_fn is not None else _get_frontmost_app()) if frontmost_app is None else frontmost_app
    lower_name = (name or "").strip().lower()
    if lower_name and lower_name not in ignored_owners:
        for win in windows:
            rect = win.get("rect")
            if not isinstance(rect, (tuple, list)) or len(rect) != 4:
                continue
            win_owner = str(win.get("owner") or "").strip().lower()
            if win_owner in ignored_owners:
                continue
            if (pid is not None and win.get("pid") == pid) or (pid is None and win_owner == lower_name):
                return (float(rect[0]), float(rect[1]), float(rect[2]), float(rect[3]))
    for win in windows:
        rect = win.get("rect")
        if not isinstance(rect, (tuple, list)) or len(rect) != 4:
            continue
        win_owner = str(win.get("owner") or "").strip().lower()
        if win_owner in ignored_owners:
            continue
        return (float(rect[0]), float(rect[1]), float(rect[2]), float(rect[3]))
    return None


def _ax_focused_window_rect(
    *,
    load_ax_cf_fn: Callable[[], tuple[Any, Any]] | None = None,
    copy_ax_attr_fn: Callable[[Any, Any, Any, str], int | None] | None = None,
) -> tuple[float, float, float, float] | None:
    """Read the frontmost app's focused window via Accessibility API when available."""
    loader = _load_ax_cf if load_ax_cf_fn is None else load_ax_cf_fn
    copier = _copy_ax_attribute if copy_ax_attr_fn is None else copy_ax_attr_fn
    try:
        ax, cf = loader()
        system = ax.AXUIElementCreateSystemWide()
        if not system:
            return None
        refs = [system]

        def copy_attribute(element: Any, label: str) -> int | None:
            value = copier(ax, cf, element, label)
            if value:
                refs.append(value)
            return value

        try:
            app = copy_attribute(system, "AXFocusedApplication")
            if not app:
                return None
            ax.AXUIElementSetMessagingTimeout(app, _AX_MESSAGING_TIMEOUT_SECS)
            window = copy_attribute(app, "AXFocusedWindow")
            if not window:
                return None
            ax.AXUIElementSetMessagingTimeout(window, _AX_MESSAGING_TIMEOUT_SECS)
            position = copy_attribute(window, "AXPosition")
            point = _CGPoint()
            if not position or not ax.AXValueGetValue(position, _K_AX_VALUE_CGPOINT, ctypes.byref(point)):
                return None
            size = copy_attribute(window, "AXSize")
            dimensions = _CGSize()
            if not size or not ax.AXValueGetValue(size, _K_AX_VALUE_CGSIZE, ctypes.byref(dimensions)):
                return None
            return point.x, point.y, dimensions.width, dimensions.height
        finally:
            for ref in reversed(refs):
                cf.CFRelease(ref)
    except (OSError, AttributeError, TypeError, ValueError):
        return None


def _default_get_active_window_rect(
    *,
    platform: str | None = None,
    ax_probe: Callable[[], tuple[float, float, float, float] | None] | None = None,
    cg_probe: Callable[[], tuple[float, float, float, float] | None] | None = None,
) -> tuple[float, float, float, float] | None:
    """Read the frontmost app's focused window in global screen coordinates."""
    plat = sys.platform if platform is None else platform
    if plat != "darwin":
        return None
    rect = ax_probe() if ax_probe is not None else _ax_focused_window_rect()
    if rect is not None:
        return rect
    return cg_probe() if cg_probe is not None else _cg_frontmost_window_rect()


def _get_display_bounds(
    *,
    platform: str | None = None,
    load_cg_window_cf_fn: Callable[[], tuple[Any, Any]] | None = None,
) -> list[tuple[float, float, float, float]]:
    plat = sys.platform if platform is None else platform
    if plat != "darwin":
        return []
    loader = _load_cg_window_cf if load_cg_window_cf_fn is None else load_cg_window_cf_fn
    try:
        cg, _ = loader()
        ids = (ctypes.c_uint32 * 16)()
        count = ctypes.c_uint32(0)
        if cg.CGGetActiveDisplayList(16, ids, ctypes.byref(count)) != 0:
            return []
        result: list[tuple[float, float, float, float]] = []
        for idx in range(min(int(count.value), 16)):
            bounds = cg.CGDisplayBounds(ids[idx])
            result.append((
                float(bounds.origin.x),
                float(bounds.origin.y),
                float(bounds.size.width),
                float(bounds.size.height),
            ))
        return result
    except (OSError, AttributeError, TypeError, ValueError):
        return []


def _display_index_for_point(
    x: float,
    y: float,
    displays: list[tuple[float, float, float, float]] | None = None,
) -> int | None:
    """Return the 1-based screencapture -D display index containing (x, y), or closest display."""
    bounds_list = _get_display_bounds() if displays is None else list(displays)
    if not bounds_list:
        return None
    for idx, (dx, dy, dw, dh) in enumerate(bounds_list, start=1):
        if dx <= x < dx + dw and dy <= y < dy + dh:
            return idx
    best_idx = 1
    best_dist = float("inf")
    for idx, (dx, dy, dw, dh) in enumerate(bounds_list, start=1):
        cx = min(max(x, dx), dx + dw)
        cy = min(max(y, dy), dy + dh)
        dist = (x - cx) ** 2 + (y - cy) ** 2
        if dist < best_dist:
            best_dist = dist
            best_idx = idx
    return best_idx


def _display_index_for_rect(
    rect: tuple[float, float, float, float] | None,
    displays: list[tuple[float, float, float, float]],
) -> int | None:
    """Choose the display that contains the largest visible portion of the window."""
    if rect is None or not all(math.isfinite(value) for value in rect):
        return None
    x, y, width, height = rect
    best_index = None
    best_area = 0.0
    for index, (dx, dy, dw, dh) in enumerate(displays, start=1):
        overlap_width = min(x + width, dx + dw) - max(x, dx)
        overlap_height = min(y + height, dy + dh) - max(y, dy)
        if overlap_width <= 0 or overlap_height <= 0:
            continue
        area = overlap_width * overlap_height
        if area > best_area:
            best_index, best_area = index, area
    return best_index


def _default_capture_screen(
    path: Path,
    display: int | None = None,
    *,
    run_fn: Callable[..., Any] | None = None,
) -> int | None:
    """Capture the screen and return the applied display selector, if any."""
    runner = subprocess.run if run_fn is None else run_fn
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass
    if display is not None:
        try:
            display_num = int(display)
            if display_num >= 1:
                proc = runner(
                    ["screencapture", "-x", "-D", str(display_num), str(path)],
                    stdin=subprocess.DEVNULL,
                    check=False,
                    timeout=10,
                )
                if proc.returncode == 0 and path.is_file():
                    return display_num
        except (OSError, ValueError, subprocess.TimeoutExpired):
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass
    try:
        runner(["screencapture", "-x", str(path)], stdin=subprocess.DEVNULL, check=False, timeout=10)
    except (OSError, ValueError, subprocess.TimeoutExpired):
        pass
    return None


@contextmanager
def _desktop_lock(path: Path) -> Iterator[bool]:
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+")
    acquired = False
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except (BlockingIOError, OSError):
            acquired = False
        yield acquired
    finally:
        if acquired:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        handle.close()


_SYSTEM_SYMLINK_DIRS = frozenset({"/tmp", "/var", "/etc"})


def _walk_symlink_components(path: Path) -> bool:
    """Return True if any path component from root to ``path`` is a non-system symlink."""
    raw = Path(path)
    if not raw.is_absolute():
        raw = Path.cwd() / raw
    parts = raw.parts
    if not parts:
        return False
    cur = Path(parts[0])
    for part in parts[1:]:
        if part in ("", "."):
            continue
        cur = cur / part
        try:
            if cur.is_symlink() and str(cur) not in _SYSTEM_SYMLINK_DIRS:
                return True
        except OSError:
            return True
    return False


def has_symlink_component(path: Path, *, base: Path | None = None) -> bool:
    """Return True if ``path`` or any ancestor directory (including above ``base``) is a symlink."""
    candidate = Path(path)
    if base is not None:
        anchor = Path(base)
        if _walk_symlink_components(anchor) or _walk_symlink_components(candidate):
            return True
        try:
            rel = candidate.relative_to(anchor)
        except (OSError, ValueError):
            return True
        cur = anchor
        for part in rel.parts:
            cur = cur / part
            try:
                if cur.is_symlink() and str(cur) not in _SYSTEM_SYMLINK_DIRS:
                    return True
            except OSError:
                return True
        try:
            return not candidate.resolve().is_relative_to(anchor.resolve())
        except OSError:
            return True
    return _walk_symlink_components(candidate)


def purge_stale_keyframes(frames_dir: Path, *, base_dir: Path | None = None) -> None:
    """Remove stale ``frame-*.png`` files in a reused keyframes directory without following symlinks."""
    if has_symlink_component(frames_dir, base=base_dir):
        raise ValueError(f"Refusing to purge keyframes through symlink directory: {frames_dir}")
    frames_dir.mkdir(parents=True, exist_ok=True)
    if has_symlink_component(frames_dir, base=base_dir):
        raise ValueError(f"Refusing to purge keyframes through symlink directory: {frames_dir}")
    for stale in frames_dir.glob("frame-*.png"):
        try:
            if not has_symlink_component(stale, base=frames_dir):
                stale.unlink(missing_ok=True)
        except OSError:
            pass


def capture_focused_keyframe(
    frame_path: Path,
    *,
    get_active_window_rect: Callable[[], tuple[float, float, float, float] | None] = _default_get_active_window_rect,
    get_display_bounds: Callable[[], list[tuple[float, float, float, float]]] = _get_display_bounds,
    capture_screen: Callable[..., Any] = _default_capture_screen,
    fallback_point: tuple[float, float] | None = None,
    use_display_tracking: bool = True,
    base_dir: Path | None = None,
) -> tuple[bool, int | None]:
    """Capture one keyframe following the frontmost app's display; return ``(written, display_index)``."""
    if has_symlink_component(frame_path, base=base_dir):
        return False, None
    try:
        frame_path.unlink(missing_ok=True)
    except OSError:
        pass
    try:
        applied_display: int | None = None
        if use_display_tracking:
            active_rect = get_active_window_rect()
            displays = get_display_bounds()
            display = _display_index_for_rect(active_rect, displays)
            if display is None and fallback_point is not None:
                display = _display_index_for_point(fallback_point[0], fallback_point[1], displays)
            raw_display = capture_screen(frame_path, display=display)
            if isinstance(raw_display, int) and not isinstance(raw_display, bool) and raw_display >= 1:
                applied_display = raw_display
        else:
            capture_screen(frame_path)
        if has_symlink_component(frame_path, base=base_dir):
            return False, None
        return frame_path.is_file(), applied_display
    except Exception:
        return False, None


def _normalize_overall_status(raw: Any, *, fallback: str = "") -> str:
    text = str(raw or "").strip().upper()
    if text in _VALID_OVERALL_STATUSES:
        return text
    lower = text.lower()
    if lower in {"ok", "passed", "success", "succeeded", "completed", "done"}:
        return "PASS"
    if lower in {"failed", "error", "errored", "timeout", "timed_out"}:
        return "FAIL"
    if lower in {"blocked", "emergency_stopped", "stopped", "cancelled", "canceled", "confirm_blocked", "denied"}:
        return "BLOCKED"
    if fallback:
        fb = str(fallback).strip().upper()
        if fb in _VALID_OVERALL_STATUSES:
            return fb
    return ""


def _redact_report_value(value: Any, *, depth: int = 0) -> Any:
    if depth > _MAX_REPORT_DEPTH:
        return _redact(str(value))[:400]
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else 0.0
    if isinstance(value, str):
        cleaned = _redact(value)
        return cleaned[:_MAX_REPORT_SUMMARY_CHARS] if len(cleaned) > _MAX_REPORT_SUMMARY_CHARS else cleaned
    if isinstance(value, Mapping):
        clean: dict[str, Any] = {}
        for index, (raw_key, raw_val) in enumerate(value.items()):
            if index >= _MAX_REPORT_LIST_ITEMS:
                break
            key = str(raw_key)
            if _is_sensitive_key(key):
                continue
            clean[key] = _redact_report_value(raw_val, depth=depth + 1)
        return clean
    if isinstance(value, (list, tuple)):
        return [_redact_report_value(item, depth=depth + 1) for item in value[:_MAX_REPORT_LIST_ITEMS]]
    return _redact(str(value))[:400]


def redact_structured_report(report: Any) -> Any:
    """Recursively redact secrets and bound string sizes in a structured desktop E2E report."""
    return _redact_report_value(report, depth=0)


def _iter_json_objects(text: str) -> Iterator[dict[str, Any]]:
    """Yield decoded JSON dicts from fenced blocks first, then balanced ``{...}`` spans."""
    if not text:
        return
    for match in _JSON_FENCE_RE.finditer(text):
        try:
            parsed = json.loads(match.group(1))
        except (ValueError, TypeError):
            continue
        if isinstance(parsed, dict):
            yield parsed

    decoder = json.JSONDecoder()
    idx = 0
    length = len(text)
    while idx < length:
        brace = text.find("{", idx)
        if brace < 0:
            break
        try:
            parsed, end = decoder.raw_decode(text, brace)
        except (ValueError, TypeError):
            idx = brace + 1
            continue
        if isinstance(parsed, dict):
            yield parsed
        idx = max(end, brace + 1)


def _normalize_case_item(raw: Any, index: int) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        criterion = str(
            raw.get("criterion")
            or raw.get("name")
            or raw.get("title")
            or raw.get("id")
            or f"case-{index}"
        ).strip()
        status = _normalize_overall_status(raw.get("status") or raw.get("result"), fallback="BLOCKED") or "BLOCKED"
        evidence = str(raw.get("evidence") or raw.get("detail") or raw.get("notes") or "").strip()
        return {
            "criterion": _redact(criterion)[:400],
            "status": status,
            "evidence": _redact(evidence)[:600],
        }
    return {
        "criterion": f"case-{index}",
        "status": "BLOCKED",
        "evidence": _redact(str(raw))[:600],
    }


def normalize_agent_report(
    report: Mapping[str, Any] | None,
    *,
    fallback_status: str = "",
    fallback_summary: str = "",
) -> dict[str, Any]:
    """Normalize and redact a structured desktop agent report with synced ``overall`` & ``status``."""
    data = dict(report) if isinstance(report, Mapping) else {}
    redacted = _redact_report_value(data, depth=0)
    if not isinstance(redacted, dict):
        redacted = {}

    raw_cases = None
    for key in ("cases", "criteria", "results", "checks"):
        if isinstance(redacted.get(key), list):
            raw_cases = redacted.get(key)
            break
    cases = [_normalize_case_item(item, i) for i, item in enumerate(raw_cases or [], start=1)]

    overall = _normalize_overall_status(
        redacted.get("overall") or redacted.get("status") or redacted.get("overall_status"),
        fallback="",
    )
    if not overall and cases:
        case_statuses = {c["status"] for c in cases}
        if "FAIL" in case_statuses:
            overall = "FAIL"
        elif "BLOCKED" in case_statuses:
            overall = "BLOCKED"
        else:
            overall = "PASS"
    if not overall:
        overall = _normalize_overall_status(fallback_status, fallback="BLOCKED") or "BLOCKED"

    raw_obs = redacted.get("observations")
    observations: list[str] = []
    if isinstance(raw_obs, list):
        for item in raw_obs[:_MAX_REPORT_LIST_ITEMS]:
            text = _redact(str(item)).strip()
            if text:
                observations.append(text[:400])
    elif isinstance(raw_obs, str) and raw_obs.strip():
        observations.append(_redact(raw_obs.strip())[:400])

    summary = str(redacted.get("summary") or redacted.get("notes") or fallback_summary or "").strip()
    summary = _redact(summary)[:_MAX_REPORT_SUMMARY_CHARS]

    normalized = dict(redacted)
    normalized["overall"] = overall
    normalized["status"] = overall
    normalized["cases"] = cases
    normalized["observations"] = observations
    if summary:
        normalized["summary"] = summary
        normalized.setdefault("notes", summary)
    else:
        normalized.setdefault("summary", "")
    return normalized


def extract_structured_report(
    text: str,
    *,
    fallback_status: str = "",
    default_summary: str = "",
) -> dict[str, Any]:
    """Extract a structured JSON acceptance report from text, or wrap natural-language output safely."""
    raw_text = str(text or "").strip()
    best_obj: dict[str, Any] | None = None
    best_score = -1
    for obj in _iter_json_objects(raw_text):
        score = 0
        if any(k in obj for k in ("overall", "status", "overall_status")):
            score += 2
        if any(k in obj for k in ("cases", "criteria", "results", "checks")):
            score += 2
        if any(k in obj for k in ("summary", "notes", "observations")):
            score += 1
        if score > 0 and score >= best_score:
            best_score = score
            best_obj = obj

    if best_obj is not None:
        normalized = normalize_agent_report(
            best_obj,
            fallback_status=fallback_status,
            fallback_summary=default_summary,
        )
        normalized.setdefault("extracted_from", "json_block")
        return normalized

    summary_text = _redact(raw_text or default_summary).strip()[:_MAX_REPORT_SUMMARY_CHARS]
    mapped = _normalize_overall_status(fallback_status, fallback="BLOCKED") or "BLOCKED"
    observations = [summary_text[:400]] if summary_text else []
    return {
        "overall": mapped,
        "status": mapped,
        "cases": [],
        "observations": observations,
        "summary": summary_text,
        "notes": summary_text,
        "extracted_from": "summary_text",
    }


__all__ = [
    "DEFAULT_DESKTOP_LOCK_PATH",
    "DEFAULT_REPORT_FILENAME",
    "ReportServer",
    "ServerLogCollector",
    "_CGPoint",
    "_CGRect",
    "_CGSize",
    "_IGNORED_DISPLAY_OWNERS",
    "_KOTO_IGNORED_DISPLAY_OWNERS",
    "_atomic_json",
    "_ax_focused_window_rect",
    "_bounded_tail",
    "_cf_string_to_py",
    "_cg_frontmost_window_rect",
    "_copy_ax_attribute",
    "_default_capture_screen",
    "_default_get_active_window_rect",
    "_desktop_lock",
    "_display_index_for_point",
    "_display_index_for_rect",
    "_error_lines",
    "_get_display_bounds",
    "_get_frontmost_app",
    "_list_onscreen_app_windows",
    "_load_ax_cf",
    "_load_cg_cf",
    "_load_cg_window_cf",
    "_load_report",
    "_read_log_delta",
    "_redact",
    "_terminate_process",
    "capture_focused_keyframe",
    "collect_server_logs",
    "extract_structured_report",
    "has_symlink_component",
    "normalize_agent_report",
    "purge_stale_keyframes",
    "redact_log_text",
    "redact_structured_report",
    "snapshot_log_offsets",
    "start_report_server",
]
