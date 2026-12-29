"""Pure-stdlib OpenAI Skydive desktop E2E driver and log correlation."""
from __future__ import annotations

from contextlib import contextmanager
import ctypes
import sys
import fcntl
import html
import json
import math
import os
from pathlib import Path
import plistlib
import re
import signal
import subprocess
import tempfile
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Iterator, Mapping
from urllib.parse import parse_qs

DEFAULT_HOTKEY = (49, 0x80000)
DEFAULT_LOCK_PATH = Path("/tmp/hflow-skydive-desktop.lock")
REPORT_FILENAME = "skydive-report.json"
COLD_LAUNCH_SETTLE_SECS = 1.5
FOCUS_SETTLE_SECS = 0.35
PASTE_SETTLE_SECS = 0.75
POST_SUBMIT_SETTLE_SECS = 1.5
SUBMIT_CONFIRM_TIMEOUT_SECS = 2.5
SUBMIT_CONFIRM_POLL_SECS = 0.5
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
_BEARER_RE = re.compile(r"Bearer\s+[A-Za-z0-9._+\-/=]+", re.I)
_SECRET_RE = re.compile(r"(?i)\b(xsec_token|token|password|secret|api[_-]?key)\s*=\s*([^\s&]+)")
_ERROR_RE = re.compile(r"(?:\bERROR\b|\bFATAL\b|\bException\b|\bTraceback\b|\b5\d\d\b)", re.I)


def _redact(text: str) -> str:
    text = _BEARER_RE.sub("Bearer <REDACTED>", text or "")
    return _SECRET_RE.sub(lambda m: f"{m.group(1)}=<REDACTED>", text)


def _json_value(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        value = bytes(value).decode("utf-8", "replace")
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return value
    return value


def read_skydive_hotkey(plist_path: Path | None = None) -> tuple[int, int]:
    """Read ``skydive.launcherShortcut`` from Tinysky preferences."""
    path = Path(plist_path) if plist_path is not None else Path.home() / "Library" / "Preferences" / "com.openai.Tinysky.plist"
    try:
        raw = path.read_bytes()
        try:
            data: Any = plistlib.loads(raw)
        except Exception:
            data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, Mapping):
            return DEFAULT_HOTKEY
        shortcut = _json_value(data.get("skydive.launcherShortcut"))
        if shortcut is None:
            shortcut = _json_value(data.get("launcherShortcut"))
        if shortcut is None and isinstance(data.get("skydive"), Mapping):
            shortcut = _json_value(data["skydive"].get("launcherShortcut"))
        if not isinstance(shortcut, Mapping):
            return DEFAULT_HOTKEY
        return int(shortcut.get("keyCode", shortcut.get("keycode"))), int(shortcut.get("modifiers", 0))
    except (OSError, ValueError, TypeError, KeyError):
        return DEFAULT_HOTKEY


def is_skydive_available() -> tuple[bool, str]:
    """Check macOS, Accessibility trust and a known Skydive application bundle."""
    if sys.platform != "darwin":
        return False, "Skydive requires macOS"
    try:
        framework = ctypes.CDLL("/System/Library/Frameworks/ApplicationServices.framework/ApplicationServices")
        framework.AXIsProcessTrusted.argtypes = []
        framework.AXIsProcessTrusted.restype = ctypes.c_bool
        trusted = bool(framework.AXIsProcessTrusted())
    except (OSError, AttributeError):
        return False, "macOS Accessibility API is unavailable"
    if not trusted:
        return False, "macOS Accessibility permission is required"
    candidates = (
        Path("/Applications/ChatGPT.app/Contents/Resources/Skydive.app"),
        Path.home() / ".codex" / "skydive" / "Skydive.app",
    )
    for candidate in candidates:
        try:
            if candidate.is_dir():
                return True, str(candidate)
        except OSError:
            pass
    return False, "Skydive.app was not found"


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


def _error_lines(text: str) -> list[str]:
    return [_redact(line).strip() for line in text.splitlines() if _ERROR_RE.search(line)]


def _bounded_tail(text: str, limit: int) -> str:
    data = text.encode("utf-8", "replace")
    if len(data) <= limit:
        return text
    return data[-limit:].decode("utf-8", "replace")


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
    snapshot_log_offsets = staticmethod(snapshot_log_offsets)

    @staticmethod
    def collect_server_logs(paths: list[str], offsets: dict[str, int], *, log_command: str = "", cwd: str = ".", max_bytes_per_source: int = 16384, command_timeout_secs: int = 15) -> list[dict[str, Any]]:
        limit = max(1, int(max_bytes_per_source))
        records: list[dict[str, Any]] = []
        for raw in paths or []:
            name = str(raw)
            text, byte_count = _read_log_delta(Path(name), int(offsets.get(name, 0)), limit)
            if not text and byte_count == 0:
                continue
            redacted = _redact(text)
            errors = _error_lines(redacted)
            records.append({"source": name, "kind": "file", "bytes_delta": byte_count, "error_count": len(errors), "error_lines": errors, "tail": _bounded_tail(redacted, limit)})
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
            records.append({"source": _redact(str(log_command)), "kind": "command", "bytes_delta": len(output.encode("utf-8", "replace")), "error_count": len(errors), "error_lines": errors, "tail": _bounded_tail(redacted, limit)})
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


class ReportServer:
    def __init__(self, server: ThreadingHTTPServer, thread: threading.Thread, out_dir: Path, run_id: str, event: threading.Event) -> None:
        self.server, self.httpd, self.thread = server, server, thread
        self.out_dir, self.run_id, self.event = out_dir, run_id, event
        self.done = event
        self.report_path = out_dir / REPORT_FILENAME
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


def start_report_server(run_id: str, criteria: list[str], out_dir: Path) -> ReportServer:
    output = Path(out_dir)
    output.mkdir(parents=True, exist_ok=True)
    accepted = [str(item) for item in (criteria or [])]
    event = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        server_version = "hflow-skydive/1"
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
                    f'</fieldset>'
                )
            body = (
                "<!doctype html><meta charset=utf-8><title>Skydive report</title>"
                "<body style=\"font-family:-apple-system,BlinkMacSystemFont,sans-serif;max-width:860px;margin:20px auto;padding:0 16px\">"
                f"<h1>Skydive run {html.escape(str(run_id))}</h1>"
                '<form id="skydive-report-form" method="post" action="/api/report">'
                + "".join(rows)
                + '<div style="margin:12px 0"><label>Overall <select name="overall_status" style="padding:6px"><option>PASS</option><option>FAIL</option><option>BLOCKED</option></select></label></div>'
                + '<div style="margin:12px 0"><label>Notes<br><textarea name="notes" rows="4" style="width:100%;padding:6px"></textarea></label></div>'
                + '<button type="submit" style="padding:10px 20px;font-size:15px;font-weight:700;background:#1a7f37;color:#fff;border:none;border-radius:8px;cursor:pointer">Submit Report</button>'
                + '</form>'
                + '<div id="submit-result" style="display:none;margin-top:12px;padding:10px;border-radius:8px;background:#dafbe1;color:#116329;font-weight:600"></div>'
                + "<script>"
                + "document.getElementById('skydive-report-form').addEventListener('submit', async function(e){"
                + "e.preventDefault();const form=e.currentTarget;const fd=new URLSearchParams(new FormData(form));"
                + "const res=await fetch('/api/report',{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:fd.toString()});"
                + "const box=document.getElementById('submit-result');box.style.display='block';"
                + "box.textContent=res.ok?'Report submitted successfully. You may end this Skydive task now.':'Submit failed: HTTP '+res.status;"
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
            if "json" in self.headers.get("Content-Type", "").lower():
                try:
                    parsed = json.loads(raw.decode())
                    payload = dict(parsed) if isinstance(parsed, Mapping) else {"report": parsed}
                except (ValueError, UnicodeDecodeError):
                    payload = {"status": "BLOCKED", "notes": "Invalid JSON callback"}
            else:
                values = parse_qs(raw.decode("utf-8", "replace"), keep_blank_values=True)
                payload = {key: vals[-1] if len(vals) == 1 else vals for key, vals in values.items()}
                payload["cases"] = [{"criterion": criterion, "status": payload.get(f"status_{i}", "BLOCKED"), "evidence": payload.get(f"evidence_{i}", "")} for i, criterion in enumerate(accepted)]
                payload["status"] = payload.get("overall_status", payload.get("status", "BLOCKED"))
            # JSON callbacks are an already-structured contract and are written
            # byte-for-byte as supplied. Form callbacks receive server metadata.
            if "json" not in self.headers.get("Content-Type", "").lower():
                payload.setdefault("run_id", run_id)
                payload.setdefault("criteria", accepted)
                payload["received_at"] = time.time()
            try:
                _atomic_json(output / REPORT_FILENAME, payload)
                event.set()
                self._write(HTTPStatus.OK, b'{"ok":true}', "application/json")
            except OSError as exc:
                self._write(HTTPStatus.INTERNAL_SERVER_ERROR, _redact(str(exc)).encode(), "text/plain; charset=utf-8")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, name="hflow-skydive-report", daemon=True)
    thread.start()
    return ReportServer(server, thread, output, str(run_id), event)


def build_skydive_prompt(*, base_prompt: str, context: str, criteria: list[str], report_url: str, report_file: str, server_log_hint: str = "") -> str:
    lines = [
        str(base_prompt or "Perform the requested desktop verification."),
        "Work only in the supplied application and follow the acceptance criteria below.",
        "Do not open a shell, alter files outside the requested workflow, or expose credentials.",
        "Record one PASS, FAIL, or BLOCKED result for every criterion with concise evidence.",
        "When finished, open the Callback URL below in a browser tab, fill out every criterion and overall status, and click Submit Report (or POST JSON to /api/report).",
        f"Callback URL: {report_url}",
        f"Fallback JSON path: {report_file}",
    ]
    if context:
        lines += ["Context:", str(context)]
    if criteria:
        lines.append("Acceptance criteria:")
        lines.extend(f"- {item}" for item in criteria)
    if server_log_hint:
        lines += ["Server-log correlation hint:", str(server_log_hint)]
    return "\n".join(lines) + "\n"


def _rect_center(rect: Any) -> tuple[float, float] | None:
    try:
        if isinstance(rect, Mapping):
            return float(rect["x"]) + float(rect.get("width", rect.get("w", 0))) * 0.40, float(rect["y"]) + float(rect.get("height", rect.get("h", 0))) * 0.50
        if isinstance(rect, (list, tuple)) and len(rect) >= 4:
            return float(rect[0]) + float(rect[2]) * 0.40, float(rect[1]) + float(rect[3]) * 0.50
    except (KeyError, TypeError, ValueError):
        return None
    return None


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


def _get_frontmost_app() -> tuple[int | None, str]:
    """Return ``(pid, name)`` of the frontmost macOS application via ``lsappinfo``."""
    if sys.platform != "darwin":
        return None, ""
    try:
        front = subprocess.run(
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
        info = subprocess.run(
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


def _list_onscreen_app_windows() -> list[dict[str, Any]] | None:
    """List normal-layer onscreen app windows in front-to-back Z-order via CoreGraphics."""
    if sys.platform != "darwin":
        return None
    try:
        cg, cf = _load_cg_window_cf()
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
) -> tuple[float, float, float, float] | None:
    """Resolve the active non-Skydive app's topmost onscreen window via lsappinfo + CoreGraphics."""
    windows = _list_onscreen_app_windows() if app_windows is None else app_windows
    if not windows:
        return None
    pid, name = _get_frontmost_app() if frontmost_app is None else frontmost_app
    lower_name = (name or "").strip().lower()
    if lower_name and lower_name not in _IGNORED_DISPLAY_OWNERS:
        for win in windows:
            rect = win.get("rect")
            if not isinstance(rect, (tuple, list)) or len(rect) != 4:
                continue
            win_owner = str(win.get("owner") or "").strip().lower()
            if win_owner in _IGNORED_DISPLAY_OWNERS:
                continue
            if (pid is not None and win.get("pid") == pid) or (pid is None and win_owner == lower_name):
                return (float(rect[0]), float(rect[1]), float(rect[2]), float(rect[3]))
    for win in windows:
        rect = win.get("rect")
        if not isinstance(rect, (tuple, list)) or len(rect) != 4:
            continue
        win_owner = str(win.get("owner") or "").strip().lower()
        if win_owner in _IGNORED_DISPLAY_OWNERS:
            continue
        return (float(rect[0]), float(rect[1]), float(rect[2]), float(rect[3]))
    return None


def _ax_focused_window_rect() -> tuple[float, float, float, float] | None:
    """Read the frontmost app's focused window via Accessibility API when available."""
    try:
        ax, cf = _load_ax_cf()
        system = ax.AXUIElementCreateSystemWide()
        if not system:
            return None
        refs = [system]

        def copy_attribute(element: Any, label: str) -> int | None:
            value = _copy_ax_attribute(ax, cf, element, label)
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


def _default_get_active_window_rect() -> tuple[float, float, float, float] | None:
    """Read the frontmost app's focused window in global screen coordinates."""
    if sys.platform != "darwin":
        return None
    rect = _ax_focused_window_rect()
    if rect is not None:
        return rect
    return _cg_frontmost_window_rect()


def _cf_string_to_py(cf: Any, ref: Any) -> str:
    if not ref:
        return ""
    buf = ctypes.create_string_buffer(1024)
    return buf.value.decode("utf-8", "replace") if cf.CFStringGetCString(ref, buf, len(buf), _K_CF_STRING_UTF8) else ""


def _list_skydive_windows() -> list[dict[str, Any]] | None:
    """List onscreen Skydive windows via CoreGraphics; return None when unavailable."""
    if sys.platform != "darwin":
        return None
    try:
        cg, cf = _load_cg_window_cf()
    except (OSError, AttributeError):
        return None
    arr = cg.CGWindowListCopyWindowInfo(_K_CG_WINDOW_LIST_ON_SCREEN_ONLY, 0)
    if not arr:
        return None
    keys: dict[str, Any] = {}
    windows: list[dict[str, Any]] = []
    try:
        for label in ("kCGWindowOwnerName", "kCGWindowName", "kCGWindowBounds", "kCGWindowIsOnscreen", "kCGWindowLayer", "kCGWindowNumber"):
            keys[label] = cf.CFStringCreateWithCString(None, label.encode("ascii"), _K_CF_STRING_UTF8)
        count = cf.CFArrayGetCount(arr)
        for index in range(count):
            entry = cf.CFArrayGetValueAtIndex(arr, index)
            if not entry:
                continue
            if _cf_string_to_py(cf, cf.CFDictionaryGetValue(entry, keys["kCGWindowOwnerName"])) != "Skydive":
                continue
            bounds_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowBounds"])
            rect = _CGRect()
            if not bounds_ref or not cg.CGRectMakeWithDictionaryRepresentation(bounds_ref, ctypes.byref(rect)):
                continue
            layer_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowLayer"])
            layer_val = ctypes.c_int(0)
            if layer_ref:
                cf.CFNumberGetValue(layer_ref, _K_CF_NUMBER_SINT32, ctypes.byref(layer_val))
            num_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowNumber"])
            num_val = ctypes.c_int(0)
            if num_ref:
                cf.CFNumberGetValue(num_ref, _K_CF_NUMBER_SINT32, ctypes.byref(num_val))
            onscreen_ref = cf.CFDictionaryGetValue(entry, keys["kCGWindowIsOnscreen"])
            onscreen = bool(cf.CFBooleanGetValue(onscreen_ref)) if onscreen_ref else True
            if not onscreen:
                continue
            windows.append({
                "id": int(num_val.value),
                "name": _cf_string_to_py(cf, cf.CFDictionaryGetValue(entry, keys["kCGWindowName"])),
                "rect": (float(rect.origin.x), float(rect.origin.y), float(rect.size.width), float(rect.size.height)),
                "layer": int(layer_val.value),
                "onscreen": True,
            })
        return windows
    except (OSError, AttributeError, TypeError, ValueError):
        return None
    finally:
        for ref in keys.values():
            if ref:
                cf.CFRelease(ref)
        cf.CFRelease(arr)


def _launcher_rect_from_windows(windows: list[dict[str, Any]] | None) -> tuple[float, float, float, float] | None:
    if not windows:
        return None
    for win in windows:
        name = str(win.get("name") or "")
        rect = win.get("rect")
        if "launcher" in name.lower() and isinstance(rect, (tuple, list)) and len(rect) == 4:
            return (float(rect[0]), float(rect[1]), float(rect[2]), float(rect[3]))
    return None


def _windows_signature(windows: list[dict[str, Any]] | None) -> frozenset[tuple[int, str, int, int, int, int]] | None:
    if windows is None:
        return None
    items: list[tuple[int, str, int, int, int, int]] = []
    for win in windows:
        rect = win.get("rect")
        if not isinstance(rect, (tuple, list)) or len(rect) != 4:
            continue
        items.append((
            int(win.get("id", 0)),
            str(win.get("name") or ""),
            int(round(float(rect[0]) / 4.0)),
            int(round(float(rect[1]) / 4.0)),
            int(round(float(rect[2]) / 4.0)),
            int(round(float(rect[3]) / 4.0)),
        ))
    return frozenset(items)


def _task_started_since(
    baseline_sig: frozenset[tuple[int, str, int, int, int, int]] | None,
    current_windows: list[dict[str, Any]] | None,
) -> bool | None:
    """Return True if Skydive windows changed after submit, False if still identical idle launcher, None if unknown."""
    if baseline_sig is None or current_windows is None:
        return None
    if _launcher_rect_from_windows(current_windows) is None:
        return True
    return _windows_signature(current_windows) != baseline_sig


def _get_display_bounds() -> list[tuple[float, float, float, float]]:
    if sys.platform != "darwin":
        return []
    try:
        cg, _ = _load_cg_window_cf()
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


def _default_send_key(key: Any, modifiers: int = 0) -> None:
    try:
        cg, cf = _load_cg_cf()
        code = int(key) if isinstance(key, int) else 53
        down = cg.CGEventCreateKeyboardEvent(None, code, True)
        up = cg.CGEventCreateKeyboardEvent(None, code, False)
        if modifiers:
            if down:
                cg.CGEventSetFlags(down, int(modifiers))
            if up:
                cg.CGEventSetFlags(up, int(modifiers))
        if down:
            cg.CGEventPost(0, down)
            time.sleep(0.04)
            cf.CFRelease(down)
        if up:
            cg.CGEventPost(0, up)
            cf.CFRelease(up)
    except (OSError, AttributeError, TypeError, ValueError):
        return


def _default_click_point(x: float, y: float) -> None:
    try:
        cg, cf = _load_cg_cf()
        pt = _CGPoint(float(x), float(y))
        for ev_type, delay in ((5, 0.05), (1, 0.05), (2, 0.05)):  # MOVED, LEFT_DOWN, LEFT_UP
            ev = cg.CGEventCreateMouseEvent(None, ev_type, pt, 0)
            if ev:
                cg.CGEventPost(0, ev)
                cf.CFRelease(ev)
                time.sleep(delay)
    except (OSError, AttributeError, TypeError, ValueError):
        return


def _osascript_get_launcher_rect() -> tuple[float, float, float, float] | None:
    script = (
        'tell application "System Events"\n'
        '  if not (exists process "Skydive") then return ""\n'
        '  tell process "Skydive"\n'
        '    repeat with w in windows\n'
        '      if (name of w) contains "Launcher" then\n'
        '        set p to position of w\n'
        '        set s to size of w\n'
        '        return (item 1 of p as text) & "," & (item 2 of p as text) & "," & (item 1 of s as text) & "," & (item 2 of s as text)\n'
        '      end if\n'
        '    end repeat\n'
        '  end tell\n'
        '  return ""\n'
        'end tell'
    )
    try:
        proc = subprocess.run(
            ["osascript", "-e", script],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=8,
            check=False,
        )
        out = (proc.stdout or "").strip()
        if not out:
            return None
        parts = [float(item.strip()) for item in out.split(",")]
        return (parts[0], parts[1], parts[2], parts[3]) if len(parts) == 4 else None
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return None


def _default_get_launcher_rect() -> tuple[float, float, float, float] | None:
    windows = _list_skydive_windows()
    if windows is not None:
        rect = _launcher_rect_from_windows(windows)
        if rect is not None:
            return rect
        # Fall back to System Events when Screen Recording masks window names.
        if any(win.get("layer", 0) >= 100 and not win.get("name") for win in windows):
            return _osascript_get_launcher_rect()
        return None
    return _osascript_get_launcher_rect()


def _default_get_clipboard() -> str:
    try:
        proc = subprocess.run(
            ["pbpaste"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return proc.stdout if proc.returncode == 0 else ""
    except (OSError, subprocess.TimeoutExpired):
        return ""


def _default_set_clipboard(value: Any) -> None:
    try:
        subprocess.run(
            ["pbcopy"],
            input=str(value or "").encode("utf-8"),
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return


def _default_capture_screen(path: Path, display: int | None = None) -> int | None:
    """Capture the screen and return the applied display selector, if any."""
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass
    if display is not None:
        try:
            display_num = int(display)
            if display_num >= 1:
                proc = subprocess.run(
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
        subprocess.run(["screencapture", "-x", str(path)], stdin=subprocess.DEVNULL, check=False, timeout=10)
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


def _load_report(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return dict(value) if isinstance(value, Mapping) else {"report": value}
    except (OSError, ValueError, UnicodeDecodeError):
        return {}


def run_skydive_capture(*, output_dir: Path, prompt: str = "", context: str = "", criteria: list[str] | None = None, timeout_secs: int = 360, frame_interval_secs: float = 15.0, server_log_paths: list[str] | None = None, server_log_command: str = "", work_dir: str = ".", lock_path: Path | None = None, _ops: dict[str, Any] | None = None) -> dict[str, Any]:
    started = time.monotonic()
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    frames_dir = output / "keyframes"
    frames_dir.mkdir(parents=True, exist_ok=True)
    for stale in frames_dir.glob("frame-*.png"):
        try:
            if not stale.is_symlink():
                stale.unlink(missing_ok=True)
        except OSError:
            pass
    paths = [str(item) for item in (server_log_paths or [])]
    offsets = snapshot_log_offsets(paths)
    ops = dict(_ops or {})
    check_available = ops.get("check_available", is_skydive_available)
    using_default_rect = "get_launcher_rect" not in ops
    using_default_capture = "capture_screen" not in ops
    get_rect = ops.get("get_launcher_rect", _default_get_launcher_rect)
    get_active_window_rect = ops.get("get_active_window_rect", _default_get_active_window_rect)
    get_display_bounds = ops.get("get_display_bounds", _get_display_bounds)
    get_windows = ops.get("list_windows", _list_skydive_windows if using_default_rect else None)
    send_key = ops.get("send_key", _default_send_key)
    click_point = ops.get("click_point", _default_click_point)
    get_clipboard = ops.get("get_clipboard", _default_get_clipboard)
    set_clipboard = ops.get("set_clipboard", _default_set_clipboard)
    capture_screen = ops.get("capture_screen", _default_capture_screen)
    sleep = ops.get("sleep", time.sleep)
    launch_sleep = ops.get("launch_sleep", time.sleep if "sleep" not in ops else (lambda _seconds: None))
    launcher_center: tuple[float, float] | None = None
    report_server: ReportServer | None = None
    report: dict[str, Any] = {}
    keyframes: list[str] = []
    keyframe_displays: list[int | None] = []
    report_path = output / REPORT_FILENAME
    # A previous run's report must not satisfy this run's polling loop.
    try:
        report_path.unlink()
    except (FileNotFoundError, OSError):
        pass
    prompt_path = output / "skydive-prompt.txt"
    status, reason = "capture_error", ""
    try:
        available = check_available()
        ok, availability_reason = (bool(available[0]), str(available[1] if len(available) > 1 else "")) if isinstance(available, tuple) else (bool(available), "")
        if not ok:
            return {"status": "skipped_unavailable", "reason": availability_reason or "Skydive is unavailable", "report": {}, "report_path": "", "keyframe_paths": [], "keyframe_displays": [], "server_logs": [], "duration_ms": int((time.monotonic() - started) * 1000), "prompt_path": ""}
        report_server = start_report_server(str(int(started * 1000)), list(criteria or []), output)
        prompt_text = build_skydive_prompt(base_prompt=prompt, context=context, criteria=list(criteria or []), report_url=report_server.report_url, report_file=str(report_path), server_log_hint=", ".join(paths))
        prompt_path.write_text(prompt_text, encoding="utf-8")
        with _desktop_lock(Path(lock_path) if lock_path is not None else DEFAULT_LOCK_PATH) as acquired:
            if not acquired:
                return {"status": "skipped_unavailable", "reason": "Skydive desktop lock is busy", "report": {}, "report_path": "", "keyframe_paths": [], "keyframe_displays": [], "server_logs": [], "duration_ms": int((time.monotonic() - started) * 1000), "prompt_path": str(prompt_path)}
            old_clipboard: Any = None
            clipboard_saved = False
            try:
                try:
                    old_clipboard = get_clipboard()
                    clipboard_saved = True
                except Exception:
                    pass
                def _focus_paste_submit(target_center: tuple[float, float]) -> None:
                    click_point(*target_center)
                    launch_sleep(FOCUS_SETTLE_SECS)
                    send_key(0, 0x100000)   # Command+A
                    launch_sleep(0.08)
                    send_key(51, 0)         # Delete
                    launch_sleep(0.10)
                    set_clipboard(prompt_text)
                    launch_sleep(0.15)
                    send_key(9, 0x100000)   # Command+V
                    launch_sleep(PASTE_SETTLE_SECS)
                    send_key(36, 0)         # Return (submit prompt)

                try:
                    rect = get_rect()
                    cold_launch = rect is None
                    if cold_launch:
                        send_key(*read_skydive_hotkey())
                        wait_end = time.monotonic() + 8.0
                        while time.monotonic() < wait_end:
                            launch_sleep(0.25)
                            rect = get_rect()
                            if rect is not None:
                                break
                        if rect is not None:
                            # Let Skydive finish its startup capture/focus burst before pasting.
                            launch_sleep(COLD_LAUNCH_SETTLE_SECS)
                            refreshed = get_rect()
                            if refreshed is not None:
                                rect = refreshed
                    center = _rect_center(rect)
                    if center is None:
                        return {
                            "status": "capture_error",
                            "reason": "Skydive Launcher window did not appear",
                            "report": {},
                            "report_path": "",
                            "keyframe_paths": keyframes,
                            "keyframe_displays": keyframe_displays,
                            "server_logs": ServerLogCollector.collect_server_logs(paths, offsets, log_command=server_log_command, cwd=work_dir),
                            "duration_ms": int((time.monotonic() - started) * 1000),
                            "prompt_path": str(prompt_path),
                        }
                    launcher_center = center
                    baseline_windows = get_windows() if callable(get_windows) else None
                    baseline_sig = _windows_signature(baseline_windows)
                    _focus_paste_submit(center)
                    if baseline_sig is not None and callable(get_windows):
                        confirm_deadline = time.monotonic() + SUBMIT_CONFIRM_TIMEOUT_SECS
                        started_state: bool | None = False
                        while time.monotonic() < confirm_deadline:
                            launch_sleep(SUBMIT_CONFIRM_POLL_SECS)
                            if report_server.event.is_set() or report_path.is_file():
                                started_state = True
                                break
                            started_state = _task_started_since(baseline_sig, get_windows())
                            if started_state is not False:
                                break
                        if started_state is False:
                            retry_rect = get_rect() or rect
                            retry_center = _rect_center(retry_rect) or center
                            launcher_center = retry_center
                            _focus_paste_submit(retry_center)
                    launch_sleep(POST_SUBMIT_SETTLE_SECS)
                except Exception as exc:
                    reason = f"failed to launch Skydive: {exc}"
                deadline = time.monotonic() + max(0.0, float(timeout_secs))
                next_frame = 0.0
                frame_index = 0

                def _capture_one_frame() -> None:
                    nonlocal frame_index
                    frame = frames_dir / f"frame-{frame_index:04d}.png"
                    frame_index += 1
                    try:
                        frame.unlink(missing_ok=True)
                    except OSError:
                        pass
                    try:
                        applied_display = None
                        if using_default_capture:
                            active_rect = get_active_window_rect()
                            displays = get_display_bounds()
                            display = _display_index_for_rect(active_rect, displays)
                            if display is None and launcher_center is not None:
                                display = _display_index_for_point(*launcher_center, displays)
                            applied_display = capture_screen(frame, display=display)
                        else:
                            capture_screen(frame)
                        if frame.is_file():
                            keyframes.append(str(frame))
                            keyframe_displays.append(applied_display)
                    except Exception:
                        pass

                while time.monotonic() < deadline:
                    if report_server.event.is_set() or report_path.is_file():
                        if not keyframes:
                            _capture_one_frame()
                        report = _load_report(report_path)
                        status = "captured"
                        break
                    now = time.monotonic()
                    if now >= next_frame:
                        _capture_one_frame()
                        next_frame = now + max(0.01, float(frame_interval_secs))
                    remaining = deadline - time.monotonic()
                    if remaining > 0:
                        sleep(max(0.01, min(max(0.01, float(frame_interval_secs)), remaining)))
                if not report and report_path.is_file():
                    report = _load_report(report_path)
                if report:
                    raw_status = str(report.get("status", "PASS")).strip().lower()
                    status = raw_status if raw_status in {"pass", "fail", "blocked", "timeout", "inconclusive"} else "captured"
                elif status != "captured":
                    status, reason = "timeout", reason or "Skydive timed out waiting for report"
                    try:
                        send_key(53, 0)
                        send_key(53, 0)
                    except Exception:
                        pass
            finally:
                if clipboard_saved:
                    try:
                        set_clipboard(old_clipboard)
                    except Exception:
                        pass
        logs = ServerLogCollector.collect_server_logs(paths, offsets, log_command=server_log_command, cwd=work_dir)
        return {"status": status, "reason": reason, "report": report, "report_path": str(report_path) if report_path.is_file() else "", "keyframe_paths": keyframes, "keyframe_displays": keyframe_displays, "server_logs": logs, "duration_ms": int((time.monotonic() - started) * 1000), "prompt_path": str(prompt_path)}
    except Exception as exc:
        reason = reason or _redact(str(exc))
        return {"status": "capture_error", "reason": reason, "report": report, "report_path": str(report_path) if report_path.is_file() else "", "keyframe_paths": keyframes, "keyframe_displays": keyframe_displays, "server_logs": ServerLogCollector.collect_server_logs(paths, offsets), "duration_ms": int((time.monotonic() - started) * 1000), "prompt_path": str(prompt_path) if prompt_path.is_file() else ""}
    finally:
        if report_server is not None:
            report_server.close()


collect_server_logs = ServerLogCollector.collect_server_logs

__all__ = ["DEFAULT_HOTKEY", "ServerLogCollector", "ReportServer", "build_skydive_prompt", "collect_server_logs", "is_skydive_available", "read_skydive_hotkey", "run_skydive_capture", "snapshot_log_offsets", "start_report_server"]
