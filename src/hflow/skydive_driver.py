"""Pure-stdlib OpenAI Skydive desktop E2E driver and log correlation."""
from __future__ import annotations

import ctypes
import json
from pathlib import Path
import plistlib
import subprocess
import sys
import time
from typing import Any, Mapping

from . import desktop_e2e
from .desktop_e2e import (
    ServerLogCollector,
    _CGPoint,
    _CGRect,
    _CGSize,
    _IGNORED_DISPLAY_OWNERS,
    _K_AX_VALUE_CGPOINT,
    _K_AX_VALUE_CGSIZE,
    _K_CF_NUMBER_SINT32,
    _K_CF_STRING_UTF8,
    _K_CG_WINDOW_LIST_EXCLUDE_DESKTOP_ELEMENTS,
    _K_CG_WINDOW_LIST_ON_SCREEN_ONLY,
    _AX_MESSAGING_TIMEOUT_SECS,
    _atomic_json,
    _bounded_tail,
    _cf_string_to_py,
    _copy_ax_attribute,
    _desktop_lock,
    _display_index_for_point,
    _display_index_for_rect,
    _error_lines,
    _load_ax_cf,
    _load_cg_cf,
    _load_cg_window_cf,
    _load_report,
    _read_log_delta,
    _redact,
    _terminate_process,
    capture_focused_keyframe,
    collect_server_logs,
    purge_stale_keyframes,
    snapshot_log_offsets,
)

DEFAULT_HOTKEY = (49, 0x80000)
DEFAULT_LOCK_PATH = desktop_e2e.DEFAULT_DESKTOP_LOCK_PATH
REPORT_FILENAME = "skydive-report.json"


class ReportServer(desktop_e2e.ReportServer):
    """Backward-compatible Skydive ReportServer defaulting to ``skydive-report.json``."""

    def __init__(
        self,
        server: Any,
        thread: Any,
        out_dir: Path,
        run_id: str,
        event: Any,
        *,
        report_filename: str = REPORT_FILENAME,
    ) -> None:
        super().__init__(server, thread, out_dir, run_id, event, report_filename=report_filename)
COLD_LAUNCH_SETTLE_SECS = 1.5
FOCUS_SETTLE_SECS = 0.35
PASTE_SETTLE_SECS = 0.75
POST_SUBMIT_SETTLE_SECS = 1.5
SUBMIT_CONFIRM_TIMEOUT_SECS = 2.5
SUBMIT_CONFIRM_POLL_SECS = 0.5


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


def start_report_server(run_id: str, criteria: list[str], out_dir: Path) -> ReportServer:
    return desktop_e2e.start_report_server(
        run_id,
        criteria,
        out_dir,
        report_filename=REPORT_FILENAME,
        title="Skydive report",
        heading_prefix="Skydive run",
        server_version="hflow-skydive/1",
        form_id="skydive-report-form",
        success_message="Report submitted successfully. You may end this Skydive task now.",
        thread_name="hflow-skydive-report",
        report_server_cls=ReportServer,
    )


def build_skydive_prompt(
    *,
    base_prompt: str,
    context: str,
    criteria: list[str],
    report_url: str,
    report_file: str,
    server_log_hint: str = "",
) -> str:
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


def _get_frontmost_app() -> tuple[int | None, str]:
    return desktop_e2e._get_frontmost_app(platform=sys.platform, run_fn=subprocess.run)


def _list_onscreen_app_windows() -> list[dict[str, Any]] | None:
    return desktop_e2e._list_onscreen_app_windows(platform=sys.platform, load_cg_window_cf_fn=_load_cg_window_cf)


def _cg_frontmost_window_rect(
    *,
    frontmost_app: tuple[int | None, str] | None = None,
    app_windows: list[dict[str, Any]] | None = None,
) -> tuple[float, float, float, float] | None:
    return desktop_e2e._cg_frontmost_window_rect(
        frontmost_app=frontmost_app,
        app_windows=app_windows,
        frontmost_app_fn=_get_frontmost_app,
        app_windows_fn=_list_onscreen_app_windows,
        ignored_owners=_IGNORED_DISPLAY_OWNERS,
    )


def _ax_focused_window_rect() -> tuple[float, float, float, float] | None:
    return desktop_e2e._ax_focused_window_rect(
        load_ax_cf_fn=_load_ax_cf,
        copy_ax_attr_fn=_copy_ax_attribute,
    )


def _default_get_active_window_rect() -> tuple[float, float, float, float] | None:
    return desktop_e2e._default_get_active_window_rect(
        platform=sys.platform,
        ax_probe=_ax_focused_window_rect,
        cg_probe=_cg_frontmost_window_rect,
    )


def _get_display_bounds() -> list[tuple[float, float, float, float]]:
    return desktop_e2e._get_display_bounds(platform=sys.platform, load_cg_window_cf_fn=_load_cg_window_cf)


def _default_capture_screen(path: Path, display: int | None = None) -> int | None:
    return desktop_e2e._default_capture_screen(path, display=display, run_fn=subprocess.run)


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


def run_skydive_capture(
    *,
    output_dir: Path,
    prompt: str = "",
    context: str = "",
    criteria: list[str] | None = None,
    timeout_secs: int = 360,
    frame_interval_secs: float = 15.0,
    server_log_paths: list[str] | None = None,
    server_log_command: str = "",
    work_dir: str = ".",
    lock_path: Path | None = None,
    _ops: dict[str, Any] | None = None,
) -> dict[str, Any]:
    started = time.monotonic()
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    frames_dir = output / "keyframes"
    purge_stale_keyframes(frames_dir)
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
                    written, applied_display = capture_focused_keyframe(
                        frame,
                        get_active_window_rect=get_active_window_rect,
                        get_display_bounds=get_display_bounds,
                        capture_screen=capture_screen,
                        fallback_point=launcher_center,
                        use_display_tracking=using_default_capture,
                    )
                    if written:
                        keyframes.append(str(frame))
                        keyframe_displays.append(applied_display)

                frame_interval = max(0.01, float(frame_interval_secs))
                use_custom_sleep = "sleep" in ops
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
                        next_frame = now + frame_interval
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    wait_until_frame = max(0.01, next_frame - time.monotonic())
                    wait_secs = max(0.01, min(wait_until_frame, remaining))
                    if use_custom_sleep:
                        sleep(wait_secs)
                    else:
                        # Wake immediately on HTTP report submission; poll file fallback every 0.25s.
                        wait_deadline = time.monotonic() + wait_secs
                        while True:
                            if report_server.event.is_set() or report_path.is_file():
                                break
                            slice_secs = min(0.25, wait_deadline - time.monotonic())
                            if slice_secs <= 0:
                                break
                            if report_server.event.wait(timeout=slice_secs):
                                break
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


__all__ = [
    "DEFAULT_HOTKEY",
    "ReportServer",
    "ServerLogCollector",
    "build_skydive_prompt",
    "collect_server_logs",
    "is_skydive_available",
    "read_skydive_hotkey",
    "run_skydive_capture",
    "snapshot_log_offsets",
    "start_report_server",
]
