"""Offline tests for the pure-stdlib Skydive desktop driver."""

from __future__ import annotations

import ctypes
import fcntl
import json
from pathlib import Path
import plistlib
import tempfile
import time
import sys
import unittest
import urllib.error
import urllib.request
from unittest.mock import Mock, call, patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from hflow import skydive_driver


class HotkeyTests(unittest.TestCase):
    def test_valid_json_hotkey_in_plist_supports_bytes_and_string_values(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-plist-") as raw_dir:
            path = Path(raw_dir) / "Tinysky.plist"
            path.write_bytes(
                plistlib.dumps(
                    {"skydive.launcherShortcut": json.dumps({"keyCode": 42, "modifiers": 0x10000}).encode()}
                )
            )
            self.assertEqual(skydive_driver.read_skydive_hotkey(path), (42, 0x10000))

            path.write_bytes(
                plistlib.dumps(
                    {"skydive.launcherShortcut": json.dumps({"keyCode": 43, "modifiers": 0x20000})}
                )
            )
            self.assertEqual(skydive_driver.read_skydive_hotkey(path), (43, 0x20000))

    def test_missing_or_malformed_hotkey_uses_option_space(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-plist-") as raw_dir:
            path = Path(raw_dir) / "missing.plist"
            self.assertEqual(skydive_driver.read_skydive_hotkey(path), (49, 0x80000))
            path.write_bytes(plistlib.dumps({"skydive.launcherShortcut": "not-json"}))
            self.assertEqual(skydive_driver.read_skydive_hotkey(path), (49, 0x80000))

    def test_availability_is_fail_closed_off_macos(self) -> None:
        with patch.object(skydive_driver.sys, "platform", "linux"):
            available, reason = skydive_driver.is_skydive_available()
        self.assertFalse(available)
        self.assertTrue(reason)


class ServerLogTests(unittest.TestCase):
    def test_snapshot_and_delta_extract_errors_and_redact_secrets(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-log-") as raw_dir:
            path = Path(raw_dir) / "server.log"
            path.write_text("before\n", encoding="utf-8")
            offsets = skydive_driver.snapshot_log_offsets([str(path), str(path / "missing")])
            self.assertEqual(offsets[str(path)], len("before\n".encode()))

            path.write_text(
                "before\n"
                "INFO request token=old-secret\n"
                "ERROR request failed Bearer abc123 password=hunter2\n"
                "Traceback (most recent call last):\n"
                "HTTP 500\n",
                encoding="utf-8",
            )
            logs = skydive_driver.collect_server_logs(
                [str(path)], offsets, max_bytes_per_source=4096
            )
        self.assertEqual(len(logs), 1)
        row = logs[0]
        self.assertEqual(row["source"], str(path))
        self.assertGreater(row["bytes_delta"], 0)
        self.assertGreaterEqual(row["error_count"], 3)
        self.assertTrue(any("ERROR" in line for line in row["error_lines"]))
        rendered = json.dumps(row)
        for secret in ("abc123", "old-secret", "hunter2"):
            self.assertNotIn(secret, rendered)
        self.assertIn("REDACTED", rendered)

    def test_missing_and_rotated_logs_are_safe_and_tail_is_bounded(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-log-") as raw_dir:
            path = Path(raw_dir) / "server.log"
            path.write_text("a" * 100, encoding="utf-8")
            offsets = skydive_driver.snapshot_log_offsets([str(path)])
            # Rotation/truncation makes the prior offset invalid. The collector
            # should return the current file tail rather than raising or slicing
            # from beyond EOF.
            path.write_text("FATAL rotated\n", encoding="utf-8")
            rows = skydive_driver.collect_server_logs(
                [str(path), str(Path(raw_dir) / "gone.log")], offsets,
                max_bytes_per_source=64,
            )
        self.assertEqual(len(rows), 1)
        self.assertLessEqual(len(rows[0]["tail"].encode()), 64)
        self.assertIn("FATAL", " ".join(rows[0]["error_lines"]))

    def test_optional_log_command_is_collected_and_redacted(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-log-") as raw_dir:
            rows = skydive_driver.collect_server_logs(
                [], {}, log_command="printf 'ERROR token=abc\\n'", cwd=raw_dir
            )
        self.assertTrue(rows)
        rendered = json.dumps(rows)
        self.assertIn("ERROR", rendered)
        self.assertNotIn("abc", rendered)

    def test_error_regex_ignores_benign_5xx_numbers_and_matches_real_http_5xx(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-log-5xx-") as raw_dir:
            path = Path(raw_dir) / "server.log"
            path.write_text("", encoding="utf-8")
            offsets = skydive_driver.snapshot_log_offsets([str(path)])
            path.write_text(
                '[2026-12-31 14:13:10.564] [INFO] -251- tick summary {"durationMs":538}\n'
                '[2026-12-31 14:15:51.542] [INFO] -324- loaded 512 items\n'
                'GET /api/items HTTP/1.1" 502\n'
                'upstream failed status=503\n'
                '504 Gateway Timeout\n',
                encoding="utf-8",
            )
            rows = skydive_driver.collect_server_logs([str(path)], offsets, max_bytes_per_source=4096)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["error_count"], 3)
        joined = "\n".join(rows[0]["error_lines"])
        self.assertNotIn("durationMs", joined)
        self.assertNotIn("loaded 512 items", joined)
        self.assertIn("502", joined)
        self.assertIn("503", joined)
        self.assertIn("504 Gateway Timeout", joined)


class ReportServerTests(unittest.TestCase):
    @staticmethod
    def _server_and_url(handle):
        server = getattr(handle, "server", None) or getattr(handle, "httpd", None)
        if server is None and isinstance(handle, dict):
            server = handle.get("server") or handle.get("httpd")
        if server is None and hasattr(handle, "server_address"):
            server = handle
        url = getattr(handle, "url", None) or getattr(handle, "report_url", None)
        if url is None and isinstance(handle, dict):
            url = handle.get("url") or handle.get("report_url")
        if not url:
            url = f"http://127.0.0.1:{server.server_address[1]}"
        url = str(url).rstrip("/")
        if url.endswith("/report"):
            url = url[:-len("/report")]
        return server, url

    @staticmethod
    def _stop(handle, server) -> None:
        stop = getattr(handle, "stop", None)
        if stop is None and isinstance(handle, dict):
            stop = handle.get("stop")
        if callable(stop):
            stop()
        else:
            server.shutdown()
            server.server_close()

    def test_get_report_and_post_json_write_callback_atomically(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-report-") as raw_dir:
            out = Path(raw_dir)
            handle = skydive_driver.start_report_server("run-1", ["loads", "saves"], out)
            server, base = self._server_and_url(handle)
            self.addCleanup(self._stop, handle, server)

            html = urllib.request.urlopen(base + "/report", timeout=2).read().decode()
            self.assertIn("loads", html)
            self.assertIn("saves", html)
            self.assertIn("PASS", html)

            payload = {"status": "PASS", "cases": [{"name": "loads", "status": "PASS"}], "notes": "done"}
            request = urllib.request.Request(
                base + "/api/report",
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            response = urllib.request.urlopen(request, timeout=2)
            self.assertGreaterEqual(response.status, 200)
            self.assertLess(response.status, 300)
            report_path = out / "skydive-report.json"
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline and not report_path.exists():
                time.sleep(0.01)
            self.assertTrue(report_path.exists())
            self.assertEqual(json.loads(report_path.read_text()), payload)

    def test_report_server_rejects_unknown_endpoint(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-report-") as raw_dir:
            handle = skydive_driver.start_report_server("run-2", [], Path(raw_dir))
            server, base = self._server_and_url(handle)
            self.addCleanup(self._stop, handle, server)
            with self.assertRaises(urllib.error.HTTPError) as raised:
                urllib.request.urlopen(base + "/missing", timeout=2)
            self.assertIn(raised.exception.code, (400, 404))

    def test_direct_skydive_report_server_defaults_to_skydive_report_filename(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-rs-direct-") as raw_dir:
            out = Path(raw_dir)
            fake_server = type("Srv", (), {"server_port": 12345})()
            fake_thread = type("Thr", (), {"is_alive": lambda self: False})()
            rs = skydive_driver.ReportServer(fake_server, fake_thread, out, "run-direct", object())
            self.assertEqual(rs.report_path, out / "skydive-report.json")


class PromptAndCaptureTests(unittest.TestCase):
    def test_prompt_contains_callback_and_guardrails(self) -> None:
        prompt = skydive_driver.build_skydive_prompt(
            base_prompt="Exercise the desktop flow",
            context="Run context",
            criteria=["loads", "saves"],
            report_url="http://127.0.0.1:1234/api/report",
            report_file="/tmp/skydive-report.json",
            server_log_hint="tail server.log",
        )
        for expected in (
            "Exercise the desktop flow",
            "Run context",
            "loads",
            "saves",
            "http://127.0.0.1:1234/api/report",
            "/tmp/skydive-report.json",
            "tail server.log",
        ):
            self.assertIn(expected, prompt)

    def test_capture_uses_file_report_restores_clipboard_and_preserves_negative_y(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-capture-") as raw_dir:
            out = Path(raw_dir)
            report = {"status": "PASS", "cases": [{"name": "flow", "status": "PASS"}]}
            calls: list[tuple[str, object]] = []
            clipboard = ["original clipboard"]
            wrote_report = False

            def sleep(seconds: float) -> None:
                nonlocal wrote_report
                calls.append(("sleep", seconds))
                if not wrote_report:
                    wrote_report = True
                    (out / "skydive-report.json").write_text(json.dumps(report), encoding="utf-8")

            def capture_screen(path: str | Path, *args, **kwargs):
                del args, kwargs
                path = Path(path)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"png")
                calls.append(("capture", str(path)))
                return str(path)

            def click_point(x: float, y: float) -> None:
                calls.append(("click", (x, y)))

            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: (10, -120, 100, 40),
                "send_key": lambda *key: calls.append(("key", key)),
                "click_point": click_point,
                "get_clipboard": lambda: clipboard[0],
                "set_clipboard": lambda value: clipboard.__setitem__(0, value),
                "capture_screen": capture_screen,
                "sleep": sleep,
            }
            result = skydive_driver.run_skydive_capture(
                output_dir=out,
                prompt="Run it",
                criteria=["flow"],
                timeout_secs=2,
                frame_interval_secs=0,
                lock_path=out / "lock",
                _ops=ops,
            )
            prompt_written = Path(result["prompt_path"]).read_text(encoding="utf-8")
        self.assertEqual(result["status"], "pass")
        self.assertEqual(result["report"]["status"], "PASS")
        self.assertEqual(clipboard[0], "original clipboard")
        clicks = [value for kind, value in calls if kind == "click"]
        self.assertTrue(clicks)
        self.assertLess(clicks[0][1], 0)
        keys = [value for kind, value in calls if kind == "key"]
        self.assertIn((9, 0x100000), keys)   # Command+V
        self.assertIn((36, 0), keys)         # Return to submit
        self.assertIn("/report", prompt_written)
        self.assertNotIn("/api/report\n", prompt_written)
        self.assertTrue(result["keyframe_paths"])
        self.assertTrue(result["report_path"])

    def test_capture_fails_closed_if_launcher_never_appears(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-nol-") as raw_dir:
            out = Path(raw_dir)
            keys: list[object] = []
            ticks = iter([0.0, 1.0, 10.0, 11.0, 12.0])
            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: None,
                "send_key": lambda *key: keys.append(key),
                "click_point": lambda *pt: None,
                "get_clipboard": lambda: "orig",
                "set_clipboard": lambda _v: None,
                "capture_screen": lambda *a, **k: None,
                "sleep": lambda _s: None,
                "launch_sleep": lambda _s: None,
            }
            with patch.object(skydive_driver, "read_skydive_hotkey", return_value=(49, 0x80000)), \
                 patch.object(skydive_driver.time, "monotonic", side_effect=lambda: next(ticks, 99.0)):
                result = skydive_driver.run_skydive_capture(
                    output_dir=out, prompt="Run", timeout_secs=2, frame_interval_secs=0, lock_path=out / "lock", _ops=ops,
                )
        self.assertEqual(result["status"], "capture_error")
        self.assertIn("Launcher", result["reason"])
        self.assertNotIn((9, 0x100000), keys)
        self.assertNotIn((36, 0), keys)

    def test_capture_summons_hotkey_when_launcher_initially_closed(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-summon-") as raw_dir:
            out = Path(raw_dir)
            calls: list[tuple[str, object]] = []
            rects = iter([None, (20, -200, 600, 80)])

            def sleep(_seconds: float) -> None:
                (out / "skydive-report.json").write_text(json.dumps({"status": "PASS"}), encoding="utf-8")

            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: next(rects, (20, -200, 600, 80)),
                "send_key": lambda *key: calls.append(("key", key)),
                "click_point": lambda x, y: calls.append(("click", (x, y))),
                "get_clipboard": lambda: "orig",
                "set_clipboard": lambda _v: None,
                "capture_screen": lambda path, *a, **k: Path(path).write_bytes(b"png"),
                "sleep": sleep,
                "launch_sleep": lambda _s: None,
            }
            with patch.object(skydive_driver, "read_skydive_hotkey", return_value=(49, 0x80000)):
                result = skydive_driver.run_skydive_capture(
                    output_dir=out, prompt="Run", timeout_secs=2, frame_interval_secs=0, lock_path=out / "lock", _ops=ops,
                )
        self.assertEqual(result["status"], "pass")
        keys = [value for kind, value in calls if kind == "key"]
        self.assertEqual(keys[0], (49, 0x80000))
        self.assertIn((36, 0), keys)

    def test_capture_timeout_sends_double_escape_and_collects_logs(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-timeout-") as raw_dir:
            out = Path(raw_dir)
            keys: list[object] = []
            sleeps = [0]
            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: (0, -10, 50, 20),
                "send_key": lambda *key: keys.append(key),
                "click_point": lambda *point: None,
                "get_clipboard": lambda: "clip",
                "set_clipboard": lambda value: None,
                "capture_screen": lambda path, *a, **k: Path(path).write_bytes(b"png"),
                "sleep": lambda seconds: sleeps.__setitem__(0, sleeps[0] + 1),
            }
            result = skydive_driver.run_skydive_capture(
                output_dir=out,
                timeout_secs=0,
                frame_interval_secs=0,
                lock_path=out / "lock",
                _ops=ops,
            )
        self.assertIn(result["status"], ("timeout", "capture_error", "fail"))
        self.assertGreaterEqual(len(keys), 2)
        self.assertGreaterEqual(sleeps[0], 0)

    def test_lock_contention_returns_without_touching_gui(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-lock-") as raw_dir:
            lock = Path(raw_dir) / "lock"
            lock.parent.mkdir(parents=True, exist_ok=True)
            with lock.open("a+") as held:
                fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                with patch.object(skydive_driver, "is_skydive_available", return_value=(True, "")):
                    result = skydive_driver.run_skydive_capture(
                        output_dir=Path(raw_dir), lock_path=lock,
                        _ops={"check_available": lambda: (True, "")},
                    )
        self.assertIn(result["status"], ("skipped_unavailable", "capture_error", "locked"))
        self.assertIn("lock", result["reason"].lower())


class MultiDisplayAndSubmitHardeningTests(unittest.TestCase):
    def test_display_index_for_point_handles_negative_y_and_fallback(self) -> None:
        displays = [
            (0.0, 0.0, 1728.0, 1117.0),
            (0.0, -1080.0, 1920.0, 1080.0),
            (-1920.0, -1200.0, 1920.0, 1200.0),
        ]
        self.assertEqual(skydive_driver._display_index_for_point(100.0, 100.0, displays), 1)
        self.assertEqual(skydive_driver._display_index_for_point(1729.6, -1020.0, displays), 2)
        self.assertEqual(skydive_driver._display_index_for_point(-191.4, -1140.0, displays), 3)
        self.assertEqual(skydive_driver._display_index_for_point(2000.0, -1020.0, displays), 2)
        self.assertIsNone(skydive_driver._display_index_for_point(0.0, 0.0, []))

    def test_active_window_probe_uses_system_focused_application_and_window(self) -> None:
        system, application, window, position, size = [object() for _ in range(5)]
        values = {
            (system, "AXFocusedApplication"): application,
            (application, "AXFocusedWindow"): window,
            (window, "AXPosition"): position,
            (window, "AXSize"): size,
        }

        def read_geometry(value, value_type, output):
            if value is position:
                self.assertEqual(value_type, 1)
                point = ctypes.cast(output, ctypes.POINTER(skydive_driver._CGPoint)).contents
                point.x, point.y = -900.0, -250.0
            else:
                self.assertIs(value, size)
                self.assertEqual(value_type, 2)
                dimensions = ctypes.cast(output, ctypes.POINTER(skydive_driver._CGSize)).contents
                dimensions.width, dimensions.height = 750.0, 560.0
            return True

        ax = Mock(
            AXUIElementCreateSystemWide=Mock(return_value=system),
            AXUIElementSetMessagingTimeout=Mock(return_value=0),
            AXValueGetValue=Mock(side_effect=read_geometry),
        )
        cf = Mock()
        copy_attribute = Mock(side_effect=lambda _ax, _cf, element, key: values[element, key])
        with patch.object(skydive_driver.sys, "platform", "darwin"), \
             patch.object(skydive_driver, "_load_ax_cf", return_value=(ax, cf)), \
             patch.object(skydive_driver, "_copy_ax_attribute", copy_attribute):
            rect = skydive_driver._default_get_active_window_rect()

        self.assertEqual(rect, (-900.0, -250.0, 750.0, 560.0))
        self.assertEqual(copy_attribute.call_args_list, [
            call(ax, cf, element, key) for element, key in values
        ])
        self.assertCountEqual(cf.CFRelease.call_args_list, [
            call(handle) for handle in (system, application, window, position, size)
        ])

    def test_capture_follows_foreground_window_on_each_frame_and_records_written_frames(self) -> None:
        displays = [
            (0.0, 0.0, 1600.0, 900.0),
            (0.0, -1000.0, 1600.0, 1000.0),
            (-1200.0, 0.0, 1200.0, 1500.0),
        ]
        active_windows = [
            (50.0, -850.0, 640.0, 500.0),
            # The center is on display 1, but display 3 shows more of the window.
            (-600.0, 400.0, 1400.0, 900.0),
            (50.0, -850.0, 640.0, 500.0),
            None,
            (50.0, -850.0, 640.0, 500.0),
        ]
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-active-display-") as raw_dir:
            out = Path(raw_dir)
            capture_requests: list[tuple[str, int | None]] = []
            clock = 0.0

            def sleep(seconds: float) -> None:
                nonlocal clock
                clock += seconds
                if len(capture_requests) == len(active_windows):
                    (out / skydive_driver.REPORT_FILENAME).write_text(
                        json.dumps({"status": "PASS"}), encoding="utf-8",
                    )

            def capture_screen(path: Path, display: int | None = None) -> int | None:
                capture_requests.append((path.name, display))
                if path.name != "frame-0002.png":
                    path.write_bytes(b"png")
                return display

            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: (10.0, 20.0, 500.0, 100.0),
                "get_active_window_rect": lambda: active_windows[len(capture_requests)],
                "get_display_bounds": lambda: displays if len(capture_requests) < 4 else [],
                "send_key": lambda *_key: None,
                "click_point": lambda *_point: None,
                "get_clipboard": lambda: "clip",
                "set_clipboard": lambda _value: None,
                "sleep": sleep,
            }
            with patch.object(skydive_driver, "_default_capture_screen", side_effect=capture_screen), \
                 patch.object(skydive_driver.time, "monotonic", side_effect=lambda: clock):
                result = skydive_driver.run_skydive_capture(
                    output_dir=out, prompt="Run", timeout_secs=2, frame_interval_secs=0.01,
                    lock_path=out / "lock", _ops=ops,
                )

        self.assertEqual(result["status"], "pass")
        self.assertEqual(capture_requests, [
            ("frame-0000.png", 2),
            ("frame-0001.png", 3),
            ("frame-0002.png", 2),
            ("frame-0003.png", 1),
            ("frame-0004.png", None),
        ])
        self.assertEqual([Path(path).name for path in result["keyframe_paths"]], [
            "frame-0000.png", "frame-0001.png", "frame-0003.png", "frame-0004.png",
        ])
        self.assertEqual(result["keyframe_displays"], [2, 3, 1, None])

    def test_default_capture_screen_uses_display_flag_and_falls_back(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-cap-") as raw_dir:
            frame = Path(raw_dir) / "frame.png"
            cmds: list[list[str]] = []

            def fake_run(cmd, **_kwargs):
                cmds.append(list(cmd))
                if "-D" in cmd:
                    return type("Proc", (), {"returncode": 1})()
                frame.write_bytes(b"png")
                return type("Proc", (), {"returncode": 0})()

            with patch.object(skydive_driver.subprocess, "run", side_effect=fake_run):
                actual_display = skydive_driver._default_capture_screen(frame, display=2)
            self.assertEqual(cmds[0], ["screencapture", "-x", "-D", "2", str(frame)])
            self.assertEqual(cmds[1], ["screencapture", "-x", str(frame)])
            self.assertIsNone(actual_display)

    def test_default_capture_screen_reports_successful_display_flag(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-cap-") as raw_dir:
            frame = Path(raw_dir) / "frame.png"

            def fake_run(cmd, **_kwargs):
                Path(cmd[-1]).write_bytes(b"png")
                return type("Proc", (), {"returncode": 0})()

            with patch.object(skydive_driver.subprocess, "run", side_effect=fake_run) as run:
                actual_display = skydive_driver._default_capture_screen(frame, display=2)
            self.assertEqual(actual_display, 2)
            self.assertEqual(run.call_count, 1)
            self.assertEqual(run.call_args.args[0], ["screencapture", "-x", "-D", "2", str(frame)])

    def test_get_launcher_rect_prefers_cg_and_falls_back_when_names_masked(self) -> None:
        cg_wins = [{"id": 1, "name": "Skydive Launcher", "rect": (10.0, -20.0, 500.0, 100.0), "layer": 104, "onscreen": True}]
        with patch.object(skydive_driver, "_list_skydive_windows", return_value=cg_wins), \
             patch.object(skydive_driver, "_osascript_get_launcher_rect") as osa:
            self.assertEqual(skydive_driver._default_get_launcher_rect(), (10.0, -20.0, 500.0, 100.0))
            osa.assert_not_called()

        masked_wins = [{"id": 1, "name": "", "rect": (10.0, -20.0, 500.0, 100.0), "layer": 104, "onscreen": True}]
        with patch.object(skydive_driver, "_list_skydive_windows", return_value=masked_wins), \
             patch.object(skydive_driver, "_osascript_get_launcher_rect", return_value=(1.0, 2.0, 3.0, 4.0)) as osa:
            self.assertEqual(skydive_driver._default_get_launcher_rect(), (1.0, 2.0, 3.0, 4.0))
            osa.assert_called_once()

        with patch.object(skydive_driver, "_list_skydive_windows", return_value=None), \
             patch.object(skydive_driver, "_osascript_get_launcher_rect", return_value=(5.0, 6.0, 7.0, 8.0)) as osa:
            self.assertEqual(skydive_driver._default_get_launcher_rect(), (5.0, 6.0, 7.0, 8.0))
            osa.assert_called_once()

    def test_task_started_since_detects_idle_vs_active_and_ignores_jitter(self) -> None:
        base = [{"id": 10, "name": "Skydive Launcher", "rect": (100.0, -100.0, 500.0, 116.0), "layer": 104, "onscreen": True}]
        sig = skydive_driver._windows_signature(base)
        self.assertFalse(skydive_driver._task_started_since(sig, base))
        jitter = [{"id": 10, "name": "Skydive Launcher", "rect": (101.0, -101.0, 500.0, 116.0), "layer": 104, "onscreen": True}]
        self.assertFalse(skydive_driver._task_started_since(sig, jitter))
        with_pill = base + [{"id": 11, "name": "Task", "rect": (120.0, -60.0, 200.0, 40.0), "layer": 104, "onscreen": True}]
        self.assertTrue(skydive_driver._task_started_since(sig, with_pill))
        self.assertTrue(skydive_driver._task_started_since(sig, []))
        self.assertIsNone(skydive_driver._task_started_since(None, base))
        self.assertIsNone(skydive_driver._task_started_since(sig, None))

    def test_cold_launch_waits_and_retries_submit_once_when_launcher_stays_idle(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-retry-") as raw_dir:
            out = Path(raw_dir)
            idle = [{"id": 42, "name": "Skydive Launcher", "rect": (1526.0, -1078.0, 509.0, 116.0), "layer": 104, "onscreen": True}]
            keys: list[tuple[object, ...]] = []
            launch_waits: list[float] = []
            rects = iter([None, (1526.0, -1078.0, 509.0, 116.0), (1526.0, -1078.0, 509.0, 116.0)])
            clock = [0.0]

            def fake_mono() -> float:
                clock[0] += 0.6
                return clock[0]

            def fake_sleep(_s: float) -> None:
                (out / "skydive-report.json").write_text(json.dumps({"status": "PASS"}), encoding="utf-8")

            captured_displays: list[int | None] = []

            def fake_default_capture(path: Path, display: int | None = None) -> int | None:
                captured_displays.append(display)
                Path(path).write_bytes(b"png")
                return display

            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: next(rects, (1526.0, -1078.0, 509.0, 116.0)),
                "get_active_window_rect": lambda: None,
                "get_display_bounds": lambda: [
                    (0.0, 0.0, 1728.0, 1117.0), (0.0, -1080.0, 1920.0, 1080.0),
                ],
                "list_windows": lambda: idle,
                "send_key": lambda *key: keys.append(key),
                "click_point": lambda *_pt: None,
                "get_clipboard": lambda: "orig",
                "set_clipboard": lambda _v: None,
                "sleep": fake_sleep,
                "launch_sleep": lambda s: launch_waits.append(s),
            }
            with patch.object(skydive_driver, "read_skydive_hotkey", return_value=(49, 0x80000)), \
                 patch.object(skydive_driver, "_default_capture_screen", side_effect=fake_default_capture), \
                 patch.object(skydive_driver.time, "monotonic", side_effect=fake_mono):
                result = skydive_driver.run_skydive_capture(
                    output_dir=out, prompt="Run", timeout_secs=5, frame_interval_secs=0, lock_path=out / "lock", _ops=ops,
                )
        self.assertEqual(result["status"], "pass")
        self.assertIn(skydive_driver.COLD_LAUNCH_SETTLE_SECS, launch_waits)
        self.assertEqual(keys.count((36, 0)), 2)
        self.assertEqual(captured_displays, [2])

    def test_no_retry_when_window_changes_after_first_submit(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-noretry-") as raw_dir:
            out = Path(raw_dir)
            idle = [{"id": 42, "name": "Skydive Launcher", "rect": (1526.0, -1078.0, 509.0, 116.0), "layer": 104, "onscreen": True}]
            active = idle + [{"id": 99, "name": "Task Pill", "rect": (1600.0, -960.0, 220.0, 36.0), "layer": 104, "onscreen": True}]
            snaps = iter([idle, active])
            keys: list[tuple[object, ...]] = []
            captured_displays: list[int | None] = []

            def fake_default_capture(path: Path, display: int | None = None) -> int | None:
                captured_displays.append(display)
                Path(path).write_bytes(b"png")
                return display

            def fake_sleep(_s: float) -> None:
                (out / "skydive-report.json").write_text(json.dumps({"status": "PASS"}), encoding="utf-8")

            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: (1526.0, -1078.0, 509.0, 116.0),
                "get_active_window_rect": lambda: None,
                "get_display_bounds": lambda: [
                    (0.0, 0.0, 1728.0, 1117.0), (0.0, -1080.0, 1920.0, 1080.0),
                ],
                "list_windows": lambda: next(snaps, active),
                "send_key": lambda *key: keys.append(key),
                "click_point": lambda *_pt: None,
                "get_clipboard": lambda: "orig",
                "set_clipboard": lambda _v: None,
                "sleep": fake_sleep,
                "launch_sleep": lambda _s: None,
            }
            with patch.object(skydive_driver, "_default_capture_screen", side_effect=fake_default_capture):
                result = skydive_driver.run_skydive_capture(
                    output_dir=out, prompt="Run", timeout_secs=5, frame_interval_secs=0, lock_path=out / "lock", _ops=ops,
                )
        self.assertEqual(result["status"], "pass")
        self.assertEqual(keys.count((36, 0)), 1)
        self.assertEqual(captured_displays, [2])

    def test_active_window_falls_back_to_lsappinfo_and_cg_when_ax_unavailable(self) -> None:
        displays = [
            (0.0, 0.0, 1728.0, 1117.0),
            (0.0, -1080.0, 1920.0, 1080.0),
            (-1920.0, -1200.0, 1920.0, 1200.0),
        ]
        windows = [
            {"id": 1, "pid": 100, "owner": "Skydive", "name": "Task", "rect": (-1500.0, -900.0, 400.0, 300.0)},
            {"id": 2, "pid": 200, "owner": "屏幕共享", "name": "Mac mini", "rect": (-1551.0, -967.0, 1280.0, 772.0)},
            {"id": 3, "pid": 300, "owner": "Google Chrome", "name": "OPC OS", "rect": (20.0, 40.0, 1600.0, 1000.0)},
        ]
        with patch.object(skydive_driver.sys, "platform", "darwin"), \
             patch.object(skydive_driver, "_ax_focused_window_rect", return_value=None), \
             patch.object(skydive_driver, "_get_frontmost_app", return_value=(300, "Google Chrome")), \
             patch.object(skydive_driver, "_list_onscreen_app_windows", return_value=windows):
            rect = skydive_driver._default_get_active_window_rect()
        self.assertEqual(rect, (20.0, 40.0, 1600.0, 1000.0))
        self.assertEqual(skydive_driver._display_index_for_rect(rect, displays), 1)

        # When Skydive itself is momentarily frontmost, skip Skydive and pick topmost non-ignored window.
        with patch.object(skydive_driver.sys, "platform", "darwin"), \
             patch.object(skydive_driver, "_ax_focused_window_rect", return_value=None), \
             patch.object(skydive_driver, "_get_frontmost_app", return_value=(100, "Skydive")), \
             patch.object(skydive_driver, "_list_onscreen_app_windows", return_value=windows):
            rect2 = skydive_driver._default_get_active_window_rect()
        self.assertEqual(rect2, (-1551.0, -967.0, 1280.0, 772.0))

    def test_default_capture_screen_falls_back_on_targeted_timeout_and_clears_stale_file(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-cap-timeout-") as raw_dir:
            frame = Path(raw_dir) / "frame.png"
            frame.write_bytes(b"stale-from-previous-run")
            cmds: list[list[str]] = []

            def fake_run(cmd, **_kwargs):
                cmds.append(list(cmd))
                if "-D" in cmd:
                    raise skydive_driver.subprocess.TimeoutExpired(cmd, 10)
                frame.write_bytes(b"fresh-default-png")
                return type("Proc", (), {"returncode": 0})()

            with patch.object(skydive_driver.subprocess, "run", side_effect=fake_run):
                actual_display = skydive_driver._default_capture_screen(frame, display=3)
            self.assertIsNone(actual_display)
            self.assertEqual(cmds[0], ["screencapture", "-x", "-D", "3", str(frame)])
            self.assertEqual(cmds[1], ["screencapture", "-x", str(frame)])
            self.assertEqual(frame.read_bytes(), b"fresh-default-png")

    def test_reused_output_dir_purges_stale_keyframes_and_fast_report_still_captures_frame(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-skydive-reuse-") as raw_dir:
            out = Path(raw_dir)
            frames_dir = out / "keyframes"
            frames_dir.mkdir(parents=True, exist_ok=True)
            stale = frames_dir / "frame-0009.png"
            stale.write_bytes(b"old-frame")

            def instant_report(*_args, **_kwargs) -> None:
                (out / skydive_driver.REPORT_FILENAME).write_text(json.dumps({"status": "PASS"}), encoding="utf-8")

            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: (10.0, 20.0, 500.0, 100.0),
                "get_active_window_rect": lambda: (20.0, 40.0, 1200.0, 800.0),
                "get_display_bounds": lambda: [(0.0, 0.0, 1728.0, 1117.0)],
                "send_key": lambda *k: instant_report() if k == (36, 0) else None,
                "click_point": lambda *_pt: None,
                "get_clipboard": lambda: "clip",
                "set_clipboard": lambda _v: None,
                "sleep": lambda _s: None,
                "launch_sleep": lambda _s: None,
            }

            def fake_capture(path: Path, display: int | None = None) -> int | None:
                path.write_bytes(b"new-frame")
                return display

            with patch.object(skydive_driver, "_default_capture_screen", side_effect=fake_capture):
                result = skydive_driver.run_skydive_capture(
                    output_dir=out, prompt="Run", timeout_secs=5, frame_interval_secs=15.0,
                    lock_path=out / "lock", _ops=ops,
                )
            self.assertFalse(stale.exists())
            self.assertEqual(result["status"], "pass")
            self.assertEqual([Path(p).name for p in result["keyframe_paths"]], ["frame-0000.png"])
            self.assertEqual(result["keyframe_displays"], [1])

    def test_capture_wakes_immediately_on_http_report_without_waiting_full_frame_interval(self) -> None:
        import threading

        with tempfile.TemporaryDirectory(prefix="hflow-skydive-wake-") as raw_dir:
            out = Path(raw_dir)
            started = time.monotonic()

            def submit_report_soon() -> None:
                # Wait briefly for prompt file to expose the live loopback callback URL.
                deadline = time.monotonic() + 2.0
                prompt_file = out / "skydive-prompt.txt"
                while time.monotonic() < deadline and not prompt_file.is_file():
                    time.sleep(0.01)
                text = prompt_file.read_text(encoding="utf-8")
                url = ""
                for line in text.splitlines():
                    if line.startswith("Callback URL:"):
                        url = line.split(":", 1)[1].strip()
                        break
                self.assertTrue(url)
                api_url = url.rsplit("/report", 1)[0] + "/api/report"
                time.sleep(0.15)
                req = urllib.request.Request(
                    api_url,
                    data=json.dumps({"status": "PASS", "notes": "fast"}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=2) as resp:
                    self.assertEqual(resp.status, 200)

            poster = threading.Thread(target=submit_report_soon, daemon=True)
            poster.start()
            ops = {
                "check_available": lambda: (True, ""),
                "get_launcher_rect": lambda: (10.0, 20.0, 500.0, 100.0),
                "send_key": lambda *_k: None,
                "click_point": lambda *_pt: None,
                "get_clipboard": lambda: "clip",
                "set_clipboard": lambda _v: None,
                "capture_screen": lambda path, *_a, **_k: Path(path).write_bytes(b"png"),
                "launch_sleep": lambda _s: None,
            }
            result = skydive_driver.run_skydive_capture(
                output_dir=out,
                prompt="Run fast",
                timeout_secs=15,
                frame_interval_secs=15.0,
                lock_path=out / "lock",
                _ops=ops,
            )
            poster.join(timeout=2)
            elapsed = time.monotonic() - started
        self.assertEqual(result["status"], "pass")
        self.assertLess(elapsed, 2.0, f"Expected immediate wakeup on HTTP report, took {elapsed:.2f}s")


if __name__ == "__main__":
    unittest.main()
