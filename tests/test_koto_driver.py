"""Offline Koto driver integration tests with a real loopback HTTP service."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import socket
import tempfile
import threading
import time
from typing import Any
import unittest
from unittest.mock import patch
from urllib.request import ProxyHandler, Request, build_opener

from hflow import koto_driver
from hflow.desktop_e2e import _desktop_lock


COMPUTER_USE = "/api/computer-use/"
RESULT_KEYS = {
    "status", "reason", "report", "report_path", "keyframe_paths", "keyframe_displays",
    "server_logs", "koto_logs", "koto_telemetry", "koto_snapshot", "koto_url",
    "confirm_policy", "confirm_blocked", "duration_ms", "prompt_path",
}


@dataclass(frozen=True)
class _Request:
    method: str
    path: str
    headers: dict[str, str]
    body: Any


@dataclass
class _Response:
    status: int
    body: Any
    headers: dict[str, str] = field(default_factory=dict)


class _MockKoto:
    def __init__(self) -> None:
        self.routes = {
            ("GET", "/api/health"): {"ok": True},
            ("GET", COMPUTER_USE + "status"): {"state": "idle", "running": True},
            ("GET", COMPUTER_USE + "logs"): [],
            ("GET", COMPUTER_USE + "telemetry"): {},
            ("GET", COMPUTER_USE + "snapshot"): {},
            ("POST", COMPUTER_USE + "start"): {"ok": True},
            ("POST", COMPUTER_USE + "task"): {"state": "completed", "summary": "Finished."},
            ("POST", COMPUTER_USE + "confirm"): {"ok": True},
            ("POST", COMPUTER_USE + "emergency-stop"): {"ok": True},
        }
        self._requests: list[_Request] = []
        self._lock = threading.Lock()
        service = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                self._handle()

            def do_POST(self) -> None:
                self._handle()

            def log_message(self, *_args: Any) -> None:
                pass

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length)) if length else None
                request = _Request(self.command, self.path, dict(self.headers.items()), body)
                with service._lock:
                    service._requests.append(request)
                response = service.routes.get((request.method, request.path), _Response(404, {}))
                if callable(response):
                    response = response(request)
                if not isinstance(response, _Response):
                    response = _Response(200, response)
                data = response.body
                if not isinstance(data, bytes):
                    data = json.dumps(data).encode()
                self.send_response(response.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                for key, value in response.headers.items():
                    self.send_header(key, value)
                self.end_headers()
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # The driver can close a timed-out or oversized response.

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True,
        )
        self.thread.start()

    def calls(self, *, method: str = "", endpoint: str = "") -> list[_Request]:
        with self._lock:
            return [
                request for request in self._requests
                if (not method or request.method == method)
                and (not endpoint or request.path == COMPUTER_USE + endpoint)
            ]

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class KotoURLAndPromptTests(unittest.TestCase):
    def test_only_named_loopback_hosts_are_accepted(self) -> None:
        for source, normalized in (
            ("http://127.0.0.1:8790", "http://127.0.0.1:8790"),
            ("HTTPS://LOCALHOST:443/", "https://localhost:443"),
            ("http://[::1]:8790/", "http://[::1]:8790"),
        ):
            with self.subTest(source=source):
                self.assertEqual(koto_driver.validate_koto_url(source), normalized)

    def test_unsafe_or_malformed_urls_are_rejected(self) -> None:
        for url in (
            "", "file:///tmp/socket", "ftp://127.0.0.1",
            "http://0.0.0.0", "http://" + "169.254." + "169.254",
            "http://" + "10.0." + "1.25", "https://" + "192.168." + "1.10",
            "https://example.com", "http://127.1", "http://2130706433", "http://[::]",
            "http://127.0.0.1.example.com", "http://[::1]suffix:8790",
            "http://operator@localhost", "https://localhost/?probe=1",
            "https://localhost/?", "https://localhost/#fragment", "https://localhost/#",
            "http://localhost:0", "http://localhost:-1", "http://localhost:65536",
            "http://localhost:invalid",
        ):
            with self.subTest(url=url), self.assertRaises(ValueError):
                koto_driver.validate_koto_url(url)

    def test_prompt_keeps_full_input_and_report_protocol(self) -> None:
        base = "Verify the editor. " + ("Long input. " * 500) + "End of original prompt."
        prompt = koto_driver.build_koto_prompt(
            base_prompt=base, context="Capture the selected tab.", criteria=["Can save draft"],
            target_app="Example Editor", report_url="http://127.0.0.1:45000/api/report",
            report_file="/tmp/example/koto-report.json", server_log_hint="Use current-run logs.",
        )
        for text in (
            base, "Example Editor", "Capture the selected tab.", "Can save draft",
            "http://127.0.0.1:45000/api/report", "/tmp/example/koto-report.json",
            "Use current-run logs.", "fail_closed", '"overall"', '"cases"', '"criterion"',
            '"status"', '"evidence"', '"observations"', '"summary"', "PASS", "FAIL", "BLOCKED",
        ):
            with self.subTest(text=text if len(text) < 120 else "full base prompt"):
                self.assertIn(text, prompt)


class KotoHTTPTests(unittest.TestCase):
    def _server(self) -> _MockKoto:
        service = _MockKoto()
        self.addCleanup(service.close)
        return service

    def test_probe_uses_only_loopback_and_bypasses_environment_proxies(self) -> None:
        service = self._server()
        proxy = self._server()
        env = {
            "HFLOW_KOTO_URL": service.url,
            "HTTP_PROXY": proxy.url, "http_proxy": proxy.url,
            "HTTPS_PROXY": proxy.url, "https_proxy": proxy.url,
            "ALL_PROXY": proxy.url, "all_proxy": proxy.url,
            "NO_PROXY": "", "no_proxy": "",
        }
        with patch.dict(os.environ, env):
            probe = koto_driver.probe_koto_service(timeout_secs=1)
            self.assertEqual(koto_driver.is_koto_available(timeout_secs=1), (True, service.url))
        self.assertTrue(probe["available"], probe)
        self.assertEqual(probe["health"], {"ok": True})
        self.assertEqual(probe["status"]["state"], "idle")
        self.assertEqual(
            [call.path for call in service.calls()],
            ["/api/health", COMPUTER_USE + "status"] * 2,
        )
        self.assertTrue(all(call.method == "GET" for call in service.calls()))
        for call in service.calls():
            self.assertTrue({"origin", "sec-fetch-site"}.isdisjoint(k.lower() for k in call.headers))
        self.assertEqual(proxy.calls(), [])

    def test_http_redirect_is_rejected_before_contacting_destination(self) -> None:
        service = self._server()
        destination = self._server()
        service.routes["GET", "/api/health"] = _Response(
            302, {}, {"Location": destination.url + "/api/health"},
        )
        probe = koto_driver.probe_koto_service(service.url, timeout_secs=1)
        self.assertFalse(probe["available"], probe)
        self.assertEqual(destination.calls(), [])

    def test_probe_unreachable_has_recovery_hint(self) -> None:
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            url = f"http://127.0.0.1:{reserved.getsockname()[1]}"
            probe = koto_driver.probe_koto_service(url, timeout_secs=1)
        self.assertFalse(probe["available"], probe)
        for text in ("Koto.app", "--koto-url", "HFLOW_KOTO_URL"):
            self.assertIn(text, probe["reason"])

    def test_probe_times_out_when_health_request_stalls(self) -> None:
        service = self._server()
        release = threading.Event()

        def health(_request: _Request) -> dict[str, Any]:
            release.wait(2)
            return {"ok": True}

        service.routes["GET", "/api/health"] = health
        try:
            probe = koto_driver.probe_koto_service(service.url, timeout_secs=0.05)
        finally:
            release.set()
        self.assertFalse(probe["available"], probe)
        self.assertIn("Koto.app", probe["reason"])
        self.assertEqual([call.path for call in service.calls()], ["/api/health"])

    def test_probe_permission_denials_are_non_invasive(self) -> None:
        service = self._server()
        for status in ({"accessibilityGranted": False}, {"permissions": {"accessibility": False}}):
            with self.subTest(status=status):
                service.routes["GET", COMPUTER_USE + "status"] = status
                probe = koto_driver.probe_koto_service(service.url, timeout_secs=1)
                self.assertFalse(probe["available"], probe)
                self.assertRegex(probe["reason"].lower(), r"accessibility|permission")
        self.assertEqual(service.calls(method="POST"), [])


class KotoCaptureTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="hflow-koto-test-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.output = self.root / "capture"
        self.lock = self.root / "desktop.lock"
        self.service = _MockKoto()
        self.addCleanup(self.service.close)
        self.frame_requests: list[int | None] = []

    def _capture(self, **overrides: Any) -> dict[str, Any]:
        options = {
            "output_dir": self.output,
            "prompt": "Verify the editor.",
            "koto_url": self.service.url,
            "timeout_secs": 2,
            "poll_interval_secs": 0.02,
            "frame_interval_secs": 0.02,
            "lock_path": self.lock,
            "_ops": {
                "get_active_window_rect": lambda: (75, -650, 400, 300),
                "get_display_bounds": lambda: [(0, 0, 1000, 800), (0, -800, 1000, 800)],
                "capture_screen": self._capture_screen,
            },
        }
        options.update(overrides)
        result = koto_driver.run_koto_capture(**options)
        self.assertTrue(RESULT_KEYS.issubset(result), RESULT_KEYS.difference(result))
        for call in self.service.calls():
            self.assertTrue({"origin", "sec-fetch-site"}.isdisjoint(k.lower() for k in call.headers))
        return result

    def _capture_screen(self, path: Path, display: int | None = None) -> int | None:
        path.write_bytes(b"offline frame")
        self.frame_requests.append(display)
        return display

    def _assert_report(self, result: dict[str, Any], verdict: str, summary: str) -> None:
        self.assertEqual(result["status"], verdict.lower(), result)
        self.assertEqual(result["report"]["overall"], verdict)
        self.assertEqual(result["report"]["status"], verdict)
        self.assertIn(summary, result["report"]["summary"])
        self.assertEqual(Path(result["report_path"]), self.output / koto_driver.REPORT_FILENAME)
        self.assertEqual(json.loads(Path(result["report_path"]).read_text()), result["report"])

    def test_invalid_url_is_rejected_before_io(self) -> None:
        result = self._capture(koto_url="https://example.com")
        self.assertEqual(result["status"], "capture_error")
        self.assertTrue(result["reason"].startswith("invalid_koto_url: "))
        self.assertEqual(self.service.calls(), [])
        self.assertFalse(self.output.exists())

    def test_unavailable_capture_never_starts_session(self) -> None:
        self.service.routes["GET", COMPUTER_USE + "status"] = {"accessibilityGranted": False}
        result = self._capture()
        self.assertEqual(result["status"], "skipped_unavailable")
        self.assertRegex(result["reason"].lower(), r"accessibility|permission")
        self.assertEqual(self.service.calls(method="POST"), [])
        self.assertEqual(self.frame_requests, [])

    def test_async_task_starts_inactive_session_and_extracts_fenced_status_report(self) -> None:
        self.output.mkdir()
        frames = self.output / "keyframes"
        frames.mkdir()
        stale_frame = frames / "frame-9999.png"
        stale_frame.write_bytes(b"stale")
        stale_report = self.output / koto_driver.REPORT_FILENAME
        stale_report.write_text('{"overall":"FAIL","summary":"old report"}', encoding="utf-8")
        report = {
            "overall": "PASS", "cases": [{"criterion": "Save", "status": "PASS", "evidence": "Draft stored."}],
            "observations": ["Editor stayed open."], "summary": "Async report",
        }
        session_started = threading.Event()
        task_started = threading.Event()
        post_task_polls: list[str] = []

        def status(_request: _Request) -> dict[str, Any]:
            if not session_started.is_set():
                return {"active": False, "state": "stopped"}
            if not task_started.is_set():
                return {"state": "idle", "running": True}
            post_task_polls.append("status")
            if len(post_task_polls) < 3:
                return {"state": "idle", "running": True}
            if len(post_task_polls) < 5:
                return {"state": "running", "taskId": "task-async"}
            return {"state": "done", "lastSummary": "Result follows.\n```json\n" + json.dumps(report) + "\n```"}

        def start(_request: _Request) -> _Response:
            session_started.set()
            return _Response(409, {"message": "already started"})

        def accept(_request: _Request) -> _Response:
            task_started.set()
            return _Response(202, {"taskId": "task-async", "status": "accepted"})

        self.service.routes["GET", COMPUTER_USE + "status"] = status
        self.service.routes["POST", COMPUTER_USE + "start"] = start
        self.service.routes["POST", COMPUTER_USE + "task"] = accept
        result = self._capture(target_app="Example Editor", max_turns=7, mode="verify", criteria=["Save"])
        self._assert_report(result, "PASS", "Async report")
        self.assertEqual(result["report"]["cases"], report["cases"])
        self.assertEqual(result["report"]["observations"], report["observations"])
        self.assertFalse(stale_frame.exists())
        self.assertGreaterEqual(len(post_task_polls), 5)
        self.assertEqual(self.service.calls(method="POST", endpoint="start")[0].body, {"targetApp": "Example Editor"})
        self.assertEqual([call.path for call in self.service.calls(method="POST")], [
            COMPUTER_USE + "start", COMPUTER_USE + "task",
        ])
        payload = self.service.calls(method="POST", endpoint="task")[0].body
        self.assertEqual(payload["targetApp"], "Example Editor")
        self.assertEqual(payload["maxTurns"], 7)
        self.assertEqual(payload["mode"], "verify")
        self.assertEqual(payload["confirmPolicy"], "fail_closed")
        self.assertEqual(result["confirm_policy"], "fail_closed")
        self.assertEqual(result["koto_url"], self.service.url)
        self.assertEqual(Path(result["prompt_path"]), self.output / "koto-prompt.txt")
        self.assertEqual(Path(result["prompt_path"]).read_text(), payload["text"])
        self.assertTrue(result["keyframe_paths"])

    def test_async_task_ignores_terminal_status_left_by_previous_run(self) -> None:
        task_started = threading.Event()
        post_task_polls: list[str] = []

        def task(_request: _Request) -> dict[str, Any]:
            task_started.set()
            return {"taskId": "new-task", "message": "Task accepted"}

        def status(_request: _Request) -> dict[str, Any]:
            if task_started.is_set():
                post_task_polls.append("status")
            if len(post_task_polls) < 3:
                return {"state": "done", "taskId": "old-task", "lastSummary": "Stale status"}
            if len(post_task_polls) < 5:
                return {"state": "running", "taskId": "new-task"}
            return {"state": "done", "taskId": "new-task", "lastSummary": "Current status"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        self._assert_report(self._capture(), "PASS", "Current status")

    def test_sync_task_polls_while_post_is_blocked_and_wraps_natural_summary(self) -> None:
        for state, verdict in (("completed", "PASS"), ("error", "FAIL"), ("emergency_stopped", "BLOCKED")):
            with self.subTest(state=state):
                self._assert_sync_case(state, verdict)

    def _assert_sync_case(self, state: str, verdict: str) -> None:
        running = threading.Event()
        polled_during_post = threading.Event()
        waiting = threading.Event()

        def status(_request: _Request) -> dict[str, Any]:
            if running.is_set():
                polled_during_post.set()
                return {"state": "running"}
            return {"state": "idle"}

        def task(_request: _Request) -> dict[str, Any]:
            running.set()
            try:
                if polled_during_post.wait(1.5):
                    waiting.set()
            finally:
                running.clear()
            return {"state": state, "assistantReply": "Plain task response for " + state}

        self.service.routes["GET", COMPUTER_USE + "status"] = status
        self.service.routes["POST", COMPUTER_USE + "task"] = task
        result = self._capture()
        self.assertTrue(waiting.is_set(), "Koto status was not polled while the task response was blocked")
        self._assert_report(result, verdict, "Plain task response for " + state)
        self.assertTrue(result["keyframe_paths"])

    def test_callback_overrides_task_result_and_is_normalized(self) -> None:
        callback_accepted = threading.Event()

        def task(request: _Request) -> dict[str, Any]:
            match = re.search(r"http://127\.0\.0\.1:\d+/api/report", request.body["text"])
            if match is None:
                return {"state": "failed", "summary": "No callback URL"}
            payload = {
                "status": "BLOCKED", "notes": "Callback report",
                "cases": [{"name": "Save", "result": "blocked", "detail": "Permission dialog."}],
            }
            callback = Request(
                match.group(), data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"},
            )
            with build_opener(ProxyHandler({})).open(callback, timeout=1) as response:
                if response.status == 200:
                    callback_accepted.set()
            return {"state": "completed", "summary": "Task response to be overridden"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        result = self._capture(criteria=["Save"])
        self.assertTrue(callback_accepted.wait(1))
        self._assert_report(result, "BLOCKED", "Callback report")
        self.assertEqual(result["report"]["cases"], [
            {"criterion": "Save", "status": "BLOCKED", "evidence": "Permission dialog."},
        ])
        self.assertTrue(result["keyframe_paths"])

    def test_old_koto_retries_once_without_confirm_policy(self) -> None:
        def task(request: _Request) -> _Response | dict[str, Any]:
            if "confirmPolicy" in request.body:
                return _Response(422, {"error": "Unknown field confirmPolicy"})
            return {"state": "completed", "summary": "Accepted by older Koto"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        result = self._capture(confirm_policy="approve")
        self._assert_report(result, "PASS", "Accepted by older Koto")
        payloads = [call.body for call in self.service.calls(method="POST", endpoint="task")]
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[0]["confirmPolicy"], "fail_closed")
        self.assertEqual({key: value for key, value in payloads[0].items() if key != "confirmPolicy"}, payloads[1])

    def test_pending_confirmation_denies_then_stops_even_if_denial_request_fails(self) -> None:
        task_started = threading.Event()
        release_task = threading.Event()
        self.addCleanup(release_task.set)

        def task(request: _Request) -> _Response | dict[str, Any]:
            if "confirmPolicy" in request.body:
                return _Response(400, {"error": "Unknown field confirmPolicy"})
            task_started.set()
            release_task.wait(5)
            return {"state": "completed", "summary": "Late response"}

        def status(_request: _Request) -> dict[str, Any]:
            if task_started.is_set():
                return {"state": "running", "pendingConfirm": {"id": "confirm-1", "reason": "token=fixture-pending"}}
            return {"state": "idle"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        self.service.routes["POST", COMPUTER_USE + "confirm"] = _Response(500, {})
        started = time.monotonic()
        result = self._capture(timeout_secs=5)
        self.assertLess(time.monotonic() - started, 4, "Confirmation waited for the blocked task response")
        release_task.set()
        self._assert_report(result, "BLOCKED", "")
        self.assertIn("confirm", result["report"]["summary"].lower())
        self.assertTrue(result["confirm_blocked"])
        safety_calls = [call for call in self.service.calls(method="POST") if not call.path.endswith("/task")]
        self.assertEqual([(call.path, call.body) for call in safety_calls], [
            (COMPUTER_USE + "confirm", {"id": "confirm-1", "approve": False}),
            (COMPUTER_USE + "emergency-stop", {}),
        ])
        self.assertNotIn("fixture-pending", json.dumps(result))
        self.assertTrue(result["keyframe_paths"])

    def test_pending_confirmation_accepts_string_in_snake_case_status(self) -> None:
        pending = threading.Event()

        def task(_request: _Request) -> dict[str, Any]:
            pending.set()
            return {"status": "accepted", "taskId": "pending-task"}

        def status(_request: _Request) -> dict[str, Any]:
            if pending.is_set():
                return {"state": "done", "pending_confirm": "confirm-2", "lastSummary": "Appears complete"}
            return {"state": "idle"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture()
        self._assert_report(result, "BLOCKED", "")
        self.assertTrue(result["confirm_blocked"])
        self.assertEqual(self.service.calls(method="POST", endpoint="confirm")[0].body, {
            "id": "confirm-2", "approve": False,
        })
        self.assertEqual(len(self.service.calls(method="POST", endpoint="emergency-stop")), 1)

    def test_late_legacy_rejection_does_not_retry_after_emergency_stop(self) -> None:
        task_started = threading.Event()
        emergency_stopped = threading.Event()
        released_rejection = threading.Event()
        unexpected_retry = threading.Event()
        self.addCleanup(emergency_stopped.set)

        def task(request: _Request) -> _Response | dict[str, Any]:
            if "confirmPolicy" not in request.body:
                unexpected_retry.set()
                return {"state": "completed", "summary": "Unexpected legacy retry"}
            task_started.set()
            if emergency_stopped.wait(2):
                released_rejection.set()
            return _Response(422, {"error": "Unknown field confirmPolicy"})

        def status(_request: _Request) -> dict[str, Any]:
            if task_started.is_set():
                return {"state": "running", "pendingConfirm": {"id": "confirm-late"}}
            return {"state": "idle"}

        def stop(_request: _Request) -> dict[str, Any]:
            emergency_stopped.set()
            return {"ok": True}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        self.service.routes["POST", COMPUTER_USE + "emergency-stop"] = stop
        result = self._capture(timeout_secs=3)
        self._assert_report(result, "BLOCKED", "")
        self.assertTrue(released_rejection.wait(0.5))
        self.assertFalse(unexpected_retry.wait(0.1), "Legacy task was resubmitted after emergency stop")
        self.assertEqual(len(self.service.calls(method="POST", endpoint="task")), 1)

    def test_timeout_cancels_async_task(self) -> None:
        self.service.routes["GET", COMPUTER_USE + "status"] = {"state": "running"}
        self.service.routes["POST", COMPUTER_USE + "task"] = {"status": "queued", "taskId": "task-timeout"}
        result = self._capture(timeout_secs=0.2)
        self.assertEqual(result["status"], "timeout", result)
        self.assertTrue(result["keyframe_paths"])
        self.assertEqual([call.body for call in self.service.calls(method="POST", endpoint="emergency-stop")], [{}])

    def test_lock_contention_does_not_submit_or_capture(self) -> None:
        with _desktop_lock(self.lock) as acquired:
            self.assertTrue(acquired)
            result = self._capture()
        self.assertEqual(result["status"], "skipped_unavailable")
        self.assertEqual(result["reason"], "Koto desktop lock is busy")
        self.assertEqual(self.service.calls(method="POST"), [])
        self.assertEqual(self.frame_requests, [])

    def test_server_logs_include_incremental_delta_and_command_with_redaction(self) -> None:
        log_path = self.root / "server.log"
        log_path.write_text("ERROR old-run history\n", encoding="utf-8")

        def task(_request: _Request) -> dict[str, Any]:
            with log_path.open("a", encoding="utf-8") as log:
                log.write("ERROR new-run line token=fixture-file\n")
            return {"state": "completed", "summary": "Logs ready"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        result = self._capture(
            server_log_paths=[str(log_path)], work_dir=str(self.root),
            server_log_command="test -f server.log && printf 'ERROR command line password=fixture-command\\n'",
        )
        files = [item for item in result["server_logs"] if item["kind"] == "file"]
        commands = [item for item in result["server_logs"] if item["kind"] == "command"]
        self.assertEqual(len(files), 1)
        self.assertEqual(len(commands), 1)
        self.assertEqual(files[0]["error_count"], 1)
        self.assertIn("new-run line", files[0]["tail"])
        self.assertIn("command line", commands[0]["tail"])
        encoded = json.dumps(result["server_logs"])
        self.assertIn("REDACTED", encoded)
        for text in ("old-run history", "fixture-file", "fixture-command"):
            self.assertNotIn(text, encoded)

    def test_post_task_evidence_keeps_metadata_and_redacts_secrets_and_images(self) -> None:
        image = base64.b64encode(b"\x89PNG\r\n\x1a\n" + b"pixels" * 1024).decode()
        self.service.routes["GET", COMPUTER_USE + "logs"] = ["request token=fixture-koto-log"]
        self.service.routes["GET", COMPUTER_USE + "telemetry"] = {
            "clicks": 4, "authorization": "fake-telemetry-auth", "detail": "Bearer fake-telemetry-value",
        }
        self.service.routes["GET", COMPUTER_USE + "snapshot"] = {
            "width": 1024, "imageBase64": image, "preview": "data:image/png;base64," + image,
            "detail": "password=fixture-snapshot",
        }
        result = self._capture()
        self._assert_report(result, "PASS", "Finished.")
        self.assertIn("request", json.dumps(result["koto_logs"]))
        self.assertEqual(result["koto_telemetry"]["clicks"], 4)
        self.assertEqual(result["koto_snapshot"]["width"], 1024)
        self.assertLess(len(json.dumps(result["koto_snapshot"])), 1024)
        encoded = json.dumps(result)
        self.assertIn("REDACTED", encoded)
        for text in ("fixture-koto-log", "fake-telemetry", "fixture-snapshot", "data:image/png", image[:100]):
            self.assertNotIn(text, encoded)
        for endpoint in ("logs", "telemetry", "snapshot"):
            self.assertEqual(len(self.service.calls(method="GET", endpoint=endpoint)), 1)

    def test_post_task_evidence_is_bounded_and_fetch_failures_are_nonfatal(self) -> None:
        oversized = json.dumps({"marker": "requires-unbounded-read", "body": "x" * (2 * 1024 * 1024)}).encode()
        self.service.routes["GET", COMPUTER_USE + "logs"] = _Response(200, oversized)
        self.service.routes["GET", COMPUTER_USE + "telemetry"] = _Response(503, {"error": "Unavailable"})
        self.service.routes["GET", COMPUTER_USE + "snapshot"] = {"width": 640}
        result = self._capture()
        self._assert_report(result, "PASS", "Finished.")
        self.assertNotIn("requires-unbounded-read", json.dumps(result["koto_logs"]))
        self.assertEqual(result["koto_snapshot"]["width"], 640)

    def test_focused_keyframes_follow_display_and_only_record_written_frames(self) -> None:
        task_started = threading.Event()
        captures: list[int | None] = []
        active_windows = [(50, -600, 500, 300), (50, 100, 500, 300), (-600, 50, 500, 300)]

        def capture(path: Path, display: int | None = None) -> int | None:
            if len(captures) != 1:
                path.write_bytes(b"offline frame")
            captures.append(display)
            return display

        def task(_request: _Request) -> dict[str, Any]:
            task_started.set()
            return {"state": "accepted", "taskId": "task-displays"}

        def status(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle"}
            if len(captures) < len(active_windows):
                return {"state": "running"}
            return {"state": "idle", "lastSummary": '{"overall":"PASS","summary":"Display tracking complete."}'}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture(_ops={
            "get_active_window_rect": lambda: active_windows[min(len(captures), len(active_windows) - 1)],
            "get_display_bounds": lambda: [(0, 0, 1000, 800), (0, -800, 1000, 800), (-800, 0, 800, 800)],
            "capture_screen": capture,
        })
        self._assert_report(result, "PASS", "Display tracking complete.")
        self.assertEqual(captures[:3], [2, 1, 3])
        self.assertEqual(result["keyframe_displays"], [2, 3] + captures[3:])
        self.assertEqual(len(result["keyframe_paths"]), len(result["keyframe_displays"]))
        for path in result["keyframe_paths"]:
            self.assertEqual(Path(path).read_bytes(), b"offline frame")

    def test_koto_native_thinking_working_to_idle_and_last_error_mapping(self) -> None:
        task_started = threading.Event()
        polls = [0]

        def task(_request: _Request) -> dict[str, Any]:
            task_started.set()
            return {"state": "accepted", "taskId": "task-native"}

        def status(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle"}
            polls[0] += 1
            if polls[0] == 1:
                return {"state": "thinking", "activeTaskId": "task-native"}
            if polls[0] == 2:
                return {"state": "working", "activeTurnId": "turn-1"}
            return {"state": "idle", "lastError": "Accessibility click target vanished"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture()
        self.assertEqual(result["status"], "fail")
        self.assertEqual(result["report"]["overall"], "FAIL")
        self.assertIn("Accessibility click target vanished", result["report"]["summary"])

    def test_callback_while_working_does_not_skip_subsequent_pending_confirm(self) -> None:
        task_started = threading.Event()
        callback_sent = threading.Event()
        polls = [0]

        def task(request: _Request) -> dict[str, Any]:
            task_started.set()
            match = re.search(r"http://127\.0\.0\.1:\d+/api/report", request.body["text"])
            assert match is not None
            cb_req = Request(
                match.group(),
                data=json.dumps({"overall": "PASS", "summary": "Early callback"}).encode(),
                headers={"Content-Type": "application/json"},
            )
            with build_opener(ProxyHandler({})).open(cb_req, timeout=1):
                callback_sent.set()
            return {"state": "accepted", "taskId": "task-cb-busy"}

        def status(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle"}
            polls[0] += 1
            if polls[0] <= 2:
                return {"state": "working", "taskId": "task-cb-busy"}
            return {"state": "working", "taskId": "task-cb-busy", "pendingConfirm": {"id": "confirm-late"}}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture(timeout_secs=4)
        self.assertTrue(callback_sent.is_set())
        self.assertTrue(result["confirm_blocked"])
        self._assert_report(result, "BLOCKED", "")
        self.assertEqual(
            self.service.calls(method="POST", endpoint="confirm")[0].body,
            {"id": "confirm-late", "approve": False},
        )
        self.assertEqual(len(self.service.calls(method="POST", endpoint="emergency-stop")), 1)

    def test_failed_status_poll_does_not_allow_unverified_callback_completion(self) -> None:
        task_started = threading.Event()
        polls = [0]

        def task(request: _Request) -> dict[str, Any]:
            task_started.set()
            match = re.search(r"http://127\.0\.0\.1:\d+/api/report", request.body["text"])
            assert match is not None
            cb_req = Request(
                match.group(),
                data=json.dumps({"overall": "PASS", "summary": "Callback during outage"}).encode(),
                headers={"Content-Type": "application/json"},
            )
            with build_opener(ProxyHandler({})).open(cb_req, timeout=1):
                pass
            return {"state": "accepted", "taskId": "task-flaky-status"}

        def status(_request: _Request) -> _Response | dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle"}
            polls[0] += 1
            if polls[0] == 1:
                return _Response(503, {"error": "status temporarily unavailable"})
            return {"state": "working", "taskId": "task-flaky-status", "pendingConfirm": {"id": "confirm-after-503"}}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture(timeout_secs=4)
        self.assertTrue(result["confirm_blocked"])
        self._assert_report(result, "BLOCKED", "")

    def test_previous_task_working_to_done_does_not_satisfy_new_accepted_task(self) -> None:
        task_started = threading.Event()
        polls = [0]

        def task(_request: _Request) -> dict[str, Any]:
            task_started.set()
            return {"state": "accepted", "taskId": "task-new"}

        def status(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "working", "taskId": "task-old"}
            polls[0] += 1
            if polls[0] == 1:
                return {"state": "working", "taskId": "task-old"}
            if polls[0] == 2:
                return {"state": "done", "taskId": "task-old", "lastSummary": '{"overall":"PASS","summary":"Old task"}'}
            if polls[0] == 3:
                return {"state": "working", "taskId": "task-new"}
            return {"state": "done", "taskId": "task-new", "lastSummary": '{"overall":"FAIL","summary":"New task failed"}'}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture()
        self._assert_report(result, "FAIL", "New task failed")

    def test_native_last_error_overrides_structured_pass_in_summary_and_callback(self) -> None:
        task_started = threading.Event()
        polls = [0]

        def task(_request: _Request) -> dict[str, Any]:
            task_started.set()
            return {"state": "accepted", "taskId": "task-err"}

        def status(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle"}
            polls[0] += 1
            if polls[0] == 1:
                return {"state": "working", "taskId": "task-err"}
            return {
                "state": "idle",
                "taskId": "task-err",
                "lastSummary": '{"overall":"PASS","summary":"Claimed pass"}',
                "lastError": "Driver aborted mid-step",
            }

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture()
        self.assertEqual(result["status"], "fail")
        self.assertEqual(result["report"]["overall"], "FAIL")
        self.assertTrue(any("Driver aborted mid-step" in obs for obs in result["report"]["observations"]))

    def test_unrelated_validation_422_never_strips_confirm_policy(self) -> None:
        for body in (
            {"error": "Unknown field maxTurns"},
            {"error": "confirmPolicy must be fail_closed"},
        ):
            with self.subTest(body=body):
                with self.service._lock:
                    self.service._requests.clear()
                self.service.routes["POST", COMPUTER_USE + "task"] = _Response(422, body)
                result = self._capture(max_turns=5)
                self.assertEqual(result["status"], "capture_error")
                task_calls = self.service.calls(method="POST", endpoint="task")
                self.assertEqual(len(task_calls), 1)
                self.assertEqual(task_calls[0].body["confirmPolicy"], "fail_closed")

    def test_quoted_json_credentials_and_refresh_token_are_redacted(self) -> None:
        self.service.routes["POST", COMPUTER_USE + "task"] = {
            "state": "completed",
            "summary": 'Done with {"token": "tok-quoted-secret", "refreshToken": "rt-quoted-secret"}',
        }
        self.service.routes["GET", COMPUTER_USE + "logs"] = [
            {"msg": 'payload {"apiKey": "ak-quoted-secret"}', "refreshToken": "rt-field-secret"},
        ]
        result = self._capture()
        rendered = json.dumps(result)
        for leak in ("tok-quoted-secret", "rt-quoted-secret", "ak-quoted-secret", "rt-field-secret"):
            self.assertNotIn(leak, rendered)

    def test_symlinked_keyframes_directory_is_rejected_without_unlinking_target(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-koto-victim-") as victim_raw:
            victim = Path(victim_raw)
            precious = victim / "frame-0000.png"
            precious.write_bytes(b"do-not-delete")
            self.output.mkdir(parents=True, exist_ok=True)
            (self.output / "keyframes").symlink_to(victim)
            result = self._capture()
            self.assertEqual(result["status"], "capture_error")
            self.assertIn("symlink", result["reason"].lower())
            self.assertTrue(precious.is_file())
            self.assertEqual(precious.read_bytes(), b"do-not-delete")

    def test_slow_drip_http_response_enforces_wall_clock_deadline(self) -> None:
        class _TrickleResponse:
            def __init__(self) -> None:
                self.fp = None

            def read1(self, _n: int) -> bytes:
                time.sleep(0.06)
                return b"x"

        with self.assertRaises(TimeoutError):
            koto_driver._read_bounded_with_deadline(_TrickleResponse(), time.monotonic() + 0.15, 1024 * 1024)

    def test_callback_on_initial_idless_idle_does_not_skip_pending_confirm(self) -> None:
        task_started = threading.Event()
        polls = [0]

        def task(request: _Request) -> dict[str, Any]:
            task_started.set()
            match = re.search(r"http://127\.0\.0\.1:\d+/api/report", request.body["text"])
            assert match is not None
            cb_req = Request(
                match.group(),
                data=json.dumps({"overall": "PASS", "summary": "Premature callback"}).encode(),
                headers={"Content-Type": "application/json"},
            )
            with build_opener(ProxyHandler({})).open(cb_req, timeout=1):
                pass
            return {"state": "accepted", "taskId": "task-cb-idle"}

        def status(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle"}
            polls[0] += 1
            if polls[0] == 1:
                return {"state": "idle"}
            return {"state": "working", "taskId": "task-cb-idle", "pendingConfirm": {"id": "confirm-after-idle"}}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture(timeout_secs=4)
        self.assertTrue(result["confirm_blocked"])
        self._assert_report(result, "BLOCKED", "")

    def test_terminal_post_waits_for_busy_and_prior_task_status_to_settle(self) -> None:
        for scenario in ("busy_then_confirm", "prior_task_then_confirm"):
            with self.subTest(scenario=scenario):
                task_started = threading.Event()
                polls = [0]

                def task(_request: _Request) -> dict[str, Any]:
                    task_started.set()
                    return {"state": "completed", "taskId": "task-new", "summary": "Claimed done"}

                def status(_request: _Request, mode: str = scenario) -> dict[str, Any]:
                    if not task_started.is_set():
                        return {"state": "idle", "taskId": "task-old"} if mode == "prior_task_then_confirm" else {"state": "idle"}
                    polls[0] += 1
                    if polls[0] == 1:
                        if mode == "busy_then_confirm":
                            return {"state": "working", "taskId": "task-new"}
                        return {"state": "done", "taskId": "task-old", "lastSummary": "Prior done"}
                    return {"state": "working", "taskId": "task-new", "pendingConfirm": {"id": "confirm-settle"}}

                self.service.routes["POST", COMPUTER_USE + "task"] = task
                self.service.routes["GET", COMPUTER_USE + "status"] = status
                result = self._capture(timeout_secs=4)
                self.assertTrue(result["confirm_blocked"])
                self._assert_report(result, "BLOCKED", "")

    def test_same_error_text_on_new_task_id_overrides_callback_pass(self) -> None:
        task_started = threading.Event()
        polls = [0]

        def task(request: _Request) -> dict[str, Any]:
            task_started.set()
            match = re.search(r"http://127\.0\.0\.1:\d+/api/report", request.body["text"])
            assert match is not None
            cb_req = Request(
                match.group(),
                data=json.dumps({"overall": "PASS", "summary": "Callback claimed pass"}).encode(),
                headers={"Content-Type": "application/json"},
            )
            with build_opener(ProxyHandler({})).open(cb_req, timeout=1):
                pass
            return {"state": "accepted", "taskId": "task-2"}

        def status(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle", "taskId": "task-1", "lastError": "Repeated failure"}
            polls[0] += 1
            if polls[0] == 1:
                return {"state": "working", "taskId": "task-2"}
            return {"state": "done", "taskId": "task-2", "lastError": "Repeated failure"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        self.service.routes["GET", COMPUTER_USE + "status"] = status
        result = self._capture()
        self.assertEqual(result["status"], "fail")
        self.assertEqual(result["report"]["overall"], "FAIL")
        self.assertTrue(any("Repeated failure" in obs for obs in result["report"]["observations"]))

    def test_legacy_retry_rejects_compound_and_value_unsupported_messages(self) -> None:
        for body in (
            {"error": "Unknown field maxTurns; confirmPolicy is valid"},
            {"error": "confirmPolicy value is not supported"},
            {"error": "Unsupported value for confirmPolicy"},
        ):
            with self.subTest(body=body):
                with self.service._lock:
                    self.service._requests.clear()
                self.service.routes["POST", COMPUTER_USE + "task"] = _Response(422, body)
                result = self._capture(max_turns=5)
                self.assertEqual(result["status"], "capture_error")
                self.assertEqual(len(self.service.calls(method="POST", endpoint="task")), 1)

        with self.service._lock:
            self.service._requests.clear()

        def serde_task(request: _Request) -> _Response | dict[str, Any]:
            if "confirmPolicy" in request.body:
                return _Response(422, {"error": "unknown field `confirmPolicy`, expected one of `text`, `mode`"})
            return {"state": "completed", "summary": "Serde retry ok"}

        self.service.routes["POST", COMPUTER_USE + "task"] = serde_task
        result = self._capture()
        self._assert_report(result, "PASS", "Serde retry ok")
        self.assertEqual(len(self.service.calls(method="POST", endpoint="task")), 2)

    def test_apostrophe_in_double_quoted_json_secret_is_redacted(self) -> None:
        secret = "fixture'apostrophe-secret-value"
        self.service.routes["POST", COMPUTER_USE + "task"] = {
            "state": "completed",
            "summary": f'Done with {{"clientSecret": "{secret}"}}',
        }
        result = self._capture()
        self.assertNotIn(secret, json.dumps(result))

    def test_slow_headers_chunked_eof_and_late_eof_enforce_wall_clock_deadline(self) -> None:
        class _LateEofResponse:
            fp = None

            def read1(self, _n: int) -> bytes:
                time.sleep(0.08)
                return b""

        with self.assertRaises(TimeoutError):
            koto_driver._read_bounded_with_deadline(_LateEofResponse(), time.monotonic() + 0.03, 1024)

        def _run_raw_server(chunks: list[tuple[float, bytes]]) -> tuple[int, threading.Thread]:
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("127.0.0.1", 0))
            port = srv.getsockname()[1]
            srv.listen(1)

            def _serve() -> None:
                try:
                    srv.settimeout(2.0)
                    conn, _ = srv.accept()
                    with conn:
                        conn.settimeout(1.0)
                        try:
                            conn.recv(4096)
                        except OSError:
                            pass
                        for delay, data in chunks:
                            time.sleep(delay)
                            try:
                                conn.sendall(data)
                            except OSError:
                                break
                finally:
                    srv.close()

            t = threading.Thread(target=_serve, daemon=True)
            t.start()
            return port, t

        # 1. Slow trickled headers exceeding 0.10s total budget.
        port, t = _run_raw_server([
            (0.03, b"HTTP/1.1 200 OK\r\n"),
            (0.03, b"X-A: 1\r\n"),
            (0.03, b"X-B: 2\r\n"),
            (0.05, b"X-C: 3\r\n"),
            (0.05, b"Content-Length: 2\r\n\r\n{}"),
        ])
        started = time.monotonic()
        with self.assertRaises(TimeoutError):
            koto_driver._http_json("GET", f"http://127.0.0.1:{port}/api/health", timeout=0.10)
        self.assertLess(time.monotonic() - started, 0.35)
        t.join(timeout=2)

        # 2. Slow chunked response with late EOF exceeding 0.10s total budget.
        port2, t2 = _run_raw_server([
            (0.01, b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"),
            (0.04, b"1\r\n{\r\n"),
            (0.04, b"1\r\n}\r\n"),
            (0.08, b"0\r\n\r\n"),
        ])
        started2 = time.monotonic()
        with self.assertRaises(TimeoutError):
            koto_driver._http_json("GET", f"http://127.0.0.1:{port2}/api/health", timeout=0.10)
        self.assertLess(time.monotonic() - started2, 0.35)
        t2.join(timeout=2)

    def test_localhost_resolving_to_non_loopback_is_rejected_before_connect(self) -> None:
        fake_addrinfo = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 8790))]
        with patch.object(koto_driver.socket, "getaddrinfo", return_value=fake_addrinfo), \
                patch.object(koto_driver.socket, "socket", side_effect=AssertionError("must not open socket")):
            with self.assertRaisesRegex(ValueError, "non-loopback"):
                koto_driver._http_json("GET", "http://localhost:8790/api/health", timeout=1.0)

    def test_koto_and_skydive_share_default_desktop_lock_and_report_server_type(self) -> None:
        from hflow import desktop_e2e, skydive_driver

        self.assertEqual(koto_driver.DEFAULT_LOCK_PATH, skydive_driver.DEFAULT_LOCK_PATH)
        self.assertEqual(koto_driver.DEFAULT_LOCK_PATH, desktop_e2e.DEFAULT_DESKTOP_LOCK_PATH)
        with skydive_driver.start_report_server("r1", ["c1"], self.root / "sky-srv") as srv:
            self.assertIsInstance(srv, skydive_driver.ReportServer)
            self.assertEqual(srv.report_path.name, skydive_driver.REPORT_FILENAME)

    def test_terminal_post_waits_past_idless_idle_and_stale_terminal_and_task_running(self) -> None:
        for scenario in ("idless_idle", "stale_terminal", "done_but_running", "idless_confirm_obj"):
            with self.subTest(scenario=scenario):
                task_started = threading.Event()
                polls = [0]

                def task(_request: _Request, mode: str = scenario) -> dict[str, Any]:
                    task_started.set()
                    if mode == "done_but_running":
                        return {"state": "accepted", "taskId": "task-r3"}
                    if mode == "idless_confirm_obj":
                        return {"state": "accepted", "taskId": "task-r3-obj"}
                    return {"state": "completed", "taskId": "task-r3", "summary": "Claimed done"}

                def status(_request: _Request, mode: str = scenario) -> dict[str, Any]:
                    if not task_started.is_set():
                        if mode == "stale_terminal":
                            return {"state": "done", "lastSummary": "old"}
                        return {"state": "idle"}
                    polls[0] += 1
                    if polls[0] == 1:
                        if mode == "idless_idle":
                            return {"state": "idle"}
                        if mode == "stale_terminal":
                            return {"state": "done", "lastSummary": "old"}
                        if mode == "done_but_running":
                            return {"state": "done", "taskId": "task-r3", "taskRunning": True}
                        return {"state": "working", "pendingConfirm": {"reason": "delete without id"}}
                    return {"state": "working", "taskId": "task-r3", "pendingConfirm": {"id": "c-r3"}}

                self.service.routes["POST", COMPUTER_USE + "task"] = task
                self.service.routes["GET", COMPUTER_USE + "status"] = status
                result = self._capture(timeout_secs=4)
                self.assertTrue(result["confirm_blocked"], (scenario, result))
                self._assert_report(result, "BLOCKED", "")
                self.assertGreaterEqual(len(self.service.calls(method="POST", endpoint="emergency-stop")), 1)

    def test_inflight_post_last_error_and_idle_success_false_override_structured_pass(self) -> None:
        # 1. Status finishes before POST returns lastError; driver waits for POST so error is not lost.
        release_post = threading.Event()
        polls = [0]

        def slow_error_task(_request: _Request) -> dict[str, Any]:
            release_post.wait(1.0)
            return {"state": "completed", "lastError": "Late POST failure"}

        def status_fast_done(_request: _Request) -> dict[str, Any]:
            polls[0] += 1
            if polls[0] == 1:
                return {"state": "idle"}
            if polls[0] == 2:
                return {"state": "working"}
            release_post.set()
            return {"state": "done", "lastSummary": '{"overall":"PASS","summary":"Premature pass"}'}

        self.service.routes["POST", COMPUTER_USE + "task"] = slow_error_task
        self.service.routes["GET", COMPUTER_USE + "status"] = status_fast_done
        result = self._capture(timeout_secs=4)
        self.assertEqual(result["status"], "fail")
        self.assertEqual(result["report"]["overall"], "FAIL")
        self.assertTrue(any("Late POST failure" in obs for obs in result["report"]["observations"]))

        # 2. Explicit state=idle with success=false and same lastError as initial still fails.
        task_started = threading.Event()
        polls2 = [0]

        def task2(_request: _Request) -> dict[str, Any]:
            task_started.set()
            return {"state": "accepted", "taskId": "task-sfalse"}

        def status2(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle", "lastError": "Persistent error"}
            polls2[0] += 1
            if polls2[0] == 1:
                return {"state": "working", "lastError": "Persistent error"}
            return {
                "state": "idle",
                "success": False,
                "lastError": "Persistent error",
                "lastSummary": '{"overall":"PASS","summary":"Claimed pass"}',
            }

        self.service.routes["POST", COMPUTER_USE + "task"] = task2
        self.service.routes["GET", COMPUTER_USE + "status"] = status2
        result2 = self._capture(timeout_secs=4)
        self.assertEqual(result2["status"], "fail")
        self.assertEqual(result2["report"]["overall"], "FAIL")
        self.assertTrue(any("Persistent error" in obs for obs in result2["report"]["observations"]))

    def test_slow_getaddrinfo_and_422_body_timeout_enforce_end_to_end_deadline(self) -> None:
        # 1. Slow DNS resolution must fail within the request budget.
        def slow_dns(*_args: Any, **_kwargs: Any) -> list[Any]:
            time.sleep(0.12)
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 8790))]

        with patch.object(koto_driver.socket, "getaddrinfo", side_effect=slow_dns):
            started = time.monotonic()
            with self.assertRaises(TimeoutError):
                koto_driver._http_json("GET", "http://localhost:8790/api/health", timeout=0.03)
            self.assertLess(time.monotonic() - started, 0.10)

        # 2. Timeout while reading a 422 body must raise TimeoutError, not _KotoHTTPError.
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        port = srv.getsockname()[1]
        srv.listen(1)

        def _serve_422() -> None:
            try:
                srv.settimeout(2.0)
                conn, _ = srv.accept()
                with conn:
                    conn.settimeout(1.0)
                    try:
                        conn.recv(4096)
                    except OSError:
                        pass
                    conn.sendall(b"HTTP/1.1 422 Unprocessable Entity\r\nContent-Length: 50\r\n\r\n{")
                    time.sleep(0.25)
            except OSError:
                pass
            finally:
                srv.close()

        t = threading.Thread(target=_serve_422, daemon=True)
        t.start()
        with self.assertRaises(TimeoutError):
            koto_driver._http_json("POST", f"http://127.0.0.1:{port}/api/computer-use/task", payload={"text": "x"}, timeout=0.08)
        t.join(timeout=2)

    def test_json_escaped_quoted_confirm_policy_triggers_legacy_retry(self) -> None:
        def task(request: _Request) -> _Response | dict[str, Any]:
            if "confirmPolicy" in request.body:
                return _Response(422, {"error": 'Unknown field "confirmPolicy"'})
            return {"state": "completed", "summary": "Retried JSON-escaped field error"}

        self.service.routes["POST", COMPUTER_USE + "task"] = task
        result = self._capture()
        self._assert_report(result, "PASS", "Retried JSON-escaped field error")
        self.assertEqual(len(self.service.calls(method="POST", endpoint="task")), 2)

    def test_skydive_cg_fallback_preserves_koto_foreground_window_while_koto_ignores_self(self) -> None:
        from hflow import desktop_e2e, skydive_driver

        windows = [
            {"id": 1, "pid": 100, "owner": "Koto", "name": "Koto", "rect": (10.0, 20.0, 600.0, 400.0)},
            {"id": 2, "pid": 200, "owner": "Safari", "name": "Safari", "rect": (1200.0, 20.0, 800.0, 600.0)},
        ]
        # Skydive must keep selecting a foreground Koto window (baseline compatibility).
        self.assertEqual(
            skydive_driver._cg_frontmost_window_rect(frontmost_app=(100, "Koto"), app_windows=windows),
            (10.0, 20.0, 600.0, 400.0),
        )
        # Koto driver ignores its own overlay and selects the target app window.
        self.assertEqual(
            desktop_e2e._cg_frontmost_window_rect(
                frontmost_app=(100, "Koto"),
                app_windows=windows,
                ignored_owners=desktop_e2e._KOTO_IGNORED_DISPLAY_OWNERS,
            ),
            (1200.0, 20.0, 800.0, 600.0),
        )

    def test_different_task_busy_poll_and_active_task_id_idle_do_not_skip_pending_confirm(self) -> None:
        # 1. Busy poll for task-other before POST returns task-new must not poison observed_busy.
        poll_other_seen = threading.Event()
        polls = [0]

        def delayed_task(_request: _Request) -> dict[str, Any]:
            poll_other_seen.wait(1.0)
            return {"state": "accepted", "taskId": "task-new"}

        def status_other(_request: _Request) -> dict[str, Any]:
            polls[0] += 1
            if polls[0] == 1:
                return {"state": "done", "lastSummary": "old"}
            if polls[0] == 2:
                poll_other_seen.set()
                return {"state": "working", "taskId": "task-other"}
            if polls[0] == 3:
                return {"state": "done", "lastSummary": "old"}
            return {"state": "working", "taskId": "task-new", "pendingConfirm": {"id": "c-other-busy"}}

        self.service.routes["POST", COMPUTER_USE + "task"] = delayed_task
        self.service.routes["GET", COMPUTER_USE + "status"] = status_other
        result = self._capture(timeout_secs=4)
        self.assertTrue(result["confirm_blocked"])
        self._assert_report(result, "BLOCKED", "")

        # 2. Matching activeTaskId with idle state must not settle a terminal POST prematurely.
        task_started = threading.Event()
        polls2 = [0]

        def task_terminal(_request: _Request) -> dict[str, Any]:
            task_started.set()
            return {"state": "completed", "taskId": "task-act-idle", "summary": "Claimed done"}

        def status_act_idle(_request: _Request) -> dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle"}
            polls2[0] += 1
            if polls2[0] == 1:
                return {"state": "idle", "activeTaskId": "task-act-idle"}
            return {"state": "working", "activeTaskId": "task-act-idle", "pendingConfirm": {"id": "c-act-idle"}}

        self.service.routes["POST", COMPUTER_USE + "task"] = task_terminal
        self.service.routes["GET", COMPUTER_USE + "status"] = status_act_idle
        result2 = self._capture(timeout_secs=4)
        self.assertTrue(result2["confirm_blocked"])
        self._assert_report(result2, "BLOCKED", "")

    def test_settled_post_pending_confirm_without_id_triggers_emergency_stop(self) -> None:
        self.service.routes["POST", COMPUTER_USE + "task"] = {
            "state": "completed",
            "summary": "Claimed pass",
            "pendingConfirm": {"reason": "Need user approval"},
        }
        result = self._capture(timeout_secs=4)
        self.assertTrue(result["confirm_blocked"])
        self._assert_report(result, "BLOCKED", "")
        self.assertEqual(len(self.service.calls(method="POST", endpoint="emergency-stop")), 1)

    def test_inflight_get_failure_and_timeout_preserve_native_last_error(self) -> None:
        # 1. Terminal GET with success=false and lastError while POST is in flight survives a later idle PASS.
        saw_failure = threading.Event()
        polls = [0]

        def delayed_accept(_request: _Request) -> dict[str, Any]:
            saw_failure.wait(1.0)
            return {"state": "accepted", "taskId": "task-mid"}

        def status_mid(_request: _Request) -> dict[str, Any]:
            polls[0] += 1
            if polls[0] == 1:
                return {"state": "idle"}
            if polls[0] == 2:
                saw_failure.set()
                return {"state": "done", "taskId": "task-mid", "success": False, "lastError": "Midflight failure"}
            return {"state": "idle", "lastSummary": '{"overall":"PASS","summary":"Idle masked pass"}'}

        self.service.routes["POST", COMPUTER_USE + "task"] = delayed_accept
        self.service.routes["GET", COMPUTER_USE + "status"] = status_mid
        result = self._capture(timeout_secs=4)
        self.assertEqual(result["status"], "fail")
        self.assertEqual(result["report"]["overall"], "FAIL")
        self.assertTrue(any("Midflight failure" in obs for obs in result["report"]["observations"]))

        # 2. Timeout after POST returned lastError still preserves that lastError in observations.
        task_started = threading.Event()

        def task_err(_request: _Request) -> dict[str, Any]:
            task_started.set()
            return {"state": "completed", "taskId": "task-to-err", "lastError": "Late POST timeout error"}

        def status_outage(_request: _Request) -> _Response | dict[str, Any]:
            if not task_started.is_set():
                return {"state": "idle"}
            return _Response(503, {"error": "status outage"})

        self.service.routes["POST", COMPUTER_USE + "task"] = task_err
        self.service.routes["GET", COMPUTER_USE + "status"] = status_outage
        result2 = self._capture(timeout_secs=0.25)
        self.assertEqual(result2["status"], "timeout")
        self.assertEqual(result2["report"]["overall"], "FAIL")
        self.assertTrue(any("Late POST timeout error" in obs for obs in result2["report"]["observations"]))

    def test_compound_unknown_confirm_policy_messages_and_arrays_never_retry(self) -> None:
        for body in (
            {"error": "Unknown field confirmPolicy; maxTurns must be >= 1"},
            {"errors": [{"message": "Unknown field confirmPolicy"}, {"message": "maxTurns must be >= 1"}]},
        ):
            with self.subTest(body=body):
                with self.service._lock:
                    self.service._requests.clear()
                self.service.routes["POST", COMPUTER_USE + "task"] = _Response(422, body)
                result = self._capture(max_turns=5)
                self.assertEqual(result["status"], "capture_error")
                self.assertEqual(len(self.service.calls(method="POST", endpoint="task")), 1)


if __name__ == "__main__":
    unittest.main()
