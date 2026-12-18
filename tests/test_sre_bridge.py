"""Offline tests for the AegisFleet SRE webhook bridge."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from queue import Empty, Queue
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.parse import urlunsplit

from hflow.sre_bridge import (
    MAX_PAYLOAD_BYTES,
    MAX_SUMMARY_CHARS,
    SreAlertResult,
    SreReporter,
    build_alert_payload,
    get_default_reporter,
    resolve_sre_token,
    sanitize_summary,
)


TOKEN_ENV = "TEST_HFLOW_SRE_SECRET"
TOKEN = "webhook-test-secret-4f325e"


class TokenTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "token"
        self.config = {"token_env": TOKEN_ENV, "token_file": str(self.path)}

    def write_token_file(self, contents):
        self.path.write_text(contents, encoding="utf-8")
        self.path.chmod(0o600)

    def test_environment_precedes_file_and_blank_falls_back(self):
        self.write_token_file(" file-token \n")
        with patch.dict(os.environ, {TOKEN_ENV: "  process-token  "}):
            self.assertEqual(resolve_sre_token(self.config), "process-token")
            self.assertEqual(resolve_sre_token(self.config, env={TOKEN_ENV: " supplied-token "}), "supplied-token")
            self.assertEqual(resolve_sre_token(self.config, env={TOKEN_ENV: " \t "}), "file-token")
            self.assertEqual(resolve_sre_token(self.config, env={}), "file-token")

    def test_expands_home_and_prefers_matching_key_in_env_file(self):
        config = {**self.config, "token_file": "~/token"}
        home = str(self.path.parent)
        for quote in ('"', "'"):
            with self.subTest(quote=quote), patch.dict(os.environ, {"HOME": home, "USERPROFILE": home}):
                self.write_token_file(f"# comment\nOTHER=not-the-token\n{TOKEN_ENV}={quote}file-token={quote}\n")
                self.assertEqual(resolve_sre_token(config, env={}), "file-token=")

    @unittest.skipUnless(os.name == "posix", "requires POSIX file modes")
    def test_rejects_all_group_and_other_permissions(self):
        self.write_token_file("private-token")
        for mode in (0o644, 0o620, 0o601):
            with self.subTest(mode=oct(mode)):
                self.path.chmod(mode)
                self.assertEqual(resolve_sre_token(self.config, env={}), "")

    def test_rejects_missing_nonregular_and_non_utf8_files(self):
        self.assertEqual(resolve_sre_token(self.config, env={}), "")
        self.path.mkdir()
        self.assertEqual(resolve_sre_token(self.config, env={}), "")
        self.path.rmdir()
        self.path.write_bytes(b"\xff")
        self.path.chmod(0o600)
        self.assertEqual(resolve_sre_token(self.config, env={}), "")


class PayloadTests(unittest.TestCase):
    def test_summary_normalizes_redacts_and_truncates(self):
        userinfo = "private-user:private-pass"
        url = urlunsplit(("https", f"{userinfo}@example.test", "/api", "", ""))
        text = (
            "  transport\t failed\n Bearer bearer-value sk-keyvalue123 ghp_githubvalor456 "
            "token=query-value password=pass-value password=\"private phrase\" "
            f"{url}  "
        )
        summary = sanitize_summary(text)
        self.assertTrue(summary.startswith("transport failed "))
        self.assertIn("example.test/api", summary)
        for secret in (
            "bearer-value", "sk-keyvalue123", "ghp_githubvalor456", "query-value",
            "pass-value", "private phrase", "private-user", "private-pass",
        ):
            with self.subTest(secret=secret):
                self.assertNotIn(secret, summary)
        self.assertEqual(sanitize_summary("a" * 400), "a" * MAX_SUMMARY_CHARS)
        self.assertEqual(sanitize_summary("  abc  def  ", max_chars=5), "abc d")
        self.assertNotIn("keyvalue", sanitize_summary("sk-keyvalue123", max_chars=12))

    def test_payload_matches_webhook_schema(self):
        payload = build_alert_payload(
            host_alias=" worker-a ",
            symptom_class="compute.remote_env_error",
            status="resolved",
            severity="info",
            summary="  remote transport\n restored  ",
            event_id="hf-sre-123456789abc",
            node_map={"worker-a": "edge-a"},
            labels={"slot": 2, " repo ": " owner/project ", " ": "ignore"},
            metrics={
                "attempts": 3, "elapsed": 1.25, "ready": True, "text": "3", "empty": None,
                "nan": float("nan"), "infinite": float("inf"),
            },
        )
        self.assertEqual(payload["source"], "herdr-flow")
        self.assertEqual(payload["status"], "resolved")
        self.assertEqual(payload["severity"], "info")
        self.assertEqual(payload["plane"], "host")
        self.assertEqual(payload["target_ref"], "host:edge-a")
        self.assertEqual(payload["host_name"], "edge-a")
        self.assertEqual(payload["symptom_class"], "compute.remote_env_error")
        self.assertEqual(payload["raw_summary"], "remote transport restored")
        observed = payload["observed_at"]
        self.assertTrue(observed.endswith("Z"))
        self.assertEqual(datetime.fromisoformat(observed[:-1] + "+00:00").tzinfo, timezone.utc)
        self.assertEqual(payload["labels"], {
            "producer": "herdr-flow",
            "node_alias": "worker-a",
            "event_id": "hf-sre-123456789abc",
            "slot": "2",
            "repo": "owner/project",
        })
        self.assertEqual(payload["metrics"], {"attempts": 3, "elapsed": 1.25})

    def test_payload_rejects_unsupported_status_and_severity(self):
        for fields in ({"status": "up"}, {"severity": "unknown"}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                build_alert_payload(host_alias="worker-a", symptom_class="compute.webhook_test", **fields)

    def test_payload_trims_summary_to_fit_json_byte_limit(self):
        summary = '"\\' * (MAX_SUMMARY_CHARS // 2)
        padding = "a" * 7800
        payload = build_alert_payload(
            host_alias="worker-a",
            symptom_class="compute.remote_env_error",
            summary=summary,
            labels={"padding": padding},
        )
        self.assertEqual(payload["labels"]["padding"], padding)
        self.assertLess(len(payload["raw_summary"]), MAX_SUMMARY_CHARS)
        self.assertTrue(summary.startswith(payload["raw_summary"]))
        encoded = json.dumps(payload).encode("utf-8")
        self.assertLessEqual(len(encoded), MAX_PAYLOAD_BYTES)

    def test_oversized_label_keeps_alert_schema_within_byte_limit(self):
        payload = build_alert_payload(
            host_alias="worker-a",
            symptom_class="compute.remote_env_error",
            event_id="hf-sre-123456789abc",
            labels={"oversized": "a" * MAX_PAYLOAD_BYTES},
        )
        self.assertEqual(payload["host_name"], "worker-a")
        self.assertEqual(payload["labels"]["producer"], "herdr-flow")
        self.assertEqual(payload["labels"]["event_id"], "hf-sre-123456789abc")
        encoded = json.dumps(payload).encode("utf-8")
        self.assertLessEqual(len(encoded), MAX_PAYLOAD_BYTES)


class WebhookHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.record_response(body)

    def do_GET(self):
        self.record_response(b"")

    def record_response(self, body):
        try:
            status, response_body, release = self.server.responses.get_nowait()
        except Empty:
            status, response_body, release = 202, b"", None
        self.server.requests.put((self.path, dict(self.headers), body))
        if release is not None:
            release.wait(5)
        try:
            self.send_response(status)
            if status == 302:
                self.send_header("Location", "/redirect-target")
            self.end_headers()
            if response_body:
                self.wfile.write(response_body)
        except OSError:
            pass

    def log_message(self, format, *args):
        pass


class ReporterTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {"no_proxy": "127.0.0.1"})
        env.start()
        self.addCleanup(env.stop)
        for key in ("HFLOW_SRE_WEBHOOK_URL", "HFLOW_SRE_TOKEN_ENV", "HFLOW_SRE_TOKEN_FILE"):
            os.environ.pop(key, None)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), WebhookHandler)
        self.server.requests = Queue()
        self.server.responses = Queue()
        self.addCleanup(self.server.server_close)
        worker = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True,
        )
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(self.server.shutdown)
        address, port = self.server.server_address
        self.url = f"http://{address}:{port}/webhooks/alert"

    def make_reporter(self, *, env=None, **config):
        return SreReporter(
            {
                "url": self.url,
                "enabled": True,
                "token_env": TOKEN_ENV,
                "node_map": {"worker-a": "edge-a"},
                **config,
            },
            env={TOKEN_ENV: TOKEN} if env is None else env,
        )

    def take_alert(self):
        path, headers, body = self.server.requests.get(timeout=2)
        self.assertEqual(path, "/webhooks/alert")
        self.assertEqual(headers["Authorization"], f"Bearer {TOKEN}")
        self.assertEqual(headers["Content-Type"], "application/json")
        self.assertLessEqual(len(body), MAX_PAYLOAD_BYTES)
        self.assertNotIn(TOKEN.encode("utf-8"), body)
        return json.loads(body)

    def test_disabled_or_missing_token_does_not_send(self):
        attempts = (
            (self.make_reporter(enabled=False).report_circuit_opened("worker-a", "error"), "disabled"),
            (self.make_reporter(url="").send_test_alert(), "disabled"),
            (self.make_reporter(env={}).send_test_alert(), "missing_token"),
        )
        for result, reason in attempts:
            with self.subTest(reason=reason):
                self.assertEqual(result, SreAlertResult(ok=False, skipped=True, reason=reason))
        self.assertTrue(self.server.requests.empty())

    def test_circuit_open_deduplicates_until_matching_recovery(self):
        reporter = self.make_reporter()
        self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")
        opened = reporter.report_circuit_opened(
            "worker-a", f"SSH failed with {TOKEN}", repo_slug=f"owner/{TOKEN}", slot=2,
        )
        self.assertTrue(opened.ok)
        self.assertEqual(opened.status_code, 202)
        self.assertRegex(opened.event_id, r"^hf-sre-[0-9a-f]{12}$")
        first = self.take_alert()
        self.assertEqual(first["status"], "firing")
        self.assertEqual(first["severity"], "warning")
        self.assertEqual(first["symptom_class"], "compute.remote_env_error")
        self.assertEqual(first["target_ref"], "host:edge-a")
        self.assertEqual(first["labels"]["event_id"], opened.event_id)
        duplicate = reporter.report_circuit_opened(" worker-a ", "still failing", slot=3)
        self.assertEqual(
            duplicate, SreAlertResult(ok=True, skipped=True, event_id=opened.event_id, reason="already_open"),
        )
        self.assertEqual(reporter.report_circuit_recovered("other-worker").reason, "not_open")
        self.assertTrue(self.server.requests.empty())
        recovered = reporter.report_circuit_recovered("worker-a", repo_slug="owner/project", slot=2)
        self.assertTrue(recovered.ok)
        self.assertEqual(recovered.event_id, opened.event_id)
        second = self.take_alert()
        self.assertEqual(second["status"], "resolved")
        self.assertEqual(second["severity"], "info")
        self.assertEqual(second["symptom_class"], first["symptom_class"])
        self.assertEqual(second["labels"]["event_id"], opened.event_id)
        self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")
        reopened = reporter.report_circuit_opened("worker-a", "new outage")
        self.assertTrue(reopened.ok)
        self.assertNotEqual(reopened.event_id, opened.event_id)
        self.assertEqual(self.take_alert()["labels"]["event_id"], reopened.event_id)
        self.assertEqual(reporter.stats(), {"sent": 3, "failed": 0, "suppressed": 1})

    def test_concurrent_callers_only_send_one_open_edge(self):
        reporter = self.make_reporter()
        start = threading.Barrier(5, timeout=5)

        def open_edge():
            start.wait()
            return reporter.report_circuit_opened("worker-a", "SSH failed")

        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = [pool.submit(open_edge) for _ in range(5)]
            results = [future.result(timeout=5) for future in futures]
        self.assertTrue(all(result.ok for result in results))
        self.assertEqual(sum(result.skipped for result in results), 4)
        event_id = self.take_alert()["labels"]["event_id"]
        self.assertEqual({result.event_id for result in results}, {event_id})
        self.assertTrue(self.server.requests.empty())
        self.assertEqual(reporter.stats(), {"sent": 1, "failed": 0, "suppressed": 4})

    def test_http_failures_are_safe_and_a_later_open_can_retry(self):
        reporter = self.make_reporter()
        for code in (401, 500):
            with self.subTest(code=code):
                self.server.responses.put((code, f"request failed with {TOKEN}".encode("utf-8"), None))
                failure = reporter.report_circuit_opened("worker-a", "SSH failed")
                self.assertFalse(failure.ok)
                self.assertFalse(failure.skipped)
                self.assertEqual(failure.status_code, code)
                self.assertNotIn(TOKEN, failure.error)
                self.assertEqual(self.take_alert()["status"], "firing")
                self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")
        retry = reporter.report_circuit_opened("worker-a", "SSH failed")
        self.assertTrue(retry.ok)
        self.assertEqual(self.take_alert()["labels"]["event_id"], retry.event_id)
        self.assertEqual(reporter.stats(), {"sent": 1, "failed": 2, "suppressed": 0})

    def test_slow_circuit_does_not_hold_other_circuits(self):
        reporter = self.make_reporter(timeout_secs=5)
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(reporter.report_circuit_opened, "worker-a", "SSH failed")
            try:
                self.assertEqual(self.take_alert()["host_name"], "edge-a")
                second = pool.submit(reporter.report_circuit_opened, "worker-b", "SSH failed")
                self.assertTrue(second.result(timeout=2).ok)
                self.assertFalse(first.done())
                self.assertEqual(self.take_alert()["host_name"], "worker-b")
            finally:
                release.set()
            self.assertTrue(first.result(timeout=2).ok)

    def test_failed_recovery_clears_the_local_open_edge(self):
        reporter = self.make_reporter()
        first = reporter.report_circuit_opened("worker-a", "SSH failed")
        self.assertTrue(first.ok)
        self.take_alert()
        self.server.responses.put((500, b"", None))
        recovery = reporter.report_circuit_recovered("worker-a")
        self.assertFalse(recovery.ok)
        resolved = self.take_alert()
        self.assertEqual(resolved["status"], "resolved")
        self.assertEqual(resolved["labels"]["event_id"], first.event_id)
        self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")
        reopened = reporter.report_circuit_opened("worker-a", "SSH failed again")
        self.assertTrue(reopened.ok)
        self.assertNotEqual(self.take_alert()["labels"]["event_id"], first.event_id)
        self.assertEqual(reporter.stats(), {"sent": 2, "failed": 1, "suppressed": 0})

    def test_http_timeout_returns_while_response_is_held(self):
        reporter = self.make_reporter(timeout_secs=1)
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        try:
            result = reporter.send_test_alert()
            self.assertFalse(result.ok)
            self.assertFalse(result.skipped)
            self.assertEqual(result.status_code, 0)
            self.assertEqual(reporter.stats(), {"sent": 0, "failed": 1, "suppressed": 0})
            self.assertEqual(self.take_alert()["symptom_class"], "compute.webhook_test")
        finally:
            release.set()

    def test_redirect_does_not_forward_the_bearer_header(self):
        reporter = self.make_reporter()
        self.server.responses.put((302, b"", None))
        result = reporter.send_test_alert()
        self.assertFalse(result.ok)
        self.assertEqual(result.status_code, 302)
        self.take_alert()
        self.assertTrue(self.server.requests.empty())

    def test_transport_error_does_not_expose_exception_text(self):
        def transport_failure(request, *, timeout):
            raise OSError(f"transport failed while sending {request.get_header('Authorization')}")

        reporter = SreReporter(
            {"enabled": True, "url": self.url, "token_env": TOKEN_ENV},
            opener=transport_failure,
            env={TOKEN_ENV: TOKEN},
        )
        result = reporter.send_test_alert()
        self.assertFalse(result.ok)
        self.assertNotIn(TOKEN, result.error)
        self.assertEqual(reporter.stats(), {"sent": 0, "failed": 1, "suppressed": 0})
        self.assertTrue(self.server.requests.empty())

    def test_doctor_sends_only_unhealthy_rows_with_actionable_issues(self):
        rows = [
            {"host_alias": "ready", "ready": True, "issues": ["offline"]},
            {"host_alias": "busy", "ready": False, "issues": ["slots_full"]},
            {"host_alias": "empty", "ready": False, "issues": []},
            {"host_alias": "worker-a", "ready": False, "issues": ["slots_full", "offline"]},
            {"host_alias": "worker-b", "ready": False, "issues": ["insufficient_memory", "missing_capabilities"]},
        ]
        reporter = self.make_reporter(notify_on_doctor=False)
        self.assertEqual(reporter.report_doctor_issues(rows), [])
        self.assertTrue(self.server.requests.empty())
        results = reporter.report_doctor_issues(rows, force=True)
        self.assertEqual(len(results), 2)
        self.assertTrue(all(result.ok for result in results))
        first, second = self.take_alert(), self.take_alert()
        for payload in (first, second):
            self.assertEqual(payload["symptom_class"], "compute.doctor_unhealthy")
            self.assertEqual(payload["status"], "firing")
            self.assertEqual(payload["severity"], "warning")
            self.assertEqual(payload["metrics"]["issue_count"], len(payload["labels"]["issues"].split(",")))
        self.assertEqual(first["host_name"], "edge-a")
        self.assertIn("offline", first["labels"]["issues"].split(","))
        self.assertEqual(second["labels"]["issues"], "insufficient_memory,missing_capabilities")
        self.assertTrue(self.server.requests.empty())
        enabled = self.make_reporter(notify_on_doctor=True)
        self.assertTrue(enabled.report_doctor_issues(rows[-1:])[0].ok)
        self.assertEqual(self.take_alert()["host_name"], "worker-b")

    def test_connectivity_alert_is_resolved_info_and_ignores_open_state(self):
        reporter = self.make_reporter()
        opened = reporter.report_circuit_opened("worker-a", "SSH failed")
        self.assertTrue(opened.ok)
        self.take_alert()
        for _ in range(2):
            result = reporter.send_test_alert(host_alias="worker-a")
            self.assertTrue(result.ok)
            self.assertFalse(result.skipped)
            payload = self.take_alert()
            self.assertEqual(payload["host_name"], "edge-a")
            self.assertEqual(payload["status"], "resolved")
            self.assertEqual(payload["severity"], "info")
            self.assertEqual(payload["symptom_class"], "compute.webhook_test")
            self.assertEqual(payload["raw_summary"], "herdr-flow SRE webhook connectivity test")
        recovered = reporter.report_circuit_recovered("worker-a")
        self.assertEqual(recovered.event_id, opened.event_id)
        self.assertEqual(self.take_alert()["status"], "resolved")

    def test_default_reporter_is_one_instance(self):
        self.assertIsInstance(get_default_reporter(), SreReporter)
        self.assertIs(get_default_reporter(), get_default_reporter())


if __name__ == "__main__":
    unittest.main()
