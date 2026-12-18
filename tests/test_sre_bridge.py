"""Offline tests for the AegisFleet SRE webhook bridge."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import errno
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from queue import Empty, Queue
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlunsplit

from hflow.sre_bridge import (
    DEFAULT_MAX_QUEUE_SIZE,
    MAX_PAYLOAD_BYTES,
    MAX_SUMMARY_CHARS,
    SreAlertResult,
    SreReporter,
    build_alert_payload,
    get_default_reporter,
    map_sre_target,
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

    def test_rejects_extended_acl_xattr_and_allows_benign_or_unsupported_xattrs(self):
        self.write_token_file("private-token")
        for attrs in (["com.apple.system.Security"], [b"com.apple.system.Security"]):
            with self.subTest(attrs=attrs), patch.object(os, "listxattr", return_value=attrs, create=True):
                self.assertEqual(resolve_sre_token(self.config, env={}), "")

        with patch.object(os, "listxattr", return_value=["user.other"], create=True):
            self.assertEqual(resolve_sre_token(self.config, env={}), "private-token")

        unsupported = [
            code
            for name in ("ENOTSUP", "EOPNOTSUPP", "ENOSYS", "ENODATA")
            if (code := getattr(errno, name, None)) is not None
        ]
        for code in unsupported:
            with self.subTest(errno=code), patch.object(
                os, "listxattr", side_effect=OSError(code, "unsupported"), create=True,
            ):
                self.assertEqual(resolve_sre_token(self.config, env={}), "private-token")

        with patch.object(os, "listxattr", side_effect=OSError(errno.EACCES, "denied"), create=True):
            self.assertEqual(resolve_sre_token(self.config, env={}), "")

    @unittest.skipUnless(sys.platform == "darwin", "requires macOS extended ACL support")
    def test_rejects_real_macos_extended_acl_on_mode_0600_file(self):
        self.write_token_file("private-token")
        self.assertEqual(resolve_sre_token(self.config, env={}), "private-token")
        add_acl = subprocess.run(
            ["chmod", "+a", "everyone allow read", str(self.path)],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=False,
        )
        if add_acl.returncode != 0:
            self.skipTest(f"temp filesystem does not support chmod +a ACLs: {add_acl.stderr.strip()}")
        try:
            self.assertEqual(os.stat(self.path).st_mode & 0o777, 0o600)
            self.assertEqual(resolve_sre_token(self.config, env={}), "")
        finally:
            subprocess.run(
                ["chmod", "-N", str(self.path)],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                check=False,
            )
        self.assertEqual(resolve_sre_token(self.config, env={}), "private-token")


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
        self.assertEqual(payload["target_ref"], "edge-a")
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

    def test_map_sre_target_handles_plain_and_scoped_aegisfleet_refs(self):
        self.assertEqual(map_sre_target("worker-a"), ("worker-a", "worker-a"))
        self.assertEqual(map_sre_target("worker-a", {"worker-a": "edge-a"}), ("edge-a", "edge-a"))
        self.assertEqual(map_sre_target(" worker-a ", {"worker-a": " edge-a "}), ("edge-a", "edge-a"))
        self.assertEqual(
            map_sre_target("u1", {"u1": "host:host/tailscale-linux-nodes/linux-node-ubuntu1"}),
            ("linux-node-ubuntu1", "host:host/tailscale-linux-nodes/linux-node-ubuntu1"),
        )
        self.assertEqual(
            map_sre_target("gpu1", {"gpu1": "host:host/prod/gpu-4090"}),
            ("gpu-4090", "host:host/prod/gpu-4090"),
        )
        self.assertEqual(map_sre_target(""), ("unknown", "unknown"))
        self.assertEqual(map_sre_target("   "), ("unknown", "unknown"))
        malformed_refs = (
            "host:gpu-4090",
            "host:win-gpu-node-4090",
            "host:host/gpu-4090",
            "host:a/b/c/d",
            "host:",
            "host:///",
            "host:host//a",
            "host:host/../a",
            "host:host/./a",
            "host:host/scope/a:b",
            "host: host/scope/a",
            "other:a/b/c",
            "a/b",
        )
        for bad_ref in malformed_refs:
            with self.subTest(bad_ref=bad_ref):
                self.assertEqual(map_sre_target("u1", {"u1": bad_ref}), ("u1", "u1"))

    def test_payload_preserves_full_scoped_target_ref_and_tail_host_name(self):
        target = "host:host/tailscale-linux-nodes/linux-node-ubuntu1"
        payload = build_alert_payload(
            host_alias="u1",
            symptom_class="compute.remote_env_error",
            node_map={"u1": target},
        )
        self.assertEqual(payload["host_name"], "linux-node-ubuntu1")
        self.assertEqual(payload["target_ref"], target)
        self.assertEqual(payload["labels"]["node_alias"], "u1")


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
        self.assertEqual(first["target_ref"], "edge-a")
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
        self.assertEqual(first["labels"]["issues"], "offline")
        self.assertEqual(first["metrics"]["issue_count"], 1)
        self.assertNotIn("slots_full", first["raw_summary"])
        self.assertNotIn("slots_full", first["labels"]["issues"])
        self.assertEqual(second["labels"]["issues"], "insufficient_memory,missing_capabilities")
        self.assertTrue(self.server.requests.empty())
        enabled = self.make_reporter(notify_on_doctor=True)
        self.assertTrue(enabled.report_doctor_issues(rows[-1:])[0].ok)
        self.assertEqual(self.take_alert()["host_name"], "worker-b")

    def test_doctor_strips_repeated_slots_full_from_mixed_issues(self):
        rows = [
            {
                "host_alias": "worker-a",
                "ready": False,
                "issues": ["slots_full", "insufficient_memory", "slots_full", "insufficient_disk"],
            },
        ]
        reporter = self.make_reporter(notify_on_doctor=True)
        results = reporter.report_doctor_issues(rows)
        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].ok)
        payload = self.take_alert()
        self.assertEqual(payload["labels"]["issues"], "insufficient_memory,insufficient_disk")
        self.assertEqual(payload["metrics"]["issue_count"], 2)
        self.assertNotIn("slots_full", payload["raw_summary"])
        self.assertNotIn("slots_full", payload["labels"]["issues"])
        self.assertTrue(self.server.requests.empty())

    def test_reporter_preserves_full_scoped_target_ref_and_redacts_token(self):
        scoped_target = "host:host/tailscale-linux-nodes/linux-node-ubuntu1"
        reporter = self.make_reporter(
            node_map={
                "u1": scoped_target,
                "secret-host": f"host:host/scope/node-{TOKEN}",
            },
        )
        opened = reporter.report_circuit_opened("u1", "SSH failed")
        self.assertTrue(opened.ok)
        payload = self.take_alert()
        self.assertEqual(payload["host_name"], "linux-node-ubuntu1")
        self.assertEqual(payload["target_ref"], scoped_target)

        leaked_target = reporter.report_circuit_opened("secret-host", "SSH failed")
        self.assertTrue(leaked_target.ok)
        redacted = self.take_alert()
        self.assertEqual(redacted["host_name"], "node-[REDACTED]")
        self.assertEqual(redacted["target_ref"], "host:host/scope/node-[REDACTED]")

    def test_sync_only_reporter_does_not_spawn_worker_thread(self):
        reporter = self.make_reporter()
        self.assertEqual(reporter._max_queue_size, DEFAULT_MAX_QUEUE_SIZE)
        self.assertTrue(reporter.report_circuit_opened("worker-a", "SSH failed").ok)
        self.take_alert()
        self.assertTrue(reporter.report_circuit_recovered("worker-a").ok)
        self.take_alert()
        self.assertIsNone(reporter._worker_thread)
        self.assertTrue(reporter.flush(timeout=0.0))

    def test_async_dispatch_is_non_blocking_and_flushes_on_completion(self):
        reporter = self.make_reporter(timeout_secs=5)
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        try:
            start = time.monotonic()
            result = reporter.report_circuit_opened("worker-a", "SSH failed", async_send=True)
            elapsed = time.monotonic() - start
            self.assertLess(elapsed, 0.2)
            self.assertTrue(result.ok)
            self.assertFalse(result.skipped)
            self.assertEqual(result.status_code, 0)
            self.assertEqual(result.reason, "queued")
            self.assertRegex(result.event_id, r"^hf-sre-[0-9a-f]{12}$")

            alert = self.take_alert()
            self.assertEqual(alert["status"], "firing")
            self.assertEqual(alert["labels"]["event_id"], result.event_id)
            self.assertFalse(reporter.flush(timeout=0.05))
        finally:
            release.set()
        self.assertTrue(reporter.flush(timeout=2.0))
        self.assertEqual(reporter.stats(), {"sent": 1, "failed": 0, "suppressed": 0})

    def test_async_preserves_strict_order_firing_resolved_firing(self):
        reporter = self.make_reporter(timeout_secs=5)
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        try:
            r1 = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
            r2 = reporter.report_circuit_recovered("worker-a", async_send=True)
            r3 = reporter.report_circuit_opened("worker-a", "outage 2", async_send=True)

            self.assertTrue(r1.ok and not r1.skipped and r1.reason == "queued")
            self.assertTrue(r2.ok and not r2.skipped and r2.reason == "queued")
            self.assertTrue(r3.ok and not r3.skipped and r3.reason == "queued")
            self.assertEqual(r2.event_id, r1.event_id)
            self.assertNotEqual(r3.event_id, r1.event_id)

            first = self.take_alert()
            self.assertTrue(self.server.requests.empty())
        finally:
            release.set()

        self.assertTrue(reporter.flush(timeout=3.0))
        second = self.take_alert()
        third = self.take_alert()
        self.assertTrue(self.server.requests.empty())
        self.assertEqual(
            [
                (first["status"], first["labels"]["event_id"]),
                (second["status"], second["labels"]["event_id"]),
                (third["status"], third["labels"]["event_id"]),
            ],
            [
                ("firing", r1.event_id),
                ("resolved", r1.event_id),
                ("firing", r3.event_id),
            ],
        )
        self.assertEqual(reporter.stats(), {"sent": 3, "failed": 0, "suppressed": 0})

    def test_async_duplicate_open_is_suppressed_with_same_event_id(self):
        reporter = self.make_reporter(timeout_secs=5)
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        try:
            first = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
            duplicate = reporter.report_circuit_opened(" worker-a ", "still failing", async_send=True)
            self.assertEqual(
                duplicate,
                SreAlertResult(ok=True, skipped=True, event_id=first.event_id, reason="already_open"),
            )
            self.take_alert()
        finally:
            release.set()
        self.assertTrue(reporter.flush(timeout=2.0))
        self.assertTrue(self.server.requests.empty())
        self.assertEqual(reporter.stats(), {"sent": 1, "failed": 0, "suppressed": 1})

    def test_async_http_failure_rolls_back_only_matching_event_id(self):
        # Case 1: failed firing alert clears open edge so a later open can retry.
        reporter = self.make_reporter()
        self.server.responses.put((500, b"", None))
        failed = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
        self.assertTrue(failed.ok and failed.reason == "queued")
        self.assertTrue(reporter.flush(timeout=2.0))
        self.assertEqual(self.take_alert()["labels"]["event_id"], failed.event_id)
        self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")
        retry = reporter.report_circuit_opened("worker-a", "retry", async_send=True)
        self.assertTrue(retry.ok and retry.reason == "queued")
        self.assertNotEqual(retry.event_id, failed.event_id)
        self.assertTrue(reporter.flush(timeout=2.0))
        self.assertEqual(self.take_alert()["labels"]["event_id"], retry.event_id)
        self.assertEqual(reporter.stats(), {"sent": 1, "failed": 1, "suppressed": 0})

        # Case 2: failed E1 must NOT clobber newer E2 after recover + reopen while E1 was in flight.
        reporter2 = self.make_reporter(timeout_secs=5)
        release = threading.Event()
        self.server.responses.put((500, b"", release))
        try:
            e1 = reporter2.report_circuit_opened("worker-a", "outage 1", async_send=True)
            first = self.take_alert()
            self.assertEqual(first["labels"]["event_id"], e1.event_id)
            rec = reporter2.report_circuit_recovered("worker-a", async_send=True)
            e2 = reporter2.report_circuit_opened("worker-a", "outage 2", async_send=True)
            self.assertEqual(rec.event_id, e1.event_id)
            self.assertNotEqual(e2.event_id, e1.event_id)
        finally:
            release.set()
        self.assertTrue(reporter2.flush(timeout=3.0))
        second = self.take_alert()
        third = self.take_alert()
        self.assertEqual((second["status"], second["labels"]["event_id"]), ("resolved", e1.event_id))
        self.assertEqual((third["status"], third["labels"]["event_id"]), ("firing", e2.event_id))

        dup = reporter2.report_circuit_opened("worker-a", "still down")
        self.assertEqual(dup, SreAlertResult(ok=True, skipped=True, event_id=e2.event_id, reason="already_open"))
        rec2 = reporter2.report_circuit_recovered("worker-a")
        self.assertTrue(rec2.ok)
        self.assertEqual(rec2.event_id, e2.event_id)
        fourth = self.take_alert()
        self.assertEqual((fourth["status"], fourth["labels"]["event_id"]), ("resolved", e2.event_id))
        self.assertEqual(reporter2.stats(), {"sent": 3, "failed": 1, "suppressed": 1})

    def test_async_bounded_queue_rejects_overflow_without_sticking_open_state(self):
        reporter = SreReporter(
            {
                "url": self.url,
                "enabled": True,
                "token_env": TOKEN_ENV,
                "timeout_secs": 5,
            },
            env={TOKEN_ENV: TOKEN},
            max_queue_size=2,
        )
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        try:
            r1 = reporter.report_circuit_opened("worker-1", "err 1", async_send=True)
            self.assertTrue(r1.ok and r1.reason == "queued")
            # Wait until worker pops worker-1 and blocks in HTTP handler.
            self.assertEqual(self.take_alert()["host_name"], "worker-1")

            r2 = reporter.report_circuit_opened("worker-2", "err 2", async_send=True)
            r3 = reporter.report_circuit_opened("worker-3", "err 3", async_send=True)
            r4 = reporter.report_circuit_opened("worker-4", "err 4", async_send=True)
            self.assertTrue(r2.ok and r2.reason == "queued")
            self.assertTrue(r3.ok and r3.reason == "queued")
            self.assertFalse(r4.ok)
            self.assertFalse(r4.skipped)
            self.assertEqual(r4.reason, "queue_full")
            self.assertEqual(r4.error, "SRE alert queue full")
            self.assertEqual(reporter.report_circuit_recovered("worker-4").reason, "not_open")
        finally:
            release.set()

        self.assertTrue(reporter.flush(timeout=3.0))
        self.assertEqual(
            [self.take_alert()["host_name"], self.take_alert()["host_name"]],
            ["worker-2", "worker-3"],
        )
        retry = reporter.report_circuit_opened("worker-4", "err 4 retry", async_send=True)
        self.assertTrue(retry.ok and retry.reason == "queued")
        self.assertTrue(reporter.flush(timeout=2.0))
        self.assertEqual(self.take_alert()["host_name"], "worker-4")
        self.assertEqual(reporter.stats(), {"sent": 4, "failed": 1, "suppressed": 0})

        # max_queue_size <= 0 clamps to 1, and recovery on queue_full preserves open state for retry.
        clamped = SreReporter(
            {"url": self.url, "enabled": True, "token_env": TOKEN_ENV, "timeout_secs": 5},
            env={TOKEN_ENV: TOKEN},
            max_queue_size=0,
        )
        self.assertEqual(clamped._max_queue_size, 1)
        release2 = threading.Event()
        self.server.responses.put((202, b"", release2))
        try:
            a1 = clamped.report_circuit_opened("worker-a", "err 1", async_send=True)
            self.assertEqual(self.take_alert()["labels"]["event_id"], a1.event_id)
            a2 = clamped.report_circuit_opened("worker-b", "err 2", async_send=True)
            self.assertTrue(a2.ok and a2.reason == "queued")
            overflow_rec = clamped.report_circuit_recovered("worker-a", async_send=True)
            self.assertFalse(overflow_rec.ok)
            self.assertFalse(overflow_rec.skipped)
            self.assertEqual(overflow_rec.event_id, a1.event_id)
            self.assertEqual(overflow_rec.reason, "queue_full")
            dup_open = clamped.report_circuit_opened("worker-a", "still down", async_send=True)
            self.assertEqual(
                dup_open,
                SreAlertResult(ok=True, skipped=True, event_id=a1.event_id, reason="already_open"),
            )
        finally:
            release2.set()
        self.assertTrue(clamped.flush(timeout=2.0))
        self.assertEqual(self.take_alert()["labels"]["event_id"], a2.event_id)
        retry_rec = clamped.report_circuit_recovered("worker-a", async_send=True)
        self.assertTrue(retry_rec.ok and not retry_rec.skipped and retry_rec.reason == "queued")
        self.assertEqual(retry_rec.event_id, a1.event_id)
        self.assertTrue(clamped.flush(timeout=2.0))
        resolved = self.take_alert()
        self.assertEqual((resolved["status"], resolved["labels"]["event_id"]), ("resolved", a1.event_id))
        self.assertEqual(clamped.report_circuit_recovered("worker-a").reason, "not_open")
        self.assertEqual(clamped.stats(), {"sent": 3, "failed": 1, "suppressed": 1})

    def test_async_recovery_queue_full_preserves_open_state_until_retry(self):
        reporter = SreReporter(
            {"url": self.url, "enabled": True, "token_env": TOKEN_ENV, "timeout_secs": 5},
            env={TOKEN_ENV: TOKEN},
            max_queue_size=1,
        )
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        try:
            firing_1 = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
            self.assertTrue(firing_1.ok and firing_1.reason == "queued")
            first = self.take_alert()
            self.assertEqual((first["status"], first["labels"]["event_id"]), ("firing", firing_1.event_id))

            # Fill the 1-slot queue while worker-a's firing alert is still in flight.
            filler = reporter.report_circuit_opened("worker-b", "outage b", async_send=True)
            self.assertTrue(filler.ok and filler.reason == "queued")

            # Recovery hits queue_full and must keep worker-a open under firing_1.event_id.
            overflow_rec = reporter.report_circuit_recovered("worker-a", async_send=True)
            self.assertFalse(overflow_rec.ok)
            self.assertFalse(overflow_rec.skipped)
            self.assertEqual(overflow_rec.event_id, firing_1.event_id)
            self.assertEqual(overflow_rec.reason, "queue_full")

            # Subsequent open must be suppressed as already_open (no orphan firing_2).
            dup_open = reporter.report_circuit_opened("worker-a", "outage 2", async_send=True)
            self.assertEqual(
                dup_open,
                SreAlertResult(ok=True, skipped=True, event_id=firing_1.event_id, reason="already_open"),
            )
        finally:
            release.set()

        self.assertTrue(reporter.flush(timeout=2.0))
        second = self.take_alert()
        self.assertEqual((second["host_name"], second["labels"]["event_id"]), ("worker-b", filler.event_id))
        self.assertTrue(self.server.requests.empty())

        # Retrying recovery after the queue drains sends resolved with firing_1's event_id.
        retry_rec = reporter.report_circuit_recovered("worker-a", async_send=True)
        self.assertTrue(retry_rec.ok and not retry_rec.skipped and retry_rec.reason == "queued")
        self.assertEqual(retry_rec.event_id, firing_1.event_id)
        self.assertTrue(reporter.flush(timeout=2.0))
        resolved = self.take_alert()
        self.assertEqual((resolved["status"], resolved["labels"]["event_id"]), ("resolved", firing_1.event_id))
        self.assertTrue(self.server.requests.empty())

        # Subsequent recovery reports not_open now that resolved was dispatched.
        self.assertEqual(reporter.report_circuit_recovered("worker-a", async_send=True).reason, "not_open")
        self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")
        self.assertEqual(reporter.stats(), {"sent": 3, "failed": 1, "suppressed": 1})

    def test_async_open_and_recover_do_zero_io_when_config_or_token_read_blocks(self):
        caller_tid = threading.get_ident()

        # Subtest 1: blocking resolve_sre_token must not block async open/recover caller thread.
        with self.subTest(blocked_call="resolve_sre_token"):
            reporter = self.make_reporter(timeout_secs=5)
            entered = threading.Event()
            release = threading.Event()
            call_tids: list[int] = []
            real_resolve = resolve_sre_token

            def blocking_resolve(*args, **kwargs):
                call_tids.append(threading.get_ident())
                entered.set()
                release.wait(5)
                return real_resolve(*args, **kwargs)

            with patch("hflow.sre_bridge.resolve_sre_token", side_effect=blocking_resolve):
                try:
                    t0 = time.monotonic()
                    opened = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
                    self.assertLess(time.monotonic() - t0, 0.2)
                    self.assertTrue(opened.ok and not opened.skipped and opened.reason == "queued")
                    self.assertTrue(entered.wait(2.0))

                    t1 = time.monotonic()
                    recovered = reporter.report_circuit_recovered("worker-a", async_send=True)
                    self.assertLess(time.monotonic() - t1, 0.2)
                    self.assertTrue(recovered.ok and not recovered.skipped and recovered.reason == "queued")
                    self.assertEqual(recovered.event_id, opened.event_id)
                    self.assertTrue(self.server.requests.empty())
                finally:
                    release.set()
                self.assertTrue(reporter.flush(timeout=3.0))

            self.assertEqual(len(call_tids), 2)
            self.assertNotIn(caller_tid, call_tids)
            first = self.take_alert()
            second = self.take_alert()
            self.assertTrue(self.server.requests.empty())
            self.assertEqual(
                [
                    (first["status"], first["labels"]["event_id"]),
                    (second["status"], second["labels"]["event_id"]),
                ],
                [
                    ("firing", opened.event_id),
                    ("resolved", opened.event_id),
                ],
            )
            self.assertEqual(reporter.stats(), {"sent": 2, "failed": 0, "suppressed": 0})

        # Subtest 2: blocking current_config must not block async open/recover caller thread.
        with self.subTest(blocked_call="current_config"):
            reporter = self.make_reporter(timeout_secs=5)
            entered = threading.Event()
            release = threading.Event()
            call_tids = []
            real_current_config = reporter.current_config

            def blocking_config():
                call_tids.append(threading.get_ident())
                entered.set()
                release.wait(5)
                return real_current_config()

            with patch.object(reporter, "current_config", side_effect=blocking_config):
                try:
                    t0 = time.monotonic()
                    opened = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
                    self.assertLess(time.monotonic() - t0, 0.2)
                    self.assertTrue(opened.ok and not opened.skipped and opened.reason == "queued")
                    self.assertTrue(entered.wait(2.0))

                    t1 = time.monotonic()
                    recovered = reporter.report_circuit_recovered("worker-a", async_send=True)
                    self.assertLess(time.monotonic() - t1, 0.2)
                    self.assertTrue(recovered.ok and not recovered.skipped and recovered.reason == "queued")
                    self.assertEqual(recovered.event_id, opened.event_id)
                    self.assertTrue(self.server.requests.empty())
                finally:
                    release.set()
                self.assertTrue(reporter.flush(timeout=3.0))

            self.assertEqual(len(call_tids), 2)
            self.assertNotIn(caller_tid, call_tids)
            first = self.take_alert()
            second = self.take_alert()
            self.assertTrue(self.server.requests.empty())
            self.assertEqual(
                [
                    (first["status"], first["labels"]["event_id"]),
                    (second["status"], second["labels"]["event_id"]),
                ],
                [
                    ("firing", opened.event_id),
                    ("resolved", opened.event_id),
                ],
            )
            self.assertEqual(reporter.stats(), {"sent": 2, "failed": 0, "suppressed": 0})

    def test_async_disabled_or_missing_token_clears_open_state_without_failing(self):
        # Case 1: enabled=False
        with self.subTest(case="disabled"):
            reporter = self.make_reporter(enabled=False)
            t0 = time.monotonic()
            queued = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
            self.assertLess(time.monotonic() - t0, 0.2)
            self.assertTrue(queued.ok and not queued.skipped and queued.reason == "queued")
            self.assertTrue(reporter.flush(timeout=2.0))
            self.assertTrue(self.server.requests.empty())
            self.assertEqual(reporter.stats(), {"sent": 0, "failed": 0, "suppressed": 0})
            self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")
            self.assertEqual(reporter.report_circuit_recovered("worker-a", async_send=True).reason, "not_open")

            # Re-enabling allows opening cleanly without stale open state.
            reporter._explicit_config["enabled"] = True
            reopened = reporter.report_circuit_opened("worker-a", "outage 2", async_send=True)
            self.assertTrue(reopened.ok and not reopened.skipped and reopened.reason == "queued")
            self.assertNotEqual(reopened.event_id, queued.event_id)
            self.assertTrue(reporter.flush(timeout=2.0))
            sent = self.take_alert()
            self.assertEqual((sent["status"], sent["labels"]["event_id"]), ("firing", reopened.event_id))
            self.assertEqual(reporter.stats(), {"sent": 1, "failed": 0, "suppressed": 0})

        # Case 2: empty env={} (missing token)
        with self.subTest(case="missing_token"):
            mutable_env: dict[str, str] = {}
            reporter = self.make_reporter(env=mutable_env)
            t0 = time.monotonic()
            queued = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
            self.assertLess(time.monotonic() - t0, 0.2)
            self.assertTrue(queued.ok and not queued.skipped and queued.reason == "queued")
            self.assertTrue(reporter.flush(timeout=2.0))
            self.assertTrue(self.server.requests.empty())
            self.assertEqual(reporter.stats(), {"sent": 0, "failed": 0, "suppressed": 0})
            self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")
            self.assertEqual(reporter.report_circuit_recovered("worker-a", async_send=True).reason, "not_open")

            # Providing token allows opening cleanly without stale open state.
            mutable_env[TOKEN_ENV] = TOKEN
            reopened = reporter.report_circuit_opened("worker-a", "outage 2", async_send=True)
            self.assertTrue(reopened.ok and not reopened.skipped and reopened.reason == "queued")
            self.assertNotEqual(reopened.event_id, queued.event_id)
            self.assertTrue(reporter.flush(timeout=2.0))
            sent = self.take_alert()
            self.assertEqual((sent["status"], sent["labels"]["event_id"]), ("firing", reopened.event_id))
            self.assertEqual(reporter.stats(), {"sent": 1, "failed": 0, "suppressed": 0})

    def test_mixed_async_open_and_sync_recover_preserves_order(self):
        reporter = self.make_reporter(timeout_secs=5)
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        with ThreadPoolExecutor(max_workers=1) as pool:
            opened = reporter.report_circuit_opened("worker-a", "outage 1", async_send=True)
            try:
                first = self.take_alert()
                self.assertEqual((first["status"], first["labels"]["event_id"]), ("firing", opened.event_id))
                rec_fut = pool.submit(reporter.report_circuit_recovered, "worker-a")
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline:
                    with reporter._lock:
                        if ("worker-a", "compute.remote_env_error") not in reporter._open_events:
                            break
                    time.sleep(0.005)
                self.assertFalse(rec_fut.done())
                self.assertTrue(self.server.requests.empty())
            finally:
                release.set()
            recovered = rec_fut.result(timeout=3)
        self.assertTrue(reporter.flush(timeout=2.0))
        self.assertTrue(recovered.ok)
        self.assertEqual(recovered.event_id, opened.event_id)
        second = self.take_alert()
        self.assertEqual((second["status"], second["labels"]["event_id"]), ("resolved", opened.event_id))
        self.assertTrue(self.server.requests.empty())
        self.assertEqual(reporter.stats(), {"sent": 2, "failed": 0, "suppressed": 0})

    def test_concurrent_sync_recover_and_reopen_preserve_strict_wire_order(self):
        reporter = self.make_reporter(timeout_secs=5)
        release = threading.Event()
        self.server.responses.put((202, b"", release))
        key = ("worker-a", "compute.remote_env_error")
        with ThreadPoolExecutor(max_workers=3) as pool:
            first_fut = pool.submit(reporter.report_circuit_opened, "worker-a", "outage 1")
            try:
                first = self.take_alert()
                e1 = first["labels"]["event_id"]

                rec_fut = pool.submit(reporter.report_circuit_recovered, "worker-a")
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline:
                    with reporter._lock:
                        if key not in reporter._open_events:
                            break
                    time.sleep(0.005)
                with reporter._lock:
                    self.assertNotIn(key, reporter._open_events)

                reopen_fut = pool.submit(reporter.report_circuit_opened, "worker-a", "outage 2")
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline:
                    with reporter._lock:
                        if key in reporter._open_events:
                            break
                    time.sleep(0.005)
                with reporter._lock:
                    e2 = reporter._open_events.get(key)
                self.assertIsNotNone(e2)
                self.assertNotEqual(e2, e1)
                self.assertFalse(first_fut.done())
                self.assertFalse(rec_fut.done())
                self.assertFalse(reopen_fut.done())
                self.assertTrue(self.server.requests.empty())
            finally:
                release.set()

            r1 = first_fut.result(timeout=3)
            r2 = rec_fut.result(timeout=3)
            r3 = reopen_fut.result(timeout=3)

        self.assertTrue(r1.ok and not r1.skipped)
        self.assertTrue(r2.ok and not r2.skipped)
        self.assertTrue(r3.ok and not r3.skipped)
        self.assertEqual(r1.event_id, e1)
        self.assertEqual(r2.event_id, e1)
        self.assertEqual(r3.event_id, e2)
        second = self.take_alert()
        third = self.take_alert()
        self.assertTrue(self.server.requests.empty())
        self.assertEqual(
            [
                (first["status"], first["labels"]["event_id"]),
                (second["status"], second["labels"]["event_id"]),
                (third["status"], third["labels"]["event_id"]),
            ],
            [
                ("firing", e1),
                ("resolved", e1),
                ("firing", e2),
            ],
        )
        self.assertEqual(reporter.stats(), {"sent": 3, "failed": 0, "suppressed": 0})

    def test_async_worker_survives_unexpected_opener_exception(self):
        calls = {"count": 0}

        class _OkResponse:
            status = 202

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def flaky_opener(_request, *, timeout):
            calls["count"] += 1
            if calls["count"] == 1:
                raise RuntimeError("unexpected opener crash")
            return _OkResponse()

        reporter = SreReporter(
            {"enabled": True, "url": self.url, "token_env": TOKEN_ENV},
            opener=flaky_opener,
            env={TOKEN_ENV: TOKEN},
        )
        first = reporter.report_circuit_opened("worker-a", "err 1", async_send=True)
        self.assertTrue(first.ok and first.reason == "queued")
        self.assertTrue(reporter.flush(timeout=2.0))
        self.assertEqual(reporter.report_circuit_recovered("worker-a").reason, "not_open")

        second = reporter.report_circuit_opened("worker-a", "err 2", async_send=True)
        self.assertTrue(second.ok and second.reason == "queued")
        self.assertTrue(reporter.flush(timeout=2.0))
        self.assertEqual(reporter.stats(), {"sent": 1, "failed": 1, "suppressed": 0})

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

    def test_no_proxy_cidr_bypasses_http_proxy(self):
        from hflow.sre_bridge import _should_bypass_proxy

        cgnat_net = "100." + "64.0.0/10"
        cgnat_ip = "100." + "64.0.42"
        self.assertTrue(_should_bypass_proxy(f"{cgnat_ip}:8787", env={"NO_PROXY": f"{cgnat_net},localhost"}))
        self.assertFalse(_should_bypass_proxy("198.51.100.5:8787", env={"NO_PROXY": cgnat_net}))
        self.assertTrue(_should_bypass_proxy("[fd00::1]:8787", env={"NO_PROXY": "fd00::/8"}))
        self.assertTrue(_should_bypass_proxy("hub.alerts.example:8787", env={"NO_PROXY": ".alerts.example"}))
        self.assertFalse(_should_bypass_proxy("198.51.100.5:9000", env={"NO_PROXY": "198.51.100.5:8787"}))
        self.assertTrue(_should_bypass_proxy("198.51.100.5:8787", env={"NO_PROXY": "198.51.100.5:8787"}))

        # End-to-end: unreachable HTTP_PROXY must be bypassed when loopback matches NO_PROXY CIDR.
        reporter = self.make_reporter(
            env={
                TOKEN_ENV: TOKEN,
                "HTTP_PROXY": "http://127.0.0.1:1",
                "NO_PROXY": "127.0.0.0/8",
            },
            timeout_secs=3,
        )
        result = reporter.send_test_alert(host_alias="worker-a")
        self.assertTrue(result.ok, result)
        self.assertEqual(result.status_code, 202)
        payload = self.take_alert()
        self.assertEqual(payload["symptom_class"], "compute.webhook_test")


if __name__ == "__main__":
    unittest.main()
