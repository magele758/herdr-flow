"""Offline tests for ComputePool SRE circuit-breaker, recovery, and doctor hooks."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
from queue import Empty, Queue
import shlex
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from hflow import sre_bridge
from hflow.compute_pool import ComputePool
from hflow.contracts import DEFAULT_SRE_TOKEN_ENV, FleetNode, UiVerifyPolicy
from hflow.sre_bridge import SreAlertResult, SreReporter


TOKEN_ENV = "TEST_COMPUTE_POOL_SRE_TOKEN"
TOKEN = "pool-sre-secret-9c2a4f"


def make_node(alias: str, **overrides) -> FleetNode:
    return FleetNode(**{
        "id": f"id-{alias}",
        "host_alias": alias,
        "online": True,
        "ncpu": 8,
        "mem_free_mb": 16384,
        "disk_free_mb": 65536,
        **overrides,
    })


def completed(code: int = 0, stdout: str | bytes = "", stderr: str | bytes = "") -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess([], code, stdout, stderr)


def without_git_repo(run):
    def dispatch(argv, **kwargs):
        if argv[0] == "git":
            return completed(1)
        return run(argv, **kwargs)

    return dispatch


class _WebhookHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        try:
            status = self.server.statuses.get_nowait()
        except Empty:
            status = 202
        try:
            response_gate = self.server.response_gates.get_nowait()
        except Empty:
            response_gate = None
        self.server.requests.put((self.path, dict(self.headers), body))
        if response_gate is not None:
            response_gate.wait(timeout=5)
        self.send_response(status)
        self.end_headers()

    def log_message(self, format, *args) -> None:
        pass


class ComputePoolSreTests(unittest.TestCase):
    def setUp(self) -> None:
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.root = Path(temp_dir.name).resolve()

        env_patch = patch.dict(os.environ, {"no_proxy": "127.0.0.1"})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        for key in (
            "HFLOW_COMPUTE_POOL",
            "HFLOW_VERIFY_HOST",
            "HFLOW_UI_HOST",
            "HFLOW_SRE_WEBHOOK_URL",
            "HFLOW_SRE_TOKEN_ENV",
            "HFLOW_SRE_TOKEN_FILE",
        ):
            os.environ.pop(key, None)
        os.environ["HFLOW_HOME"] = str(self.root / "hflow-home")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _WebhookHandler)
        self.server.requests = Queue()
        self.server.statuses = Queue()
        self.server.response_gates = Queue()
        self.addCleanup(self.server.server_close)
        thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.server.shutdown)
        host, port = self.server.server_address
        self.url = f"http://{host}:{port}/webhooks/alert"

    def make_reporter(self, *, env: dict[str, str] | None = None, **config) -> SreReporter:
        reporter = SreReporter(
            {
                "enabled": True,
                "url": self.url,
                "token_env": TOKEN_ENV,
                "node_map": {"bad": "edge-bad", "flaky": "edge-flaky"},
                **config,
            },
            env={TOKEN_ENV: TOKEN} if env is None else env,
        )
        self.addCleanup(reporter.flush)
        return reporter

    def make_pool(self, nodes, run_cmd=None, *, sre_reporter=None, **config) -> ComputePool:
        return ComputePool(
            nodes=nodes,
            run_cmd=run_cmd,
            sre_reporter=sre_reporter,
            config={"compute_pool": {"enabled": True, "fallback_local": False, **config}},
        )

    def take_alert(self) -> dict:
        path, headers, body = self.server.requests.get(timeout=2)
        self.assertEqual(path, "/webhooks/alert")
        self.assertEqual(headers["Authorization"], f"Bearer {TOKEN}")
        self.assertEqual(headers["Content-Type"], "application/json")
        return json.loads(body.decode("utf-8"))

    def assert_no_more_alerts(self) -> None:
        self.assertTrue(self.server.requests.empty())

    def test_defaults_to_default_reporter_and_tracks_tripped_hosts(self) -> None:
        pool = self.make_pool([make_node("worker-a")])
        self.assertIs(pool._sre_reporter, sre_bridge.get_default_reporter())
        self.assertEqual(pool._tripped_hosts, set())

        custom = self.make_reporter()
        pool_custom = self.make_pool([make_node("worker-a")], sre_reporter=custom)
        self.assertIs(pool_custom._sre_reporter, custom)

    def test_closed_to_open_edge_queues_once_with_metadata(self) -> None:
        reporter = self.make_reporter()

        def run(argv, **_kwargs):
            host = argv[-2]
            if host == "bad":
                return completed(255, stderr="ssh: Connection refused")
            return completed(stdout="ok")

        pool = self.make_pool(
            [make_node("bad"), make_node("good")],
            without_git_repo(run),
            sre_reporter=reporter,
            circuit_cooldown_secs=120,
        )
        with patch.object(reporter, "report_circuit_opened", wraps=reporter.report_circuit_opened) as opened, \
                patch.object(pool, "sync_workspace", return_value={
                    "ok": True, "remote_dir": "~/workspace", "repo_slug": "demo-repo-1234",
                }):
            result = pool.run_command("pytest -q", str(self.root), preferred_host="bad")

        self.assertTrue(result.ok, result)
        self.assertEqual(result.host, "good")
        self.assertEqual(opened.call_count, 1)
        self.assertIs(opened.call_args.kwargs.get("async_send"), True)
        self.assertIn("bad", pool._tripped_hosts)
        self.assertNotIn("good", pool._tripped_hosts)

        payload = self.take_alert()
        self.assertEqual(payload["status"], "firing")
        self.assertEqual(payload["severity"], "warning")
        self.assertEqual(payload["symptom_class"], "compute.remote_env_error")
        self.assertEqual(payload["host_name"], "edge-bad")
        self.assertEqual(payload["target_ref"], "edge-bad")
        self.assertIn("Connection refused", payload["raw_summary"])
        self.assertEqual(payload["labels"]["failure_domain"], "remote_env_error")
        self.assertEqual(payload["labels"]["repo_slug"], "demo-repo-1234")
        self.assertEqual(payload["labels"]["slot"], "0")
        self.assertEqual(payload["metrics"]["cooldown_secs"], 120)
        self.assert_no_more_alerts()

    def test_repeated_failures_within_cooldown_do_not_re_report(self) -> None:
        reporter = self.make_reporter()
        pool = self.make_pool([make_node("bad")], sre_reporter=reporter, circuit_cooldown_secs=180)
        status = pool.list_nodes()[0]

        with patch.object(reporter, "report_circuit_opened", wraps=reporter.report_circuit_opened) as spy:
            with patch("hflow.compute_pool.time.time", return_value=1000.0):
                pool._trip(status, "ssh: Connection refused", repo_slug="demo", slot=0)
            with patch("hflow.compute_pool.time.time", return_value=1050.0):
                pool._trip(status, "ssh: Connection timed out", repo_slug="demo", slot=1)
            with patch("hflow.compute_pool.time.time", return_value=1179.0):
                pool._trip(status, "ssh: Broken pipe", repo_slug="demo", slot=2)

            self.assertEqual(spy.call_count, 1)
            self.assertEqual(spy.call_args.kwargs["cooldown_secs"], 180)
            self.assertEqual(spy.call_args.kwargs["failure_domain"], "remote_env_error")
            self.assertEqual(spy.call_args.kwargs["repo_slug"], "demo")
            self.assertEqual(spy.call_args.kwargs["slot"], 0)

            first = self.take_alert()
            self.assertEqual(first["status"], "firing")
            self.assert_no_more_alerts()

            # Even after cooldown elapses without recovery, SreReporter suppresses duplicate firing alerts.
            with patch("hflow.compute_pool.time.time", return_value=1400.0):
                pool._trip(status, "still unreachable", repo_slug="demo", slot=0)
            self.assertEqual(spy.call_count, 2)
            self.assertTrue(reporter.flush(timeout=2))
            self.assert_no_more_alerts()
            self.assertEqual(reporter.stats(), {"sent": 1, "failed": 0, "suppressed": 1})

    def test_token_resolution_does_not_block_failure_fallback_or_slot_release(self) -> None:
        reporter = self.make_reporter(timeout_secs=5)
        pool = self.make_pool([make_node("bad")], without_git_repo(
            lambda argv, **_kwargs: completed(255, stderr="ssh: Connection refused")
            if argv[0] == "ssh" else completed(stdout="local fallback passed")
        ), sre_reporter=reporter, fallback_local=True)
        entered, release = threading.Event(), threading.Event()

        def blocked_token(*_args, **_kwargs):
            entered.set()
            if not release.wait(3):
                raise TimeoutError("token resolution gate timed out")
            return TOKEN

        with patch("hflow.sre_bridge.resolve_sre_token", side_effect=blocked_token), \
                patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}), \
                ThreadPoolExecutor(max_workers=2) as executor:
            try:
                run = executor.submit(pool.run_command, "pytest -q", str(self.root))
                self.assertTrue(entered.wait(1))
                result = run.result(timeout=0.2)
                self.assertTrue(result.ok, result)
                self.assertEqual(pool.list_nodes()[0].active_slots, 0)
            finally:
                release.set()

    def test_blocked_reporter_does_not_hold_pool_lock(self) -> None:
        reporter = Mock()
        entered, release = threading.Event(), threading.Event()
        reporter.report_circuit_opened.side_effect = lambda *_args, **_kwargs: (
            entered.set(), release.wait(3)
        )
        pool = self.make_pool([make_node("bad")], sre_reporter=reporter)
        node = pool.list_nodes()[0]

        with ThreadPoolExecutor(max_workers=2) as executor:
            try:
                trip = executor.submit(pool._trip, node, "connection refused")
                self.assertTrue(entered.wait(1))
                def inspect_pool():
                    with pool._lock:
                        return "bad" in pool._tripped_hosts

                inspect = executor.submit(inspect_pool)
                self.assertTrue(inspect.result(timeout=0.2))
                self.assertIn("bad", pool._tripped_hosts)
            finally:
                release.set()
            trip.result(timeout=1)

    def test_token_resolution_does_not_block_successful_recovery(self) -> None:
        reporter = self.make_reporter(timeout_secs=5)
        pool = self.make_pool([make_node("bad")], without_git_repo(
            lambda _argv, **_kwargs: completed(stdout="remote passed")
        ), sre_reporter=reporter, circuit_cooldown_secs=0)
        node = pool.list_nodes()[0]
        with patch("hflow.compute_pool.time.time", return_value=1000.0):
            pool._trip(node, "first outage")
        self.assertTrue(reporter.flush(timeout=2))
        entered, release = threading.Event(), threading.Event()

        def blocked_token(*_args, **_kwargs):
            entered.set()
            if not release.wait(3):
                raise TimeoutError("token resolution gate timed out")
            return TOKEN

        with patch("hflow.sre_bridge.resolve_sre_token", side_effect=blocked_token), \
                patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}), \
                ThreadPoolExecutor(max_workers=2) as executor:
            try:
                run = executor.submit(pool.run_command, "pytest -q", str(self.root))
                self.assertTrue(entered.wait(1))
                result = run.result(timeout=0.2)
                self.assertTrue(result.ok, result)
            finally:
                release.set()

    def test_slow_webhook_does_not_delay_slot_release_or_local_fallback(self) -> None:
        reporter = self.make_reporter(timeout_secs=5)
        release_response = threading.Event()
        self.server.response_gates.put(release_response)

        def run(argv, **_kwargs):
            if argv[0] == "ssh":
                return completed(255, stderr="ssh: Connection refused")
            return completed(stdout="local fallback passed")

        pool = self.make_pool(
            [make_node("bad")], without_git_repo(run), sre_reporter=reporter, fallback_local=True,
        )
        with patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}), \
                ThreadPoolExecutor(max_workers=1) as executor:
            try:
                started = time.monotonic()
                result = executor.submit(pool.run_command, "pytest -q", str(self.root)).result(timeout=0.5)
                self.assertLess(time.monotonic() - started, 0.5)
                self.assertTrue(result.ok, result)
                self.assertEqual(result.host, "local")
                self.assertIn("local fallback passed", result.output_tail)
                self.assertEqual(self.take_alert()["status"], "firing")
                self.assertFalse(reporter.flush(timeout=0))
                self.assertEqual(pool.list_nodes()[0].active_slots, 0)
            finally:
                release_response.set()
        self.assertTrue(reporter.flush(timeout=2))

    def test_concurrent_trips_only_emit_one_open_edge(self) -> None:
        reporter = self.make_reporter()
        pool = self.make_pool([make_node("bad")], sre_reporter=reporter, circuit_cooldown_secs=180)
        status = pool.list_nodes()[0]
        barrier = threading.Barrier(6, timeout=5)

        def trip_worker(slot: int) -> None:
            barrier.wait()
            pool._trip(status, f"ssh down on slot {slot}", repo_slug="demo", slot=slot)

        with patch.object(reporter, "report_circuit_opened", wraps=reporter.report_circuit_opened) as spy, \
                ThreadPoolExecutor(max_workers=6) as ex:
            futures = [ex.submit(trip_worker, idx) for idx in range(6)]
            for fut in futures:
                fut.result(timeout=5)

        self.assertEqual(spy.call_count, 1)
        self.take_alert()
        self.assert_no_more_alerts()

    def test_recovery_after_cooldown_sends_resolved_and_allows_future_reopen(self) -> None:
        reporter = self.make_reporter()
        mode = {"state": "env_error"}

        def run(_argv, **_kwargs):
            if mode["state"] == "env_error":
                return completed(255, stderr="ssh: Connection refused")
            if mode["state"] == "verify_fail":
                return completed(1, stderr="FAILED tests/test_mod.py::test_x - AssertionError\n")
            return completed(0, stdout="all green")

        pool = self.make_pool(
            [make_node("flaky")],
            without_git_repo(run),
            sre_reporter=reporter,
            circuit_cooldown_secs=60,
        )
        sync_ok = {"ok": True, "remote_dir": "~/workspace", "repo_slug": "app-slug"}
        with patch.object(reporter, "report_circuit_recovered", wraps=reporter.report_circuit_recovered) as recover_spy, \
                patch.object(pool, "sync_workspace", return_value=sync_ok):
            # 1) Initial remote_env_error opens circuit and sends firing alert.
            with patch("hflow.compute_pool.time.time", return_value=2000.0):
                err = pool.run_command("pytest -q", str(self.root))
            self.assertFalse(err.ok)
            self.assertEqual(err.failure_domain, "remote_env_error")
            self.assertIn("flaky", pool._tripped_hosts)
            firing = self.take_alert()
            self.assertEqual(firing["status"], "firing")
            self.assertEqual(firing["host_name"], "edge-flaky")
            event_id = firing["labels"]["event_id"]

            # 2) After cooldown, a verify_fail does NOT falsely report recovery or re-trip.
            mode["state"] = "verify_fail"
            with patch("hflow.compute_pool.time.time", return_value=2061.0):
                fail = pool.run_command("pytest -q", str(self.root))
            self.assertFalse(fail.ok)
            self.assertEqual(fail.failure_domain, "verify_fail")
            self.assertIn("flaky", pool._tripped_hosts)
            self.assertEqual(recover_spy.call_count, 0)
            self.assert_no_more_alerts()

            # 3) First passing remote run emits resolved with matching event_id and clears tripped state.
            mode["state"] = "pass"
            with patch("hflow.compute_pool.time.time", return_value=2062.0):
                ok1 = pool.run_command("pytest -q", str(self.root))
            self.assertTrue(ok1.ok)
            self.assertNotIn("flaky", pool._tripped_hosts)
            self.assertEqual(recover_spy.call_count, 1)
            self.assertIs(recover_spy.call_args.kwargs.get("async_send"), True)
            resolved = self.take_alert()
            self.assertEqual(resolved["status"], "resolved")
            self.assertEqual(resolved["severity"], "info")
            self.assertEqual(resolved["symptom_class"], "compute.remote_env_error")
            self.assertEqual(resolved["host_name"], "edge-flaky")
            self.assertEqual(resolved["labels"]["event_id"], event_id)
            self.assertEqual(resolved["labels"]["repo_slug"], "app-slug")
            self.assertEqual(resolved["labels"]["slot"], "0")
            self.assert_no_more_alerts()

            # 4) Subsequent passing run does NOT re-send resolved.
            with patch("hflow.compute_pool.time.time", return_value=2063.0):
                ok2 = pool.run_command("pytest -q", str(self.root))
            self.assertTrue(ok2.ok)
            self.assertEqual(recover_spy.call_count, 1)
            self.assert_no_more_alerts()

            # 5) A later outage opens a brand-new edge with a new event_id.
            mode["state"] = "env_error"
            with patch("hflow.compute_pool.time.time", return_value=2064.0):
                err2 = pool.run_command("pytest -q", str(self.root))
            self.assertFalse(err2.ok)
            self.assertEqual(err2.failure_domain, "remote_env_error")
            reopened = self.take_alert()
            self.assertEqual(reopened["status"], "firing")
            self.assertNotEqual(reopened["labels"]["event_id"], event_id)
            self.assert_no_more_alerts()

    def test_recovery_and_immediate_reopen_queue_in_transition_order(self) -> None:
        reporter = self.make_reporter(timeout_secs=5)
        pool = self.make_pool([make_node("bad")], sre_reporter=reporter, circuit_cooldown_secs=60)
        status = pool.list_nodes()[0]
        release_response = threading.Event()
        self.server.response_gates.put(release_response)
        recovery_entered = threading.Event()
        proceed_with_recovery = threading.Event()
        reopen_entered = threading.Event()
        report_recovery = reporter.report_circuit_recovered

        def pause_recovery(*args, **kwargs):
            recovery_entered.set()
            if not proceed_with_recovery.wait(timeout=5):
                raise TimeoutError("test timed out before allowing recovery enqueue")
            return report_recovery(*args, **kwargs)

        def reopen():
            reopen_entered.set()
            pool._trip(status, "second outage")

        with ThreadPoolExecutor(max_workers=2) as executor:
            try:
                with patch("hflow.compute_pool.time.time", return_value=1000.0):
                    executor.submit(pool._trip, status, "first outage").result(timeout=0.5)
                first = self.take_alert()
                with patch("hflow.compute_pool.time.time", return_value=1061.0), \
                        patch.object(reporter, "report_circuit_recovered", side_effect=pause_recovery):
                    try:
                        recovery = executor.submit(pool._mark_recovered, status)
                        self.assertTrue(recovery_entered.wait(timeout=2))
                        retrip = executor.submit(reopen)
                        self.assertTrue(reopen_entered.wait(timeout=2))
                        # Keep recovery between its local transition and reporter enqueue.
                        with self.assertRaises(FutureTimeout):
                            retrip.result(timeout=0.1)
                    finally:
                        proceed_with_recovery.set()
                    recovery.result(timeout=0.5)
                    retrip.result(timeout=0.5)
                    self.assertIn("bad", pool._tripped_hosts)
                    self.assertGreater(pool.list_nodes()[0].circuit_open_until, 1061.0)
                self.assert_no_more_alerts()
            finally:
                release_response.set()

        self.assertTrue(reporter.flush(timeout=2))
        resolved, reopened = self.take_alert(), self.take_alert()
        self.assertEqual([a["status"] for a in (first, resolved, reopened)], ["firing", "resolved", "firing"])
        self.assertEqual(first["labels"]["event_id"], resolved["labels"]["event_id"])
        self.assertNotEqual(first["labels"]["event_id"], reopened["labels"]["event_id"])
        self.assertIn("first outage", first["raw_summary"])
        self.assertIn("second outage", reopened["raw_summary"])
        self.assertEqual(reporter.stats(), {"sent": 3, "failed": 0, "suppressed": 0})
        self.assert_no_more_alerts()

    def test_local_subprocess_strips_ambient_sre_tokens_and_preserves_explicit_env(self) -> None:
        other_env = "TEST_COMPUTE_POOL_NON_SECRET"
        keys = (DEFAULT_SRE_TOKEN_ENV, TOKEN_ENV, other_env)
        script = "import json, os, sys; print(json.dumps([os.environ.get(name) for name in sys.argv[1:]]))"
        command = shlex.join([sys.executable, "-c", script, *keys])
        ambient = {
            DEFAULT_SRE_TOKEN_ENV: "default-host-token",
            TOKEN_ENV: "custom-host-token",
            other_env: "inherited-setting",
        }
        for reporter in (None, self.make_reporter()):
            pool = self.make_pool([], sre_reporter=reporter)
            host_env = {**ambient, "HFLOW_SRE_TOKEN_ENV": TOKEN_ENV} if reporter is None else ambient
            with patch.dict(os.environ, host_env):
                for overrides, expected in (
                    (None, [None, None, "inherited-setting"]),
                    ({DEFAULT_SRE_TOKEN_ENV: "explicit-default"}, ["explicit-default", None, "inherited-setting"]),
                    ({TOKEN_ENV: "explicit-custom"}, [None, "explicit-custom", "inherited-setting"]),
                ):
                    with self.subTest(injected_reporter=reporter is not None, overrides=overrides):
                        result = pool.run_command(command, str(self.root), preferred_host="local", env=overrides)
                        self.assertTrue(result.ok, result)
                        self.assertEqual(json.loads(result.output), expected)
                self.assertEqual(os.environ[DEFAULT_SRE_TOKEN_ENV], ambient[DEFAULT_SRE_TOKEN_ENV])
                self.assertEqual(os.environ[TOKEN_ENV], ambient[TOKEN_ENV])

    def test_cancelled_remote_command_does_not_trip_or_fail_over(self) -> None:
        reporter = self.make_reporter()
        for raises in (True, False):
            with self.subTest(raises=raises):
                stop_event = threading.Event()
                attempts = []

                def run(argv, **_kwargs):
                    attempts.append(argv[-2] if argv[0] == "ssh" else "local")
                    stop_event.set()
                    if raises:
                        raise OSError("aborted")
                    return completed(255, stderr="ssh: Connection closed")

                pool = self.make_pool(
                    [make_node("bad"), make_node("good")], without_git_repo(run),
                    sre_reporter=reporter, fallback_local=True,
                )
                with patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}), \
                        patch.object(pool, "_trip", wraps=pool._trip) as trip:
                    result = pool.run_command("pytest -q", str(self.root), preferred_host="bad", stop_event=stop_event)

                self.assertFalse(result.ok)
                self.assertEqual(result.failure_domain, "aborted")
                self.assertEqual(attempts, ["bad"])
                self.assertEqual(pool._tripped_hosts, set())
                self.assertTrue(all(node.active_slots == 0 for node in pool.list_nodes()))
                trip.assert_not_called()
                self.assertTrue(reporter.flush(timeout=2))
                self.assert_no_more_alerts()

    def test_cancellation_during_shard_planning_returns_an_aborted_result(self) -> None:
        stop_event = threading.Event()
        pool = self.make_pool([make_node("a"), make_node("b")])

        def plan_shards(*_args, **_kwargs):
            stop_event.set()
            return [("shard-1", "pytest tests/test_a.py"), ("shard-2", "pytest tests/test_b.py")]

        with patch("hflow.compute_pool.build_sharded_commands", side_effect=plan_shards), \
                patch.object(pool, "sync_workspace") as sync, patch.object(pool, "_trip") as trip:
            result = pool.run_sharded_verification(
                "pytest tests", str(self.root), subject_sha="a" * 40, force_shard=True, stop_event=stop_event,
            )

        self.assertFalse(result.ok)
        self.assertEqual(result.failure_domain, "aborted")
        self.assertEqual([shard["failure_domain"] for shard in result.shard_results], ["aborted", "aborted"])
        sync.assert_not_called()
        trip.assert_not_called()

    def test_verify_fail_and_dirty_worktree_never_report_sre(self) -> None:
        reporter = self.make_reporter()
        run = Mock(return_value=completed(1, stderr="FAILED tests/test_api.py::test_save - AssertionError\n"))
        pool = self.make_pool(
            [make_node("worker-a")],
            without_git_repo(run),
            sre_reporter=reporter,
            fallback_local=True,
        )
        with patch.object(reporter, "report_circuit_opened") as opened, \
                patch.object(reporter, "report_circuit_recovered") as recovered, \
                patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}):
            res = pool.run_command("pytest", str(self.root))
        self.assertFalse(res.ok)
        self.assertEqual(res.failure_domain, "verify_fail")
        opened.assert_not_called()
        recovered.assert_not_called()
        self.assertEqual(pool._tripped_hosts, set())
        self.assert_no_more_alerts()

        # Dirty git worktree must never report SRE faults (with or without local fallback).
        repo = self.root / "dirty-repo"
        repo.mkdir()
        git_env = {
            **os.environ,
            "HOME": str(self.root),
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
        }
        for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
            git_env.pop(key, None)
        subprocess.run(["git", "-C", str(repo), "init", "-q"], env=git_env, check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.invalid"], env=git_env, check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "tester"], env=git_env, check=True)
        (repo / "a.txt").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repo), "add", "a.txt"], env=git_env, check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-qm", "init"], env=git_env, check=True)
        (repo / "dirty.txt").write_text("uncommitted\n", encoding="utf-8")

        dirty_pool = self.make_pool(
            [make_node("worker-a")],
            without_git_repo(Mock(return_value=completed(0, stdout="local ok"))),
            sre_reporter=reporter,
        )
        with patch.object(reporter, "report_circuit_opened") as opened, \
                patch.object(reporter, "report_circuit_recovered") as recovered:
            refused = dirty_pool.run_command("test -f dirty.txt", str(repo), fallback_local=False)
            local_ok = dirty_pool.run_command("test -f dirty.txt", str(repo), fallback_local=True)
        self.assertFalse(refused.ok)
        self.assertEqual(refused.failure_domain, "dirty_worktree")
        self.assertTrue(local_ok.ok)
        self.assertEqual(local_ok.host, "local")
        opened.assert_not_called()
        recovered.assert_not_called()
        self.assert_no_more_alerts()

    def test_webhook_exceptions_never_break_failover_or_local_fallback(self) -> None:
        broken_reporter = Mock(spec=SreReporter)
        broken_reporter.report_circuit_opened.side_effect = RuntimeError("webhook exploded")
        broken_reporter.report_circuit_recovered.side_effect = RuntimeError("recovery exploded")
        broken_reporter.current_config.side_effect = RuntimeError("config exploded")
        broken_reporter.report_doctor_issues.side_effect = RuntimeError("doctor exploded")

        # 1) Remote failure + raising webhook still falls back locally and returns passing ComputeRunResult.
        calls = []

        def run(argv, **kwargs):
            if argv[0] == "ssh":
                calls.append(("ssh", argv[-2]))
                return completed(255, stderr="ssh: Connection refused")
            calls.append(("local", kwargs.get("cwd")))
            return completed(0, stdout="local fallback passed")

        pool = self.make_pool(
            [make_node("bad")],
            without_git_repo(run),
            sre_reporter=broken_reporter,
            fallback_local=True,
            circuit_cooldown_secs=30,
        )
        with patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}):
            res = pool.run_command("pytest -q", str(self.root), fallback_local=True)
        self.assertTrue(res.ok, res)
        self.assertEqual(res.host, "local")
        self.assertIn("local fallback passed", res.output_tail)
        self.assertEqual([c[0] for c in calls], ["ssh", "local"])
        self.assertEqual(broken_reporter.report_circuit_opened.call_count, 1)
        self.assertEqual(pool.list_nodes()[0].active_slots, 0)

        # 2) Recovery exception does not affect passing ComputeRunResult.
        pass_pool = self.make_pool(
            [make_node("bad")],
            without_git_repo(Mock(return_value=completed(0, stdout="recovered remote"))),
            sre_reporter=broken_reporter,
            circuit_cooldown_secs=30,
        )
        pass_pool._tripped_hosts.add("bad")
        with patch.object(pass_pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}):
            rec = pass_pool.run_command("pytest -q", str(self.root))
        self.assertTrue(rec.ok, rec)
        self.assertEqual(rec.host, "bad")
        self.assertNotIn("bad", pass_pool._tripped_hosts)
        self.assertEqual(broken_reporter.report_circuit_recovered.call_count, 1)

        # 3) Doctor exception does not alter report['ok'] or raise.
        doc_pool = self.make_pool(
            [make_node("ready"), make_node("down", online=False)],
            sre_reporter=broken_reporter,
        )
        default_doc = doc_pool.doctor()
        self.assertTrue(default_doc["ok"])
        self.assertNotIn("sre_alerts", default_doc)

        forced_doc = doc_pool.doctor(notify_sre=True)
        self.assertTrue(forced_doc["ok"])
        self.assertEqual(forced_doc["ready"], 1)
        self.assertEqual(forced_doc["total"], 2)
        self.assertEqual(forced_doc["sre_alerts"], [])

    def test_remote_ui_capture_trips_with_slug_and_slot_and_recovers(self) -> None:
        reporter = self.make_reporter(timeout_secs=5)
        release_response = threading.Event()
        self.server.response_gates.put(release_response)
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w:gz") as bundle:
            info = tarfile.TarInfo("recording.webm")
            info.size = 4
            bundle.addfile(info, io.BytesIO(b"webm"))
        archive_bytes = archive.getvalue()

        def run(argv, **_kwargs):
            if argv[0] == "ssh" and "tar -czf -" in argv[-1]:
                return completed(0, stdout=archive_bytes)
            return completed(0, stdout="captured")

        pool = self.make_pool(
            [make_node("bad")],
            without_git_repo(run),
            sre_reporter=reporter,
            circuit_cooldown_secs=60,
        )
        policy = UiVerifyPolicy(record_command="true")
        with patch.object(pool, "_work_slug", return_value="ui-repo-slug"), \
                ThreadPoolExecutor(max_workers=1) as executor:
            try:
                with patch.object(pool, "sync_workspace", return_value={"ok": False, "error": "disk full"}), \
                        patch("hflow.compute_pool.time.time", return_value=3000.0):
                    failed = executor.submit(
                        pool.run_remote_ui_capture, policy, work_dir=str(self.root), output_dir=self.root / "out1",
                    ).result(timeout=0.5)
                self.assertFalse(failed["ok"])
                self.assertEqual(failed["failure_domain"], "remote_env_error")
                self.assertEqual(pool.list_nodes()[0].active_slots, 0)
                opened = self.take_alert()
                self.assertEqual(opened["status"], "firing")
                self.assertEqual(opened["host_name"], "edge-bad")
                self.assertEqual(opened["labels"]["repo_slug"], "ui-repo-slug")
                self.assertEqual(opened["labels"]["slot"], "0")

                # Exercise recovery while the first alert is still waiting for a response.
                with patch.object(pool, "sync_workspace", return_value={
                    "ok": True, "remote_dir": "~/workspace", "repo_slug": "ui-repo-slug",
                }), patch("hflow.compute_pool.time.time", return_value=3061.0):
                    passed = executor.submit(
                        pool.run_remote_ui_capture, policy, work_dir=str(self.root), output_dir=self.root / "out2",
                    ).result(timeout=0.5)
                self.assertTrue(passed["ok"], passed)
                self.assertEqual(pool.list_nodes()[0].active_slots, 0)
                self.assertFalse(reporter.flush(timeout=0))
            finally:
                release_response.set()

        self.assertTrue(reporter.flush(timeout=2))
        resolved = self.take_alert()
        self.assertEqual(resolved["status"], "resolved")
        self.assertEqual(resolved["labels"]["event_id"], opened["labels"]["event_id"])
        self.assertEqual(resolved["labels"]["repo_slug"], "ui-repo-slug")
        self.assertEqual(resolved["labels"]["slot"], "0")
        self.assert_no_more_alerts()

    def test_doctor_notify_sre_reports_only_non_slots_full_issues_and_preserves_ok(self) -> None:
        reporter = self.make_reporter(notify_on_doctor=False)
        nodes = [
            make_node("healthy"),
            make_node("busy"),
            make_node("bad", online=False),
            make_node("disk-low", disk_free_mb=16),
        ]
        pool = self.make_pool(
            nodes,
            sre_reporter=reporter,
            max_slots={"healthy": 2, "busy": 1, "bad": 2, "disk-low": 2},
        )
        # Occupy the only slot on 'busy' so its sole issue is 'slots_full'.
        pool._active["busy"] = {0}

        # Default doctor() with notify_on_doctor=False is 100% backward compatible.
        baseline = pool.doctor()
        self.assertTrue(baseline["ok"])
        self.assertEqual(baseline["ready"], 1)
        self.assertEqual(baseline["total"], 4)
        self.assertEqual(baseline["summary"], "1/4 compute nodes ready")
        self.assertNotIn("sre_alerts", baseline)
        self.assert_no_more_alerts()

        # doctor(notify_sre=True) reports 'bad' and 'disk-low' ONLY (skipping 'healthy' and 'busy').
        lock_free_during_doctor = []
        orig_doc = reporter.report_doctor_issues

        def wrapped_doc(*args, **kwargs):
            acquired = pool._lock.acquire(blocking=False)
            if acquired:
                pool._lock.release()
            lock_free_during_doctor.append(acquired)
            return orig_doc(*args, **kwargs)

        with patch.object(reporter, "report_doctor_issues", side_effect=wrapped_doc):
            notified = pool.doctor(notify_sre=True)

        self.assertEqual(lock_free_during_doctor, [True])
        self.assertEqual(notified["ok"], baseline["ok"])
        self.assertEqual(notified["ready"], baseline["ready"])
        self.assertEqual(notified["total"], baseline["total"])
        self.assertEqual(notified["summary"], baseline["summary"])
        self.assertEqual(notified["nodes"], baseline["nodes"])
        self.assertIn("sre_alerts", notified)
        self.assertEqual(len(notified["sre_alerts"]), 2)
        self.assertTrue(all(item["ok"] for item in notified["sre_alerts"]))

        alerts = [self.take_alert(), self.take_alert()]
        self.assert_no_more_alerts()
        self.assertEqual([a["host_name"] for a in alerts], ["edge-bad", "disk-low"])
        self.assertTrue(all(a["symptom_class"] == "compute.doctor_unhealthy" for a in alerts))
        self.assertEqual(alerts[0]["labels"]["issues"], "offline")
        self.assertEqual(alerts[1]["labels"]["issues"], "insufficient_disk")

    def test_doctor_slots_full_only_and_config_notify_on_doctor_semantics(self) -> None:
        # Only a slots_full node -> ok=False, notify_sre=True sends 0 alerts and keeps ok=False & sre_alerts=[].
        reporter_off = self.make_reporter(notify_on_doctor=False)
        busy_only = self.make_pool([make_node("busy")], sre_reporter=reporter_off, max_slots={"busy": 1})
        busy_only._active["busy"] = {0}
        report = busy_only.doctor(notify_sre=True)
        self.assertFalse(report["ok"])
        self.assertEqual(report["sre_alerts"], [])
        self.assert_no_more_alerts()

        # When notify_on_doctor=True, default doctor() reports unhealthy nodes automatically,
        # while doctor(notify_sre=False) explicitly suppresses reporting.
        reporter_on = self.make_reporter(notify_on_doctor=True)
        pool_on = self.make_pool(
            [make_node("bad", online=False)],
            sre_reporter=reporter_on,
        )
        suppressed = pool_on.doctor(notify_sre=False)
        self.assertFalse(suppressed["ok"])
        self.assertNotIn("sre_alerts", suppressed)
        self.assert_no_more_alerts()

        auto_report = pool_on.doctor()
        self.assertFalse(auto_report["ok"])
        self.assertIn("sre_alerts", auto_report)
        self.assertEqual(len(auto_report["sre_alerts"]), 1)
        self.assertTrue(auto_report["sre_alerts"][0]["ok"])
        alert = self.take_alert()
        self.assertEqual(alert["host_name"], "edge-bad")
        self.assert_no_more_alerts()

        # When notify_on_doctor=True and all nodes are healthy, default doctor() omits sre_alerts.
        healthy_pool = self.make_pool([make_node("healthy")], sre_reporter=reporter_on)
        healthy_doc = healthy_pool.doctor()
        self.assertTrue(healthy_doc["ok"])
        self.assertNotIn("sre_alerts", healthy_doc)
        self.assert_no_more_alerts()

    def test_in_flight_success_during_open_cooldown_does_not_falsely_recover(self) -> None:
        reporter = self.make_reporter()
        pool = self.make_pool([make_node("bad")], sre_reporter=reporter, circuit_cooldown_secs=120)
        status = pool.list_nodes()[0]

        with patch("hflow.compute_pool.time.time", return_value=5000.0):
            pool._trip(status, "ssh: Connection refused", repo_slug="demo", slot=0)
        self.take_alert()

        # Still inside cooldown (5050 < 5120): _mark_recovered must not close circuit or emit resolved.
        with patch("hflow.compute_pool.time.time", return_value=5050.0):
            pool._mark_recovered(status, repo_slug="demo", slot=1)
        self.assertIn("bad", pool._tripped_hosts)
        self.assertGreater(pool.list_nodes()[0].circuit_open_until, 5050.0)
        self.assert_no_more_alerts()

        # Once cooldown elapses (5121 >= 5120), _mark_recovered closes circuit and emits resolved.
        with patch("hflow.compute_pool.time.time", return_value=5121.0):
            pool._mark_recovered(status, repo_slug="demo", slot=1)
        self.assertNotIn("bad", pool._tripped_hosts)
        self.assertEqual(pool.list_nodes()[0].circuit_open_until, 0.0)
        self.assertEqual(self.take_alert()["status"], "resolved")
        self.assert_no_more_alerts()

    def test_doctor_accepts_non_dict_or_pre_serialized_results_safely(self) -> None:
        fake_reporter = Mock(spec=SreReporter)
        fake_reporter.current_config.return_value = {"notify_on_doctor": False}
        fake_reporter.report_doctor_issues.return_value = [
            SreAlertResult(ok=False, skipped=True, reason="disabled"),
        ]
        pool = self.make_pool([make_node("bad", online=False)], sre_reporter=fake_reporter)
        report = pool.doctor(notify_sre=True)
        self.assertFalse(report["ok"])
        self.assertEqual(
            report["sre_alerts"],
            [SreAlertResult(ok=False, skipped=True, reason="disabled").to_dict()],
        )


if __name__ == "__main__":
    unittest.main()
