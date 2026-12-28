"""Offline tests for compute routing, test partitioning, and workspace transfer."""

from concurrent.futures import ThreadPoolExecutor
import io
import os
from pathlib import Path
import shlex
import shutil
import time
import signal
import subprocess
import tarfile
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from hflow.compute_pool import (
    ComputePool,
    build_rerun_command,
    build_sharded_commands,
    committed_paths,
    discover_shardable_targets,
    extract_failed_targets,
)
from hflow.contracts import ComputeRunResult, FleetNode, UiVerifyPolicy


def node(alias, **overrides):
    return FleetNode(**{
        "id": f"id-{alias}",
        "host_alias": alias,
        "online": True,
        "ncpu": 8,
        "mem_free_mb": 16384,
        "disk_free_mb": 65536,
        **overrides,
    })


def completed(code=0, stdout="", stderr=""):
    return subprocess.CompletedProcess([], code, stdout, stderr)


class OfflinePoolTests(unittest.TestCase):
    def setUp(self):
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.root = Path(temp_dir.name).resolve()
        config_env = patch.dict(os.environ)
        config_env.start()
        self.addCleanup(config_env.stop)
        for key in ("HFLOW_COMPUTE_POOL", "HFLOW_VERIFY_HOST", "HFLOW_UI_HOST"):
            os.environ.pop(key, None)
        os.environ["HFLOW_HOME"] = str(self.root / "hflow-home")

    def make_pool(self, nodes, run_cmd=None, **config):
        return ComputePool(
            nodes=nodes,
            run_cmd=run_cmd,
            config={"compute_pool": {"enabled": True, "fallback_local": False, **config}},
        )

    def make_test_files(self, *files):
        for rel in files:
            path = self.root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("invalid code that discovery must never import\n", encoding="utf-8")


class TargetHelperTests(OfflinePoolTests):
    def test_extracts_ordered_unique_targets_from_supported_reporters(self):
        output = "\n".join((
            "FAIL: test_old (pkg.test_widget.WidgetTests)",
            "ERROR: test_new (pkg.test_widget.WidgetTests.test_new)",
            "\x1b[31mFAILED tests/test_api.py::test_post[param]\x1b[0m - AssertionError",
            " FAIL  tests/menu.test.tsx (1 test | 1 failed)",
            "  1) [chromium] › tests/e2e/account.spec.ts:14:3 › set password",
            "FAIL: test_old (pkg.test_widget.WidgetTests)",
            "  2) [webkit] › tests/e2e/account.spec.ts:14:3 › set password",
            "FAILED tests/test_api.py::test_post[param] - AssertionError",
            "Time: 1.23 seconds",
        ))
        expected = [
            "pkg.test_widget.WidgetTests.test_old",
            "pkg.test_widget.WidgetTests.test_new",
            "tests/test_api.py::test_post[param]",
            "tests/menu.test.tsx",
            "tests/e2e/account.spec.ts:14",
        ]
        self.assertEqual(extract_failed_targets(output), expected)
        self.assertEqual(extract_failed_targets(output, max_targets=2), expected[:2])
        self.assertEqual(extract_failed_targets(output, max_targets=0), [])
        self.assertEqual(extract_failed_targets("12 passed"), [])

    def test_rerun_replaces_broad_selectors_and_keeps_runner_options(self):
        cases = (
            (
                "python3 -m unittest discover -s tests -p 'test_*.py' -v",
                "tests.test_sample.Example.test_first",
                ["python3", "-m", "unittest"],
                "-v",
                ("discover", "-s", "-p"),
            ),
            (
                "pytest -x tests/unit", "tests/unit/test_sample.py::test_case[one]",
                ["pytest"], "-x", ("tests/unit",),
            ),
            (
                "npx jest --runInBand tests/unit", "tests/unit/sample.test.js",
                ["npx", "jest"], "--runInBand", ("tests/unit",),
            ),
            (
                "npx vitest run --reporter=dot tests/unit", "tests/unit/sample.test.ts",
                ["npx", "vitest", "run"], "--reporter=dot", ("tests/unit",),
            ),
            (
                "npx playwright test --project=chromium tests/e2e", "tests/e2e/menu.spec.ts:4",
                ["npx", "playwright", "test"], "--project=chromium", ("tests/e2e",),
            ),
        )
        for command, target, prefix, flag, removed in cases:
            with self.subTest(command=command):
                rerun = build_rerun_command(command, [target, target])
                self.assertIsNotNone(rerun)
                argv = shlex.split(rerun)
                if argv[0].startswith("PYTHONPATH="):
                    argv.pop(0)
                self.assertEqual(argv[:len(prefix)], prefix)
                self.assertIn(flag, argv)
                if prefix[:2] in (["npx", "vitest"], ["npx", "playwright"]):
                    self.assertNotIn("--", argv)
                if prefix[1:2] == ["playwright"]:
                    pattern, _, line = argv[-1].rpartition(":")
                    path, _, expected_line = target.rpartition(":")
                    self.assertEqual(line, expected_line)
                    self.assertEqual(argv.count(argv[-1]), 1)
                    self.assertRegex(f"/workspace/{path}", pattern)
                    self.assertNotRegex(f"/workspace/old-{path}", pattern)
                else:
                    self.assertEqual(argv.count(target), 1)
                self.assertTrue(all(item not in argv for item in removed), argv)

    def test_arbitrary_shell_is_not_rewritten(self):
        for command in ("make verify", "pytest tests | tee report", "pytest tests; make lint", "pytest $(cat files)"):
            with self.subTest(command=command):
                self.assertIsNone(build_rerun_command(command, ["tests/test_sample.py"]))
                self.assertEqual(build_sharded_commands(str(self.root), command, 2), [])
        self.assertIsNone(build_rerun_command("pytest", []))

    def test_discovery_honors_unittest_pattern_pytest_scope_and_js_runners(self):
        self.make_test_files(
            "suite/check_a.py", "suite/check_b.py", "suite/test_ignored.py",
            "tests/unit/test_alpha.py", "tests/unit/beta_test.py", "tests/unit/helper.py",
            "tests/other/test_out_of_scope.py", "tests/browser/login.spec.ts",
            "tests/js/widget.test.tsx", "node_modules/pkg/test_skip.py",
            "node_modules/pkg/skip.spec.ts", ".venv/lib/test_skip.py",
        )
        cases = (
            ("python3 -m unittest discover -s suite -p 'check_*.py'", "unittest", {
                "suite/check_a.py", "suite/check_b.py",
            }),
            ("pytest tests/unit -q", "pytest", {"tests/unit/test_alpha.py", "tests/unit/beta_test.py"}),
            ("npx playwright test tests/browser", "playwright", {"tests/browser/login.spec.ts"}),
            ("npx vitest run tests/js", "vitest", {"tests/js/widget.test.tsx"}),
            ("npx jest tests/js", "jest", {"tests/js/widget.test.tsx"}),
        )
        for command, runner, expected in cases:
            with self.subTest(command=command):
                kind, targets = discover_shardable_targets(str(self.root), command)
                self.assertEqual(kind, runner)
                self.assertCountEqual(targets, expected)
        _, targets = discover_shardable_targets(str(self.root), "pytest")
        self.assertIn("suite/test_ignored.py", targets)
        self.assertFalse(any("test_skip.py" in target for target in targets), targets)

    def test_distribution_is_balanced_and_preserves_all_targets(self):
        files = [f"tests/test_{name}.py" for name in ("a", "b", "c", "d", "with space")]
        self.make_test_files(*files)
        shards = build_sharded_commands(str(self.root), "pytest -q tests", 3)
        self.assertEqual(len({shard_id for shard_id, _ in shards}), 3)
        options = [[item for item in shlex.split(command) if item != "--"] for _, command in shards]
        self.assertTrue(all(argv[:2] == ["pytest", "-q"] for argv in options), options)
        self.assertEqual(sorted(len(argv[2:]) for argv in options), [1, 2, 2])
        self.assertCountEqual([item for argv in options for item in argv[2:]], files)
        self.assertEqual(len(build_sharded_commands(str(self.root), "pytest tests", 20)), len(files))

    def test_filter_that_can_make_a_shard_empty_keeps_the_original_command(self):
        self.make_test_files("tests/test_a.py", "tests/test_b.py")
        self.assertEqual(build_sharded_commands(str(self.root), "pytest -k single_case tests", 2), [])
        self.assertIsNotNone(build_rerun_command("pytest -k single_case", ["tests/test_a.py::single_case"]))

    def test_chain_preserves_independent_check_without_duplicating_it(self):
        self.make_test_files("tests/test_a.py", "tests/test_b.py", "tests/browser/login.spec.ts")
        shards = build_sharded_commands(
            str(self.root), "pytest tests/test_a.py tests/test_b.py && npx playwright test tests/browser && make lint", 6,
        )
        self.assertGreaterEqual(len(shards), 2)
        commands = "\n".join(command.replace(r"\.", ".") for _, command in shards)
        for item in ("tests/test_a.py", "tests/test_b.py", "tests/browser/login.spec.ts", "make lint"):
            self.assertEqual(commands.count(item), 1, commands)

    @unittest.skipUnless(shutil.which("sh"), "requires a shell")
    def test_unittest_shards_run_modules_under_the_original_discovery_root(self):
        self.make_test_files("suite/check_a.py", "suite/sub/__init__.py", "suite/sub/check_b.py")
        (self.root / "suite/sub/__init__.py").write_text("", encoding="utf-8")
        for name in ("check_a", "sub/check_b"):
            (self.root / "suite" / f"{name}.py").write_text(
                "import unittest\nclass TestCase(unittest.TestCase):\n    def test_sample(self):\n        pass\n",
                encoding="utf-8",
            )
        commands = build_sharded_commands(str(self.root), "python3 -m unittest discover -s suite -p 'check_*.py'", 2)
        self.assertEqual(len(commands), 2)
        for _, command in commands:
            result = subprocess.run(
                ["sh", "-c", command], cwd=self.root, capture_output=True, text=True, timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("Ran 1 test", result.stderr)


class RoutingTests(OfflinePoolTests):
    def without_git_repo(self, run):
        def dispatch(argv, **kwargs):
            if argv[0] == "git":
                return completed(1)
            return run(argv, **kwargs)

        return dispatch

    def test_selection_honors_resources_capabilities_allow_and_deny_lists(self):
        nodes = [
            node("linux", ncpu=4, load1=1, capabilities=["playwright"]),
            node("fast", ncpu=16, load1=8, capabilities=["playwright"]),
            node("darwin", os="darwin", mem_free_mb=8192, capabilities=["playwright", "gui"]),
            node("deny-one", ncpu=32, capabilities=["playwright"]),
            node("low-mem", mem_free_mb=511, capabilities=["playwright"]),
            node("low-disk", disk_free_mb=511, capabilities=["playwright"]),
            node("offline", online=False, capabilities=["playwright"]),
            node("unlisted", capabilities=["playwright"]),
        ]
        pool = self.make_pool(
            nodes, hosts=[host.host_alias for host in nodes if host.host_alias != "unlisted"],
            exclude_hosts=["deny-*"], min_free_mem_mb=512, min_free_disk_mb=512,
            max_slots={"fast": 3},
        )
        statuses = {status.host_alias: status for status in pool.list_nodes()}
        self.assertEqual(statuses["linux"].max_slots, 2)
        self.assertEqual(statuses["fast"].max_slots, 3)
        self.assertEqual(statuses["darwin"].max_slots, 1)
        self.assertEqual(pool.select_node(required_capabilities=["gui"]).host_alias, "darwin")
        best = pool.select_node(required_capabilities=["playwright"], exclude_hosts=["dar*"])
        self.assertEqual(best.host_alias, "linux")
        best = pool.select_node(preferred_host="fast", required_capabilities=["playwright"])
        self.assertEqual(best.host_alias, "fast")
        self.assertIsNone(pool.select_node(required_capabilities=["missing"]))
        self.assertIsNone(pool.select_node(exclude_hosts=["linux", "fast", "darwin"]))

    def test_doctor_reports_capacity_and_issues_on_configured_remote_nodes(self):
        entries = [
            node("ws", executor_kind="ssh_wsl", arch="arm64", wsl_distro="ExampleLinux", capabilities=["playwright"]),
            node("offline", online=False),
            node("disk-small", disk_free_mb=32),
            node("deny-one"),
        ]
        pool = self.make_pool(None, exclude_hosts=["deny-*"])
        with patch("hflow.fleet.probe_fleet", return_value=entries) as probe:
            doctor = pool.doctor()
        self.assertFalse(probe.call_args.kwargs["include_local"])
        self.assertIn("summary", doctor)
        statuses = {entry["host_alias"]: entry for entry in doctor["nodes"]}
        self.assertEqual(set(statuses), {"ws", "offline", "disk-small"})
        self.assertEqual(statuses["ws"]["arch"], "arm64")
        self.assertEqual(statuses["ws"]["wsl_distro"], "ExampleLinux")
        self.assertEqual(statuses["ws"]["capabilities"], ["playwright"])
        self.assertEqual(statuses["ws"]["max_slots"], 4)
        self.assertTrue(statuses["offline"]["issues"])
        self.assertTrue(statuses["disk-small"]["issues"])

    def test_environment_failures_retry_open_circuit_and_release_slots(self):
        attempted = []

        def run(argv, **_kwargs):
            host = argv[-2]
            attempted.append(host)
            if host == "bad":
                return completed(255, stderr="ssh: Connection refused")
            return completed(stdout="passed while testing the 'No space left on device' diagnostic")

        pool = self.make_pool([node("bad"), node("good")], self.without_git_repo(run))
        with patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}):
            result = pool.run_command("pytest -q", str(self.root), preferred_host="bad")
            self.assertTrue(result.ok, result)
            self.assertEqual(result.host, "good")
            self.assertEqual(attempted, ["bad", "good"])
            self.assertEqual(pool.select_node(preferred_host="bad").host_alias, "good")
        statuses = {entry.host_alias: entry for entry in pool.list_nodes()}
        self.assertGreater(statuses["bad"].circuit_open_until, 0)
        self.assertTrue(statuses["bad"].last_error)
        self.assertTrue(all(entry.active_slots == 0 for entry in statuses.values()), statuses)
        with patch("hflow.compute_pool.time.time", return_value=statuses["bad"].circuit_open_until + 1):
            self.assertEqual(pool.select_node(preferred_host="bad").host_alias, "bad")

    def test_real_verify_failure_keeps_host_healthy_and_records_failed_targets(self):
        run = Mock(return_value=completed(
            1, stderr="FAILED tests/test_api.py::test_save - OSError: No space left on device\n",
        ))
        pool = self.make_pool([node("first"), node("second")], self.without_git_repo(run), fallback_local=True)
        with patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}):
            result = pool.run_command("pytest", str(self.root), check_id="unit")
        self.assertFalse(result.ok)
        self.assertEqual(result.status, "fail")
        self.assertEqual(result.failure_domain, "verify_fail")
        self.assertEqual(result.failed_targets, ["tests/test_api.py::test_save"])
        self.assertEqual(run.call_count, 1)
        self.assertEqual(pool.select_node().host_alias, "first")
        record = pool.to_verify_result(result, check_id="unit", command="pytest", subject_sha="a" * 40)
        self.assertEqual(record.failed_targets, result.failed_targets)
        self.assertEqual(record.failure_domain, result.failure_domain)
        self.assertEqual(record.host, result.host)

    def test_sync_and_missing_executable_failures_can_fall_back_locally(self):
        exercised = []

        def run(argv, **kwargs):
            if argv[0] == "ssh":
                exercised.append(argv[-2])
                return completed(127, stderr="sh: no-such-command: command not found")
            exercised.append("local")
            self.assertEqual(kwargs.get("cwd"), str(self.root))
            return completed(stdout="local check output")

        def sync(status, *_args, **_kwargs):
            if status.host_alias == "bad-sync":
                return {"ok": False, "error": "No space left on device"}
            return {"ok": True, "remote_dir": "~/workspace"}

        pool = self.make_pool([node("bad-sync"), node("bad-tools")], self.without_git_repo(run))
        with patch.object(pool, "sync_workspace", side_effect=sync):
            result = pool.run_command("pytest", str(self.root), fallback_local=True)
            self.assertTrue(result.ok, result)
            self.assertEqual(result.host, "local")
            self.assertIn("local check output", result.output_tail)
            self.assertEqual(exercised, ["bad-tools", "local"])
            self.assertTrue(all(status.circuit_open_until > 0 for status in pool.list_nodes()))
            without_fallback = pool.run_command("pytest", str(self.root), fallback_local=False)
            self.assertEqual(without_fallback.failure_domain, "remote_env_error")
            self.assertEqual(exercised, ["bad-tools", "local"])

    def test_sharded_verification_spreads_concurrent_shards_and_aggregates_failures(self):
        self.make_test_files("tests/test_a.py", "tests/test_b.py", "tests/test_c.py")
        barrier = threading.Barrier(2, timeout=5)
        runtime = []

        def run(argv, **_kwargs):
            host, script = argv[-2:]
            runtime.append(host)
            barrier.wait()
            if "tests/test_a.py" in script:
                return completed(1, stdout="FAILED tests/test_a.py::test_one - AssertionError")
            return completed(stdout="other shard passed")

        pool = self.make_pool(
            [node("fast", ncpu=32), node("slow", ncpu=4)], self.without_git_repo(run),
            max_slots={"fast": 1, "slow": 1},
        )
        with patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}):
            result = pool.run_sharded_verification("pytest -q tests", str(self.root), max_shards=2)
        self.assertCountEqual(runtime, ["fast", "slow"])
        self.assertEqual(len(result.shard_results), 2)
        self.assertFalse(result.ok)
        self.assertEqual(result.status, "fail")
        self.assertEqual(result.failure_domain, "verify_fail")
        self.assertEqual(result.failed_targets, ["tests/test_a.py::test_one"])
        self.assertIn("other shard passed", result.output_tail)
        self.assertTrue(all(status.active_slots == 0 for status in pool.list_nodes()))

    def test_concurrent_users_get_distinct_slots_on_the_same_node(self):
        running = threading.Barrier(3, timeout=5)
        release = threading.Event()
        slots = []

        def run(_argv, **_kwargs):
            running.wait()
            if not release.wait(timeout=5):
                raise TimeoutError("concurrency test timed out")
            return completed()

        def sync(_status, _work_dir, *, slot, **_kwargs):
            slots.append(slot)
            return {"ok": True, "remote_dir": f"~/workspace/{slot}"}

        pool = self.make_pool([node("local-fixture")], self.without_git_repo(run), max_slots={"local-fixture": 2})
        with patch.object(pool, "sync_workspace", side_effect=sync), ThreadPoolExecutor(max_workers=2) as callers:
            runs = [callers.submit(pool.run_command, "true", str(self.root)) for _ in range(2)]
            try:
                running.wait()
                self.assertEqual(len(set(slots)), 2, slots)
                self.assertEqual(pool.list_nodes()[0].active_slots, 2)
                self.assertIsNone(pool.select_node())
            finally:
                release.set()
            self.assertTrue(all(run.result().ok for run in runs))
        self.assertEqual(pool.list_nodes()[0].active_slots, 0)

    def test_max_shards_one_keeps_original_verification(self):
        pool = self.make_pool([node("one"), node("two")])
        command = "python3 -m unittest discover -s tests"
        with patch.object(pool, "run_command", return_value=ComputeRunResult(ok=True, status="pass")) as run:
            result = pool.run_sharded_verification(command, str(self.root), max_shards=1)
        self.assertTrue(result.ok)
        self.assertEqual(run.call_count, 1)
        self.assertEqual(run.call_args.args[:2], (command, str(self.root)))

    def test_wsl_runner_forwards_distro_and_streams_script_to_ssh_helper(self):
        command = "printf %s wsl-dispatch"
        ssh_argv = ["ssh", "--", "wsl-fixture", "wrapped-shell"]
        run = Mock(return_value=completed(stdout="wsl-dispatch"))
        pool = self.make_pool(
            [node("wsl-fixture", executor_kind="ssh_wsl")], self.without_git_repo(run),
            host_wsl_distros={"wsl-fixture": "ExampleLinux"},
        )
        with patch("hflow.fleet.ssh_argv_for_node", create=True, return_value=ssh_argv) as helper, \
                patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}):
            result = pool.run_command(command, str(self.root))
        self.assertTrue(result.ok, result)
        helper.assert_called_once_with("wsl-fixture", "exec /bin/sh -s", wsl_distro="ExampleLinux", control_master=True)
        self.assertEqual(run.call_args.args[0], ssh_argv)
        self.assertIn(command.encode(), run.call_args.kwargs["input"])


    def _git(self, *args):
        return subprocess.run(
            ["git", "-C", str(self.root), *args], check=True, capture_output=True, text=True,
        )

    def _init_repo(self):
        self._git("init", "-q")
        self._git("config", "user.email", "pool@example.com")
        self._git("config", "user.name", "pool")

    def test_dirty_head_is_not_reported_as_a_remote_pass(self):
        self._init_repo()
        (self.root / "README.md").write_text("one\n", encoding="utf-8")
        self._git("add", "README.md")
        self._git("commit", "-qm", "init")
        (self.root / "NEW.txt").write_text("dirty\n", encoding="utf-8")
        calls = []

        def run(argv, **kwargs):
            calls.append(argv)
            return completed()

        pool = self.make_pool([node("builder")], self.without_git_repo(run))
        refused = pool.run_command("test -f NEW.txt", str(self.root), fallback_local=False)
        self.assertFalse(refused.ok)
        self.assertEqual(refused.failure_domain, "dirty_worktree")
        self.assertEqual(calls, [])
        local = pool.run_command("test -f NEW.txt", str(self.root), fallback_local=True)
        self.assertTrue(local.ok, local)
        self.assertEqual(local.host, "local")
        self.assertTrue(calls)
        self.assertNotEqual(calls[0][0], "ssh")

    def test_remote_shards_skip_paths_absent_from_the_checkout(self):
        self._init_repo()
        self.make_test_files("tests/test_a.py", "tests/test_c.py")
        self._git("add", "tests")
        self._git("commit", "-qm", "base")
        old = self._git("rev-parse", "HEAD").stdout.strip()
        self.make_test_files("tests/test_b.py")
        self._git("add", "tests/test_b.py")
        self._git("commit", "-qm", "add b")
        recorded = []

        def run_command(command, _work_dir, **_kwargs):
            recorded.append(command)
            return ComputeRunResult(ok=True, status="pass", host="builder")

        pool = self.make_pool([node("fast"), node("slow")], max_slots={"fast": 1, "slow": 1})
        with patch.object(pool, "run_command", side_effect=run_command):
            pool.run_sharded_verification("pytest -q tests", str(self.root), subject_sha=old, max_shards=2)
        self.assertGreaterEqual(len(recorded), 2)
        self.assertTrue(any("test_a.py" in command for command in recorded))
        self.assertFalse(any("test_b.py" in command for command in recorded))

    def test_remote_env_error_outranks_a_failing_shard(self):
        self.make_test_files("tests/test_a.py", "tests/test_b.py")

        def run_command(command, _work_dir, **_kwargs):
            if "test_a.py" in command:
                return ComputeRunResult(
                    ok=False, status="fail", host="fast", failure_domain="verify_fail",
                    failed_targets=["tests/test_a.py::test_one"],
                )
            return ComputeRunResult(
                ok=False, status="error", host="slow", failure_domain="remote_env_error",
                output_tail="ssh down",
            )

        pool = self.make_pool([node("fast"), node("slow")], max_slots={"fast": 1, "slow": 1})
        with patch.object(pool, "run_command", side_effect=run_command):
            result = pool.run_sharded_verification("pytest -q tests", str(self.root), max_shards=2)
        self.assertFalse(result.ok)
        self.assertEqual(result.status, "error")
        self.assertEqual(result.failure_domain, "remote_env_error")

    def test_busy_slot_waits_instead_of_remote_env_error(self):
        started = threading.Event()
        release = threading.Event()

        def run(_argv, **_kwargs):
            started.set()
            if not release.wait(5):
                raise TimeoutError("holder was not released")
            return completed()

        pool = self.make_pool([node("only")], self.without_git_repo(run), max_slots={"only": 1})
        with patch.object(pool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/workspace"}), \
                ThreadPoolExecutor(max_workers=2) as callers:
            first = callers.submit(
                pool.run_command, "true", str(self.root), fallback_local=False, timeout_secs=3,
            )
            self.assertTrue(started.wait(5))
            second = callers.submit(
                pool.run_command, "true", str(self.root), fallback_local=False, timeout_secs=3,
            )
            time.sleep(0.2)
            self.assertFalse(second.done())
            release.set()
            self.assertTrue(first.result(timeout=5).ok)
            waited = second.result(timeout=5)
        self.assertTrue(waited.ok, waited)
        self.assertNotEqual(waited.failure_domain, "remote_env_error")


@unittest.skipUnless(shutil.which("git") and shutil.which("sh"), "requires Git and a shell")
class WorkspaceTransferTests(OfflinePoolTests):
    def setUp(self):
        super().setUp()
        self.work_dir = self.root / "test-project"
        self.work_dir.mkdir()
        self.remote_home = self.root / "remote-home"
        self.remote_home.mkdir()
        self.remote_tmp = self.remote_home / "tmp"
        self.remote_tmp.mkdir()
        self.git_env = {**os.environ, "HOME": str(self.remote_home), "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull}
        for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
            self.git_env.pop(key, None)
        self.git("init", "-q")
        self.git("config", "user.name", "Compute Pool Test")
        self.git("config", "user.email", "compute@example.invalid")
        self.host = node("local-ssh-fixture")
        self.uploads = []
        self.pool = self.make_pool([self.host], Mock(side_effect=self.run_through_local_shell))

    def git(self, *args, repo=None):
        return subprocess.run(
            ["git", "-C", str(repo or self.work_dir), *args],
            env=self.git_env, timeout=45, check=True, capture_output=True, text=True,
        ).stdout.strip()

    def snapshot(self, contents):
        (self.work_dir / "app.txt").write_text(contents, encoding="utf-8")
        self.git("add", "app.txt")
        self.git("commit", "-qm", "update snapshot")
        return self.git("rev-parse", "HEAD")

    def run_through_local_shell(self, argv, *, timeout=None, input=None, **kwargs):
        env = {**self.git_env, "TMPDIR": str(self.remote_tmp), **(kwargs.get("env") or {})}
        if argv[0] == "ssh":
            if input and isinstance(input, bytes) and input.startswith(b"# v"):
                self.uploads.append(input)
            argv = ["sh", "-c", argv[-1]]
        return subprocess.run(
            argv, cwd=kwargs.get("cwd"), env=env, input=input,
            capture_output=True, timeout=max(timeout or 0, 45),
        )

    def slot_dir(self, number=0):
        return next((self.remote_home / ".hflow-compute").glob(f"*/slot-{number}"))

    def test_first_sync_then_delta_and_same_commit_keep_slot_warm_and_clean(self):
        old_sha = self.snapshot("old snapshot")
        tip_sha = self.snapshot("new snapshot")
        (self.work_dir / "app.txt").write_text("uncommitted local data", encoding="utf-8")
        first = self.pool.sync_workspace(self.host, str(self.work_dir), subject_sha=old_sha, slot=1)
        self.assertTrue(first.get("ok"), first)
        slot = self.slot_dir(1)
        self.assertEqual(self.git("rev-parse", "HEAD", repo=slot), old_sha)
        self.assertEqual((slot / "app.txt").read_text(encoding="utf-8"), "old snapshot")
        (slot / "scratch.tmp").touch()
        for name in ("node_modules", ".venv", "target", ".pytest_cache"):
            directory = slot / name
            directory.mkdir()
            (directory / "warm.txt").write_text("keep", encoding="utf-8")

        second = self.pool.sync_workspace(self.host, str(self.work_dir), subject_sha=tip_sha, slot=1)
        self.assertTrue(second.get("ok"), second)
        self.assertEqual(second["base_sha"], old_sha)
        self.assertEqual(self.git("rev-parse", "HEAD", repo=slot), tip_sha)
        self.assertEqual((slot / "app.txt").read_text(encoding="utf-8"), "new snapshot")
        self.assertFalse((slot / "scratch.tmp").exists())
        for name in ("node_modules", ".venv", "target", ".pytest_cache"):
            self.assertTrue((slot / name / "warm.txt").is_file(), name)
        again = self.pool.sync_workspace(self.host, str(self.work_dir), subject_sha=tip_sha, slot=1)
        self.assertTrue(again.get("ok"), again)
        self.assertFalse(again["transferred"])
        self.assertEqual(len(self.uploads), 2)
        self.assertIn(f"-{old_sha} ".encode(), self.uploads[-1].split(b"\n\n", 1)[0])

        rewind = self.pool.sync_workspace(self.host, str(self.work_dir), subject_sha=old_sha, slot=1)
        self.assertTrue(rewind.get("ok"), rewind)
        self.assertEqual(rewind["base_sha"], "")
        self.assertEqual(self.git("rev-parse", "HEAD", repo=slot), old_sha)
        self.assertEqual(len(self.uploads), 3)
        self.assertNotIn(f"-{tip_sha} ".encode(), self.uploads[-1].split(b"\n\n", 1)[0])

    def test_same_commit_can_keep_build_outputs_and_new_commit_still_cleans(self):
        old_sha = self.snapshot("old snapshot")
        tip_sha = self.snapshot("new snapshot")

        def sync(sha, **options):
            result = self.pool.sync_workspace(self.host, str(self.work_dir), subject_sha=sha, **options)
            self.assertTrue(result.get("ok"), result)

        def build():
            (slot / "dist").mkdir(exist_ok=True)
            (slot / "dist" / "out.js").write_text("built", encoding="utf-8")
            (slot / "app.tsbuildinfo").write_text("{}", encoding="utf-8")

        sync(old_sha)
        slot = self.slot_dir()
        for options in ({"clean_untracked": False}, {"preserve_build_outputs": True}):
            with self.subTest(options=options):
                build()
                (slot / "app.txt").write_text("modified by a check", encoding="utf-8")
                sync(old_sha, **options)
                self.assertTrue((slot / "dist" / "out.js").is_file())
                self.assertTrue((slot / "app.tsbuildinfo").is_file())
                self.assertEqual((slot / "app.txt").read_text(encoding="utf-8"), "old snapshot")

        build()
        sync(old_sha)
        self.assertFalse((slot / "dist").exists())
        self.assertFalse((slot / "app.tsbuildinfo").exists())

        for sha in (tip_sha, old_sha):  # forward delta, then rewind
            with self.subTest(sha=sha):
                build()
                sync(sha, clean_untracked=False, preserve_build_outputs=True)
                self.assertFalse((slot / "dist").exists())
                self.assertFalse((slot / "app.tsbuildinfo").exists())

    def test_sequential_checks_share_build_outputs_only_when_requested(self):
        sha = self.snapshot("chained checks")
        options = {"subject_sha": sha, "fallback_local": False}
        first = self.pool.run_command("mkdir dist && touch dist/out.js", str(self.work_dir), **options)
        self.assertTrue(first.ok, first)
        kept = self.pool.run_command(
            "test -f dist/out.js", str(self.work_dir), clean_untracked=False, **options,
        )
        self.assertTrue(kept.ok, kept)
        sharded = self.pool.run_sharded_verification(
            "test -f dist/out.js", str(self.work_dir), preserve_build_outputs=True, **options,
        )
        self.assertTrue(sharded.ok, sharded)
        cleaned = self.pool.run_command("test -f dist/out.js", str(self.work_dir), **options)
        self.assertEqual(cleaned.status, "fail", cleaned)

    def test_warm_slot_affinity_breaks_a_tie_between_idle_hosts(self):
        sha = self.snapshot("workspace affinity")
        other_host = node("larger-cold-fixture", ncpu=16)
        pool = self.make_pool([self.host, other_host], Mock(side_effect=self.run_through_local_shell))
        self.assertEqual(pool.select_node().host_alias, other_host.host_alias)
        sync = pool.sync_workspace(self.host, str(self.work_dir), subject_sha=sha)
        self.assertTrue(sync.get("ok"), sync)
        self.assertEqual(pool.select_node(repo_slug=sync["repo_slug"]).host_alias, self.host.host_alias)
        self.assertEqual(pool.select_node(repo_slug="unrelated").host_alias, other_host.host_alias)

    def test_remote_command_receives_port_path_and_explicit_environment(self):
        sha = self.snapshot("read through remote slot")
        env_value = "quoted 'value' with $HOME"
        result = self.pool.run_command(
            'test "$PORT" -gt 0 && printf "%s\n%s\n%s\n" "$EXTRA" "$PATH" "$NODE_PATH" && cat app.txt',
            str(self.work_dir), subject_sha=sha, env={"EXTRA": env_value},
        )
        self.assertTrue(result.ok, result)
        self.assertEqual(result.host, self.host.host_alias)
        self.assertIn(env_value, result.output)
        self.assertIn(str(self.remote_home / ".local/bin"), result.output)
        self.assertIn(str(self.remote_home / ".hflow-tools/pw/node_modules"), result.output)
        self.assertIn("read through remote slot", result.output)

    @unittest.skipUnless(os.name == "posix" and shutil.which("ps"), "requires POSIX process inspection")
    def test_remote_timeout_stops_child_process_and_releases_slot(self):
        sha = self.snapshot("timeout subject")
        pid_file = self.remote_home / "child.pid"
        result = self.pool.run_command(
            'sleep 6 >/dev/null 2>&1 & printf "%s" "$!" > "$CHILD_PID"; wait',
            str(self.work_dir), subject_sha=sha, timeout_secs=1,
            env={"CHILD_PID": str(pid_file)},
        )
        pid = int(pid_file.read_text(encoding="utf-8"))
        process = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, timeout=5)
        state = process.stdout.strip()
        if state and not state.startswith("Z"):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.assertTrue(not state or state.startswith("Z"), f"child remained in state {state}")
        self.assertEqual(result.status, "timeout")
        self.assertEqual(result.failure_domain, "timeout")
        self.assertEqual(self.pool.list_nodes()[0].active_slots, 0)

    def test_mode_a_returns_video_keyframes_telemetry_and_cleans_remote_temp_dir(self):
        sha = self.snapshot("UI capture subject")
        capture = UiVerifyPolicy(record_command="\n".join((
            'mkdir "$HFLOW_UI_VERIFY_DIR/keyframes"',
            'printf %s "$CAPTURE_TEXT" > "$HFLOW_UI_VERIFY_DIR/recording.webm"',
            'printf frame > "$HFLOW_UI_VERIFY_DIR/keyframes/first.png"',
            'printf \'{"errors":[]}\' > "$HFLOW_UI_VERIFY_DIR/telemetry.json"',
        )))
        result = self.pool.run_remote_ui_capture(
            capture, work_dir=str(self.work_dir), output_dir=self.root / "artifacts",
            subject_sha=sha, env={"CAPTURE_TEXT": "recorded"},
        )
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result["host"], self.host.host_alias)
        self.assertEqual(Path(result["video_path"]).read_bytes(), b"recorded")
        self.assertEqual([Path(path).name for path in result["keyframe_paths"]], ["first.png"])
        self.assertTrue(Path(result["telemetry_path"]).is_file())
        self.assertEqual(result["telemetry"], {"errors": []})
        self.assertEqual(list((self.remote_home / ".hflow-compute").glob(".capture-*")), [])

    def test_capture_rejects_archive_entries_outside_output_directory(self):
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w:gz") as bundle:
            entry = tarfile.TarInfo("../outside.webm")
            entry.size = 3
            bundle.addfile(entry, io.BytesIO(b"bad"))
        sha = self.snapshot("archive capture subject")
        supplied = []

        def run(argv, **kwargs):
            if argv[0] == "ssh" and "tar -czf -" in argv[-1]:
                supplied.append(True)
                return completed(stdout=archive.getvalue())
            return self.run_through_local_shell(argv, **kwargs)

        pool = self.make_pool([self.host], Mock(side_effect=run))
        result = pool.run_remote_ui_capture(
            UiVerifyPolicy(record_command="true"), work_dir=str(self.work_dir),
            output_dir=self.root / "artifacts", subject_sha=sha,
        )
        self.assertFalse(result.get("ok"), result)
        self.assertEqual(supplied, [True])
        self.assertFalse((self.root / "outside.webm").exists())

    def test_mode_b_filters_nodes_without_playwright(self):
        run = Mock()
        pool = self.make_pool([self.host], run)
        result = pool.run_remote_ui_capture(
            UiVerifyPolicy(base_url="http://127.0.0.1:8000"), work_dir=str(self.work_dir),
            output_dir=self.root / "artifacts",
        )
        self.assertFalse(result.get("ok"), result)
        self.assertTrue(result.get("reason"), result)
        run.assert_not_called()

    def test_select_node_matches_os_arch_and_macos_capability_aliases(self):
        linux_host = FleetNode(
            id="lin-box", host_alias="lin-box", os="linux", arch="x86_64",
            online=True, ncpu=8, mem_free_mb=8192, disk_free_mb=40000,
            capabilities=["python3", "playwright"],
        )
        mac_host = FleetNode(
            id="mac-box", host_alias="mac-box", os="darwin", arch="arm64",
            online=True, ncpu=8, mem_free_mb=4096, disk_free_mb=40000,
            capabilities=["python3", "gui"],
        )
        pool = self.make_pool([linux_host, mac_host], Mock())
        self.assertEqual(
            pool.select_node(required_capabilities=["linux", "x86_64", "playwright"]).host_alias,
            "lin-box",
        )
        self.assertEqual(
            pool.select_node(required_capabilities=["macos", "arm64", "gui"]).host_alias,
            "mac-box",
        )
        self.assertEqual(
            pool.select_node(required_capabilities=["darwin", "gui"]).host_alias,
            "mac-box",
        )

    def test_committed_tree_discovery_handles_quoted_paths_and_never_drops_empty_chain(self):
        # Commit two pytest files including one with spaces/unicode (which git quotes without -z),
        # and leave an untracked/ignored test file on disk that must not be sharded from disk.
        (self.work_dir / "tests").mkdir(exist_ok=True)
        (self.work_dir / "tests" / "test_alpha.py").write_text("def test_a(): pass\n", encoding="utf-8")
        (self.work_dir / "tests" / "test_space 日本.py").write_text("def test_u(): pass\n", encoding="utf-8")
        self.git("add", "tests")
        sha = self.snapshot("add quoted test path")
        # Create an untracked file in a separate dir that does not exist in HEAD.
        (self.work_dir / "extra").mkdir(exist_ok=True)
        (self.work_dir / "extra" / "test_untracked.py").write_text("def test_x(): pass\n", encoding="utf-8")

        present = committed_paths(str(self.work_dir), sha)
        self.assertIsNotNone(present)
        self.assertIn("tests/test_alpha.py", present)
        self.assertIn("tests/test_space 日本.py", present)
        self.assertNotIn("extra/test_untracked.py", present)

        shards = build_sharded_commands(str(self.work_dir), "pytest -q tests", 2, present=present)
        self.assertEqual(len(shards), 2)
        joined = " ".join(cmd for _, cmd in shards)
        self.assertIn("tests/test_alpha.py", joined)
        self.assertIn("tests/test_space 日本.py", joined)

        # If a chained command has one check with zero committed files, sharding must never
        # silently drop that check (nor inject untracked files from disk).
        chained = build_sharded_commands(
            str(self.work_dir), "pytest -q tests && pytest -q extra", 2, present=present,
        )
        chained_text = " ; ".join(cmd for _, cmd in chained)
        self.assertNotIn("extra/test_untracked.py", chained_text)
        if chained:
            self.assertIn("pytest -q extra", chained_text)

    def test_cross_instance_slot_lock_serializes_same_host_slot(self):
        sha = self.snapshot("cross instance lock subject")
        single = node("solo-box", ncpu=4)
        entered = threading.Event()
        release = threading.Event()
        active = {"count": 0, "peak": 0}
        guard = threading.Lock()

        def run(argv, **kwargs):
            if argv[0] == "ssh" and "sleep-marker" in argv[-1]:
                with guard:
                    active["count"] += 1
                    active["peak"] = max(active["peak"], active["count"])
                entered.set()
                release.wait(timeout=5)
                with guard:
                    active["count"] -= 1
                return completed(stdout="ok\n", stderr="__HFLOW_CMD_DONE__:0\n")
            return self.run_through_local_shell(argv, **kwargs)

        pool_a = self.make_pool([single], Mock(side_effect=run), max_slots={"solo-box": 1})
        pool_b = self.make_pool([single], Mock(side_effect=run), max_slots={"solo-box": 1})

        with ThreadPoolExecutor(max_workers=2) as ex:
            fut_a = ex.submit(
                pool_a.run_command, "echo sleep-marker", str(self.work_dir),
                subject_sha=sha, preferred_host="solo-box", timeout_secs=5,
            )
            self.assertTrue(entered.wait(timeout=5))
            fut_b = ex.submit(
                pool_b.run_command, "echo sleep-marker", str(self.work_dir),
                subject_sha=sha, preferred_host="solo-box", timeout_secs=5,
            )
            time.sleep(0.15)
            self.assertFalse(fut_b.done(), "second ComputePool instance must wait on cross-process flock")
            release.set()
            res_a = fut_a.result(timeout=5)
            res_b = fut_b.result(timeout=5)

        self.assertTrue(res_a.ok, res_a)
        self.assertTrue(res_b.ok, res_b)
        self.assertEqual(active["peak"], 1)

    def test_named_host_contention_waits_for_slot_release(self):
        sha = self.snapshot("named host contention")
        busy = node("box-a", ncpu=4)
        entered = threading.Event()
        release = threading.Event()

        def run(argv, **kwargs):
            if argv[0] == "ssh" and "hold-slot" in argv[-1]:
                entered.set()
                release.wait(timeout=5)
                return completed(stdout="first\n", stderr="__HFLOW_CMD_DONE__:0\n")
            return self.run_through_local_shell(argv, **kwargs)

        pool = self.make_pool([busy], Mock(side_effect=run), max_slots={"box-a": 1})
        with ThreadPoolExecutor(max_workers=2) as ex:
            first = ex.submit(
                pool.run_command, "echo hold-slot", str(self.work_dir),
                subject_sha=sha, preferred_host="box-a", timeout_secs=5,
            )
            self.assertTrue(entered.wait(timeout=5))
            second = ex.submit(
                pool.run_command, "echo second-run", str(self.work_dir),
                subject_sha=sha, preferred_host="box-a", timeout_secs=5,
            )
            time.sleep(0.12)
            self.assertFalse(second.done())
            release.set()
            res1 = first.result(timeout=5)
            res2 = second.result(timeout=5)
        self.assertTrue(res1.ok, res1)
        self.assertTrue(res2.ok, res2)

    def test_force_shard_overrides_disabled_shard_verify_config(self):
        (self.work_dir / "tests").mkdir(exist_ok=True)
        (self.work_dir / "tests" / "test_one.py").write_text("import unittest\nclass A(unittest.TestCase):\n def test_1(self): pass\n", encoding="utf-8")
        (self.work_dir / "tests" / "test_two.py").write_text("import unittest\nclass B(unittest.TestCase):\n def test_2(self): pass\n", encoding="utf-8")
        self.git("add", "tests")
        sha = self.snapshot("two unittest files")
        pool = self.make_pool(
            [node("n1", ncpu=4), node("n2", ncpu=4)],
            Mock(side_effect=self.run_through_local_shell),
            shard_verify=False,
        )
        default_res = pool.run_sharded_verification(
            "python3 -m unittest discover -s tests", str(self.work_dir), subject_sha=sha,
        )
        self.assertTrue(default_res.ok, default_res)
        self.assertEqual(default_res.shard_results, [])

        forced_res = pool.run_sharded_verification(
            "python3 -m unittest discover -s tests", str(self.work_dir), subject_sha=sha, force_shard=True,
        )
        self.assertTrue(forced_res.ok, forced_res)
        self.assertEqual(len(forced_res.shard_results), 2)

    def test_remote_ui_capture_sync_failure_sets_remote_env_error_domain(self):
        sha = self.snapshot("sync failure capture")
        pool = self.make_pool([self.host], Mock(side_effect=self.run_through_local_shell))
        with patch.object(pool, "sync_workspace", return_value={"ok": False, "error": "ssh bundle transfer failed"}):
            result = pool.run_remote_ui_capture(
                UiVerifyPolicy(record_command="true"), work_dir=str(self.work_dir),
                output_dir=self.root / "artifacts", subject_sha=sha,
            )
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "workspace_sync_failed")
        self.assertEqual(result["failure_domain"], "remote_env_error")

    def test_cross_process_slot_lock_and_fail_closed_and_distinct_lock_names(self):
        import sys

        sha = self.snapshot("cross process flock subject")
        single = node("ci", ncpu=4)
        # Distinct aliases that sanitize to the same prefix must map to different lock files.
        self.assertNotEqual(
            ComputePool._slot_lock_path("ci", 0),
            ComputePool._slot_lock_path("ci---", 0),
        )

        # Fail closed when opening the lock file raises OSError (never silently allow concurrent use).
        pool_err = self.make_pool([single], Mock(side_effect=self.run_through_local_shell), max_slots={"ci": 1})
        with patch.object(Path, "open", side_effect=PermissionError("ro")):
            handle, state = pool_err._try_acquire_slot_lock("ci", 0)
        self.assertIsNone(handle)
        self.assertEqual(state, "error")

        # Real cross-process OS flock exclusion using a separate Python subprocess.
        lock_path = ComputePool._slot_lock_path("ci", 0)
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        holder_code = (
            "import fcntl, sys, time\n"
            "f = open(sys.argv[1], 'a+')\n"
            "fcntl.flock(f.fileno(), fcntl.LOCK_EX)\n"
            "sys.stdout.write('LOCKED\\n')\n"
            "sys.stdout.flush()\n"
            "sys.stdin.read()\n"
            "fcntl.flock(f.fileno(), fcntl.LOCK_UN)\n"
            "f.close()\n"
        )
        holder = subprocess.Popen(
            [sys.executable, "-c", holder_code, str(lock_path)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            self.assertEqual(holder.stdout.readline().strip(), "LOCKED")
            pool = self.make_pool([single], Mock(side_effect=self.run_through_local_shell), max_slots={"ci": 1})
            with ThreadPoolExecutor(max_workers=1) as ex:
                fut = ex.submit(
                    pool.run_command, "echo after-unlock", str(self.work_dir),
                    subject_sha=sha, preferred_host="ci", timeout_secs=5,
                )
                time.sleep(0.18)
                self.assertFalse(fut.done(), "ComputePool must wait while another OS process holds flock")
                holder.stdin.close()
                holder.wait(timeout=5)
                res = fut.result(timeout=5)
            self.assertTrue(res.ok, res)
            self.assertIn("after-unlock", res.output)
        finally:
            if holder.poll() is None:
                holder.kill()
                holder.wait(timeout=5)
            for stream in (holder.stdin, holder.stdout, holder.stderr):
                if stream is not None and not stream.closed:
                    stream.close()

    def test_nested_workdir_committed_discovery_load_tests_hook_and_ls_tree_failure(self):
        pkg = self.work_dir / "nested" / "suite"
        pkg.mkdir(parents=True, exist_ok=True)
        (pkg / "__init__.py").write_text("", encoding="utf-8")
        (pkg / "test_a.py").write_text("import unittest\nclass A(unittest.TestCase):\n def test_a(self): pass\n", encoding="utf-8")
        (pkg / "test_b.py").write_text("import unittest\nclass B(unittest.TestCase):\n def test_b(self): pass\n", encoding="utf-8")
        self.git("add", "nested")
        sha = self.snapshot("nested suite without load_tests")

        # Running from a nested subdirectory must NOT double-strip the subdirectory prefix.
        nested_dir = self.work_dir / "nested"
        present = committed_paths(str(nested_dir), sha)
        self.assertIsNotNone(present)
        self.assertIn("suite/test_a.py", present)
        self.assertIn("suite/test_b.py", present)
        shards = build_sharded_commands(
            str(nested_dir), "python3 -m unittest discover -s suite", 2, present=present, subject_sha=sha,
        )
        self.assertEqual(len(shards), 2)

        # Adding a unittest load_tests hook in committed __init__.py must disable sharding.
        (pkg / "__init__.py").write_text("def load_tests(loader, standard_tests, pattern): return standard_tests\n", encoding="utf-8")
        self.git("add", "nested/suite/__init__.py")
        sha_hook = self.snapshot("nested suite with load_tests hook")
        present_hook = committed_paths(str(nested_dir), sha_hook)
        self.assertEqual(
            build_sharded_commands(
                str(nested_dir), "python3 -m unittest discover -s suite", 2, present=present_hook, subject_sha=sha_hook,
            ),
            [],
        )

        # A symlinked __init__.py in the committed unittest tree must also disable sharding.
        (self.work_dir / "hook_target.py").write_text("def load_tests(loader, tests, pattern): return tests\n", encoding="utf-8")
        (pkg / "__init__.py").unlink()
        os.symlink("../../hook_target.py", pkg / "__init__.py")
        self.git("add", "hook_target.py", "nested/suite/__init__.py")
        sha_sym = self.snapshot("nested suite with symlinked __init__.py")
        present_sym = committed_paths(str(nested_dir), sha_sym)
        self.assertEqual(
            build_sharded_commands(
                str(nested_dir), "python3 -m unittest discover -s suite", 2, present=present_sym, subject_sha=sha_sym,
            ),
            [],
        )

        # When committed_paths returns None (ls-tree failure), remote sharding must NOT fall back to disk discovery.
        pool = self.make_pool(
            [node("n1", ncpu=4), node("n2", ncpu=4)],
            Mock(side_effect=self.run_through_local_shell),
        )
        with patch("hflow.compute_pool.committed_paths", return_value=None):
            res = pool.run_sharded_verification(
                "python3 -m unittest discover -s suite", str(nested_dir), subject_sha=sha, force_shard=True,
            )
        self.assertTrue(res.ok, res)
        self.assertEqual(res.shard_results, [])

    def test_run_command_sequence_holds_one_slot_and_restarts_from_step_one_on_failover(self):
        sha = self.snapshot("sequence checks")
        host_a = node("host-a", ncpu=4, load1=0.0)
        host_b = node("host-b", ncpu=16, load1=0.0)

        def run_per_host(argv, *, timeout=None, input=None, **kwargs):
            env = {**self.git_env, "TMPDIR": str(self.remote_tmp), **(kwargs.get("env") or {})}
            if argv[0] == "ssh":
                remote_host = argv[-2]
                host_home = self.remote_home / remote_host
                host_home.mkdir(parents=True, exist_ok=True)
                env["HOME"] = str(host_home)
                argv = ["sh", "-c", argv[-1]]
            return subprocess.run(
                argv, cwd=kwargs.get("cwd"), env=env, input=input,
                capture_output=True, timeout=max(timeout or 0, 45),
            )

        # 1) Single held (node, slot): even when host-a slot 0 is occupied and host-b has more CPUs,
        # both steps execute in the exact same (host, slot) with a single sync_workspace call.
        pool = self.make_pool([host_a, host_b], Mock(side_effect=run_per_host), max_slots={"host-a": 2, "host-b": 2})
        # Occupy slot 0 on host-b so sequence must pick host-a (or host-b slot 1) and keep that slot.
        pool.list_nodes()
        with pool._lock:
            pool._active["host-b"] = {0}
        sync_calls: list[tuple[str, int, bool]] = []
        real_sync = pool.sync_workspace

        def spy_sync(n, wd, **kw):
            sync_calls.append((n.host_alias, kw.get("slot", 0), kw.get("clean_untracked", True)))
            return real_sync(n, wd, **kw)

        with patch.object(pool, "sync_workspace", side_effect=spy_sync):
            results = pool.run_command_sequence(
                [
                    'mkdir -p dist && pwd > dist/slot.txt && echo built > dist/out.txt',
                    'test "$(cat dist/out.txt)" = built && test "$(pwd)" = "$(cat dist/slot.txt)"',
                ],
                str(self.work_dir),
                subject_sha=sha,
                preferred_host="host-a",
                fallback_local=False,
                check_ids=["shard-1", "shard-2"],
            )
        self.assertEqual(len(results), 2)
        self.assertTrue(all(r.ok for r in results), results)
        self.assertEqual(len(sync_calls), 1)
        self.assertEqual(results[0].host, results[1].host)
        self.assertEqual(results[0].slot, results[1].slot)
        self.assertEqual((results[0].host, results[0].slot), (sync_calls[0][0], sync_calls[0][1]))
        self.assertEqual(pool._active.get(results[0].host, set()), set())

        # 2) On remote_env_error at Step 2 on host-a, trip host-a and restart from Step 1 on host-b!
        executed: list[tuple[str, int, str]] = []
        pool_failover = self.make_pool(
            [host_a, host_b], Mock(side_effect=run_per_host),
            max_slots={"host-a": 1, "host-b": 1},
        )
        real_execute = pool_failover._execute

        def flaky_step2(cmd, timeout, env, started, *, work_dir, node=None, slot=0, **kw):
            executed.append((node.host_alias if node else "local", slot, cmd))
            if node is not None and node.host_alias == "host-a" and "step2" in cmd:
                return pool_failover._result(255, "Connection reset by peer", started, node=node, slot=slot)
            return real_execute(cmd, timeout, env, started, work_dir=work_dir, node=node, slot=slot, **kw)

        with patch.object(pool_failover, "_execute", side_effect=flaky_step2):
            failover_results = pool_failover.run_command_sequence(
                [
                    'mkdir -p dist && echo from-step1 > dist/built.txt',
                    'test "$(cat dist/built.txt)" = from-step1 # step2',
                ],
                str(self.work_dir),
                subject_sha=sha,
                preferred_host="host-a",
                fallback_local=False,
            )
        self.assertEqual(len(failover_results), 2)
        self.assertTrue(all(r.ok for r in failover_results), failover_results)
        self.assertEqual([r.host for r in failover_results], ["host-b", "host-b"])
        self.assertEqual([h for h, _, _ in executed], ["host-a", "host-a", "host-b", "host-b"])

        # 3) When ALL remote hosts hit remote_env_error at Step 2 and fallback_local=True,
        # restart from Step 1 locally so Step 2 sees the local artifact!
        local_executed: list[tuple[str, str]] = []
        pool_local = self.make_pool([host_a], Mock(side_effect=run_per_host), max_slots={"host-a": 1})
        real_local_exec = pool_local._execute

        def always_break_remote_step2(cmd, timeout, env, started, *, work_dir, node=None, slot=0, **kw):
            local_executed.append((node.host_alias if node else "local", cmd))
            if node is not None and "step2" in cmd:
                return pool_local._result(255, "ssh transport dropped", started, node=node, slot=slot)
            return real_local_exec(cmd, timeout, env, started, work_dir=work_dir, node=node, slot=slot, **kw)

        with patch.object(pool_local, "_execute", side_effect=always_break_remote_step2):
            local_results = pool_local.run_command_sequence(
                [
                    'mkdir -p dist && echo local-build > dist/local_built.txt',
                    'test "$(cat dist/local_built.txt)" = local-build # step2',
                ],
                str(self.work_dir),
                subject_sha=sha,
                preferred_host="host-a",
                fallback_local=True,
            )
        self.assertEqual(len(local_results), 2)
        self.assertTrue(all(r.ok for r in local_results), local_results)
        self.assertEqual([r.host for r in local_results], ["local", "local"])
        self.assertEqual([h for h, _ in local_executed], ["host-a", "host-a", "local", "local"])
        shutil.rmtree(self.work_dir / "dist", ignore_errors=True)

        # 4) Real verify_fail at Step 2 stops without failover or circuit trip.
        pool_vfail = self.make_pool([host_a, host_b], Mock(side_effect=run_per_host), max_slots={"host-a": 1, "host-b": 1})
        vfail_results = pool_vfail.run_command_sequence(
            ["mkdir -p dist && echo ok > dist/x.txt", "test -f dist/missing.txt"],
            str(self.work_dir),
            subject_sha=sha,
            preferred_host="host-a",
            fallback_local=True,
        )
        self.assertEqual(len(vfail_results), 2)
        self.assertTrue(vfail_results[0].ok)
        self.assertEqual(vfail_results[1].status, "fail")
        self.assertEqual(vfail_results[1].failure_domain, "verify_fail")
        self.assertEqual(vfail_results[1].host, "host-a")
        self.assertEqual(pool_vfail.select_node(preferred_host="host-a").host_alias, "host-a")


if __name__ == "__main__":
    unittest.main()
