"""Regression tests for executor abort, spawn/cleanup races, and fast-abort."""

from __future__ import annotations

from concurrent.futures import CancelledError
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from hflow.contracts import ExecutionSpec, VerifyResult, WorkerIdentity
from hflow.executor import HerdrFleetWorkerExecutor
from hflow.formations import WorkerTask
from hflow.ledger import Ledger
from hflow import v1_driver


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
    ).stdout.strip()


def _init_repo(root: Path) -> tuple[Path, str]:
    repo = root / "repo"
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-qb", "main")
    _git(repo, "config", "user.name", "Abort Test")
    _git(repo, "config", "user.email", "abort@localhost")
    (repo / "README.md").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README.md")
    _git(repo, "commit", "-qm", "base")
    return repo, _git(repo, "rev-parse", "HEAD")


class _RecordingLedger:
    def __init__(self) -> None:
        self.updates: list[tuple[str, dict]] = []

    def update_attempt(self, attempt_id: str, **kwargs: object) -> None:
        self.updates.append((attempt_id, dict(kwargs)))


class ExecutorAbortTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="hflow-abort-")
        self.root = Path(self.tmp.name)
        self.repo, self.base = _init_repo(self.root)
        spec = ExecutionSpec(
            "abort-task", "demo", str(self.repo), "Abort", "desc",
            formation="solo", run_id="run-abort", target_branch="main",
        )
        self.ledger = Ledger(self.root / "ledger.db", runs_root=self.root / "runs")
        self.executor = HerdrFleetWorkerExecutor(spec, ledger=self.ledger)

    def tearDown(self) -> None:
        self._reap_tracked()
        try:
            self.executor._abort_event.clear()
            for handle in list(self.executor._workers):
                handle.pop("_spawning", None)
                handle.pop("_cleaning", None)
            self.executor.cleanup()
        except Exception:
            pass
        self.tmp.cleanup()

    def _reap_tracked(self) -> None:
        tracked = getattr(self.executor, "_active_procs", ())
        procs = list(tracked.values()) if isinstance(tracked, dict) else list(tracked)
        for proc in procs:
            if getattr(proc, "poll", lambda: 0)() is None:
                self.executor._stop_process(proc)
            self.executor._untrack_proc(proc)

    def _identity(self, name: str = "worker-1", attempt: str = "att-1") -> WorkerIdentity:
        return WorkerIdentity(True, "run-abort", "abort-task", attempt, name, "candidate")

    def _task(self, name: str = "worker-1", *, readonly: bool = True) -> WorkerTask:
        return WorkerTask(
            name, "codex", str(self.repo), branch="hf-abort-1", role="candidate",
            run_id="run-abort", attempt_id="att-1", readonly=readonly,
        )

    def _handle(self, *, tid: str = "", spawning: bool = False, name: str = "worker-1") -> dict:
        identity = self._identity(name)
        task = self._task(name)
        batch = self.root / f"batch-{name}"
        batch.mkdir(parents=True, exist_ok=True)
        handle = {
            "task": task,
            "identity": identity,
            "name": name,
            "runner": "codex",
            "branch": "hf-abort-1",
            "work_dir": str(self.repo),
            "round": 1,
            "remote": False,
            "host": "local",
            "batch_dir": batch,
            "ok": True,
        }
        if tid:
            handle["tid"] = tid
        if spawning:
            handle["_spawning"] = True
        return handle

    def test_signal_abort_sets_event_without_taking_locks_or_killing(self) -> None:
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True, stdin=subprocess.DEVNULL,
        )
        self.executor._track_proc(proc)
        held = threading.Event()
        release = threading.Event()

        def hold() -> None:
            self.executor._procs_lock.acquire()
            self.executor._lock.acquire()
            held.set()
            release.wait(2)
            self.executor._lock.release()
            self.executor._procs_lock.release()

        thread = threading.Thread(target=hold)
        thread.start()
        self.assertTrue(held.wait(1))
        started = time.monotonic()
        self.executor.signal_abort()
        elapsed = time.monotonic() - started
        release.set()
        thread.join(2)
        self.assertLess(elapsed, 0.3)
        self.assertTrue(self.executor.is_aborted())
        time.sleep(0.05)
        self.assertIsNone(proc.poll())
        self.executor._stop_process(proc)

    def test_request_abort_kills_tracked_procs_and_wakes_waiters(self) -> None:
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True, stdin=subprocess.DEVNULL,
        )
        self.executor._track_proc(proc)
        woke = threading.Event()

        def waiter() -> None:
            with self.executor._state_cv:
                self.executor._state_cv.wait(timeout=2)
            woke.set()

        thread = threading.Thread(target=waiter)
        thread.start()
        time.sleep(0.05)
        self.executor.request_abort()
        proc.wait(timeout=2)
        thread.join(2)
        self.assertTrue(self.executor.is_aborted())
        self.assertIsNotNone(proc.poll())
        self.assertTrue(woke.is_set())

    def test_spawn_herdr_registers_terminal_before_settle_and_skips_place_on_abort(self) -> None:
        recorder = _RecordingLedger()
        self.executor.ledger = recorder
        handle = self._handle()
        placed: list[str] = []

        def launch(_handle, _batch_id, _batch_dir, _prompt, _ready, _isolation, **kwargs):
            self.assertIs(kwargs.get("stop_event"), self.executor._abort_event)
            callback = kwargs.get("on_terminal_created")
            self.assertTrue(callable(callback))
            callback("tid-early")
            self.assertEqual(handle["tid"], "tid-early")
            self.assertEqual(recorder.updates, [("att-1", {"terminal_id": "tid-early"})])
            self.executor.signal_abort()
            return {"tid": "tid-early", "hc_name": "hf-early", "pre_turn": 0}

        def place(_group, workers, is_retry=False):
            placed.append(workers[0]["tid"])

        with patch.object(v1_driver, "launch_hc_worker", side_effect=launch), \
                patch.object(v1_driver, "place_worker_windows", side_effect=place):
            self.executor._spawn_herdr(handle, "prompt", {}, "caller-tid")
        self.assertEqual(placed, [])
        self.assertEqual(handle["tid"], "tid-early")

    def test_place_worker_windows_does_not_hold_executor_lock(self) -> None:
        handle = self._handle(tid="tid-place")
        held_during_place: list[bool] = []

        def launch(*_args, **kwargs):
            kwargs["on_terminal_created"]("tid-place")
            return {"tid": "tid-place", "hc_name": "hf-place", "pre_turn": 0}

        def place(_group, _workers, is_retry=False):
            result: dict[str, bool] = {}

            def try_lock() -> None:
                ok = self.executor._lock.acquire(timeout=0.2)
                result["ok"] = ok
                if ok:
                    self.executor._lock.release()

            thread = threading.Thread(target=try_lock)
            thread.start()
            thread.join(1)
            held_during_place.append(not result.get("ok", False))

        with patch.object(v1_driver, "launch_hc_worker", side_effect=launch), \
                patch.object(v1_driver, "place_worker_windows", side_effect=place):
            self.executor._spawn_herdr(handle, "prompt", {}, "caller-tid")
        self.assertEqual(held_during_place, [False])

    def test_cleanup_workers_leaves_bare_spawning_handle_and_its_batch_dir(self) -> None:
        bare = self._handle(spawning=True, name="bare")
        self.executor.temp_dirs.append(str(bare["batch_dir"]))
        self.executor._workers.append(bare)
        self.executor.signal_abort()
        started = time.monotonic()
        result = self.executor.cleanup_workers(wait_timeout=0)
        self.assertLess(time.monotonic() - started, 0.5)
        self.assertTrue(result["ok"], result)
        self.assertIn(bare, self.executor._workers)
        self.assertTrue(bare["batch_dir"].exists())
        self.assertNotIn("_cleaning", bare)

    def test_spawning_terminal_is_killed_once_and_later_cleanup_is_idempotent(self) -> None:
        handle = self._handle(tid="tid-race", spawning=True)
        self.executor._workers.append(handle)
        closes: list[str] = []

        def close(_group, worker, *_args, **_kwargs):
            closes.append(worker["tid"])
            return True

        self.executor.signal_abort()
        with patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=close), \
                patch.object(self.executor, "_archive_worker_log", return_value=""):
            first = self.executor.cleanup_workers(wait_timeout=0)
            handle.pop("_spawning", None)
            second = self.executor.cleanup_worker(handle)
        self.assertTrue(first["ok"], first)
        self.assertTrue(second["ok"], second)
        self.assertEqual(closes, ["tid-race"])
        self.assertEqual(handle.get("_killed_tid"), "tid-race")
        self.assertNotIn(handle, self.executor._workers)

    def test_cleanup_worker_kills_resource_even_after_handle_left_the_roster(self) -> None:
        handle = self._handle(tid="tid-orphan")
        closes: list[str] = []

        def close(_group, worker, *_args, **_kwargs):
            closes.append(worker["tid"])
            return True

        with patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=close), \
                patch.object(self.executor, "_archive_worker_log", return_value=""):
            result = self.executor.cleanup_worker(handle)
        self.assertTrue(result["ok"], result)
        self.assertEqual(closes, ["tid-orphan"])
        self.assertEqual(handle.get("_killed_tid"), "tid-orphan")

    def test_keyboard_interrupt_during_cleanup_keeps_handle_and_clears_cleaning(self) -> None:
        handle = self._handle(tid="tid-int")
        self.executor._workers.append(handle)

        def close(_group, _worker, *_args, **_kwargs):
            raise KeyboardInterrupt()

        with patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=close), \
                patch.object(self.executor, "_archive_worker_log", return_value=""):
            with self.assertRaises(KeyboardInterrupt):
                self.executor.cleanup_worker(handle)
        self.assertIn(handle, self.executor._workers)
        self.assertNotIn("_cleaning", handle)

    def test_fast_abort_skips_archive_stall_and_ls_and_kills_procs_in_parallel(self) -> None:
        self.executor.signal_abort()
        bare = self._handle(spawning=True, name="still-spawning")
        self.executor.temp_dirs.append(str(bare["batch_dir"]))
        left = self._handle(tid="tid-left", name="left")
        right = self._handle(tid="tid-right", name="right")
        role = "candidate"
        self.executor._groups[("run-abort", role)] = {
            "view": "split", "caller_terminal": "caller", "workers": [left, right],
        }
        self.executor._workers.extend([bare, left, right])
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True, stdin=subprocess.DEVNULL,
        )
        self.executor._track_proc(proc)
        barrier = threading.Barrier(2)
        archived: list[str] = []
        ls_calls: list[int] = []
        ui_held: list[bool] = []

        def archive(handle, **_kwargs):
            archived.append(handle["tid"])
            return ""

        def ls():
            ls_calls.append(1)
            return {"spaces": []}

        def close(_group, worker, *_args, **_kwargs):
            result: dict[str, bool] = {}

            def try_ui() -> None:
                ok = self.executor._ui_lock.acquire(timeout=0.2)
                result["ok"] = ok
                if ok:
                    self.executor._ui_lock.release()

            thread = threading.Thread(target=try_ui)
            thread.start()
            thread.join(1)
            ui_held.append(not result.get("ok", False))
            barrier.wait(timeout=2)
            return True

        started = time.monotonic()
        with patch.object(v1_driver, "herdr_app_ls", side_effect=ls), \
                patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=close), \
                patch.object(self.executor, "_archive_worker_log", side_effect=archive):
            result = self.executor.cleanup_workers(fast_abort=True)
        elapsed = time.monotonic() - started
        proc.wait(timeout=2)
        self.assertTrue(result["ok"], result)
        self.assertLess(elapsed, 1.5)
        self.assertEqual(archived, [])
        self.assertEqual(ls_calls, [1])
        self.assertEqual(ui_held, [False, False])
        self.assertIn(bare, self.executor._workers)
        self.assertTrue(bare["batch_dir"].exists())
        self.assertNotIn(left, self.executor._workers)
        self.assertNotIn(right, self.executor._workers)
        self.assertIsNotNone(proc.poll())

    def test_fast_abort_hidden_view_does_not_fetch_app_ls(self) -> None:
        handle = self._handle(tid="tid-hidden")
        self.executor._groups[("run-abort", "candidate")] = {
            "view": "hidden", "caller_terminal": "caller", "workers": [handle],
        }
        self.executor._workers.append(handle)
        with patch.object(v1_driver, "herdr_app_ls", side_effect=AssertionError("ls")), \
                patch.object(v1_driver, "close_worker_window_and_terminal", return_value=True), \
                patch.object(self.executor, "_archive_worker_log", return_value="") as archive:
            result = self.executor.cleanup_workers(fast_abort=True)
        self.assertTrue(result["ok"], result)
        archive.assert_not_called()

    def test_fast_abort_cleanup_prunes_clean_ancestor_and_keeps_unique_commits(self) -> None:
        empty = self.executor.create_worktree(
            str(self.repo), "hf-empty-abort", source_dir=str(self.repo), base_sha=self.base,
        )
        kept = self.executor.create_worktree(
            str(self.repo), "hf-kept-abort", source_dir=str(self.repo), base_sha=self.base,
        )
        (Path(kept) / "NEW.md").write_text("unique\n", encoding="utf-8")
        _git(Path(kept), "add", "NEW.md")
        _git(Path(kept), "commit", "-qm", "unique")
        with patch.object(self.executor, "_remove_worktree", side_effect=AssertionError("force remove")):
            result = self.executor.cleanup(fast_abort=True)
        self.assertTrue(result["ok"], result)
        self.assertFalse(Path(empty).exists())
        self.assertTrue(Path(kept).exists())
        self.assertIn(kept, self.executor._worktrees)
        self.assertNotIn(empty, self.executor._worktrees)

    def test_wait_worker_cancelled_skips_archive(self) -> None:
        handle = self._handle(tid="tid-wait")
        handle["batch_dir"] = self.root

        def fail_archive(_handle, **_kwargs):
            raise AssertionError("archive")

        with patch.object(v1_driver, "wait_single_worker", return_value=("CANCELLED", None)), \
                patch.object(self.executor, "_archive_worker_log", side_effect=fail_archive):
            cancelled = self.executor.wait_worker(handle)
        self.assertFalse(cancelled["ok"])
        self.assertEqual(cancelled["status"], "CANCELLED")

        handle.pop("result", None)
        self.executor.signal_abort()
        with patch.object(v1_driver, "wait_single_worker", return_value=("READY", {})), \
                patch.object(self.executor, "_archive_worker_log", side_effect=fail_archive):
            aborted = self.executor.wait_worker(handle)
        self.assertEqual(aborted["status"], "CANCELLED")
        self.assertFalse(aborted["ok"])

    def test_run_verify_tracks_proc_until_return(self) -> None:
        seen: dict[str, object] = {}

        def fake_run(_command, _work_dir, **kwargs):
            self.assertIs(kwargs.get("stop_event"), self.executor._abort_event)
            proc = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                start_new_session=True, stdin=subprocess.DEVNULL,
            )
            kwargs["on_proc"](proc)
            seen["proc"] = proc
            self.assertIn(proc, self.executor._active_procs.values())
            self.executor.request_abort()
            proc.wait(timeout=2)
            return VerifyResult("default", "true", self.base, status="error", failure_domain="aborted")

        with patch.object(self.executor.resources, "run_verification", side_effect=fake_run):
            result = self.executor.run_verify("true", str(self.repo), subject_sha=self.base)
        proc = seen["proc"]
        self.assertEqual(result.status, "error")
        self.assertNotIn(proc, self.executor._active_procs.values())
        self.assertIsNotNone(proc.poll())

    def test_run_audit_always_uses_popen_and_abort_cancels(self) -> None:
        real_run = subprocess.run

        def selective(cmd, *args, **kwargs):
            if isinstance(cmd, (list, tuple)) and cmd and cmd[0] != "git":
                raise AssertionError(f"blocking run: {cmd!r}")
            return real_run(cmd, *args, **kwargs)

        response = '{"passed": true, "decision": true, "summary": "ok"}'
        command = [sys.executable, "-c", f"print({response!r})"]
        with patch.object(self.executor, "_build_headless_cmd", return_value=(command, {"model_family": "openai"})), \
                patch("hflow.executor.subprocess.run", side_effect=selective):
            verdict = self.executor.run_audit(str(self.repo), "codex", depth="strict", subject_sha=self.base)
        self.assertTrue(verdict.passed, getattr(verdict, "summary", verdict))

        sleep_cmd = [sys.executable, "-c", "import time; time.sleep(30)"]
        timer = threading.Timer(0.15, self.executor.request_abort)
        timer.start()
        self.addCleanup(timer.cancel)
        with patch.object(self.executor, "_build_headless_cmd", return_value=(sleep_cmd, {"model_family": "openai"})), \
                patch("hflow.executor.subprocess.run", side_effect=selective):
            started = time.monotonic()
            with self.assertRaises(CancelledError):
                self.executor.run_audit(str(self.repo), "codex", depth="strict", subject_sha=self.base)
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual(self.executor._active_procs, {})
        self.assertEqual(self.executor._worktrees, {})

    def test_send_fix_does_not_replace_terminal_when_close_fails(self) -> None:
        handle = self._handle(tid="tid-fix")
        handle["batch_dir"] = self.root / "batch-worker-1"

        with patch.object(self.executor, "send_message", return_value=False), \
                patch.object(self.executor, "spawn_worker", return_value={"spawned": True}) as spawned, \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch("hflow.executor.subprocess.run", return_value=subprocess.CompletedProcess(["hc"], 1)), \
                patch.object(v1_driver, "close_worker_window_and_terminal", return_value=False), \
                patch.object(self.executor, "_archive_worker_log", return_value="archived") as archived:
            result = self.executor.send_fix(handle, 2, ["defect"], "fix it")
        archived.assert_called_once()
        spawned.assert_not_called()
        self.assertEqual(handle.get("tid"), "tid-fix")
        self.assertIs(result, handle)

    def test_headless_spawn_tracks_proc_for_request_abort(self) -> None:
        command = [sys.executable, "-c", "import time; time.sleep(30)"]
        env = os.environ.copy()
        env.pop("HC_TERMINAL_ID", None)
        with patch.dict(os.environ, env, clear=True), \
                patch.object(self.executor, "_build_headless_cmd", return_value=(command, {})):
            handle = self.executor.spawn_worker(self._task())
        proc = handle["proc"]
        self.assertIn(proc, self.executor._active_procs.values())
        self.executor.request_abort()
        proc.wait(timeout=2)
        self.assertIsNotNone(proc.poll())

    def _audit_command(self, response: str = '{"passed": true, "decision": true, "summary": "ok"}'):
        command = [sys.executable, "-c", f"print({response!r})"]
        return command

    def test_run_audit_shard_scope_prompt_is_isolated_from_parent_spec(self) -> None:
        spec = self.executor.spec
        spec.title = "PARENT-RUN-TITLE-SENTINEL"
        spec.description = "PARENT-RUN-DESCRIPTION-SENTINEL"
        scope = {
            "title": "SHARD-TITLE-SENTINEL",
            "description": "SHARD-DESCRIPTION-SENTINEL",
            "allowed_paths": ["src/shards/alpha.py"],
            "required_checks": ["python3 -m unittest tests.test_alpha"],
            "diff_base_sha": self.base,
        }
        with patch.object(
            self.executor, "_build_headless_cmd",
            return_value=(self._audit_command(), {"model_family": "openai"}),
        ) as build:
            verdict = self.executor.run_audit(
                str(self.repo), "codex", depth="strict", subject_sha=self.base, audit_scope=scope,
            )
        self.assertTrue(verdict.passed, getattr(verdict, "summary", verdict))
        prompt = build.call_args.args[1]
        self.assertIn("SHARD-TITLE-SENTINEL", prompt)
        self.assertIn("SHARD-DESCRIPTION-SENTINEL", prompt)
        self.assertIn("src/shards/alpha.py", prompt)
        self.assertIn("python3 -m unittest tests.test_alpha", prompt)
        self.assertIn(
            f"Shard-scoped audit: inspect ONLY this shard's diff ({self.base}..{self.base}) against this "
            "shard's title, description, allowed_paths, and required_checks. Do NOT reject or deduct points "
            "because other unmerged sibling shards in the parent decompose run are not yet present in this "
            "isolated worktree.",
            prompt,
        )
        self.assertNotIn("PARENT-RUN-TITLE-SENTINEL", prompt)
        self.assertNotIn("PARENT-RUN-DESCRIPTION-SENTINEL", prompt)
        self.assertIn("[P0]", prompt)
        self.assertIn("blocking_defects", prompt)
        self.assertIn("advisory_defects", prompt)
        self.assertIn("evidence_refs", prompt)

    def test_run_audit_incremental_reaudit_prompt_and_readonly_light_directive(self) -> None:
        self.executor.spec.profile = "turbo"
        prior_base = self.base
        with patch.object(
            self.executor, "_build_headless_cmd",
            return_value=(self._audit_command(), {"model_family": "openai"}),
        ) as build, patch.object(
            v1_driver, "build_native_multi_agent_directive", return_value="DIRECTIVE",
        ) as directive:
            verdict = self.executor.run_audit(
                str(self.repo), "codex", depth="strict", subject_sha=self.base,
                incremental_base_sha=prior_base,
                prior_defects=["DEFECT-P0-SENTINEL", "DEFECT-P1-SENTINEL"],
                qa_round=2,
            )
        self.assertTrue(verdict.passed, getattr(verdict, "summary", verdict))
        prompt = build.call_args.args[1]
        self.assertIn("Incremental re-audit (QA round 2)", prompt)
        self.assertIn(f"`git diff {prior_base}..{self.base}`", prompt)
        self.assertIn("Prior defects to verify", prompt)
        self.assertIn("DEFECT-P0-SENTINEL", prompt)
        self.assertIn("DEFECT-P1-SENTINEL", prompt)
        self.assertIn("newly introduced P0 regressions", prompt)
        self.assertIn("DIRECTIVE", prompt)
        self.assertEqual(directive.call_args.kwargs["complexity"], "simple")
        self.assertIs(directive.call_args.kwargs["readonly"], True)
        self.assertEqual(directive.call_args.kwargs["profile"], "turbo")

    def test_run_audit_deep_turbo_without_scope_keeps_complex_directive(self) -> None:
        self.executor.spec.profile = "turbo"
        with patch.object(
            self.executor, "_build_headless_cmd",
            return_value=(self._audit_command(), {"model_family": "openai"}),
        ), patch.object(
            v1_driver, "build_native_multi_agent_directive", return_value="DIRECTIVE",
        ) as directive:
            self.executor.run_audit(str(self.repo), "codex", depth="deep", subject_sha=self.base)
        self.assertEqual(directive.call_args.kwargs["complexity"], "complex")
        self.assertEqual(directive.call_args.kwargs["profile"], "turbo")

    def test_run_audit_scoped_turbo_audit_uses_light_readonly_directive(self) -> None:
        self.executor.spec.profile = "turbo"
        scope = {"title": "shard", "description": "d", "allowed_paths": [], "required_checks": []}
        with patch.object(
            self.executor, "_build_headless_cmd",
            return_value=(self._audit_command(), {"model_family": "openai"}),
        ), patch.object(
            v1_driver, "build_native_multi_agent_directive", return_value="DIRECTIVE",
        ) as directive:
            self.executor.run_audit(
                str(self.repo), "codex", depth="deep", subject_sha=self.base, audit_scope=scope,
            )
        self.assertEqual(directive.call_args.kwargs["complexity"], "simple")

    def test_run_audit_scoped_empty_required_checks_never_falls_back_to_parent_criteria(self) -> None:
        self.executor.spec.criteria = ["PARENT-CRITERION-A", "PARENT-CRITERION-B"]
        scope = {
            "title": "Shard A only",
            "description": "Implement A",
            "allowed_paths": ["src/a.py"],
            "required_checks": [],
            "diff_base_sha": self.base,
        }
        with patch.object(
            self.executor, "_build_headless_cmd",
            return_value=(self._audit_command(), {"model_family": "openai"}),
        ) as build:
            verdict = self.executor.run_audit(
                str(self.repo), "codex", depth="strict", subject_sha=self.base,
                criteria=[], audit_scope=scope,
            )
        self.assertTrue(verdict.passed)
        prompt = build.call_args.args[1]
        self.assertNotIn("PARENT-CRITERION-A", prompt)
        self.assertNotIn("PARENT-CRITERION-B", prompt)
        self.assertIn("Criteria: []", prompt)

    def test_wait_worker_exposes_usage_text_for_telemetry(self) -> None:
        from hflow.ledger import parse_cli_usage

        payload = '{"type":"turn.completed","usage":{"input_tokens":111,"output_tokens":22}}'
        command = [sys.executable, "-c", f"print({payload!r})"]
        env = os.environ.copy()
        env.pop("HC_TERMINAL_ID", None)
        with patch.dict(os.environ, env, clear=True), \
                patch.object(self.executor, "_build_headless_cmd", return_value=(command, {})):
            handle = self.executor.spawn_worker(self._task())
            result = self.executor.wait_worker(handle)
        self.assertTrue(result["ok"], result)
        usage_text = result.get("usage_text", "")
        self.assertIn('"input_tokens":111', usage_text)
        parsed = parse_cli_usage(usage_text)
        self.assertEqual(parsed["input_tokens"], 111)
        self.assertEqual(parsed["output_tokens"], 22)


if __name__ == "__main__":
    unittest.main()
