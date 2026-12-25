"""Regression tests for automatic sub coding-agent cleanup across all exit paths and cross-process closeout."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from threading import Barrier, Event
import time
import unittest
from unittest.mock import patch

from hflow import cli, prune, v1_driver, worktree_gc
from hflow.comms import EventComms
from hflow.contracts import (
    CloseoutPolicy, CloseoutResult, EventEmitter, ExecutionSpec, QaPolicy, VerifyResult, WorkerIdentity, WriteClaim,
)
from hflow.executor import HerdrFleetWorkerExecutor
from hflow.formations import FormationOrchestrator, WorkerTask
from hflow.ledger import Ledger
from hflow.memory import SharedMemory, materialize_worktree
from hflow.resources import ResourceManager


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
    ).stdout.strip()


def _init_repo(root: Path, name: str = "repo") -> tuple[Path, str]:
    repo = root / name
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-qb", "main")
    _git(repo, "config", "user.name", "Cleanup Test")
    _git(repo, "config", "user.email", "cleanup@localhost")
    (repo / "README.md").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README.md")
    _git(repo, "commit", "-qm", "base")
    return repo, _git(repo, "rev-parse", "HEAD")


class TrackingExecutor:
    available_runners = ["codex", "claude", "agy"]

    def __init__(self, root: Path):
        self.root = root
        self.spawns: list[WorkerTask] = []
        self.live_tids: set[str] = set()
        self.cleaned_handles: list[tuple[str, bool]] = []
        self.cleanup_workers_calls: list[bool] = []
        self.cleanup_calls = 0
        self.abort_requested = False
        self.abort_event = None
        self.events_order: list[str] = []
        self.on_wait = None
        self.on_audit = None

    def request_abort(self):
        self.abort_requested = True
        self.events_order.append("abort")
        if self.abort_event is not None:
            self.abort_event.set()

    def spawn_worker(self, task: WorkerTask):
        self.spawns.append(task)
        tid = f"t-{len(self.spawns)}"
        self.live_tids.add(tid)
        return {"task": task, "name": task.name, "work_dir": task.work_dir, "tid": tid}

    def is_aborted(self):
        return self.abort_requested

    def wait_worker(self, handle):
        task = handle["task"]
        if self.on_wait is not None:
            result = self.on_wait(task)
            if result is not None:
                return result
        target = Path(task.work_dir) / f"{task.name}.txt"
        target.write_text(f"{task.name}\n", encoding="utf-8")
        _git(Path(task.work_dir), "add", "--", target.name)
        _git(Path(task.work_dir), "commit", "-qm", f"add {task.name}")
        return {"returncode": 0, "summary": f"{task.name} done"}

    def send_fix(self, handle, round_idx, defects, feedback_text):
        return handle

    def send_message(self, handle, text):
        return False

    def run_verify(self, command, work_dir, *, subject_sha=""):
        return VerifyResult("test", command, subject_sha, "pass", exit_code=0)

    def run_audit(self, work_dir, runner, *, depth, subject_sha="", criteria=None, readonly=True):
        if self.on_audit is not None:
            return self.on_audit(work_dir, runner, subject_sha)
        return {"passed": True, "decision": "pass", "summary": "ok"}

    def create_worktree(self, repo_path, branch, *, source_dir, base_sha=""):
        path = materialize_worktree(repo_path, branch, base_sha, self.root / branch)
        return str(path)

    def merge_branch(self, branch, work_dir):
        _git(Path(work_dir), "merge", "--no-ff", "--no-edit", branch)
        return {"ok": True}

    def read_checkpoint(self, path):
        return json.loads(Path(path).read_text(encoding="utf-8"))

    def cleanup_worker(self, handle, *, prune_empty_worktree=False):
        self.live_tids.discard(handle["tid"])
        self.cleaned_handles.append((handle["name"], prune_empty_worktree))
        return {"ok": True, "errors": []}

    def cleanup_workers(self, *, prune_empty_worktrees=False):
        self.live_tids.clear()
        self.cleanup_workers_calls.append(prune_empty_worktrees)
        return {"ok": True, "errors": []}

    def cleanup(self):
        self.live_tids.clear()
        self.cleanup_calls += 1
        return {"ok": True, "errors": []}


class WorkerCleanupLifecycleTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="test-hflow-cleanup-")
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        hflow_home = self.root / "hflow-home"
        hflow_home.mkdir()
        env_patch = patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "HFLOW_SOUND": "0"})
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.repo, self.base = _init_repo(self.root)
        self.ledger = Ledger(self.root / "ledger.db", runs_root=self.root / "runs")
        self.executor = TrackingExecutor(self.root)

    def _orchestrator(
        self, spec: ExecutionSpec, executor: TrackingExecutor | HerdrFleetWorkerExecutor | None = None,
    ) -> FormationOrchestrator:
        emitter = EventEmitter(json_mode=True, stream=io.StringIO())
        comms = EventComms(self.ledger, emitter)
        memory = SharedMemory(self.ledger, comms)
        resources = ResourceManager(self.ledger)
        return FormationOrchestrator(
            spec, self.executor if executor is None else executor, emitter=emitter,
            ledger=self.ledger, comms=comms, memory=memory, resources=resources, no_viz=True,
        )

    def test_manual_closeout_closes_worker_terminals_without_deleting_worktrees(self):
        spec = ExecutionSpec(
            "solo-manual", "demo", str(self.repo), "Manual solo", "desc",
            formation="solo", verify_command="check", isolation="worktree",
            qa_policy=QaPolicy(skip_audit=True),
            closeout_policy=CloseoutPolicy(mode="manual"),
            target_branch="main",
        )
        status_at_write: dict[str, tuple[bool, str]] = {}
        update_run_status = self.ledger.update_run_status

        def update_with_coordinator_state(run_id, status, **kwargs):
            status_at_write[status] = (
                (self.ledger.run_dir(run_id) / "coordinator.pid").is_file(),
                worktree_gc.coordinator_liveness([self.ledger.runs_root], run_id),
            )
            update_run_status(run_id, status, **kwargs)

        with patch.object(self.ledger, "update_run_status", side_effect=update_with_coordinator_state):
            result = self._orchestrator(spec).execute()
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertEqual(self.executor.cleanup_calls, 0)
        self.assertEqual(self.executor.cleanup_workers_calls, [True])
        self.assertEqual(status_at_write["running"], (True, "live"))
        self.assertEqual(status_at_write["awaiting_closeout"], (True, "live"))
        self.assertFalse((self.ledger.run_dir(result["run_id"]) / "coordinator.pid").exists())

    def test_race_no_best_and_failed_candidate_clean_up_all_worker_terminals(self):
        def on_wait(task: WorkerTask):
            if task.name == "candidate-3":
                return {"ok": False, "status": "BLOCKED", "error": "Worker failed (BLOCKED)"}
            return None

        self.executor.on_wait = on_wait
        self.executor.on_audit = lambda *_args: {"passed": False, "decision": "fail", "summary": "needs work"}
        spec = ExecutionSpec(
            "race-nobest", "demo", str(self.repo), "Race", "desc",
            formation="race", verify_command="check", isolation="worktree",
            runners=["codex", "claude", "agy"],
            hypotheses=[{"hypothesis": "A"}, {"hypothesis": "B"}, {"hypothesis": "C"}],
            closeout_policy=CloseoutPolicy(mode="manual"),
            target_branch="main",
        )
        result = self._orchestrator(spec).execute()
        self.assertEqual(result["outcome"], "no_best")
        self.assertEqual(self.executor.cleanup_calls, 0)
        self.assertEqual(self.executor.cleanup_workers_calls, [True])
        cleaned_map = dict(self.executor.cleaned_handles)
        self.assertEqual(cleaned_map.get("candidate-3"), True)
        self.assertEqual(cleaned_map.get("candidate-1"), False)
        self.assertEqual(cleaned_map.get("candidate-2"), False)

    def test_one_shot_worker_closes_while_shard_check_is_still_blocked(self):
        spec = ExecutionSpec(
            "decompose-early-close", "demo", str(self.repo), "Early close", "desc",
            formation="decompose", isolation="worktree", runners=["codex"],
            qa_policy=QaPolicy(skip_audit=True), target_branch="main",
            subtasks=[{
                "id": "s1", "title": "S1", "description": "d1", "allowed_paths": ["s1.txt"],
                "required_checks": ["shard-check"], "runner_hint": "codex",
            }],
        )
        check_started = Barrier(2, timeout=10)
        release_check = Event()

        def verify_in_dir(command, work_dir, *, subject_sha=""):
            if command == "shard-check":
                check_started.wait()
                if not release_check.wait(timeout=10):
                    raise RuntimeError("Timed out waiting to release the shard check")
            return VerifyResult("test", command, subject_sha, "pass", exit_code=0)

        def observe_worker_during_check():
            check_started.wait()
            try:
                [task] = self.executor.spawns
                self.assertEqual(self.executor.live_tids, set())
                self.assertEqual(self.executor.cleaned_handles, [("s1", False)])
                attempt = self.ledger.get_attempt(task.attempt_id)
                self.assertEqual(attempt["status"], "completed")
                worktree = Path(task.work_dir)
                self.assertEqual(_git(worktree, "rev-parse", "HEAD"), attempt["subject_sha"])
                self.assertEqual(_git(self.repo, "rev-parse", task.branch), attempt["subject_sha"])
                self.assertEqual(_git(worktree, "show", f"{attempt['subject_sha']}:s1.txt"), "s1")
            finally:
                release_check.set()

        self.executor.run_verify = verify_in_dir
        with ThreadPoolExecutor(max_workers=1) as observer:
            observation = observer.submit(observe_worker_during_check)
            result = self._orchestrator(spec).execute()
            observation.result()
        self.assertTrue(result["ok"], result)

    def test_interrupted_worker_closes_without_success_events(self):
        spec = ExecutionSpec("worker-interrupted", "demo", str(self.repo), "Interrupt", "desc", formation="solo")

        for interruption in (KeyboardInterrupt, SystemExit, None):
            with self.subTest(interruption=interruption):
                executor = TrackingExecutor(self.root)
                orch = self._orchestrator(spec, executor)
                orch.run_id = self.ledger.create_run(spec, base_sha=self.base)["run_id"]
                attempt = orch._prepare("worker", "codex", mode="solo", base_sha=self.base, work_dir=str(self.repo))

                def interrupt_wait(_task):
                    if interruption is not None:
                        raise interruption()
                    executor.request_abort()
                    return {"returncode": 0}

                executor.on_wait = interrupt_wait
                if interruption is None:
                    orch._run_worker(attempt)
                else:
                    with self.assertRaises(interruption):
                        orch._run_worker(attempt)
                self.assertEqual(executor.live_tids, set())
                self.assertEqual(len(executor.cleaned_handles), 1)
                self.assertIsNone(attempt.handle)
                self.assertEqual(self.ledger.list_active_claims(orch.run_id), [])
                events = self.ledger.list_events(
                    orch.run_id, event_types=["job.finished", "worker_completed", "delivery.ready"],
                )
                self.assertFalse([event for event in events if event.payload.get("ok") or event.type == "delivery.ready"])

    def test_unhandled_exception_still_runs_cleanup_workers(self):
        def boom(_task: WorkerTask):
            raise RuntimeError("unexpected crash")

        self.executor.spawn_worker = boom
        spec = ExecutionSpec(
            "boom", "demo", str(self.repo), "Crash", "desc",
            formation="solo", verify_command="check",
            qa_policy=QaPolicy(skip_audit=True), target_branch="main",
        )
        # _run_worker catches RuntimeError into attempt.error, so execute returns failed and cleans up.
        result = self._orchestrator(spec).execute()
        self.assertFalse(result["ok"])
        self.assertEqual(self.executor.cleanup_workers_calls, [True])

    def test_executor_cleanup_workers_closes_panes_and_prunes_only_empty_worktrees(self):
        spec = ExecutionSpec("exec-test", "demo", str(self.repo), "Exec", "desc", formation="race")
        executor = HerdrFleetWorkerExecutor(spec, ledger=self.ledger)

        empty_wt = executor.create_worktree(str(self.repo), "hf-empty-1", source_dir=str(self.repo), base_sha=self.base)
        dirty_wt = executor.create_worktree(str(self.repo), "hf-kept-1", source_dir=str(self.repo), base_sha=self.base)
        (Path(dirty_wt) / "DESIGN.md").write_text("design content\n", encoding="utf-8")
        _git(Path(dirty_wt), "add", "DESIGN.md")
        _git(Path(dirty_wt), "commit", "-qm", "design")

        batch_empty = executor._temp_dir()
        batch_kept = executor._temp_dir()
        id1 = WorkerIdentity(True, "run-1", "task-1", "att-1", "candidate-1", "candidate")
        id2 = WorkerIdentity(True, "run-1", "task-1", "att-2", "candidate-2", "candidate")
        h1 = {
            "task": WorkerTask("candidate-1", "grok", empty_wt, branch="hf-empty-1", role="candidate"),
            "identity": id1, "tid": "t1k1", "work_dir": empty_wt, "batch_dir": batch_empty,
        }
        h2 = {
            "task": WorkerTask("candidate-2", "codex", dirty_wt, branch="hf-kept-1", role="candidate"),
            "identity": id2, "tid": "t1k2", "work_dir": dirty_wt, "batch_dir": batch_kept,
        }
        executor._workers.extend([h1, h2])

        closed_tids: list[str] = []
        with patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=lambda _g, w: closed_tids.append(w["tid"])):
            res = executor.cleanup_workers(prune_empty_worktrees=True)

        self.assertTrue(res["ok"], res)
        self.assertEqual(set(closed_tids), {"t1k1", "t1k2"})
        self.assertEqual(executor._workers, [])
        self.assertFalse(Path(empty_wt).exists())
        self.assertFalse(batch_empty.exists())
        self.assertFalse(batch_kept.exists())
        self.assertTrue(Path(dirty_wt).exists())
        branches = _git(self.repo, "branch", "--list").splitlines()
        self.assertFalse(any("hf-empty-1" in b for b in branches))
        self.assertTrue(any("hf-kept-1" in b for b in branches))
        # Final cleanup removes preserved worktree cleanly.
        self.assertTrue(executor.cleanup()["ok"])
        self.assertFalse(Path(dirty_wt).exists())

    def test_close_terminal_by_id_protects_caller_and_closes_worker_pane_or_tab(self):
        ls_split = {
            "spaces": [{
                "id": "sp1",
                "tabs": [{
                    "id": "tb1",
                    "terminals": [
                        {"pane": "p-caller", "terminal": "t-caller"},
                        {"pane": "p-worker", "terminal": "t-worker"},
                    ],
                }, {
                    "id": "tb-solo",
                    "terminals": [
                        {"pane": "p-tab-worker", "terminal": "t-tab-worker"},
                    ],
                }],
            }],
        }
        app_calls: list[tuple[str, dict]] = []
        cmd_calls: list[list[str]] = []
        with patch.object(v1_driver, "herdr_app_ls", return_value=ls_split), \
                patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, payload: app_calls.append((op, payload))), \
                patch.object(v1_driver, "run_cmd", side_effect=lambda cmd, **_kw: cmd_calls.append(cmd)), \
                patch.object(v1_driver, "hc_bin", return_value="hc"):
            # Refuses to close caller itself.
            self.assertFalse(v1_driver.close_terminal_by_id("t-caller", caller_tid="t-caller"))
            self.assertEqual(app_calls, [])
            self.assertEqual(cmd_calls, [])

            # Closes split pane in caller's tab without closing the tab.
            self.assertTrue(v1_driver.close_terminal_by_id("t-worker", caller_tid="t-caller"))
            self.assertEqual(app_calls[-1], ("pane.close", {"pane": "p-worker"}))
            self.assertEqual(cmd_calls[-2:], [["hc", "kill", "t-worker"], ["hc", "rm", "t-worker"]])

            # Closes dedicated worker tab when term_cnt <= 1.
            self.assertTrue(v1_driver.close_terminal_by_id("t-tab-worker", caller_tid="t-caller"))
            self.assertEqual(app_calls[-1], ("tab.close", {"id": "tb-solo", "confirmed": True}))
            self.assertEqual(cmd_calls[-2:], [["hc", "kill", "t-tab-worker"], ["hc", "rm", "t-tab-worker"]])

    def test_cmd_closeout_passes_ledger_terminal_and_extra_worktree_cleanup(self):
        wt_main = materialize_worktree(self.repo, "hf-main-1", self.base, self.root / "hflow-main" / "worktree")
        wt_extra = materialize_worktree(self.repo, "hf-extra-1", self.base, self.root / "hflow-extra" / "worktree")
        spec = ExecutionSpec("race-close", "demo", str(self.repo), "Race", "desc", formation="race")
        run = self.ledger.create_run(spec, base_sha=self.base, target_ref="main", resolved_mode="race")
        run_id = run["run_id"]
        self.ledger.register_attempt(
            run_id, "race-close", "att-1", runner="codex", host="local", role="candidate",
            work_dir=str(wt_main), branch="hf-main-1", terminal_id="t1k2", status="completed",
        )
        self.ledger.register_attempt(
            run_id, "race-close", "att-2", runner="claude", host="local", role="candidate",
            work_dir=str(wt_extra), branch="hf-extra-1", terminal_id="t1k3", status="completed",
        )
        self.ledger.update_run_status(run_id, "awaiting_closeout", summary={
            "work_dir": str(wt_main), "branch": "hf-main-1", "subject_sha": self.base,
        })

        captured: dict = {}

        def fake_run_closeout(*args, **kwargs):
            captured.update(kwargs)
            if kwargs.get("apply") and kwargs.get("cleanup_terminals_fn"):
                captured["cleanup_result"] = kwargs["cleanup_terminals_fn"]()
            return CloseoutResult(True, "manual", "merged" if kwargs.get("apply") else "plan_ready")

        closed_tids: list[str] = []
        with patch.dict("os.environ", {
            "HFLOW_LEDGER_DB": str(self.root / "ledger.db"),
            "HFLOW_HOME": str(self.root),
            "HFLOW_SOUND": "0",
            # This test drives controller closeout. A worker shell must not leak in.
            "HFLOW_WORKER": "",
        }), \
                patch.object(cli, "run_closeout", side_effect=fake_run_closeout), \
                patch.object(v1_driver, "close_terminal_by_id", side_effect=lambda tid: closed_tids.append(tid) or True), \
                patch("sys.stdout", new=io.StringIO()):
            rc = cli.main(["closeout", "--run", run_id, "--apply"])

        self.assertEqual(rc, 0)
        self.assertIsNotNone(captured.get("cleanup_terminals_fn"))
        self.assertEqual(captured["cleanup_result"]["ok"], True)
        self.assertEqual(closed_tids, ["t1k2", "t1k3"])
        self.assertFalse(wt_extra.exists())
        self.assertTrue(wt_main.exists())

    def test_sigterm_interrupt_marks_run_cancelled_and_runs_full_cleanup(self):
        import os as _os
        import signal as _signal

        def interrupt_in_audit(_work_dir, _runner, _sha):
            _os.kill(_os.getpid(), _signal.SIGTERM)

        self.executor.on_audit = interrupt_in_audit
        spec = ExecutionSpec(
            "race-sigterm", "demo", str(self.repo), "Race", "desc",
            formation="race", verify_command="check", isolation="worktree",
            runners=["codex", "claude"],
            hypotheses=[{"hypothesis": "A"}, {"hypothesis": "B"}],
            target_branch="main",
        )
        with self.assertRaises(KeyboardInterrupt):
            self._orchestrator(spec).execute()
        self.assertEqual(self.executor.cleanup_calls, 1)
        runs = self.ledger.list_runs()
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0]["status"], "cancelled")

    @unittest.skipUnless(os.name == "posix", "requires POSIX signals and coordinator locks")
    def test_duplicate_sigterm_does_not_interrupt_fast_abort(self):
        spec = ExecutionSpec("sigterm-fast", "demo", str(self.repo), "Fast abort", "desc", formation="solo")
        executor = HerdrFleetWorkerExecutor(spec, ledger=self.ledger)
        orch = self._orchestrator(spec, executor)
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
        self.addCleanup(child.wait, timeout=5)
        self.addCleanup(lambda: child.kill() if child.poll() is None else None)
        executor._track_proc(child)
        live_tids = {"t-tracked", "t-ledger", "t-caller", "t-remote"}
        abort_steps: list[str] = []
        timings: list[float] = []
        cancel_run = self.ledger.cancel_run

        def interrupt_after_workers_start(*_args):
            for tid in sorted(live_tids):
                self.ledger.register_attempt(
                    orch.run_id, spec.task_id, f"att-{tid}", runner="codex", terminal_id=tid,
                    host="remote" if tid == "t-remote" else "local",
                )
            self.ledger.acquire_claim(WriteClaim(
                "claim-sigterm", orch.run_id, spec.task_id, "att-t-ledger", str(self.repo),
                ["README.md"], lease_expires_at=time.time() + 60,
            ))
            executor._workers.append({"tid": "t-tracked"})
            timings.append(time.monotonic())
            signal.raise_signal(signal.SIGTERM)

        def close_tracked_terminal(_group, handle, *_args):
            self.assertTrue(executor.is_aborted())
            live_tids.remove(handle["tid"])
            signal.raise_signal(signal.SIGTERM)
            abort_steps.append("duplicate_ignored")
            return True

        def close_ledger_terminal(tid, **_kwargs):
            live_tids.discard(tid)
            return True

        def cancel_after_workers_stop(run_id, **kwargs):
            self.assertEqual(live_tids, {"t-caller", "t-remote"})
            self.assertEqual(self.ledger.get_run(run_id)["status"], "running")
            self.assertEqual(len(self.ledger.list_active_claims(run_id)), 1)
            self.assertTrue((self.ledger.run_dir(run_id) / "coordinator.pid").is_file())
            self.assertEqual(worktree_gc.coordinator_liveness([self.ledger.runs_root], run_id), "live")
            result = cancel_run(run_id, **kwargs)
            timings.append(time.monotonic())
            abort_steps.append("cancelled")
            return result

        with patch.dict(os.environ, {"HFLOW_DISABLE_WATCHDOG": "1", "HC_TERMINAL_ID": "t-caller"}), \
                patch.object(orch, "_reconcile_dead_runs_on_startup"), \
                patch.object(orch, "_runners", return_value=["codex"]), \
                patch.object(orch, "_run_solo", side_effect=interrupt_after_workers_start), \
                patch.object(orch, "_schedule_post_run_adapt") as adapt, \
                patch.object(self.ledger, "cancel_run", side_effect=cancel_after_workers_stop), \
                patch.object(executor, "cleanup_workers", wraps=executor.cleanup_workers) as cleanup, \
                patch.object(v1_driver, "herdr_app_ls", return_value={}), \
                patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=close_tracked_terminal), \
                patch.object(worktree_gc, "_watchdog_close", side_effect=close_ledger_terminal), \
                patch.object(prune, "read_terminal_inventory", side_effect=lambda: [
                    {"id": tid, "state": "live"} for tid in sorted(live_tids)
                ]):
            with self.assertRaises(KeyboardInterrupt):
                orch.execute()

        self.assertTrue(cleanup.call_args.kwargs.get("fast_abort"))
        adapt.assert_not_called()
        self.assertEqual(child.wait(timeout=3), -signal.SIGKILL)
        self.assertEqual(abort_steps, ["duplicate_ignored", "cancelled"])
        self.assertLess(timings[1] - timings[0], 3.0, "signal grace period expired before ledger cancellation")
        run = self.ledger.get_run(orch.run_id)
        self.assertEqual((run["status"], run["summary"]["reason"]), ("cancelled", "interrupted"))
        self.assertEqual(self.ledger.list_active_claims(orch.run_id), [])
        self.assertTrue(all(att["status"] == "cancelled" for att in self.ledger.list_attempts(orch.run_id)))
        run_dir = self.ledger.run_dir(orch.run_id)
        self.assertFalse((run_dir / "coordinator.pid").exists())
        lock = worktree_gc.acquire_coordinator_lock(run_dir)
        self.assertIsNotNone(lock)
        worktree_gc.release_coordinator_lock(lock, run_dir)

    def test_sighup_during_parallel_decompose_unblocks_threadpool_and_cleans_workers_fast(self):
        import signal as _signal
        import threading as _threading
        import time as _time

        if not hasattr(_signal, "SIGHUP"):
            self.skipTest("SIGHUP unavailable on this platform")

        abort_ev = _threading.Event()
        entered = _threading.Event()
        self.executor.abort_event = abort_ev
        orig_cleanup = self.executor.cleanup

        def tracked_cleanup():
            self.executor.events_order.append("cleanup")
            return orig_cleanup()

        self.executor.cleanup = tracked_cleanup

        def blocking_wait(task):
            entered.set()
            # Would block 30s if abort_event were not signalled by SIGHUP handler.
            abort_ev.wait(timeout=30.0)
            return {"ok": False, "status": "CANCELLED"}

        self.executor.on_wait = blocking_wait

        def send_sighup():
            entered.wait(timeout=5.0)
            _time.sleep(0.05)
            os.kill(os.getpid(), _signal.SIGHUP)

        spec = ExecutionSpec(
            "decompose-sighup", "demo", str(self.repo), "Decompose SIGHUP", "desc",
            formation="decompose", isolation="shared",
            subtasks=[
                {"id": "s1", "title": "S1", "description": "d1", "allowed_paths": ["s1.txt"], "runner_hint": "codex"},
                {"id": "s2", "title": "S2", "description": "d2", "allowed_paths": ["s2.txt"], "runner_hint": "claude"},
            ],
            target_branch="main",
        )
        sender = _threading.Thread(target=send_sighup, daemon=True)
        sender.start()
        t0 = _time.monotonic()
        with self.assertRaises(KeyboardInterrupt):
            self._orchestrator(spec).execute()
        elapsed = _time.monotonic() - t0
        sender.join(timeout=2.0)

        self.assertLess(elapsed, 3.0, f"SIGHUP teardown must not hang in ThreadPoolExecutor (took {elapsed:.2f}s)")
        self.assertTrue(self.executor.abort_requested)
        self.assertEqual(self.executor.cleanup_calls, 1)
        runs = self.ledger.list_runs()
        self.assertEqual(len(runs), 1)
        run_id = runs[0]["run_id"]
        self.assertEqual(runs[0]["status"], "cancelled")
        # coordinator.pid must be cleaned up on exit.
        self.assertFalse((self.ledger.run_dir(run_id) / "coordinator.pid").exists())
        # Active claims and attempts must not stay stuck running.
        self.assertEqual(self.ledger.list_active_claims(run_id), [])
        for att in self.ledger.list_attempts(run_id):
            self.assertNotEqual(att["status"], "running")

    def test_pair_reuses_terminals_across_turns_and_closes_them_before_final_qa(self):
        spec = ExecutionSpec(
            "pair-cleanup", "demo", str(self.repo), "Pair cleanup", "desc",
            formation="pair", verify_command="check", runners=["codex"], max_pair_cycles=2,
            qa_policy=QaPolicy(skip_audit=True), closeout_policy=CloseoutPolicy(mode="manual"),
            target_branch="main",
        )
        review_subjects: list[str] = []
        continued_tids: list[str] = []
        verify_tids: list[set[str]] = []

        def send_fix(handle, round_idx, _defects, _feedback):
            continued_tids.append(handle["tid"])
            handle["round"] = round_idx
            return handle

        def send_message(handle, text):
            continued_tids.append(handle["tid"])
            handle["subject_sha"] = text.split()[2]
            return True

        def wait_for_turn(handle):
            task = handle["task"]
            if task.readonly:
                subject_sha = handle["subject_sha"]
                review_subjects.append(subject_sha)
                passed = len(review_subjects) == 2
                return {
                    "subject_sha": subject_sha, "passed": passed, "decision": "pass" if passed else "fail",
                    "defects": [] if passed else ["Adjust the first draft"],
                }
            worktree = Path(task.work_dir)
            (worktree / "driver.txt").write_text(f"Turn {handle.get('round', 1)}\n", encoding="utf-8")
            _git(worktree, "add", "--", "driver.txt")
            _git(worktree, "commit", "-qm", "Driver revision")
            return {"returncode": 0}

        def verify(command, _work_dir, *, subject_sha=""):
            verify_tids.append(set(self.executor.live_tids))
            return VerifyResult("test", command, subject_sha, "pass", exit_code=0)

        self.executor.send_message = send_message
        self.executor.wait_worker = wait_for_turn
        self.executor.send_fix = send_fix
        self.executor.run_verify = verify
        result = self._orchestrator(spec).execute()

        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertEqual(result["pair_turns"], 2)
        self.assertEqual([task.role for task in self.executor.spawns], ["driver", "navigator"])
        self.assertEqual(len(set(review_subjects)), 2)
        self.assertEqual(continued_tids, ["t-2", "t-1", "t-2"])
        self.assertEqual(verify_tids, [{"t-1", "t-2"}, {"t-1", "t-2"}, set()])
        self.assertCountEqual(self.executor.cleaned_handles, [("driver", False), ("navigator", False)])

    @unittest.skipUnless(os.name == "posix", "requires POSIX coordinator locks")
    def test_startup_reconciliation_cancels_only_dead_run_in_this_repo(self):
        spec = ExecutionSpec("startup-reap", "demo", str(self.repo), "Startup reap", "desc", formation="solo")
        executor = HerdrFleetWorkerExecutor(spec, ledger=self.ledger)
        orch = self._orchestrator(spec, executor)
        self.ledger.create_run(spec, run_id="run-dead", base_sha=self.base)
        self.ledger.update_run_status("run-dead", "running")
        (self.ledger.run_dir("run-dead") / "coordinator.lock").touch()
        self.ledger.register_attempt("run-dead", spec.task_id, "att-dead", runner="codex", terminal_id="t-ledger")

        other_spec = replace(spec, repo_path=str(self.root / "other-repo"))
        self.ledger.create_run(other_spec, run_id="run-other", base_sha=self.base)
        self.ledger.update_run_status("run-other", "running")
        (self.ledger.run_dir("run-other") / "coordinator.lock").touch()
        inventory = [
            {"id": "t-untracked", "state": "live", "command": "env HFLOW_RUN_ID=run-dead codex"},
            {"id": "t-other", "state": "live", "command": "env HFLOW_RUN_ID=run-other codex"},
            {"id": "t-caller", "state": "live", "command": "env HFLOW_RUN_ID=run-dead codex"},
        ]
        finished_reconciling = Event()
        reconcile = orch._reconcile_dead_runs_on_startup

        def reconcile_for_test():
            try:
                reconcile()
            finally:
                finished_reconciling.set()

        with patch.dict(os.environ, {"HFLOW_DISABLE_WATCHDOG": "1", "HC_TERMINAL_ID": "t-caller"}), \
                patch.object(prune, "read_terminal_inventory", return_value=inventory), \
                patch.object(orch, "_reconcile_dead_runs_on_startup", side_effect=reconcile_for_test), \
                patch.object(orch, "_runners", return_value=["codex"]), \
                patch.object(orch, "_run_solo", return_value={"ok": True}), \
                patch.object(v1_driver, "close_terminal_by_id", return_value=True) as close_terminal:
            self.assertTrue(orch.execute()["ok"])
            self.assertTrue(finished_reconciling.wait(timeout=5), "startup reconciliation never finished")

        self.assertCountEqual([call.args[0] for call in close_terminal.call_args_list], ["t-ledger", "t-untracked"])
        self.assertEqual(self.ledger.get_run("run-dead")["status"], "cancelled")
        self.assertEqual(self.ledger.get_attempt("att-dead")["status"], "cancelled")
        self.assertEqual(self.ledger.get_run("run-other")["status"], "running")

    def test_shared_decompose_shard_check_symlinks_ignored_node_modules(self):
        (self.repo / ".gitignore").write_text("node_modules/\n", encoding="utf-8")
        _git(self.repo, "add", ".gitignore")
        _git(self.repo, "commit", "-qm", "ignore node_modules")
        pkg = self.repo / "node_modules" / "demo-pkg"
        pkg.mkdir(parents=True)
        (pkg / "index.txt").write_text("present\n", encoding="utf-8")

        seen_verify_dirs: list[tuple[str, bool]] = []

        def verify_in_dir(command, work_dir, *, subject_sha=""):
            has_nm = (Path(work_dir) / "node_modules" / "demo-pkg" / "index.txt").is_file()
            seen_verify_dirs.append((work_dir, has_nm))
            return VerifyResult("shard-1", command, subject_sha, "pass" if has_nm else "fail", exit_code=0 if has_nm else 1)

        self.executor.run_verify = verify_in_dir
        spec = ExecutionSpec(
            "decompose-nm", "demo", str(self.repo), "Decompose node_modules", "desc",
            formation="decompose", isolation="shared",
            qa_policy=QaPolicy(skip_audit=True),
            subtasks=[
                {
                    "id": "s1",
                    "title": "S1",
                    "description": "d1",
                    "allowed_paths": ["s1.txt"],
                    "required_checks": ["test -f node_modules/demo-pkg/index.txt"],
                    "runner_hint": "codex",
                },
            ],
            target_branch="main",
        )
        orch = self._orchestrator(spec)
        result = orch.execute()
        self.assertTrue(result["ok"], result)
        self.assertTrue(any(has_nm for _, has_nm in seen_verify_dirs), seen_verify_dirs)
        self.assertEqual(len(self.executor.spawns), 1, "shard check must pass on first attempt without spurious retry")

        # Audit workspaces keep symlink_node_modules=False by default.
        with tempfile.TemporaryDirectory() as audit_root:
            audit_dir = orch._review_workspace(str(self.repo), _git(self.repo, "rev-parse", "HEAD"), audit_root)
            self.assertFalse((Path(audit_dir) / "node_modules").exists())

    def test_shared_decompose_shard_check_hydrates_monorepo_deps_and_fresh_dist(self):
        (self.repo / ".gitignore").write_text("node_modules/\ndist/\n", encoding="utf-8")
        for rel in ("packages/core/package.json", "apps/daemon/package.json", "web/package.json"):
            path = self.repo / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("{}\n", encoding="utf-8")
        _git(
            self.repo, "add", ".gitignore",
            "packages/core/package.json", "apps/daemon/package.json", "web/package.json",
        )
        _git(self.repo, "commit", "-qm", "ignore deps and artifacts")

        (self.repo / "node_modules" / "demo-pkg").mkdir(parents=True)
        (self.repo / "node_modules" / "demo-pkg" / "index.txt").write_text("root-nm\n", encoding="utf-8")
        (self.repo / "packages" / "core" / "node_modules" / "core-pkg").mkdir(parents=True)
        (self.repo / "packages" / "core" / "node_modules" / "core-pkg" / "index.txt").write_text(
            "nested-nm\n", encoding="utf-8",
        )
        (self.repo / "apps" / "daemon" / "dist").mkdir(parents=True)
        (self.repo / "apps" / "daemon" / "dist" / "server.js").write_text("daemon\n", encoding="utf-8")
        (self.repo / "web" / "dist").mkdir(parents=True)
        (self.repo / "web" / "dist" / "app.js").write_text("web\n", encoding="utf-8")

        tracked_before = _git(self.repo, "ls-files")
        head_before = _git(self.repo, "rev-parse", "HEAD")
        seen_verify_dirs: list[tuple[str, dict[str, bool]]] = []

        def on_wait(task: WorkerTask):
            dist = Path(task.work_dir) / "dist"
            dist.mkdir(exist_ok=True)
            (dist / "fresh.js").write_text("fresh-build\n", encoding="utf-8")
            target = Path(task.work_dir) / f"{task.name}.txt"
            target.write_text(f"{task.name}\n", encoding="utf-8")
            _git(Path(task.work_dir), "add", "--", target.name)
            _git(Path(task.work_dir), "commit", "-qm", f"add {task.name}")
            return {"returncode": 0, "summary": f"{task.name} done"}

        def verify_in_dir(command, work_dir, *, subject_sha=""):
            root = Path(work_dir)
            present = {
                "root_nm": (root / "node_modules" / "demo-pkg" / "index.txt").is_file(),
                "nested_nm": (root / "packages" / "core" / "node_modules" / "core-pkg" / "index.txt").is_file(),
                "daemon_dist": (root / "apps" / "daemon" / "dist" / "server.js").is_file(),
                "web_dist": (root / "web" / "dist" / "app.js").is_file(),
                "fresh_dist": (root / "dist" / "fresh.js").is_file(),
                "isolated": root.resolve() != self.repo.resolve(),
            }
            seen_verify_dirs.append((work_dir, present))
            ok = all(present.values())
            return VerifyResult(
                "shard-1", command, subject_sha, "pass" if ok else "fail",
                exit_code=0 if ok else 1,
            )

        self.executor.on_wait = on_wait
        self.executor.run_verify = verify_in_dir
        spec = ExecutionSpec(
            "decompose-hydrate", "demo", str(self.repo), "Decompose hydration", "desc",
            formation="decompose", isolation="shared",
            qa_policy=QaPolicy(skip_audit=True),
            subtasks=[
                {
                    "id": "s1",
                    "title": "S1",
                    "description": "d1",
                    "allowed_paths": ["s1.txt"],
                    "required_checks": [
                        "test -f node_modules/demo-pkg/index.txt"
                        " && test -f packages/core/node_modules/core-pkg/index.txt"
                        " && test -f apps/daemon/dist/server.js"
                        " && test -f web/dist/app.js"
                        " && test -f dist/fresh.js",
                    ],
                    "runner_hint": "codex",
                },
            ],
            target_branch="main",
        )
        orch = self._orchestrator(spec)
        result = orch.execute()
        self.assertTrue(result["ok"], result)
        self.assertTrue(seen_verify_dirs, "shard check must run required_checks")
        self.assertTrue(all(all(flags.values()) for _, flags in seen_verify_dirs), seen_verify_dirs)
        self.assertEqual(len(self.executor.spawns), 1, "shard check must pass on first attempt without spurious retry")

        # Hydration and isolated checks must not rewrite tracked files in the main repo.
        self.assertEqual(
            set(_git(self.repo, "ls-files").splitlines()),
            set(tracked_before.splitlines()) | {"s1.txt"},
        )
        self.assertEqual(_git(self.repo, "diff", "--name-only"), "")
        self.assertEqual((self.repo / "node_modules" / "demo-pkg" / "index.txt").read_text(encoding="utf-8"), "root-nm\n")
        self.assertEqual(
            (self.repo / "packages" / "core" / "node_modules" / "core-pkg" / "index.txt").read_text(encoding="utf-8"),
            "nested-nm\n",
        )
        self.assertEqual((self.repo / "apps" / "daemon" / "dist" / "server.js").read_text(encoding="utf-8"), "daemon\n")
        self.assertEqual((self.repo / "web" / "dist" / "app.js").read_text(encoding="utf-8"), "web\n")
        self.assertEqual((self.repo / "dist" / "fresh.js").read_text(encoding="utf-8"), "fresh-build\n")
        subprocess.run(
            ["git", "-C", str(self.repo), "merge-base", "--is-ancestor", head_before, "HEAD"],
            check=True, capture_output=True, text=True,
        )

    def test_review_workspace_hydrates_fresh_work_dir_dist_with_repo_fallback(self):
        (self.repo / ".gitignore").write_text("node_modules/\ndist/\n", encoding="utf-8")
        (self.repo / "packages" / "core").mkdir(parents=True)
        (self.repo / "packages" / "core" / "package.json").write_text("{}\n", encoding="utf-8")
        _git(self.repo, "add", ".gitignore", "packages/core/package.json")
        _git(self.repo, "commit", "-qm", "ignore deps")
        (self.repo / "node_modules" / "demo-pkg").mkdir(parents=True)
        (self.repo / "node_modules" / "demo-pkg" / "index.txt").write_text("from-repo\n", encoding="utf-8")
        (self.repo / "packages" / "core" / "node_modules" / "core-pkg").mkdir(parents=True)
        (self.repo / "packages" / "core" / "node_modules" / "core-pkg" / "index.txt").write_text(
            "nested\n", encoding="utf-8",
        )

        worker = self.root / "worker"
        _git(self.repo, "clone", "--quiet", "--shared", str(self.repo), str(worker))
        (worker / "dist").mkdir()
        (worker / "dist" / "fresh.js").write_text("from-work-dir\n", encoding="utf-8")
        self.assertFalse((self.repo / "dist").exists())

        spec = ExecutionSpec(
            "review-hydrate", "demo", str(self.repo), "Review hydrate", "desc",
            formation="decompose", isolation="shared",
            qa_policy=QaPolicy(skip_audit=True),
            target_branch="main",
        )
        orch = self._orchestrator(spec)
        head = _git(self.repo, "rev-parse", "HEAD")
        with tempfile.TemporaryDirectory() as clean_root:
            clean = orch._review_workspace(str(worker), head, clean_root)
            self.assertFalse((Path(clean) / "node_modules").exists())
            self.assertFalse((Path(clean) / "dist").exists())
        with tempfile.TemporaryDirectory() as hydrated_root:
            hydrated = Path(orch._review_workspace(str(worker), head, hydrated_root, hydrate=True))
            self.assertTrue((hydrated / "node_modules" / "demo-pkg" / "index.txt").is_file())
            self.assertTrue((hydrated / "packages" / "core" / "node_modules" / "core-pkg" / "index.txt").is_file())
            self.assertEqual((hydrated / "dist" / "fresh.js").read_text(encoding="utf-8"), "from-work-dir\n")
        self.assertFalse((self.repo / "dist").exists())
        self.assertEqual((self.repo / "node_modules" / "demo-pkg" / "index.txt").read_text(encoding="utf-8"), "from-repo\n")


class WorkerLogArchiveTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="test-hflow-log-archive-")
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.ledger = Ledger(self.root / "ledger.db", runs_root=self.root / "runs")
        spec = ExecutionSpec("exec-log", "demo", str(self.root), "Exec", "desc", formation="solo")
        self.executor = HerdrFleetWorkerExecutor(spec, ledger=self.ledger)
        self.run_id = "run-archive-1"
        self.attempt_id = "att-archive-1"
        self.worker_name = "candidate-1"

    def _log_file(self, *, attempt_id: str | None = None, name: str | None = None, round_idx: int = 1) -> Path:
        attempt = attempt_id or self.attempt_id
        worker = name or self.worker_name
        return self.root / "runs" / self.run_id / "logs" / f"{attempt}-{worker}-r{round_idx}.log"

    def _handle(self, *, tid: str = "t-log-1") -> dict:
        identity = WorkerIdentity(True, self.run_id, "task-1", self.attempt_id, self.worker_name, "candidate")
        task = WorkerTask(
            self.worker_name, "grok", str(self.root), branch="hf-log-1", role="candidate", run_id=self.run_id,
        )
        return {
            "task": task,
            "identity": identity,
            "tid": tid,
            "name": self.worker_name,
            "round": 1,
            "remote": False,
            "branch": "hf-log-1",
            "work_dir": str(self.root),
            "batch_dir": self.root,
        }

    def test_cleanup_archives_terminal_before_close(self):
        handle = self._handle()
        self.executor._workers.append(handle)
        events: list[str] = []

        def fake_run(cmd, *args, **kwargs):
            events.append("read")
            self.assertEqual(cmd[:4], ["hc", "read", "--lines", "400"])
            self.assertEqual(cmd[-1], handle["tid"])
            self.assertTrue(kwargs.get("capture_output"))
            self.assertTrue(kwargs.get("text"))
            self.assertEqual(kwargs.get("errors"), "replace")
            self.assertEqual(kwargs.get("timeout"), 3)
            return subprocess.CompletedProcess(cmd, 0, stdout="worker said hello\n", stderr="")

        def fake_close(_group, worker):
            events.append("close")
            self.assertEqual(worker["tid"], handle["tid"])
            self.assertEqual(self._log_file().read_text(encoding="utf-8"), "worker said hello\n")

        with patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch("hflow.executor.subprocess.run", side_effect=fake_run), \
                patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=fake_close):
            result = self.executor.cleanup()

        self.assertTrue(result["ok"], result)
        self.assertEqual(events, ["read", "close"])
        self.assertEqual(handle["log_path"], str(self._log_file()))
        self.assertIn((handle["tid"], 1), handle["_archived_log_keys"])

    def test_repeated_cleanup_does_not_overwrite_archived_log(self):
        handle = self._handle()
        self.executor._workers.append(handle)
        reads = {"n": 0}

        def fake_run(cmd, *args, **kwargs):
            reads["n"] += 1
            text = "first transcript\n" if reads["n"] == 1 else "REPLACED TRANSCRIPT\n"
            return subprocess.CompletedProcess(cmd, 0, stdout=text, stderr="")

        closed: list[str] = []
        with patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch("hflow.executor.subprocess.run", side_effect=fake_run), \
                patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=lambda _g, w: closed.append(w["tid"])):
            first = self.executor.cleanup()
            self.executor._workers.append(handle)
            second = self.executor.cleanup()

        self.assertTrue(first["ok"], first)
        self.assertTrue(second["ok"], second)
        self.assertEqual(closed, [handle["tid"], handle["tid"]])
        self.assertEqual(self._log_file().read_text(encoding="utf-8"), "first transcript\n")
        self.assertEqual(reads["n"], 1)

    def test_failing_hc_read_does_not_block_terminal_cleanup(self):
        cases = (
            subprocess.TimeoutExpired(["hc", "read"], 3),
            OSError("hc read failed"),
        )
        for exc in cases:
            with self.subTest(exc=type(exc).__name__):
                handle = self._handle(tid=f"t-{type(exc).__name__}")
                self.executor._workers.append(handle)
                closed: list[str] = []

                def fake_run(_cmd, *args, **kwargs):
                    raise exc

                def fake_close(_group, worker):
                    closed.append(worker["tid"])

                with patch.object(v1_driver, "hc_bin", return_value="hc"), \
                        patch("hflow.executor.subprocess.run", side_effect=fake_run), \
                        patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=fake_close):
                    result = self.executor.cleanup()

                self.assertTrue(result["ok"], result)
                self.assertEqual(closed, [handle["tid"]])
                self.assertFalse(self._log_file().exists())
                self.assertNotIn("log_path", handle)

    def test_wait_worker_attaches_archived_log_path(self):
        handle = self._handle()

        def fake_run(cmd, *args, **kwargs):
            return subprocess.CompletedProcess(cmd, 0, stdout="wait transcript\n", stderr="")

        with patch.object(v1_driver, "wait_single_worker", return_value=("FAILED", {})), \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch("hflow.executor.subprocess.run", side_effect=fake_run):
            result = self.executor.wait_worker(handle)

        self.assertEqual(result["log_path"], str(self._log_file()))
        self.assertEqual(self._log_file().read_text(encoding="utf-8"), "wait transcript\n")
        self.assertFalse(result["done"])
        self.assertEqual(handle["result"]["log_path"], str(self._log_file()))

    def test_send_fix_archives_before_closing_dead_terminal(self):
        handle = self._handle()
        events: list[str] = []

        def fake_run(cmd, *args, **kwargs):
            if len(cmd) > 1 and cmd[1] == "read":
                events.append("read")
                return subprocess.CompletedProcess(cmd, 0, stdout="before replace\n", stderr="")
            events.append("send")
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="")

        def fake_close(_group, _handle):
            events.append("close")
            self.assertEqual(self._log_file().read_text(encoding="utf-8"), "before replace\n")

        with patch.object(self.executor, "send_message", return_value=False), \
                patch.object(self.executor, "spawn_worker", return_value={"spawned": True}) as spawned, \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch("hflow.executor.subprocess.run", side_effect=fake_run), \
                patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=fake_close):
            result = self.executor.send_fix(handle, 2, ["defect"], "please fix")

        self.assertEqual(events, ["send", "read", "close"])
        self.assertEqual(result, {"spawned": True})
        self.assertNotIn("tid", handle)
        spawned.assert_called_once()

    def test_archive_skips_without_tid_and_falls_back_without_run_dir(self):
        missing = self._handle()
        missing["tid"] = ""
        with patch("hflow.executor.subprocess.run") as run:
            self.assertEqual(self.executor._archive_worker_log(missing), "")
        run.assert_not_called()

        class BareLedger:
            def __init__(self, db_path: Path):
                self.db_path = db_path

        self.executor.ledger = BareLedger(self.root / "ledger.db")
        handle = self._handle()

        def fake_run(cmd, *args, **kwargs):
            return subprocess.CompletedProcess(cmd, 0, stdout="fallback transcript\n", stderr="")

        with patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch("hflow.executor.subprocess.run", side_effect=fake_run):
            archived = self.executor._archive_worker_log(handle)

        expected = self.root / "runs" / self.run_id / "logs" / f"{self.attempt_id}-{self.worker_name}-r1.log"
        self.assertEqual(archived, str(expected))
        self.assertEqual(expected.read_text(encoding="utf-8"), "fallback transcript\n")

    def test_executor_passes_abort_event_to_wait_and_cleans_worker_spawned_during_abort(self):
        handle = self._handle(tid="t-abort-wait")
        captured_kwargs: dict = {}

        def fake_wait(w, batch_dir, deadline, **kwargs):
            captured_kwargs.update(kwargs)
            return "CANCELLED", None

        with patch.object(v1_driver, "wait_single_worker", side_effect=fake_wait), \
                patch.object(self.executor, "_archive_worker_log", return_value=""):
            res = self.executor.wait_worker(handle)
        self.assertIs(captured_kwargs.get("stop_event"), self.executor._abort_event)
        self.assertFalse(res["ok"])
        self.assertEqual(res["status"], "CANCELLED")

        # If abort fires concurrently while _spawn_herdr is launching a terminal,
        # spawn_worker must clean up that terminal immediately instead of leaking it.
        cleaned_tids: list[str] = []
        task = WorkerTask("late-worker", "codex", str(self.root), role="shard", run_id=self.run_id)

        def fake_spawn_herdr(h, prompt, extra_env, caller):
            h["tid"] = "t-late-leak"
            h["name"] = "late-worker"
            h["batch_dir"] = self.root
            self.executor.request_abort()

        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}), \
                patch.object(self.executor, "_spawn_herdr", side_effect=fake_spawn_herdr), \
                patch.object(self.executor, "_archive_worker_log", return_value=""), \
                patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=lambda _g, w: cleaned_tids.append(w["tid"]) or True):
            with self.assertRaises(KeyboardInterrupt):
                self.executor.spawn_worker(task)

        self.assertEqual(cleaned_tids, ["t-late-leak"])
        self.assertEqual(self.executor._workers, [])

    def test_watchdog_command_and_inventory_abort_and_verify_keyboard_interrupt(self):
        import sys
        import time
        from hflow import resources, worktree_gc

        spec = ExecutionSpec("audit-regress", "demo", str(self.root), "Audit", "desc", formation="solo")
        orch = FormationOrchestrator(
            spec, self.executor, emitter=EventEmitter(json_mode=True, stream=io.StringIO()),
            ledger=self.ledger, comms=EventComms(self.ledger, EventEmitter(json_mode=True, stream=io.StringIO())),
            memory=SharedMemory(self.ledger, EventComms(self.ledger, EventEmitter(json_mode=True, stream=io.StringIO()))),
            resources=ResourceManager(self.ledger),
        )
        orch.run_id = self.ledger.create_run(spec, base_sha="a" * 40, resolved_mode="solo")["run_id"]
        src_cli = str(Path(cli.__file__).resolve())
        with patch.object(sys, "argv", [src_cli, "run"]), \
                patch.object(cli, "_RESOLVED_CLI_ENTRY", src_cli):
            launch = orch._watchdog_command(9, self.root / "runs" / orch.run_id)
        self.assertIsNotNone(launch)
        cmd, env = launch
        self.assertEqual(cmd[:3], [sys.executable, "-m", "hflow.cli"])
        self.assertIn(worktree_gc.WATCHDOG_INTERNAL_FLAG, cmd)
        self.assertIn(str(Path(src_cli).parents[1]), env.get("PYTHONPATH", "").split(os.pathsep))

        # _close_ledger_workers must still catch HFLOW_RUN_ID terminals when attempts have empty terminal_id.
        closed: list[str] = []
        fake_inv = [{"address": "t-inv-only", "state": "live", "command": f"env HFLOW_RUN_ID={orch.run_id} grok"}]
        with patch.object(worktree_gc, "_inventory", return_value=fake_inv), \
                patch.object(worktree_gc, "_close_terminals", side_effect=lambda tids, _fn, _errs: closed.extend(tids) or tids):
            orch._close_ledger_workers()
        self.assertEqual(closed, ["t-inv-only"])

        # Main-thread KeyboardInterrupt during _run_abortable_shell must kill the child process group.
        marker = self.root / "shell-pgid"
        killed_pids: list[int] = []

        def interrupt_on_wait(_timeout):
            deadline = time.monotonic() + 3.0
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            raise KeyboardInterrupt("simulated SIGTERM")

        fake_stop = type("Stop", (), {"is_set": lambda self: False, "wait": lambda self, t: interrupt_on_wait(t)})()
        res = VerifyResult("check", "sleep 30", "", "fail")
        with self.assertRaises(KeyboardInterrupt):
            resources._run_abortable_shell(
                res,
                f"echo $$ > {marker}; exec sleep 30",
                str(self.root),
                30,
                fake_stop,
                lambda p: killed_pids.append(p.pid),
            )
        self.assertTrue(killed_pids)
        pid = killed_pids[0]
        deadline = time.monotonic() + 2.0
        alive = True
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                alive = False
                break
            time.sleep(0.02)
        self.assertFalse(alive, f"verification process group {pid} leaked after KeyboardInterrupt")


if __name__ == "__main__":
    unittest.main()
