from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier, Thread
import textwrap
import unittest
from unittest.mock import Mock, patch

from hflow import worktree_gc as gc
from hflow.contracts import BoardTask, ExecutionSpec, TaskBoard, WriteClaim
from hflow.ledger import Ledger


class TemporaryWorkspace(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.runs = self.root / "runs"
        self.ledger = Ledger(self.root / "ledger.sqlite3", self.runs)
        self.repo = self.root / "repo"
        self.run_id = "run-test-stop"
        self.herdr_state = self.root / "herdr-state"
        self.herdr_state.mkdir()
        environment = patch.dict(os.environ, {"HC_SOCKET": str(self.herdr_state / "core.sock"), "HC_TERMINAL_ID": ""})
        environment.start()
        self.addCleanup(environment.stop)

    def make_run(self, status, *, run_id=None, repo=None, base_sha=""):
        run_id = run_id or self.run_id
        spec = ExecutionSpec("task", "project", str(repo or self.repo), "Title", "Description", target_branch="main")
        self.ledger.create_run(spec, run_id=run_id, base_sha=base_sha)
        self.ledger.update_run_status(run_id, status)
        return self.ledger.run_dir(run_id)

    def attempt(self, attempt_id, *, run_id=None, **kwargs):
        return self.ledger.register_attempt(run_id or self.run_id, "task", attempt_id, runner="codex", **kwargs)


class CancelRunTests(TemporaryWorkspace):
    def setUp(self):
        super().setUp()
        self.run_dir = self.make_run("running")
        self.ledger.update_run_status(self.run_id, "running", summary={"prior": "kept"})
        self.ledger.save_board(TaskBoard(self.run_id, tasks=[
            BoardTask("task", "Active", status="running"),
            BoardTask("queued", "Pending", status="queued"),
            BoardTask("done", "Finished", status="completed"),
        ]))
        self.attempt("active")
        self.attempt("done", status="completed")
        self.ledger.acquire_claim(WriteClaim("claim", self.run_id, "task", "active", "/workspace", ["src"]))
        self.ledger.reserve_quota("runner", "active")
        self.ledger.reserve_quota("runner", "done")

    def board_statuses(self):
        return {task.id: task.status for task in self.ledger.get_board(self.run_id).tasks}

    def test_cancel_updates_run_work_and_resources_in_scope_and_is_idempotent(self):
        self.make_run("running", run_id="run-other")
        self.attempt("other", run_id="run-other")
        self.ledger.acquire_claim(WriteClaim("other-claim", "run-other", "task", "other", "/workspace", ["docs"]))
        self.ledger.reserve_quota("runner", "other")

        result = self.ledger.cancel_run(self.run_id, reason="operator", summary_extra={"ticket": "123"})
        self.assertTrue(result["ok"])
        record = self.ledger.get_run(self.run_id)
        self.assertEqual(record["status"], "cancelled")
        self.assertEqual(record["summary"], {"reason": "operator", "prior": "kept", "ticket": "123"})
        running = self.ledger.get_attempt("active")
        self.assertEqual((running["status"], running["error"]), ("cancelled", "operator"))
        self.assertEqual(self.ledger.get_attempt("done")["status"], "completed")
        self.assertEqual(self.board_statuses(), {"task": "cancelled", "queued": "cancelled", "done": "completed"})
        projected_board = json.loads((self.run_dir / "board.json").read_text(encoding="utf-8"))
        self.assertEqual(projected_board, self.ledger.get_board(self.run_id).to_dict())
        self.assertEqual(self.ledger.list_active_claims(self.run_id), [])
        self.assertEqual(self.ledger.get_quota_bucket("runner").in_flight, 1)
        self.assertEqual(self.ledger.get_run("run-other")["status"], "running")
        self.assertEqual(self.ledger.get_attempt("other")["status"], "running")
        self.assertEqual([claim.claim_id for claim in self.ledger.list_active_claims("run-other")], ["other-claim"])

        self.assertTrue(self.ledger.cancel_run(self.run_id, reason="retry", summary_extra={"ticket": "987"})["ok"])
        self.assertEqual(self.ledger.get_run(self.run_id), record)
        self.assertEqual(self.ledger.get_attempt("active"), running)

    def test_cancel_rolls_back_if_resource_release_fails(self):
        prior_board = (self.run_dir / "board.json").read_bytes()
        with closing(self.ledger._connect()) as db:
            db.execute("""CREATE TRIGGER fail_release BEFORE DELETE ON quota_leases
                          BEGIN SELECT RAISE(ABORT, 'forced release failure'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "forced release failure"):
            self.ledger.cancel_run(self.run_id)
        self.assertEqual(self.ledger.get_run(self.run_id)["status"], "running")
        self.assertEqual(self.ledger.get_attempt("active")["status"], "running")
        self.assertEqual(self.board_statuses()["queued"], "queued")
        self.assertEqual((self.run_dir / "board.json").read_bytes(), prior_board)
        self.assertEqual(len(self.ledger.list_active_claims(self.run_id)), 1)
        self.assertEqual(self.ledger.get_quota_bucket("runner").in_flight, 2)

    def test_cancel_refuses_missing_and_completed_runs(self):
        self.ledger.update_run_status(self.run_id, "completed")
        self.assertEqual(self.ledger.cancel_run("run-missing"), {"ok": False, "reason": "not_found"})
        self.assertEqual(self.ledger.cancel_run(self.run_id), {"ok": False, "reason": "already_completed"})
        self.assertEqual(self.ledger.get_attempt("active")["status"], "running")
        self.assertEqual(self.ledger.get_run(self.run_id)["summary"], {"prior": "kept"})


class CoordinatorLivenessTests(TemporaryWorkspace):
    @unittest.skipUnless(os.name == "posix", "requires POSIX advisory locking")
    def test_lock_takes_priority_over_pid_and_is_nonblocking(self):
        run_dir = self.make_run("running")
        (run_dir / "coordinator.pid").write_text(str(os.getpid()), encoding="utf-8")
        with patch("hflow.worktree_gc.os.kill", side_effect=AssertionError("lock is conclusive")):
            lock = gc.acquire_coordinator_lock(run_dir)
            self.assertIsNotNone(lock)
            try:
                self.assertIsNone(gc.acquire_coordinator_lock(run_dir))
                self.assertEqual(gc.coordinator_liveness([self.runs], self.run_id), "live")
            finally:
                gc.release_coordinator_lock(lock)
            self.assertEqual(gc.coordinator_liveness([self.runs], self.run_id), "dead")

    def test_pid_formats_permissions_and_age_fallback(self):
        run_dir = self.make_run("running")
        pid_path = run_dir / "coordinator.pid"
        for pid_text in ("54321", '{"pid": 54321, "run_id": "run-test-stop"}'):
            with self.subTest(pid_text=pid_text):
                pid_path.write_text(pid_text, encoding="utf-8")
                for err, expected in ((None, "live"), (PermissionError(), "live"), (ProcessLookupError(), "dead")):
                    with patch("hflow.worktree_gc.os.kill", side_effect=err) as kill:
                        self.assertEqual(gc.coordinator_liveness([self.runs], self.run_id), expected)
                        kill.assert_called_once_with(54321, 0)
        pid_path.unlink()
        now = 1_700_000_000
        timestamp = datetime.fromtimestamp(now - 10, timezone.utc).isoformat()
        self.assertEqual(gc.coordinator_liveness([self.runs], self.run_id, updated_at=timestamp, now=now,
                                                grace_secs=10), "unknown")
        self.assertEqual(gc.coordinator_liveness([self.runs], self.run_id, updated_at=timestamp, now=now + 1,
                                                grace_secs=10), "dead")
        self.assertEqual(gc.coordinator_liveness([self.runs], self.run_id, updated_at="bad", now=now), "unknown")


@unittest.skipUnless(shutil.which("git"), "requires Git")
class RealGitTests(TemporaryWorkspace):
    def setUp(self):
        super().setUp()
        self.repo.mkdir()
        self.git_env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.git_env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        env = patch.dict(os.environ, self.git_env, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "HFlow Test")
        self.git("config", "user.email", "hflow@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        (self.repo / ".gitignore").write_text("node_modules\n", encoding="utf-8")
        self.git("add", ".gitignore")
        self.git("commit", "-qm", "Base")
        self.base_sha = self.git("rev-parse", "HEAD")

    def git(self, *args, cwd=None):
        return subprocess.run(["git", "-C", str(cwd or self.repo), *args], check=True, capture_output=True,
                              text=True, timeout=10).stdout.strip()

    def worktree(self, branch):
        path = self.root / f"hflow-{branch.replace('/', '-')}" / "worktree"
        path.parent.mkdir()
        self.git("worktree", "add", "-qb", branch, str(path))
        return {"work_dir": str(path), "branch": branch}, path

    def branch_names(self):
        return set(self.git("for-each-ref", "--format=%(refname:short)", "refs/heads").splitlines())

    @unittest.skipUnless(os.name == "posix", "requires symlinks")
    def test_clean_merged_checkout_and_ignored_hydration_link_are_removed(self):
        attempt, path = self.worktree("hf-merged")
        self.git("commit", "--allow-empty", "-qm", "Merged commit", cwd=path)
        self.git("merge", "--ff-only", "hf-merged")
        cache = self.root / "dependency-cache"
        cache.mkdir()
        (cache / "keep").write_text("dependency", encoding="utf-8")
        (path / "node_modules").symlink_to(cache, target_is_directory=True)

        plans = gc.plan_run_git_gc(self.repo, [attempt], run_id=self.run_id, base_sha=self.base_sha)
        self.assertEqual([(p.action, p.unique_commits, p.dirty) for p in plans], [("remove", [], False)])
        self.assertTrue(path.is_dir())
        report = gc.apply_run_git_gc(plans)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.removed_worktrees, [str(path)])
        self.assertEqual(report.removed_branches, ["hf-merged"])
        self.assertFalse(path.parent.exists())
        self.assertEqual((cache / "keep").read_text(encoding="utf-8"), "dependency")

    def test_dirty_and_unique_commits_require_explicit_discard(self):
        attempt, path = self.worktree("opc/candidate")
        self.git("commit", "--allow-empty", "-qm", "Unique commit", cwd=path)
        unique_sha = self.git("rev-parse", "HEAD", cwd=path)
        (path / "untracked").touch()
        plans = gc.plan_run_git_gc(self.repo, [attempt], base_sha=self.base_sha)
        self.assertEqual([(p.action, p.unique_commits, p.dirty) for p in plans], [("keep", [unique_sha], True)])
        self.assertEqual(gc.apply_run_git_gc(plans).kept_paths, [str(path)])
        self.assertIn("opc/candidate", self.branch_names())
        self.assertTrue(path.is_dir())

        plans = gc.plan_run_git_gc(self.repo, [attempt], base_sha=self.base_sha, discard_unmerged=True)
        report = gc.apply_run_git_gc(plans)
        self.assertTrue(report.ok, report.errors)
        self.assertFalse(path.exists())
        self.assertNotIn("opc/candidate", self.branch_names())

    def test_base_only_branch_is_removed_when_target_and_head_are_unrelated(self):
        attempt, path = self.worktree("hf-base-only")
        self.git("switch", "--orphan", "unrelated")
        self.git("commit", "--allow-empty", "-qm", "Unrelated target")
        target_sha = self.git("rev-parse", "HEAD")
        self.assertNotEqual(target_sha, self.base_sha)

        plans = gc.plan_run_git_gc(self.repo, [attempt], target_branch="unrelated", base_sha=self.base_sha)
        self.assertEqual([(plan.action, plan.unique_commits) for plan in plans], [("remove", [])])
        result = gc.apply_run_git_gc(plans)
        self.assertTrue(result.ok, result.errors)
        self.assertEqual(result.removed_branches, ["hf-base-only"])
        self.assertFalse(path.exists())
        self.assertEqual(self.git("rev-parse", "HEAD"), target_sha)

    @unittest.skipUnless(os.name == "posix", "requires symlinks")
    def test_active_main_symlink_and_unmanaged_worktrees_are_protected(self):
        active_parent, parent_path = self.worktree("hf-parent-active")
        active_child, child_path = self.worktree("hf-child-active")
        linked_attempt, linked_path = self.worktree("hf-linked")
        unmanaged, unmanaged_path = self.worktree("user-feature")
        link = self.root / "checkout-link"
        link.symlink_to(linked_path, target_is_directory=True)
        self.git("branch", "hf-wrong-main")
        main = {"work_dir": str(self.repo), "branch": "hf-wrong-main"}

        plans = gc.plan_run_git_gc(
            self.repo, [active_parent, active_child, main, unmanaged],
            extra_worktrees=[(str(link), linked_attempt["branch"])], discard_unmerged=True,
            active_paths={str(parent_path.parent), str(child_path / "in-use")},
        )
        report = gc.apply_run_git_gc(plans)
        self.assertEqual(report.removed_worktrees, [])
        self.assertEqual(report.removed_branches, [])
        self.assertEqual(self.branch_names(), {"main", "hf-parent-active", "hf-child-active", "hf-wrong-main",
                                               "hf-linked", "user-feature"})
        for path in (self.repo, parent_path, child_path, linked_path, unmanaged_path):
            self.assertTrue(path.is_dir())
        self.assertTrue(link.is_symlink())

    def test_worktree_dirtied_after_planning_is_preserved(self):
        attempt, path = self.worktree("hf-new-dirt")
        plans = gc.plan_run_git_gc(self.repo, [attempt], base_sha=self.base_sha)
        self.assertEqual([plan.action for plan in plans], ["remove"])
        (path / "new-output").write_text("keep me", encoding="utf-8")
        gc.apply_run_git_gc(plans)
        self.assertEqual((path / "new-output").read_text(encoding="utf-8"), "keep me")
        self.assertIn("hf-new-dirt", self.branch_names())

    def test_stale_prune_ignores_unmanaged_registration_and_keeps_live_checkout(self):
        _, managed = self.worktree("hf-stale")
        _, live = self.worktree("hf-live")
        unmanaged = self.root / "ordinary-checkout"
        self.git("worktree", "add", "-qb", "user-stale", str(unmanaged))
        shutil.rmtree(managed)
        shutil.rmtree(unmanaged)
        self.assertEqual(gc.prune_stale_registrations(self.repo), [str(managed)])
        inventory = self.git("worktree", "list", "--porcelain")
        self.assertNotIn(str(managed), inventory)
        self.assertIn(str(unmanaged), inventory)
        self.assertIn(str(live), inventory)
        self.assertEqual(gc.prune_stale_registrations(self.repo), [])

    def test_stop_dry_run_and_keep_git_then_default_stop(self):
        attempt, path = self.worktree("hf-stop")
        self.make_run("awaiting_closeout", base_sha=self.base_sha)
        self.attempt("git-attempt", **attempt)
        dry = gc.plan_stop_run(self.ledger, self.run_id, runs_dirs=[self.runs])
        self.assertTrue(dry.ok)
        self.assertTrue(dry.dry_run)
        self.assertEqual([plan.action for plan in dry.git_gc.plans], ["remove"])
        self.assertTrue(path.is_dir())
        self.assertEqual(self.ledger.get_run(self.run_id)["status"], "awaiting_closeout")

        keep = gc.execute_stop_run(self.ledger, self.run_id, runs_dirs=[self.runs], keep_git=True, list_terminals_fn=list)
        self.assertTrue(keep.ok, keep.errors)
        self.assertTrue(path.is_dir())
        self.assertIn("hf-stop", self.branch_names())

        second, second_path = self.worktree("hf-stop-default")
        self.make_run("failed", run_id="run-stop-default", base_sha=self.base_sha)
        self.attempt("git-attempt-default", run_id="run-stop-default", **second)
        result = gc.execute_stop_run(self.ledger, "run-stop-default", runs_dirs=[self.runs], list_terminals_fn=list)
        self.assertTrue(result.ok, result.errors)
        self.assertEqual(result.git_gc.removed_worktrees, [str(second_path)])
        self.assertFalse(second_path.exists())
        self.assertTrue(path.is_dir())

    def test_stop_preserves_checkout_when_terminal_close_fails_and_retries(self):
        attempt, path = self.worktree("hf-close-retry")
        self.make_run("running", base_sha=self.base_sha)
        self.attempt("retry-attempt", terminal_id="retry-terminal", **attempt)
        close = Mock(side_effect=[False, True])
        failed = gc.execute_stop_run(self.ledger, self.run_id, runs_dirs=[self.runs], close_terminal_fn=close,
                                     list_terminals_fn=list, reason="initial_stop")
        self.assertFalse(failed.ok)
        self.assertEqual(self.ledger.get_run(self.run_id)["status"], "cancelled")
        self.assertTrue(path.is_dir())
        self.assertIn("hf-close-retry", self.branch_names())

        retried = gc.execute_stop_run(self.ledger, self.run_id, runs_dirs=[self.runs], close_terminal_fn=close,
                                      list_terminals_fn=list, reason="retry_stop")
        self.assertTrue(retried.ok, retried.errors)
        self.assertEqual(retried.closed_terminals, ["retry-terminal"])
        self.assertEqual(retried.git_gc.removed_worktrees, [str(path)])
        self.assertFalse(path.exists())
        self.assertEqual(self.ledger.get_run(self.run_id)["summary"]["reason"], "initial_stop")

    def test_stop_protects_checkout_shared_with_an_active_run(self):
        attempt, path = self.worktree("hf-shared")
        self.make_run("awaiting_closeout", base_sha=self.base_sha)
        self.attempt("stopped-attempt", **attempt)
        self.make_run("running", run_id="run-still-active", base_sha=self.base_sha)
        self.attempt("active-attempt", run_id="run-still-active", **attempt)

        result = gc.execute_stop_run(self.ledger, self.run_id, runs_dirs=[self.runs], discard_unmerged=True,
                                     list_terminals_fn=list)
        self.assertTrue(result.ok, result.errors)
        self.assertEqual(result.git_gc.kept_paths, [str(path)])
        self.assertTrue(path.is_dir())
        self.assertIn("hf-shared", self.branch_names())
        self.assertEqual(self.ledger.get_run("run-still-active")["status"], "running")


def terminal(tid, run_id, **extra):
    return {"id": tid, "name": f"hf-{tid}", "state": "live", "env": {"HFLOW_RUN_ID": run_id}, **extra}


class ReconcileAndStopTests(TemporaryWorkspace):
    @unittest.skipUnless(os.name == "posix", "requires POSIX advisory locking")
    def test_reconcile_dry_run_and_apply_close_only_local_run_terminals_in_parallel(self):
        run_dir = self.make_run("paused")
        lock = gc.acquire_coordinator_lock(run_dir)
        self.assertIsNotNone(lock)
        gc.release_coordinator_lock(lock)
        (run_dir / "coordinator.pid").write_text("43210", encoding="utf-8")
        self.make_run("running", run_id="run-fresh")
        self.make_run("running", run_id="run-other-repo", repo=self.root / "other")
        self.attempt("ledger", terminal_id="ledger-only")
        self.attempt("caller", terminal_id="caller")
        self.attempt("remote-host", host="remote", terminal_id="worker-remote")
        self.attempt("qualified-attempt", terminal_id="remote/qualified-attempt")
        self.ledger.reserve_quota("runner", "ledger")
        rows = [
            terminal("ledger-only", self.run_id),
            terminal("inventory-only", self.run_id),
            terminal("caller", self.run_id),
            terminal("different-run", f"{self.run_id}-suffix"),
            terminal("remote-inventory", self.run_id, address="lab-mini/remote-inventory"),
            terminal("other-repo", "run-other-repo"),
            terminal("finished", self.run_id, state="finished"),
        ]
        close = Mock(return_value=True)
        with patch.dict(os.environ, HC_TERMINAL_ID="caller"):
            dry = gc.reconcile_dead_runs(self.ledger, [self.runs], repo_path=self.repo, apply=False,
                                         close_terminal_fn=close, list_terminals_fn=lambda: rows)
            self.assertEqual(dry["reconciled_runs"], [self.run_id])
            self.assertEqual(dry["closed_terminals"], [])
            close.assert_not_called()
            self.assertEqual(self.ledger.get_run(self.run_id)["status"], "paused")
            self.assertTrue((run_dir / "coordinator.pid").is_file())
            self.assertTrue((run_dir / "coordinator.lock").is_file())

            barrier = Barrier(2, timeout=3)

            def close_in_parallel(tid):
                barrier.wait()
                return True

            close.side_effect = close_in_parallel
            result = gc.reconcile_dead_runs(self.ledger, [self.runs], repo_path=self.repo,
                                            close_terminal_fn=close, list_terminals_fn=lambda: rows)
        self.assertTrue(result["ok"], result["errors"])
        self.assertEqual(result["reconciled_runs"], [self.run_id])
        self.assertCountEqual(result["closed_terminals"], ["ledger-only", "inventory-only"])
        self.assertCountEqual([call.args[0] for call in close.call_args_list], ["ledger-only", "inventory-only"])
        self.assertEqual(self.ledger.get_run(self.run_id)["summary"]["reason"], "dead_coordinator")
        self.assertEqual(self.ledger.get_quota_bucket("runner").in_flight, 0)
        self.assertEqual(self.ledger.get_run("run-fresh")["status"], "running")
        self.assertEqual(self.ledger.get_run("run-other-repo")["status"], "running")
        self.assertFalse((run_dir / "coordinator.pid").exists())
        self.assertFalse((run_dir / "coordinator.lock").exists())

    def test_reconcile_checks_runs_beyond_default_listing_limit_and_filters_by_repo(self):
        run_dir = self.make_run("running")
        (run_dir / "coordinator.pid").write_text("54321", encoding="utf-8")
        other = self.make_run("running", run_id="run-other", repo=self.root / "other")
        (other / "coordinator.pid").write_text("54322", encoding="utf-8")
        for i in range(21):
            self.make_run("completed", run_id=f"run-completed-{i}")
        with patch("hflow.worktree_gc.os.kill", side_effect=ProcessLookupError()) as kill:
            result = gc.reconcile_dead_runs(self.ledger, [self.runs], repo_path=self.repo / "nested" / "..",
                                            close_terminal_fn=Mock(return_value=True), list_terminals_fn=list)
        self.assertTrue(result["ok"], result["errors"])
        self.assertEqual(result["reconciled_runs"], [self.run_id])
        self.assertEqual(self.ledger.get_run("run-other")["status"], "running")
        self.assertTrue(all(call.args[0] != 54322 for call in kill.call_args_list))

    def test_stop_refuses_unknown_and_completed_and_can_retry_cancelled(self):
        self.make_run("completed")
        close = Mock(return_value=True)
        for run_id, reason in ((self.run_id, "already_completed"), ("run-missing", "not_found")):
            with self.subTest(run_id=run_id):
                dry = gc.plan_stop_run(self.ledger, run_id, runs_dirs=[self.runs], keep_git=True)
                self.assertFalse(dry.ok)
                self.assertEqual(dry.to_dict()["reason"], reason)
                result = gc.execute_stop_run(self.ledger, run_id, runs_dirs=[self.runs], keep_git=True,
                                             close_terminal_fn=close, list_terminals_fn=list)
                self.assertFalse(result.ok)
                self.assertEqual(result.to_dict()["reason"], reason)
        close.assert_not_called()

        for status in ("running", "paused", "blocked", "failed", "awaiting_closeout"):
            with self.subTest(status=status):
                run_id = f"run-{status}"
                self.make_run(status, run_id=run_id)
                self.attempt(f"attempt-{status}", run_id=run_id, terminal_id=f"ledger-{status}")
                rows = [terminal(f"inventory-{status}", run_id), terminal("caller", run_id)]
                with patch.dict(os.environ, HC_TERMINAL_ID="caller"):
                    result = gc.execute_stop_run(
                        self.ledger, run_id, runs_dirs=[self.runs], keep_git=True,
                        close_terminal_fn=close, list_terminals_fn=lambda: rows,
                    )
                self.assertTrue(result.ok, result.errors)
                self.assertEqual((result.previous_status, result.new_status), (status, "cancelled"))
                self.assertCountEqual(result.closed_terminals, [f"ledger-{status}", f"inventory-{status}"])
                record = self.ledger.get_run(run_id)
                retry = gc.execute_stop_run(self.ledger, run_id, runs_dirs=[self.runs], keep_git=True, reason="retry",
                                            close_terminal_fn=close, list_terminals_fn=list)
                self.assertTrue(retry.ok, retry.errors)
                self.assertEqual(retry.new_status, "cancelled")
                self.assertEqual(self.ledger.get_run(run_id), record)


@unittest.skipUnless(os.name == "posix", "requires POSIX subprocess signals, locking and fd inheritance")
class CoordinatorSubprocessTests(TemporaryWorkspace):
    COORDINATOR = """
        import json
        import os
        from pathlib import Path
        import sys
        from hflow.worktree_gc import acquire_coordinator_lock, release_coordinator_lock

        run_dir, pipe_fd, *_ = sys.argv[1:]
        lock = acquire_coordinator_lock(run_dir)
        assert lock is not None
        pid_path = Path(run_dir) / 'coordinator.pid'
        pid_path.write_text(json.dumps({'pid': os.getpid()}), encoding='utf-8')
        print('ready', flush=True)
        try:
            if sys.stdin.buffer.read(1) == b'O' and int(pipe_fd) >= 0:
                os.write(int(pipe_fd), b'OK')
        finally:
            pid_path.unlink()
            release_coordinator_lock(lock, run_dir)
        """
    WATCHDOG = """
        import sys
        from hflow.worktree_gc import run_watchdog_loop

        sys.exit(run_watchdog_loop(pipe_fd=int(sys.argv[1]), run_id=sys.argv[2], ledger_db=sys.argv[3],
                                   run_dir=sys.argv[4], caller_tid='watchdog-caller'))
        """

    def setUp(self):
        super().setUp()
        self.run_dir = self.make_run("running")
        self.log = self.root / "hc.log"
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        hc = bin_dir / "hc"
        hc.write_text('#!/bin/sh\nprintf "%s %s\\n" "$1" "$2" >> "$HFLOW_TEST_HC_LOG"\n', encoding="utf-8")
        hc.chmod(0o755)
        env = {key: value for key, value in os.environ.items() if not key.startswith(("HFLOW_", "HC_"))}
        self.child_env = dict(env, PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"),
                              PYTHONDONTWRITEBYTECODE="1", PATH=f"{bin_dir}{os.pathsep}{os.defpath}",
                              HFLOW_TEST_HC_LOG=str(self.log), HC_SOCKET=os.environ["HC_SOCKET"],
                              HC_TERMINAL_ID="env-caller")

    def start(self, script, args, *, pass_fds=(), stdin=subprocess.DEVNULL):
        child = subprocess.Popen([sys.executable, "-c", textwrap.dedent(script), *map(str, args)],
                                 stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 env=self.child_env, pass_fds=pass_fds)

        def clean_child():
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=5)

        self.addCleanup(clean_child)
        return child

    def coordinator(self, *, pipe_fd=-1, include_run_id=True):
        args = [self.run_dir, pipe_fd]
        if include_run_id:
            args.append(self.run_id)
        child = self.start(self.COORDINATOR, args, pass_fds=[pipe_fd] if pipe_fd >= 0 else (), stdin=subprocess.PIPE)
        ready, _, _ = select.select([child.stdout], [], [], 5)
        self.assertTrue(ready, "coordinator did not write a readiness marker")
        self.assertEqual(child.stdout.readline(), b"ready\n")
        return child

    def watchdog(self, read_fd):
        return self.start(self.WATCHDOG, [read_fd, self.run_id, self.ledger.db_path, self.run_dir], pass_fds=[read_fd])

    def test_sigkill_coordinator_reaps_only_run_terminals_and_cancels_ledger(self):
        self.attempt("ledger-live", terminal_id="ledger-only")
        self.attempt("ledger-remote", terminal_id="remote-ledger", host="remote")
        self.attempt("watchdog-caller", terminal_id="watchdog-caller")
        self.ledger.reserve_quota("runner", "ledger-live")
        rows = [terminal("inventory-only", self.run_id), terminal("ledger-only", self.run_id),
                terminal("env-caller", self.run_id), terminal("watchdog-caller", self.run_id),
                terminal("near-match", f"{self.run_id}-extra"),
                terminal("remote-term", self.run_id, address="remote-host/remote-term")]
        inventory_path = self.herdr_state / "terminals.json"
        inventory_path.write_text(json.dumps({"terminals": rows}), encoding="utf-8")

        read_fd, write_fd = os.pipe()
        try:
            coordinator = self.coordinator(pipe_fd=write_fd)
            watchdog = self.watchdog(read_fd)
        finally:
            os.close(read_fd)
            os.close(write_fd)
        self.assertIsNone(watchdog.poll())
        self.assertEqual(gc.coordinator_liveness([self.runs], self.run_id), "live")
        self.assertFalse(self.log.exists())

        coordinator.kill()
        coordinator.communicate(timeout=5)
        self.assertEqual(coordinator.returncode, -signal.SIGKILL)
        out = watchdog.communicate(timeout=10)
        self.assertEqual(watchdog.returncode, 0, out)
        self.assertCountEqual(self.log.read_text(encoding="utf-8").splitlines(), [
            "kill ledger-only", "rm ledger-only", "kill inventory-only", "rm inventory-only",
        ])
        self.assertEqual(self.ledger.get_run(self.run_id)["summary"]["reason"], "coordinator_sigkill")
        self.assertEqual(self.ledger.get_attempt("ledger-live")["status"], "cancelled")
        self.assertEqual(self.ledger.get_quota_bucket("runner").in_flight, 0)
        self.assertFalse((self.run_dir / "coordinator.pid").exists())

    def test_watchdog_ok_pipe_exit_preserves_ledger_and_terminals(self):
        self.attempt("ledger-live", terminal_id="should-survive")
        read_fd, write_fd = os.pipe()
        try:
            coordinator = self.coordinator(pipe_fd=write_fd)
            watchdog = self.watchdog(read_fd)
        finally:
            os.close(read_fd)
            os.close(write_fd)
        coordinator.communicate(b"O", timeout=5)
        self.assertEqual(coordinator.returncode, 0)
        out = watchdog.communicate(timeout=10)
        self.assertEqual(watchdog.returncode, 0, out)
        self.assertFalse(self.log.exists())
        self.assertEqual(self.ledger.get_run(self.run_id)["status"], "running")
        self.assertEqual(self.ledger.get_attempt("ledger-live")["status"], "running")

    def test_watchdog_eof_defers_to_current_coordinator_lock_owner(self):
        self.attempt("ledger-live", terminal_id="should-survive")
        read_fd, write_fd = os.pipe()
        try:
            coordinator = self.coordinator()
            watchdog = self.watchdog(read_fd)
        finally:
            os.close(read_fd)
            os.close(write_fd)
        out = watchdog.communicate(timeout=5)
        self.assertEqual(watchdog.returncode, 0, out)
        self.assertIsNone(coordinator.poll())
        self.assertFalse(self.log.exists())
        self.assertTrue((self.run_dir / "coordinator.pid").exists())
        self.assertEqual(self.ledger.get_run(self.run_id)["status"], "running")

    def test_stop_sends_sigterm_to_verified_coordinator_and_cancels(self):
        coordinator = self.coordinator()
        reaper = Thread(target=coordinator.wait, kwargs={"timeout": 6}, daemon=True)
        reaper.start()
        try:
            result = gc.execute_stop_run(self.ledger, self.run_id, runs_dirs=[self.runs], keep_git=True,
                                         list_terminals_fn=list, signal_wait_secs=4)
        finally:
            if coordinator.poll() is None:
                coordinator.kill()
            reaper.join(timeout=7)
        self.assertTrue(result.ok, result.errors)
        self.assertTrue(result.signalled_coordinator)
        self.assertEqual(result.coordinator_pid, coordinator.pid)
        self.assertEqual(coordinator.returncode, -signal.SIGTERM)
        self.assertEqual(self.ledger.get_run(self.run_id)["status"], "cancelled")
        self.assertFalse((self.run_dir / "coordinator.pid").exists())

    def test_stop_refuses_live_pid_whose_cmdline_lacks_run_id(self):
        # The path in argv must also omit the run id to model an unrelated process.
        external_run_dir = self.root / "other-process-state"
        external_run_dir.mkdir()
        run_dir = self.run_dir
        self.run_dir = external_run_dir
        process = self.coordinator(include_run_id=False)
        self.run_dir = run_dir
        (self.run_dir / "coordinator.pid").write_text(str(process.pid), encoding="utf-8")
        result = gc.execute_stop_run(self.ledger, self.run_id, runs_dirs=[self.runs], keep_git=True,
                                     list_terminals_fn=list, signal_wait_secs=0.5)
        self.assertFalse(result.ok)
        self.assertEqual(result.to_dict()["reason"], "coordinator_pid_unverified")
        self.assertFalse(result.signalled_coordinator)
        self.assertIsNone(process.poll())
        self.assertEqual(self.ledger.get_run(self.run_id)["status"], "running")
        self.assertTrue((self.run_dir / "coordinator.pid").exists())

    def test_stop_verifies_live_hflow_coordinator_by_lock_and_lstart_without_run_id_in_argv(self):
        import time

        script = self.root / "hflow.py"
        ready = self.root / "lock-ready"
        # Deliberately keep run_id OUT of argv by reading it from env instead.
        script.write_text(
            "import json, os, signal, sys, time\n"
            "from pathlib import Path\n"
            "sys.path.insert(0, sys.argv[1])\n"
            "from hflow import worktree_gc as gc\n"
            "run_dir = Path(os.environ['TEST_RUN_DIR'])\n"
            "run_id = os.environ['TEST_RUN_ID']\n"
            "lock = gc.acquire_coordinator_lock(run_dir)\n"
            "assert lock is not None\n"
            "rec = {'pid': os.getpid(), 'run_id': run_id, 'lstart': gc.process_start_time(os.getpid())}\n"
            "(run_dir / 'coordinator.pid').write_text(json.dumps(rec), encoding='utf-8')\n"
            "Path(os.environ['TEST_READY']).write_text('ok', encoding='utf-8')\n"
            "def stop(_sig, _frame):\n"
            "    gc.release_coordinator_lock(lock, run_dir)\n"
            "    (run_dir / 'coordinator.pid').unlink(missing_ok=True)\n"
            "    raise SystemExit(0)\n"
            "signal.signal(signal.SIGTERM, stop)\n"
            "while True:\n"
            "    time.sleep(0.1)\n",
            encoding="utf-8",
        )
        env = {
            **os.environ,
            "TEST_RUN_DIR": str(self.run_dir),
            "TEST_RUN_ID": self.run_id,
            "TEST_READY": str(ready),
        }
        proc = subprocess.Popen(
            [sys.executable, str(script), str(Path(__file__).resolve().parents[1] / "src")],
            env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.addCleanup(lambda: (proc.kill(), proc.wait(timeout=5)) if proc.poll() is None else None)
        deadline = time.monotonic() + 5.0
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(ready.exists())
        preview = gc.plan_stop_run(self.ledger, self.run_id, runs_dirs=[self.runs], keep_git=True)
        self.assertTrue(preview.ok, preview.errors)
        reaper = Thread(target=proc.wait, kwargs={"timeout": 6}, daemon=True)
        reaper.start()
        try:
            result = gc.execute_stop_run(
                self.ledger, self.run_id, runs_dirs=[self.runs], keep_git=True,
                list_terminals_fn=list, signal_wait_secs=4,
            )
        finally:
            if proc.poll() is None:
                proc.kill()
            reaper.join(timeout=7)
        self.assertTrue(result.ok, result.errors)
        self.assertTrue(result.signalled_coordinator)
        self.assertEqual(self.ledger.get_run(self.run_id)["status"], "cancelled")


if __name__ == "__main__":
    unittest.main()
