from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
import errno
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
import time
import unittest
from unittest.mock import patch

from hflow.contracts import (
    ArtifactEntry,
    ArtifactManifest,
    AuditVerdict,
    BoardTask,
    Briefing,
    ExecutionSpec,
    NextCheckpoint,
    QuotaBucket,
    RunnerHealth,
    TaskBoard,
    VerifyResult,
    WriteClaim,
)
from hflow.ledger import Ledger, LedgerConflictError, LedgerError


class LedgerTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.db_path = self.root / "db" / "ledger.sqlite3"
        self.runs_root = self.root / "hflow" / "runs"
        self.ledger = Ledger(self.db_path, self.runs_root)
        self.spec = ExecutionSpec("task-1", "project", "/repo", "标题", "Build the feature", request_id="request-1")
        self.run = self.ledger.create_run(self.spec, run_id="run-1", base_sha="abc", resolved_mode="decompose")
        self.run_id = self.run["run_id"]
        self.run_dir = self.ledger.run_dir(self.run_id)

    def reopen(self):
        return Ledger(self.db_path, self.runs_root)

    def projected_events(self, run_dir=None):
        path = (run_dir or self.run_dir) / "events.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def make_checkpoint(self):
        return NextCheckpoint("next-1", self.run_id, "task", "attempt", "base", "snapshot", "branch", "runner",
                              completed=["feature"], remaining=["review"], schema_version=2)

    def test_sqlite_options_schema_and_default_paths(self):
        default_db = (self.root / "default" / "ledger.db").resolve()
        with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(default_db)}):
            default = Ledger()
        self.assertEqual(default.db_path, default_db)
        self.assertEqual(default.runs_root, default_db.parent / "runs")
        self.assertTrue(default.runs_root.is_dir())
        with closing(self.ledger._connect()) as db:
            for pragma, expected in (("journal_mode", "wal"), ("synchronous", 1),
                                     ("busy_timeout", 10000), ("foreign_keys", 1)):
                with self.subTest(pragma=pragma):
                    self.assertEqual(db.execute(f"PRAGMA {pragma}").fetchone()[0], expected)
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        self.assertLessEqual({"runs", "events", "boards", "board_tasks", "attempts", "write_claims", "notes",
                              "next_checkpoints", "manifests", "verify_results", "verdicts", "runner_health",
                              "quota_leases", "event_acks"}, tables)

    def test_run_request_id_and_immutable_snapshot(self):
        snapshot = self.run_dir / "run.json"
        original = snapshot.read_bytes()
        self.assertEqual(json.loads(original), self.run)
        self.assertEqual(self.run["spec"], self.spec.to_dict())
        self.assertEqual(self.run["status"], "planned")
        self.assertEqual(self.run["target_ref"], "HEAD")
        self.assertEqual(self.run["resolved_mode"], "decompose")
        self.assertEqual(self.reopen().create_run(self.spec, run_id="ignored"), self.run)
        with self.assertRaises(LedgerConflictError):
            self.ledger.create_run(replace(self.spec, title="Changed"))
        with self.assertRaises(LedgerConflictError):
            self.ledger.create_run(replace(self.spec, request_id="another"), run_id=self.run_id)
        self.ledger.update_run_status(self.run_id, "running", summary={"checks": ["ok"]})
        self.ledger.update_run_status(self.run_id, "completed")
        run = self.reopen().get_run(self.run_id)
        self.assertEqual(run["status"], "completed")
        self.assertEqual(run["summary"], {"checks": ["ok"]})
        self.assertEqual(self.ledger.create_run(self.spec), run)
        self.assertEqual(snapshot.read_bytes(), original)
        self.ledger.update_run_status(self.run_id, "completed", summary={})
        self.assertEqual(self.ledger.get_run(self.run_id)["summary"], {})
        self.assertIsNone(self.ledger.get_run("missing"))
        with self.assertRaises(LedgerError):
            self.ledger.update_run_status("missing", "completed")
        for invalid in ("..", "a/b", "/outside"):
            with self.subTest(invalid=invalid), self.assertRaises(LedgerError):
                self.ledger.run_dir(invalid)

    def test_run_listing_and_id_selection(self):
        second = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-2", repo_path="/other"))
        generated = self.ledger.create_run(replace(self.spec, request_id=None))
        self.assertEqual(second["run_id"], "run-2")
        self.assertTrue(generated["run_id"].startswith("run-"))
        self.assertEqual(self.ledger.list_runs(), [generated, second, self.run])
        self.assertEqual(self.ledger.list_runs(repo_path="/repo", limit=1), [generated])
        self.assertEqual(self.ledger.list_runs(repo_path="/missing"), [])
        self.assertEqual(self.ledger.list_runs(limit=0), [])

    def test_event_idempotency_filters_and_run_ids(self):
        append = self.ledger.append_event
        envelope = append(self.run_id, "mention.sent", "coordinator", event_id="event-1", task_id="build",
                          attempt_id="attempt-1", to="alice", subject_sha="abc", in_reply_to="prior",
                          payload_ref="briefing.md", payload={"number": 1, "text": "消息"})
        self.assertEqual(envelope.seq, 1)
        self.assertEqual(append(self.run_id, "mention.sent", "coordinator", event_id="event-1", task_id="build",
                                attempt_id="attempt-1", to="alice", subject_sha="abc", in_reply_to="prior",
                                payload_ref="briefing.md", payload={"text": "消息", "number": 1}), envelope)
        with self.assertRaises(LedgerConflictError):
            append(self.run_id, "mention.sent", "coordinator", event_id="event-1", payload={"text": "changed"})
        second = append(self.run_id, "note.added", "alice", to="coordinator", subject_sha="abc")
        third = append(self.run_id, "mention.sent", "coordinator", task_id="review", to="alice", subject_sha="def")
        self.assertEqual(self.ledger.list_events(self.run_id), [envelope, second, third])
        self.assertEqual(self.ledger.list_events(self.run_id, after_seq=1, limit=1), [second])
        self.assertEqual(self.ledger.list_events(self.run_id, event_types=["mention.sent"], to="alice"),
                         [envelope, third])
        self.assertEqual(self.ledger.list_events(self.run_id, task_id="review", subject_sha="def"), [third])
        self.assertEqual(self.ledger.list_events(self.run_id, task_id=""), [second])
        self.assertEqual(self.ledger.list_events(self.run_id, event_types=[]), [])
        self.assertEqual(self.ledger.list_events(self.run_id, after_seq=3), [])
        self.assertEqual(self.ledger.latest_seq(self.run_id), 3)
        self.assertEqual(self.projected_events(), [event.to_dict() for event in (envelope, second, third)])
        other = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        self.assertEqual(self.ledger.latest_seq(other), 0)
        self.assertEqual(append(other, "run.created", "coordinator", event_id="event-1").seq, 1)
        with self.assertRaises(LedgerError):
            append("missing", "run.created", "coordinator")

    def test_event_projection_repairs_failed_append_and_uncommitted_tail(self):
        ledger = self.ledger
        path = self.run_dir / "events.jsonl"
        first = ledger.append_event(self.run_id, "run.created", "coordinator")
        with patch.object(ledger, "_project_events", side_effect=OSError(errno.ENOSPC, "projection failed")):
            with self.assertRaises(OSError):
                ledger.append_event(self.run_id, "note.added", "worker", event_id="retry")
        self.assertEqual(ledger.latest_seq(self.run_id), 2)
        self.assertEqual(self.projected_events(), [first.to_dict()])
        with path.open("ab") as out:
            out.write(b"partial")
        second = ledger.append_event(self.run_id, "note.added", "worker", event_id="retry")
        self.assertEqual(second.seq, 2)
        with path.open("ab") as out:
            out.write(b"another partial")
        ledger.append_event(self.run_id, "note.added", "worker", event_id="retry")
        self.assertEqual(self.projected_events(), [first.to_dict(), second.to_dict()])
        path.unlink()
        ledger.append_event(self.run_id, "note.added", "worker", event_id="retry")
        self.assertEqual(self.projected_events(), [first.to_dict(), second.to_dict()])

    def test_concurrent_events_16_threads_160_writes(self):
        start = Barrier(16, timeout=10)

        def write_events(worker):
            start.wait()
            return [self.ledger.append_event(self.run_id, "note.added", f"worker-{worker}",
                                             event_id=f"event-{worker}-{index}") for index in range(10)]

        with ThreadPoolExecutor(max_workers=16) as pool:
            written = [event for batch in pool.map(write_events, range(16)) for event in batch]
        events = self.reopen().list_events(self.run_id)
        self.assertEqual(events, sorted(written, key=lambda event: event.seq))
        self.assertEqual([event.seq for event in events], list(range(1, 161)))
        self.assertEqual(len({event.event_id for event in events}), 160)
        self.assertEqual(self.ledger.latest_seq(self.run_id), 160)
        self.assertEqual(self.projected_events(), [event.to_dict() for event in events])

    def test_concurrent_processes_initialize_and_share_events_health_and_quota(self):
        script = """
import sys
from pathlib import Path
from hflow.contracts import ExecutionSpec, RunnerHealth
from hflow.ledger import Ledger
ledger = Ledger(Path(sys.argv[1]))
worker = sys.argv[2]
spec = ExecutionSpec('task', 'project', '/repo', 'Title', 'Description', request_id='shared-request')
run_id = ledger.create_run(spec, run_id='process-' + worker)['run_id']
for i in range(10):
    ledger.append_event(run_id, 'note.added', worker, event_id=f'{worker}-{i}')
ledger.upsert_runner_health(RunnerHealth(worker, status='healthy'))
ledger.reserve_quota('shared-bucket', worker, max_concurrent=2)
"""
        db_path = self.root / "shared" / "ledger.db"
        env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"),
                   PYTHONDONTWRITEBYTECODE="1")
        processes = [subprocess.Popen([sys.executable, "-c", script, str(db_path), str(worker)], env=env,
                                      stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                      text=True)
                     for worker in range(4)]
        try:
            results = [process.communicate(timeout=20) for process in processes]
        finally:
            for process in processes:
                if process.poll() is None:
                    process.kill()
                    process.communicate()
        self.assertEqual([process.returncode for process in processes], [0] * 4, results)
        shared = Ledger(db_path)
        self.assertEqual(len(shared.list_runs()), 1)
        run_id = shared.list_runs()[0]["run_id"]
        events = shared.list_events(run_id)
        self.assertEqual([event.seq for event in events], list(range(1, 41)))
        self.assertEqual(self.projected_events(shared.run_dir(run_id)), [event.to_dict() for event in events])
        self.assertEqual(shared.get_quota_bucket("shared-bucket"), QuotaBucket("shared-bucket", 2, 2))
        self.assertEqual([health.runner_id for health in shared.list_runner_health()], [str(i) for i in range(4)])

    def test_board_cas_update_and_projection(self):
        self.assertIsNone(self.ledger.get_board(self.run_id))
        board = TaskBoard(self.run_id, 100, [BoardTask("b", "Build"), BoardTask("a", "Review", depends_on=["b"])], 2)
        with self.assertRaises(LedgerConflictError):
            self.ledger.save_board(board, expected_revision=1)
        saved = self.ledger.save_board(board, expected_revision=0)
        self.assertEqual(saved, replace(board, revision=1))
        path = self.run_dir / "board.json"
        self.assertEqual(json.loads(path.read_bytes()), saved.to_dict())
        with self.assertRaises(LedgerConflictError):
            self.reopen().save_board(board, expected_revision=0)
        with self.assertRaises(LedgerConflictError):
            self.ledger.save_board(replace(board, tasks=board.tasks * 2), expected_revision=1)
        self.assertEqual(self.ledger.get_board(self.run_id), saved)
        self.ledger.update_board_task(self.run_id, "b", status="accepted", active_attempt_id="attempt-1",
                                      accepted_sha="subject")
        updated = self.reopen().get_board(self.run_id)
        self.assertEqual(updated.revision, 2)
        self.assertEqual(updated.tasks[0], replace(board.tasks[0], status="accepted", active_attempt_id="attempt-1",
                                                   accepted_sha="subject"))
        self.assertEqual(updated.tasks[1], board.tasks[1])
        self.assertEqual(json.loads(path.read_bytes()), updated.to_dict())
        with self.assertRaises(LedgerConflictError):
            self.ledger.save_board(board, expected_revision=1)
        with self.assertRaises(LedgerError):
            self.ledger.update_board_task(self.run_id, "missing", status="failed")
        with self.assertRaises(LedgerError):
            self.ledger.save_board(TaskBoard("missing"))
        self.ledger.update_board_task(self.run_id, "b")
        self.assertEqual(self.ledger.get_board(self.run_id), updated)
        empty = self.ledger.save_board(TaskBoard(self.run_id))
        self.assertEqual(empty.revision, 3)
        self.assertEqual(self.ledger.get_board(self.run_id), empty)

    def test_board_cas_serializes_competing_writers(self):
        self.ledger.save_board(TaskBoard(self.run_id))
        start = Barrier(2, timeout=10)

        def save(index):
            start.wait()
            try:
                return self.ledger.save_board(TaskBoard(self.run_id, tasks=[BoardTask(str(index), "task")]),
                                              expected_revision=1)
            except LedgerConflictError:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            winners = [board for board in pool.map(save, range(2)) if board is not None]
        self.assertEqual(len(winners), 1)
        self.assertEqual(self.ledger.get_board(self.run_id), winners[0])
        self.assertEqual(json.loads((self.run_dir / "board.json").read_bytes()), winners[0].to_dict())

    def test_attempt_registration_updates_and_filters(self):
        kwargs = dict(runner="codex", role="builder", host="remote", work_dir="/workspace", branch="feat",
                      terminal_id="old", status="running")
        first = self.ledger.register_attempt(self.run_id, "build", "attempt-1", **kwargs)
        second = self.ledger.register_attempt(self.run_id, "review", "attempt-2", runner="other")
        self.assertEqual(first["runner"], "codex")
        self.assertEqual(first["work_dir"], "/workspace")
        self.ledger.update_attempt("attempt-1", status="delivered", terminal_id="new", subject_sha="abc", error="test")
        self.ledger.update_attempt("attempt-1", error="")
        updated = self.reopen().get_attempt("attempt-1")
        self.assertEqual((updated["status"], updated["terminal_id"], updated["subject_sha"], updated["error"]),
                         ("delivered", "new", "abc", ""))
        self.assertEqual(self.ledger.register_attempt(self.run_id, "build", "attempt-1", **kwargs), updated)
        self.assertEqual(self.ledger.list_attempts(self.run_id), [updated, second])
        self.assertEqual(self.ledger.list_attempts(self.run_id, task_id="build"), [updated])
        self.assertEqual(self.ledger.list_attempts("missing"), [])
        self.assertIsNone(self.ledger.get_attempt("missing"))
        with self.assertRaises(LedgerConflictError):
            self.ledger.register_attempt(self.run_id, "another", "attempt-1", runner="codex")
        with self.assertRaises(LedgerError):
            self.ledger.register_attempt("missing", "build", "attempt-3", runner="codex")
        with self.assertRaises(LedgerError):
            self.ledger.update_attempt("missing", status="done")

    def test_claim_overlap_release_and_expiry(self):
        now = time.time()
        original = WriteClaim("c1", self.run_id, "task", "attempt", "/workspace", ["./src/hflow/"], now + 60)
        self.assertEqual(self.ledger.acquire_claim(original), original)
        self.assertEqual(self.ledger.acquire_claim(original), original)
        other_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        for index, paths in enumerate((["src"], ["src/hflow"], ["src/hflow/ledger.py"], [], ["."])):
            with self.subTest(paths=paths), self.assertRaises(LedgerConflictError):
                self.ledger.acquire_claim(replace(original, claim_id=f"clash-{index}", run_id=other_run, paths=paths))
        with self.assertRaises(LedgerConflictError):
            self.ledger.acquire_claim(replace(original, paths=["lib"]))
        other_workspace = replace(original, claim_id="c2", workspace="/other", paths=[])
        sibling = replace(original, claim_id="c3", paths=["src/hflow_extra"], lease_expires_at=0)
        self.ledger.acquire_claim(other_workspace)
        self.ledger.acquire_claim(sibling)
        self.assertEqual(self.ledger.list_active_claims(self.run_id, workspace="/workspace"), [original, sibling])
        expired = replace(original, claim_id="expired", paths=["lib"], lease_expires_at=now - 10)
        inactive = replace(original, claim_id="inactive", paths=[], active=False)
        self.ledger.acquire_claim(expired)
        self.ledger.acquire_claim(inactive)
        self.ledger.release_claim(original.claim_id)
        self.ledger.release_claim(original.claim_id)
        self.ledger.release_claim("missing")
        freed = replace(original, claim_id="freed", run_id=other_run, paths=["src/hflow/ledger.py", "lib"])
        self.assertEqual(self.reopen().acquire_claim(freed), freed)
        self.assertEqual(self.ledger.list_active_claims(), [other_workspace, sibling, freed])
        self.assertEqual(self.ledger.list_active_claims(other_run), [freed])
        with self.assertRaises(LedgerError):
            self.ledger.acquire_claim(replace(freed, run_id="missing", claim_id="unknown-run"))
        with patch("hflow.ledger.time.time", return_value=now + 61):
            self.assertEqual(self.ledger.list_active_claims(), [sibling])

    def test_claim_auto_reaps_completed_and_dead_terminal_orphans(self):
        now = time.time()
        # 1. Cross-run claim whose owning run is cleanly completed is auto-reaped by acquire_claim.
        completed_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        self.ledger.register_attempt(completed_run, "t1", "att-done", runner="agy", status="completed")
        self.ledger.update_run_status(completed_run, "completed")
        self.ledger.acquire_claim(WriteClaim("c-done", completed_run, "t1", "att-done", "/ws", ["src/a.py"], now + 3600))

        fresh_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        fresh_claim = WriteClaim("c-fresh", fresh_run, "t2", "att-fresh", "/ws", ["src/a.py"], now + 3600)
        self.assertEqual(self.ledger.acquire_claim(fresh_claim), fresh_claim)
        self.assertEqual([c.claim_id for c in self.ledger.list_active_claims(workspace="/ws")], ["c-fresh"])
        self.ledger.release_claim("c-fresh")

        # 2. Crashed running run with a dead local Herdr terminal is reaped via reap_orphaned_claims,
        #    while live terminals, remote hosts, same-run claims, and no-tid failed claims stay protected.
        dead_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        self.ledger.update_run_status(dead_run, "running")
        self.ledger.register_attempt(dead_run, "t-dead", "att-dead", runner="agy", terminal_id="t9dead", status="running")
        self.ledger.acquire_claim(WriteClaim("c-dead", dead_run, "t-dead", "att-dead", "/ws", ["src/dead.py"], now + 3600))

        live_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        self.ledger.update_run_status(live_run, "running")
        self.ledger.register_attempt(live_run, "t-live", "att-live", runner="agy", terminal_id="t9live", status="running")
        self.ledger.acquire_claim(WriteClaim("c-live", live_run, "t-live", "att-live", "/ws", ["src/live.py"], now + 3600))

        remote_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        self.ledger.update_run_status(remote_run, "running")
        self.ledger.register_attempt(remote_run, "t-rem", "att-rem", runner="codex", host="node-1", terminal_id="t9rem", status="running")
        self.ledger.acquire_claim(WriteClaim("c-rem", remote_run, "t-rem", "att-rem", "/ws", ["src/rem.py"], now + 3600))

        teardown_fail_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        self.ledger.update_run_status(teardown_fail_run, "failed")
        self.ledger.register_attempt(teardown_fail_run, "t-td", "att-td", runner="codex", terminal_id="", status="failed")
        self.ledger.acquire_claim(WriteClaim("c-td", teardown_fail_run, "t-td", "att-td", "/ws", ["src/td.py"], now + 3600))

        gone = {"t9dead", "t9rem"}
        # Same run is never reaped
        self.assertEqual(
            self.ledger.reap_orphaned_claims("/ws", ["src/dead.py"], exclude_run_id=dead_run, is_terminal_gone=gone.__contains__),
            [],
        )
        # Different run reaps ONLY c-dead (c-live is live, c-rem is remote, c-td has no terminal_id)
        reaped = self.ledger.reap_orphaned_claims(
            "/ws", [], exclude_run_id=fresh_run, is_terminal_gone=gone.__contains__,
        )
        self.assertEqual(reaped, ["c-dead"])
        remaining = {c.claim_id for c in self.ledger.list_active_claims(workspace="/ws")}
        self.assertEqual(remaining, {"c-live", "c-rem", "c-td"})

    def test_briefing_and_note_persist_artifacts_and_rows(self):
        briefing = Briefing(self.run_id, "build", "attempt", "lead", "decompose", "base", "HEAD", "Ship it")
        path = self.ledger.save_briefing(briefing)
        self.assertEqual(path.parent, self.run_dir / "briefings")
        self.assertEqual(path.read_text(encoding="utf-8"), briefing.to_markdown())
        changed = replace(briefing, objective="Revised")
        self.assertEqual(self.ledger.save_briefing(changed), path)
        note = self.ledger.save_note(self.run_id, "build", "attempt", "worker", "证据\nsecond line")
        note_path = Path(note["path"])
        self.assertEqual(note_path.parent, self.run_dir / "notes")
        self.assertEqual(note_path.read_text(encoding="utf-8"), note["content"])
        with closing(self.reopen()._connect()) as db:
            saved_briefing = db.execute("SELECT data, path FROM briefings").fetchone()
            self.assertEqual(json.loads(saved_briefing["data"]), changed.to_dict())
            self.assertEqual(saved_briefing["path"], str(path))
            self.assertEqual(dict(db.execute("SELECT * FROM notes").fetchone()), note)
        with self.assertRaises(LedgerError):
            self.ledger.save_briefing(replace(briefing, attempt_id="../../escape"))
        with self.assertRaises(LedgerError):
            self.ledger.save_briefing(replace(briefing, run_id="missing"))
        with self.assertRaises(LedgerError):
            self.ledger.save_note("missing", "build", "attempt", "worker", "note")

    def test_artifact_failure_rolls_back_rows_and_cleans_temporary_files(self):
        checkpoint = self.make_checkpoint()
        failure = OSError(errno.EIO, "write failed")
        with patch("hflow.ledger.os.replace", side_effect=failure):
            with self.assertRaises(OSError):
                self.ledger.save_next_checkpoint(checkpoint)
            with self.assertRaises(OSError):
                self.ledger.create_run(replace(self.spec, request_id=None, run_id="failed"))
        self.assertIsNone(self.ledger.get_run("failed"))
        self.assertIsNone(self.ledger.get_next_checkpoint(checkpoint.checkpoint_id))
        self.assertEqual(list(self.run_dir.rglob(".ledger-*")), [])
        with patch("hflow.ledger.os.fsync", side_effect=failure):
            with self.assertRaises(OSError):
                self.ledger.save_note(self.run_id, "build", "attempt", "worker", "note")
        self.assertEqual(list((self.run_dir / "notes").iterdir()), [])
        path = self.ledger.save_next_checkpoint(checkpoint)
        self.assertEqual(json.loads(path.read_bytes()), checkpoint.to_dict())
        board = self.ledger.save_board(TaskBoard(self.run_id))
        with patch("hflow.ledger.os.replace", side_effect=failure):
            with self.assertRaises(OSError):
                self.ledger.save_board(board, expected_revision=1)
        self.assertEqual(self.ledger.get_board(self.run_id), board)
        self.assertEqual(json.loads((self.run_dir / "board.json").read_bytes()), board.to_dict())

    def test_checkpoint_one_consumer_including_concurrent_calls(self):
        checkpoint = self.make_checkpoint()
        checkpoint_id = checkpoint.checkpoint_id
        self.assertIsNone(self.ledger.get_next_checkpoint(checkpoint_id))
        with self.assertRaises(LedgerError):
            self.ledger.consume_next_checkpoint(checkpoint_id, "missing")
        with self.assertRaises(LedgerError):
            self.ledger.save_next_checkpoint(replace(checkpoint, run_id="missing"))
        path = self.ledger.save_next_checkpoint(checkpoint)
        self.assertEqual(path.parent, self.run_dir / "next")
        self.assertEqual(json.loads(path.read_bytes()), checkpoint.to_dict())
        self.assertEqual(self.ledger.get_next_checkpoint(checkpoint_id), checkpoint)
        start = Barrier(2, timeout=10)

        def consume(attempt):
            start.wait()
            try:
                return attempt, self.ledger.consume_next_checkpoint(checkpoint_id, attempt)
            except LedgerConflictError:
                return attempt, None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = dict(pool.map(consume, ("alice", "bob")))
        self.assertCountEqual(results.values(), [checkpoint, None])
        winner = next(attempt for attempt, saved in results.items() if saved is not None)
        loser = next(attempt for attempt, saved in results.items() if saved is None)
        self.assertEqual(self.reopen().consume_next_checkpoint(checkpoint_id, winner), checkpoint)
        self.assertEqual(self.ledger.save_next_checkpoint(checkpoint), path)
        with self.assertRaises(LedgerConflictError):
            self.ledger.consume_next_checkpoint(checkpoint_id, loser)
        with self.assertRaises(LedgerConflictError):
            self.ledger.save_next_checkpoint(replace(checkpoint, branch="other"))
        with self.assertRaises(LedgerError):
            self.ledger.consume_next_checkpoint(checkpoint_id, "")
        self.assertEqual(self.ledger.get_next_checkpoint(checkpoint_id), checkpoint)
        self.assertEqual(json.loads(path.read_bytes()), checkpoint.to_dict())

    def test_manifests_roundtrip_filter_and_conflict(self):
        manifest = ArtifactManifest("manifest-1", self.run_id, "build", "attempt", "base", "subject",
                                    [ArtifactEntry("log", "file:///log", "hash", 12, "text/plain")])
        path = self.ledger.save_manifest(manifest)
        self.assertEqual(path.parent, self.run_dir / "artifacts")
        self.assertEqual(json.loads(path.read_bytes()), manifest.to_dict())
        other = replace(manifest, manifest_id="manifest-2", task_id="review", entries=[])
        self.ledger.save_manifest(other)
        self.assertEqual(self.reopen().list_manifests(self.run_id), [manifest, other])
        changed = replace(manifest, subject_sha="new")
        self.assertEqual(self.ledger.save_manifest(changed), path)
        self.assertEqual(self.ledger.list_manifests(self.run_id, task_id="build"), [changed])
        self.assertEqual(self.ledger.list_manifests(self.run_id, task_id="missing"), [])
        with self.assertRaises(LedgerError):
            self.ledger.save_manifest(replace(manifest, run_id="missing"))
        other_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        with self.assertRaises(LedgerConflictError):
            self.ledger.save_manifest(replace(manifest, run_id=other_run))

    def test_verification_history(self):
        failed = VerifyResult("unit", "tests", "first", "fail", 1, 9, "failure")
        passed = replace(failed, subject_sha="second", status="pass", exit_code=0, output_tail="success")
        retried = replace(failed, duration_ms=10)
        for result in (failed, passed, retried):
            self.ledger.save_verify_result(self.run_id, "build", "attempt", result)
        self.assertEqual(self.reopen().list_verify_results(self.run_id), [failed, passed, retried])
        self.assertEqual(self.ledger.list_verify_results(self.run_id, subject_sha="first"), [failed, retried])
        self.assertEqual(self.ledger.list_verify_results(self.run_id, subject_sha="missing"), [])
        self.assertTrue(self.ledger.list_verify_results(self.run_id, subject_sha="second")[0].passed)
        with self.assertRaises(LedgerError):
            self.ledger.save_verify_result("missing", "build", "attempt", failed)

    def test_verdict_roundtrip_filter_and_conflict(self):
        verdict = AuditVerdict(True, True, "runner", "Looks good", run_id=self.run_id, task_id="build",
                               attempt_id="attempt", subject_sha="head", evidence_refs=["verify"], score=0.5)
        path = self.ledger.save_verdict(verdict)
        alternate = replace(verdict, verdict_id="mainline", kind="mainline", subject_sha="other")
        self.ledger.save_verdict(alternate)
        self.assertEqual(path.parent, self.run_dir / "verdicts")
        self.assertEqual(json.loads(path.read_bytes()), verdict.to_dict())
        self.assertEqual(self.reopen().get_verdict(verdict.verdict_id), verdict)
        self.assertIsNone(self.ledger.get_verdict("missing"))
        self.assertEqual(self.ledger.list_verdicts(self.run_id), [verdict, alternate])
        self.assertEqual(self.ledger.list_verdicts(self.run_id, subject_sha="head"), [verdict])
        self.assertEqual(self.ledger.list_verdicts(self.run_id, kind="mainline"), [alternate])
        self.assertEqual(self.ledger.list_verdicts(self.run_id, kind="mainline", subject_sha="head"), [])
        changed = replace(verdict, summary="Updated")
        self.assertEqual(self.ledger.save_verdict(changed), path)
        self.assertEqual(self.ledger.get_verdict(verdict.verdict_id), changed)
        with self.assertRaises(LedgerError):
            self.ledger.save_verdict(replace(verdict, run_id="missing"))
        other_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        with self.assertRaises(LedgerConflictError):
            self.ledger.save_verdict(replace(verdict, run_id=other_run))

    def test_runner_health_scope_and_persistence(self):
        healthy = RunnerHealth("codex", status="healthy", binary_version="0.1")
        remote = replace(healthy, host_id="remote", status="blocked", failure_domain="network")
        self.assertIsNone(self.ledger.get_runner_health("codex"))
        self.assertEqual(self.ledger.list_runner_health(), [])
        self.ledger.upsert_runner_health(healthy)
        self.ledger.upsert_runner_health(remote)
        degraded = replace(healthy, status="degraded", reason="rate limit", retry_after=time.time() + 180)
        self.reopen().upsert_runner_health(degraded)
        self.assertEqual(self.ledger.get_runner_health("codex"), degraded)
        self.assertEqual(self.ledger.get_runner_health("codex", "remote"), remote)
        self.assertIsNone(self.ledger.get_runner_health("codex", "missing"))
        self.assertEqual(self.ledger.list_runner_health(), [degraded, remote])
        self.assertEqual(self.ledger.list_runner_health("remote"), [remote])

    def test_runner_telemetry_migrates_legacy_database_and_preserves_rows(self):
        legacy_path = self.root / "legacy.sqlite3"
        with closing(sqlite3.connect(legacy_path)) as db, db:
            db.execute(
                """CREATE TABLE runner_telemetry (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    runner_id TEXT NOT NULL,
                    cli TEXT NOT NULL DEFAULT '',
                    model_id TEXT NOT NULL DEFAULT '',
                    model_family TEXT NOT NULL DEFAULT 'unknown',
                    formation TEXT NOT NULL DEFAULT '',
                    role TEXT NOT NULL DEFAULT 'worker',
                    host_id TEXT NOT NULL DEFAULT 'local',
                    ok INTEGER NOT NULL,
                    verify_passed INTEGER,
                    failure_domain TEXT NOT NULL DEFAULT '',
                    duration_secs REAL NOT NULL DEFAULT 0.0,
                    recorded_at REAL NOT NULL
                )"""
            )
            db.execute(
                """INSERT INTO runner_telemetry (id, runner_id, ok, recorded_at)
                   VALUES (47, 'legacy-slot', 1, 1000)"""
            )

        migrated = Ledger(legacy_path, self.runs_root)
        fields = "SELECT id, runner_id, ok, policy, dialect, scope_id FROM runner_telemetry ORDER BY id"
        legacy_row = (47, "legacy-slot", 1, "", "", "")
        with closing(sqlite3.connect(legacy_path)) as db:
            self.assertEqual(db.execute(fields).fetchall(), [legacy_row])

        row_id = migrated.record_runner_telemetry(
            runner_id="codex-vision", ok=False, policy="vision", dialect="codex",
            scope_id="scope-a", recorded_at=1001,
        )
        self.assertGreater(row_id, legacy_row[0])
        reopened = Ledger(legacy_path, self.runs_root)
        with closing(sqlite3.connect(reopened.db_path)) as db:
            self.assertEqual(db.execute(fields).fetchall(), [
                legacy_row, (row_id, "codex-vision", 0, "vision", "codex", "scope-a"),
            ])

    def test_record_runner_telemetry_stores_optional_slot_metadata(self):
        default_id = self.ledger.record_runner_telemetry(runner_id="codex", ok=True)
        scoped_id = self.ledger.record_runner_telemetry(
            runner_id="codex", ok=True, policy="balanced", dialect="codex", scope_id="scope-b",
        )

        with closing(sqlite3.connect(self.db_path)) as db:
            rows = db.execute(
                "SELECT id, policy, dialect, scope_id FROM runner_telemetry ORDER BY id"
            ).fetchall()
        self.assertEqual(rows, [(default_id, "", "", ""), (scoped_id, "balanced", "codex", "scope-b")])

    def test_record_runner_telemetry_canonicalizes_cli_for_model_aggregation(self):
        model = "openrouter/openai/gpt-5"
        for cli in ("omp", "/opt/bin/omp", "omp-wrapper", "/opt/bin/omp-wrapper", ""):
            self.ledger.record_runner_telemetry(
                runner_id="omp-slot", cli=cli, model_id=model, ok=True, recorded_at=1000,
            )

        with closing(sqlite3.connect(self.db_path)) as db:
            rows = db.execute("SELECT cli FROM runner_telemetry ORDER BY id").fetchall()
        self.assertEqual(rows, [("omp",)] * 4 + [("",)])

        grouped = self.ledger.summarize_runner_telemetry(group_by="model", now=1000)
        self.assertEqual({key: stats.total for key, stats in grouped.items()}, {
            f"omp:{model}": 4,
            model: 1,
        })

    def test_summarize_runner_telemetry_groups_by_slot_cli_and_model(self):
        model = "openrouter/openai/gpt-5"
        other_model = "huggingface/openai/gpt-5"
        for slot, cli, model_id, ok in (
            ("codex", "codex", model, True),
            ("codex", "codex", model, True),
            ("codex-vision", "codex", model, False),
            ("codex", "omp", model, False),
            ("codex", "codex", other_model, True),
            ("codex", "", model, False),
            ("codex", "codex", "", False),
            ("codex", "codex", "   ", False),
        ):
            self.ledger.record_runner_telemetry(
                runner_id=slot, cli=cli, model_id=model_id, ok=ok, recorded_at=1000,
            )

        grouped = self.ledger.summarize_runner_telemetry(group_by="slot_model", now=1000)
        self.assertEqual(grouped, self.ledger.summarize_runner_telemetry(group_by="slot-model", now=1000))
        self.assertEqual({key: (stats.total, stats.ok_count) for key, stats in grouped.items()}, {
            f"codex|codex:{model}": (2, 2),
            f"codex-vision|codex:{model}": (1, 0),
            f"codex|omp:{model}": (1, 0),
            f"codex|codex:{other_model}": (1, 1),
            f"codex|:{model}": (1, 0),
        })
        self.assertGreater(
            grouped[f"codex|codex:{model}"].reliability, grouped[f"codex-vision|codex:{model}"].reliability,
        )

        model_stats = self.ledger.summarize_runner_telemetry(group_by="model", now=1000)[f"codex:{model}"]
        self.assertEqual((model_stats.total, model_stats.ok_count), (3, 2))

    def test_quota_limit_idempotency_and_release(self):
        ledger = self.ledger
        self.assertEqual(ledger.get_quota_bucket("market"), QuotaBucket("market"))
        self.assertTrue(ledger.reserve_quota("market", "a", max_concurrent=2))
        self.assertTrue(ledger.reserve_quota("market", "b", max_concurrent=2))
        self.assertTrue(ledger.reserve_quota("market", "b", max_concurrent=2))
        self.assertFalse(ledger.reserve_quota("market", "c", max_concurrent=2))
        self.assertTrue(ledger.reserve_quota("other", "a", max_concurrent=1))
        self.assertFalse(ledger.reserve_quota("disabled", "a", max_concurrent=0))
        self.assertEqual(self.reopen().get_quota_bucket("market"), QuotaBucket("market", 2, 2))
        ledger.release_quota("market", "a")
        ledger.release_quota("market", "a")
        ledger.release_quota("missing", "a")
        self.assertEqual(ledger.get_quota_bucket("market"), QuotaBucket("market", 2, 1))
        self.assertTrue(ledger.reserve_quota("market", "c", max_concurrent=2))
        self.assertEqual(ledger.get_quota_bucket("other"), QuotaBucket("other", 1, 1))
        ledger.release_quota("market", "b")
        ledger.release_quota("market", "c")
        self.assertEqual(ledger.get_quota_bucket("market"), QuotaBucket("market", 2, 0))

    def test_event_ack_is_per_actor_and_run(self):
        self.ledger.append_event(self.run_id, "mention.sent", "author", event_id="mention")
        self.assertFalse(self.ledger.is_event_acked(self.run_id, "mention", "alice"))
        self.ledger.ack_event(self.run_id, "mention", "alice")
        self.ledger.ack_event(self.run_id, "mention", "alice")
        self.assertTrue(self.reopen().is_event_acked(self.run_id, "mention", "alice"))
        self.assertFalse(self.ledger.is_event_acked(self.run_id, "mention", "bob"))
        self.ledger.ack_event(self.run_id, "mention", "bob")
        self.assertTrue(self.ledger.is_event_acked(self.run_id, "mention", "bob"))
        other_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        self.ledger.append_event(other_run, "mention.sent", "author", event_id="mention")
        self.assertFalse(self.ledger.is_event_acked(other_run, "mention", "alice"))
        with self.assertRaises(LedgerError):
            self.ledger.ack_event(self.run_id, "missing", "alice")


if __name__ == "__main__":
    unittest.main()
