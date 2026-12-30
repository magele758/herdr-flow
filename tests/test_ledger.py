from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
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
    DeliveryResult,
    ExecutionSpec,
    NextCheckpoint,
    QuotaBucket,
    RunnerHealth,
    TaskBoard,
    VerifyResult,
    WriteClaim,
)
from hflow.ledger import (
    EVENT_TEXT_TAIL_CHARS,
    MAX_EVENT_PAYLOAD_BYTES,
    Ledger,
    LedgerConflictError,
    LedgerError,
    parse_cli_usage,
    parse_cli_usage_from_jsonl,
)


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
            verify_cache_index = [row["name"] for row in db.execute("PRAGMA index_info(verify_cache_by_tree)")]
        self.assertLessEqual({"runs", "events", "boards", "board_tasks", "attempts", "write_claims", "notes",
                              "next_checkpoints", "manifests", "verify_results", "verify_cache", "verdicts", "runner_health",
                              "quota_leases", "event_acks"}, tables)
        self.assertEqual(verify_cache_index, ["tree_sha", "cmd_hash"])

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

    def _force_attempt_fields(self, attempt_id, *, host=None, status=None, updated_at=None, created_at=None):
        updates = []
        params = []
        if host is not None:
            updates.append("host = ?")
            params.append(host)
        if status is not None:
            updates.append("status = ?")
            params.append(status)
        if updated_at is not None:
            updates.append("updated_at = ?")
            params.append(updated_at)
        if created_at is not None:
            updates.append("created_at = ?")
            params.append(created_at)
        params.append(attempt_id)
        with closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute(f"UPDATE attempts SET {', '.join(updates)} WHERE attempt_id = ?", params)

    def test_count_running_attempts_by_host_across_active_runs_and_normalization(self):
        self.assertEqual(self.ledger.count_running_attempts_by_host(), {})
        now_ts = time.time()
        fresh_iso = datetime.fromtimestamp(now_ts - 60, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        run_active_a = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-active-a"))["run_id"]
        self.ledger.update_run_status(run_active_a, "running")
        run_active_b = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-active-b"))["run_id"]
        self.ledger.update_run_status(run_active_b, "paused")
        run_planned = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-planned"))["run_id"]

        self.ledger.register_attempt(run_active_a, "t1", "att-local-1", runner="codex", host="local", status="running")
        self.ledger.register_attempt(run_active_a, "t2", "att-empty", runner="agy", host="", status="running")
        self.ledger.register_attempt(run_active_a, "t3", "att-ws", runner="agy", host="  ", status="running")
        self.ledger.register_attempt(run_active_a, "t4", "att-node1-a", runner="codex", host=" node-1 ", status="running")
        self.ledger.register_attempt(run_active_a, "t5", "att-done", runner="codex", host="node-1", status="completed")
        self.ledger.register_attempt(run_active_b, "t6", "att-null", runner="codex", host="local", status="running")
        self.ledger.register_attempt(run_active_b, "t7", "att-node1-b", runner="codex", host="node-1", status="running")
        self.ledger.register_attempt(run_active_b, "t8", "att-node2", runner="codex", host="node-2", status="running")
        self.ledger.register_attempt(run_planned, "t9", "att-planned", runner="codex", host="node-3", status="running")

        self._force_attempt_fields("att-local-1", updated_at=fresh_iso)
        self._force_attempt_fields("att-empty", updated_at=fresh_iso)
        self._force_attempt_fields("att-ws", updated_at=fresh_iso)
        self._force_attempt_fields("att-node1-a", updated_at=fresh_iso)
        self._force_attempt_fields("att-node1-b", updated_at=fresh_iso)
        self._force_attempt_fields("att-node2", updated_at=fresh_iso)
        self._force_attempt_fields("att-null", host="", updated_at=fresh_iso)

        # Simulate a legacy database where attempts.host allows SQL NULL.
        legacy_null_db = self.root / "legacy_null" / "ledger.sqlite3"
        legacy_null_db.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(legacy_null_db)) as db, db:
            db.execute("CREATE TABLE runs (run_id TEXT PRIMARY KEY, status TEXT NOT NULL)")
            db.execute(
                """CREATE TABLE attempts (
                    attempt_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, host TEXT,
                    status TEXT NOT NULL, created_at TEXT, updated_at TEXT
                )"""
            )
            db.execute("INSERT INTO runs VALUES ('r-null', 'running')")
            db.execute(
                "INSERT INTO attempts VALUES ('a-null', 'r-null', NULL, 'running', ?, ?)",
                (fresh_iso, fresh_iso),
            )
        legacy_null_ledger = Ledger(legacy_null_db, self.runs_root, read_only=True)

        with patch("hflow.ledger.time.time", return_value=now_ts):
            self.assertEqual(legacy_null_ledger.count_running_attempts_by_host(), {"local": 1})
            self.assertEqual(
                self.ledger.count_running_attempts_by_host(),
                {"local": 4, "node-1": 2, "node-2": 1},
            )
            read_only = Ledger(self.db_path, self.runs_root, read_only=True)
            self.assertEqual(
                read_only.count_running_attempts_by_host(),
                {"local": 4, "node-1": 2, "node-2": 1},
            )
            self.assertEqual(
                self.ledger.count_running_attempts_by_host(exclude_run_id=run_active_a),
                {"local": 1, "node-1": 1, "node-2": 1},
            )
            self.assertEqual(
                self.ledger.count_running_attempts_by_host(exclude_run_id=run_active_b),
                {"local": 3, "node-1": 1},
            )

    def test_count_running_attempts_by_host_ignores_terminal_runs(self):
        now_ts = time.time()
        fresh_iso = datetime.fromtimestamp(now_ts - 30, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        live_run = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-live"))["run_id"]
        self.ledger.update_run_status(live_run, "running")
        self.ledger.register_attempt(live_run, "t-live", "att-live", runner="codex", host="local", status="running")
        self._force_attempt_fields("att-live", updated_at=fresh_iso)

        for status in ("completed", "failed", "cancelled", "awaiting_closeout"):
            run_id = self.ledger.create_run(replace(self.spec, request_id=None, run_id=f"run-{status}"))["run_id"]
            self.ledger.update_run_status(run_id, status)
            attempt_id = f"att-{status}"
            self.ledger.register_attempt(run_id, f"t-{status}", attempt_id, runner="codex", host=f"host-{status}", status="running")
            self._force_attempt_fields(attempt_id, updated_at=fresh_iso)

        with patch("hflow.ledger.time.time", return_value=now_ts):
            self.assertEqual(self.ledger.count_running_attempts_by_host(), {"local": 1})

    def test_count_running_attempts_by_host_filters_stale_and_parses_timestamps(self):
        now_ts = 1_800_000_000.0
        iso = lambda ts: datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        run_id = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-ages"))["run_id"]
        self.ledger.update_run_status(run_id, "running")
        cases = [
            ("att-boundary", "local", iso(now_ts - 7200.0), iso(now_ts - 9000.0)),
            ("att-stale-iso", "local", iso(now_ts - 7201.0), iso(now_ts - 7201.0)),
            ("att-fresh-epoch-num", "epoch-host", now_ts - 120.5, iso(now_ts - 9000.0)),
            ("att-fresh-epoch-str", "epoch-host", str(now_ts - 10), iso(now_ts - 9000.0)),
            ("att-stale-epoch", "epoch-host", now_ts - 8000, iso(now_ts - 10)),
            ("att-fallback-created", "fallback-host", "", iso(now_ts - 300.0)),
            ("att-fallback-bogus", "fallback-host", "not-a-date", str(int(now_ts - 45))),
            ("att-lower-z", "iso-host", datetime.fromtimestamp(now_ts - 60, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%Sz"), ""),
            ("att-offset-iso", "iso-host", datetime.fromtimestamp(now_ts - 60, tz=timezone.utc).isoformat(), ""),
            ("att-unparseable", "broken-host", "bogus", "also-bogus"),
            ("att-nonfinite", "broken-host", "nan", "inf"),
        ]
        for attempt_id, host, updated_at, created_at in cases:
            self.ledger.register_attempt(run_id, f"t-{attempt_id}", attempt_id, runner="codex", host=host, status="running")
            self._force_attempt_fields(attempt_id, updated_at=updated_at, created_at=created_at)

        with patch("hflow.ledger.time.time", return_value=now_ts):
            self.assertEqual(
                self.ledger.count_running_attempts_by_host(max_age_secs=7200.0),
                {"local": 1, "epoch-host": 2, "fallback-host": 2, "iso-host": 2},
            )
            self.assertEqual(
                self.ledger.count_running_attempts_by_host(max_age_secs=100.0),
                {"epoch-host": 1, "fallback-host": 1, "iso-host": 2},
            )
            self.assertEqual(
                self.ledger.count_running_attempts_by_host(max_age_secs=0),
                {"local": 2, "epoch-host": 3, "fallback-host": 2, "iso-host": 2, "broken-host": 2},
            )
            self.assertEqual(
                self.ledger.count_running_attempts_by_host(max_age_secs=-10),
                {"local": 2, "epoch-host": 3, "fallback-host": 2, "iso-host": 2, "broken-host": 2},
            )

        self.assertIsNone(self.ledger._parse_attempt_timestamp(None))
        self.assertIsNone(self.ledger._parse_attempt_timestamp(True))
        self.assertIsNone(self.ledger._parse_attempt_timestamp(float("nan")))
        self.assertIsNone(self.ledger._parse_attempt_timestamp(float("inf")))
        self.assertIsNone(self.ledger._parse_attempt_timestamp("   "))
        self.assertEqual(self.ledger._parse_attempt_timestamp(0), 0.0)
        self.assertEqual(self.ledger._parse_attempt_timestamp("1700000000.5"), 1700000000.5)

    def test_list_running_attempts_returns_metadata_and_handles_legacy_schema(self):
        now_ts = 1_800_000_000.0
        fresh_iso = datetime.fromtimestamp(now_ts - 60, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        stale_iso = datetime.fromtimestamp(now_ts - 8000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        run_a = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-list-a"))["run_id"]
        self.ledger.update_run_status(run_a, "running")
        run_b = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-list-b"))["run_id"]
        self.ledger.update_run_status(run_b, "paused")
        run_done = self.ledger.create_run(replace(self.spec, request_id=None, run_id="run-list-done"))["run_id"]
        self.ledger.update_run_status(run_done, "completed")

        self.ledger.register_attempt(
            run_a, "t1", "att-a1", runner="codex", host=" node-1 ", terminal_id=" hf-run-attempt-1 ", status="running",
        )
        self.ledger.register_attempt(
            run_a, "t2", "att-a-stale", runner="codex", host="node-1", terminal_id="hf-stale", status="running",
        )
        self.ledger.register_attempt(
            run_b, "t3", "att-b1", runner="claude", host="", terminal_id="hc-term-1", status="running",
        )
        self.ledger.register_attempt(
            run_done, "t4", "att-done", runner="codex", host="node-1", terminal_id="hf-done", status="running",
        )
        self._force_attempt_fields("att-a1", updated_at=fresh_iso)
        self._force_attempt_fields("att-a-stale", updated_at=stale_iso, created_at=stale_iso)
        self._force_attempt_fields("att-b1", updated_at=fresh_iso)
        self._force_attempt_fields("att-done", updated_at=fresh_iso)

        with patch("hflow.ledger.time.time", return_value=now_ts):
            rows = self.ledger.list_running_attempts()
            self.assertEqual(len(rows), 2)
            by_id = {row["attempt_id"]: row for row in rows}
            self.assertEqual(by_id["att-a1"]["run_id"], run_a)
            self.assertEqual(by_id["att-a1"]["task_id"], "t1")
            self.assertEqual(by_id["att-a1"]["host"], "node-1")
            self.assertEqual(by_id["att-a1"]["terminal_id"], "hf-run-attempt-1")
            self.assertEqual(by_id["att-b1"]["run_id"], run_b)
            self.assertEqual(by_id["att-b1"]["task_id"], "t3")
            self.assertEqual(by_id["att-b1"]["host"], "local")
            self.assertEqual(by_id["att-b1"]["terminal_id"], "hc-term-1")

            excluded = self.ledger.list_running_attempts(exclude_run_id=run_a)
            self.assertEqual([row["attempt_id"] for row in excluded], ["att-b1"])

        # Legacy table without task_id / terminal_id still works without OperationalError.
        legacy_db = self.root / "legacy_list" / "ledger.sqlite3"
        legacy_db.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(legacy_db)) as db, db:
            db.execute("CREATE TABLE runs (run_id TEXT PRIMARY KEY, status TEXT NOT NULL)")
            db.execute(
                """CREATE TABLE attempts (
                    attempt_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, host TEXT,
                    status TEXT NOT NULL, created_at TEXT, updated_at TEXT
                )"""
            )
            db.execute("INSERT INTO runs VALUES ('r-old', 'running')")
            db.execute("INSERT INTO attempts VALUES ('a-old', 'r-old', 'node-x', 'running', ?, ?)", (fresh_iso, fresh_iso))
        legacy_ledger = Ledger(legacy_db, self.runs_root, read_only=True)
        with patch("hflow.ledger.time.time", return_value=now_ts):
            legacy_rows = legacy_ledger.list_running_attempts()
            self.assertEqual(len(legacy_rows), 1)
            self.assertEqual(legacy_rows[0]["attempt_id"], "a-old")
            self.assertEqual(legacy_rows[0]["host"], "node-x")
            self.assertEqual(legacy_rows[0]["task_id"], "")
            self.assertEqual(legacy_rows[0]["terminal_id"], "")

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

    def test_verification_history_reads_legacy_results_and_roundtrips_new_fields(self):
        legacy = VerifyResult("unit", "tests", "legacy", "pass", exit_code=0,
                              started_at="2026-12-01T00:00:00Z")
        data = legacy.to_dict()
        for field in ("passed", "host", "cached", "failure_domain", "failed_targets"):
            del data[field]
        with closing(self.ledger._connect()) as db, db:
            db.execute("INSERT INTO verify_results VALUES (?, ?, ?, ?, ?)",
                       (self.run_id, "build", "legacy-attempt", legacy.subject_sha, json.dumps(data)))

        current = replace(legacy, subject_sha="current", status="fail", exit_code=1, host="wsl2",
                          cached=True, failure_domain="verify_fail", failed_targets=["unit", "smoke"])
        self.ledger.save_verify_result(self.run_id, "build", "current-attempt", current)

        reopened = self.reopen()
        self.assertEqual(reopened.list_verify_results(self.run_id), [legacy, current])
        self.assertEqual(reopened.list_verify_results(self.run_id, subject_sha="legacy"), [legacy])

    def test_list_verify_result_records_preserves_metadata_order_and_filter(self):
        first = VerifyResult(
            "shard-1",
            "pytest tests/a.py",
            "sha-1",
            "fail",
            exit_code=1,
            duration_ms=12,
            output_tail="boom",
            log_ref="logs/a.log",
            env_fingerprint="env-a",
            started_at="2026-12-28T09:00:00Z",
            host="local",
            cached=False,
            failure_domain="verify_fail",
            failed_targets=["tests/a.py"],
            evidence_files=["a.log"],
            pass_index=1,
            safety_status="not_run",
        )
        second = VerifyResult(
            "shard-1",
            "pytest tests/b.py",
            "sha-1",
            "pass",
            exit_code=0,
            duration_ms=8,
            output_tail="ok",
            log_ref="logs/b.log",
            env_fingerprint="env-b",
            started_at="2026-12-28T09:00:05Z",
            host="wsl2",
            cached=True,
            failure_domain="",
            failed_targets=[],
            evidence_files=["b.log"],
            pass_index=2,
            safety_status="pass",
        )
        third = VerifyResult(
            "unit",
            "pytest",
            "sha-2",
            "pass",
            exit_code=0,
            duration_ms=15,
            output_tail="all green",
            started_at="2026-12-28T09:00:10Z",
        )
        self.ledger.save_verify_result(self.run_id, "shard-a", "att-a1", first)
        self.ledger.save_verify_result(self.run_id, "shard-b", "att-b1", second)
        self.ledger.save_verify_result(self.run_id, "shard-a", "att-a2", third)

        other_run = self.ledger.create_run(replace(self.spec, request_id=None))["run_id"]
        other_vr = VerifyResult("unit", "pytest", "sha-1", "pass", exit_code=0)
        self.ledger.save_verify_result(other_run, "other-task", "other-att", other_vr)

        def expected_record(task_id: str, attempt_id: str, vr: VerifyResult) -> dict:
            data = vr.to_dict()
            data.pop("passed", None)
            data["task_id"] = task_id
            data["attempt_id"] = attempt_id
            return data

        reopened = self.reopen()
        all_records = reopened.list_verify_result_records(self.run_id)
        self.assertEqual(
            all_records,
            [
                expected_record("shard-a", "att-a1", first),
                expected_record("shard-b", "att-b1", second),
                expected_record("shard-a", "att-a2", third),
            ],
        )
        self.assertEqual(
            reopened.list_verify_result_records(self.run_id, subject_sha="sha-1"),
            [
                expected_record("shard-a", "att-a1", first),
                expected_record("shard-b", "att-b1", second),
            ],
        )
        self.assertEqual(
            reopened.list_verify_result_records(self.run_id, subject_sha="sha-2"),
            [expected_record("shard-a", "att-a2", third)],
        )
        self.assertEqual(reopened.list_verify_result_records(self.run_id, subject_sha="missing"), [])
        self.assertEqual(reopened.list_verify_result_records("missing"), [])

        # Existing list_verify_results() contract stays unchanged.
        self.assertEqual(reopened.list_verify_results(self.run_id), [first, second, third])
        self.assertEqual(reopened.list_verify_results(self.run_id, subject_sha="sha-1"), [first, second])
        self.assertEqual(reopened.list_verify_results(self.run_id, subject_sha="sha-2"), [third])
        self.assertEqual(reopened.list_verify_results(self.run_id, subject_sha="missing"), [])

    def test_verify_cache_hit_and_miss_across_all_key_dimensions(self):
        key = {"tree_sha": "tree", "cmd_hash": "command", "env_key": "environment", "cwd_key": "workdir"}
        result = VerifyResult("unit", "tests", "commit", "pass", exit_code=0, host="wsl2",
                              env_fingerprint="fingerprint", output_tail="通过")
        self.assertIsNone(self.ledger.get_verify_cache(**key, now=1))
        self.ledger.put_verify_cache(**key, result=result, now=1)

        reopened = self.reopen()
        self.assertEqual(reopened.get_verify_cache(**key, now=2), replace(result, cached=True))
        self.assertFalse(result.cached)
        for dimension in key:
            with self.subTest(dimension=dimension):
                changed_key = dict(key, **{dimension: "different"})
                self.assertIsNone(reopened.get_verify_cache(**changed_key, now=2))

    def test_verify_cache_expires_at_ttl_boundary_and_refreshes_on_put(self):
        key = {"tree_sha": "tree", "cmd_hash": "command", "env_key": "environment"}
        result = VerifyResult("unit", "tests", "commit", "pass", exit_code=0)
        self.ledger.put_verify_cache(**key, result=result, now=0)
        self.assertEqual(self.ledger.get_verify_cache(**key, now=86_399.5), replace(result, cached=True))
        self.assertIsNone(self.ledger.get_verify_cache(**key, now=86_400))

        self.ledger.put_verify_cache(**key, result=result, ttl_secs=5, now=100_000)
        refreshed = replace(result, duration_ms=25)
        self.ledger.put_verify_cache(**key, result=refreshed, ttl_secs=5, now=100_004)
        self.assertEqual(self.ledger.get_verify_cache(**key, now=100_005), replace(refreshed, cached=True))
        self.assertIsNone(self.ledger.get_verify_cache(**key, now=100_009))

    def test_verify_cache_rejects_unsuccessful_and_remote_environment_results(self):
        result = VerifyResult("unit", "tests", "commit", "pass", exit_code=0)
        rejected = [(status, "") for status in ("fail", "not_run", "remote_env_error", "error", "timeout")]
        rejected.append(("pass", "remote_env_error"))
        for status, failure_domain in rejected:
            with self.subTest(status=status, failure_domain=failure_domain):
                failed = replace(result, status=status, failure_domain=failure_domain)
                self.ledger.put_verify_cache(tree_sha="tree", cmd_hash="command", env_key="environment",
                                             result=failed, now=1)
                self.assertIsNone(self.ledger.get_verify_cache(tree_sha="tree", cmd_hash="command",
                                                               env_key="environment", now=2))
        self.assertEqual(self.ledger.verify_cache_stats()["count"], 0)

    def test_verify_cache_clears_by_repository_or_globally(self):
        result = VerifyResult("unit", "tests", "commit", "pass", exit_code=0)
        for tree_sha, repo_path in (("first", "/repo"), ("second", "/repo"),
                                    ("other", "/repo-other"), ("unscoped", "")):
            self.ledger.put_verify_cache(tree_sha=tree_sha, cmd_hash="command", env_key="environment",
                                         result=result, repo_path=repo_path, now=1)

        self.assertEqual(self.ledger.clear_verify_cache(repo_path="/missing"), 0)
        self.assertEqual(self.ledger.clear_verify_cache(repo_path="/repo"), 2)
        self.assertIsNone(self.ledger.get_verify_cache(tree_sha="first", cmd_hash="command",
                                                       env_key="environment", now=2))
        self.assertEqual(self.ledger.get_verify_cache(tree_sha="other", cmd_hash="command",
                                                      env_key="environment", now=2), replace(result, cached=True))
        self.assertEqual(self.ledger.clear_verify_cache(), 2)
        self.assertEqual(self.ledger.clear_verify_cache(), 0)

    def test_verify_cache_stats_and_prune_agree_at_expiration_boundary(self):
        empty = {"count": 0, "active_count": 0, "expired_count": 0}
        self.assertEqual(self.ledger.verify_cache_stats(), empty)
        result = VerifyResult("unit", "tests", "commit", "pass", exit_code=0)
        for ttl in (5, 10, 15):
            self.ledger.put_verify_cache(tree_sha=f"tree-{ttl}", cmd_hash="command", env_key="environment",
                                         result=result, ttl_secs=ttl, now=100)

        with patch("hflow.ledger.time.time", return_value=110):
            self.assertEqual(self.ledger.verify_cache_stats(), {"count": 3, "active_count": 1, "expired_count": 2})
            self.assertEqual(self.ledger.prune_expired_verify_cache(now=110), 2)
            self.assertEqual(self.ledger.prune_expired_verify_cache(), 0)
            self.assertEqual(self.ledger.verify_cache_stats(), {"count": 1, "active_count": 1, "expired_count": 0})
            self.assertEqual(self.ledger.get_verify_cache(tree_sha="tree-15", cmd_hash="command",
                                                          env_key="environment"), replace(result, cached=True))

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


class LedgerDeliveryLifecycleTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.db_path = self.root / "db" / "ledger.sqlite3"
        self.runs_root = self.root / "hflow" / "runs"
        self.ledger = Ledger(self.db_path, self.runs_root)
        self.now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=timezone.utc)

    def _iso(self, dt):
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _put(self, delivery_id, *, status="pending", run_id="run-1", updated_at=None,
             created_at=None, summary="", ok=False, extra=None):
        stamp = updated_at or self._iso(self.now)
        record = DeliveryResult(
            delivery_id=delivery_id,
            run_id=run_id,
            repo_path="/repo",
            subject_sha="abc",
            status=status,
            ok=ok,
            summary=summary,
            created_at=created_at or stamp,
            updated_at=stamp,
        )
        saved = self.ledger.upsert_delivery(record)
        if extra:
            saved.update(extra)
            saved["updated_at"] = stamp
            saved["created_at"] = created_at or stamp
            saved["status"] = status
            self.ledger.upsert_delivery(saved)
        self._force_row(delivery_id, status=status, updated_at=stamp, created_at=created_at or stamp,
                        json_status=status)
        return self.ledger.get_delivery(delivery_id)

    def _force_row(self, delivery_id, *, status=None, updated_at=None, created_at=None,
                   json_status=None, raw_data=None, sql_updated_at=None):
        with closing(sqlite3.connect(self.db_path)) as db, db:
            row = db.execute(
                "SELECT status, data, created_at, updated_at FROM deliveries WHERE delivery_id = ?",
                (delivery_id,),
            ).fetchone()
            self.assertIsNotNone(row)
            data = json.loads(row[1]) if raw_data is None else None
            if raw_data is not None:
                encoded = raw_data
            else:
                if json_status is not None:
                    data["status"] = json_status
                if updated_at is not None:
                    data["updated_at"] = updated_at
                if created_at is not None:
                    data["created_at"] = created_at
                encoded = json.dumps(data, ensure_ascii=False, sort_keys=True)
            db.execute(
                """UPDATE deliveries SET status = coalesce(?, status), data = ?,
                          created_at = coalesce(?, created_at), updated_at = coalesce(?, updated_at)
                   WHERE delivery_id = ?""",
                (status, encoded, created_at, sql_updated_at or updated_at, delivery_id),
            )

    def _sql_row(self, delivery_id):
        with closing(sqlite3.connect(self.db_path)) as db:
            db.row_factory = sqlite3.Row
            row = db.execute(
                "SELECT delivery_id, status, data, created_at, updated_at FROM deliveries WHERE delivery_id = ?",
                (delivery_id,),
            ).fetchone()
        self.assertIsNotNone(row)
        payload = json.loads(row["data"])
        return row, payload

    def _assert_sql_json(self, delivery_id, status, *, ok=None):
        row, payload = self._sql_row(delivery_id)
        self.assertEqual(row["status"], status)
        self.assertEqual(payload["status"], status)
        self.assertEqual(row["updated_at"], payload["updated_at"])
        if ok is not None:
            self.assertEqual(payload["ok"], ok)
        loaded = self.ledger.get_delivery(delivery_id)
        self.assertEqual(loaded["status"], status)
        return payload

    def test_list_deliveries_backwards_compatible_order_and_limit(self):
        first = self._put("dlv-a", status="pending", updated_at="2026-12-14T10:00:00Z")
        second = self._put("dlv-b", status="judging", updated_at="2026-12-14T11:00:00Z")
        third = self._put("dlv-c", status="delivered", updated_at="2026-12-14T11:00:00Z", ok=True)
        other = self._put("dlv-d", status="failed", run_id="run-2", updated_at="2026-12-14T12:00:00Z")
        listed = self.ledger.list_deliveries()
        self.assertEqual([item["delivery_id"] for item in listed], ["dlv-d", "dlv-c", "dlv-b", "dlv-a"])
        self.assertEqual(self.ledger.list_deliveries(run_id="run-1"), [third, second, first])
        self.assertEqual(self.ledger.list_deliveries(run_id="run-2"), [other])
        self.assertEqual(self.ledger.list_deliveries(limit=1), [other])
        self.assertEqual(self.ledger.list_deliveries(run_id="missing"), [])
        self.assertEqual(self.ledger.list_deliveries(status="", statuses=None), listed)

    def test_list_deliveries_case_insensitive_csv_and_statuses(self):
        pending = self._put("dlv-p", status="pending", updated_at="2026-12-14T09:00:00Z")
        judging = self._put("dlv-j", status="Judging", updated_at="2026-12-14T10:00:00Z")
        self._force_row("dlv-j", status="Judging", json_status="Judging")
        failed = self._put("dlv-f", status="FAILED", updated_at="2026-12-14T11:00:00Z")
        self._force_row("dlv-f", status="FAILED", json_status="FAILED")
        delivered = self._put("dlv-ok", status="delivered", updated_at="2026-12-14T12:00:00Z", ok=True)

        csv_listed = self.ledger.list_deliveries(status="  JUDGING, failed , judging ")
        self.assertEqual([item["delivery_id"] for item in csv_listed], ["dlv-f", "dlv-j"])
        seq_listed = self.ledger.list_deliveries(statuses=["Pending", "DELIVERED", "pending"])
        self.assertEqual([item["delivery_id"] for item in seq_listed], ["dlv-ok", "dlv-p"])
        tuple_listed = self.ledger.list_deliveries(statuses=("failed", "Judging"))
        self.assertEqual([item["delivery_id"] for item in tuple_listed], ["dlv-f", "dlv-j"])
        set_listed = self.ledger.list_deliveries(statuses={"FAILED"})
        self.assertEqual([item["delivery_id"] for item in set_listed], ["dlv-f"])
        union = self.ledger.list_deliveries(status="pending", statuses=["FAILED", "pending"])
        self.assertEqual([item["delivery_id"] for item in union], ["dlv-f", "dlv-p"])
        self.assertEqual(self.ledger.list_deliveries(status="cancelled"), [])
        self.assertEqual(self.ledger.list_deliveries(run_id="run-1", status="judging"), [judging])
        self.assertEqual({pending["delivery_id"], judging["delivery_id"], failed["delivery_id"],
                          delivered["delivery_id"]},
                         {item["delivery_id"] for item in self.ledger.list_deliveries()})

    def test_reap_stale_deliveries_fails_stale_judging_atomically(self):
        stale = self._put("dlv-stale", status="judging", updated_at="2026-12-14T10:00:00Z",
                          summary="waiting")
        fresh = self._put("dlv-fresh", status="judging", updated_at="2026-12-14T11:50:00Z")
        delivered = self._put("dlv-ok", status="delivered", updated_at="2026-12-14T09:00:00Z", ok=True)
        pending = self._put("dlv-p", status="pending", updated_at="2026-12-14T09:00:00Z")

        reaped = self.ledger.reap_stale_deliveries(max_judging_age_secs=900, now=self.now)
        self.assertEqual([item["delivery_id"] for item in reaped], ["dlv-stale"])
        payload = self._assert_sql_json("dlv-stale", "failed", ok=False)
        self.assertIn("auto-reaped", payload["summary"])
        self.assertTrue(payload["step_logs"])
        self.assertEqual(payload["step_logs"][-1]["step"], "reap_stale_judging")
        self.assertEqual(payload["step_logs"][-1]["previous_status"], "judging")
        self.assertGreaterEqual(payload["step_logs"][-1]["stale_age_secs"], 900)
        self._assert_sql_json("dlv-fresh", "judging")
        self._assert_sql_json("dlv-ok", "delivered", ok=True)
        self._assert_sql_json("dlv-p", "pending")
        self.assertEqual(self.ledger.get_delivery("dlv-fresh")["updated_at"], fresh["updated_at"])
        self.assertEqual(self.ledger.get_delivery("dlv-ok")["status"], delivered["status"])
        self.assertEqual(self.ledger.get_delivery("dlv-p")["status"], pending["status"])
        self.assertEqual(stale["status"], "judging")

    def test_reap_stale_deliveries_matches_sql_or_json_judging_and_bad_timestamps(self):
        self._put("dlv-json", status="pending", updated_at="2026-12-14T10:00:00Z")
        self._force_row("dlv-json", status="pending", json_status="judging",
                        updated_at="2026-12-14T10:00:00Z")
        self._put("dlv-sql", status="judging", updated_at="2026-12-14T10:00:00Z")
        self._force_row("dlv-sql", status="judging", json_status="pending",
                        updated_at="2026-12-14T10:00:00Z")
        self._put("dlv-protect", status="judging", updated_at="2026-12-14T10:00:00Z")
        self._force_row("dlv-protect", status="judging", json_status="delivered",
                        updated_at="2026-12-14T10:00:00Z")
        self._put("dlv-bad", status="judging", updated_at="not-a-timestamp")
        self._force_row("dlv-bad", status="judging", json_status="judging",
                        updated_at="not-a-timestamp", sql_updated_at="also-bad")
        self._put("dlv-empty-ts", status="judging", updated_at="")
        self._force_row("dlv-empty-ts", status="judging", json_status="judging",
                        updated_at="", sql_updated_at="")

        reaped_ids = {item["delivery_id"] for item in self.ledger.reap_stale_deliveries(
            max_judging_age_secs=900, now=self.now,
        )}
        self.assertEqual(reaped_ids, {"dlv-json", "dlv-sql", "dlv-bad", "dlv-empty-ts"})
        for delivery_id in reaped_ids:
            self._assert_sql_json(delivery_id, "failed", ok=False)
        self.assertNotIn("dlv-protect", reaped_ids)
        row, payload = self._sql_row("dlv-protect")
        self.assertEqual(row["status"], "judging")
        self.assertEqual(payload["status"], "delivered")
        self.assertEqual(self.ledger.get_delivery("dlv-protect")["status"], "delivered")

    def test_dismiss_delivery_cancels_atomically_and_rejects_delivered(self):
        pending = self._put("dlv-p", status="pending", summary="needs review")
        delivered = self._put("dlv-ok", status="delivered", ok=True, summary="shipped")
        self.assertIsNone(self.ledger.dismiss_delivery("missing", reason="gone", now=self.now))

        dismissed = self.ledger.dismiss_delivery("dlv-p", reason="operator cancel", now=self.now)
        self.assertEqual(dismissed["status"], "cancelled")
        payload = self._assert_sql_json("dlv-p", "cancelled", ok=False)
        self.assertIn("operator cancel", payload["summary"])
        self.assertEqual(payload["step_logs"][-1]["step"], "dismissed")
        self.assertEqual(payload["step_logs"][-1]["previous_status"], "pending")
        self.assertEqual(payload["step_logs"][-1]["reason"], "operator cancel")
        self.assertEqual(pending["status"], "pending")

        with self.assertRaises(ValueError):
            self.ledger.dismiss_delivery("dlv-ok", reason="nope", now=self.now)
        self._assert_sql_json("dlv-ok", "delivered", ok=True)
        self.assertEqual(self.ledger.get_delivery("dlv-ok")["summary"], delivered["summary"])

        self._put("dlv-sql-ok", status="pending")
        self._force_row("dlv-sql-ok", status="delivered", json_status="pending")
        with self.assertRaises(ValueError):
            self.ledger.dismiss_delivery("dlv-sql-ok", now=self.now)
        row, payload = self._sql_row("dlv-sql-ok")
        self.assertEqual(row["status"], "delivered")
        self.assertEqual(payload["status"], "pending")

        self._put("dlv-json-ok", status="pending")
        self._force_row("dlv-json-ok", status="pending", json_status="delivered")
        with self.assertRaises(ValueError):
            self.ledger.dismiss_delivery("dlv-json-ok", now=self.now)
        row, payload = self._sql_row("dlv-json-ok")
        self.assertEqual(row["status"], "pending")
        self.assertEqual(payload["status"], "delivered")

    def test_dismiss_delivery_is_safe_when_called_twice_on_cancelled(self):
        self._put("dlv-c", status="needs_human", summary="ask")
        first = self.ledger.dismiss_delivery("dlv-c", reason="first", now=self.now)
        second = self.ledger.dismiss_delivery(
            "dlv-c", reason="second", now=self.now + timedelta(minutes=5),
        )
        self.assertEqual(first["status"], "cancelled")
        self.assertEqual(second["status"], "cancelled")
        payload = self._assert_sql_json("dlv-c", "cancelled", ok=False)
        self.assertEqual(payload["status"], "cancelled")
        self.assertTrue(all(entry.get("step") == "dismissed" for entry in payload["step_logs"]))

    def test_dismiss_stale_deliveries_filters_age_skips_delivered_and_supports_dry_run(self):
        old_human = self._put("dlv-old", status="needs_human", updated_at="2026-12-14T08:00:00Z")
        recent = self._put("dlv-new", status="needs_human", updated_at="2026-12-14T11:30:00Z")
        judging = self._put("dlv-j", status="judging", updated_at="2026-12-14T07:00:00Z")
        delivered = self._put("dlv-ok", status="delivered", updated_at="2026-12-14T06:00:00Z", ok=True)
        pending = self._put("dlv-p", status="pending", updated_at="2026-12-14T08:30:00Z")

        planned = self.ledger.dismiss_stale_deliveries(
            statuses=("needs_human", "judging", "pending", "needs_fix", "delivered", "DELIVERED"),
            older_than_secs=3600,
            reason="cleanup",
            now=self.now,
            dry_run=True,
        )
        self.assertEqual({item["delivery_id"] for item in planned}, {"dlv-old", "dlv-j", "dlv-p"})
        self._assert_sql_json("dlv-old", "needs_human")
        self._assert_sql_json("dlv-j", "judging")
        self._assert_sql_json("dlv-p", "pending")
        self._assert_sql_json("dlv-new", "needs_human")
        self._assert_sql_json("dlv-ok", "delivered", ok=True)

        dismissed = self.ledger.dismiss_stale_deliveries(
            statuses=["Needs_Human", "JUDGING", "pending", "delivered"],
            older_than_secs=3600,
            reason="cleanup",
            now=self.now,
        )
        self.assertEqual({item["delivery_id"] for item in dismissed}, {"dlv-old", "dlv-j", "dlv-p"})
        for delivery_id in ("dlv-old", "dlv-j", "dlv-p"):
            payload = self._assert_sql_json(delivery_id, "cancelled", ok=False)
            self.assertIn("cleanup", payload["summary"])
        self._assert_sql_json("dlv-new", "needs_human")
        self._assert_sql_json("dlv-ok", "delivered", ok=True)
        self.assertEqual(old_human["status"], "needs_human")
        self.assertEqual(recent["status"], "needs_human")
        self.assertEqual(judging["status"], "judging")
        self.assertEqual(delivered["status"], "delivered")
        self.assertEqual(pending["status"], "pending")

        only_delivered = self.ledger.dismiss_stale_deliveries(
            statuses=("delivered", "DELIVERED"), older_than_secs=0, now=self.now,
        )
        self.assertEqual(only_delivered, [])
        self._assert_sql_json("dlv-ok", "delivered", ok=True)

    def test_dismiss_stale_deliveries_age_boundary_and_unparseable_timestamps(self):
        exact = self._put("dlv-exact", status="pending", updated_at="2026-12-14T11:00:00Z")
        younger = self._put("dlv-young", status="pending", updated_at="2026-12-14T11:00:01Z")
        broken = self._put("dlv-broken", status="pending", updated_at="bogus")
        self._force_row("dlv-broken", status="pending", json_status="pending",
                        updated_at="bogus", sql_updated_at="bogus")
        matched = self.ledger.dismiss_stale_deliveries(
            statuses=("pending",), older_than_secs=3600, now=self.now, dry_run=True,
        )
        ids = {item["delivery_id"] for item in matched}
        self.assertIn("dlv-exact", ids)
        self.assertNotIn("dlv-young", ids)
        self.assertIn("dlv-broken", ids)
        self.assertEqual(exact["updated_at"], "2026-12-14T11:00:00Z")
        self.assertEqual(younger["updated_at"], "2026-12-14T11:00:01Z")
        self._assert_sql_json("dlv-exact", "pending")
        self._assert_sql_json("dlv-young", "pending")
        self._assert_sql_json("dlv-broken", "pending")


class CliUsageParsingTests(unittest.TestCase):
    def test_json_containers_cover_codex_claude_gemini_and_direct_fields(self) -> None:
        codex = "\n".join([
            json.dumps({
                "type": "turn.completed",
                "usage": {"input_tokens": 10, "output_tokens": 2, "cached_input_tokens": 3},
                "total_cost_usd": 0.01,
            }),
            json.dumps({"type": "turn.completed", "usage": {"input_tokens": 4, "output_tokens": 1}}),
        ])
        parsed = parse_cli_usage(codex)
        self.assertEqual(parsed["usage_source"], "cli_json")
        self.assertEqual(parsed["input_tokens"], 14)
        self.assertEqual(parsed["output_tokens"], 3)
        self.assertEqual(parsed["cache_read_tokens"], 3)
        self.assertEqual(parsed["cost_usd_micros"], 10_000)

        gemini = json.dumps({
            "usageMetadata": {
                "promptTokenCount": 120,
                "candidatesTokenCount": 30,
                "cachedContentTokenCount": 15,
                "totalTokenCount": 150,
            },
        })
        gemini_usage = parse_cli_usage(gemini)
        self.assertEqual(gemini_usage["input_tokens"], 120)
        self.assertEqual(gemini_usage["output_tokens"], 30)
        self.assertEqual(gemini_usage["cache_read_tokens"], 15)
        self.assertEqual(gemini_usage["total_tokens"], 150)
        self.assertIsNone(gemini_usage["cost_usd_micros"])

        direct = json.dumps({
            "type": "turn.completed",
            "input_tokens": 5,
            "output_tokens": 2,
            "cost_usd": 0.02,
        })
        direct_usage = parse_cli_usage(direct)
        self.assertEqual(direct_usage["usage_source"], "cli_json")
        self.assertEqual((direct_usage["input_tokens"], direct_usage["output_tokens"]), (5, 2))
        self.assertEqual(direct_usage["cost_usd_micros"], 20_000)

    def test_final_result_document_supersedes_per_step_usage(self) -> None:
        stream = "\n".join([
            json.dumps({"type": "assistant", "message": {"usage": {"input_tokens": 100, "output_tokens": 10}}}),
            json.dumps({"type": "assistant", "message": {"usage": {"input_tokens": 200, "output_tokens": 20}}}),
            json.dumps({
                "type": "result",
                "subtype": "success",
                "usage": {"input_tokens": 300, "output_tokens": 30},
                "modelUsage": {"claude": {"inputTokens": 300, "outputTokens": 30}},
                "total_cost_usd": 0.5,
            }),
        ])
        parsed = parse_cli_usage(stream)
        self.assertEqual(parsed["input_tokens"], 300)
        self.assertEqual(parsed["output_tokens"], 30)
        self.assertEqual(parsed["cost_usd_micros"], 500_000)
        self.assertEqual(parsed["usage_source"], "cli_json")

        result_without_usage = parse_cli_usage(json.dumps({"type": "result", "usage": {}}))
        self.assertEqual(result_without_usage["usage_source"], "absent")

    def test_text_statistics_are_parsed_and_never_invented(self) -> None:
        tokens_used = parse_cli_usage("tokens used: 12,345\n")
        self.assertEqual(tokens_used["usage_source"], "cli_text")
        self.assertEqual(tokens_used["total_tokens"], 12_345)
        self.assertIsNone(tokens_used["input_tokens"])
        self.assertIsNone(tokens_used["output_tokens"])

        labelled = parse_cli_usage("Input tokens: 1,200\nOutput tokens: 340\nTotal cost: $0.042\n")
        self.assertEqual(labelled["usage_source"], "cli_text")
        self.assertEqual(labelled["input_tokens"], 1200)
        self.assertEqual(labelled["output_tokens"], 340)
        self.assertEqual(labelled["cost_usd_micros"], 42_000)
        self.assertIsNone(labelled["cache_read_tokens"])

        inline = parse_cli_usage("input_tokens=1200 output_tokens=340")
        self.assertEqual(inline["usage_source"], "cli_text")
        self.assertEqual((inline["input_tokens"], inline["output_tokens"]), (1200, 340))

        cost_only = parse_cli_usage("Cost: $0.12")
        self.assertEqual(cost_only["cost_usd_micros"], 120_000)
        self.assertIsNone(cost_only["input_tokens"])

        # Ordinary prose without currency/USD unit must never be mistaken for CLI cost.
        prose = parse_cli_usage("Estimated project cost: 300\n")
        self.assertEqual(prose["usage_source"], "absent")
        self.assertIsNone(prose["cost_usd_micros"])

        # Multiple cumulative result lines must not double-count; take the latest aggregate.
        multi_agg = (
            '{"type":"result","usage":{"input_tokens":100,"output_tokens":20}}\n'
            '{"type":"result","usage":{"input_tokens":150,"output_tokens":35}}\n'
        )
        parsed_multi = parse_cli_usage(multi_agg)
        self.assertEqual(parsed_multi["input_tokens"], 150)
        self.assertEqual(parsed_multi["output_tokens"], 35)
        self.assertEqual(parsed_multi["usage_source"], "cli_json")

        # Mixed JSON + trailing text footer supplements only missing fields.
        mixed = '{"usage":{"input_tokens":100,"output_tokens":25}}\nTotal cost: $0.25\n'
        parsed_mixed = parse_cli_usage(mixed)
        self.assertEqual(parsed_mixed["input_tokens"], 100)
        self.assertEqual(parsed_mixed["output_tokens"], 25)
        self.assertEqual(parsed_mixed["cost_usd_micros"], 250_000)
        self.assertEqual(parsed_mixed["usage_source"], "cli_json")

        absent = parse_cli_usage("no usage here\n")
        self.assertEqual(absent["usage_source"], "absent")
        for name in ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens",
                     "total_tokens", "cost_usd_micros"):
            self.assertIsNone(absent[name], name)
        self.assertEqual(parse_cli_usage_from_jsonl("no usage here\n")["usage_source"], "absent")
        self.assertEqual(parse_cli_usage("")["usage_source"], "absent")


class EventPayloadCompactTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.ledger = Ledger(Path(directory.name) / "ledger.sqlite3")
        spec = ExecutionSpec("task-1", "project", "/repo", "标题", "Build the feature", request_id="request-1")
        self.run_id = self.ledger.create_run(spec, run_id="run-1", base_sha="abc", resolved_mode="decompose")["run_id"]

    def _read(self, event_id: str) -> dict:
        rows = [event for event in self.ledger.list_events(self.run_id) if event.event_id == event_id]
        self.assertEqual(len(rows), 1)
        return rows[0].payload

    def test_oversized_payload_keeps_control_fields_and_tails_free_text(self) -> None:
        payload = {
            "run_id": self.run_id,
            "task_id": "task-1",
            "attempt_id": "att-1",
            "status": "fail",
            "ok": False,
            "passed": False,
            "decision": "revise",
            "verdict_id": "vrd-1",
            "subject_sha": "abc",
            "allowed_paths": ["src/hflow/ledger.py"],
            "verify_commands": ["pytest -q"],
            "prompt": "p" * 30_000,
            "verify": {
                "status": "fail",
                "command": "pytest -q",
                "passed": False,
                "output_tail": "z" * 40_000,
            },
        }
        event = self.ledger.append_event(
            self.run_id, "verify.finished", "coordinator", task_id="task-1", attempt_id="att-1",
            subject_sha="abc", payload=payload,
        )
        stored = self._read(event.event_id)
        self.assertTrue(stored["truncated"])
        self.assertEqual(stored["prompt"], "p" * EVENT_TEXT_TAIL_CHARS)
        self.assertEqual(stored["verify"]["output_tail"], "z" * EVENT_TEXT_TAIL_CHARS)
        # Structured control fields round-trip untouched.
        for key in ("run_id", "task_id", "attempt_id", "status", "verdict_id", "subject_sha"):
            self.assertEqual(stored[key], payload[key], key)
        self.assertIs(stored["ok"], False)
        self.assertIs(stored["passed"], False)
        self.assertEqual(stored["decision"], "revise")
        self.assertEqual(stored["allowed_paths"], ["src/hflow/ledger.py"])
        self.assertEqual(stored["verify_commands"], ["pytest -q"])
        self.assertEqual(stored["verify"]["status"], "fail")
        self.assertEqual(stored["verify"]["command"], "pytest -q")
        self.assertIs(stored["verify"]["passed"], False)
        self.assertLessEqual(
            len(json.dumps(stored, ensure_ascii=False).encode("utf-8")), MAX_EVENT_PAYLOAD_BYTES,
        )
        # The caller's dict is not mutated in place.
        self.assertEqual(len(payload["prompt"]), 30_000)

    def test_small_payload_is_stored_verbatim(self) -> None:
        payload = {"status": "pass", "ok": True, "output_tail": "short tail"}
        event = self.ledger.append_event(
            self.run_id, "job.finished", "coordinator", task_id="task-1", payload=payload,
        )
        self.assertEqual(self._read(event.event_id), payload)

    def test_payload_ref_trims_redundant_text_and_protects_error_field(self) -> None:
        event = self.ledger.append_event(
            self.run_id, "briefing.ready", "coordinator", task_id="task-1",
            payload_ref="briefings/att-1.md",
            payload={"objective": "o" * 5_000, "allowed_paths": ["src/a.py"], "error": "e" * 5_000},
        )
        stored = self._read(event.event_id)
        self.assertEqual(stored["objective"], "o" * EVENT_TEXT_TAIL_CHARS)
        self.assertEqual(stored["allowed_paths"], ["src/a.py"])
        self.assertEqual(stored["error"], "e" * 5_000)
        self.assertTrue(stored["truncated"])

    def test_oversized_short_string_list_is_compacted_while_protected_lists_stay_intact(self) -> None:
        long_cmd = "python3 -m unittest " + ("a" * 3000)
        event = self.ledger.append_event(
            self.run_id, "verify.finished", "coordinator", task_id="task-1",
            payload={
                "verify_commands": [long_cmd],
                "allowed_paths": ["src/hflow/ledger.py"],
                "items": ["x" * 200 for _ in range(200)],
            },
        )
        stored = self._read(event.event_id)
        self.assertTrue(stored["truncated"])
        self.assertEqual(stored["verify_commands"], [long_cmd])
        self.assertEqual(stored["allowed_paths"], ["src/hflow/ledger.py"])
        self.assertLessEqual(
            len(json.dumps(stored, ensure_ascii=False).encode("utf-8")), MAX_EVENT_PAYLOAD_BYTES,
        )

        # Oversized non-protected dict with many distinct short keys is also compacted <= 16 KiB.
        huge_dict_event = self.ledger.append_event(
            self.run_id, "verify.finished", "coordinator", task_id="task-1",
            payload={
                "status": "fail",
                "extra": {f"key_{i:04d}": "v" * 120 for i in range(250)},
            },
        )
        stored_dict = self._read(huge_dict_event.event_id)
        self.assertTrue(stored_dict["truncated"])
        self.assertEqual(stored_dict["status"], "fail")
        self.assertLessEqual(
            len(json.dumps(stored_dict, ensure_ascii=False).encode("utf-8")), MAX_EVENT_PAYLOAD_BYTES,
        )


if __name__ == "__main__":
    unittest.main()
