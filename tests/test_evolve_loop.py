"""Focused contract tests for the post-run evolution loop."""
from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

from hflow import evolve_loop as ev
from hflow.contracts import ExecutionSpec
from hflow.ledger import Ledger
from hflow import selftest


class FakeLedger:
    """Small read-only ledger double used by pure evolution tests."""

    def __init__(self, rows=None, home=None):
        self.db_path = str((home or Path(tempfile.gettempdir())) / "ledger.db")
        self.rows = rows or {}

    def query(self, name, *args, **kwargs):
        value = self.rows.get(name, [])
        return list(value)


class EvolutionStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def test_suppression_guards(self):
        for env, dry, origin, expected in (
            ({"HFLOW_DISABLE_EVOLVE": "1"}, False, "", "disabled"),
            ({"HFLOW_WORKER": "1"}, False, "", "worker"),
            ({"HFLOW_REVIEW_WORKER": "1"}, False, "", "review_worker"),
            ({"HFLOW_SELFTEST": "1"}, False, "", "selftest"),
            ({}, True, "", "dry_run"),
            ({}, False, "evolution", "origin"),
        ):
            suppressed, reason = ev.should_suppress_post_run_review(
                env=env, dry_run=dry, origin=origin
            )
            self.assertTrue(suppressed, (env, dry, origin))
            self.assertTrue(reason)
        self.assertEqual(ev.should_suppress_post_run_review(env={}), (False, ""))

    def test_atomic_queue_store_and_backup_helpers(self):
        data = ev.list_proposals(FakeLedger(home=self.home), home=self.home)
        self.assertIn("proposals", data)
        queue = self.home / "evolve" / "queue.json"
        self.assertTrue(queue.exists())
        self.assertTrue((queue.parent / "queue.lock").exists())
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-active": {"id": "prp-active", "status": "applied", "backup_op_id": "op-1"},
            },
            "backups": {"op-1": {"op_id": "op-1", "pruned": False}},
        }), encoding="utf-8")
        op = queue.parent / "backups" / "op-1"
        op.mkdir(parents=True)
        (op / "meta.json").write_text("{}", encoding="utf-8")
        self.assertIn("op-1", ev.active_backup_op_ids(self.home))
        self.assertTrue(ev.mark_backup_pruned(self.home, "op-1"))
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertTrue(stored["backups"]["op-1"]["pruned"])
        self.assertTrue(stored["proposals"]["prp-active"]["undo_unavailable"])
        stored["proposals"]["prp-active"]["status"] = "reverted"
        queue.write_text(json.dumps(stored), encoding="utf-8")
        self.assertNotIn("op-1", ev.active_backup_op_ids(self.home))

    def test_parse_review_strict_and_filters_evidence(self):
        packet = {"evidence": [{"id": "e1", "excerpt": "A quoted line"}]}
        raw = json.dumps({
            "schema": "evo.review/1",
            "findings": [
                {"id": "good", "kind": "wasted_retry", "evidence": [{"id": "e1", "quote": "quoted line"}], "counter_evidence": ["x"], "impact_score": 99},
                {"id": "missing", "kind": "x", "evidence": [{"id": "e2", "quote": "quoted line"}], "counter_evidence": ["x"]},
                {"id": "counter-empty", "kind": "x", "evidence": [{"id": "e1", "quote": "quoted line"}], "counter_evidence": []},
                {"id": "badquote", "kind": "x", "evidence": [{"id": "e1", "quote": "absent"}], "counter_evidence": ["x"]},
            ],
        })
        result = ev.parse_and_validate_review_json(raw, packet)
        ids = {f["id"] for f in result["findings"]}
        self.assertEqual(ids, {"good"})
        self.assertNotEqual(result["findings"][0].get("impact_score"), 99)
        with self.assertRaises(ValueError):
            ev.parse_and_validate_review_json('{"schema":"evo.review/1","schema":"evo.review/1"}', packet)
        with self.assertRaises(ValueError):
            ev.parse_and_validate_review_json('{"schema":"evo.review/1","findings":[NaN]}', packet)

    def test_non_terminal_post_run_is_clean_skip(self):
        out = []
        result = ev.maybe_run_post_run_review(
            FakeLedger(home=self.home), run_id="r1", terminal_status="running",
            stderr_fn=out.append,
        )
        self.assertFalse(result.get("reviewed", False))
        self.assertEqual(out, [])

    def test_suppressed_post_run_is_clean_skip(self):
        out = []
        result = ev.maybe_run_post_run_review(
            FakeLedger(home=self.home), run_id="r1", terminal_status="completed",
            env={"HFLOW_DISABLE_EVOLVE": "1"}, stderr_fn=out.append,
        )
        self.assertTrue(result.get("suppressed"))
        self.assertEqual(out, [])

    def test_lesson_matching_and_readonly_exclusion(self):
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True)
        queue.write_text(json.dumps({"schema_version": 1, "lessons": {
            "L-deadbeef": {"id": "L-deadbeef", "text": "Run focused tests", "hint": "check tests", "repo_path": "/repo", "role": "worker", "formation": "pair", "paths": ["src/a.py"], "active": True}
        }}), encoding="utf-8")
        self.assertEqual(ev.format_briefing_lessons(repo_path="/repo", role="worker", formation="pair", paths=["src/a.py"], home=self.home, readonly=True), [])
        lessons = ev.format_briefing_lessons(repo_path="/repo", role="worker", formation="pair", paths=["src/a.py"], home=self.home)
        self.assertEqual(lessons, ["[L-deadbeef] Run focused tests (verify: check tests)"])

    def test_plan_actions_do_not_write(self):
        result = ev.snooze_proposal(FakeLedger(home=self.home), "prp-missing", plan=True, home=self.home)
        self.assertTrue(result.get("plan"))
        self.assertFalse((self.home / "evolve" / "queue.json").exists())

    def test_renderers_are_human_readable(self):
        rendered = ev.render_proposals_terminal({"proposals": [{"id": "prp-1", "kind": "lesson", "status": "pending", "summary": "Use focused tests"}]})
        self.assertIn("prp-1", rendered)
        detail = ev.render_proposal_detail_terminal({"proposal": {"id": "prp-1", "summary": "Use focused tests"}})
        self.assertIn("prp-1", detail)

    def test_inbox_card_redacts_and_limits_items(self):
        sent = {}
        def fake_cmd(argv, **kwargs):
            sent["argv"] = argv
            sent["kwargs"] = kwargs
            return type("R", (), {"returncode": 0, "stdout": "ok", "stderr": ""})()
        proposals = [{"id": f"prp-{i}", "summary": f"Fix issue {i}", "kind": "rule", "impact_score": 20} for i in range(5)]
        result = ev.send_proposal_inbox_card(proposals, generation="g1", project_path="/repo", run_cmd=fake_cmd, plannotator_bin="plannotator")
        self.assertTrue(result.get("ok", result.get("sent", False)))
        self.assertIn("g1", json.dumps(sent))
        self.assertNotIn("impact_score", json.dumps(sent))


class EvolutionLoopFixesTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        env = patch.dict(os.environ, {
            "HFLOW_HOME": str(self.home),
            "HFLOW_LEDGER_DB": str(self.home / "ledger.db"),
        })
        env.start()
        self.addCleanup(env.stop)

    def _ledger(self):
        return Ledger(db_path=self.home / "ledger.db")

    def _seed_run(self, ledger, run_id, *, status="completed", formation="solo", repo=None):
        repo = repo or str(self.home / "repo")
        Path(repo).mkdir(parents=True, exist_ok=True)
        ledger.create_run(
            ExecutionSpec("task", "project", repo, "title", "desc"),
            run_id=run_id,
            resolved_mode=formation,
        )
        ledger.update_run_status(run_id, status)
        ledger.append_event(run_id, "retry", "test", payload={"duration_secs": 1.5})
        return run_id

    def test_closeout_and_delivery_terminal_statuses_are_reviewed(self):
        ledger = FakeLedger(home=self.home)
        for status in ("merged", "committed", "pr_open", "cleaned"):
            result = ev.maybe_run_post_run_review(
                ledger, run_id="r-"+status, closeout_status=status, env={},
            )
            self.assertTrue(result.get("reviewed"), status)
        for status in ("needs_human", "delivered"):
            result = ev.maybe_run_post_run_review(
                FakeLedger(home=self.home / status), run_id="r-"+status,
                delivery_status=status, env={},
            )
            self.assertTrue(result.get("reviewed"), status)
        skipped = ev.maybe_run_post_run_review(
            FakeLedger(home=self.home / "plan"), run_id="r-plan",
            closeout_status="plan_ready", env={},
        )
        self.assertEqual(skipped.get("reason"), "non_terminal")

    def test_notify_off_suppresses_stderr(self):
        ledger = self._ledger()
        for idx in range(3):
            self._seed_run(ledger, f"run-{idx}")
        out = []
        result = ev.maybe_run_post_run_review(
            ledger, run_id="run-0", terminal_status="completed",
            env={"HFLOW_EVOLVE_NOTIFY": "off"}, stderr_fn=out.append,
        )
        self.assertTrue(result.get("reviewed"))
        self.assertEqual(out, [])
        listed = ev.list_proposals(ledger, home=self.home)
        self.assertGreaterEqual(listed["pending_count"], 1)
        self.assertIn("lessons", listed)
        self.assertIn("reviews_summary", listed)
        self.assertGreaterEqual(listed["reviews_summary"]["count"], 1)

    def test_automatic_proposal_can_be_approved_and_reapply_is_rejected(self):
        ledger = self._ledger()
        for idx in range(3):
            self._seed_run(ledger, f"run-{idx}")
        ev.maybe_run_post_run_review(
            ledger, run_id="run-0", terminal_status="completed", env={"HFLOW_EVOLVE_NOTIFY": "off"},
        )
        pending = ev.list_proposals(ledger, home=self.home)["proposals"]
        self.assertTrue(pending)
        proposal = pending[0]
        self.assertIn(proposal["kind"], {"lesson", "fixture", "evolve_apply", "rule", "config_fix", "code_fix"})
        approved = ev.approve_proposal(ledger, proposal["id"], home=self.home)
        self.assertTrue(approved.get("ok"), approved)
        again = ev.approve_proposal(ledger, proposal["id"], home=self.home)
        self.assertFalse(again.get("ok"))
        self.assertEqual(again.get("error"), "proposal_not_pending")

    def test_legacy_signal_kind_proposal_is_approvable(self):
        ledger = FakeLedger(home=self.home)
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-legacy": {
                    "id": "prp-legacy", "kind": "wasted_retry", "summary": "cut wasted retries",
                    "status": "pending", "scope": "/repo",
                }
            },
        }), encoding="utf-8")
        result = ev.approve_proposal(ledger, "prp-legacy", home=self.home)
        self.assertTrue(result.get("ok"), result)
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-legacy"]["status"], "applied")
        self.assertTrue(stored["lessons"])

    def test_incident_proposal_dismiss_marks_incident_ignored(self):
        ledger = self._ledger()
        self._seed_run(ledger, "run-inc", status="failed")
        incident = selftest.record_incident(
            ledger, text="Error: unknown option '--add-dir'", runner_id="grok",
            binary="grok", run_id="run-inc",
        )
        self.assertIsNotNone(incident)
        ev.maybe_run_post_run_review(
            ledger, run_id="run-inc", terminal_status="failed", env={"HFLOW_EVOLVE_NOTIFY": "off"},
        )
        proposals = ev.list_proposals(ledger, include_all=True, home=self.home)["proposals"]
        incident_props = [p for p in proposals if p.get("incident_id") or p.get("signal_kind") == "incident"]
        self.assertTrue(incident_props, proposals)
        target = incident_props[0]
        self.assertTrue(target.get("incident_id"))
        self.assertTrue(target.get("fingerprint"))
        dismissed = ev.dismiss_proposal(ledger, target["id"], home=self.home)
        self.assertTrue(dismissed.get("ok"))
        updated = ledger.get_incident(target["incident_id"])
        self.assertEqual(updated["status"], "ignored")

    def test_rule_undo_removes_newly_created_rule(self):
        ledger = FakeLedger(home=self.home)
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-rule": {
                    "id": "prp-rule", "kind": "rule", "pack": "demo",
                    "rule": {"id": "demo", "enabled": True}, "status": "pending",
                }
            },
        }), encoding="utf-8")
        approved = ev.approve_proposal(ledger, "prp-rule", home=self.home)
        self.assertTrue(approved.get("ok"), approved)
        target = self.home / "rules" / "demo" / "rule.json"
        self.assertTrue(target.exists())
        undone = ev.undo_proposal(ledger, "prp-rule", home=self.home)
        self.assertTrue(undone.get("ok"), undone)
        self.assertFalse(target.exists())

    def test_rule_rejects_symlink_and_escaped_rules_dir(self):
        ledger = FakeLedger(home=self.home)
        outside = Path(self.tmp.name).parent / f"evolve-escape-{os.getpid()}"
        outside.mkdir(exist_ok=True)
        self.addCleanup(lambda: outside.exists() and outside.rmdir())
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-escape": {
                    "id": "prp-escape", "kind": "rule", "pack": "demo",
                    "rules_dir": str(outside),
                    "rule": {"id": "demo"}, "status": "pending",
                }
            },
        }), encoding="utf-8")
        escaped = ev.approve_proposal(ledger, "prp-escape", home=self.home)
        self.assertFalse(escaped.get("ok"))
        self.assertFalse((outside / "demo" / "rule.json").exists())

        link_home = self.home / "linked"
        link_home.mkdir()
        real = self.home / "real-evolve"
        real.mkdir()
        (link_home / "evolve").symlink_to(real)
        with self.assertRaises(OSError):
            ev.list_proposals(FakeLedger(home=link_home), home=link_home)

    def test_analyze_filters_formation_and_status(self):
        now = time.time()
        rows = {
            "runs": [
                {"run_id": "s1", "status": "completed", "formation": "solo", "repo_path": "/repo", "updated_at": now},
                {"run_id": "s2", "status": "completed", "formation": "solo", "repo_path": "/repo", "updated_at": now},
                {"run_id": "s3", "status": "completed", "formation": "solo", "repo_path": "/repo", "updated_at": now},
                {"run_id": "p1", "status": "failed", "formation": "pair", "repo_path": "/repo", "updated_at": now},
            ],
            "events": [{"type": "retry", "run_id": "s1"}],
        }
        report = ev.analyze_run_evolution(
            FakeLedger(rows=rows, home=self.home),
            run_id="s1", repo_path="/repo", formation="solo", terminal_status="completed",
        )
        run_ids = {item["run_id"] for item in report["runs"]}
        self.assertEqual(run_ids, {"s1", "s2", "s3"})
        self.assertTrue(report["evidence_packet"]["evidence"])
        self.assertTrue(any(sig["kind"] == "wasted_retry" for sig in report["signals"]))

    def test_llm_review_reads_agent_file_and_validates_findings(self):
        ledger = FakeLedger(home=self.home)
        report = ev.analyze_run_evolution(ledger, run_id="r1", repo_path="/repo")
        evidence = report["evidence_packet"]["evidence"][0]
        quote = evidence["excerpt"][:24] or evidence["excerpt"]
        payload = {
            "schema": "evo.review/1",
            "findings": [{
                "id": "f1", "kind": "wasted_retry",
                "evidence": [{"id": evidence["id"], "quote": quote}],
                "counter_evidence": ["none"],
            }],
        }

        def fake_agent(_ledger, _report, bundle, **kwargs):
            path = Path(bundle["retro_dir"]) / "agy-review.md"
            path.parent.mkdir(parents=True, exist_ok=True)
            text = "Review follows\n```json\n" + json.dumps(payload) + "\n```\n"
            path.write_text(text, encoding="utf-8")
            return {"ok": True, "returncode": 0, "review_path": str(path), "output_tail": text}

        with patch("hflow.retro.run_retro_agent", side_effect=fake_agent):
            result = ev.run_explicit_review(ledger, run_id="r1", repo_path="/repo", use_llm=True)
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result["findings"][0]["id"], "f1")

    def test_magicmock_db_path_does_not_write_cwd_artifacts(self):
        ledger = MagicMock()
        home = ev.evolve_home_for_ledger(ledger)
        self.assertEqual(home, Path(os.environ["HFLOW_HOME"]).resolve())
        self.assertFalse((Path.cwd() / "MagicMock").exists())

    def test_evolve_apply_failure_is_not_marked_applied(self):
        ledger = FakeLedger(home=self.home)
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {"prp-apply": {"id": "prp-apply", "kind": "evolve_apply", "status": "pending"}},
        }), encoding="utf-8")
        with patch("hflow.selftest.apply_local_evolution", return_value={"ok": False, "error": "blocked"}):
            result = ev.approve_proposal(ledger, "prp-apply", home=self.home)
        self.assertFalse(result.get("ok"))
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-apply"]["status"], "pending")

    def test_config_and_code_fix_return_manual_command_without_executing(self):
        ledger = FakeLedger(home=self.home)
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-fix": {
                    "id": "prp-fix", "kind": "code_fix", "command": "hflow retro --fix", "status": "pending",
                }
            },
        }), encoding="utf-8")
        ran = []
        def fake_cmd(argv, **kwargs):
            ran.append(argv)
            return type("R", (), {"returncode": 0, "stdout": "ok", "stderr": ""})()
        result = ev.approve_proposal(ledger, "prp-fix", home=self.home, run_cmd=fake_cmd)
        self.assertTrue(result.get("ok"), result)
        self.assertFalse(result.get("executed"))
        self.assertTrue(result.get("manual_required"))
        self.assertEqual(result.get("command"), "hflow retro --fix")
        self.assertEqual(ran, [])
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-fix"]["status"], "pending")


class EvolutionLoopRound2Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        env = patch.dict(os.environ, {
            "HFLOW_HOME": str(self.home),
            "HFLOW_LEDGER_DB": str(self.home / "ledger.db"),
        })
        env.start()
        self.addCleanup(env.stop)

    def _ledger(self):
        return Ledger(db_path=self.home / "ledger.db")

    def _seed_run(self, ledger, run_id, *, status="completed", formation="solo", repo=None, batch_id=""):
        repo = repo or str(self.home / "repo")
        Path(repo).mkdir(parents=True, exist_ok=True)
        ledger.create_run(
            ExecutionSpec("task", "project", repo, "title", "desc"),
            run_id=run_id,
            resolved_mode=formation,
        )
        ledger.update_run_status(run_id, status)
        ledger.append_event(run_id, "retry", "test", payload={"duration_secs": 1.5})
        if batch_id:
            run = ledger.get_run(run_id)
            summary = dict(run.get("summary") or {})
            summary["batch_id"] = batch_id
            ledger.update_run_status(run_id, status, summary=summary)
        return run_id

    def test_empty_quote_is_rejected(self):
        packet = {"evidence": [{"id": "e1", "excerpt": "A quoted line"}]}
        raw = json.dumps({
            "schema": "evo.review/1",
            "findings": [{
                "id": "empty", "kind": "x",
                "evidence": [{"id": "e1", "quote": ""}],
                "counter_evidence": ["x"],
            }],
        })
        result = ev.parse_and_validate_review_json(raw, packet)
        self.assertEqual(result["findings"], [])

    def test_malformed_retry_duration_does_not_abort_review(self):
        now = time.time()
        rows = {
            "runs": [
                {"run_id": "r1", "status": "completed", "formation": "solo", "repo_path": "/repo", "updated_at": now},
            ],
            "events": [{"type": "retry", "run_id": "r1", "duration_secs": "not-a-number"}],
        }
        report = ev.analyze_run_evolution(FakeLedger(rows=rows, home=self.home), run_id="r1", repo_path="/repo")
        self.assertEqual(report["metrics"]["wasted_retries"], 1)
        self.assertEqual(report["metrics"]["wasted_retry_secs"], 0.0)

    def test_batch_id_excludes_unrelated_runs(self):
        now = time.time()
        rows = {
            "runs": [
                {"run_id": "b1-a", "status": "failed", "formation": "solo", "repo_path": "/repo", "updated_at": now, "batch_id": "batch-1"},
                {"run_id": "b1-b", "status": "failed", "formation": "solo", "repo_path": "/repo", "updated_at": now, "summary": {"batch_id": "batch-1"}},
                {"run_id": "other", "status": "failed", "formation": "solo", "repo_path": "/repo", "updated_at": now, "batch_id": "batch-2"},
            ],
            "events": [
                {"type": "retry", "run_id": "b1-a"},
                {"type": "retry", "run_id": "other"},
            ],
        }
        report = ev.analyze_run_evolution(
            FakeLedger(rows=rows, home=self.home),
            batch_id="batch-1", repo_path="/repo", formation="v1_batch", terminal_status="failed",
        )
        self.assertEqual({item["run_id"] for item in report["runs"]}, {"b1-a", "b1-b"})

    def test_inbox_retry_after_failed_notification(self):
        ledger = self._ledger()
        for idx in range(3):
            self._seed_run(ledger, f"run-{idx}")
        calls = {"n": 0}

        def flaky_sender(*_args, **_kwargs):
            calls["n"] += 1
            return {"ok": calls["n"] > 1, "sent": calls["n"] > 1}

        first = ev.maybe_run_post_run_review(
            ledger, run_id="run-0", terminal_status="completed",
            env={"HFLOW_EVOLVE_NOTIFY": "inbox"}, send_inbox_fn=flaky_sender,
        )
        self.assertTrue(first.get("reviewed"))
        self.assertFalse(first.get("notified"))
        queue_path = self.home / "evolve" / "queue.json"
        stored = json.loads(queue_path.read_text(encoding="utf-8"))
        stored["notifications"]["retry_after"] = 0
        queue_path.write_text(json.dumps(stored), encoding="utf-8")
        second = ev.maybe_run_post_run_review(
            ledger, run_id="run-0", terminal_status="completed",
            env={"HFLOW_EVOLVE_NOTIFY": "inbox"}, send_inbox_fn=flaky_sender,
        )
        self.assertTrue(second.get("deduped"))
        self.assertTrue(second.get("notified"), second)
        self.assertEqual(calls["n"], 2)

    def test_concurrent_approve_runs_side_effect_once(self):
        ledger = self._ledger()
        catalog = self.home / "model-catalog.json"
        catalog.write_text('{"models":["old"]}\n', encoding="utf-8")
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True, exist_ok=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-race": {"id": "prp-race", "kind": "evolve_apply", "status": "pending"}
            },
        }), encoding="utf-8")
        started = threading.Barrier(2)
        ran = []

        def slow_apply(*_args, **_kwargs):
            ran.append(1)
            time.sleep(0.15)
            return {"ok": True}

        results = []

        def worker():
            started.wait()
            results.append(ev.approve_proposal(ledger, "prp-race", home=self.home))

        with patch("hflow.selftest.apply_local_evolution", side_effect=slow_apply):
            threads = [threading.Thread(target=worker) for _ in range(2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        oks = [item for item in results if item.get("ok")]
        self.assertEqual(len(oks), 1, results)
        self.assertEqual(len(ran), 1, ran)

    def test_missing_backup_is_not_successful_undo(self):
        ledger = FakeLedger(home=self.home)
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-rule": {
                    "id": "prp-rule", "kind": "rule", "pack": "demo",
                    "rule": {"id": "demo", "enabled": True}, "status": "pending",
                }
            },
        }), encoding="utf-8")
        approved = ev.approve_proposal(ledger, "prp-rule", home=self.home)
        self.assertTrue(approved.get("ok"), approved)
        stored = json.loads(queue.read_text(encoding="utf-8"))
        op_id = stored["proposals"]["prp-rule"]["backup_op_id"]
        backup_root = self.home / "evolve" / "backups" / op_id
        for child in (backup_root / "files").glob("*") if (backup_root / "files").exists() else []:
            child.unlink()
        (backup_root / "meta.json").write_text(json.dumps({
            "op_id": op_id,
            "files": [{"source": str(self.home / "rules" / "demo" / "rule.json"), "backup": str(backup_root / "files" / "0"), "sha256": "abc", "existed": True, "applied_sha256": "def"}],
        }), encoding="utf-8")
        undone = ev.undo_proposal(ledger, "prp-rule", home=self.home)
        self.assertFalse(undone.get("ok"), undone)
        self.assertEqual(undone.get("error"), "backup_missing")

    def test_config_fix_is_manual_and_does_not_execute_commands(self):
        ledger = FakeLedger(home=self.home)
        target = self.home / "cfg.json"
        target.write_text("old\n", encoding="utf-8")
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {
                "prp-fix": {
                    "id": "prp-fix", "kind": "config_fix", "status": "pending",
                    "command": "hflow models unpin stale", "paths": [str(target)],
                }
            },
        }), encoding="utf-8")

        def fail_if_called(argv, **kwargs):
            raise AssertionError("config_fix command must never execute")

        approved = ev.approve_proposal(ledger, "prp-fix", home=self.home, run_cmd=fail_if_called)
        self.assertTrue(approved.get("ok"), approved)
        self.assertFalse(approved.get("executed"))
        self.assertTrue(approved.get("manual_required"))
        self.assertEqual(target.read_text(encoding="utf-8"), "old\n")

    def test_evolve_apply_undo_restores_catalog(self):
        ledger = self._ledger()
        catalog = self.home / "model-catalog.json"
        catalog.write_text('{"models":["old"]}\n', encoding="utf-8")
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True, exist_ok=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "proposals": {"prp-apply": {"id": "prp-apply", "kind": "evolve_apply", "status": "pending"}},
        }), encoding="utf-8")

        def fake_apply(*_args, **_kwargs):
            catalog.write_text('{"models":["new"]}\n', encoding="utf-8")
            return {"ok": True}

        with patch("hflow.selftest.apply_local_evolution", side_effect=fake_apply):
            approved = ev.approve_proposal(ledger, "prp-apply", home=self.home)
        self.assertTrue(approved.get("ok"), approved)
        self.assertIn("new", catalog.read_text(encoding="utf-8"))
        undone = ev.undo_proposal(ledger, "prp-apply", home=self.home)
        self.assertTrue(undone.get("ok"), undone)
        self.assertIn("old", catalog.read_text(encoding="utf-8"))

    def test_outcome_evaluation_uses_pre_apply_baseline_and_undoes_revert(self):
        ledger = self._ledger()
        for idx in range(4):
            self._seed_run(ledger, f"pre-{idx}", status="completed")
        time.sleep(1.1)
        applied_at = time.time()
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True, exist_ok=True)
        queue.write_text(json.dumps({
            "schema_version": 1,
            "lessons": {"L-1": {"id": "L-1", "text": "keep tests green", "active": True}},
            "proposals": {
                "prp-lesson": {
                    "id": "prp-lesson", "kind": "lesson", "status": "applied",
                    "lesson_id": "L-1", "applied_at": applied_at, "summary": "keep tests green",
                }
            },
        }), encoding="utf-8")
        time.sleep(1.1)
        for idx in range(6):
            self._seed_run(ledger, f"post-{idx}", status="failed")
        results = ev.evaluate_applied_outcomes(ledger, home=self.home)
        self.assertTrue(results)
        self.assertEqual(results[0]["proposal_id"], "prp-lesson")
        self.assertGreater(results[0]["baseline_rate"], results[0]["success_rate"])
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-lesson"]["status"], "reverted")
        self.assertFalse(stored["lessons"]["L-1"]["active"])
        listed = ev.list_proposals(ledger, include_all=True, home=self.home)
        self.assertTrue(any(item.get("id") == "prp-lesson" for item in listed["proposals"]))

    def test_llm_review_requires_successful_agent(self):
        ledger = FakeLedger(home=self.home)
        report = ev.analyze_run_evolution(ledger, run_id="r1", repo_path="/repo")
        evidence = report["evidence_packet"]["evidence"][0]
        payload = {
            "schema": "evo.review/1",
            "findings": [{
                "id": "f1", "kind": "wasted_retry",
                "evidence": [{"id": evidence["id"], "quote": evidence["excerpt"][:12] or evidence["excerpt"]}],
                "counter_evidence": ["none"],
            }],
        }

        def failed_agent(_ledger, _report, bundle, **kwargs):
            path = Path(bundle["retro_dir"]) / "agy-review.md"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(payload), encoding="utf-8")
            return {"ok": False, "returncode": 2, "review_path": str(path), "review": json.dumps(payload)}

        with patch("hflow.retro.run_retro_agent", side_effect=failed_agent):
            result = ev.run_explicit_review(ledger, run_id="r1", repo_path="/repo", use_llm=True)
        self.assertFalse(result.get("ok"), result)
        self.assertNotEqual(result.get("findings", [{}])[0].get("id") if result.get("findings") else None, "f1")

    def test_llm_review_uses_unique_packet_dirs(self):
        ledger = FakeLedger(home=self.home)
        dirs = []

        def fake_agent(_ledger, _report, bundle, **kwargs):
            dirs.append(bundle["retro_dir"])
            path = Path(bundle["retro_dir"]) / "agy-review.md"
            path.write_text('{"schema":"evo.review/1","findings":[]}', encoding="utf-8")
            return {"ok": True, "returncode": 0, "review_path": str(path), "review": path.read_text(encoding="utf-8")}

        with patch("hflow.retro.run_retro_agent", side_effect=fake_agent):
            first = ev.run_explicit_review(ledger, run_id="r1", repo_path="/repo", use_llm=True)
            second = ev.run_explicit_review(ledger, run_id="r1", repo_path="/repo", use_llm=True)
        self.assertTrue(first.get("ok"), first)
        self.assertTrue(second.get("ok"), second)
        self.assertEqual(len(set(dirs)), 2)


class EvolutionLoopRound3Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        env = patch.dict(os.environ, {
            "HFLOW_HOME": str(self.home),
            "HFLOW_LEDGER_DB": str(self.home / "ledger.db"),
        })
        env.start()
        self.addCleanup(env.stop)

    def _ledger(self):
        return Ledger(db_path=self.home / "ledger.db")

    def _write_queue(self, proposals):
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True, exist_ok=True)
        queue.write_text(json.dumps({"schema_version": 1, "proposals": proposals}), encoding="utf-8")
        return queue

    def _seed_run(self, ledger, run_id, *, status="completed", formation="solo", repo=None):
        repo = repo or str(self.home / "repo")
        Path(repo).mkdir(parents=True, exist_ok=True)
        ledger.create_run(
            ExecutionSpec("task", "project", repo, "title", "desc"),
            run_id=run_id,
            resolved_mode=formation,
        )
        ledger.update_run_status(run_id, status)
        return run_id

    def test_fix_proposals_never_execute_commands_even_with_escape_paths(self):
        ledger = FakeLedger(home=self.home)
        outside = Path(self.tmp.name).parent / f"evolve-fix-escape-{os.getpid()}.txt"
        outside.write_text("secret\n", encoding="utf-8")
        self.addCleanup(lambda: outside.exists() and outside.unlink())
        queue = self._write_queue({
            "prp-abs": {
                "id": "prp-abs", "kind": "config_fix", "status": "pending",
                "command": f"touch {outside}", "paths": [str(outside)],
            },
            "prp-dotdot": {
                "id": "prp-dotdot", "kind": "code_fix", "status": "pending",
                "command": "rm -rf /", "paths": ["../escape.txt"],
            },
        })
        for pid in ("prp-abs", "prp-dotdot"):
            res = ev.approve_proposal(ledger, pid, home=self.home)
            self.assertTrue(res.get("ok"), res)
            self.assertFalse(res.get("executed"))
            self.assertTrue(res.get("manual_required"))
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-abs"]["status"], "pending")
        self.assertEqual(stored["proposals"]["prp-dotdot"]["status"], "pending")
        self.assertEqual(outside.read_text(encoding="utf-8"), "secret\n")

    def test_corrupt_queue_is_preserved_not_overwritten(self):
        ledger = FakeLedger(home=self.home)
        queue = self.home / "evolve" / "queue.json"
        queue.parent.mkdir(parents=True, exist_ok=True)
        queue.write_text("{corrupt json", encoding="utf-8")
        with self.assertRaises(ValueError):
            ev.list_proposals(ledger, home=self.home)
        self.assertEqual(queue.read_text(encoding="utf-8"), "{corrupt json")

    def test_truthy_env_vars_suppress_review_and_empty_status_fails_closed(self):
        for key in ("HFLOW_WORKER", "HFLOW_REVIEW_WORKER", "HFLOW_SELFTEST"):
            suppressed, _ = ev.should_suppress_post_run_review(env={key: "true"})
            self.assertTrue(suppressed, key)
        self.assertEqual(
            ev.format_briefing_lessons(
                repo_path=str(self.home),
                home=self.home,
                env={"HFLOW_REVIEW_WORKER": "yes"},
            ),
            [],
        )
        ledger = self._ledger()
        res = ev.maybe_run_post_run_review(ledger, run_id="run-empty", env={})
        self.assertFalse(res.get("reviewed"))
        self.assertTrue(res.get("skipped"))

    def test_recovery_failure_marks_recovery_failed_not_pending(self):
        ledger = FakeLedger(home=self.home)
        op_id = "op-bad"
        backup_dir = self.home / "evolve" / "backups" / op_id
        (backup_dir / "files").mkdir(parents=True, exist_ok=True)
        (backup_dir / "meta.json").write_text(json.dumps({
            "op_id": op_id,
            "files": [{"source": str(self.home / "model-catalog.json"), "backup": str(backup_dir / "files" / "0"), "sha256": "deadbeef", "existed": True}],
        }), encoding="utf-8")
        self._write_queue({
            "prp-rec": {
                "id": "prp-rec", "kind": "evolve_apply", "status": "applying",
                "apply_op_id": op_id, "applying_at": time.time() - ev.DEFAULT_APPLY_CLAIM_SECS - 10,
            }
        })
        ev.recover_stale_applications(self.home)
        stored = json.loads((self.home / "evolve" / "queue.json").read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-rec"]["status"], "recovery_failed")
        self.assertIn("backup_missing", stored["proposals"]["prp-rec"]["recovery_error"])

    def test_undo_verifies_backup_sha256_integrity(self):
        ledger = self._ledger()
        catalog = self.home / "model-catalog.json"
        catalog.write_text('{"models":["old"]}\n', encoding="utf-8")
        queue = self._write_queue({
            "prp-sha": {"id": "prp-sha", "kind": "evolve_apply", "status": "pending"}
        })
        with patch("hflow.selftest.apply_local_evolution", return_value={"ok": True}):
            approved = ev.approve_proposal(ledger, "prp-sha", home=self.home)
        self.assertTrue(approved.get("ok"), approved)
        op_id = json.loads(queue.read_text(encoding="utf-8"))["proposals"]["prp-sha"]["backup_op_id"]
        backup_file = self.home / "evolve" / "backups" / op_id / "files" / "0"
        backup_file.write_text('{"models":["tampered"]}\n', encoding="utf-8")
        undone = ev.undo_proposal(ledger, "prp-sha", home=self.home)
        self.assertFalse(undone.get("ok"), undone)
        self.assertEqual(undone.get("error"), "backup_integrity_failed")
        self.assertIn("old", catalog.read_text(encoding="utf-8"))

    def test_sqlite_backup_excludes_wal_and_shm_sidecars(self):
        ledger = self._ledger()
        db_path = Path(ledger.db_path)
        files = ev._evolve_apply_backup_files(ledger, self.home)
        self.assertIn(db_path, files)
        self.assertFalse(any(str(p).endswith(("-wal", "-shm")) for p in files))

    def test_fixture_backup_happens_before_export_and_undo_deletes_new_file(self):
        ledger = self._ledger()
        self._seed_run(ledger, "run-fix", status="failed")
        incident = selftest.record_incident(
            ledger, text="Error: unknown option '--fixture-undo'", runner_id="grok",
            binary="grok", run_id="run-fix",
        )
        self.assertIsNotNone(incident)
        self._write_queue({
            "prp-fixture": {
                "id": "prp-fixture", "kind": "fixture", "status": "pending",
                "incident_id": incident["incident_id"],
            }
        })
        approved = ev.approve_proposal(ledger, "prp-fixture", home=self.home)
        self.assertTrue(approved.get("ok"), approved)
        dest = Path(approved["path"])
        self.assertTrue(dest.exists())
        stored = json.loads((self.home / "evolve" / "queue.json").read_text(encoding="utf-8"))
        op_id = stored["proposals"]["prp-fixture"]["backup_op_id"]
        meta = json.loads((self.home / "evolve" / "backups" / op_id / "meta.json").read_text(encoding="utf-8"))
        self.assertEqual(meta["files"][0]["existed"], False)
        undone = ev.undo_proposal(ledger, "prp-fixture", home=self.home)
        self.assertTrue(undone.get("ok"), undone)
        self.assertFalse(dest.exists())

    def test_outcome_evaluation_filters_scope_formation_and_non_terminal(self):
        ledger = self._ledger()
        repo_a = str(self.home / "repo-a")
        repo_b = str(self.home / "repo-b")
        for idx in range(4):
            self._seed_run(ledger, f"pre-{idx}", status="completed", repo=repo_a, formation="solo")
        time.sleep(1.1)
        applied_at = time.time()
        self._write_queue({
            "prp-scoped": {
                "id": "prp-scoped", "kind": "lesson", "status": "applied",
                "lesson_id": "L-scope", "applied_at": applied_at,
                "scope": repo_a, "formation": "solo", "summary": "keep scoped",
            }
        })
        queue = self.home / "evolve" / "queue.json"
        stored = json.loads(queue.read_text(encoding="utf-8"))
        stored["lessons"] = {"L-scope": {"id": "L-scope", "text": "keep scoped", "active": True}}
        queue.write_text(json.dumps(stored), encoding="utf-8")
        time.sleep(1.1)
        for idx in range(6):
            self._seed_run(ledger, f"other-{idx}", status="failed", repo=repo_b, formation="solo")
            self._seed_run(ledger, f"pair-{idx}", status="failed", repo=repo_a, formation="pair")
            self._seed_run(ledger, f"live-{idx}", status="running", repo=repo_a, formation="solo")
        results = ev.evaluate_applied_outcomes(ledger, home=self.home)
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-scoped"]["status"], "applied")
        self.assertTrue(stored["lessons"]["L-scope"]["active"])
        self.assertFalse(any(item.get("state") == "reverted" for item in results))

    def test_undo_preflight_does_not_partially_restore(self):
        ledger = self._ledger()
        catalog = self.home / "model-catalog.json"
        caps = self.home / "adapt" / "caps.json"
        caps.parent.mkdir(parents=True, exist_ok=True)
        catalog.write_text("old-one\n", encoding="utf-8")
        caps.write_text("old-two\n", encoding="utf-8")
        self._write_queue({
            "prp-multi": {
                "id": "prp-multi", "kind": "evolve_apply", "status": "pending",
            }
        })

        def mutate(*_args, **_kwargs):
            catalog.write_text("new-one\n", encoding="utf-8")
            caps.write_text("new-two\n", encoding="utf-8")
            return {"ok": True}

        with patch("hflow.selftest.apply_local_evolution", side_effect=mutate):
            approved = ev.approve_proposal(ledger, "prp-multi", home=self.home)
        self.assertTrue(approved.get("ok"), approved)
        stored = json.loads((self.home / "evolve" / "queue.json").read_text(encoding="utf-8"))
        op_id = stored["proposals"]["prp-multi"]["backup_op_id"]
        backup_file = self.home / "evolve" / "backups" / op_id / "files" / "1"
        backup_file.unlink()
        undone = ev.undo_proposal(ledger, "prp-multi", home=self.home)
        self.assertFalse(undone.get("ok"), undone)
        self.assertEqual(undone.get("error"), "backup_missing")
        self.assertEqual(catalog.read_text(encoding="utf-8"), "new-one\n")
        self.assertEqual(caps.read_text(encoding="utf-8"), "new-two\n")
        stored = json.loads((self.home / "evolve" / "queue.json").read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-multi"]["status"], "applied")

    def test_stale_applying_claim_is_recovered(self):
        ledger = FakeLedger(home=self.home)
        self._write_queue({
            "prp-stale": {
                "id": "prp-stale", "kind": "lesson", "status": "applying",
                "summary": "recover me", "apply_op_id": "op-stale",
                "applying_at": time.time() - ev.DEFAULT_APPLY_CLAIM_SECS - 5,
            }
        })
        listed = ev.list_proposals(ledger, include_all=True, home=self.home)
        target = next(item for item in listed["proposals"] if item["id"] == "prp-stale")
        self.assertEqual(target["status"], "pending")
        approved = ev.approve_proposal(ledger, "prp-stale", home=self.home)
        self.assertTrue(approved.get("ok"), approved)

    def test_snooze_and_dismiss_reject_applied_or_reverted(self):
        ledger = FakeLedger(home=self.home)
        queue = self._write_queue({
            "prp-applied": {
                "id": "prp-applied", "kind": "lesson", "status": "applied",
                "summary": "already applied", "lesson_id": "L-applied",
            },
            "prp-reverted": {
                "id": "prp-reverted", "kind": "lesson", "status": "reverted",
                "summary": "already reverted",
            },
        })
        snoozed = ev.snooze_proposal(ledger, "prp-applied", home=self.home)
        self.assertFalse(snoozed.get("ok"), snoozed)
        self.assertEqual(snoozed.get("error"), "proposal_not_pending")
        dismissed = ev.dismiss_proposal(ledger, "prp-reverted", home=self.home)
        self.assertFalse(dismissed.get("ok"), dismissed)
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertEqual(stored["proposals"]["prp-applied"]["status"], "applied")
        self.assertEqual(stored["proposals"]["prp-reverted"]["status"], "reverted")

    def test_active_backup_ids_and_mark_pruned_use_queue_after_dir_deletion(self):
        queue = self._write_queue({
            "prp-active": {"id": "prp-active", "kind": "rule", "status": "applied", "backup_op_id": "op-keep"},
            "prp-done": {"id": "prp-done", "kind": "rule", "status": "reverted", "backup_op_id": "op-drop"},
        })
        self.assertEqual(ev.active_backup_op_ids(self.home), {"op-keep"})
        self.assertTrue(ev.mark_backup_pruned(self.home, "op-drop"))
        stored = json.loads(queue.read_text(encoding="utf-8"))
        self.assertTrue(stored["backups"]["op-drop"]["pruned"])
        self.assertTrue(stored["proposals"]["prp-done"]["undo_unavailable"])

    def test_symlink_under_accepts_unresolved_alias_root_and_inspect_missing_ok_false(self):
        alias_root = self.home / "real-root"
        (alias_root / "sub").mkdir(parents=True, exist_ok=True)
        link_root = self.home / "alias-root"
        link_root.symlink_to(alias_root)
        target = link_root / "sub" / "file.txt"
        self.assertFalse(ev._symlink_under(target, alias_root.resolve()))
        inner_link = alias_root / "sub" / "escape"
        inner_link.symlink_to(alias_root / "other")
        self.assertTrue(ev._symlink_under(inner_link, alias_root.resolve()))
        missing = ev.inspect_proposal(FakeLedger(home=self.home), "prp-missing", home=self.home)
        self.assertFalse(missing["ok"])
        self.assertFalse(missing["found"])

    def _write_model_catalog(self, clis: dict) -> Path:
        path = self.home / "model-catalog.json"
        path.write_text(json.dumps({
            "schema_version": 2,
            "updated_at": "2026-12-23T00:00:00Z",
            "ttl_secs": 21600,
            "clis": clis,
        }), encoding="utf-8")
        return path

    def test_stale_pin_validates_against_model_catalog_without_false_positives(self):
        ledger = self._ledger()
        repo_path = str(self.home / "repo")
        self._seed_run(ledger, "run-ok", repo=repo_path)
        cfg = {
            "model_stack": {
                "pins": {"codex": "gpt-6.2-sol", "claude": "glm-5.1"},
                "disabled_slots": [],
            }
        }
        (self.home / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
        # Without model-catalog.json (and no inline catalog), valid string pins must not false-positive.
        no_cat = ev.analyze_run_evolution(ledger, run_id="run-ok", repo_path=repo_path)
        self.assertEqual(no_cat["metrics"]["stale_pins"], 0)
        self.assertFalse(any(s.get("signal") == "stale_pin" for s in no_cat["signals"]))

        # With real model-catalog.json containing both pinned models, still zero stale pins.
        self._write_model_catalog({
            "codex": {
                "binary": "codex", "ok": True,
                "models": [{"cli": "codex", "model_id": "gpt-6.2-sol", "family": "openai"}],
            },
            "claude": {
                "binary": "claude", "ok": True,
                "models": [{"cli": "claude", "model_id": "glm-5.1", "family": "glm"}],
            },
        })
        with_cat = ev.analyze_run_evolution(ledger, run_id="run-ok", repo_path=repo_path)
        self.assertEqual(with_cat["metrics"]["stale_pins"], 0)
        self.assertFalse(any(s.get("signal") == "stale_pin" for s in with_cat["signals"]))

    def test_stale_pin_reports_specific_slot_as_global_config_fix_and_skips_disabled(self):
        ledger = self._ledger()
        repo_a = str(self.home / "repo-a")
        repo_b = str(self.home / "repo-b")
        self._seed_run(ledger, "run-a", repo=repo_a)
        self._seed_run(ledger, "run-b", repo=repo_b)
        cfg = {
            "model_stack": {
                "pins": {
                    "codex": "gpt-6.2-sol",
                    "claude": "glm-5.4-cp[1M]",
                    "agy-opus": "missing-disabled-model",
                },
                "disabled_slots": ["agy-opus"],
            }
        }
        (self.home / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
        self._write_model_catalog({
            "codex": {
                "binary": "codex", "ok": True,
                "models": [{"cli": "codex", "model_id": "gpt-6.2-sol", "family": "openai"}],
            },
            "claude": {
                "binary": "claude", "ok": True,
                "models": [{"cli": "claude", "model_id": "glm-5.1", "family": "glm"}],
            },
            "agy": {
                "binary": "agy", "ok": True,
                "models": [{"cli": "agy", "model_id": "gemini-4-neon-xhigh", "family": "gemini"}],
            },
        })
        res_a = ev.maybe_run_post_run_review(
            ledger, run_id="run-a", repo_path=repo_a, terminal_status="completed",
            env={"HFLOW_EVOLVE_NOTIFY": "off"},
        )
        # Running another repo with the same global stale pin must not create a duplicate proposal.
        ev.maybe_run_post_run_review(
            ledger, run_id="run-b", repo_path=repo_b, terminal_status="completed",
            env={"HFLOW_EVOLVE_NOTIFY": "off"},
        )
        pending = ev.list_proposals(ledger, home=self.home)["proposals"]
        stale_props = [p for p in pending if p.get("signal") == "stale_pin"]
        self.assertEqual(len(stale_props), 1, res_a)
        prop = stale_props[0]
        self.assertEqual(prop["kind"], "config_fix")
        self.assertEqual(prop["scope"], "")
        self.assertEqual(prop["key"], "stale_pin:claude=glm-5.4-cp[1M]")
        self.assertEqual(prop["command"], "hflow models unpin claude")
        self.assertIn("claude=glm-5.4-cp[1M]", prop["summary"])
        self.assertNotIn("codex", prop["summary"])
        self.assertNotIn("agy-opus", prop["summary"])

        # Applying config_fix returns the copyable command without executing or polluting lessons.
        applied = ev.approve_proposal(ledger, prop["id"], home=self.home)
        self.assertTrue(applied.get("ok"), applied)
        self.assertTrue(applied.get("manual_required"))
        self.assertFalse(applied.get("executed"))
        self.assertEqual(applied.get("command"), "hflow models unpin claude")
        self.assertEqual(ev.format_briefing_lessons(repo_path=repo_a, home=self.home), [])

        # Dismissing claude's stale pin does not suppress a newly introduced stale pin on codex.
        ev.dismiss_proposal(ledger, prop["id"], home=self.home)
        cfg["model_stack"]["pins"]["codex"] = "gpt-retired-model"
        (self.home / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
        self._seed_run(ledger, "run-c", repo=repo_a)
        ev.maybe_run_post_run_review(
            ledger, run_id="run-c", repo_path=repo_a, terminal_status="completed",
            env={"HFLOW_EVOLVE_NOTIFY": "off"},
        )
        after = [p for p in ev.list_proposals(ledger, home=self.home)["proposals"] if p.get("signal") == "stale_pin"]
        self.assertEqual(len(after), 1)
        self.assertEqual(after[0]["key"], "stale_pin:codex=gpt-retired-model")
        self.assertIn("codex=gpt-retired-model", after[0]["summary"])
        self.assertNotIn("claude", after[0]["summary"])
        self.assertEqual(after[0]["command"], "hflow models unpin codex")

    def test_stale_pin_legacy_inline_catalog_and_dict_formats(self):
        ledger = self._ledger()
        repo_path = str(self.home / "repo")
        self._seed_run(ledger, "run-legacy", repo=repo_path)
        (self.home / "config.json").write_text(json.dumps({
            "model_stack": {
                "pins": {
                    "codex": "present-model",
                    "claude": "missing-model",
                    "grok": {"model": "old-grok", "stale": True},
                },
                "catalog": {"present-model": {"ok": True}},
            }
        }), encoding="utf-8")
        report = ev.analyze_run_evolution(ledger, run_id="run-legacy", repo_path=repo_path)
        self.assertEqual(report["metrics"]["stale_pins"], 2)
        slots = {d["slot"] for d in report["metrics"]["stale_pin_details"]}
        self.assertEqual(slots, {"claude", "grok"})


if __name__ == "__main__":
    unittest.main()
