"""Focused contract tests for the post-run evolution loop."""
from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from hflow import evolve_loop as ev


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
        op = queue.parent / "backups" / "op-1"
        op.mkdir(parents=True)
        (op / "meta.json").write_text("{}", encoding="utf-8")
        self.assertIn("op-1", ev.active_backup_op_ids(self.home))
        self.assertTrue(ev.mark_backup_pruned(self.home, "op-1"))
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


if __name__ == "__main__":
    unittest.main()
