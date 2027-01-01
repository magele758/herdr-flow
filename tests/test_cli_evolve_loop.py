"""CLI wiring tests for evolve-loop subcommands, retro hints, and post-run hooks."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import fields
from io import StringIO
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from hflow import cli, prune, selftest
from hflow.contracts import (
    CloseoutResult,
    DeliveryResult,
    ExecutionSpec,
    EXIT_FAILED,
    EXIT_INVALID_INPUT,
    EXIT_OK,
)
from hflow.ledger import Ledger


class CliEvolveLoopTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.workspace = self.root / "repo"
        self.workspace.mkdir()
        env = patch.dict(os.environ, {
            "HFLOW_LEDGER_DB": str(self.root / "ledger.db"),
            "HFLOW_HOME": str(self.root / "hflow-home"),
            "HFLOW_SOUND": "0",
        })
        env.start()
        self.addCleanup(env.stop)
        for key in tuple(os.environ):
            if key.startswith("HFLOW_") and key not in {"HFLOW_LEDGER_DB", "HFLOW_HOME", "HFLOW_SOUND"}:
                del os.environ[key]
        self.ledger = Ledger()

    def call(self, *args):
        stdout, stderr = StringIO(), StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = cli.main(list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def invoke(self, *args, status=EXIT_OK):
        code, out, err = self.call(*args, "--json")
        self.assertEqual(code, status, err or out)
        return json.loads(out) if out else None

    def _proposal_bundle(self, **overrides):
        data = {
            "proposals": [{
                "proposal_id": "prp-1",
                "status": "pending",
                "summary": "pin grok runner",
            }],
            "lessons": ["keep verify green"],
            "reviews_summary": {"pending": 1, "applied": 0},
        }
        data.update(overrides)
        return data

    def test_status_appends_proposals_lessons_and_reviews_summary(self):
        bundle = self._proposal_bundle()
        with patch.object(cli.evolve_loop, "list_proposals", return_value=bundle) as listed, \
                patch.object(cli.evolve_loop, "render_proposals_terminal", return_value="Proposals (1):\n  prp-1 [pending] pin grok runner"):
            payload = self.invoke("evolve", "status")
            code, out, err = self.call("evolve", "status")
        self.assertEqual(payload["proposals"], bundle["proposals"])
        self.assertEqual(payload["lessons"], bundle["lessons"])
        self.assertEqual(payload["reviews_summary"], bundle["reviews_summary"])
        self.assertIn("open_count", payload)
        self.assertIn("incidents", payload)
        listed.assert_called()
        self.assertEqual(code, EXIT_OK, err)
        self.assertLess(out.find("Proposals (1):"), out.find("no open incidents") if "no open incidents" in out else out.find("Incidents"))

    def test_status_all_passes_include_all(self):
        with patch.object(cli.evolve_loop, "list_proposals", return_value=self._proposal_bundle()) as listed:
            self.invoke("evolve", "status", "--all")
        self.assertTrue(listed.call_args.kwargs.get("include_all"))

    def test_recommend_without_id_keeps_incident_recs_and_appends_proposals(self):
        inc = selftest.record_incident(
            self.ledger, text="Error: unknown option '--add-dir'", runner_id="grok", binary="grok",
        )
        self.assertIsNotNone(inc)
        bundle = self._proposal_bundle()
        with patch.object(cli.evolve_loop, "list_proposals", return_value=bundle), \
                patch.object(cli.evolve_loop, "inspect_proposal") as inspect:
            payload = self.invoke("evolve", "recommend")
        self.assertGreaterEqual(len(payload["recommendations"]), 1)
        self.assertEqual(payload["proposals"], bundle["proposals"])
        inspect.assert_not_called()

    def test_recommend_with_id_inspects_single_proposal(self):
        detail = {"proposal_id": "prp-1", "status": "pending", "summary": "pin grok runner"}
        with patch.object(cli.evolve_loop, "inspect_proposal", return_value=detail) as inspect, \
                patch.object(cli.evolve_loop, "list_proposals") as listed, \
                patch.object(selftest, "run_l3_audit") as audit:
            payload = self.invoke("evolve", "recommend", "--id", "prp-1")
        self.assertEqual(payload["proposal_id"], "prp-1")
        inspect.assert_called_once()
        self.assertEqual(inspect.call_args.args[1], "prp-1")
        listed.assert_not_called()
        audit.assert_not_called()

    def test_apply_without_id_keeps_global_local_evolution(self):
        fake = {
            "ok": True, "catalog_refreshed": True, "catalog_error": "",
            "resolved_incidents": 0, "remaining_open_incidents": 0,
            "cleared_runners": [], "l2_counts": {"PASS": 1, "WARN": 0, "FAIL": 0, "SKIP": 0},
        }
        with patch.object(selftest, "apply_local_evolution", return_value=fake) as applied, \
                patch.object(cli.evolve_loop, "approve_proposal") as approve:
            payload = self.invoke("evolve", "apply")
        self.assertTrue(payload["ok"])
        applied.assert_called_once()
        approve.assert_not_called()

    def test_apply_plan_without_id_does_not_mutate(self):
        with patch.object(selftest, "apply_local_evolution") as applied, \
                patch.object(cli.evolve_loop, "approve_proposal") as approve:
            payload = self.invoke("evolve", "apply", "--plan")
            dry = self.invoke("evolve", "apply", "--dry-run")
        self.assertTrue(payload["ok"])
        self.assertTrue(payload["plan"])
        self.assertFalse(payload.get("mutated", True))
        self.assertTrue(dry["plan"])
        applied.assert_not_called()
        approve.assert_not_called()

    def test_apply_with_id_dispatches_approve_proposal(self):
        result = {"ok": True, "proposal_id": "prp-1", "summary": "approved"}
        out_dir = str(self.root / "evolve-out")
        with patch.object(cli.evolve_loop, "approve_proposal", return_value=result) as approve, \
                patch.object(selftest, "apply_local_evolution") as applied:
            payload = self.invoke("evolve", "apply", "--id", "prp-1", "--plan", "--out", out_dir)
        self.assertEqual(payload["proposal_id"], "prp-1")
        applied.assert_not_called()
        approve.assert_called_once()
        self.assertEqual(approve.call_args.args[1], "prp-1")
        self.assertTrue(approve.call_args.kwargs["plan"])
        self.assertEqual(approve.call_args.kwargs["out_dir"], out_dir)

    def test_apply_dry_run_alias_sets_plan(self):
        with patch.object(cli.evolve_loop, "approve_proposal", return_value={"ok": True}) as approve:
            self.invoke("evolve", "apply", "--id", "prp-1", "--dry-run")
        self.assertTrue(approve.call_args.kwargs["plan"])

    def test_snooze_forwards_id_days_reason_and_plan(self):
        with patch.object(cli.evolve_loop, "snooze_proposal", return_value={"ok": True, "proposal_id": "prp-1"}) as snooze:
            payload = self.invoke(
                "evolve", "snooze", "--id", "prp-1", "--days", "3", "--reason", "later", "--plan",
            )
        self.assertEqual(payload["proposal_id"], "prp-1")
        self.assertEqual(snooze.call_args.args[1], "prp-1")
        self.assertEqual(snooze.call_args.kwargs["days"], 3)
        self.assertEqual(snooze.call_args.kwargs["reason"], "later")
        self.assertTrue(snooze.call_args.kwargs["plan"])

    def test_dismiss_prp_id_calls_dismiss_proposal(self):
        with patch.object(cli.evolve_loop, "dismiss_proposal", return_value={"ok": True, "proposal_id": "prp-9"}) as dismissed:
            payload = self.invoke("evolve", "dismiss", "--id", "prp-9", "--reason", "noise", "--dry-run")
        self.assertEqual(payload["proposal_id"], "prp-9")
        dismissed.assert_called_once()
        self.assertEqual(dismissed.call_args.args[1], "prp-9")
        self.assertEqual(dismissed.call_args.kwargs["reason"], "noise")
        self.assertTrue(dismissed.call_args.kwargs["plan"])

    def test_dismiss_incident_id_keeps_legacy_ignored_behavior(self):
        inc = selftest.record_incident(
            self.ledger, text="Error: unknown option '--foo'", runner_id="codex", binary="codex",
        )
        self.assertIsNotNone(inc)
        with patch.object(cli.evolve_loop, "dismiss_proposal") as dismissed:
            payload = self.invoke("evolve", "dismiss", "--id", inc["incident_id"])
        self.assertEqual(payload["status"], "ignored")
        dismissed.assert_not_called()
        code, _, _ = self.call("evolve", "dismiss", "--id", "inc-missing")
        self.assertEqual(code, EXIT_INVALID_INPUT)

    def test_undo_forwards_id_and_plan(self):
        with patch.object(cli.evolve_loop, "undo_proposal", return_value={"ok": True, "proposal_id": "prp-1"}) as undo:
            payload = self.invoke("evolve", "undo", "--id", "prp-1", "--plan")
        self.assertEqual(payload["proposal_id"], "prp-1")
        self.assertEqual(undo.call_args.args[1], "prp-1")
        self.assertTrue(undo.call_args.kwargs["plan"])

    def test_review_forwards_run_repo_llm_runner_and_plan(self):
        result = {"ok": True, "run_id": "run-1"}
        with patch.object(cli.evolve_loop, "run_explicit_review", return_value=result) as review:
            payload = self.invoke(
                "evolve", "review", "--run", "run-1", "--repo", str(self.workspace),
                "--llm", "--runner", "agy", "--dry-run",
            )
        self.assertEqual(payload["run_id"], "run-1")
        kwargs = review.call_args.kwargs
        self.assertEqual(kwargs["run_id"], "run-1")
        self.assertEqual(kwargs["repo_path"], str(self.workspace))
        self.assertTrue(kwargs["use_llm"])
        self.assertEqual(kwargs["runner"], "agy")
        self.assertTrue(kwargs["plan"])

    def test_retro_human_output_uses_retro_dir_and_pending_hint(self):
        report = {"runs": []}
        retro_dir = str(self.root / "retros" / "r1")
        bundle = {"retro_dir": retro_dir, "report_md": str(self.root / "report.md")}
        with patch.object(cli.retro, "collect_retro_report", return_value=report), \
                patch.object(cli.retro, "save_retro_bundle", return_value=bundle), \
                patch.object(cli.retro, "render_retro_terminal", return_value="RETRO BODY"), \
                patch.object(cli.evolve_loop, "format_pending_hint", return_value="2 pending proposals"):
            code, out, err = self.call("retro", "--no-live")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn(retro_dir, out)
        self.assertIn("2 pending proposals", out)
        self.assertNotIn(str(self.root / "report.md"), out.split("复盘包已保存：", 1)[-1].splitlines()[0])

    def test_run_hook_after_execute_and_skips_dry_run(self):
        summary = {
            "ok": True, "run_id": "run-hook", "formation": "solo", "mode": "solo",
            "status": "completed",
        }
        with patch.object(cli, "FormationOrchestrator") as formation, \
                patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}) as hook:
            formation.return_value.execute.return_value = summary
            payload = self.invoke("run", "--prompt", "ship it", "--repo", str(self.workspace), "--host", "local")
            self.assertEqual(payload["run_id"], "run-hook")
            hook.assert_called_once()
            kwargs = hook.call_args.kwargs
            self.assertEqual(kwargs["run_id"], "run-hook")
            self.assertEqual(Path(kwargs["repo_path"]).resolve(), self.workspace.resolve())
            self.assertEqual(kwargs["formation"], "solo")
            self.assertEqual(kwargs["terminal_status"], "completed")
            hook.reset_mock()
            formation.return_value.plan_preview.return_value = {"ok": True, "mode": "solo"}
            self.invoke("run", "--prompt", "ship it", "--repo", str(self.workspace), "--host", "local", "--dry-run")
            hook.assert_not_called()

    def test_run_hook_exception_preserves_exit_code_and_json_stdout(self):
        summary = {"ok": False, "run_id": "run-fail", "formation": "solo", "status": "failed"}
        with patch.object(cli, "FormationOrchestrator") as formation, \
                patch.object(cli.evolve_loop, "maybe_run_post_run_review", side_effect=RuntimeError("boom")):
            formation.return_value.execute.return_value = summary
            code, out, err = self.call(
                "run", "--prompt", "ship it", "--repo", str(self.workspace), "--host", "local", "--json",
            )
        self.assertEqual(code, EXIT_FAILED)
        payload = json.loads(out)
        self.assertEqual(payload["run_id"], "run-fail")
        self.assertNotIn("boom", out)

    def test_run_hook_stderr_only_keeps_json_stdout_pure(self):
        def noisy_hook(*_args, **kwargs):
            stderr_fn = kwargs.get("stderr_fn")
            if callable(stderr_fn):
                stderr_fn("evolve review note")
            return {"ok": True}

        summary = {"ok": True, "run_id": "run-json", "formation": "solo", "status": "completed"}
        with patch.object(cli, "FormationOrchestrator") as formation, \
                patch.object(cli.evolve_loop, "maybe_run_post_run_review", side_effect=noisy_hook):
            formation.return_value.execute.return_value = summary
            code, out, err = self.call(
                "run", "--prompt", "ship it", "--repo", str(self.workspace), "--host", "local", "--json",
            )
        self.assertEqual(code, EXIT_OK, err)
        payload = json.loads(out)
        self.assertEqual(payload["run_id"], "run-json")
        self.assertIn("evolve review note", err)
        self.assertNotIn("evolve review note", out)

    def test_closeout_apply_runs_hook_plan_does_not(self):
        self.ledger.create_run(
            ExecutionSpec("task-1", "project", str(self.workspace), "测试", "具体描述"),
            run_id="run-1",
            base_sha="abc123",
        )
        self.ledger.update_run_status("run-1", "awaiting_closeout", summary={
            "work_dir": str(self.workspace), "branch": "topic", "subject_sha": "abc123",
        })
        with patch.object(cli, "run_closeout", return_value=CloseoutResult(True, "manual", "plan_ready")) as closeout, \
                patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}) as hook:
            self.invoke("closeout", "--run", "run-1")
            hook.assert_not_called()
            closeout.return_value = CloseoutResult(True, "manual", "merged")
            self.invoke("closeout", "--run", "run-1", "--apply")
            hook.assert_called_once()
            kwargs = hook.call_args.kwargs
            self.assertEqual(kwargs["run_id"], "run-1")
            self.assertEqual(kwargs["closeout_status"], "merged")

    def test_deliver_hook_on_terminal_status_skips_plan_list_dismiss(self):
        delivered = DeliveryResult(
            delivery_id="dlv-1", run_id="run-1", status="delivered", ok=True,
            summary="landed", inbox_notified=True,
        )
        self.ledger.create_run(
            ExecutionSpec("task-1", "project", str(self.workspace), "测试", "具体描述"),
            run_id="run-1",
            base_sha="abc123",
        )
        with patch.object(cli.delivery, "deliver_run", return_value=delivered) as deliver_run, \
                patch.object(cli.evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}) as hook:
            self.invoke("deliver", "--run", "run-1", "--repo", str(self.workspace))
            hook.assert_called_once()
            kwargs = hook.call_args.kwargs
            self.assertEqual(kwargs["delivery_status"], "delivered")
            self.assertTrue(kwargs["delivery_inbox_sent"])
            self.assertEqual(self.ledger.get_run("run-1")["status"], "completed")
            hook.reset_mock()
            self.invoke("deliver", "--run", "run-1", "--repo", str(self.workspace), "--plan")
            hook.assert_not_called()
            self.invoke("deliver", "--list")
            hook.assert_not_called()
            deliver_run.assert_called()

        pending = DeliveryResult(delivery_id="dlv-2", run_id="run-1", status="pending", ok=True, summary="wait")
        with patch.object(cli.delivery, "deliver_run", return_value=pending), \
                patch.object(cli.evolve_loop, "maybe_run_post_run_review") as hook:
            self.invoke("deliver", "--run", "run-1", "--repo", str(self.workspace))
            hook.assert_not_called()

    def test_prune_accepts_retro_days_and_no_evolve(self):
        report = prune.PruneReport(True, True, [], 0, 0, [], [], "prune dry-run")
        with patch.object(cli.prune, "run_prune", return_value=report) as run:
            self.invoke("prune", "--retro-days", "12", "--no-evolve", "--no-tmp")
        policy = run.call_args.args[0]
        names = {item.name for item in fields(prune.PrunePolicy)}
        if "retro_max_age_days" in names:
            self.assertEqual(policy.retro_max_age_days, 12.0)
        if "include_evolve" in names:
            self.assertFalse(policy.include_evolve)
        self.assertEqual(self.call("prune", "--retro-days", "-1")[0], EXIT_INVALID_INPUT)

    def test_top_level_command_count_unchanged(self):
        parser = cli.build_parser()
        top_cmds = []
        for action in parser._subparsers._group_actions:
            top_cmds.extend(action.choices)
        self.assertEqual(len(top_cmds), 44)
        self.assertIn("evolve", top_cmds)
        self.assertIn("sound", top_cmds)
        self.assertIn("research", top_cmds)
        self.assertNotIn("snooze", top_cmds)

    def test_dismiss_incident_plan_does_not_mutate_and_human_outputs_are_truthful(self):
        inc = cli.selftest.record_incident(
            self.ledger,
            text="Error: unknown option '--plan-check'",
            runner_id="codex",
            binary="codex",
        )
        self.assertIsNotNone(inc)
        rc, out, _err = self.call("evolve", "dismiss", "--id", inc["incident_id"], "--plan")
        self.assertEqual(rc, EXIT_OK)
        self.assertIn("would mark incident", out)
        self.assertEqual(self.ledger.get_incident(inc["incident_id"])["status"], "open")

        with patch.object(
            cli.evolve_loop,
            "approve_proposal",
            return_value={
                "ok": True,
                "proposal_id": "prp-fix",
                "executed": False,
                "manual_required": True,
                "command": "hflow models unpin stale",
                "status": "pending",
            },
        ):
            rc_fix, out_fix, _ = self.call("evolve", "apply", "--id", "prp-fix")
        self.assertEqual(rc_fix, EXIT_OK)
        self.assertIn("hflow models unpin stale", out_fix)
        self.assertNotIn("Approved proposal", out_fix)

        with patch.object(cli.evolve_loop, "snooze_proposal", return_value={"ok": True}) as mock_snooze:
            rc_snz, _, _ = self.call("evolve", "snooze", "--id", "prp-snz", "--days", "0")
        self.assertEqual(rc_snz, EXIT_OK)
        self.assertEqual(mock_snooze.call_args.kwargs["days"], 0)

        with patch.object(cli.evolve_loop, "inspect_proposal", return_value={"ok": False, "found": False, "proposal": None}):
            rc_miss, _, _ = self.call("evolve", "recommend", "--id", "prp-missing")
        self.assertEqual(rc_miss, EXIT_FAILED)

        with patch.object(cli.evolve_loop, "undo_proposal", return_value={"ok": False, "error": "backup_missing"}):
            rc_undo, out_undo, _ = self.call("evolve", "undo", "--id", "prp-u")
        self.assertEqual(rc_undo, EXIT_FAILED)
        self.assertIn("Failed to undo", out_undo)
        self.assertNotIn("Undid proposal", out_undo)


if __name__ == "__main__":
    unittest.main()
