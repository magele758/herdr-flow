"""Post-QA UI verification pipeline, closeout gate, and rule-pack merge."""

import hashlib
import inspect
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

from hflow import formations, qa_closeout, repo_rules
from hflow.comms import EventComms
from hflow.contracts import (
    CloseoutPolicy, EventEmitter, ExecutionSpec, QaPolicy, UiVerifyGateResult, UiVerifyPolicy,
    VerifyResult,
)
from hflow.formations import FormationOrchestrator
from hflow.ui_verify import UiVerifyRunResult
from hflow.ledger import Ledger
from hflow.memory import SharedMemory
from hflow.qa_closeout import run_closeout, run_qa_loop
from hflow.resources import ResourceManager
from tests.test_formations import FakeExecutor, git


def _ui(status="not_run", **kwargs):
    data = {"status": status, "decision": status if status in ("pass", "fail", "not_run") else "fail"}
    data.update(kwargs)
    return UiVerifyRunResult(**data)


class FormationPipelineTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="test-hflow-ui-pipeline-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.home = self.root / "empty-home"
        self.home.mkdir()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        git(self.repo, "init", "-qb", "main")
        git(self.repo, "config", "user.name", "Formation test")
        git(self.repo, "config", "user.email", "test@example.com")
        (self.repo / "README").write_text("Base\n", encoding="utf-8")
        git(self.repo, "add", "README")
        git(self.repo, "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD")
        self.ledger = Ledger(self.root / "ledger.db")
        self.executor = FakeExecutor(self.root, self.ledger)
        self.stream = io.StringIO()
        self.env = patch.dict(os.environ, {"HFLOW_HOME": str(self.home)})
        self.env.start()
        self.addCleanup(self.env.stop)
        os.environ.pop("HFLOW_UI_VERIFY", None)
        os.environ.pop("HFLOW_UI_VERIFY_REVIEWER", None)

    def spec(self, mode="solo", **kwargs):
        return replace(ExecutionSpec(
            "feature", "test", str(self.repo), "Implement feature", "Working description.",
            formation=mode, verify_command="check",
            qa_policy=QaPolicy(skip_audit=True), target_branch="main",
        ), **kwargs)

    def orchestrator(self, spec, *, executor=None):
        emitter = EventEmitter(json_mode=True, stream=self.stream)
        comms = EventComms(self.ledger, emitter, hc_wakeup_fn=lambda *_: True)
        return FormationOrchestrator(
            spec, executor or self.executor, emitter, ledger=self.ledger, comms=comms,
            memory=SharedMemory(self.ledger, comms), resources=ResourceManager(self.ledger),
            no_viz=True,
        )

    def types(self, result):
        return [event.type for event in self.ledger.list_events(result["run_id"])]

    def test_hook_is_outside_the_qa_loop(self):
        qa_source = inspect.getsource(run_qa_loop)
        self.assertNotIn("ui_verify", qa_source)
        self.assertNotIn("run_ui_verification", qa_source)
        self.assertNotIn("next_escalation_action", inspect.getsource(FormationOrchestrator._ui_verify_once))
        closeout = inspect.getsource(FormationOrchestrator._qa_closeout)
        self.assertLess(closeout.index("run_qa_loop"), closeout.index("_ui_verify_once"))
        self.assertLess(closeout.index("_ui_verify_once"), closeout.index("_closeout_workspace"))
        self.assertIn("_ui_verify_once", inspect.getsource(FormationOrchestrator._run_audit_only))
        self.assertNotIn("ui_verify", repo_rules.VALID_RULE_STAGES)

    def test_failing_qa_never_calls_ui_verify(self):
        ui = Mock(return_value=_ui())
        real = formations.run_qa_loop

        def wrapped(*args, **kwargs):
            before = ui.call_count
            try:
                return real(*args, **kwargs)
            finally:
                self.assertEqual(ui.call_count, before)

        self.executor.on_verify = lambda *_: VerifyResult("fake", "check", "", "fail")
        spec = self.spec(qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=1))
        with patch("hflow.ui_verify.run_ui_verification", ui), patch("hflow.formations.run_qa_loop", wrapped):
            result = self.orchestrator(spec).execute()
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "qa_failed")
        self.assertEqual(ui.call_count, 0)
        self.assertNotIn("ui_verify.finished", self.types(result))

    def test_non_ui_not_run_emits_nothing_and_still_closes_out(self):
        ui = Mock(return_value=_ui(reason="non_ui"))
        with patch("hflow.ui_verify.run_ui_verification", ui):
            result = self.orchestrator(self.spec()).execute()
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertTrue(result["ok"])
        self.assertNotIn("ui_verify", result)
        self.assertEqual(ui.call_count, 1)
        self.assertEqual(self.ledger.list_events(
            result["run_id"], event_types=["ui_verify.finished", "ui_verify_result"],
        ), [])
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), self.base)

    def test_passing_ui_runs_once_after_qa_and_before_closeout(self):
        ui = Mock(return_value=_ui(
            "pass", blocked=False, summary="UI VERIFY PASS", p0_count=0, p1_count=1,
            manifest_id="man-1", verdict_id="ver-1",
        ))
        spec = self.spec(ui_verify=UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9"))
        with patch("hflow.ui_verify.run_ui_verification", ui):
            result = self.orchestrator(spec).execute()
        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertEqual(result["ui_verify"]["status"], "pass")
        self.assertEqual(result["ui_verify"]["p1_count"], 1)
        self.assertIn("UI VERIFY PASS", result["closeout"]["summary"])
        self.assertEqual(result["closeout"]["ui_verify"]["state"], "pass")
        self.assertFalse(result["closeout"]["ui_verify"]["blocked"])
        order = self.types(result)
        self.assertLess(order.index("qa_passed"), order.index("ui_verify.finished"))
        self.assertLess(order.index("ui_verify_result"), order.index("closeout_started"))
        finished = self.ledger.list_events(result["run_id"], event_types=["ui_verify.finished"])
        self.assertEqual(len(finished), 1)
        payload = finished[0].payload
        for key in ("status", "decision", "blocked", "reason", "p0_count", "p1_count",
                    "manifest_id", "verdict_id", "subject_sha"):
            self.assertIn(key, payload)
        self.assertEqual(payload["verdict_id"], "ver-1")
        self.assertEqual(payload["manifest_id"], "man-1")
        self.assertEqual(ui.call_count, 1)
        self.assertEqual(self.executor.messages, [])

    def test_p0_block_stops_before_closeout(self):
        ui = Mock(return_value=_ui(
            "fail", blocked=True, reason="button clipped", p0_count=1,
            blocking_p0=[{"summary": "button clipped"}], summary="P0 button clipped",
        ))
        spec = self.spec(ui_verify=UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9", on_fail="block"))
        with patch("hflow.ui_verify.run_ui_verification", ui):
            result = self.orchestrator(spec).execute()
        self.assertFalse(result["ok"])
        self.assertFalse(result["passed"])
        self.assertEqual(result["reason"], "ui_verify_failed")
        self.assertEqual(result["ui_verify"]["p0_count"], 1)
        self.assertIn("qa", result)
        self.assertNotIn("closeout", result)
        self.assertNotIn("closeout_started", self.types(result))
        self.assertEqual(len(self.ledger.list_events(result["run_id"], event_types=["ui_verify.finished"])), 1)
        self.assertEqual(ui.call_count, 1)
        self.assertEqual(self.executor.messages, [])
        self.assertEqual(len(self.executor.spawns), 1)
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), self.base)

    def test_on_fail_once_fixes_and_rechecks_exactly_once(self):
        seen = []

        def ui_fn(spec, **kwargs):
            seen.append(spec.ui_verify.on_fail)
            if len(seen) == 1:
                return _ui(
                    "fail", blocked=True, reason="clipped", p0_count=1,
                    blocking_p0=[{"summary": "button clipped"}],
                    advisory_p1=[{"summary": "low contrast"}],
                    summary="low contrast and button clipped",
                )
            return _ui("pass", blocked=False, summary="UI VERIFY PASS")

        fixes = []
        original = self.executor.send_fix

        def send_fix(handle, round_idx, defects, feedback):
            fixes.append((round_idx, list(defects), feedback))
            return original(handle, round_idx, defects, feedback)

        self.executor.send_fix = send_fix
        spec = self.spec(ui_verify=UiVerifyPolicy(
            mode="always", base_url="http://127.0.0.1:9", on_fail="once",
        ))
        with patch("hflow.ui_verify.run_ui_verification", side_effect=ui_fn), \
                patch("hflow.qa_closeout.next_escalation_action") as escalate:
            result = self.orchestrator(spec).execute()
        self.assertEqual(seen, ["once", "block"])
        self.assertEqual(len(fixes), 1)
        self.assertEqual(fixes[0][1], ["button clipped"])
        self.assertEqual(fixes[0][2], "button clipped")
        self.assertNotIn("low contrast", fixes[0][2])
        self.assertEqual(len(self.executor.verifications), 2)
        self.assertEqual(len(self.executor.spawns), 1)
        self.assertEqual(escalate.call_count, 0)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertEqual(result["ui_verify"]["status"], "pass")
        self.assertEqual(self.orchestrator(spec).spec.ui_verify.on_fail, "once")

    def test_spec_criteria_propagate_into_ui_verify_call(self):
        seen = []

        def ui_fn(spec, **kwargs):
            seen.append(list(spec.ui_verify.acceptance_criteria))
            return _ui("pass", blocked=False, summary="UI VERIFY PASS")

        derived = UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9")
        spec = self.spec(
            criteria=["Button stays visible", "Form submits"],
            ui_verify=derived,
        )
        with patch("hflow.ui_verify.run_ui_verification", side_effect=ui_fn):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(seen, [["Button stays visible", "Form submits"]])
        self.assertEqual(derived.acceptance_criteria, [])

        seen.clear()
        explicit = UiVerifyPolicy(
            mode="always", base_url="http://127.0.0.1:9",
            acceptance_criteria=["Explicit goal"],
        )
        kept = self.spec(criteria=["Spec goal"], ui_verify=explicit)
        with patch("hflow.ui_verify.run_ui_verification", side_effect=ui_fn):
            kept_result = self.orchestrator(kept).execute()
        self.assertTrue(kept_result["ok"], kept_result)
        self.assertEqual(seen, [["Explicit goal"]])
        self.assertEqual(explicit.acceptance_criteria, ["Explicit goal"])

    def test_on_fail_once_feedback_includes_failed_criteria_and_p0_evidence(self):
        fixes = []
        original = self.executor.send_fix

        def send_fix(handle, round_idx, defects, feedback):
            fixes.append((list(defects), feedback))
            return original(handle, round_idx, defects, feedback)

        self.executor.send_fix = send_fix
        review = {
            "criteria_results": [
                {
                    "criterion": "Submit stays enabled",
                    "evidence": "button stays disabled",
                    "timestamp_sec": 3.25,
                    "passed": False,
                },
                {
                    "criterion": "Header stays visible",
                    "evidence": "header is on screen",
                    "timestamp_sec": 1.0,
                    "passed": True,
                },
            ],
        }
        blocking = [{
            "timestamp_sec": 4.5,
            "category": "clipped_or_unusable_control",
            "summary": "submit clipped",
            "evidence": "footer covers the button",
            "suggested_fix": "Drop overflow-hidden on the footer",
        }]

        def ui_fn(spec, **kwargs):
            if ui_fn.calls == 0:
                ui_fn.calls += 1
                return _ui(
                    "fail", blocked=True, reason="clipped", p0_count=1,
                    blocking_p0=blocking, review=review,
                    advisory_p1=[{"summary": "low contrast", "evidence": "grey on grey"}],
                )
            return _ui("pass", blocked=False, summary="UI VERIFY PASS")

        ui_fn.calls = 0
        spec = self.spec(ui_verify=UiVerifyPolicy(
            mode="always", base_url="http://127.0.0.1:9", on_fail="once",
        ))
        with patch("hflow.ui_verify.run_ui_verification", side_effect=ui_fn):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(fixes), 1)
        defects, feedback = fixes[0]
        self.assertEqual(defects, ["submit clipped"])
        self.assertIn("Submit stays enabled", feedback)
        self.assertIn("button stays disabled", feedback)
        self.assertIn("timestamp_sec=3.25", feedback)
        self.assertIn("timestamp_sec=4.5", feedback)
        self.assertIn("clipped_or_unusable_control", feedback)
        self.assertIn("submit clipped", feedback)
        self.assertIn("footer covers the button", feedback)
        self.assertIn("Drop overflow-hidden on the footer", feedback)
        self.assertNotIn("Header stays visible", feedback)
        self.assertNotIn("low contrast", feedback)
        self.assertNotIn("grey on grey", feedback)

    def test_aborted_run_cleans_ui_verify_scratch_and_keeps_artifacts(self):
        planted: dict[str, Path] = {}

        def on_verify(_command, _work_dir, _sha):
            run_id = self.ledger.list_runs()[-1]["run_id"]
            run_dir = self.ledger.run_dir(run_id)
            planted["run_dir"] = run_dir
            scratch = run_dir / "ui-verify" / "uiv-abort"
            scratch.mkdir(parents=True)
            (scratch / "clip.mp4").write_text("scratch", encoding="utf-8")
            artifacts = run_dir / "artifacts"
            artifacts.mkdir(parents=True)
            (artifacts / "keep.json").write_text("{}\n", encoding="utf-8")
            os.kill(os.getpid(), signal.SIGTERM)
            return None

        self.executor.on_verify = on_verify
        spec = self.spec(ui_verify=UiVerifyPolicy(mode="off"))
        with self.assertRaises(KeyboardInterrupt):
            self.orchestrator(spec).execute()
        run_dir = planted["run_dir"]
        self.assertFalse((run_dir / "ui-verify").exists())
        kept = run_dir / "artifacts" / "keep.json"
        self.assertTrue(kept.is_file())
        self.assertEqual(kept.read_text(encoding="utf-8"), "{}\n")
        self.assertEqual(self.executor.cleanup_calls, 1)

    def test_on_fail_once_does_not_loop_when_recheck_stays_blocked(self):
        def ui_fn(spec, **kwargs):
            return _ui("fail", blocked=True, reason="still clipped", p0_count=1,
                       blocking_p0=["button clipped"])

        ui = Mock(side_effect=ui_fn)
        spec = self.spec(ui_verify=UiVerifyPolicy(mode="always", record_command="python3 record.py", on_fail="once"))
        with patch("hflow.ui_verify.run_ui_verification", ui):
            result = self.orchestrator(spec).execute()
        self.assertEqual(ui.call_count, 2)
        self.assertEqual(len(self.executor.messages), 1)
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "ui_verify_failed")
        self.assertNotIn("closeout", result)
        self.assertEqual(len(self.ledger.list_events(result["run_id"], event_types=["ui_verify.finished"])), 2)

    def test_on_fail_once_blocks_when_unit_recheck_fails(self):
        calls = {"n": 0}

        def on_verify(command, _work_dir, sha):
            calls["n"] += 1
            if calls["n"] == 1:
                return None
            return VerifyResult("ui_recheck", command, sha, "fail", output_tail="unit still red")

        self.executor.on_verify = on_verify
        ui = Mock(side_effect=[
            _ui("fail", blocked=True, reason="clipped", p0_count=1, blocking_p0=["button clipped"]),
            _ui("pass", blocked=False, summary="UI VERIFY PASS"),
        ])
        spec = self.spec(ui_verify=UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9", on_fail="once"))
        with patch("hflow.ui_verify.run_ui_verification", ui):
            result = self.orchestrator(spec).execute()
        # When unit recheck fails after the one UI fix, do not waste/record a 2nd visual recheck.
        self.assertEqual(ui.call_count, 1)
        self.assertEqual(calls["n"], 2)
        self.assertEqual(len(self.executor.messages), 1)
        self.assertFalse(result["passed"])
        self.assertEqual(result["reason"], "ui_verify_failed")
        self.assertTrue(result["ui_verify"]["blocked"])

    def test_on_fail_once_does_not_dispatch_fix_for_non_p0_or_inconclusive(self):
        for outcome in (
            _ui("pass", blocked=True, reason="p1_blocked", p0_count=0, p1_count=2),
            _ui("inconclusive", blocked=True, reason="vlm_timeout", p0_count=0),
            _ui("capture_error", blocked=True, reason="server_not_ready", p0_count=0),
        ):
            with self.subTest(status=outcome.status):
                self.executor.messages.clear()
                ui = Mock(return_value=outcome)
                spec = self.spec(ui_verify=UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9", on_fail="once"))
                with patch("hflow.ui_verify.run_ui_verification", ui):
                    result = self.orchestrator(spec).execute()
                self.assertEqual(ui.call_count, 1)
                self.assertEqual(self.executor.messages, [])
                self.assertFalse(result["ok"])
                self.assertEqual(result["reason"], "ui_verify_failed")

    def test_warn_keeps_the_finding_and_still_plans_closeout(self):
        ui = Mock(return_value=_ui(
            "fail", blocked=True, reason="advisory", p0_count=1, summary="UI VERIFY WARN",
            blocking_p0=["button clipped"],
        ))
        spec = self.spec(ui_verify=UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:9", on_fail="warn"))
        with patch("hflow.ui_verify.run_ui_verification", ui):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertTrue(result["ui_verify"]["blocked"])
        self.assertFalse(result["closeout"]["ui_verify"]["blocked"])
        self.assertIn("UI VERIFY WARN", result["closeout"]["summary"])
        self.assertEqual(ui.call_count, 1)
        self.assertEqual(self.executor.messages, [])

    def test_preview_omits_default_policy_and_shows_explicit_or_pack_policy(self):
        plan = self.orchestrator(self.spec(dry_run=True)).plan_preview()
        self.assertNotIn("ui_verify", plan)
        self.assertEqual(plan["verify_commands"], ["check"])
        self.assertEqual(plan["closeout_mode"], "manual")

        pack = self.home / "rules" / "demo"
        pack.mkdir(parents=True)
        (pack / "rule.json").write_text(json.dumps({
            "pack_id": "demo", "match": {"repo_names": [self.repo.name]},
            "ui_verify": {"mode": "always", "baseUrl": "http://127.0.0.1:9", "onFail": "once"},
        }), encoding="utf-8")
        merged = self.orchestrator(self.spec(dry_run=True)).plan_preview()
        self.assertEqual(merged["ui_verify"]["base_url"], "http://127.0.0.1:9")
        self.assertEqual(merged["ui_verify"]["on_fail"], "once")
        self.assertEqual(merged["verify_commands"], ["check"])

        explicit = self.spec(
            dry_run=True,
            ui_verify=UiVerifyPolicy(mode="always", record_command="python3 record.py", on_fail="warn"),
        )
        preview = self.orchestrator(explicit).plan_preview()
        self.assertEqual(preview["ui_verify"]["record_command"], "python3 record.py")
        self.assertEqual(preview["ui_verify"]["base_url"], "")
        self.assertEqual(preview["ui_verify"]["on_fail"], "warn")

    def test_audit_uses_the_repository_and_skips_without_a_target(self):
        seen = {}

        def on_audit(path, _runner, _sha):
            seen["audit"] = path
            return {"passed": True, "decision": "pass", "summary": "ok"}

        def ui_fn(_spec, **kwargs):
            seen["work_dir"] = kwargs["work_dir"]
            return _ui("pass", blocked=False, summary="UI VERIFY PASS")

        self.executor.on_audit = on_audit
        spec = self.spec("audit", runners=["codex"], ui_verify=UiVerifyPolicy(
            mode="always", base_url="http://127.0.0.1:9",
        ))
        with patch("hflow.ui_verify.run_ui_verification", side_effect=ui_fn):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["passed"], result)
        self.assertEqual(Path(seen["work_dir"]), self.repo)
        self.assertNotEqual(Path(seen["audit"]), self.repo)
        self.assertEqual(result["ui_verify"]["status"], "pass")

        silent = Mock(side_effect=AssertionError("ui verify should not run"))
        with patch("hflow.ui_verify.run_ui_verification", silent):
            plain = self.orchestrator(self.spec("audit", runners=["codex"])).execute()
        self.assertTrue(plain["passed"], plain)
        self.assertNotIn("ui_verify", plain)
        silent.assert_not_called()

        self.executor.on_audit = lambda *_: {"passed": False, "decision": "fail", "summary": "no"}
        failed_spec = self.spec("audit", runners=["codex"], ui_verify=UiVerifyPolicy(
            mode="always", base_url="http://127.0.0.1:9",
        ))
        with patch("hflow.ui_verify.run_ui_verification", silent):
            failed = self.orchestrator(failed_spec).execute()
        self.assertFalse(failed["passed"])
        silent.assert_not_called()

        always = Mock(return_value=_ui())
        with patch("hflow.ui_verify.run_ui_verification", always):
            self.executor.on_audit = on_audit
            forced = self.orchestrator(self.spec("audit", runners=["codex"], ui_verify=UiVerifyPolicy(mode="always"))).execute()
        self.assertTrue(forced["passed"], forced)
        self.assertEqual(always.call_count, 1)
        self.assertNotIn("ui_verify", forced)


class CloseoutGateTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Closeout Test")
        self.git("config", "user.email", "closeout@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "core.hooksPath", "/dev/null")
        self.write("owned/base.txt", "original")
        self.git("add", ".")
        self.git("commit", "-qm", "base")
        self.base = self.git("rev-parse", "HEAD")
        self.git("checkout", "-qb", "hf-feature")
        self.spec = ExecutionSpec(
            "closeout-task", "hflow", str(self.repo), "fix: closeout", "",
            verify_command="python3 -m unittest", target_branch="main",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
        )
        self.emitter = EventEmitter(json_mode=True, stream=io.StringIO())
        self.env = patch.dict(os.environ, {"HFLOW_HOME": str(self.root / "home")})
        self.env.start()
        self.addCleanup(self.env.stop)
        os.environ.pop("HFLOW_UI_VERIFY", None)

    def git(self, *args, cwd=None):
        return subprocess.run(
            ["git", *args], cwd=cwd or self.repo, check=True, capture_output=True, text=True,
        ).stdout.strip()

    def write(self, path, content):
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    def closeout(self, **kwargs):
        return run_closeout(self.spec, repo_path=str(self.repo), emitter=self.emitter, **kwargs)

    def digest_of(self, spec):
        self.spec = spec
        self.write("owned/base.txt", "changed")
        result = self.closeout(allowed_paths=["owned"])
        self.assertTrue(result.ok, result.summary)
        body = self.git("log", "-1", "--format=%B")
        return next(line.split(": ", 1)[1] for line in body.splitlines() if line.startswith("Verify-Digest:"))

    def test_plan_records_gate_and_apply_blocks_on_p0(self):
        plan_gate = UiVerifyGateResult(
            state="pass", blocked=False, one_line="UI VERIFY PASS P0x0", reason="",
        )
        with patch("hflow.ui_verify.run_ui_verification") as ui:
            plan = self.closeout(apply=False, ui_gate=plan_gate)
            ui.assert_not_called()
        self.assertTrue(plan.ok, plan.summary)
        self.assertEqual(plan.status, "plan_ready")
        self.assertEqual(plan.ui_verify["state"], "pass")
        self.assertIn("UI VERIFY PASS P0x0", plan.summary)

        dict_gate = {"state": "inconclusive", "blocked": False, "one_line": "UI VERIFY INCONCLUSIVE", "reason": ""}
        planned = self.closeout(apply=False, ui_gate=dict_gate)
        self.assertIn("UI VERIFY INCONCLUSIVE", planned.summary)
        self.assertEqual(planned.ui_verify["state"], "inconclusive")

        self.write("owned/base.txt", "dirty")
        blocked = {"state": "blocked", "blocked": True, "reason": "button clipped", "one_line": "UI VERIFY BLOCKED"}
        with patch("hflow.ui_verify.run_ui_verification") as ui:
            applied = self.closeout(apply=True, ui_gate=blocked, allowed_paths=["owned"])
            ui.assert_not_called()
        self.assertFalse(applied.ok)
        self.assertEqual(applied.status, "failed")
        self.assertIn("button clipped", applied.summary)
        self.assertEqual(applied.ui_verify["state"], "blocked")
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git("rev-parse", "main"), self.base)
        self.assertEqual(self.git("diff", "--cached", "--name-only"), "")
        completed = [event for event in self.emitter.history if event["event"] == "closeout_completed"]
        self.assertEqual(completed[-1]["status"], "failed")
        self.assertEqual(completed[-1]["ui_verify"]["reason"], "button clipped")

    def test_off_gate_preserves_apply_and_omits_ui_verify(self):
        self.write("owned/base.txt", "ship it")
        gate = UiVerifyGateResult(state="off", blocked=True, reason="hidden", one_line="SHOULD NOT APPEAR")
        result = self.closeout(apply=True, ui_gate=gate, allowed_paths=["owned"])
        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.status, "merged")
        self.assertIsNone(result.ui_verify)
        self.assertNotIn("ui_verify", result.to_dict())
        self.assertNotIn("SHOULD NOT APPEAR", result.summary)
        self.assertNotIn("hidden", result.summary)

    def test_verify_digest_is_stable_until_a_live_ui_target_is_configured(self):
        command = "python3 -m unittest"
        default = self.digest_of(replace(self.spec, verify_command=command))
        self.assertEqual(default, hashlib.sha256(command.encode("utf-8")).hexdigest())

    def test_verify_digest_folds_record_command_and_base_url_unless_off_or_preset(self):
        command = "python3 -m unittest"
        record = "python3 scripts/record.py"
        base_url = "http://127.0.0.1:9"
        folded = self.digest_of(replace(
            self.spec, verify_command=command,
            ui_verify=UiVerifyPolicy(mode="always", record_command=record, base_url=base_url),
        ))
        material = f"{command}\0{record}\0{base_url}"
        self.assertEqual(folded, hashlib.sha256(material.encode("utf-8")).hexdigest())
        self.assertNotEqual(folded, hashlib.sha256(command.encode("utf-8")).hexdigest())

    def test_verify_digest_ignores_ui_target_when_mode_is_off(self):
        command = "python3 -m unittest"
        digest = self.digest_of(replace(
            self.spec, verify_command=command,
            ui_verify=UiVerifyPolicy(mode="off", enabled=False, record_command="python3 scripts/record.py"),
        ))
        self.assertEqual(digest, hashlib.sha256(command.encode("utf-8")).hexdigest())

    def test_explicit_verify_digest_wins_over_ui_target(self):
        spec = replace(
            self.spec, verify_command="python3 -m unittest", verify_digest="preset-digest",
            ui_verify=UiVerifyPolicy(mode="always", record_command="python3 scripts/record.py"),
        )
        self.assertEqual(self.digest_of(spec), "preset-digest")


class RepoRulesUiTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.home = self.root / "hflow"
        self.rules = self.home / "rules"
        self.repo = self.root / "demo-repo"
        self.repo.mkdir()

    def make(self, pack_id, **data):
        data.setdefault("match", {"repo_names": ["demo-repo"]})
        data.setdefault("pack_id", pack_id)
        path = self.rules / pack_id / "rule.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data), encoding="utf-8")
        return path.parent

    def spec(self, **kwargs):
        return replace(ExecutionSpec("task", "demo", str(self.repo), "Demo", ""), **kwargs)

    def test_pack_merge_precedence_and_idempotency(self):
        self.make(
            "early", priority=1, acceptance_criteria=["Keep UI"], default_verify_command="python3 -m unittest",
            ui_verify={"mode": "always", "baseUrl": "http://127.0.0.1:9", "onFail": "once"},
        )
        self.make(
            "late", priority=5, acceptance_criteria=["Keep UI", "Load old data"],
            ui_verify={"mode": "always", "baseUrl": "http://127.0.0.1:10", "onFail": "block"},
        )
        spec = self.spec(criteria=["Existing"])
        first, matched = repo_rules.enrich_execution_spec(spec, home=self.home)
        self.assertEqual([pack.pack_id for pack in matched], ["early", "late"])
        self.assertEqual(first.ui_verify.base_url, "http://127.0.0.1:9")
        self.assertEqual(first.ui_verify.on_fail, "once")
        self.assertEqual(first.ui_verify.mode, "always")
        self.assertEqual(first.verify_command, "python3 -m unittest")
        self.assertEqual(first.criteria, ["Existing", "Keep UI", "Load old data"])
        self.assertTrue(spec.ui_verify.is_default())
        second, _ = repo_rules.enrich_execution_spec(first, home=self.home)
        self.assertEqual(second.ui_verify, first.ui_verify)
        self.assertEqual(second.criteria, first.criteria)
        self.assertEqual(second.verify_command, first.verify_command)

        explicit = self.spec(ui_verify=UiVerifyPolicy(mode="always", record_command="python3 record.py", on_fail="warn"))
        updated, _ = repo_rules.enrich_execution_spec(explicit, home=self.home)
        self.assertEqual(updated.ui_verify.record_command, "python3 record.py")
        self.assertEqual(updated.ui_verify.on_fail, "warn")
        self.assertEqual(updated.ui_verify.base_url, "")
        again, _ = repo_rules.enrich_execution_spec(updated, home=self.home)
        self.assertEqual(again.ui_verify, updated.ui_verify)

    def test_default_hint_does_not_override_and_invalid_values_fail_closed(self):
        self.make("hint", ui_verify={"mode": "auto"})
        updated, _ = repo_rules.enrich_execution_spec(self.spec(), home=self.home)
        self.assertTrue(updated.ui_verify.is_default())
        shutil.rmtree(self.rules / "hint")

        for key, value, message in (
            ("mode", "sometimes", "mode"),
            ("on_fail", "loop", "on_fail"),
            ("onFail", "loop", "on_fail"),
            ("block_on", "urgent", "block_on"),
            ("severity", "urgent", "block_on"),
        ):
            with self.subTest(key=key, value=value):
                path = self.rules / "bad"
                if path.exists():
                    shutil.rmtree(path)
                self.make("bad", ui_verify={key: value})
                with self.assertRaisesRegex(ValueError, message):
                    repo_rules.load_rule_packs(self.home)
        path = self.rules / "bad"
        if path.exists():
            shutil.rmtree(path)
        self.make("bad", ui_verify=["nope"])
        with self.assertRaisesRegex(ValueError, "object"):
            repo_rules.load_rule_packs(self.home)

    def test_camel_case_pack_and_init_template(self):
        self.make("camel", uiVerify={
            "mode": "always", "baseUrl": "http://127.0.0.1:9", "onFail": "warn", "blockOn": "p1",
        })
        pack = repo_rules.load_rule_packs(self.home)[0]
        self.assertEqual(pack.ui_verify["base_url"], "http://127.0.0.1:9")
        self.assertEqual(pack.ui_verify["on_fail"], "warn")
        self.assertEqual(pack.ui_verify["block_on"], "p1")
        self.assertEqual(repo_rules.VALID_RULE_STAGES, ("briefing", "verify", "qa", "closeout", "release"))

        info = repo_rules.init_rule_pack("sample", home=self.home)
        raw = json.loads((Path(info["path"]) / "rule.json").read_text(encoding="utf-8"))
        self.assertEqual(raw["ui_verify"], {"mode": "auto"})
        loaded = {item.pack_id: item for item in repo_rules.load_rule_packs(self.home)}
        self.assertEqual(loaded["sample"].ui_verify, {})

    def test_formation_cleanup_refuses_symlinked_run_dir_without_fallback_bypass(self):
        other_run = self.home / "runs" / "run-other"
        other_scratch = other_run / "ui-verify" / "uiv-1"
        other_scratch.mkdir(parents=True)
        marker = other_scratch / "keep.mp4"
        marker.write_bytes(b"keep")
        link_run = self.home / "runs" / "run-link"
        link_run.symlink_to(other_run)

        formations.FormationOrchestrator._remove_leftover_ui_verify(link_run)
        self.assertTrue(marker.is_file())

        class _StubLedger:
            def run_dir(self, _rid: str) -> Path:
                return link_run

        coord = formations.FormationOrchestrator.__new__(formations.FormationOrchestrator)
        coord.ledger = _StubLedger()
        coord.run_id = "run-link"
        coord._cleanup_ui_scratch()
        self.assertTrue(marker.is_file())


if __name__ == "__main__":
    unittest.main()
