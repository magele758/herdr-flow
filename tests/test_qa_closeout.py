import io
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from hflow.contracts import AuditVerdict, CloseoutPolicy, EventEmitter, ExecutionSpec, QaPolicy, VerifyResult
from hflow import qa_closeout
from hflow.model_stack import CatalogSnapshot, CliCatalogEntry, ModelStack, parse_model_attributes
from hflow.qa_closeout import (
    HETEROGENEOUS_AUDIT_PAIRS, _safe_temp_dir, next_escalation_action, run_closeout, run_qa_loop,
    runner_family, select_audit_runner,
)


class QaLoopTests(unittest.TestCase):
    def setUp(self):
        self.spec = ExecutionSpec("qa-task", "hflow", ".", "QA", "", formation="solo",
                                  verify_command="python3 -m unittest", qa_policy=QaPolicy(max_fix_rounds=1))
        self.verify = Mock(return_value=True)
        self.audit = Mock(return_value=True)
        self.audit.available_runners = None
        self.fix = Mock()
        self.escalate = Mock(return_value={})
        self.stream = io.StringIO()
        self.emitter = EventEmitter(json_mode=True, stream=self.stream)

    def qa(self, **kwargs):
        return run_qa_loop(self.spec, work_dir="/feature", primary_runner="omp",
                           run_verify_fn=self.verify, run_audit_fn=self.audit, run_fix_fn=self.fix,
                           escalate_fn=self.escalate, emitter=self.emitter, **kwargs)

    def configure_model_families(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        home_override = patch.dict(os.environ, {"HFLOW_HOME": temp.name})
        home_override.start()
        self.addCleanup(home_override.stop)
        self.claude_proxy = "gateway-a/glm-5.3"
        self.omp_openai = "openrouter/openai/gpt-5.4"
        self.config = {"model_stack": {"pins": {"claude": self.claude_proxy, "omp": self.omp_openai}}}
        catalog = CatalogSnapshot(clis={
            cli: CliCatalogEntry(
                binary=cli, ok=True, default_model=model, models=[parse_model_attributes(cli, model)],
            )
            for cli, model in (("claude", self.claude_proxy), ("omp", self.omp_openai))
        })
        self.stack = ModelStack(
            config={"model_stack": {"pins": {"omp": self.omp_openai}}}, env={}, catalog=catalog,
        )

    def test_resolves_native_proxy_and_configured_omp_families(self):
        self.configure_model_families()
        self.assertEqual(runner_family("claude", stack=self.stack), "glm")
        self.assertEqual(runner_family("omp", stack=self.stack), "openai")
        self.assertEqual(runner_family("claude", config=self.config), "glm")
        self.assertEqual(runner_family("omp", config=self.config), "openai")

    def test_uses_static_families_without_context_and_for_explicit_models(self):
        self.configure_model_families()
        self.assertEqual(runner_family("claude"), "claude")
        self.assertEqual(runner_family("omp"), "grok")
        self.assertEqual(runner_family("claude:openrouter/anthropic/claude-sonnet", stack=self.stack), "claude")
        self.assertEqual(runner_family("omp:gateway-a/glm-5.3", config=self.config), "glm")

    def test_explicit_proxy_alias_uses_catalog_family_and_blocks_same_family_audit(self):
        for family, primary in (("openai", "codex"), ("glm", "cursor-glm")):
            with self.subTest(family=family, primary=primary):
                sonnet = parse_model_attributes("claude", "sonnet", family=family)
                catalog = CatalogSnapshot(clis={
                    "claude": CliCatalogEntry(
                        binary="claude", ok=True, default_model="sonnet", models=[sonnet],
                    ),
                })
                stack = ModelStack(config={}, env={}, catalog=catalog)
                self.assertEqual(runner_family("claude:sonnet", stack=stack), family)
                self.assertEqual(runner_family("codex", stack=stack), "openai")
                self.audit.available_runners = ["claude:sonnet"]
                self.audit.reset_mock()
                result = run_qa_loop(
                    self.spec, work_dir="/feature", primary_runner=primary,
                    run_verify_fn=self.verify, run_audit_fn=self.audit, run_fix_fn=self.fix,
                    emitter=self.emitter, stack=stack,
                )
                self.audit.assert_not_called()
                verdict = result["last_verdict"]
                self.assertEqual(verdict["decision"], "inconclusive")
                self.assertIn("different model family", verdict["summary"])
                self.assertNotEqual(verdict.get("auditor_runner"), "claude:sonnet")

    def test_falls_back_when_resolver_cannot_identify_family(self):
        for resolve in (
            Mock(side_effect=KeyError("claude")),
            Mock(return_value=SimpleNamespace(model_family="unknown")),
        ):
            with self.subTest(resolve=resolve):
                self.assertEqual(runner_family("claude", stack=SimpleNamespace(resolve_slot=resolve)), "claude")

    def test_selects_auditors_by_resolved_family_across_slots_and_clis(self):
        self.configure_model_families()
        for key, value in (("stack", self.stack), ("config", self.config)):
            with self.subTest(context=key):
                context = {key: value}
                self.assertEqual(select_audit_runner("omp", ["codex", "claude"], **context), "claude")
                self.assertEqual(select_audit_runner("omp-glm", ["claude", "agy"], **context), "agy")
                self.assertEqual(select_audit_runner(
                    "claude", [f"omp:{self.claude_proxy}", "agy"], **context,
                ), "agy")

    def test_exhausted_pool_returns_primary_runner_as_sentinel(self):
        self.configure_model_families()
        primary = " OMP "
        same_family = ["omp", "codex", f"omp:{self.omp_openai}"]
        self.assertEqual(select_audit_runner(primary, same_family, stack=self.stack), primary)
        self.assertEqual(select_audit_runner(primary, [], stack=self.stack), primary)

    def test_omp_defaults_to_grok_with_heterogeneous_auditor(self):
        self.assertEqual(runner_family("omp"), "grok")
        self.assertEqual(runner_family("OMP:xai-oauth/grok-4.7"), "grok")
        self.assertEqual(runner_family("omp:zai-org/GLM-5.3"), "glm")
        self.assertEqual(runner_family("omp:anthropic/claude-sonnet"), "claude")
        self.assertIn(select_audit_runner("omp"), ("codex", "claude"))
        for primary, auditor in HETEROGENEOUS_AUDIT_PAIRS.items():
            with self.subTest(primary=primary, auditor=auditor):
                self.assertNotEqual(runner_family(primary), runner_family(auditor))

    def test_verify_failure_skips_audit_and_drives_fingerprint_escalation(self):
        self.spec.qa_policy.max_fix_rounds = 3
        self.verify.side_effect = [
            VerifyResult("verify", "check", "abc", "fail", output_tail=f"{'x' * 4100}\nRuntimeError: broken"),
            {"status": "fail", "output_tail": "RuntimeError: broken"},
            (1, "RuntimeError: broken"),
        ]
        result = self.qa()

        self.assertFalse(result["passed"])
        self.assertEqual(result["round"], 3)
        self.assertFalse(result["last_verdict"]["passed"])
        self.assertEqual(result["last_verdict"]["decision"], "fail")
        self.assertEqual(result["last_verdict"]["verify_output_tail"], "RuntimeError: broken")
        self.assertTrue(result["last_verdict"]["skipped_audit"])
        self.audit.assert_not_called()
        self.assertEqual(self.fix.call_count, 2)
        self.assertIn("RuntimeError: broken", self.fix.call_args_list[0].args[2])
        self.escalate.assert_called_once()
        action = self.escalate.call_args.args[0]
        self.assertEqual(action["action"], "switch_runner")
        self.assertEqual(action["error_fingerprint"], result["last_verdict"]["error_fingerprint"])
        events = [json.loads(line) for line in self.stream.getvalue().splitlines()]
        verify_events = [event for event in events if event["event"] == "verify_result"]
        self.assertEqual(len(verify_events[0]["output_tail"]), 4000)
        self.assertEqual([event["status"] for event in verify_events], ["fail"] * 3)
        self.assertNotIn("audit_result", [event["event"] for event in events])
        self.assertEqual(events[-1]["event"], "qa_exhausted")

    def test_flat_audit_scores_switch_runner_and_stop_qa_early(self):
        self.spec.qa_policy.max_fix_rounds = 10
        self.audit.side_effect = [
            {"passed": False, "score": score, "defects": [defect]}
            for score, defect in (
                (0.64, "Missing rollback"),
                (0.62, "Invalid status"),
                (0.65, "Unbounded retry"),
                (0.62, "Stale lease"),
            )
        ]

        result = self.qa()

        self.assertFalse(result["passed"])
        self.assertEqual(result["round"], 4)
        self.assertLess(result["round"], result["max_rounds"])
        self.assertEqual(result["circuit_breaker"],
                         "qa_score_plateau: no improvement >= 0.05 for 3 rounds (best=0.64)")
        self.assertEqual(self.audit.call_count, 4)
        events = [event for event in self.emitter.history if event["event"] == "qa_escalation"]
        self.assertEqual([(event["round"], event["action"]) for event in events], [
            (3, "switch_runner"), (4, "abort_plateau"),
        ])
        self.escalate.assert_called_once()
        switch = self.escalate.call_args.args[0]
        self.assertEqual(switch["next_runner"], select_audit_runner("omp"))
        self.assertEqual([call.args[3] for call in self.fix.call_args_list], [
            "omp", "omp", switch["next_runner"],
        ])
        exhausted = self.emitter.history[-1]
        self.assertEqual(exhausted["event"], "qa_exhausted")
        self.assertEqual(exhausted["circuit_breaker"], result["circuit_breaker"])

    def test_improving_audit_scores_do_not_trip_plateau_breaker(self):
        self.spec.qa_policy.max_fix_rounds = 10
        self.spec.qa_policy.plateau_abort_rounds = 1
        self.audit.side_effect = [
            {"passed": False, "score": 0.50, "defects": ["Missing rollback"]},
            {"passed": False, "score": 0.62, "defects": ["Invalid status"]},
            {"passed": False, "score": 0.78, "defects": ["Unbounded retry"]},
            {"passed": True, "score": 0.92},
        ]

        result = self.qa()

        self.assertTrue(result["passed"])
        self.assertEqual(result["round"], 4)
        self.assertIsNone(result["circuit_breaker"])
        self.assertEqual(self.fix.call_count, 3)
        self.escalate.assert_not_called()

    def test_audit_score_improvement_resets_existing_stagnation(self):
        self.spec.qa_policy.max_fix_rounds = 10
        self.spec.qa_policy.plateau_abort_rounds = 2
        self.audit.side_effect = [
            {"passed": False, "score": 0.50, "defects": ["Missing rollback"]},
            {"passed": False, "score": 0.51, "defects": ["Invalid status"]},
            {"passed": False, "score": 0.62, "defects": ["Unbounded retry"]},
            {"passed": False, "score": 0.63, "defects": ["Stale lease"]},
            {"passed": True, "score": 0.92},
        ]

        result = self.qa()

        self.assertTrue(result["passed"])
        self.assertEqual(result["round"], 5)
        self.assertIsNone(result["circuit_breaker"])

    def test_zero_plateau_thresholds_disable_score_escalation(self):
        self.spec.qa_policy = QaPolicy(max_fix_rounds=5, plateau_switch_rounds=0, plateau_abort_rounds=0)
        self.audit.side_effect = [
            {"passed": False, "score": 0.60, "defects": [defect]}
            for defect in ("Missing rollback", "Invalid status", "Unbounded retry", "Stale lease", "Lost output")
        ]

        result = self.qa()

        self.assertFalse(result["passed"])
        self.assertEqual(result["round"], result["max_rounds"])
        self.assertIsNone(result["circuit_breaker"])
        events = [event for event in self.emitter.history if event["event"] == "qa_escalation"]
        self.assertEqual([(event["round"], event["action"]) for event in events], [(4, "escalate_formation")])

    def test_formation_escalation_includes_a_new_runner(self):
        for round_idx, repeats, mode, runner, next_mode, next_runner in (
            (4, 1, "solo", "grok", "pair", "cursor-mid"),
            (7, 1, "pair", "omp", "race", select_audit_runner("omp")),
            (5, 4, "relay", "claude", "pair", "codex"),
        ):
            with self.subTest(round=round_idx, repeats=repeats):
                action = next_escalation_action(mode, runner, repeats, round_idx)

                self.assertEqual(action["action"], "escalate_formation")
                self.assertEqual(action["next_mode"], next_mode)
                self.assertEqual(action["next_runner"], next_runner)
                self.assertNotEqual(action["next_runner"], runner)

    def test_hard_failure_can_pass_after_fix_and_reverification(self):
        self.spec.qa_policy.max_fix_rounds = 2
        self.verify.side_effect = [(False, "broken"), (0, "fixed")]
        self.audit.side_effect = lambda *args, **kwargs: self.verify.call_count == 2

        self.assertTrue(self.qa()["passed"])
        self.fix.assert_called_once()
        self.audit.assert_called_once_with("/feature", "codex", depth="lightweight")

    def test_same_family_audit_pool_cannot_pass_with_a_self_audit(self):
        self.audit.available_runners = [" OMP ", "omp:openrouter/x-ai/grok-4.7"]
        result = self.qa()

        self.assertFalse(result["passed"])
        self.audit.assert_not_called()
        verdict = result["last_verdict"]
        self.assertEqual(verdict["decision"], "inconclusive")
        self.assertTrue(verdict["verify_passed"])
        self.assertTrue(verdict["skipped_audit"])
        self.assertEqual(verdict["auditor_runner"], "")
        self.assertIn("different model family", verdict["summary"])
        event = next(event for event in self.emitter.history if event["event"] == "audit_result")
        self.assertEqual(event["decision"], "inconclusive")

    def test_verify_status_is_authoritative_for_all_five_states(self):
        for status in ("pass", "fail", "not_run", "timeout", "error"):
            with self.subTest(status=status):
                passed = status == "pass"
                self.verify.return_value = {"status": status, "passed": not passed, "output_tail": "evidence"}
                self.audit.reset_mock()
                result = self.qa()
                self.assertEqual(result["passed"], passed)
                self.assertEqual(self.audit.call_count, int(passed))
                verify_event = next(event for event in reversed(self.emitter.history)
                                    if event["event"] == "verify_result")
                self.assertEqual(verify_event["status"], status)
                self.assertIs(verify_event["passed"], passed)
                self.assertEqual(result["last_verdict"]["verify_output_tail"], "evidence")

    def test_legacy_verify_results_and_typed_success(self):
        for raw, tail in (
            (True, ""),
            ((True, "ok"), "ok"),
            ((0, "ok"), "ok"),
            (subprocess.CompletedProcess(["test"], 0, b"out", b"err"), "out\nerr"),
            ({"returncode": 0, "stdout": "ok"}, "ok"),
            ({"ok": True}, ""),
            (VerifyResult("verify", "check", "abc", "pass", output_tail="checked"), "checked"),
        ):
            with self.subTest(raw=raw):
                self.verify.return_value = raw
                result = self.qa()
                self.assertTrue(result["passed"])
                self.assertTrue(result["last_verdict"]["verify_passed"])
                self.assertEqual(result["last_verdict"]["verify_output_tail"], tail)

    def test_verify_exception_records_timeout_output_and_skips_audit(self):
        self.verify.side_effect = subprocess.TimeoutExpired("check", 1, output=b"partial output")
        result = self.qa()

        self.assertFalse(result["passed"])
        self.audit.assert_not_called()
        event = next(event for event in self.emitter.history if event["event"] == "verify_result")
        self.assertEqual(event["status"], "timeout")
        self.assertEqual(event["output_tail"], "partial output")

    def test_missing_optional_verify_is_distinct_from_a_pass(self):
        self.spec.verify_command = ""
        result = self.qa()

        self.assertTrue(result["passed"])
        self.verify.assert_not_called()
        self.audit.assert_called_once()
        self.assertFalse(result["last_verdict"]["verify_passed"])
        event = self.emitter.history[1]
        self.assertEqual(event["event"], "verify_result")
        self.assertEqual(event["status"], "not_run")
        self.assertTrue(event["skipped"])
        self.assertFalse(event["passed"])

    def test_missing_required_verify_fails_without_audit_or_repairs(self):
        self.spec.verify_command = "   "
        self.spec.qa_policy.max_fix_rounds = 3
        result = self.qa(require_verify=True)

        self.assertFalse(result["passed"])
        self.assertEqual(result["round"], 1)
        self.assertEqual(result["last_verdict"]["decision"], "fail")
        self.assertEqual(self.emitter.history[1]["status"], "not_run")
        self.assertTrue(self.emitter.history[1]["skipped"])
        self.verify.assert_not_called()
        self.audit.assert_not_called()
        self.fix.assert_not_called()

    def test_inconclusive_audit_is_rejected_even_with_passed_flag(self):
        for audit in (
            {"decision": "inconclusive", "passed": True, "summary": "Evidence is incomplete"},
            AuditVerdict(True, True, "codex", "Evidence is incomplete", decision="inconclusive",
                         evidence_refs=["evidence-id"]),
        ):
            with self.subTest(audit=audit):
                self.audit.return_value = audit
                result = self.qa()
                verdict = result["last_verdict"]
                self.assertFalse(result["passed"])
                self.assertFalse(verdict["passed"])
                self.assertTrue(verdict["verify_passed"])
                self.assertEqual(verdict["decision"], "inconclusive")
                self.assertEqual(verdict["defects"], ["Evidence is incomplete"])
                if isinstance(audit, AuditVerdict):
                    self.assertEqual(verdict["verdict_id"], audit.verdict_id)
                    self.assertEqual(verdict["evidence_refs"], ["evidence-id"])

    def test_invalid_audit_does_not_pass_or_escape_the_repair_loop(self):
        for raw in (None, "yes", {}, {"passed": "false"}, {"decision": "maybe", "passed": True},
                    {"decision": "pass", "passed": False}, {"passed": True, "defects": 42}):
            with self.subTest(raw=raw):
                self.spec.qa_policy.max_fix_rounds = 2
                self.audit.return_value = raw
                self.fix.reset_mock()
                result = self.qa()
                self.assertFalse(result["passed"])
                self.assertEqual(result["last_verdict"]["decision"], "inconclusive")
                self.fix.assert_called_once()


class QaPolicyTests(unittest.TestCase):
    def test_plateau_fields_roundtrip_with_both_key_styles(self):
        defaults = QaPolicy.from_dict(None)
        self.assertEqual(defaults.max_fix_rounds, 10)
        self.assertEqual(defaults.plateau_delta, 0.05)
        self.assertEqual(defaults.plateau_switch_rounds, 2)
        self.assertEqual(defaults.plateau_abort_rounds, 3)

        policy = QaPolicy.from_dict({
            "maxFixRounds": 8,
            "plateauDelta": 0.12,
            "plateauSwitchRounds": 0,
            "plateauAbortRounds": 0,
        })
        encoded = policy.to_dict()
        self.assertEqual(encoded["max_fix_rounds"], 8)
        self.assertEqual(encoded["plateau_delta"], 0.12)
        self.assertEqual(encoded["plateau_switch_rounds"], 0)
        self.assertEqual(encoded["plateau_abort_rounds"], 0)
        self.assertEqual(QaPolicy.from_dict(encoded), policy)


class CloseoutTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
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
        self.write("other.txt", "original")
        self.git("add", ".")
        self.git("commit", "-qm", "base")
        self.base = self.git("rev-parse", "HEAD")
        self.git("checkout", "-qb", "hf-feature")
        self.spec = ExecutionSpec(
            "closeout-task", "hflow", str(self.repo), "fix: closeout", "",
            verify_command="python3 -m unittest", target_branch="main",
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
        )
        self.stream = io.StringIO()
        self.emitter = EventEmitter(json_mode=True, stream=self.stream)

    def git(self, *args, cwd=None):
        return subprocess.run(["git", *args], cwd=cwd or self.repo, check=True, stdin=subprocess.DEVNULL,
                              capture_output=True, text=True).stdout.strip()

    def write(self, path, content, cwd=None):
        path = (cwd or self.repo) / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

    def closeout(self, **kwargs):
        return run_closeout(self.spec, repo_path=str(self.repo), emitter=self.emitter, **kwargs)

    def assert_closeout_events(self, result):
        events = [json.loads(line) for line in self.stream.getvalue().splitlines()]
        started, completed = events[-2:]
        self.assertEqual(started["event"], "closeout_started")
        self.assertEqual(started["task_id"], self.spec.task_id)
        self.assertEqual(started["policy"], result.policy)
        self.assertEqual(completed["event"], "closeout_completed")
        for field, expected in result.to_dict().items():
            self.assertEqual(completed[field], expected)

    def test_closeout_ignores_hflow_state_and_enforces_repo_rules(self):
        pack = self.root / "home" / "rules" / "demo"
        pack.mkdir(parents=True)
        (pack / "rule.json").write_text(json.dumps({
            "pack_id": "demo", "title": "Demo", "match": {"repo_names": ["repo"]},
            "stages": {"closeout": {"commands": ["echo needs-signoff; exit 1"]}},
        }), encoding="utf-8")
        self.write("owned/base.txt", "changed")
        self.write(".hflow/checkpoint.json", "{}")
        self.write(".hflow/notes/handoff.md", "local state")
        with patch.dict(os.environ, {"HFLOW_HOME": str(self.root / "home")}):
            plan = self.closeout(apply=False, allowed_paths=["owned"])
            self.assertTrue(plan.ok, plan.summary)
            self.assertEqual(plan.status, "plan_ready")
            self.assertIn("Pending gate", plan.summary)
            self.assertIn("needs-signoff", plan.summary)
            self.assertNotIn(".hflow", plan.summary)
            applied = self.closeout(apply=True, allowed_paths=["owned"])
        self.assertFalse(applied.ok)
        self.assertEqual(applied.status, "failed")
        self.assertIn("Gate blocked", applied.summary)
        self.assertIsNone(applied.commit_sha)
        self.assertEqual(self.git("rev-parse", "main"), self.base)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)

    def test_manual_plan_has_no_git_writes_and_keeps_cleanup_pending(self):
        self.spec.closeout_policy = CloseoutPolicy(mode="manual", auto_push=True)
        self.write("owned/base.txt", "stage this version")
        self.git("add", "--", "owned/base.txt")
        self.write("owned/base.txt", "working tree changed again")
        self.write("owned/new file.txt", "new")
        disposable = self.root / "cleanup-later"
        disposable.mkdir()
        cleanup = Mock()
        comms = Mock()

        def git_metadata():
            return {p.relative_to(self.repo): (p.stat().st_mtime_ns, p.read_bytes())
                    for p in (self.repo / ".git").rglob("*") if p.is_file()}

        before = git_metadata()
        result = self.closeout(apply=False, allowed_paths=["owned"], expected_verified_sha=self.base,
                               comms=comms, cleanup_terminals_fn=cleanup, cleanup_remote_fn=cleanup,
                               temp_dirs=[str(disposable)])

        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.policy, "manual")
        self.assertEqual(result.status, "plan_ready")
        self.assertTrue(result.plan_only)
        self.assertEqual(result.verified_sha, self.base)
        self.assertIsNone(result.commit_sha)
        for item in ("hf-feature", "main", "owned/new file.txt", "Push main", "cleanup-later"):
            self.assertIn(item, result.summary)
        self.assertEqual(git_metadata(), before)
        self.assertEqual((self.repo / "owned/base.txt").read_text(), "working tree changed again")
        self.assertTrue(disposable.is_dir())
        cleanup.assert_not_called()
        self.assertEqual(comms.mock_calls, [])
        self.assert_closeout_events(result)

    def test_scoped_closeout_commits_staged_delete_and_literal_file_names(self):
        self.git("rm", "--", "owned/base.txt")
        self.write("owned/new [file]\n.md", "new")

        result = self.closeout(allowed_paths=["./owned/"], expected_verified_sha=self.base)

        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.status, "merged")
        self.assertEqual(result.commit_sha, self.git("rev-parse", "main"))
        names = self.git("diff", "--name-only", "-z", self.base, "main").split("\0")
        self.assertEqual(set(names[:-1]), {"owned/base.txt", "owned/new [file]\n.md"})
        self.assertEqual(self.git("status", "--porcelain"), "")
        self.assertIn("Task-ID: closeout-task", self.git("log", "-1", "--format=%B"))
        self.assert_closeout_events(result)

    def test_out_of_scope_staged_and_untracked_changes_block_before_mutation(self):
        self.write("owned/base.txt", "intended")
        self.write("other.txt", "already staged")
        self.git("add", "--", "other.txt")
        self.write("owned-sibling/untracked", "unrelated")
        before = self.git("status", "--porcelain")

        result = self.closeout(allowed_paths=["owned"])

        self.assertFalse(result.ok)
        self.assertEqual(result.status, "failed")
        self.assertIn("other.txt", result.summary)
        self.assertIn("owned-sibling/untracked", result.summary)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)
        self.assertEqual(self.git("rev-parse", "main"), self.base)
        self.assertEqual(self.git("status", "--porcelain"), before)
        self.assert_closeout_events(result)

    def test_rename_outside_scope_reports_both_sides_independently(self):
        self.git("mv", "--", "other.txt", "owned/moved.txt")
        for allowed, outside in ((["owned"], "other.txt"), (["other.txt"], "owned/moved.txt")):
            with self.subTest(allowed=allowed):
                result = self.closeout(allowed_paths=allowed)
                self.assertFalse(result.ok)
                self.assertIn(outside, result.summary)
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)

    def test_empty_scope_rejects_any_dirty_path(self):
        self.write("owned/base.txt", "changed")
        result = self.closeout(allowed_paths=[])
        self.assertFalse(result.ok)
        self.assertIn("owned/base.txt", result.summary)

    def test_drifted_verified_sha_blocks_staging_and_merge(self):
        self.git("commit", "--allow-empty", "-qm", "new HEAD after verification")
        self.write("owned/base.txt", "uncommitted")
        drifted = self.git("rev-parse", "HEAD")

        result = self.closeout(allowed_paths=["owned"], expected_verified_sha=self.base)

        self.assertFalse(result.ok)
        self.assertEqual(result.status, "failed")
        self.assertIn(self.base, result.summary)
        self.assertIn(drifted, result.summary)
        self.assertEqual(self.git("rev-parse", "HEAD"), drifted)
        self.assertEqual(self.git("rev-parse", "main"), self.base)
        self.assertEqual(self.git("diff", "--cached", "--name-only"), "")
        self.assert_closeout_events(result)

    def test_missing_target_branch_fails_before_staging(self):
        self.write("owned/base.txt", "uncommitted")
        result = self.closeout(target_branch="missing", allowed_paths=["owned"])
        self.assertFalse(result.ok)
        self.assertEqual(result.status, "failed")
        self.assertIn("refs/heads/missing", result.summary)
        self.assertEqual(self.git("diff", "--cached", "--name-only"), "")
        self.assertEqual(self.git("rev-parse", "HEAD"), self.base)

    def prepare_pr(self, gh_result):
        origin = self.root / "origin.git"
        if not origin.exists():
            self.git("init", "--bare", "-q", str(origin))
            self.git("remote", "add", "origin", str(origin))
        self.spec.closeout_policy = CloseoutPolicy(mode="open_pr")

        def run_cmd(argv, *, cwd):
            if argv[0] == "gh":
                self.assertEqual(argv, ["gh", "pr", "create", "--fill", "--base", "main",
                                        "--head", "hf-feature"])
                return gh_result
            return subprocess.run(argv, cwd=cwd, stdin=subprocess.DEVNULL, capture_output=True, text=True)

        self.write("owned/base.txt", "PR contents")
        return run_cmd, origin

    def test_pr_command_failure_or_missing_url_keeps_commit_and_reports_failure(self):
        for response, diagnostic in (
            (subprocess.CompletedProcess(["gh"], 1, "https://github.com/acme/test/pull/7", "permission denied"),
             "permission denied"),
            (subprocess.CompletedProcess(["gh"], 0, "no URL in output", ""), "no PR URL"),
        ):
            with self.subTest(response=response):
                run_cmd, origin = self.prepare_pr(response)
                comms, cleanup = Mock(), Mock()

                result = self.closeout(run_cmd=run_cmd, comms=comms, cleanup_terminals_fn=cleanup)

                self.assertFalse(result.ok)
                self.assertEqual(result.status, "failed")
                self.assertIsNone(result.pr_url)
                self.assertIn(diagnostic, result.summary)
                self.assertNotEqual(result.commit_sha, self.base)
                self.assertEqual(result.commit_sha, self.git("rev-parse", "HEAD"))
                self.assertEqual(result.commit_sha, self.git("rev-parse", "hf-feature", cwd=origin))
                cleanup.assert_not_called()
                self.assertEqual(comms.mock_calls, [])
                self.assert_closeout_events(result)

    def test_successful_pr_announces_pushed_sha(self):
        url = "https://github.com/acme/test/pull/7"
        run_cmd, origin = self.prepare_pr(subprocess.CompletedProcess(["gh"], 0, url + "\n", ""))
        comms = Mock()
        result = self.closeout(run_cmd=run_cmd, comms=comms, run_id="run-pr")

        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.status, "pr_open")
        self.assertEqual(result.pr_url, url)
        comms.announce_merge.assert_not_called()
        comms.announce_pr.assert_called_once()
        announcement = comms.announce_pr.call_args
        self.assertEqual(announcement.args, ("run-pr",))
        self.assertTrue(announcement.kwargs.pop("operation_id"))
        self.assertEqual(announcement.kwargs, {
            "target_ref": "main", "work_branch": "hf-feature", "pr_url": url,
            "verified_sha": self.git("rev-parse", "hf-feature", cwd=origin),
        })
        self.assert_closeout_events(result)

    def test_real_worktree_merge_announces_target_before_and_after(self):
        self.git("checkout", "-q", "main")
        work = self.root / "feature"
        self.git("worktree", "add", "-q", str(work), "hf-feature")
        self.write("owned/base.txt", "feature", cwd=work)
        self.git("add", "--", "owned/base.txt", cwd=work)
        self.git("commit", "-qm", "feature", cwd=work)
        verified = self.git("rev-parse", "HEAD", cwd=work)
        self.spec.closeout_policy.cleanup_all = True
        comms = Mock()

        result = self.closeout(work_dir=str(work), expected_verified_sha=verified, allowed_paths=["owned"],
                               comms=comms, run_id="run-merge", included_tasks=["task-a", "task-b"])

        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.status, "merged")
        self.assertEqual(self.git("rev-parse", "main"), verified)
        self.assertTrue(result.cleaned_worktrees)
        self.assertFalse(work.exists())
        self.assertTrue(result.cleaned_branches)
        comms.announce_pr.assert_not_called()
        comms.announce_merge.assert_called_once()
        announcement = comms.announce_merge.call_args
        self.assertEqual(announcement.args, ("run-merge",))
        self.assertTrue(announcement.kwargs.pop("operation_id"))
        self.assertEqual(announcement.kwargs, {"target_ref": "main", "before_sha": self.base,
                                               "after_sha": verified, "included_tasks": ["task-a", "task-b"]})
        self.assert_closeout_events(result)

    def test_already_integrated_branch_does_not_announce_merge(self):
        comms = Mock()
        result = self.closeout(comms=comms)

        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.status, "merged")
        comms.announce_merge.assert_not_called()

    def test_plan_reports_ui_scratch_cleanup_without_running_it(self):
        self.spec.closeout_policy.cleanup_all = True
        cleanup = Mock(return_value=True)

        result = self.closeout(apply=False, cleanup_ui_fn=cleanup)

        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.status, "plan_ready")
        self.assertIn("Clean UI capture scratch and orphaned temp dirs", result.summary)
        self.assertFalse(result.cleaned_ui_scratch)
        cleanup.assert_not_called()
        self.assert_closeout_events(result)

    def test_apply_runs_ui_scratch_cleanup(self):
        self.spec.closeout_policy.cleanup_all = True
        cleanup = Mock(return_value=True)

        result = self.closeout(apply=True, cleanup_ui_fn=cleanup)

        self.assertTrue(result.ok, result.summary)
        self.assertTrue(result.cleaned_ui_scratch)
        cleanup.assert_called_once_with()
        self.assert_closeout_events(result)

    def test_ui_cleanup_stays_idle_when_cleanup_all_is_off(self):
        cleanup = Mock(return_value=True)

        plan = self.closeout(apply=False, cleanup_ui_fn=cleanup)
        self.assertTrue(plan.ok, plan.summary)
        self.assertNotIn("Clean UI capture scratch", plan.summary)
        self.assertFalse(plan.cleaned_ui_scratch)

        applied = self.closeout(apply=True, cleanup_ui_fn=cleanup)
        self.assertTrue(applied.ok, applied.summary)
        self.assertFalse(applied.cleaned_ui_scratch)
        cleanup.assert_not_called()


class SafeTempDirTests(unittest.TestCase):
    def test_platform_temp_child_is_allowed_and_roots_repo_and_parents_are_not(self):
        fake_root = Path("/hflow-test-temp")
        repo = fake_root / "projects" / "repo"
        work = fake_root / "wt" / "work"
        scratch = fake_root / "scratch"
        with patch("hflow.qa_closeout.tempfile.gettempdir", return_value=str(fake_root)):
            reported = Path(qa_closeout.tempfile.gettempdir()).resolve()
            self.assertNotEqual(reported, Path("/tmp").resolve())
            self.assertEqual(reported, fake_root.resolve())
            self.assertTrue(_safe_temp_dir(scratch, repo, work))
            self.assertFalse(_safe_temp_dir(fake_root, repo, work))
            self.assertFalse(_safe_temp_dir(repo, repo, work))
            self.assertFalse(_safe_temp_dir(work, repo, work))
            self.assertFalse(_safe_temp_dir(repo.parent, repo, work))
            self.assertFalse(_safe_temp_dir(work.parent, repo, work))
            self.assertTrue(_safe_temp_dir(Path("/tmp").resolve() / "hflow-scratch", repo, work))
            self.assertFalse(_safe_temp_dir(Path("/tmp").resolve(), repo, work))

    def test_ui_verify_scratch_is_allowed_under_hflow_home_but_not_artifacts_or_parents(self):
        home = Path("/hflow-test-state")
        run_id = "run-1"
        ui_dir = home / "runs" / run_id / "ui-verify"
        repo = Path("/hflow-test-repo")
        work = Path("/hflow-test-work")
        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
            self.assertTrue(_safe_temp_dir(ui_dir, repo, work))
            self.assertTrue(_safe_temp_dir(ui_dir / "uiv-1", repo, work))
            self.assertFalse(_safe_temp_dir(home / "runs" / run_id / "artifacts", repo, work))
            self.assertFalse(_safe_temp_dir(ui_dir / "artifacts" / "clip", repo, work))
            self.assertFalse(_safe_temp_dir(home / "runs" / run_id, repo, work))
            self.assertFalse(_safe_temp_dir(home / "runs", repo, work))
            self.assertFalse(_safe_temp_dir(home, repo, work))
            self.assertFalse(_safe_temp_dir(Path("/hflow-test-other") / "runs" / run_id / "ui-verify", repo, work))

        user_home = Path("/hflow-test-user")
        default_ui = user_home / ".herdr" / "hflow" / "runs" / "run-9" / "ui-verify"
        env = {key: value for key, value in os.environ.items() if key != "HFLOW_HOME"}
        with patch.dict(os.environ, env, clear=True), patch("hflow.qa_closeout.Path.home", return_value=user_home):
            self.assertTrue(_safe_temp_dir(default_ui / "capture", repo, work))
            self.assertFalse(_safe_temp_dir(user_home / ".herdr" / "hflow" / "runs" / "run-9", repo, work))
            self.assertFalse(_safe_temp_dir(
                user_home / ".herdr" / "hflow" / "runs" / "run-9" / "artifacts", repo, work,
            ))

    def test_artifacts_under_temp_hflow_home_are_not_disposable(self):
        temp_root = Path("/hflow-test-temp")
        home = temp_root / "hflow-home"
        run_id = "run-1"
        repo = Path("/hflow-test-repo")
        work = Path("/hflow-test-work")
        with patch("hflow.qa_closeout.tempfile.gettempdir", return_value=str(temp_root)), \
                patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
            self.assertTrue(_safe_temp_dir(temp_root / "scratch", repo, work))
            self.assertTrue(_safe_temp_dir(home / "runs" / run_id / "ui-verify", repo, work))
            self.assertTrue(_safe_temp_dir(home / "runs" / run_id / "ui-verify" / "uiv-1", repo, work))
            self.assertFalse(_safe_temp_dir(home, repo, work))
            self.assertFalse(_safe_temp_dir(home / "runs" / run_id, repo, work))
            self.assertFalse(_safe_temp_dir(home / "runs" / run_id / "artifacts", repo, work))
            self.assertFalse(_safe_temp_dir(home / "runs" / run_id / "artifacts" / "manifest-1", repo, work))


if __name__ == "__main__":
    unittest.main()
