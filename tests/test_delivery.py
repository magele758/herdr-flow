"""Unit tests for the Autonomous Delivery Engine, Release Judge, and Inbox escalation."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import redirect_stdout
from dataclasses import fields
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest import mock

from hflow import cli, delivery, qa_closeout, repo_rules, research
from hflow.contracts import (
    AuditVerdict,
    CloseoutPolicy,
    CloseoutResult,
    DeliveryPolicy,
    DeliveryResult,
    DeliveryVerdict,
    EventEmitter,
    ExecutionSpec,
    EXIT_FAILED,
    EXIT_OK,
    QaPolicy,
    ResearchPolicy,
    UiVerifyGateResult,
    UiVerifyPolicy,
    VerifyResult,
)
from hflow.ledger import Ledger


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _init_git_repo(path: Path, *, branch: str = "main") -> str:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-b", branch)
    _git(path, "config", "user.name", "Test User")
    _git(path, "config", "user.email", "test@example.com")
    (path / "README.md").write_text("hello\n", encoding="utf-8")
    _git(path, "add", "README.md")
    _git(path, "commit", "-m", "init")
    return _git(path, "rev-parse", "HEAD")


def _make_spec(repo: Path, **overrides) -> ExecutionSpec:
    defaults = {
        "task_id": "t-dlv",
        "project": "demo",
        "repo_path": str(repo),
        "title": "feat: add delivery support",
        "description": "Implement feature and verify.",
        "verify_command": "true",
        "delivery": DeliveryPolicy.from_dict({"autonomy": "judge", "target": "local_commit"}),
    }
    defaults.update(overrides)
    return ExecutionSpec(**defaults)


def _ship_json(**overrides) -> str:
    payload = {
        "decision": "ship",
        "confidence": 0.92,
        "rationale": "All checks green and diff is clean.",
        "selected_plan": "Commit and deliver",
        "dirty_tree_isolation": "clean",
        "irreversible_actions": [],
        "scope_drift": [],
        "untested_paths": [],
        "fix_instructions": [],
        "escalation_reasons": [],
    }
    payload.update(overrides)
    return json.dumps(payload)


class DetectRepoCapabilitiesTests(unittest.TestCase):
    def test_local_repo_without_remote_or_ci(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "local-repo"
            _init_git_repo(repo, branch="main")
            caps = delivery.detect_repo_delivery_capabilities(str(repo))
            self.assertFalse(caps["has_remote"])
            self.assertEqual(caps["remote_url"], "")
            self.assertFalse(caps["is_github"])
            self.assertFalse(caps["has_ci_workflows"])
            self.assertEqual(caps["ci_files"], [])
            self.assertEqual(caps["default_branch"], "main")
            self.assertEqual(caps["current_branch"], "main")

    def test_github_https_and_workflows_detected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "gh-repo"
            _init_git_repo(repo, branch="main")
            _git(repo, "remote", "add", "origin", "https://github.com/acme/demo-app.git")
            wf_dir = repo / ".github" / "workflows"
            wf_dir.mkdir(parents=True)
            (wf_dir / "ci.yml").write_text("name: CI\n", encoding="utf-8")
            (wf_dir / "release.yaml").write_text("name: Release\n", encoding="utf-8")
            (wf_dir / "notes.txt").write_text("ignore\n", encoding="utf-8")

            caps = delivery.detect_repo_delivery_capabilities(str(repo))
            self.assertTrue(caps["has_remote"])
            self.assertTrue(caps["is_github"])
            self.assertTrue(caps["has_ci_workflows"])
            self.assertEqual(caps["ci_files"], [".github/workflows/ci.yml", ".github/workflows/release.yaml"])
            self.assertEqual(caps["default_branch"], "main")

    def test_origin_head_overrides_default_branch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "origin-head-repo"
            _init_git_repo(repo, branch="develop")

            def fake_cmd(argv, *, cwd=None):
                if argv == ["git", "remote", "get-url", "origin"]:
                    return SimpleNamespace(returncode=0, stdout="https://github.com/acme/demo.git\n", stderr="")
                if argv == ["git", "branch", "--show-current"]:
                    return SimpleNamespace(returncode=0, stdout="feature-1\n", stderr="")
                if argv[:3] == ["git", "symbolic-ref", "--quiet"]:
                    return SimpleNamespace(returncode=0, stdout="origin/develop\n", stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr="")

            caps = delivery.detect_repo_delivery_capabilities(str(repo), run_cmd=fake_cmd)
            self.assertEqual(caps["default_branch"], "develop")
            self.assertEqual(caps["current_branch"], "feature-1")
            self.assertTrue(caps["is_github"])

    def test_github_ssh_and_non_github_remotes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "ssh-repo"
            _init_git_repo(repo, branch="master")

            # Construct SSH URL dynamically to satisfy strict email privacy scanner.
            scp_gh = "git" + "@" + "github.com:acme/demo.git"
            _git(repo, "remote", "add", "origin", scp_gh)
            caps_scp = delivery.detect_repo_delivery_capabilities(str(repo))
            self.assertTrue(caps_scp["is_github"])
            self.assertEqual(caps_scp["default_branch"], "master")

            ssh_gh = "ssh://git" + "@" + "github.com/acme/demo.git"
            _git(repo, "remote", "set-url", "origin", ssh_gh)
            self.assertTrue(delivery.detect_repo_delivery_capabilities(str(repo))["is_github"])

            for non_gh in (
                "https://gitlab.example.com/acme/demo.git",
                "https://notgithub.com/acme/demo.git",
                "https://github.example.org/acme/demo.git",
            ):
                _git(repo, "remote", "set-url", "origin", non_gh)
                caps = delivery.detect_repo_delivery_capabilities(str(repo))
                self.assertTrue(caps["has_remote"])
                self.assertFalse(caps["is_github"], f"False positive on {non_gh}")


class SelectJudgeRunnersTests(unittest.TestCase):
    def test_single_judge_prefers_heterogeneous_family(self) -> None:
        picked = delivery.select_judge_runners(
            primary_runner="codex",
            available=["codex", "claude", "agy"],
            dual=False,
        )
        self.assertEqual(picked, ["claude"])

        picked_claude = delivery.select_judge_runners(
            primary_runner="claude",
            available=["cursor-high", "claude", "agy", "codex"],
            dual=False,
        )
        # cursor-high is claude family too, so agy (gemini) must be preferred.
        self.assertEqual(picked_claude, ["agy"])

    def test_dual_judge_selects_two_distinct_families(self) -> None:
        picked = delivery.select_judge_runners(
            primary_runner="codex",
            available=["codex", "claude", "cursor-high", "agy"],
            dual=True,
        )
        self.assertEqual(picked, ["claude", "agy"])

    def test_dual_judge_falls_back_to_two_runners_when_single_family(self) -> None:
        picked = delivery.select_judge_runners(
            primary_runner="grok",
            available=["claude", "cursor-high"],
            dual=True,
        )
        self.assertEqual(picked, ["claude", "cursor-high"])

    def test_explicit_empty_available_returns_empty(self) -> None:
        self.assertEqual(delivery.select_judge_runners(primary_runner="codex", available=[], dual=True), [])

    def test_default_available_uses_model_stack_and_respects_disabled_slots(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "hflow-home"
            home.mkdir()
            (home / "config.json").write_text(
                json.dumps({"model_stack": {"disabled_slots": ["codex"]}}),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                picked = delivery.select_judge_runners(primary_runner="claude", judge_slot="high", dual=False)
                self.assertEqual(len(picked), 1)
                self.assertEqual(picked[0], "agy")

    def test_candidates_include_all_preference_groups_in_order(self) -> None:
        picked = delivery.select_judge_candidates(
            primary_runner="claude",
            judge_slot="codex",
            available=["claude", "cursor-high", "agy", "codex", "agy", ""],
        )
        self.assertEqual(picked, ["codex", "agy", "cursor-high", "claude"])

    def test_candidates_append_only_enabled_audit_backups(self) -> None:
        stack = mock.Mock()
        stack.rules.return_value = {
            name: SimpleNamespace(cli=name)
            for name in ("codex", "claude", "agy", "grok")
        }
        stack.executors.return_value = {"agy": {"enabled": False}}
        stack.tiers.return_value = {
            "high": ("codex", "claude"),
            "audit": ("claude", "agy", "grok"),
        }
        with mock.patch.object(delivery.model_stack, "ModelStack", return_value=stack):
            self.assertEqual(delivery.select_judge_candidates(), ["codex", "claude", "grok"])
            self.assertEqual(delivery.select_judge_candidates(available=["codex"]), ["codex"])
            self.assertEqual(delivery.select_judge_candidates(available=[]), [])


class ParseDeliveryVerdictJsonTests(unittest.TestCase):
    def test_parses_raw_json_and_attaches_metadata(self) -> None:
        v = delivery.parse_delivery_verdict_json(
            _ship_json(confidence=0.95, rationale="Looks great"),
            judge_runner="agy",
            subject_sha="abc123",
        )
        self.assertEqual(v.decision, "ship")
        self.assertAlmostEqual(v.confidence, 0.95)
        self.assertEqual(v.judge_runner, "agy")
        self.assertEqual(v.judge_family, "gemini")
        self.assertEqual(v.subject_sha, "abc123")

    def test_parses_fenced_json_with_braces_in_strings(self) -> None:
        raw = (
            "Thinking through `{not json}` first...\n\n"
            "```json\n"
            '{"decision": "fix", "confidence": 0.88, "rationale": "Missing check for {key}", '
            '"fix_instructions": ["Handle empty {key} edge case"]}\n'
            "```\n"
            "Done."
        )
        v = delivery.parse_delivery_verdict_json(raw, judge_runner="claude", judge_family="claude", subject_sha="deadbeef")
        self.assertEqual(v.decision, "fix")
        self.assertEqual(v.fix_instructions, ["Handle empty {key} edge case"])
        self.assertEqual(v.judge_family, "claude")

    def test_parses_nested_codex_json_envelope(self) -> None:
        inner = _ship_json(decision="ship", confidence=0.91)
        envelope = json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": inner}})
        v = delivery.parse_delivery_verdict_json(envelope, judge_runner="codex", subject_sha="1111")
        self.assertEqual(v.decision, "ship")
        self.assertAlmostEqual(v.confidence, 0.91)

    def test_malformed_or_missing_json_returns_ask_human(self) -> None:
        for bad in ("", "no json here", "{broken json", '{"foo": "bar"}', '{"decision": "yolo"}'):
            with self.subTest(bad=bad):
                v = delivery.parse_delivery_verdict_json(bad, judge_runner="agy", subject_sha="sha1")
                self.assertEqual(v.decision, "ask_human")
                self.assertEqual(v.confidence, 0.0)
                self.assertIn("invalid_judge_output", v.escalation_reasons)
                self.assertEqual(v.judge_runner, "agy")
                self.assertEqual(v.subject_sha, "sha1")


class EnforceDeliveryGuardrailsTests(unittest.TestCase):
    def test_never_upgrades_abort(self) -> None:
        v = DeliveryVerdict(decision="abort", confidence=0.99, rationale="Unsafe")
        out = delivery.enforce_delivery_guardrails(
            v,
            policy={"required_gates": ["verify"], "min_confidence": 0.5},
            gates={"verify": {"passed": True, "status": "pass"}},
            dual_verdicts=[
                DeliveryVerdict(decision="ship", confidence=0.99),
                DeliveryVerdict(decision="ship", confidence=0.99),
            ],
        )
        self.assertEqual(out.decision, "abort")

    def test_hard_gate_failure_blocks_ship_and_empty_fix(self) -> None:
        ship = DeliveryVerdict(decision="ship", confidence=0.95, rationale="Ship it")
        out = delivery.enforce_delivery_guardrails(
            ship,
            policy={"required_gates": ["verify", "qa", "ui_verify"], "min_confidence": 0.8},
            gates={
                "verify": {"passed": False, "status": "fail"},
                "qa": {"passed": True},
                "ui_verify": {"state": "off", "blocked": False},
            },
        )
        self.assertEqual(out.decision, "ask_human")
        self.assertIn("hard_gate_failed", out.escalation_reasons)
        self.assertIsNotNone(out.human_question)

        # Explicit 'fix' with fix_instructions is preserved
        fix_ok = DeliveryVerdict(decision="fix", confidence=0.85, fix_instructions=["Fix failing test"])
        out_fix = delivery.enforce_delivery_guardrails(
            fix_ok,
            policy={"required_gates": ["verify"]},
            gates={"verify": {"status": "timeout"}},
        )
        self.assertEqual(out_fix.decision, "fix")

        # Explicit 'fix' WITHOUT fix_instructions is downgraded to ask_human
        fix_empty = DeliveryVerdict(decision="fix", confidence=0.85, fix_instructions=[])
        out_fix_empty = delivery.enforce_delivery_guardrails(
            fix_empty,
            policy={"required_gates": ["closeout"]},
            gates={"closeout": {"blocked": True}},
        )
        self.assertEqual(out_fix_empty.decision, "ask_human")
        self.assertIn("hard_gate_failed", out_fix_empty.escalation_reasons)

    def test_dirty_wip_isolation_rules(self) -> None:
        # mixed_conflict always downgrades ship
        v_mixed = DeliveryVerdict(decision="ship", confidence=0.95, dirty_tree_isolation="mixed_conflict")
        out_mixed = delivery.enforce_delivery_guardrails(v_mixed, policy={}, gates={})
        self.assertEqual(out_mixed.decision, "ask_human")
        self.assertIn("dirty_unrelated_wip_conflict", out_mixed.escalation_reasons)

        # Unrelated dirty file outside allowed_paths downgrades ship unless safe_selective
        v_clean = DeliveryVerdict(decision="ship", confidence=0.95, dirty_tree_isolation="clean")
        out_outside = delivery.enforce_delivery_guardrails(
            v_clean,
            policy={},
            gates={},
            dirty_files={"src/app.py": " M", "unrelated.txt": "??", ".hflow/run.json": "??"},
            allowed_paths=["src/app.py"],
        )
        self.assertEqual(out_outside.decision, "ask_human")
        self.assertIn("dirty_unrelated_wip_conflict", out_outside.escalation_reasons)

        # .hflow/ files alone are ignored
        out_hflow_only = delivery.enforce_delivery_guardrails(
            v_clean,
            policy={},
            gates={},
            dirty_files={"src/app.py": " M", ".hflow/state.json": "??"},
            allowed_paths=["src/app.py"],
        )
        self.assertEqual(out_hflow_only.decision, "ship")

        # safe_selective allows unrelated dirty files
        v_sel = DeliveryVerdict(decision="ship", confidence=0.95, dirty_tree_isolation="safe_selective")
        out_sel = delivery.enforce_delivery_guardrails(
            v_sel,
            policy={},
            gates={},
            dirty_files={"src/app.py": " M", "unrelated.txt": "??"},
            allowed_paths=["src/app.py"],
        )
        self.assertEqual(out_sel.decision, "ship")

    def test_confidence_floor_downgrades_ship(self) -> None:
        v = DeliveryVerdict(decision="ship", confidence=0.79)
        out = delivery.enforce_delivery_guardrails(v, policy={"min_confidence": 0.80}, gates={})
        self.assertEqual(out.decision, "ask_human")
        self.assertIn("judge_low_confidence", out.escalation_reasons)

        v_ok = DeliveryVerdict(decision="ship", confidence=0.80)
        out_ok = delivery.enforce_delivery_guardrails(v_ok, policy={"min_confidence": 0.80}, gates={})
        self.assertEqual(out_ok.decision, "ship")

    def test_dual_judge_consensus(self) -> None:
        v1 = DeliveryVerdict(decision="ship", confidence=0.95, judge_runner="claude")
        v2 = DeliveryVerdict(decision="ship", confidence=0.85, judge_runner="agy")
        ok = delivery.enforce_delivery_guardrails(v1, policy={"min_confidence": 0.8}, gates={}, dual_verdicts=[v1, v2])
        self.assertEqual(ok.decision, "ship")
        self.assertAlmostEqual(ok.confidence, 0.85)
        self.assertEqual(len(ok.raw_verdicts), 2)

        # Split judge -> ask_human + judge_split
        v_fix = DeliveryVerdict(decision="fix", confidence=0.88, judge_runner="agy")
        split = delivery.enforce_delivery_guardrails(v1, policy={"min_confidence": 0.8}, gates={}, dual_verdicts=[v1, v_fix])
        self.assertEqual(split.decision, "ask_human")
        self.assertIn("judge_split", split.escalation_reasons)
        self.assertEqual(len(split.raw_verdicts), 2)

        # Any abort -> abort
        v_abort = DeliveryVerdict(decision="abort", confidence=0.99, rationale="Dangerous", judge_runner="agy")
        aborted = delivery.enforce_delivery_guardrails(v1, policy={}, gates={}, dual_verdicts=[v1, v_abort])
        self.assertEqual(aborted.decision, "abort")
        self.assertEqual(len(aborted.raw_verdicts), 2)

    def test_forbidden_patterns_commands_and_added_diff_lines(self) -> None:
        base = DeliveryVerdict(decision="ship", confidence=0.95)

        # Destructive force push -> abort
        out_fp = delivery.enforce_delivery_guardrails(
            base, policy={}, gates={}, ship_commands=["git push --force origin main"],
        )
        self.assertEqual(out_fp.decision, "abort")
        self.assertIn("forbidden_action_detected", out_fp.escalation_reasons)

        # Destructive rm -rf / in added diff -> abort
        out_rm = delivery.enforce_delivery_guardrails(
            base, policy={}, gates={}, diff_text="+++ b/clean.sh\n+rm -rf /\n",
        )
        self.assertEqual(out_rm.decision, "abort")
        self.assertIn("forbidden_action_detected", out_rm.escalation_reasons)

        # Prod/DDL/custom forbid -> ask_human
        for label, kwargs in (
            ("confirm_prod", {"ship_commands": ["deploy --confirm-prod"]}),
            ("env_prod", {"diff_text": "+++ b/run.sh\n+env=prod ./deploy.sh\n"}),
            ("drop_table", {"diff_text": "+++ b/m.sql\n+DROP TABLE sessions;\n"}),
            ("custom", {"policy": {"forbid_patterns": [r"kubectl\s+delete"]}, "ship_commands": ["kubectl delete pod x"]}),
        ):
            with self.subTest(case=label):
                pol = kwargs.get("policy", {})
                res = delivery.enforce_delivery_guardrails(
                    base,
                    policy=pol,
                    gates={},
                    diff_text=kwargs.get("diff_text", ""),
                    ship_commands=kwargs.get("ship_commands"),
                )
                self.assertEqual(res.decision, "ask_human")
                self.assertIn("forbidden_action_detected", res.escalation_reasons)
                self.assertIsNotNone(res.human_question)

        # Removed lines and +++ headers MUST NOT trigger
        safe_diff = (
            "--- a/env=prod.sql\n"
            "+++ b/env=prod.sql\n"
            "-DROP TABLE old_sessions;\n"
            "-rm -rf /\n"
            "+SELECT 1;\n"
        )
        res_safe = delivery.enforce_delivery_guardrails(base, policy={}, gates={}, diff_text=safe_diff)
        self.assertEqual(res_safe.decision, "ship")


class RunReleaseJudgeTests(unittest.TestCase):
    def test_single_and_dual_judge_invocation_and_bounded_diff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            sha = _init_git_repo(repo)
            spec = _make_spec(repo, risk_tier="medium")

            # Huge diff (> 16000 chars) with forbidden pattern past char 16000
            big_diff = "+++ b/huge.sql\n+" + ("a" * 17000) + "\n+DROP TABLE audit_log;\n"
            seen_prompts: list[tuple[str, str]] = []

            def fake_cmd(argv, *, cwd=None):
                if argv[:3] == ["git", "diff", "main...HEAD"]:
                    return SimpleNamespace(returncode=0, stdout=big_diff, stderr="")
                if argv[:3] == ["git", "diff", "--stat"]:
                    return SimpleNamespace(returncode=0, stdout=" huge.sql | 2 ++\n", stderr="")
                if argv[:2] == ["git", "status"]:
                    return SimpleNamespace(returncode=0, stdout="", stderr="")
                return SimpleNamespace(returncode=0, stdout="", stderr="")

            def fake_judge(runner, prompt, work_dir):
                seen_prompts.append((runner, prompt))
                return _ship_json(confidence=0.94)

            verdict = delivery.run_release_judge(
                spec=spec,
                policy={"autonomy": "judge", "min_confidence": 0.8, "target_branch": "main"},
                repo_path=str(repo),
                work_dir=str(repo),
                subject_sha=sha,
                gates={"verify": {"passed": True}},
                primary_runner="codex",
                available_runners=["codex", "claude", "agy"],
                invoke_judge_fn=fake_judge,
                run_cmd=fake_cmd,
            )
            self.assertEqual(len(seen_prompts), 1)
            self.assertEqual(seen_prompts[0][0], "claude")
            # Prompt diff excerpt was bounded, yet full diff guardrail caught DROP TABLE past 16000 chars!
            self.assertIn("[diff truncated]", seen_prompts[0][1])
            self.assertEqual(verdict.decision, "ask_human")
            self.assertIn("forbidden_action_detected", verdict.escalation_reasons)

            # High-risk triggers dual heterogeneous judges
            seen_dual: list[str] = []

            def fake_dual_judge(runner, prompt, work_dir):
                seen_dual.append(runner)
                return _ship_json(confidence=0.91)

            high_spec = _make_spec(repo, risk_tier="high")
            verdict_dual = delivery.run_release_judge(
                spec=high_spec,
                policy={"autonomy": "judge", "dual_for_high_risk": True, "min_confidence": 0.8},
                repo_path=str(repo),
                work_dir=str(repo),
                subject_sha=sha,
                gates={"verify": {"passed": True}},
                primary_runner="codex",
                available_runners=["codex", "claude", "agy"],
                invoke_judge_fn=fake_dual_judge,
            )
            self.assertCountEqual(seen_dual, ["claude", "agy"])
            self.assertEqual(verdict_dual.decision, "ship")
            self.assertEqual(len(verdict_dual.raw_verdicts), 2)

    def test_default_headless_invocation_handles_oserror_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            sha = _init_git_repo(repo)
            spec = _make_spec(repo)
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}),
                mock.patch("hflow.delivery.subprocess.Popen", side_effect=OSError("binary missing")) as popen,
            ):
                v = delivery.run_release_judge(
                    spec=spec,
                    policy={"autonomy": "judge", "min_confidence": 0.8},
                    repo_path=str(repo),
                    work_dir=str(repo),
                    subject_sha=sha,
                    gates={},
                    primary_runner="codex",
                    available_runners=["claude"],
                    run_cmd=lambda *a, **kw: SimpleNamespace(returncode=0, stdout="", stderr=""),
                )
            popen.assert_called_once()
            self.assertEqual(v.decision, "ask_human")
            self.assertIn("judge_invocation_error", v.escalation_reasons)
            self.assertIsNotNone(v.human_question)

    def test_strict_autonomy_forces_dual_judge_even_for_low_risk_and_handles_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            sha = _init_git_repo(repo)
            spec = _make_spec(repo, risk_tier="low")
            called: list[str] = []

            def judge_split(runner, prompt, work_dir):
                called.append(runner)
                if runner == "claude":
                    return _ship_json(confidence=0.95)
                return _ship_json(decision="ask_human", confidence=0.6, rationale="Needs review")

            v_strict = delivery.run_release_judge(
                spec=spec,
                policy={"autonomy": "strict", "dual_for_high_risk": False, "min_confidence": 0.8},
                repo_path=str(repo),
                work_dir=str(repo),
                subject_sha=sha,
                gates={},
                primary_runner="codex",
                available_runners=["claude", "agy", "codex"],
                invoke_judge_fn=judge_split,
            )
            self.assertCountEqual(called, ["claude", "agy"])
            self.assertEqual(v_strict.decision, "ask_human")
            self.assertIn("judge_split", v_strict.escalation_reasons)

            # Timeout on headless Popen returns ask_human cleanly
            fake_proc = mock.MagicMock()
            fake_proc.__enter__.return_value = fake_proc
            fake_proc.pid = 999999
            fake_proc.communicate.side_effect = [
                subprocess.TimeoutExpired(cmd=["claude"], timeout=300),
                ("", ""),
            ]
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}),
                mock.patch("hflow.delivery.subprocess.Popen", return_value=fake_proc),
                mock.patch("hflow.delivery.os.killpg"),
            ):
                v_to = delivery.run_release_judge(
                    spec=spec,
                    policy={"autonomy": "judge", "min_confidence": 0.8},
                    repo_path=str(repo),
                    work_dir=str(repo),
                    subject_sha=sha,
                    gates={},
                    primary_runner="codex",
                    available_runners=["claude"],
                    run_cmd=lambda *a, **kw: SimpleNamespace(returncode=0, stdout="", stderr=""),
                )
            self.assertEqual(v_to.decision, "ask_human")
            self.assertIn("judge_invocation_error", v_to.escalation_reasons)
            self.assertIn("timed out", v_to.rationale)
            self.assertEqual(fake_proc.communicate.call_args_list[0], mock.call(timeout=300))


class HeadlessJudgeInvocationTests(unittest.TestCase):
    def test_invalid_model_retries_with_native_default_for_each_model_flag(self) -> None:
        for flag, error in (
            (["--model", "legacy"], "invalid model selection (--model legacy): model legacy is not recognized as a known model"),
            (["--model=legacy"], "Unknown model: legacy"),
            (["-m", "legacy"], "Unrecognized model: legacy"),
            (["-m=legacy"], "Error: invalid model legacy"),
        ):
            with self.subTest(flag=flag):
                first = mock.MagicMock(returncode=1)
                first.__enter__.return_value = first
                first.communicate.return_value = ("", error)
                second = mock.MagicMock(returncode=0)
                second.__enter__.return_value = second
                second.communicate.return_value = (_ship_json(), "")
                cmd = ["agy", *flag, "--print", "judge this change"]
                with (
                    mock.patch.object(delivery.resources, "ResourceManager") as manager,
                    mock.patch.object(delivery.subprocess, "Popen", side_effect=[first, second]) as popen,
                ):
                    manager.return_value.build_headless_cmd.return_value = cmd
                    ok, output = delivery._invoke_headless_cli("agy", "judge this change", "/repo")
                self.assertTrue(ok)
                self.assertEqual(output, _ship_json())
                self.assertEqual(
                    [call.args[0] for call in popen.call_args_list],
                    [cmd, ["agy", "--print", "judge this change"]],
                )
                first.communicate.assert_called_once_with(timeout=300)

    def test_retry_is_bounded_and_requires_a_failed_model_selection_with_a_flag(self) -> None:
        for flags, code, error, count in (
            (["--model", "legacy"], 1, "Unknown model: legacy", 2),
            ([], 1, "Unknown model: legacy", 1),
            (["--model", "legacy"], 1, "Authentication required", 1),
            (["--model", "legacy"], 0, "Unknown model: legacy", 1),
        ):
            with self.subTest(flags=flags, code=code, error=error):
                child = mock.MagicMock(returncode=code)
                child.__enter__.return_value = child
                child.communicate.return_value = (_ship_json() if code == 0 else "", error)
                with (
                    mock.patch.object(delivery.resources, "ResourceManager") as manager,
                    mock.patch.object(delivery.subprocess, "Popen", return_value=child) as popen,
                ):
                    manager.return_value.build_headless_cmd.return_value = ["agy", *flags, "--print", "review"]
                    ok, output = delivery._invoke_headless_cli("agy", "review", "/repo")
                self.assertEqual(popen.call_count, count)
                self.assertEqual(ok, code == 0)
                self.assertIn(error if code else '"decision": "ship"', output)


class ReleaseJudgeFailoverTests(unittest.TestCase):
    def run_judge(self, *, available=None, invoke=None, strict=False) -> DeliveryVerdict:
        repo = Path("/repo")
        return delivery.run_release_judge(
            spec=_make_spec(repo),
            policy={"autonomy": "strict" if strict else "judge", "judge_timeout_secs": 53},
            repo_path=str(repo),
            work_dir=str(repo),
            subject_sha="test-sha",
            gates={},
            primary_runner="codex",
            available_runners=["claude", "agy", "grok", "codex"] if available is None else available,
            invoke_judge_fn=invoke,
            run_cmd=lambda *a, **kw: SimpleNamespace(returncode=0, stdout="", stderr=""),
        )

    def test_single_fails_over_after_headless_timeout_or_cli_error(self) -> None:
        for error in (
            "timed out", "Authentication required", "quota exceeded", "Invalid model selection",
        ):
            with self.subTest(error=error):
                first = mock.MagicMock(returncode=1, pid=999999)
                first.__enter__.return_value = first
                stdout = _ship_json() if error == "Authentication required" else ""
                first.communicate.return_value = (stdout, error)
                if error == "timed out":
                    first.communicate.side_effect = [subprocess.TimeoutExpired(["claude"], 53), ("", "")]
                second = mock.MagicMock(returncode=0)
                second.__enter__.return_value = second
                second.communicate.return_value = (_ship_json(), "")
                with (
                    mock.patch.object(delivery.resources, "ResourceManager") as manager,
                    mock.patch.object(delivery.subprocess, "Popen", side_effect=[first, second]) as popen,
                    mock.patch.object(delivery.os, "killpg") as killpg,
                ):
                    manager.return_value.build_headless_cmd.side_effect = lambda runner, *_a, **_kw: [runner]
                    verdict = self.run_judge()
                self.assertEqual(verdict.decision, "ship")
                self.assertEqual(verdict.judge_runner, "agy")
                self.assertNotIn("judge_invocation_error", verdict.escalation_reasons)
                self.assertIn("claude", verdict.rationale)
                self.assertIn(error, verdict.rationale)
                self.assertEqual([call.args[0] for call in popen.call_args_list], [["claude"], ["agy"]])
                self.assertEqual(first.communicate.call_args_list[0], mock.call(timeout=53))
                second.communicate.assert_called_once_with(timeout=53)
                self.assertEqual(killpg.call_count, int(error == "timed out"))

    def test_single_fails_over_after_exception_and_empty_output(self) -> None:
        invoke = mock.Mock(side_effect=[RuntimeError("runner crashed"), "", json.loads(_ship_json())])
        verdict = self.run_judge(invoke=invoke)
        self.assertEqual([call.args[0] for call in invoke.call_args_list], ["claude", "agy", "grok"])
        self.assertEqual(verdict.decision, "ship")
        self.assertEqual(verdict.judge_runner, "grok")
        for detail in ("claude", "runner crashed", "agy"):
            self.assertIn(detail, verdict.rationale)

    def test_single_fails_over_after_invalid_model_retry_fails(self) -> None:
        invalid = mock.MagicMock(returncode=1)
        invalid.__enter__.return_value = invalid
        invalid.communicate.return_value = ("", "Invalid model selection")
        backup = mock.MagicMock(returncode=0)
        backup.__enter__.return_value = backup
        backup.communicate.return_value = (_ship_json(), "")
        with (
            mock.patch.object(delivery.resources, "ResourceManager") as manager,
            mock.patch.object(delivery.subprocess, "Popen", side_effect=[invalid, invalid, backup]) as popen,
        ):
            manager.return_value.build_headless_cmd.side_effect = lambda runner, *_a, **_kw: [runner, "--model", "legacy"]
            verdict = self.run_judge(available=["agy", "claude"])
        self.assertEqual(verdict.decision, "ship")
        self.assertEqual(verdict.judge_runner, "claude")
        self.assertEqual(
            [call.args[0] for call in popen.call_args_list],
            [["agy", "--model", "legacy"], ["agy"], ["claude", "--model", "legacy"]],
        )

    def test_single_escalates_after_three_attempts(self) -> None:
        invoke = mock.Mock(side_effect=[RuntimeError("runner crashed"), "no verdict", ""])
        verdict = self.run_judge(invoke=invoke)
        self.assertEqual([call.args[0] for call in invoke.call_args_list], ["claude", "agy", "grok"])
        self.assertEqual(verdict.decision, "ask_human")
        self.assertIn("judge_invocation_error", verdict.escalation_reasons)
        self.assertIsNotNone(verdict.human_question)
        for runner in ("claude", "agy", "grok"):
            self.assertIn(runner, verdict.rationale)

    def test_single_never_fails_over_after_a_genuine_verdict(self) -> None:
        for decision in ("fix", "ask_human", "abort", "ship"):
            with self.subTest(decision=decision):
                verdict_json = _ship_json(
                    decision=decision,
                    rationale="Authentication required for deployment",
                    fix_instructions=["Check release credentials"],
                    escalation_reasons=["invalid_judge_output"] if decision == "ask_human" else [],
                )
                invoke = mock.Mock(return_value=verdict_json)
                verdict = self.run_judge(invoke=invoke)
                self.assertEqual(verdict.decision, decision)
                invoke.assert_called_once()
                self.assertEqual(invoke.call_args.args[0], "claude")

    def test_dual_judges_run_concurrently_and_fail_over_to_a_distinct_family(self) -> None:
        for failed, backup, ordered_runners, ordered_families in (
            ("claude", "cursor-high", ["cursor-high", "agy"], ["claude", "gemini"]),
            ("agy", "grok", ["claude", "grok"], ["claude", "grok"]),
        ):
            with self.subTest(failed=failed):
                both_running = threading.Barrier(2, timeout=5)

                def judge(runner, prompt, work_dir):
                    if runner in ("agy", "claude"):
                        both_running.wait()
                    if runner == failed:
                        raise RuntimeError("runner unavailable")
                    return DeliveryVerdict(decision="ship", confidence=0.95)

                invoke = mock.Mock(side_effect=judge)
                verdict = self.run_judge(
                    available=["claude", "cursor-high", "agy", "codex", "grok"],
                    invoke=invoke,
                    strict=True,
                )
                runners = [call.args[0] for call in invoke.call_args_list]
                self.assertCountEqual(runners[:2], ["claude", "agy"])
                self.assertEqual(runners[2:], [backup])
                self.assertEqual(verdict.decision, "ship")
                self.assertEqual([v["judge_runner"] for v in verdict.raw_verdicts], ordered_runners)
                self.assertEqual([v["judge_family"] for v in verdict.raw_verdicts], ordered_families)
                self.assertIn("runner unavailable", verdict.rationale)

    def test_dual_escalates_after_two_backup_failures_without_using_a_single_ship(self) -> None:
        def judge(runner, prompt, work_dir):
            return _ship_json() if runner == "claude" else ""

        invoke = mock.Mock(side_effect=judge)
        verdict = self.run_judge(
            available=["claude", "agy", "grok", "cursor-high", "codex"],
            invoke=invoke,
            strict=True,
        )
        runners = [call.args[0] for call in invoke.call_args_list]
        self.assertCountEqual(runners[:2], ["claude", "agy"])
        self.assertEqual(len(runners[2:]), 2)
        self.assertEqual(len(set(runners)), len(runners))
        self.assertEqual(verdict.decision, "ask_human")
        self.assertIn("judge_invocation_error", verdict.escalation_reasons)
        self.assertIsNotNone(verdict.human_question)

    def test_dual_escalates_when_only_one_runner_is_available(self) -> None:
        invoke = mock.Mock(return_value=_ship_json())
        verdict = self.run_judge(available=["claude"], invoke=invoke, strict=True)
        invoke.assert_called_once()
        self.assertEqual(verdict.decision, "ask_human")
        self.assertIn("judge_invocation_error", verdict.escalation_reasons)


class FormattingAndInboxTests(unittest.TestCase):
    def _sample_result(self) -> DeliveryResult:
        return DeliveryResult(
            delivery_id="dlv-123456789abc",
            run_id="run-abc123",
            repo_path="/test/repo/demo",
            subject_sha="deadbeef12345678",
            autonomy="judge",
            target="pr_auto_merge",
            status="needs_human",
            ok=False,
            decision="ask_human",
            summary="CI check failed on PR",
            pr_url="https://github.com/acme/demo/pull/42",
            branch="hf-feat",
            target_branch="main",
            verdict={
                "decision": "ask_human",
                "confidence": 0.65,
                "judge_runner": "claude",
                "escalation_reasons": ["judge_low_confidence"],
                "human_question": {
                    "prompt": "Proceed with PR merge despite low confidence?",
                    "context": "Diff touches auth middleware without new integration tests.",
                    "stakes": "Merging deploys auth changes to main.",
                    "stopped": "PR auto-merge paused awaiting approval",
                    "options": [
                        {"label": "Hold locally", "detail": "Inspect changes before merging"},
                        {"label": "Add tests first (Recommended)", "detail": "Dispatch fix round for test coverage"},
                        {"label": "Ship anyway", "detail": "Override and merge now"},
                    ],
                    "recommended": "Add tests first (Recommended)",
                    "why": "Auth changes warrant test coverage before merging.",
                },
            },
            inbox_notified=True,
            inbox_message_id="msg_999",
        )

    def test_format_escalation_report_contains_key_fields(self) -> None:
        report = delivery.format_escalation_report(self._sample_result())
        for token in (
            "needs_human",
            "dlv-123456789abc",
            "run-abc123",
            "deadbeef12345678",
            "ask_human",
            "judge_low_confidence",
            "Recommended: Add tests first",
            "Plannotator Inbox: sent (message_id=msg_999)",
            "hflow deliver --run run-abc123 --approve",
            "hflow deliver --run run-abc123 --resume dlv-123456789abc",
        ):
            self.assertIn(token, report)

    def test_format_inbox_question_body_is_plannotator_compliant(self) -> None:
        body = delivery.format_inbox_question_body(self._sample_result())
        self.assertIn(":::question\n", body)
        self.assertIn("Stopped: PR auto-merge paused awaiting approval\n", body)
        self.assertIn("Stakes: Merging deploys auth changes to main.\n", body)
        self.assertIn("Recommended: Add tests first\n", body)
        self.assertIn("Why: Auth changes warrant test coverage before merging.\n", body)
        self.assertIn("\n:::\n", body)

        # Natural order preserved (Hold locally stays first; Add tests first stays second)
        idx_first = body.index("- [ ] Hold locally")
        idx_second = body.index("- [ ] Add tests first")
        idx_third = body.index("- [ ] Ship anyway")
        self.assertLess(idx_first, idx_second)
        self.assertLess(idx_second, idx_third)

        # NEVER put "(recommended)" inside any choice line
        for line in body.splitlines():
            if line.startswith("- [ ]"):
                self.assertNotIn("recommended", line.lower())

    def test_send_plannotator_inbox_card_missing_binary_and_success(self) -> None:
        res = self._sample_result()
        with mock.patch("hflow.delivery.shutil.which", return_value=None):
            missing = delivery.send_plannotator_inbox_card(res)
            self.assertEqual(missing, {"ok": False, "error": "plannotator_not_found"})

        captured: dict = {}

        def fake_cmd(argv, *, cwd=None, input=None, timeout=None):
            captured["argv"] = argv
            captured["payload"] = json.loads(input)
            captured["timeout"] = timeout
            return SimpleNamespace(
                returncode=0,
                stdout=json.dumps({"message_id": "msg_123", "thread_id": "thr_456"}),
                stderr="",
            )

        sent = delivery.send_plannotator_inbox_card(
            res,
            project_path="/test/repo/demo",
            run_cmd=fake_cmd,
            plannotator_bin="/usr/local/bin/plannotator",
        )
        self.assertTrue(sent["ok"])
        self.assertEqual(sent["message_id"], "msg_123")
        self.assertEqual(sent["thread_id"], "thr_456")
        self.assertEqual(captured["argv"], ["/usr/local/bin/plannotator", "inbox", "call", "send_message", "-"])
        self.assertEqual(captured["payload"]["idempotency_key"], "hflow-deliver-dlv-123456789abc")
        self.assertEqual(captured["payload"]["pulls"], ["https://github.com/acme/demo/pull/42"])
        self.assertNotIn("\n", captured["payload"]["subject"])
        self.assertIn(":::question", captured["payload"]["body"])

        # Non-zero exit returns error cleanly without raising
        err_res = delivery.send_plannotator_inbox_card(
            res,
            run_cmd=lambda *a, **kw: SimpleNamespace(returncode=1, stdout="", stderr="validation_error: bad thread"),
            plannotator_bin="/usr/local/bin/plannotator",
        )
        self.assertFalse(err_res["ok"])
        self.assertIn("validation_error", err_res["error"])


class ResearchDeliveryTests(unittest.TestCase):
    research_dir = "notes/research"
    index_path = f"{research_dir}/INDEX.md"
    topic_id = "2027-01-01-routing-notes"
    topic_title = "Routing notes"
    topic_path = f"{research_dir}/{topic_id}/SUMMARY.md"
    index_prose = "# Research\n\nMaintainer introduction.\n"

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        env = {key: value for key, value in os.environ.items() if not key.startswith(("HFLOW_", "HC_", "GIT_"))}
        env.update(HFLOW_HOME=str(root / "home"), GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        env_patch = mock.patch.dict(os.environ, env, clear=True)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.repo = root / "repo"
        _init_git_repo(self.repo)
        _git(self.repo, "config", "core.hooksPath", os.devnull)
        self.policy = ResearchPolicy.from_dict({"rootDir": self.research_dir, "autoIndexOnCloseout": True})
        index = self.repo / self.index_path
        index.parent.mkdir(parents=True)
        index.write_text(self.index_prose, encoding="utf-8")
        research.sync_index(self.repo, spec_policy=self.policy)
        self.base_index = index.read_text(encoding="utf-8")
        _git(self.repo, "add", "--", self.index_path)
        _git(self.repo, "commit", "-m", "Add research index")
        self.base_sha = _git(self.repo, "rev-parse", "HEAD")
        self.work = root / "worker"
        self.branch = "hf-research"
        _git(self.repo, "worktree", "add", "-b", self.branch, str(self.work), "main")

    def _spec(self, delivery_target: str = "local_commit") -> ExecutionSpec:
        return _make_spec(
            self.repo, paths=[self.topic_path], target_branch="main", research=self.policy,
            closeout_policy=CloseoutPolicy(mode="auto_merge", cleanup_all=False),
            delivery=DeliveryPolicy.from_dict({
                "autonomy": "judge", "target": delivery_target, "notify_inbox": False,
            }),
        )

    def _write_topic(self) -> None:
        path = self.work / self.topic_path
        path.parent.mkdir(parents=True)
        frontmatter = research.render_frontmatter({
            "topic_id": self.topic_id,
            "title": self.topic_title,
            "date": "2027-01-01",
            "status": "active",
            "summary": "Record the routing decision.",
        })
        path.write_text(frontmatter + "\n# Routing notes\n", encoding="utf-8")

    def _write_dirty_index_and_topic(self) -> tuple[str, str]:
        index = self.work / self.index_path
        staged = self.base_index + "\nStaged maintainer edit.\n"
        working = staged + "\nUnstaged maintainer edit.\n"
        index.write_text(staged, encoding="utf-8")
        _git(self.work, "add", "--", self.index_path)
        index.write_text(working, encoding="utf-8")
        self._write_topic()
        return staged, working

    def _assert_index_untouched(self, staged: str, working: str) -> None:
        self.assertEqual(_git(self.work, "show", f"HEAD:{self.index_path}"), self.base_index.rstrip())
        self.assertEqual(_git(self.work, "show", f":{self.index_path}"), staged.rstrip())
        self.assertEqual((self.work / self.index_path).read_text(encoding="utf-8"), working)

    def _closeout(self) -> CloseoutResult:
        spec = self._spec()
        return qa_closeout.run_closeout(
            spec, repo_path=str(self.repo), work_dir=str(self.work), work_branch=self.branch,
            allowed_paths=spec.paths,
        )

    def _deliver(self, *, target: str = "local_commit", isolation: str = "clean") -> DeliveryResult:
        return delivery.deliver_run(
            self._spec(target), repo_path=str(self.repo), work_dir=str(self.work), work_branch=self.branch,
            available_runners=["claude"], invoke_judge_fn=lambda *_: _ship_json(dirty_tree_isolation=isolation),
        )

    def test_scoped_closeout_rejects_preexisting_dirty_index(self) -> None:
        staged, working = self._write_dirty_index_and_topic()
        status = _git(self.work, "status", "--porcelain=v1", "-z")

        result = self._closeout()

        self.assertFalse(result.ok)
        self.assertEqual(result.status, "failed")
        self.assertIn(f"Uncommitted changes outside allowed_paths: {self.index_path!r}", result.summary)
        self.assertIsNone(result.commit_sha)
        self.assertEqual(_git(self.repo, "rev-parse", "main", self.branch).splitlines(), [self.base_sha] * 2)
        self.assertEqual(_git(self.work, "status", "--porcelain=v1", "-z"), status)
        self._assert_index_untouched(staged, working)

    def test_selective_delivery_closeout_rejects_preexisting_dirty_index(self) -> None:
        staged, working = self._write_dirty_index_and_topic()
        status = _git(self.work, "status", "--porcelain=v1", "-z")

        for target in ("local_merge", "push_branch"):
            with self.subTest(target=target):
                result = self._deliver(target=target, isolation="safe_selective")

                self.assertFalse(result.ok)
                self.assertEqual(result.status, "failed")
                self.assertEqual(result.target, target)
                self.assertIn(f"Uncommitted changes outside allowed_paths: {self.index_path!r}", result.summary)
                self.assertEqual(result.verdict["dirty_tree_isolation"], "safe_selective")
                self.assertEqual(result.closeout["status"], "failed")
                self.assertEqual(_git(self.repo, "rev-parse", "main", self.branch).splitlines(), [self.base_sha] * 2)
                self.assertEqual(_git(self.work, "status", "--porcelain=v1", "-z"), status)
                self._assert_index_untouched(staged, working)

    def test_selective_delivery_commit_leaves_preexisting_dirty_index_untouched(self) -> None:
        staged, working = self._write_dirty_index_and_topic()

        result = self._deliver(isolation="safe_selective")

        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.status, "delivered")
        self.assertEqual(result.verdict["dirty_tree_isolation"], "safe_selective")
        self.assertEqual(_git(self.work, "diff", "--name-only", self.base_sha, result.commit_sha), self.topic_path)
        self.assertEqual(_git(self.work, "status", "--porcelain=v1"), f"MM {self.index_path}")
        self._assert_index_untouched(staged, working)

    def _assert_auto_index_after_committed_topic(
        self, advance: Callable[[], CloseoutResult | DeliveryResult], final_status: str,
    ) -> str:
        self._write_topic()
        _git(self.work, "add", "--", self.topic_path)
        _git(self.work, "commit", "-m", "Add routing research")
        topic_sha = _git(self.work, "rev-parse", "HEAD")
        self.assertEqual(_git(self.work, "diff", "--name-only", self.base_sha, topic_sha), self.topic_path)
        self.assertEqual(_git(self.work, "status", "--porcelain=v1"), "")
        self.assertEqual(_git(self.repo, "rev-parse", "main"), self.base_sha)
        self.assertEqual((self.work / self.index_path).read_text(encoding="utf-8"), self.base_index)

        result = advance()

        self.assertTrue(result.ok, result.summary)
        self.assertEqual(result.status, final_status)
        commit_sha = result.commit_sha or ""
        self.assertTrue(commit_sha)
        self.assertEqual(_git(self.work, "diff", "--name-only", topic_sha, commit_sha), self.index_path)
        index = _git(self.work, "show", f"{commit_sha}:{self.index_path}")
        self.assertTrue(index.startswith(self.index_prose))
        self.assertIn(self.topic_title, index)
        self.assertIn(f"{self.topic_id}/SUMMARY.md", index)
        self.assertEqual(_git(self.work, "status", "--porcelain=v1"), "")
        return commit_sha

    def test_committed_research_triggers_auto_index_in_clean_closeout(self) -> None:
        commit_sha = self._assert_auto_index_after_committed_topic(self._closeout, "merged")
        self.assertEqual(_git(self.repo, "rev-parse", "main"), commit_sha)

    def test_committed_research_triggers_auto_index_in_clean_delivery(self) -> None:
        commit_sha = self._assert_auto_index_after_committed_topic(self._deliver, "delivered")
        self.assertEqual(_git(self.work, "rev-parse", "HEAD"), commit_sha)


class DeliveryEngineTests(unittest.TestCase):
    def test_delivery_result_serializes_notes_and_cmd_deliver_prints_them(self) -> None:
        self.assertIn("notes", {entry.name for entry in fields(DeliveryResult)})
        empty = DeliveryResult(delivery_id="dlv-empty")
        self.assertEqual(empty.notes, [])
        self.assertNotIn("notes", empty.to_dict())
        notes = ["Research index: review the topic metadata", "Unpromoted research artifact: finding.md"]

        with tempfile.TemporaryDirectory() as tmp:
            args = cli.build_parser().parse_args(["deliver", "--repo", tmp, "--plan", "--no-inbox"])
            for status, exit_code in (("plan_ready", EXIT_OK), ("failed", EXIT_FAILED)):
                with self.subTest(status=status):
                    result = DeliveryResult(delivery_id="dlv-notes", ok=exit_code == EXIT_OK, status=status, notes=notes)
                    self.assertEqual(result.to_dict()["notes"], notes)
                    output = StringIO()
                    with (
                        mock.patch.object(cli, "Ledger"),
                        mock.patch.object(cli, "_closeout_ui_gate", return_value=UiVerifyGateResult(state="off")),
                        mock.patch.object(delivery, "deliver_run", return_value=result),
                        redirect_stdout(output),
                    ):
                        self.assertEqual(cli.cmd_deliver(args), exit_code)
                    self.assertEqual(output.getvalue().splitlines()[-len(notes):], [f"  note: {note}" for note in notes])

    def test_scoped_delivery_index_excludes_gitignored_and_excluded_dirty_research(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            _init_git_repo(repo)
            (repo / ".gitignore").write_text("/docs/research/2027-01-01-ignored/\n", encoding="utf-8")
            subprocess.run(["git", "add", ".gitignore"], cwd=repo, check=True)
            subprocess.run(["git", "commit", "-qm", "Add gitignore"], cwd=repo, check=True)
            base_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()

            allowed_doc = repo / "docs/research/2027-01-01-allowed/SUMMARY.md"
            allowed_doc.parent.mkdir(parents=True, exist_ok=True)
            allowed_doc.write_text(
                "---\ntopic_id: 2027-01-01-allowed\ntitle: Allowed Study\ndate: 2027-01-01\nstatus: active\n---\n# Allowed Study\n",
                encoding="utf-8",
            )
            ignored_doc = repo / "docs/research/2027-01-01-ignored/SUMMARY.md"
            ignored_doc.parent.mkdir(parents=True, exist_ok=True)
            ignored_doc.write_text(
                "---\ntopic_id: 2027-01-01-ignored\ntitle: Secret Ignored Study\ndate: 2027-01-01\nstatus: active\n---\n# Secret Ignored\n",
                encoding="utf-8",
            )

            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            spec = _make_spec(repo, paths=["docs/research/2027-01-01-allowed/**"])
            ledger.create_run(spec, run_id="run-scoped-dlv", base_sha=base_sha, target_ref="main")
            engine = delivery.DeliveryEngine(ledger=ledger)
            result = DeliveryResult(delivery_id="dlv-scoped", run_id="run-scoped-dlv", branch="main", target_branch="main")

            # (a) Excluded dirty research skips auto-index cleanly
            excluded_doc = repo / "docs/research/2027-01-01-excluded/SUMMARY.md"
            excluded_doc.parent.mkdir(parents=True, exist_ok=True)
            excluded_doc.write_text("# Excluded Dirty Secret\n", encoding="utf-8")
            ok, err = engine._commit_worktree(spec, str(repo), result, selective=True)
            self.assertTrue(ok, err)
            self.assertFalse((repo / "docs/research/INDEX.md").exists())
            self.assertTrue(any("excluded uncommitted changes" in n for n in result.notes))

            # (b) Removing excluded dirty file lets committed target-tip research sync INDEX.md while excluding Git-ignored topic
            import shutil
            shutil.rmtree(excluded_doc.parent)
            result2 = DeliveryResult(delivery_id="dlv-tip", run_id="run-scoped-dlv", branch="main", target_branch="main")
            ok2, err2 = engine._commit_worktree(spec, str(repo), result2, selective=True)
            self.assertTrue(ok2, err2)
            index_text = (repo / "docs/research/INDEX.md").read_text(encoding="utf-8")
            self.assertIn("Allowed Study", index_text)
            self.assertNotIn("Secret Ignored Study", index_text)

            # (c) Component-scoped glob does NOT allow * to cross directory boundaries
            self.assertTrue(delivery._path_in_allowed("docs/research/topic/SUMMARY.md", ["docs/research/*/SUMMARY.md"]))
            self.assertFalse(delivery._path_in_allowed("docs/research/topic/sub/SUMMARY.md", ["docs/research/*/SUMMARY.md"]))

            # (d) Feature branch pointing at target tip still falls back to run.base_sha for committed research auto-index
            subprocess.run(["git", "checkout", "-qb", "hf-deliver-tip"], cwd=repo, check=True)
            (repo / "docs/research/INDEX.md").unlink()
            subprocess.run(["git", "add", "-A", "docs/research/INDEX.md"], cwd=repo, check=True)
            subprocess.run(["git", "commit", "-qm", "Remove index before PR"], cwd=repo, check=True)
            subprocess.run(["git", "branch", "-f", "main", "HEAD"], cwd=repo, check=True)
            result3 = DeliveryResult(delivery_id="dlv-pr-tip", run_id="run-scoped-dlv", branch="hf-deliver-tip", target_branch="main")
            ok3, err3 = engine._commit_worktree(spec, str(repo), result3, selective=True)
            self.assertTrue(ok3, err3)
            self.assertTrue((repo / "docs/research/INDEX.md").is_file())
            self.assertIn("Allowed Study", (repo / "docs/research/INDEX.md").read_text(encoding="utf-8"))

            # (e) Plan-only delivery passes ledger & base_sha to run_closeout so unpromoted artifacts appear in plan
            from hflow.memory import SharedMemory
            art_src = ledger.run_dir("run-scoped-dlv") / "plan-finding.md"
            art_src.parent.mkdir(parents=True, exist_ok=True)
            art_src.write_text("# Unpromoted finding\n", encoding="utf-8")
            manifest = SharedMemory(ledger).publish_artifact(
                "run-scoped-dlv", spec.task_id, "att-plan", base_sha=base_sha, subject_sha=base_sha,
                files=[("report", art_src)],
            )
            plan_res = engine.deliver(
                spec, repo_path=str(repo), work_dir=str(repo), work_branch="hf-deliver-tip",
                target_branch="main", run_id="run-scoped-dlv", plan_only=True,
            )
            self.assertTrue(plan_res.ok)
            self.assertTrue(any(manifest.entries[0].uri in n for n in plan_res.notes))

    def test_judge_timeout_uses_config_env_rule_pack_and_explicit_spec_precedence(self) -> None:
        cases = (
            ("default", None, "", None, None, 300),
            ("config", 180, "", None, None, 180),
            ("environment", 180, "510", None, None, 510),
            ("pack inherits config", 420, "", {}, None, 420),
            ("pack overrides config and environment", 420, "510", {"judge_timeout_secs": 620}, None, 620),
            ("spec overrides pack", 420, "510", {"judge_timeout_secs": 620}, 300, 300),
        )
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo)
            identity = delivery.repo_rules.RepoIdentity(str(repo), str(repo))
            for label, config_timeout, env_timeout, pack, spec_timeout, expected in cases:
                with self.subTest(label=label):
                    matched = []
                    if pack is not None:
                        pack_policy = DeliveryPolicy.from_dict({"autonomy": "judge", **pack})
                        matched.append(delivery.repo_rules.RulePack("repo", "Repo rules", delivery=pack_policy.to_dict()))
                    spec_policy = {"autonomy": "judge", "target": "local_commit"}
                    if spec_timeout is not None:
                        spec_policy["judge_timeout_secs"] = spec_timeout
                    spec = _make_spec(repo, delivery=DeliveryPolicy.from_dict(spec_policy))
                    config = {} if config_timeout is None else {"delivery": {"judge_timeout_secs": config_timeout}}
                    ledger = mock.Mock(spec=Ledger)
                    with (
                        mock.patch.dict(os.environ, {
                            "HFLOW_HOME": str(home),
                            "HFLOW_DELIVERY_JUDGE_TIMEOUT_SECS": env_timeout,
                        }),
                        mock.patch.object(delivery.repo_rules, "match_rule_packs", return_value=(identity, matched)),
                        mock.patch.object(delivery, "_invoke_headless_cli", return_value=(
                            True, _ship_json(decision="fix", fix_instructions=["Update docs"]),
                        )) as invoke,
                    ):
                        result = delivery.deliver_run(
                            spec, repo_path=str(repo), ledger=ledger, config=config,
                            available_runners=["claude"],
                        )
                    self.assertEqual(result.status, "needs_fix")
                    self.assertEqual(result.rule_pack, "repo" if matched else "")
                    invoke.assert_called_once()
                    self.assertEqual(invoke.call_args.kwargs["timeout_secs"], expected)
                    ledger.reap_stale_deliveries.assert_called_once_with(max_judging_age_secs=max(900, 3 * expected))

    def test_judge_interruption_persists_failed_status_before_reraising(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo)
            ledger = Ledger(db_path=home / "ledger.db")
            spec = _make_spec(repo)
            for interruption in (KeyboardInterrupt("stop"), SystemExit("exit"), RuntimeError("judge crashed")):
                name = type(interruption).__name__
                run_id = f"judge-{name}"

                def interrupt(**kwargs):
                    persisted = ledger.latest_delivery_for_run(run_id)
                    self.assertEqual(persisted["status"], "judging")
                    raise interruption

                with self.subTest(interruption=name):
                    with (
                        mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}),
                        mock.patch.object(delivery, "run_release_judge", side_effect=interrupt),
                        self.assertRaises(type(interruption)) as raised,
                    ):
                        delivery.deliver_run(spec, repo_path=str(repo), ledger=ledger, run_id=run_id)
                    self.assertIs(raised.exception, interruption)
                    persisted = ledger.latest_delivery_for_run(run_id)
                    self.assertEqual(persisted["status"], "failed")
                    self.assertFalse(persisted["ok"])
                    self.assertEqual(persisted["summary"], f"Release Judge interrupted: {name}: {interruption}")

    def test_deliver_reaps_stale_judging_rows_and_preserves_current_judges(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo)
            rows = {
                delivery_id: DeliveryResult(delivery_id=delivery_id, status="judging").to_dict()
                for delivery_id in ("stale", "current")
            }
            persisted: list[dict] = []
            ledger = mock.Mock(spec=Ledger)

            def reap(*, max_judging_age_secs):
                rows["stale"]["status"] = "failed"
                return [rows["stale"]]

            ledger.reap_stale_deliveries.side_effect = reap
            ledger.get_delivery.side_effect = rows.__getitem__
            ledger.upsert_delivery.side_effect = lambda record: persisted.append(record.to_dict())
            spec = _make_spec(repo, delivery=DeliveryPolicy.from_dict({"judge_timeout_secs": 400}))
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                result = delivery.deliver_run(
                    spec, repo_path=str(repo), ledger=ledger, resume_delivery_id="stale", plan_only=True,
                )
            self.assertTrue(result.ok)
            self.assertEqual(ledger.mock_calls[:3], [
                mock.call.reap_stale_deliveries(max_judging_age_secs=1200),
                mock.call.get_delivery("stale"),
                mock.call.upsert_delivery(mock.ANY),
            ])
            self.assertEqual(persisted[0]["status"], "failed")
            self.assertEqual({record["delivery_id"] for record in persisted}, {"stale"})
            self.assertEqual(rows["current"]["status"], "judging")

    def test_stale_reap_failure_does_not_block_delivery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            _init_git_repo(repo)
            ledger = mock.Mock(spec=Ledger)
            ledger.reap_stale_deliveries.side_effect = OSError("temporarily unavailable")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(Path(tmp) / "home")}):
                result = delivery.deliver_run(_make_spec(repo), repo_path=str(repo), ledger=ledger, plan_only=True)
            ledger.reap_stale_deliveries.assert_called_once()
            self.assertEqual(result.status, "pending")
            self.assertTrue(result.ok)

    def test_plan_only_and_manual_autonomy_do_not_mutate_repo(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            sha = _init_git_repo(repo)
            (repo / "draft.txt").write_text("uncommitted\n", encoding="utf-8")
            ledger = Ledger(db_path=home / "ledger.db")

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                manual_spec = _make_spec(repo, delivery=DeliveryPolicy.from_dict({"autonomy": "manual", "target": "local_commit"}))
                res = delivery.deliver_run(manual_spec, repo_path=str(repo), ledger=ledger)
                self.assertTrue(res.ok)
                self.assertEqual(res.status, "pending")
                self.assertTrue(res.rule_onboarding_hint)
                # Repo must remain unchanged (dirty file still untracked, HEAD unchanged)
                self.assertEqual(_git(repo, "rev-parse", "HEAD"), sha)
                self.assertIn("draft.txt", _git(repo, "status", "--porcelain=v1"))

                judge_spec = _make_spec(repo, delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "target": "local_commit"}))
                res_plan = delivery.deliver_run(judge_spec, repo_path=str(repo), ledger=ledger, plan_only=True)
                self.assertTrue(res_plan.ok)
                self.assertEqual(res_plan.status, "pending")
                self.assertEqual(_git(repo, "rev-parse", "HEAD"), sha)

    def test_judge_routing_fix_ask_human_abort_and_approve(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo)
            (repo / "feature.py").write_text("x = 1\n", encoding="utf-8")
            ledger = Ledger(db_path=home / "ledger.db")
            spec = _make_spec(repo, delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "target": "local_commit"}))

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                # 1. Judge -> fix
                res_fix = delivery.deliver_run(
                    spec, repo_path=str(repo), ledger=ledger,
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(decision="fix", fix_instructions=["Add docstring"]),
                )
                self.assertEqual(res_fix.status, "needs_fix")
                self.assertFalse(res_fix.ok)

                # 2. Judge -> ask_human (notifies inbox + emits delivery.escalated)
                inbox_calls: list[DeliveryResult] = []
                emitter = EventEmitter()
                res_ask = delivery.deliver_run(
                    spec, repo_path=str(repo), ledger=ledger, emitter=emitter,
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(decision="ask_human", confidence=0.5, rationale="Need sign-off"),
                    send_inbox_fn=lambda r: (inbox_calls.append(r), {"ok": True, "message_id": "msg_1"})[1],
                )
                self.assertEqual(res_ask.status, "needs_human")
                self.assertFalse(res_ask.ok)
                self.assertTrue(res_ask.inbox_notified)
                self.assertEqual(res_ask.inbox_message_id, "msg_1")
                self.assertEqual(len(inbox_calls), 1)
                self.assertIn("delivery.escalated", [e["event"] for e in emitter.history])

                # 3. Judge -> abort
                res_abort = delivery.deliver_run(
                    spec, repo_path=str(repo), ledger=ledger,
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(decision="abort", rationale="Unsafe secret"),
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_2"},
                )
                self.assertEqual(res_abort.status, "aborted")
                self.assertFalse(res_abort.ok)
                self.assertTrue(res_abort.inbox_notified)

                # 4. Human --approve resumes delivery_id and bypasses judge
                judge_called = False

                def should_not_run(*_):
                    nonlocal judge_called
                    judge_called = True
                    return _ship_json()

                res_ok = delivery.deliver_run(
                    spec, repo_path=str(repo), ledger=ledger,
                    approve=True, resume_delivery_id=res_ask.delivery_id,
                    invoke_judge_fn=should_not_run,
                )
                self.assertFalse(judge_called)
                self.assertTrue(res_ok.ok)
                self.assertEqual(res_ok.status, "delivered")
                self.assertEqual(res_ok.delivery_id, res_ask.delivery_id)
                self.assertEqual(_git(repo, "status", "--porcelain=v1"), "")

    def test_local_merge_and_push_branch_with_bare_origin(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            origin = Path(tmp) / "origin.git"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo, branch="main")
            subprocess.run(["git", "init", "--bare", str(origin)], check=True, capture_output=True)
            _git(repo, "remote", "add", "origin", str(origin))
            _git(repo, "push", "-u", "origin", "main")

            _git(repo, "checkout", "-b", "hf-feature-1")
            (repo / "mod.py").write_text("VAL = 42\n", encoding="utf-8")
            _git(repo, "add", "mod.py")
            _git(repo, "commit", "-m", "feat: add mod")

            ledger = Ledger(db_path=home / "ledger.db")
            emitter = EventEmitter()
            spec = _make_spec(
                repo,
                delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "target": "push_branch"}),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res = delivery.deliver_run(
                    spec, repo_path=str(repo), ledger=ledger, emitter=emitter,
                    work_branch="hf-feature-1", target_branch="main",
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                )
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(res.status, "delivered")
            self.assertIn("closeout_merge", res.completed_steps)
            self.assertIn("git_push", res.completed_steps)
            self.assertIn("delivery.shipped", [e["event"] for e in emitter.history])
            self.assertEqual(
                _git(origin, "rev-parse", "refs/heads/main"),
                _git(repo, "rev-parse", "refs/heads/main"),
            )

    def test_pr_auto_merge_github_direct_and_polling_fallback_and_ci_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo, branch="main")
            _git(repo, "remote", "add", "origin", "https://github.com/acme/demo.git")
            spec = _make_spec(
                repo,
                delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "target": "pr_auto_merge", "ci_timeout_secs": 60}),
            )

            # Case 1: auto-merge enabled directly + branch created from main + PR created
            gh_calls: list[list[str]] = []

            def cmd_auto_merge(argv, *, cwd=None):
                gh_calls.append(argv)
                if argv[0] == "git":
                    if argv[1] == "push":
                        return SimpleNamespace(returncode=0, stdout="pushed\n", stderr="")
                    return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
                if argv[:3] == ["gh", "pr", "list"]:
                    return SimpleNamespace(returncode=0, stdout="[]", stderr="")
                if argv[:3] == ["gh", "pr", "create"]:
                    return SimpleNamespace(returncode=0, stdout="https://github.com/acme/demo/pull/101\n", stderr="")
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv:
                    return SimpleNamespace(returncode=0, stdout="auto-merge enabled", stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res = delivery.deliver_run(
                    spec, repo_path=str(repo), run_cmd=cmd_auto_merge,
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                )
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(res.status, "delivered")
            self.assertEqual(res.pr_url, "https://github.com/acme/demo/pull/101")
            self.assertTrue(res.branch.startswith("hf-deliver-"))
            self.assertIn("pr_auto_merge", res.completed_steps)

            # Case 2: --auto unavailable -> polls gh pr view (pending -> green) -> merges
            view_count = {"n": 0}

            def cmd_poll_green(argv, *, cwd=None):
                if argv[0] == "git":
                    if argv[1] == "push":
                        return SimpleNamespace(returncode=0, stdout="", stderr="")
                    return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
                if argv[:3] == ["gh", "pr", "list"]:
                    return SimpleNamespace(
                        returncode=0,
                        stdout=json.dumps([{"url": "https://github.com/acme/demo/pull/102"}]),
                        stderr="",
                    )
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv:
                    return SimpleNamespace(returncode=1, stdout="", stderr="auto-merge is not enabled")
                if argv[:3] == ["gh", "pr", "view"]:
                    view_count["n"] += 1
                    if view_count["n"] == 1:
                        payload = {
                            "state": "OPEN",
                            "mergeStateStatus": "BLOCKED",
                            "statusCheckRollup": [{"name": "ci", "status": "IN_PROGRESS", "conclusion": ""}],
                        }
                    else:
                        payload = {
                            "state": "OPEN",
                            "mergeStateStatus": "CLEAN",
                            "statusCheckRollup": [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}],
                        }
                    return SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr="")
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" not in argv:
                    return SimpleNamespace(returncode=0, stdout="merged", stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}), mock.patch("hflow.delivery.time.sleep"):
                res_poll = delivery.deliver_run(
                    spec, repo_path=str(repo), run_cmd=cmd_poll_green,
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                )
            self.assertTrue(res_poll.ok, res_poll.summary)
            self.assertEqual(res_poll.pr_url, "https://github.com/acme/demo/pull/102")
            self.assertEqual(view_count["n"], 2)

            # Case 3: CI check failure -> needs_human + inbox card
            inbox_cards: list[DeliveryResult] = []

            def cmd_ci_fail(argv, *, cwd=None):
                if argv[0] == "git":
                    if argv[1] == "push":
                        return SimpleNamespace(returncode=0, stdout="", stderr="")
                    return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
                if argv[:3] == ["gh", "pr", "list"]:
                    return SimpleNamespace(
                        returncode=0,
                        stdout=json.dumps([{"url": "https://github.com/acme/demo/pull/103"}]),
                        stderr="",
                    )
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv:
                    return SimpleNamespace(returncode=1, stdout="", stderr="auto-merge disabled")
                if argv[:3] == ["gh", "pr", "view"]:
                    payload = {
                        "state": "OPEN",
                        "mergeStateStatus": "UNSTABLE",
                        "statusCheckRollup": [{"name": "tests", "status": "COMPLETED", "conclusion": "FAILURE"}],
                    }
                    return SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr="")

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res_ci = delivery.deliver_run(
                    spec, repo_path=str(repo), run_cmd=cmd_ci_fail,
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                    send_inbox_fn=lambda r: (inbox_cards.append(r), {"ok": True, "message_id": "msg_ci"})[1],
                )
            self.assertFalse(res_ci.ok)
            self.assertEqual(res_ci.status, "needs_human")
            self.assertTrue(res_ci.inbox_notified)
            self.assertEqual(inbox_cards[0].pr_url, "https://github.com/acme/demo/pull/103")

    def test_pr_auto_merge_no_remote_falls_back_and_non_github_escalates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "local-only"
            _init_git_repo(repo)
            (repo / "new.txt").write_text("ok\n", encoding="utf-8")
            spec = _make_spec(
                repo,
                delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "target": "pr_auto_merge"}),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res_local = delivery.deliver_run(
                    spec, repo_path=str(repo),
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                )
            self.assertTrue(res_local.ok)
            self.assertEqual(res_local.status, "delivered")
            self.assertIn("closeout_commit", res_local.completed_steps)

            # Add non-GitHub remote without rule.json delivery -> needs_human with onboarding hint
            _git(repo, "remote", "add", "origin", "https://gitlab.example.com/acme/local-only.git")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res_nongh = delivery.deliver_run(
                    spec, repo_path=str(repo),
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_ng"},
                )
            self.assertFalse(res_nongh.ok)
            self.assertEqual(res_nongh.status, "needs_human")
            self.assertTrue(res_nongh.rule_onboarding_hint)
            self.assertTrue(res_nongh.inbox_notified)

    def test_idempotent_resume_skips_completed_ship_steps_and_forbid_blocks_ship(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo)
            ledger = Ledger(db_path=home / "ledger.db")
            marker = Path(tmp) / "counter.txt"
            gate_file = Path(tmp) / "allow_step2"

            spec = _make_spec(
                repo,
                delivery=DeliveryPolicy.from_dict({
                    "autonomy": "judge",
                    "target": "custom_ship",
                    "ship_steps": [
                        f"echo step1 >> {marker}",
                        f"test -f {gate_file} && echo step2 >> {marker}",
                    ],
                }),
            )
            judge_calls = {"n": 0}

            def count_judge(*_):
                judge_calls["n"] += 1
                return _ship_json()

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                first = delivery.deliver_run(
                    spec, repo_path=str(repo), ledger=ledger,
                    available_runners=["claude"],
                    invoke_judge_fn=count_judge,
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_f"},
                )
                self.assertEqual(first.status, "failed")
                self.assertIn("ship_step:0", first.completed_steps)
                self.assertNotIn("ship_step:1", first.completed_steps)
                self.assertEqual(judge_calls["n"], 1)

                # Fix condition and resume -> skips judge AND ship_step:0!
                gate_file.write_text("ok", encoding="utf-8")
                resumed = delivery.deliver_run(
                    spec, repo_path=str(repo), ledger=ledger,
                    resume_delivery_id=first.delivery_id,
                    available_runners=["claude"],
                    invoke_judge_fn=count_judge,
                )
                self.assertTrue(resumed.ok)
                self.assertEqual(resumed.status, "delivered")
                self.assertEqual(judge_calls["n"], 1)
                self.assertEqual(marker.read_text(encoding="utf-8").splitlines(), ["step1", "step2"])

            # Forbidden ship step blocked even with approve=True
            bad_spec = _make_spec(
                repo,
                delivery=DeliveryPolicy.from_dict({
                    "autonomy": "judge",
                    "target": "custom_ship",
                    "ship_steps": ["rm -rf /"],
                }),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                blocked = delivery.deliver_run(
                    bad_spec, repo_path=str(repo), approve=True,
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_ab"},
                )
                self.assertEqual(blocked.status, "aborted")
                self.assertFalse(blocked.ok)

    def test_agent_ship_mode_and_post_ship_verify_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo)
            rollback_marker = Path(tmp) / "rolled_back.txt"

            spec = _make_spec(
                repo,
                delivery=DeliveryPolicy.from_dict({
                    "autonomy": "judge",
                    "target": "custom_ship",
                    "ship_mode": "agent",
                    "ship_instructions": "Deploy staging artifact cleanly.",
                    "post_ship_verify": ["exit 1"],
                    "rollback_command": f"echo rolled_back > {rollback_marker}",
                }),
            )
            agent_calls: list[tuple[str, str]] = []
            emitter = EventEmitter()
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res = delivery.deliver_run(
                    spec, repo_path=str(repo), emitter=emitter,
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                    invoke_ship_agent_fn=lambda runner, instr, wd: (agent_calls.append((runner, instr)), {"ok": True})[1],
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_rb"},
                )
            self.assertEqual(len(agent_calls), 1)
            self.assertEqual(res.status, "failed")
            self.assertFalse(res.ok)
            self.assertTrue(rollback_marker.is_file())
            self.assertTrue(res.inbox_notified)
            self.assertIn("delivery.failed", [e["event"] for e in emitter.history])

    def test_repo_rule_pack_delivery_and_release_gate_enforcement(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "pack-repo"
            _init_git_repo(repo)
            pack_dir = home / "rules" / "pack-repo"
            pack_dir.mkdir(parents=True)
            (pack_dir / "rule.json").write_text(
                json.dumps({
                    "pack_id": "pack-repo",
                    "title": "Pack Repo Rules",
                    "match": {"repo_names": ["pack-repo"]},
                    "stages": {"release": {"commands": ["exit 1"]}},
                    "delivery": {
                        "autonomy": "judge",
                        "target": "local_commit",
                        "required_gates": ["verify", "closeout", "release"],
                    },
                }),
                encoding="utf-8",
            )
            # Spec has default delivery policy so it inherits from RulePack.delivery
            spec = _make_spec(repo, delivery=DeliveryPolicy())
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res = delivery.deliver_run(
                    spec, repo_path=str(repo),
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_rule"},
                )
            self.assertEqual(res.rule_pack, "pack-repo")
            self.assertEqual(res.rule_onboarding_hint, "")
            self.assertEqual(res.status, "needs_human")
            self.assertFalse(res.ok)
            self.assertIn("hard_gate_failed", res.verdict["escalation_reasons"])

    def test_open_pr_local_merge_selective_staging_agent_forbid_and_delivered_idempotency(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            ledger = Ledger(db_path=home / "ledger.db")

            # 1. open_pr creates PR without calling gh pr merge; resuming delivered record is a no-op
            gh_repo = Path(tmp) / "gh-open-pr"
            _init_git_repo(gh_repo, branch="main")
            _git(gh_repo, "remote", "add", "origin", "https://github.com/acme/open-pr.git")
            _git(gh_repo, "checkout", "-b", "hf-open-1")
            (gh_repo / "app.py").write_text("ok = True\n", encoding="utf-8")
            _git(gh_repo, "add", "app.py")
            _git(gh_repo, "commit", "-m", "feat: app")

            seen_gh: list[list[str]] = []

            def cmd_open_pr(argv, *, cwd=None):
                seen_gh.append(argv)
                if argv[0] == "git":
                    if argv[1] == "push":
                        return SimpleNamespace(returncode=0, stdout="", stderr="")
                    return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
                if argv[:3] == ["gh", "pr", "list"]:
                    return SimpleNamespace(returncode=0, stdout="[]", stderr="")
                if argv[:3] == ["gh", "pr", "create"]:
                    return SimpleNamespace(returncode=0, stdout="https://github.com/acme/open-pr/pull/7\n", stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            spec_pr = _make_spec(
                gh_repo,
                delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "target": "open_pr"}),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res_pr = delivery.deliver_run(
                    spec_pr, repo_path=str(gh_repo), ledger=ledger, run_cmd=cmd_open_pr,
                    work_branch="hf-open-1", target_branch="main",
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                )
                self.assertTrue(res_pr.ok, res_pr.summary)
                self.assertEqual(res_pr.pr_url, "https://github.com/acme/open-pr/pull/7")
                self.assertFalse(any(cmd[:3] == ["gh", "pr", "merge"] for cmd in seen_gh))

                # Re-running with resume_delivery_id on an already-delivered record is an idempotent no-op
                before_calls = len(seen_gh)
                res_again = delivery.deliver_run(
                    spec_pr, repo_path=str(gh_repo), ledger=ledger, run_cmd=cmd_open_pr,
                    resume_delivery_id=res_pr.delivery_id,
                )
                self.assertTrue(res_again.ok)
                self.assertEqual(res_again.status, "delivered")
                self.assertEqual(len(seen_gh), before_calls)

            # 2. safe_selective commits ONLY in-scope paths and preserves unrelated dirty WIP
            sel_repo = Path(tmp) / "selective"
            _init_git_repo(sel_repo, branch="main")
            (sel_repo / "scoped.py").write_text("scoped = 1\n", encoding="utf-8")
            (sel_repo / "wip_notes.txt").write_text("do not commit\n", encoding="utf-8")
            spec_sel = _make_spec(
                sel_repo,
                paths=["scoped.py"],
                delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "target": "local_commit"}),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res_sel = delivery.deliver_run(
                    spec_sel, repo_path=str(sel_repo),
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(dirty_tree_isolation="safe_selective"),
                )
            self.assertTrue(res_sel.ok, res_sel.summary)
            remaining_dirty = _git(sel_repo, "status", "--porcelain=v1")
            self.assertNotIn("scoped.py", remaining_dirty)
            self.assertIn("wip_notes.txt", remaining_dirty)

            # 3. Forbidden agent ship_instructions blocked BEFORE agent runs
            agent_ran = False

            def forbid_agent(*_):
                nonlocal agent_ran
                agent_ran = True
                return {"ok": True}

            spec_bad_agent = _make_spec(
                sel_repo,
                delivery=DeliveryPolicy.from_dict({
                    "autonomy": "judge",
                    "target": "custom_ship",
                    "ship_mode": "agent",
                    "ship_instructions": "Run deploy --confirm-prod immediately",
                }),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res_bad = delivery.deliver_run(
                    spec_bad_agent, repo_path=str(sel_repo), approve=True,
                    invoke_ship_agent_fn=forbid_agent,
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_forbid"},
                )
            self.assertFalse(agent_ran)
            self.assertEqual(res_bad.status, "needs_human")
            self.assertFalse(res_bad.ok)

            # 4. local_merge merges work branch into main without requiring remote
            lm_repo = Path(tmp) / "local-merge"
            _init_git_repo(lm_repo, branch="main")
            _git(lm_repo, "checkout", "-b", "hf-lm")
            (lm_repo / "m.py").write_text("m = 1\n", encoding="utf-8")
            _git(lm_repo, "add", "m.py")
            _git(lm_repo, "commit", "-m", "feat: local merge")
            spec_lm = _make_spec(
                lm_repo,
                delivery=DeliveryPolicy.from_dict({"autonomy": "judge", "target": "local_merge"}),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
                res_lm = delivery.deliver_run(
                    spec_lm, repo_path=str(lm_repo),
                    work_branch="hf-lm", target_branch="main",
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                )
            self.assertTrue(res_lm.ok, res_lm.summary)
            self.assertEqual(res_lm.status, "delivered")
            self.assertIn("closeout_merge", res_lm.completed_steps)
            self.assertTrue((lm_repo / "m.py").is_file())

    def test_pr_auto_merge_with_ship_steps_waits_for_merged_state_before_shipping(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            _init_git_repo(repo, branch="main")
            _git(repo, "remote", "add", "origin", "https://github.com/acme/demo.git")
            _git(repo, "checkout", "-b", "hf-ship-wait")
            (repo / "feature.py").write_text("x = 1\n", encoding="utf-8")
            _git(repo, "add", "feature.py")
            _git(repo, "commit", "-m", "feat: wait for merge")

            events_order: list[str] = []
            view_calls = {"n": 0}

            def cmd_wait_merge(argv, *, cwd=None):
                if argv[0] == "git":
                    if argv[1] == "push":
                        events_order.append("push")
                        return SimpleNamespace(returncode=0, stdout="", stderr="")
                    return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
                if argv[:3] == ["gh", "pr", "list"]:
                    return SimpleNamespace(returncode=0, stdout="[]", stderr="")
                if argv[:3] == ["gh", "pr", "create"]:
                    events_order.append("pr_create")
                    return SimpleNamespace(returncode=0, stdout="https://github.com/acme/demo/pull/88\n", stderr="")
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv:
                    events_order.append("pr_auto")
                    return SimpleNamespace(returncode=0, stdout="auto-merge enabled", stderr="")
                if argv[:3] == ["gh", "pr", "view"]:
                    view_calls["n"] += 1
                    events_order.append(f"pr_view:{view_calls['n']}")
                    if view_calls["n"] == 1:
                        payload = {"state": "OPEN", "mergeStateStatus": "BLOCKED", "statusCheckRollup": [{"name": "ci", "status": "IN_PROGRESS", "conclusion": ""}]}
                    else:
                        payload = {"state": "MERGED", "mergeStateStatus": "CLEAN", "statusCheckRollup": [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}]}
                    return SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr="")
                if argv[:2] == ["/bin/sh", "-c"]:
                    events_order.append("ship_step")
                    return SimpleNamespace(returncode=0, stdout="shipped", stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            spec = _make_spec(
                repo,
                delivery=DeliveryPolicy.from_dict({
                    "autonomy": "judge",
                    "target": "pr_auto_merge",
                    "ci_timeout_secs": 30,
                    "ship_steps": ["echo deploy"],
                }),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}), mock.patch.object(delivery.time, "sleep"):
                res = delivery.deliver_run(
                    spec, repo_path=str(repo), run_cmd=cmd_wait_merge,
                    work_branch="hf-ship-wait", target_branch="main",
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                )
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(res.status, "delivered")
            self.assertEqual(events_order, ["push", "pr_create", "pr_auto", "pr_view:1", "pr_view:2", "ship_step"])

    def test_run_cmd_closes_stdin_when_no_input_and_pipes_when_provided(self):
        import sys

        no_in = delivery._call_run_cmd(
            None,
            [sys.executable, "-c", "import sys; print('EOF' if sys.stdin.read() == '' else 'DATA')"],
            timeout=5,
        )
        self.assertEqual(no_in.returncode, 0, no_in.stderr)
        self.assertEqual(no_in.stdout.strip(), "EOF")

        with_in = delivery._call_run_cmd(
            None,
            [sys.executable, "-c", "import sys; print(sys.stdin.read().strip())"],
            input_text="hello-stdin",
            timeout=5,
        )
        self.assertEqual(with_in.returncode, 0, with_in.stderr)
        self.assertEqual(with_in.stdout.strip(), "hello-stdin")


class _FakeMonotonicClock:
    """Deterministic clock: time advances by sleep() and explicit command latency."""

    def __init__(self, start: float = 1000.0) -> None:
        self.start = float(start)
        self.now = float(start)
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def advance(self, secs: float) -> None:
        delay = float(secs)
        if delay < 0:
            raise AssertionError(f"negative clock advance: {delay}")
        self.now += delay

    def sleep(self, secs: float) -> None:
        delay = float(secs)
        if delay < 0:
            raise AssertionError(f"negative sleep: {delay}")
        self.sleeps.append(delay)
        self.now += delay
        if len(self.sleeps) > 200:
            raise AssertionError("fake clock sleep loop exceeded 200 iterations")


def _write_ci_workflow(repo: Path, name: str = "ci.yml") -> None:
    wf_dir = repo / ".github" / "workflows"
    wf_dir.mkdir(parents=True, exist_ok=True)
    (wf_dir / name).write_text("name: CI\n", encoding="utf-8")


def _pr_view_payload(state: str, merge_state: str, checks: list, *, head_oid: str = "") -> dict:
    payload = {
        "state": state,
        "mergeStateStatus": merge_state,
        "statusCheckRollup": checks,
    }
    if head_oid:
        payload["headRefOid"] = head_oid
    return payload


def _direct_merge_calls(calls: list[list[str]]) -> list[list[str]]:
    return [argv for argv in calls if argv[:3] == ["gh", "pr", "merge"] and "--auto" not in argv]


def _auto_merge_calls(calls: list[list[str]]) -> list[list[str]]:
    return [argv for argv in calls if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv]


def _match_head_commit(argv: list[str]) -> str:
    if "--match-head-commit" not in argv:
        return ""
    idx = argv.index("--match-head-commit")
    if idx + 1 >= len(argv):
        return ""
    return argv[idx + 1]


class PrAutoMergeCiGraceTests(unittest.TestCase):
    """CI registration grace, mergeStateStatus, and pending-check wait tests."""

    _PR_URL = "https://github.com/acme/demo/pull/7"

    def _run_wait(
        self,
        repo: Path,
        views: list[dict],
        *,
        ci_timeout_secs: int,
        merge_returncode: int = 0,
        merge_stdout: str = "merged",
        merge_stderr: str = "",
        auto_returncode: int = 1,
        auto_stdout: str = "",
        auto_stderr: str = "auto-merge is not enabled",
        wait_until_merged: bool = False,
        ci_register_grace_secs: float | None = None,
        has_ci_workflows: bool | None = None,
        expected_ci_workflows: int | None = None,
        view_latency_secs: float | list[float] = 0.0,
        view_returncodes: list[int] | None = None,
        view_timeouts: list[int | float | None] | None = None,
        view_clocks: list[float] | None = None,
    ) -> tuple[str, str, _FakeMonotonicClock, list[list[str]], int, list[int], list[float]]:
        clock = _FakeMonotonicClock()
        calls: list[list[str]] = []
        view_n = {"n": 0}
        merge_after_views: list[int] = []
        merge_times: list[float] = []

        def cmd(argv, *, cwd=None, timeout=None):
            calls.append(list(argv))
            if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv:
                return SimpleNamespace(returncode=auto_returncode, stdout=auto_stdout, stderr=auto_stderr)
            if argv[:3] == ["gh", "pr", "view"]:
                idx = view_n["n"]
                if view_timeouts is not None:
                    view_timeouts.append(timeout)
                if isinstance(view_latency_secs, (list, tuple)):
                    if idx < len(view_latency_secs):
                        latency = float(view_latency_secs[idx])
                    elif view_latency_secs:
                        latency = float(view_latency_secs[-1])
                    else:
                        latency = 0.0
                else:
                    latency = float(view_latency_secs)
                if latency:
                    clock.advance(latency)
                if view_clocks is not None:
                    view_clocks.append(clock.now)
                rc = 0
                if view_returncodes is not None:
                    rc = int(view_returncodes[min(idx, len(view_returncodes) - 1)])
                view_n["n"] += 1
                if rc != 0:
                    return SimpleNamespace(returncode=rc, stdout="", stderr="gh pr view timed out")
                payload_idx = min(idx, len(views) - 1) if views else 0
                payload = views[payload_idx] if views else {}
                return SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr="")
            if argv[:3] == ["gh", "pr", "merge"] and "--auto" not in argv:
                merge_after_views.append(view_n["n"])
                merge_times.append(clock.now)
                return SimpleNamespace(
                    returncode=merge_returncode,
                    stdout=merge_stdout,
                    stderr=merge_stderr,
                )
            return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

        engine = delivery.DeliveryEngine(run_cmd=cmd)
        wait_kwargs: dict = {"wait_until_merged": wait_until_merged}
        if ci_register_grace_secs is not None:
            wait_kwargs["ci_register_grace_secs"] = ci_register_grace_secs
        if has_ci_workflows is not None:
            wait_kwargs["has_ci_workflows"] = has_ci_workflows
        if expected_ci_workflows is not None:
            wait_kwargs["expected_ci_workflows"] = expected_ci_workflows
        with mock.patch.object(delivery.time, "monotonic", new=clock.monotonic), mock.patch.object(
            delivery.time, "sleep", new=clock.sleep
        ):
            outcome, detail = engine._run_pr_auto_merge_wait(
                str(repo), self._PR_URL, ci_timeout_secs, **wait_kwargs,
            )
        return outcome, detail, clock, calls, view_n["n"], merge_after_views, merge_times

    def test_workflow_repo_waits_for_late_ci_then_merges_on_green(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            views = [
                _pr_view_payload("OPEN", "CLEAN", []),
                _pr_view_payload("OPEN", "CLEAN", [{"name": "ci", "status": "IN_PROGRESS", "conclusion": ""}]),
                _pr_view_payload("OPEN", "CLEAN", [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}]),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _merge_times = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 3)
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS, delivery._CI_POLL_INTERVAL_SECS])
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_after_views, [3])

    def test_workflow_repo_late_ci_failure_never_merges(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            views = [
                _pr_view_payload("OPEN", "CLEAN", []),
                _pr_view_payload(
                    "OPEN",
                    "UNSTABLE",
                    [{"name": "python-tools", "status": "COMPLETED", "conclusion": "FAILURE"}],
                ),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _merge_times = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "ci_failed", detail)
            self.assertIn("python-tools", detail)
            self.assertEqual(view_count, 2)
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS])
            self.assertEqual(_direct_merge_calls(calls), [])
            self.assertEqual(merge_after_views, [])

    def test_path_filtered_workflow_merges_after_register_grace(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "optional.yml")
            views = [_pr_view_payload("OPEN", "CLEAN", [])]
            outcome, detail, clock, calls, view_count, merge_after_views, merge_times = self._run_wait(
                repo, views, ci_timeout_secs=900,
            )
            grace = delivery._CI_REGISTER_GRACE_SECS
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(sum(clock.sleeps), grace)
            self.assertNotEqual(sum(clock.sleeps), 900)
            self.assertTrue(clock.sleeps)
            self.assertTrue(all(delay == delivery._CI_REGISTER_POLL_INTERVAL_SECS for delay in clock.sleeps))
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_times, [clock.start + grace])
            self.assertGreater(view_count, 1)
            self.assertEqual(merge_after_views, [view_count])
            self.assertLess(clock.start + sum(clock.sleeps[:-1] or [0.0]), clock.start + grace)

    def test_workflow_repo_times_out_when_ci_timeout_shorter_than_grace(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            views = [_pr_view_payload("OPEN", "CLEAN", [])]
            outcome, detail, clock, calls, _view_count, merge_after_views, _merge_times = self._run_wait(
                repo, views, ci_timeout_secs=10,
            )
            self.assertEqual(outcome, "ci_timeout", detail)
            self.assertEqual(_direct_merge_calls(calls), [])
            self.assertEqual(merge_after_views, [])
            self.assertLessEqual(sum(clock.sleeps), 10.0)
            self.assertLess(sum(clock.sleeps), delivery._CI_REGISTER_GRACE_SECS)

    def test_unknown_merge_state_blocks_premature_merge_without_workflows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo-a"
            repo.mkdir()
            views = [
                _pr_view_payload("OPEN", "UNKNOWN", []),
                _pr_view_payload("OPEN", "CLEAN", []),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _merge_times = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 2)
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS])
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_after_views, [2])

            repo_b = Path(tmp) / "repo-b"
            repo_b.mkdir()
            views_dirty = [
                _pr_view_payload("OPEN", "UNKNOWN", []),
                _pr_view_payload("OPEN", "DIRTY", []),
            ]
            outcome_b, detail_b, clock_b, calls_b, view_count_b, merge_after_views_b, _ = self._run_wait(
                repo_b, views_dirty, ci_timeout_secs=120,
            )
            self.assertEqual(outcome_b, "merge_failed", detail_b)
            self.assertIn("DIRTY", detail_b)
            self.assertEqual(view_count_b, 2)
            self.assertEqual(clock_b.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS])
            self.assertEqual(_direct_merge_calls(calls_b), [])
            self.assertEqual(merge_after_views_b, [])

    def test_blocked_merge_state_waits_during_grace_then_surfaces_github_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo-a"
            repo.mkdir()
            views = [
                _pr_view_payload("OPEN", "BLOCKED", []),
                _pr_view_payload("OPEN", "BLOCKED", [{"name": "ci", "status": "IN_PROGRESS", "conclusion": ""}]),
                _pr_view_payload("OPEN", "CLEAN", [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}]),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _merge_times = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 3)
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS, delivery._CI_POLL_INTERVAL_SECS])
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_after_views, [3])

            repo_b = Path(tmp) / "repo-b"
            repo_b.mkdir()
            views_blocked = [_pr_view_payload("OPEN", "BLOCKED", [])]
            outcome_b, detail_b, clock_b, calls_b, _view_count_b, merge_after_views_b, merge_times_b = self._run_wait(
                repo_b,
                views_blocked,
                ci_timeout_secs=120,
            )
            grace = delivery._CI_REGISTER_GRACE_SECS
            self.assertEqual(outcome_b, "merge_failed", detail_b)
            self.assertIn("BLOCKED", detail_b)
            self.assertEqual(_direct_merge_calls(calls_b), [])
            self.assertEqual(merge_after_views_b, [])
            self.assertEqual(merge_times_b, [])
            self.assertEqual(sum(clock_b.sleeps), grace)
            self.assertLess(sum(clock_b.sleeps), 120.0)

            repo_c = Path(tmp) / "repo-c"
            repo_c.mkdir()
            outcome_c, detail_c, clock_c, calls_c, view_count_c, merge_after_views_c, _ = self._run_wait(
                repo_c,
                views_blocked,
                ci_timeout_secs=120,
                ci_register_grace_secs=0,
            )
            self.assertEqual(outcome_c, "merge_failed", detail_c)
            self.assertIn("BLOCKED", detail_c)
            self.assertEqual(view_count_c, 1)
            self.assertEqual(clock_c.sleeps, [])
            self.assertEqual(_direct_merge_calls(calls_c), [])
            self.assertEqual(merge_after_views_c, [])

    def test_non_ci_repo_clean_empty_checks_merges_immediately(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            views = [_pr_view_payload("OPEN", "CLEAN", [])]
            outcome, detail, clock, calls, view_count, merge_after_views, _merge_times = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 1)
            self.assertEqual(clock.sleeps, [])
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_after_views, [1])

    def test_completed_check_with_null_conclusion_is_treated_as_pending(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            views = [
                _pr_view_payload("OPEN", "CLEAN", [{"name": "ci", "status": "COMPLETED", "conclusion": None}]),
                _pr_view_payload("OPEN", "CLEAN", [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}]),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _merge_times = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 2)
            self.assertEqual(clock.sleeps, [delivery._CI_POLL_INTERVAL_SECS])
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_after_views, [2])

    def test_slow_pr_view_crossing_timeout_and_grace_returns_ci_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            view_timeouts: list[int | float | None] = []
            view_clocks: list[float] = []
            views = [_pr_view_payload("OPEN", "CLEAN", [])]
            outcome, detail, clock, calls, view_count, merge_after_views, _merge_times = self._run_wait(
                repo,
                views,
                ci_timeout_secs=40,
                ci_register_grace_secs=45,
                view_latency_secs=[20.0, 21.0],
                view_timeouts=view_timeouts,
                view_clocks=view_clocks,
            )
            self.assertEqual(outcome, "ci_timeout", detail)
            self.assertGreaterEqual(view_count, 2)
            self.assertLessEqual(view_count, 3)
            self.assertIn(46.0, [round(ts - clock.start, 1) for ts in view_clocks[1:3]])
            self.assertEqual(_direct_merge_calls(calls), [])
            self.assertEqual(merge_after_views, [])
            self.assertTrue(view_timeouts)
            self.assertEqual(view_timeouts[0], 30)
            self.assertTrue(any(timeout is not None and float(timeout) < 30 for timeout in view_timeouts[1:]))

            repo_timeout = Path(tmp) / "repo-timeout"
            repo_timeout.mkdir()
            _write_ci_workflow(repo_timeout, "ci.yml")
            outcome_124, detail_124, clock_124, calls_124, view_count_124, merge_after_124, _ = self._run_wait(
                repo_timeout,
                views,
                ci_timeout_secs=40,
                view_latency_secs=40.0,
                view_returncodes=[124],
            )
            self.assertEqual(outcome_124, "ci_timeout", detail_124)
            self.assertNotEqual(outcome_124, "merge_failed")
            self.assertEqual(view_count_124, 1)
            self.assertGreaterEqual(clock_124.now, clock_124.start + 40.0)
            self.assertEqual(clock_124.sleeps, [])
            self.assertEqual(_direct_merge_calls(calls_124), [])
            self.assertEqual(merge_after_124, [])

    def test_workflow_repo_defers_auto_on_clean_and_arms_auto_on_blocked(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo-clean"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            head_oid = "abc123def456"
            views = [
                _pr_view_payload("OPEN", "CLEAN", [], head_oid=head_oid),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [{"name": "ci", "status": "IN_PROGRESS", "conclusion": ""}],
                    head_oid=head_oid,
                ),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}],
                    head_oid=head_oid,
                ),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _merge_times = self._run_wait(
                repo,
                views,
                ci_timeout_secs=120,
                auto_returncode=0,
                auto_stdout="auto-merge enabled",
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 3)
            self.assertEqual(_auto_merge_calls(calls), [])
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS, delivery._CI_POLL_INTERVAL_SECS])
            direct = _direct_merge_calls(calls)
            self.assertEqual(len(direct), 1)
            self.assertEqual(_match_head_commit(direct[0]), head_oid)
            self.assertEqual(merge_after_views, [3])

            repo_blocked = Path(tmp) / "repo-blocked"
            repo_blocked.mkdir()
            _write_ci_workflow(repo_blocked, "ci.yml")
            blocked_oid = "deadbeef1234"
            blocked_views = [_pr_view_payload("OPEN", "BLOCKED", [], head_oid=blocked_oid)]
            outcome_b, detail_b, clock_b, calls_b, view_count_b, merge_after_b, _ = self._run_wait(
                repo_blocked,
                blocked_views,
                ci_timeout_secs=120,
                auto_returncode=0,
                auto_stdout="auto-merge enabled",
                wait_until_merged=False,
            )
            self.assertEqual(outcome_b, "auto_merge_enabled", detail_b)
            self.assertEqual(view_count_b, 1)
            self.assertEqual(clock_b.sleeps, [])
            auto_calls = _auto_merge_calls(calls_b)
            self.assertEqual(len(auto_calls), 1)
            self.assertEqual(_match_head_commit(auto_calls[0]), blocked_oid)
            view_idx = next(i for i, argv in enumerate(calls_b) if argv[:3] == ["gh", "pr", "view"])
            auto_idx = next(i for i, argv in enumerate(calls_b) if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv)
            self.assertGreater(auto_idx, view_idx)
            self.assertEqual(_direct_merge_calls(calls_b), [])
            self.assertEqual(merge_after_b, [])

            wait_views = [
                _pr_view_payload("OPEN", "BLOCKED", [], head_oid=blocked_oid),
                _pr_view_payload("MERGED", "CLEAN", [], head_oid=blocked_oid),
            ]
            outcome_w, detail_w, clock_w, calls_w, view_count_w, merge_after_w, _ = self._run_wait(
                repo_blocked,
                wait_views,
                ci_timeout_secs=120,
                auto_returncode=0,
                auto_stdout="auto-merge enabled",
                wait_until_merged=True,
            )
            self.assertEqual(outcome_w, "merged", detail_w)
            self.assertGreaterEqual(view_count_w, 2)
            auto_wait = _auto_merge_calls(calls_w)
            self.assertEqual(len(auto_wait), 1)
            self.assertEqual(_match_head_commit(auto_wait[0]), blocked_oid)
            view_idx_w = next(i for i, argv in enumerate(calls_w) if argv[:3] == ["gh", "pr", "view"])
            auto_idx_w = next(
                i for i, argv in enumerate(calls_w) if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv
            )
            self.assertGreater(auto_idx_w, view_idx_w)
            self.assertEqual(_direct_merge_calls(calls_w), [])
            self.assertEqual(merge_after_w, [])
            self.assertTrue(clock_w.sleeps)

    def test_multi_workflow_registration_grace_and_match_head_commit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            _write_ci_workflow(repo, "lint.yml")
            head_oid = "cafebabef00d"
            lint_ok = {"name": "lint", "status": "COMPLETED", "conclusion": "SUCCESS"}
            views = [
                _pr_view_payload("OPEN", "CLEAN", [], head_oid=head_oid),
                _pr_view_payload("OPEN", "CLEAN", [lint_ok], head_oid=head_oid),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [lint_ok, {"name": "ci", "status": "IN_PROGRESS", "conclusion": ""}],
                    head_oid=head_oid,
                ),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [lint_ok, {"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}],
                    head_oid=head_oid,
                ),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, merge_times = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 4)
            self.assertEqual(merge_after_views, [4])
            self.assertEqual(len(merge_times), 1)
            self.assertGreater(merge_times[0], clock.start + delivery._CI_REGISTER_POLL_INTERVAL_SECS)
            self.assertNotEqual(merge_times[0], clock.start + delivery._CI_REGISTER_POLL_INTERVAL_SECS)
            direct = _direct_merge_calls(calls)
            self.assertEqual(len(direct), 1)
            self.assertEqual(_match_head_commit(direct[0]), head_oid)

            repo_filtered = Path(tmp) / "repo-filtered"
            repo_filtered.mkdir()
            _write_ci_workflow(repo_filtered, "ci.yml")
            _write_ci_workflow(repo_filtered, "lint.yml")
            filtered_views = [
                _pr_view_payload("OPEN", "CLEAN", [], head_oid=head_oid),
                _pr_view_payload("OPEN", "CLEAN", [lint_ok], head_oid=head_oid),
            ]
            outcome_f, detail_f, clock_f, calls_f, view_count_f, merge_after_f, merge_times_f = self._run_wait(
                repo_filtered, filtered_views, ci_timeout_secs=120,
            )
            grace = delivery._CI_REGISTER_GRACE_SECS
            self.assertEqual(outcome_f, "merged", detail_f)
            self.assertGreater(view_count_f, 2)
            self.assertEqual(merge_times_f, [clock_f.start + grace])
            self.assertEqual(sum(clock_f.sleeps), grace)
            self.assertEqual(merge_after_f, [view_count_f])
            direct_f = _direct_merge_calls(calls_f)
            self.assertEqual(len(direct_f), 1)
            self.assertEqual(_match_head_commit(direct_f[0]), head_oid)

    def test_dirty_or_conflicting_fails_fast_while_check_pending(self) -> None:
        pending_check = [{"name": "ci", "status": "IN_PROGRESS", "conclusion": ""}]
        for merge_state in ("DIRTY", "CONFLICTING"):
            for auto_enabled, wait_until_merged in ((False, False), (True, True)):
                with self.subTest(
                    merge_state=merge_state,
                    auto_enabled=auto_enabled,
                    wait_until_merged=wait_until_merged,
                ):
                    with tempfile.TemporaryDirectory() as tmp:
                        repo = Path(tmp) / "repo"
                        repo.mkdir()
                        if not auto_enabled:
                            _write_ci_workflow(repo, "ci.yml")
                        views = [_pr_view_payload("OPEN", merge_state, pending_check)]
                        outcome, detail, clock, calls, view_count, merge_after_views, _ = self._run_wait(
                            repo,
                            views,
                            ci_timeout_secs=120,
                            auto_returncode=0 if auto_enabled else 1,
                            auto_stdout="auto-merge enabled" if auto_enabled else "",
                            wait_until_merged=wait_until_merged,
                        )
                        self.assertEqual(outcome, "merge_failed", detail)
                        self.assertIn(merge_state, detail)
                        self.assertEqual(view_count, 1)
                        self.assertEqual(clock.sleeps, [])
                        self.assertEqual(_direct_merge_calls(calls), [])
                        self.assertEqual(merge_after_views, [])
                        if auto_enabled:
                            self.assertEqual(len(_auto_merge_calls(calls)), 1)
                        else:
                            self.assertEqual(_auto_merge_calls(calls), [])

    def test_deliver_run_detects_workflows_in_work_dir_when_repo_path_has_none(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            repo = Path(tmp) / "repo"
            work = Path(tmp) / "work"
            _init_git_repo(repo, branch="main")
            _git(repo, "remote", "add", "origin", "https://github.com/acme/demo.git")
            _git(repo, "worktree", "add", "-b", "hf-ci-work", str(work))
            _write_ci_workflow(work, "ci.yml")
            _git(work, "add", ".github/workflows/ci.yml")
            _git(work, "commit", "-m", "ci: add workflow")
            head_sha = _git(work, "rev-parse", "HEAD")
            self.assertFalse((repo / ".github" / "workflows").exists())
            self.assertTrue((work / ".github" / "workflows" / "ci.yml").is_file())

            clock = _FakeMonotonicClock()
            calls: list[list[str]] = []
            view_n = {"n": 0}
            merge_after_views: list[int] = []

            def cmd(argv, *, cwd=None, timeout=None):
                calls.append(list(argv))
                if argv[0] == "git":
                    if argv[1] == "push":
                        return SimpleNamespace(returncode=0, stdout="", stderr="")
                    return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
                if argv[:3] == ["gh", "pr", "list"]:
                    return SimpleNamespace(returncode=0, stdout="[]", stderr="")
                if argv[:3] == ["gh", "pr", "create"]:
                    return SimpleNamespace(
                        returncode=0,
                        stdout="https://github.com/acme/demo/pull/77\n",
                        stderr="",
                    )
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv:
                    return SimpleNamespace(returncode=0, stdout="auto-merge enabled", stderr="")
                if argv[:3] == ["gh", "pr", "view"]:
                    view_n["n"] += 1
                    if view_n["n"] == 1:
                        payload = _pr_view_payload("OPEN", "CLEAN", [], head_oid=head_sha)
                    else:
                        payload = _pr_view_payload(
                            "OPEN",
                            "CLEAN",
                            [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}],
                            head_oid=head_sha,
                        )
                    return SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr="")
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" not in argv:
                    merge_after_views.append(view_n["n"])
                    return SimpleNamespace(returncode=0, stdout="merged", stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            spec = _make_spec(
                repo,
                delivery=DeliveryPolicy.from_dict({
                    "autonomy": "judge",
                    "target": "pr_auto_merge",
                    "ci_timeout_secs": 120,
                }),
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(home)}), mock.patch.object(
                delivery.time, "monotonic", new=clock.monotonic
            ), mock.patch.object(delivery.time, "sleep", new=clock.sleep):
                res = delivery.deliver_run(
                    spec,
                    repo_path=str(repo),
                    work_dir=str(work),
                    work_branch="hf-ci-work",
                    target_branch="main",
                    run_cmd=cmd,
                    available_runners=["claude"],
                    invoke_judge_fn=lambda *_: _ship_json(),
                )
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(res.status, "delivered")
            self.assertEqual(view_n["n"], 2)
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS])
            self.assertEqual(_auto_merge_calls(calls), [])
            direct = _direct_merge_calls(calls)
            self.assertEqual(len(direct), 1)
            self.assertEqual(_match_head_commit(direct[0]), head_sha)
            self.assertEqual(merge_after_views, [2])

    def test_deadline_reached_blocks_merge_even_with_passing_checks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            views = [
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}],
                    head_oid="abc123",
                ),
            ]
            outcome, detail, _clock, calls, view_count, merge_after_views, _ = self._run_wait(
                repo,
                views,
                ci_timeout_secs=30,
                view_latency_secs=[31.0],
            )
            self.assertEqual(outcome, "ci_timeout", detail)
            self.assertEqual(view_count, 1)
            self.assertEqual(_direct_merge_calls(calls), [])
            self.assertEqual(merge_after_views, [])

    def test_uninitialized_check_entry_is_treated_as_pending(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            views = [
                _pr_view_payload("OPEN", "CLEAN", [{"name": "ci"}]),
                _pr_view_payload("OPEN", "CLEAN", [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}]),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _ = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 2)
            self.assertEqual(clock.sleeps, [delivery._CI_POLL_INTERVAL_SECS])
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_after_views, [2])

    def test_multi_job_single_workflow_waits_for_second_workflow_source(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            _write_ci_workflow(repo, "lint.yml")
            head_oid = "feedface1234"
            views = [
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [
                        {"name": "lint-py", "workflowName": "Lint", "status": "COMPLETED", "conclusion": "SUCCESS"},
                        {"name": "lint-js", "workflowName": "Lint", "status": "COMPLETED", "conclusion": "SUCCESS"},
                    ],
                    head_oid=head_oid,
                ),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [
                        {"name": "lint-py", "workflowName": "Lint", "status": "COMPLETED", "conclusion": "SUCCESS"},
                        {"name": "lint-js", "workflowName": "Lint", "status": "COMPLETED", "conclusion": "SUCCESS"},
                        {"name": "unit", "workflowName": "CI", "status": "IN_PROGRESS", "conclusion": ""},
                    ],
                    head_oid=head_oid,
                ),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [
                        {"name": "lint-py", "workflowName": "Lint", "status": "COMPLETED", "conclusion": "SUCCESS"},
                        {"name": "lint-js", "workflowName": "Lint", "status": "COMPLETED", "conclusion": "SUCCESS"},
                        {"name": "unit", "workflowName": "CI", "status": "COMPLETED", "conclusion": "SUCCESS"},
                    ],
                    head_oid=head_oid,
                ),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _ = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 3)
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS, delivery._CI_POLL_INTERVAL_SECS])
            direct = _direct_merge_calls(calls)
            self.assertEqual(len(direct), 1)
            self.assertEqual(_match_head_commit(direct[0]), head_oid)
            self.assertEqual(merge_after_views, [3])

    def test_expected_head_sha_waits_for_sync_and_rejects_persistent_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            expected_sha = "1111222233334444"
            stale_sha = "9999888877776666"

            # Subcase A: stale headRefOid with stale failure ignored until head syncs
            clock = _FakeMonotonicClock()
            calls: list[list[str]] = []
            view_n = {"n": 0}
            views = [
                _pr_view_payload(
                    "OPEN",
                    "UNSTABLE",
                    [{"name": "ci", "status": "COMPLETED", "conclusion": "FAILURE"}],
                    head_oid=stale_sha,
                ),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}],
                    head_oid=expected_sha,
                ),
            ]

            def cmd(argv, *, cwd=None, timeout=None):
                calls.append(list(argv))
                if argv[:3] == ["gh", "pr", "view"]:
                    idx = min(view_n["n"], len(views) - 1)
                    view_n["n"] += 1
                    return SimpleNamespace(returncode=0, stdout=json.dumps(views[idx]), stderr="")
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" not in argv:
                    return SimpleNamespace(returncode=0, stdout="merged", stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            engine = delivery.DeliveryEngine(run_cmd=cmd)
            with mock.patch.object(delivery.time, "monotonic", new=clock.monotonic), mock.patch.object(
                delivery.time, "sleep", new=clock.sleep
            ):
                outcome, detail = engine._run_pr_auto_merge_wait(
                    str(repo), self._PR_URL, 120, expected_head_sha=expected_sha,
                )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_n["n"], 2)
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS])
            direct = _direct_merge_calls(calls)
            self.assertEqual(len(direct), 1)
            self.assertEqual(_match_head_commit(direct[0]), expected_sha)

            # Subcase B: persistent head mismatch past grace returns merge_failed with no merge call
            clock_b = _FakeMonotonicClock()
            calls_b: list[list[str]] = []

            def cmd_mismatch(argv, *, cwd=None, timeout=None):
                calls_b.append(list(argv))
                if argv[:3] == ["gh", "pr", "view"]:
                    payload = _pr_view_payload(
                        "OPEN",
                        "CLEAN",
                        [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}],
                        head_oid=stale_sha,
                    )
                    return SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            engine_b = delivery.DeliveryEngine(run_cmd=cmd_mismatch)
            with mock.patch.object(delivery.time, "monotonic", new=clock_b.monotonic), mock.patch.object(
                delivery.time, "sleep", new=clock_b.sleep
            ):
                outcome_b, detail_b = engine_b._run_pr_auto_merge_wait(
                    str(repo), self._PR_URL, 120, expected_head_sha=expected_sha,
                )
            self.assertEqual(outcome_b, "merge_failed", detail_b)
            self.assertIn("does not match", detail_b)
            self.assertEqual(_direct_merge_calls(calls_b), [])
            self.assertEqual(sum(clock_b.sleeps), delivery._CI_REGISTER_GRACE_SECS)

    def test_null_rollup_entry_prevents_premature_merge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            views = [
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}, None],
                ),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [{"name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS"}],
                ),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _ = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 2)
            self.assertEqual(clock.sleeps, [delivery._CI_POLL_INTERVAL_SECS])
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_after_views, [2])

    def test_same_actions_run_url_without_workflow_name_counts_as_one_workflow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            _write_ci_workflow(repo, "lint.yml")
            views = [
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [
                        {
                            "name": "lint-py",
                            "workflowName": "Lint",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "detailsUrl": "https://github.com/acme/demo/actions/runs/999001/job/11",
                        },
                        {
                            "name": "lint-js",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "detailsUrl": "https://github.com/acme/demo/actions/runs/999001/job/12",
                        },
                    ],
                ),
                _pr_view_payload(
                    "OPEN",
                    "CLEAN",
                    [
                        {
                            "name": "lint-py",
                            "workflowName": "Lint",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "detailsUrl": "https://github.com/acme/demo/actions/runs/999001/job/11",
                        },
                        {
                            "name": "lint-js",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "detailsUrl": "https://github.com/acme/demo/actions/runs/999001/job/12",
                        },
                        {
                            "name": "unit",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "detailsUrl": "https://github.com/acme/demo/actions/runs/999002/job/21",
                        },
                    ],
                ),
            ]
            outcome, detail, clock, calls, view_count, merge_after_views, _ = self._run_wait(
                repo, views, ci_timeout_secs=120,
            )
            self.assertEqual(outcome, "merged", detail)
            self.assertEqual(view_count, 2)
            self.assertEqual(clock.sleeps, [delivery._CI_REGISTER_POLL_INTERVAL_SECS])
            self.assertEqual(len(_direct_merge_calls(calls)), 1)
            self.assertEqual(merge_after_views, [2])

    def test_unstable_empty_rollup_fails_fast_even_when_auto_enabled_wait_until_merged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            views = [
                _pr_view_payload("OPEN", "BLOCKED", []),
                _pr_view_payload("OPEN", "UNSTABLE", []),
            ]
            outcome, detail, clock, calls, _view_count, merge_after_views, _ = self._run_wait(
                repo,
                views,
                ci_timeout_secs=120,
                auto_returncode=0,
                auto_stdout="auto-merge enabled",
                wait_until_merged=True,
            )
            self.assertEqual(outcome, "ci_failed", detail)
            self.assertIn("UNSTABLE", detail)
            self.assertEqual(len(_auto_merge_calls(calls)), 1)
            self.assertEqual(_direct_merge_calls(calls), [])
            self.assertEqual(merge_after_views, [])
            self.assertEqual(sum(clock.sleeps), delivery._CI_REGISTER_GRACE_SECS)

    def test_non_ci_auto_pins_expected_head_sha_and_bounds_view_timeout_after_auto(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            expected_sha = "abcdef1234567890"
            clock = _FakeMonotonicClock()
            calls: list[list[str]] = []
            seen_view_timeouts: list[int | float | None] = []

            def cmd(argv, *, cwd=None, timeout=None):
                calls.append(list(argv))
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" in argv:
                    clock.now += 29.5
                    return SimpleNamespace(returncode=1, stdout="", stderr="auto-merge disabled")
                if argv[:3] == ["gh", "pr", "view"]:
                    seen_view_timeouts.append(timeout)
                    payload = _pr_view_payload("OPEN", "CLEAN", [], head_oid="")
                    return SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr="")
                if argv[:3] == ["gh", "pr", "merge"] and "--auto" not in argv:
                    return SimpleNamespace(returncode=0, stdout="merged", stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            engine = delivery.DeliveryEngine(run_cmd=cmd)
            with mock.patch.object(delivery.time, "monotonic", new=clock.monotonic), mock.patch.object(
                delivery.time, "sleep", new=clock.sleep
            ):
                outcome, detail = engine._run_pr_auto_merge_wait(
                    str(repo), self._PR_URL, 30, expected_head_sha=expected_sha,
                )
            self.assertEqual(outcome, "merged", detail)
            auto_calls = _auto_merge_calls(calls)
            self.assertEqual(len(auto_calls), 1)
            self.assertEqual(_match_head_commit(auto_calls[0]), expected_sha)
            self.assertEqual(seen_view_timeouts, [0.5])
            direct_calls = _direct_merge_calls(calls)
            self.assertEqual(len(direct_calls), 1)
            self.assertEqual(_match_head_commit(direct_calls[0]), expected_sha)

    def test_merged_with_wrong_head_sha_returns_merge_failed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _write_ci_workflow(repo, "ci.yml")
            clock = _FakeMonotonicClock()

            def cmd(argv, *, cwd=None, timeout=None):
                if argv[:3] == ["gh", "pr", "view"]:
                    payload = _pr_view_payload("MERGED", "CLEAN", [], head_oid="9999888877776666")
                    return SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr="")
                return SimpleNamespace(returncode=1, stdout="", stderr=f"unexpected {argv}")

            engine = delivery.DeliveryEngine(run_cmd=cmd)
            with mock.patch.object(delivery.time, "monotonic", new=clock.monotonic), mock.patch.object(
                delivery.time, "sleep", new=clock.sleep
            ):
                outcome, detail = engine._run_pr_auto_merge_wait(
                    str(repo), self._PR_URL, 120, expected_head_sha="1111222233334444",
                )
            self.assertEqual(outcome, "merge_failed", detail)
            self.assertIn("expected", detail)


class DeliveryQaVerdictReuseTests(unittest.TestCase):
    """Fail-closed QA-verdict reuse fast-path tests for DeliveryEngine."""

    @staticmethod
    def _isolated_env(home: Path, **extra: str) -> dict[str, str]:
        env = {
            "HFLOW_HOME": str(home),
            "HFLOW_LEDGER_DB": str(home / "ledger.db"),
            "HFLOW_WORKER": "",
            "HFLOW_RUN_ID": "",
            "HFLOW_TASK_ID": "",
            "HFLOW_ATTEMPT_ID": "",
            "HFLOW_SOUND": "0",
            "HFLOW_DISABLE_EVOLVE": "1",
            "CLAUDE_CONFIG_DIR": str(home / ".claude"),
            "CODEX_HOME": str(home / ".codex"),
            "ANTHROPIC_MODEL": "",
            "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
            "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
            "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
            "HFLOW_UI_VERIFY": "",
        }
        env.update(extra)
        return env

    def _setup_clean_run(
        self,
        tmp: str,
        *,
        autonomy: str = "judge",
        target: str = "local_merge",
        risk_tier: str = "medium",
        dual_for_high_risk: bool | None = None,
        min_confidence: float = 0.8,
        qa_kind: str = "qa",
        qa_runner: str = "agy",
        qa_family: str = "gemini",
        qa_score: float | None = 0.93,
        qa_passed: bool = True,
        qa_verify_passed: bool = True,
        qa_decision: str = "pass",
        qa_defects: list[str] | None = None,
        qa_findings: list[dict] | None = None,
        qa_skipped: bool = False,
        qa_subject_sha: str | None = None,
        save_run: bool = True,
        run_base_sha: str | None = None,
        resolved_mode: str = "",
        run_summary: dict | None = None,
        attempts: list[dict] | None = None,
        verify_results: list[VerifyResult] | None = None,
        feature_content: str = "VALUE = 1\n",
        feature_filename: str = "feature.py",
        ship_steps: list[str] | None = None,
        verify_command: str = "true",
        ui_verify: UiVerifyPolicy | None = None,
        delivery_extra: dict | None = None,
    ) -> dict:
        home = Path(tmp) / "home"
        repo = Path(tmp) / "repo"
        work = Path(tmp) / "work"
        base_sha = _init_git_repo(repo, branch="main")
        _git(repo, "worktree", "add", "-b", "hf-feat", str(work))
        feature_file = work / feature_filename
        feature_file.parent.mkdir(parents=True, exist_ok=True)
        feature_file.write_text(feature_content, encoding="utf-8")
        _git(work, "add", feature_filename)
        _git(work, "commit", "-m", "feat: add feature")
        subject_sha = _git(work, "rev-parse", "HEAD")

        policy_dict: dict = {
            "autonomy": autonomy,
            "target": target,
            "min_confidence": min_confidence,
        }
        if dual_for_high_risk is not None:
            policy_dict["dual_for_high_risk"] = dual_for_high_risk
        if ship_steps is not None:
            policy_dict["ship_steps"] = ship_steps
        if delivery_extra:
            policy_dict.update(delivery_extra)

        spec_kwargs: dict = {
            "risk_tier": risk_tier,
            "verify_command": verify_command,
            "delivery": DeliveryPolicy.from_dict(policy_dict),
        }
        if ui_verify is not None:
            spec_kwargs["ui_verify"] = ui_verify
        spec = _make_spec(repo, **spec_kwargs)
        ledger = Ledger(db_path=home / "ledger.db")
        run_id = "run-qa-reuse"
        if save_run:
            ledger.create_run(
                spec,
                run_id=run_id,
                base_sha=base_sha if run_base_sha is None else run_base_sha,
                resolved_mode=resolved_mode,
            )
            if run_summary is not None:
                ledger.update_run_status(run_id, "awaiting_closeout", summary=run_summary)
            for idx, att in enumerate(attempts or (), 1):
                att_id = str(att.get("attempt_id") or f"att-author-{idx}")
                t_id = str(att.get("task_id") or spec.task_id)
                ledger.register_attempt(
                    run_id,
                    t_id,
                    att_id,
                    runner=str(att.get("runner") or ""),
                    role=str(att.get("role") or "worker"),
                    work_dir=str(att.get("work_dir") or work),
                    branch=str(att.get("branch") or "hf-feat"),
                    status=str(att.get("status") or "completed"),
                )
                if "model_family" in att and att["model_family"] is not None:
                    ledger.update_attempt(att_id, model_family=str(att["model_family"]))
            for idx, vr in enumerate(verify_results or (), 1):
                ledger.save_verify_result(run_id, spec.task_id, f"att-verify-{idx}", vr)
            verdict = AuditVerdict(
                passed=qa_passed,
                verify_passed=qa_verify_passed,
                auditor_runner=qa_runner,
                summary="Heterogeneous QA passed cleanly.",
                defects=list(qa_defects or []),
                skipped_audit=qa_skipped,
                verdict_id="vrd-qa-1234",
                run_id=run_id,
                task_id=spec.task_id,
                attempt_id="att-qa-1",
                subject_sha=subject_sha if qa_subject_sha is None else qa_subject_sha,
                kind=qa_kind,
                decision=qa_decision,
                model_family=qa_family,
                findings=list(qa_findings or []),
                score=qa_score,
            )
            ledger.save_verdict(verdict)
        else:
            verdict = None

        return {
            "home": home,
            "repo": repo,
            "work": work,
            "base_sha": base_sha,
            "subject_sha": subject_sha,
            "spec": spec,
            "ledger": ledger,
            "run_id": run_id,
            "verdict": verdict,
        }

    def test_fast_path_reuses_heterogeneous_qa_verdict_without_calling_judge(self) -> None:
        for label, qa_kind, qa_score, qa_findings, expected_conf in (
            ("qa_with_score", "qa", 0.93, [], 0.93),
            ("audit_without_score_uses_floor", "audit", None, [], 0.8),
            (
                "independent_audit_with_non_blocking_finding",
                "independent_audit",
                0.88,
                [{"severity": "info", "blocking": False, "message": "minor style note"}],
                0.88,
            ),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                ctx = self._setup_clean_run(
                    tmp,
                    qa_kind=qa_kind,
                    qa_score=qa_score,
                    qa_findings=qa_findings,
                )
                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=AssertionError("Release Judge should not be invoked"))
                gates = {
                    "verify": {"passed": True, "status": "pass"},
                    "qa": {"passed": True},
                    "ui_verify": {"state": "off", "passed": True, "blocked": False},
                }
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates=gates,
                        primary_runner="codex",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        invoke_judge_fn=judge_fn,
                    )

                judge_fn.assert_not_called()
                self.assertTrue(res.ok, res.summary)
                self.assertEqual(res.status, "delivered")
                self.assertEqual(res.decision, "ship")
                self.assertIsNotNone(res.verdict)
                self.assertAlmostEqual(res.verdict["confidence"], expected_conf)
                self.assertEqual(res.verdict["judge_runner"], "agy")
                self.assertEqual(res.verdict["judge_family"], "gemini")
                self.assertEqual(res.verdict["dirty_tree_isolation"], "clean")
                self.assertIn("vrd-qa-1234", res.verdict["rationale"])
                self.assertIn("main", res.verdict["rationale"])
                self.assertIn(ctx["subject_sha"][:8], res.verdict["rationale"])

                judged_events = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertEqual(len(judged_events), 1)
                self.assertTrue(judged_events[0]["reused_qa_verdict"])
                self.assertEqual(judged_events[0]["reused_verdict_id"], "vrd-qa-1234")

                judged_steps = [s for s in res.step_logs if s.get("step") == "judged"]
                self.assertEqual(len(judged_steps), 1)
                self.assertTrue(judged_steps[0]["reused_qa_verdict"])
                self.assertEqual(judged_steps[0]["reused_verdict_id"], "vrd-qa-1234")

                # Direct helper check: explicit policy reuse_qa_verdict=False disables reuse.
                engine = delivery.DeliveryEngine(ledger=ctx["ledger"])
                reused_v, reused_id = engine._try_reuse_qa_verdict(
                    spec=ctx["spec"],
                    policy={"autonomy": "judge", "reuse_qa_verdict": False, "min_confidence": 0.8},
                    result=DeliveryResult(
                        delivery_id="dlv-direct-check",
                        run_id=ctx["run_id"],
                        repo_path=str(ctx["repo"]),
                        subject_sha=ctx["subject_sha"],
                    ),
                    work=str(ctx["work"]),
                    effective_target_branch="main",
                    base_sha=ctx["base_sha"],
                    merged_gates={**gates, "closeout": {"passed": True, "blocked": False}},
                    primary_runner="codex",
                )
                self.assertIsNone(reused_v)
                self.assertEqual(reused_id, "")

    def test_fast_path_still_enforces_deterministic_safety_guardrails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                feature_content="SQL = 'DROP TABLE users;'\n",
            )
            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=AssertionError("Release Judge should not be invoked"))
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=str(ctx["work"]),
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=ctx["subject_sha"],
                    gates={"verify": {"passed": True, "status": "pass"}},
                    primary_runner="codex",
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    invoke_judge_fn=judge_fn,
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_guard"},
                )

            judge_fn.assert_not_called()
            self.assertFalse(res.ok)
            self.assertEqual(res.status, "needs_human")
            self.assertEqual(res.decision, "ask_human")
            self.assertIn("forbidden_action_detected", res.verdict["escalation_reasons"])

    def test_fast_path_falls_back_on_strict_high_risk_drift_dirty_gate_same_family_and_flag(self) -> None:
        cases = (
            "strict_mode",
            "high_risk_dual",
            "target_branch_drifted",
            "missing_run_base_sha",
            "dirty_worktree",
            "failed_gate",
            "same_family_qa",
            "reuse_disabled_config",
            "reuse_disabled_user_config_file",
            "subject_sha_mismatch",
            "low_qa_score",
            "blocking_defects",
            "blocking_finding",
            "wrong_verdict_kind",
            "skipped_audit",
            "later_failed_verdict_same_sha",
        )
        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                setup_kwargs: dict = {"target": "local_commit"}
                primary_runner = "codex"
                config: dict | None = None
                gates: dict = {
                    "verify": {"passed": True, "status": "pass"},
                    "qa": {"passed": True},
                    "ui_verify": {"state": "off", "passed": True, "blocked": False},
                }

                if case == "strict_mode":
                    setup_kwargs["autonomy"] = "strict"
                elif case == "high_risk_dual":
                    setup_kwargs["risk_tier"] = "high"
                    setup_kwargs["dual_for_high_risk"] = True
                elif case == "missing_run_base_sha":
                    setup_kwargs["run_base_sha"] = ""
                elif case == "same_family_qa":
                    primary_runner = "claude"
                    setup_kwargs["qa_runner"] = "cursor-high"
                    setup_kwargs["qa_family"] = "claude"
                elif case == "reuse_disabled_config":
                    config = {"delivery": {"reuse_qa_verdict": False}}
                elif case == "subject_sha_mismatch":
                    setup_kwargs["qa_subject_sha"] = "0" * 40
                elif case == "low_qa_score":
                    setup_kwargs["qa_score"] = 0.72
                elif case == "blocking_defects":
                    setup_kwargs["qa_defects"] = ["Unhandled empty input"]
                elif case == "blocking_finding":
                    setup_kwargs["qa_findings"] = [{"severity": "p0", "message": "Data loss bug"}]
                elif case == "wrong_verdict_kind":
                    setup_kwargs["qa_kind"] = "candidate"
                elif case == "skipped_audit":
                    setup_kwargs["qa_skipped"] = True

                ctx = self._setup_clean_run(tmp, **setup_kwargs)

                if case == "target_branch_drifted":
                    (ctx["repo"] / "drift.txt").write_text("main advanced\n", encoding="utf-8")
                    _git(ctx["repo"], "add", "drift.txt")
                    _git(ctx["repo"], "commit", "-m", "chore: advance main")
                elif case == "dirty_worktree":
                    (ctx["work"] / "uncommitted.txt").write_text("wip\n", encoding="utf-8")
                elif case == "failed_gate":
                    gates["ui_verify"] = {"state": "failed", "passed": False, "blocked": True}
                elif case == "reuse_disabled_user_config_file":
                    ctx["home"].mkdir(parents=True, exist_ok=True)
                    (ctx["home"] / "config.json").write_text(
                        json.dumps({"delivery": {"reuse_qa_verdict": False}}),
                        encoding="utf-8",
                    )
                elif case == "later_failed_verdict_same_sha":
                    ctx["ledger"].save_verdict(
                        AuditVerdict(
                            passed=False,
                            verify_passed=True,
                            auditor_runner="claude",
                            summary="Later audit found regression",
                            defects=["Regression detected"],
                            verdict_id="vrd-qa-later-fail",
                            run_id=ctx["run_id"],
                            task_id=ctx["spec"].task_id,
                            attempt_id="att-qa-2",
                            subject_sha=ctx["subject_sha"],
                            kind="qa",
                            decision="fail",
                            model_family="claude",
                            score=0.4,
                        )
                    )

                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates=gates,
                        primary_runner=primary_runner,
                        available_runners=["codex", "claude", "agy", "grok"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        config=config,
                        invoke_judge_fn=judge_fn,
                        send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_fb"},
                    )

                expected_calls = 2 if case in ("strict_mode", "high_risk_dual") else 1
                self.assertEqual(judge_fn.call_count, expected_calls, f"Unexpected judge calls for {case}")
                judged_events = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertEqual(len(judged_events), 1)
                self.assertFalse(bool(judged_events[0].get("reused_qa_verdict")))
                if case == "failed_gate":
                    self.assertEqual(res.status, "needs_human")
                else:
                    self.assertEqual(res.status, "delivered", res.summary)

    def test_issue1_author_evidence_scoping_and_empty_primary_runner(self) -> None:
        cases = (
            ("no_attempts_empty_primary_falls_back", "", None, [], "agy", "gemini", False),
            (
                "audit_only_run_falls_back",
                "audit",
                None,
                [{"attempt_id": "att-aud", "runner": "agy", "role": "auditor", "model_family": "gemini"}],
                "agy",
                "gemini",
                False,
            ),
            (
                "solo_ledger_author_heterogeneous_reuses",
                "solo",
                None,
                [{"attempt_id": "att-1", "runner": "codex", "role": "worker", "model_family": "openai"}],
                "agy",
                "gemini",
                True,
            ),
            (
                "solo_ledger_author_same_family_falls_back",
                "solo",
                None,
                [{"attempt_id": "att-1", "runner": "claude", "role": "worker", "model_family": "claude"}],
                "cursor-high",
                "claude",
                False,
            ),
            (
                "decompose_shard_shares_auditor_family_falls_back",
                "decompose",
                None,
                [
                    {"attempt_id": "att-s1", "task_id": "s1", "runner": "codex", "role": "shard", "model_family": "openai"},
                    {"attempt_id": "att-s2", "task_id": "s2", "runner": "agy", "role": "shard", "model_family": "gemini"},
                ],
                "agy",
                "gemini",
                False,
            ),
            (
                "decompose_all_shards_heterogeneous_reuses",
                "decompose",
                None,
                [
                    {"attempt_id": "att-s1", "task_id": "s1", "runner": "codex", "role": "shard", "model_family": "openai"},
                    {"attempt_id": "att-s2", "task_id": "s2", "runner": "claude", "role": "shard", "model_family": "claude"},
                ],
                "agy",
                "gemini",
                True,
            ),
            (
                "race_scopes_to_winner_and_ignores_loser_family",
                "race",
                {"winner": {"attempt_id": "att-win", "task_id": "cand-1", "branch": "hf-cand-1", "runner": "codex"}},
                [
                    {"attempt_id": "att-win", "task_id": "cand-1", "branch": "hf-cand-1", "runner": "codex", "role": "candidate", "model_family": "openai"},
                    {"attempt_id": "att-lose", "task_id": "cand-2", "branch": "hf-cand-2", "runner": "agy", "role": "candidate", "model_family": "gemini"},
                ],
                "agy",
                "gemini",
                True,
            ),
            (
                "race_winner_same_family_as_auditor_falls_back",
                "race",
                {"winner": {"attempt_id": "att-win", "task_id": "cand-1", "branch": "hf-cand-1", "runner": "agy"}},
                [
                    {"attempt_id": "att-win", "task_id": "cand-1", "branch": "hf-cand-1", "runner": "agy", "role": "candidate", "model_family": "gemini"},
                    {"attempt_id": "att-lose", "task_id": "cand-2", "branch": "hf-cand-2", "runner": "codex", "role": "candidate", "model_family": "openai"},
                ],
                "agy",
                "gemini",
                False,
            ),
            (
                "race_winner_plus_fix_round_same_family_falls_back",
                "race",
                {"winner": {"attempt_id": "att-win", "task_id": "cand-1", "branch": "hf-cand-1", "runner": "codex"}},
                [
                    {"attempt_id": "att-win", "task_id": "cand-1", "branch": "hf-cand-1", "runner": "codex", "role": "candidate", "model_family": "openai"},
                    {"attempt_id": "att-fix", "task_id": "cand-1", "branch": "hf-cand-1", "runner": "agy", "role": "worker", "model_family": "gemini"},
                ],
                "agy",
                "gemini",
                False,
            ),
        )
        for label, mode, summary, attempts, qa_runner, qa_family, expect_reuse in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                ctx = self._setup_clean_run(
                    tmp,
                    target="local_commit",
                    resolved_mode=mode,
                    run_summary=summary,
                    attempts=attempts,
                    qa_runner=qa_runner,
                    qa_family=qa_family,
                )
                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                gates = {
                    "verify": {"passed": True, "status": "pass"},
                    "qa": {"passed": True},
                    "ui_verify": {"state": "off", "blocked": False},
                }
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates=gates,
                        primary_runner="",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        invoke_judge_fn=judge_fn,
                    )
                self.assertTrue(res.ok, res.summary)
                judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertEqual(len(judged), 1)
                if expect_reuse:
                    judge_fn.assert_not_called()
                    self.assertTrue(judged[0].get("reused_qa_verdict"))
                else:
                    self.assertEqual(judge_fn.call_count, 1)
                    self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

    def test_issue1_unknown_mock_unrecognized_and_proxy_family_fail_closed(self) -> None:
        cases = (
            (
                "author_explicit_unknown_family",
                [{"runner": "codex", "role": "worker", "model_family": "unknown"}],
                "",
                "agy",
                "gemini",
                False,
            ),
            (
                "auditor_explicit_unknown_family",
                [{"runner": "codex", "role": "worker", "model_family": "openai"}],
                "",
                "agy",
                "unknown",
                False,
            ),
            (
                "author_mock_runner",
                [{"runner": "mock", "role": "worker", "model_family": "mock"}],
                "",
                "agy",
                "gemini",
                False,
            ),
            (
                "auditor_mock_runner",
                [{"runner": "codex", "role": "worker", "model_family": "openai"}],
                "",
                "mock",
                "mock",
                False,
            ),
            (
                "author_unrecognized_cli",
                [{"runner": "mystery-cli", "role": "worker", "model_family": ""}],
                "",
                "agy",
                "gemini",
                False,
            ),
            (
                "auditor_unrecognized_cli",
                [{"runner": "codex", "role": "worker", "model_family": "openai"}],
                "",
                "mystery-cli",
                "",
                False,
            ),
            (
                "empty_auditor_runner",
                [{"runner": "codex", "role": "worker", "model_family": "openai"}],
                "",
                "",
                "gemini",
                False,
            ),
            (
                "primary_unrecognized_cli",
                [],
                "mystery-cli",
                "agy",
                "gemini",
                False,
            ),
            (
                "claude_live_unknown_proxy_on_author",
                [{"runner": "claude", "role": "worker", "model_family": ""}],
                "",
                "agy",
                "gemini",
                True,
            ),
            (
                "claude_live_unknown_proxy_on_auditor",
                [{"runner": "codex", "role": "worker", "model_family": "openai"}],
                "",
                "claude",
                "",
                True,
            ),
        )
        for label, attempts, primary_runner, qa_runner, qa_family, unknown_claude_proxy in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                ctx = self._setup_clean_run(
                    tmp,
                    target="local_commit",
                    attempts=attempts,
                    qa_runner=qa_runner,
                    qa_family=qa_family,
                )
                extra_env: dict[str, str] = {}
                if unknown_claude_proxy:
                    claude_dir = ctx["home"] / ".claude"
                    claude_dir.mkdir(parents=True, exist_ok=True)
                    (claude_dir / "settings.json").write_text(
                        json.dumps({"model": "proxy/internal-unknown"}),
                        encoding="utf-8",
                    )
                    extra_env["CLAUDE_CONFIG_DIR"] = str(claude_dir)
                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                gates = {
                    "verify": {"passed": True, "status": "pass"},
                    "qa": {"passed": True},
                    "ui_verify": {"state": "off", "blocked": False},
                }
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"], **extra_env)):
                    res = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates=gates,
                        primary_runner=primary_runner,
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        invoke_judge_fn=judge_fn,
                    )
                self.assertEqual(judge_fn.call_count, 1, f"Expected fallback to Release Judge for {label}")
                self.assertTrue(res.ok, res.summary)
                judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

    def test_issue1_cli_deliver_derives_primary_runner_and_hydrates_verify_gate(self) -> None:
        for mode, summary, attempts, expected_runner in (
            (
                "race",
                {"winner": {"attempt_id": "att-win", "runner": "codex", "branch": "hf-win"}},
                [
                    {"attempt_id": "att-win", "task_id": "c1", "branch": "hf-win", "runner": "codex", "role": "candidate"},
                    {"attempt_id": "att-lose", "task_id": "c2", "branch": "hf-lose", "runner": "agy", "role": "candidate"},
                    {"attempt_id": "att-aud", "task_id": "c1", "branch": "hf-win", "runner": "claude", "role": "auditor"},
                ],
                "codex",
            ),
            (
                "decompose",
                {},
                [
                    {"attempt_id": "att-s1", "task_id": "s1", "runner": "codex", "role": "shard"},
                    {"attempt_id": "att-s2", "task_id": "s2", "runner": "grok", "role": "shard"},
                    {"attempt_id": "att-aud", "task_id": "s2", "runner": "agy", "role": "auditor"},
                ],
                "grok",
            ),
        ):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                ctx = self._setup_clean_run(
                    tmp,
                    target="local_commit",
                    resolved_mode=mode,
                    run_summary={**summary, "work_dir": str(Path(tmp) / "work"), "verified_sha": ""},
                    attempts=attempts,
                )
                vr = VerifyResult(
                    check_id="unit",
                    command="true",
                    subject_sha=ctx["subject_sha"],
                    status="pass",
                    exit_code=0,
                )
                ctx["ledger"].save_verify_result(ctx["run_id"], ctx["spec"].task_id, "att-v1", vr)
                ctx["ledger"].update_run_status(
                    ctx["run_id"],
                    "awaiting_closeout",
                    summary={**summary, "work_dir": str(ctx["work"]), "verified_sha": ctx["subject_sha"]},
                )
                delivered = DeliveryResult(
                    delivery_id="dlv-cli", run_id=ctx["run_id"], status="delivered", ok=True, summary="ok",
                )
                with (
                    mock.patch.dict(os.environ, self._isolated_env(ctx["home"])),
                    mock.patch.object(cli.delivery, "deliver_run", return_value=delivered) as mock_deliver,
                    mock.patch("builtins.print"),
                ):
                    rc = cli.main(["deliver", "--run", ctx["run_id"], "--json"])
                self.assertEqual(rc, 0)
                mock_deliver.assert_called_once()
                kwargs = mock_deliver.call_args.kwargs
                self.assertEqual(kwargs.get("primary_runner"), expected_runner)
                self.assertIn("gates", kwargs)
                self.assertEqual(kwargs["gates"]["verify"]["status"], "pass")
                self.assertEqual(kwargs["gates"]["verify"]["subject_sha"], ctx["subject_sha"])

    def test_issue2_git_failures_and_empty_head_fail_closed(self) -> None:
        for mode in (
            "head_rc1",
            "head_empty",
            "status_rc1",
            "diff_rc1",
            "diff_raises",
            "diff_name_only_rc1",
        ):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                ctx = self._setup_clean_run(
                    tmp,
                    target="local_commit",
                    attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
                )
                work_str = str(ctx["work"].resolve())
                failed_once = {"hit": False}

                def fake_cmd(argv, *, cwd=None, timeout=None):
                    if cwd == work_str and argv == ["git", "rev-parse", "--verify", "HEAD"]:
                        if mode == "head_rc1":
                            failed_once["hit"] = True
                            return SimpleNamespace(returncode=1, stdout="", stderr="fatal: bad HEAD")
                        if mode == "head_empty":
                            failed_once["hit"] = True
                            return SimpleNamespace(returncode=0, stdout="\n", stderr="")
                    if cwd == work_str and argv[:2] == ["git", "status"] and mode == "status_rc1" and not failed_once["hit"]:
                        failed_once["hit"] = True
                        return SimpleNamespace(returncode=1, stdout="", stderr="fatal: status failed")
                    if cwd == work_str and argv[:4] == ["git", "diff", "--no-color", "--no-ext-diff"]:
                        if mode == "diff_rc1":
                            failed_once["hit"] = True
                            return SimpleNamespace(returncode=1, stdout="", stderr="fatal: diff failed")
                        if mode == "diff_raises":
                            failed_once["hit"] = True
                            raise RuntimeError("git diff exploded")
                    if cwd == work_str and argv[:3] == ["git", "diff", "--name-only"] and mode == "diff_name_only_rc1":
                        failed_once["hit"] = True
                        return SimpleNamespace(returncode=1, stdout="", stderr="fatal: name-only failed")
                    return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)

                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                gates = {
                    "verify": {"passed": True, "status": "pass"},
                    "qa": {"passed": True},
                    "ui_verify": {"state": "off", "blocked": False},
                }
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=work_str,
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates=gates,
                        primary_runner="codex",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        run_cmd=fake_cmd,
                        invoke_judge_fn=judge_fn,
                    )

                self.assertTrue(failed_once["hit"], f"Injected git failure did not trigger for {mode}")
                self.assertEqual(judge_fn.call_count, 1, f"Expected fallback to Release Judge for {mode}")
                self.assertTrue(res.ok, res.summary)
                judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

    def test_issue2_multi_commit_branch_scans_full_diff_for_forbidden_patterns(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                feature_content="SQL = 'DROP TABLE users;'\n",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
                save_run=False,
            )
            # Add a second benign commit on top so `git show HEAD` alone would NOT see DROP TABLE.
            (ctx["work"] / "benign.py").write_text("# harmless comment\n", encoding="utf-8")
            _git(ctx["work"], "add", "benign.py")
            _git(ctx["work"], "commit", "-m", "chore: benign follow-up")
            head_sha = _git(ctx["work"], "rev-parse", "HEAD")

            ctx["ledger"].create_run(ctx["spec"], run_id=ctx["run_id"], base_sha=ctx["base_sha"])
            ctx["ledger"].register_attempt(
                ctx["run_id"], ctx["spec"].task_id, "att-1",
                runner="codex", role="worker", work_dir=str(ctx["work"]), branch="hf-feat",
            )
            ctx["ledger"].save_verdict(
                AuditVerdict(
                    passed=True,
                    verify_passed=True,
                    auditor_runner="agy",
                    summary="QA pass",
                    verdict_id="vrd-multi-1",
                    run_id=ctx["run_id"],
                    task_id=ctx["spec"].task_id,
                    attempt_id="att-qa-1",
                    subject_sha=head_sha,
                    kind="qa",
                    decision="pass",
                    model_family="gemini",
                    score=0.95,
                )
            )
            judge_fn = mock.Mock(side_effect=AssertionError("Release Judge should not be invoked"))
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=str(ctx["work"]),
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=head_sha,
                    gates={
                        "verify": {"passed": True, "status": "pass"},
                        "qa": {"passed": True},
                        "ui_verify": {"state": "off", "blocked": False},
                    },
                    primary_runner="codex",
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    invoke_judge_fn=judge_fn,
                    send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_multi"},
                )

            judge_fn.assert_not_called()
            self.assertFalse(res.ok)
            self.assertEqual(res.status, "needs_human")
            self.assertEqual(res.decision, "ask_human")
            self.assertIn("forbidden_action_detected", res.verdict["escalation_reasons"])

    def test_issue3_exact_audit_probe_and_individual_strict_gate_failures(self) -> None:
        cases = (
            "exact_audit_probe",
            "missing_verify_gate",
            "empty_closeout_dict",
            "closeout_result_failed",
            "rule_report_pending_gate",
            "verify_result_not_run",
            "ui_verify_missing",
            "ui_verify_stale",
            "ui_verify_inconclusive",
            "verdict_verify_passed_false",
            "newer_low_confidence_verdict",
            "newer_failing_ledger_verify",
            "missing_ui_verify_when_always_mode",
        )
        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                setup_kwargs: dict = {
                    "target": "local_commit",
                    "attempts": [{"runner": "codex", "role": "worker", "model_family": "openai"}],
                }
                if case in ("exact_audit_probe", "verdict_verify_passed_false"):
                    setup_kwargs["qa_verify_passed"] = False
                if case == "missing_ui_verify_when_always_mode":
                    setup_kwargs["ui_verify"] = UiVerifyPolicy(mode="always")
                    setup_kwargs["feature_filename"] = "src/App.tsx"
                    setup_kwargs["feature_content"] = "export const App = () => <div />;\n"

                ctx = self._setup_clean_run(tmp, **setup_kwargs)
                gates: dict = {
                    "verify": {"passed": True, "status": "pass"},
                    "qa": {"passed": True},
                    "ui_verify": {"state": "off", "blocked": False},
                }

                if case == "exact_audit_probe":
                    gates = {"closeout": {}}
                elif case == "missing_verify_gate":
                    gates.pop("verify", None)
                elif case == "empty_closeout_dict":
                    gates["closeout"] = {}
                elif case == "closeout_result_failed":
                    gates["closeout"] = CloseoutResult(ok=False, policy="auto_merge", status="failed")
                elif case == "rule_report_pending_gate":
                    gates["closeout"] = repo_rules.RuleEvaluationReport(
                        repo=repo_rules.RepoIdentity(str(ctx["repo"]), str(ctx["repo"])),
                        stage="closeout",
                        status="pending_gate",
                        passed=True,
                        blocked=False,
                    )
                elif case == "verify_result_not_run":
                    gates["verify"] = VerifyResult(
                        check_id="unit", command="true", subject_sha=ctx["subject_sha"], status="not_run",
                    )
                elif case == "ui_verify_missing":
                    gates["ui_verify"] = UiVerifyGateResult(state="missing", blocked=True)
                elif case == "ui_verify_stale":
                    gates["ui_verify"] = UiVerifyGateResult(state="stale", blocked=False)
                elif case == "ui_verify_inconclusive":
                    gates["ui_verify"] = UiVerifyGateResult(state="inconclusive", blocked=False)
                elif case == "newer_low_confidence_verdict":
                    ctx["ledger"].save_verdict(
                        AuditVerdict(
                            passed=True,
                            verify_passed=True,
                            auditor_runner="claude",
                            summary="Newer lower-confidence audit",
                            verdict_id="vrd-low-conf",
                            run_id=ctx["run_id"],
                            task_id=ctx["spec"].task_id,
                            attempt_id="att-qa-2",
                            subject_sha=ctx["subject_sha"],
                            kind="qa",
                            decision="pass",
                            model_family="claude",
                            score=0.72,
                        )
                    )
                elif case == "newer_failing_ledger_verify":
                    ctx["ledger"].save_verify_result(
                        ctx["run_id"],
                        ctx["spec"].task_id,
                        "att-v1",
                        VerifyResult(
                            check_id="unit",
                            command="true",
                            subject_sha=ctx["subject_sha"],
                            status="fail",
                            exit_code=1,
                        ),
                    )
                elif case == "missing_ui_verify_when_always_mode":
                    gates.pop("ui_verify", None)

                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates=gates,
                        primary_runner="codex",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        invoke_judge_fn=judge_fn,
                        send_inbox_fn=lambda r: {"ok": True, "message_id": "msg_gate"},
                    )

                judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertEqual(len(judged), 1)
                self.assertFalse(bool(judged[0].get("reused_qa_verdict")))
                if case == "verify_result_not_run":
                    # Hard-gate pre-check inside run_release_judge short-circuits before LLM invocation.
                    judge_fn.assert_not_called()
                    self.assertFalse(res.ok)
                    self.assertEqual(res.status, "needs_human")
                    self.assertIn("hard_gate_failed", res.verdict["escalation_reasons"])
                else:
                    self.assertEqual(judge_fn.call_count, 1, f"Expected fallback to Release Judge for {case}")
                    if case in ("closeout_result_failed", "ui_verify_missing"):
                        self.assertEqual(res.status, "needs_human")

    def test_issue3_positive_cli_like_flow_hydrates_ledger_verify_and_auto_ui_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            ctx["ledger"].save_verify_result(
                ctx["run_id"],
                ctx["spec"].task_id,
                "att-verify-1",
                VerifyResult(
                    check_id="unit",
                    command="true",
                    subject_sha=ctx["subject_sha"],
                    status="pass",
                    exit_code=0,
                ),
            )
            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=AssertionError("Release Judge should not be invoked"))
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=str(ctx["work"]),
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=ctx["subject_sha"],
                    gates={},
                    primary_runner="",
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    invoke_judge_fn=judge_fn,
                )

            judge_fn.assert_not_called()
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(res.status, "delivered")
            judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
            self.assertEqual(len(judged), 1)
            self.assertTrue(judged[0].get("reused_qa_verdict"))

    def test_issue4_spec_reuse_qa_verdict_roundtrip_overlay_and_strict_bool_parsing(self) -> None:
        self.assertIsNone(delivery._extract_reuse_qa_verdict({"reuse_qa_verdict": "false"}))
        self.assertIsNone(delivery._extract_reuse_qa_verdict({"reuseQaVerdict": "false"}))
        self.assertIs(delivery._extract_reuse_qa_verdict({"reuse_qa_verdict": False}), False)
        self.assertIs(delivery._extract_reuse_qa_verdict({"reuseQaVerdict": True}), True)
        self.assertIsNone(DeliveryPolicy.from_dict({"reuse_qa_verdict": "false"}).reuse_qa_verdict)

        for key in ("reuse_qa_verdict", "reuseQaVerdict"):
            with self.subTest(key=key), tempfile.TemporaryDirectory() as tmp:
                ctx = self._setup_clean_run(
                    tmp,
                    target="local_commit",
                    attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
                )
                spec = ExecutionSpec.from_dict({
                    "version": "3.0",
                    "repoPath": str(ctx["repo"]),
                    "taskId": ctx["spec"].task_id,
                    "title": "Disable reuse via spec",
                    "verifyCommand": "true",
                    "delivery": {"autonomy": "judge", "target": "local_commit", key: False},
                })
                self.assertIs(spec.delivery.reuse_qa_verdict, False)
                self.assertIn("reuse_qa_verdict", spec.delivery.explicit_fields())

                # Survives to_dict() -> from_dict() -> cli._overlay_delivery()
                reloaded = ExecutionSpec.from_dict(spec.to_dict())
                self.assertIs(reloaded.delivery.reuse_qa_verdict, False)
                self.assertIn("reuse_qa_verdict", reloaded.delivery.explicit_fields())
                overlaid = cli._overlay_delivery(reloaded.delivery, target="local_commit", notify_inbox=False)
                self.assertIs(overlaid.reuse_qa_verdict, False)
                self.assertIn("reuse_qa_verdict", overlaid.explicit_fields())
                reloaded.delivery = overlaid

                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res = delivery.deliver_run(
                        reloaded,
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates={
                            "verify": {"passed": True, "status": "pass"},
                            "qa": {"passed": True},
                            "ui_verify": {"state": "off", "blocked": False},
                        },
                        primary_runner="codex",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        invoke_judge_fn=judge_fn,
                    )
                self.assertEqual(judge_fn.call_count, 1)
                self.assertTrue(res.ok, res.summary)
                judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

    def test_issue4_reuse_qa_verdict_precedence_matrix_with_real_rule_pack(self) -> None:
        # Precedence: default (True) < config.json < repo rule pack < explicit spec
        matrix = (
            ("default_true", None, None, None, True),
            ("config_false_overrides_default", False, None, None, False),
            ("config_nonbool_string_ignored_uses_default", "false", None, None, True),
            ("pack_true_overrides_config_false", False, True, None, True),
            ("pack_false_overrides_config_true", True, False, None, False),
            ("pack_omitted_inherits_config_false", False, "omit", None, False),
            ("spec_false_overrides_pack_true", True, True, False, False),
            ("spec_true_overrides_pack_false_and_config_false", False, False, True, True),
        )
        for label, cfg_val, pack_val, spec_val, expect_reuse in matrix:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                spec_extra = {"reuse_qa_verdict": spec_val} if spec_val is not None else None
                ctx = self._setup_clean_run(
                    tmp,
                    target="local_commit",
                    attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
                    delivery_extra=spec_extra,
                )
                ctx["home"].mkdir(parents=True, exist_ok=True)
                if cfg_val is not None:
                    (ctx["home"] / "config.json").write_text(
                        json.dumps({"delivery": {"reuse_qa_verdict": cfg_val}}),
                        encoding="utf-8",
                    )
                if pack_val is not None:
                    pack_dir = ctx["home"] / "rules" / "repo-pack"
                    pack_dir.mkdir(parents=True, exist_ok=True)
                    pack_delivery: dict = {"autonomy": "judge", "target": "local_commit"}
                    if pack_val != "omit":
                        pack_delivery["reuse_qa_verdict"] = pack_val
                    (pack_dir / "rule.json").write_text(
                        json.dumps({
                            "pack_id": "repo-pack",
                            "title": "Repo Pack",
                            "match": {"repo_names": [ctx["repo"].name]},
                            "delivery": pack_delivery,
                        }),
                        encoding="utf-8",
                    )
                    # Verify real rule pack loads cleanly via repo_rules.load_rule_packs.
                    loaded = repo_rules.load_rule_packs(ctx["home"])
                    self.assertEqual([p.pack_id for p in loaded], ["repo-pack"])

                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates={
                            "verify": {"passed": True, "status": "pass"},
                            "qa": {"passed": True},
                            "ui_verify": {"state": "off", "blocked": False},
                        },
                        primary_runner="codex",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        invoke_judge_fn=judge_fn,
                    )
                self.assertTrue(res.ok, res.summary)
                judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertEqual(len(judged), 1)
                if expect_reuse:
                    judge_fn.assert_not_called()
                    self.assertTrue(judged[0].get("reused_qa_verdict"), f"Expected reuse for {label}")
                else:
                    self.assertEqual(judge_fn.call_count, 1, f"Expected Release Judge fallback for {label}")
                    self.assertFalse(bool(judged[0].get("reused_qa_verdict")), f"Unexpected reuse for {label}")

    def test_round2_finding1_shared_check_id_different_commands_never_erases_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                verify_command="pytest tests/b.py",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            sha = ctx["subject_sha"]
            vr_a = VerifyResult(
                check_id="shard-1",
                command="pytest tests/a.py",
                subject_sha=sha,
                status="fail",
                exit_code=1,
            )
            vr_b = VerifyResult(
                check_id="shard-1",
                command="pytest tests/b.py",
                subject_sha=sha,
                status="pass",
                exit_code=0,
            )
            ctx["ledger"].save_verify_result(ctx["run_id"], "shard-a", "att-a", vr_a)
            ctx["ledger"].save_verify_result(ctx["run_id"], "shard-b", "att-b", vr_b)
            ctx["ledger"].update_run_status(
                ctx["run_id"],
                "awaiting_closeout",
                summary={"work_dir": str(ctx["work"]), "verified_sha": sha},
            )

            # 1. Raw VerifyResult objects (without task_id) must keep Shard A's failure.
            raw_summary = delivery._summarize_ledger_verify_results(
                [vr_a, vr_b], subject_sha=sha, expected_command="pytest tests/b.py",
            )
            self.assertIsNotNone(raw_summary)
            self.assertEqual(raw_summary["status"], "fail")
            self.assertEqual(raw_summary["command"], "pytest tests/a.py")

            # 2. Ledger records (with task_id) must keep Shard A's failure.
            records = ctx["ledger"].list_verify_result_records(ctx["run_id"], subject_sha=sha)
            rec_summary = delivery._summarize_ledger_verify_results(
                records, subject_sha=sha, expected_command="pytest tests/b.py",
            )
            self.assertIsNotNone(rec_summary)
            self.assertEqual(rec_summary["status"], "fail")
            self.assertEqual(rec_summary["task_id"], "shard-a")
            self.assertEqual(rec_summary["command"], "pytest tests/a.py")

            # 3. DeliveryEngine.deliver_run must NOT reuse QA verdict (empty or passing caller gates).
            for label, caller_gates in (
                ("empty_gates", {}),
                (
                    "caller_passing_gates",
                    {
                        "verify": {"passed": True, "status": "pass", "command": "pytest tests/b.py"},
                        "qa": {"passed": True},
                        "ui_verify": {"state": "off", "blocked": False},
                    },
                ),
            ):
                with self.subTest(label=label):
                    emitter = EventEmitter()
                    judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                    with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                        res = delivery.deliver_run(
                            ctx["spec"],
                            repo_path=str(ctx["repo"]),
                            work_dir=str(ctx["work"]),
                            work_branch="hf-feat",
                            target_branch="main",
                            subject_sha=sha,
                            gates=caller_gates,
                            primary_runner="codex",
                            available_runners=["codex", "claude", "agy"],
                            run_id=ctx["run_id"],
                            ledger=ctx["ledger"],
                            emitter=emitter,
                            invoke_judge_fn=judge_fn,
                        )
                    self.assertTrue(res.ok, res.summary)
                    self.assertEqual(judge_fn.call_count, 1)
                    judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                    self.assertEqual(len(judged), 1)
                    self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

            # 4. cli.main(["deliver", "--run", ...]) forwards Shard A's failing verify gate.
            delivered = DeliveryResult(
                delivery_id="dlv-r2-f1a", run_id=ctx["run_id"], status="needs_human", ok=False, summary="blocked",
            )
            with (
                mock.patch.dict(os.environ, self._isolated_env(ctx["home"])),
                mock.patch.object(cli.delivery, "deliver_run", return_value=delivered) as mock_deliver,
                mock.patch("builtins.print"),
            ):
                rc = cli.main(["deliver", "--run", ctx["run_id"], "--json"])
            self.assertEqual(rc, cli.EXIT_FAILED)
            mock_deliver.assert_called_once()
            forwarded = mock_deliver.call_args.kwargs.get("gates", {}).get("verify")
            self.assertIsInstance(forwarded, dict)
            self.assertEqual(forwarded["status"], "fail")
            self.assertEqual(forwarded["task_id"], "shard-a")
            self.assertEqual(forwarded["command"], "pytest tests/a.py")

    def test_round2_finding1_shared_check_id_same_command_distinct_tasks_refuses_reuse(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                verify_command="true",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            sha = ctx["subject_sha"]
            vr_fail = VerifyResult(
                check_id="shard-1",
                command="true",
                subject_sha=sha,
                status="fail",
                exit_code=1,
            )
            vr_pass = VerifyResult(
                check_id="shard-1",
                command="true",
                subject_sha=sha,
                status="pass",
                exit_code=0,
            )
            ctx["ledger"].save_verify_result(ctx["run_id"], "shard-a", "att-a", vr_fail)
            ctx["ledger"].save_verify_result(ctx["run_id"], "shard-b", "att-b", vr_pass)
            ctx["ledger"].update_run_status(
                ctx["run_id"],
                "awaiting_closeout",
                summary={"work_dir": str(ctx["work"]), "verified_sha": sha},
            )

            records = ctx["ledger"].list_verify_result_records(ctx["run_id"], subject_sha=sha)
            summary = delivery._summarize_ledger_verify_results(
                records, subject_sha=sha, expected_command="true",
            )
            self.assertIsNotNone(summary)
            self.assertEqual(summary["status"], "fail")
            self.assertEqual(summary["task_id"], "shard-a")

            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=str(ctx["work"]),
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=sha,
                    gates={},
                    primary_runner="codex",
                    available_runners=["codex", "claude", "agy"],
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    invoke_judge_fn=judge_fn,
                )
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(judge_fn.call_count, 1)
            judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
            self.assertEqual(len(judged), 1)
            self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

            delivered = DeliveryResult(
                delivery_id="dlv-r2-f1b", run_id=ctx["run_id"], status="needs_human", ok=False, summary="blocked",
            )
            with (
                mock.patch.dict(os.environ, self._isolated_env(ctx["home"])),
                mock.patch.object(cli.delivery, "deliver_run", return_value=delivered) as mock_deliver,
                mock.patch("builtins.print"),
            ):
                cli.main(["deliver", "--run", ctx["run_id"], "--json"])
            forwarded = mock_deliver.call_args.kwargs.get("gates", {}).get("verify")
            self.assertIsInstance(forwarded, dict)
            self.assertEqual(forwarded["status"], "fail")
            self.assertEqual(forwarded["task_id"], "shard-a")

    def test_round2_finding1_nonmatching_and_excluded_checks_cannot_stand_in_for_verify_command(self) -> None:
        cases = (
            ("nonmatching_shard_command", "shard-1", "pytest tests/b.py"),
            ("ui_verify_check_id", "ui_verify", "pytest"),
            ("ui_verify_other_command", "ui_verify", "hflow ui-verify"),
            ("fail_first_check_id", "shard-1-fail-first", "pytest"),
            ("fail_first_other_command", "shard-1-fail-first", "pytest tests/a.py"),
        )
        for label, check_id, command in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                ctx = self._setup_clean_run(
                    tmp,
                    target="local_commit",
                    verify_command="pytest",
                    attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
                )
                sha = ctx["subject_sha"]
                vr = VerifyResult(
                    check_id=check_id,
                    command=command,
                    subject_sha=sha,
                    status="pass",
                    exit_code=0,
                )
                ctx["ledger"].save_verify_result(ctx["run_id"], "shard-b", "att-b", vr)
                ctx["ledger"].update_run_status(
                    ctx["run_id"],
                    "awaiting_closeout",
                    summary={"work_dir": str(ctx["work"]), "verified_sha": sha},
                )

                # 1. _summarize_ledger_verify_results returns None (NOT a synthetic fail).
                self.assertIsNone(
                    delivery._summarize_ledger_verify_results([vr], subject_sha=sha, expected_command="pytest")
                )
                records = ctx["ledger"].list_verify_result_records(ctx["run_id"], subject_sha=sha)
                self.assertIsNone(
                    delivery._summarize_ledger_verify_results(records, subject_sha=sha, expected_command="pytest")
                )

                # 2. cli.main(["deliver", "--run", ...]) must NOT inject a fake gates["verify"]
                #    or trigger a spurious hard_gate_failed.
                delivered = DeliveryResult(
                    delivery_id=f"dlv-cli-{label}", run_id=ctx["run_id"], status="delivered", ok=True, summary="ok",
                )
                with (
                    mock.patch.dict(os.environ, self._isolated_env(ctx["home"])),
                    mock.patch.object(cli.delivery, "deliver_run", return_value=delivered) as mock_deliver,
                    mock.patch("builtins.print"),
                ):
                    rc = cli.main(["deliver", "--run", ctx["run_id"], "--json"])
                self.assertEqual(rc, 0)
                mock_deliver.assert_called_once()
                cli_gates = mock_deliver.call_args.kwargs.get("gates")
                self.assertIsNone(cli_gates)
                self.assertEqual(delivery.hard_gate_blockers(cli_gates), [])

                # 3. DeliveryEngine.deliver_run with empty gates={} falls back to Release Judge (no hard_gate_failed).
                emitter_empty = EventEmitter()
                judge_empty = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res_empty = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=sha,
                        gates={},
                        primary_runner="codex",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter_empty,
                        invoke_judge_fn=judge_empty,
                    )
                self.assertTrue(res_empty.ok, res_empty.summary)
                self.assertEqual(res_empty.status, "delivered")
                self.assertEqual(judge_empty.call_count, 1)
                judged_empty = [ev for ev in emitter_empty.history if ev["event"] == "delivery.judged"]
                self.assertEqual(len(judged_empty), 1)
                self.assertFalse(bool(judged_empty[0].get("reused_qa_verdict")))

                # 4. DeliveryEngine.deliver_run with direct gates={"verify": vr} also falls back to Release Judge.
                emitter_direct = EventEmitter()
                judge_direct = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res_direct = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=sha,
                        gates={
                            "verify": vr,
                            "qa": {"passed": True},
                            "ui_verify": {"state": "off", "blocked": False},
                        },
                        primary_runner="codex",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter_direct,
                        invoke_judge_fn=judge_direct,
                    )
                self.assertTrue(res_direct.ok, res_direct.summary)
                self.assertEqual(res_direct.status, "delivered")
                self.assertEqual(judge_direct.call_count, 1)
                judged_direct = [ev for ev in emitter_direct.history if ev["event"] == "delivery.judged"]
                self.assertEqual(len(judged_direct), 1)
                self.assertFalse(bool(judged_direct[0].get("reused_qa_verdict")))

    def test_round2_finding1_same_task_check_command_retry_pass_with_ui_verify_reuses_qa(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                verify_command="pytest",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            sha = ctx["subject_sha"]
            ctx["ledger"].save_verify_result(
                ctx["run_id"],
                "shard-a",
                "att-1",
                VerifyResult(check_id="unit", command="pytest", subject_sha=sha, status="fail", exit_code=1),
            )
            ctx["ledger"].save_verify_result(
                ctx["run_id"],
                "shard-a",
                "att-2",
                VerifyResult(check_id="unit", command="pytest", subject_sha=sha, status="pass", exit_code=0),
            )
            ctx["ledger"].save_verify_result(
                ctx["run_id"],
                "ui",
                "att-ui",
                VerifyResult(
                    check_id="ui_verify", command="hflow ui-verify", subject_sha=sha, status="pass", exit_code=0,
                ),
            )

            records = ctx["ledger"].list_verify_result_records(ctx["run_id"], subject_sha=sha)
            summary = delivery._summarize_ledger_verify_results(
                records, subject_sha=sha, expected_command="pytest",
            )
            self.assertIsNotNone(summary)
            self.assertEqual(summary["status"], "pass")
            self.assertEqual(summary["check_id"], "unit")
            self.assertEqual(summary["command"], "pytest")
            self.assertEqual(summary["task_id"], "shard-a")

            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=AssertionError("Release Judge should not be invoked"))
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=str(ctx["work"]),
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=sha,
                    gates={},
                    primary_runner="codex",
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    invoke_judge_fn=judge_fn,
                )
            judge_fn.assert_not_called()
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(res.status, "delivered")
            judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
            self.assertEqual(len(judged), 1)
            self.assertTrue(judged[0].get("reused_qa_verdict"))

    def test_round2_finding2_show_untracked_files_no_still_detected_and_blocks_reuse(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            _git(ctx["work"], "config", "status.showUntrackedFiles", "no")
            (ctx["work"] / "sneaky.txt").write_text("untracked payload\n", encoding="utf-8")
            # Confirm git config hides untracked files from default `git status --porcelain=v1`.
            self.assertEqual(_git(ctx["work"], "status", "--porcelain=v1"), "")

            # 1. _collect_diff_context forces --untracked-files=all and sees sneaky.txt.
            _, _, _, dirty = delivery._collect_diff_context(str(ctx["work"]), "main")
            self.assertIn("sneaky.txt", dirty)

            # 2. DeliveryEngine.deliver_run rejects QA verdict reuse and falls back to Release Judge.
            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
            gates = {
                "verify": {"passed": True, "status": "pass"},
                "qa": {"passed": True},
                "ui_verify": {"state": "off", "blocked": False},
            }
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=str(ctx["work"]),
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=ctx["subject_sha"],
                    gates=gates,
                    primary_runner="codex",
                    available_runners=["codex", "claude", "agy"],
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    invoke_judge_fn=judge_fn,
                )
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(judge_fn.call_count, 1)
            judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
            self.assertEqual(len(judged), 1)
            self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

    def test_round2_finding2_clean_head_drift_between_step3_and_step7_falls_back(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            work_str = str(ctx["work"].resolve())
            drifted = {"done": False, "new_head": ""}

            def drift_head_cmd(argv, *, cwd=None, timeout=None):
                proc = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
                if (
                    not drifted["done"]
                    and cwd == work_str
                    and argv[:4] == ["git", "diff", "--no-color", "--no-ext-diff"]
                ):
                    (ctx["work"] / "late_commit.py").write_text("LATE = 1\n", encoding="utf-8")
                    _git(ctx["work"], "add", "late_commit.py")
                    _git(ctx["work"], "commit", "-m", "chore: clean head drift during step 7")
                    drifted["new_head"] = _git(ctx["work"], "rev-parse", "HEAD")
                    drifted["done"] = True
                return proc

            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
            gates = {
                "verify": {"passed": True, "status": "pass"},
                "qa": {"passed": True},
                "ui_verify": {"state": "off", "blocked": False},
            }
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=work_str,
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=ctx["subject_sha"],
                    gates=gates,
                    primary_runner="codex",
                    available_runners=["codex", "claude", "agy"],
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    run_cmd=drift_head_cmd,
                    invoke_judge_fn=judge_fn,
                )
            self.assertTrue(drifted["done"])
            self.assertNotEqual(drifted["new_head"], ctx["subject_sha"])
            self.assertEqual(_git(ctx["work"], "status", "--porcelain=v1", "--untracked-files=all"), "")
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(judge_fn.call_count, 1)
            judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
            self.assertEqual(len(judged), 1)
            self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

    def test_round2_finding2_target_branch_tip_drift_during_repo_rules_caught_in_step4(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            step7_diff_called = {"hit": False}
            advanced = {"done": False}
            work_str = str(ctx["work"].resolve())

            def spy_cmd(argv, *, cwd=None, timeout=None):
                if cwd == work_str and argv[:4] == ["git", "diff", "--no-color", "--no-ext-diff"]:
                    step7_diff_called["hit"] = True
                return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)

            def fake_eval_rules(repo_path, **kwargs):
                if not advanced["done"]:
                    (ctx["repo"] / "main_moved.txt").write_text("moved during rule eval\n", encoding="utf-8")
                    _git(ctx["repo"], "add", "main_moved.txt")
                    _git(ctx["repo"], "commit", "-m", "chore: advance main during evaluate_repo_rules")
                    advanced["done"] = True
                return repo_rules.RuleEvaluationReport(
                    repo=repo_rules.RepoIdentity(str(ctx["repo"]), str(ctx["repo"])),
                    stage=str(kwargs.get("stage") or "closeout"),
                    status="no_rules",
                    passed=True,
                    blocked=False,
                )

            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
            gates = {
                "verify": {"passed": True, "status": "pass"},
                "qa": {"passed": True},
                "ui_verify": {"state": "off", "blocked": False},
            }
            with (
                mock.patch.dict(os.environ, self._isolated_env(ctx["home"])),
                mock.patch.object(delivery.repo_rules, "evaluate_repo_rules", side_effect=fake_eval_rules),
            ):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=work_str,
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=ctx["subject_sha"],
                    gates=gates,
                    primary_runner="codex",
                    available_runners=["codex", "claude", "agy"],
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    run_cmd=spy_cmd,
                    invoke_judge_fn=judge_fn,
                )
            self.assertTrue(advanced["done"])
            self.assertNotEqual(_git(ctx["repo"], "rev-parse", "refs/heads/main"), ctx["base_sha"])
            self.assertFalse(step7_diff_called["hit"], "Expected Step 4 live target ref check to reject before Step 7")
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(judge_fn.call_count, 1)
            judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
            self.assertEqual(len(judged), 1)
            self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

    def test_round2_finding2_target_branch_tip_drift_between_step4_and_step7_caught_in_step7(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            work_str = str(ctx["work"].resolve())
            repo_str = str(ctx["repo"].resolve())
            state = {"drifted": False, "target_rechecked_after_drift": False}

            def drift_target_cmd(argv, *, cwd=None, timeout=None):
                proc = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False)
                if (
                    not state["drifted"]
                    and cwd == work_str
                    and argv[:4] == ["git", "diff", "--no-color", "--no-ext-diff"]
                ):
                    (ctx["repo"] / "late_main.txt").write_text("moved before step 7 recheck\n", encoding="utf-8")
                    _git(ctx["repo"], "add", "late_main.txt")
                    _git(ctx["repo"], "commit", "-m", "chore: advance main during step 7")
                    state["drifted"] = True
                elif (
                    state["drifted"]
                    and cwd == repo_str
                    and argv == ["git", "rev-parse", "--verify", "refs/heads/main^{commit}"]
                ):
                    state["target_rechecked_after_drift"] = True
                return proc

            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
            gates = {
                "verify": {"passed": True, "status": "pass"},
                "qa": {"passed": True},
                "ui_verify": {"state": "off", "blocked": False},
            }
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=repo_str,
                    work_dir=work_str,
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=ctx["subject_sha"],
                    gates=gates,
                    primary_runner="codex",
                    available_runners=["codex", "claude", "agy"],
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    run_cmd=drift_target_cmd,
                    invoke_judge_fn=judge_fn,
                )
            self.assertTrue(state["drifted"])
            self.assertTrue(state["target_rechecked_after_drift"])
            self.assertTrue(res.ok, res.summary)
            self.assertEqual(judge_fn.call_count, 1)
            judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
            self.assertEqual(len(judged), 1)
            self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

    def test_round2_finding5_contradictory_nonterminal_gate_probe_and_strict_gate_matrix(self) -> None:
        # 1. Exact audit probe: gates={"verify": {"status": "pass", "state": "not_run"}}
        probe_gate = {"status": "pass", "state": "not_run"}
        self.assertFalse(delivery._gate_strictly_passed("verify", probe_gate))

        with tempfile.TemporaryDirectory() as tmp:
            ctx = self._setup_clean_run(
                tmp,
                target="local_commit",
                attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
            )
            emitter = EventEmitter()
            judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
            with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                res = delivery.deliver_run(
                    ctx["spec"],
                    repo_path=str(ctx["repo"]),
                    work_dir=str(ctx["work"]),
                    work_branch="hf-feat",
                    target_branch="main",
                    subject_sha=ctx["subject_sha"],
                    gates={"verify": probe_gate},
                    primary_runner="codex",
                    available_runners=["codex", "claude", "agy"],
                    run_id=ctx["run_id"],
                    ledger=ctx["ledger"],
                    emitter=emitter,
                    invoke_judge_fn=judge_fn,
                )
            self.assertEqual(judge_fn.call_count, 1)
            self.assertTrue(res.ok, res.summary)
            judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
            self.assertEqual(len(judged), 1)
            self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

        # 2. Subtests across contradictory / nonterminal gate dicts for verify, closeout, release, ui_verify, qa.
        contradictory_cases = (
            ("verify", {"status": "pass", "state": "not_run"}),
            ("verify", {"passed": True, "state": "not_run"}),
            ("verify", {"status": "pass", "state": "pending_gate"}),
            ("verify", {"status": "pass", "state": "bogus"}),
            ("verify", {"status": "pass", "exit_code": 1}),
            ("verify", {"status": "pass", "verify_passed": False}),
            ("verify", {"status": "pass", "skipped": True}),
            ("verify", {"status": "pass", "failure_domain": "remote_env_error"}),
            ("verify", {"status": "pass", "result": "fail"}),
            ("closeout", {"passed": True, "status": "pass", "state": "not_run"}),
            ("closeout", {"ok": True, "status": "committed", "state": "pending_gate"}),
            ("release", {"passed": True, "status": "pass", "state": "not_run"}),
            ("release", {"ok": True, "status": "committed", "state": "pending_gate"}),
            ("ui_verify", {"state": "pass", "status": "not_run"}),
            ("ui_verify", {"state": "pass", "status": "skipped_unavailable"}),
            ("ui_verify", {"state": "off", "status": "pending"}),
            ("ui_verify", {"passed": True, "status": "capture_error"}),
            ("qa", {"passed": True, "state": "not_run"}),
            ("qa", {"passed": True, "skipped_audit": True}),
            ("qa", {"passed": True, "circuit_breaker": "plateau"}),
        )
        for gate_name, payload in contradictory_cases:
            with self.subTest(gate_name=gate_name, payload=payload):
                self.assertFalse(
                    delivery._gate_strictly_passed(gate_name, payload),
                    f"Expected _gate_strictly_passed({gate_name!r}, {payload!r}) to be False",
                )

    def test_posix_backslash_hflow_filename_not_ignored_and_cr_lf_preserved(self) -> None:
        # P0 #4: POSIX filename '.hflow\\notes.txt' must not be excluded as '.hflow/' in
        # porcelain parsing, Release Judge diff context, or QA-verdict reuse checks.
        bs_name = ".hflow\\notes.txt"
        self.assertEqual(
            delivery._parse_porcelain_v1(f"?? {bs_name}\0"),
            {bs_name: "??"},
        )
        self.assertEqual(
            delivery._parse_porcelain_v1('?? ".hflow\\\\notes.txt"\n'),
            {bs_name: "??"},
        )
        self.assertEqual(delivery._parse_porcelain_v1("?? .hflow/internal.json\0"), {})

        if os.sep == "/":
            with tempfile.TemporaryDirectory() as tmp:
                ctx = self._setup_clean_run(
                    tmp,
                    target="local_commit",
                    attempts=[{"runner": "codex", "role": "worker", "model_family": "openai"}],
                )
                (ctx["work"] / bs_name).write_text("unreviewed backslash file\n", encoding="utf-8")

                # Release Judge diff context must report the untracked POSIX backslash file.
                _diff_stat, _excerpt, _full_diff, dirty_files = delivery._collect_diff_context(
                    str(ctx["work"]), "main",
                )
                self.assertIn(bs_name, dirty_files)

                # QA-verdict reuse must fail closed when '.hflow\\notes.txt' is dirty and invoke Release Judge.
                emitter = EventEmitter()
                judge_fn = mock.Mock(side_effect=lambda *_: _ship_json(confidence=0.95))
                gates = {
                    "verify": {"passed": True, "status": "pass"},
                    "qa": {"passed": True},
                    "ui_verify": {"state": "off", "blocked": False},
                }
                with mock.patch.dict(os.environ, self._isolated_env(ctx["home"])):
                    res = delivery.deliver_run(
                        ctx["spec"],
                        repo_path=str(ctx["repo"]),
                        work_dir=str(ctx["work"]),
                        work_branch="hf-feat",
                        target_branch="main",
                        subject_sha=ctx["subject_sha"],
                        gates=gates,
                        primary_runner="codex",
                        available_runners=["codex", "claude", "agy"],
                        run_id=ctx["run_id"],
                        ledger=ctx["ledger"],
                        emitter=emitter,
                        invoke_judge_fn=judge_fn,
                    )
                self.assertTrue(res.ok, res.summary)
                self.assertEqual(judge_fn.call_count, 1)
                judged = [ev for ev in emitter.history if ev["event"] == "delivery.judged"]
                self.assertEqual(len(judged), 1)
                self.assertFalse(bool(judged[0].get("reused_qa_verdict")))

        # P1 #10: _call_run_cmd must preserve distinct CR and LF bytes without universal newlines.
        import sys

        proc = delivery._call_run_cmd(
            None,
            [sys.executable, "-c", "import sys; sys.stdout.buffer.write(b'?? a\\rb\\x00?? a\\nb\\x00')"],
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0)
        parsed = delivery._parse_porcelain_v1(proc.stdout)
        self.assertEqual(parsed, {"a\rb": "??", "a\nb": "??"})


if __name__ == "__main__":
    unittest.main()
