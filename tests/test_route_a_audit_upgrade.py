"""Unit tests for the Route A audit upgrade (wave 1 + wave 2).

Covers CLI flags & ExecutionSpec roundtrip, stdout/stderr triage notices,
incremental re-audit & outer non-convergence tracking, built-in QA loop
non-convergence/plateau triage, P0 redline calibration & adversarial-env
demotion, 4-dim subscores & legacy verdict backward compatibility, and
oversized-diff pre-audit notices.
"""

from __future__ import annotations

from contextlib import closing, redirect_stderr, redirect_stdout
from dataclasses import replace
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from hflow import cli
from hflow.comms import EventComms
from hflow.contracts import (
    AUDIT_OVERSIZED_DIFF_FILE_LINES,
    AUDIT_OVERSIZED_DIFF_TOTAL_LINES,
    AuditVerdict,
    EventEmitter,
    ExecutionSpec,
    QaPolicy,
    VerifyResult,
    aggregate_audit_subscores,
    normalize_audit_subscores,
)
from hflow.executor import HerdrFleetWorkerExecutor, _inspect_audit_diff_scale
from hflow.formations import FormationOrchestrator, WorkerTask, _Attempt
from hflow.ledger import Ledger
from hflow.memory import SharedMemory, parse_strict_verdict_json
from hflow.qa_closeout import (
    _classify_audit_payload,
    build_needs_human_triage,
    classify_audit_defects,
    is_adversarial_env_defect,
    run_qa_loop,
)
from hflow.resources import ResourceManager


def _git_env() -> dict[str, str]:
    env = os.environ.copy()
    for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_PREFIX"):
        env.pop(key, None)
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_OPTIONAL_LOCKS"] = "0"
    env["GIT_AUTHOR_NAME"] = "Route A Test"
    env["GIT_AUTHOR_EMAIL"] = "route-a@localhost"
    env["GIT_COMMITTER_NAME"] = "Route A Test"
    env["GIT_COMMITTER_EMAIL"] = "route-a@localhost"
    return env


def _git(repo: Path | str, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        stdin=subprocess.DEVNULL,
        check=True,
        capture_output=True,
        text=True,
        env=_git_env(),
    )
    return proc.stdout.strip()


def _init_repo(root: Path) -> tuple[Path, str]:
    repo = root / "repo"
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.name", "Route A Test")
    _git(repo, "config", "user.email", "route-a@localhost")
    _git(repo, "config", "commit.gpgsign", "false")
    _git(repo, "config", "core.hooksPath", "/dev/null")
    (repo / "README.md").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "README.md")
    _git(repo, "commit", "-qm", "base")
    return repo, _git(repo, "rev-parse", "HEAD")


def _commit_files(repo: Path, files: dict[str, str], message: str) -> str:
    for rel, content in files.items():
        path = repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    _git(repo, "add", "--", *files.keys())
    _git(repo, "commit", "-qm", message)
    return _git(repo, "rev-parse", "HEAD")


def _isolated_env(root: Path, *, hflow_home: Path | None = None) -> dict[str, str]:
    home = root / "user-home"
    home.mkdir(parents=True, exist_ok=True)
    hf_home = hflow_home or (root / "hflow-home")
    hf_home.mkdir(parents=True, exist_ok=True)
    env = {
        "HFLOW_HOME": str(hf_home),
        "HFLOW_LEDGER_DB": str(root / "ledger.db"),
        "HFLOW_SOUND": "0",
        "HOME": str(home),
        "CLAUDE_CONFIG_DIR": str(home / ".claude"),
        "ANTHROPIC_MODEL": "",
        "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
        "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
        "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
        "HFLOW_COMPUTE_POOL": "",
        "HFLOW_VERIFY_HOST": "",
        "HFLOW_UI_HOST": "",
        "HFLOW_UI_VERIFY": "",
        "HFLOW_DISABLE_EVOLVE": "1",
        "GIT_CONFIG_NOSYSTEM": "1",
        "HC_TERMINAL_ID": "",
    }
    for key in list(os.environ):
        if key.startswith("HFLOW_") and key not in env:
            env[key] = ""
    return env


def _materialize_worktree(repo_path: str | Path, branch: str, base_sha: str, dest: Path) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if base_sha:
        _git(repo_path, "worktree", "add", "-q", "-B", branch, str(dest), base_sha)
    else:
        _git(repo_path, "worktree", "add", "-q", "-B", branch, str(dest))
    return dest


class _IncrementalFakeExecutor:
    """Self-contained fake executor accepting Route A incremental audit kwargs."""

    available_runners = ["codex", "claude", "agy"]

    def __init__(self, root: Path, ledger: Ledger, replies: list[object] | None = None) -> None:
        self.root = root
        self.ledger = ledger
        self.replies = list(replies or [])
        self.audit_calls: list[dict[str, object]] = []
        self.verifications: list[tuple[str, str, str]] = []
        self.worktrees: list[tuple[str, str, str]] = []
        self.cleanup_calls = 0

    def spawn_worker(self, task: WorkerTask) -> dict[str, object]:
        return {"task": task, "round": 1, "subject_sha": ""}

    def wait_worker(self, handle: dict[str, object]) -> dict[str, object]:
        return {"returncode": 0, "summary": "done"}

    def send_fix(self, handle: dict[str, object], round_idx: int, defects: list[str], feedback: str) -> dict[str, object]:
        handle["round"] = round_idx
        return handle

    def send_message(self, handle: dict[str, object], text: str) -> bool:
        return False

    def run_verify(self, command: str, work_dir: str, *, subject_sha: str = "") -> VerifyResult:
        self.verifications.append((command, work_dir, subject_sha))
        return VerifyResult("fake", command, subject_sha, "pass", exit_code=0)

    def run_audit(
        self,
        work_dir: str,
        runner: str,
        *,
        depth: str,
        subject_sha: str = "",
        criteria: list[str] | None = None,
        readonly: bool = True,
        incremental_base_sha: str = "",
        prior_defects: list[str] | None = None,
        qa_round: int = 1,
    ) -> object:
        self.audit_calls.append({
            "work_dir": work_dir,
            "runner": runner,
            "depth": depth,
            "subject_sha": subject_sha,
            "criteria": list(criteria or []),
            "readonly": readonly,
            "incremental_base_sha": incremental_base_sha,
            "prior_defects": list(prior_defects or []),
            "qa_round": qa_round,
        })
        if self.replies:
            return self.replies.pop(0)
        return {"passed": True, "decision": "pass", "summary": "Verified review", "score": 0.90}

    def create_worktree(self, repo_path: str, branch: str, *, source_dir: str, base_sha: str = "") -> str:
        path = _materialize_worktree(repo_path, branch, base_sha, self.root / "wt" / branch)
        self.worktrees.append((str(path), branch, base_sha))
        return str(path)

    def merge_branch(self, branch: str, work_dir: str) -> dict[str, bool]:
        _git(work_dir, "merge", "--no-ff", "--no-edit", branch)
        return {"ok": True}

    def read_checkpoint(self, path: str) -> dict[str, object]:
        return json.loads(Path(path).read_text(encoding="utf-8"))

    def cleanup_worker(self, handle: dict[str, object], *, prune_empty_worktree: bool = False) -> None:
        return None

    def cleanup(self) -> None:
        self.cleanup_calls += 1


class RouteACliAndSpecTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="hflow-route-a-cli-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.repo, self.base_sha = _init_repo(self.root)
        env_patch = patch.dict(os.environ, _isolated_env(self.root))
        env_patch.start()
        self.addCleanup(env_patch.stop)

    def _subparser_help(self, name: str) -> str:
        parser = cli.build_parser()
        for action in parser._actions:
            if isinstance(action.choices, dict) and name in action.choices:
                return action.choices[name].format_help()
        self.fail(f"Subparser {name!r} not found")

    def test_audit_help_lists_incremental_and_prior_verdict(self) -> None:
        audit_help = self._subparser_help("audit")
        self.assertIn("--incremental-from", audit_help)
        self.assertIn("--prior-verdict", audit_help)
        run_help = self._subparser_help("run")
        self.assertIn("--incremental-from", run_help)
        self.assertIn("--prior-verdict", run_help)

        parser = cli.build_parser()
        defaults = parser.parse_args(["audit", "--repo", str(self.repo), "--title", "t", "--prompt", "d"])
        self.assertIsNone(defaults.incremental_from)
        self.assertIsNone(defaults.prior_verdict)
        parsed = parser.parse_args([
            "audit",
            "--repo", str(self.repo),
            "--title", "t",
            "--prompt", "d",
            "--incremental-from", self.base_sha,
            "--prior-verdict", "vrd-123",
        ])
        self.assertEqual(parsed.incremental_from, self.base_sha)
        self.assertEqual(parsed.prior_verdict, "vrd-123")

    def test_run_spec_and_execution_spec_from_dict_roundtrip_camel_and_snake(self) -> None:
        base_raw = {
            "taskId": "task-roundtrip",
            "project": "demo",
            "repoPath": str(self.repo),
            "title": "Audit roundtrip",
            "description": "Roundtrip test",
            "formation": "audit",
        }
        camel = ExecutionSpec.from_dict({
            **base_raw,
            "incrementalFrom": f"  {self.base_sha}  ",
            "priorVerdictRef": "  vrd-camel  ",
        })
        self.assertEqual(camel.incremental_from, self.base_sha)
        self.assertEqual(camel.prior_verdict_ref, "vrd-camel")
        rebuilt_camel = ExecutionSpec.from_dict(camel.to_dict())
        self.assertEqual(rebuilt_camel.incremental_from, self.base_sha)
        self.assertEqual(rebuilt_camel.prior_verdict_ref, "vrd-camel")

        snake = ExecutionSpec.from_dict({
            **base_raw,
            "incremental_from": self.base_sha,
            "prior_verdict_ref": "vrd-snake",
        })
        self.assertEqual(snake.incremental_from, self.base_sha)
        self.assertEqual(snake.prior_verdict_ref, "vrd-snake")
        rebuilt_snake = ExecutionSpec.from_dict(snake.to_dict())
        self.assertEqual(rebuilt_snake.incremental_from, self.base_sha)
        self.assertEqual(rebuilt_snake.prior_verdict_ref, "vrd-snake")

        for alias_key in ("priorVerdict", "prior_verdict"):
            with self.subTest(alias_key=alias_key):
                aliased = ExecutionSpec.from_dict({**base_raw, alias_key: "vrd-alias"})
                self.assertEqual(aliased.prior_verdict_ref, "vrd-alias")

        # Key-presence precedence, whitespace stripping, and non-string coercion.
        precedence = ExecutionSpec.from_dict({
            **base_raw,
            "incrementalFrom": None,
            "incremental_from": "fallback-sha",
            "priorVerdictRef": "   ",
            "prior_verdict_ref": "fallback-id",
        })
        self.assertIsNone(precedence.incremental_from)
        self.assertIsNone(precedence.prior_verdict_ref)

        non_str = ExecutionSpec.from_dict({
            **base_raw,
            "incremental_from": 123,
            "prior_verdict_ref": True,
        })
        self.assertIsNone(non_str.incremental_from)
        self.assertIsNone(non_str.prior_verdict_ref)

        # CLI _run_spec overrides snake_case spec file values, including clearing via "".
        spec_file = self.root / "spec.json"
        spec_file.write_text(json.dumps({
            **base_raw,
            "incremental_from": "from-file-sha",
            "prior_verdict_ref": "from-file-id",
        }), encoding="utf-8")
        parser = cli.build_parser()
        args_override = parser.parse_args([
            "audit",
            "--spec-file", str(spec_file),
            "--incremental-from", "from-cli-sha",
            "--prior-verdict", "from-cli-id",
        ])
        spec_override = cli._run_spec(args_override)
        self.assertEqual(spec_override.incremental_from, "from-cli-sha")
        self.assertEqual(spec_override.prior_verdict_ref, "from-cli-id")

        args_clear = parser.parse_args([
            "audit",
            "--spec-file", str(spec_file),
            "--incremental-from", "",
            "--prior-verdict", "",
        ])
        spec_clear = cli._run_spec(args_clear)
        self.assertIsNone(spec_clear.incremental_from)
        self.assertIsNone(spec_clear.prior_verdict_ref)

        # Omitted CLI flags preserve spec-file values (camelCase), and plain CLI flags work without --spec-file.
        camel_spec_file = self.root / "spec_camel.json"
        camel_spec_file.write_text(json.dumps({
            **base_raw,
            "incrementalFrom": "camel-file-sha",
            "priorVerdictRef": "camel-file-id",
        }), encoding="utf-8")
        spec_preserved = cli._run_spec(parser.parse_args(["audit", "--spec-file", str(camel_spec_file)]))
        self.assertEqual(spec_preserved.incremental_from, "camel-file-sha")
        self.assertEqual(spec_preserved.prior_verdict_ref, "camel-file-id")

        spec_plain = cli._run_spec(parser.parse_args([
            "audit", "--repo", str(self.repo), "--title", "t", "--prompt", "d",
            "--incremental-from", self.base_sha, "--prior-verdict", "vrd-plain",
        ]))
        self.assertEqual(spec_plain.incremental_from, self.base_sha)
        self.assertEqual(spec_plain.prior_verdict_ref, "vrd-plain")

    @patch.object(FormationOrchestrator, "_runners", return_value=["codex", "claude"])
    def test_cmd_run_dry_run_opens_ledger_only_when_prior_verdict_ref_set(self, _runners: Mock) -> None:
        db_path = Path(os.environ["HFLOW_LEDGER_DB"])
        ledger = Ledger(db_path)
        seed_spec = ExecutionSpec(
            "seed-task", "demo", str(self.repo), "seed", "seed desc",
            formation="audit", run_id="run-seed", target_branch="main",
        )
        ledger.create_run(seed_spec, run_id="run-seed", base_sha=self.base_sha, resolved_mode="audit")
        verdict = AuditVerdict(
            passed=False,
            verify_passed=True,
            auditor_runner="claude",
            summary="round 1 failed",
            decision="fail",
            defects=["[P0] missing validation"],
            verdict_id="vrd-dry-1",
            run_id="run-seed",
            subject_sha=self.base_sha,
            model_family="anthropic",
            score=0.60,
        )
        ledger.save_verdict(verdict)
        parser = cli.build_parser()

        args_with_ref = parser.parse_args([
            "audit", "--repo", str(self.repo), "--title", "t", "--prompt", "d",
            "--dry-run", "--json", "--prior-verdict", "vrd-dry-1",
        ])
        out = io.StringIO()
        err = io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = cli.cmd_run(args_with_ref)
        self.assertEqual(code, 0)
        self.assertEqual(err.getvalue(), "")
        summary = json.loads(out.getvalue())
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["blockers"], [])

        args_bad_ref = parser.parse_args([
            "audit", "--repo", str(self.repo), "--title", "t", "--prompt", "d",
            "--dry-run", "--json", "--prior-verdict", "vrd-missing",
        ])
        out_bad = io.StringIO()
        err_bad = io.StringIO()
        with redirect_stdout(out_bad), redirect_stderr(err_bad):
            code_bad = cli.cmd_run(args_bad_ref)
        self.assertEqual(code_bad, 0)
        self.assertEqual(err_bad.getvalue(), "")
        summary_bad = json.loads(out_bad.getvalue())
        self.assertTrue(any("Cannot load prior verdict" in item for item in summary_bad["blockers"]))

        args_no_ref = parser.parse_args([
            "audit", "--repo", str(self.repo), "--title", "t", "--prompt", "d",
            "--dry-run", "--json",
        ])
        out_none = io.StringIO()
        with patch.object(cli, "Ledger") as ledger_cls, redirect_stdout(out_none):
            code_none = cli.cmd_run(args_no_ref)
        self.assertEqual(code_none, 0)
        ledger_cls.assert_not_called()

    def test_cmd_run_json_clean_stdout_and_text_mode_stderr_triage_and_diff_warning(self) -> None:
        triage = build_needs_human_triage(
            reason="audit_non_convergence: 2 consecutive non-converging audit rounds",
            round_idx=3,
            consecutive_non_converging=2,
            blocking_defects=["[P0] core bug remains"],
            advisory_defects=["[P1] clarify error message"],
            prior_verdict_id="vrd-2",
            subject_sha="sha-3",
            incremental_from="sha-2",
            score=0.64,
            prior_score=0.62,
        )
        diff_warning = "Oversized diff notice: 3200 lines changed across 4 file(s)."
        expected_summary = {
            "ok": False,
            "passed": False,
            "subject_sha": "sha-3",
            "audit": {
                "passed": False,
                "decision": "fail",
                "diff_warning": diff_warning,
                "needs_human_triage": triage,
            },
            "needs_human_triage": triage,
            "diff_warning": diff_warning,
        }

        class _FakeOrchestrator:
            def __init__(self, *args, **kwargs) -> None:
                pass

            def execute(self) -> dict[str, object]:
                return expected_summary

        parser = cli.build_parser()
        base_argv = [
            "audit", "--repo", str(self.repo), "--title", "t", "--prompt", "d",
            "--target-sha", self.base_sha,
        ]

        # --json mode: structured JSON on stdout, completely empty stderr.
        out_json = io.StringIO()
        err_json = io.StringIO()
        with patch.object(cli, "FormationOrchestrator", _FakeOrchestrator), \
                patch.object(cli, "HerdrFleetWorkerExecutor", Mock()), \
                patch.object(cli, "ResourceManager", Mock()), \
                patch.object(cli, "Ledger", Mock()), \
                patch.object(cli, "probe_fleet", return_value=[]), \
                redirect_stdout(out_json), redirect_stderr(err_json):
            code_json = cli.cmd_run(parser.parse_args([*base_argv, "--json"]))
        self.assertEqual(code_json, 1)
        self.assertEqual(err_json.getvalue(), "")
        parsed_json = json.loads(out_json.getvalue())
        self.assertEqual(parsed_json["needs_human_triage"], triage)
        self.assertEqual(parsed_json["diff_warning"], diff_warning)

        # Default text mode: stdout keeps backward-compatible JSON summary; stderr shows triage + diff_warning.
        out_text = io.StringIO()
        err_text = io.StringIO()
        with patch.object(cli, "FormationOrchestrator", _FakeOrchestrator), \
                patch.object(cli, "HerdrFleetWorkerExecutor", Mock()), \
                patch.object(cli, "ResourceManager", Mock()), \
                patch.object(cli, "Ledger", Mock()), \
                patch.object(cli, "probe_fleet", return_value=[]), \
                redirect_stdout(out_text), redirect_stderr(err_text):
            code_text = cli.cmd_run(parser.parse_args(base_argv))
        self.assertEqual(code_text, 1)
        self.assertEqual(json.loads(out_text.getvalue()), parsed_json)
        stderr_text = err_text.getvalue()
        for expected in (
            "=== NEEDS HUMAN TRIAGE (early stop) ===",
            "Reason: audit_non_convergence: 2 consecutive non-converging audit rounds",
            "Round: 3",
            "Consecutive non-converging: 2",
            "Subject SHA: sha-3",
            "Prior verdict: vrd-2",
            "Incremental from: sha-2",
            "Score: 0.62 -> 0.64",
            "Blocking defects:",
            "[P0] core bug remains",
            "Advisory defects:",
            "[P1] clarify error message",
            "Suggested actions:",
            f"Notice: {diff_warning}",
        ):
            self.assertIn(expected, stderr_text)

        # --json-events and --json --json-events suppress stderr notices.
        for extra_flags in (["--json-events"], ["--json", "--json-events"]):
            with self.subTest(extra_flags=extra_flags):
                out_ev = io.StringIO()
                err_ev = io.StringIO()
                with patch.object(cli, "FormationOrchestrator", _FakeOrchestrator), \
                        patch.object(cli, "HerdrFleetWorkerExecutor", Mock()), \
                        patch.object(cli, "ResourceManager", Mock()), \
                        patch.object(cli, "Ledger", Mock()), \
                        patch.object(cli, "probe_fleet", return_value=[]), \
                        redirect_stdout(out_ev), redirect_stderr(err_ev):
                    code_ev = cli.cmd_run(parser.parse_args([*base_argv, *extra_flags]))
                self.assertEqual(code_ev, 1)
                self.assertEqual(err_ev.getvalue(), "")
                if "--json" in extra_flags:
                    events = [json.loads(line) for line in out_ev.getvalue().splitlines() if line.strip()]
                    self.assertEqual(events[-1]["event"], "result")
                    self.assertEqual(events[-1]["needs_human_triage"], triage)

        # Notice formatting helpers: nested fallback order, diff_warning deduplication, required=False suppression.
        nested_summary = {
            "qa": {
                "last_verdict": {
                    "needs_human_triage": triage,
                    "diff_warning": diff_warning,
                },
            },
            "audit": {"diff_warning": diff_warning},
        }
        rendered_nested = cli._format_run_notices(nested_summary)
        self.assertIn("=== NEEDS HUMAN TRIAGE (early stop) ===", rendered_nested)
        self.assertEqual(rendered_nested.count(f"Notice: {diff_warning}"), 1)
        self.assertEqual(cli._format_needs_human_triage({**triage, "required": False}), "")


class RouteAIncrementalAuditAndTriageTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="hflow-route-a-inc-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.repo, self.sha0 = _init_repo(self.root)
        self.sha1 = _commit_files(self.repo, {"app.py": "v = 1\n"}, "commit 1")
        self.sha2 = _commit_files(self.repo, {"app.py": "v = 2\n"}, "commit 2")
        self.sha3 = _commit_files(self.repo, {"app.py": "v = 3\n"}, "commit 3")
        env_patch = patch.dict(os.environ, _isolated_env(self.root))
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.ledger = Ledger(Path(os.environ["HFLOW_LEDGER_DB"]))
        self.stream = io.StringIO()

    def _spec(self, mode: str = "audit", **kwargs: object) -> ExecutionSpec:
        return replace(
            ExecutionSpec(
                "route-a-task",
                "demo",
                str(self.repo),
                "Route A audit",
                "desc",
                formation=mode,
                verify_command="check",
                qa_policy=QaPolicy(skip_audit=False, severity_gate=True, plateau_delta=0.05),
                target_branch="main",
            ),
            **kwargs,
        )

    def _orchestrator(
        self,
        spec: ExecutionSpec,
        executor: _IncrementalFakeExecutor,
    ) -> FormationOrchestrator:
        emitter = EventEmitter(json_mode=True, stream=self.stream)
        comms = EventComms(self.ledger, emitter, hc_wakeup_fn=lambda *_: True)
        return FormationOrchestrator(
            spec,
            executor,
            emitter,
            ledger=self.ledger,
            comms=comms,
            memory=SharedMemory(self.ledger, comms),
            resources=ResourceManager(self.ledger),
        )

    def _save_prior_verdict(
        self,
        *,
        verdict_id: str,
        subject_sha: str,
        defects: list[str],
        score: float = 0.60,
        audit_round: int = 1,
        non_convergence_streak: int = 0,
        needs_human_triage: dict[str, object] | None = None,
    ) -> AuditVerdict:
        run_id = f"run-{verdict_id}"
        if self.ledger.get_run(run_id) is None:
            seed_spec = ExecutionSpec(
                f"seed-{verdict_id}", "demo", str(self.repo), "seed", "seed desc",
                formation="audit", run_id=run_id, target_branch="main",
            )
            self.ledger.create_run(seed_spec, run_id=run_id, base_sha=subject_sha, resolved_mode="audit")
        verdict = AuditVerdict(
            passed=False,
            verify_passed=True,
            auditor_runner="claude",
            summary="prior audit failed",
            decision="fail",
            defects=defects,
            verdict_id=verdict_id,
            run_id=run_id,
            subject_sha=subject_sha,
            model_family="anthropic",
            kind="independent_audit",
            score=score,
            audit_round=audit_round,
            non_convergence_streak=non_convergence_streak,
            needs_human_triage=needs_human_triage,
        )
        self.ledger.save_verdict(verdict)
        return verdict

    def test_prior_verdict_by_ledger_id_defaults_incremental_from_and_loads_prior_defects(self) -> None:
        v1 = self._save_prior_verdict(
            verdict_id="vrd-ledger-1",
            subject_sha=self.sha1,
            defects=["[P0] missing validation", "[P1] minor naming nit"],
            score=0.60,
        )
        executor = _IncrementalFakeExecutor(self.root, self.ledger, [{
            "passed": True,
            "decision": "pass",
            "summary": "Fixed validation",
            "score": 0.90,
        }])
        result = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha2, prior_verdict_ref=v1.verdict_id),
            executor,
        ).execute()

        self.assertTrue(result["ok"])
        self.assertEqual(len(executor.audit_calls), 1)
        call = executor.audit_calls[0]
        self.assertEqual(call["incremental_base_sha"], self.sha1)
        self.assertEqual(call["prior_defects"], ["[P0] missing validation"])
        self.assertGreaterEqual(call["qa_round"], 2)
        self.assertEqual(result["incremental"]["incremental_from"], self.sha1)
        self.assertEqual(result["incremental"]["prior_verdict_id"], v1.verdict_id)
        self.assertEqual(result["incremental"]["qa_round"], 2)

        saved = self.ledger.get_verdict(result["audit"]["verdict_id"])
        self.assertIsNotNone(saved)
        assert saved is not None
        self.assertEqual(saved.prior_verdict_id, v1.verdict_id)
        self.assertEqual(saved.incremental_from, self.sha1)
        self.assertEqual(saved.audit_round, 2)

    def test_prior_verdict_by_json_file_path_and_explicit_incremental_from_override(self) -> None:
        prior_data = AuditVerdict(
            passed=False,
            verify_passed=True,
            auditor_runner="claude",
            summary="prior json failure",
            decision="fail",
            defects=["[P0] null pointer risk"],
            verdict_id="vrd-file-1",
            subject_sha=self.sha1,
            model_family="anthropic",
            score=0.58,
            audit_round=2,
        ).to_dict()

        abs_path = self.root / "prior_verdict.json"
        abs_path.write_text(json.dumps(prior_data), encoding="utf-8")
        rel_path = self.repo / "prior_rel.json"
        rel_path.write_text(json.dumps(prior_data), encoding="utf-8")

        for ref, explicit_base, expected_base in (
            (str(abs_path), None, self.sha1),
            (str(abs_path), self.sha0, self.sha0),
            ("prior_rel.json", self.sha0, self.sha0),
        ):
            with self.subTest(ref=ref, explicit_base=explicit_base):
                executor = _IncrementalFakeExecutor(self.root, self.ledger, [{
                    "passed": True,
                    "decision": "pass",
                    "summary": "all fixed",
                    "score": 0.91,
                }])
                spec = self._spec(
                    runners=["codex"],
                    target_sha=self.sha2,
                    prior_verdict_ref=ref,
                    incremental_from=explicit_base,
                )
                result = self._orchestrator(spec, executor).execute()
                self.assertTrue(result["ok"])
                call = executor.audit_calls[0]
                self.assertEqual(call["incremental_base_sha"], expected_base)
                self.assertEqual(call["prior_defects"], ["[P0] null pointer risk"])
                self.assertEqual(call["qa_round"], 3)

        bad_path = self.root / "bad_prior.json"
        bad_path.write_text("[]", encoding="utf-8")
        orch = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha2, prior_verdict_ref=str(bad_path)),
            _IncrementalFakeExecutor(self.root, self.ledger),
        )
        with self.assertRaises(ValueError) as ctx:
            orch._resolve_prior_verdict()
        self.assertIn("Cannot load prior verdict", str(ctx.exception))

    def test_outer_repeated_audit_non_convergence_triggers_triage_on_round_3(self) -> None:
        # Round 1: initial fail -> streak=0, no triage.
        exec1 = _IncrementalFakeExecutor(self.root, self.ledger, [{
            "passed": False,
            "decision": "fail",
            "summary": "round 1 defect",
            "defects": ["[P0] core bug"],
            "score": 0.62,
        }])
        res1 = self._orchestrator(self._spec(runners=["codex"], target_sha=self.sha1), exec1).execute()
        self.assertFalse(res1["ok"])
        v1_id = res1["audit"]["verdict_id"]
        self.assertEqual(res1["audit"]["non_convergence_streak"], 0)
        self.assertIsNone(res1["audit"]["needs_human_triage"])
        self.assertNotIn("needs_human_triage", res1)

        # Round 2: --prior-verdict v1, delta 0.02 < 0.05 and same 1 blocking defect -> streak=1, no triage yet.
        exec2 = _IncrementalFakeExecutor(self.root, self.ledger, [{
            "passed": False,
            "decision": "fail",
            "summary": "round 2 still broken",
            "defects": ["[P0] core bug"],
            "score": 0.64,
        }])
        res2 = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha2, prior_verdict_ref=v1_id),
            exec2,
        ).execute()
        self.assertFalse(res2["ok"])
        v2_id = res2["audit"]["verdict_id"]
        self.assertEqual(res2["audit"]["non_convergence_streak"], 1)
        self.assertIsNone(res2["audit"]["needs_human_triage"])
        self.assertNotIn("needs_human_triage", res2)
        self.assertEqual(exec2.audit_calls[0]["incremental_base_sha"], self.sha1)
        self.assertEqual(exec2.audit_calls[0]["qa_round"], 2)

        # Round 3: --prior-verdict v2, still stalled -> streak=2 => structured needs_human_triage persisted & returned.
        exec3 = _IncrementalFakeExecutor(self.root, self.ledger, [{
            "passed": False,
            "decision": "fail",
            "summary": "round 3 still broken",
            "defects": ["[P0] core bug", "[P1] minor doc nit"],
            "score": 0.64,
        }])
        res3 = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha3, prior_verdict_ref=v2_id),
            exec3,
        ).execute()
        self.assertFalse(res3["ok"])
        v3_id = res3["audit"]["verdict_id"]
        self.assertEqual(res3["audit"]["non_convergence_streak"], 2)
        self.assertEqual(res3["incremental"]["non_convergence_streak"], 2)
        self.assertEqual(exec3.audit_calls[0]["incremental_base_sha"], self.sha2)
        self.assertEqual(exec3.audit_calls[0]["qa_round"], 3)

        triage = res3["needs_human_triage"]
        self.assertTrue(triage["required"])
        self.assertIn("audit_non_convergence", triage["reason"])
        self.assertEqual(triage["round"], 3)
        self.assertEqual(triage["consecutive_non_converging"], 2)
        self.assertEqual(triage["blocking_defects"], ["[P0] core bug"])
        # Default severity_gate=True trims [P1] advisories from verdict.defects before outer triage reads them.
        self.assertEqual(triage["advisory_defects"], [])
        self.assertEqual(triage["prior_verdict_id"], v2_id)
        self.assertEqual(triage["incremental_from"], self.sha2)
        self.assertEqual(triage["subject_sha"], self.sha3)
        self.assertEqual(triage["score"], 0.64)
        self.assertEqual(triage["prior_score"], 0.64)
        self.assertTrue(triage["suggested_actions"])
        self.assertEqual(res3["audit"]["needs_human_triage"], triage)

        persisted = self.ledger.get_verdict(v3_id)
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual(persisted.non_convergence_streak, 2)
        self.assertEqual(persisted.needs_human_triage, triage)
        self.assertEqual(persisted.prior_verdict_id, v2_id)
        self.assertEqual(persisted.incremental_from, self.sha2)

    def test_outer_repeated_audit_resets_streak_on_score_gain_or_defect_reduction(self) -> None:
        prior_score_case = self._save_prior_verdict(
            verdict_id="vrd-reset-score",
            subject_sha=self.sha1,
            defects=["[P0] bug a"],
            score=0.62,
            audit_round=2,
            non_convergence_streak=1,
        )
        res_score = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha2, prior_verdict_ref=prior_score_case.verdict_id),
            _IncrementalFakeExecutor(self.root, self.ledger, [{
                "passed": False,
                "decision": "fail",
                "summary": "improved score",
                "defects": ["[P0] bug a"],
                "score": 0.67,  # exactly plateau_delta (+0.05)
            }]),
        ).execute()
        self.assertEqual(res_score["audit"]["non_convergence_streak"], 0)
        self.assertIsNone(res_score["audit"]["needs_human_triage"])
        self.assertNotIn("needs_human_triage", res_score)

        prior_defect_case = self._save_prior_verdict(
            verdict_id="vrd-reset-defect",
            subject_sha=self.sha1,
            defects=["[P0] bug a", "[P0] bug b"],
            score=0.62,
            audit_round=2,
            non_convergence_streak=1,
        )
        res_defect = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha2, prior_verdict_ref=prior_defect_case.verdict_id),
            _IncrementalFakeExecutor(self.root, self.ledger, [{
                "passed": False,
                "decision": "fail",
                "summary": "one blocker fixed",
                "defects": ["[P0] bug a"],
                "score": 0.62,
            }]),
        ).execute()
        self.assertEqual(res_defect["audit"]["non_convergence_streak"], 0)
        self.assertIsNone(res_defect["audit"]["needs_human_triage"])
        self.assertNotIn("needs_human_triage", res_defect)

        # Already-triaged prior verdict stays triaged if stalled, clears if improved.
        prior_triaged = self._save_prior_verdict(
            verdict_id="vrd-triaged",
            subject_sha=self.sha1,
            defects=["[P0] bug a"],
            score=0.62,
            audit_round=3,
            non_convergence_streak=0,
            needs_human_triage={"required": True, "reason": "audit_non_convergence"},
        )
        res_stalled = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha2, prior_verdict_ref=prior_triaged.verdict_id),
            _IncrementalFakeExecutor(self.root, self.ledger, [{
                "passed": False,
                "decision": "fail",
                "summary": "still stalled",
                "defects": ["[P0] bug a"],
                "score": 0.62,
            }]),
        ).execute()
        self.assertTrue(res_stalled["needs_human_triage"]["required"])
        self.assertEqual(res_stalled["audit"]["non_convergence_streak"], 1)
        self.assertEqual(res_stalled["audit"]["needs_human_triage"], res_stalled["needs_human_triage"])
        persisted_stalled = self.ledger.get_verdict(res_stalled["audit"]["verdict_id"])
        self.assertIsNotNone(persisted_stalled)
        assert persisted_stalled is not None
        self.assertEqual(persisted_stalled.needs_human_triage, res_stalled["needs_human_triage"])

        res_recovered = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha2, prior_verdict_ref=prior_triaged.verdict_id),
            _IncrementalFakeExecutor(self.root, self.ledger, [{
                "passed": False,
                "decision": "fail",
                "summary": "meaningful jump",
                "defects": ["[P0] bug a"],
                "score": 0.70,
            }]),
        ).execute()
        self.assertEqual(res_recovered["audit"]["non_convergence_streak"], 0)
        self.assertIsNone(res_recovered["audit"]["needs_human_triage"])

    def test_outer_audit_only_hoists_diff_warning_and_qa_closeout_hoists_triage(self) -> None:
        warning = "Oversized diff notice: 3100 lines changed across 2 file(s)."
        exec_audit = _IncrementalFakeExecutor(self.root, self.ledger, [{
            "passed": True,
            "decision": "pass",
            "summary": "looks good",
            "score": 0.88,
            "diff_warning": warning,
        }])
        res_audit = self._orchestrator(
            self._spec(runners=["codex"], target_sha=self.sha2),
            exec_audit,
        ).execute()
        self.assertEqual(res_audit["diff_warning"], warning)
        self.assertEqual(res_audit["audit"]["diff_warning"], warning)

        triage = build_needs_human_triage(
            reason="qa_non_convergence",
            round_idx=3,
            consecutive_non_converging=2,
            blocking_defects=["[P0] persistent"],
        )
        fake_qa = {
            "passed": False,
            "round": 3,
            "max_rounds": 5,
            "circuit_breaker": "qa_non_convergence: stalled",
            "needs_human_triage": triage,
            "last_verdict": {"passed": False, "decision": "fail", "needs_human_triage": triage},
        }
        exec_qa = _IncrementalFakeExecutor(self.root, self.ledger)
        orch = self._orchestrator(self._spec(mode="solo", runners=["codex"]), exec_qa)
        active = _Attempt(
            task=WorkerTask("worker", "codex", str(self.repo), "hf-w", "candidate", "run-qa", "att-qa"),
            sha=self.sha2,
            error="",
        )
        with patch("hflow.formations.run_qa_loop", return_value=fake_qa), \
                patch.object(orch, "_ui_verify_once", return_value=None):
            qa_ctx = orch._qa_closeout(active, ["claude"], context={})
        self.assertEqual(qa_ctx["needs_human_triage"], triage)
        self.assertFalse(qa_ctx["ok"])

    def test_run_qa_loop_non_convergence_and_plateau_populate_needs_human_triage(self) -> None:
        # Subtest A: non-convergence breaker (explicit non_convergence_abort_rounds=2).
        stream_nc = io.StringIO()
        emitter_nc = EventEmitter(json_mode=True, stream=stream_nc)
        spec_nc = replace(
            self._spec(mode="solo"),
            qa_policy=QaPolicy(
                skip_audit=False,
                max_fix_rounds=5,
                plateau_delta=0.05,
                non_convergence_abort_rounds=2,
                plateau_abort_rounds=0,
                severity_gate=True,
                enable_auto_escalation=False,
            ),
        )
        rounds_nc = [
            AuditVerdict(False, True, "claude", "fail r1", defects=["[P0] broken"], verdict_id="v-nc-1",
                         subject_sha=self.sha1, model_family="anthropic", score=0.60),
            AuditVerdict(False, True, "claude", "fail r2", defects=["[P0] broken"], verdict_id="v-nc-2",
                         subject_sha=self.sha2, model_family="anthropic", score=0.61),
            AuditVerdict(False, True, "claude", "fail r3", defects=["[P0] broken"], verdict_id="v-nc-3",
                         subject_sha=self.sha3, model_family="anthropic", score=0.62),
        ]
        res_nc = run_qa_loop(
            spec_nc,
            work_dir=str(self.repo),
            primary_runner="codex",
            run_verify_fn=lambda *a, **kw: VerifyResult("fake", "check", self.sha1, "pass", exit_code=0),
            run_audit_fn=Mock(side_effect=rounds_nc, available_runners=["codex", "claude"]),
            run_fix_fn=Mock(return_value={"ok": True}),
            emitter=emitter_nc,
        )
        self.assertFalse(res_nc["passed"])
        self.assertIn("qa_non_convergence", res_nc["circuit_breaker"])
        triage_nc = res_nc["needs_human_triage"]
        self.assertTrue(triage_nc["required"])
        self.assertEqual(triage_nc["reason"], "qa_non_convergence")
        self.assertEqual(triage_nc["round"], 3)
        self.assertEqual(triage_nc["consecutive_non_converging"], 2)
        self.assertEqual(triage_nc["blocking_defects"], ["[P0] broken"])
        self.assertEqual(triage_nc["prior_verdict_id"], "v-nc-2")
        self.assertEqual(triage_nc["incremental_from"], self.sha2)
        self.assertTrue(triage_nc["suggested_actions"])
        self.assertEqual(res_nc["last_verdict"]["needs_human_triage"], triage_nc)
        events_nc = [json.loads(line) for line in stream_nc.getvalue().splitlines() if line.strip()]
        esc_nc = [ev for ev in events_nc if ev.get("event") == "qa_escalation" and ev.get("action") == "abort_non_convergence"]
        exh_nc = [ev for ev in events_nc if ev.get("event") == "qa_exhausted"]
        self.assertEqual(len(esc_nc), 1)
        self.assertEqual(esc_nc[0]["needs_human_triage"], triage_nc)
        self.assertEqual(len(exh_nc), 1)
        self.assertEqual(exh_nc[0]["needs_human_triage"], triage_nc)

        # Subtest B: plateau early stop (scored rounds with non_convergence_abort_rounds=None).
        stream_pl = io.StringIO()
        emitter_pl = EventEmitter(json_mode=True, stream=stream_pl)
        spec_pl = replace(
            self._spec(mode="solo"),
            qa_policy=QaPolicy(
                skip_audit=False,
                max_fix_rounds=5,
                plateau_delta=0.05,
                plateau_abort_rounds=2,
                non_convergence_abort_rounds=None,
                severity_gate=True,
                enable_auto_escalation=False,
            ),
        )
        rounds_pl = [
            AuditVerdict(False, True, "claude", "fail r1", defects=["[P0] issue a", "[P0] issue b"],
                         verdict_id="v-pl-1", subject_sha=self.sha1, model_family="anthropic", score=0.60),
            AuditVerdict(False, True, "claude", "fail r2", defects=["[P0] issue a"],
                         verdict_id="v-pl-2", subject_sha=self.sha2, model_family="anthropic", score=0.60),
            AuditVerdict(False, True, "claude", "fail r3", defects=["[P0] issue a"],
                         verdict_id="v-pl-3", subject_sha=self.sha3, model_family="anthropic", score=0.61),
        ]
        res_pl = run_qa_loop(
            spec_pl,
            work_dir=str(self.repo),
            primary_runner="codex",
            run_verify_fn=lambda *a, **kw: VerifyResult("fake", "check", self.sha1, "pass", exit_code=0),
            run_audit_fn=Mock(side_effect=rounds_pl, available_runners=["codex", "claude"]),
            run_fix_fn=Mock(return_value={"ok": True}),
            emitter=emitter_pl,
        )
        self.assertFalse(res_pl["passed"])
        self.assertIn("qa_score_plateau", res_pl["circuit_breaker"])
        triage_pl = res_pl["needs_human_triage"]
        self.assertTrue(triage_pl["required"])
        self.assertEqual(triage_pl["reason"], "qa_score_plateau")
        self.assertEqual(triage_pl["round"], 3)
        self.assertEqual(triage_pl["consecutive_non_converging"], 2)
        self.assertEqual(triage_pl["prior_verdict_id"], "v-pl-2")
        self.assertEqual(res_pl["last_verdict"]["needs_human_triage"], triage_pl)
        events_pl = [json.loads(line) for line in stream_pl.getvalue().splitlines() if line.strip()]
        esc_pl = [ev for ev in events_pl if ev.get("event") == "qa_escalation" and ev.get("action") == "abort_plateau"]
        exh_pl = [ev for ev in events_pl if ev.get("event") == "qa_exhausted"]
        self.assertEqual(len(esc_pl), 1)
        self.assertEqual(esc_pl[0]["needs_human_triage"], triage_pl)
        self.assertEqual(len(exh_pl), 1)
        self.assertEqual(exh_pl[0]["needs_human_triage"], triage_pl)

        # Subtest C: clean max_rounds exhaustion leaves needs_human_triage as None.
        stream_max = io.StringIO()
        emitter_max = EventEmitter(json_mode=True, stream=stream_max)
        spec_max = replace(
            self._spec(mode="solo"),
            qa_policy=QaPolicy(
                skip_audit=False,
                max_fix_rounds=1,
                enable_auto_escalation=False,
            ),
        )
        res_max = run_qa_loop(
            spec_max,
            work_dir=str(self.repo),
            primary_runner="codex",
            run_verify_fn=lambda *a, **kw: VerifyResult("fake", "check", self.sha1, "pass", exit_code=0),
            run_audit_fn=Mock(return_value=AuditVerdict(
                False, True, "claude", "fail r1", defects=["[P0] issue"], verdict_id="v-max-1",
                subject_sha=self.sha1, model_family="anthropic", score=0.65,
            ), available_runners=["codex", "claude"]),
            run_fix_fn=Mock(),
            emitter=emitter_max,
        )
        self.assertFalse(res_max["passed"])
        self.assertIsNone(res_max["needs_human_triage"])
        self.assertIsNone(res_max["last_verdict"]["needs_human_triage"])


class RouteAP0RedlineCalibrationTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="hflow-route-a-p0-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.repo, self.base_sha = _init_repo(self.root)
        env_patch = patch.dict(os.environ, _isolated_env(self.root))
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.ledger = Ledger(Path(os.environ["HFLOW_LEDGER_DB"]))
        self.spec = ExecutionSpec(
            "p0-task",
            "demo",
            str(self.repo),
            "Calibration test",
            "desc",
            formation="audit",
            run_id="run-p0",
            target_branch="main",
            qa_policy=QaPolicy(skip_audit=False, severity_gate=True),
        )
        self.executor = HerdrFleetWorkerExecutor(self.spec, ledger=self.ledger)
        self.addCleanup(self._cleanup_executor)
        emitter = EventEmitter(json_mode=True, stream=io.StringIO())
        comms = EventComms(self.ledger, emitter, hc_wakeup_fn=lambda *_: True)
        self.orch = FormationOrchestrator(
            self.spec,
            _IncrementalFakeExecutor(self.root, self.ledger),
            emitter,
            ledger=self.ledger,
            comms=comms,
            memory=SharedMemory(self.ledger, comms),
            resources=ResourceManager(self.ledger),
        )
        self.attempt = Mock(
            sha=self.base_sha,
            task=WorkerTask("auditor", "claude", str(self.repo), "hf-aud", "independent_audit", "run-p0", "att-p0", readonly=True),
        )
        self.orch._attempt_telemetry_meta = lambda *_: {"model_family": "anthropic"}  # type: ignore[method-assign]
        self.verify_ok = VerifyResult("fake", "check", self.base_sha, "pass", exit_code=0)

    def _cleanup_executor(self) -> None:
        try:
            self.executor.cleanup()
        except Exception:
            pass

    def test_real_p0_redlines_remain_blocking_and_fail_audit(self) -> None:
        real_p0_cases = [
            "[P0] Default production configuration causes data loss on cleanup",
            "[P0] Security privilege escalation via unvalidated command flag",
            "[P0] Breaks core contract for verdict persistence",
            "[P0] Severe regression: weakens unit tests by removing assertions",
            "[P0] HFLOW_HOME inside a Git repository still allows security privilege escalation",
            "[P0] Exotic filesystem xattr handling breaks core API contract",
            "[P0] Even when HFLOW_HOME is inside a Git repo, test suite fails on default host",
            "[P0] Adversarial environment overlayfs triggers data loss on default production host",
            "[P0] 极端对抗环境下仍导致安全绕过与核心契约破坏",
        ]
        for defect in real_p0_cases:
            with self.subTest(defect=defect):
                self.assertFalse(is_adversarial_env_defect(defect))
                payload = {
                    "passed": True,
                    "decision": "pass",
                    "summary": "Claimed pass despite real blocker",
                    "defects": [defect],
                    "score": 0.90,
                    "model_family": "anthropic",
                }
                qa_verdict, qa_blocking, _ = _classify_audit_payload(
                    payload, "claude", True, severity_gate=True,
                )
                self.assertFalse(qa_verdict.passed)
                self.assertEqual(qa_verdict.decision, "fail")
                self.assertEqual(qa_blocking, [defect])

                orch_verdict = self.orch._verdict(payload, self.attempt, self.verify_ok, kind="independent_audit")
                self.assertFalse(orch_verdict.passed)
                self.assertEqual(orch_verdict.decision, "fail")
                self.assertIn(defect, orch_verdict.defects)

    def test_adversarial_env_findings_demoted_to_p1_bounded_deduction_no_pass_veto(self) -> None:
        adv_cases = [
            "[P0] Fails when HFLOW_HOME is placed inside a Git repository",
            "[P0] Exotic filesystem extended attributes cause extra metadata warning",
            "[P0] Non-standard kernel boundary with overlayfs triggers fallback path",
            "[P0] 极端对抗环境下 chattr immutable flag 导致临时目录清理警告",
        ]
        for defect in adv_cases:
            with self.subTest(defect=defect):
                self.assertTrue(is_adversarial_env_defect(defect))
                blocking, advisory = classify_audit_defects([defect])
                self.assertEqual(blocking, [])
                self.assertEqual(len(advisory), 1)
                self.assertTrue(advisory[0].startswith("[P1] (demoted from P0: adversarial/non-default env) "))

                payload = {
                    "passed": False,
                    "decision": "fail",
                    "summary": "Only adversarial env issue",
                    "defects": [defect],
                    "score": 0.88,
                    "model_family": "anthropic",
                }
                qa_verdict, qa_blocking, qa_advisory = _classify_audit_payload(
                    payload, "claude", True, severity_gate=True,
                )
                self.assertTrue(qa_verdict.passed)
                self.assertEqual(qa_verdict.decision, "pass")
                self.assertEqual(qa_blocking, [])
                self.assertEqual(len(qa_advisory), 1)
                self.assertAlmostEqual(qa_verdict.score or 0.0, 0.85, places=4)

                orch_verdict = self.orch._verdict(payload, self.attempt, self.verify_ok, kind="independent_audit")
                self.assertTrue(orch_verdict.passed)
                self.assertEqual(orch_verdict.decision, "pass")
                self.assertEqual(orch_verdict.defects, [])
                self.assertAlmostEqual(orch_verdict.score or 0.0, 0.85, places=4)

        # Deduplication: tagged + untagged duplicate counts once (-0.03, not -0.06).
        dup_payload = {
            "passed": False,
            "decision": "fail",
            "summary": "duplicate adversarial defect",
            "defects": [
                "[P0] Fails when HFLOW_HOME is inside a Git repo",
                "Fails when HFLOW_HOME is inside a Git repo",
            ],
            "blocking_defects": ["Fails when HFLOW_HOME is inside a Git repo"],
            "score": 0.90,
            "model_family": "anthropic",
        }
        dup_qa, _, _ = _classify_audit_payload(
            dup_payload, "claude", True, severity_gate=True,
        )
        self.assertTrue(dup_qa.passed)
        self.assertAlmostEqual(dup_qa.score or 0.0, 0.87, places=4)
        dup_orch = self.orch._verdict(dup_payload, self.attempt, self.verify_ok, kind="independent_audit")
        self.assertTrue(dup_orch.passed)
        self.assertEqual(dup_orch.decision, "pass")
        self.assertAlmostEqual(dup_orch.score or 0.0, 0.87, places=4)

        # Cap: 5 unique adversarial findings deduct at most 0.10 (0.90 -> 0.80, not 0.75).
        many_adv = [
            "[P0] HFLOW_HOME placed inside a Git repository case 1",
            "[P0] Exotic filesystem xattrs case 2",
            "[P0] Non-standard kernel boundary case 3",
            "[P0] Synthetic environment overlayfs case 4",
            "[P0] Adversarial environment fuse mount case 5",
        ]
        cap_payload = {
            "passed": False,
            "decision": "fail",
            "summary": "many adversarial findings",
            "defects": many_adv,
            "score": 0.90,
            "model_family": "anthropic",
        }
        cap_qa, _, _ = _classify_audit_payload(
            cap_payload, "claude", True, severity_gate=True,
        )
        self.assertTrue(cap_qa.passed)
        self.assertEqual(cap_qa.decision, "pass")
        self.assertEqual(cap_qa.defects, [])
        self.assertAlmostEqual(cap_qa.score or 0.0, 0.80, places=4)
        cap_orch = self.orch._verdict(cap_payload, self.attempt, self.verify_ok, kind="independent_audit")
        self.assertTrue(cap_orch.passed)
        self.assertEqual(cap_orch.decision, "pass")
        self.assertEqual(cap_orch.defects, [])
        self.assertAlmostEqual(cap_orch.score or 0.0, 0.80, places=4)

        # kind='qa' defers demotion & deduction to qa_closeout (avoids double deduction).
        qa_kind_verdict = self.orch._verdict(cap_payload, self.attempt, self.verify_ok, kind="qa")
        self.assertFalse(qa_kind_verdict.passed)
        self.assertAlmostEqual(qa_kind_verdict.score or 0.0, 0.90, places=4)

    def test_adversarial_demotion_score_uses_final_decision(self) -> None:
        real_blocker = "[P0] Breaks core contract for verdict persistence"
        adversarial = "[P0] Fails when HFLOW_HOME is inside a Git repository"
        other_adversarial = "[P0] Exotic filesystem xattrs cause extra metadata warning"
        cases = (
            ("real blocker", 0.45, "fail", [real_blocker, adversarial], "fail", 0.42),
            ("promoted verdict", 0.86, "fail", [adversarial], "pass", 0.83),
            # The unrounded subtraction for this input yields 0.7899999999999999.
            ("rounded deduction", 0.82, "fail", [adversarial], "pass", 0.79),
            ("passing floor", 0.72, "fail", [adversarial, other_adversarial], "pass", 0.70),
            ("pass below floor", 0.65, "pass", [adversarial], "pass", 0.65),
        )
        for case, raw_score, raw_decision, defects, decision, score in cases:
            payload = {
                "passed": raw_decision == "pass",
                "decision": raw_decision,
                "defects": defects,
                "score": raw_score,
                "model_family": "anthropic",
            }
            qa_verdict, _, _ = _classify_audit_payload(
                payload, "claude", True, severity_gate=True,
            )
            formation_verdict = self.orch._verdict(
                payload, self.attempt, self.verify_ok, kind="independent_audit",
            )
            for entry_point, verdict in (("qa_closeout", qa_verdict), ("formation", formation_verdict)):
                with self.subTest(case=case, entry_point=entry_point):
                    self.assertEqual(verdict.decision, decision)
                    self.assertIs(verdict.passed, decision == "pass")
                    self.assertEqual(verdict.score, score)
                    self.assertEqual(verdict.defects, [real_blocker] if decision == "fail" else [])

    def test_audit_prompt_includes_calibrated_p0_rules_adversarial_guidance_and_subscores(self) -> None:
        response = json.dumps({
            "passed": True,
            "decision": True,
            "summary": "Clean implementation",
            "defects": [],
            "evidence_refs": ["README.md"],
            "subscores": {
                "correctness": 0.95,
                "architecture": 0.90,
                "edge_cases": 0.88,
                "tests": 0.92,
            },
        })
        cmd = [sys.executable, "-c", f"print({response!r})"]
        with patch.object(self.executor, "_build_headless_cmd", return_value=(cmd, {"model_family": "openai"})) as build:
            verdict = self.executor.run_audit(str(self.repo), "codex", depth="strict", subject_sha=self.base_sha)
        prompt = build.call_args.args[1]
        for expected in (
            "Severity calibration",
            "default/common production",
            "data loss",
            "security privilege escalation",
            "core contract breakage",
            "weakened or deleted tests",
            "artificial extreme adversarial environments",
            "HFLOW_HOME inside a Git repository",
            "extended attributes",
            "non-standard kernel boundaries",
            "do NOT label [P0] or veto PASS",
            "subscores",
            "correctness",
            "architecture",
            "edge_cases",
            "tests",
        ):
            self.assertIn(expected, prompt)
        self.assertTrue(verdict.passed)
        self.assertEqual(
            verdict.subscores,
            {"correctness": 0.95, "architecture": 0.9, "edge_cases": 0.88, "tests": 0.92},
        )
        self.assertAlmostEqual(verdict.score or 0.0, 0.9125, places=4)


class RouteASubscoresAndCompatTests(unittest.TestCase):
    def _parse(self, payload: str | dict[str, object], *, verify_passed: bool = True) -> AuditVerdict:
        raw = payload if isinstance(payload, str) else json.dumps(payload)
        return parse_strict_verdict_json(
            raw,
            auditor_runner="claude",
            model_family="anthropic",
            verify_passed=verify_passed,
            subject_sha="sha-abc",
            run_id="run-sub",
            task_id="task-sub",
            attempt_id="att-sub",
        )

    def test_parse_strict_verdict_json_valid_subscores_and_aliases(self) -> None:
        # Score omitted -> computes arithmetic mean of canonical subscores.
        parsed_auto = self._parse({
            "passed": True,
            "decision": True,
            "summary": "All good",
            "subscores": {
                "correctness": 1.0,
                "architecture": 0.8,
                "edge_cases": 0.6,
                "tests": 0.0,
            },
        })
        self.assertTrue(parsed_auto.passed)
        self.assertEqual(
            parsed_auto.subscores,
            {"correctness": 1.0, "architecture": 0.8, "edge_cases": 0.6, "tests": 0.0},
        )
        self.assertAlmostEqual(parsed_auto.score or 0.0, 0.6, places=4)

        # Explicit score is preserved (not overwritten by mean).
        parsed_explicit = self._parse({
            "passed": True,
            "decision": True,
            "summary": "Explicit score wins",
            "score": 0.92,
            "subscores": {
                "correctness": 0.8,
                "architecture": 0.8,
                "edge_cases": 0.8,
                "tests": 0.8,
            },
        })
        self.assertEqual(parsed_explicit.score, 0.92)

        # Explicit 0.0 score is preserved (not treated as falsy/omitted); empty & partial subscores work.
        parsed_zero = self._parse({
            "passed": False,
            "decision": False,
            "summary": "Explicit zero wins",
            "score": 0.0,
            "subscores": {"correctness": 0.5, "tests": 0.5},
        })
        self.assertEqual(parsed_zero.score, 0.0)
        parsed_empty = self._parse({
            "passed": True,
            "decision": True,
            "summary": "empty map",
            "subscores": {},
            "sub_scores": {"correctness": 0.9},
        })
        self.assertEqual(parsed_empty.subscores, {})
        self.assertIsNone(parsed_empty.score)
        parsed_partial = self._parse({
            "passed": True,
            "decision": True,
            "summary": "partial dims",
            "subscores": {"correctness": 0.9, "tests": 0.7},
        })
        self.assertEqual(parsed_partial.subscores, {"correctness": 0.9, "tests": 0.7})
        self.assertEqual(parsed_partial.score, 0.8)

        # Wrapper keys (sub_scores, dimension_scores) and dimension aliases normalize cleanly.
        for wrapper, raw_map in (
            ("sub_scores", {"correctness": 0.91234, "code_architecture": 0.85, "edgecases": 0.75, "test_rigor": 0.9}),
            ("dimension_scores", {"correctness": 0.91234, "code_cleanliness": 0.85, "edge_cases": 0.75, "tests": 0.9}),
        ):
            with self.subTest(wrapper=wrapper):
                verdict = self._parse({
                    "passed": True,
                    "decision": True,
                    "summary": "alias ok",
                    wrapper: raw_map,
                })
                self.assertEqual(
                    verdict.subscores,
                    {"correctness": 0.9123, "architecture": 0.85, "edge_cases": 0.75, "tests": 0.9},
                )
                self.assertEqual(verdict.score, aggregate_audit_subscores(verdict.subscores))

    def test_parse_strict_verdict_json_rejects_invalid_subscores_as_inconclusive(self) -> None:
        invalid_cases: list[str | dict[str, object]] = [
            {"passed": True, "decision": True, "summary": "neg", "subscores": {"correctness": -0.01}},
            {"passed": True, "decision": True, "summary": "gt1", "subscores": {"tests": 1.01}},
            {"passed": True, "decision": True, "summary": "bool-t", "subscores": {"architecture": True}},
            {"passed": True, "decision": True, "summary": "bool-f", "subscores": {"edge_cases": False}},
            {"passed": True, "decision": True, "summary": "str", "subscores": {"correctness": "0.9"}},
            {"passed": True, "decision": True, "summary": "none", "subscores": {"tests": None}},
            {"passed": True, "decision": True, "summary": "list", "subscores": [0.8, 0.9]},
            '{"passed": true, "decision": true, "summary": "nan", "subscores": {"correctness": NaN}}',
            '{"passed": true, "decision": true, "summary": "inf", "subscores": {"correctness": Infinity}}',
            '{"passed": true, "decision": true, "summary": "ninf", "subscores": {"correctness": -Infinity}}',
        ]
        for case in invalid_cases:
            with self.subTest(case=case):
                verdict = self._parse(case)
                self.assertFalse(verdict.passed)
                self.assertEqual(verdict.decision, "inconclusive")

        for bad_float in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(bad_float=bad_float):
                with self.assertRaises(ValueError):
                    normalize_audit_subscores({"correctness": bad_float}, strict=True)

    def test_legacy_verdict_json_and_ledger_roundtrip(self) -> None:
        legacy_parsed = self._parse({
            "passed": True,
            "decision": True,
            "summary": "Legacy verdict ok",
            "defects": [],
            "evidence_refs": ["src/app.py"],
            "score": 0.87,
        })
        self.assertTrue(legacy_parsed.passed)
        self.assertEqual(legacy_parsed.decision, "pass")
        self.assertEqual(legacy_parsed.score, 0.87)
        self.assertEqual(legacy_parsed.subscores, {})
        self.assertEqual(legacy_parsed.diff_warning, "")
        self.assertIsNone(legacy_parsed.needs_human_triage)
        self.assertEqual(legacy_parsed.audit_round, 1)
        self.assertEqual(legacy_parsed.non_convergence_streak, 0)
        self.assertEqual(legacy_parsed.prior_verdict_id, "")
        self.assertEqual(legacy_parsed.incremental_from, "")

        with tempfile.TemporaryDirectory(prefix="hflow-route-a-legacy-") as tmp:
            root = Path(tmp)
            db_path = root / "ledger.db"
            ledger = Ledger(db_path, runs_root=root / "runs")
            legacy_spec = ExecutionSpec(
                "legacy-task", "demo", str(root), "legacy", "legacy desc",
                formation="audit", run_id="run-legacy", target_branch="main",
            )
            ledger.create_run(legacy_spec, run_id="run-legacy", base_sha="sha-legacy", resolved_mode="audit")
            raw_legacy_row = {
                "passed": True,
                "verify_passed": True,
                "auditor_runner": "claude",
                "summary": "Legacy stored row",
                "decision": "pass",
                "defects": [],
                "evidence_refs": ["README.md"],
                "verdict_id": "vrd-legacy-row",
                "run_id": "run-legacy",
                "subject_sha": "sha-legacy",
                "model_family": "anthropic",
                "kind": "independent_audit",
                "score": 0.84,
                "schema_version": 2,
            }
            with closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute(
                    "INSERT INTO verdicts (verdict_id, run_id, subject_sha, kind, path, data) VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        "vrd-legacy-row",
                        "run-legacy",
                        "sha-legacy",
                        "independent_audit",
                        str(root / "legacy.json"),
                        json.dumps(raw_legacy_row),
                    ),
                )
                conn.commit()
            loaded = ledger.get_verdict("vrd-legacy-row")
            self.assertIsNotNone(loaded)
            assert loaded is not None
            self.assertTrue(loaded.passed)
            self.assertEqual(loaded.summary, "Legacy stored row")
            self.assertEqual(loaded.score, 0.84)
            self.assertEqual(loaded.subscores, {})
            self.assertEqual(loaded.diff_warning, "")
            self.assertIsNone(loaded.needs_human_triage)
            self.assertEqual(loaded.audit_round, 1)
            self.assertEqual(loaded.non_convergence_streak, 0)
            listed = ledger.list_verdicts("run-legacy", subject_sha="sha-legacy", kind="independent_audit")
            self.assertEqual(len(listed), 1)
            self.assertEqual(listed[0].verdict_id, "vrd-legacy-row")

    def test_audit_verdict_from_dict_tolerates_extra_and_missing_keys(self) -> None:
        verdict = AuditVerdict.from_dict({
            "passed": True,
            "verify_passed": True,
            "auditor_runner": "codex",
            "summary": "Forward/backward compatible",
            "unknown_future_field": {"nested": [1, 2, 3]},
            "another_extra": "ignored",
        })
        self.assertTrue(verdict.passed)
        self.assertEqual(verdict.decision, "pass")
        self.assertEqual(verdict.subscores, {})
        self.assertEqual(verdict.diff_warning, "")
        self.assertIsNone(verdict.needs_human_triage)
        self.assertEqual(verdict.audit_round, 1)
        self.assertEqual(verdict.non_convergence_streak, 0)
        self.assertEqual(verdict.prior_verdict_id, "")
        self.assertEqual(verdict.incremental_from, "")
        self.assertNotIn("unknown_future_field", verdict.to_dict())

        # None optional fields coerce safely and subscores auto-populate score when score is omitted.
        coerced = AuditVerdict.from_dict({
            "passed": True,
            "verify_passed": True,
            "auditor_runner": "codex",
            "summary": "Coerced",
            "subscores": {"correctness": 0.9, "tests": 0.7},
            "diff_warning": None,
            "needs_human_triage": "not-a-mapping",
            "audit_round": None,
            "non_convergence_streak": None,
            "prior_verdict_id": None,
            "incremental_from": None,
        })
        self.assertEqual(coerced.score, 0.8)
        self.assertEqual(coerced.diff_warning, "")
        self.assertIsNone(coerced.needs_human_triage)
        self.assertEqual(coerced.audit_round, 1)
        self.assertEqual(coerced.non_convergence_streak, 0)
        self.assertEqual(coerced.prior_verdict_id, "")
        self.assertEqual(coerced.incremental_from, "")


class RouteAOversizedDiffNoticeTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="hflow-route-a-diff-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.repo, self.base_sha = _init_repo(self.root)
        env_patch = patch.dict(os.environ, _isolated_env(self.root))
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.ledger = Ledger(Path(os.environ["HFLOW_LEDGER_DB"]))
        self.spec = ExecutionSpec(
            "diff-task",
            "demo",
            str(self.repo),
            "Diff scale test",
            "desc",
            formation="audit",
            run_id="run-diff",
            target_branch="main",
        )
        self.executor = HerdrFleetWorkerExecutor(self.spec, ledger=self.ledger)
        self.addCleanup(self._cleanup_executor)

    def _cleanup_executor(self) -> None:
        try:
            self.executor.cleanup()
        except Exception:
            pass

    @staticmethod
    def _lines(count: int, prefix: str = "x") -> str:
        return "".join(f"{prefix}_{i} = {i}\n" for i in range(count))

    def test_diff_over_3000_total_lines_triggers_non_blocking_warning(self) -> None:
        self.assertEqual(AUDIT_OVERSIZED_DIFF_TOTAL_LINES, 3000)
        self.assertEqual(AUDIT_OVERSIZED_DIFF_FILE_LINES, 1500)
        # 3 files * 1005 lines = 3015 total (each file <= 1500).
        head_sha = _commit_files(
            self.repo,
            {
                "part_a.py": self._lines(1005, "a"),
                "part_b.py": self._lines(1005, "b"),
                "part_c.py": self._lines(1005, "c"),
            },
            "large multi-file diff",
        )
        scale = _inspect_audit_diff_scale(str(self.repo), self.base_sha, head_sha)
        self.assertTrue(scale["oversized"])
        self.assertEqual(scale["total_lines"], 3015)
        self.assertEqual(scale["file_count"], 3)
        self.assertEqual(scale["max_file_lines"], 1005)
        self.assertIn("3015", scale["warning"])
        self.assertIn(">3000", scale["warning"])

        response = json.dumps({
            "passed": True,
            "decision": True,
            "summary": "Large but clean change",
            "score": 0.88,
        })
        cmd = [sys.executable, "-c", f"print({response!r})"]
        with patch.object(
            self.executor, "_build_headless_cmd",
            return_value=(cmd, {"model_family": "openai", "runner_id": "codex"}),
        ) as build:
            verdict = self.executor.run_audit(
                str(self.repo),
                "codex",
                depth="strict",
                subject_sha=head_sha,
                incremental_base_sha=self.base_sha,
            )
        prompt = build.call_args.args[1]
        self.assertIn("Pre-audit diff scale notice (non-blocking", prompt)
        self.assertIn(scale["warning"], prompt)
        self.assertTrue(verdict.passed)
        self.assertEqual(verdict.diff_warning, scale["warning"])
        self.assertEqual(getattr(verdict, "_telemetry_meta", {}).get("model_family"), "openai")

    def test_single_file_over_1500_lines_triggers_warning_when_total_under_3000(self) -> None:
        head_sha = _commit_files(self.repo, {"single_big.py": self._lines(1501, "s")}, "single big file")
        scale = _inspect_audit_diff_scale(str(self.repo), self.base_sha, head_sha)
        self.assertTrue(scale["oversized"])
        self.assertEqual(scale["total_lines"], 1501)
        self.assertEqual(scale["max_file"], "single_big.py")
        self.assertEqual(scale["max_file_lines"], 1501)
        self.assertIn("single_big.py", scale["warning"])
        self.assertIn(">1500", scale["warning"])

        # Empty diff_base falls back to `git show --numstat` against subject_sha.
        fallback_scale = _inspect_audit_diff_scale(str(self.repo), "", head_sha)
        self.assertTrue(fallback_scale["oversized"])
        self.assertEqual(fallback_scale["max_file"], "single_big.py")
        self.assertEqual(fallback_scale["max_file_lines"], 1501)

        response = json.dumps({"passed": True, "decision": True, "summary": "ok", "score": 0.86})
        cmd = [sys.executable, "-c", f"print({response!r})"]
        with patch.object(self.executor, "_build_headless_cmd", return_value=(cmd, {"model_family": "openai"})) as build:
            verdict = self.executor.run_audit(
                str(self.repo),
                "codex",
                depth="strict",
                subject_sha=head_sha,
                incremental_base_sha=self.base_sha,
            )
        self.assertIn(scale["warning"], build.call_args.args[1])
        self.assertTrue(verdict.passed)
        self.assertEqual(verdict.diff_warning, scale["warning"])

    def test_boundary_exact_thresholds_and_small_diff_produce_empty_warning(self) -> None:
        exact_sha = _commit_files(
            self.repo,
            {"left.py": self._lines(1500, "l"), "right.py": self._lines(1500, "r")},
            "exact threshold boundary",
        )
        exact_scale = _inspect_audit_diff_scale(str(self.repo), self.base_sha, exact_sha)
        self.assertFalse(exact_scale["oversized"])
        self.assertEqual(exact_scale["total_lines"], 3000)
        self.assertEqual(exact_scale["max_file_lines"], 1500)
        self.assertEqual(exact_scale["warning"], "")

        small_sha = _commit_files(self.repo, {"small.py": self._lines(10, "t")}, "small change")
        small_scale = _inspect_audit_diff_scale(str(self.repo), exact_sha, small_sha)
        self.assertFalse(small_scale["oversized"])
        self.assertEqual(small_scale["total_lines"], 10)
        self.assertEqual(small_scale["warning"], "")

        response = json.dumps({"passed": True, "decision": True, "summary": "small ok", "score": 0.90})
        cmd = [sys.executable, "-c", f"print({response!r})"]
        with patch.object(self.executor, "_build_headless_cmd", return_value=(cmd, {"model_family": "openai"})) as build:
            verdict = self.executor.run_audit(
                str(self.repo),
                "codex",
                depth="strict",
                subject_sha=small_sha,
                incremental_base_sha=exact_sha,
            )
        self.assertNotIn("Pre-audit diff scale notice", build.call_args.args[1])
        self.assertEqual(verdict.diff_warning, "")

    def test_diff_warning_preserved_when_auditor_returns_invalid_output(self) -> None:
        head_sha = _commit_files(self.repo, {"huge.py": self._lines(1505, "h")}, "huge file")
        cmd = [sys.executable, "-c", "print('not valid json')"]
        with patch.object(self.executor, "_build_headless_cmd", return_value=(cmd, {"model_family": "openai"})):
            verdict = self.executor.run_audit(
                str(self.repo),
                "codex",
                depth="strict",
                subject_sha=head_sha,
                incremental_base_sha=self.base_sha,
            )
        self.assertEqual(verdict.decision, "inconclusive")
        self.assertIn("Oversized diff notice:", verdict.diff_warning)
        self.assertIn("huge.py", verdict.diff_warning)


if __name__ == "__main__":
    unittest.main()
