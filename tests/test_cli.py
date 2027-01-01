"""CLI contract and production executor tests using temporary local state."""

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from hflow import cli, ledger as ledger_mod, model_stack, research, selftest
from hflow.shadow_sandbox import ShadowProbeResult
from hflow.contracts import (
    AuditVerdict, CloseoutResult, ComputeNodeStatus, ComputeRunResult, CONTROL_PLANE_COMMANDS, DeliveryResult,
    ExecutionSpec, EXIT_COMPAT_ERROR, EXIT_CONFLICT, EXIT_FAILED, EXIT_FORBIDDEN, EXIT_INVALID_INPUT, EXIT_OK,
    EXIT_TIMEOUT, FleetNode, HFLOW_VERSION, MAX_QUOTA_FAILOVERS, ResearchPolicy, SHORTCUT_MODES, VerifyResult, WorkerIdentity,
    WORKER_BLOCKED_SUBCOMMANDS,
)
from hflow.executor import HerdrFleetWorkerExecutor
from hflow.formations import FormationOrchestrator, WorkerTask, _Attempt
from hflow.ledger import Ledger
from hflow.memory import SharedMemory


class CliTests(unittest.TestCase):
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
        self.identity = WorkerIdentity(True, "run-1", "task-1", "attempt-1", "alice", "worker")
        self.spec = ExecutionSpec("task-1", "project", str(self.workspace), "测试", "具体描述")
        self.ledger = Ledger()
        self.ledger.create_run(self.spec, run_id="run-1", base_sha="abc123")
        self.ledger.create_run(self.spec, run_id="run-2", base_sha="abc456")
        self.ledger.register_attempt(
            "run-1", "task-1", "attempt-1", runner="codex", work_dir=str(self.workspace), branch="topic",
        )
        self.ledger.register_attempt("run-2", "task-2", "attempt-2", runner="claude")

    def call(self, *args, worker=False):
        stdout, stderr = StringIO(), StringIO()
        env = self.identity.to_env_dict() if worker else {}
        with patch.dict(os.environ, env), redirect_stdout(stdout), redirect_stderr(stderr):
            code = cli.main(list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def invoke(self, *args, worker=False, status=EXIT_OK):
        code, out, err = self.call(*args, "--json", worker=worker)
        self.assertEqual(code, status, err or out)
        return json.loads(out) if out else None

    def json_file(self, label, data):
        path = self.root / label
        path.write_text(json.dumps(data), encoding="utf-8")
        return str(path)

    def _research_run(self):
        git_env = patch.dict(os.environ, {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"})
        git_env.start()
        self.addCleanup(git_env.stop)
        policy = ResearchPolicy.from_dict({"rootDir": "notes/research"})
        spec = replace(self.spec, repo_path=str(self.workspace.resolve()), run_id="research-run",
                       profile="balanced", research=policy)
        self._git_in_workspace("init", "-q", "--template=")
        (self.workspace / ".gitignore").write_text(f"/{policy.root_dir}/*.md\n", encoding="utf-8")
        self._git_in_workspace("add", ".gitignore")
        self._git_in_workspace("commit", "-qm", "Track ignore rules")
        base = self._git_in_workspace("rev-parse", "HEAD")
        self.ledger.create_run(spec, run_id=spec.run_id, base_sha=base)
        return HerdrFleetWorkerExecutor(spec, ledger=self.ledger), base

    def _git_in_workspace(self, *args):
        return subprocess.run(
            ["git", "-C", str(self.workspace), "-c", "user.name=Test", "-c", "user.email=test@example.com",
             "-c", "commit.gpgSign=false", *args], capture_output=True, text=True, check=True,
        ).stdout.strip()

    def _research_worktree(self, executor, base, label):
        spec = executor.spec
        with patch.object(tempfile, "tempdir", str(self.root)):
            worktree = executor.create_worktree(
                spec.repo_path, label, source_dir=spec.repo_path, base_sha=base,
            )
        self.ledger.register_attempt(
            spec.run_id, spec.task_id, label, runner="codex", work_dir=worktree, branch=label,
        )
        path = Path(worktree)
        (path / spec.research.root_dir).mkdir(parents=True)
        return path

    def test_worker_blocks_all_control_commands_before_parsing_or_side_effects(self):
        literal_blocked_subcommands = [
            ("board", "apply"),
            ("verdict", "compare"),
            ("research", "init"),
            ("research", "index"),
            ("research", "promote"),
        ]
        self.assertEqual(set(literal_blocked_subcommands), set(WORKER_BLOCKED_SUBCOMMANDS))
        extra = [
            ("wait", "--batch", "legacy"), ("wait",), ("wait", "--run", "run-1"),
            ("wait", "--for", "mention", "--batch", "legacy"),
        ]
        commands = [(command,) for command in sorted(CONTROL_PLANE_COMMANDS)]
        for args in commands + literal_blocked_subcommands + extra:
            with self.subTest(args=args), patch.object(cli.v1_driver, "setup_env") as setup, \
                    patch.object(cli.os, "chdir") as chdir, patch.object(cli, "Ledger") as ledger:
                code, out, err = self.call("-C", "missing-directory", *args, worker=True)
                self.assertEqual(code, EXIT_FORBIDDEN)
                self.assertEqual(out, "")
                self.assertIn("HFLOW_WORKER=1", err)
                setup.assert_not_called()
                chdir.assert_not_called()
                ledger.assert_not_called()

    def test_worker_blocks_research_mutations_with_flags_before_action(self):
        for flags, action in (
            (("--repo", "list"), "init"),
            (("--research-dir=docs/research",), "index"),
            (("--json",), "promote"),
        ):
            with self.subTest(flags=flags, action=action), patch.object(cli, "build_parser") as parser:
                code, out, err = self.call("research", *flags, action, worker=True)
                self.assertEqual(code, EXIT_FORBIDDEN)
                self.assertEqual(out, "")
                self.assertIn("HFLOW_WORKER=1", err)
                self.assertIn(f"`research {action}`", err)
                parser.assert_not_called()

    def test_retro_command_wiring(self):
        self.assertIn("retro", CONTROL_PLANE_COMMANDS)
        self.assertEqual(self.call("retro", worker=True)[0], EXIT_FORBIDDEN)
        report = {"runs": []}
        bundle = {"dir": str(self.root / "retros" / "r1")}
        with patch.object(cli.retro, "collect_retro_report", return_value=report) as collect, \
                patch.object(cli.retro, "save_retro_bundle", return_value=bundle) as save, \
                patch.object(cli.retro, "run_retro_agent") as agent:
            data = self.invoke("retro", "--days", "3", "--no-live")
            self.assertEqual(data, {"ok": True, "report": report, "bundle": bundle})
            agent.assert_not_called()
            self.assertEqual(collect.call_args.kwargs["days"], 3)
            self.assertFalse(collect.call_args.kwargs["include_live"])
            save.assert_called_once()
        self.assertEqual(self.call("retro", "--review", "--fix")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("retro", "--apply")[0], EXIT_INVALID_INPUT)
        with patch.object(cli.retro, "collect_retro_report", return_value=report), \
                patch.object(cli.retro, "save_retro_bundle", return_value=bundle), \
                patch.object(cli.retro, "resolve_hflow_source_repo", return_value=None), \
                patch.object(cli.retro, "run_retro_agent", return_value={"ok": False}) as agent:
            self.assertEqual(self.call("retro", "--fix", "--apply", "--dry-run")[0], EXIT_FAILED)
            kwargs = agent.call_args.kwargs
            self.assertEqual((kwargs["mode"], kwargs["apply_fix"], kwargs["dry_run"]), ("fix", True, True))

    def test_worker_data_plane_round_trip(self):
        with patch.object(cli.v1_driver, "cmd_wait") as old_wait, patch.object(cli.v1_driver, "cmd_status") as old_status:
            mention = self.invoke("mention", "@alice", "--text", "验收", "--no-wakeup", worker=True)
            self.assertEqual((mention["actor"], mention["to"]), ("alice", "alice"))
            self.assertEqual((mention["task_id"], mention["attempt_id"]), ("task-1", "attempt-1"))
            wait = self.invoke("wait", "--for=mention", "--to", "@alice", "--timeout", "0", worker=True)
            self.assertEqual(wait["events"], [mention])
            note = self.invoke("note", "add", "--text", "实现细节", worker=True)
            self.assertEqual(note["author"], "alice")
            self.assertEqual(Path(note["path"]).read_text(), "实现细节")
            next_data = self.invoke(
                "note", "next", "--snapshot-sha", "def123", "--next", "复测", "--done", worker=True,
            )
            self.assertTrue(next_data["done"])
            self.assertEqual(next_data["base_sha"], "abc123")
            self.assertEqual(next_data["branch"], "topic")
            file = self.workspace / "report.txt"
            file.write_text("evidence", encoding="utf-8")
            manifest = self.invoke(
                "artifact", "add", "--file", str(file), "--kind", "test-report",
                "--subject-sha", "def123", worker=True,
            )
            self.assertEqual(Path(manifest["entries"][0]["uri"]).read_text(), "evidence")
            self.assertEqual(self.invoke("artifact", "list", worker=True), [manifest])

            verdict_file = self.json_file("verdict.json", {
                "passed": True, "verify_passed": True, "decision": True, "summary": "通过",
                "run_id": "run-2", "task_id": "task-2", "attempt_id": "attempt-2",
                "actor": "coordinator", "auditor_runner": "claude", "model_family": "claude",
            })
            submitted = self.invoke("verdict", "submit", "--file", verdict_file, worker=True)
            verdict = self.invoke("verdict", "show", "--id", submitted["verdict_id"], worker=True)
            self.assertEqual((verdict["run_id"], verdict["task_id"], verdict["attempt_id"]), ("run-1", "task-1", "attempt-1"))
            self.assertEqual(verdict["auditor_runner"], "codex")
            self.assertEqual(verdict["model_family"], "openai")
            self.assertEqual(self.invoke("verdict", "show", worker=True), [verdict])

            board_file = self.json_file("board.json", {"tasks": [{"id": "task-1", "title": "实现"}]})
            board = self.invoke("board", "apply", "--run", "run-1", "--file", board_file, "--expected-revision", "0")
            self.assertEqual(self.invoke("board", "show", worker=True), board)
            status = self.invoke("status", "--runs", worker=True)
            self.assertEqual(status["run"]["run_id"], "run-1")
            self.assertEqual(status["board"], board)
            self.assertEqual([item["attempt_id"] for item in status["attempts"]], ["attempt-1"])
            self.assertEqual(status["cursor"], self.ledger.latest_seq("run-1"))
            old_wait.assert_not_called()
            old_status.assert_not_called()

        written = self.ledger.list_events("run-1")
        self.assertEqual([e.type for e in written], [
            "mention.sent", "note.added", "next.published", "artifact.published", "verdict.submitted", "board.updated",
        ])
        self.assertTrue(all((e.actor, e.task_id, e.attempt_id) == ("alice", "task-1", "attempt-1") for e in written[:-1]))
        self.assertEqual(self.ledger.latest_seq("run-2"), 0)

    def test_worker_cannot_override_run_or_forge_checkpoint_owner(self):
        blob = self.json_file("next.json", {
            "run_id": "run-2", "task_id": "task-2", "attempt_id": "attempt-2",
            "runner": "claude", "branch": "other", "snapshot_sha": "def123", "next_instructions": "继续",
        })
        for args in [
            ("mention", "coordinator", "--text", "x"), ("wait", "--for", "mention"),
            ("note", "add", "--text", "x"), ("note", "next", "--file", blob),
            ("artifact", "add", "--kind", "test", "--file", blob), ("artifact", "list"),
            ("verdict", "submit", "--file", blob), ("verdict", "show"),
            ("board", "show"), ("status",),
        ]:
            with self.subTest(args=args):
                self.invoke(*args, "--run", "run-2", worker=True, status=EXIT_FORBIDDEN)
        code, _, _ = self.call("mention", "coordinator", "--text", "x", "--actor", "nobody", worker=True)
        self.assertEqual(code, EXIT_INVALID_INPUT)
        checkpoint = self.invoke("note", "next", "--file", blob, worker=True)
        self.assertEqual(
            (checkpoint["run_id"], checkpoint["task_id"], checkpoint["attempt_id"], checkpoint["branch"]),
            ("run-1", "task-1", "attempt-1", "topic"),
        )
        self.assertEqual(self.ledger.latest_seq("run-2"), 0)

    def test_worker_requires_bound_context(self):
        with patch.dict(os.environ, {"HFLOW_WORKER": "1"}), patch.object(cli, "Ledger") as ledger:
            code, _, _ = self.call("status", "--run", "run-1")
        self.assertEqual(code, EXIT_FORBIDDEN)
        ledger.assert_not_called()

    def test_stop_cli_validation_and_worker_airlock(self):
        self.assertEqual(self.call("stop")[0], 2)
        self.assertEqual(self.call("stop", "--run", "unknown")[0], EXIT_INVALID_INPUT)
        self.ledger.update_run_status("run-1", "completed")
        self.assertEqual(self.call("stop", "--run", "run-1")[0], EXIT_INVALID_INPUT)
        with patch.object(cli, "Ledger") as ledger, patch.object(cli.v1_driver, "setup_env") as setup:
            code, out, err = self.call("stop", "--run", "run-1", worker=True)
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertEqual(out, "")
        self.assertIn("HFLOW_WORKER=1", err)
        ledger.assert_not_called()
        setup.assert_not_called()
        self.assertIn("stop", CONTROL_PLANE_COMMANDS)

    def test_stop_dry_run_preserves_ledger_and_only_plans_selected_run(self):
        from hflow import worktree_gc

        before = {run_id: self.ledger.get_run(run_id) for run_id in ("run-1", "run-2")}
        with patch.object(worktree_gc, "plan_stop_run", wraps=worktree_gc.plan_stop_run) as plan, \
                patch.object(worktree_gc, "execute_stop_run") as execute:
            data = self.invoke("stop", "--run", "run-1")
        self.assertTrue(data["ok"])
        self.assertTrue(data["dry_run"])
        plan.assert_called_once()
        self.assertEqual(plan.call_args.args[1], "run-1")
        execute.assert_not_called()
        self.assertEqual({run_id: self.ledger.get_run(run_id) for run_id in before}, before)

    def test_stop_apply_cancels_only_selected_and_closes_selected_terminals(self):
        from hflow import worktree_gc

        closed = []
        terminals = [
            {"id": "term-one", "command": "hflow run HFLOW_RUN_ID=run-1", "state": "live"},
            {"id": "term-two", "command": "hflow run HFLOW_RUN_ID=run-2", "state": "live"},
        ]
        with patch.object(worktree_gc, "_process_matches_run", return_value=False), \
                patch.object(worktree_gc, "_stop_git_plans", return_value=[]), \
                patch.object(worktree_gc, "_inventory", side_effect=lambda errors, fetch=None: terminals), \
                patch.object(worktree_gc, "_close_terminals", side_effect=lambda ids, close, errors: closed.extend(ids) or ids):
            data = self.invoke("stop", "--run", "run-1", "--apply")
        self.assertTrue(data["ok"])
        self.assertEqual(self.ledger.get_run("run-1")["status"], "cancelled")
        self.assertEqual(self.ledger.get_run("run-2")["status"], "planned")
        self.assertEqual(closed, ["term-one"])
        self.assertEqual(data["closed_terminals"], ["term-one"])

    def test_stop_gc_flags_and_watchdog_private_dispatch(self):
        from hflow import worktree_gc

        for flags, expected in [
            (("--discard-unmerged",), True),
            (("--keep-git",), False),
        ]:
            with self.subTest(flags=flags), patch.object(worktree_gc, "_process_matches_run", return_value=False), \
                    patch.object(worktree_gc, "_stop_git_plans", return_value=[]) as git_plans, \
                    patch.object(worktree_gc, "_inventory", return_value=[]), \
                    patch.object(worktree_gc, "apply_run_git_gc", wraps=worktree_gc.apply_run_git_gc) as apply_gc:
                self.ledger.update_run_status("run-1", "planned")
                self.invoke("stop", "--run", "run-1", "--apply", *flags)
                if expected:
                    git_plans.assert_called_once()
                    self.assertTrue(git_plans.call_args.args[3])
                    apply_gc.assert_called_once()
                else:
                    git_plans.assert_not_called()
                    apply_gc.assert_not_called()

        parser = cli.build_parser()
        public_choices = set(parser._subparsers._group_actions[0].choices)
        self.assertNotIn(worktree_gc.WATCHDOG_INTERNAL_FLAG, public_choices)
        with patch.object(worktree_gc, "run_watchdog_loop", return_value=EXIT_OK) as watchdog:
            code = cli.main([
                worktree_gc.WATCHDOG_INTERNAL_FLAG,
                "--pipe-fd", "17",
                "--run-id", "run-1",
                "--ledger-db", str(self.root / "ledger.db"),
                "--run-dir", str(self.root / "runs" / "run-1"),
                "--caller-tid", "term-caller",
            ])
        self.assertEqual(code, EXIT_OK)
        watchdog.assert_called_once()

    def test_worker_airlock_blocks_internal_watchdog(self):
        from hflow import worktree_gc

        with patch.dict(os.environ, {
            "HFLOW_WORKER": "1",
            "HFLOW_RUN_ID": "run-1",
            "HFLOW_TASK_ID": "task-1",
            "HFLOW_ATTEMPT_ID": "attempt-1",
        }), patch.object(worktree_gc, "run_watchdog_loop", return_value=EXIT_OK) as watchdog:
            stdout, stderr = StringIO(), StringIO()
            with redirect_stdout(stdout), redirect_stderr(stderr):
                code = cli.main([
                    "__hflow_watchdog",
                    "--pipe-fd", "17",
                    "--run-id", "run-1",
                    "--ledger-db", str(self.root / "ledger.db"),
                    "--run-dir", str(self.root / "runs" / "run-1"),
                    "--caller-tid", "term-caller",
                ])
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("HFLOW_WORKER=1", stderr.getvalue())
        watchdog.assert_not_called()

    def test_keyboard_interrupt_returns_130_without_traceback(self):
        stdout, stderr = StringIO(), StringIO()
        with patch.object(cli, "cmd_version", side_effect=KeyboardInterrupt), \
                redirect_stdout(stdout), redirect_stderr(stderr):
            code = cli.main(argv=["version"])
        self.assertEqual(code, 130)
        combined = stdout.getvalue() + stderr.getvalue()
        self.assertNotIn("Traceback", combined)
        self.assertNotIn("KeyboardInterrupt", combined)

    def test_wait_timeout_and_match(self):
        timed_out = self.invoke("wait", "--run", "run-1", "--for", "mention", "--timeout", "0", status=EXIT_TIMEOUT)
        self.assertEqual(timed_out["status"], "timeout")
        self.ledger.append_event("run-1", "note.added", "coordinator")
        event = self.ledger.append_event("run-1", "mention.sent", "reviewer", task_id="peer", to="alice")
        matched = self.invoke(
            "wait", "--run", "run-1", "--for", "mention", "--after", "1", "--task", "peer", "--to", "alice",
            "--timeout", "0",
        )
        self.assertEqual(matched["events"][0]["event_id"], event.event_id)
        self.assertEqual(matched["cursor"], event.seq)
        self.assertEqual(self.invoke("wait", "--run", "run-1", "--any", "--timeout", "0")["status"], "matched")

    def test_shortcuts_pass_positionals_and_set_mode(self):
        for mode in SHORTCUT_MODES:
            with self.subTest(mode=mode), patch.object(cli, "FormationOrchestrator") as formation:
                formation.return_value.execute.return_value = {"ok": True}
                self.invoke(mode, "优化查询性能", "--verify", "pytest", "--host", "local")
                spec, executor = formation.call_args.args
                self.assertEqual((spec.formation, spec.description, spec.verify_command), (mode, "优化查询性能", "pytest"))
                self.assertIs(executor.ledger, formation.call_args.kwargs["ledger"])
                formation.return_value.execute.assert_called_once_with()

    def test_run_spec_fleet_and_qa_defaults_and_round_trip(self):
        with patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            for custom in (False, True):
                raw = {"repoPath": str(self.workspace), "description": "policy test", "formation": "solo"}
                if custom:
                    raw["fleet"] = {"allowRemoteSpillover": True}
                    raw["qaPolicy"] = {"maxFixRounds": None, "severityGate": False, "nonConvergenceAbortRounds": 4}
                self.invoke("run", "--spec-file", self.json_file(f"policy-{custom}.json", raw))
                spec = formation.call_args.args[0]
                for parsed in (spec, ExecutionSpec.from_dict(spec.to_dict())):
                    self.assertEqual(parsed.fleet.target_host, "auto")
                    self.assertIs(parsed.fleet.allow_remote_spillover, custom)
                    self.assertEqual(parsed.qa_policy.max_fix_rounds, 2)
                    self.assertIs(parsed.qa_policy.severity_gate, not custom)
                    self.assertEqual(parsed.qa_policy.non_convergence_abort_rounds, 4 if custom else None)

    def test_run_combines_v2_spec_and_v3_options(self):
        spec_file = self.json_file("spec.json", {
            "version": "2.0", "repoPath": str(self.workspace), "taskId": "opc", "project": "p",
            "formation": "solo", "description": "existing", "verifyCommand": "old-check",
            "qaPolicy": {"maxDurationSecs": 89}, "fleet": {"targetHost": "other", "pinnedRunner": "claude"},
            "closeoutPolicy": {"protectedRepo": True},
        })
        subtasks = self.json_file("subtasks.json", [{"id": "one", "title": "One"}])
        with patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke(
                "run", "--spec-file", spec_file, "--mode", "race", "--verify", "new-check", "--host", "local",
                "--runner", "codex", "--git-hub-host", "hub", "--skip-audit", "--risk-tier", "low",
                "--max-fix-rounds", "7", "--from-next", "n-1", "--isolation", "worktree", "--paths", "a,b",
                "--subtasks-file", subtasks, "--hypothesis", "A", "--hypothesis", "B", "--criteria", "stable",
                "--target-sha", "abc", "--mainline-verdict", "v-1", "--post-mode", "audit",
                "--allow-same-family", "--max-relays", "2", "--max-pair-cycles", "3", "--auto-closeout",
                "--auto-push",
            )
        spec = formation.call_args.args[0]
        self.assertEqual((spec.version, spec.task_id, spec.formation, spec.description), ("2.0", "opc", "race", "existing"))
        self.assertEqual((spec.risk_tier, spec.qa_policy.max_fix_rounds, spec.qa_policy.max_duration_secs), ("low", 7, 89))
        self.assertTrue(spec.qa_policy.skip_audit)
        self.assertEqual((spec.fleet.target_host, spec.fleet.pinned_runner, spec.fleet.git_hub_host), ("local", "codex", "hub"))
        self.assertEqual((spec.from_next, spec.isolation, spec.paths), ("n-1", "worktree", ["a", "b"]))
        self.assertEqual([item["description"] for item in spec.hypotheses], ["A", "B"])
        self.assertEqual((spec.subtasks[0]["id"], spec.criteria, spec.post_formations), ("one", ["stable"], ["audit"]))
        self.assertEqual((spec.target_sha, spec.mainline_verdict_ref, spec.max_relays, spec.max_pair_cycles), ("abc", "v-1", 2, 3))
        self.assertTrue(spec.allow_same_family_race)
        self.assertEqual(spec.closeout_policy.mode, "open_pr")
        self.assertTrue(spec.closeout_policy.auto_push)

    def test_dry_run_uses_preview_without_writing_a_ledger_or_probing(self):
        with patch.object(cli, "FormationOrchestrator") as formation, patch.object(cli, "Ledger") as ledger, \
                patch.object(cli, "probe_fleet") as probe:
            formation.return_value.plan_preview.return_value = {"ok": True, "mode": "pair"}
            code, out, err = self.call("pair", "协作", "--dry-run", "--json-events")
            self.assertEqual(code, EXIT_OK, err)
        events = [json.loads(line) for line in out.splitlines() if line.strip()]
        self.assertEqual([evt["event"] for evt in events], ["formation_resolved", "execution_finished"])
        self.assertEqual(events[1]["status"], "dry_run")
        formation.return_value.plan_preview.assert_called_once_with()
        formation.return_value.execute.assert_not_called()
        ledger.assert_not_called()
        probe.assert_not_called()

    def rules_home(self, **rule):
        home = self.root / "hflow-rules-home"
        if rule:
            pack = home / "rules" / "demo"
            pack.mkdir(parents=True, exist_ok=True)
            config = {"pack_id": "demo", "title": "Demo", "match": {"repo_names": ["repo"]}, **rule}
            (pack / "rule.json").write_text(json.dumps(config), encoding="utf-8")
        env = patch.dict(os.environ, {"HFLOW_HOME": str(home)})
        env.start()
        self.addCleanup(env.stop)
        return home

    def test_run_spec_applies_matching_repo_rules(self):
        self.rules_home(min_risk_tier="critical", default_verify_command="make check",
                        constraints=["Keep the public API"], acceptance_criteria=["Docs updated"])
        with patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke("run", "--prompt", "实现功能", "--repo", str(self.workspace), "--criteria", "stable")
        spec = formation.call_args.args[0]
        self.assertEqual(spec.verify_command, "make check")
        self.assertEqual(spec.qa_policy.risk_tier, "critical")
        self.assertEqual(spec.criteria, ["stable", "Keep the public API", "Docs updated"])
        restored = ExecutionSpec.from_dict(json.loads(json.dumps(spec.to_dict())))
        self.assertEqual((restored.risk_tier, restored.qa_policy.risk_tier), ("critical", "critical"))

    def test_quota_failover_flags_apply_to_qa_policy(self):
        with patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke(
                "run", "--prompt", "实现功能", "--repo", str(self.workspace),
                "--no-quota-failover", "--max-quota-failovers", "3",
            )
        spec = formation.call_args.args[0]
        self.assertFalse(spec.qa_policy.enable_quota_failover)
        self.assertEqual(spec.qa_policy.max_quota_failovers, 3)

        with patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke(
                "run", "--prompt", "实现功能", "--repo", str(self.workspace),
                "--max-quota-failovers", str(MAX_QUOTA_FAILOVERS + 20),
            )
        self.assertTrue(formation.call_args.args[0].qa_policy.enable_quota_failover)
        self.assertEqual(formation.call_args.args[0].qa_policy.max_quota_failovers, MAX_QUOTA_FAILOVERS)

        with patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke(
                "run", "--prompt", "实现功能", "--repo", str(self.workspace),
                "--max-quota-failovers", "-4",
            )
        self.assertEqual(formation.call_args.args[0].qa_policy.max_quota_failovers, 0)

    def test_wait_batch_accepts_no_auto_failover(self):
        with patch.object(cli.v1_driver, "cmd_wait", return_value=0) as handler:
            code, _, err = self.call("wait", "--batch", "b", "--no-auto-failover")
        self.assertEqual(code, EXIT_OK, err)
        self.assertTrue(handler.call_args.args[0].no_auto_failover)

    def test_rules_cli_list_match_show_check_and_init(self):
        home = self.rules_home()
        self.assertEqual(self.invoke("rules", "list")["packs"], [])
        created = self.invoke("rules", "init", "demo", "--repo", str(self.workspace), "--title", "Demo")
        self.assertEqual(Path(created["path"]), (home / "rules" / "demo").resolve())
        self.invoke("rules", "init", "demo", status=EXIT_FAILED)
        self.assertEqual(self.invoke("rules", "init", "demo", "--force")["pack_id"], "demo")
        self.invoke("rules", "init", "demo", "--repo", str(self.workspace), "--force")
        self.assertEqual([pack["pack_id"] for pack in self.invoke("rules", "list")["packs"]], ["demo"])
        self.assertEqual(self.invoke("rules", "show", "demo")["match"], {"repo_names": ["repo"]})
        self.invoke("rules", "show", "missing", status=EXIT_INVALID_INPUT)
        matched = self.invoke("rules", "match", "--repo", str(self.workspace))
        self.assertEqual(matched["matched_packs"], ["demo"])
        self.assertEqual(self.invoke("rules", "match", "--repo", str(self.root))["matched_packs"], [])

        passed = self.invoke("rules", "check", "--repo", str(self.workspace), "--stage", "verify")
        self.assertEqual((passed["status"], passed["passed"]), ("pass", True))
        config_path = home / "rules" / "demo" / "rule.json"
        config = json.loads(config_path.read_text(encoding="utf-8"))
        config["stages"] = {"verify": {"commands": ["echo rule-broken >&2; exit 4"]},
                            "closeout": {"commands": ["exit 5"], "skip_script": True}}
        config_path.write_text(json.dumps(config), encoding="utf-8")
        blocked = self.invoke("rules", "check", "--repo", str(self.workspace), "--work-dir", str(self.workspace),
                              status=EXIT_FAILED)
        self.assertTrue(blocked["blocked"])
        self.assertIn("rule-broken", blocked["summary"])
        pending = self.invoke("rules", "check", "--repo", str(self.workspace), "--stage", "closeout", "--plan-only")
        self.assertEqual((pending["status"], pending["passed"]), ("pending_gate", True))
        self.invoke("rules", "check", "--repo", str(self.workspace), "--stage", "closeout", status=EXIT_FAILED)
        code, _, err = self.call("rules", "check", "--stage", "deploy")
        self.assertEqual(code, 2, err)

    def test_config_cli_edits_local_settings_and_starts_ui(self):
        home = self.rules_home()
        state = self.invoke("config", "set-executor", "mycli", "--bin", "mycli-bin", "--label", "My CLI",
                            "--family", "openai", "--model-flag=-m", "--enable")["state"]
        executor = next(item for item in state["executors"] if item["id"] == "mycli")
        self.assertEqual((executor["bin"], executor["label"], executor["model_flag"], executor["enabled"]),
                         ("mycli-bin", "My CLI", "-m", True))
        self.invoke("config", "add-model", "mycli", "my-model", "--name", "My Model", "--effort", "High")
        saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["executors"]["mycli"]["custom_models"],
                         [{"model_id": "my-model", "display_name": "My Model", "effort": "high"}])
        slots = self.invoke("config", "set-slot", "my-slot", "--cli", "mycli", "--tier", "mid",
                            "--mode", "pin", "--model", "my-model")["state"]["slots"]
        self.assertEqual(next(s for s in slots if s["slot"] == "my-slot")["model_id"], "my-model")
        self.invoke("config", "add-model", "missing-cli", "x", status=EXIT_INVALID_INPUT)
        self.invoke("config", "set-executor", "mycli", "--disable")
        self.assertEqual(self.invoke("config", "show")["config_path"], str((home / "config.json").resolve()))
        self.invoke("config", "remove-model", "mycli", "my-model")
        self.assertEqual(json.loads((home / "config.json").read_text())["executors"]["mycli"]["custom_models"], [])
        with patch.object(cli.config_ui, "serve_config_ui", return_value=0) as serve:
            self.assertEqual(self.call("config")[0], EXIT_OK)
            self.assertEqual(self.call("config", "ui", "--port", "8123", "--no-open", "--idle-timeout", "9")[0], EXIT_OK)
            self.assertEqual(self.call("config", "--port", "70000")[0], EXIT_INVALID_INPUT)
        self.assertEqual(serve.call_args_list, [
            unittest.mock.call(port=0, open_browser=True, idle_timeout_secs=0),
            unittest.mock.call(port=8123, open_browser=False, idle_timeout_secs=9),
        ])
        for args in (("rules", "list"), ("rules", "check"), ("config",), ("config", "show")):
            with self.subTest(args=args):
                self.assertEqual(self.call(*args, worker=True)[0], EXIT_FORBIDDEN)

    def test_view_flag_on_run_decompose_and_race(self):
        cases = (("run", "hidden"), ("decompose", "split"), ("race", "tabs"), ("run", "auto"))
        for mode, view in cases:
            with self.subTest(mode=mode, view=view), patch.object(cli, "FormationOrchestrator") as formation, \
                    patch.object(cli, "probe_fleet", return_value=[]):
                formation.return_value.execute.return_value = {"ok": True}
                prompt = ("--prompt", "做功能") if mode == "run" else ("做功能",)
                self.invoke(mode, *prompt, "--repo", str(self.workspace), "--view", view, "--host", "local")
                spec, executor = formation.call_args.args
                self.assertEqual(spec.formation, "auto" if mode == "run" else mode)
                self.assertEqual(spec.view, view)
                self.assertEqual(executor.view, view)
        with patch.object(cli, "FormationOrchestrator") as formation, patch.object(cli, "probe_fleet", return_value=[]):
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke("run", "--prompt", "做功能", "--repo", str(self.workspace), "--host", "local")
            spec, executor = formation.call_args.args
            self.assertEqual((spec.view, executor.view), ("auto", "auto"))
        self.assertEqual(self.call("run", "--prompt", "做功能", "--view", "focus")[0], 2)
        self.assertEqual(self.call("decompose", "--view", "grid")[0], 2)

    def test_config_set_view_show_and_reset(self):
        home = self.rules_home()
        code, out, err = self.call("config", "show")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("[Worker view] default_view=hidden", out)
        self.assertNotIn("env override", out)
        for view in ("hidden", "split", "tabs"):
            state = self.invoke("config", "set-view", view)["state"]["worker_view"]
            self.assertEqual((state["default_view"], state["configured"], state["options"]),
                             (view, view, ["hidden", "split", "tabs"]))
            saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["default_view"], view)
            self.assertNotIn("worker_view", saved)
        self.assertEqual(self.call("config", "set-view", "split", "--reset")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-view")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-view", "auto")[0], 2)
        self.assertEqual(self.call("config", "set-view", "focus")[0], 2)
        code, out, err = self.call("config", "show")
        self.assertIn("[Worker view] default_view=tabs", out)
        self.invoke("config", "set-view", "--reset")
        saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
        self.assertNotIn("default_view", saved)
        self.assertNotIn("worker_view", saved)
        shown = self.invoke("config", "show")["worker_view"]
        self.assertEqual((shown["default_view"], shown["configured"], shown["env_override"]), ("hidden", "", ""))
        with patch.dict(os.environ, {"HFLOW_VIEW": "split"}):
            code, out, err = self.call("config", "show")
            self.assertEqual(code, EXIT_OK, err)
            self.assertIn("[Worker view] default_view=split (env override: split)", out)
            self.assertEqual(self.invoke("config", "show")["worker_view"]["env_override"], "split")
        with patch.dict(os.environ, {"HFLOW_VIEW": "nope"}):
            noisy = self.invoke("config", "show")["worker_view"]
            self.assertEqual((noisy["default_view"], noisy["env_override"]), ("hidden", ""))

    def test_config_set_profile_parses_quality_gates_and_formats_them(self):
        home = self.rules_home()
        code, out, err = self.call("config", "show")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("speculative_repair_mode=quality_gated", out)
        self.assertIn("speculative_repair_min_score=0.85", out)
        self.assertIn("min_race_quality_score=0.7", out)
        self.assertIn("min_quality_reliability=0.65", out)
        self.assertIn("local_only=true", out)
        self.assertIn("allow_fast_models=false", out)

        state = self.invoke(
            "config", "set-profile", "turbo",
            "--speculative-repair-mode", "best_of_all",
            "--speculative-repair-min-score", "0.91",
            "--min-race-quality-score", "0.72",
            "--min-quality-reliability", "0.66",
        )["state"]["execution_profile"]
        self.assertEqual(state["profile"], "turbo")
        self.assertEqual(state["speculative_repair_mode"], "best_of_all")
        self.assertEqual(state["speculative_repair_min_score"], 0.91)
        self.assertEqual(state["min_race_quality_score"], 0.72)
        self.assertEqual(state["min_quality_reliability"], 0.66)
        self.assertTrue(state["local_only"])
        self.assertFalse(state["allow_fast_models"])
        saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
        for bucket in ("execution_profile", "turbo"):
            self.assertEqual(saved[bucket]["speculative_repair_mode"], "best_of_all")
            self.assertEqual(saved[bucket]["speculative_repair_min_score"], 0.91)
            self.assertEqual(saved[bucket]["min_race_quality_score"], 0.72)
            self.assertEqual(saved[bucket]["min_quality_reliability"], 0.66)
        shown = self.invoke("config", "show")
        formatted = cli._format_config_state(shown)
        for token in (
            "speculative_repair_mode=best_of_all",
            f"speculative_repair_min_score={state['speculative_repair_min_score']}",
            f"min_race_quality_score={state['min_race_quality_score']}",
            f"min_quality_reliability={state['min_quality_reliability']}",
            "local_only=true",
            "allow_fast_models=false",
        ):
            self.assertIn(token, formatted)
        code, out, err = self.call("config", "show")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn(formatted.split("[Execution profile] ", 1)[1], out)

        before = (home / "config.json").read_bytes()
        self.assertEqual(self.call(
            "config", "set-profile", "--speculative-repair-mode", "race",
        )[0], 2)
        self.assertEqual(self.call(
            "config", "set-profile", "--speculative-repair-min-score", "1.5",
        )[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call(
            "config", "set-profile", "--min-race-quality-score", "-0.1",
        )[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call(
            "config", "set-profile", "--min-quality-reliability", "2",
        )[0], EXIT_INVALID_INPUT)
        self.assertEqual((home / "config.json").read_bytes(), before)

        kept = self.invoke(
            "config", "set-profile", "--speculative-repair-mode", "quality_gated",
        )["state"]["execution_profile"]
        self.assertEqual(kept["profile"], "turbo")
        self.assertEqual(kept["speculative_repair_mode"], "quality_gated")
        self.assertEqual(kept["speculative_repair_min_score"], 0.91)
        self.assertEqual(kept["min_race_quality_score"], 0.72)
        self.assertEqual(kept["min_quality_reliability"], 0.66)

    def test_v1_commands_dispatch_with_compatible_arguments(self):
        cases = [
            ("spawn", ("--batch", "b", "-j", "worker", "codex", "prompt.md"), "job", [["worker", "codex", "prompt.md"]]),
            ("wait", ("--batch", "b", "--any", "--timeout", "42"), "timeout", 42),
            ("fix", ("--batch", "b", "-j", "worker", "feedback.md"), "job", [["worker", "feedback.md"]]),
            ("retry", ("--batch", "b", "-j", "worker", "same"), "job", [["worker", "same"]]),
            ("merge", ("--batch", "b", "--cleanup"), "cleanup", True),
            ("close", ("--batch", "b"), "batch", "b"),
            ("doctor", (), "cmd", "doctor"),
            ("status", ("--batch", "b"), "batch", "b"),
        ]
        for command, args, field, value in cases:
            with self.subTest(command=command), patch.object(cli.v1_driver, f"cmd_{command}", return_value=0) as handler:
                code, _, err = self.call("-C", str(self.workspace), command, *args)
                self.assertEqual(code, EXIT_OK, err)
                self.assertEqual(getattr(handler.call_args.args[0], field), value)

    def test_board_revision_conflict_verdict_compare_and_recent_runs(self):
        board = self.json_file("board.json", [{"id": "task-1", "title": "Implement"}])
        self.invoke("board", "apply", "--run", "run-1", "--file", board, "--expected-revision", "0")
        self.invoke("board", "apply", "--run", "run-1", "--file", board, "--expected-revision", "0", status=EXIT_CONFLICT)
        for label, kind, runner in (("main", "mainline", "codex"), ("audit", "independent_audit", "claude")):
            verdict = AuditVerdict(True, True, runner, label, verdict_id=label, run_id="run-1", subject_sha="abc", kind=kind)
            self.ledger.save_verdict(verdict)
        result = self.invoke("verdict", "compare", "--run", "run-1", "--audit", "audit", "--against", "main")
        self.assertEqual(result["outcome"], "match_pass")
        self.assertEqual({r["run_id"] for r in self.invoke("status", "--runs")["runs"]}, {"run-1", "run-2"})
        self.assertEqual(self.invoke("version")["version"], HFLOW_VERSION)

    def test_closeout_run_plan_apply_and_legacy_apply(self):
        self.ledger.update_run_status("run-1", "awaiting_closeout", summary={
            "work_dir": str(self.workspace), "branch": "topic", "subject_sha": "abc123",
        })
        with patch.object(cli, "run_closeout", return_value=CloseoutResult(True, "manual", "plan_ready")) as closeout:
            self.invoke("closeout", "--run", "run-1")
            options = closeout.call_args.kwargs
            self.assertFalse(options["apply"])
            self.assertEqual((options["work_branch"], options["expected_verified_sha"]), ("topic", "abc123"))
            self.assertTrue(callable(options["cleanup_ui_fn"]))
            self.assertEqual(self.ledger.get_run("run-1")["status"], "awaiting_closeout")
            self.invoke("closeout", "--run", "run-1", "--apply")
            self.assertTrue(closeout.call_args.kwargs["apply"])
            self.assertEqual(self.ledger.get_run("run-1")["status"], "completed")
            self.ledger.update_run_status("run-1", "awaiting_closeout")
            closeout.return_value = CloseoutResult(False, "manual", "failed")
            self.invoke("closeout", "--run", "run-1", "--apply", status=EXIT_FAILED)
            self.assertEqual(self.ledger.get_run("run-1")["status"], "awaiting_closeout")
            closeout.return_value = CloseoutResult(True, "manual", "plan_ready")
            self.assertTrue(callable(closeout.call_args.kwargs["cleanup_ui_fn"]))
            self.invoke(
                "closeout", "--repo", str(self.workspace), "--work-dir", str(self.workspace), "--branch",
                "topic", "--target", "main", "--protected", "--auto-push",
            )
            spec, = closeout.call_args.args
            options = closeout.call_args.kwargs
            self.assertTrue(options.get("apply", True))
            self.assertNotIn("cleanup_ui_fn", options)
            self.assertEqual(options["target_branch"], "main")
            self.assertTrue(spec.closeout_policy.auto_push)
            self.assertEqual(spec.closeout_policy.mode, "open_pr")

    def test_executor_detects_ignored_research_at_spec_only_root(self):
        executor, base = self._research_run()
        worktree = self._research_worktree(executor, base, "ignored-research")
        self.assertTrue(executor._is_unmodified_worktree(str(worktree), base))

        note = worktree / executor.spec.research.root_dir / "note.md"
        note.write_text("Research notes\n", encoding="utf-8")
        status = subprocess.run(
            ["git", "-C", str(worktree), "status", "--porcelain"], capture_output=True, text=True, check=True,
        )
        self.assertEqual(status.stdout, "")
        self.assertFalse(executor._is_unmodified_worktree(str(worktree), base))

    def test_executor_cleanup_preserves_partial_and_failed_research_worktrees(self):
        executor, base = self._research_run()
        spec = executor.spec
        partial = self._research_worktree(executor, base, "partial-salvage")
        failed = self._research_worktree(executor, base, "failed-salvage")
        (partial / spec.research.root_dir / "note.md").write_bytes(b"small note\n")
        for worktree in (partial, failed):
            (worktree / spec.research.root_dir / "large.md").write_bytes(b"a" * 64)

        with patch.object(research, "MAX_RESEARCH_FILE_BYTES", 32), redirect_stderr(StringIO()):
            result = executor.cleanup()

        self.assertFalse(result["ok"])
        self.assertEqual(len(result["errors"]), 2)
        registered = self._git_in_workspace("worktree", "list", "--porcelain")
        for worktree in (partial, failed):
            self.assertIn(f"worktree {worktree}", registered)
            self.assertEqual((worktree / spec.research.root_dir / "large.md").read_bytes(), b"a" * 64)
        events = self.ledger.list_events(spec.run_id, event_types=["research.salvaged"])
        self.assertEqual(len(events), 1)
        self.assertFalse(events[0].payload["complete"])
        self.assertEqual(events[0].payload["files"], [f"{spec.research.root_dir}/note.md"])

    def test_race_cleanup_disables_pruning_after_incomplete_research_salvage(self):
        executor, base = self._research_run()
        spec = replace(executor.spec, runners=["codex", "claude"])
        orch = FormationOrchestrator(spec, executor, ledger=self.ledger, no_viz=True)
        orch.run_id, orch.base_sha = spec.run_id, base
        attempts = []
        worktrees = []
        for index, runner in enumerate(spec.runners, 1):
            label = f"candidate-{index}"
            worktree = self._research_worktree(executor, base, label)
            worktrees.append((str(worktree), label))
            note = worktree / spec.research.root_dir / "large.md"
            note.write_bytes(b"a" * 64)
            if index == 1:
                note.with_name("note.md").write_bytes(b"small note\n")
            task = WorkerTask(label, runner, str(worktree), branch=label, base_sha=base,
                              task_id=spec.task_id, attempt_id=label, run_id=spec.run_id)
            attempts.append(_Attempt(task, handle={"work_dir": str(worktree)}, error="worker failed"))

        stderr = StringIO()
        with (
            patch.object(orch, "_worktree", side_effect=worktrees),
            patch.object(orch, "_prepare", side_effect=attempts),
            patch.object(orch, "_run_worker_with_failover", side_effect=lambda attempt, **_: attempt),
            patch.object(executor, "cleanup_worker", wraps=executor.cleanup_worker) as cleanup,
            patch.object(research, "MAX_RESEARCH_FILE_BYTES", 32),
            redirect_stderr(stderr),
        ):
            result = orch._run_race(spec.runners, [])

        self.assertEqual(result["outcome"], "no_best")
        self.assertEqual([call.kwargs for call in cleanup.call_args_list], [{"prune_empty_worktree": False}] * 2)
        self.assertEqual(stderr.getvalue().count("keeping worktree intact"), 2)
        registered = self._git_in_workspace("worktree", "list", "--porcelain")
        for path, _ in worktrees:
            self.assertIn(f"worktree {path}", registered)
            self.assertEqual((Path(path) / spec.research.root_dir / "large.md").read_bytes(), b"a" * 64)

    def test_decompose_preserves_repair_worktree_when_research_salvage_is_incomplete(self):
        executor, base = self._research_run()
        spec = replace(executor.spec, profile="turbo", runners=["codex", "claude"])
        spec = replace(spec, qa_policy=replace(spec.qa_policy, enable_auto_escalation=True))
        orch = FormationOrchestrator(spec, executor, ledger=self.ledger, memory=executor.memory, no_viz=True)
        orch.run_id, orch.base_sha = spec.run_id, base
        protected = self._research_worktree(executor, base, "partial-repair")
        empty = self._research_worktree(executor, base, "empty-repair")
        note = protected / spec.research.root_dir / "large.md"
        note.write_bytes(b"a" * 64)
        note.with_name("note.md").write_bytes(b"small note\n")
        task = WorkerTask(spec.task_id, "codex", spec.repo_path, task_id=spec.task_id, base_sha=base)
        failed = _Attempt(task, error="initial shard failed")
        retry_error = "retry worker could not start"
        integration = (spec.repo_path, None)

        stderr = StringIO()
        with (
            patch.object(orch, "_turbo_cfg", return_value={"speculative_repair": True}),
            patch.object(orch, "_compute_wave_budget", return_value=2),
            patch.object(orch, "_worktree", side_effect=[integration, integration,
                         (str(protected), "partial-repair"), (str(empty), "empty-repair")]),
            patch.object(orch, "_prepare", side_effect=[failed, RuntimeError(retry_error), RuntimeError(retry_error)]),
            patch.object(orch, "_run_worker_with_failover", return_value=failed),
            patch.object(research, "MAX_RESEARCH_FILE_BYTES", 32),
            redirect_stderr(stderr),
        ):
            result = orch._run_decompose(spec.runners, [])

        self.assertEqual(result["failed_tasks"], {spec.task_id: retry_error})
        self.assertIn("keeping worktree intact", stderr.getvalue())
        self.assertIn(f"worktree {protected}", self._git_in_workspace("worktree", "list", "--porcelain"))
        self.assertEqual(note.read_bytes(), b"a" * 64)
        self.assertFalse(empty.exists())

    def test_cli_cleanup_preserves_worktree_when_published_salvage_is_incomplete(self):
        executor, base = self._research_run()
        spec = executor.spec
        for entry_count in (0, 1):
            with self.subTest(entry_count=entry_count):
                label = f"published-{entry_count}"
                worktree = self._research_worktree(executor, base, label)
                files = [worktree / spec.research.root_dir / name for name in ("first.md", "second.md")]
                for note in files:
                    note.write_bytes(b"research notes\n")
                notes = []
                cleanup = cli._build_run_cleanup_fn(
                    [self.ledger.get_attempt(label)], repo_path=spec.repo_path, main_work_dir=spec.repo_path,
                    ledger=self.ledger, run=self.ledger.get_run(spec.run_id), research_policy=spec.research, notes=notes,
                )

                # Fewer artifact entries are acknowledged than the verified input paths.
                entries = [Mock(uri="fixture/first.md")][:entry_count]
                manifest = Mock(manifest_id=f"manifest-{label}", entries=entries)
                with patch.object(SharedMemory, "publish_artifact", return_value=manifest) as publish:
                    result = cleanup()

                publish.assert_called_once()
                self.assertFalse(result["ok"])
                self.assertEqual(result["errors"], notes)
                self.assertEqual(result["research_notes"], notes)
                self.assertEqual(len(notes), 1)
                self.assertIn("已保留工作树", notes[0])
                self.assertIn(f"Published {entry_count} artifact entry(ies) for 2 verified file(s)", notes[0])
                for note in files:
                    self.assertEqual(note.read_bytes(), b"research notes\n")
                self.assertIn(f"worktree {worktree}", self._git_in_workspace("worktree", "list", "--porcelain"))

    def test_local_herdr_worker_research_directive_is_file_scoped_and_respects_opt_out(self):
        executor, _ = self._research_run()
        spec = executor.spec
        research_dir = spec.research.root_dir
        allowed = f"{research_dir}/topic/report.md"
        task = WorkerTask("notes", "codex", spec.repo_path, paths=[allowed], run_id=spec.run_id,
                          task_id=spec.task_id, attempt_id="local-research")
        header = research.WORKER_RESEARCH_PERSISTENCE_HEADER

        for inject in (True, False):
            with self.subTest(inject=inject):
                policy = ResearchPolicy.from_dict({"rootDir": research_dir, "injectDirective": inject})
                local = HerdrFleetWorkerExecutor(replace(spec, research=policy), ledger=self.ledger)
                with (
                    patch.dict(os.environ, {"HC_TERMINAL_ID": "caller"}),
                    patch.object(tempfile, "tempdir", str(self.root)),
                    patch.object(cli.v1_driver, "hc_bin", return_value="hc"),
                    patch.object(cli.v1_driver, "run_cmd",
                                 return_value=subprocess.CompletedProcess([], 0, '{"address":"worker"}', "")),
                    patch.object(cli.v1_driver, "hc_get", return_value={"turn": 0}),
                    patch.object(cli.v1_driver, "_interactive_runner_command", return_value=["fixture-runner"]) as launch,
                    patch.object(cli.v1_driver, "settle_startup_trust_and_prompt"),
                    patch.object(cli.v1_driver, "place_worker_windows"),
                    patch.object(cli.v1_driver, "close_worker_window_and_terminal", return_value=True),
                ):
                    handle = local.spawn_worker(task)
                    combined_prompt = launch.call_args.args[1]
                    self.assertEqual(handle["tid"], "worker")
                    self.assertTrue(local.cleanup()["ok"])

                self.assertIn(f"Allowed paths: {allowed}", combined_prompt)
                self.assertEqual(combined_prompt.count(header), int(inject))
                if inject:
                    directive = combined_prompt.split(header, 1)[1]
                    self.assertIn(f"精确指定的研究文件路径：`{allowed}`", directive)
                    self.assertIn(f"严禁在 `{research_dir}/` 下的其它路径新建或修改文件", directive)
                    self.assertNotIn(f"{research_dir}/<YYYY-MM-DD>-<slug>/", directive)

    def test_prune_dry_run_apply_json_and_worker_forbidden(self):
        home = self.root / "prune-home"
        scratch = home / "runs" / "old-run" / "ui-verify"
        scratch.mkdir(parents=True)
        junk = scratch / "scratch.txt"
        junk.write_bytes(b"x" * 4096)
        probe = self.root / "hflow-ui-probe-keep"
        probe.mkdir()
        (probe / "keep.txt").write_text("keep", encoding="utf-8")
        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
            code, out, err = self.call("prune", "--no-tmp")
            self.assertEqual(code, EXIT_OK, err)
            self.assertIn("dry-run", out)
            self.assertIn("MB", out)
            self.assertIn(str(scratch.resolve()), out)
            self.assertTrue(junk.is_file())
            planned = self.invoke("prune", "--no-tmp")
            self.assertTrue(planned["dry_run"])
            self.assertEqual(planned["deleted_count"], 0)
            self.assertGreater(planned["reclaimed_bytes"], 0)
            self.assertTrue(any(
                item["kind"] == "ui_scratch" and Path(item["path"]) == scratch.resolve()
                for item in planned["items"]
            ))
            applied = self.invoke("prune", "--no-tmp", "--apply")
            self.assertFalse(applied["dry_run"])
            self.assertEqual(applied["summary"], "prune apply")
            self.assertGreaterEqual(applied["deleted_count"], 1)
            self.assertFalse(scratch.exists())
            self.assertTrue((probe / "keep.txt").is_file())
            report = cli.prune.PruneReport(
                True, True, [], 0, 0, [], [], "prune dry-run",
            )
            with patch.object(cli.prune, "run_prune", return_value=report) as run:
                self.invoke("prune", "--days", "3", "--max-mb", "12.5", "--tmp-hours", "6",
                            "--no-tmp", "--no-media", "--no-scratch")
            policy = run.call_args.args[0]
            self.assertEqual((policy.max_age_days, policy.max_total_mb, policy.tmp_max_age_hours), (3.0, 12.5, 6.0))
            self.assertFalse(policy.include_tmp or policy.include_media or policy.include_scratch)
            self.assertTrue(policy.dry_run)
            self.assertFalse(run.call_args.kwargs["apply"])
        self.assertEqual(self.call("prune", "--days", "-1")[0], EXIT_INVALID_INPUT)
        with patch.object(cli.prune, "run_prune") as run:
            code, out, err = self.call("prune", "--apply", worker=True)
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertEqual(code, 3)
        self.assertEqual(out, "")
        self.assertIn("HFLOW_WORKER=1", err)
        run.assert_not_called()
        self.assertTrue((probe / "keep.txt").is_file())

    def test_prune_finished_terminal_flags_and_report(self):
        items = [
            cli.prune.PruneItem("orphan_terminal", "t-orphan", 0, 0.0, "", run_id="run-old"),
            cli.prune.PruneItem(
                "finished_terminal", "t-done", 0, 0.0, "finished_hf_terminal", run_id="run-done",
            ),
            cli.prune.PruneItem("ui_scratch", "ui-scratch", 4096, 0.0, ""),
        ]
        stale = [{
            "delivery_id": "dlv-stale",
            "run_id": "run-1",
            "repo_path": "repo",
            "age_secs": 90,
            "updated_at": "2026-01-02T03:04:05Z",
        }]
        report = cli.prune.PruneReport(
            True, True, items, 4096, 0, ["run-live"], [], "prune dry-run",
            stale_deliveries=stale,
        )
        needles = (
            "PRUNE [dry-run]",
            "finished_terminal",
            "t-done",
            "finished_hf_terminal",
            "(run=run-done)",
            "orphan_terminal",
            "(run=run-old)",
            "stale judging deliveries:",
            "dlv-stale",
            "skipped active runs: run-live",
            "ui_scratch",
            "MB",
        )
        with patch.object(cli.prune, "run_prune", return_value=report) as run:
            code, out, err = self.call("prune")
            self.assertEqual(code, EXIT_OK, err)
            for needle in needles:
                self.assertIn(needle, out, out)
            policy = run.call_args.args[0]
            self.assertEqual(
                (
                    policy.include_finished_terminals,
                    policy.include_all_finished_terminals,
                    policy.include_terminals,
                    policy.dry_run,
                ),
                (True, False, True, True),
            )
            self.assertFalse(run.call_args.kwargs["apply"])

            planned = self.invoke("prune")
            self.assertTrue(any(
                item["kind"] == "finished_terminal" and item["path"] == "t-done"
                for item in planned["items"]
            ))
            self.assertTrue(any(
                row.get("delivery_id") == "dlv-stale" for row in planned["stale_deliveries"]
            ))
            policy = run.call_args.args[0]
            self.assertEqual(
                (policy.include_finished_terminals, policy.include_all_finished_terminals),
                (True, False),
            )

            code, _, err = self.call("prune", "--no-finished-terminals")
            self.assertEqual(code, EXIT_OK, err)
            policy = run.call_args.args[0]
            self.assertEqual(
                (
                    policy.include_finished_terminals,
                    policy.include_all_finished_terminals,
                    policy.include_terminals,
                ),
                (False, False, True),
            )

            code, _, err = self.call("prune", "--all-finished-terminals")
            self.assertEqual(code, EXIT_OK, err)
            policy = run.call_args.args[0]
            self.assertEqual(
                (policy.include_finished_terminals, policy.include_all_finished_terminals),
                (True, True),
            )

            code, _, err = self.call("prune", "--no-terminals")
            self.assertEqual(code, EXIT_OK, err)
            policy = run.call_args.args[0]
            self.assertEqual(
                (policy.include_terminals, policy.include_finished_terminals),
                (False, True),
            )

            code, _, err = self.call("prune", "--all-finished-terminals", "--apply")
            self.assertEqual(code, EXIT_OK, err)
            policy = run.call_args.args[0]
            self.assertFalse(policy.dry_run)
            self.assertTrue(policy.include_all_finished_terminals)
            self.assertTrue(run.call_args.kwargs["apply"])

        with patch.object(cli.prune, "run_prune") as blocked:
            for args in (
                ("prune", "--no-finished-terminals", "--all-finished-terminals"),
                ("prune", "--all-finished-terminals", "--no-finished-terminals"),
            ):
                code, _, err = self.call(*args)
                self.assertEqual(code, EXIT_INVALID_INPUT, err)
            blocked.assert_not_called()

    def test_nodes_and_sync_select_hosts_without_executing_an_external_cli(self):
        local = FleetNode("local", "local", is_local=True, online=True)
        nodes = [FleetNode("a", "a", online=True), FleetNode("b", "b", online=True)]
        bundle = self.root / "bundle"
        bundle.write_text("#!/usr/bin/env python3\nHFLOW_BUILD_MANIFEST = {}\n", encoding="utf-8")
        with patch.object(cli, "probe_fleet", side_effect=[[local, *nodes], nodes]) as probe, \
                patch.object(sys, "argv", [str(bundle)]), \
                patch.object(cli, "sync_hflow_to_nodes", return_value={"b": {"ok": True}}) as sync:
            self.assertEqual([node["id"] for node in self.invoke("nodes")["nodes"]], ["local", "a", "b"])
            self.invoke("sync-nodes", "--hosts", "b")
        self.assertEqual(probe.call_args.kwargs, {"include_local": False})
        sync.assert_called_once_with(str(bundle.resolve()), [nodes[1]])

        # sync_skip_patterns filters default sync-nodes targets without affecting explicit --hosts.
        gpu_nodes = [
            FleetNode("worker-1", "worker-1", online=True),
            FleetNode("gpu-a", "gpu-a", online=True),
            FleetNode("gpu-b", "gpu-b", online=True),
        ]
        with patch.object(cli, "probe_fleet", return_value=gpu_nodes), \
                patch.object(sys, "argv", [str(bundle)]), \
                patch.object(cli, "load_user_config", return_value={"sync_skip_patterns": ["gpu-*"]}), \
                patch.object(cli, "sync_hflow_to_nodes", return_value={"worker-1": {"ok": True}}) as filtered_sync:
            self.invoke("sync-nodes")
        filtered_sync.assert_called_once_with(str(bundle.resolve()), [gpu_nodes[0]])

    def test_cmd_run_enables_auto_adapt_resource_manager(self):
        with patch.object(cli, "FormationOrchestrator") as formation, \
                patch.object(cli, "ResourceManager") as rm_cls:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke("solo" if "solo" in SHORTCUT_MODES else "race", "测试自适应", "--host", "local")
        self.assertTrue(rm_cls.call_args.kwargs.get("auto_adapt"))

    def test_models_cli_show_refresh_list_pin_unpin_stats_and_doctor(self):
        hflow_home = self.root / "hflow-home"
        fake_cat = model_stack.CatalogSnapshot(
            clis={
                "cursor-agent": model_stack.CliCatalogEntry(
                    binary="cursor-agent",
                    version="2026.12.03",
                    ok=True,
                    models=[
                        model_stack.parse_model_attributes("cursor-agent", "claude-opus-5-6-high", "Claude Opus 5.6 High"),
                        model_stack.parse_model_attributes("cursor-agent", "claude-sonnet-5-6-high", "Claude Sonnet 5.6 High"),
                        model_stack.parse_model_attributes("cursor-agent", "grok-4.8-xhigh-fast", "Grok 4.8 XHigh Fast"),
                        model_stack.parse_model_attributes("cursor-agent", "grok-4.8-medium-fast", "Grok 4.8 Medium Fast"),
                        model_stack.parse_model_attributes("cursor-agent", "glm-5.3-high", "GLM 5.3 High"),
                    ],
                ),
                "omp": model_stack.CliCatalogEntry(
                    binary="omp",
                    version="18.13.2",
                    ok=True,
                    models=[
                        model_stack.parse_model_attributes("omp", "huggingface/zai-org/GLM-5.3", "GLM 5.3", provider="huggingface"),
                        model_stack.parse_model_attributes("omp", "xai/grok-4.8", "Grok 4.8", provider="xai"),
                    ],
                ),
            }
        )
        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}):
            # Default `hflow models --json` behaves like `show`
            shown_default = self.invoke("models")
            self.assertFalse(shown_default["catalog_present"])
            self.assertTrue(any(s["slot"] == "cursor-high" for s in shown_default["slots"]))

            # Refresh writes catalog and reports diffs
            with patch.object(model_stack, "discover_all_clis", return_value=fake_cat):
                refreshed = self.invoke("models", "refresh")
            self.assertTrue(refreshed["ok"])
            self.assertTrue(any(d["slot"] == "cursor-high" and d["new_model"] == "claude-opus-5-6-high" for d in refreshed["diffs"]))

            # `models list` filters cached catalog
            listed = self.invoke("models", "list", "--cli", "cursor-agent", "--family", "claude", "--filter", "5-6")
            self.assertEqual(listed["count"], 2)

            # `models pin` & `models unpin`
            pinned = self.invoke("models", "pin", "cursor-high", "claude-opus-5-6-high")
            self.assertEqual((pinned["slot"], pinned["model_id"]), ("cursor-high", "claude-opus-5-6-high"))
            high_slots = self.invoke("models", "show", "--tier", "high", "--verbose")
            ch = next(s for s in high_slots["slots"] if s["slot"] == "cursor-high")
            self.assertEqual((ch["source"], ch["pinned"]), ("pin", True))

            # Policy-banned cursor model rejected without --force
            code, _, err = self.call("models", "pin", "cursor-high", "auto")
            self.assertEqual(code, EXIT_INVALID_INPUT, err)

            unpinned = self.invoke("models", "unpin", "cursor-high")
            self.assertTrue(unpinned["was_pinned"])

            # `models stats` reads ledger telemetry
            self.ledger.record_runner_telemetry(
                runner_id="cursor-high", cli="cursor-agent", model_id="claude-opus-5-6-high",
                model_family="claude", ok=True, verify_passed=True, duration_secs=4.2,
            )
            stats = self.invoke("models", "stats", "--days", "7", "--by", "runner")
            self.assertIn("cursor-high", stats["stats"])
            self.assertEqual(stats["stats"]["cursor-high"]["total"], 1)

            # `models doctor --no-refresh`
            diag = self.invoke("models", "doctor", "--no-refresh")
            self.assertTrue(diag["catalog_present"])
            self.assertTrue(diag["heterogeneous_race_ready"])

    def test_models_cli_pin_and_unpin_restore_explicit_track_latest(self):
        hflow_home = self.root / "hflow-home"
        older = "claude-opus-5-5-high"
        latest = "claude-opus-5-6-high"
        catalog = model_stack.CatalogSnapshot(clis={
            "cursor-agent": model_stack.CliCatalogEntry(
                binary="cursor-agent", ok=True,
                models=[model_stack.parse_model_attributes("cursor-agent", mid) for mid in (older, latest)],
            ),
        })

        def show_cursor_high():
            shown = self.invoke("models", "show", "--cli", "cursor-agent", "--tier", "high")
            return next(slot for slot in shown["slots"] if slot["slot"] == "cursor-high")

        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}):
            model_stack.save_catalog(catalog)
            self.invoke("config", "set-slot", "cursor-high", "--mode", "track_latest", "--fallback", older)
            tracked = show_cursor_high()
            self.assertEqual((tracked["model_id"], tracked["policy"], tracked["source"]),
                             (latest, "track_latest", "catalog"))

            self.invoke("models", "pin", "cursor-high", older)
            pinned = show_cursor_high()
            self.assertEqual((pinned["model_id"], pinned["policy"], pinned["source"], pinned["pinned"]),
                             (older, "pin", "pin", True))
            saved = json.loads((hflow_home / "config.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["model_stack"]["slots"]["cursor-high"]["binding"]["policy"], "pin")

            self.assertTrue(self.invoke("models", "unpin", "cursor-high")["was_pinned"])
            restored = show_cursor_high()
            self.assertEqual((restored["model_id"], restored["policy"], restored["source"], restored["pinned"]),
                             (latest, "track_latest", "catalog", False))

    def test_models_cli_resolves_and_pins_grok_from_catalog_context(self):
        hflow_home = self.root / "hflow-home"
        models, default = model_stack.parse_grok_models(
            "Default model: grok-5\n"
            "grok-4.8 - Grok 4.8 (500K context)\n"
            "grok-5 - Grok 5 (1M context)\n"
            "grok-5-fast - Grok 5 Fast (1M context)\n"
        )
        catalog = model_stack.CatalogSnapshot(clis={
            "grok": model_stack.CliCatalogEntry(binary="grok", ok=True, models=models, default_model=default),
        })
        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}):
            model_stack.save_catalog(catalog)
            shown = self.invoke("models", "show", "--cli", "grok")["slots"][0]
            self.assertEqual((shown["model_id"], shown["source"]), ("grok-5", "catalog"))

            self.invoke("models", "pin", "grok", "grok-4.8")
            pinned = self.invoke("models", "show", "--cli", "grok")["slots"][0]
            self.assertEqual((pinned["model_id"], pinned["source"]), ("grok-4.8", "pin"))

    def test_models_cli_pin_rejects_provider_policy_conflict_without_writing(self):
        home = self.root / "hflow-home"
        home.mkdir()
        config_path = home / "config.json"
        slot = "omp-restricted"
        allowed = "allowed/glm-5"
        blocked = "blocked/glm-5"
        config_path.write_text(json.dumps({"model_stack": {"slots": {
            slot: {"cli": "omp", "allow_providers": ["allowed"], "policy": "track_latest"},
        }}}), encoding="utf-8")
        original = config_path.read_bytes()
        catalog = model_stack.CatalogSnapshot(clis={
            "omp": model_stack.CliCatalogEntry(binary="omp", ok=True, models=[
                model_stack.parse_model_attributes("omp", mid) for mid in (allowed, blocked)
            ]),
        })
        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
            model_stack.save_catalog(catalog)
            for flags in ((), ("--force",)):
                with self.subTest(flags=flags):
                    code, out, err = self.call("models", "pin", slot, blocked, *flags, "--json")
                    self.assertEqual(code, EXIT_INVALID_INPUT)
                    self.assertEqual(out, "")
                    self.assertIn(slot, err)
                    self.assertIn(blocked, err)
                    self.assertIn("provider", err.lower())
                    self.assertEqual(config_path.read_bytes(), original)

            pinned = self.invoke("models", "pin", slot, allowed)
            self.assertEqual(pinned["model_id"], allowed)

    def test_selftest_evolve_and_doctor_cli_wiring(self):
        hflow_home = self.root / "hflow-home-st"
        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}):
            # selftest L0 & all-offline
            l0 = self.invoke("selftest", "--tier", "l0")
            self.assertTrue(l0["ok"])
            self.assertEqual(l0["tier"], "l0")

            # selftest L2 returns EXIT_COMPAT_ERROR (5) on CLI flag drift
            drift_checks = [
                selftest.CheckResult("l2.cli.grok", "l2", "FAIL", 5, "grok flag drift", failure_domain="cli_compat"),
            ]
            with patch.object(selftest, "run_l2_probes", return_value=drift_checks):
                l2_fail = self.invoke("selftest", "--tier", "l2", "--no-record", status=EXIT_COMPAT_ERROR)
            self.assertFalse(l2_fail["ok"])

            # doctor --json delegates to selftest.run_l2_probes + reports live hf-* count
            ok_checks = [
                selftest.CheckResult("l2.core.hc", "l2", "PASS", 2, "hc ok", detail="live_hf_terminals=3"),
            ]
            with patch.object(selftest, "run_l2_probes", return_value=ok_checks):
                doc = self.invoke("doctor")
            self.assertTrue(doc["ok"])
            self.assertEqual(doc["live_hf_terminals"], 3)

            # evolve status / recommend / export-fixture / dismiss / apply
            inc = selftest.record_incident(
                self.ledger,
                text="Error: unknown option '--add-dir'",
                runner_id="grok",
                binary="grok",
            )
            assert inc is not None
            ev_status = self.invoke("evolve", "status")
            self.assertEqual(ev_status["open_count"], 1)
            ev_rec = self.invoke("evolve", "recommend")
            self.assertEqual(len(ev_rec["recommendations"]), 1)

            export_dir = self.root / "exported-fixtures"
            exported = self.invoke("evolve", "export-fixture", "--id", inc["incident_id"], "--out", str(export_dir))
            self.assertTrue(Path(exported["fixture_path"]).is_file())

            dismissed = self.invoke("evolve", "dismiss", "--id", inc["incident_id"])
            self.assertEqual(dismissed["status"], "ignored")

            # Unknown incident ID exits 2
            code, _, _ = self.call("evolve", "dismiss", "--id", "inc-missing")
            self.assertEqual(code, EXIT_INVALID_INPUT)

            with patch.object(selftest, "apply_local_evolution", return_value={
                "ok": True, "catalog_refreshed": True, "catalog_error": "",
                "resolved_incidents": 0, "remaining_open_incidents": 0,
                "cleared_runners": [], "l2_counts": {"PASS": 1, "WARN": 0, "FAIL": 0, "SKIP": 0},
            }):
                applied = self.invoke("evolve", "apply")
            self.assertTrue(applied["ok"])

            # Worker guard blocks models / selftest / evolve with exit 3
            for blocked_args in (
                ("models",), ("models", "show"), ("models", "refresh"),
                ("selftest", "--tier", "l0"), ("evolve", "status"), ("evolve", "apply"),
            ):
                with self.subTest(blocked_args=blocked_args):
                    code, out, err = self.call(*blocked_args, worker=True)
                    self.assertEqual(code, EXIT_FORBIDDEN)
                    self.assertEqual(out, "")
                    self.assertIn("HFLOW_WORKER=1", err)

    def test_delivery_flags_merge_into_run_spec(self):
        spec_file = self.json_file("delivery-spec.json", {
            "version": "3.0", "repoPath": str(self.workspace), "taskId": "opc", "project": "p",
            "description": "existing",
            "delivery": {"autonomy": "manual", "ship_steps": ["echo ship"], "min_confidence": 0.5},
        })
        with patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke("run", "--spec-file", spec_file, "--host", "local")
            untouched = formation.call_args.args[0]
            self.assertEqual(untouched.delivery.autonomy, "manual")
            self.assertEqual(untouched.delivery.target, "")
            self.assertEqual(untouched.delivery.ship_steps, ["echo ship"])
            self.assertEqual(untouched.delivery.min_confidence, 0.5)
            self.invoke(
                "race", "--spec-file", spec_file, "--delivery", "judge", "--delivery-target", "local_merge",
                "--host", "local",
            )
            spec = formation.call_args.args[0]
        self.assertEqual(spec.formation, "race")
        self.assertEqual(spec.delivery.autonomy, "judge")
        self.assertEqual(spec.delivery.target, "local_merge")
        self.assertEqual(spec.delivery.ship_steps, ["echo ship"])
        self.assertEqual(spec.delivery.min_confidence, 0.5)
        self.assertTrue({"autonomy", "target", "ship_steps", "min_confidence"} <= spec.delivery.explicit_fields())
        self.assertEqual(self.call("audit", "--delivery", "sometimes")[0], 2)
        self.assertEqual(self.call("pair", "协作", "--delivery-target", "prod")[0], 2)

    def test_deliver_run_status_output_and_worker_block(self):
        delivered = DeliveryResult(
            delivery_id="dlv-1", run_id="run-1", status="delivered", ok=True, summary="landed",
            pr_url="https://example.com/pull/1", rule_onboarding_hint="save with hflow rules init-delivery",
        )
        with patch.object(cli.delivery, "deliver_run", return_value=delivered) as run:
            data = self.invoke(
                "deliver", "--run", "run-1", "--repo", str(self.workspace), "--work-dir", str(self.workspace),
                "--branch", "topic", "--target", "main", "--autonomy", "judge", "--delivery-target", "open_pr",
                "--plan", "--approve", "--resume", "--delivery-id", "dlv-9", "--no-inbox",
            )
            spec = run.call_args.args[0]
            kwargs = run.call_args.kwargs
            code, out, err = self.call("deliver", "--run", "run-1")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("DELIVERY [delivered] landed", out)
        self.assertIn("https://example.com/pull/1", out)
        self.assertIn("hflow rules init-delivery", out)
        self.assertEqual((data["status"], data["ok"], data["pr_url"]), ("delivered", True, "https://example.com/pull/1"))
        self.assertEqual(self.ledger.get_run("run-1")["status"], "completed")
        self.assertEqual(spec.delivery.autonomy, "judge")
        self.assertEqual(spec.delivery.target, "open_pr")
        self.assertEqual(spec.delivery.target_branch, "main")
        self.assertIs(spec.delivery.notify_inbox, False)
        self.assertEqual(kwargs["repo_path"], str(self.workspace))
        self.assertEqual(kwargs["work_dir"], str(self.workspace))
        self.assertEqual(kwargs["work_branch"], "topic")
        self.assertEqual(kwargs["target_branch"], "main")
        self.assertTrue(kwargs["plan_only"])
        self.assertTrue(kwargs["approve"])
        self.assertEqual(kwargs["resume_delivery_id"], "dlv-9")

        needs = DeliveryResult(delivery_id="dlv-2", run_id="run-1", status="needs_human", ok=False, summary="ask")
        with patch.object(cli.delivery, "deliver_run", return_value=needs), \
                patch.object(cli.delivery, "format_escalation_report", return_value="ESCALATION REPORT") as report:
            code, out, err = self.call("deliver", "--run", "run-1")
        self.assertEqual(code, EXIT_FAILED, err)
        self.assertIn("ESCALATION REPORT", out)
        report.assert_called_once()
        self.assertEqual(self.ledger.get_run("run-1")["status"], "blocked")

        self.ledger.upsert_delivery(DeliveryResult(delivery_id="dlv-old", run_id="run-1", status="needs_human"))
        with patch.object(cli.delivery, "deliver_run", return_value=delivered) as resumed:
            self.invoke("deliver", "--run", "run-1", "--resume")
        self.assertEqual(resumed.call_args.kwargs["resume_delivery_id"], "dlv-old")

        with patch.object(cli.delivery, "deliver_run", return_value=delivered) as resumed_id:
            self.invoke("deliver", "--repo", str(self.workspace), "--resume", "dlv-explicit", "--approve")
        self.assertEqual(resumed_id.call_args.kwargs["resume_delivery_id"], "dlv-explicit")
        self.assertTrue(resumed_id.call_args.kwargs["approve"])
        self.assertIsNotNone(resumed_id.call_args.kwargs["ledger"])

        with patch.object(cli.delivery, "deliver_run") as blocked:
            code, out, err = self.call("deliver", "--run", "run-1", worker=True)
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertEqual(out, "")
        self.assertIn("HFLOW_WORKER=1", err)
        blocked.assert_not_called()

    def _ensure_ledger_datetime(self):
        # Wave 0 stub in src/hflow/ledger.py omitted `from datetime import datetime, timezone`
        # (fixed by sibling shard `ledger_delivery_tests`); no-op once merged.
        if not hasattr(ledger_mod, "datetime"):
            p1 = patch.object(ledger_mod, "datetime", datetime, create=True)
            p2 = patch.object(ledger_mod, "timezone", timezone, create=True)
            p1.start()
            p2.start()
            self.addCleanup(p1.stop)
            self.addCleanup(p2.stop)

    def _backdate_delivery(self, delivery_id: str, age_secs: int) -> str:
        ts = (datetime.now(timezone.utc) - timedelta(seconds=age_secs)).strftime("%Y-%m-%dT%H:%M:%SZ")
        rec = self.ledger.get_delivery(delivery_id)
        assert rec is not None
        rec["updated_at"] = ts
        encoded = json.dumps(rec, ensure_ascii=False, sort_keys=True)
        with self.ledger._write() as db:
            db.execute(
                "UPDATE deliveries SET data = ?, updated_at = ? WHERE delivery_id = ?",
                (encoded, ts, delivery_id),
            )
        return ts

    def test_deliver_judge_timeout_flag_and_validation(self):
        delivered = DeliveryResult(delivery_id="dlv-jt", run_id="run-1", status="planned", ok=True, summary="plan ok")
        with patch.object(cli.delivery, "deliver_run", return_value=delivered) as run:
            data = self.invoke("deliver", "--run", "run-1", "--judge-timeout", "240", "--plan")
            spec = run.call_args.args[0]
            kwargs = run.call_args.kwargs
        self.assertEqual(data["status"], "planned")
        self.assertEqual(spec.delivery.judge_timeout_secs, 240)
        self.assertIn("judge_timeout_secs", spec.delivery.explicit_fields())
        self.assertTrue(kwargs["plan_only"])

        with patch.object(cli.delivery, "deliver_run", return_value=delivered) as run_bounds:
            self.invoke("deliver", "--run", "run-1", "--judge-timeout", "30", "--plan")
            self.assertEqual(run_bounds.call_args.args[0].delivery.judge_timeout_secs, 30)
            self.invoke("deliver", "--run", "run-1", "--judge-timeout", "1800", "--plan")
            self.assertEqual(run_bounds.call_args.args[0].delivery.judge_timeout_secs, 1800)
            self.invoke("deliver", "--run", "run-1", "--plan")
            self.assertIsNone(run_bounds.call_args.args[0].delivery.judge_timeout_secs)

        with patch.object(cli.delivery, "deliver_run") as skipped:
            for bad in ("5", "29", "1801", "-10"):
                with self.subTest(bad=bad):
                    code, _, err = self.call("deliver", "--judge-timeout", bad, "--plan")
                    self.assertEqual(code, EXIT_INVALID_INPUT)
                    self.assertIn("--judge-timeout", err)
            skipped.assert_not_called()

    def test_deliver_list_reaps_stale_judging_and_filters(self):
        self._ensure_ledger_datetime()
        self.rules_home()
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-stale", run_id="run-1", status="judging", target="pr_auto_merge", summary="very old",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-mid", run_id="run-1", status="judging", target="pr_auto_merge", summary="medium old",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-fresh", run_id="run-1", status="judging", target="open_pr", summary="active",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-human", run_id="run-2", status="needs_human", target="open_pr", summary="ask user",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-done", run_id="run-1", status="delivered", ok=True, target="pr_auto_merge", summary="landed",
        ))
        self._backdate_delivery("dlv-stale", 2000)
        self._backdate_delivery("dlv-mid", 1200)

        # judge_timeout=600 -> stale judging threshold max(900, 3 * 600) = 1800s.
        self.invoke("config", "set-delivery", "--judge-timeout", "600")
        first = self.invoke("deliver", "--list")
        self.assertEqual([item["delivery_id"] for item in first["reaped_judging"]], ["dlv-stale"])
        by_id = {item["delivery_id"]: item for item in first["deliveries"]}
        self.assertEqual(by_id["dlv-stale"]["status"], "failed")
        self.assertEqual(by_id["dlv-mid"]["status"], "judging")
        self.assertEqual(by_id["dlv-fresh"]["status"], "judging")

        # Default judge_timeout=300 -> threshold max(900, 3 * 300) = 900s reaps dlv-mid (1200s).
        self.invoke("config", "set-delivery", "--reset")
        second = self.invoke("deliver", "--list")
        self.assertEqual([item["delivery_id"] for item in second["reaped_judging"]], ["dlv-mid"])
        self.assertEqual(self.ledger.get_delivery("dlv-mid")["status"], "failed")
        self.assertEqual(self.ledger.get_delivery("dlv-fresh")["status"], "judging")

        # Filter by comma-separated --status and by --run.
        filtered_status = self.invoke("deliver", "--list", "--status", "needs_human,failed")
        self.assertEqual(
            {item["delivery_id"] for item in filtered_status["deliveries"]},
            {"dlv-human", "dlv-stale", "dlv-mid"},
        )
        filtered_run = self.invoke("deliver", "--list", "--run", "run-2")
        self.assertEqual([item["delivery_id"] for item in filtered_run["deliveries"]], ["dlv-human"])

        # Human-readable tabular text output.
        code, out, err = self.call("deliver", "--list")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("DELIVERY_ID", out)
        self.assertIn("dlv-human", out)
        self.assertIn("dlv-done", out)
        code, empty_out, err = self.call("deliver", "--list", "--run", "run-nonexistent")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("(no deliveries)", empty_out)

    def test_deliver_dismiss_single(self):
        self._ensure_ledger_datetime()
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-open", run_id="run-1", status="needs_human", summary="blocked on review",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-text", run_id="run-1", status="pending", summary="queued",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-done", run_id="run-1", status="delivered", ok=True, summary="shipped",
        ))

        dismissed = self.invoke("deliver", "--dismiss", "dlv-open", "--reason", "superseded by PR #9")
        self.assertEqual(dismissed["delivery_id"], "dlv-open")
        self.assertEqual(dismissed["status"], "cancelled")
        self.assertFalse(dismissed["ok"])
        self.assertIn("superseded by PR #9", dismissed["summary"])
        stored = self.ledger.get_delivery("dlv-open")
        self.assertEqual(stored["status"], "cancelled")
        self.assertEqual(stored["step_logs"][-1]["step"], "dismissed")

        code, out, err = self.call("deliver", "--dismiss", "dlv-text", "--reason", "manual cleanup")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("DELIVERY [cancelled] dlv-text", out)
        self.assertEqual(self.ledger.get_delivery("dlv-text")["status"], "cancelled")

        # Missing ID, empty/blank ID, and already delivered all return EXIT_INVALID_INPUT.
        with patch.object(cli.delivery, "deliver_run") as never_run:
            self.assertEqual(self.call("deliver", "--dismiss", "dlv-missing")[0], EXIT_INVALID_INPUT)
            self.assertEqual(self.call("deliver", "--dismiss", "")[0], EXIT_INVALID_INPUT)
            self.assertEqual(self.call("deliver", "--dismiss", "   ")[0], EXIT_INVALID_INPUT)
            code, _, err = self.call("deliver", "--dismiss", "dlv-done", "--reason", "should fail")
            self.assertEqual(code, EXIT_INVALID_INPUT)
            self.assertIn("already delivered", err)
            never_run.assert_not_called()
        self.assertEqual(self.ledger.get_delivery("dlv-done")["status"], "delivered")

    def test_deliver_dismiss_stale_plan_execute_and_guards(self):
        self._ensure_ledger_datetime()
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-old-human", run_id="run-1", status="needs_human", summary="old ask",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-old-judging", run_id="run-1", status="judging", summary="old judge",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-new-human", run_id="run-1", status="needs_human", summary="recent ask",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-old-failed", run_id="run-1", status="failed", summary="old failure",
        ))
        self.ledger.upsert_delivery(DeliveryResult(
            delivery_id="dlv-old-done", run_id="run-1", status="delivered", ok=True, summary="shipped",
        ))
        for dlv_id in ("dlv-old-human", "dlv-old-judging", "dlv-old-failed", "dlv-old-done"):
            self._backdate_delivery(dlv_id, 7200)

        # --dismiss-stale --plan previews without modifying ledger.
        preview = self.invoke("deliver", "--dismiss-stale", "--plan")
        self.assertTrue(preview["plan_only"])
        self.assertEqual(preview["count"], 3)
        self.assertEqual(
            {item["delivery_id"] for item in preview["deliveries"]},
            {"dlv-old-human", "dlv-old-judging", "dlv-new-human"},
        )
        self.assertEqual(self.ledger.get_delivery("dlv-old-human")["status"], "needs_human")
        code, plan_out, err = self.call("deliver", "--dismiss-stale", "--plan")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("[DRY-RUN]", plan_out)

        # --dismiss-stale --older-than-hours 1 --reason ... dismisses only records older than 1h.
        applied = self.invoke("deliver", "--dismiss-stale", "--older-than-hours", "1", "--reason", "stale sweep")
        self.assertFalse(applied["plan_only"])
        self.assertEqual(applied["count"], 2)
        self.assertEqual(
            {item["delivery_id"] for item in applied["deliveries"]},
            {"dlv-old-human", "dlv-old-judging"},
        )
        self.assertEqual(self.ledger.get_delivery("dlv-old-human")["status"], "cancelled")
        self.assertIn("stale sweep", self.ledger.get_delivery("dlv-old-human")["summary"])
        self.assertEqual(self.ledger.get_delivery("dlv-old-judging")["status"], "cancelled")
        self.assertEqual(self.ledger.get_delivery("dlv-new-human")["status"], "needs_human")
        self.assertEqual(self.ledger.get_delivery("dlv-old-failed")["status"], "failed")
        self.assertEqual(self.ledger.get_delivery("dlv-old-done")["status"], "delivered")

        # Custom --status CSV with --dismiss-stale.
        failed_sweep = self.invoke("deliver", "--dismiss-stale", "--status", "failed", "--reason", "clear failed")
        self.assertEqual(failed_sweep["count"], 1)
        self.assertEqual(self.ledger.get_delivery("dlv-old-failed")["status"], "cancelled")

        # Invalid --older-than-hours and conflicting modes return EXIT_INVALID_INPUT.
        self.assertEqual(self.call("deliver", "--dismiss-stale", "--older-than-hours", "-1")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("deliver", "--list", "--dismiss-stale")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("deliver", "--list", "--dismiss", "dlv-new-human")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("deliver", "--dismiss", "dlv-new-human", "--dismiss-stale")[0], EXIT_INVALID_INPUT)

        # Worker airlock blocks management modes too.
        for blocked in (
            ("deliver", "--list"),
            ("deliver", "--dismiss", "dlv-new-human"),
            ("deliver", "--dismiss-stale", "--plan"),
        ):
            with self.subTest(blocked=blocked):
                self.assertEqual(self.call(*blocked, worker=True)[0], EXIT_FORBIDDEN)

    def test_config_set_delivery_show_and_reset(self):
        home = self.rules_home()
        state = self.invoke(
            "config", "set-delivery", "--autonomy", "judge", "--default-target", "open_pr",
            "--judge-slot", "high", "--min-confidence", "0.5", "--max-fix-rounds", "3",
            "--ci-timeout", "120", "--no-dual-high-risk", "--no-inbox", "--notify-delivered",
        )["state"]["delivery"]
        self.assertEqual(state["autonomy"], "judge")
        self.assertEqual(state["default_target"], "open_pr")
        self.assertEqual(state["judge_slot"], "high")
        self.assertEqual(state["min_confidence"], 0.5)
        self.assertEqual((state["max_fix_rounds"], state["ci_timeout_secs"]), (3, 120))
        self.assertFalse(state["dual_for_high_risk"])
        self.assertFalse(state["notify_inbox"])
        self.assertTrue(state["notify_on_delivered"])
        saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["delivery"]["autonomy"], "judge")
        code, out, err = self.call("config", "show")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn(
            "[Delivery] autonomy=judge default_target=open_pr judge_slot=high "
            "dual_high_risk=False min_confidence=0.5 inbox=False",
            out,
        )
        self.invoke("config", "set-delivery", "--max-fix-rounds", "4")
        shown = self.invoke("config", "show")["delivery"]
        self.assertEqual((shown["autonomy"], shown["max_fix_rounds"]), ("judge", 4))
        self.assertEqual(self.call("config", "set-delivery", "--reset", "--autonomy", "manual")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-delivery")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-delivery", "--autonomy", "auto")[0], 2)
        self.assertEqual(self.call("config", "set-delivery", "--min-confidence", "2")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-delivery", "--ci-timeout", "10")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-delivery", "--judge-timeout", "10")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-delivery", "--judge-timeout", "1801")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-delivery", "--max-fix-rounds", "11")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-delivery", "--judge-slot", "not-a-slot")[0], EXIT_INVALID_INPUT)
        jt_state = self.invoke("config", "set-delivery", "--judge-timeout", "360")["state"]["delivery"]
        self.assertEqual(jt_state["judge_timeout_secs"], 360)
        saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["delivery"]["judge_timeout_secs"], 360)
        code, jt_out, err = self.call("config", "show")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("judge_timeout=360s", jt_out)
        self.invoke("config", "set-delivery", "--reset")
        saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
        self.assertNotIn("delivery", saved)
        code, out, err = self.call("config", "show")
        self.assertIn(
            "[Delivery] autonomy=manual default_target=pr_auto_merge judge_slot=high "
            "dual_high_risk=True min_confidence=0.8 inbox=True",
            out,
        )
        self.assertIn("judge_timeout=300s", out)

    def test_rules_init_delivery(self):
        home = self.rules_home()
        created = self.invoke(
            "rules", "init-delivery", "--repo", str(self.workspace), "--target", "push_branch",
            "--autonomy", "strict", "--branch", "release", "--ship-mode", "shell",
            "--ship-cmd", "echo ship", "--ship-instructions", "land it",
            "--post-verify", "echo ok", "--rollback-cmd", "echo back", "--title", "Repo delivery",
        )
        self.assertEqual(created["pack_id"], "repo")
        self.assertFalse(created["updated"])
        self.assertEqual(created["delivery"]["target"], "push_branch")
        self.assertEqual(created["delivery"]["autonomy"], "strict")
        self.assertEqual(created["delivery"]["target_branch"], "release")
        self.assertEqual(created["delivery"]["ship_steps"], ["echo ship"])
        rule_path = home / "rules" / "repo" / "rule.json"
        saved = json.loads(rule_path.read_text(encoding="utf-8"))
        saved["constraints"] = ["keep api"]
        rule_path.write_text(json.dumps(saved), encoding="utf-8")
        updated = self.invoke(
            "rules", "init-delivery", "repo", "--target", "open_pr", "--autonomy", "strict",
            "--ship-cmd", "echo again",
        )
        self.assertTrue(updated["updated"])
        self.assertEqual(updated["delivery"]["target"], "open_pr")
        again = json.loads(rule_path.read_text(encoding="utf-8"))
        self.assertEqual(again["constraints"], ["keep api"])
        self.assertEqual(again["delivery"]["ship_steps"], ["echo again"])
        named = self.invoke("rules", "init-delivery", "sample-pack", "--target", "local_commit")
        self.assertEqual((named["pack_id"], named["delivery"]["autonomy"], named["delivery"]["target"]),
                         ("sample-pack", "judge", "local_commit"))
        code, _, err = self.call("rules", "init-delivery")
        self.assertEqual(code, EXIT_INVALID_INPUT, err)
        self.assertIn("pack_id", err)
        self.assertEqual(self.call("rules", "init-delivery", "sample-pack", "--target", "nope")[0], 2)

    def test_executors_list_show_json_and_worker_block(self):
        home = self.root / "hflow-executors-home"
        home.mkdir()
        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
            listed = self.invoke("executors", "list")
            self.assertTrue(listed["ok"])
            self.assertGreaterEqual(listed["count"], 6)
            rows = {item["cli"]: item for item in listed["executors"]}
            self.assertIn("codex", rows)
            self.assertEqual(rows["codex"]["source"], "builtin")
            self.assertTrue(rows["codex"]["bin"])
            self.assertTrue(rows["codex"]["default_family"])
            self.assertTrue(rows["codex"]["quota_bucket"])
            self.assertIn("supports_readonly", rows["codex"])
            self.assertIn("supports_add_dir", rows["codex"])
            self.assertIn("-c", rows["codex"]["deprecated_flags"])
            self.assertIn("--add-dir", rows["grok"]["runtime_reject_flags"])
            shown = self.invoke("executors", "show", "codex")
            self.assertEqual(shown["cli"], "codex")
            self.assertEqual(shown["source"], "builtin")
            self.assertIn("capability_probes", shown)
            self.assertIn("argv", shown)
            self.invoke("executors", "show", "missing-cli", status=EXIT_INVALID_INPUT)
            for blocked in (("executors",), ("executors", "list"), ("executors", "show", "codex")):
                with self.subTest(blocked=blocked):
                    code, out, err = self.call(*blocked, worker=True)
                    self.assertEqual(code, EXIT_FORBIDDEN)
                    self.assertEqual(out, "")
                    self.assertIn("HFLOW_WORKER=1", err)

    def test_models_diff_doctor_refresh_include_drifts(self):
        hflow_home = self.root / "hflow-diff-home"
        fake_cat = model_stack.CatalogSnapshot(
            clis={
                "cursor-agent": model_stack.CliCatalogEntry(
                    binary="cursor-agent", version="2026.12.03", ok=True,
                    models=[
                        model_stack.parse_model_attributes("cursor-agent", "claude-opus-5-6-high", "Claude Opus 5.6 High"),
                        model_stack.parse_model_attributes("cursor-agent", "claude-sonnet-5-6-high", "Claude Sonnet 5.6 High"),
                    ],
                ),
            }
        )
        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}):
            diff = self.invoke("models", "diff")
            self.assertTrue(diff["ok"])
            self.assertIsInstance(diff["drifts"], list)
            self.assertEqual(diff["count"], len(diff["drifts"]))
            self.assertTrue(diff["hints"])
            filtered = self.invoke("models", "diff", "--cli", "cursor-agent")
            self.assertEqual(filtered["cli"], "cursor-agent")
            self.assertTrue(all(item.get("cli") in ("", "cursor-agent") for item in filtered["drifts"]))
            with patch.object(model_stack, "discover_all_clis", return_value=fake_cat):
                refreshed = self.invoke("models", "refresh")
                code, refresh_out, err = self.call("models", "refresh")
            self.assertTrue(refreshed["ok"])
            self.assertIn("drifts", refreshed)
            self.assertIsInstance(refreshed["drifts"], list)
            self.assertEqual(code, EXIT_OK, err)
            self.assertIn("[Drifts]", refresh_out)
            diag = self.invoke("models", "doctor", "--no-refresh")
            self.assertIn("drifts", diag)
            self.assertIsInstance(diag["drifts"], list)
            code, doctor_out, err = self.call("models", "doctor", "--no-refresh")
            self.assertEqual(code, EXIT_OK, err)
            self.assertIn("[Drifts]", doctor_out)
            code, out, err = self.call("models", "diff")
            self.assertEqual(code, EXIT_OK, err)
            self.assertIn("[Drifts]", out)
            self.assertIn("不会自动修改 pin", out)

    def test_models_show_and_diff_auto_refresh_stale_source_mtimes(self):
        home = self.root / "hflow-stale-refresh"
        isolated = self.root / "isolated-home"
        codex_home = isolated / "codex"
        codex_home.mkdir(parents=True)
        config = codex_home / "config.toml"
        config.write_text('model = "old"\n', encoding="utf-8")
        catalog = model_stack.CatalogSnapshot(
            ttl_secs=21600,
            clis={
                "codex": model_stack.CliCatalogEntry(
                    binary="codex",
                    ok=True,
                    default_model="old-model",
                    models=[model_stack.parse_model_attributes("codex", "old-model")],
                    source_mtimes={str(config): config.stat().st_mtime_ns},
                ),
            },
        )
        refreshed = model_stack.CatalogSnapshot(
            updated_at="2026-12-18T03:04:05Z",
            clis={
                "codex": model_stack.CliCatalogEntry(
                    binary="codex",
                    ok=True,
                    default_model="new-model",
                    models=[model_stack.parse_model_attributes("codex", "new-model", is_default=True)],
                    source_mtimes={str(config): config.stat().st_mtime_ns},
                ),
            },
        )
        env = {
            "HFLOW_HOME": str(home),
            "HOME": str(isolated),
            "CODEX_HOME": str(codex_home),
            "OMP_HOME": str(isolated / "omp"),
        }
        with patch.dict(os.environ, env):
            model_stack.save_catalog(catalog)
            stamp = catalog.updated_at
            with patch.object(model_stack, "refresh_catalog", return_value=refreshed) as refresh:
                fresh = self.invoke("models", "show", "--cli", "codex")
            refresh.assert_not_called()
            self.assertTrue(fresh["stale_auto_refresh"])
            self.assertEqual(fresh["stale_clis"], [])
            self.assertEqual(fresh["catalog_updated_at"], stamp)

            with patch.object(model_stack, "refresh_catalog", return_value=refreshed) as refresh:
                forced = self.invoke("models", "show", "--cli", "codex", "--refresh")
            self.assertTrue(refresh.called)
            self.assertFalse(forced["stale_auto_refresh"])
            self.assertEqual(forced["stale_clis"], [])

            config.write_text('model = "new"\n', encoding="utf-8")
            os.utime(config, ns=(time.time_ns(), time.time_ns()))
            with patch.object(model_stack, "refresh_catalog", return_value=refreshed) as refresh:
                shown = self.invoke("models", "show", "--cli", "codex")
                code, out, err = self.call("models", "show", "--cli", "codex")
            self.assertEqual(code, EXIT_OK, err)
            self.assertTrue(refresh.called)
            self.assertTrue(all(call.kwargs.get("clis") == ["codex"] for call in refresh.call_args_list))
            self.assertEqual(shown["stale_clis"], ["codex"])
            self.assertTrue(shown["stale_auto_refresh"])
            self.assertEqual(shown["catalog_updated_at"], "2026-12-18T03:04:05Z")
            self.assertIn("Stale catalog entries: codex (auto-refresh attempted)", out)

            with patch.object(model_stack, "refresh_catalog", side_effect=RuntimeError("refresh failed")):
                kept = self.invoke("models", "show", "--cli", "codex")
            self.assertEqual(kept["stale_clis"], ["codex"])
            self.assertEqual(kept["catalog_updated_at"], stamp)

            with patch.object(model_stack, "refresh_catalog", return_value=refreshed) as refresh:
                diff = self.invoke("models", "diff", "--cli", "codex")
                code, diff_out, err = self.call("models", "diff", "--cli", "codex")
            self.assertEqual(code, EXIT_OK, err)
            self.assertTrue(refresh.called)
            self.assertTrue(all(call.kwargs.get("clis") == ["codex"] for call in refresh.call_args_list))
            self.assertTrue(diff["stale_auto_refresh"])
            self.assertEqual(diff["stale_clis"], ["codex"])
            self.assertIn("Stale catalog entries: codex (auto-refresh attempted)", diff_out)
            self.assertIn("不会自动修改 pin", diff_out)

    def test_executors_events_text_shows_adapt_fields(self):
        home = self.root / "hflow-adapt-events"
        adapt = home / "adapt"
        adapt.mkdir(parents=True)
        (adapt / "events.jsonl").write_text(
            json.dumps({
                "cli": "codex",
                "slot": "codex",
                "kind": "model_added",
                "signal_kind": "model_added",
                "model_id": "gpt-test",
                "status": "candidate",
                "created_at": "2026-12-18T00:00:00Z",
                "reason": "catalog changed",
                "flags": ["--model"],
            }) + "\n"
            + json.dumps({
                "cli": "omp",
                "signal_kind": "flag_deprecation",
                "detail": "removed --add-dir",
            }) + "\n",
            encoding="utf-8",
        )
        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
            payload = self.invoke("executors", "events")
            code, out, err = self.call("executors", "events")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(payload["count"], 2)
        self.assertIn("2026-12-18T00:00:00Z model_added cli=codex slot=codex model=gpt-test status=candidate catalog changed flags=--model", out)
        self.assertIn("flag_deprecation cli=omp removed --add-dir", out)

    def test_selftest_model_flag_forwards_smoke_model(self):
        hflow_home = self.root / "hflow-selftest-model"
        ok_checks = [selftest.CheckResult("l2.core.hc", "l2", "PASS", 2, "hc ok")]
        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}), \
                patch.object(selftest, "run_l2_probes", return_value=ok_checks) as probes:
            report = self.invoke("selftest", "--tier", "l2", "--model", "fixture-smoke-model", "--no-record")
        self.assertTrue(report["ok"])
        self.assertEqual(probes.call_args.kwargs.get("smoke_model"), "fixture-smoke-model")

    def test_config_set_slot_include_patterns(self):
        home = self.rules_home()
        self.invoke("config", "set-executor", "mycli", "--bin", "mycli-bin", "--enable")
        self.invoke("config", "add-model", "mycli", "my-model")
        state = self.invoke(
            "config", "set-slot", "my-slot", "--cli", "mycli", "--tier", "mid",
            "--mode", "adaptive", "--include-pattern", "my-*", "--include-pattern", "alt-*",
        )["state"]
        slot = next(item for item in state["slots"] if item["slot"] == "my-slot")
        self.assertEqual(slot["include_patterns"], ["my-*", "alt-*"])
        saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["model_stack"]["slots"]["my-slot"]["include_patterns"], ["my-*", "alt-*"])
        cleared = self.invoke("config", "set-slot", "my-slot", "--clear-include-patterns")["state"]
        slot = next(item for item in cleared["slots"] if item["slot"] == "my-slot")
        self.assertEqual(slot["include_patterns"], [])
        self.invoke(
            "config", "set-slot", "my-slot", "--include-pattern", "my-*", "--clear-include-patterns",
            status=EXIT_INVALID_INPUT,
        )

    def test_executors_probe_and_events_json(self):
        home = self.root / "hflow-executors-phase2"
        home.mkdir()
        adapt = home / "adapt"
        adapt.mkdir()
        (adapt / "events.jsonl").write_text(
            json.dumps({"cli": "codex", "kind": "flag_drift", "reason": "help changed"}) + "\n"
            + json.dumps({"cli": "omp", "kind": "model_drift", "reason": "catalog changed"}) + "\n",
            encoding="utf-8",
        )
        probe_result = ShadowProbeResult(
            ok=True, cli="codex", model_id="gpt-test", sandbox_mode="shadow",
            probe_root=str(home / "sandbox" / "probe"), returncode=0,
            assistant_text="", host_untouched=True, sandbox_exec_used=False, reason="",
        )
        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}), \
                patch.object(cli.shutil, "which", return_value="/usr/bin/codex"), \
                patch.object(cli.shadow_sandbox, "run_shadow_probe", return_value=probe_result) as shadow:
            probed = self.invoke("executors", "probe", "codex", "--model", "gpt-test")
            self.assertTrue(probed["ok"])
            self.assertEqual(probed["cli"], "codex")
            self.assertEqual(probed["sandbox_mode"], "shadow")
            self.assertEqual(probed["model_id"], "gpt-test")
            shadow.assert_called_once()
            self.assertEqual(shadow.call_args.args[0], "codex")
            self.assertEqual(shadow.call_args.kwargs.get("model_id"), "gpt-test")

            events = self.invoke("executors", "events", "--cli", "codex", "--limit", "10")
            self.assertTrue(events["ok"])
            self.assertEqual(events["cli"], "codex")
            self.assertEqual(events["limit"], 10)
            self.assertEqual(events["count"], 1)
            self.assertEqual(events["events"][0]["kind"], "flag_drift")

            all_events = self.invoke("executors", "events")
            self.assertEqual(all_events["count"], 2)

        host_proc = subprocess.CompletedProcess(["codex", "--help"], 0, stdout="help", stderr="")
        with patch.dict(os.environ, {"HFLOW_HOME": str(home), "HOME": str(self.root)}), \
                patch.object(cli.shutil, "which", return_value="/usr/bin/codex"), \
                patch.object(cli.subprocess, "run", return_value=host_proc) as run_cmd:
            hosted = self.invoke("executors", "probe", "codex", "--sandbox", "host")
        self.assertTrue(hosted["ok"])
        self.assertTrue(hosted["host_untouched"])
        self.assertEqual(hosted["sandbox_mode"], "host")
        self.assertEqual(run_cmd.call_args.kwargs.get("stdin"), subprocess.DEVNULL)

        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}), \
                patch.object(cli.shutil, "which", return_value=None):
            missing = self.invoke("executors", "probe", "codex", status=EXIT_FAILED)
        self.assertFalse(missing["ok"])
        self.assertEqual(missing["reason"], "binary_missing")
        self.assertEqual(missing["sandbox_mode"], "shadow")

        for blocked in (
            ("executors", "probe", "codex"),
            ("executors", "events"),
        ):
            with self.subTest(blocked=blocked):
                code, out, err = self.call(*blocked, worker=True)
                self.assertEqual(code, EXIT_FORBIDDEN)
                self.assertEqual(out, "")
                self.assertIn("HFLOW_WORKER=1", err)

    def test_executors_host_probe_fails_when_any_protected_cli_home_changes(self):
        home = self.root / "host"
        home.mkdir()
        files = [home / ".claude.json"]
        for marker in (".codex", ".grok", ".cursor", ".claude", ".gemini", ".omp"):
            directory = home / marker
            directory.mkdir()
            files.append(directory / "settings.json")
        for path in files:
            path.write_text("{}", encoding="utf-8")

        for path in files:
            with self.subTest(path=path.relative_to(home)):
                def mutate(argv, **kwargs):
                    self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
                    self.assertEqual(kwargs["env"]["DISABLE_UPDATES"], "1")
                    self.assertEqual(kwargs["env"]["NO_UPDATE_NOTIFIER"], "1")
                    path.write_text('{"changed":true}', encoding="utf-8")
                    return subprocess.CompletedProcess(argv, 0, stdout="help", stderr="")

                with patch.dict(os.environ, {"HOME": str(home), "HFLOW_HOME": str(self.root),
                                             "DISABLE_UPDATES": "0"}), \
                        patch.object(cli.shutil, "which", return_value="/usr/bin/claude"), \
                        patch.object(cli.subprocess, "run", side_effect=mutate):
                    result = self.invoke("executors", "probe", "claude", "--sandbox", "host", status=EXIT_FAILED)
                self.assertFalse(result["ok"])
                self.assertFalse(result["host_untouched"])
                self.assertEqual(result["returncode"], 0)
                self.assertEqual(result["reason"], "host_cli_home_mutated")

    def test_executors_host_probe_checks_host_after_timeout(self):
        directory = self.root / ".omp"
        directory.mkdir()

        def timeout(argv, **kwargs):
            (directory / "write-on-timeout").touch()
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])

        with patch.dict(os.environ, {"HOME": str(self.root), "HFLOW_HOME": str(self.root)}), \
                patch.object(cli.shutil, "which", return_value="/usr/bin/codex"), \
                patch.object(cli.subprocess, "run", side_effect=timeout):
            result = self.invoke("executors", "probe", "codex", "--sandbox", "host", status=EXIT_FAILED)
        self.assertFalse(result["ok"])
        self.assertFalse(result["host_untouched"])
        self.assertIsNone(result["returncode"])
        self.assertEqual(result["reason"], "host_cli_home_mutated")

    def test_executors_host_probe_fails_when_host_snapshot_is_truncated(self):
        truncated = {"scope": "all", "homes": {}, "extra": {}, "truncated": True}
        proc = subprocess.CompletedProcess(["codex", "--help"], 0, stdout="help", stderr="")
        with patch.dict(os.environ, {"HFLOW_HOME": str(self.root)}), \
                patch.object(cli.shutil, "which", return_value="/usr/bin/codex"), \
                patch.object(cli.subprocess, "run", return_value=proc), \
                patch.object(cli.shadow_sandbox, "snapshot_all_host_cli_homes_meta",
                             return_value=truncated) as snapshot:
            result = self.invoke("executors", "probe", "codex", "--sandbox", "host", status=EXIT_FAILED)
        self.assertEqual(snapshot.call_count, 2)
        self.assertFalse(result["ok"])
        self.assertFalse(result["host_untouched"])
        self.assertEqual(result["returncode"], 0)
        self.assertEqual(result["reason"], "host_cli_home_truncated")

    def test_selftest_sandbox_flag_forwards_to_l2(self):
        hflow_home = self.root / "hflow-selftest-sandbox"
        ok_checks = [selftest.CheckResult("l2.core.hc", "l2", "PASS", 2, "hc ok")]
        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}), \
                patch.object(selftest, "run_l2_probes", return_value=ok_checks) as probes:
            defaulted = self.invoke("selftest", "--tier", "l2", "--no-record")
            self.assertTrue(defaulted["ok"])
            self.assertEqual(probes.call_args.kwargs.get("sandbox_mode"), "shadow")
            hosted = self.invoke("selftest", "--tier", "l2", "--sandbox", "host", "--no-record")
            self.assertTrue(hosted["ok"])
            self.assertEqual(probes.call_args.kwargs.get("sandbox_mode"), "host")
            shadowed = self.invoke("selftest", "--tier", "l2", "--sandbox", "shadow", "--no-record")
            self.assertTrue(shadowed["ok"])
            self.assertEqual(probes.call_args.kwargs.get("sandbox_mode"), "shadow")

    def test_models_stats_slot_model_and_show_policies(self):
        hflow_home = self.root / "hflow-slot-model-home"
        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}):
            self.ledger.record_runner_telemetry(
                runner_id="cursor-high", cli="cursor-agent", model_id="claude-opus-5-6-high",
                model_family="claude", ok=True, verify_passed=True, duration_secs=3.1,
            )
            self.ledger.record_runner_telemetry(
                runner_id="omp", cli="omp", model_id="huggingface/zai-org/GLM-5.3",
                model_family="glm", ok=True, verify_passed=True, duration_secs=2.4,
            )
            stats = self.invoke("models", "stats", "--days", "7", "--by", "slot-model")
            self.assertEqual(stats["group_by"], "slot_model")
            self.assertTrue(stats["stats"])
            self.assertTrue(any("|" in key for key in stats["stats"]))
            self.assertIn("cursor-high|cursor-agent:claude-opus-5-6-high", stats["stats"])
            alias = self.invoke("models", "stats", "--by", "slot_model")
            self.assertEqual(alias["group_by"], "slot_model")
            self.assertEqual(set(alias["stats"]), set(stats["stats"]))

            shown = self.invoke("models", "show")
            policies = {item["slot"]: item.get("policy") for item in shown["slots"]}
            self.assertTrue(policies)
            allowed = {"pin", "track_latest", "track_family", "canary", "native"}
            self.assertTrue(all(value in allowed for value in policies.values()))
            code, out, err = self.call("models", "show")
            self.assertEqual(code, EXIT_OK, err)
            self.assertIn("[Policies]", out)
            self.assertIn("policy=", out)

            self.invoke("models", "pin", "cursor-high", "claude-opus-5-6-high", "--force")
            pinned = self.invoke("models", "show")
            high = next(item for item in pinned["slots"] if item["slot"] == "cursor-high")
            self.assertEqual(high["policy"], "pin")

    def test_config_set_slot_four_policies_and_providers(self):
        home = self.rules_home()
        self.invoke("config", "set-executor", "mycli", "--bin", "mycli-bin", "--enable")
        self.invoke("config", "add-model", "mycli", "my-model")
        tracked = self.invoke(
            "config", "set-slot", "my-slot", "--cli", "mycli", "--tier", "mid",
            "--mode", "track_latest", "--lineage", "myline",
            "--allow-provider", "huggingface", "--deny-provider", "blockedprov",
        )["state"]
        slot = next(item for item in tracked["slots"] if item["slot"] == "my-slot")
        self.assertEqual(slot["policy"], "track_latest")
        self.assertEqual(slot["lineage"], "myline")
        self.assertEqual(slot["allow_providers"], ["huggingface"])
        self.assertEqual(slot["deny_providers"], ["blockedprov"])
        self.assertNotEqual(slot["include_patterns"], ["my-model"])
        saved = json.loads((home / "config.json").read_text(encoding="utf-8"))
        stored = saved["model_stack"]["slots"]["my-slot"]
        self.assertEqual(stored.get("policy") or stored.get("binding", {}).get("policy"), "track_latest")
        self.assertNotEqual(stored.get("include_patterns"), ["my-model"])

        family = self.invoke("config", "set-slot", "my-slot", "--mode", "track_family")["state"]
        self.assertEqual(next(item for item in family["slots"] if item["slot"] == "my-slot")["policy"], "track_family")

        canary = self.invoke(
            "config", "set-slot", "my-slot", "--mode", "canary", "--model", "my-model",
        )["state"]
        canary_slot = next(item for item in canary["slots"] if item["slot"] == "my-slot")
        self.assertEqual(canary_slot["policy"], "canary")
        self.assertEqual(canary_slot["canary_model"], "my-model")
        self.assertNotEqual(canary_slot["include_patterns"], ["my-model"])

        native = self.invoke("config", "set-slot", "my-slot", "--mode", "native")["state"]
        self.assertEqual(next(item for item in native["slots"] if item["slot"] == "my-slot")["policy"], "native")

        pinned = self.invoke(
            "config", "set-slot", "my-slot", "--mode", "pin", "--model", "my-model",
        )["state"]
        self.assertEqual(next(item for item in pinned["slots"] if item["slot"] == "my-slot")["policy"], "pin")

        adaptive = self.invoke("config", "set-slot", "my-slot", "--mode", "adaptive")["state"]
        adaptive_slot = next(item for item in adaptive["slots"] if item["slot"] == "my-slot")
        self.assertEqual(adaptive_slot["mode"], "adaptive")
        self.assertNotEqual(adaptive_slot.get("include_patterns"), ["my-model"])

    def test_compute_list_doctor_run_and_worker_airlock(self):
        home = self.rules_home()
        home.mkdir(parents=True, exist_ok=True)
        (home / "config.json").write_text(json.dumps({"compute_pool": {"exclude_hosts": ["gpu-*"]}}), encoding="utf-8")
        node = ComputeNodeStatus(
            host_alias="builder", online=True, os="linux", arch="x86_64", wsl_distro="Ubuntu-24.04",
            capabilities=["python3", "node", "docker", "gpu", "wsl"], max_slots=4, active_slots=1,
            mem_free_mb=8192, disk_free_mb=100000, ncpu=8,
        )
        passed = ComputeRunResult(ok=True, status="pass", exit_code=0, host="builder", duration_ms=15, output_tail="ok")
        failed = ComputeRunResult(ok=False, status="fail", exit_code=1, host="builder", output_tail="FAIL test")
        with patch.object(cli, "ComputePool") as pool_cls:
            pool = pool_cls.return_value
            pool.list_nodes.return_value = [node]
            listed = self.invoke("compute", "list")
            code, out, err = self.call("compute", "list")
            self.assertEqual(code, EXIT_OK, err)
            pool.doctor.return_value = {
                "ok": True, "ready": 1, "total": 1, "summary": "1/1 compute nodes ready",
                "nodes": [{**node.to_dict(), "issues": [], "ready": True}],
            }
            report = self.invoke("compute", "doctor")
            doctor_code, doctor_out, doctor_err = self.call("compute", "doctor")
            pool.run_command.return_value = passed
            ran = self.invoke(
                "compute", "run", "--repo", str(self.workspace), "--host", "builder",
                "--require", "python3,gpu", "--timeout", "30", "--no-cache", "--command", "pytest -q",
            )
            pool.run_sharded_verification.return_value = failed
            shard_code, shard_out, shard_err = self.call(
                "compute", "run", "--repo", str(self.workspace), "--shards", "auto", "--", "python3", "-m", "unittest",
            )
            pool.run_sharded_verification.return_value = passed
            self.invoke("compute", "run", "--repo", str(self.workspace), "--shards", "3", "--command", "pytest -q")
            pool.run_command.return_value = ComputeRunResult(ok=False, status="timeout", host="builder")
            timeout_code, _, timeout_err = self.call(
                "compute", "run", "--repo", str(self.workspace), "--shards", "1", "--command", "pytest -q",
            )
            pool.run_command.return_value = passed
            dashed_code, dashed_out, dashed_err = self.call(
                "compute", "run", "--repo", str(self.workspace), "--json", "--",
                "git", "log", "--", "README.md",
            )
            self.assertEqual(dashed_code, EXIT_OK, dashed_err or dashed_out)
        self.assertEqual([row["host_alias"] for row in listed["nodes"]], ["builder", "gpu-*"])
        self.assertEqual(listed["nodes"][0]["arch"], "x86_64")
        self.assertEqual(listed["nodes"][0]["wsl_distro"], "Ubuntu-24.04")
        self.assertEqual(listed["nodes"][0]["capabilities"], ["python3", "node", "docker", "gpu", "wsl"])
        self.assertFalse(listed["nodes"][0]["excluded"])
        self.assertTrue(listed["nodes"][1]["excluded"])
        self.assertIn("online", out)
        self.assertIn("arch=x86_64", out)
        self.assertIn("wsl=Ubuntu-24.04", out)
        self.assertIn("slots=1/4", out)
        self.assertIn("caps=python3,node,docker,gpu,wsl", out)
        self.assertIn("gpu-* excluded", out)
        self.assertEqual(report["summary"], "1/1 compute nodes ready")
        self.assertEqual(doctor_code, EXIT_OK, doctor_err)
        self.assertIn("python3=yes", doctor_out)
        self.assertIn("node=yes", doctor_out)
        self.assertIn("docker=yes", doctor_out)
        self.assertIn("playwright=no", doctor_out)
        self.assertIn("ffmpeg=no", doctor_out)
        self.assertIn("gui=no", doctor_out)
        self.assertIn("gpu=yes", doctor_out)
        self.assertIn("wsl=yes", doctor_out)
        self.assertIn("mem=8192", doctor_out)
        self.assertIn("disk=100000", doctor_out)
        self.assertIn("slots=4", doctor_out)
        self.assertTrue(ran["ok"])
        self.assertTrue(ran["cache_bypassed"])
        self.assertIsNone(ran["shards"])
        command_call = pool.run_command.call_args_list[0]
        self.assertEqual(command_call.args, ("pytest -q", str(self.workspace.resolve())))
        self.assertEqual(command_call.kwargs["preferred_host"], "builder")
        self.assertEqual(command_call.kwargs["required_capabilities"], ["python3", "gpu"])
        self.assertEqual(command_call.kwargs["timeout_secs"], 30)
        self.assertEqual(shard_code, EXIT_FAILED, shard_err)
        self.assertIn("FAIL test", shard_out)
        self.assertEqual(pool.run_sharded_verification.call_args_list[0].kwargs["max_shards"], 0)
        self.assertEqual(pool.run_sharded_verification.call_args_list[0].args[0], "python3 -m unittest")
        self.assertEqual(pool.run_sharded_verification.call_args_list[1].kwargs["max_shards"], 3)
        self.assertEqual(timeout_code, EXIT_TIMEOUT, timeout_err)
        self.assertEqual(pool.run_command.call_args_list[-1].args[0], "git log -- README.md")
        self.assertEqual(pool.run_command.call_args_list[-2].kwargs["preferred_host"], "auto")
        self.assertEqual(self.call("compute", "run", "--repo", str(self.root / "missing"), "--command", "true")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("compute", "run", "--repo", str(self.workspace), "--shards", "0", "--command", "true")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("compute", "run", "--repo", str(self.workspace), "--timeout", "0", "--command", "true")[0], EXIT_INVALID_INPUT)
        with patch.object(cli, "ComputePool") as pool_cls:
            code, out, err = self.call("compute", "doctor", "--json", worker=True)
        self.assertEqual((code, out), (EXIT_FORBIDDEN, ""))
        self.assertIn("HFLOW_WORKER=1", err)
        self.assertIn("compute", err)
        pool_cls.assert_not_called()

    def test_compute_run_caches_clean_repo_and_respects_no_cache_and_force_shard(self):
        git_repo = self.root / "clean-repo"
        git_repo.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=git_repo, check=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=git_repo, check=True)
        subprocess.run(["git", "config", "user.name", "Test User"], cwd=git_repo, check=True)
        (git_repo / "README.md").write_text("clean\n", encoding="utf-8")
        subprocess.run(["git", "add", "README.md"], cwd=git_repo, check=True)
        subprocess.run(["git", "commit", "-qm", "init"], cwd=git_repo, check=True)
        linked = self.root / "linked"
        subprocess.run(["git", "worktree", "add", "-q", "--detach", str(linked)], cwd=git_repo, check=True)

        passed = ComputeRunResult(ok=True, status="pass", exit_code=0, host="builder", duration_ms=12, output_tail="ok")
        with patch.object(cli, "ComputePool") as pool_cls:
            pool = pool_cls.return_value
            pool.run_command.return_value = passed
            first = self.invoke("compute", "run", "--repo", str(linked), "--host", "builder", "--command", "pytest -q")
            second = self.invoke("compute", "run", "--repo", str(git_repo), "--host", "builder", "--command", "pytest -q")
            bypassed = self.invoke(
                "compute", "run", "--repo", str(git_repo), "--host", "builder", "--no-cache", "--command", "pytest -q",
            )
            pool.run_sharded_verification.return_value = passed
            self.invoke(
                "compute", "run", "--repo", str(git_repo), "--host", "builder", "--no-cache", "--shards", "2",
                "--command", "pytest -q",
            )
        self.assertFalse(first["cached"])
        self.assertTrue(second["cached"])
        self.assertFalse(bypassed["cached"])
        self.assertTrue(bypassed["cache_bypassed"])
        self.assertEqual(pool.run_command.call_count, 2)
        self.assertTrue(pool.run_sharded_verification.call_args.kwargs.get("force_shard"))
        self.assertEqual(self.invoke("compute", "clear-cache", "--repo", str(git_repo))["deleted"], 1)

        # Mixed local+remote shard pass must NOT be cached as remote evidence.
        mixed = ComputeRunResult(ok=True, status="pass", exit_code=0, host="local,builder", duration_ms=10, output_tail="ok")
        with patch.object(cli, "ComputePool") as pool_cls:
            pool = pool_cls.return_value
            pool.run_command.return_value = mixed
            m1 = self.invoke("compute", "run", "--repo", str(git_repo), "--host", "builder", "--command", "pytest -q mixed")
            m2 = self.invoke("compute", "run", "--repo", str(git_repo), "--host", "builder", "--command", "pytest -q mixed")
        self.assertFalse(m1["cached"])
        self.assertFalse(m2["cached"])
        self.assertEqual(pool.run_command.call_count, 2)

    def test_compute_enable_disable_clear_cache_and_config_set_compute(self):
        home = self.rules_home()
        home.mkdir(parents=True, exist_ok=True)
        (home / "config.json").write_text(json.dumps({
            "compute_pool": {"host_wsl_distros": {"win": "Ubuntu-24.04"}, "hosts": ["old"], "mode": "off"},
        }), encoding="utf-8")
        state = self.invoke(
            "config", "set-compute", "--enable", "--mode", "remote", "--hosts", "alpha, beta",
            "--exclude", "gpu-*", "--max-slots", "alpha=3,beta=1", "--ui-host", "alpha",
            "--verify-host", "local", "--shard-verify", "--no-cache", "--no-fallback-local",
        )["state"]["compute_pool"]
        self.assertTrue(state["enabled"])
        self.assertEqual(state["mode"], "remote")
        self.assertEqual(state["hosts"], ["alpha", "beta"])
        self.assertEqual(state["exclude_hosts"], ["gpu-*"])
        self.assertEqual(state["max_slots"], {"alpha": 3, "beta": 1})
        self.assertEqual(state["ui_host"], "alpha")
        self.assertEqual(state["verify_host"], "local")
        self.assertTrue(state["shard_verify"])
        self.assertFalse(state["verify_cache_enabled"])
        self.assertFalse(state["fallback_local"])
        stored = json.loads((home / "config.json").read_text(encoding="utf-8"))["compute_pool"]
        self.assertEqual(stored["host_wsl_distros"], {"win": "Ubuntu-24.04"})
        self.assertEqual(stored["hosts"], ["alpha", "beta"])
        disabled = self.invoke("compute", "disable")["state"]["compute_pool"]
        self.assertFalse(disabled["enabled"])
        self.assertEqual(disabled["mode"], "off")
        self.assertEqual(disabled["hosts"], ["alpha", "beta"])
        self.assertEqual(disabled["verify_host"], "")
        code, out, err = self.call("compute", "enable", "--mode", "auto", "--hosts", "alpha")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("enabled=true", out)
        self.assertIn("mode=auto", out)
        enabled = json.loads((home / "config.json").read_text(encoding="utf-8"))["compute_pool"]
        self.assertTrue(enabled["enabled"])
        self.assertEqual(enabled["mode"], "auto")
        self.assertEqual(enabled["host_wsl_distros"]["win"], "Ubuntu-24.04")
        shown, show_err = self.call("config", "show")[1:]
        self.assertIn("[Compute pool] enabled=true mode=auto hosts=alpha", shown)
        self.assertEqual(show_err, "")
        self.assertEqual(self.call("config", "set-compute")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-compute", "--enable", "--disable")[0], 2)
        self.assertEqual(self.call("config", "set-compute", "--enable", "--mode", "off")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-compute", "--max-slots", "alpha")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-compute", "--ui-host", "bad host")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("compute", "enable", "--mode", "off")[0], 2)
        repo = str(self.workspace.resolve())
        other = str((self.root / "other").resolve())
        sample = VerifyResult("default", "pytest -q", "a" * 40, "pass", exit_code=0)
        self.ledger.put_verify_cache(tree_sha="b" * 40, cmd_hash="c" * 64, env_key="d" * 64, result=sample, repo_path=repo)
        self.ledger.put_verify_cache(tree_sha="e" * 40, cmd_hash="f" * 64, env_key="1" * 64, result=sample, repo_path=other)
        cleared = self.invoke("compute", "clear-cache", "--repo", str(self.workspace))
        self.assertEqual(cleared["deleted"], 1)
        self.assertEqual(cleared["repo"], repo)
        self.assertEqual(cleared["count"], 1)
        code, out, err = self.call("compute", "clear-cache")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("cleared 1 verify_cache entries", out)
        self.assertEqual(self.ledger.verify_cache_stats()["count"], 0)

    def test_verify_flags_forward_to_resource_manager(self):
        passed = VerifyResult("default", "pytest -q", "abc", "pass", exit_code=0, host="builder")
        with patch.object(cli, "ResourceManager") as manager:
            manager.return_value.run_verification.return_value = passed
            payload = self.invoke(
                "verify", "--repo", str(self.workspace), "--host", "builder", "--no-cache",
                "--shards", "4", "--command", "pytest -q",
            )
            code, out, err = self.call(
                "verify", "--repo", str(self.workspace), "--json", "--shards", "1", "--", "python3", "-m", "unittest",
            )
            self.assertEqual(code, EXIT_OK, err)
            self.assertEqual(json.loads(out)["status"], "pass")
            self.invoke("verify", "--repo", str(self.workspace), "--shards", "auto", "--command", "npm test")
            plain = self.invoke("verify", "--repo", str(self.workspace), "--command", "npm test")
            dashed_code, dashed_out, dashed_err = self.call(
                "verify", "--repo", str(self.workspace), "--json", "--", "git", "log", "--", "README.md",
            )
            self.assertEqual(dashed_code, EXIT_OK, dashed_err or dashed_out)
        self.assertEqual(payload["status"], "pass")
        self.assertEqual(payload["host"], "builder")
        first = manager.return_value.run_verification.call_args_list[0]
        self.assertEqual(first.args, ("pytest -q", str(self.workspace.resolve())))
        self.assertEqual(first.kwargs["verify_host"], "builder")
        self.assertFalse(first.kwargs["use_cache"])
        self.assertTrue(first.kwargs["shard"])
        self.assertEqual(first.kwargs["max_shards"], 4)
        second = manager.return_value.run_verification.call_args_list[1]
        self.assertEqual(second.args[0], "python3 -m unittest")
        self.assertFalse(second.kwargs["shard"])
        self.assertTrue(second.kwargs["use_cache"])
        third = manager.return_value.run_verification.call_args_list[2]
        self.assertTrue(third.kwargs["shard"])
        self.assertEqual(third.kwargs["max_shards"], 0)
        self.assertNotIn("shard", manager.return_value.run_verification.call_args_list[3].kwargs)
        self.assertNotIn("max_shards", manager.return_value.run_verification.call_args_list[3].kwargs)
        self.assertEqual(
            manager.return_value.run_verification.call_args_list[4].args[0],
            "git log -- README.md",
        )
        self.assertTrue(plain["passed"])
        self.assertEqual(self.call("verify", "--repo", str(self.workspace))[0], EXIT_INVALID_INPUT)
        manager.return_value.run_verification.return_value = VerifyResult(
            "default", "pytest -q", "abc", "fail", exit_code=1, host="local",
        )
        with patch.object(cli, "ResourceManager", manager):
            self.assertEqual(self.call("verify", "--repo", str(self.workspace), "--command", "pytest -q")[0], EXIT_FAILED)
        with patch.object(cli, "ResourceManager") as blocked:
            code, out, err = self.call("verify", "--command", "pytest -q", worker=True)
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertEqual(out, "")
        self.assertIn("HFLOW_WORKER=1", err)
        blocked.assert_not_called()

    def test_ui_host_sets_capture_host_for_formations_and_ui_verify(self):
        for mode in ("run", "race", "relay", "pair", "decompose", "audit"):
            argv = [mode, "--ui-host", "win-box", "--repo", str(self.workspace), "--dry-run", "--host", "local"]
            argv.extend(["--prompt", "检查界面"] if mode == "run" else ["检查界面"])
            spec = cli._run_spec(cli.build_parser().parse_args(argv))
            self.assertEqual(spec.ui_verify.capture_host, "win-box", mode)
            self.assertIn("capture_host", spec.ui_verify.explicit_fields())
        policy = cli._ui_cli_policy(
            cli.UiVerifyPolicy(),
            cli.build_parser().parse_args(["ui-verify", "--repo", str(self.workspace), "--ui-host", "LOCAL"]),
        )
        self.assertEqual(policy.capture_host, "local")
        self.assertIn("capture_host", policy.explicit_fields())
        self.assertEqual(policy.mode, "auto")
        from hflow import ui_verify
        captured = ui_verify.UiVerifyRunResult(status="pass", decision="pass", blocked=False, summary="ok")
        with patch.object(cli.ui_verify, "run_ui_verification", return_value=captured) as run:
            code, out, err = self.call(
                "ui-verify", "--repo", str(self.workspace), "--ui-host", "builder", "--skip-review",
            )
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(run.call_args.args[0].ui_verify.capture_host, "builder")
        self.assertIn("capture_host", run.call_args.args[0].ui_verify.explicit_fields())
        self.assertEqual(self.call("race", "--ui-host", "bad host", "--dry-run", "--host", "local", "检查")[0], EXIT_INVALID_INPUT)

    def test_nodes_text_shows_wsl_arch_and_capabilities(self):
        node = FleetNode(
            "win", "win", online=True, executor_kind="ssh_wsl", arch="x86_64", wsl_distro="Ubuntu-24.04",
            capabilities=["python3", "wsl", "gui"], available_clis=["codex"], active_jobs=1, max_concurrent=4,
        )
        with patch.object(cli, "probe_fleet", return_value=[node]):
            code, out, err = self.call("nodes")
            payload = self.invoke("nodes")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("win 在线 ssh_wsl wsl=Ubuntu-24.04 arch=x86_64 active=1/4 codex caps=python3,wsl,gui", out)
        self.assertEqual(payload["nodes"][0]["executor_kind"], "ssh_wsl")
        self.assertEqual(payload["nodes"][0]["arch"], "x86_64")
        self.assertEqual(payload["nodes"][0]["wsl_distro"], "Ubuntu-24.04")
        self.assertEqual(payload["nodes"][0]["capabilities"], ["python3", "wsl", "gui"])
        self.assertEqual(payload["nodes"][0]["available_clis"], ["codex"])


class ExecutorTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.repo = self.root / "repo"
        self.git_env = {
            **os.environ, "GIT_AUTHOR_NAME": "Test", "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test", "GIT_COMMITTER_EMAIL": "test@example.com",
        }
        self.git(self.root, "init", "-q", str(self.repo))
        tree = self.git(self.repo, "mktree", input_data="")
        self.base = self.git(self.repo, "commit-tree", tree, "-m", "baseline")
        self.git(self.repo, "update-ref", "HEAD", self.base)
        self.spec = ExecutionSpec("t", "p", str(self.repo), "Title", "Prompt", run_id="r")
        self.ledger = Ledger(self.root / "ledger.db")
        self.executor = HerdrFleetWorkerExecutor(self.spec, ledger=self.ledger)
        self.addCleanup(self.executor.cleanup)

    def git(self, work, *args, input_data=None):
        proc = subprocess.run(
            ["git", "-C", str(work), *args], env=self.git_env, input=input_data,
            capture_output=True, text=True, check=True,
        )
        return proc.stdout.strip()

    def task(self, work_dir, **changes):
        fields = dict(name="job", runner="mock", work_dir=str(work_dir), run_id="r", task_id="t", attempt_id="a")
        return WorkerTask(**(fields | changes))

    def test_headless_injects_identity_and_verification_has_strict_status(self):
        command = [sys.executable, "-c", "import os; print(os.environ['HFLOW_RUN_ID'], os.environ['HFLOW_ACTOR'])"]
        with patch.dict(os.environ), patch.object(self.executor.resources, "build_headless_cmd", return_value=command) as build:
            os.environ.pop("HC_TERMINAL_ID", None)
            handle = self.executor.spawn_worker(self.task(self.repo, readonly=True))
            result = self.executor.wait_worker(handle)
        self.assertTrue(result["ok"])
        self.assertEqual(result["output_tail"].strip(), "r job")
        self.assertEqual(result["subject_sha"], self.base)
        self.assertTrue(build.call_args.kwargs["readonly"])
        self.assertEqual(self.executor.run_verify("", str(self.repo)).status, "not_run")
        self.assertEqual(self.executor.run_verify("exit 5", str(self.repo), subject_sha=self.base).status, "fail")

    def test_herdr_launch_group_send_wait_and_cleanup(self):
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "caller"}), \
                patch.object(cli.v1_driver, "launch_hc_worker", side_effect=[{"tid": "tid1"}, {"tid": "tid2"}]) as launch, \
                patch.object(cli.v1_driver, "place_worker_windows") as place, \
                patch.object(cli.v1_driver, "wait_single_worker", return_value=("READY", {})), \
                patch.object(cli.v1_driver, "close_worker_window_and_terminal") as close:
            first = self.executor.spawn_worker(self.task(self.repo))
            second = self.executor.spawn_worker(self.task(self.repo, name="job-2", attempt_id="a-2"))
            self.assertEqual(launch.call_args.kwargs["extra_env"], {
                "HFLOW_WORKER": "1", "HFLOW_RUN_ID": "r", "HFLOW_TASK_ID": "t", "HFLOW_ATTEMPT_ID": "a-2",
                "HFLOW_ACTOR": "job-2", "HFLOW_ROLE": "worker", "HFLOW_LEDGER_DB": str(self.ledger.db_path.resolve()),
                "HFLOW_PROFILE": self.spec.effective_profile(),
            })
            self.assertEqual(launch.call_args.kwargs["profile"], self.spec.effective_profile())
            self.assertIs(place.call_args_list[0].args[0], place.call_args_list[1].args[0])
            self.assertTrue(place.call_args.kwargs["is_retry"])
            with patch("hflow.executor.subprocess.run", return_value=Mock(returncode=0)) as send:
                self.assertTrue(self.executor.send_message(first, "hello"))
                self.assertEqual(send.call_args.args[0][1:], ["send", "--if", "idle", "tid1", "hello"])
                self.assertEqual(send.call_args.kwargs["timeout"], 5)
                self.assertIs(self.executor.send_fix(first, 2, ["regression"], "fix"), first)
                self.assertEqual(first["ready_file"].name, "ready-job-r2")
            self.assertTrue(self.executor.wait_worker(second)["ok"])
            directories = list(self.executor.temp_dirs)
            self.assertTrue(self.executor.cleanup()["ok"])
            self.assertEqual({call.args[1]["tid"] for call in close.call_args_list}, {"tid1", "tid2"})
            self.assertTrue(all(not Path(directory).exists() for directory in directories))

    def test_remote_wait_imports_real_git_ref_into_local_worktree(self):
        work = self.executor.create_worktree(str(self.repo), "topic", source_dir=str(self.repo), base_sha=self.base)
        bare = self.root / "hub.git"
        self.git(self.root, "init", "--bare", "-q", str(bare))
        tree = self.git(self.repo, "mktree", input_data="")
        delivered = self.git(self.repo, "commit-tree", tree, "-p", self.base, "-m", "remote change")
        self.git(self.repo, "push", "-q", str(bare), f"{delivered}:refs/heads/remote-delivery")
        hub = self.executor.git_hub
        remote = self.executor.remote_tmux
        node = FleetNode("remote", "remote", online=True)
        with patch.object(hub, "push_base_branch", return_value={"ok": True, "endpoint": str(bare), "branch": "base"}) as push, \
                patch.object(hub, "prepare_remote_worktree", return_value={"ok": True, "work_dir": "/remote/task", "branch": "remote-delivery"}) as prepare, \
                patch.object(remote, "spawn", return_value={"ok": True, "ready_file": "/remote/task/done.json"}) as spawn, \
                patch.object(remote, "poll", return_value={"ok": True, "status": "completed"}) as poll, \
                patch.object(remote, "send", return_value=True) as send, patch.object(remote, "kill", return_value=True), \
                patch.object(hub, "cleanup_task_branches", return_value={"ok": True}):
            handle = self.executor.spawn_worker(self.task(work, branch="topic", node=node, base_sha=self.base))
            self.assertEqual(push.call_args.kwargs["base_sha"], self.base)
            self.assertEqual(prepare.call_args.kwargs["base_sha"], self.base)
            self.assertEqual(spawn.call_args.args[2], "/remote/task")
            self.assertEqual(spawn.call_args.kwargs["attempt_id"], "a")
            self.assertIn("HEAD:refs/heads/remote-delivery", spawn.call_args.kwargs["push_command"])
            self.assertTrue(self.executor.send_message(handle, "reply"))
            send.assert_called_once_with("remote", handle["session_name"], "reply")
            result = self.executor.wait_worker(handle)
            self.assertTrue(result["ok"], result)
            self.assertEqual(poll.call_args.kwargs["attempt_id"], "a")
            self.assertEqual(result["subject_sha"], delivered)
            self.assertEqual(self.git(work, "rev-parse", "HEAD"), delivered)
            self.assertEqual(self.git(self.repo, "rev-parse", "HEAD"), self.base)
            self.assertTrue(self.executor.cleanup()["ok"])
        self.assertFalse(Path(work).exists())

    def test_audit_runs_in_frozen_worktree_parses_envelope_and_leaves_target_clean(self):
        raw = json.dumps({"passed": True, "decision": True, "summary": "observed"})
        event = json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": raw}})
        command = [sys.executable, "-c", f"print({event!r})"]
        with patch.object(self.executor.resources, "build_headless_cmd", return_value=command) as build:
            verdict = self.executor.run_audit(str(self.repo), "mock", depth="normal", subject_sha=self.base)
        self.assertTrue(verdict.passed, verdict.summary)
        self.assertEqual(verdict.subject_sha, self.base)
        self.assertTrue(build.call_args.kwargs["readonly"])
        self.assertFalse((self.repo / "verdict.json").exists())
        self.assertNotIn("hf-audit-", self.git(self.repo, "branch", "--list"))
        self.assertEqual(self.git(self.repo, "worktree", "list").count("\n"), 0)

    def test_audit_rejects_string_booleans_even_if_runner_exits_zero(self):
        command = [sys.executable, "-c", "print('{\"passed\":\"true\",\"decision\":true}')"]
        with patch.object(self.executor.resources, "build_headless_cmd", return_value=command):
            verdict = self.executor.run_audit(str(self.repo), "mock", depth="strict", subject_sha=self.base)
        self.assertFalse(verdict.passed)
        self.assertEqual(verdict.decision, "inconclusive")

    def test_turbo_profile_reaches_env_prompt_and_every_audit_depth(self):
        class _LegacySpec:
            pass

        original = self.executor.spec
        self.executor.spec = _LegacySpec()
        try:
            fallback = self.executor._worker_env(self.executor._identity(self.task(self.repo)))
        finally:
            self.executor.spec = original
        self.assertEqual(fallback["HFLOW_PROFILE"], "balanced")

        self.spec.profile = "turbo"
        task = self.task(self.repo, runner="codex", readonly=True, name="turbo-job")
        with patch("hflow.v1_driver.build_native_multi_agent_directive", return_value="DIRECTIVE") as directive:
            prompt = self.executor._prompt(task)
        self.assertEqual(directive.call_args.kwargs["profile"], "turbo")
        self.assertIn("DIRECTIVE", prompt)
        self.assertEqual(self.executor._worker_env(self.executor._identity(task))["HFLOW_PROFILE"], "turbo")

        command = [sys.executable, "-c", "print('{\"passed\":true,\"decision\":true,\"summary\":\"ok\"}')"]
        seen: list[str] = []

        def fake_directive(_runner, **kwargs):
            seen.append(str(kwargs.get("profile") or ""))
            return ""

        with patch.object(self.executor.resources, "build_headless_cmd", return_value=command), \
                patch("hflow.v1_driver.build_native_multi_agent_directive", side_effect=fake_directive):
            for depth in ("lightweight", "strict", "deep"):
                verdict = self.executor.run_audit(str(self.repo), "codex", depth=depth, subject_sha=self.base)
                self.assertTrue(verdict.passed, verdict.summary)
        self.assertEqual(seen, ["turbo", "turbo", "turbo"])

        self.spec.profile = "balanced"
        seen.clear()
        audit_prompts: list[str] = []

        def capture_headless(runner, prompt, **kwargs):
            audit_prompts.append(prompt)
            return command

        with patch.object(self.executor.resources, "build_headless_cmd", side_effect=capture_headless), \
                patch("hflow.v1_driver.build_native_multi_agent_directive", side_effect=fake_directive):
            self.executor.run_audit(str(self.repo), "codex", depth="lightweight", subject_sha=self.base)
            self.executor.run_audit(str(self.repo), "codex", depth="strict", subject_sha=self.base)
            self.executor.run_audit(str(self.repo), "codex", depth="deep", subject_sha=self.base)
        self.assertEqual(seen, ["balanced"])
        self.assertEqual(len(audit_prompts), 3)
        for audit_prompt in audit_prompts:
            self.assertIn("[禁止直发 Plannotator Inbox]", audit_prompt)
            self.assertIn("verdict", audit_prompt)

    def _herdr_handle(self):
        task = self.task(self.repo)
        return {
            "task": task,
            "identity": self.executor._identity(task),
            "branch": "",
            "work_dir": str(self.repo),
            "remote": False,
            "tid": "tid-quota",
            "batch_dir": self.root,
            "name": "job",
            "round": 1,
        }

    def test_herdr_quota_exhausted_propagates_and_records_incident(self):
        handle = self._herdr_handle()
        with patch.object(cli.v1_driver, "wait_single_worker", return_value=(
            "QUOTA_EXHAUSTED", {"quota_error": "weekly limit reached"},
        )), patch.object(self.executor, "_archive_worker_log", return_value="") as archive:
            result = self.executor.wait_worker(handle)
        archive.assert_called_once()
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], "QUOTA_EXHAUSTED")
        self.assertEqual(result["failure_domain"], "quota_exhausted")
        self.assertEqual(result["error"], "QUOTA_EXHAUSTED: weekly limit reached")
        incidents = self.ledger.list_incidents()
        self.assertEqual(incidents[0]["category"], "auth_or_quota")
        self.assertIn("hflow models show", incidents[0]["resolution_hint"])
        self.assertIn("Automatic failover", incidents[0]["resolution_hint"])

    def test_herdr_error_log_tail_promotes_quota_exhausted(self):
        log_path = self.root / "worker.log"
        log_path.write_text("working\nYou exceeded your current quota\n", encoding="utf-8")
        handle = self._herdr_handle()
        with patch.object(cli.v1_driver, "wait_single_worker", return_value=("ERROR", {})), \
                patch.object(self.executor, "_archive_worker_log", return_value=str(log_path)):
            result = self.executor.wait_worker(handle)
        self.assertEqual(result["status"], "QUOTA_EXHAUSTED")
        self.assertEqual(result["failure_domain"], "quota_exhausted")
        self.assertIn("exceeded your current quota", result["error"])
        self.assertEqual(result["log_path"], str(log_path))

    def test_headless_quota_exhausted_on_failure_and_empty_stdout(self):
        failed = [
            sys.executable, "-c",
            "import sys; sys.stderr.write('insufficient_quota\\n'); sys.exit(1)",
        ]
        empty_ok = [
            sys.executable, "-c",
            "import sys; sys.stderr.write('credit balance is too low\\n')",
        ]
        with patch.dict(os.environ), patch.object(self.executor.resources, "build_headless_cmd", return_value=failed):
            os.environ.pop("HC_TERMINAL_ID", None)
            failed_result = self.executor.wait_worker(self.executor.spawn_worker(self.task(self.repo, readonly=True)))
        self.assertFalse(failed_result["ok"])
        self.assertEqual(failed_result["status"], "QUOTA_EXHAUSTED")
        self.assertEqual(failed_result["failure_domain"], "quota_exhausted")
        self.assertIn("insufficient_quota", failed_result["error"])

        with patch.dict(os.environ), patch.object(self.executor.resources, "build_headless_cmd", return_value=empty_ok):
            os.environ.pop("HC_TERMINAL_ID", None)
            empty_result = self.executor.wait_worker(
                self.executor.spawn_worker(self.task(self.repo, readonly=True, name="job-empty", attempt_id="a-empty")),
            )
        self.assertFalse(empty_result["ok"])
        self.assertEqual(empty_result["status"], "QUOTA_EXHAUSTED")
        self.assertEqual(empty_result["failure_domain"], "quota_exhausted")
        hints = [item["resolution_hint"] for item in self.ledger.list_incidents()]
        self.assertTrue(any("Automatic failover" in hint for hint in hints))

    def test_remote_quota_exhausted_reads_real_log_and_salvages_partial_work(self):
        from hflow.fleet import RemoteTmuxExecutor

        remote_home = self.root / "remote-home"
        remote_home.mkdir()
        bare = self.root / "remote-bare.git"
        subprocess.run(["git", "init", "--bare", str(bare)], check=True, capture_output=True)
        # Seed bare repo with base commit and create a local task worktree + remote checkout.
        local_wt = self.executor.create_worktree(str(self.repo), "hf-remote-q", source_dir=str(self.repo), base_sha=self.base)
        subprocess.run(["git", "-C", str(self.repo), "push", str(bare), f"{self.base}:refs/heads/opc/ns/base"], check=True, capture_output=True)
        remote_wt = remote_home / "wt"
        subprocess.run(["git", "clone", str(bare), str(remote_wt)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(remote_wt), "checkout", "-b", "opc/ns/worker", self.base], check=True, capture_output=True)

        fake_tmux = remote_home / "tmux"
        fake_tmux.write_text(
            "#!/bin/sh\n"
            'case "$1" in\n'
            '  new-session)\n'
            '    cd "$6" || exit 1\n'
            '    shift 6\n'
            '    "$@"\n'
            '    exit 0;;\n'
            '  has-session) exit 1;;\n'
            'esac\n',
            encoding="utf-8",
        )
        fake_tmux.chmod(0o755)

        def fake_ssh(argv, timeout):
            return subprocess.run(
                ["/bin/sh", "-c", argv[-1]],
                cwd=remote_home,
                env={**os.environ, "HOME": str(remote_home), "PATH": f"{remote_home}{os.pathsep}{os.environ['PATH']}"},
                text=True,
                capture_output=True,
                timeout=timeout,
            )

        self.executor.remote_tmux = RemoteTmuxExecutor(run_cmd=fake_ssh)
        task = self.task(Path(local_wt), branch="hf-remote-q", name="remote-job")
        identity = self.executor._identity(task)
        launch = self.executor.remote_tmux.spawn(
            "remote",
            "hf-q",
            str(remote_wt),
            "printf 'salvaged work\\n' > wip.txt; printf 'RESOURCE_EXHAUSTED for billing@example.com\\n' >&2; exit 1",
            f"{remote_wt}/ready",
            attempt_id=identity.attempt_id,
        )
        self.assertTrue(launch["ok"], launch)
        handle = {
            "host": "remote",
            "session_name": "hf-q",
            "ready_file": launch["ready_file"],
            "identity": identity,
            "task": task,
            "work_dir": local_wt,
            "branch": "hf-remote-q",
            "remote_work_dir": str(remote_wt),
            "remote_clone_url": str(bare),
            "remote_url": str(bare),
            "remote_branch": "opc/ns/worker",
            "remote_base_sha": self.base,
        }
        details = self.executor._wait_remote(handle, 5)
        self.assertFalse(details["ok"])
        self.assertEqual(details["status"], "QUOTA_EXHAUSTED")
        self.assertEqual(details["failure_domain"], "quota_exhausted")
        self.assertIn("RESOURCE_EXHAUSTED", details["error"])
        self.assertNotIn("billing@example.com", details["error"])
        self.assertIn("<REDACTED_EMAIL>", details["error"])
        # Partial remote work was salvaged into the local task worktree before cleanup.
        self.assertTrue(details.get("salvaged_sha"))
        self.assertEqual((Path(local_wt) / "wip.txt").read_text(encoding="utf-8"), "salvaged work\n")

    def test_spawn_herdr_temp_dir_is_atomically_protected_from_concurrent_cleanup(self):
        task = self.task(self.repo, readonly=True, name="race-dir")
        handle = {
            "task": task,
            "identity": self.executor._identity(task),
            "branch": None,
            "work_dir": str(self.repo),
            "round": 1,
            "host": "local",
            "remote": False,
            "ok": True,
        }
        with self.executor._lock:
            self.executor._workers.append(handle)
        batch_dir = self.executor._temp_dir(handle=handle)
        self.assertEqual(handle.get("batch_dir"), batch_dir)
        # Immediate cleanup sweep from another worker must NOT delete the tracked batch_dir.
        self.executor._cleanup_temp_dirs()
        self.assertTrue(batch_dir.is_dir())

        # During teardown, the handle stays tracked so a concurrent sweep cannot delete batch_dir mid-stop.
        observed_during_teardown: list[bool] = []

        def fake_close(_group, _handle):
            self.executor._cleanup_temp_dirs()
            observed_during_teardown.append(batch_dir.is_dir())
            return True

        handle["tid"] = "t-live"
        with patch("hflow.v1_driver.close_worker_window_and_terminal", side_effect=fake_close), \
                patch.object(self.executor, "_archive_worker_log", return_value=""):
            res = self.executor.cleanup_worker(handle)
        self.assertTrue(res["ok"], res)
        self.assertEqual(observed_during_teardown, [True])
        self.assertFalse(batch_dir.exists())

    def test_cleanup_worker_reports_failure_when_herdr_or_remote_kill_fails(self):
        task = self.task(self.repo, readonly=True, name="stuck-herdr")
        handle = {
            "task": task, "identity": self.executor._identity(task), "branch": None,
            "work_dir": str(self.repo), "round": 1, "host": "local", "remote": False, "tid": "t-stuck",
        }
        batch_dir = self.executor._temp_dir(handle=handle)
        with self.executor._lock:
            self.executor._workers.append(handle)
        with patch("hflow.v1_driver.close_worker_window_and_terminal", return_value=False), \
                patch.object(self.executor, "_archive_worker_log", return_value=""):
            res = self.executor.cleanup_worker(handle)
        self.assertFalse(res["ok"])
        self.assertIn(handle, self.executor._workers)
        self.assertTrue(batch_dir.is_dir())

        remote_handle = {
            "task": task, "identity": self.executor._identity(task), "branch": None,
            "work_dir": str(self.repo), "round": 1, "host": "worker-1", "remote": True,
            "remote_namespace": "ns-stuck", "remote_slug": "repo", "remote_url": "ssh://hub/repo.git",
            "base_branch": "opc/ns/base", "session_name": "hf-stuck",
        }
        with self.executor._lock:
            self.executor._workers.append(remote_handle)
        with patch.object(self.executor.remote_tmux, "kill", return_value=False):
            rem_res = self.executor.cleanup_worker(remote_handle)
        self.assertFalse(rem_res["ok"])
        self.assertIn(remote_handle, self.executor._workers)

    def test_herdr_failed_startup_archive_respects_16_line_activity_guard(self):
        task = self.task(self.repo, readonly=True, name="active-screen")
        log_file = self.root / "active.log"
        log_file.write_text(
            "\n".join([
                "You've reached your monthly usage limit",
                "⠙ Thinking through edits...",
                *[f"status line {idx}" for idx in range(12)],
            ]),
            encoding="utf-8",
        )
        handle = {
            "task": task, "identity": self.executor._identity(task), "branch": None,
            "work_dir": str(self.repo), "round": 1, "host": "local", "remote": False,
            "tid": "t-active", "batch_dir": self.root,
        }
        with patch("hflow.v1_driver.wait_single_worker", return_value=("FAILED_STARTUP", {})), \
                patch.object(self.executor, "_archive_worker_log", return_value=str(log_file)):
            res = self.executor.wait_worker(handle)
        self.assertEqual(res["status"], "FAILED_STARTUP")
        self.assertNotEqual(res.get("failure_domain"), "quota_exhausted")

    def test_remote_live_quota_stall_and_zero_exit_and_dirty_local_salvage(self):
        from hflow.fleet import RemoteTmuxExecutor
        from hflow import memory as memory_ops

        # 1. Live remote tmux stall on quota prompt detects QUOTA_EXHAUSTED (2 hits) instead of TIMEOUT.
        task = self.task(self.repo, readonly=True, name="live-remote-stall")
        handle = {
            "host": "remote", "session_name": "hf-stall", "ready_file": "/tmp/done-x.json",
            "identity": self.executor._identity(task), "task": task,
        }
        clock = {"t": 100.0}

        def fake_mono():
            return clock["t"]

        def fake_sleep(dt):
            clock["t"] += max(1.6, dt)

        with patch.object(self.executor.remote_tmux, "poll", return_value={"status": "running", "ok": None}), \
                patch.object(self.executor.remote_tmux, "tail", return_value="APIError: credit balance is too low\n"), \
                patch.object(self.executor.remote_tmux, "kill", return_value=True) as kill_mock, \
                patch("hflow.executor.time.monotonic", side_effect=fake_mono), \
                patch("hflow.executor.time.sleep", side_effect=fake_sleep):
            res_live = self.executor._wait_remote(handle, 10)
        self.assertEqual(res_live["status"], "QUOTA_EXHAUSTED")
        kill_mock.assert_called_once()

        # 2. Zero-exit remote completion with quota error in log (readonly) promotes to QUOTA_EXHAUSTED.
        handle_ro = {
            "host": "remote", "session_name": "hf-ro", "ready_file": "/tmp/done-ro.json",
            "identity": self.executor._identity(task), "task": task,
        }
        with patch.object(self.executor.remote_tmux, "poll", return_value={"status": "completed", "ok": True}), \
                patch.object(self.executor.remote_tmux, "read_log", return_value="You exceeded your current quota\n"):
            res_ro = self.executor._wait_remote(handle_ro, 5)
        self.assertEqual(res_ro["status"], "QUOTA_EXHAUSTED")

        # 3. Salvage succeeds even when local worktree has dirty edits already captured in remote_base_sha.
        remote_home = self.root / "remote-dirty-home"
        remote_home.mkdir()
        bare = self.root / "remote-dirty-bare.git"
        subprocess.run(["git", "init", "--bare", str(bare)], check=True, capture_output=True)
        local_wt = self.executor.create_worktree(str(self.repo), "hf-dirty-salvage", source_dir=str(self.repo), base_sha=self.base)
        (Path(local_wt) / "local-wip.txt").write_text("from local\n", encoding="utf-8")
        snap_sha = memory_ops.freeze_git_snapshot(str(self.repo), local_wt)
        subprocess.run(["git", "-C", str(self.repo), "push", str(bare), f"{snap_sha}:refs/heads/opc/ns2/base"], check=True, capture_output=True)
        remote_wt = remote_home / "wt"
        subprocess.run(["git", "clone", str(bare), str(remote_wt)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(remote_wt), "checkout", "-b", "opc/ns2/worker", snap_sha], check=True, capture_output=True)

        fake_tmux = remote_home / "tmux"
        fake_tmux.write_text(
            "#!/bin/sh\ncase \"$1\" in\n  new-session) cd \"$6\" || exit 1; shift 6; \"$@\"; exit 0;;\n  has-session) exit 1;;\nesac\n",
            encoding="utf-8",
        )
        fake_tmux.chmod(0o755)
        self.executor.remote_tmux = RemoteTmuxExecutor(
            run_cmd=lambda argv, timeout: subprocess.run(
                ["/bin/sh", "-c", argv[-1]], cwd=remote_home,
                env={**os.environ, "HOME": str(remote_home), "PATH": f"{remote_home}{os.pathsep}{os.environ['PATH']}"},
                text=True, capture_output=True, timeout=timeout,
            ),
        )
        dirty_task = self.task(Path(local_wt), branch="hf-dirty-salvage", name="dirty-salvage")
        ident = self.executor._identity(dirty_task)
        launch = self.executor.remote_tmux.spawn(
            "remote", "hf-ds", str(remote_wt),
            "printf 'from remote\\n' > remote-wip.txt; printf 'credit balance is too low\\n' >&2; exit 1",
            f"{remote_wt}/ready", attempt_id=ident.attempt_id,
        )
        self.assertTrue(launch["ok"], launch)
        dirty_handle = {
            "host": "remote", "session_name": "hf-ds", "ready_file": launch["ready_file"],
            "identity": ident, "task": dirty_task, "work_dir": local_wt, "branch": "hf-dirty-salvage",
            "remote_work_dir": str(remote_wt), "remote_clone_url": str(bare),
            "remote_url": str(bare), "remote_branch": "opc/ns2/worker", "remote_base_sha": snap_sha,
        }
        res_dirty = self.executor._wait_remote(dirty_handle, 5)
        self.assertEqual(res_dirty["status"], "QUOTA_EXHAUSTED")
        self.assertTrue(res_dirty.get("salvaged_sha"))
        self.assertEqual((Path(local_wt) / "local-wip.txt").read_text(encoding="utf-8"), "from local\n")
        self.assertEqual((Path(local_wt) / "remote-wip.txt").read_text(encoding="utf-8"), "from remote\n")

    def test_headless_worker_quota_stall_promotes_without_timeout_loss(self):
        stalled_cmd = [
            sys.executable, "-c",
            "import sys, time; sys.stderr.write('You exceeded your current quota\\n'); sys.stderr.flush(); time.sleep(30)",
        ]
        with patch.dict(os.environ), patch.object(self.executor.resources, "build_headless_cmd", return_value=stalled_cmd):
            os.environ.pop("HC_TERMINAL_ID", None)
            handle = self.executor.spawn_worker(self.task(self.repo, readonly=True, name="stalled-headless"))
            res = self.executor.wait_worker(handle)
        self.assertFalse(res["ok"])
        self.assertEqual(res["status"], "QUOTA_EXHAUSTED")
        self.assertEqual(res["failure_domain"], "quota_exhausted")
        self.assertIn("exceeded your current quota", res["error"])

    def test_bulk_cleanup_waits_for_spawning_and_second_cleanup_waits_for_in_progress(self):
        import threading
        import time

        # 1. Second concurrent cleanup_worker waits until the first finishes and does NOT report ok=True early.
        task = self.task(self.repo, readonly=True, name="dup-clean")
        handle = {
            "task": task, "identity": self.executor._identity(task), "branch": None,
            "work_dir": str(self.repo), "round": 1, "host": "local", "remote": False, "tid": "t-dup",
        }
        with self.executor._state_cv:
            self.executor._workers.append(handle)
        entered = threading.Event()
        release = threading.Event()

        def slow_close(_group, _handle):
            entered.set()
            release.wait(5)
            return False

        results: list[dict] = []
        with patch("hflow.v1_driver.close_worker_window_and_terminal", side_effect=slow_close), \
                patch.object(self.executor, "_archive_worker_log", return_value=""):
            t1 = threading.Thread(target=lambda: results.append(self.executor.cleanup_worker(handle)))
            t1.start()
            self.assertTrue(entered.wait(3))
            t2 = threading.Thread(target=lambda: results.append(self.executor.cleanup_worker(handle)))
            t2.start()
            time.sleep(0.05)
            # Second cleanup must still be waiting while first is in progress!
            self.assertTrue(t2.is_alive())
            release.set()
            t1.join(5)
            t2.join(5)
        self.assertEqual(len(results), 2)
        self.assertFalse(results[0]["ok"])
        self.assertFalse(results[1]["ok"])

        # 2. Remote salvage retry occurs during cleanup_worker when initial live-stall kill failed.
        rem_handle = {
            "task": self.task(self.repo, branch="hf-retry-salvage", name="rem-retry"),
            "identity": self.executor._identity(task), "branch": "hf-retry-salvage",
            "work_dir": str(self.repo), "round": 1, "host": "worker-1", "remote": True,
            "remote_namespace": "ns-retry", "remote_slug": "repo", "remote_url": "ssh://hub/repo.git",
            "base_branch": "opc/ns/base", "session_name": "hf-retry", "_salvage_pending": True,
        }
        with self.executor._state_cv:
            self.executor._workers.append(rem_handle)
        order: list[str] = []
        with patch.object(self.executor.remote_tmux, "kill", side_effect=lambda *_: (order.append("kill") or True)), \
                patch.object(self.executor, "_salvage_remote_partial_work", side_effect=lambda *_: (order.append("salvage") or "sha123")), \
                patch.object(self.executor.git_hub, "cleanup_task_branches", side_effect=lambda *_: (order.append("rm_remote") or {"ok": True, "errors": []})):
            rem_res = self.executor.cleanup_worker(rem_handle)
        self.assertTrue(rem_res["ok"], rem_res)
        self.assertEqual(order, ["kill", "salvage", "rm_remote"])

    def test_audit_quota_exhausted_returns_inconclusive_domain(self):
        command = [
            sys.executable, "-c",
            "import sys; sys.stderr.write('You exceeded your current quota\\n'); sys.exit(1)",
        ]
        with patch.object(self.executor.resources, "build_headless_cmd", return_value=command):
            verdict = self.executor.run_audit(str(self.repo), "mock", depth="normal", subject_sha=self.base)
        self.assertIsInstance(verdict, dict)
        self.assertFalse(verdict["passed"])
        self.assertEqual(verdict["decision"], "inconclusive")
        self.assertEqual(verdict["failure_domain"], "quota_exhausted")
        self.assertIn("QUOTA_EXHAUSTED:", verdict["summary"])
        self.assertEqual(self.ledger.list_incidents()[0]["category"], "auth_or_quota")

    def test_audit_zero_exit_valid_verdict_quoting_quota_error_is_not_discarded(self):
        payload = json.dumps({
            "passed": False,
            "decision": False,
            "summary": "Quota detection missed insufficient_quota edge case",
            "defects": ["You exceeded your current quota was misclassified"],
            "evidence_refs": ["src/hflow/resources.py:144"],
        })
        command = [sys.executable, "-c", f"print({payload!r})"]
        with patch.object(self.executor.resources, "build_headless_cmd", return_value=command):
            verdict = self.executor.run_audit(str(self.repo), "mock", depth="normal", subject_sha=self.base)
        self.assertEqual(verdict.decision, "fail")
        self.assertFalse(verdict.passed)
        self.assertIn("insufficient_quota", verdict.summary)

        # Zero exit with unparseable quota error text STILL triggers QUOTA_EXHAUSTED.
        bad_zero = [sys.executable, "-c", "print('You exceeded your current quota')"]
        with patch.object(self.executor.resources, "build_headless_cmd", return_value=bad_zero):
            quota_verdict = self.executor.run_audit(str(self.repo), "mock", depth="normal", subject_sha=self.base)
        self.assertIsInstance(quota_verdict, dict)
        self.assertEqual(quota_verdict["failure_domain"], "quota_exhausted")

    def test_invalid_worktree_fails_and_checkpoint_write_round_trips(self):
        with self.assertRaises(RuntimeError):
            self.executor.create_worktree(str(self.repo), "invalid", source_dir=str(self.repo), base_sha="a" * 40)
        self.assertNotIn("invalid", self.git(self.repo, "branch", "--list"))
        path = self.root / "checkpoint" / "next.json"
        self.assertIsNone(self.executor.read_checkpoint(str(path)))
        self.executor.write_checkpoint(str(path), {"next": "继续"})
        self.assertEqual(self.executor.read_checkpoint(str(path)), {"next": "继续"})


if __name__ == "__main__":
    unittest.main()
