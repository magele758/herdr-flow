"""CLI wiring for post-unit-test UI video verification."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from hflow import cli, ui_verify
from hflow.ui_verify import UiVerifyRunResult
from hflow.contracts import (
    AuditVerdict, CloseoutResult, ExecutionSpec, EXIT_FAILED, EXIT_FORBIDDEN, EXIT_INVALID_INPUT, EXIT_OK,
    SHORTCUT_MODES, UI_TELEMETRY_SUMMARY_TYPE, WorkerIdentity,
)
from hflow.ledger import Ledger


class UiCliTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.home = self.root / "home"
        self.home.mkdir()
        env = patch.dict(os.environ, {
            "HFLOW_LEDGER_DB": str(self.root / "ledger.db"),
            "HFLOW_HOME": str(self.home),
            "HFLOW_SOUND": "0",
        })
        env.start()
        self.addCleanup(env.stop)
        for key in tuple(os.environ):
            if key.startswith("HFLOW_") and key not in ("HFLOW_LEDGER_DB", "HFLOW_HOME", "HFLOW_SOUND"):
                os.environ.pop(key, None)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Closeout Test")
        self.git("config", "user.email", "closeout@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "core.hooksPath", "/dev/null")
        (self.repo / "owned.txt").write_text("base\n", encoding="utf-8")
        self.git("add", ".")
        self.git("commit", "-qm", "base")
        self.head = self.git("rev-parse", "HEAD")
        self.git("checkout", "-qb", "hf-feature")
        spec = ExecutionSpec(
            "task-1", "project", str(self.repo), "测试", "具体描述", target_branch="main",
        )
        self.ledger = Ledger()
        self.ledger.create_run(spec, run_id="run-1", base_sha=self.head, target_ref="main")
        self.ledger.register_attempt(
            "run-1", "task-1", "attempt-1", runner="codex", work_dir=str(self.repo), branch="hf-feature",
        )
        self.identity = WorkerIdentity(True, "run-1", "task-1", "attempt-1", "alice", "worker")

    def git(self, *args):
        return subprocess.run(
            ["git", *args], cwd=self.repo, check=True, capture_output=True, text=True,
        ).stdout.strip()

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

    def save_p0(self):
        self.ledger.save_verdict(AuditVerdict(
            False, True, "codex", "clipped",
            kind="ui_visual", decision="fail", run_id="run-1", subject_sha=self.head,
            findings=[
                {
                    "type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info", "duration_ms": 1000,
                    "console_errors": 0, "page_errors": 0, "failed_requests": 0, "http_5xx": 0,
                },
                {"type": "visual", "severity": "P0", "summary": "button clipped"},
            ],
        ))

    def spec_file(self, payload):
        path = self.root / "spec.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        return str(path)

    def test_worker_guard_blocks_ui_verify_before_side_effects(self):
        cases = [
            ("ui-verify",),
            ("ui-verify", "show", "--run", "run-1"),
            ("ui-verify", "waive", "--run", "run-1", "--reason", "later"),
        ]
        for args in cases:
            with self.subTest(args=args), patch.object(cli, "Ledger") as ledger:
                code, out, err = self.call(*args, worker=True)
                self.assertEqual(code, EXIT_FORBIDDEN)
                self.assertEqual(out, "")
                self.assertIn("ui-verify", err)
                self.assertIn("HFLOW_WORKER=1", err)
                ledger.assert_not_called()

    def test_ui_verify_not_run_show_waive_and_flags(self):
        code, out, err = self.call("ui-verify", "--run", "run-1", "--repo", str(self.repo))
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("NOT_RUN", out)
        payload = self.invoke("ui-verify", "--run", "run-1", "--repo", str(self.repo))
        self.assertEqual(payload["status"], "not_run")
        self.assertEqual(payload["run_id"], "run-1")
        self.assertFalse(payload["blocked"])
        self.assertEqual(self.call("ui-verify", "--run", "missing")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("ui-verify", "--run", "run-1", "--max-duration", "2")[0], EXIT_INVALID_INPUT)

        scenario = self.root / "scenario.json"
        scenario.write_text(json.dumps({"actions": [{"type": "goto", "url": "/"}]}), encoding="utf-8")
        passed = ui_verify.UiVerifyRunResult(
            status="pass", decision="pass", blocked=False, summary="ok", p0_count=0, p1_count=1,
        )
        with patch.object(cli.ui_verify, "run_ui_verification", return_value=passed) as run:
            code, out, err = self.call(
                "ui-verify", "--run", "run-1", "--repo", str(self.repo),
                "--url", "http://127.0.0.1:9", "--dev-server", "python3 -m http.server",
                "--command", "echo ui", "--reviewer", "codex", "--review-mode", "keyframes",
                "--max-duration", "15", "--allow-remote", "--skip-review", "--required",
                "--scenario-file", str(scenario),
            )
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("PASS", out)
        policy = run.call_args.args[0].ui_verify
        self.assertEqual(policy.base_url, "http://127.0.0.1:9")
        self.assertEqual(policy.dev_server_command, "python3 -m http.server")
        self.assertEqual(policy.record_command, "echo ui")
        self.assertEqual(policy.reviewer, "codex")
        self.assertEqual(policy.review_mode, "keyframes")
        self.assertEqual(policy.max_duration_secs, 15)
        self.assertTrue(policy.allow_remote and policy.required)
        self.assertEqual(policy.mode, "always")
        self.assertEqual(policy.scenario["actions"][0]["type"], "goto")
        self.assertEqual(run.call_args.kwargs["run_id"], "run-1")
        self.assertTrue(run.call_args.kwargs["skip_review"])
        self.assertIsNotNone(run.call_args.kwargs["memory"])
        self.assertIsNotNone(run.call_args.kwargs["ledger"])

        blocked = ui_verify.UiVerifyRunResult(status="fail", decision="fail", blocked=True, p0_count=1)
        skipped = ui_verify.UiVerifyRunResult(status="skipped_unavailable", decision="inconclusive", blocked=False)
        idle = ui_verify.UiVerifyRunResult(status="not_run", decision="not_run", blocked=False, reason="non_ui")
        with patch.object(cli.ui_verify, "run_ui_verification", return_value=blocked):
            self.assertEqual(self.call("ui-verify", "--run", "run-1", "--url", "http://127.0.0.1:9")[0], EXIT_FAILED)
        with patch.object(cli.ui_verify, "run_ui_verification", return_value=skipped):
            self.assertEqual(self.call("ui-verify", "--run", "run-1")[0], EXIT_OK)
            self.assertEqual(self.call("ui-verify", "--run", "run-1", "--required")[0], EXIT_FAILED)
        with patch.object(cli.ui_verify, "run_ui_verification", return_value=idle):
            self.assertEqual(self.call("ui-verify", "--run", "run-1", "--required")[0], EXIT_FAILED)
        with patch.object(cli.ui_verify, "run_ui_verification", return_value=passed) as run:
            created = self.invoke("ui-verify", "--repo", str(self.repo), "--url", "http://127.0.0.1:9")
        self.assertTrue(created["run_id"])
        self.assertNotEqual(created["run_id"], "run-1")
        self.assertIsNotNone(Ledger().get_run(created["run_id"]))
        self.assertEqual(run.call_args.kwargs["run_id"], created["run_id"])
        self.assertEqual(Ledger().get_run(created["run_id"])["status"], "planned")

        self.save_p0()
        shown = self.invoke("ui-verify", "show", "--run", "run-1")
        self.assertEqual(shown["state"], "blocked")
        self.assertEqual(shown["p0_count"], 1)
        code, out, err = self.call("ui-verify", "show", "--run", "run-1", "--no-open")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("BLOCKED", out)
        with patch.object(cli.viz_web, "serve_viz_ui", return_value=0) as serve:
            code, out, err = self.call("ui-verify", "show", "--run", "run-1", "--open", "--idle-timeout", "4")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("BLOCKED", out)
        self.assertEqual(serve.call_args.kwargs["run_id"], "run-1")
        self.assertTrue(serve.call_args.kwargs["open_browser"])
        self.assertEqual(serve.call_args.kwargs["idle_timeout_secs"], 4)
        self.assertIn("db_path", serve.call_args.kwargs)
        import inspect
        signature = inspect.signature(cli.viz_web.serve_viz_ui)
        if "media_enabled" in signature.parameters:
            self.assertTrue(serve.call_args.kwargs["media_enabled"])
        if "focus" in signature.parameters:
            self.assertTrue(str(serve.call_args.kwargs["focus"]).startswith("verdict/"))
        self.assertEqual(self.call("ui-verify", "show", "--run", "run-1", "--open", "--no-open")[0], 2)
        self.assertEqual(self.call("ui-verify", "waive", "--run", "run-1", "--reason", " ")[0], EXIT_INVALID_INPUT)
        waived = self.invoke("ui-verify", "waive", "--run", "run-1", "--reason", "known flake", "--sha", self.head)
        self.assertEqual((waived["auditor_runner"], waived["kind"], waived["decision"]), ("human", "ui_visual", "pass"))
        self.assertEqual(self.invoke("ui-verify", "show", "--run", "run-1")["state"], "pass")

    def test_standalone_ui_verify_is_running_only_while_capture_is_live(self):
        seen: dict[str, str] = {}

        def observe(spec, **kwargs):
            del spec
            seen["during"] = Ledger().get_run(kwargs["run_id"])["status"]
            return ui_verify.UiVerifyRunResult(status="pass", decision="pass", blocked=False, summary="ok")

        with patch.object(cli.ui_verify, "run_ui_verification", side_effect=observe):
            created = self.invoke("ui-verify", "--repo", str(self.repo), "--url", "http://127.0.0.1:9")
        self.assertEqual(seen["during"], "running")
        self.assertEqual(Ledger().get_run(created["run_id"])["status"], "planned")

    def test_run_flags_do_not_clobber_spec_file(self):
        raw = {
            "version": "3.0", "repoPath": str(self.repo), "taskId": "opc", "project": "p",
            "formation": "solo", "title": "UI", "description": "keep",
            "uiVerify": {
                "mode": "always", "baseUrl": "http://127.0.0.1:9", "reviewer": "codex",
                "reviewMode": "video", "recordCommand": "echo keep",
            },
        }
        path = self.spec_file(raw)
        with patch.object(cli, "probe_fleet", return_value=[]), \
                patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke("run", "--spec-file", path)
            kept = formation.call_args.args[0].ui_verify
            self.assertEqual(kept.mode, "always")
            self.assertEqual(kept.base_url, "http://127.0.0.1:9")
            self.assertEqual(kept.reviewer, "codex")
            self.assertEqual(kept.review_mode, "video")
            self.assertEqual(kept.record_command, "echo keep")
            self.invoke("pair", "--spec-file", path, "--ui-verify-mode", "off", "--ui-reviewer", "claude")
            changed = formation.call_args.args[0].ui_verify
            self.assertEqual(changed.mode, "off")
            self.assertEqual(changed.reviewer, "claude")
            self.assertEqual(changed.record_command, "echo keep")
            self.assertEqual(changed.base_url, "http://127.0.0.1:9")
            self.invoke("run", "--spec-file", path, "--ui-url", "http://127.0.0.1:10")
            overlaid = formation.call_args.args[0].ui_verify
            self.assertEqual(overlaid.base_url, "http://127.0.0.1:10")
            self.assertEqual(overlaid.record_command, "echo keep")
            self.assertEqual(overlaid.reviewer, "codex")
            self.assertEqual(overlaid.mode, "always")
        snake = self.spec_file({**raw, "uiVerify": None, "ui_verify": raw["uiVerify"]})
        snake_payload = json.loads(Path(snake).read_text(encoding="utf-8"))
        snake_payload.pop("uiVerify")
        Path(snake).write_text(json.dumps(snake_payload), encoding="utf-8")
        with patch.object(cli, "probe_fleet", return_value=[]), \
                patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke("audit", "--spec-file", snake)
            self.assertEqual(formation.call_args.args[0].ui_verify.record_command, "echo keep")
            for mode in SHORTCUT_MODES:
                with self.subTest(mode=mode):
                    self.invoke(mode, "ship", "--repo", str(self.repo), "--ui-reviewer", "codex")
                    spec = formation.call_args.args[0]
                    self.assertEqual((spec.formation, spec.ui_verify.reviewer), (mode, "codex"))
                    self.assertEqual(spec.ui_verify.mode, "auto")
            self.invoke("run", "--prompt", "ship", "--repo", str(self.repo), "--ui-verify", "echo shot")
            spec = formation.call_args.args[0]
            self.assertEqual(spec.ui_verify.record_command, "echo shot")
            self.assertEqual(spec.ui_verify.mode, "always")
            self.invoke("run", "--prompt", "ship", "--repo", str(self.repo), "--ui-verify", "off")
            self.assertEqual(formation.call_args.args[0].ui_verify.mode, "off")
            self.assertEqual(formation.call_args.args[0].ui_verify.record_command, "")

    def test_ui_criteria_and_dual_review_parse_into_policy(self):
        raw = {
            "version": "3.0", "repoPath": str(self.repo), "taskId": "opc", "project": "p",
            "formation": "solo", "title": "UI", "description": "keep",
            "uiVerify": {
                "mode": "always", "baseUrl": "http://127.0.0.1:9", "reviewer": "codex",
                "acceptanceCriteria": ["kept from spec"], "dualReview": True,
            },
        }
        path = self.spec_file(raw)
        with patch.object(cli, "probe_fleet", return_value=[]), \
                patch.object(cli, "FormationOrchestrator") as formation:
            formation.return_value.execute.return_value = {"ok": True}
            self.invoke("run", "--spec-file", path)
            kept = formation.call_args.args[0].ui_verify
            self.assertEqual(kept.acceptance_criteria, ["kept from spec"])
            self.assertTrue(kept.dual_review)
            self.invoke(
                "decompose", "--spec-file", path,
                "--ui-criteria", " button visible ", "--ui-criteria", "",
                "--ui-criteria", "no overflow", "--ui-dual-review",
            )
            overlaid = formation.call_args.args[0].ui_verify
            self.assertEqual(overlaid.acceptance_criteria, ["button visible", "no overflow"])
            self.assertTrue(overlaid.dual_review)
            self.assertEqual(overlaid.base_url, "http://127.0.0.1:9")
            self.assertEqual(overlaid.mode, "always")
            for mode in ("race", "pair", "relay", "audit"):
                with self.subTest(mode=mode):
                    self.invoke(mode, "ship", "--repo", str(self.repo), "--ui-criteria", "readable type", "--ui-dual-review")
                    spec = formation.call_args.args[0]
                    self.assertEqual(spec.formation, mode)
                    self.assertEqual(spec.ui_verify.acceptance_criteria, ["readable type"])
                    self.assertTrue(spec.ui_verify.dual_review)
                    self.assertEqual(spec.ui_verify.mode, "auto")
        with patch.object(ui_verify, "run_ui_verification", return_value=UiVerifyRunResult(status="not_run", reason="non_ui")) as run:
            self.invoke(
                "ui-verify", "--run", "run-1", "--repo", str(self.repo),
                "--ui-criteria", "contrast", "--ui-dual-review",
            )
        policy = run.call_args.args[0].ui_verify
        self.assertEqual(policy.acceptance_criteria, ["contrast"])
        self.assertTrue(policy.dual_review)

    def test_config_set_ui_verify_round_trip(self):
        code, out, err = self.call(
            "config", "set-ui-verify", "--mode", "always", "--reviewer", "codex",
            "--review-mode", "hybrid", "--max-duration", "25", "--block-on", "p1",
        )
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("Saved set_ui_verify", out)
        code, out, err = self.call("config", "show")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("[UI verify] mode=always reviewer=codex review=hybrid max=25s block_on=p1", out)
        saved = json.loads((self.home / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["ui_verify"]["review_mode"], "hybrid")
        data = self.invoke("config", "set-ui-verify", "--mode", "auto", "--block-on", "never")
        self.assertEqual(data["state"]["ui_verify"]["block_on"], "never")
        self.assertEqual(data["state"]["ui_verify"]["mode"], "auto")
        self.assertEqual(self.call("config", "set-ui-verify", "--max-duration", "4")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-ui-verify", "--reset", "--mode", "off")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-ui-verify")[0], EXIT_INVALID_INPUT)
        self.assertEqual(self.call("config", "set-ui-verify", "--reset")[0], EXIT_OK)
        saved = json.loads((self.home / "config.json").read_text(encoding="utf-8"))
        self.assertNotIn("ui_verify", saved)
        data = self.invoke("config", "set-ui-verify", "--dual-review", "--no-cleanup-raw-capture")
        self.assertEqual(data["state"]["ui_verify"]["dual_review"], True)
        self.assertEqual(data["state"]["ui_verify"]["cleanup_raw_capture"], False)
        saved = json.loads((self.home / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["ui_verify"]["dual_review"], True)
        self.assertEqual(saved["ui_verify"]["cleanup_raw_capture"], False)
        data = self.invoke("config", "set-ui-verify", "--no-dual-review", "--cleanup-raw-capture")
        self.assertEqual(data["state"]["ui_verify"]["dual_review"], False)
        self.assertEqual(data["state"]["ui_verify"]["cleanup_raw_capture"], True)
        self.assertEqual(data["state"]["ui_verify"]["mode"], "auto")
        self.assertEqual(self.call("config", "set-ui-verify", "--dual-review", "--no-dual-review")[0], 2)
        code, out, err = self.call("config", "show")
        self.assertIn("[UI verify] mode=auto reviewer=- review=auto max=20s block_on=p0", out)

    def test_closeout_passes_run_scoped_cleanup_ui_fn(self):
        scratch = self.ledger.run_dir("run-1") / "ui-verify"
        scratch.mkdir(parents=True)
        (scratch / "raw.bin").write_bytes(b"raw-capture")
        artifact = self.ledger.run_dir("run-1") / "artifact.json"
        artifact.write_text("{}\n", encoding="utf-8")
        other = self.ledger.run_dir("run-other") / "ui-verify"
        other.mkdir(parents=True)
        (other / "keep.bin").write_bytes(b"other-run")
        probe = self.root / "hflow-ui-probe-orphan"
        probe.mkdir()
        (probe / "frame.png").write_bytes(b"png")
        pub = self.root / "hflow-ui-pub-orphan"
        pub.mkdir()
        self.ledger.update_run_status("run-1", "awaiting_closeout", summary={
            "work_dir": str(self.repo), "branch": "hf-feature", "subject_sha": self.head,
        })
        with patch.object(cli, "run_closeout", return_value=CloseoutResult(True, "manual", "plan_ready")) as closeout, \
                patch.object(cli.prune, "cleanup_orphaned_tmp") as orphan:
            self.invoke("closeout", "--run", "run-1", "--repo", str(self.repo))
            cleanup_ui = closeout.call_args.kwargs["cleanup_ui_fn"]
            self.assertTrue(scratch.is_dir())
            outcome = cleanup_ui()
            orphan.assert_not_called()
        self.assertTrue(outcome["ok"])
        self.assertEqual([Path(path).resolve() for path in outcome["removed"]], [scratch.resolve()])
        self.assertFalse(scratch.exists())
        self.assertTrue(artifact.is_file())
        self.assertTrue((other / "keep.bin").is_file())
        self.assertTrue((probe / "frame.png").is_file())
        self.assertTrue(pub.is_dir())

    def test_prune_json_dry_run_and_worker_exit_3(self):
        home = self.home
        scratch = home / "runs" / "stale" / "ui-verify"
        scratch.mkdir(parents=True)
        (scratch / "frame.bin").write_bytes(b"y" * 2048)
        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}):
            planned = self.invoke("prune", "--no-tmp", "--no-media")
            self.assertTrue(planned["dry_run"])
            self.assertEqual(planned["deleted_count"], 0)
            self.assertGreater(planned["reclaimed_bytes"], 0)
            self.assertTrue((scratch / "frame.bin").is_file())
            code, out, err = self.call("prune", "--json", worker=True)
        self.assertEqual((code, out), (3, ""))
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertIn("prune", err)
        self.assertTrue((scratch / "frame.bin").is_file())

    def test_closeout_and_status_follow_ui_visual(self):
        self.ledger.update_run_status("run-1", "awaiting_closeout", summary={
            "work_dir": str(self.repo), "branch": "hf-feature", "subject_sha": self.head,
        })
        code, out, err = self.call("closeout", "--run", "run-1", "--repo", str(self.repo))
        self.assertEqual(code, EXIT_OK, err)
        self.assertNotIn("UI VERIFY", out)
        self.assertIn("CLOSEOUT [", out)
        code, out, err = self.call("status", "--run", "run-1")
        self.assertNotIn("ui-verify", out)
        self.assertNotIn("ui_verify", self.invoke("status", "--run", "run-1"))

        self.save_p0()
        code, out, err = self.call("status", "--run", "run-1")
        self.assertIn("  ui-verify blocked P0×1 P1×0", out)
        status = self.invoke("status", "--run", "run-1")
        self.assertEqual(status["ui_verify"]["state"], "blocked")
        self.assertEqual(status["ui_verify"]["verdict_id"], self.ledger.list_verdicts("run-1", kind="ui_visual")[-1].verdict_id)

        code, out, err = self.call("closeout", "--run", "run-1", "--repo", str(self.repo))
        self.assertEqual(code, EXIT_OK, err)
        self.assertLess(out.index("UI VERIFY"), out.index("CLOSEOUT ["))
        self.assertIn("BLOCKED", out)
        code, out, err = self.call("closeout", "--run", "run-1", "--repo", str(self.repo), "--json")
        self.assertEqual(code, EXIT_OK, err)
        self.assertFalse(out.startswith("UI VERIFY"))
        plan = json.loads(out)
        self.assertEqual(plan["status"], "plan_ready")
        self.assertTrue(plan["ui_verify"]["blocked"])

        (self.repo / "notes.txt").write_text("pending\n", encoding="utf-8")
        code, out, err = self.call("closeout", "--run", "run-1", "--repo", str(self.repo), "--apply")
        self.assertEqual(code, EXIT_FAILED, err or out)
        self.assertLess(out.index("UI VERIFY"), out.index("CLOSEOUT ["))
        self.assertIn("notes.txt", self.git("status", "--porcelain"))
        self.assertEqual(self.git("rev-parse", "HEAD"), self.head)

        self.invoke("ui-verify", "waive", "--run", "run-1", "--reason", "known flake", "--sha", self.head)
        code, out, err = self.call("status", "--run", "run-1")
        self.assertIn("  ui-verify pass ", out)
        code, out, err = self.call("closeout", "--run", "run-1", "--repo", str(self.repo), "--apply")
        self.assertEqual(code, EXIT_OK, err or out)
        self.assertIn("PASS", out)
        self.assertLess(out.index("UI VERIFY"), out.index("CLOSEOUT ["))
        self.assertNotEqual(self.git("rev-parse", "HEAD"), self.head)

    def test_worker_cannot_forge_ui_visual_verdict(self):
        forged = self.root / "forged-ui-verdict.json"
        forged.write_text(json.dumps({
            "passed": True,
            "verify_passed": True,
            "decision": "pass",
            "kind": "ui_visual",
            "subject_sha": self.head,
            "summary": "forged pass",
        }), encoding="utf-8")
        code, out, err = self.call("verdict", "submit", "--run", "run-1", "--file", str(forged), worker=True)
        self.assertEqual(code, EXIT_FORBIDDEN, err or out)
        self.assertEqual(self.ledger.list_verdicts("run-1", kind="ui_visual"), [])

    def test_ui_verify_direct_video_and_context_flags(self):
        vid = self.root / "demo.webm"
        vid.write_bytes(b"\x00" * 4096)
        tel = self.root / "tel.json"
        tel.write_text(json.dumps({"console_errors": []}), encoding="utf-8")
        passed = ui_verify.UiVerifyRunResult(status="pass", decision="pass", blocked=False, summary="clean")
        with patch.object(cli.ui_verify, "run_ui_verification", return_value=passed) as run:
            code, out, err = self.call(
                "ui-verify", "--run", "run-1", "--repo", str(self.repo),
                "--video", str(vid), "--telemetry", str(tel),
                "--context", "check step 3 popup",
            )
        self.assertEqual(code, EXIT_OK, err)
        policy = run.call_args.args[0].ui_verify
        self.assertEqual(policy.video_path, str(vid))
        self.assertEqual(policy.telemetry_path, str(tel))
        self.assertEqual(policy.context, "check step 3 popup")
        self.assertEqual(policy.mode, "always")


if __name__ == "__main__":
    unittest.main()
