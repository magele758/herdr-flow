"""Offline tests for Koto driver wiring in ui_verify, the CLI and the bundle."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from hflow import cli, ui_verify  # noqa: E402
from hflow.contracts import ExecutionSpec, UiVerifyPolicy  # noqa: E402


def _fake_run(frames: int = 2, **overrides):
    calls: list[dict] = []

    def run(**kwargs):
        calls.append(kwargs)
        out = Path(kwargs["output_dir"])
        paths = []
        for i in range(frames):
            frame = out / "keyframes" / f"frame-{i:04d}.png"
            frame.parent.mkdir(parents=True, exist_ok=True)
            frame.write_bytes(b"\x89PNG\r\n\x1a\n" + b"0" * 16)
            paths.append(str(frame))
        result = {
            "status": "pass",
            "reason": "",
            "report": {"status": "PASS", "overall": "PASS", "cases": []},
            "report_path": "",
            "keyframe_paths": paths,
            "keyframe_displays": [],
            "server_logs": [{
                "source": "app.log",
                "kind": "file",
                "error_count": 1,
                "error_lines": ["ERROR boom"],
                "tail": "ERROR boom",
            }],
            "koto_logs": [],
            "koto_telemetry": {},
            "koto_snapshot": {},
            "koto_url": "",
            "confirm_policy": "fail_closed",
            "confirm_blocked": False,
            "duration_ms": 1234,
            "prompt_path": "",
        }
        result.update(overrides)
        return result

    return run, calls


class CaptureKotoTests(unittest.TestCase):
    def test_captured_with_report_logs_and_frames(self):
        run, calls = _fake_run(
            report_path="koto-report.json",
            prompt_path="koto-prompt.txt",
            koto_url="http://127.0.0.1:8790",
            confirm_policy="fail_closed",
            confirm_blocked=True,
            koto_logs=["turn-1"],
            koto_telemetry={"turns": 1},
            koto_snapshot={"app": "Demo"},
        )
        policy = UiVerifyPolicy(
            mode="always",
            driver="koto",
            koto_prompt="check login",
            context="ctx",
            acceptance_criteria=["login works"],
            server_log_paths=["app.log"],
            server_log_command="echo hi",
            koto_timeout_secs=90,
            koto_url="http://127.0.0.1:8790",
            koto_target_app="DemoApp",
            koto_max_turns=12,
            koto_confirm_policy="fail_closed",
        )
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.koto_driver, "run_koto_capture", run):
            result = ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "out")
            self.assertEqual(result.status, "captured")
            self.assertEqual(result.mode_used, "koto")
            self.assertEqual(result.runner_used, "koto")
            self.assertEqual(len(result.keyframe_paths), 2)
            self.assertEqual(result.telemetry["driver"], "koto")
            self.assertEqual(result.telemetry["koto_status"], "pass")
            self.assertEqual(result.telemetry["agent_status"], "pass")
            self.assertEqual(result.telemetry["agent_report"]["status"], "PASS")
            self.assertEqual(result.telemetry["server_logs"][0]["error_count"], 1)
            self.assertEqual(result.telemetry["koto_report_path"], "koto-report.json")
            self.assertEqual(result.telemetry["koto_prompt_path"], "koto-prompt.txt")
            self.assertEqual(result.telemetry["koto_url"], "http://127.0.0.1:8790")
            self.assertEqual(result.telemetry["koto_confirm_policy"], "fail_closed")
            self.assertTrue(result.telemetry["koto_confirm_blocked"])
            self.assertEqual(result.telemetry["koto_logs"], ["turn-1"])
            self.assertEqual(result.telemetry["koto_telemetry"], {"turns": 1})
            self.assertEqual(result.telemetry["koto_snapshot"], {"app": "Demo"})
            saved = json.loads(Path(result.telemetry_path).read_text())
            self.assertEqual(saved["driver"], "koto")
            self.assertNotIn("koto_keyframe_displays", result.telemetry)
            self.assertNotIn("koto_keyframe_displays", saved)
        call = calls[0]
        self.assertEqual(call["prompt"], "check login")
        self.assertEqual(call["context"], "ctx")
        self.assertEqual(call["criteria"], ["login works"])
        self.assertEqual(call["koto_url"], "http://127.0.0.1:8790")
        self.assertEqual(call["target_app"], "DemoApp")
        self.assertEqual(call["max_turns"], 12)
        self.assertEqual(call["timeout_secs"], 90)
        self.assertEqual(call["confirm_policy"], "fail_closed")
        self.assertEqual(call["server_log_paths"], ["app.log"])
        self.assertEqual(call["server_log_command"], "echo hi")

    def test_keyframe_display_telemetry_preserves_generic_capture(self):
        run, _ = _fake_run(keyframe_displays=[2, None])
        policy = UiVerifyPolicy(mode="always", driver="koto")
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.koto_driver, "run_koto_capture", run):
            result = ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "out")
            saved = json.loads(Path(result.telemetry_path).read_text())
        self.assertEqual(result.status, "captured")
        self.assertEqual(result.telemetry["koto_keyframe_displays"], [2, None])
        self.assertEqual(saved["koto_keyframe_displays"], [2, None])

    def test_keyframe_display_telemetry_follows_rediscovered_and_capped_frames(self):
        run, _ = _fake_run(frames=14)
        displays = [2, 1, None, 1, 2, None, 2, 2, 1, None, 1, 1, 2, None]
        displays_by_name = {f"frame-{index:04d}.png": display for index, display in enumerate(displays)}

        def reverse_driver_order(**kwargs):
            raw = run(**kwargs)
            raw["keyframe_paths"].reverse()
            raw["keyframe_displays"] = list(reversed(displays))
            return raw

        policy = UiVerifyPolicy(mode="always", driver="koto")
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            ui_verify.koto_driver, "run_koto_capture", reverse_driver_order
        ):
            result = ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "out")
            saved = json.loads(Path(result.telemetry_path).read_text())
        names = [Path(path).name for path in result.keyframe_paths]
        self.assertEqual(result.status, "captured")
        self.assertEqual(len(names), 12)
        self.assertEqual(names, sorted(names))
        expected = [displays_by_name[name] for name in names]
        self.assertEqual(result.telemetry["koto_keyframe_displays"], expected)
        self.assertEqual(saved["koto_keyframe_displays"], expected)

    def test_status_mapping(self):
        cases = [
            ({"status": "skipped_unavailable", "reason": "Koto requires loopback"}, "skipped_unavailable", "Koto requires loopback"),
            ({"status": "timeout", "reason": "x"}, "capture_error", "timeout"),
            ({"status": "capture_error", "reason": "launch failed"}, "capture_error", "launch failed"),
            ({"status": "fail"}, "captured", ""),
        ]
        for overrides, status, reason in cases:
            run, _ = _fake_run(**overrides)
            with self.subTest(overrides), tempfile.TemporaryDirectory() as tmp, patch.object(
                ui_verify.koto_driver, "run_koto_capture", run
            ):
                result = ui_verify.capture_ui(
                    UiVerifyPolicy(mode="always", driver="koto"), work_dir=tmp, output_dir=Path(tmp) / "o"
                )
                self.assertEqual((result.status, result.reason), (status, reason))

    def test_timeout_and_capture_error_keep_partial_frames(self):
        for raw_status, reason in (("timeout", "timeout"), ("capture_error", "boom")):
            run, _ = _fake_run(status=raw_status, reason=reason)
            with self.subTest(raw_status), tempfile.TemporaryDirectory() as tmp, patch.object(
                ui_verify.koto_driver, "run_koto_capture", run
            ):
                result = ui_verify.capture_ui(
                    UiVerifyPolicy(mode="always", driver="koto"), work_dir=tmp, output_dir=Path(tmp) / "o"
                )
            self.assertEqual(result.status, "capture_error")
            self.assertTrue(result.partial)
            self.assertTrue(result.keyframe_paths)

    def test_no_frames_is_no_media(self):
        run, _ = _fake_run(frames=0, keyframe_paths=[])
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.koto_driver, "run_koto_capture", run):
            result = ui_verify.capture_ui(
                UiVerifyPolicy(mode="always", driver="koto"), work_dir=tmp, output_dir=Path(tmp) / "o"
            )
        self.assertEqual((result.status, result.reason), ("capture_error", "no_media"))

    def test_prompt_file_overrides_inline_and_missing_is_error(self):
        run, calls = _fake_run()
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.koto_driver, "run_koto_capture", run):
            (Path(tmp) / "p.txt").write_text("from file\n")
            policy = UiVerifyPolicy(
                mode="always", driver="koto", koto_prompt="inline", koto_prompt_file="p.txt"
            )
            ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "o1")
            self.assertEqual(calls[0]["prompt"], "from file")
            bad = UiVerifyPolicy(mode="always", driver="koto", koto_prompt_file="nope.txt")
            result = ui_verify.capture_ui(bad, work_dir=tmp, output_dir=Path(tmp) / "o2")
            self.assertEqual((result.status, result.reason), ("capture_error", "missing_koto_prompt_file"))
            self.assertEqual(len(calls), 1)

    def test_symlink_and_oversize_prompt_file_are_rejected(self):
        run, calls = _fake_run()
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.koto_driver, "run_koto_capture", run):
            real = Path(tmp) / "real.txt"
            real.write_text("secret prompt\n")
            link = Path(tmp) / "link.txt"
            link.symlink_to(real)
            linked = ui_verify.capture_ui(
                UiVerifyPolicy(mode="always", driver="koto", koto_prompt_file="link.txt"),
                work_dir=tmp,
                output_dir=Path(tmp) / "o-link",
            )
            self.assertEqual((linked.status, linked.reason), ("capture_error", "missing_koto_prompt_file"))
            huge = Path(tmp) / "huge.txt"
            huge.write_bytes(b"x" * (256 * 1024 + 1))
            oversize = ui_verify.capture_ui(
                UiVerifyPolicy(mode="always", driver="koto", koto_prompt_file="huge.txt"),
                work_dir=tmp,
                output_dir=Path(tmp) / "o-huge",
            )
            self.assertEqual((oversize.status, oversize.reason), ("capture_error", "missing_koto_prompt_file"))
            self.assertEqual(calls, [])

    def test_koto_never_routes_to_remote_or_playwright(self):
        run, _ = _fake_run()
        policy = UiVerifyPolicy(mode="always", driver="koto", capture_host="gpu-box")
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.koto_driver, "run_koto_capture", run), \
                patch.object(ui_verify, "_capture_remote") as remote, patch.object(ui_verify, "_capture_mode_b") as mode_b, \
                patch.object(ui_verify.skydive_driver, "run_skydive_capture") as sky:
            result = ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "o")
        self.assertEqual(result.status, "captured")
        remote.assert_not_called()
        mode_b.assert_not_called()
        sky.assert_not_called()

    def test_default_driver_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.koto_driver, "run_koto_capture") as koto, \
                patch.object(ui_verify, "_capture_mode_b") as mode_b:
            mode_b.return_value = ui_verify.UiCaptureResult(status="captured")
            ui_verify.capture_ui(UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:1"), work_dir=tmp, output_dir=tmp)
        koto.assert_not_called()
        mode_b.assert_called_once()

    def test_classify_explicit_and_telemetry_promotion(self):
        decision = ui_verify.classify_ui_task(
            UiVerifyPolicy(driver="koto"), changed_files=["README.md"], user_cfg={"mode": "auto"}
        )
        self.assertTrue(decision.should_run)
        self.assertEqual(decision.reason, "explicit")
        capture = ui_verify.UiCaptureResult(status="captured", telemetry={
            "driver": "koto",
            "koto_status": "fail",
            "agent_status": "fail",
            "server_logs": [{"error_count": 2}],
        })
        blocking, advisory = ui_verify._promote_telemetry(capture, UiVerifyPolicy())
        self.assertEqual([b["category"] for b in blocking], ["koto_report_failed"])
        self.assertEqual(blocking[0]["severity"], "P0")
        self.assertEqual(blocking[0]["summary"], "Koto reported FAIL/BLOCKED")
        self.assertEqual(blocking[0]["source"], "agent_report")
        self.assertEqual([a["category"] for a in advisory], ["server_log_error"])
        self.assertEqual(advisory[0]["severity"], "P1")
        self.assertEqual(advisory[0]["summary"], "server log errors during Koto capture")
        summary = ui_verify._telemetry_summary(capture)
        self.assertEqual(summary["driver"], "koto")
        self.assertEqual(summary["koto_status"], "fail")
        self.assertEqual(summary["agent_status"], "fail")
        self.assertEqual(summary["server_log_errors"], 2)
        sky = ui_verify._skydive_summary({
            "driver": "skydive", "skydive_status": "pass", "server_logs": [{"error_count": 1}],
        })
        self.assertEqual(set(sky), {"driver", "skydive_status", "server_log_errors"})

    def test_promote_from_agent_report_overall_and_blocked(self):
        capture = ui_verify.UiCaptureResult(status="captured", telemetry={
            "driver": "koto",
            "koto_status": "pass",
            "agent_status": "pass",
            "agent_report": {"overall": "BLOCKED"},
        })
        blocking, advisory = ui_verify._promote_telemetry(capture, UiVerifyPolicy())
        self.assertEqual([b["category"] for b in blocking], ["koto_report_failed"])
        self.assertEqual(advisory, [])

    def test_run_ui_verification_skip_review(self):
        run, _ = _fake_run()
        policy = UiVerifyPolicy(mode="always", driver="koto", fail_fast_on_telemetry=True, required=True)
        saved: list = []

        class _Ledger:
            def save_verify_result(self, run_id, task_id, attempt_id, result):
                saved.append(result)

        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.koto_driver, "run_koto_capture", run):
            result = ui_verify.run_ui_verification(
                policy,
                work_dir=tmp,
                run_dir=tmp,
                skip_review=True,
                ledger=_Ledger(),
                run_id="run-koto",
                task_id="task-koto",
                attempt_id="att-koto",
            )
        self.assertEqual(result.capture["mode_used"], "koto")
        self.assertEqual(result.decision, "pass")
        self.assertEqual(saved[0].command, "koto")

    def test_format_ui_verify_block_includes_koto_driver(self):
        passed = ui_verify.format_ui_verify_block({
            "state": "pass",
            "p0_count": 0,
            "p1_count": 0,
            "video_name": "capture.webm",
            "duration_ms": 1000,
            "telemetry": {"driver": "koto", "koto_status": "pass", "console_errors": 0, "page_errors": 0, "http_5xx": 0},
        }, run_id="run-1")
        self.assertIn("PASS", passed)
        self.assertIn("koto pass", passed)
        blocked = ui_verify.format_ui_verify_block({
            "state": "blocked",
            "p0_count": 1,
            "p1_count": 0,
            "telemetry": {
                "driver": "koto",
                "koto_status": "fail",
                "console_errors": 0,
                "page_errors": 0,
                "failed_requests": 0,
                "http_5xx": 0,
            },
        }, run_id="run-1")
        self.assertIn("BLOCKED", blocked)
        self.assertIn("telemetry", blocked)
        self.assertIn("koto fail", blocked)
        plain = ui_verify.format_ui_verify_block({
            "state": "pass",
            "p0_count": 0,
            "p1_count": 0,
            "video_name": "capture.webm",
        }, run_id="run-1")
        self.assertNotIn("koto", plain)


class CliTests(unittest.TestCase):
    def parse(self, *argv: str):
        parser = cli.build_parser()
        return parser.parse_args(["ui-verify", *argv])

    def test_flags_build_policy(self):
        args = self.parse(
            "--driver", "koto",
            "--koto-prompt", "go",
            "--koto-url", "http://127.0.0.1:8790",
            "--koto-target-app", "DemoApp",
            "--koto-max-turns", "20",
            "--koto-timeout", "120",
            "--koto-confirm-policy", "fail_closed",
            "--server-log", "a.log",
            "--server-log", "b.log",
            "--server-log-command", "tail x",
        )
        policy = cli._ui_cli_policy(UiVerifyPolicy(), args)
        self.assertEqual(policy.driver, "koto")
        self.assertEqual(policy.koto_prompt, "go")
        self.assertEqual(policy.koto_url, "http://127.0.0.1:8790")
        self.assertEqual(policy.koto_target_app, "DemoApp")
        self.assertEqual(policy.koto_max_turns, 20)
        self.assertEqual(policy.koto_timeout_secs, 120)
        self.assertEqual(policy.koto_confirm_policy, "fail_closed")
        self.assertEqual(policy.server_log_paths, ["a.log", "b.log"])
        self.assertEqual(policy.server_log_command, "tail x")
        self.assertEqual((policy.mode, policy.enabled), ("always", True))

    def test_prompt_implies_driver(self):
        policy = cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--koto-prompt-file", "p.txt"))
        self.assertEqual((policy.driver, policy.koto_prompt_file), ("koto", "p.txt"))
        inline = cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--koto-prompt", "go"))
        self.assertEqual((inline.driver, inline.koto_prompt), ("koto", "go"))

    def test_prompt_file_overrides_inline_on_capture(self):
        args = self.parse("--koto-prompt", "inline", "--koto-prompt-file", "p.txt")
        policy = cli._ui_cli_policy(UiVerifyPolicy(), args)
        self.assertEqual(policy.driver, "koto")
        self.assertEqual(policy.koto_prompt, "inline")
        self.assertEqual(policy.koto_prompt_file, "p.txt")

    def test_conflict_range_and_ssrf_errors(self):
        with self.assertRaises(ValueError):
            cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--driver", "koto", "--koto-timeout", "5"))
        with self.assertRaises(ValueError):
            cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--driver", "koto", "--koto-max-turns", "0"))
        with self.assertRaises(ValueError):
            cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--driver", "koto", "--koto-max-turns", "201"))
        with self.assertRaises(ValueError):
            cli._ui_cli_policy(
                UiVerifyPolicy(), self.parse("--driver", "koto", "--koto-url", "http://example.invalid:8790")
            )
        with self.assertRaises(ValueError):
            cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--driver", "skydive", "--koto-prompt", "go"))
        with self.assertRaises(ValueError):
            cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--driver", "koto", "--skydive-prompt", "go"))
        with self.assertRaises(ValueError):
            cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--skydive-prompt", "sky", "--koto-prompt", "koto"))
        with self.assertRaises(SystemExit), patch("sys.stderr"):
            self.parse("--driver", "nope")
        with self.assertRaises(SystemExit), patch("sys.stderr"):
            self.parse("--koto-confirm-policy", "open")

    def test_help_mentions_koto(self):
        parser = cli.build_parser()
        ui = parser._subparsers._group_actions[0].choices["ui-verify"]
        driver_action = next(action for action in ui._actions if "--driver" in action.option_strings)
        self.assertIn("koto（本机 Koto 桌面 E2E，无额度限制）", driver_action.help)

    def test_no_flags_keeps_policy(self):
        base = UiVerifyPolicy()
        self.assertIs(cli._ui_cli_policy(base, self.parse()), base)


class ContractTests(unittest.TestCase):
    def test_koto_policy_round_trip(self):
        policy = UiVerifyPolicy.from_dict({
            "driver": "koto",
            "kotoPrompt": "Check desktop dialog",
            "kotoPromptFile": "scripts/koto.md",
            "kotoUrl": "http://127.0.0.1:8790",
            "kotoTargetApp": "DemoApp",
            "kotoMaxTurns": 16,
            "kotoTimeoutSecs": 420,
            "kotoConfirmPolicy": "fail_closed",
        })
        self.assertEqual(policy.driver, "koto")
        self.assertEqual(policy.koto_prompt, "Check desktop dialog")
        self.assertEqual(policy.koto_prompt_file, "scripts/koto.md")
        self.assertEqual(policy.koto_url, "http://127.0.0.1:8790")
        self.assertEqual(policy.koto_target_app, "DemoApp")
        self.assertEqual(policy.koto_max_turns, 16)
        self.assertEqual(policy.koto_timeout_secs, 420)
        self.assertEqual(policy.koto_confirm_policy, "fail_closed")
        serialized = policy.to_dict()
        self.assertEqual(serialized["driver"], "koto")
        self.assertEqual(serialized["koto_prompt"], "Check desktop dialog")
        reloaded = UiVerifyPolicy.from_dict(policy.to_dict())
        self.assertEqual(reloaded.driver, policy.driver)
        self.assertEqual(reloaded.koto_prompt, policy.koto_prompt)
        self.assertEqual(reloaded.koto_url, policy.koto_url)
        spec = ExecutionSpec.from_dict({
            "taskId": "task-koto-1",
            "project": "demo",
            "repoPath": ".",
            "title": "Koto E2E",
            "description": "Test Koto contract round-trip",
            "uiVerify": {
                "uiDriver": "koto",
                "kotoPrompt": "Check desktop dialog",
                "kotoTimeoutSecs": 420,
                "kotoUrl": "http://127.0.0.1:8790",
            },
        })
        spec_dict = spec.to_dict()
        self.assertIn("ui_verify", spec_dict)
        reloaded_spec = ExecutionSpec.from_dict(spec_dict)
        self.assertEqual(reloaded_spec.ui_verify.driver, "koto")
        self.assertEqual(reloaded_spec.ui_verify.koto_prompt, spec.ui_verify.koto_prompt)
        self.assertEqual(reloaded_spec.ui_verify.koto_timeout_secs, spec.ui_verify.koto_timeout_secs)
        self.assertEqual(reloaded_spec.ui_verify.koto_url, spec.ui_verify.koto_url)


class BundleTests(unittest.TestCase):
    def test_koto_driver_bundled_before_users(self):
        import build

        mods = list(build.MODULES)
        self.assertIn("desktop_e2e", mods)
        self.assertIn("koto_driver", mods)
        self.assertLess(mods.index("desktop_e2e"), mods.index("ui_verify"))
        self.assertLess(mods.index("koto_driver"), mods.index("ui_verify"))
        _bundle, manifest, _ = build.make_bundle()
        self.assertIn("koto_driver", manifest["modules"])
        self.assertIn("desktop_e2e", manifest["modules"])


class CheckRegistryTests(unittest.TestCase):
    def test_l0_registers_koto_suites_after_skydive(self):
        import check

        names = list(check.TIERS["l0"])
        sky = names.index("tests.test_ui_verify_skydive")
        self.assertEqual(
            names[sky + 1:sky + 4],
            ["tests.test_koto_driver", "tests.test_ui_verify_koto", "tests.test_ui_review_koto"],
        )


class AuditRegressionTests(unittest.TestCase):
    def test_vlm_pass_cannot_bypass_koto_confirm_blocked_gate(self):
        run, _ = _fake_run(
            status="blocked",
            confirm_blocked=True,
            reason="Fail-closed policy blocked Koto confirmation",
            report={"overall": "BLOCKED", "status": "BLOCKED", "summary": "Denied pendingConfirm"},
        )
        policy = UiVerifyPolicy(mode="always", driver="koto", on_fail="block", block_on="p0")
        vlm_pass = ui_verify.ui_review.VlmReviewResult(decision="pass", summary="looks fine visually")
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(ui_verify.koto_driver, "run_koto_capture", run), \
                patch.object(ui_verify.ui_review, "run_vlm_review", return_value=vlm_pass):
            result = ui_verify.run_ui_verification(policy, work_dir=tmp, run_dir=tmp, skip_review=False)
        self.assertEqual(result.decision, "fail")
        self.assertTrue(result.blocked)
        self.assertGreaterEqual(result.p0_count, 1)
        self.assertTrue(any(f.get("category") == "koto_confirm_blocked" for f in result.blocking_p0))

    def test_prompt_file_inside_symlinked_directory_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as outside:
            secret_prompt = Path(outside) / "prompt.txt"
            secret_prompt.write_text("secret prompt", encoding="utf-8")
            (Path(tmp) / "linked_dir").symlink_to(Path(outside))
            policy = UiVerifyPolicy(mode="always", driver="koto", koto_prompt_file="linked_dir/prompt.txt")
            prompt, err = ui_verify._koto_prompt(policy, tmp)
            self.assertEqual((prompt, err), ("", "missing_koto_prompt_file"))

    def test_positional_ui_verify_policy_server_log_fields_stay_backward_compatible(self):
        from dataclasses import fields

        names = [f.name for f in fields(UiVerifyPolicy)]
        self.assertEqual(names[names.index("skydive_timeout_secs") + 1], "server_log_paths")
        self.assertEqual(names[names.index("skydive_timeout_secs") + 2], "server_log_command")

    def test_koto_confirm_blocked_forces_block_under_warn_never_skip_review_and_closeout(self):
        from hflow.contracts import AuditVerdict

        for on_fail, block_on, skip_review in (
            ("warn", "p0", False),
            ("block", "never", False),
            ("warn", "never", True),
        ):
            with self.subTest(on_fail=on_fail, block_on=block_on, skip_review=skip_review):
                run, _ = _fake_run(
                    status="blocked",
                    confirm_blocked=True,
                    reason="Fail-closed policy blocked Koto confirmation",
                    report={"overall": "BLOCKED", "status": "BLOCKED", "summary": "Denied pendingConfirm"},
                )
                policy = UiVerifyPolicy(mode="always", driver="koto", on_fail=on_fail, block_on=block_on)
                vlm_pass = ui_verify.ui_review.VlmReviewResult(decision="pass", summary="looks fine visually")
                with tempfile.TemporaryDirectory() as tmp, \
                        patch.object(ui_verify.koto_driver, "run_koto_capture", run), \
                        patch.object(ui_verify.ui_review, "run_vlm_review", return_value=vlm_pass):
                    result = ui_verify.run_ui_verification(policy, work_dir=tmp, run_dir=tmp, skip_review=skip_review)
                self.assertEqual(result.decision, "fail")
                self.assertTrue(result.blocked)
                self.assertTrue(any(f.get("category") == "koto_confirm_blocked" for f in result.blocking_p0))

                stored = AuditVerdict(
                    passed=False,
                    verify_passed=True,
                    auditor_runner="ui_verify",
                    summary="UI visual: P0x1",
                    kind="ui_visual",
                    decision="fail",
                    run_id="run-1",
                    task_id="t1",
                    attempt_id="a1",
                    subject_sha="abc123",
                    findings=list(result.blocking_p0),
                )
                state, blocked, _reason = ui_verify._evaluate_existing(
                    stored,
                    block_on=block_on,
                    head_sha="abc123",
                    on_fail=on_fail,
                )
                self.assertEqual(state, "blocked")
                self.assertTrue(blocked)

    def test_prompt_file_through_symlink_ancestor_above_work_dir_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as outside:
            outside_work = Path(outside) / "nested" / "work"
            outside_work.mkdir(parents=True)
            (outside_work / "prompt.txt").write_text("escaped prompt", encoding="utf-8")
            linked_root = Path(tmp) / "linked_root"
            linked_root.symlink_to(Path(outside))
            work_dir = linked_root / "nested" / "work"
            policy = UiVerifyPolicy(mode="always", driver="koto", koto_prompt_file="prompt.txt")
            prompt, err = ui_verify._koto_prompt(policy, str(work_dir))
            self.assertEqual((prompt, err), ("", "missing_koto_prompt_file"))

    def test_capture_koto_rejects_symlink_output_dir_without_mkdir_or_telemetry_write(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as outside:
            outside_dir = Path(outside)
            link_dir = Path(tmp) / "linked_out"
            link_dir.symlink_to(outside_dir)
            target_out = link_dir / "nested_capture"
            policy = UiVerifyPolicy(mode="always", driver="koto", koto_prompt="hello")
            with patch.object(ui_verify.koto_driver, "run_koto_capture", side_effect=AssertionError("must not run")):
                cap = ui_verify._capture_koto(policy, work_dir=tmp, output_dir=target_out)
            self.assertEqual(cap.status, "capture_error")
            self.assertIn("unsafe_output", cap.reason)
            self.assertFalse((outside_dir / "nested_capture").exists())
            self.assertEqual(cap.telemetry_path, "")

            # Also verify driver-returned unsafe_output does not write telemetry.json.
            safe_out = Path(tmp) / "safe_out"
            unsafe_raw = {"status": "capture_error", "reason": "unsafe_output: symlink path rejected", "duration_ms": 5}
            with patch.object(ui_verify.koto_driver, "run_koto_capture", return_value=unsafe_raw):
                cap2 = ui_verify._capture_koto(policy, work_dir=tmp, output_dir=safe_out)
            self.assertEqual(cap2.status, "capture_error")
            self.assertIn("unsafe_output", cap2.reason)
            self.assertFalse((safe_out / "telemetry.json").exists())

    def test_redact_text_handles_apostrophe_in_double_quoted_json_secret(self):
        secret = "fixture'apostrophe-ui-verify"
        out = ui_verify.redact_text(f'{{"clientSecret": "{secret}"}}')
        self.assertNotIn(secret, out)
        self.assertIn("<REDACTED>", out)

    def test_formation_ui_verify_gate_preserves_koto_confirm_block_under_warn(self):
        from hflow import formations

        payload = {
            "status": "fail",
            "decision": "fail",
            "blocked": True,
            "reason": "Koto fail-closed policy blocked a confirmation prompt",
            "p0_count": 1,
            "blocking_p0": [{"severity": "P0", "category": "koto_confirm_blocked"}],
            "capture": {"telemetry": {"driver": "koto", "koto_confirm_blocked": True}},
        }
        gate = formations._ui_verify_gate(payload, blocked=False)
        self.assertTrue(gate["blocked"])
        self.assertEqual(gate["state"], "blocked")

    def test_run_ui_verification_with_symlink_run_dir_writes_nothing_through_symlink(self):
        from hflow.contracts import AuditVerdict

        class _FakeMemory:
            def __init__(self) -> None:
                self.published_files: list[str] = []

            def publish_artifact(self, _run_id, _task_id, _attempt_id, *, base_sha, subject_sha, files):
                self.published_files.extend(str(p) for _kind, p in files)
                return type("M", (), {"manifest_id": "man-1"})()

            def submit_verdict(self, verdict: AuditVerdict):
                return True, verdict

        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as victim_raw:
            victim = Path(victim_raw)
            symlink_run_dir = Path(tmp) / "linked_run"
            symlink_run_dir.symlink_to(victim)
            mem = _FakeMemory()
            policy = UiVerifyPolicy(mode="always", driver="koto", koto_prompt="check")
            result = ui_verify.run_ui_verification(
                policy,
                work_dir=tmp,
                run_dir=symlink_run_dir,
                memory=mem,
                run_id="run-symlink",
                task_id="t1",
                attempt_id="a1",
                skip_review=True,
            )
            self.assertEqual(result.status, "capture_error")
            self.assertIn("unsafe_output", result.capture.get("reason", ""))
            self.assertEqual(list(victim.iterdir()), [])
            for path_str in mem.published_files:
                self.assertFalse(Path(path_str).resolve().is_relative_to(victim.resolve()))

    def test_telemetry_write_oserror_preserves_koto_confirm_blocked_under_warn(self):
        run, _ = _fake_run(
            status="blocked",
            confirm_blocked=True,
            reason="Fail-closed policy blocked Koto confirmation",
            report={"overall": "BLOCKED", "status": "BLOCKED", "summary": "Denied pendingConfirm"},
        )
        policy = UiVerifyPolicy(mode="always", driver="koto", on_fail="warn", block_on="never")
        real_write = ui_verify._write_private

        def fail_telemetry_write(path: Path, content: str) -> None:
            if path.name == "telemetry.json":
                raise OSError("disk full")
            real_write(path, content)

        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(ui_verify.koto_driver, "run_koto_capture", run), \
                patch.object(ui_verify, "_write_private", side_effect=fail_telemetry_write):
            result = ui_verify.run_ui_verification(policy, work_dir=tmp, run_dir=tmp, skip_review=True)
        self.assertEqual(result.decision, "fail")
        self.assertTrue(result.blocked)
        self.assertTrue(any(f.get("category") == "koto_confirm_blocked" for f in result.blocking_p0))

    def test_symlink_run_dir_rejected_for_custom_and_skydive_and_destination_nofollow(self):
        with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as victim_raw:
            victim = Path(victim_raw)
            symlink_run_dir = Path(tmp) / "linked_run"
            symlink_run_dir.symlink_to(victim)
            for policy in (
                UiVerifyPolicy(mode="always", record_command="echo should-not-run"),
                UiVerifyPolicy(mode="always", driver="skydive", skydive_prompt="check"),
            ):
                with self.subTest(driver=policy.driver, cmd=policy.record_command):
                    result = ui_verify.run_ui_verification(policy, work_dir=tmp, run_dir=symlink_run_dir, skip_review=True)
                    self.assertEqual(result.status, "capture_error")
                    self.assertIn("unsafe_output", result.capture.get("reason", ""))
                    self.assertEqual(list(victim.iterdir()), [])

            # Destination symlink telemetry.json inside a real scratch dir must be refused.
            scratch = Path(tmp) / "scratch"
            scratch.mkdir()
            target_file = victim / "precious.txt"
            target_file.write_text("untouched", encoding="utf-8")
            (scratch / "telemetry.json").symlink_to(target_file)
            with self.assertRaises(OSError):
                ui_verify._write_private(scratch / "telemetry.json", "{}")
            self.assertEqual(target_file.read_text(encoding="utf-8"), "untouched")

    def test_skydive_prompt_allows_regular_relative_parent_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "prompt.txt").write_text("parent prompt content", encoding="utf-8")
            sub = root / "src"
            sub.mkdir()
            policy = UiVerifyPolicy(mode="always", driver="skydive", skydive_prompt_file="../prompt.txt")
            prompt, err = ui_verify._skydive_prompt(policy, str(sub))
            self.assertEqual((prompt, err), ("parent prompt content", ""))


if __name__ == "__main__":
    unittest.main()
