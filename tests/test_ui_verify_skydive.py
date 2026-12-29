"""Offline tests for Skydive driver wiring in ui_verify, the CLI and the bundle."""

from __future__ import annotations

import argparse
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
from hflow.contracts import UiVerifyPolicy  # noqa: E402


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
            "status": "pass", "reason": "", "report": {"status": "PASS", "cases": []},
            "report_path": "", "keyframe_paths": paths,
            "server_logs": [{"source": "app.log", "kind": "file", "error_count": 1, "error_lines": ["ERROR boom"], "tail": "ERROR boom"}],
            "duration_ms": 1234, "prompt_path": "",
        }
        result.update(overrides)
        return result

    return run, calls


class CaptureSkydiveTests(unittest.TestCase):
    def test_captured_with_report_logs_and_frames(self):
        run, calls = _fake_run()
        policy = UiVerifyPolicy(
            mode="always", driver="skydive", skydive_prompt="check login", context="ctx",
            acceptance_criteria=["login works"], server_log_paths=["app.log"],
            server_log_command="echo hi", skydive_timeout_secs=90,
        )
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.skydive_driver, "run_skydive_capture", run):
            result = ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "out")
            self.assertEqual(result.status, "captured")
            self.assertEqual(result.mode_used, "skydive")
            self.assertEqual(len(result.keyframe_paths), 2)
            self.assertEqual(result.telemetry["driver"], "skydive")
            self.assertEqual(result.telemetry["skydive_report"]["status"], "PASS")
            self.assertEqual(result.telemetry["server_logs"][0]["error_count"], 1)
            saved = json.loads(Path(result.telemetry_path).read_text())
            self.assertEqual(saved["driver"], "skydive")
            self.assertNotIn("skydive_keyframe_displays", result.telemetry)
            self.assertNotIn("skydive_keyframe_displays", saved)
        call = calls[0]
        self.assertEqual(call["prompt"], "check login")
        self.assertEqual(call["context"], "ctx")
        self.assertEqual(call["criteria"], ["login works"])
        self.assertEqual(call["server_log_paths"], ["app.log"])
        self.assertEqual(call["server_log_command"], "echo hi")
        self.assertEqual(call["timeout_secs"], 90)

    def test_keyframe_display_telemetry_preserves_generic_capture(self):
        run, _ = _fake_run(keyframe_displays=[2, None])
        policy = UiVerifyPolicy(mode="always", driver="skydive")
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.skydive_driver, "run_skydive_capture", run):
            result = ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "out")
            saved = json.loads(Path(result.telemetry_path).read_text())
        self.assertEqual(result.status, "captured")
        self.assertEqual(result.telemetry["skydive_keyframe_displays"], [2, None])
        self.assertEqual(saved["skydive_keyframe_displays"], [2, None])

    def test_keyframe_display_telemetry_follows_rediscovered_and_capped_frames(self):
        run, _ = _fake_run(frames=14)
        displays = [2, 1, None, 1, 2, None, 2, 2, 1, None, 1, 1, 2, None]
        displays_by_name = {f"frame-{index:04d}.png": display for index, display in enumerate(displays)}

        def reverse_driver_order(**kwargs):
            raw = run(**kwargs)
            raw["keyframe_paths"].reverse()
            raw["keyframe_displays"] = list(reversed(displays))
            return raw

        policy = UiVerifyPolicy(mode="always", driver="skydive")
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            ui_verify.skydive_driver, "run_skydive_capture", reverse_driver_order
        ):
            result = ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "out")
            saved = json.loads(Path(result.telemetry_path).read_text())
        names = [Path(path).name for path in result.keyframe_paths]
        self.assertEqual(result.status, "captured")
        self.assertEqual(len(names), 12)
        self.assertEqual(names, sorted(names))
        expected = [displays_by_name[name] for name in names]
        self.assertEqual(result.telemetry["skydive_keyframe_displays"], expected)
        self.assertEqual(saved["skydive_keyframe_displays"], expected)

    def test_status_mapping(self):
        cases = [
            ({"status": "skipped_unavailable", "reason": "Skydive requires macOS"}, "skipped_unavailable", "Skydive requires macOS"),
            ({"status": "timeout", "reason": "x"}, "capture_error", "timeout"),
            ({"status": "capture_error", "reason": "launch failed"}, "capture_error", "launch failed"),
            ({"status": "fail"}, "captured", ""),
        ]
        for overrides, status, reason in cases:
            run, _ = _fake_run(**overrides)
            with self.subTest(overrides), tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.skydive_driver, "run_skydive_capture", run):
                result = ui_verify.capture_ui(UiVerifyPolicy(mode="always", driver="skydive"), work_dir=tmp, output_dir=Path(tmp) / "o")
                self.assertEqual((result.status, result.reason), (status, reason))

    def test_no_frames_is_no_media(self):
        run, _ = _fake_run(frames=0, keyframe_paths=[])
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.skydive_driver, "run_skydive_capture", run):
            result = ui_verify.capture_ui(UiVerifyPolicy(mode="always", driver="skydive"), work_dir=tmp, output_dir=Path(tmp) / "o")
        self.assertEqual((result.status, result.reason), ("capture_error", "no_media"))

    def test_prompt_file_overrides_inline_and_missing_is_error(self):
        run, calls = _fake_run()
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.skydive_driver, "run_skydive_capture", run):
            (Path(tmp) / "p.txt").write_text("from file\n")
            policy = UiVerifyPolicy(mode="always", driver="skydive", skydive_prompt="inline", skydive_prompt_file="p.txt")
            ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "o1")
            self.assertEqual(calls[0]["prompt"], "from file")
            bad = UiVerifyPolicy(mode="always", driver="skydive", skydive_prompt_file="nope.txt")
            result = ui_verify.capture_ui(bad, work_dir=tmp, output_dir=Path(tmp) / "o2")
            self.assertEqual((result.status, result.reason), ("capture_error", "missing_skydive_prompt_file"))
            self.assertEqual(len(calls), 1)

    def test_skydive_never_routes_to_remote_or_playwright(self):
        run, _ = _fake_run()
        policy = UiVerifyPolicy(mode="always", driver="skydive", capture_host="gpu-box")
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.skydive_driver, "run_skydive_capture", run), \
                patch.object(ui_verify, "_capture_remote") as remote, patch.object(ui_verify, "_capture_mode_b") as mode_b:
            result = ui_verify.capture_ui(policy, work_dir=tmp, output_dir=Path(tmp) / "o")
        self.assertEqual(result.status, "captured")
        remote.assert_not_called()
        mode_b.assert_not_called()

    def test_default_driver_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.skydive_driver, "run_skydive_capture") as sky, \
                patch.object(ui_verify, "_capture_mode_b") as mode_b:
            mode_b.return_value = ui_verify.UiCaptureResult(status="captured")
            ui_verify.capture_ui(UiVerifyPolicy(mode="always", base_url="http://127.0.0.1:1"), work_dir=tmp, output_dir=tmp)
        sky.assert_not_called()
        mode_b.assert_called_once()

    def test_classify_explicit_and_telemetry_promotion(self):
        decision = ui_verify.classify_ui_task(UiVerifyPolicy(driver="skydive"), changed_files=["README.md"], user_cfg={"mode": "auto"})
        self.assertTrue(decision.should_run)
        capture = ui_verify.UiCaptureResult(status="captured", telemetry={
            "driver": "skydive", "skydive_status": "fail",
            "server_logs": [{"error_count": 2}],
        })
        blocking, advisory = ui_verify._promote_telemetry(capture, UiVerifyPolicy())
        self.assertEqual([b["category"] for b in blocking], ["skydive_report_failed"])
        self.assertEqual([a["category"] for a in advisory], ["server_log_error"])
        summary = ui_verify._telemetry_summary(capture)
        self.assertEqual((summary["driver"], summary["server_log_errors"]), ("skydive", 2))

    def test_run_ui_verification_skip_review(self):
        run, _ = _fake_run()
        policy = UiVerifyPolicy(mode="always", driver="skydive", fail_fast_on_telemetry=True)
        with tempfile.TemporaryDirectory() as tmp, patch.object(ui_verify.skydive_driver, "run_skydive_capture", run):
            result = ui_verify.run_ui_verification(policy, work_dir=tmp, run_dir=tmp, skip_review=True)
        self.assertEqual(result.capture["mode_used"], "skydive")
        self.assertEqual(result.decision, "pass")


class CliTests(unittest.TestCase):
    def parse(self, *argv: str):
        parser = cli.build_parser()
        return parser.parse_args(["ui-verify", *argv])

    def test_flags_build_policy(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = self.parse(
                "--driver", "skydive", "--skydive-prompt", "go", "--skydive-timeout", "120",
                "--server-log", "a.log", "--server-log", "b.log", "--server-log-command", "tail x",
            )
            policy = cli._ui_cli_policy(UiVerifyPolicy(), args)
        self.assertEqual(policy.driver, "skydive")
        self.assertEqual(policy.skydive_prompt, "go")
        self.assertEqual(policy.skydive_timeout_secs, 120)
        self.assertEqual(policy.server_log_paths, ["a.log", "b.log"])
        self.assertEqual(policy.server_log_command, "tail x")
        self.assertEqual((policy.mode, policy.enabled), ("always", True))

    def test_prompt_implies_driver(self):
        policy = cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--skydive-prompt-file", "p.txt"))
        self.assertEqual((policy.driver, policy.skydive_prompt_file), ("skydive", "p.txt"))

    def test_bad_timeout_and_driver(self):
        with self.assertRaises(ValueError):
            cli._ui_cli_policy(UiVerifyPolicy(), self.parse("--driver", "skydive", "--skydive-timeout", "5"))
        with self.assertRaises(SystemExit), patch("sys.stderr"):
            self.parse("--driver", "nope")

    def test_no_flags_keeps_policy(self):
        base = UiVerifyPolicy()
        self.assertIs(cli._ui_cli_policy(base, self.parse()), base)


class BundleTests(unittest.TestCase):
    def test_skydive_driver_bundled_before_users(self):
        import build

        mods = list(build.MODULES)
        self.assertIn("skydive_driver", mods)
        self.assertLess(mods.index("skydive_driver"), mods.index("ui_verify"))
        _bundle, manifest, _ = build.make_bundle()
        self.assertIn("skydive_driver", manifest["modules"])


if __name__ == "__main__":
    unittest.main()
