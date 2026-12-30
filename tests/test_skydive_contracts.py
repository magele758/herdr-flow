"""Contract tests for UiVerifyPolicy Skydive driver and server-log fields."""

from __future__ import annotations

import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from hflow.contracts import (
    ENV_HFLOW_UI_VERIFY,
    ENV_HFLOW_UI_VERIFY_REVIEWER,
    ExecutionSpec,
    UI_VERIFY_DRIVERS,
    UiVerifyPolicy,
    normalize_ui_verify_driver,
    ui_verify_config,
)


class SkydiveContractsTests(unittest.TestCase):
    def test_ui_verify_drivers_constant_and_normalizer(self) -> None:
        self.assertEqual(UI_VERIFY_DRIVERS, ("playwright", "skydive", "koto"))
        self.assertEqual(normalize_ui_verify_driver("playwright"), "playwright")
        self.assertEqual(normalize_ui_verify_driver("skydive"), "skydive")
        self.assertEqual(normalize_ui_verify_driver("koto"), "koto")
        self.assertEqual(normalize_ui_verify_driver("  KOTO  "), "koto")
        self.assertEqual(normalize_ui_verify_driver("  SKYDIVE  "), "skydive")
        self.assertEqual(normalize_ui_verify_driver("  Playwright "), "playwright")
        for invalid in ("", "   ", "selenium", "puppeteer", None, True, False, 42, ["skydive"], {}):
            with self.subTest(invalid=invalid):
                self.assertEqual(normalize_ui_verify_driver(invalid), "playwright")

    def test_defaults_and_backward_compatibility(self) -> None:
        fresh = UiVerifyPolicy()
        self.assertEqual(fresh.driver, "playwright")
        self.assertEqual(fresh.skydive_prompt, "")
        self.assertEqual(fresh.skydive_prompt_file, "")
        self.assertEqual(fresh.skydive_timeout_secs, 360)
        self.assertEqual(fresh.server_log_paths, [])
        self.assertEqual(fresh.server_log_command, "")
        self.assertTrue(fresh.is_default())
        self.assertFalse(fresh.has_capture_target())

        self.assertTrue(UiVerifyPolicy.from_dict(None).is_default())
        self.assertTrue(UiVerifyPolicy.from_dict({}).is_default())
        self.assertTrue(UiVerifyPolicy.from_dict(fresh.to_dict()).is_default())
        self.assertTrue(UiVerifyPolicy.from_dict({"driver": "playwright"}).is_default())

        # Any non-default Skydive / server-log field marks the policy non-default.
        for kwargs in (
            {"driver": "skydive"},
            {"skydive_prompt": "Verify login"},
            {"skydive_prompt_file": "prompts/e2e.md"},
            {"skydive_timeout_secs": 120},
            {"server_log_paths": ["/tmp/app.log"]},
            {"server_log_command": "tail -n 50 /tmp/app.log"},
        ):
            with self.subTest(kwargs=kwargs):
                self.assertFalse(UiVerifyPolicy(**kwargs).is_default())

        self.assertTrue(UiVerifyPolicy(driver="skydive").has_capture_target())
        self.assertFalse(UiVerifyPolicy(server_log_paths=["/tmp/app.log"]).has_capture_target())
        self.assertFalse(UiVerifyPolicy(server_log_command="tail -n 20 /tmp/app.log").has_capture_target())

    def test_ui_verify_config_defaults_remain_backward_compatible(self) -> None:
        with patch.dict(os.environ, {ENV_HFLOW_UI_VERIFY: "", ENV_HFLOW_UI_VERIFY_REVIEWER: ""}, clear=False):
            expected = {
                "mode": "auto",
                "reviewer": "",
                "review_mode": "auto",
                "max_duration_secs": 20,
                "block_on": "p0",
                "dual_review": False,
                "cleanup_raw_capture": True,
            }
            self.assertEqual(ui_verify_config({}), expected)
            self.assertEqual(ui_verify_config({"ui_verify": {}}), expected)

    def test_snake_case_parsing(self) -> None:
        raw_paths = ["  /var/log/api.log  ", "/var/log/worker.log"]
        policy = UiVerifyPolicy.from_dict({
            "mode": "always",
            "driver": "  SKYDIVE  ",
            "skydive_prompt": "  Verify desktop popover flow  ",
            "skydive_prompt_file": "  tests/skydive-flow.md  ",
            "skydive_timeout_secs": 480,
            "server_log_paths": raw_paths,
            "server_log_command": "  journalctl -u web -n 100  ",
        })
        self.assertEqual(policy.mode, "always")
        self.assertEqual(policy.driver, "skydive")
        self.assertEqual(policy.skydive_prompt, "Verify desktop popover flow")
        self.assertEqual(policy.skydive_prompt_file, "tests/skydive-flow.md")
        self.assertEqual(policy.skydive_timeout_secs, 480)
        self.assertEqual(policy.server_log_paths, ["/var/log/api.log", "/var/log/worker.log"])
        self.assertEqual(policy.server_log_command, "journalctl -u web -n 100")

        # Defensive copy: mutating original input list must not affect policy.
        raw_paths.append("/var/log/mutated.log")
        self.assertEqual(policy.server_log_paths, ["/var/log/api.log", "/var/log/worker.log"])

    def test_camel_case_and_alias_parsing(self) -> None:
        policy = UiVerifyPolicy.from_dict({
            "uiDriver": "skydive",
            "skydivePrompt": "  Open ChatGPT menu and verify state  ",
            "skydivePromptFile": "  docs/skydive.prompt.md  ",
            "skydiveTimeoutSecs": 600,
            "serverLogPaths": ["/tmp/server.log", "/tmp/rpc.log"],
            "serverLogCommand": "  docker logs api --tail 200  ",
        })
        self.assertEqual(policy.driver, "skydive")
        self.assertEqual(policy.skydive_prompt, "Open ChatGPT menu and verify state")
        self.assertEqual(policy.skydive_prompt_file, "docs/skydive.prompt.md")
        self.assertEqual(policy.skydive_timeout_secs, 600)
        self.assertEqual(policy.server_log_paths, ["/tmp/server.log", "/tmp/rpc.log"])
        self.assertEqual(policy.server_log_command, "docker logs api --tail 200")

        # Alias keys and precedence checks.
        alias_policy = UiVerifyPolicy.from_dict({
            "ui_driver": "skydive",
            "serverLogPath": "/tmp/single.log",
            "serverLogCmd": "tail -n 50 /tmp/single.log",
        })
        self.assertEqual(alias_policy.driver, "skydive")
        self.assertEqual(alias_policy.server_log_paths, ["/tmp/single.log"])
        self.assertEqual(alias_policy.server_log_command, "tail -n 50 /tmp/single.log")

        precedence = UiVerifyPolicy.from_dict({
            "driver": "playwright",
            "uiDriver": "skydive",
            "skydivePrompt": "camel prompt",
            "skydive_prompt": "snake prompt",
            "skydivePromptFile": "camel.md",
            "skydive_prompt_file": "snake.md",
            "skydiveTimeoutSecs": 240,
            "skydive_timeout_secs": 900,
            "serverLogPaths": ["/tmp/camel.log"],
            "server_log_paths": ["/tmp/snake.log"],
            "serverLogCommand": "camel cmd",
            "server_log_command": "snake cmd",
        })
        self.assertEqual(precedence.driver, "playwright")
        self.assertEqual(precedence.skydive_prompt, "camel prompt")
        self.assertEqual(precedence.skydive_prompt_file, "camel.md")
        self.assertEqual(precedence.skydive_timeout_secs, 240)
        self.assertEqual(precedence.server_log_paths, ["/tmp/camel.log"])
        self.assertEqual(precedence.server_log_command, "camel cmd")

        # Explicit None on primary key falls through cleanly to alternate key.
        none_fallthrough = UiVerifyPolicy.from_dict({
            "driver": None,
            "uiDriver": "skydive",
            "skydivePrompt": None,
            "skydive_prompt": "fallback prompt",
            "skydiveTimeoutSecs": None,
            "skydive_timeout_secs": 420,
            "serverLogPaths": None,
            "server_log_paths": "/tmp/fallback.log",
        })
        self.assertEqual(none_fallthrough.driver, "skydive")
        self.assertEqual(none_fallthrough.skydive_prompt, "fallback prompt")
        self.assertEqual(none_fallthrough.skydive_timeout_secs, 420)
        self.assertEqual(none_fallthrough.server_log_paths, ["/tmp/fallback.log"])

    def test_invalid_driver_falls_back_to_playwright(self) -> None:
        for raw_driver in ("", "   ", "selenium", "cypress", "auto", None, True, False, 123, ["skydive"]):
            with self.subTest(raw_driver=raw_driver):
                self.assertEqual(UiVerifyPolicy.from_dict({"driver": raw_driver}).driver, "playwright")
                self.assertEqual(UiVerifyPolicy.from_dict({"uiDriver": raw_driver}).driver, "playwright")

    def test_skydive_timeout_clamping(self) -> None:
        cases = (
            (-100, 30),
            (0, 30),
            (1, 30),
            (29, 30),
            (30, 30),
            (180, 180),
            (360, 360),
            (1800, 1800),
            (1801, 1800),
            (99999, 1800),
            ("45", 45),
            (" 900 ", 900),
            ("10", 30),
            ("5000", 1800),
            ("invalid", 360),
            (None, 360),
            (True, 360),
            (False, 360),
            ([], 360),
        )
        for raw_val, expected in cases:
            with self.subTest(raw_val=raw_val):
                self.assertEqual(
                    UiVerifyPolicy.from_dict({"skydive_timeout_secs": raw_val}).skydive_timeout_secs,
                    expected,
                )
                self.assertEqual(
                    UiVerifyPolicy.from_dict({"skydiveTimeoutSecs": raw_val}).skydive_timeout_secs,
                    expected,
                )

    def test_server_log_paths_and_non_string_coercion(self) -> None:
        self.assertEqual(
            UiVerifyPolicy.from_dict({"server_log_paths": "/var/log/app.log"}).server_log_paths,
            ["/var/log/app.log"],
        )
        self.assertEqual(
            UiVerifyPolicy.from_dict({"serverLogPaths": "  /var/log/app.log  "}).server_log_paths,
            ["/var/log/app.log"],
        )
        self.assertEqual(
            UiVerifyPolicy.from_dict({"server_log_paths": "   "}).server_log_paths,
            [],
        )
        self.assertEqual(
            UiVerifyPolicy.from_dict({
                "server_log_paths": [
                    " /tmp/a.log ",
                    "",
                    "   ",
                    None,
                    123,
                    True,
                    "/tmp/a.log",
                    "/tmp/b.log",
                ]
            }).server_log_paths,
            ["/tmp/a.log", "/tmp/b.log"],
        )
        self.assertEqual(
            UiVerifyPolicy.from_dict({
                "server_log_paths": ("/tmp/one.log", "/tmp/two.log"),
            }).server_log_paths,
            ["/tmp/one.log", "/tmp/two.log"],
        )
        self.assertEqual(
            UiVerifyPolicy.from_dict({
                "server_log_paths": [Path("/tmp/p1.log"), Path("/tmp/p2.log")],
                "skydive_prompt_file": Path("/tmp/prompt.md"),
            }).server_log_paths,
            ["/tmp/p1.log", "/tmp/p2.log"],
        )
        self.assertEqual(
            UiVerifyPolicy.from_dict({"skydive_prompt_file": Path("/tmp/prompt.md")}).skydive_prompt_file,
            "/tmp/prompt.md",
        )
        for bad in (None, 123, True, False, {"path": "/tmp/a.log"}):
            with self.subTest(bad=bad):
                pol = UiVerifyPolicy.from_dict({
                    "server_log_paths": bad,
                    "skydive_prompt": bad,
                    "skydive_prompt_file": bad,
                    "server_log_command": bad,
                })
                self.assertEqual(pol.server_log_paths, [])
                self.assertEqual(pol.skydive_prompt, "")
                self.assertEqual(pol.skydive_prompt_file, "")
                self.assertEqual(pol.server_log_command, "")

    def test_round_trip_to_dict_and_execution_spec(self) -> None:
        policy = UiVerifyPolicy.from_dict({
            "mode": "always",
            "uiDriver": "skydive",
            "skydivePrompt": "Verify desktop notification flow\nCheck badge count",
            "skydivePromptFile": "scripts/skydive.md",
            "skydiveTimeoutSecs": 540,
            "serverLogPaths": ["/tmp/server.log", "/tmp/worker.log"],
            "serverLogCommand": "tail -n 200 /tmp/server.log",
            "reviewMode": "keyframes",
            "blockOn": "p1",
        })
        serialized = policy.to_dict()
        self.assertEqual(serialized["driver"], "skydive")
        self.assertEqual(serialized["skydive_prompt"], "Verify desktop notification flow\nCheck badge count")
        self.assertEqual(serialized["skydive_prompt_file"], "scripts/skydive.md")
        self.assertEqual(serialized["skydive_timeout_secs"], 540)
        self.assertEqual(serialized["server_log_paths"], ["/tmp/server.log", "/tmp/worker.log"])
        self.assertEqual(serialized["server_log_command"], "tail -n 200 /tmp/server.log")

        # Mutating serialized dict does not mutate original policy.
        serialized["server_log_paths"].append("/tmp/extra.log")
        self.assertEqual(policy.server_log_paths, ["/tmp/server.log", "/tmp/worker.log"])

        reloaded = UiVerifyPolicy.from_dict(policy.to_dict())
        self.assertEqual(reloaded, policy)
        self.assertEqual(reloaded.to_dict(), policy.to_dict())
        self.assertEqual(reloaded.explicit_fields(), policy.explicit_fields())

        # ExecutionSpec round-trip preserves Skydive ui_verify fields.
        spec = ExecutionSpec.from_dict({
            "taskId": "task-skydive-1",
            "project": "demo",
            "repoPath": ".",
            "title": "Skydive E2E",
            "description": "Test Skydive contract round-trip",
            "uiVerify": {
                "uiDriver": "skydive",
                "skydivePrompt": "Check desktop dialog",
                "skydiveTimeoutSecs": 420,
                "serverLogPaths": "/tmp/app.log",
                "serverLogCommand": "tail -n 80 /tmp/app.log",
            },
        })
        spec_dict = spec.to_dict()
        self.assertIn("ui_verify", spec_dict)
        reloaded_spec = ExecutionSpec.from_dict(spec_dict)
        self.assertEqual(reloaded_spec.ui_verify, spec.ui_verify)

        # Default ExecutionSpec still omits ui_verify.
        default_spec = ExecutionSpec.from_dict({
            "taskId": "task-default",
            "project": "demo",
            "repoPath": ".",
            "title": "Plain task",
            "description": "No UI verify",
        })
        self.assertNotIn("ui_verify", default_spec.to_dict())


if __name__ == "__main__":
    unittest.main()
