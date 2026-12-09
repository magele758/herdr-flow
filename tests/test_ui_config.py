import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hflow import config_ui, contracts


class UiVerifyConfigTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = Path(tmp.name)
        self.config_path = home / "config.json"
        self.options = {"config_path": self.config_path, "rules_home": home}
        env = patch.dict(os.environ, {"HFLOW_UI_VERIFY": "", "HFLOW_UI_VERIFY_REVIEWER": ""})
        env.start()
        self.addCleanup(env.stop)

    def mutate(self, action, **payload):
        reply = config_ui.apply_config_mutation(action, payload, **self.options)
        self.assertTrue(reply["ok"])
        self.assertEqual(reply["action"], action)
        return reply["state"]["ui_verify"]

    def read_config(self):
        return json.loads(self.config_path.read_text(encoding="utf-8"))

    def test_state_has_effective_defaults_and_editor_options(self):
        state = config_ui.get_config_state(**self.options)
        defaults = {
            "mode": "auto", "reviewer": "", "review_mode": "auto", "max_duration_secs": 20, "block_on": "p0",
            "dual_review": False, "cleanup_raw_capture": True,
        }
        self.assertEqual(state["ui_verify"], {
            **defaults,
            "reviewer_options": list(dict.fromkeys([
                "", *(slot["slot"] for slot in state["slots"]),
                *(executor["id"] for executor in state["executors"] if executor["enabled"]),
            ])),
            "modes": list(contracts.UI_VERIFY_MODES),
            "review_modes": list(contracts.UI_VERIFY_REVIEW_MODES),
            "block_on_options": list(contracts.UI_VERIFY_BLOCK_ON),
        })
        self.assertFalse(self.config_path.exists())

    def test_set_and_partial_update_preserve_other_settings(self):
        self.config_path.write_text('{"project_setting": true}', encoding="utf-8")
        settings = {
            "mode": "always", "reviewer": "codex:gpt-test", "review_mode": "video",
            "max_duration_secs": 300, "block_on": "p1",
        }
        state = self.mutate("set_ui_verify", **settings)
        self.assertEqual({key: state[key] for key in settings}, settings)
        self.assertEqual(self.read_config(), {"project_setting": True, "ui_verify": settings})

        state = self.mutate("set_ui_verify", max_duration_secs=5, block_on="never")
        expected = {**settings, "max_duration_secs": 5, "block_on": "never"}
        self.assertEqual({key: state[key] for key in expected}, expected)
        self.assertEqual(self.read_config()["ui_verify"], expected)

    def test_state_normalizes_legacy_values(self):
        legacy = {"mode": "OFF", "reviewMode": "HYBRID", "maxDurationSecs": 400, "blockOn": "P1"}
        self.config_path.write_text(json.dumps({"ui_verify": legacy}), encoding="utf-8")
        state = config_ui.get_config_state(**self.options)["ui_verify"]
        effective = {"mode": "off", "review_mode": "hybrid", "max_duration_secs": 300, "block_on": "p1"}
        self.assertEqual({key: state[key] for key in effective}, effective)
        state = self.mutate("set_ui_verify", max_duration_secs=45)
        self.assertEqual(state["max_duration_secs"], 45)
        self.assertEqual(self.read_config()["ui_verify"], {**legacy, "max_duration_secs": 45})

    def test_reviewer_accepts_active_slot_enabled_executor_explicit_model_and_auto(self):
        cfg = {
            "executors": {"sample": {}, "disabled": {"enabled": False}},
            "model_stack": {"slots": {"visual-review": {"cli": "sample"}}, "disabled_slots": ["cursor-glm"]},
        }
        self.config_path.write_text(json.dumps(cfg), encoding="utf-8")
        for reviewer in ("visual-review", "sample", "sample:provider/Model:vision", ""):
            with self.subTest(reviewer=reviewer):
                state = self.mutate("set_ui_verify", reviewer=reviewer)
                self.assertEqual(state["reviewer"], reviewer)
                self.assertEqual(self.read_config()["ui_verify"]["reviewer"], reviewer)
        options = state["reviewer_options"]
        self.assertEqual(options[0], "")
        self.assertIn("visual-review", options)
        self.assertIn("sample", options)
        self.assertNotIn("cursor-glm", options)
        self.assertNotIn("disabled", options)

    def test_reset_removes_only_ui_verify_and_restores_defaults(self):
        initial = {"project_setting": {"enabled": True}}
        self.config_path.write_text(json.dumps(initial), encoding="utf-8")
        defaults = config_ui.get_config_state(**self.options)["ui_verify"]
        self.mutate("set_ui_verify", mode="off", reviewer="codex", review_mode="keyframes",
                    max_duration_secs=100, block_on="never")
        for _ in range(2):
            self.assertEqual(self.mutate("reset_ui_verify"), defaults)
            self.assertEqual(self.read_config(), initial)

    def test_invalid_mutations_leave_config_unchanged(self):
        cfg = {"ui_verify": {"mode": "off"}, "executors": {"disabled": {"enabled": False}},
               "model_stack": {"disabled_slots": ["cursor-glm"]}}
        self.config_path.write_text(json.dumps(cfg), encoding="utf-8")
        before = self.config_path.read_bytes()
        invalid_values = {
            "mode": ("sometimes", False),
            "review_mode": ("image",),
            "block_on": ("all",),
            "max_duration_secs": (True, False, 4, 301, 20.0, "20", None),
            "reviewer": ("unknown", "disabled", "disabled:model", "unknown:model", "cursor-glm",
                         "codex:", "codex:bad model", False),
            "reviewer_options": ([],),
            "dual_review": ("true", "false", 1, 0, None, "yes"),
            "cleanup_raw_capture": ("true", "false", 1, 0, None, "no"),
        }
        for key, values in invalid_values.items():
            for value in values:
                with self.subTest(key=key, value=value):
                    with self.assertRaises(ValueError):
                        self.mutate("set_ui_verify", **{"mode": "always", key: value})
                    self.assertEqual(self.config_path.read_bytes(), before)
        with self.assertRaisesRegex(ValueError, "Unexpected mutation fields"):
            self.mutate("reset_ui_verify", mode="off")
        self.assertEqual(self.config_path.read_bytes(), before)

    def test_env_mode_overrides_read_and_mutation_state_only(self):
        self.mutate("set_ui_verify", mode="off")
        with patch.dict(os.environ, {"HFLOW_UI_VERIFY": "always"}):
            self.assertEqual(config_ui.get_config_state(**self.options)["ui_verify"]["mode"], "always")
            self.assertEqual(self.mutate("set_ui_verify", max_duration_secs=30)["mode"], "always")
            self.assertEqual(self.read_config()["ui_verify"]["mode"], "off")
            self.assertEqual(self.mutate("reset_ui_verify")["mode"], "always")
        self.assertNotIn("ui_verify", self.read_config())
        self.assertEqual(config_ui.get_config_state(**self.options)["ui_verify"]["mode"], "auto")

    def test_config_page_has_visual_verification_tab_and_bootstrap_settings(self):
        self.mutate("set_ui_verify", reviewer="codex:gpt-test")
        state = config_ui.get_config_state(**self.options)
        html = config_ui.render_config_html(initial_state=state)
        self.assertIn("'仓库 Rules 插件','视觉验证'", html)
        self.assertIn("if(tab===3)", html)
        for control in ("验证模式", "审查者", "审查模式", "最长录制时间（秒）", "阻断阈值",
                        "双轨复核（视频+关键帧）", "发布后清理原始抓拍"):
            self.assertIn(control, html)
        self.assertIn("dual_review:dualReview.checked", html)
        self.assertIn("cleanup_raw_capture:cleanupRaw.checked", html)
        self.assertIn("mutate('set_ui_verify',changes)", html)
        self.assertIn("mutate('reset_ui_verify')", html)
        bootstrap = re.search(r'<script id="bootstrap" type="application/json">([^<]*)</script>', html)
        self.assertIsNotNone(bootstrap)
        self.assertEqual(json.loads(bootstrap[1])["state"]["ui_verify"], state["ui_verify"])

    def test_ui_verify_policy_new_fields_round_trip_and_defaults(self):
        fresh = contracts.UiVerifyPolicy()
        self.assertTrue(fresh.is_default())
        self.assertEqual(fresh.acceptance_criteria, [])
        self.assertTrue(fresh.auto_action_screenshots)
        self.assertFalse(fresh.dual_review)
        self.assertTrue(fresh.cleanup_raw_capture)
        self.assertFalse(fresh.keep_raw_alt_video)
        self.assertTrue(contracts.UiVerifyPolicy.from_dict(None).is_default())
        self.assertTrue(contracts.UiVerifyPolicy.from_dict({}).is_default())
        self.assertTrue(contracts.UiVerifyPolicy.from_dict(fresh.to_dict()).is_default())

        camel = {
            "acceptanceCriteria": ["  keep layout  ", "", "   ", "ship video"],
            "autoActionScreenshots": False,
            "dualReview": True,
            "cleanupRawCapture": False,
            "keepRawAltVideo": True,
            "goals": ["ignored when camelCase is present"],
        }
        policy = contracts.UiVerifyPolicy.from_dict(camel)
        self.assertEqual(policy.acceptance_criteria, ["keep layout", "ship video"])
        self.assertFalse(policy.auto_action_screenshots)
        self.assertTrue(policy.dual_review)
        self.assertFalse(policy.cleanup_raw_capture)
        self.assertTrue(policy.keep_raw_alt_video)
        self.assertFalse(policy.is_default())
        again = contracts.UiVerifyPolicy.from_dict(policy.to_dict())
        self.assertEqual(again, policy)
        self.assertEqual(again.to_dict(), policy.to_dict())

        snake = contracts.UiVerifyPolicy.from_dict({
            "acceptance_criteria": "  one goal  ",
            "auto_action_screenshots": False,
            "dual_review": True,
            "cleanup_raw_capture": False,
            "keep_raw_alt_video": True,
        })
        self.assertEqual(snake.acceptance_criteria, ["one goal"])
        self.assertEqual(
            (snake.auto_action_screenshots, snake.dual_review, snake.cleanup_raw_capture, snake.keep_raw_alt_video),
            (False, True, False, True),
        )
        self.assertEqual(
            contracts.UiVerifyPolicy.from_dict({"goals": [" a ", "", "b"]}).acceptance_criteria,
            ["a", "b"],
        )
        self.assertEqual(
            contracts.UiVerifyPolicy.from_dict({"criteria": "  b  "}).acceptance_criteria,
            ["b"],
        )
        self.assertEqual(contracts.UiVerifyPolicy.from_dict({"criteria": "   "}).acceptance_criteria, [])
        self.assertTrue(contracts.UiVerifyPolicy.from_dict({"mode": "auto"}).is_default())

        machine = contracts.ui_verify_config({"ui_verify": {}})
        self.assertFalse(machine["dual_review"])
        self.assertTrue(machine["cleanup_raw_capture"])
        overridden = contracts.ui_verify_config({
            "ui_verify": {"dualReview": True, "cleanup_raw_capture": False},
        })
        self.assertTrue(overridden["dual_review"])
        self.assertFalse(overridden["cleanup_raw_capture"])

    def test_dual_review_and_cleanup_raw_capture_require_strict_bools(self):
        state = self.mutate("set_ui_verify", mode="always", dual_review=True)
        self.assertIs(state["dual_review"], True)
        self.assertIs(state["cleanup_raw_capture"], True)
        self.assertEqual(self.read_config()["ui_verify"], {"mode": "always", "dual_review": True})

        state = self.mutate("set_ui_verify", cleanup_raw_capture=False)
        self.assertEqual(state["mode"], "always")
        self.assertIs(state["dual_review"], True)
        self.assertIs(state["cleanup_raw_capture"], False)
        self.assertEqual(
            self.read_config()["ui_verify"],
            {"mode": "always", "dual_review": True, "cleanup_raw_capture": False},
        )
        before = self.config_path.read_bytes()
        for key, value in (("dual_review", "true"), ("dual_review", 1), ("cleanup_raw_capture", "false"),
                           ("cleanup_raw_capture", None)):
            with self.subTest(key=key, value=value):
                with self.assertRaisesRegex(ValueError, f"Expected boolean for {key}"):
                    self.mutate("set_ui_verify", **{key: value})
                self.assertEqual(self.config_path.read_bytes(), before)
        self.mutate("set_ui_verify", dual_review=False, cleanup_raw_capture=True)
        self.assertIs(self.mutate("set_ui_verify", dual_review=False)["dual_review"], False)
        self.assertIs(config_ui.get_config_state(**self.options)["ui_verify"]["cleanup_raw_capture"], True)


if __name__ == "__main__":
    unittest.main()
