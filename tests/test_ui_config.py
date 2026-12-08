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
        for control in ("验证模式", "审查者", "审查模式", "最长录制时间（秒）", "阻断阈值"):
            self.assertIn(control, html)
        self.assertIn("mutate('set_ui_verify',changes)", html)
        self.assertIn("mutate('reset_ui_verify')", html)
        bootstrap = re.search(r'<script id="bootstrap" type="application/json">([^<]*)</script>', html)
        self.assertIsNotNone(bootstrap)
        self.assertEqual(json.loads(bootstrap[1])["state"]["ui_verify"], state["ui_verify"])


if __name__ == "__main__":
    unittest.main()
