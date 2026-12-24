import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

# Plain `python3 -m unittest tests.test_config_ui_sound` has no PYTHONPATH.
_ROOT = Path(__file__).resolve().parents[1]
try:
    import hflow  # noqa: F401
except ModuleNotFoundError as exc:
    if exc.name != "hflow":
        raise
    sys.path.insert(0, str(_ROOT / "src"))

from hflow import config_ui, contracts


class ConfigUiSoundTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.config_path = self.home / "config.json"
        self.options = {"config_path": self.config_path, "rules_home": self.home}
        for key in ("HFLOW_SOUND", "HFLOW_SOUND_FILE"):
            previous = os.environ.pop(key, None)
            if previous is not None:
                self.addCleanup(os.environ.__setitem__, key, previous)

    def mutate(self, action, **payload):
        reply = config_ui.apply_config_mutation(action, payload, **self.options)
        self.assertTrue(reply["ok"])
        self.assertEqual(reply["action"], action)
        return reply["state"]

    def sound_state(self, cfg=None):
        if cfg is None:
            return config_ui.get_config_state(**self.options)["sound"]
        return config_ui._state(self.config_path, cfg, self.home)["sound"]

    def assert_sound_defaults(self, sound):
        self.assertIs(sound["enabled"], True)
        self.assertEqual(sound["sound"], "cow-mooing")
        self.assertEqual(sound["custom_file"], "")
        self.assertIs(sound["on_failure"], False)
        self.assertEqual(sound["presets"], list(contracts.SOUND_PRESETS))
        self.assertIn("cow-mooing", sound["presets"])

    def reject(self, action, payload, before):
        with self.assertRaises(ValueError):
            config_ui.apply_config_mutation(action, payload, **self.options)
        if before is None:
            self.assertFalse(self.config_path.exists())
        else:
            self.assertEqual(self.config_path.read_bytes(), before)

    def test_sound_state_defaults_and_presets(self):
        self.assertEqual(contracts.SOUND_PRESETS, ("cow-mooing",))
        self.assert_sound_defaults(self.sound_state())
        self.assert_sound_defaults(self.sound_state({}))
        self.assertFalse(self.config_path.exists())

    def test_persisted_sound_config_is_reflected_in_state(self):
        self.config_path.write_text(json.dumps({
            "keep": True,
            "sound": {
                "enabled": False,
                "sound": "cow-mooing",
                "custom_file": "/opt/alerts/done.wav",
                "on_failure": True,
            },
        }), encoding="utf-8")
        sound = self.sound_state()
        self.assertIs(sound["enabled"], False)
        self.assertEqual(sound["sound"], "cow-mooing")
        self.assertEqual(sound["custom_file"], "/opt/alerts/done.wav")
        self.assertIs(sound["on_failure"], True)
        self.assertEqual(sound["presets"], ["cow-mooing"])
        self.assertEqual(sound["triggers"], ["deliver", "closeout"])
        self.assertEqual(sound["trigger_options"], list(contracts.SOUND_TRIGGERS))
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertIs(stored["keep"], True)

    def test_set_sound_persists_full_and_partial_merge(self):
        state = self.mutate(
            "set_sound",
            enabled=False,
            sound="cow-mooing",
            custom_file="  /tmp/custom.wav  ",
            on_failure=True,
            triggers=["deliver", "audit", "deliver"],
        )
        sound = state["sound"]
        self.assertIs(sound["enabled"], False)
        self.assertEqual(sound["sound"], "cow-mooing")
        self.assertEqual(sound["custom_file"], "/tmp/custom.wav")
        self.assertIs(sound["on_failure"], True)
        self.assertEqual(sound["triggers"], ["deliver", "audit"])
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["sound"]
        self.assertIs(stored["enabled"], False)
        self.assertEqual(stored["sound"], "cow-mooing")
        self.assertEqual(stored["triggers"], ["deliver", "audit"])
        self.assertEqual(stored["custom_file"], "/tmp/custom.wav")
        self.assertIs(stored["on_failure"], True)

        partial = self.mutate("set_sound", enabled=True)["sound"]
        self.assertIs(partial["enabled"], True)
        self.assertEqual(partial["sound"], "cow-mooing")
        self.assertEqual(partial["custom_file"], "/tmp/custom.wav")
        self.assertIs(partial["on_failure"], True)
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["sound"]
        self.assertIs(stored["enabled"], True)
        self.assertEqual(stored["custom_file"], "/tmp/custom.wav")
        self.assertIs(stored["on_failure"], True)

        partial = self.mutate("set_sound", on_failure=False)["sound"]
        self.assertIs(partial["enabled"], True)
        self.assertIs(partial["on_failure"], False)
        self.assertEqual(partial["custom_file"], "/tmp/custom.wav")

    def test_set_sound_clears_custom_file_with_empty_string(self):
        self.mutate("set_sound", custom_file="/tmp/custom.wav")
        self.assertEqual(self.sound_state()["custom_file"], "/tmp/custom.wav")
        state = self.mutate("set_sound", custom_file="")
        self.assertEqual(state["sound"]["custom_file"], "")
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["sound"]
        self.assertEqual(stored["custom_file"], "")

    def test_set_sound_lowercases_preset_name(self):
        state = self.mutate("set_sound", sound="Cow-Mooing")
        self.assertEqual(state["sound"]["sound"], "cow-mooing")
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["sound"]
        self.assertEqual(stored["sound"], "cow-mooing")

    def test_reset_sound_removes_key_and_restores_defaults(self):
        self.config_path.write_text(json.dumps({"keep": True}), encoding="utf-8")
        self.mutate(
            "set_sound", enabled=False, sound="cow-mooing",
            custom_file="/tmp/custom.wav", on_failure=True,
        )
        state = self.mutate("reset_sound")
        self.assert_sound_defaults(state["sound"])
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertNotIn("sound", stored)
        self.assertIs(stored["keep"], True)
        self.assert_sound_defaults(self.sound_state())

    def test_rejected_sound_mutations_leave_config_bytes_unchanged(self):
        self.mutate(
            "set_sound", enabled=True, sound="cow-mooing",
            custom_file="/tmp/custom.wav", on_failure=False,
        )
        before = self.config_path.read_bytes()
        rejected = (
            ("set_sound", {}),
            ("set_sound", {"sound": "beep"}),
            ("set_sound", {"sound": "moo"}),
            ("set_sound", {"enabled": "yes"}),
            ("set_sound", {"enabled": 1}),
            ("set_sound", {"enabled": None}),
            ("set_sound", {"on_failure": "yes"}),
            ("set_sound", {"on_failure": 0}),
            ("set_sound", {"on_failure": None}),
            ("set_sound", {"extra": True}),
            ("set_sound", {"enabled": True, "volume": 1}),
            ("set_sound", {"custom_file": 12}),
            ("set_sound", {"custom_file": "/tmp/a.wav\x00"}),
            ("set_sound", {"custom_file": "/tmp/a.wav\n"}),
            ("set_sound", {"custom_file": "/tmp/a.wav\r"}),
            ("set_sound", {"custom_file": "a" * 1025}),
            ("set_sound", {"triggers": "deliver"}),
            ("set_sound", {"triggers": ["bogus"]}),
            ("set_sound", {"triggers": [123]}),
            ("reset_sound", {"enabled": True}),
            ("reset_sound", {"sound": "cow-mooing"}),
        )
        for action, payload in rejected:
            with self.subTest(action=action, payload=payload):
                self.reject(action, payload, before)

    def test_test_sound_plays_without_writing_config(self):
        played = {"played": True, "player": "mock", "path": "cow-mooing.wav"}
        with patch.object(config_ui.notify_sound, "play_sound_test", return_value=played) as play:
            reply = config_ui.apply_config_mutation("test_sound", {}, **self.options)
        play.assert_called_once()
        self.assertTrue(reply["ok"])
        self.assertEqual(reply["action"], "test_sound")
        self.assertEqual(reply["sound_result"], played)
        self.assertIn("sound", reply["state"])
        self.assert_sound_defaults(reply["state"]["sound"])
        self.assertFalse(self.config_path.exists())

        self.config_path.write_text(json.dumps({"keep": True, "sound": {"enabled": False}}), encoding="utf-8")
        before = self.config_path.read_bytes()
        with patch.object(config_ui.notify_sound, "play_sound_test", return_value=played) as play:
            reply = config_ui.apply_config_mutation(
                "test_sound",
                {"sound": "Cow-Mooing", "custom_file": "  /tmp/preview.wav  "},
                **self.options,
            )
        play.assert_called_once()
        self.assertTrue(reply["ok"])
        self.assertEqual(reply["action"], "test_sound")
        self.assertEqual(reply["sound_result"], played)
        self.assertIs(reply["state"]["sound"]["enabled"], False)
        self.assertEqual(self.config_path.read_bytes(), before)

    def test_test_sound_played_false_returns_ok_false_without_writing(self):
        failed = {"played": False, "reason": "no player"}
        with patch.object(config_ui.notify_sound, "play_sound_test", return_value=failed) as play:
            reply = config_ui.apply_config_mutation("test_sound", {}, **self.options)
        play.assert_called_once()
        self.assertFalse(reply["ok"])
        self.assertEqual(reply["action"], "test_sound")
        self.assertEqual(reply["sound_result"], failed)
        self.assertIn("sound", reply["state"])
        self.assertFalse(self.config_path.exists())

        self.config_path.write_text(json.dumps({"keep": True}), encoding="utf-8")
        before = self.config_path.read_bytes()
        with patch.object(config_ui.notify_sound, "play_sound_test", return_value=failed) as play:
            reply = config_ui.apply_config_mutation(
                "test_sound", {"sound": "cow-mooing"}, **self.options,
            )
        play.assert_called_once()
        self.assertFalse(reply["ok"])
        self.assertEqual(reply["sound_result"], failed)
        self.assertEqual(self.config_path.read_bytes(), before)
        self.assertNotIn("sound", json.loads(self.config_path.read_text(encoding="utf-8")))

    def test_sound_settings_html_and_bootstrap(self):
        self.mutate("set_sound", enabled=False, custom_file="/tmp/custom.wav")
        html = config_ui.render_config_html(
            initial_state=config_ui.get_config_state(**self.options), api_token="tok",
        )
        for needle in (
            "任务完成提示音（Completion Sound）",
            "cow-mooing",
            "hyper-vibekanban",
            "Apache-2.0",
            "HFLOW_SOUND",
            "HFLOW_SOUND_FILE",
            "HFLOW_SOUND_TRIGGERS",
            "hflow sound play",
            "deliver（交付完成）",
            "closeout（收尾完成）",
            "audit（独立审计）",
            "mutate('set_sound'",
            "mutate('test_sound'",
            "mutate('reset_sound'",
            "启用提示音",
            "失败时也播放",
            "内置音效",
            "自定义音频路径",
            "试听",
            "恢复默认",
            "sreWebhook(),soundSettings()",
        ):
            with self.subTest(needle=needle):
                self.assertIn(needle, html)
        bootstrap = json.loads(
            html.split('<script id="bootstrap" type="application/json">', 1)[1].split("</script>", 1)[0]
        )
        self.assertIn("cow-mooing", bootstrap["state"]["sound"]["presets"])
        self.assertEqual(bootstrap["state"]["sound"]["custom_file"], "/tmp/custom.wav")
        self.assertIs(bootstrap["state"]["sound"]["enabled"], False)


if __name__ == "__main__":
    unittest.main()
