import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hflow import config_ui, contracts


_URL = "https://alerts.example.com/hook"
_SECRET = "sre-plaintext-token-must-not-leak"
_ENV_KEYS = (
    contracts.ENV_HFLOW_SRE_WEBHOOK_URL,
    contracts.ENV_HFLOW_SRE_TOKEN_ENV,
    contracts.ENV_HFLOW_SRE_TOKEN_FILE,
    contracts.DEFAULT_SRE_TOKEN_ENV,
)


class ConfigUiSreTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.config_path = self.home / "config.json"
        self.options = {"config_path": self.config_path, "rules_home": self.home}
        saved = {key: os.environ[key] for key in _ENV_KEYS if key in os.environ}
        for key in _ENV_KEYS:
            os.environ.pop(key, None)

        def restore() -> None:
            for key in _ENV_KEYS:
                os.environ.pop(key, None)
            os.environ.update(saved)

        self.addCleanup(restore)

    def mutate(self, action, **payload):
        reply = config_ui.apply_config_mutation(action, payload, **self.options)
        self.assertTrue(reply["ok"])
        self.assertEqual(reply["action"], action)
        return reply["state"]

    def test_defaults_are_secret_free(self):
        state = config_ui.get_config_state(**self.options)["sre_webhook"]
        self.assertEqual(set(state), {
            "enabled", "url", "token_env", "token_file", "timeout_secs", "node_map",
            "notify_on_doctor", "token_configured",
        })
        self.assertFalse(state["enabled"])
        self.assertEqual(state["url"], "")
        self.assertEqual(state["token_env"], contracts.DEFAULT_SRE_TOKEN_ENV)
        self.assertEqual(state["token_file"], "")
        self.assertEqual(state["timeout_secs"], contracts.DEFAULT_SRE_WEBHOOK_TIMEOUT_SECS)
        self.assertEqual(state["node_map"], {})
        self.assertFalse(state["notify_on_doctor"])
        self.assertFalse(state["token_configured"])
        self.assertNotIn("token", state)
        self.assertFalse(self.config_path.exists())

    def test_set_merges_allowed_fields_and_strips_stored_secrets(self):
        self.config_path.write_text(json.dumps({
            "executors": {"codex": {"bin": "codex"}},
            "sre_webhook": {
                "url": _URL,
                "enabled": False,
                "region": "edge",
                "token": _SECRET,
                "webhook_token": "webhook-" + _SECRET,
                "secret": "secret-" + _SECRET,
            },
        }), encoding="utf-8")
        state = self.mutate(
            "set_sre_webhook",
            enabled=True,
            token_env="SRE_ALERT_TOKEN",
            token_file=str(self.home / "missing.token"),
            timeout_secs=12,
            node_map={"gpu-1": "node-a"},
            notify_on_doctor=True,
        )["sre_webhook"]
        self.assertTrue(state["enabled"])
        self.assertEqual(state["url"], _URL)
        self.assertEqual(state["token_env"], "SRE_ALERT_TOKEN")
        self.assertEqual(state["token_file"], str(self.home / "missing.token"))
        self.assertEqual(state["timeout_secs"], 12)
        self.assertEqual(state["node_map"], {"gpu-1": "node-a"})
        self.assertTrue(state["notify_on_doctor"])
        self.assertFalse(state["token_configured"])
        self.assertNotIn(_SECRET, json.dumps(state))

        stored_doc = json.loads(self.config_path.read_text(encoding="utf-8"))
        stored = stored_doc["sre_webhook"]
        self.assertEqual(stored_doc["executors"]["codex"]["bin"], "codex")
        self.assertEqual(stored["region"], "edge")
        self.assertEqual(stored["url"], _URL)
        self.assertNotIn("token", stored)
        self.assertNotIn("webhook_token", stored)
        self.assertNotIn("secret", stored)
        self.assertNotIn(_SECRET, self.config_path.read_text(encoding="utf-8"))

        partial = self.mutate("set_sre_webhook", timeout_secs=7)["sre_webhook"]
        self.assertEqual(partial["timeout_secs"], 7)
        self.assertEqual(partial["url"], _URL)
        self.assertEqual(partial["node_map"], {"gpu-1": "node-a"})
        self.assertTrue(partial["enabled"])

    def test_rejects_plaintext_token_fields_userinfo_and_invalid_values(self):
        self.mutate("set_sre_webhook", url=_URL, enabled=True, timeout_secs=5)
        before = self.config_path.read_bytes()
        rejected = (
            ({"token": _SECRET}, "Unexpected"),
            ({"webhook_token": _SECRET}, "Unexpected"),
            ({"secret": _SECRET}, "Unexpected"),
            ({"url": "https://" + "user" + ":" + "pass" + "@alerts.example.com/hook"}, "userinfo"),
            ({"url": "https://" + "user" + "@alerts.example.com/hook"}, "credentials"),
            ({"url": "file://alerts.example.com/hook"}, "http or https"),
            ({"enabled": True, "url": ""}, "non-empty url"),
            ({"enabled": True, "url": "   "}, "non-empty url"),
            ({}, "at least one field"),
            ({"timeout_secs": 0}, "between 1 and 30"),
            ({"timeout_secs": 31}, "between 1 and 30"),
            ({"timeout_secs": True}, "between 1 and 30"),
            ({"timeout_secs": 1.5}, "between 1 and 30"),
            ({"token_env": "bad name"}, "Invalid SRE token env"),
            ({"token_file": "line\nbreak"}, "newlines or NUL"),
            ({"token_file": "nul\x00byte"}, "newlines or NUL"),
            ({"token_file": 12}, "must be a string"),
            ({"node_map": ["gpu-1"]}, "object of strings"),
            ({"node_map": {"gpu-1": 1}}, "must be strings"),
            ({"node_map": {"bad host": "node-a"}}, "Invalid node_map"),
            ({"node_map": {"gpu-1": "bad host"}}, "Invalid node_map"),
            ({"notify_on_doctor": "yes"}, "boolean"),
            ({"extra": True}, "Unexpected"),
        )
        for payload, error in rejected:
            with self.subTest(payload=payload), self.assertRaisesRegex(ValueError, error):
                self.mutate("set_sre_webhook", **payload)
            self.assertEqual(self.config_path.read_bytes(), before)
            self.assertNotIn(_SECRET, self.config_path.read_text(encoding="utf-8"))

        self.config_path.write_text(json.dumps({"sre_webhook": {"enabled": False}}), encoding="utf-8")
        before = self.config_path.read_bytes()
        with self.assertRaisesRegex(ValueError, "non-empty url"):
            self.mutate("set_sre_webhook", enabled=True)
        self.assertEqual(self.config_path.read_bytes(), before)

    def test_reset_removes_webhook_and_rejects_payload(self):
        self.config_path.write_text(json.dumps({
            "executors": {"codex": {"bin": "codex"}},
            "sre_webhook": {"url": _URL, "enabled": True, "token": _SECRET},
        }), encoding="utf-8")
        before = self.config_path.read_bytes()
        with self.assertRaisesRegex(ValueError, "Unexpected"):
            self.mutate("reset_sre_webhook", url=_URL)
        self.assertEqual(self.config_path.read_bytes(), before)

        state = self.mutate("reset_sre_webhook")["sre_webhook"]
        self.assertFalse(state["enabled"])
        self.assertEqual(state["url"], "")
        self.assertFalse(state["token_configured"])
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))
        self.assertNotIn("sre_webhook", stored)
        self.assertEqual(stored["executors"]["codex"]["bin"], "codex")
        self.assertNotIn(_SECRET, self.config_path.read_text(encoding="utf-8"))

    def test_token_configured_does_not_leak_plaintext(self):
        token_file = self.home / "sre.token"
        token_file.write_text(_SECRET + "\n", encoding="utf-8")
        token_file.chmod(0o600)
        self.mutate(
            "set_sre_webhook",
            url=_URL,
            enabled=True,
            token_env="SRE_ALERT_TOKEN",
            token_file=str(token_file),
        )
        with patch.dict(os.environ, {"SRE_ALERT_TOKEN": _SECRET}):
            state = config_ui.get_config_state(**self.options)
        webhook = state["sre_webhook"]
        self.assertTrue(webhook["token_configured"])
        self.assertNotIn("token", webhook)
        self.assertNotIn(_SECRET, json.dumps(state))
        html = config_ui.render_config_html(initial_state=state, api_token="loopback-api-token")
        self.assertNotIn(_SECRET, html)
        self.assertNotIn(_SECRET, self.config_path.read_text(encoding="utf-8"))

        os.environ.pop("SRE_ALERT_TOKEN", None)
        from_file = config_ui.get_config_state(**self.options)["sre_webhook"]
        self.assertTrue(from_file["token_configured"])
        self.assertNotIn(_SECRET, json.dumps(from_file))
        file_html = config_ui.render_config_html(
            initial_state=config_ui.get_config_state(**self.options),
            api_token="loopback-api-token",
        )
        self.assertNotIn(_SECRET, file_html)

    def test_html_renders_sre_webhook_card(self):
        state = self.mutate(
            "set_sre_webhook",
            url=_URL,
            enabled=True,
            token_env="SRE_ALERT_TOKEN",
            timeout_secs=9,
            node_map={"gpu-1": "node-a"},
            notify_on_doctor=False,
        )
        html = config_ui.render_config_html(initial_state=state, api_token="loopback-api-token")
        self.assertIn("function sreWebhook()", html)
        self.assertIn("sreWebhook()", html)
        self.assertIn("mutate('set_sre_webhook',changes)", html)
        self.assertIn("mutate('reset_sre_webhook')", html)
        for label in (
            "SRE Webhook", "Webhook URL", "Token Env 名", "Token 文件路径",
            "Node Map", "Notify on Doctor", "保存 SRE Webhook", "重置 SRE Webhook",
            "Token 已配置", "Token 未配置", "token_configured",
        ):
            self.assertIn(label, html)
        bootstrap = json.loads(html.split('<script id="bootstrap" type="application/json">', 1)[1].split("</script>", 1)[0])
        card = bootstrap["state"]["sre_webhook"]
        self.assertEqual(card["url"], _URL)
        self.assertEqual(card["node_map"], {"gpu-1": "node-a"})
        self.assertFalse(card["token_configured"])
        self.assertNotIn("token", card)
        self.assertNotIn(_SECRET, html)
