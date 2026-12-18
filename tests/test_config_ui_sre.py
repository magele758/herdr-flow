import http.client
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlunsplit

from hflow import config_ui, contracts, viz_web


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
            ({"node_map": {"gpu-1": "host:"}}, "Invalid node_map"),
            ({"node_map": {"gpu-1": "host:host/../a"}}, "Invalid node_map"),
            ({"node_map": {"gpu-1": "host:host//a"}}, "Invalid node_map"),
            ({"node_map": {"a": "host:short"}}, "Invalid node_map"),
            ({"node_map": {"a": "host:NAME"}}, "Invalid node_map"),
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

    def test_env_url_allows_disable_then_enable(self):
        env_url = "https://alerts.example.com/from-env"
        os.environ[contracts.ENV_HFLOW_SRE_WEBHOOK_URL] = env_url
        disabled = self.mutate("set_sre_webhook", enabled=False)["sre_webhook"]
        self.assertFalse(disabled["enabled"])
        enabled = self.mutate("set_sre_webhook", enabled=True)["sre_webhook"]
        self.assertTrue(enabled["enabled"])
        self.assertEqual(enabled["url"], env_url)
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["sre_webhook"]
        self.assertTrue(stored["enabled"])
        self.assertFalse(str(stored.get("url") or "").strip())

        cleared = self.mutate("set_sre_webhook", enabled=True, url="")["sre_webhook"]
        self.assertTrue(cleared["enabled"])
        self.assertEqual(cleared["url"], env_url)
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["sre_webhook"]
        self.assertEqual(stored.get("url"), "")
        self.assertTrue(stored["enabled"])

    def test_node_map_accepts_hostname_and_scoped_host_ref(self):
        short_host = "win-gpu-node-4090"
        scoped = "host:host/fleet/NAME"
        padded = " host:host/fleet/padded "
        state = self.mutate(
            "set_sre_webhook",
            url=_URL,
            enabled=True,
            node_map={"gpu-1": short_host, "edge": scoped, "pad": padded},
        )["sre_webhook"]
        self.assertEqual(state["node_map"], {
            "gpu-1": short_host,
            "edge": scoped,
            "pad": padded.strip(),
        })

    def test_short_host_name_refs_are_rejected(self):
        self.mutate("set_sre_webhook", url=_URL, enabled=True, node_map={"gpu-1": "node-a"})
        before = self.config_path.read_bytes()
        for target in ("host:short", "host:NAME", "host:win-gpu-node-4090"):
            with self.subTest(target=target), self.assertRaisesRegex(ValueError, "Invalid node_map"):
                self.mutate("set_sre_webhook", node_map={"a": target})
            self.assertEqual(self.config_path.read_bytes(), before)

    def test_credential_urls_are_not_echoed(self):
        secret = "sre" + "querysecret"
        query = "token" + "=" + secret
        query_url = urlunsplit(("https", "alerts.example.com", "/hook", query, ""))
        scheme_url = urlunsplit(("ftp", "alerts.example.com", "/hook", "", ""))
        for raw, reason in ((query_url, "credentials"), (scheme_url, "http or https")):
            with self.subTest(reason=reason):
                with self.assertRaises(ValueError) as caught:
                    self.mutate("set_sre_webhook", enabled=True, url=raw)
                message = str(caught.exception)
                self.assertIn(reason, message)
                self.assertNotIn(raw, message)
                self.assertNotIn(secret, message)
                self.assertNotIn(query, message)
                self.assertFalse(self.config_path.exists())

    def test_http_error_json_omits_credential_url(self):
        secret = "sre" + "querysecret"
        query = "token" + "=" + secret
        query_url = urlunsplit(("https", "alerts.example.com", "/hook", query, ""))
        scheme_url = urlunsplit(("ftp", "alerts.example.com", "/hook", "", ""))
        with config_ui.create_config_server(**self.options) as server:
            thread = threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True,
            )
            thread.start()
            for raw, reason in ((query_url, "credentials"), (scheme_url, "http or https")):
                body = json.dumps({
                    "action": "set_sre_webhook",
                    "payload": {"enabled": True, "url": raw},
                }).encode()
                conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
                try:
                    conn.putrequest("POST", "/api/config", skip_host=True)
                    conn.putheader("Host", f"127.0.0.1:{server.server_port}")
                    conn.putheader("Origin", server.origin)
                    conn.putheader("X-Hflow-Token", server.token)
                    conn.putheader("Content-Type", "application/json")
                    conn.putheader("Content-Length", str(len(body)))
                    conn.endheaders(body)
                    response = conn.getresponse()
                    status, payload = response.status, response.read().decode("utf-8")
                finally:
                    conn.close()
                with self.subTest(reason=reason):
                    self.assertEqual(status, 400)
                    self.assertNotIn(raw, payload)
                    self.assertNotIn(secret, payload)
                    self.assertNotIn(query, payload)
                    self.assertIn(reason, json.loads(payload)["error"])
                    self.assertFalse(self.config_path.exists())
            server.shutdown()
            thread.join(3)

    def test_persisted_invalid_url_cannot_be_reenabled(self):
        user = "legacy" + "user"
        secret = "legacy" + "secret"
        raw = "https://" + user + ":" + secret + "@alerts.example.com/hook"
        self.config_path.write_text(json.dumps({
            "sre_webhook": {"url": raw, "enabled": False},
        }), encoding="utf-8")
        before = self.config_path.read_bytes()
        with self.assertRaises(ValueError) as caught:
            self.mutate("set_sre_webhook", enabled=True)
        message = str(caught.exception)
        self.assertIn("valid non-empty url", message)
        for needle in (user, secret, raw, "https://"):
            self.assertNotIn(needle, message)
        self.assertEqual(self.config_path.read_bytes(), before)
        stored = json.loads(self.config_path.read_text(encoding="utf-8"))["sre_webhook"]
        self.assertFalse(stored["enabled"])

        os.environ[contracts.ENV_HFLOW_SRE_WEBHOOK_URL] = "https://alerts.example.com/from-env"
        with self.assertRaises(ValueError) as caught:
            self.mutate("set_sre_webhook", enabled=True)
        message = str(caught.exception)
        self.assertIn("valid non-empty url", message)
        for needle in (user, secret, raw):
            self.assertNotIn(needle, message)
        self.assertEqual(self.config_path.read_bytes(), before)

    def test_credential_url_in_enabled_is_not_echoed(self):
        user = "embed" + "user"
        password = "embed" + "pass"
        query_value = "embed" + "qval"
        raw = "https://" + user + ":" + password + "@alerts.example.com/hook?" + "jwt" + "=" + query_value
        with self.assertRaises(ValueError) as caught:
            config_ui.apply_config_mutation(
                "set_sre_webhook",
                {"enabled": raw, "url": raw},
                **self.options,
            )
        message = str(caught.exception)
        for needle in (user, password, query_value, raw, "https://"):
            self.assertNotIn(needle, message)
        self.assertFalse(self.config_path.exists())

        previous_home = os.environ.get("HFLOW_HOME")
        os.environ["HFLOW_HOME"] = str(self.home)

        def restore_home() -> None:
            if previous_home is None:
                os.environ.pop("HFLOW_HOME", None)
            else:
                os.environ["HFLOW_HOME"] = previous_home

        self.addCleanup(restore_home)
        with viz_web.create_viz_server(
            db_path=self.home / "ledger.db", config_enabled=True, focus_enabled=False,
        ) as server:
            thread = threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True,
            )
            thread.start()
            body = json.dumps({
                "action": "set_sre_webhook",
                "payload": {"enabled": raw, "url": raw},
            }).encode()
            conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
            try:
                conn.putrequest("POST", "/api/config", skip_host=True)
                conn.putheader("Host", f"127.0.0.1:{server.server_port}")
                conn.putheader("Origin", server.origin)
                conn.putheader("X-Hflow-Token", server.token)
                conn.putheader("Content-Type", "application/json")
                conn.putheader("Content-Length", str(len(body)))
                conn.endheaders(body)
                response = conn.getresponse()
                status, payload = response.status, response.read().decode("utf-8")
            finally:
                conn.close()
            server.shutdown()
            thread.join(3)
        self.assertEqual(status, 400)
        for needle in (user, password, query_value, raw, "https://"):
            self.assertNotIn(needle, payload)
        self.assertFalse(self.config_path.exists())

    def test_redact_scrubs_extended_query_secrets(self):
        secret = "redact" + "secret"
        query_value = "redact" + "qval"
        message = "prefix?" + "&".join((
            "jwt=" + query_value,
            "client_assertion=" + secret,
            "session_id=" + query_value,
            "session-id=" + query_value,
            "signature=" + secret,
            "sig=" + secret,
            "credential=" + secret,
        ))
        redacted = config_ui._redact_config_error(message)
        self.assertNotIn(secret, redacted)
        self.assertNotIn(query_value, redacted)
