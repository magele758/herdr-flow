"""Contract tests for SRE webhook config validators and bundle module order."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import unittest
from unittest.mock import patch

from hflow.contracts import (
    DEFAULT_SRE_TOKEN_ENV,
    DEFAULT_SRE_WEBHOOK_TIMEOUT_SECS,
    ENV_HFLOW_SRE_TOKEN_ENV,
    ENV_HFLOW_SRE_TOKEN_FILE,
    ENV_HFLOW_SRE_WEBHOOK_URL,
    sre_webhook_config,
    validate_sre_token_env,
    validate_sre_webhook_url,
)

ROOT = Path(__file__).resolve().parent.parent
BUILD_SCRIPT = ROOT / "scripts" / "build.py"

_SRE_ENV_KEYS = (
    ENV_HFLOW_SRE_WEBHOOK_URL,
    ENV_HFLOW_SRE_TOKEN_ENV,
    ENV_HFLOW_SRE_TOKEN_FILE,
)

_HTTP = "http://"
_HTTPS = "https://"
_HOST = "alerts.example.com"


def _url(scheme: str, host: str = _HOST, path: str = "/hook", userinfo: str = "") -> str:
    auth = f"{userinfo}@" if userinfo else ""
    return f"{scheme}{auth}{host}{path}"


class SreWebhookUrlTests(unittest.TestCase):
    def test_accepts_http_and_https(self) -> None:
        cases = (
            _url(_HTTP),
            _url(_HTTPS),
            _url(_HTTPS, path=""),
            _url(_HTTPS, path=":8443/hook"),
            "  " + _url(_HTTPS) + "  ",
            "HTTPS://" + _HOST + "/Hook",
        )
        for raw in cases:
            with self.subTest(raw=raw):
                self.assertEqual(validate_sre_webhook_url(raw), raw.strip())

    def test_allow_empty_returns_blank(self) -> None:
        self.assertEqual(validate_sre_webhook_url("", allow_empty=True), "")
        self.assertEqual(validate_sre_webhook_url("   ", allow_empty=True), "")
        self.assertEqual(validate_sre_webhook_url(None, allow_empty=True), "")

    def test_rejects_empty_without_allow_empty(self) -> None:
        for raw in ("", "   ", None):
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(ValueError, "cannot be empty"):
                    validate_sre_webhook_url(raw)

    def test_rejects_disallowed_schemes_whitespace_missing_host_and_userinfo(self) -> None:
        rejected = (
            ("file://" + _HOST + "/hook", "http or https"),
            ("ftp://" + _HOST + "/hook", "http or https"),
            ("file:///tmp/hook", "http or https"),
            (_url(_HTTPS, path="/ho ok"), "whitespace"),
            (_url(_HTTP, path="/ho\nok"), "whitespace"),
            ("https://alerts.\texample.com/hook", "whitespace"),
            (_HTTP + _HOST + "/hook\x01", "whitespace"),
            (_HTTP, "hostname"),
            (_HTTPS, "hostname"),
            ("http:///hook", "hostname"),
            ("https:///hook", "hostname"),
            (_url(_HTTP, userinfo="user:pass"), "credentials"),
            (_url(_HTTPS, userinfo="user"), "credentials"),
            (_url(_HTTPS, userinfo=":secret"), "credentials"),
        )
        for raw, fragment in rejected:
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(ValueError, fragment):
                    validate_sre_webhook_url(raw)


class SreTokenEnvTests(unittest.TestCase):
    def test_accepts_legal_names(self) -> None:
        for raw in ("AEGIS_WEBHOOK_TOKEN", "_TOKEN", "A", "Ab3_x", "  ENV_TOKEN  "):
            with self.subTest(raw=raw):
                self.assertEqual(validate_sre_token_env(raw), raw.strip())

    def test_rejects_blank_symbols_and_leading_digits(self) -> None:
        for raw in ("", "   ", None, "1TOKEN", "9", "TOKEN-NAME", "bad name", "TOK.EN", "TOK!", "A B"):
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(ValueError, "Invalid SRE token env"):
                    validate_sre_token_env(raw)


class SreWebhookConfigTests(unittest.TestCase):
    def setUp(self) -> None:
        env = patch.dict(os.environ, {}, clear=False)
        env.start()
        self.addCleanup(env.stop)
        for key in _SRE_ENV_KEYS:
            os.environ.pop(key, None)

    def test_defaults(self) -> None:
        self.assertEqual(DEFAULT_SRE_TOKEN_ENV, "AEGIS_WEBHOOK_TOKEN")
        self.assertEqual(DEFAULT_SRE_WEBHOOK_TIMEOUT_SECS, 5)
        expected = {
            "enabled": False,
            "url": "",
            "token_env": "AEGIS_WEBHOOK_TOKEN",
            "token_file": "",
            "timeout_secs": 5,
            "node_map": {},
            "notify_on_doctor": False,
        }
        self.assertEqual(sre_webhook_config({}), expected)
        self.assertEqual(sre_webhook_config({"sre_webhook": {}}), expected)
        self.assertEqual(sre_webhook_config({"sre_webhook": "nope"}), expected)

    def test_snake_case_and_camel_case(self) -> None:
        url = _url(_HTTPS)
        snake = {
            "sre_webhook": {
                "enabled": True,
                "url": url,
                "token_env": "SNAKE_TOKEN",
                "token_file": "snake.token",
                "timeout_secs": 12,
                "node_map": {"gpu-1": "node-a"},
                "notify_on_doctor": True,
            }
        }
        camel = {
            "sre_webhook": {
                "enabled": True,
                "url": url,
                "tokenEnv": "CAMEL_TOKEN",
                "tokenFile": "camel.token",
                "timeoutSecs": 12,
                "nodeMap": {"gpu-1": "node-a"},
                "notifyOnDoctor": True,
            }
        }
        snake_got = sre_webhook_config(snake)
        camel_got = sre_webhook_config(camel)
        self.assertEqual(snake_got["token_env"], "SNAKE_TOKEN")
        self.assertEqual(camel_got["token_env"], "CAMEL_TOKEN")
        self.assertEqual(snake_got["token_file"], "snake.token")
        self.assertEqual(camel_got["token_file"], "camel.token")
        self.assertTrue(snake_got["notify_on_doctor"])
        self.assertTrue(camel_got["notify_on_doctor"])
        self.assertEqual(snake_got["timeout_secs"], 12)
        self.assertEqual(camel_got["timeout_secs"], 12)
        self.assertEqual(snake_got["node_map"], {"gpu-1": "node-a"})
        self.assertEqual(camel_got["node_map"], {"gpu-1": "node-a"})
        self.assertTrue(snake_got["enabled"])
        self.assertEqual(snake_got["url"], url)

        both = {
            "sre_webhook": {
                "enabled": True,
                "url": url,
                "token_env": "SNAKE_TOKEN",
                "tokenEnv": "CAMEL_TOKEN",
                "token_file": "snake.token",
                "tokenFile": "camel.token",
                "timeout_secs": 8,
                "timeoutSecs": 20,
                "node_map": {"gpu-1": "snake"},
                "nodeMap": {"gpu-1": "camel"},
                "notify_on_doctor": False,
                "notifyOnDoctor": True,
            }
        }
        got = sre_webhook_config(both)
        self.assertEqual(got["token_env"], "SNAKE_TOKEN")
        self.assertEqual(got["token_file"], "snake.token")
        self.assertEqual(got["timeout_secs"], 8)
        self.assertEqual(got["node_map"], {"gpu-1": "snake"})
        self.assertFalse(got["notify_on_doctor"])

    def test_timeout_secs_clamped_to_1_through_30(self) -> None:
        url = _url(_HTTPS)
        cases = (
            (0, 1),
            (1, 1),
            (5, 5),
            (30, 30),
            (31, 30),
            (99, 30),
            (-4, 1),
            ("12", 12),
            ("nope", 5),
            (None, 5),
            (True, 5),
            (False, 5),
        )
        for raw, expected in cases:
            with self.subTest(raw=raw):
                got = sre_webhook_config({"sre_webhook": {"url": url, "enabled": True, "timeout_secs": raw}})
                self.assertEqual(got["timeout_secs"], expected)

        camel = sre_webhook_config({"sre_webhook": {"url": url, "enabled": True, "timeoutSecs": 0}})
        self.assertEqual(camel["timeout_secs"], 1)

    def test_node_map_drops_illegal_keys_and_values(self) -> None:
        raw_map = {
            "gpu-1": "node-a",
            " node.b ": " box-2 ",
            "ok@box": "dest-1",
            "a_b": "c-d",
            "bad key": "node-c",
            "bad/key": "node-d",
            "": "node-e",
            "node-f": "",
            "node-g": "bad value",
            "sym!": "node-j",
            "a" * 129: "node-h",
            "node-i": "b" * 129,
        }
        got = sre_webhook_config({"sre_webhook": {"node_map": raw_map}})
        self.assertEqual(got["node_map"], {
            "gpu-1": "node-a",
            "node.b": "box-2",
            "ok@box": "dest-1",
            "a_b": "c-d",
        })
        self.assertEqual(sre_webhook_config({"sre_webhook": {"node_map": ["gpu-1"]}})["node_map"], {})
        self.assertEqual(sre_webhook_config({"sre_webhook": {"nodeMap": {"gpu-1": "node-a"}}})["node_map"], {"gpu-1": "node-a"})

    def test_empty_or_invalid_url_forces_enabled_false(self) -> None:
        self.assertFalse(sre_webhook_config({"sre_webhook": {"enabled": True}})["enabled"])
        self.assertFalse(sre_webhook_config({"sre_webhook": {"enabled": True, "url": "   "}})["enabled"])
        invalid = sre_webhook_config({"sre_webhook": {"enabled": True, "url": "file://" + _HOST + "/hook"}})
        self.assertEqual(invalid["url"], "")
        self.assertFalse(invalid["enabled"])
        kept = sre_webhook_config({"sre_webhook": {"url": _url(_HTTPS)}})
        self.assertEqual(kept["url"], _url(_HTTPS))
        self.assertFalse(kept["enabled"])

    def test_env_url_auto_enables_only_when_enabled_is_absent(self) -> None:
        env_url = _url(_HTTPS, path="/from-env")
        os.environ[ENV_HFLOW_SRE_WEBHOOK_URL] = "  " + env_url + " "
        absent = sre_webhook_config({"sre_webhook": {}})
        self.assertTrue(absent["enabled"])
        self.assertEqual(absent["url"], env_url)

        config_url = _url(_HTTP, path="/from-config")
        replaced = sre_webhook_config({"sre_webhook": {"url": config_url}})
        self.assertTrue(replaced["enabled"])
        self.assertEqual(replaced["url"], env_url)

        explicit_off = sre_webhook_config({
            "sre_webhook": {"enabled": False, "url": config_url},
        })
        self.assertFalse(explicit_off["enabled"])
        self.assertEqual(explicit_off["url"], env_url)

        explicit_on = sre_webhook_config({"sre_webhook": {"enabled": True}})
        self.assertTrue(explicit_on["enabled"])
        self.assertEqual(explicit_on["url"], env_url)

    def test_blank_or_invalid_env_url_does_not_override_or_enable(self) -> None:
        config_url = _url(_HTTPS, path="/from-config")
        os.environ[ENV_HFLOW_SRE_WEBHOOK_URL] = "   "
        blank = sre_webhook_config({"sre_webhook": {"url": config_url}})
        self.assertEqual(blank["url"], config_url)
        self.assertFalse(blank["enabled"])

        os.environ[ENV_HFLOW_SRE_WEBHOOK_URL] = "ftp://" + _HOST + "/hook"
        invalid = sre_webhook_config({"sre_webhook": {"url": config_url, "enabled": True}})
        self.assertEqual(invalid["url"], config_url)
        self.assertTrue(invalid["enabled"])

        os.environ[ENV_HFLOW_SRE_WEBHOOK_URL] = "file:///tmp/hook"
        skipped = sre_webhook_config({"sre_webhook": {"url": config_url}})
        self.assertEqual(skipped["url"], config_url)
        self.assertFalse(skipped["enabled"])

    def test_env_token_env_and_token_file_override(self) -> None:
        base = {"sre_webhook": {"token_env": "CONFIG_TOKEN", "token_file": "config.token"}}
        os.environ[ENV_HFLOW_SRE_TOKEN_ENV] = "  ENV_TOKEN  "
        os.environ[ENV_HFLOW_SRE_TOKEN_FILE] = "  env.token  "
        got = sre_webhook_config(base)
        self.assertEqual(got["token_env"], "ENV_TOKEN")
        self.assertEqual(got["token_file"], "env.token")

        os.environ[ENV_HFLOW_SRE_TOKEN_ENV] = "1BAD"
        os.environ[ENV_HFLOW_SRE_TOKEN_FILE] = "   "
        kept = sre_webhook_config(base)
        self.assertEqual(kept["token_env"], "CONFIG_TOKEN")
        self.assertEqual(kept["token_file"], "config.token")

        fallback = sre_webhook_config({"sre_webhook": {"token_env": "bad name", "tokenEnv": "also bad"}})
        self.assertEqual(fallback["token_env"], "AEGIS_WEBHOOK_TOKEN")

        camel_env = sre_webhook_config({"sre_webhook": {"tokenEnv": "CAMEL_TOKEN", "tokenFile": "camel.token"}})
        self.assertEqual(camel_env["token_env"], "CAMEL_TOKEN")
        self.assertEqual(camel_env["token_file"], "camel.token")


class SreBundleOrderTests(unittest.TestCase):
    def test_sre_bridge_is_before_compute_pool(self) -> None:
        spec = importlib.util.spec_from_file_location("hflow_build_script_sre_contracts", BUILD_SCRIPT)
        self.assertIsNotNone(spec)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        modules = tuple(module.MODULES)
        self.assertIn("sre_bridge", modules)
        self.assertIn("compute_pool", modules)
        self.assertLess(modules.index("sre_bridge"), modules.index("compute_pool"))


if __name__ == "__main__":
    unittest.main()
