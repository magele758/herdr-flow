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
    is_valid_sre_node_key,
    is_valid_sre_node_target,
    sre_webhook_config,
    strip_sre_token_env,
    validate_sre_node_key,
    validate_sre_node_target,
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


def _query_url(query: str, *, scheme: str = _HTTPS, host: str = _HOST, path: str = "/hook") -> str:
    return f"{scheme}{host}{path}?{query}"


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
            (_HTTP + _HOST + "/hook\x7f", "whitespace"),
            (_HTTPS + _HOST + "/hook\n", "whitespace"),
            (_HTTPS + _HOST + ":99999/hook", "invalid port"),
            (_HTTPS + _HOST + ":notaport/hook", "invalid port"),
            (_HTTPS + _HOST + ":-1/hook", "invalid port"),
            (_HTTPS + "[::1/hook", "Invalid SRE webhook url"),
        )
        for raw, fragment in rejected:
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(ValueError, fragment):
                    validate_sre_webhook_url(raw)

    def test_rejects_all_query_strings(self) -> None:
        marker = "zv9q7"
        queries = [
            "source=hflow",
            "source=hflow&env=prod&design=v2&author=ops",
            "channel=compute&signal=open&flag",
            "tag=a;b&empty=",
            f"jwt={marker}",
            f"client_assertion={marker}",
            f"sessionid={marker}",
            f"token={marker}",
            f"api_key={marker}",
            f"a=1&token={marker}",
            f"a=1;token={marker}",
            f"%74oken={marker}",
            f"x=Bearer%20{marker}99",
            f"x=Bearer+{marker}99",
            "x=" + "sk" + "-" + marker + "12345",
            "x=" + "SK" + "-" + marker + "12345",
            "x=" + "ghp" + "_" + marker + "12345",
        ]
        cases = [(_query_url(q), q) for q in queries]
        cases.append((_url(_HTTPS) + "?", ""))
        for raw, query in cases:
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(ValueError, "query parameters") as ctx:
                    validate_sre_webhook_url(raw)
                msg = str(ctx.exception)
                self.assertIn("credentials", msg)
                self.assertNotIn(raw, msg)
                self.assertNotIn(marker, msg)
                self.assertNotIn(_HOST, msg)
                if query:
                    self.assertNotIn(query, msg)

    def test_rejects_fragments(self) -> None:
        marker = "frag987"
        cases = (
            _url(_HTTPS) + "#" + "section",
            _url(_HTTPS) + "#" + "token" + "=" + marker,
            _query_url("source=hflow") + "#" + marker,
            _url(_HTTPS) + "#",
        )
        for raw in cases:
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(ValueError, "fragment") as ctx:
                    validate_sre_webhook_url(raw)
                msg = str(ctx.exception)
                self.assertNotIn(raw, msg)
                self.assertNotIn(marker, msg)
                self.assertNotIn(_HOST, msg)

    def test_rejected_urls_never_echo_raw_url_host_or_secrets(self) -> None:
        secret = "s3cr3t91x"
        host = "priv-hook-77.example.com"
        cases = (
            ("ftp://" + "u" + ":" + secret + "@" + host + "/hook", (secret, host, "ftp://")),
            ("file:///" + secret + "/hook", (secret, "file:///")),
            (_HTTP + "?" + "token" + "=" + secret, (secret, "token")),
            (_HTTPS + "///hook?" + "api_key" + "=" + secret, (secret, "api_key")),
            (_url(_HTTPS, host=host, userinfo="u" + ":" + secret), (secret, host)),
            (_query_url("token" + "=" + secret, host=host), (secret, host)),
            (_query_url("source=" + secret, host=host), (secret, host, "source")),
            (_url(_HTTPS, host=host) + "?", (host,)),
            (_query_url("x=" + "sk" + "-" + secret, host=host), (secret, host, "sk" + "-")),
            (_url(_HTTPS, host=host) + "#" + secret, (secret, host)),
            (_url(_HTTPS, host=host, path="/a " + secret), (secret, host)),
            (_url(_HTTPS, host=host, path="/a\x01" + secret), (secret, host)),
            (_HTTPS + host + ":" + secret + "/hook", (secret, host)),
            (_HTTPS + "[::1/" + secret, (secret, "[::1")),
        )
        for raw, forbidden in cases:
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError) as ctx:
                    validate_sre_webhook_url(raw)
                msg = str(ctx.exception)
                self.assertNotIn(raw, msg)
                for needle in forbidden:
                    self.assertNotIn(needle, msg)


class SreNodeMapValidationTests(unittest.TestCase):
    def test_validate_and_check_node_keys(self) -> None:
        valid = ("gpu-1", "node.b", "ok@box", "a_b", " node.b ", "a" * 128)
        for raw in valid:
            with self.subTest(valid_key=raw):
                self.assertTrue(is_valid_sre_node_key(raw))
                self.assertEqual(validate_sre_node_key(raw), raw.strip(" "))

        invalid = (
            "",
            "   ",
            None,
            123,
            "bad key",
            "bad/key",
            "bad:key",
            "..",
            "node..b",
            "sym!",
            "node\n",
            "node\x01",
            "a" * 129,
        )
        for raw in invalid:
            with self.subTest(invalid_key=raw):
                self.assertFalse(is_valid_sre_node_key(raw))
                with self.assertRaises(ValueError):
                    validate_sre_node_key(raw)

    def test_validate_and_check_node_targets(self) -> None:
        valid = (
            "win-gpu-node-4090",
            "host:host/prod/gpu-4090",
            "host:host/tailscale-linux-nodes/linux-node-ubuntu1",
            " box-2 ",
            "node.b@dc",
            "b" * 192,
        )
        for raw in valid:
            with self.subTest(valid_target=raw):
                self.assertTrue(is_valid_sre_node_target(raw))
                self.assertEqual(validate_sre_node_target(raw), raw.strip(" "))

        invalid = (
            "",
            "   ",
            None,
            123,
            "b" * 193,
            ".",
            "..",
            "a..b",
            "host:host/../a",
            "host:./prod/gpu-4090",
            "host:host/./gpu-4090",
            "host:host/prod/.",
            "host:",
            "host:gpu-4090",
            "host:win-gpu-node-4090",
            "host:host/gpu-4090",
            "host:a/b/c/d",
            "host:host:x/prod/gpu-4090",
            "host:host/prod:1/gpu-4090",
            "host:host/prod/gpu:1",
            "other:host/prod/gpu-4090",
            "a/b",
            "a/b/c",
            "a:b",
            "host:host/scope/",
            "host:/scope/name",
            "host::name",
            "/leading",
            "trailing/",
            ":leading",
            "trailing:",
            "host:host//a",
            "bad value",
            "node\n",
            "node\r",
            "node\t",
            "node\x01",
            "node\x7f",
            "node?a=1",
            "node#frag",
        )
        for raw in invalid:
            with self.subTest(invalid_target=raw):
                self.assertFalse(is_valid_sre_node_target(raw))
                with self.assertRaises(ValueError):
                    validate_sre_node_target(raw)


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
        max_valid_target = "b" * 192
        aegis_full_ref = "host:host/tailscale-linux-nodes/linux-node-ubuntu1"
        aegis_prod_ref = "host:host/prod/gpu-4090"
        raw_map = {
            "gpu-1": "node-a",
            " node.b ": " box-2 ",
            "ok@box": "dest-1",
            "a_b": "c-d",
            "ubuntu-1": aegis_full_ref,
            "win-gpu": aegis_prod_ref,
            "max-target": max_valid_target,
            "bad key": "node-c",
            "bad/key": "node-d",
            "bad..key": "node-dot",
            "": "node-e",
            "node-f": "",
            "node-g": "bad value",
            "sym!": "node-j",
            "a" * 129: "node-h",
            "node-i": "b" * 193,
            "dot-target": "host:host/../escape",
            "dot-only": ".",
            "dot-seg": "host:./prod/gpu-4090",
            "empty-host-ref": "host:",
            "short-host-ref": "host:gpu-4090",
            "short-win-ref": "host:win-gpu-node-4090",
            "two-part-host-ref": "host:host/gpu-4090",
            "four-part-host-ref": "host:a/b/c/d",
            "plain-slash": "a/b",
            "plain-colon": "a:b",
            "trailing-host-ref": "host:host/scope/",
            "leading-slash": "/leading",
            "trailing-slash": "trailing/",
            "double-slash": "host:host//a",
            "ctrl-target": "node\x01a",
            "nl-target": "node-a\n",
            "ws-target": "node a",
        }
        got = sre_webhook_config({"sre_webhook": {"node_map": raw_map}})
        self.assertEqual(got["node_map"], {
            "gpu-1": "node-a",
            "node.b": "box-2",
            "ok@box": "dest-1",
            "a_b": "c-d",
            "ubuntu-1": aegis_full_ref,
            "win-gpu": aegis_prod_ref,
            "max-target": max_valid_target,
        })
        self.assertEqual(sre_webhook_config({"sre_webhook": {"node_map": ["gpu-1"]}})["node_map"], {})
        self.assertEqual(sre_webhook_config({"sre_webhook": {"nodeMap": {"gpu-1": "node-a"}}})["node_map"], {"gpu-1": "node-a"})

    def test_empty_or_invalid_url_forces_enabled_false(self) -> None:
        self.assertFalse(sre_webhook_config({"sre_webhook": {"enabled": True}})["enabled"])
        self.assertFalse(sre_webhook_config({"sre_webhook": {"enabled": True, "url": "   "}})["enabled"])
        for bad_url in (
            "file://" + _HOST + "/hook",
            _query_url("source=hflow"),
            _query_url("jwt=v1"),
            _url(_HTTPS) + "?",
            _query_url("token" + "=v1"),
            _query_url("a=1;" + "api_key" + "=v1"),
            _url(_HTTPS) + "#section",
        ):
            with self.subTest(bad_url=bad_url):
                invalid = sre_webhook_config({"sre_webhook": {"enabled": True, "url": bad_url}})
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

        for bad_env_url in (
            _query_url("source=hflow"),
            _query_url("jwt=v1"),
            _url(_HTTPS) + "?",
            _query_url("token" + "=v1"),
            _query_url("a=1;" + "secret" + "=v1"),
            _url(_HTTPS) + "#frag",
        ):
            with self.subTest(bad_env_url=bad_env_url):
                os.environ[ENV_HFLOW_SRE_WEBHOOK_URL] = bad_env_url
                kept_cfg = sre_webhook_config({"sre_webhook": {"url": config_url}})
                self.assertEqual(kept_cfg["url"], config_url)
                self.assertFalse(kept_cfg["enabled"])
                absent_cfg = sre_webhook_config({"sre_webhook": {}})
                self.assertEqual(absent_cfg["url"], "")
                self.assertFalse(absent_cfg["enabled"])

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


class StripSreTokenEnvTests(unittest.TestCase):
    def setUp(self) -> None:
        env = patch.dict(os.environ, {}, clear=False)
        env.start()
        self.addCleanup(env.stop)
        for key in (*_SRE_ENV_KEYS, DEFAULT_SRE_TOKEN_ENV):
            os.environ.pop(key, None)
        cfg_patch = patch("hflow.contracts.load_user_config", return_value={})
        cfg_patch.start()
        self.addCleanup(cfg_patch.stop)

    def test_strips_default_token_env_from_os_environ_without_mutating(self) -> None:
        os.environ[DEFAULT_SRE_TOKEN_ENV] = "default-tok-val"
        os.environ["HFLOW_STRIP_TEST_KEEP"] = "keep-val"
        cleaned = strip_sre_token_env()
        self.assertNotIn(DEFAULT_SRE_TOKEN_ENV, cleaned)
        self.assertEqual(cleaned.get("HFLOW_STRIP_TEST_KEEP"), "keep-val")
        self.assertEqual(os.environ.get(DEFAULT_SRE_TOKEN_ENV), "default-tok-val")

    def test_explicit_env_dict_is_copied_without_mutating_caller(self) -> None:
        caller = {DEFAULT_SRE_TOKEN_ENV: "default-tok-val", "KEEP_KEY": "ok"}
        cleaned = strip_sre_token_env(caller)
        self.assertEqual(cleaned, {"KEEP_KEY": "ok"})
        self.assertEqual(caller, {DEFAULT_SRE_TOKEN_ENV: "default-tok-val", "KEEP_KEY": "ok"})

    def test_strips_active_config_token_env(self) -> None:
        with patch(
            "hflow.contracts.load_user_config",
            return_value={"sre_webhook": {"token_env": "CUSTOM_SRE_TOKEN"}},
        ):
            cleaned = strip_sre_token_env({
                DEFAULT_SRE_TOKEN_ENV: "def-val",
                "CUSTOM_SRE_TOKEN": "cfg-val",
                "KEEP_KEY": "ok",
            })
        self.assertEqual(cleaned, {"KEEP_KEY": "ok"})

    def test_strips_raw_env_token_env_even_invalid_or_padded_and_from_passed_env(self) -> None:
        os.environ[ENV_HFLOW_SRE_TOKEN_ENV] = "  1BAD-RAW-TOKEN  "
        os.environ["1BAD-RAW-TOKEN"] = "os-raw-val"
        os.environ[DEFAULT_SRE_TOKEN_ENV] = "os-def-val"

        from_os = strip_sre_token_env()
        self.assertNotIn("1BAD-RAW-TOKEN", from_os)
        self.assertNotIn(DEFAULT_SRE_TOKEN_ENV, from_os)
        self.assertEqual(os.environ.get("1BAD-RAW-TOKEN"), "os-raw-val")

        passed = {
            ENV_HFLOW_SRE_TOKEN_ENV: "  2PASSED-RAW-TOKEN  ",
            "1BAD-RAW-TOKEN": "raw-val",
            "2PASSED-RAW-TOKEN": "passed-raw-val",
            DEFAULT_SRE_TOKEN_ENV: "def-val",
            "KEEP_KEY": "ok",
        }
        cleaned = strip_sre_token_env(passed)
        self.assertNotIn("1BAD-RAW-TOKEN", cleaned)
        self.assertNotIn("2PASSED-RAW-TOKEN", cleaned)
        self.assertNotIn(DEFAULT_SRE_TOKEN_ENV, cleaned)
        self.assertEqual(cleaned.get("KEEP_KEY"), "ok")
        self.assertIn("2PASSED-RAW-TOKEN", passed)

    def test_strips_extra_token_envs_trimming_and_ignoring_blank(self) -> None:
        cleaned = strip_sre_token_env(
            {
                DEFAULT_SRE_TOKEN_ENV: "def-val",
                "EXTRA_ONE": "v1",
                "EXTRA_TWO": "v2",
                "KEEP_KEY": "ok",
            },
            extra_token_envs=("  EXTRA_ONE  ", "", "   ", "EXTRA_TWO"),
        )
        self.assertEqual(cleaned, {"KEEP_KEY": "ok"})

    def test_handles_sre_webhook_config_exception_gracefully(self) -> None:
        os.environ[ENV_HFLOW_SRE_TOKEN_ENV] = "RAW_OS_TOKEN"
        with patch("hflow.contracts.sre_webhook_config", side_effect=RuntimeError("boom")):
            cleaned = strip_sre_token_env(
                {
                    DEFAULT_SRE_TOKEN_ENV: "def-val",
                    "RAW_OS_TOKEN": "raw-os-val",
                    ENV_HFLOW_SRE_TOKEN_ENV: "RAW_PASSED_TOKEN",
                    "RAW_PASSED_TOKEN": "raw-passed-val",
                    "EXTRA_TOKEN": "extra-val",
                    "KEEP_KEY": "ok",
                },
                extra_token_envs=(" EXTRA_TOKEN ",),
            )
        self.assertNotIn(DEFAULT_SRE_TOKEN_ENV, cleaned)
        self.assertNotIn("RAW_OS_TOKEN", cleaned)
        self.assertNotIn("RAW_PASSED_TOKEN", cleaned)
        self.assertNotIn("EXTRA_TOKEN", cleaned)
        self.assertEqual(cleaned.get("KEEP_KEY"), "ok")


class SreBundleOrderTests(unittest.TestCase):
    def test_sre_bridge_is_before_compute_pool(self) -> None:
        spec = importlib.util.spec_from_file_location("hflow_build_script_sre_contracts", BUILD_SCRIPT)
        self.assertIsNotNone(spec)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        modules = tuple(module.MODULES)
        self.assertIn("contracts", modules)
        self.assertIn("resources", modules)
        self.assertIn("sre_bridge", modules)
        self.assertIn("compute_pool", modules)
        self.assertLess(modules.index("contracts"), modules.index("resources"))
        self.assertLess(modules.index("contracts"), modules.index("compute_pool"))
        self.assertLess(modules.index("sre_bridge"), modules.index("compute_pool"))


if __name__ == "__main__":
    unittest.main()
