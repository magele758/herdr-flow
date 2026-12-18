"""CLI contracts for SRE webhook configuration and compute alerts."""

from contextlib import redirect_stderr, redirect_stdout
from io import BytesIO, StringIO
import argparse
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import urlunsplit

from hflow import cli, sre_bridge
from hflow.contracts import EXIT_FAILED, EXIT_INVALID_INPUT, EXIT_OK
from hflow.sre_bridge import SreAlertResult


_URL = "https://alerts.example.test/hook"
_SECRET = "sre-plaintext-token-must-not-leak"
_TOKEN_ENVS = (
    "HFLOW_SRE_WEBHOOK_URL",
    "HFLOW_SRE_TOKEN_ENV",
    "HFLOW_SRE_TOKEN_FILE",
    "AEGIS_WEBHOOK_TOKEN",
    "SRE_ALERT_TOKEN",
)
_PUBLIC_KEYS = {
    "ok", "skipped", "status_code", "event_id", "reason", "error",
}


class _Response:
    def __init__(self, status):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def getcode(self):
        return self.status

    def read(self):
        return b""

    def close(self):
        return None


class _Opener:
    def __init__(self, fn):
        self.open = fn


class CliSreTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.home = self.root / "hflow-home"
        self.home.mkdir()
        self.config_path = self.home / "config.json"
        self.saved_env = {
            key: os.environ[key]
            for key in list(os.environ)
            if key.startswith("HFLOW_") or key in _TOKEN_ENVS
        }

        def restore():
            for key in list(os.environ):
                if key.startswith("HFLOW_") or key in _TOKEN_ENVS:
                    os.environ.pop(key, None)
            os.environ.update(self.saved_env)

        for key in list(self.saved_env):
            os.environ.pop(key, None)
        os.environ["HFLOW_HOME"] = str(self.home)
        self.addCleanup(restore)

    def call(self, *args):
        stdout, stderr = StringIO(), StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = cli.main(list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def invoke(self, *args, status=EXIT_OK):
        code, out, err = self.call(*args, "--json")
        self.assertEqual(code, status, err or out)
        self.assertNotIn(_SECRET, out)
        self.assertNotIn(_SECRET, err)
        return json.loads(out) if out else None

    def stored(self):
        if not self.config_path.exists():
            return {}
        return json.loads(self.config_path.read_text(encoding="utf-8"))

    def test_set_sre_saves_public_fields_without_token(self):
        os.environ["AEGIS_WEBHOOK_TOKEN"] = _SECRET
        token_file = self.home / "sre.token"
        token_file.write_text(_SECRET + "\n", encoding="utf-8")
        token_file.chmod(0o600)
        reply = self.invoke(
            "config", "set-sre", "--enable", "--url", _URL,
            "--token-env", "SRE_ALERT_TOKEN", "--token-file", str(token_file),
            "--timeout", "8", "--notify-on-doctor",
            "--node-map", "gpu-1=node-a,gpu-2=node-b", "--node-map", "lab=node-c",
        )
        webhook = reply["state"]["sre_webhook"]
        self.assertEqual(reply["action"], "set_sre_webhook")
        self.assertTrue(webhook["enabled"])
        self.assertEqual(webhook["url"], _URL)
        self.assertEqual(webhook["token_env"], "SRE_ALERT_TOKEN")
        self.assertEqual(webhook["token_file"], str(token_file))
        self.assertEqual(webhook["timeout_secs"], 8)
        self.assertTrue(webhook["notify_on_doctor"])
        self.assertEqual(webhook["node_map"], {"gpu-1": "node-a", "gpu-2": "node-b", "lab": "node-c"})
        self.assertNotIn("token", webhook)
        stored = self.stored()["sre_webhook"]
        self.assertNotIn("token", stored)
        self.assertNotIn(_SECRET, json.dumps(stored))
        code, out, err = self.call("config", "set-sre", "--disable", "--no-notify-on-doctor")
        self.assertEqual(code, EXIT_OK, err)
        self.assertNotIn(_SECRET, out + err)
        self.assertIn("enabled=false", out)
        self.assertIn("token_configured=true", out)
        self.assertTrue(webhook["token_configured"])
        disabled = self.stored()["sre_webhook"]
        self.assertFalse(disabled["enabled"])
        self.assertFalse(disabled["notify_on_doctor"])
        self.assertEqual(disabled["url"], _URL)

    def test_node_map_merges_and_clear_starts_empty(self):
        self.invoke(
            "config", "set-sre", "--url", _URL,
            "--node-map", "gpu-1=node-a,lab=node-b",
        )
        merged = self.invoke(
            "config", "set-sre", "--node-map", "lab=node-c,extra=node-d",
        )["state"]["sre_webhook"]["node_map"]
        self.assertEqual(merged, {"gpu-1": "node-a", "lab": "node-c", "extra": "node-d"})
        cleared = self.invoke("config", "set-sre", "--clear-node-map")["state"]["sre_webhook"]["node_map"]
        self.assertEqual(cleared, {})
        replaced = self.invoke(
            "config", "set-sre", "--clear-node-map", "--node-map", "only=node-z",
        )["state"]["sre_webhook"]["node_map"]
        self.assertEqual(replaced, {"only": "node-z"})

    def test_reset_removes_sre_webhook_and_plain_view_is_read_only(self):
        self.invoke("config", "set-sre", "--url", _URL, "--timeout", "9")
        before = self.config_path.read_bytes()
        viewed = self.invoke("config", "set-sre")
        self.assertEqual(self.config_path.read_bytes(), before)
        self.assertFalse(viewed["enabled"])
        self.assertEqual(viewed["url"], _URL)
        self.assertEqual(viewed["timeout_secs"], 9)
        self.assertFalse(viewed["token_configured"])
        self.assertNotIn("token", viewed)
        code, out, err = self.call("config", "set-sre")
        self.assertEqual(code, EXIT_OK, err)
        self.assertNotIn("Saved", out)
        self.assertIn("token_configured=false", out)
        self.assertNotIn(_SECRET, out + err)
        self.assertEqual(self.config_path.read_bytes(), before)
        reset = self.invoke("config", "set-sre", "--reset")
        self.assertEqual(reset["action"], "reset_sre_webhook")
        self.assertNotIn("sre_webhook", self.stored())
        self.assertFalse(reset["state"]["sre_webhook"]["enabled"])
        self.assertEqual(reset["state"]["sre_webhook"]["url"], "")
        missing = self.root / "empty-home"
        missing.mkdir()
        os.environ["HFLOW_HOME"] = str(missing)
        code, out, err = self.call("config", "set-sre", "--json")
        self.assertEqual(code, EXIT_OK, err)
        self.assertFalse((missing / "config.json").exists())
        self.assertFalse(json.loads(out)["token_configured"])

    def test_invalid_sre_args_fail_without_leaking_credentials(self):
        userinfo = "user" + ":" + _SECRET
        bad_url = urlunsplit(("https", f"{userinfo}@alerts.example.test", "/hook", "", ""))
        cases = (
            ("config", "set-sre", "--node-map", "gpu-1"),
            ("config", "set-sre", "--node-map", "=node-a"),
            ("config", "set-sre", "--node-map", "gpu-1="),
            ("config", "set-sre", "--node-map", ""),
            ("config", "set-sre", "--node-map", "bad key=node-a"),
            ("config", "set-sre", "--enable"),
            ("config", "set-sre", "--timeout", "0"),
            ("config", "set-sre", "--timeout", "31"),
            ("config", "set-sre", "--token-env", "not valid"),
            ("config", "set-sre", "--reset", "--url", _URL),
            ("config", "set-sre", "--enable", "--url", bad_url),
        )
        for args in cases:
            with self.subTest(args=args):
                code, out, err = self.call(*args)
                self.assertEqual(code, EXIT_INVALID_INPUT, err or out)
                blob = out + err
                self.assertNotIn(_SECRET, out)
                self.assertNotIn(_SECRET, err)
                self.assertNotIn(userinfo, blob)
                self.assertNotIn(bad_url, blob)
                for arg in args:
                    if isinstance(arg, str) and "://" in arg:
                        self.assertNotIn(arg, blob)
        self.assertEqual(self.call("config", "set-sre", "--enable", "--disable")[0], EXIT_INVALID_INPUT)
        self.assertEqual(
            self.call("config", "set-sre", "--notify-on-doctor", "--no-notify-on-doctor")[0],
            EXIT_INVALID_INPUT,
        )
        self.assertFalse(self.config_path.exists())

    def test_env_url_disable_then_enable(self):
        env_url = "https://alerts.example.test/from-env"
        os.environ["HFLOW_SRE_WEBHOOK_URL"] = env_url
        disabled = self.invoke("config", "set-sre", "--disable")
        self.assertFalse(disabled["state"]["sre_webhook"]["enabled"])
        enabled = self.invoke("config", "set-sre", "--enable")
        webhook = enabled["state"]["sre_webhook"]
        self.assertTrue(webhook["enabled"])
        self.assertEqual(webhook["url"], env_url)
        stored = self.stored()["sre_webhook"]
        self.assertTrue(stored["enabled"])
        self.assertFalse(str(stored.get("url") or "").strip())

    def test_node_map_accepts_hostname_and_scoped_host_ref(self):
        short_host = "win-gpu-node-4090"
        scoped = "host:host/fleet/NAME"
        webhook = self.invoke(
            "config", "set-sre", "--url", _URL,
            "--node-map", f"gpu-1={short_host},edge={scoped}",
        )["state"]["sre_webhook"]
        self.assertEqual(webhook["node_map"], {"gpu-1": short_host, "edge": scoped})
        illegal = "host:host/../a"
        code, out, err = self.call("config", "set-sre", "--node-map", "gpu-1=" + illegal)
        self.assertEqual(code, EXIT_INVALID_INPUT, err or out)
        self.assertNotIn(illegal, out + err)
        self.assertEqual(
            self.stored()["sre_webhook"]["node_map"],
            {"gpu-1": short_host, "edge": scoped},
        )

    def test_credential_query_and_bad_scheme_urls_are_not_echoed(self):
        secret = "sre" + "querysecret"
        query = "token" + "=" + secret
        query_url = urlunsplit(("https", "alerts.example.test", "/hook", query, ""))
        scheme_url = urlunsplit(("ftp", "alerts.example.test", "/hook", "", ""))
        for raw in (query_url, scheme_url):
            for extra in ((), ("--json",)):
                with self.subTest(raw=raw, extra=extra):
                    code, out, err = self.call("config", "set-sre", "--enable", "--url", raw, *extra)
                    blob = out + err
                    self.assertEqual(code, EXIT_INVALID_INPUT, blob)
                    self.assertNotIn(raw, blob)
                    self.assertNotIn(secret, blob)
                    self.assertNotIn(query, blob)
                    if extra == ("--json",) and out.strip():
                        rendered = json.dumps(json.loads(out), ensure_ascii=False)
                        self.assertNotIn(raw, rendered)
                        self.assertNotIn(secret, rendered)
                        self.assertNotIn(query, rendered)
        self.assertFalse(self.config_path.exists())

    def test_positional_credential_url_is_not_echoed(self):
        user = "wf" + "user"
        password = "wf" + "pass"
        query_value = "wf" + "qval"
        raw = "https://" + user + ":" + password + "@alerts.example.test/hook?" + "credential" + "=" + query_value
        code, out, err = self.call("config", "set-sre", raw)
        blob = out + err
        self.assertNotEqual(code, 0)
        for needle in (user, password, query_value, raw, "https://"):
            self.assertNotIn(needle, blob)
        self.assertFalse(self.config_path.exists())

    def test_short_host_name_refs_are_rejected(self):
        self.invoke("config", "set-sre", "--url", _URL, "--node-map", "gpu-1=node-a")
        for target in ("host:short", "host:NAME"):
            with self.subTest(target=target):
                code, out, err = self.call("config", "set-sre", "--node-map", "a=" + target)
                self.assertEqual(code, EXIT_INVALID_INPUT, err or out)
                self.assertEqual(self.stored()["sre_webhook"]["node_map"], {"gpu-1": "node-a"})

    def test_v1_subcommands_inherit_redacting_parser(self):
        parser = cli.build_parser()
        self.assertIsInstance(parser, cli._RedactingArgumentParser)
        subparsers = [action for action in parser._actions if isinstance(action, argparse._SubParsersAction)]
        self.assertEqual(len(subparsers), 1)
        choices = subparsers[0].choices
        for name in ("doctor", "spawn", "config"):
            self.assertIsInstance(choices[name], cli._RedactingArgumentParser)
        config_subs = [
            action for action in choices["config"]._actions
            if isinstance(action, argparse._SubParsersAction)
        ]
        self.assertIsInstance(config_subs[0].choices["set-sre"], cli._RedactingArgumentParser)

    def test_doctor_notify_sre_keeps_ok_exit_and_hides_token(self):
        os.environ["AEGIS_WEBHOOK_TOKEN"] = _SECRET
        alerts = [
            {"ok": True, "skipped": False, "status_code": 200, "event_id": "evt-1", "reason": "", "error": ""},
            {"ok": False, "skipped": True, "status_code": 0, "event_id": "", "reason": "missing_token", "error": ""},
            {
                "ok": False, "skipped": False, "status_code": 401, "event_id": "evt-2",
                "reason": "http_error", "error": "boom " + _SECRET,
            },
        ]
        ready = {
            "ok": True, "summary": "1/1 compute nodes ready", "nodes": [], "sre_alerts": alerts,
        }
        failed = {"ok": False, "summary": "0/1 compute nodes ready", "nodes": [], "sre_alerts": alerts[:1]}
        with patch.object(cli, "ComputePool") as pool_cls:
            pool = pool_cls.return_value
            pool.doctor.return_value = ready
            payload = self.invoke("compute", "doctor", "--notify-sre")
            code, out, err = self.call("compute", "doctor", "--notify-sre")
            pool.doctor.return_value = failed
            failed_code, failed_out, failed_err = self.call("compute", "doctor", "--notify-sre")
            pool.doctor.return_value = {"ok": True, "summary": "1/1 compute nodes ready", "nodes": []}
            plain_code, plain_out, plain_err = self.call("compute", "doctor")
        self.assertEqual(pool.doctor.call_args_list[0].kwargs, {"notify_sre": True})
        self.assertEqual(pool.doctor.call_args_list[1].kwargs, {"notify_sre": True})
        self.assertEqual(pool.doctor.call_args_list[2].kwargs, {"notify_sre": True})
        self.assertEqual(pool.doctor.call_args_list[3].kwargs, {"notify_sre": None})
        self.assertEqual(payload["ok"], True)
        self.assertEqual(payload["sre_alerts"][2]["error"], "boom [REDACTED]")
        self.assertNotIn("token", payload["sre_alerts"][0])
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("sre_alerts sent=1 skipped=1 failed=1", out)
        self.assertNotIn(_SECRET, out + err)
        self.assertEqual(failed_code, EXIT_FAILED, failed_err)
        self.assertIn("sre_alerts sent=1 skipped=0 failed=0", failed_out)
        self.assertEqual(plain_code, EXIT_OK, plain_err)
        self.assertNotIn("sre_alerts", plain_out)

    def test_test_sre_success_unconfigured_auth_and_host(self):
        code, out, err = self.call("compute", "test-sre", "--json")
        self.assertEqual(code, EXIT_FAILED, err or out)
        skipped = json.loads(out)
        self.assertEqual(set(skipped), _PUBLIC_KEYS)
        self.assertFalse(skipped["ok"])
        self.assertTrue(skipped["skipped"])
        self.assertEqual(skipped["reason"], "disabled")
        self.assertNotIn(_SECRET, out + err)

        os.environ["AEGIS_WEBHOOK_TOKEN"] = _SECRET
        self.invoke("config", "set-sre", "--enable", "--url", _URL, "--token-env", "AEGIS_WEBHOOK_TOKEN")
        seen = []

        def _open(request, timeout=None):
            seen.append(getattr(request, "unredirected_hdrs", {}).get("Authorization", ""))
            return _Response(200)

        with patch.object(sre_bridge, "build_opener", return_value=_Opener(_open)):
            code, out, err = self.call("compute", "test-sre", "--json")
            text_code, text, text_err = self.call("compute", "test-sre")
        self.assertEqual(code, EXIT_OK, err or out)
        sent = json.loads(out)
        self.assertEqual(set(sent), _PUBLIC_KEYS)
        self.assertTrue(sent["ok"])
        self.assertFalse(sent["skipped"])
        self.assertEqual(sent["status_code"], 200)
        self.assertTrue(sent["event_id"])
        self.assertNotIn(_SECRET, out + err)
        self.assertTrue(seen and seen[0].endswith(_SECRET))
        self.assertEqual(text_code, EXIT_OK, text_err)
        self.assertIn("ok=true", text)
        self.assertNotIn(_SECRET, text + text_err)

        def _denied(request, timeout=None):
            raise HTTPError(_URL, 401, "denied", hdrs=None, fp=BytesIO(b""))

        with patch.object(sre_bridge, "build_opener", return_value=_Opener(_denied)):
            code, out, err = self.call("compute", "test-sre", "--host", "gpu-1", "--json")
        self.assertEqual(code, EXIT_FAILED, err or out)
        denied = json.loads(out)
        self.assertFalse(denied["ok"])
        self.assertEqual(denied["status_code"], 401)
        self.assertEqual(denied["reason"], "http_error")
        self.assertNotIn(_SECRET, out + err)

        with patch.object(
            sre_bridge.SreReporter, "send_test_alert",
            return_value=SreAlertResult(ok=True, status_code=204, event_id="evt-host"),
        ) as send:
            self.invoke("compute", "test-sre", "--host", "gpu-1")
            self.invoke("compute", "test-sre")
        self.assertEqual(send.call_args_list[0].kwargs, {"host_alias": "gpu-1"})
        self.assertEqual(send.call_args_list[1].kwargs, {"host_alias": "local"})
