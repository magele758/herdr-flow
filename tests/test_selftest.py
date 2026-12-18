"""Unit tests and incident fixture auto-replay for hflow staircase selftest (L0-L3)."""

from __future__ import annotations

from contextlib import contextmanager, redirect_stdout
from io import StringIO
import errno
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory as _StdTemporaryDirectory


class TemporaryDirectory(_StdTemporaryDirectory):
    """Delete the temp tree only after background adapt checks release it."""

    def cleanup(self) -> None:
        try:
            from hflow import adapt_hooks

            adapt_hooks.wait_for_idle(30.0)
        except Exception:
            pass
        last_error: OSError | None = None
        for _ in range(8):
            try:
                super().cleanup()
                return
            except OSError as exc:
                if exc.errno != errno.ENOTEMPTY:
                    raise
                last_error = exc
                time.sleep(0.05)
        if last_error is not None:
            raise last_error
from types import SimpleNamespace
import time
import unittest
from unittest import mock

from hflow import cli, resources, selftest, v1_driver
from hflow.contracts import ExecutionSpec
from hflow.executor import HerdrFleetWorkerExecutor
from hflow.contracts import (
    EXIT_COMPAT_ERROR,
    EXIT_FAILED,
    EXIT_FORBIDDEN,
    EXIT_OK,
    RunnerHealth,
)
from hflow.ledger import Ledger

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures" / "incidents"


def _proc(stdout: str = "", stderr: str = "", returncode: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(args=[], returncode=returncode, stdout=stdout, stderr=stderr)


def _cmd_nonce(cmd: object) -> str:
    blob = " ".join(str(part) for part in (cmd or []))
    match = re.search(r"HFLOW_SMOKE_[0-9a-fA-F]{8}", blob)
    return match.group(0) if match else ""


_PROTECTED_HOME_MARKERS = (".codex", ".grok", ".cursor", ".claude", ".gemini", ".omp")


def _fresh_grok_catalog() -> dict[str, object]:
    """Eligible grok catalog so smoke and profile checks do not read the host home."""
    return {
        "schema_version": 1,
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "ttl_secs": 86400,
        "clis": {
            "grok": {
                "binary": "grok",
                "ok": True,
                "default_model": "grok-5",
                "models": [{
                    "cli": "grok",
                    "model_id": "grok-5",
                    "family": "grok",
                    "display_name": "Grok 5 (600K context)",
                    "context_tokens": 600000,
                }],
            }
        },
    }


@contextmanager
def _isolated_cli_home():
    with TemporaryDirectory() as tmp:
        fake_home = Path(tmp) / "host-home"
        fake_home.mkdir()
        for marker in _PROTECTED_HOME_MARKERS:
            (fake_home / marker).mkdir()
        (fake_home / ".claude.json").write_text("{}", encoding="utf-8")
        with mock.patch.dict(os.environ), mock.patch.object(Path, "home", return_value=fake_home):
            # A worker's ledger path takes precedence over each fixture's HFLOW_HOME.
            os.environ.pop("HFLOW_LEDGER_DB", None)
            yield fake_home


class AdaptDirectoryCleanupTests(unittest.TestCase):
    def test_temp_home_cleanup_waits_for_adapt_writer(self) -> None:
        import threading

        from hflow import adapt_hooks

        started = threading.Event()
        release = threading.Event()

        def writer(cli: str, **kwargs: object) -> dict[str, object]:
            directory = Path(str(kwargs["hflow_home"])) / "adapt"
            directory.mkdir(parents=True, exist_ok=True)
            started.set()
            deadline = time.monotonic() + 3
            while not release.is_set() and time.monotonic() < deadline:
                temporary = directory / ".caps.json.race"
                temporary.write_text("{}\n", encoding="utf-8")
                os.replace(temporary, directory / "caps.json")
            return {}

        home: Path | None = None
        try:
            with TemporaryDirectory() as tmp:
                home = Path(tmp) / "hflow-home"
                home.mkdir()
                self.assertTrue(adapt_hooks.schedule_post_task_check(
                    "grok",
                    attempt_id="race",
                    run_id="race",
                    hflow_home=home,
                    runner_fn=writer,
                ))
                self.assertTrue(started.wait(2))
                threading.Thread(target=lambda: (time.sleep(0.2), release.set()), daemon=True).start()
        finally:
            release.set()
        self.assertIsNotNone(home)
        assert home is not None
        self.assertFalse(home.exists())


class RedactionAndClassificationTests(unittest.TestCase):
    def test_redact_incident_text_scrubs_all_sensitive_classes_and_clamps(self) -> None:
        dirty = (
            "\x1b[31mFatal error at "
            + "/Users/" + "jdoe/private-repo/main.py "
            + "and " + "/home/" + "ops/secret.sh "
            + "and " + "C:\\Users\\" + "jdoe\\cfg.json "
            + "host=" + "100.64." + "9.8 "
            + "lan=" + "192.168." + "10.2 "
            + "dom=node." + "ts." + "net "
            + "alias=" + "cq" + "jump "
            + "ssh=root@" + "10.2." + "3.4 "
            + "hook=https://" + "open." + "feishu.cn/open-apis/bot/v2/hook/" + "xyz999 "
            + "tok=" + "sk" + "-abcdefghijklmnop123456 "
            + "gh=" + "ghp" + "_1234567890abcdefghij9876 "
            + "Bearer " + ("abcd" * 8) + " "
            + "API_KEY=supersecret9999 "
            + "mail=ops@" + "realcorp" + ".io "
            + "model=" + "corpgw" + "/" + "anthropic/claude-opus-5 "
            + "abs=/var/secrets/key.pem\x1b[0m"
        )
        redacted = selftest.redact_incident_text(dirty)
        self.assertLessEqual(len(redacted), 500)
        self.assertNotIn("\x1b", redacted)
        self.assertIn("<REDACTED_SECRET>", redacted)
        self.assertIn("<REDACTED_HOST>", redacted)
        self.assertIn("<REDACTED_URL>", redacted)
        self.assertIn("<REDACTED_EMAIL>", redacted)
        self.assertIn("<GATEWAY>/anthropic/claude-opus-5", redacted)
        leaks = selftest.assert_privacy_clean(redacted, strict=True, allow_test_placeholders=False)
        self.assertEqual(leaks, [], f"Redacted text still leaked: {leaks}\nText: {redacted}")

        long_text = "Error: " + ("x" * 800)
        self.assertEqual(len(selftest.redact_incident_text(long_text)), 500)

        # Quoted JSON secrets (lowercase / camelCase, spaces/commas, or clipped closing quote) must be scrubbed.
        json_secret = '{"api_key": "demo_key, with space 987654", "accessToken": "demo_tok_123456789", "error": "insufficient_quota"}'
        redacted_json = selftest.redact_incident_text(json_secret)
        self.assertNotIn("demo_key", redacted_json)
        self.assertNotIn("987654", redacted_json)
        self.assertNotIn("demo_tok_123456789", redacted_json)
        self.assertIn("<REDACTED_SECRET>", redacted_json)
        self.assertIn("insufficient_quota", redacted_json)

        clipped_secret = '{"error": "insufficient_quota", "api_key": "very_long_clipped_secret_value_without_closing_quote'
        redacted_clipped = selftest.redact_incident_text(clipped_secret)
        self.assertNotIn("very_long_clipped_secret", redacted_clipped)
        self.assertIn("<REDACTED_SECRET>", redacted_clipped)

    def test_classify_incident_categories_and_fingerprint_stability(self) -> None:
        cases = (
            ("Error: additionalDirectories is not supported", {}, "cli_flag_drift"),
            ("cursor-agent --list-models does not contain claude-opus-4-0-high", {}, "model_not_found"),
            ("Error: no such model 'gpt-x'", {}, "model_not_found"),
            ("unrecognized model slug", {}, "model_not_found"),
            ("model not supported by this CLI", {}, "model_not_found"),
            ("model foo is not available in your plan", {}, "model_not_found"),
            ("error: unexpected argument '--foo' found", {}, "cli_flag_drift"),
            ("invalid value for '--mode'", {}, "cli_flag_drift"),
            ("unexpected value 'bar' for option", {}, "cli_flag_drift"),
            ("this model has been retired", {}, "model_retirement"),
            ("stale pin detected: model drift versus live catalog", {}, "model_drift"),
            ("cli_flag_deprecation: -c marked Deprecated", {}, "cli_flag_deprecation"),
            ("Session creation failed: EACCES: permission denied", {}, "startup_fatal"),
            ("HTTP 429 rate limit exceeded for quota bucket", {}, "auth_or_quota"),
            ("Compacting conversation context complete", {"source": "idle_no_ready"}, "compaction_stall"),
            ("AssertionError: expected 1 == 2", {"source": "qa_loop"}, "repeated_qa_error"),
            ("CLI probe timeout after 10s", {}, "probe_timeout"),
            ("Totally novel benign note", {}, "unknown"),
        )
        for text, kwargs, expected_cat in cases:
            with self.subTest(expected=expected_cat):
                cat, fp, hint = selftest.classify_incident(text, **kwargs)
                self.assertEqual(cat, expected_cat)
                self.assertEqual(len(fp), 16)
                self.assertTrue(hint)

        _, fp1, _ = selftest.classify_incident("2026-12-03T01:02:03Z Error: unknown option '--foo' at /var/a/x.py:12")
        _, fp2, _ = selftest.classify_incident("\x1b[31m2026-12-04T09:10:11Z Error: unknown option '--foo' at /tmp/b/y.py:99\x1b[0m")
        self.assertEqual(fp1, fp2)

    def test_classify_incident_quota_exhausted_hints_failover(self) -> None:
        cat, fp, hint = selftest.classify_incident("worker stopped", failure_domain="quota_exhausted")
        self.assertEqual(cat, "auth_or_quota")
        self.assertEqual(len(fp), 16)
        self.assertIn("Automatic failover", hint)
        self.assertIn("account quota", hint)
        self.assertIn("hflow models show", hint)

        text_cat, _, text_hint = selftest.classify_incident("APIError: credit balance is too low")
        self.assertEqual(text_cat, "auth_or_quota")
        self.assertIn("hflow models show", text_hint)

        plain_cat, _, plain_hint = selftest.classify_incident("authentication required")
        self.assertEqual(plain_cat, "auth_or_quota")
        self.assertNotIn("Automatic failover", plain_hint)

    def test_record_incident_redacts_dedups_and_never_raises(self) -> None:
        self.assertIsNone(selftest.record_incident(None, text="boom"))
        self.assertIsNone(selftest.record_incident(SimpleNamespace(), text="boom"))

        class BrokenLedger:
            def upsert_incident(self, _rec):
                raise RuntimeError("disk full")

        self.assertIsNone(selftest.record_incident(BrokenLedger(), text="boom"))

        with TemporaryDirectory() as tmp:
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            dirty = "Error: unknown option '--bad' at " + "/Users/" + "jdoe/repo/a.py"
            r1 = selftest.record_incident(ledger, text=dirty, runner_id="grok", binary="grok")
            r2 = selftest.record_incident(ledger, text=dirty, runner_id="grok", binary="grok")
            self.assertIsNotNone(r1)
            self.assertIsNotNone(r2)
            assert r1 is not None and r2 is not None
            self.assertEqual(r1["incident_id"], r2["incident_id"])
            self.assertEqual(r2["count"], 2)
            self.assertEqual(r2["category"], "cli_flag_drift")
            self.assertEqual(selftest.assert_privacy_clean(r2["excerpt_redacted"], strict=True), [])


class BuiltinOfflineSelftestTests(unittest.TestCase):
    def test_run_builtin_l0_passes(self) -> None:
        checks = selftest.run_builtin_l0()
        self.assertGreaterEqual(len(checks), 6)
        failed = [c for c in checks if c.status == "FAIL"]
        self.assertEqual(failed, [], f"Built-in L0 failures: {failed}")

    def test_run_builtin_l1_sandboxed_never_writes_real_home(self) -> None:
        with TemporaryDirectory() as tmp:
            canary_home = Path(tmp) / "canary-hflow-home"
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(canary_home)}, clear=False):
                os.environ.pop("HFLOW_LEDGER_DB", None)
                checks = selftest.run_builtin_l1()
            self.assertFalse(canary_home.exists(), "Built-in L1 must never touch HFLOW_HOME")
            by_id = {c.id: c for c in checks}
            for req in (
                "l1.ledger_comms_memory",
                "l1.mock_verify",
                "l1.graph_renders",
                "l1.viz_web_loopback",
                "l1.worker_guard_subprocess",
            ):
                self.assertIn(req, by_id)
                self.assertEqual(by_id[req].status, "PASS", f"{req} failed: {by_id[req]}")


class ShellHygieneTests(unittest.TestCase):
    @staticmethod
    def _probe(ps_output: str, terminals: object) -> selftest.CheckResult:
        def fake_run(command, **_kwargs):
            if command == ["ps", "-eo", "pid=,ppid=,comm="]:
                return _proc(ps_output)
            raise AssertionError(f"Unexpected command: {command}")

        def inventory():
            if isinstance(terminals, str):
                return json.loads(terminals)
            return terminals

        return selftest._probe_shell_hygiene(
            "hc", run_cmd=fake_run, is_posix=True, inventory_fn=inventory,
        )

    def test_pass_counts_login_shells_daemons_and_only_finished_terminals(self) -> None:
        ps_output = (
            " 10 1 -zsh\n"
            " 11 10 /bin/zsh\n"
            " 12 10 /opt/test dir/gitstatusd-platform\n"
            " 13 1 zsh-helper\n"
            " nope 1 zsh\n"
            " 14 nope zsh\n"
            " 15 1\n"
        )
        terminals = [
            {"name": "hf-complete", "state": "finished"},
            {"name": "user-terminal", "state": "finished"},
            {"state": "finished"},
            {"name": "hf-active", "state": "running"},
            {"name": "unrelated"},
            None,
        ]
        expected_detail = "total_zsh=2 orphan_zsh=1 gitstatusd=1 finished_hc=3 finished_hf=1"
        for payload in (terminals, {"terminals": terminals}):
            with self.subTest(payload=type(payload).__name__):
                check = self._probe(ps_output, payload)
                self.assertEqual(check.id, "l2.core.shell_hygiene")
                self.assertEqual(check.tier, "l2")
                self.assertEqual(check.status, "PASS")
                self.assertEqual(check.detail, expected_detail)

    def test_each_warning_threshold_is_inclusive(self) -> None:
        cases = (
            ("orphan_zsh", 15, lambda pid: f"{pid} 1 zsh"),
            ("total_zsh", 60, lambda pid: f"{pid} 2 zsh"),
            ("gitstatusd", 12, lambda pid: f"{pid} 2 gitstatusd"),
            ("finished_hc", 25, None),
        )
        for metric, limit, process in cases:
            for count, status in ((limit - 1, "PASS"), (limit, "WARN")):
                with self.subTest(metric=metric, count=count):
                    ps_output = "1 0 init\n"
                    terminals = []
                    if process is None:
                        terminals = [{"name": f"terminal-{i}", "state": "finished"} for i in range(count)]
                    else:
                        ps_output += "\n".join(process(pid) for pid in range(10, count + 10))
                    check = self._probe(ps_output, terminals)
                    self.assertEqual(check.status, status)
                    self.assertIn(f"{metric}={count}", check.detail.split())
                    if status == "WARN":
                        self.assertEqual(check.failure_domain, "shell_hygiene")
                        if process is None:
                            self.assertIn("hflow prune --apply", check.remediation)
                        else:
                            self.assertIn("$HC_TERMINAL_ID", check.remediation)
                            self.assertIn("gitstatusd", check.remediation)
                            self.assertIn("~/.zshrc", check.remediation)

    def test_shell_storm_and_combined_warning_render_in_doctor_report(self) -> None:
        ps_output = "\n".join(
            [f"{pid} 1 zsh" for pid in range(10, 25)]
            + [f"{pid} 2 gitstatusd-platform" for pid in range(25, 37)]
        )
        for finished_count in (0, 25):
            with self.subTest(finished_count=finished_count):
                terminals = [{"name": f"hf-{i}", "state": "finished"} for i in range(finished_count)]
                check = self._probe(ps_output, terminals)
                self.assertEqual(check.status, "WARN")
                self.assertEqual(
                    check.detail,
                    f"total_zsh=15 orphan_zsh=15 gitstatusd=12 finished_hc={finished_count} finished_hf={finished_count}",
                )
                self.assertIn("$HC_TERMINAL_ID", check.remediation)
                self.assertEqual("hflow prune --apply" in check.remediation, finished_count == 25)
                report = selftest.format_doctor_report([check])
                self.assertIn("[WARN] l2.core.shell_hygiene", report)
                self.assertIn(check.summary, report)
                self.assertIn(check.remediation, report)

    def test_both_commands_are_read_only_and_time_bounded(self) -> None:
        run = mock.Mock(return_value=_proc("1 0 init"))
        check = selftest._probe_shell_hygiene(
            "hc", run_cmd=run, is_posix=True, inventory_fn=lambda: [],
        )
        self.assertEqual(check.status, "PASS")
        self.assertEqual(check.detail, "total_zsh=0 orphan_zsh=0 gitstatusd=0 finished_hc=0 finished_hf=0")
        options = dict(
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, timeout=5, check=False,
        )
        self.assertCountEqual(run.call_args_list, [
            mock.call(["ps", "-eo", "pid=,ppid=,comm="], **options),
        ])
        self.assertNotIn("hc", [call.args[0][0] for call in run.call_args_list])

    def test_non_posix_skips_ps_and_can_still_count_finished_terminals(self) -> None:
        run = mock.Mock()

        def unreadable():
            raise OSError("inventory unreadable")

        check = selftest._probe_shell_hygiene(
            None, run_cmd=run, is_posix=False, inventory_fn=unreadable,
        )
        self.assertEqual(check.status, "SKIP")
        run.assert_not_called()

        check = selftest._probe_shell_hygiene(
            None, run_cmd=run, is_posix=False,
            inventory_fn=lambda: [{"name": "hf-demo", "state": "finished"}],
        )
        self.assertEqual(check.status, "PASS")
        self.assertEqual(check.detail, "finished_hc=1 finished_hf=1")
        run.assert_not_called()

        check = selftest._probe_shell_hygiene(
            "hc", run_cmd=run, is_posix=False,
            inventory_fn=lambda: {"terminals": [{"name": "hf-demo", "state": "finished"}]},
        )
        self.assertEqual(check.status, "PASS")
        self.assertEqual(check.detail, "finished_hc=1 finished_hf=1")
        run.assert_not_called()

    def test_shell_hygiene_counts_finished_state_case_insensitively(self) -> None:
        terminals = [
            {"name": f"hf-{i}", "state": "Finished" if i % 2 == 0 else " FINISHED "}
            for i in range(selftest.HC_FINISHED_TERMINALS_WARN_THRESHOLD)
        ]
        check = self._probe("1 0 init", terminals)
        self.assertEqual(check.status, "WARN")
        self.assertEqual(
            check.detail,
            f"total_zsh=0 orphan_zsh=0 gitstatusd=0 finished_hc={len(terminals)} finished_hf={len(terminals)}",
        )

    def test_unavailable_process_and_terminal_probes_skip(self) -> None:
        failures = (
            OSError("unavailable"), subprocess.TimeoutExpired("probe", 5),
            subprocess.CalledProcessError(1, "probe"), _proc(returncode=1),
            KeyError("unsupported command"), AssertionError("unexpected command"), object(),
        )
        for failure in failures:
            with self.subTest(failure=failure):
                run = mock.Mock(side_effect=[failure])

                def explode():
                    raise OSError("inventory unreadable")

                check = selftest._probe_shell_hygiene(
                    "hc", run_cmd=run, is_posix=True, inventory_fn=explode,
                )
                self.assertEqual(check.id, "l2.core.shell_hygiene")
                self.assertEqual(check.status, "SKIP")
                self.assertNotIn("total_zsh=", check.detail)
                self.assertNotIn("finished_hc=", check.detail)

    def test_one_failed_probe_preserves_available_counts(self) -> None:
        cases = (
            (_proc("unexpected output"), [], "finished_hc=0 finished_hf=0"),
            (_proc("10 1 /bin/zsh"), None, "total_zsh=1 orphan_zsh=1 gitstatusd=0"),
        )
        for ps_result, inventory, expected_detail in cases:
            with self.subTest(expected_detail=expected_detail):
                run = mock.Mock(return_value=ps_result)

                def inventory_fn(payload=inventory):
                    if payload is None:
                        raise ValueError("not JSON")
                    return payload

                check = selftest._probe_shell_hygiene(
                    "hc", run_cmd=run, is_posix=True, inventory_fn=inventory_fn,
                )
                self.assertEqual(check.status, "PASS")
                self.assertEqual(check.detail, expected_detail)

    def test_l2_selftest_exposes_warning_with_success_exit(self) -> None:
        terminals = [{"name": f"hf-{i}", "state": "finished"} for i in range(25)]
        responses = {
            ("git", "--version"): "git version 2.45.0",
            ("hc", "--version"): "hc 1.0.0",
            ("hc", "--help"): "run ls get read send keys kill rm keep",
            ("hc", "ls", "--json"): "[]",
            ("hc", "ls", "--all", "--json"): json.dumps(terminals),
            ("ps", "-eo", "pid=,ppid=,comm="): "1 0 init",
        }

        def fake_run(command, **_kwargs):
            return _proc(responses[tuple(command)])

        with _isolated_cli_home() as home, mock.patch.dict(
            os.environ, {"HFLOW_HOME": str(home / "hflow")},
        ), mock.patch.object(selftest, "model_stack", None), mock.patch(
            "hflow.prune.read_terminal_inventory", return_value=terminals,
        ):
            report = selftest.run_selftest(
                "l2", record_incidents=False, run_cmd=fake_run,
                which=lambda name: name if name in ("git", "hc") else None,
            )
        check = next(check for check in report.to_dict()["checks"] if check["id"] == "l2.core.shell_hygiene")
        self.assertEqual(check["status"], "WARN")
        self.assertIn("finished_hc=25", check["detail"])
        self.assertTrue(report.ok)
        self.assertEqual(selftest.exit_code_for_report(report), EXIT_OK)

    def test_doctor_json_has_numeric_finished_count_only_when_available(self) -> None:
        for count in (25, 0, None):
            with self.subTest(count=count):
                check = selftest.CheckResult(
                    id="l2.core.shell_hygiene", tier="l2", status="WARN" if count == 25 else "PASS",
                    duration_ms=1, summary="Shell hygiene", detail=(
                        "total_zsh=5 orphan_zsh=1 gitstatusd=0"
                        if count is None else f"finished_hc={count} finished_hf=0"
                    ),
                )
                output = StringIO()
                with _isolated_cli_home() as home, mock.patch.dict(
                    os.environ, {"HFLOW_WORKER": "0", "HFLOW_HOME": str(home / "hflow")},
                ), mock.patch.object(selftest, "run_l2_probes", return_value=[check]), redirect_stdout(output):
                    self.assertEqual(cli.main(["doctor", "--json"]), EXIT_OK)
                report = json.loads(output.getvalue())
                self.assertTrue(report["ok"])
                self.assertEqual(report["checks"], [check.to_dict()])
                self.assertEqual(report["counts"]["WARN"], int(count == 25))
                if count is None:
                    self.assertNotIn("finished_hc_terminals", report)
                else:
                    self.assertEqual(report["finished_hc_terminals"], count)
                    self.assertIs(type(report["finished_hc_terminals"]), int)


class L2ProbesAndL3EvolutionTests(unittest.TestCase):
    def test_l2_all_uninstalled_graceful_skip_and_exit_ok(self) -> None:
        def fake_which(name: str) -> str | None:
            return "/usr/bin/git" if name == "git" else None

        def fake_run(cmd, **_kw):
            if cmd[0] == "/usr/bin/git":
                return _proc("git version 2.45.0\n")
            return _proc("", returncode=1)

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            report = selftest.run_selftest(
                "l2", ledger=ledger, record_incidents=True, which=fake_which, run_cmd=fake_run,
            )
            self.assertTrue(report.ok, report.to_dict())
            self.assertEqual(selftest.exit_code_for_report(report), EXIT_OK)
            by_id = {c.id: c for c in report.checks}
            self.assertEqual(by_id["l2.cli.availability"].status, "WARN")
            for binary in selftest.CODING_CLI_BINARIES:
                self.assertEqual(by_id[f"l2.cli.{binary}"].status, "SKIP")

    def test_l2_require_cli_missing_fails_with_exit_1(self) -> None:
        def fake_which(name: str) -> str | None:
            return "/usr/bin/git" if name == "git" else None

        def fake_run(cmd, **_kw):
            return _proc("git version 2.45.0\n") if cmd[0] == "/usr/bin/git" else _proc("", returncode=1)

        with _isolated_cli_home():
            report = selftest.run_selftest(
                "l2", require_clis=("codex",), record_incidents=False, which=fake_which, run_cmd=fake_run,
            )
        self.assertFalse(report.ok)
        self.assertEqual(selftest.exit_code_for_report(report), EXIT_FAILED)

    def test_l2_token_exact_flag_matching_records_and_auto_resolves_incident(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "claude") else None

        claude_help_broken = (
            "Usage: claude [options]\n"
            "  --print-timeout <ms>    (NOT --print!)\n"
            "  --dangerously-skip-permissions\n"
            "  --permission-mode <m>\n"
            "  --tools <list>\n"
            "  --strict-mcp-config\n"
            "  --add-dir <dir>\n"
            "  --model <id>\n"
        )
        claude_help_fixed = claude_help_broken + "  --print\n"
        state = {"help": claude_help_broken}

        def fake_run(cmd, **_kw):
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if cmd[0].endswith("/claude"):
                if "--version" in cmd:
                    return _proc("claude 2.1.0\n")
                return _proc(state["help"])
            return _proc("", returncode=1)

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None):
                rep1 = selftest.run_selftest(
                    "l2", ledger=ledger, record_incidents=True, which=fake_which, run_cmd=fake_run,
                )
                self.assertFalse(rep1.ok)
                self.assertEqual(selftest.exit_code_for_report(rep1), EXIT_COMPAT_ERROR)
                claude_chk = next(c for c in rep1.checks if c.id == "l2.cli.claude")
                self.assertEqual(claude_chk.status, "FAIL")
                self.assertIn("--print", claude_chk.summary)

                open_incs = ledger.list_incidents(status="open")
                self.assertEqual(len(open_incs), 1)
                self.assertEqual(open_incs[0]["category"], "cli_flag_drift")
                self.assertEqual(open_incs[0]["binary"], "claude")

                # Now CLI is fixed -> PASS auto-resolves prior incident
                state["help"] = claude_help_fixed
                rep2 = selftest.run_selftest(
                    "l2", ledger=ledger, record_incidents=True, which=fake_which, run_cmd=fake_run,
                )
                self.assertTrue(rep2.ok, rep2.to_dict())
                self.assertEqual(selftest.exit_code_for_report(rep2), EXIT_OK)
                self.assertEqual(ledger.list_incidents(status="open"), [])
                self.assertEqual(len(ledger.list_incidents(status="resolved")), 1)

    def test_l2_deduplicates_cursor_probes_and_detects_retired_model(self) -> None:
        calls: list[tuple[str, ...]] = []

        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "cursor-agent") else None

        cursor_help = (
            "Usage: cursor-agent [options]\n"
            "  --print  --force  --sandbox <m>  --trust  --approve-mcps  --add-dir <d>  --model <id>  --mode <m>\n"
        )
        all_tiers = v1_driver.CURSOR_TIER_MODELS
        # Omit cursor-high to trigger model_not_found
        models_missing_high = "Available models\n" + "\n".join(
            f"{mid} - Display {tier}" for tier, mid in all_tiers.items() if tier != "cursor-high"
        )
        models_complete = "Available models\n" + "\n".join(
            f"{mid} - Display {tier}" for tier, mid in all_tiers.items()
        )
        state = {"models": models_missing_high}

        def fake_run(cmd, **_kw):
            calls.append(tuple(cmd))
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if cmd[0].endswith("/cursor-agent"):
                if "--help" in cmd:
                    return _proc(cursor_help)
                if "--version" in cmd:
                    return _proc("2026.12.02\n")
                if "--list-models" in cmd:
                    return _proc(state["models"])
            return _proc("", returncode=1)

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": tmp}, clear=False):
                with mock.patch.object(selftest, "model_stack", None):
                    rep1 = selftest.run_selftest(
                        "l2", ledger=ledger, record_incidents=True, which=fake_which, run_cmd=fake_run,
                    )
                    # Verify cursor-agent --help and --list-models each ran ONCE (not 5x!)
                    help_calls = [c for c in calls if c[0].endswith("/cursor-agent") and "--help" in c]
                    list_calls = [c for c in calls if c[0].endswith("/cursor-agent") and "--list-models" in c]
                    self.assertEqual(len(help_calls), 1)
                    self.assertEqual(len(list_calls), 1)

                    self.assertFalse(rep1.ok)
                    self.assertEqual(selftest.exit_code_for_report(rep1), EXIT_COMPAT_ERROR)
                    open_incs = ledger.list_incidents(status="open")
                    self.assertTrue(any(i["category"] == "model_not_found" for i in open_incs))

                    # Restore missing model -> PASS + auto-resolve
                    state["models"] = models_complete
                    rep2 = selftest.run_selftest(
                        "l2", ledger=ledger, record_incidents=True, which=fake_which, run_cmd=fake_run,
                    )
                    self.assertTrue(rep2.ok, rep2.to_dict())
                    self.assertEqual(ledger.list_incidents(status="open"), [])

    def test_l2_live_smoke_pass_and_fail(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = (
            "Usage: grok\n"
            "  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"
        )
        state = {"smoke_mode": "assistant", "smoke_rc": 0}

        def fake_run(cmd, **_kw):
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--help" in cmd:
                return _proc(grok_help)
            if "--version" in cmd:
                return _proc("1.0.100\n")
            nonce = _cmd_nonce(cmd)
            if state["smoke_mode"] == "echo":
                return _proc(f"Reply with exactly the token: {nonce}\n", returncode=0)
            if state["smoke_mode"] == "auth":
                return _proc("authentication failed: 401", returncode=1)
            return _proc(f"{nonce}\n", returncode=state["smoke_rc"])

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None):
                rep_ok = selftest.run_selftest(
                    "l2", ledger=ledger, live_smoke=True, smoke_runner="grok",
                    which=fake_which, run_cmd=fake_run,
                )
                smoke_chk = next(c for c in rep_ok.checks if c.id == "l2.live_smoke")
                self.assertEqual(smoke_chk.status, "PASS")

                state["smoke_mode"] = "auth"
                state["smoke_rc"] = 1
                rep_fail = selftest.run_selftest(
                    "l2", ledger=ledger, live_smoke=True, smoke_runner="grok",
                    which=fake_which, run_cmd=fake_run,
                )
                smoke_chk2 = next(c for c in rep_fail.checks if c.id == "l2.live_smoke")
                self.assertEqual(smoke_chk2.status, "FAIL")
                self.assertTrue(ledger.list_incidents(status="open"))

    def test_l2_live_smoke_echo_prompt_is_fail_and_assistant_nonce_passes(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = (
            "Usage: grok\n"
            "  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"
        )
        state = {"mode": "echo"}

        def fake_run(cmd, **_kw):
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--help" in cmd:
                return _proc(grok_help)
            if "--version" in cmd:
                return _proc("1.0.100\n")
            nonce = _cmd_nonce(cmd)
            prompt = f"Reply with exactly the token: {nonce}"
            if state["mode"] == "echo":
                return _proc(prompt + "\n" + " ".join(str(x) for x in cmd) + "\n")
            payload = {
                "type": "assistant",
                "message": {"content": [{"type": "text", "text": nonce}]},
            }
            return _proc(json.dumps(payload) + "\n")

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None):
                echo_rep = selftest.run_selftest(
                    "l2", ledger=ledger, live_smoke=True, smoke_runner="grok",
                    which=fake_which, run_cmd=fake_run,
                )
                echo_chk = next(c for c in echo_rep.checks if c.id == "l2.live_smoke")
                self.assertEqual(echo_chk.status, "FAIL")
                self.assertIn("smoke_echo_only", echo_chk.summary + echo_chk.detail)

                extracted, parsed = selftest.extract_assistant_smoke_text(
                    "Reply with exactly the token: HFLOW_SMOKE_deadbeef\n",
                    "",
                    cli="grok",
                )
                self.assertFalse(parsed)
                self.assertEqual(extracted, "")
                self.assertNotIn("HFLOW_SMOKE_deadbeef", extracted)

                state["mode"] = "assistant"
                ok_rep = selftest.run_selftest(
                    "l2", ledger=ledger, live_smoke=True, smoke_runner="grok",
                    which=fake_which, run_cmd=fake_run,
                )
                ok_chk = next(c for c in ok_rep.checks if c.id == "l2.live_smoke")
                self.assertEqual(ok_chk.status, "PASS")

                assistant, parsed_ok = selftest.extract_assistant_smoke_text(
                    json.dumps({
                        "type": "item.completed",
                        "item": {"type": "agent_message", "text": "HFLOW_SMOKE_abcd1234"},
                    }) + "\n",
                    "",
                    cli="codex",
                    envelope="codex-jsonl",
                )
                self.assertTrue(parsed_ok)
                self.assertIn("HFLOW_SMOKE_abcd1234", assistant)

    def test_l2_live_smoke_model_override(self) -> None:
        seen: list[list[str]] = []

        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = (
            "Usage: grok\n"
            "  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"
        )

        def fake_run(cmd, **_kw):
            seen.append([str(x) for x in cmd])
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--help" in cmd:
                return _proc(grok_help)
            if "--version" in cmd:
                return _proc("1.0.100\n")
            return _proc(_cmd_nonce(cmd) + "\n")

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None):
                report = selftest.run_selftest(
                    "l2",
                    ledger=ledger,
                    live_smoke=True,
                    smoke_runner="grok",
                    smoke_model="grok:smoke-override-model",
                    which=fake_which,
                    run_cmd=fake_run,
                )
                smoke_chk = next(c for c in report.checks if c.id == "l2.live_smoke")
                self.assertEqual(smoke_chk.status, "PASS")
        smoke_cmds = [cmd for cmd in seen if _cmd_nonce(cmd)]
        self.assertTrue(smoke_cmds)
        joined = " ".join(smoke_cmds[-1])
        self.assertIn("--model", smoke_cmds[-1])
        self.assertIn("smoke-override-model", joined)

    def test_extract_rejects_stderr_only_nonce(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        text, parsed = selftest.extract_assistant_smoke_text("", f"{nonce}\n", cli="grok")
        self.assertFalse(parsed)
        self.assertEqual(text, "")
        self.assertNotIn(nonce, text)

    def test_extract_rejects_error_json_even_when_nonce_present(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        payloads = (
            {"type": "result", "is_error": True, "result": nonce},
            {"type": "error", "result": nonce},
            {"type": "result", "error": "boom", "result": nonce},
        )
        for payload in payloads:
            with self.subTest(payload=payload):
                text, parsed = selftest.extract_assistant_smoke_text(
                    json.dumps(payload) + "\n",
                    "",
                    cli="claude",
                    envelope="claude-json",
                )
                self.assertFalse(parsed)
                self.assertEqual(text, "")
                self.assertNotIn(nonce, text)

    def test_extract_rejects_multiline_prompt_echo(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        prompt = (
            "Please follow these steps.\n"
            f"Reply with exactly the token: {nonce}\n"
            "Do not add commentary."
        )
        text, parsed = selftest.extract_assistant_smoke_text(
            prompt + "\n",
            "",
            cli="grok",
            prompt=prompt,
        )
        self.assertFalse(parsed)
        self.assertEqual(text, "")
        self.assertNotIn(nonce, text)

    def test_live_smoke_stderr_only_nonce_fails(self) -> None:
        def fake_run(cmd, **_kw):
            nonce = _cmd_nonce(cmd)
            if nonce:
                return _proc("", stderr=f"{nonce}\n")
            return _proc("ok\n")

        with _isolated_cli_home():
            result = selftest._run_live_smoke(
                {"grok": {"healthy": True, "installed": True}},
                smoke_runner="grok",
                ledger=None,
                record_incidents_flag=False,
                run_cmd=fake_run,
                custom_run_cmd=True,
            )
        self.assertEqual(result.status, "FAIL")
        self.assertNotEqual(result.status, "PASS")

    def test_live_smoke_blocks_disallowed_grok_smoke_model(self) -> None:
        seen: list[list[str]] = []

        def fake_run(cmd, **_kw):
            seen.append([str(x) for x in cmd])
            return _proc(_cmd_nonce(cmd) + "\n")

        with _isolated_cli_home():
            result = selftest._run_live_smoke(
                {"grok": {"healthy": True, "installed": True}},
                smoke_runner="grok",
                ledger=None,
                record_incidents_flag=False,
                run_cmd=fake_run,
                smoke_model="grok:grok-4-fast",
                custom_run_cmd=True,
            )
        self.assertEqual(result.status, "FAIL")
        self.assertEqual(result.failure_domain, "policy_blocked")
        self.assertFalse(any(_cmd_nonce(cmd) for cmd in seen))

    def test_l2_shadow_probes_inject_isolated_env(self) -> None:
        captured: dict[str, object] = {}

        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = (
            "Usage: grok\n"
            "  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"
        )

        def fake_run(cmd, **kwargs):
            if str(cmd[0]).endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--help" in cmd or "--version" in cmd:
                captured["env"] = dict(kwargs.get("env") or {})
                if "--help" in cmd:
                    return _proc(grok_help)
                return _proc("1.0.100\n")
            return _proc("")

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None):
                selftest.run_selftest(
                    "l2", ledger=ledger, which=fake_which, run_cmd=fake_run,
                )
        env = captured.get("env") or {}
        self.assertTrue(env)
        self.assertNotEqual(env.get("HOME"), str(Path.home()))
        self.assertEqual(env.get("GROK_DISABLE_AUTOUPDATER"), "1")

    def test_host_mode_smoke_fails_when_host_cli_home_mutates(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = (
            "Usage: grok\n"
            "  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"
        )

        with TemporaryDirectory() as tmp:
            fake_home = Path(tmp) / "host-home"
            nested = fake_home / ".grok" / "state" / "session.json"
            nested.parent.mkdir(parents=True)
            nested.write_text("before", encoding="utf-8")

            def fake_run(cmd, **_kw):
                if str(cmd[0]).endswith("/git"):
                    return _proc("git version 2.45.0\n")
                if "--help" in cmd:
                    return _proc(grok_help)
                if "--version" in cmd:
                    return _proc("1.0.100\n")
                nonce = _cmd_nonce(cmd)
                if nonce:
                    nested.write_text("mutated-during-host-smoke", encoding="utf-8")
                    return _proc(f"{nonce}\n")
                return _proc("")

            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None), mock.patch.object(Path, "home", return_value=fake_home):
                report = selftest.run_selftest(
                    "l2",
                    ledger=ledger,
                    live_smoke=True,
                    smoke_runner="grok",
                    which=fake_which,
                    run_cmd=fake_run,
                    sandbox_mode="host",
                )
        smoke = next(c for c in report.checks if c.id == "l2.live_smoke")
        self.assertEqual(smoke.status, "FAIL")
        self.assertIn("host_untouched=false", smoke.summary + smoke.detail)
        self.assertIn("host_cli_home_mutated", smoke.summary + smoke.detail)

    def test_extract_rejects_colon_wrapped_prompt_echo(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        prompt = f"Reply with exactly the token: {nonce}"
        text, parsed = selftest.extract_assistant_smoke_text(
            f"Reply with exactly the token:\n{nonce}\n",
            "",
            cli="grok",
            prompt=prompt,
        )
        self.assertFalse(parsed)
        self.assertEqual(text, "")
        self.assertNotIn(nonce, text)

    def test_extract_rejects_quoted_prompt_echo(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        prompt = f"Reply with exactly the token: {nonce}"
        text, parsed = selftest.extract_assistant_smoke_text(
            f'"{prompt}"\n',
            "",
            cli="grok",
            prompt=prompt,
        )
        self.assertFalse(parsed)
        self.assertEqual(text, "")
        self.assertNotIn(nonce, text)

        nonce_only, parsed_ok = selftest.extract_assistant_smoke_text(
            f"{nonce}\n",
            "",
            cli="grok",
            prompt=prompt,
        )
        self.assertTrue(parsed_ok)
        self.assertEqual(nonce_only.strip(), nonce)

    def test_extract_rejects_nested_assistant_message_error(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        payload = {"type": "assistant", "message": {"error": "boom", "content": nonce}}
        text, parsed = selftest.extract_assistant_smoke_text(
            json.dumps(payload) + "\n",
            "",
            cli="claude",
            envelope="claude-json",
        )
        self.assertFalse(parsed)
        self.assertEqual(text, "")
        self.assertNotIn(nonce, text)

    def test_extract_rejects_nested_payload_and_data_error_envelopes(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        payloads = (
            {"type": "assistant", "payload": {"error": "boom", "content": nonce}},
            {"type": "result", "data": {"type": "error", "result": nonce}},
            {"message": {"payload": {"data": {"is_error": True, "content": nonce}}}},
        )
        for payload in payloads:
            with self.subTest(payload=payload):
                text, parsed = selftest.extract_assistant_smoke_text(
                    json.dumps(payload) + "\n",
                    "",
                    cli="claude",
                    envelope="claude-json",
                )
                self.assertFalse(parsed)
                self.assertEqual(text, "")
                self.assertNotIn(nonce, text)

    def test_smoke_model_policy_allows_catalog_grok_when_stack_permits(self) -> None:
        if selftest.model_stack is None:
            self.skipTest("model_stack not available")

        class AllowingStack:
            def disabled_model_reason(self, _cli: str, _target: str) -> str:
                return ""

        seen: list[list[str]] = []

        def fake_run(cmd, **_kw):
            seen.append([str(x) for x in cmd])
            return _proc(_cmd_nonce(cmd) + "\n")

        with _isolated_cli_home(), mock.patch.object(
            selftest.model_stack, "ModelStack", AllowingStack
        ), mock.patch.object(
            selftest.model_stack, "is_disallowed_grok_model", return_value=True,
        ):
            reason, domain = selftest._smoke_model_policy_reason("grok", "grok-5")
            self.assertEqual(reason, "")
            self.assertEqual(domain, "")
        with _isolated_cli_home(), mock.patch.object(
            selftest, "_smoke_model_policy_reason", return_value=("", ""),
        ):
            result = selftest._run_live_smoke(
                {"grok": {"healthy": True, "installed": True}},
                smoke_runner="grok",
                ledger=None,
                record_incidents_flag=False,
                run_cmd=fake_run,
                smoke_model="grok:grok-5",
                custom_run_cmd=True,
            )
        self.assertNotEqual(result.failure_domain, "policy_blocked")
        self.assertNotIn("policy_blocked", result.summary + result.detail)

    def test_override_cmd_model_inserts_before_double_dash(self) -> None:
        prompt = "Reply with exactly the token: HFLOW_SMOKE_abcd1234"
        overridden = selftest._override_cmd_model(
            ["claude", "--print", "--dangerously-skip-permissions", "--", prompt],
            "claude-opus",
        )
        self.assertIn("--model", overridden)
        self.assertLess(overridden.index("--model"), overridden.index("--"))
        self.assertEqual(overridden[overridden.index("--model") + 1], "claude-opus")
        self.assertEqual(overridden[-1], prompt)
        self.assertGreater(overridden.index(prompt), overridden.index("--"))

    def test_host_mode_smoke_fails_when_other_cli_home_mutates(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = (
            "Usage: grok\n"
            "  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"
        )

        with TemporaryDirectory() as tmp:
            fake_home = Path(tmp) / "host-home"
            grok_state = fake_home / ".grok" / "state" / "session.json"
            claude_state = fake_home / ".claude" / "state" / "session.json"
            grok_state.parent.mkdir(parents=True)
            claude_state.parent.mkdir(parents=True)
            grok_state.write_text("before-grok", encoding="utf-8")
            claude_state.write_text("before-claude", encoding="utf-8")

            def fake_run(cmd, **_kw):
                if str(cmd[0]).endswith("/git"):
                    return _proc("git version 2.45.0\n")
                if "--help" in cmd:
                    return _proc(grok_help)
                if "--version" in cmd:
                    return _proc("1.0.100\n")
                nonce = _cmd_nonce(cmd)
                if nonce:
                    claude_state.write_text("mutated-other-cli-during-host-smoke", encoding="utf-8")
                    return _proc(f"{nonce}\n")
                return _proc("")

            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None), mock.patch.object(Path, "home", return_value=fake_home):
                report = selftest.run_selftest(
                    "l2",
                    ledger=ledger,
                    live_smoke=True,
                    smoke_runner="grok",
                    which=fake_which,
                    run_cmd=fake_run,
                    sandbox_mode="host",
                )
        smoke = next(c for c in report.checks if c.id == "l2.live_smoke")
        self.assertEqual(smoke.status, "FAIL")
        self.assertIn("host_untouched=false", smoke.summary + smoke.detail)

    def test_l2_help_probe_fails_when_host_cli_home_mutates(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = (
            "Usage: grok\n"
            "  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"
        )

        with TemporaryDirectory() as tmp:
            fake_home = Path(tmp) / "host-home"
            nested = fake_home / ".claude" / "state" / "session.json"
            nested.parent.mkdir(parents=True)
            nested.write_text("before", encoding="utf-8")

            def fake_run(cmd, **_kw):
                if str(cmd[0]).endswith("/git"):
                    return _proc("git version 2.45.0\n")
                if "--help" in cmd or "--version" in cmd:
                    nested.write_text("mutated-during-l2-probe", encoding="utf-8")
                    if "--help" in cmd:
                        return _proc(grok_help)
                    return _proc("1.0.100\n")
                return _proc("")

            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None), mock.patch.object(Path, "home", return_value=fake_home):
                report = selftest.run_selftest(
                    "l2",
                    ledger=ledger,
                    which=fake_which,
                    run_cmd=fake_run,
                )
        chk = next(c for c in report.checks if c.id == "l2.cli.grok")
        self.assertEqual(chk.status, "FAIL")
        self.assertIn("host_cli_home_mutated", chk.summary + chk.detail + chk.failure_domain)

    def test_host_mode_smoke_fails_when_snapshot_truncated(self) -> None:
        def fake_run(cmd, **_kw):
            nonce = _cmd_nonce(cmd)
            if nonce:
                return _proc(f"{nonce}\n")
            return _proc("ok\n")

        truncated = {
            "cli": "",
            "scope": "all",
            "homes": {},
            "truncated": True,
            "extra": {},
        }

        def fake_snap(*_a, **_k):
            return dict(truncated)

        def fake_compare(_before, _after):
            return {"host_untouched": False, "verified": False, "truncated": True}

        with TemporaryDirectory() as tmp, mock.patch.dict(os.environ, {"HFLOW_HOME": tmp}), mock.patch.object(
            selftest.shadow_sandbox, "snapshot_all_host_cli_homes_meta", side_effect=fake_snap,
        ), mock.patch.object(
            selftest.shadow_sandbox, "snapshot_host_cli_home_meta", side_effect=fake_snap,
        ), mock.patch.object(
            selftest.shadow_sandbox, "compare_host_cli_home_meta", side_effect=fake_compare,
        ), mock.patch.object(
            selftest.shadow_sandbox, "host_cli_home_untouched", return_value=False,
        ):
            Path(tmp, "model-catalog.json").write_text(json.dumps(_fresh_grok_catalog()), encoding="utf-8")
            result = selftest._run_live_smoke(
                {"grok": {"healthy": True, "installed": True}},
                smoke_runner="grok",
                ledger=None,
                record_incidents_flag=False,
                run_cmd=fake_run,
                sandbox_mode="host",
                custom_run_cmd=True,
            )
        self.assertEqual(result.status, "FAIL")
        self.assertIn("host_untouched=false", result.summary + result.detail)

    def test_l2_cli_deprecated_flag_in_help_warns(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "codex") else None

        top_help = (
            "Usage: codex [options]\n"
            "  --no-daemon\n"
            "  --dangerously-bypass-approvals-and-sandbox\n"
            "  --dangerously-bypass-hook-trust\n"
            "  --add-dir <dir>\n"
            "  --ask-for-approval <mode>\n"
            "  -c, --config <key=value>  Deprecated alias for config overrides\n"
        )
        exec_help = "Usage: codex exec\n  --sandbox <m>  --json  --model <id>\n"

        def fake_run(cmd, **_kw):
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if cmd[0].endswith("/codex"):
                if "--version" in cmd:
                    return _proc("codex 0.1.0\n")
                if "exec" in cmd and "--help" in cmd:
                    return _proc(exec_help)
                return _proc(top_help)
            return _proc("", returncode=1)

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None):
                report = selftest.run_selftest(
                    "l2", ledger=ledger, record_incidents=True, which=fake_which, run_cmd=fake_run,
                )
                chk = next(c for c in report.checks if c.id == "l2.cli.codex")
                self.assertEqual(chk.status, "WARN")
                self.assertIn("cli_flag_deprecation", chk.summary + chk.detail)
                self.assertTrue(report.ok, report.to_dict())
                recs = selftest.recommend_evolutions(ledger)
                self.assertTrue(any(r.get("category") == "cli_flag_deprecation" for r in recs))
                self.assertTrue(any("selftest --tier l2" in str(r.get("command")) for r in recs))

    def test_apply_local_evolution_keeps_unexpired_quota_backoff(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = "Usage: grok\n  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"

        def fake_run(cmd, **_kw):
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--version" in cmd:
                return _proc("1.0.100\n")
            return _proc(grok_help)

        with TemporaryDirectory() as tmp:
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            retry_after = time.time() + 1800
            ledger.upsert_runner_health(
                RunnerHealth(
                    runner_id="grok",
                    host_id="local",
                    status="blocked",
                    failure_domain="quota_exhausted",
                    reason="quota backoff",
                    retry_after=retry_after,
                )
            )
            with mock.patch.object(selftest, "model_stack", None), _isolated_cli_home():
                summary = selftest.apply_local_evolution(ledger, which=fake_which, run_cmd=fake_run)
            self.assertTrue(summary["ok"])
            self.assertNotIn("grok@local", summary["cleared_runners"])
            health = ledger.get_runner_health("grok", "local")
            self.assertEqual(health.status, "blocked")
            self.assertEqual(health.failure_domain, "quota_exhausted")
            self.assertGreater(health.retry_after, time.time())

    def test_headless_exit0_jsonl_quota_error_is_captured(self) -> None:
        assistant_ok = json.dumps({
            "type": "item.completed",
            "item": {"type": "agent_message", "text": "implemented insufficient_quota handling in parser"},
        })
        quota_event = json.dumps({
            "type": "turn.failed",
            "error": {"message": "insufficient_quota"},
        })
        stdout = assistant_ok + "\n" + quota_event + "\n"
        matched = HerdrFleetWorkerExecutor.detect_headless_success_quota(stdout, "")
        self.assertIsNotNone(matched)
        self.assertIn("insufficient_quota", matched or "")

        body_only = HerdrFleetWorkerExecutor.detect_headless_success_quota(assistant_ok + "\n", "")
        self.assertIsNone(body_only)

        with TemporaryDirectory() as tmp:
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            spec = ExecutionSpec(
                task_id="quota-jsonl",
                project="hflow",
                repo_path=tmp,
                title="quota",
                description="headless jsonl quota",
            )
            executor = HerdrFleetWorkerExecutor(spec, ledger=ledger)
            proc = SimpleNamespace(returncode=0, args=["codex", "exec", "--json"])
            handle = {
                "remote": False,
                "proc": proc,
                "branch": "hf-quota",
                "work_dir": tmp,
                "task": SimpleNamespace(runner="codex", run_id=""),
            }
            with mock.patch.object(executor, "_communicate_headless", return_value=(stdout, "", False, None)):
                result = executor.wait_worker(handle)
            self.assertFalse(result["ok"])
            self.assertEqual(result["status"], "QUOTA_EXHAUSTED")
            self.assertEqual(result["failure_domain"], "quota_exhausted")

    def test_l3_audit_export_fixture_and_privacy_gate(self) -> None:
        with TemporaryDirectory() as tmp:
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            inc1 = selftest.record_incident(
                ledger,
                text="Error: Model 'claude-opus-4-0-high' is not available",
                runner_id="cursor-high",
                binary="cursor-agent",
                model_id="claude-opus-4-0-high",
            )
            inc2 = selftest.record_incident(
                ledger,
                text="Compacting conversation context complete",
                runner_id="cursor-mid",
                binary="cursor-agent",
                source="idle_no_ready",
            )
            assert inc1 is not None and inc2 is not None

            checks, recs = selftest.run_l3_audit(ledger)
            self.assertEqual(len(recs), 2)
            by_id = {c.id: c for c in checks}
            self.assertEqual(by_id["l3.incidents.open"].status, "WARN")
            self.assertEqual(by_id["l3.incidents.privacy"].status, "PASS")

            out_dir = Path(tmp) / "exported"
            exported_path = selftest.export_incident_fixture(ledger, inc1["incident_id"], out_dir)
            self.assertTrue(exported_path.is_file())
            raw = exported_path.read_text(encoding="utf-8")
            self.assertEqual(selftest.assert_privacy_clean(raw, strict=True, allow_test_placeholders=False), [])
            self.assertEqual(ledger.get_incident(inc1["incident_id"])["status"], "exported")

            # Hard privacy gate blocks export if an unredacted value slips into a field
            dirty_inc = ledger.upsert_incident({
                "fingerprint": "dirty-test-fp",
                "category": "unknown",
                "binary": "grok",
                "runner_id": "grok",
                "cli_version": "1.0-" + "cq" + "jump",
                "excerpt_redacted": "safe excerpt",
            })
            with self.assertRaises(ValueError):
                selftest.export_incident_fixture(ledger, dirty_inc["incident_id"], out_dir)

    def test_apply_local_evolution_clears_recovered_health_and_resolves_incidents(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        grok_help = "Usage: grok\n  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"

        def fake_run(cmd, **_kw):
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--version" in cmd:
                return _proc("1.0.100\n")
            return _proc(grok_help)

        with TemporaryDirectory() as tmp:
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            selftest.record_incident(ledger, text="Error: unknown option '--add-dir'", runner_id="grok", binary="grok")
            ledger.upsert_runner_health(
                RunnerHealth(runner_id="grok", host_id="local", status="blocked", failure_domain="cli_compat", reason="old drift")
            )
            with mock.patch.object(selftest, "model_stack", None), _isolated_cli_home():
                summary = selftest.apply_local_evolution(ledger, which=fake_which, run_cmd=fake_run)
            self.assertTrue(summary["ok"])
            self.assertEqual(summary["resolved_incidents"], 1)
            self.assertIn("grok@local", summary["cleared_runners"])
            self.assertEqual(ledger.get_runner_health("grok", "local").status, "healthy")

    def test_selftest_all_offline_fail_fast_invalid_tier_and_formatting(self) -> None:
        with self.assertRaises(ValueError):
            selftest.run_selftest("bogus-tier")

        fake_fail = [selftest.CheckResult("l0.fake", "l0", "FAIL", 1, "boom")]
        with mock.patch.object(selftest, "run_builtin_l0", return_value=fake_fail) as m_l0:
            with mock.patch.object(selftest, "run_builtin_l1") as m_l1:
                rep = selftest.run_selftest("all-offline")
                m_l0.assert_called_once()
                m_l1.assert_not_called()
                self.assertFalse(rep.ok)
                self.assertEqual(selftest.exit_code_for_report(rep), EXIT_FAILED)
                rendered = selftest.format_selftest_report(rep)
                self.assertIn("FAIL", rendered)
                self.assertIn("l0.fake", rendered)

    def test_worker_guard_blocks_selftest_and_evolve_with_exit_3(self) -> None:
        import io
        from contextlib import redirect_stderr
        with mock.patch.dict(os.environ, {"HFLOW_WORKER": "1"}, clear=False):
            with redirect_stderr(io.StringIO()):
                self.assertEqual(cli.main(["selftest"]), EXIT_FORBIDDEN)
                self.assertEqual(cli.main(["evolve", "status"]), EXIT_FORBIDDEN)

    def test_l2_with_real_model_stack_integration_and_stale_pin_warning(self) -> None:
        if selftest.model_stack is None:
            self.skipTest("model_stack not available")

        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "cursor-agent", "omp") else None

        cursor_help = (
            "Usage: cursor-agent [options]\n"
            "  --print  --force  --sandbox <m>  --trust  --approve-mcps  --add-dir <d>  --model <id>  --mode <m>\n"
        )
        omp_help = "Usage: omp [options]\n  --print  --auto-approve  --approval-mode <m>  --add-dir <d>  --model <id>\n"
        cursor_models = (
            "Available models\n"
            "claude-opus-5-6-high - Claude Opus 5.6 High\n"
            "claude-sonnet-5-6-high - Claude Sonnet 5.6 High\n"
            "grok-4.8-xhigh-fast - Grok 4.8 XHigh Fast\n"
            "grok-4.8-medium-fast - Grok 4.8 Medium Fast\n"
            "glm-5.3-high - GLM 5.3 High\n"
        )
        omp_models_json = json.dumps({
            "models": [
                {"provider": "xai", "id": "grok-4.8", "selector": "xai/grok-4.8", "name": "Grok 4.8"},
                {"provider": "huggingface", "id": "zai-org/GLM-5.3", "selector": "huggingface/zai-org/GLM-5.3", "name": "GLM 5.3"},
            ]
        })

        def fake_run(cmd, **_kw):
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if cmd[0].endswith("/cursor-agent"):
                if "--help" in cmd:
                    return _proc(cursor_help)
                if "--version" in cmd:
                    return _proc("2026.12.03\n")
                if "--list-models" in cmd:
                    return _proc(cursor_models)
            if cmd[0].endswith("/omp"):
                if "--help" in cmd:
                    return _proc(omp_help)
                if "--version" in cmd:
                    return _proc("18.13.2\n")
                if "models" in cmd:
                    return _proc(omp_models_json)
            return _proc("", returncode=1)

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": tmp}, clear=False):
                rep = selftest.run_selftest(
                    "l2", ledger=ledger, record_incidents=True, which=fake_which, run_cmd=fake_run,
                )
                self.assertTrue(rep.ok, rep.to_dict())
                cat_chk = next(c for c in rep.checks if c.id == "l2.models.catalog")
                self.assertEqual(cat_chk.status, "PASS")
                self.assertIn("model_stack", cat_chk.summary)

                # Stale user pin should trigger WARN (not hard crash) and fallback cleanly
                (Path(tmp) / "config.json").write_text(
                    json.dumps({"model_stack": {"pins": {"cursor-high": "claude-opus-3-0-retired"}}}),
                    encoding="utf-8",
                )
                rep_warn = selftest.run_selftest(
                    "l2", ledger=ledger, record_incidents=True, which=fake_which, run_cmd=fake_run,
                )
                self.assertTrue(rep_warn.ok, rep_warn.to_dict())
                cat_warn = next(c for c in rep_warn.checks if c.id == "l2.models.catalog")
                self.assertEqual(cat_warn.status, "WARN")
                self.assertIn("pin warning", cat_warn.summary)

    def test_extract_rejects_colon_wrapped_echo_without_prompt_arg(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        text, parsed = selftest.extract_assistant_smoke_text(
            f"Reply with exactly the token:\n{nonce}\n",
            "",
            cli="grok",
        )
        self.assertFalse(parsed)
        self.assertEqual(text, "")
        self.assertNotIn(nonce, text)

    def test_extract_rejects_nested_list_error_envelope(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        payload = {
            "type": "assistant",
            "message": {"content": [{"type": "error", "text": nonce, "error": "boom"}]},
        }
        text, parsed = selftest.extract_assistant_smoke_text(
            json.dumps(payload) + "\n",
            "",
            cli="claude",
            envelope="claude-json",
        )
        self.assertFalse(parsed)
        self.assertEqual(text, "")
        self.assertNotIn(nonce, text)

    def test_smoke_model_policy_allows_directory_600k_bare_grok5(self) -> None:
        if selftest.model_stack is None:
            self.skipTest("model_stack not available")
        catalog = {
            "schema_version": 1,
            # ResourceManager refreshes catalogs past TTL before the smoke policy gate.
            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "ttl_secs": 86400,
            "clis": {
                "grok": {
                    "binary": "grok",
                    "ok": True,
                    "default_model": "grok-5",
                    "models": [{
                        "cli": "grok",
                        "model_id": "grok-5",
                        "family": "grok",
                        "display_name": "Grok 5 (600K context)",
                        "context_tokens": 600000,
                    }],
                }
            },
        }
        seen: list[list[str]] = []

        def fake_run(cmd, **_kw):
            seen.append([str(x) for x in cmd])
            nonce = _cmd_nonce(cmd)
            return _proc((nonce or "ok") + "\n")

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            Path(tmp, "model-catalog.json").write_text(json.dumps(catalog), encoding="utf-8")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": tmp}, clear=False):
                self.assertTrue(selftest.model_stack.is_disallowed_grok_model("grok-5"))
                reason, domain = selftest._smoke_model_policy_reason("grok", "grok-5")
                self.assertEqual(reason, "")
                self.assertEqual(domain, "")
                result = selftest._run_live_smoke(
                    {"grok": {"healthy": True, "installed": True}},
                    smoke_runner="grok",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=fake_run,
                    smoke_model="grok:grok-5",
                    custom_run_cmd=True,
                )
        self.assertNotEqual(result.failure_domain, "policy_blocked")
        self.assertNotIn("policy_blocked", result.summary + result.detail)
        smoke_cmds = [cmd for cmd in seen if _cmd_nonce(cmd)]
        self.assertTrue(smoke_cmds)
        self.assertIn("grok-5", smoke_cmds[-1])

    def test_live_smoke_claude_inserts_model_before_double_dash(self) -> None:
        seen: list[list[str]] = []

        def fake_run(cmd, **_kw):
            seen.append([str(x) for x in cmd])
            nonce = _cmd_nonce(cmd)
            if nonce:
                return _proc(f"{nonce}\n")
            return _proc("ok\n")

        with _isolated_cli_home():
            result = selftest._run_live_smoke(
                {"claude": {"healthy": True, "installed": True}},
                smoke_runner="claude",
                ledger=None,
                record_incidents_flag=False,
                run_cmd=fake_run,
                smoke_model="claude:claude-opus",
                custom_run_cmd=True,
            )
        smoke_cmds = [cmd for cmd in seen if _cmd_nonce(cmd)]
        self.assertTrue(smoke_cmds, result.summary + result.detail)
        cmd = smoke_cmds[-1]
        self.assertIn("--", cmd)
        self.assertIn("--model", cmd)
        self.assertLess(cmd.index("--model"), cmd.index("--"))
        self.assertEqual(cmd[cmd.index("--model") + 1], "claude-opus")
        self.assertGreater(cmd.index(cmd[-1]), cmd.index("--"))

    def test_l2_model_discovery_fails_when_host_cli_home_mutates(self) -> None:
        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "cursor-agent") else None

        cursor_help = (
            "Usage: cursor-agent [options]\n"
            "  --print  --force  --sandbox <m>  --trust  --approve-mcps  --add-dir <d>  --model <id>  --mode <m>\n"
        )
        models = "Available models\nclaude-opus-5-6-high - Claude Opus 5.6 High\n"

        with TemporaryDirectory() as tmp:
            fake_home = Path(tmp) / "host-home"
            nested = fake_home / ".omp" / "state.json"
            nested.parent.mkdir(parents=True)
            nested.write_text("before", encoding="utf-8")
            for marker in _PROTECTED_HOME_MARKERS:
                (fake_home / marker).mkdir(exist_ok=True)
            (fake_home / ".claude.json").write_text("{}", encoding="utf-8")

            def fake_run(cmd, **_kw):
                if str(cmd[0]).endswith("/git"):
                    return _proc("git version 2.45.0\n")
                if "--help" in cmd:
                    return _proc(cursor_help)
                if "--version" in cmd:
                    return _proc("2026.12.03\n")
                if "--list-models" in cmd:
                    nested.write_text("mutated-during-model-discovery", encoding="utf-8")
                    return _proc(models)
                return _proc("", returncode=1)

            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None), mock.patch.object(
                Path, "home", return_value=fake_home
            ):
                report = selftest.run_selftest(
                    "l2",
                    ledger=ledger,
                    which=fake_which,
                    run_cmd=fake_run,
                )
        cat = next(c for c in report.checks if c.id == "l2.models.catalog")
        self.assertEqual(cat.status, "FAIL")
        self.assertIn("host_cli_home_mutated", cat.summary + cat.detail + cat.failure_domain)

    def test_nested_subarray_error_in_json_response_is_rejected(self) -> None:
        nonce = "HFLOW_SMOKE_subarr12"
        payload = json.dumps([
            [{"type": "error", "error": "upstream_error"}],
            {"type": "result", "result": nonce},
        ])
        text, ok = selftest.extract_assistant_smoke_text(payload, "", cli="claude")
        self.assertFalse(ok)
        self.assertEqual(text, "")

        # 400-level deep nested JSON must not raise RecursionError
        deep: dict[str, Any] = {"leaf": "ok"}
        for _ in range(400):
            deep = {"nested": deep}
        deep_payload = json.dumps([deep, {"type": "result", "result": nonce}])
        deep_text, deep_ok = selftest.extract_assistant_smoke_text(deep_payload, "", cli="claude")
        self.assertTrue(deep_ok)
        self.assertEqual(deep_text, nonce)
        deep_err: dict[str, Any] = {"type": "error", "error": "deep-boom"}
        for _ in range(400):
            deep_err = {"nested": deep_err}
        err_text, err_ok = selftest.extract_assistant_smoke_text(
            json.dumps([deep_err, {"type": "result", "result": nonce}]), "", cli="claude",
        )
        self.assertFalse(err_ok)
        self.assertEqual(err_text, "")

        # 1200-level nested content objects must not raise RecursionError in _smoke_content_to_text
        deep_content: Any = {"text": nonce}
        for _ in range(1200):
            deep_content = {"content": deep_content}
        self.assertEqual(selftest._smoke_content_to_text(deep_content), nonce)
        # Preserve exact left-to-right order across mixed string/nested-content list items
        self.assertEqual(
            selftest._smoke_content_to_text(["first", {"content": "second"}, "third"]),
            "first\nsecond\nthird",
        )

        # Wrapper binary mapping resolves non-matching basename (e.g. team-agent) to 'omp' for BOTH kernel and non-kernel shadow paths
        for kernel_flag in (True, False):
            captured_env: dict[str, str] = {}

            def fake_disc_run(_cmd, **kw):
                captured_env.update(kw.get("env") or {})
                return _proc("[]")

            wrapped = selftest._wrap_shadow_discovery_run_cmd(
                fake_disc_run, "shadow", kernel_enforced=kernel_flag, bin_to_cli={"/opt/bin/team-agent": "omp", "team-agent": "omp"},
            )
            with _isolated_cli_home(), mock.patch.object(
                selftest.shadow_sandbox, "wrap_sandbox_exec_cmd", side_effect=lambda c, *_a, **_k: (list(c), False, ""),
            ):
                wrapped(["/opt/bin/team-agent", "models", "--json"])
            self.assertIn("OMP_CODING_AGENT_DIR", captured_env, f"kernel_enforced={kernel_flag}")

        # Empty catalog discovery (exit 0 login banner, 0 models) must WARN instead of PASS
        from hflow import model_stack as ms

        empty_cat = ms.CatalogSnapshot(
            clis={"cursor-agent": ms.CliCatalogEntry(binary="cursor-agent", ok=True, models=[])}
        )
        with TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            for marker in _PROTECTED_HOME_MARKERS:
                (fake_home / marker).mkdir(parents=True, exist_ok=True)
            (fake_home / ".claude.json").write_text("{}", encoding="utf-8")
            with mock.patch.object(Path, "home", return_value=fake_home), mock.patch.object(
                ms, "discover_all_clis", return_value=empty_cat
            ):
                chks = selftest._probe_models_with_stack(
                    {"cursor-agent": {"installed": True, "path": "/fake/bin/cursor-agent", "version": "1.0"}},
                    ledger=None,
                    record_incidents_flag=False,
                    which_fn=lambda n: f"/fake/bin/{n}" if n == "cursor-agent" else None,
                    run_cmd=lambda *_a, **_k: _proc("Please log in first\n"),
                    sandbox_mode="shadow",
                )
        self.assertEqual(chks[0].status, "WARN")
        self.assertIn("0 models", chks[0].detail)

    def test_live_smoke_uses_discovered_catalog_and_canonical_cli_and_no_raw_cursor_preprobe(self) -> None:
        from hflow import model_stack as ms, v1_driver

        grok_cat = ms.CatalogSnapshot(
            clis={
                "grok": ms.CliCatalogEntry(
                    binary="/opt/custom/my-grok",
                    ok=True,
                    models=[
                        ms.DiscoveredModel(
                            cli="grok", model_id="grok-5", family="grok",
                            context_tokens=600_000, source="grok-cli",
                        ),
                    ],
                )
            }
        )
        # Cold-start catalog passed directly into policy gate allows 600k bare grok-5
        reason_ok, _ = selftest._smoke_model_policy_reason("grok", "grok-5", catalog=grok_cat)
        self.assertEqual(reason_ok, "")
        # Custom wrapper binary path is normalized to canonical cli so fast models remain blocked
        reason_fast, domain_fast = selftest._smoke_model_policy_reason("/opt/custom/my-grok", "grok-5-fast", catalog=grok_cat)
        self.assertEqual(domain_fast, "policy_blocked")
        self.assertTrue(reason_fast)

        # Cursor live-smoke uses cli_metas['cursor-agent']['unified_cursor'] without calling host cursor_agent_is_unified
        with TemporaryDirectory() as tmp:
            fake_home = Path(tmp) / "host-home"
            for marker in _PROTECTED_HOME_MARKERS:
                (fake_home / marker).mkdir(parents=True, exist_ok=True)
            (fake_home / ".claude.json").write_text("{}", encoding="utf-8")

            def fake_run(cmd, **_kw):
                nonce = next((p.split(":")[-1].strip() for p in cmd if "HFLOW_SMOKE_" in str(p)), "")
                return _proc(json.dumps({"type": "result", "result": nonce}) + "\n")

            cli_metas = {
                "cursor-agent": {
                    "binary": "cursor-agent",
                    "installed": True,
                    "path": "/fake/bin/cursor-agent",
                    "healthy": True,
                    "unified_cursor": True,
                    "supports_reasoning_effort": True,
                }
            }
            with mock.patch.object(Path, "home", return_value=fake_home), mock.patch.object(
                v1_driver, "cursor_agent_is_unified", side_effect=AssertionError("raw host cursor --help must not run")
            ), mock.patch.object(
                v1_driver, "cursor_agent_supports_reasoning_effort", side_effect=AssertionError("raw host effort --help must not run")
            ):
                chk = selftest._run_live_smoke(
                    cli_metas,
                    smoke_runner="cursor-mid",
                    ledger=Ledger(db_path=Path(tmp) / "ledger.db"),
                    record_incidents_flag=False,
                    run_cmd=fake_run,
                    sandbox_mode="shadow",
                    custom_run_cmd=True,
                )
            self.assertEqual(chk.status, "PASS", chk.summary + " " + chk.detail)

            # Configured Codex wrapper binary uses canonical 'codex-jsonl' parser (not plain-text fallback)
            cfg_path = Path(tmp) / "hflow-wrap" / "config.json"
            cfg_path.parent.mkdir(parents=True)
            cfg_path.write_text(json.dumps({"executors": {"codex": {"bin": "/opt/custom/my-codex"}}}), encoding="utf-8")

            def codex_wrap_run(cmd, **_kw):
                nonce = next((p.split(":")[-1].strip() for p in cmd if "HFLOW_SMOKE_" in str(p)), "")
                ev = {"type": "item.completed", "item": {"type": "agent_message", "text": nonce}}
                return _proc(json.dumps(ev) + "\n")

            wrap_metas = {
                "codex": {
                    "binary": "codex",
                    "installed": True,
                    "path": "/opt/custom/my-codex",
                    "healthy": True,
                }
            }
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(cfg_path.parent)}, clear=False), mock.patch.object(
                Path, "home", return_value=fake_home
            ):
                chk_codex = selftest._run_live_smoke(
                    wrap_metas,
                    smoke_runner="codex",
                    ledger=Ledger(db_path=Path(tmp) / "ledger2.db"),
                    record_incidents_flag=False,
                    run_cmd=codex_wrap_run,
                    sandbox_mode="shadow",
                    custom_run_cmd=True,
                )
            self.assertEqual(chk_codex.status, "PASS", chk_codex.summary + " " + chk_codex.detail)


class IncidentFixtureReplayTests(unittest.TestCase):
    """Auto-discover and replay every tests/fixtures/incidents/*.json in L0."""

    def test_replay_all_incident_fixtures(self) -> None:
        fixtures = sorted(FIXTURES_DIR.glob("*.json"))
        self.assertGreaterEqual(len(fixtures), 3)
        with TemporaryDirectory() as tmp:
            ledger = Ledger(db_path=Path(tmp) / "replay.db")
            rm = resources.ResourceManager(ledger)
            for path in fixtures:
                with self.subTest(fixture=path.name):
                    raw = path.read_text(encoding="utf-8")
                    self.assertEqual(
                        selftest.assert_privacy_clean(raw, strict=True, allow_test_placeholders=False),
                        [],
                        f"Fixture {path.name} failed strict privacy check",
                    )
                    data = json.loads(raw)
                    excerpt = str(data["excerpt_redacted"])
                    expected_cat = str(data.get("expected_category") or data["category"])
                    source = str(data.get("source") or "")

                    got_cat, got_fp, _ = selftest.classify_incident(excerpt, source=source)
                    self.assertEqual(got_cat, expected_cat, f"{path.name}: category mismatch")
                    self.assertEqual(len(got_fp), 16)

                    detector = str(data["expected_detector"])
                    if detector == "detect_fatal_startup_error":
                        detected = v1_driver.detect_fatal_startup_error(excerpt)
                        self.assertIsNotNone(detected, f"{path.name}: detect_fatal_startup_error missed excerpt")
                    elif detector == "infer_screen_activity":
                        activity, _ = v1_driver.infer_screen_activity(str(data.get("runner_id") or "cursor-mid"), excerpt)
                        expected_act = str(data.get("expected_activity") or "idle_prompt")
                        self.assertEqual(activity, expected_act, f"{path.name}: activity mismatch")
                    elif detector == "record_runtime_failure":
                        health = rm.record_runtime_failure(str(data.get("runner_id") or "grok"), excerpt)
                        self.assertEqual(health.failure_domain, str(data["expected_domain"]))
                    elif detector == "compute_error_fingerprint":
                        self.assertTrue(len(selftest.qa_closeout.compute_error_fingerprint(excerpt)) >= 16)

                    # Optional secondary runtime-failure domain check
                    if data.get("expected_runtime_domain"):
                        health = rm.record_runtime_failure(str(data.get("runner_id") or "grok"), excerpt)
                        self.assertEqual(health.failure_domain, str(data["expected_runtime_domain"]))
                    if data.get("binary") == "grok" and expected_cat == "cli_flag_drift":
                        with TemporaryDirectory() as grok_home:
                            Path(grok_home, "model-catalog.json").write_text(
                                json.dumps(_fresh_grok_catalog()), encoding="utf-8",
                            )
                            with mock.patch.dict(os.environ, {"HFLOW_HOME": grok_home}):
                                profile = resources.ResourceManager(ledger)._profile("grok")
                        self.assertIsNotNone(profile)
                        assert profile is not None
                        self.assertFalse(profile.supports_add_dir, "grok must keep supports_add_dir=False")


class HerdrAppModProbeTests(unittest.TestCase):
    HELP = "Usage: herdr-app\n  ls  do  check\n"

    def _probe(self, fail_on: str = "", repo_only: bool = False):
        checked: list[str] = []

        def run_cmd(cmd, **_kw):
            if cmd[1] == "check":
                checked.append(cmd[2])
                return _proc("bad" if fail_on and cmd[2].endswith(fail_on) else "ok", returncode=7 if fail_on and cmd[2].endswith(fail_on) else 0)
            return _proc(self.HELP if cmd[1] == "--help" else "herdr-app 1.0")

        with TemporaryDirectory() as home:
            if not repo_only:
                for name in ("hflow-graph", "hflow-workers"):
                    (Path(home) / "mods" / name).mkdir(parents=True)
                    (Path(home) / "mods" / name / "mod.json").write_text("{}", encoding="utf-8")
            with mock.patch.dict(os.environ, {"HERDR_APP_HOME": home}):
                res = selftest._probe_herdr_app("/bin/herdr-app", required=False, run_cmd=run_cmd)
            return res, checked, home

    def test_checks_both_bundled_mods_preferring_installed(self) -> None:
        res, checked, home = self._probe()
        self.assertEqual(res.status, "PASS")
        self.assertIn("hflow-graph & hflow-workers mod check OK", res.summary)
        self.assertEqual(checked, [f"{home}/mods/hflow-graph", f"{home}/mods/hflow-workers"])

    def test_falls_back_to_repo_mods(self) -> None:
        res, checked, _ = self._probe(repo_only=True)
        self.assertEqual(res.status, "PASS")
        self.assertIn("hflow-graph & hflow-workers mod check OK", res.summary)
        self.assertTrue(all("/mods/hflow-" in c for c in checked))

    def test_failed_mod_check_warns_with_mod_name(self) -> None:
        res, _, _ = self._probe(fail_on="hflow-workers")
        self.assertEqual(res.status, "WARN")
        self.assertIn("hflow-workers", res.summary)

    def test_l2_live_smoke_model_override_checks_and_records_target_model_backoff(self) -> None:
        from hflow.contracts import RunnerHealth
        from hflow.ledger import Ledger
        import re as _re

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            ledger = Ledger(db_path=hflow_home / "ledger.db")
            rm = resources.ResourceManager(ledger)
            # Only glm-4 is backed off; healthy glm-5 override must run and pass cleanly.
            rm.record_runtime_failure("omp:gateway/zai/glm-4", "usage limit reached")
            seen_cmds: list[list[str]] = []

            def pass_run(cmd, **_kw):
                seen_cmds.append(list(cmd))
                m = _re.search(r"HFLOW_SMOKE_[0-9a-f]+", " ".join(cmd))
                return _proc(m.group(0) if m else "ok", returncode=0)

            cli_health = {"omp": {"healthy": True, "installed": True}}
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}, clear=False):
                ok_res = selftest._run_live_smoke(
                    cli_health,
                    ledger=ledger,
                    smoke_runner="omp:gateway/zai/glm-4",
                    smoke_model="gateway/zai/glm-5",
                    sandbox_mode="shadow",
                    run_cmd=pass_run,
                    record_incidents_flag=True,
                    custom_run_cmd=True,
                )
                self.assertEqual(ok_res.status, "PASS", ok_res)
                self.assertTrue(seen_cmds and "gateway/zai/glm-5" in seen_cmds[0])

                # When glm-5 fails with quota error, backoff is written to omp:gateway/zai/glm-5 (NOT glm-4).
                seen_cmds.clear()
                fail_res = selftest._run_live_smoke(
                    cli_health,
                    ledger=ledger,
                    smoke_runner="omp:gateway/zai/glm-4",
                    smoke_model="gateway/zai/glm-5",
                    sandbox_mode="shadow",
                    run_cmd=lambda cmd, **_kw: _proc("", stderr="Usage limit reached", returncode=1),
                    record_incidents_flag=True,
                    custom_run_cmd=True,
                )
                self.assertEqual(fail_res.status, "FAIL")
                glm5_health = ledger.get_runner_health("omp:gateway/zai/glm-5")
                self.assertIsNotNone(glm5_health)
                assert glm5_health is not None
                self.assertEqual(glm5_health.failure_domain, "quota_exhausted")

                # Now that glm-5 IS in backoff, invoking live smoke must return structured FAIL without running cmd.
                ran_blocked = []
                blocked_res = selftest._run_live_smoke(
                    cli_health,
                    ledger=ledger,
                    smoke_runner="omp:gateway/zai/glm-4",
                    smoke_model="gateway/zai/glm-5",
                    sandbox_mode="shadow",
                    run_cmd=lambda cmd, **_kw: ran_blocked.append(cmd) or _proc("ok"),
                    record_incidents_flag=True,
                    custom_run_cmd=True,
                )
                self.assertEqual(blocked_res.status, "FAIL")
                self.assertEqual(blocked_res.failure_domain, "quota_exhausted")
                self.assertEqual(ran_blocked, [])

    def test_l2_live_smoke_no_record_reads_persistent_backoff_without_writing(self) -> None:
        with TemporaryDirectory() as tmp, _isolated_cli_home():
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            db_path = hflow_home / "ledger.db"
            ledger = Ledger(db_path=db_path)
            rm = resources.ResourceManager(ledger)
            rm.record_runtime_failure("omp:gateway/zai/glm-5", "usage limit reached")
            incidents_before = len(ledger.list_incidents(status=None, limit=100))

            smoke_calls: list[list[str]] = []

            def fake_which(name: str) -> str | None:
                return f"/fake/bin/{name}" if name in ("git", "omp") else None

            def fake_run(cmd, **_kw):
                if cmd == ["ps", "-eo", "pid=,ppid=,comm="]:
                    return _proc("1 0 init\n")
                joined = " ".join(str(x) for x in cmd)
                if "--version" in cmd:
                    return _proc("1.0.0\n")
                if "--help" in cmd:
                    return _proc("Usage: omp -p --model <id> --no-session --mode json --tools read,grep,find,ls\n")
                if "--list-models" in cmd or "models" in cmd:
                    return _proc("gateway/zai/glm-4\ngateway/zai/glm-5\ngateway/zai/glm-6\n")
                smoke_calls.append([str(x) for x in cmd])
                if "gateway/zai/glm-6" in joined:
                    return _proc("", stderr="Usage limit reached", returncode=1)
                nonce = _cmd_nonce(cmd)
                return _proc(f"{nonce}\n", returncode=0)

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}, clear=False):
                # 1) --no-record (record_incidents=False, ledger=None) must STILL read persistent backoff for --model target.
                rep_blocked = selftest.run_selftest(
                    "l2",
                    live_smoke=True,
                    smoke_runner="omp:gateway/zai/glm-4",
                    smoke_model="gateway/zai/glm-5",
                    record_incidents=False,
                    which=fake_which,
                    run_cmd=fake_run,
                    sandbox_mode="shadow",
                )
                chk_blocked = next(c for c in rep_blocked.checks if c.id == "l2.live_smoke")
                self.assertEqual(chk_blocked.status, "FAIL", chk_blocked)
                self.assertEqual(chk_blocked.failure_domain, "quota_exhausted")
                self.assertEqual(smoke_calls, [])

                # 2) On a healthy --model target that fails with quota error, --no-record must NOT write backoff or incidents.
                rep_fail = selftest.run_selftest(
                    "l2",
                    live_smoke=True,
                    smoke_runner="omp:gateway/zai/glm-4",
                    smoke_model="gateway/zai/glm-6",
                    record_incidents=False,
                    which=fake_which,
                    run_cmd=fake_run,
                    sandbox_mode="shadow",
                )
                chk_fail = next(c for c in rep_fail.checks if c.id == "l2.live_smoke")
                self.assertEqual(chk_fail.status, "FAIL", chk_fail)
                self.assertTrue(smoke_calls)
                self.assertIsNone(ledger.get_runner_health("omp:gateway/zai/glm-6"))
                self.assertEqual(len(ledger.list_incidents(status=None, limit=100)), incidents_before)

            # 3) On a fresh HFLOW_HOME with no ledger.db, --no-record must NOT create ledger.db on disk.
            fresh_home = root / "fresh-home"
            fresh_home.mkdir()
            smoke_calls.clear()
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(fresh_home)}, clear=False):
                rep_fresh = selftest.run_selftest(
                    "l2",
                    live_smoke=True,
                    smoke_runner="omp:gateway/zai/glm-4",
                    smoke_model="gateway/zai/glm-5",
                    record_incidents=False,
                    which=fake_which,
                    run_cmd=fake_run,
                    sandbox_mode="shadow",
                )
                chk_fresh = next(c for c in rep_fresh.checks if c.id == "l2.live_smoke")
                self.assertEqual(chk_fresh.status, "PASS", chk_fresh)
                self.assertFalse((fresh_home / "ledger.db").exists())

    def test_selftest_all_and_l3_no_record_never_crash_or_create_ledger(self) -> None:
        with TemporaryDirectory() as tmp, _isolated_cli_home():
            root = Path(tmp)

            def fake_which(name: str) -> str | None:
                return f"/fake/bin/{name}" if name in ("git", "claude") else None

            def fake_run(cmd, **_kw):
                if "--version" in cmd:
                    return _proc("2.0.0\n")
                if "--help" in cmd:
                    return _proc(
                        "Usage: claude -p --model <id> --output-format json --permission-mode <m> "
                        "--allowedTools <t> --add-dir <d> --dangerously-skip-permissions --strict-mcp-config --tools <t>\n"
                    )
                nonce = _cmd_nonce(cmd)
                if nonce:
                    return _proc(f"{nonce}\n", returncode=0)
                return _proc("ok\n", returncode=0)

            # 1) No persistent ledger.db yet: --tier all --no-record (with & without --live-smoke) and --tier l3 --no-record succeed cleanly without creating ledger.db.
            fresh_home = root / "fresh-home"
            fresh_home.mkdir()
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(fresh_home)}, clear=False),
                mock.patch.object(selftest, "run_builtin_l0", return_value=[selftest.CheckResult(id="l0.stub", tier="l0", status="PASS", duration_ms=1, summary="ok")]),
                mock.patch.object(selftest, "run_builtin_l1", return_value=[selftest.CheckResult(id="l1.stub", tier="l1", status="PASS", duration_ms=1, summary="ok")]),
            ):
                rep_all = selftest.run_selftest(
                    "all", record_incidents=False, which=fake_which, run_cmd=fake_run, sandbox_mode="shadow",
                )
                self.assertTrue(rep_all.ok, rep_all)
                self.assertTrue(any(c.id == "l3.incidents.open" and c.status == "PASS" for c in rep_all.checks))
                self.assertFalse((fresh_home / "ledger.db").exists())

                rep_all_smoke = selftest.run_selftest(
                    "all", live_smoke=True, smoke_runner="claude", record_incidents=False,
                    which=fake_which, run_cmd=fake_run, sandbox_mode="shadow",
                )
                self.assertTrue(rep_all_smoke.ok, rep_all_smoke)
                self.assertTrue(any(c.id == "l2.live_smoke" and c.status == "PASS" for c in rep_all_smoke.checks))
                self.assertTrue(any(c.id == "l3.incidents.open" and c.status == "PASS" for c in rep_all_smoke.checks))
                self.assertFalse((fresh_home / "ledger.db").exists())

                rep_l3 = selftest.run_selftest("l3", record_incidents=False)
                self.assertTrue(rep_l3.ok, rep_l3)
                self.assertFalse((fresh_home / "ledger.db").exists())

            # 2) Existing persistent ledger.db with an open incident: --tier all --no-record reads it cleanly in L3 without writing.
            seeded_home = root / "seeded-home"
            seeded_home.mkdir()
            seeded_ledger = Ledger(db_path=seeded_home / "ledger.db")
            selftest.record_incident(
                seeded_ledger, text="usage limit reached", runner_id="claude", binary="claude",
                model_id="claude-sonnet-4-6", source="live_smoke", failure_domain="quota_exhausted",
            )
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(seeded_home)}, clear=False),
                mock.patch.object(selftest, "run_builtin_l0", return_value=[selftest.CheckResult(id="l0.stub", tier="l0", status="PASS", duration_ms=1, summary="ok")]),
                mock.patch.object(selftest, "run_builtin_l1", return_value=[selftest.CheckResult(id="l1.stub", tier="l1", status="PASS", duration_ms=1, summary="ok")]),
            ):
                rep_seeded = selftest.run_selftest(
                    "all", record_incidents=False, which=fake_which, run_cmd=fake_run, sandbox_mode="shadow",
                )
                self.assertTrue(rep_seeded.ok, rep_seeded)
                l3_open = next(c for c in rep_seeded.checks if c.id == "l3.incidents.open")
                self.assertEqual(l3_open.status, "WARN")
                self.assertIn("1 open incident", l3_open.summary)

    def test_l2_live_smoke_omitted_model_enforces_native_default_model_backoff(self) -> None:
        with TemporaryDirectory() as tmp, _isolated_cli_home():
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            db_path = hflow_home / "ledger.db"
            ledger = Ledger(db_path=db_path)
            ledger.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:claude-sonnet-4-6",
                    host_id="local",
                    status="blocked",
                    failure_domain="quota_exhausted",
                    reason="usage limit reached",
                    checked_at=time.time(),
                    retry_after=time.time() + 1800.0,
                )
            )
            smoke_cmds: list[list[str]] = []

            def fake_which(name: str) -> str | None:
                return f"/fake/bin/{name}" if name in ("git", "claude") else None

            def fake_run(cmd, **_kw):
                if "--version" in cmd:
                    return _proc("2.0.0\n")
                if "--help" in cmd:
                    return _proc(
                        "Usage: claude -p --model <id> --output-format json --permission-mode <m> "
                        "--allowedTools <t> --add-dir <d> --dangerously-skip-permissions --strict-mcp-config --tools <t>\n"
                    )
                nonce = _cmd_nonce(cmd)
                if nonce:
                    smoke_cmds.append([str(x) for x in cmd])
                    return _proc(f"{nonce}\n", returncode=0)
                return _proc("ok\n", returncode=0)

            with mock.patch.dict(
                os.environ,
                {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": "claude-sonnet-4-6"},
                clear=False,
            ):
                rep = selftest.run_selftest(
                    "l2",
                    live_smoke=True,
                    smoke_runner="claude",
                    record_incidents=False,
                    which=fake_which,
                    run_cmd=fake_run,
                    sandbox_mode="shadow",
                )
                chk = next(c for c in rep.checks if c.id == "l2.live_smoke")
                self.assertEqual(chk.status, "FAIL", chk)
                self.assertEqual(chk.failure_domain, "quota_exhausted")
                self.assertEqual(smoke_cmds, [])

                # Admission and interactive launch on native `claude` also honor backoff for ANTHROPIC_MODEL.
                rm = resources.ResourceManager(ledger)
                with (
                    mock.patch.object(resources.shutil, "which", return_value="/fake/bin/claude"),
                    mock.patch.object(resources.ResourceManager, "_probe_cli", return_value=""),
                ):
                    self.assertFalse(rm.probe_runner_health("claude").is_usable())
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command(
                        "claude", "go", hflow_home, str(hflow_home), ledger_db=db_path,
                    )

    def test_native_slot_cached_local_health_and_remote_fleet_backoff(self) -> None:
        from hflow import model_stack
        from hflow.contracts import FleetNode

        with TemporaryDirectory() as tmp, _isolated_cli_home():
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            db_path = hflow_home / "ledger.db"
            ledger = Ledger(db_path=db_path)
            local_node = FleetNode("local", "local", is_local=True, online=True, available_clis=["claude"])
            remote_opus = FleetNode("gpu-1", "gpu-1", is_local=False, online=True, available_clis=["claude"])
            remote_ok = FleetNode("gpu-2", "gpu-2", is_local=False, online=True, available_clis=["claude"])

            # 1) Pre-warm healthy local cache for native `claude`, then record model-scoped backoff
            #    (tested with both ANTHROPIC_MODEL env var AND catalog default_model).
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": "claude-sonnet-4-6"}, clear=False),
                mock.patch.object(resources.shutil, "which", return_value="/fake/bin/claude"),
                mock.patch.object(resources.ResourceManager, "_probe_cli", return_value=""),
            ):
                rm = resources.ResourceManager(ledger)
                self.assertTrue(rm.probe_runner_health("claude").is_usable())
                claude_prof = rm._profile("claude")
                assert claude_prof is not None
                self.assertEqual([n.id for n in rm.usable_fleet_nodes(claude_prof, [local_node])], ["local"])

                ledger.upsert_runner_health(
                    RunnerHealth(
                        runner_id="claude:claude-sonnet-4-6",
                        host_id="local",
                        status="blocked",
                        failure_domain="quota_exhausted",
                        reason="local sonnet quota exhausted",
                        checked_at=time.time(),
                        retry_after=time.time() + 1800.0,
                    )
                )
                # Cached healthy `claude` row must NOT bypass model-scoped backoff in probe or usable_fleet_nodes.
                self.assertFalse(rm.probe_runner_health("claude").is_usable())
                self.assertEqual(rm.usable_fleet_nodes(claude_prof, [local_node]), [])

            # Same check via catalog default_model (no ANTHROPIC_MODEL env var).
            cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="claude-sonnet-4-6",
                        models=[
                            model_stack.DiscoveredModel(
                                cli="claude", model_id="claude-sonnet-4-6", family="claude", source="claude",
                            ),
                        ],
                    )
                }
            )
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False),
                mock.patch.object(resources.shutil, "which", return_value="/fake/bin/claude"),
                mock.patch.object(resources.ResourceManager, "_probe_cli", return_value=""),
            ):
                model_stack.save_catalog(cat)
                rm_cat = resources.ResourceManager(ledger)
                claude_prof_cat = rm_cat._profile("claude")
                assert claude_prof_cat is not None
                self.assertFalse(rm_cat.probe_runner_health("claude").is_usable())
                self.assertEqual(rm_cat.usable_fleet_nodes(claude_prof_cat, [local_node]), [])

            # 2) SSH Fleet: coordinator defaults to Sonnet (healthy locally), remote `gpu-1` has active Opus backoff.
            #    Native `claude` (omits --model) must reject `gpu-1` in usable_fleet_nodes AND build_headless_cmd,
            #    while healthy `gpu-2`, `local`, and explicit `claude:claude-sonnet-4-6` on `gpu-1` remain usable.
            fleet_ledger = Ledger(db_path=root / "fleet.db")
            fleet_ledger.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:claude-opus-4-6",
                    host_id="gpu-1",
                    status="blocked",
                    failure_domain="quota_exhausted",
                    reason="remote opus quota exhausted",
                    checked_at=time.time(),
                    retry_after=time.time() + 1800.0,
                )
            )
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": "claude-sonnet-4-6"}, clear=False),
                mock.patch.object(resources.shutil, "which", return_value="/fake/bin/claude"),
                mock.patch.object(resources.ResourceManager, "_probe_cli", return_value=""),
            ):
                frm = resources.ResourceManager(fleet_ledger)
                native_prof = frm._profile("claude")
                explicit_prof = frm._profile("claude:claude-sonnet-4-6")
                assert native_prof is not None and explicit_prof is not None
                self.assertEqual(
                    [n.id for n in frm.usable_fleet_nodes(native_prof, [local_node, remote_opus, remote_ok])],
                    ["local", "gpu-2"],
                )
                with self.assertRaises(ValueError):
                    frm.build_headless_cmd("claude", "go", host_ids=("gpu-1",))
                # Healthy remote `gpu-2` builds native command without falsely stamping coordinator's local model into telemetry.
                remote_telem: dict[str, str] = {}
                ok_cmd = frm.build_headless_cmd("claude", "go", host_ids=("gpu-2",), telemetry_out=remote_telem)
                self.assertNotIn("--model", ok_cmd)
                self.assertEqual(remote_telem.get("model_id"), "")
                # Explicit `--model claude-sonnet-4-6` on `gpu-1` is NOT blocked by `claude:claude-opus-4-6`.
                self.assertEqual(
                    [n.id for n in frm.usable_fleet_nodes(explicit_prof, [remote_opus])],
                    ["gpu-1"],
                )
                exp_cmd = frm.build_headless_cmd("claude:claude-sonnet-4-6", "go", host_ids=("gpu-1",))
                self.assertIn("--model", exp_cmd)
                self.assertIn("claude-sonnet-4-6", exp_cmd)

            # 3) Stale pin falling back to native default model must still enforce model-scoped backoff before local healthy cache.
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {"pins": {"claude": "claude-deleted-2024"}},
            }), encoding="utf-8")
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False),
                mock.patch.object(resources.shutil, "which", return_value="/fake/bin/claude"),
                mock.patch.object(resources.ResourceManager, "_probe_cli", return_value=""),
            ):
                model_stack.save_catalog(cat)
                rm_stale_pin = resources.ResourceManager(ledger)
                stale_prof = rm_stale_pin._profile("claude")
                assert stale_prof is not None
                self.assertEqual(stale_prof.model_id, "")
                self.assertFalse(rm_stale_pin.probe_runner_health("claude").is_usable())
                self.assertEqual(rm_stale_pin.usable_fleet_nodes(stale_prof, [local_node]), [])
            (hflow_home / "config.json").unlink()

            # 4) Claude rolling alias (`ANTHROPIC_MODEL=sonnet` + `ANTHROPIC_DEFAULT_SONNET_MODEL=claude-sonnet-4-6`)
            #    must honor backoff recorded against `claude:claude-sonnet-4-6` across probe, fleet, and headless launch.
            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "HFLOW_HOME": str(hflow_home),
                        "ANTHROPIC_MODEL": "sonnet",
                        "ANTHROPIC_DEFAULT_SONNET_MODEL": "claude-sonnet-4-6",
                    },
                    clear=False,
                ),
                mock.patch.object(resources.shutil, "which", return_value="/fake/bin/claude"),
                mock.patch.object(resources.ResourceManager, "_probe_cli", return_value=""),
            ):
                rm_alias = resources.ResourceManager(ledger)
                alias_prof = rm_alias._profile("claude")
                assert alias_prof is not None
                self.assertFalse(rm_alias.probe_runner_health("claude").is_usable())
                self.assertEqual(rm_alias.usable_fleet_nodes(alias_prof, [local_node]), [])
                with self.assertRaises(ValueError):
                    rm_alias.build_headless_cmd("claude", "go")
                with self.assertRaises(ValueError):
                    rm_alias.build_headless_cmd("claude:sonnet", "go")

            # 5) Remote SSH native completion telemetry must NOT backfill coordinator's default model or degrade it.
            from hflow import formations
            from hflow.formations import WorkerTask

            remote_telem_ledger = Ledger(db_path=root / "remote-telem.db")
            spec = ExecutionSpec(
                task_id="t-rem", project="demo", formation="decompose",
                repo_path=str(root), title="remote-native-telem", description="test",
            )
            remote_telem_ledger.create_run(spec, run_id="run-rem-telem", base_sha="deadbeef", resolved_mode="decompose")
            events_seen: list[tuple[str, dict]] = []
            with mock.patch.dict(
                os.environ,
                {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": "claude-sonnet-4-6"},
                clear=False,
            ):
                model_stack.save_catalog(cat)
                engine = formations.FormationOrchestrator(
                    spec,
                    SimpleNamespace(available_runners=["claude"]),
                    ledger=remote_telem_ledger,
                    resources=resources.ResourceManager(remote_telem_ledger),
                )
                engine.run_id = "run-rem-telem"
                engine.mode = "decompose"
                engine._worker_event = lambda kind, _att, **payload: events_seen.append((kind, dict(payload)))
                engine._schedule_post_task_adapt = lambda _att: None
                for idx in range(5):
                    aid = f"att-rem-{idx}"
                    tid = f"task-rem-{idx}"
                    remote_telem_ledger.register_attempt(
                        "run-rem-telem", tid, aid, runner="claude", role="worker", host="gpu-1", work_dir=str(root),
                    )
                    wtask = WorkerTask(
                        name=f"w{idx}", runner="claude", role="worker", work_dir=str(root),
                        run_id="run-rem-telem", task_id=tid, attempt_id=aid, node=remote_opus,
                    )
                    att = formations._Attempt(
                        task=wtask,
                        handle={"host": "gpu-1", "telemetry_meta": {"cli": "claude", "binary": "claude", "model_id": "", "policy": "native"}},
                        started_at=time.monotonic() - 1.0,
                        error="remote quota failure",
                    )
                    engine._complete(att, status="failed")
                finished_payloads = [p for kind, p in events_seen if kind == "job.finished"]
                self.assertEqual(len(finished_payloads), 5)
                self.assertTrue(all("requested_model" not in p for p in finished_payloads), finished_payloads)
                slot_model_stats = remote_telem_ledger.summarize_runner_telemetry(group_by="slot_model")
                self.assertNotIn("claude|claude:claude-sonnet-4-6", slot_model_stats)

    def test_audit_vrd_4470_eight_regressions(self) -> None:
        from hflow import model_stack, shadow_sandbox

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()

            # 1) Colons in model IDs (e.g. OpenRouter `:free`) must NOT be stripped as CLI prefixes.
            self.assertEqual(
                selftest._smoke_model_slug("openrouter/deepseek/deepseek-r1:free", cli="omp"),
                "openrouter/deepseek/deepseek-r1:free",
            )
            self.assertEqual(
                selftest._smoke_model_slug("omp:openrouter/deepseek/deepseek-r1:free", cli="omp"),
                "openrouter/deepseek/deepseek-r1:free",
            )
            omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        models=[
                            model_stack.DiscoveredModel(
                                cli="omp", model_id="openrouter/deepseek/deepseek-r1:free",
                                provider="openrouter", family="deepseek", source="omp",
                            ),
                        ],
                    )
                }
            )
            seen_omp_cmds: list[list[str]] = []

            def omp_fake_run(cmd, **_kw):
                seen_omp_cmds.append([str(x) for x in cmd])
                return _proc(_cmd_nonce(cmd) + "\n", returncode=0)

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}, clear=False):
                omp_res = selftest._run_live_smoke(
                    {"omp": {"healthy": True, "installed": True}},
                    smoke_runner="omp",
                    smoke_model="openrouter/deepseek/deepseek-r1:free",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=omp_fake_run,
                    custom_run_cmd=True,
                    catalog=omp_cat,
                )
                self.assertEqual(omp_res.status, "PASS", omp_res)
                self.assertTrue(seen_omp_cmds)
                self.assertIn("openrouter/deepseek/deepseek-r1:free", seen_omp_cmds[0])
                self.assertNotIn("free", seen_omp_cmds[0])

            # 2) Default shadow live smoke on native `claude` with settings `model=opus` must pass `--model opus`
            #    so isolated empty shadow CLAUDE_CONFIG_DIR genuinely probes `opus`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus"}), encoding="utf-8",
            )
            claude_opus_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                        ],
                    )
                }
            )
            seen_claude_cmds: list[list[str]] = []

            def claude_stream_run(cmd, **_kw):
                seen_claude_cmds.append([str(x) for x in cmd])
                nonce = _cmd_nonce(cmd)
                # 8) Also verify Claude stream-json emitting BOTH assistant + matching result succeeds.
                stream = (
                    json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": nonce}]}})
                    + "\n"
                    + json.dumps({"type": "result", "subtype": "success", "result": nonce})
                    + "\n"
                )
                return _proc(stream, returncode=0)

            with mock.patch.dict(
                os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False,
            ):
                cl_res = selftest._run_live_smoke(
                    {"claude": {"healthy": True, "installed": True}},
                    smoke_runner="claude",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=claude_stream_run,
                    custom_run_cmd=True,
                    sandbox_mode="shadow",
                    catalog=claude_opus_cat,
                )
                self.assertEqual(cl_res.status, "PASS", cl_res)
                self.assertTrue(seen_claude_cmds)
                self.assertIn("--model", seen_claude_cmds[0])
                self.assertIn("opus", seen_claude_cmds[0])

            # Verify mismatched assistant echo + matching result still fails (no echo bypass).
            echo_stream = (
                json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "Reply with exactly the token: HFLOW_SMOKE_12345678"}]}})
                + "\n"
                + json.dumps({"type": "result", "subtype": "success", "result": "HFLOW_SMOKE_12345678"})
                + "\n"
            )
            extracted_echo, _ = selftest.extract_assistant_smoke_text(
                echo_stream, "", cli="claude", prompt="Reply with exactly the token: HFLOW_SMOKE_12345678",
            )
            self.assertFalse(selftest._assistant_matches_nonce(extracted_echo, "HFLOW_SMOKE_12345678"))

            # 3) Live Claude settings.json (`model: opus`) must beat stale cached catalog (`default_model: sonnet`)
            #    for backoff enforcement in both v1 and v3.
            stale_sonnet_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", source="claude"),
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                        ],
                    )
                }
            )
            l3 = Ledger(db_path=root / "claude-live-settings.db")
            l3.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:opus", host_id="local", status="blocked",
                    failure_domain="quota_exhausted", reason="opus quota",
                    checked_at=time.time(), retry_after=time.time() + 1800.0,
                )
            )
            with mock.patch.dict(
                os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False,
            ):
                model_stack.save_catalog(stale_sonnet_cat)
                rm3 = resources.ResourceManager(l3)
                with self.assertRaises(ValueError):
                    rm3.build_headless_cmd("claude", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l3.db_path)

            # 4) Claude `[1m]` context suffix backoff must be bidirectional (both write-canonical and raw SQLite row).
            l4 = Ledger(db_path=root / "claude-suffix.db")
            rm4 = resources.ResourceManager(l4)
            rm4.record_runtime_failure("claude:claude-sonnet-4-6[1m]", "usage limit reached")
            with self.assertRaises(ValueError):
                rm4.build_headless_cmd("claude:claude-sonnet-4-6", "go")
            l4_raw = Ledger(db_path=root / "claude-suffix-raw.db")
            l4_raw.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:claude-sonnet-4-6[1m]", host_id="local", status="blocked",
                    failure_domain="quota_exhausted", reason="1m quota",
                    checked_at=time.time(), retry_after=time.time() + 1800.0,
                )
            )
            rm4_raw = resources.ResourceManager(l4_raw)
            with self.assertRaises(ValueError):
                rm4_raw.build_headless_cmd("claude:claude-sonnet-4-6", "go")

            # 5) Stale pin restoring `previous_policy="canary"` must route around backed-off canary to healthy stable (v1 + v3).
            (fake_home / ".claude" / "settings.json").write_text("{}", encoding="utf-8")
            canary_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        models=[
                            model_stack.DiscoveredModel(
                                cli="claude", model_id="claude-sonnet-4-5", family="claude", subfamily="sonnet", source="claude",
                            ),
                            model_stack.DiscoveredModel(
                                cli="claude", model_id="claude-sonnet-4-6", family="claude", subfamily="sonnet", source="claude",
                            ),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "pins": {"claude": "claude-sonnet-4-0"},
                    "slots": {
                        "claude": {
                            "policy": "pin",
                            "previous_policy": "canary",
                            "canary_model": "claude-sonnet-4-6",
                            "previous_stable": "claude-sonnet-4-5",
                            "canary_ratio": 1.0,
                        }
                    },
                }
            }), encoding="utf-8")
            l5 = Ledger(db_path=root / "stale-pin-canary.db")
            l5.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:claude-sonnet-4-6", host_id="local", status="blocked",
                    failure_domain="quota_exhausted", reason="canary quota",
                    checked_at=time.time(), retry_after=time.time() + 1800.0,
                )
            )
            with mock.patch.dict(
                os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False,
            ):
                model_stack.save_catalog(canary_cat)
                rm5 = resources.ResourceManager(l5)
                v3_cmd = rm5.build_headless_cmd("claude", "go")
                self.assertIn("claude-sonnet-4-5", v3_cmd)
                self.assertNotIn("claude-sonnet-4-6", v3_cmd)
                v1_cmd = v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l5.db_path)
                self.assertIn("claude-sonnet-4-5", v1_cmd)
                self.assertNotIn("claude-sonnet-4-6", v1_cmd)

            # 6) Cold-start (empty catalog) canary backoff fallback must enforce slot `lineage`.
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "claude": {
                            "policy": "canary",
                            "lineage": "sonnet",
                            "canary_ratio": 0.0,
                            "previous_stable": "claude-sonnet-4-5",
                            "fallback_model": "claude-sonnet-4-5",
                            "canary_model": "claude-opus-4-6",
                        }
                    }
                }
            }), encoding="utf-8")
            l6 = Ledger(db_path=root / "cold-lineage.db")
            l6.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:claude-sonnet-4-5", host_id="local", status="blocked",
                    failure_domain="quota_exhausted", reason="sonnet 4.5 quota",
                    checked_at=time.time(), retry_after=time.time() + 1800.0,
                )
            )
            with mock.patch.dict(
                os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False,
            ):
                model_stack.save_catalog(model_stack.CatalogSnapshot(clis={}))
                rm6 = resources.ResourceManager(l6)
                with self.assertRaises(ValueError):
                    rm6.build_headless_cmd("claude", "go")
            (hflow_home / "config.json").unlink()

            # 7) Default live smoke with kernel `sandbox-exec` must skip host CLI tree snapshots
            #    and never fail with `host_cli_home_truncated` when unrelated host dirs are deep.
            def fake_kernel_subproc(cmd, **_kw):
                nonce = _cmd_nonce(cmd)
                return _proc(f"{nonce}\n", returncode=0)

            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}, clear=False),
                mock.patch.object(shadow_sandbox, "is_sandbox_exec_available", return_value=True),
                mock.patch.object(
                    shadow_sandbox, "wrap_sandbox_exec_cmd",
                    side_effect=lambda argv, root_dir, allow_network=True, base_env=None: (["/usr/bin/sandbox-exec", "-p", "(version 1)", *argv], True, "(version 1)"),
                ),
                mock.patch.object(
                    shadow_sandbox, "snapshot_host_cli_home_meta",
                    side_effect=AssertionError("must not snapshot host CLI dirs when sandbox-exec kernel guard is active"),
                ),
                mock.patch.object(subprocess, "run", side_effect=fake_kernel_subproc),
            ):
                kres = selftest._run_live_smoke(
                    {"grok": {"healthy": True, "installed": True}},
                    smoke_runner="grok",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=subprocess.run,
                    custom_run_cmd=False,
                    sandbox_mode="shadow",
                )
                self.assertEqual(kres.status, "PASS", kres)
                self.assertIn("sandbox_exec_used=true", kres.detail)
                self.assertIn("host_untouched=true", kres.detail)

    def test_audit_vrd_8e75_ten_regressions(self) -> None:
        from hflow import model_stack, shadow_sandbox

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()

            # 1) Executor & slot aliases (`claude-code:opus`, `glm-5.3:<model>`) are stripped in `_smoke_model_slug`.
            self.assertEqual(selftest._smoke_model_slug("claude-code:opus", cli="claude"), "opus")
            self.assertEqual(selftest._smoke_model_slug("glm-5.3:zai-org/GLM-5.3", cli="omp"), "zai-org/GLM-5.3")

            # 2) Shadow smoke resolves Claude settings alias binding (`model=opus` + `ANTHROPIC_DEFAULT_OPUS_MODEL`).
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/opus-x"}}),
                encoding="utf-8",
            )
            seen_shadow: list[list[str]] = []

            def shadow_alias_run(cmd, **_kw):
                seen_shadow.append([str(x) for x in cmd])
                return _proc(_cmd_nonce(cmd) + "\n", returncode=0)

            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                sres = selftest._run_live_smoke(
                    {"claude": {"healthy": True, "installed": True}},
                    smoke_runner="claude",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=shadow_alias_run,
                    custom_run_cmd=True,
                    sandbox_mode="shadow",
                )
                self.assertEqual(sres.status, "PASS", sres)
                self.assertTrue(seen_shadow)
                self.assertIn("proxy/opus-x", seen_shadow[0])
                self.assertNotIn("opus", seen_shadow[0])

            # 3) Configured native Claude slot (`policy=native`) in v1 enforces live settings (`opus`) over stale cached `sonnet`.
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({"model": "opus"}), encoding="utf-8")
            (hflow_home / "config.json").write_text(
                json.dumps({"model_stack": {"slots": {"claude": {"policy": "native"}}}}), encoding="utf-8",
            )
            stale_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", source="claude"),
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                        ],
                    )
                }
            )
            l_native = Ledger(db_path=root / "v1-native-claude.db")
            l_native.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:opus", host_id="local", status="blocked",
                    failure_domain="quota_exhausted", reason="opus quota",
                    checked_at=time.time(), retry_after=time.time() + 1800.0,
                )
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                model_stack.save_catalog(stale_cat)
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command(
                        "claude", "go", hflow_home, str(hflow_home), ledger_db=l_native.db_path,
                    )
            (fake_home / ".claude" / "settings.json").write_text("{}", encoding="utf-8")

            # 4) Bidirectional Ledger Claude suffix lookup & SQL LIKE `_` wildcard escaping.
            l_suf = Ledger(db_path=root / "claude-suf-bidir.db")
            l_suf.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:claude-sonnet-4-6", host_id="local", status="blocked",
                    failure_domain="quota_exhausted", reason="unsuffixed backoff",
                    checked_at=time.time(), retry_after=time.time() + 1800.0,
                )
            )
            l_suf.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:customAregion[1m]", host_id="local", status="blocked",
                    failure_domain="quota_exhausted", reason="wildcard trap",
                    checked_at=time.time(), retry_after=time.time() + 1800.0,
                )
            )
            hit_200k = l_suf.get_runner_health("claude:claude-sonnet-4-6[200k]", host_id="local")
            self.assertIsNotNone(hit_200k)
            assert hit_200k is not None
            self.assertEqual(hit_200k.status, "blocked")
            self.assertIsNone(l_suf.get_runner_health("claude:custom_region", host_id="local"))

            # 5a) `normalize_runner("omp-glm")` preserves slot when stale pin restores `previous_policy="canary"`.
            omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        models=[
                            model_stack.DiscoveredModel(cli="omp", model_id="gw/zai/glm-4.5", provider="gw", family="glm", source="omp"),
                            model_stack.DiscoveredModel(cli="omp", model_id="gw/zai/glm-4.6", provider="gw", family="glm", source="omp"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "pins": {"omp-glm": "gw/zai/glm-4.0"},
                    "slots": {
                        "omp-glm": {
                            "family": "glm",
                            "include_patterns": [],
                            "policy": "pin",
                            "previous_policy": "canary",
                            "canary_model": "gw/zai/glm-4.6",
                            "previous_stable": "gw/zai/glm-4.5",
                            "canary_ratio": 1.0,
                        }
                    },
                }
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}, clear=False):
                model_stack.save_catalog(omp_cat)
                self.assertEqual(v1_driver.normalize_runner("omp-glm"), "omp-glm")

            # 5b) Cold health cache `healthy_runners` admits stale-pin slot that resolved to healthy stable catalog model.
            cl_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="claude-sonnet-4-5", family="claude", subfamily="sonnet", source="claude"),
                            model_stack.DiscoveredModel(cli="claude", model_id="claude-sonnet-4-6", family="claude", subfamily="sonnet", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "pins": {"claude": "claude-sonnet-4-0"},
                    "slots": {
                        "claude": {
                            "policy": "pin",
                            "previous_policy": "canary",
                            "canary_model": "claude-sonnet-4-6",
                            "previous_stable": "claude-sonnet-4-5",
                            "canary_ratio": 1.0,
                        }
                    },
                }
            }), encoding="utf-8")
            l_adm = Ledger(db_path=root / "stale-pin-admit.db")
            l_adm.upsert_runner_health(
                RunnerHealth(
                    runner_id="claude:claude-sonnet-4-6", host_id="local", status="blocked",
                    failure_domain="quota_exhausted", reason="canary quota",
                    checked_at=time.time(), retry_after=time.time() + 1800.0,
                )
            )
            cl_help = "--print --dangerously-skip-permissions --permission-mode --tools --strict-mcp-config --model"
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False),
                mock.patch.object(resources.shutil, "which", return_value="/bin/claude"),
                mock.patch.object(resources.subprocess, "run", return_value=subprocess.CompletedProcess(args=[], returncode=0, stdout=cl_help.encode(), stderr=b"")),
            ):
                model_stack.save_catalog(cl_cat)
                rm_adm = resources.ResourceManager(l_adm)
                admitted = rm_adm.healthy_runners(["claude"])
                self.assertEqual([p.id for p in admitted], ["claude"])
                self.assertEqual(admitted[0].model_id, "claude-sonnet-4-5")

            # 5c) Nested `binding.previous_policy="track_family"` overrides top-level `previous_policy="canary"`.
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "pins": {"claude": "claude-sonnet-4-0"},
                    "slots": {
                        "claude": {
                            "policy": "pin",
                            "previous_policy": "canary",
                            "binding": {"policy": "pin", "previous_policy": "track_family"},
                            "canary_model": "claude-sonnet-4-6",
                            "previous_stable": "claude-sonnet-4-5",
                            "canary_ratio": 1.0,
                        }
                    },
                }
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                model_stack.save_catalog(cl_cat)
                st_nested = model_stack.ModelStack()
                rule_nested = st_nested.rules()["claude"]
                res_nested = st_nested.resolve_slot("claude", refresh=False)
                self.assertIsNone(model_stack.effective_canary_rule(st_nested, rule_nested, resolved=res_nested))

            # 6) Cold-start empty catalog with locked `subfamilies=["sonnet"]` rejects Opus static fallback.
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "claude": {
                            "policy": "canary",
                            "subfamilies": ["sonnet"],
                            "canary_model": "claude-sonnet-4-6",
                            "fallback_model": "claude-opus-4-6",
                            "canary_ratio": 0.0,
                        }
                    }
                }
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                model_stack.save_catalog(model_stack.CatalogSnapshot(clis={}))
                res_locked = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertNotEqual(res_locked.model_id, "claude-opus-4-6")
                self.assertEqual(res_locked.model_id, "")
            (hflow_home / "config.json").unlink()

            # 7) External `OMP_HOME` / `OMP_CODING_AGENT_DIR` outside `$HOME` are stripped from shadow env and denied in SBPL profile.
            ext_omp = root / "external-omp-host"
            ext_agent = ext_omp / "agent"
            ext_agent.mkdir(parents=True)
            probe_root = root / "probe-root"
            ext_env = {"OMP_HOME": str(ext_omp), "OMP_CODING_AGENT_DIR": str(ext_agent)}
            s_env = shadow_sandbox.build_shadow_env("omp", probe_root, base_env=ext_env)
            self.assertNotEqual(s_env.get("OMP_HOME"), str(ext_omp))
            self.assertNotEqual(s_env.get("OMP_CODING_AGENT_DIR"), str(ext_agent))
            self.assertTrue(str(s_env.get("OMP_HOME", "")).startswith(str(probe_root)))
            sbpl = shadow_sandbox.build_sandbox_exec_profile(probe_root, base_env=ext_env)
            self.assertIn(f'(deny file-write* (subpath "{ext_omp.resolve()}"))', sbpl)
            self.assertIn(f'(deny file-write* (subpath "{ext_agent.resolve()}"))', sbpl)

            # 8) OMP JSONL result event with both `message.role=assistant` and `result` deduplicates cleanly,
            #    while `structured_output` containing prompt echo is still caught and rejected.
            nonce = "HFLOW_SMOKE_a1b2c3d4"
            omp_ok_stream = (
                json.dumps({"type": "message_end", "message": {"role": "assistant", "content": nonce}})
                + "\n"
                + json.dumps({"type": "result", "message": {"role": "assistant", "content": nonce}, "result": nonce})
                + "\n"
            )
            omp_text, omp_parsed = selftest.extract_assistant_smoke_text(omp_ok_stream, "", cli="omp")
            self.assertTrue(omp_parsed)
            self.assertTrue(selftest._assistant_matches_nonce(omp_text, nonce), omp_text)

            omp_echo_stream = (
                json.dumps({
                    "type": "result",
                    "result": nonce,
                    "structured_output": f"Reply with exactly the token: {nonce}",
                })
                + "\n"
            )
            omp_echo_text, _ = selftest.extract_assistant_smoke_text(
                omp_echo_stream, "", cli="omp", prompt=f"Reply with exactly the token: {nonce}",
            )
            self.assertFalse(selftest._assistant_matches_nonce(omp_echo_text, nonce), omp_echo_text)

    def test_audit_vrd_229f_six_regressions(self) -> None:
        from hflow import model_stack, shadow_sandbox

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()

            # 1) Claude shadow smoke resolves rolling alias BEFORE policy checks AND preserves `[1m]` suffix.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/opus-x"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(
                json.dumps({"executors": {"claude": {"disabled_models": ["proxy/opus-x"]}}}),
                encoding="utf-8",
            )
            ran_disabled: list[list[str]] = []
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                blocked = selftest._run_live_smoke(
                    {"claude": {"healthy": True, "installed": True}},
                    smoke_runner="claude",
                    smoke_model="claude-code:opus",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=lambda cmd, **_kw: ran_disabled.append(list(cmd)) or _proc(_cmd_nonce(cmd) + "\n"),
                    custom_run_cmd=True,
                    sandbox_mode="shadow",
                )
                self.assertEqual(blocked.status, "FAIL", blocked)
                self.assertEqual(blocked.failure_domain, "policy_blocked")
                self.assertEqual(ran_disabled, [])

                blocked_1m = selftest._run_live_smoke(
                    {"claude": {"healthy": True, "installed": True}},
                    smoke_runner="claude",
                    smoke_model="claude-code:opus[1m]",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=lambda cmd, **_kw: ran_disabled.append(list(cmd)) or _proc(_cmd_nonce(cmd) + "\n"),
                    custom_run_cmd=True,
                    sandbox_mode="shadow",
                )
                self.assertEqual(blocked_1m.status, "FAIL", blocked_1m)
                self.assertEqual(ran_disabled, [])

            # When enabled, `opus[1m]` preserves `[1m]` after binding substitution.
            (hflow_home / "config.json").unlink()
            seen_1m: list[list[str]] = []
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                ok_1m = selftest._run_live_smoke(
                    {"claude": {"healthy": True, "installed": True}},
                    smoke_runner="claude",
                    smoke_model="claude-code:opus[1m]",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=lambda cmd, **_kw: seen_1m.append([str(x) for x in cmd]) or _proc(_cmd_nonce(cmd) + "\n"),
                    custom_run_cmd=True,
                    sandbox_mode="shadow",
                )
                self.assertEqual(ok_1m.status, "PASS", ok_1m)
                self.assertTrue(seen_1m)
                self.assertIn("proxy/opus-x[1m]", seen_1m[0])

            # 2) Native Claude slot live alias rebinding (GPT -> GLM) overrides stale cached family in resolve_slot & v1 telemetry.
            stale_gpt_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="openai", source="claude"),
                        ],
                    )
                }
            )
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "glm-5"}}),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                model_stack.save_catalog(stale_gpt_cat)
                res_glm = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertEqual(res_glm.model_family, "glm")
                v1_telem: dict[str, str] = {}
                v1_driver._interactive_runner_command(
                    "claude", "go", hflow_home, str(hflow_home), telemetry_out=v1_telem,
                )
                self.assertEqual(v1_telem.get("model_family"), "glm")
            (fake_home / ".claude" / "settings.json").write_text("{}", encoding="utf-8")

            # 3) Stale pin restoring canary stamps `policy="canary"` (NOT `"pin"`) in both v1 and v3 launch telemetry,
            #    so late failures after unpinning to `track_family` stay scoped to the canary model key.
            omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        models=[
                            model_stack.DiscoveredModel(cli="omp", model_id="gw/zai/glm-4.5", provider="gw", family="glm", source="omp"),
                            model_stack.DiscoveredModel(cli="omp", model_id="gw/zai/glm-4.6", provider="gw", family="glm", source="omp"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "pins": {"omp-glm": "gw/zai/glm-4.0"},
                    "slots": {
                        "omp-glm": {
                            "family": "glm",
                            "include_patterns": [],
                            "policy": "pin",
                            "previous_policy": "canary",
                            "canary_model": "gw/zai/glm-4.6",
                            "previous_stable": "gw/zai/glm-4.5",
                            "canary_ratio": 1.0,
                        }
                    },
                }
            }), encoding="utf-8")
            l_pol = Ledger(db_path=root / "stale-pin-pol.db")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home)}, clear=False):
                model_stack.save_catalog(omp_cat)
                v1_pol_telem: dict[str, str] = {}
                v1_driver._interactive_runner_command(
                    "omp-glm", "go", hflow_home, str(hflow_home),
                    telemetry_out=v1_pol_telem, ledger_db=l_pol.db_path,
                )
                self.assertEqual(v1_pol_telem.get("policy"), "canary")
                v3_pol_telem: dict[str, str] = {}
                rm_pol = resources.ResourceManager(l_pol)
                rm_pol.build_headless_cmd("omp-glm", "go", telemetry_out=v3_pol_telem)
                self.assertEqual(v3_pol_telem.get("policy"), "canary")
                # Switch config to unpinned `track_family`, then deliver late failure with captured `policy="canary"`.
                (hflow_home / "config.json").write_text(json.dumps({
                    "model_stack": {
                        "slots": {
                            "omp-glm": {"family": "glm", "include_patterns": [], "policy": "track_family"}
                        }
                    }
                }), encoding="utf-8")
                rm_pol.record_runtime_failure(
                    "omp-glm", "usage limit reached",
                    binary="omp", model_id=v3_pol_telem["model_id"], policy=v3_pol_telem["policy"],
                )
                self.assertIsNone(l_pol.get_runner_health("omp-glm"))
                self.assertIsNotNone(l_pol.get_runner_health("omp:gw/zai/glm-4.6"))

            # 4) Stale pin restoring `native` admits Claude when its resolved `effective_model` is listed in catalog.
            cl_native_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="claude-sonnet-4-6",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="claude-sonnet-4-6", family="claude", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "pins": {"claude": "claude-deleted-4-0"},
                    "slots": {"claude": {"policy": "pin", "previous_policy": "native"}},
                }
            }), encoding="utf-8")
            cl_help = "--print --dangerously-skip-permissions --permission-mode --tools --strict-mcp-config --model"
            l_nat = Ledger(db_path=root / "stale-pin-native.db")
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False),
                mock.patch.object(resources.shutil, "which", return_value="/bin/claude"),
                mock.patch.object(resources.subprocess, "run", return_value=subprocess.CompletedProcess(args=[], returncode=0, stdout=cl_help.encode(), stderr=b"")),
            ):
                model_stack.save_catalog(cl_native_cat)
                rm_nat = resources.ResourceManager(l_nat)
                self.assertEqual([p.id for p in rm_nat.healthy_runners(["claude"])], ["claude"])
            (hflow_home / "config.json").unlink()

            # 5) Unpinned AGY slot with `HFLOW_AGY_MODEL` missing from unconfirmed catalog remains admitted in `healthy_runners`.
            agy_cat = model_stack.CatalogSnapshot(
                clis={
                    "agy": model_stack.CliCatalogEntry(
                        binary="agy",
                        ok=True,
                        snapshot_unconfirmed=True,
                        models=[
                            model_stack.DiscoveredModel(cli="agy", model_id="gemini-2.5-pro", family="gemini", source="agy"),
                        ],
                    )
                }
            )
            agy_help = "--print --dangerously-skip-permissions --mode --sandbox --model"
            l_agy = Ledger(db_path=root / "agy-env-admit.db")
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "HFLOW_AGY_MODEL": "gemini-3-exp"}, clear=False),
                mock.patch.object(resources.shutil, "which", return_value="/bin/agy"),
                mock.patch.object(resources.subprocess, "run", return_value=subprocess.CompletedProcess(args=[], returncode=0, stdout=agy_help.encode(), stderr=b"")),
            ):
                model_stack.save_catalog(agy_cat)
                rm_agy = resources.ResourceManager(l_agy)
                admitted_agy = rm_agy.healthy_runners(["agy"])
                self.assertEqual([p.id for p in admitted_agy], ["agy"])
                self.assertEqual(admitted_agy[0].model_id, "gemini-3-exp")

            # 6) Shadow probe path guard refuses `HFLOW_HOME` located inside external `OMP_HOME` BEFORE calling `mkdir`.
            ext_omp = root / "ext-omp"
            ext_omp.mkdir()
            bad_hflow = ext_omp / "hflow-inside-omp"
            probe_res = shadow_sandbox.run_shadow_probe(
                "omp",
                ["omp", "--help"],
                hflow_home=bad_hflow,
                base_env={"OMP_HOME": str(ext_omp), "HFLOW_HOME": str(bad_hflow)},
                run_cmd=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("must not execute probe")),
            )
            self.assertFalse(probe_res.ok)
            self.assertEqual(probe_res.reason, "protected_host_cli_home")
            self.assertFalse(bad_hflow.exists())

    def test_audit_vrd_a951_four_regressions(self) -> None:
        from hflow import model_stack

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()

            # 1a) Claude shadow smoke blocks explicit `opus` when `disabled_models=["opus"]`, even if bound target is enabled.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/opus-x[1m]"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(
                json.dumps({"executors": {"claude": {"disabled_models": ["opus"]}}}),
                encoding="utf-8",
            )
            ran_blocked: list[list[str]] = []
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                res_dis = selftest._run_live_smoke(
                    {"claude": {"healthy": True, "installed": True}},
                    smoke_runner="claude",
                    smoke_model="opus",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=lambda cmd, **_kw: ran_blocked.append(list(cmd)) or _proc(_cmd_nonce(cmd) + "\n"),
                    custom_run_cmd=True,
                    sandbox_mode="shadow",
                )
                self.assertEqual(res_dis.status, "FAIL", res_dis)
                self.assertEqual(res_dis.failure_domain, "policy_blocked")
                self.assertEqual(ran_blocked, [])

            # 1b) Explicit `opus[200k]` overrides bound target's `[1m]` suffix to produce `proxy/opus-x[200k]`.
            (hflow_home / "config.json").unlink()
            seen_200k: list[list[str]] = []
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                res_200k = selftest._run_live_smoke(
                    {"claude": {"healthy": True, "installed": True}},
                    smoke_runner="claude",
                    smoke_model="opus[200k]",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=lambda cmd, **_kw: seen_200k.append([str(x) for x in cmd]) or _proc(_cmd_nonce(cmd) + "\n"),
                    custom_run_cmd=True,
                    sandbox_mode="shadow",
                )
                self.assertEqual(res_200k.status, "PASS", res_200k)
                self.assertTrue(seen_200k)
                self.assertIn("proxy/opus-x[200k]", seen_200k[0])
                self.assertNotIn("proxy/opus-x[1m]", seen_200k[0])

            # 2) Native Claude slot refuses native launch when `opus` is bound to disabled `glm-5`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "glm-5"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(
                json.dumps({"executors": {"claude": {"disabled_models": ["glm-5"]}}}),
                encoding="utf-8",
            )
            l_dis = Ledger(db_path=root / "claude-bound-disabled.db")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                model_stack.save_catalog(model_stack.CatalogSnapshot(clis={}))
                res_slot = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertNotEqual(res_slot.source, "native")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_dis.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_dis).build_headless_cmd("claude", "go")
            (fake_home / ".claude" / "settings.json").write_text("{}", encoding="utf-8")

            # 3) v3 Cursor `build_headless_cmd` uses probed `unified` dialect (ignoring legacy `HFLOW_CURSOR_MODELS_JSON`)
            #    when recording `telemetry_out["policy"]`, so stale-pin-restored canary stays `"canary"`.
            cursor_cat = model_stack.CatalogSnapshot(
                clis={
                    "cursor-agent": model_stack.CliCatalogEntry(
                        binary="cursor-agent",
                        ok=True,
                        unified=False,
                        models=[
                            model_stack.DiscoveredModel(
                                cli="cursor-agent", model_id="claude-sonnet-4-5", family="claude", subfamily="sonnet", source="cursor-agent",
                            ),
                            model_stack.DiscoveredModel(
                                cli="cursor-agent", model_id="claude-sonnet-4-6", family="claude", subfamily="sonnet", source="cursor-agent",
                            ),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "pins": {"cursor-sonnet": "claude-sonnet-4-0"},
                    "slots": {
                        "cursor-sonnet": {
                            "policy": "pin",
                            "previous_policy": "canary",
                            "canary_model": "claude-sonnet-4-6",
                            "previous_stable": "claude-sonnet-4-5",
                            "canary_ratio": 1.0,
                        }
                    },
                }
            }), encoding="utf-8")
            l_cur = Ledger(db_path=root / "cursor-unified-pol.db")
            with mock.patch.dict(
                os.environ,
                {
                    "HFLOW_HOME": str(hflow_home),
                    "HFLOW_CURSOR_MODELS_JSON": json.dumps({"cursor-sonnet": "claude-sonnet-4-5"}),
                },
                clear=False,
            ):
                model_stack.save_catalog(cursor_cat)
                rm_cur = resources.ResourceManager(l_cur, unified_cursor_override=True)
                cur_telem: dict[str, str] = {}
                cur_cmd = rm_cur.build_headless_cmd("cursor-sonnet", "go", telemetry_out=cur_telem)
                self.assertIn("claude-sonnet-4-6", cur_cmd)
                self.assertEqual(cur_telem.get("policy"), "canary")
                # Unpin to `track_family` and verify late failure scopes to model key, not whole slot.
                (hflow_home / "config.json").write_text(json.dumps({
                    "model_stack": {"slots": {"cursor-sonnet": {"policy": "track_family"}}}
                }), encoding="utf-8")
                rm_cur.record_runtime_failure(
                    "cursor-sonnet", "usage limit reached",
                    binary="cursor-agent", model_id=cur_telem["model_id"], policy=cur_telem["policy"],
                )
                self.assertIsNone(l_cur.get_runner_health("cursor-sonnet"))
                self.assertIsNotNone(l_cur.get_runner_health("cursor-agent:claude-sonnet-4-6"))
            (hflow_home / "config.json").unlink()

            # 4) Default L2 shadow selftest (`record_incidents=True`, `ledger=None`) refuses `HFLOW_HOME`
            #    inside external `OMP_HOME` BEFORE calling `Ledger()` / `mkdir`.
            ext_omp = root / "ext-omp-l2"
            ext_omp.mkdir()
            bad_hflow = ext_omp / "hflow-inside-omp"
            with mock.patch.dict(
                os.environ,
                {"OMP_HOME": str(ext_omp), "HFLOW_HOME": str(bad_hflow)},
                clear=False,
            ):
                rep_guard = selftest.run_selftest("l2", record_incidents=True, sandbox_mode="shadow")
                self.assertFalse(rep_guard.ok)
                self.assertTrue(
                    any(c.failure_domain == "protected_host_cli_home" and c.status == "FAIL" for c in rep_guard.checks),
                    rep_guard,
                )
                self.assertFalse(bad_hflow.exists())

    def test_audit_vrd_e7ad_four_regressions(self) -> None:
        from hflow import model_stack, shadow_sandbox

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()

            # 1) Claude v3 launch must NOT re-select `opus` from catalog when its bound target is disabled/excluded.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/claude-opus-4-6"}}),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                disc_models, disc_default = model_stack.discover_claude_config(include_history=False)
                disc_cat = model_stack.CatalogSnapshot(
                    clis={
                        "claude": model_stack.CliCatalogEntry(
                            binary="claude", ok=True, default_model=disc_default, models=disc_models,
                        )
                    }
                )
                model_stack.save_catalog(disc_cat)
                for cfg_payload in (
                    {"executors": {"claude": {"disabled_models": ["proxy/claude-opus-4-6"]}}},
                    {"model_stack": {"global_exclude_patterns": ["proxy/claude-opus-*"]}},
                ):
                    (hflow_home / "config.json").write_text(json.dumps(cfg_payload), encoding="utf-8")
                    res = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                    self.assertNotEqual(res.model_id.lower(), "opus")
                    self.assertNotEqual(res.source, "native")
                    l_v3 = Ledger(db_path=root / "claude-v3-dis.db")
                    rm_v3 = resources.ResourceManager(l_v3)
                    try:
                        cmd = rm_v3.build_headless_cmd("claude", "go")
                    except ValueError:
                        cmd = []
                    self.assertNotIn("opus", cmd)

            # 2) Claude native default `opus[200k]` bound to `proxy/opus-x[1m]` checks effective `proxy/opus-x[200k]`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus[200k]", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/opus-x[1m]"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(
                json.dumps({"executors": {"claude": {"disabled_models": ["proxy/opus-x[200k]"]}}}),
                encoding="utf-8",
            )
            l_ctx = Ledger(db_path=root / "claude-ctx-dis.db")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                model_stack.save_catalog(model_stack.CatalogSnapshot(clis={}))
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_ctx.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_ctx).build_headless_cmd("claude", "go")
            (fake_home / ".claude" / "settings.json").write_text("{}", encoding="utf-8")

            # 3) Unified Cursor `HFLOW_CURSOR_UNIFIED_MODELS_JSON` override on a `policy=canary` slot
            #    must record `policy="pin"` (NOT `"canary"`) and not treat slot as active canary.
            cursor_cat = model_stack.CatalogSnapshot(
                clis={
                    "cursor-agent": model_stack.CliCatalogEntry(
                        binary="cursor-agent",
                        ok=True,
                        unified=True,
                        models=[
                            model_stack.DiscoveredModel(
                                cli="cursor-agent", model_id="claude-sonnet-4-5", family="claude", subfamily="sonnet", source="cursor-agent",
                            ),
                            model_stack.DiscoveredModel(
                                cli="cursor-agent", model_id="claude-sonnet-4-6", family="claude", subfamily="sonnet", source="cursor-agent",
                            ),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "cursor-sonnet": {
                            "policy": "canary",
                            "canary_model": "claude-sonnet-4-6",
                            "previous_stable": "claude-sonnet-4-5",
                            "canary_ratio": 1.0,
                        }
                    }
                }
            }), encoding="utf-8")
            l_env_cur = Ledger(db_path=root / "cursor-env-ovr.db")
            with mock.patch.dict(
                os.environ,
                {
                    "HFLOW_HOME": str(hflow_home),
                    "HFLOW_CURSOR_UNIFIED_MODELS_JSON": json.dumps({"cursor-sonnet": "claude-sonnet-4-5"}),
                },
                clear=False,
            ):
                model_stack.save_catalog(cursor_cat)
                rm_env_cur = resources.ResourceManager(l_env_cur, unified_cursor_override=True)
                env_telem: dict[str, str] = {}
                env_cmd = rm_env_cur.build_headless_cmd("cursor-sonnet", "go", telemetry_out=env_telem)
                self.assertIn("claude-sonnet-4-5", env_cmd)
                self.assertEqual(env_telem.get("policy"), "pin")
                self.assertFalse(rm_env_cur._is_canary_slot("cursor-sonnet", rm_env_cur._stack(), rm_env_cur._stack().runner_executor("cursor-sonnet")))
            (hflow_home / "config.json").unlink()

            # 4) Case-insensitive volume path equivalence (e.g. macOS MixedCase vs lowercase) blocks Ledger() before mkdir.
            ext_mixed = root / "ExtOmpDir"
            ext_mixed.mkdir()
            alt_case_hflow = Path(str(ext_mixed).lower()) / "hflow-sub"
            with mock.patch.dict(
                os.environ,
                {"OMP_HOME": str(ext_mixed), "HFLOW_HOME": str(alt_case_hflow)},
                clear=False,
            ):
                if os.path.exists(str(ext_mixed).lower()):
                    self.assertTrue(shadow_sandbox.path_inside_protected_cli_home(alt_case_hflow))
                    rep_ci = selftest.run_selftest("l2", record_incidents=True, sandbox_mode="shadow")
                    self.assertFalse(rep_ci.ok)
                    self.assertTrue(
                        any(c.failure_domain == "protected_host_cli_home" for c in rep_ci.checks),
                        rep_ci,
                    )
                    self.assertFalse((ext_mixed / "hflow-sub").exists())

    def test_audit_vrd_d0ec_three_regressions(self) -> None:
        from hflow import model_stack

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()

            # 1) Slot-level `exclude_patterns` on Claude matches live alias bound target (both normal rank and relaxed fallback).
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/claude-opus-4-6"}}),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                disc_models, disc_default = model_stack.discover_claude_config(include_history=False)
                disc_cat = model_stack.CatalogSnapshot(
                    clis={
                        "claude": model_stack.CliCatalogEntry(
                            binary="claude", ok=True, default_model=disc_default, models=disc_models,
                        )
                    }
                )
                model_stack.save_catalog(disc_cat)
                (hflow_home / "config.json").write_text(json.dumps({
                    "model_stack": {"slots": {"claude": {"exclude_patterns": ["proxy/claude-opus-*"]}}}
                }), encoding="utf-8")
                res_excl = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertNotEqual(res_excl.model_id.lower(), "opus")
                self.assertNotEqual(res_excl.source, "native")
                l_ex = Ledger(db_path=root / "claude-slot-excl.db")
                v1_cmd = v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_ex.db_path)
                v3_cmd = resources.ResourceManager(l_ex).build_headless_cmd("claude", "go")
                self.assertNotIn("opus", v1_cmd)
                self.assertNotIn("opus", v3_cmd)

            # 2) Claude executor with empty `model_flag=""` must NOT emit a flag-less command when native default is disabled.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "glm-5"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": "", "disabled_models": ["glm-5"]}},
            }), encoding="utf-8")
            cl_sonnet_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="claude-sonnet-4-6", family="claude", source="claude"),
                        ],
                    )
                }
            )
            l_nf = Ledger(db_path=root / "claude-no-flag.db")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                model_stack.save_catalog(cl_sonnet_cat)
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_nf.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_nf).build_headless_cmd("claude", "go")

            # 3) Caller suffix override `opus[200k]` bound to `proxy/opus-x[1m]` is ALLOWED when only `[1m]` is disabled.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/opus-x[1m]"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"disabled_models": ["proxy/opus-x[1m]"]}},
            }), encoding="utf-8")
            l_ov = Ledger(db_path=root / "claude-suffix-allow.db")
            with mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "ANTHROPIC_MODEL": ""}, clear=False):
                v1_ok = v1_driver._interactive_runner_command("claude:opus[200k]", "go", hflow_home, str(hflow_home), ledger_db=l_ov.db_path)
                v3_ok = resources.ResourceManager(l_ov).build_headless_cmd("claude:opus[200k]", "go")
                self.assertIn("opus[200k]", v1_ok)
                self.assertIn("opus[200k]", v3_ok)
                # Direct `proxy/opus-x[200k]` is also allowed, while unsuffixed `opus` (which keeps `[1m]`) is still blocked.
                self.assertIn("proxy/opus-x[200k]", resources.ResourceManager(l_ov).build_headless_cmd("claude:proxy/opus-x[200k]", "go"))
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_ov).build_headless_cmd("claude:opus", "go")

    def test_audit_vrd_6ce1_four_regressions(self) -> None:
        from hflow import model_stack
        from hflow.contracts import FleetNode, RunnerHealth

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()

            # 1a) Native default excluded by slot `exclude_patterns` with NO alternative in catalog -> `unavailable` (both v1 & v3 fail closed).
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/claude-opus-4-6"}}),
                encoding="utf-8",
            )
            only_opus_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {"slots": {"claude": {"exclude_patterns": ["proxy/claude-opus-*"]}}},
            }), encoding="utf-8")
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }
            l_1a = Ledger(db_path=root / "vrd-6ce1-1a.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(only_opus_cat)
                res_1a = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertEqual(res_1a.source, "unavailable")
                self.assertEqual(res_1a.model_id, "")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_1a.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_1a).build_headless_cmd("claude", "go")

            # 1b) Slot `exclude_patterns` + alternative exists in catalog + `model_flag=""` -> refuses flag-less launch of excluded native default.
            with_sonnet_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                            model_stack.DiscoveredModel(cli="claude", model_id="claude-sonnet-4-6", family="claude", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": ""}},
                "model_stack": {"slots": {"claude": {"exclude_patterns": ["proxy/claude-opus-*"]}}},
            }), encoding="utf-8")
            l_1b = Ledger(db_path=root / "vrd-6ce1-1b.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(with_sonnet_cat)
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_1b.db_path)
                rm_1b = resources.ResourceManager(l_1b)
                with self.assertRaises(ValueError):
                    rm_1b.build_headless_cmd("claude", "go")
                probe_1b = rm_1b.probe_runner_health("claude", force=True)
                self.assertEqual(probe_1b.status, "blocked")
                self.assertEqual(probe_1b.failure_domain, "config")

            # Sanity: unmodified built-in `claude` slot with native `"default"` is NOT falsely rejected by DEFAULT_SLOT_RULES meta-excludes.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "default"}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_def = Ledger(db_path=root / "vrd-6ce1-default.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                res_def = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertEqual(res_def.source, "native")
                v1_def = v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_def.db_path)
                v3_def = resources.ResourceManager(l_def).build_headless_cmd("claude", "go")
                self.assertIn("claude", v1_def)
                self.assertEqual(v3_def[0], "claude")

            # 2) Remote SSH host with omitted `--model` (`model_flag=""`) + `disabled_models` -> fail closed in both `build_headless_cmd` and `usable_fleet_nodes`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet"}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": "", "disabled_models": ["glm-5"]}},
            }), encoding="utf-8")
            l_2 = Ledger(db_path=root / "vrd-6ce1-2.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(with_sonnet_cat)
                rm_2 = resources.ResourceManager(l_2)
                with self.assertRaises(ValueError):
                    rm_2.build_headless_cmd("claude", "go", host_ids=("gpu-1",))
                prof_2 = rm_2._profile("claude")
                self.assertIsNotNone(prof_2)
                remote_node = FleetNode(
                    id="gpu-1",
                    host_alias="gpu-1",
                    is_local=False,
                    online=True,
                    available_clis=("claude",),
                )
                self.assertEqual(rm_2.usable_fleet_nodes(prof_2, [remote_node]), [])

            # 3) Claude context-suffix backoff isolation: `[1m]` backoff must NOT block `[200k]`, while `[200k]` and unsuffixed DO block `[200k]`, and `[1m]` STILL blocks unsuffixed.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/opus-x[1m]"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            future_retry = time.time() + 300.0
            with mock.patch.dict(os.environ, clean_env, clear=False):
                # 3a: Backoff ONLY on `claude:proxy/opus-x[1m]` (written via `record_runtime_failure` preserving suffix).
                l_3a = Ledger(db_path=root / "vrd-6ce1-3a.db")
                rm_3a = resources.ResourceManager(l_3a)
                rec = rm_3a.record_runtime_failure(
                    "claude:proxy/opus-x[1m]",
                    "usage limit reached",
                    binary="claude",
                    model_id="proxy/opus-x[1m]",
                )
                self.assertEqual(rec.runner_id, "claude:proxy/opus-x[1m]")
                # `opus[200k]` and `proxy/opus-x[200k]` are ALLOWED in both v1 and v3!
                v1_200k = v1_driver._interactive_runner_command("claude:opus[200k]", "go", hflow_home, str(hflow_home), ledger_db=l_3a.db_path)
                v3_200k = rm_3a.build_headless_cmd("claude:opus[200k]", "go")
                self.assertIn("opus[200k]", v1_200k)
                self.assertIn("opus[200k]", v3_200k)
                self.assertIn("proxy/opus-x[200k]", rm_3a.build_headless_cmd("claude:proxy/opus-x[200k]", "go"))
                # Unsuffixed `proxy/opus-x` and `opus` (which keeps bound `[1m]`) remain BLOCKED!
                with self.assertRaises(ValueError):
                    rm_3a.build_headless_cmd("claude:proxy/opus-x", "go")
                with self.assertRaises(ValueError):
                    rm_3a.build_headless_cmd("claude:opus", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude:opus", "go", hflow_home, str(hflow_home), ledger_db=l_3a.db_path)

                # 3b: Backoff ONLY on `claude:proxy/opus-x[200k]` blocks `claude:opus[200k]` in BOTH v1 & v3.
                l_3b = Ledger(db_path=root / "vrd-6ce1-3b.db")
                l_3b.upsert_runner_health(
                    RunnerHealth("claude:proxy/opus-x[200k]", "local", "degraded", "rate_limit", "429", time.time(), future_retry)
                )
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude:opus[200k]", "go", hflow_home, str(hflow_home), ledger_db=l_3b.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_3b).build_headless_cmd("claude:opus[200k]", "go")

                # 3c: Backoff on unsuffixed `claude:proxy/opus-x` blocks `claude:opus[200k]` too.
                l_3c = Ledger(db_path=root / "vrd-6ce1-3c.db")
                l_3c.upsert_runner_health(
                    RunnerHealth("claude:proxy/opus-x", "local", "degraded", "rate_limit", "429", time.time(), future_retry)
                )
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude:opus[200k]", "go", hflow_home, str(hflow_home), ledger_db=l_3c.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_3c).build_headless_cmd("claude:opus[200k]", "go")

            # 4) Canary slot + `model_flag=""`: telemetry reports actual launched native default (`sonnet` bound to `glm-5`, NOT un-sent canary `opus`),
            #    so runtime failure backoff targets `claude:sonnet` and leaves `claude:opus` untouched.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "glm-5"}}),
                encoding="utf-8",
            )
            canary_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": ""}},
                "model_stack": {
                    "slots": {
                        "claude": {
                            "policy": "canary",
                            "canary_model": "opus",
                            "previous_stable": "sonnet",
                            "canary_ratio": 1.0,
                        }
                    }
                },
            }), encoding="utf-8")
            l_4 = Ledger(db_path=root / "vrd-6ce1-4.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(canary_cat)
                v1_telem: dict[str, Any] = {}
                v1_cmd4 = v1_driver._interactive_runner_command(
                    "claude", "go", hflow_home, str(hflow_home), telemetry_out=v1_telem, ledger_db=l_4.db_path,
                )
                self.assertNotIn("opus", v1_cmd4)
                self.assertEqual(v1_telem["model_id"], "sonnet")
                self.assertEqual(v1_telem["policy"], "canary")
                self.assertEqual(v1_telem["model_family"], "glm")

                rm_4 = resources.ResourceManager(l_4)
                v3_telem: dict[str, Any] = {}
                v3_cmd4 = rm_4.build_headless_cmd("claude", "go", telemetry_out=v3_telem)
                self.assertNotIn("opus", v3_cmd4)
                self.assertEqual(v3_telem["model_id"], "sonnet")
                self.assertEqual(v3_telem["policy"], "canary")
                self.assertEqual(v3_telem["model_family"], "glm")

                # Recording runtime failure from telemetry backs off `claude:sonnet` (NOT `claude:opus`) and blocks subsequent flag-less launches.
                fail_h = rm_4.record_runtime_failure(
                    "claude",
                    "usage limit reached",
                    binary=v3_telem["binary"],
                    model_id=v3_telem["model_id"],
                    policy=v3_telem["policy"],
                )
                self.assertEqual(fail_h.runner_id, "claude:sonnet")
                self.assertIsNone(l_4.get_runner_health("claude:opus", host_id="local"))
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_4.db_path)
                with self.assertRaises(ValueError):
                    rm_4.build_headless_cmd("claude", "go")
                self.assertFalse(rm_4.probe_runner_health("claude").is_usable())

    def test_audit_vrd_b557_six_regressions(self) -> None:
        from hflow import formations, model_stack
        from hflow.contracts import ExecutionSpec, FleetNode, RunnerHealth, RunnerProfile

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) Slot `exclude_patterns` excludes native default + confirmed catalog has ONLY that model
            #    + static `fallback_model` absent from confirmed catalog -> `unavailable` (both v1 & v3 reject).
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/claude-opus-4-6"}}),
                encoding="utf-8",
            )
            only_opus_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "claude": {
                            "exclude_patterns": ["proxy/claude-opus-*"],
                            "fallback_model": "claude-sonnet-4-6",
                        }
                    }
                },
            }), encoding="utf-8")
            l_1 = Ledger(db_path=root / "b557-1.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(only_opus_cat)
                res_1 = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertEqual(res_1.source, "unavailable")
                self.assertEqual(res_1.model_id, "")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_1.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_1).build_headless_cmd("claude", "go")

            # 2) Flag-less (`model_flag=""`) Codex launch must NOT bypass `disabled_models`, `global_exclude_patterns`, or `deny_providers`
            #    even when filtered `catalog()` clears `default_model` and another catalog model exists.
            codex_cat = model_stack.CatalogSnapshot(
                clis={
                    "codex": model_stack.CliCatalogEntry(
                        binary="codex",
                        ok=True,
                        default_model="gpt-5",
                        models=[
                            model_stack.DiscoveredModel(cli="codex", model_id="gpt-5", family="openai", provider="openai", source="codex"),
                            model_stack.DiscoveredModel(cli="codex", model_id="openrouter/gpt-5.1", family="openai", provider="openrouter", source="codex"),
                        ],
                    )
                }
            )
            for label, cfg_obj in (
                ("disabled_models", {"executors": {"codex": {"model_flag": "", "disabled_models": ["gpt-5"]}}}),
                ("global_exclude", {"executors": {"codex": {"model_flag": ""}}, "model_stack": {"global_exclude_patterns": ["gpt-5"]}}),
                ("deny_providers", {"executors": {"codex": {"model_flag": ""}}, "model_stack": {"slots": {"codex": {"deny_providers": ["openai"]}}}}),
            ):
                (hflow_home / "config.json").write_text(json.dumps(cfg_obj), encoding="utf-8")
                l_2 = Ledger(db_path=root / f"b557-2-{label}.db")
                with mock.patch.dict(os.environ, clean_env, clear=False):
                    model_stack.save_catalog(codex_cat)
                    with self.assertRaises(ValueError, msg=f"v1 failed to reject {label}"):
                        v1_driver._interactive_runner_command("codex", "go", hflow_home, str(hflow_home), ledger_db=l_2.db_path)
                    rm_2 = resources.ResourceManager(l_2)
                    with self.assertRaises(ValueError, msg=f"v3 failed to reject {label}"):
                        rm_2.build_headless_cmd("codex", "go")
                    probe_2 = rm_2.probe_runner_health("codex", force=True)
                    self.assertEqual(probe_2.status, "blocked", msg=f"probe failed to block {label}")

            # 3) Claude reverse suffix isolation: `opus` -> unsuffixed `proxy/opus-x`; backoff on `claude:opus[1m]`
            #    must NOT block `claude:proxy/opus-x[200k]` in either v1 or v3, while still blocking unsuffixed `proxy/opus-x`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/opus-x"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                l_3 = Ledger(db_path=root / "b557-3.db")
                rm_3 = resources.ResourceManager(l_3)
                rec_3 = rm_3.record_runtime_failure(
                    "claude:opus[1m]",
                    "usage limit reached",
                    binary="claude",
                    model_id="opus[1m]",
                )
                self.assertEqual(rec_3.runner_id, "claude:opus[1m]")
                v1_ok3 = v1_driver._interactive_runner_command("claude:proxy/opus-x[200k]", "go", hflow_home, str(hflow_home), ledger_db=l_3.db_path)
                v3_ok3 = rm_3.build_headless_cmd("claude:proxy/opus-x[200k]", "go")
                self.assertIn("proxy/opus-x[200k]", v1_ok3)
                self.assertIn("proxy/opus-x[200k]", v3_ok3)
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude:proxy/opus-x", "go", hflow_home, str(hflow_home), ledger_db=l_3.db_path)
                with self.assertRaises(ValueError):
                    rm_3.build_headless_cmd("claude:proxy/opus-x", "go")

                # Backoff on `claude:opus[200k]` DOES block `claude:proxy/opus-x[200k]`.
                l_3b = Ledger(db_path=root / "b557-3b.db")
                l_3b.upsert_runner_health(
                    RunnerHealth("claude:opus[200k]", "local", "degraded", "rate_limit", "429", time.time(), time.time() + 300.0)
                )
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude:proxy/opus-x[200k]", "go", hflow_home, str(hflow_home), ledger_db=l_3b.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_3b).build_headless_cmd("claude:proxy/opus-x[200k]", "go")

            # 4) Canary slot + `model_flag=""` with healthy native `sonnet` and backed-off un-sent canary `opus`:
            #    BOTH v1 and v3 must launch cleanly (not throw "All canary models ... in backoff").
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5"}}),
                encoding="utf-8",
            )
            canary_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", source="claude"),
                        ],
                    ),
                    "codex": model_stack.CliCatalogEntry(
                        binary="codex",
                        ok=True,
                        default_model="gpt-5.4",
                        models=[
                            model_stack.DiscoveredModel(cli="codex", model_id="gpt-5.4", family="openai", source="codex"),
                        ],
                    ),
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": ""}},
                "model_stack": {
                    "slots": {
                        "claude": {
                            "policy": "canary",
                            "canary_model": "opus",
                            "previous_stable": "sonnet",
                            "canary_ratio": 1.0,
                        }
                    }
                },
            }), encoding="utf-8")
            l_4 = Ledger(db_path=root / "b557-4.db")
            l_4.upsert_runner_health(
                RunnerHealth("claude:opus", "local", "degraded", "rate_limit", "429", time.time(), time.time() + 300.0)
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(canary_cat)
                v1_cmd4 = v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_4.db_path)
                rm_4 = resources.ResourceManager(l_4)
                v3_cmd4 = rm_4.build_headless_cmd("claude", "go")
                self.assertNotIn("opus", v1_cmd4)
                self.assertNotIn("opus", v3_cmd4)

                # 5) v3 heterogeneous routing sees actual native family (`openai` via `sonnet` -> `gpt-5`), NOT un-sent canary `claude`:
                #    must NOT pick `claude` as a heterogeneous auditor for OpenAI `codex`.
                claude_prof = rm_4._profile("claude")
                self.assertIsNotNone(claude_prof)
                self.assertEqual(claude_prof.model_id, "")
                self.assertEqual(claude_prof.model_family, "openai")
                now_ts = time.time()
                l_4.upsert_runner_health(RunnerHealth("claude", "local", "healthy", "", "", now_ts, 0.0))
                l_4.upsert_runner_health(RunnerHealth("codex", "local", "healthy", "", "", now_ts, 0.0))
                l_4.upsert_runner_health(RunnerHealth("grok", "local", "healthy", "", "", now_ts, 0.0))
                self.assertIsNone(
                    rm_4.select_heterogeneous_runner("codex", candidates=["claude"], strict_heterogeneous=True)
                )
                picked = rm_4.select_heterogeneous_runner("codex", candidates=["claude", "grok"], strict_heterogeneous=True)
                self.assertIsNotNone(picked)
                self.assertEqual(picked.id, "grok")

                # 6) v3 SSH remote task with `model_flag=""` on canary slot must NOT backfill un-sent `opus` into runner_telemetry.
                l_6 = Ledger(db_path=root / "b557-6.db")
                rm_6 = resources.ResourceManager(l_6)
                remote_telem: dict[str, Any] = {}
                remote_cmd = rm_6.build_headless_cmd("claude", "go", host_ids=("gpu-1",), telemetry_out=remote_telem)
                self.assertNotIn("opus", remote_cmd)
                self.assertEqual(remote_telem["model_id"], "")
                spec_6 = ExecutionSpec(
                    task_id="task-b557-6",
                    project="demo",
                    repo_path=str(root),
                    title="remote-canary",
                    description="test",
                    run_id="run-b557-6",
                )
                orch = formations.FormationOrchestrator(
                    spec=spec_6,
                    executor=mock.MagicMock(),
                    ledger=l_6,
                    resources=rm_6,
                    no_viz=True,
                )
                # Even if an external caller pre-seeded a stale profile carrying `opus`, remote telemetry stays empty.
                orch._profiles["claude"] = RunnerProfile(
                    id="claude", adapter="headless", binary="claude", model_id="opus", model_family="claude",
                )
                remote_node = FleetNode(
                    id="gpu-1", host_alias="gpu-1", is_local=False, online=True, available_clis=("claude",),
                )
                task_6 = formations.WorkerTask(
                    name="remote-work",
                    runner="claude",
                    work_dir=str(root),
                    node=remote_node,
                    run_id="run-b557-6",
                    task_id="task-b557-6",
                    attempt_id="att-b557-6",
                )
                attempt_6 = formations._Attempt(
                    task=task_6,
                    handle={"host": "gpu-1", "telemetry_meta": dict(remote_telem)},
                    started_at=time.monotonic() - 1.0,
                    error="usage limit reached",
                )
                req_model, _ = orch._record_attempt_telemetry(
                    attempt_6, ok=False, failure_domain="quota_exhausted",
                )
                self.assertEqual(req_model, "")
                rows_6 = l_6._all("SELECT runner_id, model_id, failure_domain FROM runner_telemetry", ())
                self.assertEqual(len(rows_6), 1)
                self.assertEqual(rows_6[0]["model_id"], "")
                self.assertEqual(rows_6[0]["failure_domain"], "quota_exhausted")
                summary_6 = l_6.summarize_runner_telemetry(group_by="model")
                self.assertFalse(
                    any("opus" in str(k).lower() for k in summary_6),
                    summary_6,
                )

    def test_audit_vrd_3a70_six_regressions(self) -> None:
        from hflow import formations, model_stack
        from hflow.contracts import ExecutionSpec, FleetNode, RunnerHealth, RunnerProfile

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) Normal `model_flag="--model"` native slot with cached `healthy` must NOT bypass slot `exclude_patterns`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_OPUS_MODEL": "proxy/claude-opus-4-6"}}),
                encoding="utf-8",
            )
            only_opus_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {"slots": {"claude": {"exclude_patterns": ["proxy/claude-opus-*"]}}},
            }), encoding="utf-8")
            l_1 = Ledger(db_path=root / "3a70-1.db")
            l_1.upsert_runner_health(RunnerHealth("claude", "local", "healthy", "", "", time.time(), 0.0))
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(only_opus_cat)
                rm_1 = resources.ResourceManager(l_1)
                h_1 = rm_1.probe_runner_health("claude", force=False)
                self.assertEqual(h_1.status, "blocked")
                self.assertEqual(h_1.failure_domain, "config")
                self.assertFalse(h_1.is_usable())

            # 2) Codex live `config.toml` (`gpt-5.1`) overrides stale catalog `default_model` (`gpt-5`) when `model_flag=""`.
            (fake_home / ".codex" / "config.toml").write_text('model = "gpt-5.1"\n', encoding="utf-8")
            stale_codex_cat = model_stack.CatalogSnapshot(
                clis={
                    "codex": model_stack.CliCatalogEntry(
                        binary="codex",
                        ok=True,
                        default_model="gpt-5",
                        models=[
                            model_stack.DiscoveredModel(cli="codex", model_id="gpt-5", family="openai", source="codex"),
                            model_stack.DiscoveredModel(cli="codex", model_id="gpt-5.1", family="openai", source="codex"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"codex": {"model_flag": "", "disabled_models": ["gpt-5.1"]}},
            }), encoding="utf-8")
            l_2 = Ledger(db_path=root / "3a70-2.db")
            l_2.upsert_runner_health(RunnerHealth("codex", "local", "healthy", "", "", time.time(), 0.0))
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(stale_codex_cat)
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("codex", "go", hflow_home, str(hflow_home), ledger_db=l_2.db_path)
                rm_2 = resources.ResourceManager(l_2)
                with self.assertRaises(ValueError):
                    rm_2.build_headless_cmd("codex", "go")
                h_2 = rm_2.probe_runner_health("codex", force=False)
                self.assertEqual(h_2.status, "blocked")
                self.assertEqual(h_2.failure_domain, "config")

            # 3) Claude live alias `sonnet -> blocked/claude-sonnet-4-6` with `deny_providers=["blocked"]`:
            #    must NOT re-select `sonnet` through catalog ranking even when catalog row has empty `provider=""`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "blocked/claude-sonnet-4-6"}}),
                encoding="utf-8",
            )
            stale_sonnet_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", provider="", source="alias"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {"slots": {"claude": {"deny_providers": ["blocked"]}}},
            }), encoding="utf-8")
            l_3 = Ledger(db_path=root / "3a70-3.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                disc_models, _ = model_stack.discover_claude_config(include_history=False)
                sonnet_disc = next(m for m in disc_models if m.model_id == "sonnet")
                self.assertEqual(sonnet_disc.provider, "blocked")
                model_stack.save_catalog(stale_sonnet_cat)
                res_3 = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertEqual(res_3.source, "unavailable")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_3.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_3).build_headless_cmd("claude", "go")

            # 4) v3 admits provider-allowed flag-less canary (`allow_providers=["edge"]`, native `sonnet -> edge/claude-sonnet-4-6`,
            #    un-sent canary `opus` backed off) matching v1.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({
                    "model": "sonnet",
                    "env": {
                        "ANTHROPIC_DEFAULT_SONNET_MODEL": "edge/claude-sonnet-4-6",
                        "ANTHROPIC_DEFAULT_OPUS_MODEL": "edge/claude-opus-4-6",
                    },
                }),
                encoding="utf-8",
            )
            edge_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", provider="edge", source="claude"),
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", provider="edge", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": ""}},
                "model_stack": {
                    "slots": {
                        "claude": {
                            "allow_providers": ["edge"],
                            "policy": "canary",
                            "canary_model": "opus",
                            "previous_stable": "sonnet",
                            "canary_ratio": 1.0,
                        }
                    }
                },
            }), encoding="utf-8")
            l_4 = Ledger(db_path=root / "3a70-4.db")
            l_4.upsert_runner_health(
                RunnerHealth("claude:opus", "local", "degraded", "rate_limit", "429", time.time(), time.time() + 300.0)
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(edge_cat)
                v1_cmd4 = v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_4.db_path)
                rm_4 = resources.ResourceManager(l_4)
                v3_cmd4 = rm_4.build_headless_cmd("claude", "go")
                self.assertNotIn("opus", v1_cmd4)
                self.assertNotIn("opus", v3_cmd4)
                with mock.patch("hflow.resources.shutil.which", return_value="/mock/claude"), mock.patch(
                    "hflow.resources.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 0, b"--print --dangerously-skip-permissions --permission-mode --tools --strict-mcp-config"),
                ):
                    h_4 = rm_4.probe_runner_health("claude", force=True)
                self.assertEqual(h_4.status, "healthy", h_4.reason)

            # 5) Normal `model_flag="--model"` unmodified native `claude` with live `sonnet -> gpt-5` exposes `model_family="openai"`
            #    so `select_heterogeneous_runner("codex", ...)` refuses to pair same-family `openai` with `openai`.
            (fake_home / ".codex" / "config.toml").write_text('model = "gpt-5.4"\n', encoding="utf-8")
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_5 = Ledger(db_path=root / "3a70-5.db")
            now_ts = time.time()
            l_5.upsert_runner_health(RunnerHealth("claude", "local", "healthy", "", "", now_ts, 0.0))
            l_5.upsert_runner_health(RunnerHealth("codex", "local", "healthy", "", "", now_ts, 0.0))
            l_5.upsert_runner_health(RunnerHealth("grok", "local", "healthy", "", "", now_ts, 0.0))
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_5 = resources.ResourceManager(l_5)
                prof_5 = rm_5._profile("claude")
                self.assertIsNotNone(prof_5)
                self.assertEqual(prof_5.model_id, "")
                self.assertEqual(prof_5.model_family, "openai")
                self.assertIsNone(
                    rm_5.select_heterogeneous_runner("codex", candidates=["claude"], strict_heterogeneous=True)
                )
                picked_5 = rm_5.select_heterogeneous_runner("codex", candidates=["claude", "grok"], strict_heterogeneous=True)
                self.assertIsNotNone(picked_5)
                self.assertEqual(picked_5.id, "grok")

            # 6) Remote pre-launch failure (`handle=None`, no telemetry_meta) on a normal `model_flag="--model"` canary slot
            #    must NOT attribute unlaunched baseline/worktree failure to `claude:opus`.
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "claude": {
                            "policy": "canary",
                            "canary_model": "opus",
                            "previous_stable": "sonnet",
                            "canary_ratio": 1.0,
                        }
                    }
                },
            }), encoding="utf-8")
            l_6 = Ledger(db_path=root / "3a70-6.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(edge_cat)
                rm_6 = resources.ResourceManager(l_6)
                spec_6 = ExecutionSpec(
                    task_id="task-3a70-6",
                    project="demo",
                    repo_path=str(root),
                    title="remote-prelaunch-fail",
                    description="test",
                    run_id="run-3a70-6",
                )
                orch_6 = formations.FormationOrchestrator(
                    spec=spec_6,
                    executor=mock.MagicMock(),
                    ledger=l_6,
                    resources=rm_6,
                    no_viz=True,
                )
                orch_6._profiles["claude"] = RunnerProfile(
                    id="claude", adapter="headless", binary="claude", model_id="opus", model_family="claude",
                )
                remote_node_6 = FleetNode(
                    id="gpu-1", host_alias="gpu-1", is_local=False, online=True, available_clis=("claude",),
                )
                task_6 = formations.WorkerTask(
                    name="remote-work",
                    runner="claude",
                    work_dir=str(root),
                    node=remote_node_6,
                    run_id="run-3a70-6",
                    task_id="task-3a70-6",
                    attempt_id="att-3a70-6",
                )
                attempt_6 = formations._Attempt(
                    task=task_6,
                    handle=None,
                    started_at=time.monotonic() - 1.0,
                    error="Push remote baseline failed: connection refused",
                )
                req_model_6, _ = orch_6._record_attempt_telemetry(attempt_6, ok=False)
                self.assertEqual(req_model_6, "")
                rows_6 = l_6._all("SELECT runner_id, model_id FROM runner_telemetry", ())
                self.assertEqual(len(rows_6), 1)
                self.assertEqual(rows_6[0]["model_id"], "")
                summary_6 = l_6.summarize_runner_telemetry(group_by="model")
                self.assertFalse(any("opus" in str(k).lower() for k in summary_6), summary_6)

    def test_audit_vrd_0b2f_six_regressions(self) -> None:
        from hflow import model_stack
        from hflow.contracts import RunnerHealth

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) Existing pin to `sonnet` must NOT bypass slot `exclude_patterns` matching live `blocked/claude-sonnet-4-6`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "blocked/claude-sonnet-4-6"}}),
                encoding="utf-8",
            )
            only_sonnet_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", provider="", source="alias"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "pins": {"claude": "sonnet"},
                    "slots": {"claude": {"exclude_patterns": ["blocked/*"]}},
                },
            }), encoding="utf-8")
            l_1 = Ledger(db_path=root / "0b2f-1.db")
            l_1.upsert_runner_health(RunnerHealth("claude", "local", "healthy", "", "", time.time(), 0.0))
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(only_sonnet_cat)
                res_1 = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertEqual(res_1.source, "unavailable")
                rm_1 = resources.ResourceManager(l_1)
                self.assertEqual(rm_1.probe_runner_health("claude", force=False).status, "blocked")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_1.db_path)
                with self.assertRaises(ValueError):
                    rm_1.build_headless_cmd("claude", "go")

            # 2) Static `fallback_model="sonnet"` must NOT re-select alias bound to denied provider `blocked` even with stale empty catalog provider.
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {"claude": {"deny_providers": ["blocked"], "fallback_model": "sonnet"}},
                },
            }), encoding="utf-8")
            l_2 = Ledger(db_path=root / "0b2f-2.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(only_sonnet_cat)
                res_2 = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertEqual(res_2.source, "unavailable")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_2.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_2).build_headless_cmd("claude", "go")

            # 3) Catalog-less Claude canary backoff must NOT fall back to `sonnet` bound to denied provider `blocked`.
            cat_file = hflow_home / "model-catalog.json"
            if cat_file.exists():
                cat_file.unlink()
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({
                    "model": "opus",
                    "env": {
                        "ANTHROPIC_DEFAULT_OPUS_MODEL": "edge/claude-opus-4-6",
                        "ANTHROPIC_DEFAULT_SONNET_MODEL": "blocked/claude-sonnet-4-6",
                    },
                }),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "claude": {
                            "deny_providers": ["blocked"],
                            "policy": "canary",
                            "canary_model": "opus",
                            "previous_stable": "sonnet",
                            "fallback_model": "opus",
                            "canary_ratio": 1.0,
                        }
                    }
                },
            }), encoding="utf-8")
            l_3 = Ledger(db_path=root / "0b2f-3.db")
            l_3.upsert_runner_health(
                RunnerHealth("claude:opus", "local", "degraded", "rate_limit", "429", time.time(), time.time() + 300.0)
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_3.db_path)
                with self.assertRaises(ValueError):
                    resources.ResourceManager(l_3).build_headless_cmd("claude", "go")

            # 4) Flag-less Claude (`model_flag=""`) with legal native `sonnet -> edge/...` must NOT be rejected by stale catalog containing only `opus -> blocked`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({
                    "model": "sonnet",
                    "env": {
                        "ANTHROPIC_DEFAULT_SONNET_MODEL": "edge/claude-sonnet-4-6",
                        "ANTHROPIC_DEFAULT_OPUS_MODEL": "blocked/claude-opus-4-6",
                    },
                }),
                encoding="utf-8",
            )
            stale_blocked_opus_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", provider="blocked", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": ""}},
                "model_stack": {
                    "slots": {
                        "claude": {
                            "allow_providers": ["edge"],
                            "policy": "canary",
                            "canary_model": "opus",
                            "previous_stable": "sonnet",
                            "canary_ratio": 1.0,
                        }
                    }
                },
            }), encoding="utf-8")
            l_4 = Ledger(db_path=root / "0b2f-4.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(stale_blocked_opus_cat)
                v1_cmd4 = v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_4.db_path)
                rm_4 = resources.ResourceManager(l_4)
                v3_cmd4 = rm_4.build_headless_cmd("claude", "go")
                self.assertNotIn("opus", v1_cmd4)
                self.assertNotIn("opus", v3_cmd4)
                with mock.patch("hflow.resources.shutil.which", return_value="/mock/claude"), mock.patch(
                    "hflow.resources.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 0, b"--print --dangerously-skip-permissions --permission-mode --tools --strict-mcp-config"),
                ):
                    h_4 = rm_4.probe_runner_health("claude", force=True)
                self.assertEqual(h_4.status, "healthy", h_4.reason)

            # 5) Stale Codex catalog emptied by `disabled_models=["gpt-5"]` must NOT block legal live `config.toml` (`gpt-5.1`).
            (fake_home / ".codex" / "config.toml").write_text('model = "gpt-5.1"\n', encoding="utf-8")
            stale_gpt5_cat = model_stack.CatalogSnapshot(
                clis={
                    "codex": model_stack.CliCatalogEntry(
                        binary="codex",
                        ok=True,
                        default_model="gpt-5",
                        models=[
                            model_stack.DiscoveredModel(cli="codex", model_id="gpt-5", family="openai", source="codex"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"codex": {"disabled_models": ["gpt-5"]}},
            }), encoding="utf-8")
            l_5 = Ledger(db_path=root / "0b2f-5.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(stale_gpt5_cat)
                v1_cmd5 = v1_driver._interactive_runner_command("codex", "go", hflow_home, str(hflow_home), ledger_db=l_5.db_path)
                rm_5 = resources.ResourceManager(l_5)
                v3_cmd5 = rm_5.build_headless_cmd("codex", "go")
                self.assertIn("codex", v1_cmd5)
                self.assertEqual(v3_cmd5[0], "codex")
                with mock.patch("hflow.resources.shutil.which", return_value="/mock/codex"), mock.patch(
                    "hflow.resources.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 0, b"--sandbox --json --model"),
                ):
                    h_5 = rm_5.probe_runner_health("codex", force=True)
                self.assertEqual(h_5.status, "healthy", h_5.reason)

            # 6) Pinned Claude (`pins.claude = "sonnet"`) whose live binding switched to `gpt-5` reports `openai` family
            #    so strict heterogeneous routing refuses to pair it with OpenAI `codex`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {"pins": {"claude": "sonnet"}},
            }), encoding="utf-8")
            l_6 = Ledger(db_path=root / "0b2f-6.db")
            now_ts = time.time()
            l_6.upsert_runner_health(RunnerHealth("claude", "local", "healthy", "", "", now_ts, 0.0))
            l_6.upsert_runner_health(RunnerHealth("codex", "local", "healthy", "", "", now_ts, 0.0))
            l_6.upsert_runner_health(RunnerHealth("grok", "local", "healthy", "", "", now_ts, 0.0))
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(only_sonnet_cat)
                res_6 = model_stack.ModelStack().resolve_slot("claude", refresh=False)
                self.assertEqual(res_6.source, "pin")
                self.assertEqual(res_6.model_family, "openai")
                rm_6 = resources.ResourceManager(l_6)
                prof_6 = rm_6._profile("claude")
                self.assertIsNotNone(prof_6)
                self.assertEqual(prof_6.model_family, "openai")
                self.assertIsNone(
                    rm_6.select_heterogeneous_runner("codex", candidates=["claude"], strict_heterogeneous=True)
                )
                picked_6 = rm_6.select_heterogeneous_runner("codex", candidates=["claude", "grok"], strict_heterogeneous=True)
                self.assertIsNotNone(picked_6)
                self.assertEqual(picked_6.id, "grok")

    def test_audit_vrd_3d65_four_regressions(self) -> None:
        import argparse
        from hflow import cli as hflow_cli, model_stack
        from hflow.contracts import ExecutionSpec, RunnerHealth, WorkerIdentity

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1a) Claude catalog default `sonnet` has stale provider `edge`, live `settings.json` ONLY binds `sonnet -> blocked/claude-sonnet-4-6`
            #     (no top-level `model` key): flag-less launch with `deny_providers=["blocked"]` must reject in v1, v3, and probe.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "blocked/claude-sonnet-4-6"}}),
                encoding="utf-8",
            )
            stale_edge_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", provider="edge", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": ""}},
                "model_stack": {"slots": {"claude": {"deny_providers": ["blocked"]}}},
            }), encoding="utf-8")
            l_1a = Ledger(db_path=root / "3d65-1a.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(stale_edge_cat)
                self.assertEqual(model_stack.ModelStack().raw_native_default("claude"), ("sonnet", "blocked"))
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_1a.db_path)
                rm_1a = resources.ResourceManager(l_1a)
                with self.assertRaises(ValueError):
                    rm_1a.build_headless_cmd("claude", "go")
                self.assertEqual(rm_1a.probe_runner_health("claude", force=True).status, "blocked")

            # 1b) Reverse: catalog has stale `provider="blocked"`, live `settings.json` re-binds `sonnet` to unprefixed legal `claude-sonnet-4-6`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "claude-sonnet-4-6"}}),
                encoding="utf-8",
            )
            stale_blocked_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="sonnet",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", provider="blocked", source="claude"),
                        ],
                    )
                }
            )
            l_1b = Ledger(db_path=root / "3d65-1b.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(stale_blocked_cat)
                self.assertEqual(model_stack.ModelStack().raw_native_default("claude"), ("sonnet", ""))
                v1_ok = v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), ledger_db=l_1b.db_path)
                rm_1b = resources.ResourceManager(l_1b)
                v3_ok = rm_1b.build_headless_cmd("claude", "go")
                self.assertIn("claude", v1_ok)
                self.assertEqual(v3_ok[0], "claude")
                with mock.patch("hflow.resources.shutil.which", return_value="/mock/claude"), mock.patch(
                    "hflow.resources.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 0, b"--print --dangerously-skip-permissions --permission-mode --tools --strict-mcp-config"),
                ):
                    self.assertEqual(rm_1b.probe_runner_health("claude", force=True).status, "healthy")

            # 2) Flag-less Grok (`model_flag=""`) with legal native default `grok-4.7@500k` must succeed in v3 & probe.
            grok_cat = model_stack.CatalogSnapshot(
                clis={
                    "grok": model_stack.CliCatalogEntry(
                        binary="grok",
                        ok=True,
                        default_model="grok-4.7@500k",
                        models=[
                            model_stack.DiscoveredModel(cli="grok", model_id="grok-4.7@500k", family="grok", source="grok"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"grok": {"model_flag": ""}},
            }), encoding="utf-8")
            l_2 = Ledger(db_path=root / "3d65-2.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(grok_cat)
                rm_2 = resources.ResourceManager(l_2)
                prof_2 = rm_2._profile("grok")
                self.assertIsNotNone(prof_2)
                self.assertEqual(prof_2.model_id, "")
                self.assertEqual(prof_2.model_family, "grok")
                cmd_2 = rm_2.build_headless_cmd("grok", "go")
                self.assertEqual(cmd_2[0], "grok")
                self.assertNotIn("--model", cmd_2)
                with mock.patch("hflow.resources.shutil.which", return_value="/mock/grok"), mock.patch(
                    "hflow.resources.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 0, b"--single --always-approve --permission-mode --sandbox --no-plan --reasoning-effort"),
                ):
                    self.assertEqual(rm_2.probe_runner_health("grok", force=True).status, "healthy")

            # 3) Flag-less Claude (`model_flag=""`) with legal native `sonnet -> edge/...`, stale catalog listing only `opus`,
            #    and an unused non-strict pin `haiku`: probe must NOT degrade on unused pin `haiku`, and `healthy_runners` admits `claude`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "edge/claude-sonnet-4-6"}}),
                encoding="utf-8",
            )
            only_opus_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", provider="edge", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"claude": {"model_flag": ""}},
                "model_stack": {
                    "pins": {"claude": "haiku"},
                    "slots": {"claude": {"allow_providers": ["edge"]}},
                },
            }), encoding="utf-8")
            l_3 = Ledger(db_path=root / "3d65-3.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(only_opus_cat)
                rm_3 = resources.ResourceManager(l_3)
                with mock.patch("hflow.resources.shutil.which", return_value="/mock/claude"), mock.patch(
                    "hflow.resources.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 0, b"--print --dangerously-skip-permissions --permission-mode --tools --strict-mcp-config"),
                ):
                    h_3 = rm_3.probe_runner_health("claude", force=True)
                    self.assertEqual(h_3.status, "healthy", h_3.reason)
                    admitted = [p.id for p in rm_3.healthy_runners(["claude"])]
                    self.assertEqual(admitted, ["claude"])

            # 4) Worker `verdict submit` records live resolved family (`openai`) for bare slot `claude` pinned to `sonnet -> gpt-5`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {"pins": {"claude": "sonnet"}},
            }), encoding="utf-8")
            l_4 = Ledger(db_path=root / "3d65-4.db")
            spec_4 = ExecutionSpec(
                task_id="task-3d65-4",
                project="demo",
                repo_path=str(root),
                title="verdict-family",
                description="test",
                run_id="run-3d65-4",
            )
            l_4.create_run(spec_4)
            l_4.register_attempt("run-3d65-4", "task-3d65-4", "att-3d65-4", runner="claude", role="worker", work_dir=str(root))
            vfile = root / "verdict.json"
            vfile.write_text(json.dumps({
                "subject_sha": "deadbeef",
                "passed": True,
                "verify_passed": True,
                "summary": "ok",
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(stale_edge_cat)
                run_row = l_4.get_run("run-3d65-4")
                ident = WorkerIdentity(True, "run-3d65-4", "task-3d65-4", "att-3d65-4", "claude", "worker")
                verdict = hflow_cli._submit_verdict(argparse.Namespace(file=str(vfile)), run_row, ident, l_4)
                self.assertEqual(verdict.auditor_runner, "claude")
                self.assertEqual(verdict.model_family, "openai")

    def test_audit_vrd_5fbb_three_regressions(self) -> None:
        import argparse
        from hflow import cli as hflow_cli, formations, model_stack
        from hflow.contracts import AuditVerdict, ExecutionSpec, RunnerHealth, VerifyResult, WorkerIdentity

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1a) Canary backoff fallback family (`opus` backed off -> `sonnet -> gpt-5` = `openai`) persists through `verdict submit`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "opus", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5"}}),
                encoding="utf-8",
            )
            canary_cat = model_stack.CatalogSnapshot(
                clis={
                    "claude": model_stack.CliCatalogEntry(
                        binary="claude",
                        ok=True,
                        default_model="opus",
                        models=[
                            model_stack.DiscoveredModel(cli="claude", model_id="opus", family="claude", source="claude"),
                            model_stack.DiscoveredModel(cli="claude", model_id="sonnet", family="claude", source="claude"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "claude": {
                            "family": "any",
                            "policy": "canary",
                            "canary_model": "opus",
                            "previous_stable": "sonnet",
                            "canary_ratio": 1.0,
                        }
                    }
                },
            }), encoding="utf-8")
            l_1 = Ledger(db_path=root / "5fbb-1.db")
            spec_1 = ExecutionSpec(
                task_id="task-5fbb-1", project="demo", repo_path=str(root),
                title="canary-verdict", description="test", run_id="run-5fbb-1",
            )
            l_1.create_run(spec_1)
            l_1.register_attempt("run-5fbb-1", "task-5fbb-1", "att-5fbb-1", runner="claude", role="worker", work_dir=str(root))
            l_1.upsert_runner_health(
                RunnerHealth("claude:opus", "local", "degraded", "rate_limit", "429", time.time(), time.time() + 300.0)
            )
            vfile_1 = root / "verdict-1.json"
            vfile_1.write_text(json.dumps({
                "subject_sha": "deadbeef", "passed": True, "verify_passed": True, "summary": "ok",
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(canary_cat)
                rm_1 = resources.ResourceManager(l_1)
                launch_telem_1: dict[str, Any] = {}
                rm_1.build_headless_cmd("claude", "go", telemetry_out=launch_telem_1)
                self.assertEqual(launch_telem_1["model_id"], "sonnet")
                self.assertEqual(launch_telem_1["model_family"], "openai")
                ident_1 = WorkerIdentity(True, "run-5fbb-1", "task-5fbb-1", "att-5fbb-1", "claude", "worker")
                verdict_1 = hflow_cli._submit_verdict(
                    argparse.Namespace(file=str(vfile_1)), l_1.get_run("run-5fbb-1"), ident_1, l_1,
                )
                self.assertEqual(verdict_1.model_family, "openai")

                # 1b) Reverse: Formation `_submit_audit` must preserve executor's `openai` family and reject non-heterogeneous pass when `openai` is excluded.
                from hflow.comms import EventComms
                from hflow.memory import SharedMemory
                comms_1 = EventComms(l_1)
                orch_1 = formations.FormationOrchestrator(
                    spec=spec_1, executor=mock.MagicMock(), ledger=l_1,
                    comms=comms_1, memory=SharedMemory(l_1, comms_1), resources=rm_1, no_viz=True,
                )
                orch_1.run_id = "run-5fbb-1"
                audit_attempt = formations._Attempt(
                    task=formations.WorkerTask(
                        name="audit-claude", runner="claude", work_dir=str(root),
                        run_id="run-5fbb-1", task_id="task-5fbb-1", attempt_id="att-audit-1", role="auditor",
                    ),
                    sha="deadbeef",
                )
                raw_auditor_verdict = AuditVerdict(
                    passed=True, summary="looks good", decision="pass",
                    auditor_runner="claude", model_family="openai", verify_passed=True, subject_sha="deadbeef",
                )
                verify_ok = VerifyResult(check_id="default", command="true", subject_sha="deadbeef", status="pass")
                submitted_v, _ = orch_1._submit_audit(
                    audit_attempt, verify_ok, raw_auditor_verdict, "independent_audit", exclude_families={"openai"},
                )
                self.assertEqual(submitted_v.model_family, "openai")
                self.assertFalse(submitted_v.passed)
                self.assertEqual(submitted_v.decision, "inconclusive")

            # 2) Regular native Claude (`model_flag="--model"`) with live unknown proxy `sonnet -> proxy/internal-prod`
            #    must keep `model_family="unknown"` across profile, launch telemetry (v1 & v3), `verdict submit`, and `_different_runner`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "proxy/internal-prod"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_2 = Ledger(db_path=root / "5fbb-2.db")
            spec_2 = ExecutionSpec(
                task_id="task-5fbb-2", project="demo", repo_path=str(root),
                title="unknown-proxy", description="test", run_id="run-5fbb-2",
            )
            l_2.create_run(spec_2)
            l_2.register_attempt("run-5fbb-2", "task-5fbb-2", "att-5fbb-2", runner="claude", role="worker", work_dir=str(root))
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_2 = resources.ResourceManager(l_2)
                self.assertEqual(rm_2._profile("claude").model_family, "unknown")
                v1_t2: dict[str, Any] = {}
                v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), telemetry_out=v1_t2, ledger_db=l_2.db_path)
                self.assertEqual(v1_t2["model_family"], "unknown")
                v3_t2: dict[str, Any] = {}
                rm_2.build_headless_cmd("claude", "go", telemetry_out=v3_t2)
                self.assertEqual(v3_t2["model_family"], "unknown")
                ident_2 = WorkerIdentity(True, "run-5fbb-2", "task-5fbb-2", "att-5fbb-2", "claude", "worker")
                verdict_2 = hflow_cli._submit_verdict(
                    argparse.Namespace(file=str(vfile_1)), l_2.get_run("run-5fbb-2"), ident_2, l_2,
                )
                self.assertEqual(verdict_2.model_family, "unknown")
                orch_2 = formations.FormationOrchestrator(
                    spec=spec_2, executor=mock.MagicMock(), ledger=l_2, resources=rm_2, no_viz=True,
                )
                self.assertEqual(orch_2._different_runner("claude", ["codex", "grok"], family=verdict_2.model_family), "")

            # 3) Flag-less Grok (`model_flag=""`) with empty/undiscovered catalog must fail closed in v1, v3, and forced probe.
            cat_path = hflow_home / "models_catalog.json"
            if cat_path.exists():
                cat_path.unlink()
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"grok": {"model_flag": ""}},
            }), encoding="utf-8")
            l_3 = Ledger(db_path=root / "5fbb-3.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("grok", "go", hflow_home, str(hflow_home), ledger_db=l_3.db_path)
                rm_3 = resources.ResourceManager(l_3)
                self.assertIsNone(rm_3._profile("grok"))
                with self.assertRaises(ValueError):
                    rm_3.build_headless_cmd("grok", "go")
                with mock.patch("hflow.resources.shutil.which", return_value="/mock/grok"), mock.patch(
                    "hflow.resources.subprocess.run",
                    return_value=subprocess.CompletedProcess([], 0, b"--single --always-approve --permission-mode --sandbox --no-plan --reasoning-effort"),
                ):
                    h_3 = rm_3.probe_runner_health("grok", force=True)
                self.assertEqual(h_3.status, "blocked")
                self.assertEqual(h_3.failure_domain, "config")

    def test_audit_vrd_b3e3_six_regressions(self) -> None:
        import argparse
        from hflow import cli as hflow_cli, formations, model_stack
        from hflow.comms import EventComms
        from hflow.contracts import (
            AuditVerdict, EventEnvelope, ExecutionSpec, FleetNode, RunnerProfile, VerifyResult, WorkerIdentity,
        )
        from hflow.memory import SharedMemory

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) Race / QA use actual launched `attempt.telemetry_meta["model_family"]` (`openai`), not cached profile (`claude`),
            #    so Codex (`openai`) is excluded and `_run_audit` rejects same-family `openai` auditor passes.
            l_1 = Ledger(db_path=root / "b3e3-1.db")
            spec_1 = ExecutionSpec(
                task_id="task-b3e3-1", project="demo", repo_path=str(root),
                title="actual-family-qa-race", description="test", run_id="run-b3e3-1",
            )
            l_1.create_run(spec_1)
            comms_1 = EventComms(l_1)
            orch_1 = formations.FormationOrchestrator(
                spec=spec_1, executor=mock.MagicMock(), ledger=l_1,
                comms=comms_1, memory=SharedMemory(l_1, comms_1), resources=resources.ResourceManager(l_1), no_viz=True,
            )
            orch_1.run_id = "run-b3e3-1"
            orch_1._profiles["claude"] = RunnerProfile("claude", "headless", "claude", "opus", "claude")
            orch_1._profiles["codex"] = RunnerProfile("codex", "headless", "codex", "gpt-5.4", "openai")
            orch_1._profiles["grok"] = RunnerProfile("grok", "headless", "grok", "grok-4.7@500k", "grok")
            cand_attempt = formations._Attempt(
                task=formations.WorkerTask(
                    name="cand-1", runner="claude", work_dir=str(root),
                    run_id="run-b3e3-1", task_id="task-b3e3-1", attempt_id="att-cand-1",
                ),
                handle={"telemetry_meta": {"cli": "claude", "model_id": "sonnet", "model_family": "openai"}},
                sha="deadbeef",
            )
            self.assertEqual(orch_1._attempt_family(cand_attempt), "openai")
            self.assertEqual(
                orch_1._different_runner("claude", ["codex", "grok"], family=orch_1._attempt_family(cand_attempt)),
                "grok",
            )
            self.assertEqual(
                orch_1._different_runner("claude", ["codex"], family=orch_1._attempt_family(cand_attempt)),
                "",
            )

            # 2) Pair headless fallback: executor's returned `model_family="openai"` beats stale persistent navigator handle (`claude`),
            #    and passing driver's actual family (`openai`) to `_submit_audit` rejects same-family consensus.
            stale_nav = formations._Attempt(
                task=formations.WorkerTask(
                    name="navigator", runner="claude", work_dir=str(root),
                    run_id="run-b3e3-1", task_id="task-b3e3-1", attempt_id="att-nav-1", role="navigator",
                ),
                handle={"telemetry_meta": {"cli": "claude", "model_id": "opus", "model_family": "claude"}},
                sha="deadbeef",
            )
            raw_exec_v = AuditVerdict(
                passed=True, summary="ok", decision="pass",
                auditor_runner="claude", model_family="openai", verify_passed=True, subject_sha="deadbeef",
            )
            verify_ok = VerifyResult(check_id="default", command="true", subject_sha="deadbeef", status="pass")
            pair_v, _ = orch_1._submit_audit(
                stale_nav, verify_ok, raw_exec_v, "navigator",
                exclude_families={"openai"}, primary_family="openai",
            )
            self.assertEqual(pair_v.model_family, "openai")
            self.assertFalse(pair_v.passed)
            self.assertEqual(pair_v.decision, "inconclusive")

            # 3) `verdict submit` finds recorded `model_family` past 500 `worker_spawned` events,
            #    and coordinator submission cannot override recorded `unknown` family via JSON `model_family="claude"`.
            l_3 = Ledger(db_path=root / "b3e3-3.db")
            spec_3 = ExecutionSpec(
                task_id="task-b3e3-3", project="demo", repo_path=str(root),
                title="verdict-501", description="test", run_id="run-b3e3-3",
            )
            l_3.create_run(spec_3)
            for idx in range(505):
                l_3.append_event(
                    "run-b3e3-3", "worker_spawned", "worker",
                    task_id="task-b3e3-3", attempt_id=f"att-filler-{idx}",
                    payload={"terminal_id": f"t{idx}", "model_family": "claude"},
                )
            l_3.register_attempt("run-b3e3-3", "task-b3e3-3", "att-501", runner="claude", role="worker", work_dir=str(root))
            l_3.append_event(
                "run-b3e3-3", "worker_spawned", "worker",
                task_id="task-b3e3-3", attempt_id="att-501",
                payload={"terminal_id": "t501", "model_family": "openai"},
            )
            l_3.register_attempt("run-b3e3-3", "task-b3e3-3", "att-unk", runner="claude", role="worker", work_dir=str(root))
            l_3.append_event(
                "run-b3e3-3", "worker_spawned", "worker",
                task_id="task-b3e3-3", attempt_id="att-unk",
                payload={"terminal_id": "t502", "model_family": "unknown"},
            )
            vfile_worker = root / "v-501.json"
            vfile_worker.write_text(json.dumps({
                "subject_sha": "deadbeef", "passed": True, "verify_passed": True, "summary": "ok",
            }), encoding="utf-8")
            vfile_coord = root / "v-coord.json"
            vfile_coord.write_text(json.dumps({
                "attempt_id": "att-unk", "auditor_runner": "claude", "model_family": "claude",
                "subject_sha": "deadbeef", "passed": True, "verify_passed": True, "summary": "ok",
            }), encoding="utf-8")
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                run_3 = l_3.get_run("run-b3e3-3")
                w_ident = WorkerIdentity(True, "run-b3e3-3", "task-b3e3-3", "att-501", "claude", "worker")
                v_501 = hflow_cli._submit_verdict(argparse.Namespace(file=str(vfile_worker)), run_3, w_ident, l_3)
                self.assertEqual(v_501.model_family, "openai")
                c_ident = WorkerIdentity(False, "run-b3e3-3", "", "", "coordinator", "coordinator")
                v_coord = hflow_cli._submit_verdict(argparse.Namespace(file=str(vfile_coord)), run_3, c_ident, l_3)
                self.assertEqual(v_coord.model_family, "unknown")

            # 4) `discover_claude_config` under proxy base URL must NOT label `sonnet -> proxy/internal-prod` as `openai`
            #    just because `opus -> gpt-5`.
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({
                    "model": "sonnet",
                    "env": {
                        "ANTHROPIC_BASE_URL": "https://proxy.example.test/v1",
                        "ANTHROPIC_DEFAULT_SONNET_MODEL": "proxy/internal-prod",
                        "ANTHROPIC_DEFAULT_OPUS_MODEL": "gpt-5",
                    },
                }),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                disc_m, _ = model_stack.discover_claude_config(include_history=False)
                sonnet_m = next(m for m in disc_m if m.model_id == "sonnet")
                opus_m = next(m for m in disc_m if m.model_id == "opus")
                self.assertEqual(sonnet_m.family, "unknown")
                self.assertEqual(opus_m.family, "openai")
                self.assertEqual(model_stack.ModelStack().resolve_slot("claude", refresh=False).model_family, "unknown")

            # 5) SSH remote omitted-`--model` Claude must report `model_family="unknown"` (not `"claude"`).
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({"model": "sonnet"}), encoding="utf-8")
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_5 = Ledger(db_path=root / "b3e3-5.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_5 = resources.ResourceManager(l_5)
                ssh_telem: dict[str, Any] = {}
                rm_5.build_headless_cmd("claude", "go", host_ids=("gpu-1",), telemetry_out=ssh_telem)
                self.assertEqual(ssh_telem["model_id"], "")
                self.assertEqual(ssh_telem["model_family"], "unknown")

            # 6) SSH remote flag-less Grok (`model_flag=""`) must fail closed even when coordinator's local catalog has legal `grok-4.7@500k`.
            grok_cat = model_stack.CatalogSnapshot(
                clis={
                    "grok": model_stack.CliCatalogEntry(
                        binary="grok",
                        ok=True,
                        default_model="grok-4.7@500k",
                        models=[
                            model_stack.DiscoveredModel(cli="grok", model_id="grok-4.7@500k", family="grok", source="grok"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"grok": {"model_flag": ""}},
            }), encoding="utf-8")
            l_6 = Ledger(db_path=root / "b3e3-6.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(grok_cat)
                rm_6 = resources.ResourceManager(l_6)
                with self.assertRaises(ValueError):
                    rm_6.build_headless_cmd("grok", "go", host_ids=("gpu-1",))
                prof_6 = rm_6._profile("grok")
                self.assertIsNotNone(prof_6)
                remote_node_6 = FleetNode(
                    id="gpu-1", host_alias="gpu-1", is_local=False, online=True, available_clis=("grok",),
                )
                self.assertEqual(rm_6.usable_fleet_nodes(prof_6, [remote_node_6]), [])

    def test_audit_vrd_0f7c_six_regressions(self) -> None:
        import argparse
        from hflow import cli as hflow_cli, formations, model_stack, qa_closeout
        from hflow.comms import EventComms
        from hflow.contracts import (
            AuditVerdict, ExecutionSpec, QaPolicy, RunnerProfile, VerifyResult, WorkerIdentity,
        )
        from hflow.memory import SharedMemory

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) Pair re-selects Navigator using Driver's actual launched family (`openai`) when initial Navigator (`codex`) collides.
            repo_1 = root / "repo-pair"
            repo_1.mkdir()
            subprocess.run(["git", "init", "-q"], cwd=repo_1, check=True)
            subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo_1, check=True)
            subprocess.run(["git", "config", "user.name", "Test"], cwd=repo_1, check=True)
            (repo_1 / "README.md").write_text("hi\n", encoding="utf-8")
            subprocess.run(["git", "add", "README.md"], cwd=repo_1, check=True)
            subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo_1, check=True)
            base_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_1, text=True).strip()

            class _PairExec:
                supports_persistent_navigator = False
                available_runners = ("omp", "codex", "agy")

                def __init__(self) -> None:
                    self.audited_by: list[str] = []

                def create_worktree(self, *_a, **_kw):
                    return str(repo_1)

                def spawn_worker(self, task, **_kw):
                    return {
                        "tid": "t-drv",
                        "telemetry_meta": {"cli": "omp", "model_id": "gw/gpt-5", "model_family": "openai"},
                    }

                def wait_worker(self, _handle):
                    return {"ok": True, "summary": "done"}

                def run_audit(self, _wd, runner, **_kw):
                    self.audited_by.append(runner)
                    fam = "gemini" if runner == "agy" else "openai"
                    return AuditVerdict(
                        passed=True, summary="ok", decision="pass",
                        auditor_runner=runner, model_family=fam, verify_passed=True, subject_sha=base_sha,
                    )

                def run_verify(self, cmd, _wd, *, subject_sha=base_sha, **_kw):
                    return VerifyResult(check_id="default", command=cmd, subject_sha=subject_sha, status="pass")

                def cleanup_worker(self, *_a, **_kw):
                    return True

                def remove_worktree(self, *_a, **_kw):
                    return True

            l_1 = Ledger(db_path=root / "0f7c-1.db")
            spec_1 = ExecutionSpec(
                task_id="task-0f7c-1", project="demo", repo_path=str(repo_1),
                title="pair-reselect", description="test", formation="pair",
                verify_command="true", runners=["omp", "codex", "agy"],
                qa_policy=QaPolicy(skip_audit=False), run_id="run-0f7c-1",
            )
            l_1.create_run(spec_1)
            comms_1 = EventComms(l_1)
            exec_1 = _PairExec()
            orch_1 = formations.FormationOrchestrator(
                spec=spec_1, executor=exec_1, ledger=l_1, comms=comms_1,
                memory=SharedMemory(l_1, comms_1), resources=resources.ResourceManager(l_1), no_viz=True,
            )
            orch_1.run_id = "run-0f7c-1"
            orch_1.base_sha = base_sha
            orch_1._profiles = {
                "omp": RunnerProfile("omp", "headless", "omp", "gw/claude-opus-4-6", "claude"),
                "codex": RunnerProfile("codex", "headless", "codex", "gpt-5.4", "openai", supports_readonly=True),
                "agy": RunnerProfile("agy", "headless", "agy", "gemini-4-pro", "gemini", supports_readonly=True),
            }
            pair_res = orch_1._run_pair("omp", ["codex", "agy"])
            self.assertTrue(pair_res["passed"], pair_res)
            self.assertEqual(set(exec_1.audited_by), {"agy"})

            # 2) Strict Race (`allow_same_family_race=False`) deduplicates same actual launched family (`openai`) -> `unique_pass`, NOT `Best`.
            class _RaceExec:
                available_runners = ("omp", "codex", "agy")

                def create_worktree(self, *_a, **_kw):
                    return str(repo_1)

                def spawn_worker(self, task, **_kw):
                    # Both `omp` (profile `claude`) and `codex` (`openai`) actually launch on `openai`.
                    return {
                        "tid": f"t-{task.name}",
                        "telemetry_meta": {"cli": task.runner, "model_id": "gpt-5", "model_family": "openai"},
                    }

                def wait_worker(self, _handle):
                    return {"ok": True, "summary": "done"}

                def run_audit(self, _wd, runner, **_kw):
                    return AuditVerdict(
                        passed=True, summary="ok", decision="pass", score=0.9,
                        auditor_runner=runner, model_family="gemini", verify_passed=True, subject_sha=base_sha,
                    )

                def run_verify(self, cmd, _wd, *, subject_sha=base_sha, **_kw):
                    return VerifyResult(check_id="default", command=cmd, subject_sha=subject_sha, status="pass")

                def cleanup_worker(self, *_a, **_kw):
                    return True

                def remove_worktree(self, *_a, **_kw):
                    return True

            l_2 = Ledger(db_path=root / "0f7c-2.db")
            spec_2 = ExecutionSpec(
                task_id="task-0f7c-2", project="demo", repo_path=str(repo_1),
                title="strict-race", description="test", formation="race",
                verify_command="true", runners=["omp", "codex", "agy"],
                allow_same_family_race=False, qa_policy=QaPolicy(skip_audit=True), run_id="run-0f7c-2",
            )
            l_2.create_run(spec_2)
            comms_2 = EventComms(l_2)
            orch_2 = formations.FormationOrchestrator(
                spec=spec_2, executor=_RaceExec(), ledger=l_2, comms=comms_2,
                memory=SharedMemory(l_2, comms_2), resources=resources.ResourceManager(l_2), no_viz=True,
            )
            orch_2.run_id = "run-0f7c-2"
            orch_2.base_sha = base_sha
            orch_2._profiles = {
                "omp": RunnerProfile("omp", "headless", "omp", "gw/claude-opus-4-6", "claude"),
                "codex": RunnerProfile("codex", "headless", "codex", "gpt-5.4", "openai", supports_readonly=True),
                "agy": RunnerProfile("agy", "headless", "agy", "gemini-4-pro", "gemini", supports_readonly=True),
            }
            race_res = orch_2._run_race(["omp", "codex"], ["agy"])
            self.assertTrue(race_res["passed"], race_res)
            self.assertEqual(race_res["rank"], "unique_pass")
            self.assertEqual(race_res["winner"]["verified_candidates"], 1)

            # 3) `send_fix` spawning a new handle updates `worker_spawned` so Round 2 family (`claude`) supersedes Round 1 (`openai`).
            class _FixExec:
                available_runners = ("claude", "agy")

                def __init__(self) -> None:
                    self.round = 0

                def send_fix(self, old_handle, round_idx, defects, feedback):
                    self.round = round_idx
                    return {
                        "tid": "t-r2",
                        "telemetry_meta": {"cli": "claude", "model_id": "opus", "model_family": "claude"},
                    }

                def wait_worker(self, _handle):
                    return {"ok": True, "summary": "fixed"}

                def run_verify(self, cmd, _wd, *, subject_sha=base_sha, **_kw):
                    return VerifyResult(check_id="default", command=cmd, subject_sha=subject_sha, status="pass")

                def run_audit(self, _wd, runner, **_kw):
                    self.round += 1
                    if self.round == 1:
                        return AuditVerdict(
                            passed=False, summary="fix", decision="fail", defects=["d1"],
                            auditor_runner=runner, model_family="gemini", verify_passed=True, subject_sha=base_sha,
                        )
                    return AuditVerdict(
                        passed=True, summary="ok", decision="pass",
                        auditor_runner=runner, model_family="gemini", verify_passed=True, subject_sha=base_sha,
                    )

            l_3 = Ledger(db_path=root / "0f7c-3.db")
            spec_3 = ExecutionSpec(
                task_id="task-0f7c-3", project="demo", repo_path=str(repo_1),
                title="qa-send-fix", description="test", formation="solo",
                verify_command="true", runners=["claude", "agy"],
                qa_policy=QaPolicy(skip_audit=False, max_fix_rounds=2), run_id="run-0f7c-3",
            )
            l_3.create_run(spec_3)
            comms_3 = EventComms(l_3)
            orch_3 = formations.FormationOrchestrator(
                spec=spec_3, executor=_FixExec(), ledger=l_3, comms=comms_3,
                memory=SharedMemory(l_3, comms_3), resources=resources.ResourceManager(l_3), no_viz=True,
            )
            orch_3.run_id = "run-0f7c-3"
            orch_3.base_sha = base_sha
            orch_3._profiles = {
                "claude": RunnerProfile("claude", "headless", "claude", "opus", "claude"),
                "agy": RunnerProfile("agy", "headless", "agy", "gemini-4-pro", "gemini", supports_readonly=True),
            }
            qa_attempt = formations._Attempt(
                task=formations.WorkerTask(
                    name="main", runner="claude", work_dir=str(repo_1),
                    run_id="run-0f7c-3", task_id="task-0f7c-3", attempt_id="att-fix-1",
                ),
                handle={"tid": "t-r1", "telemetry_meta": {"cli": "claude", "model_id": "sonnet", "model_family": "openai"}},
                sha=base_sha,
            )
            l_3.register_attempt("run-0f7c-3", "task-0f7c-3", "att-fix-1", runner="claude", role="worker", work_dir=str(repo_1))
            orch_3._record_spawn(qa_attempt)
            self.assertEqual(l_3.latest_attempt_spawn_meta("run-0f7c-3", "att-fix-1").get("model_family"), "openai")
            qa_res = orch_3._qa_closeout(qa_attempt, ["agy"])
            self.assertTrue(qa_res["passed"], qa_res)
            self.assertEqual(l_3.latest_attempt_spawn_meta("run-0f7c-3", "att-fix-1").get("model_family"), "claude")
            vfile_3 = root / "v3.json"
            vfile_3.write_text(json.dumps({
                "subject_sha": base_sha, "passed": True, "verify_passed": True, "summary": "ok",
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                ident_3 = WorkerIdentity(True, "run-0f7c-3", "task-0f7c-3", "att-fix-1", "claude", "worker")
                v_3 = hflow_cli._submit_verdict(argparse.Namespace(file=str(vfile_3)), l_3.get_run("run-0f7c-3"), ident_3, l_3)
                self.assertEqual(v_3.model_family, "claude")

            # 4) Direct `ANTHROPIC_MODEL=proxy/internal-prod` stays `unknown` across resolve_slot, profile, v1/v3 telemetry, and verdict submit.
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({}), encoding="utf-8")
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_4 = Ledger(db_path=root / "0f7c-4.db")
            spec_4 = ExecutionSpec(
                task_id="task-0f7c-4", project="demo", repo_path=str(root),
                title="direct-proxy", description="test", run_id="run-0f7c-4",
            )
            l_4.create_run(spec_4)
            l_4.register_attempt("run-0f7c-4", "task-0f7c-4", "att-0f7c-4", runner="claude", role="worker", work_dir=str(root))
            env_4 = {**clean_env, "ANTHROPIC_MODEL": "proxy/internal-prod"}
            with mock.patch.dict(os.environ, env_4, clear=False):
                self.assertEqual(model_stack.ModelStack().resolve_slot("claude", refresh=False).model_family, "unknown")
                rm_4 = resources.ResourceManager(l_4)
                self.assertEqual(rm_4._profile("claude").model_family, "unknown")
                v1_t4: dict[str, Any] = {}
                v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), telemetry_out=v1_t4, ledger_db=l_4.db_path)
                self.assertEqual(v1_t4["model_family"], "unknown")
                v3_t4: dict[str, Any] = {}
                rm_4.build_headless_cmd("claude", "go", telemetry_out=v3_t4)
                self.assertEqual(v3_t4["model_family"], "unknown")
                ident_4 = WorkerIdentity(True, "run-0f7c-4", "task-0f7c-4", "att-0f7c-4", "claude", "worker")
                v_4 = hflow_cli._submit_verdict(argparse.Namespace(file=str(vfile_3)), l_4.get_run("run-0f7c-4"), ident_4, l_4)
                self.assertEqual(v_4.model_family, "unknown")

            # 5) `family="any"` filter must NEVER leak as actual `model_family="any"` for unknown model `gateway/internal-prod`.
            omp_unk_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        models=[
                            model_stack.DiscoveredModel(
                                cli="omp", model_id="gateway/internal-prod", provider="gateway", family="unknown", source="omp",
                            )
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "omp": {
                            "family": "any",
                            "include_patterns": ["gateway/*"],
                            "allow_providers": ["gateway"],
                        }
                    }
                }
            }), encoding="utf-8")
            l_5 = Ledger(db_path=root / "0f7c-5.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(omp_unk_cat)
                st_5 = model_stack.ModelStack()
                self.assertEqual(st_5.resolve_slot("omp", refresh=False).model_family, "unknown")
                rm_5 = resources.ResourceManager(l_5)
                self.assertEqual(rm_5._profile("omp").model_family, "unknown")
                v1_t5: dict[str, Any] = {}
                v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), telemetry_out=v1_t5, ledger_db=l_5.db_path)
                self.assertEqual(v1_t5["model_family"], "unknown")
                v3_t5: dict[str, Any] = {}
                rm_5.build_headless_cmd("omp", "go", telemetry_out=v3_t5)
                self.assertEqual(v3_t5["model_family"], "unknown")
                self.assertEqual(qa_closeout.runner_family("omp", stack=st_5), "unknown")

            # 6) SSH remote explicit Claude rolling alias `claude:sonnet` reports `model_family="unknown"` (not coordinator's local binding).
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({"model": "sonnet"}), encoding="utf-8")
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_6 = Ledger(db_path=root / "0f7c-6.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_6 = resources.ResourceManager(l_6)
                ssh_alias_t: dict[str, Any] = {}
                rm_6.build_headless_cmd("claude:sonnet", "go", host_ids=("gpu-1",), telemetry_out=ssh_alias_t)
                self.assertEqual(ssh_alias_t["model_id"], "sonnet")
                self.assertEqual(ssh_alias_t["model_family"], "unknown")
                local_alias_t: dict[str, Any] = {}
                rm_6.build_headless_cmd("claude:sonnet", "go", host_ids=("local",), telemetry_out=local_alias_t)
                self.assertEqual(local_alias_t["model_family"], "claude")
                ssh_concrete_t: dict[str, Any] = {}
                rm_6.build_headless_cmd("claude:claude-sonnet-4-6", "go", host_ids=("gpu-1",), telemetry_out=ssh_concrete_t)
                self.assertEqual(ssh_concrete_t["model_family"], "claude")

    def test_audit_vrd_e537_three_regressions(self):
        """Regression tests for all 3 P1 findings from blind audit vrd-e537e4e4bd51."""
        import argparse
        from contextlib import closing
        import sqlite3
        from hflow import cli as hflow_cli
        from hflow import executor as hflow_executor
        from hflow import formations, model_stack, qa_closeout, resources, v1_driver
        from hflow.comms import EventComms
        from hflow.contracts import ExecutionSpec, RunnerProfile, WorkerIdentity
        from hflow.ledger import Ledger
        from hflow.memory import SharedMemory

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "HC_TERMINAL_ID": "",
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) `send_fix` / `spawn_worker` / `launch_hc_worker` must persist `attempts.model_family`
            #    BEFORE launching the child process so an early `verdict submit` never sees Round 1's stale family.
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({"model": "sonnet"}), encoding="utf-8")
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_1 = Ledger(db_path=root / "e537-1.db")
            spec_1 = ExecutionSpec(
                task_id="task-e537-1", project="demo", repo_path=str(root),
                title="send-fix-race", description="test", run_id="run-e537-1",
            )
            l_1.create_run(spec_1)
            l_1.register_attempt("run-e537-1", "task-e537-1", "att-race-1", runner="claude", role="worker", work_dir=str(root))
            vfile_1 = root / "v-e537-1.json"
            vfile_1.write_text(json.dumps({
                "subject_sha": "deadbeef", "passed": True, "verify_passed": True, "summary": "ok",
            }), encoding="utf-8")
            comms_1 = EventComms(l_1)
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_1 = resources.ResourceManager(l_1)
                exec_1 = hflow_executor.HerdrFleetWorkerExecutor(spec_1, ledger=l_1, comms=comms_1, resources=rm_1)
                orch_1 = formations.FormationOrchestrator(
                    spec=spec_1, executor=exec_1, ledger=l_1, comms=comms_1,
                    memory=SharedMemory(l_1, comms_1), resources=rm_1, no_viz=True,
                )
                orch_1.run_id = "run-e537-1"
                orch_1.base_sha = "deadbeef"

                class _FakeProc:
                    pid = 999999
                    def poll(self):
                        return 0
                    def communicate(self):
                        return ("", "")

                with mock.patch("subprocess.Popen", return_value=_FakeProc()):
                    task_r1 = formations.WorkerTask(
                        name="worker", runner="claude", work_dir=str(root),
                        run_id="run-e537-1", task_id="task-e537-1", attempt_id="att-race-1",
                    )
                    handle_r1 = exec_1.spawn_worker(task_r1)
                    att_r1 = formations._Attempt(task=task_r1, handle=handle_r1, sha="deadbeef")
                    orch_1._record_spawn(att_r1)
                self.assertEqual(l_1.get_attempt("att-race-1")["model_family"], "claude")
                self.assertEqual(l_1.latest_attempt_spawn_meta("run-e537-1", "att-race-1").get("model_family"), "claude")

                # Rebind Claude sonnet -> gpt-5 (openai) before Round 2 `send_fix`.
                (fake_home / ".claude" / "settings.json").write_text(
                    json.dumps({
                        "model": "sonnet",
                        "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5"},
                    }),
                    encoding="utf-8",
                )
                mid_spawn_verdict: list[Any] = []
                popen_envs: list[dict[str, str]] = []

                def _popen_hook(*args, **kwargs):
                    popen_envs.append(dict(kwargs.get("env") or {}))
                    # Simulate Round 2 child calling `hflow verdict submit` BEFORE `send_fix` returns!
                    ident_w = WorkerIdentity(True, "run-e537-1", "task-e537-1", "att-race-1", "claude", "worker")
                    verdict = hflow_cli._submit_verdict(
                        argparse.Namespace(file=str(vfile_1)), l_1.get_run("run-e537-1"), ident_w, l_1,
                    )
                    mid_spawn_verdict.append(verdict)
                    return _FakeProc()

                with mock.patch("subprocess.Popen", side_effect=_popen_hook):
                    exec_1.send_fix(handle_r1, 2, ["defect-1"], "fix now")

                self.assertEqual(len(mid_spawn_verdict), 1)
                self.assertEqual(mid_spawn_verdict[0].model_family, "openai")
                self.assertEqual(popen_envs[0].get("HFLOW_MODEL_FAMILY"), "openai")
                self.assertEqual(l_1.get_attempt("att-race-1")["model_family"], "openai")

                # Herdr interactive launch (`v1_driver.launch_hc_worker`) must also persist `attempts.model_family` BEFORE `hc run`.
                l_1.register_attempt("run-e537-1", "task-e537-1", "att-hc-1", runner="claude", role="worker", work_dir=str(root))
                l_1.update_attempt("att-hc-1", model_family="claude")
                hc_seen: list[tuple[str, list[str]]] = []

                def _hc_run_hook(cmd, **_kwargs):
                    hc_seen.append((l_1.get_attempt("att-hc-1")["model_family"], list(cmd)))
                    return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps({"address": "t-hc-1"}), stderr="")

                hc_batch = root / "hc-batch"
                hc_batch.mkdir()
                with (
                    mock.patch.object(v1_driver, "run_cmd", side_effect=_hc_run_hook),
                    mock.patch.object(v1_driver, "hc_get", return_value={"turn": 0}),
                    mock.patch.object(v1_driver, "settle_startup_trust_and_prompt"),
                ):
                    v1_driver.launch_hc_worker(
                        {"name": "w", "runner": "claude", "worktree": str(root), "prompt_file": str(hc_batch / "p.md")},
                        "batch-e537",
                        hc_batch,
                        "go",
                        hc_batch / "ready",
                        "shared",
                        extra_env={"HFLOW_ATTEMPT_ID": "att-hc-1", "HFLOW_LEDGER_DB": str(l_1.db_path)},
                        inject_multi_agent=False,
                    )
                self.assertEqual(len(hc_seen), 1)
                self.assertEqual(hc_seen[0][0], "openai")
                self.assertIn("HFLOW_MODEL_FAMILY=openai", hc_seen[0][1])

            # 2) `family="any"` with unconfirmed native model must stay `"unknown"` (never fall back to executor `default_family`).
            l_2 = Ledger(db_path=root / "e537-2.db")
            spec_2 = ExecutionSpec(
                task_id="task-e537-2", project="demo", repo_path=str(root),
                title="codex-any-native", description="test", run_id="run-e537-2",
            )
            l_2.create_run(spec_2)
            l_2.register_attempt("run-e537-2", "task-e537-2", "att-any-1", runner="codex", role="worker", work_dir=str(root))
            for mode_name, cfg_payload in (
                (
                    "normal-model-flag",
                    {"model_stack": {"slots": {"codex": {"family": "any"}}}},
                ),
                (
                    "empty-model-flag",
                    {
                        "executors": {"codex": {"model_flag": ""}},
                        "model_stack": {"slots": {"codex": {"family": "any"}}},
                    },
                ),
            ):
                (hflow_home / "config.json").write_text(json.dumps(cfg_payload), encoding="utf-8")
                with mock.patch.dict(os.environ, clean_env, clear=False):
                    st_2 = model_stack.ModelStack()
                    self.assertEqual(st_2.resolve_slot("codex", refresh=False).model_family, "unknown", mode_name)
                    rm_2 = resources.ResourceManager(l_2)
                    prof_2 = rm_2._profile("codex")
                    self.assertIsNotNone(prof_2, mode_name)
                    self.assertEqual(prof_2.model_family, "unknown", mode_name)
                    v1_t2: dict[str, Any] = {}
                    v1_driver._interactive_runner_command(
                        "codex", "go", hflow_home, str(hflow_home), telemetry_out=v1_t2, ledger_db=l_2.db_path,
                    )
                    self.assertEqual(v1_t2["model_family"], "unknown", mode_name)
                    v3_t2: dict[str, Any] = {}
                    rm_2.build_headless_cmd("codex", "go", telemetry_out=v3_t2)
                    self.assertEqual(v3_t2["model_family"], "unknown", mode_name)
                    self.assertEqual(qa_closeout.runner_family("codex", stack=st_2), "unknown", mode_name)
                    comms_2 = EventComms(l_2)
                    orch_2 = formations.FormationOrchestrator(
                        spec=spec_2, executor=mock.MagicMock(available_runners=None), ledger=l_2, comms=comms_2,
                        memory=SharedMemory(l_2, comms_2), resources=rm_2, no_viz=True,
                    )
                    self.assertEqual(orch_2._family("codex"), "unknown", mode_name)
                    ident_2 = WorkerIdentity(True, "run-e537-2", "task-e537-2", "att-any-1", "codex", "worker")
                    v_2 = hflow_cli._submit_verdict(
                        argparse.Namespace(file=str(vfile_1)), l_2.get_run("run-e537-2"), ident_2, l_2,
                    )
                    self.assertEqual(v_2.model_family, "unknown", mode_name)

            # 3) `_record_attempt_telemetry` must persist explicit `launched_meta["model_family"] == "unknown"`
            #    into `runner_telemetry` for SSH Claude rolling aliases and local direct proxy models.
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({"model": "sonnet"}), encoding="utf-8")
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_3 = Ledger(db_path=root / "e537-3.db")
            spec_3 = ExecutionSpec(
                task_id="task-e537-3", project="demo", repo_path=str(root),
                title="unknown-telemetry", description="test", run_id="run-e537-3",
            )
            l_3.create_run(spec_3)
            comms_3 = EventComms(l_3)
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_3 = resources.ResourceManager(l_3)
                orch_3 = formations.FormationOrchestrator(
                    spec=spec_3, executor=mock.MagicMock(), ledger=l_3, comms=comms_3,
                    memory=SharedMemory(l_3, comms_3), resources=rm_3, no_viz=True,
                )
                orch_3.run_id = "run-e537-3"
                orch_3._profiles = {
                    "claude": RunnerProfile("claude", "headless", "claude", "opus", "claude"),
                }
                for alias in ("sonnet", "opus", "haiku", "fable"):
                    ssh_meta: dict[str, Any] = {}
                    rm_3.build_headless_cmd(f"claude:{alias}", "go", host_ids=("gpu-1",), telemetry_out=ssh_meta)
                    self.assertEqual(ssh_meta["model_family"], "unknown", alias)
                    att = formations._Attempt(
                        task=formations.WorkerTask(
                            name=f"ssh-{alias}", runner=f"claude:{alias}", work_dir=str(root),
                            run_id="run-e537-3", task_id="task-e537-3", attempt_id=f"att-ssh-{alias}",
                        ),
                        handle={"host": "gpu-1", "telemetry_meta": dict(ssh_meta)},
                        started_at=time.monotonic(),
                    )
                    orch_3._record_attempt_telemetry(att, ok=True, verify_passed=True)

            env_3_proxy = {**clean_env, "ANTHROPIC_MODEL": "proxy/internal-prod"}
            with mock.patch.dict(os.environ, env_3_proxy, clear=False):
                local_meta: dict[str, Any] = {}
                rm_3.build_headless_cmd("claude", "go", host_ids=("local",), telemetry_out=local_meta)
                self.assertEqual(local_meta["model_family"], "unknown")
                att_local = formations._Attempt(
                    task=formations.WorkerTask(
                        name="local-proxy", runner="claude", work_dir=str(root),
                        run_id="run-e537-3", task_id="task-e537-3", attempt_id="att-local-proxy",
                    ),
                    handle={"host": "local", "telemetry_meta": dict(local_meta)},
                    started_at=time.monotonic(),
                )
                orch_3._record_attempt_telemetry(att_local, ok=True, verify_passed=True)

            with closing(sqlite3.connect(l_3.db_path)) as conn:
                rows_3 = conn.execute(
                    "SELECT runner_id, host_id, model_id, model_family FROM runner_telemetry ORDER BY id ASC"
                ).fetchall()
            self.assertEqual(len(rows_3), 5)
            for row in rows_3:
                self.assertEqual(row[3], "unknown", f"Unexpected family in runner_telemetry row: {row}")

    def test_audit_vrd_1622_three_regressions(self):
        """Regression tests for all 3 P1 findings from blind audit vrd-1622414a126b."""
        import argparse
        from contextlib import closing
        import sqlite3
        from hflow import cli as hflow_cli
        from hflow import executor as hflow_executor
        from hflow import formations, model_stack, qa_closeout, resources, v1_driver
        from hflow.comms import EventComms
        from hflow.contracts import ExecutionSpec, FleetNode, QaPolicy, RunnerProfile, WorkerIdentity
        from hflow.ledger import Ledger
        from hflow.memory import SharedMemory

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "HC_TERMINAL_ID": "",
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) Pre-spawn `attempts.model_family` DB update failure must FAIL CLOSED before spawning any child
            #    across headless (`spawn_worker`/`send_fix`), SSH remote (`_spawn_remote`), and Herdr (`launch_hc_worker`).
            (fake_home / ".claude" / "settings.json").write_text(
                json.dumps({"model": "sonnet", "env": {"ANTHROPIC_DEFAULT_SONNET_MODEL": "gpt-5"}}),
                encoding="utf-8",
            )
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            repo_1 = root / "repo-1"
            repo_1.mkdir()
            subprocess.run(["git", "init", "-q"], cwd=repo_1, check=True)
            subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo_1, check=True)
            subprocess.run(["git", "config", "user.name", "Test"], cwd=repo_1, check=True)
            (repo_1 / "a.txt").write_text("v1\n", encoding="utf-8")
            subprocess.run(["git", "add", "a.txt"], cwd=repo_1, check=True)
            subprocess.run(["git", "commit", "-qm", "init"], cwd=repo_1, check=True)
            base_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_1, text=True).strip()

            l_1 = Ledger(db_path=root / "1622-1.db")
            spec_1 = ExecutionSpec(
                task_id="task-1622-1", project="demo", repo_path=str(repo_1),
                title="fail-closed-lock", description="test", run_id="run-1622-1",
            )
            l_1.create_run(spec_1)
            l_1.register_attempt("run-1622-1", "task-1622-1", "att-lock-1", runner="claude", role="worker", work_dir=str(repo_1))
            l_1.update_attempt("att-lock-1", model_family="claude")
            comms_1 = EventComms(l_1)
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_1 = resources.ResourceManager(l_1)
                exec_1 = hflow_executor.HerdrFleetWorkerExecutor(spec_1, ledger=l_1, comms=comms_1, resources=rm_1)
                # (a) Headless spawn_worker fails closed when DB write is locked (Popen never called).
                with (
                    mock.patch.object(l_1, "update_attempt", side_effect=sqlite3.OperationalError("database is locked")),
                    mock.patch("subprocess.Popen") as popen_mock,
                ):
                    task_lock = formations.WorkerTask(
                        name="w", runner="claude", work_dir=str(repo_1),
                        run_id="run-1622-1", task_id="task-1622-1", attempt_id="att-lock-1",
                    )
                    with self.assertRaises(sqlite3.OperationalError):
                        exec_1.spawn_worker(task_lock)
                    self.assertEqual(popen_mock.call_count, 0)

                # (b) SSH remote `_spawn_remote` fails closed when DB write is locked (`remote_tmux.spawn` never called).
                remote_node = FleetNode(
                    id="gpu-1", host_alias="gpu-1", is_local=False, online=True, available_clis=("claude",),
                )
                task_remote = formations.WorkerTask(
                    name="w-rem", runner="claude", work_dir=str(repo_1), readonly=True, base_sha=base_sha,
                    run_id="run-1622-1", task_id="task-1622-1", attempt_id="att-lock-1", node=remote_node,
                )
                with (
                    mock.patch.object(exec_1.git_hub, "push_base_branch", return_value={"ok": True, "endpoint": str(repo_1), "branch": "hf-base"}),
                    mock.patch.object(exec_1.git_hub, "prepare_remote_worktree", return_value={"ok": True, "work_dir": "/tmp/rw", "branch": "hf-work"}),
                    mock.patch.object(l_1, "update_attempt", side_effect=sqlite3.OperationalError("database is locked")),
                    mock.patch.object(exec_1.remote_tmux, "spawn") as remote_spawn_mock,
                ):
                    with self.assertRaises(sqlite3.OperationalError):
                        exec_1.spawn_worker(task_remote)
                    self.assertEqual(remote_spawn_mock.call_count, 0)

                # (c) Herdr `launch_hc_worker` fails closed when DB write is locked (`hc run` never called).
                hc_batch = root / "hc-lock-batch"
                hc_batch.mkdir()
                with (
                    mock.patch.object(Ledger, "update_attempt", side_effect=sqlite3.OperationalError("database is locked")),
                    mock.patch.object(v1_driver, "run_cmd") as hc_run_mock,
                ):
                    with self.assertRaises(sqlite3.OperationalError):
                        v1_driver.launch_hc_worker(
                            {"name": "w", "runner": "claude", "worktree": str(repo_1), "prompt_file": str(hc_batch / "p.md")},
                            "batch-1622",
                            hc_batch,
                            "go",
                            hc_batch / "ready",
                            "shared",
                            extra_env={"HFLOW_ATTEMPT_ID": "att-lock-1", "HFLOW_LEDGER_DB": str(l_1.db_path)},
                            inject_multi_agent=False,
                        )
                    self.assertEqual(hc_run_mock.call_count, 0)

            # 2) `family="any"` with unconfirmed native default stays `unknown` on Claude (normal & empty model_flag),
            #    and empty `model_flag=""` on Codex ignores un-sendable `pins` in `resolve_slot`.
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({}), encoding="utf-8")
            l_2 = Ledger(db_path=root / "1622-2.db")
            spec_2 = ExecutionSpec(
                task_id="task-1622-2", project="demo", repo_path=str(repo_1),
                title="any-unconfirmed", description="test", run_id="run-1622-2",
            )
            l_2.create_run(spec_2)
            l_2.register_attempt("run-1622-2", "task-1622-2", "att-cl-any", runner="claude", role="worker", work_dir=str(repo_1))
            l_2.register_attempt("run-1622-2", "task-1622-2", "att-cx-any", runner="codex", role="worker", work_dir=str(repo_1))
            vfile_2 = root / "v-1622-2.json"
            vfile_2.write_text(json.dumps({
                "subject_sha": base_sha, "passed": True, "verify_passed": True, "summary": "ok",
            }), encoding="utf-8")
            comms_2 = EventComms(l_2)

            for mode_name, cfg_payload in (
                ("claude-normal-flag", {"model_stack": {"slots": {"claude": {"family": "any"}}}}),
                (
                    "claude-empty-flag",
                    {
                        "executors": {"claude": {"model_flag": ""}},
                        "model_stack": {"slots": {"claude": {"family": "any"}}},
                    },
                ),
            ):
                (hflow_home / "config.json").write_text(json.dumps(cfg_payload), encoding="utf-8")
                with mock.patch.dict(os.environ, clean_env, clear=False):
                    st_2 = model_stack.ModelStack()
                    res_cl = st_2.resolve_slot("claude", refresh=False)
                    self.assertEqual(res_cl.source, "native", mode_name)
                    self.assertEqual(res_cl.model_family, "unknown", mode_name)
                    rm_2 = resources.ResourceManager(l_2)
                    self.assertEqual(rm_2._profile("claude").model_family, "unknown", mode_name)
                    self.assertEqual(qa_closeout.runner_family("claude", stack=st_2), "unknown", mode_name)
                    orch_2 = formations.FormationOrchestrator(
                        spec=spec_2, executor=mock.MagicMock(available_runners=None), ledger=l_2, comms=comms_2,
                        memory=SharedMemory(l_2, comms_2), resources=rm_2, no_viz=True,
                    )
                    self.assertEqual(orch_2._family("claude"), "unknown", mode_name)
                    v3_t2: dict[str, Any] = {}
                    rm_2.build_headless_cmd("claude", "go", telemetry_out=v3_t2)
                    self.assertEqual(v3_t2["model_family"], "unknown", mode_name)
                    ident_cl = WorkerIdentity(True, "run-1622-2", "task-1622-2", "att-cl-any", "claude", "worker")
                    v_cl = hflow_cli._submit_verdict(
                        argparse.Namespace(file=str(vfile_2)), l_2.get_run("run-1622-2"), ident_cl, l_2,
                    )
                    self.assertEqual(v_cl.model_family, "unknown", mode_name)

            # Empty `model_flag=""` on Codex with unconfirmed native default must NOT adopt un-sendable `pins.codex = "gpt-5"`.
            (hflow_home / "config.json").write_text(
                json.dumps({
                    "executors": {"codex": {"model_flag": ""}},
                    "model_stack": {
                        "pins": {"codex": "gpt-5"},
                        "slots": {"codex": {"family": "any"}},
                    },
                }),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_cx = model_stack.ModelStack()
                res_cx = st_cx.resolve_slot("codex", refresh=False)
                self.assertEqual(res_cx.source, "native")
                self.assertEqual(res_cx.model_id, "")
                self.assertEqual(res_cx.model_family, "unknown")
                self.assertFalse(res_cx.pinned)
                self.assertEqual(qa_closeout.runner_family("codex", stack=st_cx), "unknown")
                rm_cx = resources.ResourceManager(l_2)
                orch_cx = formations.FormationOrchestrator(
                    spec=spec_2, executor=mock.MagicMock(available_runners=None), ledger=l_2, comms=comms_2,
                    memory=SharedMemory(l_2, comms_2), resources=rm_cx, no_viz=True,
                )
                self.assertEqual(orch_cx._family("codex"), "unknown")

            # 3) Pair headless Navigator fallback propagates `run_audit` `AuditVerdict._telemetry_meta` into `navigator`
            #    so `runner_telemetry` records `model_id="proxy/internal-prod"` and `model_family="unknown"` (not cached `"claude"`).
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({"model": "sonnet"}), encoding="utf-8")
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
            l_3 = Ledger(db_path=root / "1622-3.db")
            spec_3 = ExecutionSpec(
                task_id="task-1622-3", project="demo", repo_path=str(repo_1),
                title="pair-headless-nav-telemetry", description="test", run_id="run-1622-3",
                formation="pair", runners=["codex", "claude"],
                qa_policy=QaPolicy(max_fix_rounds=1, max_duration_secs=60, skip_audit=True),
            )
            comms_3 = EventComms(l_3)
            env_3 = {**clean_env, "ANTHROPIC_MODEL": "proxy/internal-prod"}
            with mock.patch.dict(os.environ, env_3, clear=False):
                rm_3 = resources.ResourceManager(l_3)
                real_exec_3 = hflow_executor.HerdrFleetWorkerExecutor(spec_3, ledger=l_3, comms=comms_3, resources=rm_3)
                audit_payload = json.dumps({
                    "passed": False, "decision": "fail", "summary": "needs fix",
                    "defects": ["d1"], "evidence_refs": ["a.txt"],
                })
                real_subproc_run = subprocess.run

                def _fake_run(cmd, *args, **kwargs):
                    if cmd and Path(str(cmd[0])).name == "claude":
                        return subprocess.CompletedProcess(cmd, 0, stdout=audit_payload, stderr="")
                    return real_subproc_run(cmd, *args, **kwargs)

                class _PairHeadlessExec:
                    def __init__(self, inner):
                        self._inner = inner
                    def available_runners(self, readonly: bool = False):
                        return [
                            RunnerProfile("codex", "headless", "codex", "gpt-5", "openai", supports_readonly=True),
                            RunnerProfile("claude", "headless", "claude", "sonnet", "claude", supports_readonly=True),
                        ]
                    def create_worktree(self, repo_path: str, branch: str, *, source_dir: str, base_sha: str = ""):
                        return str(repo_1)
                    def spawn_worker(self, task):
                        return {
                            "tid": f"t-{task.role}",
                            "telemetry_meta": {
                                "cli": task.runner,
                                "model_id": "gpt-5" if task.runner == "codex" else "sonnet",
                                "model_family": "openai" if task.runner == "codex" else "claude",
                            },
                        }
                    def send_fix(self, handle, round_idx, defects, feedback_text):
                        return handle
                    def send_message(self, handle, message):
                        return True
                    def wait_worker(self, handle, timeout=60):
                        return {"ok": True, "subject_sha": base_sha}
                    def run_audit(self, work_dir, runner, *, depth="strict", subject_sha="", criteria=None, readonly=True):
                        with mock.patch("subprocess.run", side_effect=_fake_run):
                            return self._inner.run_audit(
                                work_dir, runner, depth=depth, subject_sha=subject_sha,
                                criteria=criteria, readonly=readonly,
                            )
                    def cleanup_worker(self, handle, *, remove_worktree=False):
                        return True
                    def write_checkpoint(self, path, checkpoint):
                        Path(path).parent.mkdir(parents=True, exist_ok=True)
                        Path(path).write_text(json.dumps(checkpoint), encoding="utf-8")

                orch_3 = formations.FormationOrchestrator(
                    spec=spec_3, executor=_PairHeadlessExec(real_exec_3), ledger=l_3, comms=comms_3,
                    memory=SharedMemory(l_3, comms_3), resources=rm_3, no_viz=True,
                )
                # Force Pair navigator to take the headless fallback path (`_navigator_response` -> None).
                with mock.patch.object(orch_3, "_navigator_response", return_value=None):
                    orch_3.execute()

            with closing(sqlite3.connect(l_3.db_path)) as conn:
                nav_rows = conn.execute(
                    "SELECT runner_id, model_id, model_family, role FROM runner_telemetry WHERE role = 'navigator' ORDER BY id ASC"
                ).fetchall()
            self.assertGreaterEqual(len(nav_rows), 1)
            self.assertEqual(nav_rows[-1][0], "claude")
            self.assertEqual(nav_rows[-1][1], "proxy/internal-prod")
            self.assertEqual(nav_rows[-1][2], "unknown")

    def test_audit_vrd_466e_three_regressions(self):
        """Regression tests for all 3 P1 findings from blind audit vrd-466e78d4aef3."""
        from contextlib import closing
        import sqlite3
        from hflow import executor as hflow_executor
        from hflow import formations, model_stack, qa_closeout, resources, v1_driver
        from hflow.comms import EventComms
        from hflow.contracts import ExecutionSpec, QaPolicy, RunnerProfile
        from hflow.ledger import Ledger
        from hflow.memory import SharedMemory

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "HC_TERMINAL_ID": "",
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) Stale catalog snapshot created with ANTHROPIC_MODEL=glm-5 must NOT resurrect `glm-5` / `glm`
            #    after live Claude config/env is cleared (tested with both normal and empty model_flag, with & without settings.json).
            env_stale = {**clean_env, "ANTHROPIC_MODEL": "glm-5"}
            with mock.patch.dict(os.environ, env_stale, clear=False):
                stale_models, stale_def = model_stack.discover_claude_config(env=os.environ)
                self.assertEqual(stale_def, "glm-5")
                stale_cat = model_stack.CatalogSnapshot(
                    clis={
                        "claude": model_stack.CliCatalogEntry(
                            binary="claude",
                            ok=True,
                            discovered_at="2026-12-13T00:00:00Z",
                            default_model=stale_def,
                            models=stale_models,
                        )
                    }
                )
                model_stack.save_catalog(stale_cat)

            l_1 = Ledger(db_path=root / "466e-1.db")
            for settings_state in ("no-file", "empty-file"):
                settings_path = fake_home / ".claude" / "settings.json"
                if settings_state == "no-file":
                    settings_path.unlink(missing_ok=True)
                else:
                    settings_path.write_text(json.dumps({}), encoding="utf-8")
                for mode_name, cfg_payload in (
                    ("normal-flag", {"model_stack": {"slots": {"claude": {"family": "any"}}}}),
                    (
                        "empty-flag",
                        {
                            "executors": {"claude": {"model_flag": ""}},
                            "model_stack": {"slots": {"claude": {"family": "any"}}},
                        },
                    ),
                ):
                    label = f"{settings_state}/{mode_name}"
                    (hflow_home / "config.json").write_text(json.dumps(cfg_payload), encoding="utf-8")
                    with mock.patch.dict(os.environ, clean_env, clear=False):
                        st_1 = model_stack.ModelStack()
                        self.assertEqual(st_1.raw_native_default("claude"), ("", ""), label)
                        self.assertEqual(st_1.catalog(refresh=False).default_model_for("claude"), "", label)
                        res_1 = st_1.resolve_slot("claude", refresh=False)
                        self.assertEqual(res_1.model_id, "", label)
                        self.assertEqual(res_1.effective_model, "", label)
                        self.assertEqual(res_1.model_family, "unknown", label)
                        rm_1 = resources.ResourceManager(l_1)
                        self.assertEqual(rm_1._profile("claude").model_family, "unknown", label)
                        self.assertEqual(qa_closeout.runner_family("claude", stack=st_1), "unknown", label)
                        v3_t1: dict[str, Any] = {}
                        rm_1.build_headless_cmd("claude", "go", telemetry_out=v3_t1)
                        self.assertEqual(v3_t1["model_id"], "", label)
                        self.assertEqual(v3_t1["model_family"], "unknown", label)
                        v1_t1: dict[str, Any] = {}
                        v1_driver._interactive_runner_command(
                            "claude", "go", hflow_home, str(hflow_home), telemetry_out=v1_t1, ledger_db=l_1.db_path,
                        )
                        self.assertEqual(v1_t1["model_id"], "", label)
                        self.assertEqual(v1_t1["model_family"], "unknown", label)

            # 2) Explicit `codex:gpt-5` under empty `model_flag=""` must resolve via native default (staying `unknown`
            #    when native default is unconfirmed and `family="any"`), matching headless and Herdr launches.
            (hflow_home / "config.json").write_text(
                json.dumps({
                    "executors": {"codex": {"model_flag": ""}},
                    "model_stack": {"slots": {"codex": {"family": "any"}}},
                }),
                encoding="utf-8",
            )
            l_2 = Ledger(db_path=root / "466e-2.db")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_2 = model_stack.ModelStack()
                res_2 = st_2.resolve_slot("codex:gpt-5", refresh=False)
                self.assertEqual(res_2.source, "native")
                self.assertEqual(res_2.model_id, "")
                self.assertEqual(res_2.effective_model, "")
                self.assertEqual(res_2.model_family, "unknown")
                self.assertEqual(qa_closeout.runner_family("codex:gpt-5", stack=st_2), "unknown")
                self.assertEqual(qa_closeout.runner_family("codex:gpt-5"), "unknown")
                rm_2 = resources.ResourceManager(l_2)
                prof_2 = rm_2._profile("codex:gpt-5")
                self.assertIsNotNone(prof_2)
                self.assertEqual(prof_2.model_id, "")
                self.assertEqual(prof_2.model_family, "unknown")
                v3_t2: dict[str, Any] = {}
                v3_cmd2 = rm_2.build_headless_cmd("codex:gpt-5", "go", telemetry_out=v3_t2)
                self.assertNotIn("gpt-5", v3_cmd2)
                self.assertEqual(v3_t2["model_id"], "")
                self.assertEqual(v3_t2["model_family"], "unknown")
                v1_t2: dict[str, Any] = {}
                v1_cmd2 = v1_driver._interactive_runner_command(
                    "codex:gpt-5", "go", hflow_home, str(hflow_home), telemetry_out=v1_t2, ledger_db=l_2.db_path,
                )
                self.assertNotIn("gpt-5", v1_cmd2)
                self.assertEqual(v1_t2["model_id"], "")
                self.assertEqual(v1_t2["model_family"], "unknown")

            # 3) Pair headless fallback must NEVER replace `navigator.handle`:
            #    (a) quota failover stops the original tracked persistent Navigator BEFORE launching replacement audit;
            #    (b) if Turn 1 falls back to headless (`proxy/internal-prod`/`unknown`) and Turn 2 persistent Claude succeeds,
            #        `runner_telemetry` records `sonnet`/`claude` and `_qa_closeout` receives `exclude_families={"claude"}`.
            repo_3 = root / "repo-pair-466e"
            repo_3.mkdir()
            subprocess.run(["git", "init", "-q"], cwd=repo_3, check=True)
            subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo_3, check=True)
            subprocess.run(["git", "config", "user.name", "Test"], cwd=repo_3, check=True)
            (repo_3 / "a.txt").write_text("v1\n", encoding="utf-8")
            subprocess.run(["git", "add", "a.txt"], cwd=repo_3, check=True)
            subprocess.run(["git", "commit", "-qm", "init"], cwd=repo_3, check=True)
            base_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_3, text=True).strip()

            (fake_home / ".claude" / "settings.json").write_text(json.dumps({"model": "sonnet"}), encoding="utf-8")
            (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")

            # (3a) Quota failover after headless fallback must stop original handle BEFORE spawning replacement audit.
            l_3a = Ledger(db_path=root / "466e-3a.db")
            spec_3a = ExecutionSpec(
                task_id="task-466e-3a", project="demo", repo_path=str(repo_3),
                title="pair-quota-handle-identity", description="test", run_id="run-466e-3a",
                formation="pair", runners=["codex", "claude", "agy"], max_pair_cycles=1,
                qa_policy=QaPolicy(max_fix_rounds=1, max_duration_secs=60, skip_audit=True, enable_quota_failover=True),
            )
            comms_3a = EventComms(l_3a)
            order_3a: list[str] = []
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_3a = resources.ResourceManager(l_3a)
                real_exec_3a = hflow_executor.HerdrFleetWorkerExecutor(spec_3a, ledger=l_3a, comms=comms_3a, resources=rm_3a)
                tracked_nav_handles: list[dict[str, Any]] = []

                class _QuotaPairExec:
                    def available_runners(self, readonly: bool = False):
                        return [
                            RunnerProfile("codex", "headless", "codex", "gpt-5", "openai", supports_readonly=True),
                            RunnerProfile("claude", "headless", "claude", "sonnet", "claude", supports_readonly=True),
                            RunnerProfile("agy", "headless", "agy", "gemini-4-pro", "gemini", supports_readonly=True),
                        ]
                    def create_worktree(self, repo_path: str, branch: str, *, source_dir: str, base_sha: str = ""):
                        return str(repo_3)
                    def spawn_worker(self, task):
                        h = {
                            "tid": f"t-{task.role}",
                            "task": task,
                            "telemetry_meta": {
                                "cli": task.runner,
                                "model_id": "gpt-5" if task.runner == "codex" else "sonnet",
                                "model_family": "openai" if task.runner == "codex" else "claude",
                            },
                        }
                        if task.role == "navigator":
                            tracked_nav_handles.append(h)
                            real_exec_3a._workers.append(h)
                        return h
                    def send_fix(self, handle, round_idx, defects, feedback_text):
                        return handle
                    def send_message(self, handle, message):
                        return True
                    def wait_worker(self, handle, timeout=60):
                        return {"ok": True, "subject_sha": base_sha}
                    def run_audit(self, work_dir, runner, *, depth="strict", subject_sha="", criteria=None, readonly=True):
                        order_3a.append(f"audit:{runner}")
                        if runner == "claude":
                            return {
                                "passed": False, "decision": "inconclusive",
                                "summary": "QUOTA_EXHAUSTED: usage limit reached",
                                "failure_domain": "quota_exhausted",
                                "telemetry_meta": {"cli": "claude", "model_id": "proxy/internal-prod", "model_family": "unknown"},
                            }
                        return {
                            "passed": False, "decision": "fail", "summary": "alt fail", "defects": ["d1"],
                            "model_family": "gemini",
                            "telemetry_meta": {"cli": "agy", "model_id": "gemini-4-pro", "model_family": "gemini"},
                        }
                    def cleanup_worker(self, handle, *, remove_worktree=False):
                        if handle in real_exec_3a._workers:
                            order_3a.append("stop_tracked_nav")
                            real_exec_3a._workers.remove(handle)
                        return {"ok": True, "errors": []}
                    def write_checkpoint(self, path, checkpoint):
                        Path(path).parent.mkdir(parents=True, exist_ok=True)
                        Path(path).write_text(json.dumps(checkpoint), encoding="utf-8")

                orch_3a = formations.FormationOrchestrator(
                    spec=spec_3a, executor=_QuotaPairExec(), ledger=l_3a, comms=comms_3a,
                    memory=SharedMemory(l_3a, comms_3a), resources=rm_3a, no_viz=True,
                )
                with mock.patch.object(orch_3a, "_navigator_response", return_value=None):
                    orch_3a.execute()

            self.assertEqual(len(tracked_nav_handles), 1)
            self.assertNotIn(tracked_nav_handles[0], real_exec_3a._workers)
            self.assertEqual(order_3a, ["audit:claude", "stop_tracked_nav", "audit:agy"])

            # (3b) Turn 1 headless fallback (`proxy/internal-prod`/`unknown`) -> Turn 2 persistent Claude Navigator pass
            #      must record `sonnet`/`claude` in `runner_telemetry` and exclude `claude` in `_qa_closeout`.
            l_3b = Ledger(db_path=root / "466e-3b.db")
            spec_3b = ExecutionSpec(
                task_id="task-466e-3b", project="demo", repo_path=str(repo_3),
                title="pair-turn2-persistent-restore", description="test", run_id="run-466e-3b",
                formation="pair", runners=["codex", "claude", "agy"], max_pair_cycles=2,
                verify_command="true",
                qa_policy=QaPolicy(max_fix_rounds=2, max_duration_secs=60, skip_audit=True),
            )
            comms_3b = EventComms(l_3b)
            closeout_excludes: list[set[str]] = []
            nav_handles_3b: list[dict[str, Any]] = []
            cleaned_handles_3b: list[dict[str, Any]] = []

            class _TwoTurnPairExec:
                def available_runners(self, readonly: bool = False):
                    return [
                        RunnerProfile("codex", "headless", "codex", "gpt-5", "openai", supports_readonly=True),
                        RunnerProfile("claude", "headless", "claude", "sonnet", "claude", supports_readonly=True),
                        RunnerProfile("agy", "headless", "agy", "gemini-4-pro", "gemini", supports_readonly=True),
                    ]
                def create_worktree(self, repo_path: str, branch: str, *, source_dir: str, base_sha: str = ""):
                    return str(repo_3)
                def spawn_worker(self, task):
                    h = {
                        "tid": f"t-{task.role}",
                        "telemetry_meta": {
                            "cli": task.runner,
                            "model_id": "gpt-5" if task.runner == "codex" else "sonnet",
                            "model_family": "openai" if task.runner == "codex" else "claude",
                        },
                    }
                    if task.role == "navigator":
                        nav_handles_3b.append(h)
                    return h
                def send_fix(self, handle, round_idx, defects, feedback_text):
                    return handle
                def send_message(self, handle, message):
                    return True
                def wait_worker(self, handle, timeout=60):
                    return {"ok": True, "subject_sha": base_sha}
                def run_verify(self, command, work_dir, *, subject_sha=""):
                    return {"status": "pass", "output_tail": "ok"}
                def run_audit(self, work_dir, runner, *, depth="strict", subject_sha="", criteria=None, readonly=True):
                    return {
                        "passed": False, "decision": "fail", "summary": "turn1 headless fail",
                        "defects": ["fix-1"], "model_family": "unknown",
                        "telemetry_meta": {"cli": "claude", "model_id": "proxy/internal-prod", "model_family": "unknown"},
                    }
                def cleanup_worker(self, handle, *, remove_worktree=False):
                    cleaned_handles_3b.append(handle)
                    return {"ok": True, "errors": []}
                def write_checkpoint(self, path, checkpoint):
                    Path(path).parent.mkdir(parents=True, exist_ok=True)
                    Path(path).write_text(json.dumps(checkpoint), encoding="utf-8")

            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_3b = resources.ResourceManager(l_3b)
                orch_3b = formations.FormationOrchestrator(
                    spec=spec_3b, executor=_TwoTurnPairExec(), ledger=l_3b, comms=comms_3b,
                    memory=SharedMemory(l_3b, comms_3b), resources=rm_3b, no_viz=True,
                )

                def _nav_resp(_nav, _drv, _dl, turn_num):
                    if turn_num == 1:
                        return None
                    return {"passed": True, "decision": "pass", "summary": "turn2 persistent pass"}

                def _capture_closeout(attempt, reviewers, *, context=None, exclude_families=(), require_known_family=False):
                    closeout_excludes.append(set(exclude_families))
                    return {"ok": True, "passed": True, "status": "completed"}

                with (
                    mock.patch.object(orch_3b, "_navigator_response", side_effect=_nav_resp),
                    mock.patch.object(orch_3b, "_qa_closeout", side_effect=_capture_closeout),
                ):
                    res_3b = orch_3b.execute()
                self.assertTrue(res_3b.get("passed"), res_3b)

            self.assertEqual(len(nav_handles_3b), 1)
            self.assertTrue(any(h is nav_handles_3b[0] for h in cleaned_handles_3b))
            self.assertEqual(closeout_excludes, [{"claude"}])
            with closing(sqlite3.connect(l_3b.db_path)) as conn:
                nav_rows_3b = conn.execute(
                    "SELECT runner_id, model_id, model_family FROM runner_telemetry WHERE role = 'navigator' ORDER BY id ASC"
                ).fetchall()
            self.assertGreaterEqual(len(nav_rows_3b), 1)
            self.assertEqual(nav_rows_3b[-1], ("claude", "sonnet", "claude"))
            self.assertTrue(all(row == ("claude", "sonnet", "claude") for row in nav_rows_3b), nav_rows_3b)

    def test_audit_vrd_79a1_seven_regressions(self):
        """Regression tests for all 7 P1 findings from blind audit vrd-79a182b45594."""
        from hflow import config_ui, executor_manifest, formations, model_stack, qa_closeout, resources, v1_driver
        from hflow import executor as hflow_executor
        from hflow.comms import EventComms
        from hflow.contracts import ExecutionSpec, QaPolicy, RunnerProfile
        from hflow.ledger import Ledger
        from hflow.memory import SharedMemory

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "HC_TERMINAL_ID": "",
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }

            # 1) Refreshed `ModelStack` instance + `config_ui._state` must NOT resurrect cleared Claude default `glm-5`.
            cat_file = hflow_home / "model-catalog.json"
            cfg_file = hflow_home / "config.json"
            cfg_file.write_text(json.dumps({"model_stack": {"slots": {"claude": {"family": "any"}}}}), encoding="utf-8")

            def _ver_only(cmd, **_kwargs):
                return subprocess.CompletedProcess(cmd, 0, stdout="1.0.0\n", stderr="")

            with mock.patch.dict(os.environ, {**clean_env, "ANTHROPIC_MODEL": "glm-5"}, clear=False):
                st_1 = model_stack.ModelStack(
                    catalog_file=cat_file,
                    which=lambda b: f"/bin/{b}" if b == "claude" else None,
                    run_cmd=_ver_only,
                )
                refreshed = st_1.catalog(refresh=True)
                self.assertIsNotNone(refreshed)
                self.assertEqual(refreshed.default_model_for("claude"), "glm-5")

            # Now clear live Claude config/env and reuse the SAME refreshed `st_1` instance + check `config_ui._state`.
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({}), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                after_cat = st_1.catalog(refresh=False)
                self.assertEqual(after_cat.default_model_for("claude"), "")
                self.assertTrue(all(not m.is_default for m in after_cat.models_for("claude")))
                self.assertEqual(st_1.raw_native_default("claude"), ("", ""))
                self.assertEqual(st_1.resolve_slot("claude", refresh=False).model_family, "unknown")
                # Also verify with empty model_flag on same refreshed stack.
                cfg_file.write_text(json.dumps({
                    "executors": {"claude": {"model_flag": ""}},
                    "model_stack": {"slots": {"claude": {"family": "any"}}},
                }), encoding="utf-8")
                self.assertEqual(st_1.resolve_slot("claude", refresh=False).model_family, "unknown")
                ui_state = config_ui._state(cfg_file, json.loads(cfg_file.read_text(encoding="utf-8")), None, refresh=False)
                cl_ui = next(row for row in ui_state["executors"] if row["id"] == "claude")
                self.assertEqual(cl_ui["default_model"], "")
                self.assertTrue(all(not m.get("is_default") for m in cl_ui["models"]))

            # 2) Codex `config.toml` default matching an existing `models_cache.json` entry must preserve `source="config"`
            #    so deleting `model` from `config.toml` clears the stale default on fresh `ModelStack()`.
            codex_home = fake_home / ".codex"
            (codex_home / "models_cache.json").write_text(
                json.dumps({"models": [{"slug": "glm-5", "display_name": "GLM-5", "visibility": "list"}]}),
                encoding="utf-8",
            )
            (codex_home / "config.toml").write_text('model = "glm-5"\n', encoding="utf-8")
            cfg_file.write_text(json.dumps({"model_stack": {"slots": {"codex": {"family": "any"}}}}), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                cx_entry = model_stack.discover_cli("codex", run_cmd=_ver_only, which=lambda b: f"/bin/{b}", env=os.environ)
                self.assertEqual(cx_entry.default_model, "glm-5")
                glm_m = next(m for m in cx_entry.models if m.model_id == "glm-5")
                self.assertTrue(glm_m.is_default)
                self.assertEqual(glm_m.source, "config")
                model_stack.save_catalog(model_stack.CatalogSnapshot(clis={"codex": cx_entry}))
                # Delete model from config.toml -> fresh ModelStack must NOT resurrect glm-5.
                (codex_home / "config.toml").write_text("", encoding="utf-8")
                st_2 = model_stack.ModelStack()
                self.assertEqual(st_2.raw_native_default("codex"), ("", ""))
                self.assertEqual(st_2.catalog(refresh=False).default_model_for("codex"), "")
                self.assertEqual(st_2.resolve_slot("codex", refresh=False).model_family, "unknown")

            # 3) Empty `model_flag=""` explicit entry (`codex:gpt-5`):
            #    (a) with `slots.codex.family="glm"` and unconfirmed native default -> `openai` (matches QA/headless/Herdr);
            #    (b) with provider restriction and unconfirmed native default -> `source="unavailable", score=0.0` + blocked everywhere.
            (codex_home / "models_cache.json").unlink(missing_ok=True)
            (codex_home / "config.toml").unlink(missing_ok=True)
            cat_file.unlink(missing_ok=True)
            l_3 = Ledger(db_path=root / "79a1-3.db")
            cfg_file.write_text(json.dumps({
                "executors": {"codex": {"model_flag": ""}},
                "model_stack": {"slots": {"codex": {"family": "glm"}}},
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_3a = model_stack.ModelStack()
                res_3a = st_3a.resolve_slot("codex:gpt-5", refresh=False)
                self.assertEqual(res_3a.source, "native")
                self.assertEqual(res_3a.model_family, "openai")
                self.assertEqual(qa_closeout.runner_family("codex:gpt-5", stack=st_3a), "openai")
                rm_3a = resources.ResourceManager(l_3)
                v3_t3a: dict[str, Any] = {}
                rm_3a.build_headless_cmd("codex:gpt-5", "go", telemetry_out=v3_t3a)
                self.assertEqual(v3_t3a["model_family"], "openai")
                v1_t3a: dict[str, Any] = {}
                v1_driver._interactive_runner_command("codex:gpt-5", "go", hflow_home, str(hflow_home), telemetry_out=v1_t3a, ledger_db=l_3.db_path)
                self.assertEqual(v1_t3a["model_family"], "openai")

            cfg_file.write_text(json.dumps({
                "executors": {"codex": {"model_flag": ""}},
                "model_stack": {"slots": {"codex": {"allow_providers": ["anthropic"]}}},
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_3b = model_stack.ModelStack()
                res_3b = st_3b.resolve_slot("codex:gpt-5", refresh=False)
                self.assertEqual(res_3b.source, "unavailable")
                self.assertEqual(res_3b.score, 0.0)
                rm_3b = resources.ResourceManager(l_3)
                self.assertIsNone(rm_3b._profile("codex:gpt-5"))
                with self.assertRaises(ValueError):
                    rm_3b.build_headless_cmd("codex:gpt-5", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("codex:gpt-5", "go", hflow_home, str(hflow_home), ledger_db=l_3.db_path)

            # 4) Explicit `grok:grok-4.7@500k` under empty `model_flag=""` and unconfirmed native default must fail closed everywhere.
            cfg_file.write_text(json.dumps({"executors": {"grok": {"model_flag": ""}}}), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_4 = model_stack.ModelStack()
                res_4 = st_4.resolve_slot("grok:grok-4.7@500k", refresh=False)
                self.assertEqual(res_4.source, "unavailable")
                self.assertEqual(res_4.score, 0.0)
                rm_4 = resources.ResourceManager(l_3)
                self.assertIsNone(rm_4._profile("grok:grok-4.7@500k"))
                with self.assertRaises(ValueError):
                    rm_4.build_headless_cmd("grok:grok-4.7@500k", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("grok:grok-4.7@500k", "go", hflow_home, str(hflow_home), ledger_db=l_3.db_path)

            # 5) Declarative local manifest with `"argv": {"model_flag": ""}` must preserve `""` (not revert to `"--model"`).
            cfg_file.write_text(json.dumps({}), encoding="utf-8")
            man_dir = hflow_home / "executors"
            man_dir.mkdir(exist_ok=True)
            manifest_payload = {"schema": 1, "cli": "codex", "argv": {"model_flag": ""}}
            self.assertEqual(executor_manifest.validate_manifest_dict(manifest_payload), [])
            (man_dir / "codex.json").write_text(json.dumps(manifest_payload), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                parsed_m = executor_manifest.get_executor_manifest("codex", hflow_home=hflow_home)
                self.assertIsNotNone(parsed_m)
                self.assertEqual(parsed_m.argv.model_flag, "")
                self.assertEqual(model_stack.ModelStack().executors()["codex"]["model_flag"], "")
                cmd_5 = resources.ResourceManager(l_3).build_headless_cmd("codex:gpt-5", "go")
                self.assertNotIn("--model", cmd_5)
                self.assertNotIn("gpt-5", cmd_5)
            (man_dir / "codex.json").unlink()

            # 6) L2 smoke on empty `model_flag=""` executor must NOT re-inject `--model gpt-5`:
            #    host mode verifies native launch without `--model`; shadow mode fails closed (cannot verify in empty CODEX_HOME).
            (codex_home / "config.toml").write_text('model = "gpt-5"\n', encoding="utf-8")
            cfg_file.write_text(json.dumps({"executors": {"codex": {"model_flag": ""}}}), encoding="utf-8")
            captured_smoke_cmds: list[list[str]] = []

            def _fake_smoke_run(cmd, **_kwargs):
                captured_smoke_cmds.append([str(c) for c in cmd])
                prompt_text = str(cmd[-1])
                token = prompt_text.rsplit(":", 1)[-1].strip()
                out = json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": token}}) + "\n"
                return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

            with (
                mock.patch.dict(os.environ, clean_env, clear=False),
                mock.patch("hflow.resources.shutil.which", return_value="/bin/codex"),
            ):
                smoke_res = selftest._run_live_smoke(
                    {"codex": {"installed": True, "healthy": True, "path": "/bin/codex"}},
                    smoke_runner="codex",
                    ledger=l_3,
                    record_incidents_flag=False,
                    run_cmd=_fake_smoke_run,
                    sandbox_mode="host",
                    custom_run_cmd=True,
                )
            self.assertEqual(smoke_res.status, "PASS", smoke_res)
            self.assertEqual(len(captured_smoke_cmds), 1)
            self.assertNotIn("--model", captured_smoke_cmds[0])
            self.assertNotIn("gpt-5", captured_smoke_cmds[0])

            # 7) Pair `_reconcile_navigator_for_driver` must FAIL CLOSED when stopping previous persistent Navigator fails
            #    (never spawning replacement `agy` and never entering passing closeout while old Claude stays in `_workers`).
            (codex_home / "config.toml").unlink(missing_ok=True)
            (fake_home / ".claude" / "settings.json").write_text(json.dumps({"model": "sonnet"}), encoding="utf-8")
            cfg_file.write_text(json.dumps({}), encoding="utf-8")
            repo_7 = root / "repo-pair-79a1"
            repo_7.mkdir()
            subprocess.run(["git", "init", "-q"], cwd=repo_7, check=True)
            subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo_7, check=True)
            subprocess.run(["git", "config", "user.name", "Test"], cwd=repo_7, check=True)
            (repo_7 / "a.txt").write_text("v1\n", encoding="utf-8")
            subprocess.run(["git", "add", "a.txt"], cwd=repo_7, check=True)
            subprocess.run(["git", "commit", "-qm", "init"], cwd=repo_7, check=True)
            base_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_7, text=True).strip()

            l_7 = Ledger(db_path=root / "79a1-7.db")
            spec_7 = ExecutionSpec(
                task_id="task-79a1-7", project="demo", repo_path=str(repo_7),
                title="pair-reconcile-teardown-fail", description="test", run_id="run-79a1-7",
                formation="pair", runners=["omp", "claude", "agy"], max_pair_cycles=2,
                verify_command="true",
                qa_policy=QaPolicy(max_fix_rounds=1, max_duration_secs=60, skip_audit=True),
            )
            comms_7 = EventComms(l_7)
            spawned_roles_runners: list[tuple[str, str]] = []
            closeout_called: list[bool] = []
            with mock.patch.dict(os.environ, clean_env, clear=False):
                rm_7 = resources.ResourceManager(l_7)
                real_exec_7 = hflow_executor.HerdrFleetWorkerExecutor(spec_7, ledger=l_7, comms=comms_7, resources=rm_7)
                driver_spawn_count = [0]

                class _TeardownFailPairExec:
                    def available_runners(self, readonly: bool = False):
                        return [
                            RunnerProfile("omp", "headless", "omp", "gw/gpt-5", "openai", supports_readonly=True),
                            RunnerProfile("claude", "headless", "claude", "sonnet", "claude", supports_readonly=True),
                            RunnerProfile("agy", "headless", "agy", "gemini-4-pro", "gemini", supports_readonly=True),
                        ]
                    def create_worktree(self, repo_path: str, branch: str, *, source_dir: str, base_sha: str = ""):
                        return str(repo_7)
                    def spawn_worker(self, task):
                        spawned_roles_runners.append((task.role, task.runner))
                        if task.role == "driver":
                            driver_spawn_count[0] += 1
                            fam = "openai" if driver_spawn_count[0] == 1 else "claude"
                            mid = "gw/gpt-5" if fam == "openai" else "gw/claude-opus"
                            return {"tid": f"t-drv-{driver_spawn_count[0]}", "telemetry_meta": {"cli": "omp", "model_id": mid, "model_family": fam}}
                        h = {"tid": f"t-nav-{task.runner}", "telemetry_meta": {"cli": task.runner, "model_id": "sonnet", "model_family": "claude"}}
                        real_exec_7._workers.append(h)
                        return h
                    def send_fix(self, handle, round_idx, defects, feedback_text):
                        # Turn 2 Driver re-spawns and lands on `claude` family (colliding with persistent Claude Navigator!).
                        driver_spawn_count[0] += 1
                        return {"tid": f"t-drv-{driver_spawn_count[0]}", "telemetry_meta": {"cli": "omp", "model_id": "gw/claude-opus", "model_family": "claude"}}
                    def send_message(self, handle, message):
                        return True
                    def wait_worker(self, handle, timeout=60):
                        return {"ok": True, "subject_sha": base_sha}
                    def run_verify(self, command, work_dir, *, subject_sha=""):
                        return {"status": "pass", "output_tail": "ok"}
                    def run_audit(self, work_dir, runner, *, depth="strict", subject_sha="", criteria=None, readonly=True):
                        return {
                            "passed": False, "decision": "fail", "summary": "turn1 fail",
                            "defects": ["d1"], "model_family": "unknown",
                            "telemetry_meta": {"cli": "claude", "model_id": "proxy/internal-prod", "model_family": "unknown"},
                        }
                    def cleanup_worker(self, handle, *, remove_worktree=False):
                        if handle in real_exec_7._workers:
                            # Simulate failure to stop the live persistent Claude Navigator!
                            return {"ok": False, "errors": ["process refused to stop"]}
                        return {"ok": True, "errors": []}
                    def write_checkpoint(self, path, checkpoint):
                        Path(path).parent.mkdir(parents=True, exist_ok=True)
                        Path(path).write_text(json.dumps(checkpoint), encoding="utf-8")

                orch_7 = formations.FormationOrchestrator(
                    spec=spec_7, executor=_TeardownFailPairExec(), ledger=l_7, comms=comms_7,
                    memory=SharedMemory(l_7, comms_7), resources=rm_7, no_viz=True,
                )
                with (
                    mock.patch.object(orch_7, "_navigator_response", return_value=None),
                    mock.patch.object(orch_7, "_qa_closeout", side_effect=lambda *a, **kw: closeout_called.append(True)),
                ):
                    res_7 = orch_7.execute()

            self.assertFalse(res_7.get("passed"))
            self.assertEqual(res_7.get("status"), "blocked")
            self.assertEqual(res_7.get("detail"), "navigator_teardown_failed")
            self.assertEqual(closeout_called, [])
            self.assertNotIn(("navigator", "agy"), spawned_roles_runners)
            self.assertEqual(len(real_exec_7._workers), 1)
            nav_attempts_7 = [a for a in l_7.list_attempts("run-79a1-7") if a["role"] == "navigator"]
            self.assertEqual(len(nav_attempts_7), 1)
            self.assertEqual(nav_attempts_7[0]["status"], "failed")

    def test_audit_vrd_3bc6_four_regressions(self):
        """Regression tests for all 4 P1 findings from blind audit vrd-3bc60a593dda."""
        from hflow import config_ui, model_stack, qa_closeout, resources, v1_driver
        from hflow.ledger import Ledger

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            cfg_file = hflow_home / "config.json"
            cat_file = hflow_home / "model-catalog.json"
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "HC_TERMINAL_ID": "",
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
            }
            ledger = Ledger(db_path=root / "3bc6.db")

            # 1) Legacy Codex snapshot (from older hflow where models_cache entry kept source="models_cache")
            #    must clear stale default when config.toml no longer sets `model`, including under provider gate & config_ui.
            legacy_codex_cat = model_stack.CatalogSnapshot(
                clis={
                    "codex": model_stack.CliCatalogEntry(
                        binary="codex",
                        ok=True,
                        default_model="glm-5",
                        models=[
                            model_stack.DiscoveredModel(
                                cli="codex", model_id="glm-5", family="glm", provider="zhipu",
                                is_default=True, source="models_cache",
                            )
                        ],
                    )
                }
            )
            (fake_home / ".codex" / "config.toml").write_text("", encoding="utf-8")
            cfg_file.write_text(json.dumps({
                "executors": {"codex": {"model_flag": ""}},
                "model_stack": {"slots": {"codex": {"allow_providers": ["zhipu"]}}},
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(legacy_codex_cat, path=cat_file)
                st_1 = model_stack.ModelStack(catalog_file=cat_file)
                self.assertEqual(st_1.raw_native_default("codex"), ("", ""))
                self.assertEqual(st_1.catalog(refresh=False).default_model_for("codex"), "")
                self.assertTrue(all(not m.is_default for m in st_1.catalog(refresh=False).models_for("codex")))
                res_1 = st_1.resolve_slot("codex", refresh=False)
                self.assertEqual(res_1.source, "unavailable")
                rm_1 = resources.ResourceManager(ledger)
                self.assertIsNone(rm_1._profile("codex"))
                with self.assertRaises(ValueError):
                    rm_1.build_headless_cmd("codex", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("codex", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path)
                ui_state = config_ui._state(cfg_file, json.loads(cfg_file.read_text(encoding="utf-8")), None, refresh=False)
                cx_ui = next(row for row in ui_state["executors"] if row["id"] == "codex")
                self.assertEqual(cx_ui["default_model"], "")
                self.assertTrue(all(not m.get("is_default") for m in cx_ui["models"]))

            # 2) Claude refreshed with ANTHROPIC_MODEL=glm-5 then cleared must reset cached `config_alias`
            #    rolling aliases back to `claude` so resolve_slot("claude") & resolve_slot("claude:sonnet") agree with QA/headless/Herdr.
            def _ver_only(cmd, **_kwargs):
                return subprocess.CompletedProcess(cmd, 0, stdout="1.0.0\n", stderr="")

            cfg_file.write_text(json.dumps({}), encoding="utf-8")
            with mock.patch.dict(os.environ, {**clean_env, "ANTHROPIC_MODEL": "glm-5"}, clear=False):
                st_2 = model_stack.ModelStack(
                    catalog_file=cat_file,
                    which=lambda b: f"/bin/{b}" if b == "claude" else None,
                    run_cmd=_ver_only,
                )
                refreshed_2 = st_2.catalog(refresh=True)
                self.assertEqual(refreshed_2.default_model_for("claude"), "glm-5")
                sonnet_before = next(m for m in refreshed_2.models_for("claude") if m.model_id == "sonnet")
                self.assertEqual(sonnet_before.family, "glm")
                self.assertEqual(sonnet_before.source, "config_alias")

            (fake_home / ".claude" / "settings.json").write_text(json.dumps({}), encoding="utf-8")
            for mode_name, cfg_obj in (
                ("empty-flag", {"executors": {"claude": {"model_flag": ""}}}),
                ("normal-flag", {}),
            ):
                cfg_file.write_text(json.dumps(cfg_obj), encoding="utf-8")
                with mock.patch.dict(os.environ, clean_env, clear=False):
                    for stack_label, st_cur in (("refreshed", st_2), ("fresh", model_stack.ModelStack(catalog_file=cat_file))):
                        label = f"{mode_name}/{stack_label}"
                        self.assertEqual(st_cur.resolve_slot("claude", refresh=False).model_family, "claude", label)
                        self.assertEqual(st_cur.resolve_slot("claude:sonnet", refresh=False).model_family, "claude", label)
                        self.assertEqual(qa_closeout.runner_family("claude", stack=st_cur), "claude", label)
                        self.assertEqual(qa_closeout.runner_family("claude:sonnet", stack=st_cur), "claude", label)
                    rm_2 = resources.ResourceManager(ledger)
                    self.assertEqual(rm_2._profile("claude").model_family, "claude", mode_name)
                    v3_t2: dict[str, Any] = {}
                    rm_2.build_headless_cmd("claude", "go", telemetry_out=v3_t2)
                    self.assertEqual(v3_t2["model_family"], "claude", mode_name)
                    v1_t2: dict[str, Any] = {}
                    v1_driver._interactive_runner_command("claude", "go", hflow_home, str(hflow_home), telemetry_out=v1_t2, ledger_db=ledger.db_path)
                    self.assertEqual(v1_t2["model_family"], "claude", mode_name)

            # 3) OMP under empty `model_flag=""` uses shared flag-less native resolution:
            #    (a) native default `openai/gpt-5` makes `omp:grok-4.7` resolve to `openai` everywhere;
            #    (b) unconfirmed native default + `global_exclude_patterns` rejects `omp` in resolve_slot & _profile too.
            omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        default_model="openai/gpt-5",
                        models=[
                            model_stack.parse_model_attributes("omp", "openai/gpt-5", is_default=True),
                            model_stack.parse_model_attributes("omp", "xai/grok-4.7"),
                        ],
                    )
                }
            )
            cfg_file.write_text(json.dumps({"executors": {"omp": {"model_flag": ""}}}), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                model_stack.save_catalog(omp_cat, path=cat_file)
                st_3a = model_stack.ModelStack(catalog_file=cat_file)
                res_3a = st_3a.resolve_slot("omp:grok-4.7", refresh=False)
                self.assertEqual(res_3a.source, "native")
                self.assertEqual(res_3a.model_id, "")
                self.assertEqual(res_3a.effective_model, "openai/gpt-5")
                self.assertEqual(res_3a.model_family, "openai")
                self.assertEqual(qa_closeout.runner_family("omp:grok-4.7", stack=st_3a), "openai")
                rm_3a = resources.ResourceManager(ledger)
                self.assertEqual(rm_3a._profile("omp:grok-4.7").model_family, "openai")
                v3_t3a: dict[str, Any] = {}
                cmd_3a = rm_3a.build_headless_cmd("omp:grok-4.7", "go", telemetry_out=v3_t3a)
                self.assertNotIn("grok-4.7", cmd_3a)
                self.assertEqual(v3_t3a["model_family"], "openai")
                v1_t3a: dict[str, Any] = {}
                v1_cmd_3a = v1_driver._interactive_runner_command("omp:grok-4.7", "go", hflow_home, str(hflow_home), telemetry_out=v1_t3a, ledger_db=ledger.db_path)
                self.assertNotIn("grok-4.7", v1_cmd_3a)
                self.assertEqual(v1_t3a["model_family"], "openai")

            cat_file.unlink(missing_ok=True)
            cfg_file.write_text(json.dumps({
                "executors": {"omp": {"model_flag": ""}},
                "model_stack": {"global_exclude_patterns": ["*bad*"]},
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_3b = model_stack.ModelStack(catalog_file=cat_file)
                res_3b = st_3b.resolve_slot("omp", refresh=False)
                self.assertEqual(res_3b.source, "unavailable")
                self.assertEqual(res_3b.score, 0.0)
                rm_3b = resources.ResourceManager(ledger)
                self.assertIsNone(rm_3b._profile("omp"))
                with self.assertRaises(ValueError):
                    rm_3b.build_headless_cmd("omp", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path)

            # 4) L2 shadow smoke on empty `model_flag=""` Codex must FAIL CLOSED without running an unconfirmed model:
            #    both with no smoke_model in shadow mode AND with explicit `smoke_model="gpt-5.2"` in shadow or host mode.
            (fake_home / ".codex" / "config.toml").write_text('model = "gpt-5"\n', encoding="utf-8")
            cfg_file.write_text(json.dumps({"executors": {"codex": {"model_flag": ""}}}), encoding="utf-8")
            run_calls_4: list[list[str]] = []

            def _should_not_run(cmd, **_kwargs):
                run_calls_4.append([str(c) for c in cmd])
                prompt_text = str(cmd[-1])
                token = prompt_text.rsplit(":", 1)[-1].strip()
                out = json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": token}}) + "\n"
                return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

            with (
                mock.patch.dict(os.environ, clean_env, clear=False),
                mock.patch("hflow.resources.shutil.which", return_value="/bin/codex"),
            ):
                for s_mode, s_model in (
                    ("shadow", None),
                    ("shadow", "gpt-5.2"),
                    ("host", "gpt-5.2"),
                ):
                    chk = selftest._run_live_smoke(
                        {"codex": {"installed": True, "healthy": True, "path": "/bin/codex"}},
                        smoke_runner="codex",
                        smoke_model=s_model,
                        ledger=ledger,
                        record_incidents_flag=False,
                        run_cmd=_should_not_run,
                        sandbox_mode=s_mode,
                        custom_run_cmd=True,
                    )
                    self.assertEqual(chk.status, "FAIL", f"{s_mode}/{s_model}: {chk}")
                    self.assertEqual(chk.failure_domain, "policy_blocked", f"{s_mode}/{s_model}: {chk}")
            self.assertEqual(run_calls_4, [])

    def test_audit_vrd_5750_two_regressions(self):
        """Regression tests for both P1 findings from blind audit vrd-57502eb0eca1."""
        from hflow import model_stack, resources, v1_driver
        from hflow.ledger import Ledger

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            cfg_file = hflow_home / "config.json"
            cat_file = hflow_home / "model-catalog.json"
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "HC_TERMINAL_ID": "",
                "ANTHROPIC_MODEL": "",
            }
            ledger = Ledger(db_path=root / "5750.db")

            # 1) OMP partial refresh marks `snapshot_unconfirmed=True` while preserving cached `openai/gpt-5` default;
            #    flag-less launch under `global_exclude_patterns=["*grok*"]` must NOT treat the unconfirmed default as verified.
            old_omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        default_model="openai/gpt-5",
                        models=[
                            model_stack.parse_model_attributes("omp", "openai/gpt-5", is_default=True),
                        ],
                    )
                }
            )
            model_stack.save_catalog(old_omp_cat, path=cat_file)

            def _partial_omp_run(cmd, **_kwargs):
                if list(cmd)[1:] == ["--version"]:
                    return subprocess.CompletedProcess(cmd, 0, stdout="omp 1.0.0\n", stderr="")
                return subprocess.CompletedProcess(
                    cmd, 0,
                    stdout=json.dumps({"models": [{"selector": "xai/grok-4.7"}]}),
                    stderr="",
                )

            with mock.patch.dict(os.environ, clean_env, clear=False):
                refreshed = model_stack.refresh_catalog(
                    clis=["omp"], path=cat_file, run_cmd=_partial_omp_run, which=lambda b: f"/bin/{b}", env=os.environ,
                )
                omp_entry = refreshed.cli_entry("omp")
                self.assertIsNotNone(omp_entry)
                self.assertTrue(omp_entry.snapshot_unconfirmed)
                self.assertEqual(omp_entry.default_model, "openai/gpt-5")

                cfg_file.write_text(json.dumps({
                    "executors": {"omp": {"model_flag": ""}},
                    "model_stack": {"global_exclude_patterns": ["*grok*"]},
                }), encoding="utf-8")
                st_1 = model_stack.ModelStack(catalog_file=cat_file)
                self.assertEqual(st_1.raw_native_default("omp"), ("", ""))
                res_1 = st_1.resolve_slot("omp", refresh=False)
                self.assertEqual(res_1.source, "unavailable")
                self.assertEqual(res_1.score, 0.0)
                rm_1 = resources.ResourceManager(ledger)
                self.assertIsNone(rm_1._profile("omp"))
                with self.assertRaises(ValueError):
                    rm_1.build_headless_cmd("omp", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path)

            # 2) Custom or provider-governed OMP slots with explicit suffix (e.g. `omp-custom:gpt-5`, `omp-glm:gpt-5`)
            #    must NOT bypass the empty `model_flag` gate in resolve_slot, _profile, headless, or Herdr.
            confirmed_omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        snapshot_unconfirmed=False,
                        default_model="openai/gpt-5",
                        models=[
                            model_stack.parse_model_attributes("omp", "openai/gpt-5", is_default=True),
                        ],
                    )
                }
            )
            model_stack.save_catalog(confirmed_omp_cat, path=cat_file)
            cfg_file.write_text(json.dumps({
                "executors": {"omp": {"model_flag": ""}},
                "model_stack": {
                    "slots": {
                        "omp-custom": {"cli": "omp", "allow_providers": ["openai"]},
                        "omp-glm": {"cli": "omp", "allow_providers": ["openai"]},
                    }
                },
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_2 = model_stack.ModelStack(catalog_file=cat_file)
                rm_2 = resources.ResourceManager(ledger)
                for spec in ("omp-custom", "omp-custom:gpt-5", "omp-glm", "omp-glm:gpt-5"):
                    res_2 = st_2.resolve_slot(spec, refresh=False)
                    self.assertEqual(res_2.source, "unavailable", spec)
                    self.assertEqual(res_2.score, 0.0, spec)
                    self.assertIsNone(rm_2._profile(spec), spec)
                    with self.assertRaises(ValueError, msg=spec):
                        rm_2.build_headless_cmd(spec, "go")
                    with self.assertRaises(ValueError, msg=spec):
                        v1_driver._interactive_runner_command(spec, "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path)

    def test_audit_vrd_0db4_three_regressions(self):
        """Regression tests for all 3 P1 findings from blind audit vrd-0db40fc8a66c."""
        from hflow import model_stack, resources, v1_driver
        from hflow.contracts import RunnerHealth
        from hflow.ledger import Ledger

        with TemporaryDirectory() as tmp, _isolated_cli_home() as fake_home:
            root = Path(tmp)
            hflow_home = root / "hflow-home"
            hflow_home.mkdir()
            cfg_file = hflow_home / "config.json"
            cat_file = hflow_home / "model-catalog.json"
            clean_env = {
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "HC_TERMINAL_ID": "",
                "ANTHROPIC_MODEL": "",
            }
            ledger = Ledger(db_path=root / "0db4.db")

            # 1) OMP partial refresh (`snapshot_unconfirmed=True`) with default `model_flag="--model"`:
            #    bare `omp` omits `--model` and must NOT backfill un-sent `xai/grok-4.7` into backoff or telemetry.
            partial_omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        snapshot_unconfirmed=True,
                        default_model="openai/gpt-5",
                        models=[
                            model_stack.parse_model_attributes("omp", "xai/grok-4.7"),
                            model_stack.parse_model_attributes("omp", "openai/gpt-5", is_default=False),
                        ],
                    )
                }
            )
            model_stack.save_catalog(partial_omp_cat, path=cat_file)
            cfg_file.write_text(json.dumps({}), encoding="utf-8")
            ledger.upsert_runner_health(
                RunnerHealth(
                    runner_id="omp:xai/grok-4.7",
                    host_id="local",
                    status="blocked",
                    failure_domain="quota_exhausted",
                    reason="grok quota exhausted",
                    checked_at=time.time(),
                    retry_after=time.time() + 1800.0,
                )
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                v1_t1: dict[str, Any] = {}
                v1_cmd1 = v1_driver._interactive_runner_command(
                    "omp", "go", hflow_home, str(hflow_home), telemetry_out=v1_t1, ledger_db=ledger.db_path,
                )
                self.assertNotIn("--model", v1_cmd1)
                self.assertNotIn("xai/grok-4.7", v1_cmd1)
                self.assertEqual(v1_t1["model_id"], "")

            # 2) `extra_args` / `headless_args` smuggling `--model xai/grok-4.7` (or Codex `-c model=...`)
            #    must be blocked across resolve_slot, _profile, probe, headless, and Herdr.
            confirmed_omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        snapshot_unconfirmed=False,
                        default_model="openai/gpt-5",
                        models=[
                            model_stack.parse_model_attributes("omp", "openai/gpt-5", is_default=True),
                        ],
                    )
                }
            )
            model_stack.save_catalog(confirmed_omp_cat, path=cat_file)
            cfg_file.write_text(json.dumps({
                "executors": {
                    "omp": {"model_flag": "", "extra_args": ["--model", "xai/grok-4.7"]},
                    "codex": {"extra_args": ["-c", "model=gpt-5"]},
                },
                "model_stack": {"global_exclude_patterns": ["*grok*"]},
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_2 = model_stack.ModelStack(catalog_file=cat_file)
                self.assertEqual(st_2.resolve_slot("omp", refresh=False).source, "unavailable")
                self.assertEqual(st_2.resolve_slot("codex", refresh=False).source, "unavailable")
                rm_2 = resources.ResourceManager(ledger)
                self.assertIsNone(rm_2._profile("omp"))
                self.assertIsNone(rm_2._profile("codex"))
                self.assertEqual(rm_2.probe_runner_health("omp").status, "blocked")
                self.assertEqual(rm_2.probe_runner_health("codex").status, "blocked")
                with self.assertRaises(ValueError):
                    rm_2.build_headless_cmd("omp", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path)
                with self.assertRaises(ValueError):
                    rm_2.build_headless_cmd("codex", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("codex", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path)

            # 3) Confirmed, provider-compliant OMP `policy="native"` slot (`model_flag="--model"`)
            #    must be admitted identically by resolve_runner_model, Herdr, and headless.
            cfg_file.write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "omp": {"cli": "omp", "policy": "native", "allow_providers": ["openai"]},
                    }
                },
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_3 = model_stack.ModelStack(catalog_file=cat_file)
                res_3 = st_3.resolve_slot("omp", refresh=False)
                self.assertEqual(res_3.source, "native")
                self.assertEqual(res_3.model_id, "")
                self.assertEqual(res_3.effective_model, "openai/gpt-5")
                self.assertEqual(v1_driver.resolve_runner_model(st_3, "omp"), "")
                v1_t3: dict[str, Any] = {}
                v1_cmd3 = v1_driver._interactive_runner_command(
                    "omp", "go", hflow_home, str(hflow_home), telemetry_out=v1_t3, ledger_db=ledger.db_path,
                )
                self.assertNotIn("--model", v1_cmd3)
                self.assertEqual(v1_t3["model_id"], "openai/gpt-5")
                self.assertEqual(v1_t3["model_family"], "openai")
                rm_3 = resources.ResourceManager(ledger)
                v3_cmd3 = rm_3.build_headless_cmd("omp", "go")
                self.assertNotIn("--model", v3_cmd3)

            # Negative check: disallowed provider on OMP `policy="native"` is still rejected everywhere.
            cfg_file.write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "omp": {"cli": "omp", "policy": "native", "allow_providers": ["anthropic"]},
                    }
                },
            }), encoding="utf-8")
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_3n = model_stack.ModelStack(catalog_file=cat_file)
                self.assertEqual(st_3n.resolve_slot("omp", refresh=False).source, "unavailable")
                with self.assertRaises(ValueError):
                    v1_driver.resolve_runner_model(st_3n, "omp")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path)

    def test_audit_vrd_a934_four_regressions(self) -> None:
        """Regression tests for vrd-a934a56c3e7e:
        1) Bare OMP under partial refresh must not leak un-sent candidate `quota_bucket` into launch telemetry.
        2) Compact short flags (`-m<val>`, `-c<val>`) and split `[headless_args, extra_args]` (`-c` + `model=...`)
           must be blocked across resolve_slot, _profile, probe, headless, and Herdr.
        3) Local executor manifest `argv.headless`/`argv.readonly` smuggling `--model audit-sentinel` must be
           rejected during manifest validation AND blocked by defense-in-depth if combined/injected.
        4) Custom OMP `policy="native"` slot without provider filter (e.g. `omp-research`) under partial refresh
           must be rejected consistently across resolve_slot, resolve_runner_model, Herdr, _profile, probe, and headless.
        """
        from hflow import executor_manifest, model_stack, resources, v1_driver
        from hflow.ledger import Ledger, RunnerHealth
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_home = root / "home"
            fake_home.mkdir()
            hflow_home = root / "hflow"
            hflow_home.mkdir()
            cat_file = hflow_home / "model-catalog.json"
            cfg_file = hflow_home / "config.json"
            ledger = Ledger(db_path=root / "vrd-a934.db")
            clean_env = {
                "HOME": str(fake_home),
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
                "HFLOW_MODEL_OVERRIDES": "",
                "HFLOW_AGY_MODEL": "",
            }

            # 1) Bare OMP under partial refresh: swapping un-sent catalog candidate `xai/grok-4.7` <-> `gateway/xai/grok-4.7`
            #    must NEVER leak `omp:xai` or `omp:gateway` into `telemetry_out["quota_bucket"]`.
            cfg_file.write_text(json.dumps({}), encoding="utf-8")
            observed_buckets: list[str] = []
            for candidate_id in ("xai/grok-4.7", "gateway/xai/grok-4.7"):
                partial_cat = model_stack.CatalogSnapshot(
                    clis={
                        "omp": model_stack.CliCatalogEntry(
                            binary="omp",
                            ok=True,
                            snapshot_unconfirmed=True,
                            default_model="openai/gpt-5",
                            models=[model_stack.parse_model_attributes("omp", candidate_id)],
                        )
                    }
                )
                model_stack.save_catalog(partial_cat, path=cat_file)
                with mock.patch.dict(os.environ, clean_env, clear=False):
                    v1_t: dict[str, Any] = {}
                    v1_cmd = v1_driver._interactive_runner_command(
                        "omp", "go", hflow_home, str(hflow_home), telemetry_out=v1_t, ledger_db=ledger.db_path,
                    )
                    self.assertNotIn("--model", v1_cmd)
                    self.assertEqual(v1_t["model_id"], "")
                    self.assertNotIn(v1_t["quota_bucket"], ("omp:xai", "omp:gateway"))
                    observed_buckets.append(v1_t["quota_bucket"])
            self.assertEqual(observed_buckets[0], observed_buckets[1])
            # Also confirm: when OMP catalog confirms `default_model="openai/gpt-5"`, bare OMP reports `omp:openai`,
            # NOT the un-sent candidate `xai/grok-4.7`'s `omp:xai` bucket.
            confirmed_bare_omp = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        snapshot_unconfirmed=False,
                        default_model="openai/gpt-5",
                        models=[
                            model_stack.parse_model_attributes("omp", "xai/grok-4.7"),
                            model_stack.parse_model_attributes("omp", "openai/gpt-5", is_default=True),
                        ],
                    )
                }
            )
            model_stack.save_catalog(confirmed_bare_omp, path=cat_file)
            with mock.patch.dict(os.environ, clean_env, clear=False):
                v1_t_conf: dict[str, Any] = {}
                v1_cmd_conf = v1_driver._interactive_runner_command(
                    "omp", "go", hflow_home, str(hflow_home), telemetry_out=v1_t_conf, ledger_db=ledger.db_path,
                )
                self.assertNotIn("--model", v1_cmd_conf)
                self.assertEqual(v1_t_conf["model_id"], "openai/gpt-5")
                self.assertEqual(v1_t_conf["quota_bucket"], "omp:openai")

            # 2) Compact short flags (`-maudit-sentinel`, `-cmodel=audit-sentinel`) and split
            #    `headless_args=[..., "-c"]` + `extra_args=["model=audit-sentinel"]` on Codex must be blocked.
            codex_cat = model_stack.CatalogSnapshot(
                clis={
                    "codex": model_stack.CliCatalogEntry(
                        binary="codex",
                        ok=True,
                        snapshot_unconfirmed=False,
                        default_model="gpt-6.2-sol",
                        models=[model_stack.parse_model_attributes("codex", "gpt-6.2-sol", is_default=True)],
                    )
                }
            )
            model_stack.save_catalog(codex_cat, path=cat_file)
            smuggle_configs = (
                {"executors": {"codex": {"extra_args": ["-maudit-sentinel"]}}},
                {"executors": {"codex": {"extra_args": ["-cmodel=audit-sentinel"]}}},
                {
                    "executors": {
                        "codex": {
                            "headless_args": ["--sandbox", "workspace-write", "--json", "-c"],
                            "extra_args": ["model=audit-sentinel"],
                        }
                    }
                },
            )
            for idx, cfg_payload in enumerate(smuggle_configs):
                with self.subTest(smuggle_case=idx):
                    cfg_file.write_text(json.dumps(cfg_payload), encoding="utf-8")
                    with mock.patch.dict(os.environ, clean_env, clear=False):
                        st_2 = model_stack.ModelStack(catalog_file=cat_file)
                        self.assertEqual(st_2.resolve_slot("codex", refresh=False).source, "unavailable")
                        rm_2 = resources.ResourceManager(ledger)
                        self.assertIsNone(rm_2._profile("codex"))
                        self.assertEqual(rm_2.probe_runner_health("codex", force=True).status, "blocked")
                        with self.assertRaises(ValueError):
                            rm_2.build_headless_cmd("codex", "go")
                        with self.assertRaises(ValueError):
                            v1_driver._interactive_runner_command(
                                "codex", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path,
                            )

            # 3) Local executor manifest `codex.json` smuggling `--model audit-sentinel` in `argv.headless`/`argv.readonly`:
            #    (a) Rejected by manifest validation & never loaded into commands;
            #    (b) Even if a manifest carries a custom config-overlaid model flag, defense-in-depth blocks execution.
            cfg_file.write_text(json.dumps({}), encoding="utf-8")
            exec_dir = hflow_home / "executors"
            exec_dir.mkdir(exist_ok=True)
            manifest_path = exec_dir / "codex.json"
            manifest_path.write_text(
                json.dumps({
                    "cli": "codex",
                    "argv": {
                        "headless": ["--model", "audit-sentinel"],
                        "readonly": ["--model", "audit-sentinel"],
                    },
                }),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                diags = executor_manifest.load_executor_manifest_diagnostics(hflow_home=hflow_home)
                self.assertTrue(any("codex.json" in d and "argv.headless" in d for d in diags), diags)
                self.assertEqual(executor_manifest.get_executor_manifest("codex", hflow_home=hflow_home).source, "builtin")
                rm_3a = resources.ResourceManager(ledger)
                cmd_rw = rm_3a.build_headless_cmd("codex", "go", readonly=False)
                cmd_ro = rm_3a.build_headless_cmd("codex", "go", readonly=True)
                self.assertNotIn("audit-sentinel", cmd_rw)
                self.assertNotIn("audit-sentinel", cmd_ro)
                self.assertNotIn("--model", cmd_rw)
                self.assertNotIn("--model", cmd_ro)

            # Defense-in-depth: manifest uses custom flag `--custom-m` that config.json later designates as `model_flag`.
            manifest_path.write_text(
                json.dumps({
                    "cli": "codex",
                    "argv": {
                        "headless": ["--custom-m", "audit-sentinel"],
                        "readonly": ["--custom-m", "audit-sentinel"],
                    },
                }),
                encoding="utf-8",
            )
            cfg_file.write_text(
                json.dumps({"executors": {"codex": {"model_flag": "--custom-m"}}}),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_3b = model_stack.ModelStack(catalog_file=cat_file)
                self.assertEqual(st_3b.resolve_slot("codex", refresh=False).source, "unavailable")
                rm_3b = resources.ResourceManager(ledger)
                self.assertIsNone(rm_3b._profile("codex"))
                self.assertEqual(rm_3b.probe_runner_health("codex", force=True).status, "blocked")
                with self.assertRaises(ValueError):
                    rm_3b.build_headless_cmd("codex", "go", readonly=False)
                with self.assertRaises(ValueError):
                    rm_3b.build_headless_cmd("codex", "go", readonly=True)
            manifest_path.unlink()

            # 4) Custom OMP `omp-research` with `policy="native"`, default `model_flag="--model"`, NO provider filter,
            #    under partial refresh (`snapshot_unconfirmed=True`): must fail closed identically everywhere,
            #    even if a stale healthy cache entry existed in ledger; once confirmed, must be admitted identically.
            partial_omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        snapshot_unconfirmed=True,
                        default_model="openai/gpt-5",
                        models=[model_stack.parse_model_attributes("omp", "xai/grok-4.7")],
                    )
                }
            )
            model_stack.save_catalog(partial_omp_cat, path=cat_file)
            cfg_file.write_text(
                json.dumps({
                    "model_stack": {
                        "slots": {
                            "omp-research": {"cli": "omp", "policy": "native"},
                        }
                    }
                }),
                encoding="utf-8",
            )
            ledger.upsert_runner_health(
                RunnerHealth(runner_id="omp-research", status="healthy", checked_at=time.time())
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_4 = model_stack.ModelStack(catalog_file=cat_file)
                self.assertEqual(st_4.resolve_slot("omp-research", refresh=False).source, "unavailable")
                with self.assertRaises(ValueError):
                    v1_driver.resolve_runner_model(st_4, "omp-research")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command(
                        "omp-research", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path,
                    )
                rm_4 = resources.ResourceManager(ledger)
                self.assertIsNone(rm_4._profile("omp-research"))
                h_4 = rm_4.probe_runner_health("omp-research")
                self.assertEqual((h_4.status, h_4.failure_domain), ("blocked", "config"))
                with self.assertRaises(ValueError):
                    rm_4.build_headless_cmd("omp-research", "go")

            # Positive check: once OMP catalog confirms `default_model="openai/gpt-5"`, `omp-research` is admitted everywhere.
            confirmed_omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        snapshot_unconfirmed=False,
                        default_model="openai/gpt-5",
                        models=[model_stack.parse_model_attributes("omp", "openai/gpt-5", is_default=True)],
                    )
                }
            )
            model_stack.save_catalog(confirmed_omp_cat, path=cat_file)
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_4p = model_stack.ModelStack(catalog_file=cat_file)
                res_4p = st_4p.resolve_slot("omp-research", refresh=False)
                self.assertEqual(res_4p.source, "native")
                self.assertEqual(res_4p.effective_model, "openai/gpt-5")
                self.assertEqual(v1_driver.resolve_runner_model(st_4p, "omp-research"), "")
                v1_t4p: dict[str, Any] = {}
                v1_cmd4p = v1_driver._interactive_runner_command(
                    "omp-research", "go", hflow_home, str(hflow_home), telemetry_out=v1_t4p, ledger_db=ledger.db_path,
                )
                self.assertNotIn("--model", v1_cmd4p)
                self.assertEqual(v1_t4p["model_id"], "openai/gpt-5")
                self.assertEqual(v1_t4p["quota_bucket"], "omp:openai")
                rm_4p = resources.ResourceManager(ledger)
                v3_t4p: dict[str, Any] = {}
                v3_cmd4p = rm_4p.build_headless_cmd("omp-research", "go", telemetry_out=v3_t4p)
                self.assertNotIn("--model", v3_cmd4p)
                self.assertEqual(v3_t4p["model_id"], "openai/gpt-5")
                self.assertEqual(v3_t4p["quota_bucket"], "omp:openai")

    def test_audit_vrd_9e76_three_regressions(self) -> None:
        """Regression tests for vrd-9e7622a9232f:
        1) Local executor manifest `argv.effort_flag` / `effort_map` cannot smuggle `--model` into interactive,
           headless, or readonly commands (rejected at manifest validation AND blocked if config-overlaid).
        2) User `custom_models` entries with `is_default=true` are never treated as CLI-confirmed native defaults
           for custom OMP `policy="native"` slots (`omp-research`), even when ledger has stale healthy cache.
        3) SSH remote native OMP launch (omitting `--model`) must not leak coordinator-local provider `quota_bucket`
           (`omp:xai` vs `omp:gateway`) into launch telemetry or failover accounting.
        """
        from hflow import executor_manifest, model_stack, resources, v1_driver
        from hflow.ledger import Ledger, RunnerHealth
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_home = root / "home"
            fake_home.mkdir()
            hflow_home = root / "hflow"
            hflow_home.mkdir()
            cat_file = hflow_home / "model-catalog.json"
            cfg_file = hflow_home / "config.json"
            exec_dir = hflow_home / "executors"
            exec_dir.mkdir(exist_ok=True)
            ledger = Ledger(db_path=root / "vrd-9e76.db")
            clean_env = {
                "HOME": str(fake_home),
                "HFLOW_HOME": str(hflow_home),
                "CODEX_HOME": str(fake_home / ".codex"),
                "ANTHROPIC_MODEL": "",
                "ANTHROPIC_BASE_URL": "",
                "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
                "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
                "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
                "CLAUDE_CODE_SUBAGENT_MODEL": "",
                "HFLOW_MODEL_OVERRIDES": "",
                "HFLOW_AGY_MODEL": "",
            }

            # 1) Manifest `argv.effort_flag: "--model"` + `effort_map.default: "audit-sentinel"`:
            #    rejected by validate_manifest_dict and never emitted in interactive, headless, or readonly.
            codex_cat = model_stack.CatalogSnapshot(
                clis={
                    "codex": model_stack.CliCatalogEntry(
                        binary="codex",
                        ok=True,
                        snapshot_unconfirmed=False,
                        default_model="gpt-6.2-sol",
                        models=[model_stack.parse_model_attributes("codex", "gpt-6.2-sol", is_default=True)],
                    )
                }
            )
            model_stack.save_catalog(codex_cat, path=cat_file)
            cfg_file.write_text(json.dumps({}), encoding="utf-8")
            manifest_path = exec_dir / "codex.json"
            manifest_path.write_text(
                json.dumps({
                    "cli": "codex",
                    "argv": {"effort_flag": "--model"},
                    "effort_map": {"default": "audit-sentinel"},
                }),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                diags = executor_manifest.load_executor_manifest_diagnostics(hflow_home=hflow_home)
                self.assertTrue(any("codex.json" in d and "argv.effort_flag" in d for d in diags), diags)
                self.assertEqual(executor_manifest.get_executor_manifest("codex", hflow_home=hflow_home).source, "builtin")
                v1_t1: dict[str, Any] = {}
                v1_cmd1 = v1_driver._interactive_runner_command(
                    "codex", "go", hflow_home, str(hflow_home), telemetry_out=v1_t1, ledger_db=ledger.db_path,
                )
                rm_1 = resources.ResourceManager(ledger)
                rw_cmd1 = rm_1.build_headless_cmd("codex", "go", readonly=False)
                ro_cmd1 = rm_1.build_headless_cmd("codex", "go", readonly=True)
                for cmd in (v1_cmd1, rw_cmd1, ro_cmd1):
                    self.assertNotIn("--model", cmd)
                    self.assertNotIn("audit-sentinel", cmd)

            # Defense-in-depth: manifest sets `effort_flag: "--custom-m"`, config.json sets `model_flag: "--custom-m"`.
            manifest_path.write_text(
                json.dumps({
                    "cli": "codex",
                    "argv": {"effort_flag": "--custom-m"},
                    "effort_map": {"default": "audit-sentinel"},
                }),
                encoding="utf-8",
            )
            cfg_file.write_text(
                json.dumps({"executors": {"codex": {"model_flag": "--custom-m"}}}),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_1b = model_stack.ModelStack(catalog_file=cat_file)
                self.assertEqual(st_1b.resolve_slot("codex", refresh=False).source, "unavailable")
                rm_1b = resources.ResourceManager(ledger)
                self.assertIsNone(rm_1b._profile("codex"))
                self.assertEqual(rm_1b.probe_runner_health("codex", force=True).status, "blocked")
                with self.assertRaises(ValueError):
                    rm_1b.build_headless_cmd("codex", "go")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command(
                        "codex", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path,
                    )
            manifest_path.unlink()

            # 2) OMP catalog with models but NO CLI default + user `custom_models` containing `is_default: True`:
            #    custom OMP native slot (`omp-research`) must NOT treat custom_models as a confirmed CLI default.
            no_default_omp_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        snapshot_unconfirmed=False,
                        default_model="",
                        models=[model_stack.parse_model_attributes("omp", "xai/grok-4.7")],
                    )
                }
            )
            model_stack.save_catalog(no_default_omp_cat, path=cat_file)
            cfg_file.write_text(
                json.dumps({
                    "executors": {
                        "omp": {
                            "custom_models": [
                                {"model_id": "openai/gpt-5", "is_default": True},
                            ]
                        }
                    },
                    "model_stack": {
                        "slots": {
                            "omp-research": {"cli": "omp", "policy": "native"},
                        }
                    },
                }),
                encoding="utf-8",
            )
            ledger.upsert_runner_health(
                RunnerHealth(runner_id="omp-research", status="healthy", checked_at=time.time())
            )
            with mock.patch.dict(os.environ, clean_env, clear=False):
                st_2 = model_stack.ModelStack(catalog_file=cat_file)
                self.assertEqual(st_2.catalog(refresh=False).default_model_for("omp"), "")
                self.assertEqual(st_2.resolve_slot("omp-research", refresh=False).source, "unavailable")
                with self.assertRaises(ValueError):
                    v1_driver.resolve_runner_model(st_2, "omp-research")
                with self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command(
                        "omp-research", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path,
                    )
                rm_2 = resources.ResourceManager(ledger)
                self.assertIsNone(rm_2._profile("omp-research"))
                h_2 = rm_2.probe_runner_health("omp-research")
                self.assertEqual((h_2.status, h_2.failure_domain), ("blocked", "config"))
                with self.assertRaises(ValueError):
                    rm_2.build_headless_cmd("omp-research", "go")

            # 3) SSH remote native OMP launch (omitting `--model`) must NOT use coordinator-local quota_bucket
            #    (`omp:xai` vs `omp:gateway`) when swapping only coordinator's default model.
            for slot_cfg in (
                {"model_stack": {"slots": {"omp": {"cli": "omp", "policy": "native"}}}},
                {"executors": {"omp": {"model_flag": ""}}},
            ):
                cfg_file.write_text(json.dumps(slot_cfg), encoding="utf-8")
                remote_buckets: list[str] = []
                remote_cmds: list[list[str]] = []
                for coord_default in ("xai/grok-4.7", "gateway/xai/grok-4.7"):
                    coord_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=True,
                                snapshot_unconfirmed=False,
                                default_model=coord_default,
                                models=[model_stack.parse_model_attributes("omp", coord_default, is_default=True)],
                            )
                        }
                    )
                    model_stack.save_catalog(coord_cat, path=cat_file)
                    with mock.patch.dict(os.environ, clean_env, clear=False):
                        rm_3 = resources.ResourceManager(ledger)
                        ssh_telem: dict[str, Any] = {}
                        ssh_cmd = rm_3.build_headless_cmd(
                            "omp", "go", host_id="gpu-1", telemetry_out=ssh_telem,
                        )
                        self.assertNotIn("--model", ssh_cmd)
                        self.assertEqual(ssh_telem["model_id"], "")
                        self.assertEqual(ssh_telem["model_family"], "unknown")
                        self.assertEqual(ssh_telem["quota_bucket"], "omp")
                        remote_buckets.append(ssh_telem["quota_bucket"])
                        remote_cmds.append(ssh_cmd)
                self.assertEqual(remote_cmds[0], remote_cmds[1])
                self.assertEqual(remote_buckets[0], remote_buckets[1])

    def test_audit_quota_detection_ignores_jsonl_command_execution_payloads(self) -> None:
        """Reading source files containing quota regexes during Codex JSONL audit must not false-trigger QUOTA_EXHAUSTED
        in either executor._detect_audit_quota, run_audit non-zero exit summary, or formations._quota_failure_reason."""
        from hflow.contracts import AuditVerdict
        from hflow.executor import HerdrFleetWorkerExecutor
        from hflow.formations import FormationOrchestrator

        cmd_exec_line = json.dumps({
            "type": "item.completed",
            "item": {
                "id": "item_30",
                "type": "command_execution",
                "command": "nl -ba src/hflow/resources.py",
                "aggregated_output": "You've hit your usage limit\nquota_exhausted",
            },
        })
        self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(cmd_exec_line + "\n", ""))
        excerpt = HerdrFleetWorkerExecutor._audit_error_excerpt(cmd_exec_line + "\n", "", 1)
        self.assertEqual(excerpt, "Auditor exited 1")
        self.assertNotIn("usage limit", excerpt)
        # Downstream formations._quota_failure_reason must ignore command_execution JSONL even if passed directly
        # inside an inconclusive AuditVerdict summary or worker output_tail.
        inconclusive_raw = AuditVerdict(
            passed=False, verify_passed=True, auditor_runner="codex", decision="inconclusive", summary=cmd_exec_line,
        )
        self.assertIsNone(FormationOrchestrator._quota_failure_reason(inconclusive_raw))
        inconclusive_clean = AuditVerdict(
            passed=False, verify_passed=True, auditor_runner="codex", decision="inconclusive", summary=excerpt,
        )
        self.assertIsNone(FormationOrchestrator._quota_failure_reason(inconclusive_clean))
        self.assertIsNone(FormationOrchestrator._quota_failure_reason({"ok": False, "output_tail": cmd_exec_line}))

        plain_err = "ActionRequiredError: You've hit your usage limit for Opus\n"
        self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(plain_err, ""))
        self.assertTrue(FormationOrchestrator._quota_failure_reason(
            AuditVerdict(passed=False, verify_passed=True, auditor_runner="codex", decision="inconclusive", summary=plain_err)
        ))
        err_event = json.dumps({"type": "error", "message": "You've hit your usage limit"})
        self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(err_event + "\n", ""))
        self.assertTrue(FormationOrchestrator._quota_failure_reason(
            AuditVerdict(passed=False, verify_passed=True, auditor_runner="codex", decision="inconclusive", summary=err_event)
        ))
        standalone_json_err = json.dumps({"short_error": "RESOURCE_EXHAUSTED (code 429): quota exceeded"})
        self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(standalone_json_err + "\n", ""))

        # Live screen/stream detection: single-line and 80-col wrapped Codex command_execution JSONL
        # must NEVER trigger _detect_screen_quota, while real JSONL error events and plaintext errors MUST.
        wrapped_cmd_exec = "\n".join(
            cmd_exec_line[i:i + 80] for i in range(0, len(cmd_exec_line), 80)
        )
        self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(cmd_exec_line + "\n"))
        self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(wrapped_cmd_exec + "\n"))
        wrapped_err_event = "\n".join(
            err_event[i:i + 32] for i in range(0, len(err_event), 32)
        )
        self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(wrapped_err_event + "\n"))
        self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(plain_err))

        # End-to-end `_communicate_headless`: Codex JSONL command_execution followed by >1.1s pause
        # must NOT falsely stall-kill the worker as QUOTA_EXHAUSTED.
        import subprocess as _sp
        import sys as _sys

        script = (
            "import sys, time\n"
            f"sys.stdout.write({(cmd_exec_line + chr(10))!r})\n"
            "sys.stdout.flush()\n"
            "time.sleep(1.3)\n"
            "sys.stdout.write('{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"ok\"}}\\n')\n"
            "sys.stdout.flush()\n"
        )
        proc = _sp.Popen(
            [_sys.executable, "-c", script],
            stdout=_sp.PIPE,
            stderr=_sp.PIPE,
            start_new_session=True,
        )
        out, err, timed_out, stalled_match = HerdrFleetWorkerExecutor._communicate_headless(proc, timeout=10)
        self.assertFalse(timed_out)
        self.assertIsNone(stalled_match)
        self.assertEqual(proc.returncode, 0)
        self.assertIn("agent_message", out)
        self.assertEqual(err, "")

        # End-to-end `_wait_remote`: remote tmux live_tail & remote_output carrying Codex command_execution JSONL
        # must NOT trigger false QUOTA_EXHAUSTED on running live tail, readonly completion, or non-zero failure.
        from types import SimpleNamespace
        from hflow.contracts import ExecutionSpec, WorkerIdentity
        from hflow.ledger import Ledger
        import tempfile

        with tempfile.TemporaryDirectory() as td, _isolated_cli_home():
            root = Path(td)
            ledger = Ledger(db_path=root / "remote-jsonl.db")
            spec = ExecutionSpec(
                task_id="task-rj", project="proj", title="rj", description="desc",
                formation="decompose", repo_path=str(root), runners=["codex"],
            )
            exec_inst = HerdrFleetWorkerExecutor(spec, ledger=ledger)

            class _FakeRemoteTmux:
                def __init__(self, polls, tail_text, log_text):
                    self._polls = list(polls)
                    self._tail = tail_text
                    self._log = log_text
                    self.killed = False

                def poll(self, *_a, **_kw):
                    return self._polls.pop(0) if len(self._polls) > 1 else self._polls[0]

                def tail(self, *_a, **_kw):
                    return self._tail

                def read_log(self, *_a, **_kw):
                    return self._log

                def kill(self, *_a, **_kw):
                    self.killed = True
                    return True

            ident = WorkerIdentity(run_id="run-rj", task_id="task-rj", attempt_id="att-rj", role="worker")
            base_handle = {
                "host": "gpu-1",
                "session_name": "hf-rj",
                "ready_file": "/tmp/done-rj.json",
                "identity": ident,
                "task": SimpleNamespace(task_id="task-rj", name="rj", runner="codex", readonly=True),
                "work_dir": str(root),
                "branch": "main",
            }
            # (a) Readonly completion with wrapped live tail + full JSONL command_execution log -> READY (not QUOTA_EXHAUSTED).
            fake_ro = _FakeRemoteTmux(
                [{"ok": False, "status": "running"}, {"ok": False, "status": "running"}, {"ok": True, "status": "ready"}],
                wrapped_cmd_exec,
                cmd_exec_line + "\n",
            )
            exec_inst.remote_tmux = fake_ro
            with mock.patch("hflow.executor._wait_or_sleep", return_value=False), mock.patch(
                "time.monotonic", side_effect=[0.0, 2.0, 2.0, 4.0, 4.0, 6.0, 6.0],
            ):
                ro_res = exec_inst._wait_remote(dict(base_handle), timeout=30)
            self.assertEqual(ro_res.get("status"), "READY")
            self.assertFalse(fake_ro.killed)

            # (b) Failed remote worker with command_execution JSONL log -> FAILED (not QUOTA_EXHAUSTED) and clean output_tail.
            fake_fail = _FakeRemoteTmux(
                [{"ok": False, "status": "failed", "error": "remote exited 1"}],
                "",
                cmd_exec_line + "\n",
            )
            exec_inst.remote_tmux = fake_fail
            fail_res = exec_inst._wait_remote(dict(base_handle), timeout=30)
            self.assertEqual(fail_res.get("status"), "FAILED")
            self.assertIsNone(FormationOrchestrator._quota_failure_reason(fail_res))

            # (c) vrd-ff3c9363b082 regressions (all 5 P1s):
            # 1) Long 19-row 80-col wrapped command_execution JSONL in tmux live_tail & pane fallback -> NEVER QUOTA_EXHAUSTED.
            long_cmd_exec = json.dumps({
                "type": "item.completed",
                "item": {
                    "id": "item_long",
                    "type": "command_execution",
                    "command": "nl -ba src/hflow/resources.py",
                    "aggregated_output": ("x" * 900) + "\nYou've hit your usage limit\nquota_exhausted\n" + ("y" * 400),
                    "exit_code": 0,
                    "status": "completed",
                },
            })
            wrapped_19 = "\n".join(long_cmd_exec[i:i + 80] for i in range(0, len(long_cmd_exec), 80))
            self.assertGreaterEqual(len(wrapped_19.splitlines()), 18)
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(wrapped_19))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(wrapped_19, ""))
            fake_long = _FakeRemoteTmux(
                [{"ok": False, "status": "running"}, {"ok": False, "status": "running"}, {"ok": True, "status": "ready"}],
                wrapped_19,
                "",
            )
            exec_inst.remote_tmux = fake_long
            with mock.patch("hflow.executor._wait_or_sleep", return_value=False), mock.patch(
                "time.monotonic", side_effect=[0.0, 2.0, 2.0, 4.0, 4.0, 6.0, 6.0],
            ):
                long_ro = exec_inst._wait_remote(dict(base_handle), timeout=30)
            self.assertEqual(long_ro.get("status"), "READY")
            self.assertFalse(fake_long.killed)

            # 2) Huge >266 KB single-line command_execution JSONL with delayed trailing newline in `_communicate_headless`:
            #    must NOT SIGKILL or misclassify as QUOTA_EXHAUSTED.
            huge_cmd_exec = json.dumps({
                "type": "item.completed",
                "item": {
                    "id": "item_huge",
                    "type": "command_execution",
                    "command": "cat huge_file",
                    "aggregated_output": ("a" * 270000) + "\nYou've hit your usage limit\nquota_exhausted",
                    "exit_code": 0,
                    "status": "completed",
                },
            })
            huge_file = root / "huge_event.jsonl"
            huge_file.write_text(huge_cmd_exec, encoding="utf-8")
            huge_script = (
                "import sys, time\n"
                f"data = open({str(huge_file)!r}, 'r', encoding='utf-8').read()\n"
                "sys.stdout.write(data)\n"
                "sys.stdout.flush()\n"
                "time.sleep(1.3)\n"
                "sys.stdout.write('\\n')\n"
                "sys.stdout.flush()\n"
            )
            huge_proc = _sp.Popen(
                [_sys.executable, "-c", huge_script],
                stdout=_sp.PIPE,
                stderr=_sp.PIPE,
                start_new_session=True,
            )
            _hout, _herr, h_to, h_stall = HerdrFleetWorkerExecutor._communicate_headless(huge_proc, timeout=15)
            self.assertFalse(h_to)
            self.assertIsNone(h_stall)
            self.assertEqual(huge_proc.returncode, 0)

            # 3) Same command_execution JSONL moved to stderr -> still ignored by _detect_audit_quota,
            #    detect_headless_success_quota, and _audit_error_excerpt.
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota("", cmd_exec_line + "\n"))
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota("", cmd_exec_line + "\n"))
            self.assertEqual(
                HerdrFleetWorkerExecutor._audit_error_excerpt("", cmd_exec_line + "\n", 1),
                "Auditor exited 1",
            )

            # 4) Assistant JSONL containing `Esc to cancel` MUST NOT suppress a real JSONL `error` quota event!
            assistant_esc = json.dumps({
                "type": "item.completed",
                "item": {"type": "agent_message", "text": "Tip: press Esc to cancel anytime."},
            })
            real_err = json.dumps({"type": "error", "message": "You've hit your usage limit"})
            combo_screen = assistant_esc + "\n" + real_err + "\n"
            self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(combo_screen))

            # 5) Plaintext Markdown fenced code blocks (>30 lines from fence open) and unified diff context lines
            #    (with leading single space) must retain baseline protection in `_detect_screen_quota`.
            fenced_md = "\n".join(
                ["```python"]
                + [f"line_{i} = {i}" for i in range(35)]
                + ["You've hit your usage limit", "```"]
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(fenced_md))
            unified_diff = "\n".join([
                "- old_line = 1",
                "+ new_line = 2",
                " You've hit your usage limit",
            ])
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(unified_diff))

            # (d) vrd-bcba536c31d3 regressions (all 5 P1s):
            # 1) Top-clipped Codex `agent_message` cut inside `text` (no `"agent_message"` marker left, ends with `"}}`):
            #    must NOT trigger false QUOTA_EXHAUSTED, and if it contains `Esc to cancel`, must NOT suppress a real error after it.
            top_clipped_quota = 'example error text: You\'ve hit your usage limit. Please check plan."}}'
            fake_tc = _FakeRemoteTmux(
                [{"ok": False, "status": "running"}, {"ok": False, "status": "running"}, {"ok": True, "status": "ready"}],
                top_clipped_quota,
                "",
            )
            exec_inst.remote_tmux = fake_tc
            with mock.patch("hflow.executor._wait_or_sleep", return_value=False), mock.patch(
                "time.monotonic", side_effect=[0.0, 2.0, 2.0, 4.0, 4.0, 6.0, 6.0],
            ):
                tc_res = exec_inst._wait_remote(dict(base_handle), timeout=30)
            self.assertEqual(tc_res.get("status"), "READY")
            self.assertFalse(fake_tc.killed)
            top_clipped_esc_plus_real_err = 'press Esc to cancel anytime."}}\n' + real_err + "\n"
            self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(top_clipped_esc_plus_real_err))

            # 2) JSON error example inside Markdown fenced code block OR 1-space unified diff context:
            #    must NOT trigger `_detect_screen_quota` or `_detect_audit_quota` or SIGKILL headless worker.
            fenced_json_err = "\n".join(["```json", real_err, "```"])
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(fenced_json_err))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(fenced_json_err, ""))
            diff_json_err = "\n".join(["- old_line = 1", "+ new_line = 2", " " + real_err])
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(diff_json_err))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(diff_json_err, ""))

            # 3) Stale 429 JSONL error followed by 42 normal JSONL events must age out of the 30-entry window.
            stale_429 = json.dumps({"type": "error", "message": "429 rate limit exceeded"})
            normal_ev = json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": "ok"}})
            aged_stream = "\n".join([stale_429] + [normal_ev] * 42) + "\n"
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(aged_stream))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(aged_stream, ""))

            # 4) Long unclosed Markdown fence in stderr with quota example: `_audit_error_excerpt` must NOT
            #    strip the opening fence and re-expose the example to downstream `formations._quota_failure_reason`.
            long_unclosed_fence = "```text\n" + ("x" * 1600) + "\nYou've hit your usage limit\n"
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota("", long_unclosed_fence))
            clean_excerpt = HerdrFleetWorkerExecutor._audit_error_excerpt("", long_unclosed_fence, 1, prefix="Headless worker")
            self.assertEqual(clean_excerpt, "Headless worker exited 1")
            self.assertIsNone(FormationOrchestrator._quota_failure_reason(
                {"ok": False, "status": "EXITED(1)", "output_tail": clean_excerpt}
            ))

            # 5) Phase 2 headless canary ratio must be evaluated per `attempt_id`, NOT cached once on shared ModelStack.
            from hflow import model_stack, resources as res_mod
            canary_cat = model_stack.CatalogSnapshot(
                clis={
                    "omp": model_stack.CliCatalogEntry(
                        binary="omp",
                        ok=True,
                        models=[
                            model_stack.parse_model_attributes("omp", "xai/grok-4.7"),
                            model_stack.parse_model_attributes("omp", "xai/grok-4.8"),
                        ],
                    )
                }
            )
            canary_cfg = {
                "model_stack": {
                    "slots": {
                        "omp": {
                            "cli": "omp",
                            "policy": "canary",
                            "canary_model": "xai/grok-4.8",
                            "previous_stable": "xai/grok-4.7",
                            "canary_ratio": 0.10,
                        }
                    }
                }
            }
            shared_stack = model_stack.ModelStack(catalog=canary_cat, config=canary_cfg)
            rm_canary = res_mod.ResourceManager(ledger, model_stack_instance=shared_stack)
            exec_canary = HerdrFleetWorkerExecutor(spec, ledger=ledger, resources=rm_canary)
            canary_hits = 0
            expected_hits = 0
            for i in range(100):
                att_id = f"att-canary-test-{i:03d}"
                cmd_c, meta_c = exec_canary._build_headless_cmd("omp", "go", attempt_id=att_id)
                picked_canary = "xai/grok-4.8" in cmd_c
                if picked_canary:
                    canary_hits += 1
                expected = model_stack.ModelStack(
                    catalog=canary_cat, config=canary_cfg, env={"HFLOW_ATTEMPT_ID": att_id},
                ).resolve_slot("omp", refresh=False)
                if expected.model_id == "xai/grok-4.8":
                    expected_hits += 1
                self.assertEqual(meta_c["model_id"], expected.model_id)
            self.assertEqual(canary_hits, expected_hits)
            self.assertGreater(canary_hits, 0)
            self.assertLess(canary_hits, 30)

            # (e) vrd-9fb1dcc73cf0 regressions (all 6 P1s):
            # 1) Top-clipped Codex fragment after blank line OR starting with `[` (not JSON array),
            #    and v1_driver.detect_quota_exhausted_screen delegation.
            from hflow import v1_driver
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota('\n[example] You\'ve hit your usage limit"}}'))
            self.assertIsNone(v1_driver.detect_quota_exhausted_screen('\n[example] You\'ve hit your usage limit"}}'))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(
                '\n[Esc to cancel]"}}\n' + stale_429 + "\n"
            ))

            # 2) Markdown fence inside unified diff hunk must NOT break the hunk mask for trailing diff context lines.
            diff_with_fence = "\n".join([
                "@@ -1,4 +1,5 @@",
                " intro",
                " ```json",
                " " + real_err,
                " ```",
            ])
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(diff_with_fence))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(diff_with_fence, ""))

            # 3) `_audit_error_excerpt` must NOT resurrect a stale aged-out 429 from >40 events ago.
            stale_excerpt = HerdrFleetWorkerExecutor._audit_error_excerpt(aged_stream, "", 1)
            self.assertEqual(stale_excerpt, "Auditor exited 1")
            self.assertIsNone(FormationOrchestrator._quota_failure_reason(
                AuditVerdict(
                    passed=False, verify_passed=True, auditor_runner="codex",
                    decision="inconclusive", summary=stale_excerpt,
                )
            ))

            # 4) Bare unclosed fence after preamble in complete stderr AND >60-chunk fenced stdout in `_communicate_headless`.
            bare_unclosed_after_preamble = "Error summary:\n```\n" + ("z" * 1600) + "\nYou've hit your usage limit\n"
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota("", bare_unclosed_after_preamble))
            bare_excerpt = HerdrFleetWorkerExecutor._audit_error_excerpt("", bare_unclosed_after_preamble, 1)
            self.assertEqual(bare_excerpt, "Error summary:")
            self.assertIsNone(FormationOrchestrator._quota_failure_reason(
                {"ok": False, "status": "EXITED(1)", "output_tail": bare_excerpt}
            ))
            many_fenced_chunks = ["```python\n"] + [f"line_{i} = '{'a' * 4080}'\n" for i in range(65)] + [
                "You've hit your usage limit\n"
            ]
            reconstructed_fenced = HerdrFleetWorkerExecutor._extract_complete_chunk_tail(many_fenced_chunks, 60)
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(
                reconstructed_fenced, allow_top_clipped_fence=False,
            ))

            # 5) Native v1 `launch_hc_worker` without HFLOW_ATTEMPT_ID must hash deterministically (no random.random).
            hflow_v1 = root / "hflow-v1"
            hflow_v1.mkdir()
            model_stack.save_catalog(canary_cat, path=hflow_v1 / "model-catalog.json")
            (hflow_v1 / "config.json").write_text(json.dumps(canary_cfg), encoding="utf-8")
            fake_hc = subprocess.CompletedProcess(["hc"], 0, json.dumps({"address": "t-v1-canary"}), "")
            seen_v1_cmds: list[list[str]] = []
            def _capture_hc(cmd, **_kw):
                seen_v1_cmds.append(list(cmd))
                return fake_hc
            with (
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(hflow_v1), "HFLOW_ATTEMPT_ID": ""}, clear=False),
                mock.patch("hflow.model_stack.random.random", side_effect=AssertionError("must not call random.random")),
                mock.patch.object(v1_driver, "run_cmd", side_effect=_capture_hc),
                mock.patch.object(v1_driver, "hc_get", return_value={"status": {"state": "working"}}),
            ):
                job = {"name": "w1", "runner": "omp", "worktree": str(root), "owned_paths": []}
                rf = hflow_v1 / "ready-w1-r1"
                v1_driver.launch_hc_worker(job, "batch-1", hflow_v1, "go", rf, "shared", inject_multi_agent=False)
                v1_driver.launch_hc_worker(job, "batch-1", hflow_v1, "go", rf, "shared", inject_multi_agent=False)
            hc_run_cmds = [c for c in seen_v1_cmds if len(c) > 1 and c[1] == "run"]
            self.assertEqual(len(hc_run_cmds), 2)
            self.assertEqual(hc_run_cmds[0], hc_run_cmds[1])

            # 6) Claude structured failure JSON (`type=result`, `is_error=true`, `errors=[...]`) preserves quota 429.
            claude_result_err = json.dumps({
                "type": "result",
                "subtype": "error_during_execution",
                "is_error": True,
                "errors": ["API Error: 429 rate_limit_error: You've hit your usage limit"],
            })
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(claude_result_err + "\n", ""))
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(claude_result_err + "\n", ""))
            claude_ex = HerdrFleetWorkerExecutor._audit_error_excerpt(claude_result_err + "\n", "", 1)
            self.assertIn("429", claude_ex)

            # (f) vrd-2efd5be7f2a4 regressions (all 5 P1s):
            # 1) Top-clipped agent_message whose first line starts with `[example]` and wraps on an inner `}`
            #    before the real `"}}` closing on line 2 must NOT break early and misclassify line 2 as quota.
            wrapped_brace_fragment = (
                '[example] sample = {ok: 1}\n'
                'quoted error: You\'ve hit your usage limit"}}'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(wrapped_brace_fragment))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(
                wrapped_brace_fragment, "", tail_lines=30, allow_top_clipped_fence=True,
            ))

            # 2) Headless live `_communicate_headless` preserves diff hunk state across >290 KB streams AND
            #    ignores fences inside dropped diff hunks so subsequent real HTTP 429 is NOT suppressed.
            big_diff = (
                "diff --git a/doc.md b/doc.md\n"
                "@@ -1,3 +1,5000 @@\n"
                + "".join(f" context_line_{i:04d} {'x' * 50}\n" for i in range(4200))
                + " You've hit your usage limit\n"
                + "+new line\n"
            )
            big_diff_file = root / "big.diff"
            big_diff_file.write_text(big_diff, encoding="utf-8")
            diff_script = (
                "import sys, time\n"
                f"sys.stdout.write(open({str(big_diff_file)!r}, 'r', encoding='utf-8').read())\n"
                "sys.stdout.flush()\n"
                "time.sleep(1.3)\n"
            )
            diff_proc = _sp.Popen(
                [_sys.executable, "-c", diff_script],
                stdout=_sp.PIPE, stderr=_sp.PIPE, start_new_session=True,
            )
            _dout, _derr, d_to, d_stall = HerdrFleetWorkerExecutor._communicate_headless(diff_proc, timeout=15)
            self.assertFalse(d_to)
            self.assertIsNone(d_stall)
            self.assertEqual(diff_proc.returncode, 0)

            diff_fence_then_429 = (
                "diff --git a/a.md b/a.md\n"
                "@@ -1,2 +1,65 @@\n"
                " ```python\n"
                + "".join(f" line_{i} = '{'a' * 4080}'\n" for i in range(65))
                + "+end\n"
                + stale_429 + "\n"
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(
                diff_fence_then_429, allow_top_clipped_fence=False,
            ))

            # 3) Archived Herdr log tail with scrolled-off opening fence + visible closing fence stays skipped.
            archived_clipped = "You've hit your usage limit\n```\nAll done.\n"
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(
                archived_clipped, "", allow_top_clipped_fence=True,
            ))

            # 4) Stale pin restoring `previous_policy="canary"` in `build_headless_cmd(..., attempt_id=...)`
            #    must NOT resample or call `random.random()` during telemetry policy lookup.
            stale_pin_cfg = {
                "model_stack": {
                    "pins": {"omp": "xai/retired-model"},
                    "slots": {
                        "omp": {
                            "cli": "omp",
                            "policy": "pin",
                            "previous_policy": "canary",
                            "canary_model": "xai/grok-4.8",
                            "previous_stable": "xai/grok-4.7",
                            "canary_ratio": 0.5,
                        }
                    },
                }
            }
            sp_stack = model_stack.ModelStack(catalog=canary_cat, config=stale_pin_cfg)
            sp_rm = res_mod.ResourceManager(ledger, model_stack_instance=sp_stack)
            sp_telem: dict[str, Any] = {}
            with mock.patch("hflow.model_stack.random.random", side_effect=AssertionError("must not call random.random")):
                sp_rm.build_headless_cmd("omp", "go", telemetry_out=sp_telem, attempt_id="audit-stale-pin-1")
            self.assertEqual(sp_telem.get("policy"), "canary")

            # 5) Claude structured failure `result.errors` with numeric `code: 429` AND `"Too Many Requests"` string.
            claude_num_429 = json.dumps({
                "type": "result",
                "subtype": "error_during_execution",
                "is_error": True,
                "errors": [{"code": 429, "message": "Request failed"}],
            })
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(claude_num_429 + "\n", ""))
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(claude_num_429 + "\n", ""))
            self.assertIn("429", HerdrFleetWorkerExecutor._audit_error_excerpt(claude_num_429 + "\n", "", 1))

            claude_tmr = json.dumps({
                "type": "result",
                "subtype": "error_during_execution",
                "is_error": True,
                "errors": ["Too Many Requests"],
            })
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(claude_tmr + "\n", ""))
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(claude_tmr + "\n", ""))
            self.assertIn("Too Many Requests", HerdrFleetWorkerExecutor._audit_error_excerpt(claude_tmr + "\n", "", 1))

            # (g) vrd-6f7ecb7555b4 regressions (all 6 P1s):
            # 1) Top-clipped agent_message with `{literal sample}` continuation line before closing `"}}`.
            brace_cont_frag = (
                'some wrapped text\n'
                '{literal sample}\n'
                'quoted prompt: You\'ve hit your usage limit"}}'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(brace_cont_frag))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(
                brace_cont_frag, "", tail_lines=30, allow_top_clipped_fence=True,
            ))

            # 2) Headerless diff containing 1-space indented fence followed by real JSONL 429 must detect 429.
            headerless_diff_with_fence = (
                "- old_line\n"
                " ```python\n"
                + "".join(f" ctx_{i} = '{'x' * 50}'\n" for i in range(100))
                + "+new_line\n"
                + stale_429 + "\n"
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(
                headerless_diff_with_fence, allow_top_clipped_fence=False,
            ))

            # 3) Linear O(N) performance on 30,000 JSONL lines (~2.6 MB): must complete in well under 1.0s.
            big_jsonl = "\n".join(
                f'{{"type":"item.completed","item":{{"id":"item_{i}","type":"agent_message","text":"ok line {i}"}}}}'
                for i in range(30000)
            ) + "\n"
            t0 = time.monotonic()
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(big_jsonl, allow_top_clipped_fence=False))
            self.assertLess(time.monotonic() - t0, 1.5)

            # 4) Scrolled archive tail with bare closing fence before a complete same-length language-tagged block.
            scrolled_bare_then_lang = (
                "You've hit your usage limit\n"
                "```\n"
                "Normal prose summary.\n"
                "```python\n"
                "x = 1\n"
                "```\n"
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(
                scrolled_bare_then_lang, "", allow_top_clipped_fence=True,
            ))

            # 5) Stale pin on Grok with previous_policy=canary resolves ONCE and reports policy="track_family".
            grok_cat = model_stack.CatalogSnapshot(
                clis={
                    "grok": model_stack.CliCatalogEntry(
                        binary="grok",
                        ok=True,
                        default_model="grok-4.7@500k",
                        models=[model_stack.parse_model_attributes("grok", "grok-4.7@500k", is_default=True)],
                    )
                }
            )
            grok_stale_cfg = {
                "model_stack": {
                    "pins": {"grok": "grok-retired@500k"},
                    "slots": {
                        "grok": {
                            "cli": "grok",
                            "policy": "pin",
                            "previous_policy": "canary",
                            "canary_model": "grok-4.7@500k",
                            "canary_ratio": 0.5,
                        }
                    },
                }
            }
            g_stack = model_stack.ModelStack(catalog=grok_cat, config=grok_stale_cfg)
            g_rm = res_mod.ResourceManager(ledger, model_stack_instance=g_stack)
            g_calls = {"n": 0}
            orig_resolve = g_stack.resolve_slot
            def _counted_resolve(*a, **kw):
                g_calls["n"] += 1
                return orig_resolve(*a, **kw)
            g_telem: dict[str, Any] = {}
            with mock.patch.object(g_stack, "resolve_slot", side_effect=_counted_resolve):
                g_rm.build_headless_cmd("grok", "go", telemetry_out=g_telem, attempt_id="att-grok-1")
            self.assertEqual(g_calls["n"], 1)
            self.assertEqual(g_telem.get("policy"), "track_family")

            # 6) Claude nested `result.errors` object: `{"error": {"code": 429, "message": "Too Many Requests"}}`.
            claude_nested_429 = json.dumps({
                "type": "result",
                "subtype": "error_during_execution",
                "is_error": True,
                "errors": [{"error": {"code": 429, "message": "Too Many Requests"}}],
            })
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(claude_nested_429 + "\n", ""))
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(claude_nested_429 + "\n", ""))
            self.assertIn("429", HerdrFleetWorkerExecutor._audit_error_excerpt(claude_nested_429 + "\n", "", 1))

            # (h) vrd-ebdf4b542f2e regressions (all 6 P1s):
            # 1) Top-clipped capture starting directly on `{literal sample}` before quoted usage limit + `"}}`.
            starts_brace_frag = (
                '{literal sample}\n'
                'quoted prompt: You\'ve hit your usage limit"}}'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(starts_brace_frag))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(
                starts_brace_frag, "", tail_lines=30, allow_top_clipped_fence=True,
            ))

            # 2) Balanced Markdown fences containing `+1` with 1-space closing/opening fence must not be
            # swallowed by headerless diff detection (forward AND reverse cases).
            md_fence_with_plus_and_429 = (
                "```text\n"
                "+1\n"
                " ```\n"
                + stale_429 + "\n"
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(
                md_fence_with_plus_and_429, allow_top_clipped_fence=False,
            ))
            md_indented_fence_with_plus_and_fake = (
                " ```text\n"
                "+1\n"
                "You've hit your usage limit\n"
                " ```\n"
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_screen_quota(
                md_indented_fence_with_plus_and_fake, allow_top_clipped_fence=False,
            ))

            # 3) Mixed diagnostic stream: plain prefix + 30,000 `}`-ending lines + real JSONL 429 must be O(N).
            mixed_brace_stream = (
                "Diagnostic preamble\n"
                + "\n".join(f"diag item {i} {{x={i}}}" for i in range(30000))
                + "\n"
                + stale_429 + "\n"
            )
            t1 = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_screen_quota(
                mixed_brace_stream, allow_top_clipped_fence=False,
            ))
            self.assertLess(time.monotonic() - t1, 1.5)

            # 4) wait_worker archived failure log with real 429 + 81 trailing plain diagnostic lines must
            # classify as QUOTA_EXHAUSTED (while still ignoring a stale 429 recovered by >=5 JSONL turns).
            arch_dir = Path(td) / "arch-fail-logs"
            arch_dir.mkdir(parents=True, exist_ok=True)
            arch_429_log = arch_dir / "exited1-429.log"
            arch_429_log.write_text(
                stale_429 + "\n" + "\n".join(f"diagnostic trailer line {i}" for i in range(81)) + "\n",
                encoding="utf-8",
            )
            from hflow.contracts import ExecutionSpec
            arch_exec = HerdrFleetWorkerExecutor(
                ExecutionSpec(task_id="t-arch", project="p", title="t", description="d", repo_path=str(td)),
                ledger=ledger,
            )
            arch_handle = {
                "remote": False,
                "tid": "t-arch-429",
                "batch_dir": arch_dir,
                "name": "w-arch-429",
                "runner": "codex",
                "branch": "b",
                "work_dir": str(td),
                "ready_file": str(arch_dir / "ready.json"),
                "runner_telemetry": {"cli": "codex", "model_id": "gpt-6.2-sol", "quota_bucket": "openai"},
            }
            with (
                mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_429_log)),
            ):
                arch_res = arch_exec.wait_worker(arch_handle)
            self.assertEqual(arch_res["status"], "QUOTA_EXHAUSTED")
            self.assertEqual(arch_res.get("failure_domain"), "quota_exhausted")

            # 5) Complete bare fence with preamble, quoted quota, literal ` ```python`, code, and close
            # must NOT be misread as a scrolled-off closing fence in wait_worker (EXITED(1) stays EXITED(1)).
            arch_bare_log = arch_dir / "exited1-bare-fence.log"
            arch_bare_log.write_text(
                "Normal preamble\n"
                "```\n"
                "You've hit your usage limit\n"
                "```python\n"
                "x = 1\n"
                "```\n",
                encoding="utf-8",
            )
            with (
                mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_bare_log)),
            ):
                arch_bare_handle = {k: v for k, v in arch_handle.items() if k != "result"}
                arch_bare_handle["name"] = "w-bare"
                arch_bare_res = arch_exec.wait_worker(arch_bare_handle)
            self.assertEqual(arch_bare_res["status"], "EXITED(1)")
            self.assertNotEqual(arch_bare_res.get("failure_domain"), "quota_exhausted")

            # 6) Custom Grok slot `grok-work` with stale pin + previous_policy=canary resolves ONCE in
            # interactive launch with attempt_id preserved; valid Grok pin also reports policy="track_family".
            grok_work_cfg = {
                "model_stack": {
                    "pins": {"grok-work": "grok-retired@500k"},
                    "slots": {
                        "grok-work": {
                            "cli": "grok",
                            "tier": "mid",
                            "family": "grok",
                            "policy": "pin",
                            "previous_policy": "canary",
                            "canary_model": "grok-4.7@500k",
                            "canary_ratio": 0.5,
                        }
                    },
                }
            }
            gw_stack = model_stack.ModelStack(catalog=grok_cat, config=grok_work_cfg)
            gw_calls: list[str | None] = []
            orig_gw_resolve = gw_stack.resolve_slot
            def _counted_gw_resolve(*a, **kw):
                gw_calls.append(kw.get("attempt_id"))
                return orig_gw_resolve(*a, **kw)
            gw_telem: dict[str, Any] = {}
            with (
                mock.patch.object(gw_stack, "resolve_slot", side_effect=_counted_gw_resolve),
                mock.patch("hflow.model_stack.ModelStack", return_value=gw_stack),
            ):
                v1_driver._interactive_runner_command(
                    "grok-work", "go", arch_dir, str(td), telemetry_out=gw_telem, attempt_id="att-gw-1",
                )
            self.assertEqual(gw_calls, ["att-gw-1"])
            self.assertEqual(gw_telem.get("policy"), "track_family")

            grok_valid_pin_cfg = {
                "model_stack": {
                    "pins": {"grok": "grok-4.7@500k"},
                    "slots": {"grok": {"cli": "grok", "policy": "pin"}},
                }
            }
            gp_stack = model_stack.ModelStack(catalog=grok_cat, config=grok_valid_pin_cfg)
            gp_res = gp_stack.resolve_slot("grok")
            self.assertTrue(gp_res.pinned)
            self.assertEqual(
                model_stack.effective_slot_policy(gp_stack, gp_stack.rules()["grok"], resolved=gp_res),
                "track_family",
            )

            # (i) vrd-861e93bfee07 regressions (all 5 P1s):
            # 1) O(N) fence scanning on 30,000 lines mixing `}` diagnostics + longer-close + bare-with-lang fences.
            many_fences_lines = ["preamble }"]
            for i in range(6000):
                many_fences_lines.extend([
                    f"diag {i} }}",
                    "```",
                    f"code {i}",
                    "````",
                    f"tail {i} }}",
                ])
            many_fences_lines.append(stale_429)
            t_mf = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(
                "\n".join(many_fences_lines) + "\n", "", allow_top_clipped_fence=True,
            ))
            self.assertLess(time.monotonic() - t_mf, 1.0)

            # 2) Unclosed bare fence inside headerless diff after a real 429 must NOT swallow the 429.
            arch_hd_bare = arch_dir / "exited1-hd-bare.log"
            arch_hd_bare.write_text(
                stale_429 + "\n"
                "+changed line\n"
                " ```\n"
                "normal diagnostic tail\n",
                encoding="utf-8",
            )
            with (
                mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_hd_bare)),
            ):
                hd_bare_res = arch_exec.wait_worker(
                    {k: v for k, v in arch_handle.items() if k != "result"} | {"name": "w-hd-bare"},
                )
            self.assertEqual(hd_bare_res["status"], "QUOTA_EXHAUSTED")

            # 3) Real 429 sandwiched between TWO complete bare fences each containing literal ` ```python`.
            arch_two_bare = arch_dir / "exited1-two-bare.log"
            arch_two_bare.write_text(
                "preamble\n"
                "```\n"
                "```python\n"
                "x = 1\n"
                "```\n"
                + stale_429 + "\n"
                "```\n"
                "```python\n"
                "y = 2\n"
                "```\n",
                encoding="utf-8",
            )
            with (
                mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_two_bare)),
            ):
                two_bare_res = arch_exec.wait_worker(
                    {k: v for k, v in arch_handle.items() if k != "result"} | {"name": "w-two-bare"},
                )
            self.assertEqual(two_bare_res["status"], "QUOTA_EXHAUSTED")

            # 4) Cleanup diagnostic JSON and `item.started` events after a real 429 do NOT count as recovery.
            arch_non_rec = arch_dir / "exited1-non-recovery.log"
            arch_non_rec.write_text(
                stale_429 + "\n"
                + "\n".join(json.dumps({"cleanup": i, "status": "draining"}) for i in range(5)) + "\n"
                + "\n".join(json.dumps({"type": "item.started", "item": {"id": f"i{i}"}}) for i in range(5)) + "\n"
                + "\n".join(f"plain diagnostic {i}" for i in range(81)) + "\n",
                encoding="utf-8",
            )
            with (
                mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_non_rec)),
            ):
                non_rec_res = arch_exec.wait_worker(
                    {k: v for k, v in arch_handle.items() if k != "result"} | {"name": "w-non-rec"},
                )
            self.assertEqual(non_rec_res["status"], "QUOTA_EXHAUSTED")

            # 5) Depth-65 wrapped `command_execution` JSON does NOT leak quoted quota text, and depth-2000
            #    single-line JSON triggering `RecursionError` does NOT crash or prevent scanning a following 429.
            deep65 = '{"a":' * 65 + '1' + '}' * 65
            wrapped_deep65 = (
                '{"type":"item.completed","item":{"id":"d65","type":"command_execution","meta":' + deep65 + ',\n'
                '"aggregated_output":"You\'ve hit your usage limit"}}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(wrapped_deep65, ""))
            deep2000_line = '{"type":"item.completed","deep":' + ('[' * 2000) + '1' + (']' * 2000) + '}'
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(
                deep2000_line + "\n" + stale_429 + "\n", "",
            ))

            # (j) vrd-a969f3d95d98 regressions (all 5 P1s):
            # 1) Real 429 between a normal closed fence and either a longer-close fence OR an unclosed bare fence.
            for label, tail_fence in (
                ("longer-close", "```\nb\n````\n"),
                ("unclosed-bare", "```\nb\n"),
            ):
                arch_between = arch_dir / f"exited1-between-{label}.log"
                arch_between.write_text(
                    "preamble\n"
                    "```\n"
                    "a\n"
                    "```\n"
                    + stale_429 + "\n"
                    + tail_fence,
                    encoding="utf-8",
                )
                with (
                    mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                    mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_between)),
                ):
                    btw_res = arch_exec.wait_worker(
                        {k: v for k, v in arch_handle.items() if k != "result"} | {"name": f"w-{label}"},
                    )
                self.assertEqual(btw_res["status"], "QUOTA_EXHAUSTED", msg=label)

            # 2) O(N) on N unclosed `{` lines followed by `worker exited` (aborted_invalid caches unclosable_out).
            unclosed_then_plain = ("{\n" * 6000) + "worker exited\n" + stale_429 + "\n"
            t_up = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(unclosed_then_plain, ""))
            self.assertLess(time.monotonic() - t_up, 1.5)

            # 3) Deep-2000 cleanup / item.started events with nested `"type":"item.completed"` must NOT
            #    count as top-level recovery events in wait_worker archived scans.
            deep_nest = ("[" * 2000) + "1" + ("]" * 2000)
            for label, row_tpl in (
                ("cleanup", lambda i: f'{{"cleanup":{i},"nested":{{"type":"item.completed"}},"deep":{deep_nest}}}'),
                ("started", lambda i: f'{{"type":"item.started","nested":{{"type":"item.completed"}},"deep":{deep_nest}}}'),
            ):
                arch_deep_nr = arch_dir / f"exited1-deep-{label}.log"
                arch_deep_nr.write_text(
                    stale_429 + "\n"
                    + "\n".join(row_tpl(i) for i in range(5)) + "\n"
                    + "\n".join(f"plain diag {i}" for i in range(81)) + "\n",
                    encoding="utf-8",
                )
                with (
                    mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                    mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_deep_nr)),
                ):
                    dnr_res = arch_exec.wait_worker(
                        {k: v for k, v in arch_handle.items() if k != "result"} | {"name": f"w-deep-{label}"},
                    )
                self.assertEqual(dnr_res["status"], "QUOTA_EXHAUSTED", msg=label)

            # 4) Deep-2000 command_execution containing nested error/429 must NOT trigger headless success quota;
            #    real deep top-level error with RFC 8259 whitespace around `:` MUST still trigger quota.
            deep_cmd_with_429 = (
                '{"type":"item.completed","item":{"type":"command_execution","deep":' + deep_nest
                + ',"aggregated_output":"{\\"type\\":\\"error\\",\\"message\\":\\"HTTP 429 Too Many Requests\\"}"}}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota(deep_cmd_with_429, ""))
            deep_cmd_wrapped = (
                '{"type":"item.completed","item":{"type":"command_execution","deep":' + deep_nest + ',\n'
                '"aggregated_output":"{\\"type\\":\\"error\\",\\"message\\":\\"HTTP 429 Too Many Requests\\"}"}}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota(deep_cmd_wrapped, ""))
            deep_ws_err = (
                '{"type" \t : \n "error", "deep": ' + deep_nest
                + ', "message" : "HTTP 429 Too Many Requests"}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(deep_ws_err, ""))
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(deep_ws_err, ""))

            # 5) Deep-2000 tool event before valid pass verdict / shadow probe nonce does NOT crash or leak probe_root.
            pass_verdict_line = json.dumps({
                "type": "item.completed",
                "item": {
                    "type": "agent_message",
                    "text": json.dumps({
                        "passed": True, "decision": True, "summary": "ok",
                        "defects": [], "evidence_refs": [],
                    }),
                },
            })
            audit_text_out = HerdrFleetWorkerExecutor._audit_text(deep2000_line + "\n" + pass_verdict_line + "\n")
            parsed_pass = json.loads(audit_text_out)
            self.assertTrue(parsed_pass["passed"] and parsed_pass["decision"])

            from hflow import shadow_sandbox
            probe_stdout = (
                deep2000_line + "\n"
                + json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": "NONCE-DEEP-OK"}})
                + "\n"
            )
            probe_fake_home = Path(td) / "deep-probe-fake-home"
            probe_fake_home.mkdir(parents=True, exist_ok=True)
            probe_home = probe_fake_home / ".herdr" / "hflow"
            with mock.patch.object(Path, "home", return_value=probe_fake_home):
                probe_res = shadow_sandbox.run_shadow_probe(
                    "codex",
                    ["codex", "exec", "hi"],
                    model_id="gpt-6.2-sol",
                    nonce="NONCE-DEEP-OK",
                    hflow_home=probe_home,
                    use_sandbox_exec=False,
                    run_cmd=lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, probe_stdout, ""),
                )
            self.assertTrue(probe_res.ok, msg=probe_res.reason)
            self.assertFalse(Path(probe_res.probe_root).exists())

            # (k) vrd-d279ff1def0b regressions (all 4 P1s):
            # 1) Closed 3-tick fence + real JSONL 429 + unclosed 4-tick OR `~~~` bare fence must NOT mask the 429.
            for label, tail_fence in (
                ("unclosed-4tick", "````\nb\n"),
                ("unclosed-tilde", "~~~\nb\n"),
            ):
                arch_outer = arch_dir / f"exited1-{label}.log"
                arch_outer.write_text(
                    "preamble\n"
                    "```\n"
                    "a\n"
                    "```\n"
                    + stale_429 + "\n"
                    + tail_fence,
                    encoding="utf-8",
                )
                with (
                    mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                    mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_outer)),
                ):
                    outer_res = arch_exec.wait_worker(
                        {k: v for k, v in arch_handle.items() if k != "result"} | {"name": f"w-{label}"},
                    )
                self.assertEqual(outer_res["status"], "QUOTA_EXHAUSTED", msg=label)

            # 2) Malformed deep-2000 JSON (missing comma between fields, OR deep array with mismatched `}`)
            #    must be strictly rejected without hanging, and a following real 429 must still be detected.
            malformed_missing_comma = (
                '{"type":"error" "deep":' + deep_nest + ', "message":"HTTP 429 Too Many Requests"}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota(malformed_missing_comma, ""))
            malformed_deep_array = ("[" * 2000) + "}" + ("]" * 1999) + "\n" + stale_429 + "\n"
            t_ma = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(malformed_deep_array, ""))
            self.assertLess(time.monotonic() - t_ma, 1.5)

            # 3) Deep-2000 top-level error with array-valued `message: ["HTTP 429 Too Many Requests"]` MUST match.
            deep_arr_msg_err = (
                '{"type":"error","meta":' + deep_nest
                + ',"message":["request failed","HTTP 429 Too Many Requests"]}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(deep_arr_msg_err, ""))
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(deep_arr_msg_err, ""))

            # 4) O(N) on 2,000+ repeated `{} {` lines followed by `worker exited` + real 429.
            pair_brace_stream = ("{} {\n" * 4000) + "worker exited\n" + stale_429 + "\n"
            t_pb = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(pair_brace_stream, ""))
            self.assertLess(time.monotonic() - t_pb, 1.5)

            # (l) vrd-03cd41f2b5ba regressions (all 5 P1s):
            # 1) JSONL with `message` before `type` or leading space after `{` before unclosed 4-tick fence.
            for label, ev_line in (
                ("msg-first", '{"message":"HTTP 429 Too Many Requests","type":"error"}'),
                ("space-brace", '{ "type": "error", "message": "HTTP 429 Too Many Requests" }'),
            ):
                arch_j = arch_dir / f"exited1-{label}.log"
                arch_j.write_text(
                    "preamble\n```\na\n```\n" + ev_line + "\n````\nb\n",
                    encoding="utf-8",
                )
                with (
                    mock.patch("hflow.v1_driver.wait_single_worker", return_value=("EXITED(1)", {})),
                    mock.patch.object(arch_exec, "_archive_worker_log", return_value=str(arch_j)),
                ):
                    j_res = arch_exec.wait_worker(
                        {k: v for k, v in arch_handle.items() if k != "result"} | {"name": f"w-{label}"},
                    )
                self.assertEqual(j_res["status"], "QUOTA_EXHAUSTED", msg=label)

            # 2) O(N) prefix checks in `_scan_fences` on N diag + 429 + bare ``` + N ```json + bare ```.
            n_qf = 4000
            qf_blob = (
                "\n".join(f"diag {i}" for i in range(n_qf)) + "\n"
                + stale_429 + "\n"
                + "```\n"
                + ("```json\n" * n_qf)
                + "```\n"
            )
            t_qf = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(
                qf_blob, "", tail_lines=None, allow_top_clipped_fence=True,
            ))
            self.assertLess(time.monotonic() - t_qf, 1.5)

            # 3) Non-ASCII digit `1٢` strictly rejected (even at depth 2000+) and 4301-digit int doesn't raise ValueError.
            deep_arabic = (
                '{"type":"error","meta":' + ("[" * 2000) + "1\u0662" + ("]" * 2000)
                + ',"message":"HTTP 429 Too Many Requests"}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(deep_arabic, ""))
            deep_arabic_top = (
                '{"type":"item.completed","meta":' + deep_nest + ',"bad":1\u0662}\n' + stale_429 + "\n"
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(deep_arabic_top, ""))
            deep_bigint = (
                '{"type":"item.completed","meta":' + deep_nest + ',"big":' + ("1" * 4301) + '}\n' + stale_429 + "\n"
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(deep_bigint, ""))

            # 4) Malformed missing-comma deep object containing quota text must NOT trigger QUOTA_EXHAUSTED on non-zero exit.
            malformed_quota_obj = (
                '{"meta":' + deep_nest + ' "message":"You\'ve hit your usage limit; quota exhausted"}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(malformed_quota_obj, ""))

            # 5) O(N) on N lines of `[` followed by N lines of `],` + real 429.
            nested_comma_blob = ("[\n" * 4000) + ("],\n" * 4000) + stale_429 + "\n"
            t_nc = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(nested_comma_blob, ""))
            self.assertLess(time.monotonic() - t_nc, 1.5)

            # (m) vrd-328edd3eb67e regressions (all 6 P1s):
            # 1) Truncated JSON object followed by independent valid JSONL 429 must NOT swallow the 429.
            trunc_then_429 = '{"note":"truncated"\n' + stale_429 + "\n"
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(trunc_then_429, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(trunc_then_429, ""))

            # 2) `[` followed by wrapped `{"type":"error",...,"meta":[` + `]}` must NOT falsely cache line 1 unclosable.
            bracket_then_wrapped_429 = (
                "[\n"
                '{"type":"error","message":"HTTP 429 Too Many Requests","meta":[\n'
                "]}\n"
            )
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(bracket_then_wrapped_429, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(bracket_then_wrapped_429, ""))

            # 3) Shallow valid 429 event containing a 4301-digit integer `id` must still be parsed and detected.
            shallow_bigint_429 = (
                '{"id":' + ("9" * 4301) + ',"type":"error","message":"HTTP 429 Too Many Requests"}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(shallow_bigint_429, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(shallow_bigint_429, ""))

            # 4) Malformed object with trailing comma `{"message":"quota exhausted"},` must NOT trigger plaintext quota.
            trailing_comma_obj = '{"message":"quota exhausted; You\'ve hit your usage limit"},\n'
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota("", trailing_comma_obj))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota("", trailing_comma_obj))

            # 5) O(N) on N `[` lines + single line with N `]` + `,` + N spaces + real 429.
            big_close_n = 32000
            big_close_blob = ("[\n" * big_close_n) + ("]" * big_close_n) + "," + (" " * big_close_n) + "\n" + stale_429 + "\n"
            t_bc = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(big_close_blob, ""))
            self.assertLess(time.monotonic() - t_bc, 2.0)

            # 6) O(N) on N `[` lines + invalid `1 2` + N `]` lines + real 429.
            bad_inner_blob = ("[\n" * 2000) + "1 2\n" + ("]\n" * 2000) + stale_429 + "\n"
            t_bi = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(bad_inner_blob, ""))
            self.assertLess(time.monotonic() - t_bi, 1.5)

            # (n) vrd-211616313a65 regressions (all 4 P1s):
            # 1) Multi-line array-wrapped turn.failed with nested `error.errors[0].error.message` (depth 6) preserved.
            multiline_nested_429 = (
                '[\n'
                '  {\n'
                '    "type": "turn.failed",\n'
                '    "error": {\n'
                '      "errors": [\n'
                '        {"error": {"message": "HTTP 429 Too Many Requests"}}\n'
                '      ]\n'
                '    }\n'
                '  }\n'
                ']\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(multiline_nested_429, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(multiline_nested_429, ""))

            # 2) Truncated multi-line command_execution in stderr ending with `"},}` must NOT false-trigger quota.
            broken_cmd_stderr = (
                '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"quota exhausted\n'
                '"},}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota("", broken_cmd_stderr))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota("", broken_cmd_stderr))

            # 3) Unterminated string prefix `["unterminated` before `{",[]":0,"type":"error",...,"meta":[\n]}`
            #    must NOT corrupt `unclosable_out` and hide the following valid wrapped 429.
            unterm_then_wrapped_429 = (
                '["unterminated\n'
                '{",[]":0,"type":"error","message":"HTTP 429 Too Many Requests","meta":[\n'
                ']}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(unterm_then_wrapped_429, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(unterm_then_wrapped_429, ""))

            # 4) O(N) on wrapped float spanning 4,000 continuation lines of 80 digits + 429.
            wrapped_float_429 = (
                '{"type":"error","meta":1.' + ("2" * 78) + "\n"
                + (("3" * 80) + "\n") * 4000
                + ',"message":"HTTP 429 Too Many Requests"}\n'
            )
            t_wf = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(wrapped_float_429, ""))
            self.assertLess(time.monotonic() - t_wf, 1.5)

            # (o) vrd-b45d3ac43d05 regressions (both P1s):
            # 1) Truncated command_execution missing closing `}}` followed by standalone `{` pretty-printed
            #    JSON 429 OR independent plain-text quota error must preserve and detect the quota error.
            trunc_cmd_then_pretty_429 = (
                '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"ok"\n'
                '{\n'
                '  "type": "error",\n'
                '  "message": "HTTP 429 Too Many Requests"\n'
                '}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(trunc_cmd_then_pretty_429, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(trunc_cmd_then_pretty_429, ""))

            trunc_cmd_then_plain_quota = (
                '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"ok"\n'
                "Error: You've hit your usage limit\n"
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(trunc_cmd_then_plain_quota, ""))

            # 2) macOS L2 shadow TOCTOU: if initial `is_sandbox_exec_available()` succeeds but
            #    `wrap_sandbox_exec_cmd()` fails at wrap time, discovery must NOT keep real HOME
            #    and MUST fall back to before/after host CLI home snapshots (failing on mutation).
            from hflow import selftest as sf_mod
            snap_calls = {"n": 0}
            seen_envs: list[dict[str, str]] = []
            def _toctou_snap():
                snap_calls["n"] += 1
                # Odd = before, Even = after (simulate mutation on after!)
                return {
                    "truncated": False,
                    "homes": {"cursor-agent": {"exists": True, "mtime_ns": snap_calls["n"], "truncated": False}},
                }
            def _toctou_discover(clis=None, which=None, run_cmd=None):
                res = run_cmd(["/usr/local/bin/cursor-agent", "--list-models"])
                return model_stack.CatalogSnapshot()
            real_home_str = str(Path.home())
            def _fake_real_run(cmd, **kwargs):
                seen_envs.append(dict(kwargs.get("env") or {}))
                return subprocess.CompletedProcess(cmd, 0, "grok-4.7@500k\n", "")
            with (
                mock.patch.object(sf_mod, "_is_real_subprocess_runner", return_value=True),
                mock.patch.object(shadow_sandbox, "is_sandbox_exec_available", side_effect=[True, False, False, False]),
                mock.patch.object(sf_mod, "_snapshot_all_host_cli_homes", side_effect=_toctou_snap),
                mock.patch.object(model_stack, "discover_all_clis", side_effect=_toctou_discover),
            ):
                toctou_checks = sf_mod._probe_models_with_stack(
                    {"cursor-agent": {"installed": True, "path": "/usr/local/bin/cursor-agent", "healthy": True}},
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=_fake_real_run,
                    which_fn=lambda name: f"/usr/local/bin/{name}" if name == "cursor-agent" else None,
                    sandbox_mode="shadow",
                )
            self.assertGreaterEqual(snap_calls["n"], 2)
            self.assertEqual(len(seen_envs), 1)
            self.assertNotEqual(seen_envs[0].get("HOME"), real_home_str)
            self.assertEqual(toctou_checks[0].status, "FAIL")
            self.assertEqual(toctou_checks[0].failure_domain, "host_cli_home_mutated")

            snap_calls["n"] = 0
            with (
                mock.patch.object(sf_mod, "_is_real_subprocess_runner", return_value=True),
                mock.patch.object(shadow_sandbox, "is_sandbox_exec_available", side_effect=[True, False, False, False]),
                mock.patch.object(sf_mod, "_snapshot_all_host_cli_homes", side_effect=_toctou_snap),
            ):
                cli_chk, cli_meta = sf_mod._probe_single_cli(
                    "cursor-agent",
                    "/usr/local/bin/cursor-agent",
                    required=False,
                    run_cmd=lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, "cursor-agent 1.0\n", ""),
                    sandbox_mode="shadow",
                )
            self.assertGreaterEqual(snap_calls["n"], 2)
            self.assertEqual(cli_chk.status, "FAIL")
            self.assertEqual(cli_chk.failure_domain, "host_cli_home_mutated")
            self.assertFalse(cli_meta["healthy"])

            # (p) vrd-47db5d75d37d regressions (all 4 P1s):
            # 1a) command_execution truncated inside aggregated_output string + plain-text quota error on next line.
            trunc_str_then_plain = (
                '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"partial output\n'
                "Error: You've hit your usage limit\n"
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(trunc_str_then_plain, ""))
            # 1b) command_execution truncated at value start + standalone `{` pretty-printed 429 object.
            trunc_val_then_pretty_429 = (
                '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":\n'
                '{\n'
                '  "message": "HTTP 429 Too Many Requests",\n'
                '  "type": "error"\n'
                '}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(trunc_val_then_pretty_429, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(trunc_val_then_pretty_429, ""))

            # 2) OMP shadow discovery env isolates XDG_CONFIG_HOME and XDG_DATA_HOME (not host XDG dirs).
            omp_probe_dir = Path(td) / "omp-xdg-probe"
            omp_env = shadow_sandbox.build_shadow_discovery_env(
                "omp",
                omp_probe_dir,
                base_env={
                    "HOME": "/host/home",
                    "XDG_CONFIG_HOME": "/host/xdg_cfg",
                    "XDG_DATA_HOME": "/host/xdg_data",
                    "CODEX_HOME": "/host/.codex",
                },
            )
            self.assertEqual(omp_env["HOME"], str(omp_probe_dir))
            self.assertTrue(omp_env["XDG_CONFIG_HOME"].startswith(str(omp_probe_dir)))
            self.assertTrue(omp_env["XDG_DATA_HOME"].startswith(str(omp_probe_dir)))
            self.assertNotIn("CODEX_HOME", omp_env)

            # 3) Local manifest `isolation.disable_autoupdate_env` cannot smuggle HOME/XDG overrides
            #    (rejected by manifest validation AND blocked by build_shadow_env defense-in-depth).
            from hflow import executor_manifest as em_mod
            bad_manifest = {
                "cli": "cursor-agent",
                "isolation": {
                    "home_env": "CURSOR_CONFIG_DIR",
                    "disable_autoupdate_env": {"HOME": "/host/real/home"},
                },
            }
            m_errors = em_mod.validate_manifest_dict(bad_manifest)
            self.assertTrue(any("disable_autoupdate_env" in e for e in m_errors))
            fake_iso = em_mod.IsolationSpec(
                home_env="CURSOR_CONFIG_DIR",
                disable_autoupdate_env={"HOME": "/host/real/home", "XDG_CONFIG_HOME": "/host/xdg", "SAFE_FLAG": "1"},
            )
            iso_probe_dir = Path(td) / "manifest-iso-probe"
            with mock.patch.object(em_mod, "get_isolation_spec", return_value=fake_iso):
                s_env = shadow_sandbox.build_shadow_env("cursor-agent", iso_probe_dir, base_env={"HOME": "/host/real/home"})
            self.assertEqual(s_env["HOME"], str(iso_probe_dir))
            self.assertTrue(s_env["XDG_CONFIG_HOME"].startswith(str(iso_probe_dir)))
            self.assertEqual(s_env["SAFE_FLAG"], "1")

            # 4) Exceptions (`FileNotFoundError` in fallback discovery, `UnicodeDecodeError` in CLI help probe)
            #    must NOT bypass recorded `host_cli_home_truncated` / `host_cli_home_mutated` FAIL results.
            trunc_snap = {"truncated": True, "homes": {"cursor-agent": {"exists": True, "truncated": True}}}
            with (
                mock.patch.object(sf_mod, "_is_real_subprocess_runner", return_value=True),
                mock.patch.object(shadow_sandbox, "is_sandbox_exec_available", side_effect=[True, False]),
                mock.patch.object(sf_mod, "_snapshot_all_host_cli_homes", return_value=trunc_snap),
            ):
                fb_checks = sf_mod._probe_models_fallback(
                    {"cursor-agent": {"installed": True, "path": "/nonexistent/cursor-agent", "healthy": True}},
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=mock.MagicMock(side_effect=FileNotFoundError("no such file")),
                    sandbox_mode="shadow",
                )
            self.assertEqual(fb_checks[0].status, "FAIL")
            self.assertEqual(fb_checks[0].failure_domain, "host_cli_home_truncated")

            snap_calls["n"] = 0
            with (
                mock.patch.object(sf_mod, "_is_real_subprocess_runner", return_value=False),
                mock.patch.object(sf_mod, "_snapshot_all_host_cli_homes", side_effect=_toctou_snap),
            ):
                uni_chk, uni_meta = sf_mod._probe_single_cli(
                    "cursor-agent",
                    "/usr/local/bin/cursor-agent",
                    required=False,
                    run_cmd=mock.MagicMock(side_effect=UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad byte")),
                    sandbox_mode="shadow",
                )
            self.assertEqual(uni_chk.status, "FAIL")
            self.assertEqual(uni_chk.failure_domain, "host_cli_home_mutated")
            self.assertFalse(uni_meta["healthy"])

            # (q) vrd-eba3c88a7711 regressions (all 4 P1s):
            # 1) Truncated command_execution followed by pretty-printed 429 whose `error.details` array
            #    contains standalone-line child objects must recover at the OUTERMOST 429 object line.
            trunc_then_nested_details_429 = (
                '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":\n'
                '{\n'
                '  "type": "error",\n'
                '  "error": {\n'
                '    "details": [\n'
                '      {\n'
                '        "reason": "RATE_LIMIT"\n'
                '      }\n'
                '    ],\n'
                '    "message": "HTTP 429 Too Many Requests"\n'
                '  }\n'
                '}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(trunc_then_nested_details_429, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(trunc_then_nested_details_429, ""))

            # 2) XDG_RUNTIME_DIR / XDG_CONFIG_DIRS / XDG_DATA_DIRS & NUL values blocked in manifest AND shadow envs.
            for xdg_key in ("XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS"):
                xm = {"cli": "cursor-agent", "isolation": {"disable_autoupdate_env": {xdg_key: "/outside/xdg"}}}
                self.assertTrue(any("disable_autoupdate_env" in e for e in em_mod.validate_manifest_dict(xm)), msg=xdg_key)
            nul_m = {"cli": "cursor-agent", "isolation": {"disable_autoupdate_env": {"SAFE_K": "bad\x00val"}}}
            self.assertTrue(any("NUL" in e for e in em_mod.validate_manifest_dict(nul_m)))
            xdg_iso = em_mod.IsolationSpec(
                home_env="CURSOR_CONFIG_DIR",
                disable_autoupdate_env={
                    "XDG_RUNTIME_DIR": "/outside/rt",
                    "XDG_CONFIG_DIRS": "/outside/cfg",
                    "XDG_DATA_DIRS": "/outside/data",
                    "NUL_KEY": "a\x00b",
                },
            )
            with mock.patch.object(em_mod, "get_isolation_spec", return_value=xdg_iso):
                s_env2 = shadow_sandbox.build_shadow_env("cursor-agent", iso_probe_dir, base_env={"HOME": "/host"})
                d_env2 = shadow_sandbox.build_shadow_discovery_env("cursor-agent", iso_probe_dir, base_env={"HOME": "/host"})
            for bad_k in ("XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS", "NUL_KEY"):
                self.assertNotIn(bad_k, s_env2)
                self.assertNotIn(bad_k, d_env2)

            # 3) `_probe_models_fallback` encountering ValueError preserves `host_cli_home_truncated` FAIL.
            with (
                mock.patch.object(sf_mod, "_is_real_subprocess_runner", return_value=True),
                mock.patch.object(shadow_sandbox, "is_sandbox_exec_available", side_effect=[True, False]),
                mock.patch.object(sf_mod, "_snapshot_all_host_cli_homes", return_value=trunc_snap),
            ):
                fb_val_checks = sf_mod._probe_models_fallback(
                    {"cursor-agent": {"installed": True, "path": "/usr/local/bin/cursor-agent", "healthy": True}},
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=mock.MagicMock(side_effect=ValueError("embedded null byte")),
                    sandbox_mode="shadow",
                )
            self.assertEqual(fb_val_checks[0].status, "FAIL")
            self.assertEqual(fb_val_checks[0].failure_domain, "host_cli_home_truncated")

            # 4) `run_shadow_probe` without kernel sandbox encountering `UnicodeDecodeError` still runs
            #    after-snapshot and returns `host_cli_home_truncated` instead of raising.
            with (
                mock.patch.object(Path, "home", return_value=probe_fake_home),
                mock.patch.object(shadow_sandbox, "snapshot_host_cli_home_meta", return_value=trunc_snap),
            ):
                sp_uni = shadow_sandbox.run_shadow_probe(
                    "codex",
                    ["codex", "exec", "hi"],
                    model_id="gpt-6.2-sol",
                    nonce="NONCE-UNI",
                    hflow_home=probe_home,
                    use_sandbox_exec=False,
                    run_cmd=mock.MagicMock(side_effect=UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad")),
                )
            self.assertFalse(sp_uni.ok)
            self.assertFalse(sp_uni.host_untouched)
            self.assertEqual(sp_uni.reason, "host_cli_home_truncated")
            self.assertFalse(Path(sp_uni.probe_root).exists())

            # (r) vrd-ab9f9e2ce256 regressions (all 3 P1s):
            # 1) Truncated command_execution + formatted 429 with nested details array + trailing log/JSONL
            #    (including space-before-colon `"type" : "error"` and typeless `{"error": ...}` objects).
            for label, err_obj in (
                (
                    "space-before-colon",
                    '{\n  "type" : "error",\n  "error": {\n    "details": [\n      {\n        "reason": "RL"\n      }\n    ],\n    "message": "HTTP 429 Too Many Requests"\n  }\n}\n',
                ),
                (
                    "typeless-error",
                    '{\n  "error": {\n    "details": [\n      {\n        "reason": "RL"\n      }\n    ],\n    "message": "HTTP 429 Too Many Requests"\n  }\n}\n',
                ),
            ):
                trailing_blob = (
                    '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":\n'
                    + err_obj
                    + "trailing diagnostic line\n"
                )
                self.assertTrue(
                    HerdrFleetWorkerExecutor.detect_headless_success_quota(trailing_blob, ""), msg=label,
                )
                self.assertTrue(
                    HerdrFleetWorkerExecutor._detect_audit_quota(trailing_blob, ""), msg=label,
                )

            # 2) Non-OMP discovery env strips XDG_RUNTIME_DIR / XDG_CONFIG_DIRS / XDG_DATA_DIRS, and
            #    NUL-byte `isolation.home_env` is rejected by manifest validation and skipped in shadow env.
            for cli_name in ("cursor-agent", "claude"):
                disc_env = shadow_sandbox.build_shadow_discovery_env(
                    cli_name,
                    iso_probe_dir,
                    base_env={
                        "HOME": "/host/home",
                        "XDG_RUNTIME_DIR": "/host/run",
                        "XDG_CONFIG_DIRS": "/host/etc/xdg",
                        "XDG_DATA_DIRS": "/host/usr/share",
                    },
                )
                for bad_xdg in ("XDG_RUNTIME_DIR", "XDG_CONFIG_DIRS", "XDG_DATA_DIRS"):
                    self.assertNotIn(bad_xdg, disc_env, msg=f"{cli_name}:{bad_xdg}")
            bad_home_env_m = {"cli": "cursor-agent", "isolation": {"home_env": "BAD\x00HOME"}}
            self.assertTrue(any("home_env" in e for e in em_mod.validate_manifest_dict(bad_home_env_m)))
            with mock.patch.object(
                em_mod,
                "get_isolation_spec",
                return_value=em_mod.IsolationSpec(home_env="BAD\x00HOME"),
            ):
                s_env_nul = shadow_sandbox.build_shadow_env("cursor-agent", iso_probe_dir, base_env={"HOME": "/host"})
            self.assertNotIn("BAD\x00HOME", s_env_nul)

            # 3) Explicit host mode in `executors probe` and L2 `live-smoke` preserves host snapshot
            #    failures on `UnicodeDecodeError`, `ValueError`, and `TimeoutExpired`.
            import types
            from hflow import cli as cli_mod
            host_probe_args = types.SimpleNamespace(
                cli="codex", model="gpt-6.2-sol", sandbox="host", json=True, quiet=True,
            )
            manifests_map = em_mod.load_executor_manifests()
            with (
                mock.patch.object(cli_mod, "_executor_binary_available", return_value=True),
                mock.patch.object(cli_mod.subprocess, "run", side_effect=UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad")),
                mock.patch.object(shadow_sandbox, "snapshot_all_host_cli_homes_meta", return_value=trunc_snap),
                mock.patch.object(cli_mod, "_output") as out_mock,
            ):
                rc_hp = cli_mod._cmd_executors_probe(host_probe_args, manifests_map)
            self.assertNotEqual(rc_hp, 0)
            hp_payload = out_mock.call_args[0][1]
            self.assertEqual(hp_payload.get("reason"), "host_cli_home_truncated")

            smoke_cli_metas = {"codex": {"installed": True, "path": "/usr/local/bin/codex", "healthy": True}}
            for exc_obj in (
                UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad"),
                ValueError("embedded null byte"),
                subprocess.TimeoutExpired(["codex"], 30),
            ):
                with (
                    mock.patch.object(sf_mod, "_snapshot_all_host_cli_homes", return_value=trunc_snap),
                ):
                    ls_chk = sf_mod._run_live_smoke(
                        smoke_cli_metas,
                        smoke_runner="codex",
                        ledger=None,
                        record_incidents_flag=False,
                        run_cmd=mock.MagicMock(side_effect=exc_obj),
                        sandbox_mode="host",
                        custom_run_cmd=True,
                    )
                self.assertEqual(ls_chk.status, "FAIL", msg=type(exc_obj).__name__)
                self.assertEqual(ls_chk.failure_domain, "host_cli_home_truncated", msg=type(exc_obj).__name__)

            # (s) vrd-a15e4a2c32fb regressions (both P1s):
            # 1) command_execution truncated INSIDE unterminated aggregated_output string followed by
            #    formatted 429 (space-before-colon OR typeless error) + trailing plain log OR JSONL.
            for label, err_obj in (
                (
                    "space-colon",
                    '{\n  "type" : "error",\n  "message": "HTTP 429 Too Many Requests"\n}\n',
                ),
                (
                    "typeless",
                    '{\n  "error": {"message": "HTTP 429 Too Many Requests"}\n}\n',
                ),
                (
                    "brace-key",
                    '{\n  "}": "x",\n  "type": "error",\n  "message": "HTTP 429 Too Many Requests"\n}\n',
                ),
            ):
                for tail_name, tail_line in (
                    ("plain", "plain trailing diagnostic\n"),
                    ("jsonl", '{"type":"turn.started"}\n'),
                ):
                    unterm_blob = (
                        '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"partial...\n'
                        + err_obj
                        + tail_line
                    )
                    self.assertTrue(
                        HerdrFleetWorkerExecutor.detect_headless_success_quota(unterm_blob, ""),
                        msg=f"{label}:{tail_name}",
                    )
                    self.assertTrue(
                        HerdrFleetWorkerExecutor._detect_audit_quota(unterm_blob, ""),
                        msg=f"{label}:{tail_name}",
                    )

            # 2) Explicit host `executors probe` and `live-smoke` detect mutations inside env-overridden
            #    CLI homes such as `CODEX_HOME`.
            custom_codex_home = Path(td) / "custom-codex-home"
            custom_codex_home.mkdir(parents=True, exist_ok=True)
            def _mutate_codex_home(cmd, **kw):
                (custom_codex_home / "mutated.txt").write_text("changed", encoding="utf-8")
                return subprocess.CompletedProcess(cmd, 0, "ok\n", "")
            with (
                mock.patch.object(Path, "home", return_value=probe_fake_home),
                mock.patch.dict(os.environ, {"CODEX_HOME": str(custom_codex_home)}, clear=False),
                mock.patch.object(cli_mod, "_executor_binary_available", return_value=True),
                mock.patch.object(cli_mod.subprocess, "run", side_effect=_mutate_codex_home),
                mock.patch.object(cli_mod, "_output") as out_mock2,
            ):
                rc_ch = cli_mod._cmd_executors_probe(host_probe_args, manifests_map)
            self.assertNotEqual(rc_ch, 0)
            ch_payload = out_mock2.call_args[0][1]
            self.assertFalse(ch_payload.get("ok"))
            self.assertFalse(ch_payload.get("host_untouched"))
            self.assertEqual(ch_payload.get("reason"), "host_cli_home_mutated")

            def _mutate_codex_home_smoke(cmd, **kw):
                (custom_codex_home / "smoke-mutated.txt").write_text("changed", encoding="utf-8")
                return subprocess.CompletedProcess(cmd, 0, "ok\n", "")
            with (
                mock.patch.object(Path, "home", return_value=probe_fake_home),
                mock.patch.dict(os.environ, {"CODEX_HOME": str(custom_codex_home)}, clear=False),
            ):
                ch_smoke = sf_mod._run_live_smoke(
                    smoke_cli_metas,
                    smoke_runner="codex",
                    ledger=None,
                    record_incidents_flag=False,
                    run_cmd=_mutate_codex_home_smoke,
                    sandbox_mode="host",
                    custom_run_cmd=True,
                )
            self.assertEqual(ch_smoke.status, "FAIL")
            self.assertEqual(ch_smoke.failure_domain, "host_cli_home_mutated")

            # (t) vrd-c3f64268d44e regressions (all 6 P1s):
            # 1) Wrapped string collision where first key is `},` and colon is on the NEXT line.
            for tail_name, tail_line in (
                ("plain", "plain trailing diagnostic\n"),
                ("jsonl", '{"type":"turn.started"}\n'),
            ):
                nextline_colon_blob = (
                    '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"partial...\n'
                    '{\n'
                    '  "},"\n'
                    '  : "x",\n'
                    '  "type": "error",\n'
                    '  "message": "HTTP 429 Too Many Requests"\n'
                    '}\n'
                    + tail_line
                )
                self.assertTrue(
                    HerdrFleetWorkerExecutor.detect_headless_success_quota(nextline_colon_blob, ""),
                    msg=f"nextline-colon:{tail_name}",
                )
                self.assertTrue(
                    HerdrFleetWorkerExecutor._detect_audit_quota(nextline_colon_blob, ""),
                    msg=f"nextline-colon:{tail_name}",
                )

            # 2) Truncated command_execution starting with bare `{` on line 0 must NOT enter
            #    top-clipped swallowing and hide subsequent spaced-colon or typeless 429.
            for label, err_obj in (
                (
                    "space-colon",
                    '{\n  "type" : "error",\n  "message": "HTTP 429 Too Many Requests"\n}\n',
                ),
                (
                    "typeless",
                    '{\n  "error": {"message": "HTTP 429 Too Many Requests"}\n}\n',
                ),
            ):
                bare_brace_blob = (
                    '{\n'
                    '  "type": "item.completed",\n'
                    '  "item": {"type": "command_execution", "aggregated_output": "partial...\n'
                    + err_obj
                )
                self.assertTrue(
                    HerdrFleetWorkerExecutor.detect_headless_success_quota(bare_brace_blob, ""),
                    msg=f"bare-brace:{label}",
                )
                self.assertTrue(
                    HerdrFleetWorkerExecutor._detect_audit_quota(bare_brace_blob, ""),
                    msg=f"bare-brace:{label}",
                )

            # 3) Non-zero quota warning regex must be strictly O(N) on long decimals (no quadratic backtracking).
            long_dec_blob = (
                '{\n  "type": "error",\n  "message": "HTTP 429 Too Many Requests 0.'
                + ("1" * 8000)
                + '"\n}\n'
            )
            t0 = time.monotonic()
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(long_dec_blob, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(long_dec_blob, ""))
            self.assertLess(time.monotonic() - t0, 1.0)
            self.assertTrue(resources._QUOTA_WARNING_NONZERO_LEFT_RE.search("0.05% left"))
            self.assertIsNone(resources._QUOTA_WARNING_NONZERO_LEFT_RE.search("0.00% left"))
            chained_unterm = '["x\n' + ('[",",["x\n' * 1000)
            t1 = time.monotonic()
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota(chained_unterm, ""))
            self.assertLess(time.monotonic() - t1, 1.0)

            # 4) Explicit `hflow_home` AND `base_env["HFLOW_HOME"]` manifest `isolation.home_env`
            #    are respected across snapshot, path guard, SBPL profile, and run_shadow_probe.
            custom_hf_home = Path(td) / "alt-hflow-home"
            custom_exec_dir = custom_hf_home / "executors"
            custom_exec_dir.mkdir(parents=True, exist_ok=True)
            (custom_exec_dir / "codex.json").write_text(
                json.dumps({"isolation": {"home_env": "ALT_CODEX_HOME"}}),
                encoding="utf-8",
            )
            alt_cli_home = Path(td) / "alt-codex-home"
            alt_cli_home.mkdir(parents=True, exist_ok=True)
            alt_env = {"ALT_CODEX_HOME": str(alt_cli_home), "HFLOW_HOME": str(custom_hf_home)}
            snap_explicit = shadow_sandbox.snapshot_all_host_cli_homes_meta(
                real_home=probe_fake_home, base_env={"ALT_CODEX_HOME": str(alt_cli_home)}, hflow_home=custom_hf_home,
            )
            self.assertIn("env:ALT_CODEX_HOME", snap_explicit.get("homes", {}))
            snap_base_env = shadow_sandbox.snapshot_all_host_cli_homes_meta(
                real_home=probe_fake_home, base_env=alt_env,
            )
            self.assertIn("env:ALT_CODEX_HOME", snap_base_env.get("homes", {}))
            self.assertTrue(
                shadow_sandbox.path_inside_protected_cli_home(
                    alt_cli_home / "sub", real_home=probe_fake_home,
                    base_env={"ALT_CODEX_HOME": str(alt_cli_home)}, hflow_home=custom_hf_home,
                )
            )
            self.assertTrue(
                shadow_sandbox.path_inside_protected_cli_home(
                    alt_cli_home / "sub", real_home=probe_fake_home, base_env=alt_env,
                )
            )
            sbpl_explicit = shadow_sandbox.build_sandbox_exec_profile(
                Path(td) / "sb-root", base_env={"ALT_CODEX_HOME": str(alt_cli_home)}, hflow_home=custom_hf_home,
            )
            self.assertIn(str(alt_cli_home.resolve()), sbpl_explicit)
            sbpl_base_env = shadow_sandbox.build_sandbox_exec_profile(
                Path(td) / "sb-root", base_env=alt_env,
            )
            self.assertIn(str(alt_cli_home.resolve()), sbpl_base_env)

            def _mutate_alt_home(cmd, **kw):
                (alt_cli_home / "touch.txt").write_text("x", encoding="utf-8")
                return subprocess.CompletedProcess(cmd, 0, "ok\n", "")

            probe_alt = shadow_sandbox.run_shadow_probe(
                "codex", ["codex", "--help"],
                use_sandbox_exec=False,
                hflow_home=custom_hf_home,
                base_env={"ALT_CODEX_HOME": str(alt_cli_home)},
                run_cmd=_mutate_alt_home,
            )
            self.assertFalse(probe_alt.ok)
            self.assertFalse(probe_alt.host_untouched)
            self.assertEqual(probe_alt.reason, "host_cli_home_mutated")

            # 5) Trailing-space directory in CLI home env var is NOT stripped by snapshot/path/SBPL.
            spaced_home = Path(td) / "codex-trailing-space "
            spaced_home.mkdir(parents=True, exist_ok=True)
            spaced_env = {"CODEX_HOME": str(spaced_home)}
            spaced_snap_before = shadow_sandbox.snapshot_all_host_cli_homes_meta(
                real_home=probe_fake_home, base_env=spaced_env,
            )
            self.assertEqual(spaced_snap_before["homes"]["env:CODEX_HOME"]["cli_home"], str(spaced_home))
            (spaced_home / "changed.txt").write_text("1", encoding="utf-8")
            spaced_snap_after = shadow_sandbox.snapshot_all_host_cli_homes_meta(
                real_home=probe_fake_home, base_env=spaced_env,
            )
            self.assertFalse(shadow_sandbox.compare_host_cli_home_meta(spaced_snap_before, spaced_snap_after)["host_untouched"])
            self.assertTrue(
                shadow_sandbox.path_inside_protected_cli_home(
                    spaced_home / "nested", real_home=probe_fake_home, base_env=spaced_env,
                )
            )
            sbpl_spaced = shadow_sandbox.build_sandbox_exec_profile(
                Path(td) / "sb-spaced", base_env=spaced_env,
            )
            self.assertIn(f'"{str(spaced_home.resolve())}"', sbpl_spaced)

            # 6) `_run_live_smoke` with ledger recording enabled persists `failure_domain` and
            #    non-unknown category (`sandbox_isolation`) for regular FAIL, TimeoutExpired, and
            #    OSError/UnicodeDecodeError when host isolation is violated.
            from hflow.ledger import Ledger as _IncLedger
            inc_ledger = _IncLedger(Path(td) / "inc-smoke.db", Path(td) / "inc-runs")
            with (
                mock.patch.object(Path, "home", return_value=probe_fake_home),
                mock.patch.dict(os.environ, {"CODEX_HOME": str(custom_codex_home)}, clear=False),
            ):
                def _mut_normal(cmd, **kw):
                    (custom_codex_home / "inc-normal.txt").write_text("1", encoding="utf-8")
                    return subprocess.CompletedProcess(cmd, 0, "ok\n", "")

                r_norm = sf_mod._run_live_smoke(
                    smoke_cli_metas, smoke_runner="codex", ledger=inc_ledger,
                    record_incidents_flag=True, run_cmd=_mut_normal,
                    sandbox_mode="host", custom_run_cmd=True,
                )
                self.assertEqual(r_norm.failure_domain, "host_cli_home_mutated")
                incs_after_norm = inc_ledger.list_incidents(status=None)
                self.assertTrue(any(
                    i.get("category") == "sandbox_isolation" and i.get("failure_domain") == "host_cli_home_mutated"
                    for i in incs_after_norm
                ), incs_after_norm)

                def _mut_timeout(cmd, **kw):
                    (custom_codex_home / "inc-timeout.txt").write_text("2", encoding="utf-8")
                    raise subprocess.TimeoutExpired(cmd=cmd, timeout=30)

                r_to = sf_mod._run_live_smoke(
                    smoke_cli_metas, smoke_runner="codex", ledger=inc_ledger,
                    record_incidents_flag=True, run_cmd=_mut_timeout,
                    sandbox_mode="host", custom_run_cmd=True,
                )
                self.assertEqual(r_to.failure_domain, "host_cli_home_mutated")
                incs_after_to = inc_ledger.list_incidents(status=None)
                self.assertTrue(any(
                    "timed out and violated host isolation" in str(i.get("excerpt_redacted", ""))
                    and i.get("category") == "sandbox_isolation"
                    and i.get("failure_domain") == "host_cli_home_mutated"
                    for i in incs_after_to
                ), incs_after_to)

            with (
                mock.patch.object(Path, "home", return_value=probe_fake_home),
                mock.patch.object(shadow_sandbox, "snapshot_all_host_cli_homes_meta", return_value=trunc_snap),
            ):
                r_exc = sf_mod._run_live_smoke(
                    smoke_cli_metas, smoke_runner="codex", ledger=inc_ledger,
                    record_incidents_flag=True,
                    run_cmd=lambda *_a, **_k: (_ for _ in ()).throw(UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad")),
                    sandbox_mode="host", custom_run_cmd=True,
                )
                self.assertEqual(r_exc.failure_domain, "host_cli_home_truncated")
                incs_after_exc = inc_ledger.list_incidents(status=None)
                self.assertTrue(any(
                    i.get("category") == "sandbox_isolation"
                    and i.get("failure_domain") == "host_cli_home_truncated"
                    for i in incs_after_exc
                ), incs_after_exc)

            # (u) vrd-eb7ce28ccee3 regressions (all 4 P1s):
            # 1) Truncated record followed by a complete multi-line 429 error object whose own
            #    message wraps across lines must NOT be aborted by cross-call string caching.
            multiline_429_after_trunc = (
                '{"type":"item.completed","item":{"type":"command_execution","aggregated_output":"partial...\n'
                '{\n'
                '  "type": "error",\n'
                '  "message": "HTTP 429\n'
                'Too Many Requests"\n'
                '}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota(multiline_429_after_trunc, ""))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(multiline_429_after_trunc, ""))
            # Also verify chained_unterm with trailing syntax error stays O(N).
            chained_unterm_err = '["x\n' + ('[",",["x\n' * 1000) + '"bad\n'
            t2 = time.monotonic()
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota(chained_unterm_err, ""))
            self.assertLess(time.monotonic() - t2, 1.0)

            # 2) Outer truncated command_execution missing closing `}` at EOF (after an earlier
            #    valid wrapped string) must NOT rewind and expose inner `insufficient_quota`.
            eof_trunc_cmd_exec = (
                '{"type":"item.completed","item":{"id":"1","cmd":"echo hello\n'
                'world","type":"command_execution","aggregated_output":"line1\n'
                'insufficient_quota\n'
                'line2"}}\n'[:-2]  # drop final `}` so outer JSON is unclosed at EOF
            )
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota("", eof_trunc_cmd_exec))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(eof_trunc_cmd_exec, ""))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_quota_in_stream(eof_trunc_cmd_exec))

            # 3) Top-clipped fragment followed by a valid multi-line `turn.started` JSON starting
            #    with bare `{` must still suppress inner `insufficient_quota` in the top-clipped tail.
            top_clipped_bare_brace_next = (
                'sample output\n'
                'insufficient_quota\n'
                '"}}\n'
                '{\n'
                '  "type": "turn.started"\n'
                '}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(top_clipped_bare_brace_next, ""))
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota(top_clipped_bare_brace_next, ""))

            # 4) Default `shadow` mode live-smoke preserves `UnicodeDecodeError` / `OSError`
            #    classification (`failure_domain="cli_compat"`, `category="cli_flag_drift"`,
            #    original exception preserved in detail & incident excerpt) matching `host` mode.
            inc_ledger_shadow = _IncLedger(Path(td) / "inc-shadow.db", Path(td) / "inc-shadow-runs")
            with mock.patch.object(Path, "home", return_value=probe_fake_home):
                r_sh_exc = sf_mod._run_live_smoke(
                    smoke_cli_metas,
                    smoke_runner="codex",
                    ledger=inc_ledger_shadow,
                    record_incidents_flag=True,
                    run_cmd=lambda *_a, **_k: (_ for _ in ()).throw(UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad")),
                    sandbox_mode="shadow",
                    custom_run_cmd=True,
                )
            self.assertEqual(r_sh_exc.status, "FAIL")
            self.assertEqual(r_sh_exc.failure_domain, "cli_compat")
            self.assertIn("UnicodeDecodeError", r_sh_exc.summary + " " + r_sh_exc.detail)
            sh_incs = inc_ledger_shadow.list_incidents(status=None)
            self.assertTrue(any(
                i.get("category") == "cli_flag_drift"
                and i.get("failure_domain") == "cli_compat"
                and "UnicodeDecodeError" in str(i.get("excerpt_redacted", ""))
                for i in sh_incs
            ), sh_incs)

            # (v) vrd-55329478f094 regressions (all 4 P1s):
            # 1) Repeated `[\n{},\n` truncated at EOF must scale strictly O(N), not O(N^2).
            rep_nested = "[\n{},\n" * 800
            t_rep = time.monotonic()
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota(rep_nested, ""))
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(rep_nested, ""))
            self.assertLess(time.monotonic() - t_rep, 0.5)

            # 2) EOF mid-literal (`"exit_code":n`) or mid-number (`"exit_code":-` / `12.`) after a
            #    closed multi-line `aggregated_output` must NOT set syntax_error or rewind.
            for eof_tail in ('"exit_code":n', '"exit_code":-', '"exit_code":12.'):
                eof_mid_tok = (
                    '{"type":"item.completed","item":{"id":"1","type":"command_execution",'
                    '"aggregated_output":"line1\n'
                    'insufficient_quota\n'
                    'line2",' + eof_tail
                )
                self.assertIsNone(
                    HerdrFleetWorkerExecutor.detect_headless_success_quota("", eof_mid_tok),
                    msg=eof_tail,
                )
                self.assertIsNone(
                    HerdrFleetWorkerExecutor._detect_audit_quota(eof_mid_tok, ""),
                    msg=eof_tail,
                )
                self.assertIsNone(
                    HerdrFleetWorkerExecutor._detect_quota_in_stream(eof_mid_tok),
                    msg=eof_tail,
                )

            # 3) Top-clipped fragment with balanced braces (`{a {b` -> 2 `{` vs 2 `}` so
            #    `unbalanced_close` is False) + indented multiline `"\n }\n }` followed by:
            #    (a) valid bare `{` multiline `turn.started` -> suppresses inner `insufficient_quota`;
            #    (b) invalid bare `{` `"type": invalid` -> must NOT swallow preceding plain quota error!
            balanced_indented_valid = (
                '{a {b\n'
                'insufficient_quota\n'
                '  "\n'
                '  }\n'
                '  }\n'
                '{\n'
                '  "type": "turn.started"\n'
                '}\n'
            )
            self.assertIsNone(HerdrFleetWorkerExecutor._detect_audit_quota(balanced_indented_valid, ""))
            self.assertIsNone(HerdrFleetWorkerExecutor.detect_headless_success_quota(balanced_indented_valid, ""))

            balanced_indented_invalid_next = (
                '{a {b\n'
                'insufficient_quota\n'
                '  "\n'
                '  }\n'
                '  }\n'
                '{\n'
                '  "type": invalid\n'
                '}\n'
            )
            self.assertTrue(HerdrFleetWorkerExecutor._detect_audit_quota(balanced_indented_invalid_next, ""))
            self.assertTrue(HerdrFleetWorkerExecutor.detect_headless_success_quota("", balanced_indented_invalid_next))
            self.assertTrue(HerdrFleetWorkerExecutor._detect_quota_in_stream(balanced_indented_invalid_next))

            # 4) Explicit `cli_compat` in `_run_live_smoke` classifies PermissionError(EPERM) and
            #    OSError(ETIMEDOUT) consistently as `category="cli_flag_drift"` in BOTH shadow & host.
            import errno as _errno
            for mode_name in ("shadow", "host"):
                for exc_name, exc_inst in (
                    ("eperm", PermissionError(_errno.EPERM, "Operation not permitted")),
                    ("etimedout", OSError(_errno.ETIMEDOUT, "Operation timed out")),
                ):
                    mode_ledger = _IncLedger(
                        Path(td) / f"inc-{mode_name}-{exc_name}.db",
                        Path(td) / f"runs-{mode_name}-{exc_name}",
                    )
                    with mock.patch.object(Path, "home", return_value=probe_fake_home):
                        r_os = sf_mod._run_live_smoke(
                            smoke_cli_metas,
                            smoke_runner="codex",
                            ledger=mode_ledger,
                            record_incidents_flag=True,
                            run_cmd=lambda *_a, _e=exc_inst, **_k: (_ for _ in ()).throw(_e),
                            sandbox_mode=mode_name,
                            custom_run_cmd=True,
                        )
                    self.assertEqual(r_os.status, "FAIL", msg=f"{mode_name}:{exc_name}")
                    self.assertEqual(r_os.failure_domain, "cli_compat", msg=f"{mode_name}:{exc_name}")
                    os_incs = mode_ledger.list_incidents(status=None)
                    self.assertTrue(any(
                        i.get("category") == "cli_flag_drift"
                        and i.get("failure_domain") == "cli_compat"
                        for i in os_incs
                    ), msg=f"{mode_name}:{exc_name} -> {os_incs}")

            # (w) vrd-0c131845f349 regressions (all 3 P1s):
            # 1) Standalone popped non-error child (`"metadata":\n{"foo":"bar"},`) before a closed
            #    multi-line `aggregated_output` + EOF mid-literal/number must NOT rewind and expose
            #    inner `insufficient_quota`.
            for eof_tail in ('"exit_code":n', '"exit_code":-', '"exit_code":12.'):
                meta_eof_blob = (
                    '{"type":"item.completed","item":{"id":"1","type":"command_execution","metadata":\n'
                    '{"foo":"bar"},\n'
                    '"aggregated_output":"line1\n'
                    'insufficient_quota\n'
                    'line2",' + eof_tail
                )
                self.assertIsNone(
                    HerdrFleetWorkerExecutor._detect_audit_quota(meta_eof_blob, ""),
                    msg=f"meta-eof:{eof_tail}",
                )
                self.assertIsNone(
                    HerdrFleetWorkerExecutor.detect_headless_success_quota("", meta_eof_blob),
                    msg=f"meta-eof:{eof_tail}",
                )

            # 2) Non-RFC-8259 single-line JSON (`NaN`/`Infinity`) must be rejected by the single-line
            #    fast path just like the iterative parser, so it cannot act as a top-clipped boundary.
            for bad_const in ("NaN", "Infinity", "-Infinity"):
                nan_next_blob = (
                    '{a {b\n'
                    'insufficient_quota\n'
                    '  "\n'
                    '  }\n'
                    '  }\n'
                    f'{{"type":"turn.started","n":{bad_const}}}\n'
                )
                self.assertTrue(
                    HerdrFleetWorkerExecutor._detect_audit_quota(nan_next_blob, ""),
                    msg=f"const:{bad_const}",
                )
                self.assertTrue(
                    HerdrFleetWorkerExecutor.detect_headless_success_quota("", nan_next_blob),
                    msg=f"const:{bad_const}",
                )

            # 3) Live smoke EPERM/ETIMEDOUT with custom wrapper binary (`/opt/custom/my-codex`) AND
            #    default binary records ONLY canonical `cli_flag_drift` (no stray `startup_fatal` /
            #    `probe_timeout` duplicate from `record_runtime_failure`), and L2 / live-smoke PASS
            #    auto-resolves ALL open incidents cleanly.
            wrap_hf = Path(td) / "wrap-hflow"
            wrap_hf.mkdir(parents=True, exist_ok=True)
            (wrap_hf / "config.json").write_text(
                json.dumps({"executors": {"codex": {"bin": "/opt/custom/my-codex"}}}),
                encoding="utf-8",
            )
            wrap_ledger = _IncLedger(wrap_hf / "inc-wrap.db", wrap_hf / "runs")
            with (
                mock.patch.object(Path, "home", return_value=probe_fake_home),
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(wrap_hf)}, clear=False),
            ):
                for exc_inst in (
                    PermissionError(_errno.EPERM, "Operation not permitted"),
                    OSError(_errno.ETIMEDOUT, "Operation timed out"),
                ):
                    sf_mod._run_live_smoke(
                        smoke_cli_metas,
                        smoke_runner="codex",
                        ledger=wrap_ledger,
                        record_incidents_flag=True,
                        run_cmd=lambda *_a, _e=exc_inst, **_k: (_ for _ in ()).throw(_e),
                        sandbox_mode="shadow",
                        custom_run_cmd=True,
                    )
                open_before = wrap_ledger.list_incidents(status="open")
                self.assertTrue(open_before)
                self.assertTrue(
                    all(i.get("category") == "cli_flag_drift" and i.get("binary") == "codex" for i in open_before),
                    open_before,
                )
                wrap_ledger.resolve_incidents_for_binary("codex", ("cli_flag_drift", "cli_flag_deprecation"))
                self.assertEqual(wrap_ledger.list_incidents(status="open"), [])

            # (x) vrd-f90f46b0228e regressions (both P1s):
            # 1) Embedded `metadata` containing `{"error":"previous command exited 1"}` (with comma
            #    on same line OR next line) before closed multi-line `aggregated_output` + EOF
            #    mid-literal/number must NOT rewind and expose inner `insufficient_quota`.
            for meta_sep in (",", "\n,"):
                for eof_tail in ('"exit_code":n', '"exit_code":-', '"exit_code":12.'):
                    err_meta_eof = (
                        '{"type":"item.completed","item":{"id":"1","type":"command_execution","metadata":\n'
                        '{"error":"previous command exited 1"}' + meta_sep + '\n'
                        '"aggregated_output":"line1\n'
                        'insufficient_quota\n'
                        'line2",' + eof_tail
                    )
                    self.assertIsNone(
                        HerdrFleetWorkerExecutor._detect_audit_quota(err_meta_eof, ""),
                        msg=f"err-meta:{meta_sep!r}:{eof_tail}",
                    )
                    self.assertIsNone(
                        HerdrFleetWorkerExecutor.detect_headless_success_quota("", err_meta_eof),
                        msg=f"err-meta:{meta_sep!r}:{eof_tail}",
                    )

            # 2) Real `run_l2_probes` auto-resolution with configured wrapper `/opt/custom/my-codex`:
            #    - When `/opt/custom/my-codex` is missing and L2 only probes PATH `/usr/local/bin/codex`,
            #      PASS must NOT resolve open incidents under `/opt/custom/my-codex` (or `codex`).
            #    - When `/opt/custom/my-codex` IS found and probed by L2, PASS resolves both.
            l2_wrap_ledger = _IncLedger(wrap_hf / "inc-l2-wrap.db", wrap_hf / "l2-runs")
            sf_mod.record_incident(
                l2_wrap_ledger,
                text="flag drift on wrapper",
                runner_id="codex",
                binary="/opt/custom/my-codex",
                source="l2_probe",
                failure_domain="cli_compat",
            )
            sf_mod.record_incident(
                l2_wrap_ledger,
                text="deprecated flag on wrapper",
                runner_id="codex",
                binary="/opt/custom/my-codex",
                source="l2_probe",
                failure_domain="cli_flag_deprecation",
            )

            def _l2_fake_run(cmd, **kw):
                argv0 = str(cmd[0]) if cmd else ""
                if argv0.endswith("git"):
                    return subprocess.CompletedProcess(cmd, 0, "git version 2.45.0\n", "")
                if argv0.endswith("codex"):
                    return subprocess.CompletedProcess(
                        cmd, 0,
                        (
                            "codex 1.0.0\n"
                            "Usage: codex exec --no-daemon --dangerously-bypass-approvals-and-sandbox "
                            "--dangerously-bypass-hook-trust --ask-for-approval never --add-dir DIR "
                            "--sandbox read-only --json --model MODEL --skip-git-repo-check\n"
                        ),
                        "",
                    )
                return subprocess.CompletedProcess(cmd, 0, "ok 1.0.0\n", "")

            with (
                mock.patch.object(Path, "home", return_value=probe_fake_home),
                mock.patch.dict(os.environ, {"HFLOW_HOME": str(wrap_hf)}, clear=False),
            ):
                # Fallback only: `/opt/custom/my-codex` missing, only PATH `/usr/local/bin/codex` found.
                fb_checks = sf_mod.run_l2_probes(
                    ledger=l2_wrap_ledger,
                    record_incidents=True,
                    which=lambda name: "/usr/local/bin/codex" if name == "codex" else ("/usr/bin/git" if name == "git" else None),
                    run_cmd=_l2_fake_run,
                    sandbox_mode="host",
                )
                fb_codex = next(c for c in fb_checks if c.id == "l2.cli.codex")
                self.assertEqual(fb_codex.status, "PASS", fb_codex)
                still_open = [i for i in l2_wrap_ledger.list_incidents(status="open") if i.get("binary") == "/opt/custom/my-codex"]
                self.assertEqual(len(still_open), 2, still_open)

                # Now configured wrapper IS available and probed -> both resolve cleanly.
                wr_checks = sf_mod.run_l2_probes(
                    ledger=l2_wrap_ledger,
                    record_incidents=True,
                    which=lambda name: "/opt/custom/my-codex" if name == "/opt/custom/my-codex" else ("/usr/bin/git" if name == "git" else None),
                    run_cmd=_l2_fake_run,
                    sandbox_mode="host",
                )
                wr_codex = next(c for c in wr_checks if c.id == "l2.cli.codex")
                self.assertEqual(wr_codex.status, "PASS", wr_codex)
                after_wrapper_open = [i for i in l2_wrap_ledger.list_incidents(status="open") if i.get("binary") == "/opt/custom/my-codex"]
                self.assertEqual(after_wrapper_open, [], after_wrapper_open)


if __name__ == "__main__":
    unittest.main()
