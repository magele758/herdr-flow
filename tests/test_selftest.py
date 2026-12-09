"""Unit tests and incident fixture auto-replay for hflow staircase selftest (L0-L3)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest import mock

from hflow import cli, resources, selftest, v1_driver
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


class L2ProbesAndL3EvolutionTests(unittest.TestCase):
    def test_l2_all_uninstalled_graceful_skip_and_exit_ok(self) -> None:
        def fake_which(name: str) -> str | None:
            return "/usr/bin/git" if name == "git" else None

        def fake_run(cmd, **_kw):
            if cmd[0] == "/usr/bin/git":
                return _proc("git version 2.45.0\n")
            return _proc("", returncode=1)

        with TemporaryDirectory() as tmp:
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

        with TemporaryDirectory() as tmp:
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

        with TemporaryDirectory() as tmp:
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
        state = {"smoke_out": "HFLOW_SMOKE_OK\n", "smoke_rc": 0}

        def fake_run(cmd, **_kw):
            if cmd[0].endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--help" in cmd:
                return _proc(grok_help)
            if "--version" in cmd:
                return _proc("1.0.100\n")
            return _proc(state["smoke_out"], returncode=state["smoke_rc"])

        with TemporaryDirectory() as tmp:
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None):
                rep_ok = selftest.run_selftest(
                    "l2", ledger=ledger, live_smoke=True, smoke_runner="grok",
                    which=fake_which, run_cmd=fake_run,
                )
                smoke_chk = next(c for c in rep_ok.checks if c.id == "l2.live_smoke")
                self.assertEqual(smoke_chk.status, "PASS")

                state["smoke_out"] = "authentication failed: 401"
                state["smoke_rc"] = 1
                rep_fail = selftest.run_selftest(
                    "l2", ledger=ledger, live_smoke=True, smoke_runner="grok",
                    which=fake_which, run_cmd=fake_run,
                )
                smoke_chk2 = next(c for c in rep_fail.checks if c.id == "l2.live_smoke")
                self.assertEqual(smoke_chk2.status, "FAIL")
                self.assertTrue(ledger.list_incidents(status="open"))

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
            with mock.patch.object(selftest, "model_stack", None):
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

        with TemporaryDirectory() as tmp:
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
                        profile = rm._profile("grok")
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


if __name__ == "__main__":
    unittest.main()
