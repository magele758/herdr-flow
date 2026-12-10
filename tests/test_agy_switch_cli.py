"""CLI wiring tests for `hflow agy-switch`. The switch core is mocked."""

from __future__ import annotations

import argparse
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
import unittest
from unittest.mock import patch

from hflow import agy_switch, cli
from hflow.agy_switch import AgySwitchOptions, AgySwitchReport, TerminalReloadResult
from hflow.contracts import CONTROL_PLANE_COMMANDS, EXIT_FAILED, EXIT_FORBIDDEN, EXIT_INVALID_INPUT, EXIT_OK


def _report(**overrides) -> AgySwitchReport:
    payload = {
        "ok": True,
        "dry_run": False,
        "reload_only": False,
        "no_reload": False,
        "summary": "账号已切换，重载 1 个终端",
        "reloaded_count": 1,
        "results": [TerminalReloadResult(address="pane:alpha", status="reloaded", where="local")],
        "warnings": ["skipped blocked"],
    }
    payload.update(overrides)
    return AgySwitchReport(**payload)


class AgySwitchCliTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {}, clear=False)
        env.start()
        self.addCleanup(env.stop)
        for key in tuple(os.environ):
            if key.startswith("HFLOW_"):
                del os.environ[key]

    def call(self, *args, worker=False):
        stdout, stderr = StringIO(), StringIO()
        env = {"HFLOW_WORKER": "1"} if worker else {}
        with patch.dict(os.environ, env), redirect_stdout(stdout), redirect_stderr(stderr):
            code = cli.main(list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def test_subcommand_is_control_plane_and_worker_blocked_before_parse(self):
        self.assertIn("agy-switch", CONTROL_PLANE_COMMANDS)
        with patch.object(cli, "build_parser") as build, patch.object(cli.agy_switch, "run_agy_switch") as run:
            code, out, err = self.call("agy-switch", "--not-a-real-flag", "--quit-timeout", worker=True)
        self.assertEqual(code, EXIT_FORBIDDEN)
        self.assertEqual(out, "")
        self.assertIn("HFLOW_WORKER=1", err)
        self.assertIn("agy-switch", err)
        build.assert_not_called()
        run.assert_not_called()
        code, out, err = self.call("agy-switch", "--not-a-real-flag")
        self.assertEqual(code, EXIT_INVALID_INPUT)
        self.assertEqual(out, "")
        self.assertIn("unrecognized arguments", err)

    def test_parser_registers_flags_without_abbreviation(self):
        parser = cli.build_parser()
        subparsers = next(action for action in parser._actions if isinstance(action, argparse._SubParsersAction))
        command = subparsers.choices["agy-switch"]
        self.assertFalse(command.allow_abbrev)
        self.assertIs(command.get_default("func"), cli.cmd_agy_switch)
        self.assertEqual(command.get_default("quit_timeout"), agy_switch.DEFAULT_QUIT_TIMEOUT_SECS)
        self.assertEqual(command.get_default("resume_timeout"), agy_switch.DEFAULT_RESUME_TIMEOUT_SECS)
        self.assertEqual(command.get_default("concurrency"), agy_switch.DEFAULT_CONCURRENCY)
        self.assertIsNone(command.get_default("terminals"))
        flags = {token for action in command._actions for token in action.option_strings}
        self.assertTrue({
            "-f", "--force", "--reload-only", "--no-reload", "--dry-run", "--include-working",
            "--continue-only", "--browser", "--terminal", "--quit-timeout", "--resume-timeout",
            "--concurrency", "--json",
        }.issubset(flags))
        code, out, err = self.call("agy-switch", "--for")
        self.assertEqual(code, EXIT_INVALID_INPUT, err or out)
        self.assertIn("unrecognized arguments", err)

    def test_flags_map_to_options_and_json_uses_report_dict(self):
        report = _report(dry_run=True, reload_only=True, summary="")
        formatted = "计划：重载 pane:alpha"
        with patch.object(cli.agy_switch, "run_agy_switch", return_value=report) as run, \
                patch.object(cli.agy_switch, "format_switch_report", return_value=formatted) as fmt:
            code, out, err = self.call(
                "agy-switch", "-f", "--reload-only", "--dry-run", "--include-working", "--continue-only",
                "--browser", "--terminal", " pane:alpha , pane:beta ", "--terminal", "pane:gamma,pane:alpha",
                "--quit-timeout", "3.5", "--resume-timeout", "9", "--concurrency", "4", "--json",
            )
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(err, "")
        self.assertEqual(json.loads(out), report.to_dict())
        self.assertEqual(out, json.dumps(report.to_dict(), ensure_ascii=False, indent=2) + "\n")
        run.assert_called_once_with(AgySwitchOptions(
            force=True,
            reload_only=True,
            no_reload=False,
            dry_run=True,
            include_working=True,
            continue_only=True,
            use_browser=True,
            target_terminals=("pane:alpha", "pane:beta", "pane:gamma", "pane:alpha"),
            quit_timeout=3.5,
            resume_timeout=9.0,
            concurrency=4,
            quiet=True,
        ))
        fmt.assert_called_once_with(report)

    def test_defaults_no_reload_and_human_summary(self):
        with patch.object(cli.agy_switch, "run_agy_switch", return_value=_report()) as run, \
                patch.object(cli.agy_switch, "format_switch_report") as fmt:
            code, out, err = self.call("agy-switch")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(out, "账号已切换，重载 1 个终端\n")
        fmt.assert_not_called()
        run.assert_called_once_with(AgySwitchOptions(
            target_terminals=(),
            quit_timeout=agy_switch.DEFAULT_QUIT_TIMEOUT_SECS,
            resume_timeout=agy_switch.DEFAULT_RESUME_TIMEOUT_SECS,
            concurrency=agy_switch.DEFAULT_CONCURRENCY,
            quiet=False,
        ))

        report = _report(no_reload=True, summary="仅完成官方切号")
        with patch.object(cli.agy_switch, "run_agy_switch", return_value=report) as run, \
                patch.object(cli.agy_switch, "format_switch_report") as fmt:
            code, out, err = self.call("agy-switch", "--no-reload", "--terminal", ",", "--terminal", "pane:beta")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(out, "仅完成官方切号\n")
        fmt.assert_not_called()
        options = run.call_args.args[0]
        self.assertTrue(options.no_reload)
        self.assertFalse(options.reload_only or options.quiet or options.use_browser)
        self.assertEqual(options.target_terminals, ("pane:beta",))

    def test_empty_summary_uses_formatter_and_failed_report_exits_failed(self):
        ok_report = _report(summary="")
        formatted = "人类可读摘要"
        with patch.object(cli.agy_switch, "run_agy_switch", return_value=ok_report), \
                patch.object(cli.agy_switch, "format_switch_report", return_value=formatted) as fmt:
            code, out, err = self.call("agy-switch", "--concurrency", "1")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(out, formatted + "\n")
        fmt.assert_called_once_with(ok_report)

        failed = _report(ok=False, summary="登录失败", failed_count=1, reloaded_count=0)
        with patch.object(cli.agy_switch, "run_agy_switch", return_value=failed) as run, \
                patch.object(cli.agy_switch, "format_switch_report") as fmt:
            code, out, err = self.call("agy-switch", "--json", "--concurrency", "32")
        self.assertEqual(code, EXIT_FAILED, err)
        self.assertEqual(err, "")
        self.assertEqual(json.loads(out), failed.to_dict())
        self.assertFalse(json.loads(out)["ok"])
        fmt.assert_not_called()
        self.assertEqual(run.call_args.args[0].concurrency, 32)
        self.assertTrue(run.call_args.args[0].quiet)

    def test_validation_failures_return_invalid_input_without_side_effects(self):
        cases = [
            (("agy-switch", "--reload-only", "--no-reload"), "--reload-only 与 --no-reload 不能同时使用"),
            (("agy-switch", "--quit-timeout", "0"), "--quit-timeout 必须为大于 0 的有限数"),
            (("agy-switch", "--quit-timeout", "-1"), "--quit-timeout 必须为大于 0 的有限数"),
            (("agy-switch", "--quit-timeout", "nan"), "--quit-timeout 必须为大于 0 的有限数"),
            (("agy-switch", "--quit-timeout", "inf"), "--quit-timeout 必须为大于 0 的有限数"),
            (("agy-switch", "--resume-timeout", "0"), "--resume-timeout 必须为大于 0 的有限数"),
            (("agy-switch", "--resume-timeout=-inf"), "--resume-timeout 必须为大于 0 的有限数"),
            (("agy-switch", "--concurrency", "0"), "--concurrency 必须为 1 到 32 的整数"),
            (("agy-switch", "--concurrency", "33"), "--concurrency 必须为 1 到 32 的整数"),
            (("agy-switch", "--concurrency", "-5"), "--concurrency 必须为 1 到 32 的整数"),
            (("agy-switch", "--quit-timeout", "nope"), "invalid float value"),
            (("agy-switch", "--concurrency", "1.5"), "invalid int value"),
        ]
        for argv, expected in cases:
            with self.subTest(argv=argv), patch.object(cli.agy_switch, "run_agy_switch") as run:
                code, out, err = self.call(*argv)
                self.assertEqual(code, EXIT_INVALID_INPUT)
                self.assertEqual(out, "")
                self.assertIn(expected, err)
                run.assert_not_called()
