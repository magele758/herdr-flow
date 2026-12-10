"""Unit tests for official agy account switch and local Herdr batch reload."""

from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from hflow.agy_discovery import AgyTerminalInfo, ReloadPlanItem
from hflow.agy_switch import (
    AgySwitchOptions,
    AgySwitchReport,
    AuthSwitchResult,
    TerminalReloadResult,
    format_switch_report,
    get_agy_login_status,
    reload_herdr_terminals,
    reload_single_terminal,
    run_agy_switch,
    run_official_auth_switch,
    save_last_report,
)

CONV = "00000000-0000-4000-8000-000000000001"
OTHER_CONV = "00000000-0000-4000-8000-000000000002"
CWD = "/test/home/proj"
ACCOUNT_OLD = "Logged in as test@example.com (old)"
ACCOUNT_NEW = "Logged in as test@example.com (new)"


def proc(code: int = 0, stdout: str = "", stderr: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess([], code, stdout, stderr)


def terminal(address: str = "t1", **overrides: object) -> AgyTerminalInfo:
    data: dict[str, object] = {
        "address": address,
        "where": "demo / 1",
        "state": "live",
        "status_state": "idle",
        "fg_name": "agy",
        "fg_pid": 100,
        "fg_cwd": CWD,
        "root_cwd": CWD,
        "conversation_id": CONV,
        "conversation_source": "argv",
        "is_local": True,
        "is_shell_hosted": True,
    }
    data.update(overrides)
    return AgyTerminalInfo(**data)  # type: ignore[arg-type]


def plan_item(
    address: str = "t1",
    *,
    action: str = "reload",
    reason: str = "",
    command: str | None = None,
    term: AgyTerminalInfo | None = None,
) -> ReloadPlanItem:
    info = term or terminal(address)
    resume = command if command is not None else f"agy -r {CONV}"
    return ReloadPlanItem(
        terminal=info,
        action=action,
        reason=reason,
        resume_strategy="resume" if action == "reload" else "",
        resume_argv=["agy", "-r", CONV] if action == "reload" else [],
        resume_command=resume if action == "reload" else "",
    )


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self._lock = threading.Lock()

    def monotonic(self) -> float:
        with self._lock:
            return self.now

    def sleep(self, seconds: float) -> None:
        with self._lock:
            self.now += max(0.0, float(seconds))


class AgtSim:
    """Scripted `hc` for one terminal. Modes cover each quit/resume branch."""

    def __init__(
        self,
        mode: str,
        *,
        old_pid: int = 100,
        new_pid: int = 200,
        shell_pid: int = 50,
        foreground: dict[str, object] | None = None,
    ) -> None:
        self.mode = mode
        self.old_pid = old_pid
        self.new_pid = new_pid
        self.shell_pid = shell_pid
        self.foreground = foreground
        self.calls: list[list[str]] = []
        self.envs: list[dict[str, str]] = []
        self.quit_sent = False
        self.resume_sent = False
        self.ctrl_c = 0
        self.interrupt_seen = False
        self.killed = False
        self.killed_pid: int | None = None
        self.killed_sig: int | None = None

    def kill(self, pid: int, sig: int) -> None:
        self.killed = True
        self.killed_pid = pid
        self.killed_sig = sig

    def __call__(self, argv: list[str], kwargs: dict[str, object]) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        env = kwargs.get("env")
        if isinstance(env, dict):
            self.envs.append(env)
        self.assert_safe(kwargs)
        command = argv[1] if len(argv) > 1 else ""
        if command == "get":
            if self.mode == "get_rc":
                return proc(1, stderr="terminal missing")
            if self.mode == "bad_json":
                return proc(0, stdout="not-json")
            return proc(0, stdout=json.dumps(self.view()))
        if command == "interrupt":
            self.interrupt_seen = True
            return proc(0)
        if command == "keys":
            self.ctrl_c += 1
            return proc(0)
        if command == "send":
            text = argv[-1] if argv else ""
            if text == "/quit":
                self.quit_sent = True
                return proc(0)
            self.resume_sent = True
            if self.mode == "resume_fail":
                return proc(1, stderr="send failed")
            return proc(0)
        return proc(1, stderr="unexpected hc command")

    def assert_safe(self, kwargs: dict[str, object]) -> None:
        if kwargs.get("stdin") is not subprocess.DEVNULL:
            raise AssertionError("hc call missing stdin=DEVNULL")
        env = kwargs.get("env")
        if not isinstance(env, dict) or "HC_TERMINAL_ID" in env:
            raise AssertionError("hc env did not strip HC_TERMINAL_ID")

    def view(self) -> dict[str, object]:
        if self.mode == "paused":
            return self._agy("paused")
        if self.mode == "takeover_working" and self.quit_sent:
            data = self._agy("working")
            foreground = data["foreground"]
            assert isinstance(foreground, dict)
            foreground["pid"] = self.old_pid + 50
            return data
        if self.mode == "working_after_quit" and self.quit_sent:
            return self._agy("working")
        if self.mode == "vim_after_quit" and self.quit_sent:
            return {
                "state": "live",
                "status": {"state": "idle", "app": ""},
                "foreground": {
                    "name": "vim",
                    "pid": self.shell_pid,
                    "argv": ["vim", "notes.txt"],
                    "cwd": CWD,
                },
            }
        if self.mode == "not_live":
            data = self._agy("idle")
            data["state"] = "finished"
            return data
        if self.mode == "not_agy":
            return self._shell()
        if self.mode == "blocked":
            return self._agy("blocked")
        if self.mode == "working":
            return self._agy("working")
        if self.mode == "interrupt" and not self.interrupt_seen:
            return self._agy("working")
        if self.mode == "resume_dead" and self.resume_sent:
            data = self._shell()
            data["state"] = "finished"
            return data
        if self.mode == "dead_quit" and self.quit_sent:
            data = self._agy("idle")
            data["state"] = "finished"
            return data
        if self.resume_sent and self.mode not in {"resume_timeout", "resume_dead"}:
            data = self._agy("idle")
            foreground = data["foreground"]
            assert isinstance(foreground, dict)
            foreground["pid"] = self.new_pid
            return data
        if self.mode in {"resume_timeout", "resume_dead"} and self.quit_sent:
            return self._shell()
        if self.mode == "timeout":
            return self._agy("idle")
        if self.mode == "pid_changed":
            data = self._agy("idle")
            if self.quit_sent:
                foreground = data["foreground"]
                assert isinstance(foreground, dict)
                foreground["pid"] = self.old_pid + 1
            return data
        if self.mode == "sigterm":
            return self._shell() if self.killed else self._agy("idle")
        if self.mode == "ctrl_c":
            return self._shell() if self.ctrl_c >= 2 else self._agy("idle")
        if self.mode == "ctrl_c_once":
            return self._shell() if self.ctrl_c >= 1 else self._agy("idle")
        if self.quit_sent:
            return self._shell()
        if self.mode == "interrupt":
            return self._agy("idle")
        return self._agy("idle")

    def _agy(self, status: str) -> dict[str, object]:
        foreground: dict[str, object] = {
            "name": "agy",
            "pid": self.old_pid,
            "argv": ["agy"],
            "cwd": CWD,
        }
        if self.foreground:
            foreground.update(self.foreground)
        return {
            "state": "live",
            "status": {"state": status, "app": "antigravity"},
            "foreground": foreground,
        }

    def _shell(self) -> dict[str, object]:
        return {
            "state": "live",
            "status": {"state": "idle", "app": ""},
            "foreground": {
                "name": "zsh",
                "pid": self.shell_pid,
                "argv": ["zsh"],
                "cwd": CWD,
            },
        }


def hc_runner(sim: AgtSim):
    def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        if argv and argv[0] == "lsof":
            return proc(1, stderr="no files")
        if not argv or argv[0] != "hc":
            raise AssertionError(f"unexpected command {argv}")
        return sim(list(argv), kwargs)

    return run_cmd


def options(**overrides: object) -> AgySwitchOptions:
    data: dict[str, object] = {"quit_timeout": 2.0, "resume_timeout": 1.0, "concurrency": 4}
    data.update(overrides)
    return AgySwitchOptions(**data)  # type: ignore[arg-type]


def reload_one(mode: str, *, opt: AgySwitchOptions | None = None, item: ReloadPlanItem | None = None):
    sim = AgtSim(mode)
    clock = FakeClock()
    result = reload_single_terminal(
        item or plan_item(),
        options=opt or options(),
        run_cmd=hc_runner(sim),
        kill_pid=sim.kill,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
    )
    return result, sim


class LoginStatusTests(unittest.TestCase):
    def test_status_prefers_stdout_and_binds_capture_kwargs(self) -> None:
        seen: dict[str, object] = {}

        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            seen["argv"] = argv
            seen["kwargs"] = kwargs
            return proc(0, stdout="  ready  \n", stderr="ignored")

        ok, text = get_agy_login_status(run_cmd=run_cmd, timeout=3.5)
        self.assertTrue(ok)
        self.assertEqual(text, "ready")
        self.assertEqual(seen["argv"], ["agy", "login", "--status"])
        kwargs = seen["kwargs"]
        assert isinstance(kwargs, dict)
        self.assertIs(kwargs["stdin"], subprocess.DEVNULL)
        self.assertTrue(kwargs["capture_output"])
        self.assertTrue(kwargs["text"])
        self.assertFalse(kwargs["check"])
        self.assertEqual(kwargs["timeout"], 3.5)
        self.assertNotIn("env", kwargs)

    def test_status_falls_back_to_stderr_and_nonzero(self) -> None:
        def empty_stdout(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            return proc(0, stdout="", stderr=" signed-out \n")

        ok, text = get_agy_login_status(run_cmd=empty_stdout)
        self.assertTrue(ok)
        self.assertEqual(text, "signed-out")

        def failed(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            return proc(2, stdout="", stderr="not logged in")

        ok, text = get_agy_login_status(run_cmd=failed)
        self.assertFalse(ok)
        self.assertEqual(text, "not logged in")

    def test_status_converts_oserror_and_timeout(self) -> None:
        def boom(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            raise OSError("agy missing")

        ok, text = get_agy_login_status(run_cmd=boom)
        self.assertFalse(ok)
        self.assertIn("agy missing", text)

        def expired(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            raise subprocess.TimeoutExpired(argv, kwargs.get("timeout"))

        ok, text = get_agy_login_status(run_cmd=expired)
        self.assertFalse(ok)
        self.assertTrue(text)

    def test_default_status_runner_binds_devnull(self) -> None:
        with patch("hflow.agy_switch.subprocess.run", return_value=proc(0, stdout="ok")) as run:
            ok, text = get_agy_login_status()
        self.assertTrue(ok)
        self.assertEqual(text, "ok")
        self.assertEqual(run.call_args.args[0], ["agy", "login", "--status"])
        self.assertIs(run.call_args.kwargs["stdin"], subprocess.DEVNULL)


class AuthSwitchTests(unittest.TestCase):
    def _status(self, replies: list[tuple[int, str]]):
        cursor = {"n": 0}

        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            self.assertEqual(argv, ["agy", "login", "--status"])
            self.assertIs(kwargs.get("stdin"), subprocess.DEVNULL)
            rc, text = replies[cursor["n"]]
            cursor["n"] += 1
            return proc(rc, stdout=text)

        return run_cmd

    def test_happy_path_tolerates_nonzero_logout_and_usage(self) -> None:
        calls: list[tuple[list[str], dict[str, object]]] = []

        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            calls.append((list(argv), kwargs))
            if argv == ["agy", "logout"]:
                return proc(1, stderr="already signed out")
            if argv == ["agy", "usage"]:
                return proc(3)
            return proc(0)

        result = run_official_auth_switch(
            run_cmd=self._status([(0, ACCOUNT_OLD), (0, ACCOUNT_NEW)]),
            run_interactive=interactive,
        )
        self.assertTrue(result.ok)
        self.assertTrue(result.executed)
        self.assertFalse(result.cancelled)
        self.assertEqual(result.old_status, ACCOUNT_OLD)
        self.assertEqual(result.new_status, ACCOUNT_NEW)
        self.assertEqual(result.logout_rc, 1)
        self.assertEqual(result.login_rc, 0)
        self.assertEqual(result.usage_rc, 3)
        self.assertEqual(result.error, "")
        self.assertEqual(
            [item[0] for item in calls],
            [["agy", "logout"], ["agy", "login", "--no-browser"], ["agy", "usage"]],
        )
        for _argv, kwargs in calls:
            self.assertIsNone(kwargs["stdin"])
            self.assertIsNone(kwargs["stdout"])
            self.assertIsNone(kwargs["stderr"])
            self.assertFalse(kwargs["check"])

    def test_browser_login_and_quiet_stderr_sink(self) -> None:
        calls: list[tuple[list[str], dict[str, object]]] = []

        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            calls.append((list(argv), kwargs))
            return proc(0)

        result = run_official_auth_switch(
            use_browser=True,
            quiet=True,
            run_cmd=self._status([(0, ACCOUNT_OLD), (0, ACCOUNT_NEW)]),
            run_interactive=interactive,
        )
        self.assertTrue(result.ok)
        self.assertEqual(calls[1][0], ["agy", "login"])
        self.assertNotIn("--no-browser", calls[1][0])
        self.assertIs(calls[0][1]["stdout"], sys.stderr)
        self.assertIs(calls[0][1]["stderr"], sys.stderr)
        self.assertIsNone(calls[0][1]["stdin"])

    def test_logout_keyboard_interrupt_cancels_before_login(self) -> None:
        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            raise KeyboardInterrupt

        result = run_official_auth_switch(
            run_cmd=self._status([(0, ACCOUNT_OLD)]),
            run_interactive=interactive,
        )
        self.assertFalse(result.ok)
        self.assertTrue(result.cancelled)
        self.assertTrue(result.executed)
        self.assertEqual(result.error, "cancelled_by_user")
        self.assertEqual(result.old_status, ACCOUNT_OLD)
        self.assertIsNone(result.login_rc)

    def test_login_keyboard_interrupt_sets_cancelled_by_user(self) -> None:
        seen: list[list[str]] = []

        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            seen.append(list(argv))
            if argv[1] == "login":
                raise KeyboardInterrupt
            return proc(0)

        result = run_official_auth_switch(
            run_cmd=self._status([(0, ACCOUNT_OLD)]),
            run_interactive=interactive,
        )
        self.assertEqual(seen, [["agy", "logout"], ["agy", "login", "--no-browser"]])
        self.assertFalse(result.ok)
        self.assertTrue(result.cancelled)
        self.assertEqual(result.error, "cancelled_by_user")
        self.assertEqual(result.logout_rc, 0)
        self.assertIsNone(result.usage_rc)

    def test_login_failure_stops_before_status_and_usage(self) -> None:
        seen: list[list[str]] = []

        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            seen.append(list(argv))
            return proc(0 if argv[1] == "logout" else 4)

        result = run_official_auth_switch(
            run_cmd=self._status([(0, ACCOUNT_OLD)]),
            run_interactive=interactive,
        )
        self.assertFalse(result.ok)
        self.assertEqual(result.error, "login_failed")
        self.assertEqual(result.login_rc, 4)
        self.assertEqual(seen, [["agy", "logout"], ["agy", "login", "--no-browser"]])

    def test_unverified_status_skips_usage(self) -> None:
        seen: list[list[str]] = []

        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            seen.append(list(argv))
            return proc(0)

        result = run_official_auth_switch(
            run_cmd=self._status([(0, ACCOUNT_OLD), (1, "still signed out")]),
            run_interactive=interactive,
        )
        self.assertFalse(result.ok)
        self.assertEqual(result.error, "login_status_unverified")
        self.assertEqual(result.new_status, "still signed out")
        self.assertEqual(result.login_rc, 0)
        self.assertIsNone(result.usage_rc)
        self.assertNotIn(["agy", "usage"], seen)

    def test_default_interactive_runner_keeps_stdout_for_json_mode(self) -> None:
        with patch("hflow.agy_switch.subprocess.run", return_value=proc(0)) as run:
            result = run_official_auth_switch(
                quiet=True,
                run_cmd=self._status([(0, ACCOUNT_OLD), (0, ACCOUNT_NEW)]),
            )
        self.assertTrue(result.ok)
        commands = [call.args[0] for call in run.call_args_list]
        self.assertEqual(
            commands,
            [["agy", "logout"], ["agy", "login", "--no-browser"], ["agy", "usage"]],
        )
        for call in run.call_args_list:
            self.assertIsNone(call.kwargs["stdin"])
            self.assertIs(call.kwargs["stdout"], sys.stderr)
            self.assertIs(call.kwargs["stderr"], sys.stderr)


class ReloadTests(unittest.TestCase):
    def setUp(self) -> None:
        self._env = patch.dict(os.environ, {"HC_TERMINAL_ID": "caller-term", "HFLOW_MARKER": "kept"})
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()

    def test_skip_action_does_not_call_hc(self) -> None:
        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            raise AssertionError(argv)

        result = reload_single_terminal(
            plan_item(action="skip", reason="remote"),
            options=options(),
            run_cmd=run_cmd,
        )
        self.assertEqual(result.status, "skipped")
        self.assertEqual(result.reason, "remote")
        self.assertEqual(result.address, "t1")

    def test_slash_quit_reloads_and_strips_hc_terminal_id(self) -> None:
        result, sim = reload_one("slash")
        self.assertEqual(result.status, "reloaded")
        self.assertEqual(result.quit_method, "slash_quit")
        self.assertEqual(result.old_pid, 100)
        self.assertEqual(result.new_pid, 200)
        self.assertGreaterEqual(result.elapsed_ms, 300)
        self.assertEqual(result.conversation_id, CONV)
        self.assertEqual(result.resume_command, f"agy -r {CONV}")
        sends = [call for call in sim.calls if call[1] == "send"]
        self.assertEqual(sends[0], ["hc", "send", "t1", "/quit"])
        self.assertEqual(sends[1], ["hc", "send", "t1", f"agy -r {CONV}"])
        self.assertEqual(sim.ctrl_c, 0)
        self.assertFalse(sim.killed)
        self.assertTrue(sim.envs)
        for env in sim.envs:
            self.assertNotIn("HC_TERMINAL_ID", env)
            self.assertEqual(env["HFLOW_MARKER"], "kept")

    def test_ctrl_c_twice_is_the_fallback(self) -> None:
        result, sim = reload_one("ctrl_c")
        self.assertEqual(result.status, "reloaded")
        self.assertEqual(result.quit_method, "ctrl_c_2x")
        self.assertEqual(result.new_pid, 200)
        keys = [call for call in sim.calls if call[1] == "keys"]
        self.assertEqual(keys, [["hc", "keys", "t1", "ctrl+c"], ["hc", "keys", "t1", "ctrl+c"]])
        self.assertFalse(sim.killed)

    def test_force_sigterm_after_graceful_quit_fails(self) -> None:
        result, sim = reload_one("sigterm", opt=options(force=True, quit_timeout=1.0))
        self.assertEqual(result.status, "reloaded")
        self.assertEqual(result.quit_method, "sigterm")
        self.assertEqual(result.new_pid, 200)
        self.assertTrue(sim.killed)
        self.assertEqual(sim.killed_pid, 100)
        self.assertEqual(sim.killed_sig, signal.SIGTERM)
        self.assertEqual(sim.ctrl_c, 2)

    def test_quit_timeout_never_sends_resume(self) -> None:
        result, sim = reload_one("timeout", opt=options(force=False, quit_timeout=1.0))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.reason, "quit_timeout")
        self.assertIsNone(result.new_pid)
        self.assertEqual(sim.ctrl_c, 2)
        self.assertFalse(sim.killed)
        self.assertFalse(sim.resume_sent)
        self.assertFalse(any(call[-1] != "/quit" and call[1] == "send" for call in sim.calls))

    def test_changed_pid_is_not_killed_even_with_force(self) -> None:
        result, sim = reload_one("pid_changed", opt=options(force=True, quit_timeout=1.0))
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.reason, "session_changed")
        self.assertEqual(sim.ctrl_c, 0)
        self.assertFalse(sim.killed)
        self.assertFalse(sim.resume_sent)

    def test_ctrl_c_is_not_sent_to_a_working_replacement(self) -> None:
        for mode, reason in (
            ("takeover_working", "session_changed"),
            ("working_after_quit", "state_changed_during_login"),
        ):
            with self.subTest(mode=mode):
                result, sim = reload_one(mode, opt=options(force=True, quit_timeout=1.0))
                self.assertEqual(result.status, "failed")
                self.assertEqual(result.reason, reason)
                self.assertEqual(sim.ctrl_c, 0)
                self.assertTrue(sim.quit_sent)
                self.assertFalse(sim.resume_sent)
                self.assertFalse(sim.killed)

    def test_terminal_death_on_quit_and_resume_are_distinct(self) -> None:
        dead, sim = reload_one("dead_quit")
        self.assertEqual(dead.status, "failed")
        self.assertEqual(dead.reason, "terminal_exited_on_quit")
        self.assertFalse(sim.resume_sent)

        gone, sim = reload_one("resume_dead")
        self.assertEqual(gone.status, "failed")
        self.assertEqual(gone.reason, "terminal_exited_on_resume")
        self.assertEqual(gone.quit_method, "slash_quit")
        self.assertTrue(sim.resume_sent)

    def test_resume_send_failure_and_resume_timeout(self) -> None:
        failed, sim = reload_one("resume_fail")
        self.assertEqual(failed.status, "failed")
        self.assertEqual(failed.reason, "resume_send_failed")
        self.assertEqual(failed.quit_method, "slash_quit")
        self.assertTrue(sim.resume_sent)

        timed, _sim = reload_one("resume_timeout", opt=options(resume_timeout=0.5))
        self.assertEqual(timed.status, "failed")
        self.assertEqual(timed.reason, "resume_timeout")
        self.assertEqual(timed.quit_method, "slash_quit")

    def test_reverify_guards_skip_without_quit(self) -> None:
        for mode, reason in (
            ("not_live", "not_live"),
            ("get_rc", "not_live"),
            ("bad_json", "not_live"),
            ("not_agy", "exited_during_login"),
            ("blocked", "state_changed_during_login"),
            ("working", "state_changed_during_login"),
            ("paused", "state_changed_during_login"),
        ):
            with self.subTest(mode=mode):
                result, sim = reload_one(mode, opt=options(include_working=False))
                self.assertEqual(result.status, "skipped")
                self.assertEqual(result.reason, reason)
                self.assertFalse(sim.quit_sent)
                self.assertFalse(sim.resume_sent)

    def test_include_working_interrupts_then_reloads(self) -> None:
        result, sim = reload_one("interrupt", opt=options(include_working=True))
        self.assertEqual(result.status, "reloaded")
        self.assertEqual(result.quit_method, "slash_quit")
        self.assertEqual(result.new_pid, 200)
        self.assertTrue(sim.interrupt_seen)
        commands = [call[1] for call in sim.calls]
        self.assertLess(commands.index("interrupt"), commands.index("send"))

    def test_replacement_session_is_not_quit_or_resumed(self) -> None:
        cases = (
            {"pid": 300, "argv": ["agy", "-r", OTHER_CONV]},
            {"argv": ["agy", "-r", OTHER_CONV]},
        )
        for foreground in cases:
            with self.subTest(foreground=foreground):
                sim = AgtSim("slash", foreground=foreground)
                clock = FakeClock()
                result = reload_single_terminal(
                    plan_item(),
                    options=options(),
                    run_cmd=hc_runner(sim),
                    kill_pid=sim.kill,
                    sleep_fn=clock.sleep,
                    monotonic_fn=clock.monotonic,
                )
                self.assertEqual(result.status, "failed")
                self.assertEqual(result.reason, "session_changed")
                self.assertFalse(sim.quit_sent)
                self.assertFalse(sim.resume_sent)
                self.assertFalse(sim.killed)
                self.assertFalse(any(call[1] == "send" for call in sim.calls))

    def test_unconfirmed_replacement_process_is_not_restored(self) -> None:
        sim = AgtSim("slash", foreground={"pid": 300, "argv": ["agy"]})

        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv and argv[0] == "lsof":
                return proc(1, stderr="no files")
            return sim(list(argv), kwargs)

        clock = FakeClock()
        result = reload_single_terminal(
            plan_item(),
            options=options(),
            run_cmd=run_cmd,
            kill_pid=sim.kill,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
        )
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.reason, "session_changed")
        self.assertFalse(sim.quit_sent)
        self.assertFalse(sim.resume_sent)

    def test_same_process_log_switch_is_not_restored(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            log = Path(raw) / "antigravity-cli" / "log" / "cli-100.log"
            log.parent.mkdir(parents=True)
            log.write_text(
                f"INFO Created conversation {CONV}\n"
                f"INFO Switching to conversation {OTHER_CONV}\n",
                encoding="utf-8",
            )
            sim = AgtSim("slash", foreground={"argv": ["agy", "-r", CONV]})

            def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
                if argv and argv[0] == "lsof":
                    self.assertEqual(argv[-1], "100")
                    return proc(0, stdout=f"p100\nn{log}\n")
                return sim(list(argv), kwargs)

            clock = FakeClock()
            result = reload_single_terminal(
                plan_item(),
                options=options(),
                run_cmd=run_cmd,
                kill_pid=sim.kill,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
            )
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.reason, "session_changed")
        self.assertFalse(sim.quit_sent)
        self.assertFalse(sim.resume_sent)
        self.assertFalse(any(call[1] == "send" for call in sim.calls))

    def test_same_conversation_new_pid_still_reloads(self) -> None:
        sim = AgtSim("slash", foreground={"pid": 300, "argv": ["agy", "-r", CONV]})
        clock = FakeClock()
        result = reload_single_terminal(
            plan_item(),
            options=options(),
            run_cmd=hc_runner(sim),
            kill_pid=sim.kill,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
        )
        self.assertEqual(result.status, "reloaded")
        self.assertEqual(result.old_pid, 300)
        self.assertEqual(result.new_pid, 200)
        sends = [call for call in sim.calls if call[1] == "send"]
        self.assertEqual(sends[0], ["hc", "send", "t1", "/quit"])
        self.assertEqual(sends[1], ["hc", "send", "t1", f"agy -r {CONV}"])

    def test_status_change_during_open_file_check_skips_without_quit(self) -> None:
        cases = (
            ("working", "skipped", "state_changed_during_login"),
            ("blocked", "skipped", "state_changed_during_login"),
            ("not_live", "skipped", "not_live"),
            ("not_agy", "skipped", "exited_during_login"),
        )
        for mode, status, reason in cases:
            with self.subTest(mode=mode):
                sim = AgtSim("slash")

                def run_cmd(
                    argv: list[str],
                    sim: AgtSim = sim,
                    mode: str = mode,
                    **kwargs: object,
                ) -> subprocess.CompletedProcess[str]:
                    if argv and argv[0] == "lsof":
                        sim.mode = mode
                        return proc(1, stderr="no files")
                    return sim(list(argv), kwargs)

                clock = FakeClock()
                result = reload_single_terminal(
                    plan_item(),
                    options=options(),
                    run_cmd=run_cmd,
                    kill_pid=sim.kill,
                    sleep_fn=clock.sleep,
                    monotonic_fn=clock.monotonic,
                )
                self.assertEqual(result.status, status)
                self.assertEqual(result.reason, reason)
                self.assertFalse(sim.quit_sent)
                self.assertFalse(sim.resume_sent)
                self.assertFalse(any(call[1] in {"send", "keys", "interrupt"} for call in sim.calls))

        sim = AgtSim("slash")

        def run_cmd_pid(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv and argv[0] == "lsof":
                sim.foreground = {"pid": 300}
                return proc(1, stderr="no files")
            return sim(list(argv), kwargs)

        clock = FakeClock()
        result = reload_single_terminal(
            plan_item(),
            options=options(),
            run_cmd=run_cmd_pid,
            kill_pid=sim.kill,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
        )
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.reason, "session_changed")
        self.assertFalse(sim.quit_sent)
        self.assertFalse(any(call[1] == "send" for call in sim.calls))

    def test_first_ctrl_c_back_to_shell_resumes_without_second(self) -> None:
        result, sim = reload_one("ctrl_c_once")
        self.assertEqual(result.status, "reloaded")
        self.assertEqual(result.quit_method, "ctrl_c_2x")
        self.assertEqual(result.new_pid, 200)
        keys = [call for call in sim.calls if call[1] == "keys"]
        self.assertEqual(keys, [["hc", "keys", "t1", "ctrl+c"]])
        sends = [call for call in sim.calls if call[1] == "send"]
        self.assertEqual(sends[0], ["hc", "send", "t1", "/quit"])
        self.assertEqual(sends[1], ["hc", "send", "t1", f"agy -r {CONV}"])
        self.assertTrue(sim.resume_sent)

    def test_stale_argv_live_log_resumes_active_conversation(self) -> None:
        old = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        new = OTHER_CONV
        with tempfile.TemporaryDirectory(prefix="hflow-agy-") as raw:
            log = Path(raw) / "antigravity-cli" / "log" / "cli-100.log"
            log.parent.mkdir(parents=True)
            log.write_text(f"INFO Switching to conversation {new}\n", encoding="utf-8")
            sim = AgtSim("slash", foreground={"argv": ["agy", "-r", old]})

            def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
                if argv and argv[0] == "lsof":
                    self.assertEqual(argv[-1], "100")
                    return proc(0, stdout=f"p100\nn{log}\n")
                return sim(list(argv), kwargs)

            clock = FakeClock()
            item = plan_item(
                command=f"agy -r {new}",
                term=terminal(conversation_id=new, fg_pid=100, fg_argv=["agy", "-r", old]),
            )
            result = reload_single_terminal(
                item,
                options=options(),
                run_cmd=run_cmd,
                kill_pid=sim.kill,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
            )
        self.assertEqual(result.status, "reloaded")
        self.assertEqual(result.reason, "")
        self.assertEqual(result.conversation_id, new)
        self.assertEqual(result.quit_method, "slash_quit")
        self.assertEqual(result.new_pid, 200)
        sends = [call for call in sim.calls if call[1] == "send"]
        self.assertEqual(sends, [
            ["hc", "send", "t1", "/quit"],
            ["hc", "send", "t1", f"agy -r {new}"],
        ])

    def test_vim_after_quit_does_not_receive_resume(self) -> None:
        result, sim = reload_one("vim_after_quit")
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.reason, "foreground_not_shell")
        self.assertEqual(result.quit_method, "slash_quit")
        self.assertTrue(sim.quit_sent)
        self.assertFalse(sim.resume_sent)
        self.assertFalse(any(call[1] == "send" and call[-1] != "/quit" for call in sim.calls))

    def test_blocked_stays_skipped_when_include_working(self) -> None:
        result, sim = reload_one("blocked", opt=options(include_working=True))
        self.assertEqual(result.status, "skipped")
        self.assertEqual(result.reason, "state_changed_during_login")
        self.assertFalse(sim.interrupt_seen)

    def test_oserror_on_get_is_not_live(self) -> None:
        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            raise OSError("hc down")

        clock = FakeClock()
        result = reload_single_terminal(
            plan_item(),
            options=options(),
            run_cmd=run_cmd,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
        )
        self.assertEqual(result.status, "skipped")
        self.assertEqual(result.reason, "not_live")

    def test_concurrent_reload_preserves_plan_order(self) -> None:
        slow = AgtSim("slash", old_pid=100, new_pid=200, shell_pid=50)
        fast = AgtSim("slash", old_pid=110, new_pid=210, shell_pid=60)
        sims = {"slow": slow, "fast": fast}
        barrier = threading.Barrier(2)
        clock = FakeClock()

        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv and argv[0] == "lsof":
                return proc(1, stderr="no files")
            address = argv[3] if argv[1] == "get" else argv[2]
            if argv[1] == "send" and argv[-1] == "/quit":
                barrier.wait(timeout=2)
            return sims[address](list(argv), kwargs)

        plan = [
            plan_item("skip-a", action="skip", reason="self"),
            plan_item("slow", term=terminal("slow", fg_pid=100)),
            plan_item("fast", term=terminal("fast", fg_pid=110)),
            plan_item("skip-b", action="skip", reason="blocked"),
        ]
        results = reload_herdr_terminals(
            plan,
            options=options(concurrency=4),
            run_cmd=run_cmd,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
        )
        self.assertEqual([item.address for item in results], ["skip-a", "slow", "fast", "skip-b"])
        self.assertEqual(
            [item.status for item in results],
            ["skipped", "reloaded", "reloaded", "skipped"],
        )
        self.assertEqual(results[1].new_pid, 200)
        self.assertEqual(results[2].new_pid, 210)
        self.assertEqual(results[3].reason, "blocked")


class ReportTests(unittest.TestCase):
    def test_save_last_report_is_atomic_and_secret_free(self) -> None:
        report = AgySwitchReport(
            ok=True,
            dry_run=False,
            reload_only=False,
            no_reload=False,
            auth=AuthSwitchResult(executed=True, ok=True, old_status=ACCOUNT_OLD, new_status=ACCOUNT_NEW),
            results=[TerminalReloadResult(address="t1", where="demo / 1", cwd=CWD, status="reloaded")],
            reloaded_count=1,
            summary="Antigravity 账号切换\n",
        )
        with tempfile.TemporaryDirectory() as raw:
            state = Path(raw)
            target = state / "agy-switch-last.json"
            target.write_text('{"partial": true}\n', encoding="utf-8")
            with patch("hflow.agy_switch.os.replace", side_effect=OSError("disk")):
                self.assertEqual(save_last_report(report, state_dir=state), "")
            self.assertEqual(target.read_text(encoding="utf-8"), '{"partial": true}\n')
            self.assertEqual(list(state.glob(".agy-switch-*")), [])
            self.assertEqual(report.snapshot_path, "")

            path = save_last_report(report, state_dir=state)
            self.assertEqual(path, str(target))
            saved = json.loads(target.read_text(encoding="utf-8"))
            self.assertEqual(saved, report.to_dict())
            self.assertEqual(saved["snapshot_path"], path)
            text = target.read_text(encoding="utf-8")
            self.assertIn("test@example.com", text)
            self.assertIn("/test/home/proj", text)
            self.assertNotIn("HC_TERMINAL_ID", text)
            self.assertNotIn("/Users/", text)

        with tempfile.TemporaryDirectory() as raw:
            home = Path(raw)
            with patch("hflow.agy_switch.hflow_home", return_value=home):
                path = save_last_report(report, state_dir=None)
            self.assertEqual(Path(path), home / "agy-switch-last.json")
            self.assertTrue(Path(path).is_file())

    def test_format_switch_report_includes_hint_counts_and_table(self) -> None:
        report = AgySwitchReport(
            ok=True,
            dry_run=True,
            reload_only=False,
            no_reload=False,
            auth=AuthSwitchResult(ok=True, old_status=ACCOUNT_OLD, new_status=ACCOUNT_OLD),
            results=[
                TerminalReloadResult(
                    address="t1", where="demo / 1", status="planned", old_pid=100, resume_command=f"agy -r {CONV}",
                ),
                TerminalReloadResult(
                    address="t2", where="demo / 2", status="skipped", reason="blocked", old_state="blocked",
                ),
            ],
            skipped_count=1,
            planned_count=1,
            warnings=["skipped remote terminal"],
        )
        text = format_switch_report(report)
        self.assertIn("演练", text)
        self.assertIn(ACCOUNT_OLD, text)
        self.assertIn("重载 0", text)
        self.assertIn("跳过 1", text)
        self.assertIn("计划 1", text)
        self.assertIn("t1", text)
        self.assertIn("t2", text)
        self.assertIn("计划中", text)
        self.assertIn("已跳过", text)
        self.assertIn("blocked", text)
        self.assertIn(f"agy -r {CONV}", text)
        self.assertIn("demo / 1", text)
        self.assertIn("skipped remote terminal", text)
        self.assertIn("hflow agy-switch --reload-only", text)

        report.results = [TerminalReloadResult(address="t1", status="reloaded", new_pid=200, quit_method="slash_quit")]
        report.reloaded_count = 1
        report.skipped_count = 0
        report.planned_count = 0
        report.warnings = []
        quiet = format_switch_report(report)
        self.assertNotIn("hflow agy-switch --reload-only", quiet)
        self.assertIn("slash_quit", quiet)
        self.assertIn("已重载", quiet)


class RunAgySwitchTests(unittest.TestCase):
    def setUp(self) -> None:
        self._env = patch.dict(os.environ, {"HC_TERMINAL_ID": "caller-term", "HFLOW_MARKER": "kept"})
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()

    def _patch_discovery(self, plan: list[ReloadPlanItem], warnings: list[str] | None = None):
        discovered = [item.terminal for item in plan]
        notes = list(warnings or [])

        def discover(**kwargs: object) -> tuple[list[AgyTerminalInfo], list[str]]:
            self.discover_kwargs = kwargs
            return discovered, notes

        def planner(terminals: list[AgyTerminalInfo], **kwargs: object) -> list[ReloadPlanItem]:
            self.plan_kwargs = kwargs
            self.plan_terminals = terminals
            return plan

        return (
            patch("hflow.agy_discovery.discover_herdr_agy_terminals", discover),
            patch("hflow.agy_discovery.plan_herdr_reloads", planner),
        )

    def test_happy_switch_and_reload_saves_report(self) -> None:
        sim = AgtSim("slash")
        status_n = {"n": 0}
        interactive_calls: list[list[str]] = []

        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv and argv[0] == "lsof":
                return proc(1, stderr="no files")
            if argv[:3] == ["agy", "login", "--status"]:
                self.assertIs(kwargs.get("stdin"), subprocess.DEVNULL)
                status_n["n"] += 1
                text = ACCOUNT_OLD if status_n["n"] == 1 else ACCOUNT_NEW
                return proc(0, stdout=text)
            return sim(list(argv), kwargs)

        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            interactive_calls.append(list(argv))
            self.assertIsNone(kwargs.get("stdin"))
            return proc(0)

        item = plan_item("t1")
        discover, planner = self._patch_discovery([item], ["one remote terminal was ignored"])
        clock = FakeClock()
        with tempfile.TemporaryDirectory() as raw, discover, planner:
            report = run_agy_switch(
                options(include_working=False, continue_only=True, target_terminals=("t1", "t9")),
                current_terminal_id="self-term",
                run_cmd=run_cmd,
                run_interactive=interactive,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                state_dir=Path(raw),
            )
            self.assertTrue(report.snapshot_path.endswith("agy-switch-last.json"))
            saved = json.loads(Path(report.snapshot_path).read_text(encoding="utf-8"))
        self.assertTrue(report.ok)
        self.assertEqual(report.reloaded_count, 1)
        self.assertEqual(report.failed_count, 0)
        self.assertEqual(report.results[0].status, "reloaded")
        self.assertEqual(report.results[0].quit_method, "slash_quit")
        self.assertTrue(report.auth.executed)
        self.assertTrue(report.auth.ok)
        self.assertEqual(report.auth.old_status, ACCOUNT_OLD)
        self.assertEqual(report.auth.new_status, ACCOUNT_NEW)
        self.assertEqual(
            interactive_calls,
            [["agy", "logout"], ["agy", "login", "--no-browser"], ["agy", "usage"]],
        )
        self.assertEqual(self.discover_kwargs["current_terminal_id"], "self-term")
        self.assertFalse(self.plan_kwargs["include_working"])
        self.assertTrue(self.plan_kwargs["continue_only"])
        self.assertEqual(tuple(self.plan_kwargs["target_terminals"]), ("t1", "t9"))
        self.assertEqual(report.warnings, ["one remote terminal was ignored"])
        self.assertIn("已重载", report.summary)
        self.assertIn(ACCOUNT_NEW, report.summary)
        self.assertEqual(saved["ok"], True)
        self.assertEqual(saved["reloaded_count"], 1)
        self.assertNotIn("HC_TERMINAL_ID", json.dumps(saved))
        allowed = {
            ("agy", "login", "--status"),
            ("agy", "logout"),
            ("agy", "login", "--no-browser"),
            ("agy", "usage"),
        }
        self.assertIn(tuple(interactive_calls[0]), {("agy", "logout")})
        for call in interactive_calls:
            self.assertIn(tuple(call), allowed)

    def test_cancel_and_login_failure_do_not_touch_herdr(self) -> None:
        item = plan_item("t1")
        skip = plan_item("t2", action="skip", reason="remote")

        def status(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            self.assertEqual(argv[0], "agy")
            return proc(0, stdout=ACCOUNT_OLD)

        def cancel(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            raise KeyboardInterrupt

        discover, planner = self._patch_discovery([item, skip])
        with tempfile.TemporaryDirectory() as raw, patch(
            "hflow.agy_switch.reload_herdr_terminals",
            side_effect=AssertionError("touched"),
        ):
            with discover, planner:
                cancelled = run_agy_switch(
                    options(),
                    run_cmd=status,
                    run_interactive=cancel,
                    state_dir=Path(raw),
                )
        self.assertFalse(cancelled.ok)
        self.assertTrue(cancelled.auth.cancelled)
        self.assertEqual([row.status for row in cancelled.results], ["skipped", "skipped"])
        self.assertEqual(cancelled.results[0].reason, "auth_aborted")
        self.assertEqual(cancelled.results[1].reason, "remote")
        self.assertEqual(cancelled.skipped_count, 2)

        def fail_login(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv[1] == "login":
                return proc(9)
            return proc(0)

        discover, planner = self._patch_discovery([item, skip])
        with patch("hflow.agy_switch.reload_herdr_terminals", side_effect=AssertionError("touched")):
            with discover, planner:
                failed = run_agy_switch(options(), run_cmd=status, run_interactive=fail_login)
        self.assertFalse(failed.ok)
        self.assertEqual(failed.auth.error, "login_failed")
        self.assertEqual(failed.auth.login_rc, 9)
        self.assertEqual(failed.results[0].reason, "auth_aborted")
        self.assertFalse(failed.auth.cancelled)

    def test_dry_run_is_read_only(self) -> None:
        calls: list[list[str]] = []
        item = plan_item("t1")
        blocked = plan_item(
            "t2",
            action="skip",
            reason="blocked",
            term=terminal("t2", status_state="blocked", fg_pid=120),
        )

        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            calls.append(list(argv))
            self.assertEqual(argv, ["agy", "login", "--status"])
            self.assertIs(kwargs.get("stdin"), subprocess.DEVNULL)
            return proc(0, stdout=ACCOUNT_OLD)

        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            raise AssertionError(f"dry-run invoked {argv}")

        discover, planner = self._patch_discovery([item, blocked], ["warn"])
        with tempfile.TemporaryDirectory() as raw:
            with discover, planner, patch(
                "hflow.agy_switch.reload_herdr_terminals",
                side_effect=AssertionError("touched"),
            ):
                report = run_agy_switch(
                    options(dry_run=True, include_working=True, target_terminals=("t1",)),
                    current_terminal_id="self-term",
                    run_cmd=run_cmd,
                    run_interactive=interactive,
                    state_dir=Path(raw),
                )
            self.assertEqual(list(Path(raw).glob("agy-switch-last.json")), [])
        self.assertTrue(report.ok)
        self.assertTrue(report.dry_run)
        self.assertFalse(report.auth.executed)
        self.assertEqual(report.auth.old_status, ACCOUNT_OLD)
        self.assertEqual([row.status for row in report.results], ["planned", "skipped"])
        self.assertEqual(report.results[1].reason, "blocked")
        self.assertEqual(report.planned_count, 1)
        self.assertEqual(report.skipped_count, 1)
        self.assertEqual(report.snapshot_path, "")
        self.assertIn("hflow agy-switch --reload-only", report.summary)
        self.assertEqual(calls, [["agy", "login", "--status"]])
        self.assertEqual(self.discover_kwargs["current_terminal_id"], "self-term")
        self.assertTrue(self.plan_kwargs["include_working"])

    def test_reload_only_skips_auth_and_no_reload_skips_discovery(self) -> None:
        sim = AgtSim("slash")

        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv and argv[0] == "lsof":
                return proc(1, stderr="no files")
            self.assertEqual(argv[0], "hc")
            return sim(list(argv), kwargs)

        def interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            raise AssertionError(f"reload-only invoked {argv}")

        discover, planner = self._patch_discovery([plan_item("t1")])
        clock = FakeClock()
        with tempfile.TemporaryDirectory() as raw, discover, planner:
            report = run_agy_switch(
                options(reload_only=True),
                run_cmd=run_cmd,
                run_interactive=interactive,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                state_dir=Path(raw),
            )
        self.assertTrue(report.ok)
        self.assertTrue(report.reload_only)
        self.assertFalse(report.auth.executed)
        self.assertEqual(report.results[0].status, "reloaded")
        self.assertIn("仅重载", report.summary)

        seen: list[list[str]] = []

        def auth_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            seen.append(list(argv))
            return proc(0, stdout=ACCOUNT_NEW)

        def auth_interactive(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            seen.append(list(argv))
            self.assertIsNone(kwargs.get("stdin"))
            return proc(0)

        with patch("hflow.agy_discovery.discover_herdr_agy_terminals", side_effect=AssertionError("discovered")), \
             patch("hflow.agy_discovery.plan_herdr_reloads", side_effect=AssertionError("planned")), \
             patch("hflow.agy_switch.reload_herdr_terminals", side_effect=AssertionError("reloaded")):
            with tempfile.TemporaryDirectory() as raw:
                report = run_agy_switch(
                    options(no_reload=True, use_browser=True, quiet=True),
                    run_cmd=auth_cmd,
                    run_interactive=auth_interactive,
                    state_dir=Path(raw),
                )
                self.assertTrue(Path(report.snapshot_path).is_file())
        self.assertTrue(report.ok)
        self.assertTrue(report.no_reload)
        self.assertEqual(report.results, [])
        self.assertEqual(report.auth.new_status, ACCOUNT_NEW)
        self.assertIn(["agy", "login"], seen)
        self.assertNotIn(["agy", "login", "--no-browser"], seen)
        self.assertNotIn("hc", {argv[0] for argv in seen})

    def test_reload_failure_marks_report_not_ok(self) -> None:
        sim = AgtSim("timeout")

        def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv and argv[0] == "lsof":
                return proc(1, stderr="no files")
            return sim(list(argv), kwargs)

        discover, planner = self._patch_discovery([plan_item("t1")])
        clock = FakeClock()
        with discover, planner:
            report = run_agy_switch(
                options(reload_only=True, quit_timeout=1.0, force=False),
                run_cmd=run_cmd,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
            )
        self.assertFalse(report.ok)
        self.assertEqual(report.failed_count, 1)
        self.assertEqual(report.results[0].reason, "quit_timeout")
        self.assertFalse(sim.resume_sent)
        self.assertIn("失败 1", report.summary)

    def test_reload_only_fails_when_hc_ls_fails(self) -> None:
        def listing_failure(stdout: str = "", stderr: str = "", code: int = 0, error: BaseException | None = None):
            def run_cmd(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
                self.assertEqual(argv[:2], ["hc", "ls"])
                self.assertIs(kwargs.get("stdin"), subprocess.DEVNULL)
                if error is not None:
                    raise error
                return proc(code, stdout=stdout, stderr=stderr)

            return run_cmd

        cases = (
            (listing_failure(code=2, stderr="boom"), "hc ls exited"),
            (listing_failure(stdout="not-json"), "hc ls returned invalid JSON"),
            (listing_failure(stdout="[]"), "hc ls returned invalid JSON"),
            (listing_failure(stdout="{}"), "hc ls returned invalid JSON"),
            (listing_failure(stdout='{"ok": true}'), "hc ls returned invalid JSON"),
            (listing_failure(error=OSError("hc missing")), "hc ls failed"),
        )
        for run_cmd, prefix in cases:
            with self.subTest(prefix=prefix):
                report = run_agy_switch(options(reload_only=True), run_cmd=run_cmd)
                self.assertFalse(report.ok)
                self.assertEqual(report.reloaded_count, 0)
                self.assertEqual(report.results, [])
                self.assertTrue(report.warnings and report.warnings[0].startswith(prefix))

        def empty_listing(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            self.assertEqual(argv[:2], ["hc", "ls"])
            return proc(0, stdout='{"terminals": []}')

        empty = run_agy_switch(options(reload_only=True), run_cmd=empty_listing)
        self.assertTrue(empty.ok)
        self.assertEqual(empty.warnings, [])
        self.assertEqual(empty.results, [])

        def dry_run_listing(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv[:2] == ["hc", "ls"]:
                return proc(2, stderr="boom")
            self.assertEqual(argv, ["agy", "login", "--status"])
            return proc(0, stdout=ACCOUNT_OLD)

        dry = run_agy_switch(options(dry_run=True), run_cmd=dry_run_listing)
        self.assertFalse(dry.ok)
        self.assertTrue(dry.warnings[0].startswith("hc ls exited"))


if __name__ == "__main__":
    unittest.main()
