"""Unit tests for local Herdr agy discovery and reload planning."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shlex
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from hflow import agy_discovery as ad


U_ARGV = "11111111-1111-4111-8111-111111111111"
U_LOG = "22222222-2222-4222-8222-222222222222"
U_LOG2 = "33333333-3333-4333-8333-333333333333"
U_DB = "44444444-4444-4444-8444-444444444444"
U_FLAGS = "55555555-5555-4555-8555-555555555555"
U_A = "66666666-6666-4666-8666-666666666666"
U_B = "77777777-7777-4777-8777-777777777777"
U_UPPER = "AABBCCDD-1111-4111-8111-111111111111"
CWD = "/test/home/project"
CWD_B = "/test/home/other"


def proc(code: int = 0, stdout: str = "", stderr: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess([], code, stdout, stderr)


def term(address: str, **overrides: object) -> ad.AgyTerminalInfo:
    info = ad.AgyTerminalInfo(
        address=address,
        is_shell_hosted=True,
        status_state="idle",
        fg_argv=["agy", "--model", "gemini-4-neon"],
        conversation_id=U_ARGV,
    )
    for key, value in overrides.items():
        setattr(info, key, value)
    return info


class ContractConstantTests(unittest.TestCase):
    def test_wave0_sets_stay_intact(self) -> None:
        self.assertEqual(ad.SHELL_NAMES, frozenset({
            "zsh", "bash", "sh", "fish", "nu", "dash", "ksh", "tcsh", "csh",
        }))
        self.assertEqual(ad.ELIGIBLE_STATES, frozenset({"idle", "done", "error", ""}))
        self.assertEqual(ad.WORKING_STATES, frozenset({"working"}))
        self.assertEqual(ad.BLOCKED_STATES, frozenset({"blocked"}))
        self.assertEqual(ad.DEFAULT_LOG_TAIL_BYTES, 524288)
        self.assertIsNotNone(ad.UUID_RE.fullmatch(U_ARGV))
        self.assertEqual(len(ad.CONVERSATION_LOG_PATTERNS), 1)


class EnvAndAddressTests(unittest.TestCase):
    def test_sanitize_hc_env_drops_terminal_id_and_stringifies(self) -> None:
        env = ad.sanitize_hc_env({"HC_TERMINAL_ID": "t1", "PATH": "/usr/bin", "N": 1})
        self.assertNotIn("HC_TERMINAL_ID", env)
        self.assertEqual(env["PATH"], "/usr/bin")
        self.assertEqual(env["N"], "1")

    def test_sanitize_hc_env_defaults_to_process_environment(self) -> None:
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-self", "HFLOW_SENTINEL": "1"}):
            env = ad.sanitize_hc_env()
        self.assertNotIn("HC_TERMINAL_ID", env)
        self.assertEqual(env["HFLOW_SENTINEL"], "1")

    def test_is_local_address(self) -> None:
        self.assertTrue(ad.is_local_address("t3"))
        self.assertTrue(ad.is_local_address("  t3  "))
        self.assertFalse(ad.is_local_address("vps/t1"))
        self.assertFalse(ad.is_local_address(" machine/t7 "))
        self.assertFalse(ad.is_local_address(""))
        self.assertFalse(ad.is_local_address("   "))


class ClassificationTests(unittest.TestCase):
    def test_hflow_worker_name_and_labels(self) -> None:
        self.assertTrue(ad.is_hflow_worker_terminal("HF-Worker", None))
        self.assertTrue(ad.is_hflow_worker_terminal("  hf-shard  ", {}))
        self.assertFalse(ad.is_hflow_worker_terminal("prefix-hf-worker", {}))
        self.assertFalse(ad.is_hflow_worker_terminal("hf", {}))
        self.assertFalse(ad.is_hflow_worker_terminal(None, None))
        self.assertTrue(ad.is_hflow_worker_terminal("notes", {"hflow.role": "shard"}))
        self.assertTrue(ad.is_hflow_worker_terminal("notes", {"hflow_batch": "1"}))
        self.assertTrue(ad.is_hflow_worker_terminal("notes", {"herdr.flow": "run"}))
        self.assertTrue(ad.is_hflow_worker_terminal("notes", {"herdr.flow.run": "run"}))
        self.assertFalse(ad.is_hflow_worker_terminal("notes", {"herdr.flux": "1"}))
        self.assertFalse(ad.is_hflow_worker_terminal("notes", {"xhflow.role": "1"}))
        self.assertFalse(ad.is_hflow_worker_terminal("notes", {"note": "hflow.role"}))

    def test_agy_terminal_signals(self) -> None:
        self.assertTrue(ad.is_agy_terminal({"agent": "antigravity", "argv": ["zsh"]}))
        self.assertTrue(ad.is_agy_terminal(
            {"argv": ["-zsh"]},
            {"status": {"app": "antigravity"}, "argv": ["-zsh"], "foreground": {"name": "zsh", "argv": ["zsh"]}},
        ))
        self.assertTrue(ad.is_agy_terminal({}, {"foreground": {"name": "/opt/agy", "argv": ["python"]}}))
        self.assertTrue(ad.is_agy_terminal({}, {"foreground": {"name": "", "argv": ["/opt/agy", "--model", "gemini-4-neon"]}}))
        self.assertTrue(ad.is_agy_terminal({"argv": ["/opt/agy"]}))
        self.assertTrue(ad.is_agy_terminal({"command": "/opt/agy --model gemini-4-neon"}))
        self.assertFalse(ad.is_agy_terminal({"agent": "claude", "argv": ["claude"], "foreground": {"name": "claude", "argv": ["claude"]}}))
        self.assertFalse(ad.is_agy_terminal({"command": "agy 'unterminated"}))
        self.assertFalse(ad.is_agy_terminal(
            {"argv": ["/opt/agy"], "agent": "claude"},
            {"argv": ["vim"], "foreground": {"name": "vim", "argv": ["vim"]}, "status": {"app": "vim"}},
        ))

    def test_shell_hosted_login_shells_and_rejections(self) -> None:
        for shell in sorted(ad.SHELL_NAMES):
            with self.subTest(shell=shell):
                self.assertTrue(ad.is_shell_hosted_terminal({
                    "argv": [f"-{shell}"],
                    "pid": 10,
                    "foreground": {"name": "agy", "argv": ["agy"], "pid": 11},
                }))
                self.assertTrue(ad.is_shell_hosted_terminal({
                    "argv": [f"/bin/{shell}", "-l"],
                    "pid": 10,
                    "foreground": {"name": "", "argv": ["/opt/agy"], "pid": 11},
                }))
        self.assertTrue(ad.is_shell_hosted_terminal({
            "command": "-zsh",
            "pid": 10,
            "foreground": {"name": "agy", "argv": ["zsh"], "pid": 11},
        }))
        self.assertFalse(ad.is_shell_hosted_terminal({
            "argv": ["python"],
            "command": "-zsh",
            "pid": 10,
            "foreground": {"name": "agy", "argv": ["agy"], "pid": 11},
        }))
        self.assertFalse(ad.is_shell_hosted_terminal({
            "argv": ["-zsh"],
            "pid": 10,
            "foreground": {"name": "agy", "argv": ["agy"], "pid": 10},
        }))
        self.assertFalse(ad.is_shell_hosted_terminal({
            "argv": ["-zsh"],
            "pid": 10,
            "foreground": {"name": "vim", "argv": ["vim"], "pid": 11},
        }))
        self.assertFalse(ad.is_shell_hosted_terminal({
            "argv": ["tmux"],
            "pid": 10,
            "foreground": {"name": "agy", "argv": ["agy"], "pid": 11},
        }))
        self.assertFalse(ad.is_shell_hosted_terminal({
            "argv": ["-zsh"],
            "pid": 10,
            "foreground": {"name": "agy", "argv": ["agy"], "pid": 0},
        }))
        self.assertFalse(ad.is_shell_hosted_terminal({
            "argv": ["-zsh"],
            "pid": 10,
            "foreground": {"name": "agy", "argv": ["agy"], "pid": True},
        }))
        self.assertFalse(ad.is_shell_hosted_terminal({
            "argv": ["-zsh"],
            "pid": 10,
            "foreground": {"name": "agy", "argv": ["agy"], "pid": "11"},
        }))
        self.assertFalse(ad.is_shell_hosted_terminal({"command": "zsh 'unterminated"}))
        for argv in (
            ["zsh", "-c", "agy; exit 0"],
            ["zsh", "-lc", "agy; exit 0"],
            ["/bin/bash", "--command", "agy; exit 0"],
            ["/bin/bash", "--command=agy"],
            ["fish", "-c", "agy"],
            ["bash", "run-agy.sh"],
            ["/bin/sh", "-e", "start.sh"],
            ["/bin/sh", "-e", "/test/home/wrapper.sh"],
            ["zsh", "--", "run.zsh"],
            ["fish", "launch.fish"],
            ["bash", "-s"],
            ["zsh", "--stdin"],
            ["dash", "-lc", "agy"],
        ):
            with self.subTest(argv=argv):
                self.assertFalse(ad.is_shell_hosted_terminal({
                    "argv": argv,
                    "pid": 10,
                    "foreground": {"name": "agy", "argv": ["agy"], "pid": 11},
                }))
        for argv in (
            ["/bin/zsh", "-l"],
            ["-zsh"],
            ["/bin/bash", "--rcfile", "/test/home/.bashrc", "-i"],
            ["/bin/bash", "--rcfile=/test/home/.bashrc", "-i"],
            ["zsh", "--"],
            ["bash", "-i", "-s"],
            ["zsh", "-is"],
            ["zsh", "-o", "errexit"],
            ["bash", "+o", "histexpand", "-il"],
            ["ksh", "--noprofile", "-f"],
        ):
            with self.subTest(argv=argv):
                self.assertTrue(ad.is_shell_hosted_terminal({
                    "argv": argv,
                    "pid": 10,
                    "foreground": {"name": "agy", "argv": ["agy"], "pid": 11},
                }))
        self.assertFalse(ad.is_shell_hosted_terminal({
            "command": "zsh -c 'agy; exit 0'",
            "pid": 10,
            "foreground": {"name": "agy", "argv": ["agy"], "pid": 11},
        }))


class ConversationExtractionTests(unittest.TestCase):
    def test_argv_forms_last_valid_uuid_and_double_dash(self) -> None:
        argv = [
            "agy",
            "--conversation=11111111-1111-4111-8111-111111111111",
            "--conversation", "not-a-uuid",
            "-r", "22222222-2222-4222-8222-222222222222",
            "-r=33333333-3333-4333-8333-333333333333",
            "--resume", "44444444-4444-4444-8444-444444444444",
            "--resume=55555555-5555-4555-8555-555555555555",
            "--conversation", U_A.upper(),
            "--",
            "--resume", U_B,
        ]
        self.assertEqual(ad.extract_conversation_id_from_argv(argv), U_A)
        self.assertIsNone(ad.extract_conversation_id_from_argv(["agy"]))
        self.assertIsNone(ad.extract_conversation_id_from_argv(["agy", "-r"]))
        self.assertIsNone(ad.extract_conversation_id_from_argv(["agy", "--resume", "nope"]))
        self.assertEqual(
            ad.extract_conversation_id_from_argv(["agy", "--resume", U_UPPER]),
            U_UPPER.lower(),
        )

    def test_log_phrases_return_the_last_uuid(self) -> None:
        phrases = (
            "Streaming conversation",
            "Created conversation",
            "Switching to conversation",
            "Loaded conversation",
            "Resuming conversation",
            "Forwarding user message to conversation",
            "Forwarding user message immediately to conversation",
            "Forwarding mid-turn user message to conversation",
            "Forwarding mid-turn user message immediately to conversation",
            "Full redraw completed (RerenderAll) for conversation",
            "GetConversationDetail: found conversation",
        )
        for phrase in phrases:
            with self.subTest(phrase=phrase):
                text = f"Created conversation {U_A}\n{phrase} {U_B}\n"
                self.assertEqual(ad.extract_conversation_id_from_log_text(text), U_B)
        mixed = f"created conversation {U_A}\nRESUMING CONVERSATION {U_UPPER}\nnote {U_B}\n"
        self.assertEqual(ad.extract_conversation_id_from_log_text(mixed), U_UPPER.lower())
        self.assertIsNone(ad.extract_conversation_id_from_log_text(""))
        self.assertIsNone(ad.extract_conversation_id_from_log_text(f"bare {U_A}"))

    def test_lsof_parses_first_log_and_unique_db_uuids(self) -> None:
        stdout = "\n".join([
            "p100",
            "n/test/home/antigravity-cli/log/cli-skip.log.bak",
            "n/test/home/antigravity-cli/log/cli-first.log",
            "n/test/home/antigravity-cli/log/cli-later.log",
            f"n/test/home/antigravity-cli/conversations/{U_UPPER}.db",
            f"n/test/home/antigravity-cli/conversations/{U_DB}.db",
            f"n/test/home/antigravity-cli/conversations/{U_UPPER}.db",
            f"n/test/home/antigravity-cli/conversations/{U_A}.db-wal",
            "n/tmp/plain.txt",
        ])
        log_path, uuids = ad.inspect_process_open_files(100, run_cmd=lambda *_a, **_k: proc(0, stdout))
        self.assertEqual(log_path, "/test/home/antigravity-cli/log/cli-first.log")
        self.assertEqual(uuids, [U_UPPER.lower(), U_DB])

    def test_lsof_nonzero_oserror_and_timeout_are_empty(self) -> None:
        noisy = "n/test/home/antigravity-cli/log/cli-first.log\n"
        log_path, uuids = ad.inspect_process_open_files(4, run_cmd=lambda *_a, **_k: proc(1, noisy, "denied"))
        self.assertEqual((log_path, uuids), (None, []))

        def explode(*_args: object, **_kwargs: object) -> None:
            raise OSError("lsof missing")

        self.assertEqual(ad.inspect_process_open_files(4, run_cmd=explode), (None, []))

        def timed_out(*_args: object, **_kwargs: object) -> None:
            raise subprocess.TimeoutExpired(["lsof"], 5)

        self.assertEqual(ad.inspect_process_open_files(4, run_cmd=timed_out), (None, []))

    def test_real_subprocess_run_binds_stdin(self) -> None:
        stdout = f"n/test/home/antigravity-cli/log/cli-a.log\nn/test/home/conversations/{U_DB}.db\n"
        with patch("hflow.agy_discovery.subprocess.run", return_value=proc(0, stdout)) as run:
            log_path, uuids = ad.inspect_process_open_files(9, timeout=1.5)
        argv = run.call_args.args[0]
        kwargs = run.call_args.kwargs
        self.assertEqual(argv, ["lsof", "-nP", "-Fn", "-p", "9"])
        self.assertIs(kwargs["stdin"], subprocess.DEVNULL)
        self.assertTrue(kwargs["capture_output"])
        self.assertTrue(kwargs["text"])
        self.assertFalse(kwargs["check"])
        self.assertEqual(kwargs["timeout"], 1.5)
        self.assertEqual(log_path, "/test/home/antigravity-cli/log/cli-a.log")
        self.assertEqual(uuids, [U_DB])

    def test_detect_priority_log_then_db_then_argv(self) -> None:
        calls: list[list[str]] = []

        def exploding(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            calls.append(argv)
            raise AssertionError("lsof should not run without a live pid")

        found = ad.detect_conversation_id(
            ["agy", "-r", U_UPPER, "--model", "gemini-4-neon"],
            None,
            run_cmd=exploding,
        )
        self.assertEqual(found, (U_UPPER.lower(), "argv", None))
        self.assertEqual(calls, [])
        self.assertEqual(
            ad.detect_conversation_id(["agy", "-r", U_UPPER], None, ignore_argv=True),
            (None, "", None),
        )

        def empty_lsof(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            calls.append(argv)
            return proc(0, "")

        calls.clear()
        found = ad.detect_conversation_id(
            ["agy", "-r", U_UPPER, "--model", "gemini-4-neon"],
            50,
            run_cmd=empty_lsof,
        )
        self.assertEqual(found, (U_UPPER.lower(), "argv", None))
        self.assertEqual(calls, [["lsof", "-nP", "-Fn", "-p", "50"]])
        self.assertEqual(
            ad.detect_conversation_id(["agy", "-r", U_UPPER], 50, run_cmd=empty_lsof, ignore_argv=True),
            (None, "", None),
        )

        with tempfile.TemporaryDirectory(prefix="hflow-agy-") as tmp:
            log_dir = Path(tmp) / "antigravity-cli" / "log"
            log_dir.mkdir(parents=True)
            log_path = log_dir / "cli-session.log"
            early = f"Created conversation {U_A}\n".encode()
            late = f"Resuming conversation {U_B}\n".encode()
            log_path.write_bytes(early + (b"x" * 4096) + b"\xff" + late)
            lsof = "\n".join([
                f"n{log_path}",
                f"n/test/home/antigravity-cli/conversations/{U_DB}.db",
            ])

            def fake_lsof(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                calls.append(argv)
                return proc(0, lsof)

            calls.clear()
            found = ad.detect_conversation_id(["agy"], 77, run_cmd=fake_lsof, log_tail_bytes=len(late) + 4)
            self.assertEqual(found, (U_B, "log", str(log_path)))
            self.assertEqual(calls, [["lsof", "-nP", "-Fn", "-p", "77"]])
            stale_argv = ad.detect_conversation_id(
                ["agy", "-r", U_A, "--model", "gemini-4-neon"],
                77,
                run_cmd=fake_lsof,
                log_tail_bytes=len(late) + 4,
            )
            self.assertEqual(stale_argv, (U_B, "log", str(log_path)))

            missing = "/test/home/antigravity-cli/log/cli-missing.log"
            db_only = f"n{missing}\nn/test/home/antigravity-cli/conversations/{U_DB}.db\n"

            def fake_db(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                return proc(0, db_only)

            self.assertEqual(
                ad.detect_conversation_id(["agy"], 78, run_cmd=fake_db),
                (U_DB, "db", missing),
            )
            self.assertEqual(
                ad.detect_conversation_id(["agy", "-r", U_A], 78, run_cmd=fake_db),
                (U_DB, "db", missing),
            )
            ambiguous = "\n".join([
                f"n/test/home/antigravity-cli/conversations/{U_A}.db",
                f"n/test/home/antigravity-cli/conversations/{U_B}.db",
            ])
            self.assertEqual(
                ad.detect_conversation_id(["agy"], 79, run_cmd=lambda *_a, **_k: proc(0, ambiguous)),
                (None, "", None),
            )
            self.assertEqual(
                ad.detect_conversation_id(
                    ["agy", "-r", U_A],
                    79,
                    run_cmd=lambda *_a, **_k: proc(0, ambiguous),
                ),
                (U_A, "argv", None),
            )
            log_path.write_text("no conversation marker\n", encoding="utf-8")
            plain = f"n{log_path}\nn/test/home/antigravity-cli/conversations/{U_DB}.db\n"
            self.assertEqual(
                ad.detect_conversation_id(["agy"], 80, run_cmd=lambda *_a, **_k: proc(0, plain)),
                (U_DB, "db", str(log_path)),
            )

        for pid in (None, 0, -3, True):
            with self.subTest(pid=pid):
                self.assertEqual(ad.detect_conversation_id(["agy"], pid, run_cmd=exploding), (None, "", None))


class ResumeArgvTests(unittest.TestCase):
    def test_preserves_flags_strips_resume_and_respects_double_dash(self) -> None:
        old = "99999999-9999-4999-8999-999999999999"
        fg = [
            "/opt/agy",
            "--model", "gemini-4-neon",
            "--model=gemini-4-neon",
            "--effort", "high",
            "--mode", "plan",
            "--dangerously-skip-permissions",
            "--add-dir", "/test/home/my project",
            "--agent", "reviewer",
            "--project", "demo",
            "--sandbox",
            "--settings", "/test/home/settings.json",
            "--continue",
            "-c",
            "-r", old,
            "-r=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            "--resume", old,
            "--resume=bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            "--conversation", old,
            "--conversation=cccccccc-cccc-4ccc-8ccc-cccccccccccc",
            "--",
            "ship it",
            "-r", old,
        ]
        argv, strategy = ad.build_resume_argv(fg, U_UPPER)
        self.assertEqual(strategy, "resume")
        self.assertEqual(argv, [
            "/opt/agy",
            "--model", "gemini-4-neon",
            "--model=gemini-4-neon",
            "--effort", "high",
            "--mode", "plan",
            "--dangerously-skip-permissions",
            "--add-dir", "/test/home/my project",
            "--agent", "reviewer",
            "--project", "demo",
            "--sandbox",
            "--settings", "/test/home/settings.json",
            "-r", U_UPPER.lower(),
            "--",
            "ship it",
            "-r", old,
        ])
        self.assertEqual(shlex.split(ad.format_shell_command(argv)), argv)

    def test_continue_fallback_and_empty_binary(self) -> None:
        argv, strategy = ad.build_resume_argv(["agy", "--model", "gemini-4-neon"], U_ARGV, continue_only=True)
        self.assertEqual((argv, strategy), (["agy", "--model", "gemini-4-neon", "-c"], "continue"))
        argv, strategy = ad.build_resume_argv(["agy"], "not-a-uuid")
        self.assertEqual((argv, strategy), (["agy", "-c"], "continue"))
        argv, strategy = ad.build_resume_argv([], U_ARGV)
        self.assertEqual((argv, strategy), (["agy", "-r", U_ARGV], "resume"))
        self.assertEqual(ad.format_shell_command([]), "agy -c")
        self.assertEqual(ad.format_shell_command(["agy", "-c"]), "agy -c")


def _detail(
    address: str,
    *,
    pid: int,
    fg_pid: int,
    fg_argv: list[str] | None = None,
    status: str = "idle",
    state: str = "live",
    name: str = "session",
    labels: dict[str, object] | None = None,
    argv: list[str] | None = None,
    command: str | None = None,
    cwd: str = CWD,
    where: str = "",
    turn: int = 4,
    msg: str = "test@example.com",
    fg_name: str = "agy",
) -> dict[str, object]:
    body: dict[str, object] = {
        "address": address,
        "pid": pid,
        "cwd": cwd,
        "state": state,
        "name": name,
        "labels": {} if labels is None else labels,
        "turn": turn,
        "where": where,
        "foreground": {
            "pid": fg_pid,
            "name": fg_name,
            "argv": ["agy"] if fg_argv is None else fg_argv,
            "cwd": cwd,
        },
        "status": {"state": status, "app": "antigravity", "msg": msg},
    }
    if command is None:
        body["argv"] = ["-zsh"] if argv is None else argv
    else:
        body["command"] = command
    return body


class ScriptedRunner:
    def __init__(
        self,
        details: dict[str, dict[str, object]],
        lsof: dict[int, str] | None = None,
        *,
        fail: set[str] | None = None,
        ls_rc: int = 0,
        ls_stdout: str | None = None,
        ls_error: BaseException | None = None,
    ) -> None:
        self.details = details
        self.lsof = lsof or {}
        self.fail = fail or set()
        self.ls_rc = ls_rc
        self.ls_stdout = ls_stdout
        self.ls_error = ls_error
        self.calls: list[tuple[list[str], dict[str, object]]] = []

    def __call__(self, argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        self.calls.append((list(argv), kwargs))
        self.assert_captured(argv, kwargs)
        if self.ls_error is not None and argv[:2] == ["hc", "ls"]:
            raise self.ls_error
        if argv[:2] == ["hc", "ls"]:
            return proc(self.ls_rc, self.ls_stdout or "")
        if argv[:3] == ["hc", "get", "--json"]:
            address = argv[3]
            if address in self.fail:
                return proc(1, "", "missing")
            return proc(0, json.dumps(self.details[address]))
        if argv[:1] == ["lsof"]:
            return proc(0, self.lsof.get(int(argv[-1]), ""))
        raise AssertionError(argv)

    def assert_captured(self, argv: list[str], kwargs: dict[str, object]) -> None:
        if kwargs.get("stdin") is not subprocess.DEVNULL:
            raise AssertionError(f"stdin not bound for {argv}")
        if kwargs.get("check") is not False or kwargs.get("text") is not True:
            raise AssertionError(kwargs)
        if not kwargs.get("capture_output"):
            raise AssertionError(kwargs)
        env = kwargs.get("env")
        if argv[0] == "hc":
            if not isinstance(env, dict) or "HC_TERMINAL_ID" in env:
                raise AssertionError(env)
            if env.get("HFLOW_SENTINEL") != "1":
                raise AssertionError(env)


class DiscoverTests(unittest.TestCase):
    def _world(self, tmp: str) -> tuple[ScriptedRunner, dict[str, str]]:
        log_dir = Path(tmp) / "antigravity-cli" / "log"
        log_dir.mkdir(parents=True)
        logs = {
            "tab-a": log_dir / "cli-tab-a.log",
            "tab-b": log_dir / "cli-tab-b.log",
            "flags": log_dir / "cli-flags.log",
        }
        logs["tab-a"].write_text(
            f"Created conversation {U_A}\nResuming conversation {U_LOG}\nuser test@example.com\n",
            encoding="utf-8",
        )
        logs["tab-b"].write_text(f"Loaded conversation {U_LOG2}\n", encoding="utf-8")
        logs["flags"].write_text(f"Switching to conversation {U_FLAGS}\n", encoding="utf-8")
        details = {
            "t-argv": _detail(
                "t-argv", pid=201, fg_pid=101,
                fg_argv=["agy", "--model", "gemini-4-neon", "--dangerously-skip-permissions", "-r", U_ARGV],
            ),
            "t-log": _detail("t-log", pid=202, fg_pid=102, cwd=CWD),
            "t-log2": _detail("t-log2", pid=203, fg_pid=103, cwd=CWD),
            "t-db": _detail("t-db", pid=204, fg_pid=104),
            "t-none": _detail("t-none", pid=205, fg_pid=105),
            "t-flags": _detail(
                "t-flags", pid=206, fg_pid=106,
                fg_argv=[
                    "agy", "--effort", "high", "--mode", "plan",
                    "--add-dir", "/test/home/project", "--settings", "/test/home/settings.json",
                ],
            ),
            "t-work": _detail("t-work", pid=207, fg_pid=107, status="working"),
            "t-block": _detail("t-block", pid=208, fg_pid=108, status="blocked"),
            "t-err": _detail("t-err", pid=209, fg_pid=109, status="error"),
            "t-done": _detail("t-done", pid=210, fg_pid=110, status="done"),
            "t-idle": _detail("t-idle", pid=211, fg_pid=111, status="idle", msg=""),
            "t-worker": _detail("t-worker", pid=212, fg_pid=112, name="hf-shard", labels={"hflow.turn": 3}),
            "t-label": _detail("t-label", pid=213, fg_pid=113, name="notes", labels={"herdr.flow.run": "run-1"}),
            "t-self": _detail("t-self", pid=214, fg_pid=114),
            "t-direct": _detail(
                "t-direct", pid=115, fg_pid=115,
                argv=["/opt/agy", "--model", "gemini-4-neon"],
                fg_argv=["/opt/agy", "--model", "gemini-4-neon"],
            ),
            "t-dead": _detail("t-dead", pid=216, fg_pid=116, state="finished"),
            "t-login": _detail("t-login", pid=217, fg_pid=117, command="-zsh", where="desk", turn=2),
            "t-vim": _detail(
                "t-vim", pid=218, fg_pid=219, fg_name="vim", fg_argv=["vim"], argv=["-zsh"], status="idle",
            ),
        }
        details["t-vim"]["status"] = {"state": "idle", "app": "vim", "msg": ""}
        lsof = {
            102: f"n{logs['tab-a']}\nn/test/home/antigravity-cli/conversations/{U_DB}.db\n",
            103: f"n{logs['tab-b']}\n",
            104: f"n/test/home/antigravity-cli/conversations/{U_DB}.db\n",
            105: f"n/test/home/antigravity-cli/conversations/{U_A}.db\nn/test/home/antigravity-cli/conversations/{U_B}.db\n",
            106: f"n{logs['flags']}\n",
        }
        remote = {
            "address": "vps/t1",
            "argv": ["-zsh"],
            "pid": 2,
            "cwd": "/test/home/remote",
            "state": "live",
            "name": "remote-agy",
            "labels": {},
            "foreground": {"pid": 9, "name": "agy", "argv": ["agy"], "cwd": "/test/home/remote"},
            "status": {"state": "idle", "app": "antigravity", "msg": ""},
        }
        remote_vim = {
            "address": "vps/t9",
            "argv": ["-zsh"],
            "pid": 3,
            "cwd": "/test/home/remote",
            "state": "live",
            "name": "remote-vim",
            "labels": {},
            "foreground": {"pid": 4, "name": "vim", "argv": ["vim"], "cwd": "/test/home/remote"},
            "status": {"state": "idle", "app": "vim"},
        }
        rows: list[object] = [
            "bad",
            {"name": "nameless", "argv": ["agy"]},
            remote,
            remote_vim,
        ]
        rows.extend({"address": address} for address in details)
        rows.append({"address": "t-fail"})
        runner = ScriptedRunner(details, lsof, fail={"t-fail"}, ls_stdout=json.dumps({"terminals": rows}))
        return runner, {key: str(path) for key, path in logs.items()}

    def test_same_cwd_tabs_are_disambiguated_and_filters_hold(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hflow-agy-") as tmp, patch.dict(
            os.environ, {"HC_TERMINAL_ID": "t-env", "HFLOW_SENTINEL": "1"},
        ):
            runner, logs = self._world(tmp)
            found, warnings = ad.discover_herdr_agy_terminals(
                current_terminal_id="t-self", run_cmd=runner, timeout=7,
            )
            self.assertEqual(os.environ["HC_TERMINAL_ID"], "t-env")
        by_addr = {item.address: item for item in found}
        self.assertEqual(warnings, [
            "skipping malformed terminal entry",
            "skipping terminal with empty address",
            "hc get t-fail exited 1: missing",
        ])
        self.assertNotIn("t-vim", by_addr)
        self.assertNotIn("t-fail", by_addr)
        self.assertNotIn("vps/t9", by_addr)
        remote = by_addr["vps/t1"]
        self.assertFalse(remote.is_local)
        self.assertIsNone(remote.conversation_id)
        self.assertTrue(remote.is_shell_hosted)
        gets = [argv for argv, _kwargs in runner.calls if argv[:3] == ["hc", "get", "--json"]]
        self.assertNotIn(["hc", "get", "--json", "vps/t1"], gets)
        self.assertNotIn(["hc", "get", "--json", "vps/t9"], gets)
        lsof_pids = [int(argv[-1]) for argv, _kwargs in runner.calls if argv[:1] == ["lsof"]]
        self.assertIn(101, lsof_pids)
        self.assertNotIn(9, lsof_pids)
        for argv, kwargs in runner.calls:
            if argv[0] == "hc":
                self.assertEqual(kwargs["timeout"], 7)
            if argv[0] == "lsof":
                self.assertEqual(kwargs["timeout"], 5.0)

        argv_term = by_addr["t-argv"]
        self.assertEqual(argv_term.conversation_id, U_ARGV)
        self.assertEqual(argv_term.conversation_source, "argv")
        self.assertIsNone(argv_term.log_path)
        log_term = by_addr["t-log"]
        log2_term = by_addr["t-log2"]
        self.assertEqual(log_term.root_cwd, log2_term.root_cwd)
        self.assertEqual(log_term.root_cwd, CWD)
        self.assertEqual((log_term.conversation_id, log_term.conversation_source), (U_LOG, "log"))
        self.assertEqual((log2_term.conversation_id, log2_term.conversation_source), (U_LOG2, "log"))
        self.assertEqual(log_term.log_path, logs["tab-a"])
        self.assertNotEqual(log_term.conversation_id, log2_term.conversation_id)
        self.assertEqual(by_addr["t-db"].conversation_source, "db")
        self.assertEqual(by_addr["t-db"].conversation_id, U_DB)
        self.assertEqual(by_addr["t-none"].conversation_id, None)
        self.assertEqual(by_addr["t-none"].conversation_source, "")
        self.assertEqual(by_addr["t-flags"].conversation_id, U_FLAGS)
        self.assertEqual(by_addr["t-login"].is_shell_hosted, True)
        self.assertEqual(by_addr["t-login"].where, "desk")
        self.assertEqual(by_addr["t-login"].turn, 2)
        self.assertEqual(by_addr["t-login"].status_msg, "test@example.com")
        self.assertEqual(by_addr["t-login"].root_argv, ["-zsh"])
        self.assertTrue(by_addr["t-worker"].is_hflow_worker)
        self.assertEqual(by_addr["t-worker"].labels["hflow.turn"], "3")
        self.assertTrue(by_addr["t-label"].is_hflow_worker)
        self.assertTrue(by_addr["t-self"].is_self)
        self.assertFalse(by_addr["t-direct"].is_shell_hosted)
        self.assertEqual(by_addr["t-dead"].state, "finished")
        self.assertEqual([item.address for item in found if item.address in ("t-log", "t-log2")], ["t-log", "t-log2"])

        plan = ad.plan_herdr_reloads(found)
        reasons = {item.terminal.address: item.reason for item in plan if item.action == "skip"}
        commands = {item.terminal.address: item.resume_command for item in plan if item.action == "reload"}
        self.assertEqual(reasons["vps/t1"], "remote_terminal")
        self.assertEqual(reasons["t-self"], "self_terminal")
        self.assertEqual(reasons["t-worker"], "hflow_worker")
        self.assertEqual(reasons["t-label"], "hflow_worker")
        self.assertEqual(reasons["t-dead"], "not_live")
        self.assertEqual(reasons["t-direct"], "direct_process_not_shell_hosted")
        self.assertEqual(reasons["t-block"], "blocked")
        self.assertEqual(reasons["t-work"], "working")
        self.assertIn(f"-r {U_ARGV}", commands["t-argv"])
        self.assertIn("--model gemini-4-neon", commands["t-argv"])
        self.assertIn("--dangerously-skip-permissions", commands["t-argv"])
        self.assertIn(f"-r {U_LOG}", commands["t-log"])
        self.assertIn(f"-r {U_LOG2}", commands["t-log2"])
        self.assertNotIn(U_LOG2, commands["t-log"])
        self.assertNotIn(U_LOG, commands["t-log2"])
        self.assertIn(f"-r {U_DB}", commands["t-db"])
        self.assertTrue(commands["t-none"].endswith("-c"))
        self.assertNotIn("-r ", commands["t-none"])
        self.assertIn("--effort high", commands["t-flags"])
        self.assertIn("--mode plan", commands["t-flags"])
        self.assertIn("--add-dir /test/home/project", commands["t-flags"])
        self.assertIn("--settings /test/home/settings.json", commands["t-flags"])
        self.assertIn(f"-r {U_FLAGS}", commands["t-flags"])
        for address in ("t-err", "t-done", "t-idle", "t-login"):
            self.assertTrue(commands[address].endswith("-c"), commands[address])
            self.assertNotIn("-r ", commands[address])
        reload_states = {item.terminal.address: item.terminal.status_state for item in plan if item.action == "reload"}
        self.assertEqual(reload_states["t-err"], "error")
        self.assertEqual(reload_states["t-done"], "done")
        self.assertEqual(reload_states["t-idle"], "idle")

    def test_self_id_comes_from_env_or_explicit_blank(self) -> None:
        detail = _detail("t-self", pid=10, fg_pid=11)
        runner = ScriptedRunner({"t-self": detail}, ls_stdout=json.dumps({"terminals": [{"address": "t-self"}]}))
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-self", "HFLOW_SENTINEL": "1"}):
            found, warnings = ad.discover_herdr_agy_terminals(run_cmd=runner, timeout=3)
        self.assertEqual(warnings, [])
        self.assertTrue(found[0].is_self)

        runner = ScriptedRunner({"t-self": detail}, ls_stdout=json.dumps({"terminals": [{"address": "t-self"}]}))
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-self", "HFLOW_SENTINEL": "1"}):
            found, _warnings = ad.discover_herdr_agy_terminals(current_terminal_id="", run_cmd=runner)
        self.assertFalse(found[0].is_self)

    def test_listing_errors_return_warnings(self) -> None:
        with patch.dict(os.environ, {"HFLOW_SENTINEL": "1"}):
            cases: list[tuple[ScriptedRunner, str]] = [
                (ScriptedRunner({}, ls_error=OSError("hc missing")), "hc ls failed"),
                (ScriptedRunner({}, ls_error=subprocess.TimeoutExpired(["hc", "ls"], 10)), "hc ls failed"),
                (ScriptedRunner({}, ls_rc=2, ls_stdout="nope"), "hc ls exited 2"),
                (ScriptedRunner({}, ls_stdout="not-json"), "hc ls returned invalid JSON"),
                (ScriptedRunner({}, ls_stdout="[]"), "hc ls returned invalid JSON"),
                (ScriptedRunner({}, ls_stdout='{"terminals": null}'), "hc ls returned invalid JSON"),
                (ScriptedRunner({}, ls_stdout="{}"), "hc ls returned invalid JSON"),
                (ScriptedRunner({}, ls_stdout='{"ok": true}'), "hc ls returned invalid JSON"),
            ]
            for runner, prefix in cases:
                with self.subTest(prefix=prefix):
                    found, warnings = ad.discover_herdr_agy_terminals(run_cmd=runner)
                    self.assertEqual(found, [])
                    self.assertTrue(warnings and warnings[0].startswith(prefix))
            empty = ScriptedRunner({}, ls_stdout='{"terminals": []}')
            found, warnings = ad.discover_herdr_agy_terminals(run_cmd=empty)
            self.assertEqual((found, warnings), ([], []))

    def test_get_failure_keeps_siblings(self) -> None:
        ok = _detail("t-ok", pid=10, fg_pid=11, fg_argv=["agy", "-c"])
        runner = ScriptedRunner(
            {"t-ok": ok},
            fail={"t-bad"},
            ls_stdout=json.dumps({"terminals": [{"address": "t-bad"}, {"address": "t-ok"}]}),
        )
        with patch.dict(os.environ, {"HFLOW_SENTINEL": "1"}):
            found, warnings = ad.discover_herdr_agy_terminals(run_cmd=runner, timeout=2)

        self.assertEqual([item.address for item in found], ["t-ok"])
        self.assertEqual(found[0].conversation_source, "")
        self.assertTrue(warnings[0].startswith("hc get t-bad exited"))

        only_ok = ScriptedRunner({"t-ok": ok}, ls_stdout=json.dumps({"terminals": [{"address": "t-ok"}]}))

        def timed_out(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            if argv[:3] == ["hc", "get", "--json"]:
                raise subprocess.TimeoutExpired(argv, 2)
            return only_ok(argv, **kwargs)

        with patch.dict(os.environ, {"HFLOW_SENTINEL": "1"}):
            found, warnings = ad.discover_herdr_agy_terminals(run_cmd=timed_out, timeout=2)
        self.assertEqual(found, [])
        self.assertTrue(warnings[0].startswith("hc get t-ok failed"))

    def test_live_log_overrides_stale_startup_argv(self) -> None:
        old = U_A
        new = U_B
        with tempfile.TemporaryDirectory(prefix="hflow-agy-") as tmp:
            log = Path(tmp) / "antigravity-cli" / "log" / "cli-live.log"
            log.parent.mkdir(parents=True)
            log.write_text(f"Switching to conversation {new}\n", encoding="utf-8")
            detail = _detail("t-stale", pid=20, fg_pid=21, fg_argv=["agy", "-r", old])
            runner = ScriptedRunner(
                {"t-stale": detail},
                {21: f"n{log}\n"},
                ls_stdout=json.dumps({"terminals": [{"address": "t-stale"}]}),
            )
            with patch.dict(os.environ, {"HFLOW_SENTINEL": "1"}, clear=False):
                found, warnings = ad.discover_herdr_agy_terminals(run_cmd=runner)
        self.assertEqual(warnings, [])
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].conversation_id, new)
        self.assertEqual(found[0].conversation_source, "log")
        self.assertEqual(found[0].log_path, str(log))
        planned = ad.plan_herdr_reloads(found)
        self.assertEqual(planned[0].action, "reload")
        self.assertIn(f"-r {new}", planned[0].resume_command)
        self.assertNotIn(old, planned[0].resume_command)


class PlanTests(unittest.TestCase):
    def test_skip_priority_and_reload_classes(self) -> None:
        crowded = term(
            "t-remote",
            is_local=False,
            is_self=True,
            is_hflow_worker=True,
            state="finished",
            is_shell_hosted=False,
            status_state="blocked",
        )
        self.assertEqual(ad.plan_herdr_reloads([crowded])[0].reason, "remote_terminal")
        self_term = term("t-self", is_self=True, is_hflow_worker=True)
        self.assertEqual(
            ad.plan_herdr_reloads([self_term], target_terminals=["t-other"])[0].reason,
            "not_selected",
        )
        self.assertEqual(ad.plan_herdr_reloads([self_term])[0].reason, "self_terminal")
        worker = term("t-worker", is_hflow_worker=True, state="finished")
        self.assertEqual(ad.plan_herdr_reloads([worker])[0].reason, "hflow_worker")
        dead = term("t-dead", state="finished")
        self.assertEqual(ad.plan_herdr_reloads([dead])[0].reason, "not_live")
        direct = term("t-direct", is_shell_hosted=False, status_state="blocked")
        self.assertEqual(ad.plan_herdr_reloads([direct])[0].reason, "direct_process_not_shell_hosted")
        blocked = term("t-block", status_state="blocked")
        self.assertEqual(ad.plan_herdr_reloads([blocked], include_working=True)[0].reason, "blocked")
        working = term("t-work", status_state="working")
        self.assertEqual(ad.plan_herdr_reloads([working])[0].reason, "working")
        included = ad.plan_herdr_reloads([working], include_working=True)[0]
        self.assertEqual(included.action, "reload")
        self.assertEqual(included.resume_strategy, "resume")
        self.assertEqual(included.resume_argv[-2:], ["-r", U_ARGV])

        reloaded: list[str] = []
        for state in ("error", "done", "idle", ""):
            item = ad.plan_herdr_reloads([term(f"t-{state or 'empty'}", status_state=state)])[0]
            self.assertEqual(item.action, "reload", state)
            reloaded.append(state)
        self.assertEqual(reloaded, ["error", "done", "idle", ""])
        for state in ("paused", "custom"):
            skipped = ad.plan_herdr_reloads([term(f"t-{state}", status_state=state)])[0]
            self.assertEqual(skipped.action, "skip", state)
            self.assertEqual(skipped.reason, "ineligible_state")
            self.assertEqual(skipped.resume_command, "")

        continued = ad.plan_herdr_reloads([term("t-keep")], continue_only=True)[0]
        self.assertEqual(continued.resume_strategy, "continue")
        self.assertEqual(continued.resume_argv, ["agy", "--model", "gemini-4-neon", "-c"])
        self.assertEqual(continued.resume_command, "agy --model gemini-4-neon -c")
        self.assertEqual(ad.plan_herdr_reloads([blocked])[0].resume_command, "")

        selected = ad.plan_herdr_reloads(
            [term("t-a"), term("t-b"), term("t-c")],
            target_terminals=[" t-a, t-b "],
        )
        self.assertEqual([item.action for item in selected], ["reload", "reload", "skip"])
        self.assertEqual(selected[2].reason, "not_selected")
        self.assertEqual(
            [item.terminal.address for item in ad.plan_herdr_reloads([term("t-a"), term("t-b")])],
            ["t-a", "t-b"],
        )
        payload = selected[0].to_dict()
        self.assertEqual(payload["action"], "reload")
        self.assertEqual(payload["terminal"]["address"], "t-a")
        self.assertEqual(payload["resume_strategy"], "resume")

    def test_snapshot_terminal_preserves_where_and_turn_from_labels_and_ls_entry(self) -> None:
        ls_entry = {
            "address": "t-loc",
            "agent": "antigravity",
            "state": "live",
            "turn": 17,
            "where": "repo-a / 2",
        }
        detail_with_label = {
            "address": "t-loc",
            "state": "live",
            "argv": ["/bin/zsh", "-l"],
            "pid": 100,
            "cwd": "/test/home/repo-a",
            "labels": {"where": "repo-a / label-2"},
            "foreground": {"name": "agy", "argv": ["agy"], "pid": 200, "cwd": "/test/home/repo-a"},
            "status": {"app": "antigravity", "state": "idle"},
        }
        detail_no_label = dict(detail_with_label, labels={})

        with_label = ad._snapshot_terminal(
            ls_entry, detail_with_label, address="t-loc", self_id="", is_local=True,
        )
        self.assertEqual(with_label.where, "repo-a / label-2")
        self.assertEqual(with_label.turn, 17)

        from_ls = ad._snapshot_terminal(
            ls_entry, detail_no_label, address="t-loc", self_id="", is_local=True,
        )
        self.assertEqual(from_ls.where, "repo-a / 2")
        self.assertEqual(from_ls.turn, 17)


if __name__ == "__main__":
    unittest.main()
