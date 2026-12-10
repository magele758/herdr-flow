"""Exercise agy-switch through the CLI with isolated executable test doubles."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
FIRST_UUID = "11111111-1111-4111-8111-111111111111"
SECOND_UUID = "22222222-2222-4222-8222-222222222222"
SHARED_CWD = "/test/home/shared project"
SELF = "pane:self"
AUTH_SEQUENCE = [
    ["login", "--status"],
    ["logout"],
    ["login", "--no-browser"],
    ["login", "--status"],
    ["usage"],
]

# Each process opens the same append-only trace. Terminal state is per address
# because the real reload implementation runs terminals concurrently.
FAKE_TOOLS = r'''
import json
import os
from pathlib import Path
import shlex
import sys

root = Path(os.environ["AGY_SWITCH_TEST_ROOT"])
tool = Path(sys.argv[0]).name
args = sys.argv[1:]
terminals = root / "terminals"
account = root / "account.txt"


def record(**observations):
    event = {"tool": tool, "args": args, **observations}
    if tool == "hc":
        event["has_hc_terminal_id"] = "HC_TERMINAL_ID" in os.environ
    with (root / "calls.jsonl").open("ab", buffering=0) as trace:
        trace.write((json.dumps(event) + "\n").encode("utf-8"))


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(path, data):
    path.write_text(json.dumps(data), encoding="utf-8")


def hc():
    if args == ["ls"]:
        record()
        if (root / "fail-ls").exists():
            raise SystemExit("hc ls unavailable")
        if (root / "missing-terminals").exists():
            print("{}")
            return
        print(json.dumps({"terminals": [
            {"address": read(path)["detail"]["address"], "agent": "antigravity"}
            for path in sorted(terminals.glob("*.json"))
        ]}))
        return

    if len(args) == 3 and args[:2] == ["get", "--json"] and "/" not in args[2]:
        detail = read(terminals / f"{args[2]}.json")["detail"]
        record(pid=detail["foreground"]["pid"], state=detail["status"]["state"])
        print(json.dumps(detail))
        return

    record()
    if len(args) < 2 or "/" in args[1] or "HC_TERMINAL_ID" in os.environ:
        raise SystemExit(f"unexpected or tagged hc call: {args!r}")
    path = terminals / f"{args[1]}.json"
    terminal = read(path)
    detail = terminal["detail"]
    foreground = detail["foreground"]
    shell = {
        "name": "zsh", "argv": detail["argv"], "pid": detail["pid"], "cwd": detail["cwd"],
    }
    if args[0] == "interrupt" and len(args) == 2:
        detail["status"]["state"] = "idle"
    elif args[0] == "send" and args[2:] == ["/quit"]:
        if terminal.get("working_takeover_pid"):
            detail["foreground"] = {
                "name": "agy",
                "argv": ["agy"],
                "pid": terminal["working_takeover_pid"],
                "cwd": detail["cwd"],
            }
            detail["status"]["state"] = "working"
        elif terminal.get("vim_after_quit"):
            detail["foreground"] = {
                "name": "vim",
                "argv": ["vim", "notes.txt"],
                "pid": foreground["pid"] + 1,
                "cwd": detail["cwd"],
            }
        elif not terminal["ignore_quit"]:
            detail["foreground"] = shell
    elif args[0] == "keys" and args[2:] == ["ctrl+c"]:
        terminal["ctrl_c_count"] += 1
        if terminal["ctrl_c_count"] == 2:
            detail["foreground"] = shell
    elif args[0] == "send" and len(args) == 3:
        command = shlex.split(args[2])
        if foreground["name"] != "zsh" or not command or command[0] != "agy":
            raise SystemExit(f"unexpected resume in {foreground['name']}: {args[2]}")
        detail["foreground"] = {
            "name": "agy", "argv": command, "pid": terminal["new_pid"], "cwd": detail["cwd"],
        }
    else:
        raise SystemExit(f"unexpected hc call: {args!r}")
    write(path, terminal)


def lsof():
    record()
    if len(args) != 4 or args[:3] != ["-nP", "-Fn", "-p"]:
        raise SystemExit(f"unexpected lsof call: {args!r}")
    pid = int(args[3])
    print(f"p{pid}")
    log = root / "antigravity-cli" / "log" / f"cli-{pid}.log"
    if log.is_file():
        print(f"f7\nn{log}")


def agy():
    record()
    if args == ["login", "--status"]:
        email = account.read_text(encoding="utf-8")
        if not email:
            raise SystemExit("Not signed in")
        print(f"Signed in as {email}")
    elif args == ["logout"]:
        account.write_text("", encoding="utf-8")
        print("Signed out")
    elif args == ["login", "--no-browser"]:
        if (root / "fail-login").exists():
            raise SystemExit("Login failed")
        if account.read_text(encoding="utf-8"):
            raise SystemExit("Log out before switching accounts")
        account.write_text("next@example.com", encoding="utf-8")
        for path in terminals.glob("*.json"):
            terminal = read(path)
            changed = False
            if terminal["working_after_login"]:
                terminal["detail"]["status"]["state"] = "working"
                changed = True
            retarget = terminal.get("retarget_conversation")
            if retarget:
                pid = terminal["detail"]["foreground"]["pid"]
                log = root / "antigravity-cli" / "log" / f"cli-{pid}.log"
                with log.open("a", encoding="utf-8") as handle:
                    handle.write(f"INFO Switching to conversation {retarget}\n")
            takeover = terminal.get("takeover_uuid")
            if takeover:
                detail = terminal["detail"]
                detail["foreground"] = {
                    "name": "agy",
                    "argv": ["agy", "-r", takeover],
                    "pid": terminal["takeover_pid"],
                    "cwd": detail["cwd"],
                }
                changed = True
            if changed:
                write(path, terminal)
        print("Signed in")
    elif args == ["usage"]:
        print("Usage: 0 requests")
    else:
        raise SystemExit(f"unexpected agy call: {args!r}")


{"hc": hc, "lsof": lsof, "agy": agy}[tool]()
'''


class _AgySwitchHarness(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        bin_dir = self.root / "bin"
        home = self.root / "home"
        self.terminals = self.root / "terminals"
        self.logs = self.root / "antigravity-cli" / "log"
        for path in (bin_dir, home, self.terminals, self.logs):
            path.mkdir(parents=True)
        (bin_dir / "python3").symlink_to(Path(sys.executable).resolve())
        for tool in ("hc", "lsof", "agy"):
            executable = bin_dir / tool
            executable.write_text("#!/usr/bin/env python3\n" + FAKE_TOOLS, encoding="utf-8")
            executable.chmod(0o755)
        (self.root / "account.txt").write_text("test@example.com", encoding="utf-8")
        self.snapshot = self.root / "hflow-home" / "agy-switch-last.json"
        self.env = {
            "PATH": str(bin_dir),
            "HOME": str(home),
            "HFLOW_HOME": str(self.snapshot.parent),
            "HC_TERMINAL_ID": SELF,
            "AGY_SWITCH_TEST_ROOT": str(self.root),
        }

    def add_terminal(
        self, address, pid, *, state="idle", name=None, direct=False,
        conversation=None, flags=(), ignore_quit=False, working_after_login=False,
        takeover_uuid=None, takeover_pid=None, vim_after_quit=False,
        retarget_conversation=None, working_takeover_pid=None, root_argv=None,
    ):
        detail = {
            "address": address,
            "where": "vps" if "/" in address else "local",
            "name": name or address,
            "state": "live",
            "status": {"app": "antigravity", "state": state},
            "cwd": SHARED_CWD,
            "argv": ["agy"] if direct else (list(root_argv) if root_argv is not None else ["zsh", "-l"]),
            "pid": pid if direct else pid + 100,
            "foreground": {"name": "agy", "argv": ["agy", *flags], "pid": pid, "cwd": SHARED_CWD},
        }
        terminal = {
            "detail": detail,
            "new_pid": pid + 1000,
            "ignore_quit": ignore_quit,
            "working_after_login": working_after_login,
            "takeover_uuid": takeover_uuid,
            "takeover_pid": takeover_pid,
            "vim_after_quit": vim_after_quit,
            "retarget_conversation": retarget_conversation,
            "working_takeover_pid": working_takeover_pid,
            "ctrl_c_count": 0,
        }
        filename = address.replace("/", "_") + ".json"
        (self.terminals / filename).write_text(json.dumps(terminal), encoding="utf-8")
        if conversation:
            (self.logs / f"cli-{pid}.log").write_text(
                f"INFO Created conversation {conversation}\n"
                f"INFO Streaming conversation {conversation}\n",
                encoding="utf-8",
            )

    def execute(self, command, *, worker=False):
        env = {**self.env, "HFLOW_WORKER": "1"} if worker else self.env
        return subprocess.run(
            command, cwd=self.root, env=env, stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=30, check=False,
        )

    def events(self):
        trace = self.root / "calls.jsonl"
        if not trace.exists():
            return []
        return [json.loads(line) for line in trace.read_text(encoding="utf-8").splitlines()]

    def auth_calls(self):
        return [event["args"] for event in self.events() if event["tool"] == "agy"]

    def hc_mutations(self):
        return [
            event for event in self.events()
            if event["tool"] == "hc" and event["args"][0] in {"send", "keys", "interrupt"}
        ]


class AgySwitchE2ETests(_AgySwitchHarness):
    def run_switch(self, *args, expected_exit=0):
        # JSON mode forwards OAuth output to stderr, which needs a real file
        # descriptor. A subprocess also limits the CLI to the harness environment.
        source_entry = (
            "import sys; sys.path.insert(0, sys.argv.pop(1)); "
            "from hflow.cli import main; raise SystemExit(main())"
        )
        proc = self.execute([
            sys.executable, "-B", "-I", "-c", source_entry, str(ROOT / "src"), "agy-switch", *args,
        ])
        self.assertEqual(proc.returncode, expected_exit, proc.stderr or proc.stdout)
        return proc

    def test_dry_run_resolves_same_cwd_tabs_independently_and_skips_unsafe_targets(self):
        self.add_terminal("pane:first", 101, conversation=FIRST_UUID)
        self.add_terminal(
            "pane:second", 102, conversation=SECOND_UUID,
            flags=("--model", "gemini-4-neon", "--dangerously-skip-permissions"),
        )
        self.add_terminal("pane:no-log", 103)
        self.add_terminal("pane:working", 104, state="working")
        self.add_terminal("pane:blocked", 105, state="blocked")
        self.add_terminal("pane:worker", 106, name="hf-worker")
        self.add_terminal(SELF, 107)
        self.add_terminal("vps/t1", 108)
        self.add_terminal("pane:direct", 109, direct=True)

        report = json.loads(self.run_switch("--dry-run", "--json").stdout)
        self.assertTrue(report["ok"] and report["dry_run"])
        self.assertFalse(report["auth"]["executed"])
        self.assertEqual((report["planned_count"], report["skipped_count"]), (3, 6))

        planned = {item["address"]: item for item in report["results"] if item["status"] == "planned"}
        expected = {
            "pane:first": (FIRST_UUID, "log", "resume", f"agy -r {FIRST_UUID}"),
            "pane:second": (
                SECOND_UUID, "log", "resume",
                f"agy --model gemini-4-neon --dangerously-skip-permissions -r {SECOND_UUID}",
            ),
            "pane:no-log": (None, "", "continue", "agy -c"),
        }
        self.assertEqual(set(planned), set(expected))
        for address, fields in expected.items():
            with self.subTest(address=address):
                item = planned[address]
                self.assertEqual(item["cwd"], SHARED_CWD)
                self.assertEqual(
                    (item["conversation_id"], item["conversation_source"],
                     item["resume_strategy"], item["resume_command"]),
                    fields,
                )
        self.assertEqual(
            {item["address"]: item["reason"] for item in report["results"] if item["status"] == "skipped"},
            {
                "pane:working": "working", "pane:blocked": "blocked", "pane:worker": "hflow_worker",
                SELF: "self_terminal", "vps/t1": "remote_terminal", "pane:direct": "direct_process_not_shell_hosted",
            },
        )
        self.assertFalse(any(event["tool"] == "hc" and "vps/t1" in event["args"] for event in self.events()))
        self.assertEqual(self.auth_calls(), [["login", "--status"]])
        self.assertEqual(self.hc_mutations(), [])
        self.assertFalse(self.snapshot.exists())

    def test_switch_and_batch_reload_after_official_auth(self):
        self.add_terminal("pane:first", 101, conversation=FIRST_UUID)
        self.add_terminal("pane:second", 102, conversation=SECOND_UUID)

        report = json.loads(self.run_switch("--json").stdout)
        self.assertTrue(report["ok"] and report["auth"]["executed"] and report["auth"]["ok"])
        self.assertEqual(report["auth"]["old_status"], "Signed in as test@example.com")
        self.assertEqual(report["auth"]["new_status"], "Signed in as next@example.com")
        self.assertEqual(self.auth_calls(), AUTH_SEQUENCE)
        self.assertEqual((report["reloaded_count"], report["failed_count"]), (2, 0))

        events = self.events()
        mutations = self.hc_mutations()
        self.assertEqual(len(mutations), 4)
        usage_index = next(
            index for index, event in enumerate(events)
            if event["tool"] == "agy" and event["args"] == ["usage"]
        )
        self.assertTrue(all(events.index(event) > usage_index for event in mutations))
        self.assertFalse(any(event["has_hc_terminal_id"] for event in events if event["tool"] == "hc"))

        results = {item["address"]: item for item in report["results"]}
        for address, pid, conversation in (
            ("pane:first", 101, FIRST_UUID),
            ("pane:second", 102, SECOND_UUID),
        ):
            with self.subTest(address=address):
                quit_args = ["send", address, "/quit"]
                resume_args = ["send", address, f"agy -r {conversation}"]
                self.assertEqual(
                    [event["args"] for event in mutations if event["args"][1] == address],
                    [quit_args, resume_args],
                )
                quit_index = next(i for i, event in enumerate(events) if event["args"] == quit_args)
                resume_index = next(i for i, event in enumerate(events) if event["args"] == resume_args)
                get_args = ["get", "--json", address]
                self.assertIn(pid, [event["pid"] for event in events[:quit_index] if event["args"] == get_args])
                self.assertIn(pid + 100, [
                    event["pid"] for event in events[quit_index + 1:resume_index] if event["args"] == get_args
                ])
                self.assertIn(pid + 1000, [
                    event["pid"] for event in events[resume_index + 1:] if event["args"] == get_args
                ])
                result = results[address]
                self.assertEqual(
                    (result["status"], result["old_pid"], result["new_pid"], result["quit_method"]),
                    ("reloaded", pid, pid + 1000, "slash_quit"),
                )

        self.assertEqual(report["snapshot_path"], str(self.snapshot))
        self.assertEqual(json.loads(self.snapshot.read_text(encoding="utf-8")), report)

    def test_login_failure_aborts_without_terminal_mutations(self):
        self.add_terminal("pane:first", 101, conversation=FIRST_UUID)
        (self.root / "fail-login").touch()

        proc = self.run_switch(expected_exit=1)

        self.assertIn("login_failed", proc.stdout)
        self.assertEqual(self.auth_calls(), AUTH_SEQUENCE[:3])
        self.assertEqual(self.hc_mutations(), [])

    def test_reload_only_includes_working_and_falls_back_to_double_ctrl_c(self):
        working = "pane:working"
        self.add_terminal(working, 101, state="working", conversation=FIRST_UUID, ignore_quit=True)
        self.add_terminal("pane:idle", 102)

        report = json.loads(self.run_switch(
            "--reload-only", "--include-working", "--quit-timeout", "2", "--json",
        ).stdout)
        self.assertTrue(report["ok"] and report["reload_only"])
        self.assertFalse(report["auth"]["executed"])
        self.assertEqual(self.auth_calls(), [])
        self.assertEqual(report["reloaded_count"], 2)
        results = {item["address"]: item for item in report["results"]}
        self.assertEqual(results[working]["quit_method"], "ctrl_c_2x")
        self.assertEqual(results[working]["new_pid"], 1101)
        self.assertEqual(results["pane:idle"]["quit_method"], "slash_quit")
        mutations = [event["args"] for event in self.hc_mutations()]
        self.assertEqual([args for args in mutations if args[1] == working], [
            ["interrupt", working],
            ["send", working, "/quit"],
            ["keys", working, "ctrl+c"],
            ["keys", working, "ctrl+c"],
            ["send", working, f"agy -r {FIRST_UUID}"],
        ])
        self.assertEqual([args for args in mutations if args[1] == "pane:idle"], [
            ["send", "pane:idle", "/quit"], ["send", "pane:idle", "agy -c"],
        ])

    def test_terminal_that_becomes_working_during_login_is_skipped(self):
        address = "pane:first"
        self.add_terminal(address, 101, conversation=FIRST_UUID, working_after_login=True)

        report = json.loads(self.run_switch("--json").stdout)

        self.assertTrue(report["ok"] and report["auth"]["ok"])
        self.assertEqual(self.auth_calls(), AUTH_SEQUENCE)
        events = self.events()
        login_index = next(i for i, event in enumerate(events) if event["tool"] == "agy"
                           and event["args"] == ["login", "--no-browser"])
        get_args = ["get", "--json", address]
        self.assertIn("idle", [event["state"] for event in events[:login_index] if event["args"] == get_args])
        self.assertIn("working", [event["state"] for event in events[login_index + 1:] if event["args"] == get_args])
        self.assertEqual(report["skipped_count"], 1)
        result, = report["results"]
        self.assertEqual(
            (result["address"], result["status"], result["reason"], result["old_state"]),
            (address, "skipped", "state_changed_during_login", "working"),
        )
        self.assertEqual(self.hc_mutations(), [])

    def test_takeover_during_login_does_not_restore_the_old_conversation(self):
        self.add_terminal(
            "pane:first", 101, conversation=FIRST_UUID,
            takeover_uuid=SECOND_UUID, takeover_pid=901,
        )

        report = json.loads(self.run_switch("--json", expected_exit=1).stdout)

        self.assertFalse(report["ok"])
        self.assertTrue(report["auth"]["ok"])
        result, = report["results"]
        self.assertEqual(
            (result["status"], result["reason"], result["conversation_id"]),
            ("failed", "session_changed", FIRST_UUID),
        )
        self.assertEqual(self.hc_mutations(), [])
        self.assertNotIn(f"agy -r {FIRST_UUID}", json.dumps(self.hc_mutations()))

    def test_resume_is_not_typed_into_vim(self):
        self.add_terminal("pane:first", 101, conversation=FIRST_UUID, vim_after_quit=True)

        report = json.loads(self.run_switch("--reload-only", "--json", expected_exit=1).stdout)

        self.assertFalse(report["ok"])
        result, = report["results"]
        self.assertEqual(
            (result["status"], result["reason"], result["quit_method"]),
            ("failed", "foreground_not_shell", "slash_quit"),
        )
        self.assertEqual(
            [event["args"] for event in self.hc_mutations()],
            [["send", "pane:first", "/quit"]],
        )

    def test_paused_terminal_is_not_selected(self):
        self.add_terminal("pane:paused", 101, state="paused", conversation=FIRST_UUID)

        report = json.loads(self.run_switch("--dry-run", "--json").stdout)

        self.assertTrue(report["ok"])
        result, = report["results"]
        self.assertEqual((result["status"], result["reason"]), ("skipped", "ineligible_state"))
        self.assertEqual(report["planned_count"], 0)
        self.assertEqual(self.hc_mutations(), [])

    def test_reload_only_fails_when_hc_ls_fails(self):
        (self.root / "fail-ls").write_text("1", encoding="utf-8")
        self.add_terminal("pane:first", 101, conversation=FIRST_UUID)

        report = json.loads(self.run_switch("--reload-only", "--json", expected_exit=1).stdout)

        self.assertFalse(report["ok"])
        self.assertEqual(report["reloaded_count"], 0)
        self.assertEqual(report["results"], [])
        self.assertTrue(report["warnings"] and report["warnings"][0].startswith("hc ls exited"))
        self.assertEqual(self.hc_mutations(), [])

    def test_in_process_conversation_change_is_not_restored(self):
        self.add_terminal(
            "pane:first", 101, conversation=FIRST_UUID,
            retarget_conversation=SECOND_UUID,
        )

        report = json.loads(self.run_switch("--json", expected_exit=1).stdout)

        self.assertFalse(report["ok"])
        self.assertTrue(report["auth"]["ok"])
        result, = report["results"]
        self.assertEqual((result["status"], result["reason"]), ("failed", "session_changed"))
        self.assertEqual(self.hc_mutations(), [])

    def test_ctrl_c_is_not_sent_to_working_replacement(self):
        self.add_terminal("pane:first", 101, conversation=FIRST_UUID, working_takeover_pid=901)

        report = json.loads(self.run_switch(
            "--reload-only", "--quit-timeout", "2", "--json", expected_exit=1,
        ).stdout)

        self.assertFalse(report["ok"])
        result, = report["results"]
        self.assertEqual((result["status"], result["reason"]), ("failed", "session_changed"))
        self.assertEqual(
            [event["args"] for event in self.hc_mutations()],
            [["send", "pane:first", "/quit"]],
        )

    def test_command_shell_wrapper_is_not_reloaded(self):
        self.add_terminal(
            "pane:wrap", 101, conversation=FIRST_UUID,
            root_argv=["zsh", "-c", "agy; exit 0"],
        )

        report = json.loads(self.run_switch("--dry-run", "--json").stdout)

        result, = report["results"]
        self.assertEqual(
            (result["status"], result["reason"]),
            ("skipped", "direct_process_not_shell_hosted"),
        )
        self.assertEqual(self.hc_mutations(), [])

    def test_reload_only_fails_when_listing_omits_terminals(self):
        (self.root / "missing-terminals").write_text("1", encoding="utf-8")
        self.add_terminal("pane:first", 101, conversation=FIRST_UUID)

        report = json.loads(self.run_switch("--reload-only", "--json", expected_exit=1).stdout)

        self.assertFalse(report["ok"])
        self.assertEqual(report["results"], [])
        self.assertTrue(report["warnings"] and report["warnings"][0].startswith("hc ls returned invalid JSON"))
        self.assertEqual(self.hc_mutations(), [])


class BundledAgySwitchE2ETests(_AgySwitchHarness):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.bundle = Path(directory.name).resolve() / "hflow"
        proc = subprocess.run(
            [sys.executable, str(ROOT / "scripts" / "build.py"), "--out", str(cls.bundle)],
            cwd=cls.bundle.parent, stdin=subprocess.DEVNULL, capture_output=True,
            env={"PATH": os.defpath, "HOME": str(cls.bundle.parent)},
            text=True, timeout=30, check=False,
        )
        if proc.returncode:
            raise RuntimeError(f"build.py exited {proc.returncode}: {proc.stderr or proc.stdout}")

    def test_standalone_dry_run_uses_bundled_discovery_and_switch(self):
        self.add_terminal("pane:first", 101, conversation=FIRST_UUID)
        proc = self.execute([str(self.bundle), "agy-switch", "--dry-run", "--json"])

        self.assertEqual(proc.returncode, 0, proc.stderr)
        report = json.loads(proc.stdout)
        self.assertTrue(report["ok"] and report["dry_run"])
        result, = report["results"]
        self.assertEqual(result["status"], "planned")
        self.assertEqual(result["conversation_source"], "log")
        self.assertEqual(result["resume_command"], f"agy -r {FIRST_UUID}")
        self.assertEqual(self.auth_calls(), [["login", "--status"]])
        self.assertEqual(self.hc_mutations(), [])
        self.assertFalse(self.snapshot.exists())

    def test_standalone_worker_guard_prevents_any_external_calls(self):
        proc = self.execute([str(self.bundle), "agy-switch"], worker=True)

        self.assertEqual(proc.returncode, 3, proc.stderr)
        self.assertIn("HFLOW_WORKER=1", proc.stderr)
        self.assertIn("agy-switch", proc.stderr)
        self.assertEqual(self.events(), [])
        self.assertFalse(self.snapshot.exists())
