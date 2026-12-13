"""Unit tests for macOS shadow sandbox probe runner."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from hflow import selftest, shadow_sandbox


def _proc(stdout: str = "", stderr: str = "", returncode: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(args=[], returncode=returncode, stdout=stdout, stderr=stderr)


def _cmd_nonce(cmd: object) -> str:
    blob = " ".join(str(part) for part in (cmd or []))
    marker = "HFLOW_SMOKE_"
    idx = blob.find(marker)
    if idx < 0:
        return ""
    token = blob[idx:idx + len(marker) + 8]
    return token if len(token) == len(marker) + 8 else ""


def _prepare_fake_host_home(root: Path) -> Path:
    fake_home = Path(root) / "host-home"
    fake_home.mkdir(parents=True, exist_ok=True)
    for marker in (".codex", ".grok", ".cursor", ".claude", ".gemini", ".omp"):
        (fake_home / marker).mkdir(exist_ok=True)
    claude_json = fake_home / ".claude.json"
    if not claude_json.exists():
        claude_json.write_text("{}", encoding="utf-8")
    return fake_home


class ShadowSandboxStubTests(unittest.TestCase):
    def test_build_shadow_env_isolates_home(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            env = shadow_sandbox.build_shadow_env("codex", root, base_env={"PATH": "/usr/bin"})
            self.assertEqual(env["HOME"], str(root))
            self.assertEqual(env["TMPDIR"], str(root / "tmp"))


class ShadowSandboxEnvTests(unittest.TestCase):
    def test_shadow_env_redirects_six_cli_homes_and_autoupdate_flags(self) -> None:
        outer_before = dict(os.environ)
        expected = {
            "codex": {"home_env": "CODEX_HOME", "disable": {}},
            "grok": {"home_env": "GROK_HOME", "disable": {"GROK_DISABLE_AUTOUPDATER": "1"}},
            "cursor-agent": {"home_env": "CURSOR_CONFIG_DIR", "disable": {}},
            "agy": {"home_env": "HOME", "disable": {"AGY_CLI_DISABLE_AUTO_UPDATE": "true"}},
            "claude": {"home_env": "CLAUDE_CONFIG_DIR", "disable": {"DISABLE_UPDATES": "1"}},
            "omp": {"home_env": "HOME", "disable": {}},
        }
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "probe"
            for cli, spec in expected.items():
                with self.subTest(cli=cli):
                    env = shadow_sandbox.build_shadow_env(
                        cli,
                        root,
                        base_env={"PATH": "/usr/bin", "HOME": "/outer-home-placeholder"},
                    )
                    self.assertEqual(env["HOME"], str(root))
                    self.assertEqual(env["TMPDIR"], str(root / "tmp"))
                    self.assertEqual(env["XDG_CONFIG_HOME"], str(root / "xdg" / "config"))
                    self.assertEqual(env["XDG_DATA_HOME"], str(root / "xdg" / "data"))
                    self.assertEqual(env["XDG_STATE_HOME"], str(root / "xdg" / "state"))
                    self.assertEqual(env["XDG_CACHE_HOME"], str(root / "xdg" / "cache"))
                    self.assertTrue((root / "tmp").is_dir())
                    self.assertTrue((root / "xdg" / "config").is_dir())
                    self.assertTrue((root / "cli-home").is_dir())
                    home_env = spec["home_env"]
                    if home_env == "HOME":
                        self.assertEqual(env["HOME"], str(root))
                    else:
                        self.assertEqual(env[home_env], str(root / "cli-home"))
                    for key, value in spec["disable"].items():
                        self.assertEqual(env[key], value)
        self.assertEqual(dict(os.environ), outer_before)


class ShadowSandboxHostMetaTests(unittest.TestCase):
    def test_snapshot_records_metadata_without_reading_credentials(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            real_home = Path(td) / "host-home"
            cli_home = real_home / ".codex"
            cli_home.mkdir(parents=True)
            secret = cli_home / "auth.json"
            secret.write_text('{"token":"should-not-be-read"}', encoding="utf-8")
            snap = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=real_home)
            self.assertTrue(snap["cli_home_meta"]["exists"])
            self.assertIn("auth.json", snap["entries"])
            self.assertIsNotNone(snap["entries"]["auth.json"]["mtime_ns"])
            self.assertIsNotNone(snap["entries"]["auth.json"]["ino"])
            blob = json.dumps(snap)
            self.assertNotIn("should-not-be-read", blob)
            self.assertNotIn("token", blob)

    def test_probe_leaves_real_cli_home_mtime_and_inode_unchanged(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = _prepare_fake_host_home(Path(td))
            hflow_home = Path(td) / "hflow"
            before = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)

            def fake_run(cmd, **kwargs):
                env = kwargs.get("env") or {}
                home = Path(env["HOME"])
                (home / "probe-write.txt").write_text("ok", encoding="utf-8")
                payload = {
                    "type": "item.completed",
                    "item": {"type": "agent_message", "text": "HFLOW_SMOKE_abcd1234"},
                }
                return _proc(json.dumps(payload) + "\n")

            with mock.patch.object(Path, "home", return_value=fake_home):
                result = shadow_sandbox.run_shadow_probe(
                    "codex",
                    ["codex", "Reply with exactly the token: HFLOW_SMOKE_abcd1234"],
                    nonce="HFLOW_SMOKE_abcd1234",
                    use_sandbox_exec=False,
                    hflow_home=hflow_home,
                    run_cmd=fake_run,
                )
            after = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
        self.assertEqual(before["cli_home_meta"], after["cli_home_meta"])
        self.assertEqual(before["entries"], after["entries"])
        self.assertEqual(before.get("extra"), after.get("extra"))
        self.assertTrue(result.host_untouched)
        self.assertTrue(result.ok)

    def test_host_mutation_sets_host_untouched_false(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            cli_home = fake_home / ".codex"
            cli_home.mkdir(parents=True)
            marker = cli_home / "config.toml"
            marker.write_text("before", encoding="utf-8")
            hflow_home = Path(td) / "hflow"

            def mutating_run(cmd, **_kwargs):
                marker.write_text("after-mutation", encoding="utf-8")
                payload = {
                    "type": "item.completed",
                    "item": {"type": "agent_message", "text": "HFLOW_SMOKE_abcd1234"},
                }
                return _proc(json.dumps(payload) + "\n")

            with mock.patch.object(Path, "home", return_value=fake_home):
                result = shadow_sandbox.run_shadow_probe(
                    "codex",
                    ["codex", "Reply with exactly the token: HFLOW_SMOKE_abcd1234"],
                    nonce="HFLOW_SMOKE_abcd1234",
                    use_sandbox_exec=False,
                    hflow_home=hflow_home,
                    run_cmd=mutating_run,
                )
            self.assertFalse(result.host_untouched)
            self.assertFalse(result.ok)
            self.assertEqual(result.reason, "host_cli_home_mutated")

    def test_nested_file_rewrite_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            nested = fake_home / ".codex" / "sessions" / "turn.json"
            nested.parent.mkdir(parents=True)
            nested.write_text("before", encoding="utf-8")
            before = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertIn("sessions/turn.json", before["entries"])
            self.assertEqual(before["entries"]["sessions/turn.json"]["size"], len("before"))
            nested.write_text("after-nested-mutation", encoding="utf-8")
            after = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertNotEqual(before["entries"], after["entries"])
            self.assertFalse(shadow_sandbox.host_cli_home_untouched(before, after))

            hflow_home = Path(td) / "hflow"

            def mutating_run(cmd, **_kwargs):
                nested.write_text("probe-mutated-nested", encoding="utf-8")
                payload = {
                    "type": "item.completed",
                    "item": {"type": "agent_message", "text": "HFLOW_SMOKE_abcd1234"},
                }
                return _proc(json.dumps(payload) + "\n")

            nested.write_text("before-probe", encoding="utf-8")
            with mock.patch.object(Path, "home", return_value=fake_home):
                result = shadow_sandbox.run_shadow_probe(
                    "codex",
                    ["codex", "Reply with exactly the token: HFLOW_SMOKE_abcd1234"],
                    nonce="HFLOW_SMOKE_abcd1234",
                    use_sandbox_exec=False,
                    hflow_home=hflow_home,
                    run_cmd=mutating_run,
                )
            self.assertFalse(result.host_untouched)
            self.assertFalse(result.ok)
            self.assertEqual(result.reason, "host_cli_home_mutated")

    def test_protected_hflow_home_is_rejected_before_creating_probe_root(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            protected_home = fake_home / ".codex" / "hflow"
            protected_home.mkdir(parents=True)
            ran = {"value": False}

            def fake_run(*_args, **_kwargs):
                ran["value"] = True
                return _proc("should-not-run")

            with mock.patch.object(Path, "home", return_value=fake_home):
                result = shadow_sandbox.run_shadow_probe(
                    "codex",
                    ["codex", "--version"],
                    use_sandbox_exec=False,
                    hflow_home=protected_home,
                    run_cmd=fake_run,
                )
            self.assertFalse(result.ok)
            self.assertTrue(result.host_untouched)
            self.assertEqual(result.reason, "protected_host_cli_home")
            self.assertFalse(ran["value"])
            self.assertFalse((protected_home / "sandbox").exists())


class ShadowSandboxF01bMetaTests(unittest.TestCase):
    _MARKERS = {
        "codex": ".codex",
        "grok": ".grok",
        "cursor-agent": ".cursor",
        "agy": ".gemini",
        "claude": ".claude",
        "omp": ".omp",
    }

    def test_snapshot_all_includes_six_protected_homes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            fake_home.mkdir()
            for name, marker in self._MARKERS.items():
                home_dir = fake_home / marker
                home_dir.mkdir()
                (home_dir / "marker.txt").write_text(name, encoding="utf-8")
            (fake_home / ".claude.json").write_text("{}", encoding="utf-8")

            snap = shadow_sandbox.snapshot_host_cli_home_meta(None, real_home=fake_home)
            self.assertEqual(snap["cli"], "")
            self.assertEqual(snap["scope"], "all")
            self.assertFalse(snap["truncated"])
            self.assertEqual(set(snap["homes"]), set(self._MARKERS))
            for name, marker in self._MARKERS.items():
                nested = snap["homes"][name]
                self.assertEqual(nested["cli"], name)
                self.assertIn("marker.txt", nested["entries"])
                self.assertTrue(str(nested["cli_home"]).endswith(marker))
            self.assertIn(".claude.json", snap["extra"])
            self.assertTrue(snap["extra"][".claude.json"]["exists"])

            alias = shadow_sandbox.snapshot_all_host_cli_homes_meta(real_home=fake_home)
            self.assertEqual(alias["scope"], "all")
            self.assertEqual(set(alias["homes"]), set(self._MARKERS))
            empty = shadow_sandbox.snapshot_host_cli_home_meta("", real_home=fake_home)
            self.assertEqual(empty["scope"], "all")

    def test_deep_nested_rewrite_beyond_old_depth_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            nested = fake_home / ".codex" / "a" / "b" / "c" / "d" / "e" / "f" / "g.txt"
            nested.parent.mkdir(parents=True)
            nested.write_text("before", encoding="utf-8")
            before = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertIn("a/b/c/d/e/f/g.txt", before["entries"])
            self.assertFalse(before["truncated"])
            nested.write_text("after-deep-mutation", encoding="utf-8")
            after = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertNotEqual(before["entries"], after["entries"])
            comparison = shadow_sandbox.compare_host_cli_home_meta(before, after)
            self.assertFalse(comparison["host_untouched"])
            self.assertTrue(comparison["verified"])
            self.assertFalse(comparison["truncated"])
            self.assertFalse(shadow_sandbox.host_cli_home_untouched(before, after))

    def test_symlink_to_directory_mutation_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            realdir = fake_home / ".codex" / "realdir"
            realdir.mkdir(parents=True)
            inside = realdir / "inside.txt"
            inside.write_text("before", encoding="utf-8")
            link = fake_home / ".codex" / "link"
            link.symlink_to("realdir")

            before = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertIn("link", before["entries"])
            self.assertTrue(before["entries"]["link"]["is_symlink"])
            self.assertEqual(before["entries"]["link"]["symlink_target"], "realdir")
            self.assertIn("link/inside.txt", before["entries"])
            inside.write_text("after-symlink-mutation", encoding="utf-8")
            after = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertFalse(shadow_sandbox.host_cli_home_untouched(before, after))

            other = fake_home / "outside-cli"
            other.mkdir()
            other_file = other / "payload.txt"
            other_file.write_text("before-out", encoding="utf-8")
            out_link = fake_home / ".codex" / "out-link"
            out_link.symlink_to(other)
            before_out = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertTrue(before_out["entries"]["out-link"]["is_symlink"])
            self.assertIn("out-link/payload.txt", before_out["entries"])
            other_file.write_text("after-out", encoding="utf-8")
            after_out = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertFalse(shadow_sandbox.host_cli_home_untouched(before_out, after_out))

    def test_cli_home_root_symlink_is_walked(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            fake_home.mkdir()
            real_cli = fake_home / "codex-real"
            real_cli.mkdir()
            marker = real_cli / "config.toml"
            marker.write_text("before", encoding="utf-8")
            (fake_home / ".codex").symlink_to(real_cli)
            before = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertTrue(before["cli_home_meta"]["is_symlink"])
            self.assertIn("config.toml", before["entries"])
            marker.write_text("after-root-symlink", encoding="utf-8")
            after = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertFalse(shadow_sandbox.host_cli_home_untouched(before, after))

    def test_cross_cli_write_fails_shadow_probe(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            (fake_home / ".codex").mkdir(parents=True)
            grok_home = fake_home / ".grok"
            grok_home.mkdir()
            grok_marker = grok_home / "session.json"
            grok_marker.write_text("before", encoding="utf-8")
            claude_home = fake_home / ".claude"
            claude_home.mkdir()
            (claude_home / "settings.json").write_text("{}", encoding="utf-8")
            hflow_home = Path(td) / "hflow"

            def mutating_run(cmd, **_kwargs):
                grok_marker.write_text("cross-cli-mutation", encoding="utf-8")
                payload = {
                    "type": "item.completed",
                    "item": {"type": "agent_message", "text": "HFLOW_SMOKE_abcd1234"},
                }
                return _proc(json.dumps(payload) + "\n")

            with mock.patch.object(Path, "home", return_value=fake_home):
                result = shadow_sandbox.run_shadow_probe(
                    "codex",
                    ["codex", "Reply with exactly the token: HFLOW_SMOKE_abcd1234"],
                    nonce="HFLOW_SMOKE_abcd1234",
                    use_sandbox_exec=False,
                    hflow_home=hflow_home,
                    run_cmd=mutating_run,
                )
            self.assertFalse(result.host_untouched)
            self.assertFalse(result.ok)
            self.assertEqual(result.reason, "host_cli_home_mutated")

    def test_truncated_snapshots_are_never_untouched(self) -> None:
        clean = {
            "cli": "codex",
            "cli_home": "/tmp/.codex",
            "cli_home_meta": {"exists": True},
            "entries": {},
            "extra": {},
            "truncated": False,
        }
        truncated = dict(clean)
        truncated["truncated"] = True
        comparison = shadow_sandbox.compare_host_cli_home_meta(truncated, clean)
        self.assertTrue(comparison["truncated"])
        self.assertFalse(comparison["host_untouched"])
        self.assertFalse(comparison["verified"])
        self.assertFalse(shadow_sandbox.host_cli_home_untouched(truncated, truncated))
        self.assertFalse(shadow_sandbox.host_cli_home_untouched(clean, truncated))

        all_before = {
            "cli": "",
            "scope": "all",
            "homes": {"codex": truncated, "grok": clean},
            "truncated": False,
            "extra": {},
        }
        all_after = {
            "cli": "",
            "scope": "all",
            "homes": {"codex": dict(clean), "grok": clean},
            "truncated": False,
            "extra": {},
        }
        nested = shadow_sandbox.compare_host_cli_home_meta(all_before, all_after)
        self.assertTrue(nested["truncated"])
        self.assertFalse(nested["host_untouched"])
        self.assertFalse(nested["verified"])
        self.assertFalse(shadow_sandbox.host_cli_home_untouched(all_before, all_after))

        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            cli_home = fake_home / ".codex"
            cli_home.mkdir(parents=True)
            (cli_home / "a.txt").write_text("a", encoding="utf-8")
            (cli_home / "b.txt").write_text("b", encoding="utf-8")
            entries, hit = shadow_sandbox._collect_tree_meta(
                cli_home,
                real_home=fake_home,
                max_depth=12,
                max_entries=1,
            )
            self.assertTrue(hit)
            self.assertEqual(len(entries), 1)

    def test_default_limits_cover_depth_beyond_twelve_and_wide_trees(self) -> None:
        self.assertGreaterEqual(shadow_sandbox._SNAPSHOT_MAX_DEPTH, 16)
        self.assertGreaterEqual(shadow_sandbox._SNAPSHOT_MAX_ENTRIES, 300000)
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            nested = fake_home / ".claude"
            for part in ("a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o"):
                nested = nested / part
            nested.mkdir(parents=True)
            marker = nested / "deep.txt"
            marker.write_text("before", encoding="utf-8")
            before = shadow_sandbox.snapshot_host_cli_home_meta("claude", real_home=fake_home)
            rel = "/".join(("a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "deep.txt"))
            self.assertIn(rel, before["entries"])
            self.assertFalse(before["truncated"])
            marker.write_text("after-depth-16", encoding="utf-8")
            after = shadow_sandbox.snapshot_host_cli_home_meta("claude", real_home=fake_home)
            self.assertFalse(shadow_sandbox.host_cli_home_untouched(before, after))

            wide = fake_home / ".omp"
            wide.mkdir(parents=True, exist_ok=True)
            for idx in range(20001):
                (wide / f"f{idx:05d}.txt").write_text("x", encoding="utf-8")
            wide_snap = shadow_sandbox.snapshot_host_cli_home_meta("omp", real_home=fake_home)
            self.assertFalse(wide_snap["truncated"])
            self.assertGreaterEqual(len(wide_snap["entries"]), 20001)

    def test_symlink_cycle_is_recorded_without_hanging(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            cli_home = fake_home / ".codex"
            cli_home.mkdir(parents=True)
            left = cli_home / "left"
            right = cli_home / "right"
            left.symlink_to("right")
            right.symlink_to("left")
            snap = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertTrue(snap["entries"]["left"]["is_symlink"])
            self.assertEqual(snap["entries"]["left"]["symlink_target"], "right")
            self.assertTrue(snap["entries"]["right"]["is_symlink"])
            self.assertEqual(snap["entries"]["right"]["symlink_target"], "left")
            self.assertFalse(snap["truncated"])


class ShadowSandboxNonceTests(unittest.TestCase):
    def test_echo_prompt_fails_and_assistant_nonce_passes(self) -> None:
        nonce = "HFLOW_SMOKE_abcd1234"
        cmd = ["grok", f"Reply with exactly the token: {nonce}"]
        with tempfile.TemporaryDirectory() as td:
            fake_home = _prepare_fake_host_home(Path(td))
            hflow_home = Path(td) / "hflow"

            def echo_run(run_cmd, **_kwargs):
                prompt = f"Reply with exactly the token: {nonce}"
                return _proc(prompt + "\n" + " ".join(str(x) for x in run_cmd) + "\n")

            with mock.patch.object(Path, "home", return_value=fake_home):
                echo = shadow_sandbox.run_shadow_probe(
                    "grok",
                    cmd,
                    nonce=nonce,
                    use_sandbox_exec=False,
                    hflow_home=hflow_home,
                    run_cmd=echo_run,
                )
            self.assertFalse(echo.ok)
            self.assertEqual(echo.reason, "smoke_echo_only")
            self.assertNotIn(nonce, echo.assistant_text)

            def assistant_run(_cmd, **_kwargs):
                payload = {
                    "type": "assistant",
                    "message": {"content": [{"type": "text", "text": nonce}]},
                }
                return _proc(json.dumps(payload) + "\n")

            with mock.patch.object(Path, "home", return_value=fake_home):
                ok = shadow_sandbox.run_shadow_probe(
                    "grok",
                    cmd,
                    nonce=nonce,
                    use_sandbox_exec=False,
                    hflow_home=hflow_home,
                    run_cmd=assistant_run,
                )
            self.assertTrue(ok.ok)
            self.assertIn(nonce, ok.assistant_text)


class ShadowSandboxProfileTests(unittest.TestCase):
    def test_sbpl_denies_real_home_writes_and_optional_network(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "probe"
            root.mkdir()
            denied = shadow_sandbox.build_sandbox_exec_profile(root, allow_network=False)
            allowed = shadow_sandbox.build_sandbox_exec_profile(root, allow_network=True)
            home = str(Path.home().expanduser().resolve())
            self.assertIn("(deny file-write*", denied)
            self.assertIn(home, denied)
            self.assertIn(str(root.resolve()), denied)
            self.assertIn(".codex", denied)
            self.assertIn(".claude", denied)
            self.assertIn("(deny network*)", denied)
            self.assertNotIn("(deny network*)", allowed)
            self.assertIn("(allow default)", denied)


class ShadowSandboxAvailabilityTests(unittest.TestCase):
    def test_non_darwin_reports_unavailable(self) -> None:
        with mock.patch.object(shadow_sandbox.sys, "platform", "linux"):
            self.assertFalse(shadow_sandbox.is_sandbox_exec_available())

    def test_darwin_self_check_uses_devnull_stdin(self) -> None:
        seen: dict[str, object] = {}

        def fake_run(cmd, **kwargs):
            seen["cmd"] = list(cmd)
            seen["stdin"] = kwargs.get("stdin")
            return _proc()

        with mock.patch.object(shadow_sandbox.sys, "platform", "darwin"), mock.patch.object(
            shadow_sandbox.shutil, "which", return_value="/usr/bin/sandbox-exec"
        ), mock.patch.object(shadow_sandbox.subprocess, "run", side_effect=fake_run):
            self.assertTrue(shadow_sandbox.is_sandbox_exec_available())
        self.assertEqual(seen["stdin"], subprocess.DEVNULL)
        self.assertEqual(seen["cmd"][0], "/usr/bin/sandbox-exec")
        self.assertIn("/usr/bin/true", seen["cmd"])


class ShadowSandboxSelftestCompatTests(unittest.TestCase):
    def _grok_help(self) -> str:
        return (
            "Usage: grok\n"
            "  --single  --always-approve  --permission-mode <m>  --sandbox <m>  --no-plan  --model <id>  --reasoning-effort <e>\n"
        )

    def test_selftest_default_shadow_mode_keeps_injected_run_cmd_compatible(self) -> None:
        captured: dict[str, object] = {}

        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        def fake_run(cmd, **kwargs):
            if str(cmd[0]).endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--help" in cmd:
                return _proc(self._grok_help())
            if "--version" in cmd:
                return _proc("1.0.100\n")
            nonce = _cmd_nonce(cmd)
            if nonce:
                captured["env"] = dict(kwargs.get("env") or {})
                captured["cmd"] = [str(x) for x in cmd]
                captured["stdin"] = kwargs.get("stdin")
                return _proc(f"{nonce}\n")
            return _proc("")

        with tempfile.TemporaryDirectory() as tmp:
            from hflow.ledger import Ledger

            fake_home = _prepare_fake_host_home(Path(tmp))
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None), mock.patch.object(
                Path, "home", return_value=fake_home
            ):
                report = selftest.run_selftest(
                    "l2",
                    ledger=ledger,
                    live_smoke=True,
                    smoke_runner="grok",
                    which=fake_which,
                    run_cmd=fake_run,
                )
        smoke = next(c for c in report.checks if c.id == "l2.live_smoke")
        self.assertEqual(smoke.status, "PASS")
        self.assertIn("sandbox_mode=shadow", smoke.summary + smoke.detail)
        self.assertIn("host_untouched=true", smoke.summary + smoke.detail)
        env = captured.get("env") or {}
        self.assertTrue(env)
        self.assertNotEqual(env.get("HOME"), str(fake_home))
        self.assertEqual(captured.get("stdin"), subprocess.DEVNULL)
        self.assertTrue(any("HFLOW_SMOKE_" in part for part in captured.get("cmd") or []))

    def test_selftest_host_mode_skips_shadow_env(self) -> None:
        captured: dict[str, object] = {}

        def fake_which(name: str) -> str | None:
            return f"/fake/bin/{name}" if name in ("git", "grok") else None

        def fake_run(cmd, **kwargs):
            if str(cmd[0]).endswith("/git"):
                return _proc("git version 2.45.0\n")
            if "--help" in cmd:
                return _proc(self._grok_help())
            if "--version" in cmd:
                return _proc("1.0.100\n")
            nonce = _cmd_nonce(cmd)
            if nonce:
                captured["env"] = kwargs.get("env")
                return _proc(f"{nonce}\n")
            return _proc("")

        with tempfile.TemporaryDirectory() as tmp:
            from hflow.ledger import Ledger

            fake_home = _prepare_fake_host_home(Path(tmp))
            ledger = Ledger(db_path=Path(tmp) / "ledger.db")
            with mock.patch.object(selftest, "model_stack", None), mock.patch.object(
                Path, "home", return_value=fake_home
            ):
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
        self.assertEqual(smoke.status, "PASS")
        self.assertIn("sandbox_mode=host", smoke.summary + smoke.detail)
        self.assertIsNone(captured.get("env"))

    def test_shadow_discovery_env_and_omp_shadow_copy_preserve_host(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            omp_agent = fake_home / ".omp" / "agent"
            omp_agent.mkdir(parents=True)
            (omp_agent / "models.yml").write_text("models: []\n", encoding="utf-8")
            probe_root = Path(td) / "probe"
            probe_root.mkdir()
            with mock.patch.object(Path, "home", return_value=fake_home):
                before = shadow_sandbox.snapshot_host_cli_home_meta("omp", real_home=fake_home)
                env = shadow_sandbox.build_shadow_discovery_env("omp", probe_root, base_env={"PATH": "/usr/bin"})
                after = shadow_sandbox.snapshot_host_cli_home_meta("omp", real_home=fake_home)
            self.assertTrue(shadow_sandbox.host_cli_home_untouched(before, after))
            self.assertEqual(env["OMP_HOME"], str(probe_root / ".omp"))
            self.assertEqual(env["OMP_CODING_AGENT_DIR"], str(probe_root / ".omp" / "agent"))
            self.assertTrue((probe_root / ".omp" / "agent" / "models.yml").is_file())

    def test_file_symlink_target_mutation_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "host-home"
            cli_home = fake_home / ".codex"
            cli_home.mkdir(parents=True)
            real_cfg = fake_home / "shared-config.toml"
            real_cfg.write_text("model = 'before'\n", encoding="utf-8")
            (cli_home / "config.toml").symlink_to(real_cfg)

            before = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            real_cfg.write_text("model = 'mutated-behind-file-symlink'\n", encoding="utf-8")
            after = shadow_sandbox.snapshot_host_cli_home_meta("codex", real_home=fake_home)
            self.assertFalse(shadow_sandbox.host_cli_home_untouched(before, after))


if __name__ == "__main__":
    unittest.main()
