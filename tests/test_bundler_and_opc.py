from contextlib import redirect_stdout
from datetime import datetime
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest

from hflow import contracts


ROOT = Path(__file__).resolve().parent.parent
BUILD = ROOT / "scripts" / "build.py"
INSTALL = ROOT / "scripts" / "install.sh"
def _load_build_modules() -> tuple[str, ...]:
    spec = importlib.util.spec_from_file_location("hflow_build_script", BUILD)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return tuple(mod.MODULES)


MODULES = _load_build_modules()

# agent-chatroom/src/server/hflow-bridge.ts: HflowBridgeService.buildExecutionSpec
OPC_SPEC_JSON = r'''{
  "version": "2.0",
  "taskId": "opc-task-27",
  "project": "chatroom",
  "repoPath": "/workspace/chatroom",
  "title": "校验事件流",
  "description": "保持 OPC 的运行事件协议",
  "formation": "pair",
  "complexity": "complex",
  "riskTier": "high",
  "verifyCommand": "npm run check",
  "designDocPath": "/workspace/chatroom/docs/events.md",
  "referenceRepos": [
    {
      "name": "examples",
      "repoPath": "/workspace/examples",
      "branch": "main",
      "role": "reference",
      "summary": "事件样例"
    }
  ],
  "qaPolicy": {
    "skipAudit": false,
    "maxFixRounds": 7,
    "enableAutoEscalation": true,
    "maxDurationSecs": 3600,
    "maxCostUsd": 25
  },
  "closeoutPolicy": {
    "mode": "open_pr",
    "autoPush": true,
    "protectedRepo": true,
    "cleanupAll": true
  },
  "fleet": {
    "targetHost": "worker-1",
    "preferredNodes": ["worker-1"],
    "gitHubHost": "git-hub",
    "loadBalanceStrategy": "pinned",
    "pinnedRunner": "codex"
  }
}'''


class BundlerTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.workspace = Path(directory.name).resolve()
        self.home = self.workspace / "home"
        self.home.mkdir()
        self.env = {
            **os.environ, "HOME": str(self.home), "HFLOW_HOME": str(self.home / "hflow"),
            "HERDR_APP_HOME": str(self.home / ".config/herdr-app"),
        }
        self.env.pop("PYTHONPATH", None)
        self.env.pop("PYTHONHOME", None)
        self.env.pop("HFLOW_WORKER", None)
        self.out = self.workspace / "artifacts" / "hflow"

    def run_process(self, *args, env=None, expected_exit=0):
        result = subprocess.run(
            [str(arg) for arg in args], cwd=self.workspace, env=env or self.env,
            capture_output=True, text=True, encoding="utf-8", timeout=30,
        )
        self.assertEqual(result.returncode, expected_exit, result.stderr)
        return result

    def build(self, *args):
        result = self.run_process(sys.executable, BUILD, "--out", self.out, "--json", *args)
        self.assertEqual(result.stderr, "")
        return json.loads(result.stdout)

    def test_standalone_cli_and_manifest(self):
        result = self.build("--verify")
        bundle = self.out.read_bytes()
        self.assertEqual(result["out_path"], str(self.out))
        self.assertEqual(result["size_bytes"], len(bundle))
        self.assertEqual(result["sha256"], hashlib.sha256(bundle).hexdigest())
        self.assertFalse(result["installed"])
        self.assertTrue(result["verified"])
        self.assertEqual(stat.S_IMODE(self.out.stat().st_mode), 0o755)
        self.assertTrue(bundle.startswith(b"#!/usr/bin/env python3\n"))

        self.assertEqual(self.run_process(self.out, "--version").stdout.strip(), f"hflow {contracts.HFLOW_VERSION}")
        self.assertIn("usage: hflow", self.run_process(self.out, "--help").stdout)
        blocked = self.run_process(
            self.out, "spawn",
            env={**self.env, "HFLOW_WORKER": "1"}, expected_exit=contracts.EXIT_FORBIDDEN,
        )
        self.assertEqual(blocked.stdout, "")
        self.assertIn("HFLOW_WORKER", blocked.stderr)
        for command in ("graph", "watch", "ui", "models", "selftest", "evolve"):
            with self.subTest(command=command):
                self.assertIn(f"usage: hflow {command}", self.run_process(self.out, command, "--help").stdout)
                blocked = self.run_process(
                    self.out, command, "--help", env={**self.env, "HFLOW_WORKER": "1"},
                    expected_exit=contracts.EXIT_FORBIDDEN,
                )
                self.assertEqual(blocked.stdout, "")
                self.assertIn("HFLOW_WORKER", blocked.stderr)

        manifest = json.loads(self.run_process(self.out, "--build-info").stdout)
        self.assertEqual(manifest["version"], contracts.HFLOW_VERSION)
        self.assertEqual(manifest["schema_version"], contracts.SCHEMA_VERSION)
        self.assertEqual(manifest["git_sha"], result["git_sha"])
        self.assertRegex(manifest["git_sha"], r"^(?:[0-9a-f]{40}|[0-9a-f]{64}|unknown)$")
        self.assertTrue(manifest["built_at"].endswith("Z"))
        datetime.fromisoformat(manifest["built_at"].replace("Z", "+00:00"))
        self.assertEqual(tuple(manifest["modules"]), MODULES)
        shebang, _, source = bundle.split(b"\n", 2)
        self.assertEqual(manifest["bundle_source_sha256"], hashlib.sha256(shebang + b"\n" + source).hexdigest())
        for name, digest in manifest["modules"].items():
            with self.subTest(module=name):
                self.assertEqual(digest, hashlib.sha256((ROOT / "src" / "hflow" / f"{name}.py").read_bytes()).hexdigest())

    def test_isolated_package_supports_absolute_and_relative_imports(self):
        self.build()
        probe = """
import runpy
import sys
from types import ModuleType

script = runpy.run_path(sys.argv[1])
import hflow
import hflow.contracts as absolute
from hflow import contracts
from hflow.contracts import ExecutionSpec

assert isinstance(hflow, ModuleType)
assert hflow.__path__ == []
assert absolute is contracts and ExecutionSpec is contracts.ExecutionSpec
assert hflow.HFLOW_VERSION == contracts.HFLOW_VERSION
assert hflow.HFLOW_BUILD_MANIFEST is script["HFLOW_BUILD_MANIFEST"]
assert all(name in sys.modules for name in script["_BUNDLED_SOURCES"])
assert ExecutionSpec.from_dict({"version": "2.0"}).closeout_policy.mode == "auto_merge"
"""
        result = self.run_process(sys.executable, "-c", probe, self.out)
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, "")

    def test_bundle_embeds_assets_with_manifest_digest(self):
        self.build()
        rel = "assets/cow-mooing.wav"
        wav = ROOT / "src" / "hflow" / rel
        manifest = json.loads(self.run_process(self.out, "--build-info").stdout)
        self.assertEqual(manifest["assets"][rel], hashlib.sha256(wav.read_bytes()).hexdigest())
        probe = """
import base64
from pathlib import Path
import runpy
import sys
import zlib

runpy.run_path(sys.argv[1])
import hflow

assert hflow.__path__ == []
raw = zlib.decompress(base64.b64decode(hflow.HFLOW_BUNDLED_ASSETS[sys.argv[2]]))
assert raw == Path(sys.argv[3]).read_bytes()
"""
        result = self.run_process(sys.executable, "-c", probe, self.out, rel, wav)
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, "")

    def test_bundled_viz_opener_survives_parent_exit(self):
        self.build()
        checker = self.workspace / "herdr-app"
        checker.write_text(
            '#!/bin/sh\n'
            'case "$1" in\n'
            '  ls) echo \'{"spaces":[{"id":"s1","tabs":[{"terminals":[{"terminal":"caller"}]}]}]}\' ;;\n'
            '  do) sleep 0.2; echo "$3" > "$HFLOW_TEST_APP_LOG.tmp"; '
            'mv "$HFLOW_TEST_APP_LOG.tmp" "$HFLOW_TEST_APP_LOG" ;;\n'
            'esac\n', encoding="utf-8",
        )
        checker.chmod(0o755)
        log = self.workspace / "opened.json"
        source = """
import runpy
import sys

runpy.run_path(sys.argv[1])
from hflow import v1_driver

repo, batch = sys.argv[2], 'bundle-batch'
v1_driver.save_state(repo, batch, {'batch_id': batch, 'repo_root': repo, 'workers': []})
v1_driver._publish_batch_viz(repo, batch, open_tab=True)
"""
        result = self.run_process(
            sys.executable, "-c", source, self.out, self.workspace,
            env={**self.env, "PATH": f"{self.workspace}{os.pathsep}{self.env['PATH']}",
                 "HFLOW_VIZ": "1", "HC_TERMINAL_ID": "caller", "HFLOW_TEST_APP_LOG": str(log)},
        )
        self.assertEqual(result.stdout, "")
        self.assertTrue((self.home / "hflow/viz/index.json").is_file())
        deadline = time.monotonic() + 15
        while not log.exists() and time.monotonic() < deadline:
            time.sleep(0.025)
        payload = json.loads(log.read_text(encoding="utf-8"))
        self.assertEqual((payload["space"], payload["mod"], payload["focus"]), ("s1", "hflow-graph", False))

    def test_install_replaces_binary_and_documents_and_backs_up_previous_version(self):
        target = self.workspace / "bin" / "hflow"
        target.parent.mkdir()
        target.write_bytes(b"old executable\n")
        target.chmod(0o751)
        backup = target.with_suffix(".prev")
        backup.write_bytes(b"older executable\n")
        skill = self.workspace / "SKILL.md"
        rule = self.workspace / "AGENTS.md"
        skill.write_bytes(b"old skill\n")
        rule.write_bytes(b"old rule\n")
        with (
            target.open("rb") as old_binary,
            backup.open("rb") as old_backup,
            skill.open("rb") as old_skill,
            rule.open("rb") as old_rule,
        ):
            result = self.build(
                "--verify", "--install", "--install-bin", target, "--skill-dest", skill, "--rule-dest", rule,
            )
            self.assertEqual(old_binary.read(), b"old executable\n")
            self.assertEqual(old_backup.read(), b"older executable\n")
            self.assertEqual(old_skill.read(), b"old skill\n")
            self.assertEqual(old_rule.read(), b"old rule\n")
        self.assertTrue(result["installed"])
        self.assertEqual(result["install_path"], str(target))
        self.assertEqual(target.read_bytes(), self.out.read_bytes())
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o755)
        self.assertEqual(backup.read_bytes(), b"old executable\n")
        self.assertEqual(stat.S_IMODE(backup.stat().st_mode), 0o751)
        self.assertEqual(skill.read_bytes(), (ROOT / "skill" / "SKILL.md").read_bytes())
        self.assertEqual(rule.read_bytes(), (ROOT / "rules" / "AGENTS.md").read_bytes())
        self.assertEqual(set(target.parent.iterdir()), {target, backup})

    def test_can_install_directly_to_output_path_and_skip_rule_sync(self):
        self.out.parent.mkdir()
        self.out.write_bytes(b"old executable\n")
        skill = self.workspace / "SKILL.md"
        skill.write_bytes(b"existing skill\n")
        rule = self.workspace / "AGENTS.md"
        result = self.build(
            "--install", "--install-bin", self.out, "--no-sync-rules", "--skill-dest", skill, "--rule-dest", rule,
        )
        self.assertTrue(result["installed"])
        self.assertFalse(result["verified"])
        self.assertEqual(self.out.with_suffix(".prev").read_bytes(), b"old executable\n")
        self.assertEqual(skill.read_bytes(), b"existing skill\n")
        self.assertFalse(rule.exists())

    def test_verification_failure_keeps_existing_executable(self):
        self.build()
        original = self.out.read_bytes()
        bad_bin = self.workspace / "bad-bin"
        bad_bin.mkdir()
        bad_python = bad_bin / "python3"
        bad_python.write_text("#!/bin/sh\nexit 42\n", encoding="utf-8")
        bad_python.chmod(0o755)
        result = self.run_process(
            sys.executable, BUILD, "--out", self.out, "--verify",
            "--install", "--install-bin", self.out, "--no-sync-rules",
            env={**self.env, "PATH": f"{bad_bin}{os.pathsep}{self.env['PATH']}"},
            expected_exit=1,
        )
        self.assertIn("verification failed for --version (exit 42)", result.stderr)
        self.assertEqual(self.out.read_bytes(), original)
        self.assertEqual(set(self.out.parent.iterdir()), {self.out})
        self.assertEqual(self.run_process(self.out, "--version").stdout.strip(), f"hflow {contracts.HFLOW_VERSION}")

    def test_install_mod_to_custom_destination_replaces_stale_files(self):
        mod = self.workspace / "custom-mod"
        mod.mkdir()
        (mod / "stale.js").write_text("stale", encoding="utf-8")
        result = self.build("--install", "--mod-dest", mod, "--no-sync-rules")
        self.assertTrue(result["mod_installed"])
        self.assertEqual(result["mod_path"], str(mod))
        self.assertEqual(result["mod_checked"], bool(shutil.which("herdr-app", path=self.env["PATH"])))
        self.assertEqual({path.name for path in mod.iterdir()}, {"mod.json", "main.js"})
        for name in ("mod.json", "main.js"):
            self.assertEqual((mod / name).read_bytes(), (ROOT / "mods" / "hflow-graph" / name).read_bytes())
        skipped = self.build("--install", "--mod-dest", mod, "--no-sync-rules", "--no-install-mod")
        self.assertFalse(skipped["mod_installed"])
        self.assertFalse(skipped["mod_checked"])
        self.assertIsNone(skipped["mod_path"])

    def test_mod_validation_failure_preserves_old_install(self):
        mod = self.workspace / "custom-mod"
        mod.mkdir()
        (mod / "main.js").write_text("old mod", encoding="utf-8")
        checker = self.workspace / "herdr-app"
        checker.write_text("#!/bin/sh\necho 'invalid mod' >&2\nexit 42\n", encoding="utf-8")
        checker.chmod(0o755)
        result = self.run_process(
            sys.executable, BUILD, "--out", self.out, "--install", "--mod-dest", mod, "--no-sync-rules",
            env={**self.env, "PATH": f"{self.workspace}{os.pathsep}{self.env['PATH']}"}, expected_exit=1,
        )
        self.assertIn("Herdr Mod check failed (exit 42): invalid mod", result.stderr)
        self.assertEqual((mod / "main.js").read_text(encoding="utf-8"), "old mod")
        self.assertFalse(self.out.exists())

    def test_default_install_installs_all_bundled_mods(self):
        result = self.build("--install", "--install-bin", self.workspace / "bin" / "hflow", "--no-sync-rules")
        mods_dir = self.home / ".config/herdr-app/mods"
        expected = [str(mods_dir / "hflow-graph"), str(mods_dir / "hflow-workers")]
        self.assertEqual(result["mods_installed"], expected)
        self.assertEqual(result["mod_path"], expected[0])
        self.assertTrue(result["mod_installed"])
        ignored_mod_files = {"jsconfig.json", ".DS_Store", "__pycache__"}
        for name in ("hflow-graph", "hflow-workers"):
            for item in (ROOT / "mods" / name).iterdir():
                if item.name in ignored_mod_files or item.name.endswith(".d.ts"):
                    continue
                self.assertEqual((mods_dir / name / item.name).read_bytes(), item.read_bytes())
        skipped = self.build(
            "--install", "--install-bin", self.workspace / "bin" / "hflow", "--no-sync-rules", "--no-install-mod",
        )
        self.assertEqual(skipped["mods_installed"], [])

    def test_mod_dest_installs_only_primary_mod(self):
        mod = self.workspace / "custom-mod"
        result = self.build("--install", "--install-bin", self.workspace / "bin" / "hflow",
                            "--mod-dest", mod, "--no-sync-rules")
        self.assertEqual(result["mods_installed"], [str(mod)])
        self.assertFalse((self.home / ".config/herdr-app/mods").exists())

    def test_any_mod_validation_failure_aborts_before_any_install(self):
        mods_dir = self.home / ".config/herdr-app/mods"
        old = mods_dir / "hflow-graph"
        old.mkdir(parents=True)
        (old / "main.js").write_text("old mod", encoding="utf-8")
        target = self.workspace / "bin" / "hflow"
        target.parent.mkdir()
        target.write_bytes(b"old executable\n")
        checker = self.workspace / "herdr-app"
        checker.write_text(
            '#!/bin/sh\ncase "$2" in *hflow-workers) echo \'bad workers\' >&2; exit 7;; esac\nexit 0\n',
            encoding="utf-8",
        )
        checker.chmod(0o755)
        result = self.run_process(
            sys.executable, BUILD, "--out", self.out, "--install", "--install-bin", target, "--no-sync-rules",
            env={**self.env, "PATH": f"{self.workspace}{os.pathsep}{self.env['PATH']}"}, expected_exit=1,
        )
        self.assertIn("Herdr Mod check failed (exit 7): bad workers", result.stderr)
        self.assertEqual((old / "main.js").read_text(encoding="utf-8"), "old mod")
        self.assertFalse((mods_dir / "hflow-workers").exists())
        self.assertEqual(target.read_bytes(), b"old executable\n")
        self.assertFalse(self.out.exists())

    def test_install_script_prints_version_and_uses_default_install_destinations(self):
        result = self.run_process(INSTALL, "--out", self.out)
        target = self.home / ".local" / "bin" / "hflow"
        self.assertIn(f"Installed hflow {contracts.HFLOW_VERSION} at {target}", result.stdout)
        self.assertEqual(target.read_bytes(), self.out.read_bytes())
        self.assertFalse(target.with_suffix(".prev").exists())
        self.assertEqual(
            (self.home / ".agents/skills/herdr-flow/SKILL.md").read_bytes(),
            (ROOT / "skill/SKILL.md").read_bytes(),
        )
        self.assertEqual(
            (self.home / ".gemini/config/plugins/herdr-flow/rules/AGENTS.md").read_bytes(),
            (ROOT / "rules/AGENTS.md").read_bytes(),
        )

    def test_install_syncs_gemini_skill_mirror_and_auto_sync_nodes_config(self):
        (self.home / ".gemini" / "skills").mkdir(parents=True, exist_ok=True)
        hflow_home = Path(self.env["HFLOW_HOME"])
        hflow_home.mkdir(parents=True, exist_ok=True)
        (hflow_home / "config.json").write_text(json.dumps({"auto_sync_nodes": True}), encoding="utf-8")

        result = self.build("--install", "--verify")
        self.assertTrue(result["installed"])
        self.assertEqual(
            (self.home / ".gemini/skills/herdr-flow/SKILL.md").read_bytes(),
            (ROOT / "skill/SKILL.md").read_bytes(),
        )
        # Default install + auto_sync_nodes=True ran sync-nodes cleanly against isolated empty SSH config.
        self.assertIsNotNone(result["sync_nodes"])
        self.assertTrue(result["sync_nodes"]["ran"])
        self.assertTrue(result["sync_nodes"]["ok"])

        skipped = self.build("--install", "--verify", "--no-sync-nodes")
        self.assertIsNone(skipped["sync_nodes"])

        # Custom --install-bin (e.g. unit tests) must not accidentally trigger auto_sync_nodes from config.
        custom_target = self.workspace / "custom-bin" / "hflow"
        custom = self.build("--install", "--verify", "--install-bin", custom_target, "--no-sync-rules")
        self.assertIsNone(custom["sync_nodes"])

    def test_sync_remote_nodes_treats_offline_hosts_as_non_fatal(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location("hflow_build_sync_test", BUILD)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        fake_bin = self.workspace / "fake-hflow"
        fake_bin.write_text(
            "#!/usr/bin/env python3\n"
            "import json, sys\n"
            "print(json.dumps({\n"
            "  'box-a': {'ok': True, 'status': 'synced'},\n"
            "  'box-b': {'ok': False, 'status': 'offline', 'error': 'offline'},\n"
            "}))\n"
            "sys.exit(1)\n",
            encoding="utf-8",
        )
        fake_bin.chmod(0o755)
        summary = mod.sync_remote_nodes(fake_bin)
        self.assertTrue(summary["ran"])
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["synced"], ["box-a"])
        self.assertEqual(summary["offline"], ["box-b"])
        self.assertEqual(summary["failed"], {})


class OpcContractTests(unittest.TestCase):
    def test_v2_bridge_spec_parses_every_wire_field(self):
        raw = json.loads(OPC_SPEC_JSON)
        spec = contracts.ExecutionSpec.from_dict(raw, strict_formation=True)
        self.assertEqual(spec, contracts.ExecutionSpec(
            version="2.0",
            task_id="opc-task-27",
            project="chatroom",
            repo_path="/workspace/chatroom",
            title="校验事件流",
            description="保持 OPC 的运行事件协议",
            formation="pair",
            complexity="complex",
            risk_tier="high",
            verify_command="npm run check",
            design_doc_path="/workspace/chatroom/docs/events.md",
            reference_repos=raw["referenceRepos"],
            qa_policy=contracts.QaPolicy(
                risk_tier="high", skip_audit=False, max_fix_rounds=7,
                enable_auto_escalation=True, max_duration_secs=3600, max_cost_usd=25.0,
            ),
            closeout_policy=contracts.CloseoutPolicy(
                mode="open_pr", auto_push=True, protected_repo=True, cleanup_all=True,
            ),
            fleet=contracts.FleetConfig(
                target_host="worker-1", preferred_nodes=["worker-1"], git_hub_host="git-hub",
                load_balance_strategy="pinned", pinned_runner="codex",
            ),
        ))

    def test_v2_closeout_defaults_and_protected_repo_override(self):
        raw = json.loads(OPC_SPEC_JSON)
        for policy, expected_mode in (
            (None, "auto_merge"),
            ({}, "auto_merge"),
            ({"protectedRepo": False}, "auto_merge"),
            ({"protectedRepo": True}, "open_pr"),
            ({"protectedRepo": True, "mode": "auto_merge"}, "open_pr"),
        ):
            with self.subTest(policy=policy):
                if policy is None:
                    raw.pop("closeoutPolicy")
                else:
                    raw["closeoutPolicy"] = policy
                self.assertEqual(contracts.ExecutionSpec.from_dict(raw).closeout_policy.mode, expected_mode)

    def test_event_emitter_writes_only_opc_ndjson(self):
        output = io.StringIO()
        with redirect_stdout(output):
            emitter = contracts.EventEmitter(json_mode=True, run_id="run-27")
            emitter.emit("formation_resolved", taskId="opc-task-27", resolvedMode="pair", activeNodes=["worker-1"])
            emitter.emit("verify_result", taskId="opc-task-27", round=2, verifyPassed=True, verifyOutputTail="通过\n第二行")
            emitter.emit("execution_finished", taskId="opc-task-27", status="completed")

        self.assertTrue(output.getvalue().endswith("\n"))
        lines = output.getvalue().splitlines()
        self.assertEqual(len(lines), 3)
        events = [json.loads(line) for line in lines]
        self.assertEqual(events, emitter.history)
        for event in events:
            self.assertRegex(event.pop("ts"), r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
            self.assertEqual(event.pop("taskId"), "opc-task-27")
            self.assertEqual(event.pop("run_id"), "run-27")
        self.assertEqual(events, [
            {"event": "formation_resolved", "resolvedMode": "pair", "activeNodes": ["worker-1"]},
            {"event": "verify_result", "round": 2, "verifyPassed": True, "verifyOutputTail": "通过\n第二行"},
            {"event": "execution_finished", "status": "completed"},
        ])


if __name__ == "__main__":
    unittest.main()
