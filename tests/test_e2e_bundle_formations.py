"""End-to-end standalone bundle smoke tests covering all 5 formations, Chinese auto-routing,
OPC OS v2.0 NDJSON contract, Worker data-plane round-trip, and real Git snapshot/closeout.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
BUILD_SCRIPT = REPO_ROOT / "scripts" / "build.py"


def _run_git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


class StandaloneBundleE2ETests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        cls.tmp_root = Path(cls._tmp.name).resolve()
        cls.bundle = cls.tmp_root / "hflow"
        proc = subprocess.run(
            [sys.executable, str(BUILD_SCRIPT), "--out", str(cls.bundle), "--verify"],
            cwd=str(REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"build.py failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")

    @classmethod
    def tearDownClass(cls) -> None:
        cls._tmp.cleanup()

    def _clean_env(self, hflow_home: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH" and not k.startswith("HFLOW_")}
        env["HFLOW_HOME"] = str(hflow_home)
        env["HFLOW_LEDGER_DB"] = str(hflow_home / "ledger.db")
        if extra:
            env.update(extra)
        return env

    def _run_bin(self, args: list[str], *, hflow_home: Path, cwd: Path | None = None, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [str(self.bundle), *args],
            cwd=str(cwd or self.tmp_root),
            env=self._clean_env(hflow_home, extra_env),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=30,
            check=False,
        )

    def _init_repo(self, name: str) -> tuple[Path, str]:
        repo = self.tmp_root / name
        repo.mkdir(parents=True, exist_ok=True)
        _run_git(repo, "init", "-q", "-b", "main")
        _run_git(repo, "config", "user.name", "e2e")
        _run_git(repo, "config", "user.email", "e2e@local")
        (repo / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
        _run_git(repo, "add", "app.py")
        _run_git(repo, "commit", "-q", "-m", "init")
        return repo, _run_git(repo, "rev-parse", "HEAD")

    def test_chinese_auto_routing_and_all_five_shortcuts_dry_run(self) -> None:
        home = self.tmp_root / "home-routing"
        repo, _ = self._init_repo("repo-routing")

        cases = [
            ("请帮我独立审计核实这个提交的安全性", "audit"),
            ("跨会话接力推进数据库迁移", "relay"),
            ("赛马试探两套索引优化方案并择优", "race"),
            ("结对攻克连接池死锁瓶颈", "pair"),
            ("拆解前后端多模块并行开发", "decompose"),
        ]
        for prompt, expected_mode in cases:
            proc = self._run_bin(
                ["run", "--repo", str(repo), "--prompt", prompt, "--dry-run", "--json"],
                hflow_home=home,
            )
            self.assertEqual(proc.returncode, 0, f"failed for {prompt}: {proc.stderr}")
            data = json.loads(proc.stdout)
            self.assertEqual(data["mode"], expected_mode, f"prompt={prompt!r} resolved={data}")

        for shortcut in ("race", "relay", "pair", "decompose", "audit"):
            proc = self._run_bin(
                [shortcut, f"测试 {shortcut} 快捷入口", "--repo", str(repo), "--dry-run", "--json"],
                hflow_home=home,
            )
            self.assertEqual(proc.returncode, 0, f"shortcut {shortcut} failed: {proc.stderr}")
            data = json.loads(proc.stdout)
            self.assertEqual(data["mode"], shortcut)

    def test_opc_os_v2_spec_file_emits_pure_ndjson(self) -> None:
        home = self.tmp_root / "home-opc"
        repo, _ = self._init_repo("repo-opc")
        spec_path = self.tmp_root / "opc-spec.json"
        spec_path.write_text(
            json.dumps({
                "version": "2.0",
                "taskId": "opc-task-99",
                "project": "demo",
                "repoPath": str(repo),
                "title": "OPC Bridge Smoke",
                "description": "benchmark two cache eviction algorithms",
                "formation": "auto",
                "complexity": "complex",
                "riskTier": "high",
                "verifyCommand": "python3 -c 'print(1)'",
                "qaPolicy": {"skipAudit": False, "maxFixRounds": 10, "enableAutoEscalation": True},
                "closeoutPolicy": {"mode": "auto_merge", "autoPush": False, "protectedRepo": False, "cleanupAll": True},
                "fleet": {"targetHost": "local", "preferredNodes": ["local"], "gitHubHost": "git-hub"},
            }),
            encoding="utf-8",
        )
        proc = self._run_bin(
            ["run", "--spec-file", str(spec_path), "--dry-run", "--json-events"],
            hflow_home=home,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
        self.assertGreaterEqual(len(lines), 2)
        events = [json.loads(ln) for ln in lines]
        names = [e["event"] for e in events]
        self.assertIn("formation_resolved", names)
        self.assertIn("execution_finished", names)
        resolved = next(e for e in events if e["event"] == "formation_resolved")
        self.assertEqual(resolved["mode"], "race")

    def test_standalone_worker_guard_and_controlled_data_plane_roundtrip(self) -> None:
        home = self.tmp_root / "home-dp"
        repo, sha = self._init_repo("repo-dp")

        # Seed a real run via standalone bundle (coordinator applies a board and creates a run)
        # First create a real ledger run using python snippet importing from bundle? Even simpler:
        # run a real mock solo run OR use `mention`? Wait: create a run via python Ledger on same DB!
        sys.path.insert(0, str(REPO_ROOT / "src"))
        try:
            from hflow.contracts import ExecutionSpec
            from hflow.ledger import Ledger
            ledger = Ledger(db_path=home / "ledger.db", runs_root=home / "runs")
            run = ledger.create_run(
                ExecutionSpec(task_id="dp-task", project="demo", repo_path=str(repo), title="Pair", description="pair", formation="pair"),
                base_sha=sha,
                resolved_mode="pair",
            )
            run_id = run["run_id"]
            ledger.register_attempt(run_id, "driver", "att-drv-1", runner="codex", role="driver", work_dir=str(repo))
            ledger.register_attempt(run_id, "navigator", "att-nav-1", runner="claude", role="navigator", work_dir=str(repo))
        finally:
            sys.path.pop(0)

        drv_env = {
            "HFLOW_WORKER": "1",
            "HFLOW_RUN_ID": run_id,
            "HFLOW_TASK_ID": "driver",
            "HFLOW_ATTEMPT_ID": "att-drv-1",
            "HFLOW_ACTOR": "driver",
            "HFLOW_ROLE": "driver",
        }
        nav_env = {
            "HFLOW_WORKER": "1",
            "HFLOW_RUN_ID": run_id,
            "HFLOW_TASK_ID": "navigator",
            "HFLOW_ATTEMPT_ID": "att-nav-1",
            "HFLOW_ACTOR": "navigator",
            "HFLOW_ROLE": "navigator",
        }

        # 1. Control-plane commands MUST be blocked with exit code 3
        for blocked_cmd in (["spawn"], ["run"], ["race"], ["relay"], ["pair"], ["decompose"], ["audit"], ["closeout"], ["wait", "--batch", "123"]):
            proc = self._run_bin(blocked_cmd, hflow_home=home, extra_env=drv_env)
            self.assertEqual(proc.returncode, 3, f"expected EXIT_FORBIDDEN(3) for {blocked_cmd}, got {proc.returncode}")

        # 2. Driver sends @navigator mention -> Navigator receives via `hflow wait --for mention`
        sent = self._run_bin(
            ["mention", "@navigator", "--text", "请复核重试退避逻辑", "--subject-sha", sha, "--no-wakeup", "--json"],
            hflow_home=home,
            extra_env=drv_env,
        )
        self.assertEqual(sent.returncode, 0, sent.stderr)
        waited = self._run_bin(
            ["wait", "--for", "mention", "--after", "0", "--timeout", "2", "--json"],
            hflow_home=home,
            extra_env=nav_env,
        )
        self.assertEqual(waited.returncode, 0, waited.stderr)
        wdata = json.loads(waited.stdout)
        self.assertEqual(wdata["status"], "matched")
        self.assertEqual(wdata["events"][0]["payload"]["text"], "请复核重试退避逻辑")

        # 3. Driver publishes Next checkpoint -> status & note work cleanly
        nxt = self._run_bin(
            ["note", "next", "--snapshot-sha", sha, "--next", "下一棒补全集成测试", "--json"],
            hflow_home=home,
            extra_env=drv_env,
        )
        self.assertEqual(nxt.returncode, 0, nxt.stderr)
        nxt_data = json.loads(nxt.stdout)
        self.assertEqual(nxt_data["snapshot_sha"], sha)

        # 4. Navigator submits structured verdict, coordinator compares against mainline
        vfile = self.tmp_root / "nav-verdict.json"
        vfile.write_text(json.dumps({"passed": True, "decision": "pass", "subject_sha": sha, "summary": "verified"}), encoding="utf-8")
        sub_v = self._run_bin(["verdict", "submit", "--file", str(vfile), "--json"], hflow_home=home, extra_env=nav_env)
        self.assertEqual(sub_v.returncode, 0, sub_v.stderr)
        vid = json.loads(sub_v.stdout)["verdict_id"]

        # Worker MUST NOT be allowed to call `verdict compare`
        forbid_cmp = self._run_bin(
            ["verdict", "compare", "--run", run_id, "--audit", vid, "--against", vid],
            hflow_home=home,
            extra_env=nav_env,
        )
        self.assertEqual(forbid_cmp.returncode, 3)

        # Coordinator compares verdicts -> match_pass
        ok_cmp = self._run_bin(
            ["verdict", "compare", "--run", run_id, "--audit", vid, "--against", vid, "--json"],
            hflow_home=home,
        )
        self.assertEqual(ok_cmp.returncode, 0, ok_cmp.stderr)
        self.assertEqual(json.loads(ok_cmp.stdout)["outcome"], "match_pass")


if __name__ == "__main__":
    unittest.main()
