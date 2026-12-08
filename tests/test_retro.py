"""Unit tests for hflow.retro analytics, rendering, persistence, and AGY review/self-repair."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from hflow import retro, selftest
from hflow.contracts import AuditVerdict, ExecutionSpec, RunnerHealth, VerifyResult
from hflow.ledger import Ledger


def _iso_ago(*, minutes: float = 0.0, days: float = 0.0) -> str:
    dt = datetime.now(timezone.utc) - timedelta(days=days, minutes=minutes)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _set_run_times(ledger: Ledger, run_id: str, *, created_at: str, updated_at: str) -> None:
    with closing(ledger._connect()) as db:
        db.execute(
            "UPDATE runs SET created_at = ?, updated_at = ? WHERE run_id = ?",
            (created_at, updated_at, run_id),
        )


def _set_attempt_times(ledger: Ledger, attempt_id: str, *, created_at: str, updated_at: str) -> None:
    with closing(ledger._connect()) as db:
        db.execute(
            "UPDATE attempts SET created_at = ?, updated_at = ? WHERE attempt_id = ?",
            (created_at, updated_at, attempt_id),
        )


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )


def _make_fake_source_repo(
    root: Path,
    *,
    check_exit_code: int = 0,
    build_exit_code: int = 0,
    init_git: bool = True,
) -> Path:
    repo = root / "herdr-flow-src"
    (repo / "src" / "hflow").mkdir(parents=True, exist_ok=True)
    (repo / "scripts").mkdir(parents=True, exist_ok=True)
    (repo / ".gitignore").write_text("__pycache__/\n*.pyc\ndist/\n", encoding="utf-8")
    (repo / "src" / "hflow" / "cli.py").write_text("VALUE = 1\n", encoding="utf-8")
    (repo / "scripts" / "check.py").write_text(
        "import json, sys\n"
        "from pathlib import Path\n"
        f"print('stub check args:', sys.argv[1:])\n"
        f"sys.exit({check_exit_code})\n",
        encoding="utf-8",
    )
    (repo / "scripts" / "build.py").write_text(
        "import json, sys\n"
        "from pathlib import Path\n"
        "marker = Path(__file__).resolve().parent.parent / '.build_invocations.json'\n"
        "prev = json.loads(marker.read_text(encoding='utf-8')) if marker.is_file() else []\n"
        "prev.append(sys.argv[1:])\n"
        "marker.write_text(json.dumps(prev), encoding='utf-8')\n"
        f"print('stub build args:', sys.argv[1:])\n"
        f"sys.exit({build_exit_code})\n",
        encoding="utf-8",
    )
    (repo / "scripts" / "install.sh").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")

    if init_git:
        _git(repo, "init", "-b", "main")
        _git(repo, "config", "user.name", "Test Author")
        _git(repo, "config", "user.email", "test@example.com")
        _git(repo, "add", "-A")
        _git(repo, "commit", "-m", "initial")
    return repo


class RetroAnalyticsTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="hflow-retro-test-")
        self.root = Path(self._tmp.name).resolve()
        self.home_dir = self.root / "hflow-home"
        self.home_dir.mkdir(parents=True, exist_ok=True)
        self._env_patch = patch.dict(os.environ, {"HFLOW_HOME": str(self.home_dir)}, clear=False)
        self._env_patch.start()
        self.ledger = Ledger(db_path=self.home_dir / "ledger.db")

    def tearDown(self) -> None:
        self._env_patch.stop()
        self._tmp.cleanup()

    def _create_run(
        self,
        run_id: str,
        *,
        formation: str = "decompose",
        status: str = "completed",
        repo_path: str = "/tmp/sample-repo",
        created_at: str | None = None,
        updated_at: str | None = None,
        summary: dict | None = None,
    ) -> dict:
        spec = ExecutionSpec(
            task_id=f"task-{run_id}",
            project="sample",
            repo_path=repo_path,
            title=f"Title {run_id}",
            description="Synthetic run",
            formation=formation,
        )
        rec = self.ledger.create_run(spec, run_id=run_id, resolved_mode=formation)
        self.ledger.update_run_status(run_id, status, summary=summary or {})
        if created_at or updated_at:
            _set_run_times(
                self.ledger,
                run_id,
                created_at=created_at or rec["created_at"],
                updated_at=updated_at or rec["updated_at"],
            )
        return rec

    def test_empty_ledger_report_render_and_bundle(self) -> None:
        report = retro.collect_retro_report(self.ledger, include_live=False)
        self.assertRegex(report["retro_id"], r"^retro-\d{8}-\d{6}-[0-9a-f]{6}$")
        self.assertEqual(report["overview"]["total_runs"], 0)
        self.assertEqual(report["overview"]["success_rate"], 0.0)
        self.assertEqual(report["overview"]["duration_p50_secs"], 0.0)
        self.assertEqual(report["overview"]["duration_p90_secs"], 0.0)
        self.assertEqual(report["by_formation"], [])
        self.assertEqual(report["by_runner"], [])
        self.assertEqual(report["failure_clusters"], [])
        self.assertIsNone(report["hygiene"]["live_hf_terminals"])

        md = retro.render_retro_markdown(report)
        term = retro.render_retro_terminal(report)
        for cmd_hint in ("hflow retro --review", "hflow retro --fix", "hflow retro --fix --apply"):
            self.assertIn(cmd_hint, md)
            self.assertIn(cmd_hint, term)

        extra_out = self.root / "exported" / "retro.md"
        bundle = retro.save_retro_bundle(self.ledger, report, out_path=str(extra_out))
        self.assertEqual(set(bundle.keys()), {"retro_dir", "report_json", "report_md", "out_path"})
        self.assertTrue(Path(bundle["report_json"]).is_file())
        self.assertTrue(Path(bundle["report_md"]).is_file())
        self.assertTrue(extra_out.is_file())
        self.assertEqual(json.loads(Path(bundle["report_json"]).read_text(encoding="utf-8"))["retro_id"], report["retro_id"])
        self.assertEqual(extra_out.read_text(encoding="utf-8"), Path(bundle["report_md"]).read_text(encoding="utf-8"))

    def test_metrics_formations_runners_stalled_and_filters(self) -> None:
        repo_a = str(self.root / "repo-alpha")
        repo_b = str(self.root / "repo-beta")

        # 1. Completed decompose run (duration 120s, 2 QA rounds, 1 escalation via both event types)
        self._create_run(
            "run-ok-1",
            formation="decompose",
            status="completed",
            repo_path=repo_a,
            created_at=_iso_ago(minutes=20),
            updated_at=_iso_ago(minutes=18),
        )
        self.ledger.append_event("run-ok-1", "qa_round_start", "coordinator", payload={"round": 1})
        self.ledger.append_event("run-ok-1", "qa_round_start", "coordinator", payload={"round": 2})
        self.ledger.append_event("run-ok-1", "qa_escalation", "coordinator", payload={"action": "switch_runner"})
        self.ledger.append_event("run-ok-1", "escalation.triggered", "coordinator", payload={"action": "switch_runner"})
        self.ledger.register_attempt("run-ok-1", "t1", "att-1", runner="grok", status="completed")
        self.ledger.update_attempt("att-1", status="completed")
        _set_attempt_times(self.ledger, "att-1", created_at=_iso_ago(minutes=20), updated_at=_iso_ago(minutes=19))
        self.ledger.record_runner_telemetry(runner_id="grok", ok=True, formation="decompose", duration_secs=35.0)

        # 2. Awaiting closeout decompose run (duration 60s, counts as success)
        self._create_run(
            "run-ok-2",
            formation="decompose",
            status="awaiting_closeout",
            repo_path=repo_a,
            created_at=_iso_ago(minutes=15),
            updated_at=_iso_ago(minutes=14),
            summary={"qa": {"round": 1, "escalations": []}},
        )
        self.ledger.register_attempt("run-ok-2", "t2", "att-2", runner="cursor-mid", status="completed")
        self.ledger.update_attempt("att-2", status="completed")
        self.ledger.record_runner_telemetry(runner_id="cursor-mid", ok=True, formation="decompose", duration_secs=55.0)

        # 3. Failed solo run (duration 300s)
        self._create_run(
            "run-fail-1",
            formation="solo",
            status="failed",
            repo_path=repo_a,
            created_at=_iso_ago(minutes=15),
            updated_at=_iso_ago(minutes=10),
        )
        self.ledger.register_attempt("run-fail-1", "t3", "att-3", runner="grok", status="failed")
        self.ledger.update_attempt("att-3", status="failed", error="unknown option '--bogus-flag'")
        self.ledger.record_runner_telemetry(
            runner_id="grok", ok=False, formation="solo", failure_domain="cli_compat", duration_secs=12.0,
        )

        # 4. Stalled running decompose run (updated 45m ago > STALLED_RUN_MINUTES=30)
        self._create_run(
            "run-stalled-1",
            formation="decompose",
            status="running",
            repo_path=repo_a,
            created_at=_iso_ago(minutes=60),
            updated_at=_iso_ago(minutes=45),
        )
        self.ledger.register_attempt("run-stalled-1", "t4", "att-4", runner="agy", status="running")
        _set_attempt_times(self.ledger, "att-4", created_at=_iso_ago(minutes=60), updated_at=_iso_ago(minutes=45))

        # 5. Fresh running run (updated 5m ago -> NOT stalled -> counted in 'other')
        self._create_run(
            "run-fresh-1",
            formation="pair",
            status="running",
            repo_path=repo_b,
            created_at=_iso_ago(minutes=8),
            updated_at=_iso_ago(minutes=5),
        )

        # 6. Old run outside 7-day window (12 days ago)
        self._create_run(
            "run-old-1",
            formation="race",
            status="completed",
            repo_path=repo_b,
            created_at=_iso_ago(days=12, minutes=10),
            updated_at=_iso_ago(days=12, minutes=5),
        )

        # Telemetry-only runner (claude) + degraded runner health
        self.ledger.record_runner_telemetry(runner_id="claude", ok=True, formation="solo", duration_secs=80.0)
        self.ledger.upsert_runner_health(
            RunnerHealth(runner_id="omp", host_id="local", status="blocked", failure_domain="auth", reason="401 expired"),
        )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        ov = report["overview"]
        self.assertEqual(ov["total_runs"], 5)  # excludes run-old-1
        self.assertEqual(ov["success_count"], 2)
        self.assertEqual(ov["failed_count"], 1)
        self.assertEqual(ov["stalled_runs"], 1)
        self.assertAlmostEqual(ov["success_rate"], 0.4, places=4)
        # Terminal run durations: [60.0, 120.0, 300.0] -> p50=120.0, p90=264.0
        self.assertAlmostEqual(ov["duration_p50_secs"], 120.0, places=1)
        self.assertAlmostEqual(ov["duration_p90_secs"], 264.0, places=1)

        by_form = {row["formation"]: row for row in report["by_formation"]}
        self.assertEqual(set(by_form.keys()), {"decompose", "solo", "pair"})
        dec = by_form["decompose"]
        self.assertEqual((dec["total"], dec["ok"], dec["failed"], dec["stalled"], dec["other"]), (3, 2, 0, 1, 0))
        self.assertEqual(dec["escalations"], 1)  # no double count of qa_escalation + escalation.triggered
        self.assertAlmostEqual(dec["avg_qa_rounds"], 1.0, places=2)  # (2 + 1 + 0) / 3

        by_runner = {row["runner"]: row for row in report["by_runner"]}
        self.assertIn("grok", by_runner)
        self.assertIn("claude", by_runner)  # telemetry-only runner included
        self.assertEqual((by_runner["grok"]["attempts"], by_runner["grok"]["ok"], by_runner["grok"]["failed"]), (2, 1, 1))
        self.assertAlmostEqual(by_runner["grok"]["p50_duration_secs"], 23.5, places=1)  # median of [12.0, 35.0]
        self.assertTrue(any("bogus-flag" in err for err in by_runner["grok"]["top_errors"]))

        # Hygiene checks
        self.assertEqual(report["hygiene"]["stalled_run_ids"], ["run-stalled-1"])
        self.assertTrue(any(d["runner_id"] == "omp" and d["status"] == "blocked" for d in report["hygiene"]["degraded_runners"]))

        # Filters: days<=0 includes old run; run_id bypasses days window; repo_path & formation & limit
        all_days = retro.collect_retro_report(self.ledger, days=0, include_live=False)
        self.assertEqual(all_days["overview"]["total_runs"], 6)

        single_old = retro.collect_retro_report(self.ledger, days=7, run_id="run-old-1", include_live=False)
        self.assertEqual(single_old["overview"]["total_runs"], 1)

        repo_filtered = retro.collect_retro_report(self.ledger, days=0, repo_path="repo-beta", include_live=False)
        self.assertEqual(repo_filtered["overview"]["total_runs"], 2)

        form_filtered = retro.collect_retro_report(self.ledger, days=7, formation="solo", include_live=False)
        self.assertEqual(form_filtered["overview"]["total_runs"], 1)

        limited = retro.collect_retro_report(self.ledger, days=0, limit=2, include_live=False)
        self.assertEqual(limited["overview"]["total_runs"], 2)

    def test_failure_clusters_heuristics_redaction_and_archived_logs(self) -> None:
        # Dynamically assemble dirty strings so this test file contains no verbatim leaks
        dirty_path = "/" + "Users" + "/jdoe/private-repo/secret.py"
        dirty_token = "sk" + "-1234567890abcdefghijklmn"
        dirty_ip = "10.0." + "8.42"
        dirty_gw = "corpgw" + "/anthropic/claude-opus-5"

        self._create_run("run-c1", formation="decompose", status="failed", created_at=_iso_ago(minutes=25), updated_at=_iso_ago(minutes=20))
        self._create_run("run-c2", formation="solo", status="failed", created_at=_iso_ago(minutes=20), updated_at=_iso_ago(minutes=15))
        self._create_run("run-c3", formation="pair", status="running", created_at=_iso_ago(minutes=90), updated_at=_iso_ago(minutes=50))

        # Archived worker logs under <ledger_root>/runs/run-c1/logs/*.log
        log_dir = self.ledger.run_dir("run-c1") / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        log_a = log_dir / "worker-a.log"
        log_b = log_dir / "worker-b.log"
        log_a.write_text("worker a output\n", encoding="utf-8")
        log_b.write_text("worker b output\n", encoding="utf-8")

        # 1. Idle-send rejection (2 occurrences across attempts -> grouped into 1 cluster)
        self.ledger.register_attempt("run-c1", "t1", "att-c1", runner="grok", status="failed")
        self.ledger.update_attempt(
            "att-c1", status="failed",
            error=f"hc send --if idle rejected at {dirty_path}:12 token={dirty_token}",
        )
        self.ledger.register_attempt("run-c2", "t2", "att-c2", runner="cursor-mid", status="failed")
        self.ledger.update_attempt(
            "att-c2", status="failed",
            error=f"hc send --if idle rejected at {dirty_path}:99 token={dirty_token}",
        )

        # 2. CLI flag parse error via incidents (count=3)
        for _ in range(3):
            selftest.record_incident(
                self.ledger,
                text=f"error: unknown option '--bad-flag' on {dirty_ip} model={dirty_gw}",
                runner_id="agy",
                run_id="run-c1",
                formation="decompose",
            )

        # 3. Read-only sandbox temp dir via verify_results
        self.ledger.save_verify_result(
            "run-c1", "t1", "att-c1",
            VerifyResult(
                check_id="unit",
                command="pytest",
                subject_sha="abc123",
                status="fail",
                exit_code=1,
                output_tail="OSError: [Errno 30] Read-only file system: '/tmp/hflow-xyz/tmpfile'",
            ),
        )

        # 4. Out-of-scope defect via failed verdict
        self.ledger.save_verdict(
            AuditVerdict(
                passed=False,
                verify_passed=True,
                auditor_runner="claude",
                summary="Scope violation",
                defects=["Worker modified files outside allowed_paths (out-of-scope edit)"],
                run_id="run-c2",
                task_id="t2",
                attempt_id="att-c2",
                subject_sha="def456",
            )
        )

        # 5. Auth failure via incident
        selftest.record_incident(
            self.ledger,
            text="Authentication failed: 401 session expired",
            runner_id="codex",
            run_id="run-c2",
            formation="solo",
        )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        clusters = report["failure_clusters"]
        self.assertGreaterEqual(len(clusters), 6)
        self.assertLessEqual(len(clusters), 15)
        # Sorted descending by count
        counts = [cl["count"] for cl in clusters]
        self.assertEqual(counts, sorted(counts, reverse=True))

        by_cat = {cl["category"]: cl for cl in clusters}
        for expected_cat in (
            "cli_flag_error",
            "idle_send_rejected",
            "sandbox_readonly_tmp",
            "out_of_scope",
            "auth_or_quota",
            "timeout_or_stall",
        ):
            self.assertIn(expected_cat, by_cat, f"Missing expected cluster category {expected_cat}")
            self.assertTrue(by_cat[expected_cat]["heuristic_hint"])

        # Top cluster should be cli_flag_error (x3)
        self.assertEqual(by_cat["cli_flag_error"]["count"], 3)
        # Idle-send cluster merged across two runs & runners, discovered archived logs
        idle_cl = by_cat["idle_send_rejected"]
        self.assertEqual(idle_cl["count"], 2)
        self.assertEqual(set(idle_cl["affected_runners"]), {"grok", "cursor-mid"})
        self.assertEqual(set(idle_cl["sample_log_paths"]), {str(log_a), str(log_b)})

        # Every cluster excerpt MUST pass strict privacy scan with zero leaks
        for cl in clusters:
            leaks = selftest.assert_privacy_clean(
                cl["sample_excerpt"], strict=True, allow_test_placeholders=False,
            )
            self.assertEqual(leaks, [], f"Unredacted excerpt in cluster {cl['category']}: {leaks}")

        # Rendered markdown & terminal include cluster info and archived log references
        md = retro.render_retro_markdown(report)
        self.assertIn("cli_flag_error", md)
        self.assertIn("worker-a.log", md)
        self.assertNotIn(dirty_token, md)
        self.assertNotIn(dirty_ip, md)

    def test_failure_clusters_capped_at_top_15(self) -> None:
        self._create_run("run-many", formation="solo", status="failed")
        for idx in range(20):
            att_id = f"att-many-{idx}"
            self.ledger.register_attempt("run-many", f"t-{idx}", att_id, runner="grok", status="failed")
            self.ledger.update_attempt(
                att_id,
                status="failed",
                error=f"DistinctSyntheticFailureAlpha{idx} unexpected sentinel_{idx}",
            )
        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        self.assertEqual(len(report["failure_clusters"]), 15)

    def test_live_hf_terminals_query_and_timeout_safety(self) -> None:
        fake_hc_payload = json.dumps({
            "terminals": [
                {"id": "t-1", "name": "hf-abc123-shard1", "status": {"state": "idle"}},
                {"id": "t-2", "name": "user-shell", "status": "running"},
                {"id": "t-3", "name": "hf-abc123-shard2", "state": "running"},
            ]
        })
        fake_proc = subprocess.CompletedProcess(["hc", "ls", "--json"], 0, stdout=fake_hc_payload, stderr="")
        with patch.object(retro.subprocess, "run", return_value=fake_proc) as mocked_run:
            report = retro.collect_retro_report(self.ledger, include_live=True)
            self.assertEqual(mocked_run.call_args.kwargs.get("timeout"), 3)
        live = report["hygiene"]["live_hf_terminals"]
        self.assertIsNotNone(live)
        self.assertEqual(len(live), 2)
        self.assertEqual([t["name"] for t in live], ["hf-abc123-shard1", "hf-abc123-shard2"])

        with patch.object(retro.subprocess, "run", side_effect=subprocess.TimeoutExpired(["hc"], 3)):
            report_timeout = retro.collect_retro_report(self.ledger, include_live=True)
        self.assertEqual(report_timeout["hygiene"]["live_hf_terminals"], [])


class ResolveSourceRepoTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="hflow-retro-repo-")
        self.root = Path(self._tmp.name).resolve()
        self.home_dir = self.root / "hflow-home"
        self.home_dir.mkdir(parents=True, exist_ok=True)
        self.repo_explicit = _make_fake_source_repo(self.root / "exp", init_git=False)
        self.repo_env = _make_fake_source_repo(self.root / "env", init_git=False)
        self.repo_cfg = _make_fake_source_repo(self.root / "cfg", init_git=False)
        self.repo_cwd = _make_fake_source_repo(self.root / "cwd", init_git=False)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_resolution_precedence_and_validation(self) -> None:
        (self.home_dir / "config.json").write_text(
            json.dumps({"source_repo": str(self.repo_cfg)}), encoding="utf-8",
        )
        invalid_dir = self.root / "not-a-repo"
        invalid_dir.mkdir()

        with patch.dict(
            os.environ,
            {"HFLOW_HOME": str(self.home_dir), "HFLOW_SOURCE_REPO": str(self.repo_env)},
            clear=False,
        ):
            # (a) Explicit valid wins over env/config/cwd
            self.assertEqual(retro.resolve_hflow_source_repo(str(self.repo_explicit)), self.repo_explicit)
            # (a) Explicit invalid returns None rather than silently picking another repo
            self.assertIsNone(retro.resolve_hflow_source_repo(str(invalid_dir)))
            # (b) Env wins over config/cwd
            self.assertEqual(retro.resolve_hflow_source_repo(), self.repo_env)

        # (c) Config wins over cwd when env is unset
        with patch.dict(os.environ, {"HFLOW_HOME": str(self.home_dir), "HFLOW_SOURCE_REPO": ""}, clear=False):
            self.assertEqual(retro.resolve_hflow_source_repo(), self.repo_cfg)

        # (d) Path.cwd() and its parents win over __file__ when env & config are unset
        (self.home_dir / "config.json").write_text("{}", encoding="utf-8")
        nested = self.repo_cwd / "src" / "hflow"
        saved_cwd = os.getcwd()
        try:
            os.chdir(nested)
            with patch.dict(os.environ, {"HFLOW_HOME": str(self.home_dir), "HFLOW_SOURCE_REPO": ""}, clear=False):
                self.assertEqual(retro.resolve_hflow_source_repo(), self.repo_cwd)

            # (e) Outside any repo, falls back to Path(__file__).resolve().parents (real repo root)
            os.chdir(invalid_dir)
            with patch.dict(os.environ, {"HFLOW_HOME": str(self.home_dir), "HFLOW_SOURCE_REPO": ""}, clear=False):
                resolved = retro.resolve_hflow_source_repo()
                self.assertIsNotNone(resolved)
                self.assertTrue((resolved / "src" / "hflow" / "cli.py").is_file())
                self.assertTrue((resolved / "scripts" / "check.py").is_file())
        finally:
            os.chdir(saved_cwd)


class RetroAgentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="hflow-retro-agent-")
        self.root = Path(self._tmp.name).resolve()
        self.home_dir = self.root / "hflow-home"
        self.home_dir.mkdir(parents=True, exist_ok=True)
        self._env_patch = patch.dict(os.environ, {"HFLOW_HOME": str(self.home_dir)}, clear=False)
        self._env_patch.start()
        self.ledger = Ledger(db_path=self.home_dir / "ledger.db")
        spec = ExecutionSpec(
            task_id="t1", project="demo", repo_path=str(self.root / "demo"),
            title="Demo", description="Demo run", formation="solo",
        )
        self.ledger.create_run(spec, run_id="run-agent-1", resolved_mode="solo")
        self.ledger.update_run_status("run-agent-1", "failed")
        self.ledger.register_attempt("run-agent-1", "t1", "att-a1", runner="grok", status="failed")
        self.ledger.update_attempt("att-a1", status="failed", error="unknown option '--legacy'")
        self.report = retro.collect_retro_report(self.ledger, include_live=False)
        self.bundle = retro.save_retro_bundle(self.ledger, self.report)

    def tearDown(self) -> None:
        self._env_patch.stop()
        self._tmp.cleanup()

    def _intercept_agy(self, handler):
        real_run = subprocess.run

        def _fake_run(cmd, *args, **kwargs):
            if isinstance(cmd, (list, tuple)) and cmd and str(cmd[0]) == "agy":
                return handler(cmd, kwargs)
            return real_run(cmd, *args, **kwargs)

        return patch.object(retro.subprocess, "run", side_effect=_fake_run)

    def test_invalid_mode_raises(self) -> None:
        with self.assertRaises(ValueError):
            retro.run_retro_agent(self.ledger, self.report, self.bundle, mode="invalid")

    def test_dry_run_builds_prompt_and_agy_cmd_without_subprocesses(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "dry", init_git=True)
        with patch.object(retro.subprocess, "run") as mocked_run:
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="fix",
                runner="agy",
                source_repo=source_repo,
                dry_run=True,
            )
            mocked_run.assert_not_called()

        self.assertTrue(res["ok"])
        self.assertTrue(res["dry_run"])
        self.assertEqual(res["mode"], "fix")
        self.assertEqual(res["runner"], "agy")
        self.assertEqual(res["source_repo"], str(source_repo))
        self.assertEqual(res["command"][0], "agy")
        self.assertIn("--dangerously-skip-permissions", res["command"])
        self.assertTrue(any(str(arg).startswith("--print=") for arg in res["command"]))
        prompt_path = Path(res["prompt_file"])
        self.assertTrue(prompt_path.is_file())
        prompt_text = prompt_path.read_text(encoding="utf-8")
        self.assertIn(self.bundle["report_md"], prompt_text)
        self.assertIn(self.bundle["report_json"], prompt_text)
        self.assertFalse((Path(self.bundle["retro_dir"]) / "worktree").exists())

    def test_review_mode_writes_review_and_verifies_repo_untouched(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "rev", init_git=True)
        seen_env: dict[str, str] = {}

        def _fake_agy(cmd, kwargs):
            seen_env.update(kwargs.get("env") or {})
            return subprocess.CompletedProcess(cmd, 0, stdout="# AGY Root-Cause Review\nAll clean.\n", stderr="")

        with self._intercept_agy(_fake_agy):
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="review",
                runner="agy",
                source_repo=source_repo,
            )

        self.assertTrue(res["ok"])
        self.assertEqual(res["mode"], "review")
        self.assertEqual(res["returncode"], 0)
        self.assertTrue(res["repo_untouched"])
        self.assertEqual(seen_env.get("HFLOW_WORKER"), "0")
        review_file = Path(res["review_path"])
        self.assertTrue(review_file.is_file())
        self.assertIn("AGY Root-Cause Review", review_file.read_text(encoding="utf-8"))

    def test_review_mode_flags_unexpected_repo_modification(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "rev-dirty", init_git=True)

        def _naughty_agy(cmd, kwargs):
            (Path(kwargs["cwd"]) / "src" / "hflow" / "cli.py").write_text("VALUE = 999\n", encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="Modified file\n", stderr="")

        with self._intercept_agy(_naughty_agy):
            res = retro.run_retro_agent(
                self.ledger, self.report, self.bundle, mode="review", source_repo=source_repo,
            )

        self.assertFalse(res["ok"])
        self.assertFalse(res["repo_untouched"])
        # Live source checkout stays completely unmodified thanks to detached review snapshot
        self.assertEqual((source_repo / "src" / "hflow" / "cli.py").read_text(encoding="utf-8"), "VALUE = 1\n")

    def test_fix_mode_no_changes_cleans_worktree_and_branch(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "fix-noop", init_git=True)
        head_before = _git(source_repo, "rev-parse", "HEAD").stdout.strip()

        def _noop_agy(cmd, kwargs):
            return subprocess.CompletedProcess(cmd, 0, stdout="No bugs found in herdr-flow.\n", stderr="")

        with self._intercept_agy(_noop_agy):
            res = retro.run_retro_agent(
                self.ledger, self.report, self.bundle, mode="fix", source_repo=source_repo,
            )

        self.assertTrue(res["ok"])
        self.assertFalse(res["changed"])
        self.assertTrue(res["verified"])
        self.assertFalse(res["applied"])
        self.assertIn("No source changes", res["summary"])
        self.assertEqual(_git(source_repo, "rev-parse", "HEAD").stdout.strip(), head_before)
        branches = _git(source_repo, "branch", "--list", "hf-retro-fix-*").stdout.strip()
        self.assertEqual(branches, "")
        self.assertFalse((Path(self.bundle["retro_dir"]) / "worktree").exists())

    def test_fix_mode_verify_fail_preserves_worktree_and_refuses_merge_or_install(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "fix-fail", check_exit_code=1, init_git=True)
        head_before = _git(source_repo, "rev-parse", "HEAD").stdout.strip()

        def _edit_agy(cmd, kwargs):
            wt = Path(kwargs["cwd"])
            (wt / "src" / "hflow" / "cli.py").write_text("VALUE = 2  # broken\n", encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="Applied patch\n", stderr="")

        with self._intercept_agy(_edit_agy):
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="fix",
                source_repo=source_repo,
                apply_fix=True,
            )

        self.assertFalse(res["ok"])
        self.assertTrue(res["changed"])
        self.assertFalse(res["verified"])
        self.assertFalse(res["applied"])
        self.assertTrue(Path(res["worktree"]).is_dir())
        self.assertTrue(Path(res["fix_result_path"]).is_file())
        self.assertIn("stub check args:", res["verify_output_tail"])
        # Main repo untouched and build.py never invoked
        self.assertEqual(_git(source_repo, "rev-parse", "HEAD").stdout.strip(), head_before)
        self.assertEqual((source_repo / "src" / "hflow" / "cli.py").read_text(encoding="utf-8"), "VALUE = 1\n")
        self.assertFalse((source_repo / ".build_invocations.json").exists())

    def test_fix_mode_verify_pass_without_apply_keeps_branch_and_cleans_worktree(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "fix-pass-no-apply", check_exit_code=0, init_git=True)
        head_before = _git(source_repo, "rev-parse", "HEAD").stdout.strip()

        def _edit_agy(cmd, kwargs):
            wt = Path(kwargs["cwd"])
            (wt / "src" / "hflow" / "cli.py").write_text("VALUE = 42\n", encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="Fixed root cause\n", stderr="")

        with self._intercept_agy(_edit_agy):
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="fix",
                source_repo=source_repo,
                apply_fix=False,
            )

        self.assertTrue(res["ok"])
        self.assertTrue(res["changed"])
        self.assertTrue(res["verified"])
        self.assertFalse(res["applied"])
        self.assertTrue(res["branch"].startswith("hf-retro-fix-"))
        self.assertNotEqual(res["commit_sha"], head_before)
        self.assertIn("cli.py", res["diff_stat"])
        self.assertIn("merge --ff-only", res["next_cmd"])
        self.assertIn("scripts/install.sh", res["next_cmd"])

        # Main stays untouched, temp worktree removed cleanly, verified branch remains in repo
        self.assertEqual(_git(source_repo, "rev-parse", "HEAD").stdout.strip(), head_before)
        self.assertEqual((source_repo / "src" / "hflow" / "cli.py").read_text(encoding="utf-8"), "VALUE = 1\n")
        self.assertFalse((Path(self.bundle["retro_dir"]) / "worktree").exists())
        branch_sha = _git(source_repo, "rev-parse", "--verify", res["branch"]).stdout.strip()
        self.assertEqual(branch_sha, res["commit_sha"])
        commit_msg = _git(source_repo, "log", "-1", "--pretty=%s", res["branch"]).stdout.strip()
        self.assertEqual(commit_msg, f"fix(retro): automated self-repair from {self.report['retro_id']}")
        self.assertFalse((source_repo / ".build_invocations.json").exists())

    def test_fix_mode_apply_refuses_dirty_source_repo(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "fix-dirty-main", check_exit_code=0, init_git=True)
        head_before = _git(source_repo, "rev-parse", "HEAD").stdout.strip()
        # Leave an uncommitted edit in main repo
        (source_repo / "README_UNTRACKED.txt").write_text("dirty\n", encoding="utf-8")

        def _edit_agy(cmd, kwargs):
            wt = Path(kwargs["cwd"])
            (wt / "src" / "hflow" / "cli.py").write_text("VALUE = 77\n", encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="Fixed\n", stderr="")

        with self._intercept_agy(_edit_agy):
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="fix",
                source_repo=source_repo,
                apply_fix=True,
            )

        self.assertFalse(res["ok"])
        self.assertTrue(res["changed"])
        self.assertTrue(res["verified"])
        self.assertFalse(res["applied"])
        self.assertEqual(res["error"], "source_repo has uncommitted changes")
        self.assertEqual(_git(source_repo, "rev-parse", "HEAD").stdout.strip(), head_before)
        self.assertFalse((source_repo / ".build_invocations.json").exists())
        # Verified branch is still preserved for manual inspection
        self.assertEqual(_git(source_repo, "rev-parse", "--verify", res["branch"]).stdout.strip(), res["commit_sha"])

    def test_fix_mode_verify_pass_with_apply_merges_installs_and_deletes_branch(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "fix-apply-ok", check_exit_code=0, build_exit_code=0, init_git=True)
        head_before = _git(source_repo, "rev-parse", "HEAD").stdout.strip()

        def _edit_agy(cmd, kwargs):
            wt = Path(kwargs["cwd"])
            (wt / "src" / "hflow" / "cli.py").write_text("VALUE = 100\n", encoding="utf-8")
            return subprocess.CompletedProcess(cmd, 0, stdout="Applied verified fix\n", stderr="")

        with self._intercept_agy(_edit_agy):
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="fix",
                source_repo=source_repo,
                apply_fix=True,
            )

        self.assertTrue(res["ok"], res)
        self.assertTrue(res["changed"])
        self.assertTrue(res["verified"])
        self.assertTrue(res["applied"])
        self.assertTrue(res["installed"])
        self.assertNotEqual(res["commit_sha"], head_before)
        self.assertIn("cli.py", res["diff_stat"])

        # Main branch advanced, file updated, temp worktree & temp branch cleaned up
        self.assertEqual(_git(source_repo, "rev-parse", "HEAD").stdout.strip(), res["commit_sha"])
        self.assertEqual((source_repo / "src" / "hflow" / "cli.py").read_text(encoding="utf-8"), "VALUE = 100\n")
        self.assertFalse((Path(self.bundle["retro_dir"]) / "worktree").exists())
        self.assertEqual(_git(source_repo, "branch", "--list", "hf-retro-fix-*").stdout.strip(), "")

        # build.py was invoked with --install --verify
        marker = source_repo / ".build_invocations.json"
        self.assertTrue(marker.is_file())
        invocations = json.loads(marker.read_text(encoding="utf-8"))
        self.assertEqual(invocations, [["--install", "--verify"]])

    def test_fix_mode_apply_falls_back_to_no_ff_merge_when_main_advances(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "fix-noff", check_exit_code=0, build_exit_code=0, init_git=True)

        def _edit_and_advance_main(cmd, kwargs):
            wt = Path(kwargs["cwd"])
            (wt / "src" / "hflow" / "cli.py").write_text("VALUE = 200\n", encoding="utf-8")
            # Simulate an unrelated commit landing on main concurrently
            (source_repo / "CHANGELOG_NOTE.txt").write_text("concurrent commit\n", encoding="utf-8")
            _git(source_repo, "add", "CHANGELOG_NOTE.txt")
            _git(source_repo, "commit", "-m", "concurrent main commit")
            return subprocess.CompletedProcess(cmd, 0, stdout="Fixed in worktree\n", stderr="")

        with self._intercept_agy(_edit_and_advance_main):
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="fix",
                source_repo=source_repo,
                apply_fix=True,
            )

        self.assertTrue(res["ok"], res)
        self.assertTrue(res["applied"])
        self.assertTrue(res["installed"])
        self.assertEqual((source_repo / "src" / "hflow" / "cli.py").read_text(encoding="utf-8"), "VALUE = 200\n")
        self.assertTrue((source_repo / "CHANGELOG_NOTE.txt").is_file())
        self.assertEqual(_git(source_repo, "branch", "--list", "hf-retro-fix-*").stdout.strip(), "")

    def test_fix_mode_missing_source_repo_returns_error(self) -> None:
        with patch.object(retro, "resolve_hflow_source_repo", return_value=None):
            res = retro.run_retro_agent(
                self.ledger, self.report, self.bundle, mode="fix", source_repo=None, dry_run=False,
            )
        self.assertFalse(res["ok"])
        self.assertIn("source repository", res["error"])


if __name__ == "__main__":
    unittest.main()
