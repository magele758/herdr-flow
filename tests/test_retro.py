"""Unit tests for hflow.retro analytics, rendering, persistence, and AGY review/self-repair."""

from __future__ import annotations

from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from hflow import evolve_loop, retro, selftest, v1_driver
from hflow.contracts import AuditVerdict, ExecutionSpec, RunnerHealth, RunnerProfile, VerifyResult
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
        # Sorted descending by (distinct_run_count, count)
        sort_keys = [(cl["distinct_run_count"], cl["count"]) for cl in clusters]
        self.assertEqual(sort_keys, sorted(sort_keys, reverse=True))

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

        # idle_send_rejected spans 2 distinct runs (run-c1, run-c2) so it ranks ahead of cli_flag_error (1 run, x3)
        self.assertEqual(clusters[0]["category"], "idle_send_rejected")
        self.assertEqual(by_cat["cli_flag_error"]["count"], 3)
        self.assertEqual(by_cat["cli_flag_error"]["distinct_run_count"], 1)
        # Idle-send cluster merged across two runs & runners, discovered archived logs
        idle_cl = by_cat["idle_send_rejected"]
        self.assertEqual(idle_cl["count"], 2)
        self.assertEqual(idle_cl["distinct_run_count"], 2)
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

    def test_single_run_scopes_telemetry_degraded_runners_and_live_terminals(self) -> None:
        self._create_run(
            "run-single",
            formation="decompose",
            status="completed",
            created_at=_iso_ago(minutes=15),
            updated_at=_iso_ago(minutes=14),
        )
        self.ledger.register_attempt(
            "run-single",
            "t-s1",
            "att-single-1",
            runner="grok",
            terminal_id="t-match",
            status="completed",
        )
        self.ledger.update_attempt("att-single-1", status="completed")
        self.ledger.record_runner_telemetry(
            runner_id="grok",
            model_id="grok-4.7",
            ok=True,
            formation="decompose",
            duration_secs=42.5,
            run_id="run-single",
        )

        # Unrelated run + 10 window-wide telemetry rows must not inflate run-single attempts or duration
        self._create_run("run-other", formation="solo", status="completed")
        for idx in range(10):
            self.ledger.record_runner_telemetry(
                runner_id="grok",
                model_id="grok-other",
                ok=True,
                formation="solo",
                duration_secs=99.0,
                run_id="run-other" if idx < 7 else None,
            )

        # Degraded participating runner vs unrelated blocked runner
        self.ledger.upsert_runner_health(
            RunnerHealth(runner_id="grok", host_id="local", status="degraded", failure_domain="rate_limit", reason="temporary 429"),
        )
        self.ledger.upsert_runner_health(
            RunnerHealth(runner_id="omp", host_id="local", status="blocked", failure_domain="auth", reason="401 expired"),
        )

        fake_hc_payload = json.dumps({
            "terminals": [
                {"id": "t-match", "name": "hf-run-single-w1", "status": "running"},
                {"id": "t-other", "name": "hf-other-run-w1", "status": "running"},
                {"id": "t-user", "name": "user-shell", "status": "running"},
            ]
        })
        fake_proc = subprocess.CompletedProcess(["hc", "ls", "--json"], 0, stdout=fake_hc_payload, stderr="")
        with patch.object(retro.subprocess, "run", return_value=fake_proc):
            report = retro.collect_retro_report(self.ledger, run_id="run-single", include_live=True)

        by_runner = {row["runner"]: row for row in report["by_runner"]}
        self.assertEqual(set(by_runner.keys()), {"grok"})
        grok_row = by_runner["grok"]
        self.assertEqual(grok_row["attempts"], 1)
        self.assertEqual(grok_row["ok"], 1)
        self.assertEqual(grok_row["failed"], 0)
        self.assertAlmostEqual(grok_row["p50_duration_secs"], 42.5, places=1)
        models = grok_row.get("models") or []
        self.assertEqual([m["model_id"] for m in models], ["grok-4.7"])
        self.assertEqual(models[0]["attempts"], 1)

        deg_ids = {d["runner_id"] for d in report["hygiene"]["degraded_runners"]}
        self.assertIn("grok", deg_ids)
        self.assertNotIn("omp", deg_ids)

        live = report["hygiene"]["live_hf_terminals"]
        self.assertIsNotNone(live)
        live_names = [t["name"] for t in live]
        self.assertIn("hf-run-single-w1", live_names)
        self.assertNotIn("hf-other-run-w1", live_names)

    def test_unfiltered_window_separates_telemetry_without_inflating_attempts(self) -> None:
        self._create_run(
            "run-win-1",
            formation="solo",
            status="completed",
            created_at=_iso_ago(minutes=10),
            updated_at=_iso_ago(minutes=9),
        )
        self.ledger.register_attempt("run-win-1", "t-w1", "att-win-1", runner="grok", status="completed")
        self.ledger.update_attempt("att-win-1", status="completed")
        for idx in range(5):
            self.ledger.record_runner_telemetry(
                runner_id="grok",
                ok=(idx < 4),
                formation="solo",
                duration_secs=25.0,
            )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        by_runner = {row["runner"]: row for row in report["by_runner"]}
        grok_row = by_runner["grok"]
        self.assertEqual(grok_row["attempts"], 1)
        self.assertEqual(grok_row["ok"], 1)
        self.assertEqual(grok_row["failed"], 0)
        self.assertIn("window_telemetry", grok_row)
        wt = grok_row["window_telemetry"]
        self.assertIsInstance(wt, dict)
        self.assertEqual(wt.get("ok"), 4)
        self.assertEqual(wt.get("failed"), 1)

    def test_tui_chrome_info_content_gate_and_wrapped_error_stripping(self) -> None:
        # Pure TUI chrome with < 12 alphanumeric chars remaining must be dropped
        self._create_run("run-tui-empty", formation="solo", status="failed")
        self.ledger.register_attempt("run-tui-empty", "t1", "att-tui-empty", runner="claude", status="failed")
        self.ledger.update_attempt(
            "att-tui-empty",
            status="failed",
            error="\x1b[36m⠋⠙⠹\x1b[0m \x1b[1m❯\x1b[0m  ok\n\x1b[2mpress esc to stop\x1b[0m\n",
        )
        empty_report = retro.collect_retro_report(self.ledger, run_id="run-tui-empty", include_live=False)
        self.assertEqual(empty_report["failure_clusters"], [])

        # Real error wrapped in ANSI + Braille + prompt glyph + footer must be stripped and classified
        self._create_run("run-tui-wrapped", formation="solo", status="failed")
        self.ledger.register_attempt("run-tui-wrapped", "t2", "att-tui-wrapped", runner="agy", status="failed")
        self.ledger.update_attempt(
            "att-tui-wrapped",
            status="failed",
            error="\x1b[31m⠋⠙\x1b[0m \x1b[1m❯\x1b[0m error: unknown option '--bad-flag'\n\x1b[2mpress esc to stop\x1b[0m\n",
        )
        wrapped_report = retro.collect_retro_report(self.ledger, run_id="run-tui-wrapped", include_live=False)
        clusters = wrapped_report["failure_clusters"]
        self.assertEqual(len(clusters), 1)
        self.assertEqual(clusters[0]["category"], "cli_flag_error")
        self.assertEqual(clusters[0]["domain"], "orchestrator_defect")
        excerpt = clusters[0]["sample_excerpt"]
        self.assertIn("--bad-flag", excerpt)
        for chrome_token in ("\x1b[", "⠋", "⠙", "❯", "press esc to stop"):
            self.assertNotIn(chrome_token, excerpt.lower())

    def test_mojibake_remote_worktree_and_usage_limit_classification(self) -> None:
        # Varying mojibake (\ufffd) sequences with 'Prepare remote worktree:' dedupe into 1 host_remote_infra cluster
        self._create_run("run-moji-1", formation="decompose", status="failed")
        self.ledger.register_attempt("run-moji-1", "t1", "att-moji-1", runner="grok", status="failed")
        self.ledger.update_attempt(
            "att-moji-1",
            status="failed",
            error="Prepare remote worktree: \ufffd\ufffd\ufffd ssh transport reset by peer",
        )
        self._create_run("run-moji-2", formation="decompose", status="failed")
        self.ledger.register_attempt("run-moji-2", "t2", "att-moji-2", runner="grok", status="failed")
        self.ledger.update_attempt(
            "att-moji-2",
            status="failed",
            error="Prepare remote worktree: \ufffd\ufffd\ufffd\ufffd\ufffd ssh transport reset by peer",
        )

        # Usage limit variants classify as auth_or_quota / external_quota_auth
        self._create_run("run-quota-1", formation="solo", status="failed")
        self.ledger.register_attempt("run-quota-1", "t3", "att-quota-1", runner="cursor-mid", status="failed")
        self.ledger.update_attempt(
            "att-quota-1",
            status="failed",
            error="You have hit your usage limit for this billing cycle; retry later",
        )
        self._create_run("run-quota-2", formation="solo", status="failed")
        self.ledger.register_attempt("run-quota-2", "t4", "att-quota-2", runner="codex", status="failed")
        self.ledger.update_attempt(
            "att-quota-2",
            status="failed",
            error="Account usage limit reached while invoking model endpoint",
        )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        clusters = report["failure_clusters"]
        remote_clusters = [cl for cl in clusters if cl["category"] == "host_remote_infra"]
        self.assertEqual(len(remote_clusters), 1)
        self.assertEqual(remote_clusters[0]["domain"], "host_remote_infra")
        self.assertEqual(remote_clusters[0]["count"], 2)
        self.assertEqual(remote_clusters[0]["distinct_run_count"], 2)

        quota_clusters = [cl for cl in clusters if cl["category"] == "auth_or_quota"]
        self.assertGreaterEqual(len(quota_clusters), 1)
        self.assertEqual(sum(cl["count"] for cl in quota_clusters), 2)
        for cl in quota_clusters:
            self.assertEqual(cl["domain"], "external_quota_auth")
        self.assertEqual(len(clusters), len(remote_clusters) + len(quota_clusters))

    def test_category_free_fingerprint_dedupes_attempt_and_verify_result(self) -> None:
        shared_err = "AssertionError: expected widget_count 3 but got 2 in test_inventory_sync"
        self._create_run("run-dedup-1", formation="solo", status="failed")
        self.ledger.register_attempt("run-dedup-1", "t1", "att-dedup-1", runner="grok", status="failed")
        self.ledger.update_attempt("att-dedup-1", status="failed", error=shared_err)
        self.ledger.save_verify_result(
            "run-dedup-1",
            "t1",
            "att-dedup-1",
            VerifyResult(
                check_id="unit",
                command="pytest",
                subject_sha="abc1234",
                status="fail",
                exit_code=1,
                output_tail=shared_err,
            ),
        )

        report = retro.collect_retro_report(self.ledger, run_id="run-dedup-1", include_live=False)
        clusters = report["failure_clusters"]
        self.assertEqual(len(clusters), 1)
        self.assertEqual(clusters[0]["category"], "verify_failed")
        self.assertEqual(clusters[0]["domain"], "task_process_defect")

    def test_failure_domains_cover_all_four_domains(self) -> None:
        self._create_run("run-dom-1", formation="decompose", status="failed")
        self.ledger.register_attempt("run-dom-1", "t1", "att-dom-auth", runner="codex", status="failed")
        self.ledger.update_attempt("att-dom-auth", status="failed", error="Authentication failed: 401 session expired")

        self.ledger.register_attempt("run-dom-1", "t2", "att-dom-remote", runner="grok", status="failed")
        self.ledger.update_attempt("att-dom-remote", status="failed", error="Prepare remote worktree: ssh connection refused")

        self.ledger.register_attempt("run-dom-1", "t3", "att-dom-cli", runner="agy", status="failed")
        self.ledger.update_attempt("att-dom-cli", status="failed", error="error: unknown option '--broken-flag'")

        self.ledger.register_attempt("run-dom-1", "t4", "att-dom-verify", runner="claude", status="completed")
        self.ledger.save_verify_result(
            "run-dom-1",
            "t4",
            "att-dom-verify",
            VerifyResult(
                check_id="unit",
                command="pytest",
                subject_sha="fedcba9",
                status="fail",
                exit_code=1,
                output_tail="AssertionError: parser returned None on valid schema payload",
            ),
        )

        report = retro.collect_retro_report(self.ledger, run_id="run-dom-1", include_live=False)
        by_cat = {cl["category"]: cl["domain"] for cl in report["failure_clusters"]}
        self.assertEqual(by_cat.get("auth_or_quota"), "external_quota_auth")
        self.assertEqual(by_cat.get("host_remote_infra"), "host_remote_infra")
        self.assertEqual(by_cat.get("cli_flag_error"), "orchestrator_defect")
        self.assertEqual(by_cat.get("verify_failed"), "task_process_defect")
        self.assertEqual(
            {cl["domain"] for cl in report["failure_clusters"]},
            {"external_quota_auth", "host_remote_infra", "orchestrator_defect", "task_process_defect"},
        )

    def test_excluded_cancellations_omitted_from_runner_metrics_and_clusters(self) -> None:
        self._create_run("run-cancel-excl", formation="decompose", status="completed")
        self.ledger.register_attempt("run-cancel-excl", "t1", "att-real-ok", runner="grok", status="completed")
        self.ledger.update_attempt("att-real-ok", status="completed")

        self.ledger.register_attempt("run-cancel-excl", "t2", "att-op-stop", runner="grok", status="cancelled")
        self.ledger.update_attempt("att-op-stop", status="cancelled", error="stopped_by_operator")

        self.ledger.register_attempt("run-cancel-excl", "t3", "att-spec-lost-grok", runner="grok", status="cancelled")
        self.ledger.update_attempt("att-spec-lost-grok", status="cancelled", error="speculative_repair_lost")

        self.ledger.register_attempt("run-cancel-excl", "t4", "att-spec-lost-agy", runner="agy", status="cancelled")
        self.ledger.update_attempt("att-spec-lost-agy", status="cancelled", error="speculative_repair_lost")

        report = retro.collect_retro_report(self.ledger, run_id="run-cancel-excl", include_live=False)
        by_runner = {row["runner"]: row for row in report["by_runner"]}
        self.assertEqual(by_runner["grok"]["attempts"], 1)
        self.assertEqual(by_runner["grok"]["ok"], 1)
        self.assertEqual(by_runner["grok"]["failed"], 0)
        self.assertEqual(by_runner["grok"]["top_errors"], [])
        self.assertEqual(by_runner.get("agy", {}).get("attempts", 0), 0)
        self.assertEqual(by_runner.get("agy", {}).get("failed", 0), 0)
        self.assertEqual(report["failure_clusters"], [])

    def test_background_incidents_separated_into_hygiene_not_failure_clusters(self) -> None:
        self._create_run("run-fg-1", formation="solo", status="failed")
        selftest.record_incident(
            self.ledger,
            text="error: unknown option '--fg-run-flag'",
            runner_id="agy",
            run_id="run-fg-1",
            formation="solo",
        )
        selftest.record_incident(
            self.ledger,
            text="error: unknown option '--bg-probe-only'",
            runner_id="codex",
            run_id="",
            formation="",
        )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        bg = report["hygiene"]["background_incidents"]
        self.assertTrue(any("--bg-probe-only" in str(item.get("excerpt_redacted") or "") for item in bg))
        self.assertTrue(all(str(item.get("run_id") or "") == "" for item in bg))

        clusters = report["failure_clusters"]
        self.assertTrue(any("--fg-run-flag" in str(cl.get("sample_excerpt") or "") for cl in clusters))
        self.assertFalse(any("--bg-probe-only" in str(cl.get("sample_excerpt") or "") for cl in clusters))

    def test_failure_clusters_rank_by_distinct_run_count_then_count(self) -> None:
        for idx in range(1, 5):
            self._create_run(f"run-rank-{idx}", formation="solo", status="failed")

        # 3 distinct runs, count=3
        for idx in range(1, 4):
            att_id = f"att-wide-{idx}"
            self.ledger.register_attempt(f"run-rank-{idx}", f"t-{idx}", att_id, runner="grok", status="failed")
            self.ledger.update_attempt(att_id, status="failed", error="hc send --if idle rejected for worker terminal")

        # 1 distinct run, count=10
        for idx in range(10):
            att_id = f"att-noisy-{idx}"
            self.ledger.register_attempt("run-rank-4", f"tn-{idx}", att_id, runner="agy", status="failed")
            self.ledger.update_attempt(att_id, status="failed", error="error: unknown option '--noisy-single-run-flag'")

        # 1 distinct run, count=2
        for idx in range(2):
            att_id = f"att-small-{idx}"
            self.ledger.register_attempt("run-rank-4", f"ts-{idx}", att_id, runner="codex", status="failed")
            self.ledger.update_attempt(att_id, status="failed", error="Authentication failed: 401 session expired")

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        clusters = report["failure_clusters"]
        self.assertEqual(len(clusters), 3)
        self.assertEqual(
            [(cl["category"], cl["distinct_run_count"], cl["count"]) for cl in clusters],
            [
                ("idle_send_rejected", 3, 3),
                ("cli_flag_error", 1, 10),
                ("auth_or_quota", 1, 2),
            ],
        )

    def test_runs_with_clusters_uses_full_run_id_set_beyond_sample_cap(self) -> None:
        # Seed 12 failed runs (> _MAX_SAMPLES_PER_CLUSTER=10) sharing one structured attempt error
        for idx in range(1, 13):
            rid = f"run-cap-{idx:02d}"
            self._create_run(
                rid,
                formation="solo",
                status="failed",
                created_at=_iso_ago(minutes=30 - idx),
                updated_at=_iso_ago(minutes=29 - idx),
            )
            att_id = f"att-cap-{idx:02d}"
            self.ledger.register_attempt(rid, "t1", att_id, runner="grok", status="failed")
            self.ledger.update_attempt(att_id, status="failed", error="hc send --if idle rejected for worker pane")

        # Attach a distinct log-only error to runs at both ends so whichever exceeds the 10-sample cap is tested
        for rid in ("run-cap-01", "run-cap-12"):
            log_dir = self.ledger.run_dir(rid) / "logs"
            log_dir.mkdir(parents=True, exist_ok=True)
            (log_dir / "worker.log").write_text(
                "OSError: [Errno 30] Read-only file system: '/tmp/log-only-fallback-sentinel'\n",
                encoding="utf-8",
            )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        clusters = report["failure_clusters"]
        self.assertEqual(len(clusters), 1)
        self.assertEqual(clusters[0]["category"], "idle_send_rejected")
        self.assertEqual(clusters[0]["distinct_run_count"], 12)
        self.assertEqual(clusters[0]["count"], 12)
        self.assertEqual(len(clusters[0]["sample_run_ids"]), 10)

    def test_short_error_label_skips_bare_traceback_and_single_char_noise(self) -> None:
        self.assertEqual(retro._short_error_label("Traceback (most recent call last):"), "")
        self.assertEqual(retro._short_error_label("E"), "")
        self.assertEqual(retro._short_error_label("E\n"), "")

        tb_text = (
            "Traceback (most recent call last):\n"
            '  File "app.py", line 42, in run\n'
            "    raise ValueError('bad payload schema')\n"
            "ValueError: bad payload schema\n"
        )
        tb_label = retro._short_error_label(tb_text)
        self.assertIn("ValueError: bad payload schema", tb_label)
        self.assertNotIn("Traceback (most recent call last):", tb_label)

        noisy_label = retro._short_error_label("E\nRuntimeError: worker exited unexpectedly")
        self.assertIn("RuntimeError: worker exited unexpectedly", noisy_label)
        self.assertNotEqual(noisy_label, "E")

    def test_overview_terminal_denominator_excludes_cancelled_and_non_terminal(self) -> None:
        self._create_run("run-ov-ok-1", formation="decompose", status="completed")
        self._create_run("run-ov-ok-2", formation="solo", status="awaiting_closeout")
        self._create_run("run-ov-fail-1", formation="solo", status="failed")
        self._create_run("run-ov-cancel-1", formation="decompose", status="cancelled")
        self._create_run("run-ov-cancel-2", formation="pair", status="cancelled")
        self._create_run(
            "run-ov-run-1",
            formation="pair",
            status="running",
            created_at=_iso_ago(minutes=5),
            updated_at=_iso_ago(minutes=2),
        )
        self._create_run("run-ov-plan-1", formation="decompose", status="planned")
        self._create_run("run-ov-pre-1", formation="race", status="preflight")

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        ov = report["overview"]
        self.assertEqual(ov["total_runs"], 8)
        self.assertEqual(ov["success_count"], 2)
        self.assertEqual(ov["failed_count"], 1)
        self.assertEqual(ov["cancelled_count"], 2)
        self.assertEqual(ov["terminal_runs"], 3)
        self.assertAlmostEqual(ov["terminal_success_rate"], round(2 / 3, 4), places=4)
        self.assertAlmostEqual(ov["success_rate"], round(2 / 8, 4), places=4)

    def test_overview_distinguishes_audit_defects_found_from_crashed(self) -> None:
        # Completed defect-finding audits (both legacy execution_ok/verdict schema and real formations.py schema)
        self._create_run(
            "run-aud-legacy",
            formation="audit",
            status="failed",
            summary={"execution_ok": True, "verdict": "fail"},
        )
        self._create_run(
            "run-aud-formations",
            formation="audit",
            status="failed",
            summary={
                "ok": False,
                "passed": False,
                "audit": {
                    "decision": "fail",
                    "passed": False,
                    "defects": ["Missing boundary validation in parser"],
                },
            },
        )
        # Crashed / inconclusive audits
        self._create_run(
            "run-aud-crash-reason",
            formation="audit",
            status="failed",
            summary={"reason": "boom"},
        )
        self._create_run(
            "run-aud-crash-inconclusive",
            formation="audit",
            status="failed",
            summary={
                "ok": False,
                "passed": False,
                "audit": {
                    "decision": "inconclusive",
                    "passed": False,
                    "defects": [],
                },
            },
        )
        # Clean passing audit
        self._create_run(
            "run-aud-pass",
            formation="audit",
            status="completed",
            summary={
                "ok": True,
                "passed": True,
                "audit": {"decision": "pass", "passed": True, "defects": []},
            },
        )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        ov = report["overview"]
        self.assertEqual(ov["total_runs"], 5)
        self.assertEqual(ov["audit_defects_found_count"], 2)
        self.assertEqual(ov["audit_crashed_count"], 2)
        self.assertEqual(ov["success_count"], 3)
        self.assertEqual(ov["failed_count"], 2)
        self.assertEqual(ov["terminal_runs"], 5)
        self.assertAlmostEqual(ov["terminal_success_rate"], 0.6, places=4)

    def test_degraded_runner_id_redacts_private_gateway(self) -> None:
        dirty_gw = "corpgw" + "/anthropic/claude-opus-5"
        dirty_runner_id = "omp:" + dirty_gw
        self.ledger.upsert_runner_health(
            RunnerHealth(
                runner_id=dirty_runner_id,
                host_id="local",
                status="degraded",
                failure_domain="auth",
                reason="401 invalid token",
            ),
        )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        degraded = report["hygiene"]["degraded_runners"]
        runner_ids = [d["runner_id"] for d in degraded]
        self.assertIn("omp:<GATEWAY>/anthropic/claude-opus-5", runner_ids)
        self.assertNotIn(dirty_runner_id, runner_ids)

        md = retro.render_retro_markdown(report)
        self.assertIn("omp:<GATEWAY>/anthropic/claude-opus-5", md)
        self.assertNotIn(dirty_gw, md)

    def test_sample_log_paths_preserve_raw_in_json_and_use_tilde_in_md_and_prompt(self) -> None:
        fake_home = (self.root / "fake-home-dir").resolve()
        runs_root = fake_home / ".herdr" / "hflow" / "runs"
        runs_root.mkdir(parents=True, exist_ok=True)
        home_ledger = Ledger(db_path=self.home_dir / "home-log-ledger.db", runs_root=runs_root)

        spec = ExecutionSpec(
            task_id="task-home-log",
            project="sample",
            repo_path=str(self.root / "sample-repo"),
            title="Home log run",
            description="Synthetic run with home-scoped worker log",
            formation="solo",
        )
        home_ledger.create_run(spec, run_id="run-home-log", resolved_mode="solo")
        home_ledger.update_run_status("run-home-log", "failed")
        home_ledger.register_attempt("run-home-log", "t1", "att-home-log", runner="agy", status="failed")
        home_ledger.update_attempt("att-home-log", status="failed", error="error: unknown option '--home-test-flag'")

        log_dir = home_ledger.run_dir("run-home-log") / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / "worker-secret.log"
        log_file.write_text("worker log content\n", encoding="utf-8")

        source_repo = _make_fake_source_repo(self.root / "src-outside-home", init_git=False)
        expected_tilde = "~/" + log_file.relative_to(fake_home).as_posix()

        with patch.dict(os.environ, {"HOME": str(fake_home)}, clear=False):
            report = retro.collect_retro_report(home_ledger, run_id="run-home-log", include_live=False)
            bundle = retro.save_retro_bundle(home_ledger, report)
            with patch.object(retro.subprocess, "run"):
                agent_res = retro.run_retro_agent(
                    home_ledger,
                    report,
                    bundle,
                    mode="review",
                    runner="agy",
                    source_repo=source_repo,
                    dry_run=True,
                )

        # Raw absolute path preserved in report & report.json
        self.assertEqual(report["failure_clusters"][0]["sample_log_paths"], [str(log_file)])
        saved_json = json.loads(Path(bundle["report_json"]).read_text(encoding="utf-8"))
        self.assertEqual(saved_json["failure_clusters"][0]["sample_log_paths"], [str(log_file)])

        # Rendered report.md and prompt.md replace $HOME prefix with ~
        md_text = Path(bundle["report_md"]).read_text(encoding="utf-8")
        self.assertNotIn(str(fake_home), md_text)
        self.assertIn(expected_tilde, md_text)
        self.assertIn("worker-secret.log", md_text)

        prompt_text = Path(agent_res["prompt_file"]).read_text(encoding="utf-8")
        self.assertNotIn(str(fake_home), prompt_text)
        self.assertIn(expected_tilde, prompt_text)
        self.assertIn("worker-secret.log", prompt_text)

    def test_short_heuristic_errors_negative_usage_warnings_and_chrome_first_worker_log(self) -> None:
        # Short explicit heuristic errors must classify properly (not dropped by <12 alnum gate)
        for msg, expected_cat, expected_domain in (
            ("usage limit", "auth_or_quota", "external_quota_auth"),
            ("HTTP 429", "auth_or_quota", "external_quota_auth"),
            ("timed out", "timeout_or_stall", "orchestrator_defect"),
        ):
            cat, fp, excerpt, hint = retro._classify_failure(msg)
            self.assertEqual(cat, expected_cat, f"Unexpected category for {msg!r}: {cat!r}")
            self.assertEqual(retro._classify_domain(cat), expected_domain)
            self.assertTrue(fp)
            self.assertTrue(excerpt)
            self.assertTrue(hint)

        # Short unmatched noise must return empty tuple even when hint_category is supplied
        for noise in ("❯ ok", "❯ \n⠋ press esc to stop"):
            self.assertEqual(
                retro._classify_failure(noise, hint_category="cli_flag_error"),
                ("", "", "", ""),
            )

        # Negative usage-limit warnings must NOT classify as auth_or_quota
        for benign in ("usage limit: only 20% left", "usage limit remaining"):
            cat, _, _, _ = retro._classify_failure(benign)
            self.assertNotEqual(cat, "auth_or_quota")
            self.assertNotEqual(retro._classify_domain(cat), "external_quota_auth")

        # Failed run with 2 worker logs: logs[0] pure TUI chrome, logs[1] real error -> clusters logs[1]
        self._create_run("run-log-skip-chrome", formation="decompose", status="failed")
        log_dir = self.ledger.run_dir("run-log-skip-chrome") / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        log_chrome = log_dir / "01-chrome.log"
        log_real = log_dir / "02-real-error.log"
        log_chrome.write_text(
            "\x1b[36m⠋⠙⠹\x1b[0m \x1b[1m❯\x1b[0m ok\n\x1b[2mpress esc to stop\x1b[0m\n",
            encoding="utf-8",
        )
        log_real.write_text(
            "error: unknown option '--log-fallback-flag'\n",
            encoding="utf-8",
        )

        report = retro.collect_retro_report(self.ledger, run_id="run-log-skip-chrome", include_live=False)
        clusters = report["failure_clusters"]
        self.assertEqual(len(clusters), 1)
        self.assertEqual(clusters[0]["category"], "cli_flag_error")
        self.assertIn("--log-fallback-flag", clusters[0]["sample_excerpt"])
        self.assertIn(str(log_real), clusters[0]["sample_log_paths"])

    def test_excluded_cancellations_negative_cases_preserve_real_failures(self) -> None:
        self._create_run("run-cancel-neg", formation="decompose", status="failed")
        # Non-excluded cancelled attempt must be kept
        self.ledger.register_attempt("run-cancel-neg", "t1", "att-cancel-timeout", runner="grok", status="cancelled")
        self.ledger.update_attempt(
            "att-cancel-timeout",
            status="cancelled",
            error="timed out waiting for worker",
        )
        # Genuine failed attempt mentioning 'speculative_repair_lost' in a traceback must NOT be excluded
        self.ledger.register_attempt("run-cancel-neg", "t2", "att-fail-mention", runner="claude", status="failed")
        self.ledger.update_attempt(
            "att-fail-mention",
            status="failed",
            error=(
                "Traceback (most recent call last):\n"
                '  File "tests/sample.py", line 18, in test_case\n'
                "AssertionError: speculative_repair_lost check failed unexpectedly\n"
            ),
        )

        report = retro.collect_retro_report(self.ledger, run_id="run-cancel-neg", include_live=False)
        by_runner = {row["runner"]: row for row in report["by_runner"]}
        self.assertEqual(by_runner["grok"]["attempts"], 1)
        self.assertEqual(by_runner["grok"]["failed"], 1)
        self.assertEqual(by_runner["claude"]["attempts"], 1)
        self.assertEqual(by_runner["claude"]["failed"], 1)

        clusters = report["failure_clusters"]
        self.assertEqual(len(clusters), 2)
        self.assertTrue(
            any(
                cl["category"] == "timeout_or_stall"
                and "grok" in cl["affected_runners"]
                and "timed out waiting for worker" in cl["sample_excerpt"]
                for cl in clusters
            ),
            f"Expected non-excluded cancelled attempt cluster, got: {clusters}",
        )
        self.assertTrue(
            any(
                "claude" in cl["affected_runners"]
                and "speculative_repair_lost" in cl["sample_excerpt"]
                for cl in clusters
            ),
            f"Expected failed attempt mentioning speculative_repair_lost to remain, got: {clusters}",
        )

    def test_audit_quota_failover_recovered_defect_run_counts_as_defects_found(self) -> None:
        self._create_run(
            "run-aud-failover",
            formation="audit",
            status="failed",
            summary={
                "audit": {
                    "decision": "fail",
                    "passed": False,
                    "attempt_id": "att-aud-2",
                    "defects": ["bug"],
                },
            },
        )
        self.ledger.register_attempt("run-aud-failover", "audit", "att-aud-1", runner="codex", status="failed")
        self.ledger.update_attempt(
            "att-aud-1",
            status="failed",
            error="quota_exhausted: 429 too many requests",
        )
        self.ledger.register_attempt("run-aud-failover", "audit", "att-aud-2", runner="claude", status="completed")
        self.ledger.update_attempt("att-aud-2", status="completed")

        report = retro.collect_retro_report(self.ledger, run_id="run-aud-failover", include_live=False)
        ov = report["overview"]
        self.assertEqual(ov["total_runs"], 1)
        self.assertEqual(ov["audit_defects_found_count"], 1)
        self.assertEqual(ov["success_count"], 1)
        self.assertEqual(ov["audit_crashed_count"], 0)
        self.assertEqual(ov["failed_count"], 0)
        self.assertEqual(ov["terminal_runs"], 1)
        self.assertAlmostEqual(ov["terminal_success_rate"], 1.0, places=4)

    def test_single_run_degraded_runners_scoping_edge_cases_and_sandbox_domain(self) -> None:
        # 1. Cross-CLI isolation: claude with model_id='claude-sonnet-4-6' must NOT pull in cursor-agent:claude-sonnet-4-6
        self._create_run("run-scope-cli", formation="solo", status="completed")
        self.ledger.register_attempt("run-scope-cli", "t1", "att-sc-claude", runner="claude", status="completed")
        self.ledger.update_attempt("att-sc-claude", status="completed")
        self.ledger.record_runner_telemetry(
            runner_id="claude",
            model_id="claude-sonnet-4-6",
            ok=True,
            formation="solo",
            duration_secs=20.0,
            run_id="run-scope-cli",
        )
        self.ledger.upsert_runner_health(
            RunnerHealth(
                runner_id="cursor-agent:claude-sonnet-4-6",
                host_id="local",
                status="degraded",
                failure_domain="rate_limit",
                reason="429 on cursor-agent",
            ),
        )
        self.ledger.upsert_runner_health(
            RunnerHealth(
                runner_id="claude:claude-sonnet-4-6",
                host_id="local",
                status="degraded",
                failure_domain="rate_limit",
                reason="429 on claude",
            ),
        )

        report_cli = retro.collect_retro_report(self.ledger, run_id="run-scope-cli", include_live=False)
        deg_ids_cli = {d["runner_id"] for d in report_cli["hygiene"]["degraded_runners"]}
        self.assertIn("claude:claude-sonnet-4-6", deg_ids_cli)
        self.assertNotIn("cursor-agent:claude-sonnet-4-6", deg_ids_cli)

        # 2. Bare slot startup failure (attempts.runner='omp', no telemetry model_id) includes redacted omp:<gw>/...
        self._create_run("run-scope-bare", formation="solo", status="failed")
        self.ledger.register_attempt("run-scope-bare", "t1", "att-sc-omp", runner="omp", status="failed")
        self.ledger.update_attempt("att-sc-omp", status="failed", error="session creation failed")

        dirty_gw = "corpgw" + "/anthropic/claude-opus-5"
        dirty_rid = "omp:" + dirty_gw
        self.ledger.upsert_runner_health(
            RunnerHealth(
                runner_id=dirty_rid,
                host_id="local",
                status="blocked",
                failure_domain="auth",
                reason="401 invalid token",
            ),
        )
        self.ledger.upsert_runner_health(
            RunnerHealth(
                runner_id="codex:gpt-5.4",
                host_id="local",
                status="degraded",
                failure_domain="rate_limit",
                reason="429 unrelated",
            ),
        )

        report_bare = retro.collect_retro_report(self.ledger, run_id="run-scope-bare", include_live=False)
        deg_ids_bare = {d["runner_id"] for d in report_bare["hygiene"]["degraded_runners"]}
        self.assertIn("omp:<GATEWAY>/anthropic/claude-opus-5", deg_ids_bare)
        self.assertNotIn(dirty_rid, deg_ids_bare)
        self.assertNotIn("codex:gpt-5.4", deg_ids_bare)
        self.assertNotIn(dirty_gw, json.dumps(report_bare))

        # 3. sandbox_isolation maps to orchestrator_defect
        self.assertEqual(retro._classify_domain("sandbox_isolation"), "orchestrator_defect")
        sb_cat, _, _, _ = retro._classify_failure(
            "sandbox isolation check failed during worker startup",
            hint_category="sandbox_isolation",
            source="incident",
        )
        self.assertEqual(sb_cat, "sandbox_isolation")
        self.assertEqual(retro._classify_domain(sb_cat), "orchestrator_defect")

    def test_redaction_negative_cases_public_provider_and_home_prefix(self) -> None:
        # Public-provider degraded runner_id is preserved without <GATEWAY> redaction
        public_rid = "omp:openrouter/deepseek/deepseek-v4"
        self.ledger.upsert_runner_health(
            RunnerHealth(
                runner_id=public_rid,
                host_id="local",
                status="degraded",
                failure_domain="rate_limit",
                reason="429 rate limited",
            ),
        )

        report = retro.collect_retro_report(self.ledger, days=7, include_live=False)
        runner_ids = [d["runner_id"] for d in report["hygiene"]["degraded_runners"]]
        self.assertIn(public_rid, runner_ids)
        self.assertNotIn("omp:<GATEWAY>/deepseek/deepseek-v4", runner_ids)

        md = retro.render_retro_markdown(report)
        self.assertIn(public_rid, md)

        # _redact_home_prefix: sibling prefix collision is NOT modified; symlink-unresolved path IS rewritten to ~/...
        real_home = (self.root / "real-home").resolve()
        log_file = real_home / "logs" / "worker.log"
        log_file.parent.mkdir(parents=True, exist_ok=True)
        log_file.write_text("log\n", encoding="utf-8")
        link_home = self.root / "link-home"
        os.symlink(real_home, link_home)

        sibling_path = f"{real_home}-other/run.log"
        unresolved_path = str(link_home / "logs" / "worker.log")

        with patch.dict(os.environ, {"HOME": str(real_home)}, clear=False):
            self.assertEqual(retro._redact_home_prefix(sibling_path), sibling_path)
            self.assertEqual(retro._redact_home_prefix(str(log_file)), "~/logs/worker.log")
            self.assertEqual(retro._redact_home_prefix(unresolved_path), "~/logs/worker.log")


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
        seen_cmd: list[str] = []
        seen_env: dict[str, str] = {}

        def _fake_agy(cmd, kwargs):
            seen_cmd.extend(str(arg) for arg in cmd)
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
        self.assertEqual(seen_env.get("HFLOW_WORKER"), "1")
        self.assertEqual(seen_env.get("HFLOW_REVIEW_WORKER"), "1")
        self.assertIn("--mode", seen_cmd)
        self.assertIn("plan", seen_cmd)
        self.assertIn("--sandbox", seen_cmd)
        self.assertNotIn("--dangerously-skip-permissions", seen_cmd)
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

    def test_dry_run_review_mode_uses_readonly_flags_without_subprocesses(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "dry-review", init_git=True)
        with patch.object(retro.subprocess, "run") as mocked_run:
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="review",
                runner="agy",
                source_repo=source_repo,
                dry_run=True,
            )
            mocked_run.assert_not_called()

        self.assertTrue(res["ok"])
        self.assertTrue(res["dry_run"])
        self.assertEqual(res["mode"], "review")
        self.assertEqual(res["runner"], "agy")
        self.assertEqual(res["command"][0], "agy")
        self.assertIn("--mode", res["command"])
        self.assertIn("plan", res["command"])
        self.assertIn("--sandbox", res["command"])
        self.assertNotIn("--dangerously-skip-permissions", res["command"])

    def test_clean_agent_env_sets_worker_and_review_worker_guards(self) -> None:
        with patch.dict(
            os.environ,
            {
                "HFLOW_WORKER": "0",
                "HFLOW_RUN_ID": "r-stale",
                "HFLOW_TASK_ID": "t-stale",
                "HFLOW_ATTEMPT_ID": "a-stale",
                "HFLOW_ACTOR": "worker",
                "HFLOW_ROLE": "shard",
                "PYTHONPATH": "/tmp/custom-py",
            },
            clear=False,
        ):
            env = retro._clean_agent_env(strip_pythonpath=False)
            stripped_env = retro._clean_agent_env(strip_pythonpath=True)

        self.assertEqual(env.get("HFLOW_WORKER"), "1")
        self.assertEqual(env.get("HFLOW_REVIEW_WORKER"), "1")
        for key in ("HFLOW_RUN_ID", "HFLOW_TASK_ID", "HFLOW_ATTEMPT_ID", "HFLOW_ACTOR", "HFLOW_ROLE"):
            self.assertNotIn(key, env)
        self.assertNotIn("PYTHONPATH", stripped_env)
        self.assertEqual(stripped_env.get("HFLOW_WORKER"), "1")
        self.assertEqual(stripped_env.get("HFLOW_REVIEW_WORKER"), "1")

    def test_clean_agent_env_can_disable_worker_and_review_worker_guards(self) -> None:
        with patch.dict(
            os.environ,
            {
                "HFLOW_WORKER": "1",
                "HFLOW_REVIEW_WORKER": "1",
                "HFLOW_RUN_ID": "r-stale",
                "PYTHONPATH": "/tmp/custom-py",
            },
            clear=False,
        ):
            env = retro._clean_agent_env(
                strip_pythonpath=True,
                worker=False,
                review_worker=False,
            )

        self.assertEqual(env.get("HFLOW_WORKER"), "0")
        self.assertNotIn("HFLOW_REVIEW_WORKER", env)
        self.assertNotIn("HFLOW_RUN_ID", env)
        self.assertNotIn("PYTHONPATH", env)

    def test_review_mode_aborts_when_worktree_add_fails(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "rev-wt-fail", init_git=True)
        real_git_run = retro._git_run
        agent_called = False

        def _failing_wt_add(repo, *args, **kwargs):
            if len(args) >= 2 and args[0] == "worktree" and args[1] == "add":
                return subprocess.CompletedProcess(
                    ["git", "-C", str(repo), *args],
                    1,
                    stdout="",
                    stderr="fatal: simulated worktree add failure",
                )
            return real_git_run(repo, *args, **kwargs)

        def _should_not_run(cmd, kwargs):
            nonlocal agent_called
            agent_called = True
            return subprocess.CompletedProcess(cmd, 0, stdout="should not execute", stderr="")

        with (
            patch.object(retro, "_git_run", side_effect=_failing_wt_add),
            self._intercept_agy(_should_not_run),
        ):
            res = retro.run_retro_agent(
                self.ledger,
                self.report,
                self.bundle,
                mode="review",
                runner="agy",
                source_repo=source_repo,
            )

        self.assertFalse(agent_called)
        self.assertFalse(res["ok"])
        self.assertTrue(res["repo_untouched"])
        self.assertTrue(res.get("error"))
        self.assertEqual((source_repo / "src" / "hflow" / "cli.py").read_text(encoding="utf-8"), "VALUE = 1\n")

    def test_auto_runner_selects_healthy_cross_family_readonly_runner(self) -> None:
        source_repo = _make_fake_source_repo(self.root / "auto-rev", init_git=True)
        clean_home = self.root / "clean-home"
        clean_home.mkdir(parents=True, exist_ok=True)
        claude_profile = RunnerProfile(
            id="claude",
            adapter="headless",
            binary="claude",
            model_id="claude-sonnet-4-6",
            model_family="anthropic",
            tier="high",
            supports_readonly=True,
        )
        codex_profile = RunnerProfile(
            id="codex",
            adapter="headless",
            binary="codex",
            model_id="gpt-5.4",
            model_family="openai",
            tier="high",
            supports_readonly=True,
        )

        with patch.dict(os.environ, {"HOME": str(clean_home)}, clear=False):
            # Case 1: cross-family readonly runner selected via select_heterogeneous_runner
            with (
                patch.object(
                    retro.ResourceManager,
                    "select_heterogeneous_runner",
                    return_value=claude_profile,
                ) as mock_het,
                patch.object(
                    retro.ResourceManager,
                    "healthy_runners",
                    return_value=[claude_profile],
                ) as mock_healthy,
                patch.object(retro.subprocess, "run") as mocked_run,
            ):
                res = retro.run_retro_agent(
                    self.ledger,
                    self.report,
                    self.bundle,
                    mode="review",
                    runner="auto",
                    source_repo=source_repo,
                    dry_run=True,
                )
                mocked_run.assert_not_called()

            self.assertTrue(res["ok"])
            self.assertEqual(res["runner"], "claude")
            self.assertEqual(res["command"][0], "claude")
            self.assertIn("--permission-mode", res["command"])
            self.assertIn("plan", res["command"])
            self.assertNotIn("--dangerously-skip-permissions", res["command"])
            mock_het.assert_called_once()
            self.assertEqual(mock_het.call_args.args[0], "grok")
            self.assertIs(mock_het.call_args.kwargs.get("strict_heterogeneous"), True)
            self.assertIs(mock_het.call_args.kwargs.get("require_readonly"), True)
            mock_healthy.assert_not_called()

            # Case 2: falls back to healthy_runners(require_readonly=True) when heterogeneous returns None
            with (
                patch.object(
                    retro.ResourceManager,
                    "select_heterogeneous_runner",
                    return_value=None,
                ),
                patch.object(
                    retro.ResourceManager,
                    "healthy_runners",
                    return_value=[codex_profile],
                ) as mock_healthy_fb,
                patch.object(retro.subprocess, "run") as mocked_run_fb,
            ):
                res_fb = retro.run_retro_agent(
                    self.ledger,
                    self.report,
                    self.bundle,
                    mode="review",
                    runner="auto",
                    source_repo=source_repo,
                    dry_run=True,
                )
                mocked_run_fb.assert_not_called()

            self.assertTrue(res_fb["ok"])
            self.assertEqual(res_fb["runner"], "codex")
            self.assertEqual(res_fb["command"][0], "codex")
            self.assertIn("--sandbox", res_fb["command"])
            self.assertIn("read-only", res_fb["command"])
            self.assertTrue(mock_healthy_fb.called)
            self.assertIs(mock_healthy_fb.call_args.kwargs.get("require_readonly"), True)

            # Case 3: negative — no healthy read-only runner returns error and persists review-result.json
            review_result_path = Path(self.bundle["retro_dir"]) / "review-result.json"
            self.assertFalse(review_result_path.exists())
            with (
                patch.object(
                    retro.ResourceManager,
                    "select_heterogeneous_runner",
                    return_value=None,
                ),
                patch.object(
                    retro.ResourceManager,
                    "healthy_runners",
                    return_value=[],
                ) as mock_healthy_none,
                patch.object(retro.subprocess, "run") as mocked_run_none,
            ):
                res_none = retro.run_retro_agent(
                    self.ledger,
                    self.report,
                    self.bundle,
                    mode="review",
                    runner="auto",
                    source_repo=source_repo,
                    dry_run=False,
                )
                mocked_run_none.assert_not_called()

            self.assertIs(res_none["ok"], False)
            self.assertIn("No healthy read-only runner", res_none["error"])
            self.assertTrue(review_result_path.is_file())
            saved_none = json.loads(review_result_path.read_text(encoding="utf-8"))
            self.assertIs(saved_none["ok"], False)
            self.assertIn("No healthy read-only runner", saved_none["error"])
            mock_healthy_none.assert_called_once()
            self.assertIs(mock_healthy_none.call_args.kwargs.get("require_readonly"), True)

    def test_fix_mode_apply_rolls_back_main_when_build_install_fails(self) -> None:
        source_repo = _make_fake_source_repo(
            self.root / "fix-apply-rollback",
            check_exit_code=0,
            build_exit_code=1,
            init_git=True,
        )
        pre_merge_head = _git(source_repo, "rev-parse", "HEAD").stdout.strip()

        def _edit_agy(cmd, kwargs):
            wt = Path(kwargs["cwd"])
            (wt / "src" / "hflow" / "cli.py").write_text("VALUE = 300\n", encoding="utf-8")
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

        self.assertFalse(res["ok"])
        self.assertTrue(res["changed"])
        self.assertTrue(res["verified"])
        self.assertFalse(res["applied"])
        self.assertFalse(res["installed"])
        self.assertTrue(res["rolled_back"])
        # Main HEAD & file contents rolled back cleanly to pre_merge_head
        self.assertEqual(_git(source_repo, "rev-parse", "HEAD").stdout.strip(), pre_merge_head)
        self.assertEqual((source_repo / "src" / "hflow" / "cli.py").read_text(encoding="utf-8"), "VALUE = 1\n")
        # Verified fix branch is preserved for manual inspection
        self.assertTrue(str(res.get("branch") or "").startswith("hf-retro-fix-"))
        branch_sha = _git(source_repo, "rev-parse", "--verify", res["branch"]).stdout.strip()
        self.assertNotEqual(branch_sha, pre_merge_head)
        self.assertEqual(branch_sha, res["commit_sha"])
        marker = source_repo / ".build_invocations.json"
        self.assertTrue(marker.is_file())
        self.assertEqual(json.loads(marker.read_text(encoding="utf-8")), [["--install", "--verify"]])


class _FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def time(self) -> float:
        return self.now

    def sleep(self, secs: float) -> None:
        self.now += max(0.05, float(secs))


class V1DriverRetroHookTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="hflow-retro-v1-")
        self.root = Path(self._tmp.name).resolve()
        self.fake_home = self.root / "home"
        self.hflow_home = self.fake_home / ".herdr" / "hflow"
        self.hflow_home.mkdir(parents=True, exist_ok=True)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("HFLOW_", "HC_"))}
        env.update(HOME=str(self.fake_home), HFLOW_HOME=str(self.hflow_home))
        self._env_patch = patch.dict(os.environ, env, clear=True)
        self._env_patch.start()
        self.ledger = Ledger(db_path=self.hflow_home / "ledger.db")

    def tearDown(self) -> None:
        self._env_patch.stop()
        self._tmp.cleanup()

    def _write_batch(self, batch_id: str, *, verify_cmd: str | None = "true") -> Path:
        repo = self.root / f"repo-{batch_id}"
        repo.mkdir(parents=True, exist_ok=True)
        worker = {
            "name": "feat",
            "runner": "claude",
            "tid": "t-w1",
            "hc_name": "hf-feat",
            "prompt_file": str(self.root / f"prompt-{batch_id}.md"),
            "owned_paths": ["src/hflow/cli.py"],
            "branch": "hflow/batch/feat",
            "worktree": str(repo / "wt-feat"),
            "round": 1,
            "pre_turn": 0,
        }
        state = {
            "batch_id": batch_id,
            "repo_root": str(repo),
            "base_sha": "abc123",
            "isolation": "worktree",
            "auto_trust": False,
            "verify_cmd": verify_cmd,
            "view": "hidden",
            "closed": False,
            "no_viz": True,
            "workers": [worker],
        }
        v1_driver.save_state(str(repo), batch_id, state)
        return repo

    def test_wait_single_worker_idle_no_ready_records_canonical_summary(self) -> None:
        batch_dir = self.root / "batch-idle"
        batch_dir.mkdir(parents=True, exist_ok=True)
        worker = {"name": "w1", "runner": "claude", "tid": "t99", "round": 1, "pre_turn": 1}
        clock = _FakeClock()
        info = {"state": "running", "turn": 2, "status": {"state": "done"}}
        raw_40_line_screen = "\n".join(
            [f"VERBOSE_SCREEN_LINE_{idx:02d} noisy scrollback output from terminal" for idx in range(40)]
            + ["❯ "]
        )

        with (
            patch.object(v1_driver.time, "time", side_effect=clock.time),
            patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
            patch.object(v1_driver, "hc_get", return_value=info),
            patch.object(v1_driver, "hc_read", return_value=raw_40_line_screen),
            patch.object(
                v1_driver,
                "run_cmd",
                return_value=subprocess.CompletedProcess(["hc", "send"], 0, "", ""),
            ),
            patch.object(v1_driver, "_record_v1_incident") as mock_inc,
            redirect_stderr(StringIO()),
        ):
            outcome, _ = v1_driver.wait_single_worker(
                worker,
                batch_dir,
                deadline=clock.now + 600.0,
                auto_trust=False,
                auto_nudge=True,
                idle_nudge_sec=30,
                idle_settle_sec=45,
            )

        self.assertEqual(outcome, "IDLE_NO_READY")
        mock_inc.assert_called_once()
        call_args, call_kwargs = mock_inc.call_args
        recorded_runner = call_args[0] if call_args else call_kwargs.get("runner")
        recorded_text = call_args[1] if len(call_args) > 1 else call_kwargs.get("text", "")
        self.assertEqual(recorded_runner, "claude")
        self.assertEqual(call_kwargs.get("source"), "idle_no_ready")
        self.assertEqual(call_kwargs.get("failure_domain"), "compaction_stall")
        self.assertTrue(
            str(recorded_text).startswith("IDLE_NO_READY:"),
            f"Expected concise canonical summary starting with 'IDLE_NO_READY:', got {recorded_text!r}",
        )
        self.assertIn("state=done", recorded_text)
        self.assertIn("nudged=True", recorded_text)
        self.assertNotIn("VERBOSE_SCREEN_LINE_00", recorded_text)
        self.assertNotIn("VERBOSE_SCREEN_LINE_20", recorded_text)
        self.assertLessEqual(len(str(recorded_text).splitlines()), 3)
        self.assertLess(len(str(recorded_text)), 300)

        inc_cat, _, _ = selftest.classify_incident(
            recorded_text,
            source="idle_no_ready",
            failure_domain="compaction_stall",
        )
        self.assertEqual(inc_cat, "compaction_stall")

        retro_cat, retro_fp, retro_excerpt, retro_hint = retro._classify_failure(
            recorded_text,
            hint_category="compaction_stall",
            source="incident",
        )
        self.assertEqual(retro_cat, "idle_send_rejected")
        self.assertEqual(retro._classify_domain(retro_cat), "orchestrator_defect")
        self.assertTrue(retro_fp)
        self.assertTrue(retro_excerpt)
        self.assertTrue(retro_hint)

        # Also exercise status_state=None + auto_nudge=False path
        clock2 = _FakeClock()
        info_no_status = {"state": "running", "turn": 2}
        with (
            patch.object(v1_driver.time, "time", side_effect=clock2.time),
            patch.object(v1_driver.time, "sleep", side_effect=clock2.sleep),
            patch.object(v1_driver, "hc_get", return_value=info_no_status),
            patch.object(v1_driver, "hc_read", return_value=raw_40_line_screen),
            patch.object(
                v1_driver,
                "run_cmd",
                return_value=subprocess.CompletedProcess(["hc", "send"], 0, "", ""),
            ) as mock_send_no_nudge,
            patch.object(v1_driver, "_record_v1_incident") as mock_inc_no_nudge,
            redirect_stderr(StringIO()),
        ):
            outcome2, _ = v1_driver.wait_single_worker(
                worker,
                batch_dir,
                deadline=clock2.now + 600.0,
                auto_trust=False,
                auto_nudge=False,
                idle_nudge_sec=30,
                idle_settle_sec=45,
            )

        self.assertEqual(outcome2, "IDLE_NO_READY")
        mock_send_no_nudge.assert_not_called()
        mock_inc_no_nudge.assert_called_once()
        args2, kwargs2 = mock_inc_no_nudge.call_args
        recorded_text2 = args2[1] if len(args2) > 1 else kwargs2.get("text", "")
        self.assertEqual(kwargs2.get("source"), "idle_no_ready")
        self.assertEqual(kwargs2.get("failure_domain"), "compaction_stall")
        self.assertTrue(str(recorded_text2).startswith("IDLE_NO_READY:"))
        self.assertIn("state=idle", recorded_text2)
        self.assertIn("nudged=False", recorded_text2)

    def test_wait_batch_post_run_review_hook_lifecycle_stderr_errors_and_wait_any(self) -> None:
        # 1. Non-wait_any after verify completes: invokes maybe_run_post_run_review and routes stderr_fn ONLY to stderr
        repo_ok = self._write_batch("b-ok", verify_cmd="echo verify")
        call_order: list[str] = []

        def _fake_verify(repo_root, cmd):
            call_order.append("verify")
            return 0

        def _fake_review(*args, **kwargs):
            call_order.append("review")
            stderr_fn = kwargs.get("stderr_fn")
            if callable(stderr_fn):
                stderr_fn("[evolve] post-run hint on stderr only")
            return {"ok": True}

        out_buf = StringIO()
        err_buf = StringIO()
        with (
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "run_batch_verify", side_effect=_fake_verify),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review", side_effect=_fake_review) as mock_review,
            redirect_stdout(out_buf),
            redirect_stderr(err_buf),
        ):
            rc_ok = v1_driver.wait_batch(str(repo_ok), "b-ok", timeout=30, heartbeat_sec=0)

        self.assertEqual(rc_ok, 0)
        self.assertEqual(call_order, ["verify", "review"])
        mock_review.assert_called_once()
        self.assertIs(mock_review.call_args.args[0], self.ledger)
        self.assertEqual(mock_review.call_args.kwargs.get("batch_id"), "b-ok")
        self.assertEqual(mock_review.call_args.kwargs.get("repo_path"), str(repo_ok))
        self.assertEqual(mock_review.call_args.kwargs.get("formation"), "v1_batch")
        self.assertEqual(mock_review.call_args.kwargs.get("terminal_status"), "completed")
        self.assertIn("[evolve] post-run hint on stderr only", err_buf.getvalue())
        self.assertNotIn("[evolve] post-run hint on stderr only", out_buf.getvalue())

        # 2. Failed verify passes terminal_status="failed"
        repo_fail = self._write_batch("b-fail", verify_cmd="false")
        with (
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "run_batch_verify", return_value=1),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}) as mock_review_fail,
            redirect_stderr(StringIO()),
        ):
            rc_fail = v1_driver.wait_batch(str(repo_fail), "b-fail", timeout=30, heartbeat_sec=0)

        self.assertEqual(rc_fail, 1)
        mock_review_fail.assert_called_once()
        self.assertEqual(mock_review_fail.call_args.kwargs.get("terminal_status"), "failed")

        # 3. Exceptions from maybe_run_post_run_review are swallowed without changing wait_batch return code
        repo_exc = self._write_batch("b-exc", verify_cmd="true")
        with (
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "run_batch_verify", return_value=0),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(
                evolve_loop,
                "maybe_run_post_run_review",
                side_effect=RuntimeError("synthetic evolve hook failure"),
            ) as mock_review_exc,
            redirect_stderr(StringIO()),
        ):
            rc_exc = v1_driver.wait_batch(str(repo_exc), "b-exc", timeout=30, heartbeat_sec=0)

        self.assertEqual(rc_exc, 0)
        mock_review_exc.assert_called_once()

        # 4. wait_any=True must NOT invoke maybe_run_post_run_review
        repo_any = self._write_batch("b-any", verify_cmd="true")
        with (
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "run_batch_verify", return_value=0),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review") as mock_review_any,
            redirect_stderr(StringIO()),
        ):
            rc_any = v1_driver.wait_batch(str(repo_any), "b-any", timeout=30, heartbeat_sec=0, wait_any=True)

        self.assertEqual(rc_any, 0)
        mock_review_any.assert_not_called()

        # 5. report_rc != 0 with verify_cmd set: verify is skipped, rc == 1, hook still called with failed
        repo_rep_fail = self._write_batch("b-rep-fail", verify_cmd="echo verify")
        with (
            patch.object(v1_driver, "wait_single_worker", return_value=("ERROR", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=1),
            patch.object(v1_driver, "run_batch_verify", return_value=0) as mock_verify_rep_fail,
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}) as mock_review_rep_fail,
            redirect_stderr(StringIO()),
        ):
            rc_rep_fail = v1_driver.wait_batch(str(repo_rep_fail), "b-rep-fail", timeout=30, heartbeat_sec=0)

        self.assertEqual(rc_rep_fail, 1)
        mock_verify_rep_fail.assert_not_called()
        mock_review_rep_fail.assert_called_once()
        self.assertEqual(mock_review_rep_fail.call_args.kwargs.get("batch_id"), "b-rep-fail")
        self.assertEqual(mock_review_rep_fail.call_args.kwargs.get("terminal_status"), "failed")

        # 6a. verify_cmd=None: verify not run, hook still called with terminal_status="completed"
        repo_no_verify = self._write_batch("b-no-verify", verify_cmd=None)
        with (
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "run_batch_verify", return_value=0) as mock_verify_none,
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}) as mock_review_no_verify,
            redirect_stderr(StringIO()),
        ):
            rc_no_verify = v1_driver.wait_batch(str(repo_no_verify), "b-no-verify", timeout=30, heartbeat_sec=0)

        self.assertEqual(rc_no_verify, 0)
        mock_verify_none.assert_not_called()
        mock_review_no_verify.assert_called_once()
        self.assertEqual(mock_review_no_verify.call_args.kwargs.get("terminal_status"), "completed")

        # 6b. skip_verify=True with verify_cmd set: verify skipped, hook still called with terminal_status="completed"
        repo_skip_verify = self._write_batch("b-skip-verify", verify_cmd="echo verify")
        with (
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "run_batch_verify", return_value=0) as mock_verify_skip,
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=self.ledger),
            patch.object(evolve_loop, "maybe_run_post_run_review", return_value={"ok": True}) as mock_review_skip,
            redirect_stderr(StringIO()),
        ):
            rc_skip_verify = v1_driver.wait_batch(
                str(repo_skip_verify), "b-skip-verify", timeout=30, heartbeat_sec=0, skip_verify=True,
            )

        self.assertEqual(rc_skip_verify, 0)
        mock_verify_skip.assert_not_called()
        mock_review_skip.assert_called_once()
        self.assertEqual(mock_review_skip.call_args.kwargs.get("terminal_status"), "completed")

        # 7. _v1_existing_ledger returning None: hook NOT called, rc unaffected
        repo_no_ledger = self._write_batch("b-no-ledger", verify_cmd="true")
        with (
            patch.object(v1_driver, "wait_single_worker", return_value=("READY", {"turn": 1})),
            patch.object(v1_driver, "scoped_dirty_count", return_value=0),
            patch.object(v1_driver, "print_review_report", return_value=0),
            patch.object(v1_driver, "run_batch_verify", return_value=0),
            patch.object(v1_driver, "_publish_batch_viz"),
            patch.object(v1_driver, "_v1_existing_ledger", return_value=None),
            patch.object(evolve_loop, "maybe_run_post_run_review") as mock_review_no_ledger,
            redirect_stderr(StringIO()),
        ):
            rc_no_ledger = v1_driver.wait_batch(str(repo_no_ledger), "b-no-ledger", timeout=30, heartbeat_sec=0)

        self.assertEqual(rc_no_ledger, 0)
        mock_review_no_ledger.assert_not_called()

    def test_strip_tui_chrome_handles_long_separator_lines_linearly(self) -> None:
        import time

        pathological = ("- " * 200) + "end\n" + ("*" * 120) + " error detail here\n"
        t0 = time.perf_counter()
        cleaned = retro._strip_tui_chrome(pathological)
        elapsed = time.perf_counter() - t0
        self.assertLess(elapsed, 0.5, f"_strip_tui_chrome took {elapsed:.2f}s")
        self.assertIn("error detail here", cleaned)
        self.assertEqual(retro._strip_tui_chrome("--- thinking... ---"), "")


if __name__ == "__main__":
    unittest.main()
