"""P0 control-plane checks: CLI usage cost, release gates, and SIM migration."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

# Plain `python3 -m unittest tests/test_p0_batch2_controls.py` has no PYTHONPATH.
_ROOT = Path(__file__).resolve().parents[1]
try:
    import hflow  # noqa: F401
except ModuleNotFoundError as exc:
    if exc.name != "hflow":
        raise
    sys.path.insert(0, str(_ROOT / "src"))

from hflow.contracts import ExecutionSpec, QaPolicy, RunnerProfile, VerifyResult
from hflow.delivery import run_release_judge
from hflow.ledger import (
    HarnessMigrationBlocked,
    Ledger,
    append_harness_edit,
    has_observed_sim_evidence,
    parse_cli_usage_from_jsonl,
)
from hflow.model_stack import CatalogSnapshot, CliCatalogEntry, parse_model_attributes, pin_slot
from hflow.qa_closeout import release_blocks_ship, replay_release_verification, run_qa_loop
from hflow.resources import rank_failover_candidates, rank_prefix_affinity
from hflow.selftest import apply_local_evolution


def _spec(**kwargs) -> ExecutionSpec:
    fields = {
        "task_id": "p0",
        "project": "hflow",
        "repo_path": "/tmp",
        "title": "p0",
        "description": "control plane",
        "verify_command": "true",
    }
    fields.update(kwargs)
    return ExecutionSpec(**fields)


def _profile(runner_id: str, cli: str, family: str, bucket: str) -> RunnerProfile:
    return RunnerProfile(
        id=runner_id,
        adapter="mock",
        binary=cli,
        model_id=runner_id,
        model_family=family,
        tier="high",
        quota_bucket=bucket,
    )


def _grok_catalog() -> CatalogSnapshot:
    model = parse_model_attributes("grok", "grok-4", context_tokens=500_000)
    return CatalogSnapshot(clis={
        "grok": CliCatalogEntry(binary="grok", ok=True, default_model="grok-4", models=[model]),
    })


def _no_cli(_name: str) -> None:
    return None


def _skip_cmd(argv, **_kwargs):
    return subprocess.CompletedProcess(argv, 1, stdout="", stderr="")


def _observed(family: str, cli: str) -> dict:
    return {
        "problem_cluster": "cross_model_migration",
        "predicted_outcome": f"behavior holds on {family}",
        "observed_outcome": "matched the bench",
        "eval_context": {
            "model_family": family,
            "cli": cli,
            "bench_or_verify_cmd": "python3 -m unittest",
            "subject_repo": "herdr-flow",
        },
        "diff_ref": "refs/heads/main",
        "status": "observed",
    }


class CliUsageTests(unittest.TestCase):
    def test_parse_cli_jsonl_sums_public_usage_and_marks_absence(self) -> None:
        codex = "\n".join([
            json.dumps({
                "type": "turn.completed",
                "usage": {"input_tokens": 10, "output_tokens": 2, "cached_input_tokens": 3},
                "total_cost_usd": 0.01,
            }),
            json.dumps({
                "type": "turn.completed",
                "usage": {"input_tokens": 4, "output_tokens": 1},
            }),
        ])
        parsed = parse_cli_usage_from_jsonl(codex)
        self.assertEqual(parsed["usage_source"], "cli_json")
        self.assertEqual(parsed["input_tokens"], 14)
        self.assertEqual(parsed["output_tokens"], 3)
        self.assertEqual(parsed["cache_read_tokens"], 3)
        self.assertEqual(parsed["cost_usd_micros"], 10_000)

        claude = json.dumps({
            "usage": {
                "input_tokens": 1,
                "output_tokens": 2,
                "cache_read_input_tokens": 5,
                "cache_creation_input_tokens": 6,
            },
        })
        claude_usage = parse_cli_usage_from_jsonl(claude)
        self.assertEqual(claude_usage["cache_read_tokens"], 5)
        self.assertEqual(claude_usage["cache_write_tokens"], 6)

        cursor = json.dumps({"usage": {"inputTokens": 8, "outputTokens": 1}})
        self.assertEqual(parse_cli_usage_from_jsonl(cursor)["input_tokens"], 8)
        grok = json.dumps({
            "usage": {
                "input_tokens": 9,
                "output_tokens": 3,
                "cache_read_tokens": 2,
                "cache_write_tokens": 1,
                "cost_usd": 0.25,
            },
        })
        grok_usage = parse_cli_usage_from_jsonl(grok)
        self.assertEqual(grok_usage["usage_source"], "cli_json")
        self.assertEqual(grok_usage["cost_usd_micros"], 250_000)

        absent = parse_cli_usage_from_jsonl("no usage here\n")
        self.assertEqual(absent["usage_source"], "absent")
        self.assertIsNone(absent["input_tokens"])
        self.assertIsNone(absent["cost_usd_micros"])

    def test_legacy_telemetry_migration_sums_only_parsed_cost(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "legacy.sqlite3"
            with closing(sqlite3.connect(path)) as db, db:
                db.execute(
                    """CREATE TABLE runner_telemetry (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        runner_id TEXT NOT NULL,
                        cli TEXT NOT NULL DEFAULT '',
                        model_id TEXT NOT NULL DEFAULT '',
                        model_family TEXT NOT NULL DEFAULT 'unknown',
                        formation TEXT NOT NULL DEFAULT '',
                        role TEXT NOT NULL DEFAULT 'worker',
                        host_id TEXT NOT NULL DEFAULT 'local',
                        ok INTEGER NOT NULL,
                        verify_passed INTEGER,
                        failure_domain TEXT NOT NULL DEFAULT '',
                        duration_secs REAL NOT NULL DEFAULT 0.0,
                        recorded_at REAL NOT NULL
                    )"""
                )
                db.execute(
                    """INSERT INTO runner_telemetry (id, runner_id, ok, recorded_at)
                       VALUES (7, 'legacy-slot', 1, 1000)"""
                )
            ledger = Ledger(path)
            with closing(sqlite3.connect(path)) as db:
                columns = {row[1] for row in db.execute("PRAGMA table_info(runner_telemetry)")}
            for name in (
                "input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens",
                "cost_usd_micros", "usage_source", "run_id",
            ):
                self.assertIn(name, columns)
            with closing(sqlite3.connect(path)) as db:
                legacy = db.execute(
                    "SELECT id, runner_id, ok FROM runner_telemetry WHERE id = 7"
                ).fetchone()
            self.assertEqual(legacy, (7, "legacy-slot", 1))

            ledger.record_runner_telemetry(
                runner_id="codex", ok=True, run_id="run-1", usage_source="cli_json",
                input_tokens=10, output_tokens=2, cache_read_tokens=1, cache_write_tokens=4,
                cost_usd_micros=1_500_000, recorded_at=2_000,
            )
            ledger.record_runner_telemetry(
                runner_id="grok", ok=True, run_id="run-1", usage_source="absent",
                duration_secs=90, recorded_at=2_001,
            )
            self.assertAlmostEqual(ledger.sum_run_cost_usd("run-1"), 1.5)
            self.assertIsNone(ledger.sum_run_cost_usd("run-missing"))
            stats = ledger.summarize_runner_telemetry(group_by="runner", now=10_000)
            self.assertEqual(stats["codex"].parsed_usage_samples, 1)
            self.assertEqual(stats["codex"].cost_usd_micros, 1_500_000)
            self.assertEqual(stats["codex"].input_tokens, 10)
            self.assertEqual(stats["codex"].cache_write_tokens, 4)
            self.assertEqual(stats["grok"].parsed_usage_samples, 0)
            self.assertEqual(stats["grok"].cost_usd_micros, 0)


class CostAndAffinityTests(unittest.TestCase):
    def _loop(self, spec: ExecutionSpec, cost: float) -> dict:
        return run_qa_loop(
            spec, work_dir="/tmp", primary_runner="codex",
            run_verify_fn=lambda *_args, **_kwargs: {"status": "pass", "output_tail": "ok"},
            run_audit_fn=lambda *_args, **_kwargs: None,
            run_fix_fn=lambda *_args, **_kwargs: None,
            cost_fn=lambda: cost,
        )

    def test_high_tier_real_cost_breaks_and_absent_zero_does_not(self) -> None:
        policy = QaPolicy(risk_tier="high", skip_audit=True, max_fix_rounds=1, max_cost_usd=1.0)
        tripped = self._loop(_spec(qa_policy=policy), 1.5)
        self.assertFalse(tripped["passed"])
        self.assertEqual(tripped["circuit_breaker"], "max_cost_usd")

        quiet = self._loop(_spec(qa_policy=policy), 0.0)
        self.assertTrue(quiet["passed"])
        self.assertIsNone(quiet["circuit_breaker"])

        medium = QaPolicy(risk_tier="medium", skip_audit=True, max_fix_rounds=1, max_cost_usd=1.0)
        ignored = self._loop(_spec(risk_tier="medium", qa_policy=medium), 100.0)
        self.assertTrue(ignored["passed"])
        self.assertIsNone(ignored["circuit_breaker"])

    def test_prefix_affinity_does_not_override_race_family_exclusion(self) -> None:
        profiles = {
            "claude-b": _profile("claude-b", "claude", "claude", "anthropic"),
            "grok": _profile("grok", "grok", "grok", "xai"),
        }
        preferred = rank_failover_candidates(
            "codex", ["grok", "claude-b"], profiles=profiles,
            prefer_cli="claude", prefer_family="claude", failed_bucket="openai",
        )
        self.assertEqual(preferred[0], "claude-b")
        heterogeneous = rank_failover_candidates(
            "codex", ["grok", "claude-b"], profiles=profiles,
            prefer_cli="claude", prefer_family="claude", exclude_families={"claude"},
            failed_bucket="openai",
        )
        self.assertEqual(heterogeneous, ["grok"])
        ordered = rank_prefix_affinity(
            ["grok", "claude-b"], prefer_cli="claude", prefer_family="claude", profiles=profiles,
        )
        self.assertEqual(ordered[0], "claude-b")


class ReleaseGateTests(unittest.TestCase):
    def test_pass_series_stops_on_second_failure(self) -> None:
        calls: list[dict] = []

        def verify(command: str, _work_dir: str, **kwargs):
            calls.append(kwargs)
            status = "pass" if len(calls) == 1 else "fail"
            return VerifyResult(
                "release", command, "sha", status,
                log_ref=str(Path(kwargs["evidence_dir"]) / "verify.log"),
            )

        result = replay_release_verification("python3 -m unittest", "/tmp", verify, repeats=3)
        self.assertEqual(len(calls), 2)
        self.assertEqual(result.status, "fail")
        self.assertEqual(result.pass_index, 2)
        self.assertTrue(all(call["use_cache"] is False for call in calls))
        self.assertNotEqual(calls[0]["evidence_dir"], calls[1]["evidence_dir"])
        self.assertGreaterEqual(len(result.evidence_files), 2)
        self.assertTrue(release_blocks_ship(result))

    def test_functional_pass_and_safety_fail_blocks_ship(self) -> None:
        def verify(command: str, _work_dir: str, **kwargs):
            status = "fail" if command == "safety-scan" else "pass"
            return VerifyResult(
                "release", command, "sha", status,
                log_ref=str(Path(kwargs["evidence_dir"]) / "verify.log"),
            )

        result = replay_release_verification(
            "python3 -m unittest", "/tmp", verify, repeats=3, safety_command="safety-scan",
        )
        self.assertEqual(result.status, "pass")
        self.assertEqual(result.safety_status, "fail")
        self.assertEqual(result.pass_index, 3)
        self.assertTrue(release_blocks_ship(result))
        self.assertGreaterEqual(len(result.evidence_files), 4)

    def test_failed_hard_gate_does_not_call_release_judge(self) -> None:
        spec = _spec(qa_policy=QaPolicy(risk_tier="high", skip_audit=True, max_fix_rounds=1))
        calls = {"n": 0}

        def judge(*_args, **_kwargs):
            calls["n"] += 1
            return {"decision": "ship", "confidence": 0.99, "rationale": "looks good"}

        cases = (
            {"verify": {"passed": False, "status": "fail"}},
            {"verify": {"passed": True, "status": "pass", "safety_status": "fail"}},
            {"rules": {"passed": False, "status": "fail"}},
        )
        for gates in cases:
            with self.subTest(gates=tuple(gates)):
                before = calls["n"]
                verdict = run_release_judge(
                    spec=spec, policy={"required_gates": ["verify", "safety", "rules"]},
                    repo_path="/tmp", work_dir="/tmp", subject_sha="abc", gates=gates,
                    invoke_judge_fn=judge,
                )
                self.assertEqual(calls["n"], before)
                self.assertNotEqual(verdict.decision, "ship")
                self.assertIn("hard_gate_failed", verdict.escalation_reasons)

    def test_qa_policy_from_dict_keeps_defaults(self) -> None:
        policy = QaPolicy.from_dict({"maxCostUsd": 3})
        self.assertEqual(policy.min_consecutive_passes, 1)
        self.assertEqual(policy.safety_command, "")
        explicit = QaPolicy.from_dict({
            "minConsecutivePasses": 3,
            "safetyCommand": "bandit -q",
        })
        snake = QaPolicy.from_dict({
            "min_consecutive_passes": 2,
            "safety_command": "true",
        })
        self.assertEqual(explicit.min_consecutive_passes, 3)
        self.assertEqual(explicit.safety_command, "bandit -q")
        self.assertEqual(snake.min_consecutive_passes, 2)
        self.assertEqual(snake.safety_command, "true")
        bare = VerifyResult("check", "true", "abc", "pass")
        self.assertEqual(bare.evidence_files, [])
        self.assertEqual(bare.pass_index, 1)
        self.assertEqual(bare.safety_status, "not_run")


class SimMigrationTests(unittest.TestCase):
    def test_claude_observed_does_not_authorize_grok_until_grok_is_observed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            saved = {
                name: os.environ.get(name)
                for name in ("HFLOW_HOME", "HOME", "CLAUDE_CONFIG_DIR")
            }
            os.environ["HFLOW_HOME"] = str(home)
            os.environ["HOME"] = str(home)
            os.environ["CLAUDE_CONFIG_DIR"] = str(home / "claude-config")
            try:
                ledger = Ledger(home / "ledger.db")
                catalog = _grok_catalog()
                append_harness_edit(_observed("claude", "claude"), home=home)
                self.assertTrue(has_observed_sim_evidence("claude", home=home))
                self.assertTrue(has_observed_sim_evidence("CLAUDE", home=home))
                self.assertFalse(has_observed_sim_evidence("grok", home=home))

                with self.assertRaises(HarnessMigrationBlocked) as raised:
                    pin_slot(
                        "grok", "grok-4", source_model_family="claude",
                        sim_home=home, config_path=home / "config.json", force=True,
                        catalog=catalog,
                    )
                self.assertEqual(raised.exception.exit_code, 1)
                self.assertEqual(raised.exception.event["type"], "harness_edit.blocked")

                blocked = apply_local_evolution(
                    ledger, source_model_family="claude", target_model_family="grok",
                    sim_home=home, which=_no_cli, run_cmd=_skip_cmd,
                )
                self.assertFalse(blocked["ok"])
                self.assertEqual(blocked["exit_code"], 1)
                self.assertTrue(blocked["blocked"])
                self.assertEqual(blocked["event"], "harness_edit.blocked")

                append_harness_edit(_observed("grok", "grok"), home=home)
                self.assertTrue(has_observed_sim_evidence("grok", home=home))
                pinned = pin_slot(
                    "grok", "grok-4", source_model_family="claude",
                    sim_home=home, config_path=home / "config.json", force=True,
                    catalog=catalog,
                )
                self.assertEqual(pinned["slot"], "grok")
                self.assertEqual(pinned["model_id"], "grok-4")

                allowed = apply_local_evolution(
                    ledger, source_model_family="claude", target_model_family="grok",
                    sim_home=home, which=_no_cli, run_cmd=_skip_cmd,
                )
                self.assertIsNot(allowed.get("blocked"), True)
                self.assertNotEqual(allowed.get("event"), "harness_edit.blocked")

                ordinary = pin_slot(
                    "codex", "gpt-5.4", force=True, config_path=home / "ordinary.json",
                )
                self.assertEqual(ordinary["slot"], "codex")
                self.assertNotIn("blocked", ordinary)
            finally:
                for name, value in saved.items():
                    if value is None:
                        os.environ.pop(name, None)
                    else:
                        os.environ[name] = value


if __name__ == "__main__":
    unittest.main()
