"""Offline Turbo profile contracts across the scheduler and its entry points."""

from concurrent.futures import ThreadPoolExecutor, wait as wait_futures
from contextlib import redirect_stderr, redirect_stdout
import inspect
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import Mock, patch

from hflow import cli, config_ui, memory, resources, v1_driver
from hflow.comms import EventComms
from hflow.contracts import (
    DEFAULT_MAX_CONCURRENT_JOBS,
    MAX_CONCURRENT_JOBS,
    EventEmitter,
    ExecutionSpec,
    FleetNode,
    RunnerHealth,
    RunnerProfile,
    VerifyResult,
    WorkerIdentity,
    execution_profile_config,
    resolve_effective_concurrency_limit,
)
from hflow.executor import HerdrFleetWorkerExecutor
from hflow.formations import FormationOrchestrator
from hflow.ledger import Ledger
from hflow.model_stack import CatalogSnapshot, ModelStack
from hflow.qa_closeout import run_qa_loop
from tests.test_formations import FakeExecutor


class OfflineTestCase(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        home = self.root / "home"
        home.mkdir()
        self.hflow_home = home / "hflow"
        self.hflow_home.mkdir()
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        git = shutil.which("git")
        if git:
            (bin_dir / "git").symlink_to(Path(git).resolve())
        env = patch.dict(os.environ, {
            "PATH": str(bin_dir),
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(home / "config"),
            "XDG_CACHE_HOME": str(home / "cache"),
            "HFLOW_HOME": str(self.hflow_home),
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "Turbo Test",
            "GIT_AUTHOR_EMAIL": "turbo@example.invalid",
            "GIT_COMMITTER_NAME": "Turbo Test",
            "GIT_COMMITTER_EMAIL": "turbo@example.invalid",
        }, clear=True)
        env.start()
        self.addCleanup(env.stop)
        extra_path = patch.object(v1_driver, "EXTRA_PATH", [])
        extra_path.start()
        self.addCleanup(extra_path.stop)

    def write_config(self, config):
        (self.hflow_home / "config.json").write_text(json.dumps(config), encoding="utf-8")

    def spec(self, **overrides):
        return ExecutionSpec.from_dict({
            "task_id": "turbo-task", "repo_path": str(self.root), "title": "Turbo test",
            **overrides,
        })

    def emitter(self):
        return EventEmitter(json_mode=True, stream=io.StringIO())


class ProfileContractTests(OfflineTestCase):
    def test_concurrency_constants_and_default_profile(self):
        self.assertEqual(MAX_CONCURRENT_JOBS, 64)
        self.assertEqual(DEFAULT_MAX_CONCURRENT_JOBS, 16)
        defaults = execution_profile_config()
        self.assertEqual(defaults["profile"], "balanced")
        self.assertEqual(defaults["local_max_concurrent"], 32)

    def test_environment_profile_precedence_over_config_file(self):
        for configured, env, expected in (
            ("turbo", {}, "turbo"),
            ("turbo", {"HFLOW_TURBO": "off"}, "balanced"),
            ("balanced", {"HFLOW_TURBO": "yes"}, "turbo"),
            ("balanced", {"HFLOW_PROFILE": " TURBO "}, "turbo"),
            ("turbo", {"HFLOW_TURBO": "1", "HFLOW_PROFILE": "balanced"}, "balanced"),
            ("balanced", {"HFLOW_TURBO": "0", "HFLOW_PROFILE": "turbo"}, "turbo"),
            ("balanced", {"HFLOW_TURBO": "on", "HFLOW_PROFILE": "unknown"}, "turbo"),
            ("turbo", {"HFLOW_TURBO": "unknown", "HFLOW_PROFILE": "auto"}, "turbo"),
        ):
            with self.subTest(configured=configured, env=env), patch.dict(os.environ, env):
                self.write_config({"execution_profile": configured})
                self.assertEqual(execution_profile_config()["profile"], expected)

    def test_turbo_safeguards_override_conflicting_file_values(self):
        for settings in (
            {"execution_profile": {"profile": "turbo", "local_only": False, "allow_fast_models": True}},
            {"execution_profile": "turbo", "turbo": {"local_only": False, "allow_fast_models": True}},
        ):
            with self.subTest(settings=settings):
                self.write_config(settings)
                profile = execution_profile_config()
                self.assertEqual(profile["profile"], "turbo")
                self.assertIs(profile["local_only"], True)
                self.assertIs(profile["allow_fast_models"], False)

    def test_spec_profile_and_turbo_alias_override_defaults(self):
        self.write_config({"execution_profile": "balanced"})
        for raw, requested, effective in (
            ({}, "auto", "balanced"),
            ({"profile": "turbo"}, "turbo", "turbo"),
            ({"turbo": True}, "turbo", "turbo"),
            ({"profile": "auto", "turbo": True}, "turbo", "turbo"),
            ({"profile": "balanced", "turbo": True}, "balanced", "balanced"),
        ):
            with self.subTest(raw=raw):
                spec = self.spec(**raw)
                self.assertEqual(spec.profile, requested)
                self.assertEqual(spec.effective_profile(), effective)
                self.assertIs(spec.is_turbo(), effective == "turbo")
        with patch.dict(os.environ, {"HFLOW_PROFILE": "turbo"}):
            self.assertTrue(self.spec().is_turbo())
            self.assertFalse(self.spec(profile="balanced").is_turbo())

    def test_turbo_lifts_local_machine_budget_only_and_clamps_at_64(self):
        self.write_config({
            "machine_concurrency": {"local": 8, "remote1": 6},
            "turbo": {"local_max_concurrent": 40},
        })
        for host, balanced, turbo in (("local", 8, 40), ("auto", 8, 40), ("remote1", 6, 6)):
            with self.subTest(host=host):
                self.assertEqual(resolve_effective_concurrency_limit(host, profile="balanced"), balanced)
                self.assertEqual(resolve_effective_concurrency_limit(host, profile="turbo"), turbo)
        self.write_config({"turbo": {"local_max_concurrent": 100}})
        self.assertEqual(resolve_effective_concurrency_limit("local", profile="balanced"), 16)
        self.assertEqual(resolve_effective_concurrency_limit("local", profile="turbo"), 64)

    def test_execution_profile_quality_gate_camel_case_clamping_and_overflow_fallback(self):
        cfg = execution_profile_config(config={
            "execution_profile": {
                "profile": "turbo",
                "speculativeRepairMode": "best_of_all",
                "speculativeRepairMinScore": 1.75,
                "minRaceQualityScore": -0.25,
                "minQualityReliability": 0.735,
            }
        })
        self.assertEqual(cfg["speculative_repair_mode"], "best_of_all")
        self.assertEqual(cfg["speculative_repair_min_score"], 1.0)
        self.assertEqual(cfg["min_race_quality_score"], 0.0)
        self.assertEqual(cfg["min_quality_reliability"], 0.735)

        for bad in (float("nan"), float("inf"), float("-inf"), True, False, "not-a-float", 10**400):
            with self.subTest(bad=bad):
                fallback_cfg = execution_profile_config(config={
                    "turbo": {
                        "speculative_repair_mode": "invalid_mode",
                        "speculative_repair_min_score": bad,
                        "min_race_quality_score": bad,
                        "min_quality_reliability": bad,
                    }
                })
                self.assertEqual(fallback_cfg["speculative_repair_mode"], "quality_gated")
                self.assertEqual(fallback_cfg["speculative_repair_min_score"], 0.85)
                self.assertEqual(fallback_cfg["min_race_quality_score"], 0.70)
                self.assertEqual(fallback_cfg["min_quality_reliability"], 0.65)


class RunnerSelectionTests(OfflineTestCase):
    def test_health_probes_overlap_and_keep_input_order(self):
        delays = {"codex": 0.23, "claude": 0.13, "agy": 0.18, "grok": 0.09, "omp": 0.04}
        profiles = {
            runner: RunnerProfile(runner, "headless", runner, runner, runner)
            for runner in delays
        }
        manager = resources.ResourceManager(Mock())
        started = threading.Barrier(len(profiles), timeout=5)
        last_candidate_finished = threading.Event()

        def probe(profile):
            started.wait()
            time.sleep(delays[profile.id])
            if profile.id == "codex":
                self.assertTrue(last_candidate_finished.wait(timeout=5))
            if profile.id == "omp":
                last_candidate_finished.set()
            status = "blocked" if profile.id == "agy" else "healthy"
            return RunnerHealth(profile.id, status=status)

        with patch.object(manager, "_profile", side_effect=profiles.get), \
                patch.object(manager, "_probe_profile_health", side_effect=probe) as mock_probe:
            start = time.monotonic()
            admitted = manager.healthy_runners([*profiles, "Codex"])
            elapsed = time.monotonic() - start

        self.assertEqual([profile.id for profile in admitted], ["codex", "claude", "grok", "omp"])
        self.assertCountEqual([call.args[0].id for call in mock_probe.call_args_list], profiles.keys())
        self.assertLess(elapsed, sum(delays.values()) * 0.75)

    def test_quota_buckets_interleave_and_deduplicate_by_runner_id(self):
        profiles = {
            runner: RunnerProfile(runner, "headless", runner, runner, runner, quota_bucket=bucket)
            for runner, bucket in (
                ("codex", "account-a"), ("codex:stable", "account-a"), ("codex:next", "account-a"),
                ("claude", "account-b"), ("claude:sonnet", "account-b"), ("agy", "account-c"),
            )
        }
        self.assertEqual(resources.spread_runners_by_bucket([
            " Codex ", "codex:stable", "codex:next", "codex", "claude", "Claude:sonnet", "agy", "",
            "claude:sonnet",
        ], profiles), [" Codex ", "claude", "agy", "codex:stable", "Claude:sonnet", "codex:next"])

    def test_quota_bucket_spread_preserves_tiers_and_uses_model_stack_overrides(self):
        self.assertEqual(resources.runner_tier("claude"), "high")
        self.write_config({"model_stack": {"slots": {"claude": {"tier": "low"}}}})
        profiles = {
            "claude": offline_runner("claude", "claude", tier=""),
            "codex": offline_runner("codex", "openai", tier="high"),
            "codex:second": offline_runner("codex:second", "openai", tier="high"),
            "agy": offline_runner("agy", "gemini", tier="high"),
            "grok": offline_runner("grok", "grok", tier="mid"),
            "omp": offline_runner("omp", "glm", tier="low"),
        }
        candidates = list(profiles)
        tier_order = ["codex", "agy", "codex:second", "grok", "claude", "omp"]
        self.assertEqual(resources.runner_tier("claude", profiles), "low")
        self.assertEqual(resources.runner_tier("Claude:sonnet", profiles), "low")
        self.assertEqual(resources.spread_runners_by_bucket(candidates, profiles, preserve_tier_order=True), tier_order)
        self.assertEqual(resources.spread_runners_by_bucket(candidates, profiles, preserve_tier_order=False),
                         ["claude", "codex", "agy", "grok", "omp", "codex:second"])
        run = FormationOrchestrator(self.spec(profile="turbo", formation="race"), None)
        run._profiles.update(profiles)
        self.assertEqual(run._interleave_quota_buckets(candidates), tier_order)

    def test_turbo_race_spreads_degraded_admissions_after_healthy_runners(self):
        self.write_config({"turbo": {"min_quality_reliability": 0.1}})
        run = FormationOrchestrator(self.spec(profile="turbo", formation="race"), None)
        run._profiles.update({
            "cursor-mid": offline_runner("cursor-mid", "grok", tier="high"),
            "cursor-high": offline_runner("cursor-high", "claude", tier="high"),
            "grok": offline_runner("grok", "grok", tier="mid"),
            "agy": offline_runner("agy", "gemini", tier="mid"),
        })
        telemetry = {"cursor-high": {"total": 6, "reliability": 0.4, "degraded": True}}
        with patch.object(run, "_quality_telemetry", return_value=telemetry):
            selected = run._race_runners(list(run._profiles))
        self.assertEqual(selected, ["cursor-mid", "agy", "cursor-high"])

    def test_quality_admission_explicit_override_and_graceful_degradation(self):
        profiles = {
            "codex": offline_runner("codex", "openai", tier="high"),
            "codex:second": offline_runner("codex:second", "openai", tier="high"),
            "agy": offline_runner("agy", "gemini", tier="high"),
            "grok": offline_runner("grok", "grok", tier="mid"),
            "omp": offline_runner("omp", "glm", tier="low"),
        }
        telemetry = {
            "codex": {"total": 3, "reliability": 0.65},
            "agy": {"total": 2, "reliability": 0.20},
            "grok": {"total": 3, "reliability": 0.64},
            "omp": {"total": 5, "reliability": 0.98},
        }
        manager = resources.ResourceManager(Mock(), model_stack_instance=ModelStack(catalog=CatalogSnapshot()))
        mixed = ["omp", "grok", "agy", "codex"]
        for name, pool, explicit, admitted, selected, formation_selected in (
            ("strict", mixed, [], ["codex", "agy"], ["codex", "agy"], ["codex", "agy"]),
            ("explicit", mixed, ["omp", "grok"], ["codex", "agy", "grok", "omp"],
             ["codex", "agy", "grok", "omp"], ["omp", "grok"]),
            ("relax reliability", ["omp", "grok", "codex", "codex:second"], [],
             ["codex:second", "codex", "grok"], ["codex:second", "grok"], ["codex:second", "grok"]),
            ("relax tier", ["omp", "codex", "codex:second"], [],
             ["codex:second", "codex", "omp"], ["codex:second", "omp"], ["codex:second", "omp"]),
            ("one family", ["codex", "codex:second"], [], ["codex:second", "codex"], [], []),
            ("one runner", ["codex"], [], ["codex"], [], []),
        ):
            with self.subTest(name=name), \
                    patch.object(manager, "healthy_runners", return_value=[profiles[runner] for runner in pool]), \
                    patch.object(manager, "_model_telemetry", return_value=telemetry):
                self.assertEqual(resources.filter_quality_runners(
                    pool, profiles=profiles, telemetry=telemetry, min_count=2, min_families=2,
                    explicit_runners=explicit,
                ), admitted)
                race_profiles = manager.select_race_runners(
                    pool, count=5, min_reliability=0.65, exclude_low_tier=True, explicit_runners=explicit,
                )
                self.assertEqual([profile.id for profile in race_profiles], selected)
                run = FormationOrchestrator(self.spec(profile="turbo", formation="race", runners=explicit), None,
                                            resources=manager)
                run._profiles.update(profiles)
                self.assertEqual(run._race_runners(pool), formation_selected)

    def test_interleave_quota_buckets_promotes_high_tier_cursor_mid_over_slot_mid_tier(self):
        self.write_config({
            "model_stack": {
                "tiers": {"high": ["cursor-mid", "codex", "agy", "cursor-high", "claude"]},
                "slots": {"cursor-mid": {"tier": "mid"}},
            }
        })
        stack = ModelStack()
        self.assertEqual(stack.rules()["cursor-mid"].tier, "mid")
        self.assertEqual(stack.effective_slot_tier("cursor-mid"), "high")
        self.assertEqual(resources.runner_tier("cursor-mid"), "high")

        candidates = ["cursor-mid", "codex", "agy", "cursor-high", "claude", "grok", "cursor-sonnet", "omp"]
        expected = ["cursor-mid", "codex", "agy", "claude", "cursor-high", "grok", "cursor-sonnet", "omp"]

        run = FormationOrchestrator(self.spec(profile="turbo", formation="decompose"), None)
        self.assertEqual(run._profiles, {})
        empty_profile_order = run._interleave_quota_buckets(candidates)
        self.assertEqual(empty_profile_order, expected)
        self.assertEqual(empty_profile_order[0], "cursor-mid")
        self.assertLess(empty_profile_order.index("cursor-mid"), empty_profile_order.index("cursor-high"))

        ledger = Ledger(self.root / "ledger.db")
        manager = resources.ResourceManager(ledger, model_stack_instance=ModelStack(catalog=CatalogSnapshot()))
        with patch.object(v1_driver, "cursor_agent_is_unified", return_value=False):
            resolved_profiles = {runner: manager._profile(runner) for runner in candidates}
        self.assertTrue(all(profile is not None for profile in resolved_profiles.values()))
        self.assertEqual(resolved_profiles["cursor-mid"].tier, "high")
        self.assertEqual(resolved_profiles["cursor-high"].tier, "high")
        self.assertEqual(resolved_profiles["cursor-mid"].quota_bucket, "cursor")
        self.assertEqual(resolved_profiles["cursor-high"].quota_bucket, "cursor")

        run._profiles.update(resolved_profiles)
        populated_order = run._interleave_quota_buckets(candidates)
        self.assertEqual(populated_order, expected)
        self.assertEqual(populated_order[0], "cursor-mid")
        self.assertLess(populated_order.index("cursor-mid"), populated_order.index("cursor-high"))


class GitTestCase(OfflineTestCase):
    def setUp(self):
        super().setUp()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.git("init", "-q", "--template=", "--initial-branch=main")
        (self.repo / "tracked.txt").write_text("frozen input\n", encoding="utf-8")
        self.git("add", "tracked.txt")
        self.git("commit", "-qm", "initial")
        self.base = self.git("rev-parse", "HEAD")

    def git(self, *argv, cwd=None):
        return subprocess.run(
            ["git", *argv], cwd=cwd or self.repo, check=True, capture_output=True, text=True, timeout=15,
        ).stdout.strip()

    def spec(self, **overrides):
        return super().spec(**{"repo_path": str(self.repo), **overrides})


class TurboWorktreeTests(GitTestCase):
    def test_materialize_worktree_is_safe_for_concurrent_git_calls(self):
        branches = [f"turbo-worktree-{index}" for index in range(8)]
        ready = threading.Barrier(len(branches), timeout=5)

        def materialize(branch):
            ready.wait()
            return memory.materialize_worktree(
                str(self.repo), branch, self.base, self.root / branch, hydration_mode="off",
            )

        with ThreadPoolExecutor(max_workers=len(branches)) as pool:
            worktrees = list(pool.map(materialize, branches))

        registered = self.git("worktree", "list", "--porcelain").splitlines()
        self.assertEqual(sum(line.startswith("worktree ") for line in registered), len(branches) + 1)
        for branch, path in zip(branches, worktrees):
            with self.subTest(branch=branch):
                self.assertEqual(path, self.root / branch)
                self.assertIn(f"worktree {path}", registered)
                self.assertEqual(self.git("rev-parse", "HEAD", cwd=path), self.base)
                self.assertEqual(self.git("branch", "--show-current", cwd=path), branch)
                self.assertEqual((path / "tracked.txt").read_text(encoding="utf-8"), "frozen input\n")


# The executor and native directive ship together, independently of the scheduler.
ADAPTIVE_EXECUTOR = "audit_scope" in inspect.signature(HerdrFleetWorkerExecutor.run_audit).parameters
FULL_FANOUT = r"4\s*[-–—~～]\s*8"


class NativeMultiAgentTests(OfflineTestCase):
    def test_balanced_simple_omits_directive_and_complex_has_bounded_fanout(self):
        directive = v1_driver.build_native_multi_agent_directive
        self.assertEqual(directive("codex", complexity="simple", profile="balanced"), "")
        complex_task = directive("codex", complexity="complex", profile="balanced")
        self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, complex_task)
        self.assertRegex(complex_task, r"[23]\s*[-–—~～]\s*4")

    def test_turbo_native_fanout_by_complexity_and_opt_out(self):
        directive = v1_driver.build_native_multi_agent_directive
        simple = directive("codex", complexity="simple", profile="turbo")
        complex_task = directive("codex", complexity="complex", profile="turbo")
        self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, simple)
        self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, complex_task)
        if ADAPTIVE_EXECUTOR:
            self.assertRegex(simple, r"0\s*[-–—~～]\s*2")
            self.assertNotRegex(simple, FULL_FANOUT)
            self.assertRegex(complex_task, rf"3\s*[-–—~～]\s*4|{FULL_FANOUT}")
        else:
            self.assertRegex(simple, FULL_FANOUT)
            self.assertRegex(complex_task, FULL_FANOUT)
        with patch.dict(os.environ, {"HFLOW_INTERNAL_MULTI_AGENT": "0"}):
            self.assertEqual(v1_driver.build_native_multi_agent_directive("codex", profile="turbo"), "")

    def test_qa_fix_omits_native_multi_agent_directive_in_balanced_and_turbo(self):
        for role in ("qa_fix", "qa-fix"):
            for profile in ("balanced", "turbo"):
                with self.subTest(role=role, profile=profile):
                    self.assertEqual(
                        v1_driver.build_native_multi_agent_directive(
                            "agy", complexity="complex", role=role, profile=profile,
                        ),
                        "",
                    )
        # Normal roles retain existing directive behavior in both profiles.
        self.assertIn(
            v1_driver.NATIVE_MULTI_AGENT_HEADER,
            v1_driver.build_native_multi_agent_directive("agy", complexity="complex", role="worker", profile="balanced"),
        )
        self.assertIn(
            v1_driver.NATIVE_MULTI_AGENT_HEADER,
            v1_driver.build_native_multi_agent_directive("agy", complexity="simple", role="shard", profile="turbo"),
        )
        self.assertIn(
            v1_driver.NATIVE_MULTI_AGENT_HEADER,
            v1_driver.build_native_multi_agent_directive(
                "agy", readonly=True, complexity="complex", role="auditor", profile="turbo",
            ),
        )


class TurboExecutorTests(GitTestCase):
    def setUp(self):
        super().setUp()
        self.specification = self.spec(profile="turbo", run_id="turbo-run")
        ledger = Ledger(self.root / "ledger.db")
        manager = resources.ResourceManager(ledger, model_stack_instance=ModelStack(catalog=CatalogSnapshot()))
        self.executor = HerdrFleetWorkerExecutor(self.specification, ledger=ledger, resources=manager)

    def test_worker_environment_carries_effective_profile(self):
        identity = WorkerIdentity(True, "run", "task", "attempt", "worker", "shard")
        for profile in ("balanced", "turbo"):
            with self.subTest(profile=profile):
                self.specification.profile = profile
                self.assertEqual(self.executor._worker_env(identity)["HFLOW_PROFILE"], profile)

    def test_turbo_headless_audits_at_every_depth_receive_readonly_directive(self):
        response = json.dumps({"passed": True, "decision": True, "summary": "offline audit"})
        command = [sys.executable, "-c", f"print({response!r})"]
        with patch.object(self.executor, "_build_headless_cmd", return_value=(command, {"model_family": "openai"})) as build:
            for profile in ("turbo", "balanced"):
                self.specification.profile = profile
                for depth in ("lightweight", "strict", "deep"):
                    with self.subTest(profile=profile, depth=depth):
                        verdict = self.executor.run_audit(str(self.repo), "codex", depth=depth, subject_sha=self.base)
                        self.assertTrue(verdict.passed, verdict.summary)
                        self.assertEqual(verdict.subject_sha, self.base)
                        prompt = build.call_args.args[1]
                        self.assertIn(depth, prompt)
                        self.assertIs(build.call_args.kwargs["readonly"], True)
                        if profile == "turbo":
                            self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, prompt)
                            self.assertRegex(prompt, r"(?i)只读|read[- ]only")
                            if ADAPTIVE_EXECUTOR:
                                self.assertNotRegex(prompt, FULL_FANOUT)
                            else:
                                self.assertRegex(prompt, FULL_FANOUT)
                        elif depth == "deep":
                            self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, prompt)
                            self.assertRegex(prompt, r"(?i)只读|read[- ]only")
                            self.assertNotRegex(prompt, FULL_FANOUT)
                        else:
                            self.assertNotIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, prompt)

    def test_run_audit_stops_subprocess_when_cancel_event_is_set(self):
        from concurrent.futures import CancelledError

        cancel_event = threading.Event()
        command = [sys.executable, "-c", "import time; time.sleep(30)"]
        timer = threading.Timer(0.15, cancel_event.set)
        timer.start()
        self.addCleanup(timer.cancel)
        with patch.object(self.executor, "_build_headless_cmd", return_value=(command, {"model_family": "openai"})):
            started = time.monotonic()
            with self.assertRaises(CancelledError):
                self.executor.run_audit(
                    str(self.repo), "codex", depth="strict", subject_sha=self.base, cancel_event=cancel_event,
                )
        self.assertLess(time.monotonic() - started, 5.0)
        self.assertEqual(self.executor._worktrees, {})

    def test_run_audit_stops_descendant_holding_pipe_on_cancel_and_handles_invalid_scores(self):
        from concurrent.futures import CancelledError
        from hflow.formations import _valid_score

        self.assertEqual(_valid_score(10**400), (False, None))
        self.assertEqual(_valid_score("0.9"), (False, None))
        self.assertEqual(_valid_score(True), (False, None))
        self.assertEqual(_valid_score(None), (True, None))
        self.assertEqual(_valid_score(9), (True, 9.0))

        for bad_score in ('"bad"', "true", str(10**400)):
            with self.subTest(bad_score=bad_score):
                raw = f'{{"passed": true, "decision": true, "score": {bad_score}, "summary": "malformed"}}'
                verdict = memory.parse_strict_verdict_json(
                    raw, auditor_runner="codex", model_family="openai", verify_passed=True,
                    subject_sha=self.base, run_id="r", task_id="t", attempt_id="a",
                )
                self.assertFalse(verdict.passed)
                self.assertEqual(verdict.decision, "inconclusive")

        # Leader exits quickly after spawning a sleeping child that inherits stdout.
        cancel_event = threading.Event()
        child_script = (
            "import subprocess, sys, time; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
            "time.sleep(0.05)"
        )
        command = [sys.executable, "-c", child_script]
        timer = threading.Timer(0.2, cancel_event.set)
        timer.start()
        self.addCleanup(timer.cancel)
        with patch.object(self.executor, "_build_headless_cmd", return_value=(command, {"model_family": "openai"})):
            started = time.monotonic()
            with self.assertRaises(CancelledError):
                self.executor.run_audit(
                    str(self.repo), "codex", depth="strict", subject_sha=self.base, cancel_event=cancel_event,
                )
        self.assertLess(time.monotonic() - started, 5.0)

        # Concurrent _remove_worktree calls on the same worktree only remove it once.
        wt = self.executor._materialize(str(self.repo), "hf-atomic-rm", self.base, audit=True)
        barrier = threading.Barrier(2, timeout=5)

        def remove_same():
            barrier.wait()
            self.executor._remove_worktree(wt, str(self.repo))

        with ThreadPoolExecutor(max_workers=2) as pool:
            futs = [pool.submit(remove_same), pool.submit(remove_same)]
            for fut in futs:
                fut.result(timeout=10)
        self.assertNotIn(wt, self.executor._worktrees)

    def test_audit_prompt_requires_four_quality_dimensions_and_numeric_score(self):
        for score in (0.92, 1.25):
            with self.subTest(score=score):
                response = json.dumps({"passed": True, "decision": True, "summary": "reviewed", "score": score})
                command = [sys.executable, "-c", f"print({response!r})"]
                with patch.object(self.executor, "_build_headless_cmd",
                                  return_value=(command, {"model_family": "openai"})) as build:
                    verdict = self.executor.run_audit(str(self.repo), "codex", depth="strict", subject_sha=self.base)
                self.assertTrue(verdict.passed, verdict.summary)
                self.assertEqual(verdict.score, score)
                prompt = build.call_args.args[1]
                for rubric in (
                    "four quality dimensions", "Correctness", "Code & architecture cleanliness",
                    "Edge cases & regression protection", "Test rigor", "forbid weakening/deleting tests",
                    "score (number, float from 0.0 to 1.0", "0.0..1.0", ">= 0.85", "0.70-0.84", "< 0.70",
                    "passed=false and decision=false",
                ):
                    self.assertIn(rubric, prompt)


class TurboQaTests(OfflineTestCase):
    def run_qa(self, profile, verify, audit, fix, **overrides):
        spec = self.spec(profile=profile, verify_command="offline-check", **overrides)
        audit.available_runners = ["claude"]
        return run_qa_loop(
            spec, work_dir=str(self.root), primary_runner="codex", run_verify_fn=verify,
            run_audit_fn=audit, run_fix_fn=fix, emitter=self.emitter(),
        )

    def test_turbo_verify_and_audit_overlap_and_share_one_fix_round(self):
        overlapping_checks = threading.Barrier(2, timeout=5)
        checks_met = threading.Event()
        fix = Mock()

        def verify(command, work_dir):
            if fix.called:
                return True, "fixed"
            overlapping_checks.wait()
            checks_met.set()
            return False, "broken assertion from verify"

        def audit(work_dir, runner, *, depth):
            if fix.called:
                return {"decision": "pass", "summary": "fixed"}
            overlapping_checks.wait()
            return {"decision": "fail", "summary": "audit found a regression", "defects": ["broken contract from audit"]}

        result = self.run_qa("turbo", verify, audit, fix, qa_policy={"max_fix_rounds": 2})

        self.assertTrue(checks_met.is_set(), "verify and audit never met at the round-one barrier")
        self.assertTrue(result["passed"], result)
        self.assertEqual(result["round"], 2)
        fix.assert_called_once()
        round_number, defects, feedback, _ = fix.call_args.args
        self.assertEqual(round_number, 1)
        for failure in ("broken assertion from verify", "broken contract from audit"):
            self.assertIn(failure, defects)
            self.assertIn(failure, feedback)

    def test_balanced_verify_finishes_before_audit_starts(self):
        for profile, parallel_qa in (("balanced", True), ("turbo", False)):
            with self.subTest(profile=profile, parallel_qa=parallel_qa):
                self.write_config({"turbo": {"parallel_qa": parallel_qa}})
                caller = threading.get_ident()
                order = []

                def verify(command, work_dir):
                    order.append(("verify", threading.get_ident()))
                    return True, "verified"

                def audit(work_dir, runner, *, depth):
                    order.append(("audit", threading.get_ident()))
                    return {"decision": "pass", "summary": "reviewed"}

                fix = Mock()
                result = self.run_qa(profile, verify, audit, fix, qa_policy={"max_fix_rounds": 1})
                self.assertTrue(result["passed"], result)
                self.assertEqual(order, [("verify", caller), ("audit", caller)])
                fix.assert_not_called()


def offline_runner(runner, family, *, model=None, tier="mid"):
    return RunnerProfile(
        runner, "headless", runner.partition(":")[0], model or family, family,
        quota_bucket=family, supports_readonly=True, tier=tier,
    )


def wait_for_repair_completions(futures, completion_events, **kwargs):
    completed, pending = wait_futures(futures, **kwargs)
    for future in completed:
        if not future.cancelled() and future.exception() is None:
            task = future.result().task
            if task.feedback_text and task.runner in completion_events:
                completion_events[task.runner].set()
    return completed, pending


class TurboFormationTests(GitTestCase):
    def setUp(self):
        super().setUp()
        os.environ["HFLOW_DISABLE_ADAPT_HOOKS"] = "1"
        self.ledger = Ledger(self.root / "ledger.db")
        self.worker = FakeExecutor(self.root, self.ledger)
        self.worker.available_runners = [offline_runner("codex", "openai"), offline_runner("claude", "claude")]
        self.events = self.emitter()
        self.comms = EventComms(self.ledger, self.events, hc_wakeup_fn=lambda *_: True)
        self.manager = resources.ResourceManager(self.ledger, model_stack_instance=ModelStack(catalog=CatalogSnapshot()))
        health = patch.object(self.manager, "_probe_profile_health", side_effect=lambda profile: RunnerHealth(
            profile.id, status="healthy",
        ))
        health.start()
        self.addCleanup(health.stop)

    def orchestrator(self, formation, *, profile="turbo", nodes=None, **overrides):
        settings = {"verify_command": "offline-check", "qa_policy": {"skip_audit": True}, **overrides}
        return FormationOrchestrator(
            self.spec(formation=formation, profile=profile, isolation="worktree", **settings),
            self.worker, emitter=self.events, fleet_nodes=nodes, ledger=self.ledger,
            comms=self.comms, resources=self.manager, no_viz=True,
        )

    def test_turbo_auto_dispatches_locally_and_explicit_remote_is_respected(self):
        remote = FleetNode("remote1", "remote1", online=True, available_clis=["codex"])
        local = FleetNode("local1", "local1", online=True, is_local=True, available_clis=["codex"])
        self.worker.available_runners = [offline_runner("codex", "openai")]
        for target, expected in (("auto", "local1"), ("remote1", "remote1")):
            with self.subTest(target=target):
                self.worker.spawns.clear()
                run = self.orchestrator("solo", nodes=[remote, local], fleet={
                    "target_host": target, "preferred_nodes": ["remote1"], "pinned_runner": "codex",
                })
                result = run.execute()
                self.assertTrue(result["ok"], result)
                self.assertEqual([task.node.id for task in self.worker.spawns], [expected])

        local.online = False
        self.worker.spawns.clear()
        with self.assertRaisesRegex(RuntimeError, "No eligible fleet node"):
            self.orchestrator("solo", nodes=[remote, local]).execute()
        self.assertEqual(self.worker.spawns, [])

    def test_preview_reports_profile_and_turbo_excludes_fast_slots_and_resolved_models(self):
        self.worker.available_runners = [
            offline_runner("codex:custom-fast", "openai"),
            offline_runner("build-fast", "openai"),
            offline_runner("quick-alias", "claude", model="vendor/model-fast"),
            offline_runner("codex:breakfast", "openai"),
            offline_runner("claude", "claude"),
        ]
        for profile, expected in (
            ("balanced", [profile.id for profile in self.worker.available_runners]),
            ("turbo", ["codex:breakfast", "claude"]),
        ):
            with self.subTest(profile=profile):
                preview = self.orchestrator("race", profile=profile).plan_preview()
                self.assertEqual(preview["profile"], profile)
                self.assertIs(preview["turbo"], profile == "turbo")
                self.assertEqual(preview["runners"], expected)
                self.assertEqual(preview["audit_runners"], expected)
        self.assertEqual(self.worker.spawns, [])
        self.assertEqual(self.worker.worktrees, [])

    def test_turbo_race_prepares_and_checks_five_candidates_in_parallel_in_plan_order(self):
        self.worker.available_runners.extend([
            offline_runner("agy", "gemini"), offline_runner("grok", "grok"),
            offline_runner("cursor-glm", "glm"), offline_runner("cursor-deepseek", "deepseek"),
        ])
        expected_runners = [profile.id for profile in self.worker.available_runners[:5]]
        names = [f"candidate-{index}" for index in range(1, 6)]
        prep_overlap = threading.Barrier(5, timeout=8)
        verify_overlap = threading.Barrier(5, timeout=8)
        audit_overlap = threading.Barrier(5, timeout=8)
        later_prepared = threading.Event()
        later_audit_started = threading.Event()
        later_audited = threading.Event()
        prepared_order = []
        audit_order = []
        verified = set()
        lock = threading.Lock()
        create_worktree = self.worker.create_worktree

        def prepare(repo_path, branch, **kwargs):
            prep_overlap.wait()
            if branch.startswith("hf-candidate-1-"):
                self.assertTrue(later_prepared.wait(timeout=8))
            path = create_worktree(repo_path, branch, **kwargs)
            with lock:
                prepared_order.append(branch)
            if branch.startswith("hf-candidate-2-"):
                later_prepared.set()
            return path

        def name_in(work_dir):
            return next(name for name in names if (Path(work_dir) / f"{name}.txt").is_file())

        def verify(command, work_dir, subject_sha):
            name = name_in(work_dir)
            with lock:
                first_check = name not in verified
                verified.add(name)
            if first_check:
                verify_overlap.wait()
                if name == "candidate-1":
                    self.assertTrue(later_audit_started.wait(timeout=8), "audit waited for every candidate to verify")

        def audit(work_dir, runner, subject_sha):
            name = name_in(work_dir)
            if name == "candidate-2":
                later_audit_started.set()
            audit_overlap.wait()
            if name == "candidate-1":
                self.assertTrue(later_audited.wait(timeout=8))
            with lock:
                audit_order.append(name)
            if name == "candidate-2":
                later_audited.set()

        self.worker.on_verify = verify
        self.worker.on_audit = audit
        with patch.object(self.worker, "create_worktree", side_effect=prepare):
            result = self.orchestrator("race").execute()

        self.assertTrue(result["ok"], result)
        self.assertEqual(result["outcome"], "Best")
        candidates = result["candidates"]
        self.assertEqual([candidate["name"] for candidate in candidates], names)
        self.assertEqual([candidate["runner"] for candidate in candidates], expected_runners)
        self.assertEqual(verified, set(names))
        self.assertCountEqual(audit_order, names)
        self.assertLess(audit_order.index("candidate-2"), audit_order.index("candidate-1"))
        self.assertLess(prepared_order.index(candidates[1]["branch"]), prepared_order.index(candidates[0]["branch"]))
        self.assertTrue(all(candidate["verified"] and candidate["audit"]["passed"] for candidate in candidates))

    def test_race_eliminates_below_minimum_and_ranks_by_score_defects_tier_and_reliability(self):
        self.write_config({"turbo": {"min_race_quality_score": 0.74}})
        candidates = [
            ("codex", "openai", "high", 0.81, 0.88, ["[P1] Minor issue"]),
            ("agy", "gemini", "high", 0.88, 0.88, ["[P1] Minor issue"]),
            ("claude", "claude", "high", 0.96, 0.87, []),
            ("cursor-high", "deepseek", "high", 0.97, 0.88, ["[P1] Minor issue", "[P2] Another issue"]),
            ("grok", "grok", "mid", 0.98, 0.88, ["[P1] Minor issue"]),
            ("omp", "glm", "low", 0.99, 0.73, []),
        ]
        self.worker.available_runners = [
            offline_runner(runner, family, tier=tier) for runner, family, tier, *_ in candidates
        ]
        telemetry = {runner: {"total": 3, "reliability": reliability}
                     for runner, _, _, reliability, _, _ in candidates}
        verdicts = {f"candidate-{index}.txt": {"passed": True, "decision": "pass", "summary": "reviewed",
                                                "score": score, "defects": defects}
                    for index, (*_, score, defects) in enumerate(candidates, 1)}

        def audit(work_dir, _runner, _sha):
            return next((verdict for path, verdict in verdicts.items() if (Path(work_dir) / path).is_file()), None)

        self.worker.on_audit = audit
        run = self.orchestrator("race", runners=[runner for runner, *_ in candidates])
        with patch.object(self.manager, "_model_telemetry", return_value=telemetry):
            result = run.execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["winner"]["runner"], "agy")
        self.assertEqual(result["winner"]["verified_candidates"], 5)
        self.assertEqual([candidate["runner"] for candidate in result["candidates"]],
                         [runner for runner, *_ in candidates])
        self.assertEqual([candidate["audit"]["score"] for candidate in result["candidates"]],
                         [score for *_, score, _ in candidates])
        self.assertEqual([candidate["audit"]["defects"] for candidate in result["candidates"]],
                         [defects for *_, defects in candidates])
        for candidate in result["candidates"]:
            self.assertTrue(candidate["verified"] and candidate["audit"]["passed"], candidate)
        self.assertEqual(result["candidates"][-1]["error"], "Audit quality score below minimum threshold (0.73 < 0.74)")

    def test_turbo_race_default_is_bounded_by_healthy_distinct_families(self):
        profiles = [
            offline_runner("codex", "openai"), offline_runner("codex:second", "openai"),
            offline_runner("claude", "claude"), offline_runner("agy", "gemini"),
        ]
        self.worker.available_runners = None
        run = self.orchestrator("race")
        with patch.object(run, "_candidate_ids", return_value=[profile.id for profile in profiles]), \
                patch.object(self.manager, "_profile", side_effect={profile.id: profile for profile in profiles}.get), \
                patch.object(self.manager, "_probe_profile_health", side_effect=lambda profile: RunnerHealth(
                    profile.id, status="blocked" if profile.id == "agy" else "healthy",
                )):
            selected = run._race_runners(run._runners())
        self.assertEqual(selected, ["codex", "claude"])

    def test_turbo_decompose_uses_larger_local_budget_than_balanced(self):
        self.write_config({"turbo": {"local_max_concurrent": 2}})
        local = FleetNode("local1", "local1", online=True, is_local=True, available_clis=["codex"])
        self.worker.available_runners = [offline_runner("codex", "openai")]
        for profile in ("balanced", "turbo"):
            with self.subTest(profile=profile):
                barrier = threading.Barrier(2, timeout=8)

                def wait(task, round_number):
                    if profile == "turbo":
                        barrier.wait()

                self.worker.on_wait = wait
                run = self.orchestrator("decompose", profile=profile, nodes=[local], fleet={
                    "default_max_concurrent": 1,
                }, subtasks=[{"id": name, "paths": [f"{name}.txt"]} for name in ("a", "b")])
                result = run.execute()
                self.assertTrue(result["ok"], result)
                activity = [event["event"] for event in self.events.history
                            if event["run_id"] == run.run_id and event["event"] in ("worker_spawned", "worker_completed")]
                expected = (["worker_spawned", "worker_completed"] * 2 if profile == "balanced"
                            else ["worker_spawned"] * 2 + ["worker_completed"] * 2)
                self.assertEqual(activity, expected)

    def test_decompose_cli_limit_serializes_turbo_shards_on_a_named_local_node(self):
        self.write_config({"machine_concurrency": {"local1": 24}})
        local = FleetNode("local1", "local1", online=True, is_local=True, available_clis=["codex"])
        self.worker.available_runners = [offline_runner("codex", "openai")]
        subtasks = self.root / "subtasks.json"
        subtasks.write_text(json.dumps([
            {"id": "a", "paths": ["a.txt"]}, {"id": "b", "paths": ["b.txt"]},
        ]), encoding="utf-8")
        args = cli.build_parser().parse_args([
            "decompose", "--repo", str(self.repo), "--isolation", "worktree", "--skip-audit",
            "--verify", "offline-check", "--subtasks-file", str(subtasks), "--turbo", "--max-concurrent", "0",
        ])
        spec = ExecutionSpec.from_dict(cli._run_spec(args).to_dict())
        run = FormationOrchestrator(
            spec, self.worker, emitter=self.events, fleet_nodes=[local], ledger=self.ledger,
            comms=self.comms, resources=self.manager, no_viz=True,
        )
        result = run.execute()
        self.assertTrue(result["ok"], result)
        activity = [event["event"] for event in self.events.history
                    if event["run_id"] == run.run_id and event["event"] in ("worker_spawned", "worker_completed")]
        self.assertEqual(activity, ["worker_spawned", "worker_completed"] * 2)

    def test_turbo_decompose_speculative_winner_cancels_slow_repair_and_merges_once(self):
        self.assert_speculative_winner({}, {"codex", "claude"})

    def test_turbo_decompose_speculative_winner_with_three_or_four_runners(self):
        for runners, failed_runner in (({"codex", "claude", "agy"}, None),
                                       ({"codex", "claude", "agy", "grok"}, "grok")):
            with self.subTest(fanout=len(runners)):
                self.assert_speculative_winner({"speculative_repair_runners": len(runners)}, runners, failed_runner)

    def test_turbo_decompose_repair_fanout_respects_available_slots_and_distinct_families(self):
        with self.subTest(capacity=2):
            self.assert_speculative_winner(
                {"speculative_repair_runners": 4, "local_max_concurrent": 2}, {"codex", "claude"},
            )
        with self.subTest(families=3):
            self.assert_speculative_winner(
                {"speculative_repair_runners": 4}, {"codex", "claude", "agy"},
                runner_families=(("codex", "openai"), ("claude", "claude"),
                                 ("agy", "gemini"), ("codex:stable", "openai")),
            )

    def test_speculative_repair_audits_only_the_failed_shard_against_its_own_base(self):
        run = self.orchestrator(
            "decompose", criteria=["integration only"], qa_policy={"skip_audit": False},
            subtasks=[
                {"id": "sibling", "title": "Build sibling", "description": "Other contract",
                 "paths": ["sibling.txt"], "required_checks": ["check-sibling"]},
                {"id": "shard", "title": "Build shard", "description": "Own contract",
                 "paths": ["shard.txt"], "required_checks": ["check-shard"],
                 "depends_on": ["sibling"], "runner": "codex"},
            ],
        )
        audits = []

        def wait_worker(task, _round):
            if task.task_id == "shard" and task.runner == "codex":
                return {"returncode": 1, "error": "shard failed"}

        def audit(work_dir, runner, *, depth, subject_sha, criteria, readonly, audit_scope=None):
            audits.append((subject_sha, criteria, audit_scope))
            return {"passed": True, "decision": "pass", "summary": "clean", "score": 0.91, "defects": []}

        self.worker.on_wait = wait_worker
        self.worker.run_audit = audit
        result = run.execute()

        self.assertTrue(result["ok"], result)
        winner = next(task for task in self.worker.spawns if task.feedback_text and task.runner == "claude")
        # The sibling merged before this shard started, so the run base is not the diff base.
        self.assertNotEqual(winner.base_sha, self.base)
        expected_scope = {
            "task_id": "shard", "title": "Build shard", "description": "Own contract",
            "allowed_paths": ["shard.txt"], "required_checks": ["check-shard"], "diff_base_sha": winner.base_sha,
        }
        shard_sha = next(sha for check, path, sha in self.worker.verifications
                         if check == "check-shard" and path == winner.work_dir)
        self.assertEqual(audits, [
            (shard_sha, ["check-shard"], expected_scope),
            (result["subject_sha"], ["integration only"], None),
        ])
        wins = self.ledger.list_events(run.run_id, event_types=["speculative.won"])
        self.assertEqual([(event.payload["task_id"], event.payload["winner_runner"], event.payload["winner_score"])
                          for event in wins], [("shard", "claude", 0.91)])

    def test_speculative_audit_rejects_failed_verdict_or_below_minimum_score(self):
        for passed, score, reason in (
            (False, 0.93, "Speculative repair audit failed"),
            (True, 0.69, "Speculative repair audit quality score below minimum threshold (0.69 < 0.70)"),
        ):
            with self.subTest(passed=passed, score=score):
                self.assert_speculative_quality_selection(
                    fast_score=score, fast_passes=passed, slow_score=0.94, winner="codex",
                    selection_mode="quality_gated_best", rejection=reason,
                )

    def test_quality_gated_buffers_passing_repair_until_higher_score_arrives(self):
        self.assert_speculative_quality_selection(
            fast_score=0.78, slow_score=0.92, winner="codex", selection_mode="quality_gated_best",
        )

    def test_quality_gated_merges_buffered_repair_if_sibling_fails(self):
        self.assert_speculative_quality_selection(
            fast_score=0.78, slow_score=None, winner="claude", selection_mode="quality_gated_best",
        )

    def test_quality_gated_early_win_cancels_slow_sibling(self):
        self.assert_speculative_quality_selection(
            fast_score=0.90, slow_score=0.95, winner="claude", selection_mode="quality_gated_early",
        )

    def test_best_of_all_waits_even_after_a_high_scoring_repair(self):
        self.write_config({"turbo": {"speculative_repair_mode": "best_of_all"}})
        self.assert_speculative_quality_selection(
            fast_score=0.90, slow_score=0.95, winner="codex", selection_mode="best_of_all",
        )

    def test_speculative_repairs_replace_weak_runners_and_require_fallback_check(self):
        self.write_config({"turbo": {"speculative_repair_mode": "best_of_all", "speculative_repair_runners": 4}})
        profiles = {
            "codex": offline_runner("codex", "openai", tier="high"),
            "agy": offline_runner("agy", "gemini", tier="high"),
            "claude": offline_runner("claude", "claude", tier="high"),
            "grok": offline_runner("grok", "grok", tier="low"),
            "omp": offline_runner("omp", "glm", tier="low"),
        }
        telemetry = {"codex": {"total": 3, "reliability": 0.65}, "agy": {"total": 2, "reliability": 0.20},
                     "claude": {"total": 3, "reliability": 0.64}, "grok": {"total": 3, "reliability": 0.99},
                     "omp": {"total": 3, "reliability": 0.98}}
        for failed, pool, selected, winner in (
            ("omp", list(profiles), ["codex", "agy"], "agy"),
            ("claude", list(profiles), ["codex", "agy"], "agy"),
            ("omp", ["codex", "claude", "omp"], ["omp", "codex", "claude"], "claude"),
        ):
            with self.subTest(failed=failed, pool=pool):
                self.worker.available_runners = [profiles[runner] for runner in pool]
                self.worker.spawns.clear()
                self.worker.merges.clear()
                self.worker.verifications.clear()
                self.worker.on_wait = lambda task, _: None if task.feedback_text else {
                    "returncode": 1, "error": "original shard failed",
                }

                def verify(command, work_dir, subject_sha):
                    if any(task.feedback_text and task.runner == "codex" and task.work_dir == work_dir
                           for task in self.worker.spawns):
                        return VerifyResult("fake", command, subject_sha, "fail", exit_code=1,
                                            output_tail="fallback hard check failed")
                    return None

                self.worker.on_verify = verify
                run = self.orchestrator(
                    "decompose", fleet={"default_max_concurrent": 1}, verify_command="offline-fallback",
                    qa_policy={"skip_audit": True, "enable_auto_escalation": True},
                    subtasks=[{"id": "shard", "runner": failed, "paths": ["shard.txt"], "required_checks": []}],
                )
                with patch.object(self.manager, "_model_telemetry", return_value=telemetry):
                    result = run.execute()
                self.assertTrue(result["ok"], result)
                original, *attempts = self.worker.spawns
                self.assertEqual(original.runner, failed)
                repairs = {task.runner: task for task in attempts}
                self.assertCountEqual([task.runner for task in attempts], selected)
                self.assertEqual(len({profiles[runner].model_family for runner in repairs}), len(selected))
                events = self.ledger.list_events(run.run_id, event_types=["speculative.started"])
                self.assertEqual([event.payload["runners"] for event in events], [selected])
                repair_paths = {task.work_dir for task in repairs.values()}
                self.assertCountEqual([(command, path) for command, path, _ in self.worker.verifications
                                       if path in repair_paths], [("offline-fallback", path) for path in repair_paths])
                rejected = self.ledger.get_attempt(repairs["codex"].attempt_id)
                self.assertEqual((rejected["status"], rejected["error"]), ("failed", "fallback hard check failed"))
                self.assertEqual([branch for branch, _ in self.worker.merges], [repairs[winner].branch])

    def assert_speculative_quality_selection(self, *, fast_score, slow_score, winner, selection_mode,
                                             fast_passes=True, rejection=""):
        fast, slow = "claude", "codex"
        early = selection_mode == "quality_gated_early"
        self.worker.available_runners = [
            offline_runner(slow, "openai", tier="high"), offline_runner(fast, "claude", tier="mid"),
        ]
        self.worker.spawns.clear()
        self.worker.merges.clear()
        self.worker.verifications.clear()
        self.worker.audits.clear()
        run = self.orchestrator(
            "decompose", fleet={"default_max_concurrent": 1}, qa_policy={"enable_auto_escalation": True},
            subtasks=[{"id": "shard", "runner": slow, "paths": ["shard.txt"], "required_checks": ["offline-check"]}],
        )
        slow_started = threading.Event()
        release_slow = threading.Event()
        slow_cancelled = threading.Event()
        slow_future = None
        cleanup_worker = self.worker.cleanup_worker

        def wait_worker(task, _round):
            if not task.feedback_text:
                return {"returncode": 1, "error": "original shard failed"}
            if task.runner == slow:
                slow_started.set()
                self.assertTrue(release_slow.wait(timeout=10), "slow repair was never released")
                if slow_cancelled.is_set() or slow_score is None:
                    return {"returncode": 1, "error": "slow repair stopped"}
            else:
                self.assertTrue(slow_started.wait(timeout=10), "slow repair did not launch")
            (Path(task.work_dir) / "shard.txt").write_text(task.runner, encoding="utf-8")
            self.git("add", "shard.txt", cwd=task.work_dir)
            self.git("commit", "-qm", task.runner, cwd=task.work_dir)
            return {"returncode": 0}

        def audit(work_dir, runner, subject_sha):
            # Identify the repair by its pinned check. The final integration audit is separate.
            repair = next((task for task in self.worker.spawns if task.feedback_text
                           and ("offline-check", task.work_dir, subject_sha) in self.worker.verifications), None)
            if repair is None:
                return None
            self.assertEqual(runner, slow if repair.runner == fast else fast)
            self.assertEqual(self.git("rev-parse", "HEAD", cwd=work_dir), subject_sha)
            passed, score = (fast_passes, fast_score) if repair.runner == fast else (True, slow_score)
            return {"passed": passed, "decision": "pass" if passed else "fail", "summary": "offline repair audit",
                    "score": score, "defects": []}

        def cleanup(handle, **kwargs):
            task = handle["task"]
            if task.feedback_text and task.runner == slow and not release_slow.is_set():
                slow_cancelled.set()
                release_slow.set()
            return cleanup_worker(handle, **kwargs)

        def scheduler_wait(futures, **kwargs):
            nonlocal slow_future
            if slow_future is not None:
                self.assertFalse(early, "scheduler waited for slow repair after an early win")
                self.assertFalse(slow_cancelled.is_set())
                self.assertEqual(self.worker.merges, [])
                self.assertEqual(self.ledger.list_events(run.run_id, event_types=["speculative.won"]), [])
                release_slow.set()
            done, pending = wait_futures(futures, timeout=10, **kwargs)
            self.assertTrue(done, "repair scheduler timed out")
            for future in done:
                task = future.result().task
                if task.feedback_text and task.runner == fast:
                    self.assertEqual(len(pending), 1)
                    slow_future = next(iter(pending))
            return done, pending

        self.worker.on_wait = wait_worker
        self.worker.on_audit = audit
        with patch("hflow.formations.wait_futures", side_effect=scheduler_wait), \
                patch.object(self.worker, "cleanup_worker", side_effect=cleanup):
            try:
                result = run.execute()
            finally:
                release_slow.set()
                if slow_future is not None:
                    slow_future.result(timeout=10)

        self.assertTrue(result["ok"], result)
        self.assertEqual(slow_cancelled.is_set(), early)
        repairs = {task.runner: task for task in self.worker.spawns if task.feedback_text}
        self.assertEqual(set(repairs), {fast, slow})
        self.assertEqual([branch for branch, _ in self.worker.merges], [repairs[winner].branch])
        self.assertEqual(self.git("show", f"{result['subject_sha']}:shard.txt", cwd=result["work_dir"]), winner)
        self.assertEqual(self.ledger.get_board(run.run_id).tasks[0].active_attempt_id, repairs[winner].attempt_id)
        fast_row = self.ledger.get_attempt(repairs[fast].attempt_id)
        slow_row = self.ledger.get_attempt(repairs[slow].attempt_id)
        self.assertEqual(fast_row["status"], "failed" if rejection else "completed")
        if early:
            self.assertEqual((slow_row["status"], slow_row["error"]), ("cancelled", "speculative_repair_lost"))
        else:
            self.assertEqual(slow_row["status"], "failed" if slow_score is None else "completed")

        events = self.ledger.list_events(run.run_id, event_types=[
            "speculative.audited", "speculative.rejected", "speculative.won",
        ])
        expected_types = ["speculative.audited"]
        if rejection:
            expected_types.append("speculative.rejected")
        if not early and slow_score is not None:
            expected_types.append("speculative.audited")
        self.assertEqual([event.type for event in events], [*expected_types, "speculative.won"])
        if rejection:
            self.assertIn(rejection, events[1].payload["reason"])
            self.assertEqual(events[1].payload["attempt_id"], repairs[fast].attempt_id)
        audited = [event.payload for event in events if event.type == "speculative.audited"]
        self.assertEqual([(entry["runner"], entry["auditor_runner"], entry["passed"], entry["score"],
                           entry["defects_count"]) for entry in audited],
                         [(fast, slow, fast_passes, fast_score, 0)] +
                         ([(slow, fast, True, slow_score, 0)] if len(audited) == 2 else []))
        self.assertEqual([(runner, depth, readonly) for _, runner, depth, _, _, readonly in self.worker.audits
                          if depth == "strict"], [(entry["auditor_runner"], "strict", True) for entry in audited])
        selected = events[-1].payload
        self.assertEqual((selected["winner_runner"], selected["winner_score"], selected["selection_mode"]),
                         (winner, fast_score if winner == fast else slow_score, selection_mode))

    def test_quality_gated_early_win_ignores_higher_scoring_defective_candidate(self):
        self.write_config({"turbo": {"local_max_concurrent": 4, "speculative_repair_runners": 3}})
        self.worker.available_runners = [
            offline_runner("codex", "openai", tier="high"),
            offline_runner("claude", "claude", tier="high"),
            offline_runner("agy", "gemini", tier="high"),
        ]
        slow_started = threading.Event()
        slow_cancelled = threading.Event()
        defective_done = threading.Event()
        release_slow = threading.Event()
        slow_future = None
        run = self.orchestrator(
            "decompose", fleet={"default_max_concurrent": 1},
            qa_policy={"skip_audit": False, "enable_auto_escalation": True},
            subtasks=[{"id": "shard", "runner": "codex", "paths": ["shard.txt"], "required_checks": ["offline-check"]}],
        )
        cleanup_worker = self.worker.cleanup_worker

        def wait_worker(task, _):
            if not task.feedback_text:
                return {"returncode": 1, "error": "original failure"}
            if task.runner == "agy":
                slow_started.set()
                self.assertTrue(release_slow.wait(timeout=10))
                return {"returncode": 1, "error": "cancelled"}
            self.assertTrue(slow_started.wait(timeout=10))
            if task.runner == "claude":
                self.assertTrue(defective_done.wait(timeout=10))
            (Path(task.work_dir) / "shard.txt").write_text(task.runner, encoding="utf-8")
            self.git("add", "shard.txt", cwd=task.work_dir)
            self.git("commit", "-qm", task.runner, cwd=task.work_dir)
            return {"returncode": 0}

        def audit(work_dir, _runner, subject_sha):
            repair = next((t for t in self.worker.spawns if t.feedback_text
                           and ("offline-check", t.work_dir, subject_sha) in self.worker.verifications), None)
            if repair is None:
                return None
            if repair.runner == "codex":
                return {"passed": True, "decision": "pass", "score": 0.94,
                        "defects": ["[P1] Missing edge guard"], "summary": "defect"}
            return {"passed": True, "decision": "pass", "score": 0.90, "defects": [], "summary": "clean"}

        def cleanup(handle, **kwargs):
            task = handle["task"]
            if task.feedback_text and task.runner == "agy" and not release_slow.is_set():
                slow_cancelled.set()
                release_slow.set()
            return cleanup_worker(handle, **kwargs)

        def scheduler_wait(futures, **kwargs):
            nonlocal slow_future
            done, pending = wait_futures(futures, timeout=10, **kwargs)
            for fut in done:
                task = fut.result().task
                if task.feedback_text and task.runner == "codex":
                    defective_done.set()
                if task.feedback_text and task.runner == "claude":
                    slow_future = next((f for f in pending), slow_future)
            return done, pending

        self.worker.on_wait = wait_worker
        self.worker.on_audit = audit
        with patch("hflow.formations.wait_futures", side_effect=scheduler_wait), \
                patch.object(self.worker, "cleanup_worker", side_effect=cleanup):
            try:
                result = run.execute()
            finally:
                release_slow.set()
                if slow_future is not None:
                    slow_future.result(timeout=10)
        self.assertTrue(result["ok"], result)
        self.assertTrue(slow_cancelled.is_set())
        audited = self.ledger.list_events(run.run_id, event_types=["speculative.audited"])
        codex_audit = next(event.payload for event in audited if event.payload["runner"] == "codex")
        self.assertTrue(codex_audit["passed"], codex_audit)
        self.assertEqual(codex_audit["defects_count"], 1)
        won = self.ledger.list_events(run.run_id, event_types=["speculative.won"])
        self.assertEqual(len(won), 1)
        self.assertEqual(won[0].payload["winner_runner"], "claude")
        self.assertEqual(won[0].payload["winner_score"], 0.90)
        self.assertEqual(won[0].payload["selection_mode"], "quality_gated_early")

    def test_retire_repairs_tolerates_worktree_removal_error(self):
        self.write_config({"turbo": {"local_max_concurrent": 4, "speculative_repair_runners": 2}})
        self.worker.available_runners = [
            offline_runner("codex", "openai", tier="high"),
            offline_runner("claude", "claude", tier="high"),
        ]
        removed = []

        def flaky_remove(path, repo):
            removed.append(path)
            raise RuntimeError("simulated git worktree remove failure")

        self.worker._remove_worktree = flaky_remove
        run = self.orchestrator(
            "decompose", fleet={"default_max_concurrent": 1},
            qa_policy={"skip_audit": True, "enable_auto_escalation": True},
            subtasks=[{"id": "shard", "runner": "codex", "paths": ["shard.txt"]}],
        )
        slow_cancelled = threading.Event()
        cleanup_worker = self.worker.cleanup_worker

        def wait_worker(task, _):
            if not task.feedback_text:
                return {"returncode": 1, "error": "boom"}
            if task.runner == "codex":
                slow_cancelled.wait(timeout=10)
                return {"returncode": 1, "error": "stopped"}
            return {"returncode": 0}

        def cleanup(handle, **kwargs):
            if handle["task"].feedback_text and handle["task"].runner == "codex":
                slow_cancelled.set()
            return cleanup_worker(handle, **kwargs)

        self.worker.on_wait = wait_worker
        with patch.object(self.worker, "cleanup_worker", side_effect=cleanup):
            try:
                result = run.execute()
            finally:
                slow_cancelled.set()
        self.assertTrue(result["ok"], result)
        self.assertTrue(removed)

    def test_single_runner_retry_fallback_enforces_verify_command_when_required_checks_empty(self):
        self.write_config({"turbo": {"local_max_concurrent": 1, "speculative_repair_runners": 2}})
        self.worker.available_runners = [
            offline_runner("codex", "openai", tier="high"),
            offline_runner("claude", "claude", tier="high"),
        ]
        run = self.orchestrator(
            "decompose", fleet={"default_max_concurrent": 1},
            verify_command="offline-check",
            qa_policy={"skip_audit": True, "enable_auto_escalation": True},
            subtasks=[{"id": "shard", "runner": "codex", "paths": ["shard.txt"], "required_checks": []}],
        )
        self.worker.on_wait = lambda task, _: None if task.feedback_text else {"returncode": 1, "error": "first fail"}
        result = run.execute()
        self.assertTrue(result["ok"], result)
        retry_task = next(t for t in self.worker.spawns if t.feedback_text)
        self.assertTrue(any(cmd == "offline-check" and wd == retry_task.work_dir for cmd, wd, _ in self.worker.verifications))

    def test_race_quota_failover_respects_quality_admission_pool(self):
        self.write_config({"turbo": {"race_candidates": 2, "min_quality_reliability": 0.65}})
        self.worker.available_runners = [
            offline_runner("codex", "openai", tier="high"),
            offline_runner("agy", "gemini", tier="high"),
            offline_runner("omp", "glm", tier="low"),
            offline_runner("grok", "grok", tier="mid"),
        ]
        run = self.orchestrator("race", qa_policy={"skip_audit": False, "enable_quota_failover": True})

        def wait_worker(task, _):
            if task.runner == "codex":
                return {"returncode": 1, "error": "You have reached your usage limit (quota_exhausted)"}
            return {"returncode": 0}

        self.worker.on_wait = wait_worker
        self.worker.on_audit = lambda *_: {"passed": True, "decision": "pass", "score": 0.90, "summary": "ok"}
        result = run.execute()
        self.assertTrue(result["ok"], result)
        spawned_runners = [task.runner for task in self.worker.spawns]
        self.assertIn("grok", spawned_runners)
        self.assertNotIn("omp", spawned_runners)

    def assert_speculative_winner(self, settings, expected_runners, failed_runner=None, *, runner_families=None):
        self.write_config({"turbo": {"local_max_concurrent": 4, **settings}})
        self.worker.available_runners = [
            offline_runner(runner, family) for runner, family in (runner_families or (
                ("codex", "openai"), ("claude", "claude"), ("agy", "gemini"), ("grok", "grok"),
            ))
        ]
        self.worker.spawns.clear()
        self.worker.merges.clear()
        winner = "claude"
        live_losers = expected_runners - {winner, failed_runner}
        repairs_overlap = threading.Barrier(len(expected_runners), timeout=8)
        cancelled = {runner: threading.Event() for runner in live_losers}
        finished = {runner: threading.Event() for runner in live_losers}
        earlier_failure = threading.Event()
        run = self.orchestrator("decompose", fleet={"default_max_concurrent": 1},
                                qa_policy={"skip_audit": True, "enable_auto_escalation": True},
                                subtasks=[{"id": "shard", "runner": "codex", "paths": ["shard.txt"]}])
        cleanup_worker = self.worker.cleanup_worker

        def wait(task, round_number):
            if not task.feedback_text:
                return {"returncode": 1, "error": "first shard failure"}
            self.assertEqual(task.feedback_text, "first shard failure")
            launches = self.ledger.list_events(run.run_id, event_types=["speculative.started"])
            self.assertEqual(len(launches), 1)
            self.assertCountEqual(launches[0].payload["runners"], expected_runners)
            repairs_overlap.wait()
            if task.runner == failed_runner:
                return {"returncode": 1, "error": "repair failed before the winner"}
            if task.runner == winner:
                if failed_runner is not None:
                    self.assertTrue(earlier_failure.wait(timeout=10), "the earlier repair did not fail")
            else:
                self.assertTrue(cancelled[task.runner].wait(timeout=15), f"{task.runner} was not cancelled")
                return {"returncode": 1, "error": "slow worker stopped"}

        def cleanup(handle, **kwargs):
            task = handle["task"]
            if task.feedback_text and task.runner in cancelled:
                cancelled[task.runner].set()
            return cleanup_worker(handle, **kwargs)

        def wait_for_repairs(futures, **kwargs):
            return wait_for_repair_completions(futures, {failed_runner: earlier_failure}, **kwargs)

        self.worker.on_wait = wait
        repair_worker = run._run_worker

        def run_worker(attempt, **kwargs):
            try:
                return repair_worker(attempt, **kwargs)
            finally:
                if attempt.task.feedback_text and attempt.task.runner in finished:
                    finished[attempt.task.runner].set()

        with patch("hflow.formations.wait_futures", side_effect=wait_for_repairs), \
                patch.object(self.worker, "cleanup_worker", side_effect=cleanup), \
                patch.object(run, "_run_worker", side_effect=run_worker):
            try:
                result = run.execute()
                self.assertTrue(result["ok"], result)
                self.assertTrue(all(event.is_set() for event in cancelled.values()))
            finally:
                # The scheduler can return while losing threads are releasing their write claims.
                for event in cancelled.values():
                    event.set()
                for task in self.worker.spawns:
                    if task.feedback_text and task.runner in finished:
                        self.assertTrue(finished[task.runner].wait(timeout=10))

        original, *repairs = self.worker.spawns
        self.assertEqual(original.runner, "codex")
        self.assertCountEqual([task.runner for task in repairs], expected_runners)
        accepted = next(task for task in repairs if task.runner == winner)
        self.assertEqual([branch for branch, _ in self.worker.merges], [accepted.branch])
        self.assertEqual(self.ledger.get_attempt(original.attempt_id)["status"], "failed")
        for task in repairs:
            row = self.ledger.get_attempt(task.attempt_id)
            if task.runner == winner:
                self.assertEqual(row["status"], "completed")
            elif task.runner == failed_runner:
                self.assertEqual(row["status"], "failed")
            else:
                self.assertEqual(row["status"], "cancelled")
                self.assertEqual(row["error"], "speculative_repair_lost")
        board = self.ledger.get_board(run.run_id)
        self.assertEqual(board.tasks[0].status, "accepted")
        self.assertEqual(board.tasks[0].active_attempt_id, accepted.attempt_id)
        events = self.ledger.list_events(run.run_id, event_types=["speculative.started", "speculative.won"])
        self.assertEqual([event.type for event in events], ["speculative.started", "speculative.won"])
        self.assertEqual([event.payload["task_id"] for event in events], ["shard", "shard"])
        self.assertEqual(events[1].payload["winner_runner"], winner)
        self.assertEqual(events[1].payload["loser_runner"], "codex")
        self.assertCountEqual(events[1].payload["loser_runners"], expected_runners - {winner})

    def test_turbo_decompose_retries_once_when_only_one_repair_fits(self):
        self.write_config({"turbo": {"local_max_concurrent": 1, "speculative_repair_runners": 4}})
        run = self.orchestrator("decompose", fleet={"default_max_concurrent": 1},
                                qa_policy={"skip_audit": True, "enable_auto_escalation": True},
                                subtasks=[{"id": "shard", "runner": "codex", "paths": ["shard.txt"]}])
        self.worker.on_wait = lambda task, _: None if task.feedback_text else {
            "returncode": 1, "error": "first shard failure",
        }
        result = run.execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual([task.runner for task in self.worker.spawns], ["codex", "codex"])
        self.assertEqual(self.worker.spawns[1].feedback_text, "first shard failure")
        self.assertEqual(self.ledger.list_events(run.run_id, event_types=["speculative.started"]), [])

    def test_turbo_decompose_uses_all_repair_failures_to_detect_repeated_error(self):
        self.write_config({"turbo": {"local_max_concurrent": 4, "speculative_repair_runners": 4}})
        self.worker.available_runners.extend([offline_runner("agy", "gemini"), offline_runner("grok", "grok")])
        run = self.orchestrator("decompose", fleet={"default_max_concurrent": 1},
                                qa_policy={"skip_audit": True, "enable_auto_escalation": True},
                                subtasks=[{"id": "shard", "runner": "codex", "paths": ["shard.txt"]}])
        order = ("claude", "codex", "agy", "grok")
        finished = {runner: threading.Event() for runner in order[:-1]}
        predecessor = dict(zip(order[1:], order[:-1]))
        original_error = "first shard failure"

        def wait(task, _):
            if not task.feedback_text:
                return {"returncode": 1, "error": original_error}
            launches = self.ledger.list_events(run.run_id, event_types=["speculative.started"])
            self.assertEqual(len(launches), 1)
            self.assertCountEqual(launches[0].payload["runners"], order)
            previous = predecessor.get(task.runner)
            if previous is not None:
                self.assertTrue(finished[previous].wait(timeout=8), f"{previous} did not fail before {task.runner}")
            error = original_error if task.runner == "codex" else f"different error from {task.runner}"
            return {"returncode": 1, "error": error}

        def wait_for_repairs(futures, **kwargs):
            return wait_for_repair_completions(futures, finished, **kwargs)

        self.worker.on_wait = wait
        with patch("hflow.formations.wait_futures", side_effect=wait_for_repairs):
            result = run.execute()
        self.assertFalse(result["ok"], result)
        self.assertCountEqual([task.runner for task in self.worker.spawns], ["codex", *order])
        self.assertTrue(all(self.ledger.get_attempt(task.attempt_id)["status"] == "failed"
                            for task in self.worker.spawns))
        self.assertEqual(self.ledger.get_board(run.run_id).tasks[0].status, "failed")
        self.assertEqual(self.worker.merges, [])
        events = self.ledger.list_events(run.run_id, event_types=["escalation.triggered", "speculative.won"])
        self.assertEqual([event.type for event in events], ["escalation.triggered"])
        self.assertEqual(events[0].payload["reason"], "same_shard_failure_after_retry")

    def _write_cursor_mid_high_tier_config(self, *, high_tier=None, disabled_slots=None):
        model_stack_cfg = {
            "tiers": {"high": list(high_tier or ["cursor-mid", "codex", "agy", "cursor-high", "claude"])},
            "slots": {"cursor-mid": {"tier": "mid"}},
        }
        if disabled_slots:
            model_stack_cfg["disabled_slots"] = list(disabled_slots)
        self.write_config({"model_stack": model_stack_cfg})

    def _seed_degraded_high_tier_telemetry(self):
        degraded_slots = ("cursor-high", "claude")
        healthy_slots = ("cursor-mid", "codex", "agy", "cursor-sonnet", "grok", "omp", "omp-glm", "cursor-glm")
        with patch.object(v1_driver, "cursor_agent_is_unified", return_value=False):
            for slot in degraded_slots:
                runner_id = resources._runner_id(slot)
                profile = self.manager._profile(runner_id)
                self.assertIsNotNone(profile, slot)
                for _ in range(6):
                    self.ledger.record_runner_telemetry(
                        runner_id=profile.id, ok=False, cli=profile.binary,
                        model_id=profile.model_id, model_family=profile.model_family,
                        failure_domain="runtime",
                    )
            for slot in healthy_slots:
                runner_id = resources._runner_id(slot)
                profile = self.manager._profile(runner_id)
                self.assertIsNotNone(profile, slot)
                # Give mid-tier same-family grok higher empirical reliability than cursor-mid so
                # race proves cursor-mid wins via effective high-tier promotion, not reliability alone.
                successes = 12 if slot == "grok" else 6
                for _ in range(successes):
                    self.ledger.record_runner_telemetry(
                        runner_id=profile.id, ok=True, cli=profile.binary,
                        model_id=profile.model_id, model_family=profile.model_family,
                        # Medium shards prefer cursor-mid for speed even though grok is more reliable.
                        duration_secs=10.0 if slot == "cursor-mid" else 60.0,
                    )

    def test_turbo_runners_keep_cursor_mid_first_and_demote_degraded_behind_healthy(self):
        self._write_cursor_mid_high_tier_config()
        self._seed_degraded_high_tier_telemetry()
        self.worker.available_runners = None
        present = {"cursor-agent", "codex", "claude", "agy", "grok", "omp"}
        degraded = {"cursor-high", "claude"}

        with patch("hflow.formations.shutil.which", side_effect=lambda cmd: f"/fake/{cmd}" if cmd in present else None), \
                patch.object(v1_driver, "cursor_agent_is_unified", return_value=False):
            with self.subTest(order="cursor_mid_first"):
                run = self.orchestrator("decompose", complexity="complex")
                ordered = run._runners()
                self.assertEqual(run._profiles["cursor-mid"].tier, "high")
                self.assertEqual(ordered[0], "cursor-mid")
                self.assertEqual(set(ordered[-2:]), degraded)
                self.assertTrue(degraded.isdisjoint(ordered[:-2]))
                self.assertEqual(ordered[:3], ["cursor-mid", "codex", "agy"])

            with self.subTest(order="degraded_cursor_high_listed_first_in_same_bucket"):
                self._write_cursor_mid_high_tier_config(
                    high_tier=["cursor-high", "codex", "agy", "cursor-mid", "claude"],
                )
                run = self.orchestrator("decompose", complexity="complex")
                ordered = run._runners()
                self.assertEqual(run._profiles["cursor-mid"].tier, "high")
                self.assertEqual(run._profiles["cursor-mid"].quota_bucket, "cursor")
                self.assertEqual(run._profiles["cursor-high"].quota_bucket, "cursor")
                self.assertEqual(set(ordered[-2:]), degraded)
                self.assertTrue(degraded.isdisjoint(ordered[:-2]))
                self.assertEqual(ordered[:3], ["codex", "agy", "cursor-mid"])
                self.assertLess(ordered.index("cursor-mid"), ordered.index("cursor-high"))
                self.assertLess(ordered.index("cursor-mid"), ordered.index("claude"))

    def test_turbo_decompose_picks_cursor_mid_first_and_wraps_healthy_without_degraded(self):
        self._write_cursor_mid_high_tier_config()
        self._seed_degraded_high_tier_telemetry()
        self.worker.available_runners = None
        # 5 CLIs yield 6 healthy runners + 2 degraded (cursor-high, claude) across 8 concurrent shards,
        # forcing healthy runners to wrap around while degraded runners stay at 0 shards.
        present = {"cursor-agent", "codex", "claude", "agy", "grok"}
        subtasks = [{"id": f"s{index}", "paths": [f"s{index}.txt"]} for index in range(1, 9)]
        shard_ids = {task["id"] for task in subtasks}
        degraded = {"cursor-high", "claude"}

        with patch("hflow.formations.shutil.which", side_effect=lambda cmd: f"/fake/{cmd}" if cmd in present else None), \
                patch.object(v1_driver, "cursor_agent_is_unified", return_value=False):
            for complexity in ("medium", "complex"):
                with self.subTest(complexity=complexity):
                    run = self.orchestrator(
                        "decompose", complexity=complexity, subtasks=subtasks,
                        fleet={"local_max_concurrent_override": 8},
                    )
                    result = run.execute()
                    self.assertTrue(result["ok"], result)
                    self.assertEqual(run._profiles["cursor-mid"].tier, "high")
                    self.assertEqual(len(run._active_pool), 8)
                    self.assertEqual(run._active_pool[0], "cursor-mid")
                    self.assertEqual(set(run._active_pool[-2:]), degraded)
                    picked = [
                        row["runner"] for row in self.ledger.list_attempts(result["run_id"])
                        if row["task_id"] in shard_ids
                    ]
                    self.assertEqual(len(picked), 8)
                    self.assertEqual(picked[0], "cursor-mid")
                    self.assertTrue(degraded.isdisjoint(picked), picked)
                    self.assertEqual(set(picked), set(run._active_pool[:-2]))
                    self.assertGreaterEqual(max(picked.count(runner) for runner in set(picked)), 2)

    def test_turbo_race_selects_high_tier_cursor_mid_and_excludes_degraded_runners(self):
        self._write_cursor_mid_high_tier_config()
        self._seed_degraded_high_tier_telemetry()
        self.worker.available_runners = None
        present = {"cursor-agent", "codex", "claude", "agy", "grok", "omp"}
        degraded = {"cursor-high", "claude"}

        with patch("hflow.formations.shutil.which", side_effect=lambda cmd: f"/fake/{cmd}" if cmd in present else None), \
                patch.object(v1_driver, "cursor_agent_is_unified", return_value=False):
            probe_run = self.orchestrator("race")
            pool = probe_run._runners()
            self.assertEqual(probe_run._profiles["cursor-mid"].tier, "high")
            self.assertEqual(probe_run._race_runners(pool), ["cursor-mid", "codex", "agy", "cursor-sonnet"])

            run = self.orchestrator("race")
            result = run.execute()
            self.assertTrue(result["ok"], result)
            self.assertEqual(result["outcome"], "Best")
            picked = [
                row["runner"] for row in self.ledger.list_attempts(result["run_id"])
                if row["role"] == "candidate"
            ]
            self.assertEqual(picked, ["cursor-mid", "codex", "agy", "cursor-sonnet"])
            self.assertEqual([candidate["runner"] for candidate in result["candidates"]], picked)
            self.assertEqual(picked[0], "cursor-mid")
            self.assertEqual([run._family(runner) for runner in picked], ["grok", "openai", "gemini", "claude"])
            self.assertTrue(degraded.isdisjoint(picked))
            self.assertEqual(len(self.worker.audits), len(picked))
            self.assertTrue(degraded.isdisjoint(auditor for _, auditor, *_ in self.worker.audits))

            # Even without a healthy mid-tier claude substitute, degraded high-tier claude/cursor-high stay excluded.
            self._write_cursor_mid_high_tier_config(disabled_slots=["cursor-sonnet"])
            strict_run = self.orchestrator("race")
            strict_pool = strict_run._runners()
            self.assertEqual(strict_run._race_runners(strict_pool), ["cursor-mid", "codex", "agy"])


class TurboCliTests(OfflineTestCase):
    def run_args(self, *argv):
        return ["run", "--mode", "solo", "--prompt", "offline", "--repo", str(self.root), *argv]

    def test_run_flags_parse_profile_and_per_invocation_limit(self):
        parser = cli.build_parser()
        self.write_config({"execution_profile": "turbo", "machine_concurrency": {"local1": 24, "remote1": 7}})
        for flags, requested, effective, limit in (
            (["--turbo", "--max-concurrent", "99"], "turbo", "turbo", 64),
            (["--profile", "turbo", "--max-concurrent", "9"], "turbo", "turbo", 9),
            (["--profile", "balanced", "--max-concurrent", "12"], "balanced", "balanced", 12),
            (["--profile", "auto", "--max-concurrent", "0"], "auto", "turbo", 1),
        ):
            with self.subTest(flags=flags):
                spec = cli._run_spec(parser.parse_args(self.run_args(*flags)))
                self.assertEqual(spec.profile, requested)
                self.assertEqual(spec.effective_profile(), effective)
                self.assertEqual(spec.fleet.default_max_concurrent, limit)
                self.assertEqual(spec.fleet.machine_concurrency["local"], limit)
                run = FormationOrchestrator(ExecutionSpec.from_dict(spec.to_dict()), None)
                self.assertEqual(run._machine_limit("local"), limit)
                self.assertEqual(run._machine_limit("auto"), limit)
                self.assertEqual(run._machine_limit("local1", local=True), limit)
                self.assertEqual(run._machine_limit("remote1"), 7)
        default_spec = cli._run_spec(parser.parse_args(self.run_args()))
        self.assertEqual(default_spec.fleet.default_max_concurrent, 16)
        self.assertEqual(FormationOrchestrator(default_spec, None)._machine_limit("local"), 32)

    def test_turbo_and_balanced_flags_conflict_before_dispatch(self):
        stderr = io.StringIO()
        with redirect_stderr(stderr), patch.object(cli, "Ledger") as ledger:
            status = cli.main(self.run_args("--turbo", "--profile", "balanced"))
        self.assertEqual(status, cli.EXIT_INVALID_INPUT)
        self.assertIn("--turbo", stderr.getvalue())
        self.assertIn("--profile balanced", stderr.getvalue())
        ledger.assert_not_called()

    def test_cmd_run_skips_fleet_probe_for_turbo_auto(self):
        nodes = [FleetNode("remote1", "remote1", online=True, available_clis=["codex"])]
        for profile, host, expected_nodes in (("turbo", "auto", []), ("turbo", "remote1", nodes),
                                               ("balanced", "auto", nodes)):
            with self.subTest(profile=profile, host=host), \
                    patch.object(cli, "probe_fleet", return_value=nodes) as probe, \
                    patch.object(cli, "HerdrFleetWorkerExecutor") as worker, \
                    patch.object(cli, "FormationOrchestrator") as runner, redirect_stdout(io.StringIO()):
                runner.return_value.execute.return_value = {"ok": True}
                args = cli.build_parser().parse_args(self.run_args("--profile", profile, "--host", host))
                self.assertEqual(cli.cmd_run(args), cli.EXIT_OK)
                self.assertEqual(worker.call_args.kwargs["fleet_nodes"], expected_nodes)
                self.assertEqual(runner.call_args.kwargs["fleet_nodes"], expected_nodes)
                runner.return_value.execute.assert_called_once_with()
                if expected_nodes:
                    probe.assert_called_once_with(include_local=True)
                else:
                    probe.assert_not_called()

    def test_config_cli_persists_turbo_limit_and_resets_only_profile_settings(self):
        self.write_config({"default_view": "tabs"})
        config_args = ["config", "set-profile"]
        with patch.object(config_ui.shutil, "which", return_value=None), redirect_stdout(io.StringIO()):
            self.assertEqual(cli.main([*config_args, "turbo"]), cli.EXIT_OK)
            self.assertEqual(execution_profile_config()["profile"], "turbo")
            self.assertEqual(execution_profile_config()["local_max_concurrent"], 32)
            self.assertEqual(cli.main([*config_args, "--local-max-concurrent", "47"]), cli.EXIT_OK)
            updated = config_ui.get_config_state()["execution_profile"]
            self.assertEqual((updated["profile"], updated["local_max_concurrent"]), ("turbo", 47))
            self.assertEqual(cli.main([*config_args, "--reset"]), cli.EXIT_OK)
            reset = config_ui.get_config_state()["execution_profile"]
        self.assertEqual((reset["profile"], reset["local_max_concurrent"]), ("balanced", 32))
        config = json.loads((self.hflow_home / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(config, {"default_view": "tabs"})

    def test_config_cli_round_trips_quality_gate_flags(self):
        expected = {
            "speculative_repair_mode": "best_of_all",
            "speculative_repair_min_score": 0.91,
            "min_race_quality_score": 0.72,
            "min_quality_reliability": 0.0,
        }
        with patch.object(config_ui.shutil, "which", return_value=None):
            with redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main([
                    "config", "set-profile", "turbo", "--speculative-repair-mode", "best_of_all",
                    "--speculative-repair-min-score", "0.91", "--min-race-quality-score", "0.72",
                    "--min-quality-reliability", "0.0",
                ]), cli.EXIT_OK)
            with redirect_stdout(io.StringIO()) as output:
                self.assertEqual(cli.main(["config", "show"]), cli.EXIT_OK)
        effective = execution_profile_config()
        self.assertEqual({key: effective[key] for key in expected}, expected)
        self.assertIn("[Execution profile]", output.getvalue())
        for key, value in expected.items():
            self.assertIn(f"{key}={value}", output.getvalue().split())


class TurboConfigUiTests(OfflineTestCase):
    def setUp(self):
        super().setUp()
        self.config_file = self.hflow_home / "config.json"
        discover = patch.object(config_ui.shutil, "which", return_value=None)
        discover.start()
        self.addCleanup(discover.stop)

    def mutate(self, action, payload):
        return config_ui.apply_config_mutation(action, payload, config_path=self.config_file, rules_home=self.root)

    def test_state_mutation_and_html_preserve_turbo_options_and_fixed_safeguards(self):
        self.write_config({"turbo": {"local_only": False, "allow_fast_models": True}})
        updated = {
            "profile": "turbo", "local_max_concurrent": 64, "race_candidates": 7,
            "speculative_repair_runners": 3, "speculative_repair": False,
            "speculative_repair_mode": "best_of_all", "speculative_repair_min_score": 0.91,
            "min_race_quality_score": 0.72, "min_quality_reliability": 0.66,
            "parallel_qa": False, "parallel_worktree_prep": False,
        }
        reply = self.mutate("set_execution_profile", updated)
        self.assertTrue(reply["ok"])
        effective = reply["state"]["execution_profile"]
        self.assertEqual(effective, {
            **updated, "options": ["balanced", "turbo"], "env_override": "",
            "speculative_repair_modes": ["quality_gated", "best_of_all"],
            "local_only": True, "allow_fast_models": False,
        })
        persisted = json.loads(self.config_file.read_text(encoding="utf-8"))["turbo"]
        self.assertNotIn("local_only", persisted)
        self.assertNotIn("allow_fast_models", persisted)
        with patch.dict(os.environ, {"HFLOW_PROFILE": "balanced", "HFLOW_TURBO": "1"}):
            state = config_ui.get_config_state(config_path=self.config_file, rules_home=self.root)
        self.assertEqual(state["execution_profile"], {**effective, "profile": "balanced", "env_override": "balanced"})

        token = "</script><script>unexpected</script>"
        html = config_ui.render_config_html(initial_state=reply["state"], api_token=token)
        script = html.split('<script id="bootstrap" type="application/json">', 1)[1]
        bootstrap, closing_tag, rest = script.partition("</script>")
        self.assertEqual(closing_tag, "</script>")
        self.assertTrue(rest.lstrip().startswith("<script>"))
        self.assertEqual(json.loads(bootstrap), {"state": reply["state"], "token": token})
        for label in (
            "执行性能档位（Balanced / Turbo）", "本机最大并发", "失败后竞速修补", "竞速修补路数", "并行准备工作区",
            "竞速修补胜出策略", "修补提前胜出最低分", "赛马/修补最低合格分", "竞速准入最低可靠度",
            "质量优先门禁：低档/低可靠度不入竞速、异构审计达标才胜出",
            "step:'any'",
            "local_only 固定开启", "allow_fast_models 固定关闭", "set_execution_profile", "reset_execution_profile",
        ):
            self.assertIn(label, html)

    def test_mutation_rejects_bad_inputs_without_writing_config(self):
        self.write_config({"execution_profile": "balanced"})
        initial = self.config_file.read_bytes()
        for action, field, value in (
            ("set", "local_only", False), ("set", "allow_fast_models", True),
            ("set", "profile", "overdrive"), ("set", "local_max_concurrent", 0),
            ("set", "local_max_concurrent", 65), ("set", "local_max_concurrent", True),
            ("set", "race_candidates", 1), ("set", "race_candidates", 65),
            ("set", "speculative_repair_runners", 5), ("set", "parallel_qa", "maybe"),
            ("set", "speculative_repair_mode", "fastest"),
            ("reset", "local_only", False), ("reset", "allow_fast_models", True),
        ):
            with self.subTest(action=action, field=field, value=value):
                error = "Unexpected mutation fields" if field in {"local_only", "allow_fast_models"} else field
                with self.assertRaisesRegex(ValueError, error):
                    self.mutate(f"{action}_execution_profile", {field: value})
                self.assertEqual(self.config_file.read_bytes(), initial)

    def test_quality_gate_thresholds_reject_nonfinite_out_of_range_and_boolean_values(self):
        self.write_config({"execution_profile": "turbo"})
        initial = self.config_file.read_bytes()
        for field in ("speculative_repair_min_score", "min_race_quality_score", "min_quality_reliability"):
            for value in (float("nan"), float("inf"), float("-inf"), -0.01, 1.01, True, False):
                with self.subTest(field=field, value=value):
                    with self.assertRaisesRegex(ValueError, field):
                        self.mutate("set_execution_profile", {field: value})
                    self.assertEqual(self.config_file.read_bytes(), initial)


if __name__ == "__main__":
    unittest.main()
