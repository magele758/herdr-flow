"""Offline Turbo profile contracts across the scheduler and its entry points."""

from concurrent.futures import ThreadPoolExecutor, wait as wait_futures
from contextlib import redirect_stderr, redirect_stdout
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


class NativeMultiAgentTests(OfflineTestCase):
    def test_balanced_simple_omits_directive_and_complex_is_restraint_based(self):
        directive = v1_driver.build_native_multi_agent_directive
        self.assertEqual(directive("codex", complexity="simple", profile="balanced"), "")
        complex_task = directive("codex", complexity="complex", profile="balanced")
        self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, complex_task)
        self.assertIn("2–4", complex_task)
        self.assertIn("克制原则", complex_task)

    def test_turbo_simple_prompt_includes_4_to_8_native_agents_without_restraint(self):
        directive = v1_driver.build_native_multi_agent_directive("codex", complexity="simple", profile="turbo")
        self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, directive)
        self.assertIn("4–8", directive)
        self.assertNotIn("2–4", directive)
        self.assertNotIn("克制", directive)
        with patch.dict(os.environ, {"HFLOW_INTERNAL_MULTI_AGENT": "0"}):
            self.assertEqual(v1_driver.build_native_multi_agent_directive("codex", profile="turbo"), "")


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
                        self.assertIn(f"({depth})", prompt)
                        self.assertIs(build.call_args.kwargs["readonly"], True)
                        if profile == "turbo":
                            self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, prompt)
                            self.assertIn("4–8 个只读子 Agent", prompt)
                            self.assertIn("禁止修改仓库文件", prompt)
                            self.assertNotIn("2–4", prompt)
                        elif depth == "deep":
                            self.assertIn("2–4 个只读子 Agent", prompt)
                        else:
                            self.assertNotIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, prompt)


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


def offline_runner(runner, family, *, model=None):
    return RunnerProfile(
        runner, "headless", runner.partition(":")[0], model or family, family,
        quota_bucket=family, supports_readonly=True,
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
            "parallel_qa": False, "parallel_worktree_prep": False,
        }
        reply = self.mutate("set_execution_profile", updated)
        self.assertTrue(reply["ok"])
        effective = reply["state"]["execution_profile"]
        self.assertEqual(effective, {
            **updated, "options": ["balanced", "turbo"], "env_override": "",
            "local_only": True, "allow_fast_models": False,
        })
        persisted = json.loads(self.config_file.read_text(encoding="utf-8"))["turbo"]
        self.assertNotIn("local_only", persisted)
        self.assertNotIn("allow_fast_models", persisted)
        with patch.dict(os.environ, {"HFLOW_PROFILE": "balanced", "HFLOW_TURBO": "1"}):
            state = config_ui.get_config_state(config_path=self.config_file, rules_home=self.root)
        self.assertEqual(state["execution_profile"], {**effective, "profile": "balanced", "env_override": "balanced"})

        html = config_ui.render_config_html(initial_state=reply["state"])
        bootstrap = html.split('<script id="bootstrap" type="application/json">', 1)[1].split("</script>", 1)[0]
        self.assertEqual(json.loads(bootstrap)["state"]["execution_profile"], effective)
        for label in (
            "执行性能档位（Balanced / Turbo）", "本机最大并发", "失败后竞速修补", "竞速修补路数", "并行准备工作区",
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
            ("reset", "local_only", False), ("reset", "allow_fast_models", True),
        ):
            with self.subTest(action=action, field=field, value=value):
                error = "Unexpected mutation fields" if field in {"local_only", "allow_fast_models"} else field
                with self.assertRaisesRegex(ValueError, error):
                    self.mutate(f"{action}_execution_profile", {field: value})
                self.assertEqual(self.config_file.read_bytes(), initial)


if __name__ == "__main__":
    unittest.main()
