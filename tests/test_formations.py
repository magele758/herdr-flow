"""Formation-level tests through real persistence and temporary Git repositories."""

from contextlib import contextmanager
from dataclasses import replace
import inspect
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import uuid

from hflow import adapt_hooks, adapt_observer, model_stack, ui_verify, v1_driver
from hflow.comms import EventComms
from hflow.compute_pool import ComputePool
from hflow.contracts import (
    AuditVerdict, CloseoutPolicy, ComputeRunResult, DeliveryPolicy, DeliveryResult, EventEmitter,
    ExecutionSpec, FleetNode, QaPolicy, RunnerHealth, RunnerProfile, RunnerTelemetryStats, VerifyResult,
)
from hflow.executor import HerdrFleetWorkerExecutor
from hflow.formations import FormationOrchestrator, WorkerTask, _Attempt, _HYPOTHESES, resolve_formation
from hflow.ledger import Ledger, LedgerConflictError
from hflow.memory import SharedMemory, materialize_worktree
from hflow.resources import ResourceManager, detect_quota_exhausted


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), *args], stdin=subprocess.DEVNULL, check=True, capture_output=True, text=True,
    ).stdout.strip()


class FakeExecutor:
    available_runners = ["codex", "claude", "agy"]

    def __init__(self, root, ledger):
        self.root = root
        self.ledger = ledger
        self.spawns = []
        self.worktrees = []
        self.audits = []
        self.verifications = []
        self.merges = []
        self.messages = []
        self.cleanup_calls = 0
        self.cleaned_workers = []
        self.on_spawn = None
        self.on_wait = None
        self.on_send_fix = None
        self.on_verify = None
        self.on_audit = None
        self.navigator_reply = None
        self.commit_results = True

    def spawn_worker(self, task):
        self.spawns.append(task)
        if self.on_spawn is not None:
            result = self.on_spawn(task)
            if result is not None:
                return result
        return {"task": task, "round": 1, "subject_sha": ""}

    def wait_worker(self, handle):
        task = handle["task"]
        round_idx = handle["round"]
        if task.readonly:
            return self.navigator_reply(handle) if self.navigator_reply else {"returncode": 0}
        if self.on_wait is not None:
            result = self.on_wait(task, round_idx)
            if result is not None:
                return result
        target = Path(task.work_dir) / f"{task.name}.txt"
        target.write_text(f"{task.name}:{round_idx}\n", encoding="utf-8")
        if self.commit_results:
            git(task.work_dir, "add", "--", target.name)
            git(task.work_dir, "commit", "-qm", f"{task.name} round {round_idx}")
        return {"returncode": 0, "summary": f"{task.name} summary"}

    def send_fix(self, handle, round_idx, defects, feedback_text):
        self.messages.append(("driver", round_idx, feedback_text))
        if self.on_send_fix is not None:
            result = self.on_send_fix(handle, round_idx, defects, feedback_text)
            if result is not None:
                return result
        handle["round"] = round_idx
        return handle

    def send_message(self, handle, text):
        self.messages.append((handle["task"].role, text))
        if self.navigator_reply is None:
            return False
        handle["subject_sha"] = text.split()[2]
        return True

    def run_verify(self, command, work_dir, *, subject_sha=""):
        self.verifications.append((command, work_dir, subject_sha))
        if self.on_verify is not None:
            result = self.on_verify(command, work_dir, subject_sha)
            if result is not None:
                return result
        return VerifyResult("fake", command, subject_sha, "pass", exit_code=0)

    def run_audit(self, work_dir, runner, *, depth, subject_sha="", criteria=None, readonly=True):
        self.audits.append((work_dir, runner, depth, subject_sha, criteria, readonly))
        if self.on_audit is not None:
            result = self.on_audit(work_dir, runner, subject_sha)
            if result is not None:
                return result
        return {"passed": True, "decision": "pass", "summary": "Verified review"}

    def create_worktree(self, repo_path, branch, *, source_dir, base_sha=""):
        path = materialize_worktree(repo_path, branch, base_sha, self.root / branch)
        self.worktrees.append((str(path), branch, base_sha))
        return str(path)

    def merge_branch(self, branch, work_dir):
        self.merges.append((branch, work_dir))
        git(work_dir, "merge", "--no-ff", "--no-edit", branch)
        return {"ok": True}

    def read_checkpoint(self, path):
        return json.loads(Path(path).read_text(encoding="utf-8"))

    def cleanup_worker(self, handle, *, prune_empty_worktree=False):
        self.cleaned_workers.append((handle["task"].name, handle["task"].runner, prune_empty_worktree))

    def cleanup(self):
        self.cleanup_calls += 1


class ScriptedDelivery:
    def __init__(self, *results):
        self.results = list(results)
        self.calls = []

    def deliver(self, spec, **kwargs):
        self.calls.append({"spec": spec, **kwargs})
        if not self.results:
            raise AssertionError("deliver called with no scripted result")
        return self.results.pop(0)


def install_rule_pack(test, home, **rule):
    pack = home / "rules" / "demo"
    pack.mkdir(parents=True, exist_ok=True)
    config = {"pack_id": "demo", "title": "Demo rules", "match": {"repo_names": ["repo"]}, **rule}
    (pack / "rule.json").write_text(json.dumps(config), encoding="utf-8")
    env = patch.dict(os.environ, {"HFLOW_HOME": str(home)})
    env.start()
    test.addCleanup(env.stop)


class RoutingTests(unittest.TestCase):
    def spec(self, text="", **kwargs):
        return replace(ExecutionSpec("task", "test", ".", text, ""), **kwargs)

    def test_preview_reports_matched_repo_rules_and_enriched_spec(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        (root / "repo").mkdir()
        install_rule_pack(self, root / "home", min_risk_tier="critical", default_verify_command="make check",
                          acceptance_criteria=["Docs updated"])
        orchestrator = FormationOrchestrator(self.spec("Edit docs", repo_path=str(root / "repo"), dry_run=True), None)
        plan = orchestrator.plan_preview()
        self.assertEqual(plan["matched_rules"], ["demo"])
        self.assertEqual(plan["verify_commands"], ["make check"])
        self.assertEqual(orchestrator.spec.qa_policy.risk_tier, "critical")
        self.assertEqual(orchestrator.spec.criteria, ["Docs updated"])
        other = FormationOrchestrator(self.spec("Edit docs", repo_path=str(root), dry_run=True), None)
        self.assertEqual(other.plan_preview()["matched_rules"], [])

    def test_seven_modes_in_chinese_and_english(self):
        signals = {
            "audit": ("审计 盲审 独立核实 复核 核查 争议 比对判决", ["Audit", "verify claim", "independent review", "dispute"]),
            "relay": ("接力 跨会话 续跑 交棒 交接 分阶段推进", ["RELAY", "handoff", "multi-session", "long-horizon", "migration"]),
            "race": ("赛马 多路试探 多方案 对比方案 破题 择优 比选", ["Race", "benchmark", "explore", "prototype", "multiple approaches"]),
            "pair": ("结对 高频往返 双人攻坚 死锁 疑难 瓶颈 互评 挑刺", ["pair", "deadlock", "flaky", "hard bug", "bottleneck", "ping-pong"]),
            "decompose": ("拆解 分片 多模块 并行开发", ["decompose", "shard", "multi-module"]),
            "solo": ("修改文档", ["Edit the README", "Repair a simple brace"]),
        }
        for mode, (chinese, english) in signals.items():
            for phrase in [*chinese.split(), *english]:
                with self.subTest(mode=mode, phrase=phrase):
                    result, reason = resolve_formation(self.spec(phrase))
                    self.assertEqual(result, mode)
                    self.assertRegex(reason, "[一-龥]")
        self.assertEqual(resolve_formation(self.spec(formation="auto"))[0], "solo")

    def test_priority_explicit_and_structural_signals(self):
        cases = [
            ("audit relay race pair shard", {"formation": "solo", "from_next": "next"}, ("solo", "explicit_mode")),
            ("audit relay race pair shard", {"from_next": "next", "mainline_verdict_ref": "v"}, ("relay", "从指定 Next 检查点续跑")),
            ("relay race pair shard", {"mainline_verdict_ref": "v"}, "audit"),
            ("audit relay race pair shard", {}, "audit"),
            ("relay race pair shard", {"hypotheses": [{}, {}]}, "relay"),
            ("pair shard", {"hypotheses": [{}, {}]}, "race"),
            ("pair shard", {"subtasks": [{}, {}]}, "pair"),
            ("unrelated", {"subtasks": [{}, {}]}, "decompose"),
            ("unrelated", {"paths": ["a", "b"]}, "decompose"),
            ("unrelated", {"complexity": "complex"}, "decompose"),
            ("unrelated", {"complexity": "simple", "paths": ["a"]}, "solo"),
            ("repair trace and pairing details", {}, "solo"),
        ]
        for phrase, kwargs, expected in cases:
            with self.subTest(phrase=phrase, kwargs=kwargs):
                routed = resolve_formation(self.spec(phrase, **kwargs))
                self.assertEqual(routed if isinstance(expected, tuple) else routed[0], expected)

    def test_attempt_telemetry_uses_slot_binding_for_wrapped_executors(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            codex = str(root / "bin" / "my-codex")
            cursor = str(root / "bin" / "my-cursor")
            ledger = Ledger(root / "ledger.sqlite3", root / "runs")
            stack = model_stack.ModelStack(
                config={
                    "executors": {"codex": {"bin": codex}, "cursor-agent": {"bin": cursor}},
                    "model_stack": {"slots": {
                        "codex-vision": {"cli": "codex", "policy": "track_latest"},
                        "cursor-review": {"cli": "cursor", "policy": "track_family"},
                    }},
                },
                catalog=model_stack.CatalogSnapshot(clis={
                    "cursor-agent": model_stack.CliCatalogEntry(binary=cursor, ok=True, unified=True),
                }),
                env={"HFLOW_HOME": directory},
            )
            orch = FormationOrchestrator(
                self.spec(formation="solo", repo_path=directory), None, ledger=ledger,
                resources=ResourceManager(ledger, model_stack_instance=stack),
            )
            observer = adapt_observer.InFlightObserver()
            observer.emit(adapt_observer.ObservationEvent(
                cli="codex", attempt_id="att-vision", source="jsonl", signal_kind="model_served",
                provider_reported_model="served-model", scope_id="observed-scope",
            ))
            cases = (
                ("codex-vision", codex, "codex", "track_latest", "codex", "observed-scope", "att-vision"),
                ("cursor-review", cursor, "cursor-agent", "track_family", "unified", "task-default", "att-review"),
                ("codex:requested-model", codex, "codex", "explicit", "codex", "task-default", "att-explicit"),
            )
            with patch("hflow.adapt_observer.get_global_observer", return_value=observer):
                for runner, binary, cli, policy, dialect, scope, attempt_id in cases:
                    with self.subTest(runner=runner):
                        orch._profiles[runner] = RunnerProfile(runner, "mock", binary, "requested-model", "gpt")
                        attempt = _Attempt(WorkerTask(
                            "shard", runner, directory, attempt_id=attempt_id, task_id="task-default",
                        ))
                        orch._record_attempt_telemetry(attempt, ok=True)
                        row = ledger._one(
                            "SELECT cli, model_id, policy, dialect, scope_id FROM runner_telemetry WHERE runner_id = ?",
                            (runner,),
                        )
                        self.assertIsNotNone(row)
                        self.assertEqual(tuple(row), (cli, "requested-model", policy, dialect, scope))
                        self.assertIn(
                            f"{runner}|{cli}:requested-model", ledger.summarize_runner_telemetry(group_by="slot_model"),
                        )

    def test_post_task_adapt_keeps_observations_from_overlapping_attempts(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            task = WorkerTask(
                "shard", "codex", directory, run_id="run-observed", task_id="task-observed", attempt_id="att-1",
            )
            attempts = (_Attempt(task), _Attempt(replace(task, attempt_id="att-2")))
            kinds = ("flag_deprecation", "model_missing")
            observer = adapt_observer.InFlightObserver()
            for attempt, kind in zip(attempts, kinds):
                self.assertTrue(observer.emit(adapt_observer.ObservationEvent(
                    cli="codex", slot=task.name, run_id=task.run_id, attempt_id=attempt.task.attempt_id,
                    scope_id="shared-cache-scope", signal_kind=kind, source="stderr",
                )))

            first_started = threading.Event()
            release_first = threading.Event()
            workers = []
            run_check = adapt_hooks.run_post_task_check

            def check(cli, **kwargs):
                workers.append(threading.current_thread())
                if kwargs["attempt_id"] == task.attempt_id:
                    first_started.set()
                    release_first.wait(2)
                return run_check(cli, **kwargs)

            env = {"HFLOW_HOME": directory, "HFLOW_DISABLE_ADAPT_HOOKS": "0"}
            snapshot = {"status": "snapshot_unconfirmed", "fingerprint": "", "scope_id": "shared-cache-scope"}
            with (
                patch.dict(os.environ, env),
                patch.object(adapt_observer, "get_global_observer", return_value=observer),
                patch.object(adapt_hooks, "collect_cli_fingerprint", return_value=snapshot),
                patch.object(adapt_hooks, "run_post_task_check", side_effect=check),
            ):
                orchestrator = FormationOrchestrator(self.spec(repo_path=directory), None)
                try:
                    orchestrator._schedule_post_task_adapt(attempts[0])
                    self.assertTrue(first_started.wait(1))
                    orchestrator._schedule_post_task_adapt(attempts[1])
                finally:
                    release_first.set()
                    for worker in set(workers):
                        worker.join(timeout=2)
                        self.assertFalse(worker.is_alive())

            self.assertEqual(observer.drain(), [])
            persisted = [
                (event["cli"], event["slot"], event["run_id"], event["attempt_id"], event["kind"])
                for event in adapt_hooks.list_adapt_events(hflow_home=home)
            ]
            self.assertEqual(persisted, [
                ("codex", "shard", "run-observed", "att-1", "flag_deprecation"),
                ("codex", "shard", "run-observed", "att-2", "model_missing"),
            ])


class FormationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="test-hflow-formations-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        hflow_home = self.root / "hflow-home"
        hflow_home.mkdir()
        fake_home = self.root / "user-home"
        fake_home.mkdir()
        env_updates = {
            "HFLOW_HOME": str(hflow_home),
            "HOME": str(fake_home),
            "CLAUDE_CONFIG_DIR": str(fake_home / ".claude"),
            "ANTHROPIC_MODEL": "",
            "ANTHROPIC_DEFAULT_SONNET_MODEL": "",
            "ANTHROPIC_DEFAULT_OPUS_MODEL": "",
            "ANTHROPIC_DEFAULT_HAIKU_MODEL": "",
            "HFLOW_COMPUTE_POOL": "",
            "HFLOW_VERIFY_HOST": "",
            "HFLOW_UI_HOST": "",
            "HFLOW_UI_VERIFY": "",
        }
        env_patch = patch.dict(os.environ, env_updates)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        git(self.repo, "init", "-qb", "main")
        git(self.repo, "config", "user.name", "Formation test")
        git(self.repo, "config", "user.email", "test@localhost")
        (self.repo / "README").write_text("Base\n", encoding="utf-8")
        git(self.repo, "add", "README")
        git(self.repo, "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD")
        self.db = self.root / "ledger.db"
        self.ledger = Ledger(self.db)
        self.executor = FakeExecutor(self.root, self.ledger)
        self.stream = io.StringIO()

    def spec(self, mode="solo", **kwargs):
        return replace(ExecutionSpec(
            "feature", "test", str(self.repo), "Implement feature", "Working description.",
            formation=mode, verify_command="check",
            qa_policy=QaPolicy(skip_audit=True), target_branch="main",
        ), **kwargs)

    def orchestrator(self, spec, *, executor=None, ledger=None, delivery_engine=None):
        ledger = ledger or self.ledger
        emitter = EventEmitter(json_mode=True, stream=self.stream)
        comms = EventComms(ledger, emitter, hc_wakeup_fn=lambda *_: True)
        return FormationOrchestrator(
            spec, executor or self.executor, emitter, ledger=ledger, comms=comms,
            memory=SharedMemory(ledger, comms), resources=ResourceManager(ledger),
            delivery_engine=delivery_engine,
        )

    def events(self, result, kind=None):
        return self.ledger.list_events(result["run_id"], event_types=[kind] if kind else None)

    def use_compute_pool(self, **settings):
        config = {"enabled": True, "fallback_local": False, "shard_verify": False, **settings}
        config_path = Path(os.environ["HFLOW_HOME"]) / "config.json"
        config_path.write_text(json.dumps({"compute_pool": config}), encoding="utf-8")

    @contextmanager
    def _stub_local_cli(self, binaries, *, probe_error=""):
        real_which = shutil.which

        def fake_which(cmd, *args, **kwargs):
            if cmd in binaries:
                return binaries[cmd]
            return real_which(cmd, *args, **kwargs)

        with (
            patch("hflow.resources.shutil.which", side_effect=fake_which),
            patch.object(ResourceManager, "_probe_cli", return_value=probe_error),
        ):
            yield

    def test_preview_is_pure_and_reports_admission_blockers(self):
        self.executor.available_runners = ["codex", "codex:gpt-5"]
        before = git(self.repo, "worktree", "list", "--porcelain")
        for mode in ("race", "pair", "audit"):
            with self.subTest(mode=mode):
                orchestrator = self.orchestrator(self.spec(mode, dry_run=True))
                plan = orchestrator.plan_preview()
                self.assertEqual(plan, orchestrator.execute())
                self.assertEqual(plan["mode"], mode)
                self.assertEqual(plan["isolation"], "worktree")
                self.assertEqual(plan["verify_commands"], ["check"])
                self.assertEqual(plan["closeout_mode"], "manual")
                self.assertTrue(plan["roles"])
                self.assertTrue(plan["blockers"])
        self.assertEqual(git(self.repo, "worktree", "list", "--porcelain"), before)
        self.assertEqual(self.ledger.list_runs(), [])
        self.assertEqual(self.ledger.list_runner_health(), [])
        self.assertEqual(self.executor.worktrees, [])
        self.assertEqual(self.executor.spawns, [])
        self.assertEqual(self.stream.getvalue(), "")
        no_db = self.root / "dry-run" / "ledger.db"
        with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(no_db)}):
            plan = FormationOrchestrator(self.spec(dry_run=True), self.executor).execute()
            self.assertTrue(plan["dry_run"])
        self.assertFalse(no_db.parent.exists())

    def test_manual_closeout_keeps_target_and_projects_events(self):
        result = self.orchestrator(self.spec()).execute()
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertTrue(result["ok"])
        self.assertTrue(result["closeout"]["plan_only"])
        self.assertEqual(self.ledger.get_run(result["run_id"])["status"], "awaiting_closeout")
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), self.base)
        self.assertEqual(git(self.repo, "status", "--porcelain"), "")
        self.assertEqual(self.executor.cleanup_calls, 0)
        events = {e.type: e for e in self.events(result)}
        ndjson = {e["event"]: e for e in map(json.loads, self.stream.getvalue().splitlines())}
        for kind in (
            "formation_resolved", "briefing.ready", "worker_spawned", "worker_completed",
            "qa_round_start", "verify_result", "qa_passed", "closeout_started",
            "closeout_completed", "execution_finished",
        ):
            self.assertEqual(events[kind].event_id, ndjson[kind]["event_id"])
        self.assertEqual(events["worker_completed"].subject_sha, result["subject_sha"])

    def test_opc_v2_default_applies_auto_merge_at_verified_sha(self):
        base_spec = self.spec()
        raw = {**base_spec.to_dict(), "version": "2.0"}
        del raw["closeout_policy"]
        result = self.orchestrator(ExecutionSpec.from_dict(raw)).execute()
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["closeout"]["status"], "merged")
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), result["subject_sha"])
        self.assertTrue((self.repo / "feature.txt").is_file())
        self.assertEqual(self.executor.cleanup_calls, 1)
        self.assertEqual(len(self.events(result, "merge.announced")), 1)

    def test_closeout_merges_only_pinned_snapshot_from_a_dirty_worker(self):
        self.executor.commit_results = False

        def verify(_cmd, cwd, _sha):
            (Path(cwd) / "verification-scratch").write_text("ignore", encoding="utf-8")

        self.executor.on_verify = verify
        policy = replace(self.spec().closeout_policy, mode="auto_merge")
        result = self.orchestrator(self.spec(closeout_policy=policy)).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), result["subject_sha"])
        self.assertTrue((self.repo / "feature.txt").exists())
        self.assertFalse((self.repo / "verification-scratch").exists())

    def test_repo_rules_extend_briefing_and_gate_verification(self):
        gate = 'test -f "$HFLOW_RULE_WORK_DIR/approved" || { echo rule-broken; exit 3; }'
        install_rule_pack(
            self, self.root / "home", briefing_markdown="Use the house style.", constraints=["Keep API stable"],
            acceptance_criteria=["Docs updated"], extra_verify_commands=["make lint"],
            stages={"verify": {"commands": [gate]}, "qa": {"commands": [gate]}},
        )
        spec = self.spec(qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=1))
        result = self.orchestrator(spec).execute()
        self.assertFalse(result["ok"], result)
        briefing = self.executor.spawns[0].description
        for text in ("Use the house style.", "Keep API stable", "Docs updated", "make lint"):
            self.assertIn(text, briefing)
        verify = self.events(result, "verify.finished")[-1].payload["verify"]
        self.assertEqual(verify["status"], "fail")
        self.assertIn("rule-broken", verify["output_tail"])

        def approve(task, _round):
            (Path(task.work_dir) / "approved").write_text("yes", encoding="utf-8")

        self.executor.on_wait = approve
        result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(self.events(result, "verify.finished")[-1].payload["verify"]["status"], "pass")

    def test_repeated_request_returns_persisted_result(self):
        spec = self.spec(request_id="once")
        first = self.orchestrator(spec).execute()
        second = self.orchestrator(spec).execute()
        self.assertEqual(first, second)
        self.assertEqual(len(self.executor.spawns), 1)

    def test_race_two_double_passes_pick_one_best_and_preserve_runner_up(self):
        barrier = threading.Barrier(2)

        def concurrent_wait(*_):
            barrier.wait(3)

        self.executor.on_wait = concurrent_wait

        def audit(path, _runner, _sha):
            candidate_two = (Path(path) / "candidate-2.txt").exists()
            return {"passed": True, "decision": "pass", "score": 9 if candidate_two else 3, "summary": "ranked"}

        self.executor.on_audit = audit
        spec = self.spec("race", runners=["codex", "claude"], hypotheses=[{"description": "minimal"}, {"title": "root cause"}])
        result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["rank"], "Best")
        self.assertEqual(result["winner"]["runner"], "claude")
        self.assertEqual({task.base_sha for task in self.executor.spawns}, {self.base})
        self.assertEqual({task.hypothesis for task in self.executor.spawns}, {"minimal", "root cause"})
        self.assertEqual(len({task.work_dir for task in self.executor.spawns}), 2)
        self.assertEqual(len(self.events(result, "race_winner_selected")), 1)
        self.assertEqual(self.events(result, "selection.decided")[0].payload["rank"], "Best")
        note = Path(result["winner"]["runner_up_note"]).read_text(encoding="utf-8")
        self.assertIn("minimal", note)
        self.assertIn("candidate-1 summary", note)
        self.assertIn(f"git diff {self.base}", note)
        self.assertEqual(len(self.events(result, "note.added")), 1)
        self.assertEqual([review[1] for review in self.executor.audits], ["claude", "codex"])

    def test_race_unique_pass_and_no_review_on_red_check(self):
        def check(_command, work_dir, _sha):
            if "candidate-1" in work_dir:
                return {"status": "fail", "output": "Candidate failed its hard check"}

        self.executor.on_verify = check
        result = self.orchestrator(self.spec("race", runners=["codex", "claude"])).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["rank"], "unique_pass")
        self.assertEqual(result["winner"]["runner"], "claude")
        self.assertEqual(len(self.executor.audits), 1)
        self.assertIn("No horizontal comparison", result["winner"]["reason"])

    def test_race_reuses_winner_verification_cache_in_qa(self):
        self.use_compute_pool()
        aliases = ("verify-a", "verify-b")
        nodes = [
            FleetNode(id=alias, host_alias=alias, online=True, ncpu=2,
                      mem_free_mb=16384, disk_free_mb=65536)
            for alias in aliases
        ]
        barrier = threading.Barrier(2, timeout=5)

        def remote_check(_pool, _command, _timeout, _env, _start, *, node, slot, **_kwargs):
            barrier.wait()
            return ComputeRunResult(ok=True, status="pass", host=node.host_alias, slot=slot)

        spec = self.spec("race", runners=["codex", "claude"], profile="turbo")
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=nodes), \
                patch.object(ComputePool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/work"}), \
                patch.object(ComputePool, "_execute", autospec=True, side_effect=remote_check) as remote:
            result = self.orchestrator(spec).execute()

        self.assertTrue(result["ok"], result)
        self.assertEqual(remote.call_count, 2)
        self.assertIs(remote.call_args_list[0].args[0], remote.call_args_list[1].args[0])
        self.assertCountEqual([call.kwargs["node"].host_alias for call in remote.call_args_list], aliases)
        winner_sha = result["winner"]["subject_sha"]
        winner_checks = self.ledger.list_verify_results(result["run_id"], subject_sha=winner_sha)
        self.assertEqual([(check.check_id, check.cached) for check in winner_checks], [
            ("candidate", False), ("qa", True),
        ])
        self.assertEqual(winner_checks[0].host, winner_checks[1].host)

    def test_race_all_red_and_no_check_are_never_best(self):
        for command, expected_audits in [("check", 0), ("", 2)]:
            with self.subTest(command=command):
                self.executor.on_verify = lambda *_: {"status": "fail"}
                self.executor.audits.clear()
                spec = self.spec("race", runners=["codex", "claude"], verify_command=command)
                result = self.orchestrator(spec).execute()
                self.assertFalse(result["passed"])
                self.assertEqual(result["outcome"], "no_best")
                self.assertEqual(len(self.executor.audits), expected_audits)
                self.assertEqual(self.events(result, "race_winner_selected"), [])
                self.assertEqual(self.events(result, "selection.decided")[0].payload["outcome"], "no_best")
                self.assertEqual(self.events(result, "closeout_started"), [])

    def test_race_post_audit_pins_winner_prefers_independent_family_and_can_extend_dag(self):
        spec = self.spec(
            "race", runners=["codex", "claude"], post_formations=["audit"], subtasks=[{"id": "shard"}],
        )
        result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["post_audit"]["subject_sha"], result["winner"]["subject_sha"])
        self.assertEqual(result["post_audit"]["auditor_runner"], "agy")
        self.assertEqual(result["post_audit"]["kind"], "independent_audit")
        shard = next(task for task in self.executor.spawns if task.name == "shard")
        self.assertEqual(shard.base_sha, result["winner"]["subject_sha"])
        self.assertEqual(git(result["work_dir"], "show", "HEAD:shard.txt"), "shard:1")

    def test_race_launches_five_explicit_candidates_and_defaults_to_three(self):
        five = [
            RunnerProfile(f"runner-{index}", "mock", "", "", f"family-{index}")
            for index in range(5)
        ]
        self.executor.available_runners = five
        hypotheses = [{"description": f"hypothesis-{index}"} for index in range(5)]
        runners = [profile.id for profile in five]
        result = self.orchestrator(self.spec("race", runners=runners, hypotheses=hypotheses)).execute()
        self.assertTrue(result["ok"], result)
        spawned = [task for task in self.executor.spawns if task.role == "candidate"]
        self.assertEqual(len(spawned), 5)
        self.assertEqual({task.runner for task in spawned}, set(runners))
        self.assertEqual({task.hypothesis for task in spawned}, {f"hypothesis-{index}" for index in range(5)})

        self.executor.spawns.clear()
        self.executor.available_runners = [
            RunnerProfile(f"runner-{index}", "mock", "", "", f"family-{index}")
            for index in range(6)
        ]
        fallback = self.orchestrator(self.spec("race", runners=runners, hypotheses=[])).execute()
        self.assertTrue(fallback["ok"], fallback)
        by_runners = [task for task in self.executor.spawns if task.role == "candidate"]
        self.assertEqual(len(by_runners), 5)
        self.assertEqual(
            [task.hypothesis for task in sorted(by_runners, key=lambda task: task.name)],
            list(_HYPOTHESES[:5]),
        )

        self.executor.spawns.clear()
        defaulted = self.orchestrator(self.spec("race", runners=[], hypotheses=[])).execute()
        self.assertTrue(defaulted["ok"], defaulted)
        defaults = [task for task in self.executor.spawns if task.role == "candidate"]
        self.assertEqual(len(defaults), 3)
        self.assertEqual(
            [task.hypothesis for task in sorted(defaults, key=lambda task: task.name)],
            list(_HYPOTHESES[:3]),
        )

    def test_race_requires_real_model_family_diversity(self):
        self.executor.available_runners = ["codex", "codex:gpt-5", "claude"]
        spec = self.spec("race", runners=["codex", "codex:gpt-5"])
        with self.assertRaisesRegex(ValueError, "different model families"):
            self.orchestrator(spec).execute()
        self.assertEqual(self.executor.spawns, [])
        allowed = self.orchestrator(replace(spec, allow_same_family_race=True)).execute()
        self.assertTrue(allowed["ok"], allowed)
        self.assertEqual({audit[1] for audit in self.executor.audits}, {"claude"})

    def test_relay_pause_resume_exact_sha_and_reject_second_consumer(self):
        def first_leg(task, _round):
            (Path(task.work_dir) / "partial.txt").write_text("delta", encoding="utf-8")
            return {"returncode": 0, "next_instructions": "Continue the edit", "remaining": ["ship"], "verified_delta": "one file"}

        self.executor.on_wait = first_leg
        first = self.orchestrator(self.spec("relay", max_relays=1)).execute()
        self.assertTrue(first["ok"])
        self.assertEqual(first["status"], "paused")
        self.assertEqual(self.events(first, "qa_round_start"), [])
        self.assertEqual(self.events(first, "closeout_started"), [])
        checkpoint = self.ledger.get_next_checkpoint(first["next_checkpoint_id"])
        self.assertFalse(checkpoint.done)
        self.assertEqual(checkpoint.verified_delta, "one file")
        self.assertEqual(git(self.repo, "show", f"{checkpoint.snapshot_sha}:partial.txt"), "delta")

        next_ledger = Ledger(self.db)
        next_exec = FakeExecutor(self.root, next_ledger)

        def second_leg(task, _round):
            self.assertEqual(git(task.work_dir, "rev-parse", "HEAD"), checkpoint.snapshot_sha)
            self.assertEqual(task.checkpoint["passing_tests"], ["check"])
            self.assertEqual(task.checkpoint["remaining"], ["ship"])
            self.assertIn("Continue the edit", task.description)
            return {"returncode": 0, "done": True, "completed": ["ship"]}

        next_exec.on_wait = second_leg
        spec = self.spec("auto", from_next=first["next_checkpoint_id"])
        second = self.orchestrator(spec, executor=next_exec, ledger=next_ledger).execute()
        self.assertEqual(second["status"], "awaiting_closeout")
        second_checkpoint = self.ledger.get_next_checkpoint(second["next_checkpoint_id"])
        self.assertEqual(second_checkpoint.previous_checkpoint_id, checkpoint.checkpoint_id)
        self.assertTrue(second_checkpoint.done)
        self.assertEqual(second_checkpoint.round, 2)
        self.assertEqual(second["base_sha"], checkpoint.snapshot_sha)
        self.assertEqual(len(self.events(first, "next.consumed")), 1)
        with self.assertRaisesRegex(LedgerConflictError, "already consumed"):
            self.orchestrator(spec, executor=next_exec, ledger=next_ledger).execute()
        self.assertEqual(len(next_exec.spawns), 1)

    def test_relay_resume_restores_failed_targets_for_fail_first(self):
        suite = "pytest -q tests"
        target = "tests/test_widget.py::test_behavior"
        targeted = f"pytest -q -- {target}"
        seen = []

        def verify(command, _cwd, sha):
            seen.append(command)
            if command == suite and seen.count(suite) == 1:
                return VerifyResult(
                    "fake", command, sha, "fail", exit_code=1, output_tail="AssertionError",
                    failure_domain="verify_fail", failed_targets=[target],
                )
            return VerifyResult("fake", command, sha, "pass", exit_code=0)

        self.executor.on_verify = verify
        self.executor.on_wait = lambda _task, _round: {"returncode": 0, "remaining": ["ship"]}
        first = self.orchestrator(self.spec("relay", max_relays=1, verify_command=suite)).execute()
        self.assertEqual(first["status"], "paused", first)
        checkpoint = self.ledger.get_next_checkpoint(first["next_checkpoint_id"])
        self.assertEqual(checkpoint.verify_failed_targets, [target])
        self.assertEqual(checkpoint.verify_status, "fail")
        self.assertIn("[Fail-First Targets]", checkpoint.next_instructions)
        self.assertIn(target, checkpoint.next_instructions)

        seen.clear()
        next_ledger = Ledger(self.db)
        next_exec = FakeExecutor(self.root, next_ledger)
        next_exec.on_verify = verify
        next_exec.on_wait = lambda _task, _round: {"returncode": 0, "done": True, "completed": ["ship"]}
        second = self.orchestrator(
            self.spec("auto", from_next=first["next_checkpoint_id"], verify_command=suite),
            executor=next_exec, ledger=next_ledger,
        ).execute()
        self.assertEqual(second["status"], "awaiting_closeout", second)
        self.assertEqual(seen[0], targeted)

    def test_relay_handoff_priority_and_strict_completion(self):
        def handoff(task, _round):
            file = Path(task.work_dir) / ".hflow" / "next.json"
            file.parent.mkdir()
            file.write_text(json.dumps({"done": True, "completed": ["file"]}), encoding="utf-8")
            self.ledger.append_event(
                task.run_id, "next.published", task.role, task_id=task.task_id, attempt_id=task.attempt_id,
                payload={"done": "true", "completed": ["event"], "remaining": ["continue"]},
            )
            return {"done": True, "completed": ["wait"]}

        self.executor.on_wait = handoff
        result = self.orchestrator(self.spec("relay", max_relays=1)).execute()
        checkpoint = self.ledger.get_next_checkpoint(result["next_checkpoint_id"])
        self.assertEqual(result["status"], "paused")
        self.assertEqual(checkpoint.completed, ["event"])
        self.assertNotIn(".hflow/next.json", git(self.repo, "ls-tree", "-r", "--name-only", checkpoint.snapshot_sha))

    def test_relay_uses_worker_checkpoint_file_before_wait_payload(self):
        def handoff(task, _round):
            file = Path(task.work_dir) / ".hflow" / "next.json"
            file.parent.mkdir()
            file.write_text(json.dumps({"done": True, "completed": ["file"]}), encoding="utf-8")
            return {"done": False, "completed": ["wait"]}

        self.executor.on_wait = handoff
        result = self.orchestrator(self.spec("relay", max_relays=1)).execute()
        self.assertEqual(result["status"], "awaiting_closeout")
        checkpoint = self.ledger.get_next_checkpoint(result["next_checkpoint_id"])
        self.assertEqual(checkpoint.completed, ["file"])

    def test_relay_does_not_finish_on_exit_zero_or_failed_verification(self):
        for wait_result, verification in [
            ({"returncode": 0}, "pass"),
            ({"done": True, "ok": True, "status": "READY", "branch": "topic", "work_dir": "/work"}, "pass"),
            ({"returncode": 0, "done": True}, "fail"),
        ]:
            with self.subTest(wait_result=wait_result, verification=verification):
                self.executor.on_wait = lambda *_: wait_result
                self.executor.on_verify = lambda *_: {"status": verification}
                result = self.orchestrator(self.spec("relay", max_relays=1)).execute()
                self.assertEqual(result["status"], "paused")
                self.assertFalse(self.ledger.get_next_checkpoint(result["next_checkpoint_id"]).done)
                self.assertEqual(self.events(result, "worker_completed")[0].subject_sha, result["subject_sha"])

    def test_pair_navigator_persists_replies_and_only_driver_can_write(self):
        replies = []

        def driver_wait(task, _turn):
            claims = self.ledger.list_active_claims(task.run_id)
            self.assertEqual([claim.attempt_id for claim in claims], [task.attempt_id])

        def navigator_reply(handle):
            replies.append(handle["subject_sha"])
            passed = len(replies) == 2
            return {"decision": "pass" if passed else "fail", "passed": passed,
                    "subject_sha": handle["subject_sha"], "defects": [] if passed else ["Flaky assertion"]}

        self.executor.on_wait = driver_wait
        self.executor.navigator_reply = navigator_reply
        spec = self.spec("pair", runners=["codex"], max_pair_cycles=4)
        result = self.orchestrator(spec).execute()
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertEqual(len(set(replies)), 2)
        mentions = self.events(result, "mention.sent")
        self.assertEqual([(e.actor, e.to) for e in mentions], [("driver", "navigator"), ("navigator", "driver")] * 2)
        self.assertEqual(mentions[1].in_reply_to, mentions[0].event_id)
        self.assertEqual([e.payload["decision"] for e in self.events(result, "pair_turn")], ["fail", "pass"])
        roles = [(task.role, task.runner, task.readonly) for task in self.executor.spawns]
        self.assertEqual(roles, [("driver", "codex", False), ("navigator", "claude", True)])
        self.assertEqual(self.executor.audits, [])
        self.assertEqual(self.ledger.list_active_claims(result["run_id"]), [])

    def test_pair_fuses_identical_fingerprint_and_persists_disagreement(self):
        self.executor.on_audit = lambda *_: {
            "passed": False, "decision": "fail", "summary": "Same unresolved defect",
            "error_fingerprint": "consistent-defect", "defects": ["Unfixed bug"],
        }
        result = self.orchestrator(self.spec("pair", max_pair_cycles=6)).execute()
        self.assertEqual((result["status"], result["reason"], result["detail"]), ("blocked", "pair_deadlock", "same_error_twice"))
        events = self.events(result, "pair_turn")
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0].payload["error_fingerprint"], events[1].payload["error_fingerprint"])
        checkpoint = self.ledger.get_next_checkpoint(result["next_checkpoint_id"])
        self.assertIn("Unfixed bug", checkpoint.failed_dead_ends)
        self.assertIn("Same unresolved defect", checkpoint.remaining[0])
        self.assertEqual(checkpoint.snapshot_sha, events[-1].subject_sha)
        self.assertFalse(checkpoint.done)
        self.assertEqual(self.events(result, "qa_round_start"), [])

    def test_pair_timeout_does_not_wait_for_executor_to_finish(self):
        reached = threading.Event()
        release = threading.Event()
        wait_exited = threading.Event()
        block_secs = 10.0
        self.addCleanup(release.set)

        def wait_for_release(*_):
            reached.set()
            try:
                release.wait(block_secs)
            finally:
                wait_exited.set()
            return {"returncode": 0}

        self.executor.on_wait = wait_for_release
        orch = self.orchestrator(self.spec("pair", pair_timeout_secs=0.5))
        orch.no_viz = True
        try:
            started = time.monotonic()
            result = orch.execute()
            elapsed = time.monotonic() - started
            self.assertTrue(reached.is_set())
            self.assertFalse(
                wait_exited.is_set(),
                f"pair timeout waited for blocked executor (elapsed={elapsed:.3f}s)",
            )
            self.assertLess(elapsed, block_secs / 2, f"pair timeout took {elapsed:.3f}s")
        finally:
            release.set()
        self.assertTrue(wait_exited.wait(5.0))
        self.assertEqual((result["status"], result["detail"]), ("blocked", "pair_timeout"))
        self.assertEqual(result["subject_sha"], self.base)

    @staticmethod
    def dag():
        return [
            {"id": "a", "paths": ["a.txt"], "required_checks": ["check a"]},
            {"id": "b", "paths": ["b.txt"], "requiredChecks": ["check b"]},
            {"id": "c", "depends_on": ["a", "b"], "paths": ["c.txt"]},
            {"id": "d", "depends_on": ["c"], "paths": ["d.txt"]},
        ]

    def test_decompose_three_layers_unlock_only_after_verified_integration(self):
        barrier = threading.Barrier(2)

        def check_dependencies(task, _round):
            if task.name in {"a", "b"}:
                barrier.wait(3)
            if task.name in {"c", "d"}:
                self.assertEqual(git(task.work_dir, "show", "HEAD:a.txt"), "a:1")
                self.assertEqual(git(task.work_dir, "show", "HEAD:b.txt"), "b:1")
            if task.name == "d":
                self.assertEqual(git(task.work_dir, "show", "HEAD:c.txt"), "c:1")

        self.executor.on_wait = check_dependencies
        result = self.orchestrator(self.spec("decompose", subtasks=self.dag())).execute()
        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertEqual({part["status"] for part in result["tasks"]}, {"accepted"})
        accepted = [e.task_id for e in self.events(result, "board.updated") if e.payload.get("status") == "accepted"]
        self.assertEqual(set(accepted[:2]), {"a", "b"})
        self.assertEqual(accepted[2:], ["c", "d"])
        projected = [e for e in map(json.loads, self.stream.getvalue().splitlines()) if e["event"] == "worker_completed"]
        self.assertEqual({e["taskId"] for e in projected}, {"feature"})
        self.assertEqual({e["task_id"] for e in projected}, {"a", "b", "c", "d"})
        self.assertEqual({cmd for cmd, *_ in self.executor.verifications}, {"check a", "check b", "check"})
        self.assertEqual(len(self.executor.merges), 4)
        self.assertEqual(git(result["work_dir"], "show", "HEAD:d.txt"), "d:1")

    def test_decompose_streaming_pipeline_unblocks_downstream_without_waiting_for_slow_sibling(self):
        child_started = threading.Event()
        subtasks = [
            {"id": "fast_a", "paths": ["fast_a.txt"], "required_checks": ["check fast_a"]},
            {"id": "slow_b", "paths": ["slow_b.txt"]},
            {"id": "child_a", "depends_on": ["fast_a"], "paths": ["child_a.txt"]},
        ]

        def on_wait(task, _round):
            if task.name == "child_a":
                self.assertEqual(git(task.work_dir, "show", "HEAD:fast_a.txt"), "fast_a:1")
                child_started.set()
            elif task.name == "slow_b":
                # Proves child_a starts while slow_b is still running (no wave-barrier stall).
                self.assertTrue(child_started.wait(5), "child_a was blocked behind unrelated slow_b")

        self.executor.on_wait = on_wait
        result = self.orchestrator(self.spec("decompose", subtasks=subtasks)).execute()
        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertTrue(child_started.is_set())
        self.assertEqual({part["status"] for part in result["tasks"]}, {"accepted"})
        self.assertEqual(git(result["work_dir"], "show", "HEAD:child_a.txt"), "child_a:1")
        self.assertEqual(git(result["work_dir"], "show", "HEAD:slow_b.txt"), "slow_b:1")

    def test_decompose_upstream_handoff_injects_changed_files_notes_and_peer_scopes(self):
        captured_desc: dict[str, str] = {}
        orch = self.orchestrator(self.spec("decompose", subtasks=self.dag()[:3]))

        def on_wait(task, _round):
            captured_desc[task.name] = task.description
            if task.name == "a":
                note = orch.ledger.save_note(
                    task.run_id, task.task_id, task.attempt_id, "worker",
                    "Exported helper foo() in a.txt for downstream c",
                )
                orch.ledger.append_event(
                    task.run_id, "note.added", "worker",
                    task_id=task.task_id, attempt_id=task.attempt_id,
                    payload_ref=note["path"], payload={"note_id": note["note_id"]},
                )

        self.executor.on_wait = on_wait
        result = orch.execute()
        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertIn("a.txt", captured_desc["c"])
        self.assertIn("Exported helper foo() in a.txt for downstream c", captured_desc["c"])
        self.assertIn("并发协作边界", captured_desc["a"])
        self.assertIn("b(b.txt)", captured_desc["a"])

    def test_decompose_parallel_retries_run_concurrently(self):
        retry_barrier = threading.Barrier(2)
        seen_checks: dict[str, int] = {}
        seen_lock = threading.Lock()
        subtasks = [
            {"id": "a", "paths": ["a.txt"], "required_checks": ["check a"]},
            {"id": "b", "paths": ["b.txt"], "required_checks": ["check b"]},
        ]

        def on_verify(command, _cwd, _sha):
            if command in ("check a", "check b"):
                with seen_lock:
                    count = seen_checks.get(command, 0) + 1
                    seen_checks[command] = count
                if count == 1:
                    return {"status": "fail", "output": f"transient failure for {command}"}
            return {"status": "pass", "output": "ok"}

        def on_wait(task, _round):
            if task.feedback_text:
                retry_barrier.wait(5)

        self.executor.on_verify = on_verify
        self.executor.on_wait = on_wait
        result = self.orchestrator(self.spec("decompose", subtasks=subtasks)).execute()
        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertEqual(sum(t.name == "a" for t in self.executor.spawns), 2)
        self.assertEqual(sum(t.name == "b" for t in self.executor.spawns), 2)
        self.assertEqual({part["status"] for part in result["tasks"]}, {"accepted"})

    def test_decompose_shares_compute_slots_across_checks_qa_and_ui(self):
        self.use_compute_pool(verify_cache_enabled=False)
        aliases = ("verify-a", "verify-b", "verify-c")
        nodes = [
            FleetNode(id=alias, host_alias=alias, online=True, ncpu=2,
                      mem_free_mb=16384, disk_free_mb=65536)
            for alias in aliases
        ]
        barrier = threading.Barrier(len(aliases), timeout=5)
        ui_checks = []

        def remote_check(_pool, command, _timeout, _env, _start, *, node, slot, **_kwargs):
            if command != "check":
                barrier.wait()
            return ComputeRunResult(ok=True, status="pass", host=node.host_alias, slot=slot)

        production = ui_verify.run_ui_verification

        def verify_ui(*args, **kwargs):
            bound = inspect.signature(production).bind_partial(*args, **kwargs)
            ui_checks.append((bound.arguments["compute_pool"], bound.arguments["subject_sha"]))
            return ui_verify.UiVerifyRunResult()

        subtasks = [{"id": name, "paths": [f"{name}.txt"], "required_checks": [f"check {name}"]}
                    for name in ("a", "b", "c")]
        spec = self.spec("decompose", subtasks=subtasks)
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=nodes) as probe, \
                patch.object(ComputePool, "sync_workspace", return_value={"ok": True, "remote_dir": "~/work"}), \
                patch.object(ComputePool, "_execute", autospec=True, side_effect=remote_check) as remote, \
                patch.object(ui_verify, "run_ui_verification", verify_ui):
            result = self.orchestrator(spec).execute()

        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertEqual({part["status"] for part in result["tasks"]}, {"accepted"})
        self.assertEqual(remote.call_count, 4)
        shard_hosts = [call.kwargs["node"].host_alias for call in remote.call_args_list[:3]]
        self.assertCountEqual(shard_hosts, aliases)
        self.assertEqual(remote.call_args.args[1], "check")
        pool = remote.call_args.args[0]
        self.assertTrue(all(call.args[0] is pool for call in remote.call_args_list))
        self.assertEqual(ui_checks, [(pool, result["subject_sha"])])
        self.assertTrue(all(node.active_slots == 0 for node in pool.list_nodes()))
        probe.assert_called_once_with(include_local=False)
        self.assertEqual(self.executor.verifications, [])

    def test_repair_feedback_targets_and_reruns_fail_first_before_the_full_suite(self):
        suite = "pytest -q tests"
        smoke = "pytest -q smoke"
        target = "tests/test_widget.py::test_behavior"
        targeted = f"pytest -q -- {target}"
        cases = (("solo", "worktree"), ("decompose", "worktree"), ("decompose", "shared"))
        for mode, isolation in cases:
            for target_passes in (False, True):
                with self.subTest(mode=mode, isolation=isolation, target_passes=target_passes):
                    executor = FakeExecutor(self.root, self.ledger)
                    suites = 0
                    deliveries = 0

                    def verify(command, _cwd, sha):
                        nonlocal suites
                        if command == suite:
                            suites += 1
                        if (command == suite and suites == 1) or (command == targeted and not target_passes):
                            return VerifyResult(
                                "fake", command, sha, "fail", exit_code=1, output_tail="AssertionError",
                                failure_domain="verify_fail", failed_targets=[target],
                            )
                        return VerifyResult("fake", command, sha, "pass", exit_code=0)

                    def deliver(task, _round_idx):
                        nonlocal deliveries
                        deliveries += 1
                        filename = f"{task.name}.txt"
                        (Path(task.work_dir) / filename).write_text(
                            f"{task.attempt_id}:{deliveries}\n", encoding="utf-8",
                        )
                        git(task.work_dir, "add", "--", filename)
                        git(task.work_dir, "commit", "-qm", f"delivery {deliveries}")
                        return {"returncode": 0}

                    executor.on_verify = verify
                    executor.on_wait = deliver
                    is_shard = mode == "decompose"
                    spec = self.spec(
                        mode, isolation=isolation, profile="balanced", task_id=f"{mode}-{isolation}-{target_passes}",
                        verify_command="check" if is_shard else suite,
                        subtasks=[{
                            "id": "fixable", "paths": ["fixable.txt"], "required_checks": [smoke, suite],
                        }] if is_shard else [],
                        qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=2),
                    )
                    result = self.orchestrator(spec, executor=executor).execute()

                    self.assertEqual(result["ok"], target_passes, result)
                    expected_commands = ([smoke, suite, smoke, targeted] if is_shard else [suite, targeted])
                    if target_passes:
                        expected_commands.extend([smoke, suite, "check"] if is_shard else [suite])
                    self.assertEqual([call[0] for call in executor.verifications], expected_commands)
                    feedback = executor.spawns[1].feedback_text if is_shard else executor.messages[0][2]
                    self.assertIn("[Fail-First Targets]", feedback)
                    self.assertIn(target, feedback)
                    suite_shas = [sha for command, _work_dir, sha in executor.verifications if command == suite]
                    target_sha = next(sha for command, _work_dir, sha in executor.verifications if command == targeted)
                    self.assertNotEqual(suite_shas[0], target_sha)
                    if target_passes:
                        self.assertEqual(suite_shas[1], target_sha)

    def test_stale_fail_first_selector_falls_through_to_full_suite_and_ignores_changed_command(self):
        suite = "pytest -q tests"
        target = "tests/test_widget.py::test_deleted_name"
        targeted = f"pytest -q -- {target}"
        executor = FakeExecutor(self.root, self.ledger)
        suites = 0
        deliveries = 0

        def verify(command, _cwd, sha):
            nonlocal suites
            if command == suite:
                suites += 1
                if suites == 1:
                    return VerifyResult(
                        "fake", command, sha, "fail", exit_code=1, output_tail="AssertionError",
                        failure_domain="verify_fail", failed_targets=[target],
                    )
                return VerifyResult("fake", command, sha, "pass", exit_code=0)
            if command == targeted:
                return VerifyResult(
                    "fake", command, sha, "fail", exit_code=4,
                    output_tail="ERROR: file or directory not found: tests/test_widget.py::test_deleted_name",
                    failure_domain="verify_fail",
                )
            return VerifyResult("fake", command, sha, "pass", exit_code=0)

        def deliver(task, _round_idx):
            nonlocal deliveries
            deliveries += 1
            (Path(task.work_dir) / "fix.txt").write_text(f"d{deliveries}\n", encoding="utf-8")
            git(task.work_dir, "add", "--", "fix.txt")
            git(task.work_dir, "commit", "-qm", f"delivery {deliveries}")
            return {"returncode": 0}

        executor.on_verify = verify
        executor.on_wait = deliver
        spec = self.spec(
            "solo", isolation="worktree", profile="balanced", task_id="stale-fail-first",
            verify_command=suite, qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=2),
        )
        result = self.orchestrator(spec, executor=executor).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual([call[0] for call in executor.verifications], [suite, targeted, suite])

        # Also confirm _rerun_failed_targets skips stale targets when the verify command changed,
        # while allowing multi-round shrinking fail-first retries on the same configured suite.
        orch = self.orchestrator(spec, executor=executor)
        prev_changed = VerifyResult(
            "default", "pytest -q old_suite", "aaa", "fail", exit_code=1,
            failure_domain="verify_fail", failed_targets=[target],
        )
        dummy = type("Attempt", (), {"cancelled": lambda self: False})()
        self.assertIsNone(orch._rerun_failed_targets(dummy, suite, prev_changed, check_id="default"))

        # Decompose repair: stale deleted selector must fall through to full suite and pass.
        dec_exec = FakeExecutor(self.root, self.ledger)
        dec_suites = 0
        dec_deliveries = 0

        def dec_verify(command, _cwd, sha):
            nonlocal dec_suites
            if command == suite:
                dec_suites += 1
                if dec_suites == 1:
                    return VerifyResult(
                        "shard-1", command, sha, "fail", exit_code=1, output_tail="AssertionError",
                        failure_domain="verify_fail", failed_targets=[target],
                    )
                return VerifyResult("shard-1", command, sha, "pass", exit_code=0)
            if command == targeted:
                return VerifyResult(
                    "shard-1-fail-first", command, sha, "fail", exit_code=4,
                    output_tail="ERROR: file or directory not found: tests/test_widget.py::test_deleted_name",
                    failure_domain="verify_fail",
                )
            return VerifyResult("fake", command, sha, "pass", exit_code=0)

        def dec_deliver(task, _round_idx):
            nonlocal dec_deliveries
            dec_deliveries += 1
            (Path(task.work_dir) / "fix.txt").write_text(f"d{dec_deliveries}\n", encoding="utf-8")
            git(task.work_dir, "add", "--", "fix.txt")
            git(task.work_dir, "commit", "-qm", f"dec delivery {dec_deliveries}")
            return {"returncode": 0}

        dec_exec.on_verify = dec_verify
        dec_exec.on_wait = dec_deliver
        dec_spec = self.spec(
            "decompose", isolation="worktree", profile="balanced", task_id="stale-fail-first-decompose",
            verify_command="check",
            subtasks=[{"id": "s1", "paths": ["fix.txt"], "required_checks": [suite]}],
            qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=2),
        )
        dec_res = self.orchestrator(dec_spec, executor=dec_exec).execute()
        self.assertTrue(dec_res["ok"], dec_res)
        self.assertEqual([call[0] for call in dec_exec.verifications], [suite, targeted, suite, "check"])

        # Multi-round shrinking fail-first targets (round 1 fails [a, b] -> round 2 targeted [a, b] fails [b]
        # -> round 3 still runs targeted [b] before full suite!).
        t_a = "tests/test_widget.py::test_a"
        t_b = "tests/test_widget.py::test_b"
        targeted_ab = f"pytest -q -- {t_a} {t_b}"
        targeted_b = f"pytest -q -- {t_b}"
        multi_exec = FakeExecutor(self.root, self.ledger)
        multi_suites = 0
        multi_deliveries = 0

        def multi_verify(command, _cwd, sha):
            nonlocal multi_suites
            if command == suite:
                multi_suites += 1
                if multi_suites == 1:
                    return VerifyResult(
                        "default", command, sha, "fail", exit_code=1, output_tail="AssertionError",
                        failure_domain="verify_fail", failed_targets=[t_a, t_b],
                    )
                return VerifyResult("default", command, sha, "pass", exit_code=0)
            if command == targeted_ab:
                return VerifyResult(
                    "default-fail-first", command, sha, "fail", exit_code=1, output_tail="AssertionError",
                    failure_domain="verify_fail", failed_targets=[t_b],
                )
            return VerifyResult("default-fail-first", command, sha, "pass", exit_code=0)

        def multi_deliver(task, _round_idx):
            nonlocal multi_deliveries
            multi_deliveries += 1
            (Path(task.work_dir) / "fix.txt").write_text(f"m{multi_deliveries}\n", encoding="utf-8")
            git(task.work_dir, "add", "--", "fix.txt")
            git(task.work_dir, "commit", "-qm", f"multi delivery {multi_deliveries}")
            return {"returncode": 0}

        multi_exec.on_verify = multi_verify
        multi_exec.on_wait = multi_deliver
        multi_spec = self.spec(
            "solo", isolation="worktree", profile="balanced", task_id="multi-round-fail-first",
            verify_command=suite, qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=3),
        )
        multi_res = self.orchestrator(multi_spec, executor=multi_exec).execute()
        self.assertTrue(multi_res["ok"], multi_res)
        self.assertEqual([call[0] for call in multi_exec.verifications], [suite, targeted_ab, targeted_b, suite])

        # Changing the pytest suite directory must reject stale fail-first targets from the old directory,
        # while shrinking unittest retries with PYTHONPATH expansion must continue to match.
        from hflow.formations import _command_matches_previous_fail_first
        from hflow.compute_pool import build_rerun_command

        prev_old_dir = VerifyResult(
            "default-fail-first",
            "pytest -q -- tests_old/test_a.py::test_x",
            "aaa",
            "fail",
            exit_code=1,
            failed_targets=["tests_old/test_a.py::test_x"],
        )
        new_targeted = build_rerun_command("pytest -q tests_new", prev_old_dir.failed_targets)
        self.assertFalse(_command_matches_previous_fail_first("pytest -q tests_new", prev_old_dir, new_targeted))
        old_targeted = build_rerun_command("pytest -q tests_old", prev_old_dir.failed_targets)
        self.assertTrue(_command_matches_previous_fail_first("pytest -q tests_old", prev_old_dir, old_targeted))
        # Leading dot/parent dirs must not collapse to 'tests', and exact node selectors must still match.
        from hflow.compute_pool import targets_within_command_scope
        self.assertFalse(targets_within_command_scope("pytest -q .tests", ["tests/test_a.py::test_x"]))
        self.assertFalse(targets_within_command_scope("pytest -q ../tests", ["tests/test_a.py::test_x"]))
        self.assertTrue(targets_within_command_scope("pytest -q tests/test_a.py::test_x", ["tests/test_a.py::test_x"]))
        self.assertTrue(targets_within_command_scope("pytest -q tests/test_a.py::test_x", ["tests/test_a.py::test_x[p1]"]))
        self.assertFalse(targets_within_command_scope("pytest -q tests/test_a.py::test_x", ["tests/test_a.py::test_y"]))

        ut_cmd = "python3 -m unittest discover -s tests"
        ut_prev_cmd = build_rerun_command(ut_cmd, ["test_a.A.test_a", "test_a.A.test_b"])
        ut_prev = VerifyResult(
            "default-fail-first", ut_prev_cmd, "aaa", "fail", exit_code=1,
            failed_targets=["test_a.A.test_b"],
        )
        ut_next = build_rerun_command(ut_cmd, ut_prev.failed_targets)
        self.assertTrue(_command_matches_previous_fail_first(ut_cmd, ut_prev, ut_next))

    def test_pair_remote_outage_does_not_penalize_the_driver(self):
        def verify(command, _cwd, sha):
            return VerifyResult(
                "pair", command, sha, "error", failure_domain="remote_env_error", output_tail="ssh down",
            )

        self.executor.on_verify = verify
        result = self.orchestrator(self.spec("pair", max_pair_cycles=2)).execute()
        self.assertEqual(result.get("failure_domain"), "remote_env_error", result)
        rows = self.ledger._all("SELECT role, ok, failure_domain FROM runner_telemetry", ())
        self.assertFalse([dict(row) for row in rows if not row["ok"]])

    def test_remote_environment_error_stops_code_repair(self):
        self.use_compute_pool()
        for mode, isolation in (("solo", "worktree"), ("decompose", "worktree"), ("decompose", "shared")):
            with self.subTest(mode=mode, isolation=isolation):
                executor = FakeExecutor(self.root, self.ledger)
                spec = self.spec(
                    mode, isolation=isolation, profile="balanced", task_id=f"blocked-{mode}-{isolation}",
                    subtasks=[{
                        "id": "broken-host", "paths": ["broken-host.txt"], "required_checks": ["check"],
                    }] if mode == "decompose" else [],
                )
                with patch("hflow.compute_pool.fleet.probe_fleet", return_value=[]):
                    result = self.orchestrator(spec, executor=executor).execute()

                self.assertFalse(result["ok"], result)
                self.assertEqual(result["failure_domain"], "remote_env_error")
                self.assertEqual(len(executor.spawns), 1)
                self.assertEqual(executor.messages, [])
                self.assertEqual(executor.verifications, [])
                checks = self.ledger.list_verify_results(result["run_id"])
                self.assertEqual([(check.status, check.failure_domain) for check in checks], [
                    ("error", "remote_env_error"),
                ])
                reason = result["reason"] if mode == "solo" else result["failed_tasks"]["broken-host"]
                self.assertRegex(reason, r"(?i)remote_env_error|infrastructure")
                self.assertEqual(self.events(result, "qa_fix_dispatched"), [])
                self.assertEqual(self.events(result, "closeout_started"), [])

    def test_last_uncommitted_shard_can_lose_to_a_verified_heterogeneous_hedge(self):
        subtasks = [
            {"id": name, "paths": [name + ".txt"], "runner": "codex", "required_checks": [name + "-check"]}
            for name in ("slow", "a", "b", "c")
        ]
        run = self.orchestrator(self.spec(
            "decompose", isolation="worktree", subtasks=subtasks, qa_policy=QaPolicy(skip_audit=False),
        ))
        cancelled = threading.Event()
        scopes = []

        def wait(task, _round):
            if task.name == "slow" and task.runner == "codex":
                if not cancelled.wait(10):
                    return {"ok": False, "error": "hedge never retired original"}
                return {"ok": False, "error": "cancelled"}

        def cleanup(handle, **kwargs):
            task = handle["task"]
            if task.name == "slow" and task.runner == "codex":
                cancelled.set()

        def audit(work_dir, runner, *, audit_scope=None, **kwargs):
            if audit_scope:
                scopes.append(audit_scope)
            return {"passed": True, "decision": "pass", "score": 0.95}

        self.executor.on_wait = wait
        self.executor.cleanup_worker = cleanup
        self.executor.run_audit = audit
        with patch.dict(os.environ, {"HFLOW_STRAGGLER_MIN_SECS": "0"}):
            result = run.execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(self.events(result, "straggler.hedged")), 1)
        original, backup = [task for task in self.executor.spawns if task.name == "slow"]
        self.assertNotEqual(original.runner, backup.runner)
        self.assertNotEqual(original.work_dir, backup.work_dir)
        self.assertEqual(original.base_sha, backup.base_sha)
        self.assertEqual(self.ledger.get_attempt(original.attempt_id)["status"], "cancelled")
        self.assertEqual([scope["task_id"] for scope in scopes], ["slow"])
        self.assertIn("slow-check", [cmd for cmd, *_ in self.executor.verifications])
        merged = [branch for branch, _ in self.executor.merges]
        self.assertNotIn(original.branch, merged)
        self.assertEqual(merged.count(backup.branch), 1)
        summary = self.events(result, "execution_finished")[0].payload
        self.assertEqual(summary["task_count"], 4)
        self.assertNotIn("tasks", summary)
        self.assertNotIn("last_verdict", summary["qa"])
        self.assertEqual(len(result["tasks"]), 4)

    def test_decompose_routes_simple_and_medium_shards_to_fast_stable_runner(self):
        self.executor.available_runners = None
        profiles = [
            RunnerProfile("agy", "agy", "agy", "gemini", "google", tier="high"),
            RunnerProfile("codex", "codex", "codex", "gpt", "openai", tier="high"),
        ]
        telemetry = {
            runner: RunnerTelemetryStats(
                key=runner, total=20, ok_count=19, reliability=0.95, avg_duration_secs=duration,
            )
            for runner, duration in (("agy", 300), ("codex", 12))
        }
        for complexity in ("simple", "medium"):
            with self.subTest(complexity=complexity):
                shard = f"shard-{complexity}"
                spec = self.spec(
                    "decompose", profile="balanced", complexity=complexity, task_id=f"route-{complexity}",
                    subtasks=[{"id": shard, "paths": [f"{shard}.txt"]}],
                )
                orch = self.orchestrator(spec)
                with patch.object(orch.resources, "healthy_runners", return_value=profiles), \
                        patch.object(orch, "_quality_telemetry", return_value=telemetry):
                    result = orch.execute()
                self.assertEqual(result["status"], "awaiting_closeout", result)
                self.assertEqual([t.runner for t in self.executor.spawns if t.name == shard], ["codex"])

    def test_decompose_runner_selection_spreads_across_buckets_and_waves(self):
        self.executor.available_runners = ["cursor-mid", "cursor-sonnet", "grok"]
        subtasks = [
            {"id": "s1", "paths": ["s1.txt"]},
            {"id": "s2", "paths": ["s2.txt"]},
            {"id": "s3", "paths": ["s3.txt"]},
            {"id": "s4", "depends_on": ["s1", "s2", "s3"], "paths": ["s4.txt"]},
        ]
        spec = self.spec("decompose", runners=["cursor-mid", "cursor-sonnet", "grok"], subtasks=subtasks)
        result = self.orchestrator(spec).execute()
        self.assertEqual(result["status"], "awaiting_closeout", result)
        spawn_map = {t.name: t.runner for t in self.executor.spawns if t.name in {"s1", "s2", "s3", "s4"}}
        # s1 picks cursor-mid (cursor bucket); s2 prefers grok (magpie bucket) over cursor-sonnet (cursor bucket).
        self.assertEqual(spawn_map["s1"], "cursor-mid")
        self.assertEqual(spawn_map["s2"], "grok")
        self.assertEqual(spawn_map["s3"], "cursor-sonnet")
        self.assertEqual(len({spawn_map["s1"], spawn_map["s2"], spawn_map["s3"]}), 3)

    def test_decompose_rejects_cycles_unknown_dependencies_and_shared_overlap(self):
        cases = [
            ([{"id": "a", "deps": ["b"]}, {"id": "b", "deps": ["a"]}], "worktree", "cycle"),
            ([{"id": "a", "deps": ["missing"]}], "worktree", "unknown dependencies"),
            ([{"id": "a", "paths": ["src"]}, {"id": "b", "paths": ["src/x"]}], "shared", "overlap"),
        ]
        for tasks, isolation, error in cases:
            with self.subTest(error=error):
                orchestrator = self.orchestrator(self.spec("decompose", isolation=isolation, subtasks=tasks))
                self.assertIn(error, " ".join(orchestrator.plan_preview()["blockers"]))
                with self.assertRaisesRegex(ValueError, error):
                    orchestrator.execute()
        self.assertFalse(self.executor.spawns)
        self.assertFalse(self.executor.worktrees)

    def test_decompose_local_failure_retries_and_blocks_only_successors(self):
        subtasks = [*self.dag(), {"id": "healthy", "depends_on": ["b"]}]

        def verify(command, _dir, _sha):
            if command == "check a":
                return {"status": "fail", "output": "AssertionError: stable failure"}

        self.executor.on_verify = verify
        result = self.orchestrator(self.spec("decompose", subtasks=subtasks)).execute()
        self.assertFalse(result["ok"])
        self.assertEqual(result["blocked_tasks"], ["c", "d"])
        self.assertEqual({t["id"]: t["status"] for t in result["tasks"]}, {
            "a": "failed", "b": "accepted", "c": "blocked", "d": "blocked", "healthy": "accepted",
        })
        self.assertEqual(sum(task.name == "a" for task in self.executor.spawns), 2)
        self.assertEqual(self.events(result, "escalation.triggered")[0].payload["next_mode"], "pair")
        self.assertEqual(self.events(result, "closeout_started"), [])

    def test_shared_decompose_checks_pin_snapshot_after_workers_deliver(self):
        self.executor.commit_results = False

        def check(command, cwd, sha):
            if command == "check a":
                self.assertEqual(git(cwd, "rev-parse", "HEAD"), sha)
                self.assertEqual(git(cwd, "show", "HEAD:a.txt"), "a:1")
                self.assertEqual(git(cwd, "show", "HEAD:b.txt"), "b:1")

        self.executor.on_verify = check
        result = self.orchestrator(self.spec("decompose", isolation="shared", subtasks=self.dag()[:2])).execute()
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertEqual({task["accepted_sha"] for task in result["tasks"]}, {result["subject_sha"]})
        self.assertEqual({task.work_dir for task in self.executor.spawns}, {str(self.repo)})
        self.assertEqual(self.executor.merges, [])
        self.assertEqual(git(self.repo, "rev-parse", "HEAD"), self.base)

    def test_audit_invalid_output_is_inconclusive_and_never_writes_target_or_closes(self):
        def audit(path, _runner, sha):
            self.assertNotEqual(Path(path), self.repo)
            self.assertEqual(git(path, "rev-parse", "HEAD"), sha)
            (Path(path) / "verdict.json").write_text("unsafe client output", encoding="utf-8")
            return '{"passed": "true", "decision": true}'

        self.executor.on_audit = audit
        (self.repo / "user-edits").write_text("preserve", encoding="utf-8")
        refs_before = git(self.repo, "show-ref")
        result = self.orchestrator(self.spec("audit", runners=["codex"])).execute()
        self.assertFalse(result["passed"])
        self.assertEqual(result["audit"]["decision"], "inconclusive")
        self.assertTrue(self.executor.audits[0][-1])
        self.assertEqual(self.executor.audits[0][1], "claude")
        self.assertEqual(Path(result["verdict_path"]).parent, self.ledger.run_dir(result["run_id"]) / "verdicts")
        self.assertEqual(self.events(result, "closeout_started"), [])
        self.assertEqual(git(self.repo, "show-ref"), refs_before)
        self.assertEqual(git(self.repo, "status", "--porcelain"), "?? user-edits")
        self.assertFalse((self.repo / "verdict.json").exists())

    def test_audit_comparisons_across_runs_and_blind_criteria(self):
        mainline_run = self.ledger.create_run(self.spec())["run_id"]
        for mainline_passed, audit_passed, expected in [
            (True, True, "match_pass"), (False, False, "match_fail"), (True, False, "mismatch"),
        ]:
            with self.subTest(expected=expected):
                mainline = AuditVerdict(
                    mainline_passed, True, "codex", "Mainline-only secret conclusion", run_id=mainline_run,
                    subject_sha=self.base, kind="mainline", model_family="openai",
                )
                path, _ = SharedMemory(self.ledger).submit_verdict(mainline)
                self.executor.on_audit = lambda *_: json.dumps({"passed": audit_passed, "decision": audit_passed})
                spec = self.spec("audit", mainline_verdict_ref=str(path), target_sha=self.base, criteria=["Correctness"])
                result = self.orchestrator(spec).execute()
                self.assertEqual(result["comparison"]["outcome"], expected)
                self.assertEqual(result["passed"], audit_passed)
                self.assertEqual(self.executor.audits[-1][4], ["Correctness"])
                self.assertEqual(self.events(result, "verdict.compared")[0].payload["outcome"], expected)

    def test_runner_profiles_use_family_rather_than_runner_name(self):
        self.executor.available_runners = [
            RunnerProfile("custom-a", "mock", "", "", "family-one"),
            RunnerProfile("custom-b", "mock", "", "", "family-one"),
            RunnerProfile("custom-c", "mock", "", "", "family-two"),
        ]
        plan = self.orchestrator(self.spec("pair", runners=["custom-a"])).plan_preview()
        self.assertEqual(plan["blockers"], [])
        result = self.orchestrator(self.spec("audit", runners=["custom-a"])).execute()
        self.assertEqual(result["audit"]["auditor_runner"], "custom-c")
        self.assertEqual(result["audit"]["model_family"], "family-two")

    def test_custom_slots_tiers_and_disabled_models_drive_real_candidate_discovery(self):
        home = self.root / "home"
        home.mkdir()
        (home / "config.json").write_text(json.dumps({
            "executors": {
                "grok": {"disabled_models": ["dead-vendor/broken-1"]},
            },
            "model_stack": {
                "global_exclude_patterns": ["dead-prefix/*"],
                "disabled_slots": ["cursor-glm", "omp-glm"],
                "slots": {
                    "omp-deepseek": {
                        "cli": "omp", "tier": "high", "family": "deepseek",
                        "quota_bucket": "magpie", "readonly_capable": False,
                        "fallback_model": "deepseek-v4-pro",
                    },
                    "cursor-gemini": {
                        "cli": "cursor-agent", "tier": "audit", "family": "gemini",
                        "quota_bucket": "cursor", "readonly_capable": True,
                        "fallback_model": "gemini-4-carbon-high",
                    },
                },
                "pins": {
                    "omp-deepseek": "deepseek-v4-pro",
                    "cursor-gemini": "gemini-4-carbon-high",
                },
                "tiers": {
                    "high": ["omp-deepseek", "codex", "agy"],
                    "mid": ["grok", "cursor-mid"],
                    "low": ["omp"],
                    "audit": ["cursor-gemini", "codex"],
                },
            },
        }), encoding="utf-8")
        present = {"codex", "grok", "agy", "cursor-agent", "omp"}
        with patch.dict(os.environ, {"HFLOW_HOME": str(home)}), \
                patch("hflow.formations.shutil.which", side_effect=lambda b: f"/bin/{b}" if b in present else None), \
                patch("hflow.v1_driver.cursor_agent_is_unified", return_value=False):
            race_spec = self.spec(
                "race", dry_run=True,
                runners=["omp-deepseek", "codex", "agy", "grok:dead-vendor/broken-1", "omp:dead-prefix/m1", "grok:deepseek-v4-pro"],
            )
            plan = FormationOrchestrator(race_spec, None).plan_preview()
            self.assertEqual(plan["runners"][:3], ["omp-deepseek", "codex", "agy"])
            self.assertNotIn("grok:dead-vendor/broken-1", plan["runners"])
            self.assertNotIn("omp:dead-prefix/m1", plan["runners"])
            self.assertNotIn("grok:deepseek-v4-pro", plan["runners"])
            self.assertNotIn("cursor-glm", plan["runners"])
            self.assertEqual(plan["audit_runners"][:2], ["cursor-gemini", "codex"])
            self.assertEqual(plan["blockers"], [])

            decomp_plan = FormationOrchestrator(self.spec("decompose", dry_run=True), None).plan_preview()
            self.assertEqual(decomp_plan["runners"][:2], ["grok", "cursor-mid"])

    def test_solo_quota_failover_preserves_workspace_and_emits_event(self):
        self.executor.available_runners = ["cursor-mid", "cursor-sonnet", "grok", "codex"]

        def on_wait(task, _round):
            if task.runner == "cursor-mid":
                (Path(task.work_dir) / "partial.txt").write_text("saved progress\n", encoding="utf-8")
                return {
                    "ok": False,
                    "status": "QUOTA_EXHAUSTED",
                    "error": "Cursor: You've reached your monthly usage limit",
                }
            self.assertEqual((Path(task.work_dir) / "partial.txt").read_text(encoding="utf-8"), "saved progress\n")
            self.assertIn("handoff_code=capacity_switch", task.description)
            self.assertNotIn("monthly usage limit", task.description)
            self.assertNotIn("error_excerpt", task.description)
            self.assertIsNone(detect_quota_exhausted(task.description, include_rate_limit=True))
            self.assertIn("cursor-mid", task.description)
            return None

        self.executor.on_wait = on_wait
        err_buf = io.StringIO()
        spec = self.spec("solo", runners=["cursor-mid"], qa_policy=QaPolicy(skip_audit=True))
        with patch("sys.stderr", err_buf):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "awaiting_closeout")
        # Prefers different quota bucket (grok in same mid tier) over same-bucket cursor-sonnet.
        self.assertEqual([task.runner for task in self.executor.spawns], ["cursor-mid", "grok"])
        self.assertEqual(self.executor.spawns[0].work_dir, self.executor.spawns[1].work_dir)
        self.assertEqual(self.executor.spawns[0].branch, self.executor.spawns[1].branch)
        self.assertEqual(self.executor.cleaned_workers[0], ("feature", "cursor-mid", False))
        # Both partial file from cursor-mid and final file from grok are present in snapshot.
        self.assertEqual(git(self.repo, "show", f"{result['subject_sha']}:partial.txt"), "saved progress")
        self.assertEqual(git(self.repo, "show", f"{result['subject_sha']}:feature.txt"), "feature:1")
        failovers = self.events(result, "runner.failover")
        self.assertEqual(len(failovers), 1)
        payload = failovers[0].payload
        self.assertEqual(payload["task_id"], "feature")
        self.assertEqual(payload["from_runner"], "cursor-mid")
        self.assertEqual(payload["to_runner"], "grok")
        self.assertEqual(payload["from_bucket"], "cursor")
        self.assertEqual(payload["to_bucket"], "xai-grok")
        self.assertEqual(payload["from_attempt_id"], self.executor.spawns[0].attempt_id)
        self.assertEqual(payload["to_attempt_id"], self.executor.spawns[1].attempt_id)
        self.assertEqual(payload["reason"], "quota_exhausted")
        self.assertEqual(payload["failover_round"], 1)
        self.assertIn("monthly usage limit", payload["error_excerpt"])
        self.assertIn("[hflow] 额度耗尽自动补位: task 'feature' (cursor-mid) -> (grok) (failover 1/2)", err_buf.getvalue())
        health = self.ledger.get_runner_health("cursor-mid")
        self.assertIsNotNone(health)
        self.assertEqual(health.failure_domain, "quota_exhausted")
        self.assertEqual(health.status, "blocked")

    def test_model_capacity_error_does_not_exhaust_account_bucket(self):
        orch = self.orchestrator(self.spec("solo"))
        orch._record_quota_exhaustion("cursor-mid", "You have exhausted your capacity on this model.")
        self.assertIn("cursor-mid", orch._exhausted_runners)
        self.assertNotIn("cursor", orch._exhausted_buckets)

        orch._record_quota_exhaustion("cursor-high", "You've reached your monthly usage limit")
        self.assertIn("cursor-high", orch._exhausted_runners)
        self.assertIn("cursor", orch._exhausted_buckets)

    def test_decompose_shard_quota_failover_preserves_siblings_and_updates_board(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        subtasks = [
            {"id": "a", "paths": ["a.txt"], "runner_hint": "codex", "required_checks": ["check a"]},
            {"id": "b", "paths": ["b.txt"], "runner_hint": "claude", "required_checks": ["check b"]},
            {"id": "c", "depends_on": ["a", "b"], "paths": ["c.txt"], "runner_hint": "codex"},
        ]

        def on_wait(task, _round):
            if task.name == "a" and task.runner == "codex":
                (Path(task.work_dir) / "a-partial.txt").write_text("from codex\n", encoding="utf-8")
                return {
                    "ok": False,
                    "failure_domain": "quota_exhausted",
                    "error": "openai.RateLimitError: insufficient_quota — You exceeded your current quota",
                }
            return None

        self.executor.on_wait = on_wait
        err_buf = io.StringIO()
        with patch("sys.stderr", err_buf):
            result = self.orchestrator(self.spec("decompose", subtasks=subtasks)).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual({t["id"]: t["status"] for t in result["tasks"]}, {
            "a": "accepted", "b": "accepted", "c": "accepted",
        })
        # Sibling 'b' was untouched and spawned only once.
        b_spawns = [t for t in self.executor.spawns if t.name == "b"]
        self.assertEqual(len(b_spawns), 1)
        self.assertEqual(b_spawns[0].runner, "claude")
        # Shard 'a' failed over from codex to a healthy replacement on the exact same work_dir/branch.
        a_spawns = [t for t in self.executor.spawns if t.name == "a"]
        self.assertEqual(len(a_spawns), 2)
        self.assertEqual(a_spawns[0].runner, "codex")
        self.assertIn(a_spawns[1].runner, ("claude", "agy"))
        self.assertEqual(a_spawns[0].work_dir, a_spawns[1].work_dir)
        self.assertEqual(a_spawns[0].branch, a_spawns[1].branch)
        # Wave 2 shard 'c' hinted 'codex', which was already exhausted, so start() substituted immediately.
        c_spawns = [t for t in self.executor.spawns if t.name == "c"]
        self.assertEqual(len(c_spawns), 1)
        self.assertNotEqual(c_spawns[0].runner, "codex")
        # Board task 'a' updated active_attempt_id to the replacement attempt before acceptance.
        a_running = [
            e.payload.get("active_attempt_id")
            for e in self.events(result, "board.updated")
            if e.task_id == "a" and e.payload.get("status") == "running"
        ]
        self.assertEqual(a_running, [a_spawns[0].attempt_id, a_spawns[1].attempt_id])
        failovers = self.events(result, "runner.failover")
        self.assertEqual(len(failovers), 1)
        self.assertEqual(failovers[0].payload["task_id"], "a")
        self.assertEqual(failovers[0].payload["from_runner"], "codex")
        self.assertEqual(failovers[0].payload["to_runner"], a_spawns[1].runner)
        self.assertEqual(git(result["work_dir"], "show", "HEAD:a-partial.txt"), "from codex")
        self.assertEqual(git(result["work_dir"], "show", "HEAD:c.txt"), "c:1")

    def test_race_candidate_cross_family_quota_failover(self):
        self.executor.available_runners = ["codex", "claude", "agy"]

        def on_wait(task, _round):
            if task.name == "candidate-1" and task.runner == "codex":
                return {"returncode": 1, "error": "APIError: credit balance is too low"}
            return None

        self.executor.on_wait = on_wait
        spec = self.spec(
            "race",
            runners=["codex", "claude"],
            hypotheses=[{"description": "hyp-1"}, {"description": "hyp-2"}],
        )
        err_buf = io.StringIO()
        with patch("sys.stderr", err_buf):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["rank"], "Best")
        c1_spawns = [t for t in self.executor.spawns if t.name == "candidate-1"]
        self.assertEqual([t.runner for t in c1_spawns], ["codex", "agy"])
        self.assertEqual(c1_spawns[0].work_dir, c1_spawns[1].work_dir)
        self.assertEqual(c1_spawns[0].branch, c1_spawns[1].branch)
        self.assertEqual(c1_spawns[0].hypothesis, c1_spawns[1].hypothesis)
        by_name = {c["name"]: c for c in result["candidates"]}
        self.assertEqual(by_name["candidate-1"]["runner"], "agy")
        self.assertEqual(by_name["candidate-1"]["attempt_id"], c1_spawns[1].attempt_id)
        self.assertEqual(by_name["candidate-2"]["runner"], "claude")
        failovers = self.events(result, "runner.failover")
        self.assertEqual(len(failovers), 1)
        self.assertEqual((failovers[0].payload["from_runner"], failovers[0].payload["to_runner"]), ("codex", "agy"))
        # Cross-family audits should skip exhausted codex and audit agy with claude, claude with agy.
        self.assertEqual([review[1] for review in self.executor.audits], ["claude", "agy"])

    def test_relay_quota_failover_reuses_workspace_and_carries_runner_to_next_turn(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        seen_turns = []

        def on_wait(task, _round):
            seen_turns.append((task.name, task.runner))
            if task.runner == "codex":
                return {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "You've hit your usage limit"}
            if task.name == "relay-1":
                return {"returncode": 0, "done": False, "remaining": ["finish-turn-2"]}
            return {"returncode": 0, "done": True, "completed": ["finish-turn-2"]}

        self.executor.on_wait = on_wait
        err_buf = io.StringIO()
        with patch("sys.stderr", err_buf):
            result = self.orchestrator(self.spec("relay", runners=["codex"], max_relays=2)).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertEqual(seen_turns, [("relay-1", "codex"), ("relay-1", "claude"), ("relay-2", "claude")])
        relay1_spawns = [t for t in self.executor.spawns if t.name == "relay-1"]
        self.assertEqual(relay1_spawns[0].work_dir, relay1_spawns[1].work_dir)
        self.assertEqual(relay1_spawns[0].branch, relay1_spawns[1].branch)
        self.assertEqual(len(self.events(result, "runner.failover")), 1)

    def test_pair_driver_quota_failover_on_turn_and_spawn(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        observed_claims = []

        def on_wait(task, _round):
            claims = self.ledger.list_active_claims(task.run_id)
            observed_claims.append((task.runner, [c.attempt_id for c in claims], task.attempt_id))
            if task.runner == "codex":
                (Path(task.work_dir) / "driver-wip.txt").write_text("wip\n", encoding="utf-8")
                return {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "You've hit your usage limit"}
            return None

        self.executor.on_wait = on_wait
        self.executor.navigator_reply = lambda handle: {
            "decision": "pass", "passed": True, "subject_sha": handle["subject_sha"], "defects": [],
        }
        err_buf = io.StringIO()
        with patch("sys.stderr", err_buf):
            result = self.orchestrator(self.spec("pair", runners=["codex"], max_pair_cycles=3)).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertEqual(result["pair_turns"], 1)
        driver_spawns = [t for t in self.executor.spawns if t.role == "driver"]
        nav_spawns = [t for t in self.executor.spawns if t.role == "navigator"]
        # Navigator is claude (claude family); replacement Driver must be agy (gemini), NOT claude.
        self.assertEqual([t.runner for t in nav_spawns], ["claude"])
        self.assertEqual([t.runner for t in driver_spawns], ["codex", "agy"])
        self.assertEqual(driver_spawns[0].work_dir, driver_spawns[1].work_dir)
        self.assertEqual(driver_spawns[0].branch, driver_spawns[1].branch)
        # Active write claim was cleanly released and re-acquired by replacement Driver attempt.
        for runner, claim_ids, att_id in observed_claims:
            self.assertEqual(claim_ids, [att_id], f"wrong claim for {runner}")
        self.assertEqual(self.ledger.list_active_claims(result["run_id"]), [])
        self.assertEqual(git(self.repo, "show", f"{result['subject_sha']}:driver-wip.txt"), "wip")
        failovers = self.events(result, "runner.failover")
        self.assertEqual(len(failovers), 1)
        self.assertEqual((failovers[0].payload["from_runner"], failovers[0].payload["to_runner"]), ("codex", "agy"))

        # Also verify failover when Driver exhausts quota during initial spawn_worker.
        self.executor.spawns.clear()
        self.executor.on_wait = None
        self.executor.on_spawn = lambda task: (
            (_ for _ in ()).throw(RuntimeError("5-hour limit reached — upgrade your plan to continue"))
            if task.role == "driver" and task.runner == "codex"
            else None
        )
        with patch("sys.stderr", io.StringIO()):
            result2 = self.orchestrator(self.spec("pair", runners=["codex"], max_pair_cycles=2)).execute()
        self.assertTrue(result2["ok"], result2)
        self.assertEqual([t.runner for t in self.executor.spawns if t.role == "driver"], ["codex", "agy"])
        self.assertEqual(len(self.events(result2, "runner.failover")), 1)

    def test_audit_readonly_auditor_quota_failover(self):
        self.executor.available_runners = ["codex", "claude", "agy"]

        def on_audit(_work_dir, runner, _sha):
            if runner == "claude":
                return {
                    "passed": False,
                    "decision": "inconclusive",
                    "failure_domain": "quota_exhausted",
                    "summary": "Claude usage limit reached. Resets at 18:00.",
                }
            return {"passed": True, "decision": "pass", "summary": "Verified by agy"}

        self.executor.on_audit = on_audit
        err_buf = io.StringIO()
        with patch("sys.stderr", err_buf):
            result = self.orchestrator(self.spec("audit", runners=["codex"])).execute()
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["passed"])
        self.assertEqual(result["audit"]["auditor_runner"], "agy")
        self.assertEqual(result["audit"]["model_family"], "gemini")
        self.assertEqual([a[1] for a in self.executor.audits], ["claude", "agy"])
        failovers = self.events(result, "runner.failover")
        self.assertEqual(len(failovers), 1)
        self.assertEqual(failovers[0].payload["from_runner"], "claude")
        self.assertEqual(failovers[0].payload["to_runner"], "agy")
        self.assertEqual(failovers[0].payload["reason"], "quota_exhausted")

    def test_qa_advisory_bucket_does_not_force_a_repair(self):
        self.executor.on_audit = lambda *_: {
            "passed": False, "decision": "fail", "advisory_defects": ["rename internal variable"],
        }
        result = self.orchestrator(self.spec(qa_policy=QaPolicy(skip_audit=False))).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(self.executor.audits), 1)
        self.assertFalse(self.executor.messages)

    def test_qa_second_round_passes_previous_snapshot_and_defects_to_auditor(self):
        defect = "P0: missing required feature file"
        audits = []

        def audit(_work_dir, _runner, *, subject_sha, qa_round, incremental_base_sha, prior_defects, **kwargs):
            audits.append((subject_sha, qa_round, incremental_base_sha, prior_defects))
            if len(audits) == 1:
                return {"passed": False, "decision": "fail", "summary": "Missing file", "defects": [defect]}
            return {"passed": True, "decision": "pass", "summary": "Verified repair"}

        def repair(handle, _round, _defects, _feedback):
            return {**handle, "round": 2}

        self.executor.on_send_fix = repair
        orch = self.orchestrator(self.spec(profile="balanced", qa_policy=QaPolicy(skip_audit=False)))
        with patch.object(self.executor, "run_audit", audit):
            result = orch.execute()
        self.assertTrue(result["ok"], result)
        rounds = self.events(result, "qa_round_start")
        self.assertEqual([event.payload["max_rounds"] for event in rounds], [2, 2])
        self.assertEqual(len(audits), 2)
        first_sha = audits[0][0]
        self.assertTrue(first_sha)
        self.assertNotEqual(first_sha, result["subject_sha"])
        self.assertEqual(audits[0], (first_sha, 1, "", []))
        self.assertEqual(audits[1], (result["subject_sha"], 2, first_sha, [defect]))

    def test_qa_fix_round_quota_failover(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        verify_calls = {"count": 0}
        codex_waits = {"count": 0}

        def on_verify(_cmd, work_dir, _sha):
            verify_calls["count"] += 1
            if (Path(work_dir) / "fixed.txt").is_file():
                return VerifyResult("fake", "check", "", "pass", exit_code=0)
            return VerifyResult("fake", "check", "", "fail", exit_code=1, output_tail="AssertionError: missing fixed.txt")

        def on_wait(task, _round_idx):
            if task.runner == "codex":
                codex_waits["count"] += 1
                if codex_waits["count"] >= 2:
                    return {
                        "ok": False,
                        "status": "QUOTA_EXHAUSTED",
                        "error": "You exceeded your current quota",
                    }
                return None
            if task.runner == "claude":
                (Path(task.work_dir) / "fixed.txt").write_text("fixed by claude\n", encoding="utf-8")
                git(task.work_dir, "add", "--", "fixed.txt")
                git(task.work_dir, "commit", "-qm", "fix by claude")
                return {"returncode": 0, "summary": "fixed"}
            return None

        self.executor.on_verify = on_verify
        self.executor.on_wait = on_wait
        err_buf = io.StringIO()
        spec = self.spec(
            "solo",
            runners=["codex"],
            qa_policy=QaPolicy(skip_audit=False, max_fix_rounds=3),
        )
        with patch("sys.stderr", err_buf):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertGreaterEqual(verify_calls["count"], 2)
        self.assertEqual([t.runner for t in self.executor.spawns], ["codex", "claude"])
        self.assertEqual(self.executor.spawns[0].work_dir, self.executor.spawns[1].work_dir)
        self.assertEqual(self.executor.spawns[0].branch, self.executor.spawns[1].branch)
        self.assertEqual(git(self.repo, "show", f"{result['subject_sha']}:fixed.txt"), "fixed by claude")
        # Post-fix QA audit must skip exhausted codex and pick cross-family agy.
        self.assertEqual([a[1] for a in self.executor.audits], ["agy"])
        failovers = self.events(result, "runner.failover")
        self.assertEqual(len(failovers), 1)
        self.assertEqual((failovers[0].payload["from_runner"], failovers[0].payload["to_runner"]), ("codex", "claude"))

        # Also verify QA fix failover when send_fix itself raises a quota exhaustion RuntimeError.
        self.executor.spawns.clear()
        self.executor.audits.clear()
        codex_waits["count"] = 0

        def failing_send_fix(handle, _round_idx, _defects, _feedback):
            if handle["task"].runner == "codex":
                raise RuntimeError("Error 402 Payment Required: insufficient credits")
            return None

        self.executor.on_send_fix = failing_send_fix
        with patch("sys.stderr", io.StringIO()):
            result2 = self.orchestrator(spec).execute()
        self.assertTrue(result2["ok"], result2)
        self.assertEqual([t.runner for t in self.executor.spawns], ["codex", "claude"])
        self.assertEqual(len(self.events(result2, "runner.failover")), 1)

    def test_race_concurrent_dual_failover_and_family_diversity_guard(self):
        self.executor.available_runners = ["codex", "claude", "agy", "grok"]
        barrier = threading.Barrier(2)

        def on_wait(task, _round):
            if task.runner in ("codex", "claude"):
                barrier.wait(3)
                return {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "You've hit your usage limit"}
            return None

        self.executor.on_wait = on_wait
        spec = self.spec("race", runners=["codex", "claude"])
        with patch("sys.stderr", io.StringIO()):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        final_runners = {c["runner"] for c in result["candidates"]}
        self.assertEqual(final_runners, {"agy", "grok"})
        self.assertEqual(len(self.events(result, "runner.failover")), 2)

        # Without allow_same_family_race, codex cannot steal claude's family from claude:sonnet.
        self.executor.spawns.clear()
        self.executor.audits.clear()
        self.executor.available_runners = ["codex", "claude", "claude:sonnet"]
        self.executor.on_wait = lambda task, _round: (
            {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "credit balance is too low"}
            if task.runner == "codex"
            else None
        )
        with patch("sys.stderr", io.StringIO()):
            strict_res = self.orchestrator(self.spec("race", runners=["codex", "claude"])).execute()
        c1_strict = [t.runner for t in self.executor.spawns if t.name == "candidate-1"]
        self.assertEqual(c1_strict, ["codex"])
        self.assertEqual(self.events(strict_res, "runner.failover"), [])

        # With allow_same_family_race=True, codex can fail over to claude:sonnet.
        self.executor.spawns.clear()
        self.executor.audits.clear()
        with patch("sys.stderr", io.StringIO()):
            relaxed_res = self.orchestrator(
                self.spec("race", runners=["codex", "claude"], allow_same_family_race=True)
            ).execute()
        c1_relaxed = [t.runner for t in self.executor.spawns if t.name == "candidate-1"]
        self.assertEqual(c1_relaxed, ["codex", "claude:sonnet"])
        self.assertEqual(len(self.events(relaxed_res, "runner.failover")), 1)

    def test_shared_decompose_quota_failover_updates_replacement_sha(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        self.executor.commit_results = False

        def on_wait(task, _round):
            if task.name == "a" and task.runner == "codex":
                return {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "credit balance is too low"}
            return None

        self.executor.on_wait = on_wait
        subtasks = [
            {"id": "a", "paths": ["a.txt"], "runner_hint": "codex", "required_checks": ["check a"]},
            {"id": "b", "paths": ["b.txt"], "runner_hint": "claude", "required_checks": ["check b"]},
        ]
        with patch("sys.stderr", io.StringIO()):
            result = self.orchestrator(self.spec("decompose", isolation="shared", subtasks=subtasks)).execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual({t["accepted_sha"] for t in result["tasks"]}, {result["subject_sha"]})
        self.assertEqual(len(self.events(result, "runner.failover")), 1)

    def test_max_quota_failovers_cap_stops_further_replacements(self):
        self.executor.available_runners = ["codex", "claude", "agy", "grok"]
        self.executor.on_wait = lambda task, _round: {
            "ok": False,
            "status": "QUOTA_EXHAUSTED",
            "error": f"{task.runner}: You've hit your usage limit",
        }
        spec = self.spec(
            "solo",
            runners=["codex"],
            qa_policy=QaPolicy(skip_audit=True, enable_quota_failover=True, max_quota_failovers=1),
        )
        with patch("sys.stderr", io.StringIO()):
            result = self.orchestrator(spec).execute()
        self.assertFalse(result["ok"])
        self.assertEqual([t.runner for t in self.executor.spawns], ["codex", "claude"])
        failovers = self.events(result, "runner.failover")
        self.assertEqual(len(failovers), 1)
        self.assertEqual(failovers[0].payload["failover_round"], 1)

    def test_enable_quota_failover_false_opts_out(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        self.executor.on_wait = lambda task, _round: {
            "ok": False,
            "status": "QUOTA_EXHAUSTED",
            "error": "APIError: credit balance is too low",
        }
        spec = self.spec(
            "solo",
            runners=["codex"],
            qa_policy=QaPolicy(skip_audit=True, enable_quota_failover=False, max_quota_failovers=3),
        )
        err_buf = io.StringIO()
        with patch("sys.stderr", err_buf):
            result = self.orchestrator(spec).execute()
        self.assertFalse(result["ok"])
        self.assertEqual([t.runner for t in self.executor.spawns], ["codex"])
        self.assertEqual(self.events(result, "runner.failover"), [])
        self.assertEqual(err_buf.getvalue(), "")

        # Audit also respects enable_quota_failover=False.
        self.executor.audits.clear()
        self.executor.on_audit = lambda _dir, _runner, _sha: {
            "passed": False,
            "decision": "inconclusive",
            "failure_domain": "quota_exhausted",
            "summary": "RESOURCE_EXHAUSTED: daily quota exhausted",
        }
        audit_spec = self.spec(
            "audit",
            runners=["codex"],
            qa_policy=QaPolicy(enable_quota_failover=False, max_quota_failovers=3),
        )
        with patch("sys.stderr", io.StringIO()):
            audit_result = self.orchestrator(audit_spec).execute()
        self.assertFalse(audit_result["ok"])
        self.assertEqual([a[1] for a in self.executor.audits], ["claude"])
        self.assertEqual(self.events(audit_result, "runner.failover"), [])

    def test_pick_failover_runner_probes_real_resource_health_when_not_mocked(self):
        class LiveExecutor:
            pass

        orch = self.orchestrator(self.spec("solo"), executor=LiveExecutor())
        probed = []

        def fake_probe(runner_id, *, force=False):
            probed.append(runner_id)
            from hflow.contracts import RunnerHealth
            if runner_id == "claude":
                return RunnerHealth("claude", status="blocked", failure_domain="auth")
            return RunnerHealth(runner_id, status="healthy")

        with patch.object(orch.resources, "probe_runner_health", side_effect=fake_probe):
            picked = orch._pick_failover_runner(
                "codex",
                ["codex", "claude", "agy"],
                tried_runners={"codex"},
                tried_buckets={"openai"},
            )
        self.assertEqual(picked, "agy")
        self.assertEqual(probed, ["claude", "agy"])

    def test_failover_redacts_sensitive_quota_excerpt_in_event_and_handoff(self):
        self.executor.available_runners = ["codex", "claude"]
        raw_error = "Account billing@example.com exceeded your current quota at /Users/dev/private/repo"
        self.executor.on_wait = lambda task, _round: (
            {"ok": False, "status": "QUOTA_EXHAUSTED", "error": raw_error}
            if task.runner == "codex"
            else None
        )
        spec = self.spec("solo", runners=["codex"], qa_policy=QaPolicy(skip_audit=True))
        with patch("sys.stderr", io.StringIO()):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        failovers = self.events(result, "runner.failover")
        self.assertEqual(len(failovers), 1)
        excerpt = failovers[0].payload["error_excerpt"]
        self.assertNotIn("billing@example.com", excerpt)
        self.assertNotIn("/Users/dev/private", excerpt)
        self.assertIn("<REDACTED_EMAIL>", excerpt)
        replacement_desc = self.executor.spawns[1].description
        self.assertNotIn("billing@example.com", replacement_desc)
        self.assertNotIn("/Users/dev/private", replacement_desc)
        self.assertNotIn(excerpt, replacement_desc)
        self.assertNotIn("<REDACTED_EMAIL>", replacement_desc)
        self.assertIn("handoff_code=capacity_switch", replacement_desc)
        self.assertIsNone(detect_quota_exhausted(replacement_desc))

    def test_worker_teardown_runs_before_claim_release_and_aborts_failover_on_failure(self):
        self.executor.available_runners = ["codex", "claude"]
        order: list[str] = []

        self.executor.on_wait = lambda task, _round: (
            {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "You've hit your usage limit"}
            if task.runner == "codex"
            else None
        )

        # 1. Verify teardown succeeds strictly BEFORE claim release on healthy failover.
        orig_release = self.ledger.release_claim

        def tracked_release(claim_id):
            order.append("release")
            return orig_release(claim_id)

        def ok_cleanup(_handle, prune_empty_worktree=False):
            order.append("cleanup")
            return {"ok": True, "errors": []}

        self.executor.cleanup_worker = ok_cleanup
        with patch.object(self.ledger, "release_claim", side_effect=tracked_release), patch("sys.stderr", io.StringIO()):
            res_ok = self.orchestrator(self.spec("solo", runners=["codex"], qa_policy=QaPolicy(skip_audit=True))).execute()
        self.assertTrue(res_ok["ok"], res_ok)
        self.assertEqual(order[:2], ["cleanup", "release"])

        # 2. When cleanup_worker fails, claim stays held and replacement MUST NOT spawn.
        self.executor.spawns.clear()
        self.executor.cleanup_worker = lambda _handle, prune_empty_worktree=False: {"ok": False, "errors": ["kill failed"]}
        with patch("sys.stderr", io.StringIO()):
            res_fail = self.orchestrator(self.spec("solo", runners=["codex"], qa_policy=QaPolicy(skip_audit=True))).execute()
        self.assertFalse(res_fail["ok"])
        self.assertEqual([t.runner for t in self.executor.spawns], ["codex"])
        self.assertEqual(self.events(res_fail, "runner.failover"), [])
        self.assertEqual(len(self.ledger.list_active_claims(res_fail["run_id"])), 1)

    def test_strict_cross_family_failover_rejects_unknown_family_runners(self):
        unknown_profile = RunnerProfile("mystery-cli", "mock", "", "", "unknown", supports_readonly=True)
        # Strict race: codex exhausts, only unknown-family runner remains -> MUST NOT replace.
        self.executor.available_runners = [
            RunnerProfile("codex", "codex", "", "", "openai", supports_readonly=True),
            RunnerProfile("claude", "claude", "", "", "claude", supports_readonly=True),
            unknown_profile,
        ]
        self.executor.on_wait = lambda task, _round: (
            {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "credit balance is too low"}
            if task.runner == "codex"
            else None
        )
        with patch("sys.stderr", io.StringIO()):
            race_res = self.orchestrator(self.spec("race", runners=["codex", "claude"])).execute()
        self.assertEqual([t.runner for t in self.executor.spawns if t.name == "candidate-1"], ["codex"])
        self.assertEqual(self.events(race_res, "runner.failover"), [])

        # Strict audit: claude auditor exhausts, only unknown-family reviewer remains -> MUST NOT replace.
        self.executor.audits.clear()
        self.executor.on_audit = lambda _dir, runner, _sha: (
            {"passed": False, "decision": "inconclusive", "failure_domain": "quota_exhausted", "summary": "quota exhausted"}
            if runner == "claude"
            else {"passed": True, "decision": "pass"}
        )
        with patch("sys.stderr", io.StringIO()):
            audit_res = self.orchestrator(self.spec("audit", runners=["codex"])).execute()
        self.assertFalse(audit_res["passed"])
        self.assertEqual([a[1] for a in self.executor.audits], ["claude"])
        self.assertEqual(self.events(audit_res, "runner.failover"), [])

    def test_qa_fix_respects_zero_max_quota_failovers_cap(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        codex_waits = {"count": 0}
        self.executor.on_verify = lambda *_a: VerifyResult("fake", "check", "", "fail", exit_code=1, output_tail="err")

        def on_wait(task, _round):
            if task.runner == "codex":
                codex_waits["count"] += 1
                if codex_waits["count"] >= 2:
                    return {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "You exceeded your current quota"}
            return None

        self.executor.on_wait = on_wait
        spec = self.spec(
            "solo",
            runners=["codex"],
            qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=3, enable_quota_failover=True, max_quota_failovers=0),
        )
        with patch("sys.stderr", io.StringIO()):
            result = self.orchestrator(spec).execute()
        self.assertFalse(result["ok"])
        self.assertEqual([t.runner for t in self.executor.spawns], ["codex"])
        self.assertEqual(self.events(result, "runner.failover"), [])

    def test_pair_navigator_failover_cap_persists_across_turns_and_unspawned_timeout_releases_claim(self):
        # 1. Navigator exhausts on turn 1 (claude -> agy, cap=1), then agy exhausts on turn 2 -> NO 2nd failover.
        self.executor.available_runners = ["codex", "claude", "agy", "grok"]
        self.executor.supports_persistent_navigator = False
        turn_idx = {"n": 0}

        def on_audit(_dir, runner, _sha):
            if runner == "claude":
                return {
                    "passed": False,
                    "decision": "inconclusive",
                    "failure_domain": "quota_exhausted",
                    "summary": "Claude usage limit reached",
                }
            if runner == "agy":
                turn_idx["n"] += 1
                if turn_idx["n"] == 1:
                    return {"passed": False, "decision": "fail", "summary": "Fix defect 1", "defects": ["d1"]}
                return {
                    "passed": False,
                    "decision": "inconclusive",
                    "failure_domain": "quota_exhausted",
                    "summary": "RESOURCE_EXHAUSTED: daily quota exhausted",
                }
            return {"passed": True, "decision": "pass"}

        self.executor.on_audit = on_audit
        spec = self.spec(
            "pair",
            runners=["codex"],
            max_pair_cycles=3,
            qa_policy=QaPolicy(enable_quota_failover=True, max_quota_failovers=1),
        )
        with patch("sys.stderr", io.StringIO()):
            res = self.orchestrator(spec).execute()
        self.assertFalse(res["ok"])
        # Turn 1 failed over claude -> agy (1/1); turns 2+ must NOT perform a 2nd failover to grok.
        self.assertEqual(self.executor.audits[0][1], "claude")
        self.assertTrue(all(a[1] == "agy" for a in self.executor.audits[1:]))
        self.assertNotIn("grok", [a[1] for a in self.executor.audits])
        self.assertEqual(len(self.events(res, "runner.failover")), 1)
        self.assertEqual(self.ledger.list_active_claims(res["run_id"]), [])

        # 2. Pair Driver teardown failure keeps old claim active and aborts replacement.
        self.executor.spawns.clear()
        self.executor.audits.clear()
        self.executor.on_audit = None
        self.executor.on_wait = lambda task, _round: (
            {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "You've hit your usage limit"}
            if task.role == "driver" and task.runner == "codex"
            else None
        )
        self.executor.cleanup_worker = lambda _handle, prune_empty_worktree=False: {"ok": False, "errors": ["busy"]}
        with patch("sys.stderr", io.StringIO()):
            res_td = self.orchestrator(self.spec("pair", runners=["codex"], max_pair_cycles=2)).execute()
        self.assertFalse(res_td["ok"])
        self.assertEqual([t.runner for t in self.executor.spawns if t.role == "driver"], ["codex"])
        self.assertEqual(self.events(res_td, "runner.failover"), [])
        self.assertEqual(len(self.ledger.list_active_claims(res_td["run_id"])), 1)
        self.executor.cleanup_worker = None

        # 3. Pair timeout arriving right after replacement claim acquisition (before replacement spawn)
        #    MUST release the newly acquired replacement claim instead of leaking it until lease expiry.
        self.executor.spawns.clear()
        self.executor.audits.clear()
        orig_acquire = self.ledger.acquire_claim
        claim_calls = {"n": 0}

        def acquire_then_expire(claim_obj):
            claim_calls["n"] += 1
            acquired = orig_acquire(claim_obj)
            if claim_calls["n"] == 2:
                time.sleep(1.1)
            return acquired

        timeout_spec = self.spec("pair", runners=["codex"], pair_timeout_secs=1.0, max_pair_cycles=2)
        with patch.object(self.ledger, "acquire_claim", side_effect=acquire_then_expire), patch("sys.stderr", io.StringIO()):
            res_to = self.orchestrator(timeout_spec).execute()
        self.assertEqual(claim_calls["n"], 2)
        self.assertEqual(res_to["detail"], "pair_timeout")
        self.assertEqual([t.runner for t in self.executor.spawns if t.role == "driver"], ["codex"])
        self.assertEqual(self.ledger.list_active_claims(res_to["run_id"]), [])

    def test_substantive_failing_audit_quoting_quota_text_is_not_treated_as_quota_exhaustion(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        self.executor.on_audit = lambda _dir, _runner, _sha: {
            "passed": False,
            "decision": "fail",
            "summary": "Audit failed: quota detector missed insufficient_quota",
            "defects": ["You exceeded your current quota was mishandled"],
        }
        with patch("sys.stderr", io.StringIO()):
            result = self.orchestrator(self.spec("audit", runners=["codex"])).execute()
        self.assertFalse(result["passed"])
        self.assertEqual(result["audit"]["decision"], "fail")
        self.assertEqual([a[1] for a in self.executor.audits], ["claude"])
        self.assertEqual(self.events(result, "runner.failover"), [])

    def test_failover_redacts_quoted_json_api_key_in_event_and_handoff(self):
        self.executor.available_runners = ["codex", "claude"]
        raw_error = '{"api_key": "demo_secret_887766", "error": "insufficient_quota"}'
        self.executor.on_wait = lambda task, _round: (
            {"ok": False, "status": "QUOTA_EXHAUSTED", "error": raw_error}
            if task.runner == "codex"
            else None
        )
        spec = self.spec("solo", runners=["codex"], qa_policy=QaPolicy(skip_audit=True))
        with patch("sys.stderr", io.StringIO()):
            result = self.orchestrator(spec).execute()
        self.assertTrue(result["ok"], result)
        excerpt = self.events(result, "runner.failover")[0].payload["error_excerpt"]
        self.assertNotIn("demo_secret_887766", excerpt)
        self.assertIn("<REDACTED_SECRET>", excerpt)
        self.assertNotIn("demo_secret_887766", self.executor.spawns[1].description)
        self.assertNotIn(excerpt, self.executor.spawns[1].description)
        self.assertIsNone(detect_quota_exhausted(self.executor.spawns[1].description))

    def test_pair_qa_repair_rejects_mock_and_navigator_family(self):
        self.executor.available_runners = ["codex", "claude", "mock"]
        verify_calls = {"n": 0}
        codex_waits = {"n": 0}

        def on_verify(*_args):
            verify_calls["n"] += 1
            if verify_calls["n"] == 1:
                return VerifyResult("fake", "check", "", "pass", exit_code=0)
            return VerifyResult("fake", "check", "", "fail", exit_code=1, output_tail="post-consensus QA failure")

        def on_wait(task, _round):
            if task.role == "driver" and task.runner == "codex":
                codex_waits["n"] += 1
                if codex_waits["n"] >= 2:
                    return {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "You exceeded your current quota"}
            return None

        self.executor.on_verify = on_verify
        self.executor.on_wait = on_wait
        self.executor.navigator_reply = lambda handle: {
            "decision": "pass", "passed": True, "subject_sha": handle["subject_sha"], "defects": [],
        }
        spec = self.spec(
            "pair",
            runners=["codex"],
            max_pair_cycles=2,
            qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=2),
        )
        with patch("sys.stderr", io.StringIO()):
            res = self.orchestrator(spec).execute()
        self.assertFalse(res["ok"])
        spawned_drivers = [t.runner for t in self.executor.spawns if t.role == "driver"]
        self.assertNotIn("mock", spawned_drivers)
        self.assertNotIn("claude", spawned_drivers)

    def test_pair_navigator_teardown_failure_aborts_navigator_replacement(self):
        self.executor.available_runners = ["codex", "claude", "agy"]
        self.executor.supports_persistent_navigator = True
        self.executor.navigator_reply = lambda _handle: {
            "passed": False, "decision": "inconclusive",
            "failure_domain": "quota_exhausted", "summary": "Claude usage limit reached",
        }
        self.executor.cleanup_worker = lambda handle, prune_empty_worktree=False: (
            {"ok": False, "errors": ["nav still running"]}
            if handle["task"].role == "navigator"
            else {"ok": True, "errors": []}
        )
        with patch("sys.stderr", io.StringIO()):
            res = self.orchestrator(self.spec("pair", runners=["codex"], max_pair_cycles=1)).execute()
        self.assertFalse(res["ok"])
        self.assertEqual([t.runner for t in self.executor.spawns if t.role == "navigator"], ["claude"])
        self.assertEqual(self.events(res, "runner.failover"), [])

    def test_fleet_placement_skips_node_where_runner_is_backed_off(self):
        from hflow.contracts import FleetConfig, FleetNode, RunnerHealth

        node_backed_off = FleetNode(
            "node-bad", "node-bad", online=True, is_local=False,
            available_clis=["claude"], active_jobs=0, load1=0.1, ncpu=8,
        )
        node_healthy = FleetNode(
            "node-good", "node-good", online=True, is_local=False,
            available_clis=["claude"], active_jobs=1, load1=0.5, ncpu=8,
        )
        self.ledger.upsert_runner_health(
            RunnerHealth(
                "claude",
                host_id="node-bad",
                status="blocked",
                failure_domain="quota_exhausted",
                retry_after=time.time() + 1800,
            )
        )
        spec = self.spec(
            "solo",
            runners=["claude"],
            fleet=FleetConfig(
                target_host="auto", preferred_nodes=["node-bad", "node-good"], allow_remote_spillover=True,
            ),
            qa_policy=QaPolicy(skip_audit=True),
        )
        orch = self.orchestrator(spec)
        orch.fleet_nodes = [node_backed_off, node_healthy]
        orch._profiles["claude"] = RunnerProfile(
            id="claude",
            adapter="ssh_tmux",
            binary="claude",
            model_id="",
            model_family="claude",
            tier="high",
            quota_bucket="anthropic",
            supports_readonly=True,
        )
        orch.run_id = self.ledger.create_run(spec, base_sha=self.base, target_ref="HEAD", resolved_mode="solo")["run_id"]
        attempt = orch._prepare("job", "claude", mode="solo", base_sha=self.base, work_dir=str(self.repo), branch="b1")
        self.assertIsNotNone(attempt.task.node)
        self.assertEqual(attempt.task.node.id, "node-good")

    def test_fleet_admission_agrees_with_pinned_host_backoff(self):
        from hflow.contracts import FleetConfig, FleetNode, RunnerHealth

        class LiveExecutor:
            pass

        pinned = FleetNode(
            "node-pin", "node-pin", online=True, is_local=False,
            available_clis=["codex", "claude"], active_jobs=0, load1=0.1, ncpu=8,
        )
        other = FleetNode(
            "node-other", "node-other", online=True, is_local=False,
            available_clis=["codex", "claude"], active_jobs=0, load1=0.1, ncpu=8,
        )
        self.ledger.upsert_runner_health(
            RunnerHealth(
                "codex",
                host_id="node-pin",
                status="blocked",
                failure_domain="quota_exhausted",
                retry_after=time.time() + 1800,
            )
        )
        spec = self.spec(
            "solo",
            runners=["codex", "claude"],
            fleet=FleetConfig(target_host="node-pin"),
            qa_policy=QaPolicy(skip_audit=True),
        )
        orch = self.orchestrator(spec, executor=LiveExecutor())
        orch.fleet_nodes = [pinned, other]
        admitted = orch._runners()
        self.assertNotIn("codex", admitted)
        self.assertIn("claude", admitted)

    def test_race_with_subtasks_preserves_strict_peer_family_exclusions_in_qa(self):
        self.executor.available_runners = ["codex", "claude", "mock"]
        verify_calls = {"n": 0}

        def on_verify(cmd, _dir, _sha):
            if cmd == "check":
                verify_calls["n"] += 1
                # Pass both race candidates (calls 1-2), then fail integration QA (call 3+) so QA fix runs.
                if verify_calls["n"] >= 3:
                    return VerifyResult("fake", "check", "", "fail", exit_code=1, output_tail="integration qa fail")
            return VerifyResult("fake", cmd, "", "pass", exit_code=0)

        def on_wait(task, _round):
            if task.name.startswith("integration"):
                return {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "You exceeded your current quota"}
            return None

        self.executor.on_verify = on_verify
        self.executor.on_wait = on_wait
        spec = self.spec(
            "race",
            runners=["codex", "claude"],
            subtasks=[{"id": "shard-1", "paths": ["s1.txt"], "runner_hint": "codex"}],
            qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=2),
        )
        with patch("sys.stderr", io.StringIO()):
            res = self.orchestrator(spec).execute()
        self.assertFalse(res["ok"])
        integ_spawns = [t.runner for t in self.executor.spawns if t.name.startswith("integration")]
        self.assertNotIn("mock", integ_spawns)
        self.assertNotIn("claude", integ_spawns)

    def test_preview_includes_delivery_only_when_policy_is_set(self):
        plain = self.orchestrator(self.spec(dry_run=True)).plan_preview()
        self.assertNotIn("delivery", plain)
        judged = self.orchestrator(self.spec(
            dry_run=True, delivery=DeliveryPolicy(autonomy="judge"),
        )).plan_preview()
        self.assertEqual(judged["delivery"]["autonomy"], "judge")
        for key in ("mode", "closeout_mode", "verify_command", "dry_run", "status", "runners"):
            self.assertEqual(judged[key], plain[key])

    def test_manual_mode_stays_awaiting_closeout_with_delivery_engine(self):
        engine = ScriptedDelivery(DeliveryResult(
            delivery_id="dlv-unused", status="delivered", ok=True, summary="should not run",
        ))
        result = self.orchestrator(self.spec(), delivery_engine=engine).execute()
        self.assertEqual(result["status"], "awaiting_closeout")
        self.assertTrue(result["ok"])
        self.assertNotIn("delivery", result)
        self.assertEqual(engine.calls, [])
        self.assertEqual(self.ledger.get_run(result["run_id"])["status"], "awaiting_closeout")

    def test_auto_merge_skips_judge_delivery(self):
        engine = ScriptedDelivery(DeliveryResult(
            delivery_id="dlv-unused", status="delivered", ok=True, summary="should not run",
        ))
        spec = replace(
            self.spec(delivery=DeliveryPolicy(autonomy="judge")),
            closeout_policy=CloseoutPolicy(mode="auto_merge"),
        )
        result = self.orchestrator(spec, delivery_engine=engine).execute()
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["closeout"]["status"], "merged")
        self.assertNotIn("delivery", result)
        self.assertEqual(engine.calls, [])

    def test_judge_delivery_completed(self):
        delivered = DeliveryResult(
            delivery_id="dlv-done", status="delivered", ok=True, summary="shipped",
            closeout={"ok": True, "status": "merged"},
        )
        engine = ScriptedDelivery(delivered)
        result = self.orchestrator(
            self.spec(delivery=DeliveryPolicy(autonomy="judge")), delivery_engine=engine,
        ).execute()
        self.assertEqual(result["status"], "completed")
        self.assertTrue(result["ok"])
        self.assertEqual(result["delivery"]["status"], "delivered")
        self.assertEqual(result["delivery"]["delivery_id"], "dlv-done")
        self.assertEqual(result["closeout"], {"ok": True, "status": "merged"})
        self.assertEqual(len(engine.calls), 1)
        call = engine.calls[0]
        self.assertEqual(call["repo_path"], str(self.repo))
        self.assertEqual(call["target_branch"], "main")
        self.assertEqual(call["subject_sha"], result["subject_sha"])
        self.assertEqual(call["gates"]["qa"]["passed"], True)
        self.assertEqual(call["gates"]["ui_verify"], {"state": "off", "passed": True, "blocked": False})
        self.assertEqual(self.events(result, "closeout_started"), [])
        self.assertEqual(self.ledger.get_run(result["run_id"])["status"], "completed")

    def test_judge_delivery_needs_fix_then_redelivers(self):
        needs_fix = DeliveryResult(
            delivery_id="dlv-fix", status="needs_fix", ok=False, summary="repair the helper",
            verdict={"fix_instructions": ["rename the helper", "add a test"]},
        )
        delivered = DeliveryResult(
            delivery_id="dlv-done", status="delivered", ok=True, summary="shipped",
        )
        engine = ScriptedDelivery(needs_fix, delivered)
        writes = {"n": 0}

        def wait(task, round_idx):
            writes["n"] += 1
            target = Path(task.work_dir) / f"{task.name}.txt"
            target.write_text(f"{task.name}:{round_idx}:{writes['n']}\n", encoding="utf-8")
            git(task.work_dir, "add", "--", target.name)
            git(task.work_dir, "commit", "-qm", f"{task.name} step {writes['n']}")
            return {"returncode": 0, "summary": f"{task.name} step {writes['n']}"}

        self.executor.on_wait = wait
        result = self.orchestrator(
            self.spec(delivery=DeliveryPolicy(autonomy="judge", max_fix_rounds=1)),
            delivery_engine=engine,
        ).execute()
        self.assertEqual(result["status"], "completed")
        self.assertTrue(result["ok"])
        self.assertEqual(result["delivery"]["delivery_id"], "dlv-done")
        self.assertEqual(len(engine.calls), 2)
        self.assertEqual(
            [item[0] for item in self.executor.verifications],
            ["check", "check"],
        )
        self.assertIn(("driver", 1, "rename the helper\nadd a test"), self.executor.messages)
        self.assertNotEqual(engine.calls[0]["subject_sha"], engine.calls[1]["subject_sha"])
        self.assertEqual(engine.calls[1]["subject_sha"], result["subject_sha"])
        self.assertEqual(engine.calls[1]["subject_sha"], self.executor.verifications[1][2])
        self.assertEqual(self.events(result, "closeout_started"), [])

    def test_judge_delivery_needs_human_blocks_with_escalation_report(self):
        waiting = DeliveryResult(
            delivery_id="dlv-human", status="needs_human", ok=False, summary="need a product decision",
        )
        engine = ScriptedDelivery(waiting)
        result = self.orchestrator(
            self.spec(delivery=DeliveryPolicy(autonomy="strict")), delivery_engine=engine,
        ).execute()
        self.assertEqual(result["status"], "blocked")
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "need a product decision")
        self.assertIn("needs_human", result["escalation_report"])
        self.assertIn("need a product decision", result["escalation_report"])
        self.assertEqual(result["delivery"]["status"], "needs_human")
        self.assertEqual(len(engine.calls), 1)
        self.assertEqual(self.executor.messages, [])
        self.assertEqual(self.ledger.get_run(result["run_id"])["status"], "blocked")

    def test_unresolved_auto_delivery_uses_matched_repo_rule(self):
        class _Pack:
            delivery = {"autonomy": "judge", "target_branch": "pack-branch"}

        delivered = DeliveryResult(delivery_id="dlv-rule", status="delivered", ok=True, summary="shipped")
        engine = ScriptedDelivery(delivered)
        spec = self.spec(delivery=DeliveryPolicy.from_dict({"target_branch": "spec-branch"}))
        orchestrator = self.orchestrator(spec, delivery_engine=engine)
        orchestrator._repo_rules = [_Pack()]
        result = orchestrator.execute()
        self.assertEqual(result["status"], "completed")
        self.assertTrue(result["ok"])
        self.assertEqual(engine.calls[0]["target_branch"], "spec-branch")

        manual = ScriptedDelivery(delivered)
        pinned = self.spec(delivery=DeliveryPolicy.from_dict({"autonomy": "manual"}))
        pinned_orchestrator = self.orchestrator(pinned, delivery_engine=manual)
        pinned_orchestrator._repo_rules = [_Pack()]
        pinned_result = pinned_orchestrator.execute()
        self.assertEqual(pinned_result["status"], "awaiting_closeout")
        self.assertEqual(manual.calls, [])

    def test_orphaned_claim_from_dead_terminal_is_auto_reaped_on_new_run(self):
        from hflow.contracts import WriteClaim
        now = time.time()
        ws = str(self.repo.resolve())
        dead_run = self.ledger.create_run(self.spec("solo", runners=["agy"]))["run_id"]
        self.ledger.update_run_status(dead_run, "running")
        self.ledger.register_attempt(
            dead_run, "orphan-task", "att-orphan", runner="agy", terminal_id="t9gone", status="running",
        )
        self.ledger.acquire_claim(
            WriteClaim("claim-orphan", dead_run, "orphan-task", "att-orphan", ws, [], now + 3600),
        )

        # Live terminal still blocks conflicting shared run
        with patch("hflow.formations.v1_driver._hc_terminal_confirmed_gone", return_value=False), \
                patch("sys.stderr", io.StringIO()):
            blocked = self.orchestrator(
                self.spec("solo", runners=["agy"], isolation="shared", qa_policy=QaPolicy(skip_audit=True))
            ).execute()
        self.assertFalse(blocked["ok"])
        self.assertIn("claim-orphan", blocked.get("error", "") + str(blocked))

        # Confirmed dead terminal is automatically reaped so the new shared run succeeds cleanly
        with patch("hflow.formations.v1_driver._hc_terminal_confirmed_gone", side_effect=lambda tid: tid == "t9gone"), \
                patch("sys.stderr", io.StringIO()):
            recovered = self.orchestrator(
                self.spec("solo", runners=["agy"], isolation="shared", qa_policy=QaPolicy(skip_audit=True))
            ).execute()
        self.assertTrue(recovered["ok"], recovered)
        self.assertEqual(self.ledger.list_active_claims(workspace=ws), [])

    def _high_tier_home(self) -> None:
        home = Path(os.environ["HFLOW_HOME"])
        home.mkdir(parents=True, exist_ok=True)
        (home / "config.json").write_text(json.dumps({
            "default_max_concurrent": 8,
            "model_stack": {
                "tiers": {"high": ["cursor-mid", "codex", "agy", "cursor-high"]},
            },
        }), encoding="utf-8")

    def _degraded_stats(self) -> dict[str, RunnerTelemetryStats]:
        return {
            "cursor-high": RunnerTelemetryStats(
                key="cursor-high", total=8, ok_count=1, recent_failures=4, reliability=0.12, degraded=True,
            ),
            "claude": RunnerTelemetryStats(
                key="claude", total=8, ok_count=0, recent_failures=5, reliability=0.0, degraded=True,
            ),
            "cursor-mid": RunnerTelemetryStats(
                key="cursor-mid", total=8, ok_count=8, recent_failures=0, reliability=0.95, degraded=False,
            ),
        }

    def _seed_degraded_ledger(self) -> None:
        for _ in range(6):
            self.ledger.record_runner_telemetry(
                runner_id="claude", ok=False, cli="claude", failure_domain="runtime",
            )
            self.ledger.record_runner_telemetry(
                runner_id="cursor-high", ok=False, cli="cursor-agent",
                model_id="claude-opus-5-5-high", model_family="claude", failure_domain="runtime",
            )
        for _ in range(6):
            self.ledger.record_runner_telemetry(
                runner_id="cursor-mid", ok=True, cli="cursor-agent",
                model_id="grok-4.7-xhigh", model_family="grok",
            )
            self.ledger.record_runner_telemetry(
                runner_id="codex", ok=True, cli="codex", model_family="openai",
            )
            self.ledger.record_runner_telemetry(
                runner_id="agy", ok=True, cli="agy", model_family="gemini",
            )

    def test_turbo_interleave_keeps_degraded_cursor_high_behind_healthy_cursor_mid(self):
        profiles = [
            RunnerProfile("cursor-high", "cursor-agent", "cursor-agent", "claude-opus-5-5-high", "claude", tier="high", quota_bucket="cursor"),
            RunnerProfile("codex", "codex", "codex", "gpt", "openai", tier="high", quota_bucket="openai"),
            RunnerProfile("cursor-mid", "cursor-agent", "cursor-agent", "grok-4.7-xhigh", "grok", tier="high", quota_bucket="cursor"),
            RunnerProfile("claude", "claude", "claude", "", "claude", tier="high", quota_bucket="anthropic"),
        ]
        self.executor.available_runners = None

        def healthy(_candidates, **_kwargs):
            return list(profiles)

        for profile in ("balanced", "turbo"):
            with self.subTest(profile=profile, telemetry="empty"):
                orch = self.orchestrator(self.spec("decompose", profile=profile))
                orch.resources.healthy_runners = healthy
                orch._quality_telemetry = lambda: {}
                ordered = orch._runners()
                if profile == "balanced":
                    self.assertEqual(ordered, [item.id for item in profiles])
                else:
                    self.assertEqual(ordered, ["cursor-high", "codex", "claude", "cursor-mid"])
            with self.subTest(profile=profile, telemetry="degraded"):
                orch = self.orchestrator(self.spec("decompose", profile=profile))
                orch.resources.healthy_runners = healthy
                orch._quality_telemetry = lambda: self._degraded_stats()
                ordered = orch._runners()
                self.assertLess(ordered.index("cursor-mid"), ordered.index("cursor-high"))
                self.assertLess(ordered.index("codex"), ordered.index("cursor-high"))
                self.assertLess(ordered.index("cursor-mid"), ordered.index("claude"))
                self.assertEqual(ordered[:2], ["codex", "cursor-mid"])

    def test_decompose_picks_healthy_cursor_mid_ahead_of_degraded_runners(self):
        self._high_tier_home()
        self._seed_degraded_ledger()
        self.executor.available_runners = None
        present = {"codex", "claude", "agy", "cursor-agent", "grok", "omp"}
        subtasks = [{"id": f"s{i}", "paths": [f"s{i}.txt"]} for i in range(1, 9)]
        degraded = {"cursor-high", "claude"}

        def usable(profile):
            return RunnerHealth(profile.id, status="healthy")

        with patch("hflow.formations.shutil.which", side_effect=lambda binary: f"/bin/{binary}" if binary in present else None), \
                patch("hflow.v1_driver.cursor_agent_is_unified", return_value=False), \
                patch("hflow.resources.ResourceManager._probe_profile_health", lambda _self, profile: usable(profile)):
            for profile in ("balanced", "turbo"):
                for complexity in ("complex", "medium"):
                    with self.subTest(profile=profile, complexity=complexity):
                        spec = self.spec(
                            "decompose", profile=profile, complexity=complexity, subtasks=subtasks,
                        )
                        spec = replace(spec, fleet=replace(spec.fleet, local_max_concurrent_override=8))
                        orch = self.orchestrator(spec)
                        orch.no_viz = True
                        ordered = orch._runners()
                        self.assertIn("cursor-mid", ordered)
                        self.assertLess(ordered.index("cursor-mid"), ordered.index("cursor-high"))
                        result = orch.execute()
                        self.assertEqual(result["status"], "awaiting_closeout", result)
                        picked = [
                            row["runner"] for row in self.ledger.list_attempts(result["run_id"])
                            if row["task_id"] in {f"s{i}" for i in range(1, 9)}
                        ]
                        self.assertEqual(picked[0], "cursor-mid")
                        self.assertGreaterEqual(len(picked), 8)
                        self.assertTrue(degraded.isdisjoint(picked[:8]))

    def test_race_admits_healthy_high_tier_cursor_mid(self):
        self._high_tier_home()
        self._seed_degraded_ledger()
        self.executor.available_runners = None
        present = {"codex", "claude", "agy", "cursor-agent", "grok", "omp"}

        def usable(profile):
            return RunnerHealth(profile.id, status="healthy")

        with patch("hflow.formations.shutil.which", side_effect=lambda binary: f"/bin/{binary}" if binary in present else None), \
                patch("hflow.v1_driver.cursor_agent_is_unified", return_value=False), \
                patch("hflow.resources.ResourceManager._probe_profile_health", lambda _self, profile: usable(profile)):
            for profile in ("balanced", "turbo"):
                with self.subTest(profile=profile):
                    spec = self.spec("race", profile=profile)
                    orch = self.orchestrator(spec)
                    orch.no_viz = True
                    result = orch.execute()
                    self.assertTrue(result.get("ok") or result.get("status") == "awaiting_closeout", result)
                    picked = [
                        row["runner"] for row in self.ledger.list_attempts(result["run_id"])
                        if row["role"] == "candidate"
                    ]
                    self.assertIn("cursor-mid", picked)
                    self.assertEqual(picked[0], "cursor-mid")
                    self.assertLess(picked.index("cursor-mid"), picked.index("cursor-high") if "cursor-high" in picked else len(picked))

    def test_decompose_honors_explicit_degraded_runner_and_ignores_failed_prepare(self):
        self._high_tier_home()
        self._seed_degraded_ledger()
        self.executor.available_runners = None
        present = {"codex", "claude", "agy", "cursor-agent", "grok", "omp"}

        def usable(profile):
            return RunnerHealth(profile.id, status="healthy")

        subtasks = [{"id": f"s{i}", "paths": [f"s{i}.txt"]} for i in range(1, 3)]
        with patch("hflow.formations.shutil.which", side_effect=lambda binary: f"/bin/{binary}" if binary in present else None), \
                patch("hflow.v1_driver.cursor_agent_is_unified", return_value=False), \
                patch("hflow.resources.ResourceManager._probe_profile_health", lambda _self, profile: usable(profile)):
            spec = self.spec(
                "decompose",
                runners=["cursor-high", "codex"],
                subtasks=subtasks,
                qa_policy=QaPolicy(skip_audit=True),
            )
            orch = self.orchestrator(spec)
            orch.no_viz = True
            result = orch.execute()
            self.assertEqual(result["status"], "awaiting_closeout", result)
            picked = [
                row["runner"] for row in self.ledger.list_attempts(result["run_id"])
                if row["task_id"] in {"s1", "s2"}
            ]
            # cursor-high is degraded in telemetry, but explicitly requested first in spec.runners
            self.assertEqual(picked[0], "cursor-high")

            # A failed _prepare must not increment assigned_runner_counts and bias later shards.
            seq_tasks = [
                {"id": "w1", "paths": ["w1.txt"]},
                {"id": "w2", "paths": ["w2.txt"]},
            ]
            spec2 = self.spec("decompose", subtasks=seq_tasks, qa_policy=QaPolicy(skip_audit=True))
            spec2 = replace(spec2, fleet=replace(spec2.fleet, local_max_concurrent_override=1))
            orch2 = self.orchestrator(spec2)
            orch2.no_viz = True
            orig_prepare = orch2._prepare
            prepared_runners: list[str] = []
            failed_once = {"done": False}

            def flaky_prepare(name, runner, *args, **kwargs):
                prepared_runners.append(runner)
                if not failed_once["done"]:
                    failed_once["done"] = True
                    raise RuntimeError("transient prepare failure")
                return orig_prepare(name, runner, *args, **kwargs)

            with patch.object(orch2, "_prepare", side_effect=flaky_prepare):
                res2 = orch2.execute()
            self.assertEqual(res2["status"], "failed")
            # A failed prepare consumes no assignment, even when the leading healthy slot changes with telemetry.
            self.assertEqual(len(prepared_runners), 2)
            self.assertEqual(prepared_runners[0], prepared_runners[1])
            self.assertNotIn(prepared_runners[0], {"cursor-high", "claude"})

    def test_decompose_shard_briefing_uses_shard_scoped_repo_rules(self):
        from hflow import repo_rules

        # Without rule packs, decompose worker shard still receives SHARD_SCOPE_TEST_CONSTRAINT.
        plain_spec = self.spec("decompose", criteria=["Keep user goal"], subtasks=self.dag()[:1])
        plain_orch = self.orchestrator(plain_spec)
        plain_orch.run_id = self.ledger.create_run(
            plain_spec, base_sha=self.base, target_ref="HEAD", resolved_mode="decompose",
        )["run_id"]
        plain_shard = plain_orch._prepare(
            "s1", "codex", mode="decompose", base_sha=self.base, work_dir=str(self.repo),
            branch="b-plain", role="shard", checks=["check a"],
        )
        self.assertIn(repo_rules.SHARD_SCOPE_TEST_CONSTRAINT, plain_shard.task.description)
        self.assertIn("Keep user goal", plain_shard.task.description)

        # With a matched rule pack, shards drop repo-level criteria/verify/blocks while
        # integrator and solo keep the full pack.
        install_rule_pack(
            self, self.root / "home", briefing_markdown="Use the house style.",
            constraints=["Keep API stable"], acceptance_criteria=["Repo closeout gate"],
            extra_verify_commands=["make full-lint"],
        )
        spec = self.spec("decompose", criteria=["Keep user goal"], subtasks=self.dag()[:1])
        orch = self.orchestrator(spec)
        orch.run_id = self.ledger.create_run(
            spec, base_sha=self.base, target_ref="HEAD", resolved_mode="decompose",
        )["run_id"]
        shard = orch._prepare(
            "s1", "codex", mode="decompose", base_sha=self.base, work_dir=str(self.repo),
            branch="b-shard", role="shard", checks=["check a"],
        )
        self.assertIn(repo_rules.SHARD_SCOPE_TEST_CONSTRAINT, shard.task.description)
        self.assertIn("Keep API stable", shard.task.description)
        self.assertIn("Keep user goal", shard.task.description)
        self.assertNotIn("Repo closeout gate", shard.task.description)
        self.assertNotIn("make full-lint", shard.task.description)
        self.assertNotIn("Use the house style.", shard.task.description)

        integrator = orch._prepare(
            "int", "codex", mode="decompose", base_sha=self.base, work_dir=str(self.repo),
            branch="b-int", role="integrator", checks=["check all"],
        )
        self.assertIn("Repo closeout gate", integrator.task.description)
        self.assertIn("make full-lint", integrator.task.description)
        self.assertIn("Use the house style.", integrator.task.description)
        self.assertNotIn(repo_rules.SHARD_SCOPE_TEST_CONSTRAINT, integrator.task.description)

        solo = orch._prepare(
            "solo", "codex", mode="solo", base_sha=self.base, work_dir=str(self.repo),
            branch="b-solo", role="worker", checks=["check"],
        )
        self.assertIn("Repo closeout gate", solo.task.description)
        self.assertIn("make full-lint", solo.task.description)
        self.assertIn("Use the house style.", solo.task.description)

    def test_qa_fix_briefing_skips_full_verify_closeout_rules_multi_agent_and_acquires_claim(self):
        from hflow import repo_rules, v1_driver
        from hflow.executor import HerdrFleetWorkerExecutor
        from hflow.formations import QA_FIX_SCOPE_CONSTRAINT

        install_rule_pack(
            self, self.root / "home", briefing_markdown="Use the house style.",
            constraints=["Keep API stable"], acceptance_criteria=["Repo closeout gate"],
            extra_verify_commands=["make full-lint"],
        )
        full_verify = "python3 scripts/check.py --tier all --build-verify"
        spec = self.spec(
            "decompose",
            verify_command=full_verify,
            criteria=["Keep user goal"],
            subtasks=self.dag()[:1],
            profile="turbo",
        )
        orch = self.orchestrator(spec)
        orch.run_id = self.ledger.create_run(
            spec, base_sha=self.base, target_ref="HEAD", resolved_mode="decompose",
        )["run_id"]
        # Seed a decompose board whose shard IDs do NOT include spec.task_id ("task-1").
        from hflow.contracts import BoardTask
        orch.memory.create_board(orch.run_id, [BoardTask(id="a", title="a", allowed_paths=["a.txt"])])

        for checks in ([], None):
            with self.subTest(checks=checks):
                qa_fix = orch._prepare(
                    "int-fix-1", "agy", mode="decompose", base_sha=self.base, work_dir=str(self.repo),
                    branch="b-int", role="qa_fix", checks=checks,
                )
                self.assertEqual(qa_fix.task.role, "qa_fix")
                self.assertIn(QA_FIX_SCOPE_CONSTRAINT, qa_fix.task.description)
                self.assertIn("Keep API stable", qa_fix.task.description)
                self.assertIn("Keep user goal", qa_fix.task.description)
                self.assertNotIn(full_verify, qa_fix.task.description)
                self.assertNotIn("Repo closeout gate", qa_fix.task.description)
                self.assertNotIn("make full-lint", qa_fix.task.description)
                self.assertNotIn("Use the house style.", qa_fix.task.description)
                self.assertNotIn(repo_rules.SHARD_SCOPE_TEST_CONSTRAINT, qa_fix.task.description)

                ex = HerdrFleetWorkerExecutor(spec, ledger=self.ledger, resources=orch.resources)
                prompt = ex._prompt(qa_fix.task)
                self.assertNotIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, prompt)

                # _claim() must take the direct acquire_claim path like integrator and not fail on the board.
                claim = orch._claim(qa_fix)
                self.assertIsNotNone(claim)
                self.ledger.release_claim(claim.claim_id)

    def test_qa_closeout_dispatches_qa_fix_role_with_scoped_briefing(self):
        from hflow.formations import QA_FIX_SCOPE_CONSTRAINT

        install_rule_pack(
            self, self.root / "home", briefing_markdown="Full repo handbook.",
            constraints=["Keep API stable"], acceptance_criteria=["Repo closeout gate"],
            extra_verify_commands=["make full-lint"],
        )
        full_verify = "python3 scripts/check.py --tier all --build-verify"
        executor = FakeExecutor(self.root, self.ledger)
        verify_calls = 0

        def on_verify(command, _work_dir, sha):
            nonlocal verify_calls
            verify_calls += 1
            if verify_calls == 1:
                return VerifyResult("qa", command, sha, "fail", exit_code=1, output_tail="unit test failed")
            return VerifyResult("qa", command, sha, "pass", exit_code=0, output_tail="ok")

        def on_wait(task, _handle):
            target = Path(task.work_dir) / "fix.txt"
            target.write_text("fixed\n", encoding="utf-8")
            git(task.work_dir, "add", "--", "fix.txt")
            git(task.work_dir, "commit", "-qm", "apply qa fix")
            return {"returncode": 0}

        executor.on_verify = on_verify
        executor.on_wait = on_wait

        spec = self.spec(
            "decompose",
            verify_command=full_verify,
            criteria=["Keep user goal"],
            qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=2),
        )
        orch = self.orchestrator(spec, executor=executor)
        orch.mode = "decompose"
        orch.run_id = self.ledger.create_run(
            spec, base_sha=self.base, target_ref="HEAD", resolved_mode="decompose",
        )["run_id"]
        from hflow.contracts import BoardTask
        orch.memory.create_board(orch.run_id, [BoardTask(id="a", title="a", allowed_paths=["a.txt"])])

        int_dir = executor.create_worktree(str(self.repo), "hf-int", source_dir=str(self.repo), base_sha=self.base)
        integrator_task = WorkerTask(
            "integrator", "codex", int_dir, branch="hf-int",
            role="integrator", run_id=orch.run_id, task_id=spec.task_id, base_sha=self.base,
        )
        integrator = _Attempt(integrator_task, sha=self.base)
        outcome = orch._qa_closeout(integrator, ["claude"])
        self.assertTrue(outcome["ok"], outcome)
        self.assertEqual(len(executor.spawns), 1)
        fixer = executor.spawns[0]
        self.assertEqual(fixer.role, "qa_fix")
        self.assertIn(QA_FIX_SCOPE_CONSTRAINT, fixer.description)
        self.assertIn("Keep API stable", fixer.description)
        self.assertNotIn(full_verify, fixer.description)
        self.assertNotIn("Repo closeout gate", fixer.description)
        self.assertNotIn("make full-lint", fixer.description)
        self.assertNotIn("Full repo handbook.", fixer.description)

    def test_qa_escalation_picks_alternate_runner_for_missing_or_formation_escalation(self):
        actions = iter([
            {
                "action": "switch_runner",
                "next_runner": "",
                "next_mode": "solo",
                "reason": "score plateau",
            },
            {
                "action": "escalate_formation",
                "next_runner": "claude",
                "next_mode": "pair",
                "reason": "Round 4 stalled",
            },
            {
                "action": "switch_runner",
                "next_runner": "nonexistent-runner",
                "next_mode": "solo",
                "reason": "invalid next runner",
            },
        ])
        fix_runners: list[str] = []

        def fake_qa_loop(
            qa_spec, *, work_dir, primary_runner, run_verify_fn, run_audit_fn, run_fix_fn, escalate_fn, **_kw
        ):
            runner = primary_runner
            for rnd in range(1, 4):
                action = next(actions)
                action.update(round=rnd, primary_runner=runner, current_mode="solo")
                update = escalate_fn(action)
                self.assertTrue(update.get("applied"), (rnd, action, update))
                runner = update["primary_runner"]
                fix_runners.append(runner)
            return {
                "passed": True, "round": 3, "max_rounds": qa_spec.qa_policy.max_fix_rounds,
                "escalations": [], "last_verdict": AuditVerdict(True, True, "ok", "ok", subject_sha=self.base).to_dict(),
                "circuit_breaker": None,
            }

        self.executor.available_runners = ["codex", "claude", "gemini"]
        spec = self.spec(
            "solo",
            runners=["codex", "claude", "gemini"],
            qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=5),
        )
        orch = self.orchestrator(spec)
        with patch("hflow.formations.run_qa_loop", side_effect=fake_qa_loop), \
                patch.object(orch, "_pick_failover_runner", wraps=orch._pick_failover_runner) as pick_spy:
            result = orch.execute()
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(fix_runners), 3)
        self.assertNotEqual(fix_runners[0], "codex")
        self.assertNotEqual(fix_runners[1], fix_runners[0])
        self.assertNotEqual(fix_runners[2], fix_runners[1])
        self.assertEqual(pick_spy.call_count, 3)

    def test_cross_run_host_concurrency_cap_and_auto_local_first(self):
        from hflow.contracts import FleetConfig, FleetNode

        local_node = FleetNode(
            "local", "local", online=True, is_local=True,
            available_clis=["claude"], active_jobs=0, load1=0.8, ncpu=4,
        )
        remote_node = FleetNode(
            "node-remote", "node-remote", online=True, is_local=False,
            available_clis=["claude"], active_jobs=0, load1=0.0, ncpu=8,
        )
        other_spec = self.spec("solo", runners=["claude"])
        other_run = self.ledger.create_run(
            other_spec, base_sha=self.base, target_ref="HEAD", resolved_mode="solo",
        )["run_id"]
        self.ledger.update_run_status(other_run, "running")
        self.ledger.register_attempt(
            other_run, "ext-1", "att-ext-1", runner="claude", role="worker",
            host="local", work_dir=str(self.repo), branch="ext-b1",
        )
        self.ledger.update_attempt("att-ext-1", status="running")

        spec = self.spec(
            "decompose",
            runners=["claude"],
            fleet=FleetConfig(
                target_host="auto",
                allow_remote_spillover=True,
                preferred_nodes=[],
                default_max_concurrent=2,
                machine_concurrency={"local": 2, "node-remote": 1},
            ),
            subtasks=self.dag()[:2],
        )
        orch = self.orchestrator(spec)
        orch.fleet_nodes = [local_node, remote_node]
        orch._profiles["claude"] = RunnerProfile(
            id="claude", adapter="cli", binary="claude", model_id="",
            model_family="claude", tier="high", quota_bucket="anthropic", supports_readonly=True,
        )
        orch.run_id = self.ledger.create_run(
            spec, base_sha=self.base, target_ref="HEAD", resolved_mode="decompose",
        )["run_id"]

        # 1) External running count excludes current run.
        self.assertEqual(orch._external_running_by_host(), {"local": 1})

        with self._stub_local_cli({"claude": "/fake/bin/claude"}):
            # 2) auto with no preferred_nodes picks local first while local still has spare capacity
            # (even though remote has lower load1=0.0 vs local load1=0.8).
            first = orch._prepare("job-1", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b1")
            self.assertEqual(first.task.node.id, "local")

            # 3) Second external local job saturates local (2/2), so auto spills to remote.
            self.ledger.register_attempt(
                other_run, "ext-2", "att-ext-2", runner="claude", role="worker",
                host="local", work_dir=str(self.repo), branch="ext-b2",
            )
            self.ledger.update_attempt("att-ext-2", status="running")
            second = orch._prepare("job-2", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b2")
            self.assertEqual(second.task.node.id, "node-remote")

        # 4) Even when external jobs saturate ALL hosts, shared decompose still runs at least 1
        # shard (never starves _wave_budget to 0).
        self.ledger.register_attempt(
            other_run, "ext-3", "att-ext-3", runner="claude", role="worker",
            host="local", work_dir=str(self.repo), branch="ext-b3",
        )
        self.ledger.update_attempt("att-ext-3", status="running")
        self.ledger.register_attempt(
            other_run, "ext-4", "att-ext-4", runner="claude", role="worker",
            host="node-remote", work_dir=str(self.repo), branch="ext-b4",
        )
        self.ledger.update_attempt("att-ext-4", status="running")
        wave_sizes: list[int] = []
        active_now = 0
        lock = threading.Lock()

        def track_spawn(_task):
            nonlocal active_now
            with lock:
                active_now += 1
                wave_sizes.append(active_now)

        def track_wait(_task, _round):
            nonlocal active_now
            with lock:
                active_now -= 1

        self.executor.on_spawn = track_spawn
        self.executor.on_wait = track_wait
        budget_spec = self.spec(
            "decompose",
            isolation="shared",
            fleet=FleetConfig(local_max_concurrent_override=2),
            subtasks=self.dag()[:2],
        )
        budget_res = self.orchestrator(budget_spec).execute()
        self.assertEqual(budget_res["status"], "awaiting_closeout", budget_res)
        self.assertEqual(max(wave_sizes), 1)

        # 5) Unsupported ledger returns {}.
        bare_orch = self.orchestrator(self.spec("solo"))
        bare_orch.ledger = object()
        self.assertEqual(bare_orch._external_running_by_host(), {})

    def test_cross_run_remote_reconciliation_avoids_double_counting_and_respects_local_herdr(self):
        from hflow.contracts import FleetConfig, FleetNode

        def make_orch(nodes, *, target_host="auto", machine_limits=None, ledger=None):
            spec = self.spec(
                "decompose",
                runners=["claude"],
                fleet=FleetConfig(
                    target_host=target_host,
                    allow_remote_spillover=True,
                    preferred_nodes=[],
                    default_max_concurrent=2,
                    machine_concurrency=machine_limits or {"local": 2, "node-remote": 2},
                ),
                subtasks=self.dag()[:2],
            )
            orch = self.orchestrator(spec)
            if ledger is not None:
                orch.ledger = ledger
            orch.fleet_nodes = list(nodes)
            orch._profiles["claude"] = RunnerProfile(
                id="claude", adapter="cli", binary="claude", model_id="",
                model_family="claude", tier="high", quota_bucket="anthropic", supports_readonly=True,
            )
            if ledger is None:
                orch.run_id = self.ledger.create_run(
                    spec, base_sha=self.base, target_ref="HEAD", resolved_mode="decompose",
                )["run_id"]
            return orch

        other_run = self.ledger.create_run(
            self.spec("solo", runners=["claude"]),
            base_sha=self.base, target_ref="HEAD", resolved_mode="solo",
        )["run_id"]
        self.ledger.update_run_status(other_run, "running")

        # 1) 2-slot remote host with active_jobs=1, active_sessions=["hf-run-attempt-1"] AND
        #    1 matching external ledger attempt -> NOT double-counted (1 slot remains).
        self.ledger.register_attempt(
            other_run, "t1", "att-remote-1", runner="claude", role="worker",
            host="node-remote", work_dir=str(self.repo), branch="b-ext-1",
            terminal_id="hf-run-attempt-1", status="running",
        )
        remote_matched = FleetNode(
            "node-remote", "node-remote", online=True, is_local=False,
            available_clis=["claude"], active_jobs=1,
            active_sessions=["hf-run-attempt-1"], max_concurrent=2,
        )
        orch1 = make_orch([remote_matched], target_host="auto")
        self.assertEqual(orch1._compute_wave_budget(shared=False), 1)
        picked = orch1._prepare("job-1", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b1")
        self.assertEqual(picked.task.node.id, "node-remote")
        # Explicit target_host also honors active_jobs without double-counting.
        remote_4slot = replace(remote_matched, max_concurrent=4)
        orch1_explicit = make_orch(
            [remote_4slot], target_host="node-remote", machine_limits={"node-remote": 4},
        )
        self.assertEqual(orch1_explicit._compute_wave_budget(shared=False), 3)

        # 2) Same with legacy unidentified attempt (terminal_id="") + active_jobs=1 -> still 1 remaining.
        self.ledger.update_attempt("att-remote-1", status="completed")
        self.ledger.register_attempt(
            other_run, "t2", "att-remote-legacy", runner="claude", role="worker",
            host="node-remote", work_dir=str(self.repo), branch="b-ext-2",
            terminal_id="", status="running",
        )
        orch2 = make_orch([remote_matched], target_host="auto")
        self.assertEqual(orch2._compute_wave_budget(shared=False), 1)
        picked2 = orch2._prepare("job-2", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b2")
        self.assertEqual(picked2.task.node.id, "node-remote")

        # 3) 1 matched attempt + 1 foreign hf-* tmux session -> full (0 slots remaining).
        self.ledger.update_attempt("att-remote-legacy", status="completed")
        self.ledger.register_attempt(
            other_run, "t3", "att-remote-3", runner="claude", role="worker",
            host="node-remote", work_dir=str(self.repo), branch="b-ext-3",
            terminal_id="hf-run-attempt-1", status="running",
        )
        remote_with_foreign = FleetNode(
            "node-remote", "node-remote", online=True, is_local=False,
            available_clis=["claude"], active_jobs=2,
            active_sessions=["hf-run-attempt-1", "hf-foreign-2"], max_concurrent=2,
        )
        orch3 = make_orch([remote_with_foreign], target_host="auto")
        self.assertEqual(
            orch3._reconciled_external_jobs(remote_with_foreign, orch3._external_running_attempts(), {}),
            2,
        )
        with self.assertRaisesRegex(RuntimeError, "No eligible fleet node"):
            orch3._prepare("job-3", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b3")

        # 4) 1 matched attempt + 1 post-probe attempt (not in active_sessions yet) -> full (0 slots).
        self.ledger.register_attempt(
            other_run, "t4", "att-remote-4", runner="claude", role="worker",
            host="node-remote", work_dir=str(self.repo), branch="b-ext-4",
            terminal_id="hf-run-attempt-2", status="running",
        )
        orch4 = make_orch([remote_matched], target_host="auto")
        self.assertEqual(
            orch4._reconciled_external_jobs(remote_matched, orch4._external_running_attempts(), {}),
            2,
        )
        with self.assertRaisesRegex(RuntimeError, "No eligible fleet node"):
            orch4._prepare("job-4", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b4")

        # 5) Local Herdr host (active_jobs=0) with external local attempts respects local cap,
        #    and disjoint local hf-* tmux sessions add on top of Herdr attempts.
        self.ledger.register_attempt(
            other_run, "t5", "att-local-hc-1", runner="claude", role="worker",
            host="local", work_dir=str(self.repo), branch="b-loc-1",
            terminal_id="hc-term-1", status="running",
        )
        local_node = FleetNode(
            "local", "local", online=True, is_local=True,
            available_clis=["claude"], active_jobs=0, active_sessions=[], max_concurrent=2,
        )
        with self._stub_local_cli({"claude": "/fake/bin/claude"}):
            orch5 = make_orch([local_node], target_host="local")
            self.assertEqual(orch5._compute_wave_budget(shared=False), 1)
            picked5 = orch5._prepare("job-5", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b5")
            self.assertEqual(picked5.task.node.id, "local")
            local_with_tmux = replace(local_node, active_jobs=1, active_sessions=["hf-local-tmux-1"])
            orch5_full = make_orch([local_with_tmux], target_host="local")
            self.assertEqual(
                orch5_full._reconciled_external_jobs(local_with_tmux, orch5_full._external_running_attempts(), {}),
                2,
            )
            with self.assertRaisesRegex(RuntimeError, "No eligible fleet node"):
                orch5_full._prepare("job-5b", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b5b")

        # 6) Minimal ledger without list_running_attempts falls back to max(probed, ext) for remote
        #    and probed + ext for local.
        class _CountOnlyLedger:
            def count_running_attempts_by_host(self, *, exclude_run_id=None):
                return {"node-remote": 1, "local": 1}

        orch6 = make_orch([remote_matched, local_with_tmux], ledger=_CountOnlyLedger())
        self.assertEqual(orch6._reconciled_external_jobs(remote_matched, None, {"node-remote": 1}), 1)
        self.assertEqual(orch6._reconciled_external_jobs(local_with_tmux, None, {"local": 1}), 2)

        # 7) _record_spawn falls back to handle['session_name'] when terminal_id/tid are absent.
        self.ledger.update_attempt("att-remote-4", status="completed")
        # 7a) Unnamed probed active_jobs (legacy/mock FleetNode with active_sessions=[]) also
        #     avoids double-counting an identified remote tmux attempt in the ledger.
        remote_unnamed = FleetNode(
            "node-remote", "node-remote", online=True, is_local=False,
            available_clis=["claude"], active_jobs=1, active_sessions=[], max_concurrent=2,
        )
        orch_unnamed = make_orch([remote_unnamed], target_host="auto")
        self.assertEqual(
            orch_unnamed._reconciled_external_jobs(remote_unnamed, orch_unnamed._external_running_attempts(), {}),
            1,
        )
        self.assertEqual(orch_unnamed._compute_wave_budget(shared=False), 1)
        picked_unnamed = orch_unnamed._prepare(
            "job-unnamed", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b-unnamed",
        )
        self.assertEqual(picked_unnamed.task.node.id, "node-remote")

        orch7 = make_orch([remote_matched])
        att = orch7._prepare("job-7", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b7")
        att.handle = {"session_name": "hf-fallback-session"}
        orch7._record_spawn(att)
        self.assertEqual(self.ledger.get_attempt(att.task.attempt_id)["terminal_id"], "hf-fallback-session")

    def test_third_remote_spawn_failure_rebinds_attempt_locally(self):
        from hflow.contracts import FleetConfig
        from hflow.fleet import is_remote_host_tripped, record_remote_infra_failure, record_remote_infra_success

        host = "unreachable-test"
        self.addCleanup(record_remote_infra_success, host)
        for _ in range(2):
            record_remote_infra_failure(host, "ssh unavailable")
        self.executor.available_runners = [RunnerProfile("claude", "cli", "claude", "", "claude", tier="high")]
        run = self.orchestrator(self.spec(fleet=FleetConfig(target_host=host), isolation="worktree"))
        run.fleet_nodes = [
            FleetNode(host, host, online=True, available_clis=["claude"]),
            FleetNode("local", "local", is_local=True, online=True, available_clis=["claude"]),
        ]

        def spawn(task):
            if not task.node.is_local:
                raise RuntimeError("Prepare remote worktree: ssh unavailable")

        self.executor.on_spawn = spawn
        with self._stub_local_cli({"claude": "/bin/claude"}):
            result = run.execute()
        self.assertTrue(result["ok"], result)
        self.assertTrue(is_remote_host_tripped(host))
        self.assertEqual([t.node.id for t in self.executor.spawns], [host, "local"])
        self.assertEqual([self.ledger.get_attempt(t.attempt_id)["host"] for t in self.executor.spawns], [host, "local"])

    def test_balanced_auto_stays_local_unless_remote_placement_is_authorized(self):
        from hflow.contracts import FleetConfig
        from hflow.fleet import record_remote_infra_failure, record_remote_infra_success

        local = FleetNode("local", "local", online=True, is_local=True, available_clis=["claude"])
        remote = FleetNode("linux", "linux", online=True, available_clis=["claude"], active_jobs=1)
        windows = FleetNode("win", "win", os="windows", online=True, available_clis=["claude"])
        tripped = FleetNode("broken", "broken", online=True, available_clis=["claude"])

        def prepare(name, nodes, **settings):
            spec = self.spec(
                "solo", profile="balanced", runners=["claude"], task_id=name,
                fleet=FleetConfig(load_balance_strategy="balanced", default_max_concurrent=4, **settings),
            )
            orch = self.orchestrator(spec)
            orch.fleet_nodes = nodes
            orch._profiles["claude"] = RunnerProfile("claude", "cli", "claude", "", "claude", tier="high")
            orch.run_id = self.ledger.create_run(
                spec, base_sha=self.base, target_ref="HEAD", resolved_mode="solo",
            )["run_id"]
            return orch._prepare(name, "claude", mode="solo", base_sha=self.base, work_dir=str(self.repo), branch=name)

        with self._stub_local_cli({"claude": None}):
            with self.assertRaisesRegex(RuntimeError, "No eligible fleet node"):
                prepare("default-auto", [local, remote])
            pinned = prepare("explicit", [local, remote], target_host="linux")
            self.assertEqual(pinned.task.node.id, "linux")

            self.addCleanup(record_remote_infra_success, tripped.host_alias)
            for _ in range(3):
                record_remote_infra_failure(tripped.host_alias, "ssh unavailable")
            eligible = prepare(
                "fallback", [local, windows, tripped, remote], allow_remote_spillover=True,
                preferred_nodes=["win", "broken", "linux"],
            )
            self.assertEqual(eligible.task.node.id, "linux")

    def test_auto_local_first_respects_local_probe_availability_and_backoff(self):
        from hflow.contracts import FleetConfig, FleetNode

        local_node = FleetNode(
            "local", "local", online=True, is_local=True,
            available_clis=["claude"], active_jobs=0, load1=0.8, ncpu=4,
        )
        remote_node = FleetNode(
            "node-remote", "node-remote", online=True, is_local=False,
            available_clis=["claude"], active_jobs=0, load1=0.0, ncpu=8,
        )

        def make_orch(nodes, *, target_host="auto", ledger=None):
            active_ledger = ledger or self.ledger
            spec = self.spec(
                "decompose",
                runners=["claude"],
                fleet=FleetConfig(
                    target_host=target_host,
                    allow_remote_spillover=True,
                    preferred_nodes=[],
                    default_max_concurrent=2,
                    machine_concurrency={"local": 2, "node-remote": 2},
                ),
                subtasks=self.dag()[:2],
            )
            orch = self.orchestrator(spec, ledger=active_ledger)
            orch.fleet_nodes = list(nodes)
            orch._profiles["claude"] = RunnerProfile(
                id="claude", adapter="cli", binary="claude", model_id="",
                model_family="claude", tier="high", quota_bucket="anthropic", supports_readonly=True,
            )
            orch.run_id = active_ledger.create_run(
                spec, base_sha=self.base, target_ref="HEAD", resolved_mode="decompose",
            )["run_id"]
            return orch

        # 1) When local CLI binary is absent (e.g. clean CI runner), usable_fleet_nodes must still
        #    reject local: target_host='auto' spills to remote, and target_host='local' fails closed.
        missing_ledger = Ledger(self.root / "missing-cli-ledger.db")
        with self._stub_local_cli({"claude": None}):
            orch_auto = make_orch([local_node, remote_node], target_host="auto", ledger=missing_ledger)
            spilled = orch_auto._prepare(
                "job-missing-auto", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b-miss-1",
            )
            self.assertEqual(spilled.task.node.id, "node-remote")
            cached_missing = missing_ledger.get_runner_health("claude", "local")
            self.assertIsNotNone(cached_missing)
            self.assertEqual(cached_missing.status, "blocked")
            self.assertEqual(cached_missing.failure_domain, "cli_compat")

            orch_local = make_orch([local_node], target_host="local", ledger=missing_ledger)
            with self.assertRaisesRegex(RuntimeError, r"No eligible fleet node for claude \(local\)"):
                orch_local._prepare(
                    "job-missing-local", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b-miss-2",
                )

        # 2) When local CLI is healthy, auto picks local first; once local enters quota backoff,
        #    auto spills to remote and explicit local fails closed.
        with self._stub_local_cli({"claude": "/fake/bin/claude"}):
            orch_healthy = make_orch([local_node, remote_node], target_host="auto")
            first = orch_healthy._prepare(
                "job-healthy", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b-ok-1",
            )
            self.assertEqual(first.task.node.id, "local")

            self.ledger.upsert_runner_health(
                RunnerHealth(
                    "claude",
                    host_id="local",
                    status="blocked",
                    failure_domain="quota_exhausted",
                    retry_after=time.time() + 1800,
                )
            )
            second = orch_healthy._prepare(
                "job-backed-off", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b-ok-2",
            )
            self.assertEqual(second.task.node.id, "node-remote")

            orch_local_backoff = make_orch([local_node], target_host="local")
            with self.assertRaisesRegex(RuntimeError, r"No eligible fleet node for claude \(local\)"):
                orch_local_backoff._prepare(
                    "job-local-backoff", "claude", mode="decompose", base_sha=self.base, work_dir=str(self.repo), branch="b-ok-3",
                )

    def test_shared_decompose_mirrors_gitignored_allowed_paths_and_forces_local(self):
        self.use_compute_pool(verify_cache_enabled=False)
        (self.repo / ".gitignore").write_text("generated/\ndist/\n", encoding="utf-8")
        git(self.repo, "add", ".gitignore")
        git(self.repo, "commit", "-q", "-m", "ignore generated and dist")
        self.base = git(self.repo, "rev-parse", "HEAD")

        outside_file = self.root / "secret-outside.txt"
        outside_file.write_text("outside", encoding="utf-8")

        def spawn(task):
            if task.name == "a":
                gen = Path(task.work_dir) / "generated"
                gen.mkdir(parents=True, exist_ok=True)
                (gen / "artifact.txt").write_text("built-a", encoding="utf-8")
                try:
                    os.symlink(outside_file, gen / "escape.txt")
                except OSError:
                    pass
            elif task.name == "b":
                dist = Path(task.work_dir) / "dist"
                dist.mkdir(parents=True, exist_ok=True)
                (dist / "bundle.js").write_text("bundle-b", encoding="utf-8")

        seen_verify_calls: list[tuple[str, str, dict]] = []

        def fake_run_verification(command, work_dir, **kwargs):
            seen_verify_calls.append((command, work_dir, dict(kwargs)))
            if command == "check a":
                self.assertEqual((Path(work_dir) / "generated" / "artifact.txt").read_text(encoding="utf-8"), "built-a")
                self.assertFalse((Path(work_dir) / "generated" / "escape.txt").exists())
                self.assertTrue(kwargs.get("force_local"))
                self.assertIs(kwargs.get("use_cache"), False)
            elif command == "check b":
                self.assertEqual((Path(work_dir) / "dist" / "bundle.js").read_text(encoding="utf-8"), "bundle-b")
                self.assertTrue(kwargs.get("force_local"))
                self.assertIs(kwargs.get("use_cache"), False)
            return VerifyResult(check_id="shard-1", command=command, subject_sha=kwargs.get("subject_sha", ""), status="pass", host="local")

        self.executor.commit_results = False
        self.executor.on_spawn = spawn
        subtasks = [
            {"id": "a", "paths": ["generated"], "required_checks": ["check a"]},
            {"id": "b", "paths": ["dist/bundle.js"], "required_checks": ["check b"]},
        ]
        spec = self.spec("decompose", isolation="shared", subtasks=subtasks)
        orch = self.orchestrator(spec)
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=[]), \
                patch.object(orch.resources, "run_verification", side_effect=fake_run_verification):
            result = orch.execute()
        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertEqual({part["status"] for part in result["tasks"]}, {"accepted"})
        shard_cmds = sorted(cmd for cmd, _wd, _kw in seen_verify_calls if cmd.startswith("check "))
        self.assertEqual(shard_cmds, ["check a", "check b"])

        # Direct containment check: traversal, absolute path, and destination symlink escape are skipped.
        from hflow.formations import _mirror_allowed_untracked
        escape_dst = self.root / "escape-dst"
        escape_dst.mkdir()
        outside_dst = self.root / "outside-dst"
        outside_dst.mkdir()
        (escape_dst / "generated").symlink_to(outside_dst)
        self.assertFalse(_mirror_allowed_untracked(
            self.repo, escape_dst, ["../secret-outside.txt", str(outside_file), "generated"],
        ))
        self.assertEqual(list(outside_dst.iterdir()), [])
        # Symlink-hydrated gitignored artifact pointing into src_root forces local without copying.
        sym_dst = self.root / "sym-hydrated-dst"
        sym_dst.mkdir()
        (sym_dst / "dist").symlink_to(self.repo / "dist")
        self.assertTrue(_mirror_allowed_untracked(self.repo, sym_dst, ["dist/bundle.js"]))

    def test_mirror_allowed_untracked_component_globs_raw_spaces_and_non_ignored_files(self):
        from hflow.formations import _mirror_allowed_untracked

        (self.repo / ".gitignore").write_text("dist/\ngenerated/\n*.log\n__pycache__/\n", encoding="utf-8")
        git(self.repo, "add", ".gitignore")
        git(self.repo, "commit", "-q", "-m", "add gitignore for glob mirroring")
        self.base = git(self.repo, "rev-parse", "HEAD")

        # Populate gitignored files across nested dirs, spaced filenames, and skipped dirs.
        (self.repo / "dist" / "nested").mkdir(parents=True, exist_ok=True)
        (self.repo / "dist" / "root.js").write_text("root", encoding="utf-8")
        (self.repo / "dist" / "bundle.js").write_text("root-bundle", encoding="utf-8")
        (self.repo / "dist" / "nested" / "leak.js").write_text("leak", encoding="utf-8")
        (self.repo / "dist" / "nested" / "bundle.js").write_text("nested-bundle", encoding="utf-8")
        (self.repo / "dist" / "nested" / "other.js").write_text("other", encoding="utf-8")
        (self.repo / "generated").mkdir(parents=True, exist_ok=True)
        (self.repo / "generated" / " lead.txt").write_text("lead-space", encoding="utf-8")
        (self.repo / "generated" / "trail.txt ").write_text("trail-space", encoding="utf-8")
        (self.repo / "app.log").write_text("log-content", encoding="utf-8")
        (self.repo / "__pycache__").mkdir(parents=True, exist_ok=True)
        (self.repo / "__pycache__" / "skip.log").write_text("skip-me", encoding="utf-8")
        # Ordinary non-ignored untracked file.
        (self.repo / "normal_untracked.txt").write_text("tracked-by-snapshot", encoding="utf-8")

        # 1) Single-component glob dist/*.js mirrors dist/root.js and NOT dist/nested/leak.js.
        dst_single = self.root / "dst-single-glob"
        dst_single.mkdir()
        self.assertTrue(_mirror_allowed_untracked(self.repo, dst_single, ["dist/*.js"]))
        self.assertEqual((dst_single / "dist" / "root.js").read_text(encoding="utf-8"), "root")
        self.assertFalse((dst_single / "dist" / "nested" / "leak.js").exists())

        # 2) Globstar dist/**/bundle.js mirrors BOTH dist/bundle.js and dist/nested/bundle.js.
        dst_star = self.root / "dst-globstar"
        dst_star.mkdir()
        self.assertTrue(_mirror_allowed_untracked(self.repo, dst_star, ["dist/**/bundle.js"]))
        self.assertEqual((dst_star / "dist" / "bundle.js").read_text(encoding="utf-8"), "root-bundle")
        self.assertEqual((dst_star / "dist" / "nested" / "bundle.js").read_text(encoding="utf-8"), "nested-bundle")
        self.assertFalse((dst_star / "dist" / "nested" / "other.js").exists())

        # 3) Leading and trailing spaces in filenames are preserved verbatim without stripping.
        dst_spaces = self.root / "dst-spaces"
        dst_spaces.mkdir()
        self.assertTrue(_mirror_allowed_untracked(
            self.repo, dst_spaces, ["generated/ lead.txt", "generated/trail.txt "],
        ))
        self.assertEqual((dst_spaces / "generated" / " lead.txt").read_text(encoding="utf-8"), "lead-space")
        self.assertEqual((dst_spaces / "generated" / "trail.txt ").read_text(encoding="utf-8"), "trail-space")
        self.assertFalse((dst_spaces / "generated" / "lead.txt").exists())
        self.assertFalse((dst_spaces / "generated" / "trail.txt").exists())

        # 4) Git pathspec magic strings cannot escape board rules.
        dst_magic = self.root / "dst-magic"
        dst_magic.mkdir()
        self.assertFalse(_mirror_allowed_untracked(self.repo, dst_magic, [":(icase)dist/*.js", ":(icase)*.js"]))
        self.assertEqual(list(dst_magic.iterdir()), [])

        # 5) Unprefixed glob (*.log) mirrors root gitignored log while skipping __pycache__.
        dst_unprefixed = self.root / "dst-unprefixed"
        dst_unprefixed.mkdir()
        self.assertTrue(_mirror_allowed_untracked(self.repo, dst_unprefixed, ["*.log"]))
        self.assertEqual((dst_unprefixed / "app.log").read_text(encoding="utf-8"), "log-content")
        self.assertFalse((dst_unprefixed / "__pycache__").exists())

        # 6) Ordinary non-ignored untracked file does NOT trigger mirrored_local=True in shared decompose.
        dst_normal = self.root / "dst-normal"
        dst_normal.mkdir()
        self.assertFalse(_mirror_allowed_untracked(self.repo, dst_normal, ["normal_untracked.txt"]))
        (self.repo / "normal_untracked.txt").unlink()

        self.use_compute_pool(verify_cache_enabled=True)
        seen_calls: list[tuple[str, dict]] = []

        def spawn_normal(task):
            (Path(task.work_dir) / "normal_file.txt").write_text("hello", encoding="utf-8")

        def spy_verify(command, work_dir, **kwargs):
            seen_calls.append((command, dict(kwargs)))
            if command == "check normal":
                self.assertEqual((Path(work_dir) / "normal_file.txt").read_text(encoding="utf-8"), "hello")
            return VerifyResult(check_id="shard-1", command=command, subject_sha=kwargs.get("subject_sha", ""), status="pass", host="remote-a")

        self.executor.commit_results = False
        self.executor.on_spawn = spawn_normal
        spec = self.spec(
            "decompose", isolation="shared",
            subtasks=[{"id": "normal", "paths": ["normal_file.txt"], "required_checks": ["check normal"]}],
        )
        orch = self.orchestrator(spec)
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=[]), \
                patch.object(orch.resources, "run_verification", side_effect=spy_verify):
            res = orch.execute()
        self.assertEqual(res["status"], "awaiting_closeout", res)
        shard_calls = [kw for cmd, kw in seen_calls if cmd == "check normal"]
        self.assertEqual(len(shard_calls), 1)
        self.assertFalse(shard_calls[0].get("force_local"))
        self.assertIsNot(shard_calls[0].get("use_cache"), False)

    def test_decompose_sequential_checks_preserve_untracked_and_prefer_first_host(self):
        # Keep verify_cache_enabled=True (default!) and exercise REAL ResourceManager + ComputePool.
        pool_cfg = {
            "enabled": True,
            "mode": "auto",
            "hosts": ["verify-a", "verify-b"],
            "exclude_hosts": [],
            "max_slots": {"verify-a": 2, "verify-b": 2},
            "fallback_local": True,
            "shard_verify": False,
            "verify_cache_enabled": True,
            "remote_timeout_secs": 60,
            "circuit_cooldown_secs": 300,
            "min_free_mem_mb": 512,
            "min_free_disk_mb": 512,
        }
        self.use_compute_pool(**pool_cfg)
        remote_home = self.root / "seq-hosts-home"
        remote_home.mkdir()
        remote_tmp = remote_home / "tmp"
        remote_tmp.mkdir()

        def run_per_host(argv, *, timeout=None, input=None, **kwargs):
            env = {**os.environ, "TMPDIR": str(remote_tmp), **(kwargs.get("env") or {})}
            for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
                env.pop(key, None)
            if argv[0] == "ssh":
                remote_host = argv[-2]
                host_home = remote_home / remote_host
                host_home.mkdir(parents=True, exist_ok=True)
                env["HOME"] = str(host_home)
                argv = ["sh", "-c", argv[-1]]
            else:
                env["HOME"] = str(remote_home)
            return subprocess.run(
                argv, cwd=kwargs.get("cwd"), env=env, input=input,
                capture_output=True, timeout=max(timeout or 0, 45),
            )

        nodes = [
            FleetNode("verify-a", "verify-a", online=True, ncpu=4, mem_free_mb=4096, disk_free_mb=4096),
            FleetNode("verify-b", "verify-b", online=True, ncpu=8, mem_free_mb=4096, disk_free_mb=4096),
        ]
        pool = ComputePool(config={"compute_pool": pool_cfg}, run_cmd=run_per_host)
        build_cmd = 'mkdir -p dist && pwd > dist/slot.txt && echo built-seq > dist/built.txt'
        test_cmd = 'test "$(cat dist/built.txt)" = built-seq && test "$(pwd)" = "$(cat dist/slot.txt)"'

        # Seed a passing verify_cache entry for Step 1 (build_cmd) on the worker's exact tree!
        recorded_remote_steps: list[tuple[str, int, str]] = []
        real_pool_exec = pool._execute

        def spy_pool_exec(cmd, timeout, env, started, *, work_dir, node=None, slot=0, **kw):
            recorded_remote_steps.append((node.host_alias if node else "local", slot, cmd))
            return real_pool_exec(cmd, timeout, env, started, work_dir=work_dir, node=node, slot=slot, **kw)

        seeded_cache_hits = []
        orch = None

        def on_wait_and_seed(task, round_idx):
            target = Path(task.work_dir) / f"{task.name}.txt"
            target.write_text(f"{task.name}:{round_idx}\n", encoding="utf-8")
            git(task.work_dir, "add", "--", target.name)
            git(task.work_dir, "commit", "-qm", f"{task.name} round {round_idx}")
            sha = git(task.work_dir, "rev-parse", "HEAD")
            # Pre-seed passing verify cache for build_cmd on this exact committed tree.
            seed = orch.resources.run_verification(
                build_cmd, task.work_dir, subject_sha=sha, compute_pool=pool, use_cache=True, shard=False,
            )
            self.assertTrue(seed.passed, seed)
            self.assertIn(seed.host, ("verify-a", "verify-b"))
            cached_check = orch.resources.run_verification(
                build_cmd, task.work_dir, subject_sha=sha, compute_pool=pool, use_cache=True, shard=False,
            )
            self.assertTrue(cached_check.cached)
            seeded_cache_hits.append(cached_check.host)
            return {"returncode": 0, "summary": f"{task.name} summary"}

        self.executor.on_wait = on_wait_and_seed
        subtasks = [
            {"id": "remote", "paths": ["remote.txt"], "required_checks": [build_cmd, test_cmd]},
        ]
        spec = self.spec("decompose", verify_command="true", subtasks=subtasks)
        orch = self.orchestrator(spec)
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=nodes), \
                patch("hflow.formations.ComputePool", return_value=pool), \
                patch.object(pool, "_execute", side_effect=spy_pool_exec):
            pool.list_nodes()
            with pool._lock:
                pool._active["verify-b"] = {0}
            try:
                result = orch.execute()
            finally:
                with pool._lock:
                    pool._active["verify-b"].discard(0)
        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertEqual(len(seeded_cache_hits), 1)
        seq_steps = [entry for entry in recorded_remote_steps[1:] if entry[2] in (build_cmd, test_cmd)]
        self.assertEqual(len(seq_steps), 2, seq_steps)
        self.assertEqual(seq_steps[0][2], build_cmd)
        self.assertEqual(seq_steps[1][2], test_cmd)
        self.assertEqual((seq_steps[0][0], seq_steps[0][1]), (seq_steps[1][0], seq_steps[1][1]))
        self.assertIn(seq_steps[0][0], ("verify-a", "verify-b"))

        # Local fallback scenario: when all remote hosts hit remote_env_error at Step 2,
        # BOTH Step 1 and Step 2 run locally so Step 2 sees Step 1's local build output!
        self.executor.on_wait = None
        fb_cfg = {**pool_cfg, "hosts": ["verify-a"], "max_slots": {"verify-a": 1}}
        self.use_compute_pool(**fb_cfg)
        fallback_pool = ComputePool(config={"compute_pool": fb_cfg}, run_cmd=run_per_host)
        real_fb_exec = fallback_pool._execute

        def drop_remote_step2(cmd, timeout, env, started, *, work_dir, node=None, slot=0, **kw):
            if node is not None and cmd == test_cmd:
                return fallback_pool._result(255, "Connection closed by remote host", started, node=node, slot=slot)
            return real_fb_exec(cmd, timeout, env, started, work_dir=work_dir, node=node, slot=slot, **kw)

        fb_spec = self.spec(
            "decompose",
            verify_command="true",
            subtasks=[{"id": "fb", "paths": ["fb.txt"], "required_checks": [build_cmd, test_cmd]}],
        )
        fb_orch = self.orchestrator(fb_spec)
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=[nodes[0]]), \
                patch("hflow.formations.ComputePool", return_value=fallback_pool), \
                patch.object(fallback_pool, "_execute", side_effect=drop_remote_step2):
            fb_res = fb_orch.execute()
        self.assertEqual(fb_res["status"], "awaiting_closeout", fb_res)
        fb_rows = self.ledger.list_verify_results(fb_res["run_id"])
        shard_rows = [row for row in fb_rows if row.check_id in ("shard-1", "shard-2")]
        self.assertEqual([row.host for row in shard_rows], ["local", "local"])
        self.assertTrue(all(row.passed for row in shard_rows))

        # Verify HerdrFleetWorkerExecutor.run_verify and run_verify_sequence forward s5/sequence kwargs.
        exec_inst = HerdrFleetWorkerExecutor(self.spec("solo"), ledger=self.ledger)
        with patch.object(exec_inst.resources, "run_verification", return_value=VerifyResult("c", "cmd", "sha", "pass")) as rv, \
                patch.object(exec_inst.resources, "run_verification_sequence", return_value=[VerifyResult("s1", "b", "sha", "pass")]) as rvs:
            exec_inst.run_verify(
                "cmd", str(self.repo), subject_sha="sha", use_cache=False, shard=False,
                compute_pool=pool, clean_untracked=False, preserve_build_outputs=True,
                prefer_host="verify-a", force_local=True,
            )
            exec_inst.run_verify_sequence(
                ["b", "t"], str(self.repo), subject_sha="sha", check_ids=["s1", "s2"],
                use_cache=False, compute_pool=pool, clean_untracked=True,
                preserve_build_outputs=True, force_local=True,
            )
        self.assertEqual(rv.call_args.kwargs["prefer_host"], "verify-a")
        self.assertIs(rv.call_args.kwargs["force_local"], True)
        self.assertIs(rv.call_args.kwargs["clean_untracked"], False)
        self.assertIs(rv.call_args.kwargs["preserve_build_outputs"], True)
        self.assertIs(rv.call_args.kwargs["compute_pool"], pool)
        self.assertIs(rv.call_args.kwargs["shard"], False)
        self.assertEqual(rvs.call_args.args[0], ["b", "t"])
        self.assertEqual(rvs.call_args.kwargs["check_ids"], ["s1", "s2"])
        self.assertIs(rvs.call_args.kwargs["force_local"], True)
        self.assertIs(rvs.call_args.kwargs["compute_pool"], pool)

    def _prepare_verify_attempt(self, *, attempt_id: str, executor=None, spec=None):
        spec = spec or self.spec("decompose")
        orch = self.orchestrator(spec, executor=executor)
        orch.mode = spec.formation
        orch.base_sha = self.base
        orch.run_id = self.ledger.create_run(
            spec, base_sha=self.base, target_ref="HEAD", resolved_mode=spec.formation,
        )["run_id"]
        orch._profiles["codex"] = RunnerProfile(
            id="codex", adapter="mock", binary="codex", model_id="gpt-5",
            model_family="openai", tier="high", quota_bucket="openai", supports_readonly=True,
        )
        task = WorkerTask(
            "shard", "codex", str(self.repo),
            run_id=orch.run_id, task_id="s1", attempt_id=attempt_id,
            role="shard", base_sha=self.base,
        )
        self.ledger.register_attempt(
            orch.run_id, "s1", attempt_id, runner="codex", role="shard", work_dir=str(self.repo),
        )
        attempt = _Attempt(task, sha=self.base, started_at=time.monotonic())
        return orch, attempt

    def test_cli_usage_for_attempt_reads_worker_result_sources_without_handle(self):
        orch, attempt = self._prepare_verify_attempt(attempt_id="att-usage")
        log_path = self.root / "usage.jsonl"
        log_path.write_text(json.dumps({
            "usage": {"input_tokens": 1234, "output_tokens": 56}, "cost_usd": 0.012345,
        }) + "\n", encoding="utf-8")
        text = "Input tokens: 1,234\nOutput tokens: 56\nCost: $0.012345"
        for key, value, source in (
            ("log_path", str(log_path), "cli_json"),
            ("usage_text", text, "cli_text"),
            ("output_tail", text, "cli_text"),
        ):
            with self.subTest(key=key):
                attempt.result = {key: value}
                usage = orch._cli_usage_for_attempt(attempt)
                self.assertEqual(usage["input_tokens"], 1234)
                self.assertEqual(usage["output_tokens"], 56)
                self.assertEqual(usage["cost_usd_micros"], 12345)
                self.assertEqual(usage["usage_source"], source)
                self.assertEqual(usage["run_id"], orch.run_id)

    def test_verify_sequence_preserves_first_failure_and_blocks_shard_acceptance(self):
        from hflow.contracts import ComputeNodeStatus

        class _RemoteSeqPool:
            def __init__(self, runs):
                self.runs = list(runs)

            def list_nodes(self, refresh=False):
                return [ComputeNodeStatus(host_alias="linux-a", online=True, max_slots=1)]

            def run_command_sequence(self, commands, work_dir, **kwargs):
                return list(self.runs)

            def to_verify_result(self, run, *, check_id, command, subject_sha):
                return ComputePool.to_verify_result(
                    self, run, check_id=check_id, command=command, subject_sha=subject_sha,
                )

        # 1) Remote run_verification_sequence hits log-save OSError on Step 1 via _verify_sequence.
        self.use_compute_pool(enabled=True, mode="auto", fallback_local=True, verify_cache_enabled=False)
        orch_remote, att_remote = self._prepare_verify_attempt(attempt_id="att-seq-remote-log")
        att_remote.verify_passed = True
        remote_pool = _RemoteSeqPool([
            ComputeRunResult(ok=True, status="pass", exit_code=0, host="linux-a", output="s1-ok", output_tail="s1-ok"),
            ComputeRunResult(ok=True, status="pass", exit_code=0, host="linux-a", output="s2-ok", output_tail="s2-ok"),
        ])
        orch_remote._compute_pool = remote_pool
        log_dir = self.root / "verify-seq-logs"
        write_calls = []

        def fail_first_log(target_dir, payload):
            write_calls.append(payload)
            if len(write_calls) == 1:
                raise OSError("disk full")
            return str(target_dir / "step2.log")

        with patch("hflow.resources._write_verify_log", side_effect=fail_first_log):
            remote_res = orch_remote._verify_sequence(
                att_remote, ["step1", "step2"], check_ids=["shard-1", "shard-2"], log_dir=log_dir,
            )

        self.assertEqual(len(write_calls), 1)
        self.assertEqual(remote_res.check_id, "shard-1")
        self.assertEqual(remote_res.status, "error")
        self.assertFalse(remote_res.passed)
        self.assertIn("Could not save verification log", remote_res.output_tail)
        self.assertIs(att_remote.verify_passed, False)
        saved_remote = self.ledger.list_verify_results(orch_remote.run_id)
        self.assertEqual(len(saved_remote), 1)
        self.assertEqual(saved_remote[0].check_id, "shard-1")
        self.assertEqual(saved_remote[0].status, "error")
        self.assertFalse(saved_remote[0].passed)

        # 2) Even if a custom run_verify_sequence returns [error_step1, pass_step2],
        #    _verify_sequence returns Step 1's error, keeps attempt.verify_passed=False,
        #    and does NOT persist Step 2's pass.
        self.use_compute_pool(enabled=False)

        class _ErrThenPassExecutor(FakeExecutor):
            def run_verify_sequence(self, commands, work_dir, *, subject_sha="", check_ids=(), **_kwargs):
                return [
                    VerifyResult("shard-1", commands[0], subject_sha, "error", output_tail="step1 boom"),
                    VerifyResult("shard-2", commands[1], subject_sha, "pass", exit_code=0, output_tail="step2 ok"),
                ]

        exec_direct = _ErrThenPassExecutor(self.root, self.ledger)
        orch_direct, att_direct = self._prepare_verify_attempt(
            attempt_id="att-seq-err-pass", executor=exec_direct,
        )
        att_direct.verify_passed = True
        direct_res = orch_direct._verify_sequence(
            att_direct, ["step1", "step2"], check_ids=["shard-1", "shard-2"],
        )
        self.assertEqual(direct_res.check_id, "shard-1")
        self.assertEqual(direct_res.status, "error")
        self.assertFalse(direct_res.passed)
        self.assertIn("step1 boom", direct_res.output_tail)
        self.assertIs(att_direct.verify_passed, False)
        saved_direct = self.ledger.list_verify_results(orch_direct.run_id)
        self.assertEqual(len(saved_direct), 1)
        self.assertEqual(saved_direct[0].check_id, "shard-1")
        self.assertEqual(saved_direct[0].status, "error")
        self.assertFalse(saved_direct[0].passed)

        # 3) End-to-end decompose with required_checks=["step1", "step2"]:
        #    a shard whose Step 1 errors (even if Step 2 reports pass) MUST FAIL and NOT be accepted,
        #    and ledger verify_results must never persist Step 2's pass.
        exec_decompose = _ErrThenPassExecutor(self.root, self.ledger)
        decomp_spec = self.spec(
            "decompose",
            verify_command="true",
            qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=0),
            subtasks=[{"id": "s1", "paths": ["s1.txt"], "required_checks": ["step1", "step2"]}],
        )
        decomp_res = self.orchestrator(decomp_spec, executor=exec_decompose).execute()
        self.assertFalse(decomp_res["ok"], decomp_res)
        self.assertEqual(decomp_res["status"], "failed", decomp_res)
        self.assertEqual(len(decomp_res["tasks"]), 1)
        self.assertNotEqual(decomp_res["tasks"][0]["status"], "accepted", decomp_res["tasks"])
        decomp_rows = self.ledger.list_verify_results(decomp_res["run_id"])
        self.assertTrue(decomp_rows)
        self.assertTrue(all(r.check_id == "shard-1" and r.status == "error" and not r.passed for r in decomp_rows))
        self.assertTrue(all(r.check_id != "shard-2" for r in decomp_rows))

        # 4) End-to-end decompose hitting real run_verification_sequence + remote log-save error on Step 1.
        self.use_compute_pool(enabled=True, mode="auto", fallback_local=True, verify_cache_enabled=False)
        log_dir_e2e = self.root / "verify-seq-e2e-logs"
        e2e_pool = _RemoteSeqPool([
            ComputeRunResult(ok=True, status="pass", exit_code=0, host="linux-a", output="step1-ok", output_tail="step1-ok"),
            ComputeRunResult(ok=True, status="pass", exit_code=0, host="linux-a", output="step2-ok", output_tail="step2-ok"),
        ])
        e2e_spec = self.spec(
            "decompose",
            verify_command="true",
            qa_policy=QaPolicy(skip_audit=True, max_fix_rounds=0),
            subtasks=[{"id": "s1", "paths": ["s1.txt"], "required_checks": ["step1", "step2"]}],
        )
        e2e_exec = FakeExecutor(self.root, self.ledger)
        e2e_orch = self.orchestrator(e2e_spec, executor=e2e_exec)

        def delegate_with_log_dir(commands, work_dir, *, subject_sha="", check_ids=(), compute_pool=None, **_kwargs):
            return e2e_orch.resources.run_verification_sequence(
                commands,
                work_dir,
                subject_sha=subject_sha,
                check_ids=check_ids,
                log_dir=log_dir_e2e,
                verify_host="linux-a",
                compute_pool=e2e_pool,
            )

        e2e_exec.run_verify_sequence = delegate_with_log_dir
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=[]), \
                patch("hflow.resources._write_verify_log", side_effect=OSError("disk full")):
            e2e_res = e2e_orch.execute()
        self.assertFalse(e2e_res["ok"], e2e_res)
        self.assertEqual(e2e_res["status"], "failed", e2e_res)
        self.assertNotEqual(e2e_res["tasks"][0]["status"], "accepted", e2e_res["tasks"])
        e2e_rows = self.ledger.list_verify_results(e2e_res["run_id"])
        self.assertTrue(e2e_rows)
        self.assertTrue(
            all(
                r.check_id == "shard-1"
                and r.status == "error"
                and not r.passed
                and "Could not save verification log" in r.output_tail
                for r in e2e_rows
            ),
            e2e_rows,
        )
        self.assertTrue(all(r.check_id != "shard-2" for r in e2e_rows))

    def test_verify_sequence_edge_cases_sha_mismatch_not_run_and_blank_entries(self):
        # 1) Earlier step with mismatched subject_sha followed by Step 2 pass -> error, verify_passed=False.
        class _ShaMismatchExecutor(FakeExecutor):
            def run_verify_sequence(self, commands, work_dir, *, subject_sha="", check_ids=(), **_kwargs):
                return [
                    VerifyResult("shard-1", commands[0], "0" * 40, "pass", exit_code=0),
                    VerifyResult("shard-2", commands[1], subject_sha, "pass", exit_code=0),
                ]

        orch_sha, att_sha = self._prepare_verify_attempt(
            attempt_id="att-seq-sha-mismatch", executor=_ShaMismatchExecutor(self.root, self.ledger),
        )
        att_sha.verify_passed = True
        sha_res = orch_sha._verify_sequence(att_sha, ["step1", "step2"], check_ids=["shard-1", "shard-2"])
        self.assertEqual(sha_res.check_id, "shard-1")
        self.assertEqual(sha_res.status, "error")
        self.assertFalse(sha_res.passed)
        self.assertIn("different subject SHA", sha_res.output_tail)
        self.assertIs(att_sha.verify_passed, False)
        saved_sha = self.ledger.list_verify_results(orch_sha.run_id)
        self.assertEqual(len(saved_sha), 1)
        self.assertEqual(saved_sha[0].status, "error")
        self.assertFalse(saved_sha[0].passed)

        # 2) [pass, not_run] -> returns not_run (passed=False) and overwrites attempt.verify_passed=False.
        class _PassThenNotRunExecutor(FakeExecutor):
            def run_verify_sequence(self, commands, work_dir, *, subject_sha="", check_ids=(), **_kwargs):
                return [
                    VerifyResult("shard-1", commands[0], subject_sha, "pass", exit_code=0),
                    VerifyResult("shard-2", commands[1], subject_sha, "not_run"),
                ]

        orch_nr, att_nr = self._prepare_verify_attempt(
            attempt_id="att-seq-not-run", executor=_PassThenNotRunExecutor(self.root, self.ledger),
        )
        att_nr.verify_passed = True
        nr_res = orch_nr._verify_sequence(att_nr, ["step1", "step2"], check_ids=["shard-1", "shard-2"])
        self.assertEqual(nr_res.check_id, "shard-2")
        self.assertEqual(nr_res.status, "not_run")
        self.assertFalse(nr_res.passed)
        self.assertIs(att_nr.verify_passed, False)
        saved_nr = self.ledger.list_verify_results(orch_nr.run_id)
        self.assertEqual([(r.check_id, r.status) for r in saved_nr], [("shard-1", "pass"), ("shard-2", "not_run")])

        # 3) Blank entry in ["", "true"] routes single non-blank command cleanly without misalignment
        #    or premature-termination error.
        seq_calls = []

        class _BlankAwareExecutor(FakeExecutor):
            def run_verify_sequence(self, commands, work_dir, *, subject_sha="", check_ids=(), **_kwargs):
                seq_calls.append((list(commands), list(check_ids)))
                return [
                    VerifyResult(cid, cmd, subject_sha, "pass", exit_code=0)
                    for cid, cmd in zip(check_ids, commands)
                ]

        exec_blank = _BlankAwareExecutor(self.root, self.ledger)
        orch_blank, att_blank = self._prepare_verify_attempt(
            attempt_id="att-seq-blank-single", executor=exec_blank,
        )
        blank_single = orch_blank._verify_sequence(att_blank, ["", "true"], check_ids=["shard-1", "shard-2"])
        self.assertTrue(blank_single.passed)
        self.assertEqual(blank_single.status, "pass")
        self.assertEqual(blank_single.check_id, "shard-2")
        self.assertEqual(blank_single.command, "true")
        self.assertNotIn("terminated before running all commands", blank_single.output_tail)
        self.assertIs(att_blank.verify_passed, True)
        self.assertEqual(seq_calls, [])
        self.assertEqual(len(exec_blank.verifications), 1)
        self.assertEqual(exec_blank.verifications[0][0], "true")

        # 3b) Blank entry before two non-blank commands ["", "step1", "step2"] preserves alignment
        #     of check_ids and does not trigger premature-termination error.
        orch_blank2, att_blank2 = self._prepare_verify_attempt(
            attempt_id="att-seq-blank-multi", executor=exec_blank,
        )
        blank_multi = orch_blank2._verify_sequence(
            att_blank2, ["", "step1", "step2"], check_ids=["shard-1", "shard-2", "shard-3"],
        )
        self.assertTrue(blank_multi.passed)
        self.assertEqual(blank_multi.status, "pass")
        self.assertEqual(blank_multi.check_id, "shard-3")
        self.assertEqual(blank_multi.command, "step2")
        self.assertNotIn("terminated before running all commands", blank_multi.output_tail)
        self.assertIs(att_blank2.verify_passed, True)
        self.assertEqual(seq_calls, [(["step1", "step2"], ["shard-2", "shard-3"])])

    def test_mirror_allowed_untracked_whole_repo_scopes_skip_dirs_and_git_symlinks(self):
        from hflow.formations import _mirror_allowed_untracked

        (self.repo / ".gitignore").write_text(
            "dist/\ngenerated/\n*.log\n__pycache__/\nnode_modules/\n.venv/\n.hflow/\n",
            encoding="utf-8",
        )
        git(self.repo, "add", ".gitignore")
        git(self.repo, "commit", "-q", "-m", "add gitignore for whole-repo mirroring")
        self.base = git(self.repo, "rev-parse", "HEAD")

        # Real gitignored artifacts.
        (self.repo / "dist").mkdir(parents=True, exist_ok=True)
        (self.repo / "dist" / "bundle.js").write_text("bundle-js", encoding="utf-8")
        (self.repo / "generated").mkdir(parents=True, exist_ok=True)
        (self.repo / "generated" / "out.txt").write_text("generated-out", encoding="utf-8")
        (self.repo / "app.log").write_text("app-log", encoding="utf-8")

        # Default skip directories (root and nested).
        (self.repo / "__pycache__").mkdir(parents=True, exist_ok=True)
        (self.repo / "__pycache__" / "root.pyc").write_text("root-pyc", encoding="utf-8")
        (self.repo / "sub" / "__pycache__").mkdir(parents=True, exist_ok=True)
        (self.repo / "sub" / "__pycache__" / "nested.pyc").write_text("nested-pyc", encoding="utf-8")
        (self.repo / "node_modules" / "pkg").mkdir(parents=True, exist_ok=True)
        (self.repo / "node_modules" / "pkg" / "entry.js").write_text("root-nm", encoding="utf-8")
        (self.repo / "sub" / "node_modules" / "pkg").mkdir(parents=True, exist_ok=True)
        (self.repo / "sub" / "node_modules" / "pkg" / "entry.js").write_text("nested-nm", encoding="utf-8")
        (self.repo / ".venv" / "bin").mkdir(parents=True, exist_ok=True)
        (self.repo / ".venv" / "bin" / "python").write_text("venv-py", encoding="utf-8")
        (self.repo / ".hflow").mkdir(parents=True, exist_ok=True)
        (self.repo / ".hflow" / "state.json").write_text("{}", encoding="utf-8")

        # Gitignored symlinks inside src_root pointing to .git/config (relative and absolute).
        (self.repo / "generated" / "git-config-rel").symlink_to("../.git/config")
        (self.repo / "generated" / "git-config-abs").symlink_to(self.repo / ".git" / "config")

        # 1) Normalized whole-repo scope [] and explicit whole-repo scopes ["."], ["./"], ["src", "."]
        #    mirror real gitignored artifacts while excluding skip dirs and .git symlinks.
        for label, scope in (
            ("empty", []),
            ("dot", ["."]),
            ("dot-slash", ["./"]),
            ("mixed-dot", ["src", "."]),
        ):
            with self.subTest(scope=label):
                dst = self.root / f"dst-whole-{label}"
                dst.mkdir()
                self.assertTrue(_mirror_allowed_untracked(self.repo, dst, scope))
                self.assertEqual((dst / "dist" / "bundle.js").read_text(encoding="utf-8"), "bundle-js")
                self.assertEqual((dst / "generated" / "out.txt").read_text(encoding="utf-8"), "generated-out")
                self.assertEqual((dst / "app.log").read_text(encoding="utf-8"), "app-log")
                self.assertFalse((dst / "__pycache__").exists())
                self.assertFalse((dst / "sub" / "__pycache__").exists())
                self.assertFalse((dst / "node_modules").exists())
                self.assertFalse((dst / "sub" / "node_modules").exists())
                self.assertFalse((dst / ".venv").exists())
                self.assertFalse((dst / ".hflow").exists())
                self.assertFalse((dst / "generated" / "git-config-rel").exists())
                self.assertFalse((dst / "generated" / "git-config-rel").is_symlink())
                self.assertFalse((dst / "generated" / "git-config-abs").exists())
                self.assertFalse((dst / "generated" / "git-config-abs").is_symlink())

        # 2) None and all-invalid scope lists return False and mirror nothing.
        for label, scope in (
            ("none", None),
            ("escape", ["../escape"]),
            ("dot-git", [".git"]),
            ("blank", [""]),
        ):
            with self.subTest(invalid=label):
                dst_inv = self.root / f"dst-invalid-{label}"
                dst_inv.mkdir()
                self.assertFalse(_mirror_allowed_untracked(self.repo, dst_inv, scope))
                self.assertEqual(list(dst_inv.iterdir()), [])

        # 3) Explicitly targeting node_modules/pkg/entry.js still mirrors that file.
        dst_explicit = self.root / "dst-explicit-nm"
        dst_explicit.mkdir()
        self.assertTrue(_mirror_allowed_untracked(self.repo, dst_explicit, ["node_modules/pkg/entry.js"]))
        self.assertEqual((dst_explicit / "node_modules" / "pkg" / "entry.js").read_text(encoding="utf-8"), "root-nm")
        self.assertFalse((dst_explicit / "sub" / "node_modules").exists())
        self.assertFalse((dst_explicit / "dist").exists())

        # 4) Remove real artifacts so only skip dirs and .git/config symlinks remain:
        #    whole-repo scopes [] and ["."] MUST return False even when dst_root already has a
        #    hydrated node_modules symlink or directory, and explicit generated/ must reject .git symlinks.
        (self.repo / "dist" / "bundle.js").unlink()
        (self.repo / "generated" / "out.txt").unlink()
        (self.repo / "app.log").unlink()

        dst_hydrated_sym = self.root / "dst-hydrated-sym-nm"
        dst_hydrated_sym.mkdir()
        (dst_hydrated_sym / "node_modules").symlink_to(self.repo / "node_modules")
        self.assertFalse(_mirror_allowed_untracked(self.repo, dst_hydrated_sym, []))
        self.assertFalse(_mirror_allowed_untracked(self.repo, dst_hydrated_sym, ["."]))

        dst_hydrated_dir = self.root / "dst-hydrated-dir-nm"
        (dst_hydrated_dir / "node_modules" / "pkg").mkdir(parents=True)
        (dst_hydrated_dir / "node_modules" / "pkg" / "entry.js").write_text("hydrated", encoding="utf-8")
        self.assertFalse(_mirror_allowed_untracked(self.repo, dst_hydrated_dir, []))
        self.assertFalse(_mirror_allowed_untracked(self.repo, dst_hydrated_dir, ["."]))

        dst_git_sym = self.root / "dst-git-symlink-only"
        dst_git_sym.mkdir()
        self.assertFalse(_mirror_allowed_untracked(self.repo, dst_git_sym, ["generated"]))
        self.assertFalse((dst_git_sym / "generated" / "git-config-rel").exists())
        self.assertFalse((dst_git_sym / "generated" / "git-config-rel").is_symlink())
        self.assertFalse((dst_git_sym / "generated" / "git-config-abs").exists())
        self.assertFalse((dst_git_sym / "generated" / "git-config-abs").is_symlink())

    def test_shared_decompose_whole_repo_scope_mirrors_gitignored_artifact_and_accepts(self):
        self.use_compute_pool(verify_cache_enabled=True)
        (self.repo / ".gitignore").write_text("generated/\n__pycache__/\nnode_modules/\n", encoding="utf-8")
        git(self.repo, "add", ".gitignore")
        git(self.repo, "commit", "-q", "-m", "ignore generated and caches")
        self.base = git(self.repo, "rev-parse", "HEAD")

        # Seed a skip-dir artifact so we verify it is NOT mirrored while generated/out.txt IS.
        (self.repo / "__pycache__").mkdir(parents=True, exist_ok=True)
        (self.repo / "__pycache__" / "skip.pyc").write_text("skip", encoding="utf-8")

        def spawn(task):
            gen = Path(task.work_dir) / "generated"
            gen.mkdir(parents=True, exist_ok=True)
            (gen / "out.txt").write_text("whole-repo-artifact", encoding="utf-8")
            (Path(task.work_dir) / "README").write_text("Base\nUpdated by whole-repo shard\n", encoding="utf-8")

        seen_verify_calls: list[tuple[str, str, dict]] = []

        def fake_run_verification(command, work_dir, **kwargs):
            seen_verify_calls.append((command, work_dir, dict(kwargs)))
            if command == "check whole repo":
                self.assertEqual(
                    (Path(work_dir) / "generated" / "out.txt").read_text(encoding="utf-8"),
                    "whole-repo-artifact",
                )
                self.assertIn("Updated by whole-repo shard", (Path(work_dir) / "README").read_text(encoding="utf-8"))
                self.assertFalse((Path(work_dir) / "__pycache__").exists())
                self.assertIs(kwargs.get("force_local"), True)
                self.assertIs(kwargs.get("use_cache"), False)
            return VerifyResult(
                check_id="shard-1", command=command, subject_sha=kwargs.get("subject_sha", ""),
                status="pass", host="local",
            )

        self.executor.commit_results = False
        self.executor.on_spawn = spawn
        spec = self.spec(
            "decompose",
            isolation="shared",
            subtasks=[{"id": "whole", "paths": ["."], "required_checks": ["check whole repo"]}],
        )
        orch = self.orchestrator(spec)
        with patch("hflow.compute_pool.fleet.probe_fleet", return_value=[]), \
                patch.object(orch.resources, "run_verification", side_effect=fake_run_verification):
            result = orch.execute()

        # Verify SQLite board actually normalized paths=["."] to allowed_paths=[].
        board = self.ledger.get_board(result["run_id"])
        self.assertIsNotNone(board)
        self.assertEqual(len(board.tasks), 1)
        self.assertEqual(board.tasks[0].allowed_paths, [])

        self.assertEqual(result["status"], "awaiting_closeout", result)
        self.assertTrue(result["ok"], result)
        self.assertEqual([t["status"] for t in result["tasks"]], ["accepted"])
        shard_calls = [kw for cmd, _wd, kw in seen_verify_calls if cmd == "check whole repo"]
        self.assertEqual(len(shard_calls), 1)
        self.assertIs(shard_calls[0].get("force_local"), True)
        self.assertIs(shard_calls[0].get("use_cache"), False)


class AdaptHookWiringTests(unittest.TestCase):
    setUp = FormationTests.setUp
    spec = FormationTests.spec
    orchestrator = FormationTests.orchestrator

    def _prepared(self, attempt_id: str = "att-adapt-hook"):
        spec = self.spec("solo")
        orch = self.orchestrator(spec)
        orch.no_viz = True
        orch.mode = "solo"
        record = self.ledger.create_run(spec, base_sha=self.base, resolved_mode="solo")
        orch.run_id = record["run_id"]
        orch.base_sha = self.base
        orch._profiles["codex"] = RunnerProfile(
            "codex", "mock", "codex", "requested-model", "gpt",
        )
        task = WorkerTask(
            "shard", "codex", str(self.repo),
            run_id=orch.run_id, task_id=spec.task_id, attempt_id=attempt_id,
            role="shard", base_sha=self.base,
        )
        self.ledger.register_attempt(
            orch.run_id, spec.task_id, attempt_id, runner="codex", role="shard", work_dir=str(self.repo),
        )
        attempt = _Attempt(task)
        attempt.started_at = time.monotonic()
        adapt_observer.get_global_observer().drain(attempt_id=attempt_id)
        return orch, attempt

    def test_complete_and_finish_stay_fast_when_hook_runner_blocks(self) -> None:
        orch, attempt = self._prepared(f"att-adapt-hook-{uuid.uuid4().hex[:8]}")
        attempt_id = attempt.task.attempt_id
        emitted = adapt_observer.get_global_observer().emit(adapt_observer.ObservationEvent(
            cli="codex",
            slot="shard",
            attempt_id=attempt_id,
            run_id=orch.run_id,
            signal_kind="model_served",
            source="jsonl",
            requested_model="requested-model",
            provider_reported_model="served-model",
            detail="served-model",
        ))
        self.assertTrue(emitted)
        task_calls: list[dict] = []
        run_calls: list[dict] = []
        task_entered = threading.Event()
        task_exited = threading.Event()
        run_entered = threading.Event()
        release_task = threading.Event()
        hook_block_secs = 10.0
        schedule_task = adapt_hooks.schedule_post_task_check
        schedule_run = adapt_hooks.schedule_post_run_check
        caller_thread = threading.get_ident()

        def slow_task_runner(_cli, *, attempt_id="", **_kwargs):
            if attempt_id:
                task_entered.set()
                try:
                    release_task.wait(hook_block_secs)
                finally:
                    task_exited.set()
            else:
                run_entered.set()
            return {"changed": False, "events": []}

        def track_task_schedule(cli, **kwargs):
            task_calls.append({"cli": cli, "thread": threading.get_ident(), **kwargs})
            return schedule_task(cli, **kwargs)

        def track_run_schedule(run_id, **kwargs):
            run_calls.append({"run_id": run_id, "thread": threading.get_ident(), **kwargs})
            return schedule_run(run_id, **kwargs)

        with (
            patch("hflow.adapt_hooks.run_post_task_check", slow_task_runner),
            patch("hflow.adapt_hooks.schedule_post_task_check", track_task_schedule),
            patch("hflow.adapt_hooks.schedule_post_run_check", track_run_schedule),
        ):
            try:
                started = time.perf_counter()
                orch._complete(attempt)
                complete_elapsed = time.perf_counter() - started
                self.assertFalse(task_exited.is_set(), "_complete waited for blocked post-task hook")
                self.assertLess(
                    complete_elapsed,
                    hook_block_secs / 2,
                    f"_complete blocked for {complete_elapsed:.3f}s",
                )
                self.assertTrue(task_entered.wait(5.0))
                self.assertFalse(task_exited.is_set(), "post-task hook exited before release")
                started = time.perf_counter()
                finished = orch._finish({"ok": True})
                finish_elapsed = time.perf_counter() - started
                self.assertFalse(task_exited.is_set(), "_finish waited for blocked post-task hook")
                self.assertFalse(run_entered.is_set(), "post-run hook bypassed blocked post-task hook")
                self.assertLess(
                    finish_elapsed,
                    hook_block_secs / 2,
                    f"_finish blocked for {finish_elapsed:.3f}s",
                )
            finally:
                release_task.set()
            self.assertTrue(task_exited.wait(5.0))
            self.assertTrue(run_entered.wait(5.0))
            adapt_hooks.wait_for_idle(timeout_secs=5.0)
        self.assertEqual(finished["status"], "completed")
        self.assertEqual(adapt_observer.get_global_observer().drain(attempt_id=attempt_id), [])
        self.assertEqual(task_calls[0]["cli"], "codex")
        self.assertEqual(task_calls[0]["slot"], "shard")
        self.assertEqual(task_calls[0]["attempt_id"], attempt_id)
        self.assertEqual(task_calls[0]["run_id"], orch.run_id)
        self.assertEqual(task_calls[0]["observations"][0]["provider_reported_model"], "served-model")
        self.assertEqual(task_calls[0]["thread"], caller_thread)
        self.assertEqual(run_calls[0]["run_id"], orch.run_id)
        self.assertEqual(run_calls[0]["clis"], ["codex"])
        self.assertEqual(run_calls[0]["thread"], caller_thread)
        events = self.ledger.list_events(orch.run_id, event_types=["job.finished"])
        self.assertEqual(events[-1].payload.get("requested_model"), "requested-model")
        self.assertEqual(events[-1].payload.get("provider_reported_model"), "served-model")
        row = self.ledger._one(
            "SELECT model_id FROM runner_telemetry WHERE runner_id = ? ORDER BY id DESC LIMIT 1",
            ("codex",),
        )
        self.assertIsNotNone(row)
        self.assertEqual(row["model_id"], "requested-model")

    def test_disable_env_skips_drain_and_hooks(self) -> None:
        orch, attempt = self._prepared("att-adapt-disabled")
        attempt_id = attempt.task.attempt_id
        self.assertTrue(adapt_observer.get_global_observer().emit(adapt_observer.ObservationEvent(
            cli="codex", slot="shard", attempt_id=attempt_id, run_id=orch.run_id,
            signal_kind="model_served", source="screen", detail="keep-me",
        )))
        called = threading.Event()

        def mark(*_args, **_kwargs):
            called.set()
            return False

        with (
            patch.dict(os.environ, {"HFLOW_DISABLE_ADAPT_HOOKS": "1"}),
            patch("hflow.adapt_hooks.schedule_post_task_check", mark),
            patch("hflow.adapt_hooks.schedule_post_run_check", mark),
        ):
            orch._complete(attempt)
            orch._finish({"ok": True})
            self.assertFalse(called.wait(0.2))
        left = adapt_observer.get_global_observer().drain(attempt_id=attempt_id)
        self.assertEqual([event.detail for event in left], ["keep-me"])

    def test_screen_and_headless_output_are_side_channeled(self) -> None:
        seen: list[tuple] = []

        class Recorder:
            def observe_jsonl_line(self, line, **kwargs):
                seen.append(("jsonl", line, kwargs))
                return []

            def observe_text_chunk(self, text, **kwargs):
                seen.append(("text", text, kwargs))
                return []

        handle = {
            "name": "shard",
            "task": WorkerTask(
                "shard", "codex:served-slot", ".",
                run_id="run-side", task_id="task-side", attempt_id="att-side",
            ),
            "identity": type("Identity", (), {"attempt_id": "att-side", "run_id": "run-side"})(),
        }
        executor = object.__new__(HerdrFleetWorkerExecutor)
        executor.resources = None
        executor.spec = self.spec("solo")
        with patch("hflow.adapt_observer.get_global_observer", return_value=Recorder()):
            v1_driver._observe_screen_tail(
                {"name": "shard", "runner": "codex:served-slot", "attempt_id": "att-side", "run_id": "run-side", "tid": "t1"},
                "screen banner",
            )
            v1_driver._observe_screen_tail({"name": "shard", "runner": "codex"}, "")
            executor._observe_captured_output(
                handle,
                stdout='{"type":"model"}\nplain banner',
                stderr="stderr banner",
            )
            executor._observe_captured_output(handle, text='{"kind":"tail"}\nremote banner', source="screen")

        self.assertEqual(seen[0][0], "text")
        self.assertEqual(seen[0][1], "screen banner")
        self.assertEqual(seen[0][2]["source"], "screen")
        self.assertEqual(seen[0][2]["cli"], "codex")
        self.assertEqual(seen[0][2]["slot"], "shard")
        self.assertEqual(seen[0][2]["attempt_id"], "att-side")
        self.assertEqual(seen[0][2]["requested_model"], "served-slot")
        kinds = [(item[0], item[1]) for item in seen[1:]]
        self.assertIn(("jsonl", '{"type":"model"}'), kinds)
        self.assertIn(("text", "plain banner"), kinds)
        self.assertIn(("text", "stderr banner"), kinds)
        self.assertNotIn(("jsonl", '{"kind":"tail"}'), kinds)
        self.assertIn(("text", '{"kind":"tail"}\nremote banner'), kinds)
        stderr = next(item for item in seen if item[1] == "stderr banner")
        self.assertEqual(stderr[2]["source"], "stderr")
        self.assertEqual(stderr[2]["attempt_id"], "att-side")
        self.assertEqual(stderr[2]["run_id"], "run-side")

    def test_formation_canary_telemetry_and_failover_use_launched_handle_metadata(self) -> None:
        from hflow import model_stack, resources as resources_mod

        hflow_home = self.root / "canary-home"
        hflow_home.mkdir()
        catalog = model_stack.CatalogSnapshot(
            clis={
                "omp": model_stack.CliCatalogEntry(
                    binary="omp",
                    ok=True,
                    models=[
                        model_stack.DiscoveredModel(
                            cli="omp", model_id="stable-gateway/glm-5",
                            provider="stable-gateway", family="glm", source="omp",
                        ),
                        model_stack.DiscoveredModel(
                            cli="omp", model_id="canary-gateway/glm-5",
                            provider="canary-gateway", family="glm", source="omp",
                        ),
                    ],
                ),
            }
        )
        (hflow_home / "config.json").write_text(json.dumps({
            "executors": {
                "omp": {"supports_readonly": True},
            },
            "model_stack": {
                "slots": {
                    "omp": {
                        "family": "glm",
                        "include_patterns": [],
                        "policy": "canary",
                        "previous_stable": "stable-gateway/glm-5",
                        "canary_model": "canary-gateway/glm-5",
                        "canary_ratio": 0.5,
                    }
                }
            }
        }), encoding="utf-8")

        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "HFLOW_DISABLE_ADAPT_HOOKS": "1"}, clear=False):
            model_stack.save_catalog(catalog)
            rm = resources_mod.ResourceManager(self.ledger)

            # Headless build captures exact launched canary telemetry_out without drifting.
            headless_meta: dict[str, str] = {}
            with patch("hflow.model_stack.random.random", return_value=0.1):
                cmd = rm.build_headless_cmd("omp", "inspect", telemetry_out=headless_meta)
            self.assertIn("canary-gateway/glm-5", cmd)
            self.assertEqual(headless_meta["model_id"], "canary-gateway/glm-5")
            self.assertEqual(headless_meta["quota_bucket"], "omp:canary-gateway")
            self.assertEqual(headless_meta["policy"], "canary")

            # Formation pre-selected profile had stable-gateway/glm-5, while launched handle ran canary-gateway/glm-5.
            spec = self.spec("solo")
            orch = self.orchestrator(spec)
            orch.no_viz = True
            orch.mode = "solo"
            record = self.ledger.create_run(spec, base_sha=self.base, resolved_mode="solo")
            orch.run_id = record["run_id"]
            orch.base_sha = self.base
            orch._profiles["omp"] = RunnerProfile(
                id="omp", tier="low", adapter="omp", binary="omp",
                model_id="stable-gateway/glm-5", model_family="glm",
                quota_bucket="omp:stable-gateway",
            )
            self.ledger.register_attempt(
                orch.run_id, spec.task_id, "att-canary", runner="omp", role="shard", work_dir=str(self.repo),
            )
            attempt = _Attempt(
                WorkerTask("shard", "omp", str(self.repo), run_id=orch.run_id, task_id=spec.task_id, attempt_id="att-canary", role="shard", base_sha=self.base),
                handle={"tid": "t-canary", "telemetry_meta": dict(headless_meta)},
                sha=self.base,
                started_at=time.monotonic() - 1.0,
            )
            with patch("hflow.model_stack.random.random", side_effect=AssertionError("must not resample canary")):
                orch._complete(attempt, status="completed")

            events = self.ledger.list_events(orch.run_id, event_types=["job.finished"])
            self.assertEqual(events[-1].payload.get("requested_model"), "canary-gateway/glm-5")
            slot_stats = self.ledger.summarize_runner_telemetry(group_by="slot_model")
            self.assertIn("omp|omp:canary-gateway/glm-5", slot_stats)
            self.assertNotIn("omp|omp:stable-gateway/glm-5", slot_stats)

            # v3 quota exhaustion also records exact launched canary model and bucket without re-sampling.
            with patch("hflow.model_stack.random.random", side_effect=AssertionError("must not resample canary")):
                orch._record_quota_exhaustion(
                    "omp", "usage limit reached", host_id="local", telemetry_meta=headless_meta,
                )
            self.assertIn("omp:canary-gateway", orch._exhausted_buckets)
            self.assertNotIn("omp:stable-gateway", orch._exhausted_buckets)
            incidents = [inc for inc in self.ledger.list_incidents() if inc["runner_id"] == "omp"]
            self.assertTrue(incidents)
            self.assertTrue(all(inc["model_id"] == "canary-gateway/glm-5" for inc in incidents))

    def test_v3_cleanup_race_and_headless_audit_preserve_canary_telemetry_and_bucket(self) -> None:
        from hflow import model_stack, resources as resources_mod

        hflow_home = self.root / "canary-v3-home"
        hflow_home.mkdir()
        catalog = model_stack.CatalogSnapshot(
            clis={
                "omp": model_stack.CliCatalogEntry(
                    binary="omp",
                    ok=True,
                    models=[
                        model_stack.DiscoveredModel(
                            cli="omp", model_id="stable-gateway/glm-5",
                            provider="stable-gateway", family="glm", source="omp",
                        ),
                        model_stack.DiscoveredModel(
                            cli="omp", model_id="canary-gateway/glm-5",
                            provider="canary-gateway", family="glm", source="omp",
                        ),
                    ],
                ),
            }
        )
        (hflow_home / "config.json").write_text(json.dumps({
            "executors": {
                "omp": {"supports_readonly": True},
            },
            "model_stack": {
                "slots": {
                    "omp": {
                        "family": "glm",
                        "include_patterns": [],
                        "policy": "canary",
                        "previous_stable": "stable-gateway/glm-5",
                        "canary_model": "canary-gateway/glm-5",
                        "canary_ratio": 0.5,
                    }
                }
            }
        }), encoding="utf-8")

        canary_meta = {
            "cli": "omp",
            "binary": "omp",
            "model_id": "canary-gateway/glm-5",
            "model_family": "glm",
            "policy": "canary",
            "dialect": "omp",
            "quota_bucket": "omp:canary-gateway",
        }

        class CanaryQuotaExecutor(FakeExecutor):
            def __init__(self, root: Path, ledger: Ledger) -> None:
                super().__init__(root, ledger)
                self.available_runners = ["omp", "omp:stable-gateway/glm-5", "codex", "claude"]
                self.cleaned_handles: list[dict] = []

            def spawn_worker(self, task: WorkerTask) -> dict:
                handle = super().spawn_worker(task)
                if task.runner == "omp":
                    handle["telemetry_meta"] = dict(canary_meta)
                elif task.runner == "omp:stable-gateway/glm-5":
                    handle["telemetry_meta"] = {
                        "cli": "omp", "binary": "omp", "model_id": "stable-gateway/glm-5",
                        "model_family": "glm", "policy": "explicit", "dialect": "omp",
                        "quota_bucket": "omp:stable-gateway",
                    }
                return handle

            def wait_worker(self, handle: dict) -> dict:
                task = handle["task"]
                if task.runner == "omp":
                    return {"ok": False, "status": "QUOTA_EXHAUSTED", "error": "Usage limit reached"}
                return super().wait_worker(handle)

            def cleanup_worker(self, handle: dict, *, prune_empty_worktree: bool = False) -> dict:
                self.cleaned_handles.append(handle)
                return {"ok": True}

        with patch.dict(os.environ, {"HFLOW_HOME": str(hflow_home), "HFLOW_DISABLE_ADAPT_HOOKS": "1"}, clear=False):
            model_stack.save_catalog(catalog)

            # 1) _run_worker cleans up handle BEFORE _complete + failover; canary attribution must survive.
            exec_cleanup = CanaryQuotaExecutor(self.root, self.ledger)
            spec = self.spec(
                "solo",
                runners=["omp", "omp:stable-gateway/glm-5", "codex"],
                qa_policy=QaPolicy(skip_audit=True, enable_quota_failover=True, max_quota_failovers=2),
            )
            orch = self.orchestrator(spec, executor=exec_cleanup)
            orch.no_viz = True
            orch.mode = "solo"
            record = self.ledger.create_run(spec, base_sha=self.base, resolved_mode="solo")
            orch.run_id = record["run_id"]
            orch.base_sha = self.base
            orch._profiles["omp"] = RunnerProfile(
                id="omp", tier="low", adapter="omp", binary="omp",
                model_id="stable-gateway/glm-5", model_family="glm",
                quota_bucket="omp:stable-gateway",
            )
            orch._profiles["omp:stable-gateway/glm-5"] = RunnerProfile(
                id="omp:stable-gateway/glm-5", tier="low", adapter="omp", binary="omp",
                model_id="stable-gateway/glm-5", model_family="glm",
                quota_bucket="omp:stable-gateway",
            )
            orch._profiles["codex"] = RunnerProfile(
                id="codex", tier="high", adapter="codex", binary="codex",
                model_id="gpt-5.4", model_family="openai", quota_bucket="openai",
            )
            first = orch._prepare("shard", "omp", mode="solo", base_sha=self.base, work_dir=str(self.repo))
            with patch("hflow.model_stack.random.random", side_effect=AssertionError("must not resample canary")):
                final = orch._run_worker_with_failover(
                    first, pool=["omp", "omp:stable-gateway/glm-5", "codex"], mode="solo",
                )
            self.assertTrue(exec_cleanup.cleaned_handles)
            self.assertEqual(final.task.runner, "omp:stable-gateway/glm-5")
            self.assertIn("omp:canary-gateway", orch._exhausted_buckets)
            self.assertNotIn("omp:stable-gateway", orch._exhausted_buckets)
            finished_events = self.ledger.list_events(orch.run_id, event_types=["job.finished"])
            omp_finished = [e for e in finished_events if e.payload.get("runner") == "omp"]
            self.assertEqual(omp_finished[-1].payload.get("requested_model"), "canary-gateway/glm-5")
            slot_stats = self.ledger.summarize_runner_telemetry(group_by="slot_model")
            self.assertIn("omp|omp:canary-gateway/glm-5", slot_stats)
            self.assertNotIn("omp|omp:stable-gateway/glm-5", slot_stats)
            omp_incidents = [inc for inc in self.ledger.list_incidents() if inc["runner_id"] == "omp"]
            self.assertTrue(omp_incidents)
            self.assertTrue(all(inc["model_id"] == "canary-gateway/glm-5" for inc in omp_incidents))

            # 2) Race callback forwards failed_bucket so healthy same-tier stable beats cross-tier codex.
            race_ledger = Ledger(self.root / "race-canary.db")
            race_exec = CanaryQuotaExecutor(self.root, race_ledger)
            race_spec = self.spec(
                "race",
                runners=["omp", "claude", "omp:stable-gateway/glm-5", "codex"],
                hypotheses=["h1", "h2"],
                allow_same_family_race=True,
                qa_policy=QaPolicy(skip_audit=True, enable_quota_failover=True, max_quota_failovers=2),
            )
            race_orch = self.orchestrator(race_spec, executor=race_exec, ledger=race_ledger)
            race_orch.no_viz = True
            race_orch._profiles["omp"] = RunnerProfile(
                id="omp", tier="low", adapter="omp", binary="omp",
                model_id="stable-gateway/glm-5", model_family="glm",
                quota_bucket="omp:stable-gateway",
            )
            race_orch._profiles["omp:stable-gateway/glm-5"] = RunnerProfile(
                id="omp:stable-gateway/glm-5", tier="low", adapter="omp", binary="omp",
                model_id="stable-gateway/glm-5", model_family="glm",
                quota_bucket="omp:stable-gateway",
            )
            race_orch._profiles["codex"] = RunnerProfile(
                id="codex", tier="high", adapter="codex", binary="codex",
                model_id="gpt-5.4", model_family="openai", quota_bucket="openai",
            )
            race_orch._profiles["claude"] = RunnerProfile(
                id="claude", tier="high", adapter="claude", binary="claude",
                model_id="claude-sonnet", model_family="claude", quota_bucket="anthropic",
            )
            with patch("hflow.model_stack.random.random", side_effect=AssertionError("must not resample canary")):
                race_result = race_orch.execute()
            failover_events = race_ledger.list_events(race_result["run_id"], event_types=["runner.failover"])
            self.assertTrue(failover_events)
            self.assertEqual(failover_events[0].payload.get("from_runner"), "omp")
            self.assertEqual(failover_events[0].payload.get("to_runner"), "omp:stable-gateway/glm-5")
            self.assertEqual(failover_events[0].payload.get("from_bucket"), "omp:canary-gateway")

            # 3) Headless audit quota branch preserves audit_meta into incident and Formation._run_audit.
            audit_ledger = Ledger(self.root / "audit-canary.db")
            audit_spec = self.spec(
                "audit",
                runners=["codex"],
                qa_policy=QaPolicy(skip_audit=False, enable_quota_failover=True, max_quota_failovers=1),
            )
            real_rm = resources_mod.ResourceManager(audit_ledger)
            real_exec = HerdrFleetWorkerExecutor(audit_spec, ledger=audit_ledger, resources=real_rm)
            real_subproc_popen = subprocess.Popen

            class _QuotaAuditPopen:
                pid = 0
                returncode = 1

                def poll(self):
                    return 1

                def communicate(self, timeout=None):
                    return "", "Usage limit reached"

            def selective_popen(cmd, *args, **kwargs):
                if isinstance(cmd, list) and cmd and cmd[0] == "omp":
                    return _QuotaAuditPopen()
                return real_subproc_popen(cmd, *args, **kwargs)

            with (
                patch.object(
                    model_stack.ModelStack,
                    "_select_canary",
                    side_effect=[True, AssertionError("must not resample")],
                ),
                patch("hflow.executor.subprocess.Popen", side_effect=selective_popen),
            ):
                verdict_dict = real_exec.run_audit(str(self.repo), "omp", depth="strict", subject_sha=self.base)
            self.assertIsInstance(verdict_dict, dict)
            self.assertEqual(verdict_dict.get("failure_domain"), "quota_exhausted")
            self.assertEqual(verdict_dict.get("telemetry_meta", {}).get("model_id"), "canary-gateway/glm-5")
            self.assertEqual(verdict_dict.get("telemetry_meta", {}).get("quota_bucket"), "omp:canary-gateway")
            audit_incidents = [inc for inc in audit_ledger.list_incidents() if inc["runner_id"] == "omp"]
            self.assertTrue(audit_incidents)
            self.assertTrue(all(inc["model_id"] == "canary-gateway/glm-5" for inc in audit_incidents))

            audit_fake_exec = FakeExecutor(self.root, audit_ledger)
            audit_fake_exec.available_runners = ["omp", "omp:stable-gateway/glm-5", "claude"]
            audit_orch = self.orchestrator(audit_spec, executor=audit_fake_exec, ledger=audit_ledger)
            audit_orch.no_viz = True
            audit_orch.mode = "audit"
            audit_orch.run_id = audit_ledger.create_run(audit_spec, base_sha=self.base, resolved_mode="audit")["run_id"]
            audit_orch.base_sha = self.base
            audit_orch._active_reviewers = ["omp", "omp:stable-gateway/glm-5", "claude"]
            audit_orch._profiles["omp"] = RunnerProfile(
                id="omp", tier="low", adapter="omp", binary="omp",
                model_id="stable-gateway/glm-5", model_family="glm",
                quota_bucket="omp:stable-gateway", supports_readonly=True,
            )
            audit_orch._profiles["omp:stable-gateway/glm-5"] = RunnerProfile(
                id="omp:stable-gateway/glm-5", tier="low", adapter="omp", binary="omp",
                model_id="stable-gateway/glm-5", model_family="glm",
                quota_bucket="omp:stable-gateway", supports_readonly=True,
            )
            audit_orch._profiles["claude"] = RunnerProfile(
                id="claude", tier="high", adapter="claude", binary="claude",
                model_id="claude-sonnet", model_family="claude",
                quota_bucket="anthropic", supports_readonly=True,
            )
            audit_calls: list[str] = []

            def fake_run_audit(_work_dir, runner, **_kwargs):
                audit_calls.append(runner)
                if runner == "omp":
                    return dict(verdict_dict)
                return {"passed": True, "decision": True, "summary": "ok", "defects": [], "evidence_refs": []}

            audit_orch.executor.run_audit = fake_run_audit
            source = _Attempt(
                WorkerTask("main", "codex", str(self.repo), run_id=audit_orch.run_id, task_id=audit_spec.task_id),
                sha=self.base,
            )
            with patch("hflow.model_stack.random.random", side_effect=AssertionError("must not resample canary")):
                verdict, _ = audit_orch._run_audit(
                    source, "omp", kind="independent_audit", mode="audit",
                    verification=VerifyResult("v", "", self.base, status="pass"),
                )
            self.assertTrue(verdict.passed)
            self.assertEqual(audit_calls, ["omp", "omp:stable-gateway/glm-5"])
            self.assertIn("omp:canary-gateway", audit_orch._exhausted_buckets)
            self.assertNotIn("omp:stable-gateway", audit_orch._exhausted_buckets)
            audit_incidents_after = [inc for inc in audit_ledger.list_incidents() if inc["runner_id"] == "omp"]
            self.assertTrue(all(inc["model_id"] == "canary-gateway/glm-5" for inc in audit_incidents_after))

            # 4) Headless audit TimeoutExpired carrying quota stderr + >40 lines of normal stdout
            #    still emits quota verdict + audit_meta (stdout cannot push stderr out of the window).
            timeout_ledger = Ledger(self.root / "audit-timeout-canary.db")
            timeout_rm = resources_mod.ResourceManager(timeout_ledger)
            timeout_exec = HerdrFleetWorkerExecutor(audit_spec, ledger=timeout_ledger, resources=timeout_rm)
            noisy_stdout = "\n".join(f"normal progress line {i}" for i in range(60))

            def timeout_quota_popen(cmd, *args, **kwargs):
                if isinstance(cmd, list) and cmd and cmd[0] == "omp":
                    raise subprocess.TimeoutExpired(cmd, 30, output=noisy_stdout, stderr="Usage limit reached")
                return real_subproc_popen(cmd, *args, **kwargs)

            with (
                patch.object(
                    model_stack.ModelStack,
                    "_select_canary",
                    side_effect=[True, AssertionError("must not resample")],
                ),
                patch("hflow.executor.subprocess.Popen", side_effect=timeout_quota_popen),
            ):
                timeout_verdict = timeout_exec.run_audit(str(self.repo), "omp", depth="strict", subject_sha=self.base)
            self.assertIsInstance(timeout_verdict, dict)
            self.assertEqual(timeout_verdict.get("failure_domain"), "quota_exhausted")
            self.assertEqual(timeout_verdict.get("telemetry_meta", {}).get("model_id"), "canary-gateway/glm-5")
            self.assertEqual(timeout_verdict.get("telemetry_meta", {}).get("quota_bucket"), "omp:canary-gateway")
            timeout_incs = [inc for inc in timeout_ledger.list_incidents() if inc["runner_id"] == "omp"]
            self.assertEqual(len(timeout_incs), 1)
            self.assertEqual(timeout_incs[0]["category"], "auth_or_quota")
            self.assertEqual(timeout_incs[0]["model_id"], "canary-gateway/glm-5")

            # 5) Incident ledger deduplicates per (fingerprint, runner_id, host_id, model_id),
            #    keeping canary and stable errors separate instead of overwriting canary.
            from hflow import selftest as selftest_mod
            selftest_mod.record_incident(
                timeout_ledger,
                text="QUOTA_EXHAUSTED: Usage limit reached",
                runner_id="omp", binary="omp", model_id="stable-gateway/glm-5",
                source="headless_audit", failure_domain="quota_exhausted",
            )
            selftest_mod.record_incident(
                timeout_ledger,
                text="QUOTA_EXHAUSTED: Usage limit reached",
                runner_id="omp", binary="omp", model_id="canary-gateway/glm-5",
                source="headless_audit", failure_domain="quota_exhausted",
            )
            by_model = {inc["model_id"]: inc for inc in timeout_ledger.list_incidents() if inc["runner_id"] == "omp"}
            self.assertEqual(set(by_model), {"canary-gateway/glm-5", "stable-gateway/glm-5"})
            self.assertEqual(by_model["canary-gateway/glm-5"]["count"], 2)
            self.assertEqual(by_model["stable-gateway/glm-5"]["count"], 1)

            # 6) v3 Herdr interactive spawn respects model-level backoff stored in the executor's ledger DB.
            herdr_ledger = Ledger(self.root / "herdr-backoff.db")
            herdr_rm = resources_mod.ResourceManager(herdr_ledger)
            herdr_rm.record_runtime_failure(
                "omp", "usage limit reached", binary="omp", model_id="canary-gateway/glm-5", policy="canary",
            )
            herdr_exec = HerdrFleetWorkerExecutor(spec, ledger=herdr_ledger, resources=herdr_rm)
            launched_cmds: list[list[str]] = []

            def fake_hc_run(cmd, **_kwargs):
                launched_cmds.append(list(cmd))
                return subprocess.CompletedProcess(cmd, 0, json.dumps({"address": "t-herdr-1"}), "")

            with (
                patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}, clear=False),
                patch.object(model_stack.ModelStack, "_select_canary", return_value=True),
                patch.object(v1_driver, "run_cmd", side_effect=fake_hc_run),
                patch.object(v1_driver, "hc_get", return_value={"turn": 0}),
                patch.object(v1_driver, "settle_startup_trust_and_prompt"),
                patch.object(v1_driver, "place_worker_windows"),
            ):
                herdr_handle = herdr_exec.spawn_worker(
                    WorkerTask("shard", "omp", str(self.repo), run_id="run-herdr", task_id="t1", attempt_id="a1")
                )
            self.assertTrue(launched_cmds)
            self.assertIn("stable-gateway/glm-5", launched_cmds[0])
            self.assertNotIn("canary-gateway/glm-5", launched_cmds[0])
            self.assertEqual(herdr_handle.get("telemetry_meta", {}).get("model_id"), "stable-gateway/glm-5")

            # 7) Late canary quota error arriving AFTER rollback/pin to stable must NOT block pinned slot.
            rollback_ledger = Ledger(self.root / "rollback-canary.db")
            (hflow_home / "config.json").write_text(json.dumps({
                "executors": {"omp": {"supports_readonly": True}},
                "model_stack": {
                    "pins": {"omp": "stable-gateway/glm-5"},
                    "slots": {
                        "omp": {
                            "family": "glm",
                            "include_patterns": [],
                            "policy": "pin",
                            "previous_stable": "stable-gateway/glm-5",
                        }
                    },
                },
            }), encoding="utf-8")
            rollback_orch = self.orchestrator(spec, executor=FakeExecutor(self.root, rollback_ledger), ledger=rollback_ledger)
            rollback_orch._record_quota_exhaustion(
                "omp", "usage limit reached", host_id="local", telemetry_meta=canary_meta,
            )
            with (
                patch.object(resources_mod.shutil, "which", return_value="/mock/omp"),
                patch.object(resources_mod.ResourceManager, "_probe_cli", return_value=""),
            ):
                self.assertTrue(resources_mod.ResourceManager(rollback_ledger).probe_runner_health("omp").is_usable())
                self.assertFalse(resources_mod.ResourceManager(rollback_ledger).probe_runner_health("omp:canary-gateway/glm-5").is_usable())

            # 8) Real-time headless worker quota watch inspects stderr independently of 60+ noisy stdout lines
            #    and continuous stdout heartbeats every 150ms.
            import sys
            script = (
                "import sys, time\n"
                "sys.stderr.write('Usage limit reached\\n')\n"
                "sys.stderr.flush()\n"
                "for i in range(80):\n"
                "    sys.stdout.write(f'progress line {i}\\n')\n"
                "sys.stdout.flush()\n"
                "for i in range(100):\n"
                "    sys.stdout.write(f'heartbeat {i}\\n')\n"
                "    sys.stdout.flush()\n"
                "    time.sleep(0.15)\n"
            )
            proc = subprocess.Popen(
                [sys.executable, "-c", script],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
            try:
                started = time.monotonic()
                _, _, timed_out, stalled_match = timeout_exec._communicate_headless(proc, timeout=12)
                elapsed = time.monotonic() - started
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=3)
            self.assertFalse(timed_out)
            self.assertTrue(stalled_match and "Usage limit reached" in stalled_match, stalled_match)
            self.assertLess(elapsed, 6.0)

            # 9) Remote scheduling admits a target node where canary is backed off and stable is healthy.
            from hflow.contracts import FleetConfig, FleetNode
            remote_sched_ledger = Ledger(self.root / "remote-sched-canary.db")
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "omp": {
                            "family": "glm",
                            "include_patterns": [],
                            "policy": "canary",
                            "previous_stable": "stable-gateway/glm-5",
                            "canary_model": "canary-gateway/glm-5",
                            "canary_ratio": 0.5,
                        }
                    }
                }
            }), encoding="utf-8")
            remote_sched_rm = resources_mod.ResourceManager(remote_sched_ledger)
            remote_sched_rm.record_runtime_failure(
                "omp", "usage limit reached", host_id="ubuntu",
                binary="omp", model_id="canary-gateway/glm-5", policy="canary",
            )
            remote_node = FleetNode("ubuntu", "ubuntu", is_local=False, online=True, available_clis=["omp"])
            remote_spec = self.spec(
                "solo",
                runners=["omp"],
                fleet=FleetConfig(target_host="ubuntu"),
                qa_policy=QaPolicy(skip_audit=True),
            )
            remote_exec_stub = FakeExecutor(self.root, remote_sched_ledger)
            remote_exec_stub.available_runners = None
            remote_orch = self.orchestrator(remote_spec, executor=remote_exec_stub, ledger=remote_sched_ledger)
            remote_orch.fleet_nodes = [remote_node]
            with patch("hflow.model_stack.random.random", return_value=0.1):
                admitted = remote_orch._runners()
            self.assertIn("omp", admitted)
            # When BOTH canary and stable are backed off on the remote node, admission rejects omp.
            remote_sched_rm.record_runtime_failure(
                "omp", "usage limit reached", host_id="ubuntu",
                binary="omp", model_id="stable-gateway/glm-5", policy="canary",
            )
            with patch("hflow.model_stack.random.random", return_value=0.1):
                rejected = remote_orch._runners()
            self.assertNotIn("omp", rejected)


if __name__ == "__main__":
    unittest.main()
