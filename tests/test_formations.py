"""Formation-level tests through real persistence and temporary Git repositories."""

from dataclasses import replace
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from hflow.comms import EventComms
from hflow.contracts import (
    AuditVerdict, CloseoutPolicy, DeliveryPolicy, DeliveryResult, EventEmitter, ExecutionSpec,
    QaPolicy, RunnerProfile, VerifyResult,
)
from hflow.formations import FormationOrchestrator, _HYPOTHESES, resolve_formation
from hflow.ledger import Ledger, LedgerConflictError
from hflow.memory import SharedMemory, materialize_worktree
from hflow.resources import ResourceManager


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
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
        self.on_wait = None
        self.on_verify = None
        self.on_audit = None
        self.navigator_reply = None
        self.commit_results = True

    def spawn_worker(self, task):
        self.spawns.append(task)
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


class FormationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="test-hflow-formations-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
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
        self.addCleanup(release.set)

        def wait_for_release(*_):
            reached.set()
            release.wait(5)
            return {"returncode": 0}

        self.executor.on_wait = wait_for_release
        started = time.monotonic()
        result = self.orchestrator(self.spec("pair", pair_timeout_secs=0.25)).execute()
        elapsed = time.monotonic() - started
        release.set()
        self.assertTrue(reached.is_set())
        self.assertLess(elapsed, 2)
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
        self.assertEqual(accepted, ["a", "b", "c", "d"])
        projected = [e for e in map(json.loads, self.stream.getvalue().splitlines()) if e["event"] == "worker_completed"]
        self.assertEqual({e["taskId"] for e in projected}, {"feature"})
        self.assertEqual({e["task_id"] for e in projected}, {"a", "b", "c", "d"})
        self.assertEqual({cmd for cmd, *_ in self.executor.verifications}, {"check a", "check b", "check"})
        self.assertEqual(len(self.executor.merges), 4)
        self.assertEqual(git(result["work_dir"], "show", "HEAD:d.txt"), "d:1")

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


if __name__ == "__main__":
    unittest.main()
