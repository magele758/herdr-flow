"""Tests for v1_driver live status and hc:done without ready_file wait handling."""

from __future__ import annotations

import ast
import concurrent.futures
import json
import os
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock, patch

from hflow import v1_driver
from hflow.ledger import Ledger


class FakeClock:
    def __init__(self, start: float = 1000.0):
        self.now = start

    def time(self) -> float:
        return self.now

    def sleep(self, secs: float) -> None:
        self.now += max(0.05, float(secs))


class IsolatedV1TestCase(unittest.TestCase):
    def setUp(self) -> None:
        root = tempfile.TemporaryDirectory(prefix="hflow-v1-test-")
        self.addCleanup(root.cleanup)
        # A worker can inherit a ledger override that takes precedence over HFLOW_HOME.
        env = {key: value for key, value in os.environ.items() if not key.startswith(("HFLOW_", "HC_"))}
        env.update(HOME=root.name, HFLOW_HOME=str(Path(root.name) / "hflow"))
        env_patch = patch.dict(os.environ, env, clear=True)
        env_patch.start()
        self.addCleanup(env_patch.stop)


class V1DriverWaitTests(IsolatedV1TestCase):
    def _worker(self, name: str = "w1", runner: str = "claude", pre_turn: int = 1) -> dict:
        return {
            "name": name,
            "runner": runner,
            "tid": "t99",
            "round": 1,
            "pre_turn": pre_turn,
        }

    def test_derive_live_status_done_without_ready_is_idle_no_ready(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(pre_turn=1)
            info = {"state": "running", "turn": 2, "status": {"state": "done"}}

            st, detail, ready_exists = v1_driver.derive_worker_live_status(w, batch_dir, info=info)
            self.assertEqual(st, "IDLE_NO_READY")
            self.assertEqual(detail, "hc:done/turn=2")
            self.assertFalse(ready_exists)

            (batch_dir / "ready-w1-r1").touch()
            st2, detail2, ready_exists2 = v1_driver.derive_worker_live_status(w, batch_dir, info=info)
            self.assertEqual(st2, "READY")
            self.assertEqual(detail2, "ready_file")
            self.assertTrue(ready_exists2)

    def test_wait_single_worker_hc_done_without_ready_nudges_and_settles_early(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="claude", pre_turn=1)
            clock = FakeClock()
            info = {"state": "running", "turn": 2, "status": {"state": "done"}}
            cmds: list[list[str]] = []
            progress: dict = {}
            lock = threading.Lock()
            observed_states: list[str] = []

            def fake_run_cmd(cmd, **kwargs):
                cmds.append(list(cmd))
                return subprocess.CompletedProcess(cmd, 0, "", "")

            def fake_sleep(secs: float) -> None:
                if "w1" in progress:
                    observed_states.append(progress["w1"]["state"])
                clock.sleep(secs)

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=fake_sleep),
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", return_value="Summary printed.\n❯ \n"),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + 600.0,
                    auto_trust=True,
                    auto_nudge=True,
                    idle_nudge_sec=30,
                    idle_settle_sec=45,
                    progress=progress,
                    progress_lock=lock,
                )

            self.assertEqual(outcome, "IDLE_NO_READY")
            # Must settle well before the 600s deadline (~75-85s simulated time)
            self.assertLess(clock.now - 1000.0, 120.0)
            send_cmds = [c for c in cmds if len(c) >= 2 and c[1] == "send"]
            wait_cmds = [c for c in cmds if len(c) >= 2 and c[1] == "wait"]
            self.assertEqual(len(send_cmds), 1)
            self.assertIn("ready-w1-r1", send_cmds[0][3])
            self.assertIn("压缩/交接摘要", send_cmds[0][3])
            # Must NOT busy-loop calling `hc wait` while already hc:done
            self.assertEqual(wait_cmds, [])
            # Once IDLE_NO_READY / NUDGED is tracked, bare DONE must not clobber progress
            self.assertIn("IDLE_NO_READY", observed_states)
            self.assertNotIn("DONE", observed_states)

    def test_wait_single_worker_hc_done_recovers_to_ready_after_nudge(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            ready_file = batch_dir / "ready-w1-r1"
            w = self._worker(runner="codex", pre_turn=1)
            clock = FakeClock()
            info = {"state": "running", "turn": 2, "status": {"state": "done"}}
            nudge_count = 0

            def fake_run_cmd(cmd, **kwargs):
                nonlocal nudge_count
                if len(cmd) >= 2 and cmd[1] == "send":
                    nudge_count += 1
                    ready_file.touch()
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", return_value="All done.\n› \n"),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + 600.0,
                    auto_trust=True,
                    auto_nudge=True,
                    idle_nudge_sec=30,
                    idle_settle_sec=45,
                )

            self.assertEqual(outcome, "READY")
            self.assertEqual(nudge_count, 1)
            self.assertLess(clock.now - 1000.0, 60.0)

    def test_wait_single_worker_resets_idle_timer_when_returning_to_working(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            ready_file = batch_dir / "ready-w1-r1"
            w = self._worker(runner="claude", pre_turn=1)
            clock = FakeClock()
            sends: list[float] = []

            def fake_hc_get(_tid: str) -> dict:
                elapsed = clock.now - 1000.0
                if elapsed < 20.0:
                    return {"state": "running", "turn": 2, "status": {"state": "done"}}
                if elapsed < 80.0:
                    return {"state": "running", "turn": 2, "status": {"state": "working"}}
                if elapsed >= 95.0:
                    ready_file.touch()
                return {"state": "running", "turn": 3, "status": {"state": "done"}}

            def fake_run_cmd(cmd, **kwargs):
                if len(cmd) >= 2 and cmd[1] == "wait":
                    clock.sleep(3.0)
                elif len(cmd) >= 2 and cmd[1] == "send":
                    sends.append(clock.now - 1000.0)
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", side_effect=fake_hc_get),
                patch.object(v1_driver, "hc_read", return_value="❯ \n"),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + 600.0,
                    auto_trust=True,
                    auto_nudge=True,
                    idle_nudge_sec=30,
                    idle_settle_sec=45,
                )

            self.assertEqual(outcome, "READY")
            # Idle timer was reset during working (20s..80s); second done only lasted 15s < 30s
            self.assertEqual(sends, [])

    def test_wait_single_worker_splash_without_turn_fails_fast(self) -> None:
        splash = (
            "Cursor Agent\n"
            "v2026.12.15-99da7c2\n"
            "Tip: Cursor CLI is now Grok Build! Run `cursor-agent update` to switch.\n"
            "你是外层主控指派的 Feature Lead Worker\n"
        )
        self.assertEqual(v1_driver.infer_screen_activity("cursor-sonnet", splash), ("unknown", "live"))
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="cursor-sonnet", pre_turn=0)
            clock = FakeClock()
            info = {"state": "running", "turn": 0, "status": None}

            def fake_run_cmd(cmd, **kwargs):
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", return_value=splash),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
                patch.object(v1_driver, "_record_v1_incident"),
            ):
                outcome, returned = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + 3600.0,
                    auto_trust=False,
                    auto_nudge=True,
                )

            self.assertEqual(outcome, "FAILED_STARTUP")
            self.assertIn("no working marker", (returned or {}).get("startup_error", ""))
            self.assertLess(clock.now - 1000.0, v1_driver.STARTUP_NO_TURN_SEC + 20.0)
            self.assertGreaterEqual(clock.now - 1000.0, v1_driver.STARTUP_NO_TURN_SEC)

    def test_wait_single_worker_working_screen_is_not_a_startup_stall(self) -> None:
        working = "Thinking about the diff\n⠋ Thinking\n"
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="cursor-sonnet", pre_turn=0)
            clock = FakeClock()
            info = {"state": "running", "turn": 0, "status": None}

            def fake_run_cmd(cmd, **kwargs):
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", return_value=working),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
                patch.object(v1_driver, "_record_v1_incident"),
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + v1_driver.STARTUP_NO_TURN_SEC + 30.0,
                    auto_trust=False,
                    auto_nudge=False,
                    idle_nudge_sec=0,
                    idle_settle_sec=0,
                )

            self.assertEqual(outcome, "TIMEOUT")

    def test_wait_single_worker_midrun_silent_output_after_working_is_not_startup_stall(self) -> None:
        working = "Thinking about the diff\n⠋ Thinking\n"
        silent_build = "Compiling 42 modules...\n"
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="cursor-mid", pre_turn=0)
            clock = FakeClock()
            info = {"state": "running", "turn": 0, "status": None}
            polls = {"n": 0}

            def fake_hc_read(tid, lines=40):
                polls["n"] += 1
                return working if polls["n"] <= 2 else silent_build

            def fake_run_cmd(cmd, **kwargs):
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", side_effect=fake_hc_read),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
                patch.object(v1_driver, "_record_v1_incident"),
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + v1_driver.STARTUP_NO_TURN_SEC + 40.0,
                    auto_trust=False,
                    auto_nudge=False,
                    idle_nudge_sec=0,
                    idle_settle_sec=0,
                )

            self.assertEqual(outcome, "TIMEOUT")

    def test_wait_single_worker_empty_screen_does_not_false_trigger_startup_stall(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="omp", pre_turn=0)
            clock = FakeClock()
            info = {"state": "running", "turn": 0, "status": None}

            def fake_run_cmd(cmd, **kwargs):
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", return_value="   \n\n"),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
                patch.object(v1_driver, "_record_v1_incident") as rec_inc,
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + v1_driver.STARTUP_NO_TURN_SEC + 30.0,
                    auto_trust=False,
                    auto_nudge=False,
                    idle_nudge_sec=0,
                    idle_settle_sec=0,
                )

            self.assertEqual(outcome, "TIMEOUT")
            rec_inc.assert_not_called()

    def test_wait_single_worker_idle_nudge_zero_still_settles(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="claude", pre_turn=1)
            clock = FakeClock()
            info = {"state": "running", "turn": 2, "status": {"state": "done"}}
            cmds: list[list[str]] = []

            def fake_run_cmd(cmd, **kwargs):
                cmds.append(list(cmd))
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", return_value="❯ \n"),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + 600.0,
                    auto_trust=True,
                    auto_nudge=True,
                    idle_nudge_sec=0,
                    idle_settle_sec=20,
                )

            self.assertEqual(outcome, "IDLE_NO_READY")
            self.assertEqual([c for c in cmds if len(c) >= 2 and c[1] == "send"], [])
            self.assertLess(clock.now - 1000.0, 40.0)

    def test_wait_single_worker_hc_done_ignores_stale_spinner_text_when_static(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="claude", pre_turn=1)
            clock = FakeClock()
            info = {"state": "running", "turn": 2, "status": {"state": "done"}}
            sends: list[list[str]] = []

            def fake_run_cmd(cmd, **kwargs):
                if len(cmd) >= 2 and cmd[1] == "send":
                    sends.append(list(cmd))
                return subprocess.CompletedProcess(cmd, 0, "", "")

            stale_screen = "Report table: ⠙ Thinking | press esc to stop\n❯ \n"
            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", return_value=stale_screen),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run_cmd),
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + 600.0,
                    auto_trust=True,
                    auto_nudge=True,
                    idle_nudge_sec=10,
                    idle_settle_sec=15,
                )

            self.assertEqual(outcome, "IDLE_NO_READY")
            self.assertEqual(len(sends), 1)
            self.assertLess(clock.now - 1000.0, 50.0)

    def test_resolve_mid_balanced_batch_prefers_non_degraded_and_restores_balance(self) -> None:
        from hflow.contracts import RunnerTelemetryStats

        degraded_grok = {
            "grok": RunnerTelemetryStats(key="grok", total=6, ok_count=1, recent_failures=5, reliability=0.25, degraded=True),
            "cursor-mid": RunnerTelemetryStats(key="cursor-mid", total=6, ok_count=6, recent_failures=0, reliability=0.94, degraded=False),
        }
        routed_deg, _ = v1_driver.resolve_mid_balanced_batch(
            ["mid", "mid"], available_pool=("grok", "cursor-mid"), telemetry=degraded_grok,
        )
        self.assertEqual(routed_deg, ["cursor-mid", "cursor-mid"])

        healthy_both = {
            "grok": RunnerTelemetryStats(key="grok", total=6, ok_count=6, recent_failures=0, reliability=0.94, degraded=False),
            "cursor-mid": RunnerTelemetryStats(key="cursor-mid", total=6, ok_count=6, recent_failures=0, reliability=0.94, degraded=False),
        }
        routed_ok, _ = v1_driver.resolve_mid_balanced_batch(
            ["mid", "mid"], available_pool=v1_driver.MID_GROK_POOL, telemetry=healthy_both,
        )
        self.assertEqual(routed_ok, ["cursor-mid", "grok"])

    def test_mid_pool_and_cursor_mid_models_prefer_base_quota_grok_xhigh(self) -> None:
        self.assertEqual(v1_driver.MID_GROK_POOL, ("cursor-mid", "grok"))
        self.assertEqual(v1_driver.CURSOR_TIER_MODELS["cursor-mid"], "grok-4.7-xhigh")
        self.assertEqual(v1_driver.CURSOR_UNIFIED_TIER_MODELS["cursor-mid"], "grok-4.7@500k")
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}):
            with patch.object(v1_driver, "effective_cursor_tier_models", wraps=v1_driver.effective_cursor_tier_models):
                self.assertEqual(v1_driver.resolve_cursor_model("cursor-mid", unified=False), "grok-4.7-xhigh")
                self.assertEqual(v1_driver.resolve_cursor_model("cursor-mid", unified=True), "grok-4.7@500k")

    def test_normalize_runner_supports_omp_glm_codex_and_grok_explicit_models(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}):
            self.assertEqual(v1_driver.normalize_runner("omp-glm"), "omp:zai-org/GLM-5.3")
            self.assertEqual(v1_driver.normalize_runner("codex:gpt-5.4"), "codex:gpt-5.4")
            self.assertEqual(v1_driver.normalize_runner("grok:grok-4.7@500k"), "grok:grok-4.7@500k")
            for blocked in ("grok:grok-4.7-build-fast@500k", "grok:kimi-k3-1"):
                with self.subTest(blocked=blocked), self.assertRaises(SystemExit):
                    v1_driver.normalize_runner(blocked)
            self.assertEqual(v1_driver.runner_bin("codex:gpt-5.4"), "codex")
            self.assertEqual(v1_driver.runner_bin("grok:grok-4.7@500k"), "grok")

    def test_interactive_agy_prompt_is_attached_to_i_flag(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}):
            cmd = v1_driver._interactive_runner_command("agy", "--leading-dash-task", Path(td), td)
            self.assertEqual(cmd[-1], "-i=--leading-dash-task")
            self.assertNotIn("-i", cmd)
            self.assertNotIn("--leading-dash-task", cmd)

    def test_interactive_grok_command_is_locked_to_model_and_effort(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}):
            for runner in ("grok", "grok:grok-4.7@500k"):
                with self.subTest(runner=runner):
                    cmd = v1_driver._interactive_runner_command(runner, "go", Path(td), td)
                    self.assertEqual(cmd[cmd.index("--model") + 1], "grok-4.7@500k")
                    self.assertEqual(cmd[cmd.index("--reasoning-effort") + 1], "xhigh")
            with self.assertRaises(ValueError):
                v1_driver._interactive_runner_command("grok:grok-4.7-build-fast@500k", "go", Path(td), td)

    def test_omp_provider_denial_fails_fast_without_bare_command(self) -> None:
        policies = (
            {"deny_providers": ["xai", "openai", "zai-org", "anthropic", "google"]},
            {"allow_providers": ["no-such-provider"]},
        )
        for policy in policies:
            with self.subTest(policy=sorted(policy)), tempfile.TemporaryDirectory() as td, patch.dict(
                os.environ, {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""},
            ):
                config = {"model_stack": {"slots": {"omp": policy}}}
                (Path(td) / "config.json").write_text(json.dumps(config), encoding="utf-8")
                with self.assertRaises(ValueError) as caught:
                    v1_driver._interactive_runner_command("omp", "go", Path(td), td)
                self.assertNotIn("--auto-approve", str(caught.exception))
                message = str(caught.exception).lower()
                self.assertTrue(
                    "disallowed" in message or "no model available" in message,
                    message,
                )
                job = {
                    "name": "feat",
                    "runner": "omp",
                    "worktree": td,
                    "prompt_file": str(Path(td) / "prompt.md"),
                }
                with patch.object(v1_driver, "run_cmd") as run_cmd:
                    with self.assertRaises(ValueError):
                        v1_driver.launch_hc_worker(
                            job, "batch123", Path(td), "go", Path(td) / "ready", "shared",
                        )
                    run_cmd.assert_not_called()

    def test_default_omp_command_still_builds_without_provider_policy(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}):
            cmd = v1_driver._interactive_runner_command("omp", "go", Path(td), td)
            self.assertEqual(cmd[0], "omp")
            self.assertIn("--auto-approve", cmd)

    def test_custom_omp_slot_rejects_empty_fallback_before_launch(self) -> None:
        from hflow import model_stack as ms

        slot = "omp-custom"
        denied = ms.parse_model_attributes("omp", "gateway-a/gpt-fixture", provider="gateway-a")
        cases = (({"deny_providers": ["gateway-a"]}, [denied]), ({}, []))
        for policy, models in cases:
            with self.subTest(policy=policy), tempfile.TemporaryDirectory() as td:
                stack = ms.ModelStack(
                    config={"model_stack": {"slots": {slot: {"cli": "omp", **policy}}}},
                    catalog=ms.CatalogSnapshot(clis={"omp": ms.CliCatalogEntry(
                        binary="omp", ok=True, models=models,
                    )}),
                    env={},
                )
                resolved = stack.resolve_slot(slot)
                self.assertEqual(resolved.model_id, "")
                with patch.object(ms, "ModelStack", return_value=stack), self.assertRaises(ValueError):
                    v1_driver._interactive_runner_command(slot, "go", Path(td), td)
                # The launch defense must also catch older resolvers that did not report unavailable.
                fallback = replace(resolved, source="fallback", warning="")
                job = {"name": "feat", "runner": slot, "worktree": td}
                with (
                    patch.object(ms, "ModelStack", return_value=stack),
                    patch.object(stack, "resolve_slot", return_value=fallback),
                    patch.object(v1_driver, "run_cmd") as run_cmd,
                ):
                    with self.assertRaises(ValueError):
                        v1_driver.resolve_runner_model(stack, slot)
                    with self.assertRaises(ValueError):
                        v1_driver._interactive_runner_command(slot, "go", Path(td), td)
                    with self.assertRaises(ValueError):
                        v1_driver.launch_hc_worker(
                            job, "q1", Path(td), "go", Path(td) / "ready", "shared",
                            inject_multi_agent=False,
                        )
                    run_cmd.assert_not_called()

    def test_custom_omp_slot_requires_model_flag(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}):
            config = {
                "executors": {"omp": {"model_flag": ""}},
                "model_stack": {"slots": {"omp-custom": {
                    "cli": "omp", "fallback_model": "gateway-a/gpt-fixture",
                }}},
            }
            (Path(td) / "config.json").write_text(json.dumps(config), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "requires a model flag"):
                v1_driver._interactive_runner_command("omp-custom", "go", Path(td), td)

    def test_unified_cursor_interactive_reasoning_effort_follows_binary_help(self) -> None:
        cases = (
            ("--reasoning-effort <effort>", True),
            ("--reasoning-effort-extra <effort>", False),
            ("", False),
        )
        self.addCleanup(v1_driver.cursor_agent_is_unified.cache_clear)
        self.addCleanup(v1_driver.cursor_agent_supports_reasoning_effort.cache_clear)
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}):
            config = Path(td) / "config.json"
            config.write_text('{"executors": {"cursor-agent": {"bin": "cursor-wrapper"}}}', encoding="utf-8")
            for help_option, supported in cases:
                v1_driver.cursor_agent_is_unified.cache_clear()
                v1_driver.cursor_agent_supports_reasoning_effort.cache_clear()
                help_text = f"--always-approve --permission-mode\n{help_option}\n"
                with self.subTest(help_option=help_option), \
                        patch.object(v1_driver.shutil, "which", return_value="/local/cursor-wrapper"), \
                        patch.object(v1_driver.subprocess, "run", return_value=subprocess.CompletedProcess(
                            [], 0, help_text,
                        )) as run:
                    cmd = v1_driver._interactive_runner_command("cursor-mid", "go", Path(td), td)
                    self.assertEqual(cmd[0], "cursor-wrapper")
                    self.assertIn("--always-approve", cmd)
                    self.assertEqual(cmd[cmd.index("--model") + 1], "grok-4.7@500k")
                    self.assertTrue(all(call.args[0] == ["cursor-wrapper", "--help"] for call in run.call_args_list))
                    if supported:
                        self.assertEqual(cmd.count("--reasoning-effort"), 1)
                        self.assertEqual(cmd[cmd.index("--reasoning-effort") + 1], "xhigh")
                    else:
                        self.assertNotIn("--reasoning-effort", cmd)

    def test_split_caps_raise_parallel_and_auto_split(self) -> None:
        self.assertEqual(v1_driver.MAX_AUTO_SPLIT_WORKERS, 8)
        self.assertEqual(v1_driver.MAX_PARALLEL_LAUNCHES, 16)
        self.assertEqual(v1_driver.SPLIT_COLUMN_ROWS, 4)

    def _six_split_workers(self) -> list[dict]:
        return [
            {"name": f"w{i}", "runner": "claude", "tid": f"t{i}", "pane_id": None, "tab_id": None}
            for i in range(6)
        ]

    def _record_split_placements(self, state: dict, target_workers: list[dict], is_retry: bool) -> list[tuple]:
        """Drive place_worker_windows and return (name, place, anchor_pane) per worker."""
        caller_pane = "pane-caller"
        placements: list[tuple] = []
        focused = {"pane": None}

        def ls_data() -> dict:
            terminals = [{"terminal": "caller-tid", "pane": caller_pane}]
            for w in state["workers"]:
                if w.get("pane_id"):
                    terminals.append({"terminal": w["tid"], "pane": w["pane_id"]})
            return {
                "spaces": [
                    {
                        "id": "space-1",
                        "name": "main",
                        "tabs": [{"id": "tab-1", "name": "coord", "terminals": terminals}],
                    }
                ]
            }

        def fake_do(cmd: str, payload: dict):
            if cmd == "pane.focus":
                focused["pane"] = payload["pane"]
            return True, {}

        def fake_keep(tid: str, place: str, retries: int = 15, delay: float = 0.12):
            worker = next(w for w in target_workers if w["tid"] == tid)
            placements.append((worker["name"], place, focused["pane"]))
            return True, {"pane": f"pane-{worker['name']}"}

        with (
            patch.object(v1_driver, "herdr_app_ls", side_effect=ls_data),
            patch.object(v1_driver, "herdr_app_do", side_effect=fake_do),
            patch.object(v1_driver, "keep_terminal_with_retry", side_effect=fake_keep),
        ):
            v1_driver.place_worker_windows(state, target_workers, is_retry=is_retry)
        return placements

    def _column_heights(self, placements: list[tuple]) -> list[float]:
        """Binary-split model: right copies the anchor height; down halves it.

        A new column split from the full-height caller stays height 1. A new
        column split from an already-stacked top cell is shorter than 1.
        """
        heights = {"pane-caller": 1.0}
        columns: list[list[str]] = []
        current: list[str] = []
        for name, place, anchor in placements:
            pane = f"pane-{name}"
            if place == "right":
                heights[pane] = heights[anchor]
                if current:
                    columns.append(current)
                current = [pane]
            else:
                heights[pane] = heights[anchor] / 2
                heights[anchor] /= 2
                current.append(pane)
        if current:
            columns.append(current)
        return [sum(heights[pane] for pane in column) for column in columns]

    def test_place_six_workers_batch_is_two_column_grid(self) -> None:
        workers = self._six_split_workers()
        state = {"view": "split", "caller_terminal": "caller-tid", "workers": workers}
        placements = self._record_split_placements(state, workers, is_retry=False)
        self.assertEqual(
            placements,
            [
                ("w0", "right", "pane-caller"),
                ("w1", "down", "pane-w0"),
                ("w2", "down", "pane-w1"),
                ("w3", "down", "pane-w2"),
                ("w4", "right", "pane-caller"),
                ("w5", "down", "pane-w4"),
            ],
        )
        column1 = [name for name, place, _anchor in placements[:4]]
        column2 = [name for name, place, _anchor in placements[4:]]
        self.assertEqual(column1, ["w0", "w1", "w2", "w3"])
        self.assertEqual(column2, ["w4", "w5"])
        self.assertEqual([p[1] for p in placements], ["right", "down", "down", "down", "right", "down"])
        self.assertEqual(self._column_heights(placements), [1.0, 1.0])

    def test_place_six_workers_one_by_one_matches_batch_grid(self) -> None:
        workers = self._six_split_workers()
        state = {"view": "split", "caller_terminal": "caller-tid", "workers": workers}
        placements: list[tuple] = []
        for worker in workers:
            placements.extend(self._record_split_placements(state, [worker], is_retry=True))
        self.assertEqual(
            placements,
            [
                ("w0", "right", "pane-caller"),
                ("w1", "down", "pane-w0"),
                ("w2", "down", "pane-w1"),
                ("w3", "down", "pane-w2"),
                ("w4", "right", "pane-caller"),
                ("w5", "down", "pane-w4"),
            ],
        )
        self.assertEqual([w["pane_id"] for w in workers], [f"pane-w{i}" for i in range(6)])
        self.assertEqual(self._column_heights(placements), [1.0, 1.0])

    def test_retry_first_column_worker_in_eight_worker_grid_keeps_four_plus_four(self) -> None:
        workers = [
            {"name": f"w{i}", "tid": f"t-w{i}", "runner": "grok", "pane_id": None}
            for i in range(8)
        ]
        state = {"view": "split", "caller_terminal": "caller-tid", "workers": workers}
        self._record_split_placements(state, workers, is_retry=False)
        self.assertEqual([w["split_col"] for w in workers], [0, 0, 0, 0, 1, 1, 1, 1])

        # Simulate retrying w1 from column 0 (its old pane closed; 7 live panes remain: 3 in col 0, 4 in col 1).
        workers[1]["pane_id"] = None
        workers[1]["tid"] = "t-w1-retry"
        retry_placements = self._record_split_placements(state, [workers[1]], is_retry=True)
        self.assertEqual(retry_placements, [("w1", "down", "pane-w3")])
        self.assertEqual(workers[1]["split_col"], 0)
        col_counts = {
            c: sum(1 for w in workers if w.get("split_col") == c and w.get("pane_id"))
            for c in (0, 1)
        }
        self.assertEqual(col_counts, {0: 4, 1: 4})

    def test_v1_driver_imports_resources_lazily(self) -> None:
        tree = ast.parse(Path(v1_driver.__file__).read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, ast.ImportFrom) and (node.module or "").endswith("resources"):
                self.fail("v1_driver must not import resources at module level")
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "resources" or alias.name.endswith(".resources"):
                        self.fail("v1_driver must not import resources at module level")

    def test_detect_quota_exhausted_screen_ignores_warning_and_active_work(self) -> None:
        exhausted = "\x1b[31mYou've reached your monthly usage limit\x1b[0m\n"
        found = v1_driver.detect_quota_exhausted_screen(exhausted)
        self.assertIsNotNone(found)
        self.assertIn("usage limit", found or "")

        warning = "⚠ weekly limit: only 3% left · resets at 15:38 on 10 Dec · /status\n"
        self.assertIsNone(v1_driver.detect_quota_exhausted_screen(warning))
        self.assertIsNone(v1_driver.detect_quota_exhausted_screen(""))

        working_footer = "You've reached your monthly usage limit\nctrl+c to stop\n"
        working_braille = "You've reached your monthly usage limit\n\u28ff Thinking\n"
        self.assertIsNone(v1_driver.detect_quota_exhausted_screen(working_footer))
        self.assertIsNone(v1_driver.detect_quota_exhausted_screen(working_braille))

    def _quota_info(self, turn: int, status: str | None) -> dict:
        info: dict = {"state": "running", "turn": turn}
        if status is not None:
            info["status"] = {"state": status}
        return info

    def test_wait_single_worker_quota_exhausted_on_startup_and_mid_run(self) -> None:
        screen = "Error: You've reached your monthly usage limit\n"
        cases = (
            ("startup", 1, 1, None),
            ("mid-run", 1, 3, "idle"),
        )
        for label, pre_turn, turn, status in cases:
            with self.subTest(label=label):
                with tempfile.TemporaryDirectory() as td:
                    batch_dir = Path(td)
                    w = self._worker(runner="claude", pre_turn=pre_turn)
                    clock = FakeClock()
                    reads = {"n": 0}
                    err = StringIO()

                    def fake_read(_tid: str, lines: int = 60) -> str:
                        reads["n"] += 1
                        return screen

                    def fake_run(cmd, **kwargs):
                        clock.sleep(0.2)
                        return subprocess.CompletedProcess(cmd, 0, "", "")

                    with (
                        patch.object(v1_driver.time, "time", side_effect=clock.time),
                        patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                        patch.object(v1_driver, "hc_get", return_value=self._quota_info(turn, status)),
                        patch.object(v1_driver, "hc_read", side_effect=fake_read),
                        patch.object(v1_driver, "run_cmd", side_effect=fake_run),
                        patch.object(v1_driver, "_record_v1_incident") as rec,
                        redirect_stderr(err),
                    ):
                        outcome, info = v1_driver.wait_single_worker(
                            w,
                            batch_dir,
                            deadline=clock.now + 30.0,
                            auto_trust=False,
                            auto_nudge=True,
                            idle_nudge_sec=30,
                            idle_settle_sec=45,
                        )

                    self.assertEqual(outcome, "QUOTA_EXHAUSTED")
                    self.assertIsNotNone(info)
                    self.assertEqual(info["failure_domain"], "quota_exhausted")
                    self.assertIn("usage limit", info["quota_error"])
                    self.assertEqual(info["turn"], turn)
                    self.assertGreaterEqual(reads["n"], 2)
                    self.assertLess(clock.now - 1000.0, 15.0)
                    self.assertIn("QUOTA-EXHAUSTED worker 'w1' (t99, claude)", err.getvalue())
                    self.assertIn("检测到额度耗尽:", err.getvalue())
                    self.assertEqual(rec.call_args.kwargs["source"], "quota_exhausted")
                    self.assertEqual(rec.call_args.kwargs["failure_domain"], "quota_exhausted")
                    self.assertEqual(rec.call_args.args[0], "claude")

    def test_wait_single_worker_quota_requires_two_consecutive_hits(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="claude", pre_turn=1)
            clock = FakeClock()
            reads = {"n": 0}

            def fake_read(_tid: str, lines: int = 60) -> str:
                reads["n"] += 1
                if reads["n"] % 2 == 1:
                    return "You've reached your monthly usage limit\n"
                return "Still compiling the module.\n"

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=self._quota_info(3, "idle")),
                patch.object(v1_driver, "hc_read", side_effect=fake_read),
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")),
                patch.object(v1_driver, "_record_v1_incident") as rec,
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + 8.0,
                    auto_trust=False,
                    auto_nudge=False,
                    idle_nudge_sec=0,
                    idle_settle_sec=0,
                )

            self.assertEqual(outcome, "TIMEOUT")
            self.assertGreaterEqual(reads["n"], 2)
            rec.assert_not_called()

    def test_wait_single_worker_quota_second_hit_prefers_ready_file(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            ready = batch_dir / "ready-w1-r1"
            w = self._worker(runner="codex", pre_turn=1)
            clock = FakeClock()
            reads = {"n": 0}

            def fake_read(_tid: str, lines: int = 60) -> str:
                reads["n"] += 1
                if reads["n"] >= 2:
                    ready.touch()
                return "You've reached your monthly usage limit\n"

            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=self._quota_info(1, None)),
                patch.object(v1_driver, "hc_read", side_effect=fake_read),
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")),
                patch.object(v1_driver, "_record_v1_incident") as rec,
            ):
                outcome, info = v1_driver.wait_single_worker(
                    w,
                    batch_dir,
                    deadline=clock.now + 30.0,
                    auto_trust=False,
                )

            self.assertEqual(outcome, "READY")
            self.assertNotIn("failure_domain", info or {})
            rec.assert_not_called()

    def test_wait_single_worker_quota_ignores_warning_and_working_screen(self) -> None:
        screens = {
            "warning": "⚠ weekly limit: only 3% left · resets at 15:38 · /status\n❯ \n",
            "working-screen": "You've reached your monthly usage limit\nctrl+c to stop\n",
            "working-status": "You've reached your monthly usage limit\n",
        }
        cases = (
            ("warning", "idle", 3, 1, screens["warning"]),
            ("working-screen", "idle", 3, 1, screens["working-screen"]),
            ("working-status", "working", 2, 1, screens["working-status"]),
        )
        for label, status, turn, pre_turn, screen in cases:
            with self.subTest(label=label):
                with tempfile.TemporaryDirectory() as td:
                    batch_dir = Path(td)
                    w = self._worker(runner="grok", pre_turn=pre_turn)
                    clock = FakeClock()
                    err = StringIO()

                    def fake_run(cmd, **kwargs):
                        if "--timeout" in cmd:
                            clock.sleep(float(cmd[cmd.index("--timeout") + 1]))
                        else:
                            clock.sleep(0.5)
                        return subprocess.CompletedProcess(cmd, 0, "", "")

                    with (
                        patch.object(v1_driver.time, "time", side_effect=clock.time),
                        patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                        patch.object(v1_driver, "hc_get", return_value=self._quota_info(turn, status)),
                        patch.object(v1_driver, "hc_read", return_value=screen),
                        patch.object(v1_driver, "run_cmd", side_effect=fake_run),
                        patch.object(v1_driver, "_record_v1_incident") as rec,
                        redirect_stderr(err),
                    ):
                        outcome, _ = v1_driver.wait_single_worker(
                            w,
                            batch_dir,
                            deadline=clock.now + 6.0,
                            auto_trust=False,
                            auto_nudge=False,
                            idle_nudge_sec=0,
                            idle_settle_sec=0,
                        )

                    self.assertEqual(outcome, "TIMEOUT")
                    self.assertNotIn("QUOTA-EXHAUSTED", err.getvalue())
                    rec.assert_not_called()

    def test_select_v1_failover_runner_prefers_cross_bucket_same_tier(self) -> None:
        installed = {"codex", "claude", "agy", "cursor-high", "grok", "cursor-sonnet", "omp", "cursor-low"}

        def check(runner: str) -> bool:
            return runner in installed

        with patch.object(v1_driver, "_v1_existing_ledger", return_value=None):
            self.assertEqual(v1_driver.select_v1_failover_runner("cursor-mid", available_check=check), "grok")
            self.assertEqual(
                v1_driver.select_v1_failover_runner(
                    "cursor-mid",
                    available_check=lambda runner: runner in {"cursor-sonnet", "codex", "omp"},
                ),
                "codex",
            )
            self.assertEqual(
                v1_driver.select_v1_failover_runner(
                    "cursor-mid",
                    available_check=lambda runner: runner in {"cursor-sonnet", "omp"},
                ),
                "omp",
            )
            self.assertEqual(
                v1_driver.select_v1_failover_runner(
                    "codex",
                    available_check=lambda runner: runner in {"grok", "claude", "agy", "cursor-high"},
                ),
                "claude",
            )
            self.assertEqual(
                v1_driver.select_v1_failover_runner(
                    "codex",
                    tried_runners=("claude",),
                    available_check=lambda runner: runner in {"claude", "agy", "grok"},
                ),
                "agy",
            )
            self.assertIsNone(v1_driver.select_v1_failover_runner("codex", available_check=lambda _runner: False))
            self.assertEqual(
                v1_driver.select_v1_failover_runner(
                    "cursor-mid",
                    available_check=lambda runner: runner in {"cursor-sonnet", "cursor-low"},
                ),
                "cursor-sonnet",
            )

        seen: list[str] = []

        def fake_bin(runner: str) -> str:
            seen.append(runner)
            return v1_driver.RUNNERS[runner]["bin"]

        def fake_which(binary: str) -> str | None:
            if binary in {"cursor-agent", "grok"}:
                return f"/bin/{binary}"
            return None

        with (
            tempfile.TemporaryDirectory() as iso_home,
            patch.dict(os.environ, {"HFLOW_HOME": iso_home, "HFLOW_LEDGER_DB": ""}, clear=False),
            patch.object(v1_driver, "runner_bin", side_effect=fake_bin),
            patch.object(v1_driver.shutil, "which", side_effect=fake_which),
        ):
            picked = v1_driver.select_v1_failover_runner("cursor-mid")
        self.assertEqual(picked, "grok")
        self.assertNotIn("mock", seen)

    def test_detect_quota_screen_respects_16_line_activity_window(self) -> None:
        # Braille activity marker 13 lines from the bottom (outside tail[-10:], inside tail[-16:])
        # must suppress quota detection.
        lines = [
            "You've reached your monthly usage limit",
            "⠙ Thinking through edits...",
            *[f"log line {idx}" for idx in range(12)],
        ]
        self.assertIsNone(v1_driver.detect_quota_exhausted_screen("\n".join(lines)))

    def test_wait_single_worker_ignores_prompt_echo_and_handoff_quota_wording(self) -> None:
        handoff_echo = (
            "[Quota Failover Handoff] Previous runner 'cursor-mid' exhausted quota: "
            "You've hit your usage limit.\n"
            "Continue the same task in the existing worktree and branch. Do not discard partial work.\n"
            "Task: 修复 CLI 输出配额误杀：usage balance exhausted 与 You've hit your usage limit 都必须真实报错才生效\n"
        )
        screen = "❯ \n" + handoff_echo + "❯ \n"
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            prompt_file = batch_dir / "prompt-w1.md"
            prompt_file.write_text(handoff_echo, encoding="utf-8")
            w = self._worker(runner="claude", pre_turn=0)
            w["prompt_file"] = str(prompt_file)
            clock = FakeClock()
            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=self._quota_info(1, "idle")),
                patch.object(v1_driver, "hc_read", return_value=screen),
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")),
                patch.object(v1_driver, "_record_v1_incident") as rec,
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w, batch_dir, deadline=clock.now + 8.0, auto_trust=False,
                    auto_nudge=False, idle_nudge_sec=0, idle_settle_sec=0,
                )
            self.assertEqual(outcome, "TIMEOUT")
            rec.assert_not_called()

    def test_wait_single_worker_detects_new_cli_quota_error_after_prompt_echo(self) -> None:
        echo = (
            "Task: 修复 CLI 输出配额误杀：usage balance exhausted 与 You've hit your usage limit "
            "都必须真实报错才生效\n"
        )
        screens = {"views": 0}

        def fake_read(_tid: str, lines: int = 60) -> str:
            screens["views"] += 1
            if screens["views"] <= 2:
                return "❯ \n" + echo + "❯ \n"
            return "❯ \n" + echo + "Error: You've hit your usage limit\n"

        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            prompt_file = batch_dir / "prompt-w1.md"
            prompt_file.write_text(echo, encoding="utf-8")
            w = self._worker(runner="claude", pre_turn=0)
            w["prompt_file"] = str(prompt_file)
            clock = FakeClock()
            err = StringIO()
            with (
                patch.object(v1_driver.time, "time", side_effect=clock.time),
                patch.object(v1_driver.time, "sleep", side_effect=clock.sleep),
                patch.object(v1_driver, "hc_get", return_value=self._quota_info(2, "idle")),
                patch.object(v1_driver, "hc_read", side_effect=fake_read),
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")),
                patch.object(v1_driver, "_record_v1_incident") as rec,
                redirect_stderr(err),
            ):
                outcome, info = v1_driver.wait_single_worker(
                    w, batch_dir, deadline=clock.now + 20.0, auto_trust=False,
                    auto_nudge=False, idle_nudge_sec=0, idle_settle_sec=0,
                )
            self.assertEqual(outcome, "QUOTA_EXHAUSTED")
            self.assertEqual((info or {}).get("failure_domain"), "quota_exhausted")
            self.assertIn("usage limit", (info or {}).get("quota_error", ""))
            self.assertEqual(rec.call_args.kwargs["source"], "quota_exhausted")

    def test_wait_single_worker_detects_quota_on_error_and_finished_states(self) -> None:
        for label, hc_info in (
            ("hc-error", {"state": "running", "turn": 2, "status": {"state": "error"}}),
            ("hc-finished", {"state": "finished", "exit_code": 1, "turn": 2, "status": {"state": "done"}}),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as td:
                batch_dir = Path(td)
                w = self._worker(runner="codex", pre_turn=1)
                err = StringIO()
                with (
                    patch.object(v1_driver, "hc_get", return_value=hc_info),
                    patch.object(
                        v1_driver,
                        "hc_read",
                        return_value="Account billing@example.com: You exceeded your current quota\n",
                    ),
                    patch.object(v1_driver, "_record_v1_incident") as rec,
                    redirect_stderr(err),
                ):
                    outcome, info = v1_driver.wait_single_worker(
                        w, batch_dir, deadline=time.time() + 10.0, auto_trust=False,
                    )
                self.assertEqual(outcome, "QUOTA_EXHAUSTED")
                self.assertEqual((info or {}).get("failure_domain"), "quota_exhausted")
                self.assertNotIn("billing@example.com", (info or {}).get("quota_error", ""))
                self.assertIn("<REDACTED_EMAIL>", (info or {}).get("quota_error", ""))
                rec.assert_called_once()

    def test_select_v1_failover_runner_skips_blocked_ledger_health(self) -> None:
        from hflow.contracts import RunnerHealth
        from hflow.ledger import Ledger

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "ledger.db"
            ledger = Ledger(db_path=db_path)
            ledger.upsert_runner_health(
                RunnerHealth(
                    "grok",
                    host_id="local",
                    status="blocked",
                    failure_domain="quota_exhausted",
                    retry_after=time.time() + 1800,
                )
            )
            with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(db_path)}, clear=False):
                picked = v1_driver.select_v1_failover_runner(
                    "cursor-mid",
                    available_check=lambda r: r in {"grok", "codex", "cursor-sonnet"},
                )
            self.assertEqual(picked, "codex")

    def test_wait_batch_persists_failover_cap_and_redacts_handoff_prompt(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with patch.dict(os.environ, self._isolated_home_env(root)):
                repo, _branch, _worktree = self._write_quota_batch(root)

                def fake_wait(w, *args, **kwargs):
                    return "QUOTA_EXHAUSTED", {
                        "quota_error": "Account billing@example.com hit usage limit in /Users/dev/secret",
                        "failure_domain": "quota_exhausted",
                    }

                ledger = MagicMock()
                with (
                    patch.object(v1_driver, "wait_single_worker", side_effect=fake_wait),
                    patch.object(v1_driver, "select_v1_failover_runner", side_effect=["grok", "claude"]) as select,
                    patch.object(v1_driver, "launch_hc_worker", return_value={"tid": "t-grok", "hc_name": "hf-grok", "pre_turn": 1}) as launch,
                    patch.object(v1_driver, "close_worker_window_and_terminal"),
                    patch.object(v1_driver, "place_worker_windows"),
                    patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                    patch.object(v1_driver, "print_review_report", side_effect=self._review_rc),
                    patch.object(v1_driver, "_publish_batch_viz"),
                    patch.object(v1_driver, "_v1_existing_ledger", return_value=ledger),
                    patch("hflow.resources.ResourceManager"),
                    redirect_stderr(StringIO()),
                ):
                    rc1 = v1_driver.wait_batch(str(repo), "q1", timeout=30, heartbeat_sec=0, max_failovers=1)
                    # Second invocation on the same batch must honor persisted failover_count == 1!
                    rc2 = v1_driver.wait_batch(str(repo), "q1", timeout=30, heartbeat_sec=0, max_failovers=1)

                self.assertEqual((rc1, rc2), (1, 1))
                self.assertEqual(select.call_count, 1)
                self.assertEqual(launch.call_count, 1)
                prompt_text = launch.call_args_list[0].args[3]
                self.assertNotIn("billing@example.com", prompt_text)
                self.assertNotIn("/Users/dev/secret", prompt_text)
                self.assertIn("<REDACTED_EMAIL>", prompt_text)
                _, state = v1_driver.load_state(str(repo), "q1")
                self.assertEqual(state["workers"][0]["failover_count"], 1)
                self.assertIn("cursor-mid", state["workers"][0]["tried_runners"])
                self.assertIn("cursor", state["workers"][0]["tried_buckets"])

    def test_v1_error_respects_16_line_activity_guard_and_close_checks_kill_rc(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            w = self._worker(runner="codex", pre_turn=1)
            active_screen = "\n".join([
                "You've reached your monthly usage limit",
                "⠙ Thinking through edits...",
                *[f"line {i}" for i in range(12)],
            ])
            with (
                patch.object(v1_driver, "hc_get", return_value={"state": "running", "turn": 2, "status": {"state": "error"}}),
                patch.object(v1_driver, "hc_read", return_value=active_screen),
            ):
                outcome, _ = v1_driver.wait_single_worker(
                    w, batch_dir, deadline=time.time() + 10.0, auto_trust=False,
                )
            self.assertEqual(outcome, "ERROR")

        # close_worker_window_and_terminal returns False if hc kill fails and terminal is still alive,
        # OR if hc get is unparseable/unavailable (cannot confirm absence).
        with (
            patch.object(v1_driver, "herdr_app_ls", return_value=None),
            patch.object(v1_driver, "run_cmd", side_effect=[
                subprocess.CompletedProcess([], 1, "", "kill refused"),
                subprocess.CompletedProcess([], 1, "", "rm refused"),
                subprocess.CompletedProcess([], 0, '{"state": "running"}', ""),
            ]),
        ):
            self.assertFalse(v1_driver.close_worker_window_and_terminal({}, {"tid": "t-stuck"}))

        with (
            patch.object(v1_driver, "herdr_app_ls", return_value=None),
            patch.object(v1_driver, "run_cmd", side_effect=[
                subprocess.CompletedProcess([], 1, "", "kill refused"),
                subprocess.CompletedProcess([], 1, "", "rm refused"),
                subprocess.CompletedProcess([], 1, "", "hc daemon socket unreachable"),
            ]),
        ):
            self.assertFalse(v1_driver.close_worker_window_and_terminal({}, {"tid": "t-unconfirmed"}))

        # Only explicit not-found / finished confirms absence after kill/rm failure.
        with (
            patch.object(v1_driver, "herdr_app_ls", return_value=None),
            patch.object(v1_driver, "run_cmd", side_effect=[
                subprocess.CompletedProcess([], 1, "", "not found"),
                subprocess.CompletedProcess([], 1, "", "not found"),
                subprocess.CompletedProcess([], 1, "", "terminal not found"),
            ]),
        ):
            self.assertTrue(v1_driver.close_worker_window_and_terminal({}, {"tid": "t-gone"}))

    def test_v1_batch_state_lock_fails_closed_on_flock_error(self) -> None:
        import fcntl

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with patch.dict(os.environ, self._isolated_home_env(root)):
                repo, _branch, _worktree = self._write_quota_batch(root)
                with (
                    patch.object(fcntl, "flock", side_effect=OSError("lock unavailable")),
                    patch.object(v1_driver, "wait_single_worker", return_value=("QUOTA_EXHAUSTED", {"quota_error": "quota exhausted"})),
                    patch.object(v1_driver, "select_v1_failover_runner", side_effect=AssertionError("must not fail over without lock")),
                    patch.object(v1_driver, "launch_hc_worker", side_effect=AssertionError("must not launch without lock")),
                    patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                    patch.object(v1_driver, "print_review_report", side_effect=self._review_rc),
                    patch.object(v1_driver, "_publish_batch_viz"),
                    redirect_stderr(StringIO()),
                ):
                    rc = v1_driver.wait_batch(str(repo), "q1", timeout=30, heartbeat_sec=0, max_failovers=1)
                self.assertEqual(rc, 1)

    def test_flock_lock_failure_does_not_write_outer_sentinel_ledger(self) -> None:
        import fcntl

        with tempfile.TemporaryDirectory() as td:
            outer = Path(td) / "sentinel-home"
            outer.mkdir()
            sentinel = outer / "ledger.db"
            Ledger(db_path=sentinel)
            work_root = Path(td) / "isolated-run"
            work_root.mkdir()
            with patch.dict(
                os.environ,
                {"HFLOW_HOME": str(outer), "HFLOW_LEDGER_DB": str(sentinel)},
                clear=False,
            ):
                with patch.dict(os.environ, self._isolated_home_env(work_root)):
                    repo, _branch, _worktree = self._write_quota_batch(work_root)
                    with (
                        patch.object(fcntl, "flock", side_effect=OSError("lock unavailable")),
                        patch.object(v1_driver, "wait_single_worker", return_value=("QUOTA_EXHAUSTED", {"quota_error": "quota exhausted"})),
                        patch.object(v1_driver, "select_v1_failover_runner", side_effect=AssertionError("must not fail over without lock")),
                        patch.object(v1_driver, "launch_hc_worker", side_effect=AssertionError("must not launch without lock")),
                        patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                        patch.object(v1_driver, "print_review_report", side_effect=self._review_rc),
                        patch.object(v1_driver, "_publish_batch_viz"),
                        redirect_stderr(StringIO()),
                    ):
                        rc = v1_driver.wait_batch(str(repo), "q1", timeout=30, heartbeat_sec=0, max_failovers=1)
                    self.assertEqual(rc, 1)
            self.assertEqual(self._telemetry_rows(sentinel), [])

    def test_mocked_wait_skips_ledger_unless_env_pins_it(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pinned = Path(td) / "pinned-home"
            with patch.dict(os.environ, {}, clear=False):
                os.environ.pop("HFLOW_HOME", None)
                os.environ.pop("HFLOW_LEDGER_DB", None)
                with patch.object(v1_driver, "wait_single_worker", return_value=("READY", {})):
                    self.assertIsNone(v1_driver._v1_existing_ledger())
            with (
                patch.dict(os.environ, {"HFLOW_HOME": str(pinned), "HFLOW_LEDGER_DB": ""}, clear=False),
                patch.object(v1_driver, "wait_single_worker", return_value=("READY", {})),
            ):
                ledger = v1_driver._v1_existing_ledger()
            self.assertIsNotNone(ledger)
            self.assertEqual(Path(ledger.db_path).resolve(), (pinned / "ledger.db").resolve())

    def test_cmd_status_prints_resolved_cursor_tier_models(self) -> None:
        buf = StringIO()
        models = {
            "cursor-high": "claude-opus-5-5-high",
            "cursor-mid": "grok-4.7@500k",
            "cursor-sonnet": "claude-sonnet-5-5-high",
            "cursor-low": "grok-4.7-medium",
            "cursor-glm": "glm-5.2-high",
        }
        failed = subprocess.CompletedProcess([], 1, "", "")
        with (
            patch.dict(os.environ, {"HC_TERMINAL_ID": ""}, clear=False),
            patch.object(v1_driver, "effective_cursor_tier_models", return_value=models),
            patch.object(v1_driver, "herdr_app_ls", return_value=None),
            patch.object(v1_driver, "run_cmd", return_value=failed),
            patch.object(v1_driver.shutil, "which", return_value=None),
            redirect_stdout(buf),
        ):
            rc = v1_driver.cmd_status(type("Args", (), {"batch": None})())
        self.assertEqual(rc, 0)
        text = buf.getvalue()
        self.assertIn("cursor-mid", text)
        self.assertIn("grok-4.7@500k", text)
        self.assertIn("cursor-low", text)
        self.assertIn("grok-4.7-medium)", text)
        self.assertNotIn("grok-4.7-medium-fast", text)
        self.assertNotIn("grok-4.7-xhigh / @500k", text)
        self.assertEqual(v1_driver.CURSOR_TIER_MODELS["cursor-low"], "grok-4.7-medium-fast")

    def test_v1_expired_blocked_backoff_becomes_eligible_again(self) -> None:
        from hflow.contracts import RunnerHealth
        from hflow.ledger import Ledger

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "ledger.db"
            ledger = Ledger(db_path=db_path)
            ledger.upsert_runner_health(
                RunnerHealth(
                    "grok",
                    host_id="local",
                    status="blocked",
                    failure_domain="quota_exhausted",
                    retry_after=time.time() - 60,  # backoff already expired
                )
            )
            with patch.dict(os.environ, {"HFLOW_LEDGER_DB": str(db_path)}, clear=False):
                picked = v1_driver.select_v1_failover_runner(
                    "cursor-mid",
                    available_check=lambda r: r in {"grok", "codex"},
                )
            self.assertEqual(picked, "grok")

    def test_v1_overlapping_wait_batch_calls_enforce_single_failover_cap(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with patch.dict(os.environ, self._isolated_home_env(root)):
                repo, _branch, _worktree = self._write_quota_batch(root)
                barrier = threading.Barrier(2)
                launches: list[str] = []

                def fake_wait(w, *args, **kwargs):
                    if w["runner"] == "cursor-mid":
                        barrier.wait(timeout=5)
                        return "QUOTA_EXHAUSTED", {"quota_error": "You've hit your usage limit", "failure_domain": "quota_exhausted"}
                    return "READY", {"turn": 1}

                def fake_launch(job, *_args, **_kwargs):
                    launches.append(job["runner"])
                    return {"tid": f"t-{job['runner']}-{len(launches)}", "hc_name": "hf-rep", "pre_turn": 1}

                ledger = MagicMock()
                with (
                    patch.object(v1_driver, "wait_single_worker", side_effect=fake_wait),
                    patch.object(v1_driver, "select_v1_failover_runner", return_value="grok"),
                    patch.object(v1_driver, "launch_hc_worker", side_effect=fake_launch),
                    patch.object(v1_driver, "close_worker_window_and_terminal", return_value=True),
                    patch.object(v1_driver, "place_worker_windows"),
                    patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                    patch.object(v1_driver, "print_review_report", side_effect=self._review_rc),
                    patch.object(v1_driver, "_publish_batch_viz"),
                    patch.object(v1_driver, "_v1_existing_ledger", return_value=ledger),
                    patch("hflow.resources.ResourceManager"),
                    redirect_stderr(StringIO()),
                ):
                    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
                        f1 = ex.submit(v1_driver.wait_batch, str(repo), "q1", 30, heartbeat_sec=0, max_failovers=1)
                        f2 = ex.submit(v1_driver.wait_batch, str(repo), "q1", 30, heartbeat_sec=0, max_failovers=1)
                        rc1, rc2 = f1.result(), f2.result()

                self.assertEqual((rc1, rc2), (0, 0))
                self.assertEqual(launches, ["grok"])
                _, state = v1_driver.load_state(str(repo), "q1")
                self.assertEqual(state["workers"][0]["failover_count"], 1)

    def _isolated_home_env(self, root: Path | str, *, hflow_home: Path | str | None = None) -> dict[str, str]:
        """Pin HOME and HFLOW_HOME under the temp root and clear any outer ledger path."""
        root_text = str(root)
        home = str(hflow_home) if hflow_home is not None else str(Path(root_text) / ".herdr" / "hflow")
        return {"HOME": root_text, "HFLOW_HOME": home, "HFLOW_LEDGER_DB": ""}

    def _telemetry_rows(self, db_path: Path) -> list[tuple]:
        if not db_path.is_file():
            return []
        with closing(sqlite3.connect(db_path)) as db:
            return db.execute(
                "SELECT runner_id, failure_domain, scope_id FROM runner_telemetry ORDER BY id",
            ).fetchall()

    def _write_quota_batch(self, root: Path, *, runner: str = "cursor-mid") -> tuple[Path, str, str]:
        repo = root / "repo"
        repo.mkdir()
        prompt = root / "prompt.md"
        prompt.write_text("ORIGINAL TASK BODY\n", encoding="utf-8")
        branch = "hflow/batch/feat"
        worktree = str(repo / "wt-feat")
        worker = {
            "name": "feat",
            "runner": runner,
            "tid": "t-old",
            "hc_name": "hf-feat",
            "prompt_file": str(prompt),
            "owned_paths": ["src/hflow/v1_driver.py"],
            "branch": branch,
            "worktree": worktree,
            "round": 1,
            "pre_turn": 0,
            "pane_id": "pane-old",
            "tab_id": "tab-old",
        }
        state = {
            "batch_id": "q1",
            "repo_root": str(repo),
            "base_sha": "abc123",
            "isolation": "worktree",
            "auto_trust": False,
            "verify_cmd": None,
            "view": "split",
            "closed": False,
            "no_viz": True,
            "workers": [worker],
        }
        v1_driver.save_state(str(repo), "q1", state)
        return repo, branch, worktree

    def _review_rc(self, *args, **kwargs) -> int:
        outcomes = kwargs.get("outcomes") or {}
        if outcomes and all(value in ("READY", "OK") for value in outcomes.values()):
            return 0
        return 1

    def test_wait_batch_records_omp_slot_telemetry_for_completion_and_failover(self) -> None:
        runner = "omp-custom"
        model = "gateway-a/gpt-fixture"
        for outcome in ("READY", "ERROR", "QUOTA_EXHAUSTED"):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as td, patch.dict(
                os.environ, self._isolated_home_env(td, hflow_home=td),
            ):
                root = Path(td)
                (root / "config.json").write_text(json.dumps({
                    "executors": {"omp": {"bin": "/opt/bin/omp"}},
                    "model_stack": {"slots": {runner: {
                        "cli": "omp", "policy": "track_latest", "fallback_model": model,
                    }}},
                }), encoding="utf-8")
                repo, _, _ = self._write_quota_batch(root, runner=runner)
                self.assertEqual(v1_driver.runner_bin(runner), "/opt/bin/omp")
                failover = outcome == "QUOTA_EXHAUSTED"
                outcomes = [(outcome, {"turn": 1})]
                if failover:
                    outcomes = [
                        (outcome, {"quota_error": "Usage limit reached"}),
                        ("READY", {"turn": 1}),
                    ]

                ledger = Ledger(db_path=root / "ledger.db", runs_root=root / "runs")
                with (
                    patch.object(v1_driver, "wait_single_worker", side_effect=outcomes),
                    patch.object(v1_driver, "select_v1_failover_runner", return_value="codex") as select,
                    patch.object(v1_driver, "launch_hc_worker", return_value={
                        "tid": "t-codex", "hc_name": "hf-codex", "pre_turn": 0,
                    }),
                    patch.object(v1_driver, "close_worker_window_and_terminal", return_value=True),
                    patch.object(v1_driver, "place_worker_windows"),
                    patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                    patch.object(v1_driver, "print_review_report", side_effect=self._review_rc),
                    patch.object(v1_driver, "_v1_existing_ledger", return_value=ledger),
                    patch.object(v1_driver, "_record_quota_runtime_failure"),
                    patch.object(ledger, "record_runner_telemetry", wraps=ledger.record_runner_telemetry) as record,
                    redirect_stderr(StringIO()),
                ):
                    rc = v1_driver.wait_batch(str(repo), "q1", timeout=30, heartbeat_sec=0)

                self.assertEqual(rc, int(outcome == "ERROR"))
                self.assertEqual(select.call_count, int(failover))
                self.assertEqual(record.call_args_list[0].kwargs["cli"], "omp")
                with closing(sqlite3.connect(ledger.db_path)) as db:
                    rows = db.execute(
                        """SELECT runner_id, cli, model_id, policy, dialect, scope_id, ok, failure_domain
                           FROM runner_telemetry ORDER BY id""",
                    ).fetchall()
                self.assertEqual([row[0] for row in rows], [runner, "codex"] if failover else [runner])
                self.assertEqual(rows[0], (
                    runner, "omp", model, "track_latest", "omp", "q1",
                    int(outcome == "READY"), "" if outcome == "READY" else outcome.lower(),
                ))

    def test_wait_batch_replaces_quota_exhausted_worker(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            env = patch.dict(os.environ, self._isolated_home_env(root), clear=False)
            env.start()
            self.addCleanup(env.stop)
            repo, branch, worktree = self._write_quota_batch(root)
            seen: list[str] = []
            closed: list[tuple] = []
            placed: list[tuple] = []

            def fake_wait(w, *args, **kwargs):
                seen.append(w["runner"])
                if w["runner"] == "claude":
                    return "READY", {"turn": 1}
                return "QUOTA_EXHAUSTED", {
                    "quota_error": "You've reached your monthly usage limit",
                    "failure_domain": "quota_exhausted",
                }

            def fake_launch(job, batch_id, batch_dir, prompt_text, ready_file, isolation, auto_trust=True, **kwargs):
                return {"tid": f"t-{job['runner']}", "hc_name": f"hf-{job['runner']}", "pre_turn": 4}

            def fake_close(state, w, ls_data=None):
                closed.append((w["tid"], w.get("pane_id"), w["runner"], w["worktree"], w["branch"]))

            def fake_place(state, workers, is_retry=False):
                worker = workers[0]
                placed.append((is_retry, worker["runner"], worker["tid"], worker.get("pane_id"), worker["worktree"]))

            ledger = MagicMock()
            err = StringIO()
            with (
                patch.object(v1_driver, "wait_single_worker", side_effect=fake_wait),
                patch.object(v1_driver, "select_v1_failover_runner", side_effect=["grok", "claude"]),
                patch.object(v1_driver, "launch_hc_worker", side_effect=fake_launch) as launch,
                patch.object(v1_driver, "close_worker_window_and_terminal", side_effect=fake_close),
                patch.object(v1_driver, "place_worker_windows", side_effect=fake_place),
                patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                patch.object(v1_driver, "print_review_report", side_effect=self._review_rc),
                patch.object(v1_driver, "_publish_batch_viz"),
                patch.object(v1_driver, "_v1_existing_ledger", return_value=ledger),
                patch("hflow.resources.ResourceManager") as rm_cls,
                redirect_stderr(err),
            ):
                rc = v1_driver.wait_batch(str(repo), "q1", timeout=30, heartbeat_sec=0)

            self.assertEqual(rc, 0)
            self.assertEqual(seen, ["cursor-mid", "grok", "claude"])
            self.assertEqual(launch.call_count, 2)
            first_prompt = launch.call_args_list[0].args[3]
            second_prompt = launch.call_args_list[1].args[3]
            self.assertIn("[Quota Failover Handoff] Previous runner 'cursor-mid' exhausted quota", first_prompt)
            self.assertIn("ORIGINAL TASK BODY", first_prompt)
            self.assertIn("[Quota Failover Handoff] Previous runner 'grok' exhausted quota", second_prompt)
            self.assertEqual(launch.call_args_list[0].args[0]["worktree"], worktree)
            self.assertEqual(launch.call_args_list[0].args[0]["branch"], branch)
            self.assertEqual(launch.call_args_list[1].args[0]["worktree"], worktree)
            self.assertEqual(closed[0][0], "t-old")
            self.assertEqual(closed[0][1], "pane-old")
            self.assertTrue(all(item[0] is True for item in placed))
            self.assertEqual([item[1] for item in placed], ["grok", "claude"])
            text = err.getvalue()
            self.assertIn("额度耗尽自动补位: worker 'feat' (cursor-mid) -> (grok)", text)
            self.assertIn("额度耗尽自动补位: worker 'feat' (grok) -> (claude)", text)
            _, state = v1_driver.load_state(str(repo), "q1")
            worker = state["workers"][0]
            self.assertEqual(worker["runner"], "claude")
            self.assertEqual(worker["round"], 3)
            self.assertEqual(worker["branch"], branch)
            self.assertEqual(worker["worktree"], worktree)
            self.assertEqual(worker["tid"], "t-claude")
            handoff = v1_driver.state_root_for_repo(str(repo)) / "q1" / "prompt-feat-failover-r2.md"
            self.assertIn("ORIGINAL TASK BODY", handoff.read_text(encoding="utf-8"))
            failed = [call.args[0] for call in rm_cls.return_value.record_runtime_failure.call_args_list]
            self.assertEqual(failed, ["cursor-mid", "grok"])
            telem_ids = [call.kwargs["runner_id"] for call in ledger.record_runner_telemetry.call_args_list]
            self.assertIn("cursor-mid", telem_ids)
            self.assertIn("claude", telem_ids)

    def test_wait_batch_stops_at_max_failovers_and_opt_out(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with patch.dict(os.environ, self._isolated_home_env(root)):
                repo, branch, worktree = self._write_quota_batch(root)
                seen: list[str] = []

                def fake_wait(w, *args, **kwargs):
                    seen.append(w["runner"])
                    return "QUOTA_EXHAUSTED", {
                        "quota_error": "You've reached your monthly usage limit",
                        "failure_domain": "quota_exhausted",
                    }

                ledger = MagicMock()
                err = StringIO()
                with (
                    patch.object(v1_driver, "wait_single_worker", side_effect=fake_wait),
                    patch.object(v1_driver, "select_v1_failover_runner", side_effect=["grok", "claude"]) as select,
                    patch.object(v1_driver, "launch_hc_worker", return_value={"tid": "t-grok", "hc_name": "hf-grok", "pre_turn": 1}) as launch,
                    patch.object(v1_driver, "close_worker_window_and_terminal"),
                    patch.object(v1_driver, "place_worker_windows"),
                    patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                    patch.object(v1_driver, "print_review_report", side_effect=self._review_rc),
                    patch.object(v1_driver, "_publish_batch_viz"),
                    patch.object(v1_driver, "_v1_existing_ledger", return_value=ledger),
                    patch("hflow.resources.ResourceManager"),
                    redirect_stderr(err),
                ):
                    rc = v1_driver.wait_batch(str(repo), "q1", timeout=30, heartbeat_sec=0, max_failovers=1)

                self.assertEqual(rc, 1)
                self.assertEqual(seen, ["cursor-mid", "grok"])
                self.assertEqual(select.call_count, 1)
                self.assertEqual(launch.call_count, 1)
                self.assertIn("额度耗尽自动补位: worker 'feat' (cursor-mid) -> (grok)", err.getvalue())
                _, state = v1_driver.load_state(str(repo), "q1")
                self.assertEqual(state["workers"][0]["runner"], "grok")
                self.assertEqual(state["workers"][0]["worktree"], worktree)
                self.assertEqual(state["workers"][0]["branch"], branch)
                self.assertEqual(state["workers"][0]["round"], 2)

                seen.clear()
                err = StringIO()
                with (
                    patch.object(v1_driver, "wait_single_worker", side_effect=fake_wait),
                    patch.object(v1_driver, "select_v1_failover_runner", side_effect=AssertionError("opt-out")) as select,
                    patch.object(v1_driver, "launch_hc_worker", side_effect=AssertionError("opt-out")) as launch,
                    patch.object(v1_driver, "scoped_dirty_count", return_value=0),
                    patch.object(v1_driver, "print_review_report", side_effect=self._review_rc),
                    patch.object(v1_driver, "_publish_batch_viz"),
                    patch.object(v1_driver, "_v1_existing_ledger", return_value=ledger),
                    patch("hflow.resources.ResourceManager") as rm_cls,
                    redirect_stderr(err),
                ):
                    rc = v1_driver.wait_batch(
                        str(repo), "q1", timeout=30, heartbeat_sec=0, auto_failover=False,
                    )
                self.assertEqual(rc, 1)
                self.assertEqual(seen, ["grok"])
                select.assert_not_called()
                launch.assert_not_called()
                rm_cls.assert_not_called()
                self.assertNotIn("额度耗尽自动补位", err.getvalue())

    def test_no_auto_failover_flag_reaches_wait_batch(self) -> None:
        parser = v1_driver.build_parser()
        commands = (
            ("spawn", ["-j", "feat", "mock", "prompt.md"]),
            ("wait", []),
            ("retry", ["-j", "feat", "same"]),
            ("fix", ["-j", "feat", "feedback.md"]),
        )
        for cmd, extra in commands:
            with self.subTest(cmd=cmd):
                self.assertFalse(parser.parse_args([cmd, *extra]).no_auto_failover)
                self.assertTrue(parser.parse_args([cmd, *extra, "--no-auto-failover"]).no_auto_failover)

        flagged = parser.parse_args(["wait", "--no-auto-failover"])
        plain = parser.parse_args(["wait"])
        with (
            patch.object(v1_driver, "git_root", return_value="/repo"),
            patch.object(v1_driver, "load_state", return_value=("b1", {"workers": []})),
            patch.object(v1_driver, "wait_batch", return_value=0) as waited,
        ):
            v1_driver.cmd_wait(flagged)
            self.assertFalse(waited.call_args.kwargs["auto_failover"])
            v1_driver.cmd_wait(plain)
            self.assertTrue(waited.call_args.kwargs["auto_failover"])

    def test_default_wait_timeout_and_agy_tui_detection(self) -> None:
        self.assertEqual(v1_driver.DEFAULT_WAIT_TIMEOUT_SEC, 1200)
        parser = v1_driver.build_parser()
        for cmd, extra in (
            ("spawn", ["-j", "feat", "agy", "prompt.md"]),
            ("wait", []),
            ("retry", ["-j", "feat", "same"]),
            ("fix", ["-j", "feat", "feedback.md"]),
        ):
            with self.subTest(cmd=cmd):
                self.assertEqual(parser.parse_args([cmd, *extra]).timeout, 1200)

        working_screen = (
            "● Explored 6 files (resources.py, model_stack.py)\n"
            "⣟  Integrating the codebase... 2m 50s\n"
            "────────────────────────────────────\n"
            "> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\n"
            "────────────────────────────────────\n"
            "esc to cancel          auto · Gemini 4 Neon · xhigh\n"
        )
        self.assertEqual(v1_driver.infer_screen_activity("agy", working_screen)[0], "working")
        self.assertIsNone(v1_driver.detect_trust_prompt(working_screen))
        self.assertIsNone(v1_driver.detect_fatal_startup_error(working_screen))

        subagent_screen = (
            "● Spawned 2 subagents\n"
            "> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\n"
            "· 2 subagent(s)        auto · Gemini 4 Neon · xhigh\n"
        )
        self.assertEqual(v1_driver.infer_screen_activity("agy", subagent_screen)[0], "working")

        idle_screen = (
            "Done implementing changes.\n"
            "────────────────────────────────────\n"
            "> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\n"
            "────────────────────────────────────\n"
            "? for shortcuts        auto · Gemini 4 Neon · xhigh\n"
        )
        self.assertEqual(v1_driver.infer_screen_activity("agy", idle_screen), ("idle_prompt", "agy-prompt"))
        self.assertIsNone(v1_driver.detect_trust_prompt(idle_screen + "\nDo you trust this folder?\n"))

        fatal_screen = (
            'error: print timeout after 2m0s with the turn still in progress\n'
            'AGY_ERROR: {"short_error":"session startup failed"}\n'
            "> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)\n"
        )
        self.assertIsNotNone(v1_driver.detect_fatal_startup_error(fatal_screen))
        self.assertEqual(v1_driver.infer_screen_activity("agy", fatal_screen)[0], "error_prompt")

    def test_native_multi_agent_directive_by_runner_mode_and_opt_out(self) -> None:
        expected_tokens = {
            "codex": "spawn_agent",
            "claude:opus": "Claude Code",
            "agy:gemini-4-neon-xhigh": "invoke_subagent",
            "agy-opus": "invoke_subagent",
            "cursor-mid": "Cursor Agent",
            "grok": "Grok CLI",
            "omp": "Subagent",
        }
        for runner, token in expected_tokens.items():
            with self.subTest(runner=runner):
                d_shared = v1_driver.build_native_multi_agent_directive(
                    runner, isolation="shared", readonly=False, complexity="medium", owned_paths=["src/a.py"],
                )
                self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, d_shared)
                self.assertIn(token, d_shared)
                self.assertIn("src/a.py", d_shared)
                self.assertIn("严禁执行 git add", d_shared)
                self.assertIn("严禁递归调用外层 hflow", d_shared)

                d_wt = v1_driver.build_native_multi_agent_directive(
                    runner, isolation="worktree", readonly=False, complexity="complex",
                )
                self.assertIn("git add / git commit", d_wt)
                self.assertNotIn("严禁执行 git add", d_wt)

                d_ro = v1_driver.build_native_multi_agent_directive(
                    runner, readonly=True, complexity="medium", role="auditor",
                )
                self.assertIn("严格只读", d_ro)
                self.assertIn(token, d_ro)

        # Mock runner and simple complexity suppress multi-agent fan-out overhead
        self.assertEqual(v1_driver.build_native_multi_agent_directive("mock", complexity="complex"), "")
        self.assertEqual(v1_driver.build_native_multi_agent_directive("agy", complexity="simple"), "")
        with patch.dict("os.environ", {"HFLOW_INTERNAL_MULTI_AGENT": "0"}):
            self.assertEqual(v1_driver.build_native_multi_agent_directive("codex", complexity="complex"), "")

        # QA fixers never receive multi-agent fan-out directives in either profile
        for role in ("qa_fix", "qa-fix", " QA_FIX "):
            for profile in ("balanced", "turbo"):
                for complexity in ("simple", "medium", "complex"):
                    for readonly in (False, True):
                        with self.subTest(role=role, profile=profile, complexity=complexity, readonly=readonly):
                            self.assertEqual(
                                v1_driver.build_native_multi_agent_directive(
                                    "agy",
                                    isolation="worktree",
                                    readonly=readonly,
                                    complexity=complexity,
                                    role=role,
                                    profile=profile,
                                ),
                                "",
                            )

    def test_turbo_native_multi_agent_directive_scales_with_readonly_and_complexity(self) -> None:
        directive = v1_driver.build_native_multi_agent_directive
        readonly = directive("codex", readonly=True, complexity="complex", role="auditor", profile="turbo")
        self.assertIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, readonly)
        self.assertIn("TURBO 只读核查模式", readonly)
        self.assertIn("0–2", readonly)
        self.assertIn("禁止修改仓库文件", readonly)
        self.assertNotIn("2–4", readonly)

        simple = directive("codex", complexity="simple", profile="turbo")
        self.assertIn("TURBO 轻量任务", simple)
        self.assertIn("0–2", simple)
        self.assertNotIn("2–4", simple)
        self.assertNotIn("克制", simple)

        medium = directive("codex", complexity="medium", profile="turbo")
        self.assertIn("TURBO 中等任务", medium)
        self.assertIn("2–4", medium)

        complex_task = directive("codex", complexity="complex", profile="turbo")
        self.assertIn("TURBO 复杂任务", complex_task)
        self.assertIn("3–4", complex_task)
        self.assertIn("4–8", complex_task)

        # balanced keeps the historical restraint wording and simple-task skip
        self.assertIn("克制原则", directive("codex", complexity="complex", profile="balanced"))
        self.assertEqual(directive("codex", complexity="simple", profile="balanced"), "")

    def test_screen_quota_window_strips_baseline_and_prompt_echo(self) -> None:
        prompt = (
            "Task: 修复 CLI 输出识别 usage balance exhausted 与 You've hit your usage limit 的误判\n"
            "[Quota Failover Handoff] Previous runner 'cursor-mid' exhausted quota: You've hit your usage limit.\n"
        )
        blob = v1_driver.dispatch_prompt_echo_blob(prompt)
        screen = (
            "Welcome banner\n"
            "Task: 修复 CLI 输出识别 usage balance exhausted 与 You've hit your usage limit 的误判\n"
            "[Quota Failover Handoff] Previous runner 'cursor-mid' exhausted quota: You've hit your usage limit.\n"
            "Error: You've hit your usage limit\n"
        )
        window = v1_driver.screen_quota_window(
            screen, baseline_lines=["Welcome banner"], prompt_blob=blob,
        )
        self.assertNotIn("Welcome banner", window)
        self.assertNotIn("修复 CLI 输出识别 usage balance exhausted", window)
        self.assertNotIn("Quota Failover Handoff", window)
        self.assertIn("Error: You've hit your usage limit", window)
        echo_only = "\n".join(screen.splitlines()[:-1])
        self.assertIsNone(v1_driver.detect_quota_exhausted_screen(
            v1_driver.screen_quota_window(echo_only, baseline_lines=["Welcome banner"], prompt_blob=blob)
        ))
        # A real CLI error prefix is never treated as prompt echo, even when the prompt quotes it.
        prompt_with_error = prompt + "Error: You've hit your usage limit\n"
        quoted_blob = v1_driver.dispatch_prompt_echo_blob(prompt_with_error)
        self.assertIn(
            "Error: You've hit your usage limit",
            v1_driver.screen_quota_window("Error: You've hit your usage limit\n", prompt_blob=quoted_blob),
        )

    def test_executor_prompt_respects_complexity_and_avoids_duplicate_injection(self) -> None:
        from hflow.contracts import ExecutionSpec
        from hflow.executor import HerdrFleetWorkerExecutor
        from hflow.formations import WorkerTask
        from hflow.ledger import Ledger
        from hflow.resources import ResourceManager

        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ, {"HFLOW_PROFILE": "balanced"}, clear=False,
        ):
            ledger = Ledger(db_path=Path(td) / "ledger.db")
            rm = ResourceManager(ledger)
            spec_med = ExecutionSpec(
                task_id="t1", project="demo", repo_path=td, title="Multi",
                description="Refactor modules", complexity="medium",
            )
            ex_med = HerdrFleetWorkerExecutor(spec_med, ledger=ledger, resources=rm)
            task = WorkerTask("feat", "agy", td, paths=["src/a.py"], role="shard")
            p_med = ex_med._prompt(task)
            self.assertEqual(p_med.count(v1_driver.NATIVE_MULTI_AGENT_HEADER), 1)
            self.assertIn("invoke_subagent", p_med)

            spec_simple = ExecutionSpec(
                task_id="t2", project="demo", repo_path=td, title="Tiny",
                description="Fix typo", complexity="simple",
            )
            ex_simple = HerdrFleetWorkerExecutor(spec_simple, ledger=ledger, resources=rm)
            p_simple = ex_simple._prompt(task)
            self.assertNotIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, p_simple)

            # Verify _spawn_herdr passes inject_multi_agent=False so simple/medium prompts aren't duplicated
            captured: list[dict] = []

            def fake_launch(job_info, batch_id, batch_dir, prompt_text, ready_file, isolation, **kwargs):
                captured.append({"prompt_text": prompt_text, "kwargs": kwargs})
                return {"tid": "t1", "hc_name": "hf-x", "pre_turn": 0}

            with (
                patch.object(v1_driver, "launch_hc_worker", side_effect=fake_launch),
                patch.object(v1_driver, "place_worker_windows"),
                patch.dict("os.environ", {"HC_TERMINAL_ID": "caller-1"}),
            ):
                ex_med.spawn_worker(task)
                ex_simple.spawn_worker(task)
            self.assertFalse(captured[0]["kwargs"].get("inject_multi_agent", True))
            self.assertEqual(captured[0]["prompt_text"].count(v1_driver.NATIVE_MULTI_AGENT_HEADER), 1)
            self.assertEqual(captured[0]["prompt_text"].count(v1_driver.WORKER_INBOX_SUPPRESSION_HEADER), 1)
            self.assertFalse(captured[1]["kwargs"].get("inject_multi_agent", True))
            self.assertNotIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, captured[1]["prompt_text"])
            self.assertEqual(captured[1]["prompt_text"].count(v1_driver.WORKER_INBOX_SUPPRESSION_HEADER), 1)

            with patch.dict("os.environ", {"HFLOW_INTERNAL_MULTI_AGENT": "0"}):
                p_no_multi = ex_med._prompt(task)
            self.assertNotIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, p_no_multi)
            self.assertEqual(p_no_multi.count(v1_driver.WORKER_INBOX_SUPPRESSION_HEADER), 1)

            auditor_directive = v1_driver.build_worker_inbox_suppression_directive(runner="codex", role="auditor")
            self.assertIn("verdict", auditor_directive)
            self.assertEqual(v1_driver.build_worker_inbox_suppression_directive(runner="mock", role="worker"), "")

    def test_v1_launch_hc_worker_injects_inbox_suppression_once(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            ready = batch_dir / "ready"
            prompt_file = batch_dir / "prompt.md"
            prompt_file.write_text("Implement task", encoding="utf-8")
            job_info = {
                "name": "feat",
                "runner": "codex",
                "worktree": td,
                "owned_paths": ["src/a.py"],
                "prompt_file": str(prompt_file),
            }
            captured_prompts: list[str] = []
            captured_cmds: list[list[str]] = []

            def fake_cmd(runner, prompt, *_args, **_kwargs):
                captured_prompts.append(prompt)
                return ["codex"]

            def fake_run(argv, **kwargs):
                captured_cmds.append(list(argv))
                return subprocess.CompletedProcess(argv, 0, stdout='{"address":"t9"}', stderr="")

            with patch.object(v1_driver, "_interactive_runner_command", side_effect=fake_cmd), \
                    patch.object(v1_driver, "run_cmd", side_effect=fake_run), \
                    patch.object(v1_driver, "hc_get", return_value={"turn": 0}), \
                    patch.object(v1_driver, "settle_startup_trust_and_prompt"):
                v1_driver.launch_hc_worker(
                    job_info, "batch-123456", batch_dir, "Implement task", ready, "worktree",
                    inject_multi_agent=False,
                )
                already = f"Implement task\n\n{v1_driver.build_worker_inbox_suppression_directive(runner='codex')}"
                v1_driver.launch_hc_worker(
                    job_info, "batch-123456", batch_dir, already, ready, "worktree",
                    inject_multi_agent=False,
                )
                mock_job = {**job_info, "runner": "mock"}
                v1_driver.launch_hc_worker(
                    mock_job, "batch-123456", batch_dir, "Mock task", ready, "worktree",
                    inject_multi_agent=False,
                )
            self.assertEqual(len(captured_prompts), 2)
            self.assertEqual(captured_prompts[0].count(v1_driver.WORKER_INBOX_SUPPRESSION_HEADER), 1)
            self.assertEqual(captured_prompts[1].count(v1_driver.WORKER_INBOX_SUPPRESSION_HEADER), 1)
            self.assertNotIn(v1_driver.WORKER_INBOX_SUPPRESSION_HEADER, " ".join(captured_cmds[2]))

    def test_qa_fix_launch_and_send_fix_omit_multi_agent_and_feature_preamble(self) -> None:
        from hflow.contracts import ExecutionSpec
        from hflow.executor import HerdrFleetWorkerExecutor
        from hflow.formations import WorkerTask
        from hflow.ledger import Ledger
        from hflow.resources import ResourceManager

        with tempfile.TemporaryDirectory() as td:
            batch_dir = Path(td)
            ready = batch_dir / "ready"
            prompt_file = batch_dir / "prompt.md"
            prompt_file.write_text("Fix QA defect", encoding="utf-8")
            captured_prompts: list[str] = []

            def fake_cmd(runner, prompt, *_args, **_kwargs):
                captured_prompts.append(prompt)
                return ["agy"]

            def fake_run(argv, **kwargs):
                return subprocess.CompletedProcess(argv, 0, stdout='{"address":"t-qa"}', stderr="")

            qa_job = {
                "name": "int-fix-1",
                "runner": "agy",
                "role": "qa_fix",
                "worktree": td,
                "owned_paths": ["src/a.py"],
                "prompt_file": str(prompt_file),
            }
            with patch.object(v1_driver, "_interactive_runner_command", side_effect=fake_cmd), \
                    patch.object(v1_driver, "run_cmd", side_effect=fake_run), \
                    patch.object(v1_driver, "hc_get", return_value={"turn": 0}), \
                    patch.object(v1_driver, "settle_startup_trust_and_prompt"):
                v1_driver.launch_hc_worker(
                    qa_job, "batch-123456", batch_dir, "Fix QA defect", ready, "worktree",
                    inject_multi_agent=True, profile="turbo",
                )
            self.assertEqual(len(captured_prompts), 1)
            self.assertTrue(captured_prompts[0].startswith(v1_driver.QA_FIX_PREAMBLE))
            self.assertNotIn(v1_driver.DYNAMIC_FEATURE_PREAMBLE, captured_prompts[0])
            self.assertNotIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, captured_prompts[0])
            self.assertIn(v1_driver.WORKER_INBOX_SUPPRESSION_HEADER, captured_prompts[0])

            ledger = Ledger(db_path=Path(td) / "ledger.db")
            rm = ResourceManager(ledger)
            spec = ExecutionSpec(
                task_id="t-qa", project="demo", repo_path=td, title="QA",
                description="Fix bug", complexity="complex", profile="turbo",
            )
            ex = HerdrFleetWorkerExecutor(spec, ledger=ledger, resources=rm)
            qa_task = WorkerTask("int-fix-1", "agy", td, paths=["src/a.py"], role="qa_fix")
            qa_prompt = ex._prompt(qa_task)
            self.assertNotIn(v1_driver.NATIVE_MULTI_AGENT_HEADER, qa_prompt)
            self.assertIn(v1_driver.WORKER_INBOX_SUPPRESSION_HEADER, qa_prompt)

            # In-place send_fix appends a direct-fix + targeted-test reminder.
            sent_texts: list[str] = []
            handle = {
                "tid": "tid-live",
                "name": "int-fix-1",
                "batch_dir": batch_dir,
                "round": 1,
                "task": qa_task,
                "remote": False,
            }
            with patch.object(ex, "send_message", side_effect=lambda _h, text: sent_texts.append(text) or True):
                ex.send_fix(handle, 2, ["defect-1"], "Fix regression")
            self.assertEqual(len(sent_texts), 1)
            self.assertIn("without spawning nested subagents", sent_texts[0])
            self.assertIn("minimal targeted tests", sent_texts[0])
            self.assertIn("Finish with: touch", sent_texts[0])

    def test_run_cmd_binds_devnull_when_input_is_none_and_pipes_when_provided(self) -> None:
        import sys

        eof_res = v1_driver.run_cmd(
            [sys.executable, "-c", "import sys; print('EOF' if sys.stdin.read() == '' else 'DATA')"],
        )
        self.assertEqual(eof_res.returncode, 0, eof_res.stderr)
        self.assertEqual(eof_res.stdout.strip(), "EOF")

        data_res = v1_driver.run_cmd(
            [sys.executable, "-c", "import sys; print(sys.stdin.read().strip())"],
            input_data="payload",
        )
        self.assertEqual(data_res.returncode, 0, data_res.stderr)
        self.assertEqual(data_res.stdout.strip(), "payload")


class ManifestDriverWiringTests(IsolatedV1TestCase):
    def test_cli_flag_probes_are_derived_from_executor_manifest(self) -> None:
        from hflow import executor_manifest

        self.assertIsInstance(v1_driver.CLI_FLAG_PROBES, dict)
        for cli, spec in executor_manifest.BUILTIN_EXECUTOR_MANIFESTS.items():
            expected = tuple(spec["capability_probes"]["required_flags"])
            self.assertEqual(v1_driver.CLI_FLAG_PROBES[cli], expected)

    def test_pins_reach_interactive_commands_for_default_slots(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}, clear=False):
            Path(td, "config.json").write_text(json.dumps({
                "model_stack": {"pins": {"codex": "gpt-pin-model", "cursor-mid": "grok-4.7-pin"}},
            }), encoding="utf-8")
            codex = v1_driver._interactive_runner_command("codex", "go", Path(td), td)
            self.assertEqual(codex[codex.index("--model") + 1], "gpt-pin-model")
            with patch.object(v1_driver, "cursor_agent_is_unified", return_value=False):
                cursor = v1_driver._interactive_runner_command("cursor-mid", "go", Path(td), td)
            self.assertEqual(cursor[cursor.index("--model") + 1], "grok-4.7-pin")

    def test_grok_interactive_strips_runtime_rejected_add_dir_and_emits_effort_once(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}, clear=False):
            Path(td, "config.json").write_text(json.dumps({
                "executors": {"grok": {"supports_add_dir": True}},
            }), encoding="utf-8")
            cmd = v1_driver._interactive_runner_command("grok", "go", Path(td), td)
            self.assertNotIn("--add-dir", cmd)
            self.assertEqual(cmd.count("--reasoning-effort"), 1)
            self.assertEqual(cmd[cmd.index("--reasoning-effort") + 1], "xhigh")
            self.assertEqual(cmd[cmd.index("--model") + 1], "grok-4.7@500k")

    def test_agy_effort_suffix_is_not_passed_again(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}, clear=False):
            Path(td, "config.json").write_text(json.dumps({
                "executors": {"agy": {"custom_models": [
                    {"model_id": "gemini-plain", "effort": "high"},
                    {"model_id": "gemini-flash-high", "effort": "low"},
                ]}},
            }), encoding="utf-8")
            plain = v1_driver._interactive_runner_command("agy:gemini-plain", "go", Path(td), td)
            self.assertEqual(plain.count("--effort"), 1)
            self.assertEqual(plain[plain.index("--effort") + 1], "high")
            self.assertEqual(plain[-1], "-i=go")
            suffixed = v1_driver._interactive_runner_command("agy:gemini-flash-high", "go", Path(td), td)
            self.assertNotIn("--effort", suffixed)
            self.assertFalse(any(str(arg).startswith("--effort=") for arg in suffixed))

    def test_grok_lock_message_describes_mainline_without_a_hardcoded_id(self) -> None:
        message = v1_driver._grok_lock_message("kimi-k3-1")
        self.assertIn("long-context", message)
        self.assertIn("cross-model", message)
        self.assertIn("cross-channel", message)
        self.assertNotIn("4.7@500k", message)
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"HFLOW_HOME": td, "HFLOW_LEDGER_DB": ""}, clear=False):
            with self.assertRaises(ValueError) as raised:
                v1_driver._interactive_runner_command("grok:kimi-k3-1", "go", Path(td), td)
        self.assertNotIn("4.7@500k", str(raised.exception))
        self.assertIn("long-context", str(raised.exception))

    def test_v1_telemetry_initializes_ledger_on_fresh_install(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            hflow_home = Path(td) / "fresh-hflow-home"
            self.assertFalse((hflow_home / "ledger.db").exists())
            with patch.dict(os.environ, {
                    "HFLOW_HOME": str(hflow_home),
                    "HFLOW_LEDGER_DB": "",
                    "HFLOW_ATTEMPT_ID": "",
                    "CODEX_HOME": str(hflow_home / "codex-home"),
                }, clear=False):
                v1_driver._record_v1_telemetry(
                    "codex", ok=True, outcome="done", duration_secs=1.5, scope_id="batch-fresh",
                )
            self.assertTrue((hflow_home / "ledger.db").is_file())
            from hflow.ledger import Ledger

            ledger = Ledger(db_path=hflow_home / "ledger.db")
            stats = ledger.summarize_runner_telemetry(group_by="runner")
            self.assertIn("codex", stats)
            self.assertEqual(stats["codex"].total, 1)

    def test_v1_driver_standalone_script_mode_initializes_ledger(self) -> None:
        import sys

        with tempfile.TemporaryDirectory() as td:
            hflow_home = Path(td) / "script-hflow-home"
            script_path = Path(v1_driver.__file__).resolve()
            code = (
                "import importlib.util, os\n"
                f"spec = importlib.util.spec_from_file_location('v1_driver_standalone', {str(script_path)!r})\n"
                "mod = importlib.util.module_from_spec(spec)\n"
                "spec.loader.exec_module(mod)\n"
                "assert not mod.__package__\n"
                "mod._record_v1_telemetry('codex', ok=True, outcome='done', duration_secs=1.0, scope_id='b1')\n"
            )
            env = {**os.environ, "HFLOW_HOME": str(hflow_home), "HFLOW_LEDGER_DB": "", "PYTHONDONTWRITEBYTECODE": "1"}
            proc = subprocess.run(
                [sys.executable, "-c", code],
                env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=15, check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue((hflow_home / "ledger.db").is_file())

    def test_v1_driver_has_zero_relative_imports_and_runs_doctor_as_script(self) -> None:
        import sys

        src = Path(v1_driver.__file__).read_text(encoding="utf-8")
        self.assertNotRegex(src, r"(?m)^\s*from\s+\.")
        with tempfile.TemporaryDirectory() as td:
            hflow_home = Path(td) / "script-doc"
            hflow_home.mkdir()
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {"pins": {"cursor-mid": "grok-audit@500k"}},
            }), encoding="utf-8")
            env = {**os.environ, "HFLOW_HOME": str(hflow_home), "HFLOW_LEDGER_DB": "", "PYTHONDONTWRITEBYTECODE": "1"}
            code = (
                "import importlib.util\n"
                f"spec = importlib.util.spec_from_file_location('v1_script', {str(Path(v1_driver.__file__).resolve())!r})\n"
                "mod = importlib.util.module_from_spec(spec)\n"
                "spec.loader.exec_module(mod)\n"
                "assert not mod.__package__\n"
                "models = mod.effective_cursor_tier_models(unified=False)\n"
                "assert models['cursor-mid'] == 'grok-audit@500k', models\n"
            )
            proc = subprocess.run(
                [sys.executable, "-B", "-c", code],
                env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=15, check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)

    def test_v1_canary_telemetry_records_exact_launched_model_without_resampling(self) -> None:
        from hflow import model_stack
        from hflow.ledger import Ledger

        with tempfile.TemporaryDirectory() as td:
            hflow_home = Path(td) / "canary-home"
            hflow_home.mkdir()
            catalog = model_stack.CatalogSnapshot(
                clis={
                    "agy": model_stack.CliCatalogEntry(
                        binary="agy",
                        ok=True,
                        models=[
                            model_stack.DiscoveredModel(cli="agy", model_id="gemini-4-neon-xhigh", family="gemini", source="agy"),
                            model_stack.DiscoveredModel(cli="agy", model_id="gemini-5-neon-xhigh", family="gemini", source="agy"),
                        ],
                    )
                }
            )
            (hflow_home / "config.json").write_text(json.dumps({
                "model_stack": {
                    "slots": {
                        "agy": {
                            "policy": "canary",
                            "previous_stable": "gemini-4-neon-xhigh",
                            "canary_model": "gemini-5-neon-xhigh",
                            "canary_ratio": 0.5,
                        }
                    }
                }
            }), encoding="utf-8")
            with patch.dict(os.environ, {
                    "HFLOW_HOME": str(hflow_home),
                    "HFLOW_LEDGER_DB": "",
                    "HFLOW_ATTEMPT_ID": "",
                    "CODEX_HOME": str(hflow_home / "codex-home"),
                }, clear=False):
                model_stack.save_catalog(catalog)
                launch_telem: dict[str, str] = {}
                with patch("hflow.model_stack.random.random", side_effect=[0.1, 0.9]):
                    cmd = v1_driver._interactive_runner_command(
                        "agy", "go", hflow_home, str(hflow_home), telemetry_out=launch_telem,
                    )
                    self.assertIn("gemini-5-neon-xhigh", cmd)
                    self.assertEqual(launch_telem["model_id"], "gemini-5-neon-xhigh")
                    v1_driver._record_v1_telemetry(
                        "agy",
                        ok=True,
                        outcome="READY",
                        duration_secs=2.0,
                        scope_id="batch-canary",
                        telemetry_meta=launch_telem,
                    )
                ledger = Ledger(db_path=hflow_home / "ledger.db")
                by_model = ledger.summarize_runner_telemetry(group_by="slot_model")
                self.assertIn("agy|agy:gemini-5-neon-xhigh", by_model)
                self.assertNotIn("agy|agy:gemini-4-neon-xhigh", by_model)

                # Incident recording also uses launch telemetry_meta without re-sampling
                with patch("hflow.model_stack.random.random", return_value=0.9):
                    v1_driver._record_v1_incident(
                        "agy", "usage limit reached", source="quota_exhausted",
                        failure_domain="quota_exhausted", telemetry_meta=launch_telem,
                    )
                incidents = ledger.list_incidents()
                self.assertTrue(any(inc["model_id"] == "gemini-5-neon-xhigh" for inc in incidents))

                # Native codex launch populates catalog default_model in telemetry_out
                codex_cat = model_stack.CatalogSnapshot(
                    clis={
                        "codex": model_stack.CliCatalogEntry(
                            binary="codex",
                            ok=True,
                            default_model="gpt-5.4",
                            models=[model_stack.DiscoveredModel(cli="codex", model_id="gpt-5.4", family="openai", source="codex")],
                        ),
                        "omp": model_stack.CliCatalogEntry(
                            binary="omp",
                            ok=True,
                            models=[
                                model_stack.DiscoveredModel(cli="omp", model_id="stable-gateway/glm-5", provider="stable-gateway", family="glm", source="omp"),
                                model_stack.DiscoveredModel(cli="omp", model_id="canary-gateway/glm-5", provider="canary-gateway", family="glm", source="omp"),
                            ],
                        ),
                    }
                )
                model_stack.save_catalog(codex_cat)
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
                native_telem: dict[str, str] = {}
                v1_driver._interactive_runner_command("codex", "go", hflow_home, str(hflow_home), telemetry_out=native_telem)
                self.assertEqual(native_telem["model_id"], "gpt-5.4")

                # OMP canary preserves exact exhausted quota_bucket ('omp:canary-gateway')
                omp_telem: dict[str, str] = {}
                with patch("hflow.model_stack.random.random", side_effect=[0.1, 0.9]):
                    v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), telemetry_out=omp_telem)
                self.assertEqual(omp_telem["quota_bucket"], "omp:canary-gateway")

                # Empty agy models stdout returns ok=False even when settings.json has a default model
                agy_settings = hflow_home / "agy-settings.json"
                agy_settings.write_text(json.dumps({"model": "gemini-4-neon-xhigh"}), encoding="utf-8")
                entry = model_stack.discover_cli(
                    "agy",
                    which=lambda n: f"/mock/{n}",
                    run_cmd=lambda *_a, **_k: subprocess.CompletedProcess(["agy"], 0, "", ""),
                    agy_settings_path=agy_settings,
                )
                self.assertFalse(entry.ok)

    def test_v1_canary_failover_preserves_incident_model_and_stable_bucket_ranking(self) -> None:
        from hflow import model_stack, resources
        from hflow.ledger import Ledger

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            hflow_home = root / "hflow-home"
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
            with patch.dict(os.environ, {
                    "HFLOW_HOME": str(hflow_home),
                    "HFLOW_LEDGER_DB": "",
                    "HFLOW_ATTEMPT_ID": "",
                    "CODEX_HOME": str(hflow_home / "codex-home"),
                }, clear=False):
                model_stack.save_catalog(catalog)
                omp_telem: dict[str, str] = {}
                with patch("hflow.model_stack.random.random", return_value=0.1):
                    cmd = v1_driver._interactive_runner_command(
                        "omp", "go", hflow_home, str(hflow_home), telemetry_out=omp_telem,
                    )
                self.assertIn("canary-gateway/glm-5", cmd)
                self.assertEqual(omp_telem["model_id"], "canary-gateway/glm-5")
                self.assertEqual(omp_telem["quota_bucket"], "omp:canary-gateway")

                # Seed initial quota incident, then run failover runtime-failure + candidate ranking.
                # Neither step may re-sample canary (which would draw stable-gateway/glm-5 on random()=0.9).
                with patch("hflow.model_stack.random.random", side_effect=AssertionError("must not resample canary")):
                    v1_driver._record_v1_incident(
                        "omp", "usage limit reached", source="quota_exhausted",
                        failure_domain="quota_exhausted", telemetry_meta=omp_telem,
                    )
                    v1_driver._record_quota_runtime_failure(
                        "omp", "usage limit reached", telemetry_meta=omp_telem,
                    )
                    ranked = resources.rank_failover_candidates(
                        "omp",
                        ["omp:stable-gateway/glm-5", "codex"],
                        tried_runners=("omp",),
                        tried_buckets=(omp_telem["quota_bucket"],),
                        failed_bucket=omp_telem["quota_bucket"],
                    )
                self.assertEqual(ranked[0], "omp:stable-gateway/glm-5")

                ledger = Ledger(db_path=hflow_home / "ledger.db")
                omp_incidents = [inc for inc in ledger.list_incidents() if inc["runner_id"] == "omp"]
                self.assertTrue(omp_incidents)
                self.assertTrue(all(inc["model_id"] == "canary-gateway/glm-5" for inc in omp_incidents))

                # End-to-end _failover_quota_exhausted_worker path also never re-samples canary.
                repo = root / "repo"
                repo.mkdir()
                batch_dir = root / "batch"
                batch_dir.mkdir()
                (batch_dir / "prompt-w1.md").write_text("task", encoding="utf-8")
                worker = {
                    "name": "w1",
                    "runner": "omp",
                    "tid": "t-old",
                    "round": 1,
                    "worktree": str(repo),
                    "prompt_file": str(batch_dir / "prompt-w1.md"),
                    "telemetry_meta": dict(omp_telem),
                }
                state = {"batch_id": "b1", "workers": [worker], "view": "hidden"}
                tried_runners: list[str] = []
                tried_buckets: list[str] = []
                with (
                    patch("hflow.model_stack.random.random", side_effect=AssertionError("must not resample canary")),
                    patch.object(v1_driver, "close_worker_window_and_terminal", return_value=True),
                    patch.object(v1_driver, "place_worker_windows"),
                    patch.object(v1_driver, "save_state"),
                    patch.object(v1_driver, "_publish_batch_viz"),
                    patch.object(v1_driver, "launch_hc_worker", return_value={
                        "tid": "t-new", "hc_name": "hf-new", "pre_turn": 0,
                        "telemetry_meta": {"cli": "codex", "binary": "codex", "model_id": "gpt-5.4", "quota_bucket": "openai"},
                    }),
                    patch.object(v1_driver.shutil, "which", side_effect=lambda b: f"/mock/{b}" if b == "codex" else None),
                    redirect_stderr(StringIO()),
                ):
                    new_runner = v1_driver._failover_quota_exhausted_worker(
                        repo_root=str(repo),
                        batch_id="b1",
                        batch_dir=batch_dir,
                        state=state,
                        w=worker,
                        info={"quota_error": "usage limit reached"},
                        isolation="shared",
                        auto_trust=True,
                        tried_runners=tried_runners,
                        tried_buckets=tried_buckets,
                        duration_secs=1.0,
                    )
                self.assertEqual(new_runner, "codex")
                self.assertEqual(tried_buckets, ["omp:canary-gateway"])
                omp_incidents_after = [inc for inc in ledger.list_incidents() if inc["runner_id"] == "omp"]
                self.assertTrue(all(inc["model_id"] == "canary-gateway/glm-5" for inc in omp_incidents_after))

                # Canary quota backoff is scoped to omp:canary-gateway/glm-5 and must NOT block
                # the healthy stable path (omp -> stable-gateway/glm-5) for 1800s; both admission
                # and interactive launch route around the backed-off canary to healthy stable.
                with (
                    patch.object(resources.shutil, "which", return_value="/mock/omp"),
                    patch.object(resources.ResourceManager, "_probe_cli", return_value=""),
                ):
                    with patch("hflow.model_stack.random.random", return_value=0.9):
                        stable_health = resources.ResourceManager(ledger).probe_runner_health("omp")
                    self.assertTrue(stable_health.is_usable(), stable_health)
                    with patch("hflow.model_stack.random.random", return_value=0.1):
                        routed_health = resources.ResourceManager(ledger).probe_runner_health("omp")
                        self.assertTrue(routed_health.is_usable(), routed_health)
                        routed_telem: dict[str, str] = {}
                        routed_cmd = v1_driver._interactive_runner_command(
                            "omp", "go", hflow_home, str(hflow_home),
                            telemetry_out=routed_telem, ledger_db=ledger.db_path,
                        )
                    self.assertIn("stable-gateway/glm-5", routed_cmd)
                    self.assertNotIn("canary-gateway/glm-5", routed_cmd)
                    self.assertEqual(routed_telem["model_id"], "stable-gateway/glm-5")
                    self.assertEqual(routed_telem["quota_bucket"], "omp:stable-gateway")
                    self.assertFalse(resources.ResourceManager(ledger).probe_runner_health("omp:canary-gateway/glm-5").is_usable())
                    self.assertTrue(resources.ResourceManager(ledger).probe_runner_health("omp:stable-gateway/glm-5").is_usable())

                    # Once BOTH canary and stable are backed off, slot admission, interactive, and headless launch all block.
                    resources.ResourceManager(ledger).record_runtime_failure(
                        "omp", "usage limit reached", binary="omp", model_id="stable-gateway/glm-5", policy="canary",
                    )
                    with patch("hflow.model_stack.random.random", return_value=0.9):
                        both_blocked = resources.ResourceManager(ledger).probe_runner_health("omp")
                        self.assertFalse(both_blocked.is_usable(), both_blocked)
                        with self.assertRaises(ValueError):
                            v1_driver._interactive_runner_command(
                                "omp", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path,
                            )
                        with self.assertRaises(ValueError):
                            resources.ResourceManager(ledger).build_headless_cmd("omp", "go")

                    # Custom-slot explicit aliases pointing at a backed-off canonical model are also rejected.
                    self.assertFalse(
                        resources.ResourceManager(ledger).probe_runner_health("omp-glm:canary-gateway/glm-5").is_usable()
                    )
                    with self.assertRaises(ValueError):
                        v1_driver._interactive_runner_command(
                            "omp-glm:canary-gateway/glm-5", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path,
                        )
                    with self.assertRaises(ValueError):
                        resources.ResourceManager(ledger).build_headless_cmd("omp-glm:canary-gateway/glm-5", "go")

                    # Once retry_after expires on blocked models, interactive and headless launches recover automatically.
                    from hflow.contracts import RunnerHealth
                    past = time.time() - 10.0
                    for mid in ("omp:canary-gateway/glm-5", "omp:stable-gateway/glm-5"):
                        ledger.upsert_runner_health(RunnerHealth(
                            runner_id=mid, host_id="local", status="blocked",
                            failure_domain="quota_exhausted", reason="expired",
                            checked_at=past - 1800.0, retry_after=past,
                        ))
                    with patch("hflow.model_stack.random.random", return_value=0.1):
                        recovered_cmd = v1_driver._interactive_runner_command(
                            "omp", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path,
                        )
                        recovered_headless = resources.ResourceManager(ledger).build_headless_cmd("omp", "go")
                    self.assertIn("canary-gateway/glm-5", recovered_cmd)
                    self.assertIn("canary-gateway/glm-5", recovered_headless)

                    # normalize_runner keeps canary-configured omp-glm as its slot name (does not flatten to omp:model).
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp-glm": {
                                    "cli": "omp",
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
                    self.assertEqual(v1_driver.normalize_runner("omp-glm"), "omp-glm")

                    # Canary backoff fallback must skip retired previous_stable and pick healthy non-retired candidate.
                    retired_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="retired-gateway/glm-4",
                                        provider="retired-gateway", family="glm", source="omp",
                                        retirement_at="2020-01-01T00:00:00Z",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="healthy-gateway/glm-5",
                                        provider="healthy-gateway", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="canary-gateway/glm-5",
                                        provider="canary-gateway", family="glm", source="omp",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(retired_cat)
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "policy": "canary",
                                    "previous_stable": "retired-gateway/glm-4",
                                    "canary_model": "canary-gateway/glm-5",
                                    "canary_ratio": 0.5,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    resources.ResourceManager(ledger).record_runtime_failure(
                        "omp", "usage limit reached", binary="omp", model_id="canary-gateway/glm-5", policy="canary",
                    )
                    with patch("hflow.model_stack.random.random", return_value=0.1):
                        non_retired_cmd = v1_driver._interactive_runner_command(
                            "omp", "go", hflow_home, str(hflow_home), ledger_db=ledger.db_path,
                        )
                        non_retired_profile = resources.ResourceManager(ledger)._profile("omp")
                    self.assertIn("healthy-gateway/glm-5", non_retired_cmd)
                    self.assertNotIn("retired-gateway/glm-4", non_retired_cmd)
                    self.assertEqual(non_retired_profile.model_id, "healthy-gateway/glm-5")

                    # 1) Explicit alias failure writes canonical cli:model key so alias + slot both honor backoff.
                    alias_ledger = Ledger(db_path=root / "alias-backoff.db")
                    alias_rm = resources.ResourceManager(alias_ledger)
                    alias_health = alias_rm.record_runtime_failure(
                        "omp-glm:canary-gateway/glm-5", "usage limit reached",
                    )
                    self.assertEqual(alias_health.runner_id, "omp:canary-gateway/glm-5")
                    with self.assertRaises(ValueError):
                        v1_driver._interactive_runner_command(
                            "omp-glm:canary-gateway/glm-5", "go", hflow_home, str(hflow_home),
                            ledger_db=alias_ledger.db_path,
                        )
                    with self.assertRaises(ValueError):
                        alias_rm.build_headless_cmd("omp-glm:canary-gateway/glm-5", "go")

                    # 2) Remote build_headless_cmd checks target host backoff (not local expired backoff).
                    remote_ledger = Ledger(db_path=root / "remote-backoff.db")
                    remote_ledger.upsert_runner_health(RunnerHealth(
                        runner_id="omp:canary-gateway/glm-5", host_id="local", status="blocked",
                        failure_domain="quota_exhausted", reason="expired local",
                        checked_at=past - 1800.0, retry_after=past,
                    ))
                    remote_rm = resources.ResourceManager(remote_ledger)
                    remote_rm.record_runtime_failure(
                        "omp", "usage limit reached", host_id="ubuntu",
                        binary="omp", model_id="canary-gateway/glm-5", policy="canary",
                    )
                    with patch("hflow.model_stack.random.random", return_value=0.1):
                        remote_cmd = remote_rm.build_headless_cmd("omp", "go", host_ids=("ubuntu",))
                    self.assertIn("healthy-gateway/glm-5", remote_cmd)
                    self.assertNotIn("canary-gateway/glm-5", remote_cmd)

                    # 3) Retired previous_stable + fallback_model cannot be resurrected via static fallback.
                    only_retired_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="retired-gateway/glm-4",
                                        provider="retired-gateway", family="glm", source="omp",
                                        retirement_at="2020-01-01T00:00:00Z",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="canary-gateway/glm-5",
                                        provider="canary-gateway", family="glm", source="omp",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(only_retired_cat)
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "policy": "canary",
                                    "previous_stable": "retired-gateway/glm-4",
                                    "fallback_model": "retired-gateway/glm-4",
                                    "canary_model": "canary-gateway/glm-5",
                                    "canary_ratio": 0.5,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    with patch("hflow.model_stack.random.random", return_value=0.9):
                        resolved_retired = model_stack.ModelStack().resolve_slot("omp", refresh=False)
                        self.assertEqual(resolved_retired.source, "unavailable")
                        with self.assertRaises(ValueError):
                            v1_driver._interactive_runner_command(
                                "omp", "go", hflow_home, str(hflow_home), ledger_db=alias_ledger.db_path,
                            )
                        with self.assertRaises(ValueError):
                            resources.ResourceManager(alias_ledger).build_headless_cmd("omp", "go")

                    # 4) Without a catalog, canary backoff fallback still respects slot exclude_patterns.
                    empty_cat = model_stack.CatalogSnapshot(clis={})
                    model_stack.save_catalog(empty_cat)
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "exclude_patterns": ["excluded-gateway/*"],
                                    "policy": "canary",
                                    "previous_stable": "stable-gateway/glm-5",
                                    "fallback_model": "stable-gateway/glm-5",
                                    "canary_model": "excluded-gateway/glm-5",
                                    "canary_ratio": 0.5,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    nocat_ledger = Ledger(db_path=root / "nocat-backoff.db")
                    resources.ResourceManager(nocat_ledger).record_runtime_failure(
                        "omp", "usage limit reached",
                        binary="omp", model_id="stable-gateway/glm-5", policy="canary",
                    )
                    with patch("hflow.model_stack.random.random", return_value=0.9):
                        with self.assertRaises(ValueError):
                            v1_driver._interactive_runner_command(
                                "omp", "go", hflow_home, str(hflow_home), ledger_db=nocat_ledger.db_path,
                            )
                        with self.assertRaises(ValueError):
                            resources.ResourceManager(nocat_ledger).build_headless_cmd("omp", "go")

                    # 5) Without a catalog, fixed-family canary fallback rejects unknown-family candidates.
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "policy": "canary",
                                    "previous_stable": "stable-gateway/glm-5",
                                    "fallback_model": "stable-gateway/glm-5",
                                    "canary_model": "gateway/enterprise-primary",
                                    "canary_ratio": 0.5,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    with patch("hflow.model_stack.random.random", return_value=0.9):
                        with self.assertRaises(ValueError):
                            v1_driver._interactive_runner_command(
                                "omp", "go", hflow_home, str(hflow_home), ledger_db=nocat_ledger.db_path,
                            )
                        with self.assertRaises(ValueError):
                            resources.ResourceManager(nocat_ledger).build_headless_cmd("omp", "go")

                    # 6) OMP short-selector fallback_model is rejected when full catalog ID is retired or excluded.
                    for retired_flag, excl in ((True, []), (False, ["gateway/*"])):
                        short_cat = model_stack.CatalogSnapshot(
                            clis={
                                "omp": model_stack.CliCatalogEntry(
                                    binary="omp",
                                    ok=True,
                                    models=[
                                        model_stack.DiscoveredModel(
                                            cli="omp", model_id="gateway/zai/glm-4",
                                            provider="gateway", family="glm", source="omp",
                                            retirement_at="2020-01-01T00:00:00Z" if retired_flag else "",
                                        ),
                                        model_stack.DiscoveredModel(
                                            cli="omp", model_id="canary-gateway/glm-5",
                                            provider="canary-gateway", family="glm", source="omp",
                                        ),
                                    ],
                                ),
                            }
                        )
                        model_stack.save_catalog(short_cat)
                        (hflow_home / "config.json").write_text(json.dumps({
                            "model_stack": {
                                "slots": {
                                    "omp": {
                                        "family": "glm",
                                        "include_patterns": [],
                                        "exclude_patterns": excl,
                                        "policy": "canary",
                                        "previous_stable": "zai/glm-4",
                                        "fallback_model": "zai/glm-4",
                                        "canary_model": "canary-gateway/glm-5",
                                        "canary_ratio": 0.5,
                                    }
                                }
                            }
                        }), encoding="utf-8")
                        with patch("hflow.model_stack.random.random", return_value=0.9):
                            self.assertEqual(model_stack.ModelStack().resolve_slot("omp", refresh=False).source, "unavailable")

                    # 7) Default grok with retired grok-4.7@500k must NOT resurrect it in interactive/headless launch.
                    retired_grok_cat = model_stack.CatalogSnapshot(
                        clis={
                            "grok": model_stack.CliCatalogEntry(
                                binary="grok",
                                ok=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="grok", model_id=model_stack.GROK_CLI_FALLBACK_MODEL,
                                        family="grok", source="grok",
                                        retirement_at="2020-01-01T00:00:00Z",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(retired_grok_cat)
                    (hflow_home / "config.json").write_text(json.dumps({}), encoding="utf-8")
                    self.assertEqual(model_stack.ModelStack().resolve_slot("grok", refresh=False).source, "unavailable")
                    with self.assertRaises(ValueError):
                        v1_driver._interactive_runner_command("grok", "go", hflow_home, str(hflow_home))
                    with self.assertRaises(ValueError):
                        resources.ResourceManager(nocat_ledger).build_headless_cmd("grok", "go")

                    # 8) OMP short-selector fallback canonicalizes to full catalog ID and enforces split
                    #    node-id / SSH-alias backoff in both usable_fleet_nodes and build_headless_cmd.
                    from hflow.contracts import FleetNode
                    split_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-4",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="canary-gateway/glm-5",
                                        provider="canary-gateway", family="glm", source="omp",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(split_cat)
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": ["*glm-5*"],
                                    "policy": "canary",
                                    "previous_stable": "zai/glm-4",
                                    "fallback_model": "zai/glm-4",
                                    "canary_model": "canary-gateway/glm-5",
                                    "canary_ratio": 0.5,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    with patch("hflow.model_stack.random.random", return_value=0.9):
                        resolved_short = model_stack.ModelStack().resolve_slot("omp", refresh=False)
                        self.assertEqual(resolved_short.model_id, "gateway/zai/glm-4")
                    split_ledger = Ledger(db_path=root / "split-node-backoff.db")
                    split_rm = resources.ResourceManager(split_ledger)
                    split_rm.record_runtime_failure(
                        "omp", "usage limit reached", host_id="node-1",
                        binary="omp", model_id="gateway/zai/glm-4", policy="canary",
                    )
                    split_rm.record_runtime_failure(
                        "omp", "usage limit reached", host_id="ubuntu-alias",
                        binary="omp", model_id="canary-gateway/glm-5", policy="canary",
                    )
                    split_node = FleetNode("node-1", "ubuntu-alias", is_local=False, online=True, available_clis=["omp"])
                    with patch("hflow.model_stack.random.random", return_value=0.9):
                        prof = split_rm._profile("omp")
                        self.assertIsNotNone(prof)
                        self.assertEqual(split_rm.usable_fleet_nodes(prof, [split_node]), [])
                        with self.assertRaises(ValueError):
                            split_rm.build_headless_cmd("omp", "go", host_ids=("node-1", "ubuntu-alias"))

                    # 9) Partial-refresh OMP catalog with disabled full ID still rejects short selector.
                    partial_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=False,
                                snapshot_unconfirmed=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-4",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="canary-gateway/glm-5",
                                        provider="canary-gateway", family="glm", source="omp",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(partial_cat)
                    (hflow_home / "config.json").write_text(json.dumps({
                        "executors": {
                            "omp": {"disabled_models": ["gateway/zai/glm-4"]},
                        },
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": ["*glm-5*"],
                                    "policy": "canary",
                                    "previous_stable": "zai/glm-4",
                                    "fallback_model": "zai/glm-4",
                                    "canary_model": "canary-gateway/glm-5",
                                    "canary_ratio": 0.5,
                                }
                            }
                        },
                    }), encoding="utf-8")
                    with patch("hflow.model_stack.random.random", return_value=0.9):
                        self.assertEqual(model_stack.ModelStack().resolve_slot("omp", refresh=False).source, "unavailable")
                        with self.assertRaises(ValueError):
                            v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home))
                        with self.assertRaises(ValueError):
                            v1_driver._interactive_runner_command("omp:zai/glm-4", "go", hflow_home, str(hflow_home))
                        with self.assertRaises(ValueError):
                            resources.ResourceManager(split_ledger).build_headless_cmd("omp", "go")
                        with self.assertRaises(ValueError):
                            resources.ResourceManager(split_ledger).build_headless_cmd("omp:zai/glm-4", "go")

                    # 10) Symmetric short <-> full OMP backoff keys + fresh full healthy cache cannot mask short backoff.
                    sym_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="old-gateway/zai/glm-4",
                                        provider="old-gateway", family="glm", source="omp",
                                        retirement_at="2020-01-01T00:00:00Z",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-4",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-5",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(sym_cat)

                    # 10a) Short pin skips leading retired match and binds live gateway/zai/glm-4.
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "pins": {"omp": "zai/glm-4"},
                            "slots": {"omp": {"family": "glm", "include_patterns": []}},
                        },
                    }), encoding="utf-8")
                    sym_ledger = Ledger(db_path=root / "sym-omp.db")
                    sym_rm = resources.ResourceManager(sym_ledger)
                    self.assertEqual(model_stack.ModelStack().resolve_slot("omp", refresh=False).model_id, "gateway/zai/glm-4")
                    pin_inter = v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), ledger_db=sym_ledger.db_path)
                    pin_head = sym_rm.build_headless_cmd("omp", "go")
                    self.assertIn("gateway/zai/glm-4", pin_inter)
                    self.assertIn("gateway/zai/glm-4", pin_head)
                    self.assertNotIn("old-gateway/zai/glm-4", pin_inter)

                    # 10b) Explicit omp:zai/glm-4 failure writes canonical key AND bidirectional lookup catches legacy short key;
                    #      fresh healthy cache on full key never masks short-key backoff during local probe.
                    future_ts = time.time() + 1800.0
                    sym_ledger.upsert_runner_health(RunnerHealth(
                        runner_id="omp:gateway/zai/glm-4", host_id="local", status="healthy",
                        checked_at=time.time(),
                    ))
                    sym_ledger.upsert_runner_health(RunnerHealth(
                        runner_id="omp:zai/glm-4", host_id="local", status="blocked",
                        failure_domain="quota_exhausted", reason="short backoff",
                        checked_at=time.time(), retry_after=future_ts,
                    ))
                    self.assertFalse(sym_rm.probe_runner_health("omp:zai/glm-4").is_usable())
                    self.assertFalse(sym_rm.probe_runner_health("omp:gateway/zai/glm-4").is_usable())
                    with self.assertRaises(ValueError):
                        v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), ledger_db=sym_ledger.db_path)
                    with self.assertRaises(ValueError):
                        sym_rm.build_headless_cmd("omp", "go")

                    # Recording failure via explicit short selector canonicalizes to unique live full key.
                    sym_rm2_ledger = Ledger(db_path=root / "sym-omp-write.db")
                    sym_rm2 = resources.ResourceManager(sym_rm2_ledger)
                    rec_short = sym_rm2.record_runtime_failure("omp:zai/glm-4", "usage limit reached", host_id="node-1")
                    self.assertEqual(rec_short.runner_id, "omp:gateway/zai/glm-4")
                    sym_node = FleetNode("node-1", "node-1", is_local=False, online=True, available_clis=["omp"])
                    self.assertEqual(sym_rm2.usable_fleet_nodes(sym_rm2._profile("omp"), [sym_node]), [])

                    # 10c) Short-selector canary_model='zai/glm-5' + previous_stable='zai/glm-4' respects canary_ratio=0.
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "policy": "canary",
                                    "previous_stable": "zai/glm-4",
                                    "canary_model": "zai/glm-5",
                                    "canary_ratio": 0.0,
                                }
                            }
                        },
                    }), encoding="utf-8")
                    ratio0_ledger = Ledger(db_path=root / "ratio0.db")
                    ratio0_rm = resources.ResourceManager(ratio0_ledger)
                    resolved_r0 = model_stack.ModelStack().resolve_slot("omp", refresh=False)
                    self.assertEqual(resolved_r0.model_id, "gateway/zai/glm-4")
                    r0_inter = v1_driver._interactive_runner_command("omp", "go", hflow_home, str(hflow_home), ledger_db=ratio0_ledger.db_path)
                    r0_head = ratio0_rm.build_headless_cmd("omp", "go")
                    self.assertIn("gateway/zai/glm-4", r0_inter)
                    self.assertIn("gateway/zai/glm-4", r0_head)
                    self.assertNotIn("gateway/zai/glm-5", r0_inter)
                    self.assertNotIn("gateway/zai/glm-5", r0_head)

                    # 11) Independent direct model zai/glm-4 backoff must NOT cross-block gateway/zai/glm-4.
                    cross_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="zai/glm-4",
                                        provider="zai", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-4",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="zai/glm-5",
                                        provider="zai", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-5",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(cross_cat)
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {"slots": {"omp": {"family": "glm", "include_patterns": []}}},
                    }), encoding="utf-8")
                    cross_ledger = Ledger(db_path=root / "cross-omp.db")
                    cross_rm = resources.ResourceManager(cross_ledger)
                    cross_rm.record_runtime_failure("omp:zai/glm-4", "usage limit reached")
                    self.assertFalse(cross_rm.probe_runner_health("omp:zai/glm-4").is_usable())
                    self.assertTrue(cross_rm.probe_runner_health("omp:gateway/zai/glm-4").is_usable())
                    gw_inter = v1_driver._interactive_runner_command(
                        "omp:gateway/zai/glm-4", "go", hflow_home, str(hflow_home), ledger_db=cross_ledger.db_path,
                    )
                    gw_head = cross_rm.build_headless_cmd("omp:gateway/zai/glm-4", "go")
                    self.assertIn("gateway/zai/glm-4", gw_inter)
                    self.assertIn("gateway/zai/glm-4", gw_head)

                    # 12) Exact canary_model='zai/glm-5' + previous_stable='gateway/zai/glm-5' with canary_ratio=0
                    #     keeps gateway/zai/glm-5 (does not remove it as suffix match); and exact previous_stable='zai/glm-4'
                    #     beats gateway/zai/glm-4 during canary backoff fallback.
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "policy": "canary",
                                    "canary_model": "zai/glm-5",
                                    "previous_stable": "gateway/zai/glm-5",
                                    "canary_ratio": 0.0,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    self.assertEqual(model_stack.ModelStack().resolve_slot("omp", refresh=False).model_id, "gateway/zai/glm-5")
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "policy": "canary",
                                    "canary_model": "gateway/zai/glm-5",
                                    "previous_stable": "zai/glm-4",
                                    "canary_ratio": 1.0,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    exact_fb_ledger = Ledger(db_path=root / "exact-fb.db")
                    exact_fb_rm = resources.ResourceManager(exact_fb_ledger)
                    exact_fb_rm.record_runtime_failure(
                        "omp", "usage limit reached",
                        binary="omp", model_id="gateway/zai/glm-5", policy="canary",
                    )
                    self.assertIn("zai/glm-4", exact_fb_rm.build_headless_cmd("omp", "go"))
                    self.assertNotIn("gateway/zai/glm-4", exact_fb_rm.build_headless_cmd("omp", "go"))

                    # 13) Short pin works on custom OMP wrapper binary with custom_models (default & strict_pin).
                    model_stack.save_catalog(model_stack.CatalogSnapshot(clis={}))
                    for strict_flag in (False, True):
                        (hflow_home / "config.json").write_text(json.dumps({
                            "executors": {
                                "omp": {
                                    "bin": "omp-wrapper",
                                    "custom_models": [
                                        {
                                            "model_id": "old-gateway/zai/glm-4",
                                            "provider": "old-gateway",
                                            "family": "glm",
                                            "retirement_at": "2020-01-01T00:00:00Z",
                                        },
                                        {"model_id": "gateway/zai/glm-4", "provider": "gateway", "family": "glm"},
                                        {"model_id": "gateway/zai/glm-5", "provider": "gateway", "family": "glm"},
                                    ],
                                }
                            },
                            "model_stack": {
                                "strict_pin": strict_flag,
                                "pins": {"omp": "zai/glm-4"},
                                "slots": {"omp": {"family": "glm", "include_patterns": []}},
                            },
                        }), encoding="utf-8")
                        self.assertEqual(model_stack.ModelStack().resolve_slot("omp", refresh=False).model_id, "gateway/zai/glm-4")

                    # 14) Mixed-case legacy short key in ledger blocks lowercase full ID in catalog.
                    mixed_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai-org/glm-5.3-flash",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(mixed_cat)
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {"slots": {"omp": {"family": "glm", "include_patterns": []}}},
                    }), encoding="utf-8")
                    mixed_ledger = Ledger(db_path=root / "mixed-case.db")
                    mixed_ledger.upsert_runner_health(RunnerHealth(
                        runner_id="omp:zai-org/GLM-5.3-Flash", host_id="local", status="blocked",
                        failure_domain="quota_exhausted", reason="legacy mixed case",
                        checked_at=time.time(), retry_after=time.time() + 1800.0,
                    ))
                    mixed_rm = resources.ResourceManager(mixed_ledger)
                    with self.assertRaises(ValueError):
                        mixed_rm.build_headless_cmd("omp:gateway/zai-org/glm-5.3-flash", "go")
                    with self.assertRaises(ValueError):
                        v1_driver._interactive_runner_command(
                            "omp:gateway/zai-org/glm-5.3-flash", "go", hflow_home, str(hflow_home),
                            ledger_db=mixed_ledger.db_path,
                        )

                    # 15) Exact-case healthy row must NEVER mask an active mixed-case backoff row.
                    mixed_ledger.upsert_runner_health(RunnerHealth(
                        runner_id="omp:zai-org/glm-5.3-flash", host_id="local", status="healthy",
                        failure_domain="none", reason="older healthy cache",
                        checked_at=time.time(), retry_after=0.0,
                    ))
                    masked_chk = mixed_ledger.get_runner_health("omp:zai-org/glm-5.3-flash", host_id="local")
                    self.assertIsNotNone(masked_chk)
                    assert masked_chk is not None
                    self.assertEqual(masked_chk.status, "blocked")
                    with self.assertRaises(ValueError):
                        mixed_rm.build_headless_cmd("omp:gateway/zai-org/glm-5.3-flash", "go")
                    # Once mixed-case backoff expires, exact-case healthy row takes over.
                    mixed_ledger.upsert_runner_health(RunnerHealth(
                        runner_id="omp:zai-org/GLM-5.3-Flash", host_id="local", status="blocked",
                        failure_domain="quota_exhausted", reason="expired mixed case",
                        checked_at=time.time() - 3600.0, retry_after=time.time() - 10.0,
                    ))
                    recovered_chk = mixed_ledger.get_runner_health("omp:zai-org/glm-5.3-flash", host_id="local")
                    self.assertIsNotNone(recovered_chk)
                    assert recovered_chk is not None
                    self.assertEqual(recovered_chk.status, "healthy")
                    self.assertIn(
                        "gateway/zai-org/glm-5.3-flash",
                        mixed_rm.build_headless_cmd("omp:gateway/zai-org/glm-5.3-flash", "go"),
                    )

                    # 16) Disabling direct `zai/glm-4` must NOT cross-contaminate `gateway/zai/glm-4` backoff.
                    dis_direct_cat = model_stack.CatalogSnapshot(
                        clis={
                            "omp": model_stack.CliCatalogEntry(
                                binary="omp",
                                ok=True,
                                models=[
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="zai/glm-4",
                                        provider="zai", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-4",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-5",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                    model_stack.DiscoveredModel(
                                        cli="omp", model_id="gateway/zai/glm-6",
                                        provider="gateway", family="glm", source="omp",
                                    ),
                                ],
                            ),
                        }
                    )
                    model_stack.save_catalog(dis_direct_cat)
                    (hflow_home / "config.json").write_text(json.dumps({
                        "executors": {"omp": {"disabled_models": ["zai/glm-4"]}},
                        "model_stack": {"slots": {"omp": {"family": "glm", "include_patterns": []}}},
                    }), encoding="utf-8")
                    st_dis = model_stack.ModelStack()
                    self.assertEqual(
                        v1_driver.model_backoff_keys(st_dis, "omp", "gateway/zai/glm-4"),
                        ["omp:gateway/zai/glm-4"],
                    )
                    self.assertEqual(
                        v1_driver.model_backoff_keys(st_dis, "omp", "zai/glm-4"),
                        ["omp:zai/glm-4"],
                    )
                    dis_ledger = Ledger(db_path=root / "dis-direct.db")
                    dis_ledger.upsert_runner_health(RunnerHealth(
                        runner_id="omp:zai/glm-4", host_id="local", status="blocked",
                        failure_domain="quota_exhausted", reason="direct quota exhausted",
                        checked_at=time.time(), retry_after=time.time() + 1800.0,
                    ))
                    dis_rm = resources.ResourceManager(dis_ledger)
                    self.assertIn("gateway/zai/glm-4", dis_rm.build_headless_cmd("omp:gateway/zai/glm-4", "go"))
                    self.assertTrue(dis_rm.probe_runner_health("omp:gateway/zai/glm-4").is_usable())
                    # Pinning disabled direct `zai/glm-4` must warn and fall back, never silently rewrite to gateway/zai/glm-4.
                    (hflow_home / "config.json").write_text(json.dumps({
                        "executors": {"omp": {"disabled_models": ["zai/glm-4"]}},
                        "model_stack": {
                            "pins": {"omp": "zai/glm-4"},
                            "slots": {"omp": {"family": "glm", "include_patterns": []}},
                        },
                    }), encoding="utf-8")
                    dis_pin_res = model_stack.ModelStack().resolve_slot("omp", refresh=False)
                    self.assertFalse(dis_pin_res.pinned)
                    self.assertEqual(dis_pin_res.model_id, "gateway/zai/glm-6")
                    self.assertIn("disabled", dis_pin_res.warning.lower())

                    # 17) Excluded direct OMP model must NEVER degrade exact canary/previous_stable selector into suffix match.
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "exclude_patterns": ["zai/*"],
                                    "policy": "canary",
                                    "canary_model": "zai/glm-4",
                                    "previous_stable": "gateway/zai/glm-5",
                                    "canary_ratio": 1.0,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    excl_canary_res = model_stack.ModelStack().resolve_slot("omp", refresh=False)
                    self.assertNotEqual(excl_canary_res.source, "canary")
                    self.assertEqual(excl_canary_res.model_id, "gateway/zai/glm-5")
                    (hflow_home / "config.json").write_text(json.dumps({
                        "model_stack": {
                            "slots": {
                                "omp": {
                                    "family": "glm",
                                    "include_patterns": [],
                                    "exclude_patterns": ["zai/*"],
                                    "policy": "canary",
                                    "canary_model": "gateway/zai/glm-5",
                                    "previous_stable": "zai/glm-4",
                                    "canary_ratio": 1.0,
                                }
                            }
                        }
                    }), encoding="utf-8")
                    excl_fb_ledger = Ledger(db_path=root / "excl-fb.db")
                    excl_fb_rm = resources.ResourceManager(excl_fb_ledger)
                    excl_fb_rm.record_runtime_failure(
                        "omp", "usage limit reached",
                        binary="omp", model_id="gateway/zai/glm-5", policy="canary",
                    )
                    excl_fb_cmd = excl_fb_rm.build_headless_cmd("omp", "go")
                    self.assertIn("gateway/zai/glm-6", excl_fb_cmd)
                    self.assertNotIn("gateway/zai/glm-4", excl_fb_cmd)


class V1AbortAndTerminalAbsenceTests(IsolatedV1TestCase):
    def test_run_cmd_timeout_returns_124_instead_of_hanging(self) -> None:
        import sys

        res = v1_driver.run_cmd(
            [sys.executable, "-c", "import time; time.sleep(5)"],
            timeout=0.2,
        )
        self.assertEqual(res.returncode, 124)
        self.assertEqual(res.stdout, "")
        self.assertEqual(res.stderr, "timeout")

    def test_hc_get_not_found_json_is_absent_and_generic_not_found_is_not(self) -> None:
        tid = "t-json"
        payload = json.dumps({"error": {"kind": "not_found", "message": f'no terminal "{tid}"'}})
        cases = (
            subprocess.CompletedProcess([], 1, "", payload),
            subprocess.CompletedProcess([], 1, payload, ""),
        )
        for proc in cases:
            with self.subTest(stdout=bool(proc.stdout)), patch.object(v1_driver, "run_cmd", return_value=proc):
                self.assertTrue(v1_driver._hc_terminal_confirmed_gone(tid))
                self.assertTrue(v1_driver._hc_terminal_is_absent(tid))

        finished = subprocess.CompletedProcess([], 0, '{"state": "finished"}', "")
        with patch.object(v1_driver, "run_cmd", return_value=finished):
            self.assertTrue(v1_driver._hc_terminal_confirmed_gone(tid))
            self.assertFalse(v1_driver._hc_terminal_is_absent(tid))

        for stderr in ("config path not found", "service unavailable", "not found"):
            proc = subprocess.CompletedProcess([], 1, "", stderr)
            with self.subTest(stderr=stderr), patch.object(v1_driver, "run_cmd", return_value=proc):
                self.assertFalse(v1_driver._hc_terminal_confirmed_gone(tid))
                self.assertFalse(v1_driver._hc_terminal_is_absent(tid))

        plain = subprocess.CompletedProcess([], 1, "", "unknown terminal")
        with patch.object(v1_driver, "run_cmd", return_value=plain):
            self.assertTrue(v1_driver._hc_terminal_is_absent("t-plain"))

    def test_close_refuses_caller_before_any_herdr_app_call(self) -> None:
        state = {"view": "split", "caller_terminal": "t-caller", "caller_tab": "tb", "caller_pane": "p-caller"}
        worker = {"tid": "t-caller", "pane_id": "p-worker", "tab_id": "tb-worker"}
        with (
            patch.object(v1_driver, "herdr_app_ls") as app_ls,
            patch.object(v1_driver, "herdr_app_do") as app_do,
            patch.object(v1_driver, "run_cmd") as run_cmd,
        ):
            self.assertFalse(v1_driver.close_worker_window_and_terminal(state, worker))
        app_ls.assert_not_called()
        app_do.assert_not_called()
        run_cmd.assert_not_called()

    def test_on_terminal_created_fires_before_settle_and_stop_skips_launch(self) -> None:
        order: list[str] = []
        stdout = json.dumps({"address": "t-new", "first_message": {"sent": True}})

        def fake_run(cmd, **_kwargs):
            return subprocess.CompletedProcess(cmd, 0, stdout, "")

        def on_created(tid: str) -> None:
            order.append(f"created:{tid}")

        def settle(**_kwargs):
            order.append("settle")

        with tempfile.TemporaryDirectory() as td:
            job = {"name": "feat", "runner": "codex", "worktree": td, "prompt_file": str(Path(td) / "p.md")}
            with (
                patch.object(v1_driver, "_interactive_runner_command", return_value=["true"]),
                patch.object(v1_driver, "run_cmd", side_effect=fake_run),
                patch.object(v1_driver, "hc_get", return_value={"turn": 0, "state": "running"}),
                patch.object(v1_driver, "settle_startup_trust_and_prompt", side_effect=settle),
            ):
                meta = v1_driver.launch_hc_worker(
                    job, "batch123", Path(td), "go", Path(td) / "ready", "shared",
                    on_terminal_created=on_created,
                )
            self.assertEqual(meta["tid"], "t-new")
            self.assertEqual(order, ["created:t-new", "settle"])

            stop = threading.Event()
            stop.set()
            with (
                patch.object(v1_driver, "_interactive_runner_command", return_value=["true"]),
                patch.object(v1_driver, "run_cmd") as run_cmd,
            ):
                with self.assertRaises(RuntimeError):
                    v1_driver.launch_hc_worker(
                        job, "batch123", Path(td), "go", Path(td) / "ready", "shared",
                        stop_event=stop,
                    )
            run_cmd.assert_not_called()

    def test_stop_event_interrupts_settle_and_wait_single_worker(self) -> None:
        stop = threading.Event()

        def arm() -> None:
            time.sleep(0.05)
            stop.set()

        threading.Thread(target=arm, daemon=True).start()
        with (
            patch.object(v1_driver, "hc_get", return_value={"state": "running", "status": {"state": "idle"}, "turn": 0}),
            patch.object(v1_driver, "hc_read", return_value=""),
            patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")),
        ):
            started = time.monotonic()
            v1_driver.settle_startup_trust_and_prompt(
                "t-settle", "w", "prompt", True, auto_trust=False, stop_event=stop,
            )
        self.assertLess(time.monotonic() - started, 0.5)

        class _Hang:
            def __init__(self) -> None:
                self.pid = 43210
                self.returncode = None
                self.killed = False

            def poll(self):
                return self.returncode

            def wait(self, timeout=None):
                if not self.killed:
                    raise subprocess.TimeoutExpired("hc", timeout or 0.2)
                self.returncode = -15
                return self.returncode

            def send_signal(self, _sig: int) -> None:
                self.killed = True
                self.returncode = -15

        hang = _Hang()
        spawned: dict[str, object] = {}

        def fake_popen(args, **kwargs):
            spawned["args"] = list(args)
            spawned["kwargs"] = kwargs
            return hang

        def fake_killpg(pid, sig):
            self.assertEqual(pid, hang.pid)
            hang.killed = True
            hang.returncode = -int(sig)

        wait_stop = threading.Event()

        def arm_wait() -> None:
            time.sleep(0.05)
            wait_stop.set()

        threading.Thread(target=arm_wait, daemon=True).start()
        info = {"state": "running", "turn": 2, "status": {"state": "working"}}
        with tempfile.TemporaryDirectory() as td:
            with (
                patch.object(v1_driver, "hc_get", return_value=info),
                patch.object(v1_driver, "hc_read", return_value=""),
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")),
                patch.object(v1_driver.subprocess, "Popen", side_effect=fake_popen),
                patch.object(v1_driver.os, "killpg", side_effect=fake_killpg),
            ):
                started = time.monotonic()
                outcome, _info = v1_driver.wait_single_worker(
                    {"name": "w1", "runner": "codex", "tid": "t99", "round": 1, "pre_turn": 1},
                    Path(td),
                    deadline=time.time() + 30,
                    auto_trust=False,
                    stop_event=wait_stop,
                )
        self.assertEqual(outcome, "CANCELLED")
        self.assertLess(time.monotonic() - started, 1.0)
        args = spawned["args"]
        self.assertIsInstance(args, list)
        assert isinstance(args, list)
        self.assertEqual(args[args.index("--timeout") + 1], "1")
        self.assertTrue(spawned["kwargs"].get("start_new_session"))
        self.assertTrue(hang.killed)

    def test_execute_local_verification_kills_process_group_on_stop(self) -> None:
        import shlex
        import sys

        from hflow.contracts import VerifyResult
        from hflow.resources import ResourceManager

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            marker = root / "pids"
            script = root / "sleeper.py"
            script.write_text(
                "import os, pathlib, subprocess, sys, time\n"
                "child = subprocess.Popen(['sleep', '40'])\n"
                "pathlib.Path(sys.argv[1]).write_text(f'{os.getpid()}\\n{child.pid}\\n')\n"
                "time.sleep(40)\n",
                encoding="utf-8",
            )
            command = " ".join([
                shlex.quote(sys.executable), shlex.quote(str(script)), shlex.quote(str(marker)),
            ])
            stop = threading.Event()

            def watch() -> None:
                for _ in range(200):
                    if marker.is_file():
                        stop.set()
                        return
                    time.sleep(0.02)

            threading.Thread(target=watch, daemon=True).start()
            result = VerifyResult("abort", command, "abc", status="not_run")
            started = time.monotonic()
            ResourceManager._execute_local_verification(
                object(), result, command, str(root), 12, None, stop_event=stop,
            )
            elapsed = time.monotonic() - started
            self.assertEqual(result.failure_domain, "aborted")
            self.assertEqual(result.status, "error")
            self.assertLess(elapsed, 4.0)
            pids = [int(line) for line in marker.read_text(encoding="utf-8").split() if line.strip()]
            self.assertGreaterEqual(len(pids), 2)
            for pid in pids:
                gone = False
                for _ in range(30):
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        gone = True
                        break
                    except PermissionError:
                        break
                    time.sleep(0.05)
                self.assertTrue(gone, f"pid {pid} still alive")


if __name__ == "__main__":
    unittest.main()
