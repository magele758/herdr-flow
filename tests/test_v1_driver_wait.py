"""Tests for v1_driver live status and hc:done without ready_file wait handling."""

from __future__ import annotations

import subprocess
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from hflow import v1_driver


class FakeClock:
    def __init__(self, start: float = 1000.0):
        self.now = start

    def time(self) -> float:
        return self.now

    def sleep(self, secs: float) -> None:
        self.now += max(0.05, float(secs))


class V1DriverWaitTests(unittest.TestCase):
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
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td}):
            with patch.object(v1_driver, "effective_cursor_tier_models", wraps=v1_driver.effective_cursor_tier_models):
                self.assertEqual(v1_driver.resolve_cursor_model("cursor-mid", unified=False), "grok-4.7-xhigh")
                self.assertEqual(v1_driver.resolve_cursor_model("cursor-mid", unified=True), "grok-4.7@500k")

    def test_normalize_runner_supports_omp_glm_codex_and_grok_explicit_models(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td}):
            self.assertEqual(v1_driver.normalize_runner("omp-glm"), "omp:zai-org/GLM-5.3")
            self.assertEqual(v1_driver.normalize_runner("codex:gpt-5.4"), "codex:gpt-5.4")
            self.assertEqual(v1_driver.normalize_runner("grok:grok-4.7@500k"), "grok:grok-4.7@500k")
            for blocked in ("grok:grok-4.7-build-fast@500k", "grok:kimi-k3-1"):
                with self.subTest(blocked=blocked), self.assertRaises(SystemExit):
                    v1_driver.normalize_runner(blocked)
            self.assertEqual(v1_driver.runner_bin("codex:gpt-5.4"), "codex")
            self.assertEqual(v1_driver.runner_bin("grok:grok-4.7@500k"), "grok")

    def test_interactive_agy_prompt_is_attached_to_i_flag(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td}):
            cmd = v1_driver._interactive_runner_command("agy", "--leading-dash-task", Path(td), td)
            self.assertEqual(cmd[-1], "-i=--leading-dash-task")
            self.assertNotIn("-i", cmd)
            self.assertNotIn("--leading-dash-task", cmd)

    def test_interactive_grok_command_is_locked_to_model_and_effort(self) -> None:
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td}):
            for runner in ("grok", "grok:grok-4.7@500k"):
                with self.subTest(runner=runner):
                    cmd = v1_driver._interactive_runner_command(runner, "go", Path(td), td)
                    self.assertEqual(cmd[cmd.index("--model") + 1], "grok-4.7@500k")
                    self.assertEqual(cmd[cmd.index("--reasoning-effort") + 1], "xhigh")
            with self.assertRaises(ValueError):
                v1_driver._interactive_runner_command("grok:grok-4.7-build-fast@500k", "go", Path(td), td)

    def test_unified_cursor_interactive_reasoning_effort_follows_binary_help(self) -> None:
        cases = (
            ("--reasoning-effort <effort>", True),
            ("--reasoning-effort-extra <effort>", False),
            ("", False),
        )
        self.addCleanup(v1_driver.cursor_agent_is_unified.cache_clear)
        self.addCleanup(v1_driver.cursor_agent_supports_reasoning_effort.cache_clear)
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"HFLOW_HOME": td}):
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


if __name__ == "__main__":
    unittest.main()
