"""Unit tests for default hidden worker view and focus-safe placement/cleanup."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hflow import contracts, v1_driver
from hflow.contracts import ExecutionSpec
from hflow.executor import HerdrFleetWorkerExecutor
from hflow.formations import WorkerTask
from hflow.ledger import Ledger


def _sample_ls(
    *,
    caller_tid: str = "t-caller",
    caller_pane: str = "p-caller",
    caller_tab: str = "tb-caller",
    caller_space: str = "sp-main",
    extra_tabs: list[dict] | None = None,
    extra_caller_terminals: list[dict] | None = None,
) -> dict:
    caller_terms = [{"terminal": caller_tid, "pane": caller_pane}, *(extra_caller_terminals or [])]
    spaces = [
        {
            "id": caller_space,
            "name": "main",
            "tabs": [
                {"id": caller_tab, "name": "coord", "terminals": caller_terms},
                *(extra_tabs or []),
            ],
        },
        {
            "id": "sp-other",
            "name": "other",
            "tabs": [
                {
                    "id": "tb-other",
                    "name": "editor",
                    "terminals": [{"terminal": "t-other", "pane": "p-other"}],
                }
            ],
        },
    ]
    return {"spaces": spaces}


class WorkerViewFocusTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-hflow-view-focus-")
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.hflow_home = self.root / "hflow-home"
        self.hflow_home.mkdir(parents=True, exist_ok=True)
        self.repo = self.root / "repo"
        self.repo.mkdir(parents=True, exist_ok=True)
        self._env_patch = patch.dict(
            os.environ,
            {
                "HFLOW_HOME": str(self.hflow_home),
                "HFLOW_LEDGER_DB": str(self.root / "ledger.db"),
                "HFLOW_WORKER": "",
            },
            clear=False,
        )
        self._env_patch.start()
        self.addCleanup(self._env_patch.stop)
        os.environ.pop("HFLOW_VIEW", None)
        self.addCleanup(lambda: os.environ.pop("HFLOW_VIEW", None))

    def _write_config(self, payload: dict) -> None:
        (self.hflow_home / "config.json").write_text(
            json.dumps(payload, ensure_ascii=False),
            encoding="utf-8",
        )

    def _spawn_args(self, *, view: str = "auto", job_count: int = 1, batch: str = "b-view") -> SimpleNamespace:
        jobs = []
        for idx in range(job_count):
            prompt = self.root / f"prompt-{idx}.md"
            prompt.write_text(f"task {idx}\n", encoding="utf-8")
            jobs.append([f"w{idx}", "mock", str(prompt)])
        return SimpleNamespace(
            batch=batch,
            isolation="shared",
            view=view,
            copy_dirty=False,
            no_auto_trust=True,
            wait=False,
            timeout=60,
            verify=None,
            no_verify=False,
            no_viz=True,
            heartbeat=30,
            no_auto_nudge=False,
            idle_nudge=30,
            idle_settle=45,
            job=jobs,
            paths=None,
        )

    # ------------------------------------------------------------------
    # herdr_app_status & _restore_user_focus
    # ------------------------------------------------------------------

    def test_herdr_app_status_parses_json_dict_and_handles_failures(self) -> None:
        payload = {"space": "sp-1", "tab": "tb-1", "focused_pane": "p-1"}
        with patch.object(v1_driver, "herdr_app_bin", return_value="herdr-app"), \
                patch.object(
                    v1_driver,
                    "run_cmd",
                    return_value=subprocess.CompletedProcess(["herdr-app", "status"], 0, json.dumps(payload), ""),
                ) as run_cmd:
            self.assertEqual(v1_driver.herdr_app_status(), payload)
            run_cmd.assert_called_once_with(["herdr-app", "status"])

        for bad_res in (
            subprocess.CompletedProcess(["herdr-app", "status"], 1, "", "err"),
            subprocess.CompletedProcess(["herdr-app", "status"], 0, "", ""),
            subprocess.CompletedProcess(["herdr-app", "status"], 0, "not-json", ""),
            subprocess.CompletedProcess(["herdr-app", "status"], 0, "[1, 2]", ""),
        ):
            with patch.object(v1_driver, "run_cmd", return_value=bad_res):
                self.assertIsNone(v1_driver.herdr_app_status())

        with patch.object(v1_driver, "run_cmd", side_effect=FileNotFoundError("no herdr-app")):
            self.assertIsNone(v1_driver.herdr_app_status())

    def test_restore_user_focus_priority_and_fallbacks(self) -> None:
        caller_loc = {"space_id": "sp-main", "tab_id": "tb-caller", "pane_id": "p-caller"}

        # 1. focused_pane takes top priority
        calls: list[tuple[str, dict]] = []
        with patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: calls.append((op, p))):
            v1_driver._restore_user_focus(
                {"space": "sp-other", "tab": "tb-other", "focused_pane": "p-other"},
                caller_loc,
                fallback_tab="tb-fb",
                fallback_pane="p-fb",
            )
        self.assertEqual(calls, [("pane.focus", {"pane": "p-other"})])

        # 2. tab when focused_pane is missing/empty
        calls.clear()
        with patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: calls.append((op, p))):
            v1_driver._restore_user_focus(
                {"space": "sp-other", "tab": "tb-mod", "focused_pane": ""},
                caller_loc,
            )
        self.assertEqual(calls, [("tab.select", {"id": "tb-mod"})])

        # 3. space when both focused_pane and tab are missing/empty
        calls.clear()
        with patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: calls.append((op, p))):
            v1_driver._restore_user_focus(
                {"space": "sp-other", "tab": None, "focused_pane": None},
                caller_loc,
            )
        self.assertEqual(calls, [("space.select", {"id": "sp-other"})])

        # 4. fallback to caller_loc when prev_status is None or empty
        for empty_status in (None, {}):
            calls.clear()
            with patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: calls.append((op, p))):
                v1_driver._restore_user_focus(empty_status, caller_loc)
            self.assertEqual(calls, [("pane.focus", {"pane": "p-caller"})])

        # 5. fallback_pane / fallback_tab when caller_loc is None
        calls.clear()
        with patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: calls.append((op, p))):
            v1_driver._restore_user_focus(None, None, fallback_tab="tb-only")
        self.assertEqual(calls, [("tab.select", {"id": "tb-only"})])

        calls.clear()
        with patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: calls.append((op, p))):
            v1_driver._restore_user_focus({}, None, fallback_tab="tb-fb", fallback_pane="p-fb")
        self.assertEqual(calls, [("pane.focus", {"pane": "p-fb"})])

        # 6. no-op when everything is empty
        calls.clear()
        with patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: calls.append((op, p))):
            v1_driver._restore_user_focus(None, None)
        self.assertEqual(calls, [])

    # ------------------------------------------------------------------
    # v1_driver cmd_spawn view resolution & parser
    # ------------------------------------------------------------------

    def test_spawn_parser_view_options_and_help(self) -> None:
        parser = v1_driver.build_parser()
        args = parser.parse_args(["spawn", "-j", "w1", "mock", "p.md"])
        self.assertEqual(args.view, "auto")
        help_buf = io.StringIO()
        sub_actions = [a for a in parser._actions if hasattr(a, "choices") and isinstance(a.choices, dict)]
        spawn_parser = sub_actions[0].choices["spawn"]
        spawn_parser.print_help(help_buf)
        help_text = help_buf.getvalue()
        self.assertIn("hidden", help_text)
        self.assertIn("不抢焦点", help_text)
        for opt in contracts.WORKER_VIEW_OPTIONS:
            parsed = parser.parse_args(["spawn", "--view", opt, "-j", "w1", "mock", "p.md"])
            self.assertEqual(parsed.view, opt)

    def test_cmd_spawn_default_auto_resolves_hidden_with_zero_herdr_app_calls(self) -> None:
        saved: dict = {}
        state_root = self.root / "state"

        def fake_save(repo_root: str, bid: str, st: dict) -> None:
            saved["state"] = st

        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}), \
                patch.object(v1_driver, "git_root", return_value=str(self.repo)), \
                patch.object(v1_driver, "git_head_sha", return_value="a" * 40), \
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "main\n", "")), \
                patch.object(v1_driver, "state_root_for_repo", return_value=state_root), \
                patch.object(v1_driver, "snapshot_dirty_hashes", return_value={}), \
                patch.object(
                    v1_driver,
                    "launch_hc_worker",
                    side_effect=lambda j, *_a, **_kw: {"tid": f"t-{j['name']}", "hc_name": j["name"], "pre_turn": 0},
                ), \
                patch.object(v1_driver, "save_state", side_effect=fake_save), \
                patch.object(v1_driver, "herdr_app_ls") as app_ls, \
                patch.object(v1_driver, "herdr_app_status") as app_status, \
                patch.object(v1_driver, "herdr_app_do") as app_do, \
                patch("sys.stdout", new=io.StringIO()):
            # Even with 10 workers, auto defaults to hidden (no auto-tabs focus theft)
            rc = v1_driver.cmd_spawn(self._spawn_args(view="auto", job_count=10, batch="b-hidden-10"))

        self.assertEqual(rc, 0)
        self.assertEqual(saved["state"]["view"], "hidden")
        app_ls.assert_not_called()
        app_status.assert_not_called()
        app_do.assert_not_called()

    def test_cmd_spawn_respects_config_and_env_view_overrides(self) -> None:
        state_root = self.root / "state-ov"
        recorded_views: list[str] = []

        def fake_save(_repo_root: str, _bid: str, st: dict) -> None:
            recorded_views.append(st["view"])

        self._write_config({"default_view": "tabs"})
        with patch.object(v1_driver, "git_root", return_value=str(self.repo)), \
                patch.object(v1_driver, "git_head_sha", return_value="b" * 40), \
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "main\n", "")), \
                patch.object(v1_driver, "state_root_for_repo", return_value=state_root), \
                patch.object(v1_driver, "snapshot_dirty_hashes", return_value={}), \
                patch.object(v1_driver, "launch_hc_worker", return_value={"tid": "t1", "hc_name": "w0", "pre_turn": 0}), \
                patch.object(v1_driver, "place_windows"), \
                patch.object(v1_driver, "save_state", side_effect=fake_save), \
                patch("sys.stdout", new=io.StringIO()):
            # config.json default_view=tabs
            self.assertEqual(v1_driver.cmd_spawn(self._spawn_args(view="auto", batch="b-cfg")), 0)
            # HFLOW_VIEW env overrides config.json
            with patch.dict(os.environ, {"HFLOW_VIEW": "split"}):
                self.assertEqual(v1_driver.cmd_spawn(self._spawn_args(view="auto", batch="b-env")), 0)
                # Explicit --view hidden overrides HFLOW_VIEW and config.json
                self.assertEqual(v1_driver.cmd_spawn(self._spawn_args(view="hidden", batch="b-explicit")), 0)

        self.assertEqual(recorded_views, ["tabs", "split", "hidden"])

    # ------------------------------------------------------------------
    # HerdrFleetWorkerExecutor view inheritance, resolution & hidden cleanup
    # ------------------------------------------------------------------

    def test_executor_init_defaults_to_spec_view_or_auto(self) -> None:
        ledger = Ledger(self.root / "ledger.db")
        spec_default = ExecutionSpec("t1", "p", str(self.repo), "Title", "Desc", run_id="r1")
        spec_split = ExecutionSpec("t2", "p", str(self.repo), "Title", "Desc", run_id="r2", view="split")
        self.assertEqual(HerdrFleetWorkerExecutor(spec_default, ledger=ledger).view, "auto")
        self.assertEqual(HerdrFleetWorkerExecutor(spec_split, ledger=ledger).view, "split")
        self.assertEqual(HerdrFleetWorkerExecutor(spec_split, ledger=ledger, view="tabs").view, "tabs")
        self.assertEqual(HerdrFleetWorkerExecutor(spec_split, ledger=ledger, view="hidden").view, "hidden")

        # Legacy spec object without a `view` attribute falls back to 'auto'
        legacy_spec = SimpleNamespace(
            isolation="auto",
            fleet=SimpleNamespace(git_hub_host="", git_hub_base="~/hflow-git-hub"),
        )
        self.assertEqual(HerdrFleetWorkerExecutor(legacy_spec, ledger=ledger).view, "auto")

    def test_executor_spawn_herdr_default_hidden_zero_herdr_app_calls_and_cleanup(self) -> None:
        ledger = Ledger(self.root / "ledger.db")
        spec = ExecutionSpec("t1", "p", str(self.repo), "Title", "Desc", run_id="r-hidden")
        executor = HerdrFleetWorkerExecutor(spec, ledger=ledger)
        task = WorkerTask(name="w1", runner="mock", work_dir=str(self.repo), run_id="r-hidden", task_id="t1", attempt_id="a1")
        hc_cmds: list[list[str]] = []

        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}), \
                patch.object(v1_driver, "launch_hc_worker", return_value={"tid": "t-w1", "hc_name": "w1", "pre_turn": 0}), \
                patch.object(v1_driver, "herdr_app_ls") as app_ls, \
                patch.object(v1_driver, "herdr_app_status") as app_status, \
                patch.object(v1_driver, "herdr_app_do") as app_do, \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch.object(
                    v1_driver,
                    "run_cmd",
                    side_effect=lambda cmd, **_kw: (hc_cmds.append(list(cmd)), subprocess.CompletedProcess(cmd, 0, "", ""))[1],
                ), \
                patch.object(executor, "_archive_worker_log", return_value=""):
            handle = executor.spawn_worker(task)
            group = executor._groups[("r-hidden", "worker")]
            self.assertEqual(group["view"], "hidden")
            self.assertEqual(handle["tid"], "t-w1")
            res = executor.cleanup_workers()

        self.assertTrue(res["ok"], res)
        app_ls.assert_not_called()
        app_status.assert_not_called()
        app_do.assert_not_called()
        self.assertEqual(hc_cmds, [["hc", "kill", "t-w1"], ["hc", "rm", "t-w1"]])

    def test_executor_spawn_herdr_respects_env_config_and_spec_overrides(self) -> None:
        ledger = Ledger(self.root / "ledger.db")

        # 1. config.json default_view=tabs
        self._write_config({"default_view": "tabs"})
        spec_auto = ExecutionSpec("t1", "p", str(self.repo), "Title", "Desc", run_id="r-cfg")
        exec_cfg = HerdrFleetWorkerExecutor(spec_auto, ledger=ledger)
        task_cfg = WorkerTask(name="w1", runner="mock", work_dir=str(self.repo), run_id="r-cfg", task_id="t1", attempt_id="a1")
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller"}), \
                patch.object(v1_driver, "launch_hc_worker", return_value={"tid": "t-cfg", "hc_name": "w1", "pre_turn": 0}), \
                patch.object(v1_driver, "place_worker_windows") as place_cfg:
            exec_cfg.spawn_worker(task_cfg)
        self.assertEqual(place_cfg.call_args.args[0]["view"], "tabs")

        # 2. HFLOW_VIEW=split overrides config.json
        spec_env = ExecutionSpec("t2", "p", str(self.repo), "Title", "Desc", run_id="r-env")
        exec_env = HerdrFleetWorkerExecutor(spec_env, ledger=ledger)
        task_env = WorkerTask(name="w2", runner="mock", work_dir=str(self.repo), run_id="r-env", task_id="t2", attempt_id="a2")
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller", "HFLOW_VIEW": "split"}), \
                patch.object(v1_driver, "launch_hc_worker", return_value={"tid": "t-env", "hc_name": "w2", "pre_turn": 0}), \
                patch.object(v1_driver, "place_worker_windows") as place_env:
            exec_env.spawn_worker(task_env)
        self.assertEqual(place_env.call_args.args[0]["view"], "split")

        # 3. Explicit spec.view=split overrides HFLOW_VIEW=hidden
        spec_explicit = ExecutionSpec("t3", "p", str(self.repo), "Title", "Desc", run_id="r-exp", view="split")
        exec_exp = HerdrFleetWorkerExecutor(spec_explicit, ledger=ledger)
        task_exp = WorkerTask(name="w3", runner="mock", work_dir=str(self.repo), run_id="r-exp", task_id="t3", attempt_id="a3")
        with patch.dict(os.environ, {"HC_TERMINAL_ID": "t-caller", "HFLOW_VIEW": "hidden"}), \
                patch.object(v1_driver, "launch_hc_worker", return_value={"tid": "t-exp", "hc_name": "w3", "pre_turn": 0}), \
                patch.object(v1_driver, "place_worker_windows") as place_exp:
            exec_exp.spawn_worker(task_exp)
        self.assertEqual(place_exp.call_args.args[0]["view"], "split")

    # ------------------------------------------------------------------
    # place_worker_windows: hidden zero-calls & cross-Space focus restore
    # ------------------------------------------------------------------

    def test_place_worker_windows_hidden_and_empty_make_zero_herdr_app_calls(self) -> None:
        workers = [{"name": "w1", "runner": "claude", "tid": "t1", "pane_id": None, "tab_id": None}]
        with patch.object(v1_driver, "herdr_app_ls") as app_ls, \
                patch.object(v1_driver, "herdr_app_status") as app_status, \
                patch.object(v1_driver, "herdr_app_do") as app_do, \
                patch.object(v1_driver, "keep_terminal_with_retry") as keep:
            v1_driver.place_worker_windows({"view": "hidden", "caller_terminal": "t-caller", "workers": workers}, workers)
            v1_driver.place_worker_windows({"view": "split", "caller_terminal": "t-caller", "workers": []}, [])
            v1_driver.place_worker_windows({"view": "tabs", "caller_terminal": "t-caller", "workers": []}, [])
        app_ls.assert_not_called()
        app_status.assert_not_called()
        app_do.assert_not_called()
        keep.assert_not_called()

    def test_place_worker_windows_split_captures_and_restores_cross_space_focus(self) -> None:
        workers = [
            {"name": "w1", "runner": "codex", "tid": "t-w1", "pane_id": None, "tab_id": None},
            {"name": "w2", "runner": "claude", "tid": "t-w2", "pane_id": None, "tab_id": None},
        ]
        state = {"view": "split", "caller_terminal": "t-caller", "workers": workers}
        events: list[tuple] = []

        def fake_status() -> dict:
            events.append(("status",))
            return {"space": "sp-other", "tab": "tb-other", "focused_pane": "p-other"}

        def fake_do(cmd: str, payload: dict):
            events.append(("do", cmd, dict(payload)))
            return True, {}

        def fake_keep(tid: str, place: str, retries: int = 15, delay: float = 0.12):
            events.append(("keep", tid, place))
            return True, {"pane": f"pane-{tid}"}

        with patch.object(v1_driver, "herdr_app_ls", return_value=_sample_ls()), \
                patch.object(v1_driver, "herdr_app_status", side_effect=fake_status), \
                patch.object(v1_driver, "herdr_app_do", side_effect=fake_do), \
                patch.object(v1_driver, "keep_terminal_with_retry", side_effect=fake_keep):
            v1_driver.place_worker_windows(state, workers)

        # status MUST be captured before any pane.focus / tab.select / terminal.keep
        self.assertEqual(events[0], ("status",))
        # Final call MUST restore user's real cross-Space focused_pane, NOT caller's pane
        self.assertEqual(events[-1], ("do", "pane.focus", {"pane": "p-other"}))
        self.assertEqual(workers[0]["pane_id"], "pane-t-w1")
        self.assertEqual(workers[1]["pane_id"], "pane-t-w2")

    def test_place_worker_windows_tabs_captures_and_restores_cross_space_focus(self) -> None:
        workers = [{"name": "w1", "runner": "grok", "tid": "t-w1", "pane_id": None, "tab_id": None}]
        state = {"view": "tabs", "caller_terminal": "t-caller", "workers": workers}
        events: list[tuple] = []

        def fake_status() -> dict:
            events.append(("status",))
            return {"space": "sp-other", "tab": "tb-other", "focused_pane": "p-other"}

        def fake_do(cmd: str, payload: dict):
            events.append(("do", cmd, dict(payload)))
            return True, {}

        def fake_keep(tid: str, place: str, retries: int = 15, delay: float = 0.12):
            events.append(("keep", tid, place))
            return True, {}

        with patch.object(v1_driver, "herdr_app_ls", return_value=_sample_ls()), \
                patch.object(v1_driver, "herdr_app_status", side_effect=fake_status), \
                patch.object(v1_driver, "herdr_app_do", side_effect=fake_do), \
                patch.object(v1_driver, "keep_terminal_with_retry", side_effect=fake_keep), \
                patch.object(
                    v1_driver,
                    "wait_terminal_in_ls",
                    return_value={"space_id": "sp-main", "tab_id": "tb-w1", "pane_id": "p-w1"},
                ), \
                patch.object(v1_driver.time, "sleep"):
            v1_driver.place_worker_windows(state, workers)

        self.assertEqual(events[0], ("status",))
        self.assertEqual(events[1], ("do", "tab.select", {"id": "tb-caller"}))
        self.assertEqual(events[2], ("keep", "t-w1", "tab"))
        self.assertEqual(events[-1], ("do", "pane.focus", {"pane": "p-other"}))
        self.assertEqual(workers[0]["tab_id"], "tb-w1")
        self.assertEqual(workers[0]["pane_id"], "p-w1")

    def test_place_worker_windows_falls_back_to_caller_when_status_unavailable(self) -> None:
        workers = [{"name": "w1", "runner": "codex", "tid": "t-w1", "pane_id": None, "tab_id": None}]
        state = {"view": "split", "caller_terminal": "t-caller", "workers": workers}
        do_calls: list[tuple[str, dict]] = []

        with patch.object(v1_driver, "herdr_app_ls", return_value=_sample_ls()), \
                patch.object(v1_driver, "herdr_app_status", return_value=None), \
                patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: (do_calls.append((op, p)), (True, {}))[1]), \
                patch.object(v1_driver, "keep_terminal_with_retry", return_value=(True, {"pane": "p-w1"})):
            v1_driver.place_worker_windows(state, workers)

        self.assertEqual(do_calls[-1], ("pane.focus", {"pane": "p-caller"}))

    # ------------------------------------------------------------------
    # close_worker_window_and_terminal in hidden vs visible modes
    # ------------------------------------------------------------------

    def test_close_worker_window_skips_herdr_app_ls_in_hidden_mode(self) -> None:
        cmds: list[list[str]] = []
        state = {"view": "hidden", "caller_terminal": "t-caller"}
        worker = {"tid": "t-w1", "pane_id": None, "tab_id": None}

        with patch.object(v1_driver, "herdr_app_ls") as app_ls, \
                patch.object(v1_driver, "herdr_app_do") as app_do, \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch.object(v1_driver, "run_cmd", side_effect=lambda cmd, **_kw: cmds.append(list(cmd))):
            v1_driver.close_worker_window_and_terminal(state, worker)
            # Never kills caller terminal even in hidden mode
            v1_driver.close_worker_window_and_terminal(state, {"tid": "t-caller"})

        app_ls.assert_not_called()
        app_do.assert_not_called()
        self.assertEqual(cmds, [["hc", "kill", "t-w1"], ["hc", "rm", "t-w1"]])

    def test_close_worker_window_hidden_returns_false_if_kill_fails_and_live(self) -> None:
        state = {"view": "hidden", "caller_terminal": "t-caller"}
        worker = {"tid": "t-w1", "pane_id": None, "tab_id": None}

        def fake_run(cmd, **_kw):
            return subprocess.CompletedProcess(cmd, 1, "", "kill refused")

        with patch.object(v1_driver, "herdr_app_ls") as app_ls, \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch.object(v1_driver, "run_cmd", side_effect=fake_run), \
                patch.object(v1_driver, "_hc_terminal_confirmed_gone", return_value=False):
            ok = v1_driver.close_worker_window_and_terminal(state, worker)

        self.assertFalse(ok)
        app_ls.assert_not_called()

    def test_close_worker_window_still_closes_pane_if_hidden_worker_has_pane_id(self) -> None:
        ls_data = _sample_ls(extra_caller_terminals=[{"terminal": "t-w1", "pane": "p-w1"}])
        app_calls: list[tuple[str, dict]] = []
        cmds: list[list[str]] = []
        state = {"view": "hidden", "caller_terminal": "t-caller"}
        worker = {"tid": "t-w1", "pane_id": "p-w1", "tab_id": None}

        with patch.object(v1_driver, "herdr_app_ls", return_value=ls_data) as app_ls, \
                patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: app_calls.append((op, p))), \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch.object(v1_driver, "run_cmd", side_effect=lambda cmd, **_kw: cmds.append(list(cmd))):
            v1_driver.close_worker_window_and_terminal(state, worker)

        app_ls.assert_called_once()
        self.assertEqual(app_calls, [("pane.close", {"pane": "p-w1"})])
        self.assertEqual(cmds, [["hc", "kill", "t-w1"], ["hc", "rm", "t-w1"]])

    # ------------------------------------------------------------------
    # close_batch: hidden zero-calls & focus-safe split/tabs cleanup
    # ------------------------------------------------------------------

    def test_close_batch_hidden_skips_all_herdr_app_calls(self) -> None:
        state = {
            "batch_id": "b-hidden",
            "repo_root": str(self.repo),
            "isolation": "shared",
            "view": "hidden",
            "caller_tab": "tb-caller",
            "caller_pane": "p-caller",
            "no_viz": True,
            "workers": [{"name": "w1", "tid": "t-w1", "worktree": str(self.repo), "branch": None}],
        }
        cmds: list[list[str]] = []

        with patch.object(v1_driver, "herdr_app_ls") as app_ls, \
                patch.object(v1_driver, "herdr_app_status") as app_status, \
                patch.object(v1_driver, "herdr_app_do") as app_do, \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch.object(v1_driver, "run_cmd", side_effect=lambda cmd, **_kw: cmds.append(list(cmd))), \
                patch.object(v1_driver, "save_state") as save_state, \
                patch("sys.stdout", new=io.StringIO()):
            v1_driver.close_batch(str(self.repo), "b-hidden", state)

        app_ls.assert_not_called()
        app_status.assert_not_called()
        app_do.assert_not_called()
        self.assertEqual(cmds, [["hc", "kill", "t-w1"], ["hc", "rm", "t-w1"]])
        self.assertTrue(state["closed"])
        save_state.assert_called_once()

    def test_close_batch_split_does_not_yank_focus_from_another_space(self) -> None:
        ls_data = _sample_ls(extra_caller_terminals=[{"terminal": "t-w1", "pane": "p-w1"}])
        state = {
            "batch_id": "b-split",
            "repo_root": str(self.repo),
            "isolation": "shared",
            "view": "split",
            "caller_tab": "tb-caller",
            "caller_pane": "p-caller",
            "no_viz": True,
            "workers": [{"name": "w1", "tid": "t-w1", "pane_id": "p-w1", "worktree": str(self.repo), "branch": None}],
        }
        app_calls: list[tuple[str, dict]] = []

        with patch.object(v1_driver, "herdr_app_ls", return_value=ls_data), \
                patch.object(
                    v1_driver,
                    "herdr_app_status",
                    return_value={"space": "sp-other", "tab": "tb-other", "focused_pane": "p-other"},
                ), \
                patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: app_calls.append((op, p))), \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")), \
                patch.object(v1_driver, "save_state"), \
                patch("sys.stdout", new=io.StringIO()):
            v1_driver.close_batch(str(self.repo), "b-split", state)

        self.assertEqual(app_calls, [("pane.close", {"pane": "p-w1"})])

    def test_close_batch_split_refocuses_caller_only_when_user_on_closed_worker_pane(self) -> None:
        ls_data = _sample_ls(extra_caller_terminals=[{"terminal": "t-w1", "pane": "p-w1"}])
        state = {
            "batch_id": "b-split-focus",
            "repo_root": str(self.repo),
            "isolation": "shared",
            "view": "split",
            "caller_tab": "tb-caller",
            "caller_pane": "p-caller",
            "no_viz": True,
            "workers": [{"name": "w1", "tid": "t-w1", "pane_id": "p-w1", "worktree": str(self.repo), "branch": None}],
        }
        app_calls: list[tuple[str, dict]] = []

        with patch.object(v1_driver, "herdr_app_ls", return_value=ls_data), \
                patch.object(
                    v1_driver,
                    "herdr_app_status",
                    return_value={"space": "sp-main", "tab": "tb-caller", "focused_pane": "p-w1"},
                ), \
                patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: app_calls.append((op, p))), \
                patch.object(v1_driver, "hc_bin", return_value="hc"), \
                patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")), \
                patch.object(v1_driver, "save_state"), \
                patch("sys.stdout", new=io.StringIO()):
            v1_driver.close_batch(str(self.repo), "b-split-focus", state)

        self.assertEqual(
            app_calls,
            [
                ("pane.close", {"pane": "p-w1"}),
                ("tab.select", {"id": "tb-caller"}),
                ("pane.focus", {"pane": "p-caller"}),
            ],
        )

    def test_close_batch_tabs_focus_behavior(self) -> None:
        ls_data = _sample_ls(
            extra_tabs=[
                {"id": "tb-w1", "name": "worker-1", "terminals": [{"terminal": "t-w1", "pane": "p-w1"}]}
            ]
        )

        def run_close(prev_status: dict | None) -> list[tuple[str, dict]]:
            state = {
                "batch_id": "b-tabs",
                "repo_root": str(self.repo),
                "isolation": "shared",
                "view": "tabs",
                "caller_tab": "tb-caller",
                "caller_pane": "p-caller",
                "no_viz": True,
                "workers": [
                    {
                        "name": "w1",
                        "tid": "t-w1",
                        "tab_id": "tb-w1",
                        "pane_id": "p-w1",
                        "worktree": str(self.repo),
                        "branch": None,
                    }
                ],
            }
            calls: list[tuple[str, dict]] = []
            with patch.object(v1_driver, "herdr_app_ls", return_value=ls_data), \
                    patch.object(v1_driver, "herdr_app_status", return_value=prev_status), \
                    patch.object(v1_driver, "herdr_app_do", side_effect=lambda op, p: calls.append((op, p))), \
                    patch.object(v1_driver, "hc_bin", return_value="hc"), \
                    patch.object(v1_driver, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "", "")), \
                    patch.object(v1_driver, "save_state"), \
                    patch("sys.stdout", new=io.StringIO()):
                v1_driver.close_batch(str(self.repo), "b-tabs", state)
            return calls

        # User in another Space -> NEVER yank focus
        self.assertEqual(
            run_close({"space": "sp-other", "tab": "tb-other", "focused_pane": "p-other"}),
            [("tab.close", {"id": "tb-w1", "confirmed": True})],
        )
        # User on the closed worker tab -> refocus caller
        self.assertEqual(
            run_close({"space": "sp-main", "tab": "tb-w1", "focused_pane": ""}),
            [
                ("tab.close", {"id": "tb-w1", "confirmed": True}),
                ("tab.select", {"id": "tb-caller"}),
                ("pane.focus", {"pane": "p-caller"}),
            ],
        )
        # Status unavailable (None) -> fallback to refocus caller
        self.assertEqual(
            run_close(None),
            [
                ("tab.close", {"id": "tb-w1", "confirmed": True}),
                ("tab.select", {"id": "tb-caller"}),
                ("pane.focus", {"pane": "p-caller"}),
            ],
        )


if __name__ == "__main__":
    unittest.main()
