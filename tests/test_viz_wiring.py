"""Exercise the visualization CLI and execution lifecycle entry points."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, call, patch

from hflow import cli, graph, v1_driver, viz_auto, viz_web
from hflow.contracts import BoardTask, ExecutionSpec, TaskBoard
from hflow.formations import FormationOrchestrator
from hflow.ledger import Ledger


class VizWiringTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.db = self.root / "ledger.db"
        env = patch.dict(os.environ, {"HOME": str(self.root), "HFLOW_LEDGER_DB": str(self.db)})
        env.start()
        self.addCleanup(env.stop)
        for key in ("HFLOW_WORKER", "HFLOW_VIZ", "HC_TERMINAL_ID"):
            os.environ.pop(key, None)

    def invoke(self, *args, code=0):
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            actual = cli.main(["-C", str(self.repo), *args])
        self.assertEqual(actual, code, err.getvalue())
        return out.getvalue(), err.getvalue()

    def add_run(self, run_id="v3"):
        ledger = Ledger(self.db)
        spec = ExecutionSpec("task", "project", str(self.repo), "Visible Run", "Test layout")
        ledger.create_run(spec, run_id=run_id, base_sha="abc")
        for number in range(3):
            ledger.append_event(run_id, "note.added", "coordinator", payload={"number": number})
        return ledger

    def add_batch(self):
        v1_driver.save_state(str(self.repo), "v1", {
            "batch_id": "v1", "repo_root": str(self.repo), "workers": [],
        })

    def test_graph_scopes_latest_index_and_read_only_fallback(self):
        data, _ = self.invoke("graph", "--json")
        self.assertEqual(json.loads(data)["scope"], {"kind": "repo", "id": str(self.repo)})
        self.assertFalse(self.db.exists())
        self.assertFalse((self.root / ".herdr").exists())

        self.add_batch()
        data, _ = self.invoke("graph", "--json")
        self.assertEqual(json.loads(data)["scope"], {"kind": "batch", "id": "v1"})
        self.add_run("older")
        self.add_run()
        data, _ = self.invoke("graph", "--json")
        self.assertEqual(json.loads(data)["scope"], {"kind": "run", "id": "v3"})

        scopes = [(("--run", "older"), "run", "older"), (("--batch", "v1"), "batch", "v1"),
                  (("--repo", str(self.repo)), "repo", str(self.repo))]
        original = self.db.read_bytes()
        for args, kind, scope_id in scopes:
            with self.subTest(args=args):
                data, _ = self.invoke("graph", *args, "--format", "json")
                self.assertEqual(json.loads(data)["scope"], {"kind": kind, "id": scope_id})
        data, _ = self.invoke("graph", "--repo", str(self.repo), "--index")
        self.assertEqual([row["id"] for row in json.loads(data)["items"]], ["v3", "older", "v1"])
        self.assertEqual(self.db.read_bytes(), original)
        self.assertFalse(graph.default_viz_dir(self.db).exists())

    def test_graph_formats_and_conditionals(self):
        self.add_run()
        for fmt in ("unicode", "ascii", "mermaid", "html"):
            with self.subTest(format=fmt):
                out, _ = self.invoke("graph", "--run", "v3", "--format", fmt, "--width", "80")
                self.assertIn("Visible Run", out)
                if fmt == "ascii":
                    self.assertTrue(out.isascii())
                elif fmt == "mermaid":
                    self.assertIn("flowchart", out)
                elif fmt == "html":
                    self.assertTrue(out.lower().startswith("<!doctype html>"))
                    self.assertNotIn('id="live-script"', out)

        out, _ = self.invoke("graph", "--json", "--no-lineage")
        revision = json.loads(out)["revision"]
        out, _ = self.invoke("graph", "--run", "v3", "--json", "--if-revision", revision)
        self.assertTrue(json.loads(out)["unchanged"])
        self.assertNotIn("nodes", json.loads(out))
        with patch.object(graph, "build_run_graph", wraps=graph.build_run_graph) as build:
            self.invoke("graph", "--run", "v3", "--no-lineage", "--json")
        build.assert_called_once_with(self.db, "v3", include_lineage=False, live=False, if_revision=None)

    def test_graph_event_page_and_invalid_selector_combinations(self):
        self.add_run()
        out, _ = self.invoke("graph", "--run", "v3", "--after-seq", "0", "--through-seq", "2", "--limit", "1")
        page = json.loads(out)
        self.assertEqual([event["seq"] for event in page["events"]], [1])
        self.assertEqual(page["high_watermark"], 2)
        self.assertTrue(page["has_more"])
        for args in [("--after-seq", "0"), ("--run", "v3", "--batch", "v1"),
                     ("--run", "v3", "--limit", "1"), ("--pipe", "x"), ("--parent-run", "v3")]:
            with self.subTest(args=args):
                out, _ = self.invoke("graph", *args, code=2)
                self.assertEqual(out, "")

    def test_watch_non_tty_and_ui_arguments(self):
        self.add_run()
        with patch.object(cli.sys, "stdin", StringIO()):
            out, err = self.invoke("watch", "--run", "v3", "--interval", "0.05")
        self.assertIn("Visible Run", out)
        self.assertIn("interactive terminal", err)
        with patch.object(viz_web, "serve_viz_ui", return_value=0) as serve:
            self.invoke("ui", "--batch", "v1", "--repo", str(self.repo),
                        "--port", "9123", "--no-open", "--idle-timeout", "4")
        serve.assert_called_once_with(db_path=self.db, run_id=None, batch_id="v1", repo_path=str(self.repo),
                                      host="127.0.0.1", port=9123, open_browser=False, idle_timeout_secs=4)
        with patch.object(viz_web, "serve_viz_ui", return_value=0) as serve:
            self.invoke("ui", "--run", "v3", "--no-open")
        self.assertEqual(serve.call_args.kwargs["run_id"], "v3")
        self.assertIsNone(serve.call_args.kwargs["repo_path"])

    def test_watch_focus_prefers_pane_and_uses_peek_fallback(self):
        listing = {"spaces": [{"tabs": [{"terminals": [{"terminal": "t1", "pane": "p1"}]}]}]}
        outputs = [subprocess.CompletedProcess([], 1, "", "missing pane"),
                   subprocess.CompletedProcess([], 0, "ok", ""),
                   subprocess.CompletedProcess([], 0, "screen", "")]
        with patch.object(graph, "_herdr_listing", return_value=listing), \
                patch.object(subprocess, "run", side_effect=outputs) as run:
            self.assertEqual(cli._watch_focus("herdr-app", "t1"), (True, "t1"))
            self.assertEqual(cli._watch_peek("hc", "t1"), "screen")
        self.assertEqual([item.args[0] for item in run.call_args_list], [
            ["herdr-app", "do", "pane.focus", '{"pane": "p1"}'],
            ["herdr-app", "do", "terminal.peek", '{"terminal": "t1"}'],
            ["hc", "read", "--lines", "40", "--", "t1"],
        ])

    def test_worker_guard_precedes_parsing_for_all_viewers(self):
        with patch.dict(os.environ, {"HFLOW_WORKER": "1"}), patch.object(cli, "build_parser") as parser:
            for command in ("graph", "watch", "ui"):
                with self.subTest(command=command):
                    out, err = self.invoke(command, "--unknown", code=3)
                    self.assertEqual(out, "")
                    self.assertIn("HFLOW_WORKER=1", err)
            parser.assert_not_called()

    def test_run_publishes_start_worker_board_and_finish_without_polluting_events(self):
        executor = Mock(available_runners=["codex"])

        def perform(formation, runner, _reviewers):
            ledger, run_id = formation.ledger, formation.run_id
            ledger.save_board(TaskBoard(run_id, tasks=[BoardTask("shard", "Shard")]))
            formation._board_status("shard", "running")
            attempt = formation._prepare(
                "shard", runner, mode="solo", base_sha=formation.base_sha, work_dir=formation.repo,
            )
            formation._worker_event("job.started", attempt)
            formation._worker_event("job.finished", attempt)
            return {"ok": True}

        snapshots = []

        def fail_viz(**kwargs):
            snapshot = graph.build_run_graph(kwargs["db_path"], kwargs["run_id"])
            run = next(node for node in snapshot["nodes"] if node["kind"] == "run")
            snapshots.append((kwargs["open_tab"], kwargs["interactive_hint"], run["status"]))
            raise OSError("viz unavailable")

        with patch.object(cli, "HerdrFleetWorkerExecutor", return_value=executor), \
                patch.object(FormationOrchestrator, "_run_solo", autospec=True, side_effect=perform), \
                patch.object(viz_auto, "publish_and_open_viz", side_effect=fail_viz):
            out, err = self.invoke("run", "--mode", "solo", "--json-events")
        self.assertEqual(err, "")
        self.assertEqual([json.loads(line)["event"] for line in out.splitlines()][-1], "execution_finished")
        self.assertEqual(snapshots, [(True, False, "running"), (False, False, "running"),
                                     (False, False, "running"), (False, False, "running"),
                                     (False, False, "completed")])

    def test_run_opt_out_and_dry_run_skip_publishing(self):
        executor = Mock(available_runners=["codex"])
        with patch.object(cli, "HerdrFleetWorkerExecutor", return_value=executor) as create, \
                patch.object(FormationOrchestrator, "_run_solo", return_value={"ok": True}), \
                patch.object(viz_auto, "publish_and_open_viz") as publish:
            self.invoke("run", "--dry-run", "--mode", "solo", "--runner", "codex", "--json-events")
            create.assert_not_called()
            self.assertFalse(self.db.exists())
            self.invoke("run", "--mode", "solo", "--no-viz", "--json-events")
            with patch.dict(os.environ, {"HFLOW_VIZ": "0"}):
                self.invoke("run", "--mode", "solo", "--json-events")
            publish.assert_not_called()
        for command in ("race", "relay", "pair", "decompose", "audit"):
            self.assertTrue(cli.build_parser().parse_args([command, "--no-viz"]).no_viz)

    def test_spawn_publishes_only_after_state_and_wait_refreshes(self):
        prompt = self.root / "prompt.md"
        prompt.write_text("Mock worker job", encoding="utf-8")
        launch = {"tid": "t1", "hc_name": "worker", "pre_turn": 0}

        def publish_v1(**kwargs):
            snapshot = graph.build_batch_graph(kwargs["repo_path"], kwargs["batch_id"])
            self.assertEqual(snapshot["scope"]["id"], kwargs["batch_id"])
            if kwargs["open_tab"]:
                raise OSError("tab unavailable")

        with patch.object(v1_driver, "git_root", return_value=str(self.repo)), \
                patch.object(v1_driver, "git_head_sha", return_value="abc"), \
                patch.object(v1_driver, "snapshot_dirty_hashes", return_value={}), \
                patch.object(v1_driver, "launch_hc_worker", return_value=launch), \
                patch.object(v1_driver, "place_windows"), \
                patch.object(viz_auto, "publish_and_open_viz", side_effect=publish_v1) as publish:
            out, err = self.invoke("spawn", "--batch", "normal", "-j", "worker", "mock", str(prompt))
            self.assertIn("SPAWNED worker", out)
            self.assertEqual(err, "")
            self.invoke("spawn", "--batch", "silent", "--no-viz", "-j", "worker", "mock", str(prompt))
            _, state = v1_driver.load_state(str(self.repo), "silent")
            self.assertTrue(state["no_viz"])
            with patch.object(v1_driver, "wait_single_worker", return_value=("READY", {})), \
                    patch.object(v1_driver, "scoped_dirty_count", return_value=0), \
                    patch.object(v1_driver, "print_review_report", return_value=0), redirect_stderr(StringIO()):
                v1_driver.wait_batch(str(self.repo), "normal", timeout=1)
                v1_driver.wait_batch(str(self.repo), "silent", timeout=1)
        self.assertEqual(publish.call_args_list, [
            call(batch_id="normal", repo_path=str(self.repo), no_viz=False, open_tab=True, interactive_hint=True),
            *[call(batch_id="normal", repo_path=str(self.repo), no_viz=False,
                   open_tab=False, interactive_hint=False)] * 2,
        ])

    def test_herdr_startup_publishes_before_detached_opener(self):
        self.add_batch()

        def start_opener(*_args, **_kwargs):
            self.assertTrue((self.root / ".herdr/hflow/viz/index.json").is_file())
            return Mock()

        with patch.dict(os.environ, {"HC_TERMINAL_ID": "caller", "HFLOW_HOME": str(self.root / ".herdr/hflow")}), \
                patch.object(v1_driver.shutil, "which", return_value="herdr-app"), \
                patch.object(v1_driver.subprocess, "Popen", side_effect=start_opener) as popen, \
                redirect_stderr(StringIO()):
            v1_driver._publish_batch_viz(str(self.repo), "v1", open_tab=True)
        popen.assert_called_once()
        self.assertTrue(popen.call_args.kwargs["start_new_session"])
        self.assertEqual(popen.call_args.kwargs["stdout"], subprocess.DEVNULL)


if __name__ == "__main__":
    unittest.main()
