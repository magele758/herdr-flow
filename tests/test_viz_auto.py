from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
import subprocess
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest
from unittest.mock import patch

from hflow import viz_auto


class VizAutoTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        home_patch = patch("pathlib.Path.home", return_value=Path(temp.name))
        self.addCleanup(home_patch.stop)
        home_patch.start()

    def test_disable_flags_and_worker_environment(self):
        for env, no_viz, expected in [
            ({"HFLOW_WORKER": "1"}, False, False), ({"HFLOW_VIZ": "0"}, False, False),
            ({"HFLOW_VIZ": " FALSE "}, False, False), ({"HFLOW_VIZ": "off"}, False, False),
            ({"HFLOW_VIZ": "NO"}, False, False), ({}, True, False), ({}, False, True),
        ]:
            with self.subTest(env=env, no_viz=no_viz), patch.dict(os.environ, env, clear=True):
                self.assertEqual(viz_auto.viz_enabled(no_viz=no_viz), expected)
                if not expected:
                    with patch.object(viz_auto.graph, "publish_viz_snapshot") as publish:
                        self.assertEqual(viz_auto.publish_and_open_viz(no_viz=no_viz), {"enabled": False})
                        publish.assert_not_called()

    def test_reuses_tab_mod_pane_mod_and_legacy_name_in_caller_space(self):
        for existing in (
            {"id": "existing", "mod": "hflow-graph"},
            {"id": "existing", "panes": [{"mod": "hflow-graph"}]},
            {"id": "existing", "name": "Herdr Flow"},
        ):
            listing = {"spaces": [
                {"id": "other", "tabs": [{"mod": "hflow-graph", "id": "wrong"}]},
                {"id": "caller-space", "tabs": [
                    {"id": "caller-tab", "terminals": [{"terminal": "caller"}]}, existing,
                ]},
            ]}
            output = subprocess.CompletedProcess(["herdr-app", "ls"], 0, json.dumps(listing))
            with self.subTest(existing=existing), patch.dict(os.environ, {"HC_TERMINAL_ID": "wrong"}, clear=True), (
                patch.object(viz_auto.shutil, "which", return_value="herdr-app")
            ), patch.object(viz_auto.subprocess, "run", return_value=output) as run:
                result = viz_auto.ensure_herdr_viz_tab(caller_tid="caller")
            self.assertEqual(result, {"opened": False, "reused": True, "space": "caller-space", "tab_id": "existing"})
            run.assert_called_once()
            self.assertEqual(run.call_args.args[0], ["herdr-app", "ls"])

    def test_opens_once_in_status_space_without_focus(self):
        tabs = []
        commands = []

        def execute(command, *, timeout, **kwargs):
            commands.append((command, timeout))
            if command[1] == "ls":
                reply = {"spaces": [
                    {"id": "wrong", "tabs": [{"id": "wrong-tab", "name": "Herdr Flow"}]},
                    {"id": "active", "tabs": tabs},
                ]}
            elif command[1] == "status":
                reply = {"space": "active"}
            else:
                self.assertEqual(command[1:3], ["do", "tab.new"])
                self.assertEqual(timeout, 3.0)
                self.assertEqual(json.loads(command[3]), {
                    "space": "active", "mod": "hflow-graph", "name": "Herdr Flow", "focus": False, "props": {},
                })
                tabs.append({"id": "new", "mod": "hflow-graph"})
                reply = {"tab": "new"}
            return subprocess.CompletedProcess(command, 0, json.dumps(reply))

        with patch.dict(os.environ, {"HC_TERMINAL_ID": "caller"}, clear=True), (
            patch.object(viz_auto.shutil, "which", return_value="herdr-app")
        ), patch.object(viz_auto.subprocess, "run", side_effect=execute):
            first = viz_auto.ensure_herdr_viz_tab()
            second = viz_auto.ensure_herdr_viz_tab()
        self.assertEqual(first, {"opened": True, "space": "active", "tab_id": "new"})
        self.assertEqual(second, {"opened": False, "reused": True, "space": "active", "tab_id": "new"})
        self.assertEqual(sum(command[1] == "do" for command, _ in commands), 1)

    def test_missing_herdr_environment_and_command_errors_are_silent(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(viz_auto.subprocess, "run") as run:
            self.assertEqual(viz_auto.ensure_herdr_viz_tab(), {"opened": False, "reason": "not_in_herdr"})
            run.assert_not_called()
        with patch.object(viz_auto.shutil, "which", return_value=None):
            self.assertEqual(viz_auto.ensure_herdr_viz_tab(caller_tid="caller"),
                             {"opened": False, "reason": "not_in_herdr"})
        with patch.object(viz_auto.shutil, "which", return_value="herdr-app"), patch.object(
            viz_auto.subprocess, "run", side_effect=subprocess.TimeoutExpired("herdr-app", 2),
        ):
            self.assertEqual(viz_auto.ensure_herdr_viz_tab(caller_tid="caller"),
                             {"opened": False, "reason": "herdr_unavailable"})

    def test_publish_precedes_open_and_hint_is_stderr_only(self):
        calls = []

        def publish(*args, **kwargs):
            calls.append("publish")
            return {"revision": "sha256:abc"}

        def open_tab(**kwargs):
            calls.append("open")
            return {"opened": True}

        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.dict(os.environ, {}, clear=True), (
            patch.object(viz_auto.graph, "publish_viz_snapshot", side_effect=publish)
        ), patch.object(viz_auto, "ensure_herdr_viz_tab", side_effect=open_tab), redirect_stdout(stdout), redirect_stderr(stderr):
            result = viz_auto.publish_and_open_viz(run_id="run", interactive_hint=True)
            without_tab = viz_auto.publish_and_open_viz(run_id="run", open_tab=False)
        self.assertEqual(calls, ["publish", "open", "publish"])
        self.assertEqual(result, {"enabled": True, "published": True, "revision": "sha256:abc", "opened": True})
        self.assertTrue(without_tab["published"])
        self.assertEqual(stdout.getvalue(), "")
        self.assertEqual(len(stderr.getvalue().splitlines()), 1)

    def test_publish_failure_never_opens_or_raises(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(
            viz_auto.graph, "publish_viz_snapshot", side_effect=OSError("cache inaccessible"),
        ), patch.object(viz_auto, "ensure_herdr_viz_tab") as open_tab:
            self.assertEqual(viz_auto.publish_and_open_viz(run_id="run"),
                             {"enabled": True, "reason": "viz_unavailable"})
        open_tab.assert_not_called()


if __name__ == "__main__":
    unittest.main()
