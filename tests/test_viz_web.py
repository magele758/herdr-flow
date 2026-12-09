import http.client
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlencode

from hflow import graph, v1_driver, viz_web
from hflow.contracts import ExecutionSpec, GraphNode, GraphSnapshot
from hflow.ledger import Ledger


def embedded_json(page, script_id):
    match = re.search(r'<script id="' + script_id + r'" type="application/json">(.*?)</script>', page, re.S)
    return json.loads(match.group(1))


class HtmlTests(unittest.TestCase):
    def test_standalone_escapes_snapshot_and_title_and_omits_live_access(self):
        dangerous = '</script><img src=x onerror="alert(1)">&'
        snapshot = GraphSnapshot("run", "r", "1", {}, (
            GraphNode("run/r", "run", None, dangerous, "running",
                      {"api_token": "ledger-token-secret", "description": dangerous}),
        ))
        page = viz_web.render_standalone_html(
            snapshot, focus_enabled=True, api_token="service-token-secret", title=dangerous,
        )
        self.assertTrue(page.startswith("<!doctype html>"))
        self.assertTrue(page.endswith("</html>"))
        self.assertIn('<svg id="graph"', page)
        self.assertIn('id="export-html"', page)
        self.assertIn("function layout(", page)
        self.assertNotIn(dangerous, page)
        self.assertIn(r"\u003c/script\u003e", page)
        self.assertIn(r"\u0026", page)
        self.assertIn("&lt;/script&gt;", page)
        self.assertEqual(embedded_json(page, "snapshot-data")["nodes"][0]["label"], dangerous)
        for entry in ("service-token-secret", "ledger-token-secret", "api_token", "/api/focus", "new EventSource"):
            self.assertNotIn(entry, page)


class WebTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name).resolve()
        self.repo = str(self.home / "repo")
        self.db_path = self.home / "ledger #?.db"
        self.ledger = Ledger(self.db_path)
        self.ledger.create_run(
            ExecutionSpec("task", "project", self.repo, "Current run", "description", formation="race"),
            run_id="current", base_sha="base", resolved_mode="race",
        )
        self.ledger.update_run_status("current", "running")
        for name, tid, host in (("a", "t-known", "local"), ("b", "t-ssh", "worker-host"),
                                ("c", "t-exited", "local"), ("d", "", "local")):
            self.ledger.register_attempt("current", name, name, role="candidate", runner="codex",
                                         host=host, terminal_id=tid)

    @staticmethod
    def terminals(nodes):
        return {
            "status": "ok", "observed_at": "now",
            "terminals": {
                node.id: {"address": node.data["terminal_id"], "pane_id": "p-real",
                          "status": "exited" if node.data["terminal_id"] == "t-exited" else "idle"}
                for node in nodes if node.kind == "attempt" and node.data.get("terminal_id")
            },
        }

    def serve(self, **kwargs):
        server = viz_web.create_viz_server(db_path=self.db_path, poll_interval=.015, **kwargs)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .02}, daemon=True)
        thread.start()
        self.addCleanup(self.stop, server, thread)
        return server

    def stop(self, server, thread):
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
        self.assertFalse(thread.is_alive())

    def request(self, server, path, *, method="GET", body=None, headers=None):
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        try:
            connection.request(method, path, body, headers or {})
            with connection.getresponse() as response:
                self.assertEqual(response.getheader("Cache-Control"), "no-store")
                return response.status, response.getheader("Content-Type"), response.read().decode()
        finally:
            connection.close()

    def get_json(self, server, path):
        status, content_type, body = self.request(server, path)
        self.assertEqual(status, 200, body)
        self.assertIn("application/json", content_type)
        return json.loads(body)

    def post(self, server, path="/api/focus", *, body=None, **headers):
        return self.request(server, path, method="POST", body=json.dumps(body or {"terminal_id": "t-known"}),
                            headers={"Content-Type": "application/json", **headers})

    def open_stream(self, server, query=""):
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        self.addCleanup(connection.close)
        connection.request("GET", "/api/events" + query)
        response = connection.getresponse()
        self.addCleanup(response.close)
        self.assertEqual(response.status, 200)
        self.assertIn("text/event-stream", response.getheader("Content-Type"))
        self.assertEqual(response.getheader("Cache-Control"), "no-store")
        return response

    def read_snapshot(self, response):
        self.assertEqual(response.readline(), b"event: snapshot\n")
        line = response.readline()
        self.assertTrue(line.startswith(b"data: "), line)
        self.assertEqual(response.readline(), b"\n")
        return json.loads(line[len(b"data: "):])

    def test_read_routes_and_if_revision(self):
        with patch.object(graph, "_live_state", side_effect=self.terminals):
            server = self.serve(run_id="current")
            self.assertEqual(server.server_address[0], "127.0.0.1")
            self.assertGreater(server.server_port, 0)
            status, content_type, page = self.request(server, "/")
            self.assertEqual(status, 200)
            self.assertIn("text/html", content_type)
            self.assertIn('addEventListener("snapshot"', page)
            self.assertEqual(embedded_json(page, "live-config"),
                             {"focus_enabled": True, "api_token": server.token})
            self.assertEqual(embedded_json(page, "snapshot-data")["scope"], {"kind": "run", "id": "current"})
            self.assertEqual(self.get_json(server, "/api/health"), {"ok": True, "schema_version": 1})
            snapshot = self.get_json(server, "/api/snapshot?run_id=current")
            self.assertIn("nodes", snapshot)
            self.assertNotIn("live", snapshot)
            query = urlencode({"if_revision": snapshot["revision"], "live": "true"})
            unchanged = self.get_json(server, "/api/snapshot?" + query)
            self.assertEqual(unchanged["revision"], snapshot["revision"])
            self.assertTrue(unchanged["unchanged"])
            self.assertNotIn("nodes", unchanged)
            self.assertEqual(unchanged["live"]["status"], "ok")
            index = self.get_json(server, "/api/index")
            self.assertEqual(index["items"][0]["run_id"], "current")
            self.assertEqual(self.get_json(server, "/api/snapshot?scope=repo")["scope"]["id"], self.repo)
            self.assertEqual(self.request(server, "/api/snapshot?run_id=other")[0], 404)

    def test_sse_streams_initial_and_committed_ledger_changes_then_closes(self):
        server = self.serve(run_id="current", focus_enabled=False)
        stream = self.open_stream(server, "?run_id=current")
        initial = self.read_snapshot(stream)
        self.assertTrue(initial["nodes"])
        event = self.ledger.append_event("current", "note.added", "worker", attempt_id="a")
        self.ledger.update_attempt("a", status="completed")
        changed = self.read_snapshot(stream)
        attempt = next(node for node in changed["nodes"] if node["id"] == "attempt/current/a")
        if attempt["status"] != "completed":
            changed = self.read_snapshot(stream)
            attempt = next(node for node in changed["nodes"] if node["id"] == "attempt/current/a")
        self.assertEqual(attempt["status"], "completed")
        self.assertNotEqual(changed["revision"], initial["revision"])
        run = next(node for node in changed["nodes"] if node["id"] == "run/current")
        self.assertEqual(run["data"]["recent_events"][-1]["event_id"], event.event_id)
        self.assertEqual(changed["event_cursors"]["current"], event.seq)
        server.shutdown()
        server.server_close()
        self.assertEqual(stream.readline(), b"")

    def test_sse_heartbeat_and_legacy_ready_marker_without_ledger_writes(self):
        with patch("pathlib.Path.home", return_value=self.home), patch.object(viz_web, "_KEEPALIVE", .04), (
            patch.object(viz_web, "_BATCH_POLL", .04)
        ):
            batch = v1_driver.state_file_for_batch(self.repo, "legacy")
            batch.parent.mkdir(parents=True)
            batch.write_text(json.dumps({"batch_id": "legacy", "repo_root": self.repo,
                                         "workers": [{"name": "legacy-worker", "tid": "t-legacy"}]}))
            server = self.serve(repo_path=self.repo, focus_enabled=False)
            index = self.get_json(server, "/api/index")
            self.assertIn("legacy", [item["id"] for item in index["items"]])
            snapshot = self.get_json(server, "/api/snapshot?batch_id=legacy")
            self.assertEqual(snapshot["scope"], {"kind": "batch", "id": "legacy"})
            stream = self.open_stream(server, "?batch_id=legacy")
            self.assertEqual(self.read_snapshot(stream)["revision"], snapshot["revision"])
            self.assertEqual(stream.readline(), b": keepalive\n")
            self.assertEqual(stream.readline(), b"\n")
            (batch.parent / "ready-legacy-worker-r1").touch()
            line = stream.readline()
            while line == b": keepalive\n":
                self.assertEqual(stream.readline(), b"\n")
                line = stream.readline()
            self.assertEqual(line, b"event: snapshot\n")
            new_snapshot = json.loads(stream.readline()[len(b"data: "):])
            self.assertNotEqual(new_snapshot["revision"], snapshot["revision"])
            ready = [node for node in new_snapshot["nodes"] if node["status"] == "ready"]
            self.assertEqual({node["kind"] for node in ready}, {"task", "attempt"})
            stream.close()

    def test_focus_auth_and_registered_local_terminal(self):
        focus = Mock(return_value=True)
        with patch.object(graph, "_live_state", side_effect=self.terminals) as live:
            server = self.serve(run_id="current", focus_callback=focus)
            token = {"X-Hflow-Token": server.token}
            self.assertEqual(self.post(server)[0], 403)
            self.assertEqual(self.post(server, **{"X-Hflow-Token": "wrong"})[0], 403)
            self.assertEqual(self.post(server, Origin="https://outside.test", **token)[0], 403)
            self.assertEqual(self.post(server, Origin=f"http://localhost:{server.server_port}", **token)[0], 403)
            self.assertEqual(self.post(server, Host="outside.test", **token)[0], 403)
            self.assertEqual(self.post(server, body={"terminal_id": "fake"}, **token)[0], 404)
            self.assertEqual(self.post(server, body={"terminal_id": "t-known", "id": "attempt/current/b"}, **token)[0], 404)
            self.assertEqual(self.post(server, body={"terminal_id": "t-known", "pane": "fake"}, **token)[0], 400)
            live.assert_not_called()
            focus.assert_not_called()
            for tid in ("t-ssh", "t-exited"):
                status, _, reply = self.post(server, body={"terminal_id": tid}, **token)
                self.assertEqual(status, 409)
                self.assertEqual(json.loads(reply)["detail"], viz_web._UNAVAILABLE)
            focus.assert_not_called()
            status, _, reply = self.post(server, Origin=server.origin, **token)
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(reply), {"ok": True, "method": "pane.focus", "detail": "已跳转"})
            focus.assert_called_once_with("t-known", "p-real")
            focus.reset_mock()
            self.assertEqual(self.post(server, **token)[0], 200)
            focus.assert_called_once_with("t-known", "p-real")

    def test_focus_subprocess_uses_only_discovered_target_and_bounded_timeout(self):
        state = {"status": "ok", "terminals": {"attempt/current/a": {"address": "t-known", "status": "live"}}}
        with patch.object(graph, "_live_state", return_value=state), patch.object(
            v1_driver, "herdr_app_bin", return_value="herdr-app",
        ), patch.object(viz_web.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "", "")) as run:
            server = self.serve(run_id="current")
            status, _, reply = self.post(server, **{"X-Hflow-Token": server.token})
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(reply)["method"], "agent.focus")
            run.assert_called_once_with(["herdr-app", "do", "agent.focus", '{"terminal":"t-known"}'],
                                       stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=3, check=False)

    def test_focus_can_peek_at_a_registered_terminal_when_agent_focus_fails(self):
        state = {"status": "ok", "terminals": {"attempt/current/a": {"address": "t-known", "status": "live"}}}
        outcomes = [subprocess.CompletedProcess([], 1, "", "not an agent"),
                    subprocess.CompletedProcess([], 0, "", "")]
        with patch.object(graph, "_live_state", return_value=state), patch.object(
            v1_driver, "herdr_app_bin", return_value="herdr-app",
        ), patch.object(viz_web.subprocess, "run", side_effect=outcomes) as run:
            server = self.serve(run_id="current")
            status, _, reply = self.post(server, **{"X-Hflow-Token": server.token})
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(reply)["method"], "terminal.peek")
            first, fallback = run.call_args_list
            self.assertEqual(first.args[0], ["herdr-app", "do", "agent.focus", '{"terminal":"t-known"}'])
            self.assertEqual(fallback.args[0], ["herdr-app", "do", "terminal.peek", '{"terminal":"t-known"}'])
            self.assertGreater(fallback.kwargs["timeout"], 0)
            self.assertLessEqual(fallback.kwargs["timeout"], 3)

    def test_host_guard_no_write_routes_and_focus_can_be_disabled(self):
        server = self.serve(run_id="current", focus_enabled=False)
        for path in ("/", "/api/health", "/api/snapshot", "/api/index", "/api/events"):
            with self.subTest(path=path):
                self.assertEqual(self.request(server, path, headers={"Host": "outside.test"})[0], 403)
        self.assertEqual(self.post(server, **{"X-Hflow-Token": server.token})[0], 404)
        page = self.request(server, "/")[2]
        self.assertEqual(embedded_json(page, "live-config"), {})
        self.assertNotIn(server.token, page)
        for path in ("/api/cancel", "/api/retry", "/api/kill", "/api/mention"):
            self.assertIn(self.post(server, path)[0], (404, 405))
        with self.assertRaises(ValueError):
            viz_web.create_viz_server(host="0.0.0.0")
        with self.assertRaises(ValueError):
            viz_web.create_viz_server(poll_interval=float("inf"))

    def test_config_center_is_opt_in_and_guarded(self):
        default = self.serve(run_id="current")
        self.assertNotIn('id="open-config"', self.request(default, "/")[2])
        for path in ("/config", "/api/config"):
            self.assertEqual(self.request(default, path)[0], 404)
        body = {"action": "upsert_executor", "payload": {"cli": "mycli", "bin": "mycli-bin"}}
        self.assertEqual(self.post(default, "/api/config", body=body, **{"X-Hflow-Token": default.token})[0], 404)

        with patch.dict("os.environ", {"HFLOW_HOME": str(self.home / "hflow")}):
            server = self.serve(run_id="current", config_enabled=True)
            page = self.request(server, "/")[2]
            self.assertIn('id="open-config" class="config-link" href="/config"', page)
            self.assertEqual(embedded_json(page, "live-config"), {"focus_enabled": True, "api_token": server.token})
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
            self.addCleanup(connection.close)
            connection.request("GET", "/config")
            with connection.getresponse() as response:
                self.assertEqual(response.status, 200)
                csp = response.getheader("Content-Security-Policy")
                config_page = response.read().decode()
            self.assertIn("script-src 'sha256-", csp)
            self.assertNotIn("script-src 'unsafe-inline'", csp)
            self.assertIn(server.token, config_page)
            self.assertIn('<body class="embedded">', config_page)
            state = self.get_json(server, "/api/config")
            self.assertTrue(state["ok"])
            self.assertEqual(Path(state["state"]["config_path"]), (self.home / "hflow" / "config.json").resolve())

            token = {"X-Hflow-Token": server.token}
            self.assertEqual(self.post(server, "/api/config", body=body)[0], 403)
            self.assertEqual(self.post(server, "/api/config", body=body, Origin="https://outside.test", **token)[0], 403)
            self.assertEqual(self.post(server, "/api/config", body=body, Host="outside.test", **token)[0], 403)
            self.assertEqual(self.request(server, "/api/config", method="POST", body=json.dumps(body),
                                          headers={"Content-Type": "text/plain", **token})[0], 415)
            invalid = {"action": "unknown", "payload": {}}
            self.assertEqual(self.post(server, "/api/config", body=invalid, **token)[0], 400)
            self.assertFalse((self.home / "hflow" / "config.json").exists())
            status, _, reply = self.post(server, "/api/config", body=body, Origin=server.origin, **token)
            self.assertEqual(status, 200, reply)
            self.assertTrue(json.loads(reply)["ok"])
        saved = json.loads((self.home / "hflow" / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["executors"]["mycli"]["bin"], "mycli-bin")
        offline = viz_web.render_standalone_html({"nodes": []}, config_enabled=True)
        self.assertNotIn('id="open-config"', offline)

    def test_serve_viz_ui_enables_the_config_center(self):
        with patch.object(viz_web, "create_viz_server", side_effect=RuntimeError("stop")) as create:
            with self.assertRaises(RuntimeError):
                viz_web.serve_viz_ui(db_path=self.db_path, open_browser=False)
        self.assertTrue(create.call_args.kwargs["config_enabled"])

    def test_read_requests_do_not_create_missing_database(self):
        missing = self.home / "unused" / "missing.db"
        with patch.object(viz_web, "default_ledger_path", return_value=missing):
            with viz_web.create_viz_server(repo_path=self.repo, focus_enabled=False) as server:
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    self.assertEqual(self.get_json(server, "/api/snapshot")["nodes"], [])
                    self.assertEqual(self.get_json(server, "/api/index")["items"], [])
                finally:
                    server.shutdown()
                    thread.join()
        self.assertFalse(missing.parent.exists())


if __name__ == "__main__":
    unittest.main()
