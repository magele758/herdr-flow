"""UI verification evidence: graph projection, TUI fields, safe artifact media serving."""

from contextlib import closing
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import sqlite3
from tempfile import TemporaryDirectory
import threading
import unittest

from hflow import graph, memory, viz_tui, viz_web
from hflow.contracts import (
    GRAPH_NODE_KINDS, UI_TELEMETRY_SUMMARY_TYPE, ArtifactEntry, ArtifactManifest, AuditVerdict, ExecutionSpec,
)
from hflow.ledger import Ledger
from hflow.viz_tui import WatchState, build_watch_frame

VIDEO = bytes(range(256)) * 4  # 1024 bytes
MP4 = b"mp4-bytes-" * 10
FRAME = b"\x89PNG\r\n\x1a\n" + b"frame"
SUBJECT = "a" * 40


def embedded_json(page, script_id):
    match = re.search(r'<script id="' + script_id + r'" type="application/json">(.*?)</script>', page, re.S)
    return json.loads(match.group(1))


class UiFixture(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name).resolve()
        self.repo = str(self.home / "repo")
        self.db_path = self.home / "ledger.db"
        self.ledger = Ledger(self.db_path)
        self.make_run("r1", self.repo)
        self.ledger.register_attempt("r1", "t1", "uiv", role="ui_verify", runner="codex")
        self.manifest = self.publish("r1", "artifact-1")
        self.verdict = self.verdict_for("r1", "artifact-1", "vrd-ui")

    def make_run(self, run_id, repo):
        self.ledger.create_run(
            ExecutionSpec("task", "project", repo, run_id, "description", formation="race"),
            run_id=run_id, base_sha="base", resolved_mode="race",
        )
        self.ledger.update_run_status(run_id, "running", summary={"verified_sha": SUBJECT})

    def publish(self, run_id, manifest_id, *, subject=SUBJECT):
        directory = self.home / "runs" / run_id / "artifacts" / manifest_id
        directory.mkdir(parents=True)
        files = [
            ("ui_video", "capture.webm", VIDEO, "video/webm"),
            ("ui_video", "capture.mp4", MP4, "video/mp4"),
            ("ui_keyframe", "kf-001.png", FRAME, "image/png"),
            ("ui_telemetry", "telemetry.json", b'{"console_errors":0}', "application/json"),
            ("ui_review", "review.json", b'{"findings":[]}', "application/json"),
            ("other", "notes.md", b"# not ui", "text/markdown"),
        ]
        entries = []
        for kind, name, data, media_type in files:
            (directory / name).write_bytes(data)
            entries.append(ArtifactEntry(kind, str(directory / name), hashlib.sha256(data).hexdigest(),
                                         len(data), media_type))
        manifest = ArtifactManifest(manifest_id, run_id, "t1", "uiv", "base", subject, entries)
        self.ledger.save_manifest(manifest)
        return manifest

    def verdict_for(self, run_id, manifest_id, verdict_id, *, subject=SUBJECT, decision="fail"):
        verdict = AuditVerdict(
            passed=decision == "pass", verify_passed=True, auditor_runner="codex", summary="UI visual",
            kind="ui_visual", decision=decision, verdict_id=verdict_id, run_id=run_id, task_id="t1",
            attempt_id="uiv", subject_sha=subject, evidence_refs=[f"artifact:{manifest_id}"],
            findings=[
                {"type": UI_TELEMETRY_SUMMARY_TYPE, "severity": "info", "duration_ms": 38200,
                 "console_errors": 0, "page_errors": 1, "failed_requests": 2, "http_5xx": 0, "cls": 0.02,
                 "a11y_violations": 3, "overflow_elements": 0, "frames": 1, "dom_hash": "x"},
                {"id": "f1", "severity": "P0", "source": "reviewer", "category": "layout",
                 "summary": "button clipped", "frame": "kf-001", "t_ms": 1200, "selector": "#go"},
                {"id": "f2", "severity": "P1", "summary": "low contrast"},
            ],
        )
        self.ledger.save_verdict(verdict)
        return verdict

    def nodes(self):
        snapshot = graph.build_run_graph(self.db_path, "r1", include_lineage=False)
        return snapshot, {node["id"]: node for node in snapshot["nodes"]}


class GraphProjectionTests(UiFixture):
    def test_ui_verify_is_projected_as_metadata_on_run_attempt_and_verdict(self):
        snapshot, nodes = self.nodes()
        run, attempt, verdict = nodes["run/r1"], nodes["attempt/r1/uiv"], nodes["verdict/vrd-ui"]
        expected = run["data"]["ui_verify"]
        self.assertEqual(attempt["data"]["ui_verify"], expected)
        self.assertEqual(verdict["data"]["ui_verify"], expected)
        self.assertEqual(expected["manifest_id"], "artifact-1")
        self.assertEqual(expected["verdict_id"], "vrd-ui")
        self.assertEqual(expected["run_id"], "r1")
        self.assertEqual(expected["subject_sha"], SUBJECT)
        self.assertIs(expected["stale"], False)
        self.assertEqual((expected["decision"], expected["reviewer"], expected["p0"], expected["p1"]),
                         ("fail", "codex", 1, 1))
        self.assertEqual(expected["video"], {
            "entry": 0, "name": "capture.webm", "media_type": "video/webm",
            "sha256": hashlib.sha256(VIDEO).hexdigest(), "size_bytes": len(VIDEO), "duration_ms": 38200,
        })
        self.assertEqual([item["name"] for item in expected["videos_alt"]], ["capture.mp4"])
        self.assertEqual(expected["keyframes"],
                         [{"entry": 2, "name": "kf-001.png", "sha256": hashlib.sha256(FRAME).hexdigest()}])
        self.assertEqual(expected["telemetry"]["entry"], 3)
        self.assertEqual(expected["telemetry"]["failed_requests"], 2)
        self.assertEqual(expected["review"], {"entry": 4})
        self.assertEqual([item["severity"] for item in expected["findings"]], ["P0", "P1"])
        self.assertEqual(expected["created_at"], self.verdict.created_at)
        for node in (run, attempt, verdict):
            data = node["data"]
            self.assertEqual((data["ui_verify_status"], data["ui_p0"], data["ui_p1"], data["ui_video"]),
                             ("fail", 1, 1, "capture.webm"))
        self.assertEqual(verdict["status"], "fail")
        self.assertNotIn(str(self.home), json.dumps(expected))
        self.assertNotIn("uri", json.dumps(expected))

    def test_stale_follows_the_verified_sha_and_latest_verdict_wins(self):
        self.ledger.update_run_status("r1", "running", summary={"verified_sha": "b" * 40})
        _, nodes = self.nodes()
        self.assertIs(nodes["run/r1"]["data"]["ui_verify"]["stale"], True)
        self.publish("r1", "artifact-2", subject="b" * 40)
        self.verdict_for("r1", "artifact-2", "vrd-ui-2", subject="b" * 40, decision="pass")
        _, nodes = self.nodes()
        latest = nodes["run/r1"]["data"]["ui_verify"]
        self.assertEqual((latest["verdict_id"], latest["manifest_id"], latest["stale"]), ("vrd-ui-2", "artifact-2", False))
        self.assertEqual(nodes["verdict/vrd-ui"]["data"]["ui_verify"]["manifest_id"], "artifact-1")
        self.assertEqual(nodes["run/r1"]["data"]["ui_verify_status"], "pass")

    def test_node_kinds_unchanged_and_runs_without_ui_verdicts_have_no_fields(self):
        self.assertNotIn("ui_verify", GRAPH_NODE_KINDS)
        self.assertNotIn("ui_visual", GRAPH_NODE_KINDS)
        self.make_run("r2", self.repo)
        snapshot = graph.build_run_graph(self.db_path, "r2", include_lineage=False)
        run = next(node for node in snapshot["nodes"] if node["id"] == "run/r2")
        self.assertFalse([key for key in run["data"] if key.startswith("ui_")])

    def test_ui_visual_verdicts_do_not_enter_audit_projection(self):
        self.ledger.create_run(
            ExecutionSpec("task", "project", self.repo, "audit", "d", formation="audit"),
            run_id="aud", base_sha="base", resolved_mode="audit",
        )
        self.ledger.register_attempt("aud", "t1", "uiv2", role="ui_verify", runner="codex")
        self.verdict_for("aud", "missing-artifact", "vrd-aud")
        snapshot = graph.build_run_graph(self.db_path, "aud", include_lineage=False)
        self.assertFalse([node for node in snapshot["nodes"] if node["kind"] == "comparison"])
        verdict = next(node for node in snapshot["nodes"] if node["id"] == "verdict/vrd-aud")
        self.assertEqual(verdict["data"]["ui_verify"]["manifest_id"], "missing-artifact")
        self.assertIsNone(verdict["data"]["ui_verify"]["video"])
        self.assertEqual(verdict["data"]["ui_video"], "")

    def test_ledgers_without_manifests_table_still_project(self):
        with closing(sqlite3.connect(self.db_path)) as db:
            db.execute("DROP TABLE manifests")
            db.commit()
        _, nodes = self.nodes()
        ui = nodes["verdict/vrd-ui"]["data"]["ui_verify"]
        self.assertIsNone(ui["video"])
        self.assertEqual(ui["keyframes"], [])
        self.assertEqual(ui["p0"], 1)

    def test_tui_evidence_shows_scalar_ui_fields(self):
        self.assertEqual(viz_tui._EVIDENCE[-4:], ("ui_verify_status", "ui_p0", "ui_p1", "ui_video"))
        snapshot, _ = self.nodes()
        state = WatchState()
        state.update_snapshot(snapshot)
        state.selected_id = "verdict/vrd-ui"
        state.view = "evidence"
        frame = "\n".join(build_watch_frame(state, width=100, height=60))
        for field in ("ui_verify_status=fail", "ui_p0=1", "ui_p1=1", "ui_video=capture.webm"):
            self.assertIn(field, frame)
        self.assertNotIn(str(self.home), frame)


class OpenRegularNoFollowTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve() / "root"
        (self.root / "dir").mkdir(parents=True)
        (self.root / "dir" / "file.txt").write_bytes(b"hello")
        self.outside = Path(temp.name).resolve() / "outside.txt"
        self.outside.write_bytes(b"secret")

    def test_opens_regular_files_and_reports_stat(self):
        fd, info = memory.open_regular_nofollow(self.root, ["dir", "file.txt"])
        try:
            self.assertEqual(info.st_size, 5)
            self.assertEqual(os.pread(fd, 10, 0), b"hello")
        finally:
            os.close(fd)

    def test_rejects_links_traversal_nul_and_non_regular_files(self):
        os.symlink(self.outside, self.root / "dir" / "link.txt")
        os.symlink(self.root.parent, self.root / "linked-dir")
        os.mkfifo(self.root / "dir" / "pipe")
        for parts in (("dir", "link.txt"), ("linked-dir", "outside.txt"), ("dir", ".."), ("..", "outside.txt"),
                      ("dir", "a\0b"), ("dir", "pipe"), ("dir",), ("dir", "missing"), (), ("dir/file.txt",)):
            with self.subTest(parts=parts), self.assertRaises(memory.MemoryValidationError):
                memory.open_regular_nofollow(self.root, parts)


class MediaServerTests(UiFixture):
    def serve(self, **kwargs):
        kwargs.setdefault("media_enabled", True)
        server = viz_web.create_viz_server(db_path=self.db_path, repo_path=self.repo, poll_interval=.02, **kwargs)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .02}, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

        self.addCleanup(stop)
        return server

    def fetch(self, server, run="r1", manifest="artifact-1", entry=0, *, token=True, query=None, headers=None):
        params = {"run_id": run, "manifest": manifest, "entry": str(entry)}
        if token is True:
            params["t"] = server.media_token
        elif token:
            params["t"] = token
        params.update(query or {})
        from urllib.parse import urlencode
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        try:
            connection.request("GET", "/api/artifact?" + urlencode(params), headers=headers or {})
            with connection.getresponse() as response:
                return response.status, response, response.read()
        finally:
            connection.close()

    def test_full_body_headers_and_content_types(self):
        server = self.serve()
        self.assertNotEqual(server.media_token, server.token)
        status, response, body = self.fetch(server)
        self.assertEqual((status, body), (200, VIDEO))
        digest = hashlib.sha256(VIDEO).hexdigest()
        self.assertEqual(response.getheader("Content-Type"), "video/webm")
        self.assertEqual(response.getheader("Content-Length"), str(len(VIDEO)))
        self.assertEqual(response.getheader("Accept-Ranges"), "bytes")
        self.assertEqual(response.getheader("ETag"), f'"sha256-{digest}"')
        self.assertEqual(response.getheader("Cross-Origin-Resource-Policy"), "same-origin")
        self.assertEqual(response.getheader("Content-Security-Policy"), "sandbox")
        self.assertEqual(response.getheader("X-Content-Type-Options"), "nosniff")
        for entry, content_type, expected in ((1, "video/mp4", MP4), (2, "image/png", FRAME),
                                              (3, "application/json; charset=utf-8", b'{"console_errors":0}')):
            status, response, body = self.fetch(server, entry=entry)
            self.assertEqual((status, response.getheader("Content-Type"), body), (200, content_type, expected))

    def test_range_requests(self):
        server = self.serve()
        size = len(VIDEO)
        cases = {
            "bytes=0-": (0, size - 1), "bytes=10-19": (10, 19), "bytes=-5": (size - 5, size - 1),
            "bytes=1000-9999": (1000, size - 1), "bytes=-99999": (0, size - 1),
        }
        for header, (start, end) in cases.items():
            with self.subTest(header=header):
                status, response, body = self.fetch(server, headers={"Range": header})
                self.assertEqual(status, 206)
                self.assertEqual(body, VIDEO[start:end + 1])
                self.assertEqual(response.getheader("Content-Range"), f"bytes {start}-{end}/{size}")
                self.assertEqual(response.getheader("Content-Length"), str(end - start + 1))
                self.assertEqual(response.getheader("Accept-Ranges"), "bytes")
        for header in (f"bytes={size}-", "bytes=-0", "bytes=20-10", f"bytes={size + 50}-{size + 60}"):
            with self.subTest(header=header):
                status, response, body = self.fetch(server, headers={"Range": header})
                self.assertEqual((status, body), (416, b""))
                self.assertEqual(response.getheader("Content-Range"), f"bytes */{size}")
        for header in ("bytes=0-1,5-6", "items=0-5", "bytes=abc", "bytes=-"):
            with self.subTest(header=header):
                status, _, body = self.fetch(server, headers={"Range": header})
                self.assertEqual((status, body), (200, VIDEO))

    def test_if_range_uses_the_strong_etag(self):
        server = self.serve()
        etag = f'"sha256-{hashlib.sha256(VIDEO).hexdigest()}"'
        status, _, body = self.fetch(server, headers={"Range": "bytes=0-9", "If-Range": etag})
        self.assertEqual((status, body), (206, VIDEO[:10]))
        for stale in ('"sha256-other"', "Wed, 21 Oct 2015 07:28:00 GMT"):
            status, _, body = self.fetch(server, headers={"Range": "bytes=0-9", "If-Range": stale})
            self.assertEqual((status, body), (200, VIDEO))

    def test_large_body_streams_in_chunks(self):
        data = os.urandom(300 * 1024 + 7)
        directory = self.home / "runs" / "r1" / "artifacts" / "artifact-big"
        directory.mkdir()
        (directory / "big.webm").write_bytes(data)
        self.ledger.save_manifest(ArtifactManifest("artifact-big", "r1", "t1", "uiv", "base", SUBJECT, [
            ArtifactEntry("ui_video", str(directory / "big.webm"), hashlib.sha256(data).hexdigest(), len(data)),
        ]))
        server = self.serve()
        self.assertEqual(self.fetch(server, manifest="artifact-big")[2], data)
        status, _, body = self.fetch(server, manifest="artifact-big", headers={"Range": "bytes=65530-131080"})
        self.assertEqual((status, body), (206, data[65530:131081]))

    def test_unknown_or_unsafe_references_are_not_found(self):
        server = self.serve()
        cases = [
            dict(entry=-1), dict(entry="abc"), dict(entry=99999), dict(entry=50), dict(entry=5),  # entry 5 is not ui_
            dict(manifest=".."), dict(manifest="../x"), dict(manifest="a/b"), dict(manifest="missing"),
            dict(run="a/b"), dict(run=".."), dict(run="missing"), dict(run=""), dict(manifest=""),
            dict(manifest="artifact-1\0"),
        ]
        for case in cases:
            with self.subTest(case=case):
                self.assertEqual(self.fetch(server, **case)[0], 404)
        self.assertEqual(self.fetch(server, query={"entry": "0", "x": "1"})[0], 200)

    def test_tampered_ledger_entries_cannot_escape_the_artifact_directory(self):
        secret = self.home / "secret.webm"
        secret.write_bytes(b"secret")
        for name, uri in (("evil-passwd", "/etc/passwd"), ("evil-abs", str(secret)), ("evil-rel", "../../secret.webm"),
                          ("evil-dir", "..")):
            directory = self.home / "runs" / "r1" / "artifacts" / name
            directory.mkdir()
            self.ledger.save_manifest(ArtifactManifest(name, "r1", "t1", "uiv", "base", SUBJECT, [
                ArtifactEntry("ui_video", uri, hashlib.sha256(b"secret").hexdigest(), 6),
            ]))
        server = self.serve()
        for name in ("evil-passwd", "evil-abs", "evil-rel", "evil-dir"):
            with self.subTest(name=name):
                self.assertEqual(self.fetch(server, manifest=name)[0], 404)

    def test_suffix_and_kind_gates_use_the_server_side_allow_list(self):
        directory = self.home / "runs" / "r1" / "artifacts" / "artifact-odd"
        directory.mkdir()
        for name in ("run.exe", "page.html"):
            (directory / name).write_bytes(b"x")
        self.ledger.save_manifest(ArtifactManifest("artifact-odd", "r1", "t1", "uiv", "base", SUBJECT, [
            ArtifactEntry("ui_video", str(directory / "run.exe"), hashlib.sha256(b"x").hexdigest(), 1, "video/mp4"),
            ArtifactEntry("ui_review", str(directory / "page.html"), hashlib.sha256(b"x").hexdigest(), 1, "text/html"),
        ]))
        server = self.serve()
        self.assertEqual(self.fetch(server, manifest="artifact-odd", entry=0)[0], 404)
        self.assertEqual(self.fetch(server, manifest="artifact-odd", entry=1)[0], 404)

    def test_symlink_replacements_are_rejected(self):
        target = self.home / "artifacts-elsewhere"
        target.mkdir()
        (target / "capture.webm").write_bytes(VIDEO)
        server = self.serve()
        base = self.home / "runs" / "r1" / "artifacts" / "artifact-1"
        file = base / "capture.webm"
        file.unlink()
        os.symlink(target / "capture.webm", file)
        self.assertEqual(self.fetch(server)[0], 404)
        file.unlink()
        file.write_bytes(VIDEO)
        self.assertEqual(self.fetch(server)[0], 200)
        moved = base.with_name("artifact-1-real")
        base.rename(moved)
        os.symlink(moved, base)
        self.assertEqual(self.fetch(server)[0], 404)

    def test_cross_repository_runs_are_not_served(self):
        other = str(self.home / "other-repo")
        self.make_run("r2", other)
        self.ledger.register_attempt("r2", "t1", "uiv-r2", role="ui_verify", runner="codex")
        self.publish("r2", "artifact-other")
        server = self.serve()
        self.assertEqual(self.fetch(server, run="r2", manifest="artifact-other")[0], 404)
        self.assertEqual(self.fetch(server, run="r1", manifest="artifact-other")[0], 404)
        foreign = viz_web.create_viz_server(db_path=self.db_path, repo_path=other, media_enabled=True)
        thread = threading.Thread(target=foreign.serve_forever, kwargs={"poll_interval": .02}, daemon=True)
        thread.start()
        self.addCleanup(lambda: (foreign.shutdown(), foreign.server_close(), thread.join(timeout=2)))
        self.assertEqual(self.fetch(foreign, run="r2", manifest="artifact-other")[0], 200)
        self.assertEqual(self.fetch(foreign)[0], 404)

    def test_digest_and_size_mismatches_are_conflicts(self):
        server = self.serve()
        file = self.home / "runs" / "r1" / "artifacts" / "artifact-1" / "capture.webm"
        self.assertEqual(self.fetch(server)[0], 200)
        file.write_bytes(b"\xff" * len(VIDEO))
        stat = file.stat()
        os.utime(file, ns=(stat.st_atime_ns, stat.st_mtime_ns + 5_000_000_000))
        status, _, body = self.fetch(server)
        self.assertEqual(status, 409)
        self.assertNotIn(b"\xff", body)
        file.write_bytes(VIDEO + b"x")
        self.assertEqual(self.fetch(server)[0], 409)
        file.write_bytes(VIDEO)
        os.utime(file, ns=(stat.st_atime_ns, stat.st_mtime_ns + 9_000_000_000))
        self.assertEqual(self.fetch(server)[0], 200)

    def test_authentication_and_request_provenance(self):
        server = self.serve()
        self.assertEqual(self.fetch(server, token=False)[0], 403)
        self.assertEqual(self.fetch(server, token="wrong")[0], 403)
        self.assertEqual(self.fetch(server, token=server.token)[0], 403)  # the POST token is not accepted
        self.assertEqual(self.fetch(server, token="")[0], 403)
        self.assertEqual(self.fetch(server, token="é")[0], 403)
        self.assertEqual(self.fetch(server, headers={"Host": "outside.test"})[0], 403)
        self.assertEqual(self.fetch(server, headers={"Sec-Fetch-Site": "cross-site"})[0], 403)
        self.assertEqual(self.fetch(server, headers={"Sec-Fetch-Site": "same-site"})[0], 403)
        self.assertEqual(self.fetch(server, headers={"Sec-Fetch-Site": ""})[0], 403)
        self.assertEqual(self.fetch(server, headers={"Origin": "https://outside.test"})[0], 403)
        self.assertEqual(self.fetch(server, headers={"Origin": f"http://localhost:{server.server_port}"})[0], 403)
        for allowed in ({"Sec-Fetch-Site": "same-origin"}, {"Sec-Fetch-Site": "none"}, {"Origin": server.origin}, {}):
            with self.subTest(allowed=allowed):
                self.assertEqual(self.fetch(server, headers=allowed)[0], 200)
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        self.addCleanup(connection.close)
        connection.request("GET", f"/api/artifact?run_id=r1&manifest=artifact-1&entry=0&t={server.media_token}"
                                  f"&t={server.media_token}")
        with connection.getresponse() as response:
            self.assertEqual(response.status, 403)
        # Reads stay read-only: no write method exists on the media route.
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        self.addCleanup(connection.close)
        connection.request("POST", f"/api/artifact?t={server.media_token}", "{}")
        with connection.getresponse() as response:
            self.assertIn(response.status, (403, 404, 405))

    def test_media_route_is_disabled_by_default(self):
        server = self.serve(media_enabled=False)
        self.assertEqual(self.fetch(server)[0], 404)
        page = self.fetch_page(server)
        self.assertNotIn(server.media_token, page)
        self.assertNotIn("media_token", embedded_json(page, "live-config"))
        default = viz_web.create_viz_server(db_path=self.db_path, repo_path=self.repo)
        self.addCleanup(default.server_close)
        self.assertFalse(default.media_enabled)

    def fetch_page(self, server):
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
        try:
            connection.request("GET", "/?run_id=r1")
            with connection.getresponse() as response:
                self.assertEqual(response.status, 200)
                self.assertIn("img-src 'self'", response.getheader("Content-Security-Policy"))
                self.assertIn("media-src 'self'", response.getheader("Content-Security-Policy"))
                return response.read().decode()
        finally:
            connection.close()

    def test_live_page_receives_only_the_media_token_when_enabled(self):
        server = self.serve()
        page = self.fetch_page(server)
        config = embedded_json(page, "live-config")
        self.assertEqual(config["media_token"], server.media_token)
        self.assertEqual(config["api_token"], server.token)
        self.assertIn('<div id="inspector-body"></div><section id="ui-media" hidden></section>', page)
        quiet = self.serve(focus_enabled=False)
        self.assertEqual(embedded_json(self.fetch_page(quiet), "live-config"), {"media_token": quiet.media_token})
        self.assertNotIn(quiet.token, self.fetch_page(quiet))

    def test_serve_viz_ui_enables_media(self):
        from unittest.mock import patch
        with patch.object(viz_web, "create_viz_server", side_effect=RuntimeError("stop")) as create:
            with self.assertRaises(RuntimeError):
                viz_web.serve_viz_ui(db_path=self.db_path, open_browser=False)
        self.assertTrue(create.call_args.kwargs["media_enabled"])


class OfflineHtmlTests(UiFixture):
    FORBIDDEN = ("api_token", "media_token", "/api/focus", "/api/artifact", "new EventSource")

    def test_view_script_and_offline_page_are_free_of_live_access(self):
        for entry in self.FORBIDDEN:
            self.assertNotIn(entry, viz_web._VIEW_JS)
        self.assertIn("/api/artifact", viz_web._LIVE_JS)
        self.assertIn("mediaUrl", viz_web._LIVE_JS)
        snapshot, _ = self.nodes()
        page = viz_web.render_standalone_html(snapshot, media_token="secret-media", api_token="secret-api",
                                              focus_enabled=True)
        for entry in (*self.FORBIDDEN, "secret-media", "secret-api"):
            self.assertNotIn(entry, page)
        data = embedded_json(page, "snapshot-data")
        run = next(node for node in data["nodes"] if node["id"] == "run/r1")
        self.assertEqual(run["data"]["ui_verify"]["manifest_id"], "artifact-1")
        self.assertIn("function renderUiMedia(", page)
        self.assertIn("视频仅在本机 hflow ui 会话中可播放", page)
        self.assertNotIn(str(self.home), json.dumps(run["data"]["ui_verify"]))

    def test_live_page_keeps_media_token_out_of_exported_snapshots(self):
        page = viz_web.render_standalone_html({"nodes": []}, live_sse=True, focus_enabled=True, api_token="a",
                                              media_token="m")
        self.assertEqual(embedded_json(page, "live-config"), {"focus_enabled": True, "api_token": "a",
                                                              "media_token": "m"})
        self.assertIn('key === "media_token"', page)
        self.assertEqual(viz_web._offline_data({"media_token": "m", "api_token": "a", "keep": 1}), {"keep": 1})

    def test_media_container_is_not_rebuilt_by_snapshot_updates(self):
        self.assertIn("inspectorBody.innerHTML", viz_web._VIEW_JS)
        self.assertNotIn("inspector.innerHTML", viz_web._VIEW_JS)
        self.assertRegex(viz_web._VIEW_JS, r"\[node\.id, uv\.manifest_id, uv\.decision, uv\.stale")
        self.assertIn("if (key === mediaKey) return;", viz_web._VIEW_JS)
        self.assertNotIn("innerHTML", viz_web._VIEW_JS[viz_web._VIEW_JS.index("function renderUiMedia("):
                                                       viz_web._VIEW_JS.index("function transform(")])
        self.assertIn("focus", viz_web._VIEW_JS[viz_web._VIEW_JS.index("const focusParam"):])

    def test_render_ui_media_paints_criteria_results_and_secondary_review(self):
        js = viz_web._VIEW_JS
        body = js[js.index("function renderUiMedia("):js.index("function transform(")]
        for token in (
            "criteria_results", "secondary_review", "功能标准", "ui-criterion", "ui-quote",
            "PASS", "FAIL", "UNVERIFIED", "timestamp_sec", "evidence", "双轨复核",
            '!("criteria_results" in uv)', '!("secondary_review" in uv)',
        ):
            self.assertIn(token, body)
        self.assertNotIn("innerHTML", body)
        self.assertIn("[node.id, uv.manifest_id, uv.decision, uv.stale", body)
        page = viz_web.render_standalone_html({"nodes": []})
        self.assertIn("function paintReview(", page)
        self.assertIn("criteria_results", page)
        self.assertIn("secondary_review", page)


if __name__ == "__main__":
    unittest.main()
