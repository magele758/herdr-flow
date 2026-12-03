from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import re
import select
import signal
import subprocess
import sys
import textwrap
import time
import unicodedata
import unittest
from unittest.mock import Mock, patch

from hflow.contracts import GraphEdge, GraphNode, GraphSnapshot
from hflow.viz_tui import (
    WatchState, build_watch_frame, render_graph_mermaid, render_graph_snapshot,
    render_graph_unicode, run_watch_tui,
)


def node(id_, kind, owner, label, status, **data):
    return GraphNode(id_, kind, owner, label, status, data)


def edge(kind, source, target, **data):
    return GraphEdge(f"{kind}/{source}/{target}/{data.get('seq', '')}", kind, source, target, data)


def graph(scope, id_, nodes, edges=()):
    return GraphSnapshot(scope, id_, "rev", {}, tuple(nodes), tuple(edges)).to_dict()


def fixtures():
    return {
        "decompose": graph("run", "d", [
            node("d", "run", None, "Build", "running", resolved_mode="decompose"),
            node("dt0", "task", "d", "Foundation", "accepted", layer=0, allowed_paths=["src/core"]),
            node("dt1", "task", "d", "Views", "blocked", layer=1, blocked_by=["Foundation"]),
            node("dt2", "task", "d", "API", "working", layer=1),
            node("dta", "attempt", "dt2", "Worker", "running", runner="cursor", terminal_id="term-d"),
        ], [edge("depends_on", "dt0", "dt1"), edge("depends_on", "dt0", "dt2")]),
        "race": graph("run", "r", [
            node("r", "run", None, "Compare candidates", "completed", resolved_mode="race"),
            node("rbase", "snapshot", "r", "Baseline", "frozen", base_sha="abc123"),
            node("r1", "attempt", "r", "Candidate A", "completed", runner="claude",
                 hypothesis="small patch", verify_status="pass", score=9),
            node("rs", "selection", "r", "Selection", "Best"),
        ], [edge("from_base", "rbase", "r1"), edge("candidate_result", "r1", "rs")]),
        "relay": graph("run", "l", [
            node("l", "run", None, "Continue work", "paused", resolved_mode="relay", next_checkpoint_id="next-2"),
            node("la", "attempt", "l", "Baton 1", "completed"),
            node("lc", "checkpoint", "l", "next-1", "completed", snapshot_sha="cab45"),
            node("lb", "attempt", "l", "Baton 2", "paused"),
        ], [edge("produces", "la", "lc"), edge("consumes", "lc", "lb")]),
        "pair": graph("run", "p", [
            node("p", "run", None, "Pair", "running", resolved_mode="pair"),
            node("pd", "attempt", "p", "Implement", "working", role="driver"),
            node("pn", "attempt", "p", "Review", "claimed", role="navigator"),
        ], [edge("mention", "pn", "pd", seq=12, acknowledged=False),
            edge("mention", "pd", "pn", seq=2, acknowledged=True)]),
        "audit": graph("run", "a", [
            node("a", "run", None, "Audit", "completed", resolved_mode="audit"),
            node("as", "snapshot", "a", "Subject", "frozen", subject_sha="aaaa"),
            node("aa", "attempt", "a", "Independent Audit", "completed"),
            node("av", "verdict", "aa", "Audit verdict", "fail", verdict_kind="independent_audit"),
            node("am", "verdict", "a", "Mainline verdict", "pass", verdict_kind="mainline"),
            node("ac", "comparison", "a", "Result", "mismatch"),
        ], [edge("audits", "as", "aa"), edge("produces", "aa", "av"),
            edge("compares", "av", "ac"), edge("compares", "am", "ac")]),
        "batch": graph("batch", "b", [
            node("b", "batch", None, "Legacy", "running", isolation="worktree"),
            node("bt", "task", "b", "Worker A", "working", owned_paths=["src/ui"]),
            node("ba", "attempt", "bt", "Round 1", "delivered", terminal_id="tid-1", runner="codex", ready_exists=True),
        ]),
    }


def pipe_snapshot():
    source = fixtures()
    snap = graph("repo", "example", [])
    for mode in ("race", "decompose", "relay", "audit"):
        snap["nodes"].extend(source[mode]["nodes"])
        snap["edges"].extend(source[mode]["edges"])
    snap["edges"].extend(e.to_dict() for e in (
        edge("continues", "r", "d", provenance="sha_handoff"),
        edge("continues", "d", "l", provenance="next"),
        edge("continues", "l", "a", provenance="verdict"),
    ))
    return snap


class RendererTests(unittest.TestCase):
    def test_formations_all_formats(self):
        cases = {
            "decompose": (["Layer 1 (width 2)", "! blocked", "allowed_paths=src/core", "runner=cursor",
                           "terminal_id=term-d", "blocked_by=Foundation", "depends_on: Foundation"], " --> "),
            "race": (["Baseline", "Candidates", "Selection", "+ Best", "runner=claude", "hypothesis=small patch",
                      "verify_status=pass", "score=9"], "-.->|candidate_result|"),
            "relay": (["Baton 1", "Next checkpoint", "cab45", "Baton 2", "--from-next next-2"], "-.->|consumes|"),
            "pair": (["Driver", "Navigator", "mention #2 (acked)", "mention #12 (unacked)"], "-.->|mention|"),
            "audit": (["Frozen subject", "Independent Audit", "Mainline verdict", "subject_sha=aaaa",
                       "comparison !=", "! mismatch"], "-.->|compares|"),
            "batch": (["batch", "isolation=worktree", "owned_paths=src/ui", "terminal_id=tid-1", "ready_exists=true",
                       "runner=codex"], "Worker A"),
            "pipe": (["Pipe", "W1 + race", "Best", "W2 * decompose", "1/3", "W3 . relay", "W4 + audit"],
                     "==>|sha_handoff|"),
        }
        for name, snapshot in {**fixtures(), "pipe": pipe_snapshot()}.items():
            with self.subTest(formation=name), patch.dict(os.environ, TERM="xterm"), patch("sys.stdout", Mock(encoding="UTF-8")):
                expected, connector = cases[name]
                unicode = render_graph_snapshot(snapshot, width=120)
                ascii_ = render_graph_snapshot(snapshot, fmt="ascii", width=120)
                mermaid = render_graph_snapshot(snapshot, fmt="mermaid")
                for result in (unicode, ascii_):
                    for want in expected:
                        self.assertIn(want, result)
                    self.assertNotIn("\x1b", result)
                    self.assertEqual(name == "pipe", result.startswith("Pipe\n"))
                self.assertTrue(ascii_.isascii())
                self.assertTrue(mermaid.startswith("flowchart LR\n"))
                self.assertIn(connector, mermaid)
                self.assertEqual(name == "pipe", "subgraph" in mermaid)
                self.assertEqual(json.loads(render_graph_snapshot(snapshot, fmt="json")), snapshot)
        pipe = pipe_snapshot()
        strip = render_graph_unicode(pipe, width=80).splitlines()
        self.assertIn("──▶ sha", "\n".join(strip[1:4]))
        self.assertIn("──▶ next", "\n".join(strip[1:4]))
        self.assertIn("──▶ verdict", "\n".join(strip[1:4]))
        self.assertIn("==>|next|", render_graph_mermaid(pipe))
        self.assertIn("==>|verdict|", render_graph_mermaid(pipe))
        pipe["edges"] = [e for e in pipe["edges"] if e["kind"] != "continues"]
        self.assertNotIn("Pipe", render_graph_unicode(pipe))

    def test_status_symbols(self):
        groups = {
            "+": "completed accepted integrated pass Best unique_pass match_pass frozen",
            "*": "running working claimed delivered verified preflight",
            ".": "queued runnable planned pending paused awaiting_closeout",
            "!": "failed blocked error fail no_best mismatch stale timeout cancelled",
            "?": "new_state",
        }
        snapshot = graph("run", "r", [node(status, "attempt", None, "item", status)
                                      for statuses in groups.values() for status in statuses.split()])
        out = render_graph_unicode(snapshot)
        for symbol, statuses in groups.items():
            for status in statuses.split():
                self.assertIn(f"{symbol} {status} ", out)

    def test_width_and_clean_text(self):
        label = "彩色\x1b[31m红\x1b[0m\x9b2J\x1b]0;HIDDEN\x07\x90HIDDEN\x9c\x00\x7f‮\n行" + "测试" * 75
        snapshot = graph("run", "wide", [node("r", "run", None, label, "running", resolved_mode="solo")])
        for width in (60, 80, 120):
            for ascii_only in (False, True):
                with self.subTest(width=width, ascii=ascii_only):
                    line = render_graph_unicode(snapshot, width=width, ascii_only=ascii_only)
                    # No reliance on the production width helper.
                    self.assertLessEqual(sum(2 if unicodedata.east_asian_width(c) in "FW" else 1 for c in line), width - 1)
                    self.assertNotIn("HIDDEN", line)
                    self.assertNotRegex(line, r"[\x00-\x1f\x7f-\x9f‮]")
                    expected = "彩色红 行"
                    if ascii_only:
                        expected = expected.encode("ascii", "backslashreplace").decode("ascii")
                    self.assertIn(expected, line)
                    self.assertTrue(line.endswith("..." if ascii_only else "…"))
            for line in render_graph_unicode(pipe_snapshot(), width=width).splitlines():
                self.assertLessEqual(sum(2 if unicodedata.east_asian_width(c) in "FW" else 1 for c in line), width - 1)

    def test_mermaid_escapes_syntax_and_keeps_ids_stable(self):
        payload = '\"]\nclick n0 "bad" <img>&|#34;`'
        snapshot = graph("repo", "test", [node("z ]", "run", None, payload, "unknown"),
                                          node("a%", "run", None, "Base", "pass")],
                         [edge("continues", "a%", "z ]", provenance='next|"<')])
        result = render_graph_mermaid(snapshot)
        self.assertIn('n0["#43; pass Base"]', result)
        self.assertIn('n1["#63; unknown #34;#93; click', result)
        self.assertIn("#60;img#62;#38;#124;#35;34#59;#96;", result)
        self.assertIn("n0 ==>|next#124;#34;#60;| n1", result)
        self.assertNotRegex(result, r"(?m)^\s*click\b|<[^>]+>")
        snapshot["nodes"].reverse()
        self.assertEqual(result, render_graph_mermaid(snapshot))

    def test_format_fallbacks(self):
        snapshot = fixtures()["relay"]
        ascii_ = render_graph_snapshot(snapshot, fmt="ascii")
        for encoding, term in (("UTF-8", "dumb"), ("cp1252", "xterm")):
            with patch.dict(os.environ, TERM=term), patch("sys.stdout", Mock(encoding=encoding)):
                self.assertEqual(render_graph_snapshot(snapshot), ascii_)
        with self.assertRaises(ValueError):
            render_graph_snapshot(snapshot, fmt="unknown")


class WatchTests(unittest.TestCase):
    def setUp(self):
        self.snapshot = graph("run", "run-a", [
            node("run/r", "run", None, "Project", "running", resolved_mode="solo", base_sha="abc",
                 recent_events=[{"seq": 7, "type": "job.started"}]),
            node("attempt/r/a", "attempt", "run/r", "Selected Work", "running", terminal_id="tid/a", runner="cursor",
                 host="local", subject_sha="def", verify_status="pass", decision="pass", score=4,
                 blocked_by=["task-b"], allowed_paths=["src"]),
        ])
        self.state = WatchState()
        self.state.update_snapshot(self.snapshot)

    def frame(self):
        return "\n".join(build_watch_frame(self.state, width=80, height=24))

    def test_selection_split_keys_views_callbacks_and_stale(self):
        state = self.state
        self.assertEqual(state.selected_id, "run/r")
        state.feed_input(b"\x1b", now=1)
        state.feed_input(b"[", now=1.03)
        self.assertEqual(state.selected_id, "run/r")
        state.feed_input(b"B", now=1.05)
        self.assertEqual(state.selected_id, "attempt/r/a")
        self.assertRegex(self.frame(), r"(?m)^>.*Selected Work")
        state.update_snapshot({**self.snapshot, "nodes": self.snapshot["nodes"][::-1]})
        self.assertEqual(state.selected_id, "attempt/r/a")
        state.feed_input(b"\x1b[A", now=2)
        self.assertEqual(state.selected_id, "run/r")
        state.feed_input(b"jkjv", now=2.1)
        self.assertEqual(state.view, "evidence")
        for field in ("runner=cursor", "host=local", "base_sha=abc", "subject_sha=def", "verify_status=pass",
                      "decision=pass", "score=4", "blocked_by=task-b", "allowed_paths=src", "type=job.started"):
            self.assertIn(field, self.frame())
        state.handle_key("v")
        self.assertEqual(state.view, "graph")
        state.handle_key("m")
        self.assertIn("flowchart LR", self.frame())
        state.handle_key("m")
        self.assertEqual(state.view, "graph")
        peek = Mock(return_value="\x1b[31mRead-only\x1b[0m\r\nLast line")
        focus = Mock(return_value=(True, "Herdr pane"))
        state.feed_input(b"\rf", now=3, peek_callback=peek, focus_callback=focus)
        peek.assert_called_once_with("tid/a")
        focus.assert_called_once_with("tid/a")
        self.assertIn("Read-only\nLast line", self.frame())
        self.assertIn("Focused: Herdr pane", self.frame())
        state.feed_input(b"\x1b", now=4)
        state.feed_input(b"", now=4.2)
        self.assertEqual(state.view, "graph")
        state.handle_key("k")
        state.handle_key("p", peek_callback=peek)
        self.assertEqual(peek.call_count, 1)
        self.assertIn("job.started", self.frame())
        state.handle_key("escape")
        state.refresh_requested = False
        state.handle_key("r")
        self.assertTrue(state.refresh_requested)
        state.disconnect(ConnectionError("daemon offline"))
        self.assertIn("STALE", self.frame())
        self.assertIn("Selected Work", self.frame())
        state.update_snapshot({"unchanged": True, "live": {"status": "unavailable"}})
        self.assertIn("STALE", self.frame())
        state.update_snapshot({"unchanged": True, "live": {"status": "ok"}})
        self.assertNotIn("STALE", self.frame())
        state.handle_key("q")
        self.assertTrue(state.quit_requested)

    def test_non_tty_fetches_once_and_prints_static_frame(self):
        output, errors = StringIO(), StringIO()
        fetch = Mock(return_value=self.snapshot)
        with redirect_stdout(output), redirect_stderr(errors), patch("sys.stdin", StringIO()):
            self.assertEqual(run_watch_tui(fetch, batch_id="batch-a"), 0)
        fetch.assert_called_once_with("batch-a")
        self.assertIn("hflow graph", errors.getvalue())
        self.assertIn("Selected Work", output.getvalue())
        self.assertNotIn("\x1b", output.getvalue())
        with redirect_stdout(StringIO()), redirect_stderr(errors), patch("sys.stdin", StringIO()):
            self.assertEqual(run_watch_tui(Mock(side_effect=OSError("offline"))), 0)
        self.assertIn("STALE: offline", errors.getvalue())


@unittest.skipUnless(os.name == "posix", "requires a POSIX PTY")
class PtyTests(unittest.TestCase):
    def test_pty_refresh_resize_and_terminal_restoration(self):
        import fcntl
        import pty
        import struct
        import termios

        script = textwrap.dedent("""\
            import sys
            import os
            from hflow import viz_tui

            def fetch(_):
                return {'nodes': [{'id': 'a', 'kind': 'task', 'label': 'Project', 'status': 'completed'},
                                  {'id': 'b', 'kind': 'attempt', 'label': 'Worker', 'status': 'running'}]}

            if sys.argv[1] == 'error':
                get_size = viz_tui.os.get_terminal_size
                first = True
                def fail_size(fd):
                    global first
                    if not first:
                        raise RuntimeError('simulated output error')
                    first = False
                    return get_size(fd)
                viz_tui.os.get_terminal_size = fail_size
            try:
                viz_tui.run_watch_tui(fetch, poll_interval=15)
            except RuntimeError as error:
                if sys.argv[1] != 'error':
                    raise
                print(error)
            """)
        root = Path(__file__).resolve().parents[1]
        env = {**os.environ, "PYTHONPATH": str(root / "src"), "TERM": "xterm", "PYTHONIOENCODING": "utf-8"}
        for action in ("q", "ctrl-c", "sigint", "sigterm", "error"):
            with self.subTest(action=action):
                master, slave = pty.openpty()
                self.addCleanup(os.close, master)
                self.addCleanup(os.close, slave)
                fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 16, 80, 0, 0))
                original = termios.tcgetattr(slave)
                child = subprocess.Popen([sys.executable, "-c", script, action], stdin=slave, stdout=slave,
                                         stderr=slave, env=env, cwd=root)
                output = bytearray()

                def read_until(needle):
                    deadline = time.monotonic() + 5
                    while needle not in output:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0 or not select.select([master], [], [], remaining)[0]:
                            self.fail(f"Did not read {needle!r}: {bytes(output)!r}")
                        output.extend(os.read(master, 65536))

                try:
                    read_until(b"hflow watch | Graph")
                    self.assertNotEqual(termios.tcgetattr(slave), original)
                    if action == "q":
                        os.write(master, b"\x1b[")
                        os.write(master, b"Bv")
                        read_until(b"id=b")
                        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 10, 60, 0, 0))
                        child.send_signal(signal.SIGWINCH)
                        read_until(b"\x1b[10;1H\x1b[2K[/] scroll")
                        os.write(master, b"q")
                    elif action == "ctrl-c":
                        os.write(master, b"\x03")
                    elif action == "sigint":
                        child.send_signal(signal.SIGINT)
                    elif action == "sigterm":
                        child.send_signal(signal.SIGTERM)
                    else:
                        os.write(master, b"r")
                        read_until(b"simulated output error")
                    self.assertEqual(child.wait(timeout=5), 0)
                    read_until(b"\x1b[?25h\x1b[?1049l")
                    self.assertIn(b"\x1b[?1049h\x1b[?25l", output)
                    self.assertEqual(termios.tcgetattr(slave), original)
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
