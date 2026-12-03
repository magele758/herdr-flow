import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from hflow import graph, v1_driver
from hflow.comms import EventComms
from hflow.contracts import AuditVerdict, BoardTask, ExecutionSpec, NextCheckpoint, TaskBoard, VerifyResult
from hflow.ledger import Ledger


class GraphTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name).resolve()
        self.repo = str(self.home / "repo")
        self.db_path = self.home / "ledger ?#.db"
        self.ledger = Ledger(self.db_path)
        self.comms = EventComms(self.ledger)
        self.home_patch = patch("pathlib.Path.home", return_value=self.home)
        self.home_patch.start()
        self.addCleanup(self.home_patch.stop)

    def run_record(self, run_id, formation="solo", *, base="base", repo=None, status="completed", summary=None, **spec):
        self.ledger.create_run(
            ExecutionSpec("task", "project", repo or self.repo, run_id, "description", formation=formation, **spec),
            run_id=run_id, base_sha=base, resolved_mode=formation,
        )
        self.ledger.update_run_status(run_id, status, summary=summary or {})

    def attempt(self, run_id, attempt_id, task="task", role="worker", sha="", terminal=""):
        self.ledger.register_attempt(run_id, task, attempt_id, runner="codex", role=role)
        self.ledger.update_attempt(attempt_id, subject_sha=sha, terminal_id=terminal)

    def verdict(self, run_id, verdict_id, decision, *, kind="mainline", sha="subject", attempt="", task="task"):
        verdict = AuditVerdict(
            decision == "pass", True, "codex", decision, verdict_id=verdict_id, run_id=run_id,
            task_id=task, attempt_id=attempt, subject_sha=sha, kind=kind, decision=decision,
        )
        self.ledger.save_verdict(verdict)

    def checkpoint(self, run_id, checkpoint_id, attempt, *, sha="checkpoint", previous="", round_number=1):
        self.ledger.save_next_checkpoint(NextCheckpoint(
            checkpoint_id, run_id, "task", attempt, "base", sha, "branch", "codex",
            previous_checkpoint_id=previous, round=round_number, verify_passed=True,
        ))

    def nodes(self, snapshot):
        nodes = {node["id"]: node for node in snapshot["nodes"]}
        self.assertEqual(list(nodes), sorted(nodes))
        self.assertEqual([edge["id"] for edge in snapshot["edges"]], sorted(edge["id"] for edge in snapshot["edges"]))
        for node in nodes.values():
            if node["owner"] is not None:
                self.assertIn(node["owner"], nodes)
        for edge in snapshot["edges"]:
            self.assertIn(edge["from"], nodes)
            self.assertIn(edge["to"], nodes)
        return nodes

    def edges(self, snapshot, kind):
        return {(edge["from"], edge["to"]): edge["data"] if "data" in edge else {}
                for edge in snapshot["edges"] if edge["kind"] == kind}

    def test_read_only_and_missing_db(self):
        self.run_record("solo")
        # Check writes in a fixture without SQLite-managed WAL sidecar files.
        with sqlite3.connect(self.db_path) as connection:
            connection.execute("PRAGMA journal_mode=DELETE").fetchone()
        connection.close()
        before = {path.name: path.read_bytes() for path in self.home.glob("*.db*")}
        with patch.object(graph.sqlite3, "connect", wraps=sqlite3.connect) as connect:
            self.assertEqual(graph.build_run_graph(self.db_path, "solo")["scope"]["kind"], "run")
            connect.assert_called_once_with(
                self.db_path.as_uri() + "?mode=ro", uri=True, timeout=2.0,
            )
        self.assertEqual(before, {path.name: path.read_bytes() for path in self.home.glob("*.db*")})
        missing = self.home / "never-created" / "ledger.db"
        with self.assertRaisesRegex(FileNotFoundError, "Ledger database not found"):
            graph.build_run_graph(missing, "solo")
        with self.assertRaisesRegex(FileNotFoundError, "Ledger database not found"):
            graph.read_run_events_page(missing, "solo")
        self.assertEqual(graph.list_viz_index(missing, repo_path=self.repo)["items"], [])
        self.assertFalse(missing.parent.exists())
        with self.assertRaisesRegex(ValueError, "Unknown run"):
            graph.build_run_graph(self.db_path, "unknown")

    def test_revision_encodes_ids_and_ignores_array_order_and_live(self):
        snapshot = {"revision": "old", "live": {"status": "ok"},
                    "nodes": [{"id": "二"}, {"id": "A"}], "edges": [{"id": "B"}, {"id": "A"}]}
        expected = '{"edges":[{"id":"A"},{"id":"B"}],"nodes":[{"id":"A"},{"id":"二"}]}'.encode()
        self.assertEqual(graph.compute_graph_revision(snapshot), "sha256:" + hashlib.sha256(expected).hexdigest())
        self.assertEqual(graph.encode_id_segment("界/a|b%"), "%E7%95%8C%2Fa%7Cb%25")
        self.assertEqual(snapshot["nodes"][0]["id"], "二")
        with self.assertRaises(ValueError):
            graph.compute_graph_revision({"score": float("nan")})

    def test_decompose_diamond_and_failed_dependency(self):
        self.run_record("dag", "decompose")
        tasks = [
            BoardTask("root", "Root", status="accepted", accepted_sha="init"),
            BoardTask("left", "Left", depends_on=["root"], status="failed", active_attempt_id="failure",
                      allowed_paths=["src/left"]),
            BoardTask("right", "Right", depends_on=["root"], status="integrated"),
            BoardTask("join", "Join", depends_on=["left", "right"], status="blocked"),
        ]
        self.ledger.save_board(TaskBoard("dag", tasks=tasks))
        self.attempt("dag", "failure", "left", "shard")
        self.attempt("dag", "unmatched", "unknown", "integrator")
        graph_result = graph.build_run_graph(self.db_path, "dag")
        nodes = self.nodes(graph_result)
        self.assertEqual([nodes[f"task/dag/{task.id}"]["data"]["layer"] for task in tasks], [0, 1, 1, 2])
        self.assertEqual(nodes["task/dag/join"]["data"]["blocked_by"], ["left"])
        self.assertEqual(nodes["task/dag/left"]["data"]["active_attempt_id"], "failure")
        self.assertEqual(nodes["task/dag/root"]["data"]["accepted_sha"], "init")
        self.assertEqual(nodes["task/dag/left"]["data"]["allowed_paths"], ["src/left"])
        self.assertEqual(nodes["attempt/dag/failure"]["owner"], "task/dag/left")
        self.assertEqual(nodes["attempt/dag/unmatched"]["owner"], "run/dag")
        self.assertEqual({(a.rsplit("/", 1)[1], b.rsplit("/", 1)[1])
                          for a, b in self.edges(graph_result, "depends_on")},
                         {("root", "left"), ("root", "right"), ("left", "join"), ("right", "join")})

    def test_race_candidates_and_selection_states(self):
        self.run_record("race", "race", status="running")
        candidates = []
        for number in range(1, 4):
            attempt_id = f"a-{number}"
            sha = str(number) * 40
            self.attempt("race", attempt_id, role="candidate", sha=sha)
            self.ledger.save_verify_result("race", "task", attempt_id, VerifyResult("candidate", "test", sha, "pass"))
            self.ledger.append_event(
                "race", "briefing.ready", "coordinator", attempt_id=attempt_id,
                payload={"constraints": [f"探索假设：hypothesis-{number}"]},
            )
            self.verdict("race", f"candidate-{number}", "pass", kind="candidate", sha=sha, attempt=attempt_id)
            candidates.append({
                "attempt_id": attempt_id, "hypothesis": f"hypothesis-{number}", "verification": {"status": "pass"},
                "audit": {"decision": "pass", "score": number, "verdict_id": f"candidate-{number}"},
            })
        snapshot = graph.build_run_graph(self.db_path, "race")
        self.assertEqual(self.nodes(snapshot)["selection/race"]["status"], "pending")
        self.assertEqual(self.nodes(snapshot)["attempt/race/a-1"]["data"]["hypothesis"], "hypothesis-1")
        self.assertEqual(len(self.edges(snapshot, "from_base")), 3)
        self.assertEqual(len(self.edges(snapshot, "candidate_result")), 3)
        for status in ("Best", "unique_pass", "no_best"):
            with self.subTest(status=status):
                winner = candidates[-1] if status != "no_best" else None
                self.ledger.update_run_status("race", "completed", summary={
                    "outcome": status, "winner": winner, "candidates": candidates,
                })
                nodes = self.nodes(graph.build_run_graph(self.db_path, "race"))
                self.assertEqual(nodes["selection/race"]["status"], status)
                self.assertEqual(nodes["selection/race"]["data"]["winner_attempt_id"], "a-3" if winner else None)
                data = nodes["attempt/race/a-3"]["data"]
                self.assertEqual(
                    (data["runner"], data["hypothesis"], data["verify_status"], data["decision"], data["score"], data["verdict_id"]),
                    ("codex", "hypothesis-3", "pass", "pass", 3, "candidate-3"),
                )

    def test_relay_checkpoint_chain_and_paused_handoff(self):
        self.run_record("relay", "relay", status="paused", summary={"next_checkpoint_id": "second"})
        self.attempt("relay", "baton-1", role="relay")
        self.attempt("relay", "baton-2", role="relay")
        self.checkpoint("relay", "first", "baton-1")
        self.ledger.consume_next_checkpoint("first", "baton-2")
        self.checkpoint("relay", "second", "baton-2", round_number=2, previous="first")

        snapshot = graph.build_run_graph(self.db_path, "relay")
        nodes = self.nodes(snapshot)
        self.assertEqual(nodes["run/relay"]["data"]["next_checkpoint_id"], "second")
        self.assertEqual(nodes["checkpoint/second"]["status"], "paused")
        data = nodes["checkpoint/second"]["data"]
        self.assertEqual((data["previous_checkpoint_id"], data["round"], data["verify_passed"], data["done"]),
                         ("first", 2, True, False))
        self.assertEqual(set(self.edges(snapshot, "produces")), {
            ("attempt/relay/baton-1", "checkpoint/first"), ("attempt/relay/baton-2", "checkpoint/second"),
        })
        self.assertIn(("checkpoint/first", "attempt/relay/baton-2"), self.edges(snapshot, "consumes"))

    def test_pair_mentions_resolve_roles_and_ack(self):
        self.run_record("pair", "pair")
        self.attempt("pair", "driver", role="driver")
        self.attempt("pair", "nav", role="navigator")
        outward = self.comms.send_mention(
            "pair", actor="driver", to="navigator", text="review", attempt_id="driver", wakeup=False,
        )
        reply = self.comms.send_mention(
            "pair", actor="navigator", to="driver", text="pass", attempt_id="nav", in_reply_to=outward.event_id, wakeup=False,
        )
        self.comms.ack_mention("pair", outward.event_id, actor="navigator")

        snapshot = graph.build_run_graph(self.db_path, "pair")
        nodes = self.nodes(snapshot)
        self.assertEqual(nodes["attempt/pair/nav"]["data"]["role"], "navigator")
        edges = self.edges(snapshot, "mention")
        self.assertEqual(edges["attempt/pair/driver", "attempt/pair/nav"], {
            "event_id": outward.event_id, "seq": outward.seq, "in_reply_to": "", "acknowledged": True,
        })
        self.assertEqual(edges["attempt/pair/nav", "attempt/pair/driver"]["in_reply_to"], outward.event_id)
        self.assertFalse(edges["attempt/pair/nav", "attempt/pair/driver"]["acknowledged"])
        self.assertIn(f"mention|attempt/pair/nav|attempt/pair/driver|{reply.event_id}",
                      {edge["id"] for edge in snapshot["edges"]})

    def test_audit_pending_and_five_comparison_outcomes(self):
        self.run_record("main")
        self.verdict("main", "main-verdict", "pass")
        for outcome in ("pending", "match_pass", "match_fail", "mismatch", "inconclusive", "stale"):
            with self.subTest(outcome=outcome):
                run_id = f"audit-{outcome}"
                verdict_id = f"verdict-{outcome}"
                attempt = f"attempt-{outcome}"
                self.run_record(run_id, "audit", base="subject", mainline_verdict_ref="main-verdict")
                self.attempt(run_id, attempt, role="auditor", sha="subject")
                self.verdict(run_id, verdict_id, "pass", kind="independent_audit", attempt=attempt)
                if outcome != "pending":
                    comparison = {"mainline_verdict_id": "main-verdict", "audit_verdict_id": verdict_id, "outcome": outcome}
                    self.ledger.append_event(run_id, "verdict.compared", "coordinator", payload=comparison)
                snapshot = graph.build_run_graph(self.db_path, run_id, include_lineage=False)
                nodes = self.nodes(snapshot)
                comparison_id = f"comparison/{run_id}/main-verdict/{verdict_id}"
                self.assertEqual(nodes[comparison_id]["status"], outcome)
                self.assertEqual(nodes[f"snapshot/{run_id}/subject"]["data"]["subject_sha"], "subject")
                self.assertIn((f"snapshot/{run_id}/subject", f"attempt/{run_id}/{attempt}"), self.edges(snapshot, "audits"))
                self.assertIn((f"attempt/{run_id}/{attempt}", f"verdict/{verdict_id}"), self.edges(snapshot, "produces"))
                self.assertEqual(set(self.edges(snapshot, "compares")), {
                    ("verdict/main-verdict", comparison_id), (f"verdict/{verdict_id}", comparison_id),
                })

    def test_pipe_priority_consumption_and_shared_unchanged_head(self):
        self.run_record("unchanged", base="shared", summary={"verified_sha": "shared"})
        self.run_record("also-shared", base="shared", summary={"subject_sha": "shared"})
        self.run_record("sha-source", base="older", summary={"winner": {"subject_sha": "checkpoint"}})
        self.run_record("origin", "relay", base="start")
        self.attempt("origin", "producer", role="relay")
        self.checkpoint("origin", "next-ref", "producer")
        self.verdict("origin", "mainline", "pass", sha="checkpoint")
        self.run_record("resumed", "relay", base="checkpoint", from_next="next-ref", mainline_verdict_ref="mainline")
        self.attempt("resumed", "consumer", role="relay")
        self.ledger.consume_next_checkpoint("next-ref", "consumer")
        self.run_record("not-consumer", "relay", base="checkpoint", from_next="next-ref")
        self.run_record("audited", "audit", base="checkpoint", mainline_verdict_ref="mainline")
        self.run_record("sha-follow", base="checkpoint")
        self.run_record("different-repo", "relay", base="checkpoint", from_next="next-ref", repo=self.repo + "-other")
        self.run_record("wrong-subject", "audit", base="different", mainline_verdict_ref="mainline")
        self.run_record("before-producer", "relay", base="early", from_next="late-next")
        self.run_record("late", "relay")
        self.attempt("late", "producer-2", role="relay")
        self.checkpoint("late", "late-next", "producer-2")

        snapshot = graph.build_repo_graph(self.db_path, self.repo, include_batches=False)
        self.nodes(snapshot)
        self.assertEqual(self.edges(snapshot, "continues"), {
            ("run/origin", "run/resumed"): {"provenance": "next", "ref_id": "next-ref",
                                           "snapshot_sha": "checkpoint", "consumed": True},
            ("run/origin", "run/not-consumer"): {"provenance": "next", "ref_id": "next-ref",
                                                "snapshot_sha": "checkpoint", "consumed": False},
            ("run/origin", "run/audited"): {"provenance": "verdict", "ref_id": "mainline", "subject_sha": "checkpoint"},
            ("run/sha-source", "run/sha-follow"): {"provenance": "sha_handoff", "subject_sha": "checkpoint"},
        })
        chain = graph.build_run_graph(self.db_path, "resumed")
        self.assertIn(("checkpoint/next-ref", "attempt/resumed/consumer"), self.edges(chain, "consumes"))
        self.assertNotIn("run/sha-source", self.nodes(chain))
        isolated = graph.build_run_graph(self.db_path, "different-repo")
        self.assertEqual(self.edges(isolated, "continues"), {})

    def test_sha_handoff_uses_merge_announcement_and_literal_target_fallback(self):
        self.run_record("merge", base="start", summary={"verified_sha": "start"})
        self.comms.announce_merge(
            "merge", operation_id="one", target_ref="main", before_sha="start", after_sha="after",
            included_tasks=[], notify_active=False,
        )
        self.run_record("follow", base="", target_sha="after")
        snapshot = graph.build_run_graph(self.db_path, "follow")
        self.assertEqual(self.edges(snapshot, "continues"), {
            ("run/merge", "run/follow"): {"provenance": "sha_handoff", "subject_sha": "after"},
        })

    def legacy_files(self, batch_id="legacy-batch"):
        folder = v1_driver.state_root_for_repo(self.repo) / batch_id
        folder.mkdir(parents=True)
        state = {
            "batch_id": batch_id, "repo_root": self.repo, "base_sha": "base", "isolation": "shared",
            "workers": [{"name": "one", "runner": "codex", "tid": "term-1", "owned_paths": ["src/x"],
                         "branch": "worker/one", "round": 2}],
        }
        (folder / "state.json").write_text(json.dumps(state))
        (folder / "ready-one-r1").touch()
        return folder

    def test_legacy_batch_projects_only_current_round_and_merges_into_repo_graph(self):
        folder = self.legacy_files()
        snapshot = graph.build_batch_graph(self.repo, "legacy-batch")
        self.assertEqual(snapshot["scope"], {"kind": "batch", "id": "legacy-batch"})
        attempt_id = "attempt/legacy/legacy-batch/one/r2"
        node = self.nodes(snapshot)[attempt_id]
        self.assertEqual(node["owner"], "task/legacy/legacy-batch/one")
        self.assertEqual(node["data"], {
            "name": "one", "round": 2, "runner": "codex", "terminal_id": "term-1",
            "owned_paths": ["src/x"], "isolation": "shared", "branch": "worker/one", "ready_exists": False,
        })
        (folder / "ready-one-r2").touch()
        repo = graph.build_repo_graph(self.db_path, self.repo)
        self.assertTrue(self.nodes(repo)[attempt_id]["data"]["ready_exists"])
        self.assertNotIn(attempt_id, self.nodes(graph.build_repo_graph(self.db_path, self.repo, include_batches=False)))
        with self.assertRaises(FileNotFoundError):
            graph.build_batch_graph(self.repo, "missing")
        with self.assertRaises(ValueError):
            graph.build_batch_graph(self.repo, "../../another-batch")

    def test_solo_recent_event_aliases_are_folded_and_events_page_is_stable(self):
        self.run_record("solo")
        self.attempt("solo", "worker", sha="one")
        self.ledger.save_verify_result("solo", "task", "worker", VerifyResult("test", "cmd", "one", "pass"))
        self.verdict("solo", "solo-verdict", "pass", sha="one", attempt="worker")
        for _ in range(20):
            self.ledger.append_event("solo", "progress", "worker")
        canonical = self.ledger.append_event("solo", "job.finished", "worker", attempt_id="worker")
        self.ledger.append_event("solo", "worker_completed", "worker", attempt_id="worker")
        snapshot = graph.build_run_graph(self.db_path, "solo")
        nodes = self.nodes(snapshot)
        recent = nodes["run/solo"]["data"]["recent_events"]
        self.assertEqual(len(recent), 20)
        self.assertEqual([event["seq"] for event in recent], list(range(2, 22)))
        self.assertEqual(recent[-1]["event_id"], canonical.event_id)
        self.assertIn("verdict/solo-verdict", nodes)
        self.assertEqual(nodes["attempt/solo/worker"]["data"]["verify_status"], "pass")
        self.assertEqual(snapshot["event_cursors"], {"solo": 22})
        page = graph.read_run_events_page(self.db_path, "solo", after_seq=18, limit=2)
        self.assertEqual([event["seq"] for event in page["events"]], [19, 20])
        self.assertEqual(page["high_watermark"], 22)
        self.assertEqual(page["next_after_seq"], 20)
        self.assertTrue(page["has_more"])
        self.ledger.append_event("solo", "new.event", "worker")
        tail = graph.read_run_events_page(self.db_path, "solo", after_seq=20, through_seq=page["high_watermark"])
        self.assertEqual([event["seq"] for event in tail["events"]], [21, 22])
        self.assertFalse(tail["has_more"])
        exhausted = graph.read_run_events_page(self.db_path, "solo", after_seq=22, through_seq=22)
        self.assertEqual((exhausted["next_after_seq"], exhausted["events"]), (22, []))

    def test_live_conditional_overlay_and_timeout(self):
        self.run_record("solo")
        self.attempt("solo", "worker", terminal="term-1")
        self.attempt("solo", "not-prefix-match", terminal="term")
        snapshot = graph.build_run_graph(self.db_path, "solo")
        replies = {
            "hc": {"terminals": [{"address": "term-1", "status": {"state": "idle"}}]},
            "ls": {"spaces": [{"tabs": [{"id": "tab", "terminals": [{"terminal": "term-1", "pane": "pane"}]}]}]},
        }

        def subprocess_result(command, **kwargs):
            self.assertEqual(kwargs["timeout"], 2.0)
            key = "hc" if command[-1] == "--json" else "ls"
            return subprocess.CompletedProcess(command, 0, json.dumps(replies[key]))

        with patch.object(graph.subprocess, "run", side_effect=subprocess_result) as run:
            conditional = graph.build_run_graph(self.db_path, "solo", live=True, if_revision=snapshot["revision"])
        self.assertEqual(run.call_count, 2)
        self.assertTrue(conditional["unchanged"])
        self.assertNotIn("nodes", conditional)
        self.assertEqual(conditional["revision"], snapshot["revision"])
        self.assertEqual(conditional["live"]["terminals"], {
            "attempt/solo/worker": {"address": "term-1", "status": "idle", "pane_id": "pane", "tab_id": "tab"},
        })
        with patch.object(graph.subprocess, "run", side_effect=subprocess.TimeoutExpired("hc", 2)) as run:
            unavailable = graph.build_run_graph(self.db_path, "solo", live=True)
        run.assert_called_once()
        self.assertEqual(unavailable["live"]["status"], "unavailable")
        self.assertEqual(unavailable["revision"], snapshot["revision"])

    def test_publish_is_atomic_and_preserves_active_run_and_batch(self):
        self.run_record("up", base="start", summary={"verified_sha": "finish"})
        self.run_record("run #?", base="finish")
        self.legacy_files()
        cache = self.home / "cache"
        original_replace = graph.os.replace
        writes = []

        def observe_replace(source, destination):
            destination = Path(destination)
            self.assertEqual(Path(source).parent, destination.parent)
            json.loads(Path(source).read_text())
            writes.append(destination)
            original_replace(source, destination)

        with patch.object(graph.os, "replace", side_effect=observe_replace):
            run = graph.publish_viz_snapshot(self.db_path, run_id="run #?", viz_dir=cache)
            batch = graph.publish_viz_snapshot(self.db_path, batch_id="legacy-batch", repo_path=self.repo, viz_dir=cache)
        index_path = cache / "index.json"
        self.assertEqual(writes, [
            cache / "runs/run%20%23%3F.json", index_path, cache / "batches/legacy-batch.json", index_path,
        ])
        index = json.loads(index_path.read_text())
        self.assertEqual(index["active_run_id"], "run #?")
        self.assertEqual(index["active_batch_id"], "legacy-batch")
        self.assertEqual({row["id"] for row in index["items"]}, {"up", "run #?", "legacy-batch"})
        self.assertEqual(index["pipes"][0]["data"]["provenance"], "sha_handoff")
        self.assertEqual(json.loads(Path(run["snapshot_path"]).read_text())["revision"], run["revision"])
        self.assertEqual(json.loads(Path(batch["snapshot_path"]).read_text())["scope"]["kind"], "batch")
        self.assertFalse(list(cache.rglob(".ledger-*")))


if __name__ == "__main__":
    unittest.main()
