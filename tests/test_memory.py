import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from hflow.contracts import AuditVerdict, BoardTask, EventEnvelope, NextCheckpoint
from hflow.ledger import LedgerConflictError
from hflow.memory import (
    MemoryValidationError,
    SharedMemory,
    _ScopePattern,
    compare_verdicts,
    compile_scope_matcher,
    freeze_git_snapshot,
    materialize_worktree,
    parse_strict_verdict_json,
    path_matches_scope,
    paths_overlap,
    validate_board_dag,
)


class GitSnapshotTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "Snapshot Test")
        self.git("config", "user.email", "snapshot@example.invalid")
        self.git("config", "commit.gpgsign", "false")
        hydration_env = patch.dict(os.environ)
        hydration_env.start()
        self.addCleanup(hydration_env.stop)
        os.environ.pop("HFLOW_WORKSPACE_HYDRATION", None)
        (self.repo / ".gitignore").write_text("node_modules/\ndist/\n", encoding="utf-8")
        (self.repo / "tracked.txt").write_text("HEAD contents\n", encoding="utf-8")
        (self.repo / "deleted.txt").touch()
        self.git("add", "-A")
        self.git("commit", "-qm", "initial")
        self.head = self.git("rev-parse", "HEAD").strip()

    def git(self, *args, cwd=None):
        env = os.environ.copy()
        for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_PREFIX"):
            env.pop(key, None)
        env["GIT_OPTIONAL_LOCKS"] = "0"
        return subprocess.run(
            ["git", *args], cwd=cwd or self.repo, env=env, check=True, capture_output=True, text=True,
        ).stdout

    def test_clean_or_opt_out_returns_head_and_ignored_files_do_not_trigger_snapshot(self):
        self.assertEqual(freeze_git_snapshot(str(self.repo)), self.head)
        (self.repo / "node_modules").mkdir()
        (self.repo / "node_modules" / "ignored").touch()
        self.assertEqual(freeze_git_snapshot(str(self.repo)), self.head)
        (self.repo / "tracked.txt").write_text("working file", encoding="utf-8")
        self.assertEqual(freeze_git_snapshot(str(self.repo), include_dirty=False), self.head)
        self.assertEqual(self.git("for-each-ref", "refs/hflow/snapshots"), "")

    def test_snapshot_preserves_head_status_and_index_and_worktree_uses_exact_commit(self):
        tracked = self.repo / "tracked.txt"
        tracked.write_text("staged version\n", encoding="utf-8")
        self.git("add", "tracked.txt")
        tracked.write_text("working version\n", encoding="utf-8")
        (self.repo / "deleted.txt").unlink()
        (self.repo / "new file.txt").write_text("new bytes\n", encoding="utf-8")
        modules = self.repo / "node_modules"
        modules.mkdir()
        (modules / "ignored").write_text("repo-modules\n", encoding="utf-8")
        dist = self.repo / "dist"
        dist.mkdir()
        (dist / "bundle.js").write_text("repo-dist\n", encoding="utf-8")
        pkg = self.repo / "packages" / "pkg"
        pkg.mkdir(parents=True)
        (pkg / "package.json").write_text('{"name":"pkg"}\n', encoding="utf-8")
        pkg_modules = pkg / "node_modules"
        pkg_modules.mkdir()
        (pkg_modules / "nested").write_text("repo-pkg-modules\n", encoding="utf-8")
        pkg_dist = pkg / "dist"
        pkg_dist.mkdir()
        (pkg_dist / "pkg.js").write_text("repo-pkg-dist\n", encoding="utf-8")
        index = (self.repo / ".git" / "index").read_bytes()
        status = self.git("status", "--porcelain=v1", "--untracked-files=all")

        snapshot = freeze_git_snapshot(str(self.repo))

        self.assertNotEqual(snapshot, self.head)
        self.assertEqual(self.git("rev-parse", f"{snapshot}^").strip(), self.head)
        self.assertEqual(
            self.git("for-each-ref", "--format=%(objectname)", "refs/hflow/snapshots").strip(), snapshot,
        )
        self.assertEqual(self.git("rev-parse", "HEAD").strip(), self.head)
        self.assertEqual(self.git("status", "--porcelain=v1", "--untracked-files=all"), status)
        self.assertEqual((self.repo / ".git" / "index").read_bytes(), index)
        self.assertEqual(self.git("show", ":tracked.txt"), "staged version\n")

        destination = self.root / "worker path"
        self.assertEqual(materialize_worktree(str(self.repo), "worker", snapshot, destination), destination)
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=destination).strip(), snapshot)
        self.assertEqual((destination / "tracked.txt").read_text(), "working version\n")
        self.assertEqual((destination / "new file.txt").read_text(), "new bytes\n")
        self.assertFalse((destination / "deleted.txt").exists())
        self.assertTrue((destination / "node_modules").exists())
        self.assertEqual((destination / "node_modules" / "ignored").read_text(), "repo-modules\n")
        self.assertTrue((destination / "dist").exists())
        self.assertEqual((destination / "dist" / "bundle.js").read_text(), "repo-dist\n")
        self.assertTrue((destination / "packages" / "pkg" / "node_modules").exists())
        self.assertEqual(
            (destination / "packages" / "pkg" / "node_modules" / "nested").read_text(), "repo-pkg-modules\n",
        )
        self.assertTrue((destination / "packages" / "pkg" / "dist").exists())
        self.assertEqual((destination / "packages" / "pkg" / "dist" / "pkg.js").read_text(), "repo-pkg-dist\n")

        (destination / "dist" / "bundle.js").write_text("mutated-dist\n", encoding="utf-8")
        self.assertEqual((self.repo / "dist" / "bundle.js").read_text(), "repo-dist\n")
        dest_modules = destination / "node_modules"
        if not dest_modules.is_symlink() and not (dest_modules / "ignored").is_symlink():
            (dest_modules / "ignored").write_text("mutated-modules\n", encoding="utf-8")
            self.assertEqual((modules / "ignored").read_text(), "repo-modules\n")
        self.assertEqual(self.git("status", "--porcelain", cwd=destination), "")

        linked = self.root / "symlink-mode"
        materialize_worktree(str(self.repo), "symlink-mode", snapshot, linked, hydration_mode="symlink")
        self.assertTrue((linked / "node_modules").is_symlink())
        self.assertEqual((linked / "node_modules").resolve(), modules)

        second = self.root / "without-link"
        materialize_worktree(str(self.repo), "without-link", snapshot, second, symlink_node_modules=False)
        self.assertFalse((second / "node_modules").exists())
        self.assertFalse((second / "dist").exists())

        off = self.root / "hydration-off"
        materialize_worktree(str(self.repo), "hydration-off", snapshot, off, hydration_mode="off")
        self.assertFalse((off / "node_modules").exists())
        self.assertFalse((off / "dist").exists())

        source = self.root / "linked-source"
        materialize_worktree(str(self.repo), "linked-source", snapshot, source, symlink_node_modules=False)
        (source / "dist").mkdir()
        (source / "dist" / "fresh.js").write_text("from-source\n", encoding="utf-8")
        hydrated = self.root / "from-source"
        materialize_worktree(str(self.repo), "from-source", snapshot, hydrated, source_dir=source)
        self.assertEqual((hydrated / "dist" / "fresh.js").read_text(), "from-source\n")
        self.assertFalse((self.repo / "dist" / "fresh.js").exists())

    def test_snapshot_uses_linked_source_head_and_does_not_modify_it(self):
        source = self.root / "source"
        materialize_worktree(str(self.repo), "source", self.head, source)
        (source / "tracked.txt").write_text("linked commit\n", encoding="utf-8")
        self.git("commit", "-qam", "linked", cwd=source)
        source_head = self.git("rev-parse", "HEAD", cwd=source).strip()
        self.assertEqual(freeze_git_snapshot(str(self.repo), str(source)), source_head)
        (source / "tracked.txt").write_text("linked dirty\n", encoding="utf-8")
        snapshot = freeze_git_snapshot(str(self.repo), str(source))
        self.assertEqual(self.git("rev-parse", f"{snapshot}^").strip(), source_head)
        self.assertEqual(self.git("show", f"{snapshot}:tracked.txt"), "linked dirty\n")
        self.assertEqual(self.git("rev-parse", "HEAD", cwd=source).strip(), source_head)
        self.assertEqual(self.git("rev-parse", "HEAD").strip(), self.head)

    def test_worktree_failure_raises_without_fallback(self):
        for sha in ("HEAD", "0" * len(self.head)):
            with self.subTest(sha=sha), self.assertRaises(RuntimeError):
                materialize_worktree(str(self.repo), "worker", sha, self.root / "uncreated")
        self.assertFalse((self.root / "uncreated").exists())
        destination = self.root / "nonempty"
        destination.mkdir()
        (destination / "sentinel").write_text("keep")
        with self.assertRaisesRegex(RuntimeError, "worktree"):
            materialize_worktree(str(self.repo), "worker", self.head, destination)
        self.assertEqual((destination / "sentinel").read_text(), "keep")


class ScopeAndBoardTests(unittest.TestCase):
    def test_path_overlap(self):
        cases = [
            ([], [], True),
            ([], ["file"], True),
            (["."], ["file"], True),
            (["./src//hflow/"], ["src/hflow/memory.py"], True),
            (["src/file"], ["src/file"], True),
            (["src/a"], ["src/ab"], False),
            (["src/*.py"], ["src/test?.py"], True),
            (["src/*.py"], ["src/test?.js"], False),
            (["src/*.py"], ["src/a/b.py"], False),
            (["src/**/test*.py"], ["src/test_a.py"], True),
            (["src/**/test*.py"], ["src/package/test_a.py"], True),
            (["*/[a-z].py"], ["src/[!b-z].py"], True),
            (["*/[a-z].py"], ["src/[!a-z].py"], False),
            (["src/foo[!-]bar"], ["src/foo/bar"], False),
            (["src/[]"], ["src/??"], True),
            (["src/[.]"], ["src/?*"], False),
        ]
        for left, right, expected in cases:
            with self.subTest(left=left, right=right):
                self.assertIs(paths_overlap(left, right), expected)
                self.assertIs(paths_overlap(right, left), expected)

    def test_scope_pattern_matches_path_component_semantics_and_special_filenames(self):
        cases = [
            (["dist/*.js"], "dist/a.js", True),
            (["dist/*.js"], "dist/sub/a.js", False),
            (["dist/**/bundle.js"], "dist/bundle.js", True),
            (["dist/**/bundle.js"], "dist/a/b/bundle.js", True),
            (["dist/**/bundle.js"], "dist/a/other.js", False),
            (["packages/*/dist"], "packages/a/dist/x.js", True),
            (["packages/*/dist"], "packages/a/dist", True),
            (["packages/*/dist"], "packages/a/b/dist/x.js", False),
            (["src/a"], "src/a", True),
            (["src/a"], "src/a/sub.py", True),
            (["src/a"], "src/ab", False),
            (["generated"], "generated/ lead.txt", True),
            (["generated"], "generated/trail.txt ", True),
            (["generated"], "generated/a[1].txt", True),
            (["generated"], "generated/star*.txt", True),
            (["generated"], "generated/q?.txt", True),
            (["generated/ lead.txt"], "generated/ lead.txt", True),
            (["generated/ lead.txt"], "generated/lead.txt", False),
            (["generated/trail.txt "], "generated/trail.txt ", True),
            (["generated/trail.txt "], "generated/trail.txt", False),
            (["generated/a[[]1].txt"], "generated/a[1].txt", True),
            (["generated/a[*]b.txt"], "generated/a*b.txt", True),
            (["generated/a[?]b.txt"], "generated/a?b.txt", True),
            (["generated/a[b.txt"], "generated/a[b.txt", True),
            ([":(icase)dist/*.js"], "dist/a.js", False),
            ([":(icase)dist/*.js"], "DIST/A.JS", False),
            ([], "any/path.txt", True),
        ]
        for patterns, rel_path, expected in cases:
            with self.subTest(patterns=patterns, rel_path=rel_path):
                matcher, _ = compile_scope_matcher(patterns)
                self.assertIs(matcher.matches_path(rel_path), expected)
                self.assertIs(path_matches_scope(rel_path, patterns), expected)

        matcher = _ScopePattern(["dist"])
        for invalid in ("", "/dist/a.js", "dist//a.js", "dist/./a.js", "dist/../a.js", "dist/a\x00b"):
            with self.subTest(invalid=invalid):
                self.assertFalse(matcher.matches_path(invalid))

    def test_path_traversal_raises_even_for_exclusive_scope(self):
        for path in ("../outside", "src/../outside", "/absolute", "./C:/drive", r"src\..\outside", "", "x\0y"):
            with self.subTest(path=path), self.assertRaises(MemoryValidationError):
                paths_overlap([], [path])

    def test_dag_validation_errors(self):
        make = lambda id, deps=(): BoardTask(id, id, depends_on=list(deps))
        cases = [
            ("non-empty", [make(" ")]),
            ("Duplicate", [make("a"), make("a")]),
            ("itself", [make("a", ("a",))]),
            ("unknown.*missing", [make("a", ("missing",))]),
            ("cycle", [make("a", ("b",)), make("b", ("c",)), make("c", ("a",))]),
        ]
        for message, tasks in cases:
            with self.subTest(message=message), self.assertRaisesRegex(MemoryValidationError, message):
                validate_board_dag(tasks, check_parallel_path_overlap=False)

    def test_parallel_conflicts_and_transitive_dependencies(self):
        tasks = [
            BoardTask("c", "c", depends_on=["b"], allowed_paths=["src/foo.py"]),
            BoardTask("b", "b", depends_on=["a"], allowed_paths=["tests"]),
            BoardTask("a", "a", allowed_paths=["src/**"]),
        ]
        self.assertEqual(validate_board_dag(tasks), ["a", "b", "c"])
        tasks.append(BoardTask("other", "other", allowed_paths=["src/*.py"]))
        with self.assertRaisesRegex(MemoryValidationError, r"['\"]a['\"].*src/\*\*.*other.*src/\*\.py"):
            validate_board_dag(tasks)
        self.assertEqual(validate_board_dag(tasks, check_parallel_path_overlap=False), ["a", "b", "c", "other"])
        with self.assertRaises(MemoryValidationError):
            validate_board_dag([BoardTask("a", "a"), BoardTask("b", "b", allowed_paths=["file"])])


class VerdictTests(unittest.TestCase):
    def parse(self, output, verify_passed=True):
        return parse_strict_verdict_json(
            output, auditor_runner="auditor", model_family="family", verify_passed=verify_passed,
            subject_sha="subject", criteria_rev="v3", run_id="run", task_id="task", attempt_id="attempt",
            verify_output_tail="verification log",
        )

    def test_valid_json_and_fence_preserve_metadata_and_verification_gates_pass(self):
        raw = '{"passed":true,"decision":true,"summary":"reviewed","evidence_refs":["log"],"score":0.75}'
        verdict = self.parse("Result\n```json\n" + raw + "\n```\nEnd")
        self.assertIs(verdict.passed, True)
        self.assertEqual(verdict.decision, "pass")
        self.assertEqual(verdict.summary, "reviewed")
        self.assertEqual(verdict.evidence_refs, ["log"])
        self.assertEqual(verdict.score, 0.75)
        self.assertEqual(verdict.verify_output_tail, "verification log")
        self.assertEqual((verdict.subject_sha, verdict.criteria_rev, verdict.model_family), ("subject", "v3", "family"))
        self.assertEqual((verdict.run_id, verdict.task_id, verdict.attempt_id), ("run", "task", "attempt"))

        self.assertEqual(self.parse(raw, verify_passed=False).decision, "fail")
        self.assertIs(self.parse(raw, verify_passed="false").passed, False)
        self.assertEqual(self.parse('{"passed":false,"decision":false,"defects":["bug"]}').defects, ["bug"])
        self.assertEqual(
            self.parse('{"passed":false,"decision":false,"defects":[{"severity":"P1","file":"a.py:10","summary":"broken"}]}').defects,
            ["[P1] a.py:10 broken"],
        )
        self.assertEqual(self.parse('{"passed":true,"decision":true}').decision, "pass")

    def test_invalid_json_and_verdict_types_are_inconclusive(self):
        cases = [
            '{"passed":"false","decision":false}',
            '{"passed":1,"decision":true}',
            '{"passed":true,"decision":1}',
            '{"passed":false,"decision":"false"}',
            '{"passed":true,"decision":"pass"}',
            '{"passed":true,"decision":false}',
            '{"passed":true}', '{"decision":true}', '{"passed":false,', "no JSON was emitted",
            '[{"passed":true,"decision":true}]',
            '{"passed":false,"passed":true,"decision":true}',
            '{"passed":true,"decision":true,"score":NaN}',
            '{"passed":true,"decision":true,"findings":[{"score":1e999}]}',
        ]
        for text in cases:
            with self.subTest(text=text):
                verdict = self.parse(text)
                self.assertIs(verdict.passed, False)
                self.assertEqual(verdict.decision, "inconclusive")
                self.assertEqual(verdict.summary, "Invalid or unparseable auditor output")

    def test_all_comparison_outcomes(self):
        def verdict(decision, *, sha="head", rev="v1", defects=()):
            return AuditVerdict(
                decision == "pass", True, "auditor", "summary", list(defects),
                decision=decision, subject_sha=sha, criteria_rev=rev,
            )

        passed = verdict("pass", defects=["mainline only", "common"])
        failed = verdict("fail", defects=["audit only", "common"])
        for a, b, outcome in [
            (passed, passed, "match_pass"),
            (failed, failed, "match_fail"),
            (passed, failed, "mismatch"),
            (passed, verdict("inconclusive"), "inconclusive"),
            (passed, verdict("inconclusive", sha="other"), "stale"),
            (passed, verdict("pass", rev="v2"), "stale"),
        ]:
            with self.subTest(outcome=outcome):
                result = compare_verdicts(a, b)
                self.assertEqual(result.outcome, outcome)
                self.assertEqual(result.mainline_verdict_id, a.verdict_id)
                self.assertEqual(result.audit_verdict_id, b.verdict_id)
        self.assertEqual(
            compare_verdicts(passed, failed).discrepancies,
            ["mainline only: mainline only", "independent only: audit only"],
        )


class FakeLedger:
    def __init__(self, root, workspace):
        self.root = root
        self.workspace = workspace
        self.boards = {}
        self.claims = []
        self.events = []
        self.checkpoints = {}
        self.consumers = {}
        self.manifests = {}
        self.verdicts = {}

    def run_dir(self, run_id):
        return self.root / run_id

    def save_board(self, board):
        self.boards[board.run_id] = board
        return board

    def get_board(self, run_id):
        return self.boards.get(run_id)

    def acquire_claim(self, claim):
        self.claims.append(claim)
        return claim

    def get_attempt(self, attempt_id):
        if attempt_id == "attempt":
            return {"run_id": "run", "task_id": "task", "work_dir": str(self.workspace)}
        return None

    def append_event(self, run_id, event_type, actor, *, event_id=None, **fields):
        for event in self.events:
            if event_id and event.event_id == event_id:
                return event
        seq = len(self.events) + 1
        event = EventEnvelope(run_id, seq, event_id or str(seq), event_type, "now", actor, **fields)
        self.events.append(event)
        return event

    def write_record(self, path, record):
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(record.to_dict()), encoding="utf-8")
        temporary.replace(path)
        return path

    def save_manifest(self, manifest):
        path = self.run_dir(manifest.run_id) / "artifacts" / f"{manifest.manifest_id}.json"
        self.manifests[manifest.manifest_id] = manifest
        return self.write_record(path, manifest)

    def save_next_checkpoint(self, checkpoint):
        path = self.run_dir(checkpoint.run_id) / "next" / f"{checkpoint.checkpoint_id}.json"
        self.checkpoints[checkpoint.checkpoint_id] = NextCheckpoint.from_dict(checkpoint.to_dict())
        return self.write_record(path, checkpoint)

    def get_next_checkpoint(self, checkpoint_id):
        return self.checkpoints.get(checkpoint_id)

    def consume_next_checkpoint(self, checkpoint_id, consumer_attempt_id):
        if checkpoint_id in self.consumers:
            raise LedgerConflictError("Checkpoint already consumed")
        self.consumers[checkpoint_id] = consumer_attempt_id
        return self.checkpoints[checkpoint_id]

    def save_verdict(self, verdict):
        self.verdicts[verdict.verdict_id] = verdict
        path = self.run_dir(verdict.run_id) / "verdicts" / f"{verdict.verdict_id}.json"
        return self.write_record(path, verdict)

    def get_verdict(self, verdict_id):
        return self.verdicts.get(verdict_id)


class SharedMemoryTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.ledger = FakeLedger(self.root / "runs", self.workspace)
        self.memory = SharedMemory(self.ledger)
        self.artifacts = self.ledger.run_dir("run") / "artifacts"

    def test_board_is_saved_and_runnable_requires_all_dependencies(self):
        tasks = [
            BoardTask("b", "b", depends_on=["accepted", "integrated"], status="runnable", priority=2),
            BoardTask("a", "a", priority=2),
            BoardTask("c", "c", depends_on=["accepted"], priority=5, allowed_paths=["./src//"]),
            BoardTask("blocked-dep", "blocked-dep", depends_on=["verified"], priority=10),
            BoardTask("partial-dep", "partial-dep", depends_on=["accepted", "verified"], status="runnable", priority=10),
            BoardTask("verified", "verified", status="verified"),
            BoardTask("accepted", "accepted", status="accepted"),
            BoardTask("integrated", "integrated", status="integrated"),
            BoardTask("running", "running", status="running"),
        ]
        self.assertEqual(self.memory.runnable_tasks("run"), [])
        board = self.memory.create_board("run", tasks, check_overlap=False)
        self.assertEqual(board.tasks[2].allowed_paths, ["src"])
        self.assertEqual(tasks[2].allowed_paths, ["./src//"])
        self.assertEqual([task.id for task in self.memory.runnable_tasks("run")], ["c", "a", "b"])
        self.assertEqual(self.ledger.events[0].type, "board.updated")

    def test_claim_normalizes_and_ensures_scope_containment(self):
        self.memory.create_board("run", [
            BoardTask("task", "task", allowed_paths=["src/**/*.py", "docs/[a-m]*", "docs/[n-z]*"]),
        ])
        start = time.time()
        claim = self.memory.claim_write_scope(
            "run", "task", "attempt", "workspace", ["./src/test.py/", "docs/[a-z]*", "src/test.py"], lease_secs=10,
        )
        self.assertEqual(claim.paths, ["src/test.py", "docs/[a-z]*"])
        self.assertGreaterEqual(claim.lease_expires_at, start + 10)
        self.assertEqual(self.ledger.claims, [claim])
        for paths in ([], ["."], ["src/*"], ["docs/*"], ["src/../outside"]):
            with self.subTest(paths=paths), self.assertRaises(MemoryValidationError):
                self.memory.claim_write_scope("run", "task", "attempt", "workspace", paths)
        with self.assertRaisesRegex(MemoryValidationError, "Unknown board task"):
            self.memory.claim_write_scope("run", "unassigned", "attempt", "workspace", ["src/test.py"])
        self.assertEqual(self.ledger.claims, [claim])

    def publish(self, files):
        return self.memory.publish_artifact(
            "run", "task", "attempt", base_sha="base", subject_sha="subject", files=files, actor="worker",
        )

    def test_manifest_hashes_exact_copied_bytes_and_avoids_collisions(self):
        part = self.workspace / "nested"
        part.mkdir()
        (part / "result.txt").write_bytes(b"two")
        source = self.workspace / "result.txt"
        source.write_bytes(b"one\x00\xff")
        (self.workspace / "manifest.json").write_bytes(b"artifact content")

        manifest = self.publish([("report", source), ("log", "nested/result.txt"), ("input", "manifest.json")])
        source.write_bytes(b"mutated after publishing")

        for entry, data in zip(manifest.entries, (b"one\x00\xff", b"two", b"artifact content")):
            path = Path(entry.uri)
            self.assertEqual(path.parent, self.artifacts / manifest.manifest_id)
            self.assertEqual(path.read_bytes(), data)
            self.assertEqual(entry.sha256, hashlib.sha256(data).hexdigest())
            self.assertEqual(entry.size_bytes, len(data))
        self.assertEqual(len({entry.uri for entry in manifest.entries}), 3)
        self.assertEqual(self.ledger.manifests[manifest.manifest_id], manifest)
        event = self.ledger.events[-1]
        self.assertEqual((event.type, event.actor, event.subject_sha), ("artifact.published", "worker", "subject"))
        self.assertEqual(json.loads(Path(event.payload_ref).read_text()), manifest.to_dict())

    def test_artifact_rejects_escape_symlink_non_regular_missing_and_oversize(self):
        outside = self.root / "private"
        outside.write_bytes(b"private")
        (self.workspace / "escape").symlink_to(outside)
        (self.workspace / "directory-link").symlink_to(self.root, target_is_directory=True)
        (self.workspace / "directory").mkdir()
        os.mkfifo(self.workspace / "pipe")
        valid = self.workspace / "valid"
        valid.write_bytes(b"ok")
        large = self.workspace / "large"
        large.write_bytes(b"12345")
        with patch("hflow.memory._MAX_ARTIFACT_BYTES", 4):
            for source in [
                outside, "../private", "escape", "directory-link/private", "directory", "pipe", "missing", large,
            ]:
                with self.subTest(source=source), self.assertRaises(MemoryValidationError):
                    self.publish([("good", valid), ("bad", source)])
        self.assertEqual(list(self.artifacts.iterdir()), [])
        self.assertEqual(self.ledger.manifests, {})
        self.assertEqual(self.ledger.events, [])

    def test_manifest_save_failure_cleans_up_staged_files(self):
        path = self.workspace / "result"
        path.write_bytes(b"data")
        with patch.object(self.ledger, "save_manifest", side_effect=OSError("disk failure")):
            with self.assertRaisesRegex(OSError, "disk failure"):
                self.publish([("report", path)])
        self.assertEqual(list(self.artifacts.iterdir()), [])
        self.assertEqual(self.ledger.events, [])

    def checkpoint(self, **kwargs):
        data = dict(
            checkpoint_id="checkpoint", run_id="run", task_id="task", attempt_id="attempt",
            base_sha="base", snapshot_sha="commit", branch="branch", runner="runner",
        )
        data.update(kwargs)
        return NextCheckpoint(**data)

    def test_next_validates_publishes_consumes_and_reports_cas_conflict(self):
        for checkpoint in (self.checkpoint(snapshot_sha=" ", done=True), self.checkpoint(remaining=[" "])):
            with self.assertRaises(MemoryValidationError):
                self.memory.publish_next(checkpoint)
        self.assertEqual(self.ledger.events, [])
        checkpoint = self.checkpoint(remaining=["finish tests"])
        path, saved = self.memory.publish_next(checkpoint, actor="worker")
        self.assertEqual(saved, checkpoint)
        self.assertEqual(json.loads(path.read_text()), checkpoint.to_dict())
        self.assertEqual(self.memory.resume_from_next("checkpoint", "consumer"), checkpoint)
        with self.assertRaises(LedgerConflictError):
            self.memory.resume_from_next("checkpoint", "other-consumer")
        self.assertEqual(self.ledger.consumers, {"checkpoint": "consumer"})
        self.assertEqual([event.type for event in self.ledger.events], ["next.published", "next.consumed"])
        self.assertEqual(self.ledger.events[-1].attempt_id, "consumer")
        self.assertEqual(self.ledger.events[-1].subject_sha, "commit")

    def test_next_allows_finished_or_instructions_only_and_rejects_invalid_stored_checkpoint(self):
        terminal = self.checkpoint(checkpoint_id="terminal", done=True)
        self.memory.publish_next(terminal)
        self.assertEqual(self.memory.resume_from_next("terminal", "consumer"), terminal)
        self.memory.publish_next(self.checkpoint(checkpoint_id="instructions", next_instructions="Run tests"))
        self.ledger.checkpoints["bad"] = self.checkpoint(checkpoint_id="bad")
        for checkpoint_id in ("missing", "bad"):
            with self.subTest(checkpoint_id=checkpoint_id), self.assertRaises(MemoryValidationError):
                self.memory.resume_from_next(checkpoint_id, "consumer")
            self.assertNotIn(checkpoint_id, self.ledger.consumers)

    def test_submitted_verdicts_are_stored_and_compared_only_within_run(self):
        mainline = AuditVerdict(True, True, "main", "pass", subject_sha="commit", run_id="run", task_id="task")
        audit = AuditVerdict(False, True, "audit", "fail", subject_sha="commit", run_id="run", task_id="task")
        for verdict in (mainline, audit):
            path, saved = self.memory.submit_verdict(verdict)
            self.assertEqual(saved, verdict)
            self.assertEqual(json.loads(path.read_text()), verdict.to_dict())
        result = self.memory.compare_run_verdict("run", audit.verdict_id, mainline.verdict_id)
        self.assertEqual(result.outcome, "mismatch")
        self.assertEqual(
            [event.type for event in self.ledger.events],
            ["verdict.submitted", "verdict.submitted", "verdict.compared"],
        )
        self.assertEqual(self.ledger.events[-1].payload, result.to_dict())
        with self.assertRaises(MemoryValidationError):
            self.memory.compare_run_verdict("other-run", audit.verdict_id, mainline.verdict_id)
        with self.assertRaises(MemoryValidationError):
            self.memory.compare_run_verdict("run", "unknown", mainline.verdict_id)


if __name__ == "__main__":
    unittest.main()
